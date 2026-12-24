//! Resolves a policy ref to a verified policy: cache first, then a read, then a cache insert.
//! A cache miss costs a read, and a missing policy is unavailable rather than denied.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::POLICY_CACHE_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::values;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::{PlacementPolicyRef, VerifiedPolicy};
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use tracing::{debug, warn};

use aruna_core::rows::{StagedCall, outside_answer};

use super::cache::{
    CacheLookup, MAX_CACHE_ENTRIES, PolicyCacheEntry, PolicyCacheStats, cache_key, lookup,
    plan_eviction,
};
use super::read::{
    AuthenticPolicy, PolicySource, ReadPolicyConfig, ReadPolicyError, ReadPolicyOperation,
};

type ResolveTurn = Result<Next<ResolvedPolicy>, ReadPolicyError>;

#[derive(Debug, Clone, PartialEq)]
pub struct ResolvePolicyConfig {
    pub realm_id: RealmId,
    pub policy_ref: PlacementPolicyRef,
    pub local_node_id: NodeId,
    pub now_ms: u64,
}

/// One resolved policy with the cache diagnostics of the run that produced it.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedPolicy {
    pub policy: VerifiedPolicy,
    pub source: PolicySource,
    pub stats: PolicyCacheStats,
}

#[derive(Debug, PartialEq)]
pub struct ResolvePolicyOperation {
    config: ResolvePolicyConfig,
    pending: Option<PendingEntry>,
    stats: PolicyCacheStats,
    state: ResolveState,
    result: Option<Result<(VerifiedPolicy, PolicySource), ReadPolicyError>>,
}

#[derive(Debug, Clone, PartialEq)]
struct PendingEntry {
    key: Key,
    bytes: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum ResolveState {
    ReadCache,
    Resolve,
    Scan,
    Evict,
    Store,
}

impl Operation for ResolvePolicyOperation {
    type Output = ResolvedPolicy;
    type Error = ReadPolicyError;

    /// Only hints are evicted, and a lost one is asked for again.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> ResolveTurn {
        let read = (POLICY_CACHE_KEYSPACE, cache_key(&self.config.policy_ref));
        Ok(cache_call(IoCall::Read(vec![read])))
    }

    fn next(&mut self, result: IoResult) -> ResolveTurn {
        match self.state {
            ResolveState::ReadCache => match outside_answer(result).and_then(values::<1>) {
                Ok([value]) => self.cache_read(value),
                Err(error) => {
                    warn!(error = %error, "Policy cache read failed");
                    self.stats.misses = 1;
                    self.start_read()
                }
            },
            ResolveState::Resolve => {
                let read = result.child::<(AuthenticPolicy, PolicySource), ReadPolicyError>()?;
                self.after_read(read)
            }
            ResolveState::Scan => match outside_answer(result).and_then(IoResult::page) {
                Ok((rows, _)) => self.scanned(rows),
                Err(error) => {
                    warn!(error = %error, "Policy cache scan failed");
                    self.finish()
                }
            },
            ResolveState::Evict => match outside_answer(result).and_then(IoResult::done) {
                Ok(()) => self.emit_store(),
                Err(error) => {
                    warn!(error = %error, "Policy cache eviction failed");
                    self.finish()
                }
            },
            ResolveState::Store => {
                if let Err(error) = outside_answer(result).and_then(IoResult::done) {
                    warn!(error = %error, "Policy cache write failed");
                }
                self.finish()
            }
        }
    }

    fn expected_error(error: &Self::Error) -> bool {
        ReadPolicyOperation::expected_error(error)
    }
}

impl ResolvePolicyOperation {
    pub fn new(config: ResolvePolicyConfig) -> Self {
        Self {
            config,
            pending: None,
            stats: PolicyCacheStats::default(),
            state: ResolveState::ReadCache,
            result: None,
        }
    }

    fn start_read(&mut self) -> ResolveTurn {
        self.state = ResolveState::Resolve;
        Ok(Next::Call(IoCall::child(ReadPolicyOperation::new(
            ReadPolicyConfig {
                realm_id: self.config.realm_id,
                policy_ref: self.config.policy_ref,
                local_node_id: self.config.local_node_id,
            },
        ))))
    }

    fn cache_read(&mut self, value: Option<Value>) -> ResolveTurn {
        match lookup(
            value.as_ref(),
            self.config.realm_id,
            &self.config.policy_ref,
            self.config.now_ms,
        ) {
            // Author and publisher were judged when this node accepted the entry.
            CacheLookup::Hit { policy, .. } => {
                self.stats.hits = 1;
                self.result = Some(Ok((*policy, PolicySource::Cached)));
                self.finish()
            }
            CacheLookup::Negative => {
                self.stats.hits = 1;
                self.fail(ReadPolicyError::Unavailable(
                    "policy holders were recently unreachable".to_string(),
                ))
            }
            CacheLookup::Miss => {
                self.stats.misses = 1;
                self.start_read()
            }
        }
    }

    /// Keeps the resolved answer, then caches it. A positive entry is written
    /// only after the publication was authenticated, and it retains that
    /// provenance; only availability outcomes are cached negatively.
    fn after_read(
        &mut self,
        result: Result<(AuthenticPolicy, PolicySource), ReadPolicyError>,
    ) -> ResolveTurn {
        let entry = match &result {
            Ok((authentic, _)) => Some(PolicyCacheEntry::verified(
                &authentic.document,
                self.config.now_ms,
            )),
            Err(ReadPolicyError::NotFound { .. } | ReadPolicyError::Unavailable(_)) => {
                Some(PolicyCacheEntry::unavailable(self.config.now_ms))
            }
            Err(_) => None,
        };
        self.result = Some(result.map(|(authentic, source)| (authentic.policy, source)));
        let Some(entry) = entry else {
            return self.finish();
        };
        match entry.to_bytes() {
            Ok(bytes) => self.emit_scan(bytes),
            Err(error) => {
                warn!(policy_id = %self.config.policy_ref.policy_id, error = %error, "Policy cache entry not storable");
                self.finish()
            }
        }
    }

    fn emit_scan(&mut self, bytes: Vec<u8>) -> ResolveTurn {
        self.pending = Some(PendingEntry {
            key: cache_key(&self.config.policy_ref),
            bytes,
        });
        self.state = ResolveState::Scan;
        Ok(cache_call(IoCall::Page {
            space: POLICY_CACHE_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: None,
            limit: MAX_CACHE_ENTRIES + 1,
        }))
    }

    /// Evicts the hints the scan found over the cache bound, then stores the pending entry.
    fn scanned(&mut self, rows: Vec<(Key, Value)>) -> ResolveTurn {
        let Some(pending) = self.pending.as_ref() else {
            return self.finish();
        };
        let now_ms = self.config.now_ms;
        let Some(victims) = plan_eviction(&rows, &pending.key, pending.bytes.len(), now_ms) else {
            // An accepted rule is stored beyond the bound; a hint is only kept while there is room.
            return match self.result {
                Some(Ok(_)) => self.emit_store(),
                _ => self.finish(),
            };
        };
        if victims.is_empty() {
            return self.emit_store();
        }
        self.stats.evictions = victims.len() as u32;
        self.state = ResolveState::Evict;
        let deletes = victims
            .into_iter()
            .map(|key| (POLICY_CACHE_KEYSPACE, key))
            .collect();
        Ok(cache_call(IoCall::Delete(deletes)))
    }

    fn emit_store(&mut self) -> ResolveTurn {
        let Some(pending) = self.pending.take() else {
            return self.finish();
        };
        self.state = ResolveState::Store;
        let row = (
            POLICY_CACHE_KEYSPACE,
            pending.key,
            ByteView::from(pending.bytes),
        );
        Ok(cache_call(IoCall::Write(vec![row])))
    }

    fn finish(&mut self) -> ResolveTurn {
        debug!(
            policy_id = %self.config.policy_ref.policy_id,
            hits = self.stats.hits,
            misses = self.stats.misses,
            evictions = self.stats.evictions,
            resolved = self.result.as_ref().is_some_and(Result::is_ok),
            "Placement policy resolved"
        );
        let stats = self.stats;
        match self.result.take() {
            Some(Ok((policy, source))) => Ok(Next::Done(ResolvedPolicy {
                policy,
                source,
                stats,
            })),
            Some(Err(error)) => Err(error),
            None => Err(ReadPolicyError::NotFinished),
        }
    }

    fn fail(&mut self, error: ReadPolicyError) -> ResolveTurn {
        self.result = Some(Err(error));
        self.finish()
    }
}

/// A cache access runs as its own child, so its failure only costs latency.
fn cache_call(call: IoCall) -> Next<ResolvedPolicy> {
    Next::Call(StagedCall::Outside(call).into_call())
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use aruna_core::calls::{ChildOutcome, IoError};
    use aruna_core::effects::{Effect, StorageEffect};
    use aruna_core::errors::StorageError;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    use aruna_core::structs::placement::policy::document::PlacementPolicyDocument;
    use aruna_core::user::id::UserId;

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn realm() -> RealmId {
        RealmId::from_bytes([3u8; 32])
    }

    fn policy(seed: u8, location: &str) -> VerifiedPolicy {
        crate::tests::policy::residency(seed, location)
    }

    fn document(policy: &VerifiedPolicy) -> PlacementPolicyDocument {
        crate::tests::policy::signed_document(realm(), policy, 1)
    }

    fn read_result(value: Option<Value>) -> IoResult {
        IoResult::Values(vec![value])
    }

    /// The outcome of the inner policy read child.
    fn read_child(result: Result<(AuthenticPolicy, PolicySource), ReadPolicyError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn fetched(policy: &VerifiedPolicy) -> IoResult {
        let authentic = AuthenticPolicy {
            document: document(policy),
            policy: policy.clone(),
        };
        read_child(Ok((authentic, PolicySource::Fetched)))
    }

    fn operation(policy_ref: PlacementPolicyRef) -> ResolvePolicyOperation {
        ResolvePolicyOperation::new(ResolvePolicyConfig {
            realm_id: realm(),
            policy_ref,
            local_node_id: node(9),
            now_ms: 1_000,
        })
    }

    /// Misses the cache, so the next call is the policy read child.
    fn missed(operation: &mut ResolvePolicyOperation) {
        operation.first().unwrap();
        let read = operation.next(read_result(None));
        assert!(matches!(read, Ok(Next::Call(IoCall::Child(_)))));
    }

    /// The storage effect a cache access child asks for.
    fn cache_effect(turn: ResolveTurn) -> Effect {
        let Ok(Next::Call(IoCall::Child(mut child))) = turn else {
            panic!("expected a cache access child");
        };
        child.start().into_iter().next().expect("one cache effect")
    }

    fn iter_result(rows: Vec<(Key, Value)>) -> IoResult {
        IoResult::Page { rows, next: None }
    }

    #[test]
    fn resolves_cold() {
        let policy = policy(1, "eu-west");
        let mut operation = operation(policy.policy_ref());
        missed(&mut operation);
        let scan = cache_effect(operation.next(fetched(&policy)));
        let Effect::Storage(StorageEffect::Iter { key_space, .. }) = scan else {
            panic!("expected a cache scan, got {scan:?}");
        };
        assert_eq!(key_space, POLICY_CACHE_KEYSPACE);

        let store = cache_effect(operation.next(iter_result(Vec::new())));
        let Effect::Storage(StorageEffect::BatchWrite { writes, .. }) = store else {
            panic!("expected a cache write, got {store:?}");
        };
        let [(_, key, value)] = writes.as_slice() else {
            panic!("expected one cache row");
        };
        assert_eq!(*key, cache_key(&policy.policy_ref()));
        assert_eq!(
            PolicyCacheEntry::from_bytes(value).expect("entry decodes"),
            PolicyCacheEntry::verified(&document(&policy), 1_000)
        );

        let Ok(Next::Done(resolved)) = operation.next(IoResult::Done) else {
            panic!("expected the resolved policy");
        };
        assert_eq!(resolved.policy, policy);
        assert_eq!(resolved.source, PolicySource::Fetched);
        assert_eq!(resolved.stats.misses, 1);
    }

    #[test]
    fn cache_failure_reads() {
        // A failed cache read only costs latency: the policy is read instead.
        let policy = policy(1, "eu-west");
        let mut operation = operation(policy.policy_ref());
        operation.first().unwrap();
        let failed: Result<IoResult, IoError> = Err(IoError::Storage(StorageError::Timeout));
        let read = operation.next(IoResult::Child(ChildOutcome::new(failed)));
        assert!(matches!(read, Ok(Next::Call(IoCall::Child(_)))));
    }

    #[test]
    fn revalidates_warm_entry() {
        // A cached rule must still pass signature, realm and digest. No realm view is read, so
        // what its author or its publisher lost since cannot refuse it.
        let policy = policy(1, "eu-west");
        let entry = PolicyCacheEntry::verified(&document(&policy), 10);
        let mut operation = operation(policy.policy_ref());
        operation.first().unwrap();
        let cached = read_result(Some(ByteView::from(
            entry.to_bytes().expect("entry encodes"),
        )));
        let Ok(Next::Done(resolved)) = operation.next(cached) else {
            panic!("expected the cached policy");
        };
        assert_eq!(resolved.source, PolicySource::Cached);
        assert_eq!(resolved.stats.hits, 1);
        assert_eq!(resolved.policy, policy);
    }

    /// Resolves a cached rule that node 1 published for the admin user. A realm view it asks for
    /// is the changed one, so a check of the present rights would refuse the rule.
    fn resolved_under(config: &RealmConfigDocument, admin: UserId) -> ResolvedPolicy {
        let policy = policy(1, "eu-west");
        let entry = PolicyCacheEntry::verified(&document(&policy), 10);
        let mut operation = operation(policy.policy_ref());
        operation.first().unwrap();
        let bytes = entry.to_bytes().expect("entry encodes");
        let mut turn = operation.next(read_result(Some(ByteView::from(bytes))));
        if matches!(turn, Ok(Next::Call(IoCall::Read(_)))) {
            let (config, auth) = crate::tests::policy::realm_view(config, admin);
            turn = operation.next(IoResult::Values(vec![Some(config), Some(auth)]));
        }
        match turn {
            Ok(Next::Done(resolved)) => resolved,
            Err(error) => panic!("the cached rule was refused: {error:?}"),
            Ok(_) => panic!("expected the cached policy"),
        }
    }

    fn members(seeds: std::ops::RangeInclusive<u8>) -> RealmConfigDocument {
        let mut config = RealmConfigDocument::new(realm(), Vec::new(), 2);
        config.seed_default_placement();
        for seed in seeds {
            config.ensure_node(node(seed), RealmNodeKind::Server);
        }
        config
    }

    #[test]
    fn survives_author_loss() {
        // Another user is the administrator now; the author published the rule while admin.
        let successor = UserId::local(ulid::Ulid::from_bytes([6u8; 16]), realm());
        let resolved = resolved_under(&members(1..=4), successor);
        assert_eq!(resolved.source, PolicySource::Cached);
    }

    #[test]
    fn survives_publisher_removal() {
        // Node 1 published the rule and has left the realm since.
        let admin = crate::tests::policy::admin_user(realm());
        let resolved = resolved_under(&members(2..=4), admin);
        assert_eq!(resolved.source, PolicySource::Cached);
    }

    #[test]
    fn refetches_evicted() {
        // A missing rule resolves again from its holders and is stored once the
        // full cache has been trimmed of its hints.
        let policy = policy(1, "eu-west");
        let mut operation = operation(policy.policy_ref());
        missed(&mut operation);
        operation.next(fetched(&policy)).unwrap();

        let stale = PolicyCacheEntry::unavailable(1)
            .to_bytes()
            .expect("entry encodes");
        let rows: Vec<(Key, Value)> = (0..=MAX_CACHE_ENTRIES)
            .map(|index| {
                let mut key = vec![0u8; 48];
                key[..8].copy_from_slice(&(index as u64).to_be_bytes());
                (ByteView::from(key), ByteView::from(stale.clone()))
            })
            .collect();
        let evict = cache_effect(operation.next(iter_result(rows.clone())));
        let Effect::Storage(StorageEffect::BatchDelete { deletes, .. }) = evict else {
            panic!("expected an eviction, got {evict:?}");
        };
        assert_eq!(deletes.len(), 2);
        assert_eq!(deletes[0].1, rows[0].0);

        let store = cache_effect(operation.next(IoResult::Done));
        assert!(
            matches!(store, Effect::Storage(StorageEffect::BatchWrite { .. })),
            "the refetched policy must still be stored, got {store:?}"
        );
        let Ok(Next::Done(resolved)) = operation.next(IoResult::Done) else {
            panic!("expected the resolved policy");
        };
        assert_eq!(resolved.stats.evictions, 2);
    }

    #[test]
    fn full_drops_hint() {
        // Accepted rules fill the cache: none is evicted, and a hint finds no room.
        let policy = policy(1, "eu-west");
        let mut operation = operation(policy.policy_ref());
        missed(&mut operation);
        let unavailable = || ReadPolicyError::Unavailable("no holder answered".to_string());
        operation.next(read_child(Err(unavailable()))).unwrap();
        let entry = PolicyCacheEntry::verified(&document(&policy), 1);
        let value = ByteView::from(entry.to_bytes().expect("entry encodes"));
        let rows = (0..=MAX_CACHE_ENTRIES)
            .map(|index| (Key::from(index.to_be_bytes().to_vec()), value.clone()))
            .collect();
        assert_eq!(operation.next(iter_result(rows)), Err(unavailable()));
    }

    #[test]
    fn mismatch_skips_cache() {
        // A substituted definition fails closed and must never be remembered.
        let requested = policy(1, "eu-west");
        let mut operation = operation(requested.policy_ref());
        missed(&mut operation);
        assert_eq!(
            operation.next(read_child(Err(ReadPolicyError::DigestMismatch))),
            Err(ReadPolicyError::DigestMismatch)
        );
    }

    #[test]
    fn caches_unavailable() {
        let policy = policy(1, "eu-west");
        let mut operation = operation(policy.policy_ref());
        missed(&mut operation);
        let unavailable = ReadPolicyError::Unavailable("no holder answered".to_string());
        let scan = cache_effect(operation.next(read_child(Err(unavailable))));
        assert!(
            matches!(scan, Effect::Storage(StorageEffect::Iter { .. })),
            "an availability miss is cached as a hint, got {scan:?}"
        );

        let store = cache_effect(operation.next(iter_result(Vec::new())));
        let Effect::Storage(StorageEffect::BatchWrite { writes, .. }) = store else {
            panic!("expected a negative cache write, got {store:?}");
        };
        assert_eq!(
            PolicyCacheEntry::from_bytes(&writes[0].2).expect("entry decodes"),
            PolicyCacheEntry::unavailable(1_000)
        );
    }

    #[test]
    fn negative_skips_fetch() {
        // A live hint suppresses the round trip and still reports availability,
        // never a denial.
        let policy = policy(1, "eu-west");
        let entry = PolicyCacheEntry::unavailable(1_000);
        let mut operation = operation(policy.policy_ref());
        operation.first().unwrap();
        let hint = read_result(Some(ByteView::from(
            entry.to_bytes().expect("entry encodes"),
        )));
        assert!(matches!(
            operation.next(hint),
            Err(ReadPolicyError::Unavailable(_))
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::placement::policy::gate::{PolicyGateConfig, PolicyGateOperation};
    use crate::placement::policy::transport::ServePolicyOperation;
    use crate::tests::deletion::write;
    use crate::tests::policy::{admin_user, realm_view, residency, signed_document, subject};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::document::DocumentTarget;
    use aruna_core::placement::read_holder_sets;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    use aruna_core::structs::placement::policy::PlacementDecision;
    use aruna_core::user::id::UserId;
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_storage::storage::worker::FjallStorage;
    use tempfile::TempDir;

    const NOW_MS: u64 = 1_000;

    /// A resolve whose policy read accepted the document a holder sent.
    #[derive(Debug, PartialEq)]
    struct FetchedResolve {
        resolve: ResolvePolicyOperation,
        fetched: Option<AuthenticPolicy>,
    }

    impl Operation for FetchedResolve {
        type Output = ResolvedPolicy;
        type Error = ReadPolicyError;

        fn transaction(&self) -> TransactionMode {
            self.resolve.transaction()
        }

        fn first(&mut self) -> ResolveTurn {
            self.resolve.first()
        }

        fn next(&mut self, result: IoResult) -> ResolveTurn {
            let turn = self.resolve.next(result)?;
            let Some(fetched) = self.fetched.take() else {
                return Ok(turn);
            };
            let read: Result<_, ReadPolicyError> = Ok((fetched, PolicySource::Fetched));
            self.resolve.next(IoResult::Child(ChildOutcome::new(read)))
        }
    }

    /// A node that holds no replica of the rule it accepted, after a restart.
    struct Restarted {
        _dir: TempDir,
        context: DriverContext,
        config: RealmConfigDocument,
        local: NodeId,
        policy_ref: PlacementPolicyRef,
    }

    fn opened(dir: &TempDir) -> DriverContext {
        let path = dir.path().to_str().expect("path is text");
        aruna_runner::testing::test_context(FjallStorage::open_test(path).expect("storage opens"))
    }

    async fn write_view(context: &DriverContext, config: &RealmConfigDocument, admin: UserId) {
        let realm_id = config.realm_id;
        let (config_value, auth_value) = realm_view(config, admin);
        for (target, value) in [
            (DocumentTarget::RealmConfig { realm_id }, config_value),
            (DocumentTarget::RealmAuthorization { realm_id }, auth_value),
        ] {
            let key = target.storage_key().to_vec();
            write(context, target.storage_keyspace(), key, value.to_vec()).await;
        }
    }

    impl Restarted {
        /// Accepts a rule, then `others` more, takes the role from its author and restarts.
        async fn new(others: usize) -> Self {
            let realm_id = RealmId::from_bytes([3u8; 32]);
            let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 2);
            config.seed_default_placement();
            let nodes = [1u8, 2, 3, 4].map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]));
            for node in &nodes {
                config.ensure_node(node.public(), RealmNodeKind::Server);
            }
            let policy = residency(1, "eu-west");
            let placement = config
                .policy_placement(policy.policy().policy_id)
                .expect("policy bucket resolves");
            let holders = read_holder_sets(&config, &placement).expect("holders");
            let local = (nodes.iter().map(|node| node.public()))
                .find(|node| !holders.contains(node))
                .expect("one node holds no replica");

            let dir = tempfile::tempdir().expect("temp dir");
            let context = opened(&dir);
            write_view(&context, &config, admin_user(realm_id)).await;
            let accept = |policy: &VerifiedPolicy| FetchedResolve {
                resolve: ResolvePolicyOperation::new(ResolvePolicyConfig {
                    realm_id,
                    policy_ref: policy.policy_ref(),
                    local_node_id: local,
                    now_ms: NOW_MS,
                }),
                fetched: Some(AuthenticPolicy {
                    document: signed_document(realm_id, policy, 1),
                    policy: policy.clone(),
                }),
            };
            drive(accept(&policy), &context).await.expect("accepted");
            let other = residency(2, "us-east");
            // Every other rule is younger, so the first one is the oldest entry.
            let document = signed_document(realm_id, &other, 1);
            let entry = PolicyCacheEntry::verified(&document, NOW_MS + 1);
            for index in 1..others {
                let mut key = vec![255u8; 48];
                key[..8].copy_from_slice(&(index as u64).to_be_bytes());
                let value = entry.to_bytes().expect("entry encodes");
                write(&context, POLICY_CACHE_KEYSPACE, key, value).await;
            }
            if others > 0 {
                drive(accept(&other), &context).await.expect("accepted");
            }
            let successor = UserId::local(ulid::Ulid::from_bytes([6u8; 16]), realm_id);
            write_view(&context, &config, successor).await;
            context.storage_handle.close().await;
            Self {
                context: opened(&dir),
                _dir: dir,
                config,
                local,
                policy_ref: policy.policy_ref(),
            }
        }

        /// What the gate of an upload under the rule decides.
        async fn gated(&self) -> PlacementDecision {
            let gate = PolicyGateOperation::new(PolicyGateConfig {
                realm_id: self.config.realm_id,
                local_node_id: self.local,
                refs: vec![self.policy_ref],
                subject: subject(self.local, "eu-west"),
                group_id: None,
                now_ms: NOW_MS,
            });
            let outcome = drive(gate, &self.context).await.expect("the gate decides");
            outcome.decision
        }
    }

    #[tokio::test]
    async fn accepted_survives_restart() {
        let node = Restarted::new(0).await;
        assert_eq!(node.gated().await, PlacementDecision::Allowed);
    }

    #[tokio::test]
    async fn accepted_survives_pressure() {
        // More rules than the bound were accepted since, and the node is still no holder.
        let node = Restarted::new(MAX_CACHE_ENTRIES).await;
        assert_eq!(node.gated().await, PlacementDecision::Allowed);
        let peer = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
        let serve = ServePolicyOperation::new(node.config.realm_id, peer, node.policy_ref);
        let answer = drive(serve, &node.context).await.expect("an answer");
        assert_eq!(answer, Ok(None), "only a holder answers other nodes");
    }

    #[tokio::test]
    async fn read_answers_accepted() {
        // The read behind the GET route knows every rule the gate admits uploads under.
        let node = Restarted::new(0).await;
        let read = ReadPolicyOperation::new(ReadPolicyConfig {
            realm_id: node.config.realm_id,
            policy_ref: node.policy_ref,
            local_node_id: node.local,
        });
        let source = drive(read, &node.context).await.map(|(_, source)| source);
        assert_eq!(source, Ok(PolicySource::Cached));
    }
}
