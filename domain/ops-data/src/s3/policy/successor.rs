//! Mints a successor version that carries new policy refs and advances the head pointer.
//! It never rewrites a stored version; a retry with the same mutation id returns that version.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::connectors::repository::connector_reference_write;
use crate::distribution::guard::{GuardError, authority_reads, write_epoch};
use crate::distribution::inventory::{
    AddedVersion, entry_of, stamp_head, stamp_version, version_written,
};
use crate::s3::abe_copies::{CopyEnvelopeOperation, RekeyProgress, copy_row};
use crate::s3::object::put::abe::keyed;
use crate::s3::purge_fence::{PurgeFenceError, check_fence_row, fence_key};
use crate::s3::usage::{
    QuotaGate, QuotaGateError, RowChange, UsageCounterUpdate, UsageUpdateError,
};
use aruna_core::blob_records::HeadAliasContext;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    ABE_COPY_KEYSPACE, ABE_ENVELOPE_KEYSPACE, ABE_REKEY_KEYSPACE, ABE_VERSION_KEYSPACE,
    BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, COPY_OWNER_KEYSPACE,
    MANAGED_COPY_KEYSPACE, NODE_SUBJECT_KEYSPACE, PATHS_INDEX_KEYSPACE, PURGE_FENCE_KEYSPACE,
    REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE,
};
use aruna_core::managed_copy::{
    COPY_PAGE_LIMIT, CopyRegistration, CopyRequest, ManagedCopyError, register_entry,
    validate_registration, version_scope,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::{QuotaConfig, RealmConfigDocument};
use aruna_core::structs::placement::node_subject::NODE_SUBJECT_KEY;
use aruna_core::structs::placement::policy::attachment::{
    BULK_INTENT_KEYSPACE, POLICY_MUTATION_KEYSPACE, PolicyBlockedReason, PolicyIntent,
    PolicyIntentOutcome, PolicyMutationParams, PolicyMutationRecord, PolicyRefMode,
};
use aruna_core::structs::placement::policy::{
    PlacementDecision, PlacementPolicyError, PlacementPolicyRef, PlacementSubject,
    PolicyResolution, evaluate_placement,
};
use aruna_core::structs::storage::abe::{AbeError, ObjectEnvelope, PendingCopy};
use aruna_core::structs::storage::blob::{
    ArchiveKey, BackendLocation, BlobLocationKey, BlobVersion, BlobVersionState, BucketIdentity,
    CopyOwner, CurrentVersionPointer, ManagedCopyKey, ManagedCopyRecord, VersionKey,
};
use aruna_core::structs::storage::distribution::hint::SetHint;
use aruna_core::structs::storage::distribution::{DistributionBinding, OriginalEpoch};
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::replication_queue::{
    LiveObligationRecord, live_obligation_entry,
};
use aruna_core::structs::storage::usage::UsageDelta;
use aruna_core::types::{GroupId, Key, Value};
use aruna_ops_identity::placement::policy::gate::{PolicyGateError, split_drift_reads};
use std::collections::BTreeMap;
use std::time::SystemTime;
use thiserror::Error;
use ulid::Ulid;

/// The bucket default a bulk run captured. A mint that observes another default
/// in its own transaction supersedes instead of committing an old target.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapturedDefault {
    pub generation: u64,
    pub refs: Vec<PlacementPolicyRef>,
}

/// Everything one successor mint is authorized by. Policy resolution is I/O, so
/// the caller supplies the resolved documents and this node's subject; the
/// decision itself is taken here and never delegated.
#[derive(Clone, Debug, PartialEq)]
pub struct SuccessorPlan {
    pub context: HeadAliasContext,
    pub mutation_id: Ulid,
    pub expected_head: CurrentVersionPointer,
    pub bucket_identity: BucketIdentity,
    pub target_refs: Vec<PlacementPolicyRef>,
    pub mode: PolicyRefMode,
    /// Assigned before the mint, so a replay or resume reuses one VersionId.
    pub successor_version_id: Ulid,
    pub created_at: SystemTime,
    pub auth_context: AuthContext,
    pub subject: PlacementSubject,
    pub resolved: BTreeMap<Ulid, PolicyResolution>,
    /// A bulk run's receipt for this object, committed in the same batch as the
    /// successor or the blocked reason it records.
    pub intent: Option<PolicyIntent>,
    /// Set by a bulk run, so the pass cannot commit against a default that
    /// moved on between the run's capture and this transaction.
    pub captured_default: Option<CapturedDefault>,
}

impl SuccessorPlan {
    fn params(&self) -> PolicyMutationParams {
        PolicyMutationParams {
            bucket: self.context.bucket.clone(),
            key: self.context.key.clone(),
            expected_head: self.expected_head.clone(),
            bucket_identity: self.bucket_identity,
            target_refs: self.target_refs.clone(),
            mode: self.mode,
        }
    }

    fn version_key(&self, version_id: Ulid) -> VersionKey {
        VersionKey::new(
            self.context.bucket.clone(),
            self.context.key.clone(),
            version_id,
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SuccessorOutcome {
    Minted {
        version_id: Ulid,
        refs: Vec<PlacementPolicyRef>,
        materialized: bool,
    },
    /// The recorded result of an earlier identical mutation.
    Replayed {
        version_id: Ulid,
        refs: Vec<PlacementPolicyRef>,
        materialized: bool,
    },
    /// Nothing was written; the caller may retry once the reason clears.
    Blocked(PolicyBlockedReason),
}

impl SuccessorOutcome {
    /// Refs the successor carries; empty for a blocked outcome, which wrote none.
    pub fn refs(&self) -> Vec<PlacementPolicyRef> {
        match self {
            Self::Minted { refs, .. } | Self::Replayed { refs, .. } => refs.clone(),
            Self::Blocked(_) => Vec::new(),
        }
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum SuccessorError {
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Policy(#[from] PlacementPolicyError),
    #[error(transparent)]
    Gate(#[from] PolicyGateError),
    #[error(transparent)]
    Distribution(#[from] GuardError),
    #[error(transparent)]
    ManagedCopy(#[from] ManagedCopyError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Abe(#[from] AbeError),
    #[error(transparent)]
    Purge(#[from] PurgeFenceError),
    #[error(transparent)]
    Usage(#[from] UsageUpdateError),
    #[error(transparent)]
    QuotaGate(#[from] QuotaGateError),
    /// The successor books its own bytes, so a mint that would push the owning
    /// group past its hard ceiling is refused before the counters commit.
    #[error("group storage quota exceeded: {usage} bytes would exceed limit of {limit} bytes")]
    QuotaExceeded { limit: u64, usage: u64 },
    #[error("usage counters are being rebuilt; retry later")]
    UsageRebuilding,
    #[error("mutation {0} is recorded with different parameters")]
    MutationConflict(Ulid),
    #[error("the object head is no longer the expected version")]
    HeadConflict {
        current: Option<CurrentVersionPointer>,
    },
    #[error("the bucket record is missing or changed identity")]
    BucketChanged,
    /// This node's subject moved between the plan and this transaction, so the
    /// evaluation the plan carries no longer describes the destination.
    #[error("the destination subject changed during this mutation")]
    SubjectDrift,
    /// The bucket default moved on, so this run's target is stale.
    #[error("the bucket default changed to generation {current}")]
    DefaultChanged { current: u64 },
    #[error("the head version record is missing")]
    VersionMissing,
    /// Another mutation already stored a version under the assigned id; the
    /// successor is never written over it.
    #[error("version {0} already exists with different bytes")]
    VersionCollision(Ulid),
    /// A concurrent pass owns this object's intent, so this one may not write.
    #[error("another pass owns the intent for this object")]
    IntentConflict,
    #[error("a delete marker carries no bytes to govern")]
    HeadDeleted,
    #[error("unexpected event during successor mint")]
    InvalidEvent,
}

impl From<IoError> for SuccessorError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

/// The realm-admin mutation: one transaction, one durably assigned successor.
#[derive(Debug, PartialEq)]
pub struct MintSuccessorOperation {
    mint: SuccessorMint,
    state: OperationState,
    rolled_back: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OperationState {
    CheckPurgeFence,
    Minting,
}

type Turn = Result<Next<SuccessorOutcome>, SuccessorError>;

impl Operation for MintSuccessorOperation {
    type Output = SuccessorOutcome;
    type Error = SuccessorError;

    fn first(&mut self) -> Turn {
        self.state = OperationState::CheckPurgeFence;
        let bucket = &self.mint.plan.context.bucket;
        Ok(Next::Call(read_row(
            PURGE_FENCE_KEYSPACE,
            fence_key(bucket),
        )))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.state {
            OperationState::CheckPurgeFence => {
                let context = &self.mint.plan.context;
                check_fence_row(result.value()?.as_deref(), &context.bucket, &context.key)?;
                self.state = OperationState::Minting;
                Ok(Next::Call(self.mint.start_calls()?))
            }
            OperationState::Minting => {
                let step = self.mint.step_calls(result)?;
                self.minted(step)
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn rolled_back(&mut self) {
        self.rolled_back = true;
    }

    fn abort(&mut self) -> Vec<IoCall> {
        if self.mint.head_written && !self.rolled_back {
            return crate::s3::observe_heads(
                &self.mint.plan.context.bucket,
                vec![self.mint.plan.context.key.clone()],
            )
            .into_iter()
            .collect();
        }
        Vec::new()
    }

    fn expected_error(error: &Self::Error) -> bool {
        matches!(
            error,
            SuccessorError::HeadConflict { .. }
                | SuccessorError::BucketChanged
                | SuccessorError::DefaultChanged { .. }
                | SuccessorError::MutationConflict(_)
                | SuccessorError::VersionCollision(_)
                | SuccessorError::IntentConflict
                | SuccessorError::HeadDeleted
                | SuccessorError::VersionMissing
                | SuccessorError::Purge(PurgeFenceError::Suspended)
        )
    }

    fn stamp(&mut self, now_ms: u64) {
        self.mint.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.mint.ids = IdMint::new(entropy);
    }
}

impl MintSuccessorOperation {
    pub fn new(plan: SuccessorPlan) -> Self {
        Self {
            mint: SuccessorMint::new(plan),
            state: OperationState::CheckPurgeFence,
            rolled_back: false,
        }
    }

    fn minted(&mut self, step: Option<IoCall>) -> Turn {
        match step {
            Some(call) => Ok(Next::Call(call)),
            None => {
                let outcome = self.mint.outcome().cloned();
                let outcome = outcome.ok_or(SuccessorError::InvalidEvent)?;
                if !self.mint.head_written {
                    return Ok(Next::Done(outcome));
                }
                let plan = &self.mint.plan;
                let keys = vec![plan.context.key.clone()];
                let observe = crate::s3::observe_heads(&plan.context.bucket, keys);
                let version = plan.version_key(plan.successor_version_id);
                // A locked bucket leaves the envelope pending until its next unlock.
                let envelope = (self.mint.pending.take())
                    .map(|(row, pending)| CopyEnvelopeOperation::new(version, row, pending));
                let (realm, node) = (plan.auth_context.realm_id, plan.subject.node_id);
                let envelope = envelope.map(|envelope| match self.mint.quota.take() {
                    Some(quota) => envelope.with_quota(quota, realm, node),
                    None => envelope,
                });
                let calls = observe.into_iter().chain(envelope.map(IoCall::child));
                Ok(Next::Then {
                    output: outcome,
                    calls: calls.collect(),
                })
            }
        }
    }
}

/// Embedded state machine so the single-object mutation and a bulk pass share
/// one implementation and one commit boundary.
#[derive(Clone, Debug, PartialEq)]
pub struct SuccessorMint {
    /// The run clock and ids its operation forwards.
    now_ms: u64,
    ids: IdMint,
    plan: SuccessorPlan,
    state: MintState,
    predecessor: Option<BlobVersion>,
    /// The local life of the stored head; the planned expected head never carries one.
    head_life: Option<Ulid>,
    head_epoch: OriginalEpoch,
    effective_refs: Vec<PlacementPolicyRef>,
    outcome: Option<SuccessorOutcome>,
    /// Owner read from the bucket record inside this transaction.
    group_id: Option<GroupId>,
    /// The bucket's distribution binding, whose inventory the mint maintains.
    binding: Option<DistributionBinding>,
    /// The coordinator epoch the successor carries in a distributed bucket.
    epoch: OriginalEpoch,
    /// The successor's counter change, committed with its records.
    usage: Option<UsageCounterUpdate>,
    /// New logical bytes the successor books; only these need the quota gate.
    quota_bytes: u64,
    quota_gate: Option<QuotaGate>,
    /// The realm's quota, which the envelope written after the commit obeys too.
    quota: Option<QuotaConfig>,
    /// The copy whose archive the successor shares, held while its key rows are read.
    source: Option<ManagedCopyRecord>,
    /// Owner, envelope and re-key rows of a sealed archive, written with the records.
    sealed_rows: Vec<(&'static str, Key, Value)>,
    /// The pending envelope row, completed after the commit while the bucket is unlocked.
    pending: Option<(Vec<u8>, PendingCopy)>,
    watch_present: bool,
    head_written: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MintState {
    ReadMutation,
    ReadIntent,
    ReadHead,
    ReadBucket,
    /// Reads a distributed bucket's record: only the key's coordinator writes the successor.
    ReadRecord,
    ReadVersion,
    ReadSuccessor,
    ScanCopies,
    /// Reads where the archive of a sealed predecessor lies now.
    ReadLocation,
    /// Reads what the predecessor of a sealed archive has of its keys for attributes.
    ReadSealed,
    ReadEnvelope,
    WriteRecords,
    DeleteWatch,
    ReadQuota,
    EnforceQuota,
    UpdateUsage,
    Done,
}

/// The next call of a mint, or `None` once its outcome is decided.
type Step = Result<Option<IoCall>, SuccessorError>;

impl SuccessorMint {
    pub fn new(plan: SuccessorPlan) -> Self {
        Self {
            plan,
            now_ms: 0,
            ids: IdMint::default(),
            state: MintState::ReadMutation,
            predecessor: None,
            head_life: None,
            head_epoch: OriginalEpoch::default(),
            effective_refs: Vec::new(),
            outcome: None,
            group_id: None,
            binding: None,
            epoch: Default::default(),
            usage: None,
            quota_bytes: 0,
            quota_gate: None,
            quota: None,
            source: None,
            sealed_rows: Vec::new(),
            pending: None,
            watch_present: false,
            head_written: false,
        }
    }

    pub fn outcome(&self) -> Option<&SuccessorOutcome> {
        self.outcome.as_ref()
    }

    /// The first call, in the caller's transaction like every later one.
    pub fn start_calls(&mut self) -> Result<IoCall, SuccessorError> {
        self.state = MintState::ReadMutation;
        let key = PolicyMutationRecord::key(self.plan.mutation_id)?;
        Ok(read_row(POLICY_MUTATION_KEYSPACE, key))
    }

    /// The next call after `result`, or `None` once the outcome is decided; the caller
    /// then commits.
    pub fn step_calls(&mut self, result: IoResult) -> Step {
        match self.state {
            MintState::ReadMutation => self.handle_mutation(result.value()?),
            MintState::ReadIntent => self.handle_intent(result.value()?),
            MintState::ReadHead => self.handle_head(result.values()?),
            MintState::ReadBucket => self.handle_bucket(keyed(&result.values()?)),
            MintState::ReadRecord => self.handle_record(result.values()?),
            MintState::ReadVersion => self.handle_version(result.value()?),
            MintState::ReadSuccessor => self.handle_successor(result.value()?),
            MintState::ScanCopies => self.handle_copies(result.page()?.0),
            MintState::ReadLocation => self.handle_location(result.value()?),
            MintState::ReadSealed => self.handle_sealed(result.values()?),
            MintState::ReadEnvelope => {
                let envelope = result.value()?.ok_or(AbeError::Pending)?;
                self.keep_envelope(ObjectEnvelope::from_bytes(&envelope)?)
            }
            MintState::WriteRecords => {
                result.done()?;
                self.after_write_records()
            }
            MintState::DeleteWatch => {
                result.done()?;
                self.start_quota()
            }
            MintState::ReadQuota => self.handle_quota_config(result.value()?),
            MintState::EnforceQuota => self.handle_quota(result),
            MintState::UpdateUsage => self.handle_usage(result),
            MintState::Done => Err(SuccessorError::InvalidEvent),
        }
    }

    fn read(&mut self, state: MintState, space: &'static str, key: impl Into<Key>) -> Step {
        self.state = state;
        Ok(Some(read_row(space, key)))
    }

    fn handle_mutation(&mut self, value: Option<Value>) -> Step {
        if let Some(value) = value {
            let record = PolicyMutationRecord::from_bytes(value.as_ref())?;
            if record.params != self.plan.params() {
                return Err(SuccessorError::MutationConflict(self.plan.mutation_id));
            }
            self.outcome = Some(SuccessorOutcome::Replayed {
                version_id: record.successor_version_id,
                refs: record.effective_refs,
                materialized: record.materialized,
            });
            self.state = MintState::Done;
            return Ok(None);
        }
        let Some(intent) = self.plan.intent.as_ref() else {
            return self.read_head();
        };
        let key = intent.key().to_bytes()?;
        self.read(MintState::ReadIntent, BULK_INTENT_KEYSPACE, key)
    }

    /// Completed intent evidence never regresses: an intent another pass owns
    /// stops this one instead of overwriting its outcome.
    fn handle_intent(&mut self, value: Option<Value>) -> Step {
        let Some(value) = value else {
            return self.read_head();
        };
        let stored = PolicyIntent::from_bytes(value.as_ref())?;
        // A stale intent from an older head is replanned by this pass; only
        // completed evidence and a concurrent pass on the same head stop it.
        let same_head = stored.observed_head == self.plan.expected_head;
        if matches!(stored.outcome, PolicyIntentOutcome::Completed { .. })
            || (same_head && stored.successor_version_id != self.plan.successor_version_id)
        {
            return Err(SuccessorError::IntentConflict);
        }
        self.read_head()
    }

    fn read_head(&mut self) -> Step {
        let key = self.plan.context.head_key().to_bytes()?;
        let reads = vec![
            (BLOB_HEAD_KEYSPACE, key.into()),
            crate::s3::watch_entry(&self.plan.context.bucket, &self.plan.context.key)?,
        ];
        self.state = MintState::ReadHead;
        Ok(Some(IoCall::Read(reads)))
    }

    fn handle_head(&mut self, values: Vec<Option<Value>>) -> Step {
        let [value, watch] =
            <[Option<Value>; 2]>::try_from(values).map_err(|_| SuccessorError::InvalidEvent)?;
        self.watch_present = watch.is_some();
        let Some(value) = value else {
            return Err(SuccessorError::HeadConflict { current: None });
        };
        let current = CurrentVersionPointer::from_bytes(value.as_ref())?;
        // Exact pointer, not just the version id: a concurrent write that landed and was rolled
        // back must not look like the observed head. A request for one file knows no epoch.
        let expected = &self.plan.expected_head;
        let named = match expected.epoch == OriginalEpoch::default() {
            true => current.clone().with_epoch(expected.epoch),
            false => current.clone(),
        };
        if named != *expected {
            return Err(SuccessorError::HeadConflict {
                current: Some(current),
            });
        }
        self.head_life = current.life_id;
        self.head_epoch = current.epoch;
        self.state = MintState::ReadBucket;
        // The destination bucket and the local subject, so the commit re-checks both.
        let bucket = self.plan.context.bucket.as_bytes();
        Ok(Some(IoCall::Read(vec![
            (S3_BUCKET_KEYSPACE, bucket.into()),
            (NODE_SUBJECT_KEYSPACE, Key::from(NODE_SUBJECT_KEY.to_vec())),
        ])))
    }

    /// Re-reads the destination details inside the commit boundary: the bucket
    /// the run captured, and the subject the plan was evaluated against.
    fn handle_bucket(&mut self, values: Vec<(Key, Option<Value>)>) -> Step {
        let (bucket, subject) = split_drift_reads(values)?;
        let Some(bucket) = bucket else {
            return Err(SuccessorError::BucketChanged);
        };
        if bucket.identity() != self.plan.bucket_identity {
            return Err(SuccessorError::BucketChanged);
        }
        // A successor in a distributed bucket must carry the set hint it was planned with.
        if let Some(binding) = bucket.distribution.as_ref()
            && SetHint::of_version(self.plan.successor_version_id) != binding.hint()
        {
            return Err(SuccessorError::BucketChanged);
        }
        self.group_id = Some(bucket.group_id);
        self.binding = bucket.distribution.clone();
        let admitted = subject.is_some_and(|record| {
            record.subject.generation == self.plan.subject.generation
                && !record.serving_blocked
                && !record.policy_draining
        });
        if !admitted {
            return Err(SuccessorError::SubjectDrift);
        }
        if let Some(captured) = self.plan.captured_default.as_ref()
            && (captured.generation != bucket.placement_policy_generation
                || captured.refs != bucket.placement_policies)
        {
            return Err(SuccessorError::DefaultChanged {
                current: bucket.placement_policy_generation,
            });
        }
        if let Some(binding) = self.binding.as_ref() {
            // Read inside the commit boundary, so a fence or record set meanwhile conflicts.
            self.state = MintState::ReadRecord;
            return Ok(Some(IoCall::Read(authority_reads(binding.set_id))));
        }
        self.read_version()
    }

    fn handle_record(&mut self, values: Vec<Option<Value>>) -> Step {
        let binding = self.binding.as_ref().ok_or(SuccessorError::InvalidEvent)?;
        let [record, fence] =
            <[_; 2]>::try_from(values).map_err(|_| SuccessorError::InvalidEvent)?;
        let key = &self.plan.context.key;
        self.epoch = write_epoch(binding, key, record.as_deref(), fence.as_deref())?;
        self.read_version()
    }

    fn read_version(&mut self) -> Step {
        let key = self.plan.version_key(self.plan.expected_head.version_id);
        self.read(
            MintState::ReadVersion,
            BLOB_VERSIONS_KEYSPACE,
            key.to_bytes()?,
        )
    }

    fn handle_version(&mut self, value: Option<Value>) -> Step {
        let Some(value) = value else {
            return Err(SuccessorError::VersionMissing);
        };
        let predecessor = BlobVersion::from_bytes(value.as_ref())?;
        self.effective_refs = match self.plan.mode {
            PolicyRefMode::Replace => PlacementPolicyRef::canonical_set(&self.plan.target_refs)?,
            PolicyRefMode::Union => {
                let mut refs = predecessor.placement_policies.clone();
                refs.extend(self.plan.target_refs.iter().copied());
                PlacementPolicyRef::canonical_set(&refs)?
            }
        };
        if predecessor.state == BlobVersionState::Deleted {
            return Err(SuccessorError::HeadDeleted);
        }
        if let Some(reason) = self.blocked_placement() {
            return self.blocked(reason);
        }
        self.predecessor = Some(predecessor);
        let key = self.plan.version_key(self.plan.successor_version_id);
        self.read(
            MintState::ReadSuccessor,
            BLOB_VERSIONS_KEYSPACE,
            key.to_bytes()?,
        )
    }

    /// The assigned VersionId must be free: an existing version under it
    /// belongs to another mutation and is never overwritten.
    fn handle_successor(&mut self, value: Option<Value>) -> Step {
        if value.is_some() {
            return Err(SuccessorError::VersionCollision(
                self.plan.successor_version_id,
            ));
        }
        let Some(predecessor) = self.predecessor.as_ref() else {
            return Err(SuccessorError::VersionMissing);
        };
        // A reference claims no Aruna-managed copy, so it needs no local
        // destination and registers nothing.
        if matches!(predecessor.state, BlobVersionState::Reference { .. }) {
            return self.write_records(None);
        }
        let scope = version_scope(&self.plan.version_key(self.plan.expected_head.version_id))?;
        self.state = MintState::ScanCopies;
        Ok(Some(IoCall::Page {
            space: MANAGED_COPY_KEYSPACE,
            prefix: scope,
            after: None,
            limit: COPY_PAGE_LIMIT,
        }))
    }

    /// The successor's refs must admit this node before any byte is claimed for
    /// it. An unresolvable or denying policy blocks instead of granting.
    fn blocked_placement(&self) -> Option<PolicyBlockedReason> {
        match evaluate_placement(
            &self.effective_refs,
            &self.plan.resolved,
            &self.plan.subject,
        ) {
            PlacementDecision::Allowed => None,
            PlacementDecision::Denied { .. } => Some(PolicyBlockedReason::DestinationDenied),
            PlacementDecision::Required { .. }
            | PlacementDecision::Unavailable { .. }
            | PlacementDecision::DigestMismatch { .. }
            | PlacementDecision::Invalid { .. }
            | PlacementDecision::InvalidInput { .. } => Some(PolicyBlockedReason::PolicyUnresolved),
        }
    }

    /// Any local registration of the predecessor's exact bytes may back the
    /// successor. Without one the object stays a resumable gap: the ordinary
    /// movement path must stage and register compliant bytes first.
    fn handle_copies(&mut self, rows: Vec<(Key, Value)>) -> Step {
        let Some(predecessor) = self.predecessor.as_ref() else {
            return Err(SuccessorError::VersionMissing);
        };
        let Some(hash) = predecessor.blob_hash().copied() else {
            return Err(SuccessorError::VersionMissing);
        };
        let mut entries = Vec::with_capacity(rows.len());
        for (key, value) in rows {
            entries.push((
                ManagedCopyKey::from_bytes(key.as_ref())?,
                ManagedCopyRecord::from_bytes(value.as_ref())?,
            ));
        }
        let version = self.plan.version_key(self.plan.expected_head.version_id);
        let refs = predecessor.placement_policies.clone();
        let reusable = entries.into_iter().find_map(|(key, record)| {
            reusable_copy(&key, &record, &version, &self.plan.subject, hash, &refs)
        });
        match reusable {
            Some(record) => self.read_location(record),
            None => self.blocked(PolicyBlockedReason::SourceUnavailable),
        }
    }

    /// A plain copy needs no more. A registration may still name the archive from before a
    /// rewrite, so a sealed copy is read from its location row.
    fn read_location(&mut self, record: ManagedCopyRecord) -> Step {
        let current = self
            .predecessor
            .as_ref()
            .and_then(BlobVersion::location_key);
        let sealed = |key: &BlobLocationKey| matches!(key.encoding, EncodingClass::Pithos { .. });
        if record.location.format.bucket_key().is_none() && !current.as_ref().is_some_and(sealed) {
            return self.write_records(Some(record));
        }
        let Some(current) = current else {
            return self.read_sealed(record);
        };
        self.source = Some(record);
        let key = current.to_bytes();
        self.read(MintState::ReadLocation, BLOB_LOCATIONS_KEYSPACE, key)
    }

    fn handle_location(&mut self, value: Option<Value>) -> Step {
        let mut record = self.source.take().ok_or(SuccessorError::InvalidEvent)?;
        if let Some(value) = value {
            record.location = BackendLocation::from_bytes(&value)?;
        }
        self.read_sealed(record)
    }

    /// A sealed copy is shared as by a copy within the bucket.
    fn read_sealed(&mut self, record: ManagedCopyRecord) -> Step {
        let Some(key) = record.location.format.bucket_key() else {
            return self.write_records(Some(record));
        };
        let version = self.plan.version_key(self.plan.expected_head.version_id);
        let reads = vec![
            (ABE_VERSION_KEYSPACE, version.to_bytes()?.into()),
            (ABE_COPY_KEYSPACE, copy_row(key.bucket_id, &version)?.into()),
            (ABE_REKEY_KEYSPACE, key.bucket_id.to_bytes().to_vec().into()),
        ];
        self.source = Some(record);
        self.state = MintState::ReadSealed;
        Ok(Some(IoCall::Read(reads)))
    }

    /// The successor owns the archive too, and a running re-key pass must see it.
    fn handle_sealed(&mut self, values: Vec<Option<Value>>) -> Step {
        let [id, pending, rekey] =
            <[Option<Value>; 3]>::try_from(values).map_err(|_| SuccessorError::InvalidEvent)?;
        let record = self.source.as_ref().ok_or(SuccessorError::InvalidEvent)?;
        let key = record.location.format.bucket_key();
        let bucket_id = key.ok_or(SuccessorError::InvalidEvent)?.bucket_id;
        let successor = self.plan.version_key(self.plan.successor_version_id);
        let owner = CopyOwner::new(ArchiveKey::of(&record.location), successor);
        let owned = (COPY_OWNER_KEYSPACE, owner.key()?.into(), Vec::new().into());
        self.sealed_rows.push(owned);
        let rekey = rekey.map(|row| RekeyProgress::restarted(&row, &self.plan.context.key));
        if let Some(row) = rekey.transpose().map_err(|_| AbeError::Context)?.flatten() {
            let key = bucket_id.to_bytes().to_vec();
            (self.sealed_rows).push((ABE_REKEY_KEYSPACE, key.into(), row.into()));
        }
        match (id, pending) {
            (Some(id), _) => self.read(MintState::ReadEnvelope, ABE_ENVELOPE_KEYSPACE, id),
            (None, Some(row)) => self.keep_envelope(PendingCopy::from_bytes(&row)?.source),
            (None, None) => {
                let source = self.source.take();
                self.write_records(source)
            }
        }
    }

    /// No key is at hand in this transaction, so the successor starts with the predecessor's
    /// envelope as a pending copy does.
    fn keep_envelope(&mut self, source: ObjectEnvelope) -> Step {
        let record = self.source.take().ok_or(SuccessorError::InvalidEvent)?;
        let archive = ArchiveKey::of(&record.location);
        let pending = PendingCopy { source, archive };
        let successor = self.plan.version_key(self.plan.successor_version_id);
        let key = copy_row(pending.source.context.parameters.key.bucket_id, &successor)?;
        let row = pending.to_bytes()?;
        (self.sealed_rows).push((ABE_COPY_KEYSPACE, key.into(), row.clone().into()));
        self.pending = Some((row, pending));
        self.write_records(Some(record))
    }

    /// A blocked object keeps its reason durable inside a run, so a later pass
    /// resumes it instead of rescanning from nothing.
    fn blocked(&mut self, reason: PolicyBlockedReason) -> Step {
        self.outcome = Some(SuccessorOutcome::Blocked(reason));
        let Some(intent) = self.plan.intent.as_ref() else {
            self.state = MintState::Done;
            return Ok(None);
        };
        let mut record = intent.clone();
        record.outcome = PolicyIntentOutcome::Blocked(reason);
        let writes = vec![(
            BULK_INTENT_KEYSPACE,
            Key::from(record.key().to_bytes()?),
            Value::from(record.to_bytes()?),
        )];
        self.state = MintState::WriteRecords;
        Ok(Some(IoCall::Write(writes)))
    }

    /// One batch, so the successor, the advanced head, the idempotency record
    /// and the local registration become visible together or not at all.
    fn write_records(&mut self, source: Option<ManagedCopyRecord>) -> Step {
        let location = source.as_ref().map(|record| record.location.clone());
        let Some(predecessor) = self.predecessor.as_ref() else {
            return Err(SuccessorError::VersionMissing);
        };
        let version_id = self.plan.successor_version_id;
        let successor = successor_version(
            predecessor,
            self.plan.created_at,
            self.plan.auth_context.user_id,
        )
        .with_policies(self.effective_refs.clone())?;
        // The successor continues the stored head's life, or stays a marker after one.
        let head = (self.plan.expected_head.clone())
            .with_life(self.head_life)
            .with_epoch(self.head_epoch);
        let life_id = (!predecessor.is_deleted()).then(|| self.ids.mint(self.now_ms));
        let next = CurrentVersionPointer::next_step(Some(&head), version_id, life_id)?;
        let next = stamp_head(next, self.binding.as_ref(), self.epoch);
        let successor = stamp_version(
            successor,
            self.binding.as_ref(),
            next.generation,
            self.epoch,
        );
        let mut writes: Vec<(&'static str, Key, Value)> = Vec::with_capacity(7);
        let version_key = self.plan.version_key(version_id);
        writes.extend(connector_reference_write(&successor, &version_key)?);
        writes.push((
            BLOB_VERSIONS_KEYSPACE,
            version_key.to_bytes()?.into(),
            successor.to_bytes()?.into(),
        ));
        // The expected pointer makes this transaction advance exactly one generation.
        writes.push((
            BLOB_HEAD_KEYSPACE,
            self.plan.context.head_key().to_bytes()?.into(),
            next.to_bytes()?.into(),
        ));
        writes.push((
            POLICY_MUTATION_KEYSPACE,
            PolicyMutationRecord::key(self.plan.mutation_id)?.into(),
            PolicyMutationRecord {
                mutation_id: self.plan.mutation_id,
                params: self.plan.params(),
                successor_version_id: version_id,
                effective_refs: self.effective_refs.clone(),
                materialized: location.is_some(),
            }
            .to_bytes()?
            .into(),
        ));
        if let Some(location) = location.as_ref() {
            let hash = successor
                .blob_hash()
                .copied()
                .ok_or(SuccessorError::VersionMissing)?;
            writes.push((
                PATHS_INDEX_KEYSPACE,
                self.plan
                    .context
                    .path_index_key(hash, version_id)
                    .to_bytes()?
                    .into(),
                Vec::new().into(),
            ));
            // The successor is the same bytes under a new version, so it keeps
            // the provenance the copy it reuses already recorded.
            writes.push(register_entry(CopyRegistration {
                version: self.plan.version_key(version_id),
                node_id: self.plan.subject.node_id,
                location,
                policies: &self.effective_refs,
                origin: source
                    .as_ref()
                    .map(|record| record.origin)
                    .unwrap_or_default(),
                subject_generation: self.plan.subject.generation,
                registered_at_ms: version_id.timestamp_ms(),
            })?);
        }
        // The successor replicates like any other write, so peers converge on
        // the governed version instead of only this node holding it.
        writes.push(live_obligation_entry(&LiveObligationRecord::new(
            self.plan.subject.node_id,
            self.plan.auth_context.clone(),
            self.plan.context.bucket.clone(),
            self.plan.context.key.clone(),
            version_id,
            false,
        ))?);
        if let Some(intent) = self.plan.intent.as_ref() {
            let mut receipt = intent.clone();
            receipt.outcome = PolicyIntentOutcome::Completed {
                version_id,
                materialized: location.is_some(),
            };
            writes.push((
                BULK_INTENT_KEYSPACE,
                receipt.key().to_bytes()?.into(),
                receipt.to_bytes()?.into(),
            ));
        }
        writes.append(&mut self.sealed_rows);
        let Some(group_id) = self.group_id else {
            return Err(SuccessorError::BucketChanged);
        };
        let mut delta = successor_usage(&successor, location.as_ref());
        let size = u64::try_from(delta.logical_bytes + delta.referenced_bytes).unwrap_or_default();
        // An offered directory observation is charged only while it is the head.
        let released = predecessor.offered_size(&self.plan.context.bucket, &self.plan.context.key);
        delta.referenced_bytes -= i128::from(released.unwrap_or(0));
        let pending = self.pending.as_ref().map_or(0, |(row, _)| row.len());
        delta.logical_bytes += pending as i128;
        self.quota_bytes = u64::try_from(delta.logical_bytes).unwrap_or_default();
        let added = AddedVersion {
            version_id,
            epoch: successor.original_epoch,
            generation: next.generation,
            entry: entry_of(&successor, size),
        };
        let key = &self.plan.context.key;
        let inventory = version_written(self.binding.as_ref(), key, added, true);
        let usage = UsageCounterUpdate::for_group(group_id, delta);
        let usage = usage.in_bucket(&self.plan.context.bucket, RowChange::AddedVersion);
        self.usage = Some(usage.with_inventory(inventory));
        self.outcome = Some(SuccessorOutcome::Minted {
            version_id,
            refs: self.effective_refs.clone(),
            materialized: location.is_some(),
        });
        self.head_written = true;
        self.state = MintState::WriteRecords;
        Ok(Some(IoCall::Write(writes)))
    }

    fn after_write_records(&mut self) -> Step {
        if self.head_written && self.watch_present {
            self.watch_present = false;
            let delete = vec![crate::s3::watch_entry(
                &self.plan.context.bucket,
                &self.plan.context.key,
            )?];
            self.state = MintState::DeleteWatch;
            return Ok(Some(IoCall::Delete(delete)));
        }
        self.start_quota()
    }

    /// A materialized successor books new logical bytes, so the owning group's
    /// hard ceiling is enforced inside the mint's transaction.
    fn start_quota(&mut self) -> Step {
        if self.quota_bytes == 0 {
            return self.start_usage();
        }
        let key = DocumentTarget::RealmConfig {
            realm_id: self.plan.auth_context.realm_id,
        }
        .storage_key();
        self.read(MintState::ReadQuota, REALM_CONFIG_KEYSPACE, key)
    }

    fn handle_quota_config(&mut self, value: Option<Value>) -> Step {
        let Some(group_id) = self.group_id else {
            return Err(SuccessorError::BucketChanged);
        };
        let document = value.map(|value| RealmConfigDocument::from_bytes(value.as_ref()));
        self.quota = document.transpose()?.map(|document| document.quota);
        let ceiling =
            (self.quota.as_ref()).and_then(|quota| quota.effective_group_ceiling(&group_id));
        let Some(ceiling) = ceiling else {
            return self.start_usage();
        };
        let mut gate = QuotaGate::new_for_realm(
            ceiling,
            self.quota_bytes,
            group_id,
            self.plan.subject.node_id,
            self.plan.auth_context.realm_id,
        );
        self.state = MintState::EnforceQuota;
        let call = gate.start_calls();
        self.quota_gate = Some(gate);
        Ok(Some(call))
    }

    fn handle_quota(&mut self, result: IoResult) -> Step {
        let Some(gate) = self.quota_gate.as_mut() else {
            return Err(SuccessorError::InvalidEvent);
        };
        match gate.step_calls(result)? {
            Some(call) => Ok(Some(call)),
            None if gate.is_rebuilding() => Err(SuccessorError::UsageRebuilding),
            None if gate.is_exceeded() => Err(SuccessorError::QuotaExceeded {
                limit: gate.ceiling(),
                usage: gate.projected_usage(),
            }),
            None => self.start_usage(),
        }
    }

    /// The counters move inside the mint's transaction, so a committed
    /// successor can never leave the owning group's usage short.
    fn start_usage(&mut self) -> Step {
        let Some(mut update) = self.usage.take().filter(|update| !update.is_noop()) else {
            self.state = MintState::Done;
            return Ok(None);
        };
        self.state = MintState::UpdateUsage;
        let call = update.start_calls(self.ids.mint(self.now_ms)).into_call();
        self.usage = Some(update);
        Ok(Some(call))
    }

    fn handle_usage(&mut self, result: IoResult) -> Step {
        let Some(update) = self.usage.as_mut() else {
            return Err(SuccessorError::InvalidEvent);
        };
        match update.step_calls(result)? {
            Some(call) => Ok(Some(call.into_call())),
            None => {
                self.state = MintState::Done;
                Ok(None)
            }
        }
    }
}

/// A row may back the successor only when it is this node's registration of
/// exactly these bytes under the predecessor's own refs. The successor's own
/// compliance is decided by the placement gate, not by this row.
fn reusable_copy(
    key: &ManagedCopyKey,
    record: &ManagedCopyRecord,
    version: &VersionKey,
    subject: &PlacementSubject,
    blob_hash: [u8; 32],
    refs: &[PlacementPolicyRef],
) -> Option<ManagedCopyRecord> {
    if key.version != *version {
        return None;
    }
    let request = CopyRequest {
        key,
        node_id: Some(subject.node_id),
        blake3: Some(blob_hash),
        refs,
        subject_generation: Some(subject.generation),
    };
    let bytes = record.to_bytes().ok()?;
    // The hash binds the content, so a zero-length object is reusable too.
    validate_registration(Some(bytes.as_slice()), &request).ok()
}

/// The successor carries the predecessor's content and metadata under a new
/// VersionId. The predecessor keeps its own refs until retention retires it.
fn successor_version(
    predecessor: &BlobVersion,
    created_at: SystemTime,
    created_by: aruna_core::user::id::UserId,
) -> BlobVersion {
    let mut successor = predecessor.clone();
    successor.created_at = created_at;
    successor.created_by = created_by;
    successor.published_by = None;
    successor
}

/// The successor is a second stored version of the same bytes: it books its own
/// size, the head only moves between live versions so the object count holds,
/// and nothing new is stored, so no `stored_*` counter and no quota gate apply.
fn successor_usage(successor: &BlobVersion, location: Option<&BackendLocation>) -> UsageDelta {
    match &successor.state {
        BlobVersionState::Reference {
            cached_metadata, ..
        } => UsageDelta {
            referenced_bytes: i128::from(cached_metadata.content_length),
            ..Default::default()
        },
        BlobVersionState::Materialized { .. } | BlobVersionState::PendingContent { .. } => {
            UsageDelta {
                logical_bytes: location.map_or(0, |location| i128::from(location.blob_size)),
                ..Default::default()
            }
        }
        BlobVersionState::Deleted => UsageDelta::default(),
    }
}

#[cfg(test)]
#[path = "successor_tests.rs"]
mod pure_tests;
