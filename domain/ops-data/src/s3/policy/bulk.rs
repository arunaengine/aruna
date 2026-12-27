//! Applies a bucket default to current heads in bounded pages, one target per transaction; each
//! mint unions refs, never removes them, and in a distributed bucket only in this node's ranges.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::distribution::guard::{GuardError, authority_reads, write_authority};
use crate::s3::policy::successor::{
    CapturedDefault, MintSuccessorOperation, SuccessorError, SuccessorOutcome, SuccessorPlan,
};
use aruna_core::blob_records::HeadAliasContext;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, S3_BUCKET_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{read_row, values};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::placement::policy::attachment::{
    BULK_INTENT_KEYSPACE, BULK_RUN_KEYSPACE, PolicyBlockedReason, PolicyBulkRun, PolicyIntent,
    PolicyIntentKey, PolicyIntentOutcome, PolicyRefMode, PolicyStatus,
};
use aruna_core::structs::placement::policy::document::{group_admin_path, policy_admin_path};
use aruna_core::structs::placement::policy::{
    PlacementPolicyRef, PlacementSubject, PolicyResolution,
};
use aruna_core::structs::storage::blob::{
    BlobHeadKey, BlobVersion, BlobVersionState, BucketInfo, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::distribution::DistributionBinding;
use aruna_core::structs::storage::distribution::hint::{SetHint, mint_version};
use aruna_core::structs::storage::distribution::route::RouteError;
use aruna_core::types::{GroupId, Key, Value};
use aruna_ops_identity::placement::policy::foreign_owner;
use aruna_ops_identity::placement::policy::resolve_set::{
    PolicySetError, PolicySetResolver, Resolutions, ResolveMode,
};
use std::collections::BTreeMap;
use std::time::SystemTime;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

/// Upper bound on the heads one pass touches.
const BULK_PAGE_LIMIT: usize = 128;
/// Ends the cursor of a scan that found nothing to do yet. It sorts right behind the key, so the
/// scan goes on at the same place.
const CLEAN_MARK: u8 = 0;

type BulkTurn = Result<Next<BulkReport>, BulkError>;

type CaptureTurn = Result<Next<CapturedRun>, BulkError>;

type CloseTurn = Result<Next<Option<PolicyBulkRun>>, BulkError>;

#[derive(Clone, Debug, PartialEq)]
pub struct BulkConfig {
    pub operation_id: Ulid,
    pub bucket: String,
    /// Group the bucket belongs to, so a group administrator may run it.
    pub group_id: GroupId,
    pub auth_context: AuthContext,
    pub subject: PlacementSubject,
    pub start_after: Option<Key>,
    pub limit: usize,
    pub now_ms: u64,
    pub created_at: SystemTime,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockedGap {
    pub key: String,
    pub reason: PolicyBlockedReason,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BulkReport {
    pub operation_id: Ulid,
    pub status: PolicyStatus,
    pub generation: u64,
    pub target_refs: Vec<PlacementPolicyRef>,
    pub observed: usize,
    /// Heads this pass needed no successor for: already stored, a delete
    /// marker, or an intent an earlier pass completed.
    pub covered: usize,
    pub minted: usize,
    /// Intents replanned from a newer head; the next pass mints them.
    pub replanned: usize,
    pub blocked: Vec<BlockedGap>,
    pub cursor: Option<Key>,
    /// True when this pass exhausted the bounded local iterator.
    pub complete: bool,
    /// Heads of ranges another node coordinates; that node's pass applies the default there.
    pub elsewhere: usize,
}

#[derive(Debug, Error, PartialEq)]
pub enum BulkError {
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Successor(#[from] SuccessorError),
    #[error("The specified bucket does not exist.")]
    NoSuchBucket,
    #[error("caller may not administer the realm configuration")]
    Unauthorized,
    /// A group-owned rule governs only its owner's buckets.
    #[error("placement policy {policy_id} belongs to another group")]
    ForeignPolicy { policy_id: Ulid },
    #[error("the run was captured against a different bucket record")]
    BucketChanged,
    #[error(transparent)]
    Distribution(#[from] GuardError),
}

impl From<IoError> for BulkError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

/// Runs one bounded pass over this responder's own heads. Nothing here claims
/// whole-bucket or realm-wide convergence: the report states what this node
/// observed and what stays a resumable gap.
#[derive(Debug, PartialEq)]
pub struct PolicyBulkOperation {
    config: BulkConfig,
    ids: IdMint,
    state: BulkState,
    group_id: Option<Ulid>,
    /// The set hint of a distributed bucket, so planned successor ids carry it.
    set_hint: Option<SetHint>,
    /// The bucket's membership in a distributed set, and the set record and fence rows.
    binding: Option<DistributionBinding>,
    authority: (Option<Value>, Option<Value>),
    run: Option<PolicyBulkRun>,
    resolved: BTreeMap<Ulid, PolicyResolution>,
    candidates: Vec<Candidate>,
    index: usize,
    report: BulkReport,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BulkState {
    Authorize,
    AuthorizeGroup,
    Capture,
    Resolve,
    /// Reads the set record and this node's fence before the heads, so only owned keys mint.
    ReadRecord,
    ScanHeads,
    ReadVersions,
    ResolveUnion,
    ReadIntents,
    Mint,
    Close,
}

impl Operation for PolicyBulkOperation {
    type Output = BulkReport;
    type Error = BulkError;

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> BulkTurn {
        let path = policy_admin_path(self.config.auth_context.realm_id);
        self.authorize(BulkState::Authorize, path)
    }

    fn next(&mut self, result: IoResult) -> BulkTurn {
        match self.state {
            BulkState::Authorize => {
                if Self::allowed(result.child::<bool, AuthorizationError>()?)? {
                    return self.capture();
                }
                // A group administrator governs that group's own buckets.
                let realm_id = self.config.auth_context.realm_id;
                let path = group_admin_path(realm_id, self.config.group_id);
                self.authorize(BulkState::AuthorizeGroup, path)
            }
            BulkState::AuthorizeGroup => {
                match Self::allowed(result.child::<bool, AuthorizationError>()?)? {
                    true => self.capture(),
                    false => Err(BulkError::Unauthorized),
                }
            }
            BulkState::Capture => self.captured(result.child::<CapturedRun, BulkError>()??),
            BulkState::Resolve => self.target_resolved(Self::resolutions(result)),
            BulkState::ReadRecord => {
                let [record, fence] = values::<2>(result)?;
                self.authority = (record, fence);
                self.scan_heads()
            }
            BulkState::ScanHeads => self.heads_read(result.page()?),
            BulkState::ReadVersions => self.versions_read(result.values()?),
            BulkState::ResolveUnion => {
                self.resolved.extend(Self::resolutions(result));
                self.read_intents()
            }
            BulkState::ReadIntents => self.intents_read(result.values()?),
            BulkState::Mint => {
                self.record_outcome(result.child::<SuccessorOutcome, SuccessorError>()?)
            }
            BulkState::Close => {
                if let Some(run) = result.child::<Option<PolicyBulkRun>, BulkError>()?? {
                    self.run = Some(run);
                }
                self.finish()
            }
        }
    }

    fn expected_error(error: &Self::Error) -> bool {
        matches!(
            error,
            BulkError::Unauthorized
                | BulkError::ForeignPolicy { .. }
                | BulkError::NoSuchBucket
                | BulkError::BucketChanged
        )
    }
}

impl PolicyBulkOperation {
    pub fn new(config: BulkConfig) -> Self {
        let report = BulkReport {
            operation_id: config.operation_id,
            status: PolicyStatus::Active,
            generation: 0,
            target_refs: Vec::new(),
            observed: 0,
            covered: 0,
            minted: 0,
            replanned: 0,
            blocked: Vec::new(),
            cursor: None,
            complete: false,
            elsewhere: 0,
        };
        Self {
            config,
            ids: IdMint::default(),
            state: BulkState::Authorize,
            group_id: None,
            set_hint: None,
            binding: None,
            authority: (None, None),
            run: None,
            resolved: BTreeMap::new(),
            candidates: Vec::new(),
            index: 0,
            report,
        }
    }

    fn call(&mut self, state: BulkState, call: IoCall) -> BulkTurn {
        self.state = state;
        Ok(Next::Call(call))
    }

    fn authorize(&mut self, state: BulkState, path: String) -> BulkTurn {
        let check = super::write_check(self.config.auth_context.clone(), path);
        self.call(state, check)
    }

    /// A failed check counts as a denial.
    fn allowed(result: Result<bool, AuthorizationError>) -> Result<bool, BulkError> {
        result.map_err(|error| {
            warn!(error = %error, "Bulk policy authorization check failed");
            BulkError::Unauthorized
        })
    }

    fn capture(&mut self) -> BulkTurn {
        let capture = CaptureRun {
            operation_id: self.config.operation_id,
            bucket: self.config.bucket.clone(),
            group_id: self.config.group_id,
            written: None,
        };
        self.call(BulkState::Capture, IoCall::child(capture))
    }

    fn finish(&mut self) -> BulkTurn {
        if let Some(run) = self.run.as_ref() {
            self.report.status = run.status;
        }
        Ok(Next::Done(self.report.clone()))
    }

    /// After the capture commits, the pass either stops or resolves its target.
    fn captured(&mut self, captured: CapturedRun) -> BulkTurn {
        let CapturedRun {
            run,
            group_id,
            binding,
        } = captured;
        self.group_id = Some(group_id);
        self.set_hint = binding.as_ref().map(DistributionBinding::hint);
        self.binding = binding;
        self.report.generation = run.generation;
        self.report.target_refs = run.target_refs.clone();
        let active = run.status == PolicyStatus::Active;
        self.run = Some(run);
        match active {
            true => self.resolve_refs(),
            false => self.finish(),
        }
    }

    fn resolver(&self, refs: &[PlacementPolicyRef]) -> IoCall {
        IoCall::child(PolicySetResolver::new(
            self.config.auth_context.realm_id,
            self.config.subject.node_id,
            self.config.now_ms,
            // A rule this node cannot obtain blocks its objects; the run stays
            // resumable instead of failing.
            ResolveMode::Lenient,
            refs,
        ))
    }

    fn resolve_refs(&mut self) -> BulkTurn {
        let refs = (self.run.as_ref())
            .map(|run| run.target_refs.clone())
            .unwrap_or_default();
        let resolver = self.resolver(&refs);
        self.call(BulkState::Resolve, resolver)
    }

    /// The lenient resolver's resolutions; an unreadable outcome resolves nothing.
    fn resolutions(result: IoResult) -> Resolutions {
        result
            .child::<Resolutions, PolicySetError>()
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default()
    }

    fn target_resolved(&mut self, resolved: Resolutions) -> BulkTurn {
        self.resolved.extend(resolved);
        if let Some(policy_id) = foreign_owner(&self.resolved, self.config.group_id) {
            return Err(BulkError::ForeignPolicy { policy_id });
        }
        self.read_record()
    }

    /// Each mint checks the authority again inside its own transaction; this read only
    /// selects the keys to plan.
    fn read_record(&mut self) -> BulkTurn {
        let Some(binding) = self.binding.as_ref() else {
            return self.scan_heads();
        };
        let reads = authority_reads(binding.set_id);
        self.call(BulkState::ReadRecord, IoCall::Read(reads))
    }

    /// Whether this node plans `key`: always in an ordinary bucket, and in a distributed one only
    /// while it coordinates the key's range. A range that moves or is fenced waits for a later pass.
    fn owns(&mut self, key: &str) -> Result<bool, BulkError> {
        let Some(binding) = self.binding.as_ref() else {
            return Ok(true);
        };
        let (record, fence) = (self.authority.0.as_deref(), self.authority.1.as_deref());
        match write_authority(binding, key, record, fence) {
            Ok(_) => Ok(true),
            Err(GuardError::NotCoordinator { .. }) => {
                self.report.elsewhere += 1;
                Ok(false)
            }
            Err(error) if error.moved_away() => {
                self.report.replanned += 1;
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn scan_heads(&mut self) -> BulkTurn {
        let page = IoCall::Page {
            space: BLOB_HEAD_KEYSPACE,
            prefix: BlobHeadKey::bucket_prefix(&self.config.bucket)?.into(),
            after: self.config.start_after.clone(),
            limit: self.config.limit.clamp(1, BULK_PAGE_LIMIT),
        };
        self.call(BulkState::ScanHeads, page)
    }

    fn heads_read(&mut self, (rows, next): (Vec<(Key, Value)>, Option<Key>)) -> BulkTurn {
        self.report.cursor = next;
        self.report.complete = self.report.cursor.is_none();
        if rows.is_empty() {
            return self.after_page();
        }
        let mut reads = Vec::with_capacity(rows.len());
        for (key, value) in rows {
            let head = BlobHeadKey::from_bytes(key.as_ref())?;
            if !self.owns(&head.key)? {
                continue;
            }
            let pointer = CurrentVersionPointer::from_bytes(value.as_ref())?;
            let version_key = VersionKey::new(&self.config.bucket, &head.key, pointer.version_id);
            reads.push((BLOB_VERSIONS_KEYSPACE, Key::from(version_key.to_bytes()?)));
            self.candidates.push(Candidate {
                key: head.key,
                pointer,
                refs: Vec::new(),
                intent: None,
            });
        }
        if reads.is_empty() {
            return self.after_page();
        }
        self.call(BulkState::ReadVersions, IoCall::Read(reads))
    }

    fn check_answers(&self, read: &[Option<Value>]) -> Result<(), BulkError> {
        if read.len() == self.candidates.len() {
            return Ok(());
        }
        let got = "a different row count";
        let expected = "one row per candidate";
        Err(IoError::Unexpected { expected, got }.into())
    }

    fn versions_read(&mut self, read: Vec<Option<Value>>) -> BulkTurn {
        self.check_answers(&read)?;
        let target = (self.run.as_ref())
            .map(|run| run.target_refs.clone())
            .unwrap_or_default();
        let candidates = std::mem::take(&mut self.candidates);
        let mut pending = Vec::with_capacity(candidates.len());
        for (mut candidate, value) in candidates.into_iter().zip(read) {
            self.report.observed += 1;
            let Some(value) = value else {
                // A head pointing at a version this node no longer stores is a
                // gap, never a covered object.
                self.report.blocked.push(BlockedGap {
                    key: candidate.key,
                    reason: PolicyBlockedReason::SourceUnavailable,
                });
                continue;
            };
            let version = BlobVersion::from_bytes(value.as_ref())?;
            if version.state == BlobVersionState::Deleted || covered(&version, &target) {
                self.report.covered += 1;
                continue;
            }
            candidate.refs = version.placement_policies;
            pending.push(candidate);
        }
        self.candidates = pending;
        if self.candidates.is_empty() {
            return self.after_page();
        }
        self.resolve_union()
    }

    /// The union a mint stores also contains the refs the head already carries,
    /// so they have to be authenticated too before any of them may be evaluated.
    fn resolve_union(&mut self) -> BulkTurn {
        let mut refs = Vec::new();
        for candidate in &self.candidates {
            for policy_ref in &candidate.refs {
                if !self.resolved.contains_key(&policy_ref.policy_id) {
                    refs.push(*policy_ref);
                }
            }
        }
        if refs.is_empty() {
            return self.read_intents();
        }
        let resolver = self.resolver(&refs);
        self.call(BulkState::ResolveUnion, resolver)
    }

    fn read_intents(&mut self) -> BulkTurn {
        let mut reads = Vec::with_capacity(self.candidates.len());
        for candidate in &self.candidates {
            let key = PolicyIntentKey::new(self.config.operation_id, candidate.key.clone());
            reads.push((BULK_INTENT_KEYSPACE, Key::from(key.to_bytes()?)));
        }
        self.call(BulkState::ReadIntents, IoCall::Read(reads))
    }

    /// Reuses the intent planned for this head, replans one whose head moved,
    /// and never re-mints one an earlier pass completed.
    fn intents_read(&mut self, read: Vec<Option<Value>>) -> BulkTurn {
        self.check_answers(&read)?;
        let candidates = std::mem::take(&mut self.candidates);
        let mut pending = Vec::with_capacity(candidates.len());
        for (mut candidate, value) in candidates.into_iter().zip(read) {
            let stored = value.as_deref().map(PolicyIntent::from_bytes).transpose()?;
            let intent = match stored {
                Some(intent) if matches!(intent.outcome, PolicyIntentOutcome::Completed { .. }) => {
                    self.report.covered += 1;
                    continue;
                }
                Some(intent) if intent.observed_head == candidate.pointer => intent,
                stale => {
                    if stale.is_some() {
                        self.report.replanned += 1;
                    }
                    PolicyIntent {
                        operation_id: self.config.operation_id,
                        key: candidate.key.clone(),
                        observed_head: candidate.pointer.clone(),
                        successor_version_id: mint_version(
                            self.ids.mint(self.config.now_ms),
                            self.set_hint,
                        ),
                        outcome: PolicyIntentOutcome::Planned,
                    }
                }
            };
            candidate.intent = Some(intent);
            pending.push(candidate);
        }
        self.candidates = pending;
        self.index = 0;
        self.mint_next()
    }

    fn mint_next(&mut self) -> BulkTurn {
        let Some(candidate) = self.candidates.get(self.index) else {
            return self.after_page();
        };
        let (Some(intent), Some(run), Some(group_id)) =
            (candidate.intent.clone(), self.run.as_ref(), self.group_id)
        else {
            let expected = "a planned candidate";
            return Err(IoError::Unexpected {
                expected,
                got: "none",
            }
            .into());
        };
        let plan = SuccessorPlan {
            context: HeadAliasContext::new(
                self.config.auth_context.realm_id,
                group_id,
                self.config.subject.node_id,
                self.config.bucket.clone(),
                candidate.key.clone(),
            ),
            // The successor id is the stable mutation identity across retries.
            mutation_id: intent.successor_version_id,
            expected_head: intent.observed_head.clone(),
            bucket_identity: run.bucket_identity,
            target_refs: run.target_refs.clone(),
            mode: PolicyRefMode::Union,
            successor_version_id: intent.successor_version_id,
            created_at: self.config.created_at,
            auth_context: self.config.auth_context.clone(),
            subject: self.config.subject.clone(),
            resolved: mint_resolutions(&self.resolved, &candidate.refs, &run.target_refs),
            captured_default: Some(CapturedDefault {
                generation: run.generation,
                refs: run.target_refs.clone(),
            }),
            intent: Some(intent),
        };
        let mint = MintSuccessorOperation::new(plan);
        self.call(BulkState::Mint, IoCall::child(mint))
    }

    fn record_outcome(&mut self, result: Result<SuccessorOutcome, SuccessorError>) -> BulkTurn {
        let key = self
            .candidates
            .get(self.index)
            .map(|candidate| candidate.key.clone())
            .unwrap_or_default();
        self.index += 1;
        match result {
            Ok(SuccessorOutcome::Minted { .. }) => self.report.minted += 1,
            Ok(SuccessorOutcome::Replayed { .. }) => self.report.covered += 1,
            Ok(SuccessorOutcome::Blocked(reason)) => {
                self.report.blocked.push(BlockedGap { key, reason })
            }
            // The default moved on: the run stops instead of committing an old
            // target against a new default.
            Err(SuccessorError::DefaultChanged { .. }) => {
                return self.close_run(PolicyStatus::Superseded);
            }
            // This node is mid-transition, so every evaluation this pass made is
            // stale. The run stays active and a later pass resumes it.
            Err(SuccessorError::SubjectDrift) => return self.finish(),
            // Concurrent head, id, intent and commit races are replanned next pass.
            Err(
                SuccessorError::HeadConflict { .. }
                | SuccessorError::VersionCollision(_)
                | SuccessorError::IntentConflict
                | SuccessorError::Storage(StorageError::TransactionConflict),
            ) => self.report.replanned += 1,
            // The range moved or was fenced after the scan: the mint refused it, nothing was
            // written, and a later pass plans the key only if this node coordinates it again.
            Err(SuccessorError::Distribution(error))
                if error.moved_away()
                    || matches!(error, GuardError::Route(RouteError::StaleRange(_))) =>
            {
                self.report.replanned += 1
            }
            // A head that lost its version or became a delete marker is retained
            // as a blocked gap: the pass must not claim it as completed.
            Err(SuccessorError::HeadDeleted | SuccessorError::VersionMissing) => {
                self.report.blocked.push(BlockedGap {
                    key,
                    reason: PolicyBlockedReason::SourceUnavailable,
                })
            }
            Err(error) => return Err(error.into()),
        }
        self.mint_next()
    }

    /// Converged only when every page of a full rescan from the start found nothing to do.
    fn after_page(&mut self) -> BulkTurn {
        let start = self.config.start_after.as_ref();
        let clean = start.is_none_or(|start| start.last() == Some(&CLEAN_MARK))
            && self.report.minted == 0
            && self.report.replanned == 0
            && self.report.blocked.is_empty();
        if clean && let Some(cursor) = self.report.cursor.as_mut() {
            *cursor = [cursor.as_ref(), &[CLEAN_MARK]].concat().into();
        }
        if !clean || !self.report.complete {
            return self.finish();
        }
        self.close_run(PolicyStatus::Completed)
    }

    fn close_run(&mut self, status: PolicyStatus) -> BulkTurn {
        let close = CloseRun {
            operation_id: self.config.operation_id,
            status,
            written: None,
        };
        self.call(BulkState::Close, IoCall::child(close))
    }
}

/// What the capture transaction leaves the pass with.
#[derive(Clone, Debug, PartialEq)]
struct CapturedRun {
    run: PolicyBulkRun,
    group_id: GroupId,
    binding: Option<DistributionBinding>,
}

/// The run's own transaction: capturing and superseding are compare-and-set writes against the
/// row it just read.
#[derive(Debug, PartialEq)]
struct CaptureRun {
    operation_id: Ulid,
    bucket: String,
    group_id: GroupId,
    written: Option<CapturedRun>,
}

impl Operation for CaptureRun {
    type Output = CapturedRun;
    type Error = BulkError;

    fn first(&mut self) -> CaptureTurn {
        let reads = vec![
            (
                S3_BUCKET_KEYSPACE,
                Key::from(self.bucket.as_bytes().to_vec()),
            ),
            (
                BULK_RUN_KEYSPACE,
                Key::from(PolicyBulkRun::key(self.operation_id)?),
            ),
        ];
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> CaptureTurn {
        match self.written.take() {
            Some(captured) => {
                result.done()?;
                Ok(Next::Done(captured))
            }
            None => self.rows_read(values::<2>(result)?),
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl CaptureRun {
    fn rows_read(&mut self, [bucket, run]: [Option<Value>; 2]) -> CaptureTurn {
        let bucket = bucket.ok_or(BulkError::NoSuchBucket)?;
        let bucket = BucketInfo::from_bytes(bucket.as_ref())?;
        // The authorized group was read before this transaction: a bucket
        // recreated for another group must not inherit that admin's authority.
        if bucket.group_id != self.group_id {
            return Err(BulkError::BucketChanged);
        }
        let stored = (run.as_deref())
            .map(PolicyBulkRun::from_bytes)
            .transpose()?;
        let captured = |run| CapturedRun {
            run,
            group_id: bucket.group_id,
            binding: bucket.distribution.clone(),
        };
        let Some(run) = stored else {
            return self.write_run(captured(PolicyBulkRun {
                operation_id: self.operation_id,
                bucket: self.bucket.clone(),
                bucket_identity: bucket.identity(),
                generation: bucket.placement_policy_generation,
                target_refs: bucket.placement_policies.clone(),
                status: PolicyStatus::Active,
            }));
        };
        if run.bucket != self.bucket || run.bucket_identity != bucket.identity() {
            return Err(BulkError::BucketChanged);
        }
        // A default change ends the run: one pass never mixes two policies.
        if run.generation != bucket.placement_policy_generation
            || run.target_refs != bucket.placement_policies
        {
            let mut superseded = run;
            superseded.status = PolicyStatus::Superseded;
            return self.write_run(captured(superseded));
        }
        Ok(Next::Done(captured(run)))
    }

    fn write_run(&mut self, captured: CapturedRun) -> CaptureTurn {
        let row = run_row(&captured.run)?;
        self.written = Some(captured);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// Status transitions are compare-and-set: only an active run moves on, so a replayed or
/// concurrent pass cannot revive or downgrade a finished one. Outputs the stored run.
#[derive(Debug, PartialEq)]
struct CloseRun {
    operation_id: Ulid,
    status: PolicyStatus,
    written: Option<PolicyBulkRun>,
}

impl Operation for CloseRun {
    type Output = Option<PolicyBulkRun>;
    type Error = BulkError;

    fn first(&mut self) -> CloseTurn {
        let key = PolicyBulkRun::key(self.operation_id)?;
        Ok(Next::Call(read_row(BULK_RUN_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> CloseTurn {
        if let Some(run) = self.written.take() {
            result.done()?;
            return Ok(Next::Done(Some(run)));
        }
        let stored = result.value()?;
        let stored = stored
            .as_deref()
            .map(PolicyBulkRun::from_bytes)
            .transpose()?;
        let Some(mut run) = stored else {
            return Ok(Next::Done(None));
        };
        if run.status != PolicyStatus::Active {
            return Ok(Next::Done(Some(run)));
        }
        run.status = self.status;
        let row = run_row(&run)?;
        self.written = Some(run);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// One head this pass observed, with the durable intent it is minted under.
#[derive(Clone, Debug, PartialEq)]
struct Candidate {
    key: String,
    pointer: CurrentVersionPointer,
    /// Refs the observed head already carries; the union mint needs them
    /// resolved before it can decide.
    refs: Vec<PlacementPolicyRef>,
    intent: Option<PolicyIntent>,
}

/// Only the resolutions one object's mint may evaluate. A pass accumulates every
/// page's resolutions, while one evaluation is bounded to the refs of that
/// object and the captured target.
fn mint_resolutions(
    resolved: &BTreeMap<Ulid, PolicyResolution>,
    refs: &[PlacementPolicyRef],
    target: &[PlacementPolicyRef],
) -> BTreeMap<Ulid, PolicyResolution> {
    refs.iter()
        .chain(target)
        .filter_map(|policy_ref| {
            resolved
                .get(&policy_ref.policy_id)
                .map(|resolution| (policy_ref.policy_id, resolution.clone()))
        })
        .collect()
}

fn run_row(run: &PolicyBulkRun) -> Result<(&'static str, Key, Value), ConversionError> {
    Ok((
        BULK_RUN_KEYSPACE,
        PolicyBulkRun::key(run.operation_id)?.into(),
        run.to_bytes()?.into(),
    ))
}

fn covered(version: &BlobVersion, target: &[PlacementPolicyRef]) -> bool {
    target
        .iter()
        .all(|policy| version.placement_policies.contains(policy))
}

/// Exit gate for step 6: a default applies to current heads by minting
/// successors, never by rewriting a stored version, and a run that cannot act
/// keeps the object as a resumable gap.
#[cfg(test)]
#[path = "bulk_tests.rs"]
mod tests;
