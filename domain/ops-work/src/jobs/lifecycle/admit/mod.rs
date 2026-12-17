//! Admits one submission locally, committing the spec and the claim in a single transaction.
//! A matching claim replays the alias, and a conflicting claim stays visible to the caller.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod forwarded;
pub mod here;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::compute::quota::QuotaDenied;
use aruna_core::document::DocumentTarget;
use aruna_core::effects::{JobRecordFrame, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    ADMISSION_QUOTA_KEYSPACE, DEADLINE_INDEX_KEYSPACE, FAMILY_ALIAS_KEYSPACE,
    FAMILY_OUTBOX_KEYSPACE, FAMILY_PROJECTION_KEYSPACE, FAMILY_RECORD_KEYSPACE,
    FAMILY_TOMBSTONE_KEYSPACE, JOB_INDEX_KEYSPACE, JOB_KEYSPACE, SUBMISSION_CLOSURE_KEYSPACE,
    WITNESS_DEADLINE_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::values;
use aruna_core::structs::execution::job::family::{
    JobFamilyId, JobFamilyRecord, JobRecordEnvelope, LogicalJobSpec, RecordVerdict,
    SubmissionClaim, SubmissionId,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{JobPayload, plugin_tag};
use aruna_core::structs::execution::job::local::{
    JobRecord, WorkspaceMode, job_record_key, owner_index_key,
};
use aruna_core::structs::execution::job::prune::FamilyTombstone;
use aruna_core::structs::execution::job::record_keys::{
    alias_key, family_prefix, prune_rows, record_key, submission_prefix,
};
use aruna_core::structs::execution::job::record_rows::{
    OutboxEntry, ProjectionCache, from_bytes, to_bytes,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{Key, Value};
use tracing::{debug, warn};

use super::closure::closure_key;
use super::witness::arm::{WitnessDeadline, deadline_index_key, deadline_key};
use super::{LifecycleError, stored_view};
use crate::jobs::records::verify::{Evidence, FamilyView};
use crate::jobs::records::{RECORD_PAGE_SIZE, RecordStoreError};
use crate::jobs::store::store_call::OutsideRead;
use aruna_core::job_request::workspace_of;

/// The alias this node would mint, with the records it already signed for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionCandidate {
    pub job_id: JobId,
    pub spec: JobRecordFrame,
    pub claim: JobRecordFrame,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmitSubmissionConfig {
    pub realm_id: RealmId,
    pub local_node_id: NodeId,
    pub submission_id: SubmissionId,
    pub request_digest: [u8; 32],
    pub candidate: Box<AdmissionCandidate>,
    pub now_ms: u64,
    /// A standing-quota refusal evaluated before the transaction. It applies
    /// only to a fresh admission: a replayed claim settles before this check.
    pub quota_refusal: Option<QuotaDenied>,
    /// The group revision that the successful quota check observed.
    pub quota_revision: Option<u64>,
    /// A plugin task is admitted only until this unix ms, on this node's clock.
    pub admit_by: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmittedSubmission {
    /// The canonical alias of this request family at this node.
    pub job_id: JobId,
    pub family: JobFamilyId,
    /// False when a matching claim was already known here.
    pub created: bool,
}

/// Reads the realm view outside any transaction; the claim scan, the quota and the writes run
/// in one write transaction, which the runner opens at the first row call.
#[derive(Debug, PartialEq)]
pub struct AdmitSubmissionOperation {
    config: AdmitSubmissionConfig,
    view: Option<FamilyView>,
    /// The realm config row the view came from, read again in the transaction as its fence.
    config_row: Option<Value>,
    claims: Vec<(JobFamilyId, SubmissionClaim)>,
    quota_revision: u64,
    cache: Option<ProjectionCache>,
    state: AdmitState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdmitState {
    ReadConfig,
    ReadTombstone,
    Scan,
    ReadClosure,
    ReadQuota,
    ReadCache,
    Write,
}

type Step = Result<Next<AdmittedSubmission>, LifecycleError>;

impl Operation for AdmitSubmissionOperation {
    type Output = AdmittedSubmission;
    type Error = LifecycleError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    /// Every run reads the clock again, so a retry meets the admission deadline.
    fn stamp(&mut self, now_ms: u64) {
        self.config.now_ms = self.config.now_ms.max(now_ms);
    }

    fn expected_error(error: &Self::Error) -> bool {
        matches!(
            error,
            LifecycleError::IdempotencyConflict { .. }
                | LifecycleError::AdmissionClosed
                | LifecycleError::NotHolder
                | LifecycleError::RealmConfigMissing
                | LifecycleError::Store(RecordStoreError::UnknownAlias)
        )
    }

    fn first(&mut self) -> Step {
        let config = DocumentTarget::RealmConfig {
            realm_id: self.config.realm_id,
        };
        Ok(Next::Call(OutsideRead::call(StorageEffect::Read {
            key_space: config.storage_keyspace(),
            key: config.storage_key(),
            txn_id: None,
        })))
    }

    fn next(&mut self, result: IoResult) -> Step {
        match (self.state, result) {
            (AdmitState::ReadConfig, result) => match OutsideRead::answer(result)? {
                StorageEvent::ReadResult { value, .. } => {
                    self.config_row.clone_from(&value);
                    self.view = stored_view(value, self.config.realm_id, self.family())?;
                    if self.view.is_none() {
                        return Err(LifecycleError::NotHolder);
                    }
                    self.read_tombstone()
                }
                StorageEvent::Error { error } => Err(error.into()),
                other => {
                    let got = Event::Storage(other).label();
                    Err(self.unexpected("realm config read", got))
                }
            },
            (AdmitState::ReadTombstone, result) => {
                let [tombstone] = values::<1>(result)?;
                let tombstone = tombstone.and_then(|row| from_bytes::<FamilyTombstone>(&row).ok());
                if tombstone.is_some_and(|tombstone| !tombstone.finished) {
                    return Err(LifecycleError::Pruning);
                }
                self.scan(None)
            }
            (AdmitState::Scan, IoResult::Page { rows, next }) => {
                self.keep_claims(rows)?;
                match next {
                    Some(after) => self.scan(Some(after)),
                    None => self.decide(),
                }
            }
            (AdmitState::ReadClosure, result) => self.closed(result),
            (AdmitState::ReadQuota, result) => self.read_cache(result),
            (AdmitState::ReadCache, result) => {
                let [value, config] = values::<2>(result)?;
                // A membership change since the view was read reruns the admission on the new
                // one; a later change conflicts this transaction's read of the row.
                if config != self.config_row {
                    return Err(StorageError::TransactionConflict.into());
                }
                self.cache = value
                    .as_ref()
                    .and_then(|value| ProjectionCache::decode(value));
                if value.is_some() && self.cache.is_none() {
                    warn!("Job projection cache is unreadable");
                }
                // Verifies the two records this node signed against its own local view,
                // then commits them, the alias row, and their replication entries together.
                self.state = AdmitState::Write;
                Ok(Next::Call(IoCall::Write(self.batch_writes()?)))
            }
            (AdmitState::Write, IoResult::Done) => {
                Ok(Next::Done(self.settle(self.config.candidate.job_id, true)))
            }
            (state, other) => Err(LifecycleError::unexpected(
                &state,
                "a result of this step",
                other.label(),
            )),
        }
    }
}

impl AdmitSubmissionOperation {
    pub fn new(config: AdmitSubmissionConfig) -> Self {
        Self {
            config,
            view: None,
            config_row: None,
            claims: Vec::new(),
            quota_revision: 0,
            cache: None,
            state: AdmitState::ReadConfig,
        }
    }

    fn family(&self) -> JobFamilyId {
        JobFamilyId {
            submission_id: self.config.submission_id,
            request_digest: self.config.request_digest,
        }
    }

    /// A family still being deleted here answers before its old claims could be replayed.
    fn read_tombstone(&mut self) -> Step {
        self.state = AdmitState::ReadTombstone;
        let row = (FAMILY_TOMBSTONE_KEYSPACE, family_prefix(&self.family()));
        Ok(Next::Call(IoCall::Read(vec![row])))
    }

    /// Claims of every request family under this submission, so a replay and an
    /// idempotency conflict are both decided from the same transaction scan.
    fn scan(&mut self, after: Option<Key>) -> Step {
        self.state = AdmitState::Scan;
        Ok(Next::Call(IoCall::Page {
            space: FAMILY_RECORD_KEYSPACE,
            prefix: submission_prefix(self.config.submission_id),
            after,
            limit: RECORD_PAGE_SIZE,
        }))
    }

    fn keep_claims(&mut self, values: Vec<(Key, Value)>) -> Result<(), LifecycleError> {
        for (_, value) in values {
            let envelope = from_bytes::<JobRecordEnvelope>(&value)?;
            if let JobFamilyRecord::Claim(claim) = &envelope.record {
                self.claims.push((envelope.family(), *claim));
            }
        }
        Ok(())
    }

    /// The canonical alias of one family: the smallest claim key, exactly the
    /// order the reducer selects, so a replay never depends on arrival order.
    fn canonical(&self, family: JobFamilyId) -> Option<JobId> {
        self.claims
            .iter()
            .filter(|(claimed, _)| *claimed == family)
            .min_by_key(|(_, claim)| claim.order_key())
            .map(|(_, claim)| claim.job_id)
    }

    fn conflicting(&self) -> Option<JobId> {
        let family = self.family();
        self.claims
            .iter()
            .filter(|(claimed, _)| *claimed != family)
            .min_by_key(|(_, claim)| claim.order_key())
            .map(|(_, claim)| claim.job_id)
    }

    fn decide(&mut self) -> Step {
        if let Some(job_id) = self.canonical(self.family()) {
            return Ok(Next::Done(self.settle(job_id, false)));
        }
        if let Some(existing_job_id) = self.conflicting() {
            return Err(LifecycleError::IdempotencyConflict { existing_job_id });
        }
        // A plugin task's closure row is read in this transaction, so an answer of "absent"
        // that commits first makes this admission conflict and its retry refuse.
        if self.tagged() {
            self.state = AdmitState::ReadClosure;
            let closure = closure_key(self.config.submission_id);
            let read = (SUBMISSION_CLOSURE_KEYSPACE, closure);
            return Ok(Next::Call(IoCall::Read(vec![read])));
        }
        self.quota()
    }

    /// Whether the request is a plugin task's: only those have deadlines and closure rows.
    fn tagged(&self) -> bool {
        match &self.config.candidate.spec.envelope().record {
            JobFamilyRecord::Spec(spec) => plugin_tag(&spec.payload.tags).is_some(),
            _ => false,
        }
    }

    /// A fresh admission of a plugin task is too late with a closure row, past its deadline
    /// here, or without one; a replay was answered before.
    fn closed(&mut self, result: IoResult) -> Step {
        let [closure] = values::<1>(result)?;
        let late = (self.config.admit_by).is_none_or(|admit_by| self.config.now_ms > admit_by);
        if closure.is_some() || late {
            return Err(LifecycleError::AdmissionClosed);
        }
        self.quota()
    }

    fn quota(&mut self) -> Step {
        if let Some(denied) = self.config.quota_refusal.take() {
            return Err(LifecycleError::QuotaDenied(denied));
        }
        let JobFamilyRecord::Spec(spec) = &self.config.candidate.spec.envelope().record else {
            return Err(LifecycleError::NotHolder);
        };
        let quota = (
            ADMISSION_QUOTA_KEYSPACE,
            Key::from(spec.group_id.to_bytes().as_slice()),
        );
        let fence = aruna_ops_identity::groups::fence::group_fence_key(spec.group_id);
        self.state = AdmitState::ReadQuota;
        Ok(Next::Call(IoCall::Read(vec![quota, fence])))
    }

    /// Checks the group still accepts writes and that the quota revision is the one the
    /// caller's check observed, then reads the projection cache.
    fn read_cache(&mut self, result: IoResult) -> Step {
        let [quota, fence] = values::<2>(result)?;
        aruna_core::structs::identity::group_delete::check_group_write(fence.as_deref())?;
        self.quota_revision = match quota {
            Some(value) => from_bytes::<u64>(&value)?,
            None => 0,
        };
        if self
            .config
            .quota_revision
            .is_some_and(|expected| expected != self.quota_revision)
        {
            return Err(StorageError::TransactionConflict.into());
        }
        self.state = AdmitState::ReadCache;
        let config = DocumentTarget::RealmConfig {
            realm_id: self.config.realm_id,
        };
        let cache = (FAMILY_PROJECTION_KEYSPACE, family_prefix(&self.family()));
        let fence = (config.storage_keyspace(), config.storage_key());
        Ok(Next::Call(IoCall::Read(vec![cache, fence])))
    }

    fn batch_writes(&self) -> Result<Vec<(&'static str, Key, Value)>, LifecycleError> {
        let Some(view) = self.view.as_ref() else {
            return Err(LifecycleError::NotHolder);
        };
        if !view.holds(self.config.local_node_id) {
            return Err(LifecycleError::NotHolder);
        }
        let spec = self.config.candidate.spec.envelope();
        let claim = self.config.candidate.claim.envelope();
        let JobFamilyRecord::Spec(stored) = &spec.record else {
            return Err(LifecycleError::NotHolder);
        };
        authentic(spec.verify(&view.context(Evidence::default(), None))?)?;
        authentic(claim.verify(&view.context(spec_evidence(stored), None))?)?;

        let mut writes: Vec<(&'static str, Key, Value)> = Vec::new();
        for envelope in [spec, claim] {
            let key = record_key(&envelope.key());
            writes.push((
                FAMILY_RECORD_KEYSPACE,
                key.clone(),
                Value::from(to_bytes(envelope)?.as_slice()),
            ));
            writes.push((
                FAMILY_OUTBOX_KEYSPACE,
                key,
                Value::from(
                    to_bytes(&OutboxEntry {
                        queued_at_ms: self.config.now_ms,
                        delivered: Vec::new(),
                        next_holder: 0,
                        rejections: 0,
                    })?
                    .as_slice(),
                ),
            ));
        }
        writes.extend(prune_rows(&self.family(), self.config.now_ms));
        writes.push((
            FAMILY_ALIAS_KEYSPACE,
            alias_key(self.config.candidate.job_id, &self.family()),
            Value::from(claim.key().to_bytes().as_slice()),
        ));
        writes.push((
            FAMILY_PROJECTION_KEYSPACE,
            family_prefix(&self.family()),
            Value::from(to_bytes(&ProjectionCache::invalidated(self.cache.as_ref()))?.as_slice()),
        ));
        let record = logical_record(stored);
        writes.push((
            JOB_KEYSPACE,
            job_record_key(record.job_id),
            Value::from(record.to_bytes()?.as_slice()),
        ));
        writes.push((
            JOB_INDEX_KEYSPACE,
            owner_index_key(record.created_by, record.created_at_ms, record.job_id),
            Value::from(Vec::<u8>::new().as_slice()),
        ));
        writes.push((
            ADMISSION_QUOTA_KEYSPACE,
            Key::from(stored.group_id.to_bytes().as_slice()),
            Value::from(to_bytes(&self.quota_revision.saturating_add(1))?.as_slice()),
        ));
        // The admitting holder ranks first, so its deadline is due now. Committed with the
        // claim, an accepted family always has one; a later arm only brings it forward.
        let now_ms = self.config.now_ms;
        let deadline = WitnessDeadline {
            due_at_ms: now_ms,
            rank: 0,
        };
        let deadline = Value::from(to_bytes(&deadline)?.as_slice());
        let family = self.family();
        writes.push((
            WITNESS_DEADLINE_KEYSPACE,
            deadline_key(&family, now_ms),
            deadline.clone(),
        ));
        writes.push((
            DEADLINE_INDEX_KEYSPACE,
            deadline_index_key(&family),
            deadline,
        ));
        Ok(writes)
    }

    fn settle(&self, job_id: JobId, created: bool) -> AdmittedSubmission {
        debug!(job_id = %job_id, created, "Submission admission decided");
        AdmittedSubmission {
            job_id,
            family: self.family(),
            created,
        }
    }

    fn unexpected(&self, expected: &'static str, got: &'static str) -> LifecycleError {
        LifecycleError::unexpected(&self.state, expected, got)
    }
}

/// A record this node signed itself must verify as replicated authority; local
/// evidence or a missing predecessor means it may not be admitted here.
fn authentic(verdict: RecordVerdict) -> Result<(), LifecycleError> {
    match verdict {
        RecordVerdict::Authentic => Ok(()),
        _ => Err(LifecycleError::NotHolder),
    }
}

fn spec_evidence(spec: &LogicalJobSpec) -> Evidence<'_> {
    Evidence {
        spec: Some(spec),
        ..Evidence::default()
    }
}

fn logical_record(spec: &LogicalJobSpec) -> JobRecord {
    let (mode, bucket) = workspace_of(&spec.payload);
    let mut record = JobRecord::new(
        spec.job_id,
        JobPayload::Execution(spec.payload.clone()),
        spec.created_by,
        spec.origin_node_id,
        spec.created_at_ms,
        spec.created_at_ms,
        None,
    );
    record.retention_ms = spec.retention_ms;
    record.workspace_mode = mode;
    record.workspace_bucket = match mode {
        WorkspaceMode::Existing => bucket,
        WorkspaceMode::None => None,
    };
    record.session = spec.session.clone();
    record
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::tests::records::{Family, REALM};

    // A result the current step cannot use fails the admission.
    #[test]
    fn rejects_unfit_result() {
        let family = Family::new([1u8; 32]);
        let spec = family.spec();
        let job_id = spec.job_id;
        let claim = family.claim(&spec);
        let sign = |record| {
            JobRecordFrame::new(family.sign(&family.holder, record)).expect("bounded record")
        };
        let mut operation = AdmitSubmissionOperation::new(AdmitSubmissionConfig {
            realm_id: REALM,
            local_node_id: family.holder.public(),
            submission_id: family.submission_id,
            request_digest: family.request_digest,
            candidate: Box::new(AdmissionCandidate {
                job_id,
                spec: sign(JobFamilyRecord::Spec(Box::new(spec.clone()))),
                claim: sign(JobFamilyRecord::Claim(claim)),
            }),
            now_ms: 3_000,
            quota_refusal: None,
            quota_revision: None,
            admit_by: None,
        });
        assert_eq!(
            operation.transaction(),
            aruna_core::operation::TransactionMode::Write
        );
        // A child reads the config, so the admission's transaction does not start with it.
        assert!(matches!(
            operation.first(),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert!(operation.next(IoResult::Done).is_err());
    }

    // A realm config that changed after the view was read conflicts the admission before it
    // writes, so its rerun decides on the new membership.
    #[test]
    fn fences_realm_config() {
        use crate::tests::records::actor;
        use aruna_core::calls::{ChildOutcome, IoError};
        use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
        let family = Family::new([2u8; 32]);
        let spec = family.spec();
        let claim = family.claim(&spec);
        let sign = |record| {
            JobRecordFrame::new(family.sign(&family.holder, record)).expect("bounded record")
        };
        let mut operation = AdmitSubmissionOperation::new(AdmitSubmissionConfig {
            realm_id: REALM,
            local_node_id: family.holder.public(),
            submission_id: family.submission_id,
            request_digest: family.request_digest,
            candidate: Box::new(AdmissionCandidate {
                job_id: spec.job_id,
                spec: sign(JobFamilyRecord::Spec(Box::new(spec.clone()))),
                claim: sign(JobFamilyRecord::Claim(claim)),
            }),
            now_ms: 3_000,
            quota_refusal: None,
            quota_revision: None,
            admit_by: None,
        });
        let config = (family.config)
            .to_bytes(&actor(family.holder.public()))
            .expect("config encodes");
        operation.first().expect("config read");
        let read = StorageEvent::ReadResult {
            key: Key::from([0u8].as_slice()),
            value: Some(Value::from(config.as_slice())),
        };
        let mut turn = operation.next(IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(read))));
        let changed = Some(Value::from([1u8].as_slice()));
        let failed = loop {
            let result = match turn {
                Ok(Next::Call(IoCall::Read(reads))) => {
                    let fence = |(space, _): &(&'static str, Key)| {
                        (*space == REALM_CONFIG_KEYSPACE)
                            .then(|| changed.clone())
                            .flatten()
                    };
                    IoResult::Values(reads.iter().map(fence).collect())
                }
                Ok(Next::Call(IoCall::Page { .. })) => IoResult::Page {
                    rows: Vec::new(),
                    next: None,
                },
                other => break other,
            };
            turn = operation.next(result);
        };
        assert!(matches!(
            failed,
            Err(LifecycleError::Storage(StorageError::TransactionConflict))
        ));
    }
}
