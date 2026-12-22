//! Appends one immutable job record after checking its frame, signature, and evidence.
//! All writes of one append commit together or not at all.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, VecDeque};

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::JobRecordFrame;
use aruna_core::errors::StorageError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    FAMILY_ALIAS_KEYSPACE, FAMILY_CONFLICT_KEYSPACE, FAMILY_OUTBOX_KEYSPACE,
    FAMILY_PENDING_KEYSPACE, FAMILY_PROJECTION_KEYSPACE, FAMILY_RECORD_KEYSPACE,
    FAMILY_TOMBSTONE_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::family::{
    JobFamilyId, JobFamilyRecord, JobRecordEnvelope, JobRecordKey, JobRecordKind, LocalExecution,
};
use aruna_core::structs::execution::job::identity::RETENTION_MS;
use aruna_core::structs::execution::job::prune::{FamilyTombstone, TOMBSTONE_RETENTION_MS};
use aruna_core::structs::execution::job::record_keys::{
    alias_key, conflict_key, family_prefix, kind_prefix, prune_rows_at, record_key,
};
use aruna_core::structs::execution::job::record_rows::{
    OutboxEntry, PendingRecord, ProjectionCache, from_bytes, to_bytes,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::{GroupId, Key, Value};
use tracing::debug;

use super::admit::{
    Admission, AppendPlan, FamilyState, MAX_PENDING_RECORDS, admitted_aliases, plan_bundle,
    relayable,
};
use super::verify::{EvidencePlan, FamilyView};
use super::{MAX_EVIDENCE_ROWS, RECORD_PAGE_SIZE, RecordStoreError};
use crate::jobs::store::mutation_error::JobMutationError;
use crate::jobs::store::store_call::RowRead;

type Step = Result<Next<AppendOutcome>, RecordStoreError>;

/// Where one candidate record came from. The transport peer is authenticated
/// separately from the envelope's publisher and is audit data only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordOrigin {
    /// Published by this node itself.
    Local,
    /// Relayed by an authenticated peer, which is never its author.
    Peer(NodeId),
    /// Handed over by an authenticated peer, which vouches for the author. That counts only while
    /// this node's config names the peer as a holder, or as one a cutover replaced.
    Handover(NodeId),
}

#[derive(Debug, Clone, PartialEq)]
pub struct AppendRecordConfig {
    pub realm_id: RealmId,
    pub local_node_id: NodeId,
    pub record: JobRecordFrame,
    /// This node's own fenced execution, when it is publishing its own output
    /// record before the replicated launch chain exists.
    pub local: Option<LocalExecution>,
    pub origin: RecordOrigin,
    pub now_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendOutcome {
    pub key: JobRecordKey,
    pub digest: [u8; 32],
    pub admission: Admission,
    /// Records that became visible, including pending ones this append admitted.
    pub admitted: usize,
    /// True when the local holder view could not be resolved, so the record was
    /// deferred rather than judged.
    pub deferred: bool,
}

/// Reads the realm view outside any transaction; every family read and write runs in one write
/// transaction, which the runner opens at the first row call and commits on success.
#[derive(Debug, PartialEq)]
pub struct AppendRecordOperation {
    config: AppendRecordConfig,
    view: Option<FamilyView>,
    /// The realm config row the view came from, read again in the transaction as its fence.
    config_row: Option<Value>,
    stored: BTreeMap<JobRecordKey, JobRecordEnvelope>,
    retained: Vec<(JobRecordKey, PendingRecord)>,
    cache: Option<ProjectionCache>,
    plan: Option<AppendPlan>,
    /// Record kinds still to be paged whole, in key order.
    scans: VecDeque<JobRecordKind>,
    cursor: Option<Key>,
    scanned: usize,
    /// The record rows of the pending batch read, in the order they were asked for.
    asked: Vec<Key>,
    outcome: Option<AppendOutcome>,
    state: AppendState,
    /// Records that travel with the candidate, such as the spec it binds.
    attached: Vec<JobRecordEnvelope>,
    tombstone: Option<FamilyTombstone>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AppendState {
    ReadConfig,
    ReadRow,
    ScanPending,
    ReadPending,
    ReadEvidence,
    ScanKind,
    Write,
    Clear,
}

impl Operation for AppendRecordOperation {
    type Output = AppendOutcome;
    type Error = RecordStoreError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn expected_error(error: &Self::Error) -> bool {
        matches!(
            error,
            RecordStoreError::RealmConfigMissing | RecordStoreError::UnknownAlias
        )
    }

    fn first(&mut self) -> Step {
        self.read_config()
    }

    fn next(&mut self, result: IoResult) -> Step {
        match (self.state, result) {
            (AppendState::ReadConfig, result @ IoResult::Child(_)) => {
                let value = result.child::<Option<Value>, JobMutationError>()?;
                let value = value.map_err(|error| StorageError::ReadError(error.to_string()))?;
                self.keep_view(value)?;
                self.read_row()
            }
            (AppendState::ReadRow, IoResult::Values(values)) => {
                self.keep_row(values)?;
                self.scan_pending()
            }
            (AppendState::ScanPending, IoResult::Page { rows, .. }) => {
                self.keep_pending(rows);
                self.read_pending()
            }
            (AppendState::ReadPending, IoResult::Values(values)) => {
                let rows = self.found(values);
                self.keep_records(rows)?;
                self.read_evidence()
            }
            (AppendState::ReadEvidence, IoResult::Values(values)) => {
                let rows = self.found(values);
                self.keep_records(rows)?;
                self.scan_kind()
            }
            (AppendState::ScanKind, IoResult::Page { rows, next }) => {
                self.scanned = self.scanned.saturating_add(rows.len());
                self.keep_records(rows)?;
                self.next_page(next)
            }
            (AppendState::Write, IoResult::Done) => self.clear_pending(),
            (AppendState::Clear, IoResult::Done) => match self.outcome.take() {
                Some(outcome) => Ok(Next::Done(outcome)),
                None => Err(RecordStoreError::NotFinished),
            },
            (state, other) => Err(RecordStoreError::unexpected(
                &state,
                "a result of this step",
                other.label(),
            )),
        }
    }
}

impl AppendRecordOperation {
    pub fn new(config: AppendRecordConfig) -> Self {
        Self {
            config,
            view: None,
            config_row: None,
            stored: BTreeMap::new(),
            retained: Vec::new(),
            cache: None,
            plan: None,
            scans: VecDeque::new(),
            cursor: None,
            scanned: 0,
            asked: Vec::new(),
            outcome: None,
            state: AppendState::ReadConfig,
            attached: Vec::new(),
            tombstone: None,
        }
    }

    /// Adds the records a peer sent along with the candidate; they are admitted before it. A
    /// record of another family is ignored.
    pub fn attach(mut self, attached: Vec<JobRecordEnvelope>) -> Self {
        let family = self.family();
        self.attached = (attached.into_iter())
            .filter(|envelope| envelope.family() == family)
            .collect();
        self
    }

    fn attached_spec(&self) -> Option<&JobRecordEnvelope> {
        (self.attached.iter()).find(|envelope| matches!(envelope.record, JobFamilyRecord::Spec(_)))
    }

    /// The group of the spec this append may start the family with.
    fn spec_group(&self) -> Option<GroupId> {
        [Some(self.envelope()), self.attached_spec()]
            .into_iter()
            .flatten()
            .find_map(|envelope| match &envelope.record {
                JobFamilyRecord::Spec(spec) => Some(spec.group_id),
                _ => None,
            })
    }

    fn envelope(&self) -> &JobRecordEnvelope {
        self.config.record.envelope()
    }

    fn family(&self) -> JobFamilyId {
        self.envelope().family()
    }

    /// The realm view is read by a child without a transaction: a config write is unrelated
    /// to this family and must not conflict every append. A storage call here would open it.
    fn read_config(&mut self) -> Step {
        self.state = AppendState::ReadConfig;
        let config = DocumentTarget::RealmConfig {
            realm_id: self.config.realm_id,
        };
        let space = config.storage_keyspace();
        let read = RowRead::new(space, config.storage_key(), |row: Option<Value>| Ok(row));
        Ok(Next::Call(IoCall::child(read)))
    }

    fn keep_view(&mut self, value: Option<Value>) -> Result<(), RecordStoreError> {
        self.config_row.clone_from(&value);
        let Some(value) = value else {
            return Err(RecordStoreError::RealmConfigMissing);
        };
        let config = RealmConfigDocument::from_bytes(&value)?;
        let sender = match self.config.origin {
            RecordOrigin::Handover(peer) => Some(peer),
            RecordOrigin::Local | RecordOrigin::Peer(_) => None,
        };
        self.view = FamilyView::resolve(&config, self.config.realm_id, self.family())
            .map(|view| view.handed_by(sender));
        Ok(())
    }

    fn read_row(&mut self) -> Step {
        self.state = AppendState::ReadRow;
        let mut reads = vec![
            (FAMILY_RECORD_KEYSPACE, record_key(&self.envelope().key())),
            (FAMILY_PROJECTION_KEYSPACE, family_prefix(&self.family())),
            // Read in this transaction, so the append after the last page sees the finished mark.
            (FAMILY_TOMBSTONE_KEYSPACE, family_prefix(&self.family())),
        ];
        if let Some(group_id) = self.spec_group() {
            reads.push(aruna_ops_identity::groups::fence::group_fence_key(group_id));
        }
        let config = DocumentTarget::RealmConfig {
            realm_id: self.config.realm_id,
        };
        reads.push((config.storage_keyspace(), config.storage_key()));
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// Keeps the candidate's own row, the projection cache and the family tombstone, and checks
    /// that a spec's group still accepts writes and the realm config is the one read first.
    fn keep_row(&mut self, mut values: Vec<Option<Value>>) -> Result<(), RecordStoreError> {
        // A membership change since the view was read reruns the append on the new one; a
        // later change conflicts this transaction's read of the row.
        let config = values.pop().ok_or(RecordStoreError::EvidenceIncomplete)?;
        if config != self.config_row {
            return Err(StorageError::TransactionConflict.into());
        }
        let mut values = values.into_iter();
        let row = values
            .next()
            .flatten()
            .map(|value| (record_key(&self.envelope().key()), value));
        if let Some(Some(value)) = values.next() {
            self.cache = ProjectionCache::decode(&value);
        }
        if let Some(Some(value)) = values.next() {
            self.tombstone = Some(from_bytes::<FamilyTombstone>(&value)?);
        }
        if self.spec_group().is_some() {
            let Some(value) = values.next() else {
                return Err(RecordStoreError::EvidenceIncomplete);
            };
            aruna_core::structs::identity::group_delete::check_group_write(value.as_deref())?;
        }
        self.keep_records(row)
    }

    fn scan_pending(&mut self) -> Step {
        self.state = AppendState::ScanPending;
        Ok(Next::Call(IoCall::Page {
            space: FAMILY_PENDING_KEYSPACE,
            prefix: family_prefix(&self.family()),
            after: None,
            limit: MAX_PENDING_RECORDS,
        }))
    }

    /// Reads the record rows of `keys` this append has not loaded yet.
    fn read_records(&mut self, state: AppendState, keys: Vec<Key>) -> Step {
        self.state = state;
        let reads = keys
            .iter()
            .map(|key| (FAMILY_RECORD_KEYSPACE, key.clone()))
            .collect();
        self.asked = keys;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// The rows the pending batch read found, dropping the keys that hold nothing.
    fn found(&mut self, values: Vec<Option<Value>>) -> Vec<(Key, Value)> {
        std::mem::take(&mut self.asked)
            .into_iter()
            .zip(values)
            .filter_map(|(key, value)| value.map(|value| (key, value)))
            .collect()
    }

    /// A pending record may already be stored under its own key by another
    /// path, so its row is read before it could ever be rewritten.
    fn read_pending(&mut self) -> Step {
        let keys: Vec<Key> = self
            .retained
            .iter()
            .filter(|(key, _)| !self.stored.contains_key(key))
            .map(|(key, _)| record_key(key))
            .collect();
        self.read_records(AppendState::ReadPending, keys)
    }

    /// The exact predecessors of every record this append judges: the candidate
    /// and each retained one. Retained records are re-judged here, so their
    /// evidence is read on every attempt, not only on first arrival.
    fn read_evidence(&mut self) -> Step {
        let mut plan = EvidencePlan::default();
        plan.extend(&self.envelope().record);
        for envelope in &self.attached {
            plan.extend(&envelope.record);
        }
        // Whether this node holds an accepted spec decides the admission rules.
        plan.kinds.insert(JobRecordKind::Spec);
        for (_, row) in &self.retained {
            plan.extend(&row.envelope.record);
        }
        self.scans = plan.kinds.into_iter().collect();
        let keys: Vec<Key> = plan
            .keys
            .iter()
            .filter(|key| !self.stored.contains_key(key))
            .map(record_key)
            .collect();
        self.read_records(AppendState::ReadEvidence, keys)
    }

    /// Pages one whole record kind. A predecessor selected by digest or by an
    /// id no key carries is absent only once its kind has been read to the end,
    /// so this follows the continuation instead of stopping at one page.
    fn scan_kind(&mut self) -> Step {
        let Some(kind) = self.scans.front().copied() else {
            return self.plan_writes();
        };
        self.state = AppendState::ScanKind;
        Ok(Next::Call(IoCall::Page {
            space: FAMILY_RECORD_KEYSPACE,
            prefix: kind_prefix(&self.family(), kind),
            after: self.cursor.clone(),
            limit: RECORD_PAGE_SIZE,
        }))
    }

    /// Continues the current kind, moves to the next one, or plans the writes.
    /// Reaching the row budget with pages left fails closed: a partial evidence
    /// set would read as a missing predecessor.
    fn next_page(&mut self, next: Option<Key>) -> Step {
        match next {
            Some(_) if self.scanned >= MAX_EVIDENCE_ROWS => {
                Err(RecordStoreError::EvidenceIncomplete)
            }
            Some(cursor) => {
                self.cursor = Some(cursor);
                self.scan_kind()
            }
            None => {
                self.cursor = None;
                self.scans.pop_front();
                self.scan_kind()
            }
        }
    }

    /// Every loaded row is authority for this admission, so an undecodable key
    /// or value fails the append instead of silently shrinking the evidence.
    fn keep_records(
        &mut self,
        values: impl IntoIterator<Item = (Key, Value)>,
    ) -> Result<(), RecordStoreError> {
        for (key, value) in values {
            let record_key = JobRecordKey::from_bytes(&key)?;
            self.stored
                .insert(record_key, from_bytes::<JobRecordEnvelope>(&value)?);
        }
        Ok(())
    }

    fn keep_pending(&mut self, values: Vec<(Key, Value)>) {
        for (key, value) in values {
            let Ok(record_key) = JobRecordKey::from_bytes(&key) else {
                continue;
            };
            if let Ok(row) = from_bytes::<PendingRecord>(&value) {
                self.retained.push((record_key, row));
            }
        }
    }

    /// Builds the plan and emits its writes. A no-op admission writes nothing, so its
    /// transaction commits only reads.
    fn plan_writes(&mut self) -> Step {
        let relayed = match self.config.origin {
            RecordOrigin::Local => None,
            RecordOrigin::Peer(peer) | RecordOrigin::Handover(peer) => Some(peer),
        };
        let state = FamilyState {
            view: self.view.as_ref(),
            stored: &self.stored,
            local: self.config.local.as_ref(),
            now_ms: self.config.now_ms,
            tombstone: self.tombstone.as_ref(),
        };
        let candidate = self.envelope().clone();
        let (admission, plan) =
            plan_bundle(&state, &self.retained, candidate, &self.attached, relayed);
        let writes = self.batch_writes(&plan)?;
        self.plan = Some(plan);
        let outcome = self.settle(admission);
        if writes.is_empty() {
            return Ok(Next::Done(outcome));
        }
        self.outcome = Some(outcome);
        self.state = AppendState::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn batch_writes(
        &self,
        plan: &AppendPlan,
    ) -> Result<Vec<(&'static str, Key, Value)>, RecordStoreError> {
        let mut writes: Vec<(&'static str, Key, Value)> = Vec::new();
        for admitted in &plan.admitted {
            let key = admitted.envelope.key();
            writes.push((
                FAMILY_RECORD_KEYSPACE,
                record_key(&key),
                Value::from(to_bytes(&admitted.envelope)?.as_slice()),
            ));
        }
        for (claim_key, job_id) in admitted_aliases(plan) {
            writes.push((
                FAMILY_ALIAS_KEYSPACE,
                alias_key(job_id, &claim_key.family),
                Value::from(claim_key.to_bytes().as_slice()),
            ));
        }
        for key in self.relayed(plan) {
            writes.push((
                FAMILY_OUTBOX_KEYSPACE,
                record_key(&key),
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
        for (key, row) in &plan.pending {
            writes.push((
                FAMILY_PENDING_KEYSPACE,
                record_key(key),
                Value::from(to_bytes(row)?.as_slice()),
            ));
        }
        for (key, row) in &plan.conflicts {
            writes.push((
                FAMILY_CONFLICT_KEYSPACE,
                conflict_key(key, &row.envelope.digest()?),
                Value::from(to_bytes(row)?.as_slice()),
            ));
        }
        if !plan.admitted.is_empty() || !plan.pending.is_empty() {
            // A pending row keeps its first sight across re-arrivals, so it bounds the due time.
            let kept = (self.retained.iter())
                .filter(|(key, _)| !plan.cleared.contains(key))
                .chain(plan.pending.iter());
            let expiry =
                kept.map(|(_, row)| row.first_seen_ms.saturating_add(TOMBSTONE_RETENTION_MS));
            let written = self.config.now_ms.saturating_add(RETENTION_MS);
            writes.extend(prune_rows_at(
                &self.family(),
                expiry.fold(written, u64::min),
            ));
        }
        if !plan.admitted.is_empty() {
            writes.push((
                FAMILY_PROJECTION_KEYSPACE,
                family_prefix(&self.family()),
                Value::from(
                    to_bytes(&ProjectionCache::invalidated(self.cache.as_ref()))?.as_slice(),
                ),
            ));
        }
        Ok(writes)
    }

    /// The admitted records this node sends on: its own, and every one while it hands the family
    /// over, since one may arrive after the others were queued. A holder's records are there.
    fn relayed(&self, plan: &AppendPlan) -> Vec<JobRecordKey> {
        let local = self.config.local_node_id;
        let handing = self.view.as_ref().is_some_and(|view| {
            let held = match self.config.origin {
                RecordOrigin::Peer(peer) | RecordOrigin::Handover(peer) => view.holds(peer),
                RecordOrigin::Local => false,
            };
            view.departed(local) && !held
        });
        if !handing {
            return relayable(plan, local);
        }
        (plan.admitted.iter())
            .filter(|admitted| admitted.authentic)
            .map(|admitted| admitted.envelope.key())
            .collect()
    }

    fn clear_pending(&mut self) -> Step {
        let deletes: Vec<(&'static str, Key)> = self
            .plan
            .as_ref()
            .map(|plan| {
                plan.cleared
                    .iter()
                    .map(|key| (FAMILY_PENDING_KEYSPACE, record_key(key)))
                    .collect()
            })
            .unwrap_or_default();
        self.state = AppendState::Clear;
        Ok(Next::Call(IoCall::Delete(deletes)))
    }

    fn settle(&self, admission: Admission) -> AppendOutcome {
        let admitted = self.plan.as_ref().map_or(0, |plan| plan.admitted.len());
        let digest = self.envelope().digest().unwrap_or_default();
        debug!(
            kind = ?self.envelope().kind(),
            admission = ?admission,
            admitted,
            "Job record admission planned; the transaction may still conflict"
        );
        AppendOutcome {
            key: self.envelope().key(),
            digest,
            deferred: matches!(
                admission,
                Admission::Pending(
                    aruna_core::structs::execution::job::record_rows::PendingNeed::LocalView
                )
            ),
            admission,
            admitted,
        }
    }
}
