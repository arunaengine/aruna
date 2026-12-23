//! Hands job families over after a cutover: a former holder queues all it holds for the new
//! holders, and a new holder asks the former ones before it starts work of its own.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{FetchCursor, JobRecordFrame, PageLimit};
use aruna_core::heartbeat::HeldHeartbeat;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    FAMILY_OUTBOX_KEYSPACE, FAMILY_PRUNE_KEYSPACE, FAMILY_RECORD_KEYSPACE,
    FAMILY_TOMBSTONE_KEYSPACE, NODE_STATE_KEYSPACE,
};
use aruna_core::metadata::protocol::{
    MetadataTransportMessage, encode_message, peer_call, peer_reply,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::{FormerHolder, former_holders};
use aruna_core::rows::{PrefixPages, decoded, encoded_row, read_row};
use aruna_core::structs::execution::job::family::{
    JobFamilyId, JobFamilyRecord, JobRecordEnvelope, JobRecordKey, JobRecordKind, SubmissionId,
};
use aruna_core::structs::execution::job::prune::FamilyTombstone;
use aruna_core::structs::execution::job::record_keys::{
    HANDOVER_PREFIX, family_prefix, handover_key, handover_transition, parse_prune_slot,
    prune_rows, prune_slot_prefix,
};
use aruna_core::structs::execution::job::record_rows::OutboxEntry;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::{PlacementRef, shard_for_subject};
use aruna_core::types::{Key, KeySpace, Value};
use tracing::{debug, info};
use ulid::Ulid;

use super::closure::ASK_DEADLINE;
use crate::jobs::records::admit::Admission;
use crate::jobs::records::append::{
    AppendOutcome, AppendRecordConfig, AppendRecordOperation, RecordOrigin,
};
use crate::jobs::records::verify::FamilyView;
use crate::jobs::records::{RECORD_PAGE_SIZE, RecordStoreError};

/// Handover and prune index rows one read of the queue step takes.
const QUEUE_PAGE_SIZE: usize = 512;

/// Queues every job family record of the buckets a cutover took from this node for their new
/// holders, once per bucket. The handover rows come last, so a run that ended early starts over.
#[derive(Debug, PartialEq)]
pub(crate) struct QueueFamiliesOperation {
    /// The moved buckets that have no handover row yet, by the key of that row.
    moved: BTreeMap<Key, u32>,
    /// The cutovers this node's config still names; handover rows of others go at the end.
    known: BTreeSet<Ulid>,
    stale: Vec<(KeySpace, Key)>,
    shard_count: u32,
    now_ms: u64,
    pages: PrefixPages,
    families: Vec<JobFamilyId>,
    step: QueueStep,
}

#[derive(Debug, PartialEq)]
enum QueueStep {
    Rows,
    Families,
    Family,
    Mark,
    Sweep,
}

type QueueNext = Result<Next<()>, IoError>;

impl Operation for QueueFamiliesOperation {
    type Output = ();
    type Error = IoError;

    /// A completed cutover stays, and each family is queued in a transaction of its own.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> QueueNext {
        Ok(Next::Call(self.pages.call()))
    }

    fn next(&mut self, result: IoResult) -> QueueNext {
        match self.step {
            QueueStep::Rows => {
                for (key, _) in self.pages.take(result)? {
                    let known = |cutover: Ulid| self.known.contains(&cutover);
                    if !handover_transition(&key).is_some_and(known) {
                        self.stale.push((NODE_STATE_KEYSPACE, key));
                        continue;
                    }
                    self.moved.remove(&key);
                }
                if !self.pages.done() {
                    return Ok(Next::Call(self.pages.call()));
                }
                if self.moved.is_empty() {
                    return Ok(Next::Done(()));
                }
                let slots = prune_slot_prefix();
                self.pages = PrefixPages::new(FAMILY_PRUNE_KEYSPACE, slots, QUEUE_PAGE_SIZE);
                self.step = QueueStep::Families;
                Ok(Next::Call(self.pages.call()))
            }
            QueueStep::Families => {
                let shards: BTreeSet<u32> = self.moved.values().copied().collect();
                let rows = self.pages.take(result)?;
                self.families = (rows.iter())
                    .filter_map(|(key, _)| parse_prune_slot(key))
                    .filter(|family| {
                        let subject = &family.submission_id.0;
                        shards.contains(&shard_for_subject(subject, self.shard_count))
                    })
                    .collect();
                self.queue_next()
            }
            QueueStep::Family => {
                result.child::<(), IoError>()??;
                self.queue_next()
            }
            QueueStep::Mark => {
                result.done()?;
                self.step = QueueStep::Sweep;
                Ok(Next::Call(IoCall::Delete(std::mem::take(&mut self.stale))))
            }
            QueueStep::Sweep => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl QueueFamiliesOperation {
    /// `None` when no completed cutover still waits for this node to hand job families over.
    pub(crate) fn new(config: &RealmConfigDocument, local: NodeId, now_ms: u64) -> Option<Self> {
        let strategy = config.strategy(&config.family_strategy_id)?;
        let mut moved = BTreeMap::new();
        for transition in &config.placement_transitions {
            if transition.plan.strategy_id != strategy.strategy_id {
                continue;
            }
            for bucket in transition.completed.iter().map(|entry| entry.bucket) {
                let departing = transition.departing_holders(bucket).contains(&local);
                if departing && !transition.drain_reported(bucket, local) {
                    moved.insert(handover_key(transition.plan.transition_id, bucket), bucket);
                }
            }
        }
        if moved.is_empty() {
            return None;
        }
        let known = (config.placement_transitions.iter()).map(|entry| entry.plan.transition_id);
        let rows = HANDOVER_PREFIX.to_vec();
        Some(Self {
            moved,
            known: known.collect(),
            stale: Vec::new(),
            shard_count: strategy.shard_count,
            now_ms,
            pages: PrefixPages::new(NODE_STATE_KEYSPACE, rows, QUEUE_PAGE_SIZE),
            families: Vec::new(),
            step: QueueStep::Rows,
        })
    }

    /// Queues the next family, reads the next page of them, or marks the buckets as queued.
    fn queue_next(&mut self) -> QueueNext {
        if let Some(family) = self.families.pop() {
            self.step = QueueStep::Family;
            let queue = QueueFamilyOperation::new(family, self.now_ms);
            return Ok(Next::Call(IoCall::retry(queue, &family.to_bytes())));
        }
        if !self.pages.done() {
            self.step = QueueStep::Families;
            return Ok(Next::Call(self.pages.call()));
        }
        info!(
            buckets = self.moved.len(),
            "Queued the job families of moved buckets for their new holders"
        );
        let rows = std::mem::take(&mut self.moved).into_keys();
        let rows = rows.map(|key| (NODE_STATE_KEYSPACE, key, Value::from(Vec::new())));
        self.step = QueueStep::Mark;
        Ok(Next::Call(IoCall::Write(rows.collect())))
    }
}

/// Queues the records of one family in one transaction. It moves the family's prune slot like
/// every writer of the family, so no prune deletes a record that was just queued.
#[derive(Clone, Debug, PartialEq)]
struct QueueFamilyOperation {
    family: JobFamilyId,
    now_ms: u64,
    pages: PrefixPages,
    keys: Vec<Key>,
    step: FamilyStep,
}

#[derive(Clone, Debug, PartialEq)]
enum FamilyStep {
    Tombstone,
    Records,
    Write,
}

impl Operation for QueueFamilyOperation {
    type Output = ();
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> QueueNext {
        let prefix = family_prefix(&self.family);
        Ok(Next::Call(read_row(FAMILY_TOMBSTONE_KEYSPACE, prefix)))
    }

    fn next(&mut self, result: IoResult) -> QueueNext {
        match self.step {
            FamilyStep::Tombstone => {
                let tombstone = decoded::<FamilyTombstone>(result)?;
                if tombstone.is_some_and(|tombstone| !tombstone.finished) {
                    return Ok(Next::Done(()));
                }
                self.step = FamilyStep::Records;
                Ok(Next::Call(self.pages.call()))
            }
            FamilyStep::Records => {
                let rows = self.pages.take(result)?;
                self.keys.extend(rows.into_iter().map(|(key, _)| key));
                if !self.pages.done() {
                    return Ok(Next::Call(self.pages.call()));
                }
                // Without an accepted spec, which sorts first, the family holds only an output this
                // node alone can prove. No holder takes that, so it would wait forever.
                let accepted = (self.keys.first())
                    .and_then(|key| JobRecordKey::from_bytes(key).ok())
                    .is_some_and(|key| key.kind == JobRecordKind::Spec);
                if !accepted {
                    return Ok(Next::Done(()));
                }
                self.step = FamilyStep::Write;
                Ok(Next::Call(IoCall::Write(self.rows()?)))
            }
            FamilyStep::Write => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl QueueFamilyOperation {
    fn new(family: JobFamilyId, now_ms: u64) -> Self {
        let prefix = family_prefix(&family);
        Self {
            family,
            now_ms,
            pages: PrefixPages::new(FAMILY_RECORD_KEYSPACE, prefix, RECORD_PAGE_SIZE),
            keys: Vec::new(),
            step: FamilyStep::Tombstone,
        }
    }

    fn rows(&mut self) -> Result<Vec<(KeySpace, Key, Value)>, IoError> {
        // Counted as offered once, so the new records of running jobs still go first.
        let entry = OutboxEntry {
            queued_at_ms: self.now_ms,
            delivered: Vec::new(),
            next_holder: 1,
            rejections: 0,
        };
        let mut rows = prune_rows(&self.family, self.now_ms).to_vec();
        for key in std::mem::take(&mut self.keys) {
            rows.push(encoded_row(FAMILY_OUTBOX_KEYSPACE, key, &entry)?);
        }
        Ok(rows)
    }
}

/// Pulls what the old holders of a moved bucket have of one submission, or of one family of it,
/// into this node's records. Every one that reports is asked; one the cutover kept, or all it
/// replaced, make up for those that give no answer.
#[derive(Debug, PartialEq)]
pub(crate) struct AskFormerOperation {
    realm_id: RealmId,
    local: NodeId,
    now_ms: u64,
    placement: PlacementRef,
    family: (SubmissionId, Option<[u8; 32]>),
    /// The old holders still to ask, the current one last. The first `silent` sent no heartbeat.
    former: Vec<FormerHolder>,
    silent: usize,
    /// Those that gave no final answer, and the cutovers whose others make up for that.
    failed: Vec<FormerHolder>,
    covered: BTreeSet<Ulid>,
    cursor: Option<FetchCursor>,
    frames: VecDeque<JobRecordFrame>,
    appending: bool,
    complete: bool,
}

type AskNext = Result<Next<bool>, IoError>;

impl Operation for AskFormerOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> AskNext {
        self.ask()
    }

    fn next(&mut self, result: IoResult) -> AskNext {
        if std::mem::take(&mut self.appending) {
            self.complete &= match result.child::<AppendOutcome, RecordStoreError>()? {
                Ok(outcome) => decided(&outcome.admission),
                Err(_) => false,
            };
            return self.append_next();
        }
        let holder = self.former.last().copied().ok_or(IoError::Unfinished)?;
        let reply = peer_reply(holder.node_id, result)?;
        let Ok(MetadataTransportMessage::ForwardedRecordPage { result: Ok(reply) }) = reply else {
            debug!(peer = %holder.node_id, "Former holder gave no final answer");
            self.failed.extend(self.former.pop());
            self.cursor = None;
            return self.ask();
        };
        self.cursor = reply.next;
        self.frames = reply.page.into_inner().into();
        self.append_next()
    }
}

impl AskFormerOperation {
    /// `None` when `local` has nobody to ask. A holder that reports to this node goes first, so a
    /// dead one costs a timeout only when no other makes up for it.
    pub(crate) fn new(
        config: &RealmConfigDocument,
        local: NodeId,
        family: (SubmissionId, Option<[u8; 32]>),
        fresh: &BTreeMap<NodeId, HeldHeartbeat>,
        now_ms: u64,
    ) -> Option<Self> {
        let placement = config.family_placement(family.0).ok()?;
        let mut former = former_holders(config, &placement, local);
        former.sort_by_key(|holder| (fresh.contains_key(&holder.node_id), holder.kept));
        if former.is_empty() {
            return None;
        }
        let silent = former.partition_point(|holder| !fresh.contains_key(&holder.node_id));
        Some(Self {
            realm_id: config.realm_id,
            local,
            now_ms,
            placement,
            family,
            former,
            silent,
            failed: Vec::new(),
            covered: BTreeSet::new(),
            cursor: None,
            frames: VecDeque::new(),
            appending: false,
            complete: true,
        })
    }

    /// Asks no holder without a recent heartbeat, and gives up at once when the others cannot
    /// make up for it.
    pub(crate) fn unless_silent(mut self, fresh: &BTreeMap<NodeId, HeldHeartbeat>) -> Self {
        let alive = |holder: &FormerHolder| fresh.contains_key(&holder.node_id);
        (self.former, self.failed) = self.former.into_iter().partition(alive);
        self.silent = 0;
        let answered_for = |lost: &FormerHolder| {
            self.former.iter().any(|holder| {
                holder.transition_id == lost.transition_id && (holder.kept || lost.kept)
            })
        };
        if !self.failed.iter().all(answered_for) {
            self.former.clear();
        }
        self
    }

    /// Whether a former holder may know more of a family than `records` show. A family that only
    /// current holders admitted, all after the last cutover, is new to every former one.
    pub(crate) fn may_add(&self, view: &FamilyView, records: &[JobRecordEnvelope]) -> bool {
        let cutovers = self.former.iter().map(|holder| holder.completed_at_ms);
        let cutover_ms = cutovers.max().unwrap_or_default();
        records.iter().any(|envelope| match &envelope.record {
            JobFamilyRecord::Spec(spec) => {
                spec.created_at_ms <= cutover_ms || !view.holds(spec.origin_node_id)
            }
            _ => false,
        })
    }

    /// Asks for the next page. A replaced holder answers only once it saw itself leave the bucket,
    /// since it could still admit or launch the family before that.
    fn ask(&mut self) -> AskNext {
        let covered = |holder: &FormerHolder| self.covered.contains(&holder.transition_id);
        while self.former.len() <= self.silent && self.former.last().is_some_and(covered) {
            self.former.pop();
        }
        let Some(holder) = self.former.last() else {
            let complete = self.complete && self.failed.iter().all(covered);
            return Ok(Next::Done(complete));
        };
        let message = MetadataTransportMessage::ForwardRecordPage {
            placement: self.placement,
            submission_id: self.family.0,
            request_digest: self.family.1,
            cursor: self.cursor.clone(),
            limit: PageLimit::default(),
            left_in: (!holder.kept).then_some(holder.transition_id),
        };
        let frame = encode_message(&message).map_err(|error| IoError::Codec(error.to_string()))?;
        Ok(Next::Call(peer_call(holder.node_id, frame, ASK_DEADLINE)))
    }

    /// Appends the next record of the page, or goes on to the next page or the next holder.
    fn append_next(&mut self) -> AskNext {
        let holder = self.former.last().ok_or(IoError::Unfinished)?.node_id;
        let Some(record) = self.frames.pop_front() else {
            if self.cursor.is_none() {
                self.answered();
            }
            return self.ask();
        };
        self.appending = true;
        let seed = record.envelope().digest().unwrap_or_default();
        let config = AppendRecordConfig {
            realm_id: self.realm_id,
            local_node_id: self.local,
            record,
            local: None,
            origin: RecordOrigin::Handover(holder),
            now_ms: self.now_ms,
        };
        let append = move || AppendRecordOperation::new(config.clone());
        Ok(Next::Call(IoCall::retry_with(append, &seed)))
    }

    /// The current holder gave all it has. A kept one, and the last of the replaced ones, makes up
    /// for the old holders of its cutover that give no answer.
    fn answered(&mut self) {
        let Some(holder) = self.former.pop() else {
            return;
        };
        let mut open = self.former.iter().chain(&self.failed);
        let replaced =
            |entry: &FormerHolder| entry.transition_id == holder.transition_id && !entry.kept;
        if holder.kept || !open.any(replaced) {
            self.covered.insert(holder.transition_id);
        }
    }
}

/// Whether an admission settled the record for good, stored or refused.
fn decided(admission: &Admission) -> bool {
    !matches!(
        admission,
        Admission::Pending(_) | Admission::PendingFull | Admission::Pruning
    )
}

#[cfg(test)]
#[path = "handover_tests.rs"]
mod state_machine_tests;
