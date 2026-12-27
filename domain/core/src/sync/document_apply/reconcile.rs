//! Reconciles sync topics: reads causal batches from net, applies them, and moves the cursors.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use tracing::warn;

use super::batch::{ApplyBatchOperation, BatchOutcome};
use super::create::{CreateBatchOutcome, CreateBatchPlan, PendingCreateApply};
use super::distribution::RetryParkedPlan;
use super::events::ApplyEventPlan;
use super::followups::FollowUpNode;
use super::overflow::{ReplayOverflowOperation, overflow_key};
use super::quarantine::CursorEvidencePlan;
use super::reads::dependency_available;
use super::registry::Row;
use super::waiting::{FindReadyPlan, ReadyEvents};
use super::{ApplyError, Step, deferred_topics_key, invalid, plan_call, topic_cursor_key};
use crate::calls::{IoCall, IoError, IoResult, Next};
use crate::deferred_topics::{
    DeferredRegistrationOutcome, DocumentSyncDependency, register_deferred_topic,
    remove_deferred_topic,
};
use crate::document::{
    AppliedStep, DocumentEffect, DocumentNetEvent, DocumentReconcileResult, DocumentTarget,
    ReconcileBatch,
};
use crate::effects::{Effect, NetEffect};
use crate::events::{Event, NetEvent};
use crate::id::NodeId;
use crate::keyspaces::APPLIED_OPS_KEYSPACE;
use crate::operation::{HoldScope, Operation, TransactionMode};
use crate::row_plan::{NeedsRows, PlanRows, PlanStop, Planned, RowPlan};
use crate::rows::read_row;
use crate::structs::execution::notification::schedule_drain_effect;
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::record::PlacementRef;
use crate::structs::sync_quarantine::SyncRejection;
use crate::types::{Key, Value};

type DeferredTopics = BTreeMap<DocumentSyncDependency, BTreeSet<irokle::TopicId>>;

/// Kept events after which a pass commits what it has, so a long catch-up holds a bounded
/// amount in memory and a repeated pass starts from there.
const PASS_EVENT_LIMIT: usize = 4_096;

/// Topics still to reconcile plus the stored registry of topics waiting for a dependency.
#[derive(Debug, Default, PartialEq)]
pub struct ReconcileWork {
    deferred: DeferredTopics,
    /// The registry row as read, so an unchanged registry is not written again.
    stored: Option<Value>,
    queued: BTreeSet<irokle::TopicId>,
    queue: VecDeque<irokle::TopicId>,
}

impl ReconcileWork {
    fn push(&mut self, topic_id: irokle::TopicId) {
        if self.queued.insert(topic_id) {
            self.queue.push_back(topic_id);
        }
    }
}

/// One reconcile pass over the requested topics. It holds the reconcile scope, so cursor repair,
/// admin settlement and the deferred-topic registry see a consistent view.
#[derive(Debug, PartialEq)]
pub struct ReconcileTopicsOperation {
    realm_id: RealmId,
    topics: Vec<irokle::TopicId>,
    reload_peers: bool,
    /// Whether the pass ends after its first full part and leaves the other topics to the caller.
    bounded: bool,
    /// Topics whose batch does not reach their end.
    unfinished: BTreeSet<irokle::TopicId>,
    work: ReconcileWork,
    result: DocumentReconcileResult,
    pending_creates: Vec<PendingCreateApply>,
    late_events: Vec<ApplyEventPlan>,
    cursor_writes: Vec<(irokle::TopicId, Row)>,
    rejections: Vec<SyncRejection>,
    saved_deferred: Vec<u8>,
    /// Whether waiting events may be ready, because the pass took in admin events since the last
    /// search for them.
    took_in: bool,
    ready: ReadyEvents,
    /// The node whose drain runs the follow-ups of what the pass applies, when it queues them.
    followups: Option<FollowUpNode>,
    /// Whether users wait for a notice that the pass queued.
    notified: bool,
    stage: Stage,
}

#[derive(Debug, PartialEq)]
enum Stage {
    Planning,
    ReadingCursor(irokle::TopicId),
    LoadingBatch(irokle::TopicId),
    Applying(BatchCursor),
    CheckingOverflow(BatchCursor, Box<BatchOutcome>),
    RecordingOverflow(BatchCursor, Box<BatchOutcome>),
    WritingEvidence(irokle::TopicId, BTreeSet<DocumentSyncDependency>),
    /// The events kept so far are being applied; more topics follow.
    ApplyingPart,
    /// A page of the waiting events is searched for those that can be judged.
    FindingReady,
    /// The ready events of one topic are being applied.
    Releasing(irokle::TopicId),
    SavingDeferred,
    ApplyingCreates,
    SavingUpdated,
    RetryingParked,
    ReplayingOverflow,
    ReloadingPeers,
}

impl Operation for ReconcileTopicsOperation {
    type Output = DocumentReconcileResult;
    type Error = ApplyError;

    /// The held scope owns the cursor and registry rows; every apply is a child transaction.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> PassNext {
        let plan = PendingWorkPlan {
            realm_id: self.realm_id,
            topics: std::mem::take(&mut self.topics),
        };
        self.call(Stage::Planning, plan_call(plan))
    }

    fn next(&mut self, result: IoResult) -> PassNext {
        match std::mem::replace(&mut self.stage, Stage::Planning) {
            Stage::Planning => {
                self.work = result.child::<ReconcileWork, ApplyError>()??;
                self.next_topic()
            }
            Stage::ReadingCursor(topic) => {
                let stored_cursor = result.value()?;
                self.net_call(
                    Stage::LoadingBatch(topic),
                    DocumentEffect::ReconcileBatch {
                        topic,
                        stored_cursor,
                    },
                )
            }
            Stage::LoadingBatch(topic) => {
                match net_answer(result, "DocumentNetEvent::ReconcileBatch") {
                    Ok(DocumentNetEvent::ReconcileBatch(batch)) => {
                        self.on_batch(topic, batch.map(|batch| *batch))
                    }
                    Ok(other) => Err(ApplyError::Failed(format!(
                        "unexpected reconcile batch answer: {other:?}"
                    ))),
                    Err(error) => self.topic_failed(topic, error),
                }
            }
            Stage::Applying(cursor) => {
                let outcome = match result.child::<BatchOutcome, ApplyError>()? {
                    Ok(outcome) => outcome,
                    Err(error) => return self.topic_failed(cursor.topic_id, error),
                };
                if outcome.overflowed {
                    let read = read_row(APPLIED_OPS_KEYSPACE, overflow_key(cursor.topic_id));
                    return self.call(Stage::CheckingOverflow(cursor, Box::new(outcome)), read);
                }
                self.settle(cursor, outcome)
            }
            Stage::CheckingOverflow(cursor, outcome) => {
                // An earlier checkpoint is kept.
                if result.value()?.is_some() {
                    return self.settle(cursor, *outcome);
                }
                let row = (
                    APPLIED_OPS_KEYSPACE,
                    overflow_key(cursor.topic_id),
                    cursor.start.clone(),
                );
                self.call(
                    Stage::RecordingOverflow(cursor, outcome),
                    IoCall::Write(vec![row]),
                )
            }
            Stage::RecordingOverflow(cursor, outcome) => {
                result.done()?;
                self.settle(cursor, *outcome)
            }
            Stage::WritingEvidence(topic, satisfied) => {
                // Fail closed: without room for the evidence the events redeliver.
                if !result.child::<bool, ApplyError>()?? {
                    return self.next_topic();
                }
                self.topic_done(topic, satisfied)
            }
            Stage::ApplyingPart => {
                let outcome = result.child::<CreateBatchOutcome, ApplyError>()??;
                self.on_applied(outcome);
                if self.bounded {
                    self.work.queued.clear();
                    let unfinished = std::mem::take(&mut self.result.left);
                    self.result.left.extend(self.work.queue.drain(..));
                    self.result.left.extend(unfinished);
                }
                self.next_topic()
            }
            Stage::FindingReady => {
                self.ready = result.child::<ReadyEvents, ApplyError>()??;
                self.release_next()
            }
            Stage::Releasing(topic_id) => {
                match result.child::<BatchOutcome, ApplyError>()? {
                    Ok(outcome) => self.released(outcome),
                    Err(error) => self.note_failure(topic_id, error)?,
                }
                self.release_next()
            }
            Stage::SavingDeferred => {
                result.done()?;
                self.apply_creates()
            }
            Stage::ApplyingCreates => {
                let outcome = result.child::<CreateBatchOutcome, ApplyError>()??;
                self.on_applied(outcome);
                self.after_creates()
            }
            Stage::SavingUpdated => {
                result.done()?;
                self.retry_parked()
            }
            Stage::RetryingParked => {
                result.child::<(), ApplyError>()??;
                let replay = ReplayOverflowOperation::new(self.realm_id);
                self.call(Stage::ReplayingOverflow, IoCall::child(replay))
            }
            Stage::ReplayingOverflow => {
                result.child::<(), ApplyError>()??;
                self.finish()
            }
            Stage::ReloadingPeers => {
                net_answer(result, "DocumentNetEvent::RealmPeersReloaded")?;
                Ok(Next::Done(std::mem::take(&mut self.result)))
            }
        }
    }

    fn hold_scope(&self) -> Option<HoldScope> {
        Some(HoldScope::DocumentReconcile)
    }
}

type PassNext = Result<Next<DocumentReconcileResult>, ApplyError>;

impl ReconcileTopicsOperation {
    /// A pass over no topics releases the waiting events that are ready by now.
    pub fn new(realm_id: RealmId, topics: Vec<irokle::TopicId>) -> Self {
        Self {
            realm_id,
            took_in: topics.is_empty(),
            topics,
            reload_peers: false,
            bounded: false,
            unfinished: BTreeSet::new(),
            work: ReconcileWork::default(),
            result: DocumentReconcileResult::default(),
            pending_creates: Vec::new(),
            late_events: Vec::new(),
            cursor_writes: Vec::new(),
            rejections: Vec::new(),
            saved_deferred: Vec::new(),
            ready: ReadyEvents::default(),
            followups: None,
            notified: false,
            stage: Stage::Planning,
        }
    }

    /// Also stores the follow-ups of each apply from `from` on for `node_id`'s drain, in the
    /// apply's own transaction, so a replay that skips an applied event still finds them.
    pub fn queuing_followups(mut self, node_id: NodeId, from: AppliedStep) -> Self {
        let realm_id = self.realm_id;
        self.followups = Some(FollowUpNode {
            node_id,
            realm_id,
            from,
        });
        self
    }

    /// Also reloads the realm's peers when the pass applied a realm config.
    pub fn reloading_peers(mut self) -> Self {
        self.reload_peers = true;
        self
    }

    /// Ends the pass once it applied a full part, so that what it stored is followed up before the
    /// rest applies. The caller runs the next pass over the topics that are left.
    pub fn bounded(mut self) -> Self {
        self.bounded = true;
        self
    }

    /// Also releases the waiting events that are ready by now, as a pass over no topics does.
    pub fn searching(mut self, search: bool) -> Self {
        self.took_in |= search;
        self
    }

    fn call(&mut self, stage: Stage, call: IoCall) -> PassNext {
        self.stage = stage;
        Ok(Next::Call(call))
    }

    fn net_call(&mut self, stage: Stage, effect: DocumentEffect) -> PassNext {
        let effect = Effect::Net(NetEffect::DocumentSync(effect));
        self.call(stage, IoCall::Effect(Box::new(effect)))
    }

    fn next_topic(&mut self) -> PassNext {
        if self.late_events.len() + self.pending_creates.len() >= PASS_EVENT_LIMIT {
            // This part moves cursors, which must not pass events that others still wait for.
            if self.took_in {
                return self.find_ready(None);
            }
            let call = self.batch_call()?;
            return self.call(Stage::ApplyingPart, call);
        }
        let Some(topic_id) = self.work.queue.pop_front() else {
            return self.find_ready(None);
        };
        self.work.queued.remove(&topic_id);
        self.pending_creates
            .retain(|pending| pending.identity.topic != topic_id);
        self.late_events.retain(|event| event.topic_id != topic_id);
        self.cursor_writes.retain(|(topic, _)| *topic != topic_id);
        self.rejections
            .retain(|rejection| rejection.topic_id() != topic_id);
        let read = read_row(APPLIED_OPS_KEYSPACE, topic_cursor_key(topic_id));
        self.call(Stage::ReadingCursor(topic_id), read)
    }

    fn on_batch(&mut self, topic_id: irokle::TopicId, batch: Option<ReconcileBatch>) -> PassNext {
        let Some(batch) = batch else {
            return self.next_topic();
        };
        let ReconcileBatch {
            start_value,
            cursor_key,
            cursor_value,
            rejections,
            events,
            more,
        } = batch;
        if more {
            self.unfinished.insert(topic_id);
        }
        let apply = ApplyBatchOperation::new(topic_id, self.realm_id, events, rejections)
            .queuing(self.followups);
        let cursor = BatchCursor {
            topic_id,
            key: cursor_key,
            value: cursor_value,
            start: start_value,
        };
        self.call(Stage::Applying(cursor), IoCall::child(apply))
    }

    fn settle(&mut self, cursor: BatchCursor, mut outcome: BatchOutcome) -> PassNext {
        let BatchCursor {
            topic_id,
            key,
            value,
            ..
        } = cursor;
        self.result.targets.append(&mut outcome.applied_targets);
        // A deletion may drop changes that were accepted here, and their authors get a notice.
        self.notified |= outcome.graph_tombstones.iter().any(|mark| !mark.is_final());
        self.result
            .metadata_graph_tombstones
            .append(&mut outcome.graph_tombstones);
        self.pending_creates.append(&mut outcome.pending_creates);
        self.late_events.append(&mut outcome.late_events);
        self.took_in |= outcome.took_in;
        if !outcome.cross_topic.is_empty() {
            remove_deferred_topic(&mut self.work.deferred, topic_id);
            for dependency in outcome.cross_topic {
                self.defer(dependency, topic_id);
            }
            // The pages behind the event may hold others that wait for nothing.
            if self.unfinished.remove(&topic_id) {
                self.result.left.push(topic_id);
            }
            // Registry capacity limits retry discovery, not whether an unresolved topic is safe
            // to mark as applied.
            return self.next_topic();
        }
        let write = (APPLIED_OPS_KEYSPACE, key, value);
        // The cursors of a pass move in its last commit. A pass that ends before repeats their
        // events, which every apply allows, and a slow disk syncs once instead of per topic.
        // Events that waited for this batch are not released yet, so its cursor stays until then.
        let waits = outcome.deferred_creates || outcome.took_in || self.keeps_events(topic_id);
        if waits || outcome.rejections.is_empty() {
            self.rejections.append(&mut outcome.rejections);
            self.cursor_writes.push((topic_id, write));
            return self.topic_done(topic_id, outcome.satisfied);
        }
        let plan = CursorEvidencePlan {
            rejections: outcome.rejections,
            cursor: write,
        };
        self.call(
            Stage::WritingEvidence(topic_id, outcome.satisfied),
            plan_call(plan),
        )
    }

    /// Keeps the cursor of a topic that failed and goes on, so one bad topic holds back no other.
    /// The pass reports the error at its end; failing storage ends it at once.
    fn topic_failed(&mut self, topic_id: irokle::TopicId, error: ApplyError) -> PassNext {
        self.note_failure(topic_id, error)?;
        self.next_topic()
    }

    fn note_failure(
        &mut self,
        topic_id: irokle::TopicId,
        error: ApplyError,
    ) -> Result<(), ApplyError> {
        if matches!(error, ApplyError::Storage(_)) {
            return Err(error);
        }
        warn!(%topic_id, %error, "A sync topic failed; it waits for the next pass");
        self.result.failed.get_or_insert(error);
        self.result.failed_topics.insert(topic_id);
        Ok(())
    }

    /// Searches the waiting events behind `after`. Only an event taken in can make one ready, so a
    /// pass without any goes on at once.
    fn find_ready(&mut self, after: Option<Key>) -> PassNext {
        if after.is_none() && !std::mem::take(&mut self.took_in) {
            return self.save_deferred();
        }
        let plan = FindReadyPlan {
            realm_id: self.realm_id,
            after,
        };
        self.call(Stage::FindingReady, plan_call(plan))
    }

    /// Applies the ready events of the next topic, or searches on. The topics that waited for one of
    /// them come first, and a search after released events starts from the first row again.
    fn release_next(&mut self) -> PassNext {
        if let Some((topic_id, events)) = self.ready.topics.pop_first() {
            let apply = ApplyBatchOperation::new(topic_id, self.realm_id, events, Vec::new())
                .queuing(self.followups)
                .releasing();
            return self.call(Stage::Releasing(topic_id), IoCall::child(apply));
        }
        match self.ready.after.take() {
            Some(after) => self.find_ready(Some(after)),
            None => self.next_topic(),
        }
    }

    fn released(&mut self, mut outcome: BatchOutcome) {
        self.took_in |= outcome.took_in;
        self.result.targets.append(&mut outcome.applied_targets);
        self.resume_topics(outcome.satisfied);
    }

    fn keeps_events(&self, topic_id: irokle::TopicId) -> bool {
        (self.late_events.iter()).any(|event| event.topic_id == topic_id)
    }

    fn defer(&mut self, dependency: DocumentSyncDependency, topic_id: irokle::TopicId) {
        if matches!(
            register_deferred_topic(&mut self.work.deferred, dependency, topic_id),
            DeferredRegistrationOutcome::CapacityExceeded
        ) {
            warn!(%topic_id, ?dependency, "Dropping document dependency registration because the deferred-topic registry is full");
        }
    }

    fn topic_done(
        &mut self,
        topic_id: irokle::TopicId,
        satisfied: BTreeSet<DocumentSyncDependency>,
    ) -> PassNext {
        remove_deferred_topic(&mut self.work.deferred, topic_id);
        if self.unfinished.remove(&topic_id) {
            self.result.left.push(topic_id);
        }
        self.resume_topics(satisfied);
        self.next_topic()
    }

    fn resume_topics(&mut self, satisfied: BTreeSet<DocumentSyncDependency>) {
        for dependency in satisfied {
            for topic in self.work.deferred.remove(&dependency).unwrap_or_default() {
                self.work.push(topic);
            }
        }
    }

    fn deferred_row(&self) -> Result<(Vec<u8>, IoCall), ApplyError> {
        let bytes = postcard::to_allocvec(&self.work.deferred).map_err(invalid)?;
        let row = (
            APPLIED_OPS_KEYSPACE,
            deferred_topics_key(),
            Value::from(bytes.clone()),
        );
        Ok((bytes, IoCall::Write(vec![row])))
    }

    fn save_deferred(&mut self) -> PassNext {
        let (bytes, call) = self.deferred_row()?;
        let unchanged = match &self.work.stored {
            Some(stored) => stored[..] == bytes[..],
            None => self.work.deferred.is_empty(),
        };
        self.saved_deferred = bytes;
        match unchanged {
            true => self.apply_creates(),
            false => self.call(Stage::SavingDeferred, call),
        }
    }

    fn apply_creates(&mut self) -> PassNext {
        let call = self.batch_call()?;
        self.call(Stage::ApplyingCreates, call)
    }

    /// Applies everything the pass kept and moves the cursors that waited for it.
    fn batch_call(&mut self) -> Result<IoCall, ApplyError> {
        let plan = CreateBatchPlan::new(
            std::mem::take(&mut self.pending_creates),
            std::mem::take(&mut self.cursor_writes),
            std::mem::take(&mut self.rejections),
        )?
        .applying(std::mem::take(&mut self.late_events))
        .queuing(self.followups);
        Ok(plan_call(plan))
    }

    fn on_applied(&mut self, outcome: CreateBatchOutcome) {
        self.notified |= outcome.notified;
        if let Some(error) = outcome.failed {
            warn!(%error, "A replicated event failed; its topic waits for the next pass");
            self.result.failed.get_or_insert(error);
        }
        // A pass at once would find the event that failed again. A topic whose event only waits has
        // its next page with the next batch.
        (self.result.left).retain(|topic_id| !outcome.failed_topics.contains(topic_id));
        self.result.failed_topics.extend(outcome.failed_topics);
        for note in outcome.notes {
            warn!(topic_id = %note.topic, document_id = %note.document_id, "{}", note.message);
        }
        for (dependency, topic_id) in outcome.deferred {
            self.defer(dependency, topic_id);
        }
        self.result.targets.extend(outcome.applied);
        for (target, record) in outcome.accepted {
            self.result.targets.push(target);
            self.result.metadata_create_events.push(record);
        }
    }

    fn after_creates(&mut self) -> PassNext {
        let (bytes, call) = self.deferred_row()?;
        if bytes != self.saved_deferred {
            return self.call(Stage::SavingUpdated, call);
        }
        self.retry_parked()
    }

    /// Every pass gives parked snapshots another chance: a local membership change never passes
    /// through the replicated apply path.
    fn retry_parked(&mut self) -> PassNext {
        let plan = RetryParkedPlan {
            realm_id: self.realm_id,
        };
        self.call(Stage::RetryingParked, plan_call(plan))
    }

    fn finish(&mut self) -> PassNext {
        let realm_config_applied = self
            .result
            .targets
            .iter()
            .any(|target| matches!(target, DocumentTarget::RealmConfig { .. }));
        if self.reload_peers && realm_config_applied {
            return self.net_call(Stage::ReloadingPeers, DocumentEffect::ReloadRealmPeers);
        }
        let output = std::mem::take(&mut self.result);
        if !self.notified {
            return Ok(Next::Done(output));
        }
        let calls = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
        Ok(Next::Then { output, calls })
    }
}

/// Starts a pass: dependencies that became available release their topics once per pass, so a
/// restart does not wait for a new event to seed its queue again.
#[derive(Clone, Debug, PartialEq)]
struct PendingWorkPlan {
    realm_id: RealmId,
    topics: Vec<irokle::TopicId>,
}

impl RowPlan for PendingWorkPlan {
    type Output = ReconcileWork;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<ReconcileWork>> {
        let stored = rows.read(APPLIED_OPS_KEYSPACE, deferred_topics_key())?;
        let deferred: DeferredTopics = (stored.as_ref())
            .map(|bytes| postcard::from_bytes(bytes))
            .transpose()
            .map_err(invalid)?
            .unwrap_or_default();
        let mut work = ReconcileWork {
            deferred,
            stored,
            ..ReconcileWork::default()
        };
        // Changes of groups and users name events of the config and the realm roles, and wait less
        // when those come first.
        let realm_id = self.realm_id;
        let first = [
            DocumentTarget::RealmConfig { realm_id },
            DocumentTarget::RealmAuthorization { realm_id },
        ];
        let first = first.map(|target| target.sync_topic_id(realm_id, &PlacementRef::NIL));
        let first = first.iter().filter(|topic| self.topics.contains(topic));
        for topic_id in first.chain(&self.topics) {
            work.push(*topic_id);
        }
        let mut satisfied = Vec::new();
        let mut waiting = false;
        for dependency in work.deferred.keys().copied() {
            match dependency_available(rows, dependency) {
                Ok(true) => satisfied.push(dependency),
                Ok(false) => {}
                Err(PlanStop::NeedsRows) => waiting = true,
                Err(stop) => return Err(stop),
            }
        }
        if waiting {
            return Err(NeedsRows.into());
        }
        for dependency in satisfied {
            for topic_id in work.deferred.remove(&dependency).unwrap_or_default() {
                work.push(topic_id);
            }
        }
        Ok(Planned::output(work))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::None
    }
}

/// Where the current topic's batch moves its cursor.
#[derive(Debug, PartialEq)]
struct BatchCursor {
    topic_id: irokle::TopicId,
    key: Key,
    value: Value,
    start: Value,
}

pub(super) fn net_answer(
    result: IoResult,
    expected: &'static str,
) -> Result<DocumentNetEvent, ApplyError> {
    match result.event()? {
        Event::Net(NetEvent::DocumentSync(DocumentNetEvent::Error { error, .. })) => {
            Err(ApplyError::Failed(error))
        }
        Event::Net(NetEvent::DocumentSync(answer)) => Ok(answer),
        Event::Net(NetEvent::Error(error)) => Err(ApplyError::Failed(format!("{error:?}"))),
        other => Err(IoError::Unexpected {
            expected,
            got: other.label(),
        }
        .into()),
    }
}

#[cfg(test)]
#[path = "reconcile_tests.rs"]
mod tests;
