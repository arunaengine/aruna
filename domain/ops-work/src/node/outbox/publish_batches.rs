//! Publishes one drain invocation's sub-batches in order and syncs each after its publish: a
//! sub-batch publishes while the one before it syncs, and a failed publish blocks its domains.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::document::{
    DocumentEffect, DocumentNetEvent, DocumentTarget, HeldDomains, SettledRow,
};
use aruna_core::effects::{Effect, EffectGroup, GroupForm, NetEffect};
use aruna_core::events::{Event, GroupEvent, GroupResult, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::task::TaskKey;
use irokle::TopicId;
use tracing::warn;

use crate::node::outbox::finish_batch::FinishedBatch;
use crate::node::outbox::sync_batch::SyncBatchOperation;
use aruna_ops_identity::sync::outbox::batches::{DrainSubBatch, DrainSyncOutcome, RowStamp};
use aruna_ops_identity::sync::outbox::cleanup::Publication;
use aruna_ops_identity::sync::outbox::defer::SyncWait;

/// What publishing the sub-batches left: the sync outcome, the time the publishes took, the
/// records this run published with the lineage their topic had, and those it deleted.
#[derive(Debug, Default, PartialEq)]
pub struct PublishedBatches {
    pub outcome: DrainSyncOutcome,
    pub publish_elapsed: Duration,
    pub published: Vec<(Vec<u8>, Publication)>,
    pub deleted: Vec<Vec<u8>>,
}

/// The sub-batches of one drain invocation, published and synced in order.
#[derive(Debug, PartialEq)]
pub struct PublishBatchesOperation {
    serving: (NodeId, RealmId),
    batches: VecDeque<DrainSubBatch>,
    awaiting: Option<DrainSubBatch>,
    publishing: Option<DrainSubBatch>,
    syncing: Option<Syncing>,
    window_publish: Option<Option<Event>>,
    window_sync: Option<Option<Result<FinishedBatch, IoError>>>,
    /// Waits earlier pages left, beside those this run's syncs add to its outcome.
    waits: Vec<SyncWait>,
    out: PublishedBatches,
    step: PublishStep,
    ids: IdMint,
    started_ms: u64,
    now_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum PublishStep {
    Sync,
    Publish,
    Window,
}

/// A sub-batch whose sync runs, by the ordering domains its failure blocks.
#[derive(Debug, PartialEq)]
struct Syncing {
    domains: (Vec<TopicId>, Vec<NodeId>),
}

type PublishTurn = Result<Next<PublishedBatches>, IoError>;

impl Operation for PublishBatchesOperation {
    type Output = PublishedBatches;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> PublishTurn {
        self.advance()
    }

    fn next(&mut self, result: IoResult) -> PublishTurn {
        match (self.step, result) {
            (PublishStep::Window, IoResult::Group(event)) => self.window(event),
            (PublishStep::Window, _) => Err(IoError::Unexpected {
                expected: "a publish window event",
                got: "another result",
            }),
            (PublishStep::Publish, result) => {
                self.publish_time();
                self.published(result.event().ok());
                self.advance()
            }
            (PublishStep::Sync, result) => {
                self.synced(result.child::<FinishedBatch, IoError>().ok());
                self.advance()
            }
        }
    }
}

impl PublishBatchesOperation {
    /// Holds the entries of an origin with `waits` from earlier pages as this run's own do.
    pub fn waiting(mut self, waits: Vec<SyncWait>) -> Self {
        self.waits = waits;
        self
    }

    pub fn new(serving: (NodeId, RealmId), batches: Vec<DrainSubBatch>) -> Self {
        Self {
            serving,
            batches: batches.into(),
            awaiting: None,
            publishing: None,
            syncing: None,
            window_publish: None,
            window_sync: None,
            waits: Vec::new(),
            out: PublishedBatches::default(),
            step: PublishStep::Sync,
            ids: IdMint::default(),
            started_ms: 0,
            now_ms: 0,
        }
    }

    /// Starts the next publish, sync or both; a sub-batch without documents only syncs, after
    /// the one before it.
    fn advance(&mut self) -> PublishTurn {
        loop {
            let Some(batch) = self.batches.pop_front() else {
                return match self.awaiting.take() {
                    Some(last) => self.sync_alone(last),
                    None => Ok(Next::Done(std::mem::take(&mut self.out))),
                };
            };
            // A batch sharing a topic or admin origin with a row left of the one awaiting its sync
            // waits for that sync, so a failure there holds the later batch before it goes out.
            if let Some(before) = self
                .awaiting
                .take_if(|before| shares_domain(before, &batch))
            {
                self.batches.push_front(batch);
                return self.sync_alone(before);
            }
            if batch.documents.is_empty() {
                match self.awaiting.replace(batch) {
                    Some(before) => return self.sync_alone(before),
                    None => continue,
                }
            }
            let Some(mut batch) = self.without_blocked(batch) else {
                continue;
            };
            let documents = std::mem::take(&mut batch.documents);
            let (peers, expected) = (batch.peers.clone(), self.expected(&batch));
            let publish = DocumentEffect::PublishDocuments {
                documents,
                peers,
                expected,
                rows: settled_rows(&batch),
            };
            let publish = Effect::Net(NetEffect::DocumentSync(publish));
            self.publishing = Some(batch);
            self.started_ms = self.now_ms;
            let before = self.awaiting.take();
            let Some(before) = before.and_then(|before| self.without_blocked(before)) else {
                self.step = PublishStep::Publish;
                return Ok(Next::Call(IoCall::from(publish)));
            };
            let sync = boxed_suboperation(self.sync_batch(before), |result| {
                Event::Child(ChildOutcome::new(result))
            });
            self.step = PublishStep::Window;
            return Ok(Next::Call(IoCall::Group(EffectGroup {
                members: vec![publish, Effect::SubOperation(sync)],
                limit: 2,
                form: GroupForm::Window,
            })));
        }
    }

    /// Leaves out the entries whose topic or admin origin an earlier failure of this run
    /// blocked, or whose origin waits for a sync on another topic: they stay in the outbox for a
    /// retry and keep their own domains blocked.
    fn without_blocked(&mut self, batch: DrainSubBatch) -> Option<DrainSubBatch> {
        let mut kept = Vec::with_capacity(batch.record_keys.len());
        for (index, &topic) in batch.topics.iter().enumerate() {
            let origin = batch.origins.get(index).copied().flatten();
            let stamped = batch.stamp(index).lineage;
            let outcome = &self.out.outcome;
            // Any successor on a waiting topic rides only the lineage that wait was verified on,
            // and a successor of a waiting origin only a topic that holds every wait of it.
            let mut waits = self.waits.iter().chain(&outcome.sync_waits);
            let waited = waits.any(|(waiting, on, lineage)| {
                (*on == topic && stamped != Some(*lineage))
                    || (origin.is_some() && *waiting == origin && *on != topic)
            });
            let blocked = outcome.blocked_topics.contains(&topic)
                || origin.is_some_and(|origin| outcome.blocked_origins.contains(&origin))
                || waited;
            // No row is left to bring a settled entry back, so it syncs now.
            let held = blocked && !batch.stamp(index).settled;
            if !held {
                kept.push(index);
                continue;
            }
            // A held row blocks its domains before the next row is examined.
            self.block((vec![topic], origin.into_iter().collect()));
        }
        if kept.len() == batch.record_keys.len() {
            return Some(batch);
        }
        (!kept.is_empty()).then(|| batch.select(&kept)).flatten()
    }

    /// The lineage each entry's topic must still have when it appends: that of a wait on the
    /// topic, or else the one the page read, so a successor never lands on a replaced history.
    fn expected(&self, batch: &DrainSubBatch) -> Vec<Option<[u8; 32]>> {
        let waits: Vec<&SyncWait> = (self.waits.iter())
            .chain(&self.out.outcome.sync_waits)
            .collect();
        let expected = |index: usize| {
            let topic = batch.topics.get(index)?;
            let wait = waits.iter().find(|(_, on, _)| on == topic);
            wait.map_or(batch.stamp(index).lineage, |(.., lineage)| Some(*lineage))
        };
        (0..batch.record_keys.len()).map(expected).collect()
    }

    fn sync_batch(&mut self, batch: DrainSubBatch) -> SyncBatchOperation {
        self.syncing = Some(Syncing {
            domains: batch.ordering_domains(),
        });
        let generation = self.ids.mint(self.now_ms);
        SyncBatchOperation::new(self.serving, generation, batch)
    }

    /// Syncs `batch` by itself, leaving out entries a failure has blocked since it was queued.
    fn sync_alone(&mut self, batch: DrainSubBatch) -> PublishTurn {
        let Some(batch) = self.without_blocked(batch) else {
            return self.advance();
        };
        let sync = self.sync_batch(batch);
        self.step = PublishStep::Sync;
        Ok(Next::Call(IoCall::child(sync)))
    }

    /// Takes in what a sub-batch's sync left; a sync that broke off retries and blocks its
    /// domains.
    fn synced(&mut self, result: Option<Result<FinishedBatch, IoError>>) {
        let Some(syncing) = self.syncing.take() else {
            return;
        };
        match result {
            Some(Ok(finished)) => {
                self.out.deleted.extend(finished.deleted);
                self.out.outcome.merge(finished.outcome);
            }
            _ => {
                let task_id = TaskKey::DrainSyncOutbox;
                warn!(task_id = ?task_id, "Syncing a document sync batch broke off");
                self.block(syncing.domains);
            }
        }
    }

    fn block(&mut self, (topics, origins): (Vec<TopicId>, Vec<NodeId>)) {
        let outcome = &mut self.out.outcome;
        outcome.retry_needed = true;
        outcome.blocked_topics.extend(topics);
        outcome.blocked_origins.extend(origins);
    }

    /// Takes in a publish answer: published records sync next, the rest retry and block their
    /// ordering domains.
    fn published(&mut self, event: Option<Event>) {
        let Some(batch) = self.publishing.take() else {
            return;
        };
        let task_id = TaskKey::DrainSyncOutbox;
        match event {
            Some(Event::Net(NetEvent::DocumentSync(DocumentNetEvent::DocumentsPublished {
                lineages,
                settled,
                ..
            }))) => {
                let batch = appended_on(batch, &lineages, &settled);
                self.settled(&batch);
                self.awaiting = Some(batch);
            }
            Some(Event::Net(NetEvent::DocumentSync(
                DocumentNetEvent::DocumentsPartiallyPublished {
                    published_indices,
                    retry_indices,
                    error,
                    lineages,
                    settled,
                },
            ))) => {
                warn!(
                    task_id = ?task_id,
                    published = published_indices.len(),
                    retry = retry_indices.len(),
                    error = %error,
                    "Partially created local document sync batch"
                );
                let batch = appended_on(batch, &lineages, &settled);
                match batch.sync_subset(&retry_indices) {
                    Some(retried) => self.block(retried.ordering_domains()),
                    None => self.block(batch.ordering_domains()),
                }
                let Some(published) = batch.sync_subset(&published_indices) else {
                    warn!(task_id = ?task_id, "Invalid partial document publish indices");
                    return;
                };
                // Every published entry is in the oplog, but only those no retried entry before
                // them shares a topic or origin with sync now.
                self.settled(&published);
                let (ready, waiting) = ready_entries(&batch, &published_indices, &retry_indices);
                if let Some(waiting) = batch.sync_subset(&waiting) {
                    self.block(waiting.ordering_domains());
                }
                if let Some(ready) = batch.sync_subset(&ready)
                    && !ready.record_keys.is_empty()
                {
                    self.awaiting = Some(ready);
                }
            }
            Some(Event::Net(NetEvent::DocumentSync(DocumentNetEvent::Error { error, .. }))) => {
                warn!(
                    task_id = ?task_id,
                    error = %error,
                    "Failed to create local document sync batch"
                );
                self.block(batch.ordering_domains());
            }
            Some(Event::Net(NetEvent::Error(error))) => {
                warn!(
                    task_id = ?task_id,
                    error = ?error,
                    "Failed to create local document sync batch"
                );
                self.block(batch.ordering_domains());
            }
            other => {
                warn!(
                    task_id = ?task_id,
                    event = ?other,
                    "Unexpected local document sync batch result"
                );
                self.block(batch.ordering_domains());
            }
        }
    }

    /// Keeps the evidence of published records whose row stays, and counts the rows that are gone.
    fn settled(&mut self, published: &DrainSubBatch) {
        self.out.published.extend(evidence(published));
        let keys = published.record_keys.iter().enumerate();
        let gone = keys.filter(|(index, _)| published.stamp(*index).settled);
        let gone: Vec<_> = gone.map(|(_, key)| key.clone()).collect();
        self.out.outcome.deleted += gone.len();
        self.out.deleted.extend(gone);
    }

    fn publish_time(&mut self) {
        let elapsed = self.now_ms.saturating_sub(self.started_ms);
        self.out.publish_elapsed += Duration::from_millis(elapsed);
    }

    /// One member of a publish window; the closed window takes in the sync, then the publish.
    fn window(&mut self, event: GroupEvent) -> PublishTurn {
        match event {
            GroupEvent::Member { index: 0, result } => {
                self.publish_time();
                let event = match result {
                    GroupResult::Done(event) => Some(*event),
                    _ => None,
                };
                self.window_publish = Some(event);
                Ok(Next::Wait)
            }
            GroupEvent::Member { result, .. } => {
                let synced = result.child_outcome::<FinishedBatch, IoError>();
                self.window_sync = Some(synced);
                Ok(Next::Wait)
            }
            GroupEvent::Closed => {
                let synced = self.window_sync.take().flatten();
                self.synced(synced);
                let published = self.window_publish.take().flatten();
                self.published(published);
                self.advance()
            }
            GroupEvent::Finished { .. } => Err(IoError::Unexpected {
                expected: "a publish window member",
                got: "a finished group",
            }),
        }
    }
}

/// The publications of `batch` a later drain may rely on: each record with the lineage its
/// topic had and its row's digest. A record missing either publishes again on a retry.
fn evidence(batch: &DrainSubBatch) -> Vec<(Vec<u8>, Publication)> {
    let publication = |index: usize| {
        let stamp = Some(batch.stamp(index)).filter(|stamp| !stamp.settled)?;
        let (lineage, digest) = (stamp.lineage?, stamp.digest?);
        Some(Publication { lineage, digest })
    };
    (batch.record_keys.iter().enumerate())
        .filter_map(|(index, key)| Some((key.clone(), publication(index)?)))
        .collect()
}

/// The outbox row that may go with the commit of each entry's event. The row of any other entry
/// still orders the later events of its origin or brings its follow-ups back after a crash.
fn settled_rows(batch: &DrainSubBatch) -> Vec<Option<SettledRow>> {
    let row = |(index, key): (usize, &Vec<u8>)| {
        let plain = batch.origins.get(index).is_some_and(Option::is_none);
        let digest = batch.stamp(index).digest;
        let target = batch.targets.get(index).filter(|_| plain)?;
        let (true, Some(digest)) = (leaves_nothing(target), digest) else {
            return None;
        };
        let key = key.clone().into();
        Some(SettledRow { key, digest })
    };
    batch.record_keys.iter().enumerate().map(row).collect()
}

/// Whether a published event of `target` leaves this node only its sync to do, which the sync
/// engine repeats by itself: after a failure until the peers have it, and after a restart.
fn leaves_nothing(target: &DocumentTarget) -> bool {
    matches!(
        target,
        DocumentTarget::MetadataRegistry { .. }
            | DocumentTarget::MetadataCreateEvent { .. }
            | DocumentTarget::MetadataDocumentLifecycle { .. }
            | DocumentTarget::MetadataGraphLifecycle { .. }
            | DocumentTarget::PersistentIdMapping { .. }
            | DocumentTarget::GitRecord { .. }
    )
}

/// Binds each entry of `batch` to the lineage its publish found or appended it on, which its
/// evidence and its finish guard then hold; an unreported lineage is unknown. The rows at `settled`
/// are gone.
fn appended_on(
    mut batch: DrainSubBatch,
    lineages: &[Option<[u8; 32]>],
    settled: &[usize],
) -> DrainSubBatch {
    batch
        .stamps
        .resize(batch.record_keys.len(), RowStamp::default());
    for (index, stamp) in batch.stamps.iter_mut().enumerate() {
        stamp.lineage = lineages.get(index).copied().flatten();
        stamp.settled = settled.contains(&index);
    }
    batch
}

/// Whether an entry of `first` whose row is left shares its topic or admin origin with `second`, so
/// that its sync decides about both. An entry without a row is in the oplog for good: a failed sync
/// repeats by itself, and a replaced topic journals the event until it is in the outbox again.
fn shares_domain(first: &DrainSubBatch, second: &DrainSubBatch) -> bool {
    let (later_topics, later_origins) = second.ordering_domains();
    let mut left = (0..first.record_keys.len()).filter(|index| !first.stamp(*index).settled);
    left.any(|index| {
        let origin = first.origins.get(index).copied().flatten();
        first
            .topics
            .get(index)
            .is_some_and(|topic| later_topics.contains(topic))
            || origin.is_some_and(|origin| later_origins.contains(&origin))
    })
}

/// Splits the entries of `batch` at `published` into those that wait behind no entry at `retried`
/// before them by topic or admin origin, and the others, which wait unsynced so no peer receives
/// them ahead of a retry.
fn ready_entries(
    batch: &DrainSubBatch,
    published: &[usize],
    retried: &[usize],
) -> (Vec<usize>, Vec<usize>) {
    let marked = |indices: &[usize]| {
        let mut marks = vec![false; batch.topics.len()];
        for &index in indices {
            if let Some(mark) = marks.get_mut(index) {
                *mark = true;
            }
        }
        marks
    };
    let (retry, mut ready) = (marked(retried), marked(published));
    let mut held = HeldDomains::default();
    for (index, &topic) in batch.topics.iter().enumerate() {
        let origin = batch.origins.get(index).copied().flatten();
        if retry[index] {
            held.hold(topic, origin);
            ready[index] = false;
        } else if ready[index] && held.waits(topic, origin) {
            ready[index] = false;
        }
    }
    let waiting = (published.iter().copied())
        .filter(|&index| !ready.get(index).is_some_and(|&mark| mark))
        .collect();
    let ready = (0..ready.len()).filter(|&index| ready[index]).collect();
    (ready, waiting)
}

#[cfg(test)]
#[path = "publish_batches_tests.rs"]
mod tests;
