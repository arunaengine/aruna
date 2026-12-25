//! Commits sync rows and the rows of the node that belong to them in one commit of the storage
//! thread: new events with their notes, the marks of their topics and the outbox rows they end.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ::irokle::net::IrohNet;
use ::irokle::storage::Storage as _;
use ::irokle::{
    BoundEvent, DatabaseStorage, Op, OpBody, OpId, StagedChange, TopicId, TopicPayload,
};
use aruna_core::document::SettledRow;
use aruna_core::document_apply::cursor::OwnMark;
use aruna_core::document_apply::topic_cursor_key;
use aruna_core::effects::StorageEffect;
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::{CommitPart, TransactionOwner};
use aruna_core::keyspaces::{APPLIED_OPS_KEYSPACE, REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::placement::bucket_moves;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{Key, Value};
use commonstorage::Durability;
use tracing::warn;

use super::DocumentSyncService;
use super::cursor::applied_cursor_clock;
use super::published::{TAIL_PAGE, note_row};
use super::undelivered::DeliveryWatch;
use crate::error::{NetError, Result};

/// Tries of one commit. Each conflict means that another commit changed a row it had read.
const COMMIT_TRIES: usize = 8;
/// About the bytes one event's note and one topic's mark add to a commit.
const NOTE_BYTES: usize = 128;
const MARK_BYTES: usize = 128;

/// Signed events that go into one commit, and the documents they carry.
#[derive(Default)]
pub(in crate::document_sync) struct EventRun {
    pub(in crate::document_sync) events: Vec<BoundEvent>,
    pub(in crate::document_sync) documents: Vec<RunDocument>,
}

/// A document event of a run: which signed event carries it at which position, the key of its
/// note, its outbox row and its placement. This node has not applied a `relayed` one.
pub(in crate::document_sync) struct RunDocument {
    pub(in crate::document_sync) place: (usize, u32),
    pub(in crate::document_sync) relayed: bool,
    pub(in crate::document_sync) key: Vec<u8>,
    pub(in crate::document_sync) row: Option<(SettledRow, PlacementRef)>,
}

/// The ops a run became, and whether the outbox row of each document went with them.
pub(in crate::document_sync) struct AppendedRun {
    pub(in crate::document_sync) ops: Vec<Op>,
    pub(in crate::document_sync) settled: Vec<bool>,
}

impl DocumentSyncService {
    /// Appends the events of `run` in one commit, or none of them. The caller holds the publish
    /// locks of their topics and is on a thread that may block.
    pub(in crate::document_sync) fn commit_run(&self, run: &EventRun) -> Result<AppendedRun> {
        let mut lost = StorageError::TransactionConflict;
        for _ in 0..COMMIT_TRIES {
            match self.try_run(run) {
                Err(NetError::Storage(error @ StorageError::TransactionConflict)) => lost = error,
                outcome => return outcome,
            }
        }
        Err(lost.into())
    }

    fn try_run(&self, run: &EventRun) -> Result<AppendedRun> {
        let topics: BTreeSet<TopicId> = run.events.iter().map(|event| event.topic_id).collect();
        let mut change = (self.node.begin_change(topics.iter().copied())).map_err(failed)?;
        // The turns keep a further reset out. Events of an earlier one go out again first.
        let evicted = self.node.pending_evictions().map_err(failed)?;
        if let Some(eviction) = evicted.iter().find(|one| topics.contains(&one.topic_id)) {
            return Err(NetError::TopicNotReady(eviction.topic_id.to_string()));
        }
        let mut txn = self.db.transaction().map_err(failed)?;
        let created = change.create_events(&mut txn, &run.events);
        let ops = created.map_err(|error| match error {
            ::irokle::Error::GenesisMoved => NetError::LineageMoved(joined_names(&topics)),
            error => failed(error),
        })?;
        let mut chains: BTreeMap<TopicId, (OpId, Vec<&Op>)> = BTreeMap::new();
        for (event, op) in run.events.iter().zip(&ops) {
            let chain = chains.entry(event.topic_id);
            (chain.or_insert_with(|| (event.genesis, Vec::new())).1).push(op);
        }
        let mut relayed = BTreeSet::new();
        for document in &run.documents {
            let (event, position) = document.place;
            let op = (ops.get(event)).ok_or_else(|| failed("a document without its event"))?;
            if document.relayed {
                relayed.insert(op.id);
            }
            let note = note_row((op.id, position));
            txn.insert(&self.published, document.key.as_slice(), note);
        }
        for (topic_id, (genesis, ops)) in &chains {
            if let Some(mark) = self.moved_mark((*topic_id, *genesis), ops, &relayed)? {
                txn.insert(&self.published, topic_id.as_bytes(), mark.row());
            }
        }
        let bytes = run.documents.len() * NOTE_BYTES + topics.len() * MARK_BYTES;
        change.charge_rows(bytes as u64).map_err(failed)?;
        let late = Arc::new(AtomicBool::new(false));
        let part = SyncPart {
            change,
            net: self.net.clone(),
            runtime: self.runtime.clone(),
            late: late.clone(),
            delivery: self.delivery.clone(),
        };
        let owner = self.storage.attach(txn, Box::new(part))?;
        let settled = self.runtime.block_on(self.settle_run(owner, run));
        if settled.as_ref().is_err_and(unknown_outcome) {
            // The events may be there now or later, but nobody else syncs their topics then.
            late.store(true, Ordering::SeqCst);
            self.delivery.note(&topics);
            recheck_topics(&self.net, topics);
        }
        Ok(AppendedRun {
            ops,
            settled: settled?,
        })
    }

    /// Adds the rows of the node to the transaction of `owner` and commits it.
    async fn settle_run(&self, mut owner: TransactionOwner, run: &EventRun) -> Result<Vec<bool>> {
        let Some(txn_id) = owner.id() else {
            return Err(StorageError::TransactionNotFound.into());
        };
        let rows = run.documents.iter().filter_map(|one| one.row.as_ref());
        let rows = rows.map(|(row, _)| (SYNC_OUTBOX_KEYSPACE, row.key.clone()));
        let config = (REALM_CONFIG_KEYSPACE, Key::from(*self.realm_id.as_bytes()));
        let reads: Vec<(&'static str, Key)> = [config].into_iter().chain(rows).collect();
        let read = StorageEffect::BatchRead {
            reads,
            txn_id: Some(txn_id),
        };
        let mut values = match self.storage.send_storage_effect(read).await {
            Event::Storage(StorageEvent::BatchReadResult { values }) => {
                values.into_iter().map(|(_, value)| value)
            }
            other => return Err(unexpected(other)),
        };
        let config: Option<Value> = values.next().flatten();
        // A row that was replaced since the drain read it stays for the next drain. In a moving
        // bucket a row stays until its sync, or a holder that leaves could report all delivered.
        let config = (config.filter(|_| run.documents.iter().any(|one| one.row.is_some())))
            .map(|config| RealmConfigDocument::from_bytes(&config));
        let moves = |placement| match &config {
            Some(Ok(config)) => bucket_moves(config, placement),
            Some(Err(_)) => true,
            None => false,
        };
        let mut deletes = Vec::with_capacity(run.documents.len());
        let mut settled = vec![false; run.documents.len()];
        for (document, settled) in run.documents.iter().zip(&mut settled) {
            let Some((row, placement)) = &document.row else {
                continue;
            };
            let value: Option<Value> = values.next().flatten();
            *settled = value.is_some_and(|value| *blake3::hash(&value).as_bytes() == row.digest)
                && !moves(placement);
            if *settled {
                deletes.push((SYNC_OUTBOX_KEYSPACE, row.key.clone()));
            }
        }
        let ended = StorageEffect::BatchDelete {
            deletes,
            txn_id: Some(txn_id),
        };
        if let event @ Event::Storage(StorageEvent::Error { .. }) =
            self.storage.send_storage_effect(ended).await
        {
            return Err(unexpected(event));
        }
        let commit = StorageEffect::CommitTransaction { txn_id };
        match self.storage.send_storage_effect(commit).await {
            Event::Storage(StorageEvent::TransactionCommitted { .. }) => {
                owner.finish();
                Ok(settled)
            }
            other => {
                // The storage thread has it now, and only an answer proves that nothing was applied.
                match &other {
                    Event::Storage(StorageEvent::Error { error }) if error.proves_no_commit() => {
                        owner.finish()
                    }
                    _ => owner.unknown(),
                }
                Err(unexpected(other))
            }
        }
    }

    /// The mark of a topic after `ops`, the next own ops of this node, whose events applied before
    /// they were published. Its applied sequence stays before a `relayed` event, and where an own
    /// event below `ops` still waits for a pass, as after a restore, since the node would skip it.
    fn moved_mark(
        &self,
        (topic_id, genesis): (TopicId, OpId),
        ops: &[&Op],
        relayed: &BTreeSet<OpId>,
    ) -> Result<Option<OwnMark>> {
        let (Some(first), Some(last)) = (ops.first(), ops.last()) else {
            return Ok(None);
        };
        let first = &first.signed.body;
        let mut applied = self.own_mark(topic_id)?.map_or(0, |mark| mark.applied);
        if first.actor_seq > applied.saturating_add(1) {
            // Only a pass can have applied more. It moves on in the same lineage alone, so what is
            // read here stays true.
            let stored = self.storage_read(APPLIED_OPS_KEYSPACE, topic_cursor_key(topic_id));
            let stored = self.runtime.block_on(stored)?;
            let cursor = applied_cursor_clock(self.node.storage(), topic_id, genesis, stored)?;
            applied = applied.max(cursor.get(&first.actor_id));
        }
        let own = ops.iter().take_while(|op| !relayed.contains(&op.id)).last();
        if let Some(own) = own
            && self.follows_applied(topic_id, first, applied)?
        {
            applied = own.signed.body.actor_seq;
        }
        Ok(Some(OwnMark {
            seq: last.signed.body.actor_seq,
            op_id: last.id,
            applied,
        }))
    }

    /// Whether no own event lies between the applied sequence and the op `first`.
    fn follows_applied(&self, topic_id: TopicId, first: &OpBody, applied: u64) -> Result<bool> {
        let between = first.actor_seq.saturating_sub(applied.saturating_add(1));
        let between = usize::try_from(between).unwrap_or(usize::MAX);
        if between == 0 || between > TAIL_PAGE {
            return Ok(between == 0);
        }
        let storage = self.node.storage();
        let skipped = storage.actor_range(&topic_id, &first.actor_id, applied, between);
        for (_, op_id) in skipped.map_err(failed)? {
            let op = storage.get_op(&op_id).map_err(failed)?;
            let event = |op: &Op| matches!(op.signed.body.payload, TopicPayload::Event(_));
            if op.as_ref().is_none_or(event) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Irokle's part of a commit of the storage thread.
struct SyncPart {
    change: StagedChange,
    net: Arc<IrohNet<DatabaseStorage>>,
    runtime: tokio::runtime::Handle,
    /// Set once the caller gave up on the commit without knowing its outcome.
    late: Arc<AtomicBool>,
    delivery: Arc<DeliveryWatch>,
}

impl CommitPart for SyncPart {
    fn durability(&self) -> Durability {
        self.change.durability()
    }

    fn publish(self: Box<Self>) {
        let Self {
            change,
            net,
            runtime,
            late,
            delivery,
        } = *self;
        let published = change.publish();
        // The follow-up may commit, which the storage thread must not wait for.
        runtime.spawn_blocking(move || {
            published.follow_up();
            // Whoever published syncs the topics itself unless it gave up on the commit.
            if late.load(Ordering::SeqCst) {
                let created = published.created.iter();
                let topics = created.map(|op| op.signed.body.topic_id).collect();
                delivery.note(&topics);
                recheck_topics(&net, topics);
            }
        });
    }

    fn refuse(self: Box<Self>, error: &commonstorage::Error) {
        self.change.refuse(error);
    }
}

/// Lets the resync loop bring what `topics` hold to their peers.
pub(in crate::document_sync) fn recheck_topics(
    net: &IrohNet<DatabaseStorage>,
    topics: BTreeSet<TopicId>,
) {
    for topic_id in topics {
        if let Err(error) = net.schedule_topic_recheck(topic_id) {
            warn!(%topic_id, %error, "The peers of a topic wait for the next sweep");
        }
    }
}

/// Whether a commit that ended with `error` may have happened, or may still happen.
pub(in crate::document_sync) fn unknown_outcome(error: &NetError) -> bool {
    matches!(error, NetError::Storage(error) if !error.proves_no_commit())
}

/// Whether a commit was withdrawn because the storage did not get to it in time.
pub(in crate::document_sync) fn waited_out(error: &NetError) -> bool {
    matches!(error, NetError::Storage(StorageError::RolledBack(cause)) if **cause == StorageError::Timeout)
}

fn failed(error: impl std::fmt::Display) -> NetError {
    NetError::Bootstrap(error.to_string())
}

pub(in crate::document_sync) fn unexpected(event: Event) -> NetError {
    match event {
        Event::Storage(StorageEvent::Error { error }) => error.into(),
        other => NetError::Dht(format!(
            "unexpected storage event in document sync: {other:?}"
        )),
    }
}

fn joined_names(topics: &BTreeSet<TopicId>) -> String {
    let names: Vec<String> = topics.iter().map(TopicId::to_string).collect();
    names.join(", ")
}
