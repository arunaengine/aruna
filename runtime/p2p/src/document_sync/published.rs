//! Remembers the oplog op and the position in it that each local publish became, so a repeated
//! publish finds that op instead of appending the event again.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::DocumentSyncService;
use super::cursor::applied_cursor_clock;
use crate::error::{NetError, Result};
use ::irokle::{Storage as _, TopicPayload};
use aruna_core::document::{DocumentBatch, DocumentEvent};
use aruna_core::types::Value;
use parking_lot::Mutex;
use std::collections::BTreeSet;

/// Event keys (topic, then a hash of event id and target) to the op id they became and their
/// position in it; a topic id alone keys the [`OwnMark`] of the topic.
pub(in crate::document_sync) const PUBLISHED_KEYSPACE: &str = "document-sync-published";
/// Locks for the check and the append of a topic; a topic takes the one its first byte names.
pub(in crate::document_sync) const PUBLISH_LOCKS: usize = 64;
/// Own ops one read of the unrecorded tail takes.
pub(in crate::document_sync) const TAIL_PAGE: usize = 256;

pub(in crate::document_sync) fn event_key(
    topic_id: ::irokle::TopicId,
    event: &DocumentEvent,
) -> Result<Vec<u8>> {
    let identity = (event.event_id(), event.target());
    let identity = postcard::to_allocvec(&identity).map_err(failed)?;
    let mut key = topic_id.as_bytes().to_vec();
    key.extend_from_slice(blake3::hash(&identity).as_bytes());
    Ok(key)
}

fn failed(error: impl std::fmt::Display) -> NetError {
    NetError::Bootstrap(error.to_string())
}

fn stored_id(value: &[u8]) -> Option<::irokle::OpId> {
    let bytes: [u8; 32] = value.try_into().ok()?;
    Some(::irokle::OpId::from_bytes(bytes))
}

/// The note of a document event: the op it became and its position there.
pub(in crate::document_sync) fn note_row((op_id, position): (::irokle::OpId, u32)) -> Vec<u8> {
    let mut note = op_id.as_bytes().to_vec();
    note.extend_from_slice(&position.to_be_bytes());
    note
}

fn read_note(value: &[u8]) -> Option<(::irokle::OpId, u32)> {
    let (op_id, position) = value.split_last_chunk::<4>()?;
    Some((stored_id(op_id)?, u32::from_be_bytes(*position)))
}

/// What a topic holds of this node: the last own op whose documents have notes, and the sequence up
/// to which own events applied before they were published. Only publishes write it, so they never
/// meet a pass at the cursor of the topic.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::document_sync) struct OwnMark {
    pub(in crate::document_sync) seq: u64,
    pub(in crate::document_sync) op_id: ::irokle::OpId,
    pub(in crate::document_sync) applied: u64,
}

impl OwnMark {
    pub(in crate::document_sync) fn row(&self) -> Vec<u8> {
        let mut mark = self.seq.to_be_bytes().to_vec();
        mark.extend_from_slice(self.op_id.as_bytes());
        mark.extend_from_slice(&self.applied.to_be_bytes());
        mark
    }

    /// A mark without the applied sequence, as earlier versions wrote it, leaves it to the cursor.
    fn read(value: &[u8]) -> Option<Self> {
        let (seq, rest) = value.split_first_chunk::<8>()?;
        let (op_id, applied) = rest.split_first_chunk::<32>()?;
        let applied = match applied.is_empty() {
            true => 0,
            false => u64::from_be_bytes(applied.try_into().ok()?),
        };
        Some(Self {
            seq: u64::from_be_bytes(*seq),
            op_id: ::irokle::OpId::from_bytes(*op_id),
            applied,
        })
    }
}

impl DocumentSyncService {
    /// Holds the publish locks of all `topics` while the guards live. Each lock is taken once and
    /// in one order, so topics that share a lock and two publishes never wait for each other.
    pub(in crate::document_sync) fn lock_topics(
        &self,
        topics: impl Iterator<Item = ::irokle::TopicId>,
    ) -> Vec<parking_lot::MutexGuard<'_, ()>> {
        let places: BTreeSet<usize> = topics
            .map(|topic_id| usize::from(topic_id.as_bytes()[0]) % self.publish_locks.len())
            .collect();
        let locks = places.into_iter().map(|place| &self.publish_locks[place]);
        locks.map(Mutex::lock).collect()
    }

    /// The lineage root `op` is stored on, read with its actor index entry from one snapshot;
    /// `None` once that entry holds no such op, as after a genesis tie-break removed it.
    pub(in crate::document_sync) fn appended_lineage(
        &self,
        op: &::irokle::Op,
    ) -> Result<Option<[u8; 32]>> {
        let body = &op.signed.body;
        let (peer, actors) = (self.node.peer_id(), BTreeSet::new());
        let read = |snapshot: &dyn ::irokle::storage::SnapshotRead| -> ::irokle::Result<_> {
            let Some(view) = snapshot.request_view(&body.topic_id, &peer, &actors)? else {
                return Ok(None);
            };
            let after = body.actor_seq.saturating_sub(1);
            let indexed = snapshot.actor_range(&body.topic_id, &body.actor_id, after, 1)?;
            let holds = indexed.first() == Some(&(body.actor_seq, op.id))
                && snapshot.get_position(&op.id)?.is_some();
            Ok(holds.then(|| crate::shard_manifest::lineage_root(&view.genesis)))
        };
        self.node.storage().read_snapshot(read).map_err(failed)
    }

    /// The op on the current lineage this node published the event under `key` as. A recorded op
    /// a genesis tie-break removed is gone, and one that holds another event at the recorded
    /// position names nothing, so the event is published again. [`Self::record_tail`] comes first.
    pub(in crate::document_sync) fn published_op(
        &self,
        topic_id: ::irokle::TopicId,
        key: &[u8],
    ) -> Result<Option<::irokle::Op>> {
        let stored = self.published.get(key).map_err(failed)?;
        let Some((op_id, position)) = stored.and_then(|value| read_note(&value)) else {
            return Ok(None);
        };
        let Some(op) = self.node.storage().get_op(&op_id).map_err(failed)? else {
            return Ok(None);
        };
        let TopicPayload::Event(envelope) = &op.signed.body.payload else {
            return Ok(None);
        };
        let event = DocumentBatch::read(envelope).ok();
        let event = event.and_then(|batch| batch.event(position));
        let named = event.map(|event| event_key(topic_id, &event)).transpose()?;
        Ok((named.as_deref() == Some(key)).then_some(op))
    }

    /// Forgets the op the event under `key` became, so its next publish appends it again.
    pub(in crate::document_sync) fn forget_published(&self, key: &[u8]) -> Result<()> {
        self.published.remove(key).map_err(failed)
    }

    /// The mark of a topic; `None` without one and once the lineage lost its op.
    pub(in crate::document_sync) fn own_mark(
        &self,
        topic_id: ::irokle::TopicId,
    ) -> Result<Option<OwnMark>> {
        let mark = self.published.get(topic_id.as_bytes()).map_err(failed)?;
        let Some(mark) = mark.and_then(|value| OwnMark::read(&value)) else {
            return Ok(None);
        };
        let actor_id = ::irokle::actor_id_for(topic_id, self.node.peer_id());
        let held = (self.node.storage()).actor_index(&topic_id, &actor_id, mark.seq);
        Ok((held.map_err(failed)? == Some(mark.op_id)).then_some(mark))
    }

    /// The clock up to which this node applied a topic: what its passes left in the cursor
    /// `stored`, and the own events, which apply before they are published.
    pub(in crate::document_sync) fn applied_clock(
        &self,
        (topic_id, genesis): (::irokle::TopicId, ::irokle::OpId),
        stored: Option<Value>,
    ) -> Result<::irokle::ActorClock> {
        let mut clock = applied_cursor_clock(self.node.storage(), topic_id, genesis, stored)?;
        if let Some(mark) = self.own_mark(topic_id)?.filter(|mark| mark.applied > 0) {
            let own = ::irokle::actor_id_for(topic_id, self.node.peer_id());
            clock.observe(own, mark.applied);
        }
        Ok(clock)
    }

    /// Records the own ops after the mark: control ops, and events that peers brought back to a
    /// node restored from a backup. A mark the lineage lost reads from this node's first op again.
    pub(in crate::document_sync) fn record_tail(&self, topic_id: ::irokle::TopicId) -> Result<()> {
        let actor_id = ::irokle::actor_id_for(topic_id, self.node.peer_id());
        let storage = self.node.storage();
        let mark = self.own_mark(topic_id)?;
        let (mut after, applied) = mark.map_or((0, 0), |mark| (mark.seq, mark.applied));
        loop {
            let page = storage.actor_range(&topic_id, &actor_id, after, TAIL_PAGE);
            let page = page.map_err(failed)?;
            let Some(&last) = page.last() else {
                return Ok(());
            };
            let mut rows = self.db.batch();
            for (_, op_id) in &page {
                let Some(op) = storage.get_op(op_id).map_err(failed)? else {
                    continue;
                };
                if let TopicPayload::Event(envelope) = &op.signed.body.payload
                    && let Ok(batch) = DocumentBatch::read(envelope)
                {
                    for (position, event) in batch.events() {
                        let key = event_key(topic_id, &event)?;
                        rows.insert(&self.published, key, note_row((op.id, position)));
                    }
                }
            }
            let (seq, op_id) = last;
            let mark = OwnMark {
                seq,
                op_id,
                applied,
            };
            rows.insert(&self.published, topic_id.as_bytes(), mark.row());
            rows.commit().map_err(failed)?;
            after = seq;
            if page.len() < TAIL_PAGE {
                return Ok(());
            }
        }
    }
}
