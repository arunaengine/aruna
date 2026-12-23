//! Remembers the oplog op and the position in it that each local publish became, so a repeated
//! publish finds that op instead of appending the event again.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::DocumentSyncService;
use crate::error::{NetError, Result};
use ::irokle::{Storage as _, TopicPayload};
use aruna_core::document::{DocumentBatch, DocumentEvent};
use parking_lot::Mutex;
use std::collections::BTreeSet;

/// Event keys (topic, then a hash of event id and target) to the op id they became and their
/// position in it; a topic id alone keys the mark: the sequence and id of this node's last own op
/// the keyspace covers.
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

/// The mark of a topic whose last own op the keyspace covers is `op_id` at `seq`.
pub(in crate::document_sync) fn mark_row((seq, op_id): (u64, ::irokle::OpId)) -> Vec<u8> {
    let mut mark = seq.to_be_bytes().to_vec();
    mark.extend_from_slice(op_id.as_bytes());
    mark
}

fn read_mark(value: &[u8]) -> Option<(u64, ::irokle::OpId)> {
    let (seq, op_id) = value.split_first_chunk::<8>()?;
    Some((u64::from_be_bytes(*seq), stored_id(op_id)?))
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

    /// Records the own ops after the mark: control ops, and events that peers brought back to a
    /// node restored from a backup. A mark the lineage lost reads from this node's first op again.
    pub(in crate::document_sync) fn record_tail(&self, topic_id: ::irokle::TopicId) -> Result<()> {
        let actor_id = ::irokle::actor_id_for(topic_id, self.node.peer_id());
        let storage = self.node.storage();
        let mark = self.published.get(topic_id.as_bytes()).map_err(failed)?;
        let mut after = 0;
        if let Some((seq, op_id)) = mark.and_then(|value| read_mark(&value)) {
            let held = storage.actor_index(&topic_id, &actor_id, seq);
            if held.map_err(failed)? == Some(op_id) {
                after = seq;
            }
        }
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
            rows.insert(&self.published, topic_id.as_bytes(), mark_row(last));
            rows.commit().map_err(failed)?;
            after = last.0;
            if page.len() < TAIL_PAGE {
                return Ok(());
            }
        }
    }
}
