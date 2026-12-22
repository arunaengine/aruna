//! Remembers the oplog op each local publish became, so a publish repeated after a restart finds
//! that op instead of appending the event again.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::DocumentSyncService;
use crate::error::{NetError, Result};
use ::irokle::{Storage as _, TopicPayload};
use aruna_core::document::DocumentEvent;
use commonstorage::WriteBatch;
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};

/// Event keys (topic, then a hash of event id and target) to the op id they became; a topic id
/// alone keys the mark: the sequence and id of this node's last own op the keyspace covers.
pub(in crate::document_sync) const PUBLISHED_KEYSPACE: &str = "document-sync-published";
/// Locks for the check and the append of a topic; a topic takes the one its first byte names.
pub(in crate::document_sync) const PUBLISH_LOCKS: usize = 64;
/// Own ops one read of the unrecorded tail takes.
const TAIL_PAGE: usize = 256;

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
    /// a genesis tie-break removed is gone, so the event is published again.
    pub(in crate::document_sync) fn published_op(
        &self,
        topic_id: ::irokle::TopicId,
        actor_id: ::irokle::ActorId,
        key: &[u8],
    ) -> Result<Option<::irokle::Op>> {
        self.record_tail(topic_id, actor_id)?;
        let stored = self.published.get(key).map_err(failed)?;
        let Some(op_id) = stored.and_then(|value| stored_id(&value)) else {
            return Ok(None);
        };
        self.node.storage().get_op(&op_id).map_err(failed)
    }

    /// Records the event of each op under its key and moves the mark of each topic to its last op,
    /// in one commit. The ops of a topic come in the order they were appended.
    pub(in crate::document_sync) fn keep_published<'a>(
        &self,
        published: impl IntoIterator<Item = (&'a [u8], &'a ::irokle::Op)>,
    ) -> Result<()> {
        let mut rows = self.db.batch();
        let mut marks = BTreeMap::new();
        for (key, op) in published {
            rows.insert(&self.published, key, op.id.as_bytes());
            let body = &op.signed.body;
            marks.insert(body.topic_id, (body.actor_seq, op.id));
        }
        for (topic_id, mark) in marks {
            self.move_mark(&mut rows, topic_id, mark);
        }
        rows.commit().map_err(failed)
    }

    fn move_mark(
        &self,
        rows: &mut WriteBatch,
        topic_id: ::irokle::TopicId,
        (seq, op_id): (u64, ::irokle::OpId),
    ) {
        let mut mark = seq.to_be_bytes().to_vec();
        mark.extend_from_slice(op_id.as_bytes());
        rows.insert(&self.published, topic_id.as_bytes(), mark);
    }

    /// Forgets the op the event under `key` became, so its next publish appends it again.
    pub(in crate::document_sync) fn forget_published(&self, key: &[u8]) -> Result<()> {
        self.published.remove(key).map_err(failed)
    }

    /// Records the own ops after the mark, appended but not recorded when the process stopped in
    /// between. A mark the lineage lost reads from this node's first op again.
    fn record_tail(&self, topic_id: ::irokle::TopicId, actor_id: ::irokle::ActorId) -> Result<()> {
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
                    && let Ok(event) = envelope.decode_event::<DocumentEvent>()
                {
                    let key = event_key(topic_id, &event)?;
                    rows.insert(&self.published, key, op.id.as_bytes());
                }
            }
            self.move_mark(&mut rows, topic_id, last);
            rows.commit().map_err(failed)?;
            after = last.0;
            if page.len() < TAIL_PAGE {
                return Ok(());
            }
        }
    }
}
