//! Owns document reconcile: shard topic membership plus the apply, cursor and check parts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::cursor::{applied_cursor_clock, applied_cursor_value};
use ::irokle::{Event as _, Storage as _};
use aruna_core::document::{BatchEvent, OverflowPage, ReconcileBatch};

use super::{
    DocumentEventBatch, DocumentSyncService, FRAME_LEN_LIMIT, REPLAY_BATCH_LIMIT,
    ShardPublisherPolicy, node_to_peer,
};
use crate::error::{NetError, Result};
use ::irokle::{PeerId, TopicControl, TopicPayload};
use aruna_core::document::{DocumentBatch, DocumentEvent, DocumentNetEvent};
use aruna_core::document_apply::topic_cursor_key;
use aruna_core::id::NodeId;
use aruna_core::structs::sync_quarantine::{SyncQuarantineIdentity, SyncRejection};
use aruna_core::types::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

impl DocumentSyncService {
    /// Reconciles shard topic membership to the current holder set: the publisher
    /// cutover installs before controls. `history_cutoff` freezes only for
    /// `verified_topics`; retained draining peers stay members until flushed.
    pub async fn reconcile_shard_membership(
        &self,
        topics: &[::irokle::TopicId],
        members: Vec<NodeId>,
        publishers: Vec<NodeId>,
        retained: &BTreeSet<NodeId>,
        verified_topics: &BTreeSet<::irokle::TopicId>,
    ) -> Result<()> {
        if topics.is_empty() {
            return Ok(());
        }

        let reconcile_guard = Arc::clone(&self.reconcile_lock).lock_owned().await;
        let local_peer = self.node.peer_id();
        // Membership and publish authority are separate sets; the adapter
        // installs exactly the sets it is handed and policy stays in operations.
        let member_peers: BTreeSet<PeerId> = members
            .into_iter()
            .map(|node_id| node_to_peer(&node_id))
            .chain(retained.iter().map(node_to_peer))
            .collect();
        if !member_peers.contains(&local_peer) {
            return Err(NetError::Bootstrap(
                "local node is not a shard member".to_string(),
            ));
        }
        let publisher_peers: BTreeSet<PeerId> = publishers
            .into_iter()
            .map(|node_id| node_to_peer(&node_id))
            .chain(retained.iter().map(node_to_peer))
            .collect();

        let mut seen_topics = BTreeSet::new();
        let topics: Vec<::irokle::TopicId> = topics
            .iter()
            .copied()
            .filter(|topic_id| seen_topics.insert(*topic_id))
            .collect();
        let mut states = Vec::with_capacity(topics.len());
        let mut policies = Vec::with_capacity(topics.len());
        let mut missing_topic = None;
        for topic_id in topics {
            let state = self
                .node
                .storage()
                .topic_state(&topic_id)
                .map_err(|error| NetError::Bootstrap(error.to_string()))?;
            let current = publisher_peers
                .iter()
                .copied()
                .map(|peer| ::irokle::actor_id_for(topic_id, peer))
                .collect();
            match state {
                Some(state) => {
                    if state.event_type_id != DocumentBatch::TYPE_ID {
                        return Err(NetError::Bootstrap(format!(
                            "Document sync topic {topic_id} has event type {}, expected {}",
                            state.event_type_id,
                            DocumentBatch::TYPE_ID
                        )));
                    }
                    let verified = verified_topics.contains(&topic_id);
                    let history_cutoff = verified
                        .then(|| self.history_cutoff(topic_id))
                        .transpose()?;
                    policies.push((
                        topic_id,
                        ShardPublisherPolicy {
                            current,
                            history_cutoff,
                        },
                    ));
                    states.push((topic_id, state));
                }
                None => {
                    missing_topic.get_or_insert(topic_id);
                    policies.push((
                        topic_id,
                        ShardPublisherPolicy {
                            current,
                            history_cutoff: None,
                        },
                    ));
                }
            }
        }
        self.shard_publishers.write().extend(policies);
        let sync_peers: BTreeSet<PeerId> = member_peers
            .iter()
            .copied()
            .filter(|peer| *peer != local_peer)
            .collect();
        self.allow_sync_peers(&sync_peers)?;
        if let Some(topic_id) = missing_topic {
            return Err(NetError::Bootstrap(format!(
                "document sync topic {topic_id} is missing"
            )));
        }

        // Control writes and the flush block, so they run off the async runtime. The task
        // owns the guard: a cancelled caller cannot let a newer reconcile in before it ends.
        let service = self.clone();
        tokio::task::spawn_blocking(move || {
            let _reconcile_guard = reconcile_guard;
            service.write_shard_controls(states, &member_peers, local_peer)
        })
        .await
        .map_err(|error| NetError::Bootstrap(error.to_string()))?
    }

    fn write_shard_controls(
        &self,
        states: Vec<(::irokle::TopicId, ::irokle::storage::TopicState)>,
        member_peers: &BTreeSet<PeerId>,
        local_peer: PeerId,
    ) -> Result<()> {
        let oplog = self.node.oplog();
        for (topic_id, state) in states {
            let missing_peers = member_peers
                .iter()
                .copied()
                .filter(|peer| *peer != local_peer && !state.members.contains(peer))
                .collect::<Vec<_>>();
            let stale_peers = state
                .members
                .iter()
                .copied()
                .filter(|peer| !member_peers.contains(peer))
                .collect::<Vec<_>>();
            if missing_peers.is_empty() && stale_peers.is_empty() {
                continue;
            }

            let actor_id = ::irokle::actor_id_for(topic_id, local_peer);
            for peer in missing_peers {
                oplog
                    .create_control_op(
                        topic_id,
                        actor_id,
                        TopicControl::AddPeer { peer },
                        self.node.signer(),
                    )
                    .map_err(|error| NetError::Bootstrap(error.to_string()))?;
            }
            for peer in stale_peers {
                oplog
                    .create_control_op(
                        topic_id,
                        actor_id,
                        TopicControl::RemovePeer { peer },
                        self.node.signer(),
                    )
                    .map_err(|error| NetError::Bootstrap(error.to_string()))?;
            }
            self.net.schedule_topic_recheck(topic_id)?;
        }

        self.flush_database()
    }
}

impl DocumentSyncService {
    /// Answers a reconcile operation with the topic's next batch.
    pub async fn reconcile_batch_event(
        &self,
        topic_id: ::irokle::TopicId,
        stored_cursor: Option<Value>,
    ) -> DocumentNetEvent {
        let batch = match self.reconcile_batch(topic_id, stored_cursor) {
            Ok(Some(batch)) => self.without_published(topic_id, batch).map(Some),
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        };
        match batch {
            Ok(batch) => DocumentNetEvent::ReconcileBatch(batch.map(Box::new)),
            Err(error) => DocumentNetEvent::Error {
                target: None,
                error: error.to_string(),
            },
        }
    }

    /// Answers an overflow replay with its next page.
    pub fn overflow_page_event(
        &self,
        topic_id: ::irokle::TopicId,
        start: Value,
        applied: Option<Value>,
    ) -> DocumentNetEvent {
        match self.overflow_page(topic_id, start, applied) {
            Ok(page) => DocumentNetEvent::OverflowPage(Box::new(page)),
            Err(error) => DocumentNetEvent::Error {
                target: None,
                error: error.to_string(),
            },
        }
    }

    /// Leaves out own events that a publish appended since the batch started. They applied before
    /// that, and the commit that appended them moved the mark of the topic over them.
    fn without_published(
        &self,
        topic_id: ::irokle::TopicId,
        mut batch: ReconcileBatch,
    ) -> Result<ReconcileBatch> {
        let own = ::irokle::actor_id_for(topic_id, self.node.peer_id());
        if batch.events.iter().all(|event| event.actor != own) {
            return Ok(batch);
        }
        let applied = self.own_mark(topic_id)?.map_or(0, |mark| mark.applied);
        (batch.events).retain(|event| event.actor != own || event.actor_seq > applied);
        Ok(batch)
    }

    /// A page is read again while an event in it waits, for example for a create behind the page.
    /// Each time the next page behind it comes along, and the cursor still ends the first one.
    fn add_ahead(
        &self,
        (topic_id, genesis): (::irokle::TopicId, ::irokle::OpId),
        cursor: &::irokle::ActorClock,
        page: &mut DocumentEventBatch,
    ) -> Result<()> {
        // Own events are applied, so a publish between two passes must not end the scan.
        let mut others = cursor.clone();
        others.set(::irokle::actor_id_for(topic_id, self.node.peer_id()), 0);
        let start = applied_cursor_value(self.node.storage(), topic_id, genesis, &others)?;
        let mut topics = self.read_ahead.lock();
        let read = topics.remove(&topic_id).filter(|(from, ..)| *from == start);
        let (mut end, mut ended) = (page.cursor.clone(), false);
        if let Some((_, mut ahead, before)) = read {
            ahead.merge(cursor);
            let next = self.document_event_batch(topic_id, &ahead, FRAME_LEN_LIMIT)?;
            // The page was applied before, so what still waits in it comes after what it waits for.
            page.events.splice(0..0, next.events);
            page.rejections.extend(next.rejections);
            // One more pass moves a cursor that this page let go, or reads nothing new and ends.
            page.more = next.cursor != ahead;
            (end, ended) = (next.cursor, before || !next.more);
        } else if !page.more {
            return Ok(());
        }
        topics.insert(topic_id, (start, end, ended));
        Ok(())
    }

    /// Lets each topic that was read to its end behind a waiting page be read again. An event of a
    /// later page may wait too, and what it waits for came after it was read.
    pub fn restart_scans(&self) {
        (self.read_ahead.lock()).retain(|_, (_, _, ended)| !*ended);
    }

    /// Counts one durably stored Git record for the readers of its document.
    pub fn note_git_record(&self, document_id: ulid::Ulid) -> DocumentNetEvent {
        aruna_core::git::record_written(document_id);
        DocumentNetEvent::GitRecordNoted
    }

    /// The next batch above the stored cursor; the cursor repairs itself here: a lost or failed
    /// eviction callback cannot make a rebuilt chain's early ops look applied.
    fn reconcile_batch(
        &self,
        topic_id: ::irokle::TopicId,
        stored_cursor: Option<Value>,
    ) -> Result<Option<ReconcileBatch>> {
        let Some(topic) = self
            .node
            .storage()
            .topic_state(&topic_id)
            .map_err(|error| NetError::Bootstrap(error.to_string()))?
        else {
            return Ok(None);
        };
        if topic.event_type_id != DocumentBatch::TYPE_ID {
            return Ok(None);
        }
        let storage = self.node.storage();
        let genesis = topic.genesis;
        let cursor = self.applied_clock((topic_id, genesis), stored_cursor)?;
        let mut batch = self.document_event_batch(topic_id, &cursor, FRAME_LEN_LIMIT)?;
        if batch.cursor == cursor {
            return Ok(None);
        }
        let start_value = applied_cursor_value(storage, topic_id, genesis, &cursor)?;
        let cursor_value = applied_cursor_value(storage, topic_id, genesis, &batch.cursor)?;
        self.add_ahead((topic_id, genesis), &cursor, &mut batch)?;
        let policies = self.shard_publishers.read();
        let policy = policies.get(&topic_id);
        let events = (batch.events.into_iter())
            .map(|(event, identity)| BatchEvent {
                publisher_allowed: policy
                    .is_none_or(|policy| policy.allows(&identity.actor, identity.actor_seq)),
                event,
                actor: identity.actor,
                actor_seq: identity.actor_seq,
                position: identity.position,
            })
            .collect();
        drop(policies);
        let batch = ReconcileBatch {
            start_value,
            cursor_key: topic_cursor_key(topic_id),
            cursor_value,
            rejections: batch.rejections,
            events,
            more: batch.more,
        };
        Ok(Some(batch))
    }

    /// The events after the encoded position `start`, until the topic's applied cursor.
    fn overflow_page(
        &self,
        topic_id: ::irokle::TopicId,
        start: Value,
        applied: Option<Value>,
    ) -> Result<OverflowPage> {
        let storage = self.node.storage();
        let Some(topic) = storage
            .topic_state(&topic_id)
            .map_err(|error| NetError::Bootstrap(error.to_string()))?
        else {
            return Ok(OverflowPage::TopicGone);
        };
        let genesis = topic.genesis;
        let clock = applied_cursor_clock(storage, topic_id, genesis, Some(start))?;
        let main = self.applied_clock((topic_id, genesis), applied)?;
        if clock.dominates(&main) {
            return Ok(OverflowPage::Finished);
        }
        let batch = self.document_event_batch(topic_id, &clock, FRAME_LEN_LIMIT)?;
        if batch.cursor == clock {
            return Ok(OverflowPage::Finished);
        }
        Ok(OverflowPage::Page {
            at: applied_cursor_value(storage, topic_id, genesis, &clock)?,
            next: applied_cursor_value(storage, topic_id, genesis, &batch.cursor)?,
            events: (batch.events.into_iter())
                .map(|(event, identity)| (event, identity.actor))
                .collect(),
        })
    }
}

impl DocumentSyncService {
    /// The clock up to which a topic's history counts from any author. For an author outside the set
    /// installed before, it stays where that set had it: what came since waits or was refused.
    fn history_cutoff(&self, topic_id: ::irokle::TopicId) -> Result<::irokle::ActorClock> {
        let clock = (self.node.storage().actor_clock(&topic_id))
            .map_err(|error| NetError::Bootstrap(error.to_string()))?;
        let policies = self.shard_publishers.read();
        let Some(ShardPublisherPolicy {
            current,
            history_cutoff: Some(before),
        }) = policies.get(&topic_id)
        else {
            return Ok(clock);
        };
        let mut cutoff = ::irokle::ActorClock::default();
        for (actor_id, actor_seq) in clock.iter() {
            let kept = match current.contains(actor_id) {
                true => *actor_seq,
                false => before.get(actor_id).min(*actor_seq),
            };
            cutoff.observe(*actor_id, kept);
        }
        Ok(cutoff)
    }

    /// The holder set of a shard topic with the topic's members. A member that the set does not name
    /// may have learned first that it holds the shard, so its documents wait for the next set instead
    /// of being refused for good.
    fn holder_view(
        &self,
        topic_id: ::irokle::TopicId,
    ) -> Result<Option<(ShardPublisherPolicy, BTreeSet<::irokle::ActorId>)>> {
        let Some(policy) = self.shard_publishers.read().get(&topic_id).cloned() else {
            return Ok(None);
        };
        let state = (self.node.storage().topic_state(&topic_id))
            .map_err(|error| NetError::Bootstrap(error.to_string()))?;
        let members = state.into_iter().flat_map(|state| state.members);
        let actors = members.map(|peer| ::irokle::actor_id_for(topic_id, peer));
        Ok(Some((policy, actors.collect())))
    }

    /// Returns one bounded causal batch above a component-wise cursor. It holds whole signed events
    /// only, so a cursor never stands between two documents of one.
    pub(in crate::document_sync) fn document_event_batch(
        &self,
        topic_id: ::irokle::TopicId,
        cursor: &::irokle::ActorClock,
        byte_limit: usize,
    ) -> Result<DocumentEventBatch> {
        let storage = self.node.storage();
        let topic_clock = storage
            .actor_clock(&topic_id)
            .map_err(|error| NetError::Bootstrap(error.to_string()))?;
        let holders = self.holder_view(topic_id)?;
        let mut held_back = false;
        let mut working_cursor = cursor.clone();
        let mut queued = BTreeSet::new();
        for (actor_id, actor_tip) in topic_clock.iter() {
            if working_cursor.get(actor_id) < *actor_tip {
                queued.insert(*actor_id);
            }
        }

        // A candidate can wait on a dependency actor's next contiguous op. Wake
        // it only after that actor reaches the required sequence.
        let mut blocked_by: BTreeMap<
            ::irokle::ActorId,
            BTreeMap<u64, BTreeSet<::irokle::ActorId>>,
        > = BTreeMap::new();
        let mut events = Vec::with_capacity(REPLAY_BATCH_LIMIT);
        let mut rejections = Vec::new();
        // Each document counts, and a signed event without documents counts as one.
        let mut processed = 0usize;
        let mut batch_bytes = 0usize;
        while processed < REPLAY_BATCH_LIMIT {
            let Some(actor_id) = queued.pop_first() else {
                break;
            };
            let actor_seq = working_cursor
                .get(&actor_id)
                .checked_add(1)
                .ok_or_else(|| {
                    NetError::Bootstrap("document sync actor sequence overflow".into())
                })?;
            if actor_seq > topic_clock.get(&actor_id) {
                continue;
            }
            let op_id = storage
                .actor_index(&topic_id, &actor_id, actor_seq)
                .map_err(|error| NetError::Bootstrap(error.to_string()))?
                .ok_or_else(|| {
                    NetError::Bootstrap(format!(
                        "missing document sync op for actor {actor_id} sequence {actor_seq}"
                    ))
                })?;
            let meta = storage
                .get_meta(&op_id)
                .map_err(|error| NetError::Bootstrap(error.to_string()))?
                .ok_or_else(|| {
                    NetError::Bootstrap(format!("missing document sync op meta {op_id}"))
                })?;
            if meta.topic_id != topic_id || meta.actor_id != actor_id || meta.actor_seq != actor_seq
            {
                return Err(NetError::Bootstrap(format!(
                    "document sync actor index mismatch for actor {actor_id} sequence {actor_seq}"
                )));
            }

            let mut missing = BTreeMap::new();
            for dependency in &meta.deps {
                let dependency_meta = storage
                    .get_meta(dependency)
                    .map_err(|error| NetError::Bootstrap(error.to_string()))?
                    .ok_or_else(|| {
                        NetError::Bootstrap(format!(
                            "missing document sync dependency meta {dependency}"
                        ))
                    })?;
                if dependency_meta.topic_id != topic_id {
                    return Err(NetError::Bootstrap(
                        "document sync dependency belongs to another topic".into(),
                    ));
                }
                if dependency_meta.actor_seq > working_cursor.get(&dependency_meta.actor_id) {
                    missing
                        .entry(dependency_meta.actor_id)
                        .and_modify(|sequence: &mut u64| {
                            *sequence = (*sequence).max(dependency_meta.actor_seq)
                        })
                        .or_insert(dependency_meta.actor_seq);
                }
            }
            if !missing.is_empty() {
                for (dependency_actor, dependency_seq) in missing {
                    blocked_by
                        .entry(dependency_actor)
                        .or_default()
                        .entry(dependency_seq)
                        .or_default()
                        .insert(actor_id);
                }
                continue;
            }

            let op = storage
                .get_op(&op_id)
                .map_err(|error| NetError::Bootstrap(error.to_string()))?
                .ok_or_else(|| NetError::Bootstrap(format!("missing document sync op {op_id}")))?;
            let op_bytes = postcard::experimental::serialized_size(&op)
                .map_err(|error| NetError::Bootstrap(error.to_string()))?;
            if op_bytes > FRAME_LEN_LIMIT {
                return Err(NetError::Bootstrap(
                    "document sync operation exceeds replay frame limit".into(),
                ));
            }
            let envelope = match &op.signed.body.payload {
                // Only documents wait: what the holders publish may build on a change of members.
                TopicPayload::Event(_)
                    if holders.as_ref().is_some_and(|(policy, members)| {
                        members.contains(&actor_id) && !policy.allows(&actor_id, actor_seq)
                    }) =>
                {
                    held_back = true;
                    continue;
                }
                TopicPayload::Event(envelope) => Some((envelope, DocumentBatch::read(envelope))),
                TopicPayload::Genesis(_) | TopicPayload::Control(_) => None,
            };
            let documents = match &envelope {
                Some((_, Ok(batch))) => batch.payloads().len(),
                _ => 1,
            };
            if processed > 0
                && (batch_bytes.saturating_add(op_bytes) > byte_limit
                    || processed + documents > REPLAY_BATCH_LIMIT)
            {
                break;
            }
            let mut identity = SyncQuarantineIdentity {
                topic: topic_id,
                actor: actor_id,
                actor_seq,
                position: 0,
            };
            // An undecodable payload is permanent: it becomes raw evidence and the cursor advances
            // instead of replaying forever. The other documents of its event apply.
            let undecodable = |identity, (type_id, payload): (&str, &[u8]), error: String| {
                let reason = format!("undecodable sync payload of type `{type_id}`: {error}");
                SyncRejection::raw(identity, payload.to_vec(), reason)
            };
            match envelope {
                Some((envelope, Ok(batch))) => {
                    for (position, payload) in (0..).zip(batch.payloads()) {
                        identity.position = position;
                        match DocumentEvent::from_payload(payload) {
                            Ok(event) => events.push((event, identity)),
                            Err(error) => {
                                let raw = (envelope.type_id.as_str(), &payload[..]);
                                rejections.push(undecodable(identity, raw, error.to_string()));
                            }
                        }
                    }
                }
                Some((envelope, Err(error))) => {
                    let raw = (envelope.type_id.as_str(), &envelope.payload[..]);
                    rejections.push(undecodable(identity, raw, error));
                }
                None => {}
            }
            working_cursor.observe(actor_id, actor_seq);
            processed += documents;
            batch_bytes = batch_bytes.saturating_add(op_bytes);

            let mut wake = BTreeSet::new();
            if let Some(waiters) = blocked_by.get_mut(&actor_id) {
                let ready = waiters
                    .range(..=actor_seq)
                    .map(|(sequence, _)| *sequence)
                    .collect::<Vec<_>>();
                for sequence in ready {
                    if let Some(waiters) = waiters.remove(&sequence) {
                        wake.extend(waiters);
                    }
                }
            }
            if blocked_by
                .get(&actor_id)
                .is_some_and(|waiters| waiters.is_empty())
            {
                blocked_by.remove(&actor_id);
            }
            queued.extend(wake);
            if working_cursor.get(&actor_id) < topic_clock.get(&actor_id) {
                queued.insert(actor_id);
            }
        }

        if processed == 0 {
            if !held_back && !cursor.dominates(&topic_clock) {
                return Err(NetError::Bootstrap(
                    "document sync causal replay made no progress".into(),
                ));
            }
            return Ok(DocumentEventBatch {
                cursor: working_cursor,
                events: Vec::new(),
                rejections,
                more: false,
            });
        }

        let more = !working_cursor.dominates(&topic_clock);
        Ok(DocumentEventBatch {
            cursor: working_cursor,
            events,
            rejections,
            more,
        })
    }
}
