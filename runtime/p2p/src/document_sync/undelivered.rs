//! Tells how many peers have not confirmed the events of this node and since when the oldest waits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

use ::irokle::{Storage as _, TopicId, TopicPayload};
use aruna_core::document::DocumentBatch;

use super::DocumentSyncService;
use crate::error::{NetError, Result};

/// The events of this node that peers have not confirmed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeliveryLag {
    /// Pairs of a peer and a topic with such events, never single events.
    pub owed: usize,
    /// When the oldest of them was made, in Unix milliseconds.
    pub oldest_ms: Option<u64>,
}

/// The topics to ask for confirmations, so that a sample reads no topic without news.
#[derive(Debug, Default)]
pub(super) struct DeliveryWatch {
    /// Topics that got an event of this node since the last sample.
    published: Mutex<BTreeSet<TopicId>>,
    waiting: Mutex<WaitingTopics>,
}

/// The topics the last sample found unconfirmed; none before the first sample.
type WaitingTopics = Option<BTreeMap<TopicId, FirstWaiting>>;

/// The first event of this node in a topic that a peer has not confirmed.
#[derive(Clone, Copy, Debug)]
struct FirstWaiting {
    number: u64,
    /// When it was made; until the next sample reads that, when it was first found.
    since_ms: u64,
    known: bool,
}

impl DeliveryWatch {
    /// Notes topics after an event was appended to them.
    pub(super) fn note(&self, topics: &BTreeSet<TopicId>) {
        self.published().extend(topics);
    }

    fn published(&self) -> MutexGuard<'_, BTreeSet<TopicId>> {
        self.published
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl DocumentSyncService {
    /// Asks the topics that waited at the last sample or got an event since; the first sample asks
    /// all. Only an event that still waits at a second sample is read for its time.
    pub(crate) fn delivery_lag(&self, now_ms: u64) -> Result<DeliveryLag> {
        let busy = |_| NetError::Bootstrap("the last delivery sample still runs".into());
        let mut waiting = self.delivery.waiting.try_lock().map_err(busy)?;
        let topics = std::mem::take(&mut *self.delivery.published());
        let sampled = self.sample_topics(&topics, waiting.as_ref(), now_ms);
        if sampled.is_err() {
            self.delivery.note(&topics);
        }
        let (lag, found) = sampled?;
        *waiting = Some(found);
        Ok(lag)
    }

    fn sample_topics(
        &self,
        published: &BTreeSet<TopicId>,
        last: Option<&BTreeMap<TopicId, FirstWaiting>>,
        now_ms: u64,
    ) -> Result<(DeliveryLag, BTreeMap<TopicId, FirstWaiting>)> {
        let topics: BTreeSet<TopicId> = match last {
            Some(last) => last.keys().chain(published).copied().collect(),
            None => {
                let all = self.node.storage().list_topics().map_err(failed)?;
                all.into_iter().map(|topic| topic.topic_id).collect()
            }
        };
        let (mut lag, mut found) = (DeliveryLag::default(), BTreeMap::new());
        for topic_id in topics {
            let Some((owed, number)) = self.first_unconfirmed(topic_id)? else {
                continue;
            };
            let known = last.and_then(|last| last.get(&topic_id));
            let first = match known.filter(|first| first.number == number) {
                Some(first) if first.known => *first,
                Some(first) => FirstWaiting {
                    since_ms: self.made_at(topic_id, number)?.unwrap_or(first.since_ms),
                    known: true,
                    ..*first
                },
                None => FirstWaiting {
                    number,
                    since_ms: now_ms,
                    known: false,
                },
            };
            lag.owed += owed;
            let oldest = lag.oldest_ms.unwrap_or(first.since_ms);
            lag.oldest_ms = Some(oldest.min(first.since_ms));
            found.insert(topic_id, first);
        }
        Ok((lag, found))
    }

    /// How many peers lack events of this node in a topic, and the number of the first such event.
    /// Of more peers than one node syncs a topic with, the rest gets the events from those peers.
    fn first_unconfirmed(&self, topic_id: TopicId) -> Result<Option<(usize, u64)>> {
        let storage = self.node.storage();
        let own = ::irokle::actor_id_for(topic_id, self.node.peer_id());
        let made = storage.actor_clock(&topic_id).map_err(failed)?.get(&own);
        let state = storage.topic_state(&topic_id).map_err(failed)?;
        let Some(state) =
            state.filter(|state| made > 0 && state.members.contains(&self.node.peer_id()))
        else {
            return Ok(None);
        };
        let mut confirmed: BTreeMap<_, u64> = (state.members.iter())
            .filter(|peer| **peer != self.node.peer_id())
            .map(|peer| (*peer, 0))
            .collect();
        for ack in storage.peer_acks(&topic_id).map_err(failed)? {
            if let Some(number) = confirmed.get_mut(&ack.peer_id)
                && ack.genesis == Some(state.genesis)
            {
                *number = ack.clock.get(&own);
            }
        }
        let mut confirmed: Vec<u64> = confirmed.into_values().collect();
        confirmed.sort_unstable_by(|left, right| right.cmp(left));
        confirmed.truncate(state.replication_policy.max_sync_peers);
        let owed = confirmed.iter().filter(|number| **number < made).count();
        let last = confirmed.last().filter(|number| **number < made);
        Ok(last.map(|number| (owed, number + 1)))
    }

    /// When the first document of this node's event of that number was made; none for an event
    /// without documents.
    fn made_at(&self, topic_id: TopicId, number: u64) -> Result<Option<u64>> {
        let own = ::irokle::actor_id_for(topic_id, self.node.peer_id());
        let storage = self.node.storage();
        let op_id = storage.actor_index(&topic_id, &own, number);
        let Some(op_id) = op_id.map_err(failed)? else {
            return Ok(None);
        };
        let op = storage.get_op(&op_id).map_err(failed)?;
        let Some(TopicPayload::Event(envelope)) = op.map(|op| op.signed.body.payload) else {
            return Ok(None);
        };
        let Ok(batch) = DocumentBatch::read(&envelope) else {
            return Ok(None);
        };
        let times = batch
            .events()
            .map(|(_, event)| event.event_id().timestamp_ms());
        Ok(times.min())
    }
}

fn failed(error: ::irokle::Error) -> NetError {
    NetError::Bootstrap(error.to_string())
}
