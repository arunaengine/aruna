//! Runs whole reconcile passes over rows held in memory; the topics are lists of arrived events.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, VecDeque};

use irokle::{ActorClock, ActorId, OpId};

use super::cursor::AppliedCursor;
use super::fixtures::realm;
use super::plan_tests::Stored;
use super::reconcile::ReconcileTopicsOperation;
use super::{ApplyError, topic_cursor_key};
use crate::calls::{IoCall, IoResult};
use crate::document::{
    BatchEvent, DocumentEffect, DocumentNetEvent, DocumentReconcileResult, OverflowPage,
    ReconcileBatch,
};
use crate::effects::{Effect, IterStart, NetEffect, StorageEffect};
use crate::events::{Event, NetEvent, StorageEvent};
use crate::operation::SubOperation;
use crate::types::{Key, TxnId, Value};

/// The rows of a node and the events each of its topics holds, in the order they came.
#[derive(Clone, Debug, Default)]
pub(super) struct PassNode {
    pub(super) rows: Stored,
    pub(super) topics: BTreeMap<irokle::TopicId, Vec<BatchEvent>>,
}

/// The arrival order of a topic is one long line of this actor.
fn line() -> ActorId {
    ActorId::from_bytes([9; 32])
}

impl PassNode {
    /// One pass over every topic, as the node runs it.
    pub(super) fn pass(&mut self) -> DocumentReconcileResult {
        let topics = self.topics.keys().copied().collect();
        let pass = ReconcileTopicsOperation::new(realm(), topics);
        let IoCall::Child(child) = IoCall::child(pass) else {
            panic!("a child call");
        };
        let event = self.run(child);
        let Event::Child(outcome) = event else {
            panic!("a pass answers its outcome: {event:?}");
        };
        let result = IoResult::Child(outcome).child::<DocumentReconcileResult, ApplyError>();
        result.unwrap().unwrap()
    }

    fn run(&mut self, mut child: Box<dyn SubOperation>) -> Event {
        child.stamp(5_000);
        child.seed(7);
        let mut effects: VecDeque<Effect> = child.start().into_iter().collect();
        while !child.is_complete() {
            let effect = effects
                .pop_front()
                .expect("an open child waits for something");
            let event = self.answer(effect);
            effects.extend(child.step(event));
        }
        child.finalize()
    }

    fn answer(&mut self, effect: Effect) -> Event {
        match effect {
            Effect::SubOperation(child) => self.run(child),
            Effect::Storage(effect) => Event::Storage(self.store(effect)),
            Effect::Net(NetEffect::DocumentSync(DocumentEffect::ReconcileBatch {
                topic,
                stored_cursor,
            })) => {
                let batch = self.batch(topic, stored_cursor.as_deref());
                let batch = DocumentNetEvent::ReconcileBatch(Some(Box::new(batch)));
                Event::Net(NetEvent::DocumentSync(batch))
            }
            Effect::Net(NetEffect::DocumentSync(DocumentEffect::OverflowPage { .. })) => {
                let page = DocumentNetEvent::OverflowPage(Box::new(OverflowPage::TopicGone));
                Event::Net(NetEvent::DocumentSync(page))
            }
            other => panic!("a pass asked for other I/O: {other:?}"),
        }
    }

    fn batch(&self, topic: irokle::TopicId, stored: Option<&[u8]>) -> ReconcileBatch {
        let lineage = OpId::hash(b"line");
        let cursor = AppliedCursor::decode(stored, lineage).unwrap_or_default();
        let events = &self.topics[&topic];
        let start = cursor.clock.get(&line());
        let mut clock = ActorClock::default();
        clock.observe(line(), events.len() as u64);
        let next = AppliedCursor {
            lineage,
            clock,
            marks: BTreeMap::new(),
        };
        let encode = |cursor| Value::from(postcard::to_allocvec(cursor).unwrap());
        ReconcileBatch {
            start_value: encode(&cursor),
            cursor_key: topic_cursor_key(topic),
            cursor_value: encode(&next),
            rejections: Vec::new(),
            events: events[start as usize..].to_vec(),
            more: false,
        }
    }

    /// Rows change at once: no pass here loses a transaction or ends in the middle of one.
    fn store(&mut self, effect: StorageEffect) -> StorageEvent {
        let txn_id = TxnId::from_parts(1, 1);
        match effect {
            StorageEffect::StartTransaction { .. } => StorageEvent::TransactionStarted { txn_id },
            StorageEffect::CommitTransaction { txn_id } => {
                let sequence = 1;
                StorageEvent::TransactionCommitted { txn_id, sequence }
            }
            StorageEffect::Read { key_space, key, .. } => {
                let value = self.rows.get(&(key_space, key.clone())).cloned();
                StorageEvent::ReadResult { key, value }
            }
            StorageEffect::BatchRead { reads, .. } => {
                let read = |(space, key): (_, Key)| {
                    let value = self.rows.get(&(space, key.clone())).cloned();
                    (key, value)
                };
                let values = reads.into_iter().map(read).collect();
                StorageEvent::BatchReadResult { values }
            }
            StorageEffect::Write {
                key_space,
                key,
                value,
                ..
            } => {
                self.rows.insert((key_space, key.clone()), value);
                StorageEvent::WriteResult { key }
            }
            StorageEffect::BatchWrite { writes, .. } => {
                let mut entries = Vec::new();
                for (space, key, value) in writes {
                    self.rows.insert((space, key.clone()), value);
                    entries.push((space, key));
                }
                StorageEvent::BatchWriteResult { entries }
            }
            StorageEffect::Delete { key_space, key, .. } => {
                self.rows.remove(&(key_space, key.clone()));
                StorageEvent::DeleteResult { key }
            }
            StorageEffect::BatchDelete { deletes, .. } => {
                for row in &deletes {
                    self.rows.remove(row);
                }
                StorageEvent::BatchDeleteResult { entries: deletes }
            }
            StorageEffect::SyncAll => StorageEvent::SyncAllFinished,
            StorageEffect::Iter {
                key_space,
                prefix,
                start,
                limit,
                ..
            } => {
                let after = |key: &Key| match &start {
                    Some(IterStart::After(start)) => key > start,
                    Some(IterStart::At(start)) => key >= start,
                    None => true,
                    Some(other) => panic!("a pass scans forward, not from {other:?}"),
                };
                let below = |key: &Key| prefix.as_ref().is_none_or(|at| key.starts_with(at));
                let values = (self.rows.iter())
                    .filter(|((space, key), _)| *space == key_space && after(key) && below(key))
                    .map(|((_, key), value)| (key.clone(), value.clone()));
                StorageEvent::IterResult {
                    values: values.take(limit).collect(),
                    next_start_after: None,
                }
            }
            other => panic!("a pass asked for other storage I/O: {other:?}"),
        }
    }
}
