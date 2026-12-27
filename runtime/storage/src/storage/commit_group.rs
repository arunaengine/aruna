//! Commits the transactions that wait together as one commit of the database. Each is checked and
//! completed on the state its predecessors leave, as if they had committed one after another.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use aruna_core::effects::{StorageEffect, StoragePriority};
use aruna_core::errors::StorageError;
use aruna_core::events::StorageEvent;
use aruna_core::handle::CommitPart;
use aruna_core::keyspaces::USAGE_PREIMAGE_KEYSPACE;
use aruna_core::telemetry::duration_ms;
use byteview::ByteView;
use commonstorage::{Error, ErrorKind, WriteTransaction};
use tracing::warn;
use ulid::Ulid;

use super::handle::{EffectHandle, StorageReceivers, cleanup_effect, effect_txn_id};
use super::hot_cache::Row;
use super::persistence::persist_mode;
use super::telemetry::storage_event_kind;
use super::transactions::{PendingChanges, commit_gate};
use super::worker::{FjallStorage, SlowQueueAggregator, Txn};

/// Bulk effects one turn takes when the first of them is a commit.
const BULK_GROUP: usize = 32;
/// Written bytes after which a commit takes no further transaction. One alone may be larger.
const GROUP_BYTES: usize = 8 << 20;
const COMMIT: &str = "commit_transaction";

/// A transaction on its way into a commit, with what this thread kept for it.
pub(super) struct Closing {
    txn_id: Ulid,
    txn: WriteTransaction,
    kept: Kept,
}

struct Kept {
    usage: PendingChanges,
    /// Changed source rows, whose old values a usage rebuild needs.
    rows: Vec<(&'static str, ByteView)>,
    cached: Vec<Row>,
    config: bool,
    /// What the commit publishes for the backend that attached the transaction.
    part: Option<Box<dyn CommitPart>>,
    /// Why a counter or an old value could not be written.
    failure: Option<StorageError>,
}

impl Closing {
    /// A transaction that changed nothing saw one state, so its reads need no check.
    fn changed(&self) -> bool {
        self.txn.write_bytes() > 0 || !self.kept.usage.is_empty() || self.kept.part.is_some()
    }
}

impl FjallStorage {
    /// Runs the commits among `pending` as one group and returns the other effects in their
    /// order. Effects that wait together have no order between callers, so only a commit behind
    /// an earlier effect of its own transaction stays where it is.
    pub(super) fn commit_waiting(
        &mut self,
        pending: Vec<EffectHandle>,
        slow_queue: &mut SlowQueueAggregator,
    ) -> Vec<EffectHandle> {
        let commits = pending.iter().filter(|item| self.opens_group(&item.0));
        let commits = commits.count();
        if commits < 2 {
            return pending;
        }
        let mut seen = HashSet::new();
        let (mut group, mut rest) = (Vec::with_capacity(commits), Vec::new());
        for item in pending {
            match effect_txn_id(&item.0) {
                Some(txn_id) if self.opens_group(&item.0) && !seen.contains(&txn_id) => {
                    group.push(item)
                }
                txn_id => {
                    seen.extend(txn_id);
                    rest.push(item);
                }
            }
        }
        self.commit_group(group, slow_queue);
        rest
    }

    /// Takes the bulk effects waiting behind a bulk commit, so background work joins commits too.
    pub(super) fn serve_bulk_commit(
        &mut self,
        receivers: &StorageReceivers,
        first: EffectHandle,
        slow_queue: &mut SlowQueueAggregator,
    ) {
        let mut pending = vec![first];
        while pending.len() < BULK_GROUP {
            match receivers.bulk.try_recv() {
                Ok(mut item) => {
                    self.admit(&mut item);
                    pending.push(item);
                }
                Err(_) => break,
            }
        }
        for item in self.commit_waiting(pending, slow_queue) {
            match self.pooled_txn(&item.0) {
                Some(txn) => self.forward_read((item, txn), StoragePriority::Bulk, slow_queue),
                None => self.process_single(item, slow_queue),
            }
        }
    }

    pub(super) fn opens_group(&self, effect: &StorageEffect) -> bool {
        // The end of a read transaction commits nothing.
        matches!(effect, StorageEffect::CommitTransaction { txn_id }
            if matches!(self.txns.get(txn_id), Some(Txn::Write(_))))
    }

    /// Commits the transactions of `group` together and answers each with its own outcome.
    fn commit_group(&mut self, group: Vec<EffectHandle>, slow_queue: &mut SlowQueueAggregator) {
        if group.len() < 2 {
            for item in group {
                self.process_single(item, slow_queue);
            }
            return;
        }
        let started = Instant::now();
        self.metrics.call_clock.begin(started);
        let mut events: Vec<Option<StorageEvent>> = Vec::with_capacity(group.len());
        let (mut members, mut places, mut bytes) = (Vec::new(), Vec::new(), 0);
        for (place, (effect, ..)) in group.iter().enumerate() {
            let closed = match effect {
                effect if self.fenced_mutation(effect) => Err(self.reject_fenced(effect)),
                StorageEffect::CommitTransaction { txn_id } => self.close_txn(*txn_id),
                _ => Err(StorageEvent::Error {
                    error: StorageError::InvalidEffect,
                }),
            };
            let closing = match closed {
                Ok(closing) => closing,
                Err(event) => {
                    events.push(Some(event));
                    continue;
                }
            };
            events.push(None);
            let size = closing.txn.write_bytes();
            if !members.is_empty() && bytes + size > GROUP_BYTES {
                self.settle_group(&mut members, &mut places, &mut events);
                bytes = 0;
            }
            bytes += size;
            members.push(closing);
            places.push(place);
        }
        self.settle_group(&mut members, &mut places, &mut events);
        let service_elapsed = started.elapsed();
        let mut observed = false;
        for (item, event) in group.into_iter().zip(events) {
            let (effect, mut response_tx, span, enqueued_at, in_flight) = item;
            let _guard = span.enter();
            let queue_wait = started.saturating_duration_since(enqueued_at);
            let event = event.unwrap_or(StorageEvent::Error {
                error: StorageError::CommitFailed,
            });
            self.observe_cleanup(cleanup_effect(&effect), &event);
            response_tx.observe(&event);
            let result = storage_event_kind(&event);
            span.record("queue_wait_ms", duration_ms(queue_wait));
            span.record("service_ms", duration_ms(service_elapsed));
            span.record("result", result);
            span.record("path", "group_commit");
            // One commit served the whole group, so a slow one is reported once.
            match std::mem::replace(&mut observed, true) {
                false => slow_queue.observe(COMMIT, None, queue_wait, service_elapsed, result),
                true => slow_queue.observe_member(COMMIT, None, queue_wait, service_elapsed),
            }
            drop(in_flight);
            Self::deliver_response(response_tx, event, COMMIT, result);
        }
        self.retry_cleanup();
    }

    fn settle_group(
        &mut self,
        members: &mut Vec<Closing>,
        places: &mut Vec<usize>,
        events: &mut [Option<StorageEvent>],
    ) {
        let answers = self.commit_closing(std::mem::take(members));
        for (place, answer) in std::mem::take(places).into_iter().zip(answers) {
            events[place] = Some(answer);
        }
    }

    /// Takes an open transaction out for its commit. Answers instead when its cleanup state, an
    /// earlier failure or a read that still runs in it decides the outcome, or when it only read.
    pub(super) fn close_txn(&mut self, txn_id: Ulid) -> Result<Closing, StorageEvent> {
        let open = self.txns.contains_key(&txn_id) || self.failed_txns.contains_key(&txn_id);
        if let Some(event) = commit_gate(&self.transaction_cleanup, txn_id, open) {
            // What a withdrawn commit left open ends here.
            self.forget_txn(txn_id);
            return Err(event);
        }
        let refuse = |error| Err(StorageEvent::Error { error });
        if let Some(error) = self.failed_txns.get(&txn_id).cloned() {
            self.forget_txn(txn_id);
            // Unlike an unknown commit, a confirmed rollback lets the caller undo work.
            return refuse(match error {
                StorageError::TransactionConflict => error,
                error => StorageError::RolledBack(Box::new(error)),
            });
        }
        let kept = Kept {
            usage: self.txn_usage.remove(&txn_id).unwrap_or_default(),
            rows: self.txn_rows.remove(&txn_id).unwrap_or_default(),
            cached: self.cache.take(txn_id),
            config: self.config_txns.remove(&txn_id),
            part: self.txn_parts.remove(&txn_id),
            failure: None,
        };
        self.usage_views.remove(&txn_id);
        match self.txns.remove(&txn_id) {
            Some(Txn::Read(_)) => Err(StorageEvent::TransactionCommitted {
                txn_id,
                sequence: self.commits,
            }),
            Some(Txn::Write(txn)) => match Arc::try_unwrap(txn) {
                Ok(txn) => Ok(Closing { txn_id, txn, kept }),
                // A commit never waits for a read still running in the transaction.
                Err(_) => {
                    self.take_txn_deletes(txn_id, false);
                    refuse(StorageError::TransactionConflict)
                }
            },
            None => refuse(StorageError::TransactionNotFound),
        }
    }

    /// Commits `members` as one commit and answers them in their order. Nobody reads any of it
    /// before it is as durable as the persist policy asks.
    pub(super) fn commit_closing(&mut self, members: Vec<Closing>) -> Vec<StorageEvent> {
        let (mut txns, mut places) = (Vec::new(), Vec::new());
        let (mut ids, mut kept) = (Vec::new(), Vec::new());
        for member in members {
            if member.changed() {
                txns.push(member.txn);
                places.push(kept.len());
            }
            ids.push(member.txn_id);
            kept.push(member.kept);
        }
        let cached: Vec<Row> = (kept.iter_mut())
            .flat_map(|kept| std::mem::take(&mut kept.cached))
            .collect();
        self.cache.begin(&cached);
        // A new keyspace is a commit of its own, which may not run within another one.
        let preimages = match self.usage_shadow.is_empty() {
            true => Ok(()),
            false => (self.store.resolve_keyspace(USAGE_PREIMAGE_KEYSPACE)).map(drop),
        };
        let durability = persist_mode(self.persist_policy);
        let outcomes = (self.store.db).commit_joined(txns, durability, |place, state, txn| {
            let kept = &mut kept[places[place]];
            let rows = kept.rows.iter().map(|(space, key)| (*space, key));
            let usage = std::mem::take(&mut kept.usage);
            let ready = match kept.rows.is_empty() {
                true => Ok(()),
                false => preimages.clone(),
            };
            let written = (ready.and_then(|()| self.keep_values(state, txn, rows)))
                .and_then(|()| self.stage_usage(state, usage, txn));
            written.map_err(|error| {
                let refusal = Error::new(ErrorKind::Invalid, error.to_string());
                kept.failure = Some(error);
                refusal
            })
        });
        self.cache.finish(&cached);
        let mut outcomes: BTreeMap<_, _> = places.into_iter().zip(outcomes).collect();
        let settled = ids.into_iter().zip(kept).enumerate();
        settled
            .map(|(place, (txn_id, kept))| {
                let outcome = outcomes.remove(&place).unwrap_or(Ok(()));
                self.settle_commit(txn_id, kept, outcome)
            })
            .collect()
    }

    fn settle_commit(
        &mut self,
        txn_id: Ulid,
        mut kept: Kept,
        outcome: Result<(), Error>,
    ) -> StorageEvent {
        match (kept.part.take(), &outcome) {
            (Some(part), Ok(())) => part.publish(),
            (Some(part), Err(error)) => part.refuse(error),
            (None, _) => {}
        }
        self.take_txn_deletes(txn_id, outcome.is_ok());
        // An unknown outcome may still have committed.
        if kept.config && !outcome.as_ref().is_err_and(Error::is_unapplied) {
            self.note_config_change();
        }
        let Err(error) = outcome else {
            self.metrics.note_stored();
            self.commits += 1;
            return StorageEvent::TransactionCommitted {
                txn_id,
                sequence: self.commits,
            };
        };
        let error = match kept.failure {
            Some(failure) => StorageError::RolledBack(Box::new(failure)),
            None if error.is_conflict() => StorageError::TransactionConflict,
            None => {
                self.metrics.refuse_writes(&self.store.db, &error);
                match error.is_unapplied() {
                    true => {
                        let error = StorageError::WriteError(error.to_string());
                        StorageError::RolledBack(Box::new(error))
                    }
                    false => {
                        warn!(
                            event = "storage.transaction.commit_failed",
                            txn_id = %txn_id,
                            error = %error,
                            "Storage transaction commit failed with an unknown outcome"
                        );
                        StorageError::CommitFailed
                    }
                }
            }
        };
        StorageEvent::Error { error }
    }
}
