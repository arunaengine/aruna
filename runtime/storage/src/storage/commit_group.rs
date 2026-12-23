//! Commits transactions that wait together and syncs the disk once for all of them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashSet;
use std::time::Instant;

use aruna_core::effects::{StorageEffect, StoragePriority};
use aruna_core::errors::StorageError;
use aruna_core::events::StorageEvent;
use aruna_core::telemetry::duration_ms;

use super::handle::{EffectHandle, StorageReceivers, cleanup_effect, effect_txn_id};
use super::hot_cache::Row;
use super::persistence::FjallPersistPolicy;
use super::telemetry::storage_event_kind;
use super::worker::{FjallStorage, SlowQueueAggregator, Txn};

/// Bulk effects one turn takes when the first of them is a commit that waits for the disk.
const BULK_GROUP: usize = 32;
const COMMIT: &str = "commit_transaction";

/// What the commits of a running group changed. Nobody hears of a commit, and the hot cache
/// serves none of its rows, before the group is on disk.
#[derive(Debug, Default)]
pub(super) struct Unsynced {
    pub(super) rows: Vec<Vec<Row>>,
    pub(super) config: bool,
}

impl FjallStorage {
    /// Whether every commit waits for a slow disk sync, so commits gain from sharing one.
    pub(super) fn syncs_commits(&self) -> bool {
        self.persist_policy == FjallPersistPolicy::SyncAll && !self.store.db.strengths().cheap_syncs
    }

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

    /// Takes the bulk effects waiting behind a bulk commit, so background work shares syncs too.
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
        // The end of a read transaction needs no sync.
        self.syncs_commits()
            && matches!(effect, StorageEffect::CommitTransaction { txn_id }
                if matches!(self.txns.get(txn_id), Some(Txn::Write(_))))
    }

    /// Commits each transaction in turn without a sync, syncs the journal once and then answers.
    /// A failed sync leaves the outcome of every commit in the group unknown.
    fn commit_group(&mut self, group: Vec<EffectHandle>, slow_queue: &mut SlowQueueAggregator) {
        if group.len() < 2 {
            for item in group {
                self.process_single(item, slow_queue);
            }
            return;
        }
        let started = Instant::now();
        self.unsynced = Some(Unsynced::default());
        let mut answers = Vec::with_capacity(group.len());
        for (effect, response_tx, span, enqueued_at, in_flight) in group {
            let queue_wait = started.saturating_duration_since(enqueued_at);
            let cleanup = cleanup_effect(&effect);
            let event = span.in_scope(|| match self.fenced_mutation(&effect) {
                true => self.reject_fenced(&effect),
                false => self.process_effect(effect),
            });
            answers.push((event, cleanup, queue_wait, response_tx, span, in_flight));
        }
        let synced = self.persist_journal();
        let unsynced = self.unsynced.take().unwrap_or_default();
        for rows in &unsynced.rows {
            self.cache.finish(rows);
        }
        if unsynced.config {
            self.note_config_change();
        }
        let service_elapsed = started.elapsed();
        let mut observed = false;
        for (event, cleanup, queue_wait, mut response_tx, span, in_flight) in answers {
            let _guard = span.enter();
            let event = match (&synced, event) {
                (Err(_), StorageEvent::TransactionCommitted { .. }) => StorageEvent::Error {
                    error: StorageError::CommitFailed,
                },
                (_, event) => event,
            };
            self.observe_cleanup(cleanup, &event);
            response_tx.observe(&event);
            let result = storage_event_kind(&event);
            span.record("queue_wait_ms", duration_ms(queue_wait));
            span.record("service_ms", duration_ms(service_elapsed));
            span.record("result", result);
            span.record("path", "group_commit");
            // One sync served the whole group, so a slow one is reported once.
            match std::mem::replace(&mut observed, true) {
                false => slow_queue.observe(COMMIT, None, queue_wait, service_elapsed, result),
                true => slow_queue.observe_member(COMMIT, None, queue_wait, service_elapsed),
            }
            drop(in_flight);
            Self::deliver_response(response_tx, event, COMMIT, result);
        }
        self.retry_cleanup();
    }
}
