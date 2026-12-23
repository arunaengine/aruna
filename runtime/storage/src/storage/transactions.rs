//! Starts, commits and aborts worker transactions and counts deletes for compaction.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use aruna_core::effects::StorageEffect;
use aruna_core::errors::StorageError;
use aruna_core::events::StorageEvent;
use aruna_core::structs::storage::distribution::accounting::{CounterOverflow, RangeCounters};
use aruna_core::structs::storage::usage::{
    BucketCounters, BucketDelta, CounterShortfall, USAGE_SHADOW_PREFIX, UsageCounters, UsageDelta,
};
use byteview::ByteView;
use commonstorage::{Durability, Error, Readable, WriteTransaction};
use tracing::warn;
use ulid::Ulid;

use crate::compaction::{DELETE_THRESHOLD, compactable, sweep_due};

use super::rebuild::{shadow_copies, shadow_row};

use super::handle::{CleanupEntry, CleanupKind, MAX_TRANSACTION_CLEANUP};
use super::persistence::persist_mode;
use super::worker::{FjallStorage, Txn};

/// A transaction's pending counter changes, keyed by key space and key in sorted order.
pub(super) type PendingChanges = BTreeMap<(&'static str, ByteView), CounterChange>;

/// A transaction's pending change of one counter row.
#[derive(Clone, Copy, Debug)]
pub(super) enum CounterChange {
    Usage(UsageDelta),
    Bucket(BucketDelta),
    Range(RangeCounters),
}

impl CounterChange {
    /// Folds two changes of one row; rows of one key always hold the same kind.
    pub(super) fn merge(self, other: Self) -> Result<Self, StorageError> {
        let overflow = |error: CounterOverflow| StorageError::WriteError(error.to_string());
        Ok(match (self, other) {
            (Self::Usage(left), Self::Usage(right)) => Self::Usage(left.merge(right)),
            (Self::Bucket(left), Self::Bucket(right)) => Self::Bucket(left.merge(right)),
            (Self::Range(left), Self::Range(right)) => {
                Self::Range(left.merge(right).map_err(overflow)?)
            }
            (_, other) => other,
        })
    }
}

impl FjallStorage {
    #[tracing::instrument(
        name = "storage.add_usage",
        level = "debug",
        skip(self, deltas, buckets),
        fields(key_space = %key_space, delta_count = deltas.len(), txn_id = %txn_id)
    )]
    pub(super) fn add_usage(
        &mut self,
        key_space: &'static str,
        deltas: Vec<(ByteView, UsageDelta)>,
        buckets: Vec<(ByteView, BucketDelta)>,
        txn_id: Ulid,
    ) -> StorageEvent {
        self.pend_changes(key_space, usage_changes(deltas, buckets), txn_id)
    }

    #[tracing::instrument(
        name = "storage.add_counters",
        level = "debug",
        skip(self, deltas),
        fields(key_space = %key_space, delta_count = deltas.len(), txn_id = %txn_id)
    )]
    pub(super) fn add_counters(
        &mut self,
        key_space: &'static str,
        deltas: Vec<(ByteView, RangeCounters)>,
        txn_id: Ulid,
    ) -> StorageEvent {
        self.pend_changes(key_space, range_changes(deltas), txn_id)
    }

    /// Queues counter changes of an open write transaction for its commit.
    fn pend_changes(
        &mut self,
        key_space: &'static str,
        changes: Vec<(ByteView, CounterChange)>,
        txn_id: Ulid,
    ) -> StorageEvent {
        if let Err(error) = self.store.resolve_keyspace(key_space) {
            return StorageEvent::Error { error };
        }
        if !matches!(self.txns.get(&txn_id), Some(Txn::Write(_))) {
            return StorageEvent::Error {
                error: StorageError::TransactionNotFound,
            };
        }
        pend_into(
            self.txn_usage.entry(txn_id).or_default(),
            key_space,
            changes,
        )
    }

    /// Writes the transaction's usage deltas on top of the latest committed counters. Only
    /// this worker commits, so no other commit can land between this read and the commit.
    fn stage_usage(
        &mut self,
        txn_id: Ulid,
        txn: &mut WriteTransaction,
    ) -> Result<(), StorageError> {
        let Some(mut pending) = self.txn_usage.remove(&txn_id) else {
            return Ok(());
        };
        shadow_copies(&self.usage_shadow, &mut pending)?;
        let snapshot = self.store.db.snapshot();
        for ((key_space, key), change) in pending {
            let keyspace = self.store.resolve_keyspace(key_space)?;
            let stored = snapshot
                .get(&keyspace, &key)
                .map_err(|error| StorageError::ReadError(error.to_string()))?;
            let value = counter_row(&key, stored.as_deref(), change)?;
            txn.insert(keyspace, key, value);
        }
        Ok(())
    }

    #[tracing::instrument(
        name = "storage.start_transaction",
        level = "debug",
        skip(self),
        fields(read)
    )]
    pub(super) fn start_transaction(&mut self, read: bool) -> StorageEvent {
        let txn_id = match reserve_txn(&self.transaction_cleanup) {
            Ok(txn_id) => txn_id,
            Err(error) => return StorageEvent::Error { error },
        };

        match self.open_transaction(txn_id, read) {
            Ok(()) => StorageEvent::TransactionStarted { txn_id },
            Err(error) => {
                self.transaction_cleanup.lock().remove(&txn_id);
                StorageEvent::Error { error }
            }
        }
    }

    /// Opens the transaction under an id that has its cleanup slot.
    pub(super) fn open_transaction(
        &mut self,
        txn_id: Ulid,
        read: bool,
    ) -> Result<(), StorageError> {
        let txn = if read {
            Txn::Read(self.store.db.snapshot())
        } else {
            let txn = self.store.db.transaction().map_err(|error| {
                self.metrics.refuse_writes(&self.store.db, &error);
                StorageError::TransactionConflict
            })?;
            Txn::Write(Arc::new(txn.durability(persist_mode(self.persist_policy))))
        };
        self.txns.insert(txn_id, txn);
        Ok(())
    }

    #[tracing::instrument(name = "storage.abort_transaction", level = "debug", skip(self), fields(txn_id = %txn_id))]
    pub(super) fn abort_transaction(&mut self, txn_id: Ulid) -> StorageEvent {
        if abort_blocked(&self.transaction_cleanup, txn_id) {
            return StorageEvent::Error {
                error: StorageError::TransactionConflict,
            };
        }
        let failed = self.failed_txns.contains_key(&txn_id);
        // A read still running in the transaction drops the last handle, which rolls it back.
        match self.forget_txn(txn_id) {
            Some(Txn::Write(_) | Txn::Read(_)) => StorageEvent::TransactionAborted { txn_id },
            // It never opened, which only its failure tells.
            None if failed => StorageEvent::TransactionAborted { txn_id },
            None => StorageEvent::Error {
                error: StorageError::TransactionNotFound,
            },
        }
    }

    #[tracing::instrument(name = "storage.commit_transaction", level = "debug", skip(self), fields(txn_id = %txn_id))]
    pub(super) fn commit_transaction(&mut self, txn_id: Ulid) -> StorageEvent {
        let open = self.txns.contains_key(&txn_id) || self.failed_txns.contains_key(&txn_id);
        if let Some(event) = commit_gate(&self.transaction_cleanup, txn_id, open) {
            return event;
        }
        if let Some(error) = self.failed_txns.get(&txn_id).cloned() {
            self.forget_txn(txn_id);
            // Unlike an unknown commit, a confirmed rollback lets the caller undo work.
            let error = match error {
                StorageError::TransactionConflict => error,
                error => StorageError::RolledBack(Box::new(error)),
            };
            return StorageEvent::Error { error };
        }

        let config_txn = self.config_txns.remove(&txn_id);
        let cached = self.cache.take(txn_id);
        self.usage_views.remove(&txn_id);
        let rows = self.txn_rows.remove(&txn_id).unwrap_or_default();
        match self.txns.remove(&txn_id) {
            Some(Txn::Read(_)) => StorageEvent::TransactionCommitted {
                txn_id,
                sequence: self.commits,
            },
            Some(Txn::Write(txn)) => {
                // A commit never waits for a read still running in the transaction.
                let Ok(mut txn) = Arc::try_unwrap(txn) else {
                    self.take_txn_deletes(txn_id, false);
                    self.txn_usage.remove(&txn_id);
                    return StorageEvent::Error {
                        error: StorageError::TransactionConflict,
                    };
                };
                let rows = rows.iter().map(|(space, key)| (*space, key));
                let staged = self.keep_preimages(&mut txn, rows);
                if let Err(error) = staged.and_then(|()| self.stage_usage(txn_id, &mut txn)) {
                    self.take_txn_deletes(txn_id, false);
                    txn.rollback();
                    // Unlike an unknown commit, a confirmed rollback lets the caller undo work.
                    let error = StorageError::RolledBack(Box::new(error));
                    return StorageEvent::Error { error };
                }
                if self.unsynced.is_some() {
                    txn = txn.durability(Durability::Buffer);
                }
                self.cache.begin(&cached);
                let committed = txn.commit();
                match &mut self.unsynced {
                    Some(unsynced) => unsynced.rows.push(cached),
                    None => self.cache.finish(&cached),
                }
                self.take_txn_deletes(txn_id, committed.is_ok());
                // An unknown outcome may still have committed.
                if config_txn && !committed.as_ref().is_err_and(Error::is_unapplied) {
                    match &mut self.unsynced {
                        Some(unsynced) => unsynced.config = true,
                        None => self.note_config_change(),
                    }
                }
                match committed {
                    Ok(()) => {
                        self.commits += 1;
                        StorageEvent::TransactionCommitted {
                            txn_id,
                            sequence: self.commits,
                        }
                    }
                    Err(error) if error.is_conflict() => StorageEvent::Error {
                        error: StorageError::TransactionConflict,
                    },
                    Err(error) if error.is_unapplied() => {
                        self.metrics.refuse_writes(&self.store.db, &error);
                        let error = StorageError::WriteError(error.to_string());
                        let error = StorageError::RolledBack(Box::new(error));
                        StorageEvent::Error { error }
                    }
                    Err(error) => {
                        self.metrics.refuse_writes(&self.store.db, &error);
                        warn!(
                            event = "storage.transaction.commit_failed",
                            txn_id = %txn_id,
                            error = %error,
                            "Storage transaction commit failed with an unknown outcome"
                        );
                        StorageEvent::Error {
                            error: StorageError::CommitFailed,
                        }
                    }
                }
            }
            None => StorageEvent::Error {
                error: StorageError::TransactionNotFound,
            },
        }
    }

    /// Drops everything kept for a transaction that ends without a commit, and gives it back.
    pub(super) fn forget_txn(&mut self, txn_id: Ulid) -> Option<Txn> {
        self.take_txn_deletes(txn_id, false);
        self.txn_usage.remove(&txn_id);
        self.failed_txns.remove(&txn_id);
        self.txn_rows.remove(&txn_id);
        self.usage_views.remove(&txn_id);
        self.config_txns.remove(&txn_id);
        self.cache.take(txn_id);
        self.txns.remove(&txn_id)
    }

    /// Asks for a sweep once write log files pile up.
    pub(super) fn check_journals(&mut self) {
        let (due, swept) = sweep_due(self.store.db.journal_files(), self.swept);
        self.swept = swept;
        if due {
            self.compactor.sweep(self.store.db.clone());
        }
    }

    pub(super) fn note_deletes(&mut self, key_space: &'static str, count: u64) {
        if count == 0 {
            return;
        }
        self.compactor.note_deleted(key_space);
        let total = self.deletes.entry(key_space).or_default();
        *total += count;
        if *total < DELETE_THRESHOLD {
            return;
        }
        let deletes = std::mem::take(total);
        match self.store.resolve_keyspace(key_space) {
            Ok(keyspace) => {
                let disk_space = keyspace.disk_bytes();
                if !compactable(disk_space) {
                    tracing::debug!(
                        event = "storage.keyspace.compact_skipped",
                        key_space,
                        disk_space,
                        deletes,
                        "Keyspace is too large for delete-triggered compaction"
                    );
                    return;
                }
                self.compactor.submit(key_space, deletes, keyspace);
            }
            Err(error) => warn!(
                event = "storage.keyspace.compact_failed",
                key_space,
                error = %error,
                "Keyspace compaction could not resolve the keyspace"
            ),
        }
    }

    pub(super) fn note_effect_deletes(&mut self, effect: &StorageEffect) {
        match effect {
            StorageEffect::Delete { key_space, .. } => self.note_deletes(key_space, 1),
            StorageEffect::BatchDelete { deletes, .. } => {
                for (key_space, _) in deletes {
                    self.note_deletes(key_space, 1);
                }
            }
            _ => {}
        }
    }

    pub(super) fn hold_txn_delete(&mut self, txn_id: Ulid, key_space: &'static str) {
        *self
            .txn_deletes
            .entry(txn_id)
            .or_default()
            .entry(key_space)
            .or_default() += 1;
    }

    pub(super) fn take_txn_deletes(&mut self, txn_id: Ulid, committed: bool) {
        let Some(deletes) = self.txn_deletes.remove(&txn_id) else {
            return;
        };
        if committed {
            for (key_space, count) in deletes {
                self.note_deletes(key_space, count);
            }
        }
    }
}

/// Converts usage and bucket deltas into pending counter changes.
pub(super) fn usage_changes(
    deltas: Vec<(ByteView, UsageDelta)>,
    buckets: Vec<(ByteView, BucketDelta)>,
) -> Vec<(ByteView, CounterChange)> {
    let usage = deltas
        .into_iter()
        .map(|(key, delta)| (key, CounterChange::Usage(delta)));
    let rows = buckets
        .into_iter()
        .map(|(key, delta)| (key, CounterChange::Bucket(delta)));
    usage.chain(rows).collect()
}

/// Converts range counter deltas into pending counter changes.
pub(super) fn range_changes(
    deltas: Vec<(ByteView, RangeCounters)>,
) -> Vec<(ByteView, CounterChange)> {
    deltas
        .into_iter()
        .map(|(key, delta)| (key, CounterChange::Range(delta)))
        .collect()
}

/// Folds counter changes into a transaction's pending changes; answers the rows changed.
pub(super) fn pend_into(
    pending: &mut PendingChanges,
    key_space: &'static str,
    changes: Vec<(ByteView, CounterChange)>,
) -> StorageEvent {
    let mut entries = Vec::with_capacity(changes.len());
    for (key, change) in changes {
        entries.push((key_space, key.clone()));
        match pending.entry((key_space, key)) {
            Entry::Occupied(mut existing) => match existing.get().merge(change) {
                Ok(merged) => *existing.get_mut() = merged,
                Err(error) => return StorageEvent::Error { error },
            },
            Entry::Vacant(slot) => {
                slot.insert(change);
            }
        }
    }
    StorageEvent::BatchWriteResult { entries }
}

/// The new value of counter row `key` after `change`, on top of its `stored` value.
pub(super) fn counter_row(
    key: &ByteView,
    stored: Option<&[u8]>,
    change: CounterChange,
) -> Result<Vec<u8>, StorageError> {
    let failed = |error: &dyn std::fmt::Display| StorageError::WriteError(error.to_string());
    let (value, shortfalls) = match change {
        CounterChange::Usage(_) | CounterChange::Bucket(_)
            if key.as_ref().starts_with(USAGE_SHADOW_PREFIX) =>
        {
            (shadow_row(stored, change)?, Vec::new())
        }
        CounterChange::Usage(delta) => {
            let counters = stored.map(UsageCounters::from_bytes).transpose();
            let mut counters = counters.map_err(|e| failed(&e))?.unwrap_or_default();
            let shortfalls = counters.apply(&delta).map_err(|e| failed(&e))?;
            (counters.to_bytes().map_err(|e| failed(&e))?, shortfalls)
        }
        CounterChange::Bucket(delta) => {
            let counters = stored.map(BucketCounters::from_bytes).transpose();
            let mut counters = counters.map_err(|e| failed(&e))?.unwrap_or_default();
            let shortfalls = counters.apply(&delta).map_err(|e| failed(&e))?;
            (counters.to_bytes().map_err(|e| failed(&e))?, shortfalls)
        }
        CounterChange::Range(delta) => {
            let counters = stored.map(RangeCounters::from_bytes).transpose();
            let counters = counters.map_err(|e| failed(&e))?.unwrap_or_default();
            let merged = counters.merge(delta).map_err(|e| failed(&e))?;
            let value = merged.to_bytes();
            (value.map_err(|e| failed(&e))?, Vec::new())
        }
    };
    warn_clamped(key, shortfalls);
    Ok(value)
}

/// Reserves a cleanup slot for a new transaction under a fresh id.
pub(super) fn reserve_txn(
    cleanup: &Mutex<BTreeMap<Ulid, CleanupEntry>>,
) -> Result<Ulid, StorageError> {
    loop {
        let candidate = Ulid::generate();
        let mut pending = cleanup.lock();
        if pending.len() >= MAX_TRANSACTION_CLEANUP {
            return Err(StorageError::CleanupCapacity);
        }
        if pending.contains_key(&candidate) {
            continue;
        }
        let entry = CleanupEntry {
            kind: CleanupKind::Open,
            attempts: 0,
            queued: false,
        };
        pending.insert(candidate, entry);
        return Ok(candidate);
    }
}

/// True once a commit was queued or the transaction ended, so an abort must not run.
pub(super) fn abort_blocked(cleanup: &Mutex<BTreeMap<Ulid, CleanupEntry>>, txn_id: Ulid) -> bool {
    let pending = cleanup.lock();
    pending.get(&txn_id).is_some_and(|entry| {
        matches!(
            entry.kind,
            CleanupKind::CommitQueued
                | CleanupKind::CommitUnknown
                | CleanupKind::Committed(_)
                | CleanupKind::Aborted
        )
    })
}

/// The answer a commit gets from its cleanup state alone, if any; an open entry turns queued.
/// `open` tells whether the transaction is still open, which an unknown commit retries.
pub(super) fn commit_gate(
    cleanup: &Mutex<BTreeMap<Ulid, CleanupEntry>>,
    txn_id: Ulid,
    open: bool,
) -> Option<StorageEvent> {
    let mut pending = cleanup.lock();
    let entry = pending.get_mut(&txn_id)?;
    let error = match entry.kind {
        CleanupKind::Abort | CleanupKind::Aborted => StorageError::TransactionConflict,
        CleanupKind::CommitUnknown if !open => StorageError::CommitFailed,
        CleanupKind::CommitQueued | CleanupKind::CommitUnknown => return None,
        CleanupKind::Open => {
            entry.kind = CleanupKind::CommitQueued;
            return None;
        }
        CleanupKind::Committed(sequence) => {
            return Some(StorageEvent::TransactionCommitted { txn_id, sequence });
        }
    };
    Some(StorageEvent::Error { error })
}

pub(super) fn warn_clamped(key: &[u8], shortfalls: Vec<CounterShortfall>) {
    for shortfall in shortfalls {
        warn!(
            event = "storage.usage.clamped",
            field = shortfall.field,
            key = hex::encode(key),
            shortfall = shortfall.missing,
            "usage counter decrement clamped at zero"
        );
    }
}
