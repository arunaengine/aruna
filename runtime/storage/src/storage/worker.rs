//! Runs the single write actor thread, the read pools and the worker-side transaction table.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use aruna_core::effects::{IterEnd, IterStart, StorageEffect, StoragePriority};
use aruna_core::errors::StorageError;
use aruna_core::events::StorageEvent;
use aruna_core::handle::CommitPart;
use aruna_core::keyspaces::{NODE_VAULT_KEYSPACE, REALM_CONFIG_KEYSPACE, prefix_upper_bound};
use aruna_core::persistence::SLOW_CALL;
use aruna_core::telemetry::duration_ms;
use byteview::ByteView;
use commonstorage::{
    Database, Keyspace, KeyspaceOptions, Readable, Row, Snapshot, WriteTransaction,
};
use crossfire::select::Select;
use crossfire::{RecvError, TryRecvError, TrySendError, mpmc};
use tracing::warn;
use ulid::Ulid;

use super::handle::{
    CleanupEntry, CleanupKind, EffectHandle, MAX_CLEANUP_ATTEMPTS, ResponseSender,
    StorageReceivers, cleanup_effect, effect_txn_id, finish_cleanup, observe_cleanup,
    storage_effect_mutates,
};
use super::hot_cache::CacheWriter;
use super::metrics::{CallClock, StorageMetrics, record_storage_call};
use super::persistence::FjallPersistPolicy;
use super::records::run_read;
use super::telemetry::{storage_effect_kind, storage_event_kind};
use super::transactions::PendingChanges;
use crate::compaction::{Compactor, CompactorHandle};

/// An open transaction; a read pool thread holds a clone while it reads in it.
#[derive(Clone)]
pub(super) enum Txn {
    Read(Snapshot),
    Write(Arc<WriteTransaction>),
}
type PageResult = (Vec<(ByteView, ByteView)>, Option<ByteView>);
/// The lower and upper key bound of a scan.
pub(super) type KeyBounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);
/// A read and the transaction it reads in.
pub(super) type PoolItem = (EffectHandle, Option<Txn>);
/// One queue per read pool, so a slow read holds one thread, never the reads behind it.
pub(super) type PoolSender = crossfire::MTx<mpmc::Array<PoolItem>>;
type PoolReceiver = crossfire::MRx<mpmc::Array<PoolItem>>;
/// True when the effect writes or deletes a realm config row.
pub(super) fn touches_config(effect: &StorageEffect) -> bool {
    let is_config = |key_space: &str| key_space == REALM_CONFIG_KEYSPACE;
    match effect {
        StorageEffect::Write { key_space, .. } | StorageEffect::Delete { key_space, .. } => {
            is_config(key_space)
        }
        StorageEffect::BatchWrite { writes, .. } => {
            writes.iter().any(|(key_space, _, _)| is_config(key_space))
        }
        StorageEffect::BatchDelete { deletes, .. } => {
            deletes.iter().any(|(key_space, _)| is_config(key_space))
        }
        _ => false,
    }
}
pub(super) fn effect_keyspace(effect: &StorageEffect) -> Option<&str> {
    match effect {
        StorageEffect::Read { key_space, .. }
        | StorageEffect::Write { key_space, .. }
        | StorageEffect::Delete { key_space, .. }
        | StorageEffect::Iter { key_space, .. }
        | StorageEffect::IterRange { key_space, .. }
        | StorageEffect::Last { key_space, .. } => Some(key_space),
        StorageEffect::VaultWrite { .. }
        | StorageEffect::VaultRead { .. }
        | StorageEffect::VaultDelete { .. } => Some(NODE_VAULT_KEYSPACE),
        StorageEffect::BatchRead { reads, .. } => reads.first().map(|(key_space, _)| *key_space),
        StorageEffect::BatchWrite { writes, .. } => {
            writes.first().map(|(key_space, _, _)| *key_space)
        }
        StorageEffect::AddUsage { key_space, .. }
        | StorageEffect::AddCounters { key_space, .. }
        | StorageEffect::BeginUsageRebuild { key_space }
        | StorageEffect::FinishUsageRebuild { key_space } => Some(key_space),
        StorageEffect::BatchDelete { deletes, .. } => {
            deletes.first().map(|(key_space, _)| *key_space)
        }
        StorageEffect::StartTransaction { .. }
        | StorageEffect::CommitTransaction { .. }
        | StorageEffect::AbortTransaction { .. }
        | StorageEffect::SyncAll
        | StorageEffect::RealmOpen(_)
        | StorageEffect::CompilePolicies(_) => None,
    }
}
const SLOW_SCAN_THRESHOLD: Duration = Duration::from_millis(200);
const QUEUE_LOG_INTERVAL: Duration = Duration::from_secs(1);
/// A slow disk stays slow, so its summary comes at most once a minute.
pub(super) const SLOW_LOG_INTERVAL: Duration = Duration::from_secs(60);
pub(super) const MAX_GROUP_COMMIT: usize = 256;
pub(super) const READ_POOL_THREADS: usize = 4;
pub(super) const READ_POOL_MAX: usize = 16;
pub(super) const BULK_POOL_THREADS: usize = 2;
/// Batches larger than this read on the bulk pool so small foreground reads never wait behind them.
const READ_CHUNK: usize = 256;
// Count foreground effects so large batches cannot starve the bulk lane under load.
pub(super) const FOREGROUND_PER_BULK: usize = 8;

pub(super) fn scale_read_pool(cpus: usize) -> usize {
    cpus.clamp(READ_POOL_THREADS, READ_POOL_MAX)
}

pub(super) fn read_pool_threads() -> usize {
    scale_read_pool(thread::available_parallelism().map_or(READ_POOL_THREADS, usize::from))
}

#[derive(Clone)]
pub(super) struct Store {
    pub(super) db: Database,
    pub(super) keyspaces: Arc<RwLock<HashMap<String, Keyspace>>>,
}

impl Store {
    pub(super) fn new(db: Database) -> Self {
        Self {
            db,
            keyspaces: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub(super) fn resolve_keyspace(&self, name: &str) -> Result<Keyspace, StorageError> {
        if let Some(ks) = self.keyspaces.read().get(name) {
            return Ok(ks.clone());
        }

        match self.db.keyspace(name, KeyspaceOptions::default()) {
            Ok(ks) => {
                let mut keyspaces = self.keyspaces.write();
                Ok(keyspaces
                    .entry(name.to_string())
                    .or_insert_with(|| ks.clone())
                    .clone())
            }
            Err(error) => Err(StorageError::KeyspaceError(error.to_string())),
        }
    }

    /// Finds a keyspace without creating it; a read outside a write transaction sees none as empty.
    pub(super) fn existing_keyspace(&self, name: &str) -> Result<Option<Keyspace>, StorageError> {
        if let Some(ks) = self.keyspaces.read().get(name) {
            return Ok(Some(ks.clone()));
        }
        match self.db.keyspace_exists(name) {
            Ok(true) => self.resolve_keyspace(name).map(Some),
            Ok(false) => Ok(None),
            Err(error) => Err(StorageError::KeyspaceError(error.to_string())),
        }
    }
}

pub struct FjallStorage {
    pub(super) store: Store,
    pub(super) persist_policy: FjallPersistPolicy,
    pub(super) txns: HashMap<Ulid, Txn>,
    pub(super) transaction_cleanup: Arc<Mutex<BTreeMap<Ulid, CleanupEntry>>>,
    pub(super) metrics: Arc<StorageMetrics>,
    /// Slow calls of this thread and of the read pools.
    pub(super) slow_calls: Arc<SlowCalls>,
    pub(super) read_pool: PoolSender,
    pub(super) bulk_read_pool: PoolSender,
    pub(super) pool_threads: Vec<thread::JoinHandle<()>>,
    pub(super) compactor: Compactor,
    /// Committed deletes per keyspace since its last compaction.
    pub(super) deletes: HashMap<&'static str, u64>,
    /// Journal count at the last journal sweep.
    pub(super) swept: usize,
    /// Write commits applied so far, the sequence of the last one.
    pub(super) commits: u64,
    pub(super) txn_deletes: HashMap<Ulid, HashMap<&'static str, u64>>,
    pub(super) txn_usage: HashMap<Ulid, PendingChanges>,
    /// What the commit of each attached transaction publishes.
    pub(super) txn_parts: HashMap<Ulid, Box<dyn CommitPart>>,
    /// Open transactions with a call that failed after it was answered; they never commit.
    pub(super) failed_txns: HashMap<Ulid, StorageError>,
    /// Open write transactions that wrote or deleted realm config rows.
    pub(super) config_txns: HashSet<Ulid>,
    /// Keyspaces whose committed usage deltas also go to their rebuild rows.
    pub(super) usage_shadow: HashSet<&'static str>,
    /// Snapshots of usage rebuilds, which read source rows as the rebuild began.
    pub(super) usage_views: HashSet<Ulid>,
    /// Source rows each open write transaction changed, for their kept values at commit.
    pub(super) txn_rows: HashMap<Ulid, Vec<(&'static str, ByteView)>>,
    /// The handle's hot cache, whose changed rows are dropped before a write replies.
    pub(super) cache: CacheWriter,
}

impl FjallStorage {
    /// True when the drain fence is up and this effect would start a mutation
    /// that has not begun executing yet.
    pub(super) fn fenced_mutation(&self, effect: &StorageEffect) -> bool {
        storage_effect_mutates(effect) && self.metrics.mutations_fenced.load(Ordering::SeqCst)
    }

    /// Rejects a mutation the fence caught before it started, leaving no open
    /// transaction and no cleanup entry behind it.
    pub(super) fn reject_fenced(&mut self, effect: &StorageEffect) -> StorageEvent {
        if let Some(txn_id) = effect_txn_id(effect) {
            self.retire_fenced_txn(txn_id);
        }
        self.metrics.rejected_writes.fetch_add(1, Ordering::Relaxed);
        warn!(
            event = "storage.write.after_fence",
            operation = storage_effect_kind(effect),
            "Rejected a storage mutation issued after the shutdown drain fence"
        );
        StorageEvent::Error {
            error: StorageError::Closed,
        }
    }

    /// Rolls a fenced transaction back and retires its cleanup entry through the
    /// terminal `Aborted` state, whether it was open or had a commit queued.
    pub(super) fn retire_fenced_txn(&mut self, txn_id: Ulid) {
        // Dropping the last handle rolls the transaction back.
        self.forget_txn(txn_id);
        if let Some(entry) = self.transaction_cleanup.lock().get_mut(&txn_id) {
            entry.kind = CleanupKind::Aborted;
            entry.attempts = 0;
            entry.queued = false;
        }
        finish_cleanup(&self.transaction_cleanup, txn_id);
    }

    /// Runs the calls of a transaction that wait ahead of the call that carries them. Their
    /// callers were answered, so a failure answers the later calls of the transaction instead.
    pub(super) fn admit(&mut self, (effect, response_tx, ..): &mut EffectHandle) {
        let Some(calls) = response_tx.staged.take() else {
            return;
        };
        let Some(txn_id) = effect_txn_id(effect) else {
            return;
        };
        // An abort overtakes the bulk lane, and nobody would end what opens after it.
        if !self.is_live(txn_id) {
            return;
        }
        let mut outcome = match (calls.attached, calls.start) {
            (Some(attached), _) => {
                self.adopt_transaction(txn_id, attached);
                Ok(())
            }
            (None, true) => self.open_transaction(txn_id, false),
            (None, false) => Ok(()),
        };
        for call in calls.effects {
            if outcome.is_err() {
                break;
            }
            if let StorageEvent::Error { error } = self.process_effect(call) {
                outcome = Err(error);
            }
        }
        if let Err(error) = outcome {
            self.failed_txns.entry(txn_id).or_insert(error);
        }
    }

    /// Whether the transaction has not ended yet for its caller.
    fn is_live(&self, txn_id: Ulid) -> bool {
        let pending = self.transaction_cleanup.lock();
        let ended = |kind| matches!(kind, CleanupKind::Aborted | CleanupKind::Committed(_));
        (pending.get(&txn_id)).is_some_and(|entry| !ended(entry.kind))
    }

    /// The failure that answers `effect` in place of its own result.
    fn failed_call(&self, effect: &StorageEffect) -> Option<StorageError> {
        let ends = matches!(
            effect,
            StorageEffect::CommitTransaction { .. } | StorageEffect::AbortTransaction { .. }
        );
        let txn_id = effect_txn_id(effect).filter(|_| !ends)?;
        self.failed_txns.get(&txn_id).cloned()
    }

    pub(super) fn process_effect(&mut self, effect: StorageEffect) -> StorageEvent {
        self.metrics.call_clock.begin(Instant::now());
        if let Some(error) = self.failed_call(&effect) {
            return StorageEvent::Error { error };
        }
        let config_txn = touches_config(&effect).then(|| effect_txn_id(&effect));
        let rows = self.cache.rows(&effect);
        let rows_txn = effect_txn_id(&effect);
        if rows_txn.is_none() {
            self.cache.begin(&rows);
        }
        let event = match effect {
            StorageEffect::StartTransaction { read } => self.start_transaction(read),
            StorageEffect::AbortTransaction { txn_id } => self.abort_transaction(txn_id),
            StorageEffect::SyncAll => self.sync_all(),
            StorageEffect::Read {
                key_space,
                key,
                txn_id,
            } => self.read(key_space, key, txn_id),
            StorageEffect::BatchRead { reads, txn_id } => self.batch_read(reads, txn_id),
            StorageEffect::Write {
                key_space,
                key,
                value,
                txn_id,
            } => self.write(key_space, key, value, txn_id),
            StorageEffect::BatchWrite { writes, txn_id } => self.batch_write(writes, txn_id),
            StorageEffect::AddUsage {
                key_space,
                deltas,
                buckets,
                txn_id,
            } => self.add_usage(key_space, deltas, buckets, txn_id),
            StorageEffect::AddCounters {
                key_space,
                deltas,
                txn_id,
            } => self.add_counters(key_space, deltas, txn_id),
            StorageEffect::CommitTransaction { txn_id } => self.commit_transaction(txn_id),
            StorageEffect::Delete {
                key_space,
                key,
                txn_id,
            } => self.delete(key_space, key, txn_id),
            StorageEffect::BatchDelete { deletes, txn_id } => self.batch_delete(deletes, txn_id),
            StorageEffect::Iter {
                key_space,
                prefix,
                start,
                limit,
                txn_id,
            } => self.iterate(key_space, prefix, start, limit, txn_id),
            StorageEffect::IterRange {
                key_space,
                start,
                end,
                limit,
                max_bytes,
                txn_id,
            } => self.iterate_range(key_space, start, end, (limit, max_bytes), txn_id),
            StorageEffect::Last {
                key_space,
                prefix,
                txn_id,
            } => self.last(key_space, prefix, txn_id),
            // The handle runs vault and realm key effects before anything is queued.
            StorageEffect::VaultWrite { .. }
            | StorageEffect::VaultRead { .. }
            | StorageEffect::VaultDelete { .. }
            | StorageEffect::RealmOpen(_)
            | StorageEffect::CompilePolicies(_) => StorageEvent::Error {
                error: StorageError::InvalidEffect,
            },
            StorageEffect::BeginUsageRebuild { key_space } => self.begin_usage_rebuild(key_space),
            StorageEffect::FinishUsageRebuild { key_space } => self.finish_usage_rebuild(key_space),
        };
        match rows_txn {
            Some(txn_id) if self.txns.contains_key(&txn_id) => self.cache.hold(txn_id, rows),
            Some(_) => {}
            None => self.cache.finish(&rows),
        }
        match config_txn {
            Some(Some(txn_id)) if self.txns.contains_key(&txn_id) => {
                self.config_txns.insert(txn_id);
            }
            Some(Some(_)) => {}
            // Even a failed write may have committed before its journal persist failed.
            Some(None) => self.note_config_change(),
            None => {}
        }
        event
    }

    pub(super) fn note_config_change(&self) {
        self.metrics.config_changes.fetch_add(1, Ordering::Release);
    }

    pub(super) fn observe_cleanup(
        &self,
        cleanup: Option<(Ulid, CleanupKind)>,
        event: &StorageEvent,
    ) -> bool {
        observe_cleanup(&self.transaction_cleanup, cleanup, event)
    }

    pub(super) fn retry_cleanup(&mut self) {
        let retry = self
            .transaction_cleanup
            .lock()
            .iter()
            .filter_map(|(txn_id, entry)| {
                // Probe unknown commits with abort: open transactions abort, resolved ones return NotFound.
                // Do not race queued entries owned by an in-flight effect.
                (matches!(entry.kind, CleanupKind::Abort | CleanupKind::CommitUnknown)
                    && entry.attempts < MAX_CLEANUP_ATTEMPTS
                    && !entry.queued)
                    .then_some((*txn_id, entry.kind))
            })
            .collect::<Vec<_>>();
        for (txn_id, kind) in retry {
            self.metrics.call_clock.begin(Instant::now());
            // Past the fence an unknown commit must not be reissued: roll the
            // transaction back if it is still open and retire the entry.
            if matches!(kind, CleanupKind::CommitUnknown)
                && self.metrics.mutations_fenced.load(Ordering::SeqCst)
            {
                self.retire_fenced_txn(txn_id);
                continue;
            }
            // A commit with an unknown outcome is re-issued, never aborted: it may
            // have been applied. One that still waits in the queue is left alone.
            let event = match kind {
                CleanupKind::CommitUnknown => self.commit_transaction(txn_id),
                _ => self.abort_transaction(txn_id),
            };
            if self.observe_cleanup(Some((txn_id, kind)), &event) {
                finish_cleanup(&self.transaction_cleanup, txn_id);
            }
        }
    }

    #[tracing::instrument(name = "storage.receive_loop", level = "debug", skip(self, receivers))]
    pub fn receive_loop(&mut self, receivers: StorageReceivers) {
        let mut slow_queue = SlowQueueAggregator::new(self.slow_calls.clone());
        let mut lanes = LaneScheduler::default();
        loop {
            self.metrics.call_clock.idle();
            let (mut first, priority) = match lanes.next(&receivers) {
                Ok(pair) => pair,
                Err(_) => {
                    tracing::warn!(
                        "Storage receiver channel closed, shutting down storage thread."
                    );
                    break;
                }
            };
            self.admit(&mut first);
            match priority {
                StoragePriority::Foreground => {
                    let served = self.serve_foreground_batch(&receivers, first, &mut slow_queue);
                    lanes.record_foreground(served);
                }
                StoragePriority::Bulk if self.opens_group(&first.0) => {
                    self.serve_bulk_commit(&receivers, first, &mut slow_queue);
                }
                StoragePriority::Bulk => match self.pooled_txn(&first.0) {
                    Some(txn) => {
                        self.forward_read((first, txn), StoragePriority::Bulk, &mut slow_queue)
                    }
                    None => self.process_single(first, &mut slow_queue),
                },
            }
            self.check_journals();
        }
    }

    /// Returns how many foreground effects were served, which is what the lane
    /// scheduler credits the bulk lane against.
    fn serve_foreground_batch(
        &mut self,
        receivers: &StorageReceivers,
        first: EffectHandle,
        slow_queue: &mut SlowQueueAggregator,
    ) -> usize {
        let mut pending = Vec::with_capacity(8);
        pending.push(first);
        while pending.len() < MAX_GROUP_COMMIT {
            match receivers.foreground.try_recv() {
                Ok(mut item) => {
                    self.admit(&mut item);
                    pending.push(item);
                }
                Err(_) => break,
            }
        }
        let served = pending.len();
        let pending = self.commit_waiting(pending, slow_queue);

        let mut group: Vec<EffectHandle> = Vec::new();
        let mut group_index: Option<PendingWriteIndex> = None;
        for item in pending {
            if is_groupable_write(&item.0) {
                if let Some(index) = &mut group_index {
                    index.insert(&item.0);
                }
                group.push(item);
                continue;
            }
            if let Some(txn) = self.pooled_txn(&item.0) {
                // A transaction reads its own snapshot, which no pending write changes.
                let conflicts = txn.is_none()
                    && !group.is_empty()
                    && group_index
                        .get_or_insert_with(|| PendingWriteIndex::from_group(&group))
                        .conflicts_with_read(&item.0);
                if conflicts {
                    self.flush_write_group(&mut group, slow_queue);
                    group_index = None;
                }
                self.forward_read((item, txn), StoragePriority::Foreground, slow_queue);
                continue;
            }
            self.flush_write_group(&mut group, slow_queue);
            group_index = None;
            self.process_single(item, slow_queue);
        }
        self.flush_write_group(&mut group, slow_queue);
        self.retry_cleanup();
        served
    }

    /// The transaction a read runs in on a read pool: `Some(None)` outside one, `None` for an
    /// effect this thread runs, such as a range read outside one, which pending writes may change.
    pub(super) fn pooled_txn(&self, effect: &StorageEffect) -> Option<Option<Txn>> {
        let txn_id = match effect {
            StorageEffect::Read { txn_id, .. }
            | StorageEffect::BatchRead { txn_id, .. }
            | StorageEffect::Iter { txn_id, .. }
            | StorageEffect::Last { txn_id, .. } => *txn_id,
            StorageEffect::IterRange {
                txn_id: Some(txn_id),
                ..
            } => Some(*txn_id),
            _ => return None,
        };
        match txn_id {
            None => Some(None),
            Some(txn_id) if self.usage_views.contains(&txn_id) => None,
            Some(txn_id) if self.failed_txns.contains_key(&txn_id) => None,
            Some(txn_id) => self.txns.get(&txn_id).cloned().map(Some),
        }
    }

    pub(super) fn forward_read(
        &mut self,
        item: PoolItem,
        priority: StoragePriority,
        slow_queue: &mut SlowQueueAggregator,
    ) {
        // A large batch reads on the bulk pool, so small foreground reads never wait behind it.
        let priority = match &item.0.0 {
            StorageEffect::BatchRead { reads, .. } if reads.len() > READ_CHUNK => {
                StoragePriority::Bulk
            }
            _ => priority,
        };
        match priority {
            StoragePriority::Foreground => match self.read_pool.try_send(item) {
                Ok(()) => {}
                Err(TrySendError::Full((item, _))) | Err(TrySendError::Disconnected((item, _))) => {
                    self.process_single(item, slow_queue);
                }
            },
            StoragePriority::Bulk => {
                match self.bulk_read_pool.try_send(item) {
                    Ok(()) => {}
                    // A full bulk read queue backpressures rather than stealing
                    // the write actor thread from foreground sync traffic.
                    Err(TrySendError::Full((item, _))) => reject_bulk_read(item),
                    Err(TrySendError::Disconnected((item, _))) => {
                        self.process_single(item, slow_queue)
                    }
                }
            }
        }
    }

    pub(super) fn process_single(
        &mut self,
        item: EffectHandle,
        slow_queue: &mut SlowQueueAggregator,
    ) {
        let (effect, mut response_tx, span, enqueued_at, in_flight) = item;
        let _guard = span.enter();
        let operation = storage_effect_kind(&effect);
        let is_scan = is_scan_effect(&effect);
        let key_space = effect_keyspace(&effect).map(str::to_string);
        let cleanup = cleanup_effect(&effect);
        let queue_wait = enqueued_at.elapsed();
        span.record("queue_wait_ms", duration_ms(queue_wait));

        if response_tx.is_closed()
            && !matches!(
                effect,
                StorageEffect::AbortTransaction { .. } | StorageEffect::CommitTransaction { .. }
            )
        {
            warn!(
                event = "storage.request.abandoned",
                operation, "Skipping abandoned storage request"
            );
            return;
        }

        let service_started = Instant::now();
        let event = if self.fenced_mutation(&effect) {
            self.reject_fenced(&effect)
        } else {
            self.process_effect(effect)
        };
        self.observe_cleanup(cleanup, &event);
        response_tx.observe(&event);
        self.retry_cleanup();
        let service_elapsed = service_started.elapsed();
        let total_elapsed = enqueued_at.elapsed();
        let result = storage_event_kind(&event);
        span.record("service_ms", duration_ms(service_elapsed));
        span.record("total_elapsed_ms", duration_ms(total_elapsed));
        span.record("result", result);
        slow_queue.observe(
            operation,
            key_space.as_deref(),
            queue_wait,
            service_elapsed,
            result,
        );
        compact_slow_scan(
            &self.store,
            &self.compactor.handle(),
            is_scan,
            key_space.as_deref(),
            service_elapsed,
            &event,
        );
        drop(in_flight);
        Self::deliver_response(response_tx, event, operation, result);
    }

    pub(super) fn deliver_response(
        response_tx: ResponseSender,
        event: StorageEvent,
        operation: &'static str,
        result: &'static str,
    ) {
        if !response_tx.send(event) {
            warn!(
                event = "storage.response.abandoned",
                operation, result, "Dropping storage response for failed delivery"
            );
        }
    }

    pub(super) fn flush_write_group(
        &mut self,
        group: &mut Vec<EffectHandle>,
        slow_queue: &mut SlowQueueAggregator,
    ) {
        if group.is_empty() {
            return;
        }
        // A batch the fence caught before it started never applies: its members
        // are rejected one by one instead.
        if self.metrics.mutations_fenced.load(Ordering::SeqCst) {
            for item in std::mem::take(group) {
                self.process_single(item, slow_queue);
            }
            return;
        }
        if group.len() == 1 {
            let item = group.pop().expect("group has one item");
            self.process_single(item, slow_queue);
            return;
        }

        let mut members = std::mem::take(group);
        members.retain(|item| {
            if item.1.is_closed() {
                let _guard = item.2.enter();
                warn!(
                    event = "storage.request.abandoned",
                    operation = storage_effect_kind(&item.0),
                    "Skipping abandoned storage request"
                );
                false
            } else {
                true
            }
        });
        if members.is_empty() {
            return;
        }
        if members.len() == 1 {
            let item = members.pop().expect("group has one item");
            self.process_single(item, slow_queue);
            return;
        }

        let service_started = Instant::now();
        self.metrics.call_clock.begin(service_started);
        let tx = match self.buffered_write_tx() {
            Ok(tx) => tx,
            Err(_) => {
                for item in members {
                    self.process_single(item, slow_queue);
                }
                return;
            }
        };

        let mut tx = tx;
        let mut prepared = Vec::with_capacity(members.len());
        for item in members {
            match self.apply_group_member(&mut tx, &item.0) {
                Ok(event) => prepared.push((item, Ok(event))),
                Err(error) => prepared.push((item, Err(error))),
            }
        }

        let rows: Vec<_> = prepared
            .iter()
            .flat_map(|((effect, ..), _)| self.cache.rows(effect))
            .collect();
        self.cache.begin(&rows);
        let group_error = match self.commit_buffered(tx) {
            Ok(()) => None,
            Err(StorageError::TransactionConflict) => {
                self.cache.finish(&rows);
                for (item, _) in prepared {
                    self.process_single(item, slow_queue);
                }
                return;
            }
            Err(error) => Some(error),
        };
        self.cache.finish(&rows);
        if prepared
            .iter()
            .any(|((effect, ..), _)| touches_config(effect))
        {
            self.note_config_change();
        }

        if group_error.is_none() {
            for ((effect, ..), outcome) in &prepared {
                if outcome.is_ok() {
                    self.note_effect_deletes(effect);
                }
            }
        }

        let service_elapsed = service_started.elapsed();
        let mut observed = false;
        for ((effect, response_tx, span, enqueued_at, in_flight), outcome) in prepared {
            let _guard = span.enter();
            let queue_wait = enqueued_at.elapsed().saturating_sub(service_elapsed);
            let event = match outcome {
                Ok(event) => match &group_error {
                    Some(error) => StorageEvent::Error {
                        error: error.clone(),
                    },
                    None => event,
                },
                Err(error) => StorageEvent::Error { error },
            };
            let result = storage_event_kind(&event);
            span.record("queue_wait_ms", duration_ms(queue_wait));
            span.record("service_ms", duration_ms(service_elapsed));
            span.record("result", result);
            span.record("path", "group_commit");
            let (operation, key_space) = (storage_effect_kind(&effect), effect_keyspace(&effect));
            // The members share one commit, so a slow one is one slow call.
            match std::mem::replace(&mut observed, true) {
                false => {
                    slow_queue.observe(operation, key_space, queue_wait, service_elapsed, result)
                }
                true => {
                    slow_queue.observe_member(operation, key_space, queue_wait, service_elapsed)
                }
            }
            drop(in_flight);
            let _ = response_tx.send(event);
        }
    }

    /// Stages one member in the group's `tx`.
    fn apply_group_member(
        &self,
        tx: &mut WriteTransaction,
        effect: &StorageEffect,
    ) -> Result<StorageEvent, StorageError> {
        match effect {
            StorageEffect::Write {
                key_space,
                key,
                value,
                txn_id: None,
            } => {
                let keyspace = self.store.resolve_keyspace(key_space)?;
                self.keep_preimages(tx, [(*key_space, key)])?;
                tx.insert(keyspace, key.clone(), value.clone());
                Ok(StorageEvent::WriteResult { key: key.clone() })
            }
            StorageEffect::BatchWrite {
                writes,
                txn_id: None,
            } => {
                let mut entries = Vec::with_capacity(writes.len());
                let mut resolved = Vec::with_capacity(writes.len());
                for (key_space, key, value) in writes {
                    let keyspace = self.store.resolve_keyspace(key_space)?;
                    resolved.push((keyspace, key_space, key, value));
                }
                let rows = writes.iter().map(|(space, key, _)| (*space, key));
                self.keep_preimages(tx, rows)?;
                for (keyspace, key_space, key, value) in resolved {
                    tx.insert(keyspace, key.clone(), value.clone());
                    entries.push((*key_space, key.clone()));
                }
                Ok(StorageEvent::BatchWriteResult { entries })
            }
            StorageEffect::Delete {
                key_space,
                key,
                txn_id: None,
            } => {
                let keyspace = self.store.resolve_keyspace(key_space)?;
                self.keep_preimages(tx, [(*key_space, key)])?;
                tx.remove(keyspace, key.clone());
                Ok(StorageEvent::DeleteResult { key: key.clone() })
            }
            StorageEffect::BatchDelete {
                deletes,
                txn_id: None,
            } => {
                let mut entries = Vec::with_capacity(deletes.len());
                let mut resolved = Vec::with_capacity(deletes.len());
                for (key_space, key) in deletes {
                    let keyspace = self.store.resolve_keyspace(key_space)?;
                    resolved.push((keyspace, key_space, key));
                }
                let rows = deletes.iter().map(|(space, key)| (*space, key));
                self.keep_preimages(tx, rows)?;
                for (keyspace, key_space, key) in resolved {
                    tx.remove(keyspace, key.clone());
                    entries.push((*key_space, key.clone()));
                }
                Ok(StorageEvent::BatchDeleteResult { entries })
            }
            _ => Err(StorageError::InvalidEffect),
        }
    }
}
pub(super) fn store_read(keyspace: Keyspace, key: ByteView) -> StorageEvent {
    match keyspace.get(&key) {
        Ok(value) => StorageEvent::ReadResult { key, value },
        Err(error) => StorageEvent::Error {
            error: StorageError::ReadError(error.to_string()),
        },
    }
}

pub(super) fn batch_read_with<R: Readable>(
    store: &Store,
    reader: &R,
    reads: Vec<(&'static str, ByteView)>,
    create: bool,
) -> StorageEvent {
    match read_keys(store, reader, &reads, create) {
        Ok(values) => StorageEvent::BatchReadResult { values },
        Err(error) => StorageEvent::Error { error },
    }
}

fn read_keys<R: Readable>(
    store: &Store,
    reader: &R,
    reads: &[(&'static str, ByteView)],
    create: bool,
) -> Result<Vec<(ByteView, Option<ByteView>)>, StorageError> {
    let mut places: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (place, (key_space, _)) in reads.iter().enumerate() {
        places.entry(*key_space).or_default().push(place);
    }
    let mut values: Vec<_> = reads.iter().map(|(_, key)| (key.clone(), None)).collect();
    for (key_space, places) in places {
        let keyspace = match create {
            true => store.resolve_keyspace(key_space).map(Some),
            false => store.existing_keyspace(key_space),
        }?;
        let Some(keyspace) = keyspace else {
            continue;
        };
        let keys: Vec<&ByteView> = places.iter().map(|place| &reads[*place].1).collect();
        let found = reader.get_many(&keyspace, &keys);
        let found = found.map_err(|error| StorageError::ReadError(error.to_string()))?;
        for (place, value) in places.into_iter().zip(found) {
            values[place].1 = value;
        }
    }
    Ok(values)
}

pub(super) fn store_batch_read(
    store: &Store,
    reads: Vec<(&'static str, ByteView)>,
) -> StorageEvent {
    let snapshot = store.db.snapshot();
    batch_read_with(store, &snapshot, reads, false)
}

pub(super) fn read_last_with<R: Readable>(
    reader: &R,
    keyspace: &Keyspace,
    prefix: Option<&ByteView>,
) -> StorageEvent {
    let guard = match prefix {
        Some(prefix) => {
            let prefix = prefix.as_ref().to_vec();
            let mut range = match prefix_upper_bound(&prefix) {
                Some(end) => reader.range(keyspace, (Included(prefix), Excluded(end))),
                None => reader.range(keyspace, (Included(prefix), Unbounded::<Vec<u8>>)),
            };
            range.next_back()
        }
        None => reader.last_key_value(keyspace),
    };
    let Some(guard) = guard else {
        return StorageEvent::IterResult {
            values: Vec::new(),
            next_start_after: None,
        };
    };
    match guard.into_inner() {
        Ok(row) => StorageEvent::IterResult {
            values: vec![row],
            next_start_after: None,
        },
        Err(error) => StorageEvent::Error {
            error: StorageError::ReadError(error.to_string()),
        },
    }
}

pub(super) fn store_last(
    store: &Store,
    keyspace: Keyspace,
    prefix: Option<ByteView>,
) -> StorageEvent {
    read_last_with(&store.db.snapshot(), &keyspace, prefix.as_ref())
}

pub(super) fn store_iterate(
    store: &Store,
    keyspace: Keyspace,
    prefix: Option<ByteView>,
    start: Option<IterStart>,
    limit: usize,
) -> StorageEvent {
    let snapshot = store.db.snapshot();
    match iterate_page(&snapshot, &keyspace, prefix.as_ref(), start.as_ref(), limit) {
        Ok((values, next_start_after)) => StorageEvent::IterResult {
            values,
            next_start_after,
        },
        Err(error) => StorageEvent::Error { error },
    }
}

fn is_groupable_write(effect: &StorageEffect) -> bool {
    matches!(
        effect,
        StorageEffect::Write { txn_id: None, .. }
            | StorageEffect::BatchWrite { txn_id: None, .. }
            | StorageEffect::Delete { txn_id: None, .. }
            | StorageEffect::BatchDelete { txn_id: None, .. }
    )
}

#[derive(Default)]
struct PendingWriteIndex {
    key_spaces: Vec<&'static str>,
    keys: Vec<PendingWriteKey>,
    sorted: bool,
}

struct PendingWriteKey {
    key_space: usize,
    key: ByteView,
}

impl PendingWriteIndex {
    fn from_group(group: &[EffectHandle]) -> Self {
        let mut index = Self {
            key_spaces: Vec::with_capacity(group.len()),
            keys: Vec::with_capacity(group.len()),
            sorted: true,
        };
        for (effect, _, _, _, _) in group {
            index.insert(effect);
        }
        index
    }

    fn insert(&mut self, effect: &StorageEffect) {
        match effect {
            StorageEffect::Write {
                key_space,
                key,
                txn_id: None,
                ..
            }
            | StorageEffect::Delete {
                key_space,
                key,
                txn_id: None,
            } => self.insert_key(key_space, key),
            StorageEffect::BatchWrite {
                writes,
                txn_id: None,
            } => {
                for (key_space, key, _) in writes {
                    self.insert_key(key_space, key);
                }
            }
            StorageEffect::BatchDelete {
                deletes,
                txn_id: None,
            } => {
                for (key_space, key) in deletes {
                    self.insert_key(key_space, key);
                }
            }
            _ => {}
        }
    }

    fn insert_key(&mut self, key_space: &'static str, key: &ByteView) {
        let key_space = self.keyspace_slot(key_space);
        self.keys.push(PendingWriteKey {
            key_space,
            key: key.clone(),
        });
        self.sorted = false;
    }

    fn conflicts_with_read(&mut self, read: &StorageEffect) -> bool {
        match read {
            StorageEffect::Read {
                key_space,
                key,
                txn_id: None,
            } => self.contains_key(key_space, key),
            StorageEffect::BatchRead {
                reads,
                txn_id: None,
            } => reads
                .iter()
                .any(|(key_space, key)| self.contains_key(key_space, key)),
            StorageEffect::Iter {
                key_space,
                prefix,
                start,
                limit,
                txn_id: None,
            } => *limit != 0 && self.contains_iter_key(key_space, prefix.as_ref(), start.as_ref()),
            StorageEffect::Last {
                key_space,
                prefix,
                txn_id: None,
            } => self.contains_iter_key(key_space, prefix.as_ref(), None),
            _ => false,
        }
    }

    fn contains_key(&mut self, key_space: &str, key: &ByteView) -> bool {
        let Some(key_space) = self.key_space_index(key_space) else {
            return false;
        };
        self.sort_keys();
        self.keys
            .binary_search_by(|pending| compare_pending_key(pending, key_space, key.as_ref()))
            .is_ok()
    }

    fn contains_iter_key(
        &mut self,
        key_space: &str,
        prefix: Option<&ByteView>,
        start: Option<&IterStart>,
    ) -> bool {
        let Some(key_space) = self.key_space_index(key_space) else {
            return false;
        };
        self.sort_keys();
        let start_index = self
            .keys
            .partition_point(|pending| pending.key_space < key_space);
        let end_index = self
            .keys
            .partition_point(|pending| pending.key_space <= key_space);
        self.keys[start_index..end_index]
            .iter()
            .any(|pending| iter_matches_key(prefix, start, &pending.key))
    }

    fn key_space_index(&self, key_space: &str) -> Option<usize> {
        self.key_spaces
            .iter()
            .position(|existing| *existing == key_space)
    }

    fn keyspace_slot(&mut self, key_space: &'static str) -> usize {
        match self.key_space_index(key_space) {
            Some(index) => index,
            None => {
                self.key_spaces.push(key_space);
                self.key_spaces.len() - 1
            }
        }
    }

    fn sort_keys(&mut self) {
        if self.sorted {
            return;
        }
        self.keys.sort_unstable_by(|left, right| {
            left.key_space
                .cmp(&right.key_space)
                .then_with(|| left.key.as_ref().cmp(right.key.as_ref()))
        });
        self.keys.dedup_by(|left, right| {
            left.key_space == right.key_space && left.key.as_ref() == right.key.as_ref()
        });
        self.sorted = true;
    }
}

fn compare_pending_key(
    pending: &PendingWriteKey,
    key_space: usize,
    key: &[u8],
) -> std::cmp::Ordering {
    pending
        .key_space
        .cmp(&key_space)
        .then_with(|| pending.key.as_ref().cmp(key))
}

fn iter_matches_key(prefix: Option<&ByteView>, start: Option<&IterStart>, key: &ByteView) -> bool {
    let key = key.as_ref();
    if let Some(prefix) = prefix
        && !key.starts_with(prefix.as_ref())
    {
        return false;
    }
    match start {
        Some(IterStart::After(start)) if key <= start.as_ref() => false,
        Some(IterStart::At(start)) if key < start.as_ref() => false,
        Some(IterStart::Before(start)) if key >= start.as_ref() => false,
        _ => true,
    }
}

/// Lane picker for the write actor. Foreground is preferred, and every
/// [`FOREGROUND_PER_BULK`] foreground effects earn one bulk effect, so the drain
/// keeps a fixed share of the actor no matter how deep the foreground queue is.
#[derive(Debug, Default)]
pub(super) struct LaneScheduler {
    credit: usize,
}

impl LaneScheduler {
    pub(super) fn record_foreground(&mut self, served: usize) {
        self.credit = self.credit.saturating_add(served);
    }

    pub(super) fn next(
        &mut self,
        receivers: &StorageReceivers,
    ) -> Result<(EffectHandle, StoragePriority), RecvError> {
        loop {
            if self.credit >= FOREGROUND_PER_BULK
                && let Ok(item) = receivers.bulk.try_recv()
            {
                self.credit = self.credit.saturating_sub(FOREGROUND_PER_BULK);
                return Ok((item, StoragePriority::Bulk));
            }
            let foreground = receivers.foreground.try_recv();
            if let Ok(item) = foreground {
                return Ok((item, StoragePriority::Foreground));
            }
            let bulk = receivers.bulk.try_recv();
            if let Ok(item) = bulk {
                self.credit = 0;
                return Ok((item, StoragePriority::Bulk));
            }
            match (foreground, bulk) {
                (Err(TryRecvError::Disconnected), Err(TryRecvError::Disconnected)) => {
                    return Err(RecvError);
                }
                (Err(TryRecvError::Disconnected), _) => {
                    self.credit = 0;
                    return receivers
                        .bulk
                        .recv()
                        .map(|item| (item, StoragePriority::Bulk));
                }
                (_, Err(TryRecvError::Disconnected)) => {
                    self.credit = 0;
                    return receivers
                        .foreground
                        .recv()
                        .map(|item| (item, StoragePriority::Foreground));
                }
                _ => {}
            }
            // Both lanes are open but empty: block on a biased select so an idle
            // node sleeps with zero wakeups and foreground stays preferred.
            self.credit = 0;
            let mut select = Select::new_bias();
            select.add(&receivers.foreground);
            select.add(&receivers.bulk);
            let received = match select.select() {
                Ok(result) if result == receivers.foreground => receivers
                    .foreground
                    .read_select(result)
                    .map(|item| (item, StoragePriority::Foreground)),
                Ok(result) => receivers
                    .bulk
                    .read_select(result)
                    .map(|item| (item, StoragePriority::Bulk)),
                Err(RecvError) => return Err(RecvError),
            };
            if let Ok(pair) = received {
                return Ok(pair);
            }
        }
    }
}

fn reject_bulk_read(item: EffectHandle) {
    let (effect, response_tx, span, _enqueued_at, in_flight) = item;
    let _guard = span.enter();
    warn!(
        event = "storage.bulk_read.queue_full",
        operation = storage_effect_kind(&effect),
        "Rejecting bulk read: bulk read pool queue full"
    );
    drop(in_flight);
    let _ = response_tx.send(StorageEvent::Error {
        error: StorageError::QueueFull,
    });
}

pub(super) fn is_scan_effect(effect: &StorageEffect) -> bool {
    matches!(
        effect,
        StorageEffect::Iter { .. } | StorageEffect::IterRange { .. }
    )
}

pub(super) fn compact_slow_scan(
    store: &Store,
    compactor: &CompactorHandle,
    is_scan: bool,
    key_space: Option<&str>,
    elapsed: Duration,
    event: &StorageEvent,
) {
    if !is_scan || elapsed < SLOW_SCAN_THRESHOLD {
        return;
    }
    let StorageEvent::IterResult { values, .. } = event else {
        return;
    };
    if values.len() > 1 {
        return;
    }
    let Some(name) = key_space else {
        return;
    };
    if !compactor.has_deletes(name) {
        return;
    }
    if let Ok(Some(keyspace)) = store.existing_keyspace(name)
        && crate::compaction::scan_compactable(keyspace.disk_bytes())
    {
        compactor.submit_scan(name, keyspace);
    }
}

pub(super) fn spawn_read_pool(
    store: Store,
    compactor: CompactorHandle,
    (slow_calls, metrics): (&Arc<SlowCalls>, &StorageMetrics),
    threads: usize,
    capacity: usize,
) -> (PoolSender, Vec<thread::JoinHandle<()>>) {
    let (sender, receiver) = mpmc::bounded_blocking(capacity);
    let handles = (0..threads)
        .map(|_| {
            let (store, compactor, receiver) = (store.clone(), compactor.clone(), receiver.clone());
            let calls = (slow_calls.clone(), Arc::<CallClock>::default());
            metrics.read_clocks.lock().push(calls.1.clone());
            thread::spawn(move || read_pool_loop(store, compactor, calls, receiver))
        })
        .collect();
    (sender, handles)
}

fn read_pool_loop(
    store: Store,
    compactor: CompactorHandle,
    (slow_calls, clock): (Arc<SlowCalls>, Arc<CallClock>),
    receiver: PoolReceiver,
) {
    while let Ok(((effect, response_tx, span, enqueued_at, in_flight), txn)) = receiver.recv() {
        let _guard = span.enter();
        if response_tx.is_closed() {
            continue;
        }
        let operation = storage_effect_kind(&effect);
        let is_scan = is_scan_effect(&effect);
        let key_space = effect_keyspace(&effect).map(str::to_string);
        let queue_wait = enqueued_at.elapsed();
        let service_started = Instant::now();
        clock.begin(service_started);
        let event = run_read(&store, txn.as_ref(), effect);
        // Released before the answer, so the caller's next write finds the transaction free.
        drop(txn);
        let service_elapsed = service_started.elapsed();
        let result = storage_event_kind(&event);
        span.record("queue_wait_ms", duration_ms(queue_wait));
        span.record("service_ms", duration_ms(service_elapsed));
        span.record("result", result);
        span.record("path", "read_pool");
        record_storage_call(operation, key_space.as_deref(), queue_wait, service_elapsed);
        slow_calls.observe(operation, key_space.as_deref(), service_elapsed, result);
        compact_slow_scan(
            &store,
            &compactor,
            is_scan,
            key_space.as_deref(),
            service_elapsed,
            &event,
        );
        drop(in_flight);
        let _ = response_tx.send(event);
        clock.idle();
    }
}

/// Sums up the calls that reach the threshold, so a slow disk costs one line per interval and
/// not one per call. The storage thread and the read pools share it.
#[derive(Debug)]
pub(super) struct SlowCalls {
    threshold: Duration,
    seen: Mutex<SlowSummary>,
}

/// The slow calls since the last line, the slowest of them, and when that line was written.
#[derive(Debug, Default, PartialEq)]
pub(super) struct SlowSummary {
    pub(super) calls: u64,
    pub(super) slowest: Duration,
    pub(super) operation: &'static str,
    pub(super) key_space: Option<String>,
    result: &'static str,
    logged_at: Option<Instant>,
}

impl SlowCalls {
    pub(super) fn new(threshold: Duration) -> Self {
        Self {
            threshold,
            seen: Mutex::default(),
        }
    }

    fn observe(
        &self,
        operation: &'static str,
        key_space: Option<&str>,
        service: Duration,
        result: &'static str,
    ) {
        if service < self.threshold {
            return;
        }
        let call = (operation, key_space, result);
        let Some(summary) = self.note(call, service, Instant::now()) else {
            return;
        };
        warn!(
            event = "storage.effect.slow",
            slow_calls = summary.calls,
            slowest_ms = duration_ms(summary.slowest),
            operation = summary.operation,
            key_space = summary.key_space.as_deref().unwrap_or("none"),
            result = summary.result,
            threshold_ms = duration_ms(self.threshold),
            "Slow storage calls since the last report"
        );
    }

    /// Counts one slow call, named by its operation, keyspace and result; the summary to log once
    /// a line is due.
    pub(super) fn note(
        &self,
        (operation, key_space, result): (&'static str, Option<&str>, &'static str),
        service: Duration,
        now: Instant,
    ) -> Option<SlowSummary> {
        let mut seen = self.seen.lock();
        seen.calls += 1;
        if service > seen.slowest {
            seen.slowest = service;
            seen.operation = operation;
            seen.key_space = key_space.map(str::to_string);
            seen.result = result;
        }
        let due = seen
            .logged_at
            .is_none_or(|last| now.saturating_duration_since(last) >= SLOW_LOG_INTERVAL);
        due.then(|| {
            let logged_at = Some(now);
            std::mem::replace(
                &mut *seen,
                SlowSummary {
                    logged_at,
                    ..SlowSummary::default()
                },
            )
        })
    }
}

pub(super) struct SlowQueueAggregator {
    calls: Arc<SlowCalls>,
    queued_count: u64,
    max_queue_wait: Duration,
    last_flush: Option<Instant>,
}

impl Default for SlowQueueAggregator {
    fn default() -> Self {
        Self::new(Arc::new(SlowCalls::new(SLOW_CALL)))
    }
}

impl SlowQueueAggregator {
    pub(super) fn new(calls: Arc<SlowCalls>) -> Self {
        Self {
            calls,
            queued_count: 0,
            max_queue_wait: Duration::ZERO,
            last_flush: None,
        }
    }

    pub(super) fn observe(
        &mut self,
        operation: &'static str,
        key_space: Option<&str>,
        queue_wait: Duration,
        service_elapsed: Duration,
        result: &'static str,
    ) {
        (self.calls).observe(operation, key_space, service_elapsed, result);
        self.observe_member(operation, key_space, queue_wait, service_elapsed);
    }

    /// Counts a member of a group, whose shared commit is one call reported apart from it.
    pub(super) fn observe_member(
        &mut self,
        operation: &'static str,
        key_space: Option<&str>,
        queue_wait: Duration,
        service_elapsed: Duration,
    ) {
        record_storage_call(operation, key_space, queue_wait, service_elapsed);
        let threshold = self.calls.threshold;
        if queue_wait < threshold {
            return;
        }
        self.queued_count += 1;
        self.max_queue_wait = self.max_queue_wait.max(queue_wait);
        let now = Instant::now();
        let due = self
            .last_flush
            .is_none_or(|last| now.duration_since(last) >= QUEUE_LOG_INTERVAL);
        if due {
            warn!(
                event = "storage.queue.backlog",
                slow_queued_effects = self.queued_count,
                max_queue_wait_ms = duration_ms(self.max_queue_wait),
                threshold_ms = duration_ms(threshold),
                "Storage effects waited longer than threshold in queue"
            );
            self.queued_count = 0;
            self.max_queue_wait = Duration::ZERO;
            self.last_flush = Some(now);
        }
    }
}
pub(super) fn iterate_page<R: Readable>(
    reader: &R,
    keyspace: &Keyspace,
    prefix: Option<&ByteView>,
    start: Option<&IterStart>,
    limit: usize,
) -> Result<PageResult, StorageError> {
    let Some(bounds) = page_bounds(prefix, start) else {
        return Ok((Vec::new(), None));
    };
    let rows = reader.range(keyspace, bounds);
    match start {
        Some(IterStart::Before(_)) => collect_page(rows.rev(), limit, guard_row),
        _ => collect_page(rows, limit, guard_row),
    }
}

/// The key bounds of a page under `prefix` from `start`, or `None` when they hold no key; a start
/// outside the prefix begins at its edge. A backward page ends where a forward one begins.
pub(super) fn page_bounds(
    prefix: Option<&ByteView>,
    start: Option<&IterStart>,
) -> Option<KeyBounds> {
    let mut before = None;
    let start = start.and_then(|start| match start {
        IterStart::After(key) => Some(Excluded(key.as_ref().to_vec())),
        IterStart::At(key) => Some(Included(key.as_ref().to_vec())),
        IterStart::Before(key) => {
            before = Some(key.as_ref().to_vec());
            None
        }
    });
    let Some(prefix) = prefix.map(|prefix| prefix.as_ref().to_vec()) else {
        return Some((
            start.unwrap_or(Unbounded),
            before.map_or(Unbounded, Excluded),
        ));
    };
    let ends = prefix_upper_bound(&prefix).into_iter().chain(before);
    let end = ends.min().map_or(Unbounded, Excluded);
    let start = match start {
        Some(Excluded(key) | Included(key)) if key < prefix => Included(prefix),
        Some(bound) => bound,
        None => Included(prefix),
    };
    let empty =
        matches!((&start, &end), (Included(from) | Excluded(from), Excluded(to)) if from >= to);
    (!empty).then_some((start, end))
}

/// The key bounds of `[start, end]`, or `None` when the interval holds no key.
pub(super) fn range_bounds(start: &IterStart, end: &IterEnd) -> Option<KeyBounds> {
    let (from, to) = (start.key().as_ref(), end.key().as_ref());
    let empty = match (start, end) {
        (IterStart::Before(_), _) => true,
        (IterStart::At(_), IterEnd::Through(_)) => from > to,
        _ => from >= to,
    };
    if empty {
        return None;
    }
    let lower = match start {
        IterStart::After(key) | IterStart::Before(key) => Excluded(key.as_ref().to_vec()),
        IterStart::At(key) => Included(key.as_ref().to_vec()),
    };
    let upper = match end {
        IterEnd::Before(key) => Excluded(key.as_ref().to_vec()),
        IterEnd::Through(key) => Included(key.as_ref().to_vec()),
    };
    Some((lower, upper))
}

/// Reads one bounded page of `[start, end]`; only this interval joins a transaction's read set.
pub(super) fn range_page<R: Readable>(
    reader: &R,
    keyspace: &Keyspace,
    start: &IterStart,
    end: &IterEnd,
    budget: (usize, usize),
) -> Result<PageResult, StorageError> {
    match range_bounds(start, end).filter(|_| budget.0 > 0) {
        Some(bounds) => budget_page(reader.range(keyspace, bounds), budget, guard_row),
        None => Ok((Vec::new(), None)),
    }
}

/// Takes at most `limit` rows and, after the first, at most `max_bytes` of keys and values.
/// Only the `peek()` lookahead stays undecoded; a row that exceeds `max_bytes` is decoded to read
/// its size before returning.
pub(super) fn budget_page<T>(
    rows: impl Iterator<Item = T>,
    (limit, max_bytes): (usize, usize),
    mut decode: impl FnMut(T) -> Result<(ByteView, ByteView), StorageError>,
) -> Result<PageResult, StorageError> {
    let mut rows = rows.peekable();
    let mut values: Vec<(ByteView, ByteView)> = Vec::with_capacity(limit.min(1024));
    let mut bytes = 0usize;
    while let Some(row) = rows.next() {
        let (key, value) = decode(row)?;
        bytes = bytes.saturating_add(key.len() + value.len());
        if !values.is_empty() && bytes > max_bytes {
            let last = values.last().map(|(key, _)| key.clone());
            return Ok((values, last));
        }
        values.push((key, value));
        if values.len() == limit || bytes >= max_bytes {
            let last = rows.peek().and(values.last().map(|(key, _)| key.clone()));
            return Ok((values, last));
        }
    }
    Ok((values, None))
}

/// Takes at most `limit` rows; only taken rows pass through `decode`.
pub(super) fn collect_page<T>(
    rows: impl Iterator<Item = T>,
    limit: usize,
    mut decode: impl FnMut(T) -> Result<(ByteView, ByteView), StorageError>,
) -> Result<PageResult, StorageError> {
    let mut rows = rows.peekable();
    let mut values: Vec<(ByteView, ByteView)> = Vec::with_capacity(limit.min(1024));

    while let Some(row) = rows.next() {
        values.push(decode(row)?);

        if values.len() == limit {
            let next_start_after = if rows.peek().is_some() {
                values.last().map(|(k, _)| k.clone())
            } else {
                None
            };
            return Ok((values, next_start_after));
        }
    }

    Ok((values, None))
}

fn guard_row(row: Row) -> Result<(ByteView, ByteView), StorageError> {
    row.into_inner()
        .map_err(|error| StorageError::ReadError(error.to_string()))
}
