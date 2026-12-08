//! Runs the DHT storage transactions: merges, prunes, deadline scans and revision blocks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use aruna_clock::unix_timestamp_secs;
use aruna_core::backoff::capped_backoff;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::{StoragePort, TransactionOwner};
use aruna_core::id::DhtKeyId;
use aruna_core::keyspaces::DHT_KEYSPACE;
use aruna_core::telemetry::duration_ms;
use aruna_core::types::TxnId;
use byteview::ByteView;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, warn};

use super::{IoSender, clock_error};
use crate::dht::constants::{
    DHT_META_KEYSPACE, DHT_REVISION_KEY, INBOUND_STORAGE_BUDGET, KEY_COUNT_KEY, MAX_STORED_KEYS,
    STORAGE_MUTATION_RETRIES, STORAGE_TIMEOUT,
};
use crate::dht::protocol::{DhtIo, DhtIoError, OpId, StorageStage};
use crate::dht::storage::{
    CLEANUP_PAGE_SIZE, DeadlineEntry, DeadlineIndex, DhtClock, MergeError, StoredEntry,
    active_deadline, deadline_key, decode_entries, encode_entries, floor_deadline, merge_entry,
    parse_deadline, retained_entries, row_deadline, validate_entries,
};

// Committed blocks amortize revision I/O; unused values become harmless crash gaps.
pub(super) const REVISION_BLOCK_SIZE: u64 = 64;

pub(super) struct RevisionRequest {
    pub(super) op_id: OpId,
    pub(super) stage: StorageStage,
    pub(super) span: Span,
}

/// Serializes concurrent storage mutations targeting the same DHT key while allowing distinct
/// keys to execute concurrently without contention.
#[derive(Default)]
pub(super) struct KeyLocks {
    locks: parking_lot::Mutex<HashMap<DhtKeyId, Weak<tokio::sync::Mutex<()>>>>,
}

impl KeyLocks {
    pub(super) fn lock_for(&self, key: DhtKeyId) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.locks.lock();
        if let Some(lock) = map.get(&key).and_then(Weak::upgrade) {
            return lock;
        }
        if map.len() >= 256 {
            map.retain(|_, weak| weak.strong_count() > 0);
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        map.insert(key, Arc::downgrade(&lock));
        lock
    }
}

/// Coordinates concurrent DHT storage mutations: per-key serialization for every key and a
/// separate lock for transactions that modify the global `KEY_COUNT_KEY` row.
/// Lock order is strictly `count_lock` before `key_lock`.
#[derive(Default)]
pub(super) struct StorageLocks {
    key_locks: KeyLocks,
    count_lock: tokio::sync::Mutex<()>,
}

impl StorageLocks {
    pub(super) fn lock_for(&self, key: DhtKeyId) -> Arc<tokio::sync::Mutex<()>> {
        self.key_locks.lock_for(key)
    }
}

pub(super) enum StorageMutation {
    Merge {
        entries: Vec<StoredEntry>,
    },
    Prune {
        index: DeadlineIndex,
        entry: DeadlineEntry,
        now_secs: u64,
    },
}

pub(super) enum TransactionFailure {
    Conflict,
    Failed(DhtIoError),
}

enum TxnOutcome {
    Done,
    NeedCountLock,
}

struct ReclaimRow {
    index: DeadlineIndex,
    entry: DeadlineEntry,
    entries: Vec<StoredEntry>,
}

async fn start_storage_txn(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
) -> Result<TransactionOwner, TransactionFailure> {
    let started = Instant::now();
    match tokio::time::timeout(STORAGE_TIMEOUT, storage.start_transaction(false)).await {
        Ok(Ok(owner)) => Ok(owner),
        Ok(Err(error)) => Err(storage_transaction_error(error)),
        Err(error) => {
            warn!(
                event = "dht.storage.timeout",
                op_id,
                stage = ?stage,
                operation = "start",
                duration_ms = duration_ms(started.elapsed()),
                timeout_ms = duration_ms(STORAGE_TIMEOUT),
                error = %error,
                "DHT storage operation timed out"
            );
            Err(TransactionFailure::Failed(DhtIoError::Timeout))
        }
    }
}

pub(super) async fn run_revision_allocator(
    storage: impl Into<Arc<dyn StoragePort>>,
    io_tx: IoSender,
    mut revision_rx: tokio::sync::mpsc::Receiver<RevisionRequest>,
    shutdown: CancellationToken,
) {
    let storage: Arc<dyn StoragePort> = storage.into();
    let mut revisions = None;
    loop {
        let request = tokio::select! {
            _ = shutdown.cancelled() => return,
            request = revision_rx.recv() => {
                let Some(request) = request else {
                    return;
                };
                request
            }
        };
        let RevisionRequest { op_id, stage, span } = request;
        handle_revision_request(&storage, &io_tx, &mut revisions, op_id, stage)
            .instrument(span)
            .await;
    }
}

async fn handle_revision_request(
    storage: &dyn StoragePort,
    io_tx: &IoSender,
    revisions: &mut Option<std::ops::RangeInclusive<u64>>,
    op_id: OpId,
    stage: StorageStage,
) {
    let revision = match revisions.as_mut().and_then(Iterator::next) {
        Some(revision) => Ok(revision),
        None => match reserve_revision_block(storage, op_id, stage).await {
            Ok(block) => {
                *revisions = Some(block);
                revisions.as_mut().and_then(Iterator::next).ok_or_else(|| {
                    DhtIoError::storage("DHT revision allocator returned an empty block")
                })
            }
            Err(error) => Err(error),
        },
    };
    let io = match revision {
        Ok(revision) => DhtIo::StorageRevisionResult {
            op_id,
            stage,
            revision,
        },
        Err(error) => DhtIo::StorageError {
            op_id,
            stage,
            error,
        },
    };
    let _ = io_tx.send(io).await;
}

async fn reserve_revision_block(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
) -> Result<std::ops::RangeInclusive<u64>, DhtIoError> {
    for _ in 0..STORAGE_MUTATION_RETRIES {
        let mut owner = match start_storage_txn(storage, op_id, stage).await {
            Ok(owner) => owner,
            Err(TransactionFailure::Conflict) => continue,
            Err(TransactionFailure::Failed(error)) => return Err(error),
        };
        match reserve_revision_txn(storage, op_id, stage, &mut owner).await {
            Ok(revisions) => return Ok(revisions),
            Err(TransactionFailure::Conflict) => continue,
            Err(TransactionFailure::Failed(error)) => return Err(error),
        }
    }
    Err(DhtIoError::storage(
        "DHT revision block reservation exceeded conflict retry limit",
    ))
}

async fn reserve_revision_txn(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    owner: &mut TransactionOwner,
) -> Result<std::ops::RangeInclusive<u64>, TransactionFailure> {
    let Some(txn_id) = owner.id() else {
        return Err(TransactionFailure::Failed(DhtIoError::storage(
            "DHT transaction owner missing transaction",
        )));
    };
    let read = Effect::Storage(StorageEffect::Read {
        key_space: DHT_META_KEYSPACE,
        key: ByteView::from(DHT_REVISION_KEY),
        txn_id: Some(txn_id),
    });
    let current = match send_storage_effect(storage, read, op_id, stage, "revision_read").await {
        Ok(Event::Storage(StorageEvent::ReadResult { value, .. })) => match decode_counter(value) {
            Ok(current) => current,
            Err(error) => {
                abort_storage_txn(storage, op_id, stage, owner).await;
                return Err(error);
            }
        },
        Ok(Event::Storage(StorageEvent::Error { error })) => {
            abort_storage_txn(storage, op_id, stage, owner).await;
            return Err(storage_transaction_error(error));
        }
        Ok(other) => {
            abort_storage_txn(storage, op_id, stage, owner).await;
            return Err(TransactionFailure::Failed(DhtIoError::storage(format!(
                "unexpected revision read event: {other:?}"
            ))));
        }
        Err(error) => {
            abort_storage_txn(storage, op_id, stage, owner).await;
            return Err(TransactionFailure::Failed(error));
        }
    };
    let Some(first) = current.checked_add(1) else {
        abort_storage_txn(storage, op_id, stage, owner).await;
        return Err(TransactionFailure::Failed(DhtIoError::storage(
            "DHT revision counter exhausted",
        )));
    };
    let last = current.saturating_add(REVISION_BLOCK_SIZE);
    if let Err(error) = write_counter(
        storage,
        op_id,
        stage,
        txn_id,
        DHT_REVISION_KEY,
        last,
        "revision_write",
    )
    .await
    {
        abort_storage_txn(storage, op_id, stage, owner).await;
        return Err(error);
    }
    commit_storage_txn(storage, op_id, stage, owner).await?;
    Ok(first..=last)
}

#[cfg(test)]
pub(super) async fn mutate_storage_entries(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    key: DhtKeyId,
    mutation: &StorageMutation,
) -> Result<(), DhtIoError> {
    mutate_storage_with(storage, op_id, stage, key, mutation, None, None).await
}

pub(super) async fn mutate_storage_checked(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    key: DhtKeyId,
    mutation: &StorageMutation,
    clock: &DhtClock,
    locks: Option<&StorageLocks>,
) -> Result<(), DhtIoError> {
    mutate_storage_with(storage, op_id, stage, key, mutation, Some(clock), locks).await
}

fn conflict_backoff(op_id: OpId, key: DhtKeyId, attempt: usize) -> Duration {
    let attempt = u32::try_from(attempt).unwrap_or(u32::MAX);
    let base = capped_backoff(
        Duration::from_millis(2),
        Duration::from_millis(64),
        attempt,
        0,
    );
    let jitter = (op_id ^ u64::from(key.as_bytes()[0])).wrapping_mul(17) % 7;
    base + Duration::from_millis(jitter)
}

pub(super) async fn mutate_storage_with(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    key: DhtKeyId,
    mutation: &StorageMutation,
    clock: Option<&DhtClock>,
    locks: Option<&StorageLocks>,
) -> Result<(), DhtIoError> {
    let key_lock = locks.map(|locks| locks.lock_for(key));
    let mut need_count_lock = false;
    let mut conflict_attempts = 0usize;
    loop {
        let outcome = {
            // Strict lock order: count_lock before key_lock; both drop before any retry sleep.
            let _count_guard = match (need_count_lock, locks) {
                (true, Some(locks)) => Some(locks.count_lock.lock().await),
                _ => None,
            };
            let _key_guard = match key_lock.as_ref() {
                Some(lock) => Some(lock.lock().await),
                None => None,
            };
            let defer_count_lock = locks.is_some() && _count_guard.is_none();
            match start_storage_txn(storage, op_id, stage).await {
                Ok(mut owner) => match owner.id() {
                    Some(txn_id) => {
                        let request = TxnRequest {
                            storage,
                            op_id,
                            stage,
                            key,
                            mutation,
                            clock,
                        };
                        run_storage_txn(request, txn_id, &mut owner, defer_count_lock).await
                    }
                    None => Err(TransactionFailure::Failed(DhtIoError::storage(
                        "DHT transaction owner missing transaction",
                    ))),
                },
                Err(error) => Err(error),
            }
        };

        match outcome {
            Ok(TxnOutcome::Done) => return Ok(()),
            Ok(TxnOutcome::NeedCountLock) => {
                need_count_lock = true;
            }
            Err(TransactionFailure::Conflict) => {
                conflict_attempts += 1;
                if conflict_attempts >= STORAGE_MUTATION_RETRIES {
                    break;
                }
                tokio::time::sleep(conflict_backoff(op_id, key, conflict_attempts - 1)).await;
            }
            Err(TransactionFailure::Failed(error)) => return Err(error),
        }
    }

    Err(DhtIoError::storage(
        "DHT storage mutation exceeded conflict retry limit",
    ))
}

pub(super) async fn iter_deadlines(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    index: DeadlineIndex,
    limit: usize,
    txn_id: Option<TxnId>,
) -> Result<Vec<DeadlineEntry>, TransactionFailure> {
    let limit = if limit == 0 { CLEANUP_PAGE_SIZE } else { limit };
    loop {
        let effect = Effect::Storage(StorageEffect::Iter {
            key_space: DHT_META_KEYSPACE,
            prefix: Some(ByteView::from(index.prefix())),
            start: None,
            limit,
            txn_id,
        });
        let values = match send_storage_effect(storage, effect, op_id, stage, "deadline_iter").await
        {
            Ok(Event::Storage(StorageEvent::IterResult { values, .. })) => values,
            Ok(Event::Storage(StorageEvent::Error { error })) => {
                return Err(storage_transaction_error(error));
            }
            Ok(other) => {
                return Err(TransactionFailure::Failed(DhtIoError::storage(format!(
                    "unexpected deadline iteration event: {other:?}"
                ))));
            }
            Err(error) => return Err(TransactionFailure::Failed(error)),
        };
        let mut entries = Vec::with_capacity(values.len());
        let mut invalid = Vec::new();
        for (key, _) in values {
            if let Some(entry) = parse_deadline(index, &key) {
                entries.push(entry);
            } else {
                invalid.push((DHT_META_KEYSPACE, key));
            }
        }
        if invalid.is_empty() {
            return Ok(entries);
        }

        warn!(
            index = ?index,
            key_count = invalid.len(),
            "Removing invalid DHT deadline index keys"
        );
        let effect = Effect::Storage(StorageEffect::BatchDelete {
            deletes: invalid,
            txn_id,
        });
        match send_storage_effect(storage, effect, op_id, stage, "deadline_repair").await {
            Ok(Event::Storage(StorageEvent::BatchDeleteResult { .. })) => {}
            Ok(Event::Storage(StorageEvent::Error { error })) => {
                return Err(storage_transaction_error(error));
            }
            Ok(other) => {
                return Err(TransactionFailure::Failed(DhtIoError::storage(format!(
                    "unexpected deadline repair event: {other:?}"
                ))));
            }
            Err(error) => return Err(TransactionFailure::Failed(error)),
        }
        if !entries.is_empty() {
            return Ok(entries);
        }
    }
}

async fn delete_deadline(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    txn_id: TxnId,
    index: DeadlineIndex,
    entry: DeadlineEntry,
) -> Result<(), TransactionFailure> {
    apply_batch_delete(
        storage,
        op_id,
        stage,
        txn_id,
        vec![(
            DHT_META_KEYSPACE,
            ByteView::from(deadline_key(index, entry)),
        )],
    )
    .await
}

async fn find_reclaimable(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    txn_id: TxnId,
    now_secs: u64,
) -> Result<Option<ReclaimRow>, TransactionFailure> {
    let mut remaining = CLEANUP_PAGE_SIZE;
    for index in [DeadlineIndex::Floor, DeadlineIndex::Active] {
        loop {
            if remaining == 0 {
                return Ok(None);
            }
            let Some(entry) = iter_deadlines(storage, op_id, stage, index, 1, Some(txn_id))
                .await?
                .into_iter()
                .next()
            else {
                break;
            };
            if entry.deadline > now_secs {
                break;
            }
            remaining -= 1;

            let read = Effect::Storage(StorageEffect::Read {
                key_space: DHT_KEYSPACE,
                key: ByteView::from(entry.key.as_bytes().as_slice()),
                txn_id: Some(txn_id),
            });
            let value = match send_storage_effect(storage, read, op_id, stage, "reclaim_read").await
            {
                Ok(Event::Storage(StorageEvent::ReadResult { value, .. })) => value,
                Ok(Event::Storage(StorageEvent::Error { error })) => {
                    return Err(storage_transaction_error(error));
                }
                Ok(other) => {
                    return Err(TransactionFailure::Failed(DhtIoError::storage(format!(
                        "unexpected reclaim read event: {other:?}"
                    ))));
                }
                Err(error) => return Err(TransactionFailure::Failed(error)),
            };
            let Some(value) = value else {
                delete_deadline(storage, op_id, stage, txn_id, index, entry).await?;
                continue;
            };
            let entries = match decode_entries(&value) {
                Ok(entries) => entries,
                Err(error) => {
                    warn!(key = %entry.key, error = %error, "Preserving corrupt DHT row during capacity reclaim");
                    delete_deadline(storage, op_id, stage, txn_id, index, entry).await?;
                    continue;
                }
            };
            if let Err(error) = validate_entries(&entry.key, &entries, now_secs) {
                warn!(key = %entry.key, error = %error, "Preserving invalid DHT row during capacity reclaim");
                delete_deadline(storage, op_id, stage, txn_id, index, entry).await?;
                continue;
            }
            let Some((current_index, current_entry)) = row_deadline(entry.key, &entries, now_secs)
            else {
                return Ok(Some(ReclaimRow {
                    index,
                    entry,
                    entries,
                }));
            };
            if current_index == DeadlineIndex::Floor && current_entry.deadline <= now_secs {
                return Ok(Some(ReclaimRow {
                    index,
                    entry,
                    entries,
                }));
            }
            delete_deadline(storage, op_id, stage, txn_id, index, entry).await?;
            apply_batch_write(
                storage,
                op_id,
                stage,
                txn_id,
                vec![(
                    DHT_META_KEYSPACE,
                    ByteView::from(deadline_key(current_index, current_entry)),
                    ByteView::from(Vec::new()),
                )],
            )
            .await?;
        }
    }
    Ok(None)
}

async fn reserve_key_slot(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    txn_id: TxnId,
    index: DeadlineIndex,
    now_secs: u64,
) -> Result<Option<ReclaimRow>, TransactionFailure> {
    let count = read_key_count(storage, op_id, stage, txn_id).await?;
    if count < MAX_STORED_KEYS {
        write_counter(
            storage,
            op_id,
            stage,
            txn_id,
            KEY_COUNT_KEY,
            count + 1,
            "count_write",
        )
        .await?;
        return Ok(None);
    }
    if index == DeadlineIndex::Floor {
        return Err(TransactionFailure::Failed(DhtIoError::StorageFull));
    }

    find_reclaimable(storage, op_id, stage, txn_id, now_secs)
        .await?
        .ok_or(TransactionFailure::Failed(DhtIoError::StorageFull))
        .map(Some)
}

/// One storage mutation of a DHT operation stage, applied in its own transaction.
#[derive(Clone, Copy)]
struct TxnRequest<'a> {
    storage: &'a dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    key: DhtKeyId,
    mutation: &'a StorageMutation,
    clock: Option<&'a DhtClock>,
}

async fn run_storage_txn(
    request: TxnRequest<'_>,
    txn_id: TxnId,
    owner: &mut TransactionOwner,
    defer_count_lock: bool,
) -> Result<TxnOutcome, TransactionFailure> {
    let TxnRequest {
        storage,
        op_id,
        stage,
        key,
        mutation,
        clock,
    } = request;
    let read = Effect::Storage(StorageEffect::Read {
        key_space: DHT_KEYSPACE,
        key: ByteView::from(key.as_bytes().as_slice()),
        txn_id: Some(txn_id),
    });
    let value = match send_storage_effect(storage, read, op_id, stage, "read").await {
        Ok(Event::Storage(StorageEvent::ReadResult { value, .. })) => value,
        Ok(Event::Storage(StorageEvent::Error { error })) => {
            abort_storage_txn(storage, op_id, stage, owner).await;
            return Err(storage_transaction_error(error));
        }
        Ok(other) => {
            abort_storage_txn(storage, op_id, stage, owner).await;
            return Err(TransactionFailure::Failed(DhtIoError::storage(format!(
                "unexpected transactional read event: {other:?}"
            ))));
        }
        Err(error) => {
            abort_storage_txn(storage, op_id, stage, owner).await;
            return Err(TransactionFailure::Failed(error));
        }
    };

    let had_value = value.is_some();
    let (entries, mut preserve_row) = match value {
        Some(value) => match decode_entries(&value) {
            Ok(entries) => (entries, false),
            Err(error) if matches!(mutation, StorageMutation::Prune { .. }) => {
                warn!(key = %key, error = %error, "Preserving corrupt DHT row during cleanup");
                (Vec::new(), true)
            }
            Err(error) => {
                abort_storage_txn(storage, op_id, stage, owner).await;
                return Err(TransactionFailure::Failed(DhtIoError::storage(error)));
            }
        },
        None => (Vec::new(), false),
    };
    let original_entries = entries;
    let now_secs = match clock {
        Some(clock) => match clock.now_secs() {
            Ok(now_secs) => now_secs,
            Err(error) => {
                abort_storage_txn(storage, op_id, stage, owner).await;
                return Err(TransactionFailure::Failed(clock_error(error)));
            }
        },
        None => match mutation {
            StorageMutation::Merge { .. } => unix_timestamp_secs(),
            StorageMutation::Prune { now_secs, .. } => *now_secs,
        },
    };
    let entries = match mutation {
        StorageMutation::Merge { entries, .. } => {
            let merged = if stage == StorageStage::GetRemoteMerge {
                merge_fresh_entries(&key, original_entries.clone(), entries, now_secs)
            } else {
                merge_storage_entries(&key, original_entries.clone(), entries, now_secs)
            };
            match merged {
                Ok(entries) => entries,
                Err(MergeError::Stale) => {
                    abort_storage_txn(storage, op_id, stage, owner).await;
                    return Err(TransactionFailure::Failed(DhtIoError::invalid_request(
                        "record version is stale or conflicting",
                    )));
                }
                Err(MergeError::Capacity) => {
                    abort_storage_txn(storage, op_id, stage, owner).await;
                    return Err(TransactionFailure::Failed(DhtIoError::StorageFull));
                }
                Err(MergeError::Encoding) => {
                    abort_storage_txn(storage, op_id, stage, owner).await;
                    return Err(TransactionFailure::Failed(DhtIoError::storage(
                        "serialize DHT entries failed",
                    )));
                }
                Err(MergeError::Invalid) => {
                    abort_storage_txn(storage, op_id, stage, owner).await;
                    return Err(TransactionFailure::Failed(DhtIoError::storage(
                        "stored DHT record set is invalid",
                    )));
                }
            }
        }
        StorageMutation::Prune { .. } => {
            if let Err(error) = validate_entries(&key, &original_entries, now_secs) {
                warn!(key = %key, error = %error, "Preserving invalid DHT row during cleanup");
                preserve_row = true;
                Vec::new()
            } else {
                retained_entries(original_entries.clone(), now_secs)
            }
        }
    };

    if matches!(mutation, StorageMutation::Merge { .. })
        && had_value
        && !entries.is_empty()
        && entries == original_entries
    {
        abort_storage_txn(storage, op_id, stage, owner).await;
        return Ok(TxnOutcome::Done);
    }

    let mut delete_keys = Vec::with_capacity(3);
    if let StorageMutation::Prune { index, entry, .. } = mutation {
        delete_keys.push(deadline_key(*index, *entry));
    }
    if had_value {
        if let Some(entry) = active_deadline(key, &original_entries) {
            delete_keys.push(deadline_key(DeadlineIndex::Active, entry));
        }
        if let Some(entry) = floor_deadline(key, &original_entries) {
            delete_keys.push(deadline_key(DeadlineIndex::Floor, entry));
        }
    }
    let mut writes = Vec::with_capacity(2);
    let deadline = if entries.is_empty() {
        None
    } else {
        let Some((index, entry)) = row_deadline(key, &entries, now_secs) else {
            abort_storage_txn(storage, op_id, stage, owner).await;
            return Err(TransactionFailure::Failed(DhtIoError::storage(
                "DHT row has no retention deadline",
            )));
        };
        Some((index, entry))
    };
    if let Some((index, entry)) = deadline {
        writes.push((
            DHT_META_KEYSPACE,
            ByteView::from(deadline_key(index, entry)),
            ByteView::from(Vec::new()),
        ));
        if !had_value || entries != original_entries {
            let bytes = match encode_entries(&entries) {
                Ok(bytes) => bytes,
                Err(error) => {
                    abort_storage_txn(storage, op_id, stage, owner).await;
                    return Err(TransactionFailure::Failed(DhtIoError::storage(error)));
                }
            };
            writes.push((
                DHT_KEYSPACE,
                ByteView::from(key.as_bytes().as_slice()),
                ByteView::from(bytes),
            ));
        }
    }

    let inserting_key = !had_value && deadline.is_some();
    let deleting_key = had_value && entries.is_empty() && !preserve_row;
    if defer_count_lock && (inserting_key || deleting_key) {
        abort_storage_txn(storage, op_id, stage, owner).await;
        return Ok(TxnOutcome::NeedCountLock);
    }

    let reclaimed = if let (false, Some((index, _))) = (had_value, deadline) {
        match reserve_key_slot(storage, op_id, stage, txn_id, index, now_secs).await {
            Ok(reclaimed) => reclaimed,
            Err(error) => {
                abort_storage_txn(storage, op_id, stage, owner).await;
                return Err(error);
            }
        }
    } else {
        None
    };
    if deleting_key && let Err(error) = decrement_key_count(storage, op_id, stage, txn_id).await {
        abort_storage_txn(storage, op_id, stage, owner).await;
        return Err(error);
    }

    if let Some(victim) = &reclaimed {
        delete_keys.push(deadline_key(victim.index, victim.entry));
        if let Some(entry) = active_deadline(victim.entry.key, &victim.entries) {
            delete_keys.push(deadline_key(DeadlineIndex::Active, entry));
        }
        if let Some(entry) = floor_deadline(victim.entry.key, &victim.entries) {
            delete_keys.push(deadline_key(DeadlineIndex::Floor, entry));
        }
    }
    delete_keys.sort_unstable();
    delete_keys.dedup();

    let mut deletes = delete_keys
        .into_iter()
        .map(|key| (DHT_META_KEYSPACE, ByteView::from(key)))
        .collect::<Vec<_>>();
    if deleting_key {
        deletes.push((DHT_KEYSPACE, ByteView::from(key.as_bytes().as_slice())));
    }
    if let Some(victim) = reclaimed {
        deletes.push((
            DHT_KEYSPACE,
            ByteView::from(victim.entry.key.as_bytes().as_slice()),
        ));
    }

    if let Err(error) = apply_batch_delete(storage, op_id, stage, txn_id, deletes).await {
        abort_storage_txn(storage, op_id, stage, owner).await;
        return Err(error);
    }
    if let Err(error) = apply_batch_write(storage, op_id, stage, txn_id, writes).await {
        abort_storage_txn(storage, op_id, stage, owner).await;
        return Err(error);
    }

    commit_storage_txn(storage, op_id, stage, owner).await?;
    Ok(TxnOutcome::Done)
}

async fn apply_batch_delete(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    txn_id: TxnId,
    deletes: Vec<(&'static str, ByteView)>,
) -> Result<(), TransactionFailure> {
    if deletes.is_empty() {
        return Ok(());
    }
    let effect = Effect::Storage(StorageEffect::BatchDelete {
        deletes,
        txn_id: Some(txn_id),
    });
    match send_storage_effect(storage, effect, op_id, stage, "index_delete").await {
        Ok(Event::Storage(StorageEvent::BatchDeleteResult { .. })) => Ok(()),
        Ok(Event::Storage(StorageEvent::Error { error })) => Err(storage_transaction_error(error)),
        Ok(other) => Err(TransactionFailure::Failed(DhtIoError::storage(format!(
            "unexpected DHT batch-delete event: {other:?}"
        )))),
        Err(error) => Err(TransactionFailure::Failed(error)),
    }
}

async fn apply_batch_write(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    txn_id: TxnId,
    writes: Vec<(&'static str, ByteView, ByteView)>,
) -> Result<(), TransactionFailure> {
    if writes.is_empty() {
        return Ok(());
    }
    let effect = Effect::Storage(StorageEffect::BatchWrite {
        writes,
        txn_id: Some(txn_id),
    });
    match send_storage_effect(storage, effect, op_id, stage, "index_write").await {
        Ok(Event::Storage(StorageEvent::BatchWriteResult { .. })) => Ok(()),
        Ok(Event::Storage(StorageEvent::Error { error })) => Err(storage_transaction_error(error)),
        Ok(other) => Err(TransactionFailure::Failed(DhtIoError::storage(format!(
            "unexpected DHT batch-write event: {other:?}"
        )))),
        Err(error) => Err(TransactionFailure::Failed(error)),
    }
}

fn merge_storage_entries(
    key: &DhtKeyId,
    original: Vec<StoredEntry>,
    entries: &[StoredEntry],
    now_secs: u64,
) -> Result<Vec<StoredEntry>, MergeError> {
    entries.iter().try_fold(original, |current, entry| {
        merge_entry(key, current, entry.clone(), now_secs)
    })
}

fn merge_fresh_entries(
    key: &DhtKeyId,
    original: Vec<StoredEntry>,
    entries: &[StoredEntry],
    now_secs: u64,
) -> Result<Vec<StoredEntry>, MergeError> {
    let mut current = original;
    for entry in entries {
        match merge_entry(key, current.clone(), entry.clone(), now_secs) {
            Ok(merged) => current = merged,
            // Read-repair drops an entry that lost a concurrent revision race rather
            // than failing the whole write-back; the winning entries still persist.
            Err(MergeError::Stale) => {}
            Err(other) => return Err(other),
        }
    }
    Ok(current)
}

async fn read_key_count(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    txn_id: TxnId,
) -> Result<u64, TransactionFailure> {
    let read = Effect::Storage(StorageEffect::Read {
        key_space: DHT_META_KEYSPACE,
        key: ByteView::from(KEY_COUNT_KEY),
        txn_id: Some(txn_id),
    });
    match send_storage_effect(storage, read, op_id, stage, "count_read").await {
        Ok(Event::Storage(StorageEvent::ReadResult { value, .. })) => decode_counter(value),
        Ok(Event::Storage(StorageEvent::Error { error })) => Err(storage_transaction_error(error)),
        Ok(other) => Err(TransactionFailure::Failed(DhtIoError::storage(format!(
            "unexpected DHT key-count read event: {other:?}"
        )))),
        Err(error) => Err(TransactionFailure::Failed(error)),
    }
}

async fn decrement_key_count(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    txn_id: TxnId,
) -> Result<(), TransactionFailure> {
    let count = read_key_count(storage, op_id, stage, txn_id).await?;
    let next = count.checked_sub(1).ok_or_else(|| {
        TransactionFailure::Failed(DhtIoError::storage("DHT key-count metadata is invalid"))
    })?;
    write_counter(
        storage,
        op_id,
        stage,
        txn_id,
        KEY_COUNT_KEY,
        next,
        "count_write",
    )
    .await
}

pub(super) fn decode_counter(value: Option<ByteView>) -> Result<u64, TransactionFailure> {
    let Some(value) = value else {
        return Ok(0);
    };
    let bytes: [u8; 8] = value.as_ref().try_into().map_err(|_| {
        TransactionFailure::Failed(DhtIoError::storage("invalid DHT metadata counter"))
    })?;
    Ok(u64::from_le_bytes(bytes))
}

async fn write_counter(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    txn_id: TxnId,
    key: &'static [u8],
    value: u64,
    operation: &'static str,
) -> Result<(), TransactionFailure> {
    let write = Effect::Storage(StorageEffect::Write {
        key_space: DHT_META_KEYSPACE,
        key: ByteView::from(key),
        value: ByteView::from(value.to_le_bytes().as_slice()),
        txn_id: Some(txn_id),
    });
    match send_storage_effect(storage, write, op_id, stage, operation).await {
        Ok(Event::Storage(StorageEvent::WriteResult { .. })) => Ok(()),
        Ok(Event::Storage(StorageEvent::Error { error })) => Err(storage_transaction_error(error)),
        Ok(other) => Err(TransactionFailure::Failed(DhtIoError::storage(format!(
            "unexpected DHT metadata write event: {other:?}"
        )))),
        Err(error) => Err(TransactionFailure::Failed(error)),
    }
}

async fn commit_storage_txn(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    owner: &mut TransactionOwner,
) -> Result<(), TransactionFailure> {
    let Some(txn_id) = owner.id() else {
        return Err(TransactionFailure::Failed(DhtIoError::storage(
            "DHT transaction owner missing transaction",
        )));
    };
    let commit = Effect::Storage(StorageEffect::CommitTransaction { txn_id });
    match send_storage_effect(storage, commit, op_id, stage, "commit").await {
        Ok(Event::Storage(StorageEvent::TransactionCommitted {
            txn_id: committed, ..
        })) if committed == txn_id => {
            owner.finish();
            Ok(())
        }
        Ok(Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionConflict,
        })) => {
            owner.finish();
            Err(TransactionFailure::Conflict)
        }
        Ok(Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionNotFound,
        })) => {
            owner.finish();
            Err(TransactionFailure::Failed(DhtIoError::storage(
                StorageError::TransactionNotFound,
            )))
        }
        Ok(Event::Storage(StorageEvent::Error {
            error: StorageError::QueueFull,
        })) => Err(TransactionFailure::Failed(DhtIoError::storage(
            StorageError::QueueFull,
        ))),
        Ok(Event::Storage(StorageEvent::Error { error })) => {
            owner.unknown();
            Err(TransactionFailure::Failed(DhtIoError::storage(error)))
        }
        Ok(other) => {
            owner.unknown();
            Err(TransactionFailure::Failed(DhtIoError::storage(format!(
                "unexpected transaction commit event: {other:?}"
            ))))
        }
        Err(error) => {
            owner.unknown();
            Err(TransactionFailure::Failed(error))
        }
    }
}

async fn abort_storage_txn(
    storage: &dyn StoragePort,
    op_id: OpId,
    stage: StorageStage,
    owner: &mut TransactionOwner,
) {
    let Some(txn_id) = owner.id() else {
        return;
    };
    let abort = Effect::Storage(StorageEffect::AbortTransaction { txn_id });
    match send_storage_effect(storage, abort, op_id, stage, "abort").await {
        Ok(Event::Storage(StorageEvent::TransactionAborted { txn_id: aborted }))
            if aborted == txn_id =>
        {
            owner.finish()
        }
        Ok(Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionNotFound,
        })) => owner.finish(),
        _ => {}
    }
}

fn storage_transaction_error(error: StorageError) -> TransactionFailure {
    if error == StorageError::TransactionConflict {
        TransactionFailure::Conflict
    } else {
        TransactionFailure::Failed(DhtIoError::storage(error))
    }
}

pub(super) async fn send_storage_effect(
    storage: &dyn StoragePort,
    effect: Effect,
    op_id: OpId,
    stage: StorageStage,
    operation: &'static str,
) -> Result<Event, DhtIoError> {
    let Effect::Storage(effect) = effect else {
        return Ok(Event::Storage(StorageEvent::Error {
            error: StorageError::InvalidEffect,
        }));
    };
    let started = Instant::now();
    match tokio::time::timeout(STORAGE_TIMEOUT, storage.send_storage_effect(effect)).await {
        Ok(event) => Ok(event),
        Err(error) => {
            warn!(
                event = "dht.storage.timeout",
                op_id,
                stage = ?stage,
                operation,
                duration_ms = duration_ms(started.elapsed()),
                timeout_ms = duration_ms(STORAGE_TIMEOUT),
                error = %error,
                "DHT storage operation timed out"
            );
            Err(DhtIoError::Timeout)
        }
    }
}

pub(super) async fn run_storage_io<T, F>(stage: StorageStage, future: F) -> Result<T, DhtIoError>
where
    F: std::future::Future<Output = Result<T, DhtIoError>>,
{
    if matches!(
        stage,
        StorageStage::InboundGetRead | StorageStage::InboundPutMerge
    ) {
        tokio::time::timeout(INBOUND_STORAGE_BUDGET, future)
            .await
            .map_err(DhtIoError::from)?
    } else {
        future.await
    }
}
