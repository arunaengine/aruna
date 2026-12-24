//! Tests storage lane admission, shutdown fences, transaction cleanup, reads and metrics.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::handle::StorageHandle;
use super::lifecycle::CACHE_BYTES;
use super::persistence::FjallPersistPolicy;
use super::tests_rebuild::{first_dropped, seal_journal};
use super::worker::FjallStorage;
use aruna_core::effects::{Effect, IterStart, StorageEffect, StoragePriority};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::keyspaces::{BLOB_CLEANUP_KEYSPACE, USAGE_STATS_KEYSPACE};
use aruna_core::persistence::SLOW_CALL;
use aruna_core::structs::storage::usage::{BucketCounters, BucketDelta, UsageCounters, UsageDelta};
use byteview::ByteView;
use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};
use std::future::{Future, poll_fn};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::thread;
use std::time::{Duration, Instant};
use tempfile::tempdir;
use ulid::Ulid;

/// Runs `test` on every durable database this build has.
pub(super) async fn every_kind(test: impl AsyncFn(DatabaseKind)) {
    for kind in DatabaseKind::DURABLE {
        println!("database: {kind}");
        test(*kind).await;
    }
}

/// Storage with buffered commits in `dir` over a database of `kind`.
pub(super) fn open_kind(kind: DatabaseKind, dir: &Path) -> StorageHandle {
    let (path, policy) = (dir.to_str().unwrap(), FjallPersistPolicy::Buffer);
    FjallStorage::open_database(kind, path, policy, CACHE_BYTES, SLOW_CALL).unwrap()
}

/// The database in `dir` for a worker the test drives itself.
pub(super) fn database(kind: DatabaseKind, dir: &Path) -> Database {
    Database::open(kind, dir, OpenOptions::new()).expect("database opens")
}

fn small_handle(capacity: usize) -> (StorageHandle, super::handle::StorageReceivers) {
    let (sender, foreground) = crossfire::mpsc::bounded_blocking(capacity);
    let (bulk_sender, bulk) = crossfire::mpsc::bounded_blocking(capacity);
    let handle = StorageHandle {
        write_async: sender.clone().into_async(),
        bulk_async: bulk_sender.clone().into_async(),
        write_channel: sender,
        bulk_channel: bulk_sender,
        priority: StoragePriority::Foreground,
        metrics: std::sync::Arc::new(super::metrics::StorageMetrics::default()),
        transaction_cleanup: std::sync::Arc::new(parking_lot::Mutex::new(
            std::collections::BTreeMap::new(),
        )),
        transaction_slots: std::sync::Arc::new(tokio::sync::Semaphore::new(
            super::handle::TRANSACTION_SLOTS,
        )),
        worker: std::sync::Arc::new(parking_lot::Mutex::new(None)),
        secret_key: std::sync::Arc::new(std::sync::OnceLock::new()),
        vault_key: std::sync::Arc::new(std::sync::OnceLock::new()),
        database: std::sync::Arc::new(std::sync::OnceLock::new()),
        author_series: 0,
        realm_keys: std::sync::Arc::new(std::sync::OnceLock::new()),
        range_indexes: std::sync::Arc::new(std::sync::OnceLock::new()),
        policies: std::sync::Arc::new(super::policies::PolicyPrograms::default()),
        cache: None,
        staged: None,
        memory: None,
        origin: std::sync::Arc::default(),
    };
    (handle, super::handle::StorageReceivers { foreground, bulk })
}

fn cleanup_write() -> StorageEffect {
    StorageEffect::Write {
        key_space: BLOB_CLEANUP_KEYSPACE,
        key: b"cleanup".to_vec().into(),
        value: b"work".to_vec().into(),
        txn_id: None,
    }
}

#[test]
fn foreground_precedes_bulk() {
    // All four effects are enqueued before the first recv, so lane order is
    // deterministic: the single foreground effect precedes the three bulk.
    let (handle, receivers) = StorageHandle::new();
    let read = |key_space: &'static str| StorageEffect::Read {
        key_space,
        key: b"k".to_vec().into(),
        txn_id: None,
    };
    let mut keep = Vec::new();
    for key_space in ["b1", "b2", "b3"] {
        let effect = read(key_space);
        let (tx, rx) = super::handle::response_channel(super::handle::ResponseToken::empty());
        let span = super::telemetry::storage_effect_span(&effect);
        let in_flight = super::metrics::InFlightGuard::acquire(&handle.metrics);
        assert!(
            handle
                .bulk_channel
                .try_send((effect, tx, span, Instant::now(), in_flight))
                .is_ok(),
            "bulk enqueue"
        );
        keep.push(rx);
    }
    let effect = read("fg");
    let (tx, rx) = super::handle::response_channel(super::handle::ResponseToken::empty());
    let span = super::telemetry::storage_effect_span(&effect);
    let in_flight = super::metrics::InFlightGuard::acquire(&handle.metrics);
    assert!(
        handle
            .write_channel
            .try_send((effect, tx, span, Instant::now(), in_flight))
            .is_ok(),
        "foreground enqueue"
    );
    keep.push(rx);

    let mut lanes = super::worker::LaneScheduler::default();
    let (first, priority) = lanes.next(&receivers).expect("first item");
    assert_eq!(priority, StoragePriority::Foreground);
    assert_eq!(super::worker::effect_keyspace(&first.0), Some("fg"));
    for _ in 0..3 {
        let (_, priority) = lanes.next(&receivers).expect("bulk item");
        assert_eq!(priority, StoragePriority::Bulk);
    }
    drop(keep);
}

#[test]
fn bulk_keeps_share() {
    // Credit each foreground effect so a large batch cannot starve the bulk drain.
    let (handle, receivers) = StorageHandle::new();
    let read = |key_space: &'static str| StorageEffect::Read {
        key_space,
        key: b"k".to_vec().into(),
        txn_id: None,
    };
    let mut keep = Vec::new();
    let mut enqueue = |channel: &super::handle::EffectSender, key_space: &'static str| {
        let effect = read(key_space);
        let (tx, rx) = super::handle::response_channel(super::handle::ResponseToken::empty());
        let span = super::telemetry::storage_effect_span(&effect);
        let in_flight = super::metrics::InFlightGuard::acquire(&handle.metrics);
        assert!(
            channel
                .try_send((effect, tx, span, Instant::now(), in_flight))
                .is_ok(),
            "enqueue {key_space}"
        );
        keep.push(rx);
    };
    let batch = super::worker::MAX_GROUP_COMMIT;
    let expected_bulk = batch / super::worker::FOREGROUND_PER_BULK;
    for _ in 0..batch {
        enqueue(&handle.write_channel, "fg");
    }
    for _ in 0..expected_bulk {
        enqueue(&handle.bulk_channel, "bulk");
    }

    let mut lanes = super::worker::LaneScheduler::default();
    let (_, priority) = lanes.next(&receivers).expect("first item");
    assert_eq!(priority, StoragePriority::Foreground);
    // The actor drains the rest of the foreground queue as one batch.
    lanes.record_foreground(batch);

    let mut bulk_served = 0usize;
    for _ in 0..expected_bulk {
        let (_, priority) = lanes.next(&receivers).expect("item");
        if priority == StoragePriority::Bulk {
            bulk_served += 1;
        }
    }
    assert_eq!(
        bulk_served, expected_bulk,
        "a full foreground batch buys {expected_bulk} bulk slots"
    );
    drop(keep);
}

#[test]
fn abort_routes_foreground() {
    // A saturated bulk lane must not swallow a bulk handle's abort; aborts
    // free resources and always dispatch on the foreground lane.
    let (handle, receivers) = StorageHandle::new();
    let mut keep = Vec::new();
    loop {
        let effect = StorageEffect::Read {
            key_space: "b",
            key: b"k".to_vec().into(),
            txn_id: None,
        };
        let (tx, rx) = super::handle::response_channel(super::handle::ResponseToken::empty());
        let span = super::telemetry::storage_effect_span(&effect);
        let in_flight = super::metrics::InFlightGuard::acquire(&handle.metrics);
        if handle
            .bulk_channel
            .try_send((effect, tx, span, Instant::now(), in_flight))
            .is_err()
        {
            break;
        }
        keep.push(rx);
    }

    let txn_id = Ulid::from_parts(1, 1);
    handle.bulk().enqueue_abort_transaction(txn_id, "test");

    let (effect, ..) = receivers
        .foreground
        .try_recv()
        .expect("abort routed to foreground");
    assert!(matches!(
        effect,
        StorageEffect::AbortTransaction { txn_id: got } if got == txn_id
    ));
    assert!(
        receivers.bulk.try_recv().is_ok(),
        "bulk lane still saturated"
    );
    drop(keep);
}

#[tokio::test]
async fn cleanup_waits_space() {
    let (handle, receivers) = small_handle(1);
    let filler = StorageEffect::Read {
        key_space: "ordinary",
        key: b"filler".to_vec().into(),
        txn_id: None,
    };
    let (filler_tx, _filler_rx) =
        super::handle::response_channel(super::handle::ResponseToken::empty());
    let filler_span = super::telemetry::storage_effect_span(&filler);
    let filler_guard = super::metrics::InFlightGuard::acquire(&handle.metrics);
    handle
        .write_channel
        .try_send((filler, filler_tx, filler_span, Instant::now(), filler_guard))
        .expect("fill queue");

    let receiver = receivers.foreground.into_async();
    let waiter = tokio::spawn({
        let handle = handle.clone();
        async move { handle.send_storage_effect(cleanup_write()).await }
    });
    let (effect, ..) = receiver.recv().await.expect("filler effect");
    assert!(!super::handle::is_cleanup_write(&effect));
    assert!(handle.transaction_cleanup.try_lock().is_some());
    let (effect, response_tx, ..) = receiver.recv().await.expect("cleanup effect");
    assert!(super::handle::is_cleanup_write(&effect));
    assert!(response_tx.send(StorageEvent::WriteResult {
        key: b"cleanup".to_vec().into(),
    }));

    assert!(matches!(
        waiter.await.expect("cleanup sender"),
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

#[tokio::test]
async fn ordinary_write_full() {
    let (handle, receivers) = small_handle(1);
    let filler = StorageEffect::Read {
        key_space: "ordinary",
        key: b"filler".to_vec().into(),
        txn_id: None,
    };
    let (filler_tx, _filler_rx) =
        super::handle::response_channel(super::handle::ResponseToken::empty());
    let filler_span = super::telemetry::storage_effect_span(&filler);
    let filler_guard = super::metrics::InFlightGuard::acquire(&handle.metrics);
    handle
        .write_channel
        .try_send((filler, filler_tx, filler_span, Instant::now(), filler_guard))
        .expect("fill queue");

    let event = handle
        .send_storage_effect(StorageEffect::Write {
            key_space: "ordinary",
            key: b"target".to_vec().into(),
            value: b"value".to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::QueueFull
        })
    ));
    drop(receivers);
}

#[tokio::test]
async fn closed_cleanup_stops() {
    let (handle, receivers) = small_handle(1);
    drop(receivers.foreground);

    let event = handle.send_storage_effect(cleanup_write()).await;

    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::ChannelClosed
        })
    ));
}

#[tokio::test]
async fn bulk_lane_works() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    let bulk = handle.bulk();
    let write = bulk
        .send_storage_effect(StorageEffect::Write {
            key_space: "node_state",
            key: b"k".to_vec().into(),
            value: b"v".to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        write,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    let read = bulk
        .send_storage_effect(StorageEffect::Read {
            key_space: "node_state",
            key: b"k".to_vec().into(),
            txn_id: None,
        })
        .await;
    match read {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(value), ..
        }) => assert_eq!(value.as_ref(), b"v"),
        other => panic!("unexpected storage event: {other:?}"),
    }
}

#[test]
fn bulk_full_rejects() {
    // A saturated bulk read pool rejects with QueueFull instead of running
    // the read inline on the write actor thread.
    let dir = tempdir().unwrap();
    let db = database(DatabaseKind::Fjall, dir.path());
    let (bulk_sender, _bulk_receiver) = crossfire::mpmc::bounded_blocking(1);
    let mut storage = super::worker::FjallStorage {
        store: super::worker::Store::new(db),
        persist_policy: FjallPersistPolicy::default(),
        txns: std::collections::HashMap::new(),
        transaction_cleanup: std::sync::Arc::new(parking_lot::Mutex::new(
            std::collections::BTreeMap::new(),
        )),
        metrics: std::sync::Arc::new(super::metrics::StorageMetrics::default()),
        read_pool: crossfire::mpmc::bounded_blocking(1).0,
        slow_calls: std::sync::Arc::new(super::worker::SlowCalls::new(SLOW_CALL)),
        bulk_read_pool: bulk_sender,
        pool_threads: Vec::new(),
        compactor: crate::compaction::Compactor::idle(),
        deletes: std::collections::HashMap::new(),
        swept: 0,
        commits: 0,
        txn_deletes: std::collections::HashMap::new(),
        txn_usage: std::collections::HashMap::new(),
        txn_parts: std::collections::HashMap::new(),
        failed_txns: std::collections::HashMap::new(),
        config_txns: std::collections::HashSet::new(),
        usage_shadow: std::collections::HashSet::new(),
        usage_views: std::collections::HashSet::new(),
        txn_rows: std::collections::HashMap::new(),
        cache: Default::default(),
    };
    let metrics = std::sync::Arc::new(super::metrics::StorageMetrics::default());
    let read_effect = || StorageEffect::Read {
        key_space: "node_state",
        key: b"missing".to_vec().into(),
        txn_id: None,
    };

    let filler = read_effect();
    let span = super::telemetry::storage_effect_span(&filler);
    let guard = super::metrics::InFlightGuard::acquire(&metrics);
    let (filler_tx, _filler_rx) =
        super::handle::response_channel(super::handle::ResponseToken::empty());
    assert!(
        storage
            .bulk_read_pool
            .try_send(((filler, filler_tx, span, Instant::now(), guard), None))
            .is_ok(),
        "saturate bulk read pool"
    );

    let target = read_effect();
    let span = super::telemetry::storage_effect_span(&target);
    let guard = super::metrics::InFlightGuard::acquire(&metrics);
    let (target_tx, mut target_rx) =
        super::handle::response_channel(super::handle::ResponseToken::empty());
    let mut slow = super::worker::SlowQueueAggregator::default();
    storage.forward_read(
        ((target, target_tx, span, Instant::now(), guard), None),
        StoragePriority::Bulk,
        &mut slow,
    );

    match target_rx.try_recv() {
        Ok((
            StorageEvent::Error {
                error: StorageError::QueueFull,
            },
            _,
        )) => {}
        other => panic!("expected QueueFull rejection, got {other:?}"),
    }
}

pub(super) fn assert_write_result(event: Event, expected_key: &[u8]) {
    match event {
        Event::Storage(StorageEvent::WriteResult { key }) => {
            assert_eq!(key.as_ref(), expected_key);
        }
        other => panic!("unexpected storage event: {other:?}"),
    }
}

fn assert_batch_write(event: Event, expected: &[(&str, &[u8])]) {
    match event {
        Event::Storage(StorageEvent::BatchWriteResult { entries }) => {
            let actual = entries
                .iter()
                .map(|(key_space, key)| (*key_space, key.as_ref()))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
        }
        other => panic!("unexpected storage event: {other:?}"),
    }
}

fn assert_batch_delete(event: Event, expected: &[(&str, &[u8])]) {
    match event {
        Event::Storage(StorageEvent::BatchDeleteResult { entries }) => {
            let actual = entries
                .iter()
                .map(|(key_space, key)| (*key_space, key.as_ref()))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
        }
        other => panic!("unexpected storage event: {other:?}"),
    }
}

pub(super) fn assert_read_result(event: Event, expected_key: &[u8], expected_value: &[u8]) {
    match event {
        Event::Storage(StorageEvent::ReadResult {
            key,
            value: Some(value),
        }) => {
            assert_eq!(key.as_ref(), expected_key);
            assert_eq!(value.as_ref(), expected_value);
        }
        other => panic!("unexpected storage event: {other:?}"),
    }
}

#[test]
fn policy_defaults_buffer() {
    assert_eq!(FjallPersistPolicy::default(), FjallPersistPolicy::Buffer);
    assert_eq!(FjallPersistPolicy::default().label(), "buffer");
}

#[test]
fn policy_accepts_values() {
    assert_eq!(
        "sync_all".parse::<FjallPersistPolicy>().unwrap(),
        FjallPersistPolicy::SyncAll
    );
    assert_eq!(
        "buffer".parse::<FjallPersistPolicy>().unwrap(),
        FjallPersistPolicy::Buffer
    );
}

#[test]
fn policy_rejects_invalid() {
    assert!("always".parse::<FjallPersistPolicy>().is_err());
    assert!("sync".parse::<FjallPersistPolicy>().is_err());
    assert!("sync-all".parse::<FjallPersistPolicy>().is_err());
    assert!("syncall".parse::<FjallPersistPolicy>().is_err());
    assert!("buffered".parse::<FjallPersistPolicy>().is_err());
}

#[tokio::test]
async fn open_accepts_sync() {
    let dir = tempdir().expect("temp dir");
    let handle = FjallStorage::open_with_policy(
        dir.path().to_str().expect("utf-8 path"),
        FjallPersistPolicy::SyncAll,
    )
    .expect("storage opens");

    assert_write_result(
        handle
            .send_effect(Effect::Storage(StorageEffect::Write {
                key_space: "persist_policy",
                key: b"key".to_vec().into(),
                value: b"value".to_vec().into(),
                txn_id: None,
            }))
            .await,
        b"key",
    );
}

#[tokio::test]
async fn sync_effect_succeeds() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    let event = handle.send_storage_effect(StorageEffect::SyncAll).await;

    assert!(matches!(
        event,
        Event::Storage(StorageEvent::SyncAllFinished)
    ));
}

#[tokio::test]
async fn cancelled_stays_counted() {
    let (handle, receivers) = StorageHandle::new();
    let receiver = receivers.foreground;
    let mut probe = Box::pin(handle.send_storage_effect(StorageEffect::Read {
        key_space: "node_state",
        key: b"node_state".to_vec().into(),
        txn_id: None,
    }));

    // No worker consumes the effect, so the external timeout fires and the
    // probe future is dropped mid-await, as in a readiness probe timeout.
    let timed_out =
        tokio::time::timeout(std::time::Duration::from_millis(50), probe.as_mut()).await;
    assert!(timed_out.is_err());
    assert_eq!(handle.in_flight(), 1);

    drop(probe);
    assert_eq!(handle.in_flight(), 1);

    let queued = receiver.recv().expect("cancelled effect remains queued");
    assert_eq!(handle.in_flight(), 1);
    drop(queued);
    assert_eq!(handle.in_flight(), 0);
}

#[tokio::test]
async fn failed_enqueue_balances() {
    let (handle, receivers) = StorageHandle::new();
    let receiver = receivers.foreground;
    drop(receiver);

    let event = handle
        .send_storage_effect(StorageEffect::Read {
            key_space: "node_state",
            key: b"node_state".to_vec().into(),
            txn_id: None,
        })
        .await;

    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::ChannelClosed
        })
    ));
    assert_eq!(handle.in_flight(), 0);
}

// The handle knows the series of the node from the row that a restore wrote before the start.
#[tokio::test]
async fn opening_reads_series() {
    every_kind(async |kind| {
        let dir = tempdir().expect("temp dir");
        for series in [0, 7u32] {
            let db = database(kind, dir.path());
            let (space, key) = aruna_core::node::state::author_series_row();
            let options = commonstorage::KeyspaceOptions::default();
            let rows = db.keyspace(space, options).unwrap();
            let mut txn = db.transaction().unwrap();
            if series > 0 {
                txn.insert(&rows, key.to_vec(), series.to_be_bytes().to_vec());
            }
            txn.commit().unwrap();
            // An open keyspace keeps the database locked.
            drop((rows, db));
            let handle = open_kind(kind, dir.path());
            assert_eq!(handle.author_series(), series);
            handle.close().await;
        }
    })
    .await;
}

#[test]
fn worker_exit_latches() {
    let dir = tempdir().expect("temp dir");
    let handle =
        FjallStorage::open(dir.path().to_str().expect("utf-8 path")).expect("storage opens");
    let StorageHandle {
        write_channel,
        bulk_channel,
        write_async,
        bulk_async,
        priority: _,
        metrics,
        transaction_cleanup: _,
        transaction_slots: _,
        worker: _,
        secret_key: _,
        vault_key: _,
        database: _,
        author_series: _,
        realm_keys: _,
        range_indexes: _,
        policies: _,
        cache: _,
        staged: _,
        memory: _,
        origin: _,
    } = handle;

    assert!(!metrics.channel_closed.load(Ordering::Relaxed));
    drop(write_channel);
    drop(bulk_channel);
    drop(write_async);
    drop(bulk_async);

    let deadline = Instant::now() + Duration::from_secs(5);
    while !metrics.channel_closed.load(Ordering::Relaxed) && Instant::now() < deadline {
        thread::yield_now();
    }

    assert!(metrics.channel_closed.load(Ordering::Relaxed));
}

// The close is the write-after-sync barrier: a leaked child that survives the
// drain gets an error instead of committing behind the final sync.
#[tokio::test]
async fn close_rejects_writes() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    handle.close_writes();

    let event = handle
        .send_storage_effect(StorageEffect::Write {
            key_space: "closed",
            key: b"key".to_vec().into(),
            value: b"value".to_vec().into(),
            txn_id: None,
        })
        .await;

    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
    assert_eq!(handle.rejected_writes(), 1);
    assert!(handle.snapshot_metrics().closed);
}

// Shutdown still has to read and fsync after the barrier is up.
#[tokio::test]
async fn read_sync_allowed() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    handle
        .send_storage_effect(StorageEffect::Write {
            key_space: "closed",
            key: b"key".to_vec().into(),
            value: b"value".to_vec().into(),
            txn_id: None,
        })
        .await;
    handle.close_writes();

    let read = handle
        .send_storage_effect(StorageEffect::Read {
            key_space: "closed",
            key: b"key".to_vec().into(),
            txn_id: None,
        })
        .await;

    assert!(matches!(
        read,
        Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
    ));
    assert!(handle.sync_all().await.is_ok());
    assert_eq!(handle.rejected_writes(), 0);
}

// The close only blocks later dispatches, so a mutation already queued on the
// bulk lane must be waited out before the final sync.
#[tokio::test]
async fn drain_waits_accepted() {
    let (handle, receivers) = small_handle(4);
    let bulk = handle.bulk();
    let mut queued = Box::pin(bulk.send_storage_effect(StorageEffect::Write {
        key_space: "bulk",
        key: b"key".to_vec().into(),
        value: b"value".to_vec().into(),
        txn_id: None,
    }));
    let queued_state = poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx))).await;
    assert!(queued_state.is_pending());
    assert_eq!(handle.in_flight(), 1);
    handle.close_writes();

    let accepted = receivers.bulk.recv().expect("effect stays queued");
    let mut drain = Box::pin(handle.drain_accepted(Duration::from_secs(30)));
    let drain_state = poll_fn(|cx| Poll::Ready(drain.as_mut().poll(cx))).await;
    assert!(drain_state.is_pending());
    drop(accepted);
    drop(queued);

    assert!(drain.await);
    assert_eq!(handle.in_flight(), 0);
}

#[tokio::test]
async fn write_txn_rejected() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    handle.close_writes();

    let write_txn = handle
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await;
    let read_txn = handle
        .send_storage_effect(StorageEffect::StartTransaction { read: true })
        .await;

    assert!(matches!(
        write_txn,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
    assert!(matches!(
        read_txn,
        Event::Storage(StorageEvent::TransactionStarted { .. })
    ));
}

/// Worker sharing the handle's channels, cleanup map and fence, driven by
/// the test thread so effect order is exact.
pub(super) fn worker(dir: &tempfile::TempDir, handle: &StorageHandle) -> FjallStorage {
    worker_on(DatabaseKind::Fjall, dir, handle)
}

/// Like [`worker`] over a database of `kind`.
pub(super) fn worker_on(
    kind: DatabaseKind,
    dir: &tempfile::TempDir,
    handle: &StorageHandle,
) -> FjallStorage {
    FjallStorage::new(
        super::worker::Store::new(database(kind, dir.path())),
        FjallPersistPolicy::default(),
        handle,
        super::lifecycle::SLOW_CALL,
        (
            super::worker::READ_POOL_THREADS,
            super::worker::BULK_POOL_THREADS,
        ),
    )
}

fn keyed_write(key: &str) -> StorageEffect {
    StorageEffect::Write {
        key_space: "fenced",
        key: key.as_bytes().to_vec().into(),
        value: b"value".to_vec().into(),
        txn_id: None,
    }
}

fn keyed_read(key: &str) -> StorageEffect {
    StorageEffect::Read {
        key_space: "fenced",
        key: key.as_bytes().to_vec().into(),
        txn_id: None,
    }
}

fn serve_next(storage: &mut FjallStorage, receiver: &super::handle::EffectReceiver) {
    let item = receiver.recv().expect("effect stays queued");
    storage.process_single(item, &mut super::worker::SlowQueueAggregator::default());
}

/// Polls a dispatch once: the effect is enqueued and still awaiting a reply.
pub(super) async fn poll_queued<F: Future>(future: &mut std::pin::Pin<Box<F>>) {
    assert!(
        poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx)))
            .await
            .is_pending(),
        "effect should stay queued"
    );
}

// The single-threaded actor finishes the mutation it already started, then
// syncs; a mutation still queued when the fence lands never starts.
#[tokio::test]
async fn active_precedes_sync() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let mut active = Box::pin(handle.send_storage_effect(keyed_write("active")));
    poll_queued(&mut active).await;
    let mut queued = Box::pin(handle.send_storage_effect(keyed_write("queued")));
    poll_queued(&mut queued).await;
    let mut sync = Box::pin(handle.sync_all());
    poll_queued(&mut sync).await;

    serve_next(&mut storage, &receivers.foreground);
    handle.fence_mutations();
    serve_next(&mut storage, &receivers.foreground);
    serve_next(&mut storage, &receivers.foreground);

    assert!(matches!(
        active.await,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    assert!(matches!(
        queued.await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
    assert!(sync.await.is_ok());
    let mut committed = Box::pin(handle.send_storage_effect(keyed_read("active")));
    poll_queued(&mut committed).await;
    let mut rejected = Box::pin(handle.send_storage_effect(keyed_read("queued")));
    poll_queued(&mut rejected).await;
    serve_next(&mut storage, &receivers.foreground);
    serve_next(&mut storage, &receivers.foreground);
    assert!(matches!(
        committed.await,
        Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
    ));
    assert!(matches!(
        rejected.await,
        Event::Storage(StorageEvent::ReadResult { value: None, .. })
    ));
}

// The lane hole this fence closes: bulk work queued before the close must not
// commit once the drain gave up on it.
#[tokio::test]
async fn fence_blocks_bulk() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let bulk = handle.bulk();
    let mut queued = Box::pin(bulk.send_storage_effect(keyed_write("bulk")));
    poll_queued(&mut queued).await;

    handle.close_writes();
    handle.fence_mutations();
    serve_next(&mut storage, &receivers.bulk);

    assert!(matches!(
        queued.await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
    assert_eq!(handle.rejected_writes(), 1);
    let mut absent = Box::pin(handle.send_storage_effect(keyed_read("bulk")));
    poll_queued(&mut absent).await;
    serve_next(&mut storage, &receivers.foreground);
    assert!(matches!(
        absent.await,
        Event::Storage(StorageEvent::ReadResult { value: None, .. })
    ));
}

// A fenced transactional write and a fenced queued commit both leave the
// transaction rolled back and its cleanup entry retired.
#[tokio::test]
async fn fence_aborts_txns() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let open_txn = started_txn(&handle, &receivers, &mut storage).await;
    let commit_txn = started_txn(&handle, &receivers, &mut storage).await;
    let mut staged = Box::pin(handle.send_storage_effect(StorageEffect::Write {
        key_space: "fenced",
        key: b"staged".to_vec().into(),
        value: b"value".to_vec().into(),
        txn_id: Some(commit_txn),
    }));
    poll_queued(&mut staged).await;
    serve_next(&mut storage, &receivers.foreground);
    assert!(matches!(
        staged.await,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    assert_eq!(handle.pending_transactions(), 2);

    let mut fenced_write = Box::pin(handle.send_storage_effect(StorageEffect::Write {
        key_space: "fenced",
        key: b"late".to_vec().into(),
        value: b"value".to_vec().into(),
        txn_id: Some(open_txn),
    }));
    poll_queued(&mut fenced_write).await;
    let mut fenced_commit = Box::pin(
        handle.send_storage_effect(StorageEffect::CommitTransaction { txn_id: commit_txn }),
    );
    poll_queued(&mut fenced_commit).await;
    handle.fence_mutations();
    serve_next(&mut storage, &receivers.foreground);
    serve_next(&mut storage, &receivers.foreground);

    assert!(matches!(
        fenced_write.await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
    assert!(matches!(
        fenced_commit.await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
    assert!(storage.txns.is_empty());
    assert_eq!(handle.pending_transactions(), 0);
    assert!(!handle.commit_unknown(commit_txn));
    let mut staged_read = Box::pin(handle.send_storage_effect(keyed_read("staged")));
    poll_queued(&mut staged_read).await;
    serve_next(&mut storage, &receivers.foreground);
    assert!(matches!(
        staged_read.await,
        Event::Storage(StorageEvent::ReadResult { value: None, .. })
    ));
}

async fn started_txn(
    handle: &StorageHandle,
    receivers: &super::handle::StorageReceivers,
    storage: &mut FjallStorage,
) -> Ulid {
    let mut started =
        Box::pin(handle.send_storage_effect(StorageEffect::StartTransaction { read: false }));
    poll_queued(&mut started).await;
    serve_next(storage, &receivers.foreground);
    match started.await {
        Event::Storage(StorageEvent::TransactionStarted { txn_id }) => txn_id,
        other => panic!("unexpected storage event: {other:?}"),
    }
}

// A commit that ran into the time limit still waits in the queue. Nothing commits ahead of it, and
// in its turn it ends the transaction, whose caller cleaned up long ago.
#[tokio::test(start_paused = true)]
async fn retry_keeps_order() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let txn_id = started_txn(&handle, &receivers, &mut storage).await;
    let mut staged = Box::pin(handle.send_storage_effect(StorageEffect::Write {
        key_space: "fenced",
        key: b"staged".to_vec().into(),
        value: b"value".to_vec().into(),
        txn_id: Some(txn_id),
    }));
    // No reply before the worker applies the write, so the owner cannot commit ahead of it.
    poll_queued(&mut staged).await;
    serve_next(&mut storage, &receivers.foreground);
    assert!(matches!(
        staged.await,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));

    let mut blocker = Box::pin(handle.send_storage_effect(keyed_write("blocker")));
    poll_queued(&mut blocker).await;
    // The request timeout elapses on paused time while this thread serves nothing.
    assert!(matches!(
        handle
            .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
            .await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::RolledBack(_)
        })
    ));
    assert!(!handle.commit_unknown(txn_id));
    assert_eq!(handle.in_flight(), 2, "blocker and commit stay queued");

    serve_next(&mut storage, &receivers.foreground);
    assert_eq!(
        storage.txns.len(),
        1,
        "nothing commits ahead of the original"
    );
    assert_eq!(handle.pending_transactions(), 1);
    assert_eq!(handle.in_flight(), 1, "original commit is still queued");
    serve_next(&mut storage, &receivers.foreground);
    assert!(storage.txns.is_empty());
    assert_eq!(handle.in_flight(), 0);
    assert_eq!(handle.pending_transactions(), 0);
    assert!(matches!(
        blocker.await,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    let mut read = Box::pin(handle.send_storage_effect(keyed_read("staged")));
    poll_queued(&mut read).await;
    serve_next(&mut storage, &receivers.foreground);
    assert!(matches!(
        read.await,
        Event::Storage(StorageEvent::ReadResult { value: None, .. })
    ));
}

// A cleanup write that wins channel capacity after the fence is rejected by
// the worker gate rather than committing behind the final fsync.
#[tokio::test]
async fn deferred_respects_fence() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = small_handle(1);
    let mut storage = worker(&dir, &handle);
    let filler = keyed_read("filler");
    let (filler_tx, _filler_rx) =
        super::handle::response_channel(super::handle::ResponseToken::empty());
    let filler_span = super::telemetry::storage_effect_span(&filler);
    let filler_guard = super::metrics::InFlightGuard::acquire(&handle.metrics);
    handle
        .write_channel
        .try_send((filler, filler_tx, filler_span, Instant::now(), filler_guard))
        .expect("fill queue");
    let waiter = tokio::spawn({
        let handle = handle.clone();
        async move { handle.send_storage_effect(cleanup_write()).await }
    });
    // Two accepted effects means the cleanup write is parked on capacity.
    while handle.in_flight() < 2 {
        tokio::task::yield_now().await;
    }

    let receiver = receivers.foreground.into_async();
    drop(receiver.recv().await.expect("filler effect"));
    let item = receiver.recv().await.expect("cleanup effect");
    assert!(super::handle::is_cleanup_write(&item.0));
    handle.fence_mutations();
    storage.process_single(item, &mut super::worker::SlowQueueAggregator::default());

    assert!(matches!(
        waiter.await.expect("cleanup sender"),
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
}

#[tokio::test]
async fn sync_surfaces_errors() {
    let (handle, receivers) = StorageHandle::new();
    let receiver = receivers.foreground;
    thread::spawn(move || {
        let (effect, response_tx, _span, _enqueued_at, _in_flight) =
            receiver.recv().expect("sync_all effect should arrive");
        assert!(matches!(effect, StorageEffect::SyncAll));
        let _ = response_tx.send(StorageEvent::Error {
            error: StorageError::PersistError("boom".to_string()),
        });
    });

    let error = handle.sync_all().await.expect_err("sync_all should fail");

    assert_eq!(error, StorageError::PersistError("boom".to_string()));
    assert_eq!(handle.get_errors(), 1);
}

pub(super) async fn start_write_transaction(handle: &StorageHandle) -> Ulid {
    handle.begin_write().await
}

#[tokio::test]
async fn owner_aborts_drop() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    let owner = handle.start_transaction(true).await.unwrap();
    let txn_id = owner.id().unwrap();
    drop(owner);

    assert!(matches!(
        handle
            .send_storage_effect(StorageEffect::AbortTransaction { txn_id })
            .await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionNotFound
        })
    ));
    assert_eq!(handle.pending_transactions(), 0);
}

#[tokio::test]
async fn abort_fence() {
    let (handle, _receivers) = StorageHandle::new();
    let txn_id = Ulid::from_parts(1, 1);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::CommitUnknown,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    assert!(handle.retain_transaction(txn_id, true));

    assert!(matches!(
        handle
            .send_storage_effect(StorageEffect::AbortTransaction { txn_id })
            .await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionConflict
        })
    ));
    assert!(handle.commit_unknown(txn_id));
}

#[test]
fn unknown_open_keeps() {
    let (handle, receivers) = StorageHandle::new();
    let txn_id = Ulid::from_parts(1, 5);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Open,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    let mut owner = super::owner::TransactionOwner::new(std::sync::Arc::new(handle), txn_id);

    owner.unknown();
    assert_eq!(owner.id(), Some(txn_id));
    drop(owner);

    let (effect, ..) = receivers
        .foreground
        .try_recv()
        .expect("owner drop should enqueue abort");
    assert!(matches!(
        effect,
        StorageEffect::AbortTransaction { txn_id: got } if got == txn_id
    ));
}

#[tokio::test]
async fn disconnected_clears_open() {
    let (handle, receivers) = StorageHandle::new();
    drop(receivers);
    let txn_id = Ulid::from_parts(1, 2);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Open,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );

    assert!(matches!(
        handle
            .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
            .await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::ChannelClosed
        })
    ));
    assert_eq!(handle.pending_transactions(), 0);
}

#[test]
fn delivery_aborts_start() {
    // Delivery can fail after the actor's liveness precheck.
    let (handle, receivers) = StorageHandle::new();
    let txn_id = Ulid::from_parts(1, 3);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Open,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    let effect = StorageEffect::StartTransaction { read: true };
    let token = super::handle::ResponseToken::new(&handle, &effect);
    let (response_tx, response_rx) = super::handle::response_channel(token);
    assert!(!response_tx.is_closed());
    drop(response_rx);

    super::worker::FjallStorage::deliver_response(
        response_tx,
        StorageEvent::TransactionStarted { txn_id },
        "start_transaction",
        "transaction_started",
    );

    let (effect, ..) = receivers
        .foreground
        .try_recv()
        .expect("delivery failure should enqueue abort");
    assert!(matches!(
        effect,
        StorageEffect::AbortTransaction { txn_id: got } if got == txn_id
    ));
    assert!(matches!(
        handle.transaction_cleanup.lock().get(&txn_id),
        Some(super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Abort,
            ..
        })
    ));
}

#[test]
fn delivery_finishes_commit() {
    let (handle, _receivers) = StorageHandle::new();
    let txn_id = Ulid::from_parts(1, 4);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::CommitQueued,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    let effect = StorageEffect::CommitTransaction { txn_id };
    let token = super::handle::ResponseToken::new(&handle, &effect);
    let (response_tx, response_rx) = super::handle::response_channel(token);
    drop(response_rx);

    super::worker::FjallStorage::deliver_response(
        response_tx,
        StorageEvent::TransactionCommitted {
            txn_id,
            sequence: 1,
        },
        "commit_transaction",
        "transaction_committed",
    );

    assert!(handle.transaction_cleanup.lock().is_empty());
}

#[test]
fn token_aborts_write() {
    let (handle, receivers) = StorageHandle::new();
    let txn_id = Ulid::from_parts(1, 6);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Open,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    let effect = StorageEffect::Write {
        key_space: "token",
        key: b"key".to_vec().into(),
        value: b"value".to_vec().into(),
        txn_id: Some(txn_id),
    };

    drop(super::handle::ResponseToken::new(&handle, &effect));

    let (effect, ..) = receivers
        .foreground
        .try_recv()
        .expect("dropped write should enqueue abort");
    assert!(matches!(
        effect,
        StorageEffect::AbortTransaction { txn_id: got } if got == txn_id
    ));
}

#[test]
fn commit_aborts_open() {
    let (handle, receivers) = StorageHandle::new();
    let txn_id = Ulid::from_parts(1, 7);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Open,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    let effect = StorageEffect::CommitTransaction { txn_id };

    drop(super::handle::ResponseToken::new(&handle, &effect));

    let (effect, ..) = receivers
        .foreground
        .try_recv()
        .expect("unaccepted commit should enqueue abort");
    assert!(matches!(
        effect,
        StorageEffect::AbortTransaction { txn_id: got } if got == txn_id
    ));
}

#[test]
fn duplicate_commit_safe() {
    let txn_id = Ulid::from_parts(2, 2);
    let mut pending = std::collections::BTreeMap::new();
    pending.insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::CommitUnknown,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );

    assert!(
        super::handle::reserve_cleanup(
            &mut pending,
            txn_id,
            super::handle::CleanupKind::CommitQueued
        )
        .is_err()
    );
    assert!(matches!(
        pending.get(&txn_id).map(|entry| entry.kind),
        Some(super::handle::CleanupKind::CommitUnknown)
    ));
}

#[test]
fn cleanup_cap_distinct() {
    // Capacity exhaustion is not a conflict, so retry loops must not spin on it.
    let mut pending = std::collections::BTreeMap::new();
    for index in 0..super::handle::MAX_TRANSACTION_CLEANUP {
        pending.insert(
            Ulid::from_parts(index as u64, 0),
            super::handle::CleanupEntry {
                kind: super::handle::CleanupKind::Open,
                attempts: 0,
                queued: false,
                slot: None,
            },
        );
    }

    assert!(matches!(
        super::handle::reserve_cleanup(
            &mut pending,
            Ulid::from_parts(u64::MAX, 0),
            super::handle::CleanupKind::Abort,
        ),
        Err(StorageError::CleanupCapacity)
    ));
}

#[test]
fn unknown_commit_runs() {
    let dir = tempdir().unwrap();
    let db = database(DatabaseKind::Fjall, dir.path());
    let txn_id = Ulid::from_parts(3, 3);
    let txn = db.transaction().unwrap();
    let transaction_cleanup =
        std::sync::Arc::new(parking_lot::Mutex::new(std::collections::BTreeMap::new()));
    transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::CommitUnknown,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    let mut storage = super::worker::FjallStorage {
        store: super::worker::Store::new(db),
        persist_policy: FjallPersistPolicy::default(),
        txns: std::collections::HashMap::from([(
            txn_id,
            super::worker::Txn::Write(std::sync::Arc::new(txn)),
        )]),
        transaction_cleanup,
        metrics: std::sync::Arc::new(super::metrics::StorageMetrics::default()),
        read_pool: crossfire::mpmc::bounded_blocking(1).0,
        slow_calls: std::sync::Arc::new(super::worker::SlowCalls::new(SLOW_CALL)),
        bulk_read_pool: crossfire::mpmc::bounded_blocking(1).0,
        pool_threads: Vec::new(),
        compactor: crate::compaction::Compactor::idle(),
        deletes: std::collections::HashMap::new(),
        swept: 0,
        commits: 0,
        txn_deletes: std::collections::HashMap::new(),
        txn_usage: std::collections::HashMap::new(),
        txn_parts: std::collections::HashMap::new(),
        failed_txns: std::collections::HashMap::new(),
        config_txns: std::collections::HashSet::new(),
        usage_shadow: std::collections::HashSet::new(),
        usage_views: std::collections::HashSet::new(),
        txn_rows: std::collections::HashMap::new(),
        cache: Default::default(),
    };

    let event = storage.commit_transaction(txn_id);
    assert!(matches!(
        &event,
        StorageEvent::TransactionCommitted {
            txn_id: committed,
            sequence: 1,
        } if *committed == txn_id
    ));
    assert!(storage.txns.is_empty());
    assert!(storage.observe_cleanup(
        Some((txn_id, super::handle::CleanupKind::CommitQueued)),
        &event
    ));
    super::handle::finish_cleanup(&storage.transaction_cleanup, txn_id);
    assert!(storage.transaction_cleanup.lock().is_empty());
}

#[test]
fn unknown_commit_retires() {
    // A re-commit whose transaction is gone can never progress, so it must
    // count toward the bound instead of holding a cleanup slot forever.
    let dir = tempdir().unwrap();
    let db = database(DatabaseKind::Fjall, dir.path());
    let txn_id = Ulid::from_parts(3, 5);
    let transaction_cleanup =
        std::sync::Arc::new(parking_lot::Mutex::new(std::collections::BTreeMap::new()));
    transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::CommitUnknown,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    let mut storage = super::worker::FjallStorage {
        store: super::worker::Store::new(db),
        persist_policy: FjallPersistPolicy::default(),
        txns: std::collections::HashMap::new(),
        transaction_cleanup,
        metrics: std::sync::Arc::new(super::metrics::StorageMetrics::default()),
        read_pool: crossfire::mpmc::bounded_blocking(1).0,
        slow_calls: std::sync::Arc::new(super::worker::SlowCalls::new(SLOW_CALL)),
        bulk_read_pool: crossfire::mpmc::bounded_blocking(1).0,
        pool_threads: Vec::new(),
        compactor: crate::compaction::Compactor::idle(),
        deletes: std::collections::HashMap::new(),
        swept: 0,
        commits: 0,
        txn_deletes: std::collections::HashMap::new(),
        txn_usage: std::collections::HashMap::new(),
        txn_parts: std::collections::HashMap::new(),
        failed_txns: std::collections::HashMap::new(),
        config_txns: std::collections::HashSet::new(),
        usage_shadow: std::collections::HashSet::new(),
        usage_views: std::collections::HashSet::new(),
        txn_rows: std::collections::HashMap::new(),
        cache: Default::default(),
    };

    for _ in 0..=super::handle::MAX_CLEANUP_ATTEMPTS {
        storage.retry_cleanup();
    }

    assert!(storage.transaction_cleanup.lock().is_empty());
}

#[test]
fn retry_skips_queued() {
    // A queued abort is owned by the in-flight effect; a retry racing it
    // would surface a spurious TransactionNotFound to the caller.
    let dir = tempdir().unwrap();
    let db = database(DatabaseKind::Fjall, dir.path());
    let txn_id = Ulid::from_parts(3, 4);
    let txn = db.transaction().unwrap();
    let transaction_cleanup =
        std::sync::Arc::new(parking_lot::Mutex::new(std::collections::BTreeMap::new()));
    transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Abort,
            attempts: 0,
            queued: true,
            slot: None,
        },
    );
    let mut storage = super::worker::FjallStorage {
        store: super::worker::Store::new(db),
        persist_policy: FjallPersistPolicy::default(),
        txns: std::collections::HashMap::from([(
            txn_id,
            super::worker::Txn::Write(std::sync::Arc::new(txn)),
        )]),
        transaction_cleanup,
        metrics: std::sync::Arc::new(super::metrics::StorageMetrics::default()),
        read_pool: crossfire::mpmc::bounded_blocking(1).0,
        slow_calls: std::sync::Arc::new(super::worker::SlowCalls::new(SLOW_CALL)),
        bulk_read_pool: crossfire::mpmc::bounded_blocking(1).0,
        pool_threads: Vec::new(),
        compactor: crate::compaction::Compactor::idle(),
        deletes: std::collections::HashMap::new(),
        swept: 0,
        commits: 0,
        txn_deletes: std::collections::HashMap::new(),
        txn_usage: std::collections::HashMap::new(),
        txn_parts: std::collections::HashMap::new(),
        failed_txns: std::collections::HashMap::new(),
        config_txns: std::collections::HashSet::new(),
        usage_shadow: std::collections::HashSet::new(),
        usage_views: std::collections::HashSet::new(),
        txn_rows: std::collections::HashMap::new(),
        cache: Default::default(),
    };

    storage.retry_cleanup();
    assert!(storage.txns.contains_key(&txn_id));

    storage
        .transaction_cleanup
        .lock()
        .get_mut(&txn_id)
        .unwrap()
        .queued = false;
    storage.retry_cleanup();
    assert!(storage.txns.is_empty());
}

#[test]
fn handoff_marks_queued() {
    let (handle, receivers) = StorageHandle::new();
    let txn_id = Ulid::from_parts(1, 8);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Open,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );

    assert!(handle.retain_transaction(txn_id, false));
    receivers
        .foreground
        .try_recv()
        .expect("handoff should enqueue abort");
    assert!(matches!(
        handle.transaction_cleanup.lock().get(&txn_id),
        Some(entry) if entry.queued
    ));
}

#[test]
fn queued_commit_fences() {
    let txn_id = Ulid::from_parts(2, 2);
    let mut pending = std::collections::BTreeMap::new();
    pending.insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Open,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    assert!(
        super::handle::reserve_cleanup(
            &mut pending,
            txn_id,
            super::handle::CleanupKind::CommitQueued
        )
        .is_ok()
    );
    assert!(
        super::handle::reserve_cleanup(&mut pending, txn_id, super::handle::CleanupKind::Abort)
            .is_err()
    );
}

#[tokio::test]
async fn commit_full_aborts() {
    // A commit the queue rejected never reached storage, so it must stay
    // abortable instead of being fenced as possibly committed.
    let (handle, receivers) = small_handle(1);
    let txn_id = Ulid::from_parts(1, 9);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Open,
            attempts: 0,
            queued: false,
            slot: None,
        },
    );
    let filler = StorageEffect::Read {
        key_space: "commit_full",
        key: b"filler".to_vec().into(),
        txn_id: None,
    };
    let (filler_tx, _filler_rx) =
        super::handle::response_channel(super::handle::ResponseToken::empty());
    let filler_span = super::telemetry::storage_effect_span(&filler);
    let filler_guard = super::metrics::InFlightGuard::acquire(&handle.metrics);
    handle
        .write_channel
        .try_send((filler, filler_tx, filler_span, Instant::now(), filler_guard))
        .expect("fill queue");

    let event = handle
        .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
        .await;

    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::QueueFull
        })
    ));
    assert!(!handle.commit_unknown(txn_id));
    assert_eq!(handle.pending_transactions(), 1);
    drop(receivers);
}

#[test]
fn dropped_commit_unknown() {
    // A commit already handed to the worker must be retained for
    // reconciliation, never converted into an abort.
    let (handle, receivers) = StorageHandle::new();
    let txn_id = Ulid::from_parts(1, 10);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::CommitQueued,
            attempts: 0,
            queued: true,
            slot: None,
        },
    );

    drop(super::handle::ResponseToken::new(
        &handle,
        &StorageEffect::CommitTransaction { txn_id },
    ));

    assert!(handle.commit_unknown(txn_id));
    assert!(receivers.foreground.try_recv().is_err());
}

#[test]
fn terminal_entry_frees() {
    // An owner dropped after storage committed must release its cleanup slot
    // instead of aborting a transaction that already landed.
    let (handle, receivers) = StorageHandle::new();
    let txn_id = Ulid::from_parts(1, 11);
    handle.transaction_cleanup.lock().insert(
        txn_id,
        super::handle::CleanupEntry {
            kind: super::handle::CleanupKind::Committed(1),
            attempts: 0,
            queued: false,
            slot: None,
        },
    );

    assert!(handle.retain_transaction(txn_id, false));

    assert_eq!(handle.pending_transactions(), 0);
    assert!(receivers.foreground.try_recv().is_err());
}

// With every slot taken a start waits for its turn, and each way to end a transaction frees one.
#[tokio::test]
async fn full_slots_wait() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    let mut owners = std::collections::VecDeque::new();
    for index in 0..super::handle::TRANSACTION_SLOTS {
        let owner = handle.start_transaction(index % 2 == 0).await.unwrap();
        owners.push_back(owner);
    }
    let mut waiting = std::collections::VecDeque::new();
    for index in 0..4 {
        let mut start = Box::pin(handle.start_transaction(index % 2 == 0));
        poll_queued(&mut start).await;
        waiting.push_back(start);
    }

    // The commit of a backend finds room beside them.
    let db = handle.database().unwrap();
    let part = Box::new(super::tests_fronts::Silent);
    let attached = handle.attach(db.transaction().unwrap(), part).unwrap();
    drop(attached);

    let mut committed = owners.pop_front().unwrap();
    commit_transaction(&handle, committed.id().unwrap()).await;
    committed.finish();
    let mut aborted = owners.pop_front().unwrap();
    abort_transaction(&handle, aborted.id().unwrap()).await;
    aborted.finish();
    // Two owners leave without a word: one that reads, and one the storage thread never heard of.
    drop((owners.pop_front(), owners.pop_front()));
    for start in waiting {
        owners.push_back(start.await.unwrap());
    }
    let mut late = Box::pin(handle.start_transaction(false));
    poll_queued(&mut late).await;
    drop(late);

    for mut owner in owners {
        let txn_id = owner.id().unwrap();
        match handle
            .send_storage_effect(StorageEffect::AbortTransaction { txn_id })
            .await
        {
            Event::Storage(StorageEvent::TransactionAborted { .. }) => owner.finish(),
            other => panic!("unexpected storage event: {other:?}"),
        }
    }
    assert_eq!(handle.pending_transactions(), 0);
    let free = handle.transaction_slots.available_permits();
    assert_eq!(free, super::handle::TRANSACTION_SLOTS);
    assert!(handle.start_transaction(true).await.is_ok());
}

// Callers that each hold a transaction and start another end after the usual time of a request.
#[tokio::test(start_paused = true)]
async fn endless_wait_ends() {
    let handle = super::memory::MemoryStorage::open();
    let mut owners = Vec::new();
    for _ in 0..super::handle::TRANSACTION_SLOTS {
        owners.push(handle.start_transaction(false).await.unwrap());
    }
    let started = tokio::time::Instant::now();
    let error = handle.start_transaction(false).await.err();
    assert_eq!(error, Some(StorageError::CleanupCapacity));
    assert_eq!(started.elapsed(), super::handle::STORAGE_REQUEST_TIMEOUT);
    drop(owners);
    assert!(handle.start_transaction(false).await.is_ok());
}

pub(super) async fn commit_transaction(handle: &StorageHandle, txn_id: Ulid) {
    match handle
        .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
        .await
    {
        Event::Storage(StorageEvent::TransactionCommitted {
            txn_id: committed, ..
        }) => {
            assert_eq!(committed, txn_id);
        }
        other => panic!("unexpected storage event: {other:?}"),
    }
}

async fn abort_transaction(handle: &StorageHandle, txn_id: Ulid) {
    match handle
        .send_storage_effect(StorageEffect::AbortTransaction { txn_id })
        .await
    {
        Event::Storage(StorageEvent::TransactionAborted { txn_id: aborted }) => {
            assert_eq!(aborted, txn_id);
        }
        other => panic!("unexpected storage event: {other:?}"),
    }
}

#[tokio::test]
async fn raw_write_roundtrip() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    assert_write_result(
        handle
            .send_storage_effect(StorageEffect::Write {
                key_space: "raw_write",
                key: b"key".to_vec().into(),
                value: b"value".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"key",
    );

    assert_read_result(
        handle
            .send_storage_effect(StorageEffect::Read {
                key_space: "raw_write",
                key: b"key".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"key",
        b"value",
    );
}

#[tokio::test]
async fn raw_batch_ordered() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    assert_batch_write(
        handle
            .send_storage_effect(StorageEffect::BatchWrite {
                writes: vec![
                    ("raw_batch", b"a".to_vec().into(), b"1".to_vec().into()),
                    ("raw_batch", b"b".to_vec().into(), b"2".to_vec().into()),
                ],
                txn_id: None,
            })
            .await,
        &[("raw_batch", b"a"), ("raw_batch", b"b")],
    );

    assert_read_result(
        handle
            .send_storage_effect(StorageEffect::Read {
                key_space: "raw_batch",
                key: b"a".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"a",
        b"1",
    );
    assert_read_result(
        handle
            .send_storage_effect(StorageEffect::Read {
                key_space: "raw_batch",
                key: b"b".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"b",
        b"2",
    );
}

fn assert_batch_read(event: Event, expected: &[(&[u8], Option<&[u8]>)]) {
    match event {
        Event::Storage(StorageEvent::BatchReadResult { values }) => {
            let actual = values
                .iter()
                .map(|(key, value)| (key.as_ref(), value.as_ref().map(|v| v.as_ref())))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
        }
        other => panic!("unexpected storage event: {other:?}"),
    }
}

#[tokio::test]
async fn batch_read_ordered() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    for (key, value) in [(b"a", b"1"), (b"b", b"2")] {
        assert_write_result(
            handle
                .send_storage_effect(StorageEffect::Write {
                    key_space: "batch_read",
                    key: key.to_vec().into(),
                    value: value.to_vec().into(),
                    txn_id: None,
                })
                .await,
            key,
        );
    }

    assert_batch_read(
        handle
            .send_storage_effect(StorageEffect::BatchRead {
                reads: vec![
                    ("batch_read", b"b".to_vec().into()),
                    ("batch_read", b"missing".to_vec().into()),
                    ("batch_read", b"a".to_vec().into()),
                ],
                txn_id: None,
            })
            .await,
        &[(b"b", Some(b"2")), (b"missing", None), (b"a", Some(b"1"))],
    );
}

#[tokio::test]
async fn reads_skip_absent() {
    let dir = tempdir().unwrap();
    // Fjall has a folder for each keyspace.
    let handle = open_kind(DatabaseKind::Fjall, dir.path());
    let count = || {
        std::fs::read_dir(dir.path().join("keyspaces"))
            .unwrap()
            .count()
    };
    let before = count();
    let empty = || StorageEvent::IterResult {
        values: Vec::new(),
        next_start_after: None,
    };
    let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = handle
        .send_storage_effect(StorageEffect::StartTransaction { read: true })
        .await
    else {
        panic!("read transaction did not start");
    };
    for txn_id in [None, Some(txn_id)] {
        let key_space = "absent";
        let read = StorageEffect::Read {
            key_space,
            key: b"k".to_vec().into(),
            txn_id,
        };
        assert!(matches!(
            handle.send_storage_effect(read).await,
            Event::Storage(StorageEvent::ReadResult { value: None, .. })
        ));
        assert_batch_read(
            handle
                .send_storage_effect(StorageEffect::BatchRead {
                    reads: vec![(key_space, b"k".to_vec().into())],
                    txn_id,
                })
                .await,
            &[(b"k", None)],
        );
        let iter = StorageEffect::Iter {
            key_space,
            prefix: None,
            start: None,
            limit: 8,
            txn_id,
        };
        let last = StorageEffect::Last {
            key_space,
            prefix: None,
            txn_id,
        };
        for effect in [iter, last] {
            assert_eq!(
                handle.send_storage_effect(effect).await,
                Event::Storage(empty())
            );
        }
    }
    assert_eq!(count(), before);
}

#[tokio::test]
async fn transaction_reads_pending() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    let txn_id = start_write_transaction(&handle).await;
    assert_write_result(
        handle
            .send_storage_effect(StorageEffect::Write {
                key_space: "batch_read_txn",
                key: b"key".to_vec().into(),
                value: b"txn".to_vec().into(),
                txn_id: Some(txn_id),
            })
            .await,
        b"key",
    );

    assert_batch_read(
        handle
            .send_storage_effect(StorageEffect::BatchRead {
                reads: vec![("batch_read_txn", b"key".to_vec().into())],
                txn_id: Some(txn_id),
            })
            .await,
        &[(b"key", Some(b"txn"))],
    );

    assert_batch_read(
        handle
            .send_storage_effect(StorageEffect::BatchRead {
                reads: vec![("batch_read_txn", b"key".to_vec().into())],
                txn_id: None,
            })
            .await,
        &[(b"key", None)],
    );
}

#[tokio::test]
async fn batch_commit_atomic() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    assert_write_result(
        handle
            .send_storage_effect(StorageEffect::Write {
                key_space: "batch_write_delete_commit",
                key: b"delete".to_vec().into(),
                value: b"old".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"delete",
    );

    let txn_id = start_write_transaction(&handle).await;
    assert_batch_write(
        handle
            .send_storage_effect(StorageEffect::BatchWrite {
                writes: vec![(
                    "batch_write_delete_commit",
                    b"write".to_vec().into(),
                    b"new".to_vec().into(),
                )],
                txn_id: Some(txn_id),
            })
            .await,
        &[("batch_write_delete_commit", b"write")],
    );
    assert_batch_delete(
        handle
            .send_storage_effect(StorageEffect::BatchDelete {
                deletes: vec![("batch_write_delete_commit", b"delete".to_vec().into())],
                txn_id: Some(txn_id),
            })
            .await,
        &[("batch_write_delete_commit", b"delete")],
    );

    assert_batch_read(
        handle
            .send_storage_effect(StorageEffect::BatchRead {
                reads: vec![
                    ("batch_write_delete_commit", b"write".to_vec().into()),
                    ("batch_write_delete_commit", b"delete".to_vec().into()),
                ],
                txn_id: None,
            })
            .await,
        &[(b"write", None), (b"delete", Some(b"old"))],
    );

    commit_transaction(&handle, txn_id).await;

    assert_batch_read(
        handle
            .send_storage_effect(StorageEffect::BatchRead {
                reads: vec![
                    ("batch_write_delete_commit", b"write".to_vec().into()),
                    ("batch_write_delete_commit", b"delete".to_vec().into()),
                ],
                txn_id: None,
            })
            .await,
        &[(b"write", Some(b"new")), (b"delete", None)],
    );
}

#[tokio::test]
async fn batch_abort_discards() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    assert_write_result(
        handle
            .send_storage_effect(StorageEffect::Write {
                key_space: "batch_write_delete_abort",
                key: b"delete".to_vec().into(),
                value: b"old".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"delete",
    );

    let txn_id = start_write_transaction(&handle).await;
    assert_batch_write(
        handle
            .send_storage_effect(StorageEffect::BatchWrite {
                writes: vec![(
                    "batch_write_delete_abort",
                    b"write".to_vec().into(),
                    b"new".to_vec().into(),
                )],
                txn_id: Some(txn_id),
            })
            .await,
        &[("batch_write_delete_abort", b"write")],
    );
    assert_batch_delete(
        handle
            .send_storage_effect(StorageEffect::BatchDelete {
                deletes: vec![("batch_write_delete_abort", b"delete".to_vec().into())],
                txn_id: Some(txn_id),
            })
            .await,
        &[("batch_write_delete_abort", b"delete")],
    );

    abort_transaction(&handle, txn_id).await;

    assert_batch_read(
        handle
            .send_storage_effect(StorageEffect::BatchRead {
                reads: vec![
                    ("batch_write_delete_abort", b"write".to_vec().into()),
                    ("batch_write_delete_abort", b"delete".to_vec().into()),
                ],
                txn_id: None,
            })
            .await,
        &[(b"write", None), (b"delete", Some(b"old"))],
    );
}

async fn iter_keys(
    handle: &StorageHandle,
    key_space: &'static str,
    prefix: Option<&[u8]>,
    start: Option<IterStart>,
) -> Vec<Vec<u8>> {
    match handle
        .send_storage_effect(StorageEffect::Iter {
            key_space,
            prefix: prefix.map(|p| p.to_vec().into()),
            start,
            limit: 100,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => {
            values.into_iter().map(|(k, _)| k.to_vec()).collect()
        }
        other => panic!("unexpected storage event: {other:?}"),
    }
}

#[tokio::test]
async fn iter_bound_inclusive() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    for key in [b"p/a", b"p/b", b"p/c"] {
        assert_write_result(
            handle
                .send_storage_effect(StorageEffect::Write {
                    key_space: "iter_start",
                    key: key.to_vec().into(),
                    value: b"v".to_vec().into(),
                    txn_id: None,
                })
                .await,
            key,
        );
    }

    let keys = iter_keys(
        &handle,
        "iter_start",
        None,
        Some(IterStart::After(b"p/b".to_vec().into())),
    )
    .await;
    assert_eq!(keys, vec![b"p/c".to_vec()]);

    let keys = iter_keys(
        &handle,
        "iter_start",
        None,
        Some(IterStart::At(b"p/b".to_vec().into())),
    )
    .await;
    assert_eq!(keys, vec![b"p/b".to_vec(), b"p/c".to_vec()]);

    let keys = iter_keys(
        &handle,
        "iter_start",
        Some(b"p/"),
        Some(IterStart::At(b"a".to_vec().into())),
    )
    .await;
    assert_eq!(
        keys,
        vec![b"p/a".to_vec(), b"p/b".to_vec(), b"p/c".to_vec()]
    );
}

#[tokio::test]
async fn last_returns_tail() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    for key in [b"a".as_slice(), b"c", b"b", b"b/1", b"b/2"] {
        assert_write_result(
            handle
                .send_storage_effect(StorageEffect::Write {
                    key_space: "last_key",
                    key: key.to_vec().into(),
                    value: key.to_vec().into(),
                    txn_id: None,
                })
                .await,
            key,
        );
    }

    let Event::Storage(StorageEvent::IterResult { values, .. }) = handle
        .send_storage_effect(StorageEffect::Last {
            key_space: "last_key",
            prefix: None,
            txn_id: None,
        })
        .await
    else {
        panic!("expected last result");
    };
    assert_eq!(values, vec![(b"c".to_vec().into(), b"c".to_vec().into())]);

    let Event::Storage(StorageEvent::IterResult { values, .. }) = handle
        .send_storage_effect(StorageEffect::Last {
            key_space: "last_key",
            prefix: Some(b"b/".to_vec().into()),
            txn_id: None,
        })
        .await
    else {
        panic!("expected prefixed last result");
    };
    assert_eq!(
        values,
        vec![(b"b/2".to_vec().into(), b"b/2".to_vec().into())]
    );
}

#[tokio::test]
async fn write_during_transaction() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    assert_write_result(
        handle
            .send_storage_effect(StorageEffect::Write {
                key_space: "raw_conflict",
                key: b"key".to_vec().into(),
                value: b"before".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"key",
    );

    let txn_id = start_write_transaction(&handle).await;
    assert_write_result(
        handle
            .send_storage_effect(StorageEffect::Write {
                key_space: "raw_conflict",
                key: b"txn-key".to_vec().into(),
                value: b"txn".to_vec().into(),
                txn_id: Some(txn_id),
            })
            .await,
        b"txn-key",
    );

    assert_write_result(
        handle
            .send_storage_effect(StorageEffect::Write {
                key_space: "raw_conflict",
                key: b"key".to_vec().into(),
                value: b"after".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"key",
    );

    match handle
        .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
        .await
    {
        Event::Storage(StorageEvent::TransactionCommitted {
            txn_id: committed, ..
        }) => {
            assert_eq!(committed, txn_id);
        }
        other => panic!("unexpected storage event: {other:?}"),
    }

    assert_read_result(
        handle
            .send_storage_effect(StorageEffect::Read {
                key_space: "raw_conflict",
                key: b"txn-key".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"txn-key",
        b"txn",
    );
}

#[tokio::test]
async fn request_metrics_count() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();

    let event = handle
        .send_storage_effect(StorageEffect::Read {
            key_space: "missing",
            key: b"key".to_vec().into(),
            txn_id: Some(Ulid::generate()),
        })
        .await;

    assert!(matches!(event, Event::Storage(StorageEvent::Error { .. })));
    assert_eq!(
        handle.snapshot_metrics(),
        super::metrics::StorageMetricsSnapshot {
            requests_total: 1,
            errors_total: 1,
            conflicts_total: 0,
            failed_total: 1,
            channel_closed: false,
            closed: false,
            rejected_writes: 0,
            last_error: Some("Transaction not found".to_string()),
        }
    );
}

#[tokio::test]
async fn conflict_metrics_separate() {
    let (handle, receivers) = StorageHandle::new();
    let receiver = receivers.foreground;
    thread::spawn(move || {
        let (effect, response_tx, _span, _enqueued_at, _in_flight) =
            receiver.recv().expect("first effect should arrive");
        assert!(matches!(effect, StorageEffect::CommitTransaction { .. }));
        let _ = response_tx.send(StorageEvent::Error {
            error: StorageError::TransactionNotFound,
        });

        let (effect, response_tx, _span, _enqueued_at, _in_flight) =
            receiver.recv().expect("second effect should arrive");
        assert!(matches!(
            effect,
            StorageEffect::StartTransaction { read: false }
        ));
        let _ = response_tx.send(StorageEvent::Error {
            error: StorageError::TransactionConflict,
        });
    });

    let event = handle
        .send_effect(Effect::Storage(StorageEffect::CommitTransaction {
            txn_id: Ulid::generate(),
        }))
        .await;

    assert!(matches!(event, Event::Storage(StorageEvent::Error { .. })));

    let not_found_metrics = handle.snapshot_metrics();
    assert_eq!(not_found_metrics.requests_total, 1);
    assert_eq!(not_found_metrics.errors_total, 1);
    assert_eq!(not_found_metrics.conflicts_total, 0);
    assert_eq!(not_found_metrics.failed_total, 1);
    assert_eq!(
        not_found_metrics.last_error,
        Some("Transaction not found".to_string())
    );

    let event = handle
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await;

    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionConflict,
        })
    ));

    let metrics_after_conflict = handle.snapshot_metrics();
    assert_eq!(metrics_after_conflict.requests_total, 2);
    assert_eq!(metrics_after_conflict.errors_total, 2);
    assert_eq!(metrics_after_conflict.conflicts_total, 1);
    // A retryable conflict is not a failed request.
    assert_eq!(metrics_after_conflict.failed_total, 1);
    assert_eq!(
        metrics_after_conflict.last_error,
        Some("Transaction conflict".to_string())
    );
}

/// Replaces the worker's compactor with a channel the test owns, so queued
/// compactions are observable without running one.
fn stub_compactor(
    storage: &mut FjallStorage,
) -> std::sync::mpsc::Receiver<crate::compaction::CompactionJob> {
    let (sender, receiver) = std::sync::mpsc::channel();
    storage.compactor = crate::compaction::Compactor::stub(sender);
    receiver
}

fn delete_batch(count: u64) -> StorageEffect {
    StorageEffect::BatchDelete {
        deletes: (0..count)
            .map(|index| ("dht_meta_v2", index.to_string().into_bytes().into()))
            .collect(),
        txn_id: None,
    }
}

#[test]
fn deletes_below_threshold() {
    let dir = tempdir().unwrap();
    let (handle, _receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let jobs = stub_compactor(&mut storage);

    let below = crate::compaction::DELETE_THRESHOLD - 1;
    storage.process_effect(delete_batch(below));

    assert!(jobs.try_recv().is_err());
    assert_eq!(storage.deletes.get("dht_meta_v2").copied(), Some(below));
}

#[test]
fn slow_scan_compacts() {
    let dir = tempdir().unwrap();
    let (handle, _receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let jobs = stub_compactor(&mut storage);
    let keyspace = storage.store.resolve_keyspace("node_stats").unwrap();
    let compactor = storage.compactor.handle();

    let empty = StorageEvent::IterResult {
        values: Vec::new(),
        next_start_after: None,
    };
    let fast = std::time::Duration::from_millis(10);
    let slow = std::time::Duration::from_millis(250);
    super::worker::compact_slow_scan(
        &storage.store,
        &compactor,
        true,
        Some("node_stats"),
        slow,
        &empty,
    );
    assert!(jobs.try_recv().is_err(), "empty keyspaces do not compact");

    // Flush > 1 MiB of non-compressible bytes so the keyspace holds an SSTable on disk.
    let mut payload = vec![0u8; 4096];
    for index in 0..320u32 {
        for (offset, byte) in payload.iter_mut().enumerate() {
            *byte = ((index as usize).wrapping_mul(31) ^ offset.wrapping_mul(17)) as u8;
        }
        keyspace
            .insert(format!("k-{index:04}"), payload.as_slice())
            .unwrap();
    }
    keyspace.flush().unwrap();
    assert!(keyspace.disk_bytes() >= crate::compaction::MIN_SCAN_BYTES);

    // Without observed deletes, even a slow empty scan must not schedule major compaction.
    super::worker::compact_slow_scan(
        &storage.store,
        &compactor,
        true,
        Some("node_stats"),
        slow,
        &empty,
    );
    assert!(
        jobs.try_recv().is_err(),
        "keyspaces with zero observed deletes do not compact"
    );

    // Record a committed delete on this keyspace.
    storage.note_deletes("node_stats", 1);

    // `Last` is never a range/prefix scan and must never trigger slow-scan compaction.
    assert!(!super::worker::is_scan_effect(&StorageEffect::Last {
        key_space: "node_stats",
        prefix: None,
        txn_id: None,
    }));
    assert!(super::worker::is_scan_effect(&StorageEffect::Iter {
        key_space: "node_stats",
        prefix: None,
        start: None,
        limit: 1,
        txn_id: None,
    }));
    super::worker::compact_slow_scan(
        &storage.store,
        &compactor,
        false,
        Some("node_stats"),
        slow,
        &empty,
    );
    assert!(
        jobs.try_recv().is_err(),
        "Last reads must never trigger slow-scan compaction"
    );

    super::worker::compact_slow_scan(
        &storage.store,
        &compactor,
        true,
        Some("node_stats"),
        fast,
        &empty,
    );
    assert!(jobs.try_recv().is_err(), "fast scans do not compact");

    let multi = StorageEvent::IterResult {
        values: vec![
            (b"a".as_slice().into(), b"1".as_slice().into()),
            (b"b".as_slice().into(), b"2".as_slice().into()),
        ],
        next_start_after: None,
    };
    super::worker::compact_slow_scan(
        &storage.store,
        &compactor,
        true,
        Some("node_stats"),
        slow,
        &multi,
    );
    assert!(jobs.try_recv().is_err(), "multi-row scans do not compact");

    super::worker::compact_slow_scan(
        &storage.store,
        &compactor,
        true,
        Some("node_stats"),
        slow,
        &empty,
    );
    let job = jobs
        .try_recv()
        .expect("slow empty scan after delete queues compaction");
    assert_eq!(job.key_space, "node_stats");

    // Once compaction runs and clears the delete flag, another slow scan without new deletes
    // does not re-queue compaction.
    crate::compaction::run_job(job, &storage.compactor.active, &storage.compactor.deleted);
    super::worker::compact_slow_scan(
        &storage.store,
        &compactor,
        true,
        Some("node_stats"),
        slow,
        &empty,
    );
    assert!(
        jobs.try_recv().is_err(),
        "compacted keyspace with no new deletes does not re-compact"
    );
}

#[test]
fn deletes_cross_threshold() {
    let dir = tempdir().unwrap();
    let (handle, _receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let jobs = stub_compactor(&mut storage);

    storage.process_effect(delete_batch(crate::compaction::DELETE_THRESHOLD));

    let job = jobs.try_recv().expect("compaction is queued");
    assert_eq!(job.key_space, "dht_meta_v2");
    assert_eq!(job.deletes, crate::compaction::DELETE_THRESHOLD);
    assert_eq!(storage.deletes.get("dht_meta_v2").copied(), Some(0));
    let active = storage.compactor.active.clone();
    let deleted = storage.compactor.deleted.clone();
    crate::compaction::run_job(
        crate::compaction::CompactionJob {
            key_space: job.key_space,
            deletes: job.deletes,
            require_deletes: job.require_deletes,
            run: Box::new(move || {
                (job.run)().expect("keyspace compacts");
                storage.process_effect(delete_batch(crate::compaction::DELETE_THRESHOLD));
                let successor = jobs.try_recv().expect("successor is queued");
                storage.process_effect(delete_batch(crate::compaction::DELETE_THRESHOLD));
                assert!(jobs.try_recv().is_err(), "only one successor is queued");
                crate::compaction::run_job(
                    successor,
                    &storage.compactor.active,
                    &storage.compactor.deleted,
                );
                assert!(storage.compactor.active.lock().is_empty());
                Ok(())
            }),
        },
        &active,
        &deleted,
    );
}

// A keyspace crossing the threshold again soon after its compaction hands that work on too;
// the compactor holds it until the interval passed instead of the worker dropping it.
#[test]
fn compactions_handed_on() {
    let dir = tempdir().unwrap();
    let (handle, _receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let jobs = stub_compactor(&mut storage);

    storage.process_effect(delete_batch(crate::compaction::DELETE_THRESHOLD));
    let job = jobs.try_recv().expect("compaction is queued");
    crate::compaction::run_job(
        job,
        &storage.compactor.active.clone(),
        &storage.compactor.deleted.clone(),
    );
    storage.process_effect(delete_batch(crate::compaction::DELETE_THRESHOLD));

    let next = jobs.try_recv().expect("the next compaction is handed on");
    assert_eq!(next.deletes, crate::compaction::DELETE_THRESHOLD);
}

#[test]
fn commit_counts_deletes() {
    let dir = tempdir().unwrap();
    let (handle, _receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let _jobs = stub_compactor(&mut storage);
    let StorageEvent::TransactionStarted { txn_id } =
        storage.process_effect(StorageEffect::StartTransaction { read: false })
    else {
        panic!("transaction starts");
    };

    storage.process_effect(StorageEffect::Delete {
        key_space: "dht_meta_v2",
        key: b"deadline".to_vec().into(),
        txn_id: Some(txn_id),
    });
    assert!(!storage.deletes.contains_key("dht_meta_v2"));

    storage.process_effect(StorageEffect::CommitTransaction { txn_id });
    assert_eq!(storage.deletes.get("dht_meta_v2").copied(), Some(1));
}

#[test]
fn commits_numbered() {
    let dir = tempdir().unwrap();
    let (handle, _receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let mut commit = |read: bool| {
        let StorageEvent::TransactionStarted { txn_id } =
            storage.process_effect(StorageEffect::StartTransaction { read })
        else {
            panic!("transaction starts");
        };
        match storage.process_effect(StorageEffect::CommitTransaction { txn_id }) {
            StorageEvent::TransactionCommitted { sequence, .. } => sequence,
            other => panic!("the commit failed: {other:?}"),
        }
    };
    // Write commits take the next number; a read-only one answers the last write commit.
    assert_eq!([commit(false), commit(false), commit(true)], [1, 2, 2]);
}

#[test]
fn abort_drops_deletes() {
    let dir = tempdir().unwrap();
    let (handle, _receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let StorageEvent::TransactionStarted { txn_id } =
        storage.process_effect(StorageEffect::StartTransaction { read: false })
    else {
        panic!("transaction starts");
    };
    storage.process_effect(StorageEffect::Delete {
        key_space: "dht_meta_v2",
        key: b"deadline".to_vec().into(),
        txn_id: Some(txn_id),
    });

    storage.process_effect(StorageEffect::AbortTransaction { txn_id });

    assert!(!storage.deletes.contains_key("dht_meta_v2"));
    assert!(!storage.txn_deletes.contains_key(&txn_id));
}

async fn add_usage(handle: &StorageHandle, txn_id: Ulid, delta: UsageDelta) {
    match handle
        .send_storage_effect(StorageEffect::AddUsage {
            key_space: USAGE_STATS_KEYSPACE,
            deltas: vec![(ByteView::from(b"group".to_vec()), delta)],
            buckets: Vec::new(),
            txn_id,
        })
        .await
    {
        Event::Storage(StorageEvent::BatchWriteResult { .. }) => {}
        other => panic!("unexpected storage event: {other:?}"),
    }
}

async fn read_usage(handle: &StorageHandle, txn_id: Option<Ulid>) -> Option<UsageCounters> {
    match handle
        .send_storage_effect(StorageEffect::Read {
            key_space: USAGE_STATS_KEYSPACE,
            key: ByteView::from(b"group".to_vec()),
            txn_id,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            value.map(|bytes| UsageCounters::from_bytes(&bytes).unwrap())
        }
        other => panic!("unexpected storage event: {other:?}"),
    }
}

#[tokio::test]
async fn parallel_usage_commits() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    let first = start_write_transaction(&handle).await;
    let second = start_write_transaction(&handle).await;
    let delta = UsageDelta {
        objects: 1,
        logical_bytes: 10,
        ..Default::default()
    };
    add_usage(&handle, first, delta).await;
    add_usage(&handle, second, delta.merge(delta)).await;

    // Both transactions overlap on the row, but neither read it.
    commit_transaction(&handle, first).await;
    commit_transaction(&handle, second).await;

    let counters = read_usage(&handle, None).await.unwrap();
    assert_eq!((counters.objects, counters.logical_bytes), (3, 30));
}

#[tokio::test]
async fn bucket_usage_commits() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    let key = ByteView::from(b"bucket/data".to_vec());
    let change = async |delta: BucketDelta| {
        let txn_id = start_write_transaction(&handle).await;
        let effect = StorageEffect::AddUsage {
            key_space: USAGE_STATS_KEYSPACE,
            deltas: Vec::new(),
            buckets: vec![(key.clone(), delta), (key.clone(), delta)],
            txn_id,
        };
        let event = handle.send_storage_effect(effect).await;
        assert!(matches!(
            event,
            Event::Storage(StorageEvent::BatchWriteResult { .. })
        ));
        commit_transaction(&handle, txn_id).await;
    };
    // Two changes of one row in one transaction both apply; a decrement clamps at zero.
    change(BucketDelta {
        versions: 2,
        logical_bytes: 10,
        ..Default::default()
    })
    .await;
    change(BucketDelta {
        versions: -1,
        delete_markers: -1,
        ..Default::default()
    })
    .await;
    let event = handle
        .send_storage_effect(StorageEffect::Read {
            key_space: USAGE_STATS_KEYSPACE,
            key,
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::ReadResult {
        value: Some(bytes), ..
    }) = event
    else {
        panic!("the bucket row is stored, got {event:?}");
    };
    let counters = BucketCounters::from_bytes(&bytes).unwrap();
    let expected = BucketCounters {
        versions: 2,
        logical_bytes: 20,
        ..Default::default()
    };
    assert_eq!(counters, expected);
}

#[tokio::test]
async fn usage_reader_conflicts() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    // Like the quota gate, this transaction reads the row it depends on.
    let reader = start_write_transaction(&handle).await;
    assert_eq!(read_usage(&handle, Some(reader)).await, None);
    let writer = start_write_transaction(&handle).await;
    let delta = UsageDelta {
        logical_bytes: 5,
        ..Default::default()
    };
    add_usage(&handle, writer, delta).await;
    commit_transaction(&handle, writer).await;

    add_usage(&handle, reader, delta).await;
    assert!(matches!(
        handle
            .send_storage_effect(StorageEffect::CommitTransaction { txn_id: reader })
            .await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionConflict
        })
    ));
    assert_eq!(read_usage(&handle, None).await.unwrap().logical_bytes, 5);
}

#[tokio::test]
async fn usage_clamps_zero() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    let seed = start_write_transaction(&handle).await;
    add_usage(
        &handle,
        seed,
        UsageDelta {
            objects: 1,
            logical_bytes: 5,
            ..Default::default()
        },
    )
    .await;
    commit_transaction(&handle, seed).await;

    // A drifted row is clamped instead of refusing the commit.
    let delete = start_write_transaction(&handle).await;
    add_usage(
        &handle,
        delete,
        UsageDelta {
            objects: -1,
            logical_bytes: -100,
            ..Default::default()
        },
    )
    .await;
    commit_transaction(&handle, delete).await;

    assert_eq!(
        read_usage(&handle, None).await,
        Some(UsageCounters::default())
    );
}

#[tokio::test]
async fn aborted_usage_discarded() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    let txn_id = start_write_transaction(&handle).await;
    add_usage(
        &handle,
        txn_id,
        UsageDelta {
            objects: 3,
            ..Default::default()
        },
    )
    .await;
    abort_transaction(&handle, txn_id).await;

    assert_eq!(read_usage(&handle, None).await, None);
}

/// Compaction that empties a keyspace, or keeps only older rows, still lets the database delete
/// a log file that another keyspace held meanwhile.
#[tokio::test]
async fn compaction_drops_journals() {
    for keep in [false, true] {
        let dir = tempdir().unwrap();
        let (handle, _receivers) = StorageHandle::new();
        let mut storage = worker(&dir, &handle);
        let jobs = stub_compactor(&mut storage);
        let db = storage.store.db.clone();
        let open = |name| db.keyspace(name, KeyspaceOptions::default()).unwrap();
        let drained = open("dht_meta_v2");
        if keep {
            drained.insert("older", "row").unwrap();
        }
        for index in 0..crate::compaction::DELETE_THRESHOLD {
            drained.insert(index.to_string(), "row").unwrap();
        }
        storage.process_effect(delete_batch(crate::compaction::DELETE_THRESHOLD));
        // An unflushed row holds the first journal while the compaction runs.
        let pending = open("pending");
        pending.insert("pending", "row").unwrap();
        seal_journal(&db);
        (jobs.try_recv().expect("compaction is queued").run)().unwrap();
        pending.flush().unwrap();
        first_dropped(&db).await;
    }
}

/// The database's own compaction can drop every tombstone of a keyspace, which then holds a log
/// file another keyspace kept meanwhile; a sweep lets that file go.
#[tokio::test]
async fn sweep_drops_journals() {
    let dir = tempdir().unwrap();
    let (handle, _receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let jobs = stub_compactor(&mut storage);
    let db = storage.store.db.clone();
    let open = |name| db.keyspace(name, KeyspaceOptions::default()).unwrap();
    let drained = open("drained");
    drained.insert("owed", "row").unwrap();
    drained.flush().unwrap();
    drained.remove("owed").unwrap();
    let pending = open("pending");
    pending.insert("pending", "row").unwrap();
    seal_journal(&db);
    // Four level 0 runs are merged into the last level, which drops tombstones.
    for key in ["owed", "a", "b", "c"] {
        drained.remove(key).unwrap();
        drained.flush().unwrap();
    }
    let empty = async || (drained.disk_bytes() == 0).then_some(());
    let compacted = aruna_clock::testing::poll_until(Duration::from_secs(120), empty).await;
    assert!(compacted.is_some(), "the keyspace never compacts away");
    pending.flush().unwrap();
    storage.compactor.sweep(db.clone());
    (jobs.try_recv().expect("sweep is queued").run)().unwrap();
    first_dropped(&db).await;
}

/// Only a database whose deleted rows cost later scans gets a compactor.
#[test]
fn compactor_follows_strengths() {
    let dir = tempdir().unwrap();
    let (handle, _receivers) = StorageHandle::new();
    for kind in [DatabaseKind::Memory, DatabaseKind::Fjall] {
        let storage = worker_on(kind, &dir, &handle);
        let in_place = storage.store.db.strengths().deletes_in_place;
        assert_eq!(in_place, kind == DatabaseKind::Memory);
        assert_eq!(storage.compactor.sender.is_none(), in_place);
    }
}

#[test]
fn read_pool_clamped() {
    assert_eq!(super::worker::scale_read_pool(1), 4);
    assert_eq!(super::worker::scale_read_pool(4), 4);
    assert_eq!(super::worker::scale_read_pool(8), 8);
    assert_eq!(super::worker::scale_read_pool(16), 16);
    assert_eq!(super::worker::scale_read_pool(64), 16);
}

#[tokio::test]
async fn batch_read_mixed() {
    let dir = tempdir().unwrap();
    let handle = FjallStorage::open_test(dir.path().to_str().unwrap()).unwrap();
    let mut writes = Vec::new();
    for index in 0..320usize {
        let key = ByteView::from(format!("k-{index:04}"));
        let value = ByteView::from(format!("v-{index:04}"));
        let space = if index % 2 == 0 { "alpha" } else { "beta" };
        writes.push((space, key, value));
    }
    let event = handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));

    let single: Vec<_> = (0..320usize)
        .step_by(2)
        .map(|index| ("alpha", ByteView::from(format!("k-{index:04}"))))
        .collect();
    let Event::Storage(StorageEvent::BatchReadResult { values }) = handle
        .send_storage_effect(StorageEffect::BatchRead {
            reads: single,
            txn_id: None,
        })
        .await
    else {
        panic!("expected single-keyspace batch read");
    };
    assert_eq!(values.len(), 160);
    assert_eq!(values[0].1, Some(ByteView::from("v-0000")));
    assert_eq!(values[159].1, Some(ByteView::from("v-0318")));

    let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = handle
        .send_storage_effect(StorageEffect::StartTransaction { read: true })
        .await
    else {
        panic!("expected read transaction");
    };
    let mixed = vec![
        ("alpha", ByteView::from("k-0000")),
        ("missing", ByteView::from("k-0000")),
        ("beta", ByteView::from("k-0001")),
        ("alpha", ByteView::from("k-9999")),
    ];
    let Event::Storage(StorageEvent::BatchReadResult { values }) = handle
        .send_storage_effect(StorageEffect::BatchRead {
            reads: mixed,
            txn_id: Some(txn_id),
        })
        .await
    else {
        panic!("expected mixed-keyspace batch read");
    };
    assert_eq!(
        values,
        vec![
            (ByteView::from("k-0000"), Some(ByteView::from("v-0000"))),
            (ByteView::from("k-0000"), None),
            (ByteView::from("k-0001"), Some(ByteView::from("v-0001"))),
            (ByteView::from("k-9999"), None),
        ]
    );
}
