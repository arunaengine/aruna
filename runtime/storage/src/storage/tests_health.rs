//! Tests which storage faults a liveness probe sees: refused writes and a stuck worker.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::sync::Arc;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::task::{Context, Wake, Waker};
use std::time::{Duration, Instant};

use aruna_core::effects::{StorageEffect, StoragePriority};
use tempfile::tempdir;

use super::handle::StorageHandle;
use super::metrics::{STUCK_AFTER, StorageFault, StorageMetrics};
use super::tests::{poll_queued, worker};
use super::worker::SlowQueueAggregator;

const SPACE: &str = "health";

fn write(key: &[u8]) -> StorageEffect {
    StorageEffect::Write {
        key_space: SPACE,
        key: key.to_vec().into(),
        value: b"value".to_vec().into(),
        txn_id: None,
    }
}

// The age counts from the start of the current call, so many slow calls in a row are no fault.
#[test]
fn long_call_reported() {
    let (handle, _receivers) = StorageHandle::new();
    let metrics = &handle.metrics;
    let start = Instant::now();
    let second = Duration::from_secs(1);
    assert_eq!(metrics.fault_at(start + STUCK_AFTER * 2), None, "idle");

    metrics.call_clock.begin(start);
    assert_eq!(metrics.fault_at(start + STUCK_AFTER - second), None);
    let stuck = metrics.fault_at(start + STUCK_AFTER);
    assert_eq!(stuck, Some(StorageFault::WorkerStuck(STUCK_AFTER)));
    assert_eq!(
        stuck.unwrap().to_string(),
        "storage worker stuck in one call for 600 s; restart the node"
    );

    metrics.call_clock.begin(start + STUCK_AFTER);
    assert_eq!(metrics.fault_at(start + STUCK_AFTER + second), None);
    metrics.call_clock.idle();
    assert_eq!(metrics.fault_at(start + STUCK_AFTER * 3), None);
}

// The worker starts the clock with each call and stops it before it waits for the next one.
#[tokio::test]
async fn worker_keeps_clock() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let metrics = handle.metrics.clone();
    let mut storage = worker(&dir, &handle);
    let mut slow = SlowQueueAggregator::default();
    let running = || metrics.call_clock.running(Instant::now()).is_some();

    let mut single = Box::pin(handle.send_storage_effect(write(b"single")));
    poll_queued(&mut single).await;
    assert!(!running());
    storage.process_single(receivers.foreground.recv().unwrap(), &mut slow);
    assert!(running());
    single.await;

    metrics.call_clock.idle();
    let mut first = Box::pin(handle.send_storage_effect(write(b"first")));
    poll_queued(&mut first).await;
    let mut second = Box::pin(handle.send_storage_effect(write(b"second")));
    poll_queued(&mut second).await;
    let mut group = vec![
        receivers.foreground.recv().unwrap(),
        receivers.foreground.recv().unwrap(),
    ];
    storage.flush_write_group(&mut group, &mut slow);
    assert!(running());
    tokio::join!(first, second);

    drop(handle);
    storage.receive_loop(receivers);
    assert!(!running(), "an idle worker runs no call");
}

/// Tells which fault a probe sees while the answer wakes its reader, had the call run that long.
struct Answered(Arc<StorageMetrics>, SyncSender<Option<StorageFault>>);

impl Wake for Answered {
    fn wake(self: Arc<Self>) {
        let _ = self.1.send(self.0.fault_at(Instant::now() + STUCK_AFTER));
    }
}

// A read hangs on a pool thread, whose clock counts like that of the worker.
#[tokio::test]
async fn stuck_read_reported() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    let (seen, fault) = sync_channel(1);
    let waker = Waker::from(Arc::new(Answered(handle.metrics.clone(), seen)));
    let read = StorageEffect::Read {
        key_space: SPACE,
        key: b"missing".to_vec().into(),
        txn_id: None,
    };
    let mut read = std::pin::pin!(handle.send_storage_effect(read));
    let polled = read.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(polled.is_pending());
    let item = (receivers.foreground.recv().unwrap(), None);
    let mut slow = SlowQueueAggregator::default();
    storage.forward_read(item, StoragePriority::Foreground, &mut slow);
    let fault = fault.recv().unwrap();
    assert!(matches!(fault, Some(StorageFault::WorkerStuck(_))));
}

/// A database refuses writes after a commit or sync that failed, while its reads go on.
mod refused {
    use aruna_core::errors::StorageError;
    use aruna_core::events::{Event, StorageEvent};
    use commonstorage::{DatabaseKind, Error, ErrorKind, Failure};

    use super::super::tests::{every_kind, open_kind};
    use super::*;

    /// Storage whose next commit or sync fails, while nothing has written since.
    async fn failing(kind: DatabaseKind) -> (tempfile::TempDir, StorageHandle) {
        let dir = tempdir().unwrap();
        let handle = open_kind(kind, dir.path());
        handle.send_storage_effect(write(b"kept")).await;
        let error = Error::new(ErrorKind::Io, "no disk");
        let database = handle.database().unwrap();
        database.fail_next(Failure::BeforeChange, error);
        assert_eq!(handle.fault(), None, "nothing has touched the disk yet");
        (dir, handle)
    }

    async fn read_kept(handle: &StorageHandle) {
        let read = StorageEffect::Read {
            key_space: SPACE,
            key: b"kept".to_vec().into(),
            txn_id: None,
        };
        let event = handle.send_storage_effect(read).await;
        assert!(
            matches!(
                &event,
                Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
            ),
            "reads go on: {event:?}"
        );
    }

    /// The error of a commit that wrote `key` in a transaction of its own.
    async fn commit_error(handle: &StorageHandle, key: &[u8]) -> StorageError {
        let txn_id = handle.begin_write().await;
        let mut staged = write(key);
        if let StorageEffect::Write { txn_id: txn, .. } = &mut staged {
            *txn = Some(txn_id);
        }
        handle.send_storage_effect(staged).await;
        let commit = StorageEffect::CommitTransaction { txn_id };
        match handle.send_storage_effect(commit).await {
            Event::Storage(StorageEvent::Error { error }) => error,
            other => panic!("the commit fails: {other:?}"),
        }
    }

    #[tokio::test]
    async fn failed_write_latches() {
        every_kind(async |kind| {
            let (_dir, handle) = failing(kind).await;
            let event = handle.send_storage_effect(write(b"lost")).await;
            assert!(matches!(
                event,
                Event::Storage(StorageEvent::Error {
                    error: StorageError::WriteError(_)
                })
            ));
            assert_eq!(handle.fault(), Some(StorageFault::WritesRefused));
            read_kept(&handle).await;
        })
        .await;
    }

    // The failed commit may still have happened, but the refused one after it did not.
    #[tokio::test]
    async fn failed_commit_latches() {
        every_kind(async |kind| {
            let (_dir, handle) = failing(kind).await;
            let failed = commit_error(&handle, b"lost").await;
            assert_eq!(failed, StorageError::CommitFailed);
            assert_eq!(handle.fault(), Some(StorageFault::WritesRefused));
            let refused = commit_error(&handle, b"refused").await;
            assert!(matches!(refused, StorageError::RolledBack(_)));
        })
        .await;
    }

    // A database that goes on by itself needs only space until its next stored write. One that
    // refuses writes from then on also needs a restart, and later writes still name the disk.
    #[tokio::test]
    async fn full_disk_named() {
        every_kind(async |kind| {
            let (_dir, handle) = failing(kind).await;
            let full = || Error::new(ErrorKind::OutOfSpace, "no space");
            let database = handle.database().unwrap();
            let call = || handle.watch_request(handle.send_storage_effect(write(b"full")));
            database.fail_next(Failure::Unapplied, full());
            assert_eq!(call().await.1, Some(StorageFault::SpaceNeeded));
            assert_eq!(handle.fault(), None);
            assert_eq!(call().await.1, None);
            database.fail_next(Failure::BeforeChange, full());
            assert_eq!(call().await.1, Some(StorageFault::DiskFull));
            // A transaction without a write still ends well and does not hide the full disk.
            let txn_id = handle.begin_write().await;
            let commit = StorageEffect::CommitTransaction { txn_id };
            handle.send_storage_effect(commit).await;
            assert_eq!(call().await.1, Some(StorageFault::DiskFull));
            assert_eq!(handle.fault(), Some(StorageFault::DiskFull));
        })
        .await;
    }

    // A request learns that one of its own calls got no answer, and only then.
    #[tokio::test]
    async fn unanswered_call_told() {
        use crate::storage::{faults::Fault, memory::MemoryStorage};
        let handle = MemoryStorage::open();
        let call = || handle.watch_request(handle.send_storage_effect(write(b"late")));
        assert_eq!(call().await.1, None);
        MemoryStorage::watch(&handle, Some((0, Fault::Lost { applied: true })));
        assert_eq!(call().await.1, Some(StorageFault::Unanswered));
        assert_eq!(call().await.1, None);
        assert_eq!(handle.fault(), None);
    }

    // An idle node writes nothing, so the write check of `/readyz` finds the fault.
    #[tokio::test]
    async fn write_check_latches() {
        every_kind(async |kind| {
            let (_dir, handle) = failing(kind).await;
            assert!(!handle.accepts_writes().await);
            assert_eq!(handle.fault(), Some(StorageFault::WritesRefused));
            read_kept(&handle).await;
        })
        .await;
    }

    // A row no database takes fails its own commit only.
    #[tokio::test]
    async fn invalid_commit_ends() {
        every_kind(async |kind| {
            let dir = tempdir().unwrap();
            let handle = open_kind(kind, dir.path());
            let invalid = commit_error(&handle, &[b'k'; 65_536]).await;
            assert!(matches!(invalid, StorageError::RolledBack(_)));
            assert_eq!(handle.pending_transactions(), 0);
            assert!(handle.accepts_writes().await);
            assert_eq!(handle.fault(), None);
        })
        .await;
    }

    /// A real flush failure; removing the table folder of an open database needs a Unix file
    /// system.
    #[cfg(unix)]
    #[tokio::test]
    async fn failed_flush_latches() {
        let dir = tempdir().unwrap();
        let handle = open_kind(DatabaseKind::Fjall, dir.path());
        handle.send_storage_effect(write(b"kept")).await;
        let database = handle.database().unwrap();
        let keyspace = database.existing_keyspace(SPACE).unwrap().unwrap();
        std::fs::remove_dir_all(dir.path().join("keyspaces")).unwrap();
        keyspace.flush().unwrap_err();
        assert!(!handle.accepts_writes().await);
        assert_eq!(handle.fault(), Some(StorageFault::WritesRefused));
        read_kept(&handle).await;
    }
}
