//! Tests that slow calls of the storage thread and the read pools become one line per interval.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use aruna_core::effects::StorageEffect;
use tempfile::tempdir;

use super::handle::StorageHandle;
use super::lifecycle::SLOW_CALL;
use super::persistence::FjallPersistPolicy;
use super::tests::poll_queued;
use super::worker::{
    FjallStorage, SLOW_LOG_INTERVAL, SlowCalls, SlowQueueAggregator, SlowSummary, Store,
};

const SPACE: &str = "slow";
/// A call without a keyspace and without length, so any other call is slower.
const FIRST: (&str, Option<&str>, &str) = ("sync_all", None, "sync_all_finished");

/// Storage that counts every call as slow and has just written a line.
fn storage(dir: &tempfile::TempDir, handle: &StorageHandle) -> FjallStorage {
    let db = fjall::OptimisticTxDatabase::builder(dir.path())
        .manual_journal_persist(true)
        .open()
        .unwrap();
    let policy = FjallPersistPolicy::default();
    let storage = FjallStorage::new(Store::new(db), policy, handle, Duration::ZERO, (1, 1));
    let first = (storage.slow_calls).note(FIRST, Duration::ZERO, Instant::now());
    assert!(first.is_some(), "the first slow call is reported at once");
    storage
}

/// The line written after an interval, with one more call of no length.
fn summary(slow_calls: &SlowCalls) -> SlowSummary {
    let later = Instant::now() + SLOW_LOG_INTERVAL;
    let line = slow_calls.note(FIRST, Duration::ZERO, later);
    line.expect("a line is due")
}

#[test]
fn interval_sums_calls() {
    let slow_calls = SlowCalls::new(SLOW_CALL);
    let start = Instant::now();
    let ms = Duration::from_millis;
    let write = ("write", Some("objects"), "write_result");
    let read = ("read", Some("versions"), "read_result");
    let commit = ("commit_transaction", None, "transaction_committed");
    let first = slow_calls.note(write, ms(60), start);
    let first = first.expect("the first slow call is reported at once");
    assert_eq!((first.calls, first.slowest), (1, ms(60)));

    let within = start + SLOW_LOG_INTERVAL - ms(1);
    for (call, service) in [(write, ms(70)), (commit, ms(900)), (read, ms(80))] {
        let line = slow_calls.note(call, service, within);
        assert_eq!(line, None, "one line per interval");
    }
    let due = start + SLOW_LOG_INTERVAL;
    let line = slow_calls.note(read, ms(50), due);
    let line = line.expect("the interval is over");
    assert_eq!((line.calls, line.slowest), (4, ms(900)));
    assert_eq!(
        (line.operation, line.key_space),
        ("commit_transaction", None)
    );

    let next = slow_calls.note(write, ms(55), due + SLOW_LOG_INTERVAL);
    let next = next.expect("each line starts a new count");
    assert_eq!((next.calls, next.slowest), (1, ms(55)));
    assert_eq!(next.key_space.as_deref(), Some("objects"));
}

// The members of a group wait for the same commit, which is one slow call.
#[tokio::test]
async fn group_reported_once() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = storage(&dir, &handle);
    let write = |key: &[u8]| StorageEffect::Write {
        key_space: SPACE,
        key: key.to_vec().into(),
        value: b"value".to_vec().into(),
        txn_id: None,
    };
    let mut group = Vec::new();
    let mut waiting = Vec::new();
    for key in [b"a", b"b", b"c"] {
        let mut sent = Box::pin(handle.send_storage_effect(write(key)));
        poll_queued(&mut sent).await;
        waiting.push(sent);
        group.push(receivers.foreground.recv().unwrap());
    }
    let mut slow_queue = SlowQueueAggregator::new(storage.slow_calls.clone());
    storage.flush_write_group(&mut group, &mut slow_queue);
    for sent in waiting {
        sent.await;
    }
    let line = summary(&storage.slow_calls);
    assert_eq!(line.calls, 2, "the commit and the last call");
    assert_eq!(line.operation, "write");
    assert_eq!(line.key_space.as_deref(), Some(SPACE));
}

// A read on a pool thread counts in the summary of the storage thread.
#[tokio::test]
async fn pool_shares_summary() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = storage(&dir, &handle);
    let slow_calls: Arc<SlowCalls> = storage.slow_calls.clone();
    let worker = thread::spawn(move || storage.receive_loop(receivers));
    let read = StorageEffect::Read {
        key_space: SPACE,
        key: b"missing".to_vec().into(),
        txn_id: None,
    };
    handle.send_storage_effect(read).await;
    let line = summary(&slow_calls);
    assert_eq!((line.calls, line.operation), (2, "read"));
    assert_eq!(line.key_space.as_deref(), Some(SPACE));
    drop(handle);
    worker.join().unwrap();
}
