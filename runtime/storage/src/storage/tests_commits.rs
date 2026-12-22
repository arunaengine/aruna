//! Tests that commits waiting together share one sync and keep their order and answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::pin::Pin;

use aruna_core::effects::{StorageEffect, StoragePriority};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use commonstorage::DatabaseKind;
use tempfile::tempdir;
use ulid::Ulid;

use super::handle::{EffectHandle, StorageHandle, StorageReceivers};
use super::persistence::{FjallPersistPolicy, probe};
use super::records::run_read;
use super::tests::{every_kind, poll_queued, worker, worker_on};
use super::worker::{FjallStorage, SlowQueueAggregator};

const SPACE: &str = "grouped";

type Answer<'a> = Pin<Box<dyn Future<Output = Event> + 'a>>;

fn write(key: &str, txn_id: Ulid) -> StorageEffect {
    StorageEffect::Write {
        key_space: SPACE,
        key: key.as_bytes().to_vec().into(),
        value: b"value".to_vec().into(),
        txn_id: Some(txn_id),
    }
}

fn read(key: &str, txn_id: Option<Ulid>) -> StorageEffect {
    StorageEffect::Read {
        key_space: SPACE,
        key: key.as_bytes().to_vec().into(),
        txn_id,
    }
}

/// Queues `effect` without serving it.
async fn queue(handle: &StorageHandle, effect: StorageEffect) -> Answer<'_> {
    let mut answer = Box::pin(handle.send_storage_effect(effect));
    poll_queued(&mut answer).await;
    answer
}

async fn commit(handle: &StorageHandle, txn_id: Ulid) -> Answer<'_> {
    queue(handle, StorageEffect::CommitTransaction { txn_id }).await
}

fn waiting(receivers: &StorageReceivers) -> Vec<EffectHandle> {
    std::iter::from_fn(|| receivers.foreground.try_recv().ok()).collect()
}

fn serve(storage: &mut FjallStorage, items: Vec<EffectHandle>) {
    for item in items {
        storage.process_single(item, &mut SlowQueueAggregator::default());
    }
}

/// Runs one effect to its answer.
async fn run(
    storage: &mut FjallStorage,
    (handle, receivers): (&StorageHandle, &StorageReceivers),
    effect: StorageEffect,
) -> StorageEvent {
    let answer = queue(handle, effect).await;
    serve(storage, waiting(receivers));
    let Event::Storage(event) = answer.await else {
        panic!("storage answers with a storage event");
    };
    event
}

async fn begin(storage: &mut FjallStorage, node: (&StorageHandle, &StorageReceivers)) -> Ulid {
    let start = StorageEffect::StartTransaction { read: false };
    match run(storage, node, start).await {
        StorageEvent::TransactionStarted { txn_id } => txn_id,
        other => panic!("the transaction starts: {other:?}"),
    }
}

fn committed(event: Event) -> u64 {
    match event {
        Event::Storage(StorageEvent::TransactionCommitted { sequence, .. }) => sequence,
        other => panic!("the transaction commits: {other:?}"),
    }
}

// Commits that wait together run in their order before the effects between them, each with its
// own answer, and a commit that lost a conflict to an earlier one of the group says so.
#[tokio::test]
async fn waiting_commits_group() {
    every_kind(group_commits).await;
}

async fn group_commits(kind: DatabaseKind) {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker_on(kind, &dir, &handle);
    storage.persist_policy = FjallPersistPolicy::SyncAll;
    let node = (&handle, &receivers);
    let mut txns = Vec::new();
    for _ in 0..3 {
        txns.push(begin(&mut storage, node).await);
    }
    run(&mut storage, node, write("first", txns[0])).await;
    run(&mut storage, node, write("second", txns[1])).await;
    run(&mut storage, node, read("first", Some(txns[2]))).await;
    run(&mut storage, node, write("third", txns[2])).await;

    let first = commit(&handle, txns[0]).await;
    let seen = queue(&handle, read("first", None)).await;
    let second = commit(&handle, txns[1]).await;
    let lost = commit(&handle, txns[2]).await;
    let syncs = probe::CALLS.get();
    let rest = storage.commit_waiting(waiting(&receivers), &mut SlowQueueAggregator::default());
    assert_eq!(probe::CALLS.get() - syncs, 1, "the group shares one sync");
    assert_eq!(rest.len(), 1);
    assert!(storage.unsynced.is_none());
    assert_eq!(committed(first.await), 1);
    assert_eq!(committed(second.await), 2);
    assert_eq!(
        lost.await,
        Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionConflict
        })
    );
    serve(&mut storage, rest);
    assert!(matches!(
        seen.await,
        Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
    ));
}

// Commits of background work share one sync too, and what waits between them is still answered.
#[tokio::test]
async fn bulk_commits_group() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    storage.persist_policy = FjallPersistPolicy::SyncAll;
    let node = (&handle, &receivers);
    let txns = [
        begin(&mut storage, node).await,
        begin(&mut storage, node).await,
    ];
    run(&mut storage, node, write("first", txns[0])).await;
    run(&mut storage, node, write("second", txns[1])).await;

    let bulk = handle.bulk();
    let first = commit(&bulk, txns[0]).await;
    let seen = queue(&bulk, read("first", None)).await;
    let second = commit(&bulk, txns[1]).await;
    let opener = receivers.bulk.try_recv().expect("the first commit waits");
    let syncs = probe::CALLS.get();
    storage.serve_bulk_commit(&receivers, opener, &mut SlowQueueAggregator::default());
    assert_eq!(probe::CALLS.get() - syncs, 1, "the group shares one sync");
    assert_eq!(committed(first.await), 1);
    assert_eq!(committed(second.await), 2);
    assert!(matches!(
        seen.await,
        Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
    ));
}

// A read that waits in its pool while a group commits sees none of the group, whose disk sync
// comes last.
#[tokio::test]
async fn pooled_read_precedes() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    storage.persist_policy = FjallPersistPolicy::SyncAll;
    let (pool, held) = crossfire::mpmc::bounded_blocking(1);
    storage.read_pool = pool;
    let node = (&handle, &receivers);
    let txns = [
        begin(&mut storage, node).await,
        begin(&mut storage, node).await,
    ];
    run(&mut storage, node, write("first", txns[0])).await;
    let _seen = queue(&handle, read("first", None)).await;
    let mut slow_queue = SlowQueueAggregator::default();
    for item in waiting(&receivers) {
        storage.forward_read((item, None), StoragePriority::Foreground, &mut slow_queue);
    }
    let answers = [
        commit(&handle, txns[0]).await,
        commit(&handle, txns[1]).await,
    ];
    storage.commit_waiting(waiting(&receivers), &mut slow_queue);
    let ((effect, ..), txn) = held.recv().unwrap();
    let row = run_read(&storage.store, txn.as_ref(), effect);
    assert!(
        matches!(row, StorageEvent::ReadResult { value: None, .. }),
        "the read shows a commit from before its sync: {row:?}"
    );
    for answer in answers {
        committed(answer.await);
    }
}

// The end of a read transaction joins no group, so it causes no sync and fails with none.
#[tokio::test]
async fn reads_skip_group() {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker(&dir, &handle);
    storage.persist_policy = FjallPersistPolicy::SyncAll;
    let mut txns = Vec::new();
    for _ in 0..2 {
        let start = StorageEffect::StartTransaction { read: true };
        let started = run(&mut storage, (&handle, &receivers), start).await;
        let StorageEvent::TransactionStarted { txn_id } = started else {
            panic!("the transaction starts: {started:?}");
        };
        txns.push(txn_id);
    }
    let mut ends = Vec::new();
    for txn_id in txns {
        ends.push(commit(&handle, txn_id).await);
    }
    let rest = storage.commit_waiting(waiting(&receivers), &mut SlowQueueAggregator::default());
    assert_eq!(rest.len(), 2);
    serve(&mut storage, rest);
    for end in ends {
        committed(end.await);
    }
}

// Nobody hears of a commit whose shared sync failed.
#[tokio::test]
async fn failed_sync_refuses() {
    every_kind(fail_sync).await;
}

async fn fail_sync(kind: DatabaseKind) {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker_on(kind, &dir, &handle);
    storage.persist_policy = FjallPersistPolicy::SyncAll;
    let node = (&handle, &receivers);
    let txns = [
        begin(&mut storage, node).await,
        begin(&mut storage, node).await,
    ];
    run(&mut storage, node, write("first", txns[0])).await;
    run(&mut storage, node, write("second", txns[1])).await;
    let answers = [
        commit(&handle, txns[0]).await,
        commit(&handle, txns[1]).await,
    ];
    probe::REFUSED.set(true);
    let rest = storage.commit_waiting(waiting(&receivers), &mut SlowQueueAggregator::default());
    assert!(rest.is_empty() && !probe::REFUSED.get());
    for answer in answers {
        let error = StorageError::CommitFailed;
        assert_eq!(answer.await, Event::Storage(StorageEvent::Error { error }));
    }
}

// A commit never overtakes an effect of its own transaction that waits before it.
#[tokio::test]
async fn commit_follows_writes() {
    every_kind(commit_after_write).await;
}

async fn commit_after_write(kind: DatabaseKind) {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker_on(kind, &dir, &handle);
    storage.persist_policy = FjallPersistPolicy::SyncAll;
    let node = (&handle, &receivers);
    let own = begin(&mut storage, node).await;
    let other = begin(&mut storage, node).await;
    run(&mut storage, node, write("other", other)).await;

    let late = queue(&handle, write("late", own)).await;
    let follows = commit(&handle, own).await;
    let free = commit(&handle, other).await;
    let rest = storage.commit_waiting(waiting(&receivers), &mut SlowQueueAggregator::default());
    assert_eq!(rest.len(), 2);
    serve(&mut storage, rest);
    late.await;
    assert_eq!(committed(free.await), 1);
    assert_eq!(committed(follows.await), 2);
    let stored = run(&mut storage, node, read("late", None)).await;
    assert!(matches!(
        stored,
        StorageEvent::ReadResult { value: Some(_), .. }
    ));
}

// Buffered commits do not wait for the disk, so nothing is reordered for them.
#[tokio::test]
async fn buffered_keeps_order() {
    every_kind(async |kind| keep_order(kind, FjallPersistPolicy::Buffer).await).await;
}

// Sharing cheap syncs gains nothing, so nothing is reordered for them either.
#[tokio::test]
async fn cheap_keeps_order() {
    keep_order(DatabaseKind::Memory, FjallPersistPolicy::SyncAll).await;
}

async fn keep_order(kind: DatabaseKind, policy: FjallPersistPolicy) {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker_on(kind, &dir, &handle);
    storage.persist_policy = policy;
    let node = (&handle, &receivers);
    let txns = [
        begin(&mut storage, node).await,
        begin(&mut storage, node).await,
    ];
    let answers = [
        commit(&handle, txns[0]).await,
        commit(&handle, txns[1]).await,
    ];
    let rest = storage.commit_waiting(waiting(&receivers), &mut SlowQueueAggregator::default());
    assert_eq!(rest.len(), 2);
    serve(&mut storage, rest);
    for answer in answers {
        committed(answer.await);
    }
}
