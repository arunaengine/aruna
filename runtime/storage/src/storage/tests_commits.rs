//! Tests that commits waiting together share one sync and keep their order and answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::pin::Pin;

use aruna_core::effects::StorageEffect;
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::USAGE_STATS_KEYSPACE;
use aruna_core::structs::storage::usage::{UsageCounters, UsageDelta};
use byteview::ByteView;
use commonstorage::{DatabaseKind, Error, ErrorKind, Failure};
use tempfile::tempdir;
use ulid::Ulid;

use super::handle::{EffectHandle, StorageHandle, StorageReceivers};
use super::persistence::FjallPersistPolicy;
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
    let syncs = storage.store.db.sync_count();
    let rest = storage.commit_waiting(waiting(&receivers), &mut SlowQueueAggregator::default());
    let shared = storage.store.db.sync_count() - syncs;
    assert_eq!(shared, 1, "the group is one commit");
    assert_eq!(rest.len(), 1);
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
    let syncs = storage.store.db.sync_count();
    storage.serve_bulk_commit(&receivers, opener, &mut SlowQueueAggregator::default());
    let shared = storage.store.db.sync_count() - syncs;
    assert_eq!(shared, 1, "the group is one commit");
    assert_eq!(committed(first.await), 1);
    assert_eq!(committed(second.await), 2);
    assert!(matches!(
        seen.await,
        Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
    ));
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

// Every member of a commit with an unknown outcome hears that it is unknown.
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
    let refused = Error::new(ErrorKind::Io, "refused by the test");
    storage.store.db.fail_next(Failure::AfterChange, refused);
    let rest = storage.commit_waiting(waiting(&receivers), &mut SlowQueueAggregator::default());
    assert!(rest.is_empty());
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

// Commits join under every policy, since one commit costs less than many.
#[tokio::test]
async fn every_policy_joins() {
    every_kind(async |kind| join_commits(kind, FjallPersistPolicy::Buffer).await).await;
    join_commits(DatabaseKind::Memory, FjallPersistPolicy::SyncAll).await;
}

async fn join_commits(kind: DatabaseKind, policy: FjallPersistPolicy) {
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
    assert!(rest.is_empty());
    for answer in answers {
        committed(answer.await);
    }
}

// Two uploads that both read a quota counter never both pass, and changes that nobody read add up
// in their order, each clamped on its own.
#[tokio::test]
async fn counters_join_ordered() {
    every_kind(join_counters).await;
}

async fn join_counters(kind: DatabaseKind) {
    let dir = tempdir().unwrap();
    let (handle, receivers) = StorageHandle::new();
    let mut storage = worker_on(kind, &dir, &handle);
    let node = (&handle, &receivers);
    let key = ByteView::from(&b"group"[..]);
    let change = |txn_id, bytes| StorageEffect::AddUsage {
        key_space: USAGE_STATS_KEYSPACE,
        deltas: vec![(
            key.clone(),
            UsageDelta {
                logical_bytes: bytes,
                ..UsageDelta::default()
            },
        )],
        buckets: Vec::new(),
        txn_id,
    };
    let counter = |txn_id| StorageEffect::Read {
        key_space: USAGE_STATS_KEYSPACE,
        key: key.clone(),
        txn_id,
    };
    let mut txns = Vec::new();
    for _ in 0..4 {
        txns.push(begin(&mut storage, node).await);
    }
    // The first two read the quota counter as an upload does; the others only change it.
    run(&mut storage, node, counter(Some(txns[0]))).await;
    run(&mut storage, node, counter(Some(txns[1]))).await;
    for (txn_id, bytes) in txns.iter().zip([8, 8, -20, 5]) {
        run(&mut storage, node, change(*txn_id, bytes)).await;
    }
    let mut answers = Vec::new();
    for txn_id in &txns {
        answers.push(commit(&handle, *txn_id).await);
    }
    let rest = storage.commit_waiting(waiting(&receivers), &mut SlowQueueAggregator::default());
    assert!(rest.is_empty());
    let mut outcomes = Vec::new();
    for answer in answers {
        outcomes.push(answer.await);
    }
    let lost = StorageError::TransactionConflict;
    assert_eq!(
        outcomes.remove(1),
        Event::Storage(StorageEvent::Error { error: lost })
    );
    for outcome in outcomes {
        committed(outcome);
    }
    let StorageEvent::ReadResult {
        value: Some(row), ..
    } = run(&mut storage, node, counter(None)).await
    else {
        panic!("the counter is stored");
    };
    // 8, then 20 less stops at zero, then 5 more; one sum would have stopped at zero.
    assert_eq!(UsageCounters::from_bytes(&row).unwrap().logical_bytes, 5);
}
