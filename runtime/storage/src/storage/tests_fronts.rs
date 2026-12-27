//! Tests that a scan which starts at the front of a queue finds every row, wherever it was stored.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::{CommitPart, StoragePort};
use aruna_core::keyspaces::{
    LINK_CHANGE_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE, SCHEDULE_INDEX_KEYSPACE,
    SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::structs::execution::job::identity::{DUE_INDEX_PREFIX, LEASE_INDEX_PREFIX};
use byteview::ByteView;
use commonstorage::{DatabaseKind, Durability, KeyspaceOptions};
use tempfile::tempdir;
use ulid::Ulid;

use super::handle::StorageHandle;
use super::queue_fronts::{QueueFronts, scanned_queue};
use super::tests::{commit_transaction, every_kind, open_kind, start_write_transaction};

const JOBS: &str = MATERIALIZATION_JOB_KEYSPACE;
/// The queues whose rows the sync commit of a backend ends beside its own.
const ATTACHED: [&str; 2] = [SYNC_OUTBOX_KEYSPACE, LINK_CHANGE_KEYSPACE];

/// What a backend publishes with its commit: here nothing.
pub(super) struct Silent;

impl CommitPart for Silent {
    fn durability(&self) -> Durability {
        Durability::Buffer
    }

    fn publish(self: Box<Self>) {}

    fn refuse(self: Box<Self>, _error: &commonstorage::Error) {}
}

fn key(byte: u8) -> ByteView {
    ByteView::from(vec![byte])
}

fn scan(key_space: &'static str, prefix: &[u8], limit: usize) -> StorageEffect {
    StorageEffect::Iter {
        key_space,
        prefix: Some(ByteView::from(prefix)),
        start: None,
        limit,
        txn_id: None,
    }
}

fn jobs_queue() -> usize {
    scanned_queue(&scan(JOBS, b"", 1)).expect("the jobs are a queue")
}

/// The keys a scan from the start of a queue answers.
async fn scanned(handle: &StorageHandle, key_space: &'static str, prefix: &[u8]) -> Vec<ByteView> {
    match handle
        .send_storage_effect(scan(key_space, prefix, 1024))
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => {
            values.into_iter().map(|(key, _)| key).collect()
        }
        other => panic!("unexpected scan answer: {other:?}"),
    }
}

async fn store(handle: &StorageHandle, rows: Vec<(&'static str, ByteView)>, txn_id: Option<Ulid>) {
    let value = ByteView::from(vec![1]);
    let writes = (rows.into_iter())
        .map(|(space, key)| (space, key, value.clone()))
        .collect();
    let write = StorageEffect::BatchWrite { writes, txn_id };
    let event = handle.send_storage_effect(write).await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));
}

async fn remove(handle: &StorageHandle, key_space: &'static str, key: ByteView) {
    let deletes = vec![(key_space, key)];
    let delete = StorageEffect::BatchDelete {
        deletes,
        txn_id: None,
    };
    let event = handle.send_storage_effect(delete).await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchDeleteResult { .. })
    ));
}

fn front(handle: &StorageHandle, key_space: &'static str) -> Option<ByteView> {
    let cache = handle.cache.as_deref().expect("the handle keeps fronts");
    let queue = scanned_queue(&scan(key_space, b"", 1)).expect("the keyspace is a queue");
    cache.fronts.begin_scan(queue).first.clone()
}

/// Stores and deletes rows of a queue in the transaction of a backend, as the sync commit does,
/// and gives it back uncommitted.
async fn change_attached(
    handle: &StorageHandle,
    key_space: &'static str,
    stored: Option<ByteView>,
    deleted: Option<ByteView>,
) -> Ulid {
    let db = handle.database().expect("the handle has a database");
    let own = db
        .keyspace("sync/rows", KeyspaceOptions::default())
        .unwrap();
    let mut txn = db.transaction().unwrap();
    txn.insert(&own, "event", "event");
    let mut owner = StoragePort::attach(handle, txn, Box::new(Silent)).unwrap();
    let txn_id = owner.id().unwrap();
    if let Some(row) = stored {
        store(handle, vec![(key_space, row)], Some(txn_id)).await;
    }
    if let Some(row) = deleted {
        let delete = StorageEffect::Delete {
            key_space,
            key: row,
            txn_id: Some(txn_id),
        };
        let event = handle.send_storage_effect(delete).await;
        let deleted = matches!(event, Event::Storage(StorageEvent::DeleteResult { .. }));
        assert!(deleted, "{event:?}");
    }
    owner.finish();
    txn_id
}

// Every kind of change in random order: after each one, a scan finds exactly the stored rows.
#[tokio::test]
async fn scans_match_rows() {
    every_kind(async |kind| {
        let dir = tempdir().unwrap();
        let handle = open_kind(kind, dir.path());
        let mut rows = BTreeMap::new();
        let mut random = 7u64;
        for step in 0..600 {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let row = key((random >> 40) as u8 % 64);
            match (random >> 33) % 8 {
                0 => {
                    store(&handle, vec![(JOBS, row.clone())], None).await;
                    rows.insert(row, ());
                }
                1 => {
                    let txn_id = start_write_transaction(&handle).await;
                    store(&handle, vec![(JOBS, row.clone())], Some(txn_id)).await;
                    // The scan between the write and its commit finds nothing of it.
                    assert_eq!(
                        scanned(&handle, JOBS, b"").await,
                        Vec::from_iter(rows.keys().cloned())
                    );
                    commit_transaction(&handle, txn_id).await;
                    rows.insert(row, ());
                }
                // Mostly the first row goes, as in a queue.
                2..=5 => {
                    if let Some((first, ())) = rows.pop_first() {
                        remove(&handle, JOBS, first).await;
                    }
                }
                _ => {
                    remove(&handle, JOBS, row.clone()).await;
                    rows.remove(&row);
                }
            }
            let found = scanned(&handle, JOBS, b"").await;
            assert_eq!(found, Vec::from_iter(rows.keys().cloned()), "step {step}");
            if let Some(first) = found.first() {
                assert_eq!(front(&handle, JOBS).as_ref(), Some(first));
            }
        }
    })
    .await;
}

// The sync commit of a backend changes queue rows in a transaction it opened itself: a scan finds
// what it stored, also before the front, and none of it before the commit.
#[tokio::test]
async fn attached_rows_found() {
    every_kind(async |kind| {
        let dir = tempdir().unwrap();
        let handle = open_kind(kind, dir.path());
        for space in ATTACHED {
            let (mut rows, mut random) = (BTreeSet::new(), 11u64);
            for step in 0..300 {
                random = random
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                let stored = (random >> 33)
                    .is_multiple_of(2)
                    .then(|| key((random >> 40) as u8 % 64));
                // The drain read this row before, so the commit ends it.
                let ended = rows.first().cloned();
                let before = Vec::from_iter(rows.iter().cloned());
                let txn_id = change_attached(&handle, space, stored.clone(), ended.clone()).await;
                assert_eq!(scanned(&handle, space, b"").await, before, "step {step}");
                commit_transaction(&handle, txn_id).await;
                rows.extend(stored);
                if let Some(ended) = ended {
                    rows.remove(&ended);
                }
                // A row of the node alone may come between two commits of the backend.
                if step % 5 == 0 {
                    let row = key((random >> 48) as u8 % 64);
                    store(&handle, vec![(space, row.clone())], None).await;
                    rows.insert(row);
                }
                let found = scanned(&handle, space, b"").await;
                assert_eq!(found, Vec::from_iter(rows.iter().cloned()), "step {step}");
                if let Some(first) = found.first() {
                    assert_eq!(front(&handle, space).as_ref(), Some(first));
                }
            }
        }
    })
    .await;
}

// Each prefix of the job schedule is a queue of its own.
#[tokio::test]
async fn prefixes_keep_fronts() {
    let dir = tempdir().unwrap();
    let handle = open_kind(commonstorage::DatabaseKind::Fjall, dir.path());
    let row = |prefix: &[u8], byte: u8| ByteView::from([prefix, &[byte]].concat());
    let space = SCHEDULE_INDEX_KEYSPACE;
    let (due, lease) = (DUE_INDEX_PREFIX, LEASE_INDEX_PREFIX);
    assert!(scanned(&handle, space, due).await.is_empty());
    assert!(scanned(&handle, space, lease).await.is_empty());
    let rows = vec![(space, row(due, 9)), (space, row(lease, 3))];
    store(&handle, rows, None).await;
    assert_eq!(scanned(&handle, space, due).await, [row(due, 9)]);
    remove(&handle, space, row(due, 9)).await;
    assert!(scanned(&handle, space, due).await.is_empty());
    assert_eq!(scanned(&handle, space, lease).await, [row(lease, 3)]);
    // A clock set back stores an earlier key.
    store(&handle, vec![(space, row(due, 2))], None).await;
    assert_eq!(scanned(&handle, space, due).await, [row(due, 2)]);
}

// Many callers store rows while one scans: a row whose store was answered before a scan began is
// in it, in whatever order the keys came.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stored_rows_found() {
    for (space, attached) in [(JOBS, false), (SYNC_OUTBOX_KEYSPACE, true)] {
        every_kind(async |kind| scan_beside_writers(kind, space, attached).await).await;
    }
}

/// Four writers store rows, `attached` to a backend for half of them, while the queue is scanned.
async fn scan_beside_writers(kind: DatabaseKind, space: &'static str, attached: bool) {
    let dir = tempdir().unwrap();
    let handle = open_kind(kind, dir.path());
    let stored = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let writers = (0..4u16).map(|writer| {
        let (handle, stored) = (handle.clone(), stored.clone());
        tokio::spawn(async move {
            for turn in (0..200u16).rev() {
                let row = ByteView::from((turn * 4 + writer).to_be_bytes().to_vec());
                if attached && writer % 2 == 0 {
                    let txn_id = change_attached(&handle, space, Some(row.clone()), None).await;
                    commit_transaction(&handle, txn_id).await;
                } else {
                    store(&handle, vec![(space, row.clone())], None).await;
                }
                stored.lock().unwrap().push(row);
            }
        })
    });
    let writers: Vec<_> = writers.collect();
    while !writers.iter().all(|writer| writer.is_finished()) {
        let before = stored.lock().unwrap().clone();
        let found = scanned(&handle, space, b"").await;
        for row in before {
            assert!(found.contains(&row), "the scan misses {row:?}");
        }
    }
    for writer in writers {
        writer.await.unwrap();
    }
    assert_eq!(scanned(&handle, space, b"").await.len(), 800);
}

/// A front at `first` with nothing running.
fn found_at(first: u8) -> QueueFronts {
    let fronts = QueueFronts::default();
    fronts.begin_scan(jobs_queue()).finish(Some(&key(first)));
    fronts
}

fn first(fronts: &QueueFronts) -> Option<ByteView> {
    fronts.begin_scan(jobs_queue()).first.clone()
}

#[test]
fn earlier_commit_lowers() {
    let fronts = found_at(7);
    assert_eq!(first(&fronts), Some(key(7)));
    fronts.begin_commit([(jobs_queue(), &key(9))].into_iter());
    assert_eq!(first(&fronts), Some(key(7)));
    fronts.begin_commit([(jobs_queue(), &key(2))].into_iter());
    assert_eq!(first(&fronts), Some(key(2)));
}

// A scan may miss the rows of a commit that runs beside it, so its end never passes them.
#[test]
fn running_commit_holds() {
    let row = [(jobs_queue(), key(4))];
    let rows = || row.iter().map(|(queue, key)| (*queue, key));
    // The commit begins during the scan.
    let fronts = found_at(1);
    let scan = fronts.begin_scan(jobs_queue());
    fronts.begin_commit(rows());
    fronts.end_commit(rows());
    scan.finish(Some(&key(8)));
    assert_eq!(first(&fronts), Some(key(4)));
    // The commit began before the scan and ends during it.
    let fronts = found_at(1);
    fronts.begin_commit(rows());
    let scan = fronts.begin_scan(jobs_queue());
    fronts.end_commit(rows());
    scan.finish(None);
    assert_eq!(first(&fronts), Some(key(4)));
    // Once it ended, a later scan passes its row when that is gone.
    fronts.begin_scan(jobs_queue()).finish(Some(&key(8)));
    assert_eq!(first(&fronts), Some(key(8)));
}

#[test]
fn stopped_scan_ignored() {
    let fronts = found_at(3);
    drop(fronts.begin_scan(jobs_queue()));
    assert_eq!(first(&fronts), Some(key(3)));
    // A scan that began earlier and saw less never moves the front back.
    let slow = fronts.begin_scan(jobs_queue());
    fronts.begin_scan(jobs_queue()).finish(Some(&key(6)));
    slow.finish(Some(&key(5)));
    assert_eq!(first(&fronts), Some(key(6)));
}

#[test]
fn only_starts_count() {
    let mut later = scan(JOBS, b"", 1);
    if let StorageEffect::Iter { start, .. } = &mut later {
        *start = Some(aruna_core::effects::IterStart::After(key(1)));
    }
    let mut snapshot = scan(JOBS, b"", 1);
    if let StorageEffect::Iter { txn_id, .. } = &mut snapshot {
        *txn_id = Some(Ulid::from_parts(1, 1));
    }
    for effect in [
        later,
        snapshot,
        scan(JOBS, b"", 0),
        scan(JOBS, b"document", 1),
        scan("rows", b"", 1),
    ] {
        assert_eq!(scanned_queue(&effect), None, "{effect:?}");
    }
}

// One commit moves the only row before the place where a waiting scan starts. The queue was never
// empty, so no answer says so.
#[tokio::test]
async fn scan_survives_move() {
    every_kind(async |kind| {
        let dir = tempdir().unwrap();
        let handle = open_kind(kind, dir.path());
        store(&handle, vec![(JOBS, key(2))], None).await;
        assert_eq!(scanned(&handle, JOBS, b"").await, [key(2)]);

        let calls = std::sync::Arc::new(super::joined::JoinedCalls::default());
        let mut page = Box::pin(scanned(&handle, JOBS, b""));
        calls.scope(super::tests::poll_queued(&mut page)).await;
        let txn = change_attached(&handle, JOBS, Some(key(1)), Some(key(2))).await;
        commit_transaction(&handle, txn).await;
        handle.answer_set(calls.take()).await;

        assert_eq!(page.await, [key(1)]);
        assert_eq!(scanned(&handle, JOBS, b"").await, [key(1)]);
    })
    .await;
}
