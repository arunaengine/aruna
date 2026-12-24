//! Tests transactions a backend attaches: their part ends once, in commit order, with the outcome
//! of its rows, whatever happens to the caller, the storage or the commit.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use aruna_core::effects::StorageEffect;
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::{CommitPart, StoragePort, TransactionOwner};
use aruna_core::keyspaces::{S3_BUCKET_KEYSPACE, USAGE_PREIMAGE_KEYSPACE, USAGE_STATS_KEYSPACE};
use byteview::ByteView;
use commonstorage::{
    Database, DatabaseKind, Durability, Error, ErrorKind, Failure, KeyspaceOptions, Readable,
};
use parking_lot::Mutex;
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

use super::handle::{CleanupKind, EffectHandle, StorageHandle, StorageReceivers};
use super::memory::MemoryStorage;
use super::persistence::FjallPersistPolicy;
use super::tests::{every_kind, poll_queued, worker_on};
use super::worker::{FjallStorage, SlowQueueAggregator};

/// The keyspace of the backend, and one of the node.
const BACKEND: &str = "sync/rows";
const SPACE: &str = "attached";

type Log = Arc<Mutex<Vec<String>>>;
type Answer = Pin<Box<dyn Future<Output = Event>>>;

/// Notes how the storage thread ended it.
struct Part {
    name: &'static str,
    durability: Durability,
    log: Log,
    /// Told whether any answer was given when the part was published.
    handle: StorageHandle,
}

impl Part {
    fn note(&self, what: &str) {
        self.log.lock().push(format!("{} {what}", self.name));
    }
}

impl CommitPart for Part {
    fn durability(&self) -> Durability {
        self.durability
    }

    fn publish(self: Box<Self>) {
        let pending = self.handle.transaction_cleanup.lock();
        let answered = |kind| matches!(kind, CleanupKind::Committed(_) | CleanupKind::Aborted);
        assert!(!pending.values().any(|entry| answered(entry.kind)));
        drop(pending);
        self.note("published");
    }

    fn refuse(self: Box<Self>, error: &Error) {
        self.note(match error.is_unapplied() {
            true => "refused",
            false => "unknown",
        });
    }
}

impl Drop for Part {
    fn drop(&mut self) {
        self.note("ended");
    }
}

/// A worker the test drives, with the log of its attached parts.
struct Node {
    _dir: TempDir,
    handle: StorageHandle,
    receivers: StorageReceivers,
    storage: FjallStorage,
    log: Log,
}

impl Node {
    fn open(kind: DatabaseKind) -> Self {
        let dir = tempdir().unwrap();
        let (mut handle, receivers) = StorageHandle::new();
        handle.staged = Some(Arc::default());
        let storage = worker_on(kind, &dir, &handle);
        Self {
            _dir: dir,
            handle,
            receivers,
            storage,
            log: Log::default(),
        }
    }

    fn db(&self) -> Database {
        self.storage.store.db.clone()
    }

    /// Attaches a transaction that reads the backend rows `reads` and writes the row `name`.
    fn attach(&self, name: &'static str, reads: &[&str]) -> TransactionOwner {
        attach(&self.handle, &self.db(), (name, reads), &self.log)
    }

    /// Queues the commit of `txn_id` with a row of the node beside those of the backend.
    async fn commit(&self, name: &str, txn_id: Ulid) -> Answer {
        commit_on(self.handle.clone(), name, txn_id).await
    }

    fn waiting(&mut self) -> Vec<EffectHandle> {
        let waiting = std::iter::from_fn(|| self.receivers.foreground.try_recv().ok());
        let mut waiting: Vec<_> = waiting.collect();
        waiting.iter_mut().for_each(|item| self.storage.admit(item));
        waiting
    }

    /// Serves everything that waits as the storage thread does.
    fn serve(&mut self) {
        let waiting = self.waiting();
        let slow = &mut SlowQueueAggregator::default();
        for item in self.storage.commit_waiting(waiting, slow) {
            self.storage.process_single(item, slow);
        }
    }

    fn taken(&self) -> Vec<String> {
        std::mem::take(&mut self.log.lock())
    }

    /// Whether the rows `name` of the backend and of the node are both there; never one alone.
    fn holds(&self, name: &str) -> bool {
        let snapshot = self.db().snapshot();
        let row = |space| {
            let space = self.db().existing_keyspace(space).unwrap();
            space.is_some_and(|space| snapshot.contains_key(&space, name).unwrap())
        };
        let backend = row(BACKEND);
        assert_eq!(backend, row(SPACE), "{name} is there in part");
        backend
    }
}

/// Queues the commit on the lane of `handle`.
async fn commit_on(handle: StorageHandle, name: &str, txn_id: Ulid) -> Answer {
    let write = StorageEffect::Write {
        key_space: SPACE,
        key: ByteView::from(name.as_bytes()),
        value: ByteView::from(&b"node"[..]),
        txn_id: Some(txn_id),
    };
    assert!(matches!(
        handle.send_storage_effect(write).await,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    let commit = StorageEffect::CommitTransaction { txn_id };
    let mut answer = Box::pin(async move { handle.send_storage_effect(commit).await });
    poll_queued(&mut answer).await;
    answer
}

fn attach(
    handle: &StorageHandle,
    db: &Database,
    (name, reads): (&'static str, &[&str]),
    log: &Log,
) -> TransactionOwner {
    let rows = db.keyspace(BACKEND, KeyspaceOptions::default()).unwrap();
    let mut txn = db.transaction().unwrap();
    for key in reads {
        txn.get(&rows, key).unwrap();
    }
    txn.insert(&rows, name, "backend");
    let part = Part {
        name,
        durability: Durability::Buffer,
        log: log.clone(),
        handle: handle.clone(),
    };
    StoragePort::attach(handle, txn, Box::new(part)).expect("storage takes the transaction")
}

fn failed(event: Event) -> StorageError {
    match event {
        Event::Storage(StorageEvent::Error { error }) => error,
        other => panic!("the commit fails: {other:?}"),
    }
}

fn committed(event: Event) {
    let done = matches!(
        event,
        Event::Storage(StorageEvent::TransactionCommitted { .. })
    );
    assert!(done, "the commit succeeds: {event:?}");
}

fn finish(owner: &mut TransactionOwner) -> Ulid {
    let txn_id = owner.id().expect("the transaction is open");
    owner.finish();
    txn_id
}

// Members of one group publish in their order before anyone is answered. One that read what an
// earlier member wrote is refused, and neither its rows nor those of the node stay.
#[tokio::test]
async fn parts_end_ordered() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        let mut answers = Vec::new();
        for (name, reads) in [
            ("first", &[][..]),
            ("lost", &["first"]),
            ("last", &["other"]),
        ] {
            let txn_id = finish(&mut node.attach(name, reads));
            answers.push(node.commit(name, txn_id).await);
        }
        let commits = node.db().sequence().unwrap();
        node.serve();
        assert!(node.db().sequence().unwrap() > commits);
        assert_eq!(
            node.taken(),
            [
                "first published",
                "first ended",
                "lost refused",
                "lost ended",
                "last published",
                "last ended"
            ]
        );
        let last = answers.pop().unwrap();
        let lost = failed(answers.pop().unwrap().await);
        assert_eq!(lost, StorageError::TransactionConflict);
        committed(answers.pop().unwrap().await);
        committed(last.await);
        assert!(node.holds("first") && !node.holds("lost") && node.holds("last"));
    })
    .await;
}

// A failed commit tells every part whether its rows may be there, and the callers hear the same.
#[tokio::test]
async fn outcomes_reach_parts() {
    every_kind(async |kind| {
        for (failure, told) in [
            (Failure::Unapplied, "refused"),
            (Failure::AfterChange, "unknown"),
        ] {
            let mut node = Node::open(kind);
            let mut answers = Vec::new();
            for name in ["first", "second"] {
                let txn_id = finish(&mut node.attach(name, &[]));
                answers.push(node.commit(name, txn_id).await);
            }
            let error = Error::new(ErrorKind::Io, "failed by the test");
            node.db().fail_next(failure, error);
            node.serve();
            let expected = ["first", "second"]
                .map(|name| [format!("{name} {told}"), format!("{name} ended")])
                .concat();
            assert_eq!(node.taken(), expected);
            for (answer, name) in answers.into_iter().zip(["first", "second"]) {
                let error = failed(answer.await);
                let unknown = failure == Failure::AfterChange;
                assert_eq!(error == StorageError::CommitFailed, unknown, "{error:?}");
                assert_eq!(node.holds(name), unknown);
            }
        }
    })
    .await;
}

// A backend marks a transaction it filled in part with a row no database takes. Its commit fails
// also when nothing else was written.
#[tokio::test]
async fn broken_rows_refused() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        let rows = node.db().keyspace(BACKEND, KeyspaceOptions::default());
        let mut txn = node.db().transaction().unwrap();
        txn.insert(rows.unwrap(), "", "");
        let part = Part {
            name: "broken",
            durability: Durability::Buffer,
            log: node.log.clone(),
            handle: node.handle.clone(),
        };
        let owner = StoragePort::attach(&node.handle, txn, Box::new(part));
        let txn_id = finish(&mut owner.unwrap());
        let commit = StorageEffect::CommitTransaction { txn_id };
        let handle = node.handle.clone();
        let mut answer = Box::pin(handle.send_storage_effect(commit));
        poll_queued(&mut answer).await;
        node.serve();
        let error = failed(answer.await);
        assert!(matches!(error, StorageError::RolledBack(_)), "{error:?}");
        assert_eq!(node.taken(), ["broken refused", "broken ended"]);
    })
    .await;
}

// A commit that was queued runs without its caller. An owner that leaves before takes the part and
// its rows along, also once the storage thread knows the transaction.
#[tokio::test]
async fn gone_callers_settle() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        let txn_id = finish(&mut node.attach("queued", &[]));
        drop(node.commit("queued", txn_id).await);
        node.serve();
        assert_eq!(node.taken(), ["queued published", "queued ended"]);
        assert!(node.holds("queued"));

        drop(node.attach("unsent", &[]));
        assert_eq!(node.taken(), ["unsent ended"]);

        let owner = node.attach("known", &[]);
        let read = StorageEffect::Read {
            key_space: SPACE,
            key: ByteView::from(&b"queued"[..]),
            txn_id: owner.id(),
        };
        let handle = node.handle.clone();
        let mut answer = Box::pin(handle.send_storage_effect(read));
        poll_queued(&mut answer).await;
        node.serve();
        answer.await;
        assert!(node.taken().is_empty());
        drop(owner);
        node.serve();
        assert_eq!(node.taken(), ["known ended"]);
        assert!(!node.holds("known"));
        assert_eq!(node.handle.pending_transactions(), 0);
    })
    .await;
}

// Storage that closes takes no transaction, and the fence of the drain ends one that waits.
#[tokio::test]
async fn shutdown_ends_parts() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        let txn_id = finish(&mut node.attach("fenced", &[]));
        let answer = node.commit("fenced", txn_id).await;
        node.handle.close_writes();
        node.handle.fence_mutations();
        node.serve();
        assert_eq!(failed(answer.await), StorageError::Closed);
        assert_eq!(node.taken(), ["fenced ended"]);
        assert!(!node.holds("fenced"));

        let part = Part {
            name: "late",
            durability: Durability::Buffer,
            log: node.log.clone(),
            handle: node.handle.clone(),
        };
        let txn = node.db().transaction().unwrap();
        let late = StoragePort::attach(&node.handle, txn, Box::new(part));
        assert!(matches!(late, Err(StorageError::Closed)));
        assert_eq!(node.taken(), ["late ended"]);
        assert_eq!(node.handle.pending_transactions(), 0);
    })
    .await;
}

// A panic in the commit takes the storage thread down, but no part stays behind it.
#[tokio::test]
async fn panic_ends_parts() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        for name in ["first", "second"] {
            let txn_id = finish(&mut node.attach(name, &[]));
            drop(node.commit(name, txn_id).await);
        }
        let error = Error::new(ErrorKind::Io, "panicked by the test");
        node.db().fail_next(Failure::Panic, error);
        let served = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| node.serve()));
        assert!(served.is_err());
        let mut ended = node.taken();
        ended.sort();
        assert_eq!(ended, ["first ended", "second ended"]);
        assert!(!node.holds("first") && !node.holds("second"));
    })
    .await;
}

// The whole group is as durable as its most demanding part, whatever the policy of the node.
#[tokio::test]
async fn strongest_durability_wins() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        node.storage.persist_policy = FjallPersistPolicy::Buffer;
        for (durability, syncs) in [(Durability::Buffer, 0), (Durability::SyncAll, 1)] {
            let plain = finish(&mut node.attach("plain", &[]));
            drop(node.commit("plain", plain).await);
            let rows = node.db().keyspace(BACKEND, KeyspaceOptions::default());
            let mut txn = node.db().transaction().unwrap();
            txn.insert(rows.unwrap(), "strict", "backend");
            let part = Part {
                name: "strict",
                durability,
                log: node.log.clone(),
                handle: node.handle.clone(),
            };
            let owner = StoragePort::attach(&node.handle, txn, Box::new(part));
            let txn_id = finish(&mut owner.unwrap());
            drop(node.commit("strict", txn_id).await);
            let before = node.db().sync_count();
            node.serve();
            assert_eq!(node.db().sync_count() - before, syncs, "{durability:?}");
        }
    })
    .await;
}

// Two backends share one transaction: both parts end in their order with the outcome of its rows,
// and the commit is as durable as the more demanding one asks.
#[tokio::test]
async fn shared_transaction_ends() {
    every_kind(async |kind| {
        for (failure, told) in [
            (None, "published"),
            (Some(Failure::Unapplied), "refused"),
            (Some(Failure::AfterChange), "unknown"),
        ] {
            let mut node = Node::open(kind);
            node.storage.persist_policy = FjallPersistPolicy::Buffer;
            let part = |name, durability| -> Box<dyn CommitPart> {
                Box::new(Part {
                    name,
                    durability,
                    log: node.log.clone(),
                    handle: node.handle.clone(),
                })
            };
            let parts = vec![
                part("graph", Durability::Buffer),
                part("sync", Durability::SyncAll),
            ];
            let rows = node.db().keyspace(BACKEND, KeyspaceOptions::default());
            let mut txn = node.db().transaction().unwrap();
            txn.insert(rows.unwrap(), "shared", "backend");
            let owner = StoragePort::attach(&node.handle, txn, Box::new(parts));
            let txn_id = finish(&mut owner.unwrap());
            let answer = node.commit("shared", txn_id).await;
            if let Some(failure) = failure {
                let error = Error::new(ErrorKind::Io, "failed by the test");
                node.db().fail_next(failure, error);
            }
            let before = node.db().sync_count();
            node.serve();
            let ended = ["graph", "sync"].map(|name| [told, "ended"].map(|end| [name, end]));
            let ended = ended.concat().into_iter().map(|words| words.join(" "));
            assert_eq!(node.taken(), ended.collect::<Vec<_>>());
            assert_eq!(node.holds("shared"), told != "refused");
            match failure {
                None => {
                    committed(answer.await);
                    assert_eq!(node.db().sync_count() - before, 1);
                }
                Some(_) => drop(failed(answer.await)),
            }
        }
    })
    .await;
}

// The storage in memory ends attached transactions the same way, and a reopen finds their rows.
#[tokio::test]
async fn memory_ends_parts() {
    let (handle, log) = (MemoryStorage::open(), Log::default());
    let db = StoragePort::database(&handle).unwrap();
    let mut won = attach(&handle, &db, ("won", &["key"]), &log);
    let mut lost = attach(&handle, &db, ("lost", &["won"]), &log);
    drop(attach(&handle, &db, ("left", &[]), &log));
    for owner in [&mut won, &mut lost] {
        let txn_id = finish(owner);
        let commit = StorageEffect::CommitTransaction { txn_id };
        handle.send_storage_effect(commit).await;
    }
    let ended = [
        "left ended",
        "won published",
        "won ended",
        "lost refused",
        "lost ended",
    ];
    assert_eq!(*log.lock(), ended);
    let reopened = StoragePort::database(&MemoryStorage::reopen(&handle)).unwrap();
    let rows = reopened.existing_keyspace(BACKEND).unwrap().unwrap();
    assert!(rows.contains_key("won").unwrap() && !rows.contains_key("lost").unwrap());
}

// A rebuild whose kept values have no keyspace yet still commits groups that change its sources.
// The keyspace is created before the commit, which refuses such members if it is missing.
#[tokio::test]
async fn rebuild_commits_group() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        node.storage.usage_shadow.insert(USAGE_STATS_KEYSPACE);
        assert!(!node.db().keyspace_exists(USAGE_PREIMAGE_KEYSPACE).unwrap());
        let mut answers = Vec::new();
        for name in ["first", "second"] {
            let txn_id = finish(&mut node.attach(name, &[]));
            let write = StorageEffect::Write {
                key_space: S3_BUCKET_KEYSPACE,
                key: ByteView::from(name.as_bytes()),
                value: ByteView::from(&b"bucket"[..]),
                txn_id: Some(txn_id),
            };
            node.handle.send_storage_effect(write).await;
            answers.push(node.commit(name, txn_id).await);
        }
        node.serve();
        for answer in answers {
            committed(answer.await);
        }
        let kept = node.db().existing_keyspace(USAGE_PREIMAGE_KEYSPACE);
        let kept = kept.unwrap().expect("the commit keeps values");
        assert_eq!(node.db().snapshot().iter(&kept).count(), 2);
    })
    .await;
}

// The last writes of the node travel with the commit. A caller that runs into the time limit hears
// that nothing was committed, and nothing is. The commit of one that went away runs whole.
#[tokio::test(start_paused = true)]
async fn late_commits_whole() {
    every_kind(async |kind| {
        for (name, times_out) in [("timeout", true), ("dropped", false)] {
            let mut node = Node::open(kind);
            let mut owner = node.attach(name, &[]);
            let mut read = Box::pin(send_read(node.handle.clone(), owner.id()));
            poll_queued(&mut read).await;
            node.serve();
            read.await;

            let handle = node.handle.clone();
            let mut earlier = Box::pin(handle.send_storage_effect(StorageEffect::SyncAll));
            poll_queued(&mut earlier).await;
            let active = node.receivers.foreground.try_recv().unwrap();
            let commit = node.commit(name, owner.id().unwrap()).await;
            match times_out {
                true => {
                    let withdrawn = StorageError::RolledBack(Box::new(StorageError::Timeout));
                    assert_eq!(failed(commit.await), withdrawn);
                    owner.unknown();
                    assert_eq!(owner.id(), None, "nobody has to end it");
                }
                false => drop(commit),
            }
            drop(owner);
            let slow = &mut SlowQueueAggregator::default();
            node.storage.process_single(active, slow);
            assert!(!node.holds(name) && node.taken().is_empty());
            node.serve();
            assert_eq!(node.holds(name), !times_out);
            let ends = ["published", "ended"].map(|end| format!("{name} {end}"));
            assert_eq!(node.taken(), ends[usize::from(times_out)..]);
            assert!(node.storage.txns.is_empty());
            assert_eq!(node.handle.pending_transactions(), 0);
        }
    })
    .await;
}

// A commit the storage thread took runs on whatever its caller does, who hears no outcome.
#[tokio::test(start_paused = true)]
async fn taken_commits_unknown() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        let txn_id = finish(&mut node.attach("taken", &[]));
        let commit = node.commit("taken", txn_id).await;
        let waiting = node.waiting();
        let Ok(closing) = node.storage.close_txn(txn_id) else {
            panic!("the commit starts");
        };
        assert_eq!(failed(commit.await), StorageError::Timeout);
        node.storage.commit_closing(vec![closing]);
        assert!(node.holds("taken"));
        drop(waiting);
    })
    .await;
}

// The caller withdraws the commit or the storage thread takes it, never both and never neither.
#[tokio::test]
async fn one_side_wins() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        let mut won = [0, 0];
        for round in 0..400 {
            let txn_id = finish(&mut node.attach("raced", &[]));
            let commit = node.commit("raced", txn_id).await;
            let waiting = node.waiting();
            let (handle, start) = (node.handle.clone(), std::sync::Barrier::new(2));
            let (withdrawn, taken) = std::thread::scope(|scope| {
                let caller = scope.spawn(|| {
                    start.wait();
                    // Each side comes first in some rounds.
                    (0..round % 40 * 20).for_each(|_| std::hint::spin_loop());
                    handle.withdraw_commit(txn_id)
                });
                start.wait();
                let taken = node.storage.close_txn(txn_id).is_ok();
                (caller.join().unwrap(), taken)
            });
            assert_ne!(withdrawn, taken, "round {round}");
            won[usize::from(taken)] += 1;
            assert!(!node.storage.txns.contains_key(&txn_id));
            drop((waiting, commit));
        }
        println!("{kind}: withdrawn {}, taken {}", won[0], won[1]);
    })
    .await;
}

// A withdrawn commit waits on the bulk lane, where an abort of the foreground overtakes it. Neither
// that nor another commit of the same transaction brings it back.
#[tokio::test(start_paused = true)]
async fn withdrawn_commits_stay() {
    every_kind(async |kind| {
        let mut node = Node::open(kind);
        let (handle, name) = (node.handle.clone(), "withdrawn");
        let txn_id = finish(&mut node.attach(name, &[]));
        let commit = || StorageEffect::CommitTransaction { txn_id };
        let first = commit_on(handle.bulk(), name, txn_id).await;
        let second = failed(handle.send_storage_effect(commit()).await);
        assert_eq!(second, StorageError::CommitFailed, "the first still waits");
        let withdrawn = StorageError::RolledBack(Box::new(StorageError::Timeout));
        assert_eq!(failed(first.await), withdrawn);
        let third = failed(handle.send_storage_effect(commit()).await);
        assert_eq!(third, StorageError::TransactionConflict);

        let abort = StorageEffect::AbortTransaction { txn_id };
        let mut abort = Box::pin(handle.send_storage_effect(abort));
        poll_queued(&mut abort).await;
        node.serve();
        abort.await;
        let mut late = node.receivers.bulk.try_recv().unwrap();
        node.storage.admit(&mut late);
        let slow = &mut SlowQueueAggregator::default();
        node.storage.process_single(late, slow);
        assert!(!node.holds(name) && node.storage.txns.is_empty());
        assert_eq!(node.taken(), [format!("{name} ended")]);
        assert_eq!(handle.pending_transactions(), 0);
    })
    .await;
}

// An abort overtakes a bulk read that brings the start of its transaction. The transaction does
// not open after its end, or its part would keep what it holds for good.
#[tokio::test(start_paused = true)]
async fn late_start_ends() {
    every_kind(async |kind| {
        for (name, times_out) in [("timeout", true), ("dropped", false)] {
            let mut node = Node::open(kind);
            let owner = node.attach(name, &[]);
            let mut read = Box::pin(send_read(node.handle.bulk(), owner.id()));
            poll_queued(&mut read).await;
            match times_out {
                true => assert_eq!(failed(read.await), StorageError::Timeout),
                false => drop(read),
            }
            drop(owner);
            node.serve();
            let mut late = node.receivers.bulk.try_recv().unwrap();
            node.storage.admit(&mut late);
            let slow = &mut SlowQueueAggregator::default();
            node.storage.process_single(late, slow);
            assert_eq!(node.taken(), [format!("{name} ended")]);
            assert!(node.storage.txns.is_empty() && !node.holds(name));
            assert_eq!(node.handle.pending_transactions(), 0);
        }
    })
    .await;
}

async fn send_read(handle: StorageHandle, txn_id: Option<Ulid>) -> Event {
    let read = StorageEffect::Read {
        key_space: SPACE,
        key: ByteView::from(&b"other"[..]),
        txn_id,
    };
    handle.send_storage_effect(read).await
}
