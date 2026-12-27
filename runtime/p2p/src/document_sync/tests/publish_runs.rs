//! Tests that documents of ready topics share one append, in order and once, and that a run that
//! fails is published one by one.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::shard_manifest::lineage_root;
use ::irokle::{BoundEvent, TopicControl, actor_id_for};
use aruna_core::document::DocumentBatch;
use commonstorage::DatabaseKind;
use std::path::Path;

/// The realm of the metadata records that tests build.
fn realm() -> RealmId {
    RealmId::from_bytes([42; 32])
}

async fn open_runs(
    kind: DatabaseKind,
    policy: FjallPersistPolicy,
    dir: &Path,
) -> DocumentSyncService {
    runs_on(storage_on(kind, policy, dir), policy).await
}

pub(super) async fn runs_on(
    storage: StorageHandle,
    policy: FjallPersistPolicy,
) -> DocumentSyncService {
    let options = SyncOptions {
        persist_policy: policy,
        ..sync_options()
    };
    DocumentSyncService::open_with_policy(test_endpoint(91).await, storage, &[], options, realm())
        .expect("document sync service opens")
}

fn shard_target(shard: u32) -> (DocumentTarget, PlacementRef) {
    let user_id = UserId::local(Ulid::from_parts(91, 1), realm());
    let strategy_id = Ulid::from_parts(91, 7);
    (
        DocumentTarget::User { user_id },
        PlacementRef { strategy_id, shard },
    )
}

pub(super) fn shard_topic(shard: u32) -> ::irokle::TopicId {
    let (target, placement) = shard_target(shard);
    target.sync_topic_id(realm(), &placement)
}

/// Event `number` of the topic of `shard`.
pub(super) fn upsert(shard: u32, number: u64) -> DocumentSyncPublish {
    let (target, placement) = shard_target(shard);
    let event_id = Ulid::from_parts(number, u128::from(shard));
    DocumentSyncPublish::Upsert {
        event_id,
        target,
        bytes: format!("{shard}-{number}").into_bytes(),
        change: DocumentChange {
            base: None,
            current: DocumentSyncRevision {
                generation: number,
                event_id,
                actor: node(91),
                updated_at_ms: number,
            },
            kind: DocumentChangeKind::Upsert,
            placement,
        },
        allow_genesis: false,
    }
}

pub(super) fn create_shards(service: &DocumentSyncService, shards: u32) {
    let topics: Vec<_> = (0..shards).map(shard_topic).collect();
    service
        .ensure_sync_topics(&topics, Vec::new())
        .expect("shard topic geneses");
}

/// The numbers of the events the topic of `shard` holds, in the order they were appended.
pub(super) fn numbers(service: &DocumentSyncService, shard: u32) -> Vec<u64> {
    let ops = ::irokle::oplog::topological(service.node().storage(), &shard_topic(shard));
    let events = ops
        .expect("ops read")
        .into_iter()
        .filter_map(|op| match op.signed.body.payload {
            TopicPayload::Event(event) => DocumentBatch::read(&event).ok(),
            _ => None,
        });
    events
        .flat_map(|batch| batch.events().collect::<Vec<_>>())
        .map(|(_, event)| event.event_id().timestamp_ms())
        .collect()
}

/// Disk syncs of the node database so far. With `SyncAll` each run takes one for its events, notes
/// and cursors; a publish that found no earlier op adds none.
fn syncs(service: &DocumentSyncService) -> u64 {
    service.database().sync_count()
}

/// Transactions of the sync rows so far, with the empty ones its background sweep starts.
fn attempts(service: &DocumentSyncService) -> u64 {
    service.node().storage().counters().transaction_attempts
}

async fn published(service: &DocumentSyncService, documents: &[DocumentSyncPublish]) {
    let event = service
        .publish_documents(documents.to_vec(), Vec::new())
        .await;
    let DocumentNetEvent::DocumentsPublished {
        targets, lineages, ..
    } = event
    else {
        panic!("every document publishes: {event:?}");
    };
    assert_eq!(
        (targets.len(), lineages.len()),
        (documents.len(), documents.len())
    );
    for (document, lineage) in documents.iter().zip(lineages) {
        let DocumentSyncPublish::Upsert { target, change, .. } = document else {
            panic!("the tests publish upserts");
        };
        let topic_id = target.sync_topic_id(realm(), &change.placement);
        let state = service.node().storage().topic_state(&topic_id);
        let genesis = state.expect("state reads").expect("topic exists").genesis;
        assert_eq!(lineage, Some(lineage_root(&genesis)));
    }
}

// Documents of 70 topics, more than there are publish locks, take one admission and with `SyncAll`
// one disk sync. Repeated publishes append nothing, also without the records and after a restart.
#[tokio::test]
async fn documents_share_admission() {
    const SHARDS: u32 = 70;
    for kind in DatabaseKind::DURABLE.iter().copied() {
        for policy in [FjallPersistPolicy::Buffer, FjallPersistPolicy::SyncAll] {
            let dir = tempfile::tempdir().expect("temp dir");
            let storage = storage_on(kind, policy, dir.path());
            let service = runs_on(storage.clone(), policy).await;
            create_shards(&service, SHARDS);
            let documents: Vec<_> = (1..=2)
                .flat_map(|number| (0..SHARDS).rev().map(move |shard| upsert(shard, number)))
                .collect();
            let synced = u64::from(policy == FjallPersistPolicy::SyncAll);

            let (before, started) = (syncs(&service), attempts(&service));
            published(&service, &documents).await;
            let after = syncs(&service);
            assert_eq!(after - before, synced, "{kind} {policy:?}");
            let transactions = attempts(&service) - started;
            assert!(transactions < 10, "{transactions} transactions for one run");
            let complete = |service: &DocumentSyncService| {
                (0..SHARDS).all(|shard| numbers(service, shard) == [1, 2])
            };
            assert!(complete(&service));

            // The notes went to the disk with their events, so finding those leaves nothing to sync.
            published(&service, &documents).await;
            assert_eq!(syncs(&service), after);
            service.published.clear().expect("records removed");
            published(&service, &documents).await;
            assert!(complete(&service), "a repeated publish appended again");
            stop_node(service, storage).await;

            let service = open_runs(kind, policy, dir.path()).await;
            published(&service, &documents).await;
            assert!(
                complete(&service),
                "a publish after a restart appended again"
            );
            service.shutdown().await;
        }
    }
}

// The process may stop after the append of a run and before its records: the next publish finds
// the ops in the oplog and appends only what is new.
#[tokio::test]
async fn unrecorded_run_found() {
    for kind in DatabaseKind::DURABLE.iter().copied() {
        let dir = tempfile::tempdir().expect("temp dir");
        let service = open_runs(kind, FjallPersistPolicy::SyncAll, dir.path()).await;
        create_shards(&service, 2);
        let documents = [upsert(0, 1), upsert(1, 1), upsert(0, 2)];
        let node = service.node();
        let events = documents.clone().map(|document| {
            let DocumentSyncPublish::Upsert {
                event_id,
                target,
                bytes,
                change,
                ..
            } = document
            else {
                panic!("the tests publish upserts");
            };
            let topic_id = target.sync_topic_id(realm(), &change.placement);
            let state = node.storage().topic_state(&topic_id).expect("state reads");
            let event = DocumentEvent::Upsert {
                event_id,
                target,
                bytes,
                change,
            };
            BoundEvent {
                topic_id,
                actor_id: actor_id_for(topic_id, node.peer_id()),
                event: DocumentBatch::single(&event),
                genesis: state.expect("topic exists").genesis,
            }
        });
        node.create_events(&events).expect("the run appends");

        let mut repeated = documents.to_vec();
        repeated.extend([upsert(1, 2), upsert(0, 3)]);
        published(&service, &repeated).await;
        assert_eq!(
            (numbers(&service, 0), numbers(&service, 1)),
            (vec![1, 2, 3], vec![1, 2])
        );
        service.shutdown().await;
    }
}

// The same event twice in one call becomes one op, and both documents are published.
#[tokio::test]
async fn equal_events_once() {
    let dir = tempfile::tempdir().expect("temp dir");
    let service = open_runs(
        DatabaseKind::default(),
        FjallPersistPolicy::Buffer,
        dir.path(),
    )
    .await;
    create_shards(&service, 2);
    let documents = [
        upsert(0, 1),
        upsert(1, 1),
        upsert(0, 1),
        upsert(0, 2),
        upsert(1, 2),
    ];
    published(&service, &documents).await;
    assert_eq!(
        (numbers(&service, 0), numbers(&service, 1)),
        (vec![1, 2], vec![1, 2])
    );
    service.shutdown().await;
}

// A document that must retry splits the run around it: the ones before and after it share their
// appends, and the later one of its topic waits.
#[tokio::test]
async fn refused_document_waits() {
    let dir = tempfile::tempdir().expect("temp dir");
    let service = open_runs(
        DatabaseKind::default(),
        FjallPersistPolicy::SyncAll,
        dir.path(),
    )
    .await;
    create_shards(&service, 3);
    let documents = vec![
        upsert(0, 1),
        upsert(2, 1),
        upsert(1, 1),
        upsert(1, 2),
        upsert(0, 2),
        upsert(2, 2),
    ];
    let moved = vec![None, None, Some([0; 32])];
    let before = syncs(&service);
    let event = service
        .publish_expecting(documents, Vec::new(), moved, Vec::new())
        .await;
    let DocumentNetEvent::DocumentsPartiallyPublished {
        published_indices,
        retry_indices,
        ..
    } = event
    else {
        panic!("only the moved topic retries: {event:?}");
    };
    assert_eq!(
        (published_indices, retry_indices),
        (vec![0, 1, 4, 5], vec![2, 3])
    );
    assert_eq!(syncs(&service) - before, 2);
    let held = [0, 1, 2].map(|shard| numbers(&service, shard));
    assert_eq!(held, [vec![1, 2], vec![], vec![1, 2]]);
    service.shutdown().await;
}

// A topic that does not exist yet is created by its own append, after the run before it.
#[tokio::test]
async fn new_topic_apart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let service = open_runs(
        DatabaseKind::default(),
        FjallPersistPolicy::SyncAll,
        dir.path(),
    )
    .await;
    create_shards(&service, 2);
    let node_id = service.local_node_id().expect("local node id");
    let DocumentSyncPublish::Upsert {
        event_id,
        bytes,
        mut change,
        ..
    } = upsert(9, 1)
    else {
        panic!("the tests publish upserts");
    };
    change.placement = PlacementRef::NIL;
    let created = DocumentSyncPublish::Upsert {
        event_id,
        target: DocumentTarget::NodeInfo {
            realm_id: realm(),
            node_id,
        },
        bytes,
        change,
        allow_genesis: true,
    };
    let documents = [
        upsert(0, 1),
        upsert(1, 1),
        created,
        upsert(0, 2),
        upsert(1, 2),
    ];
    let before = syncs(&service);
    published(&service, &documents).await;
    assert_eq!(syncs(&service) - before, 4);
    assert_eq!(
        (numbers(&service, 0), numbers(&service, 1)),
        (vec![1, 2], vec![1, 2])
    );
    service.shutdown().await;
}

// A run that Irokle refuses as a whole goes one by one: only the refused event retries, and the
// next publish appends nothing twice.
#[tokio::test]
async fn failed_run_singly() {
    for policy in [FjallPersistPolicy::Buffer, FjallPersistPolicy::SyncAll] {
        let dir = tempfile::tempdir().expect("temp dir");
        let service = open_runs(DatabaseKind::default(), policy, dir.path()).await;
        create_shards(&service, 3);
        let node = service.node();
        let (left, peer) = (shard_topic(1), node.peer_id());
        let leave = TopicControl::RemovePeer { peer };
        (node.oplog())
            .create_control_op(left, actor_id_for(left, peer), leave, node.signer())
            .expect("this node leaves the topic");
        let documents = vec![upsert(0, 1), upsert(2, 1), upsert(1, 1), upsert(0, 2)];
        let event = service.publish_documents(documents, Vec::new()).await;
        let DocumentNetEvent::DocumentsPartiallyPublished {
            published_indices,
            retry_indices,
            ..
        } = event
        else {
            panic!("only the refused event retries: {event:?}");
        };
        assert_eq!((published_indices, retry_indices), (vec![0, 1, 3], vec![2]));
        let held = [0, 1, 2].map(|shard| numbers(&service, shard));
        assert_eq!(held, [vec![1, 2], vec![], vec![1]]);

        published(&service, &[upsert(0, 1), upsert(2, 1), upsert(0, 2)]).await;
        assert_eq!(
            (numbers(&service, 0), numbers(&service, 2)),
            (vec![1, 2], vec![1])
        );
        service.shutdown().await;
    }
}

// A part larger than one run keeps the order of each topic over its runs and events.
#[tokio::test]
async fn long_publish_splits() {
    let dir = tempfile::tempdir().expect("temp dir");
    let service = open_runs(
        DatabaseKind::default(),
        FjallPersistPolicy::SyncAll,
        dir.path(),
    )
    .await;
    create_shards(&service, 3);
    let documents: Vec<_> = (1..=2_400)
        .flat_map(|number| [2, 0, 1].map(|shard| upsert(shard, number)))
        .collect();
    let before = syncs(&service);
    published(&service, &documents).await;
    // Two runs of each topic, whose commits may share their disk syncs.
    assert!((2..=6).contains(&(syncs(&service) - before)));
    for shard in 0..3 {
        assert_eq!(numbers(&service, shard), (1..=2_400).collect::<Vec<u64>>());
        let own = actor_id_for(shard_topic(shard), service.node().peer_id());
        let clock = service.node().storage().actor_clock(&shard_topic(shard));
        // The genesis, four full signed events of the first run, and the second run.
        assert_eq!(clock.expect("clock reads").get(&own), 6);
    }
    service.shutdown().await;
}

// The parts of a publish run side by side and share no publish lock, so each topic holds its events
// in the order of the documents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parts_keep_order() {
    // More topics than there are publish locks.
    const SHARDS: u32 = 96;
    let dir = tempfile::tempdir().expect("temp dir");
    let policy = FjallPersistPolicy::Buffer;
    let service = open_runs(DatabaseKind::default(), policy, dir.path()).await;
    create_shards(&service, SHARDS);
    let documents: Vec<_> = (1..=12)
        .flat_map(|number| (0..SHARDS).map(move |shard| upsert(shard, number)))
        .collect();
    let parts = service.publish_parts(documents.clone(), (Vec::new(), Vec::new()));
    assert_eq!(parts.len(), 4);
    let mut owners = BTreeMap::new();
    for (part, documents) in parts.iter().enumerate() {
        assert!(documents.is_sorted_by_key(|document| document.index));
        for document in documents {
            let DocumentSyncPublish::Upsert { target, change, .. } = &document.document else {
                panic!("the tests publish upserts");
            };
            let lock = service.lock_place(target.sync_topic_id(realm(), &change.placement));
            let owner = *owners.entry(lock).or_insert(part);
            assert_eq!(owner, part, "two parts wait for one lock");
        }
    }
    published(&service, &documents).await;
    for shard in 0..SHARDS {
        assert_eq!(numbers(&service, shard), (1..=12).collect::<Vec<u64>>());
    }
    service.shutdown().await;
}

// An origin keeps its order over all of its topics, so a publish that holds its events stays whole:
// where the first one must retry, the later ones wait on every topic and the others go out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admin_batch_whole() {
    const SHARDS: u32 = 72;
    const ADMIN: u32 = 8;
    let dir = tempfile::tempdir().expect("temp dir");
    let policy = FjallPersistPolicy::Buffer;
    let service = open_runs(DatabaseKind::default(), policy, dir.path()).await;
    create_shards(&service, SHARDS);
    let user_id = UserId::local(Ulid::from_parts(91, 1), realm());
    let admin = |shard: u32| {
        let (target, placement) = shard_target(shard);
        let name = format!("name-{shard}");
        let event = test_admin_event(
            Ulid::from_parts(1, u128::from(shard)),
            AdminDocumentTarget::User { user_id },
            &test_actor(2, user_id, realm()),
            u64::from(shard) + 1,
            AdminDocumentOperation::UserNameSet { name },
        );
        DocumentSyncPublish::AdminOperation {
            target,
            origin_signature: Some(sign_as_origin(&event, &placement)),
            event: Box::new(event),
            placement,
            allow_genesis: true,
        }
    };
    let plain = (1..=8).flat_map(|number| (ADMIN..SHARDS).map(move |shard| upsert(shard, number)));
    let documents: Vec<_> = (0..ADMIN).map(admin).chain(plain).collect();
    let (count, waiting) = (documents.len(), ADMIN as usize);
    let moved = vec![Some([0; 32])];
    let event = service
        .publish_expecting(documents, Vec::new(), moved, Vec::new())
        .await;
    let DocumentNetEvent::DocumentsPartiallyPublished {
        published_indices,
        retry_indices,
        ..
    } = event
    else {
        panic!("only the events of the origin retry: {event:?}");
    };
    assert_eq!(retry_indices, (0..waiting).collect::<Vec<_>>());
    assert_eq!(published_indices, (waiting..count).collect::<Vec<_>>());
    service.shutdown().await;
}

// Two publishes that lock the same topics in opposite order both finish, each event once.
#[test]
fn crossing_publishes_finish() {
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = tempfile::tempdir().expect("temp dir");
    let finished = runtime.block_on(async {
        let service = open_runs(
            DatabaseKind::default(),
            FjallPersistPolicy::Buffer,
            dir.path(),
        )
        .await;
        create_shards(&service, 40);
        let publish = |reversed: bool| {
            let service = service.clone();
            tokio::spawn(async move {
                for round in 0..5 {
                    let number = 1 + 2 * round + u64::from(reversed);
                    let mut documents: Vec<_> =
                        (0..40).map(|shard| upsert(shard, number)).collect();
                    if reversed {
                        documents.reverse();
                    }
                    published(&service, &documents).await;
                }
            })
        };
        let (forward, backward) = (publish(false), publish(true));
        let both = async { tokio::join!(forward, backward) };
        let Ok((forward, backward)) = tokio::time::timeout(Duration::from_secs(60), both).await
        else {
            return false;
        };
        forward.expect("the first publish finishes");
        backward.expect("the second publish finishes");
        for shard in 0..40 {
            let mut held = numbers(&service, shard);
            held.sort_unstable();
            assert_eq!(held, (1..=10).collect::<Vec<u64>>());
        }
        service.shutdown().await;
        true
    });
    // Threads that wait for each other never end, so the runtime does not wait for them.
    runtime.shutdown_background();
    assert!(finished, "two publishes wait for each other");
}

// Locks of the same topics asked for in opposite order never wait for each other.
#[tokio::test]
async fn crossing_locks_finish() {
    let dir = tempfile::tempdir().expect("temp dir");
    let service = open_runs(
        DatabaseKind::default(),
        FjallPersistPolicy::Buffer,
        dir.path(),
    )
    .await;
    let (finished, both) = std::sync::mpsc::channel();
    for reversed in [false, true] {
        let (service, finished) = (service.clone(), finished.clone());
        std::thread::spawn(move || {
            let mut topics: Vec<_> = (0..40).map(shard_topic).collect();
            if reversed {
                topics.reverse();
            }
            for _ in 0..20_000 {
                drop(service.lock_topics(topics.iter().copied()));
            }
            finished.send(()).expect("the test waits");
        });
    }
    for _ in 0..2 {
        let ended = both.recv_timeout(Duration::from_secs(60));
        ended.expect("two callers wait for each other");
    }
}
