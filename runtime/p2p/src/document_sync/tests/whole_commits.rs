//! Tests that the commit of a publish and the one of a reconcile each hold everything or nothing:
//! after a hard stop at any storage step, under forced conflicts and after a failed commit.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::packed_events::{
    append_pack, created, logged, mixed_payloads, packed_topic, refused, registered,
};
use super::publish_runs::{create_shards, numbers, runs_on, shard_topic, upsert};
use super::*;
use ::irokle::storage::TopicView;
use aruna_core::document::SettledRow;
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE;
use aruna_core::structs::placement::transition::{
    BucketPlan, PlacementTransition, TransitionLimits, TransitionPlan,
};
use aruna_core::types::Value;
use byteview::ByteView;
use commonstorage::{DatabaseKind, Error, ErrorKind, Failure};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const POLICY: FjallPersistPolicy = FjallPersistPolicy::SyncAll;
const STEP_ENV: &str = "ARUNA_NET_HARD_STOP_STEP";
const WORK_ENV: &str = "ARUNA_NET_HARD_STOP_WORK";
const STOPPED_CHILD: &str = "document_sync::tests::whole_commits::stopped_child";
/// The exit code of a child that reached its step.
const STOPPED: i32 = 9;

/// Runs what `on_effect` does with each effect that a service sends to `real`, each on its own
/// task, so that commits still wait together.
fn proxied<F>(
    real: &StorageHandle,
    on_effect: impl Fn(StorageHandle, StorageEffect) -> F + Send + 'static,
) -> StorageHandle
where
    F: Future<Output = Event> + Send + 'static,
{
    let (proxy, receivers) = real.proxy_channels();
    drop(receivers.bulk);
    let (real, runtime) = (real.clone(), tokio::runtime::Handle::current());
    std::thread::spawn(move || {
        while let Ok((effect, response, _span, _queued, in_flight)) = receivers.foreground.recv() {
            let answer = on_effect(real.clone(), effect);
            runtime.spawn(async move {
                let Event::Storage(event) = answer.await else {
                    unreachable!("the storage proxy only forwards storage effects");
                };
                let _ = response.send(event);
                drop(in_flight);
            });
        }
    });
    proxy
}

/// Ends the process at step `stop` once `armed`. Each effect has a step before it runs and one
/// when its answer is known.
fn stopping_storage(real: &StorageHandle, stop: usize, armed: Arc<AtomicBool>) -> StorageHandle {
    let steps = Arc::new(AtomicUsize::new(0));
    proxied(real, move |real, effect| {
        let (steps, armed) = (steps.clone(), armed.clone());
        async move {
            let pass = || {
                if armed.load(Ordering::SeqCst) && steps.fetch_add(1, Ordering::SeqCst) == stop {
                    std::process::exit(STOPPED);
                }
            };
            pass();
            let event = real.send_storage_effect(effect).await;
            pass();
            event
        }
    })
}

/// Runs `work` in a child process that ends hard at `step`; false once it has no such step.
fn child_stops(work: &str, step: usize, (kind, root): (DatabaseKind, &Path)) -> bool {
    let status = Command::new(env::current_exe().expect("test binary path"))
        .args([STOPPED_CHILD, "--exact", "--nocapture"])
        .env(CHILD_PATH_ENV, root)
        .env(CHILD_DATABASE_ENV, kind.label())
        .env(WORK_ENV, work)
        .env(STEP_ENV, step.to_string())
        .status()
        .expect("the child process runs");
    match status.code() {
        Some(STOPPED) => true,
        Some(0) => false,
        _ => panic!("the child failed: {status}"),
    }
}

/// Stops `work` at each of its steps on each database and lets `check` look at what is left.
async fn stop_everywhere(
    work: &str,
    check: impl AsyncFn(StorageHandle, DocumentSyncService) -> bool,
) {
    for kind in DatabaseKind::DURABLE.iter().copied() {
        let mut outcomes = Vec::new();
        for step in 0.. {
            let dir = tempfile::tempdir().expect("temp dir");
            let stopped = child_stops(work, step, (kind, dir.path()));
            let storage = storage_on(kind, POLICY, dir.path());
            let service = runs_on(storage.clone(), POLICY).await;
            outcomes.push(check(storage.clone(), service.clone()).await);
            stop_node(service, storage).await;
            if !stopped {
                break;
            }
        }
        // The first steps come before the commit, and the child that ran to its end did it.
        assert_eq!((outcomes[0], outcomes.last()), (false, Some(&true)));
        assert!(outcomes.is_sorted(), "{kind} {work}: {outcomes:?}");
    }
}

#[test]
fn stopped_child() {
    let (Ok(work), Ok(root)) = (env::var(WORK_ENV), env::var(CHILD_PATH_ENV)) else {
        return;
    };
    let kind = env::var(CHILD_DATABASE_ENV).expect("child database");
    let kind = kind.parse().expect("child database name");
    let step = env::var(STEP_ENV).expect("child step");
    let step = step.parse().expect("child step number");
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async {
        let real = storage_on(kind, POLICY, Path::new(&root));
        let armed = Arc::new(AtomicBool::new(false));
        let service = runs_on(stopping_storage(&real, step, armed.clone()), POLICY).await;
        match work.as_str() {
            "publish" => {
                create_shards(&service, 2);
                store_rows(&real, &documents()).await;
                armed.store(true, Ordering::SeqCst);
                publish_rows(&service, &documents()).await;
            }
            "apply" => {
                receive_documents(&service, &real).await;
                armed.store(true, Ordering::SeqCst);
                let topics = placed_documents().map(|document| document.topic);
                let applied = service.reconcile_document_topics(topics).await;
                assert_eq!(applied.expect("the events apply").targets.len(), 4);
            }
            "mixed" => {
                receive_documents(&service, &real).await;
                append_pack(&service, packed_topic(4), mixed_payloads(&created(4, 1)));
                armed.store(true, Ordering::SeqCst);
                let pass = service.reconcile_document_topics([packed_topic(4)]).await;
                pass.expect("the pass runs");
            }
            other => panic!("unknown work {other}"),
        }
    });
    std::process::exit(0);
}

fn documents() -> Vec<DocumentSyncPublish> {
    vec![upsert(0, 1), upsert(1, 1), upsert(0, 2)]
}

/// The outbox row of `document`: here only its key and content matter.
fn outbox_row(document: &DocumentSyncPublish) -> (ByteView, Value) {
    let DocumentSyncPublish::Upsert { bytes, .. } = document else {
        panic!("the tests publish upserts");
    };
    (bytes.clone().into(), [b"row ", &bytes[..]].concat().into())
}

async fn store_rows(storage: &StorageHandle, documents: &[DocumentSyncPublish]) {
    let rows = documents.iter().map(outbox_row);
    let rows = rows.map(|(key, value)| (SYNC_OUTBOX_KEYSPACE, key, value));
    batch_write_to(storage, rows.collect())
        .await
        .expect("the outbox rows are stored");
}

/// Publishes `documents` as a drain does, each with its outbox row.
async fn publish_rows(
    service: &DocumentSyncService,
    documents: &[DocumentSyncPublish],
) -> DocumentNetEvent {
    let rows = documents.iter().map(|document| {
        let (key, value) = outbox_row(document);
        let digest = *blake3::hash(&value).as_bytes();
        Some(SettledRow { key, digest })
    });
    let (peers, expected) = (Vec::new(), Vec::new());
    let publish = service.publish_expecting(documents.to_vec(), peers, expected, rows.collect());
    publish.await
}

async fn rows_left(storage: &StorageHandle, documents: &[DocumentSyncPublish]) -> usize {
    let mut left = 0;
    for document in documents {
        let (key, _) = outbox_row(document);
        let row = read_storage_value(storage, SYNC_OUTBOX_KEYSPACE, key).await;
        left += usize::from(row.is_some());
    }
    left
}

/// Whether the cursor of the topic of `shard` covers its events. It never covers only some.
async fn cursor_covers(
    storage: &StorageHandle,
    service: &DocumentSyncService,
    topic_id: ::irokle::TopicId,
) -> bool {
    match read_test_cursor(storage, topic_id).await {
        Some(_) => {
            assert!(cursor_advanced(service, storage, topic_id).await);
            true
        }
        None => false,
    }
}

// A process may stop at any step of a publish. Each event is there with its cursor and without its
// outbox row, or the row is left alone; the next drain then appends the event once.
#[tokio::test]
async fn stopped_publish_whole() {
    stop_everywhere("publish", async |storage, service| {
        let documents = documents();
        let held = [0, 1].map(|shard| numbers(&service, shard));
        let published = held == [vec![1, 2], vec![1]];
        assert!(published || held.iter().all(Vec::is_empty), "{held:?}");
        let left = rows_left(&storage, &documents).await;
        assert_eq!(left, if published { 0 } else { 3 });
        for shard in [0, 1] {
            let covers = cursor_covers(&storage, &service, shard_topic(shard)).await;
            assert_eq!(covers, published, "the cursor of shard {shard}");
        }

        let event = publish_rows(&service, &documents).await;
        let DocumentNetEvent::DocumentsPublished { settled, .. } = event else {
            panic!("the next drain publishes: {event:?}");
        };
        assert_eq!(settled.len(), left);
        assert_eq!(
            [0, 1].map(|shard| numbers(&service, shard)),
            [vec![1, 2], vec![1]]
        );
        assert_eq!(rows_left(&storage, &documents).await, 0);
        published
    })
    .await;
}

/// A metadata document with its create event and its registry event, on the topic of its shard.
struct PlacedDocument {
    topic: ::irokle::TopicId,
    events: [(DocumentTarget, Vec<u8>, Ulid); 2],
    placement: PlacementRef,
}

const STRATEGY: Ulid = Ulid::from_parts(2_151, 1);

/// Two documents of two topics.
fn placed_documents() -> [PlacedDocument; 2] {
    [4, 5].map(|shard: u32| {
        let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
        let bucket = BucketId::new(shard as u16).unwrap();
        let document_id = MetaResourceId::from_parts(2_154, handle, bucket, 1).unwrap();
        let (document_id, group_id) = (document_id.as_ulid(), Ulid::from_parts(2_152, 1));
        let placement = PlacementRef {
            strategy_id: STRATEGY,
            shard,
        };
        let [created, registered] = [1, 2].map(|part| Ulid::from_parts(2_156 + part, shard.into()));
        let mut create = metadata_create_event(group_id, document_id, 100, created, 91);
        create.record.placement = placement;
        let registry = DocumentTarget::MetadataRegistry {
            group_id,
            document_id,
        };
        let event = DocumentTarget::MetadataCreateEvent {
            document_id,
            event_id: created,
        };
        PlacedDocument {
            topic: registry.sync_topic_id(create.record.realm_id, &placement),
            events: [
                (
                    event,
                    postcard::to_allocvec(&create).expect("the event encodes"),
                    created,
                ),
                (
                    registry,
                    postcard::to_allocvec(&create.record).expect("the record encodes"),
                    registered,
                ),
            ],
            placement,
        }
    })
}

/// Leaves the events of [`placed_documents`] in the oplog as received ones: stored, not applied.
async fn receive_documents(service: &DocumentSyncService, storage: &StorageHandle) {
    let (realm_id, actor) = (
        service.realm_id,
        service.local_node_id().expect("local node"),
    );
    let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(actor, RealmNodeKind::Management);
    config.placement_bindings.push(PlacementBinding {
        handle,
        scope: PlacementScope::Realm(realm_id),
        document_class: DocumentClass::Metadata,
        strategy_id: STRATEGY,
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
    });
    config.strategies.push(PlacementStrategy {
        strategy_id: STRATEGY,
        name: "placed".to_string(),
        replica_count: Some(1),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 64,
    });
    let user_id = UserId::local(Ulid::from_parts(2_150, 1), realm_id);
    let bytes = config.to_bytes(&test_actor(91, user_id, realm_id));
    let config = target_write_entry(
        DocumentTarget::RealmConfig { realm_id },
        bytes.expect("realm config serializes").into(),
    );
    batch_write_to(storage, vec![config])
        .await
        .expect("the realm config is stored");
    let documents = placed_documents();
    let topics: Vec<_> = documents.iter().map(|document| document.topic).collect();
    service
        .ensure_sync_topics(&topics, Vec::new())
        .expect("shard topic geneses");
    let published = documents.iter().flat_map(|document| {
        let event = |(target, bytes, event_id): (DocumentTarget, Vec<u8>, Ulid)| {
            let change = DocumentChange {
                base: None,
                current: DocumentSyncRevision {
                    generation: 1,
                    event_id,
                    actor,
                    updated_at_ms: 100,
                },
                kind: DocumentChangeKind::Upsert,
                placement: document.placement,
            };
            DocumentSyncPublish::Upsert {
                event_id,
                target,
                bytes,
                change,
                allow_genesis: true,
            }
        };
        document.events.clone().map(event)
    });
    let event = service.publish_documents(published.collect(), Vec::new());
    let event = event.await;
    assert!(
        matches!(event, DocumentNetEvent::DocumentsPublished { .. }),
        "{event:?}"
    );
    for topic_id in topics {
        reset_test_cursor(service, topic_id).await;
    }
}

// A process may stop at any step of a reconcile. The rows of the events are there exactly when the
// cursors cover them, and the next pass applies only what is missing.
#[tokio::test]
async fn stopped_apply_whole() {
    stop_everywhere("apply", async |storage, service| {
        let documents = placed_documents();
        let topics = documents.each_ref().map(|document| document.topic);
        let mut applied = Vec::new();
        for document in &documents {
            let covers = cursor_covers(&storage, &service, document.topic).await;
            for (target, ..) in &document.events {
                let key = match target {
                    DocumentTarget::MetadataCreateEvent { document_id, .. } => {
                        create_event_key(*document_id)
                    }
                    _ => target.storage_key(),
                };
                let row = read_storage_value(&storage, target.storage_keyspace(), key).await;
                assert_eq!(row.is_some(), covers, "the rows of {target:?}");
            }
            applied.push(covers);
        }
        assert_eq!(applied[0], applied[1], "a pass has one commit");

        for expected in [if applied[0] { 0 } else { 4 }, 0] {
            let result = service.reconcile_document_topics(topics).await;
            let targets = result.expect("the next pass succeeds").targets;
            assert_eq!(targets.len(), expected, "{targets:?}");
        }
        for topic_id in topics {
            assert!(cursor_covers(&storage, &service, topic_id).await);
        }
        applied[0]
    })
    .await;
}

// A process may stop at any step while one event with good and bad documents applies. The rows, the
// evidence and the cursor are there together or not at all, and the next pass repeats nothing.
#[tokio::test]
async fn stopped_mixed_whole() {
    stop_everywhere("mixed", async |storage, service| {
        let topic_id = packed_topic(4);
        let good = [logged(&created(4, 1)), registered(&created(4, 1))];
        let mut before = None;
        for _ in 0..3 {
            let covers = cursor_covers(&storage, &service, topic_id).await;
            for event in &good {
                let (space, key) = (
                    event.target().storage_keyspace(),
                    event.target().storage_key(),
                );
                let row = read_storage_value(&storage, space, key).await;
                assert_eq!(row.is_some(), covers, "the rows of {:?}", event.target());
            }
            let evidence = if covers { vec![1, 2] } else { Vec::new() };
            let refused = refused(&storage).await;
            let positions: Vec<_> = refused.iter().map(|(_, position)| *position).collect();
            assert_eq!(positions, evidence);
            before.get_or_insert(covers);
            let pass = service.reconcile_document_topics([topic_id]).await;
            pass.expect("the next pass succeeds");
        }
        assert!(cursor_covers(&storage, &service, topic_id).await);
        before == Some(true)
    })
    .await;
}

// While a bucket moves, a row outlives the publish of its event: until the sync removes it, a holder
// that leaves cannot report that all it wrote was delivered.
#[tokio::test]
async fn moving_row_stays() {
    let (_dir, storage) = test_storage();
    let service = runs_on(storage.clone(), POLICY).await;
    let (realm_id, local) = (
        service.realm_id,
        service.local_node_id().expect("local node"),
    );
    let DocumentSyncPublish::Upsert { change, .. } = upsert(1, 1) else {
        panic!("the tests publish upserts");
    };
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config
        .placement_transitions
        .push(PlacementTransition::new(TransitionPlan {
            transition_id: Ulid::from_parts(91, 8),
            strategy_id: change.placement.strategy_id,
            buckets: vec![BucketPlan {
                bucket: change.placement.shard,
                old_holders: vec![local],
                target_holders: vec![node(92)],
                predecessor_epoch: 1,
            }],
            target_map_epoch: 2,
            limits: TransitionLimits {
                max_incomplete_buckets: 1,
                grace_ms: 1_000,
            },
            created_by: local,
            created_at_ms: 1,
        }));
    let user_id = UserId::local(Ulid::from_parts(91, 1), realm_id);
    let bytes = config.to_bytes(&test_actor(91, user_id, realm_id));
    let config = target_write_entry(
        DocumentTarget::RealmConfig { realm_id },
        bytes.expect("realm config serializes").into(),
    );
    batch_write_to(&storage, vec![config])
        .await
        .expect("the realm config is stored");
    create_shards(&service, 2);
    let documents = documents();
    store_rows(&storage, &documents).await;
    let event = publish_rows(&service, &documents).await;
    let DocumentNetEvent::DocumentsPublished { settled, .. } = event else {
        panic!("a moving bucket takes events: {event:?}");
    };
    assert_eq!(settled, [0, 2]);
    assert_eq!(rows_left(&storage, &documents).await, 1);
    assert_eq!(numbers(&service, 1), [1]);
    assert!(cursor_covers(&storage, &service, shard_topic(1)).await);
    service.shutdown().await;
}

/// Stops the node and checks that its next start reads what it held of its topics.
async fn assert_stored(
    service: DocumentSyncService,
    storage: StorageHandle,
    shards: u32,
    (kind, root): (DatabaseKind, &Path),
) {
    let views = topic_views(&service, shards);
    stop_node(service, storage).await;
    let storage = storage_on(kind, POLICY, root);
    let service = runs_on(storage.clone(), POLICY).await;
    assert_eq!(topic_views(&service, shards), views, "{kind}");
    stop_node(service, storage).await;
}

/// What the sync store of `service` answers about `shards`, in part from its memory.
fn topic_views(service: &DocumentSyncService, shards: u32) -> Vec<Option<TopicView>> {
    let view = |shard| {
        service
            .node()
            .storage()
            .topic_view(&shard_topic(shard), None)
    };
    let views = (0..shards).map(view);
    views.map(|view| view.expect("the topic reads")).collect()
}

/// Rewrites the cursor of `topic_id` unchanged, so that a commit which read it before conflicts.
async fn touch_cursor(storage: &StorageHandle, topic_id: ::irokle::TopicId) {
    let key = topic_cursor_key(topic_id);
    loop {
        let start = StorageEffect::StartTransaction { read: false };
        let Event::Storage(StorageEvent::TransactionStarted { txn_id }) =
            storage.send_storage_effect(start).await
        else {
            panic!("a transaction starts");
        };
        let read = StorageEffect::Read {
            key_space: APPLIED_OPS_KEYSPACE,
            key: key.clone(),
            txn_id: Some(txn_id),
        };
        let event = storage.send_storage_effect(read).await;
        let Event::Storage(StorageEvent::ReadResult { value, .. }) = event else {
            panic!("the cursor reads: {event:?}");
        };
        let Some(value) = value else {
            let abort = StorageEffect::AbortTransaction { txn_id };
            storage.send_storage_effect(abort).await;
            return;
        };
        let write = StorageEffect::Write {
            key_space: APPLIED_OPS_KEYSPACE,
            key: key.clone(),
            value,
            txn_id: Some(txn_id),
        };
        storage.send_storage_effect(write).await;
        let commit = StorageEffect::CommitTransaction { txn_id };
        let event = storage.send_storage_effect(commit).await;
        if matches!(
            event,
            Event::Storage(StorageEvent::TransactionCommitted { .. })
        ) {
            return;
        }
    }
}

// Many publishers share topics, commits and conflicts. Each event is appended once with its cursor
// and without its row, and what the node holds in memory is what a restart reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crowded_publishes_agree() {
    const SHARDS: u32 = 6;
    const WRITERS: u64 = 8;
    const ROUNDS: u64 = 6;
    for kind in DatabaseKind::DURABLE.iter().copied() {
        let dir = tempfile::tempdir().expect("temp dir");
        let real = storage_on(kind, POLICY, dir.path());
        let (commits, conflicts) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let seen = conflicts.clone();
        let proxy = proxied(&real, move |real, effect| {
            let commit = matches!(effect, StorageEffect::CommitTransaction { .. });
            let disturbed = commit && commits.fetch_add(1, Ordering::SeqCst) % 3 == 2;
            let conflicts = conflicts.clone();
            async move {
                if disturbed {
                    touch_cursor(&real, shard_topic(0)).await;
                }
                let event = real.send_storage_effect(effect).await;
                let conflict = StorageError::TransactionConflict;
                if matches!(&event, Event::Storage(StorageEvent::Error { error }) if *error == conflict)
                {
                    conflicts.fetch_add(1, Ordering::SeqCst);
                }
                event
            }
        });
        let service = runs_on(proxy.clone(), POLICY).await;
        create_shards(&service, SHARDS);
        let writers = (0..WRITERS).map(|writer| {
            let (service, real) = (service.clone(), real.clone());
            tokio::spawn(async move {
                for round in 0..ROUNDS {
                    // Half of the writers share all topics, the others have one each.
                    let number = 1 + writer + WRITERS * round;
                    let shards = match u32::try_from(writer).expect("a small number") {
                        writer if writer < SHARDS / 2 => writer..writer + 1,
                        _ => 0..SHARDS,
                    };
                    let documents: Vec<_> = shards.map(|shard| upsert(shard, number)).collect();
                    store_rows(&real, &documents).await;
                    let mut tries = 0;
                    while rows_left(&real, &documents).await > 0 {
                        assert!(tries < 100, "the rows of round {round} never leave");
                        tries += 1;
                        publish_rows(&service, &documents).await;
                    }
                }
            })
        });
        for writer in futures::future::join_all(writers).await {
            writer.expect("the writer ends");
        }
        assert!(seen.load(Ordering::SeqCst) > 0, "no commit met a conflict");
        for shard in 0..SHARDS {
            let shared = u64::from(SHARDS / 2)..WRITERS;
            let own = (shard < SHARDS / 2).then_some(u64::from(shard));
            let mut expected: Vec<u64> = (shared.chain(own))
                .flat_map(|writer| (0..ROUNDS).map(move |round| 1 + writer + WRITERS * round))
                .collect();
            expected.sort_unstable();
            let mut held = numbers(&service, shard);
            held.sort_unstable();
            assert_eq!(held, expected, "{kind} shard {shard}");
            assert!(cursor_covers(&real, &service, shard_topic(shard)).await);
        }
        proxy.leave_origin();
        drop(proxy);
        assert_stored(service, real, SHARDS, (kind, dir.path())).await;
    }
}

// A refused publish leaves nothing behind, neither on the disk nor in the memory of the sync store.
// The event goes alone, since a second try would replace what the first one left in memory.
#[tokio::test]
async fn refused_publish_forgotten() {
    for kind in DatabaseKind::DURABLE.iter().copied() {
        let dir = tempfile::tempdir().expect("temp dir");
        let storage = storage_on(kind, POLICY, dir.path());
        let service = runs_on(storage.clone(), POLICY).await;
        create_shards(&service, 1);
        publish_rows(&service, &[upsert(0, 1)]).await;
        let documents = [upsert(0, 2)];
        store_rows(&storage, &documents).await;
        let error = Error::new(ErrorKind::Io, "failed by the test");
        service.database().fail_next(Failure::Unapplied, error);
        let event = publish_rows(&service, &documents).await;
        assert!(matches!(event, DocumentNetEvent::Error { .. }), "{event:?}");
        assert_stored(service, storage, 1, (kind, dir.path())).await;

        let storage = storage_on(kind, POLICY, dir.path());
        let service = runs_on(storage.clone(), POLICY).await;
        assert_eq!(numbers(&service, 0), [1]);
        assert_eq!(rows_left(&storage, &documents).await, 1);
        publish_rows(&service, &documents).await;
        assert_eq!(numbers(&service, 0), [1, 2]);
        assert_eq!(rows_left(&storage, &documents).await, 0);
        stop_node(service, storage).await;
    }
}

// The commit of a publish that shares its database commit with others may fail. What surely did not
// happen is appended by the next try. After an unknown outcome only a restart shows what is there,
// and each event is then there with its cursor and without its row, or not at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_publish_whole() {
    let failures = [
        Failure::Unapplied,
        Failure::BeforeChange,
        Failure::AfterChange,
    ];
    for kind in DatabaseKind::DURABLE.iter().copied() {
        for failure in failures {
            let dir = tempfile::tempdir().expect("temp dir");
            let storage = storage_on(kind, POLICY, dir.path());
            let service = runs_on(storage.clone(), POLICY).await;
            create_shards(&service, 3);
            let documents: Vec<Vec<_>> = (0..3)
                .map(|shard| vec![upsert(shard, 1), upsert(shard, 2)])
                .collect();
            for documents in &documents {
                store_rows(&storage, documents).await;
            }
            let error = Error::new(ErrorKind::Io, "failed by the test");
            service.database().fail_next(failure, error);
            let publishes = documents.iter().map(|own| publish_rows(&service, own));
            futures::future::join_all(publishes).await;

            let (service, storage) = match failure {
                Failure::Unapplied => (service, storage),
                _ => {
                    stop_node(service, storage).await;
                    let storage = storage_on(kind, POLICY, dir.path());
                    (runs_on(storage.clone(), POLICY).await, storage)
                }
            };
            for (shard, documents) in (0..).zip(&documents) {
                let held = numbers(&service, shard).len();
                let left = rows_left(&storage, documents).await;
                assert_eq!((held + left, held % 2), (2, 0), "{kind} {failure:?}");
                let covers = cursor_covers(&storage, &service, shard_topic(shard)).await;
                assert_eq!(covers, held > 0, "{kind} {failure:?}");
                publish_rows(&service, documents).await;
                assert_eq!(numbers(&service, shard), [1, 2], "{kind} {failure:?}");
                assert_eq!(rows_left(&storage, documents).await, 0);
            }
            assert_stored(service, storage, 3, (kind, dir.path())).await;
        }
    }
}
