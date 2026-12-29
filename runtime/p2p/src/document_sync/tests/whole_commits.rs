//! Tests that the commit of a publish and the one of a reconcile each hold everything or nothing:
//! after a hard stop at any storage step, under forced conflicts and after a failed commit.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::packed_events::{
    append_pack, created, logged, minted, mixed_payloads, packed_topic, refused, row_of,
};
use super::publish_runs::{create_shards, numbers, runs_on, shard_topic, upsert};
use super::*;
use ::irokle::storage::TopicView;
use aruna_core::document::SettledRow;
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::keyspaces::{REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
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
use std::time::Duration;

const POLICY: FjallPersistPolicy = FjallPersistPolicy::SyncAll;
const STEP_ENV: &str = "ARUNA_NET_HARD_STOP_STEP";
const WORK_ENV: &str = "ARUNA_NET_HARD_STOP_WORK";
const STOPPED_CHILD: &str = "document_sync::tests::whole_commits::stopped_child";
/// The exit code of a child that reached its step.
const STOPPED: i32 = 9;

/// Runs what `on_effect` does with each effect that a service sends to `real`, each on its own
/// task, so that commits still wait together.
pub(super) fn proxied<F>(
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
        // Parts commit side by side, so a later step of another child can lie before their commit.
        let ordered = work == "parts" || outcomes.is_sorted();
        assert!(ordered, "{kind} {work}: {outcomes:?}");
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
            "parts" => {
                create_shards(&service, PART_SHARDS);
                store_rows(&real, &split_documents()).await;
                armed.store(true, Ordering::SeqCst);
                publish_rows(&service, &split_documents()).await;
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

/// Topics whose documents a publish splits into two parts, and the events of each.
const PART_SHARDS: u32 = 4;
const PART_EVENTS: u64 = 66;

fn split_documents() -> Vec<DocumentSyncPublish> {
    (1..=PART_EVENTS)
        .flat_map(|number| (0..PART_SHARDS).map(move |shard| upsert(shard, number)))
        .collect()
}

/// The documents of each part of a publish of [`split_documents`].
fn split_places(service: &DocumentSyncService) -> [Vec<usize>; 2] {
    let parts = service.publish_parts(split_documents(), (Vec::new(), Vec::new()));
    let places = parts
        .iter()
        .map(|part| part.iter().map(|one| one.index).collect());
    let places: Vec<Vec<usize>> = places.collect();
    places.try_into().expect("the publish has two parts")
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

/// Whether the events of the topic are applied. They never are only in part.
async fn cursor_covers(service: &DocumentSyncService, topic_id: ::irokle::TopicId) -> bool {
    let covers = cursor_advanced(service, topic_id).await;
    let applied = service.applied_test_clock(topic_id).await;
    assert!(covers || applied.is_empty(), "applied in part: {applied:?}");
    covers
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
            let covers = cursor_covers(&service, shard_topic(shard)).await;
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

// A process may also stop while the parts of a publish commit side by side. Each topic then has all
// its events with its cursor and without their rows, or nothing but the rows.
#[tokio::test]
async fn stopped_parts_whole() {
    stop_everywhere("parts", async |storage, service| {
        let documents = split_documents();
        let all: Vec<u64> = (1..=PART_EVENTS).collect();
        let mut published = Vec::new();
        for shard in 0..PART_SHARDS {
            let held = numbers(&service, shard);
            assert!(held.is_empty() || held == all, "{held:?}");
            let own: Vec<_> = (all.iter()).map(|number| upsert(shard, *number)).collect();
            let left = if held.is_empty() { own.len() } else { 0 };
            assert_eq!(rows_left(&storage, &own).await, left, "shard {shard}");
            let covers = cursor_covers(&service, shard_topic(shard)).await;
            assert_eq!(covers, !held.is_empty(), "the cursor of shard {shard}");
            published.push(covers);
        }

        let event = publish_rows(&service, &documents).await;
        let complete = matches!(event, DocumentNetEvent::DocumentsPublished { .. });
        assert!(complete, "the next drain publishes: {event:?}");
        for shard in 0..PART_SHARDS {
            assert_eq!(numbers(&service, shard), all);
        }
        assert_eq!(rows_left(&storage, &documents).await, 0);
        published.iter().all(|published| *published)
    })
    .await;
}

/// How the commits of one part end while the test disturbs them.
#[derive(Clone, Copy, Debug, PartialEq)]
enum PartFailure {
    /// Nothing was applied, and the publish knows it or not.
    Refused,
    Lost,
    /// It was applied, but nobody hears of it.
    Unheard,
}

/// Ends each commit that takes one of the outbox `rows` as `failure` says, while `armed`.
fn failing_part(
    real: &StorageHandle,
    failure: PartFailure,
    (armed, rows): (Arc<AtomicBool>, BTreeSet<Vec<u8>>),
) -> StorageHandle {
    let broken = Arc::new(std::sync::Mutex::new(BTreeSet::new()));
    proxied(real, move |real, effect| {
        let abort = match &effect {
            StorageEffect::BatchRead {
                reads,
                txn_id: Some(txn_id),
            } if reads.iter().any(|(_, key)| rows.contains(&key[..])) => {
                broken.lock().unwrap().insert(*txn_id);
                None
            }
            StorageEffect::CommitTransaction { txn_id } => {
                let broken = broken.lock().unwrap().contains(txn_id);
                (broken && armed.load(Ordering::SeqCst)).then_some(*txn_id)
            }
            _ => None,
        };
        async move {
            let Some(txn_id) = abort else {
                return real.send_storage_effect(effect).await;
            };
            let ending = match failure {
                PartFailure::Unheard => effect,
                _ => StorageEffect::AbortTransaction { txn_id },
            };
            real.send_storage_effect(ending).await;
            let error = match failure {
                PartFailure::Refused => StorageError::QueueFull,
                _ => StorageError::Timeout,
            };
            Event::Storage(StorageEvent::Error { error })
        }
    })
}

// The parts of a publish end apart: one whose commit fails, or whose outcome nobody knows, retries
// with its topics alone, and what did not happen keeps its rows. The next publish appends it once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_part_stays() {
    use PartFailure::{Lost, Refused, Unheard};
    let documents = split_documents();
    for kind in DatabaseKind::DURABLE.iter().copied() {
        for failure in [Refused, Lost, Unheard] {
            let dir = tempfile::tempdir().expect("temp dir");
            let real = storage_on(kind, POLICY, dir.path());
            let armed = Arc::new(AtomicBool::new(false));
            // The first document tells which part fails; a service of its own names the others.
            let [failing, others] = split_places(&runs_on(test_storage().1, POLICY).await);
            let own = |places: &[usize]| -> Vec<_> {
                places
                    .iter()
                    .map(|place| documents[*place].clone())
                    .collect()
            };
            let (broken, good) = (own(&failing), own(&others));
            let rows = broken
                .iter()
                .map(|document| outbox_row(document).0.to_vec());
            let proxy = failing_part(&real, failure, (armed.clone(), rows.collect()));
            let service = runs_on(proxy.clone(), POLICY).await;
            assert_eq!(service.delivery_lag(0).unwrap().owed, 0);
            let topics: Vec<_> = (0..PART_SHARDS).map(shard_topic).collect();
            (service.ensure_sync_topics(&topics, vec![node(92)])).expect("shard topic geneses");
            store_rows(&real, &documents).await;

            armed.store(true, Ordering::SeqCst);
            let event = publish_rows(&service, &documents).await;
            let DocumentNetEvent::DocumentsPartiallyPublished {
                published_indices,
                retry_indices,
                settled,
                ..
            } = event
            else {
                panic!("{kind} {failure:?}: one part publishes: {event:?}");
            };
            assert_eq!(
                (published_indices, retry_indices),
                (others.clone(), failing)
            );
            assert_eq!(settled, others);
            assert_eq!(rows_left(&real, &good).await, 0);
            let left = if failure == Unheard { 0 } else { broken.len() };
            assert_eq!(rows_left(&real, &broken).await, left, "{kind} {failure:?}");
            if failure == Unheard {
                // The absent peer lacks also what was committed without an answer.
                let owed = service.delivery_lag(1).unwrap().owed;
                assert_eq!(owed, PART_SHARDS as usize, "{kind}");
            }

            // What the failed part left is on the disk, and nothing of it only in memory.
            proxy.leave_origin();
            drop(proxy);
            stop_node(service, real).await;
            let real = storage_on(kind, POLICY, dir.path());
            let service = runs_on(real.clone(), POLICY).await;
            let event = publish_rows(&service, &broken).await;
            let complete = matches!(event, DocumentNetEvent::DocumentsPublished { .. });
            assert!(complete, "{kind} {failure:?}: {event:?}");
            assert_eq!(rows_left(&real, &documents).await, 0);
            for shard in 0..PART_SHARDS {
                let all: Vec<u64> = (1..=PART_EVENTS).collect();
                assert_eq!(numbers(&service, shard), all, "{kind} {failure:?}");
            }
            assert_stored(service, real, PART_SHARDS, (kind, dir.path())).await;
        }
    }
}

// The parts of a publish commit side by side: each round, all four commits are asked for before one
// of them runs. They change no common row, so none meets a conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parts_never_conflict() {
    const ROUNDS: u64 = 20;
    const SHARDS: u32 = 64;
    for kind in DatabaseKind::DURABLE.iter().copied() {
        let dir = tempfile::tempdir().expect("temp dir");
        let real = storage_on(kind, POLICY, dir.path());
        let (commits, lost) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let seen = (commits.clone(), lost.clone());
        let together = Arc::new(tokio::sync::Barrier::new(4));
        let proxy = proxied(&real, move |real, effect| {
            let commit = matches!(effect, StorageEffect::CommitTransaction { .. });
            commits.fetch_add(usize::from(commit), Ordering::SeqCst);
            let (lost, together) = (lost.clone(), together.clone());
            async move {
                if commit {
                    let met = tokio::time::timeout(Duration::from_secs(30), together.wait());
                    met.await.expect("a commit waited for the other parts");
                }
                let event = real.send_storage_effect(effect).await;
                let failed = matches!(event, Event::Storage(StorageEvent::Error { .. }));
                lost.fetch_add(usize::from(failed), Ordering::SeqCst);
                event
            }
        });
        let service = runs_on(proxy.clone(), POLICY).await;
        create_shards(&service, SHARDS);
        for round in 0..ROUNDS {
            let numbers = 8 * round + 1..=8 * round + 8;
            let documents: Vec<_> = numbers
                .flat_map(|number| (0..SHARDS).map(move |shard| upsert(shard, number)))
                .collect();
            store_rows(&real, &documents).await;
            let event = publish_rows(&service, &documents).await;
            let complete = matches!(event, DocumentNetEvent::DocumentsPublished { .. });
            assert!(complete, "{event:?}");
        }
        let (commits, lost) = (seen.0.load(Ordering::SeqCst), seen.1.load(Ordering::SeqCst));
        assert_eq!((commits, lost), (4 * ROUNDS as usize, 0), "{kind}");
        proxy.leave_origin();
        drop(proxy);
        assert_stored(service, real, SHARDS, (kind, dir.path())).await;
    }
}

/// A metadata document with its create event and its mapping event, on the topic of its shard.
struct PlacedDocument {
    topic: ::irokle::TopicId,
    events: [(DocumentTarget, Vec<u8>, DocumentChange); 2],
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
        let [created, minted] = [1, 2].map(|part| Ulid::from_parts(2_156 + part, shard.into()));
        let mut create = metadata_create_event(group_id, document_id, 100, created, 91);
        create.record.placement = placement;
        let mapping = pid_mapping(document_id, node(91), minted);
        let event = DocumentTarget::MetadataCreateEvent {
            document_id,
            event_id: created,
        };
        PlacedDocument {
            topic: event.sync_topic_id(create.record.realm_id, &placement),
            events: [
                (
                    event,
                    postcard::to_allocvec(&create).expect("the event encodes"),
                    DocumentChange {
                        base: None,
                        current: DocumentSyncRevision {
                            generation: 1,
                            event_id: created,
                            actor: node(91),
                            updated_at_ms: 100,
                        },
                        kind: DocumentChangeKind::Upsert,
                        placement,
                    },
                ),
                (
                    persistent_id_target(document_id),
                    mapping.to_bytes().expect("the mapping encodes"),
                    persistent_id_change(&mapping, placement),
                ),
            ],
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
        let event = |(target, bytes, change): (DocumentTarget, Vec<u8>, DocumentChange)| {
            DocumentSyncPublish::Upsert {
                event_id: change.current.event_id,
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
            let covers = cursor_covers(&service, document.topic).await;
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
            assert!(cursor_covers(&service, topic_id).await);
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
        let good = [logged(&created(4, 1)), minted(&created(4, 1))];
        let mut before = None;
        for _ in 0..3 {
            let covers = cursor_covers(&service, topic_id).await;
            for event in &good {
                let row = row_of(&storage, event).await;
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
        assert!(cursor_covers(&service, topic_id).await);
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
    assert!(cursor_covers(&service, shard_topic(1)).await);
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

/// Rewrites the realm config row, which a publish reads, so that one which read it before
/// conflicts. The rows of this test have no config, so it stays absent.
async fn touch_config(storage: &StorageHandle, realm_id: RealmId) {
    let touch = StorageEffect::Delete {
        key_space: REALM_CONFIG_KEYSPACE,
        key: realm_id.as_bytes().to_vec().into(),
        txn_id: None,
    };
    let event = storage.send_storage_effect(touch).await;
    assert!(
        matches!(event, Event::Storage(StorageEvent::DeleteResult { .. })),
        "{event:?}"
    );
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
                    touch_config(&real, RealmId::from_bytes([42; 32])).await;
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
            assert!(cursor_covers(&service, shard_topic(shard)).await);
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
                let covers = cursor_covers(&service, shard_topic(shard)).await;
                assert_eq!(covers, held > 0, "{kind} {failure:?}");
                publish_rows(&service, documents).await;
                assert_eq!(numbers(&service, shard), [1, 2], "{kind} {failure:?}");
                assert_eq!(rows_left(&storage, documents).await, 0);
            }
            assert_stored(service, storage, 3, (kind, dir.path())).await;
        }
    }
}
