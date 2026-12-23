//! Tests that the commit of a publish and the one of a reconcile each hold everything or nothing:
//! after a hard stop at any storage step, under forced conflicts and after a failed commit.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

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
const STOPPED_CHILD: &str = "document_sync::tests::publish_commit::stopped_child";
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
