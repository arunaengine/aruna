//! Tests runs that commit staged graph changes with rows of their own: a graph and its row are
//! there together or not at all, whatever happens to the run, the commit or the process.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::poll_fn;
use std::path::Path;
use std::pin::pin;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::Poll;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::Event;
use aruna_core::handle::{CommitPart, StoragePort};
use aruna_core::metadata::{
    ApplyRoCrateRequest, MetadataEffect, MetadataError, MetadataEvent, MetadataGraphPolicy,
    MetadataRequestDurability,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::types::{Key, Value};
use aruna_rdf_graph::{GraphHandle, GraphOptions, MetadataSearchStorage};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_storage::storage::worker::FjallStorage;
use craqle::commonstorage::{self, DatabaseKind, Durability, ErrorKind, Failure};
use irokle::{BoundEvent, DatabaseStorage, EventEnvelope, Irokle, Storage, actor_id_for};
use serde::{Deserialize, Serialize};
use tempfile::{TempDir, tempdir};
use tokio::sync::oneshot;

use crate::driver::{DriverContext, drive, drive_retry};
use crate::explore::{Scenario, assert_sound};
use crate::testing::{read_value, send_metadata_effect, test_context};

/// The rows of the node beside its graphs: the name each graph has, by its IRI.
const SPACE: &str = "node_state";
/// The row every run of [`StoreNames`] counts itself in.
const COUNT: &[u8] = b"count";
const KIND_ENV: &str = "ARUNA_STAGED_STOP_KIND";
const ROOT_ENV: &str = "ARUNA_STAGED_STOP_ROOT";
const STEP_ENV: &str = "ARUNA_STAGED_STOP_STEP";
/// The exit code of a child that reached its step.
const STOPPED: i32 = 9;

/// Gives each graph a name, or deletes it without one, and stores the same in rows of the node.
#[derive(Clone, Debug, PartialEq)]
struct StoreNames {
    names: Vec<(String, Option<String>)>,
    step: usize,
}

impl StoreNames {
    fn new(names: &[(usize, Option<&str>)]) -> Self {
        let names = names
            .iter()
            .map(|(graph, name)| (graph_iri(*graph), name.map(str::to_string)));
        Self {
            names: names.collect(),
            step: 0,
        }
    }
}

impl Operation for StoreNames {
    type Output = u64;
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<u64>, IoError> {
        let changes = self
            .names
            .iter()
            .map(|(graph_iri, name)| change(graph_iri, name.as_deref()));
        let stage = MetadataEffect::StageGraphs {
            changes: changes.collect(),
            records: Vec::new(),
        };
        Ok(Next::Call(IoCall::from(Effect::Metadata(stage))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<u64>, IoError> {
        self.step += 1;
        match self.step {
            1 => {
                let Event::Metadata(MetadataEvent::GraphsStaged { answers, .. }) =
                    result.event()?
                else {
                    return Err(IoError::Aborted);
                };
                // A refused graph gets no row either.
                let mut answers = answers.into_iter();
                self.names
                    .retain(|_| !matches!(answers.next(), Some(MetadataEvent::Error { .. })));
                Ok(Next::Call(IoCall::Read(vec![(SPACE, COUNT.into())])))
            }
            2 => {
                let count = result.value()?.map_or(0, |count| u64::from(count[0])) + 1;
                let mut rows = vec![(SPACE, Key::from(COUNT), Value::from(vec![count as u8]))];
                let named = self.names.iter().filter_map(|(graph_iri, name)| {
                    let name = Value::from(name.as_ref()?.as_bytes());
                    Some((SPACE, Key::from(graph_iri.as_bytes()), name))
                });
                rows.extend(named);
                Ok(Next::Call(IoCall::Write(rows)))
            }
            3 => {
                let gone = self.names.iter().filter(|(_, name)| name.is_none());
                let rows = gone.map(|(graph_iri, _)| (SPACE, Key::from(graph_iri.as_bytes())));
                Ok(Next::Call(IoCall::Delete(rows.collect())))
            }
            _ => Ok(Next::Done(0)),
        }
    }
}

fn graph_iri(graph: usize) -> String {
    format!("https://w3id.org/aruna/staged-{graph}")
}

fn change(graph_iri: &str, name: Option<&str>) -> MetadataEffect {
    let Some(name) = name else {
        return MetadataEffect::DeleteGraph {
            graph_iri: graph_iri.to_string(),
        };
    };
    let jsonld = format!(
        r#"{{"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
            {{"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
              "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
              "about": {{"@id": "{graph_iri}"}}}},
            {{"@id": "{graph_iri}", "@type": "Dataset", "name": "{name}",
              "description": "Staged", "datePublished": "2026-12-23",
              "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}}}]}}"#
    );
    MetadataEffect::ApplyRoCrate {
        request: ApplyRoCrateRequest {
            graph_iri: graph_iri.to_string(),
            jsonld,
            policy: MetadataGraphPolicy {
                public: true,
                permission_paths: vec!["/staged".to_string()],
            },
            durability: MetadataRequestDurability::WalAlreadyDurable,
            deterministic_actor: None,
        },
    }
}

fn open_graph(storage: &StorageHandle, files: &Path) -> GraphHandle {
    let node_id = iroh::SecretKey::from_bytes(&[5; 32]).public();
    let options = GraphOptions::default().with_search_storage(MetadataSearchStorage::Memory);
    GraphHandle::open(files.join("graph"), node_id, None, storage.clone(), options)
        .expect("the graph store opens")
}

fn context_on(storage: StorageHandle, files: &Path) -> DriverContext {
    DriverContext {
        graph_handle: Some(open_graph(&storage, files)),
        ..test_context(storage)
    }
}

fn open_storage(kind: DatabaseKind, root: &Path) -> StorageHandle {
    let path = root.join("node");
    let path = path.to_str().expect("a UTF-8 path");
    let policy = FjallPersistPolicy::Buffer;
    FjallStorage::open_database(kind, path, policy, CACHE_BYTES, SLOW_CALL).expect("storage opens")
}

/// A node on each durable database.
async fn every_node(check: impl AsyncFn(TempDir, DriverContext)) {
    for kind in DatabaseKind::DURABLE {
        let dir = tempdir().expect("a folder");
        let context = context_on(open_storage(*kind, dir.path()), dir.path());
        check(dir, context).await;
    }
}

/// The name the graph has, or `None` without the graph. Panics when its row says something else.
async fn name_of(context: &DriverContext, graph: usize) -> Option<String> {
    let graph_iri = graph_iri(graph);
    let row = read_value(
        &context.storage_handle,
        SPACE,
        graph_iri.as_bytes().to_vec(),
    )
    .await;
    let row = row.map(|name| String::from_utf8(name.to_vec()).expect("a name"));
    let export = MetadataEffect::ExportRoCrate {
        graph_iri: graph_iri.clone(),
    };
    let held = match send_metadata_effect(context, export).await {
        Event::Metadata(MetadataEvent::RoCrateExportResult { jsonld, .. }) => Some(jsonld),
        Event::Metadata(MetadataEvent::Error {
            error: MetadataError::GraphNotFound,
            ..
        }) => None,
        other => panic!("the graph is read: {other:?}"),
    };
    match (&held, &row) {
        (None, None) => {}
        (Some(jsonld), Some(name)) if jsonld.contains(&format!("\"{name}\"")) => {}
        other => panic!("{graph_iri} and its row differ: {other:?}"),
    }
    row
}

async fn names(context: &DriverContext, graphs: usize) -> Vec<Option<String>> {
    let mut names = Vec::new();
    for graph in 0..graphs {
        names.push(name_of(context, graph).await);
    }
    names
}

fn some(name: &str) -> Option<String> {
    Some(name.to_string())
}

/// Nothing of an ended run is left: the storage forgot it and its graphs are free again.
async fn assert_free(context: &DriverContext, graph: usize) {
    let freed = drive(StoreNames::new(&[(graph, Some("freed"))]), context);
    let freed = tokio::time::timeout(Duration::from_secs(20), freed).await;
    freed.expect("the graph is free").expect("the run commits");
    assert_eq!(context.storage_handle.pending_transactions(), 0);
}

// Many documents and their rows are one commit. A refused document leaves the others alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_commits_once() {
    every_node(async |_dir, context| {
        let db = context.storage_handle.database().expect("a database");
        drive(
            StoreNames::new(&[(1, Some("old")), (2, Some("gone"))]),
            &context,
        )
        .await
        .expect("the set commits");
        let mut set = StoreNames::new(&[(0, Some("new")), (1, Some("next")), (2, None)]);
        // A graph without a root is no RO-Crate.
        set.names.push((graph_iri(3), some("\"} broken")));
        let syncs = db.sync_count();
        drive(set, &context).await.expect("the set commits");
        assert_eq!(db.sync_count(), syncs, "a buffered node syncs nothing");
        let held = names(&context, 4).await;
        assert_eq!(held, [some("new"), some("next"), None, None]);
        assert_free(&context, 0).await;
    })
    .await;
}

// Runs whose commits wait together all come through: those of one graph wait for each other, and
// one whose rows another run changed first decides again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joined_runs_agree() {
    every_node(async |_dir, context| {
        let runs = (0..24).map(|run| {
            let context = context.clone();
            tokio::spawn(async move {
                let name = format!("run {run}");
                let set = StoreNames::new(&[(run % 3, Some(&name)), (3 + run, Some(&name))]);
                // All runs change one row, so a run may lose more often than it tries again.
                loop {
                    let set = set.clone();
                    match drive_retry(move || set.clone(), &context, b"joined").await {
                        Err(IoError::Conflict) => {}
                        ended => break ended,
                    }
                }
            })
        });
        for run in runs.collect::<Vec<_>>() {
            run.await.expect("the run ends").expect("the run commits");
        }
        assert!(names(&context, 27).await.iter().all(Option::is_some));
        let count = read_value(&context.storage_handle, SPACE, COUNT.to_vec()).await;
        assert_eq!(count.as_deref(), Some(&[24u8][..]), "no run was lost");
        assert_eq!(context.storage_handle.pending_transactions(), 0);
    })
    .await;
}

/// The node after a restart, once its graph store has nothing left to commit by itself.
async fn restarted(dir: &TempDir, context: DriverContext) -> DriverContext {
    let kind = context
        .storage_handle
        .database()
        .expect("a database")
        .kind();
    let DriverContext {
        storage_handle,
        graph_handle,
        ..
    } = context;
    // The storage ends with its last handle, and the graph store holds one.
    let closed = graph_handle.expect("a graph store").close().await;
    closed.expect("it closes");
    storage_handle.close().await;
    let context = context_on(open_storage(kind, dir.path()), dir.path());
    let graph = context.graph_handle.as_ref().expect("a graph store");
    graph.ensure_query_indexes().await.expect("the indexes");
    graph
        .flush_search_updates()
        .await
        .expect("the search index");
    context
}

// A failed commit tells the run whether its graph may be there, and graph and row agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_commits_whole() {
    for (failure, unknown) in [(Failure::Unapplied, false), (Failure::AfterChange, true)] {
        every_node(async |dir, context| {
            drive(StoreNames::new(&[(0, Some("old"))]), &context)
                .await
                .expect("the run commits");
            let context = restarted(&dir, context).await;
            let db = context.storage_handle.database().expect("a database");
            let error = commonstorage::Error::new(ErrorKind::Io, "failed by the test");
            db.fail_next(failure, error);
            drop(db);
            let failed = drive(StoreNames::new(&[(0, Some("new"))]), &context).await;
            let failed = failed.expect_err("the commit fails");
            let told = matches!(&failed, IoError::Storage(error) if !error.proves_no_commit());
            assert_eq!(told, unknown, "{failed:?}");
            if !unknown {
                assert_eq!(name_of(&context, 0).await, some("old"));
                assert_free(&context, 0).await;
                return;
            }
            // Only a restart settles an unknown commit.
            let context = restarted(&dir, context).await;
            assert_eq!(name_of(&context, 0).await, some("new"));
        })
        .await;
    }
}

/// Polls `run` until it ends or its caller leaves: after `polls` polls, while the run waits for an
/// answer or once that is `answered`. Tells whether the run ended.
async fn leave_after(run: impl Future, polls: usize, answered: bool) -> bool {
    let (mut run, mut polled) = (pin!(run), 0);
    poll_fn(|cx| {
        if answered && polled == polls {
            return Poll::Ready(false);
        }
        polled += 1;
        match run.as_mut().poll(cx) {
            Poll::Ready(_) => Poll::Ready(true),
            Poll::Pending if !answered && polled == polls => Poll::Ready(false),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

// A caller that leaves takes its graph changes and rows along at any point before the commit, and
// neither its graphs nor its place among the staged transactions stay taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gone_callers_free() {
    every_node(async |_dir, context| {
        let mut gone = 0;
        // Quick answers end a run within few polls, so each round leaves at other points.
        for round in 0..12 {
            for polls in 1.. {
                let name = format!("{round} {polls}");
                let run = drive(StoreNames::new(&[(0, Some(&name))]), &context);
                let ended = leave_after(run, polls, round % 2 == 0).await;
                while context.storage_handle.pending_transactions() > 0 {
                    tokio::task::yield_now().await;
                }
                name_of(&context, 0).await;
                if ended {
                    break;
                }
                gone += 1;
            }
        }
        assert!(gone > 0, "no caller left");
        assert_free(&context, 0).await;
    })
    .await;
}

/// Tells that the storage thread reached the end of its commit, and holds the thread there.
struct Gate(oneshot::Sender<()>, mpsc::Receiver<()>);

impl CommitPart for Gate {
    fn durability(&self) -> Durability {
        Durability::Buffer
    }

    fn publish(self: Box<Self>) {
        let Self(reached, open) = *self;
        let _ = reached.send(());
        let _ = open.recv();
    }

    fn refuse(self: Box<Self>, _error: &commonstorage::Error) {}
}

// The abort of a caller that left overtakes its read on the bulk lane, which brings the start of
// the transaction. The graph and the place among the staged transactions are free all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overtaken_starts_free() {
    every_node(async |_dir, context| {
        let storage = &context.storage_handle;
        // As many as may be staged at once.
        for graph in 0..24 {
            let (reached, at_gate) = oneshot::channel();
            let (open, gate) = mpsc::channel();
            let txn = storage.database().expect("a database").transaction();
            let gate = Box::new(Gate(reached, gate));
            let owner = StoragePort::attach(storage, txn.expect("a transaction"), gate);
            let mut owner = owner.expect("attached");
            let txn_id = owner.id().expect("it is open");
            let commit = StorageEffect::CommitTransaction { txn_id };
            let other = storage.clone();
            let commit = tokio::spawn(async move { other.send_storage_effect(commit).await });
            at_gate.await.expect("the commit ends");
            owner.finish();

            let bulk = context.bulk();
            let run = drive(StoreNames::new(&[(graph, Some("late"))]), &bulk);
            let queued = async {
                while storage.in_flight() < 2 {
                    tokio::task::yield_now().await;
                }
            };
            tokio::select! {
                ended = run => panic!("the run waits for its read: {ended:?}"),
                () = queued => {}
            }
            open.send(()).expect("the storage thread waits");
            commit.await.expect("the commit is answered");
        }
        while storage.in_flight() > 0 {
            tokio::task::yield_now().await;
        }
        assert_free(&context, 0).await;
        assert_free(&context, 24).await;
    })
    .await;
}

// A storage that closes meanwhile refuses the commit, and no part keeps the database open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_refuses_stage() {
    every_node(async |dir, context| {
        let kind = context
            .storage_handle
            .database()
            .expect("a database")
            .kind();
        let graph = context.graph_handle.clone().expect("a graph store");
        let changes = vec![change(&graph_iri(0), Some("late"))];
        let staged = graph.stage(changes, Vec::new()).await.expect("staged");
        graph.close().await.expect("the graph store closes");
        context.storage_handle.close_writes();
        let late = StoragePort::attach(&context.storage_handle, staged.txn, staged.part);
        assert!(late.is_err());
        let DriverContext {
            storage_handle,
            graph_handle,
            ..
        } = context;
        drop((graph, graph_handle));
        storage_handle.close().await;
        let context = context_on(open_storage(kind, dir.path()), dir.path());
        assert_eq!(name_of(&context, 0).await, None);
    })
    .await;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Note(String);

impl irokle::Event for Note {
    const TYPE_ID: &'static str = "aruna-staged-note";
}

/// Irokle's part of a commit, as document sync builds it, and whether it was told of the commit.
struct SyncPart(irokle::StagedChange, Arc<Mutex<Vec<bool>>>);

impl CommitPart for SyncPart {
    fn durability(&self) -> Durability {
        self.0.durability()
    }

    fn publish(self: Box<Self>) {
        self.1.lock().expect("no test failed").push(true);
        let published = self.0.publish();
        std::thread::spawn(move || published.follow_up());
    }

    fn refuse(self: Box<Self>, error: &commonstorage::Error) {
        self.1.lock().expect("no test failed").push(false);
        self.0.refuse(error);
    }
}

// Craqle and Irokle stage in one transaction: a received event, its graph and its row are there
// together or not at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_shares_commit() {
    for failure in [None, Some(Failure::Unapplied)] {
        every_node(async |_dir, context| {
            let storage = &context.storage_handle;
            let db = storage.database().expect("a database");
            let pressure = irokle::storage::StoragePressure::default();
            let durability = Durability::Buffer;
            let events = DatabaseStorage::open_shared(db.clone(), "sync/", durability, pressure);
            let sync = Irokle::builder()
                .with_storage(events.expect("the sync rows open"))
                .build()
                .expect("Irokle builds");
            let topic = sync.create_topic::<Note>(Default::default());
            let topic_id = topic.expect("a topic").id();
            let view = sync.storage().topic_view(&topic_id, None);
            let genesis = view.expect("topics read").expect("the topic").state.genesis;

            let graph = context.graph_handle.as_ref().expect("a graph store");
            graph
                .flush_search_updates()
                .await
                .expect("the search index");
            let changes = vec![change(&graph_iri(0), Some("both"))];
            let staged = graph.stage(changes, Vec::new()).await.expect("staged");
            let mut txn = staged.txn;
            let mut change = sync.begin_change([topic_id]).expect("the topic is free");
            let event = BoundEvent {
                topic_id,
                actor_id: actor_id_for(topic_id, sync.peer_id()),
                event: EventEnvelope::encode_event(&Note("both".to_string())).expect("an event"),
                genesis,
            };
            let ops = change.create_events(&mut txn, &[event]).expect("an event");
            let told = Arc::new(Mutex::new(Vec::new()));
            let part = SyncPart(change, told.clone());
            let parts: Vec<Box<dyn CommitPart>> = vec![staged.part, Box::new(part)];
            let mut owner = StoragePort::attach(storage, txn, Box::new(parts)).expect("attached");
            let txn_id = owner.id().expect("an open transaction");
            let write = StorageEffect::Write {
                key_space: SPACE,
                key: graph_iri(0).as_bytes().into(),
                value: b"both".as_slice().into(),
                txn_id: Some(txn_id),
            };
            storage.send_storage_effect(write).await;
            if let Some(failure) = failure {
                let error = commonstorage::Error::new(ErrorKind::Io, "failed by the test");
                db.fail_next(failure, error);
            }
            let commit = StorageEffect::CommitTransaction { txn_id };
            storage.send_storage_effect(commit).await;
            owner.finish();
            assert_eq!(*told.lock().expect("no test failed"), [failure.is_none()]);
            let held = sync.storage().get_op(&ops[0].id).expect("ops read");
            assert_eq!(held.is_some(), failure.is_none());
            assert_eq!(name_of(&context, 0).await.is_some(), failure.is_none());
            assert_free(&context, 0).await;
        })
        .await;
    }
}

/// Renames one graph, adds one and deletes one, while a fault meets one of the storage calls.
struct ChangeSet;

const BEFORE: &[(usize, Option<&str>)] = &[(0, Some("old")), (2, Some("gone"))];
const AFTER: &[(usize, Option<&str>)] = &[(0, Some("new")), (1, Some("added")), (2, None)];

/// Whether the names are those after the set or before it; never a mix.
async fn is_changed(context: &DriverContext) -> bool {
    let held = names(context, 3).await;
    let changed = held == [some("new"), some("added"), None];
    assert!(
        changed || held == [some("old"), None, some("gone")],
        "{held:?}"
    );
    changed
}

impl Scenario for ChangeSet {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        context_on(storage, files)
    }

    async fn seed(&self, context: &DriverContext) {
        let seeded = drive(StoreNames::new(BEFORE), context).await;
        seeded.expect("the names are stored");
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let changed = drive(StoreNames::new(AFTER), context).await;
        changed.map(drop).map_err(|error| error.to_string())
    }

    async fn recover(&self, _context: &DriverContext) {}

    async fn check(&self, context: &DriverContext, _: &Path, acknowledged: bool) -> Vec<String> {
        match is_changed(context).await || !acknowledged {
            true => Vec::new(),
            false => vec!["the acknowledged set is gone".to_string()],
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_survives_faults() {
    assert_sound(&ChangeSet).await;
}

/// Ends the process at step `stop`: each storage call has a step before it and one after it.
fn stopping_storage(real: &StorageHandle, stop: usize) -> StorageHandle {
    let (proxy, receivers) = real.proxy_channels();
    drop(receivers.bulk);
    let (real, runtime) = (real.clone(), tokio::runtime::Handle::current());
    std::thread::spawn(move || {
        let steps = Arc::new(AtomicUsize::new(0));
        while let Ok((effect, response, _span, _queued, in_flight)) = receivers.foreground.recv() {
            let (real, steps) = (real.clone(), steps.clone());
            runtime.spawn(async move {
                let pass = || {
                    if steps.fetch_add(1, Ordering::SeqCst) == stop {
                        std::process::exit(STOPPED);
                    }
                };
                pass();
                let Event::Storage(event) = real.send_storage_effect(effect).await else {
                    unreachable!("a storage call answers a storage event");
                };
                pass();
                let _ = response.send(event);
                drop(in_flight);
            });
        }
    });
    proxy
}

// A process may end at any step of a run on a real database. After the restart graph and row agree
// for every document, and an answered run is there whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopped_set_whole() {
    for kind in DatabaseKind::DURABLE {
        let mut outcomes = Vec::new();
        for step in 0.. {
            let dir = tempdir().expect("a folder");
            let status = Command::new(std::env::current_exe().expect("the test binary"))
                .args([
                    "driver::staged_test::stopped_child",
                    "--exact",
                    "--nocapture",
                ])
                .env(KIND_ENV, kind.label())
                .env(ROOT_ENV, dir.path())
                .env(STEP_ENV, step.to_string())
                .status()
                .expect("the child runs");
            let context = context_on(open_storage(*kind, dir.path()), dir.path());
            outcomes.push(is_changed(&context).await);
            match status.code() {
                Some(STOPPED) => {}
                Some(0) => break,
                _ => panic!("the child failed: {status}"),
            }
        }
        // The first steps come before the commit, and the child that ran to its end did it.
        assert_eq!((outcomes[0], outcomes.last()), (false, Some(&true)));
        assert!(
            outcomes.len() > 3 && outcomes.is_sorted(),
            "{kind}: {outcomes:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopped_child() {
    let (Ok(kind), Ok(root)) = (std::env::var(KIND_ENV), std::env::var(ROOT_ENV)) else {
        return;
    };
    let step = std::env::var(STEP_ENV).expect("a step");
    let root = Path::new(&root);
    let real = open_storage(kind.parse().expect("a database"), root);
    let context = context_on(real.clone(), root);
    ChangeSet.seed(&context).await;
    let stopping = stopping_storage(&real, step.parse().expect("a number"));
    let context = DriverContext {
        graph_handle: context.graph_handle.clone(),
        ..test_context(stopping)
    };
    ChangeSet.act(&context).await.expect("the set commits");
    std::process::exit(0);
}

// The memory storage of the tests holds graphs and rows in the same way.
#[tokio::test]
async fn memory_node_restarts() {
    let dir = tempdir().expect("a folder");
    let storage = MemoryStorage::open();
    let context = context_on(storage.clone(), dir.path());
    drive(StoreNames::new(AFTER), &context)
        .await
        .expect("the set commits");
    let staged = context.graph_handle.as_ref().expect("a graph store");
    let staged = staged.stage(vec![change(&graph_iri(0), Some("open"))], Vec::new());
    let staged = staged.await.expect("staged");
    let open = StoragePort::attach(&storage, staged.txn, staged.part).expect("attached");
    drop(context);
    let context = context_on(MemoryStorage::reopen(&storage), dir.path());
    drop(open);
    assert_eq!(names(&context, 3).await, [some("new"), some("added"), None]);
}
