//! Times fixed workloads through the runner on real backends in temporary folders and prints rates.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Lints overflow the default query depth on the nested async writer tasks, as in the regime roots.
#![recursion_limit = "512"]

#[path = "../tests/operations/convergence/mod.rs"]
mod convergence;
#[path = "../tests/operations/topology/mod.rs"]
mod topology;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aruna::tasks::incoming::restore::drain_notification_outbox;
use aruna_blob::blob::BlobHandler;
use aruna_clock::unix_timestamp_millis;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm, StorageEffect};
use aruna_core::events::{Event, GroupEvent, GroupResult, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    API_STATE_KEYSPACE, APPLIED_SYNC_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, EVENT_LOG_KEYSPACE,
    MATERIALIZATION_CAPTURE_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE, NOTIFICATION_OUTBOX_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::execution::notification::{
    NotificationClass, NotificationKind, NotificationRecord,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{Backend, BackendConfig, BucketInfo};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::structured_id::StructuredId;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentOperation, mint_local_document,
};
use aruna_ops_data::metadata::get_document::GetDocumentOperation;
use aruna_ops_data::s3::bucket::create::CreateBucketOperation;
use aruna_ops_data::s3::object::get::{GetObjectInput, GetObjectOperation};
use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::sync::notification_outbox::{
    EmitNotificationsInput, EmitNotificationsOperation,
};
use aruna_p2p::NetHandle;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::persistence::FjallPersistPolicy;
use aruna_test_harness::projection::project_logged_events;
use commonstorage::KeyspaceOptions;
use convergence::{NO_PROGRESS_TIMEOUT, wait_empty_queues, wait_for_visibility};
use futures_util::StreamExt;
use futures_util::future::join_all;
use tempfile::TempDir;
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, sleep};
use topology::{
    BoxError, TestNode, WriterSettings, build_realm_nodes, init_logging, make_runtime,
    mixed_payload, node_targets, open_store, run_writers, scaffold_payload, shutdown_nodes,
};
use ulid::Ulid;

const REALM_NODES: usize = 3;
const TOTAL_CREATES: usize = 2000;
const WRITER_LEVELS: [usize; 4] = [1, 8, 32, 64];
const SPREAD_WRITERS: usize = 64;
const SPREAD_DOCS: usize = 16;
const SAMPLE_DOCS: usize = 100;
const DRAIN_WRITERS: usize = 32;
const DRAIN_DOCS: usize = 512;
const SCALE_DOCS: usize = 18_432;
const SCALE_POLL: Duration = Duration::from_millis(100);
const SCALE_QUIET: usize = 20;
const VISIBLE_BATCH: usize = 64;
const VISIBLE_POLL: Duration = Duration::from_millis(20);
const TAIL_WRITERS: usize = 24;
const TAIL_DOCS: usize = 500;
const TAIL_PERIOD: Duration = Duration::from_millis(40);
const PROBE_PERIOD: Duration = Duration::from_millis(500);
const PROBE_POLL: Duration = Duration::from_millis(50);
const PROBE_TIMEOUT: Duration = Duration::from_secs(60);
const OUTBOX_SIZE: usize = 10_000;
const EMIT_BATCH: usize = 100;
const STORAGE_ROWS: usize = 100_000;
const WRITE_BATCH: usize = 1000;
const READ_BATCH: usize = 100;
const OBJECT_COUNT: usize = 500;
const OBJECT_BYTES: usize = 4096;
const BUCKET: &str = "measure";
const RUNNER_RUNS: usize = 20_000;
const RUNNER_READS: usize = 16;

fn main() -> Result<(), BoxError> {
    init_logging();
    match std::env::args().nth(1) {
        Some(workload) => run_child(&workload),
        None => run_each(),
    }
}

/// Workloads in run order; each runs in its own child process, so the nodes, stores and
/// background tasks of one workload cannot slow down or starve the next one.
const WORKLOADS: [&str; 14] = [
    "create-1",
    "create-8",
    "create-32",
    "create-64",
    "spread",
    "converge",
    "scale-1",
    "scale-3",
    "scale-6",
    "scale-12",
    "tail",
    "outbox",
    "single",
    "runner",
];

/// The single node of the storage and object workloads, kept alive with its folder.
struct Node {
    _dir: TempDir,
    net: NetHandle,
    context: Arc<DriverContext>,
}

/// Reads `reads` stored rows, one after another or as one effect group.
#[derive(Debug, PartialEq)]
struct ReadRows {
    reads: usize,
    grouped: bool,
    answered: usize,
}

impl Operation for ReadRows {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        Ok(Next::Call(match self.grouped {
            true => IoCall::Group(EffectGroup {
                members: (0..self.reads).map(runner_read).collect(),
                limit: self.reads,
                form: GroupForm::All { deadline: None },
            }),
            false => IoCall::from(runner_read(0)),
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        match result {
            IoResult::Group(GroupEvent::Finished { results }) if self.grouped => {
                let done = (results.iter())
                    .filter(|result| matches!(result, GroupResult::Done(_)))
                    .count();
                match done >= self.reads {
                    true => Ok(Next::Done(())),
                    false => Err(read_failed()),
                }
            }
            IoResult::Event(event) if !self.grouped => match *event {
                Event::Storage(StorageEvent::ReadResult { value: Some(_), .. }) => {
                    self.answered += 1;
                    match self.answered >= self.reads {
                        true => Ok(Next::Done(())),
                        false => Ok(Next::Call(IoCall::from(runner_read(self.answered)))),
                    }
                }
                _ => Err(read_failed()),
            },
            _ => Err(read_failed()),
        }
    }
}

fn run_each() -> Result<(), BoxError> {
    let program = std::env::current_exe()?;
    for workload in WORKLOADS {
        let status = std::process::Command::new(&program)
            .arg(workload)
            .status()?;
        if !status.success() {
            return Err(format!("workload {workload} failed: {status}").into());
        }
    }
    Ok(())
}

fn run_child(workload: &str) -> Result<(), BoxError> {
    let runtime = make_runtime()?;
    let result = runtime.block_on(run_workload(workload));
    runtime.shutdown_timeout(Duration::from_secs(10));
    result
}

async fn run_workload(workload: &str) -> Result<(), BoxError> {
    if let Some(writers) = workload.strip_prefix("create-") {
        let writers: usize = writers.parse()?;
        let level = WRITER_LEVELS
            .iter()
            .position(|&level| level == writers)
            .ok_or("unknown writer level")?;
        return measure_creates(91 + level as u8, writers).await;
    }
    if let Some(nodes) = workload.strip_prefix("scale-") {
        return measure_scale(nodes.parse()?).await;
    }
    match workload {
        "spread" => measure_spread().await,
        "converge" => measure_drain().await,
        "tail" => measure_tail().await,
        "outbox" => measure_outbox().await,
        "runner" => measure_runner().await,
        "single" => {
            let single = spawn_single().await?;
            let result = match measure_reads(&single.context).await {
                Ok(()) => measure_objects(&single).await,
                Err(error) => Err(error),
            };
            single.net.shutdown().await;
            result
        }
        other => Err(format!("unknown workload {other}").into()),
    }
}

fn report(workload: &str, detail: &str, count: usize, seconds: f64) {
    let rate = count as f64 / seconds;
    println!("{workload} {detail} count={count} seconds={seconds:.3} per_second={rate:.1}");
}

fn contexts(nodes: &[TestNode]) -> Vec<Arc<DriverContext>> {
    nodes.iter().map(|node| node.context.clone()).collect()
}

fn pairs_of(created: &[(GroupId, Ulid, Instant)]) -> Vec<(GroupId, Ulid)> {
    created
        .iter()
        .map(|(group_id, document_id, _)| (*group_id, *document_id))
        .collect()
}

/// Creates and projects TOTAL_CREATES documents with `writers` parallel writers.
async fn measure_creates(seed: u8, writers: usize) -> Result<(), BoxError> {
    let realm_id = RealmId([seed; 32]);
    let nodes = build_realm_nodes(&realm_id, REALM_NODES).await?;
    let targets = node_targets(&nodes);
    let per_writer = TOTAL_CREATES / writers;
    let started = Instant::now();
    let created = run_writers(
        &WriterSettings {
            realm_id,
            group_id: Ulid::generate(),
            label: "measure".to_string(),
            period: None,
            payload: mixed_payload,
        },
        writers,
        per_writer,
        &targets,
    )
    .await;
    let seconds = started.elapsed().as_secs_f64();
    shutdown_nodes(nodes).await;
    report(
        "metadata_create",
        &format!("writers={writers}"),
        created?.len(),
        seconds,
    );
    Ok(())
}

/// Time from the last create until the last SAMPLE_DOCS documents read back on every node.
async fn measure_spread() -> Result<(), BoxError> {
    let realm_id = RealmId([122u8; 32]);
    let nodes = build_realm_nodes(&realm_id, REALM_NODES).await?;
    let targets = node_targets(&nodes);
    let created = run_writers(
        &WriterSettings {
            realm_id,
            group_id: Ulid::generate(),
            label: "spread".to_string(),
            period: None,
            payload: mixed_payload,
        },
        SPREAD_WRITERS,
        SPREAD_DOCS,
        &targets,
    )
    .await;
    let mut created = match created {
        Ok(created) => created,
        Err(error) => {
            shutdown_nodes(nodes).await;
            return Err(error);
        }
    };
    created.sort_by_key(|(_, _, at)| *at);
    let newest = created.len().saturating_sub(SAMPLE_DOCS);
    let sample = pairs_of(&created[newest..]);
    let started = Instant::now();
    let result = wait_for_visibility(&contexts(&nodes), &sample).await;
    let seconds = started.elapsed().as_secs_f64();
    shutdown_nodes(nodes).await;
    result?;
    report(
        "metadata_spread",
        &format!("created={}", created.len()),
        sample.len(),
        seconds,
    );
    Ok(())
}

/// Time from the first create until every document is visible everywhere and no
/// materialization job is left, through the production task queues.
async fn measure_drain() -> Result<(), BoxError> {
    let realm_id = RealmId([124u8; 32]);
    let nodes = build_realm_nodes(&realm_id, REALM_NODES).await?;
    let result = converge_all(realm_id, &nodes).await;
    shutdown_nodes(nodes).await;
    let (docs, create_seconds, seconds) = result?;
    report(
        "metadata_converge",
        &format!("writers={DRAIN_WRITERS} create_seconds={create_seconds:.3}"),
        docs,
        seconds,
    );
    Ok(())
}

async fn converge_all(
    realm_id: RealmId,
    nodes: &[TestNode],
) -> Result<(usize, f64, f64), BoxError> {
    let targets = node_targets(nodes);
    let started = Instant::now();
    let stages = std::env::var("MEASURE_STAGES").is_ok();
    let watch = stages.then(|| tokio::spawn(print_stages(contexts(nodes), started)));
    let mut created = run_writers(
        &WriterSettings {
            realm_id,
            group_id: Ulid::generate(),
            label: "drain".to_string(),
            period: None,
            payload: mixed_payload,
        },
        DRAIN_WRITERS,
        DRAIN_DOCS,
        &targets,
    )
    .await?;
    let create_seconds = started.elapsed().as_secs_f64();
    created.sort_by_key(|(_, _, at)| *at);
    let pairs = pairs_of(&created);
    let all = contexts(nodes);
    wait_nodes_visible(&all, &pairs).await?;
    wait_empty_queues(&all).await?;
    let seconds = started.elapsed().as_secs_f64();
    if let Some(watch) = watch {
        watch.abort();
    }
    Ok((pairs.len(), create_seconds, seconds))
}

/// The work of one document in a realm of `count` nodes, which create the same documents
/// together. The nodes share one machine, so only the processor time and the entries per document
/// tell how the throughput of separate nodes grows with their number.
async fn measure_scale(count: usize) -> Result<(), BoxError> {
    let realm_id = RealmId([126u8; 32]);
    let nodes = build_realm_nodes(&realm_id, count).await?;
    let result = scale_all(realm_id, &nodes).await;
    shutdown_nodes(nodes).await;
    let (documents, detail, seconds) = result?;
    report("metadata_scale", &detail, documents, seconds);
    Ok(())
}

async fn scale_all(
    realm_id: RealmId,
    nodes: &[TestNode],
) -> Result<(usize, String, f64), BoxError> {
    let settings = WriterSettings {
        realm_id,
        group_id: Ulid::generate(),
        label: "scale".to_string(),
        period: None,
        payload: mixed_payload,
    };
    let per_writer = SCALE_DOCS / DRAIN_WRITERS;
    let (started, processor) = (Instant::now(), processor_seconds());
    let stages = std::env::var("MEASURE_STAGES").is_ok();
    let watch = stages.then(|| tokio::spawn(print_stages(contexts(nodes), started)));
    let created = run_writers(&settings, DRAIN_WRITERS, per_writer, &node_targets(nodes)).await?;
    // All work is done once no queue and no node's documents have changed for a while.
    let (mut seen, mut ended, mut quiet) = ((0, 0), (started.elapsed(), processor), 0);
    while quiet < SCALE_QUIET {
        sleep(SCALE_POLL).await;
        let mut waiting = 0;
        let mut entries = 0;
        for context in contexts(nodes) {
            let database = context.storage_handle.database().ok_or("no database")?;
            let count = move |space: &str| {
                let rows = database.keyspace(space, KeyspaceOptions::default());
                rows.map_or(0, |rows| rows.iter().count())
            };
            let counts = tokio::task::spawn_blocking(move || {
                let queues = [
                    SYNC_OUTBOX_KEYSPACE,
                    PENDING_PROJECTION_KEYSPACE,
                    APPLIED_SYNC_KEYSPACE,
                    MATERIALIZATION_JOB_KEYSPACE,
                    MATERIALIZATION_CAPTURE_KEYSPACE,
                ];
                let waiting: usize = queues.into_iter().map(&count).sum();
                (waiting, count(DOCUMENT_INDEX_KEYSPACE))
            });
            let (queued, documents) = counts.await?;
            waiting += queued;
            entries += documents;
        }
        if (waiting, entries) != seen {
            (seen, quiet) = ((waiting, entries), 0);
            ended = (started.elapsed(), processor_seconds());
        } else {
            quiet += 1;
        }
    }
    if let Some(watch) = watch {
        watch.abort();
    }
    let documents = created.len();
    if std::env::var("MEASURE_ROWS").is_ok() {
        print_rows(&nodes[0].context, documents).await?;
    }
    let (elapsed, ended) = ended;
    let work = (ended - processor) * 1000.0 / documents as f64;
    let detail = format!(
        "nodes={} waiting={} entries_per_document={:.2} processor_ms_per_document={work:.2}",
        nodes.len(),
        seen.0,
        seen.1 as f64 / documents as f64,
    );
    Ok((documents, detail, elapsed.as_secs_f64()))
}

/// Prints for each keyspace of a node how many rows and bytes one document adds.
async fn print_rows(context: &DriverContext, documents: usize) -> Result<(), BoxError> {
    let node = context.storage_handle.database().ok_or("no database")?;
    let graph = context.graph_handle.as_ref().ok_or("no graph store")?;
    for (name, database) in [("node", node), ("graph", graph.store_database())] {
        let counted = tokio::task::spawn_blocking(move || -> Result<Vec<_>, BoxError> {
            let mut counted = Vec::new();
            for space in database.keyspace_names()? {
                let rows = database.keyspace(&space, KeyspaceOptions::default())?;
                let (mut count, mut bytes) = (0usize, 0usize);
                for row in rows.iter() {
                    let (key, value) = row.into_inner()?;
                    (count, bytes) = (count + 1, bytes + key.len() + value.len());
                }
                counted.push((space, count, bytes));
            }
            Ok(counted)
        });
        for (space, count, bytes) in counted.await?? {
            let (rows, bytes) = (count as f64 / documents as f64, bytes / documents);
            if rows >= 0.01 {
                println!(
                    "rows database={name} keyspace={space} per_document={rows:.2} bytes={bytes}"
                );
            }
        }
    }
    Ok(())
}

/// The processor time this process has used so far; zero where the system does not tell it.
fn processor_seconds() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields = stat.rsplit(')').next().unwrap_or_default();
    let ticks: Vec<f64> = (fields.split_whitespace().skip(11).take(2))
        .filter_map(|field| field.parse().ok())
        .collect();
    // Linux counts these in hundredths of a second on all platforms the nodes run on.
    ticks.iter().sum::<f64>() / 100.0
}

/// Prints once a second how many rows wait in each queue on the way of a document, and how many
/// documents each node has logged and entered.
async fn print_stages(contexts: Vec<Arc<DriverContext>>, started: Instant) {
    const STAGES: [(&str, &str); 7] = [
        ("outbox", SYNC_OUTBOX_KEYSPACE),
        ("logged", EVENT_LOG_KEYSPACE),
        ("unprojected", PENDING_PROJECTION_KEYSPACE),
        ("followups", APPLIED_SYNC_KEYSPACE),
        ("entered", DOCUMENT_INDEX_KEYSPACE),
        ("jobs", MATERIALIZATION_JOB_KEYSPACE),
        ("captures", MATERIALIZATION_CAPTURE_KEYSPACE),
    ];
    loop {
        let at = started.elapsed().as_secs_f64();
        for (node, context) in contexts.iter().enumerate() {
            let Some(database) = context.storage_handle.database() else {
                return;
            };
            let counts = tokio::task::spawn_blocking(move || {
                STAGES.map(|(name, space)| {
                    let rows = database.keyspace(space, KeyspaceOptions::default());
                    let rows = rows.map_or(0, |rows| rows.iter().count());
                    format!("{name}={rows}")
                })
            });
            let counts = counts.await.unwrap_or_default().join(" ");
            println!("stages second={at:.1} node={node} {counts}");
        }
        sleep(Duration::from_secs(1)).await;
    }
}

/// Checks all nodes at once and the documents in their order. While one is on its way, only that
/// one is asked for, so that the check neither holds the run up nor loads the nodes.
async fn wait_nodes_visible(
    contexts: &[Arc<DriverContext>],
    pairs: &[(GroupId, Ulid)],
) -> Result<(), BoxError> {
    let mut checks = JoinSet::new();
    for (context, pairs) in contexts
        .iter()
        .map(|context| (context.clone(), pairs.to_vec()))
    {
        checks.spawn(async move {
            for batch in pairs.chunks(VISIBLE_BATCH) {
                let (mut missing, mut progress) = (batch.to_vec(), Instant::now());
                let mut waiting = false;
                while !missing.is_empty() {
                    let asked = if waiting { 1 } else { missing.len() };
                    let reads = missing[..asked].iter().map(|(group_id, document_id)| {
                        let read = GetDocumentOperation::new(*group_id, *document_id);
                        drive(read, context.as_ref())
                    });
                    let mut hidden = join_all(reads).await.into_iter().map(|read| read.is_err());
                    let before = missing.len();
                    missing.retain(|_| hidden.next().unwrap_or(true));
                    waiting = missing.len() == before;
                    if !waiting {
                        progress = Instant::now();
                    } else if progress.elapsed() > NO_PROGRESS_TIMEOUT {
                        return Err(format!("{} documents stay hidden", missing.len()));
                    }
                    if waiting {
                        sleep(VISIBLE_POLL).await;
                    }
                }
            }
            Ok(())
        });
    }
    while let Some(checked) = checks.join_next().await {
        checked??;
    }
    Ok(())
}

/// The propagation tail load: paced writers while a sampler creates one probe document
/// every PROBE_PERIOD and times until it reads back on every node.
async fn measure_tail() -> Result<(), BoxError> {
    let realm_id = RealmId([125u8; 32]);
    let nodes = build_realm_nodes(&realm_id, REALM_NODES).await?;
    let result = sample_tail(realm_id, &nodes).await;
    shutdown_nodes(nodes).await;
    result
}

async fn sample_tail(realm_id: RealmId, nodes: &[TestNode]) -> Result<(), BoxError> {
    let targets = node_targets(nodes);
    let all = contexts(nodes);
    let group_id = Ulid::generate();
    let (done_tx, done_rx) = tokio::sync::watch::channel(false);
    let sampler = tokio::spawn(run_sampler(
        realm_id,
        group_id,
        targets.clone(),
        all.clone(),
        done_rx,
    ));
    let started = Instant::now();
    let created = run_writers(
        &WriterSettings {
            realm_id,
            group_id,
            label: "tail".to_string(),
            period: Some(TAIL_PERIOD),
            payload: mixed_payload,
        },
        TAIL_WRITERS,
        TAIL_DOCS,
        &targets,
    )
    .await;
    let ingest_seconds = started.elapsed().as_secs_f64();
    let _ = done_tx.send(true);
    let pairs = pairs_of(&created?);
    let convergence = async {
        wait_for_visibility(&all, &pairs).await?;
        wait_empty_queues(&all).await?;
        Ok::<f64, String>(started.elapsed().as_secs_f64())
    };
    let (sampled, converged) = tokio::join!(sampler, convergence);
    let (mut latencies, failures) = sampled??;
    let converge_seconds = converged?;
    latencies.sort_unstable();
    println!(
        "metadata_tail probes={} failures={failures} p50_ms={} p90_ms={} p95_ms={} max_ms={}",
        latencies.len() + failures,
        percentile(&latencies, 50.0),
        percentile(&latencies, 90.0),
        percentile(&latencies, 95.0),
        latencies.last().copied().unwrap_or(0),
    );
    let detail = format!("writers={TAIL_WRITERS} ingest_seconds={ingest_seconds:.3}");
    report("metadata_sustained", &detail, pairs.len(), converge_seconds);
    Ok(())
}

fn percentile(sorted: &[u128], pct: f64) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = ((sorted.len() as f64) * pct / 100.0).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Creates one probe document per PROBE_PERIOD until ingest ends and returns the
/// milliseconds until each read back on every node, plus the probes that never did.
async fn run_sampler(
    realm_id: RealmId,
    group_id: GroupId,
    targets: Vec<(NodeId, Arc<DriverContext>)>,
    contexts: Vec<Arc<DriverContext>>,
    mut ingest_done: tokio::sync::watch::Receiver<bool>,
) -> Result<(Vec<u128>, usize), BoxError> {
    let mut ticker = tokio::time::interval(PROBE_PERIOD);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut index = 0usize;
    let mut waiters = Vec::new();
    let config = drive(GetConfigOperation::new(realm_id), targets[0].1.as_ref())
        .await
        .map_err(|error| format!("realm config load failed: {error:?}"))?;
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = ingest_done.changed() => break,
        }
        if *ingest_done.borrow() {
            break;
        }
        let slot = index % targets.len();
        let (node_id, context) = targets[slot].clone();
        let document_path = format!("probe/tail-{index}");
        let actor = Actor {
            node_id,
            user_id: UserId::local(Ulid::generate(), realm_id),
            realm_id,
        };
        let (mut ids, now_ms) = (IdMint::new(rand::random()), unix_timestamp_millis());
        let document_id =
            mint_local_document(&config, &actor, group_id, &document_path, &mut ids, now_ms)
                .map_err(|error| format!("mint failed index={index}: {error:?}"))?
                .as_ulid();
        let t0 = Instant::now();
        let result = drive(
            CreateDocumentOperation::new_generated_id(CreateDocumentConfig {
                actor,
                group_id,
                document_id,
                document_path,
                public: true,
                payload: scaffold_payload("probe", 0, index),
            }),
            context.as_ref(),
        )
        .await
        .map_err(|error| format!("probe create failed index={index}: {error:?}"))?;
        project_logged_events(
            context.as_ref(),
            vec![(result.record.document_id, result.record.last_event_id)],
        )
        .await
        .map_err(|error| format!("probe projection failed index={index}: {error:?}"))?;

        let probe_id = result.record.document_id;
        let contexts = contexts.clone();
        waiters.push(tokio::spawn(async move {
            wait_all_visible(&contexts, group_id, probe_id, t0).await
        }));
        index += 1;
    }

    let mut latencies = Vec::with_capacity(waiters.len());
    let mut failures = 0usize;
    for waiter in waiters {
        match waiter.await? {
            Some(elapsed) => latencies.push(elapsed.as_millis()),
            None => failures += 1,
        }
    }
    Ok((latencies, failures))
}

async fn wait_all_visible(
    contexts: &[Arc<DriverContext>],
    group_id: GroupId,
    document_id: Ulid,
    t0: Instant,
) -> Option<Duration> {
    let mut pending: Vec<Arc<DriverContext>> = contexts.to_vec();
    loop {
        let mut still_missing = Vec::with_capacity(pending.len());
        for context in pending {
            if drive(
                GetDocumentOperation::new(group_id, document_id),
                context.as_ref(),
            )
            .await
            .is_err()
            {
                still_missing.push(context);
            }
        }
        pending = still_missing;
        if pending.is_empty() {
            return Some(t0.elapsed());
        }
        if t0.elapsed() > PROBE_TIMEOUT {
            return None;
        }
        sleep(PROBE_POLL).await;
    }
}

/// Emits OUTBOX_SIZE notifications on one node with its timers stopped, then times
/// explicit drains until the outbox is empty. Recipients spread over all holders.
async fn measure_outbox() -> Result<(), BoxError> {
    let realm_id = RealmId([126u8; 32]);
    let nodes = build_realm_nodes(&realm_id, REALM_NODES).await?;
    let result = drain_outbox(realm_id, &nodes).await;
    shutdown_nodes(nodes).await;
    let seconds = result?;
    report("notification_drain", "nodes=3", OUTBOX_SIZE, seconds);
    Ok(())
}

async fn drain_outbox(realm_id: RealmId, nodes: &[TestNode]) -> Result<f64, BoxError> {
    let context = nodes[0].context.clone();
    context
        .task_handle
        .as_ref()
        .ok_or("the node needs a task handle")?
        .clear_inbound_handler()
        .await;
    for _ in 0..OUTBOX_SIZE / EMIT_BATCH {
        let records = (0..EMIT_BATCH).map(|_| notification(realm_id)).collect();
        drive(
            EmitNotificationsOperation::new(EmitNotificationsInput { records }),
            context.as_ref(),
        )
        .await
        .map_err(|error| format!("emit failed: {error:?}"))?;
    }
    let queued = outbox_rows(&context.storage_handle).await?;
    if queued != OUTBOX_SIZE {
        return Err(format!("outbox holds {queued} rows, expected {OUTBOX_SIZE}").into());
    }
    let started = Instant::now();
    let mut best = queued;
    let mut deadline = Instant::now() + NO_PROGRESS_TIMEOUT;
    loop {
        drain_notification_outbox(context.clone()).await;
        let left = outbox_rows(&context.storage_handle).await?;
        if left == 0 {
            return Ok(started.elapsed().as_secs_f64());
        }
        if left < best {
            best = left;
            deadline = Instant::now() + NO_PROGRESS_TIMEOUT;
        }
        if Instant::now() >= deadline {
            return Err(format!("outbox drain stalled with {left} rows").into());
        }
    }
}

fn notification(realm_id: RealmId) -> NotificationRecord {
    NotificationRecord::new(
        Ulid::generate(),
        UserId::local(Ulid::generate(), realm_id),
        NotificationClass::Direct,
        NotificationKind::AddedToGroup {
            group_id: Ulid::generate(),
            actor_user_id: UserId::local(Ulid::generate(), realm_id),
        },
        unix_timestamp_millis(),
    )
}

async fn outbox_rows(storage: &StorageHandle) -> Result<usize, BoxError> {
    let scan = StorageEffect::Iter {
        key_space: NOTIFICATION_OUTBOX_KEYSPACE,
        prefix: None,
        start: None,
        limit: OUTBOX_SIZE + 1,
        txn_id: None,
    };
    match storage.send_effect(Effect::Storage(scan)).await {
        Event::Storage(StorageEvent::IterResult { values, .. }) => Ok(values.len()),
        other => Err(format!("unexpected outbox scan event: {other:?}").into()),
    }
}

/// Writes STORAGE_ROWS small rows, then times reading them back in batches of READ_BATCH.
async fn measure_reads(context: &DriverContext) -> Result<(), BoxError> {
    let keys: Vec<Vec<u8>> = (0..STORAGE_ROWS)
        .map(|index| format!("measure/{index:08}").into_bytes())
        .collect();
    for chunk in keys.chunks(WRITE_BATCH) {
        let writes = chunk
            .iter()
            .map(|key| (API_STATE_KEYSPACE, key.clone().into(), vec![7u8; 64].into()))
            .collect();
        let effect = StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        };
        match context
            .storage_handle
            .send_effect(Effect::Storage(effect))
            .await
        {
            Event::Storage(StorageEvent::BatchWriteResult { .. }) => {}
            other => return Err(format!("unexpected batch write event: {other:?}").into()),
        }
    }
    let started = Instant::now();
    for chunk in keys.chunks(READ_BATCH) {
        let reads = chunk
            .iter()
            .map(|key| (API_STATE_KEYSPACE, key.clone().into()))
            .collect();
        let effect = StorageEffect::BatchRead {
            reads,
            txn_id: None,
        };
        match context
            .storage_handle
            .send_effect(Effect::Storage(effect))
            .await
        {
            Event::Storage(StorageEvent::BatchReadResult { values })
                if values.iter().all(|(_, value)| value.is_some()) => {}
            other => return Err(format!("unexpected batch read event: {other:?}").into()),
        }
    }
    let seconds = started.elapsed().as_secs_f64();
    report(
        "storage_batch_read",
        &format!("batch={READ_BATCH}"),
        STORAGE_ROWS,
        seconds,
    );
    Ok(())
}

/// Times OBJECT_COUNT puts and then OBJECT_COUNT full reads of small objects.
async fn measure_objects(single: &Node) -> Result<(), BoxError> {
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let node_id = single.net.node_id();
    let group_id = Ulid::generate();
    let info = BucketInfo {
        group_id,
        created_at: std::time::SystemTime::now(),
        created_by: user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    drive(
        CreateBucketOperation::new(BUCKET.to_string(), info),
        &single.context,
    )
    .await
    .map_err(|error| format!("bucket create failed: {error:?}"))?;
    let data = vec![42u8; OBJECT_BYTES];
    let started = Instant::now();
    for index in 0..OBJECT_COUNT {
        let body: BackendStream<Result<bytes::Bytes, StreamError>> = BackendStream::new(
            tokio_util::io::ReaderStream::new(std::io::Cursor::new(data.clone())),
        );
        let put = PutObjectConfig {
            user_id,
            group_id,
            realm_id,
            node_id,
            request: PutObjectInput {
                bucket: BUCKET.to_string(),
                key: format!("objects/{index:06}"),
                content_length: Some(OBJECT_BYTES as u64),
                body: Some(body),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: None,
            routing: RoutingSnapshot::single(group_id),
        };
        drive(PutObjectOperation::new(put), &single.context)
            .await
            .map_err(|error| format!("put failed: {error:?}"))?;
    }
    report(
        "s3_put",
        &format!("bytes={OBJECT_BYTES}"),
        OBJECT_COUNT,
        started.elapsed().as_secs_f64(),
    );
    let started = Instant::now();
    for index in 0..OBJECT_COUNT {
        let get = GetObjectInput {
            bucket: BUCKET.to_string(),
            key: format!("objects/{index:06}"),
            version_id: None,
            range: None,
            group_id,
            user_identity: user_id,
            realm_id,
            node_id,
        };
        let result = drive(GetObjectOperation::new(get), &single.context)
            .await
            .map_err(|error| format!("get failed: {error:?}"))?;
        let mut read = 0usize;
        let mut blob = result.blob.0;
        while let Some(chunk) = blob.next().await {
            read += chunk
                .map_err(|error| format!("read failed: {error:?}"))?
                .len();
        }
        if read != OBJECT_BYTES {
            return Err(format!("object {index} read {read} bytes").into());
        }
    }
    report(
        "s3_get",
        &format!("bytes={OBJECT_BYTES}"),
        OBJECT_COUNT,
        started.elapsed().as_secs_f64(),
    );
    Ok(())
}

/// One node outside any realm with production storage and a file system blob backend.
async fn spawn_single() -> Result<Node, BoxError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().ok_or("invalid storage path")?;
    let storage = open_store(path, FjallPersistPolicy::default())?;
    let blob_root = dir.path().join("blobstore");
    std::fs::create_dir_all(&blob_root)?;
    let net = NetHandle::new(aruna_runner::testing::local_net(), storage.clone()).await?;
    let backend = BackendConfig {
        backend_type: Backend::FileSystem,
        root: blob_root.to_string_lossy().to_string(),
        service_config: HashMap::new(),
        bucket_prefix: Some("aruna_".to_string()),
        max_bucket_size: Some(100_000),
        multipart_bucket: Some("uploaded-parts".to_string()),
        timeouts: Default::default(),
    };
    let blob_handle = BlobHandler::new(backend, storage.clone(), net.clone()).await?;
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: Some(net.clone()),
        blob_handle: Some(blob_handle),
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    Ok(Node {
        _dir: dir,
        net,
        context,
    })
}

fn runner_read(index: usize) -> Effect {
    Effect::Storage(StorageEffect::Read {
        key_space: API_STATE_KEYSPACE,
        key: format!("runner/{index:04}").into_bytes().into(),
        txn_id: None,
    })
}

/// A read that found no row, or an answer of another kind.
fn read_failed() -> IoError {
    IoError::Unexpected {
        expected: "a stored row",
        got: "another answer",
    }
}

/// Times the runner on a storage-only node: a one-read operation, RUNNER_READS reads one after
/// another, and the same reads as one effect group.
async fn measure_runner() -> Result<(), BoxError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().ok_or("invalid storage path")?;
    let storage = open_store(path, FjallPersistPolicy::default())?;
    let writes = (0..RUNNER_READS)
        .map(|index| {
            let key = format!("runner/{index:04}").into_bytes();
            (API_STATE_KEYSPACE, key.into(), vec![7u8; 64].into())
        })
        .collect();
    let effect = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    match storage.send_effect(Effect::Storage(effect)).await {
        Event::Storage(StorageEvent::BatchWriteResult { .. }) => {}
        other => return Err(format!("unexpected batch write event: {other:?}").into()),
    }
    let context = DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    for (detail, reads, grouped) in [
        ("short", 1, false),
        ("sequence", RUNNER_READS, false),
        ("group", RUNNER_READS, true),
    ] {
        let started = Instant::now();
        for _ in 0..RUNNER_RUNS {
            let operation = ReadRows {
                reads,
                grouped,
                answered: 0,
            };
            drive(operation, &context)
                .await
                .map_err(|error| format!("runner {detail} failed: {error}"))?;
        }
        let seconds = started.elapsed().as_secs_f64();
        report(
            "runner",
            &format!("{detail} reads={reads}"),
            RUNNER_RUNS,
            seconds,
        );
    }
    Ok(())
}
