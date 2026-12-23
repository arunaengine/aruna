//! Runs one node of a measured realm in its own process, led line by line over stdin and stdout.
//! `scripts/dev/measure_realm.py` starts the nodes on one or more machines and leads them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Lints overflow the default query depth on the nested async writer tasks, as in the regime roots.
#![recursion_limit = "512"]

#[path = "../tests/operations/convergence/mod.rs"]
mod convergence;
#[path = "../tests/operations/topology/mod.rs"]
mod topology;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aruna_clock::testing::poll_until;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE};
use aruna_core::metadata::api::{CreateDocumentPayload, UpdateDocumentMutation};
use aruna_core::metadata::graph_scope::GraphScope;
use aruna_core::metadata::{MetadataEffect, MetadataEvent};
use aruna_core::placement::resolve_shard_holders;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::{MetaResourceId, StructuredId};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::api::list::ListVisibleOperation;
use aruna_ops_data::metadata::api::list_types::{ListVisibleRequest, MetadataListOrder};
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentOperation, mint_local_document,
};
use aruna_ops_data::metadata::create_entry::CreateEntryOperation;
use aruna_ops_data::metadata::get_document::GetDocumentOperation;
use aruna_ops_data::metadata::text_search::LocalSearchOperation;
use aruna_ops_data::metadata::update_document::{UpdateDocumentConfig, UpdateDocumentOperation};
use aruna_ops_data::metadata::update_entry::UpdateEntryOperation;
use aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation;
use aruna_ops_identity::realm::announce_presence::{
    AnnouncePresenceConfig, AnnouncePresenceOperation,
};
use aruna_ops_identity::realm::get_nodes::GetNodesOperation;
use aruna_ops_identity::shard::restore::RestoreTopicsOperation;
use aruna_rdf_graph::GraphHandle;
use aruna_runner::driver::{DriverContext, drive};
use commonstorage::{Database, DatabaseKind};
use futures_util::future::join_all;
use iroh::EndpointAddr;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use topology::{
    BoxError, TestNode, init_logging, load_database, load_policy, make_runtime, mixed_payload,
    spawn_node_with, store_realm_config,
};
use ulid::Ulid;

/// Marks an answer among the log lines on stdout.
const ANSWER: &str = "= ";
const JOIN_TIMEOUT: Duration = Duration::from_secs(60);
const FLUSH_TIMEOUT: Duration = Duration::from_secs(10);
const PACE: Duration = Duration::from_millis(5);
/// Groups of the realm, and documents of one group before the next one takes its turn.
const GROUPS: usize = 1000;
const GROUP_DOCS: usize = 500;
const LIST_DOCS: usize = 50;
const READERS: usize = 8;
/// Reads for each write of the mixed load: one of 20 is a list and one a search.
const READ_SHARE: f64 = 0.25;
const WATCH_PERIOD: Duration = Duration::from_millis(10);
const WATCH_READS: usize = 16;
const FIND_PERIOD: Duration = Duration::from_millis(50);
const FIND_DOCS: usize = 64;
/// Documents of one search when all are checked; each search walks the hits of all documents.
const CHECK_DOCS: usize = 1024;
/// A word every document of the load has in its name.
const COMMON_WORD: &str = "bench";
/// Parts of the names of keyspaces whose rows wait for a later step.
const QUEUE_PARTS: [&str; 6] = [
    "outbox",
    "queue",
    "pending",
    "applied_sync",
    "materialization_jobs",
    "captures",
];

type Answer = Result<Value, BoxError>;
type Counts = BTreeMap<String, u64>;

fn main() -> Result<(), BoxError> {
    init_logging();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let [folder, realm] = arguments.as_slice() else {
        return Err("usage: realm <new folder> <realm id in hex>".into());
    };
    let folder = PathBuf::from(folder);
    // Fails for a folder that exists, so the end of the run deletes nothing else.
    std::fs::create_dir(&folder)?;
    let runtime = make_runtime()?;
    let result = runtime.block_on(serve(realm, &folder));
    remove_folder(&folder);
    result
}

/// One node of the realm and what the leader asked it to do.
struct Member {
    node: TestNode,
    realm_id: RealmId,
    config: Arc<RealmConfigDocument>,
    /// The groups this node creates documents in.
    groups: Vec<GroupId>,
    samples: Vec<Sample>,
    load: Option<Arc<Load>>,
    watch: Arc<Mutex<Watch>>,
    tasks: JoinSet<()>,
}

/// Starts the node, then answers one order after the other until stdin ends.
async fn serve(realm: &str, folder: &Path) -> Result<(), BoxError> {
    let bytes = hex::decode(realm)?;
    let realm_id = RealmId(bytes.try_into().map_err(|_| "a realm id has 32 bytes")?);
    let mut orders = read_orders(folder.to_path_buf());
    let node = spawn_node_with(realm_id, None, folder.to_path_buf(), true).await?;
    print_answer(&json!({
        "node": node.node_id(),
        "address": node.net.endpoint_addr(),
        "database": load_database().to_string(),
        "durability": load_policy().label(),
        "threads": std::thread::available_parallelism()?.get(),
        "process": std::process::id(),
    }));
    let mut member = Member {
        node,
        realm_id,
        config: Arc::new(RealmConfigDocument::new(realm_id, Vec::new(), 1)),
        groups: Vec::new(),
        samples: Vec::new(),
        load: None,
        watch: Arc::default(),
        tasks: JoinSet::new(),
    };
    while let Some(line) = orders.recv().await {
        let answer = match serde_json::from_str(&line) {
            Ok(order) => member.follow(&order).await,
            Err(error) => Err(error.into()),
        };
        print_answer(&answer.unwrap_or_else(|error| json!({ "error": error.to_string() })));
    }
    Ok(())
}

/// Hands on the lines of stdin. Its end, also by a leader that died, ends the process at once.
fn read_orders(folder: PathBuf) -> mpsc::UnboundedReceiver<String> {
    let (sender, orders) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                break;
            }
        }
        remove_folder(&folder);
        std::process::exit(0);
    });
    orders
}

/// The running node still writes, so a first try may find a new file in the way.
fn remove_folder(folder: &Path) {
    for _ in 0..5 {
        if std::fs::remove_dir_all(folder).is_ok() || !folder.exists() {
            return;
        }
    }
}

fn print_answer(answer: &Value) {
    println!("{ANSWER}{answer}");
}

impl Member {
    async fn follow(&mut self, order: &Value) -> Answer {
        match order["do"].as_str().unwrap_or_default() {
            "clock" => Ok(json!({ "now": now_ns() })),
            "join" => self.join(field(order, "peers")?).await,
            "draft" => self.draft(field(order, "nodes")?, field(order, "copies")?),
            "install" => self.install(order).await,
            "settle" => self.settle().await,
            "plan" => self.plan(field(order, "times")?),
            "watch" => self.watch(field(order, "samples")?),
            "load" => self.start_load(order),
            "rate" => {
                *locked(&self.load()?.rate) = field(order, "rate")?;
                Ok(json!({}))
            }
            "halt" => self.halt(field(order, "at")?).await,
            "stats" => {
                self.stats(order["full"] == true, order["host"] == true)
                    .await
            }
            "seen" => Ok(self.seen()),
            "created" => self.created(),
            "held" => self.held().await,
            "copies" => self.copies().await,
            "shard" => self.shard_documents(field(order, "shard")?).await,
            "rows" => self.rows().await,
            "flush" => self.flush_search().await,
            other => Err(format!("unknown order {other}").into()),
        }
    }

    fn load(&self) -> Result<&Arc<Load>, BoxError> {
        self.load.as_ref().ok_or_else(|| "no load runs".into())
    }

    fn actor(&self) -> Actor {
        Actor {
            node_id: self.node.node_id(),
            user_id: UserId::nil(self.realm_id),
            realm_id: self.realm_id,
        }
    }

    /// Gets to know all nodes and waits until this node sees each of them in the realm.
    async fn join(&self, peers: Vec<EndpointAddr>) -> Answer {
        let own = self.node.node_id();
        let expected: HashSet<NodeId> = peers.iter().map(|peer| peer.id).collect();
        for peer in peers.into_iter().filter(|peer| peer.id != own) {
            self.node.net.add_peer_addr(peer).await;
        }
        let context = self.node.context.as_ref();
        let announce = AnnouncePresenceOperation::new(AnnouncePresenceConfig {
            realm_id: self.realm_id,
            node_id: own,
            schedule_refresh: true,
        });
        (drive(announce, context).await).map_err(|error| format!("announce: {error:?}"))?;
        let joined = poll_until(JOIN_TIMEOUT, async || {
            let nodes = drive(GetNodesOperation::new(self.realm_id), context).await;
            nodes.is_ok_and(|nodes| nodes == expected).then_some(())
        });
        joined.await.ok_or("the nodes did not find each other")?;
        Ok(json!({}))
    }

    /// The realm config of `nodes`, the holders of each shard under it and the groups.
    fn draft(&self, nodes: Vec<NodeId>, copies: u32) -> Answer {
        let mut config = RealmConfigDocument::new(self.realm_id, Vec::new(), copies);
        config.seed_default_placement();
        for (band, node) in nodes.iter().enumerate() {
            config.ensure_node(*node, RealmNodeKind::Management);
            config.seed_job_control(*node, band as u32);
        }
        let holders: Vec<Vec<NodeId>> = (0..shard_count(&config)?)
            .map(|shard| shard_holders(&config, shard))
            .collect::<Result<_, _>>()?;
        let bytes = config.to_bytes(&self.actor())?;
        let groups: Vec<Ulid> = (0..GROUPS).map(|_| Ulid::generate()).collect();
        Ok(json!({ "config": hex::encode(bytes), "holders": holders, "groups": groups }))
    }

    /// Stores the realm config and every group as each node has them, and takes the groups `own`.
    async fn install(&mut self, order: &Value) -> Answer {
        let bytes = hex::decode(field::<String>(order, "config")?)?;
        let config = RealmConfigDocument::from_bytes(&bytes)?;
        let (net, context) = (&self.node.net, &self.node.context);
        store_realm_config(net, context, self.realm_id, &config).await?;
        self.config = Arc::new(config);
        let (realm_id, actor) = (self.realm_id, self.actor());
        let realm = RealmAuthorizationDocument::default_realm_doc(realm_id).to_bytes(&actor)?;
        let mut rows = vec![(AUTH_KEYSPACE, realm_id.as_bytes().to_vec(), realm)];
        for group_id in field::<Vec<GroupId>>(order, "groups")? {
            let owner = actor.user_id;
            let auth = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
            let group = Group {
                display_name: format!("Group {group_id}"),
                group_id,
                realm_id,
                roles: auth.roles.keys().copied().collect(),
                owner,
            };
            let key = group_id.to_bytes().to_vec();
            rows.push((GROUP_KEYSPACE, key.clone(), group.to_bytes(&actor)?));
            rows.push((AUTH_KEYSPACE, key, auth.to_bytes(&actor)?));
        }
        for (key_space, key, value) in rows {
            let written = topology::write(&self.node, key_space, key, value).await;
            written.map_err(|error| error.to_string())?;
        }
        self.groups = field(order, "own")?;
        Ok(json!({}))
    }

    /// Runs the steps that follow a new realm config once, as the start of a node does.
    async fn settle(&self) -> Answer {
        let (own, context) = (self.node.node_id(), self.node.context.as_ref());
        let restored = drive(RestoreTopicsOperation::new(own, self.realm_id), context).await;
        let reconcile = ReconcilePlacementsOperation::new(self.realm_id, own, true);
        let placed = drive(reconcile, context).await;
        let clean = restored.is_ok() && placed.is_ok_and(|outcome| !outcome.retry_scheduled);
        Ok(json!({ "pending": !clean }))
    }

    /// Mints the documents this node creates at `times`, so that their holders can await them.
    fn plan(&mut self, times: Vec<u64>) -> Answer {
        let mut ids = IdMint::new(rand::random());
        for (index, at) in times.into_iter().enumerate() {
            // From the last group on, which the other documents reach last.
            let place = self.groups.len() - 1 - index / GROUP_DOCS % self.groups.len();
            let group_id = self.groups[place];
            let path = format!("datasets/sample-{}-{index}", self.node.node_id());
            let (actor, now_ms) = (self.actor(), at / 1_000_000);
            let id = mint_local_document(&self.config, &actor, group_id, &path, &mut ids, now_ms)?;
            self.samples.push(Sample {
                id: id.as_ulid(),
                group_id,
                path,
                at,
            });
        }
        let planned = (self.samples.iter()).map(|sample| (sample.id, sample.group_id, sample.at));
        Ok(json!({ "samples": planned.collect::<Vec<_>>() }))
    }

    /// Notes from their time on when this node can read and find those `samples` it holds.
    fn watch(&mut self, samples: Vec<(Ulid, GroupId, u64)>) -> Answer {
        let mut held = Vec::new();
        for sample in samples {
            let holders = shard_holders(&self.config, shard_of(sample.0)?)?;
            if holders.contains(&self.node.node_id()) {
                held.push(sample);
            }
        }
        held.sort_unstable_by_key(|(_, _, at)| *at);
        let count = held.len();
        locked(&self.watch).planned = held.into();
        let watching = watch_samples(self.node.context.clone(), self.watch.clone());
        self.tasks.spawn(watching);
        Ok(json!({ "held": count }))
    }

    /// Starts the load at the time `at`: writes at `rate` per second and the planned samples.
    fn start_load(&mut self, order: &Value) -> Answer {
        let (at, writers): (u64, usize) = (field(order, "at")?, field(order, "writers")?);
        let load = Arc::new(Load {
            context: self.node.context.clone(),
            config: self.config.clone(),
            actor: self.actor(),
            groups: self.groups.clone(),
            mixed: field(order, "mixed")?,
            rate: Mutex::new(field(order, "rate")?),
            until: Mutex::new(u64::MAX),
            writes: Semaphore::new(0),
            reads: Semaphore::new(0),
            written: Mutex::default(),
            tallies: Mutex::default(),
        });
        self.tasks.spawn(load.clone().pace(at));
        for writer in 0..writers {
            self.tasks.spawn(load.clone().write_all(writer));
        }
        for _ in 0..READERS {
            self.tasks.spawn(load.clone().read_all());
        }
        let samples = std::mem::take(&mut self.samples);
        self.tasks.spawn(load.clone().create_samples(samples));
        self.load = Some(load);
        Ok(json!({}))
    }

    /// Ends the load at the time `at`: later samples are neither created nor awaited, and each
    /// started write still finishes. Answers how many due writes had not started.
    async fn halt(&mut self, at: u64) -> Answer {
        let load = self.load()?.clone();
        *locked(&load.until) = at;
        locked(&self.watch)
            .planned
            .retain(|(_, _, planned)| *planned < at);
        sleep(Duration::from_nanos(at.saturating_sub(now_ns()))).await;
        let left = load.writes.available_permits();
        load.writes.close();
        load.reads.close();
        while Arc::strong_count(&load) > 2 {
            sleep(PACE).await;
        }
        Ok(json!({ "left": left }))
    }

    /// The rows that wait in each queue and what the load did since the last call. `full` adds
    /// the processor time of each thread, `host` the counters of the machine.
    async fn stats(&self, full: bool, host: bool) -> Answer {
        let databases = self.databases();
        let queues = tokio::task::spawn_blocking(move || queue_rows(&databases)).await??;
        let mut answer = json!({
            "now": now_ns(),
            "queues": queues,
            "processor": processor_seconds("/proc/self/stat"),
            "memory": status_kilobytes("VmRSS:"),
            "unseen": locked(&self.watch).unseen(now_ns()),
            "unread": locked(&self.watch).unread(now_ns()),
        });
        if let Some(load) = &self.load {
            answer["unstarted"] = json!(load.writes.available_permits());
            answer["work"] = json!(std::mem::take(&mut *locked(&load.tallies)));
        }
        if full {
            answer["threads"] = json!(thread_seconds());
            answer["files"] = json!(read_text("/proc/self/io"));
        }
        if host {
            answer["host"] = json!({
                "stat": read_text("/proc/stat").lines().next(),
                "net": read_text("/proc/net/dev"),
                "disk": read_text("/proc/diskstats"),
            });
        }
        Ok(answer)
    }

    /// When this node started its samples and when it could read and find those it holds.
    fn seen(&self) -> Value {
        let started = self.load.as_ref().map(|load| {
            let written = locked(&load.written);
            written.samples.clone()
        });
        json!({ "started": started, "seen": locked(&self.watch).seen })
    }

    /// The number and the sum of the documents this node created, by shard.
    fn created(&self) -> Answer {
        let written = locked(&self.load()?.written);
        let mut shards = vec![ShardSum::default(); shard_count(&self.config)? as usize];
        for (id, event_id) in &written.newest {
            shards[shard_of(*id)? as usize].add_document(*id, *event_id);
        }
        Ok(json!({ "shards": shards.iter().map(ShardSum::answer).collect::<Vec<_>>() }))
    }

    /// The documents with a registry entry on this node.
    async fn entries(&self) -> Result<Vec<(GroupId, Ulid)>, BoxError> {
        let database = (self.node.context.storage_handle.database()).ok_or("no database")?;
        tokio::task::spawn_blocking(move || {
            // Its rows have the group and the document as their key.
            let space = database.existing_keyspace("metadata_index")?;
            let rows = space.ok_or("no keyspace of the registry")?;
            let entry = |row: commonstorage::Row| -> Result<_, BoxError> {
                let key: [u8; 32] = row.key()?.as_ref().try_into()?;
                let (group_id, id) = key.split_at(16);
                let ulid = |half: &[u8]| Ok::<_, BoxError>(Ulid::from_bytes(half.try_into()?));
                Ok((ulid(group_id)?, ulid(id)?))
            };
            rows.iter().map(entry).collect()
        })
        .await?
    }

    async fn held(&self) -> Answer {
        let mut shards = vec![0u64; shard_count(&self.config)? as usize];
        for (_, id) in self.entries().await? {
            shards[shard_of(id)? as usize] += 1;
        }
        Ok(json!({ "shards": shards }))
    }

    /// Reads and searches every document of this node: number and sums of the full copies by
    /// shard, entries without content, and how many documents the search found.
    async fn copies(&self) -> Answer {
        let mut shards = vec![ShardSum::default(); shard_count(&self.config)? as usize];
        let mut found = 0;
        for (id, copy) in self.read_copies(self.entries().await?).await? {
            let sum = &mut shards[shard_of(id)? as usize];
            match copy {
                Some(copy) => {
                    sum.add_document(id, copy.event_id);
                    sum.content = sum.content.wrapping_add(copy.content);
                    found += usize::from(copy.found);
                }
                None => sum.bare += 1,
            }
        }
        let shards: Vec<Value> = shards.iter().map(ShardSum::answer).collect();
        Ok(json!({ "shards": shards, "found": found }))
    }

    /// Each document of one shard with the hash of its content, to name what differs.
    async fn shard_documents(&self, shard: u32) -> Answer {
        let mut entries = self.entries().await?;
        entries.retain(|(_, id)| shard_of(*id).is_ok_and(|own| own == shard));
        let copies = self.read_copies(entries).await?;
        let named = copies.into_iter().map(|(id, copy)| {
            let content = copy.map(|copy| format!("{} {:032x}", copy.event_id, copy.content));
            (id.to_string(), content)
        });
        Ok(json!({ "documents": named.collect::<BTreeMap<_, _>>() }))
    }

    async fn read_copies(
        &self,
        entries: Vec<(GroupId, Ulid)>,
    ) -> Result<Vec<(Ulid, Option<Copy>)>, BoxError> {
        let threads = std::thread::available_parallelism()?.get();
        let mut reads = JoinSet::new();
        for part in entries.chunks(entries.len().div_ceil(threads * 2).max(1)) {
            let (part, context) = (part.to_vec(), self.node.context.clone());
            reads.spawn(async move {
                let mut copies = Vec::with_capacity(part.len());
                for batch in part.chunks(CHECK_DOCS) {
                    copies.extend(read_batch(&context, batch).await?);
                }
                Ok::<_, String>(copies)
            });
        }
        let mut copies = Vec::with_capacity(entries.len());
        while let Some(read) = reads.join_next().await {
            copies.extend(read??);
        }
        Ok(copies)
    }

    /// Rows and bytes of every keyspace of this node, and its number of registry entries.
    async fn rows(&self) -> Answer {
        let mut counts = JoinSet::new();
        for (name, database) in self.databases() {
            for space in database.keyspace_names()? {
                let database = database.clone();
                counts.spawn_blocking(move || -> Result<_, BoxError> {
                    let (mut rows, mut bytes) = (0u64, 0u64);
                    if let Some(keyspace) = database.existing_keyspace(&space)? {
                        for row in keyspace.iter() {
                            let (key, value) = row.into_inner()?;
                            (rows, bytes) = (rows + 1, bytes + (key.len() + value.len()) as u64);
                        }
                    }
                    Ok((format!("{name}:{space}"), (rows, bytes)))
                });
            }
        }
        let mut spaces = BTreeMap::new();
        while let Some(counted) = counts.join_next().await {
            let (space, count) = counted??;
            spaces.insert(space, count);
        }
        spaces.retain(|_, (rows, _)| *rows > 0);
        Ok(json!({ "spaces": spaces, "documents": self.entries().await?.len() }))
    }

    /// Asks the text search to take in all documents, and answers why it does not.
    async fn flush_search(&self) -> Answer {
        let graph = self.node.context.graph_handle.as_ref();
        let flush = graph.ok_or("no graph store")?.flush_search_updates();
        let outcome = match timeout(FLUSH_TIMEOUT, flush).await {
            Ok(Ok(())) => "flushed".to_string(),
            Ok(Err(error)) => error.to_string(),
            Err(_) => format!("no answer after {FLUSH_TIMEOUT:?}"),
        };
        Ok(json!({ "search": outcome }))
    }

    /// The databases of this node: one, or three in a revision that keeps the graphs and the
    /// sync log apart.
    fn databases(&self) -> Vec<(&'static str, Database)> {
        let context = &self.node.context;
        let mut databases = Vec::new();
        databases.extend((context.storage_handle.database()).map(|database| ("node", database)));
        databases.push(("sync", self.node.net.document_sync_database()));
        databases
            .extend((context.graph_handle.as_ref()).map(|graph| ("graph", graph.store_database())));
        let mut known = HashSet::new();
        databases.retain(|(_, database)| {
            database.kind() != DatabaseKind::Memory && known.insert(database.id())
        });
        databases
    }
}

/// Used where the graph handle has no method of this name because the graphs are in the node's
/// database. The method of an older handle comes first.
trait GraphDatabase {
    fn store_database(&self) -> Database;
}

impl GraphDatabase for GraphHandle {
    fn store_database(&self) -> Database {
        Database::memory()
    }
}

/// A document this node creates at a time its holders know.
struct Sample {
    id: Ulid,
    group_id: GroupId,
    path: String,
    at: u64,
}

/// The load of one node. Permits are due writes and reads: the pace adds them, workers take them.
struct Load {
    context: Arc<DriverContext>,
    config: Arc<RealmConfigDocument>,
    actor: Actor,
    groups: Vec<GroupId>,
    mixed: bool,
    rate: Mutex<f64>,
    until: Mutex<u64>,
    writes: Semaphore,
    reads: Semaphore,
    written: Mutex<Written>,
    tallies: Mutex<BTreeMap<&'static str, Tally>>,
}

#[derive(Default)]
struct Written {
    documents: Vec<(GroupId, Ulid)>,
    /// The last event of each document.
    newest: HashMap<Ulid, Ulid>,
    /// When the create of each sample started and ended.
    samples: Vec<(Ulid, u64, u64)>,
    /// The documents that got a group so far.
    grouped: usize,
}

/// How often one kind of work ran, how long it took in eighths of powers of two of a microsecond,
/// and its errors.
#[derive(Default, serde::Serialize)]
struct Tally {
    count: u64,
    times: BTreeMap<u32, u64>,
    errors: Counts,
}

impl Load {
    async fn pace(self: Arc<Self>, at: u64) {
        sleep(Duration::from_nanos(at.saturating_sub(now_ns()))).await;
        let mut ticker = interval(PACE);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let (mut last, mut writes, mut reads) = (Instant::now(), 0.0, 0.0);
        while !self.writes.is_closed() {
            ticker.tick().await;
            let due = *locked(&self.rate) * last.elapsed().as_secs_f64();
            last = Instant::now();
            writes += due;
            self.writes.add_permits(writes as usize);
            writes = writes.fract();
            if self.mixed {
                reads += due * READ_SHARE;
                self.reads.add_permits(reads as usize);
                reads = reads.fract();
            }
        }
    }

    async fn write_all(self: Arc<Self>, writer: usize) {
        let mut ids = IdMint::new(rand::random());
        let mut index = 0;
        while let Ok(permit) = self.writes.acquire().await {
            permit.forget();
            let updated = match self.mixed && index % 10 == 9 {
                true => self.picked(),
                false => None,
            };
            match updated {
                Some(document) => self.update(document).await,
                None => self.create_next(writer, index, &mut ids).await,
            }
            index += 1;
        }
    }

    async fn create_next(&self, writer: usize, index: usize, ids: &mut IdMint) {
        let group_id = self.next_group();
        let path = format!("datasets/bench-{}-{writer}-{index}", self.actor.node_id);
        let (actor, now_ms) = (&self.actor, now_ns() / 1_000_000);
        match mint_local_document(&self.config, actor, group_id, &path, ids, now_ms) {
            Ok(id) => {
                let payload = mixed_payload("realm", writer, index, id.as_ulid());
                self.create(group_id, id.as_ulid(), path, payload).await;
            }
            Err(error) => self.note("create", Instant::now(), Err::<(), _>(error)),
        }
    }

    /// Creates each sample at its time, whether or not the earlier ones have ended.
    async fn create_samples(self: Arc<Self>, samples: Vec<Sample>) {
        for (index, sample) in samples.into_iter().enumerate() {
            sleep(Duration::from_nanos(sample.at.saturating_sub(now_ns()))).await;
            if sample.at >= *locked(&self.until) {
                return;
            }
            let load = self.clone();
            tokio::spawn(async move {
                // Its id in the name makes the watch for it cheap: a search for a rare word.
                let payload = mixed_payload(&sample.id.to_string(), 0, index, sample.id);
                let started = now_ns();
                (load.create(sample.group_id, sample.id, sample.path, payload)).await;
                let mut written = locked(&load.written);
                written.samples.push((sample.id, started, now_ns()));
            });
        }
    }

    /// Runs the create of the API after its permission check.
    async fn create(
        &self,
        group_id: GroupId,
        document_id: Ulid,
        document_path: String,
        payload: CreateDocumentPayload,
    ) {
        let create = CreateDocumentOperation::new_generated_id(CreateDocumentConfig {
            actor: self.actor.clone(),
            group_id,
            document_id,
            document_path,
            public: true,
            payload,
        });
        let started = Instant::now();
        let entry = CreateEntryOperation::new(create, Some(self.actor.node_id));
        let created = drive(entry, self.context.as_ref()).await;
        if let Ok(created) = &created {
            let mut written = locked(&self.written);
            written.documents.push((group_id, document_id));
            (written.newest).insert(document_id, created.record.last_event_id);
        }
        self.note("create", started, created);
    }

    async fn update(&self, (group_id, document_id): (GroupId, Ulid)) {
        let CreateDocumentPayload::RoCrate { jsonld } = topology::rocrate_payload(document_id)
        else {
            return;
        };
        let changed = format!("Load test crate changed at {}", now_ns());
        let update = UpdateDocumentOperation::new(UpdateDocumentConfig {
            actor: self.actor.clone(),
            group_id,
            document_id,
            public: Some(true),
            mutation: UpdateDocumentMutation::ReplaceRoCrate {
                jsonld: jsonld.replace("Load test crate", &changed),
            },
            expected_revision: None,
        });
        let started = Instant::now();
        let entry = UpdateEntryOperation::new(update, Some(self.actor.node_id));
        let updated = drive(entry, self.context.as_ref()).await;
        if let Ok(record) = &updated {
            let mut written = locked(&self.written);
            let newest = written.newest.entry(document_id).or_default();
            *newest = record.last_event_id.max(*newest);
        }
        self.note("update", started, updated);
    }

    async fn read_all(self: Arc<Self>) {
        while let Ok(permit) = self.reads.acquire().await {
            permit.forget();
            let Some((group_id, document_id)) = self.picked() else {
                continue;
            };
            let started = Instant::now();
            match rand::random::<u8>() % 20 {
                0 => self.list_group(group_id).await,
                1 => {
                    let caller = (self.actor.realm_id, None);
                    let query = (COMMON_WORD.to_string(), LIST_DOCS);
                    let search = LocalSearchOperation::new(caller, (None, None), query, None);
                    let hits = drive(search, self.context.as_ref()).await;
                    self.note("search", started, hits);
                }
                _ => {
                    let read = GetDocumentOperation::new(group_id, document_id);
                    self.note("read", started, drive(read, self.context.as_ref()).await);
                }
            }
        }
    }

    /// Lists a page of a group, then searches the text of its documents.
    async fn list_group(&self, group_id: GroupId) {
        let request = ListVisibleRequest {
            group_id: Some(group_id),
            path_prefix: None,
            include_summary: false,
            limit: Some(LIST_DOCS),
            after: None,
            offset: None,
            order: MetadataListOrder::Created,
            auth: None,
            bearer_token: None,
        };
        let started = Instant::now();
        let caller = (self.actor.realm_id, Some(self.actor.node_id));
        let list = ListVisibleOperation::new(caller, request);
        let listed = drive(list, self.context.as_ref()).await;
        let records = listed.as_ref().map_or_else(
            |_| Vec::new(),
            |page| {
                page.documents
                    .iter()
                    .map(|listed| listed.record.clone())
                    .collect()
            },
        );
        self.note("list", started, listed);
        if !records.is_empty() {
            let started = Instant::now();
            let found = find_documents(&self.context, records, COMMON_WORD).await;
            self.note("search_listed", started, found);
        }
    }

    fn next_group(&self) -> GroupId {
        let mut written = locked(&self.written);
        written.grouped += 1;
        self.groups[written.grouped / GROUP_DOCS % self.groups.len()]
    }

    /// A random document of the older half, which has most likely reached the graph store.
    fn picked(&self) -> Option<(GroupId, Ulid)> {
        let written = locked(&self.written);
        let older = written.documents.len() / 2;
        (older > 0).then(|| written.documents[rand::random::<u64>() as usize % older])
    }

    fn note<T, E: std::fmt::Debug>(
        &self,
        kind: &'static str,
        started: Instant,
        result: Result<T, E>,
    ) {
        let micros = started.elapsed().as_micros().max(1) as f64;
        let mut tallies = locked(&self.tallies);
        let tally = tallies.entry(kind).or_default();
        match result {
            Ok(_) => {
                tally.count += 1;
                *tally.times.entry((micros.log2() * 8.0) as u32).or_default() += 1;
            }
            Err(error) => {
                let text = format!("{error:?}").chars().take(200).collect();
                *tally.errors.entry(text).or_default() += 1;
            }
        }
    }
}

/// The samples a node holds: those not due yet, those it cannot find yet and those it found.
#[derive(Default)]
struct Watch {
    planned: VecDeque<(Ulid, GroupId, u64)>,
    hidden: usize,
    readable: usize,
    /// Each sample with the times at which it could be read and found.
    seen: Vec<(Ulid, u64, u64)>,
}

impl Watch {
    /// The due samples this node cannot find yet.
    fn unseen(&self, now: u64) -> usize {
        self.unread(now) + self.readable
    }

    /// The due samples this node cannot read yet.
    fn unread(&self, now: u64) -> usize {
        let due = self.planned.iter().take_while(|(_, _, at)| *at <= now);
        self.hidden + due.count()
    }
}

/// Asks for a few due samples at a time in turn, so that the watch costs little on a slow node.
async fn watch_samples(context: Arc<DriverContext>, watch: Arc<Mutex<Watch>>) {
    let mut ticker = interval(WATCH_PERIOD);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut hidden: VecDeque<(Ulid, GroupId)> = VecDeque::new();
    let mut readable: Vec<(MetadataRegistryRecord, u64)> = Vec::new();
    let mut searched_at = Instant::now();
    loop {
        ticker.tick().await;
        {
            let (now, mut watch) = (now_ns(), locked(&watch));
            while let Some((id, group_id, _)) = watch.planned.pop_front_if(|(_, _, at)| *at <= now)
            {
                hidden.push_back((id, group_id));
            }
            (watch.hidden, watch.readable) = (hidden.len(), readable.len());
        }
        let asked: Vec<_> = (hidden.drain(..hidden.len().min(WATCH_READS))).collect();
        let reads = asked.iter().map(|(id, group_id)| {
            let read = GetDocumentOperation::new(*group_id, *id);
            drive(read, context.as_ref())
        });
        for (sample, read) in asked.iter().zip(join_all(reads).await) {
            match read {
                Ok(view) => readable.push((view.record, now_ns())),
                Err(_) => hidden.push_back(*sample),
            }
        }
        if readable.is_empty() || searched_at.elapsed() < FIND_PERIOD {
            continue;
        }
        searched_at = Instant::now();
        let searched = readable.iter().take(FIND_DOCS);
        let words: Vec<String> = (searched.clone())
            .map(|(record, _)| record.document_id.to_string())
            .collect();
        let records = searched.map(|(record, _)| record.clone()).collect();
        let Ok(found) = find_documents(&context, records, &words.join(" ")).await else {
            continue;
        };
        let (now, mut watch) = (now_ns(), locked(&watch));
        readable.retain(|(record, read_at)| {
            let visible = found.contains(&record.document_id);
            if visible {
                watch.seen.push((record.document_id, *read_at, now));
            }
            !visible
        });
    }
}

/// Which of the documents of `records` a search of this node for any of `words` finds.
async fn find_documents(
    context: &DriverContext,
    records: Vec<MetadataRegistryRecord>,
    words: &str,
) -> Result<HashSet<Ulid>, String> {
    let graph = context.graph_handle.as_ref().ok_or("no graph store")?;
    let search = MetadataEffect::SearchScope {
        limit: records.len() * 4,
        scope: GraphScope::Listed(records),
        query: words.to_string(),
        watermark: None,
    };
    match graph.run(search).await {
        MetadataEvent::SearchResult { hits } => (hits.iter())
            .map(|hit| Ulid::from_string(&hit.document_id).map_err(|error| error.to_string()))
            .collect(),
        other => Err(format!("unexpected search answer {other:?}")),
    }
}

/// A full copy of one document: its last event, the hash of record and content, and whether the
/// search finds it.
struct Copy {
    event_id: Ulid,
    content: u128,
    found: bool,
}

async fn read_batch(
    context: &DriverContext,
    batch: &[(GroupId, Ulid)],
) -> Result<Vec<(Ulid, Option<Copy>)>, String> {
    let mut views = Vec::with_capacity(batch.len());
    for few in batch.chunks(FIND_DOCS) {
        let reads = (few.iter())
            .map(|(group_id, id)| drive(GetDocumentOperation::new(*group_id, *id), context));
        let read = join_all(reads).await;
        views.extend((few.iter().zip(read)).map(|((_, id), view)| (*id, view.ok())));
    }
    let read: Vec<_> = (views.iter())
        .filter_map(|(_, view)| view.as_ref().map(|view| view.record.clone()))
        .collect();
    let found = match read.is_empty() {
        true => HashSet::new(),
        false => find_documents(context, read, COMMON_WORD).await?,
    };
    let copied = views.into_iter().map(|(id, view)| {
        let copy = view.map(|view| {
            let record = postcard::to_allocvec(&view.record).map_err(|error| error.to_string())?;
            Ok::<_, String>(Copy {
                event_id: view.record.last_event_id,
                content: short_hash(&[&record, view.jsonld.as_bytes()]),
                found: found.contains(&id),
            })
        });
        Ok((id, copy.transpose()?))
    });
    copied.collect()
}

/// Sums over the documents of a shard that do not depend on their order.
#[derive(Clone, Default)]
struct ShardSum {
    count: u64,
    events: u128,
    content: u128,
    bare: u64,
}

impl ShardSum {
    fn add_document(&mut self, id: Ulid, event_id: Ulid) {
        self.count += 1;
        let hash = short_hash(&[&id.to_bytes(), &event_id.to_bytes()]);
        self.events = self.events.wrapping_add(hash);
    }

    fn answer(&self) -> Value {
        let (events, content) = (self.events, self.content);
        json!([
            self.count,
            format!("{events:032x}"),
            format!("{content:032x}"),
            self.bare
        ])
    }
}

fn short_hash(parts: &[&[u8]]) -> u128 {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        hasher.update(&(part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    let mut short = [0; 16];
    short.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    u128::from_be_bytes(short)
}

fn shard_of(id: Ulid) -> Result<u32, BoxError> {
    let id = MetaResourceId::from_bytes(id.to_bytes())
        .map_err(|error| format!("document {id} has no shard: {error:?}"))?;
    Ok(u32::from(id.bucket().get()))
}

fn shard_count(config: &RealmConfigDocument) -> Result<u32, BoxError> {
    let default = config.default_strategy_id.as_ref();
    let strategy = default.and_then(|id| config.strategy(id));
    Ok(strategy
        .ok_or("the realm has no default strategy")?
        .shard_count)
}

fn shard_holders(config: &RealmConfigDocument, shard: u32) -> Result<Vec<NodeId>, BoxError> {
    let strategy_id = (config.default_strategy_id).ok_or("the realm has no default strategy")?;
    Ok(resolve_shard_holders(
        config,
        &PlacementRef { strategy_id, shard },
    ))
}

fn queue_rows(databases: &[(&'static str, Database)]) -> Result<Counts, BoxError> {
    let mut counts = Counts::new();
    for (_, database) in databases {
        for space in database.keyspace_names()? {
            if !QUEUE_PARTS.iter().any(|part| space.contains(part)) {
                continue;
            }
            let rows = database.existing_keyspace(&space)?;
            let rows = rows.map_or(0, |rows| rows.iter().count() as u64);
            if rows > 0 {
                counts.insert(space, rows);
            }
        }
    }
    Ok(counts)
}

fn field<T: DeserializeOwned>(order: &Value, name: &str) -> Result<T, BoxError> {
    serde_json::from_value(order[name].clone())
        .map_err(|error| format!("order field {name}: {error}").into())
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn now_ns() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |since| since.as_nanos() as u64)
}

/// The text of a file of the system; empty where the system has no such file.
fn read_text(path: &str) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

/// The processor time of a process or thread; zero where the system does not tell it.
fn processor_seconds(path: &str) -> f64 {
    let stat = read_text(path);
    let fields = stat.rsplit(')').next().unwrap_or_default();
    let fields = fields.split_whitespace().skip(11).take(2);
    let ticks: f64 = fields.filter_map(|field| field.parse::<f64>().ok()).sum();
    // Linux counts these in hundredths of a second on all platforms the nodes run on.
    ticks / 100.0
}

/// The processor time of each thread of this process by its name and number.
fn thread_seconds() -> BTreeMap<String, f64> {
    let threads = std::fs::read_dir("/proc/self/task").into_iter().flatten();
    let seconds = threads.flatten().map(|thread| {
        let folder = thread.path().display().to_string();
        let name = read_text(&format!("{folder}/comm"));
        let number = thread.file_name().to_string_lossy().into_owned();
        let seconds = processor_seconds(&format!("{folder}/stat"));
        (format!("{}:{number}", name.trim()), seconds)
    });
    seconds.collect()
}

fn status_kilobytes(name: &str) -> u64 {
    let status = read_text("/proc/self/status");
    let line = status.lines().find_map(|line| line.strip_prefix(name));
    let number = line.and_then(|line| line.split_whitespace().next());
    number.and_then(|number| number.parse().ok()).unwrap_or(0)
}
