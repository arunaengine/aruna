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
use tokio::time::{MissedTickBehavior, interval, sleep};
use topology::{
    BoxError, TestNode, init_logging, load_database, load_policy, make_runtime, mixed_payload,
    spawn_node_with, store_realm_config,
};
use ulid::Ulid;

/// Marks an answer among the log lines on stdout.
const ANSWER: &str = "= ";
const JOIN_TIMEOUT: Duration = Duration::from_secs(60);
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
            other => Err(format!("unknown order {other}").into()),
        }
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
