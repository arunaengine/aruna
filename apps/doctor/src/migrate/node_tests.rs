//! Tests with real nodes that announcements of migrated nodes reach all of them, and that a node
//! which joins later gets every document and proves every shard.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::migrate::check::{Check, CheckRequest};
use crate::migrate::compare::Comparison;
use aruna::inbound::{IncomingFixture, initialize_incoming_fixture};
use aruna::tasks::incoming::outbox::drive_sync_drain;
use aruna::tasks::incoming::restore::start_task_queues;
use aruna_clock::testing::poll_until;
use aruna_core::keyspaces::RAW_REVISION_KEYSPACE;
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::placement::transition::{TransitionRequest, plan_transition};
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::placement::record::NodePlacementEntry;
use aruna_ops_data::metadata::raw_events::RawRevisionState;
use aruna_ops_identity::placement::mutation::PlacementMutationOperation;
use aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation;
use aruna_ops_identity::realm::ensure_config::{EnsureConfigOperation, EnsureConfigParams};
use aruna_ops_identity::realm::mutate_placement::{MutatePlacementConfig, RealmPlacementMutation};
use aruna_ops_identity::shard::restore::RestoreTopicsOperation;
use aruna_ops_identity::shard::verify::VerifyHeldOperation;
use aruna_ops_identity::sync::reconcile::SyncTopicsOperation;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::drive_retry;
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::TaskHandle;
use aruna_scheduler::shutdown::Shutdown;
use aruna_storage::storage::worker::FjallStorage;
use aruna_test_harness::metadata::open_graphs;
use commonstorage::backup::RowWriter;
use commonstorage::{DatabaseKind, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Runtime;

/// A hang cap, never a speed bound.
const CAP: Duration = Duration::from_secs(300);

/// A node on its own runtime, so that a stop ends everything that holds its database.
struct Node {
    runtime: Runtime,
    context: Arc<DriverContext>,
    net: NetHandle,
    incoming: IncomingFixture,
    queues: Shutdown,
}

impl Node {
    fn start(root: &Path, kind: DatabaseKind, secret: &iroh::SecretKey, realm: RealmId) -> Self {
        let runtime = Runtime::new().unwrap();
        let (context, net, incoming, queues) = runtime.block_on(async {
            let (path, policy) = (root.to_str().unwrap(), FjallPersistPolicy::Buffer);
            let storage = FjallStorage::open_database(kind, path, policy, CACHE_BYTES, SLOW_CALL);
            let storage = storage.unwrap();
            let settings = NetConfig {
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                secret_key: Some(secret.clone()),
                realm_id: realm,
                discovery_method: DiscoveryMethod::None,
                relay_method: RelayMethod::None,
                ..NetConfig::default()
            };
            let net = NetHandle::new(settings, storage.clone()).await.unwrap();
            let tasks = TaskHandle::new();
            let graphs = open_graphs(&root.join("craqle"), &net, &storage);
            let context = Arc::new(DriverContext {
                net_handle: Some(net.clone()),
                graph_handle: Some(graphs),
                task_handle: Some(tasks.clone()),
                ..DriverContext::storage_only(storage)
            });
            let incoming = initialize_incoming_fixture(context.clone()).unwrap();
            let queues = Shutdown::new();
            start_task_queues(context.clone(), tasks, JobsRuntime::new(), &queues).await;
            (context, net, incoming, queues)
        });
        Self {
            runtime,
            context,
            net,
            incoming,
            queues,
        }
    }

    fn rows(&self) -> NodeRows {
        let mut rows = NodeRows::new();
        self.runtime.block_on(async {
            for space in KEYSPACE_CATALOG {
                for (key, value) in scan_prefix(&self.context.storage_handle, space, b"").await {
                    rows.insert((space.to_string(), key.to_vec()), value.to_vec());
                }
            }
        });
        rows
    }

    /// Waits until the outbox is empty and every other node confirmed all events of this one.
    fn wait_delivered(&self) {
        let mut seen = String::new();
        let delivered = self.runtime.block_on(poll_until(CAP, async || {
            let storage = &self.context.storage_handle;
            let open = scan_prefix(storage, SYNC_OUTBOX_KEYSPACE, b"").await.len();
            let lag = self.net.delivery_lag(1).await;
            seen = format!("{open} rows, {lag:?}");
            (open == 0 && lag.is_ok_and(|lag| lag.owed == 0)).then_some(())
        }));
        assert!(delivered.is_some(), "still open: {seen}");
    }

    /// Stops the node and waits until its database may be opened again.
    fn stop(self, root: &Path, kind: DatabaseKind) {
        let Self {
            runtime,
            context,
            net,
            incoming,
            queues,
        } = self;
        runtime.block_on(async {
            assert!(incoming.stop(CAP).await);
            context.task_handle.as_ref().unwrap().shutdown(CAP).await;
            assert!(queues.drain(CAP).await);
            net.shutdown().await;
            let graphs = context.graph_handle.as_ref().unwrap();
            graphs.flush_persistence().await.unwrap();
            graphs.close().await.unwrap();
            context.storage_handle.sync_all().await.unwrap();
        });
        drop((incoming, context, net));
        runtime.shutdown_timeout(CAP);
        let released = Runtime::new().unwrap().block_on(poll_until(CAP, async || {
            Database::open(kind, root, OpenOptions::new()).ok()
        }));
        assert!(released.is_some(), "the stopped node keeps its database");
    }
}

/// Makes the nodes known to each other and restores the topics they share, as a start does.
fn meet(nodes: &[Node], realm: RealmId) {
    for node in nodes {
        node.runtime.block_on(async {
            for peer in nodes {
                if peer.net.node_id() != node.net.node_id() {
                    node.net.add_peer_addr(peer.net.endpoint_addr()).await;
                }
            }
            node.net.reload_realm_peers().await.unwrap();
        });
    }
    for node in nodes.iter().chain(nodes) {
        let (id, context) = (node.net.node_id(), node.context.as_ref());
        node.runtime.block_on(async {
            let restore = RestoreTopicsOperation::new(id, realm);
            drive(restore, context).await.unwrap();
            // A placement that is not settled yet asks for another pass by itself.
            let _ = drive(ReconcilePlacementsOperation::new(realm, id, true), context).await;
        });
    }
}

fn write_rows(root: &Path, kind: DatabaseKind, rows: &NodeRows) {
    let database = Database::open(kind, root, OpenOptions::new()).unwrap();
    let spaces: BTreeSet<_> = rows.keys().map(|(space, _)| space).collect();
    for space in spaces {
        let keyspace = database.keyspace(space, KeyspaceOptions::default());
        let mut writer = RowWriter::new(&database, keyspace.unwrap());
        for (key, value) in rows_of(rows, space) {
            writer.insert(key, value).unwrap();
        }
        writer.finish().unwrap();
    }
}

/// The text that a node shows of each document with merged edits.
fn merged_texts(rows: &NodeRows) -> BTreeMap<Vec<u8>, String> {
    let states = rows_of(rows, RAW_REVISION_KEYSPACE).map(|(key, value)| {
        let state: RawRevisionState = decode(value).unwrap();
        (key.to_vec(), state.revision.filter(|_| state.merged))
    });
    let shown = states.filter_map(|(key, shown)| Some((key, shown?.jsonld)));
    shown.collect()
}

/// Repeats `check` until it answers nothing. Until then it tells what is still open.
fn wait_until(mut check: impl FnMut() -> Option<String>) {
    let mut open = None;
    // The check waits on the runtimes of the nodes, which a runtime allows only in this way.
    let waiting = Runtime::new().unwrap();
    let done = waiting.block_on(poll_until(CAP, async || {
        open = tokio::task::block_in_place(&mut check);
        open.is_none().then_some(())
    }));
    assert!(done.is_some(), "still open: {}", open.unwrap());
}

/// Waits until all `nodes` hold the same documents.
fn wait_agreed(nodes: &[Node]) {
    wait_until(|| {
        let found: Vec<_> = nodes.iter().map(|node| documents(&node.rows())).collect();
        let agree = found.windows(2).all(|pair| pair[0] == pair[1]);
        let counts = found.iter().map(|spaces| {
            let counts = spaces.iter().map(|(space, rows)| (*space, rows.len()));
            counts.collect::<Vec<_>>()
        });
        (!agree).then(|| format!("{:?}", counts.collect::<Vec<_>>()))
    });
}

fn stored_config(rows: &NodeRows, realm: RealmId) -> RealmConfigDocument {
    decode(&rows[&(REALM_CONFIG_KEYSPACE.to_string(), realm.as_bytes().to_vec())]).unwrap()
}

/// Enters `joining` as a server and starts the change that makes it a holder of every shard with
/// documents, as an administrator does on the management node `node`. Answers the strategy of the
/// shards and the number of the new map.
fn admit(node: &Node, joining: NodeId, realm: RealmId) -> (Ulid, u64) {
    let rows = node.rows();
    let (listed, _) = rows_of(&rows, SHARD_MANIFEST_KEYSPACE).next().unwrap();
    let strategy_id = listed_placement(listed).unwrap().strategy_id;
    let mut config = stored_config(&rows, realm);
    let actor = Actor {
        node_id: node.net.node_id(),
        user_id: UserId::nil(realm),
        realm_id: realm,
    };
    let context = node.context.as_ref();
    let factor = config.metadata_replication.default_replication_factor;
    node.runtime.block_on(async {
        let ensure = EnsureConfigParams {
            actor: actor.clone(),
            target_node_id: joining,
            target_node_kind: RealmNodeKind::Server,
            metadata_replication_factor: factor,
            realm_description: config.description.clone(),
            create_if_missing: false,
            reject_kind_mismatch: true,
        };
        let ensure = || EnsureConfigOperation::new(ensure.clone());
        drive_retry(ensure, context, b"admit").await.unwrap();
        let entry = NodePlacementEntry {
            node_id: joining,
            location: String::new(),
            weight: 1,
            full: false,
            draining: false,
            labels: BTreeMap::new(),
        };
        let mut strategy = config.strategy(&strategy_id).unwrap().clone();
        strategy.replica_count = None;
        let mutate = async |mutation| {
            let config = MutatePlacementConfig {
                actor: actor.clone(),
                mutation,
            };
            let mutation = PlacementMutationOperation::new(config, None, None);
            drive(mutation, context).await.unwrap()
        };
        mutate(RealmPlacementMutation::UpsertNode(entry)).await;
        config = mutate(RealmPlacementMutation::UpsertStrategy(strategy)).await;
        let epoch = config.snapshot_candidate_map();
        let map = config.candidate_map(epoch).unwrap().clone();
        config = mutate(RealmPlacementMutation::PublishCandidateMap(map)).await;
        let request = TransitionRequest {
            transition_id: Ulid::from_parts(1, 1),
            strategy_id,
            buckets: Vec::new(),
            target_map_epoch: epoch,
            limits: TransitionLimits {
                max_incomplete_buckets: 64,
                grace_ms: 0,
            },
            created_by: actor.node_id,
            created_at_ms: 1,
        };
        let plan = plan_transition(&config, request).unwrap();
        mutate(RealmPlacementMutation::StartTransition(plan)).await;
        (strategy_id, epoch)
    })
}

/// Runs rounds of the placement work of every node until each one has all shards of `strategy_id`
/// on the map `epoch`: the new holder proved each of them.
fn hand_over(nodes: &[Node], realm: RealmId, (strategy_id, epoch): (Ulid, u64)) {
    let settings = DocumentTarget::RealmConfig { realm_id: realm };
    let settings = settings.sync_topic_id(realm, &PlacementRef::NIL);
    let peers: Vec<_> = nodes.iter().map(|node| node.net.node_id()).collect();
    wait_until(|| {
        let mut open = Vec::new();
        for node in nodes {
            let context = node.context.as_ref();
            node.runtime.block_on(async {
                // A round that a peer did not answer is repeated by the next one.
                let id = node.net.node_id();
                let sync = SyncTopicsOperation::new(realm, vec![settings], peers.clone());
                let _ = drive(sync, context).await;
                let _ = drive(ReconcilePlacementsOperation::new(realm, id, true), context).await;
                drive_sync_drain(node.context.clone()).await;
            });
            let config = stored_config(&node.rows(), realm);
            let shards = config.strategy(&strategy_id).unwrap().shard_count;
            let moved = (0..shards).filter(|shard| {
                let activation = config.activation(&strategy_id, *shard);
                activation.is_some_and(|activation| activation.candidate_map_epoch == epoch)
            });
            open.push(shards as usize - moved.count());
        }
        open.iter()
            .any(|open| *open > 0)
            .then(|| format!("{open:?} shards"))
    });
}

// Three migrated nodes start with an empty history and lack documents of each other. All get all of
// them. A fourth node then joins, becomes a holder of every shard and proves each one.
#[test]
fn joined_node_proves() {
    let kind = named_kind();
    let dir = tempfile::tempdir().unwrap();
    let (mut nodes, mut roots, mut realm) = (Vec::new(), Vec::new(), None);
    for (number, folder) in old_nodes().iter().enumerate() {
        let old = node_rows(&folder.from);
        let state = &old[&(NODE_STATE_KEYSPACE.to_string(), NODE_STATE_KEY.to_vec())];
        let state: PersistedNodeState = decode(state).unwrap();
        let mut rows = migrated(folder);
        for record in &Announced::of(folder, None).records {
            let (space, key, value) = outbox_write_entry(record).unwrap();
            rows.insert((space.to_string(), key.to_vec()), value.to_vec());
        }
        let root = dir.path().join(format!("node-{number}"));
        write_rows(&root, kind, &rows);
        let secret = iroh::SecretKey::from_bytes(&state.net_secret_key);
        nodes.push(Node::start(&root, kind, &secret, state.realm_id));
        roots.push(root);
        realm = Some(state.realm_id);
    }
    let realm = realm.unwrap();
    meet(&nodes, realm);
    nodes.iter().for_each(Node::wait_delivered);
    wait_agreed(&nodes);

    let secret = iroh::SecretKey::from_bytes(&[9; 32]);
    let config = stored_config(&nodes[0].rows(), realm);
    let is_management =
        |node: &&Node| config.node_kind(&node.net.node_id()) == Some(&RealmNodeKind::Management);
    let management = nodes.iter().find(is_management).unwrap();
    let change = admit(management, secret.public(), realm);
    // The rights and settings, which the enrollment brings a new node.
    let mut rights = management.rows();
    rights.retain(|(space, _), _| is_enrolled(space));
    let root = dir.path().join("node-3");
    write_rows(&root, kind, &rights);
    nodes.push(Node::start(&root, kind, &secret, realm));
    roots.push(root);
    meet(&nodes, realm);
    hand_over(&nodes, realm, change);
    wait_agreed(&nodes);
    nodes.iter().for_each(Node::wait_delivered);
    let joined = nodes.last().unwrap();
    wait_until(|| {
        let verify = VerifyHeldOperation::new(joined.net.node_id(), realm);
        let summary = drive(verify, joined.context.as_ref());
        let summary = joined.runtime.block_on(summary).unwrap();
        let is_open = summary.held < 64 || summary.unverified > 0;
        is_open.then(|| format!("{summary:?}"))
    });
    for (node, root) in nodes.into_iter().zip(&roots) {
        node.stop(root, kind);
    }
}

/// The documents whose text `compare` finds to differ between two migrated folders.
fn differing_texts(folders: [&Path; 2]) -> Vec<String> {
    let files = folders.map(|folder| {
        let request = CheckRequest {
            database_path: folder.to_path_buf(),
            ..CheckRequest::default()
        };
        let path = folder.with_extension("json");
        let file = std::fs::File::create(&path).unwrap();
        Check::read(request).unwrap().write(file).unwrap();
        path
    });
    let mut found = Comparison::read(&files).unwrap().differences;
    found.retain(|text| text.contains("another content of shown text"));
    found
}

// The old release left a late edit out of a text of the second node. Once migrated and started, that
// node shows the same text as the first one, which it makes from its own graph.
#[test]
fn started_node_renews() {
    let kind = named_kind();
    let [first, second] = [1, 2].map(|number| OldFolder::new(kind, number));
    for folder in [&first, &second] {
        assert_eq!(folder.run(false).unwrap().problems, Vec::<String>::new());
    }
    let (texts, rows) = (merged_texts(&node_rows(&first.to)), node_rows(&second.to));
    assert_eq!(texts.len(), 2);
    assert_ne!(merged_texts(&rows), texts);
    assert_eq!(differing_texts([&first.to, &second.to]).len(), 1);
    let state = &rows[&(NODE_STATE_KEYSPACE.to_string(), NODE_STATE_KEY.to_vec())];
    let state: PersistedNodeState = decode(state).unwrap();
    let secret = iroh::SecretKey::from_bytes(&state.net_secret_key);
    let node = Node::start(&second.to, kind, &secret, state.realm_id);
    wait_until(|| {
        let shown = merged_texts(&node.rows());
        (shown != texts).then(|| format!("{shown:?}"))
    });
    node.stop(&second.to, kind);
    assert_eq!(
        differing_texts([&first.to, &second.to]),
        Vec::<String>::new()
    );
}
