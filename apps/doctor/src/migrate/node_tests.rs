//! Tests with real nodes that announcements of migrated nodes reach all of them, and that a node
//! which joins later gets every document and proves every shard.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::migrate::check::{Check, CheckRequest};
use crate::migrate::compare::Comparison;
use crate::migrate::peer_tests::{CAP, Peer};
use aruna::tasks::incoming::outbox::drive_sync_drain;
use aruna_clock::testing::poll_until;
use aruna_core::keyspaces::{DOCUMENT_JOB_KEYSPACE, RAW_REVISION_KEYSPACE};
use aruna_core::placement::transition::{TransitionRequest, plan_transition};
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::placement::record::NodePlacementEntry;
use aruna_core::structs::storage::node_info::{NodeInfoDocument, NodeUrls};
use aruna_ops_data::metadata::raw_events::RawRevisionState;
use aruna_ops_identity::placement::mutation::PlacementMutationOperation;
use aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation;
use aruna_ops_identity::realm::ensure_config::{EnsureConfigOperation, EnsureConfigParams};
use aruna_ops_identity::realm::mutate_placement::{MutatePlacementConfig, RealmPlacementMutation};
use aruna_ops_identity::shard::restore::RestoreTopicsOperation;
use aruna_ops_identity::shard::verify::VerifyHeldOperation;
use aruna_ops_identity::sync::reconcile::SyncTopicsOperation;
use aruna_ops_work::node::info::flows::{RefreshInfoOperation, SeedInfoOperation};
use aruna_runner::driver::{drive_retry, node_facts};
use commonstorage::backup::RowWriter;
use commonstorage::{DatabaseKind, OpenOptions};
use std::path::{Path, PathBuf};
use tokio::runtime::Runtime;

/// Makes the nodes known to each other and restores the topics they share, as a start does.
pub(in crate::migrate) fn meet(nodes: &[Peer], realm: RealmId) {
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

pub(in crate::migrate) fn write_rows(root: &Path, kind: DatabaseKind, rows: &NodeRows) {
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
pub(in crate::migrate) fn wait_until(mut check: impl FnMut() -> Option<String>) {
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
pub(in crate::migrate) fn wait_agreed(nodes: &[Peer]) {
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

pub(in crate::migrate) fn stored_config(rows: &NodeRows, realm: RealmId) -> RealmConfigDocument {
    decode(&rows[&(REALM_CONFIG_KEYSPACE.to_string(), realm.as_bytes().to_vec())]).unwrap()
}

/// A strategy, the number of its new map and the shards that move to it.
type Moving = (Ulid, u64, Vec<u32>);

/// The strategy of the shards with documents. The empty list stands for all of its shards.
fn listed_shards(node: &Peer) -> (Ulid, Vec<u32>) {
    let rows = node.rows();
    let (listed, _) = rows_of(&rows, SHARD_MANIFEST_KEYSPACE).next().unwrap();
    (listed_placement(listed).unwrap().strategy_id, Vec::new())
}

/// Enters `joining` as a server and starts the change that makes it a holder of these `buckets`, as
/// an administrator does on the management node `node`.
pub(in crate::migrate) fn admit(
    node: &Peer,
    joining: NodeId,
    realm: RealmId,
    (strategy_id, buckets): (Ulid, Vec<u32>),
) -> Moving {
    let mut config = stored_config(&node.rows(), realm);
    let actor = Actor {
        node_id: node.net.node_id(),
        user_id: UserId::nil(realm),
        realm_id: realm,
    };
    let context = node.context.as_ref();
    let factor = config.metadata_replication.default_replication_factor;
    let (epoch, plan, started) = node.runtime.block_on(async {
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
            drive(mutation, context).await
        };
        mutate(RealmPlacementMutation::UpsertNode(entry))
            .await
            .unwrap();
        let updated = mutate(RealmPlacementMutation::UpsertStrategy(strategy)).await;
        config = updated.unwrap();
        let epoch = config.snapshot_candidate_map();
        let map = config.candidate_map(epoch).unwrap().clone();
        let published = mutate(RealmPlacementMutation::PublishCandidateMap(map)).await;
        config = published.unwrap();
        let request = TransitionRequest {
            transition_id: Ulid::from_parts(1, 1),
            strategy_id,
            buckets,
            target_map_epoch: epoch,
            limits: TransitionLimits {
                max_incomplete_buckets: 64,
                grace_ms: 0,
            },
            created_by: actor.node_id,
            created_at_ms: 1,
        };
        let plan = plan_transition(&config, request).unwrap();
        let started = mutate(RealmPlacementMutation::StartTransition(plan.clone())).await;
        (epoch, plan, started)
    });
    let plan = match started {
        Ok(_) => plan,
        // The node plans the change itself once it sees the new map, and may be faster.
        Err(error) => {
            let config = stored_config(&node.rows(), realm);
            let mut plans = config.placement_transitions.into_iter().map(|own| own.plan);
            let own =
                plans.find(|own| own.strategy_id == strategy_id && own.target_map_epoch == epoch);
            own.unwrap_or_else(|| panic!("{error}"))
        }
    };
    let shards = plan.buckets.iter().map(|plan| plan.bucket).collect();
    (strategy_id, epoch, shards)
}

/// Runs rounds of the placement work of every node until each one has all moving `shards` on the map
/// `epoch`: the new holder proved each of them.
pub(in crate::migrate) fn hand_over(
    nodes: &[Peer],
    realm: RealmId,
    (strategy_id, epoch, shards): Moving,
) {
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
            let moved = shards.iter().filter(|shard| {
                let activation = config.activation(&strategy_id, **shard);
                activation.is_some_and(|activation| activation.candidate_map_epoch == epoch)
            });
            open.push(shards.len() - moved.count());
        }
        open.iter()
            .any(|open| *open > 0)
            .then(|| format!("{open:?} shards"))
    });
}

/// Writes the migrated rows of `folder` and its announcements to `root`, and opens the node there.
fn open_migrated(folder: &OldFolder, root: &Path) -> (Peer, RealmId) {
    let old = node_rows(&folder.from);
    let state = &old[&(NODE_STATE_KEYSPACE.to_string(), NODE_STATE_KEY.to_vec())];
    let state: PersistedNodeState = decode(state).unwrap();
    let mut rows = migrated(folder);
    for record in &Announced::of(folder, None).records {
        let (space, key, value) = outbox_write_entry(record).unwrap();
        rows.insert((space.to_string(), key.to_vec()), value.to_vec());
    }
    write_rows(root, named_kind(), &rows);
    let secret = iroh::SecretKey::from_bytes(&state.net_secret_key);
    let node = Peer::open(root, named_kind(), secret, state.realm_id);
    (node, state.realm_id)
}

/// Waits until each of `nodes` has the first facts that every one of them published.
fn wait_first_facts(nodes: &[Peer]) {
    let ids = nodes
        .iter()
        .map(|node| node.net.node_id().as_bytes().to_vec());
    let expected: BTreeMap<_, _> = ids.map(|id| (id, 1)).collect();
    wait_until(|| {
        let held = nodes.iter().map(|node| {
            let rows = node.rows();
            let facts = rows_of(&rows, NODE_INFO_KEYSPACE).map(|(key, value)| {
                let facts: NodeInfoDocument = decode(value).unwrap();
                (key.to_vec(), facts.epoch.publisher_generation)
            });
            facts.collect::<BTreeMap<_, _>>()
        });
        let held: Vec<_> = held.collect();
        let is_open = held.iter().any(|held| *held != expected);
        is_open.then(|| format!("{held:?}"))
    });
}

// The first step deleted the facts of these nodes about themselves, so each one numbers them from 1
// again. The others had later ones, and still take these, also a node that starts last.
#[test]
fn first_facts_arrive() {
    let dir = tempfile::tempdir().unwrap();
    let roots = ["one", "two", "three"].map(|name| dir.path().join(name));
    let publish = |node: &Peer, realm| {
        let (id, context) = (node.net.node_id(), node.context.as_ref());
        let (urls, facts) = (
            NodeUrls {
                api: None,
                s3: None,
            },
            node_facts(context),
        );
        node.runtime.block_on(async {
            let seed = SeedInfoOperation::new(realm, id, urls, facts.clone(), false);
            drive(seed, context).await.unwrap();
            let refresh = RefreshInfoOperation::new(realm, id, 1, None, facts);
            drive(refresh, context).await.unwrap();
        });
    };
    let [one, two, last] = old_nodes();
    let (node, realm) = open_migrated(&one, &roots[0]);
    let mut nodes = vec![node, open_migrated(&two, &roots[1]).0];
    nodes.iter().for_each(|node| publish(node, realm));
    // The new topics begin only with all nodes of the realm, so everything waits for the last one.
    nodes.push(open_migrated(&last, &roots[2]).0);
    publish(&nodes[2], realm);
    meet(&nodes, realm);
    wait_first_facts(&nodes);
    for (node, root) in nodes.into_iter().zip(&roots) {
        node.stop(root, named_kind());
    }
}

// Three migrated nodes start with an empty history and lack documents of each other. All get all of
// them. A fourth node then joins, becomes a holder of every shard and proves each one.
#[test]
fn joined_node_proves() {
    let kind = named_kind();
    let dir = tempfile::tempdir().unwrap();
    let (mut nodes, mut roots, mut realm) = (Vec::new(), Vec::new(), None);
    for (number, folder) in old_nodes().iter().enumerate() {
        let root = dir.path().join(format!("node-{number}"));
        let (node, of) = open_migrated(folder, &root);
        nodes.push(node);
        roots.push(root);
        realm = Some(of);
    }
    let realm = realm.unwrap();
    meet(&nodes, realm);
    nodes.iter().for_each(Peer::wait_delivered);
    wait_agreed(&nodes);

    let secret = iroh::SecretKey::from_bytes(&[9; 32]);
    let config = stored_config(&nodes[0].rows(), realm);
    let is_management =
        |node: &&Peer| config.node_kind(&node.net.node_id()) == Some(&RealmNodeKind::Management);
    let management = nodes.iter().find(is_management).unwrap();
    let change = admit(
        management,
        secret.public(),
        realm,
        listed_shards(management),
    );
    // The rights and settings, which the enrollment brings a new node.
    let mut rights = management.rows();
    rights.retain(|(space, _), _| is_enrolled(space));
    let root = dir.path().join("node-3");
    write_rows(&root, kind, &rights);
    nodes.push(Peer::open(&root, kind, secret.clone(), realm));
    roots.push(root);
    meet(&nodes, realm);
    hand_over(&nodes, realm, change);
    wait_agreed(&nodes);
    nodes.iter().for_each(Peer::wait_delivered);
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

/// Writes what `check` finds in `folder` into a file beside it.
pub(in crate::migrate) fn check_folder(folder: &Path) -> PathBuf {
    let request = CheckRequest {
        database_path: folder.to_path_buf(),
        ..CheckRequest::default()
    };
    let path = folder.with_extension("json");
    let file = std::fs::File::create(&path).unwrap();
    Check::read(request).unwrap().write(file).unwrap();
    path
}

/// The documents whose text `compare` finds to differ between two migrated folders.
fn differing_texts(folders: [&Path; 2]) -> Vec<String> {
    let files = folders.map(check_folder);
    let mut found = Comparison::read(&files).unwrap().differences;
    found.retain(|text| text.contains("another content of shown text"));
    found
}

/// Empties the texts that a stopped node shows of the documents with merged edits.
fn empty_texts(folder: &Path) {
    let rows = node_rows(folder);
    let database = open_database(folder);
    for (key, value) in rows_of(&rows, RAW_REVISION_KEYSPACE) {
        let mut state: RawRevisionState = decode(value).unwrap();
        if state.merged {
            state.revision.as_mut().unwrap().jsonld = "{}".to_string();
            let value = postcard::to_allocvec(&state).unwrap();
            insert(&database, RAW_REVISION_KEYSPACE, key, &value);
        }
    }
}

// The old release left a late edit out of a text of the second node, and a person that nothing names
// out of the same text on both. Once started, each node makes all such texts from its own graph.
#[test]
fn started_nodes_renew() {
    let kind = named_kind();
    let [first, second] = [1, 2].map(|number| OldFolder::new(kind, number));
    for folder in [&first, &second] {
        assert_eq!(folder.run(false).unwrap().problems, Vec::<String>::new());
    }
    let (texts, rows) = (merged_texts(&node_rows(&first.to)), node_rows(&second.to));
    assert_eq!(texts.len(), 2);
    assert_ne!(merged_texts(&rows), texts);
    assert_eq!(differing_texts([&first.to, &second.to]).len(), 1);
    let shown = [&first, &second].map(|folder| {
        empty_texts(&folder.to);
        let rows = node_rows(&folder.to);
        let state = &rows[&(NODE_STATE_KEYSPACE.to_string(), NODE_STATE_KEY.to_vec())];
        let state: PersistedNodeState = decode(state).unwrap();
        let secret = iroh::SecretKey::from_bytes(&state.net_secret_key);
        let node = Peer::open(&folder.to, kind, secret, state.realm_id);
        wait_until(|| {
            let jobs = rows_of(&node.rows(), DOCUMENT_JOB_KEYSPACE).count();
            (jobs > 0).then(|| format!("{jobs} jobs"))
        });
        let shown = merged_texts(&node.rows());
        node.stop(&folder.to, kind);
        shown
    });
    assert_eq!(shown[0], shown[1]);
    assert!(shown[0].len() == 2 && shown[0].values().all(|text| text != "{}"));
    let names_person =
        |texts: &BTreeMap<_, String>| (texts.values()).any(|text| text.contains("Josiah Carberry"));
    assert!(!names_person(&texts) && names_person(&shown[0]));
    assert_eq!(
        differing_texts([&first.to, &second.to]),
        Vec::<String>::new()
    );
}
