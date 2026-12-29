//! Lets the migrated nodes of a packed realm decide as at their first start, without a network.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::first::federation::tests::old_federation;
use super::node_part::{leave_out, store_part};
use super::peer_tests::CAP;
use super::tests::OldFolder;
use crate::copy::tests::node_rows;
use crate::migrate::refused;
use crate::repair::node_layout::open_stopped;
use crate::repair::node_state;
use crate::tests::fixtures::{named_kind, open_database};
use aruna::startup::meeting::{MeetingHandler, meet_realm};
use aruna_api::monitoring::{Readiness, StartWait};
use aruna_clock::testing::poll_until;
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::federation::{AcceptedRealms, Signed};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DOCUMENT_STATE_KEYSPACE, GROUP_KEYSPACE, NODE_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use aruna_core::node::state::hold_row;
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::placement::resolve_shard_holders;
use aruna_core::reducer::paths::{CONFIG_COMPUTE_PATH, CONFIG_FEDERATION_PATH};
use aruna_core::reducer::{AdminDocumentState, decode_reducer_state};
use aruna_core::row_plan::PlanOperation;
use aruna_core::state_event::verify_state;
use aruna_core::storage_entries::{reducer_state_entry, reducer_state_key};
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::identity::node_layout::{MIGRATION_ROW, MigratedValue};
use aruna_core::structs::identity::node_state::PersistedNodeIdentity;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::compute_config::RealmComputeConfig;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{Key, KeySpace};
use aruna_ops_identity::migrated::DecisionError;
use aruna_ops_identity::migrated::decide::{
    Decision, NextStep, RealmDecision, next_step, whole_config,
};
use aruna_ops_identity::migrated::meet::{DroppedRowsOperation, ReadValueOperation, take_plan};
use aruna_ops_identity::migrated::part::NodePart;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::scan_prefix;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_storage::storage::worker::FjallStorage;
use commonstorage::backup::BackupError;
use commonstorage::{Database, KeyspaceOptions, OpenOptions, Readable};
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::DecodePrivateKey;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use ulid::Ulid;

/// The old node `number` after its migration.
pub(super) fn migrated(number: u8) -> OldFolder {
    let folder = OldFolder::new(named_kind(), number);
    let output = folder.run(false).unwrap();
    assert!(output.problems.is_empty(), "{:?}", output.problems);
    folder
}

/// The nodes of a packed realm and what they decided.
pub(super) fn decided(numbers: [u8; 3]) -> ([OldFolder; 3], Signed<RealmDecision>) {
    decided_by(numbers.map(migrated))
}

/// These nodes after their migration and what they decided.
pub(super) fn decided_by(nodes: [OldFolder; 3]) -> ([OldFolder; 3], Signed<RealmDecision>) {
    let decision = decide(&nodes.each_ref().map(|node| node.to.clone())).unwrap();
    (nodes, decision)
}

/// What the migrated nodes in `folders` decide at their first start.
pub(super) fn decide(folders: &[PathBuf]) -> Result<Signed<RealmDecision>, BackupError> {
    let parts: Vec<_> = folders.iter().map(|folder| part_of(folder)).collect();
    for (part, folder) in parts.iter().zip(folders) {
        let step = next_step(&parts, &BTreeSet::new(), part.node_id)
            .map_err(|error| refused(error.to_string()))?;
        if step == NextStep::Decide {
            let key = realm_key(&open_stopped(folder, OpenOptions::new()).unwrap())?;
            let (decider, nobody) = ((part.node_id, &key), BTreeSet::new());
            let decided = RealmDecision::of(parts.clone(), &nobody, decider, Ulid::generate);
            return decided.map_err(|error| refused(error.to_string()));
        }
    }
    Err(refused("no node decides".to_string()))
}

pub(super) fn part_of(folder: &Path) -> NodePart {
    let node = open_stopped(folder, OpenOptions::new().read_only(true)).unwrap();
    NodePart::from_bytes(&stored(&node, MigratedValue::Part).unwrap()).unwrap()
}

/// The value that `node` stores page by page.
fn stored(node: &Database, value: MigratedValue) -> Option<Vec<u8>> {
    let rows = node.keyspace(NODE_STATE_KEYSPACE, KeyspaceOptions::default());
    let rows = rows.unwrap();
    let mut bytes = Vec::new();
    for index in 0.. {
        let page = rows.get(value.row(index)).unwrap()?;
        bytes.extend_from_slice(&page[1..]);
        if page[0] == 1 {
            break;
        }
    }
    Some(bytes)
}

/// The key of the realm that a management node holds.
pub(super) fn realm_key(node: &Database) -> Result<NodeCapabilities, BackupError> {
    let state = node_state(node)?.ok_or_else(|| refused("the node has no realm".to_string()))?;
    let PersistedNodeIdentity::Management { realm_private_pem } = &state.identity else {
        return Err(refused("the node is no management node".to_string()));
    };
    let key = SigningKey::from_pkcs8_pem(realm_private_pem).map_err(std::io::Error::other)?;
    Ok(NodeCapabilities::management_node(key).map_err(std::io::Error::other)?)
}

/// Writes the decision into the migrated node in `folder`, as its first start does.
pub(super) async fn take(
    folder: &Path,
    decision: &Signed<RealmDecision>,
) -> Result<(), BackupError> {
    let own = part_of(folder);
    let (path, policy) = (folder.to_string_lossy(), FjallPersistPolicy::SyncAll);
    let storage =
        FjallStorage::open_database(named_kind(), &path, policy, CACHE_BYTES, SLOW_CALL).unwrap();
    let context = DriverContext::storage_and_tasks(storage.clone());
    let dropped = DroppedRowsOperation::new(&decision.payload.dropped);
    let found = drive(dropped, &context).await.unwrap();
    let taken = match take_plan(decision, &own, found, (0, 0), Ulid::generate) {
        Ok(plan) => {
            let taken = drive(PlanOperation::new(plan), &context).await;
            taken.map_err(|error| refused(error.to_string()))
        }
        Err(error) => Err(refused(error.to_string())),
    };
    drop(context);
    storage.close().await;
    taken
}

#[test]
fn decides_packed_realm() {
    let (nodes, decision) = decided([1, 2, 3]);
    let decided = &decision.payload;
    let parts: Vec<_> = nodes.iter().map(|node| part_of(&node.to)).collect();
    // Ten groups of this realm are missing on one node each, and nothing else differs.
    let told = Decision::of(
        &parts,
        &BTreeSet::new(),
        decided.members[0].0,
        &mut Ulid::generate,
    );
    let told = told.unwrap().differences;
    assert_eq!(told.others.len(), 10, "{told}");
    let is_missing = |entry: &String| entry.contains("which gets it");
    assert!(told.others.iter().all(is_missing), "{told}");
    // Of one group that node also noted a refusal, since it lacked the group.
    assert!(told.refused.len() == 1 && told.lost.is_empty(), "{told}");
    let targets = |states: &mut dyn Iterator<Item = &AdminDocumentState>| {
        let states = states.filter(|state| !state.unwritten());
        BTreeSet::from_iter(states.map(|state| reducer_state_key(&state.target)))
    };
    let after = targets(&mut decided.events.iter().map(|event| &event.payload.state));
    let before = targets(&mut parts.iter().flat_map(|part| &part.states));
    assert_eq!(after, before, "no document of a node gets lost");
    for event in &decided.events {
        assert_eq!(verify_state(event, decided.realm_id), Ok(()));
        event.payload.document(0).unwrap();
    }
    assert!(
        decided
            .report
            .iter()
            .any(|line| line.contains("which gets it"))
    );
}

// The shared state keeps federation settings as a text, whose older layout lacks two fields. The
// realm signs its description again, since the old signature does not cover them. Compute settings
// of an older layout lack two waiting times.
#[tokio::test]
async fn older_settings_stay() {
    let mut limited = RealmComputeConfig::default();
    limited.default_group_quota.max_jobs = Some(4);
    for numbers in [[1, 2, 3], [7, 8, 9]] {
        let nodes = numbers.map(|number| {
            let folder = OldFolder::new(named_kind(), number);
            let main = open_database(&folder.from);
            let states = main.keyspace(DOCUMENT_STATE_KEYSPACE, KeyspaceOptions::default());
            let states = states.unwrap();
            let rows = main.snapshot().iter(&states).map(|row| row.into_inner());
            let rows = rows.map(|row| row.unwrap());
            let rows = rows.map(|(key, value)| (key, decode_reducer_state(&value).unwrap()));
            for (key, mut state) in rows.collect::<Vec<_>>() {
                let AdminDocumentTarget::RealmConfig { realm_id } = state.target else {
                    continue;
                };
                let settings = old_federation(&SigningKey::from_bytes(&[9; 32]), realm_id);
                let mut version = state.user_subject_ids.values().next().unwrap().clone();
                version.value = Some(serde_json::to_string(&settings).unwrap());
                let path = CONFIG_FEDERATION_PATH.to_string();
                state.user_subject_ids.insert(path, version.clone());
                let mut compute = serde_json::to_value(&limited).unwrap();
                for later in ["catch_up_after_ms", "session_idle_after_ms"] {
                    compute.as_object_mut().unwrap().remove(later).unwrap();
                }
                version.value = Some(compute.to_string());
                let path = CONFIG_COMPUTE_PATH.to_string();
                state.user_subject_ids.insert(path, version);
                states
                    .insert(key, postcard::to_allocvec(&state).unwrap())
                    .unwrap();
            }
            drop((states, main));
            assert!(folder.run(false).unwrap().problems.is_empty());
            folder
        });
        let (nodes, decision) = decided_by(nodes);
        for node in &nodes {
            take(&node.to, &decision).await.unwrap();
            let mut rows = node_rows(&node.to).into_iter();
            let (_, config) = rows
                .find(|((name, _), _)| name == REALM_CONFIG_KEYSPACE)
                .unwrap();
            let config = RealmConfigDocument::from_bytes(&config).unwrap();
            let settings = config.federation.expect("the settings are gone");
            assert_eq!(settings.description, "Production realm");
            assert_eq!(settings.accepted_realms, AcceptedRealms::Any);
            assert_eq!(settings.validate(&config.realm_id), Ok(()));
            assert_eq!(config.compute, limited);
        }
    }
}

// Only a node that has the whole realm behind it goes on, and it keeps the decision for others.
#[tokio::test]
async fn meeting_ends_once() {
    let (nodes, decision) = decided([1, 2, 3]);
    let folder = &nodes[0].to;
    let is_open = |folder: &Path| {
        let node = open_stopped(folder, OpenOptions::new().read_only(true)).unwrap();
        let rows = node.keyspace(NODE_STATE_KEYSPACE, KeyspaceOptions::default());
        let open = rows.unwrap().get(MIGRATION_ROW).unwrap().is_some();
        (
            open,
            stored(&node, MigratedValue::Part).is_some(),
            stored(&node, MigratedValue::Decision),
        )
    };
    assert_eq!(is_open(folder), (true, true, None));
    // Another decision of this realm, which did not know this part of the node.
    let changed = OldFolder::new(named_kind(), 1);
    changed.add_deleted(true);
    assert_eq!(changed.run(false).unwrap().problems, Vec::<String>::new());
    let (others, foreign) = decided_by([changed, migrated(2), migrated(3)]);
    drop(others);
    assert!(take(folder, &foreign).await.is_err());
    assert_eq!(is_open(folder), (true, true, None));
    take(folder, &decision).await.unwrap();
    let (open, part, kept) = is_open(folder);
    assert!(!open && !part);
    let kept: Signed<RealmDecision> = postcard::from_bytes(&kept.unwrap()).unwrap();
    assert_eq!(kept, decision);
}

/// A migrated server at its first start: its database and its network, and nothing else yet.
struct Server {
    context: Arc<DriverContext>,
    net: NetHandle,
    key: NodeCapabilities,
    readiness: Readiness,
}

impl Server {
    async fn start(folder: &Path) -> Self {
        let node = open_stopped(folder, OpenOptions::new().read_only(true)).unwrap();
        let state = node_state(&node).unwrap().unwrap();
        // Only the server that decides needs the key of the realm.
        let stranger = || NodeCapabilities::management_node(SigningKey::from_bytes(&[1; 32]));
        let key = realm_key(&node).unwrap_or_else(|_| stranger().unwrap());
        drop(node);
        let (path, policy) = (folder.to_string_lossy(), FjallPersistPolicy::SyncAll);
        let storage =
            FjallStorage::open_database(named_kind(), &path, policy, CACHE_BYTES, SLOW_CALL);
        let storage = storage.unwrap();
        let settings = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            secret_key: Some(iroh::SecretKey::from_bytes(&state.net_secret_key)),
            realm_id: state.realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        };
        let net = NetHandle::new(settings, storage.clone()).await.unwrap();
        let context = Arc::new(DriverContext {
            net_handle: Some(net.clone()),
            ..DriverContext::storage_only(storage)
        });
        Self {
            context,
            net,
            key,
            readiness: Readiness::new(),
        }
    }

    async fn learn(&self, others: &[&Self]) {
        for other in others {
            self.net.add_peer_addr(other.net.endpoint_addr()).await;
            other.net.add_peer_addr(self.net.endpoint_addr()).await;
        }
    }

    /// Answers the others as after its own start.
    fn serve(&self) {
        let context = self.context.clone();
        self.net
            .set_inbound_handler(Arc::new(MeetingHandler { context }));
    }

    /// Ends the server. Its database is free once its tasks are gone too.
    async fn stop(self) {
        let context = Arc::new(DriverContext::storage_only(MemoryStorage::open()));
        self.net
            .set_inbound_handler(Arc::new(MeetingHandler { context }));
        self.net.shutdown().await;
    }

    /// Starts the meeting, which ends once all nodes of the realm came.
    fn meet(&self) -> JoinHandle<Result<(), DecisionError>> {
        let (context, key) = (self.context.clone(), self.key.clone());
        let (readiness, stop) = (self.readiness.clone(), CancellationToken::new());
        tokio::spawn(async move { meet_realm(&context, &key, &readiness, &stop).await })
    }

    async fn is_open(&self) -> bool {
        self.holds((NODE_STATE_KEYSPACE, Key::from(MIGRATION_ROW)))
            .await
    }

    /// Whether it catches up with the others before it serves.
    async fn catches_up(&self) -> bool {
        self.holds(hold_row()).await
    }

    async fn holds(&self, (space, key): (KeySpace, Key)) -> bool {
        let rows = scan_prefix(&self.context.storage_handle, space, &key);
        !rows.await.is_empty()
    }
}

// Two servers wait for the third one. Once it comes, all three hold the same decision.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servers_meet_themselves() {
    let folders = [1, 2, 3].map(migrated);
    let one = Server::start(&folders[0].to).await;
    let two = Server::start(&folders[1].to).await;
    one.learn(&[&two]).await;
    let mut meetings = vec![one.meet(), two.meet()];
    let waits = |server: &Server| {
        let waiting = server.readiness.waiting();
        matches!(waiting, Some(StartWait::Migrated(_)))
    };
    let waiting = poll_until(CAP, async || (waits(&one) && waits(&two)).then_some(())).await;
    assert!(waiting.is_some());
    assert!(one.is_open().await && two.is_open().await);
    assert!(meetings.iter().all(|meeting| !meeting.is_finished()));

    let three = Server::start(&folders[2].to).await;
    three.learn(&[&one, &two]).await;
    meetings.push(three.meet());
    for meeting in meetings {
        tokio::time::timeout(CAP, meeting)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    let mut decisions = Vec::new();
    for server in [&one, &two, &three] {
        assert!(!server.is_open().await && !server.readiness.is_waiting());
        let read = ReadValueOperation::new(None, MigratedValue::Decision);
        let decision = drive(read, &server.context).await.unwrap().unwrap();
        decisions.push(decision.unwrap());
        // A second start has nothing to decide.
        server.meet().await.unwrap().unwrap();
    }
    assert!(decisions.iter().all(|decision| *decision == decisions[0]));
    for server in [one, two, three] {
        server.net.shutdown().await;
    }
}

// A server that gave its part, was off when the others went on and comes back lacks what they closed
// since. So it catches up before it serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn latecomer_catches_up() {
    let (folders, decision) = decided([1, 2, 3]);
    let parts = folders.each_ref().map(|folder| part_of(&folder.to));
    let ids = parts.each_ref().map(|part| part.node_id);
    let decides = |id: &NodeId| next_step(&parts, &BTreeSet::new(), *id) == Ok(NextStep::Decide);
    let one = ids.iter().position(decides).unwrap();
    take(&folders[one].to, &decision).await.unwrap();
    let first = Server::start(&folders[one].to).await;
    // The decision is new, so there is nothing to catch up.
    assert!(!first.catches_up().await);
    first.serve();
    let late = Server::start(&folders[(one + 1) % 3].to).await;
    late.learn(&[&first]).await;
    let ended = tokio::time::timeout(CAP, late.meet()).await;
    ended.unwrap().unwrap().unwrap();
    assert!(!late.is_open().await && late.catches_up().await);
    late.stop().await;
    first.stop().await;
}

// The third server burnt down. The two others name it, wait until somebody says so on each server
// that names it, and the report tells what that means. It stays closed if it comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gone_server_ends() {
    let folders = [1, 2, 3].map(migrated);
    let parts = folders.each_ref().map(|folder| part_of(&folder.to));
    let ids = parts.each_ref().map(|part| part.node_id);
    let decides = |id: &NodeId| next_step(&parts, &BTreeSet::new(), *id) == Ok(NextStep::Decide);
    let one = ids.iter().position(decides).unwrap();
    let [two, gone] = [(one + 1) % 3, (one + 2) % 3];
    let first = Server::start(&folders[one].to).await;
    let second = Server::start(&folders[two].to).await;
    first.learn(&[&second]).await;
    let (meeting, other) = (first.meet(), second.meet());
    let hint = format!("`aruna-doctor migrate --without {}` here", ids[gone]);
    let named = poll_until(CAP, async || match first.readiness.waiting() {
        Some(StartWait::Migrated(reason)) if reason.contains(&hint) => Some(reason),
        _ => None,
    });
    let reason = named.await.unwrap();
    assert!(!reason.contains(&ids[two].to_string()), "{reason}");
    meeting.abort();
    first.stop().await;

    let folder = &folders[one].to;
    let leave = |node| leave_out(folder, &BTreeSet::from([node]));
    let left = poll_until(CAP, async || leave(ids[gone]).ok()).await;
    assert!(
        left.is_some(),
        "the stopped server has released its database"
    );
    let refused = leave(ids[one]).unwrap_err().to_string();
    assert!(refused.contains("is this node itself"), "{refused}");
    let first = Server::start(folder).await;
    first.learn(&[&second]).await;
    for meeting in [first.meet(), other] {
        let ended = tokio::time::timeout(CAP, meeting).await;
        ended.unwrap().unwrap().unwrap();
    }
    let read = ReadValueOperation::new(None, MigratedValue::Decision);
    let decision = drive(read, &second.context).await.unwrap().unwrap();
    let decision: Signed<RealmDecision> = postcard::from_bytes(&decision.unwrap().bytes).unwrap();
    let decided = &decision.payload;
    assert_eq!(decided.members.len(), 2);
    let line = format!("Node {} was left out", ids[gone]);
    assert!(decided.report.iter().any(|told| told.starts_with(&line)));
    // It holds nothing any more, or no new history could begin without it.
    let mut states = decided.events.iter().map(|event| &event.payload.state);
    let config = states.find_map(whole_config).unwrap();
    assert_eq!(config.sync_eligible_nodes().unwrap().len(), 2);
    for strategy in &config.strategies {
        for shard in 0..strategy.shard_count {
            let strategy_id = strategy.strategy_id;
            let holders = resolve_shard_holders(&config, &PlacementRef { strategy_id, shard });
            assert!(!holders.is_empty() && !holders.contains(&ids[gone]));
        }
    }
    let refused = take(&folders[gone].to, &decision).await.unwrap_err();
    assert!(refused.to_string().contains("decided without this node"));
    // It comes back, and somebody there names the others as gone. They answer, so it stays closed.
    let others = BTreeSet::from([ids[one], ids[two]]);
    leave_out(&folders[gone].to, &others).unwrap();
    let lost = Server::start(&folders[gone].to).await;
    lost.learn(&[&first, &second]).await;
    let meeting = lost.meet();
    let told = poll_until(CAP, async || match lost.readiness.waiting() {
        Some(StartWait::Migrated(reason)) if reason.contains("is there, but") => Some(reason),
        _ => None,
    });
    let reason = told.await.unwrap();
    assert!(!reason.contains("--without"), "{reason}");
    assert!(lost.is_open().await && !meeting.is_finished());
    meeting.abort();
    lost.stop().await;
    first.stop().await;
    second.stop().await;
    let ended = poll_until(CAP, async || {
        let refused = leave(ids[gone]).unwrap_err().to_string();
        refused.contains("does not wait for others").then_some(())
    });
    assert!(ended.await.is_some(), "nobody is waited for any more");
}

#[test]
fn parts_hold_documents() {
    for number in 1..=3 {
        let folder = migrated(number);
        let part = part_of(&folder.to);
        let node = open_stopped(&folder.to, OpenOptions::new().read_only(true)).unwrap();
        let states = node.keyspace(DOCUMENT_STATE_KEYSPACE, KeyspaceOptions::default());
        assert_eq!(part.states.len(), states.unwrap().iter().count());
        let count = |wanted: fn(&AdminDocumentTarget) -> bool| {
            let targets = part.states.iter().map(|state| &state.target);
            targets.filter(|target| wanted(target)).count()
        };
        let configs = count(|target| matches!(target, AdminDocumentTarget::RealmConfig { .. }));
        let rights = count(|target| matches!(target, AdminDocumentTarget::Realm { .. }));
        assert_eq!((configs, rights), (1, 1));
        assert!(count(|target| matches!(target, AdminDocumentTarget::Group { .. })) > 0);
        assert!(count(|target| matches!(target, AdminDocumentTarget::User { .. })) > 0);
    }
}

// The realm decides over states only, so a document without a written one would go away unseen.
#[test]
fn refuses_bare_documents() {
    let folder = migrated(1);
    let known = part_of(&folder.to);
    let mut targets = known.states.iter().map(|state| state.target.clone());
    let is_group =
        |target: &AdminDocumentTarget| matches!(target, AdminDocumentTarget::Group { .. });
    let group = targets.find(is_group).unwrap();
    let node = open_stopped(&folder.to, OpenOptions::new()).unwrap();
    let rows = |name| node.keyspace(name, KeyspaceOptions::default()).unwrap();
    let store = || store_part(&node, Vec::new(), &BTreeSet::new(), true);
    let states = rows(DOCUMENT_STATE_KEYSPACE);
    let key = reducer_state_key(&group);
    let written = states.get(&*key).unwrap().unwrap();
    let empty = AdminDocumentState::new(group.clone());
    let (_, _, empty) = reducer_state_entry(&empty).unwrap();
    states.insert(&*key, &*empty).unwrap();
    let refusal = store().unwrap_err().to_string();
    let named = format!("{group:?} has no recorded state");
    assert!(refusal.contains(&named), "{refusal}");
    states.insert(&*key, &*written).unwrap();
    store().unwrap();

    let other = Ulid::from_bytes([9; 16]).to_bytes();
    for (space, key) in [
        (GROUP_KEYSPACE, &other[..]),
        (REALM_CONFIG_KEYSPACE, &[9; 32]),
    ] {
        rows(space).insert(key, b"row").unwrap();
        let refusal = store().unwrap_err().to_string();
        assert!(refusal.contains("has no recorded state"), "{space}");
        rows(space).remove(key).unwrap();
    }
}
