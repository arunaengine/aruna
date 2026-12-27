//! Tests the whole way of a realm whose nodes know different placements: a new holder gets the
//! documents, although the node that wrote them holds them no more.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::announce::listed_placement;
use super::announce::tests::nodes::{check_folder, meet, wait_until, write_rows};
use super::compare::Comparison;
use super::decide::tests::decided_by;
use super::export::tests::states_of;
use super::peer_tests::Peer;
use super::rows::decode;
use super::take::tests::replace_saves;
use super::take::{TakeRequest, take_decision};
use super::tests::OldFolder;
use super::{MigrateRequest, migrate};
use crate::bundle::tests::insert;
use crate::copy::tests::{NodeRows, node_rows};
use crate::tests::fixtures::{named_kind, open_database};
use aruna_core::admin_documents::{
    AdminDocumentEvent, AdminDocumentOperation as Op, AdminDocumentTarget,
};
use aruna_core::document::{DocumentTarget, ShardManifestEntry};
use aruna_core::keyspaces::{
    DOCUMENT_STATE_KEYSPACE, GROUP_KEYSPACE, NODE_STATE_KEY, NODE_STATE_KEYSPACE,
    REALM_CONFIG_KEYSPACE, SHARD_MANIFEST_KEYSPACE, USER_KEY_KEYSPACE, VAULT_RETIRED_KEYSPACE,
};
use aruna_core::placement::transition::{TransitionRequest, plan_transition};
use aruna_core::placement::{resolve_shard_holders, target_placement_ref};
use aruna_core::reducer::placement::overlay_placement;
use aruna_core::reducer::{AdminDocumentState, decode_reducer_state};
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::node_state::PersistedNodeState;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::placement::transition::{ProofClaim, TransitionLimits};
use aruna_core::user::id::UserId;
use commonstorage::KeyspaceOptions;
use iroh::SecretKey;
use std::collections::BTreeSet;
use tokio::runtime::Runtime;
use ulid::Ulid;

/// The realm settings of one node: their state and the document made from it.
struct Settings {
    state: AdminDocumentState,
    config: RealmConfigDocument,
}

impl Settings {
    fn of(rows: &NodeRows) -> Self {
        let (_, value) = (rows.iter())
            .find(|((space, _), _)| space == REALM_CONFIG_KEYSPACE)
            .unwrap();
        let config: RealmConfigDocument = decode(value).unwrap();
        let realm_id = config.realm_id;
        let key = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id });
        let state = &rows[&(DOCUMENT_STATE_KEYSPACE.to_string(), key.to_vec())];
        let state = decode_reducer_state(state).unwrap();
        Self { state, config }
    }

    fn apply(&mut self, event: &AdminDocumentEvent) {
        self.state.apply(event).unwrap();
        overlay_placement(&mut self.config, &self.state, 0);
    }

    /// Moves the shard to those nodes of `keys` that `holders` names, with the reports and proofs
    /// of all old and new holders, and answers the events of this finished change.
    fn move_shard(
        &mut self,
        shard: PlacementRef,
        (keys, holders): (&[SecretKey; 3], [usize; 2]),
    ) -> Vec<AdminDocumentEvent> {
        let (realm_id, strategy_id) = (self.config.realm_id, shard.strategy_id);
        let mut events = Vec::new();
        let mut make = |settings: &mut Self, node_id, op| {
            let actor = Actor {
                node_id,
                user_id: UserId::nil(realm_id),
                realm_id,
            };
            let event = (settings.state).apply_operation(&actor, op, Ulid::generate());
            overlay_placement(&mut settings.config, &settings.state, 0);
            events.push(event.unwrap());
        };
        let first = keys[0].public();
        let maps = self.config.candidate_maps.iter();
        let mut map = maps.max_by_key(|map| map.nodes.len()).unwrap().clone();
        map.epoch = self.config.newest_map_epoch().unwrap() + 1;
        let holders: BTreeSet<_> = holders.map(|node| keys[node].public()).into();
        map.nodes.retain(|node| holders.contains(&node.node_id));
        let target_map_epoch = map.epoch;
        make(self, first, Op::CandidateMapPublished { map });
        let request = TransitionRequest {
            transition_id: Ulid::generate(),
            strategy_id,
            buckets: vec![shard.shard],
            target_map_epoch,
            limits: TransitionLimits::default(),
            created_by: first,
            created_at_ms: 1,
        };
        let plan = plan_transition(&self.config, request).unwrap();
        let (transition_id, moved) = (plan.transition_id, plan.buckets[0].clone());
        make(self, first, Op::ConfigTransitionStarted { plan });
        let bucket = moved.bucket;
        for reported_by in moved.old_holders.iter().copied() {
            let report = Op::TransitionBarrierReported {
                transition_id,
                bucket,
                reported_by,
                frontier: Vec::new(),
            };
            make(self, reported_by, report);
        }
        let transition = self.config.transition(&transition_id).unwrap();
        let barrier_digest = transition.barrier_digest(bucket);
        for key in keys.iter().filter(|key| holders.contains(&key.public())) {
            let claim = ProofClaim {
                realm_id,
                transition_id,
                strategy_id,
                bucket,
                old_activation_epoch: moved.predecessor_epoch,
                target_map_epoch,
                barrier_digest,
                checkpoint_root: [7; 32],
                holder: key.public(),
            };
            let proof = Op::TransitionProofSubmitted {
                transition_id,
                strategy_id,
                proof: claim.sign(key),
            };
            make(self, key.public(), proof);
        }
        for reported_by in moved.old_holders {
            let drained = Op::TransitionDrainReported {
                transition_id,
                bucket,
                reported_by,
            };
            if !holders.contains(&reported_by) {
                make(self, reported_by, drained);
            }
        }
        let now = resolve_shard_holders(&self.config, &shard);
        assert_eq!(now.into_iter().collect::<BTreeSet<_>>(), holders);
        events
    }

    fn store(&self, folder: &OldFolder) {
        let database = open_database(&folder.from);
        let realm_id = self.config.realm_id;
        let config = postcard::to_allocvec(&self.config).unwrap();
        let key = realm_id.as_bytes();
        insert(&database, REALM_CONFIG_KEYSPACE, key, &config);
        let key = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id });
        let state = postcard::to_allocvec(&self.state).unwrap();
        insert(&database, DOCUMENT_STATE_KEYSPACE, &key, &state);
    }
}

/// Whether the document is a part of the Git history of another one. Not every holder announces it.
fn is_git(target: &DocumentTarget) -> bool {
    matches!(
        target,
        DocumentTarget::GitRecord { .. } | DocumentTarget::GitPack { .. }
    )
}

/// The keys of the nodes with these rows.
fn node_keys(rows: &[NodeRows; 3]) -> [SecretKey; 3] {
    rows.each_ref().map(|rows| {
        let state = &rows[&(NODE_STATE_KEYSPACE.to_string(), NODE_STATE_KEY.to_vec())];
        let state: PersistedNodeState = decode(state).unwrap();
        SecretKey::from_bytes(&state.net_secret_key)
    })
}

// All nodes agree: the shard of a group moved away from the first one, and the realm hides the
// compute page. The decision takes the group from the first node and keeps the runs on.
#[test]
fn decided_moves_agree() {
    let runtime = Runtime::new().unwrap();
    let folders = [1, 2, 3].map(|number| OldFolder::new(named_kind(), number));
    let rows = folders.each_ref().map(|folder| node_rows(&folder.from));
    let keys = node_keys(&rows);
    let mut groups = rows[0].keys().filter(|(space, _)| space == GROUP_KEYSPACE);
    let group = groups.find(|row| rows.iter().all(|rows| rows.contains_key(*row)));
    let group_id = Ulid::from_bytes(group.unwrap().1.as_slice().try_into().unwrap());

    let [mut one, mut two, mut three] = rows.each_ref().map(Settings::of);
    let target = DocumentTarget::Group { group_id };
    let shard = target_placement_ref(&one.config, &target, Default::default());
    let mut events = one.move_shard(shard, (&keys, [1, 2]));
    let features = [("compute".to_string(), false)];
    let hide = Op::ConfigPortalSet {
        features: features.clone().into(),
    };
    let realm_id = one.config.realm_id;
    let actor = Actor {
        node_id: keys[0].public(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    events.push((one.state.apply_operation(&actor, hide, Ulid::generate())).unwrap());
    for event in &events {
        two.apply(event);
        three.apply(event);
    }
    for (mut settings, folder) in [one, two, three].into_iter().zip(&folders) {
        settings.config.portal_features = features.clone().into();
        settings.store(folder);
    }

    let (nodes, cut) = decided_by(folders.map(|folder| {
        assert_eq!(folder.run(false).unwrap().problems, Vec::<String>::new());
        states_of(folder)
    }));
    for (folder, _) in &nodes {
        let request = TakeRequest {
            database_path: folder.to.clone(),
            cut: cut.clone(),
        };
        runtime.block_on(take_decision(request)).unwrap();
    }
    let files = nodes
        .iter()
        .flat_map(|(folder, _)| [&folder.from, &folder.to]);
    let files: Vec<_> = files.map(|folder| check_folder(folder)).collect();
    let found = Comparison::read(&files).unwrap();
    let gone = format!("group {group_id}: gone on new by the decision of the realm");
    assert!(found.expected.contains(&gone), "{found}");
    let is_odd = |text: &&String| {
        ["group ", "user ", "realm "]
            .iter()
            .any(|kind| text.starts_with(kind) && text.contains(" on new"))
    };
    let odd: Vec<_> = found.differences.iter().filter(is_odd).collect();
    assert_eq!(odd, Vec::<&String>::new());
}

// The shard of a vault moved away from the first node, which kept an earlier save. The decision puts
// a mark in its place. Everything else that the node has of the vault must stay.
#[test]
fn former_holder_marks() {
    let runtime = Runtime::new().unwrap();
    let folders = [1, 2, 3].map(|number| OldFolder::new(named_kind(), number));
    let [first, ..] = replace_saves(&folders, true);
    let rows = folders.each_ref().map(|folder| node_rows(&folder.from));
    let keys = node_keys(&rows);
    let [mut one, mut two, mut three] = rows.each_ref().map(Settings::of);
    let shard = target_placement_ref(&one.config, &first.target(), Default::default());
    for event in one.move_shard(shard, (&keys, [1, 2])) {
        two.apply(&event);
        three.apply(&event);
    }
    for (settings, folder) in [one, two, three].iter().zip(&folders) {
        settings.store(folder);
    }
    let (nodes, cut) = decided_by(folders.map(|folder| {
        assert_eq!(folder.run(false).unwrap().problems, Vec::<String>::new());
        states_of(folder)
    }));
    for (folder, _) in &nodes {
        let request = TakeRequest {
            database_path: folder.to.clone(),
            cut: cut.clone(),
        };
        runtime.block_on(take_decision(request)).unwrap();
    }
    // The first node is out of the shard, but its report of before names no number. So it has no
    // limit, and whatever it wrote goes on to count.
    for (folder, _) in &nodes {
        let settings = Settings::of(&node_rows(&folder.to));
        let moves = settings.state.materialized_transitions();
        let mut last = moves
            .iter()
            .filter(|change| change.plan.covers(shard.shard));
        assert!(last.any(|change| change.drain_reported(shard.shard, keys[0].public())));
        assert!(!resolve_shard_holders(&settings.config, &shard).contains(&keys[0].public()));
        assert_eq!(settings.state.drain_limits(), Vec::new());
    }
    let vault = format!("vault {}: ", first.user_id);
    let compared = || {
        let files = nodes
            .iter()
            .flat_map(|(folder, _)| [&folder.from, &folder.to]);
        let files: Vec<_> = files.map(|folder| check_folder(folder)).collect();
        let found = Comparison::read(&files).unwrap();
        [found.expected, found.differences].map(|mut texts| {
            texts.retain(|text| text.starts_with(&vault));
            texts
        })
    };
    let marked = format!("{vault}changed on new by the decision of the realm");
    assert_eq!(compared(), [vec![marked], Vec::new()]);

    let database = open_database(&nodes[0].0.to);
    let user = first.user_id.to_storage_key();
    for space in [VAULT_RETIRED_KEYSPACE, USER_KEY_KEYSPACE] {
        let rows = database.keyspace(space, KeyspaceOptions::default());
        let rows = rows.unwrap();
        let found = rows.iter().map(|row| row.into_inner().unwrap().0);
        let found: Vec<_> = found.filter(|key| key.starts_with(&user[..])).collect();
        for key in found {
            rows.remove(key).unwrap();
        }
    }
    drop(database);
    let gone = format!("{vault}is gone on new");
    assert_eq!(compared(), [Vec::new(), vec![gone]]);
}

// Only the author of a Git history knows that its shard moved from itself to the third node, so
// without the list no node announces it. The third node starts empty and gets it from the second.
#[test]
fn new_holder_learns() {
    let (kind, runtime) = (named_kind(), Runtime::new().unwrap());
    let folders = [1, 2, 3].map(|number| OldFolder::new(kind, number));
    let rows = folders.each_ref().map(|folder| node_rows(&folder.from));
    let keys = node_keys(&rows);
    let compared = || {
        let files = folders.each_ref().map(|folder| check_folder(&folder.from));
        Comparison::read(&files).unwrap().open_shards().unwrap()
    };
    let mut open = compared().shards;
    let listed = rows[0].iter().filter_map(|((space, key), value)| {
        let shard = (space == SHARD_MANIFEST_KEYSPACE).then(|| listed_placement(key).unwrap())?;
        let entry: ShardManifestEntry = decode(value).unwrap();
        let by_first = entry.revision.actor == keys[0].public();
        let is_chosen = by_first && is_git(&entry.target) && !open.contains(&shard);
        is_chosen.then_some((shard, entry.target))
    });
    let mut listed: Vec<_> = listed.collect();
    let shard = listed[0].0;
    listed.retain(|(placement, _)| *placement == shard);

    let [mut one, mut two, mut three] = rows.each_ref().map(Settings::of);
    for event in one.move_shard(shard, (&keys, [0, 1])) {
        two.apply(&event);
        three.apply(&event);
    }
    one.move_shard(shard, (&keys, [1, 2]));
    for (settings, folder) in [one, two, three].iter().zip(&folders) {
        settings.store(folder);
    }
    let list = compared();
    open.insert(shard);
    assert_eq!(list.shards, open, "the nodes disagree about its holders");
    let path = folders[0].from.with_file_name("shards.json");
    list.write(&path).unwrap();

    let (nodes, cut) = decided_by(folders.map(|folder| {
        let request = MigrateRequest {
            from: folder.from.clone(),
            to: Some(folder.to.clone()),
            database: named_kind(),
            craqle_path: None,
            sync_path: None,
            open_shards: Some(path.clone()),
            abandon_attempts: false,
            dry_run: false,
        };
        let output = migrate(&request, |_| Ok(u64::MAX)).unwrap();
        assert_eq!(output.problems, Vec::<String>::new());
        states_of(folder)
    }));
    let mut roots = nodes.each_ref().map(|(folder, _)| folder.to.clone());
    for root in &roots {
        let request = TakeRequest {
            database_path: root.clone(),
            cut: cut.clone(),
        };
        runtime.block_on(take_decision(request)).unwrap();
    }
    let mut held = node_rows(&roots[1]);
    let git = listed.iter().map(|(_, target)| {
        let key = target.storage_key().to_vec();
        (target.storage_keyspace().to_string(), key)
    });
    let git: BTreeSet<_> = git.collect();
    held.retain(|row, _| git.contains(row));
    assert_eq!(held.len(), git.len());
    let mut settings = node_rows(&roots[2]);
    let decided = Settings::of(&settings).config;
    let holders: BTreeSet<_> = resolve_shard_holders(&decided, &shard)
        .into_iter()
        .collect();
    assert_eq!(holders, [1, 2].map(|node| keys[node].public()).into());
    let realm_id = decided.realm_id;
    let state = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id });
    settings.retain(|(space, key), _| {
        space == REALM_CONFIG_KEYSPACE || space == DOCUMENT_STATE_KEYSPACE && *key == state[..]
    });
    roots[2] = roots[2].with_file_name("empty");
    write_rows(&roots[2], kind, &settings);

    let nodes = roots.iter().zip(keys);
    let nodes: Vec<_> = nodes
        .map(|(root, key)| Peer::open(root, kind, key, realm_id))
        .collect();
    meet(&nodes, realm_id);
    wait_until(|| {
        let rows = nodes[2].rows();
        let missing = held
            .iter()
            .filter(|(row, value)| rows.get(*row) != Some(value));
        let missing: Vec<_> = missing.map(|((space, _), _)| space).collect();
        (!missing.is_empty()).then(|| format!("{missing:?} are missing"))
    });
    for (node, root) in nodes.into_iter().zip(&roots) {
        node.stop(root, kind);
    }
}
