//! Tests the decision over the realm: joined documents, the list to agree to, and the signatures.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::admin_events::{OpenCause, OpenChange};
use super::super::export::tests::exported;
use super::super::tests::OldFolder;
use super::*;
use aruna_core::state_event::verify_state;
use aruna_core::structs::identity::features::resolve;
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{
    MetadataReplicationConfig, RealmDiscoveryConfig, RealmNodeKind,
};

/// The nodes of a packed realm after their export; the first one decides.
fn packed_realm(numbers: [u8; 3]) -> ([(OldFolder, PathBuf); 3], DecideRequest) {
    let nodes = numbers.map(exported);
    let request = DecideRequest {
        database_path: nodes[0].0.to.clone(),
        files: nodes.iter().map(|(_, file)| file.clone()).collect(),
        output: nodes[0].0.to.with_file_name("cut"),
        confirm: None,
    };
    (nodes, request)
}

/// The nodes of a packed realm and the file with what they decided.
pub(in crate::migrate) fn decided(numbers: [u8; 3]) -> ([(OldFolder, PathBuf); 3], PathBuf) {
    let (nodes, mut request) = packed_realm(numbers);
    request.confirm = Some(code_of(&decide(&request).unwrap_err()));
    decide(&request).unwrap();
    (nodes, request.output)
}

/// The code that a refused decision names.
fn code_of(error: &BackupError) -> String {
    let error = error.to_string();
    let (_, code) = error.split_once("--confirm ").expect(&error);
    code[..8].to_string()
}

#[test]
fn decides_packed_realm() {
    let (nodes, mut request) = packed_realm([1, 2, 3]);
    let error = decide(&request).unwrap_err();
    assert!(!request.output.exists(), "nobody agreed yet");
    request.files.reverse();
    assert_eq!(code_of(&decide(&request).unwrap_err()), code_of(&error));
    request.confirm = Some(code_of(&error));
    let documents = decide(&request).unwrap();

    let cut = RealmCut::open(&request.output).unwrap();
    assert_eq!((cut.events.len(), cut.nodes.len()), (documents, 3));
    let held: Vec<_> = (nodes.iter())
        .map(|(_, file)| NodeStates::open(file).unwrap())
        .collect();
    // Ten groups of this realm are missing on one node each, and nothing else differs.
    let node_id = cut.nodes[0].0;
    let decision = Decision::new(&held, node_id).unwrap();
    assert_eq!(decision.differences.others.len(), 10);
    assert!(
        decision
            .differences
            .others
            .iter()
            .all(|entry| entry.contains("which gets it"))
    );
    assert!(decision.differences.refused.is_empty() && decision.differences.lost.is_empty());
    for node in &held {
        let states = node.states.iter().filter(|state| !state.unwritten());
        assert!(
            states.count() <= documents,
            "no document of a node gets lost"
        );
    }
    for event in &cut.events {
        assert_eq!(verify_state(event, cut.realm_id), Ok(()));
        event.payload.document(0).unwrap();
    }
}

#[test]
fn refuses_missing_nodes() {
    let (nodes, request) = packed_realm([1, 2, 3]);
    let refusal = |request: DecideRequest| decide(&request).unwrap_err().to_string();
    let files = request.files.clone();
    let of = |files: Vec<PathBuf>| DecideRequest {
        files,
        ..request.clone()
    };
    assert!(refusal(of(files[..2].to_vec())).contains("is missing"));
    assert!(refusal(of(files[1..].to_vec())).contains("the file of this node is missing"));
    let twice = [&files[..], &files[..1]].concat();
    assert!(refusal(of(twice)).contains("two files are of node"));
    let mut server = request.clone();
    server.database_path = nodes[2].0.to.clone();
    assert!(refusal(server).contains("only a management node"));
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

const REALM: RealmId = RealmId([3; 32]);

fn user(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed; 16]), REALM)
}

fn group() -> Ulid {
    Ulid::from_parts(5, 5)
}

/// Changes `state` as a user on the node `seed`. Changes of node 2 come later than those of node 1.
fn change(state: &mut AdminDocumentState, seed: u8, op: AdminDocumentOperation) {
    let actor = Actor {
        node_id: node(seed),
        user_id: user(1),
        realm_id: REALM,
    };
    let time = 100 * u64::from(seed) + state.applied_event_ids.len() as u64;
    let id = Ulid::from_parts(time, u128::from(seed));
    let event = NewEvent { id, series: 0 };
    state.apply_operation(&actor, op, event).unwrap();
}

/// The settings of a realm of two management nodes.
fn settings() -> AdminDocumentState {
    let target = AdminDocumentTarget::RealmConfig { realm_id: REALM };
    let mut state = AdminDocumentState::new(target);
    for seed in [1, 2] {
        let ensure = AdminDocumentOperation::ConfigNodeEnsured {
            node_id: node(seed),
            kind: RealmNodeKind::Management,
        };
        change(&mut state, 1, ensure);
    }
    let settings = AdminDocumentOperation::ConfigSettingsSet {
        metadata_replication: MetadataReplicationConfig::new(1),
        discovery: RealmDiscoveryConfig::Dynamic {
            methods: Vec::new(),
        },
    };
    change(&mut state, 1, settings);
    state
}

/// A group and the id of its administrator role.
fn members() -> (AdminDocumentState, Role) {
    let roles = GroupAuthorizationDocument::default_group_doc(user(1), REALM, group()).roles;
    let mut roles = roles.into_values();
    let role = roles.find(|role| role.name == "admin").unwrap();
    let mut state = AdminDocumentState::new(AdminDocumentTarget::Group { group_id: group() });
    let created = AdminDocumentOperation::GroupCreated {
        realm_id: REALM,
        display_name: "readers".to_string(),
        owner: user(1),
    };
    change(&mut state, 1, created);
    let role_created = AdminDocumentOperation::GroupRoleCreated {
        role: AdminRoleDefinition::from(&role),
    };
    change(&mut state, 1, role_created);
    (state, role)
}

fn holding(seed: u8, states: Vec<AdminDocumentState>) -> NodeStates {
    NodeStates {
        realm_id: REALM,
        node_id: node(seed),
        states,
        roles: Vec::new(),
        open_changes: Vec::new(),
    }
}

// A right that one node had refused counts for all afterwards. It is told first and in plain words.
#[test]
fn refused_rights_first() {
    let (before, role) = members();
    let mut granted = before.clone();
    let (role_id, user_id) = (role.role_id, user(7));
    let grant = AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id };
    change(&mut granted, 1, grant);
    let mut refused = before;
    refused.clock = granted.clock.clone();
    let nodes = [
        holding(1, vec![settings(), granted.clone()]),
        holding(2, vec![settings(), refused]),
    ];
    let decision = Decision::new(&nodes, node(1)).unwrap();
    assert!(decision.states.contains(&granted));
    let list = decision.differences.to_string();
    let [entry] = &decision.differences.refused[..] else {
        panic!("{list}");
    };
    assert!(
        entry.contains(&format!("user {user_id} in the administrator role")),
        "{entry}"
    );
    assert!(
        entry.contains(&format!("node {} had refused", node(2))),
        "{entry}"
    );
    assert!(
        list.starts_with("Rights that will count on all nodes"),
        "{list}"
    );
    assert!(decision.differences.others.is_empty(), "{list}");
}

// What the old release left out is added once, with a line for each addition.
#[test]
fn adds_what_lacks() {
    let mut config = settings();
    let hidden = [("compute".to_string(), false)].into();
    let portal = AdminDocumentOperation::ConfigPortalSet { features: hidden };
    change(&mut config, 1, portal);
    let (mut one, role) = members();
    let path = format!("group.roles.{}", role.role_id);
    let bare = one.user_subject_ids.get_mut(&path).unwrap();
    bare.value = Some(role.role_id.to_string());
    let mut other = one.clone();
    let name = |display_name: &str| AdminDocumentOperation::DisplayNameSet {
        display_name: display_name.to_string(),
    };
    change(&mut one, 1, name("earlier"));
    change(&mut other, 2, name("later"));

    let mut nodes = [
        holding(1, vec![config.clone(), one]),
        holding(2, vec![config, other]),
    ];
    let target = AdminDocumentTarget::Group { group_id: group() };
    nodes[1].roles.push((target, vec![role.clone()]));
    let decision = Decision::new(&nodes, node(2)).unwrap();
    assert_eq!(
        decision.differences.added.len(),
        3,
        "{}",
        decision.differences
    );

    let config = decision.states.iter().find_map(whole_config).unwrap();
    assert!(resolve(&config, &BTreeSet::new(), Feature::Runs, None).on);
    let groups = decision
        .states
        .iter()
        .filter_map(|state| state.whole_group(group()).ok());
    let [(whole, roles)] = &groups.collect::<Vec<_>>()[..] else {
        panic!("the group is whole");
    };
    assert_eq!(whole.display_name, "later");
    assert_eq!(roles.roles[&role.role_id].permissions, role.permissions);
}

// A change that did not reach every node is told only when the result does not hold it, and once
// with all its causes.
#[test]
fn tells_lost_changes() {
    let (group_state, _) = members();
    let held = *group_state.applied_event_ids.first().unwrap();
    let change = |event_id, sequence, cause| OpenChange {
        target: AdminDocumentTarget::Group { group_id: group() },
        event_id,
        node_id: node(1),
        sequence,
        user_id: user(1),
        kind: "DisplayNameSet".to_string(),
        paths: Vec::new(),
        cause,
    };
    let lost = Ulid::from_parts(9, 9);
    let refused = OpenCause::Refused {
        reason: "no right".to_string(),
        seen: true,
    };
    let mut nodes = [1, 2].map(|seed| holding(seed, vec![settings(), group_state.clone()]));
    nodes[0].open_changes = vec![
        change(held, 1, OpenCause::Unsent),
        change(lost, 40, OpenCause::Unsent),
    ];
    nodes[1].open_changes = vec![change(lost, 40, refused)];
    let decision = Decision::new(&nodes, node(1)).unwrap();
    let [entry] = &decision.differences.lost[..] else {
        panic!("{}", decision.differences);
    };
    assert!(
        entry.contains("no other node is known to have it"),
        "{entry}"
    );
    assert!(entry.contains("a node refused it (no right)"), "{entry}");
    assert!(!entry.contains("no effect"), "{entry}");

    // Its number is taken in, so nobody can say whether it had an effect.
    nodes[0].open_changes = vec![change(lost, 1, OpenCause::Unsent)];
    nodes[1].open_changes.clear();
    let decision = Decision::new(&nodes, node(1)).unwrap();
    assert!(decision.differences.lost[0].contains("may have had no effect"));
}
