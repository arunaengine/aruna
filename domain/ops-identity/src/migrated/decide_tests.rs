//! Tests the decision over a migrated realm: who decides, what the joined documents hold and what
//! the report tells.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::part::{OpenCause, OpenChange};
use super::*;
use aruna_core::admin_documents::AdminDocumentDot;
use aruna_core::reducer::AdminAttributeVersion;
use aruna_core::reducer::paths::GROUP_DELETED_PATH;
use aruna_core::structs::identity::features::resolve;
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::group_delete::{
    GroupDeletePhase, GroupDeletePlan, GroupDeleteRecord,
};
use aruna_core::structs::identity::realm::{
    MetadataReplicationConfig, RealmAuthorizationDocument, RealmDiscoveryConfig,
};
use aruna_core::structs::placement::record::{
    AffinityEffect, AffinityRule, LabelMatch, PlacementStrategy,
};
use aruna_core::structs::placement::transition::{BucketPlan, TransitionLimits, TransitionPlan};
use ed25519_dalek::SigningKey;

/// The decision of the node `decider`, whose events have ids in their order.
fn decide(nodes: &[NodePart], decider: NodeId) -> Result<Decision, DecisionError> {
    Decision::of(nodes, &BTreeSet::new(), decider, &mut new_ids())
}

fn new_ids() -> impl FnMut() -> Ulid {
    let mut number = 0;
    move || {
        number += 1;
        Ulid::from_parts(1_000_000 + number, 1)
    }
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

/// The settings of a realm of two management nodes, which both hold each of its four shards.
fn settings() -> AdminDocumentState {
    placed_settings(None, Vec::new())
}

/// The same settings with `replicas` holders for each shard, chosen by the rules `affinity`.
fn placed_settings(replicas: Option<u32>, affinity: Vec<AffinityRule>) -> AdminDocumentState {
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
    let strategy = PlacementStrategy {
        strategy_id: STRATEGY,
        name: "all".to_string(),
        replica_count: replicas,
        distinct_locations: false,
        affinity,
        shard_count: 4,
    };
    let strategy = AdminDocumentOperation::PlacementStrategyUpserted { strategy };
    change(&mut state, 1, strategy);
    let strategy_id = STRATEGY;
    let default = AdminDocumentOperation::ConfigStrategySet { strategy_id };
    change(&mut state, 1, default);
    state
}

const STRATEGY: Ulid = Ulid::from_bytes([8; 16]);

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

fn holding(seed: u8, states: Vec<AdminDocumentState>) -> NodePart {
    NodePart {
        realm_id: REALM,
        node_id: node(seed),
        states,
        roles: Vec::new(),
        open_changes: Vec::new(),
        replaced_saves: Vec::new(),
        writes: None,
    }
}

// A right that one node had refused goes for all, also if that node lacks the whole group. As it
// was that of the only administrator, the owner takes over. A node that had not judged it gets it.
#[test]
fn denied_rights_go() {
    let (before, role) = members();
    let mut granted = before.clone();
    let (role_id, user_id) = (role.role_id, user(7));
    let grant = AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id };
    change(&mut granted, 1, grant);
    // The old release noted a refusal beside the document and not in its clock.
    let path = group_user_path(&role_id, &user_id);
    let dot = granted.user_subject_ids[&path].dot;
    let refusal = |reason: &str| OpenChange {
        target: granted.target.clone(),
        event_id: dot.event_id,
        node_id: node(1),
        sequence: dot.origin_seq,
        user_id: user(1),
        kind: "GroupAssignmentAdded".to_string(),
        paths: vec![path.clone()],
        cause: OpenCause::Refused {
            reason: reason.to_string(),
            seen: false,
        },
    };
    let decided = |states: Vec<AdminDocumentState>, reason: &str| {
        let mut refusing = holding(2, states);
        refusing.open_changes.push(refusal(reason));
        let nodes = [holding(1, vec![settings(), granted.clone()]), refusing];
        decide(&nodes, node(1)).unwrap()
    };
    let holders = |decision: &Decision| {
        let mut groups = decision.states.iter();
        let (_, roles) = groups
            .find_map(|state| state.whole_group(group()).ok())
            .unwrap();
        Vec::from_iter(roles.roles[&role_id].assigned_users.iter().copied())
    };
    for states in [vec![settings()], vec![settings(), before.clone()]] {
        let decision = decided(states.clone(), "no right");
        assert_eq!(holders(&decision), [user(1)], "{}", decision.differences);
        assert!(decision.differences.refused.is_empty());
        let list = decision.differences.to_string();
        let gone =
            format!("user {user_id} in the administrator role {role_id} (\"admin\") goes for all");
        assert!(list.contains(&gone), "{list}");

        let not_judged = [
            "group does not exist",
            "shard publisher is outside the current holder set",
        ];
        for reason in not_judged {
            let decision = decided(states.clone(), reason);
            assert_eq!(holders(&decision), [user_id], "{}", decision.differences);
            let [entry] = &decision.differences.refused[..] else {
                panic!("{}", decision.differences);
            };
            assert!(
                entry.contains(&format!("node {} had refused", node(2))),
                "{entry}"
            );
        }
    }
    // One that lost the event, while later ones moved its clock on, never refused it.
    let mut passed = before.clone();
    passed.clock.advance(node(1), dot.origin_seq);
    let states = [granted.clone(), passed];
    let [one, two] = [1, 2].map(|seed| {
        let state = states[usize::from(seed) - 1].clone();
        holding(seed, vec![settings(), state])
    });
    let decision = decide(&[one, two], node(1)).unwrap();
    assert_eq!(holders(&decision), [user_id], "{}", decision.differences);
    // A node that gave the same membership by itself does not refuse it any more.
    let mut given = before;
    let grant = AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id };
    change(&mut given, 2, grant);
    let decision = decided(vec![settings(), given], "no right");
    assert_eq!(holders(&decision), [user_id], "{}", decision.differences);
}

// Where the nodes store different definitions of a role, only what all of them allow counts.
#[test]
fn shares_role_permissions() {
    let role = |permissions: &[(&str, Permission)]| {
        let (_, mut role) = members();
        let permissions = permissions.iter();
        role.permissions = permissions
            .map(|(path, permission)| (path.to_string(), permission.clone()))
            .collect();
        role
    };
    use Permission::{DENY, READ, WRITE};
    let one = role(&[("a", WRITE), ("b", WRITE), ("c", READ), ("d", WRITE)]);
    let other = role(&[
        ("a", READ),
        ("b", WRITE),
        ("d", DENY),
        ("e", WRITE),
        ("f", DENY),
    ]);
    let expected = role(&[("a", READ), ("b", WRITE), ("d", DENY), ("f", DENY)]);
    for roles in [[&one, &other], [&other, &one]] {
        assert_eq!(shared_role(&roles).permissions, expected.permissions);
    }
}

// The management node with the lowest id decides, once it has the parts of all nodes that any of
// them names.
#[test]
fn first_manager_decides() {
    let (one, two) = (node(1), node(2));
    let (first, second) = (one.min(two), one.max(two));
    let part = |node_id: NodeId| NodePart {
        node_id,
        ..holding(1, vec![settings()])
    };
    let step = |parts: &[NodeId], local| {
        let parts: Vec<_> = parts.iter().map(|node| part(*node)).collect();
        next_step(&parts, &BTreeSet::new(), local).unwrap()
    };
    assert_eq!(step(&[second], second), NextStep::Ask(first));
    assert_eq!(step(&[first], first), NextStep::Gather(vec![second]));
    assert_eq!(step(&[first, second], first), NextStep::Decide);
    // A node that only the other one knows.
    let mut larger = part(second);
    let ensure = AdminDocumentOperation::ConfigNodeEnsured {
        node_id: node(3),
        kind: RealmNodeKind::Server,
    };
    change(&mut larger.states[0], 2, ensure);
    let parts = [part(first), larger];
    assert_eq!(
        next_step(&parts, &BTreeSet::new(), first),
        Ok(NextStep::Gather(vec![node(3)]))
    );
    // Nobody waits for a node that is gone for good, also if it was the one to decide.
    let gone = BTreeSet::from([node(3)]);
    assert_eq!(next_step(&parts, &gone, first), Ok(NextStep::Decide));
    let gone = BTreeSet::from([first]);
    let step = next_step(&[part(second)], &gone, second);
    assert_eq!(step, Ok(NextStep::Decide));
    let gone = BTreeSet::from([one, two]);
    assert!(next_step(&[part(second)], &gone, second).is_err());
}

// Each node takes only a decision that the key of its realm signed and that knew its present part.
#[test]
fn checks_the_decision() {
    let key = SigningKey::from_bytes(&[5; 32]);
    let realm_id = RealmId::from_bytes(key.verifying_key().to_bytes());
    let capabilities = NodeCapabilities::management_node(key).unwrap();
    let parts = [1, 2].map(|seed| {
        let mut state = settings();
        state.target = AdminDocumentTarget::RealmConfig { realm_id };
        NodePart {
            realm_id,
            ..holding(seed, vec![state])
        }
    });
    let decided = |parts: Vec<NodePart>| {
        RealmDecision::of(parts, &BTreeSet::new(), (node(1), &capabilities), new_ids())
    };
    let signed = decided(parts.to_vec()).unwrap();
    let mut reversed = parts.to_vec();
    reversed.reverse();
    assert_eq!(
        decided(reversed).unwrap(),
        signed,
        "the order does not matter"
    );
    assert_eq!(signed.payload.members.len(), 2);
    for part in &parts {
        assert_eq!(RealmDecision::checked(&signed, part).unwrap().len(), 1);
    }
    let refusal = |signed: &Signed<RealmDecision>, part: &NodePart| {
        RealmDecision::checked(signed, part)
            .unwrap_err()
            .to_string()
    };
    let mut later = parts[1].clone();
    later.states[0].revocation_floor += 1;
    assert!(refusal(&signed, &later).contains("earlier migration of this node"));
    let stranger = NodePart {
        node_id: node(3),
        ..parts[0].clone()
    };
    assert!(refusal(&signed, &stranger).contains("decided without this node"));
    let mut changed = signed.clone();
    changed.payload.report.push("changed".to_string());
    assert!(refusal(&changed, &parts[0]).contains("did not sign"));

    let missing = decided(parts[..1].to_vec()).unwrap_err().to_string();
    assert!(missing.contains("is missing"), "{missing}");
    let twice = decided(vec![parts[0].clone(), parts[0].clone()]);
    assert!(twice.unwrap_err().to_string().contains("two parts"));
    let mut mixed = parts.to_vec();
    mixed[1].writes = Some(Vec::new());
    assert!(
        decided(mixed)
            .unwrap_err()
            .to_string()
            .contains("alpha.159")
    );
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
    let decision = decide(&nodes, node(2)).unwrap();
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

// A copy on a node that no longer holds the shard goes away, which somebody has to agree to.
#[test]
fn tells_leaving_documents() {
    let (group_state, _) = members();
    let nodes = |config: AdminDocumentState| {
        [1, 2].map(|seed| holding(seed, vec![config.clone(), group_state.clone()]))
    };
    let held_once = nodes(placed_settings(Some(1), Vec::new()));
    let decision = decide(&held_once, node(1)).unwrap();
    let [entry] = &decision.differences.others[..] else {
        panic!("{}", decision.differences);
    };
    let leaves = |from, to| {
        entry.contains(&format!("leaves node {}", node(from)))
            && entry.contains(&format!("its shard is on node {}", node(to)))
    };
    assert!(entry.starts_with(&format!("group {}", group())), "{entry}");
    assert!(leaves(1, 2) || leaves(2, 1), "{entry}");

    // A node takes an account that it lacks for an active one.
    let off = switched(user(7), 1, Some("true"));
    let config = placed_settings(Some(1), Vec::new());
    let nodes_off = [1, 2].map(|seed| holding(seed, vec![config.clone(), off.clone()]));
    let list = decide(&nodes_off, node(1)).unwrap().differences;
    let told = |entry: &&String| entry.contains("missing counts as active on node");
    assert_eq!(list.others.iter().filter(told).count(), 1, "{list}");

    // Without a holder it would go away on every node.
    let nowhere = AffinityRule {
        matcher: LabelMatch {
            key: "site".to_string(),
            value: "none".to_string(),
        },
        effect: AffinityEffect::Filter,
    };
    let unheld = nodes(placed_settings(None, vec![nowhere]));
    let error = decide(&unheld, node(1)).err().unwrap().to_string();
    assert!(error.contains("is on no node afterwards"), "{error}");
}

// A node outside the shard cannot publish the later save, so its mark counts for nothing.
#[test]
fn holders_prove_saves() {
    let config = placed_settings(Some(1), Vec::new());
    let save = DocumentTarget::VaultRevision {
        realm_id: REALM,
        user_id: user(1),
        revision_id: Ulid::nil(),
    };
    let proven = |seed: usize| {
        let mut nodes = [1, 2].map(|seed| holding(seed, vec![config.clone()]));
        nodes[seed].replaced_saves.push(save.clone());
        proven_saves(&nodes, &nodes[0].states).unwrap()
    };
    let mut found = [proven(0), proven(1)];
    found.sort_by_key(Vec::len);
    assert_eq!(found, [Vec::new(), vec![save.clone()]]);
}

// Two nodes each removed another administrator, and the old release kept no trace of whom.
#[test]
fn keeps_an_administrator() {
    let (mut before, role) = members();
    let role_id = role.role_id;
    for user_id in [user(1), user(2)] {
        let add = AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id };
        change(&mut before, 1, add);
    }
    let removing = |seed: u8, removed: u8| {
        let mut state = before.clone();
        let user_id = user(removed);
        let remove = AdminDocumentOperation::GroupAssignmentRemoved { role_id, user_id };
        change(&mut state, seed, remove);
        let kept = |path: &String, _: &mut _| !path.starts_with("replaced/");
        state.user_subject_ids.retain(kept);
        holding(seed, vec![settings(), state])
    };
    // The owner of the group, which node 1 had removed, keeps the role.
    let nodes = [removing(1, 1), removing(2, 2)];
    let decision = decide(&nodes, node(1)).unwrap();
    let mut groups = decision.states.iter();
    let (_, roles) = groups
        .find_map(|state| state.whole_group(group()).ok())
        .unwrap();
    assert_eq!(roles.roles[&role_id].assigned_users, [user(1)].into());
    let list = decision.differences.to_string();
    assert!(
        list.contains("its owner or the one appointed last has the role"),
        "{list}"
    );
    let nodes = [removing(1, 1), removing(2, 1)];
    decide(&nodes, node(1)).unwrap();
    // Each node had one with an active account, also if it switched the other one off.
    let mut nodes = [removing(1, 1), removing(2, 2)];
    nodes[0].states.push(switched(user(1), 1, Some("true")));
    nodes[1].states.push(switched(user(2), 2, Some("true")));
    decide(&nodes, node(1)).unwrap();

    // One of them gets the role again beside the removal by the other node. The user stays the last
    // administrator, and the list says so.
    let mut again = removing(1, 2);
    let user_id = user(1);
    let add = AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id };
    change(&mut again.states[1], 1, add);
    let kept = |path: &String, _: &mut _| !path.starts_with("replaced/");
    again.states[1].user_subject_ids.retain(kept);
    let decision = decide(&[again, removing(2, 1)], node(1)).unwrap();
    let mut groups = decision.states.iter();
    let (_, roles) = groups
        .find_map(|state| state.whole_group(group()).ok())
        .unwrap();
    assert!(roles.roles[&role_id].assigned_users.contains(&user_id));
    let list = decision.differences.to_string();
    let stays = format!("user {user_id} in the administrator role {role_id} (\"admin\") counts");
    assert!(list.contains(&stays), "{list}");

    // Where both nodes held that contradiction, nobody administered the group before. That one of
    // them switches the user off takes nothing away.
    let mut states = decision.states.iter();
    let old = states.find(|state| !state.conflicts.is_empty()).unwrap();
    let nodes = [1, 2].map(|seed| {
        let account = switched(user_id, seed, (seed == 2).then_some("true"));
        holding(seed, vec![settings(), old.clone(), account])
    });
    decide(&nodes, node(1)).unwrap();
}

// A refused member of the first list really gets the role. Here two changes contradict each other,
// and another administrator is left, so nobody gets it.
#[test]
fn tells_counting_refusals() {
    let (mut before, role) = members();
    let role_id = role.role_id;
    let add = |user_id| AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id };
    change(&mut before, 1, add(user(1)));
    let (mut granted, mut removed) = (before.clone(), before.clone());
    let user_id = user(7);
    change(&mut granted, 1, add(user_id));
    let remove = AdminDocumentOperation::GroupAssignmentRemoved { role_id, user_id };
    change(&mut removed, 2, remove);
    removed.clock.merge(&granted.clock);
    let nodes = [
        holding(1, vec![settings(), granted]),
        holding(2, vec![settings(), removed]),
    ];
    let decision = decide(&nodes, node(1)).unwrap();
    assert!(
        decision.differences.refused.is_empty(),
        "{}",
        decision.differences
    );
}

fn switched(user_id: UserId, seed: u8, value: Option<&str>) -> AdminDocumentState {
    let mut state = AdminDocumentState::new(AdminDocumentTarget::User { user_id });
    let key = DEACTIVATED_ATTRIBUTE.to_string();
    let op = match value.map(str::to_string) {
        Some(value) => AdminDocumentOperation::UserAttributeSet { key, value },
        None => AdminDocumentOperation::UserAttributeRemoved { key },
    };
    change(&mut state, seed, op);
    state
}

// The old release showed such an account as active on every node, so nothing differs between them.
#[test]
fn lists_disabled_account() {
    let user_id = user(7);
    let states = [
        switched(user_id, 1, Some("true")),
        switched(user_id, 2, None),
    ];
    let old = AdminDocumentState::joined(&states).unwrap();
    let mut settled = old.clone();
    let (key, value) = (DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());
    let set = AdminDocumentOperation::UserAttributeSet { key, value };
    change(&mut settled, 2, set);
    let nodes = [
        holding(1, vec![settings(), old.clone()]),
        holding(2, vec![settings(), settled]),
    ];
    // A node that lacks the account took it for an active one.
    let off = switched(user_id, 1, Some("true"));
    let lacks = [
        holding(1, vec![settings(), off]),
        holding(2, vec![settings()]),
    ];
    let list = decide(&lacks, node(1)).unwrap().differences.to_string();
    let told = format!("gets switched off on node {}", node(2));
    assert!(list.contains(&told), "{list}");
    // Another node has settled it already.
    let list = decide(&nodes, node(1)).unwrap().differences.to_string();
    let told = format!(
        "that the account is switched off counts for all. node {} had",
        node(1)
    );
    assert!(list.contains(&told), "{list}");
    let nodes = [1, 2].map(|seed| holding(seed, vec![settings(), old.clone()]));
    let decision = decide(&nodes, node(1)).unwrap();
    let list = decision.differences.to_string();
    assert!(
        list.contains(&format!(
            "user {user_id}: that the account is switched off counts"
        )),
        "{list}"
    );
}

// One node hands the realm over to an account that another node switches off meanwhile.
#[test]
fn keeps_active_administrator() {
    let roles = RealmAuthorizationDocument::default_realm_doc(REALM).roles;
    let role = roles.into_values().next().unwrap();
    let role_id = role.role_id;
    let target = AdminDocumentTarget::Realm { realm_id: REALM };
    let mut before = AdminDocumentState::new(target);
    let role = AdminRoleDefinition::from(&role);
    change(
        &mut before,
        1,
        AdminDocumentOperation::RealmRoleCreated { role },
    );
    let add = |user_id| AdminDocumentOperation::RealmAssignmentAdded { role_id, user_id };
    change(&mut before, 1, add(user(1)));
    let mut given = before.clone();
    change(&mut given, 1, add(user(2)));
    let user_id = user(1);
    let remove = AdminDocumentOperation::RealmAssignmentRemoved { role_id, user_id };
    change(&mut given, 1, remove);
    let off = switched(user(2), 2, Some("true"));
    let nodes = |before: &AdminDocumentState| {
        let other = vec![settings(), before.clone(), off.clone()];
        [
            holding(1, vec![settings(), given.clone()]),
            holding(2, other),
        ]
    };
    let error = decide(&nodes(&before), node(1)).err().unwrap().to_string();
    assert!(
        error.contains("no administrator with an active account"),
        "{error}"
    );
    // The first node still had that account active. Where all have it off, nothing changes.
    let mut split = nodes(&given);
    assert!(decide(&split, node(1)).is_err());
    split[0].states.push(off.clone());
    decide(&split, node(1)).unwrap();
    // If one node alone holds the account, only its word counts.
    let held_by = |holder: u8| {
        [1, 2].map(|seed| {
            let mut states = vec![placed_settings(Some(1), Vec::new()), given.clone()];
            states.extend((seed == holder).then(|| off.clone()));
            holding(seed, states)
        })
    };
    let decided = [1, 2].map(|holder| decide(&held_by(holder), node(1)).is_ok());
    assert_ne!(decided[0], decided[1]);
}

// One node removes a role while another one gives it to a user. The role goes, and the list promises
// it to nobody.
#[test]
fn removed_role_goes() {
    let (mut base, _) = members();
    let roles = GroupAuthorizationDocument::default_group_doc(user(1), REALM, group()).roles;
    let role = roles
        .into_values()
        .find(|role| role.name == "viewer")
        .unwrap();
    let (role_id, user_id) = (role.role_id, user(7));
    let role = AdminRoleDefinition::from(&role);
    change(
        &mut base,
        1,
        AdminDocumentOperation::GroupRoleCreated { role },
    );
    let mut granted = base.clone();
    let grant = AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id };
    change(&mut granted, 1, grant);
    change(
        &mut base,
        2,
        AdminDocumentOperation::GroupRoleRemoved { role_id },
    );
    let nodes = [
        holding(1, vec![settings(), granted]),
        holding(2, vec![settings(), base]),
    ];
    let list = decide(&nodes, node(1)).unwrap().differences;
    let [entry] = &list.others[..] else {
        panic!("{list}");
    };
    let told = format!("the role {role_id} goes for all. node {} had", node(1));
    assert!(entry.contains(&told), "{entry}");
}

// Two changes show and hide a part of a profile. It is hidden, and the list says so. Two names leave
// the account without one.
#[test]
fn tells_hidden_profile() {
    let shown = |seed, value: &str| {
        let mut state = AdminDocumentState::new(AdminDocumentTarget::User { user_id: user(7) });
        let key = "profile.visibility.email".to_string();
        let name = format!("name {seed}");
        let value = value.to_string();
        change(
            &mut state,
            seed,
            AdminDocumentOperation::UserAttributeSet { key, value },
        );
        change(
            &mut state,
            seed,
            AdminDocumentOperation::UserNameSet { name },
        );
        holding(seed, vec![settings(), state])
    };
    let nodes = [shown(1, "public"), shown(2, "private")];
    let list = decide(&nodes, node(1)).unwrap().differences.to_string();
    let hidden = format!(
        "profile.visibility.email` counts for all. node {} had",
        node(1)
    );
    assert!(list.contains(&hidden), "{list}");
    assert!(list.contains("`user.name` goes for all"), "{list}");
}

// Only one node heard that a group was deleted. That is one line, and not one for each value.
#[test]
fn tells_deleted_group() {
    let (state, _) = members();
    let mut deleted = state.clone();
    let plan = GroupDeletePlan {
        request_id: Ulid::from_parts(6, 6),
        group_id: group(),
        realm_id: REALM,
        owner: user(1),
        requested_by: user(1),
        coordinator: node(2),
        nodes: [node(1), node(2)].into(),
    };
    let record = GroupDeleteRecord {
        plan,
        phase: GroupDeletePhase::Deleted,
        deleted_by: Some(user(1)),
        event: None,
    };
    let version = AdminAttributeVersion {
        value: Some(serde_json::to_string(&record).unwrap()),
        dot: AdminDocumentDot {
            event_id: Ulid::from_parts(9, 9),
            origin_node_id: node(2),
            origin_seq: 1,
        },
    };
    let path = GROUP_DELETED_PATH.to_string();
    deleted.user_subject_ids.insert(path, version);
    let nodes = [
        holding(1, vec![settings(), state]),
        holding(2, vec![settings(), deleted]),
    ];
    let list = decide(&nodes, node(1)).unwrap().differences;
    let [entry] = &list.others[..] else {
        panic!("{list}");
    };
    let told = format!("its deletion counts for all. node {} had", node(1));
    assert!(entry.contains(&told), "{entry}");
}

// Two nodes gave a group different owners. The list names the one that counts.
#[test]
fn names_new_owner() {
    let nodes = [1, 2].map(|seed| {
        let mut state = AdminDocumentState::new(AdminDocumentTarget::Group { group_id: group() });
        let created = AdminDocumentOperation::GroupCreated {
            realm_id: REALM,
            display_name: "readers".to_string(),
            owner: user(seed),
        };
        change(&mut state, seed, created);
        holding(seed, vec![settings(), state])
    });
    let decision = decide(&nodes, node(1)).unwrap();
    let list = decision.differences.to_string();
    let named = format!("user {} as its owner counts for all", user(2));
    assert!(list.contains(&named), "{list}");
}

// Nobody ends a placement change that the old release left open.
#[test]
fn refuses_unfinished_changes() {
    let plan = TransitionPlan {
        transition_id: Ulid::from_bytes([6; 16]),
        strategy_id: STRATEGY,
        buckets: vec![BucketPlan {
            bucket: 0,
            old_holders: vec![node(1)],
            target_holders: vec![node(2)],
            predecessor_epoch: 1,
        }],
        target_map_epoch: 1,
        limits: TransitionLimits::default(),
        created_by: node(1),
        created_at_ms: 1,
    };
    let mut moving = settings();
    let started = AdminDocumentOperation::ConfigTransitionStarted { plan };
    change(&mut moving, 1, started);
    let nodes = [1, 2].map(|seed| holding(seed, vec![moving.clone()]));
    let error = decide(&nodes, node(1)).err().unwrap().to_string();
    assert!(
        error.contains("an unfinished change of the placement"),
        "{error}"
    );
}

// Two nodes may have changed one setting side by side. The later value counts, with a line.
#[test]
fn decides_other_settings() {
    let nodes = [1, 2].map(|seed| {
        let mut state = settings();
        let description = format!("realm of node {seed}");
        let set = AdminDocumentOperation::ConfigDescriptionSet { description };
        change(&mut state, seed, set);
        let strategy_id = Ulid::from_bytes([seed; 16]);
        let set = AdminDocumentOperation::JobFamilySet { strategy_id };
        change(&mut state, seed, set);
        let strategy = PlacementStrategy {
            strategy_id: Ulid::from_bytes([9; 16]),
            name: format!("strategy of node {seed}"),
            replica_count: None,
            distinct_locations: false,
            affinity: Vec::new(),
            shard_count: 4,
        };
        let set = AdminDocumentOperation::PlacementStrategyUpserted { strategy };
        change(&mut state, seed, set);
        holding(seed, vec![state])
    });
    let decision = decide(&nodes, node(1)).unwrap();
    let config = decision.states.iter().find_map(whole_config).unwrap();
    assert_eq!(config.description, "realm of node 2");
    assert_eq!(config.family_strategy_id, Ulid::from_bytes([2; 16]));
    // A strategy with two definitions counts nowhere, as in the old release.
    let strategy_id = Ulid::from_bytes([9; 16]);
    assert!(config.strategy(&strategy_id).is_none());
    let list = decision.differences.to_string();
    let told = format!("strategies.{strategy_id}` goes for all");
    assert!(list.contains(&told), "{list}");
    assert_eq!(decision.differences.added.len(), 2);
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
    let decision = decide(&nodes, node(1)).unwrap();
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
    let decision = decide(&nodes, node(1)).unwrap();
    assert!(decision.differences.lost[0].contains("may have had no effect"));
}
