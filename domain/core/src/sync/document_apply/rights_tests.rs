//! Gives random changes of rights to several nodes in random causal orders and compares every node
//! with a plain reading of the rules over the events it has seen.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use ulid::Ulid;

use super::admin::AdminOperationPlan;
use super::fixtures::realm;
use super::plan_tests::{Stored, run};
use super::validate::{CheckedPlan, ValidateAdminPlan};
use super::waiting::RefusedPlan;
use crate::admin_documents::{
    AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
    AdminRoleDefinition,
};
use crate::document::DocumentTarget;
use crate::reducer::{AdminDocumentState, decode_reducer_state};
use crate::storage_entries::{reducer_state_entry, reducer_state_key};
use crate::structs::identity::auth::{Actor, Permission, Role};
use crate::structs::identity::group::GroupAuthorizationDocument;
use crate::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
};
use crate::structs::placement::record::PlacementRef;
use crate::types::RoleId;
use crate::user::id::UserId;

/// The last node makes changes without asking whether their author may.
const NODES: usize = 4;
const HONEST: usize = NODES - 1;
const USERS: u8 = 5;
/// The user who owns the group; only its creation is theirs.
const OWNER: u8 = 9;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    Grant(bool, u8),
    Remove(bool, u8),
    CreateRole,
    /// Removes the manager role, or tries to remove the administrator role.
    RemoveRole(bool),
}

#[derive(Clone, Debug)]
enum Turn {
    Make {
        node: usize,
        author: u8,
        change: Change,
    },
    /// Gives a node one more event; a lost one leaves no trace and comes again.
    Give {
        node: usize,
        pick: usize,
        lost: bool,
    },
    Repeat {
        node: usize,
        pick: usize,
    },
}

fn change() -> impl Strategy<Value = Change> {
    let role = || prop::bool::weighted(0.75);
    prop_oneof![
        4 => (role(), 0..USERS).prop_map(|(admin, user)| Change::Grant(admin, user)),
        5 => (role(), 0..USERS).prop_map(|(admin, user)| Change::Remove(admin, user)),
        1 => Just(Change::CreateRole),
        1 => prop::bool::ANY.prop_map(Change::RemoveRole),
    ]
}

fn turns() -> impl Strategy<Value = Vec<Turn>> {
    let turn = prop_oneof![
        3 => (0..NODES, 0..USERS, change())
            .prop_map(|(node, author, change)| Turn::Make { node, author, change }),
        4 => (0..NODES, any::<usize>(), prop::bool::weighted(0.2))
            .prop_map(|(node, pick, lost)| Turn::Give { node, pick, lost }),
        1 => (0..HONEST, any::<usize>()).prop_map(|(node, pick)| Turn::Repeat { node, pick }),
    ];
    prop::collection::vec(turn, 8..40)
}

/// One event, and whether the rules count it.
struct Sent {
    event: AdminDocumentEvent,
    author: u8,
    change: Option<Change>,
    counts: bool,
}

struct World {
    target: DocumentTarget,
    sent: Vec<Sent>,
    nodes: Vec<(Stored, BTreeSet<usize>)>,
    skew: Vec<u64>,
}

fn user(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed + 1; 16]), realm())
}

fn secret(node: usize) -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[node as u8 + 20; 32])
}

fn placement(target: &DocumentTarget) -> PlacementRef {
    match target {
        DocumentTarget::GroupAuthorization { .. } => PlacementRef {
            strategy_id: Ulid::from_parts(4, 4),
            shard: 0,
        },
        _ => PlacementRef::NIL,
    }
}

impl World {
    fn new(target: DocumentTarget, skew: Vec<u64>) -> Self {
        let mut config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
        for node in 0..NODES {
            config.ensure_node(secret(node).public(), RealmNodeKind::Management);
        }
        let actor = Actor {
            node_id: secret(0).public(),
            user_id: UserId::nil(realm()),
            realm_id: realm(),
        };
        let row = |target: &DocumentTarget, bytes: Vec<u8>| {
            let row = (target.storage_keyspace(), target.storage_key());
            (row, bytes.into())
        };
        let auth = RealmAuthorizationDocument::default_realm_doc(realm());
        let auth_target = DocumentTarget::RealmAuthorization { realm_id: realm() };
        let config_target = DocumentTarget::RealmConfig { realm_id: realm() };
        let rows = Stored::from([
            row(&config_target, config.to_bytes(&actor).unwrap()),
            row(&auth_target, auth.to_bytes(&actor).unwrap()),
        ]);
        let mut world = Self {
            target,
            sent: Vec::new(),
            nodes: vec![(rows, BTreeSet::new()); NODES],
            skew,
        };
        world.begin();
        world
    }

    /// Creates the group with two administrators who do not own it, or the realm without one.
    fn begin(&mut self) {
        let admin = self.definition(true);
        let role_id = admin.role_id;
        let ops = match &self.target {
            DocumentTarget::GroupAuthorization { .. } => {
                let user_id = user(OWNER);
                let assign = |seed| AdminDocumentOperation::GroupAssignmentAdded {
                    role_id,
                    user_id: user(seed),
                };
                vec![
                    AdminDocumentOperation::GroupCreated {
                        realm_id: realm(),
                        display_name: "group".to_string(),
                        owner: user_id,
                    },
                    AdminDocumentOperation::GroupRoleCreated { role: admin },
                    assign(0),
                    assign(1),
                ]
            }
            _ => vec![AdminDocumentOperation::RealmRoleCreated { role: admin }],
        };
        for (index, op) in ops.into_iter().enumerate() {
            let event = self.event(0, OWNER, op);
            let change = (index >= 2).then(|| Change::Grant(true, index as u8 - 2));
            let author = OWNER;
            let counts = true;
            self.sent.push(Sent {
                event,
                author,
                change,
                counts,
            });
            for node in 0..NODES {
                assert!(self.give(node, index, false), "the start counts");
            }
        }
    }

    fn admin_target(&self) -> AdminDocumentTarget {
        match &self.target {
            DocumentTarget::GroupAuthorization { group_id } => AdminDocumentTarget::Group {
                group_id: *group_id,
            },
            _ => AdminDocumentTarget::Realm { realm_id: realm() },
        }
    }

    fn definition(&self, admin: bool) -> AdminRoleDefinition {
        let (first, manages) = match &self.target {
            DocumentTarget::GroupAuthorization { group_id } => {
                let document =
                    GroupAuthorizationDocument::default_group_doc(user(OWNER), realm(), *group_id);
                let first = document
                    .roles
                    .into_values()
                    .find(|role| role.name == "admin");
                (first, format!("/{}/g/{group_id}/admin/users/**", realm()))
            }
            _ => {
                let document = RealmAuthorizationDocument::default_realm_doc(realm());
                let first = document.roles.into_values().next();
                (first, format!("/{}/admin/roles/*", realm()))
            }
        };
        match admin {
            true => AdminRoleDefinition::from(first.unwrap()),
            false => AdminRoleDefinition {
                role_id: Ulid::from_parts(7, 7),
                name: "manager".to_string(),
                permissions: BTreeMap::from([(manages, Permission::WRITE)]),
            },
        }
    }

    fn operation(&self, change: Change) -> AdminDocumentOperation {
        use AdminDocumentOperation as Op;
        let group = matches!(self.target, DocumentTarget::GroupAuthorization { .. });
        let role_id = |admin| self.definition(admin).role_id;
        let assignment = |admin, seed| (role_id(admin), user(seed));
        match change {
            Change::Grant(admin, seed) => {
                let (role_id, user_id) = assignment(admin, seed);
                match group {
                    true => Op::GroupAssignmentAdded { role_id, user_id },
                    false => Op::RealmAssignmentAdded { role_id, user_id },
                }
            }
            Change::Remove(admin, seed) => {
                let (role_id, user_id) = assignment(admin, seed);
                match group {
                    true => Op::GroupAssignmentRemoved { role_id, user_id },
                    false => Op::RealmAssignmentRemoved { role_id, user_id },
                }
            }
            Change::CreateRole if group => Op::GroupRoleCreated {
                role: self.definition(false),
            },
            Change::RemoveRole(admin) if group => Op::GroupRoleRemoved {
                role_id: role_id(admin),
            },
            // A realm role is never removed; another definition of the first one is as bad.
            Change::RemoveRole(true) => Op::RealmRoleCreated {
                role: AdminRoleDefinition {
                    permissions: BTreeMap::new(),
                    ..self.definition(true)
                },
            },
            Change::CreateRole | Change::RemoveRole(false) => Op::RealmRoleCreated {
                role: self.definition(false),
            },
        }
    }

    fn state(&self, node: usize) -> AdminDocumentState {
        let target = self.admin_target();
        let key = (
            crate::keyspaces::DOCUMENT_STATE_KEYSPACE,
            reducer_state_key(&target),
        );
        let stored = self.nodes[node].0.get(&key);
        stored.map_or_else(
            || AdminDocumentState::new(target),
            |bytes| decode_reducer_state(bytes).unwrap(),
        )
    }

    /// The next event of a node with the clock of what it knows.
    fn event(&self, node: usize, author: u8, op: AdminDocumentOperation) -> AdminDocumentEvent {
        let (observed, node_id) = (self.state(node).clock, secret(node).public());
        let minted = self.sent.len() as u64 * 10 + self.skew[node];
        AdminDocumentEvent {
            event_id: Ulid::from_parts(minted + 1, self.sent.len() as u128),
            target: self.admin_target(),
            origin_node_id: node_id,
            origin_seq: observed.sequence_for(&node_id) + 1,
            observed,
            // The realm of these tests never changes, so its documents have no state to name.
            known_clocks: Some(Default::default()),
            actor: Actor {
                node_id,
                user_id: match author {
                    OWNER if matches!(self.target, DocumentTarget::RealmAuthorization { .. }) => {
                        UserId::nil(realm())
                    }
                    author => user(author),
                },
                realm_id: realm(),
            },
            op,
        }
    }

    /// Applies the event `index` at a node as a pass does, and answers whether it was accepted.
    fn give(&mut self, node: usize, index: usize, lost: bool) -> bool {
        let event = self.sent[index].event.clone();
        let placement = placement(&self.target);
        let topic_id = self.target.sync_topic_id(realm(), &placement);
        let origin = (0..NODES).find(|node| secret(*node).public() == event.origin_node_id);
        let signature = secret(origin.unwrap()).sign(&event.signing_bytes(&placement).unwrap());
        let check = ValidateAdminPlan {
            topic_id,
            target: self.target.clone(),
            event: event.clone(),
            realm_id: realm(),
            placement,
            signature,
            ahead: Default::default(),
            cache: None,
        };
        let target = self.target.clone();
        let refusal = RefusedPlan {
            events: vec![event.clone()],
            evidence: Vec::new(),
        };
        let plan = AdminOperationPlan { target, event };
        let checks = vec![check];
        let checked = CheckedPlan {
            checks,
            waited: Vec::new(),
            plan,
        };
        let mut ran = run(checked, &self.nodes[node].0);
        let accepted = ran.output.unwrap().is_ok();
        if !accepted {
            ran.writes = run(refusal, &self.nodes[node].0).writes;
        }
        if !lost {
            let (rows, seen) = &mut self.nodes[node];
            for row in ran.deletes {
                rows.remove(&row);
            }
            rows.extend(
                ran.writes
                    .into_iter()
                    .map(|(space, key, value)| ((space, key), value)),
            );
            seen.insert(index);
        }
        accepted
    }

    fn make(&mut self, node: usize, author: u8, change: Change) {
        let event = self.event(node, author, self.operation(change));
        let known = self.covered(&event.observed);
        let counts = self.may(&known, author, change);
        self.sent.push(Sent {
            event: event.clone(),
            author,
            change: Some(change),
            counts,
        });
        let index = self.sent.len() - 1;
        if node < HONEST {
            let before = self.nodes[node].clone();
            let accepted = self.give(node, index, false);
            assert_eq!(accepted, counts, "{author} makes {change:?} on {node}");
            // An honest node refuses a change without the right and the removal of the last one.
            let kept = matches!(change, Change::Remove(true, user)
                if self.administrators(&self.nodes[node].1) == BTreeSet::from([user]));
            if !accepted || kept {
                self.nodes[node] = before;
                self.sent.pop();
            }
            return;
        }
        let mut state = self.state(node);
        if state.apply(&event).is_err() {
            state.clock.advance(event.origin_node_id, event.origin_seq);
        }
        let (space, key, value) = reducer_state_entry(&state).unwrap();
        self.nodes[node].0.insert((space, key), value);
        self.nodes[node].1.insert(index);
    }

    /// The events a node can get next: it has seen everything their authors had seen.
    fn ready(&self, node: usize) -> Vec<usize> {
        let seen = &self.nodes[node].1;
        (0..self.sent.len())
            .filter(|index| !seen.contains(index))
            .filter(|index| {
                self.covered(&self.sent[*index].event.observed)
                    .is_subset(seen)
            })
            .collect()
    }

    fn covered(&self, clock: &AdminDocumentClock) -> BTreeSet<usize> {
        (0..self.sent.len())
            .filter(|index| clock.observes(&self.sent[*index].event.dot()))
            .collect()
    }

    fn sees(&self, later: usize, earlier: usize) -> bool {
        let (later, earlier) = (&self.sent[later].event, &self.sent[earlier].event);
        later.observed.observes(&earlier.dot())
    }

    /// The counted events among `known` whose change `picks`, and those of them no other replaced.
    fn versions(
        &self,
        known: &BTreeSet<usize>,
        picks: impl Fn(Change) -> bool,
    ) -> (Vec<usize>, Vec<usize>) {
        let all: Vec<usize> = (known.iter().copied())
            .filter(|index| {
                self.sent[*index].counts && self.sent[*index].change.is_some_and(&picks)
            })
            .collect();
        let live = (all.iter().copied())
            .filter(|index| !all.iter().any(|other| self.sees(*other, *index)));
        let live = live.collect();
        (all, live)
    }

    fn assigned(&self, known: &BTreeSet<usize>, admin: bool, user: u8) -> bool {
        let (grant, remove) = (Change::Grant(admin, user), Change::Remove(admin, user));
        let (_, live) = self.versions(known, |change| change == grant || change == remove);
        !live.is_empty() && (live.iter()).all(|index| self.sent[*index].change == Some(grant))
    }

    /// The administrators after the events `known`: who is assigned, or else the one whose removal
    /// is the last.
    fn administrators(&self, known: &BTreeSet<usize>) -> BTreeSet<u8> {
        let users: BTreeSet<u8> = (0..USERS)
            .filter(|user| self.assigned(known, true, *user))
            .collect();
        if !users.is_empty() {
            return users;
        }
        let mut removals = Vec::new();
        for user in 0..USERS {
            let (grant, remove) = (Change::Grant(true, user), Change::Remove(true, user));
            let (all, live) = self.versions(known, |change| change == grant || change == remove);
            let grants = |index: &&usize| self.sent[**index].change == Some(grant);
            for removal in all.iter().filter(|index| !grants(index)) {
                let took = all.iter().filter(grants).any(|grant| {
                    let between =
                        |other: &usize| self.sees(*other, *grant) && self.sees(*removal, *other);
                    self.sees(*removal, *grant) && !all.iter().any(between)
                });
                let beside = live.contains(removal) && live.iter().any(|index| grants(&index));
                if took || beside {
                    removals.push((user, *removal, took));
                }
            }
        }
        let last = (removals.iter())
            .filter(|(_, removal, _)| {
                !(removals.iter()).any(|(_, other, took)| *took && self.sees(*other, *removal))
            })
            .max_by_key(|(_, removal, _)| self.sent[*removal].event.event_id);
        last.map(|(user, ..)| *user).into_iter().collect()
    }

    /// Whether `author` had the right to `change` after the events `known`.
    fn may(&self, known: &BTreeSet<usize>, author: u8, change: Change) -> bool {
        let group = matches!(self.target, DocumentTarget::GroupAuthorization { .. });
        let administrators = self.administrators(known);
        let role = |change| matches!(change, Change::CreateRole | Change::RemoveRole(false));
        let (_, live) = self.versions(known, role);
        let created =
            |index: &usize| !group || self.sent[*index].change == Some(Change::CreateRole);
        let manages =
            !live.is_empty() && live.iter().all(created) && self.assigned(known, false, author);
        match change {
            Change::RemoveRole(true) => false,
            Change::Remove(_, user) if user == author => true,
            Change::Grant(true, user) if !group && administrators.is_empty() => user == author,
            _ if !group && administrators.is_empty() => false,
            Change::CreateRole | Change::RemoveRole(false) if group => {
                administrators.contains(&author)
            }
            _ => administrators.contains(&author) || manages,
        }
    }

    /// The users of the administrator role in the stored document of a node.
    fn stored(&self, node: usize) -> BTreeSet<u8> {
        let row = (self.target.storage_keyspace(), self.target.storage_key());
        let bytes = &self.nodes[node].0[&row];
        let roles = match &self.target {
            DocumentTarget::GroupAuthorization { .. } => {
                GroupAuthorizationDocument::from_bytes(bytes).unwrap().roles
            }
            _ => RealmAuthorizationDocument::from_bytes(bytes).unwrap().roles,
        };
        let role_id: RoleId = self.definition(true).role_id;
        let role: &Role = &roles[&role_id];
        (0..USERS)
            .filter(|seed| role.assigned_users.contains(&user(*seed)))
            .collect()
    }

    fn check(&self, node: usize) {
        let expected = self.administrators(&self.nodes[node].1);
        let made = self
            .sent
            .iter()
            .map(|sent| (sent.author, sent.change, sent.counts));
        let made: Vec<_> = made.collect();
        assert_eq!(self.stored(node), expected, "node {node} after {made:?}");
        let group = matches!(self.target, DocumentTarget::GroupAuthorization { .. });
        assert!(
            !group || !expected.is_empty(),
            "a group keeps an administrator"
        );
    }

    fn play(mut self, turns: Vec<Turn>) {
        let mut claimed = [false; NODES];
        for turn in turns {
            let node = match turn {
                Turn::Make {
                    node,
                    author,
                    change,
                } => {
                    self.make(node, author, change);
                    node
                }
                Turn::Give { node, pick, lost } => {
                    let ready = self.ready(node);
                    if let Some(index) = ready.get(pick % ready.len().max(1)) {
                        self.receive(node, *index, lost);
                    }
                    node
                }
                Turn::Repeat { node, pick } => {
                    let seen: Vec<usize> = self.nodes[node].1.iter().copied().collect();
                    let before = self.nodes[node].0.clone();
                    self.receive(node, seen[pick % seen.len()], false);
                    assert_eq!(
                        self.nodes[node].0, before,
                        "a repeated event changes nothing"
                    );
                    node
                }
            };
            if node < HONEST {
                self.check(node);
                let left = self.stored(node);
                assert!(!claimed[node] || !left.is_empty(), "an administrator stays");
                claimed[node] = !left.is_empty();
            }
        }
        for node in 0..HONEST {
            while let Some(index) = self.ready(node).get(node).or(self.ready(node).last()) {
                self.receive(node, *index, false);
            }
            assert_eq!(self.nodes[node].1.len(), self.sent.len());
            self.check(node);
            assert_eq!(self.nodes[node].0, self.nodes[0].0, "node {node} agrees");
        }
    }

    /// Gives an event to a node; an honest one decides as the rules say.
    fn receive(&mut self, node: usize, index: usize, lost: bool) {
        let accepted = self.give(node, index, lost);
        if node < HONEST {
            let Sent { change, author, .. } = &self.sent[index];
            let counts = self.sent[index].counts;
            assert_eq!(accepted, counts, "{author} made {change:?}");
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    // Whatever order the nodes see the changes in, they count the same ones, keep an administrator
    // and end with the same rows.
    #[test]
    fn group_nodes_agree(turns in turns(), skew in prop::collection::vec(0u64..200, NODES)) {
        let group_id = Ulid::from_parts(5, 5);
        World::new(DocumentTarget::GroupAuthorization { group_id }, skew).play(turns);
    }

    // The same for a realm, where the first administrators claim the role.
    #[test]
    fn realm_nodes_agree(turns in turns(), skew in prop::collection::vec(0u64..200, NODES)) {
        World::new(DocumentTarget::RealmAuthorization { realm_id: realm() }, skew).play(turns);
    }
}
