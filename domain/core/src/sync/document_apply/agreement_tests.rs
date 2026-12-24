//! Gives the changes of four admin documents to every node in random orders and compares the nodes
//! with a plain reading of the rules. One node is dishonest and names old, future or no events.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use proptest::prelude::*;
use ulid::Ulid;

use super::event_rules::{
    Change, NODES, Rules, SUBJECTS, Sent, Subject, document, group, node_change, operation, public,
    role_id, secret, target, user,
};
use super::fixtures::{realm, signer};
use super::passes::PassNode;
use super::plan_tests::Stored;
use super::waiting::WaitingEvent;
use crate::admin_documents::{
    AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
    AdminRoleDefinition, KnownClocks,
};
use crate::document::{BatchEvent, DocumentEvent};
use crate::join_request::{JoinDecision, JoinDecisionKind, JoinRequest};
use crate::keyspaces::{
    ADMIN_WAITING_KEYSPACE, APPLIED_OPS_KEYSPACE, DOCUMENT_CONFLICT_KEYSPACE,
    DOCUMENT_STATE_KEYSPACE,
};
use crate::reducer::{AdminDocumentState, decode_reducer_state};
use crate::state_event::StateEvent;
use crate::storage_entries::reducer_state_key;
use crate::structs::identity::auth::Actor;
use crate::structs::identity::group::GroupAuthorizationDocument;
use crate::structs::identity::realm::{
    MetadataReplicationConfig, RealmAuthorizationDocument, RealmConfigDocument,
    RealmDiscoveryConfig,
};
use crate::structs::identity::user::User;
use crate::user::id::UserId;
use crate::user::validation::{DEACTIVATED_ATTRIBUTE, INSTALL_ATTRIBUTE, SERVICE_GROUP_ATTRIBUTE};

/// The first nodes are honest, the last one is not.
const HONEST: usize = NODES - 1;
const DISHONEST: usize = HONEST;
/// The first user owns the group and administers the realm for good.
const USERS: u8 = 4;
/// A number no origin reaches.
const NEVER: u64 = 1_000;

/// What the dishonest node does to the clocks of a change it could make.
#[derive(Clone, Copy, Debug)]
struct Lie {
    /// The honest node whose view it starts from.
    view: usize,
    /// Takes this much off the number of one origin in one of the clocks.
    less: Option<(usize, usize, u64)>,
    /// Names an event of an honest node that comes later or never.
    ahead: Option<(usize, usize, bool)>,
    /// Gives the number a second time, to an event that names one that never comes.
    twice: bool,
    /// Names the known clocks where none belong, or none where they do.
    malformed: bool,
}

#[derive(Clone, Debug)]
enum Turn {
    Make {
        node: usize,
        author: u8,
        change: Change,
    },
    Lie {
        author: u8,
        change: Change,
        lie: Lie,
    },
    /// Some of the events a node lacks arrive, whatever they name; a lost pass moves no cursor.
    Give {
        node: usize,
        picks: Vec<usize>,
        lost: bool,
    },
    /// A backup of an honest node.
    Save(usize),
    /// The node goes on from its last backup, in a new series of numbers.
    Restore(usize),
}

fn change() -> impl Strategy<Value = Change> {
    let kind = prop_oneof![Just(None), Just(Some(true)), Just(Some(false))];
    let ranked = || prop_oneof![Just(Subject::Rights), Just(Subject::Group)];
    let named = || prop_oneof![Just(Subject::Group), Just(Subject::Account)];
    prop_oneof![
        3 => (1..NODES, kind).prop_map(|(node, kind)| Change::Node(node, kind)),
        4 => (ranked(), 1..USERS, prop::bool::weighted(0.6))
            .prop_map(|(subject, user, given)| Change::Role(subject, user, given)),
        4 => (named(), any::<u8>()).prop_map(|(subject, name)| Change::Name(subject, name)),
    ]
}

fn lie() -> impl Strategy<Value = Lie> {
    let clock = || (0..SUBJECTS.len(), 0..NODES);
    let less = prop::option::weighted(0.6, (clock(), 1..6u64));
    let ahead = prop::option::weighted(0.3, (clock(), any::<bool>()));
    let odd = (prop::bool::weighted(0.3), prop::bool::weighted(0.2));
    (0..HONEST, less, ahead, odd).prop_map(|(view, less, ahead, (twice, malformed))| Lie {
        view,
        less: less.map(|((clock, origin), by)| (clock, origin, by)),
        ahead: ahead.map(|((clock, origin), never)| (clock, origin, never)),
        twice,
        malformed,
    })
}

fn turns() -> impl Strategy<Value = Vec<Turn>> {
    let picks = prop::collection::vec(any::<usize>(), 1..6);
    let turn = prop_oneof![
        4 => (0..HONEST, 0..USERS, change())
            .prop_map(|(node, author, change)| Turn::Make { node, author, change }),
        2 => (0..USERS, change(), lie())
            .prop_map(|(author, change, lie)| Turn::Lie { author, change, lie }),
        5 => (0..HONEST, picks, prop::bool::weighted(0.2))
            .prop_map(|(node, picks, lost)| Turn::Give { node, picks, lost }),
        1 => (0..HONEST).prop_map(Turn::Save),
        1 => (0..HONEST).prop_map(Turn::Restore),
    ];
    prop::collection::vec(turn, 10..45)
}

struct World {
    rules: Rules,
    nodes: Vec<(PassNode, BTreeSet<usize>)>,
    saved: Vec<(PassNode, BTreeSet<usize>)>,
    /// The series of each node; a later one may be lower than one before.
    series: [u32; NODES],
}

impl World {
    /// Node 0 founds a realm with all nodes, a group, and a service account of the group.
    fn new() -> Self {
        let mut world = Self {
            rules: Rules::default(),
            nodes: vec![(PassNode::default(), BTreeSet::new()); HONEST],
            saved: Vec::new(),
            series: [0; NODES],
        };
        use AdminDocumentOperation as Op;
        let settings = Op::ConfigSettingsSet {
            metadata_replication: MetadataReplicationConfig::new(1),
            discovery: RealmDiscoveryConfig::Dynamic {
                methods: Vec::new(),
            },
        };
        let role = |subject| match subject {
            Subject::Rights => {
                let roles = RealmAuthorizationDocument::default_realm_doc(realm()).roles;
                AdminRoleDefinition::from(&roles[&role_id(subject)])
            }
            _ => {
                let owner = UserId::nil(realm());
                let document =
                    GroupAuthorizationDocument::default_group_doc(owner, realm(), group());
                AdminRoleDefinition::from(&document.roles[&role_id(subject)])
            }
        };
        let begin = [
            (Subject::Config, node_change(0, Some(true))),
            (Subject::Config, settings),
            (Subject::Config, node_change(1, Some(true))),
            (Subject::Config, node_change(2, Some(false))),
            (Subject::Config, node_change(3, Some(true))),
            (
                Subject::Rights,
                Op::RealmRoleCreated {
                    role: role(Subject::Rights),
                },
            ),
            (
                Subject::Rights,
                operation(Change::Role(Subject::Rights, 0, true)),
            ),
            (
                Subject::Group,
                Op::GroupCreated {
                    realm_id: realm(),
                    display_name: "group".to_string(),
                    owner: user(0),
                },
            ),
            (
                Subject::Group,
                Op::GroupRoleCreated {
                    role: role(Subject::Group),
                },
            ),
            (
                Subject::Group,
                operation(Change::Role(Subject::Group, 0, true)),
            ),
            (
                Subject::Account,
                Op::UserAttributeSet {
                    key: SERVICE_GROUP_ATTRIBUTE.to_string(),
                    value: group().to_string(),
                },
            ),
            (
                Subject::Account,
                operation(Change::Name(Subject::Account, 0)),
            ),
        ];
        for (subject, op) in begin {
            let (own, known) = world.clocks(0, subject);
            let event = world.event(0, 0, subject, op, own, known);
            // The later nodes and the first administrators can change; the rest stays for good.
            let change = match (&event.op, subject) {
                (Op::ConfigNodeEnsured { .. }, _) => {
                    let node = world.rules.sent.len().saturating_sub(1);
                    Some(Change::Node(node, Some(node != 2)))
                }
                (Op::RealmAssignmentAdded { .. }, _) | (Op::GroupAssignmentAdded { .. }, _) => {
                    Some(Change::Role(subject, 0, true))
                }
                _ => None,
            };
            world.send(event, subject, 0, change);
            let index = world.rules.sent.len() - 1;
            assert_eq!(world.rules.sent[index].verdict, Some(true));
            world.give(0, &[index], false);
        }
        world.saved = world.nodes.clone();
        world
    }

    fn state(&self, node: usize, subject: Subject) -> AdminDocumentState {
        let target = target(subject);
        let key = (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target));
        let stored = self.nodes[node].0.rows.get(&key);
        let first = || AdminDocumentState::new(target.clone());
        stored.map_or_else(first, |bytes| decode_reducer_state(bytes).unwrap())
    }

    /// What a node knows for a change of `subject`: the clock of that document, and the others.
    fn clocks(&self, node: usize, subject: Subject) -> (AdminDocumentClock, Option<KnownClocks>) {
        let clock = |subject| self.state(node, subject).clock;
        let known = KnownClocks {
            nodes: self.state(node, Subject::Config).node_clock(),
            rights: match subject {
                Subject::Rights => AdminDocumentClock::default(),
                _ => clock(Subject::Rights),
            },
            group: (subject == Subject::Account).then(|| (group(), clock(Subject::Group))),
        };
        (
            clock(subject),
            (subject != Subject::Config).then_some(known),
        )
    }

    fn event(
        &self,
        node: usize,
        author: u8,
        subject: Subject,
        op: AdminDocumentOperation,
        observed: AdminDocumentClock,
        known_clocks: Option<KnownClocks>,
    ) -> AdminDocumentEvent {
        let node_id = public(node);
        AdminDocumentEvent {
            event_id: Ulid::from_parts(
                self.rules.sent.len() as u64 + 1,
                self.rules.sent.len() as u128,
            ),
            target: target(subject),
            origin_node_id: node_id,
            origin_seq: (observed.next_number(&node_id, self.series[node])).unwrap(),
            observed,
            known_clocks,
            actor: Actor {
                node_id,
                user_id: user(author),
                realm_id: realm(),
            },
            op,
        }
    }

    fn send(
        &mut self,
        event: AdminDocumentEvent,
        subject: Subject,
        author: u8,
        change: Option<Change>,
    ) {
        self.rules.sent.push(Sent {
            event,
            subject,
            author,
            change,
            verdict: None,
        });
        self.rules.decide();
    }

    /// An honest node makes only what its author may.
    fn make(&mut self, node: usize, author: u8, change: Change) {
        let subject = change.subject();
        let (own, known) = self.clocks(node, subject);
        let event = self.event(node, author, subject, operation(change), own, known);
        self.rules.sent.push(Sent {
            event,
            subject,
            author,
            change: Some(change),
            verdict: None,
        });
        let index = self.rules.sent.len() - 1;
        let verdict = self.rules.judged(index, &self.rules.decided());
        match verdict.expect("an honest node names only what it took in") {
            true => {
                self.rules.decide();
                self.give(node, &[index], false);
            }
            false => drop(self.rules.sent.pop()),
        }
    }

    /// The dishonest node makes what it wants and names what it wants.
    fn lie(&mut self, author: u8, change: Change, lie: Lie) {
        let subject = change.subject();
        let (mut own, mut known) = self.clocks(lie.view, subject);
        let made = |sent: &&Sent| {
            sent.subject == subject && sent.event.origin_node_id == public(DISHONEST)
        };
        let last = self.rules.sent.iter().filter(made);
        let last = last.map(|sent| sent.event.origin_seq).max().unwrap_or(0);
        let founded: u64 = 5;
        let mut alter = |clock: usize, origin: usize, to: &dyn Fn(u64) -> u64| {
            let clock = match (clock, known.as_mut()) {
                (0, _) | (_, None) => &mut own,
                (1, Some(known)) => &mut known.nodes,
                (2, Some(known)) => &mut known.rights,
                (_, Some(known)) => match known.group.as_mut() {
                    Some((_, clock)) => clock,
                    None => &mut known.nodes,
                },
            };
            let number = to(clock.sequence_for(public(origin)));
            clock.origins.insert(public(origin).into(), number);
        };
        if let Some((clock, origin, by)) = lie.less {
            // What the realm began with stays named, so the oracle needs no rule for less.
            let least = if origin == 0 { founded } else { 0 };
            alter(clock, origin, &|number| {
                number.saturating_sub(by).max(least.min(number))
            });
        }
        if let Some((clock, origin, never)) = lie.ahead {
            alter(clock, origin, &|number| match never {
                true => number + NEVER,
                false => number + 1,
            });
        }
        for origin in 0..NODES {
            for clock in std::iter::once(&mut own).chain(known.iter_mut().flat_map(clocks_of)) {
                if clock.sequence_for(public(origin)) == 0 {
                    clock.origins.remove(&public(origin).into());
                }
            }
        }
        own.origins.remove(&public(DISHONEST).into());
        if last > 0 {
            own.origins.insert(public(DISHONEST).into(), last);
        }
        // Who founds a realm is first come, first served: a node without a config believes anyone.
        let founds = own.sequence_for(public(0)) == 0;
        if founds && change == Change::Node(DISHONEST, Some(true)) {
            return;
        }
        if lie.malformed {
            let never = lie.ahead.is_some_and(|(.., never)| never);
            let rights = match never {
                true => AdminDocumentClock::default().with_observed(public(0), NEVER),
                false => self.state(lie.view, Subject::Rights).clock,
            };
            known = known.is_none().then(|| KnownClocks {
                rights,
                ..KnownClocks::default()
            });
        }
        let op = operation(change);
        let event = self.event(
            DISHONEST,
            author,
            subject,
            op.clone(),
            own.clone(),
            known.clone(),
        );
        self.send(event, subject, author, Some(change));
        if lie.twice {
            own.origins.insert(public(0).into(), NEVER);
            let event = self.event(DISHONEST, author, subject, op, own, known);
            self.send(event, subject, author, Some(change));
        }
    }

    /// An event as it comes in its topic.
    fn arrival(&self, index: usize) -> (irokle::TopicId, BatchEvent) {
        let sent = &self.rules.sent[index];
        let (target, placement) = document(sent.subject);
        let topic = target.sync_topic_id(realm(), &placement);
        let origin = sent.event.origin_node_id;
        let key = (0..NODES).map(secret).find(|key| key.public() == origin);
        let bytes = sent.event.signing_bytes(&placement).unwrap();
        let event = BatchEvent {
            event: DocumentEvent::AdminOperation {
                target,
                event: Box::new(sent.event.clone()),
                placement,
                origin_signature: key.unwrap().sign(&bytes),
            },
            actor: irokle::actor_id_for(topic, irokle::PeerId::from_bytes(*origin.as_bytes())),
            actor_seq: index as u64 + 1,
            position: 0,
            // Who brings an event says nothing about it.
            publisher_allowed: index % 2 == 0,
        };
        (topic, event)
    }

    /// Lets events arrive at a node, which then runs a pass.
    fn give(&mut self, node: usize, indexes: &[usize], lost: bool) {
        for index in indexes {
            let (topic, event) = self.arrival(*index);
            self.nodes[node]
                .0
                .topics
                .entry(topic)
                .or_default()
                .push(event);
            self.nodes[node].1.insert(*index);
        }
        let cursors = |rows: &Stored| -> Stored {
            let cursors = rows
                .iter()
                .filter(|((space, _), _)| *space == APPLIED_OPS_KEYSPACE);
            cursors
                .map(|(row, value)| (row.clone(), value.clone()))
                .collect()
        };
        let before = cursors(&self.nodes[node].0.rows);
        let result = self.nodes[node].0.pass();
        assert!(result.failed.is_none(), "{:?}", result.failed);
        if lost {
            let rows = &mut self.nodes[node].0.rows;
            rows.retain(|(space, _), _| *space != APPLIED_OPS_KEYSPACE);
            rows.extend(before);
        }
        self.check(node);
    }

    /// A node counts exactly what the rules count of the events it has all named ones of, and keeps
    /// exactly the others waiting.
    fn check(&self, node: usize) {
        let (stored, arrived) = &self.nodes[node];
        let (counted, waiting) = self.rules.expected(arrived);
        let waits = stored
            .rows
            .iter()
            .filter(|((space, _), _)| *space == ADMIN_WAITING_KEYSPACE);
        let waits = waits.map(|(_, row)| WaitingEvent::from_bytes(row).unwrap().event.event_id());
        let ids = |indexes: BTreeSet<usize>| -> BTreeSet<Ulid> {
            (indexes
                .into_iter()
                .map(|index| self.rules.sent[index].event.event_id))
            .collect()
        };
        assert_eq!(
            waits.collect::<BTreeSet<_>>(),
            ids(waiting),
            "node {node} waits"
        );
        let applied = SUBJECTS.map(|subject| self.state(node, subject).applied_event_ids);
        let applied: BTreeSet<Ulid> = applied.into_iter().flatten().collect();
        assert_eq!(applied, ids(counted), "node {node} counts");
    }

    fn play(mut self, turns: Vec<Turn>) {
        for turn in turns {
            match turn {
                Turn::Make {
                    node,
                    author,
                    change,
                } => self.make(node, author, change),
                Turn::Lie {
                    author,
                    change,
                    lie,
                } => self.lie(author, change, lie),
                Turn::Save(node) => self.saved[node] = self.nodes[node].clone(),
                Turn::Restore(node) => {
                    self.nodes[node] = self.saved[node].clone();
                    self.series[node] = self.series[node].wrapping_sub(1);
                }
                Turn::Give { node, picks, lost } => {
                    let mut chosen = Vec::new();
                    for pick in picks {
                        let missing = (0..self.rules.sent.len())
                            .filter(|index| !self.nodes[node].1.contains(index))
                            .filter(|index| !chosen.contains(index));
                        let missing: Vec<usize> = missing.collect();
                        chosen.extend(missing.get(pick % missing.len().max(1)));
                    }
                    self.give(node, &chosen, lost);
                }
            }
        }
        self.join();
        self.check_joined();
        // At the end every node gets the rest, each in another order.
        for node in 0..self.nodes.len() {
            let missing =
                (0..self.rules.sent.len()).filter(|index| !self.nodes[node].1.contains(index));
            let mut missing: Vec<usize> = missing.collect();
            match node {
                0 => {}
                1 => missing.reverse(),
                _ => missing.sort_by_key(|index| (index % 3, *index)),
            }
            self.give(node, &missing, false);
        }
        for sent in &self.rules.sent {
            let honest = sent.event.origin_node_id != public(DISHONEST);
            assert!(
                !honest || sent.verdict == Some(true),
                "an honest change counts"
            );
        }
        for node in 1..self.nodes.len() {
            assert_eq!(self.agreed(node), self.agreed(0), "node {node} agrees");
        }
    }

    /// The states of all nodes joined say what one node says that took in all their events.
    fn check_joined(&mut self) {
        let taken = |(_, arrived): &(PassNode, BTreeSet<usize>)| {
            let (_, waiting) = self.rules.expected(arrived);
            arrived.difference(&waiting).copied().collect::<Vec<_>>()
        };
        let taken: BTreeSet<usize> = self.nodes.iter().flat_map(taken).collect();
        let nodes = self.nodes.len();
        let joined = SUBJECTS.map(|subject| {
            let states = (0..nodes).map(|node| self.state(node, subject));
            let mut states: Vec<_> = states.collect();
            let joined = AdminDocumentState::joined(&states);
            for _ in 0..nodes {
                states.rotate_left(1);
                assert_eq!(AdminDocumentState::joined(&states), joined, "any order");
            }
            joined
        });
        self.nodes.push(Default::default());
        self.give(nodes, &Vec::from_iter(taken), false);
        for (subject, joined) in SUBJECTS.into_iter().zip(joined) {
            assert_eq!(joined, Some(self.state(nodes, subject)), "{subject:?}");
        }
        self.nodes.pop();
    }

    /// The documents as node 0 has them now, signed with the realm key, each as it comes in its topic.
    fn signed_states(&self) -> Vec<(irokle::TopicId, BatchEvent)> {
        let states = SUBJECTS.iter().rev().map(|subject| {
            let (target, placement) = document(*subject);
            let state = StateEvent {
                event_id: Ulid::from_parts(9, *subject as u128),
                realm_id: realm(),
                cut: 1,
                state: self.state(0, *subject),
            };
            let state = Box::new(state.sign(&signer()).unwrap());
            let topic = target.sync_topic_id(realm(), &placement);
            let event = BatchEvent {
                event: DocumentEvent::AdminState {
                    target,
                    state,
                    placement,
                },
                actor: irokle::ActorId::from_bytes([3; 32]),
                actor_seq: 1,
                position: 0,
                publisher_allowed: false,
            };
            (topic, event)
        });
        states.collect()
    }

    /// A new node gets the documents as node 0 has them now, signed with the realm key, but not the
    /// events that led to them. What node 0 did not take in yet comes before and after.
    fn join(&mut self) {
        // Of two names given side by side the state says none, so node 0 decides before it signs.
        if self.state(0, Subject::Group).undecided().is_some() {
            self.make(0, 0, Change::Name(Subject::Group, 0));
        }
        let (first, arrived) = &self.nodes[0];
        let (_, waiting) = self.rules.expected(arrived);
        let taken: BTreeSet<usize> = arrived.difference(&waiting).copied().collect();
        let mut joining = PassNode::default();
        let states = self.signed_states();
        assert!(!first.rows.is_empty());
        self.nodes.push((PassNode::default(), taken.clone()));
        let node = self.nodes.len() - 1;
        let early =
            (0..self.rules.sent.len()).filter(|index| !taken.contains(index) && index % 2 == 0);
        for index in early.collect::<Vec<_>>() {
            let event = self.arrival(index);
            joining.topics.entry(event.0).or_default().push(event.1);
            self.nodes[node].1.insert(index);
        }
        let result = joining.pass();
        assert!(result.targets.is_empty(), "without a state nothing counts");
        for (topic, event) in states {
            joining.topics.entry(topic).or_default().push(event);
            joining.pass();
        }
        self.nodes[node].0 = joining;
        self.check(node);
    }

    /// All that the four documents say on a node.
    fn agreed(&self, node: usize) -> Documents {
        let rows = &self.nodes[node].0.rows;
        let bytes = |subject| {
            let (target, _) = document(subject);
            rows.get(&(target.storage_keyspace(), target.storage_key()))
                .unwrap()
        };
        let states = rows.iter().filter(|((space, _), _)| {
            [DOCUMENT_STATE_KEYSPACE, DOCUMENT_CONFLICT_KEYSPACE].contains(space)
        });
        // The config lists its nodes in the order in which a node heard of them.
        let mut config = RealmConfigDocument::from_bytes(bytes(Subject::Config)).unwrap();
        config
            .nodes
            .sort_by(|one, other| one.node_id.cmp(&other.node_id));
        Documents {
            states: states
                .map(|(row, value)| (row.clone(), value.clone()))
                .collect(),
            config,
            rights: RealmAuthorizationDocument::from_bytes(bytes(Subject::Rights)).unwrap(),
            group: GroupAuthorizationDocument::from_bytes(bytes(Subject::Group)).unwrap(),
            account: User::from_bytes(bytes(Subject::Account)).unwrap(),
        }
    }
}

#[derive(Debug, PartialEq)]
struct Documents {
    states: Stored,
    config: RealmConfigDocument,
    rights: RealmAuthorizationDocument,
    group: GroupAuthorizationDocument,
    account: User,
}

fn clocks_of(known: &mut KnownClocks) -> impl Iterator<Item = &mut AdminDocumentClock> {
    let group = known.group.iter_mut().map(|(_, clock)| clock);
    [&mut known.nodes, &mut known.rights]
        .into_iter()
        .chain(group)
}

// A change counts by the right its author held, also where that right is gone by now.
#[test]
fn earlier_right_counts() {
    let mut world = World::new();
    world.make(0, 0, Change::Role(Subject::Rights, 1, true));
    let all: Vec<usize> = (0..world.rules.sent.len()).collect();
    world.give(1, &all, false);
    world.make(1, 1, Change::Name(Subject::Group, 7));
    let renamed = world.rules.sent.len() - 1;
    world.make(0, 0, Change::Role(Subject::Rights, 1, false));
    world.give(0, &[renamed], false);
    let name = world.state(0, Subject::Group).materialized_group_name();
    assert_eq!(name.as_deref(), Some("group 7"));
}

// The owner of a group is nobody for who had not heard of its creation.
#[test]
fn unseen_group_refused() {
    let mut world = World::new();
    let (_, known) = world.clocks(0, Subject::Group);
    let change = Change::Name(Subject::Group, 7);
    let none = AdminDocumentClock::default();
    let event = world.event(DISHONEST, 0, Subject::Group, operation(change), none, known);
    world.send(event, Subject::Group, 0, Some(change));
    let renamed = world.rules.sent.len() - 1;
    world.give(0, &[renamed], false);
    assert_eq!(world.rules.sent[renamed].verdict, Some(false));
}

// A node that stops after it stored the state of a document, but before it released what waited for
// it, does that after its start.
#[test]
fn stopped_state_releases() {
    let mut world = World::new();
    let mut node = PassNode::default();
    for (topic, event) in world.signed_states() {
        node.topics.entry(topic).or_default().push(event);
    }
    node.pass();
    world.make(0, 0, Change::Name(Subject::Group, 7));
    let (topic, renamed) = world.arrival(world.rules.sent.len() - 1);
    let mut waiting = PassNode::default();
    waiting.topics.entry(topic).or_default().push(renamed);
    waiting.pass();

    let of_space = |rows: &Stored, wanted| -> Stored {
        let rows = rows.iter().filter(|((space, _), _)| *space == wanted);
        rows.map(|(row, value)| (row.clone(), value.clone()))
            .collect()
    };
    let waits = of_space(&waiting.rows, ADMIN_WAITING_KEYSPACE);
    assert_eq!(waits.len(), 1);
    node.rows.extend(waits);
    node.rows
        .retain(|(space, _), _| *space != APPLIED_OPS_KEYSPACE);
    node.pass();
    assert!(of_space(&node.rows, ADMIN_WAITING_KEYSPACE).is_empty());
    world.nodes.push((node, BTreeSet::new()));
    let state = world.state(world.nodes.len() - 1, Subject::Group);
    assert_eq!(state.materialized_group_name().as_deref(), Some("group 7"));
}

/// Gives node 1 everything but the account, and the first two users the group.
fn without_account() -> World {
    let mut world = World::new();
    world.make(0, 0, Change::Role(Subject::Group, 1, true));
    let known = (0..world.rules.sent.len())
        .filter(|index| world.rules.sent[*index].subject != Subject::Account);
    world.give(1, &known.collect::<Vec<_>>(), false);
    world
}

/// Lets a user who administers only the group change its account on a node, which takes that in.
fn manage(world: &mut World, node: usize, op: AdminDocumentOperation) -> usize {
    let (own, known) = world.clocks(node, Subject::Account);
    let event = world.event(node, 1, Subject::Account, op, own, known);
    world.send(event, Subject::Account, 1, None);
    let index = world.rules.sent.len() - 1;
    world.give(node, &[index], false);
    index
}

// Two nodes create one service account before they hear of each other. Both creations count
// everywhere, and so does what each of them does with the account before and after.
#[test]
fn twice_created_agrees() {
    let set = |key: &str, value: String| AdminDocumentOperation::UserAttributeSet {
        key: key.to_string(),
        value,
    };
    let off = |since: u64| set(DEACTIVATED_ATTRIBUTE, since.to_string());
    let on = || AdminDocumentOperation::UserAttributeRemoved {
        key: DEACTIVATED_ATTRIBUTE.to_string(),
    };
    let mut world = without_account();
    let marker = || set(INSTALL_ATTRIBUTE, "install".to_string());
    let create = set(SERVICE_GROUP_ATTRIBUTE, group().to_string());
    let second = [create, marker(), off(5), on()];
    let second = second.map(|op| manage(&mut world, 1, op));
    let first = [marker(), off(7)].map(|op| manage(&mut world, 0, op));
    world.give(0, &second, false);
    let missing = |world: &World, node: usize| -> Vec<usize> {
        let all = 0..world.rules.sent.len();
        all.filter(|index| !world.nodes[node].1.contains(index))
            .collect()
    };
    let rest = missing(&world, 1);
    assert!(rest.ends_with(&first));
    world.give(1, &rest, false);
    // A third node hears of the second creation first.
    let mut late = missing(&world, 2);
    let account = |index: &usize| world.rules.sent[*index].subject == Subject::Account;
    late.sort_by_key(|index| account(index) && !second.contains(index));
    world.give(2, &late, false);
    for node in [1, 2] {
        assert_eq!(world.agreed(node), world.agreed(0), "node {node} agrees");
    }
    assert_eq!(world.agreed(0).account.service_group(), Some(group()));
    let last = manage(&mut world, 1, on());
    for node in [0, 2] {
        world.give(node, &[last], false);
        assert_eq!(world.agreed(node), world.agreed(1), "node {node} agrees");
    }
}

/// Lets a node that names what it wants make `op`, which counts or not.
fn claim(
    world: &mut World,
    (node, author): (usize, u8),
    op: AdminDocumentOperation,
    observed: AdminDocumentClock,
    counts: bool,
) -> usize {
    let subject = match op {
        AdminDocumentOperation::UserAttributeSet { .. }
        | AdminDocumentOperation::UserAttributeRemoved { .. } => Subject::Account,
        _ => Subject::Group,
    };
    let (_, known) = world.clocks(0, subject);
    let event = world.event(node, author, subject, op, observed, known);
    world.rules.sent.push(Sent {
        event,
        subject,
        author,
        change: None,
        verdict: Some(counts),
    });
    world.rules.sent.len() - 1
}

/// Gives each of two orders of the events to a node of its own, which have to agree.
fn agree_ordered(mut world: World, orders: [Vec<usize>; 2]) {
    let first: Vec<usize> = (0..orders[0].iter().copied().min().unwrap()).collect();
    for (node, order) in [1, 2].into_iter().zip(orders) {
        world.give(node, &first, false);
        for index in order {
            world.give(node, &[index], false);
        }
    }
    assert_eq!(world.agreed(1), world.agreed(2));
}

/// The request `message` to join the group.
fn requested(author: u8, message: &str) -> JoinRequest {
    JoinRequest {
        request_id: Ulid::from_parts(6, 6),
        group_id: group(),
        user_id: user(author),
        message: Some(message.to_string()),
        created_at: 1,
    }
}

// Two nodes write the same decision about a request side by side. Who had seen one of them cannot
// decide again, also on a node that keeps the other one as the first.
#[test]
fn equal_decision_stands() {
    let mut world = World::new();
    let start = world.state(0, Subject::Group).clock;
    let request = AdminDocumentOperation::GroupJoinRequested {
        request: requested(2, "please"),
    };
    let asked = claim(&mut world, (0, 2), request, start, true);
    let seen = AdminDocumentClock::default()
        .with_observed(public(0), world.rules.sent[asked].event.origin_seq);
    let deny = || {
        let mut denied = approved();
        if let AdminDocumentOperation::GroupJoinDecided { decision } = &mut denied {
            (decision.kind, decision.role_ids) = (JoinDecisionKind::Denied, BTreeSet::new());
        }
        denied
    };
    // The state keeps the smaller dot of two equal values as the first one.
    let mut nodes = [1, DISHONEST];
    nodes.sort_by_key(|node| public(*node));
    let [smaller, larger] = nodes;
    let one = claim(&mut world, (smaller, 0), deny(), seen.clone(), true);
    let other = claim(&mut world, (larger, 0), deny(), seen.clone(), true);
    let known = seen.with_observed(public(larger), 1);
    let again = claim(&mut world, (larger, 0), approved(), known, false);
    let orders = [
        vec![asked, one, other, again],
        vec![asked, other, again, one],
    ];
    agree_ordered(world, orders);
}

// Two requests under one id that did not know of each other count everywhere and then stand against
// each other, whichever came first.
#[test]
fn equal_request_stands() {
    let mut world = World::new();
    let start = world.state(0, Subject::Group).clock;
    let ask = |author| AdminDocumentOperation::GroupJoinRequested {
        request: requested(author, "please"),
    };
    let one = claim(&mut world, (1, 2), ask(2), start.clone(), true);
    let other = claim(&mut world, (DISHONEST, 3), ask(3), start.clone(), true);
    let known = start.with_observed(public(1), 1);
    let changed = AdminDocumentOperation::GroupJoinRequested {
        request: requested(2, "other"),
    };
    let changed = claim(&mut world, (1, 2), changed, known, false);
    let orders = [vec![one, changed, other], vec![other, one, changed]];
    agree_ordered(world, orders);
}

/// Approves the request of the second user under the common id.
fn approved() -> AdminDocumentOperation {
    AdminDocumentOperation::GroupJoinDecided {
        decision: JoinDecision {
            request_id: Ulid::from_parts(6, 6),
            user_id: user(2),
            kind: JoinDecisionKind::Approved,
            decided_by: user(0),
            reason: None,
            decided_at: 2,
            role_ids: [role_id(Subject::Group)].into(),
        },
    }
}

// Who had seen a request, or two that stand against each other, cannot make it again. That would
// replace what an approval names, which a node may hear of only afterwards.
#[test]
fn repeated_request_refused() {
    let ask = |author, message| AdminDocumentOperation::GroupJoinRequested {
        request: requested(author, message),
    };
    let mut world = World::new();
    let start = world.state(0, Subject::Group).clock;
    let one = claim(&mut world, (1, 2), ask(2, "please"), start.clone(), true);
    let seen = start.clone().with_observed(public(1), 1);
    let decided = claim(&mut world, (0, 0), approved(), seen.clone(), true);
    let repeat = claim(
        &mut world,
        (DISHONEST, 2),
        ask(2, "please"),
        seen.clone(),
        false,
    );
    let orders = [vec![one, decided, repeat], vec![one, repeat, decided]];
    agree_ordered(world, orders);

    let mut world = World::new();
    let one = claim(&mut world, (1, 2), ask(2, "please"), start.clone(), true);
    let other = claim(&mut world, (DISHONEST, 3), ask(3, "please"), start, true);
    let decided = claim(&mut world, (0, 0), approved(), seen.clone(), true);
    let both = seen.with_observed(public(DISHONEST), 1);
    let third = claim(&mut world, (DISHONEST, 3), ask(3, "third"), both, false);
    let orders = [
        vec![one, decided, other, third],
        vec![one, other, third, decided],
    ];
    agree_ordered(world, orders);
}

// The same for the creation of a group, which every change of the group names.
#[test]
fn repeated_group_refused() {
    let mut world = World::new();
    let start = world.state(0, Subject::Group).clock;
    let grant = operation(Change::Role(Subject::Group, 2, true));
    let added = claim(&mut world, (1, 0), grant, start.clone(), true);
    let repeat = AdminDocumentOperation::GroupCreated {
        realm_id: realm(),
        display_name: "group".to_string(),
        owner: user(0),
    };
    let repeated = claim(&mut world, (DISHONEST, 0), repeat, start, false);
    agree_ordered(world, [vec![added, repeated], vec![repeated, added]]);
}

// The owner and the install of a service account stay as they were set, also against the account
// itself and an administrator of the realm, so a change that names them counts everywhere.
#[test]
fn owner_set_once() {
    let set = |key: &str, value: String| AdminDocumentOperation::UserAttributeSet {
        key: key.to_string(),
        value,
    };
    let changes = [
        set(SERVICE_GROUP_ATTRIBUTE, group().to_string()),
        AdminDocumentOperation::UserAttributeRemoved {
            key: SERVICE_GROUP_ATTRIBUTE.to_string(),
        },
        set(INSTALL_ATTRIBUTE, "other".to_string()),
    ];
    let AdminDocumentTarget::User { user_id } = target(Subject::Account) else {
        panic!("the account is a user");
    };
    for change in changes {
        for author in [user(0), user_id] {
            let mut world = without_account();
            manage(&mut world, 0, set(INSTALL_ATTRIBUTE, "install".to_string()));
            let seen = world.state(0, Subject::Account).clock;
            let rest =
                (0..world.rules.sent.len()).filter(|index| !world.nodes[1].1.contains(index));
            world.give(1, &rest.collect::<Vec<_>>(), false);
            let off = manage(&mut world, 1, set(DEACTIVATED_ATTRIBUTE, "5".to_string()));
            let changed = claim(&mut world, (DISHONEST, 0), change.clone(), seen, false);
            world.rules.sent[changed].event.actor.user_id = author;
            world.give(1, &[changed], false);
            world.give(0, &[changed, off], false);
            assert_eq!(world.agreed(0), world.agreed(1));
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Whatever arrives in whatever order, every honest node counts what the rules count, keeps
    // waiting what names something that is not there, and ends with the same four documents.
    #[test]
    fn documents_agree(turns in turns()) {
        World::new().play(turns);
    }
}
