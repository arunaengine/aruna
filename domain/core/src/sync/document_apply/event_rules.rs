//! A plain reading of the rules for changes of the realm config, the realm roles, a group and a
//! service account. The tests compare every node with it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use ulid::Ulid;

use super::fixtures::realm;
use crate::admin_documents::{
    AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
};
use crate::document::DocumentTarget;
use crate::id::NodeId;
use crate::id_mint::named_id;
use crate::structs::identity::realm::RealmNodeKind;
use crate::structs::placement::record::PlacementRef;
use crate::types::GroupId;
use crate::user::id::UserId;

/// The nodes of the realm. All but the third begin as management nodes.
pub(super) const NODES: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Subject {
    Config,
    Rights,
    Group,
    Account,
}

pub(super) const SUBJECTS: [Subject; 4] = [
    Subject::Config,
    Subject::Rights,
    Subject::Group,
    Subject::Account,
];

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Change {
    /// Makes a node a management node or a server, or takes it out of the realm.
    Node(usize, Option<bool>),
    /// Gives or takes the administrator role of the realm or of the group.
    Role(Subject, u8, bool),
    /// Renames the group or the service account.
    Name(Subject, u8),
}

impl Change {
    pub(super) fn subject(self) -> Subject {
        match self {
            Self::Node(..) => Subject::Config,
            Self::Role(subject, ..) | Self::Name(subject, _) => subject,
        }
    }
}

/// One event, what it changes, and whether it counts: `None` while it names what is not there.
pub(super) struct Sent {
    pub(super) event: AdminDocumentEvent,
    pub(super) subject: Subject,
    pub(super) author: u8,
    /// `None` for what the realm begins with, which always counts.
    pub(super) change: Option<Change>,
    pub(super) verdict: Option<bool>,
}

/// All events that were made, in that order.
#[derive(Default)]
pub(super) struct Rules {
    pub(super) sent: Vec<Sent>,
}

impl Rules {
    /// Of the events that arrived: those that count, and those that wait for one that did not.
    pub(super) fn expected(&self, arrived: &BTreeSet<usize>) -> (BTreeSet<usize>, BTreeSet<usize>) {
        let mut taken: BTreeSet<usize> = BTreeSet::new();
        let mut counted = BTreeSet::new();
        loop {
            let ready = arrived
                .iter()
                .copied()
                .find(|index| !taken.contains(index) && self.judged(*index, &taken).is_some());
            let Some(index) = ready else {
                return (counted, arrived.difference(&taken).copied().collect());
            };
            taken.insert(index);
            if self.sent[index].verdict == Some(true) {
                counted.insert(index);
            }
        }
    }

    /// The events that have their verdict.
    pub(super) fn decided(&self) -> BTreeSet<usize> {
        let decided = (0..self.sent.len()).filter(|index| self.sent[*index].verdict.is_some());
        decided.collect()
    }

    /// Gives every event its verdict as soon as all events it names have one.
    pub(super) fn decide(&mut self) {
        loop {
            let taken = self.decided();
            let next = (0..self.sent.len())
                .filter(|index| !taken.contains(index))
                .find_map(|index| Some((index, self.judged(index, &taken)?)));
            let Some((index, verdict)) = next else {
                return;
            };
            self.sent[index].verdict = Some(verdict);
        }
    }

    /// Whether the event counts, or `None` while one it names is not among `taken`.
    pub(super) fn judged(&self, index: usize, taken: &BTreeSet<usize>) -> Option<bool> {
        let Sent {
            event,
            subject,
            author,
            change,
            ..
        } = &self.sent[index];
        let here = |subject: Subject, clock: &AdminDocumentClock| {
            clock.origins.iter().all(|(origin, number)| {
                taken.iter().any(|index| {
                    let sent = &self.sent[*index];
                    sent.subject == subject
                        && sent.event.origin_node_id == *origin
                        && sent.event.origin_seq >= *number
                })
            })
        };
        let malformed = event.known_clocks.is_some() == (*subject == Subject::Config);
        let known = event.known_clocks.clone().unwrap_or_default();
        let nodes = match subject {
            Subject::Config => &event.observed,
            _ => &known.nodes,
        };
        if !here(*subject, &event.observed)
            || !here(Subject::Config, nodes)
            || !here(Subject::Rights, &known.rights)
        {
            return None;
        }
        if malformed {
            return Some(false);
        }
        let Some(change) = *change else {
            return Some(true);
        };
        // The first node ensures itself before there is a realm.
        if change == Change::Node(0, Some(true)) {
            return Some(true);
        }
        let origin = (0..NODES).find(|node| public(*node) == event.origin_node_id);
        let kind = self.kind(origin.unwrap(), nodes);
        let holds = |subject, clock: &AdminDocumentClock| self.holds(*author, subject, clock);
        // Who had seen no administrator of the realm may claim the role.
        let claims = matches!(change, Change::Role(_, user, true) if user == *author)
            && (self.administrators(Subject::Rights, &event.observed)).is_empty();
        let removes = matches!(change, Change::Role(_, user, false) if user == *author);
        // Its first event makes a document; who had not seen it could not change the document.
        let begun = |subject| {
            let first = self.sent.iter().find(|sent| sent.subject == subject);
            first.is_some_and(|first| event.observed.observes(&first.event.dot()))
        };
        Some(match change {
            Change::Node(..) => kind == Some(true),
            Change::Role(Subject::Rights, ..) => {
                kind == Some(true) && (claims || removes || holds(Subject::Rights, &event.observed))
            }
            _ if kind.is_none() => false,
            Change::Role(..) | Change::Name(Subject::Group, _) if !begun(Subject::Group) => false,
            Change::Role(..) => *author == 0 || removes || holds(Subject::Group, &event.observed),
            Change::Name(Subject::Group, _) => {
                *author == 0
                    || holds(Subject::Group, &event.observed)
                    || holds(Subject::Rights, &known.rights)
            }
            Change::Name(..) => {
                if holds(Subject::Rights, &known.rights) {
                    return Some(true);
                }
                if !begun(Subject::Account) {
                    return Some(false);
                }
                let (_, clock) = known.group.as_ref()?;
                if !here(Subject::Group, clock) {
                    return None;
                }
                holds(Subject::Group, clock)
            }
        })
    }

    /// The kind of a node for who had seen `clock` of the config: a management node or a server.
    fn kind(&self, node: usize, clock: &AdminDocumentClock) -> Option<bool> {
        let kinds = self.changes(|change| match change {
            Change::Node(changed, kind) => (changed == node).then_some(kind),
            _ => None,
        });
        let mut kinds: Vec<_> = live(&kinds, clock).map(|(_, kind)| *kind).collect();
        let kind = kinds.pop()?;
        kind.filter(|_| kinds.iter().all(|other| *other == kind))
    }

    /// Whether `author` administered the realm or the group for who had seen `clock` of it. A role
    /// gives no right to who had not seen what it allows.
    fn holds(&self, author: u8, subject: Subject, clock: &AdminDocumentClock) -> bool {
        use AdminDocumentOperation::{GroupRoleCreated, RealmRoleCreated};
        let mut defined = self.sent.iter().filter(|sent| {
            let defines = matches!(
                sent.event.op,
                GroupRoleCreated { .. } | RealmRoleCreated { .. }
            );
            defines && sent.subject == subject && clock.observes(&sent.event.dot())
        });
        defined.next().is_some() && self.administrators(subject, clock).contains(&author)
    }

    /// The users somebody who had seen `clock` knew in the role: those it was given to and nobody
    /// took it from. When it lost all, one stays: of the removals that no other one had seen, the
    /// user of the one with the greatest id.
    fn administrators(&self, subject: Subject, clock: &AdminDocumentClock) -> BTreeSet<u8> {
        let mut holders = BTreeSet::new();
        let mut removals = Vec::new();
        let users = self.changes(|change| match change {
            Change::Role(changed, user, _) => (changed == subject).then_some(user),
            _ => None,
        });
        let users: BTreeSet<u8> = users.into_iter().map(|(_, user)| user).collect();
        for user in users {
            let changes = self.changes(|change| match change {
                Change::Role(changed, other, given) => {
                    (changed == subject && other == user).then_some(given)
                }
                _ => None,
            });
            let live: Vec<_> = live(&changes, clock).collect();
            let given = live.iter().any(|(_, given)| *given);
            if given && live.iter().all(|(_, given)| *given) {
                holders.insert(user);
            }
            // A removal takes the role from who had it, or stands beside a grant it did not see.
            for (removal, _) in changes.iter().filter(|(_, given)| !given) {
                let had = |(event, had): &(&AdminDocumentEvent, bool)| {
                    *had && clock.observes(&event.dot()) && replaces(&changes, removal, event)
                };
                let stands = live
                    .iter()
                    .any(|(event, _)| event.event_id == removal.event_id);
                let took = changes.iter().any(had);
                if clock.observes(&removal.dot()) && (took || given && stands) {
                    removals.push((*removal, user, took));
                }
            }
        }
        if holders.is_empty() {
            let seen = |event: &AdminDocumentEvent| {
                (removals.iter()).any(|(other, _, took)| *took && sees(other, event))
            };
            let latest = removals.iter().filter(|(event, ..)| !seen(event));
            let stays = latest.max_by_key(|(event, ..)| event.dot());
            holders.extend(stays.map(|(_, user, _)| *user));
        }
        holders
    }

    /// The counted changes that `picks` takes a value from.
    fn changes<T>(&self, picks: impl Fn(Change) -> Option<T>) -> Vec<(&AdminDocumentEvent, T)> {
        let counted = self.sent.iter().filter(|sent| sent.verdict == Some(true));
        let picked = counted.filter_map(|sent| Some((&sent.event, picks(sent.change?)?)));
        picked.collect()
    }
}

fn sees(later: &AdminDocumentEvent, earlier: &AdminDocumentEvent) -> bool {
    later.observed.observes(&earlier.dot())
}

/// Whether `later` replaces the value of `earlier`: it is the first of `changes` that saw it.
fn replaces<T>(
    changes: &[(&AdminDocumentEvent, T)],
    later: &AdminDocumentEvent,
    earlier: &AdminDocumentEvent,
) -> bool {
    let between =
        |(event, _): &(&AdminDocumentEvent, T)| sees(event, earlier) && sees(later, event);
    sees(later, earlier) && !changes.iter().any(between)
}

/// The changes `clock` covers, without those that another one it covers replaced.
fn live<'a, T>(
    changes: &'a [(&'a AdminDocumentEvent, T)],
    clock: &'a AdminDocumentClock,
) -> impl Iterator<Item = &'a (&'a AdminDocumentEvent, T)> {
    changes.iter().filter(move |(event, _)| {
        let mut later = changes
            .iter()
            .filter(|(later, _)| replaces(changes, later, event));
        clock.observes(&event.dot()) && !later.any(|(later, _)| clock.observes(&later.dot()))
    })
}

pub(super) fn secret(node: usize) -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[node as u8 + 20; 32])
}

pub(super) fn public(node: usize) -> NodeId {
    secret(node).public()
}

pub(super) fn user(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed + 1; 16]), realm())
}

pub(super) fn group() -> GroupId {
    Ulid::from_parts(5, 5)
}

pub(super) fn account() -> UserId {
    UserId::local(Ulid::from_parts(6, 6), realm())
}

pub(super) fn target(subject: Subject) -> AdminDocumentTarget {
    match subject {
        Subject::Config => AdminDocumentTarget::RealmConfig { realm_id: realm() },
        Subject::Rights => AdminDocumentTarget::Realm { realm_id: realm() },
        Subject::Group => AdminDocumentTarget::Group { group_id: group() },
        Subject::Account => AdminDocumentTarget::User { user_id: account() },
    }
}

pub(super) fn document(subject: Subject) -> (DocumentTarget, PlacementRef) {
    let shard = |shard| PlacementRef {
        strategy_id: Ulid::from_parts(4, 4),
        shard,
    };
    match subject {
        Subject::Config => (
            DocumentTarget::RealmConfig { realm_id: realm() },
            PlacementRef::NIL,
        ),
        Subject::Rights => {
            let target = DocumentTarget::RealmAuthorization { realm_id: realm() };
            (target, PlacementRef::NIL)
        }
        Subject::Group => (
            DocumentTarget::GroupAuthorization { group_id: group() },
            shard(1),
        ),
        Subject::Account => (DocumentTarget::User { user_id: account() }, shard(2)),
    }
}

pub(super) fn role_id(subject: Subject) -> Ulid {
    match subject {
        Subject::Rights => named_id(realm().as_bytes(), "realm_admin"),
        _ => named_id(&group().to_bytes(), "admin"),
    }
}

pub(super) fn node_change(node: usize, kind: Option<bool>) -> AdminDocumentOperation {
    let node_id = public(node);
    let kind = match kind {
        Some(true) => RealmNodeKind::Management,
        Some(false) => RealmNodeKind::Server,
        None => {
            return AdminDocumentOperation::ConfigNodeRemoved {
                node_id,
                cutoffs: Vec::new(),
            };
        }
    };
    AdminDocumentOperation::ConfigNodeEnsured { node_id, kind }
}

pub(super) fn operation(change: Change) -> AdminDocumentOperation {
    use AdminDocumentOperation as Op;
    match change {
        Change::Node(node, kind) => node_change(node, kind),
        Change::Role(subject, seed, given) => {
            let (role_id, user_id) = (role_id(subject), user(seed));
            match (subject, given) {
                (Subject::Rights, true) => Op::RealmAssignmentAdded { role_id, user_id },
                (Subject::Rights, false) => Op::RealmAssignmentRemoved { role_id, user_id },
                (_, true) => Op::GroupAssignmentAdded { role_id, user_id },
                (_, false) => Op::GroupAssignmentRemoved { role_id, user_id },
            }
        }
        Change::Name(Subject::Group, name) => Op::DisplayNameSet {
            display_name: format!("group {name}"),
        },
        Change::Name(_, name) => Op::UserNameSet {
            name: format!("account {name}"),
        },
    }
}
