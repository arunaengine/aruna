//! Reads the changes of rights, groups, users and settings as release 3.0.0-alpha.159 stored them,
//! and lists those that did not reach every node, for the decision over the whole realm.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::{Fate, OldNode, RowError, Run, decode};
use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::document::{DocumentChange, DocumentTarget};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{DISTRIBUTION_PARKED_KEYSPACE, DOCUMENT_STATE_KEYSPACE};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::reducer::paths::operation_paths;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::user::id::UserId;
use commonstorage::backup::BackupError;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

/// A change that did not reach every node. The decided state has to hold it, or it is shown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct OpenChange {
    pub(super) target: AdminDocumentTarget,
    pub(super) event_id: Ulid,
    /// The node that made the change, and its number there.
    pub(super) node_id: NodeId,
    pub(super) sequence: u64,
    pub(super) user_id: UserId,
    /// The kind of the change, and the places it sets, without their values.
    pub(super) kind: String,
    pub(super) paths: Vec<String>,
    pub(super) cause: OpenCause,
}

/// Why a change is open on this node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum OpenCause {
    /// No other node is known to have it. The node that made it has taken it in.
    Unsent,
    /// This node received it and never took it in, such as when an earlier change is missing.
    Unapplied,
    /// This node refused it, for this reason.
    Refused { reason: String, seen: bool },
    /// This node waits for the node that published it to join the realm.
    Waiting,
}

/// A change as release 3.0.0-alpha.159 stored it. Its author signed this form, so nobody converts it.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub(super) struct OldAdminEvent {
    pub(super) event_id: Ulid,
    pub(super) target: AdminDocumentTarget,
    pub(super) origin_node_id: NodeId,
    pub(super) origin_seq: u64,
    _observed: AdminDocumentClock,
    pub(super) actor: Actor,
    op: AdminDocumentOperation,
}

impl OldAdminEvent {
    /// Whether the decision gets this unsent change without its row: from the state of this node or,
    /// if the change only passed through here, from the node that made it.
    pub(super) fn is_held(&self, old: &OldNode) -> Result<bool, RowError> {
        if self.origin_node_id != old.node {
            return Ok(true);
        }
        let key = reducer_state_key(&self.target);
        let Some(state) = old.get(DOCUMENT_STATE_KEYSPACE, &key)? else {
            return Ok(false);
        };
        let state: AdminDocumentState = decode(&state)?;
        // A published bucket has a number of its own and moves neither the clock nor the ids.
        if let AdminDocumentOperation::DistributionPublished { snapshot } = &self.op {
            let stored = state
                .distribution_view()
                .map(|view| view.head.snapshot.number);
            return Ok(stored.is_some_and(|stored| stored >= snapshot.snapshot.number));
        }
        // A node takes in its own changes one after the other, also those without an effect. This
        // does not hold for changes of others, where the clock can hide a refused one.
        Ok(state.clock.sequence_for(&self.origin_node_id) >= self.origin_seq)
    }

    pub(super) fn open(&self, cause: OpenCause) -> OpenChange {
        // The rest of the text can hold names and sealed secrets.
        let text = format!("{:?}", self.op);
        let kind = text.split(|c: char| !c.is_ascii_alphanumeric()).next();
        OpenChange {
            target: self.target.clone(),
            event_id: self.event_id,
            node_id: self.origin_node_id,
            sequence: self.origin_seq,
            user_id: self.actor.user_id,
            kind: kind.unwrap_or_default().to_string(),
            paths: operation_paths(&self.op),
            cause,
        }
    }
}

/// A row of the old document outbox, as the first step of the migration leaves it.
#[derive(Clone, Debug, Deserialize)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "a row is read whole, so that nothing follows it")
)]
pub(super) struct OldOutboxRecord {
    pub(super) outbox_id: Ulid,
    pub(super) node_id: NodeId,
    pub(super) target: DocumentTarget,
    pub(super) peers: Vec<NodeId>,
    pub(super) event: OldOutboxEvent,
    pub(super) placement: PlacementRef,
    pub(super) generation: u64,
    pub(super) updated_at: u64,
    pub(super) allow_genesis: bool,
    pub(super) incarnation: Option<Ulid>,
}

#[derive(Clone, Debug, Deserialize)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "a row is read whole, so that nothing follows it")
)]
pub(super) enum OldOutboxEvent {
    Upsert {
        bytes: Vec<u8>,
        change: DocumentChange,
    },
    AdminOperation {
        event: Box<OldAdminEvent>,
        _origin_signature: Option<iroh::Signature>,
    },
    Delete {
        change: DocumentChange,
    },
}

/// An event of the old sync history, as the evidence of a refused change holds it.
#[derive(Clone, Debug, Deserialize)]
pub(super) enum OldDocumentEvent {
    Upsert {
        _event_id: Ulid,
        target: DocumentTarget,
        _bytes: Vec<u8>,
        change: DocumentChange,
    },
    AdminOperation {
        target: DocumentTarget,
        event: Box<OldAdminEvent>,
        _placement: PlacementRef,
        _origin_signature: iroh::Signature,
    },
    Delete {
        _event_id: Ulid,
        target: DocumentTarget,
        change: DocumentChange,
    },
}

/// Lists the published buckets that wait for their publisher and drops them. The node that
/// published them has them in its own state.
pub(super) fn list_parked(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let mut open = Vec::new();
    run.each_row(name, |_, _, value| {
        // The other keyspace only holds the number of each entry.
        if name == DISTRIBUTION_PARKED_KEYSPACE {
            let (head, conflict): (OldAdminEvent, Option<OldAdminEvent>) = decode(value)?;
            let entries = [Some(head), conflict].into_iter().flatten();
            open.extend(entries.map(|event| event.open(OpenCause::Waiting)));
        }
        Ok(Fate::Dropped)
    })?;
    run.open_changes.extend(open);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::tests::OldFolder;
    use super::*;
    use crate::bundle::tests::insert;
    use crate::copy::tests::node_rows;
    use crate::tests::fixtures::{named_kind, open_database};
    use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord};
    use aruna_core::keyspaces::{SYNC_OUTBOX_KEYSPACE, SYNC_QUARANTINE_KEYSPACE};
    use aruna_core::structs::storage::distribution::snapshot::SignedSnapshot;
    use aruna_core::structs::sync_quarantine::SyncQuarantineEvidence;
    use irokle::{ActorId, TopicId};

    /// The values of the keyspace `name` on every old node, with the node they lie on.
    fn values(name: &str) -> Vec<(u8, Vec<u8>)> {
        let mut values = Vec::new();
        for number in 1..=6 {
            let old = OldFolder::new(named_kind(), number);
            let rows = node_rows(&old.from).into_iter();
            let rows = rows.filter(|((space, _), _)| space == name);
            values.extend(rows.map(|(_, value)| (number, value)));
        }
        values
    }

    /// The first unsent change that an old node made itself, with the number of that node.
    fn unsent_change() -> (u8, OldAdminEvent) {
        let mut rows = values(SYNC_OUTBOX_KEYSPACE).into_iter();
        let found = rows.find_map(|(number, value)| {
            let record: OldOutboxRecord = decode(&value).unwrap();
            let OldOutboxEvent::AdminOperation { event, .. } = record.event else {
                return None;
            };
            (event.origin_node_id == record.node_id).then_some((number, *event))
        });
        found.expect("an old node has an unsent change of its own")
    }

    #[test]
    fn unsent_changes_held() {
        let mut changes = 0;
        for number in 1..=6 {
            let folder = OldFolder::new(named_kind(), number);
            let old = folder.open();
            for row in old.rows(SYNC_OUTBOX_KEYSPACE).unwrap() {
                let record: OldOutboxRecord = decode(&row.unwrap().1).unwrap();
                if let OldOutboxEvent::AdminOperation { event, .. } = record.event {
                    assert!(event.is_held(&old).unwrap(), "node {number}: {event:?}");
                    changes += 1;
                }
            }
        }
        assert!(changes > 0);
    }

    /// The rows of documents read as with the type of today, also where changes of rights wait
    /// beside them.
    #[test]
    fn document_rows_agree() {
        let mut mixed = 0;
        for number in 1..=6 {
            let folder = OldFolder::new(named_kind(), number);
            let old = folder.open();
            let (mut documents, mut rights) = (0, 0);
            for row in old.rows(SYNC_OUTBOX_KEYSPACE).unwrap() {
                let (_, value) = row.unwrap();
                let old: OldOutboxRecord = decode(&value).unwrap();
                let event = match old.event {
                    OldOutboxEvent::Upsert { bytes, change } => {
                        DocumentOutboxEvent::Upsert { bytes, change }
                    }
                    OldOutboxEvent::Delete { change } => DocumentOutboxEvent::Delete { change },
                    OldOutboxEvent::AdminOperation { .. } => {
                        rights += 1;
                        continue;
                    }
                };
                documents += 1;
                let same = DocumentOutboxRecord {
                    outbox_id: old.outbox_id,
                    node_id: old.node_id,
                    target: old.target,
                    peers: old.peers,
                    event,
                    placement: old.placement,
                    generation: old.generation,
                    updated_at: old.updated_at,
                    allow_genesis: old.allow_genesis,
                    incarnation: old.incarnation,
                };
                assert_eq!(decode::<DocumentOutboxRecord>(&value).unwrap(), same);
            }
            mixed += u32::from(documents > 0 && rights > 0);
        }
        assert!(mixed > 0, "no old node has rows of both kinds");
    }

    #[test]
    fn own_change_missed() {
        let (number, mut event) = unsent_change();
        let folder = OldFolder::new(named_kind(), number);
        let old = folder.open();
        assert!(event.is_held(&old).unwrap());
        event.origin_seq += 1_000;
        assert!(!event.is_held(&old).unwrap());
        // The node that made a relayed change has it, whatever this one knows.
        let other = OldFolder::new(named_kind(), number % 3 + 1).open().node;
        let relayed = OldAdminEvent {
            origin_node_id: other,
            ..event.clone()
        };
        assert!(relayed.is_held(&old).unwrap());
        event.target = AdminDocumentTarget::Group {
            group_id: Ulid::from_parts(1, 1),
        };
        assert!(!event.is_held(&old).unwrap());
    }

    /// A published bucket is compared by its own number, since the clock never moves with it.
    #[test]
    fn published_buckets_compared() {
        let (_, change) = unsent_change();
        let mut published = 0;
        for number in 1..=6 {
            let folder = OldFolder::new(named_kind(), number);
            let old = folder.open();
            for row in old.rows(DOCUMENT_STATE_KEYSPACE).unwrap() {
                let state: AdminDocumentState = decode(&row.unwrap().1).unwrap();
                let Some(view) = state.distribution_view() else {
                    continue;
                };
                let mut snapshot = view.head;
                if snapshot.snapshot.root.publisher != old.node {
                    continue;
                }
                let event = |snapshot: SignedSnapshot| OldAdminEvent {
                    target: state.target.clone(),
                    origin_node_id: old.node,
                    op: AdminDocumentOperation::DistributionPublished {
                        snapshot: Box::new(snapshot),
                    },
                    ..change.clone()
                };
                assert!(event(snapshot.clone()).is_held(&old).unwrap());
                snapshot.snapshot.number += 1;
                assert!(!event(snapshot).is_held(&old).unwrap());
                published += 1;
            }
        }
        assert!(published > 0, "no old node published a bucket");
    }

    #[test]
    fn evidence_names_change() {
        let mut refused = values(SYNC_QUARANTINE_KEYSPACE).into_iter();
        let (_, value) = refused.next().expect("an old node refused a change");
        // The old row has no position in its identity.
        type Refusal = (
            (TopicId, ActorId, u64),
            String,
            u64,
            bool,
            SyncQuarantineEvidence,
        );
        let (.., evidence): Refusal = decode(&value).unwrap();
        let SyncQuarantineEvidence::Event {
            event_id, bytes, ..
        } = evidence
        else {
            panic!("the evidence is no event");
        };
        let OldDocumentEvent::AdminOperation { event, .. } = decode(&bytes).unwrap() else {
            panic!("the refused change is no change of rights");
        };
        assert_eq!(event.event_id, event_id);
        let cause = OpenCause::Refused {
            reason: "group does not exist".to_string(),
            seen: false,
        };
        let open = event.open(cause);
        assert_eq!((open.event_id, open.sequence), (event_id, event.origin_seq));
        // Only the kind of the change is told.
        assert!(!open.kind.is_empty() && open.kind.chars().all(char::is_alphanumeric));
        assert_eq!(open.paths, operation_paths(&event.op));
    }

    #[test]
    fn parked_entries_listed() {
        let (number, event) = unsent_change();
        let value = values(SYNC_OUTBOX_KEYSPACE).into_iter().find_map(|(_, value)| {
            // The stored bytes of the event, cut out of its outbox row.
            let record: OldOutboxRecord = decode(&value).unwrap();
            let same = matches!(&record.event, OldOutboxEvent::AdminOperation { event: found, .. }
                if **found == event);
            same.then_some(value)
        });
        let value = value.unwrap();
        let id = postcard::to_allocvec(&event.event_id).unwrap();
        let start = value
            .windows(id.len())
            .rposition(|part| part == id)
            .unwrap();
        let (_, rest) = postcard::take_from_bytes::<OldAdminEvent>(&value[start..]).unwrap();
        let bytes = &value[start..value.len() - rest.len()];
        let folder = OldFolder::new(named_kind(), number);
        let entry = [bytes, &[1], bytes].concat();
        let database = open_database(&folder.from);
        insert(&database, DISTRIBUTION_PARKED_KEYSPACE, b"entry", &entry);
        drop(database);
        let stepped = folder.step(DISTRIBUTION_PARKED_KEYSPACE);
        assert_eq!(stepped.unreadable, Vec::<String>::new());
        assert!(stepped.rows.is_empty());
        let waiting = event.open(OpenCause::Waiting);
        assert_eq!(stepped.open_changes, [waiting.clone(), waiting]);
    }
}
