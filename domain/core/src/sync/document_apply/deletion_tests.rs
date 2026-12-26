//! Tests that a deletion ends the same on every holder, in whichever order its events arrive.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use ulid::Ulid;

use super::create::{CreateBatchPlan, PendingCreateApply};
use super::events::{ApplyEventPlan, ApplyOutcome};
use super::fixtures::{actor, config_topic, identity, node, realm};
use super::followups::QueuedApply;
use super::plan_tests::{Ran, Stored, accepted_create, followup_node, run};
use crate::document::{DocumentEvent, DocumentTarget};
use crate::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, DOCUMENT_LIFECYCLE_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
};
use crate::metadata::{
    GraphLifecycleRecord, MetadataBatchSource, MetadataDeleteRecord, MetadataEventPayload,
    MetadataEventRecord, MetadataLifecycleRecord,
};
use crate::storage_entries::{
    document_lifecycle_key, graph_lifecycle_key, lifecycle_revision_change, metadata_document_key,
    registry_write_entries, shard_revision_read, shard_revision_value,
};
use crate::testing::batch_payload;

/// One holder of the document: its rows, and the events that wait for the create.
struct Holder {
    stored: Stored,
    waiting: VecDeque<MetadataLifecycleRecord>,
}

impl Holder {
    fn new() -> Self {
        Self {
            stored: accepted_create().1,
            waiting: VecDeque::new(),
        }
    }

    /// Takes the events in this order; a change that comes before its create is sent again.
    fn after<'a>(events: impl IntoIterator<Item = &'a MetadataLifecycleRecord>) -> Self {
        let mut holder = Self::new();
        for event in events {
            holder.waiting.push_back(event.clone());
            for _ in 0..holder.waiting.len() {
                let next = holder.waiting.pop_front().expect("an event waits");
                if !holder.receive(&next) {
                    holder.waiting.push_back(next);
                }
            }
        }
        holder
    }

    fn store<T>(&mut self, ran: Ran<T>) -> T {
        for row in &ran.deletes {
            self.stored.remove(row);
        }
        for (space, key, value) in ran.writes {
            self.stored.insert((space, key), value);
        }
        ran.output.expect("the plan succeeds")
    }

    /// Whether the event is done with; one that is not comes again.
    fn receive(&mut self, record: &MetadataLifecycleRecord) -> bool {
        let document_id = record.document_id();
        let change = lifecycle_revision_change(record, node(), placement());
        let plan = ApplyEventPlan {
            topic_id: config_topic(),
            actor_id: actor(),
            realm_id: realm(),
            identity: identity(),
            event: DocumentEvent::Upsert {
                event_id: record.event_id(),
                target: DocumentTarget::MetadataDocumentLifecycle { document_id },
                bytes: postcard::to_allocvec(record).unwrap(),
                change,
            },
        };
        let plan = QueuedApply {
            plan,
            node: followup_node(),
            identity: identity(),
        };
        let ran = run(plan, &self.stored);
        match self.store(ran) {
            ApplyOutcome::Pending(pending) => self.admit(*pending),
            ApplyOutcome::Applied { .. } | ApplyOutcome::Skipped => true,
            other => panic!("the event is neither taken nor known: {other:?}"),
        }
    }

    fn admit(&mut self, pending: PendingCreateApply) -> bool {
        let plan = CreateBatchPlan::new(vec![pending], Vec::new(), Vec::new()).unwrap();
        let ran = run(plan, &self.stored);
        let outcome = self.store(ran);
        for (_, event) in &outcome.accepted {
            self.project(event);
        }
        outcome.notes.is_empty()
    }

    /// Enters the document as the projection does, which leaves out one that is deleted.
    fn project(&mut self, event: &MetadataEventRecord) {
        if self.is_deleted() {
            return;
        }
        for (space, key, value) in registry_write_entries(&event.record).unwrap() {
            self.stored.insert((space, key), value);
        }
    }

    fn is_deleted(&self) -> bool {
        let graph_iri = create().record.graph_iri;
        let row = (GRAPH_LIFECYCLE_KEYSPACE, graph_lifecycle_key(&graph_iri));
        self.stored.get(&row).is_some_and(|row| {
            let state: GraphLifecycleRecord = postcard::from_bytes(row).unwrap();
            state.is_deleted()
        })
    }

    fn is_listed(&self) -> bool {
        let key = metadata_document_key(create().record.document_id);
        self.stored.contains_key(&(DOCUMENT_INDEX_KEYSPACE, key))
    }

    /// What the holders compare: the deletion they know and the newest revision.
    fn compared(&self) -> (Vec<u8>, Ulid) {
        let document_id = create().record.document_id;
        let deletion = (
            DOCUMENT_LIFECYCLE_KEYSPACE,
            document_lifecycle_key(document_id),
        );
        let target = DocumentTarget::MetadataDocumentLifecycle { document_id };
        let (space, key) = shard_revision_read(&target, &placement());
        let revision = shard_revision_value(space, &self.stored[&(space, key)]).unwrap();
        (self.stored[&deletion].to_vec(), revision.event_id)
    }
}

fn create() -> MetadataEventRecord {
    accepted_create().0.record
}

fn placement() -> crate::structs::placement::record::PlacementRef {
    create().record.placement
}

/// A change of a part by `author`, stamped `at`.
fn edit(author: u8, at: u64) -> MetadataEventRecord {
    let mut event = create();
    event.event_id = Ulid::from_parts(at, u128::from(author));
    event.record.last_event_id = event.event_id;
    event.record.updated_at_ms = at;
    event.payload = batch_payload(MetadataBatchSource::UpsertContextualEntity {
        jsonld: r##"{"@id":"#person","@type":"Person"}"##.to_string(),
    });
    if let MetadataEventPayload::ApplyBatch { batch, .. } = &mut event.payload {
        batch.actor = [author; 32];
    }
    event
}

/// The form of a deletion that names nothing of what its author had seen.
fn old_deletion(at: u64) -> MetadataLifecycleRecord {
    let record = create().record;
    MetadataLifecycleRecord::Delete {
        event: MetadataDeleteRecord {
            event_id: Ulid::from_parts(at, 9),
            tombstone: GraphLifecycleRecord::deleted(
                record.graph_iri,
                record.realm_id,
                record.group_id,
                record.document_id,
                at,
            ),
            deleted_after_id: record.last_event_id,
        },
    }
}

fn upsert(event: MetadataEventRecord) -> MetadataLifecycleRecord {
    MetadataLifecycleRecord::for_event(event, None)
}

/// All orders of `events`.
fn orders<T: Clone>(events: &[T]) -> Vec<Vec<T>> {
    if events.is_empty() {
        return vec![Vec::new()];
    }
    let mut all = Vec::new();
    for place in 0..events.len() {
        let mut rest = events.to_vec();
        let first = rest.remove(place);
        for mut order in orders(&rest) {
            order.insert(0, first.clone());
            all.push(order);
        }
    }
    all
}

// A stored deletion of the old form names nothing it had seen, so it ends the document everywhere:
// also behind a newer change, before the create, and beside a second one.
#[test]
fn old_deletion_final() {
    let events = [
        upsert(create()),
        upsert(edit(1, 30)),
        old_deletion(20),
        old_deletion(25),
    ];
    let expected = Holder::after(&events).compared();
    assert_eq!(expected.1, Ulid::from_parts(30, 1));
    for order in orders(&events) {
        let holder = Holder::after(&order);
        assert!(holder.is_deleted() && !holder.is_listed(), "{order:?}");
        assert!(holder.waiting.is_empty(), "{order:?}");
        assert_eq!(holder.compared(), expected, "{order:?}");
    }
}
