//! Tests that a deletion ends the same on every holder, in whichever order its events arrive.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};

use craqle::{ActorId, GraphId, GraphReplicaSnapshot, VectorClock};
use ulid::Ulid;

use super::create::{CreateBatchPlan, PendingCreateApply};
use super::events::{ApplyEventPlan, ApplyOutcome};
use super::fixtures::{actor, config_topic, identity, node, realm};
use super::followups::QueuedApply;
use super::plan_tests::{Ran, Stored, accepted_create, followup_node, run};
use crate::document::{DocumentEvent, DocumentTarget};
use crate::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, DOCUMENT_LIFECYCLE_KEYSPACE, EVENT_LOG_KEYSPACE,
    GRAPH_LIFECYCLE_KEYSPACE, HIDDEN_RECORD_KEYSPACE, NOTIFICATION_OUTBOX_KEYSPACE,
    PATH_CLAIM_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use crate::metadata::deletion::{SeenChanges, SeenDelete};
use crate::metadata::{
    GraphLifecycleRecord, MetadataBatchSource, MetadataDeleteRecord, MetadataEventPayload,
    MetadataEventRecord, MetadataLifecycleRecord,
};
use crate::storage_entries::{
    delete_projection_entry, deletion_author_entry, document_lifecycle_key, graph_lifecycle_key,
    hidden_record_entry, hidden_record_row, lifecycle_revision_change, metadata_document_key,
    registry_write_entries, shard_revision_read, shard_revision_value,
};
use crate::structs::execution::notification::{NotificationKind, NotificationOutboxRecord};
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::testing::batch_payload;
use crate::types::{Key, KeySpace};
use crate::user::id::UserId;

const DAY: u64 = 24 * 60 * 60 * 1000;

/// One holder of the document: its rows, and the events that wait for the create.
struct Holder {
    stored: Stored,
    waiting: VecDeque<MetadataLifecycleRecord>,
    /// Whether the projection runs after each acceptance.
    projects: bool,
}

impl Holder {
    fn new() -> Self {
        Self {
            stored: accepted_create().1,
            waiting: VecDeque::new(),
            projects: true,
        }
    }

    /// Takes the events in this order; a change that comes before its create is sent again.
    fn after<'a>(events: impl IntoIterator<Item = &'a MetadataLifecycleRecord>) -> Self {
        let mut holder = Self::new();
        for event in events {
            holder.waiting.push_back(event.clone());
            let mut idle = 0;
            while idle < holder.waiting.len() {
                let next = holder.waiting.pop_front().expect("an event waits");
                idle = match holder.receive(&next) {
                    true => 0,
                    false => {
                        holder.waiting.push_back(next);
                        idle + 1
                    }
                };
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
            if self.projects {
                self.project(event);
            }
        }
        outcome.notes.is_empty()
    }

    /// Enters the newest change as the projection does: a hidden document aside, one that is gone
    /// not at all.
    fn project(&mut self, event: &MetadataEventRecord) {
        let hidden = hidden_record_entry(&event.record).unwrap();
        let rows = match self.mark() {
            Some(mark) if mark.is_final() => Vec::new(),
            Some(_) => vec![hidden],
            None => registry_write_entries(&event.record).unwrap(),
        };
        for (space, key, value) in rows {
            self.stored.insert((space, key), value);
        }
        let marker = delete_projection_entry(event.record.document_id, event.event_id);
        self.stored.remove(&marker);
    }

    /// Accepts `changes` in one transaction.
    fn admit_together(&mut self, changes: &[MetadataEventRecord]) {
        let pending = changes.iter().map(|event| PendingCreateApply {
            target: DocumentTarget::MetadataDocumentLifecycle {
                document_id: event.record.document_id,
            },
            bytes: postcard::to_allocvec(event).unwrap(),
            record: event.clone(),
            ..accepted_create().0
        });
        let plan = CreateBatchPlan::new(pending.collect(), Vec::new(), Vec::new()).unwrap();
        let ran = run(plan, &self.stored);
        assert_eq!(self.store(ran).accepted.len(), changes.len());
    }

    /// The notices that wait for their users.
    fn notices(&self) -> Vec<NotificationOutboxRecord> {
        let rows = self.stored.iter();
        let queued = rows.filter(|((space, _), _)| *space == NOTIFICATION_OUTBOX_KEYSPACE);
        let queued = queued.map(|(_, row)| NotificationOutboxRecord::from_bytes(row).unwrap());
        queued.collect()
    }

    /// Whether everybody may read the document, which is listed.
    fn is_public(&self) -> bool {
        let key = metadata_document_key(create().record.document_id);
        let record = &self.stored[&(DOCUMENT_INDEX_KEYSPACE, key)];
        postcard::from_bytes::<MetadataRegistryRecord>(record)
            .unwrap()
            .public
    }

    fn mark(&self) -> Option<GraphLifecycleRecord> {
        let graph_iri = create().record.graph_iri;
        let row = (GRAPH_LIFECYCLE_KEYSPACE, graph_lifecycle_key(&graph_iri));
        let mark = self.stored.get(&row)?;
        Some(postcard::from_bytes(mark).unwrap())
    }

    fn is_deleted(&self) -> bool {
        self.mark().is_some()
    }

    /// The accepted events, by their keys in the log.
    fn log(&self) -> Vec<Vec<u8>> {
        let rows = self.stored.keys();
        let log = rows.filter(|(space, _)| *space == EVENT_LOG_KEYSPACE);
        log.map(|(_, key)| key.to_vec()).collect()
    }

    /// Whether the registry record lies aside, where only the document's return looks for it.
    fn is_aside(&self) -> bool {
        self.stored
            .contains_key(&hidden_record_row(create().record.document_id))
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
    event.occurred_at_ms = at;
    event.payload = batch_payload(MetadataBatchSource::UpsertContextualEntity {
        jsonld: r##"{"@id":"#person","@type":"Person"}"##.to_string(),
    });
    if let MetadataEventPayload::ApplyBatch { batch, .. } = &mut event.payload {
        batch.actor = [author; 32];
    }
    event
}

/// A save of the whole crate, which closes the document unless it is `public`.
fn save(author: u8, at: u64, public: bool) -> MetadataEventRecord {
    let mut event = edit(author, at);
    event.record.public = public;
    if let MetadataEventPayload::ApplyBatch { authored, .. } = &mut event.payload {
        let jsonld = "{}".to_string();
        *authored = MetadataBatchSource::ReplaceRoCrate { jsonld };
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

/// A deletion whose author had seen `events`.
fn deletion<'a>(
    at: u64,
    events: impl IntoIterator<Item = &'a MetadataEventRecord>,
) -> MetadataLifecycleRecord {
    let old = old_deletion(at);
    let newest = old.deletion().expect("a deletion").clone();
    let mut seen = SeenChanges::default();
    events.into_iter().for_each(|event| seen.take(event));
    let seen = [(newest.event_id, seen)].into();
    let delete = Box::new(SeenDelete { newest, seen });
    MetadataLifecycleRecord::DeleteSeen { delete }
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

// The revision of a change after the deletion waits for the settings that place it, since the holders
// compare it.
#[test]
fn deleted_revision_waits() {
    let (deleted, late) = ([upsert(create()), old_deletion(20)], upsert(edit(1, 30)));
    let mut holder = Holder::after(&deleted);
    let settings = (
        REALM_CONFIG_KEYSPACE,
        Key::from(realm().as_bytes().to_vec()),
    );
    let row = holder.stored.remove(&settings).expect("the settings");
    assert!(!holder.receive(&late));
    holder.stored.insert(settings, row);
    assert!(holder.receive(&late));
    let expected = Holder::after(deleted.iter().chain([&late])).compared();
    assert_eq!(holder.compared(), expected);
}

/// Delivers `events` in every order and expects each holder to end alike: hidden or not, with the
/// same log, deletion and revision.
fn agree(events: &[MetadataLifecycleRecord], is_kept: bool) {
    let first = Holder::after(events);
    for order in orders(events) {
        let holder = Holder::after(&order);
        assert_eq!(holder.is_deleted(), !is_kept, "{order:?}");
        assert_eq!(holder.is_listed(), is_kept, "{order:?}");
        assert_eq!(holder.is_aside(), !is_kept, "{order:?}");
        let claims = |(space, _): &&(KeySpace, Key)| *space == PATH_CLAIM_KEYSPACE;
        let claims = holder.stored.keys().filter(claims).count();
        assert_eq!(claims, usize::from(is_kept), "{order:?}");
        assert!(holder.waiting.is_empty(), "{order:?}");
        assert_eq!(holder.compared(), first.compared(), "{order:?}");
        assert_eq!(holder.log(), first.log(), "{order:?}");
    }
}

// Two deletions that each had seen one of two edits end the document together, in every order. One
// alone leaves the other edit, which keeps the whole document.
#[test]
fn deletions_end_together() {
    for public in [true, false] {
        let mut create = create();
        create.record.public = public;
        let [one, other] = [(1, 20), (2, 30)].map(|(author, at)| {
            let mut edit = edit(author, at);
            edit.record.public = public;
            edit
        });
        let first = deletion(40, [&create, &one]);
        let second = deletion(50, [&create, &other]);
        let changes = [create, one, other].map(upsert);
        let [create, one, other] = &changes;
        let with = |deletions: &[&MetadataLifecycleRecord]| {
            let changes = [create, one, other]
                .into_iter()
                .chain(deletions.iter().copied());
            changes.cloned().collect::<Vec<_>>()
        };
        agree(&with(&[&first, &second]), false);
        agree(&with(&[&first]), true);
        agree(&with(&[&second]), true);
    }
}

// The newest event of a deletion does not decide: an edit with an older time that nobody had seen
// keeps the document as well.
#[test]
fn older_edit_keeps() {
    let (seen, unseen) = (edit(1, 30), edit(2, 20));
    let delete = deletion(40, [&create(), &seen]);
    let events = [upsert(create()), upsert(seen), upsert(unseen), delete];
    agree(&events, true);
}

// A deletion without what was seen stays final beside one that names it, and beside any change.
#[test]
fn old_deletion_wins() {
    let unseen = upsert(edit(1, 30));
    let delete = deletion(25, [&create()]);
    let events = [upsert(create()), unseen, delete, old_deletion(20)];
    let expected = Holder::after(&events).compared();
    for order in orders(&events) {
        let holder = Holder::after(&order);
        assert!(
            holder.mark().is_some_and(|mark| mark.is_final()),
            "{order:?}"
        );
        assert!(!holder.is_listed() && !holder.is_aside(), "{order:?}");
        assert_eq!(holder.compared(), expected, "{order:?}");
    }
}

// A public document that returns is closed at once when a change that closes it is there but not
// projected yet: the change that brings it back, one that waited while it was hidden, or one
// accepted together with it. A stop right after the acceptance must not leave it open.
#[test]
fn returns_with_readers() {
    let hidden = |seen: &[MetadataEventRecord]| {
        let mut holder = Holder::after(&[upsert(create())]);
        holder.receive(&deletion(40, [&create()].into_iter().chain(seen)));
        assert!(holder.is_aside());
        holder.projects = false;
        holder
    };
    let (private, partial) = (save(1, 20, false), edit(2, 30));

    let mut holder = hidden(&[]);
    holder.receive(&upsert(partial.clone()));
    assert!(holder.is_listed() && holder.is_public());

    let mut holder = hidden(&[]);
    holder.receive(&upsert(private.clone()));
    assert!(holder.is_listed() && !holder.is_public());

    let mut holder = hidden(std::slice::from_ref(&private));
    holder.receive(&upsert(private.clone()));
    assert!(
        !holder.is_listed(),
        "a change that was seen brings nothing back"
    );
    holder.receive(&upsert(partial.clone()));
    assert!(holder.is_listed() && !holder.is_public());

    let open = save(3, 35, true);
    for together in orders(&[partial, private, open]) {
        let mut holder = hidden(&[]);
        holder.admit_together(&together);
        assert!(holder.is_listed() && !holder.is_public(), "{together:?}");
    }
}

// The node where a document was deleted tells the user once that it is still there. A second return,
// after a deletion on another node, tells nobody here.
#[test]
fn deletion_told_once() {
    let document_id = create().record.document_id;
    let user_id = UserId::local(Ulid::from_parts(3, 3), realm());
    let unseen = [edit(1, 50), edit(2, 70)];
    let own = deletion(40, [&create()]);
    let mut holder = Holder::after(&[upsert(create()), own.clone()]);
    let author = deletion_author_entry((document_id, own.event_id()), &user_id).unwrap();
    holder.stored.insert((author.0, author.1), author.2);

    holder.receive(&upsert(unseen[0].clone()));
    let [notice] = &holder.notices()[..] else {
        panic!("one notice waits");
    };
    assert_eq!(notice.outbox_id, own.event_id());
    assert_eq!(notice.record.recipient, user_id);
    let kind = NotificationKind::DatasetKept {
        path: create().record.document_path,
        group_id: create().record.group_id,
        document_id,
        actor_user_id: unseen[0].user_id,
    };
    assert_eq!(notice.record.kind, kind);
    let aside = |(space, _): &&(KeySpace, Key)| *space == HIDDEN_RECORD_KEYSPACE;
    assert_eq!(holder.stored.keys().filter(aside).count(), 0);

    holder.receive(&deletion(60, [&create(), &unseen[0]]));
    assert!(holder.is_deleted());
    holder.receive(&upsert(unseen[1].clone()));
    assert!(!holder.is_deleted());
    assert_eq!(holder.notices().len(), 1);
}

// A change that a deletion had not seen keeps the document up to seven days before and after it, and
// not one millisecond longer.
#[test]
fn seven_days_decide() {
    let (at, limit) = (30 * DAY, 7 * DAY);
    for (time, is_kept) in [
        (at - limit, true),
        (at - limit - 1, false),
        (at + limit, true),
        (at + limit + 1, false),
    ] {
        let change = upsert(edit(1, time));
        let events = [upsert(create()), deletion(at, [&create()]), change];
        agree(&events, is_kept);
    }
}

// A document that came back long ago and is edited since lies far from its first deletion. Somebody
// deletes it again while a colleague changes it, and the change keeps it.
#[test]
fn long_life_stays() {
    let first = deletion(10 * DAY, [&create()]);
    let (back, later) = (edit(1, 11 * DAY), edit(2, 109 * DAY));
    let second = deletion(110 * DAY, [&create(), &back, &later]);
    let ended = [create(), back, later].map(upsert);
    let ended = [&ended[..], &[first, second]].concat();
    agree(&ended, false);
    let change = upsert(edit(3, 110 * DAY + 1));
    agree(&[&ended[..], &[change]].concat(), true);
}

// Each deletion needs a change of its own near to it. One that is near to the second deletion only
// does not bring back what the first one had ended.
#[test]
fn deletions_judged_alone() {
    let (early, late) = (edit(1, 11 * DAY), edit(2, 31 * DAY));
    let first = deletion(10 * DAY, [&create()]);
    let second = deletion(30 * DAY, [&create(), &early]);
    let hidden = [upsert(create()), first, second];
    agree(&[&hidden[..], &[upsert(late.clone())]].concat(), false);
    let changes = [early.clone(), late.clone()].map(upsert);
    agree(&[&hidden[..], &changes].concat(), true);

    // Both changes count, also when one transaction accepts them.
    for together in orders(&[early, late]) {
        let mut holder = Holder::after(&hidden);
        assert!(holder.is_deleted());
        holder.admit_together(&together);
        assert!(!holder.is_deleted() && holder.is_listed(), "{together:?}");
    }
}

// Random edits and deletions of a month, where each deletion had seen some of the edits. In every
// order they end as the rule says: a deletion is overruled by an edit that it had not seen, at most
// seven days apart, and the document stays if all are and one edit is unknown to every deletion.
#[test]
fn random_sets_agree() {
    let mut random = 7_u64;
    let mut below = |bound: u64| {
        random = random.wrapping_mul(6_364_136_223_846_793_005);
        random = random.wrapping_add(1_442_695_040_888_963_407);
        (random >> 33) % bound
    };
    let mut ends = BTreeSet::new();
    for _ in 0..200 {
        let edits = 1..=1 + below(3);
        let edits: Vec<_> = edits
            .map(|author| edit(author as u8, below(30 * DAY)))
            .collect();
        let mut deletions = Vec::new();
        for _ in 0..1 + below(3) {
            let seen: Vec<_> = edits.iter().filter(|_| below(2) == 0).collect();
            deletions.push((below(30 * DAY), seen));
        }
        let overrules = |edit: &MetadataEventRecord, at: u64, seen: &[&MetadataEventRecord]| {
            edit.occurred_at_ms.abs_diff(at) <= 7 * DAY && !seen.contains(&edit)
        };
        let overruled = deletions.iter();
        let overruled = overruled.filter(|(at, seen)| {
            let mut edits = edits.iter();
            edits.any(|edit| overrules(edit, *at, seen))
        });
        let overruled = overruled.count();
        let known = |edit| deletions.iter().any(|(_, seen)| seen.contains(&edit));
        let has_unknown = edits.iter().any(|edit| !known(edit));
        let is_kept = has_unknown && overruled == deletions.len();

        let create = create();
        let named = deletions
            .iter()
            .map(|(at, seen)| deletion(*at, [&create].into_iter().chain(seen.iter().copied())));
        let mut events: Vec<_> = named.collect();
        events.push(upsert(create.clone()));
        events.extend(edits.iter().cloned().map(upsert));
        for _ in 0..3 {
            for last in (1..events.len()).rev() {
                events.swap(last, below(last as u64 + 1) as usize);
            }
            let holder = Holder::after(&events);
            assert_eq!(holder.is_listed(), is_kept, "{events:?}");
        }
        ends.insert((is_kept, has_unknown, overruled.min(2)));
    }
    // Among them are kept ones, and ones that stay hidden though one deletion was overruled.
    assert!(ends.contains(&(true, true, 2)) && ends.contains(&(false, true, 1)));
}

// The node that accepted a change tells its author once that a deletion dropped it. Nobody hears of
// a change that the deletion had seen, or that another node accepted.
#[test]
fn dropped_change_told() {
    let by = |author: u8, node_id| {
        let user_id = UserId::local(Ulid::from_parts(4, author.into()), realm());
        let change = edit(author, DAY);
        MetadataEventRecord {
            user_id,
            node_id,
            ..change
        }
    };
    let elsewhere = iroh::SecretKey::from_bytes(&[99; 32]).public();
    let (own, seen, other) = (by(1, node()), by(2, node()), by(3, elsewhere));
    let again = MetadataEventRecord {
        user_id: own.user_id,
        ..by(4, node())
    };
    let changes = [create(), own.clone(), seen.clone(), other, again].map(upsert);
    let mut holder = Holder::after(&changes);
    let known = [&create(), &seen];
    for at in [20, 21] {
        holder.receive(&deletion(at * DAY, known));
        assert!(holder.is_deleted());
        let [notice] = &holder.notices()[..] else {
            panic!("one notice waits");
        };
        assert_eq!(notice.record.recipient, own.user_id);
        let kind = NotificationKind::ChangeDropped {
            path: own.record.document_path.clone(),
            group_id: own.record.group_id,
            document_id: own.record.document_id,
        };
        assert_eq!(notice.record.kind, kind);
    }
}

/// A checkpoint of what `clock` holds, by a node itself unless a user stated the graph anew.
fn checkpoint(at: u64, user_id: UserId, clock: VectorClock) -> MetadataEventRecord {
    let snapshot = GraphReplicaSnapshot {
        graph: GraphId::new(&create().record.graph_iri),
        clock,
        quads: Vec::new(),
    };
    MetadataEventRecord {
        user_id,
        payload: MetadataEventPayload::Checkpoint {
            snapshot: Some(Box::new(snapshot)),
        },
        ..edit(7, at)
    }
}

// A checkpoint that a node writes itself is no change of its own, so it brings nothing back. The
// graph that the migration states for an old edit is one, and a public checkpoint shows the edits
// it holds to whoever deletes, also when they never arrived alone.
#[test]
fn checkpoints_revive_nothing() {
    let held = edit(3, 25);
    let clock = VectorClock([(ActorId::from_bytes([3; 32]), 1)].into());
    let automatic = checkpoint(50, UserId::nil(realm()), clock.clone());
    let delete = deletion(40, [&create()]);
    agree(
        &[upsert(create()), delete.clone(), upsert(automatic.clone())],
        false,
    );

    let user_id = UserId::local(Ulid::from_parts(3, 3), realm());
    let restated = checkpoint(50, user_id, clock.clone());
    agree(&[upsert(create()), delete, upsert(restated.clone())], true);
    let seen = deletion(60, [&create(), &restated]);
    agree(&[upsert(create()), upsert(restated), seen], false);

    let seen = deletion(60, [&create(), &automatic]);
    agree(&[upsert(create()), upsert(held.clone()), seen], false);
    // The graph of a private one is not joined, so nobody saw what it holds.
    let mut private = automatic;
    private.record.public = false;
    let unseen = deletion(60, [&create(), &private]);
    agree(&[upsert(create()), upsert(held), unseen], true);
}
