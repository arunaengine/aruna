//! Tests ordered sub-batch publishing: sync after publish, held and blocked rows, retries.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentSyncPublish, DocumentSyncRevision, DocumentTarget,
};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord};
use aruna_core::document_apply::ApplyError;
use aruna_core::events::ShardNetEvent;
use aruna_core::structs::placement::record::PlacementRef;
use std::collections::BTreeMap;

use crate::node::outbox::finish_batch::FinishBatchOperation;
use aruna_ops_identity::sync::outbox::cleanup::{Lineages, standing};
use aruna_ops_identity::sync::outbox::record::new_identified_record;

fn serving() -> (NodeId, RealmId) {
    let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
    (node, RealmId::from_bytes([3; 32]))
}

fn batch(name: &[u8]) -> DrainSubBatch {
    let peer = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let target = DocumentTarget::RealmConfig {
        realm_id: RealmId::from_bytes([3; 32]),
    };
    let event_id = ulid::Ulid::from_parts(1, 1);
    let current = DocumentSyncRevision {
        generation: 1,
        event_id,
        actor: peer,
        updated_at_ms: 1,
    };
    let change = DocumentChange {
        base: None,
        current,
        kind: DocumentChangeKind::Delete,
        placement: PlacementRef::NIL,
    };
    let document = DocumentSyncPublish::Delete {
        event_id,
        target: target.clone(),
        change,
        allow_genesis: false,
    };
    DrainSubBatch {
        peers: vec![peer],
        documents: vec![document],
        topics: vec![TopicId::hash(name)],
        origins: vec![None],
        targets: vec![target],
        record_keys: vec![name.to_vec()],
        stamps: vec![RowStamp {
            lineage: Some(lineage(name)),
            digest: Some(lineage(name)),
            settled: false,
        }],
    }
}

fn lineage(name: &[u8]) -> [u8; 32] {
    *blake3::hash(name).as_bytes()
}

/// A stored outbox record for the batch record `one`.
fn outbox_record() -> DocumentOutboxRecord {
    let actor = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let event_id = ulid::Ulid::from_parts(1, 1);
    let current = DocumentSyncRevision {
        generation: 1,
        event_id,
        actor,
        updated_at_ms: 1,
    };
    let change = DocumentChange {
        base: None,
        current,
        kind: DocumentChangeKind::Delete,
        placement: PlacementRef::NIL,
    };
    let target = DocumentTarget::RealmConfig {
        realm_id: RealmId::from_bytes([3; 32]),
    };
    let event = DocumentOutboxEvent::Delete { change };
    new_identified_record(
        event_id,
        actor,
        target,
        Vec::new(),
        event,
        PlacementRef::NIL,
        false,
    )
}

/// What the run keeps of the publication of the record `name` from [`batch`].
fn kept(key: &[u8], name: &[u8]) -> (Vec<u8>, Publication) {
    let (lineage, digest) = (lineage(name), lineage(name));
    (key.to_vec(), Publication { lineage, digest })
}

fn net(event: DocumentNetEvent) -> IoResult {
    IoResult::Event(Box::new(Event::Net(NetEvent::DocumentSync(event))))
}

/// The publish answer for a one-entry batch appended on the lineage of `name`.
fn appended(name: &[u8]) -> IoResult {
    net(DocumentNetEvent::DocumentsPublished {
        targets: Vec::new(),
        lineages: vec![Some(lineage(name))],
        settled: Vec::new(),
    })
}

// A published batch syncs after its publish, and its records count as published and deleted.
#[test]
fn published_batch_synced() {
    let mut run = PublishBatchesOperation::new(serving(), vec![batch(b"one")]);
    assert!(matches!(run.first(), Ok(Next::Call(IoCall::Effect(_)))));
    let published = appended(b"one");
    assert!(matches!(
        run.next(published),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let finished = FinishedBatch {
        deleted: vec![b"one".to_vec()],
        ..FinishedBatch::default()
    };
    let synced = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(finished)));
    let Ok(Next::Done(done)) = run.next(synced) else {
        panic!("the batches finish");
    };
    assert_eq!(done.published, vec![kept(b"one", b"one")]);
    assert_eq!(done.deleted, vec![b"one".to_vec()]);
}

// Only the row of a record whose event leaves nothing but its sync may go with the event. It then
// counts as deleted, leaves no evidence, and its sync still runs.
#[test]
fn settled_row_counted() {
    let mut joined = batch(b"one");
    let mut plain = batch(b"two");
    let document_id = ulid::Ulid::from_parts(1, 2);
    plain.targets = vec![DocumentTarget::GitRecord {
        document_id,
        event_id: document_id,
    }];
    let mut admin = batch(b"three");
    admin.targets = plain.targets.clone();
    admin.origins = vec![Some(iroh::SecretKey::from_bytes(&[4; 32]).public())];
    for other in [plain, admin] {
        joined.documents.extend(other.documents);
        joined.topics.extend(other.topics);
        joined.origins.extend(other.origins);
        joined.targets.extend(other.targets);
        joined.record_keys.extend(other.record_keys);
        joined.stamps.extend(other.stamps);
    }
    let mut run = PublishBatchesOperation::new(serving(), vec![joined]);
    let Ok(Next::Call(IoCall::Effect(effect))) = run.first() else {
        panic!("the batch publishes");
    };
    let Effect::Net(NetEffect::DocumentSync(DocumentEffect::PublishDocuments { rows, .. })) =
        *effect
    else {
        panic!("expected a publish");
    };
    let row = SettledRow {
        key: b"two".to_vec().into(),
        digest: lineage(b"two"),
    };
    assert_eq!(rows, vec![None, Some(row), None]);
    let names: [&[u8]; 3] = [b"one", b"two", b"three"];
    let published = net(DocumentNetEvent::DocumentsPublished {
        targets: Vec::new(),
        lineages: names.map(|name| Some(lineage(name))).to_vec(),
        settled: vec![1],
    });
    let sync = run.next(published);
    assert!(matches!(sync, Ok(Next::Call(IoCall::Child(_)))));
    let synced = Ok::<_, IoError>(FinishedBatch::default());
    let Ok(Next::Done(done)) = run.next(IoResult::Child(ChildOutcome::new(synced))) else {
        panic!("the batch finishes");
    };
    let left = [names[0], names[2]].map(|name| kept(name, name));
    assert_eq!(done.published, left);
    assert_eq!(done.deleted, vec![b"two".to_vec()]);
    assert_eq!(done.outcome.deleted, 1);
}

// Nobody waits on the topic, but the page read its lineage. Should another history replace it before
// the publish, an event that has to go out again there must not come after this one.
#[test]
fn page_binds_lineage() {
    let mut run = PublishBatchesOperation::new(serving(), vec![batch(b"one")]);
    let Ok(Next::Call(IoCall::Effect(effect))) = run.first() else {
        panic!("the batch publishes");
    };
    let Effect::Net(NetEffect::DocumentSync(DocumentEffect::PublishDocuments { expected, .. })) =
        *effect
    else {
        panic!("expected a publish");
    };
    assert_eq!(expected, vec![Some(lineage(b"one"))]);
}

// A record published onto a topic its publish created has no lineage before the publish; the
// lineage the adapter appended it on becomes its evidence, without another query.
#[test]
fn missing_lineage_filled() {
    let mut first = batch(b"one");
    first.stamps[0].lineage = None;
    let mut run = PublishBatchesOperation::new(serving(), vec![first]);
    run.first().unwrap();
    let sync = run.next(appended(b"one"));
    assert!(matches!(sync, Ok(Next::Call(IoCall::Child(_)))));
    let synced = Ok::<_, IoError>(FinishedBatch::default());
    let Ok(Next::Done(done)) = run.next(IoResult::Child(ChildOutcome::new(synced))) else {
        panic!("the batch finishes");
    };
    assert_eq!(done.published, vec![kept(b"one", b"one")]);
}

// A record keeps the lineage it was appended on as evidence and finish guard, not the one
// the drain read; once its topic moves on, the finish keeps it as lost and it publishes again.
#[test]
fn moved_append_republishes() {
    let (appended, moved, topic) = ([7; 32], [8; 32], TopicId::hash(b"one"));
    let mut run = PublishBatchesOperation::new(serving(), Vec::new());
    run.publishing = Some(batch(b"one"));
    let event = DocumentNetEvent::DocumentsPublished {
        targets: Vec::new(),
        lineages: vec![Some(appended)],
        settled: Vec::new(),
    };
    run.published(Some(Event::Net(NetEvent::DocumentSync(event))));
    let digest = lineage(b"one");
    let publication = Publication {
        lineage: appended,
        digest,
    };
    assert_eq!(run.out.published, vec![(b"one".to_vec(), publication)]);
    let Some(awaiting) = run.awaiting.take() else {
        panic!("the batch awaits its sync");
    };
    let reconciled = DocumentNetEvent::DocumentsReconciled {
        applied: 0,
        targets: Vec::new(),
        metadata_create_events: Vec::new(),
        metadata_graph_tombstones: Vec::new(),
        failed: None,
    };
    let synced = Event::Net(NetEvent::DocumentSync(reconciled));
    let (keys, outcome) = (
        (vec![b"one".to_vec()], Vec::new()),
        DrainSyncOutcome::default(),
    );
    let generation = ulid::Ulid::from_parts(1, 1);
    let mut finish = FinishBatchOperation::new(None, generation, keys, synced, outcome)
        .guarded(vec![(topic, awaiting.stamp(0))]);
    finish.first().unwrap();
    finish
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(()))))
        .unwrap();
    finish
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true))))
        .unwrap();
    let root = Event::Net(NetEvent::Shard(Box::new(ShardNetEvent::Root(Ok(moved)))));
    let results = vec![GroupResult::Done(Box::new(root))];
    finish
        .next(IoResult::Group(GroupEvent::Finished { results }))
        .unwrap();
    let none = Ok::<Vec<Vec<u8>>, ApplyError>(Vec::new());
    let Ok(Next::Done(finished)) = finish.next(IoResult::Child(ChildOutcome::new(none))) else {
        panic!("the finish keeps the row");
    };
    assert!(finished.deleted.is_empty());
    assert_eq!(finished.lost, vec![0]);
    let published = BTreeMap::from([(b"one".to_vec(), publication)]);
    let lineages = Lineages::from([(topic, Some(moved))]);
    let digests = BTreeMap::from([(b"one".to_vec(), digest)]);
    let records = [(b"one".to_vec(), outbox_record(), topic)];
    assert!(standing(&published, &records, (&lineages, &digests)).is_empty());
}

// A batch sharing an admin origin with the one before it waits for that sync instead of
// publishing beside it, and a failed sync there holds it before it publishes.
#[test]
fn shared_origin_waits() {
    let origin = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let (mut first, mut second) = (batch(b"one"), batch(b"two"));
    (first.origins, second.origins) = (vec![Some(origin)], vec![Some(origin)]);
    let mut run = PublishBatchesOperation::new(serving(), vec![first, second]);
    run.first().unwrap();
    let published = appended(b"one");
    let sync = run.next(published);
    assert!(matches!(sync, Ok(Next::Call(IoCall::Child(_)))));
    let mut finished = FinishedBatch::default();
    finished.outcome.retry_needed = true;
    let wait = (Some(origin), TopicId::hash(b"one"), lineage(b"one"));
    finished.outcome.sync_waits.push(wait);
    let synced = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(finished)));
    let Ok(Next::Done(done)) = run.next(synced) else {
        panic!("the later batch is held");
    };
    assert_eq!(done.published, vec![kept(b"one", b"one")]);
    assert!(done.outcome.retry_needed);
}

// A batch whose rows are all gone holds nothing back: the next one publishes beside its sync, also
// on the same topic. One row that is left makes the next batch wait again.
#[test]
fn settled_batch_overlaps() {
    let two_rows = || {
        let (mut first, other) = (batch(b"one"), batch(b"two"));
        first.documents.extend(other.documents);
        first.topics.extend(other.topics);
        first.origins.extend(other.origins);
        first.targets.extend(other.targets);
        first.record_keys.extend(other.record_keys);
        first.stamps.extend(other.stamps);
        first
    };
    for (settled, beside) in [(vec![0, 1], true), (vec![0], false), (vec![1], true)] {
        let batches = vec![two_rows(), batch(b"two")];
        let mut run = PublishBatchesOperation::new(serving(), batches);
        run.first().unwrap();
        let published = net(DocumentNetEvent::DocumentsPublished {
            targets: Vec::new(),
            lineages: vec![Some(lineage(b"one")), Some(lineage(b"two"))],
            settled: settled.clone(),
        });
        let turn = run.next(published);
        match beside {
            true => assert!(
                matches!(&turn, Ok(Next::Call(IoCall::Group(group))) if group.members.len() == 2),
                "{settled:?} left {turn:?}"
            ),
            false => assert!(
                matches!(turn, Ok(Next::Call(IoCall::Child(_)))),
                "{settled:?} left {turn:?}"
            ),
        }
    }
}

// The sync of a batch without rows breaks off while the next batch of its topic publishes: the
// event of that one is in the oplog, and its row stays for a retry that only syncs.
#[test]
fn broken_sync_retries() {
    let batches = vec![batch(b"one"), batch(b"one")];
    let mut run = PublishBatchesOperation::new(serving(), batches);
    run.first().unwrap();
    let published = net(DocumentNetEvent::DocumentsPublished {
        targets: Vec::new(),
        lineages: vec![Some(lineage(b"one"))],
        settled: vec![0],
    });
    assert!(matches!(
        run.next(published),
        Ok(Next::Call(IoCall::Group(_)))
    ));
    let IoResult::Event(event) = appended(b"one") else {
        panic!("a publish answers with an event");
    };
    let members = [GroupResult::Done(event), GroupResult::Unfinished];
    for (index, result) in members.into_iter().enumerate() {
        let member = IoResult::Group(GroupEvent::Member { index, result });
        assert_eq!(run.next(member), Ok(Next::Wait));
    }
    let Ok(Next::Done(done)) = run.next(IoResult::Group(GroupEvent::Closed)) else {
        panic!("the later batch waits for the retry");
    };
    assert_eq!(done.deleted, vec![b"one".to_vec()]);
    assert_eq!(done.published, vec![kept(b"one", b"one")]);
    assert!(done.outcome.retry_needed);
}

// A successor on one waiting topic is held while its origin also waits on another topic.
#[test]
fn split_waits_held() {
    let origin = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let (mut first, mut second) = (batch(b"one"), batch(b"one"));
    (first.origins, second.origins) = (vec![Some(origin)], vec![Some(origin)]);
    second.record_keys = vec![b"later".to_vec()];
    let mut run = PublishBatchesOperation::new(serving(), vec![first, second]);
    run.first().unwrap();
    let published = appended(b"one");
    run.next(published).unwrap();
    let mut finished = FinishedBatch::default();
    finished.outcome.retry_needed = true;
    let waits = [TopicId::hash(b"one"), TopicId::hash(b"two")];
    let waits = waits.map(|topic| (Some(origin), topic, lineage(b"one")));
    finished.outcome.sync_waits = waits.to_vec();
    let synced = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(finished)));
    let Ok(Next::Done(done)) = run.next(synced) else {
        panic!("the successor is held");
    };
    assert!(done.outcome.retry_needed);
}

// A row held by its origin's wait on another topic blocks that origin for the later rows
// of the same batch, so a same-topic successor of that origin stays behind it.
#[test]
fn held_row_blocks() {
    let origin = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let mut first = batch(b"one");
    first.origins = vec![Some(origin)];
    let (mut second, mut later) = (batch(b"two"), batch(b"one"));
    later.record_keys = vec![b"later".to_vec()];
    second.documents.append(&mut later.documents);
    second.topics.append(&mut later.topics);
    second.origins = vec![Some(origin), Some(origin)];
    second.targets.append(&mut later.targets);
    second.record_keys.append(&mut later.record_keys);
    second.stamps.append(&mut later.stamps);
    let mut run = PublishBatchesOperation::new(serving(), vec![first, second]);
    run.first().unwrap();
    let published = appended(b"one");
    run.next(published).unwrap();
    let mut finished = FinishedBatch::default();
    finished.outcome.retry_needed = true;
    finished.outcome.sync_waits = vec![(Some(origin), TopicId::hash(b"one"), lineage(b"one"))];
    let synced = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(finished)));
    let Ok(Next::Done(done)) = run.next(synced) else {
        panic!("both rows of the second batch are held");
    };
    assert!(done.outcome.blocked_topics.contains(&TopicId::hash(b"two")));
    assert!(done.outcome.blocked_origins.contains(&origin));
}

// A failed sync holds no later record on its own topic: the record is in the oplog, and the
// later record's sync carries it in order, also past a peer that stays unreachable.
#[test]
fn same_topic_proceeds() {
    let origin = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let (mut first, mut second) = (batch(b"one"), batch(b"one"));
    (first.origins, second.origins) = (vec![Some(origin)], vec![Some(origin)]);
    second.record_keys = vec![b"later".to_vec()];
    let mut run = PublishBatchesOperation::new(serving(), vec![first, second]);
    run.first().unwrap();
    let published = appended(b"one");
    let sync = run.next(published);
    assert!(matches!(sync, Ok(Next::Call(IoCall::Child(_)))));
    let mut finished = FinishedBatch::default();
    finished.outcome.retry_needed = true;
    let wait = (Some(origin), TopicId::hash(b"one"), lineage(b"one"));
    finished.outcome.sync_waits.push(wait);
    let synced = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(finished)));
    let Ok(Next::Call(IoCall::Effect(effect))) = run.next(synced) else {
        panic!("the successor publishes");
    };
    let Effect::Net(NetEffect::DocumentSync(DocumentEffect::PublishDocuments { expected, .. })) =
        *effect
    else {
        panic!("expected a publish");
    };
    assert_eq!(expected, vec![Some(lineage(b"one"))]);
}

// A wait binds every later record on its topic to the lineage it was verified on, also one of
// another writer or without an admin origin.
#[test]
fn foreign_wait_holds() {
    let origin = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let wait = (Some(origin), TopicId::hash(b"one"), [9; 32]);
    let run = PublishBatchesOperation::new(serving(), vec![batch(b"one")]);
    let mut run = run.waiting(vec![wait]);
    let Ok(Next::Done(done)) = run.first() else {
        panic!("the record of another writer is held");
    };
    assert!(done.outcome.blocked_topics.contains(&TopicId::hash(b"one")));
}

// A wait an earlier page verified on one lineage holds a same-topic successor once the drain
// reads another lineage for the topic; both its domains then hold.
#[test]
fn moved_wait_holds() {
    let origin = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let mut later = batch(b"one");
    later.origins = vec![Some(origin)];
    let wait = (Some(origin), TopicId::hash(b"one"), [9; 32]);
    let mut run = PublishBatchesOperation::new(serving(), vec![later]).waiting(vec![wait]);
    let Ok(Next::Done(done)) = run.first() else {
        panic!("the successor is held");
    };
    assert!(done.outcome.blocked_topics.contains(&TopicId::hash(b"one")));
    assert!(done.outcome.blocked_origins.contains(&origin));
}

// An entry the adapter published after a retried entry of its topic stays in the oplog but
// is not synced, so no peer receives it first.
#[test]
fn retried_holds_later() {
    let mut joined = batch(b"one");
    let later = batch(b"one");
    joined.documents.extend(later.documents);
    joined.topics.extend(later.topics);
    joined.origins.extend(later.origins);
    joined.targets.extend(later.targets);
    joined.record_keys.push(b"later".to_vec());
    joined.stamps.extend(later.stamps);
    let mut run = PublishBatchesOperation::new(serving(), vec![joined]);
    run.first().unwrap();
    let partial = net(DocumentNetEvent::DocumentsPartiallyPublished {
        published_indices: vec![1],
        retry_indices: vec![0],
        error: "busy".to_string(),
        lineages: vec![None, Some(lineage(b"one"))],
        settled: Vec::new(),
    });
    let Ok(Next::Done(done)) = run.next(partial) else {
        panic!("nothing is ready to sync");
    };
    assert_eq!(done.published, vec![kept(b"later", b"one")]);
    assert!(done.outcome.retry_needed);
}

// A published entry after a retried one of its topic waits and holds its origin, so a later
// entry of that origin waits too; the others and earlier entries are ready, in index order.
#[test]
fn ready_split_order() {
    let origin = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let mut joined = batch(b"one");
    let names: [&[u8]; 5] = [b"one", b"two", b"one", b"three", b"four"];
    joined.topics = names.map(TopicId::hash).to_vec();
    joined.origins = vec![None, Some(origin), Some(origin), Some(origin), None];
    let (ready, waiting) = ready_entries(&joined, &[4, 3, 2, 1, 9], &[0]);
    assert_eq!(ready, vec![1, 4]);
    assert_eq!(waiting, vec![3, 2, 9]);
}

// After a failed publish, a later sub-batch leaves out the entries of the blocked topic and
// publishes the rest.
#[test]
fn blocked_entries_skipped() {
    let mut second = batch(b"one");
    let other = batch(b"two");
    second.documents.extend(other.documents);
    second.topics.extend(other.topics);
    second.origins.extend(other.origins);
    second.targets.extend(other.targets);
    second.record_keys.extend(other.record_keys);
    second.stamps.extend(other.stamps);
    let mut run = PublishBatchesOperation::new(serving(), vec![batch(b"one"), second]);
    run.first().unwrap();
    let failed = net(DocumentNetEvent::Error {
        target: None,
        error: "down".to_string(),
    });
    let Ok(Next::Call(IoCall::Effect(effect))) = run.next(failed) else {
        panic!("the second sub-batch publishes what is not blocked");
    };
    let documents = match *effect {
        Effect::Net(NetEffect::DocumentSync(DocumentEffect::PublishDocuments {
            documents,
            ..
        })) => documents,
        _ => panic!("expected a publish"),
    };
    assert_eq!(documents.len(), 1);
}

// The second publish runs together with the first batch's sync; a failed publish blocks its
// topic and leaves its records for a retry.
#[test]
fn failed_publish_blocks() {
    let batches = vec![batch(b"one"), batch(b"two")];
    let mut run = PublishBatchesOperation::new(serving(), batches);
    run.first().unwrap();
    let published = appended(b"one");
    let Ok(Next::Call(IoCall::Group(group))) = run.next(published) else {
        panic!("the second publish runs with the first sync");
    };
    assert_eq!(group.members.len(), 2);
    let failed = DocumentNetEvent::Error {
        target: None,
        error: "down".to_string(),
    };
    let failed = Event::Net(NetEvent::DocumentSync(failed));
    let index = 0;
    let result = GroupResult::Done(Box::new(failed));
    let member = IoResult::Group(GroupEvent::Member { index, result });
    assert_eq!(run.next(member), Ok(Next::Wait));
    let finished = Ok::<_, IoError>(FinishedBatch::default());
    let finished = Event::Child(ChildOutcome::new(finished));
    let result = GroupResult::Done(Box::new(finished));
    let member = IoResult::Group(GroupEvent::Member { index: 1, result });
    assert_eq!(run.next(member), Ok(Next::Wait));
    let Ok(Next::Done(done)) = run.next(IoResult::Group(GroupEvent::Closed)) else {
        panic!("a failed publish leaves nothing to sync");
    };
    assert!(done.outcome.retry_needed);
    assert_eq!(done.outcome.blocked_topics, vec![TopicId::hash(b"two")]);
    assert_eq!(done.published, vec![kept(b"one", b"one")]);
}
