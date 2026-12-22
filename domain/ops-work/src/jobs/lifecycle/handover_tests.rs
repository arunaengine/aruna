//! Call and result tests of the queue step of a former holder and the question of a new one.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, JobRecordFrame, NetEffect};
use aruna_core::events::{JobRecordPage, JobRecordRejection, PeerRequestError};
use aruna_core::heartbeat::{HeldHeartbeat, NodeHeartbeat};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    FAMILY_OUTBOX_KEYSPACE, FAMILY_PRUNE_KEYSPACE, FAMILY_RECORD_KEYSPACE, NODE_STATE_KEYSPACE,
};
use aruna_core::metadata::protocol::{JobPageReply, MetadataTransportMessage, decode_message};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::{
    JobFamilyId, JobFamilyRecord, JobRecordEnvelope, JobRecordKind, PhysicalExecutionState,
    SubmissionId,
};
use aruna_core::structs::execution::job::prune::FamilyTombstone;
use aruna_core::structs::execution::job::record_keys::{
    cursor_of, handover_key, prune_rows, prune_slot_key, record_key,
};
use aruna_core::structs::execution::job::record_rows::{
    OutboxEntry, PendingNeed, from_bytes, to_bytes,
};
use aruna_core::structs::storage::node_info::NodeUtilization;
use aruna_core::types::{Key, Value};

use super::{AskFormerOperation, QueueFamiliesOperation, QueueFamilyOperation, shard_for_subject};
use crate::jobs::records::RecordStoreError;
use crate::jobs::records::admit::Admission;
use crate::jobs::records::append::AppendOutcome;
use crate::tests::peers::{failed_answer, peer_answer};
use crate::tests::records::{CUTOVER, CUTOVER_MS, Family, REALM, node, secret};

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn rows(keys: Vec<Key>, next: Option<Key>) -> IoResult {
    let rows = keys.into_iter().map(|key| (key, Value::from(Vec::new())));
    IoResult::Page {
        rows: rows.collect(),
        next,
    }
}

fn space_of<T: std::fmt::Debug>(next: Result<Next<T>, IoError>) -> &'static str {
    match next {
        Ok(Next::Call(IoCall::Page { space, .. })) => space,
        other => panic!("expected a page, got {other:?}"),
    }
}

/// The question of node 3, which the cutover made a holder, about every request of the family.
fn asking(family: &Family, fresh: &BTreeMap<NodeId, HeldHeartbeat>) -> Option<AskFormerOperation> {
    AskFormerOperation::new(
        &family.config,
        node(3),
        (family.submission_id, None),
        fresh,
        5,
    )
}

/// The peer a page question goes to, checked to name the cutover.
fn asked(next: Result<Next<bool>, IoError>) -> NodeId {
    let (peer, left_in) = question(next);
    assert_eq!(left_in, Some(CUTOVER));
    peer
}

/// The peer a page question goes to and the cutover it names.
fn question(next: Result<Next<bool>, IoError>) -> (NodeId, Option<ulid::Ulid>) {
    let Ok(Next::Call(IoCall::Effect(effect))) = next else {
        panic!("expected a question, got {next:?}");
    };
    let Effect::Net(NetEffect::MetadataRequest(request)) = *effect else {
        panic!("a question goes over the metadata transport");
    };
    let message = decode_message(&request.frame).expect("question decodes");
    let MetadataTransportMessage::ForwardRecordPage { left_in, .. } = message else {
        panic!("a former holder is asked for a page");
    };
    (request.peer, left_in)
}

fn page_of(records: &[JobRecordEnvelope], more: bool) -> MetadataTransportMessage {
    let frames = (records.iter())
        .map(|record| JobRecordFrame::new(record.clone()).expect("bounded record"))
        .collect();
    let last = records.last().filter(|_| more);
    MetadataTransportMessage::ForwardedRecordPage {
        result: Ok(JobPageReply {
            page: JobRecordPage::new(frames).expect("bounded page"),
            next: last.map(|record| cursor_of(&record.key()).expect("bounded cursor")),
        }),
    }
}

fn appended(record: &JobRecordEnvelope, admission: Admission) -> IoResult {
    child(Ok::<_, RecordStoreError>(AppendOutcome {
        key: record.key(),
        digest: [0; 32],
        admission,
        admitted: 0,
        deferred: false,
    }))
}

fn heartbeat(node_id: NodeId) -> HeldHeartbeat {
    HeldHeartbeat {
        node_id,
        heartbeat: NodeHeartbeat {
            realm_id: REALM,
            epoch: Default::default(),
            sequence: 1,
            utilization: NodeUtilization {
                storage_bytes_used: 0,
                documents_held: None,
                load_permille: None,
                heartbeat_at_ms: 0,
                download_slots: None,
                storage_capacity_bytes: None,
            },
            availability: Vec::new(),
            reservation: Default::default(),
            demand: Default::default(),
            jobs: None,
        },
        age_ms: 0,
        received_at_ms: 0,
    }
}

// Only a holder a cutover replaced queues families, and only until it reported drained.
#[test]
fn departed_queues_families() {
    let queue = |family: &Family, seed| QueueFamiliesOperation::new(&family.config, node(seed), 5);
    assert!(queue(&Family::new([60; 32]), 1).is_none());
    let moved = Family::new([60; 32]).moved(&[1, 2], &[2, 3]);
    assert!(queue(&moved, 1).is_some());
    assert!(queue(&moved, 2).is_none(), "the cutover kept this holder");
    assert!(queue(&moved, 3).is_none());
    assert!(queue(&moved.drained(1), 1).is_none());
}

// The families of the moved bucket are queued one by one, then the bucket is marked and the
// marks of forgotten cutovers go. A bucket already marked queues nothing.
#[test]
fn marks_after_queueing() {
    let family = Family::new([61; 32]).moved(&[1, 2], &[3]);
    let mark = handover_key(CUTOVER, family.placement.shard);
    let forgotten = handover_key(ulid::Ulid(9), 0);
    let queue = || QueueFamiliesOperation::new(&family.config, node(1), 5).expect("a hand over");

    let mut done = queue();
    assert_eq!(space_of(done.first()), NODE_STATE_KEYSPACE);
    let marked = rows(vec![mark.clone()], None);
    assert_eq!(done.next(marked), Ok(Next::Done(())));

    let mut open = queue();
    open.first().expect("the marks are read");
    let slots = open.next(rows(vec![forgotten.clone()], None));
    assert_eq!(space_of(slots), FAMILY_PRUNE_KEYSPACE);
    let strategy = (family.config.strategy(&family.placement.strategy_id)).expect("a strategy");
    let other = (0..=u8::MAX)
        .map(|seed| JobFamilyId {
            submission_id: SubmissionId([seed; 32]),
            request_digest: [1; 32],
        })
        .find(|other| {
            let shard = shard_for_subject(&other.submission_id.0, strategy.shard_count);
            shard != family.placement.shard
        });
    let other = prune_slot_key(&other.expect("a family of another bucket"));
    let own = prune_slot_key(&family.family());
    let queueing = QueueFamilyOperation::new(family.family(), 5);
    let queueing = IoCall::retry(queueing, &family.family().to_bytes());
    let first = open.next(rows(vec![other.clone(), own], Some(other.clone())));
    assert_eq!(first, Ok(Next::Call(queueing)));
    let more = open.next(child(Ok::<_, IoError>(())));
    assert_eq!(space_of(more), FAMILY_PRUNE_KEYSPACE);
    let write = vec![(NODE_STATE_KEYSPACE, mark, Value::from(Vec::new()))];
    assert_eq!(
        open.next(rows(vec![other], None)),
        Ok(Next::Call(IoCall::Write(write)))
    );
    let sweep = vec![(NODE_STATE_KEYSPACE, forgotten)];
    assert_eq!(
        open.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(sweep)))
    );
    assert_eq!(open.next(IoResult::Done), Ok(Next::Done(())));

    // A family that could not be queued leaves the bucket without its mark.
    let mut failing = queue();
    failing.first().expect("the marks are read");
    failing
        .next(rows(Vec::new(), None))
        .expect("the slots are read");
    failing
        .next(rows(vec![prune_slot_key(&family.family())], None))
        .expect("the family is queued");
    let failed = failing.next(child(Err::<(), _>(IoError::Conflict)));
    assert_eq!(failed, Err(IoError::Conflict));
}

// Every record of a family is queued behind the ones that were never offered, with the family's
// prune slot moved. A family that is being pruned, or has no accepted spec, is left alone.
#[test]
fn queues_whole_family() {
    let family = Family::new([62; 32]);
    let records = family.run(1, 0, PhysicalExecutionState::Running);
    let keys: Vec<Key> = (records.iter())
        .map(|record| record_key(&record.key()))
        .collect();
    let mut queue = QueueFamilyOperation::new(family.family(), 5);
    assert!(matches!(queue.first(), Ok(Next::Call(IoCall::Read(_)))));
    let page = queue.next(IoResult::Values(vec![None]));
    assert_eq!(space_of(page), FAMILY_RECORD_KEYSPACE);
    let more = queue.next(rows(keys[..3].to_vec(), Some(keys[2].clone())));
    assert_eq!(space_of(more), FAMILY_RECORD_KEYSPACE);
    let Ok(Next::Call(IoCall::Write(written))) = queue.next(rows(keys[3..].to_vec(), None)) else {
        panic!("the family is queued in one write");
    };
    assert_eq!(written[..2], prune_rows(&family.family(), 5));
    let queued: Vec<Key> = (written[2..].iter()).map(|row| row.1.clone()).collect();
    assert_eq!(queued, keys);
    for (space, _, value) in &written[2..] {
        let entry = from_bytes::<OutboxEntry>(value).expect("entry decodes");
        assert_eq!((*space, entry.next_holder), (FAMILY_OUTBOX_KEYSPACE, 1));
        assert!(entry.delivered.is_empty());
    }
    assert_eq!(queue.next(IoResult::Done), Ok(Next::Done(())));

    let tombstone = FamilyTombstone {
        pruned_at_ms: 4,
        last_record_ms: 3,
        finished: false,
        created_by: None,
        aliases: Vec::new(),
    };
    let row = Value::from(to_bytes(&tombstone).expect("tombstone encodes"));
    let mut pruning = QueueFamilyOperation::new(family.family(), 5);
    pruning.first().expect("the tombstone is read");
    let skipped = pruning.next(IoResult::Values(vec![Some(row)]));
    assert_eq!(skipped, Ok(Next::Done(())));
    for unaccepted in [vec![keys[5].clone()], Vec::new()] {
        let mut queue = QueueFamilyOperation::new(family.family(), 5);
        queue.first().expect("the tombstone is read");
        queue
            .next(IoResult::Values(vec![None]))
            .expect("the records are read");
        assert_eq!(queue.next(rows(unaccepted, None)), Ok(Next::Done(())));
    }
}

// A holder without a cutover, and one the cutover kept, has nobody to ask.
#[test]
fn only_newcomers_ask() {
    let silent = BTreeMap::new();
    assert!(asking(&Family::new([63; 32]), &silent).is_none());
    assert!(asking(&Family::new([63; 32]).moved(&[1, 3], &[3]), &silent).is_none());
    let replaced = Family::new([63; 32]).moved(&[1, 2], &[3]);
    assert!(asking(&replaced, &silent).is_some());
    assert!(asking(&replaced.drained(1).drained(2), &silent).is_none());
    let kept = Family::new([63; 32]).moved(&[1, 2], &[2, 3]);
    assert!(asking(&kept, &silent).is_some());
    assert!(asking(&kept.drained(1), &silent).is_none());
}

// A replaced holder that reports is asked although a kept one answered, since a claim may still
// wait in its outbox. Only its missing answer is made up for.
#[test]
fn healthy_holder_asked() {
    let family = Family::new([69; 32]).moved(&[1, 2], &[2, 3]);
    let alive = [1, 2].map(|seed| (node(seed), heartbeat(node(seed))));
    let claim = &family.run(1, 0, PhysicalExecutionState::Running)[1];
    let answers = [
        peer_answer(node(1), &page_of(std::slice::from_ref(claim), false)),
        failed_answer(node(1), PeerRequestError::TimedOut),
    ];
    let [pulled, missed] = answers.map(|answer| {
        let mut ask = asking(&family, &BTreeMap::from(alive.clone())).expect("a question");
        assert_eq!(question(ask.first()), (node(2), None));
        let next = ask.next(peer_answer(node(2), &page_of(&[], false)));
        assert_eq!(asked(next), node(1));
        ask.next(answer)
    });
    assert!(matches!(pulled, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(missed, Ok(Next::Done(true)));
}

// A holder the cutover kept makes up for a silent one, and so do the replaced ones together.
// Without either answer the family may be known elsewhere, silent holders or not.
#[test]
fn kept_holder_answers() {
    let family = Family::new([68; 32]).moved(&[1, 2], &[2, 3]);
    let ask = |alive: &[u8]| {
        let fresh = (alive.iter()).map(|seed| (node(*seed), heartbeat(node(*seed))));
        let fresh = fresh.collect::<BTreeMap<_, _>>();
        (asking(&family, &fresh).expect("a question"), fresh)
    };
    let nothing = |peer| peer_answer(peer, &page_of(&[], false));
    let lost = |peer| failed_answer(peer, PeerRequestError::TimedOut);
    let (kept, replaced) = ((node(2), None), (node(1), Some(CUTOVER)));

    for skip in [false, true] {
        let (mut alone, fresh) = ask(&[2]);
        if skip {
            alone = alone.unless_silent(&fresh);
        }
        assert_eq!(question(alone.first()), kept);
        assert_eq!(alone.next(nothing(node(2))), Ok(Next::Done(true)));
    }
    let (mut only, fresh) = ask(&[1]);
    only = only.unless_silent(&fresh);
    assert_eq!(question(only.first()), replaced);
    assert_eq!(only.next(nothing(node(1))), Ok(Next::Done(true)));

    for (answer, complete) in [(nothing(node(1)), true), (lost(node(1)), false)] {
        let (mut second, _) = ask(&[1, 2]);
        assert_eq!(question(second.first()), kept);
        assert_eq!(question(second.next(lost(node(2)))), replaced);
        assert_eq!(second.next(answer), Ok(Next::Done(complete)));
    }
    let (silent, fresh) = ask(&[]);
    assert_eq!(silent.unless_silent(&fresh).first(), Ok(Next::Done(false)));
}

// Every page of every former holder is appended here before the answer counts as complete.
#[test]
fn pulls_every_page() {
    let family = Family::new([64; 32]).moved(&[1, 2], &[3]);
    let records = family.run(1, 0, PhysicalExecutionState::Running);
    let mut ask = asking(&family, &BTreeMap::new()).expect("a question");
    let first = asked(ask.first());
    let reply = page_of(&records[..1], true);
    let append = ask.next(peer_answer(first, &reply));
    assert!(matches!(append, Ok(Next::Call(IoCall::Child(_)))));
    let again = asked(ask.next(appended(&records[0], Admission::Authentic)));
    assert_eq!(again, first, "the next page comes from the same holder");
    ask.next(peer_answer(first, &page_of(&records[1..2], false)))
        .expect("the second page is appended");
    let second = asked(ask.next(appended(&records[1], Admission::Duplicate)));
    assert_ne!(second, first);
    let empty = page_of(&[], false);
    assert_eq!(ask.next(peer_answer(second, &empty)), Ok(Next::Done(true)));
}

// A former holder that is gone, or did not see the cutover yet, leaves the answer open, and so
// does a record that still waits here.
#[test]
fn missing_answer_open() {
    let family = Family::new([65; 32]).moved(&[1], &[3]);
    let refused = MetadataTransportMessage::ForwardedRecordPage {
        result: Err(JobRecordRejection::NotHolder),
    };
    let answers = [
        failed_answer(node(1), PeerRequestError::TimedOut),
        peer_answer(node(1), &refused),
    ];
    for answer in answers {
        let mut ask = asking(&family, &BTreeMap::new()).expect("a question");
        assert_eq!(asked(ask.first()), node(1));
        assert_eq!(ask.next(answer), Ok(Next::Done(false)));
    }

    let record = &family.run(1, 0, PhysicalExecutionState::Running)[1];
    let mut ask = asking(&family, &BTreeMap::new()).expect("a question");
    ask.first().expect("a question");
    ask.next(peer_answer(
        node(1),
        &page_of(std::slice::from_ref(record), false),
    ))
    .expect("the record is appended");
    let waits = Admission::Pending(PendingNeed::Evidence(JobRecordKind::Spec));
    assert_eq!(ask.next(appended(record, waits)), Ok(Next::Done(false)));
}

// A caller that must not wait gives up at once while a former holder is silent.
#[test]
fn silent_holder_skipped() {
    let family = Family::new([66; 32]).moved(&[1], &[3]);
    let silent = BTreeMap::new();
    let mut ask = asking(&family, &silent).expect("a question");
    ask = ask.unless_silent(&silent);
    assert_eq!(ask.first(), Ok(Next::Done(false)));
    let alive = BTreeMap::from([(node(1), heartbeat(node(1)))]);
    let ask = asking(&family, &alive).expect("a question");
    assert_eq!(asked(ask.unless_silent(&alive).first()), node(1));
}

// A family is new to the former holders only when a current holder admitted it after the
// cutover; an older one, or a late one of a former holder, may have a launch only they know.
#[test]
fn inherited_family_asked() {
    let family = Family::new([67; 32]).moved(&[1], &[3]);
    let ask = asking(&family, &BTreeMap::new()).expect("a question");
    let view = family.view();
    let spec_by = |seed: u8, created_at_ms| {
        let mut spec = family.spec_for(family.job_id, node(seed));
        spec.created_at_ms = created_at_ms;
        let spec = spec.store_digest().expect("spec digest stored");
        family.sign(&secret(seed), JobFamilyRecord::Spec(Box::new(spec)))
    };
    let later = CUTOVER_MS + 1;
    assert!(ask.may_add(&view, &[spec_by(1, 1_000)]));
    assert!(ask.may_add(&view, &[spec_by(1, later)]));
    assert!(ask.may_add(&view, &[spec_by(3, CUTOVER_MS)]));
    assert!(ask.may_add(&view, &[spec_by(3, later), spec_by(1, 1_000)]));
    assert!(!ask.may_add(&view, &[spec_by(3, later)]));
    assert!(!ask.may_add(&view, &[]));
}

/// The question of node 5, the only holder after two complete cutovers, about the family.
fn asking_last(family: &Family) -> Option<AskFormerOperation> {
    let ids = (family.submission_id, None);
    AskFormerOperation::new(&family.config, node(5), ids, &BTreeMap::new(), 5)
}

// The holder after two cutovers asks the former holders of both. One that died in the first
// leaves every answer open until it leaves the realm; one that handed over is not asked again.
#[test]
fn dead_holder_blocks() {
    let realm = || {
        let family = Family::with_local([68; 32], Some(node(5)));
        family.moved(&[1, 2], &[3]).drained(1).moved(&[3], &[5])
    };
    let later = ulid::Ulid(CUTOVER.0 + 1);
    let nothing = || peer_answer(node(3), &page_of(&[], false));
    let mut ask = asking_last(&realm()).expect("a question");
    assert_eq!(question(ask.first()), (node(3), Some(later)));
    assert_eq!(question(ask.next(nothing())), (node(2), Some(CUTOVER)));
    let lost = failed_answer(node(2), PeerRequestError::TimedOut);
    assert_eq!(ask.next(lost), Ok(Next::Done(false)));

    let mut ask = asking_last(&realm().without(2)).expect("a question");
    assert_eq!(question(ask.first()), (node(3), Some(later)));
    assert_eq!(ask.next(nothing()), Ok(Next::Done(true)));
    assert!(asking_last(&realm().without(2).drained(3)).is_none());
}
