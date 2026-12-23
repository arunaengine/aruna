//! Call and result tests of one job family outbox drain pass.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_runner::testing::{RowChanges, child_changes};
use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::{Effect, JobRecordFrame, NetEffect};
use aruna_core::events::{
    Event, GroupEvent, GroupResult, JobRecordRejection, MetadataAnswer, NetEvent,
};
use aruna_core::keyspaces::{FAMILY_OUTBOX_KEYSPACE, FAMILY_RECORD_KEYSPACE, NODE_STATE_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::rows::{SettleRowsOperation, SettledRow};
use aruna_core::structs::execution::job::family::{
    ExpiryReason, JobFamilyRecord, JobRecordEnvelope, JobRecordKind,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::record_keys::record_key;
use aruna_core::structs::execution::job::record_rows::{OutboxEntry, PendingNeed, to_bytes};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::types::{Key, Value};

use super::{DrainOutboxOperation, FRESH_SCAN_PAGE, FRESH_SCAN_READS, bound_spec, scan};
use crate::jobs::lifecycle::LifecycleError;
use crate::jobs::lifecycle::cancel::{CancelRunsOperation, PublishCancelOperation};
use crate::jobs::lifecycle::fetch::PullFamilyOperation;
use crate::jobs::lifecycle::outbox::OUTBOX_DRAIN_BATCH;
use crate::jobs::records::RecordStoreError;
use crate::jobs::records::admit::Admission;
use crate::jobs::records::append::AppendOutcome;
use crate::jobs::records::family::{FamilyReadError, LoadFamilyOperation};
use crate::jobs::route::JobRouteError;
use crate::tests::records::{Family, REALM, actor, node, secret};
use aruna_core::metadata::protocol::{MetadataTransportMessage, decode_message, encode_message};

type Step = Result<Next<bool>, LifecycleError>;

fn cursor_key() -> Key {
    Key::from(b"job_family_outbox_cursor".to_vec())
}

fn config_read() -> Step {
    let config = DocumentTarget::RealmConfig { realm_id: REALM };
    Ok(Next::Call(IoCall::Read(vec![(
        config.storage_keyspace(),
        config.storage_key(),
    )])))
}

fn config_row(family: &Family) -> IoResult {
    let bytes = family
        .config
        .to_bytes(&actor(node(1)))
        .expect("config encodes");
    IoResult::Values(vec![Some(Value::from(bytes.as_slice()))])
}

fn cursor_read() -> Step {
    Ok(Next::Call(IoCall::Read(vec![(
        NODE_STATE_KEYSPACE,
        cursor_key(),
    )])))
}

fn page(keys: Vec<Key>, next: Option<Key>) -> IoResult {
    IoResult::Page {
        rows: keys
            .into_iter()
            .map(|key| (key, Value::from(b"queued".to_vec())))
            .collect(),
        next,
    }
}

fn record_read(key: &Key) -> Step {
    Ok(Next::Call(IoCall::Read(vec![(
        FAMILY_RECORD_KEYSPACE,
        key.clone(),
    )])))
}

fn cursor_write(cursor: Option<Key>) -> Step {
    let row = (NODE_STATE_KEYSPACE, cursor_key());
    Ok(Next::Call(match cursor {
        Some(value) => IoCall::Write(vec![(row.0, row.1, value)]),
        None => IoCall::Delete(vec![row]),
    }))
}

/// One signed spec record of `family`, its outbox key and its stored row.
fn queued(family: &Family) -> (Key, IoResult) {
    let envelope = family.sign(
        &family.holder,
        JobFamilyRecord::Spec(Box::new(family.spec())),
    );
    let key = record_key(&envelope.key());
    let bytes = to_bytes(&envelope).expect("record encodes");
    (
        key,
        IoResult::Values(vec![Some(Value::from(bytes.as_slice()))]),
    )
}

/// Runs a drain up to its first scan, which starts after `cursor`, with no record that was
/// never offered.
fn scanning(family: &Family, cursor: Option<Key>) -> DrainOutboxOperation {
    let mut drain = DrainOutboxOperation::new(REALM, node(1));
    assert_eq!(drain.first(), config_read());
    assert_eq!(drain.next(config_row(family)), scan(None, FRESH_SCAN_PAGE));
    assert_eq!(drain.next(page(Vec::new(), None)), cursor_read());
    let read = IoResult::Values(vec![cursor.clone()]);
    assert_eq!(drain.next(read), scan(cursor, OUTBOX_DRAIN_BATCH));
    drain
}

#[test]
fn pages_past_cursor() {
    // A persisted continuation lets the next pass reach later rows.
    let family = Family::new([1u8; 32]);
    let blocked = Key::from(b"blocked".to_vec());
    let mut first = scanning(&family, None);
    assert_eq!(
        first.next(page(Vec::new(), Some(blocked.clone()))),
        cursor_write(Some(blocked.clone()))
    );
    assert_eq!(first.next(IoResult::Done), scan(None, 1));
    let later = page(vec![Key::from(b"later".to_vec())], None);
    assert_eq!(first.next(later), Ok(Next::Done(true)));

    let mut second = scanning(&family, Some(blocked));
    assert_eq!(second.next(page(Vec::new(), None)), cursor_write(None));
    assert_eq!(second.next(IoResult::Done), scan(None, 1));
    assert_eq!(second.next(page(Vec::new(), None)), Ok(Next::Done(false)));
}

#[test]
fn offers_queued_record() {
    // A record is offered to the other holders through the publish's calls.
    let family = Family::new([2u8; 32]);
    let (key, row) = queued(&family);
    let mut drain = scanning(&family, None);
    assert_eq!(drain.next(page(vec![key.clone()], None)), record_read(&key));
    let outbox_read = drain.next(row);
    let Ok(Next::Call(IoCall::Read(reads))) = outbox_read else {
        panic!("expected the outbox entry read, got {outbox_read:?}")
    };
    assert_eq!(reads[0].0, FAMILY_OUTBOX_KEYSPACE);
    let entry = OutboxEntry {
        queued_at_ms: 1,
        delivered: Vec::new(),
        next_holder: 0,
        rejections: 0,
    };
    let stored = to_bytes(&entry).expect("entry encodes");
    let offer = drain.next(IoResult::Values(vec![Some(Value::from(stored.as_slice()))]));
    assert!(matches!(offer, Ok(Next::Call(IoCall::Group(_)))));
}

#[test]
fn skips_unreadable_records() {
    // An undecodable key or a missing record is skipped.
    let family = Family::new([3u8; 32]);
    let (key, _) = queued(&family);
    let mut drain = scanning(&family, None);
    let keys = vec![Key::from(b"bad".to_vec()), key.clone()];
    assert_eq!(drain.next(page(keys, None)), record_read(&key));
    assert_eq!(drain.next(IoResult::Values(vec![None])), cursor_write(None));
}

#[test]
fn clears_without_holders() {
    // With no other holder the entry is cleared and the pass goes on.
    let mut family = Family::new([4u8; 32]);
    let mut config = RealmConfigDocument::new(REALM, Vec::new(), 5);
    config.ensure_node(node(1), RealmNodeKind::Server);
    config.seed_default_placement();
    config.snapshot_candidate_map();
    family.placement = config
        .family_placement(family.submission_id)
        .expect("family placement resolves");
    family.config = config;
    let (key, row) = queued(&family);
    let mut drain = scanning(&family, None);
    drain
        .next(page(vec![key.clone()], None))
        .expect("record read");
    let Ok(Next::Call(clear)) = drain.next(row) else {
        panic!("expected the entry delete");
    };
    let IoResult::Values(config) = config_row(&family) else {
        panic!("one config row");
    };
    let (config, changed) = (config[0].clone(), Some(Value::from(vec![1])));
    let changes = child_changes(clear, |_| config.clone());
    assert_eq!(changes.deletes, vec![(FAMILY_OUTBOX_KEYSPACE, key.clone())]);
    let cleared = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true)));
    assert_eq!(drain.next(cleared), cursor_write(None));

    // With another config the record may have other holders, so its entry stays.
    let mut drain = scanning(&family, None);
    drain.next(page(vec![key], None)).expect("record read");
    let Ok(Next::Call(clear)) = drain.next(queued(&family).1) else {
        panic!("expected the entry delete");
    };
    let changes = child_changes(clear, |_| changed.clone());
    assert_eq!(changes, RowChanges::default());
}

#[test]
fn keeps_unresolved_record() {
    // Holders that do not resolve are not "no other holder": the entry stays queued.
    let mut family = Family::new([18u8; 32]);
    family.config.snapshot_candidate_map();
    family.config.placement_activations.clear();
    let (key, row) = queued(&family);
    let mut drain = scanning(&family, None);
    drain.next(page(vec![key], None)).expect("record read");
    assert_eq!(drain.next(row), cursor_write(None));
}

fn entry_row(next_holder: u32) -> Value {
    let entry = OutboxEntry {
        queued_at_ms: 1,
        delivered: Vec::new(),
        next_holder,
        rejections: 0,
    };
    Value::from(to_bytes(&entry).expect("entry encodes").as_slice())
}

#[test]
fn fresh_records_first() {
    // A record never offered goes before the page of the ones that failed, wherever its key
    // sorts, and only once. One that cannot be offered is marked, so it does not stay in front.
    let family = Family::new([19u8; 32]);
    let (fresh, _) = queued(&family);
    let (failed, _) = queued(&Family::new([20u8; 32]));
    let mut drain = DrainOutboxOperation::new(REALM, node(1));
    drain.first().expect("config read");
    drain.next(config_row(&family)).expect("fresh scan");
    let after = Key::from(b"after".to_vec());
    let first = IoResult::Page {
        rows: vec![(failed.clone(), entry_row(1))],
        next: Some(after.clone()),
    };
    assert_eq!(drain.next(first), scan(Some(after), FRESH_SCAN_PAGE));
    let second = IoResult::Page {
        rows: vec![(fresh.clone(), entry_row(0))],
        next: None,
    };
    assert_eq!(drain.next(second), cursor_read());
    drain.next(IoResult::Values(vec![None])).expect("scan");
    let others = page(vec![failed.clone(), fresh.clone()], None);
    assert_eq!(drain.next(others), record_read(&fresh));

    let marked = SettleRowsOperation::new(vec![SettledRow {
        space: FAMILY_OUTBOX_KEYSPACE,
        key: fresh.clone(),
        seen: entry_row(0),
        write: Some((FAMILY_OUTBOX_KEYSPACE, fresh, entry_row(1))),
    }]);
    let unreadable = drain.next(IoResult::Values(vec![None]));
    assert_eq!(unreadable, Ok(Next::Call(marked.into_call())));
    let settled = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(())));
    assert_eq!(drain.next(settled), record_read(&failed));
    assert_eq!(drain.next(IoResult::Values(vec![None])), cursor_write(None));
}

#[test]
fn first_record_changes() {
    // The first record may cost the others a holder when it exceeds the deadline there, so
    // another one goes first in a later pass, also when all fit into one page.
    let family = Family::new([23u8; 32]);
    let keys = [24u8, 25].map(|seed| queued(&Family::new([seed; 32])).0);
    let firsts: Vec<Step> = (0..16u128)
        .map(|entropy| {
            let mut drain = scanning(&family, None);
            drain.seed(entropy);
            drain.next(page(keys.to_vec(), None))
        })
        .collect();
    assert!(keys.iter().all(|key| firsts.contains(&record_read(key))));
}

#[test]
fn long_backlog_bounded() {
    // A backlog without new records ends the search after a few reads, however long it is.
    let family = Family::new([22u8; 32]);
    let (failed, _) = queued(&family);
    let mut drain = DrainOutboxOperation::new(REALM, node(1));
    drain.first().expect("config read");
    drain.next(config_row(&family)).expect("fresh scan");
    let after = Key::from(b"after".to_vec());
    let full = || IoResult::Page {
        rows: vec![(failed.clone(), entry_row(1))],
        next: Some(after.clone()),
    };
    for _ in 1..FRESH_SCAN_READS {
        assert_eq!(
            drain.next(full()),
            scan(Some(after.clone()), FRESH_SCAN_PAGE)
        );
    }
    assert_eq!(drain.next(full()), cursor_read());
}

#[test]
fn dead_holder_once() {
    // A holder that gives no answer is asked once in a pass; the next record goes to the others
    // without waiting for it.
    let family = Family::new([21u8; 32]);
    let run = family.run(
        1,
        0,
        aruna_core::structs::execution::job::family::PhysicalExecutionState::Failed,
    );
    let records = [&run[2], &run[3]];
    let keys = records.map(|record| record_key(&record.key()));
    let mut drain = scanning(&family, None);
    drain.next(page(keys.to_vec(), None)).expect("record read");
    let peers = |step: Step| {
        let Ok(Next::Call(IoCall::Group(group))) = step else {
            panic!("expected an offer, got {step:?}");
        };
        (group.members.iter())
            .map(|member| match member {
                Effect::Net(NetEffect::MetadataRequest(request)) => request.peer,
                other => panic!("unexpected member {other:?}"),
            })
            .collect::<Vec<_>>()
    };
    drain.next(row_of(records[0])).expect("outbox read");
    let asked = peers(drain.next(stored_entry()));
    assert!(asked.len() > 1);
    let accepted = MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) };
    let mut results: Vec<GroupResult> = asked.iter().map(|_| replied(&accepted)).collect();
    results[0] = GroupResult::Unfinished;
    let kept = drain.next(IoResult::Group(GroupEvent::Finished { results }));
    assert!(matches!(kept, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(drain.next(settled()), record_read(&keys[1]));
    drain.next(row_of(records[1])).expect("outbox read");
    assert_eq!(peers(drain.next(stored_entry())), asked[1..].to_vec());
}

#[test]
fn retries_without_config() {
    let mut drain = DrainOutboxOperation::new(REALM, node(1));
    drain.first().expect("config read");
    assert_eq!(
        drain.next(IoResult::Values(vec![None])),
        Ok(Next::Done(true))
    );
}

#[test]
fn rejects_unfit_result() {
    let family = Family::new([5u8; 32]);
    let mut drain = scanning(&family, None);
    assert!(matches!(
        drain.next(IoResult::Woke),
        Err(LifecycleError::UnexpectedEvent { .. })
    ));
}

fn stored_entry() -> IoResult {
    let entry = OutboxEntry {
        queued_at_ms: 1,
        delivered: Vec::new(),
        next_holder: 0,
        rejections: 0,
    };
    let stored = to_bytes(&entry).expect("entry encodes");
    IoResult::Values(vec![Some(Value::from(stored.as_slice()))])
}

/// The holders' answer that they hold no spec of the family.
fn spec_needed(holders: usize) -> IoResult {
    refusal(JobRecordRejection::SpecNeeded, holders)
}

/// The same refusal from each of `holders`.
fn refusal(reason: JobRecordRejection, holders: usize) -> IoResult {
    let reply = MetadataTransportMessage::ForwardedJobRecord {
        result: Err(reason),
    };
    replies(&reply, holders)
}

/// The same reply from each of `holders`.
fn replies(reply: &MetadataTransportMessage, holders: usize) -> IoResult {
    let results = (0..holders).map(|_| replied(reply)).collect();
    IoResult::Group(GroupEvent::Finished { results })
}

fn replied(reply: &MetadataTransportMessage) -> GroupResult {
    let answer = MetadataAnswer {
        peer: node(2),
        elapsed: Duration::ZERO,
        result: Ok(encode_message(reply).expect("reply encodes")),
    };
    GroupResult::Done(Box::new(Event::Net(NetEvent::MetadataAnswer(Box::new(
        answer,
    )))))
}

// A holder without the spec makes the pass read the family's specs and offer the record again
// with the one it binds.
#[test]
fn offers_bound_spec() {
    let family = Family::new([6u8; 32]);
    let spec = family.sign(
        &family.holder,
        JobFamilyRecord::Spec(Box::new(family.spec())),
    );
    let claim = family.sign(
        &family.holder,
        JobFamilyRecord::Claim(family.claim(&family.spec())),
    );
    let key = record_key(&claim.key());
    let row = Value::from(to_bytes(&claim).expect("record encodes").as_slice());
    let mut drain = scanning(&family, None);
    drain.next(page(vec![key], None)).expect("record read");
    drain
        .next(IoResult::Values(vec![Some(row)]))
        .expect("outbox read");
    let Ok(Next::Call(IoCall::Group(group))) = drain.next(stored_entry()) else {
        panic!("the claim is offered");
    };
    let holders = group.members.len();
    let kept = drain.next(spec_needed(holders));
    assert!(matches!(kept, Ok(Next::Call(IoCall::Child(_)))));
    let specs = LoadFamilyOperation::kind(family.family(), JobRecordKind::Spec);
    assert_eq!(drain.next(settled()), Ok(Next::Call(IoCall::child(specs))));
    let loaded = Ok::<_, FamilyReadError>(vec![spec.clone()]);
    let reread = drain.next(IoResult::Child(ChildOutcome::new(loaded)));
    assert!(matches!(reread, Ok(Next::Call(IoCall::Read(_)))));
    let Ok(Next::Call(IoCall::Group(group))) = drain.next(stored_entry()) else {
        panic!("the claim is offered again");
    };
    let Effect::Net(NetEffect::MetadataRequest(request)) = &group.members[0] else {
        panic!("a record publish");
    };
    let message = decode_message(&request.frame).expect("publish decodes");
    let MetadataTransportMessage::ForwardJobRecord { attached, .. } = message else {
        panic!("a record publish");
    };
    let attached: Vec<JobRecordEnvelope> = attached
        .into_iter()
        .map(|frame| frame.into_inner())
        .collect();
    assert_eq!(attached, vec![spec]);
}

// A record names its spec by digest; an update names none and takes the family's spec.
#[test]
fn picks_bound_spec() {
    let family = Family::new([7u8; 32]);
    let spec = family.spec();
    let signed = family.sign(
        &family.holder,
        JobFamilyRecord::Spec(Box::new(spec.clone())),
    );
    let mut other = spec.clone();
    other.spec_digest = [9; 32];
    let other = family.sign(&family.holder, JobFamilyRecord::Spec(Box::new(other)));
    let specs = vec![other.clone(), signed.clone()];
    let claim = family.sign(&family.holder, JobFamilyRecord::Claim(family.claim(&spec)));
    let bound = bound_spec(&claim, specs.clone()).map(|frame| frame.into_inner());
    assert_eq!(bound, Some(signed.clone()));
    let update = family.run(
        1,
        0,
        aruna_core::structs::execution::job::family::PhysicalExecutionState::Failed,
    )[6]
    .clone();
    assert!(matches!(update.record, JobFamilyRecord::Update(_)));
    let bound = bound_spec(&update, specs).map(|frame| frame.into_inner());
    assert_eq!(bound, Some(other));
    assert_eq!(bound_spec(&signed, vec![signed.clone()]), None);
}

fn row_of(envelope: &JobRecordEnvelope) -> IoResult {
    let bytes = to_bytes(envelope).expect("record encodes");
    IoResult::Values(vec![Some(Value::from(bytes.as_slice()))])
}

// A queued receipt goes with the launch it binds and that scheduler's budget.
#[test]
fn bundles_receipt_records() {
    let family = Family::new([8u8; 32]);
    let run = family.run(
        1,
        0,
        aruna_core::structs::execution::job::family::PhysicalExecutionState::Failed,
    );
    let (budget, launch, receipt) = (&run[2], &run[3], &run[4]);
    let key = record_key(&receipt.key());
    let mut drain = scanning(&family, None);
    drain.next(page(vec![key], None)).expect("record read");
    assert_eq!(
        drain.next(row_of(receipt)),
        record_read(&record_key(&launch.key()))
    );
    assert_eq!(
        drain.next(row_of(launch)),
        record_read(&record_key(&budget.key()))
    );
    let outbox = drain.next(row_of(budget));
    assert!(matches!(outbox, Ok(Next::Call(IoCall::Read(_)))));
    let Ok(Next::Call(IoCall::Group(group))) = drain.next(stored_entry()) else {
        panic!("the receipt is offered");
    };
    let Effect::Net(NetEffect::MetadataRequest(request)) = &group.members[0] else {
        panic!("a record publish");
    };
    let message = decode_message(&request.frame).expect("publish decodes");
    let MetadataTransportMessage::ForwardJobRecord { attached, .. } = message else {
        panic!("a record publish");
    };
    let attached: Vec<JobRecordEnvelope> = attached
        .into_iter()
        .map(|frame| frame.into_inner())
        .collect();
    assert_eq!(attached, vec![launch.clone(), budget.clone()]);
}

// A receipt whose holders all answer with the family's cancel goes from the outbox only after
// this node appended the cancel and stopped its runs; then the pass goes on.
#[test]
fn cancelled_receipt_stops() {
    let family = Family::new([10u8; 32]);
    let state = aruna_core::structs::execution::job::family::PhysicalExecutionState::Running;
    let receipt = &family.run(1, 0, state)[4];
    let key = record_key(&receipt.key());
    let mut drain = scanning(&family, None);
    drain.stamp(5);
    drain.next(page(vec![key], None)).expect("record read");
    drain.next(row_of(receipt)).expect("launch read");
    drain
        .next(IoResult::Values(vec![None]))
        .expect("outbox read");
    let Ok(Next::Call(IoCall::Group(group))) = drain.next(stored_entry()) else {
        panic!("the receipt is offered");
    };
    let cancel = JobFamilyRecord::Cancel(family.cancel(&family.spec()));
    let cancel = JobRecordFrame::new(family.sign(&family.holder, cancel)).expect("bounded record");
    let outcome = AppendOutcome {
        key: cancel.envelope().key(),
        digest: [0; 32],
        admission: Admission::Authentic,
        admitted: 1,
        deferred: false,
    };
    let reply = MetadataTransportMessage::CancelledJobRecord {
        cancel: Box::new(cancel),
    };
    let append = drain.next(replies(&reply, group.members.len()));
    assert!(matches!(append, Ok(Next::Call(IoCall::Child(_)))));
    let stop = CancelRunsOperation::new(family.family(), Some((node(1), REALM)), 5);
    let appended = ChildOutcome::new(Ok::<_, RecordStoreError>(outcome));
    assert_eq!(
        drain.next(IoResult::Child(appended)),
        Ok(Next::Call(IoCall::child(stop)))
    );
    let stopped = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(())));
    let cleared = drain.next(stopped);
    assert!(matches!(cleared, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(drain.next(settled()), cursor_write(None));
}

/// The answer of the settled outbox entry.
fn settled() -> IoResult {
    IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(())))
}

// Two holders admitted the request under aliases of their own. The second one's cancel names a
// spec this executor lacks, so the entry stays and the family is pulled from that holder.
#[test]
fn unknown_alias_pulled() {
    let family = Family::new([11u8; 32]);
    let state = aruna_core::structs::execution::job::family::PhysicalExecutionState::Running;
    let receipt = &family.run(1, 0, state)[4];
    let mut drain = scanning(&family, None);
    (drain.local, drain.now_ms) = (node(9), 5);
    let keys = vec![record_key(&receipt.key())];
    drain.next(page(keys, None)).expect("record read");
    drain.next(row_of(receipt)).expect("launch read");
    drain
        .next(IoResult::Values(vec![None]))
        .expect("outbox read");
    let Ok(Next::Call(IoCall::Group(group))) = drain.next(stored_entry()) else {
        panic!("the receipt is offered");
    };
    let second = family.spec_for(JobId::from_bytes([47; 16]), node(2));
    let cancel = JobFamilyRecord::Cancel(family.cancel(&second));
    let cancel = JobRecordFrame::new(family.sign(&secret(2), cancel)).expect("bounded record");
    let outcome = AppendOutcome {
        key: cancel.envelope().key(),
        digest: [0; 32],
        admission: Admission::Pending(PendingNeed::Evidence(JobRecordKind::Spec)),
        admitted: 0,
        deferred: false,
    };
    let accepted = MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) };
    let mut results: Vec<GroupResult> =
        (group.members.iter()).map(|_| replied(&accepted)).collect();
    results[1] = replied(&MetadataTransportMessage::CancelledJobRecord {
        cancel: Box::new(cancel),
    });
    let append = drain.next(IoResult::Group(GroupEvent::Finished { results }));
    assert!(matches!(append, Ok(Next::Call(IoCall::Child(_)))));
    let appended = ChildOutcome::new(Ok::<_, RecordStoreError>(outcome));
    let kept = drain.next(IoResult::Child(appended));
    assert!(matches!(kept, Ok(Next::Call(IoCall::Child(_)))));
    let ids = (family.submission_id, Some(family.request_digest));
    let pull = PullFamilyOperation::new(&family.config, node(9), ids, 5, 1).expect("a pull");
    assert_eq!(drain.next(settled()), Ok(Next::Call(IoCall::child(pull))));
    let pulled = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(())));
    assert_eq!(drain.next(pulled), cursor_write(None));
}

// An own spec refused as stale is cancelled with an expiry, then the pass goes on.
#[test]
fn expires_stale_spec() {
    let family = Family::new([9u8; 32]);
    let mut spec = family.spec();
    spec.origin_node_id = node(1);
    let envelope = family.sign(
        &family.holder,
        JobFamilyRecord::Spec(Box::new(spec.clone())),
    );
    let key = record_key(&envelope.key());
    let mut drain = scanning(&family, None);
    drain.next(page(vec![key], None)).expect("record read");
    drain.next(row_of(&envelope)).expect("outbox read");
    let Ok(Next::Call(IoCall::Group(group))) = drain.next(stored_entry()) else {
        panic!("the spec is offered");
    };
    let stale = refusal(JobRecordRejection::StaleFamily, group.members.len());
    assert!(matches!(
        drain.next(stale),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let reason = ExpiryReason::StaleSpec;
    let cancel = PublishCancelOperation::expiry(spec, reason, Some((node(1), REALM)), 0);
    assert_eq!(drain.next(settled()), Ok(Next::Call(IoCall::child(cancel))));
    let published = IoResult::Child(ChildOutcome::new(Ok::<_, JobRouteError>(())));
    assert_eq!(drain.next(published), cursor_write(None));
}

/// The message a drain at node 1 offers for the spec of `family` it reads after `config`.
fn offered(drain: &mut DrainOutboxOperation, family: &Family) -> MetadataTransportMessage {
    let (key, row) = queued(family);
    drain.next(page(Vec::new(), None)).expect("cursor read");
    drain.next(IoResult::Values(vec![None])).expect("scan");
    drain.next(page(vec![key], None)).expect("record read");
    drain.next(row).expect("outbox read");
    let Ok(Next::Call(IoCall::Group(group))) = drain.next(stored_entry()) else {
        panic!("the spec is offered");
    };
    let Effect::Net(NetEffect::MetadataRequest(request)) = &group.members[0] else {
        panic!("a record publish");
    };
    decode_message(&request.frame).expect("publish decodes")
}

// A holder a cutover replaced queues its families before it reads the outbox, and hands the
// records over. A queue step that failed keeps the pass running.
#[test]
fn departed_hands_over() {
    use crate::jobs::lifecycle::handover::QueueFamiliesOperation;
    let family = Family::new([30u8; 32]).moved(&[1, 2], &[3]);
    let handing = |queued: Result<(), IoError>| {
        let mut drain = DrainOutboxOperation::new(REALM, node(1));
        drain.stamp(5);
        drain.first().expect("config read");
        let queue = QueueFamiliesOperation::new(&family.config, node(1), 5).expect("a hand over");
        assert_eq!(
            drain.next(config_row(&family)),
            Ok(Next::Call(IoCall::child(queue)))
        );
        let answer = IoResult::Child(ChildOutcome::new(queued));
        assert_eq!(drain.next(answer), scan(None, FRESH_SCAN_PAGE));
        drain
    };
    assert!(matches!(
        offered(&mut handing(Ok(())), &family),
        MetadataTransportMessage::HandoverJobRecord { .. }
    ));

    let mut failed = handing(Err(IoError::Conflict));
    failed.next(page(Vec::new(), None)).expect("cursor read");
    failed.next(IoResult::Values(vec![None])).expect("scan");
    failed.next(page(Vec::new(), None)).expect("cursor write");
    failed.next(IoResult::Done).expect("rescan");
    assert_eq!(failed.next(page(Vec::new(), None)), Ok(Next::Done(true)));

    // Without a cutover the same record is an ordinary publish.
    let family = Family::new([30u8; 32]);
    let mut plain = DrainOutboxOperation::new(REALM, node(1));
    plain.first().expect("config read");
    plain.next(config_row(&family)).expect("fresh scan");
    assert!(matches!(
        offered(&mut plain, &family),
        MetadataTransportMessage::ForwardJobRecord { .. }
    ));
}
