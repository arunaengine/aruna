//! Tests the calls and results of one reconcile pass.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::fixtures::{
    actor, child, config_target, config_topic, realm, run_event, wrapped,
};
use super::*;
use crate::calls::ChildOutcome;
use crate::document::DocumentEvent;
use crate::structs::sync_quarantine::SyncQuarantineIdentity;

type Answer = Result<Next<DocumentReconcileResult>, ApplyError>;

fn other_topic() -> irokle::TopicId {
    irokle::TopicId::from_bytes([8; 32])
}

fn dependency() -> DocumentSyncDependency {
    DocumentSyncDependency::RealmConfig(realm())
}

fn value_of(byte: u8) -> Value {
    Value::from(vec![byte])
}

fn cursor_key() -> Key {
    Key::from(vec![7])
}

fn cursor_row() -> Row {
    (APPLIED_OPS_KEYSPACE, cursor_key(), value_of(2))
}

fn batch() -> ReconcileBatch {
    ReconcileBatch {
        start_value: value_of(1),
        cursor_key: cursor_key(),
        cursor_value: value_of(2),
        rejections: Vec::new(),
        events: Vec::new(),
        more: false,
    }
}

fn net(event: DocumentNetEvent) -> IoResult {
    IoResult::Event(Box::new(Event::Net(NetEvent::DocumentSync(event))))
}

fn batch_answer(batch: Option<ReconcileBatch>) -> IoResult {
    net(DocumentNetEvent::ReconcileBatch(batch.map(Box::new)))
}

fn effect_call(effect: DocumentEffect) -> Answer {
    let effect = Effect::Net(NetEffect::DocumentSync(effect));
    Ok(Next::Call(IoCall::Effect(Box::new(effect))))
}

fn work(topics: &[irokle::TopicId]) -> ReconcileWork {
    let mut work = ReconcileWork::default();
    for topic in topics {
        work.push(*topic);
    }
    work
}

fn cursor_read(topic: irokle::TopicId) -> Answer {
    Ok(Next::Call(read_row(
        APPLIED_OPS_KEYSPACE,
        topic_cursor_key(topic),
    )))
}

fn deferred_write(deferred: &DeferredTopics) -> Answer {
    let row = (
        APPLIED_OPS_KEYSPACE,
        deferred_topics_key(),
        Value::from(postcard::to_allocvec(deferred).unwrap()),
    );
    Ok(Next::Call(IoCall::Write(vec![row])))
}

fn creates_plan(cursors: Vec<(irokle::TopicId, Row)>, rejections: Vec<SyncRejection>) -> Answer {
    let plan = CreateBatchPlan::new(Vec::new(), cursors, rejections).unwrap();
    Ok(Next::Call(plan_call(plan)))
}

/// A pass over `topics` that waits for the batch of its first topic.
fn loading(topics: &[irokle::TopicId]) -> ReconcileTopicsOperation {
    let mut pass = ReconcileTopicsOperation::new(realm(), topics.to_vec());
    pass.first().unwrap();
    assert_eq!(pass.next(child(work(topics))), cursor_read(topics[0]));
    let load = DocumentEffect::ReconcileBatch {
        topic: topics[0],
        stored_cursor: None,
    };
    assert_eq!(pass.next(IoResult::Values(vec![None])), effect_call(load));
    pass
}

/// A pass whose only batch is applying.
fn applying() -> ReconcileTopicsOperation {
    let mut pass = loading(&[config_topic()]);
    let apply = ApplyBatchOperation::new(config_topic(), realm(), Vec::new(), Vec::new());
    assert_eq!(
        pass.next(batch_answer(Some(batch()))),
        Ok(Next::Call(IoCall::child(apply)))
    );
    pass
}

/// The last commit of a pass whose only topic moved its cursor.
fn cursor_move() -> Answer {
    creates_plan(vec![(config_topic(), cursor_row())], Vec::new())
}

/// Runs the end of a pass whose last commit was asked for.
fn finish_pass(pass: &mut ReconcileTopicsOperation) -> Answer {
    let parked = RetryParkedPlan { realm_id: realm() };
    assert_eq!(
        pass.next(child(CreateBatchOutcome::default())),
        Ok(Next::Call(plan_call(parked)))
    );
    let replay = ReplayOverflowOperation::new(realm());
    assert_eq!(pass.next(child(())), Ok(Next::Call(IoCall::child(replay))));
    pass.next(child(()))
}

fn rejection() -> SyncRejection {
    let identity = SyncQuarantineIdentity {
        topic: config_topic(),
        actor: actor(),
        actor_seq: 1,
        position: 0,
    };
    let event = DocumentEvent::Delete {
        event_id: ulid::Ulid::from_parts(1, 1),
        target: config_target(),
        change: crate::document::DocumentChange {
            base: None,
            current: crate::document::DocumentSyncRevision {
                generation: 1,
                event_id: ulid::Ulid::from_parts(1, 1),
                actor: super::super::fixtures::node(),
                updated_at_ms: 1,
            },
            kind: crate::document::DocumentChangeKind::Delete,
            placement: crate::structs::placement::record::PlacementRef::NIL,
        },
    };
    SyncRejection::new(identity, event, "refused")
}

#[test]
fn holds_reconcile_scope() {
    let pass = ReconcileTopicsOperation::new(realm(), Vec::new());
    assert_eq!(pass.hold_scope(), Some(HoldScope::DocumentReconcile));
}

// Whatever kept a ready event waiting, a pass over no topics releases it.
#[test]
fn empty_pass_releases() {
    let mut pass = ReconcileTopicsOperation::new(realm(), Vec::new());
    pass.first().unwrap();
    assert_eq!(pass.next(child(work(&[]))), ready_search());
}

#[test]
fn plans_requested_topics() {
    let topics = vec![config_topic(), other_topic(), config_topic()];
    let plan = PendingWorkPlan {
        realm_id: realm(),
        topics: topics.clone(),
    };
    let mut pass = ReconcileTopicsOperation::new(realm(), topics);
    assert_eq!(pass.first(), Ok(Next::Call(plan_call(plan.clone()))));

    let known = [((APPLIED_OPS_KEYSPACE, deferred_topics_key()), None)];
    let planned = plan.plan(&mut PlanRows::with_rows(known, 1)).unwrap();
    assert_eq!(planned.output, work(&[config_topic(), other_topic()]));
    assert!(planned.writes.is_empty() && planned.deletes.is_empty());
}

// The config and the realm roles come first, since other changes name their events.
#[test]
fn realm_topics_first() {
    let rights = DocumentTarget::RealmAuthorization { realm_id: realm() };
    let rights = rights.sync_topic_id(realm(), &PlacementRef::NIL);
    let plan = PendingWorkPlan {
        realm_id: realm(),
        topics: vec![other_topic(), rights, config_topic()],
    };
    let known = [((APPLIED_OPS_KEYSPACE, deferred_topics_key()), None)];
    let planned = plan.plan(&mut PlanRows::with_rows(known, 1)).unwrap();
    let first = work(&[config_topic(), rights, other_topic()]);
    assert_eq!(planned.output, first);
}

fn ready_search() -> Answer {
    Ok(Next::Call(plan_call(FindReadyPlan {
        realm_id: realm(),
        after: None,
    })))
}

// A pass that took in admin events releases the events that waited for them before it moves the
// cursor, also when it refused one, and searches again until nothing more is ready.
#[test]
fn waiting_released_last() {
    let mut pass = applying();
    let took_in = |rejections| BatchOutcome {
        took_in: true,
        rejections,
        ..BatchOutcome::default()
    };
    let refused = took_in(vec![rejection()]);
    assert_eq!(pass.next(child(refused)), ready_search());
    let events = vec![super::super::fixtures::batch_event(wrapped(run_event(2)))];
    let ready = ReadyEvents {
        topics: [(other_topic(), events.clone())].into(),
        after: None,
    };
    let release = ApplyBatchOperation::new(other_topic(), realm(), events, Vec::new()).releasing();
    let release = Ok(Next::Call(IoCall::child(release)));
    assert_eq!(pass.next(child(ready)), release);
    assert_eq!(pass.next(child(took_in(Vec::new()))), ready_search());
    assert_eq!(
        pass.next(child(ReadyEvents::default())),
        creates_plan(vec![(config_topic(), cursor_row())], vec![rejection()])
    );
}

// A pass that is asked to search releases waiting events without a new one of its own. A topic whose
// release fails is told to the caller and holds back no other topic.
#[test]
fn failed_release_told() {
    let mut pass = loading(&[config_topic()]).searching(true);
    assert_eq!(pass.next(batch_answer(None)), ready_search());
    let events = vec![super::super::fixtures::batch_event(wrapped(run_event(2)))];
    let topics = [config_topic(), other_topic()].map(|topic| (topic, events.clone()));
    let ready = ReadyEvents {
        topics: topics.into(),
        after: None,
    };
    let (failing, other) = {
        let mut order = ready.topics.keys().copied();
        (order.next().unwrap(), order.next().unwrap())
    };
    let release = |topic| {
        let apply = ApplyBatchOperation::new(topic, realm(), events.clone(), Vec::new());
        Ok(Next::Call(IoCall::child(apply.releasing())))
    };
    assert_eq!(pass.next(child(ready)), release(failing));
    let unreadable = Err::<BatchOutcome, _>(ApplyError::Invalid("unreadable".to_string()));
    let answer = IoResult::Child(ChildOutcome::new(unreadable));
    assert_eq!(pass.next(answer), release(other));
    assert_eq!(
        pass.next(child(BatchOutcome::default())),
        creates_plan(Vec::new(), Vec::new())
    );
    assert_eq!(pass.result.failed_topics, BTreeSet::from([failing]));
}

// A part of a pass moves cursors too, so what waits for its events is released before.
#[test]
fn part_releases_first() {
    let mut pass = loading(&[config_topic(), other_topic()]);
    pass.next(batch_answer(Some(batch()))).unwrap();
    let outcome = BatchOutcome {
        late_events: vec![late_event(); PASS_EVENT_LIMIT],
        took_in: true,
        ..BatchOutcome::default()
    };
    assert_eq!(pass.next(child(outcome)), ready_search());
    pass.next(child(ReadyEvents::default())).unwrap();
    assert_eq!(pass.stage, Stage::ApplyingPart);
}

#[test]
fn skips_empty_topic() {
    let mut pass = loading(&[config_topic()]);
    assert_eq!(
        pass.next(batch_answer(None)),
        creates_plan(Vec::new(), Vec::new())
    );
}

// Several topics move their cursors in one commit, so a slow disk syncs once per pass.
#[test]
fn moves_cursors_together() {
    let mut pass = loading(&[config_topic(), other_topic()]);
    pass.next(batch_answer(Some(batch()))).unwrap();
    assert_eq!(
        pass.next(child(BatchOutcome::default())),
        cursor_read(other_topic())
    );
    pass.next(IoResult::Values(vec![None])).unwrap();
    pass.next(batch_answer(Some(batch()))).unwrap();
    let cursors = vec![
        (config_topic(), cursor_row()),
        (other_topic(), cursor_row()),
    ];
    assert_eq!(
        pass.next(child(BatchOutcome::default())),
        creates_plan(cursors, Vec::new())
    );
}

fn late_event() -> ApplyEventPlan {
    let SyncRejection { identity, .. } = rejection();
    ApplyEventPlan {
        topic_id: config_topic(),
        actor_id: actor(),
        realm_id: realm(),
        identity,
        event: wrapped(run_event(1)),
    }
}

#[test]
fn keeps_late_events() {
    let mut pass = applying();
    let outcome = BatchOutcome {
        late_events: vec![late_event()],
        rejections: vec![rejection()],
        ..BatchOutcome::default()
    };
    let cursors = vec![(config_topic(), cursor_row())];
    let plan = CreateBatchPlan::new(Vec::new(), cursors, vec![rejection()]).unwrap();
    let plan = plan.applying(vec![late_event()]);
    assert_eq!(pass.next(child(outcome)), Ok(Next::Call(plan_call(plan))));
}

// A long catch-up commits what it kept before it reads the next topic.
#[test]
fn full_pass_commits() {
    let mut pass = loading(&[config_topic(), other_topic()]);
    pass.next(batch_answer(Some(batch()))).unwrap();
    let outcome = BatchOutcome {
        late_events: vec![late_event(); PASS_EVENT_LIMIT],
        ..BatchOutcome::default()
    };
    pass.next(child(outcome)).unwrap();
    assert_eq!(pass.stage, Stage::ApplyingPart);
    assert_eq!(
        pass.next(child(CreateBatchOutcome::default())),
        cursor_read(other_topic())
    );
    assert!(pass.late_events.is_empty() && pass.cursor_writes.is_empty());
}

/// Ends `pass` after its last commit answered `outcome` and returns the topics it left.
fn topics_left(
    pass: &mut ReconcileTopicsOperation,
    outcome: CreateBatchOutcome,
) -> Vec<irokle::TopicId> {
    pass.next(child(outcome)).unwrap();
    pass.next(child(())).unwrap();
    let Ok(Next::Done(result)) = pass.next(child(())) else {
        panic!("the pass should have ended");
    };
    result.left
}

// A bounded pass ends after its first full part. The topics it did not read come before the one
// that holds more events, so that one cannot keep them waiting.
#[test]
fn bounded_pass_ends() {
    let mut pass = loading(&[config_topic(), other_topic()]).bounded();
    let unread = ReconcileBatch {
        more: true,
        ..batch()
    };
    pass.next(batch_answer(Some(unread))).unwrap();
    let outcome = BatchOutcome {
        late_events: vec![late_event(); PASS_EVENT_LIMIT],
        ..BatchOutcome::default()
    };
    pass.next(child(outcome)).unwrap();
    assert_eq!(pass.stage, Stage::ApplyingPart);
    let last = pass.next(child(CreateBatchOutcome::default()));
    assert_eq!(last, creates_plan(Vec::new(), Vec::new()));
    let left = topics_left(&mut pass, CreateBatchOutcome::default());
    assert_eq!(left, vec![other_topic(), config_topic()]);
}

// A topic that holds more events is left for the next pass, unless one of its events failed: then
// a pass at once would find that event again.
#[test]
fn unread_events_left() {
    for (failed, expected) in [(false, vec![config_topic()]), (true, Vec::new())] {
        let mut pass = loading(&[config_topic()]);
        let unread = ReconcileBatch {
            more: true,
            ..batch()
        };
        pass.next(batch_answer(Some(unread))).unwrap();
        pass.next(child(BatchOutcome::default())).unwrap();
        let outcome = CreateBatchOutcome {
            failed_topics: failed.then(config_topic).into_iter().collect(),
            ..CreateBatchOutcome::default()
        };
        assert_eq!(topics_left(&mut pass, outcome), expected);
    }
}

// The pass ends with what the other topics brought and with the event that failed, so its caller
// still follows up the applied targets.
#[test]
fn reports_failed_event() {
    let mut pass = applying();
    let applied = BatchOutcome {
        applied_targets: vec![config_target()],
        ..BatchOutcome::default()
    };
    pass.next(child(applied)).unwrap();
    let failed = ApplyError::Invalid("group has been deleted".to_string());
    let outcome = CreateBatchOutcome {
        failed: Some(failed.clone()),
        ..CreateBatchOutcome::default()
    };
    assert!(matches!(pass.next(child(outcome)), Ok(Next::Call(_))));
    pass.next(child(())).unwrap();
    let Ok(Next::Done(result)) = pass.next(child(())) else {
        panic!("a failed event does not end the pass");
    };
    assert_eq!(result.targets, vec![config_target()]);
    assert_eq!(result.complete(), Err(failed));
}

#[test]
fn writes_batch_cursor() {
    let mut pass = applying();
    let outcome = BatchOutcome {
        applied_targets: vec![config_target()],
        ..BatchOutcome::default()
    };
    assert_eq!(pass.next(child(outcome)), cursor_move());
    let result = finish_pass(&mut pass);
    let Ok(Next::Done(result)) = result else {
        panic!("the pass should have ended: {result:?}");
    };
    assert_eq!(result.targets, vec![config_target()]);
}

// A pull that queues follow-ups hands its node to each batch and to the creates plan, which
// store them with each apply; the cursor moves in that last commit.
#[test]
fn queues_followups_first() {
    let node_id = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let node = FollowUpNode {
        node_id,
        realm_id: realm(),
        from: AppliedStep::Usage,
    };
    let pass = ReconcileTopicsOperation::new(realm(), vec![config_topic()]);
    let mut pass = pass.queuing_followups(node_id, AppliedStep::Usage);
    pass.first().unwrap();
    pass.next(child(work(&[config_topic()]))).unwrap();
    pass.next(IoResult::Values(vec![None])).unwrap();
    let apply = ApplyBatchOperation::new(config_topic(), realm(), Vec::new(), Vec::new());
    let apply = Ok(Next::Call(IoCall::child(apply.queuing(Some(node)))));
    assert_eq!(pass.next(batch_answer(Some(batch()))), apply);
    let outcome = BatchOutcome {
        applied_targets: vec![config_target()],
        ..BatchOutcome::default()
    };
    let cursors = vec![(config_topic(), cursor_row())];
    let plan = CreateBatchPlan::new(Vec::new(), cursors, Vec::new()).unwrap();
    let plan = plan.queuing(Some(node));
    assert_eq!(pass.next(child(outcome)), Ok(Next::Call(plan_call(plan))));
}

#[test]
fn reloads_changed_peers() {
    let mut pass = ReconcileTopicsOperation::new(realm(), vec![config_topic()]).reloading_peers();
    pass.first().unwrap();
    pass.next(child(work(&[config_topic()]))).unwrap();
    pass.next(IoResult::Values(vec![None])).unwrap();
    pass.next(batch_answer(Some(batch()))).unwrap();
    let outcome = BatchOutcome {
        applied_targets: vec![config_target()],
        ..BatchOutcome::default()
    };
    pass.next(child(outcome)).unwrap();
    assert_eq!(
        finish_pass(&mut pass),
        effect_call(DocumentEffect::ReloadRealmPeers)
    );
    let Ok(Next::Done(result)) = pass.next(net(DocumentNetEvent::RealmPeersReloaded)) else {
        panic!("the pass should have ended");
    };
    assert_eq!(result.targets, vec![config_target()]);
}

#[test]
fn stores_rejection_evidence() {
    let mut pass = applying();
    let outcome = BatchOutcome {
        rejections: vec![rejection()],
        ..BatchOutcome::default()
    };
    let plan = CursorEvidencePlan {
        rejections: vec![rejection()],
        cursor: cursor_row(),
    };
    assert_eq!(pass.next(child(outcome)), Ok(Next::Call(plan_call(plan))));
    assert_eq!(pass.next(child(true)), creates_plan(Vec::new(), Vec::new()));
}

#[test]
fn full_keeps_cursor() {
    let mut pass = applying();
    let outcome = BatchOutcome {
        rejections: vec![rejection()],
        satisfied: BTreeSet::from([dependency()]),
        ..BatchOutcome::default()
    };
    pass.work
        .deferred
        .insert(dependency(), BTreeSet::from([other_topic()]));
    pass.next(child(outcome)).unwrap();
    // The refused batch redelivers, so what it satisfied releases nothing yet.
    let deferred = pass.work.deferred.clone();
    assert_eq!(pass.next(child(false)), deferred_write(&deferred));
}

#[test]
fn releases_satisfied_topics() {
    let mut pass = applying();
    pass.work
        .deferred
        .insert(dependency(), BTreeSet::from([other_topic()]));
    let outcome = BatchOutcome {
        satisfied: BTreeSet::from([dependency()]),
        ..BatchOutcome::default()
    };
    assert_eq!(pass.next(child(outcome)), cursor_read(other_topic()));
    assert!(pass.work.deferred.is_empty());
}

#[test]
fn defers_crossing_topic() {
    let mut pass = loading(&[config_topic()]);
    let unread = ReconcileBatch {
        more: true,
        ..batch()
    };
    pass.next(batch_answer(Some(unread))).unwrap();
    let outcome = BatchOutcome {
        cross_topic: BTreeSet::from([dependency()]),
        ..BatchOutcome::default()
    };
    let deferred = DeferredTopics::from([(dependency(), BTreeSet::from([config_topic()]))]);
    assert_eq!(pass.next(child(outcome)), deferred_write(&deferred));
    assert_eq!(
        pass.next(IoResult::Done),
        creates_plan(Vec::new(), Vec::new())
    );
    // The page behind the event that waits does not wait for another topic.
    let left = topics_left(&mut pass, CreateBatchOutcome::default());
    assert_eq!(left, vec![config_topic()]);
}

// Also an event that came beside a document that has to wait makes others ready.
#[test]
fn deferred_topic_releases() {
    let mut pass = applying();
    let outcome = BatchOutcome {
        cross_topic: BTreeSet::from([dependency()]),
        took_in: true,
        ..BatchOutcome::default()
    };
    assert_eq!(pass.next(child(outcome)), ready_search());
}

#[test]
fn holds_create_cursor() {
    let mut pass = applying();
    let outcome = BatchOutcome {
        deferred_creates: true,
        rejections: vec![rejection()],
        ..BatchOutcome::default()
    };
    assert_eq!(
        pass.next(child(outcome)),
        creates_plan(vec![(config_topic(), cursor_row())], vec![rejection()])
    );
}

#[test]
fn records_new_overflow() {
    let mut pass = applying();
    let outcome = BatchOutcome {
        overflowed: true,
        ..BatchOutcome::default()
    };
    let key = overflow_key(config_topic());
    assert_eq!(
        pass.next(child(outcome)),
        Ok(Next::Call(read_row(APPLIED_OPS_KEYSPACE, key.clone())))
    );
    let row = (APPLIED_OPS_KEYSPACE, key, value_of(1));
    assert_eq!(
        pass.next(IoResult::Values(vec![None])),
        Ok(Next::Call(IoCall::Write(vec![row])))
    );
    assert_eq!(pass.next(IoResult::Done), cursor_move());
}

#[test]
fn keeps_earlier_overflow() {
    let mut pass = applying();
    let outcome = BatchOutcome {
        overflowed: true,
        ..BatchOutcome::default()
    };
    pass.next(child(outcome)).unwrap();
    let stored = IoResult::Values(vec![Some(value_of(5))]);
    assert_eq!(pass.next(stored), cursor_move());
}

#[test]
fn saves_create_deferrals() {
    let mut pass = loading(&[config_topic()]);
    pass.next(batch_answer(None)).unwrap();
    let outcome = CreateBatchOutcome {
        deferred: vec![(dependency(), other_topic())],
        ..CreateBatchOutcome::default()
    };
    let deferred = DeferredTopics::from([(dependency(), BTreeSet::from([other_topic()]))]);
    assert_eq!(pass.next(child(outcome)), deferred_write(&deferred));
    let parked = RetryParkedPlan { realm_id: realm() };
    assert_eq!(pass.next(IoResult::Done), Ok(Next::Call(plan_call(parked))));
}

#[test]
fn reports_net_failure() {
    let mut pass = loading(&[config_topic()]);
    let failed = net(DocumentNetEvent::Error {
        target: None,
        error: "offline".to_string(),
    });
    // The other topics still move their cursors before the pass reports the failure.
    assert_eq!(pass.next(failed), creates_plan(Vec::new(), Vec::new()));
    let Ok(Next::Done(result)) = finish_pass(&mut pass) else {
        panic!("a topic that is out of reach does not end the pass");
    };
    let failure = ApplyError::Failed("offline".to_string());
    assert_eq!(result.complete(), Err(failure));
    let mut pass = applying();
    let storage = ApplyError::Storage(crate::errors::StorageError::Timeout);
    let answer = ChildOutcome::new(Err::<BatchOutcome, _>(storage.clone()));
    assert_eq!(pass.next(IoResult::Child(answer)), Err(storage));
    let mut pass = loading(&[config_topic()]);
    assert!(matches!(
        pass.next(net(DocumentNetEvent::RealmPeersReloaded)),
        Err(ApplyError::Failed(_))
    ));
}
