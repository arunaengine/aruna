//! Tests the calls and results of applying one batch.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use ulid::Ulid;

use super::super::fixtures::{
    actor, batch_event, check_plan, checked, child, config_target, config_topic, failed, identity,
    info_target, info_upsert, info_upsert_epoch, node, realm, run_event, signature, single_event,
    snapshot_event, wrapped,
};
use super::*;
use crate::calls::IoError;
use crate::document::{AppliedStep, DocumentChange, DocumentChangeKind, DocumentSyncRevision};
use crate::events::{Event, NetEvent};
use crate::metadata::{MetadataEventPayload, MetadataEventRecord};
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::user::id::UserId;

type Answer = Result<Next<BatchOutcome>, ApplyError>;

fn operation(events: Vec<DocumentEvent>) -> ApplyBatchOperation {
    let events = events.into_iter().map(batch_event).collect();
    ApplyBatchOperation::new(config_topic(), realm(), events, Vec::new())
}

fn check(event: AdminDocumentEvent) -> Answer {
    Ok(Next::Call(plan_call(check_plan(event))))
}

fn admin_plan(event: AdminDocumentEvent) -> Answer {
    let checks = vec![check_plan(event.clone())];
    let target = config_target();
    let plan = AdminOperationPlan { target, event };
    Ok(Next::Call(plan_call(CheckedPlan {
        checks,
        waited: Vec::new(),
        plan,
    })))
}

/// The checks of events that apply together: each sees the ones before it.
fn run_checks(events: &[AdminDocumentEvent]) -> Vec<ValidateAdminPlan> {
    let mut ahead = AdminDocumentClock::default();
    let checks = events.iter().map(|event| {
        let mut check = check_plan(event.clone());
        check.ahead = ahead.clone();
        ahead.advance(event.origin_node_id, event.origin_seq);
        check
    });
    checks.collect()
}

/// The refusal of `event`, whose evidence is stored here only when it waited.
fn refusal(event: AdminDocumentEvent, waited: Option<&str>) -> Answer {
    let evidence =
        waited.map(|reason| SyncRejection::new(identity(), wrapped(event.clone()), reason));
    Ok(Next::Call(plan_call(RefusedPlan {
        events: vec![event],
        evidence: evidence.into_iter().collect(),
    })))
}

fn run_plan(events: Vec<AdminDocumentEvent>) -> Answer {
    let checks = run_checks(&events);
    let target = config_target();
    let plan = ConfigRunPlan { target, events };
    Ok(Next::Call(plan_call(CheckedPlan {
        checks,
        waited: Vec::new(),
        plan,
    })))
}

/// The answer of an install whose events passed their checks once more.
fn installed<T: std::any::Any + Send + std::fmt::Debug + PartialEq>(output: T) -> IoResult {
    child(Ok::<T, AdminEventValidation>(output))
}

fn refused<T: std::any::Any + Send + std::fmt::Debug + PartialEq>() -> IoResult {
    child(Err::<T, _>(AdminEventValidation::Rejected(
        "late".to_string(),
    )))
}

fn done(result: Answer) -> BatchOutcome {
    match result {
        Ok(Next::Done(outcome)) => outcome,
        other => panic!("the batch should have ended: {other:?}"),
    }
}

fn accepted() -> IoResult {
    checked(AdminEventValidation::Accepted)
}

fn deferred(dependency: Option<DocumentSyncDependency>) -> IoResult {
    checked(AdminEventValidation::Deferred {
        dependency,
        reason: "waiting".to_string(),
    })
}

fn upsert(target: DocumentTarget) -> DocumentEvent {
    let event_id = Ulid::from_parts(9, 9);
    DocumentEvent::Upsert {
        event_id,
        target,
        bytes: vec![1],
        change: DocumentChange {
            base: None,
            current: DocumentSyncRevision {
                generation: 1,
                event_id,
                actor: node(),
                updated_at_ms: 1,
            },
            kind: DocumentChangeKind::Upsert,
            placement: PlacementRef::NIL,
        },
    }
}

// A batch that queues follow-ups runs each apply with its follow-up row, keyed by the event.
#[test]
fn queued_apply_event() {
    let event = upsert(config_target());
    let followups = FollowUpNode {
        node_id: node(),
        realm_id: realm(),
        from: AppliedStep::Usage,
    };
    let mut batch = operation(vec![event.clone()]).queuing(Some(followups));
    let plan = ApplyEventPlan {
        topic_id: config_topic(),
        actor_id: actor(),
        realm_id: realm(),
        identity: identity(),
        event,
    };
    let queued = QueuedApply {
        plan,
        node: followups,
        identity: identity(),
    };
    assert_eq!(batch.first(), Ok(Next::Call(plan_call(queued))));
}

#[test]
fn applies_document_event() {
    let event = upsert(config_target());
    let mut batch = operation(vec![event.clone()]);
    let plan = ApplyEventPlan {
        topic_id: config_topic(),
        actor_id: actor(),
        realm_id: realm(),
        identity: identity(),
        event,
    };
    assert_eq!(batch.first(), Ok(Next::Call(plan_call(plan))));
    let applied = ApplyOutcome::Applied {
        target: config_target(),
        tombstone: None,
        git_document: None,
    };
    let outcome = done(batch.next(child(applied)));
    assert_eq!(outcome.applied_targets, vec![config_target()]);
}

/// An upsert that rides the shard topic of `placed`, and its batch position.
fn shard_event(target: DocumentTarget, actor_seq: u64) -> BatchEvent {
    let mut event = upsert(target);
    if let DocumentEvent::Upsert { change, .. } = &mut event {
        change.placement = placed();
    }
    let mut event = batch_event(event);
    event.actor_seq = actor_seq;
    event
}

fn placed() -> PlacementRef {
    PlacementRef {
        strategy_id: Ulid::from_parts(4, 4),
        shard: 0,
    }
}

fn mapping_target(document: u64) -> DocumentTarget {
    DocumentTarget::PersistentIdMapping {
        document_id: Ulid::from_parts(document, 6),
    }
}

/// The create event of a document on the shard topic of `placed`.
fn create_event(document: u64, actor_seq: u64) -> BatchEvent {
    let (document_id, event_id) = (Ulid::from_parts(document, 6), Ulid::from_parts(document, 7));
    let path = "datasets/registry";
    let record = MetadataRegistryRecord {
        realm_id: realm(),
        group_id: Ulid::from_parts(5, 5),
        document_id,
        document_path: path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: path.to_string(),
        placement: placed(),
        holder_node_ids: vec![node()],
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: event_id,
        last_event_id: event_id,
    };
    let record = MetadataEventRecord {
        event_id,
        record,
        user_id: UserId::nil(realm()),
        node_id: node(),
        payload: MetadataEventPayload::RoCrate {
            jsonld: "{}".to_string(),
        },
        occurred_at_ms: 1,
    };
    let target = DocumentTarget::MetadataCreateEvent {
        document_id,
        event_id,
    };
    let mut created = shard_event(target, actor_seq);
    if let DocumentEvent::Upsert { bytes, .. } = &mut created.event {
        *bytes = postcard::to_allocvec(&record).unwrap();
    }
    created
}

fn shard_batch(events: Vec<BatchEvent>) -> ApplyBatchOperation {
    let topic = mapping_target(1).sync_topic_id(realm(), &placed());
    ApplyBatchOperation::new(topic, realm(), events, Vec::new())
}

/// The single apply `next` asks for, compared by the event it carries.
fn applies(next: Answer, event: &BatchEvent) -> bool {
    let topic_id = mapping_target(1).sync_topic_id(realm(), &placed());
    let plan = ApplyEventPlan {
        topic_id,
        actor_id: event.actor,
        realm_id: realm(),
        identity: SyncQuarantineIdentity {
            topic: topic_id,
            actor: event.actor,
            actor_seq: event.actor_seq,
            position: 0,
        },
        event: event.event.clone(),
    };
    next == Ok(Next::Call(plan_call(plan)))
}

// Mapping events that end a batch take no commit of their own.
#[test]
fn keeps_trailing_mappings() {
    let events = [1, 2].map(|seq| shard_event(mapping_target(seq), seq));
    let outcome = done(shard_batch(events.to_vec()).first());
    let kept: Vec<_> = (outcome.late_events.iter())
        .map(|plan| (plan.identity.actor_seq, plan.event.clone()))
        .collect();
    let expected = events.map(|event| (event.actor_seq, event.event));
    assert_eq!(kept, expected);
    assert!(outcome.applied_targets.is_empty());
}

// Persistent ids and new documents of a topic mix freely, as a node that catches up receives them,
// and still take no commit of their own.
#[test]
fn keeps_mixed_events() {
    let events = [
        shard_event(mapping_target(1), 1),
        create_event(2, 2),
        shard_event(mapping_target(2), 3),
    ];
    let outcome = done(shard_batch(events.to_vec()).first());
    let kept: Vec<_> = (outcome.late_events.iter())
        .map(|plan| plan.identity.actor_seq)
        .collect();
    assert_eq!(kept, [1, 3]);
    assert_eq!(outcome.pending_creates.len(), 1);
}

// A create that cannot wait, here for its broken payload, observes the events before it.
#[test]
fn broken_create_flushes() {
    let target = DocumentTarget::MetadataCreateEvent {
        document_id: Ulid::from_parts(2, 6),
        event_id: Ulid::from_parts(2, 7),
    };
    let events = [shard_event(mapping_target(1), 1), shard_event(target, 2)];
    let mut batch = shard_batch(events.to_vec());
    assert!(applies(batch.first(), &events[0]));
    assert!(applies(
        batch.next(child(ApplyOutcome::Skipped)),
        &events[1]
    ));
}

// Thousands of events that need no call run in a loop, so a long catch-up needs no deep stack.
#[test]
fn long_batch_loops() {
    let run = || {
        let events = (1..=5_000).map(|seq| shard_event(mapping_target(seq), seq));
        done(shard_batch(events.collect()).first())
            .late_events
            .len()
    };
    let small = std::thread::Builder::new().stack_size(256 * 1024);
    assert_eq!(small.spawn(run).unwrap().join().unwrap(), 5_000);
}

// An event of another kind observes the mapping events before it, so they apply first and in
// order; the ones after it are kept again.
#[test]
fn mappings_precede_others() {
    let graph = DocumentTarget::MetadataGraphLifecycle {
        graph_iri: "urn:graph:one".to_string(),
    };
    let events = [
        shard_event(mapping_target(1), 1),
        shard_event(mapping_target(2), 2),
        shard_event(graph, 3),
        shard_event(mapping_target(3), 4),
    ];
    let mut batch = shard_batch(events.to_vec());
    assert!(applies(batch.first(), &events[0]));
    assert!(applies(
        batch.next(child(ApplyOutcome::Skipped)),
        &events[1]
    ));
    assert!(applies(
        batch.next(child(ApplyOutcome::Skipped)),
        &events[2]
    ));
    let outcome = done(batch.next(child(ApplyOutcome::Skipped)));
    assert_eq!(outcome.late_events.len(), 1);
    assert_eq!(outcome.late_events[0].event, events[3].event);
}

fn git_applied(document_id: Ulid) -> IoResult {
    child(ApplyOutcome::Applied {
        target: config_target(),
        tombstone: None,
        git_document: Some(document_id),
    })
}

fn net_answer_of(event: DocumentNetEvent) -> IoResult {
    IoResult::Event(Box::new(Event::Net(NetEvent::DocumentSync(event))))
}

#[test]
fn notes_git_records() {
    let document_id = Ulid::from_parts(5, 5);
    let mut batch = operation(vec![upsert(config_target())]);
    batch.first().unwrap();
    let note = DocumentEffect::NoteGitRecord { document_id };
    let note = Effect::Net(NetEffect::DocumentSync(note));
    assert_eq!(
        batch.next(git_applied(document_id)),
        Ok(Next::Call(IoCall::Effect(Box::new(note))))
    );
    let noted = net_answer_of(DocumentNetEvent::GitRecordNoted);
    let outcome = done(batch.next(noted));
    assert_eq!(outcome.applied_targets, vec![config_target()]);
}

#[test]
fn reports_note_failure() {
    let document_id = Ulid::from_parts(5, 5);
    let mut batch = operation(vec![upsert(config_target())]);
    batch.first().unwrap();
    batch.next(git_applied(document_id)).unwrap();
    let failed = net_answer_of(DocumentNetEvent::Error {
        target: None,
        error: "offline".to_string(),
    });
    assert_eq!(
        batch.next(failed),
        Err(ApplyError::Failed("offline".to_string()))
    );

    let mut batch = operation(vec![upsert(config_target())]);
    batch.first().unwrap();
    batch.next(git_applied(document_id)).unwrap();
    let other = net_answer_of(DocumentNetEvent::RealmPeersReloaded);
    assert!(matches!(batch.next(other), Err(ApplyError::Failed(_))));
}

#[test]
fn collects_event_outcomes() {
    let dependency = DocumentSyncDependency::RealmConfig(realm());
    let events = vec![upsert(config_target()), upsert(config_target())];
    let mut batch = operation(events);
    batch.first().unwrap();
    let waits = batch.next(child(ApplyOutcome::Deferred(dependency)));
    assert!(matches!(waits, Ok(Next::Call(IoCall::Child(_)))));
    let outcome = done(batch.next(child(ApplyOutcome::Skipped)));
    assert_eq!(outcome.cross_topic, BTreeSet::from([dependency]));
    assert!(outcome.applied_targets.is_empty());
}

#[test]
fn refuses_barred_publisher() {
    let mut event = batch_event(upsert(config_target()));
    event.publisher_allowed = false;
    let mut batch = ApplyBatchOperation::new(config_topic(), realm(), vec![event], Vec::new());
    let outcome = done(batch.first());
    assert_eq!(outcome.rejections.len(), 1);
    assert_eq!(outcome.rejections[0].identity, identity());
}

#[test]
fn screens_foreign_targets() {
    let other_topic = irokle::TopicId::from_bytes([9; 32]);
    let node_info = batch_event(upsert(DocumentTarget::NodeInfo {
        realm_id: realm(),
        node_id: node(),
    }));
    let mut moved = ApplyBatchOperation::new(other_topic, realm(), vec![node_info], Vec::new());
    assert_eq!(done(moved.first()), BatchOutcome::default());

    let config = batch_event(upsert(config_target()));
    let mut foreign = ApplyBatchOperation::new(other_topic, realm(), vec![config], Vec::new());
    assert_eq!(done(foreign.first()).rejections.len(), 1);
}

#[test]
fn keeps_given_rejections() {
    let rejection = SyncRejection::new(identity(), upsert(config_target()), "undecodable");
    let mut batch =
        ApplyBatchOperation::new(config_topic(), realm(), Vec::new(), vec![rejection.clone()]);
    assert_eq!(done(batch.first()).rejections, vec![rejection]);
}

// A newer heartbeat that applied drops the decode rejection of an earlier one from the same
// batch before its evidence is written; a policy refusal stays, and so does all of it when the
// heartbeat changed nothing.
#[test]
fn drops_obsolete_rejections() {
    let decode = "invalid node info document: Found a bool that wasn't 0 or 1";
    let policy = "shard publisher is outside the current holder set";
    let rejected = |seq: u64, reason: &str| {
        let (identity, event) = info_upsert(seq, node());
        SyncRejection::new(identity, event, reason)
    };
    let given = vec![rejected(3, decode), rejected(4, policy)];
    let (identity, event) = info_upsert(5, node());
    let heartbeat = BatchEvent {
        event,
        actor: identity.actor,
        actor_seq: identity.actor_seq,
        position: 0,
        publisher_allowed: true,
    };
    for (applied, kept) in [(true, 1), (false, 2)] {
        let topic = identity.topic;
        let events = vec![heartbeat.clone()];
        let mut batch = ApplyBatchOperation::new(topic, realm(), events, given.clone());
        assert!(matches!(batch.first(), Ok(Next::Call(IoCall::Child(_)))));
        let outcome = ApplyOutcome::Applied {
            target: info_target(node()),
            tombstone: None,
            git_document: None,
        };
        let cleanup = batch.next(child(outcome));
        assert!(matches!(cleanup, Ok(Next::Call(IoCall::Child(_)))));
        let outcome = done(batch.next(child(applied)));
        assert_eq!(outcome.rejections.len(), kept);
        assert_eq!(outcome.rejections.last(), given.last());
    }

    // A byte-identical replay at a higher sequence keeps a newer-epoch pending rejection.
    use crate::structs::storage::node_info::AdvertisementEpoch;
    let epoch = |step| AdvertisementEpoch {
        membership_generation: 1,
        publisher_generation: step,
        observed_at_ms: step,
    };
    let (newer_id, newer_event) = info_upsert_epoch(3, node(), epoch(10));
    let newer_rej = SyncRejection::new(newer_id, newer_event, decode);
    let (mut replay_id, replay_event) = info_upsert_epoch(1, node(), epoch(5));
    replay_id.actor_seq = 5;
    let replay = BatchEvent {
        event: replay_event,
        actor: replay_id.actor,
        actor_seq: replay_id.actor_seq,
        position: 0,
        publisher_allowed: true,
    };
    let mut batch = ApplyBatchOperation::new(
        replay_id.topic,
        realm(),
        vec![replay],
        vec![newer_rej.clone()],
    );
    assert!(matches!(batch.first(), Ok(Next::Call(IoCall::Child(_)))));
    let outcome = ApplyOutcome::Applied {
        target: info_target(node()),
        tombstone: None,
        git_document: None,
    };
    assert!(matches!(
        batch.next(child(outcome)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let outcome = done(batch.next(child(true)));
    assert_eq!(outcome.rejections, vec![newer_rej]);
}

#[test]
fn routes_family_admin() {
    let target = DocumentTarget::NodeInfo {
        realm_id: realm(),
        node_id: node(),
    };
    let event = DocumentEvent::AdminOperation {
        target: target.clone(),
        event: Box::new(single_event(1)),
        placement: PlacementRef::NIL,
        origin_signature: signature(),
    };
    let topic = target.sync_topic_id(realm(), &PlacementRef::NIL);
    let events = vec![batch_event(event.clone())];
    let mut batch = ApplyBatchOperation::new(topic, realm(), events, Vec::new());
    let plan = ApplyEventPlan {
        topic_id: topic,
        actor_id: actor(),
        realm_id: realm(),
        identity: SyncQuarantineIdentity {
            topic,
            actor: actor(),
            actor_seq: 1,
            position: 0,
        },
        event,
    };
    assert_eq!(batch.first(), Ok(Next::Call(plan_call(plan))));
}

#[test]
fn coalesces_config_runs() {
    let (one, two) = (run_event(1), run_event(2));
    let mut batch = operation(vec![wrapped(one.clone()), wrapped(two.clone())]);
    assert_eq!(batch.first(), check(one.clone()));
    let second = run_checks(&[one.clone(), two.clone()]).remove(1);
    assert_eq!(batch.next(accepted()), Ok(Next::Call(plan_call(second))));
    assert_eq!(batch.next(accepted()), run_plan(vec![one, two]));
    let outcome = done(batch.next(installed(())));
    assert_eq!(
        outcome.applied_targets,
        vec![config_target(), config_target()]
    );
    assert_eq!(
        outcome.satisfied,
        BTreeSet::from([DocumentSyncDependency::RealmConfig(realm())])
    );
}

#[test]
fn flushes_before_others() {
    let (run, single) = (run_event(1), single_event(2));
    let mut batch = operation(vec![wrapped(run.clone()), wrapped(single.clone())]);
    assert_eq!(batch.first(), check(run.clone()));
    assert_eq!(batch.next(accepted()), run_plan(vec![run]));
    assert_eq!(batch.next(installed(())), check(single.clone()));
    assert_eq!(batch.next(accepted()), admin_plan(single));
    let follow = AdminFollowUp {
        sync: true,
        retry_parked: Some(realm()),
    };
    assert_eq!(batch.next(installed(follow)), Ok(Next::Call(IoCall::Sync)));
    let parked = RetryParkedPlan { realm_id: realm() };
    assert_eq!(
        batch.next(IoResult::Done),
        Ok(Next::Call(plan_call(parked)))
    );
    assert_eq!(done(batch.next(child(()))).applied_targets.len(), 2);
}

#[test]
fn flags_full_parking() {
    let snapshot = snapshot_event(1, 1);
    let mut batch = operation(vec![wrapped(snapshot.clone())]);
    batch.first().unwrap();
    let checks = vec![check_plan(snapshot.clone())];
    let plan = DistributionPlan {
        target: config_target(),
        event: snapshot,
    };
    let install = plan_call(CheckedPlan {
        checks,
        waited: Vec::new(),
        plan,
    });
    assert_eq!(batch.next(accepted()), Ok(Next::Call(install)));
    let outcome = done(batch.next(installed(Handled::Full)));
    assert!(outcome.overflowed);
    assert_eq!(outcome.applied_targets, vec![config_target()]);
}

#[test]
fn records_rejected_admin() {
    let mut batch = operation(vec![wrapped(single_event(1))]);
    batch.first().unwrap();
    let refused = checked(AdminEventValidation::Rejected("no".to_string()));
    assert_eq!(batch.next(refused), refusal(single_event(1), None));
    let outcome = done(batch.next(child(true)));
    assert_eq!(outcome.rejections[0].reason, "no");
    assert!(outcome.applied_targets.is_empty() && outcome.took_in);

    // An event that is not one of its origin says nothing about that node's clock.
    let mut batch = operation(vec![wrapped(single_event(1))]);
    batch.first().unwrap();
    let foreign = checked(AdminEventValidation::Invalid("forged".to_string()));
    let outcome = done(batch.next(foreign));
    assert_eq!(outcome.rejections[0].reason, "forged");
    assert!(!outcome.took_in);
}

// A refusal moves the clock of the config, so the checked events of the run are installed first.
#[test]
fn run_precedes_refusal() {
    let (one, two) = (run_event(1), run_event(2));
    let events = [&one, &two].map(|event| wrapped(event.clone()));
    let mut batch = operation(events.to_vec());
    batch.first().unwrap();
    batch.next(accepted()).unwrap();
    let no = || checked(AdminEventValidation::Rejected("no".to_string()));
    assert_eq!(batch.next(no()), run_plan(vec![one]));
    assert_eq!(batch.next(installed(())), check(two.clone()));
    assert_eq!(batch.next(no()), refusal(two, None));
    assert_eq!(done(batch.next(child(true))).rejections.len(), 1);
}

// An event that names what is not here gets its own row, and the topic goes on without it. From
// that row it leaves with its install, or with its refusal, but not while it waits on.
#[test]
fn waiting_leaves_decided() {
    let waiting = || checked(AdminEventValidation::Waiting);
    let event = single_event(1);
    let mut batch = operation(vec![wrapped(event.clone())]);
    batch.first().unwrap();
    let keep = plan_call(WaitPlan {
        event: event.clone(),
        waiting: WaitingEvent {
            identity: identity(),
            event: wrapped(event.clone()),
            since_ms: 0,
        },
    });
    assert_eq!(batch.next(waiting()), Ok(Next::Call(keep)));
    assert_eq!(done(batch.next(child(()))), BatchOutcome::default());

    let released = || {
        let mut batch = operation(vec![wrapped(single_event(1))]).releasing();
        batch.first().unwrap();
        batch
    };
    assert_eq!(done(released().next(waiting())), BatchOutcome::default());
    let mut batch = released();
    let install = plan_call(CheckedPlan {
        checks: vec![check_plan(event.clone())],
        waited: vec![waiting_key(&event)],
        plan: AdminOperationPlan {
            target: config_target(),
            event: event.clone(),
        },
    });
    assert_eq!(batch.next(accepted()), Ok(Next::Call(install)));
    let mut batch = released();
    let no = checked(AdminEventValidation::Rejected("no".to_string()));
    assert_eq!(batch.next(no), refusal(event, Some("no")));
    let outcome = done(batch.next(child(true)));
    assert!(outcome.rejections.is_empty() && outcome.took_in);
}

// An admin event counts whoever brings it: its origin may have left the shard since it made it.
#[test]
fn admin_needs_origin() {
    let mut event = batch_event(wrapped(single_event(1)));
    event.publisher_allowed = false;
    let mut batch = ApplyBatchOperation::new(config_topic(), realm(), vec![event], Vec::new());
    assert_eq!(batch.first(), check(single_event(1)));
}

#[test]
fn retries_deferred_admin() {
    let (waits, helps) = (single_event(1), single_event(2));
    let mut batch = operation(vec![wrapped(waits.clone()), wrapped(helps.clone())]);
    batch.first().unwrap();
    assert_eq!(batch.next(deferred(None)), check(helps.clone()));
    assert_eq!(batch.next(accepted()), admin_plan(helps));
    assert_eq!(
        batch.next(installed(AdminFollowUp::default())),
        check(waits.clone())
    );
    assert_eq!(batch.next(accepted()), admin_plan(waits));
    let outcome = done(batch.next(installed(AdminFollowUp::default())));
    assert_eq!(outcome.applied_targets.len(), 2);
    assert!(outcome.rejections.is_empty());
}

// The rights changed between the check and the install: the event is refused like any other, and
// the events of a run are checked again one after the other, before the event that ended the run.
#[test]
fn install_checks_again() {
    let (one, two, single) = (run_event(1), run_event(2), single_event(3));
    let events = [&one, &two, &single].map(|event| wrapped(event.clone()));
    let mut batch = operation(events.to_vec());
    batch.first().unwrap();
    batch.next(accepted()).unwrap();
    batch.next(accepted()).unwrap();
    assert_eq!(batch.next(refused::<()>()), check(one.clone()));
    let no = checked(AdminEventValidation::Rejected("no".to_string()));
    assert_eq!(batch.next(no), refusal(one, None));
    assert_eq!(batch.next(child(true)), check(two.clone()));
    assert_eq!(batch.next(accepted()), run_plan(vec![two]));
    assert_eq!(batch.next(installed(())), check(single.clone()));
    assert_eq!(batch.next(accepted()), admin_plan(single.clone()));
    assert_eq!(
        batch.next(refused::<AdminFollowUp>()),
        refusal(single, None)
    );
    let outcome = done(batch.next(child(true)));
    let reasons: Vec<_> = (outcome.rejections.iter())
        .map(|rejection| rejection.reason.as_str())
        .collect();
    assert_eq!(reasons, ["no", "late"]);
    assert_eq!(outcome.applied_targets.len(), 1);
}

#[test]
fn settles_unresolved_admin() {
    let dependency = DocumentSyncDependency::RealmAuthorization(realm());
    let (crossing, local) = (single_event(1), single_event(2));
    let mut batch = operation(vec![wrapped(crossing.clone()), wrapped(local.clone())]);
    batch.first().unwrap();
    assert_eq!(batch.next(deferred(Some(dependency))), check(local.clone()));
    assert_eq!(batch.next(deferred(None)), check(crossing));
    assert_eq!(batch.next(deferred(Some(dependency))), check(local.clone()));
    assert_eq!(batch.next(deferred(None)), refusal(local, None));
    let outcome = done(batch.next(child(true)));
    assert_eq!(outcome.cross_topic, BTreeSet::from([dependency]));
    assert_eq!(outcome.rejections.len(), 1);
    assert_eq!(outcome.rejections[0].reason, "waiting");
}

#[test]
fn stops_on_failure() {
    let mut batch = operation(vec![wrapped(single_event(1))]);
    batch.first().unwrap();
    let error = ApplyError::Failed("broken".to_string());
    let answer = failed::<(AdminEventValidation, Option<Arc<ConfigSnapshot>>)>(error.clone());
    assert_eq!(batch.next(answer), Err(error));
}

#[test]
fn refuses_early_results() {
    let mut batch = operation(Vec::new());
    assert_eq!(
        batch.next(IoResult::Done),
        Err(ApplyError::from(IoError::Unfinished))
    );
}
