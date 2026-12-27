//! Tests the realm config catch-up by its calls and results for each answer of each step.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;

use aruna_core::structs::identity::realm::RealmNodeKind;

use super::*;
use crate::tests::records::REALM;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn target(seq: u64) -> irokle::ActorClock {
    let mut clock = irokle::ActorClock::default();
    let peer = irokle::PeerId::from_bytes([1u8; 32]);
    let topic = CatchUpOperation::new(node(1), REALM).topic();
    clock.set(irokle::actor_id_for(topic, peer), seq);
    clock
}

/// A realm config with node 1 as `local` and `managers` as management nodes.
fn config(local: RealmNodeKind, managers: &[u8]) -> IoResult {
    let mut config = RealmConfigDocument::new(REALM, Vec::new(), 5);
    config.ensure_node(node(1), local);
    for seed in managers {
        config.ensure_node(node(*seed), RealmNodeKind::Management);
    }
    IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(config)))
}

fn answer(event: CatchUpEvent) -> IoResult {
    IoResult::Event(Box::new(Event::Net(NetEvent::ConfigCatchUp(event))))
}

fn ask(effect: CatchUpEffect) -> CatchUpNext {
    let effect = Effect::Net(NetEffect::ConfigCatchUp(Box::new(effect)));
    Ok(Next::Call(IoCall::Effect(Box::new(effect))))
}

fn round(peer: u8) -> CatchUpNext {
    let topic = CatchUpOperation::new(node(1), REALM).topic();
    ask(CatchUpEffect::Round {
        topic,
        peer: node(peer),
    })
}

fn config_read() -> CatchUpNext {
    Ok(Next::Call(IoCall::child(GetConfigOperation::new(REALM))))
}

fn contact() -> CatchUpNext {
    let refresh = RefreshContactOperation::new(7_000, false);
    Ok(Next::Call(IoCall::child(refresh)))
}

fn marker_read() -> CatchUpNext {
    let marker = (COMPUTE_DEPARTURE_KEYSPACE, Key::from(DISCARD_KEY));
    let [restored, contact] = behind_rows();
    Ok(Next::Call(IoCall::Read(vec![marker, restored, contact])))
}

fn started() -> CatchUpOperation {
    started_after(None, None)
}

/// A pass of a node with these times of its restore and its last contact.
fn started_after(restored: Option<u64>, contact: Option<u64>) -> CatchUpOperation {
    let time = |ms: Option<u64>| ms.map(|ms| Value::from(ms.to_be_bytes().as_slice()));
    let mut operation = CatchUpOperation::new(node(1), REALM);
    operation.stamp(7_000);
    assert_eq!(operation.first(), marker_read());
    let rows = IoResult::Values(vec![None, time(restored), time(contact)]);
    assert_eq!(operation.next(rows), config_read());
    operation
}

fn outcome(caught_up: bool, unanswered: Vec<NodeId>) -> CatchUpNext {
    Ok(Next::Done(CatchUpOutcome {
        caught_up,
        unanswered,
    }))
}

// Every answering management node counts; once the applied cursor covers its target and the
// config names no new manager, the contact row is refreshed.
#[test]
fn counts_answering_managers() {
    let mut operation = started();
    assert_eq!(
        operation.next(config(RealmNodeKind::Server, &[2, 3])),
        round(2)
    );
    assert_eq!(
        operation.next(answer(CatchUpEvent::Counted { target: target(4) })),
        round(3)
    );
    let topic = operation.topic();
    let applied = ask(CatchUpEffect::Applied {
        topic,
        targets: vec![target(4)],
    });
    assert_eq!(
        operation.next(answer(CatchUpEvent::Failed("down".into()))),
        applied
    );
    let covered = answer(CatchUpEvent::Applied { covered: true });
    assert_eq!(operation.next(covered), config_read());
    assert_eq!(
        operation.next(config(RealmNodeKind::Server, &[2, 3])),
        contact()
    );
    let lift = IoCall::child(LiftFenceOperation::new(node(1), REALM));
    let refreshed = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(())));
    assert_eq!(operation.next(refreshed), Ok(Next::Call(lift)));
    let lifted = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true)));
    let stop = IoCall::child(StopWorkOperation::new(node(1), REALM));
    assert_eq!(operation.next(lifted), Ok(Next::Call(stop)));
    // Work that could not be stopped waits for the next pass and holds nothing up.
    let unstopped = IoResult::Child(ChildOutcome::new(Err::<(), _>(IoError::Unfinished)));
    assert_eq!(operation.next(unstopped), outcome(true, vec![node(3)]));
}

// Without a counted round, or with targets not applied yet, the node has not caught up.
#[test]
fn uncounted_waits() {
    let mut partial = started();
    partial.next(config(RealmNodeKind::Server, &[2])).unwrap();
    let none = partial.next(answer(CatchUpEvent::Partial));
    assert_eq!(none, outcome(false, vec![node(2)]));
    let mut behind = started();
    behind.next(config(RealmNodeKind::Server, &[2])).unwrap();
    behind
        .next(answer(CatchUpEvent::Counted { target: target(1) }))
        .unwrap();
    let uncovered = behind.next(answer(CatchUpEvent::Applied { covered: false }));
    assert_eq!(uncovered, outcome(false, Vec::new()));
}

// A lone management node and a device have no one to wait on and refresh the contact at once.
#[test]
fn alone_refreshes_contact() {
    let mut manager = started();
    assert_eq!(
        manager.next(config(RealmNodeKind::Management, &[])),
        contact()
    );
    let owner = aruna_core::user::id::UserId::local(ulid::Ulid::from_bytes([4; 16]), REALM);
    let mut device = started();
    assert_eq!(
        device.next(config(RealmNodeKind::User { owner }, &[2])),
        contact()
    );
}

// The servers hold what the only management node changed after its backup. A restored one has no
// contact before one of them answered; any other pass of it needs none.
#[test]
fn restored_manager_asks() {
    let with_server = || {
        let mut config = RealmConfigDocument::new(REALM, Vec::new(), 5);
        config.ensure_node(node(1), RealmNodeKind::Management);
        config.ensure_node(node(2), RealmNodeKind::Server);
        IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(config)))
    };
    for last in [None, Some(299)] {
        let mut silent = started_after(Some(300), last);
        assert_eq!(silent.next(with_server()), round(2));
        let failed = silent.next(answer(CatchUpEvent::Failed("down".into())));
        assert_eq!(failed, outcome(false, vec![node(2)]));
    }
    let mut answered = started_after(Some(300), None);
    assert_eq!(answered.next(with_server()), round(2));
    let counted = answer(CatchUpEvent::Counted { target: target(4) });
    answered.next(counted).unwrap();
    let covered = answer(CatchUpEvent::Applied { covered: true });
    assert_eq!(answered.next(covered), config_read());
    assert_eq!(answered.next(with_server()), contact());

    let owner = aruna_core::user::id::UserId::local(ulid::Ulid::from_bytes([4; 16]), REALM);
    for kind in [RealmNodeKind::Management, RealmNodeKind::User { owner }] {
        let mut alone = started_after(Some(300), None);
        assert_eq!(alone.next(config(kind, &[])), contact());
    }
    for (restored, last) in [(None, None), (None, Some(1)), (Some(300), Some(300))] {
        let mut current = started_after(restored, last);
        assert_eq!(current.next(with_server()), contact());
    }
}

// A manager the sync revealed is asked too, and a round with a replaced manager does not count.
#[test]
fn replaced_manager_ignored() {
    let mut operation = started();
    operation.next(config(RealmNodeKind::Server, &[2])).unwrap();
    operation
        .next(answer(CatchUpEvent::Counted { target: target(2) }))
        .unwrap();
    operation
        .next(answer(CatchUpEvent::Applied { covered: true }))
        .unwrap();
    assert_eq!(
        operation.next(config(RealmNodeKind::Server, &[4])),
        round(4)
    );
    let unanswered = operation.next(answer(CatchUpEvent::Partial));
    assert_eq!(unanswered, outcome(false, vec![node(4)]));
}

// A caught-up node passes again after the refresh spacing, any other after the retry spacing.
#[test]
fn spaces_next_pass() {
    let caught = Ok(CatchUpOutcome {
        caught_up: true,
        unanswered: Vec::new(),
    });
    assert_eq!(next_pass(&caught), CATCH_UP_REFRESH);
    let waiting = Ok(CatchUpOutcome {
        caught_up: false,
        unanswered: Vec::new(),
    });
    assert_eq!(next_pass(&waiting), CATCH_UP_RETRY);
    assert_eq!(next_pass(&Err(IoError::Unfinished)), CATCH_UP_RETRY);
}

// While an unfinished discard still holds reservations nothing is refreshed; once none is left
// the contact refresh also deletes the marker.
#[test]
fn discard_marker_waits() {
    let marked = || {
        let mut operation = CatchUpOperation::new(node(1), REALM);
        operation.stamp(7_000);
        operation.first().unwrap();
        let marker = IoResult::Values(vec![Some(Value::from(&[][..])), None, None]);
        let held = IoCall::child(HeldReservations::all());
        assert_eq!(operation.next(marker), Ok(Next::Call(held)));
        operation
    };
    let job_id = aruna_core::structs::execution::job::identity::JobId::from_bytes([8; 16]);
    let reservation = JobReservationRecord {
        execution_id: ulid::Ulid::from_bytes([7; 16]),
        job_id,
        logical_job_id: job_id,
        resources: aruna_core::structs::execution::job::family::EffectiveResources {
            cpu_cores: 1,
            ram_bytes: 0,
            disk_bytes: 0,
            max_walltime_ms: 0,
            preemptible: false,
            gpus: 0,
        },
        created_at_ms: 1,
        subject_generation: 0,
        subject_digest: [0u8; 32],
        config_clock: Default::default(),
        backend: "default".to_string(),
        config_generation: 0,
        config_digest: [0; 32],
    };
    let holding = IoResult::Child(ChildOutcome::new(Ok::<_, LifecycleError>(vec![
        reservation,
    ])));
    assert_eq!(marked().next(holding), outcome(false, Vec::new()));
    let mut released = marked();
    let none = IoResult::Child(ChildOutcome::new(Ok::<_, LifecycleError>(Vec::<
        JobReservationRecord,
    >::new())));
    assert_eq!(released.next(none), config_read());
    let refresh = IoCall::child(RefreshContactOperation::new(7_000, true));
    let alone = config(RealmNodeKind::Management, &[]);
    assert_eq!(released.next(alone), Ok(Next::Call(refresh)));
}

// The refresh writes the contact and deletes the marker in one transaction.
#[test]
fn refresh_clears_marker() {
    let mut refresh = RefreshContactOperation::new(7_000, true);
    assert_eq!(refresh.transaction(), TransactionMode::Write);
    assert!(matches!(refresh.first(), Ok(Next::Call(IoCall::Write(_)))));
    let marker = (COMPUTE_DEPARTURE_KEYSPACE, Key::from(DISCARD_KEY));
    assert_eq!(
        refresh.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(vec![marker])))
    );
    assert_eq!(refresh.next(IoResult::Done), Ok(Next::Done(())));
    let mut plain = RefreshContactOperation::new(7_000, false);
    plain.first().unwrap();
    assert_eq!(plain.next(IoResult::Done), Ok(Next::Done(())));
}
