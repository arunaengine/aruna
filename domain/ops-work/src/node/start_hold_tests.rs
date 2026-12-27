//! Tests when a restored node may serve, by the calls and answers of each step.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;
use aruna_core::events::{Event, NetEvent};
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::types::Value;
use aruna_core::user::id::UserId;
use aruna_ops_identity::shard::restore::plan::ShardRestorePass;

use super::*;
use crate::tests::records::REALM;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

/// The settings of a realm with these nodes.
fn settings(nodes: &[(u8, RealmNodeKind)]) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(REALM, Vec::new(), 5);
    for (seed, kind) in nodes {
        config.ensure_node(node(*seed), kind.clone());
    }
    config
}

fn read(config: RealmConfigDocument) -> IoResult {
    IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(config)))
}

fn answer(event: CatchUpEvent) -> IoResult {
    IoResult::Event(Box::new(Event::Net(NetEvent::ConfigCatchUp(event))))
}

fn counted() -> IoResult {
    let target = irokle::ActorClock::default();
    answer(CatchUpEvent::Counted { target })
}

fn covered(covered: bool) -> IoResult {
    answer(CatchUpEvent::Applied { covered })
}

fn silent() -> IoResult {
    answer(CatchUpEvent::Failed("down".into()))
}

fn asks(gap: StartGap, peer: u8) -> HoldTurn {
    let topic = StartHoldOperation::new(node(1), REALM).topic(gap);
    let peer = node(peer);
    let round = CatchUpEffect::Round { topic, peer };
    let effect = Effect::Net(NetEffect::ConfigCatchUp(Box::new(round)));
    Ok(Next::Call(IoCall::Effect(Box::new(effect))))
}

fn opens() -> HoldTurn {
    Ok(Next::Call(IoCall::Delete(vec![hold_row()])))
}

/// A held node 1 after it read the settings of a realm with `nodes`.
fn held(nodes: &[(u8, RealmNodeKind)]) -> (StartHoldOperation, HoldTurn) {
    let mut hold = StartHoldOperation::new(node(1), REALM);
    hold.first().unwrap();
    let mark = IoResult::Values(vec![Some(Value::from([1u8].as_slice()))]);
    hold.next(mark).unwrap();
    let turn = hold.next(read(settings(nodes)));
    (hold, turn)
}

// A node that was only switched off has no hold, and a restored one without others waits for
// nobody: the only node of a realm and a device.
#[test]
fn alone_opens_directly() {
    let mut started = StartHoldOperation::new(node(1), REALM);
    let mark = IoCall::Read(vec![hold_row()]);
    assert_eq!(started.first(), Ok(Next::Call(mark)));
    let none = IoResult::Values(vec![None]);
    assert_eq!(started.next(none), Ok(Next::Done(None)));

    let (mut only, turn) = held(&[(1, RealmNodeKind::Management)]);
    assert_eq!(turn, opens());
    assert_eq!(only.next(IoResult::Done), Ok(Next::Done(None)));
    let owner = UserId::local(ulid::Ulid::from_bytes([1; 16]), REALM);
    let device = RealmNodeKind::User { owner };
    let (_, turn) = held(&[(1, device), (2, RealmNodeKind::Management)]);
    assert_eq!(turn, opens());
}

// Settings that do not name this node are no reason to serve.
#[test]
fn unlisted_node_waits() {
    let (_, turn) = held(&[(2, RealmNodeKind::Management)]);
    assert_eq!(turn, Ok(Next::Done(Some(StartGap::Settings))));
}

// All management nodes are asked, and another one only if none of them answers.
#[test]
fn silent_managers_replaced() {
    let nodes = [
        (1, RealmNodeKind::Server),
        (2, RealmNodeKind::Management),
        (3, RealmNodeKind::Server),
    ];
    let (mut hold, turn) = held(&nodes);
    assert_eq!(turn, asks(StartGap::Settings, 2));
    assert_eq!(hold.next(silent()), asks(StartGap::Settings, 3));
    let nobody = hold.next(silent());
    assert_eq!(nobody, Ok(Next::Done(Some(StartGap::Settings))));

    let (mut hold, _) = held(&nodes);
    hold.next(silent()).unwrap();
    assert!(matches!(hold.next(counted()), Ok(Next::Call(_))));
    assert_eq!(hold.step, HoldStep::Applied(StartGap::Settings));
    // The silent one is not asked for the rights as well.
    assert_eq!(hold.next(covered(true)), asks(StartGap::Rights, 3));
}

// The settings, the rights and every shard have to be there, in this order.
#[test]
fn opens_after_everything() {
    let nodes = [(1, RealmNodeKind::Server), (2, RealmNodeKind::Management)];
    let (mut hold, _) = held(&nodes);
    hold.next(counted()).unwrap();
    let behind = hold.next(covered(false));
    assert_eq!(behind, Ok(Next::Done(Some(StartGap::Settings))));

    let (mut hold, _) = held(&nodes);
    hold.next(counted()).unwrap();
    assert_eq!(hold.next(covered(true)), asks(StartGap::Rights, 2));
    assert_eq!(hold.next(silent()), Ok(Next::Done(Some(StartGap::Rights))));

    // A pass that could not read its plan compared nothing.
    let (mut hold, _) = held(&nodes);
    for step in [counted(), covered(true), counted(), covered(true)] {
        hold.next(step).unwrap();
    }
    let blind = (ShardRestorePass::default(), ShardRestoreCursor::default());
    let blind = IoResult::Child(ChildOutcome::new(Ok::<RestoredPass, IoError>(blind)));
    let gap = Ok(Next::Done(Some(StartGap::Settings)));
    assert_eq!(hold.next(blind), gap);

    let topics = held_topics(&settings(&nodes), node(1), REALM);
    let stored = CatchUpEffect::Stored { topics };
    let stored = Effect::Net(NetEffect::ConfigCatchUp(Box::new(stored)));
    let stored = Ok(Next::Call(IoCall::Effect(Box::new(stored))));
    let shards = Ok(Next::Done(Some(StartGap::Shards(3))));
    for (open, last) in [(3usize, shards), (0, stored)] {
        let (mut hold, _) = held(&nodes);
        for step in [counted(), covered(true), counted(), covered(true)] {
            hold.next(step).unwrap();
        }
        assert_eq!(hold.step, HoldStep::Compare);
        for wrapped in [false, true] {
            let pass = ShardRestorePass {
                wrapped,
                enumerated: true,
                ..ShardRestorePass::default()
            };
            let pass: RestoredPass = (pass, ShardRestoreCursor::default());
            let pass = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(pass)));
            hold.next(pass).unwrap();
        }
        assert_eq!(hold.step, HoldStep::Renewed);
        hold.next(read(settings(&nodes))).unwrap();
        let count = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(open)));
        assert_eq!(hold.next(count), last);
        if open == 0 {
            // What arrived has to be applied as well.
            assert_eq!(hold.next(covered(true)), opens());
            hold.step = HoldStep::Stored;
            let waits = hold.next(covered(false));
            assert_eq!(waits, Ok(Next::Done(Some(StartGap::Changes))));
        }
    }
}

// A round that stopped at its page limit goes on with the same node.
#[test]
fn partial_round_continues() {
    let nodes = [(1, RealmNodeKind::Server), (2, RealmNodeKind::Management)];
    let (mut hold, _) = held(&nodes);
    let partial = hold.next(answer(CatchUpEvent::Partial));
    assert_eq!(partial, asks(StartGap::Settings, 2));
    hold.next(counted()).unwrap();
    assert_eq!(hold.step, HoldStep::Applied(StartGap::Settings));
}
