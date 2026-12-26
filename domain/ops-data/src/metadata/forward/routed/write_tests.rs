//! Drives the routed delete and the device edit forward through their answers without I/O.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::metadata::forward::replay::tests::{fixture, record};
use aruna_core::calls::ChildOutcome;
use aruna_core::events::{Event, MetadataAnswer, NetEvent};
use aruna_core::metadata::MetadataError;
use aruna_core::user::id::UserId;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn actor() -> Actor {
    Actor {
        node_id: node(1),
        user_id: UserId::local(Ulid::from_parts(8, 8), realm()),
        realm_id: realm(),
    }
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn answer(peer: NodeId, result: Result<MetadataTransportMessage, PeerRequestError>) -> IoResult {
    let answer = MetadataAnswer {
        peer,
        elapsed: Duration::ZERO,
        result: result.map(|message| encode_message(&message).unwrap()),
    };
    IoResult::Event(Box::new(Event::Net(NetEvent::MetadataAnswer(Box::new(
        answer,
    )))))
}

fn delete() -> RouteDeleteOperation {
    RouteDeleteOperation::new((actor(), Some(node(1))), None, Ulid::from_parts(3, 3), None)
}

fn batch() -> ApplyBatchOperation {
    let batch = MetadataBatch {
        graph_iri: "urn:graph".to_string(),
        actor: [4; 32],
        counter: 1,
        base_clock: Default::default(),
        ops: Vec::new(),
        timestamp_millis: 1,
    };
    let authored = MetadataBatchSource::ReplaceRoCrate {
        jsonld: "{}".to_string(),
    };
    let token = AuthToken::bearer("token").unwrap();
    ApplyBatchOperation::new(
        (realm(), Ulid::from_parts(3, 3)),
        (Box::new(batch), authored),
        token,
    )
}

#[test]
fn delete_needs_config() {
    let mut delete = delete();
    assert!(matches!(delete.first(), Ok(Next::Call(IoCall::Child(_)))));
    let missing = child(Err::<RealmConfigDocument, _>(
        GetConfigError::DocumentNotFound,
    ));
    assert!(matches!(
        delete.next(missing),
        Err(MetadataWriteError::Undeliverable(_))
    ));
}

// After all holders of the create were replaced, those of now delete the document.
#[test]
fn replaced_holders_delete() {
    let (config, id, holder, outsider) = fixture();
    let record = record(&config, id, outsider);
    let actor = Actor {
        node_id: holder,
        realm_id: config.realm_id,
        ..actor()
    };
    let mut delete = RouteDeleteOperation::new((actor, Some(holder)), Some(record), id, None);
    delete.first().unwrap();
    let turn = delete.next(child(Ok::<_, GetConfigError>(config)));
    assert!(matches!(turn, Ok(Next::Call(_))), "{turn:?}");
    assert_eq!(delete.stage, DeleteStage::Local);
}

#[test]
fn local_delete_uncaches() {
    let mut delete = delete();
    delete.stage = DeleteStage::Local;
    let uncache = MetadataEffect::UncacheRecord {
        document_id: Ulid::from_parts(3, 3),
    };
    assert_eq!(
        delete.next(child(Ok::<_, DeleteDocumentError>(()))),
        Ok(Next::Then {
            output: (),
            calls: vec![metadata_call(uncache)],
        })
    );
}

#[test]
fn forwarded_delete_confirmed() {
    let mut delete = delete();
    delete.stage = DeleteStage::Forward;
    let deleted = child(Ok::<_, HolderWriteError>(
        MetadataTransportMessage::ForwardedDelete,
    ));
    assert_eq!(delete.next(deleted), Ok(Next::Done(())));
    delete.stage = DeleteStage::Forward;
    let refused = child(Err::<MetadataTransportMessage, _>(
        HolderWriteError::Forbidden,
    ));
    assert_eq!(delete.next(refused), Err(MetadataWriteError::Forbidden));
}

#[test]
fn unsent_tries_next() {
    let mut apply = batch();
    apply.holders = VecDeque::from([node(3)]);
    apply.asked = Some(node(2));
    let unsent = PeerRequestError::NotSent(MetadataError::HandleMissing);
    let turn = apply.next(answer(node(2), Err(unsent)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Effect(_)))));
    assert_eq!(apply.asked, Some(node(3)));
}

// A holder that has not seen the document yet does not decide for the others. It is gone only when
// all of them say so.
#[test]
fn absent_tries_next() {
    let absent = || {
        Ok(MetadataTransportMessage::ForwardedApplyBatch {
            result: Err(SyncRefusal::NotFound),
        })
    };
    let lost = || Err(PeerRequestError::NotSent(MetadataError::HandleMissing));
    for (answers, gone) in [
        ([absent(), absent()], true),
        ([absent(), lost()], false),
        ([lost(), absent()], false),
    ] {
        let mut apply = batch();
        apply.holders = VecDeque::from([node(3)]);
        apply.asked = Some(node(2));
        let [first, second] = answers;
        let turn = apply.next(answer(node(2), first));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Effect(_)))));
        let ended = apply.next(answer(node(3), second));
        assert_eq!(matches!(ended, Err(MetadataWriteError::NotFound)), gone);
        let failed = matches!(ended, Err(MetadataWriteError::Undeliverable(_)));
        assert_eq!(failed, !gone);
    }
}

#[test]
fn ambiguous_edit_stops() {
    let mut apply = batch();
    apply.holders = VecDeque::from([node(3)]);
    apply.asked = Some(node(2));
    let turn = apply.next(answer(node(2), Err(PeerRequestError::TimedOut)));
    assert!(matches!(turn, Err(MetadataWriteError::Unreachable(_))));
}

// Only when no holder answered, the edit reached nobody. A frame that cannot be sent counts as
// the fault of the edit.
#[test]
fn silent_holders_unreachable() {
    let refused = || MetadataTransportMessage::ForwardedApplyBatch {
        result: Err(SyncRefusal::Unavailable),
    };
    let lost = || Err(PeerRequestError::NotSent(MetadataError::HandleMissing));
    let broken = || {
        let error = MetadataError::InvalidInput("bad frame".to_string());
        Err(PeerRequestError::NotSent(error))
    };
    let hung_up = || Err(PeerRequestError::Failed(MetadataError::HandleMissing));
    let timed_out = || Err(PeerRequestError::TimedOut);
    for (answers, unreachable) in [
        ([lost(), lost()], true),
        ([lost(), timed_out()], true),
        ([Ok(refused()), lost()], false),
        ([Ok(refused()), timed_out()], false),
        ([Ok(refused()), hung_up()], false),
        ([lost(), broken()], false),
    ] {
        let mut apply = batch();
        apply.holders = VecDeque::from([node(3)]);
        apply.asked = Some(node(2));
        let [first, second] = answers;
        assert!(apply.next(answer(node(2), first)).is_ok());
        let end = apply.next(answer(node(3), second));
        let expected = match unreachable {
            true => matches!(end, Err(MetadataWriteError::Unreachable(_))),
            false => matches!(end, Err(MetadataWriteError::Undeliverable(_))),
        };
        assert!(expected, "{end:?}");
    }
}

#[test]
fn refused_edit_classified() {
    let mut apply = batch();
    apply.asked = Some(node(2));
    let refused = MetadataTransportMessage::ForwardedApplyBatch {
        result: Err(SyncRefusal::Forbidden),
    };
    let turn = apply.next(answer(node(2), Ok(refused)));
    assert_eq!(turn, Err(MetadataWriteError::Forbidden));
}

#[test]
fn no_holder_left() {
    let mut apply = batch();
    assert!(matches!(
        apply.ask(),
        Err(MetadataWriteError::Undeliverable(_))
    ));
}
