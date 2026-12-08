//! Tests the visibility index calls for private records, datestamps, pruning and rebuilds.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::structs::placement::record::PlacementRef;

fn record(public: bool) -> MetadataRegistryRecord {
    let document_id = Ulid::from_parts(3, 3);
    MetadataRegistryRecord {
        realm_id: RealmId::from_bytes([1; 32]),
        group_id: Ulid::from_parts(2, 2),
        document_id,
        document_path: "doc".to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public,
        permission_path: String::new(),
        placement: PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 10,
        establishing_event_id: Ulid::from_parts(4, 4),
        last_event_id: Ulid::from_parts(4, 4),
    }
}

fn state(state: &VisibilityState) -> IoResult {
    let value = postcard::to_allocvec(state).unwrap();
    IoResult::Values(vec![Some(ByteView::from(value))])
}

#[test]
fn private_never_anonymous() {
    let mut readable = AnonReadableOperation::new(record(false));
    assert_eq!(readable.first(), Ok(Next::Done(false)));
}

#[test]
fn unpublished_datestamp_unavailable() {
    let mut datestamp = EffectiveDatestampOperation::new(record(true));
    assert_eq!(datestamp.first(), Ok(Next::Call(state_read())));
    let unready = VisibilityState::default();
    assert_eq!(
        datestamp.next(state(&unready)),
        Err(VisibilityError::Unavailable)
    );
}

#[test]
fn published_datestamp_read() {
    let mut datestamp = EffectiveDatestampOperation::new(record(true));
    datestamp.first().unwrap();
    let ready = VisibilityState {
        generation: 2,
        ready: true,
        ..VisibilityState::default()
    };
    let row = index_row(2, 10, Ulid::from_parts(3, 3));
    assert_eq!(
        datestamp.next(state(&ready)),
        Ok(Next::Call(IoCall::Read(vec![row])))
    );
    let value = IoResult::Values(vec![Some(ByteView::from(12u64.to_be_bytes().to_vec()))]);
    assert_eq!(datestamp.next(value), Ok(Next::Done(12)));
}

#[test]
fn missing_state_unavailable() {
    let mut page = VisiblePageOperation::new((0, u64::MAX), None, 5);
    page.first().unwrap();
    let missing = IoResult::Values(vec![None]);
    assert_eq!(page.next(missing), Err(VisibilityError::Unavailable));
}

#[test]
fn prune_ends_idle() {
    let mut pass = VisibilityPassOperation::new();
    pass.first().unwrap();
    let pruning = VisibilityState {
        generation: 3,
        ready: true,
        pruning: true,
        ..VisibilityState::default()
    };
    assert!(matches!(
        pass.next(state(&pruning)),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let stale = index_key(2, 10, Ulid::from_parts(3, 3));
    let scan = Event::Storage(StorageEvent::IterResult {
        values: vec![(stale.clone(), ByteView::from(10u64.to_be_bytes().to_vec()))],
        next_start_after: None,
    });
    let deleted = pass.next(IoResult::Event(Box::new(scan)));
    let row = (VISIBILITY_INDEX_KEYSPACE, stale);
    assert_eq!(deleted, Ok(Next::Call(IoCall::Delete(vec![row]))));
    assert!(matches!(
        pass.next(IoResult::Done),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    assert_eq!(pass.next(IoResult::Done), Ok(Next::Done(PassOutcome::Idle)));
}

#[test]
fn rebuild_reads_generation() {
    let mut rebuild = RebuildIndexOperation::new();
    assert!(matches!(rebuild.first(), Ok(Next::Call(IoCall::Child(_)))));
    let idle: Result<PassOutcome, VisibilityError> = Ok(PassOutcome::Idle);
    let answered = rebuild.next(IoResult::Child(ChildOutcome::new(idle)));
    assert_eq!(answered, Ok(Next::Call(state_read())));
    let published = VisibilityState {
        generation: 7,
        ..VisibilityState::default()
    };
    assert_eq!(rebuild.next(state(&published)), Ok(Next::Done(7)));
}
