//! Drives the document query through its record, config, local and replica answers without I/O.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::effects::Effect;
use aruna_core::events::{Event, MetadataAnswer, NetEvent, PeerRequestError};
use ulid::Ulid;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn record() -> MetadataRegistryRecord {
    let document_id = Ulid::from_parts(3, 3);
    MetadataRegistryRecord {
        realm_id: realm(),
        group_id: Ulid::from_parts(2, 2),
        document_id,
        document_path: "datasets/query".to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: String::new(),
        placement: aruna_core::structs::placement::record::PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: Ulid::from_parts(4, 4),
        last_event_id: Ulid::from_parts(5, 5),
    }
}

fn request(mode: Option<ApiQueryMode>, allow_partial: bool) -> DocumentQueryRequest {
    DocumentQueryRequest {
        document_id: record().document_id,
        auth: None,
        bearer_token: None,
        query: "SELECT * WHERE { ?s ?p ?o }".to_string(),
        mode,
        allow_partial,
    }
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn results() -> MetadataQueryResults {
    MetadataQueryResults::Boolean(true)
}

/// A query of this node's own copy, answered up to its readable check.
fn readable(request: DocumentQueryRequest) -> (DocumentQueryOperation, QueryTurn) {
    let mut query = DocumentQueryOperation::new(realm(), node(1), request);
    assert!(matches!(query.first(), Ok(Next::Call(IoCall::Child(_)))));
    let turn = readable_here(&mut query);
    (query, turn)
}

/// Answers the record and the readable check of this node's copy.
fn readable_here(query: &mut DocumentQueryOperation) -> QueryTurn {
    let found = child(Ok::<_, LiveRecordsError>(Some(record())));
    assert!(matches!(
        query.next(found),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    query.next(child(Ok::<_, MetadataApiError>(())))
}

/// A query of the document's replicas, waiting for the realm config.
fn routed(allow_partial: bool) -> DocumentQueryOperation {
    let mut query = DocumentQueryOperation::new(realm(), node(1), request(None, allow_partial));
    assert!(matches!(query.first(), Ok(Next::Call(IoCall::Child(_)))));
    query
}

fn no_record() -> IoResult {
    child(Ok::<Option<MetadataRegistryRecord>, LiveRecordsError>(None))
}

#[test]
fn document_not_found() {
    let local = request(Some(ApiQueryMode::Local), false);
    let mut query = DocumentQueryOperation::new(realm(), node(1), local);
    query.first().unwrap();
    assert_eq!(query.next(no_record()), Err(MetadataApiError::NotFound));
}

// A document that is missing here and one the caller may not read take the same way: the other
// replica is asked, and without it the answer is the same as well.
#[test]
fn hidden_reads_missing() {
    let next_turns = |hidden: bool| {
        let mut query = routed(false);
        query.holders = VecDeque::from([node(1), node(2)]);
        query.next_holder().unwrap();
        let turn = match hidden {
            true => {
                query
                    .next(child(Ok::<_, LiveRecordsError>(Some(record()))))
                    .unwrap();
                query.next(child(Err::<(), _>(MetadataApiError::NotFound)))
            }
            false => query.next(no_record()),
        };
        assert!(matches!(turn, Ok(Next::Call(IoCall::Effect(_)))));
        query.answered(node(2), Err(MetadataReadError::NotFound))
    };
    assert_eq!(next_turns(true), Err(MetadataApiError::NotFound));
    assert_eq!(next_turns(false), Err(MetadataApiError::NotFound));
    // An unreachable replica may hold the document, so nobody is told that it is missing.
    let mut query = routed(false);
    query.holders = VecDeque::from([node(1)]);
    query.stats.nodes_failed = 1;
    query.next_holder().unwrap();
    assert_eq!(
        query.next(no_record()),
        Err(MetadataApiError::ServiceUnavailable)
    );
}

#[test]
fn local_queries_here() {
    let (mut query, turn) = readable(request(Some(ApiQueryMode::Local), false));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = query.next(child(Ok::<_, StorageReadError>(true)));
    let local = LocalQueryOperation::new(
        (realm(), None),
        Some(vec![record().graph_iri]),
        request(None, false).query,
    );
    let call = IoCall::child(local);
    assert_eq!(turn, Ok(Next::Call(call)));
    let Ok(Next::Done(done)) = query.next(child(Ok::<_, MetadataError>(results()))) else {
        panic!("expected the results");
    };
    assert_eq!(done.results, results());
    assert_eq!(done.fanout_stats.nodes_queried, 1);
}

#[test]
fn unreadable_config_partial() {
    let mut strict = routed(false);
    let missing = || {
        child(Err::<RealmConfigDocument, _>(
            GetConfigError::DocumentNotFound,
        ))
    };
    assert_eq!(
        strict.next(missing()),
        Err(MetadataApiError::ServiceUnavailable)
    );

    let mut partial = routed(true);
    partial.next(missing()).unwrap();
    readable_here(&mut partial).unwrap();
    partial
        .next(child(Ok::<_, StorageReadError>(true)))
        .unwrap();
    let Ok(Next::Done(done)) = partial.next(child(Ok::<_, MetadataError>(results()))) else {
        panic!("expected the partial results");
    };
    assert!(done.fanout_stats.discovery_failed);
    assert_eq!(done.fanout_stats.nodes_failed, 1);
}

#[test]
fn replicas_tried_ordered() {
    let mut query = routed(false);
    query.holders = VecDeque::from([node(2), node(1)]);
    let Ok(Next::Call(IoCall::Effect(effect))) = query.next_holder() else {
        panic!("expected the replica request");
    };
    assert!(matches!(*effect, Effect::Net(_)));
    let refused = MetadataAnswer {
        peer: node(2),
        elapsed: Duration::ZERO,
        result: Err(PeerRequestError::TimedOut),
    };
    let refused = IoResult::Event(Box::new(Event::Net(NetEvent::MetadataAnswer(Box::new(
        refused,
    )))));
    // The unavailable replica is skipped; this node answers next.
    assert!(matches!(
        query.next(refused),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    readable_here(&mut query).unwrap();
    query.next(child(Ok::<_, StorageReadError>(true))).unwrap();
    let Ok(Next::Done(done)) = query.next(child(Ok::<_, MetadataError>(results()))) else {
        panic!("expected the local results");
    };
    assert_eq!(done.fanout_stats.nodes_queried, 2);
    assert_eq!(done.fanout_stats.nodes_failed, 0);
}

#[test]
fn refusal_outlasts_misses() {
    let mut query = routed(false);
    let forbidden = query.answered(node(2), Err(MetadataReadError::Forbidden));
    assert_eq!(forbidden, Err(MetadataApiError::Forbidden));
}

#[test]
fn refused_query_ends() {
    // No other replica can answer a query the store refuses for good; one out of time may pass.
    let answered = |error: MetadataError| {
        let mut query = routed(false);
        query.holders = VecDeque::from([node(1), node(2)]);
        query.next_holder().unwrap();
        readable_here(&mut query).unwrap();
        query.next(child(Ok::<_, StorageReadError>(true))).unwrap();
        query.next(child(Err::<MetadataQueryResults, _>(error)))
    };
    let limit = MetadataError::InvalidInput("result rows exceeds limit 10000".to_string());
    let refused = answered(limit);
    assert!(
        matches!(refused, Err(MetadataApiError::InvalidQuery(_))),
        "{refused:?}"
    );
    let late = answered(MetadataError::TimedOut("too slow".to_string()));
    assert!(
        matches!(late, Ok(Next::Call(IoCall::Effect(_)))),
        "{late:?}"
    );
}
