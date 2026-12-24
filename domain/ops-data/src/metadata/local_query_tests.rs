//! Drives the local query through its cache, record, access and graph answers without I/O.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::metadata::api::access::tests::{access_for, realm};
use crate::metadata::visible_scope::call_tests::{answer, record};
use crate::tests::calls::{child, runs_child};

const ASK: &str = "ASK { ?s ?p ?o }";

fn entry(entry: Option<(MetadataQueryResults, usize)>) -> IoResult {
    answer(MetadataEvent::QueryCacheEntry {
        stamp: [4, 5],
        entry: entry.map(Box::new),
    })
}

// Walks a query over a graph filter to its cache lookup, with `visible` as what of it the caller
// may read.
fn filtered(
    graph_iris: Vec<String>,
    visible: Vec<MetadataRegistryRecord>,
) -> (LocalQueryOperation, Turn) {
    let mut query = LocalQueryOperation::new((realm(), None), Some(graph_iris), ASK.to_string());
    let stamp = graph_call(MetadataEffect::QueryCacheStamp);
    assert_eq!(query.first(), Ok(Next::Call(stamp)));
    assert!(matches!(
        query.next(entry(None)),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    let rows = [record(1), record(2)].map(|record| Some(encoded(&record)));
    assert!(runs_child(query.next(IoResult::Values(rows.to_vec()))));
    let scope = VisibleRecords {
        records: visible,
        readable_groups: 0,
    };
    let lookup = query.next(child(Ok::<_, MetadataError>(scope)));
    (query, lookup)
}

fn encoded(record: &MetadataRegistryRecord) -> aruna_core::types::Value {
    postcard::to_allocvec(record).unwrap().into()
}

/// Answers a query without a filter up to its cache lookup.
fn looked_up(query: &mut LocalQueryOperation) -> Turn {
    assert!(runs_child(query.next(entry(None))), "the groups are read");
    let groups = Ok::<_, IoError>(vec![record(1).group_id]);
    assert!(runs_child(query.next(child(groups))), "the rights are read");
    let access = access_for(&[record(1)], None);
    query.next(child(Ok::<_, MetadataApiError>(access)))
}

fn open_query() -> LocalQueryOperation {
    let mut query = LocalQueryOperation::new((realm(), None), None, ASK.to_string());
    query.first().unwrap();
    query
}

#[test]
fn query_validation_allows() {
    parse_metadata_query("SELECT ?s WHERE { ?s a schema:Dataset }")
        .expect("common metadata prefixes are available");
    parse_metadata_query("ASK WHERE { ?s ?p ?o }").expect("ASK is supported");

    for query in [
        "CONSTRUCT WHERE { ?s ?p ?o }",
        "INSERT DATA { <urn:s> <urn:p> <urn:o> }",
        "SELECT * WHERE { SERVICE <https://example.com/sparql> { ?s ?p ?o } }",
        "SELECT * WHERE { FILTER EXISTS { SERVICE <https://example.com/sparql> { ?s ?p ?o } } }",
    ] {
        assert!(
            matches!(
                parse_metadata_query(query),
                Err(MetadataError::InvalidInput(_))
            ),
            "query should be rejected: {query}"
        );
    }
}

#[test]
fn query_validation_rejects() {
    assert!(matches!(
        parse_metadata_query(&" ".repeat(QUERY_MAX_BYTES + 1)),
        Err(MetadataError::InvalidInput(_))
    ));
    let mut query =
        LocalQueryOperation::new((realm(), None), None, "CONSTRUCT WHERE { ?s ?p ?o }".into());
    assert!(matches!(query.first(), Err(MetadataError::InvalidInput(_))));
}

#[test]
fn filtered_query_caches() {
    let graph_iri = record(1).graph_iri;
    let (mut query, lookup) = filtered(vec![graph_iri.clone()], vec![record(1)]);
    let key = local_key(
        LocalScopeKind::Eager,
        &graphs_digest(std::slice::from_ref(&graph_iri)),
        ASK,
    )
    .bytes();
    let get = graph_call(MetadataEffect::QueryCacheGet { key });
    assert_eq!(lookup, Ok(Next::Call(get)));
    let read = graph_call(MetadataEffect::QueryScope {
        scope: GraphScope::Listed(vec![record(1)]),
        sparql: ASK.to_string(),
    });
    assert_eq!(query.next(entry(None)), Ok(Next::Call(read)));
    let results = MetadataQueryResults::Boolean(true);
    let store = graph_call(MetadataEffect::QueryCachePut {
        key,
        stamp: [4, 5],
        results: results.clone(),
        nodes_queried: 0,
    });
    let answered = answer(MetadataEvent::QueryResult {
        results: results.clone(),
    });
    assert!(runs_child(query.next(answered)), "the scope is checked");
    let stands = child(Ok::<_, MetadataError>(true));
    assert_eq!(query.next(stands), Ok(Next::Call(store)));
    let stored = answer(MetadataEvent::QueryCacheStored { accepted: true });
    assert_eq!(query.next(stored), Ok(Next::Done(results)));
}

// A query whose documents changed their readers meanwhile answers nothing it read. It starts
// again, and gives up once that happened every time.
#[test]
fn moved_scope_restarts() {
    let mut query = open_query();
    for tries in 0..=RECHECK_TRIES {
        looked_up(&mut query).unwrap();
        query.next(entry(None)).unwrap();
        let moved = query.next(answer(MetadataEvent::ScopeMoved));
        let stamp = graph_call(MetadataEffect::QueryCacheStamp);
        match tries {
            RECHECK_TRIES => assert_eq!(moved, Err(scope_moved())),
            _ => assert_eq!(moved, Ok(Next::Call(stamp))),
        }
    }
    let (mut query, _) = filtered(vec![record(1).graph_iri], vec![record(1)]);
    query.next(entry(None)).unwrap();
    let results = MetadataQueryResults::Boolean(true);
    let answered = answer(MetadataEvent::QueryResult { results });
    assert!(runs_child(query.next(answered)));
    let moved = query.next(child(Ok::<_, MetadataError>(false)));
    let stamp = graph_call(MetadataEffect::QueryCacheStamp);
    assert_eq!(moved, Ok(Next::Call(stamp)));
}

// Without a filter the query names no graph: the graph store asks for each it touches.
#[test]
fn open_query_checks() {
    let mut query = open_query().for_entities(EntityScope::Public);
    looked_up(&mut query).unwrap();
    let Ok(Next::Call(IoCall::Effect(effect))) = query.next(entry(None)) else {
        panic!("expected the query effect");
    };
    let Effect::Metadata(MetadataEffect::QueryScope { scope, .. }) = *effect else {
        panic!("expected a scoped query");
    };
    let GraphScope::Checked(check) = scope else {
        panic!("expected a checked scope");
    };
    let private = MetadataRegistryRecord {
        public: false,
        ..record(1)
    };
    let foreign = MetadataRegistryRecord {
        group_id: ulid::Ulid::from_parts(9, 9),
        ..record(1)
    };
    let profile = MetadataRegistryRecord {
        document_path: "profiles/one".to_string(),
        ..record(1)
    };
    assert!(check.passes(&record(1)));
    assert!(!check.passes(&private), "the caller holds no role");
    assert!(
        !check.passes(&foreign),
        "no policies of the group are known"
    );
    assert!(!check.passes(&profile), "the entity scope leaves it out");
    let results = MetadataQueryResults::Boolean(true);
    let stored = query.next(answer(MetadataEvent::QueryResult { results }));
    assert!(matches!(stored, Ok(Next::Call(IoCall::Effect(_)))));
}

// Callers with other rights, or a query over other shards, never share a cached result.
#[test]
fn rights_part_entries() {
    let key = |shards: Option<ShardSet>, groups: &[MetadataRegistryRecord]| {
        let mut query = open_query().within(shards);
        assert!(runs_child(query.next(entry(None))));
        let ids = groups.iter().map(|record| record.group_id).collect();
        assert!(runs_child(query.next(child(Ok::<Vec<_>, IoError>(ids)))));
        let access = access_for(groups, None);
        let lookup = query.next(child(Ok::<_, MetadataApiError>(access)));
        lookup.unwrap();
        query.key
    };
    let other = MetadataRegistryRecord {
        group_id: ulid::Ulid::from_parts(9, 9),
        ..record(1)
    };
    let one = key(None, &[record(1)]);
    assert_eq!(one, key(None, &[record(1)]));
    assert_ne!(one, key(None, &[record(1), other]));
    let shard = record(1).placement;
    let shards: ShardSet = [shard].into_iter().collect();
    assert_ne!(one, key(Some(shards), &[record(1)]));
}

#[test]
fn cached_query_answers() {
    let mut query = open_query();
    looked_up(&mut query).unwrap();
    let cached = Some((MetadataQueryResults::Boolean(false), 0));
    let done = query.next(entry(cached));
    assert_eq!(done, Ok(Next::Done(MetadataQueryResults::Boolean(false))));
}

#[test]
fn hidden_graph_fails() {
    let filter = vec![record(1).graph_iri, record(2).graph_iri];
    let (_, lookup) = filtered(filter, vec![record(1)]);
    assert_eq!(lookup, Err(MetadataError::GraphNotFound));
}

// Another reader may have stored what a listed document got after it closed. So a cached result
// counts only once the records stand, and starts again when one of them moved.
#[test]
fn listed_hit_rechecks() {
    let results = MetadataQueryResults::Boolean(true);
    for stands in [true, false] {
        let (mut query, _) = filtered(vec![record(1).graph_iri], vec![record(1)]);
        let hit = Some((results.clone(), 0));
        assert!(runs_child(query.next(entry(hit))));
        let checked = query.next(child(Ok::<_, MetadataError>(stands)));
        let stamp = Ok(Next::Call(graph_call(MetadataEffect::QueryCacheStamp)));
        assert_eq!(checked == stamp, !stands);
    }
}
