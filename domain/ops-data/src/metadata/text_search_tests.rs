//! Drives the local search through its record, reference, access and graph answers without I/O.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::metadata::api::access::tests::{access_for, realm};
use crate::metadata::visible_scope::call_tests::{answer, record};
use crate::tests::calls::{child, runs_child};

fn search(filter: (Option<Vec<String>>, Option<GroupId>), query: &str) -> LocalSearchOperation {
    LocalSearchOperation::new((realm(), None), filter, (query.to_string(), 5), None)
}

fn hit(record: &MetadataRegistryRecord, score: f32) -> MetadataSearchHit {
    MetadataSearchHit {
        document_id: record.document_id.to_string(),
        group_id: record.group_id.to_string(),
        document_path: record.document_path.clone(),
        graph_iri: record.graph_iri.clone(),
        subject_iri: record.graph_iri.clone(),
        score,
        title: String::new(),
        snippet: None,
        subject_types: Vec::new(),
    }
}

/// Begins a search with the count of applied writes; answers its first read.
fn begun(operation: &mut LocalSearchOperation) -> Turn {
    let stamp = graph_call(MetadataEffect::QueryCacheStamp);
    assert_eq!(operation.first(), Ok(Next::Call(stamp)));
    operation.next(answer(MetadataEvent::QueryCacheEntry {
        stamp: [4, 5],
        entry: None,
    }))
}

/// Answers the hits of a search and that its scope stands.
fn found(operation: &mut LocalSearchOperation, hits: Vec<MetadataSearchHit>) -> Turn {
    let checked = operation.next(answer(MetadataEvent::SearchResult { hits }));
    assert!(runs_child(checked), "the scope is checked");
    operation.next(child(Ok::<_, MetadataError>(true)))
}

/// Answers the rights over the documents of the first group.
fn admitted(operation: &mut LocalSearchOperation) -> Turn {
    let access = access_for(&[record(1)], None);
    operation.next(child(Ok::<_, MetadataApiError>(access)))
}

// Walks a search without a graph filter to its graph call.
fn scoped(operation: &mut LocalSearchOperation) -> Turn {
    assert!(runs_child(begun(operation)), "the groups are read");
    let groups = Ok::<_, IoError>(vec![record(1).group_id]);
    assert!(runs_child(operation.next(child(groups))));
    admitted(operation)
}

fn checked(turn: Turn) -> RecordCheck {
    let Ok(Next::Call(IoCall::Effect(effect))) = turn else {
        panic!("expected the search effect, got {turn:?}");
    };
    let Effect::Metadata(MetadataEffect::SearchScope { scope, .. }) = *effect else {
        panic!("expected a scoped search");
    };
    match scope {
        GraphScope::Checked(check) => check,
        GraphScope::Listed(_) => panic!("expected a checked scope"),
    }
}

// A search of the realm names no graph, and its hits come back by score.
#[test]
fn realm_search_sorts() {
    let mut realm_wide = search((None, None), "data");
    let check = checked(scoped(&mut realm_wide));
    assert!(check.passes(&record(1)) && check.passes(&record(2)));
    let private = MetadataRegistryRecord {
        public: false,
        ..record(1)
    };
    assert!(!check.passes(&private));
    let hits = vec![hit(&record(1), 0.2), hit(&record(2), 0.9)];
    let done = realm_wide.next(answer(MetadataEvent::SearchResult { hits }));
    let ranked = vec![hit(&record(2), 0.9), hit(&record(1), 0.2)];
    assert_eq!(done, Ok(Next::Done(ranked)));
}

#[test]
fn group_search_checks() {
    let mut grouped = search((None, Some(record(1).group_id)), "data");
    assert!(runs_child(begun(&mut grouped)), "only its rights are read");
    let check = checked(admitted(&mut grouped));
    let foreign = MetadataRegistryRecord {
        group_id: Ulid::from_parts(3, 3),
        ..record(1)
    };
    assert!(check.passes(&record(1)) && !check.passes(&foreign));
}

// A graph filter lists its graphs, and the records it rested on are checked again.
#[test]
fn filtered_search_lists() {
    let mut filtered = search((Some(vec![record(1).graph_iri]), None), "data");
    let rows = begun(&mut filtered);
    assert!(matches!(rows, Ok(Next::Call(IoCall::Read(_)))));
    let row = postcard::to_allocvec(&record(1)).unwrap().into();
    assert!(runs_child(filtered.next(IoResult::Values(vec![Some(row)]))));
    let visible = VisibleRecords {
        records: vec![record(1)],
        readable_groups: 0,
    };
    let searched = graph_call(MetadataEffect::SearchScope {
        scope: GraphScope::Listed(vec![record(1)]),
        watermark: None,
        query: "data".to_string(),
        limit: 5,
    });
    let turn = filtered.next(child(Ok::<_, MetadataError>(visible)));
    assert_eq!(turn, Ok(Next::Call(searched)));
    let hits = vec![hit(&record(1), 0.2), hit(&record(1), 0.9)];
    assert_eq!(
        found(&mut filtered, hits.clone()),
        Ok(Next::Done(hits.clone()))
    );
}

// Lists one document whose two subjects both match the reference, `limit` deep after `mark`.
fn listed(limit: usize, mark: Option<SearchWatermark>) -> Turn {
    let reference = Some(("urn:p".to_string(), "urn:o".to_string()));
    let ask = (String::new(), limit);
    let mut listing =
        LocalSearchOperation::new((realm(), None), (None, None), ask, reference).after(mark);
    assert!(runs_child(begun(&mut listing)));
    let mut found = ReferenceMatches::default();
    found.0.push(record(1));
    found.1.insert(
        record(1).document_id,
        vec!["urn:s:a".to_string(), "urn:s:b".to_string()],
    );
    assert!(runs_child(
        listing.next(child(Ok::<_, MetadataIriError>(found)))
    ));
    listing.next(child(Ok::<_, MetadataError>(VisibleRecords {
        records: vec![record(1)],
        readable_groups: 0,
    })))
}

#[test]
fn listing_keeps_subjects() {
    let mut targets = vec![
        (record(1), "urn:s:a".to_string()),
        (record(1), "urn:s:b".to_string()),
    ];
    targets.sort_by(|(left, left_subject), (right, right_subject)| {
        tie_order(
            (&left.graph_iri, left_subject),
            (&right.graph_iri, right_subject),
        )
    });
    let page = |targets: &[(MetadataRegistryRecord, String)], skipped| {
        let targets = targets.to_vec();
        Ok(Next::Call(graph_call(MetadataEffect::DescribeHits {
            targets,
            skipped,
        })))
    };
    assert_eq!(listed(5, None), page(&targets, 0));
    assert_eq!(listed(1, None), page(&targets[..1], 0));
    let mark = SearchWatermark {
        score: 1.0,
        graph_iri: record(1).graph_iri,
        subject_iri: targets[0].1.clone(),
    };
    assert_eq!(listed(2, Some(mark)), page(&targets, 1));
}

#[test]
fn reference_listing_describes() {
    let reference = Some(("urn:p".to_string(), "urn:o".to_string()));
    let mut listing = LocalSearchOperation::new(
        (realm(), None),
        (None, None),
        (" ".to_string(), 1),
        reference,
    );
    assert!(runs_child(begun(&mut listing)));
    let (first, second) = (record(1), record(2));
    let matches = Matches::from([
        (first.document_id, vec!["urn:s:b".to_string()]),
        (second.document_id, vec!["urn:s:a".to_string()]),
    ]);
    let found: ReferenceMatches = (vec![first.clone(), second.clone()], matches, None);
    assert!(runs_child(
        listing.next(child(Ok::<_, MetadataIriError>(found)))
    ));
    let visible = child(Ok::<_, MetadataError>(VisibleRecords {
        records: vec![first.clone(), second.clone()],
        readable_groups: 0,
    }));
    let mut targets = vec![
        (first, "urn:s:b".to_string()),
        (second, "urn:s:a".to_string()),
    ];
    targets.sort_by(|(left, left_subject), (right, right_subject)| {
        tie_order(
            (&left.graph_iri, left_subject),
            (&right.graph_iri, right_subject),
        )
    });
    targets.truncate(1);
    let described = graph_call(MetadataEffect::DescribeHits {
        targets,
        skipped: 0,
    });
    assert_eq!(listing.next(visible), Ok(Next::Call(described)));
}

#[test]
fn reference_batches_continue() {
    // A lookup batch of another group's documents does not end the search before a later
    // document of the asked group, with a text query and with a listing.
    let mut other = record(1);
    other.group_id = Ulid::from_parts(3, 3);
    let wanted = record(2);
    let subjects = |record: &MetadataRegistryRecord| {
        Matches::from([(record.document_id, vec!["urn:s".to_string()])])
    };
    for query in ["data", ""] {
        let reference = Some(("urn:p".to_string(), "urn:o".to_string()));
        let filter = (None, Some(wanted.group_id));
        let ask = (query.to_string(), 5);
        let mut search = LocalSearchOperation::new((realm(), None), filter, ask, reference);
        assert!(runs_child(begun(&mut search)));
        let first = (
            vec![other.clone()],
            subjects(&other),
            Some(other.document_id),
        );
        assert!(runs_child(
            search.next(child(Ok::<_, MetadataIriError>(first)))
        ));
        let hidden = VisibleRecords {
            records: Vec::new(),
            readable_groups: 0,
        };
        let more = search.next(child(Ok::<_, MetadataError>(hidden)));
        assert!(runs_child(more), "the lookup resumes after the first batch");
        let second: ReferenceMatches = (vec![wanted.clone()], subjects(&wanted), None);
        assert!(runs_child(
            search.next(child(Ok::<_, MetadataIriError>(second)))
        ));
        let visible = VisibleRecords {
            records: vec![wanted.clone()],
            readable_groups: 0,
        };
        let expected = match query {
            "" => MetadataEffect::DescribeHits {
                targets: vec![(wanted.clone(), "urn:s".to_string())],
                skipped: 0,
            },
            _ => MetadataEffect::SearchScope {
                scope: GraphScope::Listed(vec![wanted.clone()]),
                watermark: None,
                query: query.to_string(),
                limit: 5,
            },
        };
        let done = search.next(child(Ok::<_, MetadataError>(visible)));
        assert_eq!(done, Ok(Next::Call(graph_call(expected))));
    }
}

// A search whose documents changed their readers meanwhile answers no hit and starts again.
#[test]
fn moved_scope_restarts() {
    let mut moved = search((None, None), "data");
    for _ in 0..RECHECK_TRIES {
        scoped(&mut moved).unwrap();
        let again = moved.next(answer(MetadataEvent::ScopeMoved));
        let stamp = graph_call(MetadataEffect::QueryCacheStamp);
        assert_eq!(again, Ok(Next::Call(stamp)));
    }
    scoped(&mut moved).unwrap();
    let ended = moved.next(answer(MetadataEvent::ScopeMoved));
    assert_eq!(ended, Err(scope_moved()));
}

#[test]
fn oversized_filter_fails() {
    let graphs = vec![String::new(); GRAPH_FILTER_LIMIT + 1];
    let mut oversized = search((Some(graphs), None), "data");
    assert!(matches!(oversized.first(), Err(MetadataError::Backend(_))));
}
