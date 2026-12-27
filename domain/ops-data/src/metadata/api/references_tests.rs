//! Drives the references read through its backlink page and document checks without I/O.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use std::collections::BTreeMap;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn request(iri: &str) -> ReferencePageRequest {
    ReferencePageRequest {
        iri: iri.to_string(),
        predicate: None,
        limit: REFERENCES_LIMIT,
        resolve: false,
        after: None,
    }
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

// A document whose rights could not be read fails the page; one that is refused only stays away.
#[test]
fn unread_rights_fail() {
    let id = Ulid::from_parts(3, 3);
    let iri = MetadataRegistryRecord::graph_iri_for(id);
    let record = MetadataRegistryRecord {
        realm_id: realm(),
        group_id: Ulid::from_parts(2, 2),
        document_id: id,
        document_path: "notes".to_string(),
        graph_iri: iri.clone(),
        public: false,
        permission_path: String::new(),
        placement: aruna_core::structs::placement::record::PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: id,
        last_event_id: id,
    };
    let answer = |error| {
        let mut entries = ReferenceEntriesOperation::graph((realm(), None), &iri);
        entries.stage = EntryStage::Readable(record.clone());
        entries.next(child(Err::<(), _>(error)))
    };
    let failed = answer(MetadataApiError::ServiceUnavailable);
    assert_eq!(failed, Err(MetadataApiError::ServiceUnavailable));
    let refused = answer(MetadataApiError::NotFound);
    assert_eq!(refused, Ok(Next::Done(Vec::new())));
}

#[test]
fn malformed_iri_refused() {
    let mut references = ReferencesOperation::new((realm(), None), request("not an iri"), None);
    assert_eq!(references.first(), Err(MetadataApiError::BadRequest));
}

#[test]
fn empty_page_summarizes() {
    let iri = MetadataRegistryRecord::graph_iri_for(Ulid::from_parts(3, 3));
    let mut references = ReferencesOperation::new((realm(), None), request(&iri), None);
    assert!(matches!(
        references.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let empty = child(Ok::<_, BacklinkError>((
        BacklinkPage::default(),
        REFERENCE_BUDGET,
    )));
    assert!(matches!(
        references.next(empty),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let none = child(Ok::<Vec<MetadataReferenceEntry>, MetadataApiError>(
        Vec::new(),
    ));
    let Ok(Next::Done(page)) = references.next(none) else {
        panic!("expected the page");
    };
    assert!(page.references.is_empty() && page.next_after.is_none());
}

#[test]
fn spent_budget_unavailable() {
    let iri = "https://example.test/object";
    let mut references = ReferencesOperation::new((realm(), None), request(iri), None);
    references.first().unwrap();
    let spent = child(Err::<(BacklinkPage, LinkBudget), _>(
        BacklinkError::BudgetExhausted,
    ));
    assert_eq!(
        references.next(spent),
        Err(MetadataApiError::ServiceUnavailable)
    );
}

#[test]
fn unknown_graph_omitted() {
    let graph = ReferenceEntriesOperation::graph((realm(), None), "https://example.test/x");
    let mut graph = graph;
    assert_eq!(graph.first(), Ok(Next::Done(Vec::new())));
}

fn reference(document: u64, predicate: Option<&str>) -> MetadataReferenceEntry {
    MetadataReferenceEntry {
        document_id: Ulid::from_parts(document, 3).to_string(),
        group_id: String::new(),
        document_path: String::new(),
        graph_iri: String::new(),
        predicate: predicate.map(str::to_string),
        subject_iris: Vec::new(),
        title: None,
    }
}

// A node that stopped at document 2 may hold later ones, so the page ends there; the summary of
// the graph itself only shows when nothing references it.
#[test]
fn node_pages_merge() {
    let page =
        |entries: Vec<MetadataReferenceEntry>, next: Option<u64>| MetadataReferencesExecution {
            references: entries,
            next_after: next.map(|document| Ulid::from_parts(document, 3)),
        };
    let part = Some("urn:part");
    let merged = ListReferencesOperation::merged(
        vec![
            page(vec![reference(2, part)], Some(2)),
            page(vec![reference(1, part), reference(4, part)], None),
            page(vec![reference(9, None)], None),
        ],
        REFERENCES_LIMIT,
    );
    assert_eq!(
        merged.references,
        vec![reference(1, part), reference(2, part)]
    );
    assert_eq!(merged.next_after, Some(Ulid::from_parts(2, 3)));
    let alone = ListReferencesOperation::merged(
        vec![page(vec![reference(9, None)], None), page(Vec::new(), None)],
        REFERENCES_LIMIT,
    );
    assert_eq!(alone.references, vec![reference(9, None)]);
}

/// The answers of the checks of documents: those of `visible` may be read, the others are hidden.
fn checked(documents: &[(u64, bool)]) -> IoResult {
    let results = documents.iter().map(|(number, visible)| {
        let entry = MetadataReferenceEntry {
            document_id: Ulid::from_parts(*number, 1).to_string(),
            group_id: String::new(),
            document_path: String::new(),
            graph_iri: String::new(),
            predicate: None,
            subject_iris: Vec::new(),
            title: None,
        };
        let entries = Vec::from_iter(visible.then_some(entry));
        let outcome = ChildOutcome::new(Ok::<_, MetadataApiError>(entries));
        GroupResult::Done(Box::new(Event::Child(outcome)))
    });
    let results = results.collect();
    IoResult::Group(GroupEvent::Finished { results })
}

fn backlinks(documents: &[(u64, bool)], more: bool) -> IoResult {
    let ids = (documents.iter()).map(|(number, _)| Ulid::from_parts(*number, 1));
    let documents = ids.map(|id| (id, Vec::new())).collect::<BTreeMap<_, _>>();
    let next = documents.keys().next_back().copied().filter(|_| more);
    child(Ok::<_, BacklinkError>((
        BacklinkPage { documents, next },
        REFERENCE_BUDGET,
    )))
}

// A cursor names no hidden document. The read goes on behind the hidden ones, and what the budget
// no longer covers is left for the next page.
#[test]
fn cursor_names_visible() {
    let mut read = request("https://example.test/object");
    read.limit = 1;
    let mut references = ReferencesOperation::new((realm(), None), read, None);
    references.first().unwrap();
    let hidden = [(1, false)];
    references.next(backlinks(&hidden, true)).unwrap();
    let goes_on = references.next(checked(&hidden));
    assert!(
        matches!(goes_on, Ok(Next::Call(IoCall::Child(_)))),
        "{goes_on:?}"
    );
    let mixed = [(2, false), (3, true), (4, false), (5, true)];
    references.next(backlinks(&mixed, true)).unwrap();
    let Ok(Next::Done(page)) = references.next(checked(&mixed)) else {
        panic!("the page is full");
    };
    assert_eq!(page.references.len(), 1);
    assert_eq!(page.next_after, Some(Ulid::from_parts(3, 1)));

    let mut read = request("https://example.test/object");
    read.limit = 2;
    let mut references = ReferencesOperation::new((realm(), None), read, None);
    references.first().unwrap();
    let mixed = [(1, true), (2, false)];
    references.next(backlinks(&mixed, true)).unwrap();
    references.next(checked(&mixed)).unwrap();
    let spent = Err::<(BacklinkPage, LinkBudget), _>(BacklinkError::BudgetExhausted);
    let Ok(Next::Done(page)) = references.next(child(spent)) else {
        panic!("the found references are answered");
    };
    assert_eq!(page.references.len(), 1);
    assert_eq!(page.next_after, Some(Ulid::from_parts(1, 1)));
}

// More hidden documents name the IRI than one page may look at. Who follows the cursors still
// reaches the readable one right behind them, also if all were made in the same millisecond.
#[tokio::test]
async fn cursor_passes_hidden() {
    use aruna_core::storage_entries::{iri_reference_entry, registry_write_entries};
    use aruna_runner::driver::drive;
    use aruna_runner::testing::{memory_context, seed_open_access, write_entries};

    let iri = "https://example.test/species";
    let context = memory_context();
    let group_id = Ulid::from_parts(7, 1);
    let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
    let scope = (crate::tests::metadata_api::TEST_REALM_ID, group_id, node);
    seed_open_access(&context, scope, "/denied", None, Vec::new()).await;
    let last = REFERENCE_BUDGET.rows as u64 + 100;
    let mut rows = Vec::new();
    for number in 0..=last {
        let id = Ulid::from_parts(1_000, u128::from(number) << 16);
        let mut record = crate::tests::metadata_api::public_record(group_id, id);
        record.public = number == 0 || number == last;
        rows.extend(registry_write_entries(&record).unwrap());
        let posting = IriIndexRecord {
            document_id: record.document_id,
            document_cursor: record.last_event_id,
            object_iri: iri.to_string(),
            predicate_iri: "https://schema.org/about".to_string(),
            subject_iris: Vec::new(),
        };
        rows.push(iri_reference_entry(&posting).unwrap());
    }
    write_entries(&context.storage_handle, rows).await;
    let (mut found, mut after) = (0, None);
    for round in 0.. {
        let mut read = request(iri);
        read.after = after;
        let page = drive(
            ReferencesOperation::new((scope.0, None), read, None),
            &context,
        )
        .await;
        let page = page.expect("a page that follows a cursor is answered");
        found += page.references.len();
        assert!(round < 5, "the walk goes on without an end");
        after = page.next_after;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(found, 2, "one before and one behind the hidden ones");
}

// Hidden or stale backlinks before the end must not drop the graph summary, and merged node pages
// must cap distinct documents at `limit` with `next_after` at the last kept document.
#[test]
fn references_limit_summary() {
    let iri = MetadataRegistryRecord::graph_iri_for(Ulid::from_parts(9, 3));
    let mut one = request(&iri);
    one.limit = 1;
    let mut local = ReferencesOperation::new((realm(), None), one, None);
    assert!(matches!(local.first(), Ok(Next::Call(IoCall::Child(_)))));

    let posting = |doc: u64| IriIndexRecord {
        document_id: Ulid::from_parts(doc, 3),
        document_cursor: Ulid::from_parts(doc, 5),
        predicate_iri: "urn:part".to_string(),
        object_iri: iri.clone(),
        subject_iris: Vec::new(),
    };
    let backlink_page = |doc: u64, next: Option<u64>| {
        let mut documents = std::collections::BTreeMap::new();
        documents.insert(Ulid::from_parts(doc, 3), vec![posting(doc)]);
        child(Ok::<_, BacklinkError>((
            BacklinkPage {
                documents,
                next: next.map(|id| Ulid::from_parts(id, 3)),
            },
            REFERENCE_BUDGET,
        )))
    };
    let empty_doc = || {
        let outcome = ChildOutcome::new(Ok::<Vec<MetadataReferenceEntry>, MetadataApiError>(
            Vec::new(),
        ));
        IoResult::Group(GroupEvent::Finished {
            results: vec![GroupResult::Done(Box::new(Event::Child(outcome)))],
        })
    };

    assert!(matches!(
        local.next(backlink_page(1, Some(1))),
        Ok(Next::Call(IoCall::Group(_)))
    ));
    // Skipping the first filtered backlink must scan the next page instead of returning early.
    assert!(matches!(
        local.next(empty_doc()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        local.next(backlink_page(2, None)),
        Ok(Next::Call(IoCall::Group(_)))
    ));
    // Exhausting all filtered backlinks falls back to the graph summary.
    assert!(matches!(
        local.next(empty_doc()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let summary = vec![reference(9, None)];
    let Ok(Next::Done(page)) = local.next(child(Ok::<_, MetadataApiError>(summary.clone()))) else {
        panic!("expected the graph summary");
    };
    assert_eq!((page.references, page.next_after), (summary, None));

    // Merged pages keep all predicates of the first `limit` distinct documents and resume there.
    let node = |seed: u8| iroh::SecretKey::from_bytes(&[seed; 32]).public();
    let req = MetadataReferencesRequest {
        auth: None,
        bearer_token: None,
        iri,
        predicate: None,
        limit: Some(2),
        resolve: false,
        after: None,
    };
    let mut list = ListReferencesOperation::new((realm(), Some(node(1))), req);
    assert!(matches!(list.first(), Ok(Next::Call(IoCall::Child(_)))));
    let node_page = |entries: Vec<MetadataReferenceEntry>| MetadataReferencesExecution {
        references: entries,
        next_after: None,
    };
    let parts = vec![
        (
            node(1),
            node_page(vec![
                reference(1, Some("urn:a")),
                reference(1, Some("urn:b")),
                reference(3, Some("urn:a")),
            ]),
        ),
        (
            node(2),
            node_page(vec![
                reference(2, Some("urn:a")),
                reference(4, Some("urn:a")),
            ]),
        ),
    ];
    let answer = Ok::<FanoutParts<MetadataReferencesExecution>, MetadataApiError>((
        parts,
        super::super::fanout_types::MetadataFanoutStats::default(),
    ));
    let Ok(Next::Done(merged)) = list.next(child(answer)) else {
        panic!("expected the merged page");
    };
    assert_eq!(
        merged.references,
        vec![
            reference(1, Some("urn:a")),
            reference(1, Some("urn:b")),
            reference(2, Some("urn:a")),
        ]
    );
    assert_eq!(merged.next_after, Some(Ulid::from_parts(2, 3)));
}
