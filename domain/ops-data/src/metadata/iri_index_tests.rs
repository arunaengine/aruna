//! Tests the IRI index: postings, prefix reads, paging, budgets and rebuild freshness.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::data_links::tests::apply_rows;
use super::*;
use crate::metadata::prune_queue::DeletedIndexOperation;
use crate::tests::calls::{child, runs_child};
use aruna_core::effects::StorageEffect;
use aruna_core::entity_patch::DCTERMS_CONFORMS_IRI;
use aruna_core::events::StorageEvent;
use aruna_core::storage_entries::{iri_reference_key, materialization_status_entry};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::Value;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{scan_prefix, test_context};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;

const OBJECT: &str = "https://example.test/object";

/// One backlink page read from `storage`, spending `budget` as the lookup does.
async fn read_backlinks(
    storage: &StorageHandle,
    object_iri: &str,
    predicate_iri: Option<&str>,
    after: Option<Ulid>,
    limit: usize,
    budget: &mut LinkBudget,
) -> Result<BacklinkPage, BacklinkError> {
    let read = BacklinksOperation::new((object_iri, predicate_iri), (after, limit), *budget);
    let context = DriverContext::storage_only(storage.clone());
    let (page, left) = drive(read, &context).await?;
    *budget = left;
    Ok(page)
}

fn record(document_id: Ulid, cursor: Ulid, predicate: &str, object: &str) -> IriIndexRecord {
    IriIndexRecord {
        document_id,
        document_cursor: cursor,
        predicate_iri: predicate.to_string(),
        object_iri: object.to_string(),
        subject_iris: vec!["https://example.test/root".to_string()],
    }
}

async fn plan_iri_rows(
    storage: &StorageHandle,
    document_id: Ulid,
    records: &[IriIndexRecord],
) -> Result<LinkRows, MetadataIriError> {
    let rows = IriRowsOperation::new(document_id, records.to_vec());
    drive(rows, &DriverContext::storage_only(storage.clone())).await
}

async fn replace_rows(
    storage: &StorageHandle,
    record: &MetadataRegistryRecord,
    rows: LinkRows,
) -> Result<bool, MetadataIriError> {
    let replace = ReplaceRowsOperation::new(record.clone(), rows);
    drive(replace, &DriverContext::storage_only(storage.clone())).await
}

async fn lookup_iri_references(
    context: &DriverContext,
    predicate_iri: &str,
    object_iri: &str,
    limit: usize,
) -> Result<ReferenceMatches, MetadataIriError> {
    drive(
        ReferenceLookupOperation::new((predicate_iri, object_iri), (None, limit)),
        context,
    )
    .await
}

async fn write_document(storage: &StorageHandle, document_id: Ulid, records: &[IriIndexRecord]) {
    let rows = plan_iri_rows(storage, document_id, records).await.unwrap();
    apply_rows(storage, rows).await.unwrap();
}

async fn row_exists(storage: &StorageHandle, key_space: &'static str, key: Vec<u8>) -> bool {
    match storage
        .send_storage_effect(StorageEffect::Read {
            key_space,
            key: ByteView::from(key),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value.is_some(),
        other => panic!("unexpected read event: {other:?}"),
    }
}

fn open_budget() -> LinkBudget {
    LinkBudget {
        seeks: 64,
        rows: 1024,
    }
}

fn registry_record(document_id: Ulid, cursor: Ulid) -> MetadataRegistryRecord {
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let group_id = Ulid::from_parts(1, 1);
    MetadataRegistryRecord {
        realm_id,
        group_id,
        document_id,
        document_path: "datasets/indexed".to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm_id,
            group_id,
            "datasets/indexed",
            document_id,
        ),
        placement: PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: cursor,
        last_event_id: cursor,
    }
}

#[test]
fn groups_sorts_subjects() {
    let document_id = Ulid::from_parts(1, 1);
    let cursor = Ulid::from_parts(2, 1);
    let records = project_iri_references(
        document_id,
        cursor,
        vec![
            (
                "https://example.test/subject-b".to_string(),
                DCTERMS_CONFORMS_IRI.to_string(),
                "https://example.test/profile".to_string(),
            ),
            (
                "https://example.test/subject-a".to_string(),
                DCTERMS_CONFORMS_IRI.to_string(),
                "https://example.test/profile".to_string(),
            ),
            (
                "https://example.test/subject-a".to_string(),
                DCTERMS_CONFORMS_IRI.to_string(),
                "https://example.test/profile".to_string(),
            ),
        ],
    );

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].document_id, document_id);
    assert_eq!(records[0].document_cursor, cursor);
    assert_eq!(
        records[0].subject_iris,
        vec![
            "https://example.test/subject-a".to_string(),
            "https://example.test/subject-b".to_string(),
        ]
    );
}

#[test]
fn lookup_fences_exact() {
    let current_document_id = Ulid::from_parts(1, 1);
    let stale_document_id = Ulid::from_parts(1, 2);
    let cursor = Ulid::from_parts(2, 1);
    let profile = "https://example.test/profile";
    let records = vec![
        IriIndexRecord {
            document_id: current_document_id,
            document_cursor: cursor,
            predicate_iri: DCTERMS_CONFORMS_IRI.to_string(),
            object_iri: profile.to_string(),
            subject_iris: vec!["https://example.test/current".to_string()],
        },
        IriIndexRecord {
            document_id: stale_document_id,
            document_cursor: Ulid::from_parts(2, 0),
            predicate_iri: DCTERMS_CONFORMS_IRI.to_string(),
            object_iri: profile.to_string(),
            subject_iris: vec!["https://example.test/stale".to_string()],
        },
        IriIndexRecord {
            document_id: current_document_id,
            document_cursor: cursor,
            predicate_iri: "https://example.test/hash-collision".to_string(),
            object_iri: profile.to_string(),
            subject_iris: vec!["https://example.test/collision".to_string()],
        },
    ];
    let registry_records = vec![
        registry_record(current_document_id, cursor),
        registry_record(stale_document_id, cursor),
    ];

    let matches = collect_iri_matches(records, &registry_records, DCTERMS_CONFORMS_IRI, profile);

    assert_eq!(matches.len(), 1);
    assert_eq!(
        matches.get(&current_document_id),
        Some(&vec!["https://example.test/current".to_string()])
    );
}

#[tokio::test]
async fn lookup_reads_points() {
    // Candidates come from backlink rows and point reads, capped, without the registry list.
    let storage = MemoryStorage::open();
    let cursor = Ulid::from_parts(2, 1);
    let (first, stale, last) = (
        Ulid::from_parts(5, 1),
        Ulid::from_parts(5, 2),
        Ulid::from_parts(5, 3),
    );
    for (doc, posted) in [
        (first, cursor),
        (stale, Ulid::from_parts(1, 1)),
        (last, cursor),
    ] {
        write_document(&storage, doc, &[record(doc, posted, "p", OBJECT)]).await;
        let registry = registry_record(doc, cursor);
        let write = StorageEffect::Write {
            key_space: aruna_core::keyspaces::DOCUMENT_INDEX_KEYSPACE,
            key: aruna_core::storage_entries::metadata_document_key(doc),
            value: postcard::to_allocvec(&registry).unwrap().into(),
            txn_id: None,
        };
        storage.send_storage_effect(write).await;
    }
    let context = DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let (found, matches, more) = lookup_iri_references(&context, "p", OBJECT, 8)
        .await
        .unwrap();
    let ids: Vec<Ulid> = found.iter().map(|record| record.document_id).collect();
    assert_eq!(ids, [first, last], "a stale posting names no document");
    assert_eq!((matches.len(), more), (2, None));
    // A lookup keeps whole pages, so a document past the limit is not dropped from its page.
    let (capped, _, more) = lookup_iri_references(&context, "p", OBJECT, 1)
        .await
        .unwrap();
    assert_eq!((capped.len(), more), (2, None));
}

#[tokio::test]
async fn replaces_old_postings() {
    // A new revision deletes the rows it does not write again, with their document rows.
    let storage = MemoryStorage::open();
    let doc = Ulid::from_parts(5, 1);
    let first = Ulid::from_parts(1, 1);
    let second = Ulid::from_parts(2, 1);
    write_document(
        &storage,
        doc,
        &[record(doc, first, "p", "o1"), record(doc, first, "p", "o2")],
    )
    .await;
    write_document(&storage, doc, &[record(doc, second, "p", "o2")]).await;

    let dropped = iri_reference_key("p", "o1", doc).to_vec();
    let kept = iri_reference_key("p", "o2", doc).to_vec();
    assert!(!row_exists(&storage, IRI_INDEX_KEYSPACE, dropped.clone()).await);
    let lists = scan_prefix(&storage, DOCUMENT_IRI_KEYSPACE, &doc.to_bytes()).await;
    let [(_, list)] = lists.as_slice() else {
        panic!("the document lists its postings in one row, got {lists:?}");
    };
    assert_eq!(listed_postings(doc, list).collect::<Vec<_>>(), [kept]);
    let page = read_backlinks(&storage, "o2", None, None, 10, &mut open_budget())
        .await
        .unwrap();
    assert_eq!(page.documents[&doc][0].document_cursor, second);
}

#[tokio::test]
async fn reads_object_prefix() {
    // More than a registry's worth of rows under other objects: a predicate-less lookup
    // still costs a few seeks and only the object's own rows.
    let storage = MemoryStorage::open();
    let cursor = Ulid::from_parts(1, 1);
    let noise: Vec<_> = (0..1100u64)
        .map(|index| {
            let doc = Ulid::from_parts(100, index.into());
            record(
                doc,
                cursor,
                "p",
                &format!("https://example.test/other/{index}"),
            )
        })
        .collect();
    let rows = LinkRows {
        writes: noise
            .iter()
            .map(|record| iri_reference_entry(record).unwrap())
            .collect(),
        deletes: Vec::new(),
    };
    apply_rows(&storage, rows).await.unwrap();
    let doc = Ulid::from_parts(7, 1);
    write_document(
        &storage,
        doc,
        &[
            record(doc, cursor, "p1", OBJECT),
            record(doc, cursor, "p2", OBJECT),
        ],
    )
    .await;

    let mut budget = LinkBudget { seeks: 5, rows: 4 };
    let page = read_backlinks(&storage, OBJECT, None, None, 10, &mut budget)
        .await
        .unwrap();

    assert_eq!(page.documents.len(), 1);
    assert_eq!(page.documents[&doc].len(), 2);
    assert_eq!(page.next, None);
    assert_eq!(budget.rows, 2);
}

#[tokio::test]
async fn pages_after_document() {
    // Documents come in id order across predicates; `next` continues after the last one.
    let storage = MemoryStorage::open();
    let cursor = Ulid::from_parts(1, 1);
    let docs: Vec<_> = (1..=5u128)
        .map(|index| Ulid::from_parts(9, index))
        .collect();
    for (index, doc) in docs.iter().enumerate() {
        let predicate = if index % 2 == 0 { "p1" } else { "p2" };
        let mut records = vec![record(*doc, cursor, predicate, OBJECT)];
        if index == 2 {
            records.push(record(*doc, cursor, "p2", OBJECT));
        }
        write_document(&storage, *doc, &records).await;
    }

    let mut budget = open_budget();
    let mut seen = Vec::new();
    let mut after = None;
    loop {
        let page = read_backlinks(&storage, OBJECT, None, after, 2, &mut budget)
            .await
            .unwrap();
        assert!(page.documents.len() <= 2);
        seen.extend(page.documents.keys().copied());
        if let Some(both) = page.documents.get(&docs[2]) {
            assert_eq!(both.len(), 2);
        }
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(seen, docs);

    let filtered = read_backlinks(&storage, OBJECT, Some("p2"), None, 10, &mut budget)
        .await
        .unwrap();
    let ids: Vec<_> = filtered.documents.keys().copied().collect();
    assert_eq!(ids, vec![docs[1], docs[2], docs[3]]);
}

#[tokio::test]
async fn budget_ends_lookup() {
    // An exhausted budget fails the lookup instead of returning a partial page.
    let storage = MemoryStorage::open();
    let doc = Ulid::from_parts(3, 1);
    let cursor = Ulid::from_parts(1, 1);
    write_document(&storage, doc, &[record(doc, cursor, "p", OBJECT)]).await;

    let mut budget = LinkBudget { seeks: 1, rows: 8 };
    let error = read_backlinks(&storage, OBJECT, None, None, 10, &mut budget)
        .await
        .expect_err("two seeks are needed");
    assert!(matches!(error, BacklinkError::BudgetExhausted));
}

#[tokio::test]
async fn decode_error_classified() {
    // A corrupt row must stay a conversion failure: callers charge those to
    // the document, while storage failures must never spend that budget.
    let storage = MemoryStorage::open();
    let key = iri_reference_key("p", OBJECT, Ulid::from_parts(1, 1));
    let rows = LinkRows {
        writes: vec![(IRI_INDEX_KEYSPACE, key, ByteView::from(vec![1u8]))],
        deletes: Vec::new(),
    };
    apply_rows(&storage, rows).await.unwrap();

    let error = read_backlinks(&storage, OBJECT, None, None, 10, &mut open_budget())
        .await
        .expect_err("malformed row fails to decode");
    assert!(matches!(error, BacklinkError::Malformed(_)));
}

#[test]
fn freshness_of_documents() {
    // Only the documents passed in count; a pending one elsewhere does not.
    let cursor = Ulid::from_parts(1, 1);
    let current = registry_record(Ulid::from_parts(4, 1), cursor);
    let pending = registry_record(Ulid::from_parts(4, 2), cursor);
    let status = |record: &MetadataRegistryRecord, state| MaterializationStatusRecord {
        document_id: record.document_id,
        event_id: cursor,
        graph_iri: record.graph_iri.clone(),
        context_digest: None,
        dataset_digest: None,
        state,
        attempts: 0,
        failures: 0,
        last_error: None,
        updated_at_ms: 5,
    };
    let value = |record, state| {
        let bytes = postcard::to_allocvec(&status(record, state)).unwrap();
        Some(ByteView::from(bytes))
    };
    let materialized = value(&current, MaterializationState::Materialized);
    let returned =
        iri_freshness(std::slice::from_ref(&current), vec![materialized.clone()]).unwrap();
    assert_eq!(returned.state, IriFreshnessState::Current);
    assert_eq!(returned.oldest_status_updated, Some(5));
    let values = vec![materialized, value(&pending, MaterializationState::Pending)];
    let both = iri_freshness(&[current.clone(), pending.clone()], values).unwrap();
    assert_eq!(status_rows(&[current, pending]).len(), 2);
    assert_eq!(both.state, IriFreshnessState::Mixed);
}

#[tokio::test]
async fn rebuild_skips_newer() {
    // A rebuild commits a document's rows only while its status still names the event.
    let storage = MemoryStorage::open();
    let cursor = Ulid::from_parts(1, 1);
    let record_at = registry_record(Ulid::from_parts(6, 1), cursor);
    let doc = record_at.document_id;
    let rows = plan_iri_rows(&storage, doc, &[record(doc, cursor, "p", OBJECT)])
        .await
        .unwrap();

    assert!(!replace_rows(&storage, &record_at, rows).await.unwrap());
    let key = iri_reference_key("p", OBJECT, doc).to_vec();
    assert!(!row_exists(&storage, IRI_INDEX_KEYSPACE, key.clone()).await);

    let status = MaterializationStatusRecord {
        document_id: doc,
        event_id: cursor,
        graph_iri: record_at.graph_iri.clone(),
        context_digest: None,
        dataset_digest: None,
        state: MaterializationState::Materialized,
        attempts: 0,
        failures: 0,
        last_error: None,
        updated_at_ms: 1,
    };
    let status_rows = LinkRows {
        writes: vec![materialization_status_entry(&status).unwrap()],
        deletes: Vec::new(),
    };
    apply_rows(&storage, status_rows).await.unwrap();
    let rows = plan_iri_rows(&storage, doc, &[record(doc, cursor, "p", OBJECT)])
        .await
        .unwrap();
    assert!(replace_rows(&storage, &record_at, rows).await.unwrap());
    assert!(row_exists(&storage, IRI_INDEX_KEYSPACE, key).await);
}

fn rows(records: &[IriIndexRecord]) -> IoResult {
    let values = (records.iter())
        .map(|record| {
            let (_, key, value) = iri_reference_entry(record).unwrap();
            (key, value)
        })
        .collect();
    IoResult::Event(Box::new(Event::Storage(StorageEvent::IterResult {
        values,
        next_start_after: None,
    })))
}

#[test]
fn predicate_reads_once() {
    let budget = LinkBudget { seeks: 2, rows: 8 };
    let mut read = BacklinksOperation::new((OBJECT, Some("p")), (None, 10), budget);
    assert!(matches!(read.first(), Ok(Next::Call(IoCall::Effect(_)))));
    let document = Ulid::from_parts(1, 1);
    let found = record(document, Ulid::from_parts(2, 2), "p", OBJECT);
    let other = record(
        Ulid::from_parts(3, 3),
        Ulid::from_parts(2, 2),
        "p",
        "elsewhere",
    );
    let Ok(Next::Done((page, left))) = read.next(rows(&[found.clone(), other])) else {
        panic!("expected the page");
    };
    // A hash collision on another object is dropped.
    assert_eq!(page.documents, BTreeMap::from([(document, vec![found])]));
    assert_eq!(page.next, None);
    assert_eq!(left, LinkBudget { seeks: 1, rows: 6 });
}

#[test]
fn spent_budget_refuses() {
    let budget = LinkBudget { seeks: 0, rows: 8 };
    let mut read = BacklinksOperation::new((OBJECT, None), (None, 10), budget);
    assert_eq!(read.first(), Err(BacklinkError::BudgetExhausted));
}

#[test]
fn empty_object_ends() {
    let budget = LinkBudget { seeks: 4, rows: 8 };
    let mut read = BacklinksOperation::new((OBJECT, None), (None, 10), budget);
    read.first().unwrap();
    let Ok(Next::Done((page, _))) = read.next(rows(&[])) else {
        panic!("expected an empty page");
    };
    assert_eq!(page, BacklinkPage::default());
}

fn materialized(record: &MetadataRegistryRecord) -> ByteView {
    let status = MaterializationStatusRecord {
        document_id: record.document_id,
        event_id: record.last_event_id,
        graph_iri: record.graph_iri.clone(),
        context_digest: None,
        dataset_digest: None,
        state: MaterializationState::Materialized,
        attempts: 1,
        failures: 0,
        last_error: None,
        updated_at_ms: 1,
    };
    ByteView::from(postcard::to_allocvec(&status).unwrap())
}

#[test]
fn iri_rows_replace() {
    let document_id = Ulid::from_parts(1, 1);
    let fresh = record(document_id, Ulid::from_parts(2, 1), "p", OBJECT);
    let mut rows = IriRowsOperation::new(document_id, vec![fresh.clone()]);
    let page = |after: Option<Key>| {
        Ok(Next::Call(IoCall::Page {
            space: DOCUMENT_IRI_KEYSPACE,
            prefix: document_id.to_bytes().to_vec().into(),
            after,
            limit: LIST_PAGE,
        }))
    };
    let list = |number: u32| Key::from(document_key(document_id, &number.to_be_bytes()));
    assert_eq!(rows.first(), page(None));
    // The document listed more before, in two rows on two pages; it needs one now.
    let stale = |seed: u8| iri_reference_key("p", &format!("stale-{seed}"), document_id);
    let listed = |seed: u8| Value::from(stale(seed)[..POSTING_BYTES].to_vec());
    let first = IoResult::Page {
        rows: vec![(list(0), listed(0))],
        next: Some(list(0)),
    };
    assert_eq!(rows.next(first), page(Some(list(0))));
    let second = IoResult::Page {
        rows: vec![(list(1), listed(1))],
        next: None,
    };
    let Ok(Next::Done(planned)) = rows.next(second) else {
        panic!("expected the planned rows");
    };
    let entry = iri_reference_entry(&fresh).unwrap();
    let kept = ByteView::from(entry.1[..POSTING_BYTES].to_vec());
    let written = vec![entry, (DOCUMENT_IRI_KEYSPACE, list(0), kept)];
    assert_eq!(planned.writes, written);
    let dropped = vec![
        (IRI_INDEX_KEYSPACE, stale(0)),
        (IRI_INDEX_KEYSPACE, stale(1)),
        (DOCUMENT_IRI_KEYSPACE, list(1)),
    ];
    assert_eq!(planned.deletes, dropped);
}

// A document with more postings than one row holds lists them in several, and replaces and
// drops them all.
#[tokio::test]
async fn long_lists_split() {
    let storage = MemoryStorage::open();
    let doc = Ulid::from_parts(1, 7);
    let cursor = Ulid::from_parts(1, 1);
    let records = |count: usize| -> Vec<_> {
        let object = |index: usize| record(doc, cursor, "p", &format!("o{index}"));
        (0..count).map(object).collect()
    };
    let sizes = async || {
        let prefix = doc.to_bytes();
        let lists = scan_prefix(&storage, DOCUMENT_IRI_KEYSPACE, &prefix).await;
        let index = scan_prefix(&storage, IRI_INDEX_KEYSPACE, &[]).await;
        (lists.len(), index.len())
    };
    let many = LIST_POSTINGS * 2 + 1;
    write_document(&storage, doc, &records(many)).await;
    assert_eq!(sizes().await, (3, many));
    write_document(&storage, doc, &records(LIST_POSTINGS)).await;
    assert_eq!(sizes().await, (1, LIST_POSTINGS));
    write_document(&storage, doc, &[]).await;
    assert_eq!(sizes().await, (0, 0));
}

// A node that stops between two delete batches of a prune loses no posting: the lists go after
// what they name, so the next prune finds the rest.
#[tokio::test]
async fn stopped_prune_resumes() {
    let doc = Ulid::from_parts(1, 7);
    let object = |index: usize| record(doc, Ulid::from_parts(1, 1), "p", &format!("o{index}"));
    let records: Vec<_> = (0..=LIST_POSTINGS).map(object).collect();
    for at in 0.. {
        let storage = MemoryStorage::open();
        write_document(&storage, doc, &records).await;
        let context = test_context(storage.clone());
        let prune = || drive(DeletedIndexOperation::new([doc]), &context);
        let stop = MemoryStorage::pause(&storage, at);
        let ended = tokio::select! {
            biased;
            pruned = prune() => pruned.map(|()| true).unwrap(),
            () = stop.reached() => false,
        };
        stop.resume();
        prune().await.unwrap();
        assert!(
            MemoryStorage::rows(&storage).is_empty(),
            "stopped at call {at}"
        );
        if ended {
            assert!(at > 8, "the prune deletes in batches");
            break;
        }
    }
}

#[test]
fn projection_reads_references() {
    let document_id = Ulid::from_parts(1, 1);
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    let document = (document_id, Ulid::from_parts(2, 1), graph_iri.clone());
    let mut project = ProjectRowsOperation::new(document);
    let effect = MetadataEffect::IriReferences { graph_iri };
    assert_eq!(project.first(), Ok(Next::Call(metadata_call(effect))));
    let references = MetadataEvent::IriReferences {
        references: Vec::new(),
    };
    let answered = IoResult::Event(Box::new(Event::Metadata(references)));
    assert!(runs_child(project.next(answered)));
    let links = child(Ok::<_, DataLinkError>(
        BTreeMap::<DataLink, LinkPosting>::new(),
    ));
    assert!(runs_child(project.next(links)));
    assert!(runs_child(
        project.next(child(Ok::<_, DataLinkError>(LinkRows::default())))
    ));
    let iris = child(Ok::<_, MetadataIriError>(LinkRows::default()));
    assert_eq!(project.next(iris), Ok(Next::Done((LinkRows::default(), 0))));
}

#[test]
fn projection_error_unexpected() {
    let document_id = Ulid::from_parts(1, 1);
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    let mut project = ProjectRowsOperation::new((document_id, document_id, graph_iri));
    project.first().unwrap();
    let failed = MetadataEvent::Error {
        graph_iri: None,
        error: MetadataError::GraphNotFound,
    };
    let answered = IoResult::Event(Box::new(Event::Metadata(failed)));
    assert!(matches!(
        project.next(answered),
        Err(MetadataIriError::UnexpectedEvent(_))
    ));
}

#[test]
fn replace_needs_current() {
    let record = registry_record(Ulid::from_parts(1, 1), Ulid::from_parts(2, 1));
    let mut replace = ReplaceRowsOperation::new(record.clone(), LinkRows::default());
    assert_eq!(replace.transaction(), TransactionMode::Write);
    let read = IoCall::Read(status_rows(std::slice::from_ref(&record)));
    assert_eq!(replace.first(), Ok(Next::Call(read)));
    assert_eq!(
        replace.next(IoResult::Values(vec![None])),
        Ok(Next::Done(false))
    );
}

#[test]
fn replace_writes_first() {
    let record = registry_record(Ulid::from_parts(1, 1), Ulid::from_parts(2, 1));
    let write = (
        IRI_INDEX_KEYSPACE,
        ByteView::from(vec![1]),
        ByteView::from(vec![2]),
    );
    let delete = (IRI_INDEX_KEYSPACE, ByteView::from(vec![3]));
    let rows = LinkRows {
        writes: vec![write.clone()],
        deletes: vec![delete.clone()],
    };
    let mut replace = ReplaceRowsOperation::new(record.clone(), rows);
    replace.first().unwrap();
    let current = IoResult::Values(vec![Some(materialized(&record))]);
    assert_eq!(
        replace.next(current),
        Ok(Next::Call(IoCall::Write(vec![write])))
    );
    assert_eq!(
        replace.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(vec![delete])))
    );
    assert_eq!(replace.next(IoResult::Done), Ok(Next::Done(true)));
}

#[test]
fn rebuild_empty_registry() {
    let mut rebuild = RebuildIrisOperation::new();
    let page = IoCall::Page {
        space: METADATA_INDEX_KEYSPACE,
        prefix: Key::from(Vec::new()),
        after: None,
        limit: INDEX_PAGE_SIZE,
    };
    assert_eq!(rebuild.first(), Ok(Next::Call(page)));
    let empty = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    assert!(runs_child(rebuild.next(empty)));
    let live = child(Ok::<_, LiveRecordsError>(
        Vec::<MetadataRegistryRecord>::new(),
    ));
    assert_eq!(rebuild.next(live), Ok(Next::Call(IoCall::Read(Vec::new()))));
    assert_eq!(
        rebuild.next(IoResult::Values(Vec::new())),
        Ok(Next::Done(0))
    );
}

#[test]
fn rebuild_counts_postings() {
    let record = registry_record(Ulid::from_parts(1, 1), Ulid::from_parts(2, 1));
    let mut rebuild = RebuildIrisOperation::new();
    rebuild.first().unwrap();
    let row = (
        Key::from(vec![1]),
        ByteView::from(postcard::to_allocvec(&record).unwrap()),
    );
    let page = IoResult::Page {
        rows: vec![row],
        next: None,
    };
    rebuild.next(page).unwrap();
    let live = child(Ok::<_, LiveRecordsError>(vec![record.clone()]));
    rebuild.next(live).unwrap();
    let statuses = IoResult::Values(vec![Some(materialized(&record))]);
    assert!(runs_child(rebuild.next(statuses)));
    let projected = child(Ok::<_, MetadataIriError>((LinkRows::default(), 3usize)));
    assert!(runs_child(rebuild.next(projected)));
    let replaced = child(Ok::<_, MetadataIriError>(true));
    assert_eq!(rebuild.next(replaced), Ok(Next::Done(3)));
}

#[test]
fn lookup_empty_page() {
    let mut lookup = ReferenceLookupOperation::new(("p", OBJECT), (None, 10));
    assert!(runs_child(lookup.first()));
    let page = (BacklinkPage::default(), open_budget());
    let answered = child(Ok::<_, BacklinkError>(page));
    assert_eq!(
        lookup.next(answered),
        Ok(Next::Done((Vec::new(), BTreeMap::new(), None)))
    );
}

#[test]
fn lookup_budget_ends() {
    // A spent budget ends the lookup with a cursor past its last whole page, never as complete.
    let spent = || {
        child(Err::<(BacklinkPage, LinkBudget), _>(
            BacklinkError::BudgetExhausted,
        ))
    };
    let mut stuck = ReferenceLookupOperation::new(("p", OBJECT), (None, 10));
    stuck.first().unwrap();
    assert!(stuck.next(spent()).is_err(), "no page was read");

    let paged = Ulid::from_parts(9, 1);
    let mut lookup = ReferenceLookupOperation::new(("p", OBJECT), (None, 10));
    lookup.first().unwrap();
    let page = BacklinkPage {
        documents: BTreeMap::new(),
        next: Some(paged),
    };
    let answered = child(Ok::<_, BacklinkError>((page, open_budget())));
    assert!(runs_child(lookup.next(answered)));
    assert_eq!(
        lookup.next(spent()),
        Ok(Next::Done((Vec::new(), BTreeMap::new(), Some(paged))))
    );
}
