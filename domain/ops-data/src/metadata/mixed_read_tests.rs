//! Tests that nobody reads the old and the new state of one document at once: neither content
//! under the visibility it never had, nor a graph beside the record of another revision.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::git::GitNode;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{DOCUMENT_JOB_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE};
use aruna_core::metadata::api::{ExportMetadataResult, MetadataListOrder, RoCrateExportView};
use aruna_core::metadata::{
    ApplyRoCrateRequest, MetadataEffect, MetadataError, MetadataEvent, MetadataEventPayload,
    MetadataEventRecord, MetadataGraphPolicy, MetadataQueryResults, MetadataRequestDurability,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::storage_entries::{create_projection_entries, registry_write_entries};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::user::id::UserId;
use aruna_rdf_graph::{GraphHandle, GraphOptions, MetadataSearchStorage};
use aruna_runner::driver::{DriverContext, drive, drive_retry};
use aruna_runner::testing::{scan_prefix, seed_open_access, test_context, write_entries};
use aruna_storage::storage::worker::FjallStorage;
use craqle::commonstorage::DatabaseKind;
use tempfile::TempDir;
use tokio::task::JoinHandle;
use ulid::Ulid;

use crate::metadata::api::export::ExportOperation;
use crate::metadata::api::export_types::ExportMetadataRequest;
use crate::metadata::delete_document::DeleteDocumentOperation;
use crate::metadata::listing_page::{RecordPageOperation, RecordWalk};
use crate::metadata::local_query::LocalQueryOperation;
use crate::metadata::materialization_queue::MaterializationBatchOperation;
use crate::metadata::projection::ProjectEventsOperation;
use crate::metadata::text_search::LocalSearchOperation;
use crate::tests::metadata_api::{public_record, rename_payload};

const DOCUMENTS: usize = 4;
/// Revisions of each document while it is read.
const REVISIONS: usize = 64;
const NAMES: &str = "SELECT ?name WHERE { ?s <http://schema.org/name> ?name }";

/// Stores the next revision of a document: its graph and its registry rows in one commit.
#[derive(Clone, Debug, PartialEq)]
struct ReviseOperation {
    record: MetadataRegistryRecord,
    name: String,
}

impl Operation for ReviseOperation {
    type Output = ();
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let graph_iri = &self.record.graph_iri;
        let apply = MetadataEffect::ApplyRoCrate {
            request: ApplyRoCrateRequest {
                graph_iri: graph_iri.clone(),
                jsonld: crate_named(graph_iri, &self.name),
                policy: MetadataGraphPolicy {
                    public: self.record.public,
                    permission_paths: vec![self.record.permission_path.clone()],
                },
                durability: MetadataRequestDurability::WalAlreadyDurable,
                deterministic_actor: None,
            },
        };
        let stage = MetadataEffect::StageGraphs {
            changes: vec![apply],
            records: vec![self.record.clone()],
        };
        Ok(Next::Call(IoCall::from(Effect::Metadata(stage))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        match result {
            IoResult::Event(event) => {
                let Event::Metadata(MetadataEvent::GraphsStaged { answers, .. }) = *event else {
                    panic!("the revision is staged, not {event:?}");
                };
                assert!(matches!(
                    &answers[..],
                    [MetadataEvent::ApplyRoCrateResult { .. }]
                ));
                let rows = registry_write_entries(&self.record);
                Ok(Next::Call(IoCall::Write(rows.expect("the record encodes"))))
            }
            result => result.done().map(|()| Next::Done(())),
        }
    }
}

fn crate_named(graph_iri: &str, name: &str) -> String {
    format!(
        r#"{{"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
            {{"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
              "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
              "about": {{"@id": "{graph_iri}"}}}},
            {{"@id": "{graph_iri}", "@type": "Dataset", "name": "{name}",
              "description": "A revision", "datePublished": "2026-12-23",
              "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}}}]}}"#
    )
}

/// Revision `number` of a document. Four private ones, which name a secret, follow four public ones.
fn revision_id(number: usize) -> Ulid {
    Ulid::from_parts(number as u64 + 2, 1)
}

fn revision(record: &MetadataRegistryRecord, number: usize) -> ReviseOperation {
    let public = (number / 4).is_multiple_of(2);
    let event_id = revision_id(number);
    let kind = if public { "open" } else { "secret" };
    ReviseOperation {
        record: MetadataRegistryRecord {
            public,
            updated_at_ms: number as u64 + 2,
            last_event_id: event_id,
            ..record.clone()
        },
        name: format!("{kind} {number}"),
    }
}

async fn revise(context: &DriverContext, record: &MetadataRegistryRecord, number: usize) {
    let revision = revision(record, number);
    let revised = drive_retry(move || revision.clone(), context, b"revise").await;
    revised.expect("the revision commits");
}

/// The changes a reader may run into cost it further tries, and at last this answer.
fn unavailable(error: &MetadataError) -> bool {
    matches!(error, MetadataError::LocalUnavailable(_))
}

/// Reads as nobody in particular in each way there is, and answers how often it got one.
async fn read_open(context: &DriverContext, record: &MetadataRegistryRecord) -> usize {
    let caller = || (record.realm_id, None);
    let mut read = 0;
    match drive(
        LocalQueryOperation::new(caller(), None, NAMES.into()),
        context,
    )
    .await
    {
        Ok(MetadataQueryResults::Solutions(rows)) => {
            let names: Vec<_> = rows.iter().flat_map(|row| row.values()).collect();
            let leaked = names.iter().any(|name| name.contains("secret"));
            assert!(!leaked, "a query read private content: {names:?}");
            read += usize::from(!names.is_empty());
        }
        Err(error) if unavailable(&error) => {}
        other => panic!("the query answers: {other:?}"),
    }
    let text = ("secret open".to_string(), 10);
    match drive(
        LocalSearchOperation::new(caller(), (None, None), text, None),
        context,
    )
    .await
    {
        Ok(hits) => {
            for hit in hits {
                let shown = format!("{} {:?}", hit.title, hit.snippet);
                assert!(
                    !shown.contains("secret"),
                    "a search read private content: {shown}"
                );
            }
        }
        Err(error) if unavailable(&error) => {}
        other => panic!("the search answers: {other:?}"),
    }
    let request = ExportMetadataRequest {
        document_id: record.document_id,
        auth: None,
        view: RoCrateExportView::Full,
        limit: None,
        offset: None,
        after: None,
    };
    // A private document is refused, and one that changed meanwhile is unavailable.
    if let Ok(answer) = drive(ExportOperation::new(record.realm_id, request), context).await {
        let ExportMetadataResult::Full { jsonld, record } = answer else {
            panic!("a full export");
        };
        let number = record.updated_at_ms - 2;
        assert!(record.public);
        let named = jsonld.contains(&format!("\"open {number}\""));
        assert!(
            named,
            "an export joined revision {number} with another graph"
        );
        read += 1;
    }
    read
}

/// A document whose readers stay the same is always there, however often its content changes.
async fn read_steady(context: &DriverContext, record: &MetadataRegistryRecord) {
    let graphs = Some(vec![record.graph_iri.clone()]);
    let query = LocalQueryOperation::new((record.realm_id, None), graphs, NAMES.into());
    match drive(query, context).await {
        Ok(MetadataQueryResults::Solutions(rows)) => assert_eq!(rows.len(), 1),
        other => panic!("the query answers: {other:?}"),
    }
}

/// The latest documents of all groups: each of `known` is there once, however often it changes.
async fn list_recent(context: &DriverContext, known: &mut BTreeSet<Ulid>) {
    let walk = RecordWalk {
        group_id: None,
        order: MetadataListOrder::Recent,
        after: None,
        pending: false,
    };
    let page = drive(RecordPageOperation::new(walk, 1_000), context).await;
    let records = page.expect("the list is read").records;
    let listed: BTreeSet<_> = records.iter().map(|record| record.document_id).collect();
    assert_eq!(listed.len(), records.len(), "a document is listed twice");
    assert!(listed.is_superset(known), "a changing document is missing");
    *known = listed;
}

fn local_node() -> NodeId {
    iroh::SecretKey::from_bytes(&[3; 32]).public()
}

/// A node on a durable database whose realm lets everybody ask, and its documents.
async fn open_node(kind: DatabaseKind) -> (TempDir, DriverContext, Vec<MetadataRegistryRecord>) {
    let dir = tempfile::tempdir().expect("a folder");
    let node_id = local_node();
    let path = dir.path().join("node");
    let path = path.to_str().expect("a UTF-8 path");
    let policy = FjallPersistPolicy::Buffer;
    let storage = FjallStorage::open_database(kind, path, policy, CACHE_BYTES, SLOW_CALL);
    let storage = storage.expect("the storage opens");
    let options = GraphOptions::default().with_search_storage(MetadataSearchStorage::Memory);
    let graph = GraphHandle::open(dir.path(), node_id, None, storage.clone(), options);
    let context = DriverContext {
        graph_handle: Some(graph.expect("the graph store opens")),
        ..test_context(storage)
    };
    let group_id = Ulid::from_parts(3, 3);
    let documents: Vec<_> = (0..DOCUMENTS)
        .map(|index| public_record(group_id, Ulid::from_parts(9, index as u128 + 1)))
        .collect();
    let scope = (documents[0].realm_id, group_id, node_id);
    seed_open_access(&context, scope, "/denied", None, Vec::new()).await;
    (dir, context, documents)
}

/// Six callers that read until `ended` and count what they got.
fn start_readers(
    context: &DriverContext,
    documents: &[MetadataRegistryRecord],
    (ended, read): (&Arc<AtomicBool>, &Arc<AtomicUsize>),
    has_steady: bool,
) -> Vec<JoinHandle<()>> {
    let readers = (0..6).map(|reader| {
        let (context, ended, read) = (context.clone(), ended.clone(), read.clone());
        let record = documents[reader % DOCUMENTS].clone();
        let steady = documents[DOCUMENTS - 1].clone();
        tokio::spawn(async move {
            let mut known = BTreeSet::new();
            while !ended.load(Ordering::SeqCst) {
                list_recent(&context, &mut known).await;
                read.fetch_add(read_open(&context, &record).await, Ordering::SeqCst);
                if has_steady {
                    read_steady(&context, &steady).await;
                }
            }
        })
    });
    readers.collect()
}

async fn read_while_writing(kind: DatabaseKind) {
    let (_dir, context, documents) = open_node(kind).await;
    let (group_id, realm_id) = (documents[0].group_id, documents[0].realm_id);
    let node_id = local_node();
    for record in &documents {
        revise(&context, record, 0).await;
    }

    let (ended, read) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let readers = start_readers(&context, &documents, (&ended, &read), true);
    // The last document stays public, so its writes change nothing for its readers.
    let writers = documents.iter().enumerate().map(|(index, record)| {
        let step = if index + 1 == DOCUMENTS { 8 } else { 1 };
        let (context, record) = (context.clone(), record.clone());
        tokio::spawn(async move {
            for number in 1..REVISIONS {
                revise(&context, &record, number * step).await;
            }
        })
    });
    for writer in writers.collect::<Vec<_>>() {
        writer.await.expect("the writer ends");
    }
    ended.store(true, Ordering::SeqCst);
    for reader in readers {
        reader.await.expect("no reader saw a mix");
    }
    assert!(read.load(Ordering::SeqCst) > 0, "nobody read anything");

    // The last revision is private. Once a public one is answered, every read finds it at once.
    let record = &documents[0];
    let steady = format!("\"open {}\"", (REVISIONS - 1) * 8);
    assert_eq!(names(&context, record).await, [steady.as_str()]);
    revise(&context, record, REVISIONS).await;
    let mut shown = names(&context, record).await;
    shown.sort();
    assert_eq!(shown, [steady.clone(), format!("\"open {REVISIONS}\"")]);

    // An answered deletion is final for every reader too.
    let actor = Actor {
        node_id,
        user_id: UserId::local(Ulid::from_parts(5, 5), realm_id),
        realm_id,
    };
    let delete = DeleteDocumentOperation::new(actor, group_id, record.document_id);
    drive(delete, &context)
        .await
        .expect("the document is deleted");
    assert_eq!(names(&context, record).await, [steady]);
    let graph = context.graph_handle.as_ref().expect("a graph store");
    let held = graph.contains_graph(record.graph_iri.clone()).await;
    assert_eq!(
        held,
        Ok(true),
        "the graph stays for a change nobody had seen"
    );
}

async fn names(context: &DriverContext, record: &MetadataRegistryRecord) -> Vec<String> {
    let query = LocalQueryOperation::new((record.realm_id, None), None, NAMES.into());
    match drive(query, context).await {
        Ok(MetadataQueryResults::Solutions(rows)) => {
            rows.into_iter().flat_map(|row| row.into_values()).collect()
        }
        other => panic!("the query answers: {other:?}"),
    }
}

/// Receives revision `number` of a document, as after a sync, and projects it.
async fn receive(context: &DriverContext, record: &MetadataRegistryRecord, number: usize) {
    let before = number.checked_sub(1).map(|before| revision(record, before));
    let ReviseOperation { record, name } = revision(record, number);
    let jsonld = crate_named(&record.graph_iri, &name);
    // The first revision creates the document, and the others change its name.
    let payload = match &before {
        None => MetadataEventPayload::RoCrate { jsonld },
        Some(before) => {
            let old = (before.record.last_event_id, before.name.as_str());
            let new = (record.last_event_id, name.as_str());
            let earlier = (0..number).map(revision_id).collect::<Vec<_>>();
            rename_payload(&record.graph_iri, old, new, (jsonld, &earlier))
        }
    };
    let event = MetadataEventRecord {
        event_id: record.last_event_id,
        user_id: UserId::local(Ulid::from_parts(5, 5), record.realm_id),
        node_id: iroh::SecretKey::from_bytes(&[4; 32]).public(),
        payload,
        occurred_at_ms: record.updated_at_ms,
        record,
    };
    let rows = create_projection_entries(&event).expect("the event encodes");
    write_entries(&context.storage_handle, rows).await;
    let project = ProjectEventsOperation::new(vec![event], Some(local_node()));
    let projected = drive(project, context).await;
    projected.expect("the revision is projected");
}

/// Runs the materialization until every writer ended and nothing is due.
async fn materialize_until(context: &DriverContext, ended: &AtomicBool) {
    loop {
        let last = ended.load(Ordering::SeqCst);
        let run = MaterializationBatchOperation::new(GitNode::default(), 8, false);
        let drained = drive(run, context).await.expect("the run ends");
        if last && !drained.has_more_due {
            return;
        }
        tokio::task::yield_now().await;
    }
}

// Revisions arrive faster than their graphs are built, in several sets at once. Nobody reads a
// private one, a document that becomes private is closed at once, and none is left behind.
async fn read_while_materializing(kind: DatabaseKind) {
    let (_dir, context, documents) = open_node(kind).await;
    let (ended, read) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let written = Arc::new(AtomicBool::new(false));
    let readers = start_readers(&context, &documents, (&ended, &read), false);
    let materializer = tokio::spawn({
        let (context, written) = (context.clone(), written.clone());
        async move { materialize_until(&context, &written).await }
    });
    let writers = documents.iter().map(|record| {
        let (context, record) = (context.clone(), record.clone());
        tokio::spawn(async move {
            for number in 0..REVISIONS {
                receive(&context, &record, number).await;
                if !revision(&record, number).record.public {
                    let graphs = Some(vec![record.graph_iri.clone()]);
                    let caller = (record.realm_id, None);
                    let query = LocalQueryOperation::new(caller, graphs, NAMES.into());
                    match drive(query, &context).await {
                        Ok(MetadataQueryResults::Solutions(rows)) => assert!(rows.is_empty()),
                        Err(MetadataError::GraphNotFound) => {}
                        Err(error) if unavailable(&error) => {}
                        other => panic!("the query answers: {other:?}"),
                    }
                }
            }
        })
    });
    for writer in writers.collect::<Vec<_>>() {
        writer.await.expect("a closed document stays closed");
    }
    written.store(true, Ordering::SeqCst);
    materializer.await.expect("the materialization ends");

    // The last revisions are private. A public one opens each document with its own graph.
    assert_eq!(names(&context, &documents[0]).await, [""; 0]);
    for record in &documents {
        receive(&context, record, REVISIONS).await;
    }
    assert_eq!(names(&context, &documents[0]).await, [""; 0]);
    materialize_until(&context, &written).await;
    let open = format!("\"open {REVISIONS}\"");
    let shown = names(&context, &documents[0]).await;
    assert_eq!(shown, vec![open; DOCUMENTS]);
    ended.store(true, Ordering::SeqCst);
    for reader in readers {
        reader.await.expect("no reader saw a mix");
    }
    for space in [MATERIALIZATION_JOB_KEYSPACE, DOCUMENT_JOB_KEYSPACE] {
        let rows = scan_prefix(&context.storage_handle, space, &[]).await;
        assert!(rows.is_empty(), "{space} still holds jobs");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn fjall_materializes_whole() {
    read_while_materializing(DatabaseKind::Fjall).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn sqlite_materializes_whole() {
    read_while_materializing(DatabaseKind::Sqlite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn fjall_reads_whole() {
    read_while_writing(DatabaseKind::Fjall).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn sqlite_reads_whole() {
    read_while_writing(DatabaseKind::Sqlite).await;
}
