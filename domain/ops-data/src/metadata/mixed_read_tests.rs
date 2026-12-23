//! Tests that nobody reads the old and the new state of one document at once: neither content
//! under the visibility it never had, nor a graph beside the record of another revision.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::metadata::api::{ExportMetadataResult, RoCrateExportView};
use aruna_core::metadata::{
    ApplyRoCrateRequest, MetadataEffect, MetadataError, MetadataEvent, MetadataGraphPolicy,
    MetadataQueryResults, MetadataRequestDurability,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::storage_entries::registry_write_entries;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::user::id::UserId;
use aruna_rdf_graph::{GraphHandle, GraphOptions, MetadataSearchStorage};
use aruna_runner::driver::{DriverContext, drive, drive_retry};
use aruna_runner::testing::{seed_open_access, test_context};
use aruna_storage::storage::worker::FjallStorage;
use craqle::commonstorage::DatabaseKind;
use ulid::Ulid;

use crate::metadata::api::export::ExportOperation;
use crate::metadata::api::export_types::ExportMetadataRequest;
use crate::metadata::delete_document::DeleteDocumentOperation;
use crate::metadata::local_query::LocalQueryOperation;
use crate::metadata::text_search::LocalSearchOperation;
use crate::tests::metadata_api::public_record;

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
        let (graph_iri, name) = (&self.record.graph_iri, &self.name);
        let jsonld = format!(
            r#"{{"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
                {{"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                  "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
                  "about": {{"@id": "{graph_iri}"}}}},
                {{"@id": "{graph_iri}", "@type": "Dataset", "name": "{name}",
                  "description": "A revision", "datePublished": "2026-12-23",
                  "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}}}]}}"#
        );
        let apply = MetadataEffect::ApplyRoCrate {
            request: ApplyRoCrateRequest {
                graph_iri: graph_iri.clone(),
                jsonld,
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

/// Revision `number` of a document. Four private ones, which name a secret, follow four public ones.
fn revision(record: &MetadataRegistryRecord, number: usize) -> ReviseOperation {
    let public = (number / 4).is_multiple_of(2);
    let event_id = Ulid::from_parts(number as u64 + 2, 1);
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

async fn read_while_writing(kind: DatabaseKind) {
    let dir = tempfile::tempdir().expect("a folder");
    let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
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
    let realm_id = documents[0].realm_id;
    let scope = (realm_id, group_id, node_id);
    seed_open_access(&context, scope, "/denied", None, Vec::new()).await;
    for record in &documents {
        revise(&context, record, 0).await;
    }

    let (ended, read) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let readers = (0..6).map(|reader| {
        let (context, ended, read) = (context.clone(), ended.clone(), read.clone());
        let record = documents[reader % DOCUMENTS].clone();
        let steady = documents[DOCUMENTS - 1].clone();
        tokio::spawn(async move {
            while !ended.load(Ordering::SeqCst) {
                read.fetch_add(read_open(&context, &record).await, Ordering::SeqCst);
                read_steady(&context, &steady).await;
            }
        })
    });
    let readers: Vec<_> = readers.collect();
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
    assert_eq!(held, Ok(false), "the graph went with the document");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn fjall_reads_whole() {
    read_while_writing(DatabaseKind::Fjall).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn sqlite_reads_whole() {
    read_while_writing(DatabaseKind::Sqlite).await;
}
