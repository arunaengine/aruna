//! Tests that a read never joins a graph with the record of another revision, wherever the next
//! revision is stored between its calls.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::metadata::api::{ExportMetadataResult, RoCrateExportView};
use aruna_core::metadata::{
    ApplyRoCrateRequest, MetadataEffect, MetadataGraphPolicy, MetadataRequestDurability,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::storage_entries::registry_write_entries;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_rdf_graph::{GraphHandle, GraphOptions, MetadataSearchStorage};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{run_between, seed_access, test_context};
use aruna_storage::storage::memory::MemoryStorage;
use tempfile::TempDir;
use ulid::Ulid;

use crate::device::replica::{ReplicaOrigin, ReplicaRecord, replica_entry};
use crate::metadata::api::export_types::ExportMetadataRequest;
use crate::metadata::forward::routed::export::DeviceExportOperation;
use crate::metadata::get_document::GetDocumentOperation;
use crate::tests::metadata_api::public_record;

/// Stores the graph of a revision and the rows that name it in one commit.
#[derive(Debug, PartialEq)]
struct StoreRevision {
    record: MetadataRegistryRecord,
    rows: Vec<(KeySpace, Key, Value)>,
}

impl Operation for StoreRevision {
    type Output = ();
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let (graph_iri, name) = (&self.record.graph_iri, name_of(&self.record));
        let jsonld = format!(
            r#"{{"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
                {{"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                  "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
                  "about": {{"@id": "{graph_iri}"}}}},
                {{"@id": "{graph_iri}", "@type": "Dataset", "name": "{name}",
                  "description": "A revision", "datePublished": "2026-12-23",
                  "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}}}]}}"#
        );
        let request = ApplyRoCrateRequest {
            graph_iri: graph_iri.clone(),
            jsonld,
            policy: MetadataGraphPolicy {
                public: self.record.public,
                permission_paths: vec![self.record.permission_path.clone()],
            },
            durability: MetadataRequestDurability::WalAlreadyDurable,
            deterministic_actor: None,
        };
        let stage = MetadataEffect::StageGraphs {
            changes: vec![MetadataEffect::ApplyRoCrate { request }],
            records: Vec::new(),
        };
        Ok(Next::Call(IoCall::from(Effect::Metadata(stage))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        match result {
            IoResult::Event(_) => Ok(Next::Call(IoCall::Write(std::mem::take(&mut self.rows)))),
            result => result.done().map(|()| Next::Done(())),
        }
    }
}

fn name_of(record: &MetadataRegistryRecord) -> String {
    format!("revision {}", record.updated_at_ms)
}

/// A private document of the group whose owner reads it, in two revisions.
fn revisions() -> [MetadataRegistryRecord; 2] {
    let record = public_record(Ulid::from_parts(3, 3), Ulid::from_parts(9, 1));
    [1, 2].map(|number| MetadataRegistryRecord {
        public: false,
        updated_at_ms: number,
        last_event_id: Ulid::from_parts(number, 1),
        ..record.clone()
    })
}

async fn node() -> (TempDir, DriverContext, AuthContext) {
    let dir = tempfile::tempdir().expect("a folder");
    let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let storage = MemoryStorage::open();
    let options = GraphOptions::default().with_search_storage(MetadataSearchStorage::Memory);
    let graph = GraphHandle::open(dir.path(), node_id, None, storage.clone(), options);
    let context = DriverContext {
        graph_handle: Some(graph.expect("the graph store opens")),
        ..test_context(storage)
    };
    let record = &revisions()[0];
    let scope = (record.realm_id, record.group_id, node_id);
    let owner = seed_access(&context, scope, "/denied").await;
    (dir, context, owner)
}

#[tokio::test]
async fn document_matches_record() {
    let [old, new] = revisions();
    for at in 0.. {
        let (_dir, context, _) = node().await;
        let store = async |record: &MetadataRegistryRecord| {
            let rows = registry_write_entries(record).expect("the record encodes");
            let record = record.clone();
            let stored = drive(StoreRevision { record, rows }, &context).await;
            stored.expect("the revision is stored");
        };
        store(&old).await;
        let get = GetDocumentOperation::new(old.group_id, old.document_id);
        let read = drive(get, &context);
        let Some(view) = run_between(&context.storage_handle, at, read, store(&new)).await else {
            assert!(at > 1, "the read asks for the record and its state");
            return;
        };
        let view = view.expect("the document is there");
        let named = format!("\"{}\"", name_of(&view.record));
        assert!(
            view.jsonld.contains(&named),
            "changed at call {at}: {named}"
        );
    }
}

#[tokio::test]
async fn device_matches_record() {
    let [old, new] = revisions();
    let replica = |record: &MetadataRegistryRecord| {
        let path = record.document_path.clone();
        let (id, group_id) = (record.document_id, record.group_id);
        let mut replica = ReplicaRecord::new(id, group_id, path, ReplicaOrigin::Realm);
        replica.record = Some(Box::new(record.clone()));
        replica.displayed_jsonld = "{}".to_string();
        replica
    };
    for at in 0.. {
        let (_dir, context, owner) = node().await;
        let store = async |record: &MetadataRegistryRecord| {
            let rows = vec![replica_entry(&replica(record)).expect("the replica encodes")];
            let record = record.clone();
            let stored = drive(StoreRevision { record, rows }, &context).await;
            stored.expect("the revision is stored");
        };
        store(&old).await;
        let request = ExportMetadataRequest {
            document_id: old.document_id,
            auth: Some(owner),
            view: RoCrateExportView::Summary,
            limit: None,
            offset: None,
            after: None,
        };
        let export = drive(DeviceExportOperation::new(replica(&old), request), &context);
        let Some(view) = run_between(&context.storage_handle, at, export, store(&new)).await else {
            assert!(at > 1, "the export checks its reader");
            return;
        };
        let Ok(ExportMetadataResult::Summary { jsonld, record }) = view else {
            panic!("the device answers a summary, not {view:?}");
        };
        let named = format!("\"{}\"", name_of(&record));
        assert!(jsonld.contains(&named), "changed at call {at}: {named}");
    }
}
