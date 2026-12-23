//! Tries every storage fault from the create of a document to its materialized graph, and in its
//! deletion.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use aruna_core::calls::{IoResult, Next};
use aruna_core::document::{DocumentOutboxRecord, DocumentTarget};
use aruna_core::git::GitNode;
use aruna_core::handle::Handle;
use aruna_core::keyspaces::{
    CAPTURE_SEQUENCE_KEYSPACE, DOCUMENT_JOB_KEYSPACE, EVENT_LOG_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
    MATERIALIZATION_JOB_KEYSPACE, MATERIALIZATION_STATUS_KEYSPACE, METADATA_AUDIT_KEYSPACE,
    METADATA_INDEX_KEYSPACE, PENDING_PROJECTION_KEYSPACE, PRUNE_JOB_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::metadata::{
    GraphLifecycleRecord, MaterializationState, MaterializationStatusRecord, MetadataEventRecord,
};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::{
    DocumentClass, FIRST_GRANTABLE_HANDLE, HANDLE_RANGE_SIZE, HandleRange, PlacementBinding,
    PlacementScope,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::PlacementHandle;
use aruna_core::user::id::UserId;
use aruna_rdf_graph::{GraphHandle, GraphOptions};
use aruna_runner::driver::{DriverContext, drive, node_routing};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{scan_prefix, test_context};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::metadata::export_rocrate_jsonld;
use ulid::Ulid;

use super::create_document::{CreateDocumentConfig, CreateDocumentOperation};
use super::create_entry::CreateEntryOperation;
use super::delete_document::DeleteDocumentOperation;
use super::materialization_queue::MaterializationBatchOperation;
use super::projection::DrainProjectionOperation;

/// Long after the last retry of a failed projection.
const LATER_MS: u64 = 60 * 60 * 1000;

/// Creates one document on the only node of a realm and works off what the create queued.
#[derive(Default)]
struct CreateDocument {
    /// Whether the caller heard of the create, which a crash in the work behind it cannot undo.
    created: AtomicBool,
}

fn actor() -> Actor {
    let realm_id = RealmId::from_bytes([7; 32]);
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[1; 32]).public(),
        user_id: UserId::local(Ulid::from_parts(7, 2), realm_id),
        realm_id,
    }
}

fn create() -> CreateEntryOperation {
    create_at("datasets/faults")
}

fn create_at(path: &str) -> CreateEntryOperation {
    let create = CreateDocumentOperation::new(CreateDocumentConfig {
        actor: actor(),
        group_id: Ulid::from_parts(7, 1),
        document_id: Ulid::nil(),
        document_path: path.to_string(),
        public: true,
        payload: CreateDocumentPayload::Scaffold {
            name: "Faults".to_string(),
            description: "Created while storage fails".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    });
    CreateEntryOperation::new(create, Some(actor().node_id))
}

/// Runs an operation as if the clock were past every retry.
#[derive(Debug, PartialEq)]
struct Later<O>(O);

impl<O: Operation> Operation for Later<O> {
    type Output = O::Output;
    type Error = O::Error;

    fn stamp(&mut self, now_ms: u64) {
        self.0.stamp(now_ms + LATER_MS);
    }

    fn first(&mut self) -> Result<Next<O::Output>, O::Error> {
        self.0.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<O::Output>, O::Error> {
        self.0.next(result)
    }
}

/// One run of the projection drain and of the materialization drain; a fault may end either.
async fn drain(context: &DriverContext) -> bool {
    let project = DrainProjectionOperation::new(Some(actor().node_id));
    let projected = drive(project, context).await.is_ok();
    let node = GitNode {
        ids: context.node_and_realm(),
        routing: node_routing(context),
    };
    let build = MaterializationBatchOperation::new(node, 1, false);
    drive(Later(build), context).await.is_ok() && projected
}

/// Whether the document is built, read past the watched calls.
fn materialized(storage: &StorageHandle) -> bool {
    (MemoryStorage::rows(storage).iter())
        .filter(|((space, _), _)| *space == MATERIALIZATION_STATUS_KEYSPACE)
        .filter_map(|(_, value)| postcard::from_bytes::<MaterializationStatusRecord>(value).ok())
        .any(|status| status.state == MaterializationState::Materialized)
}

async fn rows(context: &DriverContext, space: &'static str) -> Vec<Vec<u8>> {
    let rows = scan_prefix(&context.storage_handle, space, &[]).await;
    rows.into_iter().map(|(_, value)| value.to_vec()).collect()
}

impl Scenario for CreateDocument {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        let graph = GraphHandle::open(
            files.join("meta"),
            actor().node_id,
            None,
            storage.clone(),
            GraphOptions::default(),
        );
        storage.install_metadata_indexes(files.join("meta"));
        DriverContext {
            graph_handle: Some(graph.expect("the graph store opens")),
            ..test_context(storage)
        }
    }

    async fn seed(&self, context: &DriverContext) {
        let actor = actor();
        let mut config = RealmConfigDocument::new(actor.realm_id, Vec::new(), 1);
        config.seed_default_placement();
        config.ensure_node(actor.node_id, RealmNodeKind::Server);
        // The create mints a job for the document's persistent id.
        let range_id = Ulid::from_bytes([19; 16]);
        config.placement_handle_ranges.push(HandleRange {
            range_id,
            owner: actor.node_id,
            start: FIRST_GRANTABLE_HANDLE,
            end: FIRST_GRANTABLE_HANDLE + HANDLE_RANGE_SIZE,
        });
        config.placement_bindings.push(PlacementBinding {
            handle: PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap(),
            scope: PlacementScope::Realm(actor.realm_id),
            document_class: DocumentClass::JobControl,
            strategy_id: config.default_strategy_id.unwrap(),
            allocator_range_id: Some(range_id),
            allocated_by: Some(actor.node_id),
            allocated_at_ms: Some(1),
        });
        config.snapshot_candidate_map();
        let target = DocumentTarget::RealmConfig {
            realm_id: actor.realm_id,
        };
        let bytes = config.to_bytes(&actor).unwrap();
        let write = aruna_ops_identity::document_repository::write_effect(&target, bytes, None);
        context.storage_handle.send_effect(write).await;
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        self.created.store(false, Ordering::Relaxed);
        let created = drive(create(), context).await;
        self.created.store(created.is_ok(), Ordering::Relaxed);
        drain(context).await;
        created.map_err(|error| error.to_string())?;
        // Without a fault the document is built here, so each of its calls is tried.
        match materialized(&context.storage_handle) {
            true => Ok(()),
            false => Err("the drains did not build the document".to_string()),
        }
    }

    async fn recover(&self, context: &DriverContext) {
        assert!(drain(context).await, "the drains run without a fault");
    }

    async fn check(
        &self,
        context: &DriverContext,
        _files: &Path,
        acknowledged: bool,
    ) -> Vec<String> {
        let acknowledged = acknowledged || self.created.load(Ordering::Relaxed);
        let mut problems = Vec::new();
        let events = rows(context, EVENT_LOG_KEYSPACE).await;
        if events.is_empty() {
            for space in [
                PENDING_PROJECTION_KEYSPACE,
                MATERIALIZATION_JOB_KEYSPACE,
                DOCUMENT_JOB_KEYSPACE,
                MATERIALIZATION_STATUS_KEYSPACE,
                SYNC_OUTBOX_KEYSPACE,
            ] {
                if !rows(context, space).await.is_empty() {
                    problems.push(format!("{space} holds rows of no event"));
                }
            }
            if acknowledged {
                problems.push("the acknowledged create is gone".to_string());
            }
            return problems;
        }
        if events.len() != 1 {
            problems.push(format!("{} events for one create", events.len()));
        }
        for space in [
            PENDING_PROJECTION_KEYSPACE,
            MATERIALIZATION_JOB_KEYSPACE,
            DOCUMENT_JOB_KEYSPACE,
        ] {
            if !rows(context, space).await.is_empty() {
                problems.push(format!("{space} is not worked off"));
            }
        }
        let announced: Vec<_> = (rows(context, SYNC_OUTBOX_KEYSPACE).await.iter())
            .map(|value| postcard::from_bytes(value).unwrap())
            .map(|record: DocumentOutboxRecord| record.target)
            .collect();
        let announces = |kind: fn(&DocumentTarget) -> bool| announced.iter().any(kind);
        if !announces(|kind| matches!(kind, DocumentTarget::MetadataDocumentLifecycle { .. }))
            || !announces(|kind| matches!(kind, DocumentTarget::MetadataRegistry { .. }))
        {
            problems.push(format!("only {announced:?} is announced"));
        }
        let done = materialized(&context.storage_handle);
        let event: MetadataEventRecord = postcard::from_bytes(&events[0]).unwrap();
        let export = export_rocrate_jsonld(context, event.record.graph_iri).await;
        if !done || !export.is_ok_and(|jsonld| jsonld.contains("Created while storage fails")) {
            problems.push(format!("the graph lacks the document, job done: {done}"));
        }
        problems
    }
}

/// Works off the queued creates of three documents as one set.
#[derive(Default)]
struct WorkSet {
    node: CreateDocument,
}

const SET_PATHS: [&str; 3] = ["datasets/one", "datasets/two", "datasets/three"];

impl Scenario for WorkSet {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        self.node.context(storage, files).await
    }

    async fn seed(&self, context: &DriverContext) {
        self.node.seed(context).await;
        for path in SET_PATHS {
            let created = drive(create_at(path), context).await;
            created.expect("the document is created");
        }
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        match drain(context).await {
            true => Ok(()),
            false => Err("a drain failed".to_string()),
        }
    }

    async fn recover(&self, context: &DriverContext) {
        self.node.recover(context).await;
    }

    async fn check(&self, context: &DriverContext, _: &Path, _: bool) -> Vec<String> {
        let mut problems = Vec::new();
        for space in [
            PENDING_PROJECTION_KEYSPACE,
            MATERIALIZATION_JOB_KEYSPACE,
            DOCUMENT_JOB_KEYSPACE,
        ] {
            if !rows(context, space).await.is_empty() {
                problems.push(format!("{space} is not worked off"));
            }
        }
        // One audit row and one of each announcement per document: nothing ran twice.
        let announced: Vec<DocumentTarget> = (rows(context, SYNC_OUTBOX_KEYSPACE).await.iter())
            .map(|value| postcard::from_bytes(value).unwrap())
            .map(|record: DocumentOutboxRecord| record.target)
            .collect();
        let count = |kind: fn(&DocumentTarget) -> bool| {
            announced.iter().filter(|target| kind(target)).count()
        };
        let counts = [
            count(|kind| matches!(kind, DocumentTarget::MetadataDocumentLifecycle { .. })),
            count(|kind| matches!(kind, DocumentTarget::MetadataRegistry { .. })),
            count(|kind| matches!(kind, DocumentTarget::PersistentIdMapping { .. })),
            rows(context, METADATA_AUDIT_KEYSPACE).await.len(),
            rows(context, CAPTURE_SEQUENCE_KEYSPACE).await.len(),
        ];
        if counts != [SET_PATHS.len(); 5] {
            problems.push(format!("not one row per document: {counts:?}"));
        }
        for event in rows(context, EVENT_LOG_KEYSPACE).await {
            let event: MetadataEventRecord = postcard::from_bytes(&event).unwrap();
            let path = event.record.document_path.clone();
            let export = export_rocrate_jsonld(context, event.record.graph_iri).await;
            if !export.is_ok_and(|jsonld| jsonld.contains("Created while storage fails")) {
                problems.push(format!("the graph of {path} is not built"));
            }
        }
        problems
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn creating_survives_faults() {
    assert_sound(&CreateDocument::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sets_survive_faults() {
    assert_sound(&WorkSet::default()).await;
}

/// Deletes the document [`CreateDocument`] builds.
#[derive(Default)]
struct DeleteDocument(Mutex<Option<MetadataRegistryRecord>>);

impl DeleteDocument {
    fn record(&self) -> MetadataRegistryRecord {
        let record = self.0.lock().unwrap().clone();
        record.expect("the seed created a document")
    }
}

impl Scenario for DeleteDocument {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        CreateDocument::default().context(storage, files).await
    }

    async fn seed(&self, context: &DriverContext) {
        let create = CreateDocument::default();
        create.seed(context).await;
        create.act(context).await.expect("the document is built");
        let stored = rows(context, METADATA_INDEX_KEYSPACE).await;
        let record = postcard::from_bytes(&stored[0]).unwrap();
        *self.0.lock().unwrap() = Some(record);
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let record = self.record();
        let delete = DeleteDocumentOperation::new(actor(), record.group_id, record.document_id);
        let deleted = drive(delete, context).await;
        deleted.map_err(|error| error.to_string())
    }

    // Graph and rows are one commit, so they agree before any repair runs.
    async fn recover(&self, _context: &DriverContext) {}

    async fn check(
        &self,
        context: &DriverContext,
        _files: &Path,
        acknowledged: bool,
    ) -> Vec<String> {
        let graph = context.graph_handle.as_ref().expect("a graph store");
        let held = graph.contains_graph(self.record().graph_iri).await;
        let kept = !rows(context, METADATA_INDEX_KEYSPACE).await.is_empty();
        let mut problems = Vec::new();
        if held != Ok(kept) {
            problems.push(format!(
                "the registry row is there: {kept}, the graph: {held:?}"
            ));
        }
        if acknowledged && kept {
            problems.push("the acknowledged deletion is gone".to_string());
        }
        let deleted = |value: &Vec<u8>| {
            let lifecycle: GraphLifecycleRecord = postcard::from_bytes(value).unwrap();
            lifecycle.is_deleted()
        };
        let lifecycles = rows(context, GRAPH_LIFECYCLE_KEYSPACE).await;
        let marked = lifecycles.iter().any(deleted);
        let queued = !rows(context, PRUNE_JOB_KEYSPACE).await.is_empty();
        if marked == kept || queued == kept {
            problems.push(format!(
                "the registry row is there: {kept}, a tombstone: {marked}, a prune job: {queued}"
            ));
        }
        problems
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_survives_faults() {
    assert_sound(&DeleteDocument::default()).await;
}
