//! Runs the metadata materialization and graph prune passes, exports RO-Crates and refuses
//! writes to one keyspace for tests.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::effects::StorageEffect;
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::git::GitNode;
use aruna_core::id::NodeId;
use aruna_core::metadata::{
    GraphLifecycleRecord, MetadataBatchSource, MetadataEffect, MetadataError, MetadataEvent,
    MetadataEventPayload, MetadataEventRecord,
};
use aruna_core::storage_entries::create_projection_entries;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::materialization_queue::{
    JobsExistOperation, MaterializationBatchOperation, MetadataDrainResult,
    MetadataMaterializationError, UNKNOWN_CORES, group_concurrency,
};
use aruna_ops_data::metadata::prune_queue::{
    GraphDrainResult, MetadataGraphError, PruneBatchOperation, TombstoneProcessingResult,
    TombstonesOperation, jobs_queued,
};
use aruna_p2p::NetHandle;
use aruna_rdf_graph::{GraphHandle, GraphOptions};
use aruna_runner::driver::{DriverContext, drive, node_routing};
use aruna_runner::testing::{send_metadata_effect, write_entries};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use std::path::Path;
use tempfile::TempDir;

use crate::projection::project_create_events;

/// Opens the metadata graphs of a node in its database `storage`, with the search files in `folder`.
pub fn open_graphs(folder: &Path, net: &NetHandle, storage: &StorageHandle) -> GraphHandle {
    storage.install_metadata_indexes(folder);
    let (node_id, sync) = (net.node_id(), net.document_sync_node());
    let options = GraphOptions::default();
    GraphHandle::open(folder, node_id, Some(sync), storage.clone(), options)
        .expect("the graph store opens")
}

/// Runs one pass of the metadata materialization drain, as the drain task does.
pub async fn process_materialization_batch(
    context: &DriverContext,
) -> Result<MetadataDrainResult, MetadataMaterializationError> {
    let node = GitNode {
        ids: context.node_and_realm(),
        routing: node_routing(context),
    };
    let cores = std::thread::available_parallelism().map_or(UNKNOWN_CORES, |cores| cores.get());
    let concurrency = group_concurrency(cores);
    let link_timer = context.task_handle.is_some();
    drive(
        MaterializationBatchOperation::new(node, concurrency, link_timer),
        context,
    )
    .await
}

/// Another node that took over the graph of one document and changes it on its own.
pub struct SecondNode {
    _dir: TempDir,
    node_id: NodeId,
    graph: GraphHandle,
    record: MetadataRegistryRecord,
    counter: u64,
}

impl SecondNode {
    /// Takes over the graph of `record` as the node of `context` has it now.
    pub async fn join(context: &DriverContext, record: &MetadataRegistryRecord) -> Self {
        let dir = tempfile::tempdir().expect("a graph folder");
        let node_id = iroh::SecretKey::from_bytes(&[77; 32]).public();
        let options = GraphOptions::default().with_validation_disabled(true);
        let storage = MemoryStorage::open();
        let graph = GraphHandle::open(dir.path(), node_id, None, storage, options);
        let graph = graph.expect("a graph");
        let graph_iri = record.graph_iri.clone();
        let read = MetadataEffect::GraphSnapshot {
            graph_iri: graph_iri.clone(),
        };
        let read = send_metadata_effect(context, read).await;
        let Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) = read else {
            panic!("the graph is there: {read:?}");
        };
        let install = MetadataEffect::InstallSnapshot {
            graph_iri,
            snapshot,
        };
        let installed = graph.run(install).await;
        assert!(
            matches!(installed, MetadataEvent::SnapshotInstalled { .. }),
            "{installed:?}"
        );
        Self {
            _dir: dir,
            node_id,
            graph,
            record: record.clone(),
            counter: 0,
        }
    }

    /// Changes the document here only. The event takes the id right behind the last one, so what
    /// the other node writes from now on is newer.
    pub async fn change(&mut self, source: MetadataBatchSource) -> MetadataEventRecord {
        self.counter += 1;
        let plan = MetadataEffect::PlanBatch {
            graph_iri: self.record.graph_iri.clone(),
            actor: *self.node_id.as_bytes(),
            counter: self.counter,
            source: source.clone(),
        };
        let planned = self.graph.run(plan).await;
        let MetadataEvent::BatchPlanned { batch, .. } = planned else {
            panic!("the change is planned: {planned:?}");
        };
        let merge = MetadataEffect::MergeBatch {
            graph_iri: self.record.graph_iri.clone(),
            batch: batch.clone(),
        };
        let merged = self.graph.run(merge).await;
        assert!(
            matches!(merged, MetadataEvent::BatchMerged { .. }),
            "{merged:?}"
        );
        let event_id = (self.record.last_event_id.increment()).expect("a later id");
        self.record.last_event_id = event_id;
        self.record.updated_at_ms = event_id.timestamp_ms();
        MetadataEventRecord {
            event_id,
            record: self.record.clone(),
            user_id: UserId::nil(self.record.realm_id),
            node_id: self.node_id,
            payload: MetadataEventPayload::ApplyBatch {
                batch,
                authored: source,
            },
            occurred_at_ms: event_id.timestamp_ms(),
        }
    }
}

/// Hands the changes of another node to this one together, which then builds them. A pass ends after
/// a while, so another one goes on with the rest.
pub async fn deliver_changes(context: &DriverContext, changes: Vec<MetadataEventRecord>) {
    for change in &changes {
        let rows = create_projection_entries(change).expect("the rows of a received change");
        write_entries(&context.storage_handle, rows).await;
    }
    let count = changes.len();
    let projected = project_create_events(context, changes, None).await;
    projected.expect("the changes are taken");
    let mut built = 0;
    while built < count {
        let pass = process_materialization_batch(context).await;
        let processed = pass.expect("a pass").processed;
        assert!(processed > 0, "{built} of {count} changes are tried");
        built += processed;
    }
}

/// Whether a live metadata materialization job is queued; dead ones it meets are deleted.
pub async fn materialization_jobs_exist(
    context: &DriverContext,
) -> Result<bool, MetadataMaterializationError> {
    drive(JobsExistOperation::new(), context).await
}

/// Runs one pass of the graph prune drain.
pub async fn process_prune_batch(
    context: &DriverContext,
) -> Result<GraphDrainResult, MetadataGraphError> {
    drive(PruneBatchOperation::new(context.node_scope()), context).await
}

/// Queues and runs the prunes for deleted graphs.
pub async fn process_graph_tombstones(
    context: &DriverContext,
    tombstones: impl IntoIterator<Item = GraphLifecycleRecord>,
) -> TombstoneProcessingResult {
    drive(TombstonesOperation::new(tombstones), context)
        .await
        .unwrap_or_default()
}

/// Whether any graph prune job is queued.
pub async fn prune_jobs_exist(context: &DriverContext) -> Result<bool, MetadataGraphError> {
    let due = drive(jobs_queued(), context).await?;
    Ok(!due.jobs.is_empty())
}

/// The RO-Crate JSON-LD of one graph, read from this node's graph store.
pub async fn export_rocrate_jsonld(
    context: &DriverContext,
    graph_iri: String,
) -> Result<String, MetadataError> {
    let export = MetadataEffect::ExportRoCrate { graph_iri };
    match send_metadata_effect(context, export).await {
        Event::Metadata(MetadataEvent::RoCrateExportResult { jsonld, .. }) => Ok(jsonld),
        Event::Metadata(MetadataEvent::Error { error, .. }) => Err(error),
        other => Err(MetadataError::Backend(format!(
            "unexpected metadata export event: {}",
            other.label()
        ))),
    }
}

/// A storage that forwards every effect to `real`, except writes and deletes that touch
/// `key_space`, which it refuses as a failed write.
pub fn refusing(real: StorageHandle, key_space: &'static str) -> StorageHandle {
    refusing_when(real, move |effect| match effect {
        StorageEffect::Write {
            key_space: space, ..
        }
        | StorageEffect::Delete {
            key_space: space, ..
        } => *space == key_space,
        StorageEffect::BatchWrite { writes, .. } => {
            writes.iter().any(|(space, ..)| *space == key_space)
        }
        StorageEffect::BatchDelete { deletes, .. } => {
            deletes.iter().any(|(space, _)| *space == key_space)
        }
        _ => false,
    })
}

/// A storage that forwards every effect to `real`, except the ones `refuse` picks, which it
/// answers as a failed write.
pub fn refusing_when(
    real: StorageHandle,
    refuse: impl Fn(&StorageEffect) -> bool + Clone + Send + 'static,
) -> StorageHandle {
    let (handle, receivers) = StorageHandle::new();
    for receiver in [receivers.foreground, receivers.bulk] {
        let (real, refuse) = (real.clone(), refuse.clone());
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("proxy runtime builds");
            while let Ok((effect, response, ..)) = receiver.recv() {
                if refuse(&effect) {
                    let error = StorageError::WriteError("refused by the test".to_string());
                    response.send(StorageEvent::Error { error });
                    continue;
                }
                let Event::Storage(event) = runtime.block_on(real.send_storage_effect(effect))
                else {
                    panic!("storage answers with storage events");
                };
                response.send(event);
            }
        });
    }
    handle
}
