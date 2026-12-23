//! Tests graph prune jobs: queueing on deletion, index row pruning and corrupt jobs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::metadata::registry_cache::{Registry, RegistryReadOperation};
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::keyspaces::PRUNE_JOB_KEYSPACE;
use aruna_core::storage_entries::{graph_lifecycle_entry, registry_write_entries};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::metadata::{
    process_graph_tombstones, process_prune_batch, prune_jobs_exist, refusing,
};
use byteview::ByteView;
use tempfile::tempdir;

use crate::tests::metadata::storage_key_exists;
use aruna_runner::testing::write_entries;

fn lifecycle(graph_iri: &str) -> GraphLifecycleRecord {
    GraphLifecycleRecord::deleted(
        graph_iri.to_string(),
        RealmId::from_bytes([7u8; 32]),
        Ulid::from_parts(7, 1),
        Ulid::from_parts(7, 2),
        1,
    )
}

fn registry_record(group_id: Ulid, path: &str) -> MetadataRegistryRecord {
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let document_id = Ulid::generate();
    MetadataRegistryRecord {
        realm_id,
        group_id,
        document_id,
        document_path: path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm_id,
            group_id,
            path,
            document_id,
        ),
        placement: PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: Ulid::nil(),
        last_event_id: Ulid::nil(),
    }
}

async fn index_row_exists(storage: &StorageHandle, key: ByteView) -> bool {
    match storage
        .send_storage_effect(StorageEffect::Read {
            key_space: aruna_core::keyspaces::IRI_INDEX_KEYSPACE,
            key,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value.is_some(),
        other => panic!("unexpected storage event: {other:?}"),
    }
}

async fn read_jobs(storage: &StorageHandle) -> Vec<GraphPruneRecord> {
    match storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: PRUNE_JOB_KEYSPACE,
            prefix: None,
            start: None,
            limit: 16,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values
            .into_iter()
            .map(|(_, value)| postcard::from_bytes(&value).expect("job decodes"))
            .collect(),
        other => panic!("unexpected storage event: {other:?}"),
    }
}

fn storage_context(storage: &StorageHandle) -> DriverContext {
    aruna_runner::testing::test_context(storage.clone())
}

fn pruned_batch(graph_iri: String) -> PruneBatchOperation {
    let mut batch = PruneBatchOperation::new(NodeScope {
        node: None,
        has_blob: false,
        has_tasks: true,
    });
    let job = GraphPruneRecord::new(graph_iri.clone(), 5);
    batch.current = Some((graph_iri, vec![(vec![1], job)]));
    batch.now_ms = 5;
    batch.stage = BatchStage::Prune;
    batch
}

fn pruned() -> IoResult {
    IoResult::Child(aruna_core::calls::ChildOutcome::new(
        Ok::<_, MetadataError>(true),
    ))
}

// A pruned dataset queues a change for its links, then arms the link drain.
#[test]
fn deletion_queues_links() {
    let document_id = Ulid::from_parts(9, 9);
    let mut batch = pruned_batch(MetadataRegistryRecord::graph_iri_for(document_id));
    let change = link_change_entry(document_id, 5);
    let write = outside_call(IoCall::Write(vec![change]));
    assert_eq!(batch.next(pruned()), Ok(Next::Call(write)));
    let written = Ok::<_, IoError>(IoResult::Done);
    let written = IoResult::Child(aruna_core::calls::ChildOutcome::new(written));
    let drain = IoCall::from(schedule_drain(Duration::ZERO));
    assert_eq!(batch.next(written), Ok(Next::Call(drain)));
}

// A graph that names no dataset queues no change.
#[test]
fn foreign_graph_ignored() {
    let mut batch = pruned_batch("urn:other".to_string());
    let job = GraphPruneRecord::new("urn:other".to_string(), 5);
    let settled = settled_prune(&[1], &job, None, 5).unwrap();
    let settle = SettleRowsOperation::new(vec![settled]);
    assert_eq!(batch.next(pruned()), Ok(Next::Call(settle.into_call())));
}

// A row written again under the job's key while its graph was pruned stays, whether the prune
// ended or failed.
#[tokio::test]
async fn replaced_job_stays() {
    let storage = MemoryStorage::open();
    let read = GraphPruneRecord::new("urn:other".to_string(), 5);
    let newer = GraphPruneRecord {
        attempts: 3,
        ..read.clone()
    };
    let entry = graph_prune_entry(&newer).unwrap();
    let key = entry.1.clone();
    write_entries(&storage, vec![entry]).await;
    for error in [None, Some("down")] {
        let settled = settled_prune(&key, &read, error, 7).unwrap();
        let settle = SettleRowsOperation::new(vec![settled]);
        drive(settle, &storage_context(&storage)).await.unwrap();
        assert_eq!(read_jobs(&storage).await, vec![newer.clone()]);
    }
}

#[tokio::test]
async fn lifecycle_tombstone_processing() {
    let metadata_dir = tempdir().expect("metadata dir");
    let storage = MemoryStorage::open();
    let node_id = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        node_id,
        None,
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .expect("metadata handle opens");
    storage.install_metadata_indexes(metadata_dir.path());
    let context = DriverContext {
        storage_handle: storage.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: Some(graph_handle.clone()),
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let record = registry_record(Ulid::from_parts(8, 1), "docs/tombstoned");
    write_entries(
        &storage,
        registry_write_entries(&record).expect("registry entries"),
    )
    .await;
    graph_handle.expire_caches();
    let in_group = |registry: Registry| -> Vec<_> {
        let in_group = registry
            .iter()
            .filter(|row| row.group_id == record.group_id);
        in_group.cloned().collect()
    };
    let stale = drive(RegistryReadOperation::new(), &context)
        .await
        .expect("registry cache fills");
    assert_eq!(in_group(stale), vec![record.clone()]);
    let tombstone = GraphLifecycleRecord::deleted(
        record.graph_iri.clone(),
        record.realm_id,
        record.group_id,
        record.document_id,
        2,
    );
    write_entries(
        &storage,
        vec![graph_lifecycle_entry(&tombstone).expect("lifecycle entry")],
    )
    .await;

    let processed = process_graph_tombstones(&context, vec![tombstone.clone()]).await;

    assert_eq!(processed.enqueued, 1);
    let listed = drive(RegistryReadOperation::new(), &context)
        .await
        .expect("registry cache reads");
    assert!(in_group(listed).is_empty());
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].graph_iri, record.graph_iri);
}

#[tokio::test]
async fn prunes_index_rows() {
    // Deleting a document drops its IRI reference index rows.
    let metadata_dir = tempdir().expect("metadata dir");
    let storage = MemoryStorage::open();
    let node_id = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        node_id,
        None,
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .expect("metadata handle opens");
    storage.install_metadata_indexes(metadata_dir.path());
    let context = DriverContext {
        storage_handle: storage.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: Some(graph_handle),
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let record = registry_record(Ulid::from_parts(9, 1), "docs/deleted");
    let index_key = aruna_core::storage_entries::iri_reference_key(
        "https://schema.org/conformsTo",
        "https://example.test/profile",
        record.document_id,
    );
    let list_key = aruna_core::structs::storage::data::link::document_key(
        record.document_id,
        &0u32.to_be_bytes(),
    );
    let list = ByteView::from(index_key[..64].to_vec());
    write_entries(
        &storage,
        vec![
            (
                aruna_core::keyspaces::IRI_INDEX_KEYSPACE,
                index_key.clone(),
                ByteView::from(vec![1u8]),
            ),
            (
                aruna_core::keyspaces::DOCUMENT_IRI_KEYSPACE,
                ByteView::from(list_key),
                list,
            ),
        ],
    )
    .await;
    let tombstone = GraphLifecycleRecord::deleted(
        record.graph_iri.clone(),
        record.realm_id,
        record.group_id,
        record.document_id,
        2,
    );

    process_graph_tombstones(&context, vec![tombstone]).await;

    assert!(!index_row_exists(&storage, index_key).await);
}

/// A store with the IRI index rows of one document and the tombstone that deletes it, on a
/// node with a graph handle, as `prunes_index_rows` sets it up.
async fn indexed_tombstone(
    storage: &StorageHandle,
    metadata_dir: &std::path::Path,
) -> (aruna_rdf_graph::GraphHandle, ByteView, GraphLifecycleRecord) {
    let node_id = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir,
        node_id,
        None,
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .expect("metadata handle opens");
    storage.install_metadata_indexes(metadata_dir);
    let record = registry_record(Ulid::from_parts(9, 2), "docs/refused");
    let index_key = aruna_core::storage_entries::iri_reference_key(
        "https://schema.org/conformsTo",
        "https://example.test/profile",
        record.document_id,
    );
    let list_key = aruna_core::structs::storage::data::link::document_key(
        record.document_id,
        &0u32.to_be_bytes(),
    );
    let list = ByteView::from(index_key[..64].to_vec());
    let index = aruna_core::keyspaces::IRI_INDEX_KEYSPACE;
    let document = aruna_core::keyspaces::DOCUMENT_IRI_KEYSPACE;
    let rows = vec![
        (index, index_key.clone(), ByteView::from(vec![1u8])),
        (document, ByteView::from(list_key), list),
    ];
    write_entries(storage, rows).await;
    let tombstone = GraphLifecycleRecord::deleted(
        record.graph_iri.clone(),
        record.realm_id,
        record.group_id,
        record.document_id,
        2,
    );
    (graph_handle, index_key, tombstone)
}

fn graph_context(
    storage: StorageHandle,
    graph_handle: aruna_rdf_graph::GraphHandle,
) -> DriverContext {
    DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: Some(graph_handle),
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    }
}

// A prune job that was not queued fails the run, after the index rows were still pruned, so
// a caller with a durable row runs it again.
#[tokio::test]
async fn failed_enqueue_errs() {
    let metadata_dir = tempdir().expect("metadata dir");
    let storage = MemoryStorage::open();
    let (graph, index_key, tombstone) = indexed_tombstone(&storage, metadata_dir.path()).await;
    let store = refusing(storage.clone(), PRUNE_JOB_KEYSPACE);

    let context = graph_context(store, graph);
    let run = drive(TombstonesOperation::new([tombstone]), &context);

    assert!(matches!(run.await, Err(MetadataGraphError::Storage(_))));
    assert!(read_jobs(&storage).await.is_empty());
    assert!(!index_row_exists(&storage, index_key).await);
}

// Index rows that could not be deleted fail the run; the queued prune job is kept.
#[tokio::test]
async fn failed_index_errs() {
    let metadata_dir = tempdir().expect("metadata dir");
    let storage = MemoryStorage::open();
    let (graph, index_key, tombstone) = indexed_tombstone(&storage, metadata_dir.path()).await;
    let store = refusing(storage.clone(), aruna_core::keyspaces::IRI_INDEX_KEYSPACE);

    let context = graph_context(store, graph);
    let run = drive(TombstonesOperation::new([tombstone]), &context);

    assert!(matches!(run.await, Err(MetadataGraphError::Metadata(_))));
    assert_eq!(read_jobs(&storage).await.len(), 1);
    assert!(index_row_exists(&storage, index_key).await);
}

#[tokio::test]
async fn job_dropped_when() {
    let storage = MemoryStorage::open();
    let job = GraphPruneRecord::new("urn:graph:not-deleted".to_string(), 1);
    write_entries(&storage, vec![graph_prune_entry(&job).expect("job entry")]).await;
    let context = DriverContext {
        storage_handle: storage.clone(),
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

    let result = process_prune_batch(&context).await.expect("queue drains");

    assert_eq!(result.processed, 0);
    assert!(read_jobs(&storage).await.is_empty());
}

#[tokio::test]
async fn corrupt_prune_job() {
    let storage = MemoryStorage::open();
    let corrupt_key = vec![0];
    write_entries(
        &storage,
        vec![(
            PRUNE_JOB_KEYSPACE,
            ByteView::from(corrupt_key.clone()),
            ByteView::from(vec![1, 2, 3]),
        )],
    )
    .await;
    let context = DriverContext {
        storage_handle: storage.clone(),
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

    let result = process_prune_batch(&context)
        .await
        .expect("corrupt-only drain succeeds");

    assert_eq!(result.processed, 0);
    assert!(!result.has_more_due);
    assert!(!storage_key_exists(&storage, PRUNE_JOB_KEYSPACE, corrupt_key).await);
}

#[tokio::test]
async fn existence_deletes_corrupt() {
    let storage = MemoryStorage::open();
    let corrupt_key = vec![0];
    let valid_job = GraphPruneRecord::new("urn:graph:valid".to_string(), 1);
    write_entries(
        &storage,
        vec![
            (
                PRUNE_JOB_KEYSPACE,
                ByteView::from(corrupt_key.clone()),
                ByteView::from(vec![1, 2, 3]),
            ),
            graph_prune_entry(&valid_job).expect("job entry"),
        ],
    )
    .await;

    assert!(prune_jobs_exist(&storage_context(&storage)).await.unwrap());
    assert!(!storage_key_exists(&storage, PRUNE_JOB_KEYSPACE, corrupt_key).await);
}

#[tokio::test]
async fn missing_handle_reschedules() {
    let storage = MemoryStorage::open();
    let graph_iri = "urn:graph:deleted";
    let job = GraphPruneRecord::new(graph_iri.to_string(), 1);
    write_entries(
        &storage,
        vec![
            graph_lifecycle_entry(&lifecycle(graph_iri)).expect("lifecycle entry"),
            graph_prune_entry(&job).expect("job entry"),
        ],
    )
    .await;
    let context = DriverContext {
        storage_handle: storage.clone(),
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

    let result = process_prune_batch(&context)
        .await
        .expect("queue reschedules");

    assert_eq!(result.processed, 1);
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].graph_iri, graph_iri);
    assert_eq!(jobs[0].attempts, 1);
    assert_eq!(
        jobs[0].last_error.as_deref(),
        Some("metadata handle missing")
    );
    assert!(jobs[0].due_at_ms > job.due_at_ms);
}

#[tokio::test]
async fn existence_reflects_queue() {
    let storage = MemoryStorage::open();

    assert!(!prune_jobs_exist(&storage_context(&storage)).await.unwrap());
    let job = GraphPruneRecord::new("urn:graph:queued".to_string(), 1);
    write_entries(&storage, vec![graph_prune_entry(&job).expect("job entry")]).await;

    assert!(prune_jobs_exist(&storage_context(&storage)).await.unwrap());
}
