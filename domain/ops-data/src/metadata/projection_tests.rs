//! Projects events, drains markers and restores the projection timer on stored rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::handle::Handle;
use aruna_core::keyspaces::DOCUMENT_JOB_KEYSPACE;
use aruna_core::metadata::{
    MaterializationState, MetadataBatchSource, MetadataEventPayload, MetadataLifecycleRecord,
};
use aruna_core::plugin_runs::{JOURNAL_ROW, PENDING_ROW};
use aruna_core::storage_entries::{
    commit_message_entry, create_event_entry, lifecycle_revision_change,
    materialization_status_entry, pending_projection_entry, pending_projection_key,
    registry_index_entries, registry_write_entries, shard_revision_entry, shard_revision_read,
    shard_revision_value,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::persistent_id::PersistentIdRevision;
use aruna_core::structs::placement::record::{PlacementRef, PlacementStrategy};
use aruna_core::structs::storage::metadata_registry::MetadataAuditRecord;
use aruna_core::task::TaskKey;
use aruna_core::testing::batch_payload;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{read_value, run_between, scan_prefix, test_context, write_entries};
use aruna_scheduler::{InboundTaskHandler, TaskHandle};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::mpsc;

async fn project_create_events(
    context: &DriverContext,
    events: Vec<MetadataEventRecord>,
    local_node_id: Option<NodeId>,
) -> Result<usize, MetadataProjectionError> {
    let project = ProjectEventsOperation::new(events, local_node_id);
    drive(project, context).await
}

async fn drain_projection_queue(
    context: &DriverContext,
) -> Result<PendingProjectionResult, MetadataProjectionError> {
    let local_node = context.net_handle.as_ref().map(|net| net.node_id());
    drive(DrainProjectionOperation::new(local_node), context).await
}

async fn transactional_projection_write(
    context: &DriverContext,
    writes: Vec<(&'static str, ByteView, ByteView)>,
    graph_iris: BTreeSet<String>,
    fence: &WriteFence,
) -> Result<(), MetadataProjectionError> {
    let commit = ProjectionCommitOperation {
        deletes: Vec::new(),
        writes,
        graphs: (graph_iris.into_iter())
            .map(|graph_iri| (graph_iri, None))
            .collect(),
        held: Vec::new(),
        fence: fence.clone(),
    };
    drive(commit, context).await
}

async fn project_create_event(
    context: &DriverContext,
    event: MetadataEventRecord,
    local_node_id: Option<NodeId>,
) -> Result<(), MetadataProjectionError> {
    project_create_events(context, vec![event], local_node_id)
        .await
        .map(|_| ())
}

struct RecordingTaskHandler {
    seen: mpsc::Sender<TaskKey>,
}

#[async_trait]
impl InboundTaskHandler for RecordingTaskHandler {
    async fn handle_timer(&self, key: TaskKey) {
        let _ = self.seen.send(key).await;
    }
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn create_event() -> MetadataEventRecord {
    let realm_id = RealmId::from_bytes([3u8; 32]);
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let event_id = Ulid::generate();
    let document_path = "datasets/outbox-lifecycle";
    let record = MetadataRegistryRecord {
        realm_id,
        group_id,
        document_id,
        document_path: document_path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm_id,
            group_id,
            document_path,
            document_id,
        ),
        placement: PlacementRef::NIL,
        holder_node_ids: vec![node(2)],
        created_at_ms: 1_000,
        updated_at_ms: 1_000,
        establishing_event_id: event_id,
        last_event_id: event_id,
    };
    MetadataEventRecord {
        event_id,
        record,
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        node_id: node(1),
        payload: MetadataEventPayload::Scaffold {
            name: "Lifecycle Outbox".to_string(),
            description: "Projector outbox envelope".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
        occurred_at_ms: 1_000,
    }
}

// Stands in for the create operation: stamps the bucket its origin would
// have chosen from the buckets it holds.
fn stamped(mut event: MetadataEventRecord, config: &RealmConfigDocument) -> MetadataEventRecord {
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: event.record.document_id,
    };
    let context = aruna_core::placement::resolver::PlacementResolutionContext {
        group_id: Some(event.record.group_id),
        metadata_path: Some(event.record.document_path.as_str()),
    };
    let (strategy, _) =
        aruna_core::placement::resolver::strategy_for_target(config, &target, context)
            .expect("strategy resolves");
    event.record.placement = aruna_core::placement::choose_origin_bucket(
        config,
        strategy,
        event.node_id,
        &aruna_core::placement::resolver::subject_bytes(&target),
    )
    .expect("origin holds a bucket");
    event
}

fn realm_config(realm_id: RealmId, nodes: &[NodeId]) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.seed_default_placement();
    for node in nodes {
        config.ensure_node(*node, RealmNodeKind::Server);
    }
    config
}

async fn store_realm_config(storage: &StorageHandle, config: &RealmConfigDocument) {
    let target = DocumentTarget::RealmConfig {
        realm_id: config.realm_id,
    };
    let bytes = postcard::to_allocvec(config).expect("realm config serializes");
    match storage
        .send_effect(aruna_ops_identity::document_repository::write_effect(
            &target, bytes, None,
        ))
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected storage event: {other:?}"),
    }
}

/// A realm whose buckets are activated at generation one, so a projection
/// resolves a generation and takes the bucket's fence.
fn activated_config(realm_id: RealmId, nodes: &[NodeId]) -> RealmConfigDocument {
    let mut config = realm_config(realm_id, nodes);
    config.snapshot_candidate_map();
    config
}

async fn outbox_rows(storage: &StorageHandle) -> Vec<DocumentOutboxRecord> {
    match storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE,
            prefix: None,
            start: None,
            limit: 64,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values
            .into_iter()
            .map(|(_, value)| postcard::from_bytes(&value).expect("outbox row decodes"))
            .collect(),
        other => panic!("unexpected storage event: {other:?}"),
    }
}

// A later change of the document `created` made, which closes it to the public.
fn private_change(created: &MetadataEventRecord) -> MetadataEventRecord {
    let event_id = Ulid::from_parts(created.event_id.timestamp_ms() + 1, 7);
    MetadataEventRecord {
        event_id,
        record: MetadataRegistryRecord {
            public: false,
            updated_at_ms: 2_000,
            last_event_id: event_id,
            ..created.record.clone()
        },
        payload: batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: "{}".to_string(),
        }),
        occurred_at_ms: 2_000,
        ..created.clone()
    }
}

// The entry travels on its own topic, so a newer one can be there before any event of its
// document. An older event leaves it as it is, also one with other holders. Only another list in an
// event of the same age counts, and once.
#[tokio::test]
async fn newer_entry_stays() {
    let created = create_event();
    let newer = private_change(&created).record;
    let storage = MemoryStorage::open();
    write_entries(&storage, registry_write_entries(&newer).unwrap()).await;
    let context = test_context(storage.clone());
    let stored = async || {
        let key = metadata_document_key(newer.document_id).to_vec();
        let stored = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, key).await;
        decode::<MetadataRegistryRecord>(&stored.expect("the record")).unwrap()
    };
    project_create_event(&context, created.clone(), None)
        .await
        .unwrap();
    assert_eq!(stored().await, newer);

    let project = async |event: &MetadataEventRecord| {
        project_create_events(&context, vec![event.clone()], None).await
    };
    let mut moved = created.clone();
    moved.record.holder_node_ids = vec![node(4)];
    for _ in 0..2 {
        assert_eq!(project(&moved).await, Ok(0));
        assert_eq!(stored().await, newer);
    }

    let mut same = private_change(&created);
    assert_eq!(project(&same).await, Ok(1));
    assert_eq!(stored().await, newer);
    same.record.holder_node_ids = vec![node(4)];
    for projected in [1, 0] {
        assert_eq!(project(&same).await, Ok(projected));
        assert_eq!(stored().await, same.record);
    }
}

// A projection that read the registry before a newer event was projected never puts the older
// record or its status back.
#[tokio::test]
async fn newer_event_stays() {
    let created = create_event();
    let mut updated = created.clone();
    updated.event_id = Ulid::from_parts(created.event_id.timestamp_ms() + 1, 7);
    updated.record.last_event_id = updated.event_id;
    updated.record.updated_at_ms = 2_000;
    let document_id = created.record.document_id;
    for at in 0.. {
        let storage = MemoryStorage::open();
        let context = test_context(storage.clone());
        let older = project_create_event(&context, created.clone(), None);
        let newer = async {
            let newer = project_create_event(&context, updated.clone(), None).await;
            newer.expect("the newer event is projected");
        };
        let Some(older) = run_between(&storage, at, older, newer).await else {
            assert!(at > 0, "the projection reads rows");
            return;
        };
        older.expect("the older event is projected or skipped");
        let key = metadata_document_key(document_id).to_vec();
        let stored = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, key).await;
        let record: MetadataRegistryRecord = decode(&stored.expect("the record")).unwrap();
        assert_eq!(record.last_event_id, updated.event_id, "at call {at}");
        let key = materialization_status_key(document_id).to_vec();
        let status = read_value(&storage, MATERIALIZATION_STATUS_KEYSPACE, key).await;
        let status: MaterializationStatusRecord = decode(&status.expect("a status")).unwrap();
        assert_eq!(status.event_id, updated.event_id, "at call {at}");
    }
}

#[tokio::test]
async fn projection_takes_fence() {
    // An admitted projection stamps the generation it resolved at onto
    // every outbox row it commits.
    let storage = MemoryStorage::open();
    let mut event = create_event();
    event.node_id = node(1);
    let config = activated_config(event.record.realm_id, &[node(1), node(2), node(3)]);
    let event = stamped(event, &config);
    store_realm_config(&storage, &config).await;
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

    project_create_events(&context, vec![event.clone()], Some(event.node_id))
        .await
        .expect("projection succeeds");
    let rows = outbox_rows(&storage).await;
    assert!(!rows.is_empty(), "an admitted projection publishes");
    for row in rows {
        assert_eq!(row.generation, 1, "row for {:?}", row.placement);
    }
}

#[tokio::test]
async fn fence_rejects_create() {
    // The departing holder closed generation one: the projection must not
    // commit a row the drained bucket can no longer publish.
    let storage = MemoryStorage::open();
    let mut event = create_event();
    event.node_id = node(1);
    let config = activated_config(event.record.realm_id, &[node(1), node(2), node(3)]);
    let event = stamped(event, &config);
    store_realm_config(&storage, &config).await;
    aruna_runner::driver::drive(
        aruna_ops_identity::placement::process_transitions::CloseFenceOperation::new(
            event.record.realm_id,
            event.record.placement,
            1,
        ),
        &DriverContext::storage_only(storage.clone()),
    )
    .await
    .expect("the departing holder closes the fence");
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

    let error = project_create_events(&context, vec![event.clone()], Some(event.node_id))
        .await
        .expect_err("the fenced projection is rejected");
    assert!(
        matches!(error, MetadataProjectionError::PlacementFenced),
        "unexpected error: {error:?}"
    );
    assert!(
        outbox_rows(&storage).await.is_empty(),
        "a fenced projection commits nothing"
    );
}

#[tokio::test]
async fn deferred_mint_retries() {
    // A locally authored create whose shard has no live holder must keep its
    // pending marker so a later placement change still mints the genesis.
    let storage = MemoryStorage::open();
    let mut event = create_event();
    event.node_id = node(1);
    let live = realm_config(event.record.realm_id, &[node(1), node(2), node(3)]);
    let event = stamped(event, &live);
    let mut holderless = live.clone();
    holderless.nodes.clear();
    store_realm_config(&storage, &holderless).await;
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
    let marker_key = pending_projection_key(event.record.document_id, event.event_id);

    let projected = project_create_events(&context, vec![event.clone()], Some(event.node_id))
        .await
        .expect("projection succeeds");
    assert_eq!(projected, 1);
    assert!(pending_marker_exists(&storage, marker_key.to_vec()).await);

    store_realm_config(&storage, &live).await;
    let projected = project_create_events(&context, vec![event.clone()], Some(event.node_id))
        .await
        .expect("retry projection succeeds");

    assert_eq!(projected, 1);
    assert!(!pending_marker_exists(&storage, marker_key.to_vec()).await);
}

async fn pending_marker_exists(storage: &StorageHandle, key: Vec<u8>) -> bool {
    match storage
        .send_storage_effect(StorageEffect::Read {
            key_space: PENDING_PROJECTION_KEYSPACE,
            key: ByteView::from(key),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value.is_some(),
        other => panic!("unexpected storage event: {other:?}"),
    }
}

#[tokio::test]
async fn tombstone_blocks_projection() {
    let storage = MemoryStorage::open();
    let event = create_event();
    let tombstone = GraphLifecycleRecord::deleted(
        event.record.graph_iri.clone(),
        event.record.realm_id,
        event.record.group_id,
        event.record.document_id,
        2,
    );
    write_entries(
        &storage,
        vec![
            aruna_core::storage_entries::graph_lifecycle_entry(&tombstone)
                .expect("tombstone serializes"),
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

    let result = transactional_projection_write(
        &context,
        aruna_core::storage_entries::registry_write_entries(&event.record)
            .expect("registry writes serialize"),
        BTreeSet::from([event.record.graph_iri.clone()]),
        &Default::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(MetadataProjectionError::Storage(
            StorageError::TransactionConflict
        ))
    ));
    assert!(matches!(
        storage
            .send_storage_effect(StorageEffect::Read {
                key_space: aruna_core::keyspaces::METADATA_INDEX_KEYSPACE,
                key: aruna_core::storage_entries::metadata_registry_key(
                    event.record.group_id,
                    event.record.document_id,
                ),
                txn_id: None,
            })
            .await,
        Event::Storage(StorageEvent::ReadResult { value: None, .. })
    ));
}

#[tokio::test]
async fn malformed_marker_deleted() {
    let storage = MemoryStorage::open();
    let corrupt_key = b"short".to_vec();
    write_entries(
        &storage,
        vec![(
            PENDING_PROJECTION_KEYSPACE,
            ByteView::from(corrupt_key.clone()),
            ByteView::from(Vec::new()),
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

    let result = drain_projection_queue(&context)
        .await
        .expect("projection drain succeeds");

    assert_eq!(result.markers_examined, 0);
    assert_eq!(result.projected, 0);
    assert!(!result.has_more);
    assert!(!pending_marker_exists(&storage, corrupt_key).await);
}

#[tokio::test]
async fn malformed_before_valid() {
    let storage = MemoryStorage::open();
    let corrupt_key = b"short".to_vec();
    let event = create_event();
    let valid_key = pending_projection_key(event.record.document_id, event.event_id);
    write_entries(
        &storage,
        vec![
            (
                PENDING_PROJECTION_KEYSPACE,
                ByteView::from(corrupt_key.clone()),
                ByteView::from(Vec::new()),
            ),
            create_event_entry(&event).expect("event log entry"),
            (
                PENDING_PROJECTION_KEYSPACE,
                valid_key.clone(),
                ByteView::from(Vec::new()),
            ),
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

    let result = drain_projection_queue(&context)
        .await
        .expect("projection drain succeeds");

    assert_eq!(result.markers_examined, 1);
    assert_eq!(result.projected, 1);
    assert!(!pending_marker_exists(&storage, corrupt_key).await);
    assert!(!pending_marker_exists(&storage, valid_key.to_vec()).await);
}

#[tokio::test]
async fn orphan_pending_marker() {
    let storage = MemoryStorage::open();
    let document_id = Ulid::from_bytes([21u8; 16]);
    let event_id = Ulid::from_parts(21, 1);
    let marker_key = pending_projection_key(document_id, event_id);
    write_entries(
        &storage,
        vec![(
            PENDING_PROJECTION_KEYSPACE,
            marker_key.clone(),
            ByteView::from(Vec::new()),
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

    let result = drain_projection_queue(&context)
        .await
        .expect("projection drain succeeds");

    assert_eq!(result.markers_examined, 0);
    assert_eq!(result.projected, 0);
    assert!(!pending_marker_exists(&storage, marker_key.to_vec()).await);
}

#[tokio::test]
async fn timer_for_marker() {
    let storage = MemoryStorage::open();
    let event = create_event();
    write_entries(
        &storage,
        vec![
            create_event_entry(&event).expect("event log entry"),
            (
                PENDING_PROJECTION_KEYSPACE,
                pending_projection_key(event.record.document_id, event.event_id),
                ByteView::from(Vec::new()),
            ),
        ],
    )
    .await;
    let task_handle = TaskHandle::new();
    let (seen_tx, mut seen_rx) = mpsc::channel(1);
    task_handle
        .set_inbound_handler(Arc::new(RecordingTaskHandler { seen: seen_tx }))
        .await;

    let mut context = aruna_runner::testing::test_context(storage.clone());
    context.task_handle = Some(task_handle.clone());
    drive(ProjectionTimerOperation::new(), &context)
        .await
        .expect("timer restores");

    let restored_key = tokio::time::timeout(Duration::from_secs(1), seen_rx.recv())
        .await
        .expect("restored projection timer should fire")
        .expect("recording handler should receive timer key");
    assert_eq!(restored_key, TaskKey::DrainProjectionQueue);
}

#[test]
fn origin_holders_frozen() {
    let mut event = create_event();
    event.node_id = node(1);
    event.record.holder_node_ids = vec![node(1)];
    let config = realm_config(event.record.realm_id, &[node(1), node(2), node(3), node(4)]);
    let event = stamped(event, &config);

    let expanded = expand_event_holders(event.clone());

    assert_eq!(expanded.record.holder_node_ids, vec![node(1)]);
    assert!(expanded.record.holder_node_ids.contains(&event.node_id));
    assert_eq!(expanded.record.last_event_id, event.event_id);
}

// The origin's outbox record rides the bucket stored on the record, and its
// peers are that bucket's live holders.
#[tokio::test]
async fn outbox_rides_stored() {
    let storage = MemoryStorage::open();
    let event = create_event();
    let config = realm_config(event.record.realm_id, &[event.node_id, node(2), node(3)]);
    let event = stamped(event, &config);
    write_entries(
        &storage,
        vec![(
            aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            ByteView::from(*event.record.realm_id.as_bytes()),
            ByteView::from(postcard::to_allocvec(&config).expect("config serializes")),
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

    project_create_event(&context, event.clone(), Some(event.node_id))
        .await
        .expect("projection succeeds");

    let expected_holders = resolve_shard_holders(&config, &event.record.placement);

    let records = match storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE,
            prefix: None,
            start: None,
            limit: 4,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values
            .iter()
            .map(|(_, value)| {
                postcard::from_bytes::<DocumentOutboxRecord>(value.as_ref())
                    .expect("outbox record decodes")
            })
            .collect::<Vec<_>>(),
        other => panic!("expected outbox iter result, got {other:?}"),
    };
    // One event tells the holders everything about a create.
    assert_eq!(records.len(), 1);

    let outbox = records
        .iter()
        .find(|record| {
            matches!(
                record.target,
                DocumentTarget::MetadataDocumentLifecycle { .. }
            )
        })
        .expect("origin projection writes a lifecycle outbox record");
    assert_eq!(outbox.placement, event.record.placement);
    assert_eq!(outbox.peers, expected_holders);
    let DocumentOutboxEvent::Upsert { change, .. } = &outbox.event else {
        panic!("expected lifecycle upsert outbox event");
    };
    assert_eq!(change.placement, event.record.placement);
}

/// The persistent id the announced create brings along when `mapping` is stored beside it.
async fn announced_mapping(
    event: &MetadataEventRecord,
    mapping: &PersistentIdMapping,
) -> Option<PersistentIdMapping> {
    let storage = MemoryStorage::open();
    let config = realm_config(event.record.realm_id, &[event.node_id, node(2), node(3)]);
    let config_key = ByteView::from(*event.record.realm_id.as_bytes());
    let (space, key) = mapping_row(event.record.document_id);
    let rows = vec![
        (
            aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            config_key,
            ByteView::from(postcard::to_allocvec(&config).expect("config serializes")),
        ),
        (space, key, ByteView::from(mapping.to_bytes().unwrap())),
    ];
    write_entries(&storage, rows).await;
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
    let event = stamped(event.clone(), &config);
    project_create_event(&context, event.clone(), Some(event.node_id))
        .await
        .expect("projection succeeds");
    let rows = storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE,
            prefix: None,
            start: None,
            limit: 4,
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::IterResult { values, .. }) = rows else {
        panic!("expected outbox iter result, got {rows:?}");
    };
    let [(_, value)] = &values[..] else {
        panic!("a create is one event: {}", values.len());
    };
    let outbox: DocumentOutboxRecord = postcard::from_bytes(value).unwrap();
    let DocumentOutboxEvent::Upsert { bytes, .. } = outbox.event else {
        panic!("expected lifecycle upsert outbox event");
    };
    let lifecycle: MetadataLifecycleRecord = postcard::from_bytes(&bytes).unwrap();
    assert!(
        lifecycle
            .upsert()
            .is_some_and(MetadataEventRecord::is_create)
    );
    lifecycle.mapping().cloned()
}

// A node that comes back to a shard still has the graph of the entry it moved aside, so an update
// that opens the document waits for its own graph; without such an entry there is no old graph.
#[tokio::test]
async fn update_minds_aside() {
    for aside in [true, false] {
        let storage = MemoryStorage::open();
        let mut event = create_event();
        event.record.placement = PlacementRef {
            strategy_id: Ulid::from_parts(9, 9),
            shard: 4,
        };
        let mut left = event.record.clone();
        left.public = false;
        event.event_id = Ulid::from_parts(event.event_id.timestamp_ms() + 1, 1);
        event.record.last_event_id = event.event_id;
        event.record.updated_at_ms += 1;
        event.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: "{}".to_string(),
        });
        assert!(!event.is_create());
        let key = left_record_key(&left.placement, left.document_id);
        let value = ByteView::from(postcard::to_allocvec(&left).unwrap());
        if aside {
            write_entries(&storage, vec![(LEFT_RECORD_KEYSPACE, key, value)]).await;
        }
        let context = test_context(storage.clone());
        project_create_event(&context, event.clone(), Some(node(2)))
            .await
            .expect("projection succeeds");
        let row = metadata_document_key(event.record.document_id).to_vec();
        let row = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, row).await;
        let row: MetadataRegistryRecord = postcard::from_bytes(&row.expect("a row")).unwrap();
        assert_eq!((row.public, row.last_event_id), (!aside, event.event_id));
    }
}

// An older event that comes while the entry is aside changes neither that entry nor its status.
#[tokio::test]
async fn older_keeps_aside() {
    for is_create in [true, false] {
        let storage = MemoryStorage::open();
        let mut older = create_event();
        older.record.placement = PlacementRef {
            strategy_id: Ulid::from_parts(9, 9),
            shard: 4,
        };
        let mut newer = older.clone();
        newer.event_id = Ulid::from_parts(older.event_id.timestamp_ms() + 2, 2);
        newer.record.last_event_id = newer.event_id;
        newer.record.updated_at_ms += 2;
        (newer.record.public, newer.record.document_path) = (false, "datasets/new".to_string());
        if !is_create {
            older.payload = MetadataEventPayload::Checkpoint { snapshot: None };
        }
        let left = left_record_key(&newer.record.placement, newer.record.document_id);
        let value = ByteView::from(postcard::to_allocvec(&newer.record).unwrap());
        let mut status = MaterializationStatusRecord::pending(&newer, 1);
        status.state = MaterializationState::Materialized;
        let rows = vec![
            (LEFT_RECORD_KEYSPACE, left.clone(), value.clone()),
            materialization_status_entry(&status).unwrap(),
        ];
        write_entries(&storage, rows).await;
        let context = test_context(storage.clone());
        project_create_event(&context, older.clone(), Some(node(2)))
            .await
            .expect("projection succeeds");
        let row = metadata_document_key(older.record.document_id).to_vec();
        let entered = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, row).await;
        let entered = entered.map(|row| postcard::from_bytes(&row).unwrap());
        assert!(entered.is_none_or(|entered: MetadataRegistryRecord| entered == newer.record));
        let key = materialization_status_key(older.record.document_id).to_vec();
        let stored = read_value(&storage, MATERIALIZATION_STATUS_KEYSPACE, key).await;
        let stored: MaterializationStatusRecord = postcard::from_bytes(&stored.unwrap()).unwrap();
        assert_eq!(stored, status, "a create: {is_create}");
    }
}

// A late old edit is queued once, wherever the node stops: its marker goes with the commit that
// queues its job. A second time it would close a document that was opened since.
#[tokio::test]
async fn marker_goes_along() {
    let mut edit = create_event();
    let newest = edit.event_id;
    edit.event_id = Ulid::from_parts(newest.timestamp_ms() - 1, 1);
    edit.record.public = false;
    edit.payload = MetadataEventPayload::Checkpoint {
        snapshot: Some(Box::new(craqle::GraphReplicaSnapshot {
            graph: craqle::GraphId::new(&edit.record.graph_iri),
            clock: craqle::VectorClock::default(),
            quads: Vec::new(),
        })),
    };
    assert!(edit.restates());
    let mut status = MaterializationStatusRecord::pending(&edit, 1);
    status.event_id = newest;
    let mut entry = edit.record.clone();
    entry.public = true;
    let count = async |storage: &StorageHandle, space| scan_prefix(storage, space, b"").await.len();
    for at in 0.. {
        let storage = MemoryStorage::open();
        let mut rows = registry_write_entries(&entry).unwrap();
        rows.push(materialization_status_entry(&status).unwrap());
        rows.push(create_event_entry(&edit).unwrap());
        rows.push(pending_projection_entry(&edit));
        write_entries(&storage, rows).await;
        let context = test_context(storage.clone());
        let project = project_create_event(&context, edit.clone(), Some(node(2)));
        let stop = async {
            let jobs = count(&storage, DOCUMENT_JOB_KEYSPACE).await;
            let markers = count(&storage, PENDING_PROJECTION_KEYSPACE).await;
            assert_eq!(jobs + markers, 1, "before call {at}");
        };
        if run_between(&storage, at, project, stop).await.is_none() {
            assert!(at > 3, "the projection makes too few calls");
            break;
        }
        assert_eq!(count(&storage, DOCUMENT_JOB_KEYSPACE).await, 1);
    }
}

// A document has one row in each index, whatever happened to it: an update takes the rows of the
// entry before it away in the same commit, also when both come in one batch.
#[tokio::test]
async fn update_moves_rows() {
    let create = create_event();
    let later = |by: u64, path: &str| {
        let mut event = create.clone();
        event.event_id = Ulid::from_parts(create.event_id.timestamp_ms() + by, 1);
        event.record.last_event_id = event.event_id;
        event.record.updated_at_ms += by;
        event.record.document_path = path.to_string();
        event.payload = MetadataEventPayload::Checkpoint { snapshot: None };
        event
    };
    let path = create.record.document_path.clone();
    let events = [create.clone(), later(1, "moved/away"), later(2, &path)];
    for size in 1..=events.len() {
        let storage = MemoryStorage::open();
        let context = test_context(storage.clone());
        for batch in events.chunks(size) {
            let project = ProjectEventsOperation::new(batch.to_vec(), Some(node(2)));
            drive(project, &context).await.expect("the batch projects");
        }
        let expected = registry_index_entries(&events[2].record);
        for (key_space, key, value) in expected {
            let page =
                aruna_storage::scan::iter_prefix_page(&storage, key_space, None, None, 10, None);
            let (rows, _) = page.await.expect("the index is read");
            assert_eq!(rows, vec![(key, value)], "{key_space} in batches of {size}");
        }
    }
}

// The holders refuse a create with the persistent id of another author, so only the author's
// own active one travels with it.
#[tokio::test]
async fn create_brings_mapping() {
    let event = create_event();
    let revision = |actor| PersistentIdRevision {
        event_id: event.event_id,
        actor,
        occurred_at_ms: 1,
    };
    let requested = PersistentIdMapping::requested(
        event.record.document_id,
        false,
        event.user_id,
        None,
        true,
        event.record.permission_path.clone(),
        revision(event.node_id),
    );
    assert_eq!(announced_mapping(&event, &requested).await, None);
    let mut own = requested.clone();
    assert!(own.activate(event.user_id, revision(event.node_id)));
    assert_eq!(announced_mapping(&event, &own).await, Some(own));
    let mut foreign = requested;
    assert!(foreign.activate(event.user_id, revision(node(2))));
    assert_eq!(announced_mapping(&event, &foreign).await, None);
}

/// Rows that arrived before the create event: none, its registry row, or the registry row
/// and the materialized status of a newer update.
#[derive(Clone, Copy, PartialEq)]
enum Before {
    Nothing,
    Registry,
    Update,
}

fn arrived_before(
    event: &MetadataEventRecord,
    before: Before,
) -> Vec<(&'static str, ByteView, ByteView)> {
    let mut record = event.record.clone();
    if before == Before::Update {
        record.last_event_id = Ulid::from_parts(event.event_id.timestamp_ms() + 1, 1);
        record.updated_at_ms += 1_000;
    }
    let mut rows = aruna_core::storage_entries::registry_write_entries(&record).unwrap();
    if before == Before::Update {
        let status = MaterializationStatusRecord {
            document_id: record.document_id,
            event_id: record.last_event_id,
            graph_iri: record.graph_iri.clone(),
            context_digest: None,
            dataset_digest: None,
            state: aruna_core::metadata::MaterializationState::Materialized,
            attempts: 1,
            failures: 0,
            last_error: None,
            updated_at_ms: record.updated_at_ms,
        };
        let entry = aruna_core::storage_entries::materialization_status_entry(&status);
        rows.push(entry.unwrap());
    }
    match before {
        Before::Nothing => Vec::new(),
        Before::Registry | Before::Update => rows,
    }
}

// A create is journaled once on an infrastructure node with the origin's anchor, also when
// its registry row or a newer update arrived first; devices journal nothing.
#[tokio::test]
async fn journals_first_projection() {
    let journaled = async |local: NodeId, kind: RealmNodeKind, before: Before| {
        journaled_aged(local, kind, before, 0, None).await
    };
    let holder = iroh::SecretKey::from_bytes(&[42u8; 32]).public();
    let (_, late) = journaled(holder, RealmNodeKind::Server, Before::Registry).await;
    assert_eq!(late.len(), 1);
    let (_, updated) = journaled(holder, RealmNodeKind::Server, Before::Update).await;
    assert_eq!(updated.len(), 1);
    let (event, rows) = journaled(holder, RealmNodeKind::Server, Before::Nothing).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].source,
        format!("dataset_created/{}", event.event_id)
    );
    assert_eq!(rows[0].anchor_ms, event.event_id.timestamp_ms());
    assert_eq!(rows[0].resource, event.record.document_id.to_string());
    let owner = UserId::local(Ulid::from_parts(4, 4), event.record.realm_id);
    let (_, none) = journaled(holder, RealmNodeKind::User { owner }, Before::Nothing).await;
    assert!(none.is_empty());
}

// A change is journaled once as an update, also as a merge older than the materialized
// status; a checkpoint journals nothing.
#[tokio::test]
async fn journals_projected_update() {
    let holder = iroh::SecretKey::from_bytes(&[42u8; 32]).public();
    let batch = MetadataEventPayload::ApplyBatch {
        batch: aruna_core::metadata::MetadataBatch {
            graph_iri: "urn:graph".to_string(),
            actor: [7u8; 32],
            counter: 1,
            base_clock: craqle::VectorClock::default(),
            ops: Vec::new(),
            timestamp_millis: 1,
        },
        authored: aruna_core::metadata::MetadataBatchSource::UpsertDataEntity {
            jsonld: "{}".to_string(),
        },
    };
    for before in [Before::Nothing, Before::Update] {
        let change = Some(batch.clone());
        let (event, rows) = journaled_aged(holder, RealmNodeKind::Server, before, 0, change).await;
        let [row] = rows.as_slice() else {
            panic!("expected one journal row, got {rows:?}");
        };
        let kind = aruna_core::plugin_runs::SourceKind::DatasetUpdated;
        assert_eq!(row.kind, kind);
        assert_eq!(row.source, format!("dataset_updated/{}", event.event_id));
    }
    let checkpoint = Some(MetadataEventPayload::Checkpoint { snapshot: None });
    let (_, none) = journaled_aged(
        holder,
        RealmNodeKind::Server,
        Before::Nothing,
        0,
        checkpoint,
    )
    .await;
    assert!(none.is_empty());
}

// Two projections of one received event, one inside the other at every storage call, leave one
// audit row and journal the event once. The audit row alone tells the later one, so nothing else
// keeps the event for that.
#[tokio::test]
async fn joined_journal_once() {
    let holder = iroh::SecretKey::from_bytes(&[42u8; 32]).public();
    let event = create_event();
    let mut config = realm_config(event.record.realm_id, &[]);
    config.ensure_node(holder, RealmNodeKind::Server);
    let config_row = (
        aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
        ByteView::from(*event.record.realm_id.as_bytes()),
        ByteView::from(postcard::to_allocvec(&config).expect("config")),
    );
    for at in 0.. {
        let storage = MemoryStorage::open();
        write_entries(&storage, vec![config_row.clone()]).await;
        let context = test_context(storage.clone());
        let project = async || {
            let projected = project_create_event(&context, event.clone(), Some(holder)).await;
            projected.expect("the projection succeeds");
        };
        if run_between(&storage, at, project(), project())
            .await
            .is_none()
        {
            assert!(at > 5, "the projection makes too few calls");
            return;
        }
        let audits = scan_prefix(&storage, METADATA_AUDIT_KEYSPACE, &[]).await;
        assert_eq!(audits.len(), 1, "call {at}");
        let journal = scan_prefix(&storage, EVENT_JOURNAL_KEYSPACE, &[]).await;
        let kinds: Vec<u8> = journal.iter().map(|(key, _)| key[0]).collect();
        assert_eq!(kinds, [JOURNAL_ROW, PENDING_ROW], "call {at}");
    }
}

// A holder that returns after eight days still journals a create its receivers could run.
#[tokio::test]
async fn journals_delayed_create() {
    let holder = iroh::SecretKey::from_bytes(&[42u8; 32]).public();
    let age = 8 * 24 * 3600 * 1000;
    let (event, rows) =
        journaled_aged(holder, RealmNodeKind::Server, Before::Nothing, age, None).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].anchor_ms, event.event_id.timestamp_ms());
    let gone = DEDUP_RETENTION_MS + 1;
    let (_, none) =
        journaled_aged(holder, RealmNodeKind::Server, Before::Nothing, gone, None).await;
    assert!(none.is_empty());
}

/// Projects a create, or the given change, minted `age_ms` ago twice on `local` and returns
/// its journal rows.
async fn journaled_aged(
    local: NodeId,
    kind: RealmNodeKind,
    before: Before,
    age_ms: u64,
    change: Option<MetadataEventPayload>,
) -> (MetadataEventRecord, Vec<SourceEvent>) {
    let storage = MemoryStorage::open();
    let mut event = create_event();
    if let Some(payload) = change {
        event.payload = payload;
    }
    let minted = aruna_core::time::unix_timestamp_millis() - age_ms;
    event.event_id = Ulid::from_parts(minted, event.event_id.random());
    event.record.establishing_event_id = event.event_id;
    event.record.last_event_id = event.event_id;
    let mut config = realm_config(event.record.realm_id, &[]);
    config.ensure_node(local, kind);
    let config_row = (
        aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
        ByteView::from(*event.record.realm_id.as_bytes()),
        ByteView::from(postcard::to_allocvec(&config).expect("config")),
    );
    write_entries(&storage, vec![config_row]).await;
    let earlier = arrived_before(&event, before);
    if !earlier.is_empty() {
        write_entries(&storage, earlier).await;
    }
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
    for _ in 0..2 {
        project_create_event(&context, event.clone(), Some(local))
            .await
            .expect("projection succeeds");
    }
    let rows = storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: aruna_core::keyspaces::EVENT_JOURNAL_KEYSPACE,
            prefix: Some(ByteView::from(vec![aruna_core::plugin_runs::JOURNAL_ROW])),
            start: None,
            limit: 10,
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::IterResult { values, .. }) = rows else {
        panic!("journal rows are readable");
    };
    let rows: Vec<SourceEvent> = (values.iter())
        .map(|(_, value)| SourceEvent::from_bytes(value).unwrap())
        .collect();
    (event, rows)
}

// Another holder names the author's commit message in its audit row, which it stored with the
// event; the message of another event is not named.
#[tokio::test]
async fn projected_audit_message() {
    let audit_details = async |message: Option<&str>, other_event: Option<Ulid>| {
        let storage = MemoryStorage::open();
        let event = create_event();
        let mut stored = event.clone();
        stored.event_id = other_event.unwrap_or(event.event_id);
        if let Some(message) = message {
            let row = commit_message_entry(&stored, message).unwrap();
            write_entries(&storage, vec![row]).await;
        }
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
        let other = iroh::SecretKey::from_bytes(&[42u8; 32]).public();
        project_create_event(&context, event, Some(other))
            .await
            .expect("projection succeeds");
        let rows = storage
            .send_storage_effect(StorageEffect::Iter {
                key_space: aruna_core::keyspaces::METADATA_AUDIT_KEYSPACE,
                prefix: None,
                start: None,
                limit: 10,
                txn_id: None,
            })
            .await;
        let Event::Storage(StorageEvent::IterResult { values, .. }) = rows else {
            panic!("audit rows are readable");
        };
        let (_, value) = values.first().expect("an audit row is written");
        let audit: MetadataAuditRecord = postcard::from_bytes(value).unwrap();
        audit.details.unwrap_or_default()
    };
    let named = audit_details(Some("plugin a install b run c"), None).await;
    assert!(named.ends_with("; plugin a install b run c"), "{named}");
    let other = audit_details(Some("not this one"), Some(Ulid::from_parts(1, 1))).await;
    assert!(!other.contains(';'), "{other}");
    assert!(!audit_details(None, None).await.contains(';'));
}

// A locally authored event with no eligible holders must not enqueue an
// outbox publish; replay re-plans it once eligible holders exist.
#[tokio::test]
async fn holderless_projection_defers() {
    let storage = MemoryStorage::open();
    let event = create_event();
    let config = realm_config(event.record.realm_id, &[]);
    write_entries(
        &storage,
        vec![(
            aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            ByteView::from(*event.record.realm_id.as_bytes()),
            ByteView::from(postcard::to_allocvec(&config).expect("config serializes")),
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

    project_create_event(&context, event.clone(), Some(event.node_id))
        .await
        .expect("projection succeeds");

    let outboxes = storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE,
            prefix: None,
            start: None,
            limit: 1,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        outboxes,
        Event::Storage(StorageEvent::IterResult { values, .. }) if values.is_empty()
    ));

    // The log keeps the event, and its marker brings it back.
    let marker = pending_projection_key(event.record.document_id, event.event_id);
    let kept = read_value(&storage, PENDING_PROJECTION_KEYSPACE, marker.to_vec()).await;
    assert!(kept.is_some());
}

#[test]
fn strategy_holders_frozen() {
    let mut event = create_event();
    event.node_id = node(1);
    event.record.holder_node_ids = vec![node(1), node(4)];
    let mut config = RealmConfigDocument::new(event.record.realm_id, Vec::new(), 4);
    let strategy = PlacementStrategy {
        strategy_id: Ulid::from_bytes([9; 16]),
        name: "metadata-two".to_string(),
        replica_count: Some(2),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 64,
    };
    config.default_strategy_id = Some(strategy.strategy_id);
    config.strategies = vec![strategy];
    for candidate in [node(1), node(2), node(3), node(4)] {
        config.ensure_node(candidate, RealmNodeKind::Server);
    }

    let event = stamped(event, &config);
    let expanded = expand_event_holders(event.clone());
    let expected = vec![node(1), node(4)];

    assert_eq!(config.metadata_replication.default_replication_factor, 4);
    assert_eq!(expanded.record.holder_node_ids, expected);
}

#[test]
fn user_origin_frozen() {
    let mut event = create_event();
    event.node_id = node(1);
    event.record.holder_node_ids = vec![node(1)];
    let mut config = RealmConfigDocument::new(event.record.realm_id, Vec::new(), 3);
    config.seed_default_placement();
    let owner = UserId::nil(config.realm_id);
    config.ensure_node(node(1), RealmNodeKind::User { owner });
    config.ensure_node(node(2), RealmNodeKind::Server);
    config.ensure_node(node(3), RealmNodeKind::Server);
    config.ensure_node(node(4), RealmNodeKind::Server);
    // A user node holds no bucket, so its create fell back to the hashed
    // one (stage 1); it still never becomes a holder of it.
    event.record.placement = aruna_core::placement::target_placement_ref(
        &config,
        &DocumentTarget::MetadataDocumentLifecycle {
            document_id: event.record.document_id,
        },
        Default::default(),
    );

    let expanded = expand_event_holders(event);

    assert_eq!(expanded.record.holder_node_ids, vec![node(1)]);
}

#[test]
fn recipient_preserves_authoritative() {
    let mut event = create_event();
    event.node_id = node(1);
    event.record.holder_node_ids = vec![node(3), node(1), node(3)];
    let expanded = expand_event_holders(event);

    assert_eq!(expanded.record.holder_node_ids, vec![node(1), node(3)]);
}

#[test]
fn recipient_not_synthesize() {
    let mut event = create_event();
    event.node_id = node(1);
    event.record.holder_node_ids.clear();
    let expanded = expand_event_holders(event);

    assert!(expanded.record.holder_node_ids.is_empty());
}

#[test]
fn outbox_uses_lifecycle() {
    let event = create_event();
    let outbox = create_outbox_record(&event, (None, None), None, true);

    assert!(outbox.allow_genesis);
    assert_eq!(outbox.outbox_id, event.event_id);
    // Without a realm config the holders are unresolvable here; the outbox
    // drain resolves them from the bucket before publishing.
    assert!(outbox.peers.is_empty());
    assert_eq!(
        outbox.target,
        DocumentTarget::MetadataDocumentLifecycle {
            document_id: event.record.document_id
        }
    );
    let DocumentOutboxEvent::Upsert { bytes, change } = outbox.event else {
        panic!("expected lifecycle upsert outbox event");
    };
    let lifecycle: MetadataLifecycleRecord =
        postcard::from_bytes(&bytes).expect("lifecycle payload decodes");
    assert_eq!(
        lifecycle,
        MetadataLifecycleRecord::Upsert {
            event: Box::new(event.clone())
        }
    );
    assert_eq!(
        change.kind,
        aruna_core::document::DocumentChangeKind::Upsert
    );
    assert_eq!(change.current.event_id, event.event_id);
}

#[test]
fn create_update_stamp() {
    let create = create_event();
    let config = realm_config(create.record.realm_id, &[node(1), node(2)]);
    let create = stamped(create, &config);

    // An update of the same document reuses its id and path; only the event
    // identity/timestamps advance.
    let mut update = create.clone();
    update.event_id = Ulid::generate();
    update.record.last_event_id = update.event_id;
    update.record.updated_at_ms = create.record.updated_at_ms + 1;
    update.occurred_at_ms = create.occurred_at_ms + 1;

    let placement_of = |event: &MetadataEventRecord| {
        let DocumentOutboxEvent::Upsert { change, .. } =
            create_outbox_record(event, (None, None), Some(&config), true).event
        else {
            panic!("expected upsert outbox event");
        };
        change.placement
    };

    let create_ref = placement_of(&create);
    assert_ne!(
        create_ref,
        aruna_core::structs::placement::record::PlacementRef::NIL
    );
    assert_eq!(create_ref, placement_of(&update));
}

fn skew_event(updated_at_ms: u64, occurred_at_ms: u64) -> MetadataEventRecord {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let document_id = Ulid::generate();
    let event_id = Ulid::generate();
    MetadataEventRecord {
        event_id,
        record: MetadataRegistryRecord {
            realm_id,
            group_id: Ulid::generate(),
            document_id,
            document_path: "datasets/skew".to_string(),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public: false,
            permission_path: String::new(),
            placement: PlacementRef::NIL,
            holder_node_ids: Vec::new(),
            created_at_ms: updated_at_ms,
            updated_at_ms,
            establishing_event_id: event_id,
            last_event_id: event_id,
        },
        user_id: UserId::nil(realm_id),
        node_id: iroh::SecretKey::from_bytes(&[2u8; 32]).public(),
        payload: MetadataEventPayload::RoCrate {
            jsonld: String::new(),
        },
        occurred_at_ms,
    }
}

#[tokio::test]
async fn skewed_direct_writes() {
    let storage = MemoryStorage::open();
    let now_ms = aruna_core::time::unix_timestamp_millis();
    let event = skew_event(now_ms + DEFAULT_SKEW_MS + 60_000, now_ms);
    let marker_key = pending_projection_key(event.record.document_id, event.event_id);
    write_entries(
        &storage,
        vec![create_event_entry(&event).expect("event log entry")],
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

    let error = project_create_events(&context, vec![event], None)
        .await
        .expect_err("skewed event should be deferred");

    assert!(matches!(
        error,
        MetadataProjectionError::ClockSkewDeferred { deferred: 1 }
    ));
    assert!(pending_marker_exists(&storage, marker_key.to_vec()).await);
}

#[tokio::test]
async fn skewed_queue_keeps() {
    let storage = MemoryStorage::open();
    let now_ms = aruna_core::time::unix_timestamp_millis();
    let event = skew_event(now_ms + DEFAULT_SKEW_MS + 60_000, now_ms);
    let marker_key = pending_projection_key(event.record.document_id, event.event_id);
    write_entries(
        &storage,
        vec![
            create_event_entry(&event).expect("event log entry"),
            (
                PENDING_PROJECTION_KEYSPACE,
                marker_key.clone(),
                ByteView::from(Vec::new()),
            ),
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

    let error = drain_projection_queue(&context)
        .await
        .expect_err("skewed queued event should be deferred");

    assert!(matches!(
        error,
        MetadataProjectionError::ClockSkewDeferred { deferred: 1 }
    ));
    assert!(pending_marker_exists(&storage, marker_key.to_vec()).await);
}

// A full page of events whose clock was ahead waits, but not the event behind them.
#[tokio::test]
async fn skewed_page_passes() {
    let storage = MemoryStorage::open();
    let context = test_context(storage.clone());
    let now_ms = aruna_core::time::unix_timestamp_millis();
    let event = |age: u64, number: usize, updated_at_ms: u64| {
        let mut event = skew_event(updated_at_ms, now_ms);
        event.record.document_id = Ulid::from_parts(age, number as u128);
        event.record.graph_iri = MetadataRegistryRecord::graph_iri_for(event.record.document_id);
        event
    };
    let ahead = now_ms + DEFAULT_SKEW_MS + 60_000;
    let mut events: Vec<_> = (0..PROJECTION_PAGE_SIZE)
        .map(|number| event(1, number, ahead))
        .collect();
    let behind = event(2, 0, now_ms);
    events.push(behind.clone());
    let marker = |event: &MetadataEventRecord| {
        pending_projection_key(event.record.document_id, event.event_id)
    };
    let mut rows = Vec::new();
    for event in &events {
        rows.push(create_event_entry(event).unwrap());
        rows.push((
            PENDING_PROJECTION_KEYSPACE,
            marker(event),
            ByteView::default(),
        ));
    }
    write_entries(&storage, rows).await;

    let error = drain_projection_queue(&context).await.unwrap_err();
    assert!(matches!(
        error,
        MetadataProjectionError::ClockSkewDeferred {
            deferred: PROJECTION_PAGE_SIZE
        }
    ));
    assert!(pending_marker_exists(&storage, marker(&events[0]).to_vec()).await);
    assert!(!pending_marker_exists(&storage, marker(&behind).to_vec()).await);
    let key = metadata_document_key(behind.record.document_id).to_vec();
    let row = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, key).await;
    assert!(row.is_some());
}

#[test]
fn skew_guard_accepts() {
    let now_ms = 1_000_000;
    let max_skew_ms = 300_000;
    assert!(!exceeds_clock_skew(
        &skew_event(now_ms + max_skew_ms, now_ms),
        now_ms,
        max_skew_ms
    ));
    assert!(!exceeds_clock_skew(
        &skew_event(now_ms, now_ms + max_skew_ms),
        now_ms,
        max_skew_ms
    ));
    assert!(!exceeds_clock_skew(&skew_event(0, 0), now_ms, max_skew_ms));
}

#[test]
fn skew_guard_rejects() {
    let now_ms = 1_000_000;
    let max_skew_ms = 300_000;
    assert!(exceeds_clock_skew(
        &skew_event(now_ms + max_skew_ms + 1, now_ms),
        now_ms,
        max_skew_ms
    ));
    assert!(exceeds_clock_skew(
        &skew_event(now_ms, now_ms + max_skew_ms + 1),
        now_ms,
        max_skew_ms
    ));
}

// A run whose markers an earlier run already took ends without reading the event log; more
// markers run again at once and a failed drain soon.
#[test]
fn empty_queue_ends() {
    let drained = |markers_examined, has_more| {
        Ok::<_, MetadataProjectionError>(PendingProjectionResult {
            markers_examined,
            projected: 0,
            has_more,
        })
    };
    let error = MetadataProjectionError::Conversion("broken".to_string());
    for (result, after) in [
        (drained(0, false), None),
        (drained(2, false), None),
        (drained(256, true), Some(Duration::ZERO)),
        (Err(error), Some(PROJECTION_RETRY_AFTER)),
    ] {
        let mut run = ProjectionRunOperation::new(None);
        assert!(matches!(run.first(), Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(run.next(child(result)), Ok(Next::Done(after)));
    }
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
}

fn answer(event: Event) -> IoResult {
    IoResult::Event(Box::new(event))
}

fn no_cache() -> IoResult {
    answer(Event::Metadata(MetadataEvent::Error {
        graph_iri: None,
        error: MetadataError::HandleMissing,
    }))
}

#[test]
fn empty_projects_nothing() {
    let mut project = ProjectEventsOperation::new(Vec::new(), None);
    assert_eq!(project.first(), Ok(Next::Done(0)));
}

#[test]
fn received_create_projects() {
    // A create received from another node is projected, committed with its marker and cached; it
    // wakes the materialization drain.
    let event = create_event();
    let mut project = ProjectEventsOperation::new(vec![event.clone()], None);
    project.stamp(event.occurred_at_ms);
    let setting = read_row(NODE_STATE_KEYSPACE, CLOCK_SKEW_KEY.to_vec());
    assert_eq!(project.first(), Ok(Next::Call(setting)));
    assert!(matches!(
        project.next(IoResult::Values(vec![None])),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    // One read brings every row of the event; the graph lives and no row is there yet.
    let Ok(Next::Call(IoCall::Read(rows))) = project.next(no_cache()) else {
        panic!("expected the read of the event's rows");
    };
    let expected = event_rows(&event, event.occurred_at_ms);
    assert_eq!(
        BTreeSet::from_iter(rows.clone()),
        BTreeSet::from_iter(expected)
    );
    let absent = IoResult::Values(vec![None; rows.len()]);
    let Ok(Next::Call(IoCall::Child(_))) = project.next(absent) else {
        panic!("expected the fenced commit");
    };
    let Ok(Next::Call(IoCall::Effect(cache))) =
        project.next(child(Ok::<_, MetadataProjectionError>(())))
    else {
        panic!("expected the cache update");
    };
    assert!(matches!(
        *cache,
        Effect::Metadata(MetadataEffect::CacheRecords {
            generation: None,
            ..
        })
    ));
    assert_eq!(
        project.next(no_cache()),
        Ok(Next::Call(effect_call(schedule_materialization())))
    );
    let woken = answer(Event::Task(aruna_core::task::TaskEvent::TimerScheduled {
        after: Duration::ZERO,
        key: TaskKey::DrainMaterializationQueue,
    }));
    assert_eq!(project.next(woken), Ok(Next::Done(1)));
}

#[test]
fn skewed_event_deferred() {
    let event = create_event();
    let mut project = ProjectEventsOperation::new(vec![event.clone()], None);
    project.stamp(event.occurred_at_ms.saturating_sub(1));
    project.first().unwrap();
    // The node allows no skew at all.
    let setting = Value::from(0u64.to_be_bytes().to_vec());
    project.next(IoResult::Values(vec![Some(setting)])).unwrap();
    let Ok(Next::Call(IoCall::Write(markers))) = project.next(no_cache()) else {
        panic!("expected the retry marker");
    };
    assert_eq!(
        markers[0].1,
        pending_projection_key(event.record.document_id, event.event_id)
    );
    assert_eq!(
        project.next(IoResult::Done),
        Err(MetadataProjectionError::ClockSkewDeferred { deferred: 1 })
    );
}

#[test]
fn deleted_graph_conflicts() {
    let event = create_event();
    let mut commit = ProjectionCommitOperation {
        deletes: Vec::new(),
        writes: aruna_core::storage_entries::registry_write_entries(&event.record).unwrap(),
        graphs: BTreeMap::from([(event.record.graph_iri.clone(), None)]),
        held: Vec::new(),
        fence: WriteFence::default(),
    };
    assert_eq!(commit.transaction(), TransactionMode::Write);
    commit.first().unwrap();
    let tombstone = GraphLifecycleRecord::deleted(
        event.record.graph_iri.clone(),
        event.record.realm_id,
        event.record.group_id,
        event.record.document_id,
        2,
    );
    let row = Some(postcard::to_allocvec(&tombstone).unwrap().into());
    assert_eq!(
        commit.next(IoResult::Values(vec![row])),
        Err(StorageError::TransactionConflict.into())
    );
}

#[test]
fn missing_event_fails() {
    let event = create_event();
    let target = (event.record.document_id, event.event_id);
    let mut direct = ProjectLoggedOperation::new([target], false, None);
    direct.first().unwrap();
    assert_eq!(
        direct.next(IoResult::Values(vec![None])),
        Err(MetadataProjectionError::CreateEventMissing {
            document_id: target.0,
            event_id: target.1,
        })
    );
    let mut drain = ProjectLoggedOperation::new([target], true, None);
    drain.first().unwrap();
    assert_eq!(
        drain.next(IoResult::Values(vec![None])),
        Ok(Next::Call(IoCall::Delete(vec![delete_projection_entry(
            target.0, target.1
        )])))
    );
    assert!(matches!(
        drain.next(IoResult::Done),
        Ok(Next::Call(IoCall::Child(_)))
    ));
}

#[test]
fn malformed_marker_call() {
    let mut drain = DrainProjectionOperation::new(None);
    drain.first().unwrap();
    let rows = vec![(Key::from(vec![1, 2, 3]), Value::from(Vec::new()))];
    let Ok(Next::Call(IoCall::Delete(deleted))) = drain.next(IoResult::Page { rows, next: None })
    else {
        panic!("expected the malformed marker delete");
    };
    assert_eq!(deleted[0].0, PENDING_PROJECTION_KEYSPACE);
    assert!(matches!(
        drain.next(IoResult::Done),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let logged = LoggedProjection {
        projected: 0,
        existing: 0,
    };
    assert_eq!(
        drain.next(child(Ok::<_, MetadataProjectionError>(logged))),
        Ok(Next::Done(PendingProjectionResult {
            markers_examined: 0,
            projected: 0,
            has_more: false,
        }))
    );
}

#[test]
fn timer_needs_marker() {
    let mut empty = ProjectionTimerOperation::new();
    empty.first().unwrap();
    assert_eq!(
        empty.next(IoResult::Page {
            rows: Vec::new(),
            next: None
        }),
        Ok(Next::Done(()))
    );
    let mut pending = ProjectionTimerOperation::new();
    pending.first().unwrap();
    let rows = vec![(Key::from(vec![1]), Value::from(Vec::new()))];
    assert_eq!(
        pending.next(IoResult::Page { rows, next: None }),
        Ok(Next::Call(effect_call(schedule_projection(Duration::ZERO))))
    );
}

// A node starts although its log holds an event stamped too far ahead. The events behind it are
// projected, and its marker stays for the drain.
#[tokio::test]
async fn replay_passes_skewed() {
    let storage = MemoryStorage::open();
    let now_ms = aruna_core::time::unix_timestamp_millis();
    let [skewed, normal] = [(1, DEFAULT_SKEW_MS + 60_000), (2, 0)].map(|(number, ahead_ms)| {
        let mut event = skew_event(now_ms + ahead_ms, now_ms);
        let document_id = Ulid::from_parts(number, 1);
        event.record.document_id = document_id;
        event.record.graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
        event
    });
    let entries = [&skewed, &normal].map(|event| create_event_entry(event).unwrap());
    write_entries(&storage, entries.to_vec()).await;
    let context = test_context(storage.clone());

    let replayed = drive(ReplayPageOperation::new(None, None), &context).await;
    assert_eq!(replayed, Ok((0, None)));
    let read = |event: &MetadataEventRecord| {
        drive(
            DocumentRecordOperation::new(event.record.document_id),
            &context,
        )
    };
    assert_eq!(read(&skewed).await, Ok(None));
    assert_eq!(read(&normal).await, Ok(Some(normal.record.clone())));
    let marker = pending_projection_key(skewed.record.document_id, skewed.event_id);
    assert!(pending_marker_exists(&storage, marker.to_vec()).await);
}

// The next page is not lost with it.
#[test]
fn skewed_page_ends() {
    let mut replay = ReplayPageOperation::new(None, None);
    replay.next = Some(ByteView::from(vec![7]));
    replay.projecting = true;
    let deferred = Err(MetadataProjectionError::ClockSkewDeferred { deferred: 1 });
    let ended = replay.next(child::<usize, _>(deferred));
    assert_eq!(ended, Ok(Next::Done((0, Some(ByteView::from(vec![7]))))));
}

// Events stamped too far ahead fill a page of the queue. The documents behind them are projected
// all the same, and the drain comes back later for the markers that stay.
#[test]
fn drain_passes_skewed() {
    let mut drain = DrainProjectionOperation::new(None);
    drain.first().unwrap();
    let marker = |number: u64| {
        let id = Ulid::from_parts(number, 1);
        (pending_projection_key(id, id), Value::from(Vec::new()))
    };
    let count = PROJECTION_PAGE_SIZE as u64;
    let rows: Vec<_> = (1..=count).map(marker).collect();
    let after = rows.last().unwrap().0.clone();
    let next = Some(after.clone());
    drain.next(IoResult::Page { rows, next }).unwrap();
    let owned = || child(Ok::<_, IoError>(Owned::new()));
    drain.next(owned()).unwrap();
    let deferred = PROJECTION_PAGE_SIZE;
    let skewed = || MetadataProjectionError::ClockSkewDeferred { deferred };
    let turn = drain.next(child::<LoggedProjection, _>(Err(skewed())));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { after: Some(key), .. })) if key == after
    ));

    let rows = vec![marker(count + 1)];
    drain.next(IoResult::Page { rows, next: None }).unwrap();
    drain.next(owned()).unwrap();
    let logged = LoggedProjection {
        projected: 1,
        existing: 1,
    };
    let ended = drain.next(child(Ok::<_, MetadataProjectionError>(logged)));
    assert_eq!(ended, Err(skewed()));
}

// A pending marker and the event log both hold a create event that a queued applied batch still
// owns. The marker drain and the log replay leave it to the applied drain, which projects the
// document's batches in acceptance order; once the batch is gone the drain projects it.
#[tokio::test]
async fn owned_recovery_waits() {
    use aruna_core::document::{
        AppliedStep, AppliedSync, DocumentReconcileResult, applied_sync_entry, order_counter_key,
        order_entry_key,
    };
    use aruna_core::keyspaces::{APPLIED_ORDER_KEYSPACE, APPLIED_SYNC_KEYSPACE};

    let storage = MemoryStorage::open();
    let event = create_event();
    let document_id = event.record.document_id;
    let marker = pending_projection_key(document_id, event.event_id);
    let batch = AppliedSync {
        id: Ulid::from_parts(31, 1),
        node_id: node(1),
        realm_id: None,
        result: DocumentReconcileResult {
            metadata_create_events: vec![event.clone()],
            ..DocumentReconcileResult::default()
        },
        next: AppliedStep::Metadata,
    };
    let entry = order_entry_key(document_id, 0);
    write_entries(
        &storage,
        vec![
            create_event_entry(&event).expect("event log entry"),
            (
                PENDING_PROJECTION_KEYSPACE,
                marker.clone(),
                ByteView::from(Vec::new()),
            ),
            applied_sync_entry(&batch).expect("batch row"),
            (
                APPLIED_ORDER_KEYSPACE,
                entry.clone(),
                ByteView::from(batch.id.to_bytes().to_vec()),
            ),
            (
                APPLIED_ORDER_KEYSPACE,
                order_counter_key(document_id),
                ByteView::from(1u64.to_be_bytes().to_vec()),
            ),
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

    let result = drain_projection_queue(&context).await.expect("drain runs");
    assert_eq!((result.markers_examined, result.projected), (1, 0));
    assert!(pending_marker_exists(&storage, marker.to_vec()).await);
    let replayed = drive(ReplayPageOperation::new(None, None), &context).await;
    assert_eq!(replayed.expect("replay runs").0, 0);

    let batch_key = ByteView::from(batch.id.to_bytes().to_vec());
    for (space, key) in [
        (APPLIED_SYNC_KEYSPACE, batch_key),
        (APPLIED_ORDER_KEYSPACE, entry),
    ] {
        let deleted = storage
            .send_storage_effect(StorageEffect::Delete {
                key_space: space,
                key,
                txn_id: None,
            })
            .await;
        assert!(matches!(
            deleted,
            Event::Storage(StorageEvent::DeleteResult { .. })
        ));
    }
    let result = drain_projection_queue(&context).await.expect("drain runs");
    assert_eq!(result.projected, 1);
}

// The create has a pending mint. An update reaches the outbox before that mint retries.
#[tokio::test]
async fn mint_preserves_update() {
    let storage = MemoryStorage::open();
    let context = test_context(storage.clone());
    let event = create_event();
    let live = realm_config(event.record.realm_id, &[node(1), node(2), node(3)]);
    let create = stamped(event, &live);
    let local = Some(create.node_id);
    let mut holderless = live.clone();
    holderless.nodes.clear();
    store_realm_config(&storage, &holderless).await;
    project_create_event(&context, create.clone(), local)
        .await
        .unwrap();
    let document = create.record.document_id;
    let marker = pending_projection_key(document, create.event_id);
    assert!(pending_marker_exists(&storage, marker.to_vec()).await);

    store_realm_config(&storage, &live).await;
    let mut update = create.clone();
    update.event_id = Ulid::from_parts(create.event_id.timestamp_ms() + 1, 7);
    update.record.last_event_id = update.event_id;
    update.record.updated_at_ms += 1;
    update.occurred_at_ms += 1;
    update.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
        jsonld: "{}".to_string(),
    });
    project_create_event(&context, update.clone(), local)
        .await
        .unwrap();
    assert_eq!(outbox_rows(&storage).await[0].outbox_id, update.event_id);
    project_create_event(&context, create, local).await.unwrap();
    assert_eq!(outbox_rows(&storage).await.len(), 2);
    assert!(!pending_marker_exists(&storage, marker.to_vec()).await);
    let key = metadata_document_key(document).to_vec();
    let row = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, key)
        .await
        .unwrap();
    let stored: MetadataRegistryRecord = decode(&row).unwrap();
    assert_eq!(stored.updated_at_ms, update.record.updated_at_ms);
    // The manifest of the shard names the update as well, as on every other holder.
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: document,
    };
    let (space, key) = shard_revision_read(&target, &update.record.placement);
    let row = read_value(&storage, space, key.to_vec()).await.unwrap();
    let revision = shard_revision_value(space, &row).unwrap();
    assert_eq!(revision.event_id, update.event_id);
}

// The entry of a document is lost, and the node starts again. The replay of its create publishes it
// once more, but the manifest still names a peer's newer change.
#[tokio::test]
async fn replay_keeps_manifest() {
    let storage = MemoryStorage::open();
    let context = test_context(storage.clone());
    let event = create_event();
    let live = realm_config(event.record.realm_id, &[node(1), node(2), node(3)]);
    store_realm_config(&storage, &live).await;
    let create = stamped(event, &live);
    let local = Some(create.node_id);
    write_entries(&storage, vec![create_event_entry(&create).unwrap()]).await;
    project_create_event(&context, create.clone(), local)
        .await
        .unwrap();

    let mut newer = create.clone();
    newer.event_id = Ulid::from_parts(create.event_id.timestamp_ms() + 1, 7);
    newer.record.updated_at_ms += 1;
    newer.node_id = node(3);
    let placement = create.record.placement;
    let change = MetadataLifecycleRecord::for_event(newer.clone(), None);
    let change = lifecycle_revision_change(&change, newer.node_id, placement);
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: create.record.document_id,
    };
    let revision = shard_revision_entry(&target, &change).unwrap();
    write_entries(&storage, vec![revision]).await;

    let deleted = storage.send_storage_effect(StorageEffect::BatchDelete {
        deletes: registry_delete_entries(&create.record),
        txn_id: None,
    });
    deleted.await;

    let replayed = drive(ReplayPageOperation::new(None, local), &context).await;
    assert_eq!(replayed.unwrap().0, 1);
    assert!(!outbox_rows(&storage).await.is_empty());
    let (space, key) = shard_revision_read(&target, &placement);
    let row = read_value(&storage, space, key.to_vec()).await.unwrap();
    let revision = shard_revision_value(space, &row).unwrap();
    assert_eq!(revision.event_id, newer.event_id);
}

// Two holders change a document at the same time, and the older change arrives last with other
// holders. The document that the newer change made private stays private.
#[tokio::test]
async fn private_row_stays() {
    let storage = MemoryStorage::open();
    let context = test_context(storage.clone());
    let create = create_event();
    let change = |age: u64, holder: u8, public: bool| {
        let mut change = create.clone();
        change.event_id = Ulid::from_parts(create.event_id.timestamp_ms() + age, 7);
        change.record.last_event_id = change.event_id;
        change.record.updated_at_ms += age;
        change.occurred_at_ms += age;
        change.record.holder_node_ids = vec![node(holder)];
        change.record.public = public;
        change.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: "{}".to_string(),
        });
        change
    };
    let (older, newer) = (change(1, 3, true), change(2, 2, false));
    for event in [create.clone(), newer.clone(), older] {
        project_create_event(&context, event, None).await.unwrap();
    }
    let key = metadata_document_key(create.record.document_id).to_vec();
    let row = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, key).await;
    let stored: MetadataRegistryRecord = postcard::from_bytes(&row.unwrap()).unwrap();
    assert!(!stored.public);
    assert_eq!(stored.last_event_id, newer.event_id);
}

// Two holders change a document at the same time, and the older change arrives last. It names
// other holders, but the entry stays that of the newer change, as on a node that saw them in order.
#[tokio::test]
async fn older_change_stays() {
    let storage = MemoryStorage::open();
    let context = test_context(storage.clone());
    let create = create_event();
    store_realm_config(&storage, &realm_config(create.record.realm_id, &[node(1)])).await;
    let change = |age: u64, holder: u8| {
        let mut change = create.clone();
        change.event_id = Ulid::from_parts(create.event_id.timestamp_ms() + age, 7);
        change.record.last_event_id = change.event_id;
        change.record.updated_at_ms += age;
        change.occurred_at_ms += age;
        change.record.holder_node_ids = vec![node(holder)];
        change.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: "{}".to_string(),
        });
        change
    };
    let (older, newer) = (change(1, 3), change(2, 2));
    for event in [create.clone(), newer.clone(), older.clone()] {
        project_create_event(&context, event, None).await.unwrap();
    }
    let again = project_create_events(&context, vec![older], None).await;
    assert_eq!(
        again.unwrap(),
        0,
        "a change that came again is not planned again"
    );
    let key = metadata_document_key(create.record.document_id).to_vec();
    let row = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, key).await;
    let stored: MetadataRegistryRecord = decode(&row.unwrap()).unwrap();
    assert_eq!(stored.last_event_id, newer.event_id);
}
