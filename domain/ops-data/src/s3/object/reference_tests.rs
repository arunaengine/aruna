//! Tests reference versions: source guards, history, quota and fence handling, and resumes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::connectors::repository::{delete_secret_effect, write_secret_effect};
use crate::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use crate::s3::usage_rebuild::RebuildStatsOperation;
use aruna_core::effects::StorageEffect;
use aruna_core::handle::Handle;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, PATHS_INDEX_KEYSPACE, PURGE_FENCE_KEYSPACE,
    REPLICATION_OBLIGATION_KEYSPACE, SOURCE_INDEX_KEYSPACE, TABLE_BUCKET_KEYSPACE,
    USAGE_STATS_KEYSPACE,
};
use aruna_core::node::vault::NodeVaultKey;
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::source_connector::{
    SourceConnectorKind, SourceConnectorSecret,
};
use aruna_core::structs::storage::blob::{
    BlobHeadKey, BlobVersion, CurrentVersionPointer, HashIndex,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::replication_queue::{LiveObligationRecord, live_obligation_key};
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::structs::storage::storage_purge::{StoragePurgeFence, StoragePurgeScope};
use aruna_core::structs::storage::usage::{UsageCounters, global_group_key, usage_group_key};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage;
use aruna_test_harness::staging::{
    create_http_connector, create_test_bucket, setup_driver_context,
};
use axum::{Router, routing::get};
use std::collections::HashMap;
use std::time::SystemTime;
use tempfile::{TempDir, tempdir};
use tokio::net::TcpListener;

async fn stage(
    context: &DriverContext,
    input: MaterializeReferenceInput,
) -> Result<MaterializeReferenceResult, MaterializeReferenceError> {
    let operation = MaterializeReferenceOperation::new(input, SystemTime::now(), Ulid::generate());
    drive(operation, context).await
}

async fn write_version(
    context: &DriverContext,
    write: ReferenceWrite,
) -> Result<(Ulid, bool), MaterializeReferenceError> {
    let operation = WriteReferenceOperation::new(write, SystemTime::now(), Ulid::generate());
    drive(operation, context).await
}

fn test_context() -> (TempDir, DriverContext) {
    let tempdir = tempdir().expect("tempdir must be created");
    let storage_handle = storage::memory::MemoryStorage::open();
    storage_handle.open_vault(NodeVaultKey::random());
    let context = DriverContext {
        storage_handle,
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
    (tempdir, context)
}

fn connector() -> SourceConnector {
    SourceConnector::new(
        Ulid::from_bytes([2u8; 16]),
        Ulid::from_bytes([1u8; 16]),
        "s3-source".to_string(),
        SourceConnectorKind::S3,
        HashMap::from([
            ("bucket".to_string(), "data".to_string()),
            ("region".to_string(), "eu-central-1".to_string()),
        ]),
        SystemTime::UNIX_EPOCH,
        Default::default(),
    )
}

fn secret(value: &str) -> SourceConnectorSecret {
    SourceConnectorSecret::new(
        Ulid::from_bytes([2u8; 16]),
        HashMap::from([("access_key_id".to_string(), value.to_string())]),
        SystemTime::UNIX_EPOCH,
    )
    .expect("secret must be present")
}

async fn write_connector(context: &DriverContext, connector: &SourceConnector) {
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: SOURCE_INDEX_KEYSPACE,
            key: source_connector_key(connector.group_id, connector.connector_id),
            value: connector.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn write_secret(context: &DriverContext, secret: &SourceConnectorSecret) {
    let event = context
        .storage_handle
        .send_effect(write_secret_effect(secret, None).unwrap())
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn delete_connector(context: &DriverContext, connector: &SourceConnector) {
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: SOURCE_INDEX_KEYSPACE,
            key: source_connector_key(connector.group_id, connector.connector_id),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::DeleteResult { .. })
    ));
}

async fn delete_secret(context: &DriverContext, connector_id: Ulid) {
    let event = context
        .storage_handle
        .send_effect(delete_secret_effect(connector_id, None))
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::DeleteResult { .. })
    ));
}

/// Writes a reference to `bucket-a` of `group_id` through the given connector and bucket guards.
async fn guarded(
    context: &DriverContext,
    group_id: Ulid,
    connector_guard: Option<(SourceConnector, Option<[u8; 16]>)>,
    expected_bucket: Option<BucketInfo>,
) -> Result<(), MaterializeReferenceError> {
    let realm_id = RealmId::from_bytes([6u8; 32]);
    let metadata = SourceMetadata {
        content_length: 1,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    let resolved = connector();
    let version_source = build_source_binding(
        StagingStrategy::Reference,
        &resolved,
        &metadata,
        "a".to_string(),
        None,
        Some(resolved.connector_id),
    );
    let write = ReferenceWrite {
        job_id: None,
        preassigned_version_id: None,
        group_id,
        user_id: aruna_core::user::id::UserId::local(Ulid::from_bytes([3; 16]), realm_id),
        realm_id,
        node_id: iroh::SecretKey::from_bytes(&[4; 32]).public(),
        bucket: "bucket-a".into(),
        key: "object.txt".into(),
        expected_bucket,
        version_source,
        metadata,
        inherited_policies: Vec::new(),
        connector_guard,
        mirror_guards: Vec::new(),
        restrictions: None,
    };
    write_version(context, write).await.map(|_| ())
}

/// Stores `bucket-a` for `group_id`, so only the guard under test can refuse the write.
fn seeded_bucket(group_id: Ulid) -> BucketInfo {
    let realm_id = RealmId::from_bytes([6u8; 32]);
    BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: aruna_core::user::id::UserId::local(Ulid::from_bytes([3; 16]), realm_id),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    }
}

async fn seed_bucket(context: &DriverContext, group_id: Ulid) {
    let bucket = seeded_bucket(group_id);
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: b"bucket-a".to_vec().into(),
            value: bucket.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

fn assert_conflict(result: Result<(), MaterializeReferenceError>) {
    assert_eq!(
        result,
        Err(MaterializeReferenceError::Storage(
            StorageError::TransactionConflict,
        )),
    );
}

async fn read_value(
    context: &DriverContext,
    key_space: &'static str,
    key: Vec<u8>,
) -> Option<aruna_core::types::Value> {
    aruna_runner::testing::read_value(&context.storage_handle, key_space, key).await
}

async fn read_usage_counters(context: &DriverContext, key: Vec<u8>) -> UsageCounters {
    read_value(context, USAGE_STATS_KEYSPACE, key)
        .await
        .map(|value| UsageCounters::from_bytes(value.as_ref()).unwrap())
        .unwrap_or_default()
}

async fn spawn_reference_server(body: &'static str) -> (tokio::task::JoinHandle<()>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let app = Router::new().route(
            "/folder/file.txt",
            get(
                move || async move { ([("etag", "etag-1"), ("content-type", "text/plain")], body) },
            ),
        );
        axum::serve(listener, app).await.unwrap();
    });
    (server, format!("http://{addr}"))
}

#[tokio::test]
async fn guard_rejects_deleted() {
    let (_tempdir, context) = test_context();
    let connector = connector();
    let resolved_secret = secret("old-key");
    write_connector(&context, &connector).await;
    write_secret(&context, &resolved_secret).await;

    delete_connector(&context, &connector).await;
    seed_bucket(&context, connector.group_id).await;
    let guard = (
        connector.clone(),
        Some(secret_fingerprint(&resolved_secret)),
    );
    assert_conflict(guarded(&context, connector.group_id, Some(guard), None).await);
}

#[tokio::test]
async fn guard_rejects_changed() {
    let (_tempdir, context) = test_context();
    let connector = connector();
    let resolved_secret = secret("old-key");
    write_connector(&context, &connector).await;
    write_secret(&context, &resolved_secret).await;

    write_secret(&context, &secret("new-key")).await;
    seed_bucket(&context, connector.group_id).await;
    let guard = (
        connector.clone(),
        Some(secret_fingerprint(&resolved_secret)),
    );
    assert_conflict(guarded(&context, connector.group_id, Some(guard), None).await);
}

#[tokio::test]
async fn guard_rejects_removed() {
    let (_tempdir, context) = test_context();
    let connector = connector();
    let resolved_secret = secret("old-key");
    write_connector(&context, &connector).await;
    write_secret(&context, &resolved_secret).await;

    delete_secret(&context, connector.connector_id).await;
    seed_bucket(&context, connector.group_id).await;
    let guard = (
        connector.clone(),
        Some(secret_fingerprint(&resolved_secret)),
    );
    assert_conflict(guarded(&context, connector.group_id, Some(guard), None).await);
}

#[tokio::test]
async fn guard_rejects_added() {
    let (_tempdir, context) = test_context();
    let connector = connector();
    write_connector(&context, &connector).await;

    write_secret(&context, &secret("new-key")).await;
    seed_bucket(&context, connector.group_id).await;
    let guard = (connector.clone(), None);
    assert_conflict(guarded(&context, connector.group_id, Some(guard), None).await);
}

#[tokio::test]
async fn bucket_rejects_recreate() {
    let (_tempdir, context) = test_context();
    let realm_id = RealmId::from_bytes([6u8; 32]);
    let group_id = Ulid::generate();
    let expected = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let recreated = BucketInfo {
        created_at: SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1),
        ..expected.clone()
    };
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: b"bucket-a".to_vec().into(),
            value: recreated.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    assert_conflict(guarded(&context, group_id, None, Some(expected)).await);
}

#[tokio::test]
async fn reference_keeps_history() {
    // The prior version's hash-path entry survives while the new reference
    // version is written.
    let test_context = setup_driver_context().await;
    let context = &test_context.driver_context;
    let group_id = Ulid::generate();
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let node_id = iroh::SecretKey::generate().public();
    let user_id = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let expected_bucket = create_test_bucket(context, group_id, user_id, "bucket-a").await;

    let initial = drive(
        PutObjectOperation::new(PutObjectConfig {
            user_id,
            group_id,
            realm_id,
            node_id,
            request: PutObjectInput {
                bucket: "bucket-a".to_string(),
                key: "object.txt".to_string(),
                content_length: Some(5),
                body: Some(BackendStream::new(tokio_util::io::ReaderStream::new(
                    &b"hello"[..],
                ))),
            },
            expected_checksums: vec![],
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: None,
            routing: RoutingSnapshot::single(group_id),
        }),
        context,
    )
    .await
    .unwrap();
    let initial_hash: [u8; 32] = initial.location.get_blake3().unwrap().try_into().unwrap();

    let (server, endpoint) = spawn_reference_server("ref-data").await;
    let connector = create_http_connector(context, group_id, &endpoint).await;

    let result = stage(
        context,
        MaterializeReferenceInput {
            job_id: None,
            group_id,
            user_id,
            realm_id,
            node_id,
            connector_id: connector.connector_id,
            source_path: "folder/file.txt".to_string(),
            bucket: "bucket-a".to_string(),
            key: "object.txt".to_string(),
            expected_bucket,
            inherited_policies: Vec::new(),
            restrictions: None,
            mirrors: Vec::new(),
        },
    )
    .await
    .unwrap();

    server.abort();
    let _ = server.await;

    let blob_head_value = read_value(
        context,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new("bucket-a", "object.txt")
            .to_bytes()
            .unwrap(),
    )
    .await
    .expect("missing blob head entry");
    let head = CurrentVersionPointer::from_bytes(blob_head_value.as_ref()).unwrap();
    assert_eq!(head.version_id, result.version_id);
    assert!(head.generation >= result.version_id.timestamp_ms());

    let blob_version_value = read_value(
        context,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new("bucket-a", "object.txt", result.version_id)
            .to_bytes()
            .unwrap(),
    )
    .await
    .expect("missing blob version entry");
    let blob_version = BlobVersion::from_bytes(blob_version_value.as_ref()).unwrap();
    assert!(!blob_version.is_materialized());
    assert!(!blob_version.is_deleted());
    assert_eq!(blob_version.source_binding(), Some(&result.version_source));

    let historical_hash_path = read_value(
        context,
        PATHS_INDEX_KEYSPACE,
        HashIndex::new(
            initial_hash,
            initial.version_id,
            realm_id,
            group_id,
            node_id,
            "bucket-a",
            "object.txt",
        )
        .to_bytes()
        .unwrap(),
    )
    .await
    .expect("missing historical materialized hash path entry");
    assert!(historical_hash_path.is_empty());

    let group_usage = read_usage_counters(context, usage_group_key(group_id)).await;
    assert_eq!(group_usage.objects, 1);
    assert_eq!(group_usage.logical_bytes, 5);
    assert_eq!(group_usage.referenced_bytes, 8);
    let global_usage = read_usage_counters(context, global_group_key(group_id)).await;
    assert_eq!(global_usage.objects, 1);
    assert_eq!(global_usage.logical_bytes, 5);
    assert_eq!(global_usage.referenced_bytes, 8);

    // A recount from the stored rows books the same charges.
    drive(RebuildStatsOperation::new(), context).await.unwrap();
    assert_eq!(
        read_usage_counters(context, usage_group_key(group_id)).await,
        group_usage
    );
    assert_eq!(
        read_usage_counters(context, global_group_key(group_id)).await,
        global_usage
    );
}

#[tokio::test]
async fn reference_bypasses_quota() {
    let test_context = setup_driver_context().await;
    let context = &test_context.driver_context;
    let group_id = Ulid::generate();
    let realm_id = RealmId::from_bytes([8u8; 32]);
    let node_id = iroh::SecretKey::generate().public();
    let user_id = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let expected_bucket = create_test_bucket(context, group_id, user_id, "bucket-a").await;
    let (server, endpoint) = spawn_reference_server("ref-data").await;
    let connector = create_http_connector(context, group_id, &endpoint).await;

    let result = stage(
        context,
        MaterializeReferenceInput {
            job_id: None,
            group_id,
            user_id,
            realm_id,
            node_id,
            connector_id: connector.connector_id,
            source_path: "folder/file.txt".to_string(),
            bucket: "bucket-a".to_string(),
            key: "object.txt".to_string(),
            expected_bucket,
            inherited_policies: Vec::new(),
            restrictions: None,
            mirrors: Vec::new(),
        },
    )
    .await;

    server.abort();
    let _ = server.await;

    assert!(result.is_ok());
    let usage = read_usage_counters(context, usage_group_key(group_id)).await;
    assert_eq!(usage.logical_bytes, 0);
    assert_eq!(usage.referenced_bytes, 8);
}

#[tokio::test]
async fn reference_obeys_fence() {
    let (_tempdir, context) = test_context();
    let fence = StoragePurgeFence {
        job_id: JobId::from_bytes([11; 16]),
        scope: StoragePurgeScope::File {
            bucket: "bucket-a".to_string(),
            key: "object.txt".to_string(),
        },
    };
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: PURGE_FENCE_KEYSPACE,
            key: b"bucket-a".to_vec().into(),
            value: fence.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));

    let result = guarded(&context, connector().group_id, None, None).await;

    assert_eq!(
        result,
        Err(MaterializeReferenceError::Purge(PurgeFenceError::Suspended))
    );
}

#[tokio::test]
async fn reference_spares_tables() {
    // Nobody could delete a linked file from a table bucket again, so none is written there.
    use aruna_core::structs::storage::table_bucket::{TableBucket, bucket_key};
    let (_tempdir, context) = test_context();
    let group_id = connector().group_id;
    seed_bucket(&context, group_id).await;
    assert_eq!(guarded(&context, group_id, None, None).await, Ok(()));
    let table = TableBucket {
        incarnation: 1,
        created_at_ms: 0,
        created_by: seeded_bucket(group_id).created_by,
    };
    let (key, row) = (bucket_key("bucket-a"), table.to_bytes().unwrap());
    let storage = &context.storage_handle;
    aruna_runner::testing::write_value(storage, TABLE_BUCKET_KEYSPACE, key, row).await;

    let result = guarded(&context, group_id, None, None).await;

    assert_eq!(
        result,
        Err(MaterializeReferenceError::Purge(
            PurgeFenceError::TableBucket
        ))
    );
}

#[tokio::test]
async fn reference_reuses_version() {
    let test_context = setup_driver_context().await;
    let context = &test_context.driver_context;
    let group_id = Ulid::generate();
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let node_id = iroh::SecretKey::generate().public();
    let user_id = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let expected_bucket = create_test_bucket(context, group_id, user_id, "bucket-a").await;
    let (server, endpoint) = spawn_reference_server("ref-data").await;
    let connector = create_http_connector(context, group_id, &endpoint).await;
    let input = MaterializeReferenceInput {
        job_id: None,
        group_id,
        user_id,
        realm_id,
        node_id,
        connector_id: connector.connector_id,
        source_path: "folder/file.txt".to_string(),
        bucket: "bucket-a".to_string(),
        key: "object.txt".to_string(),
        expected_bucket,
        inherited_policies: Vec::new(),
        restrictions: None,
        mirrors: Vec::new(),
    };

    let first = stage(context, input.clone()).await.unwrap();
    let second = stage(context, input).await.unwrap();
    server.abort();
    let _ = server.await;

    assert_eq!(second.version_id, first.version_id);
    let pointer = read_value(
        context,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new("bucket-a", "object.txt")
            .to_bytes()
            .unwrap(),
    )
    .await
    .unwrap();
    let head = CurrentVersionPointer::from_bytes(pointer.as_ref()).unwrap();
    assert_eq!(head.version_id, first.version_id);
    assert!(head.generation >= first.version_id.timestamp_ms());
    let usage = read_usage_counters(context, usage_group_key(group_id)).await;
    assert_eq!(usage.referenced_bytes, 8);
}

// An item's further sources join its binding without a version id; a further source's
// connector that changed before the write commits refuses the write.
#[tokio::test]
async fn mirror_connector_guarded() {
    let test_context = setup_driver_context().await;
    let context = &test_context.driver_context;
    let group_id = Ulid::generate();
    let realm_id = RealmId::from_bytes([7; 32]);
    let node_id = iroh::SecretKey::generate().public();
    let user_id = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let bucket = create_test_bucket(context, group_id, user_id, "bucket-a").await;
    let (server, endpoint) = spawn_reference_server("ref-data").await;
    let connector = create_http_connector(context, group_id, &endpoint).await;
    let mirror = create_http_connector(context, group_id, &endpoint).await;
    let input = |key: &str, mirror: SourceConnector| MaterializeReferenceInput {
        job_id: None,
        group_id,
        user_id,
        realm_id,
        node_id,
        connector_id: connector.connector_id,
        source_path: "folder/file.txt".into(),
        bucket: "bucket-a".into(),
        key: key.into(),
        expected_bucket: bucket.clone(),
        inherited_policies: Vec::new(),
        restrictions: None,
        mirrors: vec![(mirror, "mirror/file.txt".into())],
    };
    let staged = stage(context, input("a.txt", mirror.clone()))
        .await
        .unwrap();
    let added = &staged.version_source.mirrors[0];
    assert_eq!(added.connector_id, Some(mirror.connector_id));
    assert_eq!(added.descriptor.source_path, "mirror/file.txt");
    assert_eq!(added.descriptor.version_selector, None);
    let mut replaced = mirror.clone();
    replaced.name = "replaced".to_string();
    let refused = stage(context, input("b.txt", replaced)).await;
    assert!(
        matches!(
            refused,
            Err(MaterializeReferenceError::Storage(
                StorageError::TransactionConflict
            ))
        ),
        "{refused:?}"
    );
    server.abort();
}

#[tokio::test]
async fn reference_resumes_version() {
    let test_context = setup_driver_context().await;
    let context = &test_context.driver_context;
    let group_id = Ulid::generate();
    let realm_id = RealmId::from_bytes([7; 32]);
    let node_id = iroh::SecretKey::generate().public();
    let user_id = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let bucket = create_test_bucket(context, group_id, user_id, "bucket-a").await;
    let (server, endpoint) = spawn_reference_server("ref-data").await;
    let connector = create_http_connector(context, group_id, &endpoint).await;
    let original = stage(
        context,
        MaterializeReferenceInput {
            job_id: None,
            group_id,
            user_id,
            realm_id,
            node_id,
            connector_id: connector.connector_id,
            source_path: "folder/file.txt".into(),
            bucket: "bucket-a".into(),
            key: "object.txt".into(),
            expected_bucket: bucket.clone(),
            inherited_policies: Vec::new(),
            restrictions: None,
            mirrors: Vec::new(),
        },
    )
    .await
    .unwrap();
    server.abort();
    let _ = server.await;
    let planned = Ulid::generate();
    let input = |size| ReferenceWrite {
        job_id: None,
        preassigned_version_id: Some(planned),
        group_id,
        user_id,
        realm_id,
        node_id,
        bucket: "bucket-a".into(),
        key: "object.txt".into(),
        expected_bucket: Some(bucket.clone()),
        version_source: original.version_source.clone(),
        metadata: SourceMetadata {
            content_length: size,
            ..original.source_metadata.clone()
        },
        inherited_policies: Vec::new(),
        connector_guard: None,
        mirror_guards: Vec::new(),
        restrictions: None,
    };
    assert_eq!(
        write_version(context, input(8)).await.unwrap(),
        (planned, true)
    );
    assert_ne!(planned, original.version_id);
    // The written version commits with its replication obligation.
    let record = LiveObligationRecord::new(
        node_id,
        AuthContext {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        "bucket-a".into(),
        "object.txt".into(),
        planned,
        false,
    );
    let key = live_obligation_key(&record).unwrap();
    let obligation = read_value(context, REPLICATION_OBLIGATION_KEYSPACE, key.to_vec()).await;
    assert!(obligation.is_some(), "the reference has no obligation");
    assert_eq!(
        write_version(context, input(8)).await.unwrap(),
        (planned, false)
    );
    assert!(write_version(context, input(9)).await.is_err());
    assert_eq!(
        read_usage_counters(context, usage_group_key(group_id))
            .await
            .referenced_bytes,
        16
    );
}

#[tokio::test]
async fn reference_releases_observation() {
    // A reference written over a head observation takes its place, so the
    // observation stops being charged and a recount agrees.
    use crate::staging::offer::run::offer_directory;
    use crate::staging::offered_directory::OfferDirectoryInput;
    use aruna_core::structs::execution::staging::PortableSourceDescriptor;

    let test_context = setup_driver_context().await;
    let context = &test_context.driver_context;
    let root = tempdir().unwrap();
    std::fs::write(root.path().join("data.bin"), b"offered").unwrap();
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let offer = OfferDirectoryInput {
        bucket: "offered".to_string(),
        root: root.path().to_str().unwrap().to_string(),
        group_id: Ulid::generate(),
        realm_id,
        node_id: iroh::SecretKey::generate().public(),
        user_id: aruna_core::user::id::UserId::new(Ulid::generate(), realm_id),
    };
    drive(offer_directory(offer.clone()), context)
        .await
        .unwrap();

    let write = ReferenceWrite {
        job_id: None,
        preassigned_version_id: None,
        group_id: offer.group_id,
        user_id: offer.user_id,
        realm_id,
        node_id: offer.node_id,
        bucket: offer.bucket.clone(),
        key: "data.bin".to_string(),
        expected_bucket: None,
        version_source: VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: PortableSourceDescriptor {
                kind: SourceConnectorKind::Http,
                public_config: HashMap::new(),
                source_path: "folder/file.txt".to_string(),
                version_selector: None,
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: Some(Ulid::generate()),
            mirrors: Vec::new(),
        },
        metadata: SourceMetadata {
            content_length: 4,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        },
        inherited_policies: Vec::new(),
        connector_guard: None,
        restrictions: None,
        mirror_guards: Vec::new(),
    };
    write_version(context, write).await.unwrap();

    let usage = read_usage_counters(context, usage_group_key(offer.group_id)).await;
    assert_eq!((usage.objects, usage.referenced_bytes), (1, 4));
    drive(RebuildStatsOperation::new(), context).await.unwrap();
    assert_eq!(
        read_usage_counters(context, usage_group_key(offer.group_id)).await,
        usage
    );
}

// A reference written on a member records its source root, as a received one does, also when
// a copy names the root by digest only.
#[tokio::test]
async fn reference_records_root() {
    use crate::connectors::root_record::root_write;
    use crate::distribution::test_record::{binding, record};
    use crate::distribution::test_store::{install, range};
    use aruna_core::keyspaces::{DISTRIBUTION_KEYSPACE, SOURCE_ROOT_KEYSPACE};
    use aruna_core::structs::storage::distribution::source_root::root_key;
    use aruna_runner::testing::write_value;

    for copied in [false, true] {
        let (_tempdir, context) = test_context();
        let handle = &context.storage_handle;
        let (snapshot, stored) = record(true);
        let set_id = snapshot.set_id();
        // Member 2 of the test set coordinates the key "object.txt".
        let mut bucket = seeded_bucket(snapshot.config.owner_group);
        bucket.distribution = Some(binding(&snapshot, 2, 5));
        let bytes = bucket.to_bytes().unwrap();
        write_value(handle, S3_BUCKET_KEYSPACE, b"bucket-a".to_vec(), bytes).await;
        let set_key = set_id.to_bytes().to_vec();
        write_value(handle, DISTRIBUTION_KEYSPACE, set_key, stored).await;
        install(handle, set_id, &[range(1, "", None)]).await;
        let mut write = pure_write().write;
        write.group_id = bucket.group_id;
        let root = SourceRoot {
            kind: SourceConnectorKind::S3,
            public_config: connector().source_config().into_iter().collect(),
            namespace: None,
        };
        if copied {
            let (key_space, key, value) = root_write(&root).unwrap();
            write_value(handle, key_space, key, value).await;
            let compact = RootEntry::compact(&write.version_source).unwrap();
            write.version_source = compact.unwrap().0;
        }

        write_version(&context, write).await.unwrap();

        let key = root_key(set_id, &root.digest().unwrap());
        let found = read_value(&context, SOURCE_ROOT_KEYSPACE, key).await;
        assert_eq!(SourceRoot::from_bytes(&found.unwrap()).unwrap(), root);
    }
}

fn pure_write() -> WriteReferenceOperation {
    let realm_id = RealmId::from_bytes([6u8; 32]);
    let metadata = SourceMetadata {
        content_length: 1,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    let resolved = connector();
    let version_source = build_source_binding(
        StagingStrategy::Reference,
        &resolved,
        &metadata,
        "a".to_string(),
        None,
        Some(resolved.connector_id),
    );
    let write = ReferenceWrite {
        job_id: None,
        preassigned_version_id: None,
        group_id: resolved.group_id,
        user_id: aruna_core::user::id::UserId::local(Ulid::from_bytes([3; 16]), realm_id),
        realm_id,
        node_id: iroh::SecretKey::from_bytes(&[4; 32]).public(),
        bucket: "bucket-a".into(),
        key: "object.txt".into(),
        expected_bucket: None,
        version_source,
        metadata,
        inherited_policies: Vec::new(),
        connector_guard: None,
        mirror_guards: Vec::new(),
        restrictions: None,
    };
    WriteReferenceOperation::new(write, SystemTime::UNIX_EPOCH, Ulid::from_bytes([5; 16]))
}

// The write reads the bucket's fences, then the bucket, in its transaction; a missing bucket
// is a conflict.
#[test]
fn missing_bucket_conflicts() {
    let mut operation = pure_write();
    assert_eq!(operation.transaction(), TransactionMode::Write);
    let fence = IoCall::Read(fence_rows("bucket-a"));
    assert_eq!(operation.first(), Ok(Next::Call(fence)));
    let bucket = read_row(S3_BUCKET_KEYSPACE, b"bucket-a".to_vec());
    let absent = || IoResult::Values(vec![None]);
    let free = IoResult::Values(vec![None, None]);
    assert_eq!(operation.next(free), Ok(Next::Call(bucket)));
    assert_conflict(operation.next(absent()).map(|_| ()));
}

fn at_head() -> WriteReferenceOperation {
    let mut operation = pure_write();
    operation.state = WriteState::Pointer;
    operation.binding = None;
    operation
}

// A new head writes its rows one by one, updates usage and wakes the snapshot publisher
// after the commit.
#[test]
fn head_wakes_publisher() {
    let mut operation = at_head();
    let absent = IoResult::Values(vec![None, None]);
    assert!(matches!(
        operation.next(absent),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let written = || {
        IoResult::Event(Box::new(Event::Storage(StorageEvent::WriteResult {
            key: Vec::new().into(),
        })))
    };
    let mut next = operation.next(written());
    while matches!(next, Ok(Next::Call(IoCall::Effect(_)))) {
        next = operation.next(written());
    }
    assert!(matches!(next, Ok(Next::Call(IoCall::AddUsage { .. }))));
    assert!(matches!(
        operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    let Ok(Next::Then { output, calls }) = operation.next(IoResult::Done) else {
        panic!("expected the version and the wake");
    };
    assert_eq!(output, (Ulid::from_bytes([5; 16]), true));
    assert_eq!(calls.len(), 2);
}

// A head that already references the same observation keeps it and changes nothing.
#[test]
fn same_head_kept() {
    let mut operation = at_head();
    let held = Ulid::from_bytes([8; 16]);
    let pointer = CurrentVersionPointer::new(held).to_bytes().unwrap();
    let stored = IoResult::Values(vec![Some(pointer.into()), None]);
    assert!(matches!(
        operation.next(stored),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    let version = BlobVersion::reference(
        operation.write.version_source.clone(),
        operation.write.metadata.clone(),
        SystemTime::UNIX_EPOCH,
        operation.write.user_id,
        SystemTime::UNIX_EPOCH,
    );
    let current = IoResult::Values(vec![Some(version.to_bytes().unwrap().into())]);
    assert_eq!(operation.next(current), Ok(Next::Done((held, false))));
}

// `If-Match` keeps or replaces only a live head it matches; without a head it refuses.
#[test]
fn checks_head_etag() {
    use aruna_core::structs::checksum::HASH_MD5;
    use aruna_core::structs::storage::backend_import::ObjectIfMatch;
    use aruna_core::structs::storage::blob::{BackendLocation, BackendRef};
    use aruna_core::structs::storage::format::EncodingClass;

    let refused = Err(MaterializeReferenceError::PreconditionFailed);
    let held = Ulid::from_bytes([8; 16]);
    let pointer = CurrentVersionPointer::new(held).to_bytes().unwrap();
    let guarded = |condition| {
        let mut operation = at_head();
        operation.write.metadata.etag = Some("tag".to_string());
        operation.condition = WritePrecondition {
            create_only: false,
            if_match: Some(condition),
        };
        operation
    };
    let mut operation = guarded(ObjectIfMatch::Any);
    let absent = IoResult::Values(vec![None, None]);
    assert_eq!(operation.next(absent).map(|_| ()), refused);

    // The same reference as the head is kept when the condition holds.
    for (condition, kept) in [
        (ObjectIfMatch::Any, true),
        (ObjectIfMatch::Strong("tag".to_string()), true),
        (ObjectIfMatch::Strong("other".to_string()), false),
        (ObjectIfMatch::Weak, false),
    ] {
        let mut operation = guarded(condition);
        let stored = IoResult::Values(vec![Some(pointer.clone().into()), None]);
        operation.next(stored).unwrap();
        let version = BlobVersion::reference(
            operation.write.version_source.clone(),
            operation.write.metadata.clone(),
            SystemTime::UNIX_EPOCH,
            operation.write.user_id,
            SystemTime::UNIX_EPOCH,
        );
        let current = IoResult::Values(vec![Some(version.to_bytes().unwrap().into())]);
        match kept {
            true => assert_eq!(operation.next(current), Ok(Next::Done((held, false)))),
            false => assert_eq!(operation.next(current).map(|_| ()), refused),
        }
    }

    // A stored head is compared by the MD5 of its location.
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: String::new(),
        storage_bucket: String::new(),
        backend_path: "object.txt".to_string(),
        ulid: held,
        format: Default::default(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 1,
        hashes: HashMap::from([(HASH_MD5.to_string(), vec![1u8; 16])]),
    };
    for (tag, replaced) in [(hex::encode([1u8; 16]), true), ("other".to_string(), false)] {
        let mut operation = guarded(ObjectIfMatch::Strong(tag));
        let stored = IoResult::Values(vec![Some(pointer.clone().into()), None]);
        operation.next(stored).unwrap();
        let version = BlobVersion::materialized(
            [6u8; 32],
            BackendRef::node_default(),
            EncodingClass::Raw,
            SystemTime::UNIX_EPOCH,
            operation.write.user_id,
            None,
        );
        let current = IoResult::Values(vec![Some(version.to_bytes().unwrap().into())]);
        assert!(matches!(
            operation.next(current),
            Ok(Next::Call(IoCall::Read(_)))
        ));
        let read = IoResult::Values(vec![Some(location.to_bytes().unwrap().into())]);
        let turn = operation.next(read);
        match replaced {
            true => assert!(turn.is_ok(), "{turn:?}"),
            false => assert_eq!(turn.map(|_| ()), refused),
        }
    }
}

fn materialize_input() -> MaterializeReferenceInput {
    let write = pure_write().write;
    MaterializeReferenceInput {
        group_id: write.group_id,
        user_id: write.user_id,
        realm_id: write.realm_id,
        node_id: write.node_id,
        connector_id: connector().connector_id,
        source_path: "a".to_string(),
        bucket: write.bucket,
        key: write.key,
        expected_bucket: seeded_bucket(write.group_id),
        inherited_policies: Vec::new(),
        restrictions: None,
        mirrors: Vec::new(),
        job_id: None,
    }
}

// A materialization heads the source, then writes the reference, each as a child.
#[test]
fn materialize_runs_children() {
    use aruna_core::calls::ChildOutcome;
    let version_id = Ulid::from_bytes([5; 16]);
    let mut operation =
        MaterializeReferenceOperation::new(materialize_input(), SystemTime::UNIX_EPOCH, version_id);
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let metadata = pure_write().write.metadata;
    let head: Result<HeadSourceResult, HeadSourceError> = Ok(HeadSourceResult {
        connector: connector(),
        secret_fingerprint: None,
        metadata: metadata.clone(),
    });
    let write = operation.next(IoResult::Child(ChildOutcome::new(head)));
    assert!(matches!(write, Ok(Next::Call(IoCall::Child(_)))));
    let written: Result<(Ulid, bool), MaterializeReferenceError> = Ok((version_id, true));
    let Ok(Next::Done(result)) = operation.next(IoResult::Child(ChildOutcome::new(written))) else {
        panic!("expected the materialized reference");
    };
    assert_eq!(result.version_id, version_id);
    assert_eq!(result.source_metadata, metadata);
}

// A failed head is the materialization's error.
#[test]
fn head_failure_surfaces() {
    use aruna_core::calls::ChildOutcome;
    use aruna_core::errors::SourceResolutionError;
    let mut operation = MaterializeReferenceOperation::new(
        materialize_input(),
        SystemTime::UNIX_EPOCH,
        Ulid::nil(),
    );
    operation.first().unwrap();
    let failed: Result<HeadSourceResult, HeadSourceError> =
        Err(SourceResolutionError::NotFound.into());
    assert_eq!(
        operation.next(IoResult::Child(ChildOutcome::new(failed))),
        Err(HeadSourceError::Resolve(SourceResolutionError::NotFound).into())
    );
}
