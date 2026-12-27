//! Tests queueing of blob replication jobs and live copy obligations.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    NODE_STATE_KEYSPACE, RELATIONSHIP_IN_KEYSPACE, RELATIONSHIP_OUT_KEYSPACE,
    REPLICATION_OBLIGATION_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::plugin_runs::{SourceEvent, SourceKind};
use aruna_core::structs::sync_relationship::{SyncMode, SyncRelationship, SyncState};
use aruna_core::time::unix_timestamp_millis;
use aruna_core::types::Value;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{RowChanges, child_changes, read_value};
use aruna_runner::testing::{assert_serial, run_between};
use aruna_storage::storage::handle::StorageHandle;
use byteview::ByteView;

use super::super::drain::{
    AdvanceCursorOperation, BlobDrainResult, BlobJobScan, JobRelationshipsOperation,
    LoadAuthOperation, ProcessBatchOperation, REPLICATION_CURSOR_KEY, ReplicationScanCursor,
    ScanJobsOperation, SourceRefusal, StoreRelationshipOperation, job_source_auth, mark_failure,
    mark_progress, mark_success, reschedule_row,
};
use super::super::page::deliver::MetadataPages;
use super::super::retire::{BlobJobOutcome, RetireJobOperation};

/// Whether any job or live obligation is queued.
async fn blob_jobs_exist(storage: &StorageHandle) -> Result<bool, BlobQueueError> {
    for key_space in [REPLICATION_OBLIGATION_KEYSPACE, REPLICATION_JOB_KEYSPACE] {
        let (rows, _) =
            aruna_storage::scan::iter_prefix_page(storage, key_space, None, None, 1, None)
                .await
                .map_err(|error| BlobQueueError::Storage(StorageError::ReadError(error)))?;
        if !rows.is_empty() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Retires through the operation at the current time, as the drain does.
async fn retire_job(
    context: &DriverContext,
    key: Vec<u8>,
    job: &BlobJobRecord,
    outcome: &BlobJobOutcome,
) -> Result<(), BlobQueueError> {
    let now_ms = unix_timestamp_millis();
    drive(
        RetireJobOperation::new(key, job.clone(), outcome, now_ms),
        context,
    )
    .await
}

/// Reschedules a failed job through the shared settle, as the drain does.
async fn reschedule_job(
    context: &DriverContext,
    key: Vec<u8>,
    job: &BlobJobRecord,
) -> Result<(), BlobQueueError> {
    let (row, _) = reschedule_row(key, job, "unavailable".to_string(), 7)?;
    let settle = aruna_core::rows::SettleRowsOperation::new(vec![row]);
    Ok(drive(settle, context).await?)
}
use super::super::obligations::{
    DeleteObligationOperation, LiveRepairResult, LiveRepairWrite, OBLIGATION_BATCH_SIZE,
    ProcessObligationsOperation, REPLICATION_JOB_LIMIT, REPLICATION_PAGE_SIZE,
    REPLICATION_RELATIONSHIP_LIMIT, ReadRelationshipsOperation, RelationshipPage,
    RetireObligationsOperation, WriteJobsOperation, WriteObligationOperation,
};
use super::super::version_replication::SourceAuthorization;
use aruna_runner::testing::test_context;

async fn process_blob_batch(context: &DriverContext) -> Result<BlobDrainResult, BlobQueueError> {
    let drain = ProcessBatchOperation::new(
        MetadataPages,
        aruna_runner::driver::node_routing(context),
        context.node_and_realm(),
    );
    drive(drain, context).await
}

async fn process_live_obligations(
    context: &DriverContext,
) -> Result<LiveRepairResult, BlobQueueError> {
    drive(ProcessObligationsOperation::new(), context).await
}

async fn store_relationship(
    context: &DriverContext,
    relationship: SyncRelationship,
) -> Result<bool, String> {
    let store = StoreRelationshipOperation::new(relationship);
    let stored = drive(store, context).await;
    stored.map_err(|error| error.to_string())?
}

async fn load_source_authorization(
    context: &DriverContext,
    auth: AuthContext,
    source_node: NodeId,
    bucket: &str,
) -> Result<SourceAuthorization, SourceRefusal> {
    let load = LoadAuthOperation::new(auth, source_node, bucket);
    drive(load, context).await.expect("the check runs")
}

async fn read_replication_cursor(
    storage: &StorageHandle,
) -> Result<ReplicationScanCursor, BlobQueueError> {
    let read = StorageEffect::Read {
        key_space: NODE_STATE_KEYSPACE,
        key: REPLICATION_CURSOR_KEY.to_vec().into(),
        txn_id: None,
    };
    match storage.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(value
            .and_then(|value| postcard::from_bytes(value.as_ref()).ok())
            .unwrap_or_default()),
        other => Err(BlobQueueError::UnexpectedEvent(other.label().to_string())),
    }
}

async fn advance_replication_cursor(
    storage: &StorageHandle,
    candidate: ReplicationScanCursor,
) -> Result<(), BlobQueueError> {
    let context = test_context(storage.clone());
    drive(AdvanceCursorOperation::new(candidate), &context).await
}

async fn scan_due_jobs(
    storage: &StorageHandle,
    now_ms: u64,
    limit: usize,
) -> Result<BlobJobScan, BlobQueueError> {
    let context = test_context(storage.clone());
    drive(ScanJobsOperation::new(now_ms, limit), &context).await
}

async fn read_job_relationships(
    storage: &StorageHandle,
    jobs: &[(Vec<u8>, BlobJobRecord)],
) -> Result<std::collections::HashMap<(String, Ulid), SyncRelationship>, BlobQueueError> {
    let context = test_context(storage.clone());
    drive(JobRelationshipsOperation::new(jobs), &context).await
}

async fn write_rows(
    storage: &StorageHandle,
    writes: Vec<(
        &'static str,
        aruna_core::types::Key,
        aruna_core::types::Value,
    )>,
) -> Result<(), BlobQueueError> {
    let write = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    match storage.send_storage_effect(write).await {
        Event::Storage(StorageEvent::BatchWriteResult { .. }) => Ok(()),
        other => Err(BlobQueueError::UnexpectedEvent(other.label().to_string())),
    }
}

async fn write_blob_job(
    storage: &StorageHandle,
    job: &BlobJobRecord,
) -> Result<(), BlobQueueError> {
    write_rows(storage, vec![blob_job_entry(job)?]).await
}

async fn reschedule_blob_job(
    storage: &StorageHandle,
    key: Vec<u8>,
    job: &BlobJobRecord,
    error: String,
) -> Result<u64, BlobQueueError> {
    let (row, due) = reschedule_row(key, job, error, unix_timestamp_millis())?;
    write_rows(storage, row.write.into_iter().collect()).await?;
    Ok(due)
}

/// Every outgoing relationship of a bucket.
async fn read_relationships(
    storage: &StorageHandle,
    bucket: &str,
) -> Result<Vec<SyncRelationship>, BlobQueueError> {
    let mut after = None;
    let mut relationships = Vec::new();
    loop {
        let page = read_relationships_limit(storage, bucket, after, REPLICATION_PAGE_SIZE).await?;
        relationships.extend(page.values.into_iter().map(|(_, value)| value));
        after = page.next;
        if after.is_none() {
            return Ok(relationships);
        }
    }
}

async fn read_relationships_limit(
    storage: &StorageHandle,
    bucket: &str,
    start: Option<Vec<u8>>,
    limit: usize,
) -> Result<RelationshipPage, BlobQueueError> {
    let context = test_context(storage.clone());
    let read = ReadRelationshipsOperation::new(bucket, start, limit);
    drive(read, &context).await
}

async fn write_live_jobs(
    storage: &StorageHandle,
    obligation: &LiveObligationRecord,
    relationships: Option<&RelationshipPage>,
    members: Vec<BlobJobRecord>,
) -> Result<LiveRepairWrite, BlobQueueError> {
    let context = test_context(storage.clone());
    let write = WriteJobsOperation::new(obligation, relationships, members);
    drive(write, &context).await
}

async fn store_obligation(
    storage: &StorageHandle,
    record: &LiveObligationRecord,
) -> Result<(), BlobQueueError> {
    let context = test_context(storage.clone());
    drive(WriteObligationOperation::new(record.clone()), &context).await
}

async fn delete_live_obligation(
    storage: &StorageHandle,
    key: Vec<u8>,
    expected: Option<&LiveReplicationContinuation>,
) -> Result<(), BlobQueueError> {
    let context = test_context(storage.clone());
    let delete = DeleteObligationOperation::new(key, expected.cloned());
    drive(delete, &context).await
}

async fn retire_obligations(
    storage: &StorageHandle,
    obligations: Vec<(Vec<u8>, Option<LiveReplicationContinuation>)>,
    jobs: Vec<BlobJobRecord>,
    cursor: (Option<Vec<u8>>, Option<Vec<u8>>),
) -> Result<(), BlobQueueError> {
    let context = test_context(storage.clone());
    drive(
        RetireObligationsOperation::new(obligations, jobs, cursor),
        &context,
    )
    .await
}
use super::super::version_replication::SourceAuthorizationError;
use crate::replication::mirror_repair::status::StoreStatusOperation;
use aruna_core::effects::Effect;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BLOB_VERSIONS_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use aruna_core::live_version::{LiveVersionInput, LiveVersionOperation};
use aruna_core::request_policy::{PolicyKind, RequestPolicy};
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use aruna_core::structs::execution::staging::{
    PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, PathRestriction, Permission};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId,
};
use aruna_core::structs::storage::blob::{
    BackendRef, BlobVersion, BucketInfo, VersionKey, object_permission_path,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::replication::{ArunaArn, ReplicationItemError};
use aruna_core::structs::storage::replication_queue::MemberTarget;
use aruna_core::structs::storage::replication_queue::ReplicateScopeTarget;
use aruna_core::structs::storage::replication_queue::{
    BlobJobRecord, LiveObligationRecord, LiveReplicationContinuation, RelationshipJobTarget,
    blob_job_entry, blob_job_key, build_live_obligation, continuation_newer, live_obligation_entry,
    live_obligation_key, queued_prefixes, relationship_job,
};
use aruna_core::structs::storage::replication_queue::{
    ReferenceAdvance, ReplicationMode, SyncOrigin,
};
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::sync_relationship::{
    ReferenceHandling, SyncStatusSnapshot, sync_relationship_key,
};
use aruna_core::task::{TaskEvent, TaskKey};
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use aruna_storage::storage::memory::MemoryStorage;
use std::time::{Duration, SystemTime};

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn realm() -> RealmId {
    RealmId::from_bytes([9u8; 32])
}

fn user() -> UserId {
    UserId::local(Ulid::from_parts(1, 1), realm())
}

fn auth_context() -> AuthContext {
    AuthContext::new(user(), realm())
}

fn reference_advance() -> ReferenceAdvance {
    ReferenceAdvance {
        generation: 2,
        predecessor: Ulid::from_parts(1, 1),
    }
}

fn on_demand_input() -> ReplicateScopeInput {
    ReplicateScopeInput {
        bucket: "bucket".to_string(),
        target: ReplicateScopeTarget::Object {
            key: "key".to_string(),
        },
        target_node_id: node(2),
        auth_context: auth_context(),
        replicate_delete_markers: true,
        mode: ReplicationMode::OnDemand,
    }
}

#[test]
fn queued_prefixes_match() {
    let [live, on_demand, obligations] = queued_prefixes("bucket").unwrap();
    let job = blob_job_key(&BlobJobRecord::new(
        on_demand_input(),
        None,
        42,
        Ulid::generate(),
    ))
    .unwrap();
    assert!(job.starts_with(&on_demand.1) && !job.starts_with(&live.1));
    let other = queued_prefixes("bucke").unwrap();
    assert!(!job.starts_with(&other[1].1));
    let obligation = LiveObligationRecord {
        local_node_id: node(1),
        auth_context: auth_context(),
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        version_id: Ulid::from_parts(1, 1),
        delete_marker: false,
        origin: None,
        upstream_sources: Vec::new(),
        continuation: None,
        reference_advance: None,
    };
    let key = live_obligation_key(&obligation).unwrap();
    assert!(key.starts_with(&obligations.1));
}

async fn read_jobs(storage: &StorageHandle) -> Vec<(Vec<u8>, BlobJobRecord)> {
    match storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: REPLICATION_JOB_KEYSPACE,
            prefix: None,
            start: None,
            limit: REPLICATION_RELATIONSHIP_LIMIT,
            txn_id: None,
        })
        .await
    {
        // A row that does not decode stays queued; only readable jobs are returned.
        Event::Storage(StorageEvent::IterResult { values, .. }) => values
            .into_iter()
            .filter_map(|(key, value)| {
                let job = BlobJobRecord::from_bytes(&value).ok()?;
                Some((key.to_vec(), job))
            })
            .collect(),
        other => panic!("unexpected storage event: {other:?}"),
    }
}

async fn write_queue_record(
    storage: &StorageHandle,
    key_space: &'static str,
    key: Vec<u8>,
    value: Vec<u8>,
) {
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key: aruna_core::types::Value::from(key),
            value: aruna_core::types::Value::from(value),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected raw queue write event: {other:?}"),
    }
}

async fn write_corrupt_job(storage: &StorageHandle, key: &str) {
    write_queue_record(
        storage,
        REPLICATION_JOB_KEYSPACE,
        key.as_bytes().to_vec(),
        Vec::new(),
    )
    .await;
}

async fn write_corrupt_obligation(storage: &StorageHandle, key: &str) {
    write_queue_record(
        storage,
        REPLICATION_OBLIGATION_KEYSPACE,
        key.as_bytes().to_vec(),
        Vec::new(),
    )
    .await;
}

async fn write_bucket(storage: &StorageHandle, bucket: &str) {
    let info = BucketInfo {
        group_id: Ulid::from_parts(2, 2),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: user(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: aruna_core::keyspaces::S3_BUCKET_KEYSPACE,
            key: bucket.as_bytes().to_vec().into(),
            value: info.to_bytes().expect("bucket info serializes").into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected bucket write event: {other:?}"),
    }
}

async fn write_auth_docs(storage: &StorageHandle, group_id: Ulid) {
    let actor = Actor {
        node_id: node(1),
        user_id: user(),
        realm_id: realm(),
    };
    // Policy loading fails closed without the realm config document.
    write_queue_record(
        storage,
        REALM_CONFIG_KEYSPACE,
        realm().as_bytes().to_vec(),
        RealmConfigDocument::default_for_realm(realm(), Vec::new())
            .to_bytes(&actor)
            .unwrap(),
    )
    .await;
    write_queue_record(
        storage,
        AUTH_KEYSPACE,
        realm().as_bytes().to_vec(),
        RealmAuthorizationDocument::default_realm_doc(realm())
            .to_bytes(&actor)
            .unwrap(),
    )
    .await;
    write_queue_record(
        storage,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        GroupAuthorizationDocument::default_group_doc(user(), realm(), group_id)
            .to_bytes(&actor)
            .unwrap(),
    )
    .await;
}

// Policy loading resolves the group record before group policies apply.
async fn write_group(storage: &StorageHandle, group_id: Ulid) {
    let actor = Actor {
        node_id: node(1),
        user_id: user(),
        realm_id: realm(),
    };
    let auth = GroupAuthorizationDocument::default_group_doc(user(), realm(), group_id);
    let group = Group {
        display_name: "replication-group".to_string(),
        group_id,
        realm_id: realm(),
        roles: auth.roles.keys().copied().collect(),
        owner: user(),
    };
    write_queue_record(
        storage,
        GROUP_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group.to_bytes(&actor).unwrap(),
    )
    .await;
}

async fn write_group_policy(storage: &StorageHandle, group_id: Ulid, expression: &str) {
    let actor = Actor {
        node_id: node(1),
        user_id: user(),
        realm_id: realm(),
    };
    let mut document = GroupAuthorizationDocument::default_group_doc(user(), realm(), group_id);
    document.policies.push(RequestPolicy {
        policy_id: Ulid::from_parts(7, 7),
        name: "replication-policy".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: expression.to_string(),
        enabled: true,
    });
    write_queue_record(
        storage,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        document.to_bytes(&actor).unwrap(),
    )
    .await;
}

fn relationship(
    id: u128,
    target: u8,
    prefix: Option<&str>,
    replicate_deletes: bool,
) -> SyncRelationship {
    let source = match prefix {
        Some(prefix) => ArunaArn::s3_object_prefix(realm(), node(1), "bucket", prefix).unwrap(),
        None => ArunaArn::s3_bucket(realm(), node(1), "bucket").unwrap(),
    };
    SyncRelationship {
        id: Ulid::from(id),
        source,
        target: ArunaArn::s3_bucket(realm(), node(target), "bucket").unwrap(),
        mode: SyncMode::Continuous,
        reference_handling: Default::default(),
        reference_serving: false,
        replicate_deletes,
        created_by: user(),
        created_at: SystemTime::UNIX_EPOCH,
        state: SyncState::Enabled,
        status: SyncStatusSnapshot::default(),
    }
}

fn sync_link(
    id: u128,
    source_node: u8,
    source_bucket: &str,
    target_node: u8,
    target_bucket: &str,
) -> SyncRelationship {
    SyncRelationship {
        id: Ulid::from(id),
        source: ArunaArn::s3_bucket(realm(), node(source_node), source_bucket).unwrap(),
        target: ArunaArn::s3_bucket(realm(), node(target_node), target_bucket).unwrap(),
        mode: SyncMode::Continuous,
        reference_handling: Default::default(),
        reference_serving: false,
        replicate_deletes: true,
        created_by: user(),
        created_at: SystemTime::UNIX_EPOCH,
        state: SyncState::Enabled,
        status: SyncStatusSnapshot::default(),
    }
}

async fn write_relationship(storage: &StorageHandle, relationship: &SyncRelationship) {
    let bucket = relationship.source.bucket().unwrap();
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: RELATIONSHIP_OUT_KEYSPACE,
            key: sync_relationship_key(bucket, relationship.id).into(),
            value: relationship.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected relationship write event: {other:?}"),
    }
}

async fn write_inbound(storage: &StorageHandle, relationship: &SyncRelationship) {
    let bucket = relationship.target.bucket().unwrap();
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: RELATIONSHIP_IN_KEYSPACE,
            key: sync_relationship_key(bucket, relationship.id).into(),
            value: relationship.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected inbound relationship write event: {other:?}"),
    }
}

async fn write_materialized_version(
    storage: &StorageHandle,
    bucket: &str,
    key: &str,
    version_id: Ulid,
) {
    let version = BlobVersion::materialized(
        [7u8; 32],
        BackendRef::node_default(),
        EncodingClass::Raw,
        SystemTime::UNIX_EPOCH,
        user(),
        None,
    );
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new(bucket, key, version_id)
                .to_bytes()
                .unwrap()
                .into(),
            value: version.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected version write event: {other:?}"),
    }
}

async fn write_live_obligation(storage: &StorageHandle, version_id: Ulid) {
    let Effect::Storage(effect) = build_live_obligation(
        node(1),
        auth_context(),
        "bucket".to_string(),
        "key".to_string(),
        version_id,
        false,
        None,
    )
    .expect("obligation effect builds") else {
        panic!("expected storage effect");
    };
    match storage.send_storage_effect(effect).await {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected obligation write event: {other:?}"),
    }
}

async fn read_obligations(storage: &StorageHandle) -> Vec<LiveObligationRecord> {
    match storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: REPLICATION_OBLIGATION_KEYSPACE,
            prefix: None,
            start: None,
            limit: 16,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values
            .into_iter()
            .map(|(_, value)| LiveObligationRecord::from_bytes(&value).expect("obligation decodes"))
            .collect(),
        other => panic!("unexpected storage event: {other:?}"),
    }
}

async fn repair_live(storage: &StorageHandle) {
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
    process_live_obligations(&context)
        .await
        .expect("live obligation repairs");
}

#[tokio::test]
async fn queue_persists_first() {
    let storage = MemoryStorage::open();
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

    let result = drive(QueueBlobOperation::new(on_demand_input(), None), &context)
        .await
        .expect("queue operation succeeds after durable write");

    assert_eq!(result.queued, 1);
    assert!(!result.scheduled);
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1.input.mode, ReplicationMode::OnDemand);
}

#[tokio::test]
async fn duplicate_requests_coalesce() {
    let storage = MemoryStorage::open();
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

    drive(QueueBlobOperation::new(on_demand_input(), None), &context)
        .await
        .expect("first queue succeeds");
    drive(QueueBlobOperation::new(on_demand_input(), None), &context)
        .await
        .expect("second queue succeeds");

    assert_eq!(read_jobs(&storage).await.len(), 1);
}

#[tokio::test]
async fn enqueue_renews_id() {
    // Jobs built in one millisecond differ by id; an enqueue that writes the row again gets
    // a new one, while a preferred queued job keeps its own (`duplicate_preserves_retry`).
    let first = BlobJobRecord::new(on_demand_input(), None, 7, Ulid::generate());
    let second = BlobJobRecord::new(on_demand_input(), None, 7, Ulid::generate());
    assert_ne!(first.job_id, second.job_id);
    let storage = MemoryStorage::open();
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
    let queue = || drive(QueueBlobOperation::new(on_demand_input(), None), &context);
    queue().await.expect("first queue succeeds");
    let queued = read_jobs(&storage).await[0].1.job_id;
    queue().await.expect("second queue succeeds");
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_ne!(jobs[0].1.job_id, queued);
}

#[tokio::test]
async fn retire_keeps_replaced() {
    // A retirement deletes the row only while it holds the retired job: a row an enqueue
    // wrote again during the run stays for its own run.
    let storage = MemoryStorage::open();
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
    let retired = BlobJobRecord::new(on_demand_input(), None, 7, Ulid::generate());
    let replaced = BlobJobRecord::new(on_demand_input(), None, 7, Ulid::generate());
    let key = blob_job_key(&retired).unwrap().to_vec();
    write_queue_record(
        &storage,
        REPLICATION_JOB_KEYSPACE,
        key.clone(),
        replaced.to_bytes().unwrap(),
    )
    .await;

    retire_job(&context, key.clone(), &retired, &BlobJobOutcome::Retired)
        .await
        .expect("retires");
    assert_eq!(
        read_jobs(&storage).await,
        vec![(key.clone(), replaced.clone())]
    );

    retire_job(&context, key, &replaced, &BlobJobOutcome::Retired)
        .await
        .expect("retires");
    assert!(read_jobs(&storage).await.is_empty());
}

#[tokio::test]
async fn reschedule_keeps_replaced() {
    // A failed run writes its job back only while the row holds it: a row an enqueue wrote
    // again during the run keeps its own id, request and due time.
    let storage = MemoryStorage::open();
    let context = plain_context(&storage);
    let failed = BlobJobRecord::new(on_demand_input(), None, 7, Ulid::generate());
    let replaced = BlobJobRecord::new(on_demand_input(), None, 7, Ulid::generate());
    let key = blob_job_key(&failed).unwrap().to_vec();
    write_queue_record(
        &storage,
        REPLICATION_JOB_KEYSPACE,
        key.clone(),
        replaced.to_bytes().unwrap(),
    )
    .await;

    reschedule_job(&context, key.clone(), &failed)
        .await
        .expect("reschedules");
    assert_eq!(
        read_jobs(&storage).await,
        vec![(key.clone(), replaced.clone())]
    );

    reschedule_job(&context, key.clone(), &replaced)
        .await
        .expect("reschedules");
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1.job_id, replaced.job_id);
    assert_eq!(jobs[0].1.attempts, 1);
    assert!(jobs[0].1.due_at_ms > replaced.due_at_ms);
}

fn plain_context(storage: &StorageHandle) -> DriverContext {
    aruna_runner::testing::test_context(storage.clone())
}

/// The plugin journal rows this node has not matched yet.
async fn journaled(context: &DriverContext) -> Vec<SourceEvent> {
    crate::tests::pending_events(context).await
}

#[tokio::test]
async fn completed_journals_once() {
    // A completed job journals one `sync_completed` row as it retires, also after a stopped
    // run had already stored the relationship's success; another drain adds none.
    let storage = MemoryStorage::open();
    let group_id = Ulid::from_parts(2, 2);
    write_bucket(&storage, "bucket").await;
    write_auth_docs(&storage, group_id).await;
    write_group(&storage, group_id).await;
    let mut relationship = relationship(80, 2, None, true);
    relationship.status.last_synced_at = Some(SystemTime::now());
    write_relationship(&storage, &relationship).await;
    let context = plain_context(&storage);
    let input = ReplicateScopeInput {
        target: ReplicateScopeTarget::Bucket,
        ..on_demand_input()
    };
    let queue = QueueBlobOperation::new_relationship(input, None, relationship.id);
    drive(queue, &context).await.expect("queue succeeds");
    let job_id = read_jobs(&storage).await[0].1.job_id;

    process_blob_batch(&context).await.expect("drain succeeds");
    process_blob_batch(&context).await.expect("drain succeeds");

    assert!(read_jobs(&storage).await.is_empty());
    let events = journaled(&context).await;
    assert_eq!(events.len(), 1);
    let event = &events[0];
    let path = object_permission_path(realm(), group_id, node(1), "bucket", "");
    assert_eq!(event.kind, SourceKind::SyncCompleted);
    assert_eq!((event.group_id, &event.path), (group_id, &path));
    assert_eq!(event.resource, relationship.id.to_string());
    assert_eq!(event.revision, job_id.to_string());
    assert_eq!(event.source, format!("sync_completed/{}/{job_id}", node(1)));
    assert_eq!(event.actor, Some(user()));
}

#[tokio::test]
async fn retire_reports_rule() {
    // What a retirement journals, by outcome and by the relationship and bucket rows its
    // transaction reads. A failure before any relationship check, such as an undecodable
    // routing input, reaches retirement as `Failed` and follows the same rows.
    let failed = SyncState::Failed {
        reason: "access_denied".to_string(),
    };
    let (completed, failure) = (
        Some(SourceKind::SyncCompleted),
        Some(SourceKind::SyncFailed),
    );
    let cases = [
        (
            BlobJobOutcome::Completed,
            Some(SyncState::Enabled),
            true,
            completed,
        ),
        (
            BlobJobOutcome::Completed,
            Some(SyncState::Paused),
            true,
            completed,
        ),
        (
            BlobJobOutcome::Completed,
            Some(SyncState::Detached),
            true,
            None,
        ),
        (BlobJobOutcome::Completed, None, true, None),
        (
            BlobJobOutcome::Completed,
            Some(SyncState::Enabled),
            false,
            None,
        ),
        (
            BlobJobOutcome::Failed,
            Some(SyncState::Enabled),
            true,
            failure,
        ),
        (BlobJobOutcome::Failed, Some(SyncState::Paused), true, None),
        (BlobJobOutcome::Failed, Some(failed), true, None),
        (BlobJobOutcome::Failed, None, true, None),
        (
            BlobJobOutcome::Retired,
            Some(SyncState::Enabled),
            true,
            None,
        ),
    ];
    for (index, (outcome, state, bucket, expected)) in cases.into_iter().enumerate() {
        let storage = MemoryStorage::open();
        let context = plain_context(&storage);
        if bucket {
            write_bucket(&storage, "bucket").await;
        }
        let mut link = relationship(90, 2, None, true);
        if let Some(state) = state {
            link.state = state;
            write_relationship(&storage, &link).await;
        }
        let job =
            BlobJobRecord::new_relationship(on_demand_input(), None, link.id, 7, Ulid::generate());
        write_blob_job(&storage, &job).await.expect("job writes");
        let key = blob_job_key(&job).unwrap().to_vec();

        retire_job(&context, key, &job, &outcome)
            .await
            .expect("retires");

        let kinds: Vec<_> = (journaled(&context).await.iter())
            .map(|event| event.kind)
            .collect();
        assert_eq!(kinds, Vec::from_iter(expected), "case {index}");
        assert!(read_jobs(&storage).await.is_empty(), "case {index}");
    }
    // A job without a relationship never reports.
    let storage = MemoryStorage::open();
    let context = plain_context(&storage);
    write_bucket(&storage, "bucket").await;
    let job = BlobJobRecord::new(on_demand_input(), None, 7, Ulid::generate());
    let key = blob_job_key(&job).unwrap().to_vec();
    retire_job(&context, key, &job, &BlobJobOutcome::Failed)
        .await
        .expect("retires");
    assert!(journaled(&context).await.is_empty());
}

#[tokio::test]
async fn rejected_advance_journals() {
    // A reference advance on an enabled relationship that does not keep references is
    // refused before authorization; its retirement journals one job `sync_failed`.
    let storage = MemoryStorage::open();
    let context = plain_context(&storage);
    write_bucket(&storage, "bucket").await;
    let link = relationship(91, 2, None, true);
    write_relationship(&storage, &link).await;
    let job =
        BlobJobRecord::new_relationship(on_demand_input(), None, link.id, 0, Ulid::generate())
            .with_reference_advance(reference_advance());
    write_blob_job(&storage, &job).await.expect("job writes");

    let result = process_blob_batch(&context).await.expect("drain succeeds");

    assert_eq!(result.failed, 1);
    assert!(read_jobs(&storage).await.is_empty());
    let events = journaled(&context).await;
    let fields: Vec<_> = (events.iter())
        .map(|event| (event.kind, event.revision.clone()))
        .collect();
    assert_eq!(
        fields,
        vec![(SourceKind::SyncFailed, job.job_id.to_string())]
    );
    let path = object_permission_path(realm(), Ulid::from_parts(2, 2), node(1), "bucket", "key");
    assert_eq!(events[0].path, path);
}

fn timer_set() -> IoResult {
    IoResult::Event(Box::new(Event::Task(TaskEvent::TimerScheduled {
        key: TaskKey::DrainReplicationQueue,
        after: Duration::ZERO,
    })))
}

fn is_drain(turn: &QueueTurn) -> bool {
    matches!(turn, Ok(Next::Call(call)) if *call == IoCall::from(schedule_blob_drain()))
}

#[test]
fn queue_rejects_event() {
    let mut operation = QueueBlobOperation::new(on_demand_input(), None);
    operation.first().unwrap();

    let turn = operation.next(IoResult::Event(Box::new(Event::Delayed)));

    assert!(matches!(turn, Err(BlobQueueError::Io(_))));
}

#[test]
fn job_carries_consent() {
    // A granted request commits with the job, in one write.
    let changes = queued_changes(Some(true), false);
    let spaces: Vec<_> = changes.writes.iter().map(|row| row.0).collect();
    assert_eq!(
        spaces,
        [
            aruna_core::keyspaces::PLAINTEXT_COPY_KEYSPACE,
            REPLICATION_JOB_KEYSPACE
        ]
    );
    let mut operation = QueueBlobOperation::new(on_demand_input(), None).with_plaintext(true);
    operation.first().unwrap();
    let queued = IoResult::Child(ChildOutcome::new(Ok::<_, BlobQueueError>(())));
    assert!(is_drain(&operation.next(queued)));
    assert_eq!(
        operation.next(timer_set()),
        Ok(Next::Done(QueueBlobResult {
            queued: 1,
            scheduled: true
        }))
    );
}

/// What queueing a copy changes while the preferred job of its key is stored or not.
fn queued_changes(plaintext: Option<bool>, preferred: bool) -> RowChanges {
    let kept = BlobJobRecord {
        attempts: 3,
        ..BlobJobRecord::new(on_demand_input(), None, u64::MAX, Ulid::from_parts(1, 1))
    };
    let (_, key, stored) = blob_job_entry(&kept).unwrap();
    let operation = QueueBlobOperation::new(on_demand_input(), None);
    let mut operation = match plaintext {
        Some(plaintext) => operation.with_plaintext(plaintext),
        None => operation,
    };
    let Ok(Next::Call(queue)) = operation.first() else {
        panic!("expected the queue change");
    };
    child_changes(queue, |read| {
        (preferred && *read == key).then(|| stored.clone())
    })
}

#[test]
fn withdrawn_consent_deleted() {
    // A withdrawn request goes with the write of the job.
    let changes = queued_changes(Some(false), false);
    let spaces: Vec<_> = changes.deletes.iter().map(|(space, _)| *space).collect();
    assert_eq!(spaces, [aruna_core::keyspaces::PLAINTEXT_COPY_KEYSPACE]);
    assert_eq!(changes.writes[0].0, REPLICATION_JOB_KEYSPACE);
}

#[test]
fn kept_job_consents() {
    // A preferred job stays, and only the granted request is written for it.
    let changes = queued_changes(Some(true), true);
    assert_eq!(changes.writes.len(), 1);
    let space = aruna_core::keyspaces::PLAINTEXT_COPY_KEYSPACE;
    assert_eq!(changes.writes[0].0, space);
    assert_eq!(queued_changes(None, true), RowChanges::default());
}

#[test]
fn timer_failure_keeps() {
    // The job is durable, so a drain timer that cannot be set is reported, not an error.
    let mut operation = QueueBlobOperation::new(on_demand_input(), None);
    operation.state = QueueBlobState::ScheduleDrain;
    let failed = IoResult::Event(Box::new(Event::Task(TaskEvent::Error {
        key: Some(TaskKey::DrainReplicationQueue),
        message: "stopped".to_string(),
    })));
    assert_eq!(
        operation.next(failed),
        Ok(Next::Done(QueueBlobResult {
            queued: 1,
            scheduled: false
        }))
    );
}

#[tokio::test]
async fn retry_preserves_fields() {
    let storage = MemoryStorage::open();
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
    let relationship_id = Ulid::from(77u128);
    let mut relationship = relationship(77, 2, None, true);
    relationship.target =
        ArunaArn::s3_object_prefix(realm(), node(2), "target-bucket", "mapped/").unwrap();
    write_relationship(&storage, &relationship).await;
    drive(
        QueueBlobOperation::new_relationship(on_demand_input(), None, relationship_id),
        &context,
    )
    .await
    .expect("queue succeeds");
    let queued = read_jobs(&storage).await[0].1.clone();

    let result = process_blob_batch(&context)
        .await
        .expect("drain stores retry metadata");

    assert_eq!(result.failed, 1);
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1.relationship_id, Some(relationship_id));
    assert_eq!(jobs[0].1.enqueued_at_ms, queued.enqueued_at_ms);
    assert_eq!(jobs[0].1.job_id, queued.job_id);
    assert_eq!(jobs[0].1.attempts, 1);
    let stored = read_relationships(&storage, "bucket")
        .await
        .unwrap()
        .into_iter()
        .find(|stored| stored.id == relationship_id)
        .unwrap();
    assert!(stored.status.last_error.is_some());
    assert_eq!(stored.status.counters.failures, 1);
    assert_eq!(stored.status.counters.consecutive_failures, 1);
}

#[tokio::test]
async fn retry_keeps_advance() {
    let storage = MemoryStorage::open();
    let advance = reference_advance();
    let mut job = BlobJobRecord::new_relationship(
        on_demand_input(),
        None,
        Ulid::from_parts(78, 1),
        42,
        Ulid::generate(),
    )
    .with_reference_advance(advance);
    job.writer_auth_context = None;
    let key = blob_job_key(&job).unwrap().to_vec();

    reschedule_blob_job(&storage, key, &job, "retry".to_string())
        .await
        .unwrap();

    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1.reference_advance, Some(advance));
    assert_eq!(jobs[0].1.writer_auth_context, None);
}

#[tokio::test]
async fn missing_relationship_skips() {
    let storage = MemoryStorage::open();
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
    drive(
        QueueBlobOperation::new_relationship(on_demand_input(), None, Ulid::from(78u128)),
        &context,
    )
    .await
    .expect("queue succeeds");

    let result = process_blob_batch(&context)
        .await
        .expect("missing relationship is terminal");

    assert_eq!(result.succeeded, 1);
    assert!(read_jobs(&storage).await.is_empty());
}

#[tokio::test]
async fn refused_member_retries() {
    // A member job that fails terminally stays queued, so a bootstrap never counts it
    // as delivered.
    let storage = MemoryStorage::open();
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
    let mut job = BlobJobRecord::new(on_demand_input(), None, 0, Ulid::generate()).with_member(
        MemberTarget {
            set_id: Ulid::from_parts(3, 3),
            member_id: Ulid::from_parts(4, 4),
        },
    );
    job.reference_advance = Some(reference_advance());
    let (key_space, key, value) = blob_job_entry(&job).unwrap();
    let write = StorageEffect::Write {
        key_space,
        key,
        value,
        txn_id: None,
    };
    storage.send_storage_effect(write).await;

    let result = process_blob_batch(&context).await.expect("batch runs");

    assert_eq!(result.failed, 1);
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1, "the refused member job stays queued");
    assert_eq!(jobs[0].1.attempts, 1);
}

#[tokio::test]
async fn denied_job_fails() {
    let storage = MemoryStorage::open();
    let group_id = Ulid::from_parts(2, 2);
    write_bucket(&storage, "bucket").await;
    write_auth_docs(&storage, group_id).await;
    write_group(&storage, group_id).await;
    let path = object_permission_path(realm(), group_id, node(1), "bucket", "key");
    write_group_policy(&storage, group_id, &format!("path == '{path}'")).await;
    write_materialized_version(&storage, "bucket", "key", Ulid::from_parts(5, 5)).await;
    let relationship = relationship(79, 2, None, true);
    write_relationship(&storage, &relationship).await;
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
    drive(
        QueueBlobOperation::new_relationship(on_demand_input(), None, relationship.id),
        &context,
    )
    .await
    .expect("queue succeeds");

    let result = process_blob_batch(&context)
        .await
        .expect("denied relationship is terminal");

    assert_eq!(result.succeeded, 0);
    assert_eq!(result.failed, 1);
    assert!(read_jobs(&storage).await.is_empty());
    let stored = read_relationships(&storage, "bucket")
        .await
        .unwrap()
        .into_iter()
        .find(|stored| stored.id == relationship.id)
        .unwrap();
    assert_eq!(
        stored.state,
        SyncState::Failed {
            reason: "access_denied".to_string()
        }
    );
    assert_eq!(stored.status.last_error.as_deref(), Some("access_denied"));
    assert_eq!(stored.status.counters.failures, 1);
    assert_eq!(stored.status.counters.consecutive_failures, 1);
    // The status write journaled the relationship's `sync_failed`; the job adds no row.
    let events = journaled(&context).await;
    assert_eq!(events.len(), 1);
    let transition = format!("sync_failed/{}/{}/", node(1), relationship.id);
    assert!(events[0].source.starts_with(&transition));
}

#[tokio::test]
async fn switched_off_stops() {
    // A sync ends with its reason while the account of its creator is switched off. One that was
    // merged goes on, and so does the sync once its creator is back and resumed it.
    use aruna_core::structs::identity::user::User;
    use aruna_core::user::validation::{DEACTIVATED_ATTRIBUTE, MERGED_INTO_ATTRIBUTE};

    let storage = MemoryStorage::open();
    let context = plain_context(&storage);
    let group_id = Ulid::from_parts(2, 2);
    write_bucket(&storage, "bucket").await;
    write_auth_docs(&storage, group_id).await;
    write_group(&storage, group_id).await;
    write_materialized_version(&storage, "bucket", "key", Ulid::from_parts(5, 5)).await;
    let relationship = relationship(77, 2, None, true);
    let stopped = SyncState::Failed {
        reason: "account_deactivated".to_string(),
    };
    let (off, merged) = (DEACTIVATED_ATTRIBUTE, MERGED_INTO_ATTRIBUTE);
    let accounts: [(&[&str], SyncState); 3] = [
        (&[off], stopped),
        (&[off, merged], SyncState::Enabled),
        (&[], SyncState::Enabled),
    ];
    for (marks, state) in accounts {
        let mark = |key: &&str| (key.to_string(), user().to_string());
        let account = User {
            user_id: user(),
            name: "member".to_string(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: marks.iter().map(mark).collect(),
        };
        let actor = Actor {
            node_id: node(1),
            user_id: user(),
            realm_id: realm(),
        };
        let (key, row) = (user().to_bytes(), account.to_bytes(&actor).unwrap());
        write_queue_record(&storage, USER_KEYSPACE, key.to_vec(), row).await;
        // Resuming stores the relationship as enabled again. A single copy has none.
        write_relationship(&storage, &relationship).await;
        let sync = QueueBlobOperation::new_relationship(on_demand_input(), None, relationship.id);
        for queue in [sync, QueueBlobOperation::new(on_demand_input(), None)] {
            drive(queue, &context).await.expect("queue succeeds");
        }
        assert_eq!(read_jobs(&storage).await.len(), 2);

        // A single copy is sent only by a node that knows its own identity.
        let serving = Some((node(1), realm()));
        let batch = ProcessBatchOperation::new(MetadataPages, NodeRouting::default(), serving);
        drive(batch, &context).await.expect("the batch runs");
        let stored = read_relationships(&storage, "bucket").await.unwrap();
        assert_eq!(stored[0].state, state, "{marks:?}");
        let error = stored[0].status.last_error.as_deref();
        let named = error == Some("account_deactivated");
        assert_eq!(named, state != SyncState::Enabled, "{error:?}");
        // The copies of a stopped account leave the queue; others wait for their target.
        let left = if named { 0 } else { 2 };
        assert_eq!(read_jobs(&storage).await.len(), left, "{marks:?}");
    }
}

#[tokio::test]
async fn stopped_status_recovers() {
    // The status write commits and the drain stops before retiring the job: the next drain
    // retires it as the relationship stands, without a second row.
    let storage = MemoryStorage::open();
    let context = plain_context(&storage);
    write_bucket(&storage, "bucket").await;
    let mut relationship = relationship(78, 2, None, true);
    write_relationship(&storage, &relationship).await;
    let queue = QueueBlobOperation::new_relationship(on_demand_input(), None, relationship.id);
    drive(queue, &context).await.expect("queue succeeds");
    relationship.state = SyncState::Failed {
        reason: "access_denied".to_string(),
    };
    assert!(
        drive(StoreStatusOperation::new(relationship.clone()), &context)
            .await
            .unwrap()
    );
    assert_eq!(journaled(&context).await.len(), 1);

    let result = process_blob_batch(&context).await.expect("drain succeeds");

    assert_eq!((result.succeeded, result.failed), (1, 0));
    assert!(read_jobs(&storage).await.is_empty());
    assert_eq!(journaled(&context).await.len(), 1);
}

/// Runs one call as the runner does.
#[derive(Debug, PartialEq)]
struct OneCall(Option<IoCall>);

impl Operation for OneCall {
    type Output = IoResult;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<IoResult>, IoError> {
        self.0.take().map(Next::Call).ok_or(IoError::Unfinished)
    }

    fn next(&mut self, result: IoResult) -> Result<Next<IoResult>, IoError> {
        Ok(Next::Done(result))
    }
}

#[tokio::test]
async fn pause_stops_batch() {
    // A sync paused while the batch works for another one copies nothing from that batch.
    let storage = MemoryStorage::open();
    let context = plain_context(&storage);
    write_bucket(&storage, "bucket").await;
    for id in [85, 86] {
        let relationship = relationship(id, 2, None, true);
        write_relationship(&storage, &relationship).await;
        let queue = QueueBlobOperation::new_relationship(on_demand_input(), None, relationship.id);
        drive(queue, &context).await.expect("queue succeeds");
    }
    let mut batch = ProcessBatchOperation::new(MetadataPages, NodeRouting::default(), None);
    batch.stamp(unix_timestamp_millis());
    let mut paused = None;
    let mut turn = batch.first();
    let mut next_index = 0usize;
    let result = loop {
        let call = match turn.expect("the batch goes on") {
            Next::Call(call) => call,
            Next::Done(result) => break result,
            other => panic!("unexpected turn: {other:?}"),
        };
        let answer = match call {
            IoCall::Group(aruna_core::effects::EffectGroup {
                members,
                form: aruna_core::effects::GroupForm::Window,
                ..
            }) => {
                // Step only the started job member; the window's idle delay stays pending.
                let mut picked = None;
                for member in members {
                    let index = next_index;
                    next_index += 1;
                    if !matches!(member, Effect::Delay(_)) && picked.is_none() {
                        picked = Some((index, member));
                    }
                }
                let (index, member) = picked.expect("the window starts one job");
                let child = drive(OneCall(Some(IoCall::from(member))), &context)
                    .await
                    .unwrap();
                let IoResult::Child(outcome) = child else {
                    panic!("expected child outcome, got {child:?}");
                };
                let result = aruna_core::events::GroupResult::Done(Box::new(Event::Child(outcome)));
                IoResult::Group(aruna_core::events::GroupEvent::Member { index, result })
            }
            call => drive(OneCall(Some(call)), &context).await.unwrap(),
        };
        let stored = read_relationships(&storage, "bucket").await.unwrap();
        let ran = (stored.iter()).any(|link| link.state != SyncState::Enabled);
        if ran && paused.is_none() {
            let other = (stored.into_iter()).find(|link| link.state == SyncState::Enabled);
            let mut other = other.expect("the second job has not started");
            other.state = SyncState::Paused;
            write_relationship(&storage, &other).await;
            paused = Some(other);
        }
        turn = batch.next(answer);
    };
    // The caller of the first job is denied; the job of the paused sync only retires.
    assert_eq!((result.succeeded, result.failed), (1, 1));
    let stored = read_relationships(&storage, "bucket").await.unwrap();
    assert!(stored.contains(&paused.expect("one sync was paused")));
}

#[tokio::test]
async fn unverified_link_named() {
    // A linked file whose server gives nothing to compare it with is left out, and the status
    // of the finished run says so.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let route = axum::routing::get(|| async { "linked" });
        let changed = axum::routing::get(|| async { ([("etag", "\"new\"")], "linked") });
        let app = axum::Router::new()
            .route("/file.txt", route)
            .route("/changed.txt", changed);
        axum::serve(listener, app).await.unwrap();
    });
    let files = tempfile::tempdir().unwrap();
    let storage = MemoryStorage::open();
    storage.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let context = aruna_runner::testing::with_blob(&plain_context(&storage), files.path()).await;
    let group_id = Ulid::from_parts(2, 2);
    write_bucket(&storage, "bucket").await;
    write_auth_docs(&storage, group_id).await;
    write_group(&storage, group_id).await;
    let mut source = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: std::collections::HashMap::from([("endpoint".to_string(), endpoint)]),
            source_path: "file.txt".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(Ulid::from_parts(3, 3)),
        mirrors: Vec::new(),
    };
    let mut recorded = SourceMetadata {
        content_length: 6,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    let epoch = SystemTime::UNIX_EPOCH;
    let version = BlobVersion::reference(source.clone(), recorded.clone(), epoch, user(), epoch);
    let key = VersionKey::new("bucket", "key", Ulid::from_parts(5, 5));
    let row = (key.to_bytes().unwrap(), version.to_bytes().unwrap());
    write_queue_record(&storage, BLOB_VERSIONS_KEYSPACE, row.0, row.1).await;
    let relationship = relationship(87, 2, None, true);
    write_relationship(&storage, &relationship).await;
    let input = ReplicateScopeInput {
        target: ReplicateScopeTarget::Bucket,
        ..on_demand_input()
    };
    let queue = QueueBlobOperation::new_relationship(input, None, relationship.id);
    drive(queue, &context).await.expect("queue succeeds");

    let result = process_blob_batch(&context).await.expect("the run ends");

    let mut stored = read_relationships(&storage, "bucket").await.unwrap();
    let error = stored[0].status.last_error.as_deref();
    assert_eq!((result.succeeded, result.failed), (1, 0), "{error:?}");
    assert!(read_jobs(&storage).await.is_empty());
    assert!(stored[0].status.last_synced_at.is_some());
    assert!(
        error.is_some_and(|error| error.contains("left out")),
        "{error:?}"
    );

    // The next linked file changed at its source, so its own job copies nothing: the note stays,
    // while the error of a failed attempt goes.
    source.descriptor.source_path = "changed.txt".to_string();
    recorded.etag = Some("old".to_string());
    let version = BlobVersion::reference(source, recorded, epoch, user(), epoch);
    let key = VersionKey::new("bucket", "changed", Ulid::from_parts(6, 6));
    let row = (key.to_bytes().unwrap(), version.to_bytes().unwrap());
    write_queue_record(&storage, BLOB_VERSIONS_KEYSPACE, row.0, row.1).await;
    let mut relationship = stored.remove(0);
    let note = relationship.status.last_error.clone();
    for (failures, kept) in [(0, note), (1, None)] {
        relationship.status.counters.consecutive_failures = failures;
        write_relationship(&storage, &relationship).await;
        let input = ReplicateScopeInput {
            target: ReplicateScopeTarget::Version {
                key: "changed".to_string(),
                version_id: key.version_id,
            },
            ..on_demand_input()
        };
        let queue = QueueBlobOperation::new_relationship(input, None, relationship.id);
        drive(queue, &context).await.expect("queue succeeds");
        let result = process_blob_batch(&context).await.expect("the job ends");
        assert_eq!((result.succeeded, result.failed), (1, 0));
        let stored = read_relationships(&storage, "bucket").await.unwrap();
        assert_eq!(stored[0].status.last_error, kept, "{failures} failures");
    }
    server.abort();
}

#[tokio::test]
async fn success_updates_status() {
    // Queue actor must not replace the relationship creator.
    let storage = MemoryStorage::open();
    let group_id = Ulid::from_parts(2, 2);
    write_bucket(&storage, "bucket").await;
    write_auth_docs(&storage, group_id).await;
    write_group(&storage, group_id).await;
    let mut relationship = relationship(80, 2, None, true);
    relationship.status.last_error = Some("old error".to_string());
    relationship.status.counters.consecutive_failures = 2;
    write_relationship(&storage, &relationship).await;
    let queued_by = AuthContext {
        user_id: UserId::local(Ulid::from_parts(9, 9), realm()),
        realm_id: realm(),
        path_restrictions: None,
        session: None,
    };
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
    drive(
        QueueBlobOperation::new_relationship(
            ReplicateScopeInput {
                target: ReplicateScopeTarget::Bucket,
                auth_context: queued_by,
                ..on_demand_input()
            },
            None,
            relationship.id,
        ),
        &context,
    )
    .await
    .expect("queue succeeds");

    let result = process_blob_batch(&context)
        .await
        .expect("empty relationship scope succeeds");

    assert_eq!(result.succeeded, 1);
    assert!(read_jobs(&storage).await.is_empty());
    let stored = read_relationships(&storage, "bucket")
        .await
        .unwrap()
        .into_iter()
        .find(|stored| stored.id == relationship.id)
        .unwrap();
    assert!(stored.status.last_synced_at.is_some());
    assert_eq!(stored.status.last_error, None);
    assert_eq!(stored.status.counters.versions_synced, 0);
    assert_eq!(stored.status.counters.consecutive_failures, 0);
}

#[test]
fn success_counts_bytes() {
    let mut relationship = relationship(81, 2, None, true);

    mark_success(&mut relationship, (2, 42), 5_000);

    assert_eq!(relationship.status.counters.versions_synced, 2);
    assert_eq!(relationship.status.counters.bytes_synced, 42);
}

#[test]
fn partial_counts_progress() {
    let mut relationship = relationship(82, 2, None, true);

    mark_progress(&mut relationship, (2, 42), 5_000);
    mark_failure(&mut relationship, "one version failed");

    let synced = SystemTime::UNIX_EPOCH + Duration::from_millis(5_000);
    assert_eq!(relationship.status.last_synced_at, Some(synced));
    assert_eq!(relationship.status.counters.versions_synced, 2);
    assert_eq!(relationship.status.counters.bytes_synced, 42);
    assert_eq!(relationship.status.counters.failures, 1);
    assert_eq!(relationship.status.counters.consecutive_failures, 1);
    assert_eq!(
        relationship.status.last_error.as_deref(),
        Some("one version failed")
    );
}

#[tokio::test]
async fn revalidation_keeps_group() {
    let storage = MemoryStorage::open();
    write_bucket(&storage, "bucket").await;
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

    let relationship = relationship(83, 2, None, true);
    let source_bucket = relationship.source.bucket().unwrap();
    let creator = AuthContext {
        user_id: relationship.created_by,
        realm_id: relationship.source.realm_id,
        path_restrictions: None,
        session: None,
    };
    let Err((SourceAuthorizationError::Denied, group_id)) = load_source_authorization(
        &context,
        creator,
        relationship.source.node_id,
        source_bucket,
    )
    .await
    else {
        panic!("missing auth documents must fail revalidation")
    };

    assert_eq!(group_id, Some(Ulid::from_parts(2, 2)));
}

#[tokio::test]
async fn deleted_status_skips() {
    let storage = MemoryStorage::open();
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

    let stored = store_relationship(&context, relationship(84, 2, None, true))
        .await
        .expect("status check succeeds");

    assert!(!stored);
}

#[test]
fn continuation_order() {
    let current = LiveReplicationContinuation {
        relationship_after: Some(vec![2]),
        relationships_complete: false,
        members_done: false,
    };
    let older = LiveReplicationContinuation {
        relationship_after: Some(vec![1]),
        ..current.clone()
    };
    let newer = LiveReplicationContinuation {
        relationship_after: Some(vec![3]),
        ..current.clone()
    };
    let complete = LiveReplicationContinuation {
        relationships_complete: true,
        ..current.clone()
    };
    assert!(!continuation_newer(&older, &current));
    assert!(continuation_newer(&newer, &current));
    assert!(continuation_newer(&complete, &current));
}

#[tokio::test]
async fn duplicate_preserves_retry() {
    let storage = MemoryStorage::open();
    let due_at_ms = unix_timestamp_millis().saturating_add(60_000);
    let future_job = BlobJobRecord {
        input: on_demand_input(),
        source_delete_marker: None,
        due_at_ms,
        attempts: 1,
        last_error: Some("transient".to_string()),
        relationship_id: None,
        enqueued_at_ms: due_at_ms,
        origin: None,
        upstream_sources: Vec::new(),
        writer_auth_context: Some(auth_context()),
        reference_advance: None,
        distribution: None,
        job_id: Ulid::generate(),
    };
    let (key_space, key, value) = blob_job_entry(&future_job).unwrap();
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected future job write event: {other:?}"),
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

    drive(QueueBlobOperation::new(on_demand_input(), None), &context)
        .await
        .expect("duplicate queue succeeds");

    let jobs = read_jobs(&storage).await;
    assert_eq!(
        jobs,
        vec![(blob_job_key(&future_job).unwrap().to_vec(), future_job)]
    );
}

#[test]
fn job_requires_writer() {
    let mut record = BlobJobRecord::new(on_demand_input(), None, 42, Ulid::generate());
    record.writer_auth_context = None;
    let bytes = record.to_bytes().unwrap();
    assert!(BlobJobRecord::from_bytes(&bytes).is_err());
    record.reference_advance = Some(reference_advance());
    let bytes = record.to_bytes().unwrap();
    assert_eq!(BlobJobRecord::from_bytes(&bytes).unwrap(), record);

    let first = BlobJobRecord::new_relationship(
        on_demand_input(),
        None,
        Ulid::from(1u128),
        42,
        Ulid::generate(),
    );
    let second = BlobJobRecord::new_relationship(
        on_demand_input(),
        None,
        Ulid::from(2u128),
        42,
        Ulid::generate(),
    );
    assert_ne!(
        blob_job_key(&first).unwrap(),
        blob_job_key(&second).unwrap()
    );
    assert!(
        ReplicationItemError::from_peer_reason("access_denied")
            .failure
            .is_access_denied()
    );
    assert!(
        ReplicationItemError::from_peer_reason("writer_access_denied")
            .failure
            .is_writer_denied()
    );
    assert!(
        !ReplicationItemError::from_peer_reason("quota")
            .failure
            .is_denied()
    );
}

#[test]
fn advance_auth_hops() {
    let mut input = on_demand_input();
    input.auth_context.path_restrictions = Some(vec![PathRestriction {
        pattern: "**".to_string(),
        permission: Permission::READ,
    }]);
    let reader = input.auth_context.clone();
    let creator = auth_context();
    let mut job =
        BlobJobRecord::new_relationship(input, None, Ulid::from_parts(3, 3), 42, Ulid::generate())
            .with_origin(Some(SyncOrigin {
                relationship_id: Ulid::from_parts(3, 3),
                hop_count: 0,
            }))
            .with_reference_advance(reference_advance());
    job.writer_auth_context = None;

    assert_eq!(job_source_auth(&job, &creator), &reader);
    job.origin.as_mut().unwrap().hop_count = 1;
    assert_eq!(job_source_auth(&job, &creator), &creator);
    assert_eq!(job.input.auth_context, reader);
    job.reference_advance = None;
    assert_eq!(job_source_auth(&job, &creator), &creator);
}

#[test]
fn job_rejects_malformed() {
    // Greenfield: pre-advance record bytes decode strictly or not at all.
    let record = BlobJobRecord::new(on_demand_input(), None, 42, Ulid::generate());
    let encoded = record.to_bytes().unwrap();
    assert_eq!(BlobJobRecord::from_bytes(&encoded).unwrap(), record);

    let mut trailing = encoded.clone();
    trailing.push(0xff);
    assert!(BlobJobRecord::from_bytes(&trailing).is_err());
    let mut short = encoded;
    short.pop().unwrap();
    assert!(BlobJobRecord::from_bytes(&short).is_err());
    let mut truncated = record
        .with_reference_advance(reference_advance())
        .to_bytes()
        .unwrap();
    truncated.pop().unwrap();
    assert!(BlobJobRecord::from_bytes(&truncated).is_err());
}

#[test]
fn obligation_rejects_malformed() {
    // Greenfield: pre-advance record bytes decode strictly or not at all.
    let record = LiveObligationRecord::new(
        node(1),
        auth_context(),
        "bucket".to_string(),
        "key".to_string(),
        Ulid::from_parts(2, 2),
        false,
    );
    let encoded = record.to_bytes().unwrap();
    assert_eq!(LiveObligationRecord::from_bytes(&encoded).unwrap(), record);

    let mut trailing = encoded.clone();
    trailing.push(0xff);
    assert!(LiveObligationRecord::from_bytes(&trailing).is_err());
    let mut short = encoded;
    short.pop().unwrap();
    assert!(LiveObligationRecord::from_bytes(&short).is_err());
    let mut truncated = record
        .with_reference_advance(reference_advance())
        .to_bytes()
        .unwrap();
    truncated.pop().unwrap();
    assert!(LiveObligationRecord::from_bytes(&truncated).is_err());
}

#[test]
fn serves_source_realm() {
    // A link created by a user of another realm replicates in the realm it lives in.
    let foreign = RealmId::from_bytes([9; 32]);
    let mut link = relationship(10, 2, None, true);
    link.created_by = UserId::local(Ulid::from(30u128), foreign);
    let target = RelationshipJobTarget {
        bucket: "bucket",
        key: "key",
        version_id: Ulid::from(8u128),
        delete_marker: false,
    };
    let job = relationship_job(
        node(1),
        target,
        link,
        None,
        &[],
        unix_timestamp_millis(),
        Ulid::generate(),
    )
    .unwrap();
    assert_eq!(job.input.auth_context.realm_id, realm());
    assert_eq!(job.input.auth_context.user_id.realm_id, foreign);
}

#[test]
fn hop_limit_stops() {
    let job = relationship_job(
        node(1),
        RelationshipJobTarget {
            bucket: "bucket",
            key: "key",
            version_id: Ulid::from(8u128),
            delete_marker: false,
        },
        relationship(10, 2, None, true),
        Some(&SyncOrigin {
            relationship_id: Ulid::from(9u128),
            hop_count: 4,
        }),
        &[],
        unix_timestamp_millis(),
        Ulid::generate(),
    );

    assert!(job.is_none());
}

#[test]
fn paused_link_stops() {
    // A paused relationship queues nothing until it is resumed.
    let mut paused = relationship(13, 2, None, true);
    paused.state = SyncState::Paused;

    let job = relationship_job(
        node(1),
        RelationshipJobTarget {
            bucket: "bucket",
            key: "key",
            version_id: Ulid::from(14u128),
            delete_marker: false,
        },
        paused,
        None,
        &[],
        unix_timestamp_millis(),
        Ulid::generate(),
    );

    assert!(job.is_none());
}

#[test]
fn reference_job_queues() {
    let mut reference = relationship(11, 2, Some("photos/"), true);
    reference.mode = SyncMode::Reference;
    reference.set_reference_handling(ReferenceHandling::Preserve);

    let job = relationship_job(
        node(1),
        RelationshipJobTarget {
            bucket: "bucket",
            key: "photos/image.jpg",
            version_id: Ulid::from(12u128),
            delete_marker: true,
        },
        reference,
        None,
        &[],
        unix_timestamp_millis(),
        Ulid::generate(),
    )
    .unwrap();

    assert_eq!(job.relationship_id, Some(Ulid::from(11u128)));
    assert_eq!(job.source_delete_marker, Some(true));
}

#[test]
fn cycle_target_stops() {
    let version_id = Ulid::from(20u128);
    let first = relationship_job(
        node(1),
        RelationshipJobTarget {
            bucket: "a",
            key: "key",
            version_id,
            delete_marker: false,
        },
        sync_link(21, 1, "a", 2, "b"),
        None,
        &[],
        unix_timestamp_millis(),
        Ulid::generate(),
    )
    .unwrap();
    let second = relationship_job(
        node(2),
        RelationshipJobTarget {
            bucket: "b",
            key: "key",
            version_id,
            delete_marker: false,
        },
        sync_link(22, 2, "b", 3, "c"),
        first.origin.as_ref(),
        &first.upstream_sources,
        unix_timestamp_millis(),
        Ulid::generate(),
    )
    .unwrap();

    let cycle = relationship_job(
        node(3),
        RelationshipJobTarget {
            bucket: "c",
            key: "key",
            version_id,
            delete_marker: false,
        },
        sync_link(23, 3, "c", 1, "a"),
        second.origin.as_ref(),
        &second.upstream_sources,
        unix_timestamp_millis(),
        Ulid::generate(),
    );

    assert_eq!(first.upstream_sources.len(), 1);
    assert_eq!(second.upstream_sources.len(), 2);
    assert!(cycle.is_none());
}

#[test]
fn distinct_prefix_allowed() {
    let upstream = ArunaArn::s3_object_prefix(realm(), node(1), "shared", "upstream/").unwrap();
    let mut relationship = sync_link(24, 2, "source", 1, "shared");
    relationship.target =
        ArunaArn::s3_object_prefix(realm(), node(1), "shared", "downstream/").unwrap();

    let job = relationship_job(
        node(2),
        RelationshipJobTarget {
            bucket: "source",
            key: "key",
            version_id: Ulid::from(25u128),
            delete_marker: false,
        },
        relationship,
        Some(&SyncOrigin {
            relationship_id: Ulid::from(23u128),
            hop_count: 1,
        }),
        &[upstream],
        unix_timestamp_millis(),
        Ulid::generate(),
    );

    assert!(job.is_some());
}

#[tokio::test]
async fn reverse_hop_suppressed() {
    let storage = MemoryStorage::open();
    let inbound_id = Ulid::from(11u128);
    let inbound = SyncRelationship {
        id: inbound_id,
        source: ArunaArn::s3_bucket(realm(), node(2), "upstream").unwrap(),
        target: ArunaArn::s3_bucket(realm(), node(1), "bucket").unwrap(),
        mode: SyncMode::Continuous,
        reference_handling: Default::default(),
        reference_serving: false,
        replicate_deletes: true,
        created_by: user(),
        created_at: SystemTime::UNIX_EPOCH,
        state: SyncState::Enabled,
        status: SyncStatusSnapshot::default(),
    };
    write_inbound(&storage, &inbound).await;
    let mut reverse = relationship(12, 2, None, true);
    reverse.target = ArunaArn::s3_bucket(realm(), node(2), "upstream").unwrap();
    let forward = relationship(13, 3, None, true);
    write_relationship(&storage, &reverse).await;
    write_relationship(&storage, &forward).await;
    let obligation = LiveObligationRecord::new(
        node(1),
        auth_context(),
        "bucket".to_string(),
        "key".to_string(),
        Ulid::from(14u128),
        false,
    )
    .with_origin(Some(SyncOrigin {
        relationship_id: inbound_id,
        hop_count: 0,
    }));

    let relationships = read_relationships_limit(
        &storage,
        &obligation.bucket,
        None,
        REPLICATION_RELATIONSHIP_LIMIT,
    )
    .await
    .unwrap();
    assert_eq!(
        write_live_jobs(&storage, &obligation, Some(&relationships), Vec::new())
            .await
            .unwrap()
            .queued,
        1
    );
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1.relationship_id, Some(forward.id));
    assert_eq!(
        jobs[0].1.origin,
        Some(SyncOrigin {
            relationship_id: forward.id,
            hop_count: 1,
        })
    );
    assert_eq!(
        jobs[0].1.upstream_sources,
        vec![inbound.source, forward.source]
    );
}

#[tokio::test]
async fn relationship_prefix_filters() {
    let storage = MemoryStorage::open();
    let included = relationship(1, 2, Some("included/"), true);
    let excluded = relationship(2, 3, Some("excluded/"), true);
    let mut same_node = relationship(3, 1, Some("included/"), true);
    same_node.target = ArunaArn::s3_bucket(realm(), node(1), "same-node-target").unwrap();
    write_relationship(&storage, &included).await;
    write_relationship(&storage, &excluded).await;
    write_relationship(&storage, &same_node).await;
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

    let result = drive(
        LiveVersionOperation::new(LiveVersionInput {
            local_node_id: node(1),
            auth_context: auth_context(),
            bucket: "bucket".to_string(),
            key: "included/key".to_string(),
            version_id: Ulid::from_parts(31, 1),
            delete_marker: false,
        }),
        &context,
    )
    .await
    .expect("relationship queue succeeds");

    assert!(!result, "a node without tasks arms no drain");
    assert_eq!(read_obligations(&storage).await.len(), 1);
    repair_live(&storage).await;
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 2);
    assert!(jobs.iter().any(|(_, job)| {
        job.relationship_id == Some(included.id) && job.input.target_node_id == node(2)
    }));
    assert!(jobs.iter().any(|(_, job)| {
        job.origin
            == Some(SyncOrigin {
                relationship_id: included.id,
                hop_count: 0,
            })
    }));
    assert!(jobs.iter().any(|(_, job)| {
        job.relationship_id == Some(same_node.id) && job.input.target_node_id == node(1)
    }));
}

#[tokio::test]
async fn relationship_delete_filters() {
    let storage = MemoryStorage::open();
    let excluded = relationship(3, 2, None, false);
    let included = relationship(4, 3, None, true);
    write_relationship(&storage, &excluded).await;
    write_relationship(&storage, &included).await;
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

    let result = drive(
        LiveVersionOperation::new(LiveVersionInput {
            local_node_id: node(1),
            auth_context: auth_context(),
            bucket: "bucket".to_string(),
            key: "key".to_string(),
            version_id: Ulid::from_parts(32, 1),
            delete_marker: true,
        }),
        &context,
    )
    .await
    .expect("relationship queue succeeds");

    assert!(!result, "a node without tasks arms no drain");
    repair_live(&storage).await;
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1.relationship_id, Some(included.id));
    assert_eq!(jobs[0].1.source_delete_marker, Some(true));
}

#[tokio::test]
async fn advance_filters_targets() {
    let storage = MemoryStorage::open();
    let reader = AuthContext {
        user_id: user(),
        realm_id: realm(),
        path_restrictions: Some(vec![PathRestriction {
            pattern: "**".to_string(),
            permission: Permission::READ,
        }]),
        session: None,
    };
    let skipped = relationship(6, 2, None, true);
    let mut included = relationship(7, 4, None, true);
    included.set_reference_handling(ReferenceHandling::Preserve);
    write_relationship(&storage, &skipped).await;
    write_relationship(&storage, &included).await;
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
    let advance = reference_advance();

    drive(
        LiveVersionOperation::new(LiveVersionInput {
            local_node_id: node(1),
            auth_context: reader.clone(),
            bucket: "bucket".to_string(),
            key: "key".to_string(),
            version_id: Ulid::from_parts(34, 1),
            delete_marker: false,
        })
        .with_reference_advance(advance),
        &context,
    )
    .await
    .expect("advance queue succeeds");

    let obligations = read_obligations(&storage).await;
    assert_eq!(obligations.len(), 1);
    assert_eq!(obligations[0].auth_context, reader);
    assert_eq!(obligations[0].reference_advance, Some(advance));
    repair_live(&storage).await;
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    let job = &jobs[0].1;
    assert_eq!(job.relationship_id, Some(included.id));
    assert_eq!(job.input.auth_context, obligations[0].auth_context);
    assert_eq!(job.writer_auth_context, None);
    assert_eq!(job.reference_advance, Some(advance));
}

#[tokio::test]
async fn live_queue_retry() {
    let storage = MemoryStorage::open();
    let version_id = Ulid::from_parts(33, 3);
    let link = relationship(34, 3, None, true);
    write_relationship(&storage, &link).await;
    let future_job = relationship_job(
        node(1),
        RelationshipJobTarget {
            bucket: "bucket",
            key: "key",
            version_id,
            delete_marker: true,
        },
        link,
        None,
        &[],
        unix_timestamp_millis(),
        Ulid::generate(),
    )
    .expect("future job builds")
    .with_writer_auth(auth_context());
    let future_job = BlobJobRecord {
        due_at_ms: unix_timestamp_millis().saturating_add(60_000),
        attempts: 1,
        last_error: Some("transient".to_string()),
        ..future_job
    };
    let (key_space, key, value) = blob_job_entry(&future_job).unwrap();
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected future job write event: {other:?}"),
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

    let result = drive(
        LiveVersionOperation::new(LiveVersionInput {
            local_node_id: node(1),
            auth_context: auth_context(),
            bucket: "bucket".to_string(),
            key: "key".to_string(),
            version_id,
            delete_marker: true,
        }),
        &context,
    )
    .await
    .expect("live queue succeeds");

    repair_live(&storage).await;
    assert!(!result, "a node without tasks arms no drain");
    let jobs = read_jobs(&storage).await;
    assert_eq!(
        jobs,
        vec![(blob_job_key(&future_job).unwrap().to_vec(), future_job)]
    );
}

#[tokio::test]
async fn repair_continues_jobs() {
    let storage = MemoryStorage::open();
    for id in 100..165 {
        write_relationship(&storage, &relationship(id, 2, None, true)).await;
    }
    write_live_obligation(&storage, Ulid::from_parts(91, 1)).await;

    repair_live(&storage).await;
    assert_eq!(read_jobs(&storage).await.len(), REPLICATION_JOB_LIMIT);
    assert_eq!(read_obligations(&storage).await.len(), 1);

    repair_live(&storage).await;
    assert_eq!(read_jobs(&storage).await.len(), 65);
    assert!(read_obligations(&storage).await.is_empty());
}

#[tokio::test]
async fn relationship_page_caps() {
    let storage = MemoryStorage::open();
    let writes = (200..1225)
        .map(|id| {
            let relationship = relationship(id, 2, None, true);
            (
                RELATIONSHIP_OUT_KEYSPACE,
                sync_relationship_key("bucket", relationship.id).into(),
                relationship.to_bytes().unwrap().into(),
            )
        })
        .collect();
    match storage
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::BatchWriteResult { .. }) => {}
        other => panic!("unexpected relationship batch write event: {other:?}"),
    }

    let first = read_relationships_limit(&storage, "bucket", None, REPLICATION_RELATIONSHIP_LIMIT)
        .await
        .unwrap();
    assert_eq!(first.values.len(), REPLICATION_RELATIONSHIP_LIMIT);
    let second = read_relationships_limit(
        &storage,
        "bucket",
        Some(first.next.clone().expect("relationship page continues")),
        REPLICATION_RELATIONSHIP_LIMIT,
    )
    .await
    .unwrap();
    assert_eq!(second.values.len(), 1);
    assert!(second.next.is_none());
}

#[tokio::test]
async fn future_job_pending() {
    let storage = MemoryStorage::open();
    let due_at_ms = unix_timestamp_millis().saturating_add(60_000);
    let record = BlobJobRecord::new(on_demand_input(), None, due_at_ms, Ulid::generate());
    let (key_space, key, value) = blob_job_entry(&record).unwrap();
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected job write event: {other:?}"),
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

    let result = process_blob_batch(&context)
        .await
        .expect("future-only drain succeeds");

    assert_eq!(result.processed, 0);
    assert!(!result.has_more_due);
    assert!(result.next_due_after.is_some());
}

#[tokio::test]
async fn past_due_settles() {
    let storage = MemoryStorage::open();
    // A finished pass remembered a retry that has since run and left the queue empty.
    let stale = ReplicationScanCursor {
        generation: 1,
        after: None,
        next_due_ms: Some(1),
    };
    advance_replication_cursor(&storage, stale)
        .await
        .expect("stale cursor persists");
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
        let result = process_blob_batch(&context)
            .await
            .expect("empty drain succeeds");
        assert!(!result.has_more_due);
        assert_eq!(
            result.next_due_after, None,
            "an empty queue must not re-arm"
        );
    }
}

#[tokio::test]
async fn canonical_scan_once() {
    let storage = MemoryStorage::open();
    let job = BlobJobRecord::new(
        on_demand_input(),
        None,
        unix_timestamp_millis(),
        Ulid::generate(),
    );
    write_blob_job(&storage, &job).await.expect("job writes");

    let before = storage.snapshot_metrics().requests_total;
    let scan = scan_due_jobs(&storage, unix_timestamp_millis(), 1)
        .await
        .expect("job scan succeeds");

    assert_eq!(scan.jobs.len(), 1);
    assert_eq!(
        storage.snapshot_metrics().requests_total - before,
        2,
        "canonical jobs need one bounded iteration"
    );
}

#[tokio::test]
async fn cursor_wraps_queue() {
    let storage = MemoryStorage::open();
    let first = BlobJobRecord::new(
        on_demand_input(),
        None,
        unix_timestamp_millis(),
        Ulid::generate(),
    );
    let mut second_input = on_demand_input();
    second_input.target = ReplicateScopeTarget::Object {
        key: "other".to_string(),
    };
    let second = BlobJobRecord::new(
        second_input,
        None,
        unix_timestamp_millis(),
        Ulid::generate(),
    );
    write_blob_job(&storage, &first)
        .await
        .expect("first job writes");
    write_blob_job(&storage, &second)
        .await
        .expect("second job writes");

    let first_scan = scan_due_jobs(&storage, unix_timestamp_millis(), 1)
        .await
        .expect("first cursor scan succeeds");
    advance_replication_cursor(&storage, first_scan.next_cursor.clone())
        .await
        .expect("first cursor persists");
    let before = storage.snapshot_metrics().requests_total;
    let second_scan = scan_due_jobs(&storage, unix_timestamp_millis(), 1)
        .await
        .expect("second cursor scan succeeds");
    advance_replication_cursor(&storage, second_scan.next_cursor.clone())
        .await
        .expect("second cursor persists");
    assert_eq!(
        storage.snapshot_metrics().requests_total - before,
        6,
        "resumed scans use one page and one monotonic cursor commit"
    );
    assert_eq!(first_scan.jobs.len(), 1);
    assert_eq!(second_scan.jobs.len(), 1);
    assert_ne!(first_scan.jobs[0].0, second_scan.jobs[0].0);

    let wrapped = scan_due_jobs(&storage, unix_timestamp_millis(), 1)
        .await
        .expect("cursor wrap succeeds");
    assert!(wrapped.jobs.is_empty());
    assert!(!wrapped.has_more_due);
    advance_replication_cursor(&storage, wrapped.next_cursor)
        .await
        .expect("wrapped cursor persists");
    let restarted = scan_due_jobs(&storage, unix_timestamp_millis(), 1)
        .await
        .expect("wrapped scan restarts");
    assert_eq!(restarted.jobs.len(), 1);
}

#[tokio::test]
async fn cursor_malformed_resets() {
    let storage = MemoryStorage::open();
    write_queue_record(
        &storage,
        NODE_STATE_KEYSPACE,
        REPLICATION_CURSOR_KEY.to_vec(),
        vec![0xff],
    )
    .await;
    write_blob_job(
        &storage,
        &BlobJobRecord::new(
            on_demand_input(),
            None,
            unix_timestamp_millis(),
            Ulid::generate(),
        ),
    )
    .await
    .expect("job writes");

    let scan = scan_due_jobs(&storage, unix_timestamp_millis(), 1)
        .await
        .expect("malformed cursor resets");
    assert_eq!(scan.jobs.len(), 1);
    advance_replication_cursor(&storage, scan.next_cursor)
        .await
        .expect("reset cursor persists");
    assert!(read_replication_cursor(&storage).await.is_ok());
}

#[tokio::test]
async fn repairs_duplicate_job() {
    let storage = MemoryStorage::open();
    let job = BlobJobRecord::new(
        on_demand_input(),
        None,
        unix_timestamp_millis(),
        Ulid::generate(),
    );
    let preferred = BlobJobRecord {
        attempts: 1,
        last_error: Some("retry".to_string()),
        ..job.clone()
    };
    write_blob_job(&storage, &job)
        .await
        .expect("canonical job writes");
    write_queue_record(
        &storage,
        REPLICATION_JOB_KEYSPACE,
        b"legacy-job".to_vec(),
        preferred.to_bytes().expect("job serializes"),
    )
    .await;

    let scan = scan_due_jobs(&storage, unix_timestamp_millis(), 2)
        .await
        .expect("duplicate repair succeeds");

    assert_eq!(scan.jobs.len(), 1);
    assert_eq!(scan.jobs[0].1.attempts, 1);
    assert_eq!(scan.jobs[0].0, blob_job_key(&preferred).unwrap().as_ref());
}

// A job that advanced under its own key while a copy under another key is repaired stays.
#[tokio::test]
async fn advanced_job_stays() {
    let job = BlobJobRecord::new(on_demand_input(), None, 5, Ulid::from_parts(1, 1));
    let tried = |attempts| BlobJobRecord {
        attempts,
        ..job.clone()
    };
    let legacy = (
        REPLICATION_JOB_KEYSPACE,
        ByteView::from(b"legacy-job".to_vec()),
        ByteView::from(tried(1).to_bytes().unwrap()),
    );
    let repair = async |context: DriverContext| {
        scan_due_jobs(&context.storage_handle, 5, 2).await.unwrap();
    };
    let advance = async |context: DriverContext| {
        let write = write_blob_job(&context.storage_handle, &tried(5)).await;
        write.unwrap();
    };
    assert_serial(&[legacy], repair, advance).await;
}

// A copy request never replaces a job that was tried and waits, also one that appears while the
// request is stored.
#[tokio::test]
async fn waiting_job_stays() {
    for at in 0.. {
        let storage = MemoryStorage::open();
        let context = test_context(storage.clone());
        let waiting = BlobJobRecord {
            attempts: 3,
            ..BlobJobRecord::new(on_demand_input(), None, u64::MAX, Ulid::from_parts(1, 1))
        };
        let queue = QueueBlobOperation::new(on_demand_input(), None).with_plaintext(true);
        let retry = async { write_blob_job(&storage, &waiting).await.unwrap() };
        let queued = run_between(&storage, at, drive(queue, &context), retry).await;
        if queued.is_none() {
            assert!(at > 0, "the request makes storage calls");
            return;
        }
        let key = blob_job_key(&waiting).unwrap().to_vec();
        let stored = read_value(&storage, REPLICATION_JOB_KEYSPACE, key).await;
        let stored = BlobJobRecord::from_bytes(&stored.expect("a job")).unwrap();
        assert_eq!(stored, waiting, "at call {at}");
    }
}

#[tokio::test]
async fn relationship_reads_batch() {
    let storage = MemoryStorage::open();
    let relationship = relationship(90, 2, None, true);
    write_relationship(&storage, &relationship).await;
    let jobs = vec![
        (
            Vec::new(),
            BlobJobRecord::new_relationship(
                on_demand_input(),
                None,
                relationship.id,
                unix_timestamp_millis(),
                Ulid::generate(),
            ),
        ),
        (
            Vec::new(),
            BlobJobRecord::new_relationship(
                on_demand_input(),
                None,
                relationship.id,
                unix_timestamp_millis(),
                Ulid::generate(),
            ),
        ),
    ];

    let before = storage.snapshot_metrics().requests_total;
    let found = read_job_relationships(&storage, &jobs)
        .await
        .expect("relationship read succeeds");

    assert_eq!(found.len(), 1);
    assert_eq!(
        found[&("bucket".to_string(), relationship.id)],
        relationship
    );
    assert_eq!(
        storage.snapshot_metrics().requests_total - before,
        1,
        "duplicate jobs share one bounded relationship batch read"
    );
}

#[tokio::test]
async fn keeps_corrupt_job() {
    let storage = MemoryStorage::open();
    write_corrupt_job(&storage, "000-corrupt-blob-job").await;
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

    let result = process_blob_batch(&context)
        .await
        .expect("corrupt-only drain succeeds");

    assert_eq!(result.processed, 0);
    assert!(!result.has_more_due, "a kept row is no work");
    assert!(result.next_due_after.is_none());
    assert!(blob_jobs_exist(&storage).await.unwrap(), "the row stays");
}

#[tokio::test]
async fn corrupt_precedes_valid() {
    let storage = MemoryStorage::open();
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
    write_corrupt_job(&storage, "000-corrupt-blob-job").await;
    drive(QueueBlobOperation::new(on_demand_input(), None), &context)
        .await
        .expect("queue succeeds");

    let result = process_blob_batch(&context)
        .await
        .expect("mixed corrupt/valid drain succeeds");

    assert_eq!(result.processed, 1);
    assert_eq!(result.failed, 1);
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1.attempts, 1);
}

#[tokio::test]
async fn keeps_corrupt_obligation() {
    let storage = MemoryStorage::open();
    write_corrupt_obligation(&storage, "000-corrupt-live-obligation").await;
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

    let result = process_blob_batch(&context)
        .await
        .expect("corrupt-only live drain succeeds");

    assert_eq!(result.processed, 0);
    assert!(!result.has_more_due, "a kept row is no work");
    assert!(result.next_due_after.is_none());
    assert!(blob_jobs_exist(&storage).await.unwrap(), "the row stays");
}

/// A full page of rows that do not decode is read past in the same pass, the rows stay, and a
/// pass that finds nothing else to do reports no more work.
#[tokio::test]
async fn passes_corrupt_page() {
    let storage = MemoryStorage::open();
    let version_id = Ulid::from_parts(5, 5);
    write_bucket(&storage, "bucket").await;
    write_relationship(&storage, &relationship(20, 2, None, true)).await;
    write_relationship(&storage, &relationship(21, 3, None, true)).await;
    write_materialized_version(&storage, "bucket", "key", version_id).await;
    for index in 0..OBLIGATION_BATCH_SIZE {
        let key = format!("000-corrupt-live-{index:03}");
        write_corrupt_obligation(&storage, &key).await;
    }
    write_live_obligation(&storage, version_id).await;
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

    let first = process_blob_batch(&context)
        .await
        .expect("valid live obligation drains behind the corrupt page");

    assert_eq!(first.processed, 2);
    assert_eq!(first.failed, 2);
    let limit = OBLIGATION_BATCH_SIZE + 1;
    let (kept, _) = aruna_storage::scan::iter_prefix_page(
        &storage,
        REPLICATION_OBLIGATION_KEYSPACE,
        None,
        None,
        limit,
        None,
    )
    .await
    .expect("obligations read");
    assert_eq!(
        kept.len(),
        OBLIGATION_BATCH_SIZE,
        "only the corrupt rows stay"
    );

    let idle = process_live_obligations(&context)
        .await
        .expect("a pass over corrupt rows runs");
    assert!(!idle.has_more, "a complete scan without work backs off");
}

/// Writes one obligation per key of `keys` in one batch.
async fn write_obligations(storage: &StorageHandle, keys: impl Iterator<Item = String>) {
    let writes = keys
        .enumerate()
        .map(|(index, key)| {
            let id = Ulid::from_parts(1_700_000_000_000, index as u128);
            let obligation = LiveObligationRecord::new(
                node(1),
                auth_context(),
                "bucket".to_string(),
                key,
                id,
                false,
            );
            live_obligation_entry(&obligation).expect("obligation encodes")
        })
        .collect();
    let write = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    let event = storage.send_storage_effect(write).await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));
}

async fn obligation_keys(storage: &StorageHandle) -> Vec<String> {
    let iter = StorageEffect::Iter {
        key_space: REPLICATION_OBLIGATION_KEYSPACE,
        prefix: None,
        start: None,
        limit: 2 * OBLIGATION_BATCH_SIZE,
        txn_id: None,
    };
    let Event::Storage(StorageEvent::IterResult { values, .. }) =
        storage.send_storage_effect(iter).await
    else {
        panic!("obligations are readable");
    };
    let records = values
        .iter()
        .map(|(_, value)| LiveObligationRecord::from_bytes(value).expect("obligation decodes"));
    records.map(|obligation| obligation.key).collect()
}

#[tokio::test]
async fn obligation_scan_rotates() {
    // A pass continues after the last obligation the previous one read, so obligations that
    // sort first and keep arriving never hold back later ones.
    let storage = MemoryStorage::open();
    write_bucket(&storage, "bucket").await;
    let late = (0..=OBLIGATION_BATCH_SIZE).map(|index| format!("z/{index:05}"));
    write_obligations(&storage, late).await;
    repair_live(&storage).await;
    let last = format!("z/{OBLIGATION_BATCH_SIZE:05}");
    assert_eq!(obligation_keys(&storage).await, vec![last]);
    let early = (0..OBLIGATION_BATCH_SIZE).map(|index| format!("a/{index:05}"));
    write_obligations(&storage, early).await;
    repair_live(&storage).await;
    let keys = obligation_keys(&storage).await;
    assert_eq!(
        keys.len(),
        OBLIGATION_BATCH_SIZE,
        "the later one went first"
    );
    assert!(keys.iter().all(|key| key.starts_with("a/")));
    // The next pass wraps to the start.
    repair_live(&storage).await;
    assert!(obligation_keys(&storage).await.is_empty());
}

#[test]
fn lag_dates_obligation() {
    // A retried job's lag counts from when its version was written, not from its due time.
    let version_id = Ulid::from_parts(1_000, 7);
    let mut input = on_demand_input();
    input.target = ReplicateScopeTarget::Version {
        key: "key".to_string(),
        version_id,
    };
    let job = BlobJobRecord::new(input, Some(false), 9_000, Ulid::generate());
    assert_eq!(job.owed_since_ms(), 1_000);
}

// A large import into a bucket nothing replicates to leaves one obligation per file; they
// are retired in one pass with a fixed number of requests, not one transaction each.
#[tokio::test]
async fn idle_obligations_retired() {
    let storage = MemoryStorage::open();
    write_bucket(&storage, "bucket").await;
    for index in 0..300u64 {
        let Effect::Storage(effect) = build_live_obligation(
            node(1),
            auth_context(),
            "bucket".to_string(),
            format!("key-{index:03}"),
            Ulid::from_parts(index, 1),
            false,
            None,
        )
        .expect("obligation effect builds") else {
            panic!("expected storage effect");
        };
        storage.send_storage_effect(effect).await;
    }

    let before = storage.snapshot_metrics().requests_total;
    repair_live(&storage).await;

    assert!(storage.snapshot_metrics().requests_total - before < 16);
    let remaining = storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: REPLICATION_OBLIGATION_KEYSPACE,
            prefix: None,
            start: None,
            limit: 1,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        remaining,
        Event::Storage(StorageEvent::IterResult { values, .. }) if values.is_empty()
    ));
    assert!(read_jobs(&storage).await.is_empty());
}

// Retiring keeps a stored job that is retrying, whether its range holds only the queued jobs
// or other jobs too, and keeps an obligation whose continuation changed since it was read.
#[tokio::test]
async fn retire_keeps_retries() {
    let storage = MemoryStorage::open();
    let job = |key: &str, attempts: u32| {
        let target = ReplicateScopeTarget::Object {
            key: key.to_string(),
        };
        let input = ReplicateScopeInput {
            target,
            ..on_demand_input()
        };
        let mut job = BlobJobRecord::new(input, None, 5, Ulid::generate());
        job.attempts = attempts;
        job
    };
    let obligation = |key: &str| {
        LiveObligationRecord::new(
            node(1),
            auth_context(),
            "bucket".to_string(),
            key.to_string(),
            Ulid::from_parts(1, 1),
            false,
        )
    };
    let mut continued = obligation("continued");
    continued.continuation = Some(LiveReplicationContinuation {
        relationships_complete: true,
        ..Default::default()
    });
    for record in [obligation("fresh"), continued.clone()] {
        store_obligation(&storage, &record).await.unwrap();
    }
    write_blob_job(&storage, &job("a", 3)).await.unwrap();
    let retired = vec![
        (
            live_obligation_key(&obligation("fresh")).unwrap().to_vec(),
            None,
        ),
        (
            live_obligation_key(&continued).unwrap().to_vec(),
            Some(LiveReplicationContinuation::default()),
        ),
    ];
    let queued = || vec![job("a", 0), job("c", 0)];
    retire_obligations(&storage, retired, queued(), (None, None))
        .await
        .unwrap();
    write_blob_job(&storage, &job("b", 0)).await.unwrap();
    write_blob_job(&storage, &job("c", 2)).await.unwrap();
    retire_obligations(&storage, Vec::new(), queued(), (None, None))
        .await
        .unwrap();

    let attempts: Vec<_> = (read_jobs(&storage).await.into_iter())
        .map(|(_, job)| job.attempts)
        .collect();
    assert_eq!(attempts, [3, 0, 2], "retrying jobs a and c are kept");
    let remaining = storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: REPLICATION_OBLIGATION_KEYSPACE,
            prefix: None,
            start: None,
            limit: 8,
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::IterResult { values, .. }) = remaining else {
        panic!("obligations are readable");
    };
    let kept: Vec<_> = (values.iter())
        .map(|(_, value)| LiveObligationRecord::from_bytes(value).unwrap().key)
        .collect();
    assert_eq!(kept, ["continued"], "only the changed obligation stays");
}

#[tokio::test]
async fn hop_limit_retires() {
    // A hop-exhausted obligation is never scanned for relationships, so it
    // must be deleted instead of blocking the head of the scan forever.
    let storage = MemoryStorage::open();
    let record = LiveObligationRecord::new(
        node(1),
        auth_context(),
        "bucket".to_string(),
        "key".to_string(),
        Ulid::from_parts(6, 6),
        false,
    )
    .with_origin(Some(SyncOrigin {
        relationship_id: Ulid::from(9u128),
        hop_count: 4,
    }));
    store_obligation(&storage, &record)
        .await
        .expect("obligation persists");

    repair_live(&storage).await;

    assert!(read_obligations(&storage).await.is_empty());
}

#[tokio::test]
async fn delete_keeps_requeued() {
    // A repair pass must not delete an obligation a concurrent writer
    // re-enqueued: the newer version would never replicate.
    let storage = MemoryStorage::open();
    let mut record = LiveObligationRecord::new(
        node(1),
        auth_context(),
        "bucket".to_string(),
        "key".to_string(),
        Ulid::from_parts(7, 7),
        false,
    );
    record.continuation = Some(LiveReplicationContinuation::default());
    store_obligation(&storage, &record)
        .await
        .expect("obligation persists");
    let key = live_obligation_key(&record)
        .expect("obligation key builds")
        .to_vec();
    let observed = LiveReplicationContinuation {
        relationship_after: Some(vec![1]),
        relationships_complete: false,
        members_done: false,
    };

    delete_live_obligation(&storage, key.clone(), Some(&observed))
        .await
        .expect("stale delete is a no-op");
    assert_eq!(read_obligations(&storage).await.len(), 1);

    delete_live_obligation(&storage, key, record.continuation.as_ref())
        .await
        .expect("matching delete succeeds");
    assert!(read_obligations(&storage).await.is_empty());
}

#[tokio::test]
async fn stale_write_ignored() {
    // Rewinding the stored scan position would re-queue work the drain
    // already finished, so an older continuation must not win.
    let storage = MemoryStorage::open();
    let mut record = LiveObligationRecord::new(
        node(1),
        auth_context(),
        "bucket".to_string(),
        "key".to_string(),
        Ulid::from_parts(8, 8),
        false,
    );
    record.continuation = Some(LiveReplicationContinuation {
        relationship_after: Some(vec![2]),
        relationships_complete: false,
        members_done: false,
    });
    store_obligation(&storage, &record)
        .await
        .expect("obligation persists");
    let mut stale = record.clone();
    stale.continuation = Some(LiveReplicationContinuation {
        relationship_after: Some(vec![1]),
        relationships_complete: false,
        members_done: false,
    });

    store_obligation(&storage, &stale)
        .await
        .expect("stale write is a no-op");

    let stored = read_obligations(&storage).await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].continuation, record.continuation);
}

#[tokio::test]
async fn denied_standalone_drops() {
    // A job without a relationship revalidates its own writer; a denied
    // writer must retire the job instead of retrying it forever.
    let storage = MemoryStorage::open();
    let group_id = Ulid::from_parts(2, 2);
    write_bucket(&storage, "bucket").await;
    write_auth_docs(&storage, group_id).await;
    write_group(&storage, group_id).await;
    write_materialized_version(&storage, "bucket", "key", Ulid::from_parts(5, 5)).await;
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage.clone())
        .await
        .expect("net handle starts");
    let path = object_permission_path(realm(), group_id, net_handle.node_id(), "bucket", "key");
    write_group_policy(&storage, group_id, &format!("path == '{path}'")).await;
    let context = DriverContext {
        storage_handle: storage.clone(),
        net_handle: Some(net_handle),
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    drive(QueueBlobOperation::new(on_demand_input(), None), &context)
        .await
        .expect("queue succeeds");

    let result = process_blob_batch(&context)
        .await
        .expect("denied writer is terminal");

    assert_eq!(result.succeeded, 0);
    assert_eq!(result.failed, 1);
    assert!(read_jobs(&storage).await.is_empty());
}

#[tokio::test]
async fn live_obligation_repairs() {
    let storage = MemoryStorage::open();
    let version_id = Ulid::from_parts(4, 4);
    write_bucket(&storage, "bucket").await;
    write_relationship(&storage, &relationship(22, 2, None, true)).await;
    write_relationship(&storage, &relationship(23, 3, None, true)).await;
    write_materialized_version(&storage, "bucket", "key", version_id).await;
    write_live_obligation(&storage, version_id).await;

    repair_live(&storage).await;

    assert!(read_obligations(&storage).await.is_empty());
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 2);
    assert!(jobs.iter().all(|(_, job)| job.relationship_id.is_some()));
}

#[tokio::test]
async fn failed_drain_retains() {
    let storage = MemoryStorage::open();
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
    drive(QueueBlobOperation::new(on_demand_input(), None), &context)
        .await
        .expect("queue succeeds");

    let result = process_blob_batch(&context)
        .await
        .expect("drain stores retry metadata");

    assert_eq!(result.failed, 1);
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1.attempts, 1);
    assert!(jobs[0].1.last_error.is_some());
}

#[tokio::test]
async fn missing_version_fails() {
    // An on-demand version absent on the source fails its request instead of retrying.
    let storage = MemoryStorage::open();
    write_bucket(&storage, "bucket").await;
    write_auth_docs(&storage, Ulid::from_parts(2, 2)).await;
    write_group(&storage, Ulid::from_parts(2, 2)).await;
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage.clone())
        .await
        .expect("net handle starts");
    let context = DriverContext {
        net_handle: Some(net_handle),
        ..plain_context(&storage)
    };
    let target = ReplicateScopeTarget::Version {
        key: "key".to_string(),
        version_id: Ulid::from_parts(5, 5),
    };
    let input = ReplicateScopeInput {
        target,
        ..on_demand_input()
    };
    drive(QueueBlobOperation::new(input, None), &context)
        .await
        .expect("queue succeeds");

    let result = process_blob_batch(&context).await.expect("drain succeeds");

    assert_eq!((result.succeeded, result.failed), (0, 1));
    assert!(read_jobs(&storage).await.is_empty());
}

#[tokio::test]
async fn empty_drain_deletes() {
    // Standalone jobs revalidate the writer against the local node.
    let storage = MemoryStorage::open();
    write_bucket(&storage, "bucket").await;
    write_auth_docs(&storage, Ulid::from_parts(2, 2)).await;
    write_group(&storage, Ulid::from_parts(2, 2)).await;
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage.clone())
        .await
        .expect("net handle starts");
    let context = DriverContext {
        storage_handle: storage.clone(),
        net_handle: Some(net_handle),
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    drive(
        QueueBlobOperation::new(
            ReplicateScopeInput {
                target: ReplicateScopeTarget::Bucket,
                ..on_demand_input()
            },
            None,
        ),
        &context,
    )
    .await
    .expect("queue succeeds");

    let result = process_blob_batch(&context).await.expect("drain succeeds");

    assert_eq!(result.succeeded, 1);
    assert!(read_jobs(&storage).await.is_empty());
}

/// A drain context for standalone jobs over `markers` delete markers in "bucket", one per key.
async fn marker_context(markers: u128) -> (StorageHandle, DriverContext) {
    let storage = MemoryStorage::open();
    write_bucket(&storage, "bucket").await;
    write_auth_docs(&storage, Ulid::from_parts(2, 2)).await;
    write_group(&storage, Ulid::from_parts(2, 2)).await;
    let marker = BlobVersion::deleted(SystemTime::UNIX_EPOCH, user());
    let rows = (0..markers)
        .map(|index| {
            let key = VersionKey::new(
                "bucket",
                format!("other-{index:05}"),
                Ulid::from_parts(1, index),
            );
            let value = marker.to_bytes().unwrap();
            (
                BLOB_VERSIONS_KEYSPACE,
                key.to_bytes().unwrap().into(),
                value.into(),
            )
        })
        .collect();
    write_rows(&storage, rows).await.unwrap();
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage.clone())
        .await
        .expect("net handle starts");
    let mut context = test_context(storage.clone());
    context.net_handle = Some(net_handle);
    (storage, context)
}

async fn saved_places(storage: &StorageHandle) -> usize {
    let prefix = b"blob_scope_resume/".to_vec().into();
    let (rows, _) = aruna_storage::scan::iter_prefix_page(
        storage,
        NODE_STATE_KEYSPACE,
        Some(prefix),
        None,
        16,
        None,
    )
    .await
    .unwrap();
    rows.len()
}

async fn queue_markers(context: &DriverContext, target: ReplicateScopeTarget) {
    let input = ReplicateScopeInput {
        target,
        replicate_delete_markers: false,
        ..on_demand_input()
    };
    drive(QueueBlobOperation::new(input, None), context)
        .await
        .expect("queue succeeds");
}

#[tokio::test]
async fn long_scope_resumes() {
    // A bucket past the version budget saves its place and the next drain finishes it.
    let (storage, context) = marker_context(1100).await;
    queue_markers(&context, ReplicateScopeTarget::Bucket).await;

    let first = process_blob_batch(&context).await.expect("drain runs");
    assert!(first.has_more_due);
    assert_eq!((first.succeeded, first.failed), (0, 0));
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        (jobs[0].1.attempts, jobs[0].1.last_error.as_ref()),
        (0, None)
    );
    assert_eq!(saved_places(&storage).await, 1);

    let second = process_blob_batch(&context).await.expect("drain runs");
    assert_eq!((second.succeeded, second.failed), (1, 0));
    assert!(read_jobs(&storage).await.is_empty());
    assert_eq!(saved_places(&storage).await, 0);
}

#[tokio::test]
async fn failed_version_requeues() {
    // A version whose stored bytes are missing cannot be copied. It goes on as a job of its own,
    // and the scope job passes it and finishes the versions behind the budget.
    let (storage, context) = marker_context(1100).await;
    let version_id = Ulid::from_parts(3, 3);
    write_materialized_version(&storage, "bucket", "broken", version_id).await;
    queue_markers(&context, ReplicateScopeTarget::Bucket).await;

    process_blob_batch(&context).await.expect("drain runs");
    assert_eq!(read_jobs(&storage).await.len(), 2);
    assert_eq!(saved_places(&storage).await, 1);

    process_blob_batch(&context).await.expect("drain runs");
    let jobs = read_jobs(&storage).await;
    assert_eq!(jobs.len(), 1, "the scope job is done");
    let target = ReplicateScopeTarget::Version {
        key: "broken".to_string(),
        version_id,
    };
    assert_eq!(jobs[0].1.input.target, target);
    assert!(jobs[0].1.attempts >= 1 && jobs[0].1.last_error.is_some());
    assert_eq!(saved_places(&storage).await, 0);
}

#[tokio::test]
async fn object_ignores_others() {
    // Unrelated keys past the budget do not slow an exact object job.
    let (storage, context) = marker_context(1100).await;
    let key = "key".to_string();
    let marker = BlobVersion::deleted(SystemTime::UNIX_EPOCH, user());
    let row = VersionKey::new("bucket", key.clone(), Ulid::from_parts(9, 9));
    let rows = vec![(
        BLOB_VERSIONS_KEYSPACE,
        row.to_bytes().unwrap().into(),
        marker.to_bytes().unwrap().into(),
    )];
    write_rows(&storage, rows).await.unwrap();
    queue_markers(&context, ReplicateScopeTarget::Object { key }).await;

    let result = process_blob_batch(&context).await.expect("drain runs");

    assert_eq!((result.succeeded, result.failed), (1, 0));
    assert!(read_jobs(&storage).await.is_empty());
    assert_eq!(saved_places(&storage).await, 0);
}

#[test]
fn job_stats_pages() {
    let relationship = Ulid::from_parts(7, 7);
    let row = |relationship_id, enqueued_at_ms| {
        let mut record =
            BlobJobRecord::new(on_demand_input(), None, enqueued_at_ms, Ulid::generate());
        record.relationship_id = relationship_id;
        (
            Key::from(b"row".to_vec()),
            Value::from(record.to_bytes().unwrap()),
        )
    };
    let mut operation = JobStatsOperation::new(relationship);
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Page { after: None, .. }))
    ));
    let first = IoResult::Page {
        rows: vec![row(Some(relationship), 30), row(None, 5)],
        next: Some(b"row".to_vec().into()),
    };
    assert!(matches!(
        operation.next(first),
        Ok(Next::Call(IoCall::Page { after: Some(_), .. }))
    ));
    let last = IoResult::Page {
        rows: vec![row(Some(relationship), 20)],
        next: None,
    };
    assert_eq!(operation.next(last), Ok(Next::Done((2, Some(20)))));
    let mut wrong = JobStatsOperation::new(relationship);
    wrong.first().unwrap();
    assert!(wrong.next(IoResult::Done).is_err());
    assert!(wrong.abort().is_empty());
}

#[test]
fn stats_skip_unreadable() {
    // An unreadable job of another relationship is skipped; one of the asked relationship
    // still fails, so the relationship never reads as caught up.
    let asked = Ulid::from_parts(7, 7);
    let stats = |relationship_id| {
        let mut record = BlobJobRecord::new(on_demand_input(), None, 1, Ulid::generate());
        record.relationship_id = relationship_id;
        let rows = vec![(blob_job_key(&record).unwrap(), Value::from(vec![0xff]))];
        let mut operation = JobStatsOperation::new(asked);
        operation.first().unwrap();
        operation.next(IoResult::Page { rows, next: None })
    };
    assert_eq!(
        stats(Some(Ulid::from_parts(8, 8))),
        Ok(Next::Done((0, None)))
    );
    assert!(stats(Some(asked)).is_err());
}
