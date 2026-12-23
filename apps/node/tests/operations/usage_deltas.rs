//! Tests that object writes, deletes and copies book the right usage bytes and obey quotas.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::format::Compression;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::topology::open_store;
use aruna_blob::blob::BlobHandler;
use aruna_core::blob_records::HeadAliasContext;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, NODE_STATS_KEYSPACE, NODE_SUBJECT_KEYSPACE, S3_BUCKET_KEYSPACE,
    USAGE_STATS_KEYSPACE,
};
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::{GroupQuotaOverride, QuotaConfig, RealmId};
use aruna_core::structs::placement::node_subject::{NODE_SUBJECT_KEY, NodeSubjectRecord};
use aruna_core::structs::placement::policy::PlacementSubject;
use aruna_core::structs::placement::policy::attachment::PolicyRefMode;
use aruna_core::structs::storage::blob::{
    Backend, BackendConfig, BlobHeadKey, BucketInfo, CurrentVersionPointer,
};
use aruna_core::structs::storage::multipart::MultipartChecksumType;
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::structs::storage::usage::{
    BucketCounters, NodeUsageSnapshot, USAGE_BUCKET_PREFIX, USAGE_COMPLETE_KEY, UsageCounters,
    dirty_group_key, global_shard_keys, usage_bucket_key, usage_group_key, usage_snapshot_key,
};
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::bucket::create::CreateBucketOperation;
use aruna_ops_data::s3::bucket::delete::DeleteBucketOperation;
use aruna_ops_data::s3::multipart::abort::{AbortUploadInput, AbortUploadOperation};
use aruna_ops_data::s3::multipart::complete::{
    CompleteMultipartPart, CompleteUploadError, CompleteUploadInput, CompleteUploadOperation,
    CompleteUploadResult,
};
use aruna_ops_data::s3::multipart::create::{CreateMultipartInput, CreateMultipartOperation};
use aruna_ops_data::s3::multipart::part_upload::{
    UploadPartInput, UploadPartOperation, UploadPartResult,
};
use aruna_ops_data::s3::object::delete::{
    DeleteObjectInput, DeleteObjectOperation, DeleteObjectResult,
};
use aruna_ops_data::s3::object::put::{
    PutObjectConfig, PutObjectError, PutObjectInput, PutObjectOperation, PutObjectResult,
};
use aruna_ops_data::s3::policy::successor::{
    MintSuccessorOperation, SuccessorOutcome, SuccessorPlan,
};
use aruna_ops_data::s3::realm_usage::{RealmUsageOperation, RealmUsageScope};
use aruna_ops_data::s3::usage_rebuild::RebuildStatsOperation;
use aruna_ops_data::transfer::copy::{
    CopyObjectInput, CopyReferences, CopyResultData, CopySourceConditions,
};
use aruna_p2p::NetHandle;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use tempfile::TempDir;
use ulid::Ulid;

struct Harness {
    _temp_dir: TempDir,
    driver: DriverContext,
    realm_id: RealmId,
    node_id: NodeId,
    created_by: UserId,
}

async fn setup() -> Harness {
    setup_on(tempfile::tempdir().unwrap(), MemoryStorage::open()).await
}

async fn setup_on(temp_dir: TempDir, storage_handle: StorageHandle) -> Harness {
    let temp_root = temp_dir.path().to_str().unwrap();
    let blob_root = format!("{temp_root}/blobstore");
    std::fs::create_dir_all(&blob_root).unwrap();

    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::FileSystem,
            root: blob_root,
            service_config: HashMap::new(),
            bucket_prefix: Some("aruna_".to_string()),
            max_bucket_size: Some(100_000),
            multipart_bucket: Some("uploaded-parts".to_string()),
            timeouts: Default::default(),
        },
        storage_handle.clone(),
        net_handle.clone(),
    )
    .await
    .unwrap();

    let realm_id = RealmId::from_bytes([7u8; 32]);
    let node_id = net_handle.node_id();
    Harness {
        _temp_dir: temp_dir,
        driver: DriverContext {
            storage_handle,
            net_handle: Some(net_handle),
            blob_handle: Some(blob_handle),
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        },
        realm_id,
        node_id,
        created_by: UserId::local(Ulid::generate(), realm_id),
    }
}

fn stream_from_bytes(bytes: &[u8]) -> BackendStream<Result<bytes::Bytes, StreamError>> {
    BackendStream::new(tokio_util::io::ReaderStream::new(std::io::Cursor::new(
        bytes.to_vec(),
    )))
}

async fn create_bucket(h: &Harness, bucket: &str, group_id: Ulid) {
    drive(
        CreateBucketOperation::new(
            bucket.to_string(),
            BucketInfo {
                group_id,
                created_at: std::time::SystemTime::now(),
                created_by: h.created_by,
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            },
        ),
        &h.driver,
    )
    .await
    .unwrap();
}

async fn put_object(
    h: &Harness,
    bucket: &str,
    key: &str,
    group_id: Ulid,
    data: &[u8],
) -> PutObjectResult {
    drive(
        PutObjectOperation::new(PutObjectConfig {
            user_id: h.created_by,
            group_id,
            realm_id: h.realm_id,
            node_id: h.node_id,
            request: PutObjectInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                content_length: Some(data.len() as u64),
                body: Some(stream_from_bytes(data)),
            },
            expected_checksums: vec![],
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: None,
            routing: RoutingSnapshot::single(group_id),
        }),
        &h.driver,
    )
    .await
    .unwrap()
}

async fn delete_object(
    h: &Harness,
    bucket: &str,
    key: &str,
    group_id: Ulid,
    version_id: Option<Ulid>,
) -> DeleteObjectResult {
    drive(
        DeleteObjectOperation::new(DeleteObjectInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            version_id,
            group_id,
            realm_id: h.realm_id,
            node_id: h.node_id,
            deleted_by: h.created_by,
        }),
        &h.driver,
    )
    .await
    .unwrap()
}

async fn create_upload(h: &Harness, bucket: &str, key: &str, group_id: Ulid) -> Ulid {
    drive(
        CreateMultipartOperation::new(CreateMultipartInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            group_id,
            created_by: h.created_by,
            checksum_hint: None,
            routing: RoutingSnapshot::single(group_id),
        }),
        &h.driver,
    )
    .await
    .unwrap()
    .record
    .upload_id
}

async fn upload_part(
    h: &Harness,
    bucket: &str,
    key: &str,
    upload_id: Ulid,
    part_number: u16,
    bytes: &[u8],
) -> UploadPartResult {
    drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            upload_id,
            part_number,
            content_length: Some(bytes.len() as u64),
            body: Some(stream_from_bytes(bytes)),
            created_by: h.created_by,
            expected_checksums: vec![],
        }),
        &h.driver,
    )
    .await
    .unwrap()
}

async fn complete_upload(
    h: &Harness,
    bucket: &str,
    key: &str,
    upload_id: Ulid,
    parts: &[UploadPartResult],
    object_size: u64,
) -> CompleteUploadResult {
    drive(
        CompleteUploadOperation::new(CompleteUploadInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            upload_id,
            realm_id: h.realm_id,
            node_id: h.node_id,
            completed_parts: parts
                .iter()
                .enumerate()
                .map(|(idx, part)| CompleteMultipartPart {
                    part_number: (idx + 1) as u16,
                    etag: Some(hex::encode(part.location.hashes.get("md5").unwrap())),
                    expected_checksums: vec![],
                })
                .collect(),
            expected_checksums: vec![],
            checksum_algorithm: None,
            checksum_type: MultipartChecksumType::FullObject,
            checksum_type_explicit: false,
            object_size: Some(object_size),
            created_by: h.created_by,
            quota_ceiling: None,
            now_ms: aruna_clock::unix_timestamp_millis(),
        }),
        &h.driver,
    )
    .await
    .unwrap()
}

/// Every usage row as stored: bucket rows hold [`BucketCounters`], the others [`UsageCounters`].
async fn usage_rows(ctx: &DriverContext) -> Vec<(Vec<u8>, Vec<u8>)> {
    let Event::Storage(StorageEvent::IterResult { values, .. }) = ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: USAGE_STATS_KEYSPACE,
            prefix: None,
            start: None,
            limit: 4096,
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected iter event");
    };
    let rows = values.into_iter();
    rows.map(|(key, value)| (key.to_vec(), value.to_vec()))
        .collect()
}

async fn read_usage_stats(ctx: &DriverContext) -> Vec<(Vec<u8>, UsageCounters)> {
    let rows = usage_rows(ctx).await.into_iter();
    rows.filter(|(key, _)| !key.starts_with(USAGE_BUCKET_PREFIX.as_bytes()))
        .filter(|(key, _)| key != USAGE_COMPLETE_KEY)
        .map(|(key, value)| (key, UsageCounters::from_bytes(&value).unwrap()))
        .collect()
}

async fn bucket_rows(ctx: &DriverContext) -> BTreeMap<Vec<u8>, BucketCounters> {
    let rows = usage_rows(ctx).await.into_iter();
    rows.filter(|(key, _)| key.starts_with(USAGE_BUCKET_PREFIX.as_bytes()))
        .map(|(key, value)| (key, BucketCounters::from_bytes(&value).unwrap()))
        .collect()
}

async fn read_bucket(ctx: &DriverContext, bucket: &str) -> BucketCounters {
    let mut rows = bucket_rows(ctx).await;
    rows.remove(&usage_bucket_key(bucket))
        .expect("the bucket row")
}

/// Effective, reader-visible counters: the summed global total across all 64 shards, plus every
/// non-zero per-group counter.
async fn effective_usage(ctx: &DriverContext) -> (UsageCounters, BTreeMap<Vec<u8>, UsageCounters>) {
    let mut global = UsageCounters::default();
    let mut groups = BTreeMap::new();
    for (key, counters) in read_usage_stats(ctx).await {
        if key.starts_with(b"global/") {
            global.add(&counters).unwrap();
        } else if key.starts_with(b"group/") && counters != UsageCounters::default() {
            groups.insert(key, counters);
        }
    }
    (global, groups)
}

async fn read_group(ctx: &DriverContext, group_id: Ulid) -> UsageCounters {
    for (key, counters) in read_usage_stats(ctx).await {
        if key == usage_group_key(group_id) {
            return counters;
        }
    }
    UsageCounters::default()
}

async fn read_global(ctx: &DriverContext) -> UsageCounters {
    let shard_keys: std::collections::HashSet<Vec<u8>> = global_shard_keys().into_iter().collect();
    let mut global = UsageCounters::default();
    for (key, counters) in read_usage_stats(ctx).await {
        if shard_keys.contains(&key) {
            global.add(&counters).unwrap();
        }
    }
    global
}

/// The rebuild-as-oracle assertion: recomputing all counters from a full keyspace
/// scan must leave the reader-visible counters byte-identical to what the
/// incremental bookkeeping produced.
async fn assert_matches_rebuild(ctx: &DriverContext) {
    let before = (effective_usage(ctx).await, bucket_rows(ctx).await);
    drive(RebuildStatsOperation::new(), ctx).await.unwrap();
    let after = (effective_usage(ctx).await, bucket_rows(ctx).await);
    assert_eq!(
        before, after,
        "incremental counters diverged from rebuilt truth: before={before:?} after={after:?}"
    );
}

#[tokio::test]
async fn bucket_delta_updates() {
    let h = setup().await;
    let group_id = Ulid::generate();

    create_bucket(&h, "counted", group_id).await;
    assert_eq!(read_global(&h.driver).await.buckets, 1);
    assert_eq!(read_group(&h.driver, group_id).await.buckets, 1);
    assert_matches_rebuild(&h.driver).await;

    // delete_bucket refuses non-empty buckets, so only empty deletion is drivable.
    drive(DeleteBucketOperation::new("counted".to_string()), &h.driver)
        .await
        .unwrap();
    assert_eq!(read_global(&h.driver).await.buckets, 0);
    assert_eq!(read_group(&h.driver, group_id).await.buckets, 0);
    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn put_delta_updates() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let data = b"hello world";
    put_object(&h, "bucket", "fresh.txt", group_id, data).await;

    let global = read_global(&h.driver).await;
    assert_eq!(global.buckets, 1);
    assert_eq!(global.objects, 1);
    assert_eq!(global.stored_blobs, 1);
    assert_eq!(global.stored_bytes, data.len() as u64);
    assert_eq!(global.logical_bytes, data.len() as u64);

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.buckets, 1);
    assert_eq!(group.objects, 1);
    // Per-group counter tracks logical usage only; stored_* live on the global total.
    assert_eq!(group.stored_blobs, 0);
    assert_eq!(group.stored_bytes, 0);
    assert_eq!(group.logical_bytes, data.len() as u64);

    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn parallel_group_puts() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    // Every upload into one group changes the same group counter rows.
    let uploads: Vec<(String, Vec<u8>)> = (0..32u8)
        .map(|i| (format!("file-{i}"), vec![i; 100 + usize::from(i)]))
        .collect();
    let results = futures_util::future::join_all(
        uploads
            .iter()
            .map(|(key, data)| try_put_object(&h, "bucket", key, group_id, data, None)),
    )
    .await;
    for (result, (key, _)) in results.into_iter().zip(&uploads) {
        if let Err(error) = result {
            panic!("parallel put of {key} failed: {error}");
        }
    }

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.objects, uploads.len() as u64);
    assert_eq!(
        group.logical_bytes,
        uploads
            .iter()
            .map(|(_, data)| data.len() as u64)
            .sum::<u64>()
    );
    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn overwrite_accumulates_bytes() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let first = b"first";
    let second = b"second-longer";
    put_object(&h, "bucket", "same.txt", group_id, first).await;
    put_object(&h, "bucket", "same.txt", group_id, second).await;

    // Overwrite semantics are accumulate-per-version, not replace.
    let global = read_global(&h.driver).await;
    assert_eq!(global.objects, 1);
    assert_eq!(global.stored_blobs, 2);
    assert_eq!(global.stored_bytes, (first.len() + second.len()) as u64);
    assert_eq!(global.logical_bytes, (first.len() + second.len()) as u64);

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.objects, 1);
    assert_eq!(group.logical_bytes, (first.len() + second.len()) as u64);

    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn duplicate_content_counts() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let data = b"identical";
    put_object(&h, "bucket", "same.txt", group_id, data).await;
    put_object(&h, "bucket", "same.txt", group_id, data).await;

    // The blob deduplicates physically (one stored blob) but each materialized
    // version still counts logically, so logical_bytes is charged twice.
    let global = read_global(&h.driver).await;
    assert_eq!(global.objects, 1);
    assert_eq!(global.stored_blobs, 1);
    assert_eq!(global.stored_bytes, data.len() as u64);
    assert_eq!(global.logical_bytes, 2 * data.len() as u64);

    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn marker_keeps_bytes() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let data = b"payload";
    put_object(&h, "bucket", "obj.txt", group_id, data).await;

    // A versioned delete (version_id: None) writes a delete marker over the live head.
    let result = delete_object(&h, "bucket", "obj.txt", group_id, None).await;
    assert!(result.delete_marker);

    let global = read_global(&h.driver).await;
    assert_eq!(global.objects, 0);
    assert_eq!(global.stored_blobs, 1);
    assert_eq!(global.stored_bytes, data.len() as u64);
    assert_eq!(global.logical_bytes, data.len() as u64);

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.objects, 0);
    assert_eq!(group.logical_bytes, data.len() as u64);

    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn put_revives_object() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let first = b"first-body";
    let second = b"second-body-2";
    put_object(&h, "bucket", "obj.txt", group_id, first).await;
    delete_object(&h, "bucket", "obj.txt", group_id, None).await;
    put_object(&h, "bucket", "obj.txt", group_id, second).await;

    // The key is live again. Both materialized versions still count logically and
    // both distinct blobs are stored; the delete marker contributes nothing.
    let global = read_global(&h.driver).await;
    assert_eq!(global.objects, 1);
    assert_eq!(global.stored_blobs, 2);
    assert_eq!(global.stored_bytes, (first.len() + second.len()) as u64);
    assert_eq!(global.logical_bytes, (first.len() + second.len()) as u64);

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.objects, 1);
    assert_eq!(group.logical_bytes, (first.len() + second.len()) as u64);

    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn delete_frees_bytes() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let data = b"payload";
    let put = put_object(&h, "bucket", "obj.txt", group_id, data).await;

    // A permanent delete by version id removes the only (live) version: the object and its
    // logical bytes are freed.
    delete_object(&h, "bucket", "obj.txt", group_id, Some(put.version_id)).await;

    let global = read_global(&h.driver).await;
    assert_eq!(global.objects, 0);
    assert_eq!(global.logical_bytes, 0);
    assert_eq!(global.stored_blobs, 1);
    assert_eq!(global.stored_bytes, data.len() as u64);

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.objects, 0);
    assert_eq!(group.logical_bytes, 0);

    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn staging_counts_nothing() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let part1 = vec![b'h'; 5 * 1024 * 1024];
    let part2 = b"world!!";
    let upload_id = create_upload(&h, "bucket", "big.bin", group_id).await;
    upload_part(&h, "bucket", "big.bin", upload_id, 1, &part1).await;
    upload_part(&h, "bucket", "big.bin", upload_id, 2, part2).await;

    // Staged parts live outside the content-addressed blob keyspace.
    let staged = read_global(&h.driver).await;
    assert_eq!(staged.objects, 0);
    assert_eq!(staged.stored_blobs, 0);
    assert_eq!(staged.stored_bytes, 0);
    assert_eq!(staged.logical_bytes, 0);
    assert_matches_rebuild(&h.driver).await;

    // Completion charges the object exactly once, for the assembled blob.
    let part1_result = upload_part(&h, "bucket", "big.bin", upload_id, 1, &part1).await;
    let part2_result = upload_part(&h, "bucket", "big.bin", upload_id, 2, part2).await;
    let size = (part1.len() + part2.len()) as u64;
    complete_upload(
        &h,
        "bucket",
        "big.bin",
        upload_id,
        &[part1_result, part2_result],
        size,
    )
    .await;

    let global = read_global(&h.driver).await;
    assert_eq!(global.objects, 1);
    assert_eq!(global.stored_blobs, 1);
    assert_eq!(global.stored_bytes, size);
    assert_eq!(global.logical_bytes, size);

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.objects, 1);
    assert_eq!(group.logical_bytes, size);

    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn abort_preserves_counters() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let upload_id = create_upload(&h, "bucket", "abort.bin", group_id).await;
    upload_part(&h, "bucket", "abort.bin", upload_id, 1, b"discard me").await;

    drive(
        AbortUploadOperation::new(AbortUploadInput {
            bucket: "bucket".to_string(),
            key: "abort.bin".to_string(),
            upload_id,
            now_ms: aruna_clock::unix_timestamp_millis(),
        }),
        &h.driver,
    )
    .await
    .unwrap();

    // Abort touches no counters; only the bucket remains accounted for.
    let global = read_global(&h.driver).await;
    assert_eq!(global.buckets, 1);
    assert_eq!(global.objects, 0);
    assert_eq!(global.stored_blobs, 0);
    assert_eq!(global.stored_bytes, 0);
    assert_eq!(global.logical_bytes, 0);

    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn uploads_count_records() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;
    let uploads = async || read_bucket(&h.driver, "bucket").await.open_uploads;

    let done = create_upload(&h, "bucket", "done.bin", group_id).await;
    let dropped = create_upload(&h, "bucket", "dropped.bin", group_id).await;
    assert_eq!(uploads().await, 2);
    assert_matches_rebuild(&h.driver).await;

    let part = upload_part(&h, "bucket", "done.bin", done, 1, b"kept").await;
    complete_upload(&h, "bucket", "done.bin", done, &[part], 4).await;
    assert_eq!(uploads().await, 1);
    assert_matches_rebuild(&h.driver).await;

    let abort = || {
        AbortUploadOperation::new(AbortUploadInput {
            bucket: "bucket".to_string(),
            key: "dropped.bin".to_string(),
            upload_id: dropped,
            now_ms: aruna_clock::unix_timestamp_millis(),
        })
    };
    drive(abort(), &h.driver).await.unwrap();
    assert_eq!(uploads().await, 0);
    // A repeated abort finds no record and counts nothing.
    let again = drive(abort(), &h.driver).await;
    assert!(again.is_err());
    assert_eq!(uploads().await, 0);

    // The stale sweep ends an old upload through the same abort.
    create_upload(&h, "bucket", "stale.bin", group_id).await;
    assert_eq!(uploads().await, 1);
    let later = aruna_clock::unix_timestamp_millis() + 365 * 24 * 3_600_000;
    drive(
        aruna_ops_data::blob::cleanup::SweepUploadsOperation::new(later),
        &h.driver,
    )
    .await
    .unwrap();
    assert_eq!(uploads().await, 0);
    assert_matches_rebuild(&h.driver).await;
}

// Positive logical byte deltas cannot exceed the resolved group quota.
#[expect(
    clippy::result_large_err,
    reason = "test helper returning the operation's own error type"
)]
async fn try_put_object(
    h: &Harness,
    bucket: &str,
    key: &str,
    group_id: Ulid,
    data: &[u8],
    quota_ceiling: Option<u64>,
) -> Result<PutObjectResult, PutObjectError> {
    drive(
        PutObjectOperation::new(PutObjectConfig {
            user_id: h.created_by,
            group_id,
            realm_id: h.realm_id,
            node_id: h.node_id,
            request: PutObjectInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                content_length: Some(data.len() as u64),
                body: Some(stream_from_bytes(data)),
            },
            expected_checksums: vec![],
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling,
            routing: RoutingSnapshot::single(group_id),
        }),
        &h.driver,
    )
    .await
}

fn remote_node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

/// Injects a remote node's per-group snapshot so the gate reads a realm-wide
/// total larger than the live local counters.
async fn inject_group_snapshot(h: &Harness, group_id: Ulid, node_id: NodeId, logical_bytes: u64) {
    let snapshot = NodeUsageSnapshot {
        node_id,
        counters: UsageCounters {
            logical_bytes,
            ..Default::default()
        },
        replicas: Default::default(),
        revisions: Default::default(),
    };
    match h
        .driver
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: NODE_STATS_KEYSPACE,
            key: usage_snapshot_key(group_id, node_id).into(),
            value: snapshot.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected snapshot write event: {other:?}"),
    }
}

#[tokio::test]
async fn quota_enforces_ceiling() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;
    let ceiling = Some(20);

    // Under the ceiling: 0 + 10 <= 20.
    try_put_object(&h, "bucket", "a.bin", group_id, &[1u8; 10], ceiling)
        .await
        .expect("under ceiling passes");
    // Exactly at the ceiling: 10 + 10 == 20.
    try_put_object(&h, "bucket", "b.bin", group_id, &[2u8; 10], ceiling)
        .await
        .expect("at ceiling passes");
    assert_eq!(read_group(&h.driver, group_id).await.logical_bytes, 20);

    // One byte over the ceiling: 20 + 1 > 20.
    let error = try_put_object(&h, "bucket", "c.bin", group_id, &[3u8; 1], ceiling)
        .await
        .expect_err("one byte over ceiling is rejected");
    assert!(matches!(
        error,
        PutObjectError::QuotaExceeded {
            limit: 20,
            usage: 21
        }
    ));

    // The rejected write left the counters and the blob store untouched.
    assert_eq!(read_group(&h.driver, group_id).await.logical_bytes, 20);
    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn unlimited_skips_quota() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    // None => unlimited, no gate regardless of size.
    try_put_object(&h, "bucket", "big.bin", group_id, &[7u8; 4096], None)
        .await
        .expect("unlimited group is never gated");
    assert_eq!(read_group(&h.driver, group_id).await.logical_bytes, 4096,);
}

#[tokio::test]
async fn quota_allows_headroom() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    // quota 100 with 110% grace => ceiling 110. Writes above the quota but under
    // the ceiling are allowed; the grace band is the budget for remote staleness.
    let quota = QuotaConfig {
        default_quota_bytes: Some(100),
        grace_factor_percent: 110,
        ..QuotaConfig::default()
    };
    let ceiling = quota.effective_group_ceiling(&group_id);
    assert_eq!(ceiling, Some(110));

    // 105 bytes: over the 100 quota, still within the 110 ceiling.
    try_put_object(&h, "bucket", "grace.bin", group_id, &[1u8; 105], ceiling)
        .await
        .expect("write inside grace band passes");
    // 6 more bytes: 105 + 6 = 111 > 110 ceiling.
    let error = try_put_object(&h, "bucket", "over.bin", group_id, &[2u8; 6], ceiling)
        .await
        .expect_err("write past the grace ceiling is rejected");
    assert!(matches!(
        error,
        PutObjectError::QuotaExceeded { limit: 110, .. }
    ));
}

#[tokio::test]
async fn group_override_wins() {
    let h = setup().await;
    let overridden = Ulid::generate();
    let plain = Ulid::generate();
    create_bucket(&h, "over-bucket", overridden).await;
    create_bucket(&h, "plain-bucket", plain).await;

    let quota = QuotaConfig {
        default_quota_bytes: Some(50),
        grace_factor_percent: 100,
        group_overrides: vec![GroupQuotaOverride {
            group_id: overridden,
            quota_bytes: Some(200),
            grace_factor_percent: Some(100),
        }],
        ..QuotaConfig::default()
    };

    // Overridden group: 100 bytes fits under its 200 ceiling.
    let over_ceiling = quota.effective_group_ceiling(&overridden);
    assert_eq!(over_ceiling, Some(200));
    try_put_object(
        &h,
        "over-bucket",
        "ok.bin",
        overridden,
        &[1u8; 100],
        over_ceiling,
    )
    .await
    .expect("override quota permits the write");

    // Plain group: the same 100 bytes exceeds the default 50 ceiling.
    let plain_ceiling = quota.effective_group_ceiling(&plain);
    assert_eq!(plain_ceiling, Some(50));
    let error = try_put_object(
        &h,
        "plain-bucket",
        "no.bin",
        plain,
        &[1u8; 100],
        plain_ceiling,
    )
    .await
    .expect_err("default quota rejects the write");
    assert!(matches!(
        error,
        PutObjectError::QuotaExceeded { limit: 50, .. }
    ));
}

#[tokio::test]
async fn quota_counts_remote() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;
    let ceiling = Some(100);

    // A remote node already reports 80 logical bytes for this group.
    inject_group_snapshot(&h, group_id, remote_node(9), 80).await;

    // 0 (local) + 80 (remote) + 20 == 100 ceiling: still allowed.
    try_put_object(&h, "bucket", "ok.bin", group_id, &[1u8; 20], ceiling)
        .await
        .expect("realm-wide total at ceiling passes");

    // Now local is 20, remote 80; +1 byte => 101 > 100. The remote snapshot is
    // what tips the group over, proving the gate sums the realm-wide basis.
    let error = try_put_object(&h, "bucket", "over.bin", group_id, &[2u8; 1], ceiling)
        .await
        .expect_err("remote snapshot pushes the group over the ceiling");
    assert!(matches!(
        error,
        PutObjectError::QuotaExceeded {
            limit: 100,
            usage: 101
        }
    ));
}

#[tokio::test]
async fn delete_bypasses_quota() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    // Fill the group exactly to a tight ceiling.
    let put = try_put_object(&h, "bucket", "big.bin", group_id, &[1u8; 50], Some(50))
        .await
        .expect("at-ceiling write passes");

    // Deletes carry no ceiling and must always proceed, even at/over quota.
    delete_object(&h, "bucket", "big.bin", group_id, Some(put.version_id)).await;
    assert_eq!(read_group(&h.driver, group_id).await.logical_bytes, 0);
    assert_matches_rebuild(&h.driver).await;
}

#[expect(
    clippy::result_large_err,
    reason = "test helper returning the operation's own error type"
)]
async fn try_complete_multipart(
    h: &Harness,
    bucket: &str,
    key: &str,
    group_id: Ulid,
    data: &[u8],
    quota_ceiling: Option<u64>,
) -> Result<CompleteUploadResult, CompleteUploadError> {
    let upload_id = create_upload(h, bucket, key, group_id).await;
    let part = upload_part(h, bucket, key, upload_id, 1, data).await;
    drive(
        CompleteUploadOperation::new(CompleteUploadInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            upload_id,
            realm_id: h.realm_id,
            node_id: h.node_id,
            completed_parts: vec![CompleteMultipartPart {
                part_number: 1,
                etag: Some(hex::encode(part.location.hashes.get("md5").unwrap())),
                expected_checksums: vec![],
            }],
            expected_checksums: vec![],
            checksum_algorithm: None,
            checksum_type: MultipartChecksumType::FullObject,
            checksum_type_explicit: false,
            object_size: Some(data.len() as u64),
            created_by: h.created_by,
            quota_ceiling,
            now_ms: aruna_clock::unix_timestamp_millis(),
        }),
        &h.driver,
    )
    .await
}

#[tokio::test]
async fn multipart_obeys_quota() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;
    let ceiling = Some(30);

    // 25 bytes under the 30 ceiling: completes.
    try_complete_multipart(&h, "bucket", "ok.bin", group_id, &[1u8; 25], ceiling)
        .await
        .expect("multipart under ceiling completes");
    assert_eq!(read_group(&h.driver, group_id).await.logical_bytes, 25);

    // 10 more bytes: 25 + 10 = 35 > 30 ceiling: rejected.
    let error = try_complete_multipart(&h, "bucket", "over.bin", group_id, &[2u8; 10], ceiling)
        .await
        .expect_err("multipart over ceiling is rejected");
    assert!(matches!(
        error,
        CompleteUploadError::QuotaExceeded {
            limit: 30,
            usage: 35
        }
    ));

    // The rejected completion left the group counter unchanged.
    assert_eq!(read_group(&h.driver, group_id).await.logical_bytes, 25);
    assert_matches_rebuild(&h.driver).await;
}

async fn copy_object(
    h: &Harness,
    bucket: &str,
    source_key: &str,
    dest_key: &str,
    group_id: Ulid,
) -> CopyResultData {
    drive(
        aruna_ops_data::transfer::copy::CopyObjectOperation::new(
            CopyObjectInput {
                source_bucket: bucket.to_string(),
                source_key: source_key.to_string(),
                source_version_id: None,
                source_group_id: group_id,
                source_auth_context: AuthContext {
                    user_id: h.created_by,
                    realm_id: h.realm_id,
                    path_restrictions: None,
                    session: None,
                },
                dest_bucket: bucket.to_string(),
                dest_key: dest_key.to_string(),
                user_id: h.created_by,
                group_id,
                realm_id: h.realm_id,
                node_id: h.node_id,
                quota_ceiling: None,
                conditions: CopySourceConditions::default(),
                metadata: None,
                restrictions: None,
                references: CopyReferences::Materialize,
                job_id: None,
            },
            aruna_runner::driver::node_routing(&h.driver),
        ),
        &h.driver,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn copy_adds_object() {
    // The copy shares the source blob, so it adds one live key and its own
    // logical bytes without a second stored copy.
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let data = b"copied bytes";
    put_object(&h, "bucket", "source.txt", group_id, data).await;
    copy_object(&h, "bucket", "source.txt", "dest.txt", group_id).await;

    let size = data.len() as u64;
    let global = read_global(&h.driver).await;
    assert_eq!(global.objects, 2);
    assert_eq!(global.stored_blobs, 1);
    assert_eq!(global.stored_bytes, size);
    assert_eq!(global.logical_bytes, 2 * size);

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.objects, 2);
    assert_eq!(group.logical_bytes, 2 * size);

    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn copy_keeps_object() {
    // Copying onto a key that is already live only moves its head, so the
    // object count stays while the new version's bytes still count.
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let source = b"source";
    let existing = b"existing-destination";
    put_object(&h, "bucket", "source.txt", group_id, source).await;
    put_object(&h, "bucket", "dest.txt", group_id, existing).await;
    copy_object(&h, "bucket", "source.txt", "dest.txt", group_id).await;

    let expected = (2 * source.len() + existing.len()) as u64;
    let global = read_global(&h.driver).await;
    assert_eq!(global.objects, 2);
    assert_eq!(global.stored_blobs, 2);
    assert_eq!(global.logical_bytes, expected);

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.objects, 2);
    assert_eq!(group.logical_bytes, expected);

    assert_matches_rebuild(&h.driver).await;
}

async fn read_key(ctx: &DriverContext, key_space: &'static str, key: Vec<u8>) -> Option<Vec<u8>> {
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space,
            key: key.into(),
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected read event");
    };
    value.map(|value| value.to_vec())
}

/// The advertised subject a governed mutation is evaluated against, which
/// production wiring publishes before any placement rule can be attached.
async fn seed_subject(h: &Harness) -> PlacementSubject {
    let record = NodeSubjectRecord::seed(PlacementSubject {
        node_id: h.node_id,
        generation: 1,
        location: "eu-west".to_string(),
        labels: BTreeMap::new(),
        executor_kind: None,
        local_to_controller: true,
    })
    .unwrap();
    h.driver
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: NODE_SUBJECT_KEYSPACE,
            key: NODE_SUBJECT_KEY.to_vec().into(),
            value: record.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    record.subject
}

#[tokio::test]
async fn mint_books_bytes() {
    // Editing an object's placement rules mints a successor over the same
    // blob: its bytes count like any other version, and the head only moves.
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;

    let data = b"governed bytes";
    put_object(&h, "bucket", "ruled.txt", group_id, data).await;
    let size = data.len() as u64;
    assert_eq!(read_group(&h.driver, group_id).await.logical_bytes, size);

    let subject = seed_subject(&h).await;
    let info = BucketInfo::from_bytes(
        &read_key(&h.driver, S3_BUCKET_KEYSPACE, b"bucket".to_vec())
            .await
            .unwrap(),
    )
    .unwrap();
    let head = CurrentVersionPointer::from_bytes(
        &read_key(
            &h.driver,
            BLOB_HEAD_KEYSPACE,
            BlobHeadKey::new("bucket", "ruled.txt").to_bytes().unwrap(),
        )
        .await
        .unwrap(),
    )
    .unwrap();

    let outcome = drive(
        MintSuccessorOperation::new(SuccessorPlan {
            context: HeadAliasContext::new(h.realm_id, group_id, h.node_id, "bucket", "ruled.txt"),
            mutation_id: Ulid::generate(),
            expected_head: head,
            bucket_identity: info.identity(),
            target_refs: Vec::new(),
            mode: PolicyRefMode::Replace,
            successor_version_id: Ulid::generate(),
            created_at: std::time::SystemTime::now(),
            auth_context: AuthContext {
                user_id: h.created_by,
                realm_id: h.realm_id,
                path_restrictions: None,
                session: None,
            },
            subject,
            resolved: BTreeMap::new(),
            intent: None,
            captured_default: None,
        }),
        &h.driver,
    )
    .await
    .unwrap();
    assert!(matches!(outcome, SuccessorOutcome::Minted { .. }));

    // The successor is a second version of one blob: bytes grow, the object
    // count and the stored counters do not.
    let global = read_global(&h.driver).await;
    assert_eq!(global.objects, 1);
    assert_eq!(global.stored_blobs, 1);
    assert_eq!(global.stored_bytes, size);
    assert_eq!(global.logical_bytes, 2 * size);

    let group = read_group(&h.driver, group_id).await;
    assert_eq!(group.objects, 1);
    assert_eq!(group.logical_bytes, 2 * size);

    assert_matches_rebuild(&h.driver).await;
}

/// Leaves an offered directory observation as the head of an ordinary bucket:
/// the offer is withdrawn, then its delete marker is deleted.
async fn promote_observation(h: &Harness, bucket: &str, group_id: Ulid) {
    use aruna_ops_data::staging::offer::run::{offer_directory, withdraw_offer};
    use aruna_ops_data::staging::offered_directory::{OfferDirectoryInput, WithdrawOfferInput};

    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("data.bin"), b"offered").unwrap();
    let offer = OfferDirectoryInput {
        bucket: bucket.to_string(),
        root: root.path().to_str().unwrap().to_string(),
        group_id,
        realm_id: h.realm_id,
        node_id: h.node_id,
        user_id: h.created_by,
    };
    drive(offer_directory(offer), &h.driver).await.unwrap();
    let withdrawal = WithdrawOfferInput {
        bucket: bucket.to_string(),
        realm_id: h.realm_id,
        node_id: h.node_id,
        user_id: h.created_by,
    };
    drive(withdraw_offer(withdrawal), &h.driver).await.unwrap();
    let head = BlobHeadKey::new(bucket, "data.bin").to_bytes().unwrap();
    let head = read_key(&h.driver, BLOB_HEAD_KEYSPACE, head).await.unwrap();
    let marker = CurrentVersionPointer::from_bytes(&head).unwrap().version_id;
    delete_object(h, bucket, "data.bin", group_id, Some(marker)).await;
    assert_eq!(read_group(&h.driver, group_id).await.referenced_bytes, 7);
}

#[tokio::test]
async fn put_releases_observation() {
    // A written object replaces the head observation, which stops being charged.
    let h = setup().await;
    let group_id = Ulid::generate();
    promote_observation(&h, "bucket", group_id).await;

    put_object(&h, "bucket", "data.bin", group_id, b"new").await;

    let group = read_group(&h.driver, group_id).await;
    assert_eq!((group.objects, group.referenced_bytes), (1, 0));
    assert_matches_rebuild(&h.driver).await;
}

#[tokio::test]
async fn multipart_releases_observation() {
    // A completed upload replaces the head observation like a single write.
    let h = setup().await;
    let group_id = Ulid::generate();
    promote_observation(&h, "bucket", group_id).await;

    let data = [1u8; 25];
    let upload_id = create_upload(&h, "bucket", "data.bin", group_id).await;
    let part = upload_part(&h, "bucket", "data.bin", upload_id, 1, &data).await;
    complete_upload(&h, "bucket", "data.bin", upload_id, &[part], 25).await;

    let group = read_group(&h.driver, group_id).await;
    assert_eq!((group.objects, group.referenced_bytes), (1, 0));
    assert_matches_rebuild(&h.driver).await;
}

async fn reported_bytes(h: &Harness, group_id: Ulid) -> u64 {
    let realm_id = h.driver.node_and_realm().map(|(_, realm_id)| realm_id);
    let scope = RealmUsageScope::Group(group_id);
    let totals = drive(
        RealmUsageOperation::new(h.node_id, realm_id, scope),
        &h.driver,
    )
    .await
    .unwrap();
    totals[0].counters.logical_bytes
}

/// The usage the quota gate counts for the group, read from a refused one-byte write.
async fn admitted_bytes(h: &Harness, group_id: Ulid) -> u64 {
    match try_put_object(h, "bucket", "probe.bin", group_id, &[0u8; 1], Some(0)).await {
        Err(PutObjectError::QuotaExceeded { usage, .. }) => usage - 1,
        other => panic!("expected a quota refusal, got {other:?}"),
    }
}

/// The usage shown for a group is the usage its quota is enforced on, also after the
/// realm sum was cached and local writes followed.
#[tokio::test]
async fn report_matches_admission() {
    let h = setup().await;
    let group_id = Ulid::generate();
    create_bucket(&h, "bucket", group_id).await;
    put_object(&h, "bucket", "a.bin", group_id, &[1u8; 10]).await;
    inject_group_snapshot(&h, group_id, remote_node(9), 80).await;
    assert_eq!(admitted_bytes(&h, group_id).await, 90);
    assert_eq!(reported_bytes(&h, group_id).await, 90);

    let realm_id = h.driver.node_and_realm().map(|(_, realm_id)| realm_id);
    let summary = RealmUsageOperation::summary(h.node_id, realm_id, false, vec![group_id]);
    drive(summary, &h.driver).await.unwrap();
    put_object(&h, "bucket", "b.bin", group_id, &[2u8; 5]).await;
    let version = put_object(&h, "bucket", "c.bin", group_id, &[3u8; 7]).await;
    delete_object(&h, "bucket", "c.bin", group_id, Some(version.version_id)).await;
    assert_eq!(admitted_bytes(&h, group_id).await, 95);
    assert_eq!(reported_bytes(&h, group_id).await, 95);

    // A publish clears the marker; a stored sum that is older than that must not be shown.
    delete_key(&h.driver, NODE_STATS_KEYSPACE, dirty_group_key(group_id)).await;
    assert_eq!(reported_bytes(&h, group_id).await, 95);
}

/// A node whose storage runs behind a proxy. Once armed, the proxy keeps the answer of the
/// next commit that books usage forever, with or without applying the commit first.
struct Faulty {
    h: Harness,
    real: StorageHandle,
    proxy: StorageHandle,
    fault: Arc<Mutex<Option<bool>>>,
    hit: tokio::sync::mpsc::UnboundedReceiver<()>,
    stop: Arc<AtomicBool>,
    forwarders: Vec<std::thread::JoinHandle<()>>,
}

async fn setup_faulty() -> Faulty {
    let temp_dir = tempfile::tempdir().unwrap();
    let real = open_store(temp_dir.path().to_str().unwrap(), Default::default()).unwrap();
    let (proxy, receivers) = real.proxy_channels();
    let fault: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
    let stop = Arc::new(AtomicBool::new(false));
    let (hit_tx, hit) = tokio::sync::mpsc::unbounded_channel();
    let mut forwarders = Vec::new();
    for lane in [receivers.foreground, receivers.bulk] {
        let (real, fault, stop, hit_tx) =
            (real.clone(), fault.clone(), stop.clone(), hit_tx.clone());
        forwarders.push(std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut booking = HashSet::new();
            let mut held = Vec::new();
            // Handles of stopped background work may outlive the node, so the loop polls `stop`.
            while !stop.load(Ordering::Acquire) {
                let Ok((effect, response, _span, _queued, in_flight)) =
                    lane.recv_timeout(Duration::from_millis(20))
                else {
                    continue;
                };
                let lost = match &effect {
                    StorageEffect::AddUsage { txn_id, .. } => {
                        booking.insert(*txn_id);
                        None
                    }
                    StorageEffect::CommitTransaction { txn_id } if booking.contains(txn_id) => {
                        fault.lock().unwrap().take()
                    }
                    _ => None,
                };
                if lost == Some(false) {
                    held.push((response, in_flight));
                    let _ = hit_tx.send(());
                    continue;
                }
                let Event::Storage(event) = runtime.block_on(real.send_storage_effect(effect))
                else {
                    unreachable!("storage answers with storage events");
                };
                if lost.is_some() {
                    held.push((response, in_flight));
                    let _ = hit_tx.send(());
                } else {
                    let _ = response.send(event);
                }
            }
        }));
    }
    Faulty {
        h: setup_on(temp_dir, proxy.clone()).await,
        real,
        proxy,
        fault,
        hit,
        stop,
        forwarders,
    }
}

impl Faulty {
    /// Runs `action` until the proxy lost its commit, then stops the node as a crash would
    /// and opens the same storage again.
    async fn crash_during<R>(
        mut self,
        applied: bool,
        action: impl AsyncFnOnce(&Harness) -> R,
    ) -> Harness {
        *self.fault.lock().unwrap() = Some(applied);
        {
            let mut action = std::pin::pin!(action(&self.h));
            tokio::select! {
                _ = &mut action => panic!("the action finished before its commit was lost"),
                hit = self.hit.recv() => hit.expect("storage proxy stopped"),
            }
        }
        let Harness {
            _temp_dir,
            driver,
            realm_id,
            node_id,
            created_by,
        } = self.h;
        // The monitor of the blob store holds the network handle, and that one the database.
        if let Some(blob_handle) = driver.blob_handle.as_ref() {
            assert!(blob_handle.drain_writes(Duration::from_secs(30)).await);
        }
        if let Some(net_handle) = driver.net_handle.as_ref() {
            net_handle.shutdown().await;
        }
        drop(driver);
        self.stop.store(true, Ordering::Release);
        tokio::task::spawn_blocking(move || {
            for forwarder in self.forwarders {
                forwarder.join().unwrap();
            }
        })
        .await
        .unwrap();
        self.proxy.leave_origin();
        self.real.close().await;
        let storage_handle =
            open_store(_temp_dir.path().to_str().unwrap(), Default::default()).unwrap();
        Harness {
            _temp_dir,
            driver: DriverContext {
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
            },
            realm_id,
            node_id,
            created_by,
        }
    }
}

/// After a restart the group holds `(objects, logical_bytes)`, the counters equal a
/// recount, and the marker that asks for the usage to be published exists only when
/// the interrupted commit was applied.
async fn assert_settled(h: &Harness, group_id: Ulid, expected: (u64, u64), applied: bool) {
    let group = read_group(&h.driver, group_id).await;
    assert_eq!((group.objects, group.logical_bytes), expected);
    assert_matches_rebuild(&h.driver).await;
    let marker = read_key(&h.driver, NODE_STATS_KEYSPACE, dirty_group_key(group_id)).await;
    assert_eq!(marker.is_some(), applied);
}

async fn delete_key(ctx: &DriverContext, key_space: &'static str, key: Vec<u8>) {
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space,
            key: key.into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::DeleteResult { .. }) => {}
        other => panic!("unexpected delete event: {other:?}"),
    }
}

/// A write whose commit never reached storage charges nothing; one whose commit was applied
/// but never answered is charged exactly once.
#[tokio::test]
async fn interrupted_put_settles() {
    for (applied, expected) in [(false, (0, 0)), (true, (1, 10))] {
        let node = setup_faulty().await;
        let group_id = Ulid::generate();
        create_bucket(&node.h, "bucket", group_id).await;
        // Earlier writes set the marker too, so only a fresh one proves this commit.
        delete_key(
            &node.h.driver,
            NODE_STATS_KEYSPACE,
            dirty_group_key(group_id),
        )
        .await;
        let h = node
            .crash_during(applied, async |h| {
                try_put_object(h, "bucket", "a.bin", group_id, &[1u8; 10], None).await
            })
            .await;
        assert_settled(&h, group_id, expected, applied).await;
    }
}

#[tokio::test]
async fn interrupted_completion_settles() {
    let part = vec![b'h'; 5 * 1024 * 1024];
    let size = part.len() as u64 + 7;
    for (applied, expected) in [(false, (0, 0)), (true, (1, size))] {
        let node = setup_faulty().await;
        let group_id = Ulid::generate();
        create_bucket(&node.h, "bucket", group_id).await;
        let upload_id = create_upload(&node.h, "bucket", "big.bin", group_id).await;
        let parts = [
            upload_part(&node.h, "bucket", "big.bin", upload_id, 1, &part).await,
            upload_part(&node.h, "bucket", "big.bin", upload_id, 2, b"world!!").await,
        ];
        // Earlier writes set the marker too, so only a fresh one proves this commit.
        delete_key(
            &node.h.driver,
            NODE_STATS_KEYSPACE,
            dirty_group_key(group_id),
        )
        .await;
        let h = node
            .crash_during(applied, async |h| {
                complete_upload(h, "bucket", "big.bin", upload_id, &parts, size).await
            })
            .await;
        assert_settled(&h, group_id, expected, applied).await;
    }
}

#[tokio::test]
async fn interrupted_delete_settles() {
    for (applied, expected) in [(false, (1, 10)), (true, (0, 0))] {
        let node = setup_faulty().await;
        let group_id = Ulid::generate();
        create_bucket(&node.h, "bucket", group_id).await;
        let version = put_object(&node.h, "bucket", "a.bin", group_id, &[1u8; 10]).await;
        // Earlier writes set the marker too, so only a fresh one proves this commit.
        delete_key(
            &node.h.driver,
            NODE_STATS_KEYSPACE,
            dirty_group_key(group_id),
        )
        .await;
        let h = node
            .crash_during(applied, async |h| {
                delete_object(h, "bucket", "a.bin", group_id, Some(version.version_id)).await
            })
            .await;
        assert_settled(&h, group_id, expected, applied).await;
    }
}
