//! Tests multipart upload completion, abort, deduplication and cleanup of stored parts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::topology::open_store;
use aruna_blob::blob::BlobHandler;
use aruna_clock::unix_timestamp_millis;
use aruna_core::calls::CallRun;
use aruna_core::effects::{BlobEffect, Effect, StorageEffect};
use aruna_core::egress::EgressPolicy;
use aruna_core::events::{BlobEvent, Event, StorageEvent};
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    BUCKET_STATS_DB, DHT_KEYSPACE, OBJECT_METADATA_KEYSPACE, PATHS_INDEX_KEYSPACE,
    S3_BUCKET_KEYSPACE, UPLOAD_KEYSPACE, UPLOAD_PART_KEYSPACE, UPLOAD_RECEIPT_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::checksum::{ChecksumAlgorithm, ExpectedChecksum};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    Backend, BackendConfig, BackendLocation, BackendRef, BlobCleanupWork, BlobHeadKey,
    BlobLocationKey, BlobVersion, BucketInfo, CurrentVersionPointer, HashIndex, VersionKey,
    WriteOwner,
};
use aruna_core::structs::storage::format::{Compression, EncodingClass};
use aruna_core::structs::storage::multipart::{
    COMPLETION_LEASE_MS, MultipartChecksumHint, MultipartChecksumType, MultipartObjectKey,
    MultipartObjectPart, MultipartObjectSummary, MultipartPartKey, MultipartUpload,
    MultipartUploadStatus, RECEIPT_TTL_MS, UploadReceipt, UploadReceiptKey,
};
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::user::id::UserId;
use aruna_ops_data::blob::cleanup::{CleanupNode, ProcessCleanupOperation, SweepUploadsOperation};
use aruna_ops_data::s3::multipart::abort::{AbortUploadInput, AbortUploadOperation};
use aruna_ops_data::s3::multipart::complete::{
    CompleteMultipartPart, CompleteUploadError, CompleteUploadInput, CompleteUploadOperation,
};
use aruna_ops_data::s3::multipart::create::{CreateMultipartInput, CreateMultipartOperation};
use aruna_ops_data::s3::multipart::part_upload::{UploadPartInput, UploadPartOperation};
use aruna_ops_data::s3::object::delete::{DeleteObjectInput, DeleteObjectOperation};
use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use aruna_p2p::NetHandle;
use aruna_p2p::dht::storage::decode_entries;
use aruna_runner::driver::{DriverContext, drive, node_routing};
use aruna_runner::testing::read_value;
use aruna_storage::storage::memory::MemoryStorage;
use std::collections::{HashMap, VecDeque};
use std::fs::{create_dir_all, exists, read_dir};
use std::path::Path;
use std::time::Duration;
use tempfile::TempDir;
use ulid::Ulid;

struct TestContext {
    _temp_dir: TempDir,
    blob_root: String,
    driver: DriverContext,
}

const MIN_PART_SIZE: usize = 5 * 1024 * 1024;

async fn setup_context() -> TestContext {
    let temp_dir = tempfile::tempdir().unwrap();
    let temp_root = temp_dir.path().to_str().unwrap();
    let blob_root = format!("{temp_root}/blobstore");
    create_dir_all(&blob_root).unwrap();

    let storage_handle = MemoryStorage::open();
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::FileSystem,
            root: blob_root.clone(),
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

    TestContext {
        _temp_dir: temp_dir,
        blob_root,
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
    }
}

fn stream_from_bytes(
    bytes: &[u8],
) -> BackendStream<Result<bytes::Bytes, aruna_core::stream::StreamError>> {
    BackendStream::new(tokio_util::io::ReaderStream::new(std::io::Cursor::new(
        bytes.to_vec(),
    )))
}

// Completion defers part and duplicate deletes to the blob cleanup queue, which
// production drains on a timer; tests drive that drain explicitly.
async fn drain_cleanup(context: &TestContext) {
    let outcome = drive(
        ProcessCleanupOperation::new(CleanupNode {
            routing: node_routing(&context.driver),
            has_blob: context.driver.blob_handle.is_some(),
        }),
        &context.driver,
    )
    .await
    .unwrap();
    assert_eq!(outcome.failed, 0);
    assert_eq!(outcome.dropped, 0);
}

fn count_blob_files(root: &str) -> usize {
    fn count_dir(path: &Path) -> usize {
        read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| if path.is_dir() { count_dir(&path) } else { 1 })
            .sum()
    }

    count_dir(Path::new(root))
}

async fn create_upload(
    context: &TestContext,
    bucket: &str,
    key: &str,
    group_id: Ulid,
    created_by: UserId,
) -> aruna_core::structs::storage::multipart::MultipartUpload {
    drive(
        CreateMultipartOperation::new(CreateMultipartInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            group_id,
            created_by,
            checksum_hint: None,
            routing: RoutingSnapshot::single(group_id),
        }),
        &context.driver,
    )
    .await
    .unwrap()
    .record
}

async fn upload_part_bytes(
    context: &TestContext,
    bucket: &str,
    key: &str,
    upload_id: Ulid,
    part_number: u16,
    bytes: &[u8],
    created_by: UserId,
) -> aruna_ops_data::s3::multipart::part_upload::UploadPartResult {
    drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            upload_id,
            part_number,
            content_length: Some(bytes.len() as u64),
            body: Some(stream_from_bytes(bytes)),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap()
}

#[expect(
    clippy::too_many_arguments,
    reason = "test helper spelling out each input of the completion it drives"
)]
async fn complete_upload(
    context: &TestContext,
    bucket: &str,
    key: &str,
    upload_id: Ulid,
    realm_id: RealmId,
    node_id: aruna_core::id::NodeId,
    uploaded_parts: &[aruna_ops_data::s3::multipart::part_upload::UploadPartResult],
    checksum_type: MultipartChecksumType,
    object_size: Option<u64>,
    created_by: UserId,
) -> aruna_ops_data::s3::multipart::complete::CompleteUploadResult {
    drive(
        CompleteUploadOperation::new(CompleteUploadInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            upload_id,
            realm_id,
            node_id,
            completed_parts: uploaded_parts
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
            checksum_type,
            checksum_type_explicit: false,
            object_size,
            created_by,
            quota_ceiling: None,
            now_ms: aruna_clock::unix_timestamp_millis(),
        }),
        &context.driver,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn completion_persists_parts() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let node_id = context.driver.net_handle.as_ref().unwrap().node_id();
    let group_id = Ulid::generate();
    let created = drive(
        CreateMultipartOperation::new(CreateMultipartInput {
            bucket: "bucket-a".to_string(),
            key: "big.bin".to_string(),
            group_id,
            created_by,
            checksum_hint: Some(MultipartChecksumHint {
                algorithm: Some(ChecksumAlgorithm::Sha256),
                checksum_type: MultipartChecksumType::Composite,
            }),
            routing: RoutingSnapshot::single(group_id),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let upload_id = created.record.upload_id;
    let part1 = vec![b'h'; MIN_PART_SIZE];
    let part2 = b"world";

    let uploaded_part1 = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "big.bin".to_string(),
            upload_id,
            part_number: 1,
            content_length: Some(part1.len() as u64),
            body: Some(stream_from_bytes(&part1)),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let uploaded_part2 = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "big.bin".to_string(),
            upload_id,
            part_number: 2,
            content_length: Some(part2.len() as u64),
            body: Some(stream_from_bytes(part2)),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let complete = drive(
        CompleteUploadOperation::new(CompleteUploadInput {
            bucket: "bucket-a".to_string(),
            key: "big.bin".to_string(),
            upload_id,
            realm_id,
            node_id,
            completed_parts: vec![
                CompleteMultipartPart {
                    part_number: 1,
                    etag: Some(hex::encode(
                        uploaded_part1.location.hashes.get("md5").unwrap(),
                    )),
                    expected_checksums: vec![ExpectedChecksum {
                        algorithm: ChecksumAlgorithm::Sha256,
                        digest: uploaded_part1
                            .location
                            .hashes
                            .get("sha256")
                            .unwrap()
                            .clone(),
                    }],
                },
                CompleteMultipartPart {
                    part_number: 2,
                    etag: Some(hex::encode(
                        uploaded_part2.location.hashes.get("md5").unwrap(),
                    )),
                    expected_checksums: vec![ExpectedChecksum {
                        algorithm: ChecksumAlgorithm::Sha256,
                        digest: uploaded_part2
                            .location
                            .hashes
                            .get("sha256")
                            .unwrap()
                            .clone(),
                    }],
                },
            ],
            expected_checksums: vec![],
            checksum_algorithm: None,
            checksum_type: MultipartChecksumType::FullObject,
            checksum_type_explicit: false,
            object_size: Some((part1.len() + part2.len()) as u64),
            created_by,
            quota_ceiling: None,
            now_ms: aruna_clock::unix_timestamp_millis(),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    assert!(exists(complete.location.get_full_path().unwrap()).unwrap());
    assert_eq!(
        std::fs::read(complete.location.get_full_path().unwrap()).unwrap(),
        [part1.as_slice(), part2].concat()
    );
    assert_eq!(complete.checksum_type, MultipartChecksumType::Composite);
    assert_eq!(complete.part_count, 2);

    let blob_hash: [u8; 32] = complete.location.get_blake3().unwrap().try_into().unwrap();
    let location_key =
        BlobLocationKey::new(blob_hash, EncodingClass::Raw, BackendRef::node_default()).to_bytes();
    let blob_location = read_value(
        &context.driver.storage_handle,
        BLOB_LOCATIONS_KEYSPACE,
        location_key,
    )
    .await
    .expect("missing blob location entry");
    assert_eq!(
        aruna_core::structs::storage::blob::BackendLocation::from_bytes(blob_location.as_ref())
            .unwrap(),
        complete.location.clone()
    );

    let blob_head = read_value(
        &context.driver.storage_handle,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new("bucket-a", "big.bin").to_bytes().unwrap(),
    )
    .await
    .expect("missing blob head entry");
    let head = CurrentVersionPointer::from_bytes(blob_head.as_ref()).unwrap();
    assert_eq!(head.version_id, complete.version_id);
    assert!(head.generation >= complete.version_id.timestamp_ms());

    let blob_version = read_value(
        &context.driver.storage_handle,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new("bucket-a", "big.bin", complete.version_id)
            .to_bytes()
            .unwrap(),
    )
    .await
    .expect("missing blob version entry");
    let blob_version = BlobVersion::from_bytes(blob_version.as_ref()).unwrap();
    assert!(blob_version.is_materialized());
    assert_eq!(blob_version.blob_hash(), Some(&blob_hash));

    let hash_path = read_value(
        &context.driver.storage_handle,
        PATHS_INDEX_KEYSPACE,
        HashIndex::new(
            blob_hash,
            complete.version_id,
            realm_id,
            group_id,
            node_id,
            "bucket-a",
            "big.bin",
        )
        .to_bytes()
        .unwrap(),
    )
    .await
    .expect("missing hash path index entry");
    assert!(hash_path.is_empty());

    assert!(
        read_value(
            &context.driver.storage_handle,
            UPLOAD_KEYSPACE,
            upload_id.to_bytes().to_vec(),
        )
        .await
        .is_none()
    );
    assert!(
        read_value(
            &context.driver.storage_handle,
            UPLOAD_PART_KEYSPACE,
            MultipartPartKey::new(upload_id, 1).to_bytes().unwrap(),
        )
        .await
        .is_none()
    );
    assert!(
        read_value(
            &context.driver.storage_handle,
            UPLOAD_PART_KEYSPACE,
            MultipartPartKey::new(upload_id, 2).to_bytes().unwrap(),
        )
        .await
        .is_none()
    );

    assert!(exists(uploaded_part1.location.get_full_path().unwrap()).unwrap());
    assert!(exists(uploaded_part2.location.get_full_path().unwrap()).unwrap());
    drain_cleanup(&context).await;
    assert!(!exists(uploaded_part1.location.get_full_path().unwrap()).unwrap());
    assert!(!exists(uploaded_part2.location.get_full_path().unwrap()).unwrap());

    let summary = MultipartObjectSummary::from_bytes(
        read_value(
            &context.driver.storage_handle,
            OBJECT_METADATA_KEYSPACE,
            MultipartObjectKey::summary(complete.version_id)
                .to_bytes()
                .unwrap(),
        )
        .await
        .unwrap()
        .as_ref(),
    )
    .unwrap();
    assert_eq!(summary.checksum_type, MultipartChecksumType::Composite);
    assert_eq!(summary.part_count, 2);

    let object_part_1 = MultipartObjectPart::from_bytes(
        read_value(
            &context.driver.storage_handle,
            OBJECT_METADATA_KEYSPACE,
            MultipartObjectKey::part(complete.version_id, 1)
                .to_bytes()
                .unwrap(),
        )
        .await
        .unwrap()
        .as_ref(),
    )
    .unwrap();
    assert_eq!(object_part_1.size, part1.len() as u64);

    let object_part_2 = MultipartObjectPart::from_bytes(
        read_value(
            &context.driver.storage_handle,
            OBJECT_METADATA_KEYSPACE,
            MultipartObjectKey::part(complete.version_id, 2)
                .to_bytes()
                .unwrap(),
        )
        .await
        .unwrap()
        .as_ref(),
    )
    .unwrap();
    assert_eq!(object_part_2.size, part2.len() as u64);

    let version = VersionKey::new("bucket-a", "big.bin", complete.version_id);
    let owner = MultipartObjectKey::owner(version).to_bytes().unwrap();
    let storage = &context.driver.storage_handle;
    let owner = read_value(storage, OBJECT_METADATA_KEYSPACE, owner).await;
    assert!(
        owner.is_some_and(|value| value.is_empty()),
        "missing owner row"
    );

    let Event::Storage(StorageEvent::ReadResult {
        value: Some(dht_value),
        ..
    }) = context
        .driver
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: DHT_KEYSPACE,
            key: complete.location.get_blake3().unwrap().to_vec().into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing DHT blob registration")
    };
    let entries = decode_entries(dht_value.as_ref()).expect("decode DHT entries");
    assert!(entries.iter().any(|entry| {
        entry.realm_id == realm_id
            && entry.publisher == context.driver.net_handle.as_ref().unwrap().node_id()
            && entry.value.is_empty()
    }));
}

#[tokio::test]
async fn rejects_missing_checksum() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let node_id = context.driver.net_handle.as_ref().unwrap().node_id();
    let created = drive(
        CreateMultipartOperation::new(CreateMultipartInput {
            bucket: "bucket-a".to_string(),
            key: "contract.bin".to_string(),
            group_id: Ulid::generate(),
            created_by,
            checksum_hint: Some(MultipartChecksumHint {
                algorithm: Some(ChecksumAlgorithm::Sha256),
                checksum_type: MultipartChecksumType::Composite,
            }),
            routing: RoutingSnapshot::single(Ulid::generate()),
        }),
        &context.driver,
    )
    .await
    .unwrap();
    let upload_id = created.record.upload_id;
    let uploaded_part = upload_part_bytes(
        &context,
        "bucket-a",
        "contract.bin",
        upload_id,
        1,
        b"part-one",
        created_by,
    )
    .await;

    let err = drive(
        CompleteUploadOperation::new(CompleteUploadInput {
            bucket: "bucket-a".to_string(),
            key: "contract.bin".to_string(),
            upload_id,
            realm_id,
            node_id,
            completed_parts: vec![CompleteMultipartPart {
                part_number: 1,
                etag: Some(hex::encode(
                    uploaded_part.location.hashes.get("md5").unwrap(),
                )),
                expected_checksums: vec![],
            }],
            expected_checksums: vec![],
            checksum_algorithm: None,
            checksum_type: MultipartChecksumType::FullObject,
            checksum_type_explicit: false,
            object_size: Some(8),
            created_by,
            quota_ceiling: None,
            now_ms: aruna_clock::unix_timestamp_millis(),
        }),
        &context.driver,
    )
    .await
    .unwrap_err();

    assert_eq!(err, CompleteUploadError::ChecksumContractMismatch);
}

#[tokio::test]
async fn overwrite_cleans_blob() {
    let context = setup_context().await;
    let created_by = UserId::local(Ulid::generate(), RealmId::from_bytes([7u8; 32]));
    let upload_id = drive(
        CreateMultipartOperation::new(CreateMultipartInput {
            bucket: "bucket-a".to_string(),
            key: "overwrite.bin".to_string(),
            group_id: Ulid::generate(),
            created_by,
            checksum_hint: None,
            routing: RoutingSnapshot::single(Ulid::generate()),
        }),
        &context.driver,
    )
    .await
    .unwrap()
    .record
    .upload_id;

    let first = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "overwrite.bin".to_string(),
            upload_id,
            part_number: 1,
            content_length: Some(5),
            body: Some(stream_from_bytes(b"first")),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let second = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "overwrite.bin".to_string(),
            upload_id,
            part_number: 1,
            content_length: Some(6),
            body: Some(stream_from_bytes(b"second")),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap();

    assert_ne!(first.location.backend_path, second.location.backend_path);
    // The overwrite defers the replaced blob to the cleanup queue.
    drain_cleanup(&context).await;
    assert!(!exists(first.location.get_full_path().unwrap()).unwrap());
    assert!(exists(second.location.get_full_path().unwrap()).unwrap());
}

#[tokio::test]
async fn completion_retains_path() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let group_id = Ulid::generate();
    let node_id = context.driver.net_handle.as_ref().unwrap().node_id();

    let initial = drive(
        PutObjectOperation::new(PutObjectConfig {
            user_id: created_by,
            group_id,
            realm_id,
            node_id,
            request: PutObjectInput {
                bucket: "bucket-a".to_string(),
                key: "replace.bin".to_string(),
                content_length: Some(5),
                body: Some(stream_from_bytes(b"first")),
            },
            expected_checksums: vec![],
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: None,
            routing: RoutingSnapshot::single(group_id),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let created = drive(
        CreateMultipartOperation::new(CreateMultipartInput {
            bucket: "bucket-a".to_string(),
            key: "replace.bin".to_string(),
            group_id,
            created_by,
            checksum_hint: None,
            routing: RoutingSnapshot::single(group_id),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let upload_id = created.record.upload_id;
    let part1 = vec![b'h'; MIN_PART_SIZE];
    let part2 = b"world";

    let uploaded_part1 = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "replace.bin".to_string(),
            upload_id,
            part_number: 1,
            content_length: Some(part1.len() as u64),
            body: Some(stream_from_bytes(&part1)),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let uploaded_part2 = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "replace.bin".to_string(),
            upload_id,
            part_number: 2,
            content_length: Some(part2.len() as u64),
            body: Some(stream_from_bytes(part2)),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let complete = drive(
        CompleteUploadOperation::new(CompleteUploadInput {
            bucket: "bucket-a".to_string(),
            key: "replace.bin".to_string(),
            upload_id,
            realm_id,
            node_id,
            completed_parts: vec![
                CompleteMultipartPart {
                    part_number: 1,
                    etag: Some(hex::encode(
                        uploaded_part1.location.hashes.get("md5").unwrap(),
                    )),
                    expected_checksums: vec![],
                },
                CompleteMultipartPart {
                    part_number: 2,
                    etag: Some(hex::encode(
                        uploaded_part2.location.hashes.get("md5").unwrap(),
                    )),
                    expected_checksums: vec![],
                },
            ],
            expected_checksums: vec![],
            checksum_algorithm: None,
            checksum_type: MultipartChecksumType::FullObject,
            checksum_type_explicit: false,
            object_size: Some((part1.len() + part2.len()) as u64),
            created_by,
            quota_ceiling: None,
            now_ms: aruna_clock::unix_timestamp_millis(),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let initial_hash: [u8; 32] = initial.location.get_blake3().unwrap().try_into().unwrap();
    let complete_hash: [u8; 32] = complete.location.get_blake3().unwrap().try_into().unwrap();

    let blob_head = read_value(
        &context.driver.storage_handle,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new("bucket-a", "replace.bin")
            .to_bytes()
            .unwrap(),
    )
    .await
    .expect("missing blob head entry");
    let head = CurrentVersionPointer::from_bytes(blob_head.as_ref()).unwrap();
    assert_eq!(head.version_id, complete.version_id);
    assert!(head.generation >= complete.version_id.timestamp_ms());

    // Verify that the old hash path entry still exists (historical access preserved)
    let old_hash_path = read_value(
        &context.driver.storage_handle,
        PATHS_INDEX_KEYSPACE,
        HashIndex::new(
            initial_hash,
            initial.version_id,
            realm_id,
            group_id,
            node_id,
            "bucket-a",
            "replace.bin",
        )
        .to_bytes()
        .unwrap(),
    )
    .await
    .expect("missing old hash path index entry");
    assert!(old_hash_path.is_empty());

    let new_hash_path = read_value(
        &context.driver.storage_handle,
        PATHS_INDEX_KEYSPACE,
        HashIndex::new(
            complete_hash,
            complete.version_id,
            realm_id,
            group_id,
            node_id,
            "bucket-a",
            "replace.bin",
        )
        .to_bytes()
        .unwrap(),
    )
    .await
    .expect("missing replacement hash path index entry");
    assert!(new_hash_path.is_empty());
}

#[tokio::test]
async fn completion_deduplicates_multipart() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let node_id = context.driver.net_handle.as_ref().unwrap().node_id();
    let group_id = Ulid::generate();
    let part1 = vec![b'h'; MIN_PART_SIZE];
    let part2 = b"world";

    let first_upload = create_upload(&context, "bucket-a", "first.bin", group_id, created_by).await;
    let first_part1 = upload_part_bytes(
        &context,
        "bucket-a",
        "first.bin",
        first_upload.upload_id,
        1,
        &part1,
        created_by,
    )
    .await;
    let first_part2 = upload_part_bytes(
        &context,
        "bucket-a",
        "first.bin",
        first_upload.upload_id,
        2,
        part2,
        created_by,
    )
    .await;
    let first_complete = complete_upload(
        &context,
        "bucket-a",
        "first.bin",
        first_upload.upload_id,
        realm_id,
        node_id,
        &[first_part1.clone(), first_part2.clone()],
        MultipartChecksumType::FullObject,
        Some((part1.len() + part2.len()) as u64),
        created_by,
    )
    .await;

    let second_upload =
        create_upload(&context, "bucket-a", "second.bin", group_id, created_by).await;
    let second_part1 = upload_part_bytes(
        &context,
        "bucket-a",
        "second.bin",
        second_upload.upload_id,
        1,
        &part1,
        created_by,
    )
    .await;
    let second_part2 = upload_part_bytes(
        &context,
        "bucket-a",
        "second.bin",
        second_upload.upload_id,
        2,
        part2,
        created_by,
    )
    .await;
    let second_complete = complete_upload(
        &context,
        "bucket-a",
        "second.bin",
        second_upload.upload_id,
        realm_id,
        node_id,
        &[second_part1.clone(), second_part2.clone()],
        MultipartChecksumType::FullObject,
        Some((part1.len() + part2.len()) as u64),
        created_by,
    )
    .await;

    assert_eq!(second_complete.location, first_complete.location);
    assert_eq!(
        std::fs::read(second_complete.location.get_full_path().unwrap()).unwrap(),
        [part1.as_slice(), part2].concat()
    );
    assert!(exists(second_part1.location.get_full_path().unwrap()).unwrap());
    assert!(exists(second_part2.location.get_full_path().unwrap()).unwrap());
    drain_cleanup(&context).await;
    assert!(!exists(second_part1.location.get_full_path().unwrap()).unwrap());
    assert!(!exists(second_part2.location.get_full_path().unwrap()).unwrap());
    // The composed duplicate is queued for deletion alongside the parts.
    assert_eq!(count_blob_files(&context.blob_root), 1);

    let blob_hash: [u8; 32] = second_complete
        .location
        .get_blake3()
        .unwrap()
        .try_into()
        .unwrap();
    let location_key =
        BlobLocationKey::new(blob_hash, EncodingClass::Raw, BackendRef::node_default()).to_bytes();
    let blob_location = read_value(
        &context.driver.storage_handle,
        BLOB_LOCATIONS_KEYSPACE,
        location_key,
    )
    .await
    .expect("missing blob location entry");
    assert_eq!(
        aruna_core::structs::storage::blob::BackendLocation::from_bytes(blob_location.as_ref())
            .unwrap(),
        first_complete.location
    );
}

#[tokio::test]
async fn completion_deduplicates_put() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let node_id = context.driver.net_handle.as_ref().unwrap().node_id();
    let group_id = Ulid::generate();
    let part1 = vec![b'h'; MIN_PART_SIZE];
    let part2 = b"world";
    let content = [part1.as_slice(), part2].concat();

    let put = drive(
        PutObjectOperation::new(PutObjectConfig {
            user_id: created_by,
            group_id,
            realm_id,
            node_id,
            request: PutObjectInput {
                bucket: "bucket-a".to_string(),
                key: "put.bin".to_string(),
                content_length: Some(content.len() as u64),
                body: Some(stream_from_bytes(&content)),
            },
            expected_checksums: vec![],
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: None,
            routing: RoutingSnapshot::single(group_id),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let upload = create_upload(&context, "bucket-a", "multipart.bin", group_id, created_by).await;
    let uploaded_part1 = upload_part_bytes(
        &context,
        "bucket-a",
        "multipart.bin",
        upload.upload_id,
        1,
        &part1,
        created_by,
    )
    .await;
    let uploaded_part2 = upload_part_bytes(
        &context,
        "bucket-a",
        "multipart.bin",
        upload.upload_id,
        2,
        part2,
        created_by,
    )
    .await;
    let complete = complete_upload(
        &context,
        "bucket-a",
        "multipart.bin",
        upload.upload_id,
        realm_id,
        node_id,
        &[uploaded_part1.clone(), uploaded_part2.clone()],
        MultipartChecksumType::FullObject,
        Some(content.len() as u64),
        created_by,
    )
    .await;

    assert_eq!(complete.location, put.location);
    assert!(exists(uploaded_part1.location.get_full_path().unwrap()).unwrap());
    assert!(exists(uploaded_part2.location.get_full_path().unwrap()).unwrap());
    drain_cleanup(&context).await;
    assert!(!exists(uploaded_part1.location.get_full_path().unwrap()).unwrap());
    assert!(!exists(uploaded_part2.location.get_full_path().unwrap()).unwrap());
    // The composed duplicate is queued for deletion alongside the parts.
    assert_eq!(count_blob_files(&context.blob_root), 1);

    let blob_head = read_value(
        &context.driver.storage_handle,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new("bucket-a", "multipart.bin")
            .to_bytes()
            .unwrap(),
    )
    .await
    .expect("missing blob head entry");
    let head = CurrentVersionPointer::from_bytes(blob_head.as_ref()).unwrap();
    assert_eq!(head.version_id, complete.version_id);
    assert!(head.generation >= complete.version_id.timestamp_ms());
}

#[tokio::test]
async fn completion_reuses_location() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let node_id = context.driver.net_handle.as_ref().unwrap().node_id();
    let group_id = Ulid::generate();
    let part1 = vec![b'h'; MIN_PART_SIZE];
    let part2 = b"world";

    let initial_upload =
        create_upload(&context, "bucket-a", "same.bin", group_id, created_by).await;
    let initial_part1 = upload_part_bytes(
        &context,
        "bucket-a",
        "same.bin",
        initial_upload.upload_id,
        1,
        &part1,
        created_by,
    )
    .await;
    let initial_part2 = upload_part_bytes(
        &context,
        "bucket-a",
        "same.bin",
        initial_upload.upload_id,
        2,
        part2,
        created_by,
    )
    .await;
    let initial_complete = complete_upload(
        &context,
        "bucket-a",
        "same.bin",
        initial_upload.upload_id,
        realm_id,
        node_id,
        &[initial_part1.clone(), initial_part2.clone()],
        MultipartChecksumType::FullObject,
        Some((part1.len() + part2.len()) as u64),
        created_by,
    )
    .await;

    let replacement_upload =
        create_upload(&context, "bucket-a", "same.bin", group_id, created_by).await;
    let replacement_part1 = upload_part_bytes(
        &context,
        "bucket-a",
        "same.bin",
        replacement_upload.upload_id,
        1,
        &part1,
        created_by,
    )
    .await;
    let replacement_part2 = upload_part_bytes(
        &context,
        "bucket-a",
        "same.bin",
        replacement_upload.upload_id,
        2,
        part2,
        created_by,
    )
    .await;
    let replacement_complete = complete_upload(
        &context,
        "bucket-a",
        "same.bin",
        replacement_upload.upload_id,
        realm_id,
        node_id,
        &[replacement_part1.clone(), replacement_part2.clone()],
        MultipartChecksumType::FullObject,
        Some((part1.len() + part2.len()) as u64),
        created_by,
    )
    .await;

    assert_eq!(replacement_complete.location, initial_complete.location);
    assert_ne!(replacement_complete.version_id, initial_complete.version_id);
    assert!(exists(replacement_part1.location.get_full_path().unwrap()).unwrap());
    assert!(exists(replacement_part2.location.get_full_path().unwrap()).unwrap());
    drain_cleanup(&context).await;
    assert!(!exists(replacement_part1.location.get_full_path().unwrap()).unwrap());
    assert!(!exists(replacement_part2.location.get_full_path().unwrap()).unwrap());
    // The composed duplicate is queued for deletion alongside the parts.
    assert_eq!(count_blob_files(&context.blob_root), 1);

    let blob_head = read_value(
        &context.driver.storage_handle,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new("bucket-a", "same.bin").to_bytes().unwrap(),
    )
    .await
    .expect("missing blob head entry");
    let head = CurrentVersionPointer::from_bytes(blob_head.as_ref()).unwrap();
    assert_eq!(head.version_id, replacement_complete.version_id);
    assert!(head.generation >= replacement_complete.version_id.timestamp_ms());

    let blob_hash: [u8; 32] = replacement_complete
        .location
        .get_blake3()
        .unwrap()
        .try_into()
        .unwrap();
    let blob_version = read_value(
        &context.driver.storage_handle,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new("bucket-a", "same.bin", replacement_complete.version_id)
            .to_bytes()
            .unwrap(),
    )
    .await
    .expect("missing blob version entry");
    assert_eq!(
        BlobVersion::from_bytes(blob_version.as_ref())
            .unwrap()
            .blob_hash(),
        Some(&blob_hash)
    );
}

#[tokio::test]
async fn abort_removes_parts() {
    let context = setup_context().await;
    let created_by = UserId::local(Ulid::generate(), RealmId::from_bytes([7u8; 32]));
    let created = drive(
        CreateMultipartOperation::new(CreateMultipartInput {
            bucket: "bucket-a".to_string(),
            key: "abort.bin".to_string(),
            group_id: Ulid::generate(),
            created_by,
            checksum_hint: None,
            routing: RoutingSnapshot::single(Ulid::generate()),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let upload_id = created.record.upload_id;
    let uploaded = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "abort.bin".to_string(),
            upload_id,
            part_number: 1,
            content_length: Some(4),
            body: Some(stream_from_bytes(b"part")),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap();

    drive(
        AbortUploadOperation::new(AbortUploadInput {
            bucket: "bucket-a".to_string(),
            key: "abort.bin".to_string(),
            upload_id,
            now_ms: aruna_clock::unix_timestamp_millis(),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    assert!(
        read_value(
            &context.driver.storage_handle,
            UPLOAD_KEYSPACE,
            upload_id.to_bytes().to_vec(),
        )
        .await
        .is_none()
    );
    assert!(
        read_value(
            &context.driver.storage_handle,
            UPLOAD_PART_KEYSPACE,
            MultipartPartKey::new(upload_id, 1).to_bytes().unwrap(),
        )
        .await
        .is_none()
    );
    assert!(!exists(uploaded.location.get_full_path().unwrap()).unwrap());
}

#[tokio::test]
async fn checksum_mismatch_cleans() {
    let context = setup_context().await;
    let created_by = UserId::local(Ulid::generate(), RealmId::from_bytes([7u8; 32]));
    let upload_id = drive(
        CreateMultipartOperation::new(CreateMultipartInput {
            bucket: "bucket-a".to_string(),
            key: "checksum.bin".to_string(),
            group_id: Ulid::generate(),
            created_by,
            checksum_hint: None,
            routing: RoutingSnapshot::single(Ulid::generate()),
        }),
        &context.driver,
    )
    .await
    .unwrap()
    .record
    .upload_id;

    let err = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "checksum.bin".to_string(),
            upload_id,
            part_number: 1,
            content_length: Some(4),
            body: Some(stream_from_bytes(b"part")),
            created_by,
            expected_checksums: vec![ExpectedChecksum {
                algorithm: ChecksumAlgorithm::Sha256,
                digest: vec![0; 32],
            }],
        }),
        &context.driver,
    )
    .await
    .unwrap_err();

    assert!(matches!(
        err,
        aruna_ops_data::s3::multipart::part_upload::UploadPartError::ChecksumMismatch("SHA256")
    ));

    let Event::Storage(StorageEvent::ReadResult { value, .. }) = context
        .driver
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: UPLOAD_PART_KEYSPACE,
            key: MultipartPartKey::new(upload_id, 1)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected storage event")
    };
    assert!(value.is_none());
}

#[tokio::test]
async fn delete_removes_metadata() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let node_id = context.driver.net_handle.as_ref().unwrap().node_id();

    let created = drive(
        CreateMultipartOperation::new(CreateMultipartInput {
            bucket: "bucket-a".to_string(),
            key: "delete-me.bin".to_string(),
            group_id: Ulid::generate(),
            created_by,
            checksum_hint: None,
            routing: RoutingSnapshot::single(Ulid::generate()),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let upload_id = created.record.upload_id;
    let part1 = vec![b'h'; MIN_PART_SIZE];
    let part2 = b"world";

    let uploaded_part1 = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "delete-me.bin".to_string(),
            upload_id,
            part_number: 1,
            content_length: Some(part1.len() as u64),
            body: Some(stream_from_bytes(&part1)),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let uploaded_part2 = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket-a".to_string(),
            key: "delete-me.bin".to_string(),
            upload_id,
            part_number: 2,
            content_length: Some(part2.len() as u64),
            body: Some(stream_from_bytes(part2)),
            created_by,
            expected_checksums: vec![],
        }),
        &context.driver,
    )
    .await
    .unwrap();

    let complete = drive(
        CompleteUploadOperation::new(CompleteUploadInput {
            bucket: "bucket-a".to_string(),
            key: "delete-me.bin".to_string(),
            upload_id,
            realm_id: RealmId::from_bytes([7u8; 32]),
            node_id: context.driver.net_handle.as_ref().unwrap().node_id(),
            completed_parts: vec![
                CompleteMultipartPart {
                    part_number: 1,
                    etag: Some(hex::encode(
                        uploaded_part1.location.hashes.get("md5").unwrap(),
                    )),
                    expected_checksums: vec![],
                },
                CompleteMultipartPart {
                    part_number: 2,
                    etag: Some(hex::encode(
                        uploaded_part2.location.hashes.get("md5").unwrap(),
                    )),
                    expected_checksums: vec![],
                },
            ],
            expected_checksums: vec![],
            checksum_algorithm: None,
            checksum_type: MultipartChecksumType::FullObject,
            checksum_type_explicit: false,
            object_size: Some((part1.len() + part2.len()) as u64),
            created_by,
            quota_ceiling: None,
            now_ms: aruna_clock::unix_timestamp_millis(),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    drive(
        DeleteObjectOperation::new(DeleteObjectInput {
            bucket: "bucket-a".to_string(),
            key: "delete-me.bin".to_string(),
            version_id: Some(complete.version_id),
            group_id: created.record.group_id,
            realm_id,
            node_id,
            deleted_by: created_by,
        }),
        &context.driver,
    )
    .await
    .unwrap();

    assert!(
        read_value(
            &context.driver.storage_handle,
            OBJECT_METADATA_KEYSPACE,
            MultipartObjectKey::summary(complete.version_id)
                .to_bytes()
                .unwrap(),
        )
        .await
        .is_none()
    );
    assert!(
        read_value(
            &context.driver.storage_handle,
            OBJECT_METADATA_KEYSPACE,
            MultipartObjectKey::part(complete.version_id, 1)
                .to_bytes()
                .unwrap(),
        )
        .await
        .is_none()
    );
    assert!(
        read_value(
            &context.driver.storage_handle,
            OBJECT_METADATA_KEYSPACE,
            MultipartObjectKey::part(complete.version_id, 2)
                .to_bytes()
                .unwrap(),
        )
        .await
        .is_none()
    );
}

/// Answers `effect` from storage, running a sub-operation inline; `None` for any other effect.
async fn answer(context: &TestContext, effect: Effect) -> Option<Event> {
    match effect {
        Effect::Storage(effect) => Some(
            context
                .driver
                .storage_handle
                .send_storage_effect(effect)
                .await,
        ),
        Effect::SubOperation(mut child) => {
            let mut queue: VecDeque<Effect> = child.start().into_iter().collect();
            while let Some(effect) = queue.pop_front() {
                let event = Box::pin(answer(context, effect)).await?;
                if child.is_complete() {
                    break;
                }
                queue.extend(child.step(event));
            }
            Some(child.finalize())
        }
        _ => None,
    }
}

// Runs a completion up to the blob compose and abandons it there, the way a
// dropped request future does: the record stays `Completing`.
async fn stall_completion(
    context: &TestContext,
    input: CompleteUploadInput,
) -> CallRun<CompleteUploadOperation> {
    let mut operation = CallRun::new(CompleteUploadOperation::new(input));
    let mut queue: VecDeque<Effect> = operation.start().into_iter().collect();
    while let Some(effect) = queue.pop_front() {
        let Some(event) = answer(context, effect).await else {
            break;
        };
        if operation.is_complete() {
            break;
        }
        queue.extend(operation.step(event));
    }
    operation
}

// Runs the calls a deadline's abort makes, so the record is left as production
// would leave it.
async fn run_abort(context: &TestContext, operation: &mut CallRun<impl Operation>) {
    for effect in operation.abort() {
        answer(context, effect).await;
    }
}

async fn read_upload(context: &TestContext, upload_id: Ulid) -> Option<MultipartUpload> {
    read_value(
        &context.driver.storage_handle,
        UPLOAD_KEYSPACE,
        upload_id.to_bytes().to_vec(),
    )
    .await
    .map(|value| MultipartUpload::from_bytes(value.as_ref()).unwrap())
}

fn completion_input(
    upload_id: Ulid,
    part: &aruna_ops_data::s3::multipart::part_upload::UploadPartResult,
    realm_id: RealmId,
    node_id: aruna_core::id::NodeId,
    created_by: UserId,
    now: u64,
) -> CompleteUploadInput {
    CompleteUploadInput {
        bucket: "bucket-a".to_string(),
        key: "stalled.bin".to_string(),
        upload_id,
        realm_id,
        node_id,
        completed_parts: vec![CompleteMultipartPart {
            part_number: 1,
            etag: Some(hex::encode(part.location.hashes.get("md5").unwrap())),
            expected_checksums: vec![],
        }],
        expected_checksums: vec![],
        checksum_algorithm: None,
        checksum_type: MultipartChecksumType::FullObject,
        checksum_type_explicit: false,
        object_size: Some(part.location.blob_size),
        created_by,
        quota_ceiling: None,
        now_ms: now,
    }
}

// A completion whose request future died must not strand the upload: the abort
// path reopens the record it left `Completing`.
#[tokio::test]
async fn abort_reopens_upload() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let group_id = Ulid::generate();
    let upload = create_upload(&context, "bucket-a", "stalled.bin", group_id, created_by).await;
    let part = upload_part_bytes(
        &context,
        "bucket-a",
        "stalled.bin",
        upload.upload_id,
        1,
        &vec![7u8; MIN_PART_SIZE],
        created_by,
    )
    .await;
    let now = unix_timestamp_millis();

    let mut operation = stall_completion(
        &context,
        completion_input(upload.upload_id, &part, realm_id, node_id, created_by, now),
    )
    .await;
    let stalled = read_upload(&context, upload.upload_id).await.unwrap();
    assert_eq!(stalled.status, MultipartUploadStatus::Completing);
    assert_eq!(stalled.completing_since_ms, Some(now));

    run_abort(&context, &mut operation).await;

    let reopened = read_upload(&context, upload.upload_id).await.unwrap();
    assert_eq!(reopened.status, MultipartUploadStatus::Open);
    assert_eq!(reopened.completing_since_ms, None);
}

// The retry of a dropped completion takes the lapsed lease over instead of
// failing with UploadNotOpen.
#[tokio::test]
async fn dropped_completion_retries() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let group_id = Ulid::generate();
    let upload = create_upload(&context, "bucket-a", "stalled.bin", group_id, created_by).await;
    let part = upload_part_bytes(
        &context,
        "bucket-a",
        "stalled.bin",
        upload.upload_id,
        1,
        &vec![5u8; MIN_PART_SIZE],
        created_by,
    )
    .await;
    let now = unix_timestamp_millis();

    // The first attempt is abandoned mid-compose and never cleans up.
    drop(
        stall_completion(
            &context,
            completion_input(upload.upload_id, &part, realm_id, node_id, created_by, now),
        )
        .await,
    );

    let retried = drive(
        CompleteUploadOperation::new(completion_input(
            upload.upload_id,
            &part,
            realm_id,
            node_id,
            created_by,
            now + COMPLETION_LEASE_MS,
        )),
        &context.driver,
    )
    .await
    .unwrap();

    assert_eq!(retried.part_count, 1);
    assert!(read_upload(&context, upload.upload_id).await.is_none());
}

/// Opens an upload of `stalled.bin` with one part; the input completes it at `now`.
async fn one_part_upload(context: &TestContext, byte: u8, now: u64) -> (Ulid, CompleteUploadInput) {
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let upload = create_upload(
        context,
        "bucket-a",
        "stalled.bin",
        Ulid::generate(),
        created_by,
    );
    let upload = upload.await;
    let bytes = vec![byte; MIN_PART_SIZE];
    let part = upload_part_bytes(
        context,
        "bucket-a",
        "stalled.bin",
        upload.upload_id,
        1,
        &bytes,
        created_by,
    )
    .await;
    let input = completion_input(upload.upload_id, &part, realm_id, node_id, created_by, now);
    (upload.upload_id, input)
}

// Two create-only completions race for one new key: one publishes, the other is refused and its
// upload reopens for a retry or an abort.
#[tokio::test]
async fn create_only_race() {
    let context = setup_context().await;
    let now = unix_timestamp_millis();
    let (first_id, first) = one_part_upload(&context, 6, now).await;
    let (second_id, second) = one_part_upload(&context, 7, now).await;

    let (first, second) = tokio::join!(
        drive(
            CompleteUploadOperation::new(first).create_only(),
            &context.driver
        ),
        drive(
            CompleteUploadOperation::new(second).create_only(),
            &context.driver
        ),
    );

    let (winner, loser_id) = match (first, second) {
        (Ok(winner), Err(CompleteUploadError::ObjectExists)) => (winner, second_id),
        (Err(CompleteUploadError::ObjectExists), Ok(winner)) => (winner, first_id),
        other => panic!("expected one winner and one refusal, got {other:?}"),
    };
    let head = BlobHeadKey::new("bucket-a", "stalled.bin")
        .to_bytes()
        .unwrap();
    let head = read_value(&context.driver.storage_handle, BLOB_HEAD_KEYSPACE, head).await;
    let head = CurrentVersionPointer::from_bytes(head.unwrap().as_ref()).unwrap();
    assert_eq!(head.version_id, winner.version_id);
    let reopened = read_upload(&context, loser_id).await.unwrap();
    assert_eq!(reopened.status, MultipartUploadStatus::Open);
}

// A table bucket completion commits a receipt: the same retry replays it after the upload record
// is gone, while other parts or another upload of the live key are refused.
#[tokio::test]
async fn receipt_replays_retry() {
    let context = setup_context().await;
    let now = unix_timestamp_millis();
    let (upload_id, input) = one_part_upload(&context, 8, now).await;
    let complete = |input: CompleteUploadInput| {
        drive(
            CompleteUploadOperation::new(input).with_receipt(),
            &context.driver,
        )
    };

    let first = complete(input.clone()).await.unwrap();
    assert!(read_upload(&context, upload_id).await.is_none());
    let replayed = complete(input.clone()).await.unwrap();

    assert_eq!(replayed.version_id, first.version_id);
    assert_eq!(
        replayed.location.hashes.get("md5"),
        first.location.hashes.get("md5")
    );
    assert_eq!(replayed.part_count, first.part_count);
    let mut other = input.clone();
    other.completed_parts[0].etag = Some("00".repeat(16));
    let refused = complete(other).await;
    assert_eq!(refused.err(), Some(CompleteUploadError::ReceiptMismatch));
    let (_, again) = one_part_upload(&context, 9, now).await;
    let refused = complete(again).await;
    assert_eq!(refused.err(), Some(CompleteUploadError::ObjectExists));
    let receipt = UploadReceiptKey::new(upload_id, "bucket-a", "stalled.bin");
    let receipt = receipt.to_bytes().unwrap();
    let stored = read_value(
        &context.driver.storage_handle,
        UPLOAD_RECEIPT_KEYSPACE,
        receipt,
    );
    let stored = UploadReceipt::from_bytes(stored.await.unwrap().as_ref()).unwrap();
    assert_eq!(stored.version_id, first.version_id);
    assert_eq!(stored.expires_at_ms, now + RECEIPT_TTL_MS);

    // Past its day the sweep drops the receipt, and a retry finds no upload to complete.
    let swept = drive(
        SweepUploadsOperation::new(now + RECEIPT_TTL_MS),
        &context.driver,
    );
    assert_eq!(swept.await.unwrap().receipts, 1);
    let mut late = input;
    late.now_ms = now + RECEIPT_TTL_MS;
    let late = complete(late).await;
    assert_eq!(late.err(), Some(CompleteUploadError::NoSuchUpload));
}

// A live lease still owns the upload, so an abort is refused rather than
// deleting the object a running completion is about to publish.
#[tokio::test]
async fn abort_refuses_lease() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let group_id = Ulid::generate();
    let upload = create_upload(&context, "bucket-a", "stalled.bin", group_id, created_by).await;
    let part = upload_part_bytes(
        &context,
        "bucket-a",
        "stalled.bin",
        upload.upload_id,
        1,
        &vec![1u8; MIN_PART_SIZE],
        created_by,
    )
    .await;
    let now = unix_timestamp_millis();
    let _stalled = stall_completion(
        &context,
        completion_input(upload.upload_id, &part, realm_id, node_id, created_by, now),
    )
    .await;

    let refused = drive(
        AbortUploadOperation::new(AbortUploadInput {
            bucket: "bucket-a".to_string(),
            key: "stalled.bin".to_string(),
            upload_id: upload.upload_id,
            now_ms: now + 1,
        }),
        &context.driver,
    )
    .await;

    assert!(matches!(
        refused,
        Err(aruna_ops_data::s3::multipart::abort::AbortUploadError::CompletionInProgress)
    ));

    // Once the lease lapses the same abort reclaims the record and its part.
    drive(
        AbortUploadOperation::new(AbortUploadInput {
            bucket: "bucket-a".to_string(),
            key: "stalled.bin".to_string(),
            upload_id: upload.upload_id,
            now_ms: now + COMPLETION_LEASE_MS,
        }),
        &context.driver,
    )
    .await
    .unwrap();

    assert!(read_upload(&context, upload.upload_id).await.is_none());
    assert!(
        read_value(
            &context.driver.storage_handle,
            UPLOAD_PART_KEYSPACE,
            MultipartPartKey::new(upload.upload_id, 1)
                .to_bytes()
                .unwrap(),
        )
        .await
        .is_none()
    );
    drain_cleanup(&context).await;
    assert!(!exists(part.location.get_full_path().unwrap()).unwrap());
}

// Nothing else reclaims an upload whose client vanished, so the cleanup timer
// sweeps it with its part rows and part blobs.
#[tokio::test]
async fn sweep_reclaims_upload() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let group_id = Ulid::generate();
    let baseline = count_blob_files(&context.blob_root);
    let upload = create_upload(&context, "bucket-a", "stalled.bin", group_id, created_by).await;
    let part = upload_part_bytes(
        &context,
        "bucket-a",
        "stalled.bin",
        upload.upload_id,
        1,
        &vec![3u8; MIN_PART_SIZE],
        created_by,
    )
    .await;
    let now = unix_timestamp_millis();

    let mut stale = read_upload(&context, upload.upload_id).await.unwrap();
    stale.status = MultipartUploadStatus::Completing;
    // Past the completion deadline plus the sweep margin, so no live request
    // can still own the record.
    stale.completing_since_ms = Some(now - 3 * 60 * 60 * 1000);
    write_upload(&context, &stale).await;

    let outcome = drive(SweepUploadsOperation::new(now), &context.driver)
        .await
        .unwrap();

    assert_eq!(outcome.aborted, 1);
    assert_eq!(outcome.failed, 0);
    assert!(read_upload(&context, upload.upload_id).await.is_none());
    drain_cleanup(&context).await;
    assert!(!exists(part.location.get_full_path().unwrap()).unwrap());
    assert_eq!(count_blob_files(&context.blob_root), baseline);
}

// An abort cancelled after it marked the record leaves `Aborting`, which no client can abort again.
#[tokio::test]
async fn sweep_finishes_abort() {
    let context = setup_context().await;
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let baseline = count_blob_files(&context.blob_root);
    let upload = create_upload(
        &context,
        "bucket-a",
        "halted.bin",
        Ulid::generate(),
        created_by,
    )
    .await;
    let part = upload_part_bytes(
        &context,
        "bucket-a",
        "halted.bin",
        upload.upload_id,
        1,
        &vec![4u8; MIN_PART_SIZE],
        created_by,
    )
    .await;
    let mut halted = read_upload(&context, upload.upload_id).await.unwrap();
    halted.status = MultipartUploadStatus::Aborting;
    write_upload(&context, &halted).await;

    let outcome = drive(
        SweepUploadsOperation::new(unix_timestamp_millis()),
        &context.driver,
    )
    .await
    .unwrap();

    assert_eq!((outcome.aborted, outcome.failed), (1, 0));
    assert!(read_upload(&context, upload.upload_id).await.is_none());
    drain_cleanup(&context).await;
    assert!(!exists(part.location.get_full_path().unwrap()).unwrap());
    assert_eq!(count_blob_files(&context.blob_root), baseline);
}

async fn write_upload(context: &TestContext, record: &MultipartUpload) {
    let event = context
        .driver
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: UPLOAD_KEYSPACE,
            key: record.upload_id.to_bytes().to_vec().into(),
            value: record.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

/// One S3 backend from the `ARUNA_TEST_S3_*` endpoint, so parts stream into its provider upload.
async fn setup_s3_context() -> (TestContext, HashMap<String, String>) {
    let variable =
        |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is required"));
    let config = HashMap::from([
        ("endpoint".to_string(), variable("ARUNA_TEST_S3_ENDPOINT")),
        (
            "region".to_string(),
            std::env::var("ARUNA_TEST_S3_REGION").unwrap_or_else(|_| "us-east-1".to_string()),
        ),
        (
            "access_key_id".to_string(),
            variable("ARUNA_TEST_S3_ACCESS_KEY"),
        ),
        (
            "secret_access_key".to_string(),
            variable("ARUNA_TEST_S3_SECRET_KEY"),
        ),
        ("force_path_style".to_string(), "true".to_string()),
    ]);
    let temp_dir = tempfile::tempdir().unwrap();
    let temp_root = temp_dir.path().to_str().unwrap();
    let storage_handle = open_store(temp_root, Default::default()).unwrap();
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    // Bucket names stay under 63 characters: the random tail of a ULID is enough.
    let unique = Ulid::generate().to_string().to_lowercase()[14..].to_string();
    let blob_handle = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::S3,
            root: String::new(),
            service_config: config.clone(),
            bucket_prefix: Some(format!("aip-{unique}-")),
            max_bucket_size: None,
            multipart_bucket: Some(format!("aip-parts-{unique}")),
            timeouts: Default::default(),
        },
        storage_handle.clone(),
        net_handle.clone(),
    )
    .await
    .unwrap();
    let context = TestContext {
        _temp_dir: temp_dir,
        blob_root: String::new(),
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
    };
    (context, config)
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_provider_flow() {
    // Out-of-order parts land in the provider upload and complete with exact hashes.
    let (context, config) = setup_s3_context().await;
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let group_id = Ulid::generate();
    let upload = create_upload(&context, "bucket", "in-place.bin", group_id, created_by).await;
    let backend_upload = upload
        .backend_upload
        .clone()
        .expect("an S3 backend opens one");
    let payloads = [
        vec![1u8; MIN_PART_SIZE],
        vec![2u8; MIN_PART_SIZE + 7],
        b"tail".to_vec(),
    ];
    let mut results = Vec::new();
    for index in [1usize, 0, 2] {
        let part = upload_part_bytes(
            &context,
            "bucket",
            "in-place.bin",
            upload.upload_id,
            (index + 1) as u16,
            &payloads[index],
            created_by,
        )
        .await;
        assert!(part.location.partial);
        results.push((index, part));
    }
    results.sort_by_key(|(index, _)| *index);
    let mut parts: Vec<_> = results.into_iter().map(|(_, part)| part).collect();

    // A rejected replacement must leave the acknowledged part 1 as it was.
    let rejected = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "bucket".to_string(),
            key: "in-place.bin".to_string(),
            upload_id: upload.upload_id,
            part_number: 1,
            content_length: Some(4),
            body: Some(stream_from_bytes(b"evil")),
            created_by,
            expected_checksums: vec![ExpectedChecksum {
                algorithm: ChecksumAlgorithm::Sha256,
                digest: vec![0u8; 32],
            }],
        }),
        &context.driver,
    )
    .await;
    assert!(rejected.is_err());
    // An accepted replacement waits staged and is copied in at completion.
    let replaced = upload_part_bytes(
        &context,
        "bucket",
        "in-place.bin",
        upload.upload_id,
        3,
        b"TAIL",
        created_by,
    )
    .await;
    assert!(!replaced.location.partial);
    parts[2] = replaced;
    let expected = [&payloads[0][..], &payloads[1][..], b"TAIL"].concat();

    let result = complete_upload(
        &context,
        "bucket",
        "in-place.bin",
        upload.upload_id,
        realm_id,
        node_id,
        &parts,
        MultipartChecksumType::FullObject,
        Some(expected.len() as u64),
        created_by,
    )
    .await;

    assert_eq!(result.location.blob_size, expected.len() as u64);
    assert_eq!(
        result.location.hashes,
        aruna_core::structs::checksum::Hasher::new_with_bytes(&expected).to_map()
    );
    assert!(result.location.same_object(&backend_upload.location));
    drain_cleanup(&context).await;
    let blob_handle = context.driver.blob_handle.as_ref().unwrap();
    let Ok(BlobEvent::ReadFinished { blob, .. }) = (blob_handle
        .send_blob_effect(BlobEffect::Read {
            location: result.location.clone(),
        })
        .await)
        .into_blob()
    else {
        panic!("the completed object is not readable")
    };
    let chunks: Vec<bytes::Bytes> = futures_util::TryStreamExt::try_collect(blob).await.unwrap();
    assert_eq!(chunks.concat(), expected);

    // An aborted upload leaves no provider parts behind and frees its bucket slot, also when
    // a drain ran while the upload was live.
    let aborted = create_upload(&context, "bucket", "aborted.bin", group_id, created_by).await;
    let slot = aborted.backend_upload.clone().unwrap().location;
    let load = || bucket_load(&context, &slot);
    let before = load().await;
    drive(
        ProcessCleanupOperation::new(CleanupNode {
            routing: node_routing(&context.driver),
            has_blob: context.driver.blob_handle.is_some(),
        }),
        &context.driver,
    )
    .await
    .unwrap();
    assert_eq!(load().await, before);
    upload_part_bytes(
        &context,
        "bucket",
        "aborted.bin",
        aborted.upload_id,
        1,
        b"part",
        created_by,
    )
    .await;
    drive(
        AbortUploadOperation::new(AbortUploadInput {
            bucket: "bucket".to_string(),
            key: "aborted.bin".to_string(),
            upload_id: aborted.upload_id,
            now_ms: unix_timestamp_millis(),
        }),
        &context.driver,
    )
    .await
    .unwrap();
    assert_eq!(load().await, before - 1);
    let target = aborted.backend_upload.unwrap().location;
    let guard = aruna_blob::egress::EgressGuard::new(EgressPolicy::loopback()).unwrap();
    let native = aruna_blob::s3::NativeMultipart::from_config(
        &config,
        &target.storage_bucket,
        &target.root,
        aruna_blob::s3::Transport::Direct(&guard),
        Duration::from_secs(30),
    )
    .unwrap();
    assert_eq!(
        native
            .abort_path(&target.get_storage_path().unwrap())
            .await
            .unwrap(),
        0
    );

    // A create whose answer was lost left a provider upload and only its target row.
    let mut lost = target.clone();
    lost.backend_path = format!("bucket/lost/{}", Ulid::generate());
    lost.ulid = Ulid::from_parts(1, 9);
    let lost_path = lost.get_storage_path().unwrap();
    native.create(&lost_path).await.unwrap();
    write_target_row(&context, Ulid::generate(), &lost).await;
    drive(
        ProcessCleanupOperation::new(CleanupNode {
            routing: node_routing(&context.driver),
            has_blob: context.driver.blob_handle.is_some(),
        }),
        &context.driver,
    )
    .await
    .unwrap();
    assert_eq!(native.abort_path(&lost_path).await.unwrap(), 0);
}

/// Replaces the cleanup row under `key` with one that leaves `location` to an upload record.
async fn write_target_row(context: &TestContext, key: Ulid, location: &BackendLocation) {
    let work = BlobCleanupWork::ReconcileWrite {
        location: location.clone(),
        owner: WriteOwner::Upload {
            upload_id: Ulid::generate(),
        },
    };
    let event = context
        .driver
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_CLEANUP_KEYSPACE,
            key: key.to_bytes().to_vec().into(),
            value: work.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn stored_blob(context: &TestContext, key: &str) -> BackendLocation {
    let blob_handle = context.driver.blob_handle.as_ref().unwrap();
    let Ok(BlobEvent::WriteFinished { location }) = (blob_handle
        .send_blob_effect(BlobEffect::Write {
            bucket: "bucket".to_string(),
            key: key.to_string(),
            resolved: aruna_core::structs::storage::blob::ResolvedBackend::node_default(),
            created_by: UserId::local(Ulid::generate(), RealmId::from_bytes([1u8; 32])),
            blob: stream_from_bytes(b"target"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("blob write failed")
    };
    location
}

#[tokio::test]
async fn orphan_target_discarded() {
    // A target no upload record names waits out the create grace, then goes.
    let context = setup_context().await;
    let fresh = stored_blob(&context, "fresh.bin").await;
    write_target_row(&context, fresh.ulid, &fresh).await;
    let stale = stored_blob(&context, "stale.bin").await;
    let mut old = stale.clone();
    old.ulid = Ulid::from_parts(1, 7);
    write_target_row(&context, old.ulid, &old).await;
    // A row an abort queued under its own key outlives the target's row, as after a
    // completion, so it only aborts provider uploads and keeps the object.
    let late = stored_blob(&context, "late.bin").await;
    let mut completed = late.clone();
    completed.ulid = Ulid::from_parts(1, 8);
    write_target_row(&context, Ulid::generate(), &completed).await;

    drive(
        ProcessCleanupOperation::new(CleanupNode {
            routing: node_routing(&context.driver),
            has_blob: context.driver.blob_handle.is_some(),
        }),
        &context.driver,
    )
    .await
    .unwrap();

    assert!(exists(fresh.get_full_path().unwrap()).unwrap());
    assert!(!exists(stale.get_full_path().unwrap()).unwrap());
    assert!(exists(late.get_full_path().unwrap()).unwrap());
    let rows = read_value(
        &context.driver.storage_handle,
        BLOB_CLEANUP_KEYSPACE,
        fresh.ulid.to_bytes().to_vec(),
    )
    .await;
    assert!(rows.is_some());
    let gone = read_value(
        &context.driver.storage_handle,
        BLOB_CLEANUP_KEYSPACE,
        old.ulid.to_bytes().to_vec(),
    )
    .await;
    assert!(gone.is_none());
}

/// Reserved objects counted in the bucket that holds `location`.
async fn bucket_load(context: &TestContext, location: &BackendLocation) -> u64 {
    let mut key = location.backend.key_bytes();
    key.push(0);
    key.extend_from_slice(location.storage_bucket.as_bytes());
    read_value(&context.driver.storage_handle, BUCKET_STATS_DB, key)
        .await
        .map(|value| u64::from_le_bytes(value.as_ref().try_into().unwrap()))
        .unwrap_or(0)
}

/// Stores the bucket record with `compression`, as a compression change leaves it.
async fn set_compression(
    context: &TestContext,
    bucket: &str,
    group_id: Ulid,
    compression: Compression,
) {
    let record = BucketInfo {
        group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression,
        distribution: None,
    };
    let event = context
        .driver
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: bucket.as_bytes().to_vec().into(),
            value: record.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn read_object(context: &TestContext, location: &BackendLocation) -> Vec<u8> {
    let blob_handle = context.driver.blob_handle.as_ref().unwrap();
    let Ok(BlobEvent::ReadFinished { blob, .. }) = (blob_handle
        .send_blob_effect(BlobEffect::Read {
            location: location.clone(),
        })
        .await)
        .into_blob()
    else {
        panic!("the completed object is not readable")
    };
    let chunks: Vec<bytes::Bytes> = futures_util::TryStreamExt::try_collect(blob).await.unwrap();
    chunks.concat()
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_framed_completion() {
    // An S3 upload ends as one copy in the encoding the bucket has at completion.
    let (context, _) = setup_s3_context().await;
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    let created_by = UserId::local(Ulid::generate(), realm_id);
    let group_id = Ulid::generate();
    let zstd = Compression::Zstd { level: 3 };
    let payloads = [vec![1u8; MIN_PART_SIZE + 3], b"tail".to_vec()];
    let expected = payloads.concat();
    let upload_parts = |key: &'static str, upload_id: Ulid| {
        let context = &context;
        let payloads = &payloads;
        async move {
            let mut parts = Vec::new();
            for (index, payload) in payloads.iter().enumerate() {
                let number = index as u16 + 1;
                let part = upload_part_bytes(
                    context, "bucket", key, upload_id, number, payload, created_by,
                )
                .await;
                parts.push(part);
            }
            parts
        }
    };
    let complete = |key: &'static str, upload_id: Ulid, parts: Vec<_>| {
        let context = &context;
        let size = expected.len() as u64;
        async move {
            complete_upload(
                context,
                "bucket",
                key,
                upload_id,
                realm_id,
                node_id,
                &parts,
                MultipartChecksumType::FullObject,
                Some(size),
                created_by,
            )
            .await
        }
    };

    let hashes = aruna_core::structs::checksum::Hasher::new_with_bytes(&expected).to_map();
    // Opened in a compressed bucket: the provider object holds the frames and is published.
    set_compression(&context, "bucket", group_id, zstd).await;
    let upload = create_upload(&context, "bucket", "framed.bin", group_id, created_by).await;
    let target = upload
        .backend_upload
        .clone()
        .expect("an S3 backend opens one");
    let parts = upload_parts("framed.bin", upload.upload_id).await;
    let result = complete("framed.bin", upload.upload_id, parts).await;
    assert_eq!(result.location.format.encoding(), EncodingClass::from(zstd));
    assert!(result.location.same_object(&target.location));
    assert_eq!(result.location.blob_size, expected.len() as u64);
    assert_eq!(result.location.hashes, hashes);
    assert_eq!(read_object(&context, &result.location).await, expected);

    // Compression turned off while a compressed upload was open: its original bytes are stored.
    let upload = create_upload(&context, "bucket", "unframed.bin", group_id, created_by).await;
    let target = upload
        .backend_upload
        .clone()
        .expect("an S3 backend opens one");
    let parts = upload_parts("unframed.bin", upload.upload_id).await;
    set_compression(&context, "bucket", group_id, Compression::Off).await;
    let result = complete("unframed.bin", upload.upload_id, parts).await;
    assert_eq!(result.location.format.encoding(), EncodingClass::Raw);
    assert!(!result.location.same_object(&target.location));
    assert_eq!(result.location.blob_size, expected.len() as u64);
    assert_eq!(result.location.hashes, hashes);
    assert_eq!(read_object(&context, &result.location).await, expected);

    // Compression turned on while an in-place upload was open: the provider object is
    // composed into frames, and the raw object is left to its target row.
    let upload = create_upload(&context, "bucket", "in-place.bin", group_id, created_by).await;
    let target = upload
        .backend_upload
        .clone()
        .expect("an S3 backend opens one")
        .location;
    let parts = upload_parts("in-place.bin", upload.upload_id).await;
    set_compression(&context, "bucket", group_id, zstd).await;
    let result = complete("in-place.bin", upload.upload_id, parts).await;
    assert_eq!(result.location.format.encoding(), EncodingClass::from(zstd));
    assert!(!result.location.same_object(&target));
    assert_eq!(result.location.hashes, hashes);
    assert_eq!(read_object(&context, &result.location).await, expected);
    assert!(read_upload(&context, upload.upload_id).await.is_none());
    let row = read_value(
        &context.driver.storage_handle,
        BLOB_CLEANUP_KEYSPACE,
        target.ulid.to_bytes().to_vec(),
    )
    .await
    .expect("the raw object keeps its target row");
    let BlobCleanupWork::ReconcileWrite {
        location,
        owner: WriteOwner::Upload { upload_id },
    } = BlobCleanupWork::from_bytes(row.as_ref()).unwrap()
    else {
        panic!("the target row must leave the raw object to its upload")
    };
    assert!(location.same_object(&target));
    assert_eq!(upload_id, upload.upload_id);
}
