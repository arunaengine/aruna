//! Tests HeadObject lookups for current and specific versions, cached metadata and If-Match.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_blob::blob::BlobHandler;
use aruna_core::calls::ChildOutcome;
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE};
use aruna_core::structs::checksum::{HASH_BLAKE3, HASH_MD5};
use aruna_core::structs::execution::source_access::{ResolvedSourceAccess, SourceMetadata};
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use aruna_core::structs::execution::staging::{
    PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
};
use aruna_core::structs::storage::blob::BackendConfig;
use aruna_core::structs::storage::blob::BackendLocation;
use aruna_core::structs::storage::blob::{
    ArchiveKey, Backend, BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion,
    CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::multipart::MultipartObjectSummary;
use aruna_p2p::NetHandle;
use aruna_runner::driver::{DriverContext, drive};
use std::collections::HashMap;
use std::time::SystemTime;
use tempfile::tempdir;

fn location_with_hash() -> BackendLocation {
    let mut hashes = HashMap::new();
    hashes.insert(HASH_BLAKE3.to_string(), vec![2; 32]);
    hashes.insert(HASH_MD5.to_string(), vec![1; 16]);
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "mybucket".to_string(),
        backend_path: "hello.txt".to_string(),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_at: SystemTime::now(),
        created_by: Default::default(),
        staging: false,
        partial: false,
        blob_size: 5,
        hashes,
    }
}

fn found(version_id: Ulid) -> FoundVersion {
    FoundVersion {
        location: Some(location_with_hash()),
        version_id: Some(version_id),
        summary: Some(MultipartObjectSummary {
            checksum_type: MultipartChecksumType::Composite,
            part_count: 3,
            composite_hashes: HashMap::from([("md5".to_string(), vec![1])]),
        }),
        ..FoundVersion::default()
    }
}

fn looked_up(outcome: Result<FoundVersion, VersionLookupError>) -> IoResult {
    IoResult::Child(ChildOutcome::new(outcome))
}

fn head_operation(version_id: Option<Ulid>) -> HeadObjectOperation {
    HeadObjectOperation::new(HeadObjectInput {
        bucket: "mybucket".to_string(),
        key: "hello.txt".to_string(),
        version_id,
    })
}

#[test]
fn lookup_answers_head() {
    // The snapshot runs in a child; its finding is the answer.
    let version_id = Ulid::from_parts(4, 4);
    let mut operation = head_operation(None);
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let version = found(version_id);
    let location = version.location.clone();
    let Ok(Next::Done(result)) = operation.next(looked_up(Ok(version))) else {
        panic!("a plain version needs nothing after its lookup");
    };
    assert_eq!(result.version_id, Some(version_id));
    assert_eq!(result.resolved_version_id, Some(version_id));
    assert_eq!(result.checksum_type, MultipartChecksumType::Composite);
    assert_eq!(result.part_count, Some(3));
    assert_eq!(result.composite_hashes.get("md5"), Some(&vec![1]));
    assert_eq!(result.location, location);
}

#[test]
fn lookup_errors_map() {
    for (from, to) in [
        (VersionLookupError::NoSuchKey, HeadObjectError::NoSuchKey),
        (
            VersionLookupError::NoSuchVersion,
            HeadObjectError::NoSuchVersion,
        ),
        (
            VersionLookupError::DeleteMarker,
            HeadObjectError::DeleteMarker,
        ),
        (
            VersionLookupError::Failed,
            HeadObjectError::HeadObjectFailed,
        ),
    ] {
        let mut operation = head_operation(None);
        operation.first().unwrap();
        assert_eq!(operation.next(looked_up(Err(from))), Err(to));
    }
}

#[tokio::test]
async fn current_version_read() {
    let temp_handle = tempdir().unwrap();
    let temp_root = temp_handle.path().to_str().unwrap();
    let storage_handle = aruna_storage::storage::memory::MemoryStorage::open();
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::FileSystem,
            bucket_prefix: Some("aruna_".to_string()),
            max_bucket_size: Some(100000),
            multipart_bucket: Some("multipart".to_string()),
            root: temp_root.to_string(),
            service_config: HashMap::new(),
            timeouts: Default::default(),
        },
        storage_handle.clone(),
        net_handle.clone(),
    )
    .await
    .unwrap();

    let driver_ctx = DriverContext {
        storage_handle: storage_handle.clone(),
        net_handle: Some(net_handle),
        blob_handle: Some(blob_handle),
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };

    let location = location_with_hash();
    let version_id = Ulid::generate();
    let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = storage_handle
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await
    else {
        panic!("failed to start transaction");
    };

    let key = BlobHeadKey::new("mybucket", "hello.txt")
        .to_bytes()
        .unwrap();
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_HEAD_KEYSPACE,
            key: key.into(),
            value: CurrentVersionPointer::new(version_id)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: Some(txn_id),
        })
        .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new("mybucket", "hello.txt", version_id)
                .to_bytes()
                .unwrap()
                .into(),
            value: BlobVersion::materialized(
                location.get_blake3().unwrap().try_into().unwrap(),
                BackendRef::node_default(),
                EncodingClass::Raw,
                location.created_at,
                location.created_by,
                None,
            )
            .to_bytes()
            .unwrap()
            .into(),
            txn_id: Some(txn_id),
        })
        .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_LOCATIONS_KEYSPACE,
            key: BlobLocationKey::from_blake3(
                location.get_blake3().unwrap(),
                EncodingClass::Raw,
                location.backend.clone(),
            )
            .unwrap()
            .to_bytes()
            .into(),
            value: location.to_bytes().unwrap().into(),
            txn_id: Some(txn_id),
        })
        .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
        .await;

    let result = drive(
        HeadObjectOperation::new(HeadObjectInput {
            bucket: "mybucket".to_string(),
            key: "hello.txt".to_string(),
            version_id: None,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result.location, Some(location));
    assert!(result.source_metadata.is_none());
    assert!(result.last_refresh.is_none());
    assert_eq!(result.version_id, Some(version_id));
    assert_eq!(result.checksum_type, MultipartChecksumType::FullObject);
}

#[tokio::test]
async fn specific_version_read() {
    let temp_handle = tempdir().unwrap();
    let temp_root = temp_handle.path().to_str().unwrap();
    let storage_handle = aruna_storage::storage::memory::MemoryStorage::open();
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::FileSystem,
            bucket_prefix: Some("aruna_".to_string()),
            max_bucket_size: Some(100000),
            multipart_bucket: Some("multipart".to_string()),
            root: temp_root.to_string(),
            service_config: HashMap::new(),
            timeouts: Default::default(),
        },
        storage_handle.clone(),
        net_handle.clone(),
    )
    .await
    .unwrap();

    let driver_ctx = DriverContext {
        storage_handle: storage_handle.clone(),
        net_handle: Some(net_handle),
        blob_handle: Some(blob_handle),
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };

    let location = location_with_hash();
    let version_id = Ulid::generate();
    let metadata = BlobVersion::materialized(
        location.get_blake3().unwrap().try_into().unwrap(),
        BackendRef::node_default(),
        EncodingClass::Raw,
        SystemTime::now(),
        Default::default(),
        None,
    );

    let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = storage_handle
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await
    else {
        panic!("failed to start transaction");
    };

    let key = VersionKey::new("mybucket", "hello.txt", version_id)
        .to_bytes()
        .unwrap();
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: key.into(),
            value: metadata.to_bytes().unwrap().into(),
            txn_id: Some(txn_id),
        })
        .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_LOCATIONS_KEYSPACE,
            key: BlobLocationKey::from_blake3(
                location.get_blake3().unwrap(),
                EncodingClass::Raw,
                location.backend.clone(),
            )
            .unwrap()
            .to_bytes()
            .into(),
            value: location.to_bytes().unwrap().into(),
            txn_id: Some(txn_id),
        })
        .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
        .await;

    let result = drive(
        HeadObjectOperation::new(HeadObjectInput {
            bucket: "mybucket".to_string(),
            key: "hello.txt".to_string(),
            version_id: Some(version_id),
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result.location, Some(location));
    assert!(result.source_metadata.is_none());
    assert!(result.last_refresh.is_none());
    assert_eq!(result.version_id, Some(version_id));
    assert_eq!(result.checksum_type, MultipartChecksumType::FullObject);
}

#[test]
fn head_resolves_native() {
    let version_id = Ulid::generate();
    let relationship_id = Ulid::generate();
    let origin = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
    let cached_metadata = SourceMetadata {
        content_length: 11,
        content_type: Some("text/plain".to_string()),
        etag: Some("cached".to_string()),
        last_modified: Some(SystemTime::UNIX_EPOCH),
        source_version: None,
        digests: Default::default(),
    };
    let refreshed_metadata = SourceMetadata {
        content_length: 17,
        content_type: Some("application/octet-stream".to_string()),
        etag: Some("current".to_string()),
        last_modified: Some(SystemTime::UNIX_EPOCH),
        source_version: Some(version_id.to_string()),
        digests: Default::default(),
    };
    let source = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::ArunaNative,
            public_config: HashMap::from([(
                "relationship_id".to_string(),
                relationship_id.to_string(),
            )]),
            source_path: "source-bucket/folder/file.txt".to_string(),
            version_selector: Some(format!("version:{version_id}")),
            capabilities: Vec::new(),
            origin_node_id: Some(origin),
            namespace: None,
            root: None,
        },
        connector_id: None,
        mirrors: Vec::new(),
    };
    let mut operation = HeadObjectOperation::new(HeadObjectInput {
        bucket: "target-bucket".to_string(),
        key: "folder/file.txt".to_string(),
        version_id: Some(version_id),
    });
    operation.first().unwrap();
    let reference = FoundVersion {
        source_metadata: Some(cached_metadata),
        last_refresh: Some(SystemTime::UNIX_EPOCH),
        version_id: Some(version_id),
        source_binding: Some(source.clone()),
        native_reference: Some(source),
        ..FoundVersion::default()
    };
    assert!(matches!(
        operation.next(looked_up(Ok(reference))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::ArunaNative,
        config: HashMap::new(),
        path: "source-bucket/folder/file.txt".to_string(),
        version: Some(version_id.to_string()),
    };
    let resolved = SubOperationEvent::VersionAccessResolved {
        result: Box::new(Ok(access.clone())),
    };
    let turn = operation.next(IoResult::Event(Box::new(Event::SubOperation(resolved))));
    let head = Effect::staging(StagingSourceEffect::Head { access });
    assert_eq!(turn, Ok(Next::Call(head.into())));

    let answer = Event::staging(StagingSourceEvent::HeadResult {
        metadata: refreshed_metadata.clone(),
    });
    let Ok(Next::Done(result)) = operation.next(IoResult::Event(Box::new(answer))) else {
        panic!("the source's answer ends the head");
    };
    assert_eq!(result.source_metadata, Some(refreshed_metadata));
    assert!(result.last_refresh.is_some());
    assert_eq!(result.version_id, Some(version_id));
}

// Only a caller that asks for it is answered from a record without bytes; the source of a
// reference to another node is asked either way.
#[test]
fn record_describes_version() {
    use crate::connectors::resolver::NATIVE_SET_ID;
    let version_id = Ulid::from_parts(1, 1);
    let answer = |config: &str, records: bool| {
        let source = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: PortableSourceDescriptor {
                kind: SourceConnectorKind::ArunaNative,
                public_config: HashMap::from([(config.to_string(), version_id.to_string())]),
                source_path: "mybucket/hello.txt".to_string(),
                version_selector: Some(format!("version:{version_id}")),
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: None,
            mirrors: Vec::new(),
        };
        let record = FoundVersion {
            source_metadata: Some(SourceMetadata {
                content_length: 11,
                content_type: None,
                etag: None,
                last_modified: Some(SystemTime::UNIX_EPOCH),
                source_version: None,
                digests: Default::default(),
            }),
            metadata: HashMap::from([("lab".to_string(), "spire".to_string())]),
            version_id: Some(version_id),
            native_reference: Some(source),
            ..FoundVersion::default()
        };
        let mut head = head_operation(Some(version_id));
        if records {
            head = head.with_records();
        }
        head.first().unwrap();
        match head.next(looked_up(Ok(record))).unwrap() {
            Next::Done(head) => Some(head),
            _ => None,
        }
    };
    let head = answer(NATIVE_SET_ID, true).expect("the record answers");
    let source = head.source_metadata.unwrap();
    assert_eq!(source.content_length, 11);
    assert_eq!(source.last_modified, Some(SystemTime::UNIX_EPOCH));
    assert_eq!(head.metadata["lab"], "spire");
    assert!(answer(NATIVE_SET_ID, false).is_none());
    assert!(answer("relationship_id", true).is_none());
}

#[tokio::test]
async fn cached_metadata_returned() {
    let temp_handle = tempdir().unwrap();
    let temp_root = temp_handle.path().to_str().unwrap();
    let storage_handle = aruna_storage::storage::memory::MemoryStorage::open();
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::FileSystem,
            bucket_prefix: Some("aruna_".to_string()),
            max_bucket_size: Some(100000),
            multipart_bucket: Some("multipart".to_string()),
            root: temp_root.to_string(),
            service_config: HashMap::new(),
            timeouts: Default::default(),
        },
        storage_handle.clone(),
        net_handle.clone(),
    )
    .await
    .unwrap();

    let driver_ctx = DriverContext {
        storage_handle: storage_handle.clone(),
        net_handle: Some(net_handle),
        blob_handle: Some(blob_handle),
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };

    let version_id = Ulid::generate();
    let cached_metadata = SourceMetadata {
        content_length: 11,
        content_type: Some("text/plain".to_string()),
        etag: Some("etag-123".to_string()),
        last_modified: Some(SystemTime::UNIX_EPOCH),
        source_version: None,
        digests: Default::default(),
    };
    let last_refresh = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(17);
    let source = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::from([(
                "endpoint".to_string(),
                "https://example.org".to_string(),
            )]),
            source_path: "folder/file.txt".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(Ulid::generate()),
        mirrors: Vec::new(),
    };

    let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = storage_handle
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await
    else {
        panic!("failed to start transaction");
    };

    let key = BlobHeadKey::new("mybucket", "hello.txt")
        .to_bytes()
        .unwrap();
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_HEAD_KEYSPACE,
            key: key.into(),
            value: CurrentVersionPointer::new(version_id)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: Some(txn_id),
        })
        .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new("mybucket", "hello.txt", version_id)
                .to_bytes()
                .unwrap()
                .into(),
            value: BlobVersion::reference(
                source,
                cached_metadata.clone(),
                SystemTime::UNIX_EPOCH,
                Default::default(),
                last_refresh,
            )
            .to_bytes()
            .unwrap()
            .into(),
            txn_id: Some(txn_id),
        })
        .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
        .await;

    let result = drive(
        HeadObjectOperation::new(HeadObjectInput {
            bucket: "mybucket".to_string(),
            key: "hello.txt".to_string(),
            version_id: None,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert!(result.location.is_none());
    assert_eq!(result.source_metadata, Some(cached_metadata));
    assert_eq!(result.last_refresh, Some(last_refresh));
    assert_eq!(result.version_id, Some(version_id));
}

#[test]
fn if_match_heads() {
    // `If-Match` needs a live head: `*` matches any, a weak tag none, and a strong tag reads
    // the stored location, also of a version whose content is still pending.
    let when = SystemTime::UNIX_EPOCH;
    let by = aruna_core::user::id::UserId::default();
    let backend = BackendRef::node_default();
    let live =
        BlobVersion::materialized([2; 32], backend.clone(), EncodingClass::Raw, when, by, None);
    let archive = ArchiveKey::new(Ulid::from_parts(3, 3), backend);
    let pending = BlobVersion::pending(archive, when, by, None);
    let gone = BlobVersion::deleted(when, by);
    let strong = ObjectIfMatch::Strong(hex::encode([1u8; 16]));
    let reads = |answer: HeadMatch| match answer {
        HeadMatch::Read(IoCall::Read(reads)) => Some(reads[0].0),
        _ => None,
    };

    assert!(matches!(
        match_head(None, &ObjectIfMatch::Any),
        HeadMatch::Refused
    ));
    assert!(matches!(
        match_head(Some(&gone), &ObjectIfMatch::Any),
        HeadMatch::Refused
    ));
    assert!(matches!(
        match_head(Some(&gone), &strong),
        HeadMatch::Refused
    ));
    assert!(matches!(
        match_head(Some(&live), &ObjectIfMatch::Any),
        HeadMatch::Matched
    ));
    assert!(matches!(
        match_head(Some(&pending), &ObjectIfMatch::Any),
        HeadMatch::Matched
    ));
    for head in [&live, &pending] {
        assert!(matches!(
            match_head(Some(head), &ObjectIfMatch::Weak),
            HeadMatch::Refused
        ));
    }
    let live_read = reads(match_head(Some(&live), &strong));
    assert_eq!(live_read, Some(BLOB_LOCATIONS_KEYSPACE));
    let pending_read = reads(match_head(Some(&pending), &strong));
    assert_eq!(pending_read, Some(PENDING_LOCATION_KEYSPACE));

    let stored = Some(Value::from(location_with_hash().to_bytes().unwrap()));
    assert!(match_location(&strong, stored.clone()));
    let other = ObjectIfMatch::Strong("other".to_string());
    assert!(!match_location(&other, stored));
    assert!(!match_location(&strong, None));
}
