//! Tests GetObject range resolution, the reads of hidden, managed and linked versions and reference
//! drift successors.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::connectors::repository::source_connector_key;
use crate::s3::object::get::{
    AdvanceEnd, AdvanceReference, AdvanceStep, GetObjectError, GetObjectInput, GetObjectOperation,
    GetObjectResult, GetObjectState, HeldElsewhere, MAX_DRIFT_ATTEMPTS, MIN_ADVANCE_INTERVAL, Turn,
};
use crate::s3::usage::{RowChange, UsageCounterUpdate};
use crate::transfer::read::GetRoutedOperation;
use aruna_blob::blob::BlobHandler;
use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect, StagingSourceEffect, StorageEffect};
use aruna_core::egress::EgressPolicy;
use aruna_core::errors::{BlobError, ConversionError, StagingSourceError};
use aruna_core::events::SubOperationEvent;
use aruna_core::events::{BlobEvent, Event, StagingSourceEvent, StorageEvent};
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    BUCKET_ENCRYPTION_KEYSPACE, CONNECTOR_REFERENCE_KEYSPACE, REPLICATION_OBLIGATION_KEYSPACE,
    S3_BUCKET_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::checksum::Hasher;
use aruna_core::structs::checksum::{ChecksumAlgorithm, HASH_MD5, HASH_SHA256};
use aruna_core::structs::execution::source_access::{
    DigestOrigin, DigestScope, ResolvedSourceAccess, SourceDigest, SourceMetadata, SourceStats,
};
use aruna_core::structs::execution::source_connector::{SourceConnector, SourceConnectorKind};
use aruna_core::structs::execution::staging::{
    PortableSourceDescriptor, SourceMirror, StagingStrategy, VersionSourceBinding,
};
use aruna_core::structs::identity::auth::{PathRestriction, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    ArchiveKey, Backend, BackendConfig, BackendLocation, BackendRef, BlobHeadKey, BlobLocationKey,
    BlobVersion, BlobVersionState, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::encryption::BucketKeyError;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::multipart::MultipartChecksumType;
use aruna_core::structs::storage::object_read::ObjectRangeRequest;
use aruna_core::structs::storage::replication_queue::ReferenceAdvance;
use aruna_core::structs::storage::replication_queue::{LiveObligationRecord, MAX_AUTO_ADVANCES};
use aruna_core::structs::storage::usage::{UsageDelta, usage_group_key};
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage;
use axum::{Router, routing::get};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, SystemTime};
use tempfile::tempdir;
use tokio::net::TcpListener;
use ulid::Ulid;

/// The result that answers `event`, as the runner hands it to the read.
fn answer(event: Event) -> IoResult {
    match event {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => IoResult::Values(vec![value]),
        Event::Storage(StorageEvent::BatchReadResult { values }) => {
            IoResult::Values(values.into_iter().map(|(_, value)| value).collect())
        }
        Event::Storage(StorageEvent::IterResult {
            values,
            next_start_after,
        }) => IoResult::Page {
            rows: values,
            next: next_start_after,
        },
        Event::Storage(
            StorageEvent::WriteResult { .. }
            | StorageEvent::BatchWriteResult { .. }
            | StorageEvent::DeleteResult { .. }
            | StorageEvent::BatchDeleteResult { .. },
        ) => IoResult::Done,
        other => IoResult::Event(Box::new(other)),
    }
}

fn step<O: Operation>(operation: &mut O, event: Event) -> Result<Next<O::Output>, O::Error> {
    operation.next(answer(event))
}

/// The effect a step asks the adapter for.
fn asked<T: std::fmt::Debug, E: std::fmt::Debug>(turn: &Result<Next<T>, E>) -> &Effect {
    match turn {
        Ok(Next::Call(IoCall::Effect(effect))) => effect,
        other => panic!("expected an effect, got {other:?}"),
    }
}

/// The key space of the first row a step reads in the read snapshot.
fn read_space<T: std::fmt::Debug, E: std::fmt::Debug>(turn: &Result<Next<T>, E>) -> &str {
    match turn {
        Ok(Next::Call(IoCall::Read(reads))) => reads[0].0,
        other => panic!("expected a read, got {other:?}"),
    }
}

/// The rows a step writes.
fn written_rows<T: std::fmt::Debug, E: std::fmt::Debug>(
    turn: &Result<Next<T>, E>,
) -> &[(
    &'static str,
    aruna_core::types::Key,
    aruna_core::types::Value,
)] {
    match turn {
        Ok(Next::Call(IoCall::Write(writes))) => writes,
        other => panic!("expected a write, got {other:?}"),
    }
}

/// The result a step ends the read with.
fn served(turn: Turn) -> GetObjectResult {
    match turn {
        Ok(Next::Done(result)) => result,
        other => panic!("expected the read result, got {other:?}"),
    }
}

/// A restart delegates to a fresh child read in its own snapshot.
fn restarted(turn: &Turn, operation: &GetObjectOperation) -> bool {
    matches!(turn, Ok(Next::Call(IoCall::Child(_)))) && operation.state == GetObjectState::Restarted
}

fn test_node_id() -> aruna_core::id::NodeId {
    iroh::SecretKey::from_bytes(&[7; 32]).public()
}

async fn spawn_reference_server(body: &'static [u8]) -> String {
    let app = Router::new().route(
        "/folder/file.txt",
        get(move || async move { ([("content-type", "text/plain"), ("etag", "etag-123")], body) }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{}", addr)
}

// A version this node knows without its bytes must name the blob a routed
// read would fetch, not read as a corrupt local record.
#[test]
fn reports_missing_blob() {
    let blake3 = [9u8; 32];
    let version_id = Ulid::generate();
    let mut operation = GetObjectOperation::new(GetObjectInput {
        bucket: "bucket".to_string(),
        key: "file.txt".to_string(),
        version_id: Some(version_id),
        range: None,
        group_id: Ulid::generate(),
        user_identity: UserId::nil(RealmId::from_bytes([3u8; 32])),
        realm_id: RealmId::from_bytes([3u8; 32]),
        node_id: test_node_id(),
    });
    let version = BlobVersion::materialized(
        blake3,
        BackendRef::node_default(),
        EncodingClass::Raw,
        SystemTime::UNIX_EPOCH,
        operation.input.user_identity,
        None,
    )
    .with_metadata(HashMap::from([("k".to_string(), "v".to_string())]));
    operation.read_version(version_id, version, true).unwrap();

    let turn = step(
        &mut operation,
        Event::Storage(StorageEvent::ReadResult {
            key: Vec::<u8>::new().into(),
            value: None,
        }),
    );

    assert!(matches!(
        turn,
        Err(GetObjectError::BlobNotLocal {
            blake3: hash,
            version_id: Some(seen),
            ..
        }) if hash == blake3 && seen == version_id
    ));
}

#[test]
fn pending_content_refused() {
    let version_id = Ulid::generate();
    let mut operation = GetObjectOperation::new(GetObjectInput {
        bucket: "bucket".to_string(),
        key: "sealed.bin".to_string(),
        version_id: Some(version_id),
        range: None,
        group_id: Ulid::generate(),
        user_identity: UserId::nil(RealmId::from_bytes([3u8; 32])),
        realm_id: RealmId::from_bytes([3u8; 32]),
        node_id: test_node_id(),
    });
    let location = ArchiveKey::new(Ulid::generate(), BackendRef::node_default());
    let version = BlobVersion::pending(
        location,
        SystemTime::UNIX_EPOCH,
        operation.input.user_identity,
        None,
    );

    // Nothing is read for an archive whose content hash is unknown.
    let turn = operation.read_version(version_id, version, true);
    assert!(matches!(
        turn,
        Err(GetObjectError::ConversionError(ConversionError::BucketKey(
            BucketKeyError::Unsupported
        )))
    ));
}

#[test]
fn materialized_range_reads() {
    let mut operation = GetObjectOperation::new(GetObjectInput {
        bucket: "s3test".to_string(),
        key: "range.txt".to_string(),
        version_id: None,
        range: Some(ObjectRangeRequest::StartEnd { start: 2, end: 4 }),
        group_id: Ulid::generate(),
        user_identity: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
        realm_id: RealmId([0u8; 32]),
        node_id: test_node_id(),
    });
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "aruna_test".to_string(),
        backend_path: "s3test/range.txt".to_string(),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 10,
        hashes: HashMap::new(),
    };
    operation.location = Some(location.clone());

    operation.read_blob().unwrap();
    // The bucket has no encryption settings, so the plain copy is read without a lease.
    let turn = step(
        &mut operation,
        Event::Storage(StorageEvent::ReadResult {
            key: b"s3test".to_vec().into(),
            value: None,
        }),
    );

    assert!(
        matches!((asked(&turn)).as_blob(), Some(BlobEffect::ReadRange { location: emitted_location, range })
            if emitted_location == &location && range == &(2..5))
    );
}

#[test]
fn changed_file_refused() {
    // A linked file with other bytes than the version ends the read with an error, never with a
    // result that carries the version's ETag.
    for range in [
        None,
        Some(ObjectRangeRequest::StartEnd { start: 2, end: 4 }),
    ] {
        let mut operation = GetObjectOperation::new(GetObjectInput {
            bucket: "s3test".to_string(),
            key: "linked.txt".to_string(),
            version_id: None,
            range,
            group_id: Ulid::generate(),
            user_identity: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
            realm_id: RealmId([0u8; 32]),
            node_id: test_node_id(),
        });
        operation.location = Some(BackendLocation {
            backend: BackendRef::Group(Ulid::generate()),
            storage_class: None,
            root: "raw/".to_string(),
            storage_bucket: String::new(),
            backend_path: "linked.txt".to_string(),
            ulid: Ulid::generate(),
            format: StoredFormat::default(),
            created_by: Default::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 10,
            hashes: HashMap::from([(HASH_MD5.to_string(), vec![7u8; 16])]),
        });

        operation.read_blob().unwrap();
        let unencrypted = Event::Storage(StorageEvent::ReadResult {
            key: b"s3test".to_vec().into(),
            value: None,
        });
        let turn = step(&mut operation, unencrypted);
        assert!(matches!(
            asked(&turn).as_blob(),
            Some(BlobEffect::Read { .. } | BlobEffect::ReadRange { .. })
        ));
        let changed = Event::blob(BlobEvent::Error(BlobError::FileChanged));
        let turn = step(&mut operation, changed);
        assert!(matches!(turn, Err(GetObjectError::FileChanged)), "{turn:?}");
    }
}

// A copy on a backend the node no longer configures ends the read with that backend's name.
#[test]
fn missing_backend_named() {
    let mut operation = GetObjectOperation::new(GetObjectInput {
        bucket: "s3test".to_string(),
        key: "old.txt".to_string(),
        version_id: None,
        range: None,
        group_id: Ulid::generate(),
        user_identity: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
        realm_id: RealmId([0u8; 32]),
        node_id: test_node_id(),
    });
    operation.location = Some(BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/blobs".to_string(),
        storage_bucket: "aruna-1".to_string(),
        backend_path: "s3test/old.txt".to_string(),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 10,
        hashes: HashMap::new(),
    });
    operation.read_blob().unwrap();
    let unencrypted = || {
        Event::Storage(StorageEvent::ReadResult {
            key: b"s3test".to_vec().into(),
            value: None,
        })
    };
    step(&mut operation, unencrypted()).unwrap();
    let unknown = BlobError::UnknownBackend("node:default".to_string());
    let turn = step(&mut operation, Event::blob(BlobEvent::Error(unknown)));
    let error = turn.unwrap_err();
    let missing = GetObjectError::BackendMissing(BackendRef::node_default());
    assert_eq!(error, missing);
    assert!(error.to_string().contains("node:default"));

    // A storage that does not open the file may do so later, unlike an event out of order.
    operation.read_blob().unwrap();
    step(&mut operation, unencrypted()).unwrap();
    let closed = BlobError::ReadError("timed out".to_string());
    let turn = step(&mut operation, Event::blob(BlobEvent::Error(closed)));
    assert_eq!(turn.unwrap_err(), GetObjectError::GetObjectFailed);
}

#[test]
fn reference_range_reads() {
    let mut operation = GetObjectOperation::new(GetObjectInput {
        bucket: "s3test".to_string(),
        key: "range.txt".to_string(),
        version_id: None,
        range: Some(ObjectRangeRequest::Suffix { length: 4 }),
        group_id: Ulid::generate(),
        user_identity: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
        realm_id: RealmId([0u8; 32]),
        node_id: test_node_id(),
    });
    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::S3,
        config: HashMap::new(),
        path: "folder/file.txt".to_string(),
        version: None,
    };
    operation.reference_access = Some(access.clone());

    operation.read_reference().unwrap();
    // The bucket has no encryption settings, so the source is headed without a key check.
    let turn = step(
        &mut operation,
        Event::Storage(StorageEvent::ReadResult {
            key: b"s3test".to_vec().into(),
            value: None,
        }),
    );
    assert!(
        matches!((asked(&turn)).as_staging(), Some(StagingSourceEffect::Head { access: emitted_access })
            if emitted_access == &access)
    );

    let metadata = SourceMetadata {
        content_length: 10,
        content_type: Some("text/plain".to_string()),
        etag: Some("\"v1\"".to_string()),
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    // Baseline matches the live head, so this undrifted read serves directly, bound to it.
    operation.reference_cached = Some(metadata.clone());
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: metadata.clone(),
        }),
    );

    assert!(
        matches!((asked(&turn)).as_staging(), Some(StagingSourceEffect::Read {
            access: emitted_access,
            range,
            expected,
        })
            if emitted_access == &access && range == &Some(6..10)
                && expected.as_ref() == Some(&metadata))
    );

    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::ReadResult {
            metadata,
            stream: aruna_core::stream::BackendStream::new(stream::iter(vec![Ok::<
                _,
                std::io::Error,
            >(
                Bytes::from_static(b"ence"),
            )])),
        }),
    );
    let result = served(turn);
    let resolved_range = result.resolved_range.unwrap();
    assert_eq!(resolved_range.range, 6..10);
    assert_eq!(resolved_range.content_length, 4);
    assert_eq!(resolved_range.content_range, "bytes 6-9/10");
}

#[test]
fn range_drift_restarts() {
    let mut operation = GetObjectOperation::new(GetObjectInput {
        bucket: "s3test".to_string(),
        key: "range.txt".to_string(),
        version_id: None,
        range: Some(ObjectRangeRequest::StartEnd { start: 1, end: 3 }),
        group_id: Ulid::generate(),
        user_identity: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
        realm_id: RealmId([0u8; 32]),
        node_id: test_node_id(),
    });
    operation.source_metadata = Some(SourceMetadata {
        content_length: 10,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    });
    operation.resolved_range = Some(
        ObjectRangeRequest::StartEnd { start: 1, end: 3 }
            .resolve(10)
            .unwrap(),
    );
    operation.state = GetObjectState::ReadReferenceSource;

    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::ReadResult {
            metadata: SourceMetadata {
                content_length: 11,
                content_type: None,
                etag: None,
                last_modified: None,
                source_version: None,
                digests: Default::default(),
            },
            stream: aruna_core::stream::BackendStream::new(stream::iter(vec![Ok::<
                _,
                std::io::Error,
            >(
                Bytes::from_static(b"bad"),
            )])),
        }),
    );

    assert!(restarted(&turn, &operation));
    assert_eq!(operation.state, GetObjectState::Restarted);
}

#[tokio::test]
pub async fn test_get_object() {
    let temp_handle = tempdir().unwrap();
    let temp_root = temp_handle.path().to_str().unwrap();
    let storage_handle = storage::memory::MemoryStorage::open();
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::with_egress(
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
        EgressPolicy::loopback(),
    )
    .await
    .unwrap();
    let content = "Hello, World!";
    let hasher = Hasher::new_with_bytes(content.as_bytes());
    let hashes = hasher.finalize();
    let blake3_hash: [u8; 32] = hashes.blake3.into();

    let bucket = "s3test".to_string();
    let key = "test.txt".to_string();
    let blob_ulid = Ulid::generate();
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: temp_root.to_string(),
        storage_bucket: format!("aruna_{}", Ulid::generate()),
        backend_path: format!("{bucket}/{key}_{blob_ulid}"),
        ulid: blob_ulid,
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: SystemTime::now(),
        staging: false,
        partial: false,
        blob_size: content.len() as u64,
        hashes: hasher.to_map(),
    };

    // Write file + db entries
    std::fs::create_dir_all(
        Path::new(&location.get_full_path().unwrap())
            .parent()
            .unwrap(),
    )
    .unwrap();
    std::fs::write(location.get_full_path().unwrap(), content).unwrap();

    if let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = storage_handle
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await
    {
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: BLOB_LOCATIONS_KEYSPACE,
                key: BlobLocationKey::new(
                    blake3_hash,
                    EncodingClass::Raw,
                    location.backend.clone(),
                )
                .to_bytes()
                .into(),
                value: location.clone().to_bytes().unwrap().into(),
                txn_id: Some(txn_id),
            })
            .await;

        let version_id = Ulid::generate();
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: BLOB_HEAD_KEYSPACE,
                key: BlobHeadKey::new(&bucket, &key).to_bytes().unwrap().into(),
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
                key: VersionKey::new(&bucket, &key, version_id)
                    .to_bytes()
                    .unwrap()
                    .into(),
                value: BlobVersion::materialized(
                    blake3_hash,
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
            .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
            .await;
    } else {
        panic!("Failed to start transaction");
    }

    // Read file with operation
    let driver_ctx = DriverContext {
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
    };
    let operation = GetObjectOperation::new(GetObjectInput {
        bucket,
        key,
        version_id: None,
        range: None,
        group_id: Ulid::generate(),
        user_identity: Default::default(),
        realm_id: UserId::default().realm_id,
        node_id: test_node_id(),
    });

    let blob_result = drive(operation, &driver_ctx).await.unwrap();
    assert_eq!(
        blob_result.location.as_ref().unwrap().hashes,
        location.hashes
    );
    assert!(blob_result.source_metadata.is_none());
    assert!(blob_result.source_binding.is_none());
    assert!(blob_result.last_refresh.is_none());
    assert_eq!(
        blob_result.info.checksum_type,
        MultipartChecksumType::FullObject
    );
    let info = &blob_result.info;
    assert_eq!(info.size, content.len() as u64);
    assert_eq!(info.etag, location.hashes.get(HASH_MD5).map(hex::encode));
    assert_eq!(info.version_created_at, Some(location.created_at));
    assert_eq!(info.hashes, location.hashes);
    let mut blob_stream = blob_result.blob;
    let mut read_buffer = Vec::new();
    while let Some(Ok(bytes)) = blob_stream.next().await {
        read_buffer.extend_from_slice(&bytes);
    }
    assert_eq!(read_buffer, content.as_bytes());
}

#[tokio::test]
async fn routed_missing_blob() {
    let storage_handle = storage::memory::MemoryStorage::open();

    let bucket = "s3test".to_string();
    let key = "missing.txt".to_string();
    let version_id = Ulid::generate();
    let user_identity = UserId::nil(RealmId::from_bytes([3u8; 32]));

    if let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = storage_handle
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await
    {
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: BLOB_HEAD_KEYSPACE,
                key: BlobHeadKey::new(&bucket, &key).to_bytes().unwrap().into(),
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
                key: VersionKey::new(&bucket, &key, version_id)
                    .to_bytes()
                    .unwrap()
                    .into(),
                value: BlobVersion::materialized(
                    [5u8; 32],
                    BackendRef::node_default(),
                    EncodingClass::Raw,
                    SystemTime::UNIX_EPOCH,
                    user_identity,
                    None,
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
    } else {
        panic!("Failed to start transaction");
    }

    let driver_ctx = DriverContext {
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

    let read = drive(
        GetRoutedOperation::new(
            GetObjectInput {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: None,
                range: None,
                group_id: Ulid::generate(),
                user_identity,
                realm_id: user_identity.realm_id,
                node_id: test_node_id(),
            },
            None,
            None,
        ),
        &driver_ctx,
    )
    .await;
    assert!(matches!(read, Err(GetObjectError::GetObjectFailed)));

    let ranged = drive(
        GetRoutedOperation::new(
            GetObjectInput {
                bucket,
                key,
                version_id: None,
                range: Some(ObjectRangeRequest::StartEnd { start: 0, end: 1 }),
                group_id: Ulid::generate(),
                user_identity,
                realm_id: user_identity.realm_id,
                node_id: test_node_id(),
            },
            None,
            None,
        ),
        &driver_ctx,
    )
    .await;
    assert!(matches!(ranged, Err(GetObjectError::GetObjectFailed)));
}

#[tokio::test]
pub async fn hash_mismatch_rejected() {
    let temp_handle = tempdir().unwrap();
    let temp_root = temp_handle.path().to_str().unwrap();
    let storage_handle = storage::memory::MemoryStorage::open();
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::with_egress(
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
        EgressPolicy::loopback(),
    )
    .await
    .unwrap();
    let content = "Hello, World!";
    let tampered = "Hallo, World!";
    let hasher = Hasher::new_with_bytes(content.as_bytes());
    let hashes = hasher.finalize();
    let blake3_hash: [u8; 32] = hashes.blake3.into();

    let bucket = "s3test".to_string();
    let key = "test.txt".to_string();
    let blob_ulid = Ulid::generate();
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: temp_root.to_string(),
        storage_bucket: format!("aruna_{}", Ulid::generate()),
        backend_path: format!("{bucket}/{key}_{blob_ulid}"),
        ulid: blob_ulid,
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: SystemTime::now(),
        staging: false,
        partial: false,
        blob_size: content.len() as u64,
        hashes: hasher.to_map(),
    };

    std::fs::create_dir_all(
        Path::new(&location.get_full_path().unwrap())
            .parent()
            .unwrap(),
    )
    .unwrap();
    std::fs::write(location.get_full_path().unwrap(), tampered).unwrap();

    if let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = storage_handle
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await
    {
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: BLOB_LOCATIONS_KEYSPACE,
                key: BlobLocationKey::new(
                    blake3_hash,
                    EncodingClass::Raw,
                    location.backend.clone(),
                )
                .to_bytes()
                .into(),
                value: location.clone().to_bytes().unwrap().into(),
                txn_id: Some(txn_id),
            })
            .await;

        let version_id = Ulid::generate();
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: BLOB_HEAD_KEYSPACE,
                key: BlobHeadKey::new(&bucket, &key).to_bytes().unwrap().into(),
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
                key: VersionKey::new(&bucket, &key, version_id)
                    .to_bytes()
                    .unwrap()
                    .into(),
                value: BlobVersion::materialized(
                    blake3_hash,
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
            .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
            .await;
    } else {
        panic!("Failed to start transaction");
    }

    let driver_ctx = DriverContext {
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
    };
    let operation = GetObjectOperation::new(GetObjectInput {
        bucket,
        key,
        version_id: None,
        range: None,
        group_id: Ulid::generate(),
        user_identity: Default::default(),
        realm_id: UserId::default().realm_id,
        node_id: test_node_id(),
    });

    let mut blob_stream = drive(operation, &driver_ctx).await.unwrap().blob;
    let mut read_buffer = Vec::new();
    let mut read_error = None;
    while let Some(result) = blob_stream.next().await {
        match result {
            Ok(bytes) => read_buffer.extend_from_slice(&bytes),
            Err(err) => {
                read_error = Some(err.to_string());
                break;
            }
        }
    }

    assert_eq!(read_buffer, tampered.as_bytes());
    assert!(read_error.is_some());
    assert!(read_error.unwrap().contains("Integrity check failed"));
}

#[tokio::test]
async fn bound_connector_used() {
    let endpoint = spawn_reference_server(b"hello reference").await;
    let temp_handle = tempdir().unwrap();
    let temp_root = temp_handle.path().to_str().unwrap();
    let storage_handle = storage::memory::MemoryStorage::open();
    storage_handle.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::with_egress(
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
        EgressPolicy::loopback(),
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

    let bucket = "s3test".to_string();
    let key = "test.txt".to_string();
    let version_id = Ulid::generate();
    let connector_id = Ulid::generate();
    // The test source sends no Last-Modified, so the recorded observation has none either.
    let cached_metadata = SourceMetadata {
        content_length: 15,
        content_type: Some("text/plain".to_string()),
        etag: Some("etag-123".to_string()),
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    let source = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::from([("endpoint".to_string(), endpoint)]),
            source_path: "folder/file.txt".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(connector_id),
        mirrors: Vec::new(),
    };

    let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = storage_handle
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await
    else {
        panic!("Failed to start transaction");
    };

    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_HEAD_KEYSPACE,
            key: BlobHeadKey::new(&bucket, &key).to_bytes().unwrap().into(),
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
            key: VersionKey::new(&bucket, &key, version_id)
                .to_bytes()
                .unwrap()
                .into(),
            value: BlobVersion::reference(
                source,
                cached_metadata,
                SystemTime::UNIX_EPOCH,
                Default::default(),
                SystemTime::UNIX_EPOCH,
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
        GetObjectOperation::new(GetObjectInput {
            bucket,
            key,
            version_id: None,
            range: None,
            group_id: Ulid::generate(),
            user_identity: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
            realm_id: RealmId([0u8; 32]),
            node_id: test_node_id(),
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert!(result.location.is_none());
    assert_eq!(
        result
            .source_metadata
            .as_ref()
            .and_then(|m| m.content_type.clone()),
        Some("text/plain".to_string())
    );
    assert_eq!(
        result
            .source_binding
            .as_ref()
            .map(|binding| binding.strategy.clone()),
        Some(StagingStrategy::Reference)
    );
    assert!(result.last_refresh.is_some());
    let info = &result.info;
    assert_eq!(info.size, 15);
    assert_eq!(info.etag.as_deref(), Some("etag-123"));
    assert_eq!(info.version_created_at, None);
    assert!(info.hashes.is_empty());
    let mut stream = result.blob;
    let mut read_buffer = Vec::new();
    while let Some(Ok(bytes)) = stream.next().await {
        read_buffer.extend_from_slice(&bytes);
    }
    assert_eq!(read_buffer, b"hello reference");

    let Event::Storage(StorageEvent::ReadResult { value, .. }) = driver_ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new("s3test", "test.txt", version_id)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing version metadata");
    };
    let metadata = BlobVersion::from_bytes(value.unwrap().as_ref()).unwrap();
    let BlobVersionState::Reference {
        cached_metadata,
        last_refresh,
        ..
    } = metadata.state
    else {
        panic!("expected reference metadata");
    };
    assert_eq!(cached_metadata.content_type.as_deref(), Some("text/plain"));
    assert_eq!(last_refresh, SystemTime::UNIX_EPOCH);
}

// A drifted current-version read records a same-binding successor
// (spec REQ-S3-DATA-MODEL-001); the prior version stays immutable.
#[tokio::test]
async fn drift_creates_successor() {
    let endpoint = spawn_reference_server(b"hello reference").await;
    let temp_handle = tempdir().unwrap();
    let temp_root = temp_handle.path().to_str().unwrap();
    let storage_handle = storage::memory::MemoryStorage::open();
    storage_handle.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::with_egress(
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
        EgressPolicy::loopback(),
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
    let source = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::from([("endpoint".to_string(), endpoint)]),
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
        panic!("Failed to start transaction");
    };

    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_HEAD_KEYSPACE,
            key: BlobHeadKey::new("s3test", "refresh.txt")
                .to_bytes()
                .unwrap()
                .into(),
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
            key: VersionKey::new("s3test", "refresh.txt", version_id)
                .to_bytes()
                .unwrap()
                .into(),
            value: BlobVersion::reference(
                source,
                SourceMetadata {
                    content_length: 1,
                    content_type: Some("application/octet-stream".to_string()),
                    etag: Some("stale-etag".to_string()),
                    last_modified: None,
                    source_version: None,
                    digests: Default::default(),
                },
                SystemTime::UNIX_EPOCH,
                Default::default(),
                SystemTime::UNIX_EPOCH,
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

    let group_id = Ulid::generate();
    let result = drive(
        GetObjectOperation::new(GetObjectInput {
            bucket: "s3test".to_string(),
            key: "refresh.txt".to_string(),
            version_id: None,
            range: None,
            group_id,
            user_identity: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
            realm_id: RealmId([0u8; 32]),
            node_id: test_node_id(),
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    let mut stream = result.blob;
    assert!(result.last_refresh.is_some());
    assert_eq!(
        result
            .source_metadata
            .as_ref()
            .map(|metadata| metadata.content_length),
        Some(15)
    );
    assert_eq!(
        result
            .source_metadata
            .as_ref()
            .and_then(|metadata| metadata.content_type.as_deref()),
        Some("text/plain")
    );
    while let Some(Ok(_)) = stream.next().await {}

    // The head now points at a fresh successor, not the drifted version.
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = driver_ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: BLOB_HEAD_KEYSPACE,
            key: BlobHeadKey::new("s3test", "refresh.txt")
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing head pointer");
    };
    let successor_id = CurrentVersionPointer::from_bytes(value.unwrap().as_ref())
        .unwrap()
        .version_id;
    assert_ne!(
        successor_id, version_id,
        "a successor must have been created"
    );

    let successor = read_reference_version(&driver_ctx, successor_id).await;
    assert_eq!(successor.content_length, 15);
    assert_eq!(successor.etag.as_deref(), Some("etag-123"));
    assert_eq!(successor.content_type.as_deref(), Some("text/plain"));

    // The superseded version is untouched: successors, never mutation.
    let original = read_reference_version(&driver_ctx, version_id).await;
    assert_eq!(original.content_length, 1);
    assert_eq!(original.etag.as_deref(), Some("stale-etag"));

    // Both versions stay stored, so the successor is charged its full size.
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = driver_ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: aruna_core::keyspaces::USAGE_STATS_KEYSPACE,
            key: usage_group_key(group_id).into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing usage counters");
    };
    let counters =
        aruna_core::structs::storage::usage::UsageCounters::from_bytes(value.unwrap().as_ref())
            .unwrap();
    assert_eq!(counters.referenced_bytes, 15);

    // The successor's obligation is committed with it, so replication and
    // the repair scanner can both find it.
    let Event::Storage(StorageEvent::IterResult { values, .. }) = driver_ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: REPLICATION_OBLIGATION_KEYSPACE,
            prefix: None,
            start: None,
            limit: 16,
            txn_id: None,
        })
        .await
    else {
        panic!("missing obligation listing");
    };
    let obligations: Vec<_> = values
        .iter()
        .map(|(_, value)| LiveObligationRecord::from_bytes(value.as_ref()).unwrap())
        .collect();
    assert_eq!(obligations.len(), 1);
    assert_eq!(obligations[0].version_id, successor_id);
    assert_eq!(obligations[0].bucket, "s3test");
}

fn observation(content_length: u64) -> SourceMetadata {
    aruna_test_harness::staging::sized_source(
        content_length,
        Some(format!("etag-{content_length}")),
    )
}

fn reference_source() -> VersionSourceBinding {
    VersionSourceBinding {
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
        connector_id: Some(Ulid::from_parts(3, 3)),
        mirrors: Vec::new(),
    }
}

/// A current-version read whose head observation already drifted.
fn drifted_operation() -> GetObjectOperation {
    let mut operation = GetObjectOperation::new(GetObjectInput {
        bucket: "s3test".to_string(),
        key: "range.txt".to_string(),
        version_id: None,
        range: None,
        group_id: Ulid::generate(),
        user_identity: UserId::local(Ulid::from_parts(2, 2), RealmId([0u8; 32])),
        realm_id: RealmId([0u8; 32]),
        node_id: test_node_id(),
    });
    let version = BlobVersion::reference(
        reference_source(),
        observation(4),
        SystemTime::UNIX_EPOCH,
        UserId::local(Ulid::from_parts(1, 1), RealmId([0u8; 32])),
        SystemTime::UNIX_EPOCH,
    )
    .with_metadata(HashMap::from([(
        "label".to_string(),
        "preserved".to_string(),
    )]));
    let _ = operation.read_version(Ulid::generate(), version, false);
    operation.advance_observation = Some(observation(9));
    operation.reference_access = Some(ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Http,
        config: HashMap::new(),
        path: "folder/file.txt".to_string(),
        version: None,
    });
    operation
}

fn head_read(value: Ulid) -> Event {
    let key = BlobHeadKey::new("s3test", "range.txt")
        .to_bytes()
        .unwrap()
        .into();
    let pointer = Some(CurrentVersionPointer::new(value).to_bytes().unwrap().into());
    Event::Storage(StorageEvent::BatchReadResult {
        values: vec![(key, pointer), (Vec::new().into(), None)],
    })
}

/// The stored current reference the advance transaction rereads.
fn current_version(created_at: SystemTime, advance_count: u16) -> Event {
    let version = BlobVersion::reference(
        reference_source(),
        observation(4),
        created_at,
        UserId::local(Ulid::from_parts(1, 1), RealmId([0u8; 32])),
        created_at,
    )
    .with_metadata(HashMap::from([(
        "label".to_string(),
        "preserved".to_string(),
    )]))
    .with_advance_count(advance_count);
    Event::Storage(StorageEvent::ReadResult {
        key: b"version".to_vec().into(),
        value: Some(version.to_bytes().unwrap().into()),
    })
}

fn bucket_read(
    bucket: Option<aruna_core::types::Value>,
    fence: Option<aruna_core::types::Value>,
) -> Event {
    Event::Storage(StorageEvent::BatchReadResult {
        values: vec![
            (b"s3test".to_vec().into(), bucket),
            (b"fence".to_vec().into(), fence),
        ],
    })
}

/// Drives the advance of a drifted read through the bucket and the head CAS up to the version
/// reread.
fn advance_to_reread(operation: &mut GetObjectOperation, headed: Ulid) -> AdvanceReference {
    operation.resolved_version_id = Some(headed);
    let mut advance = operation.advance().unwrap();
    assert_eq!(read_space(&advance.first()), S3_BUCKET_KEYSPACE);
    step(&mut advance, bucket_read(None, None)).unwrap();
    let turn = step(&mut advance, head_read(headed));
    assert_eq!(read_space(&turn), BLOB_VERSIONS_KEYSPACE);
    assert_eq!(advance.step, AdvanceStep::ReadVersion);
    advance
}

fn written_successor(turn: &Result<Next<AdvanceEnd>, GetObjectError>) -> BlobVersion {
    let writes = written_rows(turn);
    BlobVersion::from_bytes(writes[0].2.as_ref()).unwrap()
}

fn source_read(metadata: SourceMetadata) -> Event {
    Event::staging(StagingSourceEvent::ReadResult {
        metadata,
        stream: aruna_core::stream::BackendStream::new(stream::iter(vec![
            Ok::<_, std::io::Error>(Bytes::from_static(b"body")),
        ])),
    })
}

// A distributed bucket records source changes only through the coordinated refresh, so a
// drifted read there writes nothing, queues a refresh and fails.
#[test]
fn bound_never_advances() {
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::distribution::DistributionBinding;
    use aruna_core::structs::storage::format::Compression;

    let mut operation = drifted_operation();
    let mut advance = operation.advance().unwrap();
    advance.first().unwrap();
    let bucket = BucketInfo {
        group_id: Ulid::from_bytes([2; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: Some(DistributionBinding {
            set_id: Ulid::from_bytes([5; 16]),
            member_id: Ulid::from_bytes([6; 16]),
            incarnation: 1,
            revision: Default::default(),
        }),
    };
    let turn = step(
        &mut advance,
        bucket_read(Some(bucket.to_bytes().unwrap().into()), None),
    );
    assert!(matches!(turn, Ok(Next::Done(AdvanceEnd::Distributed))));

    operation.state = GetObjectState::AdvanceReference;
    let ended = IoResult::Child(ChildOutcome::new(Ok::<_, GetObjectError>(
        AdvanceEnd::Distributed,
    )));
    let turn = operation.next(ended);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.state, GetObjectState::QueueChangedRefresh);
    let turn = step(
        &mut operation,
        Event::SubOperation(SubOperationEvent::RefreshQueued { result: Ok(()) }),
    );
    assert_eq!(turn.err(), Some(GetObjectError::ReferenceSourceChanged));
}

// A permanent purge holding writes on the key blocks a read from minting a successor.
#[test]
fn purge_blocks_advance() {
    use aruna_core::keyspaces::PURGE_FENCE_KEYSPACE;
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::storage::storage_purge::{StoragePurgeFence, StoragePurgeScope};

    let fence = |scope| {
        StoragePurgeFence {
            job_id: JobId::from_bytes([1; 16]),
            scope,
        }
        .to_bytes()
        .unwrap()
        .into()
    };
    let operation = drifted_operation();
    let mut advance = operation.advance().unwrap();
    let Ok(Next::Call(IoCall::Read(reads))) = advance.first() else {
        panic!("expected bucket and purge fence reads");
    };
    assert_eq!(reads[0].0, S3_BUCKET_KEYSPACE);
    assert_eq!(reads[1].0, PURGE_FENCE_KEYSPACE);
    let held = fence(StoragePurgeScope::File {
        bucket: "s3test".to_string(),
        key: "range.txt".to_string(),
    });
    assert_eq!(
        step(&mut advance, bucket_read(None, Some(held))).err(),
        Some(GetObjectError::ReferenceSourceChanged)
    );

    // A purge fence on another key still lets this key advance.
    let mut advance = operation.advance().unwrap();
    advance.first().unwrap();
    let other = fence(StoragePurgeScope::File {
        bucket: "s3test".to_string(),
        key: "other.txt".to_string(),
    });
    let turn = step(&mut advance, bucket_read(None, Some(other)));
    assert_eq!(read_space(&turn), BLOB_HEAD_KEYSPACE);
}

// An in-place source edit finished before a slow read advances conflicts so the edit survives;
// a promoted mirror without a source edit still advances cleanly.
#[test]
fn source_edit_conflicts() {
    let mut operation = drifted_operation();
    operation.stamp(millis(SystemTime::UNIX_EPOCH + MIN_ADVANCE_INTERVAL));
    let mut advance = advance_to_reread(&mut operation, Ulid::generate());
    let mut edited = reference_source();
    let mut mirror = edited.descriptor.clone();
    mirror.source_path = "mirror/file.txt".to_string();
    edited.mirrors.push(SourceMirror {
        descriptor: mirror,
        connector_id: Some(Ulid::from_parts(9, 9)),
    });
    let version = BlobVersion::reference(
        edited,
        observation(4),
        SystemTime::UNIX_EPOCH,
        UserId::local(Ulid::from_parts(1, 1), RealmId([0u8; 32])),
        SystemTime::UNIX_EPOCH,
    );
    let event = Event::Storage(StorageEvent::ReadResult {
        key: b"version".to_vec().into(),
        value: Some(version.to_bytes().unwrap().into()),
    });
    assert!(matches!(
        step(&mut advance, event),
        Ok(Next::Done(AdvanceEnd::Conflict))
    ));

    // A mirror that drifted without an edit still writes its promoted binding.
    let mut operation = mirrored_operation(observation(4));
    let stored = operation.source_binding.clone().unwrap();
    operation.source_binding = stored.promoted(1);
    operation.advance_observation = Some(observation(12));
    operation.stamp(millis(SystemTime::UNIX_EPOCH + MIN_ADVANCE_INTERVAL));
    let mut advance = advance_to_reread(&mut operation, Ulid::generate());
    let version = BlobVersion::reference(
        stored,
        observation(4),
        SystemTime::UNIX_EPOCH,
        UserId::local(Ulid::from_parts(1, 1), RealmId([0u8; 32])),
        SystemTime::UNIX_EPOCH,
    );
    let event = Event::Storage(StorageEvent::ReadResult {
        key: b"version".to_vec().into(),
        value: Some(version.to_bytes().unwrap().into()),
    });
    let turn = step(&mut advance, event);
    let successor = written_successor(&turn);
    assert_eq!(
        successor.source_binding().unwrap().descriptor.source_path,
        "mirror/file.txt"
    );
}

// CAS: only the reader whose head still matches may write the successor;
// a concurrent winner makes this read restart.
#[test]
fn advance_conflict_restarts() {
    let mut operation = drifted_operation();
    operation.resolved_version_id = Some(Ulid::generate());
    let mut advance = operation.advance().unwrap();
    advance.first().unwrap();
    step(&mut advance, bucket_read(None, None)).unwrap();

    // The head already names a different (winning) successor.
    let turn = step(&mut advance, head_read(Ulid::generate()));
    assert!(matches!(turn, Ok(Next::Done(AdvanceEnd::Conflict))));

    // A lost conflict at commit restarts the same way.
    for ended in [
        Ok(AdvanceEnd::Conflict),
        Err(GetObjectError::StorageError(
            aruna_core::errors::StorageError::TransactionConflict,
        )),
    ] {
        let mut operation = drifted_operation();
        operation.state = GetObjectState::AdvanceReference;
        let turn = operation.next(IoResult::Child(ChildOutcome::new(ended)));
        assert!(restarted(&turn, &operation));
    }
}

// The successor's replication obligation must be committed with it, or peers
// never learn of it and the repair scanner cannot discover it.
#[test]
fn advance_writes_obligation() {
    let restrictions = vec![PathRestriction {
        pattern: "/realm/g/group/data/node/s3test/range.txt".to_string(),
        permission: Permission::READ,
    }];
    let mut operation = drifted_operation().with_restrictions(Some(restrictions));
    operation.stamp(millis(SystemTime::UNIX_EPOCH + MIN_ADVANCE_INTERVAL));
    let creator = operation.reference_creator.unwrap();
    let reader_auth = operation.auth_context();
    let headed = Ulid::generate();
    let mut advance = advance_to_reread(&mut operation, headed);

    let turn = step(&mut advance, current_version(SystemTime::UNIX_EPOCH, 0));

    let writes = written_rows(&turn);
    let [
        (_, _, version_value),
        (_, _, head_value),
        (key_space, _, obligation_value),
        (reference_space, ..),
    ] = writes
    else {
        panic!("expected version, head, obligation and reference writes, got {writes:?}")
    };
    assert_eq!(*reference_space, CONNECTOR_REFERENCE_KEYSPACE);
    let successor = BlobVersion::from_bytes(version_value.as_ref()).unwrap();
    assert_eq!(successor.created_by, creator);
    assert_ne!(successor.created_by, operation.input.user_identity);
    assert_eq!(successor.metadata, operation.metadata);
    let next_pointer = CurrentVersionPointer::from_bytes(head_value.as_ref()).unwrap();
    assert_eq!(*key_space, REPLICATION_OBLIGATION_KEYSPACE);
    let record = LiveObligationRecord::from_bytes(obligation_value.as_ref()).unwrap();
    assert_eq!(Some(record.version_id), advance.advanced.map(|(id, _)| id));
    assert_ne!(record.version_id, headed);
    assert_eq!(next_pointer.version_id, record.version_id);
    assert_eq!(next_pointer.generation, 2);
    assert_eq!(record.local_node_id, test_node_id());
    assert!(!record.delete_marker);
    assert_eq!(record.auth_context, reader_auth);
    assert_eq!(
        record.reference_advance,
        Some(ReferenceAdvance {
            generation: next_pointer.generation,
            predecessor: headed,
        })
    );
}

// The cooldown is measured against the current version's immutable
// `created_at`, and the exact interval is already old enough to advance.
#[test]
fn advance_at_boundary() {
    let created_at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let mut operation = drifted_operation();
    operation.stamp(millis(created_at + MIN_ADVANCE_INTERVAL));
    let mut advance = advance_to_reread(&mut operation, Ulid::generate());

    let turn = step(&mut advance, current_version(created_at, 7));

    let successor = written_successor(&turn);
    assert_eq!(successor.created_at, created_at + MIN_ADVANCE_INTERVAL);
    assert_eq!(successor.advance_count(), Some(8));
}

// One second inside the cooldown fails closed instead of minting another durable successor.
#[test]
fn advance_rejects_early() {
    let created_at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let mut operation = drifted_operation();
    operation.stamp(millis(
        created_at + MIN_ADVANCE_INTERVAL - Duration::from_secs(1),
    ));
    let mut advance = advance_to_reread(&mut operation, Ulid::generate());

    let turn = step(&mut advance, current_version(created_at, 0));

    assert_eq!(turn.err(), Some(GetObjectError::ReferenceSourceChanged));
}

// A backwards clock must not grant an unbounded advance budget.
#[test]
fn advance_rejects_rollback() {
    let created_at = SystemTime::UNIX_EPOCH + Duration::from_secs(10_000);
    let mut operation = drifted_operation();
    operation.stamp(millis(created_at - Duration::from_secs(3_600)));
    let mut advance = advance_to_reread(&mut operation, Ulid::generate());

    let turn = step(&mut advance, current_version(created_at, 0));

    assert_eq!(turn.err(), Some(GetObjectError::ReferenceSourceChanged));
}

// Count 99 may still mint the hundredth successor.
#[test]
fn advance_at_cap() {
    let created_at = SystemTime::UNIX_EPOCH;
    let mut operation = drifted_operation();
    operation.stamp(millis(created_at + MIN_ADVANCE_INTERVAL));
    let mut advance = advance_to_reread(&mut operation, Ulid::generate());

    let turn = step(
        &mut advance,
        current_version(created_at, MAX_AUTO_ADVANCES - 1),
    );

    assert_eq!(
        written_successor(&turn).advance_count(),
        Some(MAX_AUTO_ADVANCES)
    );
}

// At the cap the read fails immediately with its own variant: no retry of the
// per-request drift attempts, and the cooldown is never consulted.
#[test]
fn advance_rejects_exhausted() {
    let created_at = SystemTime::UNIX_EPOCH;
    let mut operation = drifted_operation();
    operation.stamp(millis(created_at + Duration::from_secs(86_400)));
    let mut advance = advance_to_reread(&mut operation, Ulid::generate());
    let attempts = operation.drift_attempts;

    let turn = step(&mut advance, current_version(created_at, MAX_AUTO_ADVANCES));

    assert_eq!(turn.err(), Some(GetObjectError::ReferenceAdvanceExhausted));
    // The read reports the advance's own error.
    operation.state = GetObjectState::AdvanceReference;
    let failed = Err::<AdvanceEnd, _>(GetObjectError::ReferenceAdvanceExhausted);
    let turn = operation.next(IoResult::Child(ChildOutcome::new(failed)));
    assert_eq!(operation.drift_attempts, attempts);
    assert_eq!(turn.err(), Some(GetObjectError::ReferenceAdvanceExhausted));
}

// A committed successor is enqueued for live replication before its bytes
// are served, the same way the normal write path enqueues after its commit.
#[test]
fn commit_queues_replication() {
    let mut operation = drifted_operation();
    operation.state = GetObjectState::AdvanceReference;
    let committed = AdvanceEnd::Committed {
        version_id: Ulid::generate(),
        advance: ReferenceAdvance {
            generation: 2,
            predecessor: Ulid::generate(),
        },
    };

    let ended = IoResult::Child(ChildOutcome::new(Ok::<_, GetObjectError>(committed)));
    let turn = operation.next(ended);

    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.state, GetObjectState::QueueSuccessorReplication);

    // A failed enqueue leaves the durable obligation for repair and serves.
    let turn = step(
        &mut operation,
        Event::SubOperation(SubOperationEvent::LiveReplicationQueued {
            result: Err("queue unavailable".to_string()),
        }),
    );

    assert!(matches!(
        (asked(&turn)).as_staging(),
        Some(StagingSourceEffect::Read { .. })
    ));
}

// The superseded version stays stored and stays charged, so the successor
// adds its own full size rather than the size difference.
#[test]
fn successor_charges_size() {
    let mut operation = drifted_operation();
    operation.reference_cached = Some(observation(4));
    let mut advance = operation.advance().unwrap();
    advance.step = AdvanceStep::WriteSuccessor;
    advance.advanced = Some((
        Ulid::generate(),
        ReferenceAdvance {
            generation: 2,
            predecessor: Ulid::generate(),
        },
    ));

    let turn = advance.next(IoResult::Done);

    assert_eq!(advance.step, AdvanceStep::UpdateUsage);
    let Ok(Next::Call(IoCall::AddUsage { deltas, .. })) = turn else {
        panic!("expected the usage update, got {turn:?}")
    };
    let group_key = usage_group_key(operation.input.group_id);
    let (_, delta) = (deltas.iter())
        .find(|(key, _)| key.as_ref() == group_key.as_slice())
        .expect("the group is charged");
    assert_eq!(delta.referenced_bytes, 9);
    let mut expected = UsageCounterUpdate::for_group(
        operation.input.group_id,
        UsageDelta {
            referenced_bytes: 9,
            ..Default::default()
        },
    )
    .in_bucket(&operation.input.bucket, RowChange::AddedVersion);
    // The successor id is given here, so the advance's first mint is the markers' generation.
    let _ = expected.start_calls(aruna_core::id_mint::IdMint::default().mint(0));
    assert_eq!(advance.usage, Some(expected));
}

#[test]
fn drift_limit_fails() {
    let mut operation = drifted_operation();
    operation.drift_attempts = MAX_DRIFT_ATTEMPTS;
    operation.state = GetObjectState::HeadReferenceSource;

    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: observation(9),
        }),
    );

    assert_eq!(turn.err(), Some(GetObjectError::ReferenceSourceChanged));
}

// The source can drift again between the head and the read; those bytes must
// never be served under the VersionId that promised the head observation.
#[test]
fn read_drift_restarts() {
    let mut operation = drifted_operation();
    let headed = observation(9);
    let mut read = headed.clone();
    read.etag = Some("changed-etag".to_string());
    operation.advance_observation = None;
    operation.source_metadata = Some(headed);
    operation.state = GetObjectState::ReadReferenceSource;

    let turn = step(&mut operation, source_read(read));

    assert!(restarted(&turn, &operation));
    assert_eq!(operation.state, GetObjectState::Restarted);
    assert!(operation.advance_observation.is_none());
    assert_eq!(operation.drift_attempts, 1);

    // Exhausted drift budget fails with ReferenceSourceChanged instead of recursing unboundedly.
    let mut exhausted = drifted_operation();
    let headed = observation(9);
    let mut changed = headed.clone();
    changed.etag = Some("changed-etag".to_string());
    exhausted.drift_attempts = MAX_DRIFT_ATTEMPTS;
    exhausted.advance_observation = None;
    exhausted.source_metadata = Some(headed);
    exhausted.state = GetObjectState::ReadReferenceSource;
    assert_eq!(
        step(&mut exhausted, source_read(changed)).err(),
        Some(GetObjectError::ReferenceSourceChanged)
    );
}

#[test]
fn historical_read_fails() {
    let mut operation = drifted_operation();
    let headed = observation(9);
    let mut read = headed.clone();
    read.etag = Some("changed-etag".to_string());
    operation.advance_observation = None;
    operation.reference_explicit = true;
    operation.source_metadata = Some(headed);
    operation.state = GetObjectState::ReadReferenceSource;

    let turn = step(&mut operation, source_read(read));

    assert_eq!(
        turn.err(),
        Some(GetObjectError::HistoricalReferenceUnavailable)
    );
}

/// A version observation whose digest is a recorded sha256 of `digest`.
fn digested(content_length: u64, digest: u8) -> SourceMetadata {
    let mut metadata = observation(content_length);
    metadata.digests.insert(
        ChecksumAlgorithm::Sha256,
        SourceDigest {
            digest: vec![digest; 32],
            scope: DigestScope::FullObject,
            origin: DigestOrigin::Manifest,
        },
    );
    metadata
}

fn spooled(sha256: u8) -> Event {
    Event::blob(BlobEvent::LocalSpooled {
        hashes: HashMap::from([(HASH_SHA256.to_string(), vec![sha256; 32])]),
        size: 9,
        blob: aruna_core::stream::BackendStream::new(stream::iter(vec![Ok::<_, std::io::Error>(
            Bytes::from_static(b"body"),
        )])),
    })
}

fn source_head(metadata: SourceMetadata) -> Event {
    Event::staging(StagingSourceEvent::HeadResult { metadata })
}

// An unknown observation is checked against the version's recorded digests on the whole spooled
// bytes before anything is served, and the result keeps those digests.
#[test]
fn unknown_keeps_digests() {
    let mut operation = drifted_operation();
    let stored = digested(9, 7);
    let mut fresh = observation(9);
    fresh.etag = None;
    operation.reference_cached = Some(stored.clone());
    operation.state = GetObjectState::HeadReferenceSource;

    let turn = step(&mut operation, source_head(fresh.clone()));
    assert!(matches!(
        (asked(&turn)).as_staging(),
        Some(StagingSourceEffect::Read { expected: None, .. })
    ));
    let turn = step(&mut operation, source_read(fresh));
    assert!(matches!(
        (asked(&turn)).as_blob(),
        Some(BlobEffect::SpoolLocal {
            size: 9,
            range: None,
            ..
        })
    ));

    let result = served(step(&mut operation, spooled(7)));
    assert_eq!(result.source_metadata.unwrap().digests, stored.digests);
    assert_eq!(result.last_refresh, None);
}

// A changed time or ETag of the same length is decided by the recorded digests: matching bytes
// are served, without recording a successor.
#[test]
fn drift_digest_decides() {
    let mut operation = drifted_operation();
    let stored = digested(9, 7);
    let mut fresh = observation(9);
    fresh.etag = Some("etag-new".to_string());
    operation.reference_cached = Some(stored.clone());
    operation.state = GetObjectState::HeadReferenceSource;

    let turn = step(&mut operation, source_head(fresh.clone()));
    assert!(matches!(
        (asked(&turn)).as_staging(),
        Some(StagingSourceEffect::Read { .. })
    ));
    step(&mut operation, source_read(fresh)).unwrap();

    let result = served(step(&mut operation, spooled(7)));
    assert_eq!(result.source_metadata.unwrap().digests, stored.digests);

    // A different length can never match the digests, so it fails without a read.
    let mut operation = drifted_operation();
    operation.reference_cached = Some(digested(9, 7));
    operation.state = GetObjectState::HeadReferenceSource;
    let turn = step(&mut operation, source_head(observation(10)));
    assert_eq!(turn.err(), Some(GetObjectError::ReferenceChecksumMismatch));
}

// Bytes that miss the recorded digests are never served: the spool stream is dropped, the read
// fails.
#[test]
fn pinned_unknown_verified() {
    let mut operation = drifted_operation();
    let mut stored = digested(9, 7);
    stored.etag = None;
    operation.reference_cached = Some(stored);
    operation.reference_explicit = true;
    operation.state = GetObjectState::HeadReferenceSource;

    step(&mut operation, source_head(observation(9))).unwrap();
    step(&mut operation, source_read(observation(9))).unwrap();
    let turn = step(&mut operation, spooled(8));

    assert_eq!(turn.err(), Some(GetObjectError::ReferenceChecksumMismatch));
}

// Equal length and a second-rounded date call changed bytes the same, so a pin without a strong
// ETag is checked against its digests even when the observation compares as the same.
#[test]
fn same_still_verified() {
    let mut operation = drifted_operation();
    let mut stored = digested(9, 7);
    stored.etag = None;
    stored.last_modified = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(5));
    operation.reference_cached = Some(stored.clone());
    operation.state = GetObjectState::HeadReferenceSource;

    let turn = step(&mut operation, source_head(stored.clone()));
    assert!(matches!(
        (asked(&turn)).as_staging(),
        Some(StagingSourceEffect::Read { expected: None, .. })
    ));
    let turn = step(&mut operation, source_read(stored));
    assert!(matches!(
        (asked(&turn)).as_blob(),
        Some(BlobEffect::SpoolLocal { .. })
    ));
}

// A spool that does not fit the node's spool budget fails the read as retryable.
#[test]
fn spool_budget_refused() {
    let mut operation = drifted_operation();
    let mut stored = digested(9, 7);
    stored.etag = None;
    operation.reference_cached = Some(stored.clone());
    operation.state = GetObjectState::HeadReferenceSource;
    step(&mut operation, source_head(stored.clone())).unwrap();
    let turn = step(&mut operation, source_read(stored));
    assert!(matches!(
        (asked(&turn)).as_blob(),
        Some(BlobEffect::SpoolLocal { size: 9, .. })
    ));

    let turn = step(
        &mut operation,
        Event::blob(BlobEvent::Error(BlobError::SpoolBudgetExhausted {
            limit: 1,
        })),
    );

    assert_eq!(turn.err(), Some(GetObjectError::SpoolBudgetExhausted));
}

// A spool larger than the whole budget fails the read for good, naming the limit.
#[test]
fn oversized_spool_refused() {
    let mut operation = drifted_operation();
    let mut stored = digested(9, 7);
    stored.etag = None;
    operation.reference_cached = Some(stored.clone());
    operation.state = GetObjectState::HeadReferenceSource;
    step(&mut operation, source_head(stored.clone())).unwrap();
    step(&mut operation, source_read(stored)).unwrap();

    let turn = step(
        &mut operation,
        Event::blob(BlobEvent::Error(BlobError::SpoolTooLarge { limit: 4 })),
    );

    assert_eq!(
        turn.err(),
        Some(GetObjectError::ReferenceTooLarge { limit: 4 })
    );
}

// A pinned version without digests is still served while its source matches the observation:
// the read response is compared again, so a change in between never serves other bytes.
#[test]
fn unbound_pin_served() {
    let mut operation = drifted_operation();
    let stored = observation(9);
    operation.reference_cached = Some(stored.clone());
    operation.reference_explicit = true;
    operation.state = GetObjectState::HeadReferenceSource;

    let turn = step(&mut operation, source_head(stored));

    assert!(matches!(
        (asked(&turn)).as_staging(),
        Some(StagingSourceEffect::Read { .. })
    ));
    assert_eq!(operation.state, GetObjectState::ReadReferenceSource);
}

// A pinned version without digests is refused when the read itself does not prove it: other
// bytes than the HEAD's, or no validator in the GET's answer.
#[test]
fn unproven_pin_refused() {
    for read in [
        observation(10),
        SourceMetadata {
            etag: None,
            ..observation(9)
        },
    ] {
        let mut operation = drifted_operation();
        operation.reference_explicit = true;
        operation.source_metadata = Some(observation(9));
        operation.state = GetObjectState::ReadReferenceSource;

        let turn = step(&mut operation, source_read(read));

        assert_eq!(
            turn.err(),
            Some(GetObjectError::HistoricalReferenceUnavailable)
        );
    }

    // The same validators in the GET serve the pin.
    let mut operation = drifted_operation();
    operation.reference_explicit = true;
    operation.source_metadata = Some(observation(9));
    operation.state = GetObjectState::ReadReferenceSource;
    served(step(&mut operation, source_read(observation(9))));
}

// A bound read whose condition fails queues a request to observe the source, which the refresh
// worker retries until it records the change; the read itself fails as changed.
#[test]
fn failed_condition_refreshes() {
    let mut operation = drifted_operation();
    operation.source_metadata = Some(observation(9));
    operation.state = GetObjectState::ReadReferenceSource;

    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::Error {
            error: StagingSourceError::ConditionFailed,
        }),
    );
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = step(
        &mut operation,
        Event::SubOperation(SubOperationEvent::RefreshQueued { result: Ok(()) }),
    );

    assert_eq!(turn.err(), Some(GetObjectError::ReferenceSourceChanged));
}

// A matching read is served, and the stale promise is cleared with it.
#[test]
fn read_match_serves() {
    let mut operation = drifted_operation();
    operation.source_metadata = Some(observation(9));
    operation.state = GetObjectState::ReadReferenceSource;

    served(step(&mut operation, source_read(observation(9))));

    assert!(operation.advance_observation.is_none());
}

async fn read_reference_version(ctx: &DriverContext, version_id: Ulid) -> SourceMetadata {
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new("s3test", "refresh.txt", version_id)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing version metadata");
    };
    let version = BlobVersion::from_bytes(value.unwrap().as_ref()).unwrap();
    let BlobVersionState::Reference {
        cached_metadata, ..
    } = version.state
    else {
        panic!("expected reference metadata");
    };
    cached_metadata
}

// An offered file that changed is charged once: the successor replaces the
// observation it supersedes, and a recount agrees.
#[tokio::test]
async fn offered_drift_replaces() {
    use crate::staging::offer::run::offer_directory;
    use crate::staging::offered_directory::OfferDirectoryInput;

    let fixture = aruna_test_harness::staging::setup_driver_context().await;
    let context = &fixture.driver_context;
    let root = tempdir().unwrap();
    let file = root.path().join("data.bin");
    std::fs::write(&file, b"one").unwrap();
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let offer = OfferDirectoryInput {
        bucket: "offered".to_string(),
        root: root.path().to_str().unwrap().to_string(),
        group_id: Ulid::generate(),
        realm_id,
        node_id: test_node_id(),
        user_id: UserId::new(Ulid::generate(), realm_id),
    };
    drive(offer_directory(offer.clone()), context)
        .await
        .unwrap();
    std::fs::write(&file, b"one-changed").unwrap();

    let operation = GetObjectOperation::new(GetObjectInput {
        bucket: offer.bucket.clone(),
        key: "data.bin".to_string(),
        version_id: None,
        range: None,
        group_id: offer.group_id,
        user_identity: offer.user_id,
        realm_id,
        node_id: offer.node_id,
    });
    // The run's clock is two cooldowns ahead, so the changed file may advance at once.
    let ahead = 2 * MIN_ADVANCE_INTERVAL.as_millis() as u64;
    let mut stream = drive(Ahead(operation, ahead), context).await.unwrap().blob;
    while let Some(Ok(_)) = stream.next().await {}

    let usage = || async {
        let read = StorageEffect::Read {
            key_space: aruna_core::keyspaces::USAGE_STATS_KEYSPACE,
            key: usage_group_key(offer.group_id).into(),
            txn_id: None,
        };
        let Event::Storage(StorageEvent::ReadResult { value, .. }) =
            context.storage_handle.send_storage_effect(read).await
        else {
            panic!("missing usage counters");
        };
        aruna_core::structs::storage::usage::UsageCounters::from_bytes(value.unwrap().as_ref())
            .unwrap()
    };
    let counters = usage().await;
    assert_eq!((counters.objects, counters.referenced_bytes), (1, 11));
    drive(
        crate::s3::usage_rebuild::RebuildStatsOperation::new(),
        context,
    )
    .await
    .unwrap();
    assert_eq!(usage().await, counters);
}

// A pinned historical version whose source drifted has no cached bytes
// (#375 deferred), so it cannot serve current content.
#[tokio::test]
async fn historical_drift_fails() {
    let endpoint = spawn_reference_server(b"hello reference").await;
    let temp_handle = tempdir().unwrap();
    let temp_root = temp_handle.path().to_str().unwrap();
    let storage_handle = storage::memory::MemoryStorage::open();
    storage_handle.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let net_handle = NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone())
        .await
        .unwrap();
    let blob_handle = BlobHandler::with_egress(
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
        EgressPolicy::loopback(),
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
    let source = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::from([("endpoint".to_string(), endpoint)]),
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
        panic!("Failed to start transaction");
    };
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new("s3test", "refresh.txt", version_id)
                .to_bytes()
                .unwrap()
                .into(),
            value: BlobVersion::reference(
                source,
                SourceMetadata {
                    content_length: 1,
                    content_type: Some("application/octet-stream".to_string()),
                    etag: Some("stale-etag".to_string()),
                    last_modified: None,
                    source_version: None,
                    digests: Default::default(),
                },
                SystemTime::UNIX_EPOCH,
                Default::default(),
                SystemTime::UNIX_EPOCH,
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

    let error = drive(
        GetObjectOperation::new(GetObjectInput {
            bucket: "s3test".to_string(),
            key: "refresh.txt".to_string(),
            version_id: Some(version_id),
            range: None,
            group_id: Ulid::generate(),
            user_identity: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
            realm_id: RealmId([0u8; 32]),
            node_id: test_node_id(),
        }),
        &driver_ctx,
    )
    .await
    .unwrap_err();

    assert_eq!(error, GetObjectError::HistoricalReferenceUnavailable);
}

mod sealed {
    use super::{asked, served, step, test_node_id};
    use crate::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation, Turn};
    use aruna_core::calls::{IoCall, IoResult, Next};
    use aruna_core::effects::{BlobEffect, StagingSourceEffect};
    use aruna_core::errors::{BlobError, ConversionError};
    use aruna_core::events::{BlobEvent, Event};
    use aruna_core::operation::Operation;
    use aruna_core::structs::execution::source_access::ResolvedSourceAccess;
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::storage::blob::BlobVersion;
    use aruna_core::structs::storage::blob::{ArchiveKey, BackendLocation, BackendRef};
    use aruna_core::structs::storage::encryption::{
        BucketEncryption, BucketKeyError, BucketKeyRef, EncryptionMode, ReadLease,
    };
    use aruna_core::structs::storage::format::{PithosLayout, StoredFormat};
    use aruna_core::user::id::UserId;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::SystemTime;
    use ulid::Ulid;

    fn key() -> BucketKeyRef {
        BucketKeyRef::new(Ulid::from_bytes([4; 16]), 1)
    }

    fn operation() -> GetObjectOperation {
        GetObjectOperation::new(GetObjectInput {
            bucket: "bucket".to_string(),
            key: "sealed.bin".to_string(),
            version_id: None,
            range: None,
            group_id: Ulid::generate(),
            user_identity: UserId::nil(RealmId::from_bytes([3u8; 32])),
            realm_id: RealmId::from_bytes([3u8; 32]),
            node_id: test_node_id(),
        })
    }

    fn sealed_location() -> BackendLocation {
        let layout = PithosLayout {
            stored_size: 64,
            metadata_digest: [1; 32],
            storage_generation: 0,
        };
        BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/tmp".to_string(),
            storage_bucket: "bucket".to_string(),
            backend_path: "sealed".to_string(),
            ulid: Ulid::from_bytes([7; 16]),
            format: StoredFormat::pithos(layout, key()),
            created_by: UserId::nil(RealmId::from_bytes([3u8; 32])),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 10,
            hashes: HashMap::new(),
        }
    }

    fn locked_error() -> Option<GetObjectError> {
        Some(GetObjectError::ConversionError(ConversionError::BucketKey(
            BucketKeyError::Locked(key().bucket_id),
        )))
    }

    fn locked() -> Event {
        Event::blob(BlobEvent::Error(BlobError::BucketKey(
            BucketKeyError::Locked(key().bucket_id),
        )))
    }

    #[test]
    fn sealed_reads_leased() {
        let mut operation = operation();
        let location = sealed_location();
        operation.location = Some(location.clone());
        let turn = operation.read_blob();
        let archive = ArchiveKey::of(&location);
        assert!(
            matches!((asked(&turn)).as_blob(), Some(BlobEffect::AdmitRead { key: admitted, archive: pinned })
                if *admitted == key() && *pinned == archive)
        );
        let lease = ReadLease::new(key(), archive, Ulid::generate(), Arc::new(()));
        let turn = step(
            &mut operation,
            Event::blob(BlobEvent::ReadAdmitted { lease }),
        );
        assert!(matches!(
            (asked(&turn)).as_blob(),
            Some(BlobEffect::ReadSealed { range: None, .. })
        ));
    }

    #[test]
    fn locked_read_typed() {
        let mut operation = operation();
        operation.location = Some(sealed_location());
        operation.read_blob().unwrap();
        assert_eq!(step(&mut operation, locked()).err(), locked_error());
    }

    #[test]
    fn foreign_lease_refused() {
        let mut operation = operation();
        operation.location = Some(sealed_location());
        operation.read_blob().unwrap();
        let other = ArchiveKey::new(Ulid::generate(), BackendRef::node_default());
        let lease = ReadLease::new(key(), other, Ulid::generate(), Arc::new(()));
        let turn = step(
            &mut operation,
            Event::blob(BlobEvent::ReadAdmitted { lease }),
        );
        assert!(matches!(
            turn,
            Err(GetObjectError::InvalidStateEvent { .. })
        ));
    }

    /// Steps a reference read of a bucket with `settings` up to its key check.
    fn reference(settings: &BucketEncryption) -> (GetObjectOperation, Turn) {
        let mut operation = operation();
        operation.reference_access = Some(ResolvedSourceAccess::OpenDal {
            kind: SourceConnectorKind::S3,
            config: HashMap::new(),
            path: "source".to_string(),
            version: None,
        });
        operation.read_reference().unwrap();
        let row = Some(settings.to_bytes().unwrap().into());
        let turn = operation.next(IoResult::Values(vec![row]));
        (operation, turn)
    }

    #[test]
    fn reference_needs_unlock() {
        let settings = BucketEncryption {
            mode: EncryptionMode::VaultLocked,
            bucket_id: Some(key().bucket_id),
            key_generation: 1,
            ..Default::default()
        };
        let (mut operation, turn) = reference(&settings);
        let archive = ArchiveKey::new(key().bucket_id, BackendRef::node_default());
        assert!(
            matches!((asked(&turn)).as_blob(), Some(BlobEffect::AdmitRead { key: admitted, archive: named })
                if *admitted == key() && *named == archive)
        );
        assert_eq!(step(&mut operation, locked()).err(), locked_error());

        // An unlocked bucket admits the read, and its lease rides with the source stream.
        let (mut operation, _) = reference(&settings);
        let guard = Arc::new(());
        let lease = ReadLease::new(key(), archive, Ulid::generate(), guard.clone());
        let turn = step(
            &mut operation,
            Event::blob(BlobEvent::ReadAdmitted { lease }),
        );
        assert!(matches!(
            (asked(&turn)).as_staging(),
            Some(StagingSourceEffect::Head { .. })
        ));
        assert_eq!(Arc::strong_count(&guard), 2);
    }

    #[test]
    fn plain_reference_unchanged() {
        let (_, turn) = reference(&BucketEncryption::default());
        assert!(matches!(
            (asked(&turn)).as_staging(),
            Some(StagingSourceEffect::Head { .. })
        ));
    }

    fn encrypting() -> BucketEncryption {
        BucketEncryption {
            mode: EncryptionMode::VaultLocked,
            bucket_id: Some(key().bucket_id),
            key_generation: 1,
            ..Default::default()
        }
    }

    /// A raw copy still waiting for conversion, read with the bucket's current `settings`.
    fn plain_read(settings: &BucketEncryption) -> (GetObjectOperation, Turn) {
        let mut operation = operation();
        let mut location = sealed_location();
        location.format = StoredFormat::default();
        operation.location = Some(location);
        assert!(matches!(
            operation.read_blob(),
            Ok(Next::Call(IoCall::Read(_)))
        ));
        let row = Some(settings.to_bytes().unwrap().into());
        let turn = operation.next(IoResult::Values(vec![row]));
        (operation, turn)
    }

    #[test]
    fn unconverted_copy_gated() {
        // The lease pins the physical copy, not a bucket-wide placeholder.
        let archive = ArchiveKey::of(&sealed_location());
        let (mut operation, turn) = plain_read(&encrypting());
        assert!(
            matches!((asked(&turn)).as_blob(), Some(BlobEffect::AdmitRead { key: admitted, archive: named })
                if *admitted == key() && *named == archive)
        );
        assert_eq!(step(&mut operation, locked()).err(), locked_error());

        // Unlocked, the raw bytes are read and the stream keeps the bucket lease.
        let (mut operation, _) = plain_read(&encrypting());
        let guard = Arc::new(());
        let lease = ReadLease::new(key(), archive, Ulid::generate(), guard.clone());
        let turn = step(
            &mut operation,
            Event::blob(BlobEvent::ReadAdmitted { lease }),
        );
        assert!(matches!(
            (asked(&turn)).as_blob(),
            Some(BlobEffect::Read { .. })
        ));
        let blob = aruna_core::stream::BackendStream::new(futures_util::stream::iter([Ok::<
            _,
            std::io::Error,
        >(
            bytes::Bytes::from_static(b"plain"),
        )]));
        let output = served(step(
            &mut operation,
            Event::blob(BlobEvent::ReadFinished {
                blob,
                stream_size: 5,
            }),
        ));
        assert_eq!(Arc::strong_count(&guard), 2);
        drop(output);
        assert_eq!(Arc::strong_count(&guard), 1);
    }

    #[test]
    fn plain_bucket_ungated() {
        let (_, turn) = plain_read(&BucketEncryption::default());
        assert!(matches!(
            (asked(&turn)).as_blob(),
            Some(BlobEffect::Read { .. })
        ));
    }

    #[test]
    fn disallows_encrypted_read() {
        // Bucket settings are checked at the start of the snapshot before version or blob lookups,
        // so a missing local blob in an encrypting bucket fails closed instead of BlobNotLocal.
        let mut op = operation().with_disallow_encrypted(true);
        assert!(matches!(op.first(), Ok(Next::Call(IoCall::Read(_)))));
        assert_eq!(op.state, super::GetObjectState::CheckEncryption);
        let row = encrypting().to_bytes().unwrap();
        assert_eq!(
            op.next(IoResult::Values(vec![Some(row.clone().into())]))
                .err(),
            Some(GetObjectError::EncryptedDisallowed)
        );
        // Plain bucket passes the initial check and advances to the version lookup.
        let mut op = operation().with_disallow_encrypted(true);
        assert!(matches!(op.first(), Ok(Next::Call(IoCall::Read(_)))));
        assert!(matches!(
            op.next(IoResult::Values(vec![None])),
            Ok(Next::Call(IoCall::Read(_)))
        ));
        assert_eq!(op.state, super::GetObjectState::GetCurrentVersion);
        // Plain copy in an encrypting bucket is refused inside GetObjectOperation when disallowed.
        let mut location = sealed_location();
        location.format = StoredFormat::default();
        op.location = Some(location);
        assert!(matches!(op.read_blob(), Ok(Next::Call(IoCall::Read(_)))));
        assert_eq!(
            op.next(IoResult::Values(vec![Some(row.clone().into())]))
                .err(),
            Some(GetObjectError::EncryptedDisallowed)
        );
        // Reference in an encrypting bucket is refused before HEADing the source.
        assert_eq!(
            op.reference_settings_read(Some(row.into())).err(),
            Some(GetObjectError::EncryptedDisallowed)
        );
        // A sealed copy is refused before admitting a bucket key lease.
        op.location = Some(sealed_location());
        assert_eq!(
            op.read_blob().err(),
            Some(GetObjectError::EncryptedDisallowed)
        );
    }

    #[test]
    fn pending_token_promotes() {
        // With a token, a pending version ends the read typed, so the caller promotes it.
        let mut operation = operation().with_token(true);
        let archive = ArchiveKey::new(Ulid::generate(), BackendRef::node_default());
        let version = BlobVersion::pending(
            archive.clone(),
            SystemTime::UNIX_EPOCH,
            operation.input.user_identity,
            None,
        );
        let turn = operation.read_version(Ulid::generate(), version, false);
        assert_eq!(turn.err(), Some(GetObjectError::PendingContent(archive)));
    }
}

// A routed range is cut from the whole stream, across chunk borders, and stops early.
#[tokio::test]
async fn slices_routed_range() {
    use futures_util::StreamExt;
    let read = |range: std::ops::Range<u64>| async move {
        let chunks: Vec<Result<bytes::Bytes, std::io::Error>> = ["abc", "def", "gh"]
            .into_iter()
            .map(|chunk| Ok(bytes::Bytes::from_static(chunk.as_bytes())))
            .collect();
        let mut blob = BackendStream::new(futures_util::stream::iter(chunks)).slice(range);
        let mut bytes = Vec::new();
        while let Some(chunk) = blob.0.next().await {
            bytes.extend_from_slice(&chunk.unwrap());
        }
        bytes
    };
    assert_eq!(read(2..7).await, b"cdefg");
    assert_eq!(read(0..3).await, b"abc");
    assert_eq!(read(6..8).await, b"gh");
    let suffix = ObjectRangeRequest::Suffix { length: 3 }.resolve(8).unwrap();
    assert_eq!(read(suffix.range).await, b"fgh");
}

fn distributed_operation() -> GetObjectOperation {
    GetObjectOperation::new(GetObjectInput {
        bucket: "spire".to_string(),
        key: "a.txt".to_string(),
        version_id: None,
        range: None,
        group_id: Ulid::from_parts(5, 5),
        user_identity: UserId::local(Ulid::from_parts(2, 2), RealmId([0u8; 32])),
        realm_id: RealmId([0u8; 32]),
        node_id: test_node_id(),
    })
}

// A version this member holds only the record of looks for a kept copy, then hands the read to
// the holders of its range with the facts the record gives.
#[test]
fn held_version_pulls() {
    use aruna_core::structs::storage::distribution::on_use::attachment_key;
    let mut operation = distributed_operation();
    let set_id = Ulid::from_parts(7, 7);
    let mut source = reference_source();
    source.descriptor.kind = SourceConnectorKind::ArunaNative;
    source.descriptor.public_config = HashMap::from([("set_id".to_string(), set_id.to_string())]);
    let version = BlobVersion::reference(
        source,
        observation(4),
        SystemTime::UNIX_EPOCH,
        UserId::local(Ulid::from_parts(1, 1), RealmId([0u8; 32])),
        SystemTime::UNIX_EPOCH,
    )
    .with_identity(Some([3; 32]));
    let version_id = Ulid::from_parts(4, 4);

    let turn = operation.read_version(version_id, version, false);

    let Ok(Next::Call(IoCall::Read(reads))) = turn else {
        panic!("expected the kept copy reads")
    };
    assert_eq!(reads[0].1.to_vec(), attachment_key(set_id, version_id));
    let turn = operation.next(IoResult::Values(vec![None, None]));
    let Err(GetObjectError::HeldElsewhere(held)) = turn else {
        panic!("expected a read through holders")
    };
    assert_eq!(
        (held.set_id, held.identity, held.size),
        (set_id, [3; 32], 4)
    );
    assert_eq!(
        held.blake3,
        Some([3; 32]),
        "a native record names its bytes"
    );
}

// A member serves its kept copy of an external reference without asking the source.
#[test]
fn kept_reference_served() {
    use aruna_core::structs::storage::distribution::on_use::Attachment;
    use aruna_core::structs::storage::distribution::{DistributionBinding, DistributionRevision};
    let mut operation = distributed_operation();
    let version = BlobVersion::reference(
        reference_source(),
        observation(4),
        SystemTime::UNIX_EPOCH,
        UserId::local(Ulid::from_parts(1, 1), RealmId([0u8; 32])),
        SystemTime::UNIX_EPOCH,
    )
    .with_identity(Some([6; 32]));
    let turn = operation.read_version(Ulid::from_parts(4, 4), version, false);
    assert_eq!(read_space(&turn), S3_BUCKET_KEYSPACE);
    let bucket = aruna_core::structs::storage::blob::BucketInfo {
        group_id: Ulid::from_parts(5, 5),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: aruna_core::structs::storage::format::Compression::Off,
        distribution: Some(DistributionBinding {
            set_id: Ulid::from_parts(7, 7),
            member_id: Ulid::from_parts(8, 8),
            incarnation: 5,
            revision: DistributionRevision::default(),
        }),
    };
    let turn = step(
        &mut operation,
        Event::Storage(StorageEvent::ReadResult {
            key: Vec::<u8>::new().into(),
            value: Some(bucket.to_bytes().unwrap().into()),
        }),
    );
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(ref reads))) if reads.len() == 2));
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "aruna_test".to_string(),
        backend_path: "_jobs/kept".to_string(),
        ulid: Ulid::nil(),
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 4,
        hashes: HashMap::from([("blake3".to_string(), vec![2; 32])]),
    };
    let attached = Attachment {
        blake3: [2; 32],
        location,
    };
    let turn = step(
        &mut operation,
        Event::Storage(StorageEvent::BatchReadResult {
            values: vec![
                (Vec::new().into(), Some(attached.to_bytes().unwrap().into())),
                (Vec::new().into(), None),
            ],
        }),
    );
    assert_eq!(
        read_space(&turn),
        aruna_core::keyspaces::OBJECT_METADATA_KEYSPACE
    );
    assert_eq!(operation.state, GetObjectState::ReadMultipartSummary);
}

// A kept copy that cannot be read counts as absent: a native version is read through its
// holders, an external reference from its source.
#[test]
fn unreadable_kept_skipped() {
    use aruna_core::structs::storage::distribution::on_use::ATTACHMENT_NAMESPACE;
    let kept = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "aruna_test".to_string(),
        backend_path: format!("_jobs/{ATTACHMENT_NAMESPACE}/copy"),
        ulid: Ulid::nil(),
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 4,
        hashes: HashMap::from([("blake3".to_string(), vec![3; 32])]),
    };
    let failed = |mut operation: GetObjectOperation| {
        operation.location = Some(kept.clone());
        operation.state = GetObjectState::GetBlob;
        let gone = BlobError::ReadError("not found".to_string());
        let turn = step(&mut operation, Event::blob(BlobEvent::Error(gone)));
        (operation.state.clone(), turn)
    };

    let mut native = distributed_operation();
    native.held = Some(HeldElsewhere {
        set_id: Ulid::from_parts(7, 7),
        version_id: Ulid::from_parts(4, 4),
        identity: [3; 32],
        blake3: Some([3; 32]),
        size: 4,
        metadata: HashMap::new(),
        version_created_at: None,
        source_policies: Vec::new(),
    });
    let (_, turn) = failed(native);
    let Err(GetObjectError::HeldElsewhere(held)) = turn else {
        panic!("expected a read through holders, got {turn:?}")
    };
    assert_eq!(held.version_id, Ulid::from_parts(4, 4));

    let mut external = distributed_operation();
    external.source_binding = Some(reference_source());
    external.source_identity = Some([6; 32]);
    let (state, turn) = failed(external);
    assert!(matches!(turn, Ok(Next::Call(_))), "{turn:?}");
    assert_eq!(state, GetObjectState::ResolveReferenceAccess);
}

// An external reference whose source fails reads through holders by its identity, without
// claiming that the identity digest is the BLAKE3 of its bytes.
#[test]
fn failed_source_identity() {
    use aruna_core::structs::storage::distribution::{DistributionBinding, DistributionRevision};
    let mut operation = distributed_operation();
    let version = BlobVersion::reference(
        reference_source(),
        observation(4),
        SystemTime::UNIX_EPOCH,
        UserId::local(Ulid::from_parts(1, 1), RealmId([0u8; 32])),
        SystemTime::UNIX_EPOCH,
    )
    .with_identity(Some([6; 32]));
    operation
        .read_version(Ulid::from_parts(4, 4), version, false)
        .unwrap();
    let bucket = aruna_core::structs::storage::blob::BucketInfo {
        group_id: Ulid::from_parts(5, 5),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: aruna_core::structs::storage::format::Compression::Off,
        distribution: Some(DistributionBinding {
            set_id: Ulid::from_parts(7, 7),
            member_id: Ulid::from_parts(8, 8),
            incarnation: 5,
            revision: DistributionRevision::default(),
        }),
    };
    step(
        &mut operation,
        Event::Storage(StorageEvent::ReadResult {
            key: Vec::<u8>::new().into(),
            value: Some(bucket.to_bytes().unwrap().into()),
        }),
    )
    .unwrap();
    let turn = operation.source_failed(GetObjectError::GetObjectFailed);
    let Err(GetObjectError::HeldElsewhere(held)) = turn else {
        panic!("expected a read through holders")
    };
    assert_eq!((held.identity, held.blake3), ([6; 32], None));
    assert!(!held.info().hashes.contains_key("blake3"));
}

fn http_access(path: &str) -> ResolvedSourceAccess {
    ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Http,
        config: HashMap::new(),
        path: path.to_string(),
        version: None,
    }
}

/// A current read of a reference with a second source, in its read snapshot.
fn mirrored_operation(stored: SourceMetadata) -> GetObjectOperation {
    let mut binding = reference_source();
    let mut mirror = binding.descriptor.clone();
    mirror.source_path = "mirror/file.txt".to_string();
    binding.mirrors = vec![SourceMirror {
        descriptor: mirror,
        connector_id: Some(Ulid::generate()),
    }];
    let mut operation = drifted_operation();
    operation.advance_observation = None;
    operation.reference_access = None;
    let version = BlobVersion::reference(
        binding,
        stored,
        SystemTime::UNIX_EPOCH,
        UserId::local(Ulid::from_parts(1, 1), RealmId([0u8; 32])),
        SystemTime::UNIX_EPOCH,
    );
    let _ = operation.read_version(Ulid::generate(), version, false);
    operation
}

/// Resolves both sources, ranks them with `failing` and opens the read up to the first HEAD.
fn ranked_head(operation: &mut GetObjectOperation, failing: Vec<bool>) -> Turn {
    let stats = failing.into_iter().map(|failing| SourceStats {
        failing,
        ..SourceStats::default()
    });
    ranked_with(operation, stats.collect(), 0)
}

/// Resolves both sources, ranks them with `stats` and `draw` and opens the read up to the
/// first HEAD.
fn ranked_with(operation: &mut GetObjectOperation, stats: Vec<SourceStats>, draw: u64) -> Turn {
    let accesses = vec![
        http_access("folder/file.txt"),
        http_access("mirror/file.txt"),
    ];
    resolve_all(operation, accesses, &[]);
    let turn = step(
        operation,
        Event::staging(StagingSourceEvent::HealthResult { stats, draw }),
    );
    assert_eq!(read_space(&turn), BUCKET_ENCRYPTION_KEYSPACE);
    operation.next(IoResult::Values(vec![None]))
}

/// Resolves `accesses` in slot order and answers the connector read with `connectors`, up to
/// the health request.
fn resolve_all(
    operation: &mut GetObjectOperation,
    accesses: Vec<ResolvedSourceAccess>,
    connectors: &[SourceConnector],
) {
    let mut turn: Turn = Err(GetObjectError::GetObjectFailed);
    for access in accesses {
        let result = Box::new(Ok(access));
        let resolved = SubOperationEvent::VersionAccessResolved { result };
        turn = step(operation, Event::SubOperation(resolved));
    }
    if let Ok(Next::Call(IoCall::Read(reads))) = &turn {
        let row = |key: &aruna_core::types::Key| {
            let connector = connectors.iter().find(|connector| {
                *key == source_connector_key(connector.group_id, connector.connector_id)
            });
            connector.map(|connector| connector.to_bytes().unwrap().into())
        };
        let values = reads
            .iter()
            .map(|(_, key)| (key.clone(), row(key)))
            .collect();
        turn = step(
            operation,
            Event::Storage(StorageEvent::BatchReadResult { values }),
        );
    }
    assert!(
        matches!((asked(&turn)).as_staging(), Some(StagingSourceEffect::Health { accesses }) if accesses.len() == 2)
    );
}

fn headed_path(turn: &Turn) -> String {
    let Some(StagingSourceEffect::Head { access }) = asked(turn).as_staging() else {
        panic!("expected a source HEAD, got {turn:?}")
    };
    let ResolvedSourceAccess::OpenDal { path, .. } = access;
    path.clone()
}

// A failing source is tried last; when the first fails, another source proves the version's
// digests on the whole bytes and serves them under the version's own ETag.
#[test]
fn sources_fail_over() {
    let stored = digested(9, 7);
    let mut operation = mirrored_operation(stored.clone());
    let turn = ranked_head(&mut operation, vec![true, false]);
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let failed = StagingSourceError::StatError("timed out".to_string());
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::Error { error: failed }),
    );
    assert_eq!(headed_path(&turn), "folder/file.txt");
    let mut operation = mirrored_operation(stored.clone());
    let turn = ranked_head(&mut operation, vec![false, false]);
    assert_eq!(headed_path(&turn), "folder/file.txt");
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::Error {
            error: StagingSourceError::StatError("refused".to_string()),
        }),
    );
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let mut fresh = observation(9);
    fresh.etag = Some("mirror-etag".to_string());
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: fresh.clone(),
        }),
    );
    assert!(matches!(
        (asked(&turn)).as_staging(),
        Some(StagingSourceEffect::Read { expected: None, .. })
    ));
    step(&mut operation, source_read(fresh)).unwrap();
    let result = served(step(&mut operation, spooled(7)));
    assert_eq!(result.source_metadata.unwrap().etag, stored.etag);
    let served = result.served_source.unwrap();
    assert_eq!(served.descriptor.source_path, "mirror/file.txt");
}

// Absence is the answer only when every source lacks the file; an outage or a refusal of
// another source stays the answer, so the read is not reported as lost.
#[test]
fn absence_needs_all() {
    let outage = || StagingSourceError::StatError("timed out".to_string());
    let cases = [
        (outage(), StagingSourceError::NotFound, outage()),
        (StagingSourceError::NotFound, outage(), outage()),
        (
            StagingSourceError::AccessDenied,
            StagingSourceError::NotFound,
            StagingSourceError::AccessDenied,
        ),
        (
            StagingSourceError::NotFound,
            StagingSourceError::NotFound,
            StagingSourceError::NotFound,
        ),
    ];
    for (first, second, expected) in cases {
        let mut operation = mirrored_operation(observation(9));
        let turn = ranked_head(&mut operation, vec![false, false]);
        assert_eq!(headed_path(&turn), "folder/file.txt");
        let turn = step(
            &mut operation,
            Event::staging(StagingSourceEvent::Error { error: first }),
        );
        assert_eq!(headed_path(&turn), "mirror/file.txt");
        let turn = step(
            &mut operation,
            Event::staging(StagingSourceEvent::Error { error: second }),
        );
        assert_eq!(
            turn.err(),
            Some(GetObjectError::StagingSourceError(expected))
        );
    }
}

// Without digests nothing proves another source's bytes, so the read moves on to the source
// whose validators the version recorded.
#[test]
fn unproven_source_skipped() {
    let mut operation = mirrored_operation(observation(9));
    let turn = ranked_head(&mut operation, vec![true, false]);
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let mut fresh = observation(9);
    fresh.etag = Some("mirror-etag".to_string());
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult { metadata: fresh }),
    );
    assert_eq!(headed_path(&turn), "folder/file.txt");
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: observation(9),
        }),
    );
    assert!(matches!(
        (asked(&turn)).as_staging(),
        Some(StagingSourceEffect::Read { .. })
    ));
    // With every source failing, the last failure is reported.
    let mut operation = mirrored_operation(observation(9));
    ranked_head(&mut operation, vec![false, true]).unwrap();
    let mut turn = Ok(Next::Done(()));
    for _ in 0..2 {
        let down = StagingSourceError::StatError("down".to_string());
        let failed = Event::staging(StagingSourceEvent::Error { error: down });
        turn = step(&mut operation, failed).map(|_| Next::Done(()));
    }
    assert!(matches!(
        turn,
        Err(GetObjectError::StagingSourceError(
            StagingSourceError::StatError(_)
        ))
    ));
}

// Another source that disagrees on the size gives way to the remaining ones; tried last, it is
// a changed source and the successor records it first.
#[test]
fn disagreeing_source_drifts() {
    let mut operation = mirrored_operation(observation(9));
    let turn = ranked_head(&mut operation, vec![false, false]);
    assert_eq!(headed_path(&turn), "folder/file.txt");
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::Error {
            error: StagingSourceError::StatError("down".to_string()),
        }),
    );
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: observation(12),
        }),
    );
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.state, GetObjectState::AdvanceReference);
    let binding = operation.source_binding.clone().unwrap();
    assert_eq!(binding.descriptor.source_path, "mirror/file.txt");
    assert_eq!(binding.mirrors[0].descriptor.source_path, "folder/file.txt");
    assert_eq!(operation.advance_observation, Some(observation(12)));
    // A pinned version never serves bytes another source disagrees on.
    let mut pinned = mirrored_operation(digested(9, 7));
    pinned.reference_explicit = true;
    ranked_head(&mut pinned, vec![false, false]).unwrap();
    step(
        &mut pinned,
        Event::staging(StagingSourceEvent::Error {
            error: StagingSourceError::StatError("down".to_string()),
        }),
    )
    .unwrap();
    let turn = step(
        &mut pinned,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: digested(9, 8),
        }),
    );
    assert_eq!(
        turn.err(),
        Some(GetObjectError::HistoricalReferenceUnavailable)
    );
}

// A randomly picked source whose size or bytes fail their proof was not served, so the read
// moves on to the other source instead of failing.
#[test]
fn failed_proof_advances() {
    let mut operation = mirrored_operation(digested(9, 7));
    let turn = ranked_with(&mut operation, vec![SourceStats::default(); 2], u64::MAX);
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: observation(12),
        }),
    );
    assert_eq!(headed_path(&turn), "folder/file.txt");
    let mut operation = mirrored_operation(digested(9, 7));
    ranked_with(&mut operation, vec![SourceStats::default(); 2], u64::MAX).unwrap();
    let mut fresh = observation(9);
    fresh.etag = Some("mirror-etag".to_string());
    step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: fresh.clone(),
        }),
    )
    .unwrap();
    step(&mut operation, source_read(fresh)).unwrap();
    let turn = step(&mut operation, spooled(8));
    assert_eq!(headed_path(&turn), "folder/file.txt");
}

// An HTTP source does not enforce its ETag, so an equal ETag alone never lets another source
// serve: without checksums the read moves on.
#[test]
fn etag_alone_refused() {
    let mut operation = mirrored_operation(observation(9));
    let turn = ranked_head(&mut operation, vec![true, false]);
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: observation(9),
        }),
    );
    assert_eq!(headed_path(&turn), "folder/file.txt");
}

// Another source's own content type is what its read must repeat; the version's type is only
// answered to the caller.
#[test]
fn mirror_type_kept() {
    let mut stored = digested(9, 7);
    stored.content_type = Some("text/plain".to_string());
    let mut operation = mirrored_operation(stored);
    ranked_head(&mut operation, vec![true, false]).unwrap();
    let mut fresh = observation(9);
    fresh.content_type = Some("application/octet-stream".to_string());
    step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: fresh.clone(),
        }),
    )
    .unwrap();
    let turn = step(&mut operation, source_read(fresh));
    assert!(matches!(
        (asked(&turn)).as_blob(),
        Some(BlobEffect::SpoolLocal { .. })
    ));
    let result = served(step(&mut operation, spooled(7)));
    let served = result.source_metadata.unwrap();
    assert_eq!(served.content_type.as_deref(), Some("text/plain"));
}

// A transfer that breaks while its bytes are spooled for the checksum check moves on to the
// next source, as nothing was served yet.
#[test]
fn broken_spool_failover() {
    let mut operation = mirrored_operation(digested(9, 7));
    let turn = ranked_head(&mut operation, vec![false, false]);
    assert_eq!(headed_path(&turn), "folder/file.txt");
    let mut fresh = observation(9);
    fresh.etag = None;
    step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: fresh.clone(),
        }),
    )
    .unwrap();
    let turn = step(&mut operation, source_read(fresh));
    assert!(matches!(
        (asked(&turn)).as_blob(),
        Some(BlobEffect::SpoolLocal { .. })
    ));
    let broken = BlobError::StreamFailed("connection reset".to_string());
    let turn = step(&mut operation, Event::blob(BlobEvent::Error(broken)));
    assert_eq!(headed_path(&turn), "mirror/file.txt");
}

// Equal sources share reads by the draw; a read keeps the source it picked when it restarts.
#[test]
fn read_keeps_source() {
    let mut operation = mirrored_operation(digested(9, 7));
    let turn = ranked_with(&mut operation, vec![SourceStats::default(); 2], u64::MAX);
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let mut operation = mirrored_operation(digested(9, 7));
    let turn = ranked_with(&mut operation, vec![SourceStats::default(); 2], 0);
    assert_eq!(headed_path(&turn), "folder/file.txt");
    // A restarted read picks again with a draw that favours the other source, yet keeps its own.
    let mut operation = mirrored_operation(digested(9, 7));
    ranked_with(&mut operation, vec![SourceStats::default(); 2], u64::MAX).unwrap();
    operation.resolve_reference().unwrap();
    let accesses = vec![
        http_access("folder/file.txt"),
        http_access("mirror/file.txt"),
    ];
    resolve_all(&mut operation, accesses, &[]);
    step(
        &mut operation,
        Event::staging(StagingSourceEvent::HealthResult {
            stats: vec![SourceStats::default(); 2],
            draw: 0,
        }),
    )
    .unwrap();
    let Some(ResolvedSourceAccess::OpenDal { path, .. }) = &operation.reference_access else {
        panic!("expected a picked source")
    };
    assert_eq!(path, "mirror/file.txt");
}

// Without recorded checksums only the first source can serve, so a faster mirror waits.
#[test]
fn unproven_mirror_waits() {
    let fast = SourceStats {
        first_byte_ms: Some(1.0),
        bytes_per_sec: Some(1e9),
        ..SourceStats::default()
    };
    let slow = SourceStats {
        first_byte_ms: Some(900.0),
        bytes_per_sec: Some(1e3),
        ..SourceStats::default()
    };
    let mut operation = mirrored_operation(observation(9));
    let turn = ranked_with(&mut operation, vec![slow, fast], u64::MAX);
    assert_eq!(headed_path(&turn), "folder/file.txt");
    let mut operation = mirrored_operation(digested(9, 7));
    let turn = ranked_with(&mut operation, vec![slow, fast], u64::MAX / 2);
    assert_eq!(headed_path(&turn), "mirror/file.txt");
}

// The operator's weight comes from the connector as it is now, not from the stored binding.
#[test]
fn connector_weight_counts() {
    let mut operation = mirrored_operation(digested(9, 7));
    let binding = operation.source_binding.clone().unwrap();
    let mirror_id = binding.mirrors[0].connector_id.unwrap();
    let mut config = HashMap::from([("weight".to_string(), "1000".to_string())]);
    config.insert(
        "endpoint".to_string(),
        "https://mirror.example.org".to_string(),
    );
    let connector = SourceConnector::new(
        mirror_id,
        operation.input.group_id,
        "mirror".to_string(),
        SourceConnectorKind::Http,
        config,
        SystemTime::UNIX_EPOCH,
        UserId::default(),
    );
    let accesses = vec![
        http_access("folder/file.txt"),
        http_access("mirror/file.txt"),
    ];
    resolve_all(&mut operation, accesses, &[connector]);
    assert_eq!(operation.source_weights, [1.0, 1000.0]);
    // A draw that picks the first of two equal sources picks the heavy mirror.
    step(
        &mut operation,
        Event::staging(StagingSourceEvent::HealthResult {
            stats: vec![SourceStats::default(); 2],
            draw: u64::MAX / 4,
        }),
    )
    .unwrap();
    let Some(ResolvedSourceAccess::OpenDal { path, .. }) = &operation.reference_access else {
        panic!("expected a picked source")
    };
    assert_eq!(path, "mirror/file.txt");
}

// A restarted read finds its source by identity, even when the sources moved to other slots.
#[test]
fn kept_source_moves() {
    let mut operation = mirrored_operation(digested(9, 7));
    ranked_with(&mut operation, vec![SourceStats::default(); 2], u64::MAX).unwrap();
    let binding = operation.source_binding.clone().unwrap();
    operation.source_binding = binding.promoted(1);
    operation.resolve_reference().unwrap();
    let accesses = vec![
        http_access("mirror/file.txt"),
        http_access("folder/file.txt"),
    ];
    resolve_all(&mut operation, accesses, &[]);
    step(
        &mut operation,
        Event::staging(StagingSourceEvent::HealthResult {
            stats: vec![SourceStats::default(); 2],
            draw: u64::MAX,
        }),
    )
    .unwrap();
    let Some(ResolvedSourceAccess::OpenDal { path, .. }) = &operation.reference_access else {
        panic!("expected a picked source")
    };
    assert_eq!(path, "mirror/file.txt");
}

fn s3_access(path: &str) -> ResolvedSourceAccess {
    ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::S3,
        config: HashMap::new(),
        path: path.to_string(),
        version: None,
    }
}

// An S3 mirror binds an equal strong ETag, so it gets reads without recorded checksums; a
// source that must prove its bytes counts the whole object even for a small range.
#[test]
fn candidates_count_proof() {
    let stats = SourceStats::default();
    let mut operation = mirrored_operation(observation(9));
    operation.input.range = Some(ObjectRangeRequest::StartEnd { start: 0, end: 1 });
    let mirror = operation.candidate(1, &s3_access("mirror/file.txt"), stats, 1.0);
    assert!(mirror.eligible);
    assert_eq!(mirror.bytes, 2);
    assert!(
        !operation
            .candidate(1, &http_access("m"), stats, 1.0)
            .eligible
    );
    let mut operation = mirrored_operation(digested(9, 7));
    operation.input.range = Some(ObjectRangeRequest::StartEnd { start: 0, end: 1 });
    let costs = [
        operation.candidate(0, &s3_access("f"), stats, 1.0),
        operation.candidate(0, &http_access("f"), stats, 1.0),
        operation.candidate(1, &s3_access("m"), stats, 1.0),
    ];
    assert_eq!(costs.map(|cost| cost.bytes), [2, 9, 9]);
}

// A source whose connector id was cleared, as on another node, takes the weight its resolution
// found on the matched connector.
#[test]
fn matched_weight_counts() {
    let mut operation = mirrored_operation(digested(9, 7));
    operation.source_binding = operation
        .source_binding
        .take()
        .map(|b| b.without_connectors());
    let mut mirror = http_access("mirror/file.txt");
    let ResolvedSourceAccess::OpenDal { config, .. } = &mut mirror;
    config.insert("weight".to_string(), "1000".to_string());
    resolve_all(
        &mut operation,
        vec![http_access("folder/file.txt"), mirror],
        &[],
    );
    assert_eq!(operation.source_weights, [1.0, 1000.0]);
}

// The first source failing its checksums leaves the read to another source; only a pinned read
// with no source left is refused.
#[test]
fn first_proof_advances() {
    let mut operation = mirrored_operation(digested(9, 7));
    let turn = ranked_head(&mut operation, vec![false, false]);
    assert_eq!(headed_path(&turn), "folder/file.txt");
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: observation(9),
        }),
    );
    assert!(matches!(
        (asked(&turn)).as_staging(),
        Some(StagingSourceEffect::Read { .. })
    ));
    step(&mut operation, source_read(observation(9))).unwrap();
    let turn = step(&mut operation, spooled(8));
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let mut pinned = mirrored_operation(digested(9, 7));
    pinned.reference_explicit = true;
    ranked_head(&mut pinned, vec![false, false]).unwrap();
    let turn = step(
        &mut pinned,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: digested(12, 7),
        }),
    );
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let turn = step(
        &mut pinned,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: digested(12, 7),
        }),
    );
    assert_eq!(
        turn.err(),
        Some(GetObjectError::HistoricalReferenceUnavailable)
    );
}

/// A pinned read of a version without checksums whose second source is an S3 mirror, up to the
/// first source's HEAD.
fn pinned_s3_mirror() -> (GetObjectOperation, Turn) {
    let mut operation = mirrored_operation(observation(9));
    operation.reference_explicit = true;
    let accesses = vec![http_access("folder/file.txt"), s3_access("mirror/file.txt")];
    resolve_all(&mut operation, accesses, &[]);
    step(
        &mut operation,
        Event::staging(StagingSourceEvent::HealthResult {
            stats: vec![SourceStats::default(); 2],
            draw: 0,
        }),
    )
    .unwrap();
    let turn = operation.next(IoResult::Values(vec![None]));
    (operation, turn)
}

// A pinned read whose first source answers without the recorded validator moves on to a mirror
// that enforces the recorded strong ETag; with none left it is refused.
#[test]
fn missing_validator_advances() {
    let (mut operation, turn) = pinned_s3_mirror();
    assert_eq!(headed_path(&turn), "folder/file.txt");
    let mut unvalidated = observation(9);
    unvalidated.etag = None;
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: unvalidated.clone(),
        }),
    );
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: observation(9),
        }),
    );
    assert!(matches!(
        (asked(&turn)).as_staging(),
        Some(StagingSourceEffect::Read {
            expected: Some(_),
            ..
        })
    ));
    // The same on the read: its answer lacks the validator its HEAD showed.
    let (mut operation, _) = pinned_s3_mirror();
    step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: observation(9),
        }),
    )
    .unwrap();
    let turn = step(&mut operation, source_read(unvalidated.clone()));
    assert_eq!(headed_path(&turn), "mirror/file.txt");
    let turn = step(
        &mut operation,
        Event::staging(StagingSourceEvent::HeadResult {
            metadata: unvalidated,
        }),
    );
    assert_eq!(
        turn.err(),
        Some(GetObjectError::HistoricalReferenceUnavailable)
    );
}

/// `time` on the runner clock.
fn millis(time: SystemTime) -> u64 {
    let since = time.duration_since(SystemTime::UNIX_EPOCH).unwrap();
    u64::try_from(since.as_millis()).unwrap()
}

/// Runs a read on a clock `.1` milliseconds ahead of the runner's.
#[derive(Debug, PartialEq)]
struct Ahead(GetObjectOperation, u64);

impl Operation for Ahead {
    type Output = GetObjectResult;
    type Error = GetObjectError;

    fn first(&mut self) -> Result<Next<GetObjectResult>, GetObjectError> {
        self.0.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<GetObjectResult>, GetObjectError> {
        self.0.next(result)
    }

    fn transaction(&self) -> aruna_core::operation::TransactionMode {
        self.0.transaction()
    }

    fn stamp(&mut self, now_ms: u64) {
        self.0.stamp(now_ms + self.1);
    }
}

// A distributed reference at MAX_AUTO_ADVANCES reports exhausted instead of looping 503.
#[test]
fn distributed_exhausted_refused() {
    let mut operation = mirrored_operation(observation(9));
    operation.reference_advances = MAX_AUTO_ADVANCES;
    operation.resolved_version_id = Some(Ulid::from_bytes([8; 16]));
    operation.state = GetObjectState::AdvanceReference;
    let distributed = IoResult::Child(aruna_core::calls::ChildOutcome::new(Ok::<
        AdvanceEnd,
        GetObjectError,
    >(
        AdvanceEnd::Distributed,
    )));
    assert_eq!(
        operation.next(distributed).err(),
        Some(GetObjectError::ReferenceAdvanceExhausted)
    );
}
