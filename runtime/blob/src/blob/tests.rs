//! Tests blob backend routing, bucket reservation, write cleanup, connection limits and groups.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::backend::{build_backend_path, build_part_path, rebuild_backend_path};
use super::group::GROUP_WRITE_CHUNK;
use super::io::compose_chunk;
use super::registry::{BackendRegistry, NodeBackend};
use super::{
    BlobHandle, BlobHandler, ControlPlaneKind,
    control_plane::timeout_event,
    control_plane::{parse_replication_init, validate_init_ack, with_timeout},
};
use crate::messages::{MessageType, ReplicationMessage};
use crate::s3::{NativeMultipart, Transport, create_s3_client, make_bucket};
use aruna_core::alpn::Alpn;
use aruna_core::effects::{BlobEffect, StagingSourceEffect, StorageEffect};
use aruna_core::egress::EgressPolicy;
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event, StagingSourceEvent, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BLOB_LOCATIONS_KEYSPACE, BUCKET_FREE_INDEX, BUCKET_STATS_DB, HIDDEN_RESERVATION_KEYSPACE,
    PATHS_INDEX_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::stream::BackendStream;
use aruna_core::structs::checksum::HASH_BLAKE3;
use aruna_core::structs::checksum::Hasher;
use aruna_core::structs::execution::source_access::ResolvedSourceAccess;
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::info::Status;
use aruna_core::structs::storage::blob::{
    Backend, BackendConfig, BackendLocation, BackendRef, BlobCleanupWork, BlobTimeoutConfig,
    HiddenBlobKey, ResolvedBackend, WriteOwner,
};
use aruna_core::structs::storage::format::{Compression, StoredFormat, StoredLayout};
use aruna_core::structs::storage::group_backend::{
    GroupBackendKind, GroupStorage, GroupStorageSecret,
};
use aruna_core::structs::storage::multipart::{BackendUpload, MultipartPart, MultipartPartKey};
use aruna_core::user::id::UserId;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_p2p::streams::BiStream;
use aruna_p2p::{InboundEventHandler, NetHandle};
use aruna_storage::storage;
use async_trait::async_trait;
use futures::TryStreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tempfile::tempdir;
use ulid::Ulid;

fn unsupported<T>() -> opendal::Result<T> {
    Err(opendal::Error::new(
        opendal::ErrorKind::Unsupported,
        "operation is not supported",
    ))
}

mod failing_close {
    use super::unsupported;
    use opendal::raw::oio;
    use opendal::raw::{
        OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite, RpCreateDir,
        RpPresign, RpRename, RpStat, Service, ServiceInfo,
    };
    use opendal::{
        Buffer, Builder, Capability, Error, ErrorKind, Hints, Metadata, OperationContext, Operator,
    };
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Arc, Mutex};

    #[derive(Debug, Default)]
    pub(super) struct CloseFailsBuilder {
        aborts: Arc<AtomicUsize>,
        sizes: Arc<Mutex<Vec<usize>>>,
    }

    impl Builder for CloseFailsBuilder {
        type Config = ();

        fn build(self) -> opendal::Result<impl Service> {
            Ok(CloseFailsBackend {
                aborts: self.aborts,
                sizes: self.sizes,
            })
        }
    }

    #[derive(Debug)]
    pub(super) struct CloseFailsBackend {
        aborts: Arc<AtomicUsize>,
        sizes: Arc<Mutex<Vec<usize>>>,
    }

    impl Service for CloseFailsBackend {
        type Reader = ();
        type Writer = CloseFailsWriter;
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::new("close_fails", "/", "")
        }

        fn capability(&self) -> Capability {
            Capability::new()
                .with_write(true)
                .with_write_can_empty(true)
                .with_write_can_multi(true)
                .with_write_multi_min_size(Some(5 * 1024 * 1024))
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        fn write(
            &self,
            _: &OperationContext,
            _path: &str,
            _args: OpWrite,
        ) -> opendal::Result<Self::Writer> {
            Ok(CloseFailsWriter {
                aborts: self.aborts.clone(),
                sizes: self.sizes.clone(),
            })
        }

        fn delete(&self, _: &OperationContext) -> opendal::Result<Self::Deleter> {
            unsupported()
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpCreateDir,
        ) -> opendal::Result<RpCreateDir> {
            unsupported()
        }

        async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> opendal::Result<RpStat> {
            unsupported()
        }

        fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> opendal::Result<()> {
            unsupported()
        }

        fn list(&self, _: &OperationContext, _: &str, _: OpList) -> opendal::Result<()> {
            unsupported()
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> opendal::Result<()> {
            unsupported()
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> opendal::Result<RpRename> {
            unsupported()
        }

        async fn presign(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpPresign,
        ) -> opendal::Result<RpPresign> {
            unsupported()
        }
    }

    pub(super) struct CloseFailsWriter {
        aborts: Arc<AtomicUsize>,
        sizes: Arc<Mutex<Vec<usize>>>,
    }

    impl oio::Write for CloseFailsWriter {
        async fn write(&mut self, bs: Buffer) -> opendal::Result<()> {
            self.sizes.lock().unwrap().push(bs.len());
            Ok(())
        }

        async fn close(&mut self) -> opendal::Result<Metadata> {
            Err(Error::new(
                ErrorKind::Unexpected,
                "injected finalization failure",
            ))
        }

        async fn abort(&mut self) -> opendal::Result<()> {
            self.aborts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    pub(super) fn operator_with_aborts() -> (Operator, Arc<AtomicUsize>) {
        let aborts = Arc::new(AtomicUsize::new(0));
        let operator = Operator::new(CloseFailsBuilder {
            aborts: aborts.clone(),
            ..Default::default()
        })
        .unwrap();
        (operator, aborts)
    }

    pub(super) fn operator_with_sizes() -> (Operator, Arc<Mutex<Vec<usize>>>) {
        let sizes = Arc::new(Mutex::new(Vec::new()));
        let operator = Operator::new(CloseFailsBuilder {
            sizes: sizes.clone(),
            ..Default::default()
        })
        .unwrap();
        (operator, sizes)
    }
}

mod failing_cleanup {
    use super::unsupported;
    use opendal::raw::oio;
    use opendal::raw::{
        OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite, RpCreateDir,
        RpPresign, RpRename, RpStat, Service, ServiceInfo,
    };
    use opendal::{
        Buffer, Builder, Capability, Error, ErrorKind, Hints, Metadata, OperationContext, Operator,
    };
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Default)]
    struct CleanupBuilder {
        delete_calls: Arc<AtomicUsize>,
        writer: CleanupWriter,
    }

    impl Builder for CleanupBuilder {
        type Config = ();

        fn build(self) -> opendal::Result<impl Service> {
            Ok(CleanupBackend {
                delete_calls: self.delete_calls,
                writer: self.writer,
            })
        }
    }

    #[derive(Debug)]
    struct CleanupBackend {
        delete_calls: Arc<AtomicUsize>,
        writer: CleanupWriter,
    }

    impl Service for CleanupBackend {
        type Reader = ();
        type Writer = CleanupWriter;
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::new("cleanup_fails", "/", "")
        }

        fn capability(&self) -> Capability {
            Capability::new().with_write(true).with_delete(true)
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        fn write(
            &self,
            _: &OperationContext,
            _path: &str,
            _args: OpWrite,
        ) -> opendal::Result<Self::Writer> {
            Ok(self.writer.clone())
        }

        fn delete(&self, _: &OperationContext) -> opendal::Result<Self::Deleter> {
            self.delete_calls.fetch_add(1, Ordering::SeqCst);
            Err(Error::new(ErrorKind::Unexpected, "injected delete failure"))
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpCreateDir,
        ) -> opendal::Result<RpCreateDir> {
            unsupported()
        }

        async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> opendal::Result<RpStat> {
            unsupported()
        }

        fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> opendal::Result<()> {
            unsupported()
        }

        fn list(&self, _: &OperationContext, _: &str, _: OpList) -> opendal::Result<()> {
            unsupported()
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> opendal::Result<()> {
            unsupported()
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> opendal::Result<RpRename> {
            unsupported()
        }

        async fn presign(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpPresign,
        ) -> opendal::Result<RpPresign> {
            unsupported()
        }
    }

    /// Counts writes and aborts; a pending writer never finishes a write.
    #[derive(Clone, Debug, Default)]
    pub(super) struct CleanupWriter {
        pending: bool,
        pub(super) writes: Arc<AtomicUsize>,
        pub(super) aborts: Arc<AtomicUsize>,
    }

    impl oio::Write for CleanupWriter {
        async fn write(&mut self, _bs: Buffer) -> opendal::Result<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            if self.pending {
                std::future::pending::<()>().await;
            }
            Ok(())
        }

        async fn close(&mut self) -> opendal::Result<Metadata> {
            Err(Error::new(ErrorKind::Unexpected, "injected close failure"))
        }

        async fn abort(&mut self) -> opendal::Result<()> {
            self.aborts.fetch_add(1, Ordering::SeqCst);
            Err(Error::new(ErrorKind::Unexpected, "injected abort failure"))
        }
    }

    pub(super) fn operator_with_deletes() -> (Operator, Arc<AtomicUsize>) {
        let delete_calls = Arc::new(AtomicUsize::new(0));
        let operator = Operator::new(CleanupBuilder {
            delete_calls: delete_calls.clone(),
            writer: CleanupWriter::default(),
        })
        .unwrap();
        (operator, delete_calls)
    }

    pub(super) fn pending_operator() -> (Operator, Arc<AtomicUsize>, CleanupWriter) {
        let delete_calls = Arc::new(AtomicUsize::new(0));
        let writer = CleanupWriter {
            pending: true,
            ..CleanupWriter::default()
        };
        let operator = Operator::new(CleanupBuilder {
            delete_calls: delete_calls.clone(),
            writer: writer.clone(),
        })
        .unwrap();
        (operator, delete_calls, writer)
    }
}

/// A net on loopback without relays or discovery, so a test reaches no outside service.
fn local_net() -> NetConfig {
    NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        discovery_method: DiscoveryMethod::None,
        relay_method: RelayMethod::None,
        ..NetConfig::default()
    }
}

async fn loopback_net_handle() -> (NetHandle, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let storage_handle = storage::worker::FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    let net_handle = NetHandle::new(local_net(), storage_handle).await.unwrap();
    (net_handle, dir)
}

async fn connected_stream_pair() -> (NetHandle, tempfile::TempDir, NetHandle, tempfile::TempDir) {
    let (net_a, dir_a) = loopback_net_handle().await;
    let (net_b, dir_b) = loopback_net_handle().await;
    net_a.add_peer_addr(net_b.endpoint_addr()).await;
    net_b.add_peer_addr(net_a.endpoint_addr()).await;
    (net_a, dir_a, net_b, dir_b)
}

struct TestContext {
    _temp_dir: tempfile::TempDir,
    blob_handle: BlobHandle,
    storage_handle: aruna_storage::storage::handle::StorageHandle,
}

enum TestContextSetup<'a> {
    Single {
        max_bucket_size: u64,
        timeouts: BlobTimeoutConfig,
    },
    TwoFilesystem,
    S3Mixed(&'a S3Env),
}

async fn setup_context(setup: TestContextSetup<'_>) -> TestContext {
    let temp_dir = tempdir().unwrap();
    let temp_root = temp_dir.path().to_str().unwrap().to_string();
    let storage_handle = storage::worker::FjallStorage::open(&temp_root).unwrap();
    storage_handle.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let net_handle = NetHandle::new(local_net(), storage_handle.clone())
        .await
        .unwrap();

    let (backends, policy) = match &setup {
        TestContextSetup::Single {
            max_bucket_size,
            timeouts,
        } => (
            single_backend(&temp_root, *max_bucket_size, *timeouts),
            EgressPolicy::strict(),
        ),
        TestContextSetup::TwoFilesystem | TestContextSetup::S3Mixed(_) => {
            let mut backends = std::collections::BTreeMap::new();
            backends.insert(
                "default".to_string(),
                Arc::new(NodeBackend::new(
                    filesystem_backend(&format!("{temp_root}/hot"), "hot-", "hot-parts"),
                    None,
                )),
            );
            let cold = match &setup {
                TestContextSetup::S3Mixed(env) => NodeBackend::new(
                    BackendConfig {
                        backend_type: Backend::S3,
                        root: String::new(),
                        service_config: s3_config(env, None),
                        bucket_prefix: Some(unique_name("aruna-cold-")),
                        max_bucket_size: None,
                        multipart_bucket: Some(unique_name("aruna-parts-")),
                        timeouts: Default::default(),
                    },
                    Some("cold".to_string()),
                ),
                _ => NodeBackend::new(
                    filesystem_backend(&format!("{temp_root}/cold"), "cold-", "cold-parts"),
                    Some("cold".to_string()),
                ),
            };
            backends.insert("cold".to_string(), Arc::new(cold));
            (backends, EgressPolicy::loopback())
        }
    };
    let registry = BackendRegistry::new(backends, "default".to_string()).unwrap();
    let blob_handle = BlobHandler::with_registry(
        registry,
        storage_handle.clone(),
        net_handle,
        policy,
        Some(temp_dir.path().join("spool")),
    )
    .await
    .unwrap();

    TestContext {
        _temp_dir: temp_dir,
        blob_handle,
        storage_handle,
    }
}

/// The one filesystem backend of a `Single` test context, below `temp_root`.
fn single_backend(
    temp_root: &str,
    max_bucket_size: u64,
    timeouts: BlobTimeoutConfig,
) -> std::collections::BTreeMap<String, Arc<NodeBackend>> {
    let blob_root = format!("{temp_root}/blobstore");
    std::fs::create_dir_all(&blob_root).unwrap();
    let mut backends = std::collections::BTreeMap::new();
    backends.insert(
        BackendRef::DEFAULT_NODE_NAME.to_string(),
        Arc::new(NodeBackend::new(
            BackendConfig {
                backend_type: Backend::FileSystem,
                root: blob_root,
                service_config: HashMap::new(),
                bucket_prefix: Some("aruna-test-".to_string()),
                max_bucket_size: Some(max_bucket_size),
                multipart_bucket: Some("uploaded-parts".to_string()),
                timeouts,
            },
            None,
        )),
    );
    backends
}

async fn setup_blob_handle(max_bucket_size: u64) -> TestContext {
    setup_context(TestContextSetup::Single {
        max_bucket_size,
        timeouts: BlobTimeoutConfig::default(),
    })
    .await
}

fn stream_from_bytes(
    bytes: &[u8],
) -> BackendStream<Result<bytes::Bytes, aruna_core::stream::StreamError>> {
    BackendStream::new(tokio_util::io::ReaderStream::new(std::io::Cursor::new(
        bytes.to_vec(),
    )))
}

async fn bucket_load(
    storage_handle: &storage::handle::StorageHandle,
    backend: &BackendRef,
    bucket: &str,
) -> u64 {
    let mut key = backend.key_bytes();
    key.push(0);
    key.extend_from_slice(bucket.as_bytes());
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: BUCKET_STATS_DB,
            key: key.into(),
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected storage event")
    };

    value
        .map(|value| u64::from_le_bytes(value.as_ref().try_into().unwrap()))
        .unwrap_or(0)
}

async fn keyspace_count(
    storage_handle: &storage::handle::StorageHandle,
    key_space: &'static str,
) -> usize {
    let Event::Storage(StorageEvent::IterResult { values, .. }) = storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space,
            prefix: None,
            start: None,
            limit: 16,
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected storage event")
    };
    values.len()
}

/// Cleanup rows that leave a target to the upload record `record_id`.
async fn upload_rows(storage_handle: &storage::handle::StorageHandle, record_id: Ulid) -> usize {
    let Event::Storage(StorageEvent::IterResult { values, .. }) = storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: aruna_core::keyspaces::BLOB_CLEANUP_KEYSPACE,
            prefix: None,
            start: None,
            limit: 256,
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected storage event")
    };
    values
        .iter()
        .filter(|(_, value)| {
            matches!(
                BlobCleanupWork::from_bytes(value),
                Ok(BlobCleanupWork::ReconcileWrite {
                    owner: WriteOwner::Upload { upload_id },
                    ..
                }) if upload_id == record_id
            )
        })
        .count()
}

fn test_user_id() -> UserId {
    UserId::nil(RealmId::from_bytes([1u8; 32]))
}

fn make_test_location() -> BackendLocation {
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "bucket".to_string(),
        backend_path: format!("blob/{}", Ulid::generate()),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: test_user_id(),
        created_at: SystemTime::now(),
        staging: false,
        partial: false,
        blob_size: 32,
        hashes: HashMap::new(),
    }
}

fn filesystem_backend(root: &str, prefix: &str, parts: &str) -> BackendConfig {
    std::fs::create_dir_all(root).unwrap();
    BackendConfig {
        backend_type: Backend::FileSystem,
        root: root.to_string(),
        service_config: HashMap::new(),
        bucket_prefix: Some(prefix.to_string()),
        max_bucket_size: Some(4),
        multipart_bucket: Some(parts.to_string()),
        timeouts: Default::default(),
    }
}

// Two filesystem backends with distinct roots are the multi-backend fixture:
// deterministic, hermetic, and enough to prove registry dispatch.
async fn setup_two_backends() -> TestContext {
    setup_context(TestContextSetup::TwoFilesystem).await
}

fn cold_backend() -> ResolvedBackend {
    ResolvedBackend::new(
        BackendRef::Node("cold".to_string()),
        Some("cold".to_string()),
    )
}

/// Backend-agnostic assertion path: reads through the handler instead of the
/// filesystem, so a mixed-backend test never pins one backend's layout.
async fn read_back(handler: &BlobHandler, location: BackendLocation) -> Vec<u8> {
    let BlobEvent::ReadFinished { blob, .. } = handler.read_blob(location).await else {
        panic!("read failed")
    };
    let chunks: Vec<bytes::Bytes> = blob.try_collect().await.unwrap();
    chunks.concat()
}

#[tokio::test]
async fn copies_across_backends() {
    // UploadPartCopy shape: source on the default backend, part pinned to cold.
    let context = setup_two_backends().await;
    let handler = context.blob_handle.handler.clone();

    let BlobEvent::WriteFinished { location: source } = handler
        .write_blob(
            "bucket",
            "source.bin",
            ResolvedBackend::node_default(),
            test_user_id(),
            stream_from_bytes(b"copied bytes"),
        )
        .await
    else {
        panic!("source write failed")
    };

    let BlobEvent::ReadFinished { blob, .. } = handler.read_blob(source.clone()).await else {
        panic!("source read failed")
    };
    let BlobEvent::WriteFinished { location: part } = handler
        .write_blob_part(
            MultipartPartKey::new(Ulid::generate(), 1),
            cold_backend(),
            test_user_id(),
            blob,
        )
        .await
    else {
        panic!("part write failed")
    };

    assert_eq!(part.backend, BackendRef::Node("cold".to_string()));
    assert!(part.backend_path.starts_with("_parts/"));

    let BlobEvent::WriteFinished { location: composed } = handler
        .compose_blob(
            "bucket",
            "target.bin",
            cold_backend(),
            test_user_id(),
            vec![part],
        )
        .await
    else {
        panic!("compose failed")
    };

    assert_eq!(composed.backend, BackendRef::Node("cold".to_string()));
    assert_eq!(read_back(&handler, composed).await, b"copied bytes");
    assert_eq!(read_back(&handler, source).await, b"copied bytes");
}

#[tokio::test]
async fn committed_part_survives() {
    // A cleanup pass still holding the replaced reservation row must not delete the part.
    let context = setup_two_backends().await;
    let handler = context.blob_handle.handler.clone();
    let upload_id = Ulid::generate();
    let BlobEvent::WriteFinished { location } = handler
        .write_blob_part(
            MultipartPartKey::new(upload_id, 1),
            cold_backend(),
            test_user_id(),
            stream_from_bytes(b"part bytes"),
        )
        .await
    else {
        panic!("part write failed")
    };
    let committed = BlobCleanupWork::ReconcileWrite {
        location: location.clone(),
        owner: WriteOwner::UploadPart {
            upload_id,
            part_number: 1,
        },
    };
    let key: Vec<u8> = location.ulid.to_bytes().to_vec();
    assert!(matches!(
        context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: aruna_core::keyspaces::BLOB_CLEANUP_KEYSPACE,
                key: key.clone().into(),
                value: committed.to_bytes().unwrap().into(),
                txn_id: None,
            })
            .await,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    assert!(matches!(
        (context
            .blob_handle
            .send_blob_effect(BlobEffect::ReleaseReservation { id: location.ulid })
            .await)
            .as_blob(),
        Some(BlobEvent::ReservationReleased { .. })
    ));

    let mut stale = location.clone();
    stale.hashes.clear();
    stale.blob_size = 0;
    assert!(!handler.reconcile_reservation(stale).await.unwrap());
    assert_eq!(read_back(&handler, location).await, b"part bytes");
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: aruna_core::keyspaces::BLOB_CLEANUP_KEYSPACE,
            key: key.into(),
            txn_id: None,
        })
        .await
    else {
        panic!("cleanup row read failed")
    };
    assert_eq!(
        BlobCleanupWork::from_bytes(value.unwrap().as_ref()).unwrap(),
        committed
    );
}

#[tokio::test]
async fn finalized_part_survives() {
    // A cleanup pass that read the row before the writer added the hash keeps the part.
    let context = setup_two_backends().await;
    let handler = context.blob_handle.handler.clone();
    let part = MultipartPartKey::new(Ulid::generate(), 1);
    let bytes = stream_from_bytes(b"part bytes");
    let written = handler.write_blob_part(part, cold_backend(), test_user_id(), bytes);
    let BlobEvent::WriteFinished { location } = written.await else {
        panic!("part write failed")
    };
    handler.finalize_reservation(&location).await.unwrap();
    handler.clear_active(location.ulid);

    let mut stale = location.clone();
    stale.hashes.clear();
    stale.blob_size = 0;
    assert!(!handler.reconcile_reservation(stale).await.unwrap());
    assert_eq!(read_back(&handler, location).await, b"part bytes");
}

#[test]
fn registry_reads_config() {
    // The parsed backends file is the only source of names, classes and rules.
    let file = aruna_core::structs::storage::backends::BackendsFile::parse(
        r#"
[backend.hot]
type = "filesystem"
root = "/data/hot"
multipart_bucket = "hot-parts"
default = true

[backend.cold]
type = "filesystem"
class = "cold"
root = "/data/cold"
multipart_bucket = "cold-parts"

[[routing]]
key_prefix = "archive/"
target = { class = "cold" }

[egress]
serve_group_backends = false
"#,
    )
    .unwrap();
    let config = file
        .resolve(&|_| None, BlobTimeoutConfig::default())
        .unwrap();

    let registry = BackendRegistry::from_config(&config).unwrap();
    let routing = registry.routing();

    assert_eq!(registry.default_name(), "hot");
    assert_eq!(registry.entries().count(), 2);
    assert_eq!(routing.rules.len(), 1);
    assert_eq!(routing.catalog.class_of("cold"), Some("cold"));
    let snapshot = routing.snapshot(Ulid::from_bytes([1u8; 16]));
    assert_eq!(
        aruna_core::structs::storage::routing::resolve_backend(&snapshot, "bucket", "archive/one")
            .unwrap(),
        ResolvedBackend::new(
            BackendRef::Node("cold".to_string()),
            Some("cold".to_string())
        )
    );
    assert_eq!(
        aruna_core::structs::storage::routing::resolve_backend(&snapshot, "bucket", "other")
            .unwrap(),
        ResolvedBackend::new(BackendRef::Node("hot".to_string()), None)
    );
    assert_eq!(
        aruna_core::structs::storage::routing::resolve_backend(
            &snapshot.with_group_default(Some(
                aruna_core::structs::storage::routing::RoutingTarget::Backend(BackendRef::Group(
                    Ulid::from_bytes([2u8; 16])
                ))
            )),
            "bucket",
            "other"
        ),
        Err(aruna_core::structs::storage::routing::RoutingError::GroupEgressDisabled)
    );
}

#[tokio::test]
async fn routes_write_backend() {
    let context = setup_two_backends().await;
    let handler = context.blob_handle.handler.clone();

    let BlobEvent::WriteFinished { location } = handler
        .write_blob(
            "bucket",
            "cold.bin",
            cold_backend(),
            test_user_id(),
            stream_from_bytes(b"cold"),
        )
        .await
    else {
        panic!("cold write failed")
    };

    assert_eq!(location.backend, BackendRef::Node("cold".to_string()));
    assert_eq!(location.storage_class.as_deref(), Some("cold"));
    assert!(location.storage_bucket.starts_with("cold-"));
    assert!(std::path::Path::new(&location.get_full_path().unwrap()).exists());
    assert!(matches!(
        handler.read_blob(location).await,
        BlobEvent::ReadFinished { .. }
    ));
}

#[tokio::test]
async fn stats_keys_qualify() {
    let context = setup_two_backends().await;
    let handler = context.blob_handle.handler.clone();

    let BlobEvent::WriteFinished { location: hot } = handler
        .write_blob(
            "bucket",
            "hot.bin",
            handler.registry.default_resolved(),
            test_user_id(),
            stream_from_bytes(b"hot"),
        )
        .await
    else {
        panic!("hot write failed")
    };
    let BlobEvent::WriteFinished { location: cold } = handler
        .write_blob(
            "bucket",
            "cold.bin",
            cold_backend(),
            test_user_id(),
            stream_from_bytes(b"cold"),
        )
        .await
    else {
        panic!("cold write failed")
    };

    assert_ne!(hot.storage_bucket, cold.storage_bucket);
    assert_eq!(
        bucket_load(&context.storage_handle, &hot.backend, &hot.storage_bucket).await,
        1
    );
    assert_eq!(
        bucket_load(&context.storage_handle, &cold.backend, &cold.storage_bucket).await,
        1
    );
    // The other backend's qualifier must not see the same bucket name.
    assert_eq!(
        bucket_load(&context.storage_handle, &cold.backend, &hot.storage_bucket).await,
        0
    );
}

#[tokio::test]
async fn read_rejects_unknown() {
    let context = setup_two_backends().await;
    let handler = context.blob_handle.handler.clone();

    let mut location = make_test_location();
    location.backend = BackendRef::Node("removed".to_string());
    location
        .hashes
        .insert(HASH_BLAKE3.to_string(), vec![0u8; 32]);

    assert!(matches!(
        handler.read_blob(location.clone()).await,
        BlobEvent::Error(BlobError::UnknownBackend(_))
    ));
    assert!(matches!(
        handler.delete_blob(location).await,
        BlobEvent::Error(BlobError::UnknownBackend(_))
    ));
}

#[tokio::test]
async fn backends_track_health() {
    let context = setup_two_backends().await;
    let registry = context.blob_handle.handler.registry.clone();

    assert_eq!(registry.entries().count(), 2);
    for (_, backend) in registry.entries() {
        assert_eq!(*backend.status.read().await, Status::Available);
    }
    assert_eq!(registry.catalog().class_of("cold"), Some("cold"));
    assert!(registry.catalog().class_of("default").is_none());
}

#[tokio::test]
async fn pins_part_area() {
    let context = setup_two_backends().await;
    let handler = context.blob_handle.handler.clone();

    let BlobEvent::WriteFinished { location } = handler
        .write_blob_part(
            MultipartPartKey::new(Ulid::generate(), 1),
            cold_backend(),
            test_user_id(),
            stream_from_bytes(b"part"),
        )
        .await
    else {
        panic!("part write failed")
    };

    assert_eq!(location.backend, BackendRef::Node("cold".to_string()));
    assert_eq!(location.storage_bucket, "cold-parts");
}

#[test]
fn exposes_custom_timeouts() {
    let config = BackendConfig {
        backend_type: Backend::FileSystem,
        root: "/tmp".to_string(),
        service_config: HashMap::new(),
        bucket_prefix: Some("aruna-test-".to_string()),
        max_bucket_size: Some(1),
        multipart_bucket: Some("multipart".to_string()),
        timeouts: BlobTimeoutConfig {
            control_connect_timeout: Duration::from_secs(11),
            control_io_timeout: Duration::from_secs(12),
            transfer_idle_timeout: Duration::from_secs(13),
        },
    };

    assert_eq!(
        config.timeouts.control_connect_timeout,
        Duration::from_secs(11)
    );
    assert_eq!(config.timeouts.control_io_timeout, Duration::from_secs(12));
    assert_eq!(
        config.timeouts.transfer_idle_timeout,
        Duration::from_secs(13)
    );
}

#[test]
fn accepts_matching_ack() {
    let replication_id = Ulid::generate();
    let ack = ReplicationMessage::new(replication_id, MessageType::BaoTreeReceived);

    assert_eq!(validate_init_ack(ack, replication_id), Ok(()));
}

#[test]
fn rejects_unexpected_type() {
    let replication_id = Ulid::generate();
    let message = ReplicationMessage::new(
        replication_id,
        MessageType::BaoTreeInfo {
            root: blake3::hash(b"hello world"),
            location: make_test_location(),
        },
    );

    let result = validate_init_ack(message, replication_id);
    assert!(matches!(
        result,
        Err(BlobError::ReplicationRejected(message))
            if message.starts_with("unexpected replication init response: BaoTreeInfo")
    ));
}

#[test]
fn rejects_wrong_replication() {
    let replication_id = Ulid::generate();
    let wrong_id = Ulid::generate();
    let ack = ReplicationMessage::new(wrong_id, MessageType::BaoTreeReceived);

    assert_eq!(
        validate_init_ack(ack, replication_id),
        Err(BlobError::ReplicationRejected(format!(
            "received replication init ack for unexpected replication id: expected {replication_id}, got {wrong_id}"
        )))
    );
}

#[test]
fn parses_matching_init() {
    let replication_id = Ulid::generate();
    let location = make_test_location();
    let root = blake3::hash(b"hello world");
    let message = ReplicationMessage::new(
        replication_id,
        MessageType::BaoTreeInfo {
            root,
            location: location.clone(),
        },
    );

    assert_eq!(
        parse_replication_init(message, Some(replication_id)),
        Ok((replication_id, root, location))
    );
}

#[test]
fn rejects_mismatched_init() {
    let replication_id = Ulid::generate();
    let wrong_id = Ulid::generate();
    let message = ReplicationMessage::new(
        wrong_id,
        MessageType::BaoTreeInfo {
            root: blake3::hash(b"hello world"),
            location: make_test_location(),
        },
    );

    assert_eq!(
        parse_replication_init(message, Some(replication_id)),
        Err(BlobError::ReplicationRejected(format!(
            "received replication init for unexpected replication id: expected {replication_id}, got {wrong_id}"
        )))
    );
}

#[test]
fn uses_message_fallback() {
    let replication_id = Ulid::generate();
    let location = make_test_location();
    let root = blake3::hash(b"hello world");
    let message = ReplicationMessage::new(
        replication_id,
        MessageType::BaoTreeInfo {
            root,
            location: location.clone(),
        },
    );

    assert_eq!(
        parse_replication_init(message, None),
        Ok((replication_id, root, location))
    );
}

#[tokio::test]
async fn reports_read_timeout() {
    let event = with_timeout(
        std::future::pending::<()>(),
        Duration::from_millis(1),
        ControlPlaneKind::Read,
        "reading replication control message",
    )
    .await
    .unwrap_err();

    assert_eq!(
        event,
        BlobEvent::Error(BlobError::ReadError(
            "control-plane timeout after 1ms while reading replication control message".to_string()
        ))
    );
}

#[test]
fn reports_connect_timeout() {
    assert_eq!(
        timeout_event(
            ControlPlaneKind::Connection,
            "opening bao replication stream",
            Duration::from_secs(30),
        ),
        BlobEvent::Error(BlobError::ConnectionFailed(
            "control-plane timeout after 30s while opening bao replication stream".to_string()
        ))
    );
}

#[tokio::test]
async fn reuses_current_bucket() {
    let context = setup_blob_handle(2).await;

    let Ok(BlobEvent::WriteFinished { location: first }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket-a".to_string(),
            key: "one.bin".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"one"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("first write failed")
    };

    let Ok(BlobEvent::WriteFinished { location: second }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket-a".to_string(),
            key: "two.bin".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"two"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("second write failed")
    };

    assert_eq!(first.storage_bucket, second.storage_bucket);
    assert!(first.storage_bucket.starts_with("aruna-test-"));
    assert_eq!(
        bucket_load(
            &context.storage_handle,
            &BackendRef::node_default(),
            &first.storage_bucket
        )
        .await,
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reservations_queue() {
    // Sixteen writes into one hidden bucket at once reserve their slots of its counter in turn,
    // so none of them loses a transaction conflict on the counter row.
    let context = setup_blob_handle(1_000).await;
    let write = |key: String| {
        let handle = context.blob_handle.clone();
        async move {
            let effect = BlobEffect::Write {
                resolved: ResolvedBackend::node_default(),
                bucket: "bucket-a".to_string(),
                blob: stream_from_bytes(key.as_bytes()),
                key,
                created_by: test_user_id(),
                size: None,
            };
            handle.send_blob_effect(effect).await.into_blob()
        }
    };
    let Ok(BlobEvent::WriteFinished { location: first }) = write("seed.bin".to_string()).await
    else {
        panic!("the first write registers the bucket")
    };
    let before = context.storage_handle.snapshot_metrics().conflicts_total;
    let writes = (0..16).map(|index| write(format!("object-{index}.bin")));
    let results = futures::future::join_all(writes).await;
    assert!(
        (results.iter()).all(|result| matches!(result, Ok(BlobEvent::WriteFinished { .. }))),
        "{results:?}"
    );
    let conflicts = context.storage_handle.snapshot_metrics().conflicts_total - before;
    assert_eq!(
        conflicts, 0,
        "reservations conflicted on the bucket counter"
    );
    let backend = BackendRef::node_default();
    let load = bucket_load(&context.storage_handle, &backend, &first.storage_bucket).await;
    assert_eq!(load, 17);
}

#[tokio::test]
async fn bucket_locks_drop() {
    // Holders of one bucket share its lock; once none holds it, the next new lock drops its
    // entry, so idle buckets keep nothing.
    let context = setup_blob_handle(1_000).await;
    let handler = context.blob_handle.handler.clone();
    let backend = BackendRef::node_default();
    let first = handler.stats_lock(&backend, "bucket-a");
    let second = handler.stats_lock(&backend, "bucket-a");
    assert!(Arc::ptr_eq(&first, &second));
    drop((first, second));
    let other = handler.stats_lock(&backend, "bucket-b");
    let locks = handler.stats_locks.lock().unwrap();
    assert_eq!(locks.len(), 1);
    let kept = locks.get(&(backend.clone(), "bucket-b".to_string()));
    assert!(
        kept.and_then(std::sync::Weak::upgrade)
            .is_some_and(|lock| Arc::ptr_eq(&lock, &other))
    );
}

#[derive(Debug)]
struct ConflictUntil {
    inner: Arc<dyn aruna_core::handle::StoragePort>,
    release: Arc<std::sync::atomic::AtomicBool>,
    conflicted: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl aruna_core::handle::StoragePort for ConflictUntil {
    async fn send_storage_effect(&self, effect: StorageEffect) -> Event {
        if let StorageEffect::CommitTransaction { txn_id } = effect
            && !self.release.load(std::sync::atomic::Ordering::Acquire)
        {
            let _ = self
                .inner
                .send_storage_effect(StorageEffect::AbortTransaction { txn_id })
                .await;
            self.conflicted.notify_one();
            return Event::Storage(StorageEvent::Error {
                error: StorageError::TransactionConflict,
            });
        }
        self.inner.send_storage_effect(effect).await
    }

    async fn start_transaction(
        &self,
        read: bool,
    ) -> Result<aruna_core::handle::TransactionOwner, StorageError> {
        self.inner.start_transaction(read).await
    }

    fn config_changes(&self) -> u64 {
        self.inner.config_changes()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backoff_releases_lock() {
    // A retrying write drops the bucket counter lock before sleeping, so another write to the
    // same hidden bucket finishes while the first is in backoff.
    let context = setup_blob_handle(1_000).await;
    let seed = BlobEffect::Write {
        resolved: ResolvedBackend::node_default(),
        bucket: "bucket-a".to_string(),
        blob: stream_from_bytes(b"seed"),
        key: "seed.bin".to_string(),
        created_by: test_user_id(),
        size: None,
    };
    let Ok(BlobEvent::WriteFinished { location: first }) =
        context.blob_handle.send_blob_effect(seed).await.into_blob()
    else {
        panic!("seed write failed")
    };

    let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let conflicted = Arc::new(tokio::sync::Notify::new());
    let mut conflicting = context.blob_handle.handler.clone();
    conflicting.storage = Arc::new(ConflictUntil {
        inner: context.blob_handle.handler.storage.clone(),
        release: release.clone(),
        conflicted: conflicted.clone(),
    });
    let conflicting_handle = BlobHandle {
        handler: conflicting,
    };

    let retrying = tokio::spawn(async move {
        let effect = BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket-a".to_string(),
            blob: stream_from_bytes(b"first"),
            key: "first.bin".to_string(),
            created_by: test_user_id(),
            size: None,
        };
        conflicting_handle
            .send_blob_effect(effect)
            .await
            .into_blob()
    });

    conflicted.notified().await;
    let second = BlobEffect::Write {
        resolved: ResolvedBackend::node_default(),
        bucket: "bucket-a".to_string(),
        blob: stream_from_bytes(b"second"),
        key: "second.bin".to_string(),
        created_by: test_user_id(),
        size: None,
    };
    let second_result = context
        .blob_handle
        .send_blob_effect(second)
        .await
        .into_blob();
    assert!(
        matches!(second_result, Ok(BlobEvent::WriteFinished { .. })),
        "same-bucket write should complete during peer backoff: {second_result:?}"
    );
    assert!(
        !retrying.is_finished(),
        "retrying write should still be awaiting backoff release"
    );

    release.store(true, std::sync::atomic::Ordering::Release);
    let first_result = retrying.await.expect("retrying task panicked");
    assert!(
        matches!(first_result, Ok(BlobEvent::WriteFinished { .. })),
        "retrying write should succeed once conflicts clear: {first_result:?}"
    );
    let backend = BackendRef::node_default();
    let load = bucket_load(&context.storage_handle, &backend, &first.storage_bucket).await;
    assert_eq!(load, 3);
}

#[tokio::test]
async fn hidden_bucket_registered() {
    let context = setup_blob_handle(5).await;

    assert!(matches!(
        (context
            .blob_handle
            .send_blob_effect(BlobEffect::SpoolHidden {
                namespace: Ulid::from_bytes([2u8; 16]),
                name: "partial".to_string(),
                created_by: test_user_id(),
                max_bytes: Some(0),
                deadline: None,
                blob: stream_from_bytes(b"x"),
            })
            .await)
            .as_blob(),
        Some(BlobEvent::Error(BlobError::SizeLimitExceeded { limit: 0 }))
    ));
    assert_eq!(
        keyspace_count(&context.storage_handle, BUCKET_STATS_DB).await,
        1
    );
}

#[tokio::test]
async fn full_bucket_unselectable() {
    let context = setup_blob_handle(2).await;
    let write = |key: &str| BlobEffect::Write {
        resolved: ResolvedBackend::node_default(),
        bucket: "bucket-a".to_string(),
        key: key.to_string(),
        created_by: test_user_id(),
        blob: stream_from_bytes(b"one"),
        size: None,
    };
    let Ok(BlobEvent::WriteFinished { location: first }) =
        (context.blob_handle.send_blob_effect(write("one.bin")).await).into_blob()
    else {
        panic!("first write failed")
    };
    assert_eq!(
        keyspace_count(&context.storage_handle, BUCKET_FREE_INDEX).await,
        1,
        "a bucket below its limit stays selectable"
    );
    let Ok(BlobEvent::WriteFinished { location: second }) =
        (context.blob_handle.send_blob_effect(write("two.bin")).await).into_blob()
    else {
        panic!("second write failed")
    };
    assert_eq!(first.storage_bucket, second.storage_bucket);
    assert_eq!(
        keyspace_count(&context.storage_handle, BUCKET_FREE_INDEX).await,
        0,
        "a full bucket leaves the free index in the reserving transaction"
    );
}

#[tokio::test]
async fn backfills_free_index() {
    // A bucket with room but no free index row, as from before the index, gains its row when
    // the handler starts, so the next write fills it instead of opening a new bucket. A row of a
    // bucket that is full under the limit of today goes.
    let context = setup_blob_handle(5).await;
    let mut full = BackendRef::node_default().key_bytes();
    full.push(0);
    full.extend_from_slice(&0u64.to_be_bytes());
    full.extend_from_slice(b"aruna-test-full");
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BUCKET_FREE_INDEX,
            key: full.into(),
            value: Vec::new().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    let mut key = BackendRef::node_default().key_bytes();
    key.push(0);
    key.extend_from_slice(b"aruna-test-old");
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BUCKET_STATS_DB,
            key: key.into(),
            value: 1u64.to_le_bytes().to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    let root = context._temp_dir.path().to_str().unwrap();
    let backends = single_backend(root, 5, BlobTimeoutConfig::default());
    let registry = BackendRegistry::new(backends, "default".to_string()).unwrap();
    let storage = context.storage_handle.clone();
    let net = NetHandle::new(local_net(), storage.clone()).await.unwrap();
    let restarted =
        BlobHandler::with_registry(registry, storage, net, EgressPolicy::strict(), None)
            .await
            .unwrap();

    assert_eq!(
        keyspace_count(&context.storage_handle, BUCKET_FREE_INDEX).await,
        1
    );
    let Ok(BlobEvent::WriteFinished { location }) = (restarted
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket-a".to_string(),
            key: "one.bin".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"one"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("write failed")
    };
    assert_eq!(location.storage_bucket, "aruna-test-old");
}

#[tokio::test]
async fn starts_fresh_bucket() {
    let context = setup_blob_handle(1).await;

    let Ok(BlobEvent::WriteFinished { location: first }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket-a".to_string(),
            key: "one.bin".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"one"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("first write failed")
    };

    let Ok(BlobEvent::WriteFinished { location: second }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket-a".to_string(),
            key: "two.bin".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"two"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("second write failed")
    };

    assert_ne!(first.storage_bucket, second.storage_bucket);
    assert_eq!(
        bucket_load(
            &context.storage_handle,
            &BackendRef::node_default(),
            &first.storage_bucket
        )
        .await,
        1
    );
    assert_eq!(
        bucket_load(
            &context.storage_handle,
            &BackendRef::node_default(),
            &second.storage_bucket
        )
        .await,
        1
    );
}

#[tokio::test]
async fn keeps_bucket_reusable() {
    let context = setup_blob_handle(1).await;

    let Ok(BlobEvent::WriteFinished { location: first }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket-a".to_string(),
            key: "one.bin".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"one"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("write failed")
    };

    let Ok(BlobEvent::DeleteFinished) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Delete {
            location: first.clone(),
        })
        .await)
        .into_blob()
    else {
        panic!("delete failed")
    };

    assert_eq!(
        bucket_load(
            &context.storage_handle,
            &BackendRef::node_default(),
            &first.storage_bucket
        )
        .await,
        0
    );

    let Ok(BlobEvent::WriteFinished { location: second }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket-a".to_string(),
            key: "two.bin".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"two"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("second write failed")
    };

    assert_eq!(first.storage_bucket, second.storage_bucket);
    assert_eq!(
        bucket_load(
            &context.storage_handle,
            &BackendRef::node_default(),
            &first.storage_bucket
        )
        .await,
        1
    );
}

#[tokio::test]
async fn excludes_part_bucket() {
    let context = setup_blob_handle(5).await;

    let Ok(BlobEvent::WriteFinished { location }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::WritePart {
            resolved: ResolvedBackend::node_default(),
            upload_id: Ulid::generate(),
            part_number: 1,
            created_by: test_user_id(),
            backend_upload: None,
            size: None,
            blob: stream_from_bytes(b"part"),
        })
        .await)
        .into_blob()
    else {
        panic!("multipart write failed")
    };

    assert_eq!(location.storage_bucket, "uploaded-parts");
    assert_eq!(
        bucket_load(
            &context.storage_handle,
            &BackendRef::node_default(),
            "uploaded-parts"
        )
        .await,
        0
    );
}

#[tokio::test]
async fn hidden_spool_roundtrip() {
    let context = setup_blob_handle(5).await;
    let namespace = Ulid::from_bytes([3u8; 16]);
    let Ok(BlobEvent::HiddenSpooled {
        location,
        blake3,
        size,
    }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::SpoolHidden {
            namespace,
            name: "input.zip".to_string(),
            created_by: test_user_id(),
            max_bytes: Some(16),
            deadline: None,
            blob: stream_from_bytes(b"hidden"),
        })
        .await)
        .into_blob()
    else {
        panic!("hidden spool failed")
    };

    assert_eq!(size, 6);
    assert_eq!(blake3, *blake3::hash(b"hidden").as_bytes());
    assert!(
        location
            .backend_path
            .starts_with(&format!("_jobs/{namespace}/input.zip_"))
    );
    assert_eq!(
        keyspace_count(&context.storage_handle, BLOB_LOCATIONS_KEYSPACE).await,
        0
    );
    assert_eq!(
        keyspace_count(&context.storage_handle, PATHS_INDEX_KEYSPACE).await,
        0
    );

    let Ok(BlobEvent::HiddenListed { entries, .. }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::ListHidden {
            namespace: Some(namespace),
            cursor: None,
        })
        .await)
        .into_blob()
    else {
        panic!("hidden list failed")
    };
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].key, HiddenBlobKey::try_from(&location).unwrap());

    let Ok(BlobEvent::HiddenRead { blob, stream_size }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::ReadHiddenRange {
            location: location.clone(),
            range: 1..4,
        })
        .await)
        .into_blob()
    else {
        panic!("hidden read failed")
    };
    let chunks: Vec<bytes::Bytes> = blob.try_collect().await.unwrap();
    assert_eq!(stream_size, 3);
    assert_eq!(chunks.concat(), b"idd");

    assert!(matches!(
        (context
            .blob_handle
            .send_blob_effect(BlobEffect::ReadHiddenRange {
                location: location.clone(),
                range: 0..7,
            })
            .await)
            .as_blob(),
        Some(BlobEvent::Error(BlobError::ReadError(_)))
    ));

    let Ok(BlobEvent::HiddenDeleted) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::DeleteHidden {
            key: HiddenBlobKey::try_from(&location).unwrap(),
        })
        .await)
        .into_blob()
    else {
        panic!("hidden delete failed")
    };
    let Ok(BlobEvent::HiddenListed { entries, .. }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::ListHidden {
            namespace: Some(namespace),
            cursor: None,
        })
        .await)
        .into_blob()
    else {
        panic!("hidden list failed")
    };
    assert!(entries.is_empty());
}

#[tokio::test]
async fn hidden_spool_limits() {
    let context = setup_blob_handle(5).await;
    let namespace = Ulid::from_bytes([5u8; 16]);
    let Ok(BlobEvent::HiddenSpooled { location, .. }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::SpoolHidden {
            namespace,
            name: "seed".to_string(),
            created_by: test_user_id(),
            max_bytes: None,
            deadline: None,
            blob: stream_from_bytes(b"seed"),
        })
        .await)
        .into_blob()
    else {
        panic!("seed spool failed")
    };
    let _ = context
        .blob_handle
        .send_blob_effect(BlobEffect::DeleteHidden {
            key: HiddenBlobKey::try_from(&location).unwrap(),
        })
        .await;

    assert!(matches!(
        (context
            .blob_handle
            .send_blob_effect(BlobEffect::SpoolHidden {
                namespace,
                name: "limited".to_string(),
                created_by: test_user_id(),
                max_bytes: Some(3),
                deadline: None,
                blob: stream_from_bytes(b"four"),
            })
            .await)
            .as_blob(),
        Some(BlobEvent::Error(BlobError::SizeLimitExceeded { limit: 3 }))
    ));
    let Ok(BlobEvent::HiddenListed { entries, .. }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::ListHidden {
            namespace: Some(namespace),
            cursor: None,
        })
        .await)
        .into_blob()
    else {
        panic!("hidden list failed")
    };
    assert!(entries.is_empty());
}

fn local_spool(size: u64, range: Option<std::ops::Range<u64>>, bytes: &[u8]) -> BlobEffect {
    BlobEffect::SpoolLocal {
        size,
        deadline: None,
        range,
        blob: stream_from_bytes(bytes),
    }
}

// A local spool answers the hashes of every byte and streams only the range; its budget is held
// until that stream ends.
#[tokio::test]
async fn local_spool_range() {
    let context = setup_blob_handle(5).await;
    let budget = context.blob_handle.handler.spool_budget.clone();
    let full = budget.available_permits();
    let Ok(BlobEvent::LocalSpooled { hashes, size, blob }) = (context
        .blob_handle
        .send_blob_effect(local_spool(4, Some(1..3), b"four"))
        .await)
        .into_blob()
    else {
        panic!("local spool failed")
    };
    assert_eq!(size, 4);
    assert_eq!(
        hashes.get(HASH_BLAKE3),
        Some(&blake3::hash(b"four").as_bytes().to_vec())
    );
    assert_eq!(budget.available_permits(), full - 1);
    let served: Vec<bytes::Bytes> = blob.try_collect().await.unwrap();
    assert_eq!(served.concat(), b"ou");
    assert_eq!(budget.available_permits(), full);
}

// A stream longer or shorter than announced is refused, and the refused spool frees its budget.
#[tokio::test]
async fn local_spool_length() {
    let context = setup_blob_handle(5).await;
    let budget = context.blob_handle.handler.spool_budget.clone();
    let full = budget.available_permits();
    for bytes in [&b"fours"[..], &b"for"[..]] {
        assert!(matches!(
            (context
                .blob_handle
                .send_blob_effect(local_spool(4, None, bytes))
                .await)
                .as_blob(),
            Some(BlobEvent::Error(BlobError::IntegrityCheckFailed(_)))
        ));
    }
    assert!(matches!(
        (context
            .blob_handle
            .send_blob_effect(local_spool(4, Some(2..5), b"four"))
            .await)
            .as_blob(),
        Some(BlobEvent::Error(BlobError::ReadError(_)))
    ));
    tokio::time::timeout(Duration::from_secs(30), async {
        while budget.available_permits() < full {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a refused spool must free its budget");
}

// A dropped stream frees the budget; a full budget refuses at once, an oversized spool for good.
#[tokio::test]
async fn local_spool_budget() {
    let context = setup_blob_handle(5).await;
    let budget = context.blob_handle.handler.spool_budget.clone();
    let full = budget.available_permits();
    let Ok(BlobEvent::LocalSpooled { blob, .. }) = (context
        .blob_handle
        .send_blob_effect(local_spool(4, None, b"four"))
        .await)
        .into_blob()
    else {
        panic!("local spool failed")
    };
    drop(blob);
    assert_eq!(budget.available_permits(), full);

    let held = budget
        .clone()
        .try_acquire_many_owned(u32::try_from(full).unwrap())
        .unwrap();
    assert!(matches!(
        (context
            .blob_handle
            .send_blob_effect(local_spool(4, None, b"four"))
            .await)
            .as_blob(),
        Some(BlobEvent::Error(BlobError::SpoolBudgetExhausted { .. }))
    ));
    drop(held);
    let limit = super::runtime::SPOOL_BUDGET_MIB as u64 * 1024 * 1024;
    assert_eq!(
        context
            .blob_handle
            .send_blob_effect(local_spool(limit + 1, None, b"four"))
            .await,
        Event::blob(BlobEvent::Error(BlobError::SpoolTooLarge { limit }))
    );
}

// A node without a spool directory refuses to spool instead of falling back to another place.
#[tokio::test]
async fn local_spool_unconfigured() {
    let temp_dir = tempdir().unwrap();
    let temp_root = temp_dir.path().to_str().unwrap().to_string();
    let storage_handle = storage::worker::FjallStorage::open(&temp_root).unwrap();
    let net_handle = NetHandle::new(local_net(), storage_handle.clone())
        .await
        .unwrap();
    let config = BackendConfig {
        backend_type: Backend::FileSystem,
        root: format!("{temp_root}/blobstore"),
        service_config: HashMap::new(),
        bucket_prefix: None,
        max_bucket_size: None,
        multipart_bucket: Some("uploaded-parts".to_string()),
        timeouts: BlobTimeoutConfig::default(),
    };
    let blob_handle = BlobHandler::new(config, storage_handle, net_handle)
        .await
        .unwrap();
    assert!(matches!(
        (blob_handle
            .send_blob_effect(local_spool(4, None, b"four"))
            .await)
            .as_blob(),
        Some(BlobEvent::Error(BlobError::WriteError(_)))
    ));
}

#[tokio::test]
async fn sweeps_demoted_backend() {
    // A changed default must not hide the old backend's crash leftovers.
    let temp_dir = tempdir().unwrap();
    let temp_root = temp_dir.path().to_str().unwrap().to_string();
    let storage_handle = storage::worker::FjallStorage::open(&temp_root).unwrap();
    storage_handle.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let net_handle = NetHandle::new(local_net(), storage_handle.clone())
        .await
        .unwrap();
    let backends = std::collections::BTreeMap::from([
        (
            "hot".to_string(),
            std::sync::Arc::new(NodeBackend::new(
                filesystem_backend(&format!("{temp_root}/hot"), "hot-", "hot-parts"),
                None,
            )),
        ),
        (
            "cold".to_string(),
            std::sync::Arc::new(NodeBackend::new(
                filesystem_backend(&format!("{temp_root}/cold"), "cold-", "cold-parts"),
                None,
            )),
        ),
    ]);

    let namespace = Ulid::from_bytes([9u8; 16]);
    let before = BlobHandler::with_registry(
        BackendRegistry::new(backends.clone(), "hot".to_string()).unwrap(),
        storage_handle.clone(),
        net_handle.clone(),
        EgressPolicy::loopback(),
        None,
    )
    .await
    .unwrap();
    let Ok(BlobEvent::HiddenSpooled { location, .. }) = (before
        .send_blob_effect(BlobEffect::SpoolHidden {
            namespace,
            name: "leftover".to_string(),
            created_by: test_user_id(),
            max_bytes: None,
            deadline: None,
            blob: stream_from_bytes(b"leftover"),
        })
        .await)
        .into_blob()
    else {
        panic!("hidden spool failed")
    };
    assert_eq!(location.backend, BackendRef::Node("hot".to_string()));

    let after = BlobHandler::with_registry(
        BackendRegistry::new(backends, "cold".to_string()).unwrap(),
        storage_handle,
        net_handle,
        EgressPolicy::loopback(),
        None,
    )
    .await
    .unwrap();
    let Ok(BlobEvent::HiddenListed { entries, .. }) = (after
        .send_blob_effect(BlobEffect::ListHidden {
            namespace: Some(namespace),
            cursor: None,
        })
        .await)
        .into_blob()
    else {
        panic!("hidden list failed")
    };

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].key, HiddenBlobKey::try_from(&location).unwrap());
}

// A backend the file no longer names serves the files in its folder and changes nothing: cleanup
// is refused as on a missing backend, and none of its buckets joins the free index.
#[tokio::test]
async fn retired_only_reads() {
    let context = setup_blob_handle(5).await;
    let write = BlobEffect::Write {
        resolved: ResolvedBackend::node_default(),
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        created_by: test_user_id(),
        blob: stream_from_bytes(b"stored"),
        size: None,
    };
    let event = context.blob_handle.send_blob_effect(write).await;
    let Ok(BlobEvent::WriteFinished { location }) = event.into_blob() else {
        panic!("write failed")
    };
    let (storage, mut key) = (&context.storage_handle, location.backend.key_bytes());
    key.extend(b"\0aruna-test-old");
    let old_bucket = StorageEffect::Write {
        key_space: BUCKET_STATS_DB,
        key: key.into(),
        value: 1u64.to_le_bytes().to_vec().into(),
        txn_id: None,
    };
    storage.send_storage_effect(old_bucket).await;
    let indexed = keyspace_count(storage, BUCKET_FREE_INDEX).await;

    let root = context._temp_dir.path().to_str().unwrap();
    let former = &single_backend(root, 5, BlobTimeoutConfig::default())["default"];
    let local = filesystem_backend(&format!("{root}/local"), "local-", "local-parts");
    let local = ("local".to_string(), Arc::new(NodeBackend::new(local, None)));
    let registry = BackendRegistry::new([local].into(), "local".to_string()).unwrap();
    let registry = registry.with_retired("default", former.config.clone());
    let net = NetHandle::new(local_net(), storage.clone()).await.unwrap();
    let policy = EgressPolicy::strict();
    let retired = BlobHandler::with_registry(registry, storage.clone(), net, policy, None);
    let retired = retired.await.unwrap();
    let rows = keyspace_count(storage, BUCKET_FREE_INDEX).await;
    assert_eq!(rows, indexed);
    let elsewhere = BackendLocation {
        root: format!("{root}/other"),
        ..location.clone()
    };
    for refused in [
        BlobEffect::Delete {
            location: location.clone(),
        },
        BlobEffect::Read {
            location: elsewhere,
        },
    ] {
        let event = retired.send_blob_effect(refused).await.into_blob().unwrap();
        assert!(
            matches!(event, BlobEvent::Error(BlobError::UnknownBackend(name)) if name == "node:default")
        );
    }
    let event = retired.send_blob_effect(BlobEffect::Read { location });
    let event = event.await.into_blob().unwrap();
    assert!(matches!(event, BlobEvent::ReadFinished { .. }));
}

#[tokio::test]
async fn range_passes_writes() {
    // Import readers fetch hidden ranges while a write consumes their payload.
    let context = setup_blob_handle(5).await;
    let namespace = Ulid::from_bytes([6u8; 16]);
    let Ok(BlobEvent::HiddenSpooled { location, .. }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::SpoolHidden {
            namespace,
            name: "source".to_string(),
            created_by: test_user_id(),
            max_bytes: None,
            deadline: None,
            blob: stream_from_bytes(b"source"),
        })
        .await)
        .into_blob()
    else {
        panic!("source spool failed")
    };
    let (body_sender, body_receiver) =
        tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(1);
    let body_receiver = std::sync::Arc::new(std::sync::Mutex::new(body_receiver));
    let (started_sender, started_receiver) = tokio::sync::oneshot::channel();
    let started_sender = std::sync::Arc::new(std::sync::Mutex::new(Some(started_sender)));
    let body = BackendStream::new(futures::stream::poll_fn(move |context| {
        if let Some(sender) = started_sender.lock().unwrap().take() {
            let _ = sender.send(());
        }
        let mut receiver = body_receiver.lock().unwrap();
        std::pin::Pin::new(&mut *receiver).poll_recv(context)
    }));
    let write_handle = context.blob_handle.clone();
    let write_task = tokio::spawn(async move {
        write_handle
            .send_blob_effect(BlobEffect::Write {
                resolved: ResolvedBackend::node_default(),
                bucket: "target".to_string(),
                key: "object".to_string(),
                created_by: test_user_id(),
                blob: body,
                size: None,
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(30), started_receiver)
        .await
        .expect("blob write did not start")
        .unwrap();

    let event = tokio::time::timeout(
        Duration::from_secs(30),
        context
            .blob_handle
            .send_blob_effect(BlobEffect::ReadHiddenRange {
                location,
                range: 0..6,
            }),
    )
    .await
    .expect("hidden range read deadlocked");
    let Ok(BlobEvent::HiddenRead { blob, .. }) = event.into_blob() else {
        panic!("hidden range read failed")
    };
    let chunks: Vec<bytes::Bytes> = blob.try_collect().await.unwrap();
    assert_eq!(chunks.concat(), b"source");

    body_sender
        .send(Ok(bytes::Bytes::from_static(b"target")))
        .await
        .unwrap();
    drop(body_sender);
    assert!(matches!(
        (tokio::time::timeout(Duration::from_secs(30), write_task)
            .await
            .expect("blob write did not finish")
            .unwrap())
        .as_blob(),
        Some(BlobEvent::WriteFinished { .. })
    ));
}

#[tokio::test]
async fn reports_range_size() {
    // Range reads must announce the bytes they yield, not zero.
    let context = setup_blob_handle(16).await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::WriteFinished { location } = handler
        .write_blob(
            "bucket",
            "object.bin",
            ResolvedBackend::node_default(),
            test_user_id(),
            stream_from_bytes(b"0123456789"),
        )
        .await
    else {
        panic!("blob write failed")
    };

    let BlobEvent::ReadFinished { blob, stream_size } =
        handler.read_blob_range(location.clone(), 2..5).await
    else {
        panic!("range read failed")
    };
    assert_eq!(stream_size, 3);
    let chunks: Vec<bytes::Bytes> = blob.try_collect().await.unwrap();
    assert_eq!(chunks.concat(), b"234");

    let BlobEvent::ReadFinished { stream_size, .. } = handler.read_blob_range(location, ..).await
    else {
        panic!("open range read failed")
    };
    assert_eq!(stream_size, 10);
}

#[tokio::test]
async fn reads_empty_blob() {
    // A zero-length object must round-trip instead of being rejected as absent.
    let context = setup_blob_handle(16).await;
    let handler = context.blob_handle.handler.clone();

    let BlobEvent::WriteFinished { location } = handler
        .write_blob(
            "bucket",
            "empty.bin",
            ResolvedBackend::node_default(),
            test_user_id(),
            stream_from_bytes(b""),
        )
        .await
    else {
        panic!("empty write failed")
    };

    assert_eq!(location.blob_size, 0);
    let BlobEvent::ReadFinished { blob, stream_size } = handler.read_blob(location).await else {
        panic!("empty read failed")
    };
    assert_eq!(stream_size, 0);
    let chunks: Vec<bytes::Bytes> = blob.try_collect().await.unwrap();
    assert!(chunks.concat().is_empty());
}

#[tokio::test]
async fn keeps_storage_cause() {
    // The storage reason must reach the blob error, not be flattened into a
    // fixed message that hides why the transaction never started.
    let context = setup_blob_handle(4).await;
    context.storage_handle.close_writes();
    let handler = context.blob_handle.handler.clone();

    let error = handler
        .clear_marker(&make_test_location())
        .await
        .unwrap_err();

    assert!(
        error
            .to_string()
            .contains(&StorageError::Closed.to_string()),
        "storage cause missing: {error}"
    );
}

#[tokio::test]
async fn interlocked_writes_complete() {
    // Each body yields only once both writes stream concurrently; the old
    // sequential effect loop deadlocked here.
    let context = setup_blob_handle(16).await;
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let mut tasks = Vec::new();
    for index in 0..2 {
        let handle = context.blob_handle.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            let body = BackendStream::new(futures::stream::once(async move {
                barrier.wait().await;
                Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"payload"))
            }));
            handle
                .send_blob_effect(BlobEffect::Write {
                    resolved: ResolvedBackend::node_default(),
                    bucket: "bucket".to_string(),
                    key: format!("object-{index}"),
                    created_by: test_user_id(),
                    blob: body,
                    size: None,
                })
                .await
        }));
    }
    for task in tasks {
        let event = tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("write starved")
            .unwrap();
        assert!(matches!(
            event.as_blob(),
            Some(BlobEvent::WriteFinished { .. })
        ));
    }
}

#[tokio::test]
async fn tracks_concurrent_loads() {
    // Racing writes into one backend bucket must not lose load increments.
    let context = setup_blob_handle(64).await;
    let Ok(BlobEvent::WriteFinished { location }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket".to_string(),
            key: "seed".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"seed"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("seed write failed")
    };
    let writers = 8;
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(writers));
    let mut tasks = Vec::new();
    for index in 0..writers {
        let handle = context.blob_handle.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            let body = BackendStream::new(futures::stream::once(async move {
                barrier.wait().await;
                Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"payload"))
            }));
            handle
                .send_blob_effect(BlobEffect::Write {
                    resolved: ResolvedBackend::node_default(),
                    bucket: "bucket".to_string(),
                    key: format!("object-{index}"),
                    created_by: test_user_id(),
                    blob: body,
                    size: None,
                })
                .await
        }));
    }
    for task in tasks {
        let event = tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("write starved")
            .unwrap();
        assert!(matches!(
            event.as_blob(),
            Some(BlobEvent::WriteFinished { .. })
        ));
    }
    let load = bucket_load(
        &context.storage_handle,
        &BackendRef::node_default(),
        &location.storage_bucket,
    )
    .await;
    assert_eq!(load, 1 + writers as u64);
}

#[tokio::test]
async fn dispatches_staging_source() {
    let context = setup_blob_handle(1).await;

    let event = context
        .blob_handle
        .send_staging_effect(StagingSourceEffect::Head {
            access: ResolvedSourceAccess::OpenDal {
                kind: SourceConnectorKind::Http,
                config: HashMap::from([(
                    "endpoint".to_string(),
                    "https://missing.example.org".to_string(),
                )]),
                path: "not-found".to_string(),
                version: None,
            },
        })
        .await;

    assert!(matches!(
        event.as_staging(),
        Some(StagingSourceEvent::Error { .. }) | Some(StagingSourceEvent::HeadResult { .. })
    ));
}

#[tokio::test]
async fn assigns_distinct_ids() {
    let context = setup_blob_handle(1).await;
    let handler = context.blob_handle.handler.clone();
    let (net_a, _dir_a, net_b, _dir_b) = connected_stream_pair().await;
    let peer_id = net_b.node_id();
    let available = handler.connection_slots.available_permits();

    let stream_a = net_a.open_stream(peer_id, Alpn::Bao).await.unwrap();
    let stream_b = net_a.open_stream(peer_id, Alpn::Bao).await.unwrap();

    let id_a = handler
        .add_connection(None, peer_id, stream_a)
        .await
        .unwrap();
    let id_b = handler
        .add_connection(None, peer_id, stream_b)
        .await
        .unwrap();

    assert!(!id_a.is_nil());
    assert!(!id_b.is_nil());
    assert_ne!(id_a, id_b);
    assert_eq!(handler.connection_slots.available_permits(), available - 2);

    handler.close_connection(id_a).await;
    assert!(handler.connection_handle(id_a).await.is_err());
    assert!(handler.connection_handle(id_b).await.is_ok());
    assert_eq!(handler.connection_slots.available_permits(), available - 1);
    handler.close_connection(id_b).await;
    assert_eq!(handler.connection_slots.available_permits(), available);

    net_a.shutdown().await;
    net_b.shutdown().await;
}

struct StreamCapture(tokio::sync::mpsc::UnboundedSender<(Alpn, BiStream, NodeId)>);

#[async_trait]
impl InboundEventHandler for StreamCapture {
    async fn handle_incoming_stream(&self, alpn: Alpn, stream: BiStream, node_id: NodeId) {
        self.0.send((alpn, stream, node_id)).unwrap();
    }
}

#[tokio::test]
async fn same_node_connection() {
    let context = setup_blob_handle(1).await;
    let handler = context.blob_handle.handler.clone();
    let (stream_tx, mut stream_rx) = tokio::sync::mpsc::unbounded_channel();
    handler
        .net
        .set_inbound_handler(Arc::new(StreamCapture(stream_tx)));
    let local = handler.net.node_id();

    let BlobEvent::ConnectionEstablished { stream_id } = handler.open_connection(local).await
    else {
        panic!("connection to the local node is refused");
    };
    let (alpn, inbound, peer) = tokio::time::timeout(Duration::from_secs(5), stream_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(alpn, Alpn::Bao);
    assert_eq!(peer, local);
    let inbound_id = handler.add_connection(None, peer, inbound).await.unwrap();

    assert!(matches!(
        handler.send_message(stream_id, b"manifest".to_vec()).await,
        BlobEvent::MessageSent { .. }
    ));
    assert!(matches!(
        handler.read_message(inbound_id).await,
        BlobEvent::MessageReceived { payload, .. } if payload == b"manifest"
    ));
    assert!(matches!(
        handler.send_message(inbound_id, b"ack".to_vec()).await,
        BlobEvent::MessageSent { .. }
    ));
    assert!(matches!(
        handler.read_message(stream_id).await,
        BlobEvent::MessageReceived { payload, .. } if payload == b"ack"
    ));

    handler.close_connection(stream_id).await;
    assert!(matches!(
        handler.read_message(inbound_id).await,
        BlobEvent::Error(_)
    ));
    handler.close_connection(inbound_id).await;
}

#[tokio::test]
async fn peer_connection_limit() {
    let context = setup_blob_handle(1).await;
    let handler = context.blob_handle.handler.clone();
    let (net_a, _dir_a, net_b, _dir_b) = connected_stream_pair().await;
    let peer_id = net_b.node_id();
    let mut stream_ids = Vec::new();

    for _ in 0..super::PEER_CONNECTIONS {
        let stream = net_a.open_stream(peer_id, Alpn::Bao).await.unwrap();
        stream_ids.push(handler.add_connection(None, peer_id, stream).await.unwrap());
    }
    let stream = net_a.open_stream(peer_id, Alpn::Bao).await.unwrap();
    assert!(matches!(
        handler.add_connection(None, peer_id, stream).await,
        Err(BlobError::ConnectionFailed(message)) if message.contains("peer blob connection limit")
    ));

    for stream_id in stream_ids {
        handler.close_connection(stream_id).await;
    }
    net_a.shutdown().await;
    net_b.shutdown().await;
}

#[tokio::test]
async fn connection_limit() {
    let context = setup_blob_handle(1).await;
    let handler = context.blob_handle.handler.clone();
    let (net_a, _dir_a, net_b, _dir_b) = connected_stream_pair().await;
    let peer_id = net_b.node_id();
    let held = (0..super::CONNECTION_SLOTS)
        .map(|_| {
            handler
                .connection_slots
                .clone()
                .try_acquire_owned()
                .unwrap()
        })
        .collect::<Vec<_>>();

    let stream = net_a.open_stream(peer_id, Alpn::Bao).await.unwrap();
    assert!(matches!(
        handler.add_connection(None, peer_id, stream).await,
        Err(BlobError::ConnectionFailed(message)) if message.contains("blob connection limit")
    ));
    drop(held);
    net_a.shutdown().await;
    net_b.shutdown().await;
}

#[tokio::test]
async fn rejects_invalid_connections() {
    let context = setup_blob_handle(1).await;
    let handler = context.blob_handle.handler.clone();
    let (net_a, _dir_a, net_b, _dir_b) = connected_stream_pair().await;
    let peer_id = net_b.node_id();

    let explicit = Ulid::generate();
    let stream = net_a.open_stream(peer_id, Alpn::Bao).await.unwrap();
    let id = handler
        .add_connection(Some(explicit), peer_id, stream)
        .await
        .unwrap();
    assert_eq!(id, explicit);

    let duplicate = net_a.open_stream(peer_id, Alpn::Bao).await.unwrap();
    assert!(matches!(
        handler
            .add_connection(Some(explicit), peer_id, duplicate)
            .await,
        Err(BlobError::ConnectionFailed(_))
    ));

    let nil_stream = net_a.open_stream(peer_id, Alpn::Bao).await.unwrap();
    assert!(matches!(
        handler
            .add_connection(Some(Ulid::nil()), peer_id, nil_stream)
            .await,
        Err(BlobError::ConnectionFailed(_))
    ));

    net_a.shutdown().await;
    net_b.shutdown().await;
}

#[tokio::test]
async fn reports_finalization_failure() {
    let context = setup_blob_handle(1).await;
    let handler = context.blob_handle.handler.clone();
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "finalization-bucket".to_string(),
        backend_path: format!("obj/{}", Ulid::generate()),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: test_user_id(),
        created_at: SystemTime::now(),
        staging: false,
        partial: false,
        blob_size: 0,
        hashes: HashMap::new(),
    };

    let (operator, aborts) = failing_close::operator_with_aborts();
    let event = handler
        .write_stream(location.clone(), operator, stream_from_bytes(b"payload"))
        .await;

    assert!(
        matches!(
            event,
            BlobEvent::Error(BlobError::WriteCleanup { location: ref actual, .. })
                if *actual == location
        ),
        "close failure must surface as an error, got {event:?}"
    );
    assert_eq!(
        bucket_load(
            &context.storage_handle,
            &BackendRef::node_default(),
            &location.storage_bucket
        )
        .await,
        0
    );
    assert_eq!(aborts.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn failed_write_cleans() {
    let context = setup_blob_handle(1).await;
    let root = tempdir().unwrap();
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: root.path().to_str().unwrap().to_string(),
        storage_bucket: "bucket".to_string(),
        backend_path: "partial.bin".to_string(),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: test_user_id(),
        created_at: SystemTime::now(),
        staging: false,
        partial: false,
        blob_size: 0,
        hashes: HashMap::new(),
    };
    let operator = crate::opendal::init_operator(
        Backend::FileSystem,
        HashMap::from([(
            "root".to_string(),
            root.path().to_str().unwrap().to_string(),
        )]),
        &crate::egress::EgressGuard::new(aruna_core::egress::EgressPolicy::loopback()).unwrap(),
    )
    .unwrap();
    let blob = BackendStream::new(futures::stream::iter([
        Ok(bytes::Bytes::from_static(b"partial")),
        Err(std::io::Error::other("injected stream failure")),
    ]));

    let event = context
        .blob_handle
        .handler
        .write_stream(location.clone(), operator, blob)
        .await;

    assert!(matches!(
        event,
        BlobEvent::Error(BlobError::StreamFailed(_))
    ));
    assert!(
        !std::path::Path::new(&location.get_full_path().unwrap()).exists(),
        "partial filesystem target remains"
    );
}

#[tokio::test]
async fn compose_part_sizes() {
    // Each input part, whatever its size, must become exactly one backend part.
    let context = setup_blob_handle(128 * 1024 * 1024).await;
    let handler = context.blob_handle.handler.clone();

    for (input, output) in [
        (vec![16, 16, 7], vec![16, 16, 7]),
        (vec![5, 5, 1], vec![5, 5, 1]),
        (vec![5, 16, 8], vec![5, 16, 8]),
        (vec![9, 6, 12, 2], vec![9, 6, 12, 2]),
        (vec![0], Vec::new()),
        (Vec::new(), Vec::new()),
    ] {
        let upload_id = Ulid::generate();
        let mut parts = Vec::new();
        for (index, size) in input.into_iter().enumerate() {
            let payload = vec![index as u8; size * 1024 * 1024];
            let BlobEvent::WriteFinished { location } = handler
                .write_blob_part(
                    MultipartPartKey::new(upload_id, (index + 1) as u16),
                    ResolvedBackend::node_default(),
                    test_user_id(),
                    stream_from_bytes(&payload),
                )
                .await
            else {
                panic!("part write failed")
            };
            parts.push(location);
        }

        for backend in [
            BackendRef::node_default(),
            BackendRef::Group(Ulid::generate()),
        ] {
            let target = BackendLocation {
                backend,
                ..make_test_location()
            };
            let (operator, sizes) = failing_close::operator_with_sizes();
            let event = handler
                .compose_parts(
                    target,
                    operator,
                    parts.clone(),
                    None,
                    Compression::Off,
                    (false, None),
                )
                .await;
            assert!(matches!(
                event,
                BlobEvent::Error(BlobError::WriteCleanup { .. })
            ));
            assert_eq!(
                *sizes.lock().unwrap(),
                output
                    .iter()
                    .map(|size| size * 1024 * 1024)
                    .collect::<Vec<_>>()
            );
        }
    }
}

#[tokio::test]
async fn compose_streams_chunks() {
    // A chunked composition never holds more than one chunk, whatever the part sizes are.
    let context = setup_blob_handle(128 * 1024 * 1024).await;
    let handler = context.blob_handle.handler.clone();
    let upload_id = Ulid::generate();
    let mut parts = Vec::new();
    for (index, size) in [9usize, 6, 3].into_iter().enumerate() {
        let payload = vec![index as u8; size * 1024 * 1024];
        let BlobEvent::WriteFinished { location } = handler
            .write_blob_part(
                MultipartPartKey::new(upload_id, (index + 1) as u16),
                ResolvedBackend::node_default(),
                test_user_id(),
                stream_from_bytes(&payload),
            )
            .await
        else {
            panic!("part write failed")
        };
        parts.push(location);
    }
    let chunk = 8 * 1024 * 1024;
    let (operator, sizes) = failing_close::operator_with_sizes();

    handler
        .compose_parts(
            make_test_location(),
            operator,
            parts,
            Some(chunk),
            Compression::Off,
            (false, None),
        )
        .await;

    let sizes = sizes.lock().unwrap();
    assert!(sizes.iter().all(|size| *size <= chunk), "{sizes:?}");
    assert_eq!(sizes.iter().sum::<usize>(), 18 * 1024 * 1024);
}

#[test]
fn compose_chunk_limits() {
    let tib = 1024u64.pow(4);
    assert_eq!(compose_chunk(&Backend::S3, 5 * tib, false), None);
    assert_eq!(
        compose_chunk(&Backend::Group(GroupBackendKind::S3), tib, false),
        None
    );
    assert_eq!(
        compose_chunk(&Backend::FileSystem, 1024, false),
        Some(GROUP_WRITE_CHUNK)
    );
    for (backend, limit) in [
        (Backend::Group(GroupBackendKind::B2), 10_000),
        (Backend::Group(GroupBackendKind::Gcs), 10_000),
        (Backend::Group(GroupBackendKind::Azblob), 50_000),
    ] {
        let chunk = compose_chunk(&backend, 5 * tib, false).unwrap() as u64;
        assert!((5 * tib).div_ceil(chunk) <= limit);
        assert!(chunk < 1024 * 1024 * 1024);
    }
    // Frames do not follow the input parts, so S3 streams them in chunks.
    let chunk = compose_chunk(&Backend::S3, 5 * tib, true).unwrap() as u64;
    assert!((5 * tib + 5 * tib / 1024).div_ceil(chunk) <= 10_000);
    assert_eq!(
        compose_chunk(&Backend::S3, 1024, true),
        Some(GROUP_WRITE_CHUNK)
    );
}

#[tokio::test]
async fn compose_timeout_deletes() {
    // A compose write dropped by its idle timeout must never be polled again by cleanup.
    let context = setup_context(TestContextSetup::Single {
        max_bucket_size: 1024 * 1024,
        timeouts: BlobTimeoutConfig {
            transfer_idle_timeout: Duration::from_secs(1),
            ..BlobTimeoutConfig::default()
        },
    })
    .await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::WriteFinished { location: part } = handler
        .write_blob_part(
            MultipartPartKey::new(Ulid::generate(), 1),
            ResolvedBackend::node_default(),
            test_user_id(),
            stream_from_bytes(b"part"),
        )
        .await
    else {
        panic!("part write failed")
    };
    let (operator, delete_calls, writer) = failing_cleanup::pending_operator();

    let event = handler
        .compose_parts(
            make_test_location(),
            operator,
            vec![part],
            None,
            Compression::Off,
            (false, None),
        )
        .await;

    assert!(matches!(
        event,
        BlobEvent::Error(BlobError::WriteCleanup { .. })
    ));
    assert_eq!(writer.aborts.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(delete_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn compose_close_fails() {
    let context = setup_blob_handle(5).await;
    let handler = context.blob_handle.handler.clone();

    let Ok(BlobEvent::WriteFinished { location: part }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket-a".to_string(),
            key: "part.bin".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"part-data"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("part write failed")
    };

    let target = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "compose-target".to_string(),
        backend_path: format!("obj/{}", Ulid::generate()),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: test_user_id(),
        created_at: SystemTime::now(),
        staging: false,
        partial: false,
        blob_size: 0,
        hashes: HashMap::new(),
    };

    let (operator, aborts) = failing_close::operator_with_aborts();
    let event = handler
        .compose_parts(
            target.clone(),
            operator,
            vec![part],
            None,
            Compression::Off,
            (false, None),
        )
        .await;

    assert!(
        matches!(
            event,
            BlobEvent::Error(BlobError::WriteCleanup { location: ref actual, .. })
                if *actual == target
        ),
        "compose close failure must surface as an error, got {event:?}"
    );
    assert_eq!(
        bucket_load(
            &context.storage_handle,
            &BackendRef::node_default(),
            &target.storage_bucket
        )
        .await,
        0
    );
    assert_eq!(aborts.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn replication_close_fails() {
    let (operator, aborts) = failing_close::operator_with_aborts();
    let mut writer = crate::bao_tree::OpenDalWriter::new(
        &operator,
        ("obj/replica", 1024),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    iroh_io::AsyncSliceWriter::write_bytes_at(&mut writer, 0, bytes::Bytes::from_static(b"data"))
        .await
        .unwrap();

    let error = writer.finalize().await.unwrap_err();
    assert!(matches!(
        error,
        BlobError::WriteError(message) if message.contains("injected finalization failure")
    ));
    assert_eq!(aborts.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn compose_cleanup_error() {
    let context = setup_blob_handle(5).await;
    let target = make_test_location();
    let (operator, delete_calls) = failing_cleanup::operator_with_deletes();
    let event = context
        .blob_handle
        .handler
        .compose_parts(
            target.clone(),
            operator,
            Vec::new(),
            None,
            Compression::Off,
            (false, None),
        )
        .await;

    let BlobEvent::Error(BlobError::WriteCleanup { location, .. }) = event else {
        panic!("unresolved compose cleanup must retain its location");
    };
    assert_eq!(location, target);
    assert_eq!(delete_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn write_cleanup_error() {
    let context = setup_blob_handle(5).await;
    let location = make_test_location();
    let (operator, delete_calls) = failing_cleanup::operator_with_deletes();
    let event = context
        .blob_handle
        .handler
        .write_stream(location.clone(), operator, stream_from_bytes(b"payload"))
        .await;

    let BlobEvent::Error(BlobError::WriteCleanup {
        location: actual, ..
    }) = event
    else {
        panic!("uncertain write cleanup must retain its location");
    };
    assert_eq!(actual, location);
    assert_eq!(delete_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn abandoned_writer_deletes() {
    // A writer whose future a timeout dropped must not be polled again, so the
    // partial object is removed by path instead.
    let context = setup_blob_handle(5).await;
    let (operator, delete_calls) = failing_cleanup::operator_with_deletes();

    let mut aborted = operator.writer("obj/aborted").await.unwrap();
    let error = context
        .blob_handle
        .handler
        .clean_partial(
            Some(&mut aborted),
            false,
            Some(&operator),
            Some("obj/aborted"),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, BlobError::DeleteError(_)));
    assert_eq!(delete_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    let mut abandoned = operator.writer("obj/abandoned").await.unwrap();
    let error = context
        .blob_handle
        .handler
        .clean_partial(
            Some(&mut abandoned),
            true,
            Some(&operator),
            Some("obj/abandoned"),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, BlobError::DeleteError(_)));
    assert_eq!(delete_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancelled_write_deletes() {
    // A write dropped mid-poll leaves the writer unusable, so cleanup must delete by path.
    let context = setup_blob_handle(5).await;
    let (operator, delete_calls, writer) = failing_cleanup::pending_operator();
    let mut write = Box::pin(context.blob_handle.handler.write_stream(
        make_test_location(),
        operator,
        stream_from_bytes(b"payload"),
    ));
    tokio::time::timeout(Duration::from_secs(30), async {
        while writer.writes.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            assert!(futures::poll!(&mut write).is_pending());
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("write must reach the backend");

    drop(write);
    tokio::time::timeout(Duration::from_secs(30), async {
        while delete_calls.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a cancelled write must delete its partial object");
    assert_eq!(writer.aborts.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unsupported_abort_deletes() {
    // The fs backend refuses writer aborts, so cleanup must fall back to
    // deleting the partial object rather than reporting a failure.
    let context = setup_blob_handle(5).await;
    let root = tempdir().unwrap();
    let operator = crate::opendal::init_operator(
        Backend::FileSystem,
        HashMap::from([(
            "root".to_string(),
            root.path().to_str().unwrap().to_string(),
        )]),
        &crate::egress::EgressGuard::new(EgressPolicy::loopback()).unwrap(),
    )
    .unwrap();
    let mut writer = operator.writer("obj/partial").await.unwrap();
    writer.write(b"partial".to_vec()).await.unwrap();

    assert_eq!(
        context
            .blob_handle
            .handler
            .clean_partial(
                Some(&mut writer),
                false,
                Some(&operator),
                Some("obj/partial"),
                None,
            )
            .await,
        Ok(())
    );
    assert!(operator.stat("obj/partial").await.is_err());
}

// The hidden sweep takes a listed file by its age alone, so a file its writer still fills is
// not listed, although its reservation row exists.
#[tokio::test]
async fn running_spool_unlisted() {
    let context = setup_blob_handle(5).await;
    let namespace = Ulid::from_bytes([12u8; 16]);
    let listed = || async {
        let list = BlobEffect::ListHidden {
            namespace: Some(namespace),
            cursor: None,
        };
        let listed = context.blob_handle.send_blob_effect(list).await;
        let Ok(BlobEvent::HiddenListed { entries, .. }) = listed.into_blob() else {
            panic!("hidden list failed")
        };
        entries.len()
    };
    let (opened, reached) = tokio::sync::oneshot::channel();
    let (finish, finished) = tokio::sync::oneshot::channel::<()>();
    let blob = BackendStream(Box::pin(futures::stream::once(async move {
        opened.send(()).unwrap();
        finished.await.unwrap();
        Ok(bytes::Bytes::from_static(b"late bytes"))
    })));
    let handler = context.blob_handle.handler.clone();
    let spool = handler.spool_hidden_blob(namespace, "slow.bin", test_user_id(), None, None, blob);
    let spool = Box::pin(spool);
    let watch = async {
        reached.await.unwrap();
        let reserved = keyspace_count(&context.storage_handle, HIDDEN_RESERVATION_KEYSPACE);
        assert_eq!(reserved.await, 1);
        assert_eq!(listed().await, 0);
        finish.send(()).unwrap();
    };
    let (spooled, ()) = tokio::join!(spool, watch);
    assert!(matches!(spooled, BlobEvent::HiddenSpooled { .. }));
    assert_eq!(listed().await, 1);
}

// A read of a kept copy that is gone fails before any byte, so the read can go elsewhere.
#[tokio::test]
async fn missing_kept_refused() {
    use aruna_core::structs::storage::distribution::on_use::CACHE_NAMESPACE;
    let context = setup_blob_handle(5).await;
    let handler = context.blob_handle.handler.clone();
    let blob = stream_from_bytes(b"kept bytes");
    let spool =
        handler.spool_hidden_blob(CACHE_NAMESPACE, "copy", test_user_id(), None, None, blob);
    let BlobEvent::HiddenSpooled { location, .. } = Box::pin(spool).await else {
        panic!("spool failed")
    };
    let read = handler.read_blob_range(location.clone(), 1..4).await;
    assert!(matches!(read, BlobEvent::ReadFinished { .. }));
    // An open read keeps the copy: the deletion is refused until the read ends.
    let key = HiddenBlobKey::try_from(&location).unwrap();
    let deleted = handler.delete_hidden_blob(key.clone()).await;
    assert!(matches!(
        deleted,
        BlobEvent::Error(BlobError::DeleteError(_))
    ));
    drop(read);
    let deleted = handler.delete_hidden_blob(key).await;
    assert!(matches!(deleted, BlobEvent::HiddenDeleted));
    let read = handler.read_blob_range(location.clone(), 1..4).await;
    assert!(matches!(read, BlobEvent::Error(BlobError::ReadError(_))));
    let read = handler.read_blob(location).await;
    assert!(matches!(read, BlobEvent::Error(BlobError::ReadError(_))));
}

#[tokio::test]
async fn cancelled_spool_releases() {
    // A cancelled spool must release its bucket reservation even though the fs
    // backend cannot abort the partial writer, so later writers are unaffected.
    let context = setup_blob_handle(5).await;
    let namespace = Ulid::from_bytes([11u8; 16]);
    let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = polls.clone();
    let blob = BackendStream(Box::pin(futures::stream::poll_fn(move |_cx| match counter
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    {
        0 => std::task::Poll::Ready(Some(Ok(bytes::Bytes::from_static(b"partial")))),
        _ => std::task::Poll::Pending,
    })));
    let mut spool = Box::pin(context.blob_handle.handler.spool_hidden_blob(
        namespace,
        "cancelled.bin",
        test_user_id(),
        None,
        None,
        blob,
    ));

    // The second stream poll proves the writer is open and holds the first chunk.
    tokio::time::timeout(Duration::from_secs(30), async {
        while polls.load(std::sync::atomic::Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
            assert!(futures::poll!(&mut spool).is_pending());
        }
    })
    .await
    .expect("spool must reach its second chunk");
    assert_eq!(
        keyspace_count(&context.storage_handle, HIDDEN_RESERVATION_KEYSPACE).await,
        1
    );

    drop(spool);
    tokio::time::timeout(Duration::from_secs(30), async {
        while keyspace_count(&context.storage_handle, HIDDEN_RESERVATION_KEYSPACE).await > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a cancelled spool must release its reservation");

    let Ok(BlobEvent::HiddenSpooled { .. }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::SpoolHidden {
            namespace,
            name: "cancelled.bin".to_string(),
            created_by: test_user_id(),
            max_bytes: None,
            deadline: None,
            blob: stream_from_bytes(b"partial"),
        })
        .await)
        .into_blob()
    else {
        panic!("a later spool of the same content must succeed")
    };
}

#[tokio::test]
async fn replication_cleanup_error() {
    let (operator, delete_calls) = failing_cleanup::operator_with_deletes();
    let writer = crate::bao_tree::OpenDalWriter::new(
        &operator,
        ("obj/replica", 1024),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    assert!(matches!(
        writer.finalize().await,
        Err(BlobError::DeleteError(_))
    ));
    assert_eq!(delete_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn delete_missing_safe() {
    let context = setup_blob_handle(5).await;
    let root = tempdir().unwrap();
    let operator = crate::opendal::init_operator(
        Backend::FileSystem,
        HashMap::from([(
            "root".to_string(),
            root.path().to_str().unwrap().to_string(),
        )]),
        &crate::egress::EgressGuard::new(EgressPolicy::loopback()).unwrap(),
    )
    .unwrap();

    assert_eq!(
        context
            .blob_handle
            .handler
            .delete_path(&operator, "missing")
            .await,
        Ok(())
    );
}

#[test]
fn rejects_traversal_keys() {
    let ulid = Ulid::generate();
    assert!(build_backend_path("bucket", "nested/object.bin", ulid).is_ok());

    for key in ["../escape", "../../etc/passwd", "a/../../b", "/abs/path"] {
        assert!(
            matches!(
                build_backend_path("bucket", key, ulid),
                Err(ConversionError::UnsafePath(_))
            ),
            "key {key:?} must be rejected"
        );
    }
}

#[test]
fn reserved_bucket_rejected() {
    let ulid = Ulid::generate();
    for bucket in ["_jobs", "./_jobs", "_parts", "./_parts"] {
        assert!(matches!(
            build_backend_path(bucket, "object", ulid),
            Err(ConversionError::UnsafePath(_))
        ));
    }
}

#[test]
fn isolates_tenant_parts() {
    // In-flight parts must not share the container namespace with objects.
    let upload_id = Ulid::generate();
    let path = build_part_path(false, upload_id, 1, Ulid::generate());

    assert!(path.starts_with(&format!("_parts/{upload_id}/")));
    assert!(matches!(
        build_backend_path("_parts", "object", Ulid::generate()),
        Err(ConversionError::UnsafePath(_))
    ));
}

#[test]
fn rejects_sender_traversal() {
    let ulid = Ulid::generate();
    assert!(rebuild_backend_path("bucket/object_0000", ulid).is_ok());

    for path in ["../../etc/cron.d/evil_00", "../escape_00", "/abs/object_00"] {
        assert!(
            matches!(
                rebuild_backend_path(path, ulid),
                Err(ConversionError::UnsafePath(_))
            ),
            "replicated path {path:?} must be rejected"
        );
    }
}

#[test]
fn rejects_replicated_traversal() {
    let mut location = make_test_location();
    location.storage_bucket = "bucket".to_string();
    location.backend_path = "../../etc/passwd".to_string();

    assert!(matches!(
        location.get_storage_path(),
        Err(BlobError::ConversionError(ConversionError::UnsafePath(_)))
    ));
}

#[tokio::test]
async fn read_holds_permit() {
    // The read slot must stay taken until the lazily consumed stream is dropped.
    let context = setup_blob_handle(8).await;
    let Ok(BlobEvent::WriteFinished { location }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Write {
            resolved: ResolvedBackend::node_default(),
            bucket: "bucket".to_string(),
            key: "object".to_string(),
            created_by: test_user_id(),
            blob: stream_from_bytes(b"payload"),
            size: None,
        })
        .await)
        .into_blob()
    else {
        panic!("write failed")
    };

    let slots = context.blob_handle.handler.read_slots.clone();
    let free = slots.available_permits();
    let Ok(BlobEvent::ReadFinished { blob, .. }) = (context
        .blob_handle
        .send_blob_effect(BlobEffect::Read { location })
        .await)
        .into_blob()
    else {
        panic!("read failed")
    };

    assert_eq!(slots.available_permits(), free - 1);
    drop(blob);
    assert_eq!(slots.available_permits(), free);
}

#[tokio::test]
async fn reservation_forces_rollover() {
    // With one slot per bucket, concurrent writers must roll over instead of
    // all landing in the bucket they read as free.
    let context = setup_blob_handle(1).await;
    let writers = 4;
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(writers));
    let mut tasks = Vec::new();
    for index in 0..writers {
        let handle = context.blob_handle.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            let body = BackendStream::new(futures::stream::once(async move {
                barrier.wait().await;
                Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"payload"))
            }));
            handle
                .send_blob_effect(BlobEffect::Write {
                    resolved: ResolvedBackend::node_default(),
                    bucket: "bucket".to_string(),
                    key: format!("object-{index}"),
                    created_by: test_user_id(),
                    blob: body,
                    size: None,
                })
                .await
        }));
    }

    let mut buckets = Vec::new();
    for task in tasks {
        let event = tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("write starved")
            .unwrap();
        let location = match event.into_blob() {
            Ok(BlobEvent::WriteFinished { location }) => location,
            other => panic!("write failed: {other:?}"),
        };
        buckets.push(location.storage_bucket);
    }

    buckets.sort();
    buckets.dedup();
    assert_eq!(buckets.len(), writers);
    for bucket in buckets {
        assert_eq!(
            bucket_load(
                &context.storage_handle,
                &BackendRef::node_default(),
                &bucket
            )
            .await,
            1
        );
    }
}

/// Coverage against a real S3 endpoint. Ignored by default; run with
/// `--ignored` and the `ARUNA_TEST_S3_*` variables set.
struct S3Env {
    endpoint: String,
    access_key: String,
    secret_key: String,
    region: String,
}

fn s3_env() -> S3Env {
    S3Env {
        endpoint: std::env::var("ARUNA_TEST_S3_ENDPOINT")
            .expect("ARUNA_TEST_S3_ENDPOINT is required for ignored S3 tests"),
        access_key: std::env::var("ARUNA_TEST_S3_ACCESS_KEY")
            .expect("ARUNA_TEST_S3_ACCESS_KEY is required for ignored S3 tests"),
        secret_key: std::env::var("ARUNA_TEST_S3_SECRET_KEY")
            .expect("ARUNA_TEST_S3_SECRET_KEY is required for ignored S3 tests"),
        region: std::env::var("ARUNA_TEST_S3_REGION").unwrap_or_else(|_| "us-east-1".to_string()),
    }
}

fn s3_config(env: &S3Env, bucket: Option<&str>) -> HashMap<String, String> {
    let mut config = HashMap::from([
        ("endpoint".to_string(), env.endpoint.clone()),
        ("region".to_string(), env.region.clone()),
        ("access_key_id".to_string(), env.access_key.clone()),
        ("secret_access_key".to_string(), env.secret_key.clone()),
        ("force_path_style".to_string(), "true".to_string()),
    ]);
    if let Some(bucket) = bucket {
        config.insert("bucket".to_string(), bucket.to_string());
    }
    config
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}{}", Ulid::generate().to_string().to_lowercase())
}

/// A filesystem default plus an S3 `cold` backend, so one handler covers mixed
/// routing without a second fixture.
async fn setup_s3_mixed(env: &S3Env) -> TestContext {
    setup_context(TestContextSetup::S3Mixed(env)).await
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_roundtrip_range() {
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();

    let BlobEvent::WriteFinished { location } = handler
        .write_blob(
            "bucket",
            "object.bin",
            cold_backend(),
            test_user_id(),
            stream_from_bytes(b"0123456789"),
        )
        .await
    else {
        panic!("s3 write failed")
    };

    assert_eq!(location.backend, BackendRef::Node("cold".to_string()));
    assert_eq!(read_back(&handler, location.clone()).await, b"0123456789");

    let BlobEvent::ReadFinished { blob, .. } =
        handler.read_blob_range(location.clone(), 2..5).await
    else {
        panic!("s3 range read failed")
    };
    let chunks: Vec<bytes::Bytes> = blob.try_collect().await.unwrap();
    assert_eq!(chunks.concat(), b"234");

    assert!(matches!(
        handler.delete_blob(location.clone()).await,
        BlobEvent::DeleteFinished
    ));
    // S3 readers open lazily, so absence surfaces either now or while draining.
    let gone = match handler.read_blob(location).await {
        BlobEvent::Error(_) => true,
        BlobEvent::ReadFinished { blob, .. } => {
            blob.try_collect::<Vec<bytes::Bytes>>().await.is_err()
        }
        other => panic!("unexpected read event {other:?}"),
    };
    assert!(gone, "deleted object must not be readable");
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_native_multipart() {
    // Parts sent out of order, one left out, assemble exactly as listed.
    let env = s3_env();
    let bucket = unique_name("native-");
    let config = s3_config(&env, None);
    let guard = crate::egress::EgressGuard::new(EgressPolicy::loopback()).unwrap();
    make_bucket(&bucket, &config, &guard).await.unwrap();
    let transport = Transport::Direct(&guard);
    let timeout = Duration::from_secs(30);
    let native = NativeMultipart::from_config(&config, &bucket, "/", transport, timeout);
    let native = native.unwrap();
    let path = "parts/object.bin";
    let upload_id = native.create(path).await.unwrap();
    let mib = 1024 * 1024;
    let first = vec![1u8; 5 * mib];
    let unused = vec![2u8; 5 * mib];
    let last = b"tail".to_vec();
    let mut etags = HashMap::new();
    for (number, payload) in [(3u16, &last), (2, &unused), (1, &first)] {
        let etag = native
            .upload_part(
                path,
                &upload_id,
                number,
                payload.len() as u64,
                stream_from_bytes(payload),
            )
            .await
            .unwrap();
        etags.insert(number, etag);
    }

    native
        .complete(
            path,
            &upload_id,
            &[(1, etags[&1].clone()), (3, etags[&3].clone())],
            false,
        )
        .await
        .unwrap();

    let client = create_s3_client(
        &env.endpoint,
        Some(env.region.clone()),
        &env.access_key,
        &env.secret_key,
        true,
        guard.direct_sdk_client(),
    )
    .await
    .unwrap();
    let object = client
        .get_object()
        .bucket(&bucket)
        .key(path)
        .send()
        .await
        .unwrap();
    let body = object.body.collect().await.unwrap().into_bytes();
    assert_eq!(body.as_ref(), [first, last].concat().as_slice());
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_abort_path() {
    // Every unfinished upload of the exact path is aborted, a longer key is left alone.
    let env = s3_env();
    let bucket = unique_name("abort-");
    let config = s3_config(&env, None);
    let guard = crate::egress::EgressGuard::new(EgressPolicy::loopback()).unwrap();
    make_bucket(&bucket, &config, &guard).await.unwrap();
    let transport = Transport::Direct(&guard);
    let timeout = Duration::from_secs(30);
    let native = NativeMultipart::from_config(&config, &bucket, "/root", transport, timeout);
    let native = native.unwrap();
    native.create("blob").await.unwrap();
    let kept = native.create("blob").await.unwrap();
    native
        .upload_part("blob", &kept, 1, 4, stream_from_bytes(b"part"))
        .await
        .unwrap();
    native.create("blob-other").await.unwrap();

    assert_eq!(native.abort_path("blob").await.unwrap(), 2);
    assert_eq!(native.abort_path("blob").await.unwrap(), 0);
    assert_eq!(native.abort_path("blob-other").await.unwrap(), 1);
    native.abort("blob", &kept).await.unwrap();
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_abandoned_cleanup() {
    // Cleaning an abandoned write also aborts the provider upload its writer took along.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::WriteFinished { location } = handler
        .write_blob(
            "bucket",
            "abandoned.bin",
            cold_backend(),
            test_user_id(),
            stream_from_bytes(b"data"),
        )
        .await
    else {
        panic!("s3 write failed")
    };
    let path = location.get_storage_path().unwrap();
    let native = handler.native_for(&location).unwrap().unwrap();
    let left = native.create(&path).await.unwrap();
    native
        .upload_part(&path, &left, 1, 4, stream_from_bytes(b"part"))
        .await
        .unwrap();
    let operator = handler
        .registry
        .operator_for(
            &location.backend,
            &location.root,
            &location.storage_bucket,
            &handler.egress,
        )
        .unwrap();

    handler
        .clean_partial(None, true, Some(&operator), Some(&path), Some(&location))
        .await
        .unwrap();

    assert_eq!(native.abort_path(&path).await.unwrap(), 0);
    assert!(operator.stat(&path).await.is_err());
}

async fn in_place_part(
    handler: &BlobHandler,
    upload: &BackendUpload,
    part_number: u16,
    payload: &[u8],
) -> MultipartPart {
    let BlobEvent::PartWritten {
        location,
        backend_etag,
    } = handler
        .write_upload_part(
            upload.clone(),
            part_number,
            Some(payload.len() as u64),
            test_user_id(),
            stream_from_bytes(payload),
        )
        .await
    else {
        panic!("in-place part write failed")
    };
    assert!(location.partial);
    MultipartPart {
        part_number,
        location,
        created_at: SystemTime::now(),
        backend_etag: Some(backend_etag),
        piece: None,
    }
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_provider_upload() {
    // Saved states cover parts 1 and 2; part 3 is left out and part 4 is read back.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::UploadOpened {
        backend_upload: Some(upload),
    } = handler
        .open_upload(
            Ulid::generate(),
            "bucket",
            "in-place.bin",
            cold_backend(),
            test_user_id(),
            None,
        )
        .await
    else {
        panic!("s3 upload did not open")
    };
    let mib = 1024 * 1024;
    let payloads: HashMap<u16, Vec<u8>> = HashMap::from([
        (1, vec![1u8; 5 * mib]),
        (2, vec![2u8; 5 * mib + 3]),
        // Same size as part 2, so only the ETag tells the two selections apart.
        (3, vec![3u8; 5 * mib + 3]),
        (4, b"tail".to_vec()),
    ]);
    let mut parts = HashMap::new();
    for number in [1u16, 3, 2, 4] {
        let part = in_place_part(&handler, &upload, number, &payloads[&number]).await;
        parts.insert(number, part);
    }
    let listed = vec![parts[&1].clone(), parts[&2].clone(), parts[&4].clone()];
    let expected = [&payloads[&1], &payloads[&2], &payloads[&4]]
        .map(|payload| payload.as_slice())
        .concat();

    let BlobEvent::WriteFinished { location } = handler
        .complete_upload(upload.clone(), listed.clone(), &[], Compression::Off, false)
        .await
    else {
        panic!("in-place completion failed")
    };
    assert_eq!(location.blob_size, expected.len() as u64);
    assert_eq!(location.hashes, Hasher::new_with_bytes(&expected).to_map());
    assert_eq!(read_back(&handler, location.clone()).await, expected);

    // A repeated completion whose first answer was lost finds the object and hashes it again.
    let BlobEvent::WriteFinished { location: again } = handler
        .complete_upload(upload.clone(), listed, &[], Compression::Off, false)
        .await
    else {
        panic!("repeated completion failed")
    };
    assert_eq!(again.hashes, location.hashes);

    // A lost completion of another selection of the same size is not this object.
    let other = vec![parts[&1].clone(), parts[&3].clone(), parts[&4].clone()];
    assert!(matches!(
        handler
            .complete_upload(upload, other, &[], Compression::Off, false)
            .await,
        BlobEvent::Error(_)
    ));
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_provider_abort() {
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::UploadOpened {
        backend_upload: Some(upload),
    } = handler
        .open_upload(
            Ulid::generate(),
            "bucket",
            "aborted.bin",
            cold_backend(),
            test_user_id(),
            None,
        )
        .await
    else {
        panic!("s3 upload did not open")
    };
    in_place_part(&handler, &upload, 1, b"part").await;

    assert!(matches!(
        handler.abort_upload(upload.clone()).await,
        BlobEvent::UploadAborted
    ));
    // The release removed the reservation row, but the queued discard stays for late parts.
    assert_eq!(
        upload_rows(&context.storage_handle, upload.record_id).await,
        1
    );
    let path = upload.location.get_storage_path().unwrap();
    let native = handler.native_for(&upload.location).unwrap().unwrap();
    assert_eq!(native.abort_path(&path).await.unwrap(), 0);
    // Deleting an in-place part touches nothing: the provider upload owned it.
    let mut part = upload.location.clone();
    part.partial = true;
    assert!(matches!(
        handler.delete_blob(part).await,
        BlobEvent::DeleteFinished
    ));
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_staged_replacement() {
    // A replacement waits in a blob of its own; completion copies it over the acknowledged part.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::UploadOpened {
        backend_upload: Some(upload),
    } = handler
        .open_upload(
            Ulid::generate(),
            "bucket",
            "staged.bin",
            cold_backend(),
            test_user_id(),
            None,
        )
        .await
    else {
        panic!("s3 upload did not open")
    };
    let mib = 1024 * 1024;
    in_place_part(&handler, &upload, 1, &vec![1u8; 5 * mib]).await;
    let last = in_place_part(&handler, &upload, 2, b"tail").await;
    let replacement = vec![9u8; 5 * mib + 1];
    let BlobEvent::WriteFinished { location } = handler
        .write_blob_part(
            MultipartPartKey::new(upload.record_id, 1),
            cold_backend(),
            test_user_id(),
            stream_from_bytes(&replacement),
        )
        .await
    else {
        panic!("staged part write failed")
    };
    let staged = MultipartPart {
        part_number: 1,
        location,
        created_at: SystemTime::now(),
        backend_etag: None,
        piece: None,
    };

    let BlobEvent::WriteFinished { location } = handler
        .complete_upload(upload, vec![staged, last], &[], Compression::Off, false)
        .await
    else {
        panic!("completion with a staged part failed")
    };

    let expected = [replacement.as_slice(), b"tail"].concat();
    assert_eq!(location.hashes, Hasher::new_with_bytes(&expected).to_map());
    assert_eq!(read_back(&handler, location).await, expected);
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_abort_streaming() {
    // A part still streaming during an abort aborts again when it settles.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::UploadOpened {
        backend_upload: Some(upload),
    } = handler
        .open_upload(
            Ulid::generate(),
            "bucket",
            "streaming.bin",
            cold_backend(),
            test_user_id(),
            None,
        )
        .await
    else {
        panic!("s3 upload did not open")
    };
    let half = 3 * 1024 * 1024;
    let (started, on_start) = tokio::sync::oneshot::channel::<()>();
    let (release, on_release) = tokio::sync::oneshot::channel::<()>();
    let first = futures::stream::once(async move {
        _ = started.send(());
        Ok::<_, std::io::Error>(bytes::Bytes::from(vec![1u8; half]))
    });
    let rest = futures::stream::once(async move {
        _ = on_release.await;
        Ok::<_, std::io::Error>(bytes::Bytes::from(vec![2u8; half]))
    });
    let writing = tokio::spawn({
        let handler = handler.clone();
        let upload = upload.clone();
        async move {
            handler
                .write_upload_part(
                    upload,
                    1,
                    Some(2 * half as u64),
                    test_user_id(),
                    BackendStream::new(futures::StreamExt::chain(first, rest)),
                )
                .await
        }
    });
    on_start.await.unwrap();

    assert!(matches!(
        handler.abort_upload(upload.clone()).await,
        BlobEvent::UploadAborted
    ));
    assert!(matches!(
        handler
            .write_upload_part(
                upload.clone(),
                2,
                Some(4),
                test_user_id(),
                stream_from_bytes(b"late")
            )
            .await,
        BlobEvent::Error(_)
    ));
    // The provider may end the write on the abort and drop the body before this release.
    _ = release.send(());
    assert!(matches!(
        writing.await.unwrap(),
        BlobEvent::Error(BlobError::WriteError(text))
            if text == "the multipart upload was aborted"
    ));

    let path = upload.location.get_storage_path().unwrap();
    let native = handler.native_for(&upload.location).unwrap().unwrap();
    assert_eq!(native.abort_path(&path).await.unwrap(), 0);
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_cancelled_write() {
    // A part write whose request is cancelled after an abort still settles and aborts again.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::UploadOpened {
        backend_upload: Some(upload),
    } = handler
        .open_upload(
            Ulid::generate(),
            "bucket",
            "cancelled.bin",
            cold_backend(),
            test_user_id(),
            None,
        )
        .await
    else {
        panic!("s3 upload did not open")
    };
    let (started, on_start) = tokio::sync::oneshot::channel::<()>();
    let first = futures::stream::once(async move {
        _ = started.send(());
        Ok::<_, std::io::Error>(bytes::Bytes::from(vec![1u8; 1024]))
    });
    let body = futures::StreamExt::chain(first, futures::stream::pending());
    let mut writing = Box::pin(handler.write_upload_part(
        upload.clone(),
        1,
        Some(2048),
        test_user_id(),
        BackendStream::new(body),
    ));
    tokio::select! {
        biased;
        _ = &mut writing => panic!("the part write ended before its body"),
        started = on_start => started.unwrap(),
    }
    assert!(matches!(
        handler.abort_upload(upload.clone()).await,
        BlobEvent::UploadAborted
    ));

    // Not polled since the abort, so the write can only end through its cancellation.
    assert!(handler.chains().contains_key(&upload.upload_id));
    drop(writing);

    assert!(!handler.chains().contains_key(&upload.upload_id));
}

#[tokio::test]
async fn claims_one_writer() {
    // One attempt at a time writes a provider part, and an acknowledged one keeps it.
    let context = setup_blob_handle(5).await;
    let handler = context.blob_handle.handler.clone();
    let (first, second) = (Ulid::generate(), Ulid::generate());

    assert!(matches!(
        handler.claim_part("upload", 1, first),
        Ok(Some(_))
    ));
    assert!(matches!(handler.claim_part("upload", 1, second), Ok(None)));
    assert!(matches!(
        handler.claim_part("upload", 2, second),
        Ok(Some(_))
    ));
    // A committed attempt keeps its claim; only deleting its part, a rollback, frees it.
    handler.clear_active(first);
    assert!(matches!(handler.claim_part("upload", 1, second), Ok(None)));
    let mut part = make_test_location();
    part.ulid = first;
    part.partial = true;
    assert!(matches!(
        handler.delete_blob(part).await,
        BlobEvent::DeleteFinished
    ));
    assert!(matches!(
        handler.claim_part("upload", 1, second),
        Ok(Some(_))
    ));
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_overlapping_writes() {
    // An overlapping first upload of one part waits staged; its accepted record wins at completion.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::UploadOpened {
        backend_upload: Some(upload),
    } = handler
        .open_upload(
            Ulid::generate(),
            "bucket",
            "overlap.bin",
            cold_backend(),
            test_user_id(),
            None,
        )
        .await
    else {
        panic!("s3 upload did not open")
    };
    let size = 5 * 1024 * 1024;
    let (started, on_start) = tokio::sync::oneshot::channel::<()>();
    let (release, on_release) = tokio::sync::oneshot::channel::<()>();
    let first = futures::stream::once(async move {
        _ = started.send(());
        Ok::<_, std::io::Error>(bytes::Bytes::from(vec![1u8; size / 2]))
    });
    let rest = futures::stream::once(async move {
        _ = on_release.await;
        Ok::<_, std::io::Error>(bytes::Bytes::from(vec![1u8; size / 2]))
    });
    let claimed = tokio::spawn({
        let handler = handler.clone();
        let upload = upload.clone();
        async move {
            handler
                .write_upload_part(
                    upload,
                    1,
                    Some(size as u64),
                    test_user_id(),
                    BackendStream::new(futures::StreamExt::chain(first, rest)),
                )
                .await
        }
    });
    on_start.await.unwrap();

    let second = vec![2u8; size];
    let BlobEvent::WriteFinished { location } = handler
        .write_part(
            upload.clone(),
            MultipartPartKey::new(upload.record_id, 1),
            cold_backend(),
            test_user_id(),
            Some(size as u64),
            stream_from_bytes(&second),
        )
        .await
    else {
        panic!("the overlapping write was not staged")
    };
    assert!(!location.partial);
    release.send(()).unwrap();
    assert!(matches!(
        claimed.await.unwrap(),
        BlobEvent::PartWritten { .. }
    ));
    let last = in_place_part(&handler, &upload, 2, b"tail").await;
    let staged = MultipartPart {
        part_number: 1,
        location,
        created_at: SystemTime::now(),
        backend_etag: None,
        piece: None,
    };

    let BlobEvent::WriteFinished { location } = handler
        .complete_upload(upload, vec![staged, last], &[], Compression::Off, false)
        .await
    else {
        panic!("completion failed")
    };
    assert_eq!(
        read_back(&handler, location).await,
        [second.as_slice(), b"tail"].concat()
    );
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_delayed_write() {
    // A write admitted before another attempt's commit must not overwrite the acknowledged part.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let BlobEvent::UploadOpened {
        backend_upload: Some(upload),
    } = handler
        .open_upload(
            Ulid::generate(),
            "bucket",
            "delayed.bin",
            cold_backend(),
            test_user_id(),
            None,
        )
        .await
    else {
        panic!("s3 upload did not open")
    };
    let size = 5 * 1024 * 1024;
    let acknowledged = vec![1u8; size];
    let accepted = in_place_part(&handler, &upload, 1, &acknowledged).await;
    // The accepted attempt's operation commits and releases its reservation.
    assert!(matches!(
        (context
            .blob_handle
            .send_blob_effect(BlobEffect::ReleaseReservation {
                id: accepted.location.ulid,
            })
            .await)
            .as_blob(),
        Some(BlobEvent::ReservationReleased { .. })
    ));

    let BlobEvent::WriteFinished { location } = handler
        .write_part(
            upload.clone(),
            MultipartPartKey::new(upload.record_id, 1),
            cold_backend(),
            test_user_id(),
            Some(size as u64),
            stream_from_bytes(&vec![9u8; size]),
        )
        .await
    else {
        panic!("the delayed write was not staged")
    };
    assert!(!location.partial);

    let last = in_place_part(&handler, &upload, 2, b"tail").await;
    let BlobEvent::WriteFinished { location } = handler
        .complete_upload(upload, vec![accepted, last], &[], Compression::Off, false)
        .await
    else {
        panic!("completion of the acknowledged parts failed")
    };
    assert_eq!(
        read_back(&handler, location).await,
        [acknowledged.as_slice(), b"tail"].concat()
    );
}

#[tokio::test]
async fn filesystem_keeps_parts() {
    // Without a provider upload, parts stay blobs of their own.
    let context = setup_blob_handle(5).await;
    let event = context
        .blob_handle
        .handler
        .open_upload(
            Ulid::generate(),
            "bucket",
            "key",
            ResolvedBackend::node_default(),
            test_user_id(),
            None,
        )
        .await;

    assert!(matches!(
        event,
        BlobEvent::UploadOpened {
            backend_upload: None
        }
    ));
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_multipart_compose() {
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let upload_id = Ulid::generate();

    let mut parts = Vec::new();
    for (number, payload) in [(1u16, b"first-".to_vec()), (2, b"second".to_vec())] {
        let BlobEvent::WriteFinished { location } = handler
            .write_blob_part(
                MultipartPartKey::new(upload_id, number),
                cold_backend(),
                test_user_id(),
                stream_from_bytes(&payload),
            )
            .await
        else {
            panic!("s3 part write failed")
        };
        assert!(location.backend_path.starts_with("_parts/"));
        parts.push(location);
    }

    let BlobEvent::WriteFinished { location } = handler
        .compose_blob(
            "bucket",
            "composed.bin",
            cold_backend(),
            test_user_id(),
            parts,
        )
        .await
    else {
        panic!("s3 compose failed")
    };

    assert_eq!(read_back(&handler, location).await, b"first-second");
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_framed_compose() {
    // Frames do not follow the part boundaries; the composed object still reads back whole.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();
    let upload_id = Ulid::generate();
    let mib = 1024 * 1024;
    let payloads = [vec![1u8; 6 * mib], vec![2u8; 6 * mib], b"tail".to_vec()];

    let mut parts = Vec::new();
    for (index, payload) in payloads.iter().enumerate() {
        let BlobEvent::WriteFinished { location } = handler
            .write_blob_part(
                MultipartPartKey::new(upload_id, index as u16 + 1),
                cold_backend(),
                test_user_id(),
                stream_from_bytes(payload),
            )
            .await
        else {
            panic!("s3 part write failed")
        };
        parts.push(location);
    }

    let framed = cold_backend().with_compression(Compression::Zstd { level: 3 });
    let BlobEvent::WriteFinished { location } = handler
        .compose_blob("bucket", "framed.bin", framed, test_user_id(), parts)
        .await
    else {
        panic!("s3 framed compose failed")
    };

    let expected = payloads.concat();
    assert!(matches!(
        location.format.layout,
        aruna_core::structs::storage::format::StoredLayout::Frames(_)
    ));
    assert_eq!(location.blob_size, expected.len() as u64);
    assert!(location.stored_size() < mib as u64);
    assert_eq!(location.hashes, Hasher::new_with_bytes(&expected).to_map());
    assert_eq!(read_back(&handler, location).await, expected);
}

async fn write_group_backend(context: &TestContext, backend_id: Ulid, paired: bool) {
    let key: aruna_core::types::Key = backend_id.to_bytes().to_vec().into();
    let record = GroupStorage {
        backend_id,
        group_id: Ulid::generate(),
        name: "tenant".to_string(),
        kind: GroupBackendKind::S3,
        public_config: HashMap::from([
            ("bucket".to_string(), "data".to_string()),
            ("endpoint".to_string(), "https://s3.example.com".to_string()),
        ]),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        disabled: false,
        cleanup: aruna_core::structs::storage::cleanup::CleanupStrategy::Retain,
    };
    let writes = vec![(
        STORAGE_BACKEND_KEYSPACE,
        key.clone(),
        record.to_bytes().unwrap().into(),
    )];
    context
        .storage_handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;
    if paired {
        let secret = GroupStorageSecret {
            backend_id,
            secret_config: HashMap::from([("access_key_id".to_string(), "id".to_string())]),
            updated_at: SystemTime::UNIX_EPOCH,
        };
        let write = StorageEffect::VaultWrite {
            entry: GroupStorageSecret::vault_entry(backend_id),
            secret: aruna_core::compute::SharedSecret::new(secret.to_secret().unwrap()),
            txn_id: None,
        };
        context.storage_handle.send_storage_effect(write).await;
    }
}

fn group_effect(backend_id: Ulid) -> BlobEffect {
    BlobEffect::HandleReplication {
        replication_id: None,
        stream_id: Ulid::generate(),
        resolved: ResolvedBackend::new(BackendRef::Group(backend_id), None),
        keep_alive: false,
        object: None,
    }
}

// Closing the write path stops new blob mutations before storage closes, so a restart
// cannot find a backend write whose location never reached storage.
#[tokio::test]
async fn close_blocks_writes() {
    let context = setup_blob_handle(64).await;
    context.blob_handle.close_writes();
    assert!(context.blob_handle.writes_closed());

    let rejected = context
        .blob_handle
        .send_blob_effect(group_effect(Ulid::generate()))
        .await;
    assert!(matches!(
        rejected.as_blob(),
        Some(BlobEvent::Error(BlobError::Closed))
    ));
    assert_eq!(context.blob_handle.rejected_writes(), 1);

    // A non-mutating effect still runs after the close.
    let listed = context
        .blob_handle
        .send_blob_effect(BlobEffect::ListHidden {
            namespace: None,
            cursor: None,
        })
        .await;
    assert!(!matches!(
        listed.as_blob(),
        Some(BlobEvent::Error(BlobError::Closed))
    ));
}

// A copy that fails verification is tracked durably, keyed per (hash, backend)
// so re-detecting the same corrupt copy overwrites its own row (§8.2).
#[tokio::test]
async fn quarantine_upserts_record() {
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::BLOB_QUARANTINE_KEYSPACE;
    use aruna_core::structs::storage::blob::{BackendRef, BlobQuarantineRecord};

    let context = setup_blob_handle(64).await;
    let blake3 = [7u8; 32];
    let backend = BackendRef::node_default();
    let key = BlobQuarantineRecord::new(blake3, backend.clone(), String::new(), 0).key();

    let read_record = |key: Vec<u8>| {
        let storage = context.storage_handle.clone();
        async move {
            let Event::Storage(StorageEvent::ReadResult {
                value: Some(bytes), ..
            }) = storage
                .send_storage_effect(StorageEffect::Read {
                    key_space: BLOB_QUARANTINE_KEYSPACE,
                    key: key.into(),
                    txn_id: None,
                })
                .await
            else {
                panic!("expected a quarantine record");
            };
            BlobQuarantineRecord::from_bytes(bytes.as_ref()).unwrap()
        }
    };

    context
        .blob_handle
        .handler
        .quarantine_corrupt_blob(blake3, &backend, "bao read source hash mismatch")
        .await;
    let record = read_record(key.clone()).await;
    assert_eq!(record.blake3, blake3);
    assert_eq!(record.backend, backend);
    assert_eq!(record.reason, "bao read source hash mismatch");

    context
        .blob_handle
        .handler
        .quarantine_corrupt_blob(blake3, &backend, "blake3 hash mismatch")
        .await;
    assert_eq!(read_record(key).await.reason, "blake3 hash mismatch");
}

// With no mutation in flight the drain returns immediately.
#[tokio::test]
async fn idle_drain_succeeds() {
    let context = setup_blob_handle(64).await;
    assert!(
        context
            .blob_handle
            .drain_writes(std::time::Duration::from_secs(5))
            .await
    );
}

#[tokio::test]
async fn pins_effect_snapshot() {
    // A shared entry could be replaced or dropped while this effect still runs.
    let context = setup_blob_handle(4).await;
    let backend_id = Ulid::generate();
    write_group_backend(&context, backend_id, true).await;
    let handler = context.blob_handle.handler.clone();

    let scoped = handler
        .with_group_backends(&group_effect(backend_id))
        .await
        .unwrap();

    assert!(
        scoped
            .registry
            .backend(&BackendRef::Group(backend_id))
            .is_ok()
    );
    assert!(
        handler
            .registry
            .backend(&BackendRef::Group(backend_id))
            .is_err()
    );
}

#[tokio::test]
async fn needs_paired_secret() {
    // Half a backend must fail loudly instead of building an operator.
    let context = setup_blob_handle(4).await;
    let backend_id = Ulid::generate();
    write_group_backend(&context, backend_id, false).await;

    let loaded = context
        .blob_handle
        .handler
        .with_group_backends(&group_effect(backend_id))
        .await;

    assert!(loaded.is_err(), "expected a load failure");
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_group_backend() {
    // The tenant endpoint path: the test S3 server stands in for a group-owned store.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let bucket = unique_name("tenant-");
    let guard = context.blob_handle.egress();
    make_bucket(&bucket, &s3_config(&env, None), guard)
        .await
        .unwrap();

    let backend_id = Ulid::generate();
    let entry = NodeBackend::new(
        BackendConfig {
            backend_type: Backend::Group(GroupBackendKind::S3),
            root: String::new(),
            service_config: s3_config(&env, Some(&bucket)),
            bucket_prefix: None,
            max_bucket_size: None,
            multipart_bucket: Some(bucket.clone()),
            timeouts: Default::default(),
        },
        None,
    );
    let handler = BlobHandler {
        registry: context
            .blob_handle
            .handler
            .registry
            .with_groups(HashMap::from([(backend_id, Arc::new(entry))])),
        ..context.blob_handle.handler.clone()
    };

    let resolved = ResolvedBackend::new(BackendRef::Group(backend_id), None);
    let BlobEvent::WriteFinished { location } = handler
        .write_blob(
            "bucket",
            "tenant.bin",
            resolved,
            test_user_id(),
            stream_from_bytes(b"tenant bytes"),
        )
        .await
    else {
        panic!("group backend write failed")
    };

    assert_eq!(location.backend, BackendRef::Group(backend_id));
    assert_eq!(location.storage_bucket, bucket);
    assert_eq!(read_back(&handler, location).await, b"tenant bytes");
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_plain_upload() {
    // A provider upload at a tenant path completes there and never replaces another file.
    use aruna_core::structs::storage::backend_import::PlainPath;
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let bucket = unique_name("plain-");
    let guard = context.blob_handle.egress();
    make_bucket(&bucket, &s3_config(&env, None), guard)
        .await
        .unwrap();
    let backend_id = Ulid::generate();
    let entry = NodeBackend::new(
        BackendConfig {
            backend_type: Backend::Group(GroupBackendKind::S3),
            root: String::new(),
            service_config: s3_config(&env, Some(&bucket)),
            bucket_prefix: None,
            max_bucket_size: None,
            multipart_bucket: Some(bucket.clone()),
            timeouts: Default::default(),
        },
        None,
    );
    let handler = BlobHandler {
        registry: context
            .blob_handle
            .handler
            .registry
            .with_groups(HashMap::from([(backend_id, Arc::new(entry))])),
        ..context.blob_handle.handler.clone()
    };
    let resolved = ResolvedBackend::new(BackendRef::Group(backend_id), None);
    let open = |ulid| {
        let plain = PlainPath {
            path: "raw/a.bin".to_string(),
            ulid,
            version_id: ulid,
            if_not_exists: true,
            exact: false,
        };
        let event = handler.open_upload(
            Ulid::generate(),
            "bucket",
            "a.bin",
            resolved.clone(),
            test_user_id(),
            Some(plain),
        );
        async move {
            let BlobEvent::UploadOpened {
                backend_upload: Some(upload),
            } = event.await
            else {
                panic!("plain upload did not open")
            };
            upload
        }
    };
    let first = open(Ulid::generate()).await;
    assert!(first.location.is_external());
    assert_eq!(first.location.backend_path, "raw/a.bin");
    let mib = 1024 * 1024;
    let parts = vec![
        in_place_part(&handler, &first, 1, &vec![1u8; 5 * mib]).await,
        in_place_part(&handler, &first, 2, b"tail").await,
    ];
    let BlobEvent::PlainWritten { location, .. } = handler
        .complete_upload(first, parts, &[], Compression::Off, true)
        .await
    else {
        panic!("plain completion failed")
    };
    assert_eq!(location.blob_size, 5 * mib as u64 + 4);
    assert!(matches!(location.format.layout, StoredLayout::Plain(_)));

    // A second upload that must find the path free fails and its abort keeps the file.
    let second = open(Ulid::generate()).await;
    let parts = vec![in_place_part(&handler, &second, 1, b"other").await];
    let event = handler
        .complete_upload(second.clone(), parts, &[], Compression::Off, true)
        .await;
    assert_eq!(event, BlobEvent::Error(BlobError::PathTaken));
    assert_eq!(handler.abort_upload(second).await, BlobEvent::UploadAborted);
    assert_eq!(
        read_back(&handler, location.clone()).await.len(),
        5 * mib + 4
    );
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_backend_routes() {
    // A cold-class rule pins to S3 while the default stays on the filesystem.
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let handler = context.blob_handle.handler.clone();

    let BlobEvent::WriteFinished { location: hot } = handler
        .write_blob(
            "bucket",
            "hot.bin",
            ResolvedBackend::node_default(),
            test_user_id(),
            stream_from_bytes(b"hot"),
        )
        .await
    else {
        panic!("filesystem write failed")
    };
    let BlobEvent::WriteFinished { location: cold } = handler
        .write_blob(
            "bucket",
            "cold.bin",
            cold_backend(),
            test_user_id(),
            stream_from_bytes(b"cold"),
        )
        .await
    else {
        panic!("s3 write failed")
    };

    assert_eq!(hot.backend, BackendRef::node_default());
    assert_eq!(cold.backend, BackendRef::Node("cold".to_string()));
    assert_eq!(read_back(&handler, hot).await, b"hot");
    assert_eq!(read_back(&handler, cold).await, b"cold");
}

#[tokio::test]
async fn hold_excludes_claim() {
    // A hold and removal's claim are mutually exclusive in both directions, so
    // credentials outlive every operation that could still roll back onto them.
    let ctx = setup_blob_handle(1).await;
    let handler = &ctx.blob_handle.handler;
    let backend_id = Ulid::from_bytes([4u8; 16]);
    let mut location = make_test_location();
    location.backend = BackendRef::Group(backend_id);
    let effect = BlobEffect::Delete { location };

    let generation = handler.idle_generation(backend_id).unwrap();
    let hold = handler.hold_backends(&effect).unwrap();
    assert!(hold.is_some());
    assert!(handler.idle_generation(backend_id).is_none());
    assert!(handler.claim_backend(backend_id, generation).is_none());

    // A hold taken and released since the generation was read still refuses the
    // claim: whatever removal scanned in between may already be stale.
    drop(hold);
    assert!(handler.claim_backend(backend_id, generation).is_none());

    let generation = handler.idle_generation(backend_id).unwrap();
    let claim = handler.claim_backend(backend_id, generation).unwrap();
    assert!(handler.claim_backend(backend_id, generation).is_none());
    assert!(handler.hold_backends(&effect).is_err());

    drop(claim);
    assert!(handler.hold_backends(&effect).unwrap().is_some());

    // A node backend never enters the map, so removal never waits on one.
    assert!(
        handler
            .hold_backends(&BlobEffect::Delete {
                location: make_test_location()
            })
            .unwrap()
            .is_none()
    );
}

#[path = "frames_tests.rs"]
mod frames;

#[path = "pithos/tests.rs"]
mod pithos;

#[path = "parts_tests.rs"]
mod parts;

#[path = "framed_tests.rs"]
mod framed;

#[path = "rewrite_tests.rs"]
mod rewrite;

#[path = "external_tests.rs"]
mod external;

#[path = "outage_tests.rs"]
mod outage;

#[path = "reserve_tests.rs"]
mod reserve;

#[path = "outboard_tests.rs"]
mod outboard;

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_copies_plain() {
    // A rename copy inside the provider keeps the bytes and hashes and leaves no recorded
    // upload; without a version the copied part's ETag must match the source MD5.
    use aruna_core::handle::StoragePort;
    use aruna_core::keyspaces::{BACKEND_VERSION_KEYSPACE, BLOB_CLEANUP_KEYSPACE};
    use aruna_core::structs::storage::backend_import::{PlainPath, version_key};
    use aws_sdk_s3::types::{BucketVersioningStatus, VersioningConfiguration};
    let env = s3_env();
    let context = setup_s3_mixed(&env).await;
    let bucket = unique_name("copy-");
    let guard = context.blob_handle.egress();
    make_bucket(&bucket, &s3_config(&env, None), guard)
        .await
        .unwrap();
    let client = crate::s3::create_s3_client(
        &env.endpoint,
        Some(env.region.clone()),
        &env.access_key,
        &env.secret_key,
        true,
        guard.direct_sdk_client(),
    )
    .await
    .unwrap();
    let versioning = VersioningConfiguration::builder()
        .status(BucketVersioningStatus::Enabled)
        .build();
    client
        .put_bucket_versioning()
        .bucket(&bucket)
        .versioning_configuration(versioning)
        .send()
        .await
        .unwrap();
    let backend_id = Ulid::generate();
    let entry = NodeBackend::new(
        BackendConfig {
            backend_type: Backend::Group(GroupBackendKind::S3),
            root: String::new(),
            service_config: s3_config(&env, Some(&bucket)),
            bucket_prefix: None,
            max_bucket_size: None,
            multipart_bucket: Some(bucket.clone()),
            timeouts: Default::default(),
        },
        None,
    );
    let handler = BlobHandler {
        registry: context
            .blob_handle
            .handler
            .registry
            .with_groups(HashMap::from([(backend_id, Arc::new(entry))])),
        ..context.blob_handle.handler.clone()
    };
    let resolved = ResolvedBackend::new(BackendRef::Group(backend_id), None);
    let plain = |path: &str| PlainPath {
        path: path.to_string(),
        ulid: Ulid::generate(),
        version_id: Ulid::generate(),
        if_not_exists: true,
        exact: true,
    };
    let blob = stream_from_bytes(b"renamed bytes");
    let BlobEvent::PlainWritten {
        location,
        version,
        etag,
    } = handler
        .write_plain(resolved.clone(), plain("raw/7_a.bin"), test_user_id(), blob)
        .await
    else {
        panic!("source write failed")
    };
    for (recorded, target) in [
        (version.clone().unwrap_or_default(), "raw/a.bin~7"),
        ("null".to_string(), "raw/a.bin~8"),
    ] {
        let mark = aruna_core::effects::StorageEffect::Write {
            key_space: BACKEND_VERSION_KEYSPACE,
            key: version_key(location.ulid),
            value: recorded.into_bytes().into(),
            txn_id: None,
        };
        handler.storage.send_storage_effect(mark).await;
        let target = plain(target);
        let event = handler
            .copy_plain(resolved.clone(), target.clone(), location.clone(), None)
            .await;
        let BlobEvent::PlainWritten {
            location: copy,
            version,
            ..
        } = event
        else {
            panic!("copy failed: {event:?}")
        };
        assert_ne!(version.as_deref(), Some("null"));
        assert_eq!(copy.get_blake3(), location.get_blake3());
        assert_eq!(read_back(&handler, copy).await, b"renamed bytes");
        let read = aruna_core::effects::StorageEffect::Read {
            key_space: BLOB_CLEANUP_KEYSPACE,
            key: target.ulid.to_bytes().to_vec().into(),
            txn_id: None,
        };
        let left = handler.storage.send_storage_effect(read).await;
        assert!(matches!(
            left,
            aruna_core::events::Event::Storage(aruna_core::events::StorageEvent::ReadResult {
                value: None,
                ..
            })
        ));
    }
    // Without a version the provider copies the source only while it keeps its ETag.
    let stale = Some("0123456789abcdef0123456789abcdef".to_string());
    let refused = handler
        .copy_plain(
            resolved.clone(),
            plain("raw/a.bin~9"),
            location.clone(),
            stale,
        )
        .await;
    assert!(
        matches!(
            refused,
            BlobEvent::Error(BlobError::IntegrityCheckFailed(_))
        ),
        "{refused:?}"
    );
    // A versioned storage names the refused copy's reservation exactly, so it is deleted.
    let head = client.head_object().bucket(&bucket);
    let gone = head.key("raw/a.bin~9").send().await;
    assert!(gone.is_err_and(|error| error.into_service_error().is_not_found()));
    let held = handler
        .copy_plain(resolved, plain("raw/a.bin~10"), location.clone(), etag)
        .await;
    let BlobEvent::PlainWritten { location: copy, .. } = held else {
        panic!("copy failed: {held:?}")
    };
    assert_eq!(read_back(&handler, copy).await, b"renamed bytes");
}

/// An S3 storage that records each request line. It takes a reservation and shows it back,
/// and a copy answers with `copied` as its ETag, or without one as a storage too busy for now.
async fn copying_storage(copied: Option<String>) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = seen.clone();
    tokio::spawn(async move {
        let mut reserved = None::<String>;
        while let Ok((mut stream, _)) = listener.accept().await {
            let (mut request, mut buffer) = (Vec::new(), [0u8; 8192]);
            // The head, then as many body bytes as it announces.
            let head = loop {
                let read = stream.read(&mut buffer).await.unwrap_or(0);
                request.extend_from_slice(&buffer[..read]);
                let end = request.windows(4).position(|window| window == b"\r\n\r\n");
                match (end, read) {
                    (Some(end), _) => break Some(end + 4),
                    (None, 0) => break None,
                    _ => {}
                }
            };
            let Some(head) = head else {
                continue;
            };
            let text = String::from_utf8_lossy(&request[..head]).to_string();
            let length = (text.to_lowercase().lines())
                .find_map(|line| line.strip_prefix("content-length:")?.trim().parse().ok())
                .unwrap_or(0usize);
            while request.len() < head + length {
                let read = stream.read(&mut buffer).await.unwrap_or(0);
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            let line = text.lines().next().unwrap_or_default().to_string();
            log.lock().unwrap().push(line.clone());
            let lower = text.to_lowercase();
            let copy = lower.contains("x-amz-copy-source:");
            let marker = text.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                let named = name.eq_ignore_ascii_case("x-amz-meta-aruna-reservation");
                named.then(|| value.trim().to_string())
            });
            let started = "<InitiateMultipartUploadResult><UploadId>u1</UploadId>\
                           </InitiateMultipartUploadResult>";
            let mut extra = String::new();
            let (status, body) = match (line.split_once(' '), &copied) {
                (Some(("POST", target)), _) if target.contains("uploads") => {
                    ("200 OK", started.to_string())
                }
                (Some(("PUT", _)), _) if !copy => {
                    reserved = marker;
                    ("200 OK", String::new())
                }
                (Some(("HEAD", _)), _) => match reserved.as_ref() {
                    Some(version) => {
                        let tag = hex::encode(md5::compute(b"").0);
                        extra = format!(
                            "ETag: \"{tag}\"\r\nx-amz-meta-aruna-reservation: {version}\r\n"
                        );
                        ("200 OK", String::new())
                    }
                    None => ("404 Not Found", String::new()),
                },
                (Some(("PUT", target)), Some(etag)) if !target.contains("uploadId") => (
                    "200 OK",
                    format!("<CopyObjectResult><ETag>\"{etag}\"</ETag></CopyObjectResult>"),
                ),
                (Some(("PUT", _)), Some(etag)) => (
                    "200 OK",
                    format!("<CopyPartResult><ETag>\"{etag}\"</ETag></CopyPartResult>"),
                ),
                (Some(("PUT", _)), None) => (
                    "503 Slow Down",
                    "<Error><Code>SlowDown</Code></Error>".to_string(),
                ),
                (Some(("POST", _)), _) => (
                    "200 OK",
                    "<CompleteMultipartUploadResult><ETag>\"c-1\"</ETag>\
                     </CompleteMultipartUploadResult>"
                        .to_string(),
                ),
                (Some(("DELETE", _)), _) => {
                    reserved = None;
                    ("204 No Content", String::new())
                }
                (Some(("GET", target)), _) if target.contains("uploads") => (
                    "200 OK",
                    "<ListMultipartUploadsResult><Upload><Key>raw/7_a.bin</Key>\
                     <UploadId>u1</UploadId></Upload></ListMultipartUploadsResult>"
                        .to_string(),
                ),
                _ => ("500 Internal Server Error", String::new()),
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\n{extra}\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    (endpoint, seen)
}

/// A handler whose group storage is the S3 storage at `endpoint`, the unversioned source
/// there with a known MD5, and the name it is copied to.
fn copy_source(
    context: &TestContext,
    endpoint: &str,
) -> (
    BlobHandler,
    ResolvedBackend,
    BackendLocation,
    aruna_core::structs::storage::backend_import::PlainPath,
) {
    use aruna_core::structs::checksum::HASH_MD5;
    use aruna_core::structs::storage::backend_import::PlainPath;
    let env = S3Env {
        endpoint: endpoint.to_string(),
        access_key: "key".to_string(),
        secret_key: "secret".to_string(),
        region: "us-east-1".to_string(),
    };
    let backend_id = Ulid::generate();
    let entry = NodeBackend::new(
        BackendConfig {
            backend_type: Backend::Group(GroupBackendKind::S3),
            root: String::new(),
            service_config: s3_config(&env, Some("lab")),
            bucket_prefix: None,
            max_bucket_size: None,
            multipart_bucket: Some("lab".to_string()),
            timeouts: Default::default(),
        },
        None,
    );
    let groups = HashMap::from([(backend_id, Arc::new(entry))]);
    let handler = BlobHandler {
        registry: context.blob_handle.handler.registry.with_groups(groups),
        ..context.blob_handle.handler.clone()
    };
    let (bytes, ulid) = (b"renamed bytes", Ulid::generate());
    let source = BackendLocation {
        backend: BackendRef::Group(backend_id),
        storage_class: None,
        root: String::new(),
        storage_bucket: String::new(),
        backend_path: "raw/7_a.bin".to_string(),
        ulid,
        format: StoredFormat {
            layout: StoredLayout::Plain(ulid),
            ..StoredFormat::default()
        },
        created_by: test_user_id(),
        created_at: SystemTime::now(),
        staging: false,
        partial: false,
        blob_size: bytes.len() as u64,
        hashes: HashMap::from([
            (HASH_MD5.to_string(), md5::compute(bytes).0.to_vec()),
            (
                HASH_BLAKE3.to_string(),
                blake3::hash(bytes).as_bytes().to_vec(),
            ),
        ]),
    };
    let plain = PlainPath {
        path: "raw/a.bin~7".to_string(),
        ulid: Ulid::generate(),
        version_id: Ulid::generate(),
        if_not_exists: true,
        exact: true,
    };
    let resolved = ResolvedBackend::new(BackendRef::Group(backend_id), None);
    (handler, resolved, source, plain)
}

#[tokio::test]
async fn retries_transient_copies() {
    // A copy the storage refuses for now is retried later; no byte passes the node.
    let context = setup_two_backends().await;
    let (endpoint, seen) = copying_storage(None).await;
    let (handler, resolved, source, plain) = copy_source(&context, &endpoint);
    let event = handler.copy_plain(resolved, plain, source, None).await;
    assert!(
        matches!(event, BlobEvent::Error(BlobError::WriteError(_))),
        "{event:?}"
    );
    let seen = seen.lock().unwrap().clone();
    // The upload goes but, without versions, not the reservation; nothing reads the source.
    let aborted = |line: &String| line.starts_with("DELETE") && line.contains("uploadId");
    let unreserved = |line: &String| line.starts_with("DELETE") && !line.contains("uploadId");
    assert!(
        seen.iter().any(aborted) && !seen.iter().any(unreserved),
        "{seen:?}"
    );
    let read = |line: &String| line.starts_with("GET") || line.contains("7_a.bin");
    assert!(!seen.iter().any(read), "{seen:?}");
}

// The object cannot be deleted for now. The upload that its writer left open is aborted all the
// same, since nothing ends it later.
#[tokio::test]
async fn refused_delete_aborts() {
    let context = setup_two_backends().await;
    let (endpoint, seen) = copying_storage(None).await;
    let (handler, _, source, _) = copy_source(&context, &endpoint);
    let location = BackendLocation {
        storage_bucket: "lab".to_string(),
        format: StoredFormat::default(),
        ..source
    };
    let (operator, deletes) = failing_cleanup::operator_with_deletes();
    let path = location.backend_path.as_str();
    let cleaned = handler
        .clean_partial(None, true, Some(&operator), Some(path), Some(&location))
        .await;
    assert!(matches!(cleaned, Err(BlobError::DeleteError(_))));
    assert_eq!(deletes.load(std::sync::atomic::Ordering::SeqCst), 1);
    let seen = seen.lock().unwrap().clone();
    let aborted = |line: &String| line.starts_with("DELETE") && line.contains("uploadId=u1");
    assert!(seen.iter().any(aborted), "{seen:?}");
}

#[tokio::test]
async fn copies_without_reading() {
    // A copy of a source pinned by its ETag that answers the source MD5 asks for the copy
    // alone, never a read.
    let context = setup_two_backends().await;
    let md5 = hex::encode(md5::compute(b"renamed bytes").0);
    let (endpoint, seen) = copying_storage(Some(md5.clone())).await;
    let (handler, resolved, source, plain) = copy_source(&context, &endpoint);
    let event = handler
        .copy_plain(resolved, plain, source.clone(), Some(md5))
        .await;
    let BlobEvent::PlainWritten { location, .. } = event else {
        panic!("copy failed: {event:?}")
    };
    assert_eq!(location.get_blake3(), source.get_blake3());
    let seen = seen.lock().unwrap().clone();
    let methods: Vec<&str> = seen
        .iter()
        .filter_map(|line| line.split(' ').next())
        .collect();
    // The reservation, then the copy in one request.
    assert_eq!(methods, ["PUT", "PUT"], "{seen:?}");
}
