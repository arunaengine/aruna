//! Tries every storage fault inside storing, replacing and deleting an object with real files,
//! and inside completing an upload.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, UNIX_EPOCH};

use aruna_core::effects::{BlobEffect, Effect, IterEnd, IterStart, StorageEffect};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::handle::{CommitPart, Handle, StoragePort};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    APPLIED_ORDER_KEYSPACE, BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE,
    BLOB_RECLAIM_KEYSPACE, BLOB_VERSIONS_KEYSPACE, UPLOAD_KEYSPACE, USAGE_STATS_KEYSPACE,
};
use aruna_core::stream::BackendStream;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobCleanupWork, BlobHeadKey, BlobLocationKey, BlobVersion,
    BlobVersionState, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::multipart::{MultipartChecksumType, MultipartUpload};
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::structs::storage::usage::{
    BucketCounters, UsageCounters, usage_backend_keys, usage_bucket_key, usage_group_key,
};
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive, node_routing};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{read_value, scan_prefix, test_context, with_blob};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_storage::storage::worker::FjallStorage;
use aruna_test_harness::staging::create_test_bucket;
use craqle::commonstorage::{self, Durability, ErrorKind, Failure};
use tempfile::tempdir;
use tokio::sync::oneshot;
use ulid::Ulid;

use super::delete::{DeleteObjectInput, DeleteObjectOperation};
use super::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use crate::blob::cleanup::{CleanupNode, ProcessCleanupOperation, SweepUploadsOperation};
use crate::blob::reclaim_sweep::ReclaimSweepOperation;
use crate::s3::multipart::complete::{
    CompleteMultipartPart, CompleteUploadInput, CompleteUploadOperation,
};
use crate::s3::multipart::create::{CreateMultipartInput, CreateMultipartOperation};
use crate::s3::multipart::part_upload::{UploadPartInput, UploadPartOperation};
use crate::s3::usage::{global_shard_rows, global_sum};
use crate::s3::usage_rebuild::{RebuildStatsError, RebuildStatsOperation};

const BUCKET: &str = "faults";
const KEY: &str = "data.bin";
const OLD: &[u8] = b"the old content";
const NEW: &[u8] = b"the new and longer content";
/// Long after every grace of an upload that nobody continues and of a copy that nobody names.
const LATER_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// What happens to the object, and what a reader then finds.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    Store,
    Replace,
    /// Replaces the object with a completed upload. Its one part is the last, which may be small.
    Join,
    /// Covers the object with a delete marker.
    Cover,
    /// Deletes the object's only version for good.
    Remove,
    /// Deletes the delete marker over the object.
    Restore,
}

impl Change {
    /// The versions before and after the change, the current one last; `None` is a delete marker.
    fn versions(self) -> [&'static [Option<&'static [u8]>]; 2] {
        match self {
            Change::Store => [&[], &[Some(NEW)]],
            Change::Replace | Change::Join => [&[Some(OLD)], &[Some(OLD), Some(NEW)]],
            Change::Cover => [&[Some(OLD)], &[Some(OLD), None]],
            Change::Remove => [&[Some(OLD)], &[]],
            Change::Restore => [&[Some(OLD), None], &[Some(OLD)]],
        }
    }
}

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn group() -> Ulid {
    Ulid::from_bytes([2; 16])
}

fn owner() -> UserId {
    UserId::local(Ulid::from_bytes([3; 16]), realm())
}

fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&[65; 32]).public()
}

fn put(content: &'static [u8]) -> PutObjectOperation {
    PutObjectOperation::new(PutObjectConfig {
        user_id: owner(),
        group_id: group(),
        realm_id: realm(),
        node_id: node(),
        request: PutObjectInput {
            bucket: BUCKET.to_string(),
            key: KEY.to_string(),
            content_length: Some(content.len() as u64),
            body: Some(BackendStream::new(tokio_util::io::ReaderStream::new(
                content,
            ))),
        },
        expected_checksums: Vec::new(),
        checksum_type: None,
        exists: false,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: RoutingSnapshot::single(group()),
    })
}

fn delete(version_id: Option<Ulid>) -> DeleteObjectOperation {
    DeleteObjectOperation::new(DeleteObjectInput {
        bucket: BUCKET.to_string(),
        key: KEY.to_string(),
        version_id,
        group_id: group(),
        realm_id: realm(),
        node_id: node(),
        deleted_by: owner(),
    })
}

/// The current version, read past the store's calls so that no fault meets the read.
fn head(context: &DriverContext) -> Option<Ulid> {
    let key = BlobHeadKey::new(BUCKET, KEY).to_bytes().unwrap();
    let rows = MemoryStorage::rows(&context.storage_handle);
    let value = rows.get(&(BLOB_HEAD_KEYSPACE, key.into()))?;
    Some(CurrentVersionPointer::from_bytes(value).unwrap().version_id)
}

/// The content a reader of a version gets, or what is missing on the way to it.
async fn served(context: &DriverContext, version_id: Ulid) -> Result<Option<Vec<u8>>, String> {
    let storage = &context.storage_handle;
    let key = VersionKey::new(BUCKET, KEY, version_id).to_bytes().unwrap();
    let version = read_value(storage, BLOB_VERSIONS_KEYSPACE, key).await;
    let version = version.ok_or("the head names a version that is not stored")?;
    let (hash, encoding, backend) = match BlobVersion::from_bytes(&version).unwrap().state {
        BlobVersionState::Deleted => return Ok(None),
        BlobVersionState::Materialized {
            blob_hash,
            encoding,
            backend,
            ..
        } => (blob_hash, encoding, backend),
        other => return Err(format!("the version is stored as {other:?}")),
    };
    let key = BlobLocationKey::new(hash, encoding, backend).to_bytes();
    let location = read_value(storage, BLOB_LOCATIONS_KEYSPACE, key).await;
    let location = location.ok_or("the version names a copy that is not stored")?;
    let location = BackendLocation::from_bytes(&location).unwrap();
    let content = std::fs::read(location.get_full_path().unwrap());
    content
        .map(Some)
        .map_err(|error| format!("the file is gone: {error}"))
}

/// The files below `root` that hold an object's content.
fn content_files(root: &Path) -> BTreeSet<PathBuf> {
    let mut found = BTreeSet::new();
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(content_files(&path));
        } else if [OLD, NEW].contains(&&*std::fs::read(&path).unwrap()) {
            found.insert(path);
        }
    }
    found
}

/// Opens an upload and stores its only part.
async fn upload_part(context: &DriverContext) {
    let open = CreateMultipartOperation::new(CreateMultipartInput {
        bucket: BUCKET.to_string(),
        key: KEY.to_string(),
        group_id: group(),
        created_by: owner(),
        checksum_hint: None,
        routing: RoutingSnapshot::single(group()),
    });
    let upload_id = drive(open, context).await.unwrap().record.upload_id;
    let part = UploadPartOperation::new(UploadPartInput {
        bucket: BUCKET.to_string(),
        key: KEY.to_string(),
        upload_id,
        part_number: 1,
        content_length: Some(NEW.len() as u64),
        body: Some(BackendStream::new(tokio_util::io::ReaderStream::new(NEW))),
        created_by: owner(),
        expected_checksums: Vec::new(),
    });
    drive(part, context).await.unwrap();
}

/// Completes the one open upload.
fn join(context: &DriverContext) -> CompleteUploadOperation {
    let rows = MemoryStorage::rows(&context.storage_handle);
    let mut uploads = (rows.iter()).filter(|((space, _), _)| *space == UPLOAD_KEYSPACE);
    let upload = MultipartUpload::from_bytes(uploads.next().unwrap().1).unwrap();
    CompleteUploadOperation::new(CompleteUploadInput {
        bucket: BUCKET.to_string(),
        key: KEY.to_string(),
        upload_id: upload.upload_id,
        realm_id: realm(),
        node_id: node(),
        completed_parts: vec![CompleteMultipartPart {
            part_number: 1,
            etag: None,
            expected_checksums: Vec::new(),
        }],
        expected_checksums: Vec::new(),
        checksum_algorithm: None,
        checksum_type: MultipartChecksumType::Composite,
        checksum_type_explicit: false,
        object_size: None,
        created_by: owner(),
        quota_ceiling: None,
        now_ms: aruna_core::time::unix_timestamp_millis(),
    })
}

/// The stored counters of the object's bucket, group, backend and node, in readable form.
async fn counters(context: &DriverContext) -> BTreeMap<&'static str, String> {
    let storage = &context.storage_handle;
    let read = |key| read_value(storage, USAGE_STATS_KEYSPACE, key);
    let bucket = read(usage_bucket_key(BUCKET)).await;
    let bucket = bucket.map(|value| BucketCounters::from_bytes(&value).unwrap());
    let own = read(usage_group_key(group())).await;
    let own = own.map(|value| UsageCounters::from_bytes(&value).unwrap());
    let mut found = BTreeMap::from([
        ("bucket", format!("{:?}", bucket.unwrap_or_default())),
        ("group", format!("{:?}", own.unwrap_or_default())),
    ]);
    let global = global_shard_rows().into_iter().map(|(_, key)| key.to_vec());
    let backend = usage_backend_keys(&BackendRef::node_default());
    for (name, keys) in [("global", global.collect()), ("backend", backend)] {
        let mut values = Vec::new();
        for key in keys {
            values.push(read(key).await);
        }
        let sum = global_sum::<RebuildStatsError>(values);
        found.insert(name, format!("{:?}", sum.unwrap()));
    }
    found
}

impl Scenario for Change {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        with_blob(&test_context(storage), files).await
    }

    async fn seed(&self, context: &DriverContext) {
        create_test_bucket(context, group(), owner(), BUCKET).await;
        if *self != Change::Store {
            drive(put(OLD), context).await.unwrap();
        }
        match self {
            Change::Join => upload_part(context).await,
            Change::Restore => {
                drive(delete(None), context).await.unwrap();
            }
            _ => {}
        }
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let refusal = match self {
            Change::Store | Change::Replace => {
                (drive(put(NEW), context).await.err()).map(|error| error.to_string())
            }
            Change::Join => {
                (drive(join(context), context).await.err()).map(|error| error.to_string())
            }
            Change::Cover | Change::Remove | Change::Restore => {
                let version = head(context).filter(|_| *self != Change::Cover);
                (drive(delete(version), context).await.err()).map(|error| error.to_string())
            }
        };
        refusal.map_or(Ok(()), Err)
    }

    async fn recover(&self, context: &DriverContext) {
        let later_ms = aruna_core::time::unix_timestamp_millis() + LATER_MS;
        let sweep = drive(SweepUploadsOperation::new(later_ms), context).await;
        assert_eq!(sweep.unwrap().failed, 0);
        let later = UNIX_EPOCH + Duration::from_millis(later_ms);
        let reclaim = ReclaimSweepOperation::new(node_routing(context).catalog, later, None);
        assert_eq!(drive(reclaim, context).await.unwrap().failed, 0);
        loop {
            let node = CleanupNode {
                routing: node_routing(context),
                has_blob: true,
            };
            let pass = drive(ProcessCleanupOperation::new(node), context).await;
            if pass.unwrap().processed == 0 {
                return;
            }
        }
    }

    async fn check(
        &self,
        context: &DriverContext,
        files: &Path,
        acknowledged: bool,
    ) -> Vec<String> {
        let mut problems = Vec::new();
        let storage = &context.storage_handle;
        let current = head(context);
        let rows = scan_prefix(storage, BLOB_VERSIONS_KEYSPACE, &[]).await;
        let mut versions: Vec<_> = (rows.iter())
            .map(|(key, _)| VersionKey::from_bytes(key).unwrap().version_id)
            .filter(|version_id| Some(*version_id) != current)
            .collect();
        if current.is_none() && !versions.is_empty() {
            problems.push("no version is the current one".to_string());
        }
        versions.extend(current);
        let mut contents = Vec::new();
        for version_id in versions {
            match served(context, version_id).await {
                Ok(content) => contents.push(content),
                Err(problem) => problems.push(problem),
            }
        }
        let found: Vec<_> = contents.iter().map(Option::as_deref).collect();
        let [before, after] = self.versions();
        if found != after && (acknowledged || found != before) {
            problems.push(format!("the versions hold {found:?}"));
        }

        let copies = scan_prefix(storage, BLOB_LOCATIONS_KEYSPACE, &[]).await;
        if copies.len() != found.iter().flatten().count() {
            problems.push(format!("{} copies are kept for {found:?}", copies.len()));
        }
        let queued = scan_prefix(storage, BLOB_RECLAIM_KEYSPACE, &[]).await;
        if !queued.is_empty() {
            problems.push("a copy waits to be reclaimed".to_string());
        }
        let named: BTreeSet<PathBuf> = (copies.iter())
            .map(|(_, value)| BackendLocation::from_bytes(value).unwrap())
            .map(|location| location.get_full_path().unwrap().into())
            .collect();
        let stored = content_files(files);
        for path in named.difference(&stored) {
            problems.push(format!("{path:?} is registered but gone"));
        }
        for path in stored.difference(&named) {
            problems.push(format!("{path:?} is left without a record"));
        }

        // The context has no network, so a stored copy keeps the row that still announces it.
        for (_, value) in scan_prefix(&context.storage_handle, BLOB_CLEANUP_KEYSPACE, &[]).await {
            let work = BlobCleanupWork::from_bytes(&value).unwrap();
            let announces = match &work {
                BlobCleanupWork::ReconcileWrite { location, .. } => {
                    named.contains(Path::new(&location.get_full_path().unwrap()))
                }
                _ => false,
            };
            if !announces {
                problems.push(format!("cleanup never ends for {work:?}"));
            }
        }

        let counted = counters(context).await;
        drive(RebuildStatsOperation::new(), context).await.unwrap();
        for (name, recount) in counters(context).await {
            if counted[name] != recount {
                let counted = &counted[name];
                problems.push(format!("{name} counts {counted}, a recount {recount}"));
            }
        }
        problems
    }
}

#[tokio::test]
async fn storing_survives_faults() {
    assert_sound(&Change::Store).await;
}

#[tokio::test]
async fn replacing_survives_faults() {
    assert_sound(&Change::Replace).await;
}

#[tokio::test]
async fn joining_survives_faults() {
    assert_sound(&Change::Join).await;
}

#[tokio::test]
async fn covering_survives_faults() {
    assert_sound(&Change::Cover).await;
}

#[tokio::test]
async fn removing_survives_faults() {
    assert_sound(&Change::Remove).await;
}

#[tokio::test]
async fn restoring_survives_faults() {
    assert_sound(&Change::Restore).await;
}

/// Holds the storage thread at the end of a commit until the test lets it go on.
struct Gate(oneshot::Sender<()>, mpsc::Receiver<()>);

impl CommitPart for Gate {
    fn durability(&self) -> Durability {
        Durability::Buffer
    }

    fn publish(self: Box<Self>) {
        let Self(reached, open) = *self;
        let _ = reached.send(());
        let _ = open.recv();
    }

    fn refuse(self: Box<Self>, _error: &commonstorage::Error) {}
}

/// Holds the storage thread, and gives what lets it go on.
async fn hold_thread(storage: &StorageHandle) -> mpsc::Sender<()> {
    let (reached, at_gate) = oneshot::channel();
    let (open, gate) = mpsc::channel();
    let txn = storage.database().unwrap().transaction().unwrap();
    let owner = StoragePort::attach(storage, txn, Box::new(Gate(reached, gate)));
    let mut owner = owner.unwrap();
    let txn_id = owner.id().unwrap();
    owner.finish();
    let storage = storage.clone();
    tokio::spawn(async move {
        let commit = StorageEffect::CommitTransaction { txn_id };
        storage.send_storage_effect(commit).await
    });
    at_gate.await.unwrap();
    open
}

/// Queues reads on the bulk lane that keep the storage thread busy whenever nothing waits on the
/// other lane, from a runtime of their own whose time never pauses.
async fn fill_lane(storage: &StorageHandle) {
    let (bulk, (queued, waiting)) = (storage.bulk(), oneshot::channel());
    std::thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_time().build().unwrap();
        runtime.block_on(async {
            let mut reads = tokio::task::JoinSet::new();
            for _ in 0..2_000 {
                let bulk = bulk.clone();
                let read = StorageEffect::IterRange {
                    key_space: APPLIED_ORDER_KEYSPACE,
                    start: IterStart::At(Key::default()),
                    end: IterEnd::Before(Key::from(&[0xff][..])),
                    limit: usize::MAX,
                    max_bytes: usize::MAX,
                    txn_id: None,
                };
                reads.spawn(async move { bulk.send_storage_effect(read).await });
            }
            tokio::task::yield_now().await;
            queued.send(()).unwrap();
            reads.join_all().await;
        });
    });
    waiting.await.unwrap();
}

/// The bulk lane of `real`, where the first commit waits behind many reads and a storage thread
/// that stands still. `held` gets what lets the thread go on.
fn busy_lane(real: &StorageHandle, held: oneshot::Sender<mpsc::Sender<()>>) -> StorageHandle {
    let (lane, receivers) = real.proxy_channels();
    drop(receivers.bulk);
    let (real, runtime) = (real.clone(), tokio::runtime::Handle::current());
    std::thread::spawn(move || {
        let mut held = Some(held);
        while let Ok((effect, response, _, _, in_flight)) = receivers.foreground.recv() {
            let commits = matches!(effect, StorageEffect::CommitTransaction { .. });
            let (real, held) = (real.clone(), held.take_if(|_| commits));
            runtime.spawn(async move {
                let bulk = real.bulk();
                if let Some(held) = held {
                    let open = hold_thread(&real).await;
                    fill_lane(&real).await;
                    held.send(open).unwrap();
                }
                let Event::Storage(event) = bulk.send_storage_effect(effect).await else {
                    panic!("a storage call answers a storage event");
                };
                let _ = response.send(event);
                drop(in_flight);
            });
        }
    });
    lane
}

// The commit of a write waits too long on the bulk lane, and the clean-up in the foreground
// overtakes it. No version is listed whose content the clean-up deleted.
#[tokio::test]
async fn late_commit_refused() {
    let (rows, files) = (tempdir().unwrap(), tempdir().unwrap());
    let storage = FjallStorage::open_test(rows.path().to_str().unwrap()).unwrap();
    let context = with_blob(&test_context(storage.clone()), files.path()).await;
    create_test_bucket(&context, group(), owner(), BUCKET).await;
    // What the reads ahead of the commit read.
    let writes = (0..2_000_u32).map(|row| {
        let key = Key::from(&row.to_be_bytes()[..]);
        (APPLIED_ORDER_KEYSPACE, key.clone(), key)
    });
    let writes = StorageEffect::BatchWrite {
        writes: writes.collect(),
        txn_id: None,
    };
    storage.send_storage_effect(writes).await;
    let (held, holding) = oneshot::channel();
    let late = DriverContext {
        storage_handle: busy_lane(&storage, held),
        ..context.clone()
    };
    let write = tokio::spawn(async move { drive(put(NEW), &late).await.map(drop) });
    let open = holding.await.unwrap();
    // Every wait for the thread that stands still ends at once.
    tokio::time::pause();
    let written = write.await.unwrap();
    tokio::time::resume();
    assert!(written.is_err(), "the write is refused");

    open.send(()).unwrap();
    Change::Store.recover(&context).await;
    while storage.in_flight() > 0 {
        tokio::task::yield_now().await;
    }
    let versions = scan_prefix(&storage, BLOB_VERSIONS_KEYSPACE, &[]).await;
    for (key, _) in &versions {
        let version_id = VersionKey::from_bytes(key).unwrap().version_id;
        assert_eq!(served(&context, version_id).await, Ok(Some(NEW.to_vec())));
    }
    assert!(versions.is_empty());
    assert!(content_files(files.path()).is_empty());
}

// The sync of the commit fails, so after a restart the object can be there or not. Until then the
// database answers reads without the object, and no clean-up takes that for a proof.
#[tokio::test]
async fn refused_database_keeps() {
    let (rows, files) = (tempdir().unwrap(), tempdir().unwrap());
    let storage = FjallStorage::open_test(rows.path().to_str().unwrap()).unwrap();
    let context = with_blob(&test_context(storage.clone()), files.path()).await;
    create_test_bucket(&context, group(), owner(), BUCKET).await;
    let (held, holding) = oneshot::channel();
    let failing = DriverContext {
        storage_handle: busy_lane(&storage, held),
        ..context.clone()
    };
    let write = tokio::spawn(async move { drive(put(NEW), &failing).await.map(drop) });
    let open = holding.await.unwrap();
    let database = storage.database().unwrap();
    let error = commonstorage::Error::new(ErrorKind::Io, "no disk");
    database.fail_next(Failure::BeforeChange, error);
    open.send(()).unwrap();
    assert!(write.await.unwrap().is_err());
    assert!(database.is_refused());
    let written = content_files(files.path());
    assert_eq!(written.len(), 1);

    let node = CleanupNode {
        routing: node_routing(&context),
        has_blob: true,
    };
    let _ = drive(ProcessCleanupOperation::new(node), &context).await;
    assert_eq!(content_files(files.path()), written);
    // Every other clean-up deletes with this effect.
    let work = scan_prefix(&storage, BLOB_CLEANUP_KEYSPACE, &[]).await;
    let BlobCleanupWork::ReconcileReservation { location } =
        BlobCleanupWork::from_bytes(&work[0].1).unwrap()
    else {
        panic!("the write left its reservation");
    };
    let delete = Effect::blob(BlobEffect::Delete { location });
    let deleted = context.blob_handle.as_ref().unwrap().send_effect(delete);
    assert!(matches!(deleted.await.into_blob(), Ok(BlobEvent::Error(_))));
    assert_eq!(content_files(files.path()), written);
}
