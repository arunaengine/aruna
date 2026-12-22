//! Tries every storage fault inside storing, replacing and deleting an object with real files,
//! and inside completing an upload.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH};

use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_RECLAIM_KEYSPACE,
    BLOB_VERSIONS_KEYSPACE, UPLOAD_KEYSPACE, USAGE_STATS_KEYSPACE,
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
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive, node_routing};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{read_value, scan_prefix, test_context, with_blob};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::staging::create_test_bucket;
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
