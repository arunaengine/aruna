//! Stores and reads one object through the public operations, and compares a node's counters,
//! files and transactions with its rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, USAGE_STATS_KEYSPACE,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    BackendLocation, BlobCleanupWork, BlobHeadKey, CurrentVersionPointer,
};
use aruna_core::structs::storage::usage::{
    USAGE_COMPLETE_KEY, USAGE_PROGRESS_KEY, USAGE_REBUILD_KEY,
};
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive, node_routing};
use aruna_storage::storage::memory::MemoryStorage;
use futures_util::TryStreamExt;
use ulid::Ulid;

use crate::blob::cleanup::{CleanupNode, ProcessCleanupOperation, SweepUploadsOperation};
use crate::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation};
use crate::s3::object::put::PutObjectOperation;
use crate::s3::usage_rebuild::RebuildStatsOperation;
use crate::testing_objects::put_config;

pub(crate) const BUCKET: &str = "copied";
pub(crate) const KEY: &str = "data.bin";
pub(crate) const CONTENT: &[u8] = b"the content of the object";
/// The secret of [`node`].
pub(crate) const SECRET: [u8; 32] = [65; 32];
/// Long after every grace of an upload that nobody continues.
const LATER_MS: u64 = 30 * 24 * 60 * 60 * 1000;

pub(crate) fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

pub(crate) fn group() -> Ulid {
    Ulid::from_bytes([2; 16])
}

pub(crate) fn owner() -> UserId {
    UserId::local(Ulid::from_parts(5, 5), realm())
}

pub(crate) fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&SECRET).public()
}

pub(crate) async fn store_object(context: &DriverContext) {
    let config = put_config(realm(), group(), node(), BUCKET, KEY, CONTENT);
    drive(PutObjectOperation::new(config), context)
        .await
        .unwrap();
}

/// The content a reader of the object gets, `None` where it has no current version.
pub(crate) async fn read_object(context: &DriverContext) -> Result<Option<Vec<u8>>, String> {
    let get = GetObjectOperation::new(GetObjectInput {
        bucket: BUCKET.to_string(),
        key: KEY.to_string(),
        version_id: None,
        range: None,
        group_id: group(),
        user_identity: owner(),
        realm_id: realm(),
        node_id: node(),
    });
    let found = match drive(get, context).await {
        Ok(found) => found,
        Err(GetObjectError::NoSuchKey) => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    let chunks: Result<Vec<_>, _> = found.blob.0.try_collect().await;
    let chunks = chunks.map_err(|error| error.to_string())?;
    Ok(Some(chunks.concat()))
}

/// The rows of `space`, read past the store's calls so that no fault meets the read.
pub(crate) fn stored(context: &DriverContext, space: &str) -> BTreeMap<Vec<u8>, Vec<u8>> {
    (MemoryStorage::rows(&context.storage_handle).into_iter())
        .filter(|((found, _), _)| *found == space)
        .map(|((_, key), value)| (key.to_vec(), value.to_vec()))
        .collect()
}

/// The current version of the object.
pub(crate) fn head_version(context: &DriverContext) -> Option<Ulid> {
    let key = BlobHeadKey::new(BUCKET, KEY).to_bytes().unwrap();
    let heads = stored(context, BLOB_HEAD_KEYSPACE);
    let pointer = CurrentVersionPointer::from_bytes(heads.get(&key)?).unwrap();
    Some(pointer.version_id)
}

/// Sweeps abandoned uploads and works the cleanup queue off, as the timers of the node do.
pub(crate) async fn sweep_blobs(context: &DriverContext) {
    let later_ms = aruna_core::time::unix_timestamp_millis() + LATER_MS;
    let sweep = drive(SweepUploadsOperation::new(later_ms), context).await;
    assert_eq!(sweep.unwrap().failed, 0);
    let node = || CleanupNode {
        routing: node_routing(context),
        has_blob: true,
    };
    let pass = || drive(ProcessCleanupOperation::new(node()), context);
    while pass().await.unwrap().processed > 0 {}
}

/// What does not fit the rows of a node at rest: each counter shard against its recount, the
/// files below `files`, cleanup work that never ends and open transactions.
pub(crate) async fn unsettled(context: &DriverContext, files: &Path) -> Vec<String> {
    let mut problems = Vec::new();
    let open = context.storage_handle.pending_transactions();
    if open > 0 {
        problems.push(format!("{open} transactions stay open"));
    }

    let named: BTreeSet<PathBuf> = (stored(context, BLOB_LOCATIONS_KEYSPACE).values())
        .map(|value| BackendLocation::from_bytes(value).unwrap())
        .map(|location| location.get_full_path().unwrap().into())
        .collect();
    let written = content_files(files);
    if named != written {
        problems.push(format!("{named:?} are registered, {written:?} are stored"));
    }
    for value in stored(context, BLOB_CLEANUP_KEYSPACE).values() {
        let work = BlobCleanupWork::from_bytes(value).unwrap();
        problems.push(format!("cleanup never ends for {work:?}"));
    }

    let counted = counters(context);
    drive(RebuildStatsOperation::new(), context).await.unwrap();
    let recount = counters(context);
    let keys: BTreeSet<_> = counted.keys().chain(recount.keys()).collect();
    for key in keys {
        let (row, wanted) = (counted.get(key), recount.get(key));
        if row != wanted {
            let key = String::from_utf8_lossy(key);
            problems.push(format!("counter {key:?} is {row:?}, a recount {wanted:?}"));
        }
    }
    problems
}

/// Every counter row but those of the rebuild itself; one that counts nothing is as good as none.
fn counters(context: &DriverContext) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut rows = stored(context, USAGE_STATS_KEYSPACE);
    let own = [USAGE_COMPLETE_KEY, USAGE_PROGRESS_KEY, USAGE_REBUILD_KEY];
    rows.retain(|key, value| !own.contains(&&**key) && value.iter().any(|byte| *byte != 0));
    rows
}

/// The files below `root` that hold the object's content.
fn content_files(root: &Path) -> BTreeSet<PathBuf> {
    let mut found = BTreeSet::new();
    let mut folders = vec![root.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            match path.is_dir() {
                true => folders.push(path),
                false if std::fs::read(&path).unwrap() == CONTENT => {
                    found.insert(path);
                }
                false => {}
            }
        }
    }
    found
}
