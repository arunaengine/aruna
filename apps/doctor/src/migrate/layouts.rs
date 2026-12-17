//! Rows stored before distributed buckets: shapes that gained trailing fields, replication jobs
//! whose key gained the member target or that lack a job id, and replaced queue and index rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::session_refs::{self, Layout};
use super::vault::Moves;
use super::{Rewrites, decode_error, rewrite_rows};
use crate::explorer::ExplorerError;
use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, NODE_STATS_KEYSPACE};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::blob::{
    BlobCleanupWork, BlobHeadKey, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::replication::ArunaArn;
use aruna_core::structs::storage::replication_queue::MemberTarget;
use aruna_core::structs::storage::replication_queue::ReplicateScopeInput;
use aruna_core::structs::storage::replication_queue::{BlobJobRecord, blob_job_key};
use aruna_core::structs::storage::replication_queue::{ReferenceAdvance, SyncOrigin};
use aruna_core::structs::storage::usage::{
    NodeUsageSnapshot, USAGE_GLOBAL_PREFIX, USAGE_GROUP_PREFIX, USAGE_PROGRESS_KEY, UsageCounters,
};
use fjall::{OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use serde::Deserialize;
use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;
use ulid::Ulid;

/// Rows to write or keys to delete in one keyspace.
pub(super) type KeyspaceRows<'k, R = (Vec<u8>, Vec<u8>)> =
    (&'k OptimisticTxKeyspace, &'static str, Vec<R>);

/// Policy records and heads before `life_id` (alpha.209) and before the original epoch (alpha.159).
pub(super) const HEAD_LAYOUTS: [Layout; 2] = [
    &[("CurrentVersionPointer", 3)],
    &[("CurrentVersionPointer", 2)],
];
/// Source connectors before the namespace.
pub(super) const CONNECTOR: Layout = &[("SourceConnector", 8)];
/// Live replication obligations before the member publications.
pub(super) const OBLIGATION: Layout = &[("LiveReplicationContinuation", 2)];
/// Replication jobs before the member target.
const REPLICATION_JOB: Layout = &[("BlobJobRecord", 11)];
/// Key prefix of the reference refresh jobs before one job per version.
const OLD_REFRESH: &[u8] = b"v1";
/// IRI index keys before the document cursor moved into the value.
const OLD_IRI_KEY: usize = 96;
/// Head rows read and committed per batch.
const HEAD_BATCH_ROWS: usize = 4096;

/// Rows of `T` in `layout`, which is its only older shape, with their keyspace.
pub(super) fn padded<'k, T>(
    db: &OptimisticTxDatabase,
    keyspace: &'k OptimisticTxKeyspace,
    name: &'static str,
    layout: Layout,
) -> Result<KeyspaceRows<'k>, ExplorerError>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    padded_any::<T>(db, keyspace, name, &[layout])
}

/// Rows of `T` matching any layout in `layouts`, newest first, re-encoded in the current shape.
pub(super) fn padded_any<'k, T>(
    db: &OptimisticTxDatabase,
    keyspace: &'k OptimisticTxKeyspace,
    name: &'static str,
    layouts: &[Layout],
) -> Result<KeyspaceRows<'k>, ExplorerError>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    let rows = rewrite_rows(db, keyspace, name, |value| {
        if session_refs::decode::<T>(value, &[]).is_ok() {
            return Ok(None);
        }
        let mut last_error = postcard::Error::DeserializeUnexpectedEnd;
        for layout in layouts {
            match session_refs::decode::<T>(value, layout) {
                Ok(current) => return Ok(Some(postcard::to_allocvec(&current)?)),
                Err(error) => last_error = error,
            }
        }
        Err(last_error)
    })?;
    Ok((keyspace, name, rows.rows))
}

/// Upgrades stored object heads from before `life_id` (and before `epoch`) in batches,
/// setting `life_id` to `None` when the target version is deleted and `Some(version_id)`
/// otherwise.
pub(super) fn blob_heads(
    db: &OptimisticTxDatabase,
    head_rows: &OptimisticTxKeyspace,
    deleted_versions: &HashSet<Vec<u8>>,
) -> Result<usize, ExplorerError> {
    blob_head_batches(db, head_rows, deleted_versions, HEAD_BATCH_ROWS)
}

fn blob_head_batches(
    db: &OptimisticTxDatabase,
    head_rows: &OptimisticTxKeyspace,
    deleted_versions: &HashSet<Vec<u8>>,
    batch_size: usize,
) -> Result<usize, ExplorerError> {
    let mut rewritten = 0;
    let mut after = None;
    loop {
        let start = after.take().map_or(Bound::Unbounded, Bound::Excluded);
        let mut rows = Vec::new();
        let mut read = 0;
        let mut last = None;
        for entry in db
            .read_tx()
            .range(head_rows, (start, Bound::Unbounded))
            .take(batch_size)
        {
            let (key, value) = entry.into_inner()?;
            read += 1;
            last = Some(key.to_vec());
            if session_refs::decode::<CurrentVersionPointer>(&value, &[]).is_ok() {
                continue;
            }
            let mut head = None;
            let mut last_error = postcard::Error::DeserializeUnexpectedEnd;
            for layout in HEAD_LAYOUTS {
                match session_refs::decode::<CurrentVersionPointer>(&value, layout) {
                    Ok(decoded) => {
                        head = Some(decoded);
                        break;
                    }
                    Err(error) => last_error = error,
                }
            }
            let Some(mut head) = head else {
                return Err(decode_error(BLOB_HEAD_KEYSPACE, &key, last_error));
            };
            let deleted = if deleted_versions.is_empty() {
                false
            } else {
                let head_key = BlobHeadKey::from_bytes(&key)
                    .map_err(|error| decode_error(BLOB_HEAD_KEYSPACE, &key, error))?;
                let vkey = VersionKey::new(&head_key.bucket, &head_key.key, head.version_id)
                    .to_bytes()
                    .map_err(|error| decode_error(BLOB_HEAD_KEYSPACE, &key, error))?;
                deleted_versions.contains(&vkey)
            };
            head.life_id = (!deleted).then_some(head.version_id);
            let bytes = head
                .to_bytes()
                .map_err(|error| decode_error(BLOB_HEAD_KEYSPACE, &key, error))?;
            rows.push((key.to_vec(), bytes));
        }
        if !rows.is_empty() {
            let mut txn = db.write_tx()?;
            rewritten += rows.len();
            for (key, value) in rows {
                txn.insert(head_rows.clone(), key, value);
            }
            txn.commit()?.map_err(|_| {
                ExplorerError::Decode("migration conflicted with a running node".to_string())
            })?;
        }
        if read < batch_size {
            return Ok(rewritten);
        }
        after = last;
    }
}

/// Key wait rows: a 24-byte bucket key reference, then the job key.
pub(super) const WAITS: (&[u8], usize) = (b"", 24);
/// Plaintext requests of copy jobs: `j`, then the job key.
pub(super) const CONSENTS: (&[u8], usize) = (b"j", 1);

/// Old to new keys of the replication jobs that moved.
pub(super) type Renamed = BTreeMap<Vec<u8>, Vec<u8>>;

/// A replication job as alpha.200 stored it, without its job id; before the member target it
/// lacked `distribution` too.
#[derive(Deserialize)]
#[serde(rename = "BlobJobRecord")]
struct StoredJob {
    input: ReplicateScopeInput,
    source_delete_marker: Option<bool>,
    due_at_ms: u64,
    attempts: u32,
    last_error: Option<String>,
    relationship_id: Option<Ulid>,
    enqueued_at_ms: u64,
    origin: Option<SyncOrigin>,
    upstream_sources: Vec<ArunaArn>,
    writer_auth_context: Option<AuthContext>,
    reference_advance: Option<ReferenceAdvance>,
    distribution: Option<MemberTarget>,
}

impl From<StoredJob> for BlobJobRecord {
    fn from(job: StoredJob) -> Self {
        Self {
            input: job.input,
            source_delete_marker: job.source_delete_marker,
            due_at_ms: job.due_at_ms,
            attempts: job.attempts,
            last_error: job.last_error,
            relationship_id: job.relationship_id,
            enqueued_at_ms: job.enqueued_at_ms,
            origin: job.origin,
            upstream_sources: job.upstream_sources,
            writer_auth_context: job.writer_auth_context,
            reference_advance: job.reference_advance,
            distribution: job.distribution,
            job_id: Ulid::generate(),
        }
    }
}

/// An older job row: the alpha.200 shape, else the shape before the member target.
fn stored_job(value: &[u8]) -> postcard::Result<StoredJob> {
    match postcard::take_from_bytes::<StoredJob>(value) {
        Ok((job, [])) => Ok(job),
        _ => session_refs::decode::<StoredJob>(value, REPLICATION_JOB),
    }
}

/// Replication jobs stored before the job id, each with a fresh one, in one pass: an alpha.200
/// row keeps its key, a row from before the member target moves to the key its record now has.
pub(super) fn replication_jobs(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    name: &str,
) -> Result<(Moves, Renamed), ExplorerError> {
    let mut moves = Moves {
        scanned: 0,
        rows: Vec::new(),
        removed: Vec::new(),
    };
    let mut renamed = Renamed::new();
    for entry in db.read_tx().iter(keyspace) {
        let (key, value) = entry.into_inner()?;
        moves.scanned += 1;
        if BlobJobRecord::from_bytes(&value).is_ok() {
            continue;
        }
        let record: BlobJobRecord = stored_job(&value)
            .map_err(|error| decode_error(name, &key, error))?
            .into();
        let moved = blob_job_key(&record).map_err(|error| decode_error(name, &key, error))?;
        let bytes =
            postcard::to_allocvec(&record).map_err(|error| decode_error(name, &key, error))?;
        if moved.as_ref() != key.as_ref() {
            moves.removed.push(key.to_vec());
            renamed.insert(key.to_vec(), moved.to_vec());
        }
        moves.rows.push((moved.to_vec(), bytes));
    }
    Ok((moves, renamed))
}

/// Rows under `prefix` that end in a moved job key after `head` bytes, moved with the job so a
/// key wake or a plaintext consent check still finds it.
pub(super) fn job_rows(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    (prefix, head): (&[u8], usize),
    renamed: &Renamed,
) -> Result<Moves, ExplorerError> {
    let mut moves = Moves {
        scanned: 0,
        rows: Vec::new(),
        removed: Vec::new(),
    };
    for entry in db.read_tx().prefix(keyspace, prefix) {
        let (key, value) = entry.into_inner()?;
        moves.scanned += 1;
        let Some((start, job)) = key.split_at_checked(head) else {
            continue;
        };
        let Some(moved) = renamed.get(job) else {
            continue;
        };
        moves.rows.push(([start, moved].concat(), value.to_vec()));
        moves.removed.push(key.to_vec());
    }
    Ok(moves)
}

/// Uncertain writes of a blob from before owners named whether the copy is announced in the
/// DHT. Every copy was announced then, so the owner gains `true` as its last value.
pub(super) fn cleanup_rows(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
) -> Result<Rewrites, ExplorerError> {
    let mut rows = Vec::new();
    let mut scanned = 0;
    for entry in db.read_tx().iter(keyspace) {
        let (key, value) = entry.into_inner()?;
        scanned += 1;
        if BlobCleanupWork::from_bytes(&value).is_ok() {
            continue;
        }
        // Every byte must be used, the appended flag too; the location's hash map would encode
        // again in another order, so a round trip cannot tell.
        let announced = [value.as_ref(), &[1]].concat();
        let read = session_refs::decode::<BlobCleanupWork>(&announced, &[]);
        if matches!(read, Ok(BlobCleanupWork::ReconcileWrite { .. })) {
            rows.push((key.to_vec(), announced));
        }
    }
    Ok(Rewrites { scanned, rows })
}

/// Reference refresh jobs keyed by their refresh time; the queue now keeps one per version
/// behind a due index, so these are never read again.
pub(super) fn old_refreshes(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
) -> Result<Vec<Vec<u8>>, ExplorerError> {
    let mut keys = Vec::new();
    for entry in db.read_tx().prefix(keyspace, OLD_REFRESH) {
        keys.push(entry.into_inner()?.0.to_vec());
    }
    Ok(keys)
}

/// The saved position of a cut-off usage rebuild; migrated rows lack the kept values it resumes from.
pub(super) fn rebuild_progress(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
) -> Result<Vec<Vec<u8>>, ExplorerError> {
    let saved = db.read_tx().get(keyspace, USAGE_PROGRESS_KEY)?;
    Ok(saved
        .map(|_| USAGE_PROGRESS_KEY.to_vec())
        .into_iter()
        .collect())
}

/// Usage snapshots from before the replica share and its record numbers, their last values,
/// which they gain as zero and empty; a peer's own publish replaces them.
pub(super) fn snapshot_rows<'k>(
    db: &OptimisticTxDatabase,
    keyspace: &'k OptimisticTxKeyspace,
) -> Result<KeyspaceRows<'k>, ExplorerError> {
    let share = postcard::to_allocvec(&(UsageCounters::default(), BTreeMap::<Ulid, u64>::new()))
        .map_err(|error| decode_error(NODE_STATS_KEYSPACE, &[], error))?;
    let mut rows = Vec::new();
    for prefix in [USAGE_GLOBAL_PREFIX, USAGE_GROUP_PREFIX] {
        for entry in db.read_tx().prefix(keyspace, prefix) {
            let (key, value) = entry.into_inner()?;
            if NodeUsageSnapshot::from_bytes(&value).is_ok() {
                continue;
            }
            let bytes = [value.as_ref(), &share].concat();
            if let Err(error) = NodeUsageSnapshot::from_bytes(&bytes) {
                return Err(decode_error(NODE_STATS_KEYSPACE, &key, error));
            }
            rows.push((key.to_vec(), bytes));
        }
    }
    Ok((keyspace, NODE_STATS_KEYSPACE, rows))
}

/// IRI index rows in the old key layout; the index rebuild at startup writes them anew.
pub(super) fn old_iri_rows(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
) -> Result<Vec<Vec<u8>>, ExplorerError> {
    let mut keys = Vec::new();
    for entry in db.read_tx().iter(keyspace) {
        let key = entry.into_inner()?.0;
        if key.len() == OLD_IRI_KEY {
            keys.push(key.to_vec());
        }
    }
    Ok(keys)
}

#[cfg(test)]
#[path = "layouts_tests.rs"]
mod tests;
