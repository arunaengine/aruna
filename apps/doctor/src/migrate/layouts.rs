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
        let announced = [value.as_ref(), &[1]].concat();
        let Ok(work @ BlobCleanupWork::ReconcileWrite { .. }) =
            BlobCleanupWork::from_bytes(&announced)
        else {
            continue;
        };
        if work.to_bytes().is_ok_and(|bytes| bytes == announced) {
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
mod tests {
    use super::super::migrate_output;
    use super::super::tests::{read, write};
    use super::*;
    use aruna_core::keyspaces::{
        BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, COPY_WAIT_KEYSPACE,
        IRI_INDEX_KEYSPACE, PLAINTEXT_COPY_KEYSPACE, REFRESH_JOB_KEYSPACE,
        REPLICATION_JOB_KEYSPACE,
    };
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::placement::policy::attachment::{
        BULK_INTENT_KEYSPACE, POLICY_MUTATION_KEYSPACE, PolicyIntent, PolicyIntentOutcome,
        PolicyMutationParams, PolicyMutationRecord, PolicyRefMode,
    };
    use aruna_core::structs::storage::blob::{
        BackendLocation, BackendRef, BlobHeadKey, BlobVersion, BlobVersionState,
        CurrentVersionPointer, VersionKey, WriteOwner,
    };
    use aruna_core::structs::storage::distribution::OriginalEpoch;
    use aruna_core::structs::storage::format::{EncodingClass, StoredFormat};
    use aruna_core::structs::storage::replication_queue::ReplicationMode;
    use aruna_core::structs::storage::replication_queue::{
        ReplicateScopeInput, ReplicateScopeTarget,
    };
    use aruna_core::user::id::UserId;
    use serde::Serialize;
    use std::collections::HashMap;
    use std::time::SystemTime;
    use ulid::Ulid;

    #[test]
    fn relays_distributed_rows() {
        // Each row stored before distributed buckets becomes its current encoding, a
        // replication job moves to its current key, and replaced queue and index rows go.
        let realm_id = RealmId([2; 32]);
        let head = CurrentVersionPointer::new(Ulid::from(1))
            .with_life(Some(Ulid::from(2)))
            .to_bytes()
            .unwrap();
        let job = job(ReplicateScopeTarget::Bucket);
        let job_key = blob_job_key(&job).unwrap().to_vec();
        let job_bytes = stored(&job);
        let work = BlobCleanupWork::ReconcileWrite {
            location: BackendLocation {
                backend: BackendRef::node_default(),
                storage_class: None,
                root: "/data".to_string(),
                storage_bucket: "b".to_string(),
                backend_path: "k".to_string(),
                ulid: Ulid::from(5),
                format: StoredFormat::default(),
                created_by: UserId::default(),
                created_at: SystemTime::UNIX_EPOCH,
                staging: false,
                partial: false,
                blob_size: 4,
                hashes: HashMap::new(),
            },
            owner: WriteOwner::Blob {
                blake3: [4; 32],
                realm_id,
                ttl_ms: 9,
                announce: true,
            },
        }
        .to_bytes()
        .unwrap();
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("db");
        let heads = vec![(b"head".as_slice(), head.clone())];
        write(&path, BLOB_HEAD_KEYSPACE, heads);
        let old_key = &job_key[..job_key.len() - 1];
        let old_job = job_bytes[..job_bytes.len() - 1].to_vec();
        write(&path, REPLICATION_JOB_KEYSPACE, vec![(old_key, old_job)]);
        let wait = |job: &[u8]| [[5; 24].as_slice(), job].concat();
        let old_wait = wait(old_key);
        write(&path, COPY_WAIT_KEYSPACE, vec![(&old_wait, vec![0])]);
        let consent = |job: &[u8]| [b"j".as_slice(), job].concat();
        let relationship = [b"r".as_slice(), &[6; 16]].concat();
        let old_consent = consent(old_key);
        let consents = vec![
            (old_consent.as_slice(), vec![1]),
            (relationship.as_slice(), vec![2]),
        ];
        write(&path, PLAINTEXT_COPY_KEYSPACE, consents);
        write(
            &path,
            BLOB_CLEANUP_KEYSPACE,
            vec![(b"work", work[..work.len() - 1].to_vec())],
        );
        let refreshes = vec![
            (b"v1job".as_slice(), vec![1]),
            (b"v2job".as_slice(), vec![2]),
        ];
        write(&path, REFRESH_JOB_KEYSPACE, refreshes);
        let iri = vec![
            ([7; 96].as_slice(), Vec::new()),
            ([8; 80].as_slice(), vec![9]),
        ];
        write(&path, IRI_INDEX_KEYSPACE, iri);

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        // Heads stay exactly as stored.
        let heads = read(&path, BLOB_HEAD_KEYSPACE);
        assert_eq!(heads[b"head".as_slice()], head);
        let jobs = read(&path, REPLICATION_JOB_KEYSPACE);
        assert_eq!(jobs.keys().collect::<Vec<_>>(), vec![&job_key]);
        assert_eq!(migrated(&jobs[&job_key], &job), job);
        assert_eq!(read(&path, BLOB_CLEANUP_KEYSPACE)[b"work".as_slice()], work);
        let refreshes = read(&path, REFRESH_JOB_KEYSPACE);
        assert_eq!(refreshes.keys().collect::<Vec<_>>(), vec![b"v2job"]);
        let iri = read(&path, IRI_INDEX_KEYSPACE);
        assert_eq!(iri.keys().map(Vec::len).collect::<Vec<_>>(), vec![80]);
        let waits = read(&path, COPY_WAIT_KEYSPACE);
        assert_eq!(
            waits.into_iter().collect::<Vec<_>>(),
            vec![(wait(&job_key), vec![0])]
        );
        let consents = read(&path, PLAINTEXT_COPY_KEYSPACE);
        let expected = BTreeMap::from([(consent(&job_key), vec![1]), (relationship, vec![2])]);
        assert_eq!(consents, expected);
        assert_eq!(output.relaid_rows.values().sum::<usize>(), 4);
        assert_eq!(output.stale_rows_deleted.values().sum::<usize>(), 5);
        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert!(again.relaid_rows.is_empty() && again.stale_rows_deleted.is_empty());
    }

    /// A live replication job of `target`.
    fn job(target: ReplicateScopeTarget) -> BlobJobRecord {
        let realm_id = RealmId([2; 32]);
        let input = ReplicateScopeInput {
            bucket: "data".to_string(),
            target,
            target_node_id: iroh::SecretKey::from_bytes(&[3; 32]).public(),
            auth_context: AuthContext {
                user_id: UserId::nil(realm_id),
                realm_id,
                path_restrictions: None,
                session: None,
            },
            replicate_delete_markers: true,
            mode: ReplicationMode::Live,
        };
        BlobJobRecord::new(input, None, 5, Ulid::generate())
    }

    /// The bytes alpha.200 stored for `job`: the record without its trailing job id.
    fn stored(job: &BlobJobRecord) -> Vec<u8> {
        let bytes = job.to_bytes().unwrap();
        let id = postcard::to_allocvec(&job.job_id).unwrap().len();
        bytes[..bytes.len() - id].to_vec()
    }

    /// A migrated row with the original's job id, after checking that it got a fresh one.
    fn migrated(bytes: &[u8], original: &BlobJobRecord) -> BlobJobRecord {
        let record = BlobJobRecord::from_bytes(bytes).unwrap();
        assert_ne!(record.job_id, original.job_id);
        BlobJobRecord {
            job_id: original.job_id,
            ..record
        }
    }

    #[test]
    fn mints_job_ids() {
        // In one database, a current job stays, an alpha.200 job keeps its key, and a job from
        // before the member target moves with its wait row; both older ones get distinct ids.
        let current = job(ReplicateScopeTarget::Prefix("a/".to_string()));
        let recent = job(ReplicateScopeTarget::Prefix("b/".to_string()));
        let oldest = job(ReplicateScopeTarget::Prefix("c/".to_string()));
        let key = |job: &BlobJobRecord| blob_job_key(job).unwrap().to_vec();
        let old_key = key(&oldest)[..key(&oldest).len() - 1].to_vec();
        let old_bytes = stored(&oldest)[..stored(&oldest).len() - 1].to_vec();
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("db");
        let rows = [
            (key(&current), current.to_bytes().unwrap()),
            (key(&recent), stored(&recent)),
            (old_key.clone(), old_bytes),
        ];
        let rows = (rows.iter()).map(|(key, value)| (key.as_slice(), value.clone()));
        write(&path, REPLICATION_JOB_KEYSPACE, rows.collect());
        let wait = |job: &[u8]| [[5; 24].as_slice(), job].concat();
        write(&path, COPY_WAIT_KEYSPACE, vec![(&wait(&old_key), vec![0])]);

        migrate_output(path.to_str().unwrap()).unwrap();

        let jobs = read(&path, REPLICATION_JOB_KEYSPACE);
        assert_eq!(jobs.len(), 3);
        assert_eq!(jobs[&key(&current)], current.to_bytes().unwrap());
        assert_eq!(migrated(&jobs[&key(&recent)], &recent), recent);
        assert_eq!(migrated(&jobs[&key(&oldest)], &oldest), oldest);
        let ids = [&key(&recent), &key(&oldest)]
            .map(|key| BlobJobRecord::from_bytes(&jobs[key]).unwrap().job_id);
        assert_ne!(ids[0], ids[1]);
        let waits = read(&path, COPY_WAIT_KEYSPACE);
        assert_eq!(waits.keys().collect::<Vec<_>>(), vec![&wait(&key(&oldest))]);
        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert!(again.relaid_rows.is_empty() && again.stale_rows_deleted.is_empty());
        assert_eq!(read(&path, REPLICATION_JOB_KEYSPACE), jobs);
    }

    #[test]
    fn restarts_cut_rebuild() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let entries: Vec<(&[u8], Vec<u8>)> = vec![(USAGE_PROGRESS_KEY, vec![1, 2, 3])];
        write(&path, aruna_core::keyspaces::USAGE_STATS_KEYSPACE, entries);

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!(output.stale_rows_deleted["usage_stats"], 1);
        let rows = read(&path, aruna_core::keyspaces::USAGE_STATS_KEYSPACE);
        assert!(!rows.contains_key(USAGE_PROGRESS_KEY));
        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert!(again.stale_rows_deleted.is_empty());
    }

    #[test]
    fn pads_usage_snapshots() {
        // Snapshots from before the replica share gain a zero one; other usage rows stay.
        use aruna_core::structs::storage::usage::{
            UsageCounters, usage_global_key, usage_snapshot_key,
        };
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let node_id = iroh::SecretKey::from_bytes(&[4; 32]).public();
        let snapshot = NodeUsageSnapshot {
            node_id,
            counters: UsageCounters {
                objects: 3,
                ..Default::default()
            },
            replicas: UsageCounters::default(),
            revisions: Default::default(),
        };
        let current = snapshot.to_bytes().unwrap();
        let share = (UsageCounters::default(), BTreeMap::<Ulid, u64>::new());
        let share = postcard::to_allocvec(&share).unwrap();
        let old = current[..current.len() - share.len()].to_vec();
        let global = usage_global_key(node_id);
        let group = usage_snapshot_key(Ulid::from_bytes([6; 16]), node_id);
        let entries: Vec<(&[u8], Vec<u8>)> = vec![
            (global.as_slice(), old.clone()),
            (group.as_slice(), old),
            (b"dirty/global", vec![7; 16]),
        ];
        write(&path, NODE_STATS_KEYSPACE, entries);

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!(output.relaid_rows[NODE_STATS_KEYSPACE], 2);
        let rows = read(&path, NODE_STATS_KEYSPACE);
        assert_eq!(rows[&global], current);
        assert_eq!(rows[&group], current);
        assert_eq!(rows[b"dirty/global".as_slice()], vec![7; 16]);
        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert!(again.relaid_rows.is_empty());
    }

    #[test]
    fn upgrades_blob_heads() {
        #[derive(Serialize)]
        struct Head2(Ulid, u64);
        #[derive(Serialize)]
        struct Head3(Ulid, u64, OriginalEpoch);

        let v_live2 = Ulid::from_bytes([1; 16]);
        let v_live3 = Ulid::from_bytes([2; 16]);
        let v_del3 = Ulid::from_bytes([3; 16]);
        let v_cur4 = Ulid::from_bytes([4; 16]);
        let life4 = Ulid::from_bytes([5; 16]);

        let live_version = |state: BlobVersionState| {
            BlobVersion {
                created_at: SystemTime::UNIX_EPOCH,
                created_by: UserId::default(),
                state,
                metadata: HashMap::new(),
                published_by: None,
                placement_policies: Vec::new(),
                original_epoch: OriginalEpoch::default(),
                generation: 1,
                identity: None,
                origin: None,
                hop: None,
            }
            .to_bytes()
            .unwrap()
        };
        let mat_state = BlobVersionState::Materialized {
            blob_hash: [7; 32],
            backend: BackendRef::node_default(),
            encoding: EncodingClass::Raw,
            source: None,
        };

        let key2 = BlobHeadKey::new("b", "live2").to_bytes().unwrap();
        let key3 = BlobHeadKey::new("b", "live3").to_bytes().unwrap();
        let key_del = BlobHeadKey::new("b", "del3").to_bytes().unwrap();
        let key4 = BlobHeadKey::new("b", "cur4").to_bytes().unwrap();
        let cur4_bytes = CurrentVersionPointer::new(v_cur4)
            .with_life(Some(life4))
            .to_bytes()
            .unwrap();

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("db");
        write(
            &path,
            BLOB_VERSIONS_KEYSPACE,
            vec![
                (
                    &VersionKey::new("b", "live2", v_live2).to_bytes().unwrap(),
                    live_version(mat_state.clone()),
                ),
                (
                    &VersionKey::new("b", "live3", v_live3).to_bytes().unwrap(),
                    live_version(mat_state),
                ),
                (
                    &VersionKey::new("b", "del3", v_del3).to_bytes().unwrap(),
                    live_version(BlobVersionState::Deleted),
                ),
            ],
        );
        write(
            &path,
            BLOB_HEAD_KEYSPACE,
            vec![
                (
                    key2.as_slice(),
                    postcard::to_allocvec(&Head2(v_live2, 2)).unwrap(),
                ),
                (
                    key3.as_slice(),
                    postcard::to_allocvec(&Head3(v_live3, 4, OriginalEpoch(3))).unwrap(),
                ),
                (
                    key_del.as_slice(),
                    postcard::to_allocvec(&Head3(v_del3, 6, OriginalEpoch::default())).unwrap(),
                ),
                (key4.as_slice(), cur4_bytes.clone()),
            ],
        );

        let full_head = CurrentVersionPointer::new_with_generation(v_live3, 4)
            .with_epoch(OriginalEpoch(3))
            .with_life(Some(life4));
        let mutation = PolicyMutationRecord {
            mutation_id: Ulid::from_bytes([8; 16]),
            params: PolicyMutationParams {
                bucket: "b".to_string(),
                key: "live3".to_string(),
                expected_head: full_head.clone(),
                bucket_identity: (
                    Ulid::from_bytes([9; 16]),
                    SystemTime::UNIX_EPOCH,
                    UserId::default(),
                ),
                target_refs: Vec::new(),
                mode: PolicyRefMode::Union,
            },
            successor_version_id: v_live3,
            effective_refs: Vec::new(),
            materialized: true,
        };
        let intent = PolicyIntent {
            operation_id: Ulid::from_bytes([10; 16]),
            key: "live3".to_string(),
            observed_head: full_head.clone(),
            successor_version_id: v_live3,
            outcome: PolicyIntentOutcome::Planned,
        };
        let old_head3 = postcard::to_allocvec(&Head3(v_live3, 4, OriginalEpoch(3))).unwrap();
        let cut = postcard::to_allocvec(&full_head).unwrap();
        let patch = |raw: Vec<u8>| {
            let pos = raw
                .windows(cut.len())
                .position(|part| part == cut.as_slice())
                .unwrap();
            [&raw[..pos], old_head3.as_slice(), &raw[pos + cut.len()..]].concat()
        };
        let old_mutation = patch(mutation.to_bytes().unwrap());
        let old_intent = patch(intent.to_bytes().unwrap());

        write(&path, POLICY_MUTATION_KEYSPACE, vec![(b"m", old_mutation)]);
        write(&path, BULK_INTENT_KEYSPACE, vec![(b"i", old_intent)]);

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!(output.relaid_rows.get(BLOB_HEAD_KEYSPACE), Some(&3));
        assert_eq!(output.relaid_rows.get(POLICY_MUTATION_KEYSPACE), Some(&1));
        assert_eq!(output.relaid_rows.get(BULK_INTENT_KEYSPACE), Some(&1));

        let heads = read(&path, BLOB_HEAD_KEYSPACE);
        let got2 = CurrentVersionPointer::from_bytes(&heads[&key2]).unwrap();
        assert_eq!(
            (got2.version_id, got2.generation, got2.epoch, got2.life_id),
            (v_live2, 2, OriginalEpoch::default(), Some(v_live2))
        );
        let got3 = CurrentVersionPointer::from_bytes(&heads[&key3]).unwrap();
        assert_eq!(
            (got3.version_id, got3.generation, got3.epoch, got3.life_id),
            (v_live3, 4, OriginalEpoch(3), Some(v_live3))
        );
        let got_del = CurrentVersionPointer::from_bytes(&heads[&key_del]).unwrap();
        assert_eq!(
            (got_del.version_id, got_del.generation, got_del.life_id),
            (v_del3, 6, None)
        );
        assert_eq!(heads[&key4], cur4_bytes);

        let mut expected_mutation = mutation;
        expected_mutation.params.expected_head.life_id = None;
        assert_eq!(
            PolicyMutationRecord::from_bytes(
                &read(&path, POLICY_MUTATION_KEYSPACE)[b"m".as_slice()]
            )
            .unwrap(),
            expected_mutation
        );
        let mut expected_intent = intent;
        expected_intent.observed_head.life_id = None;
        assert_eq!(
            PolicyIntent::from_bytes(&read(&path, BULK_INTENT_KEYSPACE)[b"i".as_slice()]).unwrap(),
            expected_intent
        );

        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert!(again.relaid_rows.is_empty());
    }

    #[test]
    fn batches_blob_heads() {
        #[derive(Serialize)]
        struct Head2(Ulid, u64);
        #[derive(Serialize)]
        struct Head3(Ulid, u64, OriginalEpoch);

        let v1 = Ulid::from_bytes([11; 16]);
        let v2 = Ulid::from_bytes([12; 16]);
        let v3 = Ulid::from_bytes([13; 16]);
        let v4 = Ulid::from_bytes([14; 16]);
        let v5 = Ulid::from_bytes([15; 16]);
        let life5 = Ulid::from_bytes([16; 16]);

        let k1 = BlobHeadKey::new("b", "k1").to_bytes().unwrap();
        let k2 = BlobHeadKey::new("b", "k2").to_bytes().unwrap();
        let k3 = BlobHeadKey::new("b", "k3").to_bytes().unwrap();
        let k4 = BlobHeadKey::new("b", "k4").to_bytes().unwrap();
        let k5 = BlobHeadKey::new("b", "k5").to_bytes().unwrap();
        let cur5 = CurrentVersionPointer::new(v5)
            .with_life(Some(life5))
            .to_bytes()
            .unwrap();

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("db");
        write(
            &path,
            BLOB_HEAD_KEYSPACE,
            vec![
                (k1.as_slice(), postcard::to_allocvec(&Head2(v1, 1)).unwrap()),
                (
                    k2.as_slice(),
                    postcard::to_allocvec(&Head3(v2, 2, OriginalEpoch(1))).unwrap(),
                ),
                (
                    k3.as_slice(),
                    postcard::to_allocvec(&Head3(v3, 3, OriginalEpoch::default())).unwrap(),
                ),
                (k4.as_slice(), postcard::to_allocvec(&Head2(v4, 4)).unwrap()),
                (k5.as_slice(), cur5.clone()),
            ],
        );
        let deleted = HashSet::from([VersionKey::new("b", "k3", v3).to_bytes().unwrap()]);

        let db = OptimisticTxDatabase::builder(&path).open().unwrap();
        let heads = db
            .keyspace(BLOB_HEAD_KEYSPACE, fjall::KeyspaceCreateOptions::default)
            .unwrap();

        assert_eq!(blob_head_batches(&db, &heads, &deleted, 2).unwrap(), 4);
        assert_eq!(blob_head_batches(&db, &heads, &deleted, 2).unwrap(), 0);
        drop(heads);
        drop(db);

        let stored = read(&path, BLOB_HEAD_KEYSPACE);
        assert_eq!(
            CurrentVersionPointer::from_bytes(&stored[&k1])
                .unwrap()
                .life_id,
            Some(v1)
        );
        assert_eq!(
            CurrentVersionPointer::from_bytes(&stored[&k2])
                .unwrap()
                .life_id,
            Some(v2)
        );
        assert_eq!(
            CurrentVersionPointer::from_bytes(&stored[&k3])
                .unwrap()
                .life_id,
            None
        );
        assert_eq!(
            CurrentVersionPointer::from_bytes(&stored[&k4])
                .unwrap()
                .life_id,
            Some(v4)
        );
        assert_eq!(stored[&k5], cur5);
    }
}
