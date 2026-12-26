//! Seeds blob reclaim candidates for one backend and prints the reclaim queue status.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::CliError;
use crate::explorer::ExplorerError;
use crate::repair::node_layout::{open_database, refuse_newer, stored_layout};
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_RECLAIM_KEYSPACE,
};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobCleanupWork, BlobLocationKey,
};
use aruna_core::structs::storage::cleanup::{ReclaimCandidate, ReclaimCandidateKey};
use chrono::{DateTime, Utc};
use fjall::{KeyspaceCreateOptions, Readable};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use ulid::Ulid;

#[derive(Debug, Serialize)]
pub struct SeedOutput {
    pub database_path: String,
    pub backend: String,
    pub scanned: usize,
    pub queued: usize,
}

#[derive(Debug, Default, Serialize)]
pub struct BackendReclaim {
    pub candidates: usize,
    pub queued_cleanups: usize,
    pub oldest_enqueued_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct ReclaimStatusOutput {
    pub database_path: String,
    pub backends: BTreeMap<String, BackendReclaim>,
}

/// Queues every stored copy on one backend. Only for garbage that predates a
/// switch to reclaim: deletes queue their own candidates.
pub async fn seed_backend(database_path: String, backend: String) -> Result<(), CliError> {
    let output = tokio::task::spawn_blocking({
        let database_path = database_path.clone();
        move || seed_output(&database_path, &backend)
    })
    .await
    .map_err(std::io::Error::other)??;

    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

pub async fn print_status(database_path: String) -> Result<(), CliError> {
    let output = tokio::task::spawn_blocking({
        let database_path = database_path.clone();
        move || status_output(&database_path)
    })
    .await
    .map_err(std::io::Error::other)??;

    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

fn fold_oldest(oldest: &mut Option<DateTime<Utc>>, time: SystemTime) {
    let time = DateTime::<Utc>::from(time);
    *oldest = Some(oldest.map_or(time, |current| current.min(time)));
}

fn parse_backend(backend: &str) -> Result<BackendRef, ExplorerError> {
    BackendRef::from_key_bytes(backend.as_bytes())
        .map_err(|error| ExplorerError::Decode(error.to_string()))
}

fn seed_output(database_path: &str, backend: &str) -> Result<SeedOutput, ExplorerError> {
    let wanted = parse_backend(backend)?;
    let db = open_database(database_path)?;
    refuse_newer(stored_layout(&db)?)?;
    let locations = db.keyspace(BLOB_LOCATIONS_KEYSPACE, KeyspaceCreateOptions::default)?;
    let candidates = db.keyspace(BLOB_RECLAIM_KEYSPACE, KeyspaceCreateOptions::default)?;

    let enqueued_at = SystemTime::now();
    let mut scanned = 0;
    let mut queued = Vec::new();
    for entry in db.read_tx().iter(&locations) {
        let (key, value) = entry.into_inner()?;
        let location = BackendLocation::from_bytes(value.as_ref())
            .map_err(|error| ExplorerError::Decode(error.to_string()))?;
        scanned += 1;
        if location.backend != wanted || location.staging || location.partial {
            continue;
        }
        let key = BlobLocationKey::from_bytes(key.as_ref())
            .map_err(|error| ExplorerError::Decode(error.to_string()))?;
        queued.push(
            ReclaimCandidateKey::new(wanted.clone(), key.encoding, key.blake3_hash).to_bytes(),
        );
    }

    let value = ReclaimCandidate { enqueued_at }
        .to_bytes()
        .map_err(|error| ExplorerError::Decode(error.to_string()))?;
    let mut txn = db.write_tx()?;
    for key in &queued {
        txn.insert(candidates.clone(), key.clone(), value.clone());
    }
    txn.commit()?.map_err(|_| {
        ExplorerError::Decode("reclaim seeding conflicted with a running node".to_string())
    })?;

    Ok(SeedOutput {
        database_path: database_path.to_string(),
        backend: wanted.to_string(),
        scanned,
        queued: queued.len(),
    })
}

/// Queue depth and stuck physical deletes per backend. A backend whose
/// `oldest_enqueued_at` never advances is the reclaim-blocked signal.
fn status_output(database_path: &str) -> Result<ReclaimStatusOutput, ExplorerError> {
    let db = open_database(database_path)?;
    let mut backends: BTreeMap<String, BackendReclaim> = BTreeMap::new();

    let candidates = db.keyspace(BLOB_RECLAIM_KEYSPACE, KeyspaceCreateOptions::default)?;
    for entry in db.read_tx().iter(&candidates) {
        let (key, value) = entry.into_inner()?;
        let Ok(key) = ReclaimCandidateKey::from_bytes(key.as_ref()) else {
            continue;
        };
        let row = backends.entry(key.backend.to_string()).or_default();
        row.candidates += 1;
        if let Ok(candidate) = ReclaimCandidate::from_bytes(value.as_ref()) {
            fold_oldest(&mut row.oldest_enqueued_at, candidate.enqueued_at);
        }
    }

    let cleanups = db.keyspace(BLOB_CLEANUP_KEYSPACE, KeyspaceCreateOptions::default)?;
    for entry in db.read_tx().iter(&cleanups) {
        let (key, value) = entry.into_inner()?;
        let Ok(work) = BlobCleanupWork::from_bytes(value.as_ref()) else {
            continue;
        };
        // A move to settle names its storages by the writes it left.
        let named: BTreeSet<_> = match &work {
            BlobCleanupWork::SettleMove { intents, .. } => {
                intents.iter().map(|(_, intent)| &intent.backend).collect()
            }
            _ => (work.location().iter().map(|location| &location.backend)).collect(),
        };
        // The key of an upload to settle keeps the time of the old file.
        let queued = match &work {
            BlobCleanupWork::SettleUpload { since_ms, .. } => {
                UNIX_EPOCH.checked_add(Duration::from_millis(*since_ms))
            }
            _ => {
                (<[u8; 16]>::try_from(key.as_ref()).ok()).map(|id| Ulid::from_bytes(id).datetime())
            }
        };
        for backend in named {
            let row = backends.entry(backend.to_string()).or_default();
            row.queued_cleanups += 1;
            // Cleanup keys are generated ULIDs, so a stalled physical delete
            // dates itself even after its candidate row is gone.
            if let Some(queued) = queued {
                fold_oldest(&mut row.oldest_enqueued_at, queued);
            }
        }
    }

    Ok(ReclaimStatusOutput {
        database_path: database_path.to_string(),
        backends,
    })
}

#[cfg(test)]
mod tests {
    use super::{seed_output, status_output};
    use crate::explorer::ExplorerError;
    use aruna_core::keyspaces::{
        BLOB_CLEANUP_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_RECLAIM_KEYSPACE, NODE_STATE_KEYSPACE,
    };
    use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW, encode_layout};
    use aruna_core::structs::storage::backend_import::WriteIntent;
    use aruna_core::structs::storage::blob::{
        BackendLocation, BackendRef, BlobCleanupWork, BlobLocationKey, VersionKey,
    };
    use aruna_core::structs::storage::format::EncodingClass;
    use aruna_core::structs::storage::format::StoredFormat;
    use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, Readable};
    use std::collections::HashMap;
    use std::path::Path;
    use std::time::SystemTime;
    use tempfile::tempdir;
    use ulid::Ulid;

    fn location(backend: BackendRef, staging: bool) -> BackendLocation {
        BackendLocation {
            backend,
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "storage".to_string(),
            backend_path: "bucket/key_01".to_string(),
            ulid: Ulid::from_bytes([1u8; 16]),
            format: StoredFormat::default(),
            created_by: Default::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging,
            partial: false,
            blob_size: 10,
            hashes: HashMap::new(),
        }
    }

    #[test]
    fn seeds_one_backend() {
        // Copies on other backends and staged copies stay out of the queue.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        {
            let db = OptimisticTxDatabase::builder(Path::new(&path))
                .open()
                .unwrap();
            let locations = db
                .keyspace(BLOB_LOCATIONS_KEYSPACE, KeyspaceCreateOptions::default)
                .unwrap();
            let mut txn = db.write_tx().unwrap();
            for (seed, backend, staging) in [
                (1u8, BackendRef::node_default(), false),
                (2u8, BackendRef::Node("cold".to_string()), false),
                (3u8, BackendRef::node_default(), true),
            ] {
                txn.insert(
                    locations.clone(),
                    BlobLocationKey::new(
                        [seed; 32],
                        EncodingClass::Raw,
                        location(backend.clone(), staging).backend,
                    )
                    .to_bytes(),
                    location(backend, staging).to_bytes().unwrap(),
                );
            }
            let _ = txn.commit().unwrap();
        }

        let output = seed_output(path.to_str().unwrap(), "n:default").unwrap();

        assert_eq!(output.scanned, 3);
        assert_eq!(output.queued, 1);

        let status = status_output(path.to_str().unwrap()).unwrap();
        let row = status.backends.get("node:default").unwrap();
        assert_eq!(row.candidates, 1);
        assert_eq!(row.queued_cleanups, 0);
        assert!(row.oldest_enqueued_at.is_some());

        let db = OptimisticTxDatabase::builder(Path::new(&path))
            .open()
            .unwrap();
        let candidates = db
            .keyspace(BLOB_RECLAIM_KEYSPACE, KeyspaceCreateOptions::default)
            .unwrap();
        assert_eq!(db.read_tx().iter(&candidates).count(), 1);
    }

    // A planned release and an unfinished upload wait at their storage like every other cleanup.
    #[test]
    fn counts_every_cleanup() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let location = location(BackendRef::node_default(), false);
        let intent = WriteIntent {
            key: "key".to_string(),
            version_id: Ulid::nil(),
            backend: BackendRef::Node("cold".to_string()),
            created_by: Default::default(),
            written: None,
            mover: Some(1),
            condition: Default::default(),
            refused: false,
        };
        let work = [
            BlobCleanupWork::DeleteBlob {
                location: location.clone(),
            },
            BlobCleanupWork::SettleUpload {
                attempt: Ulid::nil(),
                location,
                upload_id: "upload".to_string(),
                since_ms: 5_000,
            },
            BlobCleanupWork::SettleMove {
                version: VersionKey::new("bucket", "key", Ulid::nil()),
                intents: vec![(vec![1], intent.clone()), (vec![2], intent)],
            },
        ];
        {
            let db = OptimisticTxDatabase::builder(&path).open().unwrap();
            let rows = db.keyspace(BLOB_CLEANUP_KEYSPACE, KeyspaceCreateOptions::default);
            let rows = rows.unwrap();
            let mut txn = db.write_tx().unwrap();
            for (seed, work) in work.iter().enumerate() {
                txn.insert(rows.clone(), [seed as u8; 16], work.to_bytes().unwrap());
            }
            let _ = txn.commit().unwrap();
        }
        let status = status_output(path.to_str().unwrap()).unwrap();
        assert_eq!(status.backends["node:default"].queued_cleanups, 2);
        assert_eq!(status.backends["node:cold"].queued_cleanups, 1);
    }

    #[test]
    fn refuses_newer_layout() {
        // An older doctor queues no copies of a database a newer release wrote.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        {
            let db = OptimisticTxDatabase::builder(Path::new(&path))
                .open()
                .unwrap();
            let state = db
                .keyspace(NODE_STATE_KEYSPACE, KeyspaceCreateOptions::default)
                .unwrap();
            let mut txn = db.write_tx().unwrap();
            let newer = encode_layout(LAYOUT_NUMBER + 1).to_vec();
            txn.insert(state.clone(), LAYOUT_ROW, newer);
            let _ = txn.commit().unwrap();
        }

        let error = seed_output(path.to_str().unwrap(), "n:default").unwrap_err();

        assert!(matches!(error, ExplorerError::Refused(_)));
    }

    #[test]
    fn rejects_unknown_backend() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");

        assert!(seed_output(path.to_str().unwrap(), "cold").is_err());
    }
}
