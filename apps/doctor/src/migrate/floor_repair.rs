//! Replaces an unreadable heartbeat floor row on a stopped node with a floor from the wall clock,
//! so the node sends heartbeats again above the ones its peers hold.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::node_layout::{FJALL_MARKER, refuse_newer, stored_layout};
use crate::error::CliError;
use crate::explorer::ExplorerError;
use aruna_core::keyspaces::COMPUTE_DEPARTURE_KEYSPACE;
use aruna_core::node::state::{HEARTBEAT_FLOOR_KEY, decode_floor, encode_floor};
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, PersistMode, Readable};
use serde::Serialize;
use std::path::Path;

/// What the repair found in the floor row, and the floor it wrote or would write.
#[derive(Debug, Serialize)]
pub struct FloorOutput {
    database_path: String,
    applied: bool,
    /// The stored row as hex; `None` when the node holds no floor row.
    found: Option<String>,
    /// The stored floor, when the row reads.
    floor: Option<u64>,
    /// The floor for an unreadable row: written with `applied`, else only planned.
    replacement: Option<u64>,
}

pub async fn repair_floor(database_path: String, apply: bool) -> Result<(), CliError> {
    let now = aruna_clock::unix_timestamp_secs();
    let output = tokio::task::spawn_blocking(move || floor_output(&database_path, apply, now))
        .await
        .map_err(std::io::Error::other)??;
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

/// A floor above every one the node raised before, when the host clock is about right: a start
/// raises the floor by one block of 2^32, and a node starts far less often than once a second.
pub(crate) fn clock_floor(unix_seconds: u64) -> u64 {
    unix_seconds.saturating_mul(1 << 32)
}

fn floor_output(
    database_path: &str,
    apply: bool,
    now_secs: u64,
) -> Result<FloorOutput, ExplorerError> {
    if !Path::new(database_path).join(FJALL_MARKER).is_file() {
        return Err(ExplorerError::MissingDatabase(database_path.to_string()));
    }
    // Opening takes the store lock, so this refuses while the node runs.
    let db = OptimisticTxDatabase::builder(Path::new(database_path)).open()?;
    refuse_newer(stored_layout(&db)?)?;
    let open = || db.keyspace(COMPUTE_DEPARTURE_KEYSPACE, KeyspaceCreateOptions::default);
    // Opening a missing keyspace would create it; a node without one holds no floor.
    let found = match db.keyspace_exists(COMPUTE_DEPARTURE_KEYSPACE) {
        true => db.read_tx().get(open()?, HEARTBEAT_FLOOR_KEY)?,
        false => None,
    };
    let floor = found.as_deref().and_then(|row| decode_floor(row).ok());
    let unreadable = found.is_some() && floor.is_none();
    let replacement = unreadable.then_some(clock_floor(now_secs));
    if let (true, Some(replacement)) = (apply, replacement) {
        let mut txn = db.write_tx()?.durability(Some(PersistMode::SyncAll));
        txn.insert(open()?, HEARTBEAT_FLOOR_KEY, encode_floor(replacement));
        txn.commit()?
            .map_err(|_| ExplorerError::Refused("conflicted with a running node".to_string()))?;
    }
    Ok(FloorOutput {
        database_path: database_path.to_string(),
        applied: apply,
        found: found.as_deref().map(hex::encode),
        floor,
        replacement,
    })
}

#[cfg(test)]
mod tests {
    use super::super::tests::{read, write};
    use super::*;
    use tempfile::tempdir;

    const NOW: u64 = 1_800_000_000;

    fn stored(path: &Path) -> Option<Vec<u8>> {
        read(path, COMPUTE_DEPARTURE_KEYSPACE).remove(HEARTBEAT_FLOOR_KEY)
    }

    #[test]
    fn replaces_unreadable_floor() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        write(
            &path,
            COMPUTE_DEPARTURE_KEYSPACE,
            vec![(HEARTBEAT_FLOOR_KEY, vec![1; 7])],
        );
        let run = |apply| floor_output(path.to_str().unwrap(), apply, NOW).unwrap();

        let planned = run(false);
        assert_eq!(planned.found.as_deref(), Some("01010101010101"));
        assert_eq!(planned.floor, None);
        assert_eq!(planned.replacement, Some(NOW << 32));
        assert_eq!(stored(&path), Some(vec![1; 7]), "a report writes nothing");

        let applied = run(true);
        assert_eq!(applied.replacement, Some(NOW << 32));
        assert_eq!(stored(&path), Some(encode_floor(NOW << 32).to_vec()));
    }

    #[test]
    fn keeps_readable_floor() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let floor = encode_floor(3 << 32).to_vec();
        write(
            &path,
            COMPUTE_DEPARTURE_KEYSPACE,
            vec![(HEARTBEAT_FLOOR_KEY, floor.clone())],
        );

        let output = floor_output(path.to_str().unwrap(), true, NOW).unwrap();

        assert_eq!((output.floor, output.replacement), (Some(3 << 32), None));
        assert_eq!(stored(&path), Some(floor));
    }
}
