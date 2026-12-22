//! Reads and checks the storage layout number of a stopped node's database.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;

use super::decode_error;
use crate::explorer::ExplorerError;
use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW, decode_layout};
use commonstorage::{Database, ErrorKind, OpenOptions, Readable};

/// Opens the database a stopped node's `folder` holds, whichever it is, and never creates one. A
/// running node holds its lock, so it is refused, and it cannot start while the database is open.
pub(crate) fn open_stopped(
    folder: impl AsRef<Path>,
    options: OpenOptions,
) -> Result<Database, ExplorerError> {
    let folder = folder.as_ref();
    Database::open_existing(folder, options).map_err(|error| match error.kind() {
        ErrorKind::Missing => ExplorerError::MissingDatabase(folder.display().to_string()),
        ErrorKind::Locked => ExplorerError::InUse(folder.display().to_string()),
        _ => ExplorerError::Database(error),
    })
}

/// The layout number of the stopped node's database at `database_path`, without creating one.
pub(crate) fn read_layout(database_path: &str) -> Result<Option<u32>, ExplorerError> {
    let db = open_stopped(database_path, OpenOptions::new().read_only(true))?;
    stored_layout(&db)
}

/// The stored layout number, or `None` when the database holds none yet.
pub(crate) fn stored_layout(db: &Database) -> Result<Option<u32>, ExplorerError> {
    let Some(rows) = db.existing_keyspace(NODE_STATE_KEYSPACE)? else {
        return Ok(None);
    };
    let Some(value) = db.snapshot().get(&rows, LAYOUT_ROW)? else {
        return Ok(None);
    };
    decode_layout(&value)
        .map(Some)
        .map_err(|error| decode_error(NODE_STATE_KEYSPACE, LAYOUT_ROW, error))
}

/// Refuses data a newer release wrote, before the run reads or writes anything else.
pub(crate) fn refuse_newer(stored: Option<u32>) -> Result<(), ExplorerError> {
    match stored {
        Some(stored) if stored > LAYOUT_NUMBER => Err(ExplorerError::Refused(format!(
            "the database holds storage layout {stored}, newer than layout {LAYOUT_NUMBER} of \
             this release; run the newer release that wrote it"
        ))),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{node_state, write};
    use super::*;
    use crate::tests::fixtures::open_database;
    use tempfile::tempdir;

    #[test]
    fn rejects_unreadable_number() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        write(&path, NODE_STATE_KEYSPACE, vec![(LAYOUT_ROW, vec![1])]);

        let error = read_layout(path.to_str().unwrap()).unwrap_err();

        let expected = format!(
            "decode failed: {NODE_STATE_KEYSPACE}/{}: the stored layout number has 1 bytes \
             instead of 4",
            hex::encode(LAYOUT_ROW)
        );
        assert_eq!(error.to_string(), expected);
    }

    #[test]
    fn refuses_running_node() {
        // A running node holds the database: the read fails on the lock and opens nothing.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let _running = open_database(&path);

        let error = read_layout(path.to_str().unwrap()).unwrap_err();

        assert!(matches!(error, ExplorerError::InUse(_)), "{error}");
    }

    #[test]
    fn reads_stopped_database() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let database = path.to_str().unwrap();
        assert!(matches!(
            read_layout(database),
            Err(ExplorerError::MissingDatabase(_))
        ));
        assert!(!path.exists(), "a read creates no database");
        node_state(&path);
        assert_eq!(read_layout(database).unwrap(), None);
        write(
            &path,
            NODE_STATE_KEYSPACE,
            vec![(LAYOUT_ROW, vec![0, 0, 0, 7])],
        );
        assert_eq!(read_layout(database).unwrap(), Some(7));
    }
}
