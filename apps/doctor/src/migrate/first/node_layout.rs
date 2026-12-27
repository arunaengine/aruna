//! Reads and writes the storage layout number that tells whether the first steps ran.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::decode_error;
use crate::explorer::ExplorerError;
use crate::migrate::PREPARED_LAYOUT;
use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
use aruna_core::structs::identity::node_layout::{LAYOUT_ROW, decode_layout, encode_layout};
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, PersistMode, Readable};

/// The stored layout number, or `None` when the database holds none yet.
pub(crate) fn stored_layout(db: &OptimisticTxDatabase) -> Result<Option<u32>, ExplorerError> {
    // Opening a missing keyspace would create it.
    if !db.keyspace_exists(NODE_STATE_KEYSPACE) {
        return Ok(None);
    }
    let rows = db.keyspace(NODE_STATE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let Some(value) = db.read_tx().get(&rows, LAYOUT_ROW)? else {
        return Ok(None);
    };
    decode_layout(&value)
        .map(Some)
        .map_err(|error| decode_error(NODE_STATE_KEYSPACE, LAYOUT_ROW, error))
}

/// Marks the database with the layout number of the first steps, synced to disk before the run reports.
/// A database that already holds it is left alone.
pub(super) fn write_layout(
    db: &OptimisticTxDatabase,
    stored: Option<u32>,
) -> Result<u32, ExplorerError> {
    if stored == Some(PREPARED_LAYOUT) {
        return Ok(PREPARED_LAYOUT);
    }
    let rows = db.keyspace(NODE_STATE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let mut txn = db.write_tx()?;
    txn.insert(
        rows.clone(),
        LAYOUT_ROW,
        encode_layout(PREPARED_LAYOUT).to_vec(),
    );
    txn.commit()?.map_err(|_| {
        ExplorerError::Decode("migration conflicted with a running node".to_string())
    })?;
    db.persist(PersistMode::SyncAll)?;
    Ok(PREPARED_LAYOUT)
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::migrate_output;
    use super::super::tests::{node_state, read, write};
    use super::*;
    use aruna_core::keyspaces::{ADMIN_AUDIT_KEYSPACE, FAMILY_RECORD_KEYSPACE};
    use std::collections::BTreeMap;
    use std::path::Path;
    use tempfile::tempdir;

    /// The stored layout row, if the database holds one.
    fn layout_row(path: &Path) -> Option<Vec<u8>> {
        read(path, NODE_STATE_KEYSPACE).remove(LAYOUT_ROW)
    }

    /// The keyspace names, sorted, so a run that created an empty keyspace shows.
    pub(crate) fn keyspace_names(path: &Path) -> Vec<String> {
        let db = OptimisticTxDatabase::builder(path).open().unwrap();
        let mut names: Vec<String> = db
            .list_keyspace_names()
            .into_iter()
            .map(|name| String::from(&*name))
            .collect();
        names.sort();
        names
    }

    /// Every row of every keyspace, so a refused run can be shown to have written nothing.
    fn all_rows(path: &Path) -> BTreeMap<(String, Vec<u8>), Vec<u8>> {
        let db = OptimisticTxDatabase::builder(path).open().unwrap();
        let mut rows = BTreeMap::new();
        for name in db.list_keyspace_names() {
            let keyspace = db
                .inner()
                .keyspace(&name, KeyspaceCreateOptions::default)
                .unwrap();
            for guard in keyspace.iter() {
                let (key, value) = guard.into_inner().unwrap();
                rows.insert((String::from(&*name), key.to_vec()), value.to_vec());
            }
        }
        rows
    }

    #[test]
    fn marks_unmarked_database() {
        // Data from before layout numbers gets this release's number; a repeat keeps it.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let current = encode_layout(PREPARED_LAYOUT).to_vec();

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!(output.layout_before, None);
        assert_eq!(output.layout_after, Some(PREPARED_LAYOUT));
        assert_eq!(layout_row(&path), Some(current.clone()));
        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!(again.layout_before, Some(PREPARED_LAYOUT));
        assert_eq!(again.layout_after, Some(PREPARED_LAYOUT));
        assert_eq!(layout_row(&path), Some(current));
    }

    #[test]
    fn keeps_current_number() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let current = encode_layout(PREPARED_LAYOUT).to_vec();
        write(
            &path,
            NODE_STATE_KEYSPACE,
            vec![(LAYOUT_ROW, current.clone())],
        );

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!(output.layout_before, Some(PREPARED_LAYOUT));
        assert_eq!(output.layout_after, Some(PREPARED_LAYOUT));
        assert_eq!(layout_row(&path), Some(current));
    }

    #[test]
    fn rejects_unreadable_number() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        write(&path, NODE_STATE_KEYSPACE, vec![(LAYOUT_ROW, vec![1])]);
        let before = all_rows(&path);
        let names = keyspace_names(&path);

        let error = migrate_output(path.to_str().unwrap()).unwrap_err();

        let expected = format!(
            "decode failed: {NODE_STATE_KEYSPACE}/{}: the stored layout number has 1 bytes \
             instead of 4",
            hex::encode(LAYOUT_ROW)
        );
        assert_eq!(error.to_string(), expected);
        assert_eq!(all_rows(&path), before);
        assert_eq!(keyspace_names(&path), names);
    }

    #[test]
    fn failed_run_unmarked() {
        // A run that stops on an unreadable row keeps the old number.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let bad = vec![(b"bad".as_slice(), vec![0xff; 3])];
        write(&path, FAMILY_RECORD_KEYSPACE, bad);
        assert!(migrate_output(path.to_str().unwrap()).is_err());
        assert_eq!(layout_row(&path), None);

        // So does a run that leaves a row of no known shape, which the command reports as failed.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let broken = vec![(b"broken".as_slice(), vec![0xff; 3])];
        write(&path, ADMIN_AUDIT_KEYSPACE, broken);
        let output = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!(output.unknown_rows.len(), 1);
        assert_eq!((output.layout_before, output.layout_after), (None, None));
        assert_eq!(layout_row(&path), None);

        // A stored lower number stays as it was, and so does the unknown row.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let older = encode_layout(PREPARED_LAYOUT - 1).to_vec();
        write(
            &path,
            NODE_STATE_KEYSPACE,
            vec![(LAYOUT_ROW, older.clone())],
        );
        let broken = vec![(b"broken".as_slice(), vec![0xff; 3])];
        write(&path, ADMIN_AUDIT_KEYSPACE, broken);
        let output = migrate_output(path.to_str().unwrap()).unwrap();
        let older_number = Some(PREPARED_LAYOUT - 1);
        assert_eq!(output.layout_before, older_number);
        assert_eq!(output.layout_after, older_number);
        assert_eq!(layout_row(&path), Some(older));
        let audit = read(&path, ADMIN_AUDIT_KEYSPACE);
        assert_eq!(audit[b"broken".as_slice()], vec![0xff; 3]);
    }
}
