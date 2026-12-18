//! Reads, checks and writes the node's storage layout number for `migrate` and `info`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;

use super::decode_error;
use crate::explorer::ExplorerError;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::node_layout::{
    LAYOUT_NUMBER, LAYOUT_ROW, decode_layout, encode_layout,
};
use aruna_core::types::Value;
use aruna_ops_identity::node_layout::{CheckLayoutOperation, LayoutError};
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, PersistMode, Readable};

/// The file Fjall keeps in every database folder; opening a folder without it creates a database.
pub(crate) const FJALL_MARKER: &str = "version";

/// The layout number of the stopped node's database at `database_path`, without creating one.
pub(crate) fn read_layout(database_path: &str) -> Result<Option<u32>, ExplorerError> {
    if !Path::new(database_path).join(FJALL_MARKER).is_file() {
        return Err(ExplorerError::MissingDatabase(database_path.to_string()));
    }
    let db = OptimisticTxDatabase::builder(Path::new(database_path)).open()?;
    stored_layout(&db)
}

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

/// Refuses rows with neither a node identity nor a layout number before the run changes any, with
/// the node's own start check: a number written over them would let a new node start there.
pub(crate) fn refuse_unidentified(db: &OptimisticTxDatabase) -> Result<(), ExplorerError> {
    let mut check = CheckLayoutOperation::read_only(LAYOUT_NUMBER).with_rows(holds_rows(db)?);
    let Ok(Next::Call(IoCall::Read(reads))) = check.first() else {
        return Err(ExplorerError::Decode(
            "the layout check read no rows".to_string(),
        ));
    };
    let mut values = Vec::with_capacity(reads.len());
    for (keyspace, key) in &reads {
        values.push(stored_value(db, keyspace, key)?);
    }
    match check.next(IoResult::Values(values)) {
        Err(LayoutError::NoIdentity) => Err(ExplorerError::Refused(
            "the database holds rows but neither a node identity nor a storage layout number, so \
             it is no node database. A backup file is restored into a new folder with \
             `aruna-doctor restore`, not with `aruna-doctor import`"
                .to_string(),
        )),
        // `stored_layout` and `refuse_newer` answer every other outcome with their own message.
        _ => Ok(()),
    }
}

/// Marks the database with this release's layout number, synced to disk before the run reports.
/// A database that already holds it is left alone.
pub(super) fn write_layout(
    db: &OptimisticTxDatabase,
    stored: Option<u32>,
) -> Result<u32, ExplorerError> {
    if stored == Some(LAYOUT_NUMBER) {
        return Ok(LAYOUT_NUMBER);
    }
    let rows = db.keyspace(NODE_STATE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let mut txn = db.write_tx()?;
    txn.insert(
        rows.clone(),
        LAYOUT_ROW,
        encode_layout(LAYOUT_NUMBER).to_vec(),
    );
    txn.commit()?.map_err(|_| {
        ExplorerError::Decode("migration conflicted with a running node".to_string())
    })?;
    db.persist(PersistMode::SyncAll)?;
    Ok(LAYOUT_NUMBER)
}

/// Whether any keyspace of the database holds a row.
fn holds_rows(db: &OptimisticTxDatabase) -> Result<bool, ExplorerError> {
    let snapshot = db.read_tx();
    for name in db.list_keyspace_names() {
        let rows = db.keyspace(&name, KeyspaceCreateOptions::default)?;
        if !snapshot.is_empty(&rows)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The value of `key` in `keyspace`, read without creating a missing keyspace.
fn stored_value(
    db: &OptimisticTxDatabase,
    keyspace: &str,
    key: &[u8],
) -> Result<Option<Value>, ExplorerError> {
    if !db.keyspace_exists(keyspace) {
        return Ok(None);
    }
    let rows = db.keyspace(keyspace, KeyspaceCreateOptions::default)?;
    let value = db.read_tx().get(&rows, key)?;
    Ok(value.map(|value| Value::from(value.to_vec())))
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::migrate_output;
    use super::super::tests::{node_state, read, write};
    use super::*;
    use aruna_core::keyspaces::{ADMIN_AUDIT_KEYSPACE, FAMILY_RECORD_KEYSPACE};
    use std::collections::BTreeMap;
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
        let current = encode_layout(LAYOUT_NUMBER).to_vec();

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!(output.layout_before, None);
        assert_eq!(output.layout_after, Some(LAYOUT_NUMBER));
        assert_eq!(layout_row(&path), Some(current.clone()));
        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!(again.layout_before, Some(LAYOUT_NUMBER));
        assert_eq!(again.layout_after, Some(LAYOUT_NUMBER));
        assert_eq!(layout_row(&path), Some(current));
    }

    #[test]
    fn keeps_current_number() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let current = encode_layout(LAYOUT_NUMBER).to_vec();
        write(
            &path,
            NODE_STATE_KEYSPACE,
            vec![(LAYOUT_ROW, current.clone())],
        );

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!(output.layout_before, Some(LAYOUT_NUMBER));
        assert_eq!(output.layout_after, Some(LAYOUT_NUMBER));
        assert_eq!(layout_row(&path), Some(current));
    }

    #[test]
    fn refuses_newer_database() {
        // Data of a newer release stops the run before it opens a keyspace or writes a row.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let newer = LAYOUT_NUMBER + 1;
        let stored = encode_layout(newer).to_vec();
        write(&path, NODE_STATE_KEYSPACE, vec![(LAYOUT_ROW, stored)]);
        let before = all_rows(&path);
        let names = keyspace_names(&path);

        let error = migrate_output(path.to_str().unwrap()).unwrap_err();

        let expected = format!(
            "migration refused: the database holds storage layout {newer}, newer than layout \
             {LAYOUT_NUMBER} of this release; run the newer release that wrote it"
        );
        assert_eq!(error.to_string(), expected);
        assert_eq!(all_rows(&path), before);
        assert_eq!(keyspace_names(&path), names);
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
        let older = encode_layout(LAYOUT_NUMBER - 1).to_vec();
        write(
            &path,
            NODE_STATE_KEYSPACE,
            vec![(LAYOUT_ROW, older.clone())],
        );
        let broken = vec![(b"broken".as_slice(), vec![0xff; 3])];
        write(&path, ADMIN_AUDIT_KEYSPACE, broken);
        let output = migrate_output(path.to_str().unwrap()).unwrap();
        let older_number = Some(LAYOUT_NUMBER - 1);
        assert_eq!(output.layout_before, older_number);
        assert_eq!(output.layout_after, older_number);
        assert_eq!(layout_row(&path), Some(older));
        let audit = read(&path, ADMIN_AUDIT_KEYSPACE);
        assert_eq!(audit[b"broken".as_slice()], vec![0xff; 3]);
    }

    #[tokio::test]
    async fn refuses_imported_backup() {
        use super::super::migrate_stores;
        use crate::storage::import_new_database;
        use aruna_core::keyspaces::NODE_STATE_KEY;
        use aruna_runner::driver::{DriverContext, drive};
        use aruna_storage::snapshot::SnapshotWriter;
        use aruna_storage::storage::worker::FjallStorage;

        // A live backup loaded with `import` keeps its prefixed rows and has no bare identity.
        let temp = tempdir().unwrap();
        let mut writer = SnapshotWriter::new(Vec::new(), 1).unwrap();
        writer.begin_keyspace("main/node_state").unwrap();
        writer.entry(NODE_STATE_KEY, b"identity").unwrap();
        writer.end_keyspace().unwrap();
        let file = temp.path().join("live.bak");
        std::fs::write(&file, writer.finish().unwrap().0).unwrap();
        let path = temp.path().join("db");
        import_new_database(&file, &path).unwrap();
        let before = all_rows(&path);
        let names = keyspace_names(&path);

        let error = migrate_stores(path.to_str().unwrap(), None, false).unwrap_err();

        assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
        assert_eq!(all_rows(&path), before);
        assert_eq!(keyspace_names(&path), names);
        assert!(!path.join("document-sync").exists());

        // Without a number from migrate, the node's start check still refuses the rows.
        let storage = FjallStorage::open(path.to_str().unwrap()).unwrap();
        let context = DriverContext::storage_only(storage.clone());
        let check = CheckLayoutOperation::new(LAYOUT_NUMBER).with_rows(!before.is_empty());
        assert_eq!(drive(check, &context).await, Err(LayoutError::NoIdentity));
        drop(context);
        storage.close().await;
    }

    #[test]
    fn refuses_running_node() {
        // A running node holds the database: the read fails on the lock and opens nothing.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let _running = OptimisticTxDatabase::builder(&path).open().unwrap();

        let error = read_layout(path.to_str().unwrap()).unwrap_err();

        assert!(matches!(error, ExplorerError::Fjall(fjall::Error::Locked)));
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
