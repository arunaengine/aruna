//! Refuses to start the node on another database than the setting names, and on one whose storage
//! layout number is not this build's.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_config::settings::Settings;
use aruna_core::calls::IoError;
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::{
    METADATA_INDEX_KEYSPACE, NODE_STATE_KEYSPACE, RECENT_INDEX_KEYSPACE, RETIRED_KEYSPACES,
};
use aruna_core::structs::identity::node_layout::{
    LAYOUT_NUMBER, MERGE_ROWS, MIGRATION_ROW, REFUSED_EXIT_CODE, StoreMerge,
};
use aruna_ops_identity::node_layout::{CheckLayoutOperation, LayoutError, LayoutStart};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use commonstorage::{DatabaseKind, KeyspaceOptions, Readable};
use std::path::{Path, PathBuf};
use tracing::{error, info};

/// What a refusal of older data names, as only one release can be brought to this build's layout.
const NO_UPGRADE: &str = "Only data of release 3.0.0-alpha.159 can be brought here, with \
     `aruna-doctor migrate`. For any other, start the release that wrote the data, or start a new \
     node on an empty folder.";

/// Refuses a node whose folder holds another database than `ARUNA_DATABASE` names. It opens and
/// creates nothing, so a refused start leaves every folder as it was.
pub(crate) fn check_database(settings: &Settings) -> Result<(), DatabaseRefused> {
    let main = Path::new(&settings.storage_path);
    match DatabaseKind::detect(main)? {
        Some(held) if held != settings.database => {
            return Err(DatabaseRefused::Mismatch {
                folder: absolute(main),
                held,
                named: settings.database,
                command: copy_command(settings),
            });
        }
        _ => {}
    }
    match &settings.old_sync_path {
        Some(folder) if DatabaseKind::detect(folder)?.is_none() => {
            Err(DatabaseRefused::UnusedFolder(absolute(folder)))
        }
        _ => Ok(()),
    }
}

/// The databases an earlier release kept beside that of the node: its document sync rows and its
/// metadata graphs. A node that starts without them would lose both.
pub(crate) fn old_stores(settings: &Settings) -> Result<Vec<PathBuf>, DatabaseRefused> {
    let beside = || Path::new(&settings.storage_path).join("document-sync");
    let sync = settings.old_sync_path.clone().unwrap_or_else(beside);
    let graph = Path::new(&settings.metadata_storage_path).join("store");
    let mut held = Vec::new();
    for folder in [sync, graph] {
        if DatabaseKind::detect(&folder)?.is_some() {
            held.push(absolute(&folder));
        }
    }
    Ok(held)
}

/// Whether the doctor began to bring the [`old_stores`] into this database and did not end, so
/// that rows are missing here even if their old folder is gone.
pub(crate) fn merge_unfinished(storage: &StorageHandle) -> Result<bool, DatabaseRefused> {
    let Some(database) = storage.database() else {
        return Ok(false);
    };
    let Some(states) = database.existing_keyspace(NODE_STATE_KEYSPACE)? else {
        return Ok(false);
    };
    for row in database.snapshot().prefix(&states, MERGE_ROWS) {
        let (_, value) = row.into_inner()?;
        if !matches!(postcard::from_bytes(&value), Ok(StoreMerge::Done(_))) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The doctor command that brings the [`old_stores`] of a stopped node into its database.
pub(crate) fn merge_command(settings: &Settings) -> String {
    let main = Path::new(&settings.storage_path);
    let mut command = format!(
        "aruna-doctor merge-databases --database-path {}",
        word(main)
    );
    push_metadata(&mut command, settings);
    if let Some(folder) = &settings.old_sync_path {
        command.push_str(&format!(" --sync-path {}", word(folder)));
    }
    command
}

/// Checks the layout number of the store at `database_path` before the node reads its rows
/// through an operation. A fresh store gets this build's number; any other mismatch stops it.
pub(crate) async fn check_layout(
    storage: &StorageHandle,
    database_path: &str,
) -> Result<(), LayoutRefused> {
    let context = DriverContext::storage_only(storage.clone());
    let read = holds_rows(storage).and_then(|rows| Ok((rows, open_migration(storage)?)));
    let checked = match (read, retired_rows(storage)) {
        (Ok((_, true)), _) => Err(LayoutError::OpenMigration),
        (Ok((rows, false)), Ok(retired)) => {
            let check = CheckLayoutOperation::new(LAYOUT_NUMBER).with_rows(rows);
            drive(check.with_retired(retired), &context).await
        }
        (Err(error), _) | (_, Err(error)) => Err(LayoutError::Io(error)),
    };
    let error = match checked {
        Ok(LayoutStart::Current) => return Ok(()),
        Ok(LayoutStart::Fresh) => {
            info!(
                layout = LAYOUT_NUMBER,
                database_path, "Marked the new database with its storage layout number"
            );
            return Ok(());
        }
        Err(error) => error,
    };
    let stored = stored_number(&error);
    let refused = LayoutRefused {
        error,
        database_path: absolute(Path::new(database_path)).display().to_string(),
    };
    error!(
        event = "startup.layout_refused",
        stored = ?stored,
        expected = LAYOUT_NUMBER,
        database_path,
        "{refused}"
    );
    Err(refused)
}

/// A start refused before any database was opened.
#[derive(Debug, thiserror::Error)]
pub enum DatabaseRefused {
    #[error(
        "The folder {} holds a {held} database, but ARUNA_DATABASE names {named}. Set \
         ARUNA_DATABASE={held} to start this node on it. To move the node to {named}, stop it and \
         copy it into a new folder with `{command}`.",
        .folder.display()
    )]
    Mismatch {
        folder: PathBuf,
        held: DatabaseKind,
        named: DatabaseKind,
        command: String,
    },
    #[error(
        "DOCUMENT_SYNC_STORAGE_PATH names {}, which holds no database. The node keeps its document \
         sync rows in the database of DATABASE_DIR now, so the setting has no effect. Remove it.",
        .0.display()
    )]
    UnusedFolder(PathBuf),
    /// A folder that cannot be read or holds two databases.
    #[error(transparent)]
    Unclear(#[from] commonstorage::Error),
}

/// A start refused on the layout number, with the database path its action names.
#[derive(Debug)]
pub struct LayoutRefused {
    error: LayoutError,
    database_path: String,
}

impl LayoutRefused {
    /// `REFUSED_EXIT_CODE` for a layout mismatch, which the release that wrote the data resolves;
    /// the ordinary failure code for a store without identity, an unreadable number or a failed
    /// read, write or sync.
    pub fn exit_code(&self) -> i32 {
        match self.error {
            LayoutError::NeedsMigrate { .. }
            | LayoutError::NeedsNewer { .. }
            | LayoutError::OldForm { .. }
            | LayoutError::OpenMigration => REFUSED_EXIT_CODE,
            LayoutError::NoIdentity | LayoutError::Unreadable(_) | LayoutError::Io(_) => 1,
        }
    }
}

impl std::fmt::Display for LayoutRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let path = &self.database_path;
        let word = shell_word(path);
        match &self.error {
            LayoutError::NeedsMigrate {
                stored: Some(stored),
                expected,
            } => write!(
                f,
                "The database at {path} holds storage layout {stored}, and this release expects \
                 layout {expected}. {NO_UPGRADE}"
            ),
            LayoutError::NeedsMigrate {
                stored: None,
                expected,
            } => write!(
                f,
                "The database at {path} has no storage layout number: a release from before \
                 layout numbers wrote it. This release expects layout {expected}. \
                 {NO_UPGRADE}"
            ),
            LayoutError::NeedsNewer { stored, expected } => write!(
                f,
                "The database at {path} holds storage layout {stored}, newer than layout \
                 {expected} of this release. Start the newer release that wrote it, or restore \
                 the backup taken before the upgrade."
            ),
            LayoutError::OldForm { keyspace } => write!(
                f,
                "The database at {path} holds metadata documents in an older form: an earlier \
                 build wrote the rows in `{keyspace}`, and this build would miss documents. \
                 {NO_UPGRADE}"
            ),
            LayoutError::OpenMigration => write!(
                f,
                "The database at {path} was migrated, but its realm has not decided over its \
                 rights, users and settings yet. Finish the migration with `aruna-doctor`, and \
                 start no node of the realm before."
            ),
            LayoutError::NoIdentity => write!(
                f,
                "The database at {path} holds rows but neither a node identity nor a storage \
                 layout number, so it is no node database, and the node does not start a new \
                 node over it. Check DATABASE_DIR. A backup file is restored into a new folder \
                 with `aruna-doctor restore`, not with `aruna-doctor import`."
            ),
            LayoutError::Unreadable(error) => write!(
                f,
                "The storage layout number of the database at {path} is unreadable: {error}. \
                 Inspect it with `aruna-doctor node-state --database-path {word}`."
            ),
            LayoutError::Io(error) => write!(
                f,
                "The storage layout number of the database at {path} could not be read: {error}"
            ),
        }
    }
}

impl std::error::Error for LayoutRefused {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// The stored number a refusal names, when the row held a readable one.
fn stored_number(error: &LayoutError) -> Option<u32> {
    match error {
        LayoutError::NeedsMigrate { stored, .. } => *stored,
        LayoutError::NeedsNewer { stored, .. } => Some(*stored),
        LayoutError::OldForm { .. } | LayoutError::OpenMigration => Some(LAYOUT_NUMBER),
        LayoutError::NoIdentity | LayoutError::Unreadable(_) | LayoutError::Io(_) => None,
    }
}

/// Whether any keyspace of the store holds a row, read for the check to decide on. A handle
/// without a database behind it, as in tests, counts as holding none.
fn holds_rows(storage: &StorageHandle) -> Result<bool, IoError> {
    let Some(database) = storage.database() else {
        return Ok(false);
    };
    let failed =
        |error: commonstorage::Error| IoError::Storage(StorageError::ReadError(error.to_string()));
    for name in database.keyspace_names().map_err(failed)? {
        let keyspace = database
            .keyspace(&name, KeyspaceOptions::default())
            .map_err(failed)?;
        if !keyspace.is_empty().map_err(failed)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the doctor migrated this node and a step of the whole realm is still open.
fn open_migration(storage: &StorageHandle) -> Result<bool, IoError> {
    let Some(database) = storage.database() else {
        return Ok(false);
    };
    let failed =
        |error: commonstorage::Error| IoError::Storage(StorageError::ReadError(error.to_string()));
    match database
        .existing_keyspace(NODE_STATE_KEYSPACE)
        .map_err(failed)?
    {
        Some(rows) => Ok(rows.get(MIGRATION_ROW).map_err(failed)?.is_some()),
        None => Ok(false),
    }
}

/// The first keyspace with rows of documents that only an earlier build can have written.
fn retired_rows(storage: &StorageHandle) -> Result<Option<&'static str>, IoError> {
    let Some(database) = storage.database() else {
        return Ok(None);
    };
    let failed =
        |error: commonstorage::Error| IoError::Storage(StorageError::ReadError(error.to_string()));
    let holds_rows = |name| match database.existing_keyspace(name).map_err(failed)? {
        Some(rows) => rows.is_empty().map(|empty| !empty).map_err(failed),
        None => Ok(false),
    };
    for name in RETIRED_KEYSPACES {
        if holds_rows(name)? {
            return Ok(Some(name));
        }
    }
    // Every document has a row in both, unless a build without the index by time entered it.
    let lacks_index = holds_rows(METADATA_INDEX_KEYSPACE)? && !holds_rows(RECENT_INDEX_KEYSPACE)?;
    Ok(lacks_index.then_some(METADATA_INDEX_KEYSPACE))
}

/// The doctor command that copies the node of `settings` to the database they name.
fn copy_command(settings: &Settings) -> String {
    let main = Path::new(&settings.storage_path);
    let mut command = format!(
        "aruna-doctor copy-database --from {} --to <new folder> --database {}",
        word(main),
        settings.database
    );
    push_metadata(&mut command, settings);
    command
}

/// Names the metadata folder in `command` where it lies outside the node folder.
fn push_metadata(command: &mut String, settings: &Settings) {
    let metadata = Path::new(&settings.metadata_storage_path);
    if metadata != Path::new(&settings.storage_path).join("craqle") {
        command.push_str(&format!(" --craqle-path {}", word(metadata)));
    }
}

/// The absolute `path` as one word of a shell command.
fn word(path: &Path) -> String {
    shell_word(&absolute(path).display().to_string())
}

/// `path` from the root, since an operator may run the named command in another folder.
fn absolute(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

/// `path` as one word for a POSIX shell: unchanged when every character is safe, else in single
/// quotes, with each quote inside closed, escaped and reopened.
fn shell_word(path: &str) -> String {
    let safe = |c: char| c.is_ascii_alphanumeric() || "/._-+:@%=,".contains(c);
    if !path.is_empty() && path.chars().all(safe) {
        return path.to_string();
    }
    format!("'{}'", path.replace('\'', r"'\''"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::effects::StorageEffect;
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::keyspaces::NODE_STATE_KEY;
    use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
    use aruna_core::structs::identity::node_layout::{LAYOUT_ROW, encode_layout};
    use aruna_storage::storage::worker::FjallStorage;
    use tempfile::tempdir;

    /// A store in `dir` that holds `rows` in the node state keyspace.
    async fn store_with(dir: &tempfile::TempDir, rows: &[(&[u8], Vec<u8>)]) -> StorageHandle {
        store_on(DatabaseKind::default(), dir, rows).await
    }

    async fn store_on(
        kind: DatabaseKind,
        dir: &tempfile::TempDir,
        rows: &[(&[u8], Vec<u8>)],
    ) -> StorageHandle {
        let path = dir.path().to_str().expect("utf8 path");
        let policy = FjallPersistPolicy::default();
        let storage = FjallStorage::open_database(kind, path, policy, CACHE_BYTES, SLOW_CALL);
        let storage = storage.expect("storage opens");
        for (key, value) in rows {
            storage
                .send_storage_effect(StorageEffect::Write {
                    key_space: NODE_STATE_KEYSPACE,
                    key: key.to_vec().into(),
                    value: value.clone().into(),
                    txn_id: None,
                })
                .await;
        }
        storage
    }

    async fn layout_row(storage: &StorageHandle) -> Option<Vec<u8>> {
        let event = storage
            .send_storage_effect(StorageEffect::Read {
                key_space: NODE_STATE_KEYSPACE,
                key: LAYOUT_ROW.to_vec().into(),
                txn_id: None,
            })
            .await;
        let Event::Storage(StorageEvent::ReadResult { value, .. }) = event else {
            panic!("expected a layout read result, got {event:?}");
        };
        value.map(|value| value.to_vec())
    }

    #[tokio::test]
    async fn marks_fresh_store() {
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[]).await;

        check_layout(&storage, "/data")
            .await
            .expect("a fresh store starts");

        let current = encode_layout(LAYOUT_NUMBER).to_vec();
        assert_eq!(layout_row(&storage).await, Some(current));
        check_layout(&storage, "/data")
            .await
            .expect("a marked store starts again");
    }

    #[tokio::test]
    async fn refuses_unmarked_store() {
        // Every node from before layout numbers holds its identity and no number.
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[(NODE_STATE_KEY, b"identity".to_vec())]).await;

        let refused = check_layout(&storage, "/data").await.expect_err("refused");

        assert!(matches!(
            refused.error,
            LayoutError::NeedsMigrate { stored: None, .. }
        ));
        assert!(refused.to_string().contains(NO_UPGRADE), "{refused}");
        assert_eq!(refused.exit_code(), REFUSED_EXIT_CODE);
        assert_eq!(layout_row(&storage).await, None);
    }

    // Documents an earlier build of the same layout number wrote are not found by this one, so the
    // node says so instead of starting without them.
    #[tokio::test]
    async fn refuses_older_form() {
        for kind in DatabaseKind::DURABLE {
            for name in RETIRED_KEYSPACES.iter().chain(&[METADATA_INDEX_KEYSPACE]) {
                let temp = tempdir().expect("temp dir");
                let number = encode_layout(LAYOUT_NUMBER).to_vec();
                let identity = b"identity".to_vec();
                let rows = [(LAYOUT_ROW, number), (NODE_STATE_KEY, identity)];
                let storage = store_on(*kind, &temp, &rows).await;
                check_layout(&storage, "/data").await.expect("starts");
                let write = async |key_space| {
                    let write = StorageEffect::Write {
                        key_space,
                        key: vec![1].into(),
                        value: vec![2].into(),
                        txn_id: None,
                    };
                    storage.send_storage_effect(write).await;
                };
                write(*name).await;

                let refused = check_layout(&storage, "/data").await.expect_err("refused");

                assert_eq!(refused.exit_code(), REFUSED_EXIT_CODE);
                let message = refused.to_string();
                assert!(message.contains(*name), "{message}");
                assert!(message.contains(NO_UPGRADE), "{message}");

                write(RECENT_INDEX_KEYSPACE).await;
                let whole = check_layout(&storage, "/data").await.is_ok();
                assert_eq!(whole, *name == METADATA_INDEX_KEYSPACE, "{name}");
            }
        }
    }

    #[tokio::test]
    async fn refuses_open_migration() {
        for kind in DatabaseKind::DURABLE {
            let temp = tempdir().expect("temp dir");
            let number = encode_layout(LAYOUT_NUMBER).to_vec();
            let open = (MIGRATION_ROW, b"rights".to_vec());
            let rows = [(LAYOUT_ROW, number), open];
            let storage = store_on(*kind, &temp, &rows).await;

            let refused = check_layout(&storage, "/data").await.expect_err("refused");

            assert!(matches!(refused.error, LayoutError::OpenMigration));
            assert_eq!(refused.exit_code(), REFUSED_EXIT_CODE);
        }
    }

    #[tokio::test]
    async fn refuses_unidentified_store() {
        for kind in DatabaseKind::DURABLE {
            refuse_unidentified(*kind).await;
        }
    }

    async fn refuse_unidentified(kind: DatabaseKind) {
        // A backup file loaded with `import` keeps its prefixed keyspaces and has no identity.
        let temp = tempdir().expect("temp dir");
        let storage = store_on(kind, &temp, &[]).await;
        storage
            .send_storage_effect(StorageEffect::Write {
                key_space: "main/node_state",
                key: NODE_STATE_KEY.to_vec().into(),
                value: b"identity".to_vec().into(),
                txn_id: None,
            })
            .await;

        let refused = check_layout(&storage, "/data").await.expect_err("refused");

        assert!(
            matches!(refused.error, LayoutError::NoIdentity),
            "{refused}"
        );
        assert_eq!(refused.exit_code(), 1);
        assert_eq!(layout_row(&storage).await, None);
    }

    // Rows of a merge that did not end are incomplete, whether or not the old folder is there.
    #[tokio::test]
    async fn finds_unfinished_merge() {
        use aruna_core::structs::identity::node_layout::merge_row;
        let begun = postcard::to_allocvec(&StoreMerge::Begun).expect("a state encodes");
        let done = postcard::to_allocvec(&StoreMerge::Done([7; 32])).expect("a state encodes");
        for (rows, unfinished) in [
            (vec![], false),
            (
                vec![("sync/", done.clone()), ("graph/", done.clone())],
                false,
            ),
            (vec![("sync/", done), ("graph/", begun)], true),
            (vec![("graph/", b"unreadable".to_vec())], true),
        ] {
            let temp = tempdir().expect("temp dir");
            let rows: Vec<_> = (rows.into_iter())
                .map(|(prefix, state)| (merge_row(prefix), state))
                .collect();
            let rows: Vec<_> = (rows.iter())
                .map(|(key, state)| (&key[..], state.clone()))
                .collect();
            let storage = store_with(&temp, &rows).await;
            assert_eq!(merge_unfinished(&storage).expect("rows read"), unfinished);
        }
    }

    #[test]
    fn quotes_shell_words() {
        assert_eq!(shell_word("/srv/aruna/data"), "/srv/aruna/data");
        assert_eq!(shell_word("/srv/my data"), "'/srv/my data'");
        assert_eq!(shell_word("/srv/$HOME/data"), "'/srv/$HOME/data'");
        assert_eq!(shell_word("/srv/it's"), r"'/srv/it'\''s'");
        assert_eq!(shell_word(""), "''");
    }

    #[tokio::test]
    async fn refuses_newer_store() {
        let newer = encode_layout(LAYOUT_NUMBER + 1).to_vec();
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[(LAYOUT_ROW, newer.clone())]).await;

        let refused = check_layout(&storage, "/data").await.expect_err("refused");

        assert!(matches!(refused.error, LayoutError::NeedsNewer { .. }));
        assert_eq!(refused.exit_code(), REFUSED_EXIT_CODE);
        assert_eq!(layout_row(&storage).await, Some(newer));
    }

    #[tokio::test]
    async fn failures_exit_plainly() {
        // A failed marker write is a storage failure, not a layout mismatch.
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[]).await;
        storage.close_writes();

        let failed = check_layout(&storage, "/data")
            .await
            .expect_err("a failed write stops the start");

        assert!(matches!(failed.error, LayoutError::Io(_)), "{failed}");
        assert_eq!(failed.exit_code(), 1);

        // Malformed layout bytes are no mismatch either.
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[(LAYOUT_ROW, vec![1])]).await;

        let failed = check_layout(&storage, "my data")
            .await
            .expect_err("malformed bytes stop the start");

        assert!(
            matches!(failed.error, LayoutError::Unreadable(_)),
            "{failed}"
        );
        assert_eq!(failed.exit_code(), 1);
        // The doctor may run in another folder than the node, so a relative setting resolves here.
        let folder = std::env::current_dir().expect("working directory");
        let database = shell_word(&folder.join("my data").display().to_string());
        let named = format!("`aruna-doctor node-state --database-path {database}`");
        assert!(failed.to_string().contains(&named), "{failed}");
    }
}
