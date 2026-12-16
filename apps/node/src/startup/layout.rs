//! Refuses to start the node on a database whose storage layout number is not this build's.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::IoError;
use aruna_core::errors::StorageError;
use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, REFUSED_EXIT_CODE};
use aruna_ops_identity::node_layout::{CheckLayoutOperation, LayoutError, LayoutStart};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use std::path::Path;
use tracing::{error, info};

/// The way out the refusal names when `migrate` cannot finish.
const MIGRATE_FAILED: &str = "If migrate fails or lists unknown rows, keep this release \
     stopped, restore the backup taken before the upgrade, start the previous release on it and \
     report the listed rows.";

/// Checks the layout number of the store at `database_path` before the node reads its rows
/// through an operation. A fresh store gets this build's number; any other mismatch stops it.
/// A refusal names `sync_path` in its command when it is not the default sync store folder.
pub(crate) async fn check_layout(
    storage: &StorageHandle,
    database_path: &str,
    sync_path: &Path,
) -> Result<(), LayoutRefused> {
    let context = DriverContext::storage_only(storage.clone());
    let checked = match holds_rows(storage) {
        Ok(rows) => {
            let check = CheckLayoutOperation::new(LAYOUT_NUMBER).with_rows(rows);
            drive(check, &context).await
        }
        Err(error) => Err(LayoutError::Io(error)),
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
    // The doctor may run in another folder, so the command names absolute paths.
    let absolute = |path: &Path| std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let database = absolute(Path::new(database_path));
    let sync = absolute(sync_path);
    let named_sync = if sync == database.join("document-sync") {
        None
    } else {
        Some(sync.display().to_string())
    };
    let refused = LayoutRefused {
        error,
        database_path: database.display().to_string(),
        sync_path: named_sync,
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

/// A start refused on the layout number, with the database path its action names.
#[derive(Debug)]
pub struct LayoutRefused {
    error: LayoutError,
    database_path: String,
    /// The configured document sync store, when it is not the default folder.
    sync_path: Option<String>,
}

impl LayoutRefused {
    /// `REFUSED_EXIT_CODE` for a layout mismatch, which `migrate` or a newer release resolves;
    /// the ordinary failure code for a store without identity, an unreadable number or a failed
    /// read, write or sync.
    pub fn exit_code(&self) -> i32 {
        match self.error {
            LayoutError::NeedsMigrate { .. } | LayoutError::NeedsNewer { .. } => REFUSED_EXIT_CODE,
            LayoutError::NoIdentity | LayoutError::Unreadable(_) | LayoutError::Io(_) => 1,
        }
    }
}

impl std::fmt::Display for LayoutRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let path = &self.database_path;
        let word = shell_word(path);
        let migrate = match &self.sync_path {
            Some(sync) => format!(
                "aruna-doctor migrate {word} --sync-path {}",
                shell_word(sync)
            ),
            None => format!("aruna-doctor migrate {word}"),
        };
        match &self.error {
            LayoutError::NeedsMigrate {
                stored: Some(stored),
                expected,
            } => write!(
                f,
                "The database at {path} holds storage layout {stored}, and this release expects \
                 layout {expected}. Run `{migrate}` with this release, then start the node \
                 again. {MIGRATE_FAILED}"
            ),
            LayoutError::NeedsMigrate {
                stored: None,
                expected,
            } => write!(
                f,
                "The database at {path} has no storage layout number: a release from before \
                 layout numbers wrote it. This release expects layout {expected}. Run \
                 `{migrate}` with this release, then start the node again. {MIGRATE_FAILED}"
            ),
            LayoutError::NeedsNewer { stored, expected } => write!(
                f,
                "The database at {path} holds storage layout {stored}, newer than layout \
                 {expected} of this release. Start the newer release that wrote it, or restore \
                 the backup taken before the upgrade."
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
        LayoutError::NoIdentity | LayoutError::Unreadable(_) | LayoutError::Io(_) => None,
    }
}

/// Whether any keyspace of the store holds a row, read for the check to decide on. A handle
/// without a fjall database behind it, as in tests, counts as holding none.
fn holds_rows(storage: &StorageHandle) -> Result<bool, IoError> {
    let Some(database) = storage.database() else {
        return Ok(false);
    };
    let failed = |error: fjall::Error| IoError::Storage(StorageError::ReadError(error.to_string()));
    for name in database.list_keyspace_names() {
        let keyspace = database
            .keyspace(&name, fjall::KeyspaceCreateOptions::default)
            .map_err(failed)?;
        if !keyspace.is_empty().map_err(failed)? {
            return Ok(true);
        }
    }
    Ok(false)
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
    use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE};
    use aruna_core::structs::identity::node_layout::{LAYOUT_ROW, encode_layout};
    use aruna_storage::storage::worker::FjallStorage;
    use tempfile::tempdir;

    /// A store in `dir` that holds `rows` in the node state keyspace.
    async fn store_with(dir: &tempfile::TempDir, rows: &[(&[u8], Vec<u8>)]) -> StorageHandle {
        let path = dir.path().to_str().expect("utf8 path");
        let storage = FjallStorage::open(path).expect("storage opens");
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

    /// `path` as a refusal prints it: absolute on this platform and quoted for a shell.
    fn printed_path(path: &str) -> String {
        let path = std::path::absolute(path).expect("absolute path");
        shell_word(&path.display().to_string())
    }

    #[tokio::test]
    async fn marks_fresh_store() {
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[]).await;

        check_layout(&storage, "/data", Path::new("/data/document-sync"))
            .await
            .expect("a fresh store starts");

        let current = encode_layout(LAYOUT_NUMBER).to_vec();
        assert_eq!(layout_row(&storage).await, Some(current));
        check_layout(&storage, "/data", Path::new("/data/document-sync"))
            .await
            .expect("a marked store starts again");
    }

    #[tokio::test]
    async fn refuses_unmarked_store() {
        // Every node from before layout numbers holds its identity and no number.
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[(NODE_STATE_KEY, b"identity".to_vec())]).await;

        let refused = check_layout(&storage, "/data", Path::new("/data/document-sync"))
            .await
            .expect_err("refused");

        assert!(matches!(
            refused.error,
            LayoutError::NeedsMigrate { stored: None, .. }
        ));
        let default = format!("Run `aruna-doctor migrate {}`", printed_path("/data"));
        assert!(refused.to_string().contains(&default), "{refused}");
        assert_eq!(refused.exit_code(), REFUSED_EXIT_CODE);
        assert_eq!(layout_row(&storage).await, None);
    }

    #[tokio::test]
    async fn refuses_unidentified_store() {
        // A backup file loaded with `import` keeps its prefixed keyspaces and has no identity.
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[]).await;
        storage
            .send_storage_effect(StorageEffect::Write {
                key_space: "main/node_state",
                key: NODE_STATE_KEY.to_vec().into(),
                value: b"identity".to_vec().into(),
                txn_id: None,
            })
            .await;

        let refused = check_layout(&storage, "/data", Path::new("/data/document-sync"))
            .await
            .expect_err("refused");

        assert!(
            matches!(refused.error, LayoutError::NoIdentity),
            "{refused}"
        );
        assert_eq!(refused.exit_code(), 1);
        assert_eq!(layout_row(&storage).await, None);
    }

    #[tokio::test]
    async fn names_sync_path() {
        // A sync store outside the default folder must reach the migrate command.
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[(NODE_STATE_KEY, b"identity".to_vec())]).await;

        let refused = check_layout(&storage, "/data", Path::new("/sync"))
            .await
            .expect_err("refused");

        let named = format!(
            "Run `aruna-doctor migrate {} --sync-path {}`",
            printed_path("/data"),
            printed_path("/sync")
        );
        assert!(refused.to_string().contains(&named), "{refused}");
    }

    #[tokio::test]
    async fn prints_absolute_paths() {
        // The doctor may run in another folder than the node, so relative settings resolve here.
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[(NODE_STATE_KEY, b"identity".to_vec())]).await;
        let folder = std::env::current_dir().expect("working directory");
        let database = shell_word(&folder.join("data").display().to_string());
        let sync = shell_word(&folder.join("sync store").display().to_string());

        let refused = check_layout(&storage, "data", Path::new("sync store"))
            .await
            .expect_err("refused");
        let named = format!("Run `aruna-doctor migrate {database} --sync-path {sync}`");
        assert!(refused.to_string().contains(&named), "{refused}");

        let refused = check_layout(&storage, "data", Path::new("data/document-sync"))
            .await
            .expect_err("refused");
        let default = format!("Run `aruna-doctor migrate {database}` with");
        assert!(refused.to_string().contains(&default), "{refused}");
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

        let refused = check_layout(&storage, "/data", Path::new("/data/document-sync"))
            .await
            .expect_err("refused");

        assert!(matches!(refused.error, LayoutError::NeedsNewer { .. }));
        assert_eq!(refused.exit_code(), REFUSED_EXIT_CODE);
        assert_eq!(layout_row(&storage).await, Some(newer));
    }

    #[tokio::test]
    async fn failures_exit_plainly() {
        // A failed marker write is a storage failure, not a mismatch that `migrate` resolves.
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[]).await;
        storage.close_writes();

        let failed = check_layout(&storage, "/data", Path::new("/data/document-sync"))
            .await
            .expect_err("a failed write stops the start");

        assert!(matches!(failed.error, LayoutError::Io(_)), "{failed}");
        assert_eq!(failed.exit_code(), 1);

        // Malformed layout bytes are no mismatch either.
        let temp = tempdir().expect("temp dir");
        let storage = store_with(&temp, &[(LAYOUT_ROW, vec![1])]).await;

        let failed = check_layout(&storage, "/data", Path::new("/data/document-sync"))
            .await
            .expect_err("malformed bytes stop the start");

        assert!(
            matches!(failed.error, LayoutError::Unreadable(_)),
            "{failed}"
        );
        assert_eq!(failed.exit_code(), 1);
    }
}
