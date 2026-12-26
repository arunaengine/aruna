//! Opens the node store with its configuration, and writes and imports database snapshots.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::publish_file;
use crate::error::CliError;
use crate::repair::node_layout::FJALL_MARKER;
use aruna_config::identity::IdentityStore;
use aruna_config::settings::read_settings;
use aruna_config::{Config, SetupError, resolve_config};
use aruna_core::structs::identity::node_layout::LAYOUT_NUMBER;
use aruna_ops_identity::node_layout::CheckLayoutOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::snapshot::{SnapshotError, SnapshotStats};
use aruna_storage::snapshot::{SnapshotReader, SnapshotRecord, SnapshotWriter};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::worker::FjallStorage;
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, PersistMode};
use std::fs::File;
use std::io::{BufReader, BufWriter};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const TXN_ENTRY_LIMIT: usize = 1_000;
/// Bytes of keys and values one import transaction holds before it commits, so large values
/// commit in smaller batches than the entry limit alone gives.
const TXN_BYTE_LIMIT: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportStats {
    pub snapshot_created_unix: u64,
    pub keyspace_count: u64,
    pub entry_count: u64,
    pub target_path: PathBuf,
}

/// Parses the operator settings, opens the node store they name, checks its storage layout and
/// resolves the configuration. A store without a node identity is refused before anything is
/// written, because resolving the configuration would create a new node there.
pub async fn load() -> Result<(Config, StorageHandle), CliError> {
    let settings = read_settings().map_err(Box::new)?;
    if !Path::new(&settings.storage_path)
        .join(FJALL_MARKER)
        .is_file()
    {
        return Err(CliError::MissingDatabase(settings.storage_path));
    }
    let storage = FjallStorage::open_with_cache(
        &settings.storage_path,
        settings.fjall_persist_policy,
        settings.fjall_cache_bytes,
    )?;
    check_layout(&storage).await?;
    if !has_identity(&storage).await? {
        storage.close().await;
        return Err(CliError::MissingDatabase(settings.storage_path));
    }
    let stop = tokio_util::sync::CancellationToken::new();
    match resolve_config(settings, storage.clone(), &stop).await {
        Ok(Some(config)) => Ok((config, storage)),
        Ok(None) => Err(std::io::Error::other("configuration resolution stopped").into()),
        Err(error) => Err(Box::new(error).into()),
    }
}

/// Refuses a store of another layout before a command reads or writes its rows, as the node does.
/// An empty store passes unmarked, because the node marks it at its first start.
async fn check_layout(storage: &StorageHandle) -> Result<(), CliError> {
    let context = DriverContext::storage_only(storage.clone());
    drive(CheckLayoutOperation::read_only(LAYOUT_NUMBER), &context).await?;
    Ok(())
}

/// Whether the store holds a node identity, read through the identity store the node uses.
async fn has_identity(storage: &StorageHandle) -> Result<bool, CliError> {
    let identity = IdentityStore::from_storage(storage.clone()).load().await;
    let identity = identity.map_err(|error| Box::new(SetupError::from(error)))?;
    Ok(identity.is_some())
}

pub async fn snapshot(database_path: String, target_path: String) -> Result<(), CliError> {
    let snapshot_path = PathBuf::from(target_path);

    let stats =
        tokio::task::spawn_blocking(move || snapshot_database(&database_path, &snapshot_path))
            .await??;

    println!(
        "Snapshot created: keyspaces={}, entries={}, created_at={}",
        stats.keyspace_count, stats.entry_count, stats.created_unix_seconds,
    );

    Ok(())
}

pub async fn import(snapshot_path: String, target_path: String) -> Result<(), CliError> {
    let snapshot_path = PathBuf::from(snapshot_path);
    let target_path = PathBuf::from(target_path);

    let stats =
        tokio::task::spawn_blocking(move || import_new_database(&snapshot_path, &target_path))
            .await
            .map_err(std::io::Error::other)??;

    println!(
        "Snapshot imported: keyspaces={}, entries={}, target={}",
        stats.keyspace_count,
        stats.entry_count,
        stats.target_path.display(),
    );
    Ok(())
}

/// Writes the snapshot through [`publish_file`], as it holds the private keys of the node.
pub fn snapshot_database(
    db_path: impl AsRef<Path>,
    snapshot_path: impl AsRef<Path>,
) -> Result<SnapshotStats, SnapshotError> {
    let db_path = db_path.as_ref();
    if !db_path.join(FJALL_MARKER).is_file() {
        let missing = format!("no database at {}", db_path.display());
        return Err(std::io::Error::new(std::io::ErrorKind::NotFound, missing).into());
    }
    let (_, stats) = publish_file(snapshot_path.as_ref(), |file| {
        let db = OptimisticTxDatabase::builder(db_path).open()?;
        let mut writer = SnapshotWriter::new(BufWriter::new(file), unix_now()?)?;
        writer.database(db.inner(), "")?;
        writer.finish()?;
        Ok(())
    })?;
    Ok(stats)
}

/// Imports a snapshot into a new database at `target_db_path`. It is built in an owner-only
/// staging folder and published only after the footer checked, so a failed import can retry.
pub fn import_new_database(
    snapshot_path: impl AsRef<Path>,
    target_db_path: impl AsRef<Path>,
) -> Result<ImportStats, SnapshotError> {
    let snapshot_path = snapshot_path.as_ref();
    let target_db_path = target_db_path.as_ref();
    ensure_target_path(target_db_path)?;

    let file = File::open(snapshot_path)?;
    let mut reader = SnapshotReader::new(BufReader::new(file))?;
    // Every error drops the staging directory, which removes it.
    let staging = staging_dir(target_db_path)?;
    import_into(&mut reader, staging.path())?;
    publish_dir(staging.path(), target_db_path)?;
    let _published = staging.keep();
    let stats = reader.stats();
    Ok(ImportStats {
        snapshot_created_unix: stats.created_unix_seconds,
        keyspace_count: stats.keyspace_count,
        entry_count: stats.entry_count,
        target_path: target_db_path.to_path_buf(),
    })
}

/// Writes every record into a new database at `target` and closes it again.
fn import_into(
    reader: &mut SnapshotReader<impl std::io::Read>,
    target: &Path,
) -> Result<(), SnapshotError> {
    let db = OptimisticTxDatabase::builder(target)
        .manual_journal_persist(true)
        .open()?;
    let mut keyspace_state: Option<ImportKeyspaceState> = None;

    while let Some(record) = reader.next_record()? {
        match record {
            SnapshotRecord::Keyspace(name) => {
                let keyspace =
                    db.keyspace(keyspace_name(&name)?, KeyspaceCreateOptions::default)?;
                keyspace_state = Some(ImportKeyspaceState::new(keyspace));
            }
            SnapshotRecord::Entry { key, value } => {
                if let Some(state) = keyspace_state.as_mut() {
                    state.insert(&db, key, value)?;
                }
            }
            SnapshotRecord::EndKeyspace => {
                if let Some(mut state) = keyspace_state.take() {
                    state.finish()?;
                }
            }
        }
    }

    db.persist(PersistMode::SyncAll)?;
    Ok(())
}

/// A bare Fjall keyspace name from a snapshot: Fjall asserts a name is nonempty and at most 255
/// bytes, so a damaged one must fail the import instead.
pub(crate) fn keyspace_name(name: &str) -> Result<&str, SnapshotError> {
    if name.is_empty() || name.len() > usize::from(u8::MAX) {
        return Err(SnapshotError::InvalidStructure(
            "invalid keyspace name in snapshot",
        ));
    }
    Ok(name)
}

pub(crate) fn unix_now() -> Result<u64, SnapshotError> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(std::io::Error::other)?
        .as_secs())
}

/// Commits one keyspace's imported entries in transactions of bounded entries and bytes.
pub(crate) struct ImportKeyspaceState {
    keyspace: OptimisticTxKeyspace,
    pending_txn: Option<fjall::OptimisticWriteTx>,
    pending_txn_entries: usize,
    pending_txn_bytes: usize,
}

impl ImportKeyspaceState {
    pub(crate) fn new(keyspace: OptimisticTxKeyspace) -> Self {
        Self {
            keyspace,
            pending_txn: None,
            pending_txn_entries: 0,
            pending_txn_bytes: 0,
        }
    }

    pub(crate) fn insert(
        &mut self,
        db: &OptimisticTxDatabase,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), SnapshotError> {
        if self.pending_txn.is_none() {
            self.pending_txn = Some(db.write_tx()?.durability(Some(PersistMode::Buffer)));
        }

        if let Some(txn) = self.pending_txn.as_mut() {
            self.pending_txn_bytes += key.len() + value.len();
            txn.insert(self.keyspace.clone(), key, value);
            self.pending_txn_entries += 1;
        }

        if self.pending_txn_entries >= TXN_ENTRY_LIMIT || self.pending_txn_bytes >= TXN_BYTE_LIMIT {
            self.commit_pending_txn()?;
        }

        Ok(())
    }

    pub(crate) fn finish(&mut self) -> Result<(), SnapshotError> {
        self.commit_pending_txn()
    }

    fn commit_pending_txn(&mut self) -> Result<(), SnapshotError> {
        if let Some(txn) = self.pending_txn.take() {
            let _ = txn.commit()?;
        }
        self.pending_txn_entries = 0;
        self.pending_txn_bytes = 0;
        Ok(())
    }
}

/// An empty directory beside `target` that only its owner may enter, uniquely named so a crashed
/// run leaves nothing that blocks the next one.
pub(crate) fn staging_dir(target: &Path) -> std::io::Result<tempfile::TempDir> {
    let parent = parent_dir(target);
    let mut builder = tempfile::Builder::new();
    builder.prefix(".restore-");
    #[cfg(unix)]
    builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
    builder.tempdir_in(parent)
}

/// Moves the finished `staging` directory to `target`, refusing even an empty directory that
/// appeared there meanwhile; Windows refuses to rename over a directory by itself.
pub(crate) fn publish_dir(staging: &Path, target: &Path) -> Result<(), SnapshotError> {
    #[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
    let moved = {
        use rustix::fs::{CWD, RenameFlags, renameat_with};
        renameat_with(CWD, staging, CWD, target, RenameFlags::NOREPLACE)
            .map_err(std::io::Error::from)
    };
    #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
    let moved = std::fs::rename(staging, target);
    match moved {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(SnapshotError::TargetPathExists(target.to_path_buf()));
        }
        Err(error) => return Err(error.into()),
    }
    // The rename is durable only once the directory that now names the target is synced.
    sync_dir(parent_dir(target))?;
    Ok(())
}

/// The directory that holds `target`, the working directory for a bare name.
fn parent_dir(target: &Path) -> &Path {
    match target.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Syncs every directory below and including `root`, so the entries naming restored files are
/// durable before publication; files sync through their own writable handles. Answers the count.
pub(crate) fn sync_dirs(root: &Path) -> std::io::Result<usize> {
    let mut synced = 0;
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            synced += sync_dirs(&entry.path())?;
        }
    }
    sync_dir(root)?;
    Ok(synced + 1)
}

/// Syncs a directory's entries; Windows cannot open a directory to sync it, and needs no sync.
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

pub(crate) fn ensure_target_path(target_db_path: &Path) -> Result<(), SnapshotError> {
    if target_db_path.exists() {
        return Err(SnapshotError::TargetPathExists(
            target_db_path.to_path_buf(),
        ));
    }

    if let Some(parent) = target_db_path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        return Err(SnapshotError::TargetParentMissing(parent.to_path_buf()));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        CheckLayoutOperation, DriverContext, FjallStorage, IdentityStore, ImportKeyspaceState,
        KeyspaceCreateOptions, LAYOUT_NUMBER, OptimisticTxDatabase, TXN_BYTE_LIMIT, drive,
        import_new_database, load, snapshot_database,
    };
    use crate::error::CliError;
    use crate::tests::fixtures::{env_lock, node_env, seed_node, start_node};
    use aruna_core::keyspaces::{
        API_STATE_KEYSPACE, AUTH_KEYSPACE, GROUP_KEYSPACE, NODE_STATE_KEYSPACE,
        REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE, USER_ACCESS_KEYSPACE,
    };
    use aruna_core::testing::EnvGuard;
    use aruna_storage::snapshot::SnapshotError;
    use fjall::Readable;
    use std::collections::BTreeMap;
    use tempfile::tempdir;

    // A bare keyspace name Fjall would refuse fails the import instead of panicking, and the
    // failed import leaves nothing at its destination, so it can be retried there.
    #[test]
    fn bad_name_retryable() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("imported");
        for name in [String::new(), "k".repeat(256)] {
            let mut writer = aruna_storage::snapshot::SnapshotWriter::new(Vec::new(), 1).unwrap();
            writer.begin_keyspace(&name).unwrap();
            writer.end_keyspace().unwrap();
            let file = dir.path().join("bad.snapshot");
            std::fs::write(&file, writer.finish().unwrap().0).unwrap();
            assert!(import_new_database(&file, &target).is_err());
            assert!(!target.exists(), "a failed import publishes nothing");
        }
        let staged = std::fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(staged, 1, "only the snapshot file is left");
    }

    // Fjall would create the database, and the file would look like a snapshot of the node.
    #[test]
    fn rejects_missing_database() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("node.snapshot");
        assert!(snapshot_database(dir.path().join("wrong"), &target).is_err());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    // The snapshot holds the private node key, so no other user of the host may read the file.
    #[cfg(unix)]
    #[test]
    fn snapshot_stays_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("node.snapshot");
        let database = dir.path().join("database");
        drop(OptimisticTxDatabase::builder(&database).open().unwrap());
        snapshot_database(database, &target).unwrap();
        let mode = std::fs::metadata(&target).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{mode:o}");
    }

    // Every restored directory is synced once, and no file is reopened for it: a file opened
    // only for reading cannot be synced on Windows, and here it cannot even be opened.
    #[cfg(unix)]
    #[test]
    fn dirs_synced() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("one.git/objects")).unwrap();
        std::fs::write(dir.path().join("one.git/HEAD"), b"ref").unwrap();
        let pack = dir.path().join("one.git/objects/pack");
        std::fs::write(&pack, b"data").unwrap();
        std::fs::set_permissions(&pack, std::fs::Permissions::from_mode(0o000)).unwrap();
        assert_eq!(super::sync_dirs(dir.path()).unwrap(), 3);
    }

    // Large values commit once their bytes reach the limit, long before the entry limit.
    #[test]
    fn large_values_commit() {
        let dir = tempfile::tempdir().unwrap();
        let db = OptimisticTxDatabase::builder(dir.path()).open().unwrap();
        let keyspace = db
            .keyspace("large", KeyspaceCreateOptions::default)
            .unwrap();
        let mut state = ImportKeyspaceState::new(keyspace);
        state.insert(&db, b"a".to_vec(), vec![0; 16]).unwrap();
        assert!(
            state.pending_txn.is_some(),
            "a small value waits for its batch"
        );
        state
            .insert(&db, b"b".to_vec(), vec![0; TXN_BYTE_LIMIT])
            .unwrap();
        assert!(
            state.pending_txn.is_none(),
            "the batch committed on its bytes"
        );
    }

    // A store the node marked but left without an identity is refused too, and stays without one.
    #[tokio::test]
    async fn needs_node_identity() {
        let _guard = env_lock().lock().await;
        let temp = tempdir().unwrap();
        let database = temp.path().join("data");
        let _env = EnvGuard::set(&node_env(&database, &temp.path().join("blobs")));
        let path = database.to_str().unwrap();
        let storage = FjallStorage::open(path).unwrap();
        let context = DriverContext::storage_only(storage.clone());
        drive(CheckLayoutOperation::new(LAYOUT_NUMBER), &context)
            .await
            .unwrap();
        drop(context);
        storage.close().await;

        let refused = load().await;
        assert!(matches!(refused, Err(CliError::MissingDatabase(named)) if named == path));
        let storage = FjallStorage::open(path).unwrap();
        let identity = IdentityStore::from_storage(storage.clone()).load().await;
        assert!(
            identity.unwrap().is_none(),
            "a refused load writes no identity"
        );
        storage.close().await;
    }

    #[tokio::test]
    async fn snapshot_preserves_data() {
        let _guard = env_lock().lock().await;
        let temp = tempdir().unwrap();
        let source_db_path = temp.path().join("source-db");
        let snapshot_db_path = temp.path().join("snapshot-source-db");
        let snapshot_path = temp.path().join("backup.aruna");
        let restored_db_path = temp.path().join("restored-db");
        let blob_root = temp.path().join("blob-root");

        let _env = EnvGuard::set(&node_env(&source_db_path, &blob_root));
        let node = start_node().await;
        let seeded = seed_node(&node).await;
        assert!(!seeded.access_key.is_empty());
        assert!(!seeded.secret.is_empty());
        node.stop().await;

        copy_dir_all(&source_db_path, &snapshot_db_path).unwrap();

        let before = read_database_contents(&snapshot_db_path).unwrap();
        assert!(before.contains_key(NODE_STATE_KEYSPACE));
        assert!(before.contains_key(API_STATE_KEYSPACE));
        assert!(before.contains_key(REALM_CONFIG_KEYSPACE));
        assert!(before.contains_key(AUTH_KEYSPACE));
        assert!(before.contains_key(GROUP_KEYSPACE));
        assert!(before.contains_key(USER_ACCESS_KEYSPACE));
        assert!(before.contains_key(S3_BUCKET_KEYSPACE));

        let snapshot_stats = snapshot_database(&snapshot_db_path, &snapshot_path).unwrap();
        assert!(snapshot_stats.keyspace_count >= 10);
        assert!(snapshot_stats.entry_count >= 10);

        let import_stats = import_new_database(&snapshot_path, &restored_db_path).unwrap();
        assert_eq!(import_stats.keyspace_count, snapshot_stats.keyspace_count);
        assert_eq!(import_stats.entry_count, snapshot_stats.entry_count);

        let after = read_database_contents(&restored_db_path).unwrap();

        assert_eq!(before, after);
    }

    type DatabaseContents = Result<BTreeMap<String, Vec<(Vec<u8>, Vec<u8>)>>, SnapshotError>;

    fn read_database_contents(path: &std::path::Path) -> DatabaseContents {
        let db = OptimisticTxDatabase::builder(path).open()?;
        let snapshot = db.read_tx();
        let mut keyspace_names = db.list_keyspace_names();
        keyspace_names.sort();

        let mut contents = BTreeMap::new();
        for keyspace_name in keyspace_names {
            let keyspace = db.keyspace(&keyspace_name, KeyspaceCreateOptions::default)?;
            let mut entries = Vec::new();
            for entry in snapshot.iter(&keyspace) {
                let (key, value) = entry.into_inner()?;
                entries.push((key.to_vec(), value.to_vec()));
            }
            contents.insert(keyspace_name.to_string(), entries);
        }

        Ok(contents)
    }

    fn copy_dir_all(src: &std::path::Path, dst: &std::path::Path) -> std::io::Result<()> {
        std::fs::create_dir_all(dst)?;
        for entry in std::fs::read_dir(src)? {
            let entry = entry?;
            let entry_type = entry.file_type()?;
            let target = dst.join(entry.file_name());
            if entry_type.is_dir() {
                copy_dir_all(&entry.path(), &target)?;
            } else {
                std::fs::copy(entry.path(), target)?;
            }
        }

        Ok(())
    }
}
