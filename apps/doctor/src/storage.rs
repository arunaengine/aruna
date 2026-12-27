//! Opens the node store with its configuration, and writes and imports database snapshots.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::publish_file;
use crate::error::CliError;
use crate::repair::node_layout::open_stopped;
use aruna_config::identity::IdentityStore;
use aruna_config::settings::read_settings;
use aruna_config::{Config, SetupError, resolve_config};
use aruna_core::structs::identity::node_layout::LAYOUT_NUMBER;
use aruna_ops_identity::node_layout::CheckLayoutOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::worker::FjallStorage;
use commonstorage::backup::{BackupError, BackupStats, backup_database, restore_database};
use commonstorage::{DatabaseKind, OpenOptions};
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// Start of the names of unfinished folders, which the operations guide names too.
pub(crate) const STAGING_PREFIX: &str = ".restore-";

/// Parses the operator settings, opens whichever database their node folder holds, checks its
/// storage layout and resolves the configuration. A store without a node identity is refused before
/// anything is written, because resolving the configuration would create a new node there.
pub async fn load() -> Result<(Config, StorageHandle), CliError> {
    let settings = read_settings().map_err(Box::new)?;
    let Some(kind) = DatabaseKind::detect(&settings.storage_path)? else {
        return Err(CliError::MissingDatabase(settings.storage_path));
    };
    let storage = FjallStorage::open_database(
        kind,
        &settings.storage_path,
        settings.fjall_persist_policy,
        settings.fjall_cache_bytes,
        settings.fjall_slow_call,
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

pub async fn import(
    snapshot_path: String,
    target_path: String,
    kind: DatabaseKind,
) -> Result<(), CliError> {
    let snapshot_path = PathBuf::from(snapshot_path);
    let target_path = PathBuf::from(target_path);

    let target = target_path.display().to_string();
    let stats = tokio::task::spawn_blocking(move || {
        import_new_database(&snapshot_path, &target_path, kind)
    })
    .await
    .map_err(std::io::Error::other)??;

    println!(
        "Snapshot imported: keyspaces={}, entries={}, target={target}",
        stats.keyspace_count, stats.entry_count,
    );
    Ok(())
}

/// Writes the snapshot through [`publish_file`], as it holds the private keys of the node.
pub fn snapshot_database(
    db_path: impl AsRef<Path>,
    snapshot_path: impl AsRef<Path>,
) -> Result<BackupStats, BackupError> {
    let (_, stats) = publish_file(snapshot_path.as_ref(), |file| {
        let db = open_stopped(db_path, OpenOptions::new().read_only(true))?;
        backup_database(&db, &file, unix_now()?)?;
        Ok(())
    })?;
    Ok(stats)
}

/// Imports a snapshot into a new database of `kind` at `target_db_path`, which appears only after
/// the footer checked, so a failed import can retry.
pub fn import_new_database(
    snapshot_path: impl AsRef<Path>,
    target_db_path: impl AsRef<Path>,
    kind: DatabaseKind,
) -> Result<BackupStats, BackupError> {
    let target_db_path = target_db_path.as_ref();
    ensure_target_path(target_db_path)?;
    restore_database(File::open(snapshot_path)?, target_db_path, kind)
}

pub(crate) fn unix_now() -> std::io::Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(std::io::Error::other)?
        .as_secs())
}

/// Refuses a target that exists or has no folder to stand in, before anything is read.
pub(crate) fn ensure_target_path(target: &Path) -> std::io::Result<()> {
    if target.exists() {
        return Err(path_taken(target));
    }
    if let Some(parent) = target.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        let message = format!("the parent folder {} does not exist", parent.display());
        return Err(std::io::Error::new(ErrorKind::NotFound, message));
    }
    Ok(())
}

pub(crate) fn path_taken(path: &Path) -> std::io::Error {
    let message = format!("{} exists already", path.display());
    std::io::Error::new(ErrorKind::AlreadyExists, message)
}

#[cfg(test)]
mod tests {
    use super::{
        CheckLayoutOperation, DatabaseKind, DriverContext, FjallStorage, IdentityStore,
        LAYOUT_NUMBER, drive, import_new_database, load, snapshot_database,
    };
    use crate::bundle::tests::insert;
    use crate::error::CliError;
    use crate::tests::fixtures::{
        built_kinds, env_lock, node_env, open_database, seed_node, start_node,
    };
    use aruna_core::keyspaces::{
        API_STATE_KEYSPACE, AUTH_KEYSPACE, GROUP_KEYSPACE, NFS_STATE_KEYSPACE, NODE_STATE_KEYSPACE,
        REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE, USER_ACCESS_KEYSPACE,
    };
    use aruna_core::testing::EnvGuard;
    use commonstorage::backup::BackupError;
    use commonstorage::{Database, KeyspaceOptions, OpenOptions, Readable};
    use std::collections::BTreeMap;
    use tempfile::tempdir;

    // A keyspace name no database takes fails the import instead of panicking, and the
    // failed import leaves nothing at its destination, so it can be retried there.
    #[test]
    fn bad_name_retryable() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("imported");
        for name in [String::new(), "k".repeat(256)] {
            let mut writer = commonstorage::backup::BackupWriter::new(Vec::new(), 1).unwrap();
            writer.begin_keyspace(&name).unwrap();
            writer.end_keyspace().unwrap();
            let file = dir.path().join("bad.snapshot");
            std::fs::write(&file, writer.finish().unwrap().0).unwrap();
            assert!(import_new_database(&file, &target, DatabaseKind::default()).is_err());
            assert!(!target.exists(), "a failed import publishes nothing");
        }
        let staged = std::fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(staged, 1, "only the snapshot file is left");
    }

    // A snapshot of the bare database does not hold the files of open saves either.
    #[test]
    fn refuses_open_saves() {
        let dir = tempfile::tempdir().unwrap();
        let (database, target) = (
            dir.path().join("database"),
            dir.path().join("node.snapshot"),
        );
        let stage = [aruna_core::structs::storage::vfs::STAGE_TAG];
        insert(
            &open_database(&database),
            NFS_STATE_KEYSPACE,
            &stage,
            b"stage",
        );
        let refused = snapshot_database(&database, &target)
            .unwrap_err()
            .to_string();
        assert!(refused.contains("(count 1)"), "{refused}");
        assert!(!target.exists());
    }

    // The snapshot holds the private node key, so no other user of the host may read the file.
    #[cfg(unix)]
    #[test]
    fn snapshot_stays_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let (database, target) = (
            dir.path().join("database"),
            dir.path().join("node.snapshot"),
        );
        drop(Database::open(DatabaseKind::Fjall, &database, OpenOptions::new()).unwrap());
        snapshot_database(&database, &target).unwrap();
        let mode = std::fs::metadata(&target).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{mode:o}");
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

        for kind in built_kinds() {
            let target = temp.path().join(kind.label());
            let import_stats = import_new_database(&snapshot_path, &target, kind).unwrap();
            assert_eq!(import_stats.keyspace_count, snapshot_stats.keyspace_count);
            assert_eq!(import_stats.entry_count, snapshot_stats.entry_count);

            assert_eq!(DatabaseKind::detect(&target).unwrap(), Some(kind));
            let after = read_database_contents(&target).unwrap();
            assert_eq!(before, after);
        }
    }

    type DatabaseContents = Result<BTreeMap<String, Vec<(Vec<u8>, Vec<u8>)>>, BackupError>;

    fn read_database_contents(path: &std::path::Path) -> DatabaseContents {
        let db = open_database(path);
        let snapshot = db.snapshot();

        let mut contents = BTreeMap::new();
        for keyspace_name in db.keyspace_names()? {
            let keyspace = db.keyspace(&keyspace_name, KeyspaceOptions::default())?;
            let mut entries = Vec::new();
            for entry in snapshot.iter(&keyspace) {
                let (key, value) = entry.into_inner()?;
                entries.push((key.to_vec(), value.to_vec()));
            }
            contents.insert(keyspace_name, entries);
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
