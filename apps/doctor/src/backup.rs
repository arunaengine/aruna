//! Takes a live backup from a running node's backup socket and restores a backup into a new
//! storage directory.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::bundle::{CONFIG_KEYSPACE, CONTENT_KEYSPACE, MANIFEST_KEYSPACE, NODE_KEY};
use crate::bundle::{check_bundle, config_root, content_root};
use crate::error::CliError;
use crate::explorer::ExplorerError;
use crate::repair::floor_repair::clock_floor;
use crate::repair::node_layout::{refuse_newer, stored_layout};
use crate::storage::{
    ImportKeyspaceState, ensure_target_path, publish_dir, staging_dir, sync_dir, sync_dirs,
};
use aruna_core::keyspaces::COMPUTE_DEPARTURE_KEYSPACE;
use aruna_core::keyspaces::NFS_STATE_KEYSPACE;
use aruna_core::keyspaces::{CHECK_QUEUE_KEYSPACE, S3_BUCKET_KEYSPACE, STORAGE_CHECK_KEYSPACE};
use aruna_core::node::state::{HEARTBEAT_FLOOR_KEY, decode_floor, encode_floor, restored_row};
use aruna_core::structs::storage::broken::StorageCheck;
use aruna_core::structs::storage::vfs::{CLOSE_TAG, PendingCloseRecord, STAGE_TAG, VfsRecord};
use aruna_storage::snapshot::{GIT_KEYSPACE, MAIN_PREFIX, PREFIXES};
use aruna_storage::snapshot::{SnapshotError, SnapshotReader, SnapshotRecord, SnapshotStats};
use commonstorage::{Database, DatabaseKind, Durability, KeyspaceOptions, OpenOptions, Readable};
use craqle::{CraqleNode, CraqleOptions, SearchStorage};
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufReader, ErrorKind};
use std::path::{Component, Path, PathBuf};
#[cfg(unix)]
use {
    aruna_storage::snapshot::BACKUP_SOCKET,
    std::io::{BufWriter, Write},
    std::os::unix::net::UnixStream,
};

/// What a restore built: the stream totals, and whether it was a whole node bundle.
pub struct Restored {
    pub stats: SnapshotStats,
    pub bundle: bool,
}

#[cfg(not(unix))]
pub async fn backup(_storage_path: String, _target_path: String) -> Result<(), CliError> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "live backups need the node's Unix socket, which this platform does not have",
    )
    .into())
}

#[cfg(unix)]
pub async fn backup(storage_path: String, target_path: String) -> Result<(), CliError> {
    let socket = PathBuf::from(storage_path).join(BACKUP_SOCKET);
    let target = PathBuf::from(target_path);
    let (bytes, stats) =
        tokio::task::spawn_blocking(move || backup_file(&socket, &target)).await??;
    println!(
        "Backup written: bytes={bytes}, keyspaces={}, entries={}, created_at={}",
        stats.keyspace_count, stats.entry_count, stats.created_unix_seconds,
    );
    Ok(())
}

pub async fn restore(
    backup_path: String,
    target_path: String,
    kind: DatabaseKind,
) -> Result<(), CliError> {
    let backup = PathBuf::from(backup_path);
    let target = PathBuf::from(target_path);
    let restored =
        tokio::task::spawn_blocking(move || restore_backup(&backup, &target, kind)).await??;
    let stats = restored.stats;
    println!(
        "Backup restored: keyspaces={}, entries={}, created_at={}",
        stats.keyspace_count, stats.entry_count, stats.created_unix_seconds,
    );
    if restored.bundle {
        println!(
            "The bundle's local blobs are in blobstore/ and its configuration in config/ of the \
             restored directory."
        );
        return Ok(());
    }
    println!(
        "Blob contents are not part of a backup. The node checks every bucket after its start; \
         GET /data/buckets/{{bucket}}/storage/check lists versions whose blob is missing."
    );
    Ok(())
}

/// Copies the node's backup stream to a new file `target` through [`publish_file`].
#[cfg(unix)]
pub fn backup_file(socket: &Path, target: &Path) -> Result<(u64, SnapshotStats), SnapshotError> {
    publish_file(target, |file| {
        let mut stream = UnixStream::connect(socket)?;
        let mut writer = BufWriter::new(file);
        std::io::copy(&mut stream, &mut writer)?;
        writer.flush()?;
        Ok(())
    })
}

/// Lets `write` fill an owner-only temporary file beside `target`, checks the whole file and
/// only then publishes it as `target`, never over a file created meanwhile. A file whose node
/// store references file server checkpoints is refused: it cannot carry the stage folder.
pub(crate) fn publish_file(
    target: &Path,
    write: impl FnOnce(File) -> Result<(), SnapshotError>,
) -> Result<(u64, SnapshotStats), SnapshotError> {
    if target.exists() {
        return Err(SnapshotError::SnapshotPathExists(target.to_path_buf()));
    }
    let dir = match target.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    // Every error drops the temporary file, which removes it.
    let partial = tempfile::Builder::new()
        .prefix(".backup-")
        .suffix(".partial")
        .tempfile_in(dir)?;
    write(partial.as_file().try_clone()?)?;
    partial.as_file().sync_all()?;
    let bytes = partial.as_file().metadata()?.len();
    let mut reader = SnapshotReader::new(BufReader::new(File::open(partial.path())?))?;
    let (mut in_state, mut checkpoints) = (false, 0_u64);
    let state = format!("{MAIN_PREFIX}{NFS_STATE_KEYSPACE}");
    // Only pending SMB close values are read whole, as only they need decoding.
    while let Some(record) = reader.next_with(|key| {
        let decoded = in_state && key.first() == Some(&CLOSE_TAG);
        Ok((!decoded).then(std::io::sink))
    })? {
        match record {
            SnapshotRecord::Keyspace(name) => in_state = name == state,
            SnapshotRecord::Entry { key, value } if in_state => {
                checkpoints += u64::from(holds_checkpoint(&key, &value));
            }
            SnapshotRecord::Entry { .. } | SnapshotRecord::EndKeyspace => {}
        }
    }
    if checkpoints > 0 {
        let message = format!(
            "this file cannot hold the file server checkpoints its node store references \
             (count {checkpoints}), so a restored node would not start with SMB or NFS on. Close \
             open SMB and NFS writes, publish retained stages through \
             /data/buckets/{{bucket}}/nfs/stages, and retry"
        );
        return Err(std::io::Error::other(message).into());
    }
    match partial.persist_noclobber(target) {
        Ok(_) => {}
        Err(failed) if failed.error.kind() == ErrorKind::AlreadyExists => {
            return Err(SnapshotError::SnapshotPathExists(target.to_path_buf()));
        }
        Err(failed) => return Err(failed.error.into()),
    }
    sync_dir(dir)?;
    Ok((bytes, reader.stats()))
}

/// Builds a new storage directory from a backup: databases of `kind` at `target`, `document-sync`
/// and `craqle/store`, `git`, and a bundle's blobs and configuration. It grows in an owner-only
/// staging folder beside `target`, uniquely named, and is published once the whole file checked.
pub fn restore_backup(
    backup: &Path,
    target: &Path,
    kind: DatabaseKind,
) -> Result<Restored, SnapshotError> {
    ensure_target_path(target)?;
    let mut reader = SnapshotReader::new(BufReader::new(File::open(backup)?))?;
    // Every error drops the staging directory, which removes it.
    let staging = staging_dir(target)?;
    let bundle = restore_into(&mut reader, staging.path(), kind)?;
    publish_dir(staging.path(), target)?;
    let _published = staging.keep();
    let stats = reader.stats();
    Ok(Restored { stats, bundle })
}

/// Writes all records into the new directory `target`, checks a bundle whole and closes the
/// databases again. Answers whether the stream was a bundle.
fn restore_into(
    reader: &mut SnapshotReader<impl std::io::Read>,
    target: &Path,
    kind: DatabaseKind,
) -> Result<bool, SnapshotError> {
    let databases = open_targets(target, kind)?;
    let mut section = None;
    let mut kinds = BTreeSet::new();
    let mut node = None;

    loop {
        // Files stream to disk; store entries are held, as a database takes whole values.
        let mut written = None;
        let record = reader.next_with(|key| {
            let root = match &section {
                Some(Section::Files(root)) => root,
                Some(Section::Config(root)) if crate::bundle::CONFIG_FILES.contains(&key) => root,
                Some(Section::Config(_)) => {
                    return Err(SnapshotError::InvalidStructure(
                        "unknown configuration file in bundle",
                    ));
                }
                Some(Section::Store(..) | Section::Manifest) | None => return Ok(None),
            };
            let value = git_file(root, key)?;
            if let Some(GitValue::File(file)) = &value {
                written = Some(file.try_clone()?);
            }
            Ok(value)
        })?;
        // A Git file is synced through its own writable handle once its value is in; Windows
        // cannot sync a file reopened only for reading.
        if let Some(file) = written {
            file.sync_all()?;
        }
        let Some(record) = record else {
            break;
        };
        match record {
            SnapshotRecord::Keyspace(name) => {
                let (opened, kind) = open_section(&databases, target, &name)?;
                if kind == MANIFEST_KEYSPACE && !kinds.is_empty() {
                    return Err(SnapshotError::InvalidStructure(
                        "the bundle manifest is not the first section",
                    ));
                }
                kinds.insert(kind);
                section = Some(opened);
            }
            SnapshotRecord::Entry { key, value } => match section.as_mut() {
                Some(Section::Store(index, state)) => {
                    state.insert(&databases[*index], key, value)?
                }
                Some(Section::Manifest) if key == NODE_KEY && node.is_none() => node = Some(value),
                Some(Section::Manifest) => {
                    return Err(SnapshotError::InvalidStructure(
                        "unknown bundle manifest entry",
                    ));
                }
                Some(Section::Files(_) | Section::Config(_)) | None => {}
            },
            SnapshotRecord::EndKeyspace => {
                if let Some(Section::Store(_, mut state)) = section.take() {
                    state.finish()?;
                }
            }
        }
    }
    let bundle = kinds.contains(MANIFEST_KEYSPACE);
    if bundle {
        check_bundle(&kinds, node.as_deref(), target, &databases[0])?;
    } else if kinds.contains(CONTENT_KEYSPACE) || kinds.contains(CONFIG_KEYSPACE) {
        return Err(SnapshotError::InvalidStructure(
            "bundle sections without a bundle manifest",
        ));
    }
    refuse_newer_backup(&databases[0])?;
    queue_checks(&databases[0])?;
    mark_restored(&databases[0])?;
    raise_floor(&databases[0])?;
    for database in &databases {
        database.sync(Durability::SyncAll)?;
    }
    // The file folders name the synced files; they must be durable before the restore is published.
    for root in [
        target.join("git"),
        content_root(target),
        config_root(target),
    ] {
        if root.exists() {
            sync_dirs(&root)?;
        }
    }
    for dir in store_dirs(target) {
        sync_dir(&dir)?;
    }
    Ok(bundle)
}

/// The folders whose entries name the restored stores, innermost first: `craqle`, which names
/// the metadata store, then the staging root, which names every store and the Git tree.
fn store_dirs(target: &Path) -> [PathBuf; 2] {
    [target.join("craqle"), target.to_path_buf()]
}

/// Refuses a backup that a newer release wrote, before this release adds its own records to it.
/// A backup from before layout numbers restores as it is.
fn refuse_newer_backup(main: &Database) -> Result<(), SnapshotError> {
    let error = match stored_layout(main).and_then(refuse_newer) {
        Ok(()) => return Ok(()),
        Err(ExplorerError::Database(error)) => return Err(error.into()),
        Err(error) => error,
    };
    let message = format!("cannot restore this backup: {error}");
    Err(std::io::Error::other(message).into())
}

/// Queues a storage check of every bucket, as a backup holds no blob contents: the node then
/// records each current version whose blob is missing as broken.
fn queue_checks(main: &Database) -> Result<(), SnapshotError> {
    let open = |name| main.keyspace(name, KeyspaceOptions::default());
    let (buckets, checks, queue) = (
        open(S3_BUCKET_KEYSPACE)?,
        open(STORAGE_CHECK_KEYSPACE)?,
        open(CHECK_QUEUE_KEYSPACE)?,
    );
    let record = StorageCheck::new(aruna_clock::unix_timestamp_millis())
        .to_bytes()
        .map_err(std::io::Error::other)?;
    for entry in main.snapshot().iter(&buckets) {
        let bucket = entry.key()?;
        checks.insert(bucket.clone(), record.as_slice())?;
        queue.insert(bucket, b"")?;
    }
    Ok(())
}

/// Records when this restore ran. A backup holds no executor state, so the node keeps its compute
/// start fence until an operator undrains compute.
fn mark_restored(main: &Database) -> Result<(), SnapshotError> {
    let (space, key) = restored_row();
    let rows = main.keyspace(space, KeyspaceOptions::default())?;
    rows.insert(&*key, aruna_clock::unix_timestamp_millis().to_be_bytes())?;
    Ok(())
}

/// Raises the heartbeat floor to the wall-clock floor, as peers hold heartbeats sent after the
/// backup above the restored floor; a larger readable floor stays.
fn raise_floor(main: &Database) -> Result<(), SnapshotError> {
    let rows = main.keyspace(COMPUTE_DEPARTURE_KEYSPACE, KeyspaceOptions::default())?;
    let stored = rows.get(HEARTBEAT_FLOOR_KEY)?;
    let stored = stored.and_then(|row| decode_floor(&row).ok());
    let floor = clock_floor(aruna_clock::unix_timestamp_secs());
    let floor = floor.max(stored.unwrap_or(0));
    rows.insert(HEARTBEAT_FLOOR_KEY, encode_floor(floor))?;
    Ok(())
}

enum Section {
    Store(usize, ImportKeyspaceState),
    /// Files below the root: Git repositories or local blobs.
    Files(PathBuf),
    /// The bundle's configuration files below the root.
    Config(PathBuf),
    Manifest,
}

/// Opens three new databases of `kind` in `PREFIXES` order. Irokle and Craqle first create their
/// keyspaces, since a keyspace keeps the options it was created with.
pub(crate) fn open_targets(
    target: &Path,
    kind: DatabaseKind,
) -> Result<[Database; 3], SnapshotError> {
    let open = |path: &Path| Database::open(kind, path, OpenOptions::new());
    let main = open(target)?;
    let sync = open(&target.join("document-sync"))?;
    irokle::DatabaseStorage::from_database(sync.clone()).map_err(std::io::Error::other)?;
    let craqle_root = target.join("craqle");
    let options = CraqleOptions::new()
        .with_search_storage(SearchStorage::Memory)
        .with_database(kind);
    drop(CraqleNode::open_with_options(&craqle_root, options).map_err(std::io::Error::other)?);
    let metadata = open(&craqle_root.join("store"))?;
    Ok([main, sync, metadata])
}

/// Opens the section `name` starts, with its kind: a store prefix or a file section name.
fn open_section(
    databases: &[Database; 3],
    target: &Path,
    name: &str,
) -> Result<(Section, &'static str), SnapshotError> {
    match name {
        MANIFEST_KEYSPACE => return Ok((Section::Manifest, MANIFEST_KEYSPACE)),
        GIT_KEYSPACE => return Ok((Section::Files(target.join("git")), GIT_KEYSPACE)),
        CONTENT_KEYSPACE => return Ok((Section::Files(content_root(target)), CONTENT_KEYSPACE)),
        CONFIG_KEYSPACE => return Ok((Section::Config(config_root(target)), CONFIG_KEYSPACE)),
        _ => {}
    }
    for (index, prefix) in PREFIXES.iter().enumerate() {
        if let Some(keyspace) = name.strip_prefix(prefix) {
            let keyspace = databases[index].keyspace(keyspace, KeyspaceOptions::default())?;
            return Ok((
                Section::Store(index, ImportKeyspaceState::new(keyspace)),
                prefix,
            ));
        }
    }
    Err(SnapshotError::InvalidStructure(
        "unknown keyspace in backup",
    ))
}

/// Where a Git entry's value goes: a file, or nowhere for a directory, whose value is empty.
enum GitValue {
    File(File),
    Directory,
}

impl std::io::Write for GitValue {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::File(file) => std::io::Write::write(file, bytes),
            Self::Directory if bytes.is_empty() => Ok(0),
            Self::Directory => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "a directory entry in the backup has a value",
            )),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::File(file) => std::io::Write::flush(file),
            Self::Directory => Ok(()),
        }
    }
}

/// Makes one file entry below `root` and opens where its value goes; a key ending in `/` is a
/// directory.
fn git_file(root: &Path, key: &[u8]) -> Result<Option<GitValue>, SnapshotError> {
    let relative = std::str::from_utf8(key)
        .map_err(|_| SnapshotError::InvalidStructure("non UTF-8 file path in backup"))?;
    let path = Path::new(relative);
    if relative.is_empty() || !path.components().all(|c| matches!(c, Component::Normal(_))) {
        return Err(SnapshotError::InvalidStructure(
            "unsafe file path in backup",
        ));
    }
    let path = root.join(path);
    if relative.ends_with('/') {
        std::fs::create_dir_all(path)?;
        return Ok(Some(GitValue::Directory));
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    Ok(Some(GitValue::File(File::create(path)?)))
}

/// Whether an `nfs_state` row references a stage file, as node startup recovery reads it: every
/// live or retained stage, and a pending SMB close with a sealed checkpoint.
fn holds_checkpoint(key: &[u8], value: &[u8]) -> bool {
    match key.first() {
        Some(&STAGE_TAG) => true,
        Some(&CLOSE_TAG) => PendingCloseRecord::from_bytes(value)
            .is_ok_and(|record| record.sealed_checkpoint.is_some()),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        COMPUTE_DEPARTURE_KEYSPACE, HEARTBEAT_FLOOR_KEY, clock_floor, decode_floor, encode_floor,
    };
    use super::{DatabaseKind, restore_backup};
    use crate::tests::fixtures::{built_kinds, open_database};
    use aruna::backup::{BackupSources, write_backup};
    use aruna_core::keyspaces::{CHECK_QUEUE_KEYSPACE, S3_BUCKET_KEYSPACE, STORAGE_CHECK_KEYSPACE};
    use aruna_storage::snapshot::GIT_KEYSPACE;
    use aruna_storage::snapshot::SnapshotWriter;
    use commonstorage::{Database, KeyspaceOptions, Readable};
    use craqle::CraqleNode;
    use std::path::Path;

    struct Source {
        main: Database,
        sync: Database,
        metadata: CraqleNode,
    }

    fn open_source(root: &Path) -> Source {
        let main = open_database(root);
        let sync = open_database(root.join("document-sync"));
        irokle::DatabaseStorage::from_database(sync.clone()).unwrap();
        let metadata = CraqleNode::open(root.join("craqle")).unwrap();
        for (db, value) in [
            (main.clone(), "main"),
            (sync.clone(), "sync"),
            (metadata.store_database(), "metadata"),
        ] {
            let keyspace = db
                .keyspace("backup-test", KeyspaceOptions::default())
                .unwrap();
            keyspace.insert("key", value).unwrap();
        }
        main.keyspace(S3_BUCKET_KEYSPACE, KeyspaceOptions::default())
            .unwrap()
            .insert("photos", "info")
            .unwrap();
        let repo = root.join("git/one.git");
        std::fs::create_dir_all(repo.join("objects")).unwrap();
        std::fs::create_dir_all(repo.join("refs/heads")).unwrap();
        std::fs::write(repo.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(repo.join("refs/heads/main"), "abc\n").unwrap();
        std::fs::write(repo.join("index.lock"), "partial").unwrap();
        Source {
            main,
            sync,
            metadata,
        }
    }

    fn backup_bytes(root: &Path, source: &Source) -> Vec<u8> {
        let sources = BackupSources {
            main: source.main.clone(),
            sync: source.sync.clone(),
            metadata: source.metadata.store_database(),
            git_root: root.join("git"),
            git: None,
        };
        let mut bytes = Vec::new();
        write_backup(&mut bytes, &sources, 11).unwrap();
        bytes
    }

    fn read_value(db: &Database, keyspace: &str, key: &str) -> Option<Vec<u8>> {
        let keyspace = db.keyspace(keyspace, KeyspaceOptions::default()).unwrap();
        let value = db.snapshot().get(&keyspace, key).unwrap();
        value.map(|value| value.to_vec())
    }

    fn read_test_value(db: &Database) -> Vec<u8> {
        read_value(db, "backup-test", "key").unwrap()
    }

    #[test]
    fn restores_live_stores() {
        let dir = tempfile::tempdir().unwrap();
        let source_root = dir.path().join("source");
        let source = open_source(&source_root);
        let file = dir.path().join("node.backup");
        std::fs::write(&file, backup_bytes(&source_root, &source)).unwrap();

        let target = dir.path().join("restored");
        let restored = restore_backup(&file, &target, DatabaseKind::default()).unwrap();
        assert_eq!(restored.stats.created_unix_seconds, 11);
        assert!(!restored.bundle);

        assert!(!staging_left(dir.path()), "no staging directory is left");
        let main = open_database(&target);
        assert_eq!(read_test_value(&main), b"main");
        let queued = read_value(&main, CHECK_QUEUE_KEYSPACE, "photos");
        assert_eq!(queued.as_deref(), Some(&b""[..]));
        assert!(read_value(&main, STORAGE_CHECK_KEYSPACE, "photos").is_some());
        // The node keeps its start fence while this mark exists.
        let (space, key) = aruna_core::node::state::restored_row();
        let mark = read_value(&main, space, std::str::from_utf8(&key).unwrap());
        assert_eq!(
            mark.map(|bytes| bytes.len()),
            Some(8),
            "the restore time is marked"
        );
        let sync = open_database(target.join("document-sync"));
        irokle::DatabaseStorage::from_database(sync.clone()).unwrap();
        assert_eq!(read_test_value(&sync), b"sync");
        let metadata = CraqleNode::open(target.join("craqle")).unwrap();
        assert_eq!(read_test_value(&metadata.store_database()), b"metadata");

        let repo = target.join("git/one.git");
        assert_eq!(
            std::fs::read_to_string(repo.join("HEAD")).unwrap(),
            "ref: refs/heads/main\n"
        );
        assert_eq!(
            std::fs::read_to_string(repo.join("refs/heads/main")).unwrap(),
            "abc\n"
        );
        assert!(repo.join("objects").is_dir());
        assert!(!repo.join("index.lock").exists());
    }

    // A restore creates all three stores in the chosen database, whichever wrote the backup.
    #[test]
    fn restores_chosen_database() {
        let dir = tempfile::tempdir().unwrap();
        let source_root = dir.path().join("source");
        let source = open_source(&source_root);
        let file = dir.path().join("node.backup");
        std::fs::write(&file, backup_bytes(&source_root, &source)).unwrap();
        for kind in built_kinds() {
            let target = dir.path().join(kind.label());
            restore_backup(&file, &target, kind).unwrap();
            for (store, value) in [
                (target.clone(), "main"),
                (target.join("document-sync"), "sync"),
                (target.join("craqle/store"), "metadata"),
            ] {
                assert_eq!(DatabaseKind::detect(&store).unwrap(), Some(kind));
                assert_eq!(read_test_value(&open_database(&store)), value.as_bytes());
            }
        }
    }

    // Peers hold heartbeats sent after the backup, so a restore raises the floor at least to the
    // wall-clock floor; a larger stored floor stays.
    #[test]
    fn restore_raises_floor() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("source");
        let source = open_source(&root);
        let restored_floor = |name: &str| {
            let file = dir.path().join(format!("{name}.backup"));
            std::fs::write(&file, backup_bytes(&root, &source)).unwrap();
            let target = dir.path().join(name);
            restore_backup(&file, &target, DatabaseKind::default()).unwrap();
            let main = open_database(&target);
            let key = std::str::from_utf8(HEARTBEAT_FLOOR_KEY).unwrap();
            let row = read_value(&main, COMPUTE_DEPARTURE_KEYSPACE, key);
            decode_floor(&row.unwrap()).unwrap()
        };
        let clock = clock_floor(aruna_clock::unix_timestamp_secs());
        assert!(restored_floor("raised") >= clock);

        let high = encode_floor(u64::MAX - 1);
        let rows = source
            .main
            .keyspace(COMPUTE_DEPARTURE_KEYSPACE, KeyspaceOptions::default())
            .unwrap();
        rows.insert(HEARTBEAT_FLOOR_KEY, high).unwrap();
        assert_eq!(restored_floor("kept"), u64::MAX - 1);
    }

    #[test]
    fn refuses_newer_layout() {
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
        use aruna_core::structs::identity::node_layout::{
            LAYOUT_NUMBER, LAYOUT_ROW, encode_layout,
        };

        // A newer release's backup is neither given check records nor published.
        let dir = tempfile::tempdir().unwrap();
        let source_root = dir.path().join("source");
        let source = open_source(&source_root);
        let newer = encode_layout(LAYOUT_NUMBER + 1).to_vec();
        source
            .main
            .keyspace(NODE_STATE_KEYSPACE, KeyspaceOptions::default())
            .unwrap()
            .insert(LAYOUT_ROW, newer)
            .unwrap();
        let file = dir.path().join("node.backup");
        std::fs::write(&file, backup_bytes(&source_root, &source)).unwrap();

        let target = dir.path().join("restored");
        let refused = restore_backup(&file, &target, DatabaseKind::default())
            .err()
            .expect("refused");

        assert!(
            refused.to_string().contains("newer than layout"),
            "{refused}"
        );
        assert!(!target.exists());
        assert!(!staging_left(dir.path()), "no staging directory is left");
    }

    #[cfg(unix)]
    #[test]
    fn rejects_cut_stream() {
        use super::backup_file;
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::net::UnixListener;

        let dir = tempfile::tempdir().unwrap();
        let source_root = dir.path().join("source");
        let source = open_source(&source_root);
        let bytes = backup_bytes(&source_root, &source);
        let socket = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&socket).unwrap();

        for (name, len) in [
            ("cut.backup", bytes.len() / 2),
            ("full.backup", bytes.len()),
        ] {
            let target = dir.path().join(name);
            let result = std::thread::scope(|scope| {
                let server = scope.spawn(|| {
                    let (mut stream, _) = listener.accept().unwrap();
                    stream.write_all(&bytes[..len]).unwrap();
                });
                let result = backup_file(&socket, &target);
                server.join().unwrap();
                result
            });
            assert!(!dir.path().join(format!("{name}.partial")).exists());
            if len == bytes.len() {
                assert_eq!(result.unwrap().0, bytes.len() as u64);
                assert_eq!(std::fs::read(&target).unwrap(), bytes);
                let mode = std::fs::metadata(&target).unwrap().permissions().mode();
                assert_eq!(mode & 0o777, 0o600);
            } else {
                assert!(result.is_err());
                assert!(!target.exists());
            }
        }
    }

    /// A serialized SMB pending close row, with a sealed checkpoint when `sealed`.
    fn pending_close(sealed: bool) -> Vec<u8> {
        use aruna_core::structs::identity::auth::AuthContext;
        use aruna_core::structs::identity::realm::RealmId;
        use aruna_core::structs::storage::vfs::{BucketScope, FileIdentity, HandleIdentity};
        use aruna_core::structs::storage::vfs::{HandleKind, PendingCloseRecord, SealedClose};
        use aruna_core::structs::storage::vfs::{StageBase, VfsRecord};
        use aruna_core::user::id::UserId;
        use ulid::Ulid;

        let realm_id = RealmId::from_bytes([1; 32]);
        let owner_user = UserId::new(Ulid::from_parts(1, 1), realm_id);
        let token = Ulid::from_parts(5, 5);
        let sealed_checkpoint = sealed.then(|| SealedClose {
            stage_id: Ulid::from_parts(6, 6),
            generation: 1,
            logical_size: 4,
            base: StageBase::Unpublished {
                token,
                predecessor: None,
            },
            handle_id: None,
        });
        let record = PendingCloseRecord {
            scope: BucketScope::new("photos", 1),
            open_id: Ulid::from_parts(2, 2),
            instance_id: 9,
            boot_generation: 4,
            identity: HandleIdentity::File(FileIdentity::Unpublished {
                token,
                predecessor: None,
            }),
            key: "file.txt".into(),
            kind: HandleKind::File,
            access_key: "AKUSER1".into(),
            write: true,
            delete_on_close: false,
            delete_pending: false,
            disposition_owner: None,
            version_id: None,
            owner_user,
            auth: AuthContext::new(owner_user, realm_id),
            group_id: Ulid::from_parts(4, 4),
            sealed_checkpoint,
            prior_publish: None,
            attempts: 0,
            next_at_ms: 100,
            generation: 0,
            lease_until_ms: 0,
        };
        record.to_bytes().unwrap()
    }

    // A live backup is refused while a live or retained stage or a sealed SMB close references
    // a checkpoint. Other file server rows, such as an unsealed close, are backed up.
    #[cfg(unix)]
    #[test]
    fn refuses_referenced_checkpoints() {
        use super::backup_file;
        use aruna_core::keyspaces::NFS_STATE_KEYSPACE;
        use aruna_core::structs::storage::vfs::{BucketScope, VfsKey};
        use std::io::Write;
        use std::os::unix::net::UnixListener;

        let dir = tempfile::tempdir().unwrap();
        let source_root = dir.path().join("source");
        let source = open_source(&source_root);
        let state = source
            .main
            .keyspace(NFS_STATE_KEYSPACE, KeyspaceOptions::default())
            .unwrap();
        let bucket = BucketScope::new("photos", 1);
        let close = VfsKey::PendingClose(bucket.clone(), ulid::Ulid::from(2_u128));
        let close = close.to_bytes().unwrap();
        state
            .insert(VfsKey::Boot.to_bytes().unwrap(), "boot")
            .unwrap();
        state
            .insert(close.as_slice(), pending_close(false))
            .unwrap();
        let socket = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let serve = |target: &Path| {
            let bytes = backup_bytes(&source_root, &source);
            std::thread::scope(|scope| {
                let server = scope.spawn(|| {
                    let (mut stream, _) = listener.accept().unwrap();
                    stream.write_all(&bytes).unwrap();
                });
                let result = backup_file(&socket, target);
                server.join().unwrap();
                result
            })
        };
        serve(&dir.path().join("unsealed.backup")).unwrap();

        let retained = VfsKey::RetainedStage(bucket.clone(), ulid::Ulid::from(9_u128));
        let live = VfsKey::LiveStage(bucket, 3).to_bytes().unwrap();
        for (name, key, value) in [
            ("live", live, b"stage".to_vec()),
            ("retained", retained.to_bytes().unwrap(), b"stage".to_vec()),
            ("sealed", close.clone(), pending_close(true)),
        ] {
            let before = state.get(key.as_slice()).unwrap();
            state.insert(key.as_slice(), value).unwrap();
            let target = dir.path().join(format!("{name}.backup"));
            let refused = serve(&target).unwrap_err().to_string();
            assert!(refused.contains("(count 1)"), "{name}: {refused}");
            assert!(!target.exists(), "{name}");
            match before {
                Some(before) => state.insert(key.as_slice(), before).unwrap(),
                None => state.remove(key.as_slice()).unwrap(),
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn keeps_raced_target() {
        use super::{SnapshotError, backup_file};
        use std::io::Write;
        use std::os::unix::net::UnixListener;

        let dir = tempfile::tempdir().unwrap();
        let source_root = dir.path().join("source");
        let bytes = backup_bytes(&source_root, &open_source(&source_root));
        let socket = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let target = dir.path().join("raced.backup");
        let result = std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                let (mut stream, _) = listener.accept().unwrap();
                // Another writer takes the destination while the backup is received.
                std::fs::write(&target, "kept").unwrap();
                stream.write_all(&bytes).unwrap();
            });
            let result = backup_file(&socket, &target);
            server.join().unwrap();
            result
        });
        assert!(matches!(result, Err(SnapshotError::SnapshotPathExists(_))));
        assert_eq!(std::fs::read(&target).unwrap(), b"kept");
        let names: Vec<_> = (std::fs::read_dir(dir.path()).unwrap())
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        assert!(
            names.iter().all(|name| !name.ends_with(".partial")),
            "{names:?}"
        );
    }

    /// Whether a restore left a staging directory in `dir`.
    fn staging_left(dir: &Path) -> bool {
        std::fs::read_dir(dir).unwrap().any(|entry| {
            let name = entry.unwrap().file_name();
            name.to_string_lossy().starts_with(".restore-")
        })
    }

    // A target that appeared after the check survives, a crashed restore's leftover blocks
    // nothing, and the restored directory stays owner-only.
    #[cfg(unix)]
    #[test]
    fn restore_never_replaces() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        std::fs::create_dir(&staging).unwrap();
        let raced = dir.path().join("raced");
        std::fs::create_dir(&raced).unwrap();
        let refused = crate::storage::publish_dir(&staging, &raced);
        assert!(matches!(
            refused,
            Err(super::SnapshotError::TargetPathExists(_))
        ));
        assert!(staging.is_dir() && raced.is_dir());

        let source_root = dir.path().join("source");
        let bytes = backup_bytes(&source_root, &open_source(&source_root));
        let file = dir.path().join("node.backup");
        std::fs::write(&file, bytes).unwrap();
        let target = dir.path().join("restored");
        std::fs::create_dir(dir.path().join("restored.partial")).unwrap();
        restore_backup(&file, &target, DatabaseKind::default()).unwrap();
        let mode = std::fs::metadata(&target).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
    }

    // A directory entry carries no bytes; one with a value is refused before it is buffered.
    #[test]
    fn git_directory_empty() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = SnapshotWriter::new(Vec::new(), 11).unwrap();
        writer.begin_keyspace(GIT_KEYSPACE).unwrap();
        writer.entry(b"one.git/", b"unexpected").unwrap();
        writer.end_keyspace().unwrap();
        let file = dir.path().join("dir.backup");
        std::fs::write(&file, writer.finish().unwrap().0).unwrap();
        let restored = restore_backup(&file, &dir.path().join("restored"), DatabaseKind::default());
        assert!(restored.is_err());
        assert!(!staging_left(dir.path()));
    }

    // The metadata store's parent is synced before the root that names it.
    #[test]
    fn craqle_synced_first() {
        let target = Path::new("restored");
        let dirs = super::store_dirs(target);
        assert_eq!(dirs, [target.join("craqle"), target.to_path_buf()]);
    }

    #[test]
    fn rejects_unsafe_paths() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = SnapshotWriter::new(Vec::new(), 1).unwrap();
        writer.begin_keyspace(GIT_KEYSPACE).unwrap();
        writer.entry(b"../escaped", b"data").unwrap();
        writer.end_keyspace().unwrap();
        let file = dir.path().join("crafted.backup");
        std::fs::write(&file, writer.finish().unwrap().0).unwrap();

        let target = dir.path().join("restored");
        assert!(restore_backup(&file, &target, DatabaseKind::default()).is_err());
        assert!(!dir.path().join("escaped").exists());
        assert!(!target.exists());
    }

    #[test]
    fn rejects_cut_backup() {
        let dir = tempfile::tempdir().unwrap();
        let source_root = dir.path().join("source");
        let source = open_source(&source_root);
        let bytes = backup_bytes(&source_root, &source);
        let file = dir.path().join("cut.backup");
        std::fs::write(&file, &bytes[..bytes.len() - 1]).unwrap();

        let target = dir.path().join("restored");
        assert!(restore_backup(&file, &target, DatabaseKind::default()).is_err());
        assert!(!target.exists());
        assert!(!staging_left(dir.path()), "no staging directory is left");
    }
}
