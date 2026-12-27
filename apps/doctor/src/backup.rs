//! Takes a live backup from a running node's backup socket and restores a backup into a new
//! storage directory.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::bundle::{CONFIG_FILES, CONFIG_KEYSPACE, CONTENT_KEYSPACE, MANIFEST_KEYSPACE, NODE_KEY};
use crate::bundle::{NO_UPGRADE, check_bundle, config_root, content_root};
use crate::error::CliError;
use crate::explorer::ExplorerError;
use crate::repair::floor_repair::clock_floor;
use crate::repair::node_layout::{open_stopped, refuse_newer, stored_layout};
use crate::repair::node_state;
use crate::storage::{STAGING_PREFIX, ensure_target_path, path_taken};
use aruna_core::document::{DocumentOutboxRecord, DocumentTarget};
use aruna_core::keyspaces::COMPUTE_DEPARTURE_KEYSPACE;
use aruna_core::keyspaces::{
    BACKEND_INDEX_KEYSPACE, CHECK_QUEUE_KEYSPACE, GRAPH_SPACE_PREFIX, METADATA_ACTOR_KEYSPACE,
    NFS_STATE_KEYSPACE, NODE_INFO_KEYSPACE, S3_BUCKET_KEYSPACE, SHARD_VERIFICATION_KEYSPACE,
    STORAGE_BACKEND_KEYSPACE, STORAGE_CHECK_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_SPACE_PREFIX,
};
use aruna_core::metadata::MetadataActor;
use aruna_core::node::state::{HEARTBEAT_FLOOR_KEY, decode_floor, encode_floor, restored_row};
use aruna_core::node::state::{RESTORE_TIME_KEY, START_HOLD_KEY, author_series_row, hold_row};
use aruna_core::structs::storage::broken::StorageCheck;
use aruna_core::structs::storage::group_backend::{GroupStorage, PLACE_STATE};
use aruna_core::structs::storage::node_info::{NodeInfoDocument, node_info_key};
use aruna_core::structs::storage::vfs::{CLOSE_TAG, PendingCloseRecord, STAGE_TAG, VfsRecord};
use aruna_storage::snapshot::{GIT_KEYSPACE, MAIN_PREFIX, METADATA_PREFIX, SYNC_PREFIX};
use commonstorage::backup::{BackupError, BackupReader, BackupRecord, BackupStats, RowWriter};
use commonstorage::staging::Staging;
use commonstorage::{Database, DatabaseKind, Durability, KeyspaceOptions, OpenOptions, Readable};
use craqle::{CraqleNode, CraqleOptions, SearchStorage, SharedStore};
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufReader, ErrorKind};
use std::path::{Path, PathBuf};
#[cfg(unix)]
use {
    aruna_storage::snapshot::BACKUP_SOCKET,
    std::io::{BufWriter, Write},
    std::os::unix::net::UnixStream,
};

/// What a restore built: the stream totals, and whether it was a whole node bundle.
pub struct Restored {
    pub stats: BackupStats,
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

/// Restores `backup_path` as `target_path`. With `no_wait` the node does not catch up before it
/// serves, and without a target `backup_path` is the folder of a node restored before.
pub async fn restore(
    backup_path: String,
    target_path: Option<String>,
    kind: DatabaseKind,
    no_wait: bool,
) -> Result<(), CliError> {
    let backup = PathBuf::from(backup_path);
    let Some(target) = target_path.map(PathBuf::from) else {
        return release_start(&backup);
    };
    let folder = target.clone();
    let restored =
        tokio::task::spawn_blocking(move || restore_backup(&backup, &folder, kind)).await??;
    if no_wait {
        release_start(&target)?;
    }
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
pub fn backup_file(socket: &Path, target: &Path) -> Result<(u64, BackupStats), BackupError> {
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
    write: impl FnOnce(File) -> Result<(), BackupError>,
) -> Result<(u64, BackupStats), BackupError> {
    if target.exists() {
        return Err(path_taken(target).into());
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
    let mut reader = BackupReader::new(BufReader::new(File::open(partial.path())?))?;
    let (mut in_state, mut checkpoints) = (false, 0_u64);
    // Only pending SMB close values are read whole, as only they need decoding.
    while let Some(record) = reader.next_with(|key| {
        let decoded = in_state && key.first() == Some(&CLOSE_TAG);
        Ok((!decoded).then(std::io::sink))
    })? {
        match record {
            // A raw snapshot of the database names its keyspaces without the prefix.
            BackupRecord::Keyspace(name) => {
                in_state = name.strip_prefix(MAIN_PREFIX).unwrap_or(&name) == NFS_STATE_KEYSPACE;
            }
            BackupRecord::Entry { key, value } if in_state => {
                checkpoints += u64::from(holds_checkpoint(&key, &value));
            }
            BackupRecord::Entry { .. } | BackupRecord::EndKeyspace => {}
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
            return Err(path_taken(target).into());
        }
        Err(failed) => return Err(failed.error.into()),
    }
    // Windows cannot open a folder to sync it, and needs no sync.
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok((bytes, reader.stats()))
}

/// Builds a new storage directory from a backup: a database of `kind` at `target`, `git`, and a
/// bundle's blobs and configuration. It grows in an owner-only staging folder beside `target`,
/// uniquely named, and is published once the whole file checked.
pub fn restore_backup(
    backup: &Path,
    target: &Path,
    kind: DatabaseKind,
) -> Result<Restored, BackupError> {
    ensure_target_path(target)?;
    let mut reader = BackupReader::new(BufReader::new(File::open(backup)?))?;
    // Every error drops the staging folder, which removes it.
    let staging = Staging::begin(target, STAGING_PREFIX)?;
    let bundle = restore_into(&mut reader, staging.folder(), kind)?;
    staging.publish()?;
    let stats = reader.stats();
    Ok(Restored { stats, bundle })
}

/// Writes all records into the new directory `target`, checks a bundle whole and closes the
/// database again. Answers whether the stream was a bundle.
fn restore_into(
    reader: &mut BackupReader<impl std::io::Read>,
    target: &Path,
    kind: DatabaseKind,
) -> Result<bool, BackupError> {
    let main = open_target(target, kind)?;
    let mut section = None;
    let mut kinds = BTreeSet::new();
    let mut node = None;

    while let Some(record) = reader.next_record()? {
        match record {
            BackupRecord::Keyspace(name) => {
                let (opened, kind) = open_section(&main, target, &name)?;
                if kind == MANIFEST_KEYSPACE && !kinds.is_empty() {
                    return Err(BackupError::InvalidStructure(
                        "the bundle manifest is not the first section",
                    ));
                }
                kinds.insert(kind);
                match opened {
                    Section::Files(root) => reader.tree(&root, |_| true)?,
                    Section::Config(root) => {
                        reader.tree(&root, |name| CONFIG_FILES.contains(&name.as_bytes()))?;
                    }
                    Section::Store(_) | Section::Manifest => section = Some(opened),
                }
            }
            BackupRecord::Entry { key, value } => match section.as_mut() {
                Some(Section::Store(rows)) => rows.insert(key, value)?,
                Some(Section::Manifest) if key == NODE_KEY && node.is_none() => node = Some(value),
                Some(_) => {
                    return Err(BackupError::InvalidStructure(
                        "unknown bundle manifest entry",
                    ));
                }
                None => {}
            },
            BackupRecord::EndKeyspace => {
                if let Some(Section::Store(rows)) = section.take() {
                    rows.finish()?;
                }
            }
        }
    }
    let bundle = kinds.contains(MANIFEST_KEYSPACE);
    if bundle {
        check_bundle(&kinds, node.as_deref(), target, &main)?;
    } else if kinds.contains(CONTENT_KEYSPACE) || kinds.contains(CONFIG_KEYSPACE) {
        return Err(BackupError::InvalidStructure(
            "bundle sections without a bundle manifest",
        ));
    }
    refuse_newer_backup(&main)?;
    queue_checks(&main)?;
    mark_restored(&main)?;
    start_series(&main)?;
    raise_floor(&main)?;
    raise_announcement(&main)?;
    forget_comparisons(&main)?;
    forget_places(&main)?;
    main.sync(Durability::SyncAll)?;
    Ok(bundle)
}

/// Lets the stopped node of `folder` serve at its next start without catching up first.
fn release_start(folder: &Path) -> Result<(), CliError> {
    let main = open_stopped(folder, OpenOptions::new())?;
    let (space, key) = hold_row();
    let rows = main.keyspace(space, KeyspaceOptions::default());
    let rows = rows.map_err(BackupError::from)?;
    rows.remove(&*key).map_err(BackupError::from)?;
    main.sync(Durability::SyncAll).map_err(BackupError::from)?;
    println!(
        "The node serves at once after its start. What was closed or revoked after its backup is \
         open until it caught up."
    );
    Ok(())
}

/// Refuses a backup that a newer release wrote, before this release adds its own records to it.
/// A backup from before layout numbers restores as it is.
fn refuse_newer_backup(main: &Database) -> Result<(), BackupError> {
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
fn queue_checks(main: &Database) -> Result<(), BackupError> {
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

/// Records when this restore ran and holds the next start. A backup holds no executor state, so the
/// node keeps its compute start fence until an operator undrains compute.
fn mark_restored(main: &Database) -> Result<(), BackupError> {
    let (space, key) = restored_row();
    let rows = main.keyspace(space, KeyspaceOptions::default())?;
    let now = aruna_clock::unix_timestamp_millis().to_be_bytes();
    rows.insert(&*key, now)?;
    rows.insert(RESTORE_TIME_KEY, now)?;
    rows.insert(START_HOLD_KEY, now)?;
    Ok(())
}

/// Lets the node compare each shard with its other holders again. What was equal at the backup may
/// lack later changes, also of nodes that hold the shard no longer.
fn forget_comparisons(main: &Database) -> Result<(), BackupError> {
    let compared = main.keyspace(SHARD_VERIFICATION_KEYSPACE, KeyspaceOptions::default())?;
    Ok(compared.clear()?)
}

/// Lets the node count its events and graph changes in a new random series. Its peers ignore a
/// number they know, and they may know later ones than the backup.
fn start_series(main: &Database) -> Result<(), BackupError> {
    let series = rand::random_range(1..=u32::MAX);
    let (space, key) = author_series_row();
    let rows = main.keyspace(space, KeyspaceOptions::default())?;
    rows.insert(&*key, series.to_be_bytes())?;
    let actors = main.keyspace(METADATA_ACTOR_KEYSPACE, KeyspaceOptions::default())?;
    for entry in main.snapshot().iter(&actors) {
        let (key, value) = entry.into_inner()?;
        let own = postcard::from_bytes::<MetadataActor>(&value).map_err(std::io::Error::other)?;
        let actor = irokle::ActorId::from_bytes(own.actor).in_series(series);
        let own = MetadataActor {
            actor: *actor.as_bytes(),
            counter: 0,
            ..own
        };
        let own = postcard::to_allocvec(&own).map_err(std::io::Error::other)?;
        actors.insert(key, own)?;
    }
    Ok(())
}

/// Raises the heartbeat floor to the wall-clock floor, as peers hold heartbeats sent after the
/// backup above the restored floor; a larger readable floor stays.
fn raise_floor(main: &Database) -> Result<(), BackupError> {
    let rows = main.keyspace(COMPUTE_DEPARTURE_KEYSPACE, KeyspaceOptions::default())?;
    let stored = rows.get(HEARTBEAT_FLOOR_KEY)?;
    let stored = stored.and_then(|row| decode_floor(&row).ok());
    let floor = clock_floor(aruna_clock::unix_timestamp_secs());
    let floor = floor.max(stored.unwrap_or(0));
    rows.insert(HEARTBEAT_FLOOR_KEY, encode_floor(floor))?;
    Ok(())
}

/// Raises the number of this node's info document, since peers may hold a later one. Without its
/// drain the document differs from the one of the fenced start, which therefore publishes it. An
/// info that still waits in the outbox could offer compute, so it goes.
fn raise_announcement(main: &Database) -> Result<(), BackupError> {
    let state = node_state(main).map_err(std::io::Error::other)?;
    let Some(state) = state else { return Ok(()) };
    let node_id = iroh::SecretKey::from_bytes(&state.net_secret_key).public();
    let target = DocumentTarget::NodeInfo {
        realm_id: state.realm_id,
        node_id,
    };
    let outbox = main.keyspace(SYNC_OUTBOX_KEYSPACE, KeyspaceOptions::default())?;
    for entry in main.snapshot().iter(&outbox) {
        let (key, row) = entry.into_inner()?;
        let record = postcard::from_bytes::<DocumentOutboxRecord>(&row);
        if record.is_ok_and(|record| record.target == target) {
            outbox.remove(key)?;
        }
    }
    let rows = main.keyspace(NODE_INFO_KEYSPACE, KeyspaceOptions::default())?;
    let stored = rows.get(node_info_key(node_id))?;
    if let Some(mut own) = stored.and_then(|row| NodeInfoDocument::from_bytes(&row).ok()) {
        let number = &mut own.epoch.publisher_generation;
        *number = (*number).max(aruna_clock::unix_timestamp_millis());
        own.compute_draining = false;
        let row = own.to_bytes().map_err(std::io::Error::other)?;
        rows.insert(node_info_key(node_id), row)?;
    }
    Ok(())
}

/// Forgets which places at a provider were confirmed: since the backup another server may have
/// connected one of them. The node then asks all servers again before it deletes for good there.
fn forget_places(main: &Database) -> Result<(), BackupError> {
    for name in [STORAGE_BACKEND_KEYSPACE, BACKEND_INDEX_KEYSPACE] {
        let rows = main.keyspace(name, KeyspaceOptions::default())?;
        for entry in main.snapshot().iter(&rows) {
            let (key, value) = entry.into_inner()?;
            let mut record = GroupStorage::from_bytes(&value).map_err(std::io::Error::other)?;
            let settings = &mut record.public_config;
            settings.retain(|key, _| !key.starts_with(PLACE_STATE));
            rows.insert(key, record.to_bytes().map_err(std::io::Error::other)?)?;
        }
    }
    Ok(())
}

enum Section {
    Store(RowWriter),
    /// Files below the root: Git repositories or local blobs.
    Files(PathBuf),
    /// The bundle's configuration files below the root.
    Config(PathBuf),
    Manifest,
}

/// Opens a new database of `kind` with the keyspaces of document sync and the metadata graphs.
pub(crate) fn open_target(target: &Path, kind: DatabaseKind) -> Result<Database, BackupError> {
    let main = Database::open(kind, target, OpenOptions::new())?;
    create_sync(&main)?;
    create_graphs(&main)?;
    Ok(main)
}

/// Lets Irokle create its keyspaces in `main`, since a keyspace keeps the options it was created
/// with.
fn create_sync(main: &Database) -> Result<(), BackupError> {
    let pressure = irokle::storage::StoragePressure::default();
    let (prefix, durability) = (SYNC_SPACE_PREFIX, Durability::Buffer);
    let opened = irokle::DatabaseStorage::open_shared(main.clone(), prefix, durability, pressure);
    opened
        .map(drop)
        .map_err(|error| std::io::Error::other(error).into())
}

/// Lets Craqle create its keyspaces in `main`, as [`create_sync`] does for Irokle.
pub(crate) fn create_graphs(main: &Database) -> Result<(), BackupError> {
    let shared = SharedStore {
        database: main.clone(),
        prefix: GRAPH_SPACE_PREFIX,
        search_folder: Path::new(""),
    };
    let options = CraqleOptions::new().with_search_storage(SearchStorage::Memory);
    let opened = CraqleNode::open_shared(shared, options);
    opened
        .map(drop)
        .map_err(|error| std::io::Error::other(error).into())
}

/// Opens the section `name` starts, with its kind: a store prefix or a file section name.
fn open_section(
    main: &Database,
    target: &Path,
    name: &str,
) -> Result<(Section, &'static str), BackupError> {
    match name {
        MANIFEST_KEYSPACE => return Ok((Section::Manifest, MANIFEST_KEYSPACE)),
        GIT_KEYSPACE => return Ok((Section::Files(target.join("git")), GIT_KEYSPACE)),
        CONTENT_KEYSPACE => return Ok((Section::Files(content_root(target)), CONTENT_KEYSPACE)),
        CONFIG_KEYSPACE => return Ok((Section::Config(config_root(target)), CONFIG_KEYSPACE)),
        _ => {}
    }
    if let Some(keyspace) = name.strip_prefix(MAIN_PREFIX) {
        let rows = main.keyspace(keyspace, KeyspaceOptions::default())?;
        return Ok((Section::Store(RowWriter::new(main, rows)), MAIN_PREFIX));
    }
    // Only earlier releases kept these rows in databases of their own.
    if name.starts_with(SYNC_PREFIX) || name.starts_with(METADATA_PREFIX) {
        let message = format!(
            "an earlier release wrote this backup, so restore it with that release: {NO_UPGRADE}"
        );
        return Err(std::io::Error::other(message).into());
    }
    Err(BackupError::InvalidStructure("unknown keyspace in backup"))
}

/// Whether an `nfs_state` row references a stage file, as node startup recovery reads it: every
/// live or retained stage, and a pending SMB close with a sealed checkpoint.
pub(crate) fn holds_checkpoint(key: &[u8], value: &[u8]) -> bool {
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
    use super::{DatabaseKind, hold_row, restore, restore_backup};
    use crate::bundle::tests::{identity, insert};
    use crate::tests::fixtures::{built_kinds, named_kind};
    use crate::tests::fixtures::{open_database, open_graphs};
    use aruna::backup::{BackupSources, write_backup};
    use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
    use aruna_core::id::NodeId;
    use aruna_core::keyspaces::{
        BACKEND_INDEX_KEYSPACE, CHECK_QUEUE_KEYSPACE, METADATA_ACTOR_KEYSPACE, NODE_STATE_KEY,
        NODE_STATE_KEYSPACE, S3_BUCKET_KEYSPACE, SHARD_VERIFICATION_KEYSPACE,
        STORAGE_BACKEND_KEYSPACE, STORAGE_CHECK_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
    };
    use aruna_core::metadata::MetadataActor;
    use aruna_core::node::state::{SetDrainOperation, author_series_row, decode_series};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::node_state::PersistedNodeState;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
    use aruna_core::structs::storage::node_info::{NodeInfoDocument, NodeUrls};
    use aruna_core::user::id::UserId;
    use aruna_ops_work::jobs::fence::RaiseFenceOperation;
    use aruna_ops_work::node::info::flows::{RefreshInfoOperation, SeedInfoOperation};
    use aruna_runner::driver::{DriverContext, drive, node_facts};
    use aruna_storage::snapshot::{GIT_KEYSPACE, MAIN_PREFIX, METADATA_PREFIX, SYNC_PREFIX};
    use aruna_storage::storage::worker::FjallStorage;
    use commonstorage::backup::BackupWriter;
    use commonstorage::{Database, KeyspaceOptions, Readable};
    use std::path::Path;
    use ulid::Ulid;

    /// A keyspace of document sync in the node database.
    const SYNC_ROWS: &str = "sync/backup-test";
    /// A keyspace of the metadata graphs in the node database.
    const GRAPH_ROWS: &str = "graph/backup-test";

    struct Source {
        main: Database,
    }

    fn open_source(root: &Path) -> Source {
        let main = open_database(root);
        drop(open_graphs(&main, &root.join("craqle")));
        for (name, value) in [
            ("backup-test", "main"),
            (SYNC_ROWS, "sync"),
            (GRAPH_ROWS, "metadata"),
        ] {
            let keyspace = main.keyspace(name, KeyspaceOptions::default()).unwrap();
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
        Source { main }
    }

    fn backup_bytes(root: &Path, source: &Source) -> Vec<u8> {
        let sources = BackupSources {
            main: source.main.clone(),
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
        let restored = restore_backup(&file, &target, named_kind()).unwrap();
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
            mark.as_ref().map(|bytes| bytes.len()),
            Some(8),
            "the restore time is marked"
        );
        // The same time stays when an operator undrains the node, which deletes the mark.
        let key = std::str::from_utf8(super::RESTORE_TIME_KEY).unwrap();
        assert_eq!(read_value(&main, space, key), mark);
        let key = std::str::from_utf8(super::START_HOLD_KEY).unwrap();
        assert_eq!(read_value(&main, space, key), mark, "the start is held");
        assert_eq!(read_value(&main, SYNC_ROWS, "key").unwrap(), b"sync");
        assert!(!target.join("document-sync").exists() && !target.join("craqle/store").exists());
        let graphs = open_graphs(&main, &target.join("craqle"));
        let graphs = graphs.store_database();
        assert_eq!(read_value(&graphs, GRAPH_ROWS, "key").unwrap(), b"metadata");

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

    // Only a node whose restore says so serves without catching up: at once, or later by its
    // folder. Its compute stays fenced either way.
    #[tokio::test]
    async fn serves_without_wait() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("source");
        let file = dir.path().join("node.backup");
        std::fs::write(&file, backup_bytes(&root, &open_source(&root))).unwrap();
        let file = file.display().to_string();
        let held = |folder: &str| {
            let (space, key) = hold_row();
            let main = open_database(folder);
            let restored = std::str::from_utf8(super::RESTORE_TIME_KEY).unwrap();
            assert!(read_value(&main, space, restored).is_some());
            read_value(&main, space, std::str::from_utf8(&key).unwrap()).is_some()
        };
        for no_wait in [true, false] {
            let target = dir.path().join(format!("restored-{no_wait}"));
            let target = target.display().to_string();
            let run = restore(file.clone(), Some(target.clone()), named_kind(), no_wait);
            run.await.unwrap();
            assert_eq!(held(&target), !no_wait);
            restore(target.clone(), None, named_kind(), true)
                .await
                .unwrap();
            assert!(!held(&target));
        }
        assert!(restore(file, None, named_kind(), true).await.is_err());
    }

    // Another server may have connected a place since the backup, so all servers are asked again,
    // and a storage of before the backup is never switched off for it.
    #[test]
    fn restore_asks_again() {
        use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
        use aruna_core::structs::storage::place::PlaceState;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("source");
        let source = open_source(&root);
        let mut record = GroupStorage {
            backend_id: ulid::Ulid::from_parts(1, 1),
            group_id: ulid::Ulid::from_parts(2, 2),
            name: "lab".to_string(),
            kind: GroupBackendKind::S3,
            public_config: [("bucket".to_string(), "lab".to_string())].into(),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            updated_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            disabled: false,
            cleanup: Default::default(),
        };
        let confirmed = PlaceState {
            waiting: Some(Default::default()),
            ..PlaceState::default()
        };
        record.set_place("", &confirmed);
        for space in [STORAGE_BACKEND_KEYSPACE, BACKEND_INDEX_KEYSPACE] {
            insert(&source.main, space, b"lab", &record.to_bytes().unwrap());
        }
        let file = dir.path().join("node.backup");
        std::fs::write(&file, backup_bytes(&root, &source)).unwrap();
        let target = dir.path().join("restored");
        restore_backup(&file, &target, named_kind()).unwrap();
        let main = open_database(&target);
        for space in [STORAGE_BACKEND_KEYSPACE, BACKEND_INDEX_KEYSPACE] {
            let row = read_value(&main, space, "lab").unwrap();
            let restored = GroupStorage::from_bytes(&row).unwrap();
            let (_, state) = restored.places().remove("").unwrap();
            assert!(state.kept && !state.confirmed());
            assert_eq!(restored.container(), Some("lab"));
        }
    }

    // A restore creates the chosen database, whichever wrote the backup.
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
            assert_eq!(DatabaseKind::detect(&target).unwrap(), Some(kind));
            let main = open_database(&target);
            assert_eq!(read_test_value(&main), b"main");
            assert_eq!(read_value(&main, GRAPH_ROWS, "key").unwrap(), b"metadata");
        }
    }

    // This release would mix the rows of three databases or miss some, so it takes none.
    #[test]
    fn refuses_old_backup() {
        for section in [SYNC_PREFIX, METADATA_PREFIX] {
            let dir = tempfile::tempdir().unwrap();
            let mut writer = BackupWriter::new(Vec::new(), 11).unwrap();
            for name in [MAIN_PREFIX, section] {
                writer.begin_keyspace(&format!("{name}records")).unwrap();
                writer.entry(b"key", b"row").unwrap();
                writer.end_keyspace().unwrap();
            }
            let file = dir.path().join("old.backup");
            std::fs::write(&file, writer.finish().unwrap().0).unwrap();
            let target = dir.path().join("restored");
            let refused = restore_backup(&file, &target, named_kind()).err().unwrap();
            assert!(
                refused.to_string().contains("with that release"),
                "{refused}"
            );
            assert!(!target.exists() && !staging_left(dir.path()));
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
            restore_backup(&file, &target, named_kind()).unwrap();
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

    /// What a start of the node writes about itself, and what its first heartbeat then publishes.
    async fn start_info(context: &DriverContext, node_id: NodeId, realm_id: RealmId) {
        let (api, s3) = (None, None);
        let (urls, facts) = (NodeUrls { api, s3 }, node_facts(context));
        let seed = SeedInfoOperation::new(realm_id, node_id, urls, facts.clone(), false);
        drive(seed, context).await.unwrap();
        let refresh = RefreshInfoOperation::new(realm_id, node_id, 1, None, facts);
        drive(refresh, context).await.unwrap();
    }

    /// The node info documents that wait in the outbox of `main`, the newest one last.
    fn queued_infos(main: &Database) -> Vec<NodeInfoDocument> {
        let outbox = main.keyspace(SYNC_OUTBOX_KEYSPACE, KeyspaceOptions::default());
        let rows = main.snapshot().iter(outbox.unwrap());
        let mut infos: Vec<_> = rows
            .filter_map(|row| {
                let record = postcard::from_bytes::<DocumentOutboxRecord>(&row.value().unwrap());
                let record = record.unwrap();
                match record.event {
                    DocumentOutboxEvent::Upsert { bytes, .. }
                        if matches!(record.target, DocumentTarget::NodeInfo { .. }) =>
                    {
                        Some(NodeInfoDocument::from_bytes(&bytes).unwrap())
                    }
                    _ => None,
                }
            })
            .collect();
        infos.sort_by_key(|info| info.epoch.publisher_generation);
        infos
    }

    // Peers may hold a later announcement than the backup and send jobs here until a newer one.
    #[tokio::test]
    async fn restore_raises_announcement() {
        let state: PersistedNodeState = postcard::from_bytes(&identity()).unwrap();
        let node_id = iroh::SecretKey::from_bytes(&state.net_secret_key).public();
        let realm_id = state.realm_id;
        for draining in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("source");
            let main = open_source(&root).main;
            let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
            config.seed_default_placement();
            config.ensure_node(node_id, RealmNodeKind::Server);
            let actor = Actor {
                node_id,
                user_id: UserId::nil(realm_id),
                realm_id,
            };
            let target = DocumentTarget::RealmConfig { realm_id };
            for (space, key, value) in [
                (NODE_STATE_KEYSPACE, NODE_STATE_KEY.to_vec(), identity()),
                (
                    target.storage_keyspace(),
                    target.storage_key().to_vec(),
                    config.to_bytes(&actor).unwrap(),
                ),
            ] {
                let rows = main.keyspace(space, KeyspaceOptions::default()).unwrap();
                rows.insert(key, value).unwrap();
            }
            drop(main);
            let open = |folder: &Path| FjallStorage::open_test(folder.to_str().unwrap()).unwrap();
            let context = DriverContext::storage_and_tasks(open(&root));
            for drain in [!draining, draining] {
                let drain = SetDrainOperation::new(drain);
                drive(drain, &context).await.unwrap();
                start_info(&context, node_id, realm_id).await;
            }
            let main = context.storage_handle.database().unwrap();
            let mut peer = queued_infos(&main).pop().unwrap();
            assert_eq!(peer.epoch.publisher_generation, 2);
            assert_eq!(peer.compute_draining, draining);
            peer.epoch.publisher_generation = 3;
            // What waits for another document stays in the outbox.
            let outbox = main.keyspace(SYNC_OUTBOX_KEYSPACE, KeyspaceOptions::default());
            let outbox = outbox.unwrap();
            let queued = main.snapshot().iter(&outbox).next().unwrap();
            let mut other: DocumentOutboxRecord =
                postcard::from_bytes(&queued.value().unwrap()).unwrap();
            other.target = DocumentTarget::WatchInterest { realm_id, node_id };
            let other = postcard::to_allocvec(&other).unwrap();
            outbox.insert("other", other).unwrap();

            let file = dir.path().join("node.backup");
            std::fs::write(&file, backup_bytes(&root, &Source { main })).unwrap();
            let mut last = peer;
            for name in ["first", "second"] {
                let target = dir.path().join(name);
                restore_backup(&file, &target, named_kind()).unwrap();
                let context = DriverContext::storage_and_tasks(open(&target));
                let fence = RaiseFenceOperation::new(node_id, realm_id);
                drive(fence, &context).await.unwrap();
                start_info(&context, node_id, realm_id).await;
                let main = context.storage_handle.database().unwrap();
                assert!(read_value(&main, SYNC_OUTBOX_KEYSPACE, "other").is_some());
                let mut queued = queued_infos(&main);
                let takes_jobs = queued.iter().any(|info| !info.compute_draining);
                assert!(!takes_jobs, "{name}, draining {draining}: an old one waits");
                let published = queued.pop().unwrap();
                assert!(published.supersedes(&last), "{name}, draining {draining}");
                assert_eq!(published.demand.epoch, published.epoch);
                assert_eq!(published.reservation.epoch, published.epoch);
                last = published;
            }
        }
    }

    // The others may have changed a shard since the backup, so none counts as compared.
    #[test]
    fn restore_compares_again() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("source");
        let source = open_source(&root);
        let compared = (source.main)
            .keyspace(SHARD_VERIFICATION_KEYSPACE, KeyspaceOptions::default())
            .unwrap();
        compared.insert("shard", b"").unwrap();
        let file = dir.path().join("node.backup");
        std::fs::write(&file, backup_bytes(&root, &source)).unwrap();
        let target = dir.path().join("restored");
        restore_backup(&file, &target, named_kind()).unwrap();

        let main = open_database(&target);
        assert_eq!(
            read_value(&main, SHARD_VERIFICATION_KEYSPACE, "shard"),
            None
        );
    }

    // Peers may hold later numbers of this node than its backup, so it counts in a new series.
    #[test]
    fn restore_starts_series() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("source");
        let source = open_source(&root);
        let own = MetadataActor {
            document_id: Ulid::from_parts(1, 1),
            actor: [4; 32],
            counter: 9,
            last_event_id: Ulid::from_parts(2, 1),
            rejected: vec![([5; 32], 3)],
        };
        let rows = (source.main)
            .keyspace(METADATA_ACTOR_KEYSPACE, KeyspaceOptions::default())
            .unwrap();
        rows.insert("own", postcard::to_allocvec(&own).unwrap())
            .unwrap();
        let file = dir.path().join("node.backup");
        std::fs::write(&file, backup_bytes(&root, &source)).unwrap();
        let target = dir.path().join("restored");
        restore_backup(&file, &target, named_kind()).unwrap();

        let main = open_database(&target);
        let (space, key) = author_series_row();
        let series = read_value(&main, space, std::str::from_utf8(&key).unwrap());
        let series = decode_series(series.as_deref()).unwrap();
        assert_ne!(series, 0);
        let restored = read_value(&main, METADATA_ACTOR_KEYSPACE, "own").unwrap();
        let actor = irokle::ActorId::from_bytes(own.actor).in_series(series);
        let expected = MetadataActor {
            actor: *actor.as_bytes(),
            counter: 0,
            ..own
        };
        assert_eq!(
            postcard::from_bytes::<MetadataActor>(&restored).unwrap(),
            expected
        );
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
        let refused = restore_backup(&file, &target, named_kind())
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
        use super::{BackupError, backup_file};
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
        let taken = matches!(&result, Err(BackupError::Io(error))
            if error.kind() == std::io::ErrorKind::AlreadyExists);
        assert!(taken, "{result:?}");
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
        let raced = dir.path().join("raced");
        let staging = super::Staging::begin(&raced, super::STAGING_PREFIX).unwrap();
        std::fs::create_dir(&raced).unwrap();
        assert!(staging.publish().is_err());
        assert!(raced.is_dir() && !staging_left(dir.path()));

        let source_root = dir.path().join("source");
        let bytes = backup_bytes(&source_root, &open_source(&source_root));
        let file = dir.path().join("node.backup");
        std::fs::write(&file, bytes).unwrap();
        let target = dir.path().join("restored");
        std::fs::create_dir(dir.path().join("restored.partial")).unwrap();
        restore_backup(&file, &target, named_kind()).unwrap();
        let mode = std::fs::metadata(&target).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
    }

    // A directory entry carries no bytes; one with a value is refused before it is buffered.
    #[test]
    fn git_directory_empty() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = BackupWriter::new(Vec::new(), 11).unwrap();
        writer.begin_keyspace(GIT_KEYSPACE).unwrap();
        writer.entry(b"one.git/", b"unexpected").unwrap();
        writer.end_keyspace().unwrap();
        let file = dir.path().join("dir.backup");
        std::fs::write(&file, writer.finish().unwrap().0).unwrap();
        let restored = restore_backup(&file, &dir.path().join("restored"), named_kind());
        assert!(restored.is_err());
        assert!(!staging_left(dir.path()));
    }

    #[test]
    fn rejects_unsafe_paths() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = BackupWriter::new(Vec::new(), 1).unwrap();
        writer.begin_keyspace(GIT_KEYSPACE).unwrap();
        writer.entry(b"../escaped", b"data").unwrap();
        writer.end_keyspace().unwrap();
        let file = dir.path().join("crafted.backup");
        std::fs::write(&file, writer.finish().unwrap().0).unwrap();

        let target = dir.path().join("restored");
        assert!(restore_backup(&file, &target, named_kind()).is_err());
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
        assert!(restore_backup(&file, &target, named_kind()).is_err());
        assert!(!target.exists());
        assert!(!staging_left(dir.path()), "no staging directory is left");
    }
}
