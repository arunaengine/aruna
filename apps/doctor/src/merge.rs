//! Brings the old document sync and metadata databases of a stopped node into its own. A stop
//! leaves them usable or the node database complete, and another run finishes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::{create_graphs, create_sync};
use crate::bundle::node_id;
use crate::copy::KeyspaceCopy;
use crate::error::CliError;
use crate::repair::cursor_repair::applied_dots;
use crate::repair::node_layout::{open_stopped, refuse_newer, stored_layout};
use crate::repair::topic_rows::PUBLISHED_KEYSPACE;
use crate::storage::unix_now;
use aruna_core::document_apply::cursor::{AppliedCursor, OwnMark};
use aruna_core::keyspaces::{
    APPLIED_OPS_KEYSPACE, APPLIED_SYNC_KEYSPACE, GRAPH_SPACE_PREFIX, MATERIALIZATION_JOB_KEYSPACE,
    MATERIALIZATION_STATUS_KEYSPACE, METADATA_ACTOR_KEYSPACE, NODE_STATE_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE, PRUNE_JOB_KEYSPACE, RETIRED_KEYSPACES, SYNC_OUTBOX_KEYSPACE,
    SYNC_SPACE_PREFIX,
};
use aruna_core::metadata::{MaterializationState, MaterializationStatusRecord, MetadataActor};
use aruna_core::node::state::{author_series_row, decode_series};
use aruna_core::structs::identity::node_layout::{StoreMerge, merge_row};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use blake3::Hasher;
use commonstorage::backup::{BackupError, RowWriter};
use commonstorage::migrate::KeyspaceRows;
use commonstorage::{Database, DatabaseKind, Durability, KeyspaceOptions, OpenOptions, Readable};
use craqle::GraphId;
use irokle::storage::StoragePressure;
use irokle::{DatabaseStorage, PeerId, Storage, TopicId, actor_id_for};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The keys of the document sync cursors begin with this; the topic id follows.
const CURSOR_PREFIX: &[u8] = b"topic-cursor/";
/// The queues of work a node may have left open.
const OPEN_WORK: [&str; 5] = [
    SYNC_OUTBOX_KEYSPACE,
    APPLIED_SYNC_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE,
    MATERIALIZATION_JOB_KEYSPACE,
    PRUNE_JOB_KEYSPACE,
];

/// One `merge-databases` invocation.
#[derive(Clone, Debug)]
pub struct MergeRequest {
    pub database_path: PathBuf,
    /// Metadata folder; defaults to `<database_path>/craqle`.
    pub craqle_path: Option<PathBuf>,
    /// Document sync database; defaults to `<database_path>/document-sync`.
    pub sync_path: Option<PathBuf>,
}

/// What a finished merge did. Each count and hash was read back from the node database.
#[derive(Debug, Serialize)]
pub struct MergeOutput {
    database_path: String,
    stores: Vec<MergedStore>,
    checks: MergeChecks,
}

#[derive(Debug, Serialize)]
struct MergedStore {
    store: &'static str,
    from: String,
    moved_to: String,
    keyspaces: Vec<KeyspaceCopy>,
}

/// How the rows of the three databases fit together. Work that was open stays open.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
struct MergeChecks {
    /// Document sync cursors, and those whose topic has events the node did not apply yet.
    cursors: u64,
    cursors_behind: u64,
    /// Cursors of a topic the sync rows do not have in this form. The node reads it again.
    cursors_unknown: u64,
    /// Documents this node edits, and those whose graph holds later edits than the node knows.
    actors: u64,
    actors_behind: u64,
    /// Those whose graph cannot be read, so that nobody knows whether they are behind.
    actors_unreadable: u64,
    /// Documents that count as built, those without a graph, and those whose graph cannot be read.
    documents: u64,
    documents_missing: u64,
    documents_unreadable: u64,
    open_work: BTreeMap<&'static str, u64>,
}

pub async fn merge_databases(request: MergeRequest) -> Result<(), CliError> {
    let merge = move || merge_node(&request, free_space);
    let output = tokio::task::spawn_blocking(merge).await??;
    println!("{}", serde_json::to_string_pretty(&output)?);
    if output.stores.is_empty() {
        println!("The node has one database already. Nothing was changed.");
        return Ok(());
    }
    println!("The node database holds every row, which was compared with its source. Next steps:");
    println!("1. Remove the setting DOCUMENT_SYNC_STORAGE_PATH if it is set.");
    println!("2. Start the node with this release.");
    println!(
        "3. Never start an earlier release on this node again: it would find neither database. \
         Delete the moved folders once the node runs well. They hold the node's data."
    );
    Ok(())
}

/// A database of an earlier release, open and so locked until its rows are merged.
struct OldStore {
    store: &'static str,
    /// What its keyspaces in the node database begin with.
    prefix: &'static str,
    folder: PathBuf,
    source: Database,
    rows: Vec<KeyspaceRows>,
    bytes: u64,
}

fn merge_node(
    request: &MergeRequest,
    free: impl Fn(&Path) -> Result<u64, BackupError>,
) -> Result<MergeOutput, BackupError> {
    let root = &request.database_path;
    let main = open_stopped(root, OpenOptions::new())?;
    refuse_newer(stored_layout(&main)?)?;
    node_id(&main)?;
    refuse_retired(&main)?;
    let stores = open_old(request, &main)?;
    let mut waiting = Vec::new();
    for store in &stores {
        if needs_copy(&main, store)? {
            waiting.push(store);
        }
    }
    step("opened");
    let main = match waiting.is_empty() {
        true => main,
        false => copy_waiting(root, main, &waiting, free)?,
    };
    let checks = check_state(&main)?;
    refuse_foreign(&checks, &waiting)?;
    // From this commit on the node database is the complete one.
    let mut done = main.batch().durability(Durability::SyncAll);
    let states = main.keyspace(NODE_STATE_KEYSPACE, KeyspaceOptions::default())?;
    for store in &waiting {
        done.insert(
            &states,
            merge_row(store.prefix),
            state_bytes(StoreMerge::Done(digest(&store.rows)))?,
        );
    }
    done.commit()?;
    step("switched");
    drop(waiting);
    let mut merged = Vec::new();
    for store in stores {
        let OldStore {
            store,
            folder,
            source,
            rows,
            ..
        } = store;
        // Windows moves no folder with open files.
        drop(source);
        let moved_to = move_aside(&folder)?;
        step("moved");
        merged.push(MergedStore {
            store,
            from: folder.display().to_string(),
            moved_to: moved_to.display().to_string(),
            keyspaces: rows.into_iter().map(KeyspaceCopy::from).collect(),
        });
    }
    Ok(MergeOutput {
        database_path: root.display().to_string(),
        stores: merged,
        checks,
    })
}

/// Refuses rows of a release whose three databases `migrate` takes together. A merge alone would
/// leave a node that neither release reads.
fn refuse_retired(main: &Database) -> Result<(), BackupError> {
    for name in RETIRED_KEYSPACES {
        if holds_rows(main, name)? {
            return Err(refused(format!(
                "the rows in {name} are of an earlier release. Use `aruna-doctor migrate`, which \
                 brings all three databases into a new folder; nothing was changed"
            )));
        }
    }
    Ok(())
}

/// Opens the databases an earlier release left, only for reads, and hashes their rows.
fn open_old(request: &MergeRequest, main: &Database) -> Result<Vec<OldStore>, BackupError> {
    let root = &request.database_path;
    let craqle = request.craqle_path.clone();
    let craqle = craqle.unwrap_or_else(|| root.join("craqle")).join("store");
    let sync = request.sync_path.clone();
    let sync = sync.unwrap_or_else(|| root.join("document-sync"));
    let mut stores = Vec::new();
    for (store, prefix, folder) in [
        ("document-sync", SYNC_SPACE_PREFIX, sync),
        ("craqle", GRAPH_SPACE_PREFIX, craqle),
    ] {
        if DatabaseKind::detect(&folder)?.is_none() {
            if stored_merge(main, prefix)? == Some(StoreMerge::Begun) {
                return Err(refused(format!(
                    "an earlier run began to merge the {store} database, but {} holds none now; \
                     name its folder or put it back",
                    folder.display()
                )));
            }
            continue;
        }
        let source = open_stopped(&folder, OpenOptions::new().read_only(true))?;
        let (rows, bytes) = hash_rows(&source, "")?;
        stores.push(OldStore {
            store,
            prefix,
            folder,
            source,
            rows,
            bytes,
        });
    }
    Ok(stores)
}

/// Whether the rows of `store` still have to be copied. Rows of the node database that did not
/// come from it are never replaced.
fn needs_copy(main: &Database, store: &OldStore) -> Result<bool, BackupError> {
    let merged = stored_merge(main, store.prefix)?;
    let refusal = match merged {
        Some(StoreMerge::Begun) => return Ok(true),
        Some(StoreMerge::Done(hash)) if hash == digest(&store.rows) => return Ok(false),
        // The earlier release ran again in between, and this one did not.
        Some(StoreMerge::Done(hash)) if hash == digest(&hash_rows(main, store.prefix)?.0) => {
            return Ok(true);
        }
        Some(StoreMerge::Done(_)) => "was merged before, and both changed since",
        None if !holds_rows(main, store.prefix)? => return Ok(true),
        None => "is no part of this node, whose own database holds such rows already",
    };
    Err(refused(format!(
        "the database in {} {refusal}",
        store.folder.display()
    )))
}

/// Copies the `waiting` stores and compares every row after the node database was opened again.
fn copy_waiting(
    root: &Path,
    main: Database,
    waiting: &[&OldStore],
    free: impl Fn(&Path) -> Result<u64, BackupError>,
) -> Result<Database, BackupError> {
    // The rows once at their place and once more in logs and compactions.
    let mut needed = 0;
    for store in waiting {
        needed += store.bytes + store.source.disk_bytes()?;
    }
    let available = free(root)?;
    if available < needed {
        return Err(refused(format!(
            "the merge needs about {needed} bytes of free space in {}, which has {available}; \
             nothing was changed",
            root.display()
        )));
    }
    println!(
        "Merging about {needed} bytes into {}. If this run is stopped, run it again.",
        root.display()
    );
    let states = main.keyspace(NODE_STATE_KEYSPACE, KeyspaceOptions::default())?;
    let mut begun = main.batch().durability(Durability::SyncAll);
    for store in waiting {
        begun.insert(
            &states,
            merge_row(store.prefix),
            state_bytes(StoreMerge::Begun)?,
        );
    }
    begun.commit()?;
    drop(states);
    step("begun");
    let mut sequence = main.sequence()?;
    for store in waiting {
        sequence = sequence.max(store.source.sequence()?);
        // Rows of a stopped run, and the marker rows of a first open, are none of the source.
        clear_rows(&main, store.prefix)?;
        match store.prefix {
            SYNC_SPACE_PREFIX => create_sync(&main)?,
            _ => create_graphs(&main)?,
        }
        clear_rows(&main, store.prefix)?;
    }
    step("cleared");
    // The rows are written without the bookkeeping of transactions.
    drop(main);
    let main = open_stopped(root, OpenOptions::new().transactions(false))?;
    // Rows may hold numbers of the database they come from. The first copied row keeps it.
    main.raise_sequence(sequence)?;
    for store in waiting {
        copy_store(store, &main)?;
        step("copied");
    }
    main.sync(Durability::SyncAll)?;
    drop(main);
    step("synced");
    let main = open_stopped(root, OpenOptions::new())?;
    for store in waiting {
        if digest(&hash_rows(&main, store.prefix)?.0) != digest(&store.rows) {
            return Err(refused(format!(
                "the copy of {} differs from it. The old databases are unchanged; run the command \
                 again",
                store.folder.display()
            )));
        }
    }
    step("compared");
    Ok(main)
}

fn copy_store(store: &OldStore, main: &Database) -> Result<(), BackupError> {
    let snapshot = store.source.snapshot();
    for name in store.source.keyspace_names()? {
        let from = store.source.keyspace(&name, KeyspaceOptions::default())?;
        let to = main.keyspace(
            &format!("{}{name}", store.prefix),
            KeyspaceOptions::default(),
        )?;
        let mut writer = RowWriter::new(main, to);
        for row in snapshot.iter(&from) {
            let (key, value) = row.into_inner()?;
            writer.insert(key, value)?;
        }
        writer.finish()?;
    }
    Ok(())
}

fn clear_rows(main: &Database, prefix: &str) -> Result<(), BackupError> {
    for name in main.keyspace_names()? {
        if name.starts_with(prefix) {
            main.keyspace(&name, KeyspaceOptions::default())?.clear()?;
        }
    }
    Ok(())
}

fn holds_rows(main: &Database, prefix: &str) -> Result<bool, BackupError> {
    for name in main.keyspace_names()? {
        let holds = |name| -> Result<bool, BackupError> {
            Ok(!main
                .keyspace(name, KeyspaceOptions::default())?
                .is_empty()?)
        };
        if name.starts_with(prefix) && holds(&name)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Counts and hashes the rows of every keyspace that begins with `prefix`, named without it, and
/// adds up their bytes.
fn hash_rows(database: &Database, prefix: &str) -> Result<(Vec<KeyspaceRows>, u64), BackupError> {
    let (snapshot, mut bytes) = (database.snapshot(), 0);
    let mut keyspaces = Vec::new();
    for name in database.keyspace_names()? {
        let Some(short) = name.strip_prefix(prefix) else {
            continue;
        };
        let stored = database.keyspace(&name, KeyspaceOptions::default())?;
        let (mut rows, mut hasher) = (0, Hasher::new());
        for row in snapshot.iter(&stored) {
            let (key, value) = row.into_inner()?;
            // The lengths tell `ab` with `c` from `a` with `bc`.
            for part in [&key, &value] {
                hasher.update(&(part.len() as u64).to_be_bytes());
                hasher.update(part);
                bytes += part.len() as u64;
            }
            rows += 1;
        }
        let hash = *hasher.finalize().as_bytes();
        let name = short.to_string();
        keyspaces.push(KeyspaceRows { name, rows, hash });
    }
    Ok((keyspaces, bytes))
}

/// One hash over all rows. Keyspaces without rows do not count, since a release may add some.
fn digest(keyspaces: &[KeyspaceRows]) -> [u8; 32] {
    let mut hasher = Hasher::new();
    for keyspace in keyspaces.iter().filter(|keyspace| keyspace.rows > 0) {
        hasher.update(&(keyspace.name.len() as u64).to_be_bytes());
        hasher.update(keyspace.name.as_bytes());
        hasher.update(&keyspace.rows.to_be_bytes());
        hasher.update(&keyspace.hash);
    }
    *hasher.finalize().as_bytes()
}

fn stored_merge(main: &Database, prefix: &str) -> Result<Option<StoreMerge>, BackupError> {
    let Some(states) = main.existing_keyspace(NODE_STATE_KEYSPACE)? else {
        return Ok(None);
    };
    states
        .get(merge_row(prefix))?
        .map(|row| decode(NODE_STATE_KEYSPACE, &row))
        .transpose()
}

fn state_bytes(state: StoreMerge) -> Result<Vec<u8>, BackupError> {
    Ok(postcard::to_allocvec(&state).map_err(std::io::Error::other)?)
}

/// Compares the cursors, clocks and documents of the node with its sync rows and graphs, and
/// counts the work that is still open.
fn check_state(main: &Database) -> Result<MergeChecks, BackupError> {
    let mut checks = MergeChecks::default();
    let pressure = StoragePressure::default();
    let sync = DatabaseStorage::open_shared(
        main.clone(),
        SYNC_SPACE_PREFIX,
        Durability::Buffer,
        pressure,
    )
    .map_err(std::io::Error::other)?;
    let own = PeerId::from_bytes(node_id(main)?);
    let (space, key) = author_series_row();
    let states = main.existing_keyspace(space)?;
    let series = states.map(|states| states.get(&key)).transpose()?.flatten();
    let series = decode_series(series.as_deref()).map_err(std::io::Error::other)?;
    let marks = main.existing_keyspace(&format!("{SYNC_SPACE_PREFIX}{PUBLISHED_KEYSPACE}"))?;
    each_row(main, APPLIED_OPS_KEYSPACE, |key, value| {
        let topic = key.strip_prefix(CURSOR_PREFIX);
        let Some(topic) = topic.and_then(|topic| <[u8; 32]>::try_from(topic).ok()) else {
            return Ok(());
        };
        let mut cursor: AppliedCursor = decode(APPLIED_OPS_KEYSPACE, value)?;
        let mark = marks.as_ref().map(|marks| marks.get(topic)).transpose()?;
        let topic = TopicId::from_bytes(topic);
        // The mark of a topic, not its cursor, holds the own events that applied.
        if let Some(mark) = mark.flatten().and_then(|row| OwnMark::read(&row)) {
            let own = actor_id_for(topic, own).in_series(series);
            cursor.clock.observe(own, mark.applied);
        }
        let view = sync.topic_view(&topic, None);
        checks.cursors += 1;
        match view.map_err(std::io::Error::other)? {
            Some(view) if view.state.genesis == cursor.lineage => {
                let behind = |(actor, seq): (_, &u64)| *seq > cursor.clock.get(actor);
                checks.cursors_behind += u64::from(view.clock.iter().any(behind));
            }
            _ => checks.cursors_unknown += 1,
        }
        Ok(())
    })?;
    let clock = |document_id| {
        let graph = GraphId::new(&MetadataRegistryRecord::graph_iri_for(document_id));
        applied_dots(main, &graph)
            .inspect_err(|error| println!("The graph {graph} cannot be read: {error}"))
    };
    each_row(main, METADATA_ACTOR_KEYSPACE, |_, value| {
        let own: MetadataActor = decode(METADATA_ACTOR_KEYSPACE, value)?;
        checks.actors += 1;
        let Ok(applied) = clock(own.document_id) else {
            checks.actors_unreadable += 1;
            return Ok(());
        };
        let applied = applied.and_then(|clock| {
            let actor = craqle::ActorId::from_bytes(own.actor);
            clock.0.get(&actor).copied()
        });
        checks.actors_behind += u64::from(applied.is_some_and(|applied| applied > own.counter));
        Ok(())
    })?;
    each_row(main, MATERIALIZATION_STATUS_KEYSPACE, |_, value| {
        let status: MaterializationStatusRecord = decode(MATERIALIZATION_STATUS_KEYSPACE, value)?;
        if status.state == MaterializationState::Materialized {
            let applied = clock(status.document_id);
            checks.documents += 1;
            checks.documents_missing += u64::from(matches!(applied, Ok(None)));
            checks.documents_unreadable += u64::from(applied.is_err());
        }
        Ok(())
    })?;
    for space in OPEN_WORK {
        let mut waiting = 0;
        each_row(main, space, |_, _| {
            waiting += 1;
            Ok(())
        })?;
        checks.open_work.insert(space, waiting);
    }
    Ok(checks)
}

/// Refuses a database that knows nothing this node refers to: it belongs to another one.
fn refuse_foreign(checks: &MergeChecks, waiting: &[&OldStore]) -> Result<(), BackupError> {
    for store in waiting {
        let (known, unknown) = match store.prefix {
            SYNC_SPACE_PREFIX => (checks.cursors, checks.cursors_unknown),
            _ => {
                let unknown = checks.documents_missing + checks.documents_unreadable;
                (checks.documents, unknown)
            }
        };
        if known > 0 && known == unknown {
            return Err(refused(format!(
                "the database in {} holds nothing readable of the {known} entries this node refers \
                 to, so it belongs to another node, time or release. The old databases are \
                 unchanged",
                store.folder.display()
            )));
        }
    }
    Ok(())
}

fn each_row(
    main: &Database,
    space: &str,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<(), BackupError>,
) -> Result<(), BackupError> {
    let Some(rows) = main.existing_keyspace(space)? else {
        return Ok(());
    };
    for row in main.snapshot().iter(&rows) {
        let (key, value) = row.into_inner()?;
        visit(&key, &value)?;
    }
    Ok(())
}

fn decode<T: DeserializeOwned>(space: &str, bytes: &[u8]) -> Result<T, BackupError> {
    postcard::from_bytes(bytes).map_err(|error| refused(format!("a row of {space}: {error}")))
}

/// Moves a merged folder to a name beside it that no release looks for.
fn move_aside(folder: &Path) -> Result<PathBuf, BackupError> {
    let name = folder.file_name().unwrap_or_default().to_string_lossy();
    let named = |suffix: String| folder.with_file_name(format!("{name}.merged-{suffix}"));
    let now = unix_now()?;
    let mut target = named(now.to_string());
    let mut again = 1;
    while target.symlink_metadata().is_ok() {
        again += 1;
        target = named(format!("{now}-{again}"));
    }
    std::fs::rename(folder, &target)?;
    // Windows cannot open a folder to sync it, and needs no sync.
    #[cfg(unix)]
    if let Some(parent) = folder
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::File::open(parent)?.sync_all()?;
    }
    Ok(target)
}

/// The free space of the file system that holds `folder`, as Irokle measures it for its writes.
pub(crate) fn free_space(folder: &Path) -> Result<u64, BackupError> {
    let scratch = tempfile::tempdir_in(folder)?;
    let database = Database::open(DatabaseKind::Fjall, scratch.path(), OpenOptions::new())?;
    let pressure = StoragePressure::default();
    let measured = DatabaseStorage::open_shared(database, "", Durability::Buffer, pressure)
        .and_then(|storage| storage.storage_usage())
        .map_err(std::io::Error::other)?;
    Ok(measured.filesystem_available)
}

pub(crate) fn refused(message: String) -> BackupError {
    std::io::Error::other(message).into()
}

/// A point where a test may stop the run.
fn step(_name: &'static str) {
    #[cfg(test)]
    tests::AT_STEP.with_borrow_mut(|hook| {
        if let Some(hook) = hook {
            hook(_name);
        }
    });
}

#[cfg(test)]
#[path = "peer_tests.rs"]
pub(crate) mod peer_tests;
#[cfg(test)]
#[path = "merge_tests.rs"]
pub(crate) mod tests;
