//! Brings the document sync rows and the metadata graphs that an earlier release kept in databases
//! of their own into the database of a stopped node. A stop at any point leaves the old databases
//! usable or the node database complete, and another run finishes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::{create_graphs, create_sync};
use crate::bundle::node_id;
use crate::copy::KeyspaceCopy;
use crate::error::CliError;
use crate::repair::cursor_repair::applied_dots;
use crate::repair::node_layout::{open_stopped, refuse_newer, stored_layout};
use crate::storage::unix_now;
use aruna_core::document_apply::cursor::AppliedCursor;
use aruna_core::keyspaces::{
    APPLIED_OPS_KEYSPACE, APPLIED_SYNC_KEYSPACE, CRAQLE_GRAPHS_KEYSPACE, GRAPH_SPACE_PREFIX,
    MATERIALIZATION_JOB_KEYSPACE, MATERIALIZATION_STATUS_KEYSPACE, METADATA_ACTOR_KEYSPACE,
    NODE_STATE_KEYSPACE, PENDING_PROJECTION_KEYSPACE, PRUNE_JOB_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
    SYNC_SPACE_PREFIX,
};
use aruna_core::metadata::{MaterializationState, MaterializationStatusRecord, MetadataActor};
use aruna_core::structs::identity::node_layout::{StoreMerge, merge_row};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use blake3::Hasher;
use commonstorage::backup::{BackupError, RowWriter};
use commonstorage::migrate::KeyspaceRows;
use commonstorage::{Database, DatabaseKind, Durability, KeyspaceOptions, OpenOptions, Readable};
use craqle::GraphId;
use irokle::storage::StoragePressure;
use irokle::{DatabaseStorage, Storage, TopicId};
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
    /// Documents that count as built, and those without a graph.
    documents: u64,
    documents_missing: u64,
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

