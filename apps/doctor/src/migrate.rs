//! Brings a stopped node of release 3.0.0-alpha.159, 3.0.0-alpha.231 or 3.0.0-alpha.232 into a new
//! folder, which appears once each of its rows was compared. The old folder stays as it is.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::open_target;
use crate::bundle::check_target_path;
use crate::error::CliError;
use crate::repair::node_layout::{open_stopped, refuse_newer, stored_layout};
use crate::storage::{STAGING_PREFIX, ensure_target_path};
use admin_events::OpenChange;
use aruna_core::keyspaces::{GRAPH_SPACE_PREFIX, IMPORT_INTENT_KEYSPACE, NODE_STATE_KEYSPACE};
use aruna_core::structs::identity::node_layout::{MIGRATION_ROW, SOURCE_ROW};
use commonstorage::backup::BackupError;
use commonstorage::staging::Staging;
use commonstorage::{Database, DatabaseKind, Durability, KeyspaceOptions, OpenOptions};
use compare::{OpenShards, read_shards};
use irokle::DatabaseStorage;
use irokle::storage::StoragePressure;
use kinds::{Entry, Kind, graph_entry, node_entry};
use release::{Release, TAKEN};
use rows::{Fate, NewRows, OldFolders, OldNode, RowCount, Run, Written, count_written};
use serde::Serialize;
use std::path::{Path, PathBuf};

mod admin_events;
mod announce;
pub mod check;
pub mod compare;
pub mod decide;
mod documents;
mod earlier_rows;
mod events;
pub mod export;
mod first;
mod forms;
mod graphs;
#[cfg(test)]
mod holder_tests;
mod join;
mod kinds;
mod later_rows;
mod old_copy;
#[cfg(test)]
mod peer_tests;
mod postings;
#[cfg(test)]
mod realm_tests;
mod registers;
pub mod release;
mod rows;
mod sync_store;
pub mod take;

/// The storage layout that the first steps leave.
const PREPARED_LAYOUT: u32 = 3;
/// Block cache of the old database; the 32 MiB default rereads a large index block for each link.
const OLD_CACHE: u64 = 1 << 30;

/// One `migrate` invocation.
#[derive(Clone, Debug)]
pub struct MigrateRequest {
    pub from: PathBuf,
    /// The new folder. A dry run needs none.
    pub to: Option<PathBuf>,
    /// The database of the new folder.
    pub database: DatabaseKind,
    /// Metadata folder; defaults to `<from>/craqle`.
    pub craqle_path: Option<PathBuf>,
    /// Document sync database; defaults to `<from>/document-sync`.
    pub sync_path: Option<PathBuf>,
    /// The list that `compare` wrote of the shards whose holders differ.
    pub open_shards: Option<PathBuf>,
    /// Leaves attempts on outside executors behind, whose jobs do not exist any more afterwards.
    pub abandon_attempts: bool,
    pub dry_run: bool,
}

/// What a run did, or what it would do.
#[derive(Debug, Serialize)]
pub struct MigrateOutput {
    from: String,
    /// The new folder, unless nothing was written.
    to: Option<String>,
    node: String,
    /// What the first steps changed in the copy of the old node, unless an earlier run had done it.
    first: Option<first::MigrateOutput>,
    keyspaces: Vec<RowCount>,
    /// The rows of the new node, which a dry run only counts.
    written: Vec<Written>,
    /// Folders with local files that the operator has to move.
    content: Vec<String>,
    /// Changes of rights, groups, users and settings that did not reach every node.
    open_changes: Vec<OpenChange>,
    /// What the operator has to know, such as changes that are not taken along.
    notes: Vec<String>,
    /// Why the node cannot be migrated, or nothing.
    problems: Vec<String>,
}

/// Migrates a node of the release `named`, or of the one that its data shows.
pub async fn migrate_node(request: MigrateRequest, named: Option<Release>) -> Result<(), CliError> {
    let migrate = move || migrate_from(&request, named, free_space);
    let output = tokio::task::spawn_blocking(migrate).await??;
    println!("{}", serde_json::to_string_pretty(&output)?);
    if !output.problems.is_empty() {
        let problems = output.problems.join("\n- ");
        let message = format!(
            "this node cannot be migrated, and nothing was written. {TAKEN} What stands in the \
             way:\n- {problems}"
        );
        return Err(refused(message).into());
    }
    let Some(to) = &output.to else {
        println!("Every row was read and can be migrated. Nothing was written.");
        return Ok(());
    };
    println!(
        "The new folder holds every row, which was compared. The node does not start on it before \
         its realm has decided over rights, users and settings. Next steps:"
    );
    println!(
        "1. Keep the node stopped. Move {from} aside and move {to} to {from}, since stored paths \
         of local files begin with that folder.",
        from = output.from
    );
    if !output.content.is_empty() {
        println!(
            "2. Move these folders with local files from the old folder into the new one: {}.",
            output.content.join(", ")
        );
    }
    Ok(())
}

fn migrate_from(
    request: &MigrateRequest,
    named: Option<Release>,
    free: impl Fn(&Path) -> Result<u64, BackupError>,
) -> Result<MigrateOutput, BackupError> {
    let from = &request.from;
    let craqle = (request.craqle_path.clone()).unwrap_or_else(|| from.join("craqle"));
    let folders = OldFolders::new(from, Some(&craqle), request.sync_path.as_ref());
    let target = match (&request.to, request.dry_run) {
        (_, true) => None,
        (Some(to), false) => Some(to),
        (None, false) => return Err(refused("the new folder has no name".to_string())),
    };
    if let Some(to) = target {
        ensure_target_path(to)?;
        check_target_path(&[from, &craqle, &folders.sync], to)?;
    }
    let kind = DatabaseKind::detect(from)?.unwrap_or(DatabaseKind::Fjall);
    let beside = parent_folder(target.unwrap_or(from));
    // The old databases stay locked until the new folder has its place.
    let (old, first) = OldNode::copied(
        &folders,
        beside,
        (named, request.abandon_attempts),
        |copy, rows| {
            // The rows need their place in the new folder and once more in logs and compactions.
            let new = if target.is_some() { 2 * rows } else { 0 };
            check_space(copy + new, beside, &free)
        },
    )?;
    let open_shards = match &request.open_shards {
        Some(path) => Some(read_shards(path, (&old.realm, &old.node))?),
        None => None,
    };
    let mut problems = first
        .as_ref()
        .map_or_else(Vec::new, |first| first.problems());
    let entry_of = |name: &str| node_entry(name, kind).or(old.release.left_entry(name));
    let content = check_entries(from, entry_of, &mut problems)?;
    check_entries(&craqle, graph_entry, &mut problems)?;
    for folder in [&folders.sync, &folders.graph] {
        let entry = |name: &str| kind.owns_file(name).then_some(Entry::Database);
        check_entries(folder, entry, &mut problems)?;
    }
    check_kinds(&old, &mut problems)?;
    let mut output = MigrateOutput {
        from: from.display().to_string(),
        to: None,
        node: hex::encode(old.node.as_bytes()),
        first,
        keyspaces: Vec::new(),
        written: Vec::new(),
        content,
        open_changes: Vec::new(),
        notes: Vec::new(),
        problems,
    };
    let Some(to) = target else {
        output.take_rows(&old, NewRows::counted(), open_shards.as_ref())?;
        return Ok(output);
    };
    if !output.problems.is_empty() {
        return Ok(output);
    }
    // Every error drops the staging folder, which removes it.
    let staging = Staging::begin(to, STAGING_PREFIX)?;
    let folder = staging.folder();
    println!("Writing the new folder in {}.", folder.display());
    let database = create_target(folder, request.database)?;
    // Rows may hold numbers of the database they come from. The first new row keeps this one.
    database.raise_sequence(old.sequence()?)?;
    output.take_rows(&old, NewRows::stored(database), open_shards.as_ref())?;
    if !output.problems.is_empty() {
        return Ok(output);
    }
    #[cfg(test)]
    tests::BEFORE_CHECK.with_borrow(|hook| {
        if let Some(hook) = hook {
            hook(folder);
        }
    });
    let new = open_stopped(folder, OpenOptions::new().read_only(true))?;
    if count_written(&new)? != output.written {
        return Err(refused(
            "the new database differs from what was written; nothing was published".to_string(),
        ));
    }
    output.notes.push(graphs::compare_graphs(&old, &new)?);
    drop(new);
    staging.publish()?;
    output.to = Some(to.display().to_string());
    Ok(output)
}

impl MigrateOutput {
    /// Gives every row of `old` its place in `new`, which is synced and closed afterwards.
    fn take_rows(
        &mut self,
        old: &OldNode,
        new: NewRows,
        open_shards: Option<&OpenShards>,
    ) -> Result<(), BackupError> {
        let mut run = Run::new(old, new);
        run.open_shards = open_shards;
        move_rows(&mut run)?;
        // The node does not start with this row, which goes once the realm has decided.
        let open = serde_json::to_vec(&run.open_changes).map_err(std::io::Error::from)?;
        run.new.write(NODE_STATE_KEYSPACE, MIGRATION_ROW, &open)?;
        if old.release == Release::Alpha232 {
            let release = old.release.to_string();
            let row = release.as_bytes();
            run.new.write(NODE_STATE_KEYSPACE, SOURCE_ROW, row)?;
            let note = format!(
                "this node comes from release {}, or {release}",
                Release::Alpha231
            );
            run.notes.push(note);
        }
        later_rows::report_told(&mut run);
        self.open_changes = std::mem::take(&mut run.open_changes);
        self.problems.append(&mut run.problems);
        if run.unseen > 0 {
            self.problems.push(format!(
                "{} datasets are deleted here, which ends them on all nodes, and nobody looked \
                 whether another node still has one. Compare the files of all nodes first and name \
                 the list of shards",
                run.unseen
            ));
        }
        let unreadable = run.counts.iter().filter_map(RowCount::problem);
        self.problems.extend(unreadable);
        self.notes = run.notes;
        let mut counts = run.counts.iter();
        let intents = counts.find(|count| count.name == IMPORT_INTENT_KEYSPACE && count.kept > 0);
        if let Some(intents) = intents {
            // One write can have two entries, and none tells whether the upload was refused.
            self.notes.push(format!(
                "{} entries of writes into linked folders stay. The next import may take a file \
                 that fits one as its version, as the old release does, also of a refused upload",
                intents.kept
            ));
        }
        self.keyspaces = run.counts;
        self.written = run.new.finish()?;
        Ok(())
    }
}

/// Gives each row of the old node its place in the new one, or counts why it has none.
fn move_rows(run: &mut Run<'_>) -> Result<(), BackupError> {
    for name in run.old.names()? {
        let old = run.old;
        match old.kind_of(&name) {
            Some(Kind::Keep | Kind::Rights) => run.each_row(&name, |new, key, value| {
                let is_known = forms::read_row(old, &name, key, value)?;
                new.write(&name, key, value)?;
                Ok(if is_known { Fate::Kept } else { Fate::Unread })
            })?,
            Some(Kind::Step(step)) => step(run, &name)?,
            Some(Kind::Drop) => run.each_row(&name, |_, _, _| Ok(Fate::Dropped))?,
            // `check_kinds` told it.
            Some(Kind::Absent) | None => {}
        }
    }
    announce::announce_documents(run)
}

/// Refuses a node of a newer release, and one that has this form already.
fn check_form(main: &Database, from: &Path) -> Result<(), BackupError> {
    refuse_newer(stored_layout(main)?)?;
    if (main.keyspace_names()?.iter()).any(|name| name.starts_with(GRAPH_SPACE_PREFIX)) {
        return Err(refused(format!(
            "{} has the form of this release already",
            from.display()
        )));
    }
    Ok(())
}

/// Looks for keyspaces that nobody named, and for rows that no old server can have.
fn check_kinds(old: &OldNode, problems: &mut Vec<String>) -> Result<(), BackupError> {
    for name in old.names()? {
        match old.kind_of(&name) {
            Some(Kind::Keep | Kind::Rights | Kind::Step(_) | Kind::Drop) => {}
            Some(Kind::Absent) if !old.holds_rows(&name)? => {}
            Some(Kind::Absent) => problems.push(format!(
                "the keyspace {name} holds rows, which no server of release {} has",
                old.release
            )),
            None => problems.push(format!("this command does not know the keyspace {name}")),
        }
    }
    Ok(())
}

/// Answers the entries of `folder` that hold files of buckets. An entry without a name in the
/// table is a problem.
fn check_entries(
    folder: &Path,
    entry_of: impl Fn(&str) -> Option<Entry>,
    problems: &mut Vec<String>,
) -> Result<Vec<String>, BackupError> {
    let mut content = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        match entry_of(&name) {
            Some(Entry::Database | Entry::Remade) => {}
            Some(Entry::Content) => content.push(name),
            None => problems.push(format!(
                "this command does not know {} in {}",
                name,
                folder.display()
            )),
        }
    }
    content.sort();
    Ok(content)
}

/// Refuses a disk without room for `needed` bytes in `folder`.
fn check_space(
    needed: u64,
    folder: &Path,
    free: impl Fn(&Path) -> Result<u64, BackupError>,
) -> Result<(), BackupError> {
    let available = free(folder)?;
    if available < needed {
        return Err(refused(format!(
            "the migration needs about {needed} bytes of free space in {}, which has {available}",
            folder.display()
        )));
    }
    Ok(())
}

/// The folder that holds `path`.
fn parent_folder(path: &Path) -> &Path {
    let parent = path.parent();
    let parent = parent.filter(|parent| !parent.as_os_str().is_empty());
    parent.unwrap_or(Path::new("."))
}

/// The free space of the file system that holds `folder`, as Irokle measures it for its writes.
fn free_space(folder: &Path) -> Result<u64, BackupError> {
    let scratch = tempfile::tempdir_in(folder)?;
    let database = Database::open(DatabaseKind::Fjall, scratch.path(), OpenOptions::new())?;
    let pressure = StoragePressure::default();
    let measured = DatabaseStorage::open_shared(database, "", Durability::Buffer, pressure)
        .and_then(|storage| storage.storage_usage())
        .map_err(std::io::Error::other)?;
    Ok(measured.filesystem_available)
}

fn refused(message: String) -> BackupError {
    std::io::Error::other(message).into()
}

/// Makes the new node database in `folder`, without a row.
fn create_target(folder: &Path, kind: DatabaseKind) -> Result<Database, BackupError> {
    // Closed again, so that the rows are written without the bookkeeping of transactions.
    drop(open_target(folder, kind)?);
    let target = open_stopped(folder, OpenOptions::new().transactions(false))?;
    // The first open wrote marker rows, which a node writes again if they are missing.
    for name in target.keyspace_names()? {
        let rows = target.keyspace(&name, KeyspaceOptions::default())?;
        rows.clear()?;
    }
    Ok(target)
}

#[cfg(test)]
fn migrate(
    request: &MigrateRequest,
    free: impl Fn(&Path) -> Result<u64, BackupError>,
) -> Result<MigrateOutput, BackupError> {
    migrate_from(request, None, free)
}

#[cfg(test)]
#[path = "migrate_tests.rs"]
mod tests;
