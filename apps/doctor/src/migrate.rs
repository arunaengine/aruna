//! Brings a stopped node of release 3.0.0-alpha.159, 3.0.0-alpha.231 or 3.0.0-alpha.232 to this one.
//! The new node takes the place of the old one once each of its rows was compared.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::open_target;
use crate::bundle::check_target_path;
use crate::error::CliError;
use crate::repair::node_layout::{open_stopped, refuse_newer, stored_layout};
use crate::storage::ensure_target_path;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{GRAPH_SPACE_PREFIX, IMPORT_INTENT_KEYSPACE, NODE_STATE_KEYSPACE};
use aruna_core::structs::identity::node_layout::SOURCE_ROW;
use aruna_ops_identity::migrated::part::OpenChange;
use commonstorage::backup::BackupError;
use commonstorage::staging::Staging;
use commonstorage::{Database, DatabaseKind, Durability, KeyspaceOptions, OpenOptions};
use compare::{OpenShards, read_shards};
use irokle::DatabaseStorage;
use irokle::storage::StoragePressure;
use kinds::{Entry, Kind, graph_entry, node_entry};
use node_part::{check_gone, leave_out, store_part};
use old_copy::COPY_PREFIX;
use release::{Release, TAKEN};
use rows::{Fate, NewRows, OldFolders, OldNode, RowCount, Run, Written, count_written};
use serde::Serialize;
use std::collections::BTreeSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use swap::{REPORT_FILE, Swap, is_own};

mod admin_events;
mod announce;
pub mod check;
pub mod compare;
mod documents;
mod earlier_rows;
mod events;
mod first;
mod forms;
mod graphs;
#[cfg(test)]
mod holder_tests;
mod kinds;
mod later_rows;
#[cfg(test)]
mod meeting_tests;
mod node_part;
mod old_copy;
#[cfg(test)]
mod peer_tests;
mod postings;
#[cfg(test)]
mod realm_tests;
#[cfg(test)]
mod registers_tests;
pub mod release;
mod rows;
mod swap;
mod sync_store;
#[cfg(test)]
mod take_tests;

/// The storage layout that the first steps leave.
const PREPARED_LAYOUT: u32 = 3;
/// How a note begins that the operator should read at once. All others only stand in the report.
const ATTENTION: &str = "ATTENTION:";
/// Block cache of the old database; the 32 MiB default rereads a large index block for each link.
const OLD_CACHE: u64 = 1 << 30;

/// One `migrate` invocation.
#[derive(Clone, Debug)]
pub struct MigrateRequest {
    pub from: PathBuf,
    /// Another folder for the new node, which leaves the old one as it is. Without it the new node
    /// takes the place of the old one.
    pub to: Option<PathBuf>,
    /// The database of the new folder.
    pub database: DatabaseKind,
    /// Metadata folder; defaults to `<from>/craqle`.
    pub craqle_path: Option<PathBuf>,
    /// Document sync database; defaults to `<from>/document-sync`.
    pub sync_path: Option<PathBuf>,
    /// The list that `compare` wrote of the shards whose holders differ.
    pub open_shards: Option<PathBuf>,
    /// Nodes that are gone for good, for which the realm does not wait.
    pub without: BTreeSet<NodeId>,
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
    /// Folders with local files, which stay in the old folder.
    content: Vec<String>,
    /// Changes of rights, groups, users and settings that did not reach every node.
    open_changes: Vec<OpenChange>,
    /// What the operator has to know, such as changes that are not taken along.
    notes: Vec<String>,
    /// Why the node cannot be migrated, or nothing.
    problems: Vec<String>,
    /// How to go back to the old release, once the new node has the place of the old one.
    way_back: Option<String>,
}

/// Migrates a node of the release `named`, or of the one that its data shows.
pub async fn migrate_node(request: MigrateRequest, named: Option<Release>) -> Result<(), CliError> {
    let migrate = move || {
        let output = migrate_from(&request, named, free_space)?;
        Ok::<_, BackupError>((output, request))
    };
    let (output, request) = tokio::task::spawn_blocking(migrate).await??;
    let craqle = request.metadata_folder();
    let swap = Swap::new(&request.from, &craqle);
    let output = match output {
        Migration::Done(output) => *output,
        Migration::Continued => {
            println!("An earlier run was stopped shortly before its end, which is done now.");
            tell_end(&swap);
            return tell_gone(&request).await;
        }
        Migration::Current if !request.without.is_empty() => return tell_gone(&request).await,
        Migration::Current => {
            println!(
                "{} has the form of this release already. Nothing was changed.",
                request.from.display()
            );
            return Ok(());
        }
    };
    if !output.problems.is_empty() {
        let problems = output.problems.join("\n- ");
        let message = format!(
            "this node cannot be migrated, and nothing was changed. {TAKEN} What stands in the \
             way:\n- {problems}"
        );
        return Err(refused(message).into());
    }
    if request.dry_run || request.to.is_some() {
        println!("{}", serde_json::to_string_pretty(&output)?);
    }
    let Some(to) = &output.to else {
        println!("Every row was read and can be migrated. Nothing was written.");
        return Ok(());
    };
    if request.to.is_some() {
        println!(
            "The new node is in {to}, and each of its rows was compared. The old one is as it was. \
             Give {to} the place of {}, since stored paths of local files begin with that folder.",
            output.from
        );
        if !output.content.is_empty() {
            println!("Move its local files too: {}.", output.content.join(", "));
        }
        return Ok(());
    }
    for note in output
        .notes
        .iter()
        .filter(|note| note.starts_with(ATTENTION))
    {
        println!("{note}");
    }
    println!(
        "This node is migrated, and each of its rows was compared. The report holds {} notes.",
        output.notes.len()
    );
    tell_end(&swap);
    Ok(())
}

/// Lets a migrated node that still waits go on without the nodes that the call names.
async fn tell_gone(request: &MigrateRequest) -> Result<(), CliError> {
    let (main, without) = (request.from.clone(), request.without.clone());
    if without.is_empty() || request.dry_run {
        return Ok(());
    }
    let leave = tokio::task::spawn_blocking(move || leave_out(&main, &without));
    leave.await??;
    println!(
        "This node now goes on without these servers if they do not answer. What only they knew \
         cannot be compared, and they can only join again as new servers with an empty folder. Start \
         this node."
    );
    Ok(())
}

fn tell_end(swap: &Swap<'_>) {
    println!("Report: {}", swap.report().display());
    println!("{}.", swap.way_back());
    println!(
        "Start the node with the new release. The nodes of a realm agree by themselves over their \
         rights, users and settings once all of them run, and serve nobody before."
    );
}

/// What became of a call.
#[derive(Debug)]
enum Migration {
    Done(Box<MigrateOutput>),
    /// It only did the last steps of a run that was stopped there.
    Continued,
    /// The node needs no migration.
    Current,
}

fn migrate_from(
    request: &MigrateRequest,
    named: Option<Release>,
    free: impl Fn(&Path) -> Result<u64, BackupError>,
) -> Result<Migration, BackupError> {
    let from = &request.from;
    let craqle = request.metadata_folder();
    let folders = OldFolders::new(from, Some(&craqle), request.sync_path.as_ref());
    let swap = Swap::new(from, &craqle);
    let is_swap = request.to.is_none() && !request.dry_run;
    if is_swap && swap.is_begun()? {
        swap.finish()?;
        return Ok(Migration::Continued);
    }
    if is_current(&folders)? {
        return Ok(Migration::Current);
    }
    let target = match &request.to {
        _ if request.dry_run => None,
        Some(to) => {
            ensure_target_path(to)?;
            check_target_path(&[from, &craqle, &folders.sync], to)?;
            Some(to.clone())
        }
        None => {
            swap.check_aside()?;
            Some(swap.target())
        }
    };
    let kind = DatabaseKind::detect(from)?.unwrap_or(DatabaseKind::Fjall);
    // The disk of the old node, which may be mounted right at its folder.
    let beside = target.as_deref().map_or(from.as_path(), parent_folder);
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
    if !request.without.is_empty() {
        let config = old.config().map_err(|error| refused(error.to_string()))?;
        check_gone(config, old.node, &request.without)?;
    }
    let open_shards = match &request.open_shards {
        Some(path) => Some(read_shards(path, (&old.realm, &old.node))?),
        None => None,
    };
    let mut problems = first
        .as_ref()
        .map_or_else(Vec::new, |first| first.problems());
    let entry_of = |name: &str| node_entry(name, kind).or(old.release.left_entry(name));
    let mut notes = Vec::new();
    let content = check_entries(from, entry_of, &mut notes)?;
    check_entries(&craqle, graph_entry, &mut notes)?;
    for folder in [&folders.sync, &folders.graph] {
        let entry = |name: &str| kind.owns_file(name).then_some(Entry::Database);
        check_entries(folder, entry, &mut notes)?;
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
        notes,
        problems,
        way_back: is_swap.then(|| swap.way_back()),
    };
    let Some(to) = target else {
        output.take_rows(&old, NewRows::counted(), open_shards.as_ref())?;
        return Ok(Migration::Done(Box::new(output)));
    };
    if !output.problems.is_empty() {
        return Ok(Migration::Done(Box::new(output)));
    }
    // Every error drops the staging folder, which removes it.
    let staging = Staging::begin(&to, COPY_PREFIX)?;
    let folder = staging.folder();
    println!("Writing the new folder in {}.", folder.display());
    let database = create_target(folder, request.database)?;
    // Rows may hold numbers of the database they come from. The first new row keeps this one.
    database.raise_sequence(old.sequence()?)?;
    output.take_rows(&old, NewRows::stored(database), open_shards.as_ref())?;
    if !output.problems.is_empty() {
        return Ok(Migration::Done(Box::new(output)));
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
    let new = open_stopped(folder, OpenOptions::new().transactions(false))?;
    let is_first = old.release == Release::Alpha159;
    let open_changes = output.open_changes.clone();
    if let Some(stop) = store_part(&new, open_changes, &request.without, is_first)? {
        output.notes.push(format!(
            "{ATTENTION} if the other nodes know nothing more than this one, the realm stops at its \
             first start: {stop}"
        ));
    }
    new.sync(Durability::SyncAll)?;
    drop(new);
    output.to = Some(request.to.as_ref().unwrap_or(from).display().to_string());
    if is_swap {
        let report = File::create(folder.join(REPORT_FILE))?;
        serde_json::to_writer_pretty(&report, &output).map_err(std::io::Error::other)?;
        report.sync_all()?;
    }
    staging.publish()?;
    if is_swap {
        // The old databases are still locked.
        swap.finish()?;
    }
    drop(old);
    Ok(Migration::Done(Box::new(output)))
}

/// Whether the node has the form of this release, which keeps its graphs in its own database.
fn is_current(folders: &OldFolders) -> Result<bool, BackupError> {
    let kinds = (
        DatabaseKind::detect(&folders.main)?,
        DatabaseKind::detect(&folders.graph)?,
    );
    let (Some(_), None) = kinds else {
        return Ok(false);
    };
    let main = open_stopped(&folders.main, OpenOptions::new().read_only(true))?;
    refuse_newer(stored_layout(&main)?)?;
    holds_graphs(&main)
}

fn holds_graphs(main: &Database) -> Result<bool, BackupError> {
    let names = main.keyspace_names()?;
    Ok((names.iter()).any(|name| name.starts_with(GRAPH_SPACE_PREFIX)))
}

impl MigrateRequest {
    /// Takes the database from `setting` unless the call names one, and the folders of the node if
    /// the call names none. Release 3.0.0-alpha.159 named the first one `STORAGE_PATH`.
    pub(crate) fn read_settings(
        &mut self,
        database: Option<DatabaseKind>,
        setting: impl Fn(&str) -> Option<String>,
    ) -> Result<(), CliError> {
        let setting = |name: &str| setting(name).filter(|value| !value.trim().is_empty());
        self.database = match (database, setting("ARUNA_DATABASE")) {
            (Some(database), _) => database,
            (None, Some(name)) => (name.trim().parse()).map_err(std::io::Error::other)?,
            (None, None) => DatabaseKind::default(),
        };
        if self.from != Path::new("") {
            return Ok(());
        }
        let folder = |name| setting(name).map(PathBuf::from);
        let from = folder("DATABASE_DIR").or_else(|| folder("STORAGE_PATH"));
        self.from = from.ok_or_else(|| {
            refused("name the folder of the node, as DATABASE_DIR is not set".to_string())
        })?;
        let craqle = self.craqle_path.take();
        self.craqle_path = craqle.or_else(|| folder("CRAQLE_STORAGE_PATH"));
        let sync = self.sync_path.take();
        self.sync_path = sync.or_else(|| folder("DOCUMENT_SYNC_STORAGE_PATH"));
        Ok(())
    }

    fn metadata_folder(&self) -> PathBuf {
        let beside = || self.from.join("craqle");
        self.craqle_path.clone().unwrap_or_else(beside)
    }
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
            run.notes.push(format!(
                "{} datasets are deleted here, which ends them on all nodes",
                run.unseen
            ));
        }
        let unreadable = run.counts.iter().filter_map(RowCount::problem);
        self.problems.extend(unreadable);
        self.notes.append(&mut run.notes);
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
    if holds_graphs(main)? {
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
/// table stays where it is.
fn check_entries(
    folder: &Path,
    entry_of: impl Fn(&str) -> Option<Entry>,
    notes: &mut Vec<String>,
) -> Result<Vec<String>, BackupError> {
    let mut content = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        match entry_of(&name) {
            Some(Entry::Database | Entry::Remade) => {}
            Some(Entry::Content) => content.push(name),
            None if is_own(&name) => {}
            None => notes.push(format!(
                "{} is not taken along, since no release keeps such a file or folder there",
                folder.join(name).display()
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
    match migrate_from(request, None, free)? {
        Migration::Done(output) => Ok(*output),
        other => panic!("nothing was migrated: {other:?}"),
    }
}

#[cfg(test)]
#[path = "migrate_tests.rs"]
mod tests;
