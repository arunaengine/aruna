//! Copies a stopped node into a new folder on a chosen database. The copy gets its place only after
//! each of its rows and files was read back and compared.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::open_targets;
use crate::bundle::{check_target_path, node_id, open_stores};
use crate::error::CliError;
use crate::repair::node_layout::{open_stopped, refuse_newer, stored_layout};
use crate::storage::{
    ImportKeyspaceState, ensure_target_path, publish_dir, staging_dir, sync_dirs,
};
use aruna_storage::snapshot::{BACKUP_SOCKET, PREFIXES, SnapshotError};
use blake3::Hasher;
use commonstorage::{Database, DatabaseKind, Durability, KeyspaceOptions, OpenOptions, Readable};
use serde::Serialize;
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

/// Entries of a node folder that a node creates again.
const TEMPORARY_ENTRIES: [&str; 3] = ["spool", "query-spill", BACKUP_SOCKET];
/// The link to the node's program in each Git repository, the only link a copy accepts.
#[cfg(unix)]
const RECEIVE_HOOK: &str = "pre-receive";

/// One `copy-database` invocation.
#[derive(Debug)]
pub struct CopyRequest {
    pub from: PathBuf,
    pub to: PathBuf,
    pub kind: DatabaseKind,
    /// Document sync store of the source; defaults to `<from>/document-sync`.
    pub sync_path: Option<PathBuf>,
    /// Craqle store of the source; defaults to `<from>/craqle`.
    pub craqle_path: Option<PathBuf>,
}

/// What a finished copy holds. Each count and hash was read from the copy after it was closed.
#[derive(Debug, Serialize)]
pub struct CopyOutput {
    from: String,
    to: String,
    database: &'static str,
    stores: Vec<StoreCopy>,
    git: Option<FileCopy>,
    vfs_stage: Option<FileCopy>,
    search: Option<FileCopy>,
    /// Why the full text index was left out, when it could not be copied.
    search_error: Option<String>,
    /// Entries of the node folder that the operator has to look at.
    left_behind: Vec<String>,
    #[serde(skip)]
    next_steps: Vec<String>,
}

#[derive(Debug, Serialize)]
struct StoreCopy {
    store: &'static str,
    source_database: &'static str,
    keyspaces: Vec<KeyspaceRows>,
}

/// The rows of one keyspace: their number and one hash over all keys and values in order.
#[derive(Debug, PartialEq, Eq, Serialize)]
struct KeyspaceRows {
    name: String,
    rows: u64,
    hash: String,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
struct FileCopy {
    files: u64,
    bytes: u64,
}

pub async fn copy_database(request: CopyRequest) -> Result<(), CliError> {
    let output = tokio::task::spawn_blocking(move || copy_node(&request)).await??;
    println!("{}", serde_json::to_string_pretty(&output)?);
    println!("The copy is complete and was compared with its source. Next steps:");
    for (index, step) in output.next_steps.iter().enumerate() {
        println!("{}. {step}", index + 1);
    }
    Ok(())
}

/// Copies the node in an owner-only staging folder beside the target, which becomes the target
/// once everything in it was compared.
fn copy_node(request: &CopyRequest) -> Result<CopyOutput, SnapshotError> {
    let CopyRequest { from, to, kind, .. } = request;
    let sync_path = (request.sync_path.clone()).unwrap_or_else(|| from.join("document-sync"));
    let craqle_path = (request.craqle_path.clone()).unwrap_or_else(|| from.join("craqle"));
    ensure_target_path(to)?;
    check_target_path(&[from, &sync_path, &craqle_path], to)?;
    // The sources stay open, and so locked, until the copy has its place.
    let sources = open_stores([from, &sync_path, &craqle_path.join("store")])?;
    refuse_newer(stored_layout(&sources[0])?)?;
    node_id(&sources[0])?;

    let mut bytes = 0;
    for source in &sources {
        bytes += source.disk_bytes()?;
    }
    // Every error drops the staging directory, which removes it.
    let staging = staging_dir(to)?;
    let copy = staging.path();
    println!(
        "Copying databases of {bytes} bytes into {}. If this run is killed, delete that folder and \
         start again.",
        copy.display()
    );
    let stores = copy_stores(&sources, copy, *kind)?;
    let git = copy_folder(&from.join("git"), &copy.join("git"), |name| {
        name.ends_with(".lock")
    })?;
    let vfs_stage = copy_folder(&from.join("vfs-stage"), &copy.join("vfs-stage"), |_| false)?;
    let (search, search_error) =
        copy_search(&craqle_path.join("search"), &copy.join("craqle/search"))?;
    let copied = [
        from.join("git"),
        from.join("vfs-stage"),
        sync_path,
        craqle_path,
    ];
    let left_behind = left_behind(from, sources[0].kind(), &copied, copy)?;
    sync_dirs(copy)?;
    publish_dir(copy, to)?;
    let _published = staging.keep();
    let mut output = CopyOutput {
        from: from.display().to_string(),
        to: to.display().to_string(),
        database: kind.label(),
        stores,
        git,
        vfs_stage,
        search,
        search_error,
        left_behind,
        next_steps: Vec::new(),
    };
    output.next_steps = next_steps(request, &output);
    Ok(output)
}

/// What the operator has to do before the node starts on the copy, in order.
fn next_steps(request: &CopyRequest, output: &CopyOutput) -> Vec<String> {
    let CopyOutput { from, to, .. } = output;
    let mut steps = vec![format!(
        "Keep the node stopped. Move {from} aside and move {to} to {from}, since stored paths of \
         local files begin with that folder."
    )];
    if !output.left_behind.is_empty() {
        steps.push(format!(
            "These entries were not copied: {}. Move those that the node needs from the old folder \
             into the new one. The local files of buckets are in blobstore.",
            output.left_behind.join(", ")
        ));
    }
    for (setting, folder, path) in [
        (
            "DOCUMENT_SYNC_STORAGE_PATH",
            "document-sync",
            &request.sync_path,
        ),
        ("CRAQLE_STORAGE_PATH", "craqle", &request.craqle_path),
    ] {
        if let Some(path) = path {
            steps.push(format!(
                "The copy of {} is in {folder} of the new folder. Remove the setting {setting}, or \
                 move the copy and let the setting name its new place.",
                path.display()
            ));
        }
    }
    steps.push(format!(
        "Set ARUNA_DATABASE={} and start the node.",
        output.database
    ));
    if let Some(error) = &output.search_error {
        steps.push(format!(
            "The full text index could not be copied ({error}). The node builds it again after its \
             start, and until then a search misses results."
        ));
    }
    steps.push(
        "Once the node has started on the copy, never start the old folder again as this node: \
         both would continue the same signed operation log and use the same sequence numbers for \
         different operations."
            .to_string(),
    );
    steps
}

/// Copies the rows of the three stores into new databases of `kind` below `target`.
fn copy_stores(
    sources: &[Database; 3],
    target: &Path,
    kind: DatabaseKind,
) -> Result<Vec<StoreCopy>, SnapshotError> {
    // Closed again, so that the rows are written without the bookkeeping of transactions.
    drop(open_targets(target, kind)?);
    let folders = [
        target.to_path_buf(),
        target.join("document-sync"),
        target.join("craqle/store"),
    ];
    let mut stores = Vec::new();
    for ((source, folder), prefix) in sources.iter().zip(&folders).zip(PREFIXES) {
        let keyspaces = write_rows(source, folder)?;
        #[cfg(test)]
        BEFORE_CHECK.with_borrow(|hook| {
            if let Some(hook) = hook {
                hook(folder);
            }
        });
        check_rows(folder, &keyspaces)?;
        stores.push(StoreCopy {
            store: prefix.trim_end_matches('/'),
            source_database: source.kind().label(),
            keyspaces,
        });
    }
    Ok(stores)
}

/// Replaces all rows of the new database in `folder` by those of `source`, syncs and closes it.
fn write_rows(source: &Database, folder: &Path) -> Result<Vec<KeyspaceRows>, SnapshotError> {
    let target = open_stopped(folder, OpenOptions::new().transactions(false))?;
    // The first open wrote marker rows. One that the source lacks would hide a repair it needs.
    for name in target.keyspace_names()? {
        target
            .keyspace(&name, KeyspaceOptions::default())?
            .clear()?;
    }
    // Craqle stores sequence numbers and distrusts one above that of its database. The first
    // copied row makes the raised number last.
    target.raise_sequence(source.sequence()?)?;
    let copied = stream_rows(source, Some(&target))?;
    target.sync(Durability::SyncAll)?;
    Ok(copied)
}

/// Opens the copy in `folder` again and refuses it unless it holds exactly the `copied` rows.
fn check_rows(folder: &Path, copied: &[KeyspaceRows]) -> Result<(), SnapshotError> {
    let target = open_stopped(folder, OpenOptions::new().read_only(true))?;
    let mut found = stream_rows(&target, None)?;
    // This release may know keyspaces that an older source never had. They stay empty.
    let known = |name: &str| copied.iter().any(|copied| copied.name == name);
    found.retain(|found| found.rows > 0 || known(&found.name));
    if found == copied {
        return Ok(());
    }
    let changed = (copied.iter().find(|rows| !found.contains(rows)))
        .or_else(|| found.iter().find(|rows| !copied.contains(rows)));
    let message = format!(
        "the copy in {} differs from its source in keyspace {}",
        folder.display(),
        changed.map_or("order", |rows| rows.name.as_str())
    );
    Err(std::io::Error::new(ErrorKind::InvalidData, message).into())
}

/// Counts and hashes the rows of every keyspace in one snapshot of `source`, and writes them to
/// `target` when there is one.
fn stream_rows(
    source: &Database,
    target: Option<&Database>,
) -> Result<Vec<KeyspaceRows>, SnapshotError> {
    let snapshot = source.snapshot();
    let mut keyspaces = Vec::new();
    for name in source.keyspace_names()? {
        let options = KeyspaceOptions::default();
        let stored = source.keyspace(&name, options)?;
        let mut writer = match target {
            Some(target) => {
                let keyspace = target.keyspace(&name, options)?;
                Some((target, ImportKeyspaceState::new(keyspace)))
            }
            None => None,
        };
        let (mut rows, mut hasher) = (0, Hasher::new());
        for row in snapshot.iter(&stored) {
            let (key, value) = row.into_inner()?;
            // The lengths keep `ab` with `c` apart from `a` with `bc`.
            for part in [&key, &value] {
                hasher.update(&(part.len() as u64).to_be_bytes());
                hasher.update(part);
            }
            rows += 1;
            if let Some((target, state)) = &mut writer {
                state.insert(target, key, value)?;
            }
        }
        if let Some((_, mut state)) = writer {
            state.finish()?;
        }
        let hash = hasher.finalize().to_hex().to_string();
        keyspaces.push(KeyspaceRows { name, rows, hash });
    }
    Ok(keyspaces)
}

/// Copies Craqle's full text index, which the copied rows name by its id and commit number. The
/// node builds a missing index again, so one that cannot be copied is only left out.
fn copy_search(
    source: &Path,
    target: &Path,
) -> Result<(Option<FileCopy>, Option<String>), SnapshotError> {
    let error = match copy_folder(source, target, |_| false) {
        Ok(copied) => return Ok((copied, None)),
        Err(error) => error.to_string(),
    };
    if target.exists() {
        std::fs::remove_dir_all(target)?;
    }
    Ok((None, Some(error)))
}

/// Copies the folder `source` when it exists, without the names `skip` accepts.
fn copy_folder(
    source: &Path,
    target: &Path,
    skip: fn(&str) -> bool,
) -> Result<Option<FileCopy>, SnapshotError> {
    match std::fs::symlink_metadata(source) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
        Ok(metadata) if metadata.is_dir() => {
            let mut copied = FileCopy::default();
            copy_tree(source, target, skip, &mut copied)?;
            Ok(Some(copied))
        }
        Ok(_) => Err(unsupported_entry(source)),
    }
}

fn copy_tree(
    source: &Path,
    target: &Path,
    skip: fn(&str) -> bool,
    copied: &mut FileCopy,
) -> Result<(), SnapshotError> {
    std::fs::create_dir(target)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_str().is_some_and(skip) {
            continue;
        }
        let (path, file_type) = (target.join(&name), entry.file_type()?);
        #[cfg(unix)]
        if file_type.is_symlink() && name == RECEIVE_HOOK {
            std::os::unix::fs::symlink(std::fs::read_link(entry.path())?, path)?;
            continue;
        }
        if file_type.is_dir() {
            copy_tree(&entry.path(), &path, skip, copied)?;
        } else if file_type.is_file() {
            copied.bytes += copy_file(&entry.path(), &path)?;
            copied.files += 1;
        } else {
            return Err(unsupported_entry(&entry.path()));
        }
    }
    Ok(())
}

/// Copies one file with its permissions, syncs it and compares both files. Answers its length.
fn copy_file(source: &Path, target: &Path) -> Result<u64, SnapshotError> {
    let mut reader = File::open(source)?;
    let mut file = File::create_new(target)?;
    let bytes = std::io::copy(&mut reader, &mut file)?;
    file.sync_all()?;
    // Git keeps its objects read-only, so the permissions come last.
    file.set_permissions(reader.metadata()?.permissions())?;
    drop(file);
    if file_hash(source)? != file_hash(target)? {
        let message = format!("the copy of {} differs from it", source.display());
        return Err(std::io::Error::new(ErrorKind::InvalidData, message).into());
    }
    Ok(bytes)
}

fn file_hash(path: &Path) -> std::io::Result<blake3::Hash> {
    let mut hasher = Hasher::new();
    hasher.update_reader(File::open(path)?)?;
    Ok(hasher.finalize())
}

fn unsupported_entry(path: &Path) -> SnapshotError {
    let message = format!(
        "cannot copy {}: it is a link or a special file",
        path.display()
    );
    std::io::Error::new(ErrorKind::Unsupported, message).into()
}

/// Names the entries of the node folder `from` that are neither `copied` nor temporary. An empty
/// database of `kind` below `scratch` shows which files belong to the database itself.
fn left_behind(
    from: &Path,
    kind: DatabaseKind,
    copied: &[PathBuf],
    scratch: &Path,
) -> Result<Vec<String>, SnapshotError> {
    let folder = tempfile::tempdir_in(scratch)?;
    let _database = Database::open(kind, folder.path(), OpenOptions::new())?;
    let mut own = Vec::new();
    for entry in std::fs::read_dir(folder.path())? {
        own.push(entry?.path());
    }
    let copied: Vec<_> = (copied.iter().flat_map(std::fs::canonicalize)).collect();
    let mut left = Vec::new();
    for entry in std::fs::read_dir(from)? {
        let path = entry?.path();
        let name = path.file_name().unwrap_or_default();
        // The files of a write log differ only in the number before their extension.
        let is_own = own.iter().any(|own| {
            own.file_name() == Some(name)
                || (own.extension().is_some() && own.extension() == path.extension())
        });
        let is_copied = std::fs::canonicalize(&path).is_ok_and(|path| copied.contains(&path));
        let name = name.to_string_lossy().into_owned();
        if !is_own && !is_copied && !TEMPORARY_ENTRIES.contains(&name.as_str()) {
            left.push(name);
        }
    }
    left.sort();
    Ok(left)
}

#[cfg(test)]
thread_local! {
    /// Runs on each copied store after it was closed and before it is compared.
    static BEFORE_CHECK: std::cell::RefCell<Option<Box<dyn Fn(&Path)>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
#[path = "copy_tests.rs"]
mod tests;
