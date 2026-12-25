//! Copies a stopped node into a new folder on a chosen database. The copy gets its place only after
//! each of its rows and files was read back and compared.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::open_target;
use crate::bundle::{check_target_path, node_id, open_node};
use crate::error::CliError;
use crate::repair::node_layout::{open_stopped, refuse_newer, stored_layout};
use crate::storage::{STAGING_PREFIX, ensure_target_path};
use aruna_storage::key_index::RANGE_INDEX_DIR;
use aruna_storage::snapshot::BACKUP_SOCKET;
use blake3::Hasher;
use commonstorage::backup::BackupError;
use commonstorage::migrate::{KeyspaceRows, check_rows, copy_rows};
use commonstorage::staging::Staging;
use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};
use serde::Serialize;
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

/// Entries of a node folder and of its metadata folder that a node creates again.
const TEMPORARY_ENTRIES: [&str; 5] = [
    "spool",
    "query-spill",
    BACKUP_SOCKET,
    RANGE_INDEX_DIR,
    "profile-validation",
];
/// The link to the node's program in each Git repository, the only link a copy accepts.
#[cfg(unix)]
const RECEIVE_HOOK: &str = "pre-receive";

/// One `copy-database` invocation.
#[derive(Debug)]
pub struct CopyRequest {
    pub from: PathBuf,
    pub to: PathBuf,
    pub kind: DatabaseKind,
    /// Metadata folder of the source with the full text index; defaults to `<from>/craqle`.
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
    /// Entries of the node folder and of its metadata folder that the operator has to look at.
    left_behind: Vec<String>,
    #[serde(skip)]
    next_steps: Vec<String>,
}

#[derive(Debug, Serialize)]
struct StoreCopy {
    store: &'static str,
    source_database: &'static str,
    keyspaces: Vec<KeyspaceCopy>,
}

/// The rows of one keyspace: their number and one hash over all keys and values in order.
#[derive(Debug, Serialize)]
struct KeyspaceCopy {
    name: String,
    rows: u64,
    hash: String,
}

impl From<KeyspaceRows> for KeyspaceCopy {
    fn from(copied: KeyspaceRows) -> Self {
        Self {
            name: copied.name,
            rows: copied.rows,
            hash: hex::encode(copied.hash),
        }
    }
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
fn copy_node(request: &CopyRequest) -> Result<CopyOutput, BackupError> {
    let CopyRequest { from, to, kind, .. } = request;
    let craqle_path = (request.craqle_path.clone()).unwrap_or_else(|| from.join("craqle"));
    ensure_target_path(to)?;
    check_target_path(&[from, &craqle_path], to)?;
    // The source stays open, and so locked, until the copy has its place.
    let source = open_node(from, &craqle_path)?;
    refuse_newer(stored_layout(&source)?)?;
    node_id(&source)?;
    let bytes = source.disk_bytes()?;
    // Every error drops the staging directory, which removes it.
    let staging = Staging::begin(to, STAGING_PREFIX)?;
    let copy = staging.folder();
    println!(
        "Copying a database of {bytes} bytes into {}. If this run is killed, delete that folder and \
         start again.",
        copy.display()
    );
    let stores = vec![copy_store(&source, copy, *kind)?];
    let git = copy_folder(&from.join("git"), &copy.join("git"), |name| {
        name.ends_with(".lock")
    })?;
    let vfs_stage = copy_folder(&from.join("vfs-stage"), &copy.join("vfs-stage"), |_| false)?;
    let index = craqle_path.join("search");
    let (search, search_error) = copy_search(&index, &copy.join("craqle/search"))?;
    let folders = [from.as_path(), &craqle_path];
    let copied = [
        &from.join("git"),
        &from.join("vfs-stage"),
        &craqle_path,
        &index,
    ];
    let left_behind = left_behind(folders, source.kind(), &copied)?;
    staging.publish()?;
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
    if let Some(path) = &request.craqle_path {
        steps.push(format!(
            "The copy of {} is in craqle of the new folder. Remove the setting \
             CRAQLE_STORAGE_PATH, or move the copy and let the setting name its new place.",
            path.display()
        ));
    }
    steps.push(format!(
        "Other folders outside {from} that settings name, such as ARUNA_VFS_STAGE_DIR, were not \
         copied. Keep them and their settings as they are."
    ));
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

/// Copies the rows of the node into a new database of `kind` in `target`.
fn copy_store(
    source: &Database,
    target: &Path,
    kind: DatabaseKind,
) -> Result<StoreCopy, BackupError> {
    // Closed again, so that the rows are written without the bookkeeping of transactions.
    drop(open_target(target, kind)?);
    let copied = write_rows(source, target)?;
    #[cfg(test)]
    BEFORE_CHECK.with_borrow(|hook| {
        if let Some(hook) = hook {
            hook(target);
        }
    });
    let written = open_stopped(target, OpenOptions::new().read_only(true))?;
    check_rows(&written, &copied)?;
    Ok(StoreCopy {
        store: "main",
        source_database: source.kind().label(),
        keyspaces: copied.into_iter().map(KeyspaceCopy::from).collect(),
    })
}

/// Replaces all rows of the new database in `folder` by those of `source`, syncs and closes it.
fn write_rows(source: &Database, folder: &Path) -> Result<Vec<KeyspaceRows>, BackupError> {
    let target = open_stopped(folder, OpenOptions::new().transactions(false))?;
    // The first open wrote marker rows. One that the source lacks would hide a repair it needs.
    for name in target.keyspace_names()? {
        target
            .keyspace(&name, KeyspaceOptions::default())?
            .clear()?;
    }
    Ok(copy_rows(source, &target)?)
}

/// Copies Craqle's full text index, which the copied rows name by its id and commit number. The
/// node builds a missing index again, so one that cannot be copied is only left out.
fn copy_search(
    source: &Path,
    target: &Path,
) -> Result<(Option<FileCopy>, Option<String>), BackupError> {
    if let Some(parent) = target.parent().filter(|_| source.exists()) {
        std::fs::create_dir_all(parent)?;
    }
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
) -> Result<Option<FileCopy>, BackupError> {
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
) -> Result<(), BackupError> {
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
    // Last, since the folder of the source may take no new entries.
    std::fs::set_permissions(target, std::fs::metadata(source)?.permissions())?;
    Ok(())
}

/// Copies one file with its permissions, syncs it and compares both files. Answers its length.
fn copy_file(source: &Path, target: &Path) -> Result<u64, BackupError> {
    let mut reader = File::open(source)?;
    let mut file = File::create_new(target)?;
    let bytes = std::io::copy(&mut reader, &mut file)?;
    // Git keeps its objects read-only, so the permissions come after the content.
    file.set_permissions(reader.metadata()?.permissions())?;
    file.sync_all()?;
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

fn unsupported_entry(path: &Path) -> BackupError {
    let message = format!(
        "cannot copy {}: it is a link or a special file",
        path.display()
    );
    std::io::Error::new(ErrorKind::Unsupported, message).into()
}

/// Names the entries of the node folder and its metadata folder that are neither files of its
/// database of `kind` nor `copied` nor temporary.
fn left_behind(
    folders: [&Path; 2],
    kind: DatabaseKind,
    copied: &[&PathBuf],
) -> std::io::Result<Vec<String>> {
    let copied: Vec<_> = (copied.iter().flat_map(std::fs::canonicalize)).collect();
    let mut left = Vec::new();
    // A node with its index in memory may have no metadata folder.
    for folder in folders.into_iter().filter(|folder| folder.exists()) {
        for entry in std::fs::read_dir(folder)? {
            let entry = entry?;
            let path = entry.path();
            let is_copied = std::fs::canonicalize(&path).is_ok_and(|path| copied.contains(&path));
            let name = entry.file_name().to_string_lossy().into_owned();
            if !kind.owns_file(&name) && !is_copied && !TEMPORARY_ENTRIES.contains(&name.as_str()) {
                let shown = path.strip_prefix(folders[0]).unwrap_or(&path);
                left.push(shown.display().to_string());
            }
        }
    }
    left.sort();
    Ok(left)
}

#[cfg(test)]
type CheckHook = Box<dyn Fn(&Path)>;

#[cfg(test)]
thread_local! {
    /// Runs on the copied database after it was closed and before it is compared.
    static BEFORE_CHECK: std::cell::RefCell<Option<CheckHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
#[path = "copy_tests.rs"]
pub(crate) mod tests;
