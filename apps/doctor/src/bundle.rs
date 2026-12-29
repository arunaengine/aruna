//! Writes a quiesced bundle of a stopped node: its stores, Git repositories, local blobs,
//! configuration and identity in one checked file, and checks a restored bundle is whole.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::publish_file;
use crate::error::CliError;
use crate::repair::node_layout::open_stopped;
use crate::repair::node_state;
use crate::storage::unix_now;
use aruna_core::keyspaces::{
    BLOB_LOCATIONS_KEYSPACE, PENDING_LOCATION_KEYSPACE, RETIRED_KEYSPACES,
};
use aruna_core::structs::storage::blob::BackendLocation;
use aruna_storage::snapshot::{GIT_KEYSPACE, MAIN_PREFIX, skips_git};
use commonstorage::backup::{BackupError, BackupStats, BackupWriter};
use commonstorage::{Database, DatabaseKind, ErrorKind, KeyspaceOptions, OpenOptions, Readable};
use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io::BufWriter;
use std::path::{Path, PathBuf};

/// The sections a bundle adds to a backup: the manifest first, then local blobs and configuration.
pub(crate) const MANIFEST_KEYSPACE: &str = "bundle";
pub(crate) const CONTENT_KEYSPACE: &str = "content";
pub(crate) const CONFIG_KEYSPACE: &str = "config";
/// The manifest entry naming the node whose identity record the bundle must hold.
pub(crate) const NODE_KEY: &[u8] = b"node";
const ENV_FILE: &str = ".env";
const BACKENDS_FILE: &str = "backends.toml";
/// The configuration files a bundle may carry; `.env` is required.
pub(crate) const CONFIG_FILES: [&[u8]; 2] = [ENV_FILE.as_bytes(), BACKENDS_FILE.as_bytes()];

/// What a refusal of older data names, as only these releases can be brought to the rows of this one.
pub(crate) const NO_UPGRADE: &str = "only data of the releases 3.0.0-alpha.159, 3.0.0-alpha.231 and \
     3.0.0-alpha.232 can be brought here, with `aruna-doctor migrate`; for any other, use the \
     release that wrote the data";

/// The files of one stopped node that a bundle covers.
pub struct BundleSources {
    pub database_dir: PathBuf,
    /// The metadata folder (`CRAQLE_STORAGE_PATH`), where an earlier release kept a database.
    pub craqle_path: PathBuf,
    /// The local blob folder (`CONTENT_DIR`).
    pub content_dir: PathBuf,
    pub env_file: PathBuf,
    pub backends_file: Option<PathBuf>,
}

pub async fn bundle(sources: BundleSources, target_path: String) -> Result<(), CliError> {
    let target = PathBuf::from(target_path);
    let (bytes, stats) =
        tokio::task::spawn_blocking(move || write_bundle(&sources, &target)).await??;
    println!(
        "Bundle written: bytes={bytes}, keyspaces={}, entries={}, created_at={}",
        stats.keyspace_count, stats.entry_count, stats.created_unix_seconds,
    );
    Ok(())
}

/// Writes the bundle of a stopped node to the new file `target`. Its database stays open, and so
/// locked, until the file is published; a running node holds it and fails the bundle.
pub fn write_bundle(
    sources: &BundleSources,
    target: &Path,
) -> Result<(u64, BackupStats), BackupError> {
    let main = open_node(&sources.database_dir, &sources.craqle_path)?;
    let node = node_id(&main)?;
    if !sources.content_dir.is_dir() {
        let missing = format!(
            "content folder {} is missing",
            sources.content_dir.display()
        );
        return Err(std::io::Error::new(std::io::ErrorKind::NotFound, missing).into());
    }
    check_content(sources, &main)?;
    let roots: [&Path; 3] = [
        &sources.database_dir,
        &sources.craqle_path,
        &sources.content_dir,
    ];
    check_target_path(&roots, target)?;
    publish_file(target, |file| {
        let output_meta = file.metadata()?;
        let mut writer = BackupWriter::new(BufWriter::new(file), unix_now()?)?;
        writer.exclude_output(&output_meta);
        writer.begin_keyspace(MANIFEST_KEYSPACE)?;
        writer.entry(NODE_KEY, &node)?;
        writer.end_keyspace()?;
        writer.database(&main, MAIN_PREFIX)?;
        writer.begin_keyspace(GIT_KEYSPACE)?;
        let git = sources.database_dir.join("git");
        match std::fs::symlink_metadata(&git) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(meta) if meta.file_type().is_dir() => {
                writer.tree(&git, skips_git, |_| ())?;
            }
            Ok(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    format!("unsupported git root {}", git.display()),
                )
                .into());
            }
        }
        writer.end_keyspace()?;
        writer.begin_keyspace(CONTENT_KEYSPACE)?;
        writer.tree(&sources.content_dir, |_| false, |_| ())?;
        writer.end_keyspace()?;
        writer.begin_keyspace(CONFIG_KEYSPACE)?;
        let config = [
            (ENV_FILE, Some(&sources.env_file)),
            (BACKENDS_FILE, sources.backends_file.as_ref()),
        ];
        for (name, path) in config {
            let Some(path) = path else { continue };
            let file = File::open(path)?;
            writer.entry_from(name.as_bytes(), file.metadata()?.len(), file)?;
        }
        writer.end_keyspace()?;
        writer.finish()?;
        Ok(())
    })
}

/// Rejects destinations inside any captured tree of `roots` before anything is created there.
pub(crate) fn check_target_path(roots: &[&Path], target: &Path) -> Result<(), BackupError> {
    let parent = match target.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let resolved_parent = std::fs::canonicalize(parent)?;
    for root in roots {
        let Ok(resolved_root) = std::fs::canonicalize(root) else {
            continue;
        };
        if resolved_parent.starts_with(&resolved_root) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "target {} lies inside captured source {}",
                    target.display(),
                    root.display()
                ),
            )
            .into());
        }
    }
    Ok(())
}

/// Refuses an empty content folder while the node store `main` names files in it, as below a volume
/// that is not mounted. The stored locations name the folder as the node sees it.
fn check_content(sources: &BundleSources, main: &Database) -> Result<(), BackupError> {
    if std::fs::read_dir(&sources.content_dir)?.next().is_some() {
        return Ok(());
    }
    let mut vars = HashMap::new();
    for (name, value) in (dotenvy::from_path_iter(&sources.env_file))
        .map_err(std::io::Error::other)?
        .flatten()
    {
        // The node keeps the first of a repeated setting.
        vars.entry(name).or_insert(value);
    }
    // The names of a setting, the present one first, as the node reads them.
    let set = |names: [&str; 2]| {
        let mut values = names.iter().filter_map(|name| vars.get(*name));
        values.find(|value| !value.trim().is_empty())
    };
    let named = (set(["CONTENT_DIR", "BLOB_ROOT"]).map(PathBuf::from)).or_else(|| {
        set(["DATABASE_DIR", "STORAGE_PATH"]).map(|folder| content_root(Path::new(folder)))
    });
    let roots = [Some(sources.content_dir.clone()), named];
    let names = main.keyspace_names()?;
    for name in [BLOB_LOCATIONS_KEYSPACE, PENDING_LOCATION_KEYSPACE] {
        // Opening a missing keyspace would create it.
        if !names.iter().any(|held| held == name) {
            continue;
        }
        let rows = main.keyspace(name, KeyspaceOptions::default())?;
        for entry in main.snapshot().iter(&rows) {
            let location = BackendLocation::from_bytes(&entry.value()?);
            if location.is_ok_and(|location| roots.contains(&Some(location.root.into()))) {
                let unmounted = format!(
                    "content folder {} is empty, but the node stores files in it; mount it first",
                    sources.content_dir.display()
                );
                return Err(std::io::Error::new(std::io::ErrorKind::NotFound, unmounted).into());
            }
        }
    }
    Ok(())
}

/// Opens the database of a stopped node only for reads. It is locked while it is open, so this
/// fails on a running node and keeps the node from starting.
pub(crate) fn open_node(database_dir: &Path, craqle_path: &Path) -> Result<Database, BackupError> {
    refuse_old_stores(database_dir, craqle_path)?;
    let main = open_stopped(database_dir, OpenOptions::new().read_only(true))?;
    if main.keyspace_names()?.is_empty() {
        return Err(BackupError::InvalidStructure("node store has no keyspaces"));
    }
    refuse_retired(&main)?;
    Ok(main)
}

/// Refuses a node with a database of an earlier release beside its own, whose rows a command on
/// the node database would miss.
pub(crate) fn refuse_old_stores(
    database_dir: &Path,
    craqle_path: &Path,
) -> Result<(), commonstorage::Error> {
    for folder in [
        database_dir.join("document-sync"),
        craqle_path.join("store"),
    ] {
        if DatabaseKind::detect(&folder)?.is_some() {
            let message = format!(
                "{} holds a database of an earlier release, which this command does not read: \
                 {NO_UPGRADE}",
                folder.display()
            );
            return Err(commonstorage::Error::new(ErrorKind::Unsupported, message));
        }
    }
    Ok(())
}

/// Refuses a node database with rows of an earlier release that no code reads any more.
pub(crate) fn refuse_retired(main: &Database) -> Result<(), commonstorage::Error> {
    for name in RETIRED_KEYSPACES {
        let rows = main.existing_keyspace(name)?;
        if !rows.map_or(Ok(true), |rows| rows.is_empty())? {
            let message = format!("the rows in {name} are of an earlier release: {NO_UPGRADE}");
            return Err(commonstorage::Error::new(ErrorKind::Unsupported, message));
        }
    }
    Ok(())
}

/// The node id of the identity record in the node store `main`.
pub(crate) fn node_id(main: &Database) -> Result<[u8; 32], BackupError> {
    let state = node_state(main).map_err(std::io::Error::other)?;
    let state = state.ok_or(BackupError::InvalidStructure(
        "the node store holds no node identity",
    ))?;
    Ok(*iroh::SecretKey::from_bytes(&state.net_secret_key)
        .public()
        .as_bytes())
}

/// Where a restored bundle's local blobs go: the default `CONTENT_DIR` of the restored node.
pub(crate) fn content_root(target: &Path) -> PathBuf {
    target.join("blobstore")
}

/// Where a restored bundle's `.env` and `backends.toml` go.
pub(crate) fn config_root(target: &Path) -> PathBuf {
    target.join("config")
}

/// Refuses a restored bundle that misses a section or its `.env`, or whose identity record in
/// `main` names another node than its manifest `node`.
pub(crate) fn check_bundle(
    kinds: &BTreeSet<&str>,
    node: Option<&[u8]>,
    target: &Path,
    main: &Database,
) -> Result<(), BackupError> {
    let required = [MAIN_PREFIX, GIT_KEYSPACE, CONTENT_KEYSPACE, CONFIG_KEYSPACE];
    if required.into_iter().any(|kind| !kinds.contains(kind)) {
        return Err(BackupError::InvalidStructure("the bundle misses a section"));
    }
    if !config_root(target).join(ENV_FILE).is_file() {
        return Err(BackupError::InvalidStructure(
            "the bundle misses its .env file",
        ));
    }
    if node != Some(&node_id(main)?[..]) {
        return Err(BackupError::InvalidStructure(
            "the bundle manifest names another node than its identity record",
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "bundle_tests.rs"]
pub(crate) mod tests;
