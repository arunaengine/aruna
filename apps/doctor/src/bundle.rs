//! Writes a quiesced bundle of a stopped node: its stores, Git repositories, local blobs,
//! configuration and identity in one checked file, and checks a restored bundle is whole.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::backup::publish_file;
use crate::error::CliError;
use crate::repair::node_layout::open_stopped;
use crate::repair::node_state;
use crate::storage::unix_now;
use aruna_storage::snapshot::{GIT_KEYSPACE, PREFIXES};
use commonstorage::backup::{BackupError, BackupStats, BackupWriter};
use commonstorage::{Database, DatabaseKind, ErrorKind, OpenOptions};
use std::collections::BTreeSet;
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

/// The files of one stopped node that a bundle covers.
pub struct BundleSources {
    pub database_dir: PathBuf,
    /// The Craqle metadata store root (`CRAQLE_STORAGE_PATH`).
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

/// Writes the bundle of a stopped node to the new file `target`. Its stores stay open, and so
/// locked, until the file is published; a running node holds them and fails the bundle.
pub fn write_bundle(
    sources: &BundleSources,
    target: &Path,
) -> Result<(u64, BackupStats), BackupError> {
    let metadata = sources.craqle_path.join("store");
    let stores = open_stores([&sources.database_dir, &metadata])?;
    let node = node_id(&stores[0])?;
    if !sources.content_dir.is_dir() {
        let missing = format!(
            "content folder {} is missing",
            sources.content_dir.display()
        );
        return Err(std::io::Error::new(std::io::ErrorKind::NotFound, missing).into());
    }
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
        for (store, prefix) in stores.iter().zip(PREFIXES) {
            writer.database(store, prefix)?;
        }
        writer.begin_keyspace(GIT_KEYSPACE)?;
        let git = sources.database_dir.join("git");
        match std::fs::symlink_metadata(&git) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(meta) if meta.file_type().is_dir() => {
                writer.tree(&git, |name| name.ends_with(".lock"), |_| ())?;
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

/// Opens the node and metadata stores in `PREFIXES` order, only for reads. Each is locked while it
/// is open, so this fails on a running node and keeps the node from starting.
pub(crate) fn open_stores(folders: [&Path; 2]) -> Result<[Database; 2], BackupError> {
    refuse_old_sync(folders[0])?;
    let open = |path: &Path| {
        let store = open_stopped(path, OpenOptions::new().read_only(true))?;
        if store.keyspace_names()?.is_empty() {
            return Err(BackupError::InvalidStructure("node store has no keyspaces"));
        }
        Ok(store)
    };
    let [main, metadata] = folders;
    Ok([open(main)?, open(metadata)?])
}

/// Refuses a node folder with the separate document sync database of an earlier release, whose
/// rows a command on the node database would miss.
pub(crate) fn refuse_old_sync(database_dir: &Path) -> Result<(), commonstorage::Error> {
    let folder = database_dir.join("document-sync");
    if DatabaseKind::detect(&folder)?.is_none() {
        return Ok(());
    }
    let message = format!(
        "{} holds the document sync database of an earlier release, which this command cannot \
         read; use aruna-doctor of that release",
        folder.display()
    );
    Err(commonstorage::Error::new(ErrorKind::Unsupported, message))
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
    let required = PREFIXES
        .into_iter()
        .chain([GIT_KEYSPACE, CONTENT_KEYSPACE, CONFIG_KEYSPACE]);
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
