//! Downloads, verifies and unpacks the portal web artifact and reports its install status.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Windows offers the move that refuses an existing target only as a Win32 call.
#![cfg_attr(windows, allow(unsafe_code))]

use crate::PortalArtifactConfig;
use aruna_core::extra_roots::ExtraRoots;
use aruna_wire::info::PortalStatus;
use chrono::{SecondsFormat, Utc};
use flate2::read::GzDecoder;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::ffi::OsString;
use std::fs;
use std::io::{self, Cursor, Read};
use std::path::{Component, Path, PathBuf, Prefix};
use std::time::{SystemTime, UNIX_EPOCH};
use tar::Archive;
use thiserror::Error;

const MANIFEST_FILE: &str = "portal-manifest.json";
const CHECKSUM_FILE: &str = "aruna-portal-dist.tar.gz.sha256";
/// Marks a recovery directory this installer created; the old portal waits beside it.
const BACKUP_MARKER: &str = "aruna-portal-backup";
const BACKUP_DIR: &str = "portal";
/// Bounds of one portal download, so a stalled or oversized answer cannot hang or exhaust a node.
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const DOWNLOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
const MAX_ARTIFACT_BYTES: usize = 256 << 20;
const MAX_CHECKSUM_BYTES: usize = 4 << 10;
/// Unpacked tar stream bytes and entries an archive may have, so a small download cannot
/// expand without bound.
const MAX_EXTRACT_BYTES: u64 = 512 << 20;
const MAX_ARCHIVE_ENTRIES: usize = 16_384;

pub async fn update_artifact(
    config: PortalArtifactConfig,
    roots: &ExtraRoots,
) -> Result<PortalStatus, PortalArtifactError> {
    download_and_install(config, roots).await
}

/// The installed artifact, or a fresh install of it; a failure is reported in the status.
pub async fn prepare_artifact_status(
    config: PortalArtifactConfig,
    roots: &ExtraRoots,
) -> PortalStatus {
    let mut cache_error = None;
    let cached = config.clone();
    let existing = tokio::task::spawn_blocking(move || load_existing_status(&cached))
        .await
        .unwrap_or_else(|error| Err(error.into()));
    match existing {
        Ok(Some(status)) => return status,
        Ok(None) => {}
        Err(error) => cache_error = Some(error.to_string()),
    }

    match download_and_install(config.clone(), roots).await {
        Ok(status) => status,
        Err(error) => {
            let mut status = artifact_status_base(&config, false);
            status.last_error = Some(match cache_error {
                Some(cache_error) => {
                    format!(
                        "cached portal artifact is invalid: {cache_error}; update failed: {error}"
                    )
                }
                None => error.to_string(),
            });
            status
        }
    }
}

async fn download_and_install(
    config: PortalArtifactConfig,
    roots: &ExtraRoots,
) -> Result<PortalStatus, PortalArtifactError> {
    let artifact_url = config
        .artifact_url
        .clone()
        .ok_or(PortalArtifactError::MissingArtifactUrl)?;
    // A directory that the portal must not replace is refused before the download.
    let target = portal_dir(&config);
    tokio::task::spawn_blocking(move || {
        validate_install_target(&target)?;
        existing_install(&target)
    })
    .await??;
    let client = reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(DOWNLOAD_TIMEOUT)
        .tls_certs_merge(roots.parsed(reqwest::Certificate::from_der)?)
        .build()?;
    let checksum_file =
        download_checksum_file(&client, &artifact_url, config.artifact_sha256.as_deref()).await?;

    let response = client.get(&artifact_url).send().await?;
    if !response.status().is_success() {
        return Err(PortalArtifactError::HttpStatus(response.status().as_u16()));
    }
    let bytes = read_capped(response, MAX_ARTIFACT_BYTES).await?;
    verify_sha256(&bytes, &checksum_file.checksum)?;
    let fetched_at = current_timestamp();

    tokio::task::spawn_blocking(move || {
        install_verified_artifact(&config, &bytes, checksum_file, fetched_at)
    })
    .await?
}

async fn download_checksum_file(
    client: &reqwest::Client,
    artifact_url: &str,
    pinned_checksum: Option<&str>,
) -> Result<DownloadedChecksumFile, PortalArtifactError> {
    let checksum_url = format!("{artifact_url}.sha256");
    let response = client.get(&checksum_url).send().await?;
    if !response.status().is_success() {
        return Err(PortalArtifactError::ChecksumHttpStatus(
            response.status().as_u16(),
        ));
    }

    let bytes = read_capped(response, MAX_CHECKSUM_BYTES).await?;
    let checksum = parse_checksum_file(&bytes)?;
    if let Some(pinned_checksum) = pinned_checksum.map(str::to_ascii_lowercase)
        && checksum != pinned_checksum
    {
        return Err(PortalArtifactError::ChecksumSidecarMismatch {
            expected: pinned_checksum,
            actual: checksum,
        });
    }

    Ok(DownloadedChecksumFile { bytes, checksum })
}

/// The body of `response`, refused once it passes `limit` bytes.
async fn read_capped(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, PortalArtifactError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(PortalArtifactError::TooLarge(limit));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn install_verified_artifact(
    config: &PortalArtifactConfig,
    archive_bytes: &[u8],
    checksum_file: DownloadedChecksumFile,
    fetched_at: String,
) -> Result<PortalStatus, PortalArtifactError> {
    let portal_dir = portal_dir(config);
    let parent = install_parent(&portal_dir)?;
    fs::create_dir_all(&parent)?;
    let temp_dir = TempInstallDir::create(&parent)?;

    unpack_archive(archive_bytes, temp_dir.path())?;
    require_index_html(temp_dir.path())?;
    let manifest = read_manifest(temp_dir.path())?;
    write_checksum_file(temp_dir.path(), &checksum_file.bytes)?;

    // The old portal stays live until the new one replaces it, and comes back on a failure.
    let previous = previous_install(&portal_dir)?;
    let _locked = lock_install(&previous)?;
    restore_previous(&portal_dir, &previous)?;
    // The empty folder of a container image cannot be exchanged, so it makes room. A folder with
    // anything in it is never removed here.
    if !existing_install(&portal_dir)? || fs::remove_dir(&portal_dir).is_ok() {
        temp_dir.persist(&portal_dir)?;
    } else if let Err(error) = exchange_dirs(temp_dir.path(), &portal_dir) {
        if error.kind() != io::ErrorKind::Unsupported {
            return Err(error.into());
        }
        replace_portable(temp_dir, &portal_dir, &previous)?;
    }

    Ok(status_from_parts(
        config,
        true,
        Some(checksum_file.checksum),
        manifest
            .as_ref()
            .and_then(|manifest| manifest.version.clone()),
        manifest
            .as_ref()
            .and_then(|manifest| manifest.source.clone()),
        Some(fetched_at),
        None,
    ))
}

fn load_existing_status(
    config: &PortalArtifactConfig,
) -> Result<Option<PortalStatus>, PortalArtifactError> {
    let portal_dir = portal_dir(config);
    validate_install_target(&portal_dir)?;
    let previous = previous_install(&portal_dir)?;
    if owned_backup(&previous) {
        let _locked = lock_install(&previous)?;
        restore_previous(&portal_dir, &previous)?;
    }
    if !portal_dir.join("index.html").is_file() {
        return Ok(None);
    }

    Ok(Some(installed_status(config, &portal_dir)))
}

fn installed_status(config: &PortalArtifactConfig, dir: &Path) -> PortalStatus {
    let manifest = read_manifest(dir).ok().flatten();
    let checksum = read_checksum_file(dir).or_else(|| config.artifact_sha256.clone());
    let version = manifest
        .as_ref()
        .and_then(|manifest| manifest.version.clone());
    let source = manifest
        .as_ref()
        .and_then(|manifest| manifest.source.clone());
    let fetched_at = manifest
        .as_ref()
        .and_then(|manifest| manifest.fetched_at.clone());

    status_from_parts(config, true, checksum, version, source, fetched_at, None)
}

pub fn artifact_status_base(config: &PortalArtifactConfig, installed: bool) -> PortalStatus {
    status_from_parts(
        config,
        installed,
        config.artifact_sha256.clone(),
        None,
        None,
        None,
        None,
    )
}

fn status_from_parts(
    config: &PortalArtifactConfig,
    installed: bool,
    checksum: Option<String>,
    version: Option<String>,
    source: Option<String>,
    fetched_at: Option<String>,
    last_error: Option<String>,
) -> PortalStatus {
    PortalStatus {
        installed,
        mode: "artifact".to_string(),
        version,
        source,
        url: config.artifact_url.clone(),
        checksum,
        fetched_at,
        last_error,
    }
}

pub fn portal_dir(config: &PortalArtifactConfig) -> PathBuf {
    config.portal_dir.clone()
}

fn install_parent(path: &Path) -> Result<PathBuf, PortalArtifactError> {
    validate_install_target(path)?;

    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .or_else(|| {
            if path.is_relative() {
                Some(PathBuf::from("."))
            } else {
                None
            }
        })
        .ok_or_else(|| PortalArtifactError::InvalidPortalDirectory(path.to_path_buf()))
}

fn validate_install_target(path: &Path) -> Result<(), PortalArtifactError> {
    if path.as_os_str().is_empty() {
        return Err(PortalArtifactError::InvalidPortalDirectory(
            path.to_path_buf(),
        ));
    }

    let mut normal_components = 0;
    for component in path.components() {
        match component {
            Component::Normal(_) => normal_components += 1,
            Component::CurDir | Component::RootDir => {}
            Component::Prefix(prefix)
                if path.is_absolute() && matches!(prefix.kind(), Prefix::Disk(_)) => {}
            Component::ParentDir | Component::Prefix(_) => {
                return Err(PortalArtifactError::InvalidPortalDirectory(
                    path.to_path_buf(),
                ));
            }
        }
    }

    if normal_components == 0 || path.has_root() && normal_components == 1 {
        return Err(PortalArtifactError::InvalidPortalDirectory(
            path.to_path_buf(),
        ));
    }

    Ok(())
}

/// Answers whether an installed portal is at `path`; anything else there is refused.
fn existing_install(path: &Path) -> Result<bool, PortalArtifactError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() && can_replace_dir(path)? => Ok(true),
        Ok(_) => Err(PortalArtifactError::InvalidPortalDirectory(
            path.to_path_buf(),
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// The one recovery directory where a portable replacement keeps the old portal of `path`.
fn previous_install(path: &Path) -> Result<PathBuf, PortalArtifactError> {
    let name = path
        .file_name()
        .ok_or_else(|| PortalArtifactError::InvalidPortalDirectory(path.to_path_buf()))?;
    let mut previous = OsString::from(".");
    previous.push(name);
    previous.push(".previous");
    Ok(path.with_file_name(previous))
}

/// Puts the old portal back when an interrupted replacement left `path` missing.
fn restore_previous(path: &Path, previous: &Path) -> Result<(), PortalArtifactError> {
    let backup = previous.join(BACKUP_DIR);
    if fs::symlink_metadata(path).is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
        && owned_backup(previous)
        && fs::symlink_metadata(&backup).is_ok_and(|metadata| metadata.is_dir())
    {
        rename_new(&backup, path)?;
        let _ = fs::remove_dir_all(previous);
    }
    Ok(())
}

/// Answers whether this installer created the recovery directory `previous`.
fn owned_backup(previous: &Path) -> bool {
    fs::symlink_metadata(previous).is_ok_and(|metadata| metadata.is_dir())
        && fs::symlink_metadata(previous.join(BACKUP_MARKER))
            .is_ok_and(|metadata| metadata.is_file())
}

/// Holds the install lock of the portal whose recovery directory is `previous` until the file
/// closes or the process exits, so recovery and replacement run one at a time across processes.
fn lock_install(previous: &Path) -> io::Result<fs::File> {
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(previous.with_extension("lock"))?;
    file.lock()?;
    Ok(file)
}

/// Publishes the marked recovery directory `previous` whole with one rename of a staged copy, so
/// an interrupted claim leaves no unmarked directory there; another directory there stays.
fn claim_backup(previous: &Path) -> Result<(), PortalArtifactError> {
    if owned_backup(previous) {
        fs::remove_dir_all(previous)?;
    }
    let taken = || PortalArtifactError::InvalidPortalDirectory(previous.to_path_buf());
    if fs::symlink_metadata(previous).is_ok() {
        return Err(taken());
    }
    let staged = TempInstallDir::create(&install_parent(previous)?)?;
    fs::File::create_new(staged.path().join(BACKUP_MARKER))?;
    staged
        .persist(previous)
        .map_err(|error| match error.kind() {
            io::ErrorKind::AlreadyExists | io::ErrorKind::DirectoryNotEmpty => taken(),
            _ => error.into(),
        })
}

/// Swaps the new portal into `target` in one step; the old one is left at `staged`. A file
/// system without an exchange answers `Unsupported`.
#[cfg(not(windows))]
fn exchange_dirs(staged: &Path, target: &Path) -> io::Result<()> {
    use rustix::io::Errno;
    rustix::fs::renameat_with(
        rustix::fs::CWD,
        staged,
        rustix::fs::CWD,
        target,
        rustix::fs::RenameFlags::EXCHANGE,
    )
    .map_err(|error| {
        match [Errno::INVAL, Errno::NOSYS, Errno::NOTSUP, Errno::OPNOTSUPP].contains(&error) {
            true => io::Error::from(io::ErrorKind::Unsupported),
            false => io::Error::from(error),
        }
    })
}

#[cfg(windows)]
fn exchange_dirs(_staged: &Path, _target: &Path) -> io::Result<()> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}

/// Renames `from` to `to` only while nothing is at `to`. A file system that cannot refuse a
/// replacement fails the rename instead of replacing.
#[cfg(not(windows))]
fn rename_new(from: &Path, to: &Path) -> io::Result<()> {
    let flags = rustix::fs::RenameFlags::NOREPLACE;
    rustix::fs::renameat_with(rustix::fs::CWD, from, rustix::fs::CWD, to, flags)
        .map_err(io::Error::from)
}

/// Without `MOVEFILE_REPLACE_EXISTING` the move refuses any entry at `to`. Both operands are
/// spelled under the canonical parent of `to`, an extended-length path past the legacy limit.
#[cfg(windows)]
fn rename_new(from: &Path, to: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    let parent = to.parent().unwrap_or(Path::new(""));
    let base = match parent.as_os_str().is_empty() {
        true => fs::canonicalize(".")?,
        false => fs::canonicalize(parent)?,
    };
    let wide = |path: &Path| -> io::Result<Vec<u16>> {
        let rest = path
            .strip_prefix(parent)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        Ok(base
            .join(rest)
            .as_os_str()
            .encode_wide()
            .chain(Some(0))
            .collect())
    };
    let (from, to) = (wide(from)?, wide(to)?);
    // SAFETY: both names are nul-terminated UTF-16 buffers that live past the call, and
    // `MoveFileExW` keeps no pointer to them once it returns.
    let moved = unsafe {
        windows_sys::Win32::Storage::FileSystem::MoveFileExW(from.as_ptr(), to.as_ptr(), 0)
    };
    match moved {
        0 => Err(io::Error::last_os_error()),
        _ => Ok(()),
    }
}

/// Replaces `target` with two renames for file systems without an exchange.
fn replace_portable(
    staged: TempInstallDir,
    target: &Path,
    previous: &Path,
) -> Result<(), PortalArtifactError> {
    let backup = previous.join(BACKUP_DIR);
    // After a failed rollback the backup holds the only usable old portal; keep it.
    if owned_backup(previous)
        && backup.join("index.html").is_file()
        && !target.join("index.html").is_file()
    {
        return Err(PortalArtifactError::BackupKept {
            backup,
            target: target.to_path_buf(),
        });
    }
    claim_backup(previous)?;
    if let Err(error) = fs::rename(target, &backup) {
        let _ = fs::remove_dir_all(previous);
        return Err(error.into());
    }
    if let Err(install) = staged.persist(target) {
        return Err(restore_backup(previous, target, install));
    }
    // A backup that stays behind is removed by the next replacement.
    let _ = fs::remove_dir_all(previous);
    Ok(())
}

/// Moves the old portal from the recovery directory `previous` back to the vacant `target`
/// after a failed install. An entry that took `target` meanwhile stays, and so does the backup.
fn restore_backup(previous: &Path, target: &Path, install: io::Error) -> PortalArtifactError {
    let backup = previous.join(BACKUP_DIR);
    match rename_new(&backup, target) {
        Ok(()) => {
            let _ = fs::remove_dir_all(previous);
            install.into()
        }
        Err(restore) => PortalArtifactError::RollbackFailed {
            backup,
            install,
            restore,
        },
    }
}

fn can_replace_dir(path: &Path) -> io::Result<bool> {
    if fs::symlink_metadata(path.join(CHECKSUM_FILE))
        .map(|metadata| metadata.is_file())
        .unwrap_or(false)
    {
        return Ok(true);
    }

    match fs::read_dir(path)?.next() {
        Some(Ok(_)) => Ok(false),
        Some(Err(error)) => Err(error),
        None => Ok(true),
    }
}

fn verify_sha256(bytes: &[u8], expected: &str) -> Result<(), PortalArtifactError> {
    let actual = hex::encode(Sha256::digest(bytes));
    if actual != expected {
        return Err(PortalArtifactError::ChecksumMismatch {
            expected: expected.to_string(),
            actual,
        });
    }
    Ok(())
}

fn unpack_archive(archive_bytes: &[u8], dest: &Path) -> Result<(), PortalArtifactError> {
    unpack_bounded(archive_bytes, dest, MAX_EXTRACT_BYTES, MAX_ARCHIVE_ENTRIES)
}

/// Unpacks at most `max_bytes` of decompressed tar stream, which bounds every file whatever
/// its header claims, and at most `max_entries` entries.
fn unpack_bounded(
    archive_bytes: &[u8],
    dest: &Path,
    max_bytes: u64,
    max_entries: usize,
) -> Result<(), PortalArtifactError> {
    let decoder = GzDecoder::new(Cursor::new(archive_bytes)).take(max_bytes.saturating_add(1));
    let mut archive = Archive::new(decoder);
    let unpacked = unpack_entries(&mut archive, dest, max_entries);
    // Reading the extra byte means the stream is too large, whatever error it caused.
    if archive.into_inner().limit() == 0 {
        return Err(PortalArtifactError::ArchiveTooLarge(max_bytes));
    }
    unpacked
}

fn unpack_entries<R: Read>(
    archive: &mut Archive<R>,
    dest: &Path,
    max_entries: usize,
) -> Result<(), PortalArtifactError> {
    for (index, entry) in archive.entries()?.enumerate() {
        if index >= max_entries {
            return Err(PortalArtifactError::TooManyEntries(max_entries));
        }
        let mut entry = entry?;
        let raw_path = entry.path()?.into_owned();
        let entry_type = entry.header().entry_type();
        let Some(relative_path) = safe_archive_path(&raw_path)? else {
            if entry_type.is_dir() {
                continue;
            }

            return Err(PortalArtifactError::UnsafeArchivePath {
                path: raw_path.display().to_string(),
                reason: "empty paths are not allowed".to_string(),
            });
        };
        if entry_type.is_symlink() || entry_type.is_hard_link() {
            return Err(PortalArtifactError::ArchiveLink(
                raw_path.display().to_string(),
            ));
        }

        let target = dest.join(relative_path);
        if entry_type.is_dir() {
            fs::create_dir_all(&target)?;
        } else if entry_type.is_file() {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            entry.unpack(&target)?;
        } else {
            return Err(PortalArtifactError::UnsupportedArchiveEntry {
                path: raw_path.display().to_string(),
                entry_type: format!("{entry_type:?}"),
            });
        }
    }

    Ok(())
}

fn safe_archive_path(path: &Path) -> Result<Option<PathBuf>, PortalArtifactError> {
    let mut relative = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => relative.push(part),
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(PortalArtifactError::UnsafeArchivePath {
                    path: path.display().to_string(),
                    reason: "parent directory components are not allowed".to_string(),
                });
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(PortalArtifactError::UnsafeArchivePath {
                    path: path.display().to_string(),
                    reason: "absolute paths are not allowed".to_string(),
                });
            }
        }
    }

    if relative.as_os_str().is_empty() {
        return Ok(None);
    }

    Ok(Some(relative))
}

fn require_index_html(dir: &Path) -> Result<(), PortalArtifactError> {
    if dir.join("index.html").is_file() {
        Ok(())
    } else {
        Err(PortalArtifactError::MissingIndexHtml)
    }
}

fn read_manifest(dir: &Path) -> Result<Option<PortalManifest>, PortalArtifactError> {
    read_optional_json(&dir.join(MANIFEST_FILE))
}

fn read_checksum_file(dir: &Path) -> Option<String> {
    let contents = fs::read(dir.join(CHECKSUM_FILE)).ok()?;
    parse_checksum_file(&contents).ok()
}

fn write_checksum_file(dir: &Path, contents: &[u8]) -> io::Result<()> {
    fs::write(dir.join(CHECKSUM_FILE), contents)
}

fn parse_checksum_file(contents: &[u8]) -> Result<String, PortalArtifactError> {
    let contents =
        std::str::from_utf8(contents).map_err(|_| PortalArtifactError::InvalidChecksumFile)?;
    let checksum = contents
        .split_whitespace()
        .next()
        .ok_or(PortalArtifactError::InvalidChecksumFile)?;
    if checksum.len() == 64 && checksum.chars().all(|ch| ch.is_ascii_hexdigit()) {
        Ok(checksum.to_ascii_lowercase())
    } else {
        Err(PortalArtifactError::InvalidChecksumFile)
    }
}

fn read_optional_json<T: for<'de> Deserialize<'de>>(
    path: &Path,
) -> Result<Option<T>, PortalArtifactError> {
    match fs::read_to_string(path) {
        Ok(contents) => Ok(Some(serde_json::from_str(&contents)?)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn current_timestamp() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

#[derive(Clone, Debug, Default, Deserialize)]
struct PortalManifest {
    version: Option<String>,
    source: Option<String>,
    fetched_at: Option<String>,
}

struct DownloadedChecksumFile {
    bytes: Vec<u8>,
    checksum: String,
}

struct TempInstallDir {
    path: PathBuf,
    cleanup: bool,
}

impl TempInstallDir {
    fn create(parent: &Path) -> io::Result<Self> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        for attempt in 0..100 {
            let path = parent.join(format!(".portal-{}-{now}-{attempt}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => {
                    return Ok(Self {
                        path,
                        cleanup: true,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }

        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not create unique portal artifact temp directory",
        ))
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn persist(mut self, dest: &Path) -> io::Result<()> {
        rename_new(&self.path, dest)?;
        self.cleanup = false;
        Ok(())
    }
}

impl Drop for TempInstallDir {
    fn drop(&mut self) {
        if self.cleanup {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

#[derive(Debug, Error)]
pub enum PortalArtifactError {
    #[error("portal artifact URL is required to download the portal")]
    MissingArtifactUrl,
    #[error("portal directory {0:?} cannot be replaced safely")]
    InvalidPortalDirectory(PathBuf),
    #[error("portal artifact checksum file is invalid")]
    InvalidChecksumFile,
    #[error("portal artifact checksum file mismatch: expected {expected}, got {actual}")]
    ChecksumSidecarMismatch { expected: String, actual: String },
    #[error("portal artifact checksum mismatch: expected {expected}, got {actual}")]
    ChecksumMismatch { expected: String, actual: String },
    #[error("portal artifact checksum download returned HTTP status {0}")]
    ChecksumHttpStatus(u16),
    #[error("portal artifact download returned HTTP status {0}")]
    HttpStatus(u16),
    #[error("portal artifact archive path {path:?} is unsafe: {reason}")]
    UnsafeArchivePath { path: String, reason: String },
    #[error("portal artifact archive entry {path:?} uses unsupported type {entry_type}")]
    UnsupportedArchiveEntry { path: String, entry_type: String },
    #[error("portal artifact archive entry {0:?} is a symlink or hardlink")]
    ArchiveLink(String),
    #[error("portal artifact is missing index.html")]
    MissingIndexHtml,
    #[error("portal download is larger than {0} bytes")]
    TooLarge(usize),
    #[error("portal artifact archive unpacks to more than {0} bytes")]
    ArchiveTooLarge(u64),
    #[error("portal artifact archive has more than {0} entries")]
    TooManyEntries(usize),
    #[error("portal install failed ({install}); the previous portal is kept at {backup:?}")]
    RollbackFailed {
        backup: PathBuf,
        install: io::Error,
        #[source]
        restore: io::Error,
    },
    #[error("the previous portal is kept at {backup:?}; move the entry at {target:?} away first")]
    BackupKept { backup: PathBuf, target: PathBuf },
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Reqwest(#[from] reqwest::Error),
    #[error(transparent)]
    SerdeJson(#[from] serde_json::Error),
    #[error(transparent)]
    Join(#[from] tokio::task::JoinError),
}

#[cfg(test)]
#[path = "portal_tests.rs"]
mod tests;
