//! Writes files into an owner's synced folder through a guard rechecked at rename time.
//! A conflict makes a copy instead of replacing, and a removal moves the file aside.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Windows offers the replace with backup and the move that refuses a target only as Win32 calls.
#![cfg_attr(windows, allow(unsafe_code))]

use aruna_core::errors::StagingSourceError;
use aruna_core::events::{LocalFileEvent, LocalFileRefusal};
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::execution::offered_directory::{FileStat, weak_fingerprint};
use aruna_core::structs::synced_folder::{SYNC_TRASH_DIR, WriteGuard};
use bytes::Bytes;
use futures::StreamExt;
use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::io::AsyncWriteExt;
use ulid::Ulid;

use crate::fs_source::{
    KEPT_DIR, MAX_COPY_ATTEMPTS, SPOOL_DIR, SPOOL_GRACE, canonical_root, jailed_file, map_io_error,
};
use crate::walk::join_path;

/// Why a spooled file could not be published. A refusal is the owner's data
/// winning; a failure is this node's problem.
enum PlaceError {
    Refused(LocalFileRefusal),
    Failed(String),
    /// The target name is longer than the file system accepts for one component.
    TooLong,
    /// The owner's displaced bytes could not be put aside and stay at this path,
    /// which must survive the cleanup of a failed write.
    Kept(PathBuf),
}

/// One fully written temporary file, and the identity of the bytes it holds.
/// Its weak fingerprint is not the published file's: publishing moves the name,
/// which moves the change time, so the fingerprint is read at the target.
struct Spooled {
    path: PathBuf,
    blake3: [u8; 32],
    size: u64,
}

/// Writes one file into a synced folder, replacing an existing file only while
/// it still satisfies `guard`. The guard is checked immediately before the
/// rename, so bytes that changed since the operation decided are preserved.
pub(crate) async fn write_guarded(
    root: &str,
    relative: &str,
    guard: &WriteGuard,
    blob: BackendStream<Result<Bytes, StreamError>>,
) -> LocalFileEvent {
    let (_, target) = match jailed_target(root, relative).await {
        Ok(resolved) => resolved,
        Err(event) => return event,
    };
    let spooled = match spool_file(root, blob).await {
        Ok(spooled) => spooled,
        Err(message) => return LocalFileEvent::Error { message },
    };
    let placed = match guard {
        WriteGuard::MustNotExist => place_new(&spooled.path, &target),
        // The weak fingerprint is the operation's own pre-check; what the
        // adapter re-verifies under the swap is the strong hash.
        WriteGuard::MatchesBase { blake3, .. } => match kept_file(root, relative).await {
            Ok(kept) => {
                let placed = exchange_guarded(&spooled, &kept.path, &target, blake3).await;
                prune_kept(&kept.path, relative).await;
                placed
            }
            Err(message) => Err(PlaceError::Failed(message)),
        },
    };
    finish_write(spooled, placed, &target, |fingerprint, spooled| {
        LocalFileEvent::Written {
            fingerprint,
            blake3: spooled.blake3,
            size: spooled.size,
        }
    })
    .await
}

/// Adds the incoming bytes beside the file under a free conflicted-copy name.
/// The owner's own file is never opened for writing.
pub(crate) async fn write_conflicted(
    root: &str,
    relative: &str,
    at_ms: u64,
    blob: BackendStream<Result<Bytes, StreamError>>,
) -> LocalFileEvent {
    let (parent, _) = match jailed_target(root, relative).await {
        Ok(resolved) => resolved,
        Err(event) => return event,
    };
    let spooled = match spool_file(root, blob).await {
        Ok(spooled) => spooled,
        Err(message) => return LocalFileEvent::Error { message },
    };
    let placed = place_copy(&spooled.path, &parent, relative, &conflict_stamp(at_ms));
    let chosen = placed.as_ref().cloned().unwrap_or_default();
    let published = parent.join(&chosen);
    let relative = sibling_path(relative, &chosen);
    finish_write(
        spooled,
        placed.map(drop),
        &published,
        move |fingerprint, spooled| LocalFileEvent::Copied {
            relative: relative.clone(),
            fingerprint,
            blake3: spooled.blake3,
            size: spooled.size,
        },
    )
    .await
}

/// Answers the placement outcome and removes the spool when it did not publish.
/// The fingerprint is read at the published path, in the same stable read that
/// checks its bytes, because the rename moves the change time a spool carries.
async fn finish_write(
    spooled: Spooled,
    placed: Result<(), PlaceError>,
    published: &Path,
    written: impl FnOnce(String, &Spooled) -> LocalFileEvent,
) -> LocalFileEvent {
    match placed {
        // The hash answers for the spool's bytes, so it is only reported with a
        // file that still has exactly those bytes.
        Ok(()) => match hash_stable(published).await {
            Ok((fingerprint, blake3, _)) if blake3 == spooled.blake3 => {
                written(fingerprint, &spooled)
            }
            _ => LocalFileEvent::Error {
                message: "the published file is not the one that was written".to_string(),
            },
        },
        Err(PlaceError::Kept(path)) => LocalFileEvent::Error {
            message: format!(
                "the displaced local file could not be put aside and was kept at {}",
                path.display()
            ),
        },
        Err(PlaceError::Refused(reason)) => {
            let _ = tokio::fs::remove_file(&spooled.path).await;
            LocalFileEvent::Refused { reason }
        }
        Err(PlaceError::Failed(message)) => {
            let _ = tokio::fs::remove_file(&spooled.path).await;
            LocalFileEvent::Error { message }
        }
        Err(PlaceError::TooLong) => {
            let _ = tokio::fs::remove_file(&spooled.path).await;
            LocalFileEvent::Error {
                message: TOO_LONG.to_string(),
            }
        }
    }
}

/// Moves one file into the folder's trash. A removal is never an unlink: the
/// bytes stay on the owner's disk until the owner removes them.
pub(crate) async fn move_aside(root: &str, relative: &str, guard: &WriteGuard) -> LocalFileEvent {
    let resolved_root = match canonical_root(root).await {
        Ok(root) => root,
        Err(error) => {
            return LocalFileEvent::Error {
                message: error.to_string(),
            };
        }
    };
    match jailed_file(root, relative).await {
        Ok(_) => {}
        Err(StagingSourceError::NotFound) => {
            return LocalFileEvent::Refused {
                reason: LocalFileRefusal::Missing,
            };
        }
        Err(StagingSourceError::AccessDenied) => {
            return LocalFileEvent::Refused {
                reason: LocalFileRefusal::Escaped,
            };
        }
        Err(error) => {
            return LocalFileEvent::Error {
                message: error.to_string(),
            };
        }
    }
    let resolved = resolved_root.join(relative);
    if let WriteGuard::MatchesBase {
        fingerprint,
        blake3,
    } = guard
    {
        // The owner asked to remove exactly these bytes; anything else stays.
        match hash_stable(&resolved).await {
            Ok((current, hash, _)) if current == *fingerprint && hash == *blake3 => {}
            Ok(_) => {
                return LocalFileEvent::Refused {
                    reason: LocalFileRefusal::Drifted,
                };
            }
            Err(_) => {
                return LocalFileEvent::Refused {
                    reason: LocalFileRefusal::Drifted,
                };
            }
        }
    }
    let trashed = format!("{SYNC_TRASH_DIR}/{relative}");
    let (parent, _) = match jailed_target(root, &trashed).await {
        Ok(resolved) => resolved,
        Err(event) => return event,
    };
    let source = resolved;
    for attempt in 1..=MAX_COPY_ATTEMPTS {
        let candidate = suffixed_name(relative, attempt);
        let destination = parent.join(&candidate);
        match place_new(&source, &destination) {
            Ok(()) => {
                let to = sibling_path(&trashed, &candidate);
                return finish_move(&source, &destination, to, guard).await;
            }
            Err(PlaceError::Refused(LocalFileRefusal::Exists)) => continue,
            Err(PlaceError::Refused(reason)) => return LocalFileEvent::Refused { reason },
            Err(PlaceError::Failed(message)) => return LocalFileEvent::Error { message },
            Err(PlaceError::TooLong) => {
                let message = TOO_LONG.to_string();
                return LocalFileEvent::Error { message };
            }
            Err(PlaceError::Kept(path)) => {
                let message = format!("the file was kept at {}", path.display());
                return LocalFileEvent::Error { message };
            }
        }
    }
    LocalFileEvent::Refused {
        reason: LocalFileRefusal::Exists,
    }
}

/// Checks a trashed file against `guard`; a newer edit that raced the move goes back.
async fn finish_move(
    source: &Path,
    moved: &Path,
    to: String,
    guard: &WriteGuard,
) -> LocalFileEvent {
    let WriteGuard::MatchesBase { blake3, .. } = guard else {
        return LocalFileEvent::Moved { to };
    };
    let regular = tokio::fs::symlink_metadata(moved)
        .await
        .is_ok_and(|entry| entry.is_file());
    if regular && holds_hash(moved, blake3).await {
        return LocalFileEvent::Moved { to };
    }
    match put_back(moved, source).await {
        PlaceError::Refused(reason) => LocalFileEvent::Refused { reason },
        PlaceError::Kept(path) => LocalFileEvent::Error {
            message: format!("the file was kept at {}", path.display()),
        },
        PlaceError::Failed(message) => LocalFileEvent::Error { message },
        PlaceError::TooLong => LocalFileEvent::Error {
            message: TOO_LONG.to_string(),
        },
    }
}

/// The stable identity of one file: its weak fingerprint and its blake3, read
/// as one observation and refused when the file moved underneath the read.
pub(crate) async fn hash_local(root: &str, relative: &str) -> LocalFileEvent {
    let file = match crate::fs_source::open_file(root, relative).await {
        Ok(file) => file,
        Err(StagingSourceError::NotFound) => {
            return LocalFileEvent::Refused {
                reason: LocalFileRefusal::Missing,
            };
        }
        Err(StagingSourceError::AccessDenied) => {
            return LocalFileEvent::Refused {
                reason: LocalFileRefusal::Escaped,
            };
        }
        Err(error) => {
            return LocalFileEvent::Error {
                message: error.to_string(),
            };
        }
    };
    match hash_file(file).await {
        Ok((fingerprint, blake3, size)) => LocalFileEvent::Hashed {
            fingerprint,
            blake3,
            size,
        },
        Err(error) => LocalFileEvent::Error {
            message: error.to_string(),
        },
    }
}

/// Resolves the directory a write lands in, creating missing directories under
/// the root, and refuses anything that resolves outside it.
async fn jailed_target(root: &str, relative: &str) -> Result<(PathBuf, PathBuf), LocalFileEvent> {
    let escaped = LocalFileEvent::Refused {
        reason: LocalFileRefusal::Escaped,
    };
    let root = canonical_root(root)
        .await
        .map_err(|error| LocalFileEvent::Error {
            message: error.to_string(),
        })?;
    let candidate = Path::new(relative);
    if candidate.is_absolute()
        || candidate
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(escaped);
    }
    let Some(name) = candidate.file_name() else {
        return Err(escaped);
    };
    let parent = match candidate.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new(""),
    };
    // Directories are created only after the deepest existing ancestor is
    // jailed inside the root, so a link on the way out is never followed.
    let anchor = jailed_ancestor(&root, parent).await?;
    if !anchor.starts_with(&root) {
        return Err(escaped);
    }
    let parent = root.join(parent);
    tokio::fs::create_dir_all(&parent)
        .await
        .map_err(|error| LocalFileEvent::Error {
            message: error.to_string(),
        })?;
    let parent = tokio::fs::canonicalize(&parent)
        .await
        .map_err(|error| LocalFileEvent::Error {
            message: error.to_string(),
        })?;
    if !parent.starts_with(&root) {
        return Err(escaped);
    }
    Ok((parent.clone(), parent.join(name)))
}

/// Resolves the deepest existing directory of `relative` under `root`, refusing
/// a symlink anywhere along the way. Every component that does exist must be a
/// real directory inside the root before anything is created.
async fn jailed_ancestor(root: &Path, relative: &Path) -> Result<PathBuf, LocalFileEvent> {
    let escaped = LocalFileEvent::Refused {
        reason: LocalFileRefusal::Escaped,
    };
    let mut anchor = root.to_path_buf();
    for component in relative.components() {
        let Component::Normal(part) = component else {
            return Err(escaped);
        };
        let next = anchor.join(part);
        match tokio::fs::symlink_metadata(&next).await {
            // A link component is refused rather than resolved: a write must
            // never follow one, even one that stays inside the root.
            Ok(metadata) if metadata.file_type().is_symlink() => return Err(escaped),
            Ok(metadata) if metadata.is_dir() => anchor = next,
            Ok(_) => return Err(escaped),
            // The rest of the path does not exist yet, so the anchor is final.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
            Err(error) => {
                return Err(LocalFileEvent::Error {
                    message: error.to_string(),
                });
            }
        }
    }
    tokio::fs::canonicalize(&anchor)
        .await
        .map_err(|error| LocalFileEvent::Error {
            message: error.to_string(),
        })
}

/// Removes what a crashed write left in the spool directory. Nothing outside
/// that directory is ever touched, everything inside it is this node's own, and
/// a file young enough to belong to a write in flight is left alone.
pub(crate) async fn sweep_spool(root: &str) -> usize {
    let Ok(root) = canonical_root(root).await else {
        return 0;
    };
    let Ok(spool) = jailed_ancestor(&root, Path::new(SPOOL_DIR)).await else {
        return 0;
    };
    if spool != root.join(SPOOL_DIR) {
        return 0;
    }
    let Ok(mut reader) = tokio::fs::read_dir(spool).await else {
        return 0;
    };
    let now = std::time::SystemTime::now();
    let mut removed = 0usize;
    while let Ok(Some(entry)) = reader.next_entry().await {
        if in_flight(&entry, now).await {
            continue;
        }
        if tokio::fs::remove_file(entry.path()).await.is_ok() {
            removed += 1;
        }
    }
    removed
}

/// Whether a spool file is young enough that a concurrent pass may still be
/// writing it. An unreadable timestamp counts as in flight: the bytes are this
/// node's own either way, and the next sweep will find it again.
async fn in_flight(entry: &tokio::fs::DirEntry, now: std::time::SystemTime) -> bool {
    let Ok(metadata) = entry.metadata().await else {
        return true;
    };
    metadata.modified().ok().is_none_or(|modified| {
        // A file written after the sweep began is younger than `now`.
        now.duration_since(modified)
            .map_or(true, |age| age < SPOOL_GRACE)
    })
}

/// Streams the incoming bytes into the folder's own spool directory, so
/// publishing them is a rename inside one filesystem and no temporary file ever
/// carries a name in the owner's own tree.
async fn spool_file(
    root: &str,
    blob: BackendStream<Result<Bytes, StreamError>>,
) -> Result<Spooled, String> {
    let path = reserved_file(root, SPOOL_DIR).await?;
    match write_temp(&path, blob).await {
        Ok(spooled) => Ok(spooled),
        Err(error) => {
            let _ = tokio::fs::remove_file(&path).await;
            Err(error)
        }
    }
}

/// A fresh path in one of the folder's reserved directories, created when missing.
async fn reserved_file(root: &str, directory: &str) -> Result<PathBuf, String> {
    let relative = format!("{directory}/{}", Ulid::generate());
    let (_, path) = jailed_target(root, &relative)
        .await
        .map_err(|event| format!("reserved path refused: {event:?}"))?;
    Ok(path)
}

/// Kept ids whose write in this process has not yet disposed of or rescued them.
static WRITING: Mutex<BTreeSet<Ulid>> = Mutex::new(BTreeSet::new());

fn writing() -> MutexGuard<'static, BTreeSet<Ulid>> {
    WRITING.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One reserved kept path. Its id stays in `WRITING` until the write that owns
/// it ends, also when that write is dropped.
struct KeptSlot {
    id: Ulid,
    path: PathBuf,
}

impl Drop for KeptSlot {
    fn drop(&mut self) {
        writing().remove(&self.id);
    }
}

/// A fresh kept path that mirrors `relative` under its own id, so a restart can
/// still tell where the displaced file came from.
async fn kept_file(root: &str, relative: &str) -> Result<KeptSlot, String> {
    let mut slot = KeptSlot {
        id: Ulid::generate(),
        path: PathBuf::new(),
    };
    // Listed before the id directory exists, so recovery never sees it unowned.
    writing().insert(slot.id);
    let reserved = format!("{KEPT_DIR}/{}/{relative}", slot.id);
    let (_, path) = jailed_target(root, &reserved)
        .await
        .map_err(|event| format!("reserved path refused: {event:?}"))?;
    slot.path = path;
    Ok(slot)
}

/// Removes the emptied directories of one kept path, up to and including its id.
/// A directory that still holds a file stays.
async fn prune_kept(kept: &Path, relative: &str) {
    let depth = Path::new(relative).components().count();
    for directory in kept.ancestors().skip(1).take(depth) {
        if tokio::fs::remove_dir(directory).await.is_err() {
            break;
        }
    }
}

/// Publishes what ended writes left in the kept directory as conflict copies
/// beside their original paths. Kept ids of writes still running stay.
pub(crate) async fn recover_kept(root: &str, resolved: &Path) -> Result<(), String> {
    let directory = resolved.join(KEPT_DIR);
    let kept = jailed_ancestor(resolved, Path::new(KEPT_DIR))
        .await
        .map_err(|event| format!("cannot inspect {}: {event:?}", directory.display()))?;
    if kept != directory {
        return Ok(());
    }
    let scan_error = |error| format!("cannot read {}: {error}", kept.display());
    let mut reader = tokio::fs::read_dir(&kept).await.map_err(scan_error)?;
    let mut recovered = Ok(());
    while let Some(entry) = reader.next_entry().await.map_err(scan_error)? {
        let ended = (entry.file_name().to_str())
            .and_then(|name| Ulid::from_string(name).ok())
            .is_some_and(|id| !writing().contains(&id));
        if ended {
            recovered = recovered.and(publish_kept(root, &entry.path()).await);
        }
    }
    recovered
}

/// Moves each file under one kept id to a free conflict copy name beside the path
/// it mirrors, never following a link, then removes the emptied directories.
/// A file that cannot be published stays and is named in the error.
async fn publish_kept(root: &str, id: &Path) -> Result<(), String> {
    let mut pending = vec![(id.to_path_buf(), String::new())];
    let mut emptied = Vec::new();
    let mut published = Ok(());
    while let Some((path, relative)) = pending.pop() {
        let scan_error = |error| format!("cannot inspect {}: {error}", path.display());
        let entry = match tokio::fs::symlink_metadata(&path).await {
            Ok(entry) => entry,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(scan_error(error)),
        };
        if entry.is_file() {
            let rescued = match jailed_target(root, &relative).await {
                Ok((_, target)) => rescue_displaced(&path, &target).await.is_ok(),
                Err(_) => false,
            };
            if !rescued && published.is_ok() {
                published = Err(format!(
                    "the displaced local file for {relative} could not be published \
                     and stays at {}",
                    path.display()
                ));
            }
        } else if entry.is_dir() {
            let mut reader = tokio::fs::read_dir(&path).await.map_err(scan_error)?;
            while let Some(child) = reader.next_entry().await.map_err(scan_error)? {
                if let Some(name) = child.file_name().to_str() {
                    pending.push((child.path(), join_path(&relative, name)));
                }
            }
            emptied.push(path);
        }
    }
    for directory in emptied.iter().rev() {
        let _ = tokio::fs::remove_dir(directory).await;
    }
    published
}

async fn write_temp(
    path: &Path,
    blob: BackendStream<Result<Bytes, StreamError>>,
) -> Result<Spooled, String> {
    let mut file = tokio::fs::File::create(path)
        .await
        .map_err(|error| error.to_string())?;
    let mut hasher = blake3::Hasher::new();
    let mut size = 0u64;
    let mut stream = blob.0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| error.to_string())?;
        hasher.update(&chunk);
        size = size.saturating_add(chunk.len() as u64);
        file.write_all(&chunk)
            .await
            .map_err(|error| error.to_string())?;
    }
    file.flush().await.map_err(|error| error.to_string())?;
    file.sync_all().await.map_err(|error| error.to_string())?;
    Ok(Spooled {
        path: path.to_path_buf(),
        blake3: *hasher.finalize().as_bytes(),
        size,
    })
}

/// The second half of the replace rule: the spool and target swap places
/// atomically, then only displaced bytes matching the guard are discarded;
/// anything else is swapped back (beside the target on Windows).
async fn exchange_guarded(
    spooled: &Spooled,
    kept: &Path,
    target: &Path,
    blake3: &[u8; 32],
) -> Result<(), PlaceError> {
    let Ok(link) = tokio::fs::symlink_metadata(target).await else {
        return Err(PlaceError::Refused(LocalFileRefusal::Missing));
    };
    if !link.is_file() {
        return Err(PlaceError::Refused(LocalFileRefusal::NotRegular));
    }
    swap_in(&spooled.path, kept, target).await?;
    // The displaced file now sits at the kept path, where only its strong
    // hash can answer for it: the exchange renamed away its fingerprint.
    if holds_hash(kept, blake3).await {
        let _ = tokio::fs::remove_file(kept).await;
        return Ok(());
    }
    #[cfg(not(windows))]
    let rolled = swap_back(kept, target).await;
    // Windows has no atomic exchange, so there the live file keeps the target name.
    #[cfg(windows)]
    let rolled = keep_displaced(kept, target).await;
    Err(rolled)
}

/// Swaps the spool in for the target through the kept path, so the bytes it
/// displaces never sit where a sweep removes them.
#[cfg(not(windows))]
async fn swap_in(spool: &Path, kept: &Path, target: &Path) -> Result<(), PlaceError> {
    place_new(spool, kept)?;
    let swapped = exchange(kept, target);
    if swapped.is_err() {
        // Nothing moved, so the kept path still holds only the incoming bytes.
        let _ = tokio::fs::remove_file(kept).await;
    }
    swapped
}

#[cfg(windows)]
async fn swap_in(spool: &Path, kept: &Path, target: &Path) -> Result<(), PlaceError> {
    match replace_file(target, spool, kept) {
        Ok(()) => Ok(()),
        Err(error) => Err(undo_replace(kept, target, error.to_string()).await),
    }
}

/// Undoes a failed replace. A partial one (Windows error 1177) left the owner's
/// file at `kept` and the target vacant, so it goes back there or beside a later save.
#[cfg(any(windows, test))]
async fn undo_replace(kept: &Path, target: &Path, error: String) -> PlaceError {
    if !kept.exists() {
        return PlaceError::Failed(error);
    }
    match put_back(kept, target).await {
        PlaceError::Kept(path) => PlaceError::Kept(path),
        _ => PlaceError::Failed(error),
    }
}

/// Rolls back a replace whose displaced owner file at `kept` drifted. The owner's
/// file first takes a visible copy name, then one swap puts it back at the target
/// and leaves the live file under a visible copy name, so nothing is hidden or lost.
#[cfg(not(windows))]
async fn swap_back(kept: &Path, target: &Path) -> PlaceError {
    let copy = match rescue_displaced(kept, target).await {
        Ok(copy) => copy,
        Err(_) => return PlaceError::Kept(kept.to_path_buf()),
    };
    // A directory or link a local tool put at the target stays, the owner's file beside it.
    let is_file = tokio::fs::symlink_metadata(target)
        .await
        .is_ok_and(|entry| entry.is_file());
    if !is_file || exchange(&copy, target).is_err() {
        // A vacant target takes the owner's file back; a taken one keeps its save.
        let _ = place_new(&copy, target);
    }
    PlaceError::Refused(LocalFileRefusal::Drifted)
}

/// Puts the owner's file back at the vacant target. A save that took the name
/// in the meantime is newer and stays; this file then goes beside it.
async fn put_back(file: &Path, target: &Path) -> PlaceError {
    match place_new(file, target) {
        Ok(()) => PlaceError::Refused(LocalFileRefusal::Drifted),
        Err(_) => keep_displaced(file, target).await,
    }
}

/// Puts the owner's bytes at `kept` beside the target, or names the path they
/// stay at when that fails.
async fn keep_displaced(kept: &Path, target: &Path) -> PlaceError {
    match rescue_displaced(kept, target).await {
        Ok(_) => PlaceError::Refused(LocalFileRefusal::Drifted),
        Err(_) => PlaceError::Kept(kept.to_path_buf()),
    }
}

/// Whether the file at `path` holds exactly the bytes `blake3` names.
async fn holds_hash(path: &Path, blake3: &[u8; 32]) -> bool {
    matches!(hash_stable(path).await, Ok((_, hash, _)) if hash == *blake3)
}

/// Swaps two existing paths in one step. Neither file is ever destroyed.
#[cfg(not(windows))]
fn exchange(left: &Path, right: &Path) -> Result<(), PlaceError> {
    rustix::fs::renameat_with(
        rustix::fs::CWD,
        left,
        rustix::fs::CWD,
        right,
        rustix::fs::RenameFlags::EXCHANGE,
    )
    .map_err(|error| PlaceError::Failed(error.to_string()))
}

#[cfg(windows)]
fn replace_file(target: &Path, replacement: &Path, backup: &Path) -> std::io::Result<()> {
    let (target, replacement, backup) = (wide(target), wide(replacement), wide(backup));
    // SAFETY: the three names are nul-terminated UTF-16 buffers that live past the call, and
    // both reserved arguments are null, as `ReplaceFileW` requires.
    let result = unsafe {
        windows_sys::Win32::Storage::FileSystem::ReplaceFileW(
            target.as_ptr(),
            replacement.as_ptr(),
            backup.as_ptr(),
            0,
            std::ptr::null(),
            std::ptr::null(),
        )
    };
    if result == 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// The path as the nul-terminated UTF-16 string the Windows file functions take.
#[cfg(windows)]
fn wide(path: &Path) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    path.as_os_str().encode_wide().chain(Some(0)).collect()
}

/// Puts displaced bytes beside the target under a free conflict copy name and
/// answers that path, so they stay on the owner's disk under a findable name.
async fn rescue_displaced(spool: &Path, target: &Path) -> Result<PathBuf, PlaceError> {
    let Some(parent) = target.parent() else {
        return Err(PlaceError::Failed(
            "the target has no directory".to_string(),
        ));
    };
    let stamp = conflict_stamp(aruna_clock::unix_timestamp_millis());
    let name = place_copy(spool, parent, &target.to_string_lossy(), &stamp)?;
    Ok(parent.join(name))
}

/// Moves `source` beside `relative` in `parent` under the first free conflict copy
/// name and answers it. Only a name the file system refuses as too long is shortened.
fn place_copy(
    source: &Path,
    parent: &Path,
    relative: &str,
    stamp: &str,
) -> Result<String, PlaceError> {
    let (mut attempt, mut form) = (1, 0);
    while attempt <= MAX_COPY_ATTEMPTS {
        let Some(name) = copy_name(relative, stamp, attempt, form) else {
            return Err(PlaceError::TooLong);
        };
        match place_new(source, &parent.join(&name)) {
            Ok(()) => return Ok(name),
            Err(PlaceError::Refused(LocalFileRefusal::Exists)) => attempt += 1,
            Err(PlaceError::TooLong) => form += 1,
            Err(error) => return Err(error),
        }
    }
    Err(PlaceError::Refused(LocalFileRefusal::Exists))
}

/// Hashes one file and refuses the result when the file changed while it was
/// read: those bytes are not one representation of anything.
async fn hash_stable(path: &Path) -> Result<(String, [u8; 32], u64), StagingSourceError> {
    let hashed = hash_file(tokio::fs::File::open(path).await.map_err(map_io_error)?).await?;
    let after = tokio::fs::metadata(path).await.map_err(map_io_error)?;
    if weak_fingerprint(&FileStat::from_metadata(&after)) != hashed.0 {
        return Err(StagingSourceError::SourceUnstable);
    }
    Ok(hashed)
}

async fn hash_file(
    mut file: tokio::fs::File,
) -> Result<(String, [u8; 32], u64), StagingSourceError> {
    let before = file.metadata().await.map_err(map_io_error)?;
    let fingerprint = weak_fingerprint(&FileStat::from_metadata(&before));
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; 256 * 1024];
    loop {
        let read = tokio::io::AsyncReadExt::read(&mut file, &mut buffer)
            .await
            .map_err(map_io_error)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let after = file.metadata().await.map_err(map_io_error)?;
    if weak_fingerprint(&FileStat::from_metadata(&after)) != fingerprint {
        return Err(StagingSourceError::SourceUnstable);
    }
    Ok((fingerprint, *hasher.finalize().as_bytes(), before.len()))
}

/// Publishes a spooled file only where nothing exists, in one atomic step.
#[cfg(not(windows))]
fn place_new(source: &Path, target: &Path) -> Result<(), PlaceError> {
    match rustix::fs::renameat_with(
        rustix::fs::CWD,
        source,
        rustix::fs::CWD,
        target,
        rustix::fs::RenameFlags::NOREPLACE,
    ) {
        Ok(()) => Ok(()),
        Err(rustix::io::Errno::EXIST) => Err(PlaceError::Refused(LocalFileRefusal::Exists)),
        Err(rustix::io::Errno::NAMETOOLONG) => Err(PlaceError::TooLong),
        // A filesystem without the atomic flag still must not overwrite: a hard
        // link fails when the name is taken, and the spool is removed after.
        Err(rustix::io::Errno::INVAL | rustix::io::Errno::NOSYS | rustix::io::Errno::OPNOTSUPP) => {
            link_new(source, target)
        }
        Err(error) => Err(PlaceError::Failed(error.to_string())),
    }
}

/// Without `MOVEFILE_REPLACE_EXISTING` the move refuses any entry at the target.
#[cfg(windows)]
fn place_new(source: &Path, target: &Path) -> Result<(), PlaceError> {
    let (source, target) = (wide(source), wide(target));
    // SAFETY: both names are nul-terminated UTF-16 buffers that live past the call, and
    // `MoveFileExW` keeps no pointer to them once it returns.
    let moved = unsafe {
        windows_sys::Win32::Storage::FileSystem::MoveFileExW(source.as_ptr(), target.as_ptr(), 0)
    };
    if moved != 0 {
        return Ok(());
    }
    match std::io::Error::last_os_error() {
        error if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Err(PlaceError::Refused(LocalFileRefusal::Exists))
        }
        error if error.kind() == std::io::ErrorKind::InvalidFilename => Err(PlaceError::TooLong),
        error => Err(PlaceError::Failed(error.to_string())),
    }
}

#[cfg(not(windows))]
fn link_new(source: &Path, target: &Path) -> Result<(), PlaceError> {
    match std::fs::hard_link(source, target) {
        Ok(()) => match std::fs::remove_file(source) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                // A source that stays would be found again under its old name, so nothing moved
                // then. The new name goes only while the old one is surely there.
                if source.try_exists().is_ok_and(|exists| exists) {
                    let _ = std::fs::remove_file(target);
                }
                Err(PlaceError::Failed(error.to_string()))
            }
            _ => Ok(()),
        },
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Err(PlaceError::Refused(LocalFileRefusal::Exists))
        }
        Err(error) if error.kind() == std::io::ErrorKind::InvalidFilename => {
            Err(PlaceError::TooLong)
        }
        Err(error) => Err(PlaceError::Failed(error.to_string())),
    }
}

/// `2026-08-25 1032`, the stamp a conflicted copy is named after.
fn conflict_stamp(at_ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(at_ms as i64)
        .map(|stamp| stamp.format("%Y-%m-%d %H%M").to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

/// `note (conflicted copy 2026-08-25 1032, realm).txt`, with a numeric suffix
/// from the second attempt on. Each later `form` is shorter: the stem gives way
/// to a digest of the file name, then the extension goes.
fn copy_name(relative: &str, stamp: &str, attempt: usize, form: usize) -> Option<String> {
    let (stem, extension) = split_name(relative);
    let suffix = match attempt {
        1 => String::new(),
        other => format!(" ({other})"),
    };
    let marker = format!("(conflicted copy {stamp}, realm){suffix}");
    let digest = || {
        let name = Path::new(relative).file_name().unwrap_or_default();
        blake3::hash(name.as_encoded_bytes()).to_hex()[..8].to_string()
    };
    match form {
        0 => Some(format!("{stem} {marker}{extension}")),
        1 => Some(format!("{} {marker}{extension}", digest())),
        2 => Some(format!("{} {marker}", digest())),
        _ => None,
    }
}

/// Why a name that does not fit one path component could not be placed.
const TOO_LONG: &str = "the file name is too long for this file system";

/// The same file name, with a numeric suffix from the second attempt on.
fn suffixed_name(relative: &str, attempt: usize) -> String {
    let (stem, extension) = split_name(relative);
    match attempt {
        1 => format!("{stem}{extension}"),
        other => format!("{stem} ({other}){extension}"),
    }
}

/// Splits one relative path into the file's stem and its extension, dot kept.
fn split_name(relative: &str) -> (String, String) {
    let path = Path::new(relative);
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(relative);
    match name.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() => (stem.to_string(), format!(".{extension}")),
        _ => (name.to_string(), String::new()),
    }
}

/// The relative path of a file that sits next to `relative` under `name`.
fn sibling_path(relative: &str, name: &str) -> String {
    match relative.rsplit_once('/') {
        Some((parent, _)) => format!("{parent}/{name}"),
        None => name.to_string(),
    }
}

#[cfg(test)]
#[path = "guarded_write_tests.rs"]
mod tests;
