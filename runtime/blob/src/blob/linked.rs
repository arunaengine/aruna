//! Proves that a linked file still holds the bytes its location recorded before a read serves it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::BlobHandler;
use aruna_core::errors::BlobError;
use aruna_core::structs::storage::blob::{BackendLocation, BackendRef};
use futures::StreamExt;
use lru::LruCache;
use opendal::raw::Timestamp;
use opendal::{ErrorKind, FuturesBytesStream, Operator, Reader};
use std::collections::HashMap;
use std::future::{Future, IntoFuture};
use std::num::NonZeroUsize;
use std::sync::{Arc, LazyLock, Mutex as StdMutex, PoisonError, Weak};
use tokio::sync::Mutex;
use tokio::time::timeout;

/// Linked files whose hash is kept; with keys of at most 1 KiB about 20 MiB of memory.
const KEPT_FILES: usize = 16_384;

/// A linked file by its backend, root and key.
pub(super) type FileKey = (BackendRef, String, String);

type HashCache = LruCache<FileKey, (FileState, [u8; 32])>;
type HashLocks = HashMap<FileKey, Weak<Mutex<()>>>;

/// The BLAKE3 a read found for each linked file, with the state the file showed meanwhile. A
/// file that changes shows another state, so an entry never vouches for other bytes.
static FILE_HASHES: LazyLock<StdMutex<HashCache>> = LazyLock::new(|| {
    let entries = NonZeroUsize::new(KEPT_FILES).unwrap_or(NonZeroUsize::MIN);
    StdMutex::new(LruCache::new(entries))
});

/// One whole hash per file at a time; ranged reads that miss together wait for it.
static HASHING: LazyLock<StdMutex<HashLocks>> = LazyLock::new(|| StdMutex::new(HashMap::new()));

impl BlobHandler {
    /// Checks a linked file without a provider version before a read opens it. Another size
    /// refuses it, and a hash found under its current state must be the recorded one; a ranged
    /// read hashes the whole file once when none is known. `None` for any other copy.
    pub(super) async fn linked_check(
        &self,
        operator: &Operator,
        path: &str,
        location: &BackendLocation,
        (version, ranged): (Option<&str>, bool),
    ) -> Result<Option<FileState>, BlobError> {
        let pinned = version.is_some() && operator.info().capability().read_with_version();
        if !location.is_external() || pinned {
            return Ok(None);
        }
        let expected = recorded_hash(location)?;
        let state = self.linked_stat(operator, path).await?;
        if state.size != location.blob_size {
            return Err(self.file_changed(expected, location).await);
        }
        let key = file_key(location);
        let found = match known_hash(&key, &state) {
            Some(found) => found,
            None if !ranged => return Ok(Some(state)),
            None => self.hash_once(operator, (key, path), &state).await?,
        };
        if found != expected {
            return Err(self.file_changed(expected, location).await);
        }
        Ok(Some(state))
    }

    /// Opens the read now, so a storage that no longer shows the checked state refuses it
    /// before the first byte is sent.
    pub(super) async fn confirm_open(
        &self,
        stream: &mut FuturesBytesStream,
    ) -> Result<(), BlobError> {
        match timeout(self.io_timeout(), stream.metadata()).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) if error.kind() == ErrorKind::Unsupported => Ok(()),
            Ok(Err(error)) => Err(open_failure(error)),
            Err(_) => Err(BlobError::ReadError(
                "timed out opening the linked file".to_string(),
            )),
        }
    }

    async fn linked_stat(&self, operator: &Operator, path: &str) -> Result<FileState, BlobError> {
        let metadata = timeout(self.io_timeout(), operator.stat(path))
            .await
            .map_err(|_| BlobError::ReadError("timed out reading the linked file".to_string()))?
            .map_err(|error| BlobError::ReadError(error.to_string()))?;
        Ok(FileState {
            size: metadata.content_length(),
            etag: metadata.etag().map(str::to_string),
            modified: metadata.last_modified(),
        })
    }

    /// The file's hash under `state`, hashed once while other reads of the file wait for it.
    async fn hash_once(
        &self,
        operator: &Operator,
        (key, path): (FileKey, &str),
        state: &FileState,
    ) -> Result<[u8; 32], BlobError> {
        let lock = hash_lock(&key);
        let _hashing = lock.lock().await;
        if let Some(found) = known_hash(&key, state) {
            return Ok(found);
        }
        let found = self.linked_hash(operator, path, state).await?;
        remember_hash(key, state, found);
        Ok(found)
    }

    /// The BLAKE3 of the whole file, read only while the storage still shows `state`.
    async fn linked_hash(
        &self,
        operator: &Operator,
        path: &str,
        state: &FileState,
    ) -> Result<[u8; 32], BlobError> {
        let late = || BlobError::ReadError("timed out hashing the linked file".to_string());
        let reader = timeout(self.io_timeout(), held_reader(operator, path, state))
            .await
            .map_err(|_| late())?
            .map_err(open_failure)?;
        let mut stream = timeout(self.io_timeout(), reader.into_bytes_stream(..))
            .await
            .map_err(|_| late())?
            .map_err(open_failure)?;
        self.confirm_open(&mut stream).await?;
        let mut stream = Box::pin(stream);
        let mut hasher = blake3::Hasher::new();
        while let Some(chunk) = timeout(self.transfer_idle_timeout(), stream.next())
            .await
            .map_err(|_| late())?
        {
            let chunk = chunk.map_err(|error| BlobError::ReadError(error.to_string()))?;
            hasher.update(&chunk);
        }
        Ok(*hasher.finalize().as_bytes())
    }

    /// Keeps evidence of the changed file as of a corrupt copy, and refuses the read.
    async fn file_changed(&self, expected: [u8; 32], location: &BackendLocation) -> BlobError {
        let reason = "linked file changed outside Aruna";
        self.quarantine_corrupt_blob(expected, &location.backend, reason)
            .await;
        BlobError::FileChanged
    }
}

/// What a stat showed of a linked file: its size and the validators its storage reports.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct FileState {
    size: u64,
    etag: Option<String>,
    modified: Option<Timestamp>,
}

impl FileState {
    /// A state without an ETag or a modification time tells nothing about the bytes.
    fn validates(&self) -> bool {
        self.etag.is_some() || self.modified.is_some()
    }
}

/// Opens the file only while the storage still shows `state`: at its ETag where the storage
/// can make a read conditional on one, else not modified since its time.
pub(super) fn held_reader<'a>(
    operator: &'a Operator,
    path: &'a str,
    state: &'a FileState,
) -> impl Future<Output = opendal::Result<Reader>> + 'a {
    let capability = operator.info().capability();
    let reader = operator.reader_with(path);
    match (&state.etag, state.modified) {
        (Some(etag), _) if capability.read_with_if_match() => reader.if_match(etag),
        (_, Some(time)) if capability.read_with_if_unmodified_since() => {
            reader.if_unmodified_since(time)
        }
        _ => reader,
    }
    .into_future()
}

/// A refused condition means the file changed after its check.
pub(super) fn open_failure(error: opendal::Error) -> BlobError {
    match error.kind() {
        ErrorKind::ConditionNotMatch => BlobError::FileChanged,
        _ => BlobError::ReadError(error.to_string()),
    }
}

pub(super) fn file_key(location: &BackendLocation) -> FileKey {
    let (root, path) = (location.root.clone(), location.backend_path.clone());
    (location.backend.clone(), root, path)
}

/// Keeps the hash a whole read found while the file showed `state`.
pub(super) fn remember_hash(key: FileKey, state: &FileState, found: [u8; 32]) {
    if state.validates() {
        let mut hashes = FILE_HASHES.lock().unwrap_or_else(PoisonError::into_inner);
        hashes.put(key, (state.clone(), found));
    }
}

fn recorded_hash(location: &BackendLocation) -> Result<[u8; 32], BlobError> {
    let missing = || BlobError::IntegrityCheckFailed("missing stored blake3 hash".to_string());
    let hash = location.get_blake3().ok_or_else(missing)?;
    <[u8; 32]>::try_from(hash).map_err(|_| missing())
}

fn known_hash(key: &FileKey, state: &FileState) -> Option<[u8; 32]> {
    if !state.validates() {
        return None;
    }
    let mut hashes = FILE_HASHES.lock().unwrap_or_else(PoisonError::into_inner);
    match hashes.get(key) {
        Some((seen, found)) if seen == state => Some(*found),
        _ => None,
    }
}

fn hash_lock(key: &FileKey) -> Arc<Mutex<()>> {
    let mut locks = HASHING.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
        return lock;
    }
    // The locks of files no read hashes any more are gone, so their entries go too.
    locks.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::default();
    locks.insert(key.clone(), Arc::downgrade(&lock));
    lock
}
