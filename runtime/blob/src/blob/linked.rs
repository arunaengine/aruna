//! Serves a linked file without a provider version only as the bytes its location recorded: held
//! to the stored ETag or checked block by block, after a proof made once at its first read.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::BlobHandler;
use super::io::next_chunk;
use aruna_core::effects::StorageEffect;
use aruna_core::errors::BlobError;
use aruna_core::events::{BlobEvent, Event, StorageEvent};
use aruna_core::handle::StoragePort;
use aruna_core::keyspaces::FILE_PROOF_KEYSPACE;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::storage::blob::{BackendLocation, ResolvedBackend};
use aruna_core::structs::storage::proof::{
    FileProof, PAGE_BLOCKS, PROOF_BLOCK, proof_id, proof_key, proof_rows,
};
use aruna_core::types::Key;
use bytes::{Bytes, BytesMut};
use futures::stream;
use opendal::{ErrorKind, Operator};
use std::collections::HashMap;
use std::future::IntoFuture;
use std::ops::Range;
use std::sync::{Arc, LazyLock, Mutex as StdMutex, PoisonError, Weak};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::timeout;
use ulid::Ulid;

type ProofLocks = HashMap<Ulid, Weak<Mutex<()>>>;

/// The first-read proof of each location under way; reads of the same file wait for it.
static PROVING: LazyLock<StdMutex<ProofLocks>> = LazyLock::new(|| StdMutex::new(HashMap::new()));

impl BlobHandler {
    /// Reads `range` of a linked file that no provider version pins, or `None` for any other copy.
    pub(super) async fn linked_read(
        &self,
        (operator, path, version): (&Operator, &str, Option<&str>),
        location: &BackendLocation,
        range: Range<u64>,
    ) -> Option<BlobEvent> {
        let pinned = version.is_some() && operator.info().capability().read_with_version();
        if !location.is_external() || pinned {
            return None;
        }
        let read = self.proven_read((operator, path), location, range).await;
        Some(read.unwrap_or_else(BlobEvent::Error))
    }

    async fn proven_read(
        &self,
        file: (&Operator, &str),
        location: &BackendLocation,
        range: Range<u64>,
    ) -> Result<BlobEvent, BlobError> {
        if range.is_empty() {
            let blob = BackendStream::empty();
            return Ok(BlobEvent::ReadFinished {
                blob,
                stream_size: 0,
            });
        }
        let mut proof = self.proof_page(proof_id(location), 0).await?;
        if proof.is_none() {
            // The proof goes on when this read is dropped, so a slow file is proven only once.
            let (handler, owned) = (self.clone(), location.clone());
            let proving = tokio::spawn(async move { handler.prove_once(&owned).await });
            proving
                .await
                .map_err(|error| BlobError::ReadError(error.to_string()))??;
            proof = self.proof_page(proof_id(location), 0).await?;
        }
        match proof {
            Some(FileProof::ETag(etag)) => self.held_read(file, location, &etag, range).await,
            Some(FileProof::Blocks(hashes)) => {
                self.block_read(file, location, (0, hashes), range).await
            }
            Some(FileProof::Changed) => Err(changed(location)),
            None => Err(incomplete()),
        }
    }

    /// Proves the file once, as an import hashes it, and keeps the proof, or marks the file
    /// changed.
    async fn prove_once(&self, location: &BackendLocation) -> Result<(), BlobError> {
        let lock = proof_lock(location.ulid);
        let _proving = lock.lock().await;
        if self.proof_page(proof_id(location), 0).await?.is_some() {
            return Ok(());
        }
        let class = location.storage_class.clone();
        let resolved = ResolvedBackend::new(location.backend.clone(), class);
        let path = location.backend_path.clone();
        let hashed = self
            .external_hash(resolved, path, location.created_by)
            .await?;
        let BlobEvent::ExternalHashed {
            location: found,
            etag,
            blocks,
            ..
        } = hashed
        else {
            return Err(BlobError::ReadError(format!(
                "unexpected {}",
                hashed.label()
            )));
        };
        let same = found.get_blake3() == location.get_blake3();
        let rows = match same && found.blob_size == location.blob_size {
            true => proof_rows(proof_id(location), etag, blocks)?,
            false => {
                let changed = FileProof::Changed.to_bytes()?;
                vec![(proof_key(proof_id(location), 0), changed.into())]
            }
        };
        let writes = (rows.into_iter())
            .map(|(key, value)| (FILE_PROOF_KEYSPACE, key, value))
            .collect();
        let write = StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        };
        match self.storage.send_storage_effect(write).await {
            Event::Storage(StorageEvent::BatchWriteResult { .. }) => {
                tracing::info!(
                    size = location.blob_size,
                    same,
                    "Kept a linked file's proof"
                );
                Ok(())
            }
            other => Err(BlobError::WriteError(format!(
                "failed to keep the file proof: {other:?}"
            ))),
        }
    }

    /// Reads `range` only while the storage holds the ETag of the proof: a failed condition, or
    /// an answer with another ETag, refuses the read before its first byte.
    async fn held_read(
        &self,
        (operator, path): (&Operator, &str),
        location: &BackendLocation,
        etag: &str,
        range: Range<u64>,
    ) -> Result<BlobEvent, BlobError> {
        let late = || BlobError::ReadError("timed out opening the linked file".to_string());
        let refused = |error: opendal::Error| match error.kind() {
            ErrorKind::ConditionNotMatch => changed(location),
            _ => BlobError::ReadError(error.to_string()),
        };
        let opened = operator.reader_with(path).if_match(etag).into_future();
        let reader = timeout(self.io_timeout(), opened)
            .await
            .map_err(|_| late())?
            .map_err(refused)?;
        let stream_size = range.end - range.start;
        let mut stream = timeout(self.io_timeout(), reader.into_bytes_stream(range))
            .await
            .map_err(|_| late())?
            .map_err(refused)?;
        let answer = match timeout(self.io_timeout(), stream.metadata()).await {
            Ok(Ok(metadata)) => metadata.etag().map(|etag| unquoted(etag).to_string()),
            Ok(Err(error)) if error.kind() == ErrorKind::Unsupported => None,
            Ok(Err(error)) => return Err(refused(error)),
            Err(_) => return Err(late()),
        };
        if answer.is_some_and(|answer| answer != unquoted(etag)) {
            return Err(changed(location));
        }
        let idle_timeout = self.transfer_idle_timeout();
        let state = (BackendStream::new(stream), idle_timeout);
        let blob = stream::try_unfold(state, |(mut stream, idle_timeout)| async move {
            match next_chunk(&mut stream, idle_timeout).await? {
                Some(Ok(bytes)) => Ok(Some((bytes, (stream, idle_timeout)))),
                Some(Err(error)) => Err(BlobError::ReadError(error.to_string())),
                None => Ok(None),
            }
        });
        let blob = BackendStream::new(blob);
        Ok(BlobEvent::ReadFinished { blob, stream_size })
    }

    /// Reads the whole blocks around `range` and passes on its bytes only from blocks whose
    /// BLAKE3 equals the proof's; the first block is checked before the read is answered.
    async fn block_read(
        &self,
        (operator, path): (&Operator, &str),
        location: &BackendLocation,
        page: (u64, Vec<[u8; 32]>),
        range: Range<u64>,
    ) -> Result<BlobEvent, BlobError> {
        let late = || BlobError::ReadError("timed out opening the linked file".to_string());
        let failed = |error: opendal::Error| BlobError::ReadError(error.to_string());
        let start = range.start - range.start % PROOF_BLOCK;
        let whole = range.end.next_multiple_of(PROOF_BLOCK);
        let end = whole.min(location.blob_size);
        let reader = timeout(self.io_timeout(), operator.reader(path))
            .await
            .map_err(|_| late())?
            .map_err(failed)?;
        let stream = timeout(self.io_timeout(), reader.into_bytes_stream(start..end))
            .await
            .map_err(|_| late())?
            .map_err(failed)?;
        let stream_size = range.end - range.start;
        let mut checked = Checked {
            storage: self.storage.clone(),
            file: (operator.clone(), path.to_string(), self.io_timeout()),
            location: location.clone(),
            stream: BackendStream::new(stream),
            page,
            block: BytesMut::new(),
            at: start,
            range,
            idle_timeout: self.transfer_idle_timeout(),
            first: None,
        };
        checked.first = checked.pull().await?;
        let blob = stream::try_unfold(checked, |mut checked| async move {
            let bytes = checked.pull().await?;
            Ok::<_, BlobError>(bytes.map(|bytes| (bytes, checked)))
        });
        let blob = BackendStream::new(blob);
        Ok(BlobEvent::ReadFinished { blob, stream_size })
    }

    async fn proof_page(&self, location: Ulid, page: u64) -> Result<Option<FileProof>, BlobError> {
        stored_page(self.storage.clone(), proof_key(location, page)).await
    }
}

/// The BLAKE3 of each `PROOF_BLOCK` bytes of a stream; the last block may be shorter.
#[derive(Default)]
pub(super) struct BlockHashes {
    hasher: blake3::Hasher,
    filled: u64,
    hashes: Vec<[u8; 32]>,
}

impl BlockHashes {
    pub(super) fn update(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let take = (PROOF_BLOCK - self.filled).min(bytes.len() as u64) as usize;
            self.hasher.update(&bytes[..take]);
            self.filled += take as u64;
            bytes = &bytes[take..];
            if self.filled == PROOF_BLOCK {
                self.close();
            }
        }
    }

    pub(super) fn finish(mut self) -> Vec<[u8; 32]> {
        if self.filled > 0 {
            self.close();
        }
        self.hashes
    }

    fn close(&mut self) {
        self.hashes.push(*self.hasher.finalize().as_bytes());
        self.hasher.reset();
        self.filled = 0;
    }
}

/// Whether reads can be held to `etag`: a strong ETag on a storage with conditional reads.
pub(super) fn holds_etag(operator: &Operator, etag: Option<&str>) -> bool {
    let strong = etag.is_some_and(|etag| !etag.starts_with("W/"));
    strong && operator.info().capability().read_with_if_match()
}

/// A read of whole blocks that passes on the bytes of its range from each block only once its
/// BLAKE3 equals the proof's; another block ends the read with `FileChanged`.
struct Checked {
    storage: Arc<dyn StoragePort>,
    /// The storage, path and I/O timeout of the file, to tell a shortened file from a failed read.
    file: (Operator, String, Duration),
    location: BackendLocation,
    stream: BackendStream<Result<Bytes, StreamError>>,
    /// The page of block hashes loaded last, by its number.
    page: (u64, Vec<[u8; 32]>),
    block: BytesMut,
    /// The file offset of the next block.
    at: u64,
    range: Range<u64>,
    idle_timeout: Duration,
    /// The bytes of the first block, checked before the read is answered.
    first: Option<Bytes>,
}

impl Checked {
    /// The requested bytes of the next block once it matched; `None` after the range.
    async fn pull(&mut self) -> Result<Option<Bytes>, BlobError> {
        if let Some(first) = self.first.take() {
            return Ok(Some(first));
        }
        while self.at < self.range.end {
            let length = (self.location.blob_size - self.at).min(PROOF_BLOCK);
            while (self.block.len() as u64) < length {
                match next_chunk(&mut self.stream, self.idle_timeout).await? {
                    Some(Ok(bytes)) => self.block.extend_from_slice(&bytes),
                    Some(Err(error)) => return Err(self.failed(error).await),
                    // A file that shrank ends before its recorded size.
                    None => return Err(changed(&self.location)),
                }
            }
            let block = self.block.split_to(length as usize).freeze();
            let expected = self.expected().await?;
            if blake3::hash(&block).as_bytes() != &expected {
                return Err(changed(&self.location));
            }
            let from = self.range.start.saturating_sub(self.at) as usize;
            let to = (self.range.end - self.at).min(length) as usize;
            self.at += length;
            if from < to {
                return Ok(Some(block.slice(from..to)));
            }
        }
        Ok(None)
    }

    /// A failed read of a file now shorter than its recorded size is a change.
    async fn failed(&self, error: StreamError) -> BlobError {
        let (operator, path, wait) = self.file.clone();
        // A spawned stat keeps this stream free of the storage's unshared future.
        let stat = tokio::spawn(async move { timeout(wait, operator.stat(&path)).await }).await;
        match stat {
            Ok(Ok(Ok(found))) if found.content_length() < self.location.blob_size => {
                changed(&self.location)
            }
            _ => BlobError::ReadError(error.to_string()),
        }
    }

    /// The stored hash of the block at `at`, loading its page when it is another one.
    async fn expected(&mut self) -> Result<[u8; 32], BlobError> {
        let index = self.at / PROOF_BLOCK;
        let number = index / PAGE_BLOCKS;
        if self.page.0 != number {
            let key = proof_key(proof_id(&self.location), number);
            // A spawned read keeps this stream free of the storage port's unshared future.
            let page = tokio::spawn(stored_page(self.storage.clone(), key)).await;
            self.page = match page.map_err(|error| BlobError::ReadError(error.to_string()))?? {
                Some(FileProof::Blocks(hashes)) => (number, hashes),
                _ => return Err(incomplete()),
            };
        }
        let hash = self.page.1.get((index % PAGE_BLOCKS) as usize);
        hash.copied().ok_or_else(incomplete)
    }
}

/// One stored proof page; a missing page reads as `None`.
async fn stored_page(
    storage: Arc<dyn StoragePort>,
    key: Key,
) -> Result<Option<FileProof>, BlobError> {
    let read = StorageEffect::Read {
        key_space: FILE_PROOF_KEYSPACE,
        key,
        txn_id: None,
    };
    match storage.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => (value.as_deref())
            .map(FileProof::from_bytes)
            .transpose()
            .map_err(BlobError::ConversionError),
        other => Err(BlobError::ReadError(format!(
            "failed to read the file proof: {other:?}"
        ))),
    }
}

fn proof_lock(location: Ulid) -> Arc<Mutex<()>> {
    let mut locks = PROVING.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(lock) = locks.get(&location).and_then(Weak::upgrade) {
        return lock;
    }
    // The locks of proofs no read waits for are gone, so their entries go too.
    locks.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::default();
    locks.insert(location, Arc::downgrade(&lock));
    lock
}

/// Refuses a read of a file whose bytes are not the recorded ones, and tells the operator.
fn changed(location: &BackendLocation) -> BlobError {
    let (ulid, path) = (location.ulid, &location.backend_path);
    tracing::warn!(location = %ulid, path = %path, "A linked file changed outside Aruna");
    BlobError::FileChanged
}

fn unquoted(etag: &str) -> &str {
    etag.trim_matches('"')
}

fn incomplete() -> BlobError {
    BlobError::IntegrityCheckFailed("the proof of the linked file is incomplete".to_string())
}
