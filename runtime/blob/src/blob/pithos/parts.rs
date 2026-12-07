//! Seals the parts of encrypted multipart uploads as Pithos pieces and composes the stored pieces
//! into one archive. Composition opens no key, so it also works while the bucket is locked.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    OBJECT_PATH, Share, TokioBlocking, cipher, key_mode, pithos_level, working_set, write_error,
};
use crate::blob::BlobHandler;
use crate::blob::backend::build_part_path;
use crate::blob::io::compose_chunk;
use aruna_core::errors::BlobError;
use aruna_core::events::BlobEvent;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::checksum::HASH_BLAKE3;
use aruna_core::structs::checksum::Hasher;
use aruna_core::structs::storage::blob::{BackendLocation, ResolvedBackend};
use aruna_core::structs::storage::format::{PithosLayout, StoredFormat};
use aruna_core::structs::storage::multipart::{
    MAX_PART_SIZE, MultipartPart, MultipartPartKey, PartPiece, UploadEncryption, WorkingShare,
};
use aruna_core::structs::storage::pithos::{MAX_SIZE, WORKING_SET};
use aruna_core::user::id::UserId;
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use opendal::{Operator, Writer};
use pithos_lib::archive::{
    ArchivePath, BlockingHook, Chunking, Composition, EntryMetadata, Piece, PieceEncoder,
    ProcessingOptions, compose,
};
use pithos_lib::crypto::PublicKey;
use pithos_lib::error::PithosError;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::time::timeout;
use ulid::Ulid;

const MIB: usize = 1 << 20;
/// Multipart parts use fixed blocks, so equal parts line up with the whole file.
pub(in crate::blob) const PART_BLOCK: usize = 4 * MIB;

/// The writer a sealed part streams into, whether a failed write abandoned it, and the hash
/// of the bytes written so far; the caller cleans up a partial object from it.
struct PartSink {
    writer: Option<Writer>,
    abandoned: bool,
    hasher: Hasher,
}

impl BlobHandler {
    /// Writes a keyless Pithos piece keyed by part number, with a tree at `content_offset` if given.
    /// The location carries the original size and checksums.
    pub async fn seal_piece(
        &self,
        part: MultipartPartKey,
        resolved: ResolvedBackend,
        created_by: UserId,
        (content_offset, object): (Option<u64>, Option<[u8; 32]>),
        blob: BackendStream<Result<Bytes, StreamError>>,
    ) -> BlobEvent {
        let Some(plan) = resolved.encryption else {
            return BlobEvent::Error(BlobError::WriteError("a piece needs a seal plan".into()));
        };
        let upload = UploadEncryption {
            plan,
            compression: resolved.compression,
        };
        // Sealing stops at the part cap, so its share covers every part; blocking work keeps it.
        let share = match self.reserve_pithos(working_set(MAX_PART_SIZE)).await {
            Ok(share) => share,
            Err(error) => return BlobEvent::Error(error),
        };
        let encoder = match piece_encoder(&upload, part.part_number, content_offset, object) {
            Ok(encoder) => encoder,
            Err(error) => return BlobEvent::Error(error),
        };
        let root = match self.registry.config_for(&resolved.backend) {
            Ok(config) => config.root.clone(),
            Err(error) => return BlobEvent::Error(error),
        };
        let multipart_bucket = match self.multipart_bucket(&resolved.backend) {
            Ok(bucket) => bucket,
            Err(error) => return BlobEvent::Error(error),
        };
        let ulid = Ulid::generate();
        let location = BackendLocation {
            backend: resolved.backend.clone(),
            storage_class: resolved.storage_class.clone(),
            root,
            storage_bucket: multipart_bucket.clone(),
            backend_path: build_part_path(
                self.registry.splits(&resolved.backend),
                part.upload_id,
                part.part_number,
                ulid,
            ),
            ulid,
            format: StoredFormat::default(),
            created_by,
            created_at: SystemTime::now(),
            staging: false,
            partial: false,
            blob_size: 0,
            hashes: HashMap::new(),
        };
        let Some(mut reservation) = self.hold_reservation(location.ulid) else {
            let message = "too many active blob reservations".to_string();
            return BlobEvent::Error(BlobError::WriteError(message));
        };
        if let Err(error) = self.finalize_reservation(&location).await {
            return BlobEvent::Error(error);
        }
        let operator =
            self.registry
                .bucket_operator(&resolved.backend, &multipart_bucket, &self.egress);
        let written = match operator {
            Ok(operator) => {
                self.seal_part(location.clone(), operator, encoder, blob, &share)
                    .await
            }
            Err(error) => Err(error),
        };
        match written {
            Ok((location, piece)) => {
                reservation.retain();
                let piece = PartPiece {
                    record: piece.to_bytes(),
                    stored_len: piece.stored_len(),
                    content_offset,
                };
                BlobEvent::PieceWritten { location, piece }
            }
            Err(error @ BlobError::WriteCleanup { .. }) => {
                reservation.retain();
                BlobEvent::Error(error)
            }
            Err(error) => match self.release_reservation(&location).await {
                Ok(()) => BlobEvent::Error(error),
                Err(cleanup) => {
                    reservation.retain();
                    BlobEvent::Error(BlobError::WriteCleanup {
                        location,
                        message: format!("{error}; {cleanup}"),
                    })
                }
            },
        }
    }

    /// Streams sealed blocks to the part path; a failed write removes the partial object.
    async fn seal_part(
        &self,
        mut location: BackendLocation,
        operator: Operator,
        encoder: PieceEncoder,
        blob: BackendStream<Result<Bytes, StreamError>>,
        share: &Share,
    ) -> Result<(BackendLocation, Piece), BlobError> {
        let path = self.object_path(&location)?;
        let mut sink = PartSink {
            writer: None,
            abandoned: false,
            hasher: Hasher::new(),
        };
        let sealed = self
            .seal_blocks(&operator, &path, &mut sink, encoder, blob, share)
            .await;
        match sealed {
            Ok((size, piece)) => {
                location.blob_size = size;
                location.hashes = sink.hasher.to_map();
                Ok((location, piece))
            }
            Err(error) => {
                let cleaned = self
                    .clean_partial(
                        sink.writer.as_mut(),
                        sink.abandoned,
                        Some(&operator),
                        Some(&path),
                        Some(&location),
                    )
                    .await;
                match cleaned {
                    Ok(()) => Err(error),
                    Err(cleanup) => Err(BlobError::WriteCleanup {
                        location,
                        message: format!("{error}; {cleanup}"),
                    }),
                }
            }
        }
    }

    async fn seal_blocks(
        &self,
        operator: &Operator,
        path: &str,
        sink: &mut PartSink,
        mut encoder: PieceEncoder,
        mut blob: BackendStream<Result<Bytes, StreamError>>,
        share: &Share,
    ) -> Result<(u64, Piece), BlobError> {
        let PartSink {
            writer,
            abandoned,
            hasher,
        } = sink;
        let writer = match timeout(self.io_timeout(), operator.writer(path)).await {
            Ok(Ok(opened)) => writer.insert(opened),
            Ok(Err(error)) => return Err(BlobError::OperatorCreationFailed(error.to_string())),
            Err(_) => return Err(deadline_expired()),
        };
        let idle = self.transfer_idle_timeout();
        let mut stored = 0u64;
        let mut batch = PartBatch::new(MAX_PART_SIZE);
        loop {
            let chunk = match timeout(idle, blob.next()).await {
                Ok(Some(chunk)) => {
                    chunk.map_err(|error| BlobError::StreamFailed(error.to_string()))?
                }
                Ok(None) => break,
                Err(_) => return Err(deadline_expired()),
            };
            for plain in batch.push(chunk)? {
                hasher.update(&plain);
                let blocks;
                (encoder, blocks) = blocking(share, move || {
                    let mut encoder = encoder;
                    encoder.write(&plain).map(|blocks| (encoder, blocks))
                })
                .await?;
                stored += blocks.len() as u64;
                if !blocks.is_empty() {
                    settle(abandoned, idle, writer.write(blocks)).await?;
                }
            }
        }
        let size = batch.size;
        let plain = batch.rest();
        hasher.update(&plain);
        let (blocks, piece) = blocking(share, move || {
            let mut blocks = encoder.write(&plain)?;
            blocks.extend(encoder.flush()?);
            Ok((blocks, encoder.finish()?))
        })
        .await?;
        stored += blocks.len() as u64;
        if !blocks.is_empty() {
            settle(abandoned, idle, writer.write(blocks)).await?;
        }
        if stored != piece.stored_len() || size != piece.original_size() {
            let message = "the Pithos piece does not match the written bytes";
            return Err(BlobError::WriteError(message.to_string()));
        }
        settle(abandoned, self.io_timeout(), writer.close()).await?;
        Ok((size, piece))
    }

    /// Writes header, ordered stored parts and directory to a new path, checking lengths and offsets.
    /// The location names the upload key; BLAKE3 is set only if content trees match the final offsets.
    pub async fn compose_pieces(
        &self,
        request_bucket: &str,
        request_key: &str,
        resolved: ResolvedBackend,
        created_by: UserId,
        parts: Vec<MultipartPart>,
        share: WorkingShare,
    ) -> BlobEvent {
        let Some(plan) = resolved.encryption else {
            return BlobEvent::Error(BlobError::WriteError("pieces need a seal plan".into()));
        };
        // The completion reserved before it loaded the piece records and keeps it until here.
        let content = parts.iter().map(|part| part.location.blob_size).sum();
        // One supported size for every sealed copy, so any of them can be re-encoded later.
        if content > MAX_SIZE {
            let limit = MAX_SIZE;
            return BlobEvent::Error(BlobError::SizeLimitExceeded { limit });
        }
        if working_set(content) > share.bytes {
            return BlobEvent::Error(BlobError::SizeLimitExceeded { limit: share.bytes });
        }
        let composition = match compose_parts(&parts) {
            Ok(composition) => composition,
            Err(error) => return BlobEvent::Error(error),
        };
        let root = match self.registry.config_for(&resolved.backend) {
            Ok(config) => config.root.clone(),
            Err(error) => return BlobEvent::Error(error),
        };
        let ulid = Ulid::generate();
        let backend_path =
            match crate::blob::backend::build_backend_path(request_bucket, request_key, ulid) {
                Ok(path) => path,
                Err(error) => return BlobEvent::Error(BlobError::ConversionError(error)),
            };
        let layout = PithosLayout {
            stored_size: composition.archive_len(),
            metadata_digest: composition.metadata_digest(),
            storage_generation: plan.storage_generation,
        };
        let mut hashes = HashMap::new();
        if let Some(hash) = composition.content_hash() {
            hashes.insert(HASH_BLAKE3.to_string(), hash.to_vec());
        }
        let template = BackendLocation {
            backend: resolved.backend.clone(),
            storage_class: resolved.storage_class.clone(),
            root,
            storage_bucket: String::new(),
            backend_path,
            ulid,
            format: StoredFormat::pithos(layout, plan.key),
            created_by,
            created_at: SystemTime::now(),
            staging: false,
            partial: false,
            blob_size: parts.iter().map(|part| part.location.blob_size).sum(),
            hashes,
        };
        let Some(mut reservation) = self.hold_reservation(template.ulid) else {
            let message = "too many active blob reservations".to_string();
            return BlobEvent::Error(BlobError::WriteError(message));
        };
        let location = match self.reserve_bucket(&resolved.backend, &template).await {
            Ok(location) => location,
            Err(error) => return BlobEvent::Error(error),
        };
        let written = self.write_composed(&location, &composition, &parts).await;
        match written {
            Ok(()) => {
                reservation.retain();
                match self.finalize_reservation(&location).await {
                    Ok(()) => BlobEvent::WriteFinished { location },
                    Err(error) => BlobEvent::Error(BlobError::WriteCleanup {
                        location,
                        message: error.to_string(),
                    }),
                }
            }
            Err(error @ BlobError::WriteCleanup { .. }) => {
                reservation.retain();
                BlobEvent::Error(error)
            }
            Err(error) => {
                _ = self.release_reservation(&location).await;
                BlobEvent::Error(error)
            }
        }
    }

    /// Reserves a transfer slot, then the working set of a composition over at most `content`
    /// bytes, clipped to the node budget, before the completion loads any piece record. The
    /// composition reuses that slot, so it never waits for one while it holds memory.
    pub async fn reserve_compose(&self, content: u64) -> BlobEvent {
        let slot = match Arc::clone(&self.transfer_slots).acquire_owned().await {
            Ok(slot) => slot,
            Err(_) => return BlobEvent::Error(BlobError::Closed),
        };
        let bytes = working_set(content).min(WORKING_SET);
        match self.reserve_pithos(bytes).await {
            Ok(share) => BlobEvent::ComposeReserved {
                share: WorkingShare::new(bytes, Arc::new((slot, share))),
            },
            Err(error) => BlobEvent::Error(error),
        }
    }

    async fn write_composed(
        &self,
        location: &BackendLocation,
        composition: &Composition,
        parts: &[MultipartPart],
    ) -> Result<(), BlobError> {
        let operator = self.operator_from_location(location)?;
        let path = self.object_path(location)?;
        let backend = self.registry.config_for(&location.backend)?.backend_type;
        let chunk = compose_chunk(&backend, composition.archive_len(), true);
        let opened = match chunk {
            Some(chunk) => {
                let writer = operator.writer_with(&path).chunk(chunk).into_future();
                timeout(self.io_timeout(), writer).await
            }
            None => timeout(self.io_timeout(), operator.writer(&path)).await,
        };
        let mut writer = match opened {
            Ok(Ok(writer)) => writer,
            Ok(Err(error)) => return Err(BlobError::OperatorCreationFailed(error.to_string())),
            Err(_) => return Err(deadline_expired()),
        };
        let mut abandoned = false;
        let written = self
            .copy_pieces(&mut writer, &mut abandoned, composition, parts)
            .await;
        let Err(error) = written else {
            return Ok(());
        };
        let cleaned = self
            .clean_partial(
                Some(&mut writer),
                abandoned,
                Some(&operator),
                Some(&path),
                Some(location),
            )
            .await;
        match cleaned {
            Ok(()) => Err(error),
            Err(cleanup) => Err(BlobError::WriteCleanup {
                location: location.clone(),
                message: format!("{error}; {cleanup}"),
            }),
        }
    }

    async fn copy_pieces(
        &self,
        writer: &mut Writer,
        abandoned: &mut bool,
        composition: &Composition,
        parts: &[MultipartPart],
    ) -> Result<(), BlobError> {
        let idle = self.transfer_idle_timeout();
        let header = composition.header();
        settle(abandoned, idle, writer.write(header.to_vec())).await?;
        let mut offset = header.len() as u64;
        for (part, start) in parts.iter().zip(composition.piece_offsets()) {
            let expected = part.piece.as_ref().map(|piece| piece.stored_len);
            if offset != *start || expected.is_none() {
                return Err(mismatch());
            }
            let copied = self.copy_part(writer, abandoned, &part.location).await?;
            if Some(copied) != expected {
                return Err(mismatch());
            }
            offset = offset.checked_add(copied).ok_or_else(mismatch)?;
        }
        let directory = composition.directory();
        let end = offset.checked_add(directory.len() as u64);
        if end != Some(composition.archive_len()) {
            return Err(mismatch());
        }
        settle(abandoned, idle, writer.write(directory.to_vec())).await?;
        settle(abandoned, idle, writer.close()).await?;
        Ok(())
    }

    /// Copies the stored bytes of one part unchanged and returns their length.
    async fn copy_part(
        &self,
        writer: &mut Writer,
        abandoned: &mut bool,
        part: &BackendLocation,
    ) -> Result<u64, BlobError> {
        let operator = self.operator_from_location(part)?;
        let path = self.object_path(part)?;
        let read_error = |error: opendal::Error| BlobError::ReadError(error.to_string());
        let opening = async {
            let reader = operator.reader(&path).await.map_err(read_error)?;
            reader.into_bytes_stream(..).await.map_err(read_error)
        };
        let reader = timeout(self.io_timeout(), opening)
            .await
            .map_err(|_| BlobError::ReadError("timed out opening a part".to_string()))??;
        let mut reader = BackendStream::new(reader);
        let idle = self.transfer_idle_timeout();
        let mut copied = 0u64;
        loop {
            let next = timeout(idle, reader.next())
                .await
                .map_err(|_| BlobError::ReadError("part reader idle timeout".to_string()))?;
            let Some(bytes) = next else {
                return Ok(copied);
            };
            let bytes = bytes.map_err(|error| BlobError::ReadError(error.to_string()))?;
            copied += bytes.len() as u64;
            settle(abandoned, idle, writer.write(bytes)).await?;
        }
    }
}

/// Fixed 4 MiB blocks with the cipher, key mode and compression of `upload`, keyed by the part
/// number and granted to the bucket key and the object key if given. Content hashing stays on
/// in both key modes when an offset is known.
fn piece_encoder(
    upload: &UploadEncryption,
    part_number: u16,
    content_offset: Option<u64>,
    object: Option<[u8; 32]>,
) -> Result<PieceEncoder, BlobError> {
    let plan = &upload.plan;
    let recipients = std::iter::once(plan.public_key)
        .chain(object)
        .map(|key| {
            PublicKey::from_raw(key).map_err(|error| BlobError::WriteError(error.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let processing = ProcessingOptions::new(true, pithos_level(upload.compression))
        .and_then(|options| options.with_cipher(cipher(plan.cipher)))
        .and_then(|options| options.with_key_mode(key_mode(plan.block_keys)))
        .map_err(write_error)?;
    let encoder = PieceEncoder::new(u64::from(part_number), recipients, processing)
        .and_then(|encoder| encoder.with_chunking(Chunking::Fixed(PART_BLOCK)))
        .and_then(|encoder| encoder.with_content_hash(content_offset.is_some()));
    match content_offset {
        Some(offset) => encoder.and_then(|encoder| encoder.with_content_offset(offset)),
        None => encoder,
    }
    .map_err(write_error)
}

/// The composition of the saved pieces in part order. Each record must name its part number
/// and agree with the stored part's sizes.
fn compose_parts(parts: &[MultipartPart]) -> Result<Composition, BlobError> {
    let mut pieces = Vec::with_capacity(parts.len());
    for part in parts {
        let record = part.piece.as_ref().ok_or_else(mismatch)?;
        let piece = Piece::from_bytes(&record.record).map_err(write_error)?;
        let consistent = piece.key_id() == u64::from(part.part_number)
            && piece.stored_len() == record.stored_len
            && piece.original_size() == part.location.blob_size;
        if !consistent {
            return Err(mismatch());
        }
        pieces.push(piece);
    }
    let path = ArchivePath::new(OBJECT_PATH).map_err(write_error)?;
    compose(path, EntryMetadata::new(0, 0, 0o644), &pieces).map_err(write_error)
}

/// Runs sealing on the blocking pool. The task keeps `share`, so a cancelled part does not free
/// the budget while detached work still holds the encoder and its buffers.
pub(in crate::blob) async fn blocking<T: Send + 'static>(
    share: &Share,
    task: impl FnOnce() -> Result<T, PithosError> + Send + 'static,
) -> Result<T, BlobError> {
    let hook = TokioBlocking(Some(Arc::clone(share)));
    hook.spawn_blocking(task).await.map_err(write_error)
}

/// Plaintext of one part in whole blocks. The part cap is enforced on received bytes before
/// anything is encoded, and a large chunk is taken in block slices.
pub(in crate::blob) struct PartBatch {
    pending: BytesMut,
    size: u64,
    cap: u64,
}

impl PartBatch {
    pub(in crate::blob) fn new(cap: u64) -> Self {
        Self {
            pending: BytesMut::new(),
            size: 0,
            cap,
        }
    }

    /// Adds `chunk` and returns the blocks it completes.
    pub(in crate::blob) fn push(&mut self, mut chunk: Bytes) -> Result<Vec<Bytes>, BlobError> {
        let size = self.size.checked_add(chunk.len() as u64);
        self.size = size
            .filter(|size| *size <= self.cap)
            .ok_or(BlobError::SizeLimitExceeded { limit: self.cap })?;
        let mut blocks = Vec::new();
        while !chunk.is_empty() {
            if self.pending.is_empty() && chunk.len() >= PART_BLOCK {
                blocks.push(chunk.split_to(PART_BLOCK));
                continue;
            }
            let take = (PART_BLOCK - self.pending.len()).min(chunk.len());
            self.pending.extend_from_slice(&chunk.split_to(take));
            if self.pending.len() == PART_BLOCK {
                blocks.push(self.pending.split().freeze());
            }
        }
        Ok(blocks)
    }

    /// The bytes after the last whole block.
    pub(in crate::blob) fn rest(self) -> Bytes {
        self.pending.freeze()
    }
}

/// Runs one writer call within `limit`. A call cut off by the limit must not be polled again,
/// so it marks the writer abandoned.
async fn settle<T>(
    abandoned: &mut bool,
    limit: Duration,
    call: impl Future<Output = opendal::Result<T>>,
) -> Result<T, BlobError> {
    match timeout(limit, call).await {
        Ok(result) => result.map_err(|error| BlobError::WriteError(error.to_string())),
        Err(_) => {
            *abandoned = true;
            Err(deadline_expired())
        }
    }
}

fn deadline_expired() -> BlobError {
    BlobError::WriteError("blob write deadline expired".to_string())
}

fn mismatch() -> BlobError {
    BlobError::IntegrityCheckFailed("a stored part does not match its piece record".to_string())
}
