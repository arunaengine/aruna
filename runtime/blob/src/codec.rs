//! Stores blobs in the zstd seekable format: 1 MiB zstd frames, a skippable frame with the BLAKE3
//! of each stored frame, then the seek table. The location record keeps the BLAKE3 of both.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::errors::BlobError;
use aruna_core::structs::storage::format::{FrameLayout, PartFrame};
use bytes::{Bytes, BytesMut};
use std::any::Any;
use std::ops::Range;
use std::sync::Arc;
use zstd::zstd_safe::{CParameter, DParameter};

pub(crate) const FRAME_SIZE: u64 = 1 << 20;
const SKIPPABLE_MAGIC: u32 = 0x184D_2A5E;
const DIGEST_MAGIC: u32 = 0x184D_2A50;
/// Skippable frame that pads a provider part; its table entry has original size 0.
const PADDING_MAGIC: u32 = 0x184D_2A51;
/// Smallest S3 part other than the last.
pub(crate) const PART_MIN: u64 = 5 << 20;
const SEEKABLE_MAGIC: u32 = 0x8F92_EAB1;
/// Stored size and original size of one frame.
const ENTRY_LEN: u64 = 8;
const DIGEST_LEN: u64 = 32;
/// Skippable frame header (magic, size) and table footer (frame count, descriptor, magic).
const HEADER_LEN: u64 = 8;
const FOOTER_LEN: u64 = 9;
/// A zstd window of 1 MiB covers any frame; larger windows are refused.
const WINDOW_LOG: u32 = 20;
/// Frames of the largest S3 object (5 TiB). Bounds the tail read before any frame.
const MAX_FRAMES: u64 = 5 << 20;
/// Parts of the largest S3 multipart upload; each may end with one short frame.
const MAX_PARTS: u64 = 10_000;
/// Table entries of the largest object: its full frames, then one short frame and one padding
/// entry per part.
const MAX_ENTRIES: u64 = MAX_FRAMES + 2 * MAX_PARTS;
/// Largest zstd block; raw frames are cut into blocks of this size.
const BLOCK_MAX: usize = 128 << 10;

fn frame_count(size: u64) -> u64 {
    size.div_ceil(FRAME_SIZE)
}

/// Length of the digest frame and seek table that end an object of `frames` frames.
fn table_len(frames: u64) -> u64 {
    2 * HEADER_LEN + frames * (DIGEST_LEN + ENTRY_LEN) + FOOTER_LEN
}

/// Whether `frames` entries can hold `size`: frames of at most 1 MiB, and per part one short
/// frame and one padding entry.
fn plausible_frames(size: u64, frames: u64) -> bool {
    let least = frame_count(size);
    frames <= MAX_ENTRIES && frames >= least && frames <= (least + 2 * MAX_PARTS).min(2 * size)
}

fn integrity(message: &str) -> BlobError {
    BlobError::IntegrityCheckFailed(message.to_string())
}

fn read_u32(bytes: &[u8], at: usize) -> u32 {
    let mut value = [0; 4];
    value.copy_from_slice(&bytes[at..at + 4]);
    u32::from_le_bytes(value)
}

/// Memory the zstd compressor of `level` uses for a 1 MiB frame, rounded up to whole MiB.
pub(crate) fn compressor_memory(level: u8) -> u64 {
    let mib = match level {
        0..=2 => 1,
        3 => 2,
        4..=6 => 3,
        7..=8 => 6,
        9..=12 => 11,
        13..=17 => 17,
        _ => 18,
    };
    mib << 20
}

/// Compresses one frame with a zstd checksum. A frame that saves less than
/// max(1 KiB, 5 percent) is stored as raw blocks instead.
pub(crate) fn encode_frame(raw: Bytes, level: u8) -> Result<Bytes, BlobError> {
    let failed =
        |error: std::io::Error| BlobError::WriteError(format!("zstd compression failed: {error}"));
    let mut compressor = zstd::bulk::Compressor::new(i32::from(level)).map_err(failed)?;
    compressor
        .set_parameter(CParameter::ChecksumFlag(true))
        .map_err(failed)?;
    let mut compressed = compressor.compress(&raw).map_err(failed)?;
    // The output buffer is sized for the worst case; a kept frame holds only its bytes.
    compressed.shrink_to_fit();
    let wanted = 1024.max(raw.len() / 20);
    match raw.len().saturating_sub(compressed.len()) >= wanted {
        true => Ok(Bytes::from(compressed)),
        false => Ok(raw_frame(&raw)),
    }
}

/// A zstd frame of raw blocks: single segment, 4 byte content size, no checksum.
fn raw_frame(raw: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(raw.len() + 9 + 3 * raw.len().div_ceil(BLOCK_MAX));
    out.extend_from_slice(&0xFD2F_B528u32.to_le_bytes());
    out.extend_from_slice(&[0xA0]);
    out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    let mut blocks = raw.chunks(BLOCK_MAX).peekable();
    while let Some(block) = blocks.next() {
        let header = ((block.len() as u32) << 3) | u32::from(blocks.peek().is_none());
        out.extend_from_slice(&header.to_le_bytes()[..3]);
        out.extend_from_slice(block);
    }
    out.freeze()
}

/// Padding a part of `stored` bytes needs to reach `PART_MIN`; zero when it is large enough.
pub(crate) fn padding_len(stored: u64) -> u32 {
    match PART_MIN.checked_sub(stored) {
        None | Some(0) => 0,
        Some(missing) => missing.max(HEADER_LEN) as u32,
    }
}

/// A skippable frame of `len` bytes, zero after its header.
pub(crate) fn padding(len: u32) -> Bytes {
    let mut out = BytesMut::zeroed(len as usize);
    out[..4].copy_from_slice(&PADDING_MAGIC.to_le_bytes());
    out[4..8].copy_from_slice(&(len - HEADER_LEN as u32).to_le_bytes());
    out.freeze()
}

/// Refuses another entry after `entries` once the table holds `MAX_ENTRIES`.
fn entry_room(entries: u64) -> Result<(), BlobError> {
    match entries < MAX_ENTRIES {
        true => Ok(()),
        false => Err(BlobError::WriteError(
            "object has too many frames".to_string(),
        )),
    }
}

/// Collects the seek table while frames are written.
pub(crate) struct FrameWriter {
    level: u8,
    frames: Vec<PartFrame>,
    stored: u64,
}

impl FrameWriter {
    pub(crate) fn new(level: u8) -> Self {
        Self {
            level,
            frames: Vec::new(),
            stored: 0,
        }
    }

    pub(crate) fn push(&mut self, original: usize, stored: &[u8]) -> Result<(), BlobError> {
        let too_large = || BlobError::WriteError("frame is too large".to_string());
        if original == 0 || original as u64 > FRAME_SIZE {
            return Err(too_large());
        }
        self.entry(PartFrame {
            stored: u32::try_from(stored.len()).map_err(|_| too_large())?,
            original: original as u32,
            digest: *blake3::hash(stored).as_bytes(),
        })
    }

    /// Adds the entry of a frame written elsewhere.
    pub(crate) fn entry(&mut self, frame: PartFrame) -> Result<(), BlobError> {
        entry_room(self.frames.len() as u64)?;
        self.stored += u64::from(frame.stored);
        self.frames.push(frame);
        Ok(())
    }

    /// Adds the entry of a padding frame of `len` bytes.
    pub(crate) fn pad(&mut self, len: u32) -> Result<(), BlobError> {
        self.entry(PartFrame {
            stored: len,
            original: 0,
            digest: *blake3::hash(&padding(len)).as_bytes(),
        })
    }

    /// Returns the digests and seek table that end the object and the layout record that names them.
    pub(crate) fn finish(self) -> Result<(Vec<u8>, FrameLayout), BlobError> {
        let too_large = |_| BlobError::WriteError("seek table is too large".to_string());
        let count = self.frames.len() as u64;
        let frame_size = u32::try_from(count * ENTRY_LEN + FOOTER_LEN).map_err(too_large)?;
        let digest_size = u32::try_from(count * DIGEST_LEN).map_err(too_large)?;
        let mut table = Vec::with_capacity(table_len(count) as usize);
        table.extend_from_slice(&DIGEST_MAGIC.to_le_bytes());
        table.extend_from_slice(&digest_size.to_le_bytes());
        for frame in &self.frames {
            table.extend_from_slice(&frame.digest);
        }
        table.extend_from_slice(&SKIPPABLE_MAGIC.to_le_bytes());
        table.extend_from_slice(&frame_size.to_le_bytes());
        for frame in &self.frames {
            table.extend_from_slice(&frame.stored.to_le_bytes());
            table.extend_from_slice(&frame.original.to_le_bytes());
        }
        table.extend_from_slice(&(count as u32).to_le_bytes());
        table.push(0);
        table.extend_from_slice(&SEEKABLE_MAGIC.to_le_bytes());
        let layout = FrameLayout {
            level: self.level,
            frames: count as u32,
            stored_size: self.stored + table.len() as u64,
            index_hash: *blake3::hash(&table).as_bytes(),
        };
        Ok((table, layout))
    }
}

/// Memory reservation an encoder keeps alive in each compression task.
pub(crate) type Guard = Arc<dyn Any + Send + Sync>;

/// Cuts a byte stream into frames and returns the stored bytes to write, in order.
pub(crate) struct FrameEncoder {
    level: u8,
    pending: BytesMut,
    writer: FrameWriter,
    guard: Option<Guard>,
}

impl FrameEncoder {
    pub(crate) fn new(level: u8) -> Self {
        Self {
            level,
            pending: BytesMut::new(),
            writer: FrameWriter::new(level),
            guard: None,
        }
    }

    /// Each compression task holds `guard`, so a cancelled caller frees it only after the task.
    pub(crate) fn holding(mut self, guard: Guard) -> Self {
        self.guard = Some(guard);
        self
    }

    /// Copies at most one frame of input at a time, so a large chunk is never held twice.
    pub(crate) async fn push(&mut self, mut bytes: &[u8]) -> Result<Vec<Bytes>, BlobError> {
        let mut out = Vec::new();
        while !bytes.is_empty() {
            let take = (FRAME_SIZE as usize - self.pending.len()).min(bytes.len());
            self.pending.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.pending.len() as u64 == FRAME_SIZE {
                let frame = self.pending.split().freeze();
                out.push(self.encode(frame).await?);
            }
        }
        Ok(out)
    }

    async fn encode(&mut self, frame: Bytes) -> Result<Bytes, BlobError> {
        let (level, original, guard) = (self.level, frame.len(), self.guard.clone());
        let stored = tokio::task::spawn_blocking(move || {
            let stored = encode_frame(frame, level);
            drop(guard);
            stored
        })
        .await
        .map_err(|error| BlobError::WriteError(error.to_string()))??;
        self.writer.push(original, &stored)?;
        Ok(stored)
    }

    /// Encodes the last short frame and returns the closing bytes with the layout record.
    pub(crate) async fn finish(mut self) -> Result<(Vec<Bytes>, FrameLayout), BlobError> {
        let mut out = Vec::new();
        if !self.pending.is_empty() {
            let frame = std::mem::take(&mut self.pending).freeze();
            out.push(self.encode(frame).await?);
        }
        let (table, layout) = self.writer.finish()?;
        out.push(Bytes::from(table));
        Ok((out, layout))
    }

    /// Encodes the last short frame and returns it with the entries of all frames, without a table.
    pub(crate) async fn finish_part(
        mut self,
    ) -> Result<(Option<Bytes>, Vec<PartFrame>), BlobError> {
        let mut last = None;
        if !self.pending.is_empty() {
            let frame = std::mem::take(&mut self.pending).freeze();
            last = Some(self.encode(frame).await?);
        }
        Ok((last, self.writer.frames))
    }
}

/// Byte range of the digests and seek table, checked against the record before any read.
pub(crate) fn table_range(size: u64, layout: &FrameLayout) -> Result<Range<u64>, BlobError> {
    let frames = u64::from(layout.frames);
    if !plausible_frames(size, frames) {
        return Err(integrity("frame count does not fit the object size"));
    }
    let len = table_len(frames);
    if layout.stored_size < len {
        return Err(integrity("stored size is too small for the seek table"));
    }
    Ok(layout.stored_size - len..layout.stored_size)
}

/// The checked seek table: where each frame starts in the stored object and in the original
/// bytes, and its BLAKE3.
#[derive(Debug)]
pub(crate) struct FrameIndex {
    size: u64,
    /// One stored start per frame, then the end of the last frame.
    offsets: Vec<u64>,
    /// One original start per frame, then the object size.
    starts: Vec<u64>,
    digests: Vec<[u8; 32]>,
}

impl FrameIndex {
    /// Verifies the table hash before using any value, then checks every frame bound.
    pub(crate) fn parse(size: u64, layout: &FrameLayout, tail: &[u8]) -> Result<Self, BlobError> {
        let frames = u64::from(layout.frames);
        if !plausible_frames(size, frames) || tail.len() as u64 != table_len(frames) {
            return Err(integrity("seek table has the wrong length"));
        }
        if blake3::hash(tail).as_bytes() != &layout.index_hash {
            return Err(integrity("seek table hash mismatch"));
        }
        let split = (HEADER_LEN + frames * DIGEST_LEN) as usize;
        let (digests, table) = tail.split_at(split);
        if read_u32(digests, 0) != DIGEST_MAGIC
            || u64::from(read_u32(digests, 4)) != frames * DIGEST_LEN
        {
            return Err(integrity("frame digest header is invalid"));
        }
        let digests = digests[HEADER_LEN as usize..]
            .as_chunks::<{ DIGEST_LEN as usize }>()
            .0
            .to_vec();
        let footer = table.len() - FOOTER_LEN as usize;
        if read_u32(table, 0) != SKIPPABLE_MAGIC
            || u64::from(read_u32(table, 4)) != table.len() as u64 - HEADER_LEN
            || u64::from(read_u32(table, footer)) != frames
            || table[footer + 4] != 0
            || read_u32(table, footer + 5) != SEEKABLE_MAGIC
        {
            return Err(integrity("seek table header or footer is invalid"));
        }
        let bound = zstd::zstd_safe::compress_bound(FRAME_SIZE as usize) as u64;
        let entries = &table[HEADER_LEN as usize..footer];
        let mut offsets = Vec::with_capacity(frames as usize + 1);
        let mut starts = Vec::with_capacity(frames as usize + 1);
        let (mut start, mut position) = (0u64, 0u64);
        for entry in entries.as_chunks::<{ ENTRY_LEN as usize }>().0 {
            let stored = u64::from(read_u32(entry, 0));
            let original = u64::from(read_u32(entry, 4));
            let frame = stored > 0 && stored <= bound && original > 0 && original <= FRAME_SIZE;
            let padding = original == 0 && (HEADER_LEN..=PART_MIN).contains(&stored);
            if !frame && !padding {
                return Err(integrity("seek table entry is invalid"));
            }
            offsets.push(start);
            starts.push(position);
            start += stored;
            position += original;
        }
        offsets.push(start);
        starts.push(position);
        if start + tail.len() as u64 != layout.stored_size || position != size {
            return Err(integrity("frames do not fill the stored object"));
        }
        Ok(Self {
            size,
            offsets,
            starts,
            digests,
        })
    }

    /// The frame that holds original byte `position`, which must be below the object size.
    /// Padding shares its start with the frame after it, so it is never the answer.
    pub(crate) fn frame_at(&self, position: u64) -> u64 {
        (self.starts.partition_point(|start| *start <= position) - 1) as u64
    }

    /// Original byte range of one frame.
    pub(crate) fn original_range(&self, frame: u64) -> Range<u64> {
        self.starts[frame as usize]..self.starts[frame as usize + 1]
    }

    pub(crate) fn original_len(&self, frame: u64) -> u64 {
        self.starts[frame as usize + 1] - self.starts[frame as usize]
    }

    /// Stored byte range of one frame.
    pub(crate) fn frame_range(&self, frame: u64) -> Range<u64> {
        self.offsets[frame as usize]..self.offsets[frame as usize + 1]
    }

    /// Frames from `first` up to `last` whose stored bytes and original bytes each fit
    /// `budget` together. Skips padding before `first` and ends before padding. Always holds a frame.
    pub(crate) fn fetch_frames(&self, mut first: u64, last: u64, budget: u64) -> Range<u64> {
        while self.original_len(first) == 0 && first < last {
            first += 1;
        }
        let (start, original) = (self.offsets[first as usize], self.starts[first as usize]);
        let mut end = first + 1;
        while end <= last
            && self.original_len(end) > 0
            && self.offsets[end as usize + 1] - start <= budget
            && self.starts[end as usize + 1] - original <= budget
        {
            end += 1;
        }
        first..end
    }

    /// Stored byte range of the frames in `frames`.
    pub(crate) fn frames_range(&self, frames: &Range<u64>) -> Range<u64> {
        self.offsets[frames.start as usize]..self.offsets[frames.end as usize]
    }

    /// BLAKE3 of the stored bytes of one frame.
    pub(crate) fn digest(&self, frame: u64) -> &[u8; 32] {
        &self.digests[frame as usize]
    }

    pub(crate) fn size(&self) -> u64 {
        self.size
    }

    /// Bytes the parsed table holds in memory.
    pub(crate) fn memory(&self) -> usize {
        2 * self.offsets.len() * size_of::<u64>() + self.digests.len() * DIGEST_LEN as usize
    }
}

/// Checks the stored frame against its digest, then decodes it into exactly `expected` bytes.
pub(crate) fn decode_frame(
    expected: u64,
    digest: &[u8; 32],
    stored: Bytes,
) -> Result<Bytes, BlobError> {
    if blake3::hash(&stored).as_bytes() != digest {
        return Err(integrity("frame digest mismatch"));
    }
    match zstd::zstd_safe::get_frame_content_size(&stored) {
        Ok(Some(size)) if size == expected => {}
        _ => return Err(integrity("zstd frame declares the wrong size")),
    }
    let mut decoder =
        zstd::bulk::Decompressor::new().map_err(|error| BlobError::ReadError(error.to_string()))?;
    decoder
        .set_parameter(DParameter::WindowLogMax(WINDOW_LOG))
        .map_err(|error| BlobError::ReadError(error.to_string()))?;
    let mut out = Vec::with_capacity(expected as usize);
    decoder
        .decompress_to_buffer(&stored, &mut out)
        .map_err(|error| integrity(&format!("zstd frame does not decode: {error}")))?;
    if out.len() as u64 != expected {
        return Err(integrity("zstd frame decoded to the wrong size"));
    }
    Ok(Bytes::from(out))
}

#[cfg(test)]
#[path = "codec_tests.rs"]
pub(crate) mod tests;
