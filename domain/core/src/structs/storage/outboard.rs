//! Builds and verifies paged BLAKE3 bao outboards stored for large plain copies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::keyspaces::BLOB_OUTBOARD_KEYSPACE;
use crate::structs::storage::blob::{BackendLocation, BlobCleanupWork};
use crate::structs::storage::format::StoredLayout;
use crate::types::{Key, Value};
use bytes::{Bytes, BytesMut};

/// Plain copies of this size or more persist their bao outboard (64 MiB).
pub const OUTBOARD_MIN_SIZE: u64 = 64 << 20;
/// Outboard bytes stored in one keyspace page (64 KiB).
pub const OUTBOARD_PAGE_BYTES: usize = 64 << 10;
/// Chunk log of `BAO_BLOCK_SIZE` (1 MiB blocks).
pub const OUTBOARD_CHUNK_LOG: u8 = 10;

const PREFIX_LEN: usize = 41;
const KEY_LEN: usize = 45;
const CHECKSUM_LEN: usize = 32;

/// Whether `location` is a managed plain copy whose bao outboard is stored on disk.
pub fn stores_outboard(location: &BackendLocation, min_size: u64) -> bool {
    let plain = matches!(
        location.format.layout,
        StoredLayout::Raw | StoredLayout::Frames(_)
    );
    location.blob_size >= min_size && !location.is_external() && plain
}

/// Key prefix of one file's outboard pages: BLAKE3 (32), size (8 BE) and chunk log (1).
pub fn outboard_prefix(blake3: [u8; 32], size: u64, log: u8) -> Vec<u8> {
    [&blake3[..], &size.to_be_bytes()[..], &[log][..]].concat()
}

/// Key of one outboard page: the 41-byte prefix followed by big-endian `page`.
pub fn outboard_key(prefix: &[u8], page: u32) -> Key {
    [prefix, &page.to_be_bytes()[..]].concat().into()
}

/// Splits `data` into pages with page 0 last, prefixed by the BLAKE3 of all of `data`.
pub fn outboard_pages(
    (blake3, size, log): ([u8; 32], u64, u8),
    data: &[u8],
    page_bytes: usize,
) -> Vec<(Key, Value)> {
    let mut chunks = data.chunks(page_bytes.max(1));
    let Some(first) = chunks.next().filter(|_| page_bytes > 0) else {
        return Vec::new();
    };
    let prefix = outboard_prefix(blake3, size, log);
    let mut rows = Vec::with_capacity(data.len().div_ceil(page_bytes));
    for (offset, chunk) in chunks.enumerate() {
        let Ok(page) = u32::try_from(offset + 1) else {
            return Vec::new();
        };
        rows.push((outboard_key(&prefix, page), chunk.to_vec().into()));
    }
    let head = [blake3::hash(data).as_bytes().as_slice(), first].concat();
    rows.push((outboard_key(&prefix, 0), head.into()));
    rows
}

/// Reassembles stored pages and verifies their order, length and whole-outboard BLAKE3.
pub fn decode_outboard(rows: &[(Key, Value)], expected: usize) -> Option<Bytes> {
    let mut out = BytesMut::with_capacity(expected);
    let mut checksum = [0u8; CHECKSUM_LEN];
    for (index, (key, value)) in rows.iter().enumerate() {
        let page = key
            .get(PREFIX_LEN..KEY_LEN)
            .filter(|_| key.len() == KEY_LEN)?;
        if u32::from_be_bytes(page.try_into().ok()?) != u32::try_from(index).ok()? {
            return None;
        }
        let chunk = if index == 0 {
            checksum.copy_from_slice(value.get(..CHECKSUM_LEN)?);
            &value[CHECKSUM_LEN..]
        } else {
            value.as_ref()
        };
        if chunk.is_empty() || out.len().checked_add(chunk.len())? > expected {
            return None;
        }
        out.extend_from_slice(chunk);
    }
    let valid = expected > 0 && out.len() == expected;
    (valid && blake3::hash(&out).as_bytes() == &checksum).then(|| out.freeze())
}

/// Cleanup work dropping stored outboard pages of a freed plain copy of at least `min_size`.
pub fn drop_outboard_work(location: &BackendLocation, min_size: u64) -> Option<BlobCleanupWork> {
    let blake3 = location
        .get_blake3()
        .filter(|_| stores_outboard(location, min_size))?;
    Some(BlobCleanupWork::DropRows {
        key_space: BLOB_OUTBOARD_KEYSPACE.to_string(),
        prefix: outboard_prefix(
            blake3.try_into().ok()?,
            location.blob_size,
            OUTBOARD_CHUNK_LOG,
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::structs::checksum::HASH_BLAKE3;
    use crate::structs::storage::blob::BackendRef;
    use crate::structs::storage::encryption::BucketKeyRef;
    use crate::structs::storage::format::{FrameLayout, PithosLayout, StoredFormat};
    use std::collections::HashMap;
    use std::time::SystemTime;
    use ulid::Ulid;

    fn sample_location(size: u64, format: StoredFormat) -> BackendLocation {
        BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "bucket".to_string(),
            backend_path: "obj".to_string(),
            ulid: Ulid::from_bytes([1; 16]),
            format,
            created_by: Default::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: size,
            hashes: HashMap::from([(HASH_BLAKE3.to_string(), vec![7; 32])]),
        }
    }

    #[test]
    fn pages_round_trip() {
        let hash = [9u8; 32];
        let data: Vec<u8> = (0u8..160).collect();
        let prefix = outboard_prefix(hash, OUTBOARD_MIN_SIZE, OUTBOARD_CHUNK_LOG);
        let mut rows = outboard_pages((hash, OUTBOARD_MIN_SIZE, OUTBOARD_CHUNK_LOG), &data, 64);
        assert_eq!(rows.len(), 3);
        // Page 0 is emitted last with the 32-byte checksum prefix.
        assert_eq!(rows[2].0, outboard_key(&prefix, 0));
        assert_eq!(rows[2].1.len(), 32 + 64);
        assert_eq!(rows[0].0.len(), KEY_LEN);

        // Scan order puts pages 0, 1, 2 in ascending key order.
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(
            decode_outboard(&rows, data.len()),
            Some(Bytes::from(data.clone()))
        );
        // A missing tail page, missing page 0 or flipped byte is rejected.
        assert!(decode_outboard(&rows[..2], data.len()).is_none());
        assert!(decode_outboard(&rows[1..], data.len()).is_none());
        let mut flipped = rows.clone();
        let mut bad = flipped[1].1.to_vec();
        bad[0] ^= 1;
        flipped[1].1 = bad.into();
        assert!(decode_outboard(&flipped, data.len()).is_none());
    }

    #[test]
    fn filters_copy_kinds() {
        let raw = sample_location(OUTBOARD_MIN_SIZE, StoredFormat::default());
        assert!(drop_outboard_work(&raw, OUTBOARD_MIN_SIZE).is_some());
        let small = sample_location(OUTBOARD_MIN_SIZE - 1, StoredFormat::default());
        assert!(drop_outboard_work(&small, OUTBOARD_MIN_SIZE).is_none());
        let framed = sample_location(
            OUTBOARD_MIN_SIZE,
            StoredFormat {
                layout: StoredLayout::Frames(Box::new(FrameLayout {
                    level: 3,
                    frames: 64,
                    stored_size: 100,
                    index_hash: [2; 32],
                })),
                ..StoredFormat::default()
            },
        );
        assert!(drop_outboard_work(&framed, OUTBOARD_MIN_SIZE).is_some());
        let pithos = sample_location(
            OUTBOARD_MIN_SIZE,
            StoredFormat::pithos(
                PithosLayout {
                    stored_size: 100,
                    metadata_digest: [3; 32],
                    storage_generation: 0,
                },
                BucketKeyRef::new(Ulid::from_bytes([4; 16]), 1),
            ),
        );
        assert!(drop_outboard_work(&pithos, OUTBOARD_MIN_SIZE).is_none());
        let mut linked = raw;
        linked.backend = BackendRef::Group(Ulid::from_bytes([5; 16]));
        linked.storage_bucket = String::new();
        assert!(drop_outboard_work(&linked, OUTBOARD_MIN_SIZE).is_none());
    }
}
