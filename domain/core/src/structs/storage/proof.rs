//! Defines the stored proof that a linked file still holds the bytes its location recorded.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::errors::ConversionError;
use crate::id_mint::named_id;
use crate::structs::storage::blob::BackendLocation;
use crate::types::{Key, Value};
use serde::{Deserialize, Serialize};
use ulid::Ulid;

/// Bytes of a linked file one block hash covers; the last block may be shorter.
pub const PROOF_BLOCK: u64 = 1024 * 1024;
/// Block hashes one proof page holds.
pub const PAGE_BLOCKS: u64 = 1024;

/// One page of the proof of a linked location without a provider version. Page 0 names the kind;
/// block hashes go on at the following pages, `PAGE_BLOCKS` per page.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FileProof {
    /// A strong ETag the storage answered the hashed bytes with; every read names it.
    ETag(String),
    /// The BLAKE3 of each block of this page, made from the bytes the location recorded.
    Blocks(Vec<[u8; 32]>),
    /// The file was found with other bytes; every read is refused.
    Changed,
}

impl FileProof {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// The id a location's proof is kept under: its location id bound to its recorded BLAKE3, so an
/// id that comes to name other bytes, as after a rename, finds no proof of the earlier ones.
pub fn proof_id(location: &BackendLocation) -> Ulid {
    let hash = location.get_blake3().unwrap_or_default();
    named_id(hash, &location.ulid.to_string())
}

/// The key a proof row of `written` takes for `adopted`, an older location of the same file and
/// bytes; `None` for another file, whose proof never covers this one.
pub fn adopted_key(key: &Key, written: &BackendLocation, adopted: &BackendLocation) -> Option<Key> {
    let same = adopted.same_object(written) && adopted.get_blake3() == written.get_blake3();
    let page = key.get(16..).filter(|_| same)?;
    Some([&proof_id(adopted).to_bytes()[..], page].concat().into())
}

/// The key of page `page` of the proof kept under `location`, a [`proof_id`].
pub fn proof_key(location: Ulid, page: u64) -> Key {
    let mut key = location.to_bytes().to_vec();
    key.extend_from_slice(&page.to_be_bytes());
    key.into()
}

/// Every page key the proof of a linked file of `size` bytes can use.
pub fn proof_keys(location: Ulid, size: u64) -> impl Iterator<Item = Key> {
    let pages = size.div_ceil(PROOF_BLOCK).div_ceil(PAGE_BLOCKS).max(1);
    (0..pages).map(move |page| proof_key(location, page))
}

/// The proof rows of a hashed linked file: none beside a provider version, else its block hashes
/// page by page, else the ETag its read answered with.
pub fn proof_rows(
    location: Ulid,
    version: Option<&str>,
    etag: Option<String>,
    blocks: Option<Vec<[u8; 32]>>,
) -> Result<Vec<(Key, Value)>, ConversionError> {
    if version.is_some() {
        return Ok(Vec::new());
    }
    let pages = match (blocks, etag) {
        (Some(blocks), _) => (blocks.chunks(PAGE_BLOCKS as usize))
            .map(|page| FileProof::Blocks(page.to_vec()))
            .collect(),
        (None, Some(etag)) => vec![FileProof::ETag(etag)],
        (None, None) => Vec::new(),
    };
    let rows = pages.into_iter().enumerate();
    rows.map(|(page, proof)| -> Result<(Key, Value), ConversionError> {
        Ok((proof_key(location, page as u64), proof.to_bytes()?.into()))
    })
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_follow_kind() {
        let location = Ulid::from_bytes([7; 16]);
        let etag = || Some("\"tag\"".to_string());
        assert!(
            proof_rows(location, Some("v1"), etag(), None)
                .unwrap()
                .is_empty()
        );
        let held = proof_rows(location, None, etag(), None).unwrap();
        let stored = FileProof::ETag("\"tag\"".to_string()).to_bytes().unwrap();
        assert_eq!(held, vec![(proof_key(location, 0), Value::from(stored))]);
        // Block hashes win over an ETag reads cannot be held to, one page per 1,024 blocks.
        let blocks = vec![[1u8; 32]; PAGE_BLOCKS as usize + 1];
        let pages = proof_rows(location, None, etag(), Some(blocks)).unwrap();
        assert_eq!(pages.len(), 2);
        assert_eq!(pages[1].0, proof_key(location, 1));
        let last = FileProof::from_bytes(&pages[1].1).unwrap();
        assert_eq!(last, FileProof::Blocks(vec![[1; 32]]));
        assert_eq!(proof_keys(location, 0).count(), 1);
        assert_eq!(
            proof_keys(location, PROOF_BLOCK * PAGE_BLOCKS + 1).count(),
            2
        );
    }
}
