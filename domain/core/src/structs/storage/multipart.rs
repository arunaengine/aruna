//! Defines multipart upload records: upload state, part keys, parts and their checksums.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::errors::ConversionError;
use crate::structs::checksum::{ChecksumAlgorithm, HASH_MD5};
use crate::structs::placement::policy::{PlacementPolicyError, PlacementPolicyRef};
use crate::structs::storage::blob::checked_refs;
use crate::structs::storage::blob::{BackendLocation, BackendRef, VersionKey};
use crate::structs::storage::encryption::SealPlan;
use crate::structs::storage::format::Compression;
use crate::types::GroupId;
use crate::user::id::UserId;
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::SystemTime;
use ulid::Ulid;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum MultipartChecksumType {
    FullObject,
    Composite,
}

impl MultipartChecksumType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FullObject => "FULL_OBJECT",
            Self::Composite => "COMPOSITE",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MultipartChecksumHint {
    pub algorithm: Option<ChecksumAlgorithm>,
    pub checksum_type: MultipartChecksumType,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum MultipartUploadStatus {
    Open,
    Completing,
    Aborting,
}

/// How long one completion attempt owns an upload. A completion outlives its request and runs
/// until its deadline, so only a node that stopped leaves the record `Completing` this long; a
/// later attempt then takes it over instead of failing forever with `NoSuchUpload`.
pub const COMPLETION_LEASE_MS: u64 = COMPLETION_DEADLINE_MS;

/// Ceiling on one CompleteMultipartUpload. Composing a huge object is
/// legitimately slow, so the bound only has to stop an operation that never
/// finishes; nothing may reclaim the upload while a request still owns it.
pub const COMPLETION_DEADLINE_MS: u64 = 2 * 60 * 60 * 1000;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MultipartUpload {
    pub upload_id: Ulid,
    /// Backend pinned at CreateMultipartUpload; every part and the composed
    /// object land here, so no later step re-runs routing.
    pub backend: BackendRef,
    pub storage_class: Option<String>,
    pub bucket: String,
    pub key: String,
    pub group_id: GroupId,
    pub created_by: UserId,
    pub created_at: SystemTime,
    pub status: MultipartUploadStatus,
    pub checksum_hint: Option<MultipartChecksumHint>,
    #[serde(serialize_with = "crate::ordered::map")]
    pub metadata: HashMap<String, String>,
    /// Refs inherited from the sources parts were copied from, canonically
    /// sorted. The completed object unions them with the destination default,
    /// so a part-wise copy cannot drop its source's constraints.
    pub placement_policies: Vec<PlacementPolicyRef>,
    /// Subject generation the CreateMultipartUpload gate admitted this upload
    /// under. Every part re-checks it before writing bytes; zero is ungoverned.
    pub subject_generation: u64,
    /// When the current completion attempt claimed the record, in epoch ms.
    /// Only meaningful while the status is `Completing`.
    pub completing_since_ms: Option<u64>,
    /// The provider upload an S3 backend streams the parts into; `None` keeps one blob per part.
    pub backend_upload: Option<BackendUpload>,
    /// How parts of an encrypted bucket are sealed, captured at creation; `None` stores plain parts.
    pub encryption: Option<UploadEncryption>,
}

/// The seal plan and compression every part and the completion of an encrypted upload use.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct UploadEncryption {
    pub plan: SealPlan,
    pub compression: Compression,
}

/// A provider's own multipart upload, written in place so completion copies no byte.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BackendUpload {
    /// Where the completed object lands. It holds no object until completion.
    pub location: BackendLocation,
    pub upload_id: String,
    /// The Aruna upload record this provider upload belongs to.
    pub record_id: Ulid,
}

impl MultipartUpload {
    /// Whether a part may still land here. The create-time gate stored the refs
    /// and the subject; a part is only a cheap re-check of the same values.
    pub fn admits_part(
        &self,
        subject: Option<&crate::structs::placement::node_subject::NodeSubjectRecord>,
    ) -> bool {
        if self.placement_policies.is_empty() {
            return true;
        }
        subject.is_some_and(|record| {
            record.subject.generation == self.subject_generation
                && !record.serving_blocked
                && !record.policy_draining
        })
    }

    /// Adds the refs a copied part brought along. Returns whether the stored set
    /// changed, so an unchanged upload record is not rewritten.
    pub fn merge_policies(
        &mut self,
        policies: &[PlacementPolicyRef],
    ) -> Result<bool, PlacementPolicyError> {
        let mut merged = self.placement_policies.clone();
        merged.extend(policies.iter().copied());
        let merged = PlacementPolicyRef::canonical_set(&merged)?;
        let changed = merged != self.placement_policies;
        self.placement_policies = merged;
        Ok(changed)
    }

    /// Whether a `Completing` record may be taken over: an unstamped record is
    /// stale by definition, so a crash before the stamp cannot strand it.
    pub fn completion_stale(&self, now_ms: u64) -> bool {
        self.completing_since_ms
            .is_none_or(|since| now_ms.saturating_sub(since) >= COMPLETION_LEASE_MS)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        checked_refs(&self.placement_policies)?;
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        let upload: Self = postcard::from_bytes(bytes)?;
        checked_refs(&upload.placement_policies)?;
        Ok(upload)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MultipartPartKey {
    pub upload_id: Ulid,
    pub part_number: u16,
}

impl MultipartPartKey {
    pub fn new(upload_id: Ulid, part_number: u16) -> Self {
        Self {
            upload_id,
            part_number,
        }
    }

    pub fn prefix(upload_id: Ulid) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(&upload_id)?)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// How long a completion receipt replays its upload; the upload sweep drops it afterwards.
pub const RECEIPT_TTL_MS: u64 = 24 * 60 * 60 * 1000;

/// Names the completion receipt of one upload of one key.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct UploadReceiptKey {
    pub upload_id: Ulid,
    pub bucket: String,
    pub key: String,
}

impl UploadReceiptKey {
    pub fn new(upload_id: Ulid, bucket: &str, key: &str) -> Self {
        Self {
            upload_id,
            bucket: bucket.to_string(),
            key: key.to_string(),
        }
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }
}

/// The expiry index row of a receipt row key: its big-endian due time first, so a sweep reads
/// the due rows and stops at the first later one.
pub fn receipt_expiry_key(expires_at_ms: u64, receipt_key: &[u8]) -> Vec<u8> {
    let mut key = expires_at_ms.to_be_bytes().to_vec();
    key.extend_from_slice(receipt_key);
    key
}

/// The due time and receipt row key of an expiry index row key.
pub fn receipt_expiry_parts(key: &[u8]) -> Option<(u64, &[u8])> {
    let (due, receipt) = key.split_at_checked(8)?;
    Some((u64::from_be_bytes(due.try_into().ok()?), receipt))
}

/// What a create-only completion published, committed with its head. A retry naming the same
/// parts replays this answer; one naming other parts is refused.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UploadReceipt {
    /// BLAKE3 of the completed part numbers and their ETags.
    pub parts_digest: [u8; 32],
    pub version_id: Ulid,
    pub location: BackendLocation,
    pub checksum_type: MultipartChecksumType,
    pub response_hashes: BTreeMap<String, Vec<u8>>,
    pub part_count: u64,
    pub expires_at_ms: u64,
}

impl UploadReceipt {
    pub fn expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_ms
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MultipartPart {
    pub part_number: u16,
    pub location: BackendLocation,
    pub created_at: SystemTime,
    /// The provider's ETag of an in-place part, which completion must name.
    pub backend_etag: Option<String>,
    /// The sealed piece of a part of an encrypted upload.
    pub piece: Option<PartPiece>,
}

/// Largest S3 part; sealing a part stops at this many received bytes.
pub const MAX_PART_SIZE: u64 = 5 << 30;

/// A reservation of `bytes` of the node's Pithos working set, held until the last clone drops.
/// Only the blob adapter interprets its guard.
#[derive(Clone)]
pub struct WorkingShare {
    pub bytes: u64,
    guard: Arc<dyn Any + Send + Sync>,
}

impl WorkingShare {
    pub fn new(bytes: u64, guard: Arc<dyn Any + Send + Sync>) -> Self {
        Self { bytes, guard }
    }
}

impl fmt::Debug for WorkingShare {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkingShare")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl PartialEq for WorkingShare {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes && Arc::ptr_eq(&self.guard, &other.guard)
    }
}

/// Record of one part sealed as a Pithos piece. It holds no key material.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PartPiece {
    /// `Piece::to_bytes` of the part; its key id is the part number.
    pub record: Vec<u8>,
    /// Length of the stored piece bytes, which completion copies unchanged.
    pub stored_len: u64,
    /// File offset the part's content tree was recorded at; `None` recorded no tree.
    pub content_offset: Option<u64>,
}

/// Chooses the content tree offset before bytes arrive: part 1 starts at 0; later parts are equal.
/// Size comes from the lowest saved part other than the highest, else `declared`.
/// Overflow or misalignment records no tree.
pub fn content_offset(
    part_number: u16,
    saved: &[(u16, u64)],
    declared: Option<u64>,
) -> Option<u64> {
    if part_number <= 1 {
        return Some(0);
    }
    let mut others: Vec<_> = saved
        .iter()
        .filter(|(number, _)| *number != part_number)
        .copied()
        .collect();
    others.sort_unstable();
    let size = match others.as_slice() {
        [(_, size), _, ..] => *size,
        _ => declared?,
    };
    let offset = u64::from(part_number - 1).checked_mul(size)?;
    (size > 0 && offset.is_multiple_of(1024)).then_some(offset)
}

impl MultipartPart {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }

    pub fn etag(&self) -> Option<&[u8]> {
        self.location.hashes.get(HASH_MD5).map(Vec::as_slice)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum MultipartObjectKey {
    Summary {
        version_id: Ulid,
    },
    Part {
        version_id: Ulid,
        part_number: u16,
    },
    /// A version that shares the summary and parts; the last owner's delete removes them.
    Owner {
        version_id: Ulid,
        version: VersionKey,
    },
}

impl MultipartObjectKey {
    pub fn summary(version_id: Ulid) -> Self {
        Self::Summary { version_id }
    }

    pub fn part(version_id: Ulid, part_number: u16) -> Self {
        Self::Part {
            version_id,
            part_number,
        }
    }

    pub fn part_prefix(version_id: Ulid) -> Result<Vec<u8>, ConversionError> {
        let mut prefix = Self::Part {
            version_id,
            part_number: 0,
        }
        .to_bytes()?;
        let part_number_len = postcard::to_allocvec(&0u16)?.len();
        prefix.truncate(prefix.len().saturating_sub(part_number_len));
        Ok(prefix)
    }

    pub fn owner(version: VersionKey) -> Self {
        Self::Owner {
            version_id: version.version_id,
            version,
        }
    }

    /// The owner keys of one version id; its fixed width keeps other version ids out.
    pub fn owner_prefix(version_id: Ulid) -> Result<Vec<u8>, ConversionError> {
        let version = VersionKey::new("", "", version_id);
        let version_len = postcard::to_allocvec(&version)?.len();
        let mut prefix = Self::owner(version).to_bytes()?;
        prefix.truncate(prefix.len().saturating_sub(version_len));
        Ok(prefix)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MultipartObjectSummary {
    pub checksum_type: MultipartChecksumType,
    pub part_count: usize,
    #[serde(skip)]
    pub composite_hashes: HashMap<String, Vec<u8>>,
}

impl MultipartObjectSummary {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        #[derive(Serialize)]
        struct StoredSummary<'a> {
            checksum_type: MultipartChecksumType,
            part_count: usize,
            #[serde(serialize_with = "crate::ordered::map")]
            composite_hashes: &'a HashMap<String, Vec<u8>>,
        }

        Ok(postcard::to_allocvec(&StoredSummary {
            checksum_type: self.checksum_type,
            part_count: self.part_count,
            composite_hashes: &self.composite_hashes,
        })?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        #[derive(Deserialize)]
        struct StoredSummary {
            checksum_type: MultipartChecksumType,
            part_count: usize,
            composite_hashes: HashMap<String, Vec<u8>>,
        }

        match postcard::from_bytes::<StoredSummary>(bytes) {
            Ok(summary) => Ok(Self {
                checksum_type: summary.checksum_type,
                part_count: summary.part_count,
                composite_hashes: summary.composite_hashes,
            }),
            Err(_) => Ok(postcard::from_bytes(bytes)?),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MultipartObjectPart {
    pub part_number: u16,
    pub size: u64,
    #[serde(serialize_with = "crate::ordered::map")]
    pub hashes: HashMap<String, Vec<u8>>,
}

impl MultipartObjectPart {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

#[cfg(test)]
mod test {
    use super::{
        MultipartChecksumType, MultipartObjectKey, MultipartObjectSummary, VersionKey,
        content_offset,
    };
    use serde::{Deserialize, Serialize};
    use std::collections::HashMap;
    use ulid::Ulid;

    // Prefix keeps the whole version id, spans all part numbers, excludes the summary.
    #[test]
    fn prefix_covers_version() {
        let version_id = Ulid::generate();
        let prefix = MultipartObjectKey::part_prefix(version_id).unwrap();

        // The prefix must be the part key with the fixed part-number suffix stripped.
        let zero_part = MultipartObjectKey::part(version_id, 0).to_bytes().unwrap();
        assert_eq!(prefix.as_slice(), &zero_part[..zero_part.len() - 1]);

        // Every part key for this version shares the prefix, across part numbers.
        for part_number in [0u16, 1, 127, 128, 255, 256, 65535] {
            let part_key = MultipartObjectKey::part(version_id, part_number)
                .to_bytes()
                .unwrap();
            assert!(
                part_key.starts_with(&prefix),
                "part {part_number} key does not start with prefix",
            );
        }

        // The summary key must not be captured by the part prefix.
        let summary_key = MultipartObjectKey::summary(version_id).to_bytes().unwrap();
        assert!(!summary_key.starts_with(&prefix));

        // A different version must not be captured by this version's prefix.
        let other_key = MultipartObjectKey::part(Ulid::generate(), 0)
            .to_bytes()
            .unwrap();
        assert!(!other_key.starts_with(&prefix));
    }

    // Two versions differing only in the last ULID byte must not share a part scan.
    #[test]
    fn prefix_isolates_versions() {
        let mut first_bytes = [7u8; 16];
        let mut second_bytes = [7u8; 16];
        first_bytes[15] = 0xAA;
        second_bytes[15] = 0xAB;
        let first = Ulid::from_bytes(first_bytes);
        let second = Ulid::from_bytes(second_bytes);

        let first_prefix = MultipartObjectKey::part_prefix(first).unwrap();
        let second_prefix = MultipartObjectKey::part_prefix(second).unwrap();
        assert_ne!(first_prefix, second_prefix);

        let second_part = MultipartObjectKey::part(second, 1).to_bytes().unwrap();
        assert!(!second_part.starts_with(&first_prefix));
        let second_summary = MultipartObjectKey::summary(second).to_bytes().unwrap();
        assert!(!second_summary.starts_with(&first_prefix));
    }

    #[test]
    fn prefix_spans_parts() {
        let version_id = Ulid::from_bytes([3u8; 16]);
        let prefix = MultipartObjectKey::part_prefix(version_id).unwrap();
        for part_number in [0u16, 1, 127, 128, 255, 256, 65535] {
            let key = MultipartObjectKey::part(version_id, part_number)
                .to_bytes()
                .unwrap();
            assert!(
                key.starts_with(&prefix),
                "part {part_number} missing prefix"
            );
        }
        let summary = MultipartObjectKey::summary(version_id).to_bytes().unwrap();
        assert!(!summary.starts_with(&prefix));
    }

    // Owner keys sort after every summary and part and scan only their own version id.
    #[test]
    fn owner_prefix_isolates() {
        let version_id = Ulid::from_bytes([3u8; 16]);
        let owner = |bucket: &str, id| {
            let version = VersionKey::new(bucket, "key", id);
            MultipartObjectKey::owner(version).to_bytes().unwrap()
        };
        let prefix = MultipartObjectKey::owner_prefix(version_id).unwrap();
        assert!(owner("a", version_id).starts_with(&prefix));
        assert!(owner("b", version_id).starts_with(&prefix));
        assert!(!owner("a", Ulid::from_bytes([4u8; 16])).starts_with(&prefix));

        let summary = MultipartObjectKey::summary(version_id).to_bytes().unwrap();
        let part = MultipartObjectKey::part(version_id, 65535)
            .to_bytes()
            .unwrap();
        let part_prefix = MultipartObjectKey::part_prefix(version_id).unwrap();
        assert!(!summary.starts_with(&prefix) && !part.starts_with(&prefix));
        assert!(!owner("a", version_id).starts_with(&part_prefix));
        assert!(summary < part && part < owner("", version_id));

        let decoded = MultipartObjectKey::from_bytes(&owner("a", version_id)).unwrap();
        let expected = MultipartObjectKey::owner(VersionKey::new("a", "key", version_id));
        assert_eq!(decoded, expected);
    }

    #[test]
    fn key_round_trips() {
        let version_id = Ulid::from_bytes([9u8; 16]);
        let summary = MultipartObjectKey::summary(version_id);
        assert_eq!(
            MultipartObjectKey::from_bytes(&summary.to_bytes().unwrap()).unwrap(),
            summary
        );
        for part_number in [0u16, 1, 65535] {
            let part = MultipartObjectKey::part(version_id, part_number);
            assert_eq!(
                MultipartObjectKey::from_bytes(&part.to_bytes().unwrap()).unwrap(),
                part
            );
        }
        assert!(MultipartObjectKey::from_bytes(&[]).is_err());
        assert!(MultipartObjectKey::from_bytes(&[9u8; 5]).is_err());
    }

    #[test]
    fn keys_keep_legacy() {
        let version_id = Ulid::from_bytes([9u8; 16]);
        for key in [
            MultipartObjectKey::summary(version_id),
            MultipartObjectKey::part(version_id, 256),
        ] {
            let legacy_bytes = postcard::to_allocvec(&key).unwrap();
            assert_eq!(key.to_bytes().unwrap(), legacy_bytes);
            assert_eq!(MultipartObjectKey::from_bytes(&legacy_bytes).unwrap(), key);
        }
    }

    #[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
    struct LegacySummary {
        checksum_type: MultipartChecksumType,
        part_count: usize,
    }

    #[test]
    fn decodes_legacy_summary() {
        let legacy = LegacySummary {
            checksum_type: MultipartChecksumType::Composite,
            part_count: 3,
        };

        assert_eq!(
            MultipartObjectSummary::from_bytes(&postcard::to_allocvec(&legacy).unwrap()).unwrap(),
            MultipartObjectSummary {
                checksum_type: MultipartChecksumType::Composite,
                part_count: 3,
                composite_hashes: HashMap::new(),
            }
        );
    }

    #[test]
    fn retains_summary_hashes() {
        let summary = MultipartObjectSummary {
            checksum_type: MultipartChecksumType::Composite,
            part_count: 2,
            composite_hashes: HashMap::from([("sha256".to_string(), vec![7u8; 32])]),
        };
        let legacy = LegacySummary {
            checksum_type: summary.checksum_type,
            part_count: summary.part_count,
        };

        assert_eq!(
            postcard::to_allocvec(&summary).unwrap(),
            postcard::to_allocvec(&legacy).unwrap()
        );
        assert_eq!(
            postcard::from_bytes::<LegacySummary>(&postcard::to_allocvec(&summary).unwrap())
                .unwrap(),
            legacy
        );
        assert_eq!(
            MultipartObjectSummary::from_bytes(&summary.to_bytes().unwrap()).unwrap(),
            summary
        );
    }

    const MIB: u64 = 1 << 20;

    #[test]
    fn offset_follows_saved() {
        // Part 1 is at 0; parallel equal parts use the lowest saved part that is not the last.
        assert_eq!(content_offset(1, &[], None), Some(0));
        let saved = [(1, 8 * MIB), (2, 8 * MIB), (4, 3 * MIB)];
        assert_eq!(content_offset(3, &saved, Some(8 * MIB)), Some(16 * MIB));
        assert_eq!(content_offset(5, &saved, Some(MIB)), Some(32 * MIB));
        // Missing numbers below still assume the size of the lowest saved part.
        assert_eq!(
            content_offset(9, &[(3, 5 * MIB), (7, 6 * MIB)], None),
            Some(40 * MIB)
        );
    }

    #[test]
    fn offset_uses_declared() {
        // A single saved part may be the short final one, so the declared size decides.
        assert_eq!(content_offset(2, &[(3, MIB)], Some(5 * MIB)), Some(5 * MIB));
        assert_eq!(content_offset(2, &[], Some(5 * MIB)), Some(5 * MIB));
        assert_eq!(content_offset(2, &[], None), None);
        // A replaced part does not size itself.
        assert_eq!(
            content_offset(2, &[(2, 7 * MIB)], Some(6 * MIB)),
            Some(6 * MIB)
        );
    }

    #[test]
    fn offset_needs_alignment() {
        assert_eq!(content_offset(2, &[], Some(5 * MIB + 1)), None);
        assert_eq!(content_offset(2, &[], Some(0)), None);
        assert_eq!(content_offset(u16::MAX, &[], Some(u64::MAX / 2)), None);
    }
}
