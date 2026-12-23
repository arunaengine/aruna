//! Defines when a bucket opens its next provider bucket and which one takes its new files.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::errors::ConversionError;
use crate::structs::storage::usage::BucketCounters;
use crate::types::{GroupId, Key};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use ulid::Ulid;

/// How long a failed opening holds back the next try that a write asks for.
pub const OPEN_RETRY_MS: u64 = 60_000;

/// The longest bucket name an S3 provider takes.
const NAME_MAX_LEN: usize = 63;

/// The provider buckets of one bucket: when the next one opens and which one takes new files.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BucketOverflow {
    /// `None` opens no further bucket and counts nothing; the buckets opened before stay linked.
    pub limits: Option<BucketLimits>,
    /// The import rule whose provider bucket takes new files.
    pub open: Ulid,
    /// The last try to open a bucket, if it failed.
    pub failure: Option<OpenFailure>,
}

impl BucketOverflow {
    /// Whether the opening should look at `counts`: a limit is reached or the last try failed, and
    /// no try failed in the last minute.
    pub fn wakes(&self, counts: &BucketCounters, now_ms: u64) -> bool {
        let retry = |failure: &OpenFailure| now_ms >= failure.at_ms.saturating_add(OPEN_RETRY_MS);
        let due = self.failure.as_ref().is_none_or(retry);
        let failed = self.failure.is_some();
        due && self
            .limits
            .is_some_and(|limits| failed || limits.reached(counts))
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// When a provider bucket is full: at the first limit its files reach.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct BucketLimits {
    pub max_objects: Option<u64>,
    pub max_bytes: Option<u64>,
}

impl BucketLimits {
    /// At least one limit, and none of zero.
    pub fn checked(self) -> Result<Self, LimitError> {
        match (self.max_objects, self.max_bytes) {
            (None, None) => Err(LimitError::Missing),
            (Some(0), _) | (_, Some(0)) => Err(LimitError::Zero),
            _ => Ok(self),
        }
    }

    /// Whether `counts` reach a limit.
    pub fn reached(&self, counts: &BucketCounters) -> bool {
        self.pairs(counts).any(|(limit, count)| count >= limit)
    }

    /// Whether at least a tenth of every limit is free, so a provider bucket that was full takes
    /// new files again only for many of them, not after each delete.
    pub fn has_room(&self, counts: &BucketCounters) -> bool {
        self.pairs(counts)
            .all(|(limit, count)| limit.saturating_sub(count) >= limit.div_ceil(10))
    }

    /// Each limit with the count it caps.
    fn pairs(&self, counts: &BucketCounters) -> impl Iterator<Item = (u64, u64)> {
        let pairs = [
            (self.max_objects, counts.objects),
            (self.max_bytes, counts.logical_bytes),
        ];
        pairs
            .into_iter()
            .filter_map(|(limit, count)| Some((limit?, count)))
    }
}

/// Why limits are refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Error)]
pub enum LimitError {
    #[error("Set a number of files, a number of bytes, or both.")]
    Missing,
    #[error("A limit must be greater than zero.")]
    Zero,
}

/// Why the next provider bucket could not be opened, and when.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OpenFailure {
    pub reason: String,
    pub at_ms: u64,
}

/// Rows are keyed by group first, so one group's rows are one prefix scan.
pub fn overflow_key(group_id: GroupId, bucket: &str) -> Key {
    let key = [&group_id.to_bytes()[..], bucket.as_bytes()].concat();
    key.into()
}

pub fn overflow_prefix(group_id: GroupId) -> Key {
    group_id.to_bytes().to_vec().into()
}

/// The group and the bucket that an [`overflow_key`] names.
pub fn overflow_parts(key: &[u8]) -> Option<(GroupId, &str)> {
    let (group_id, bucket) = key.split_first_chunk::<16>()?;
    let bucket = std::str::from_utf8(bucket).ok()?;
    Some((GroupId::from_bytes(*group_id), bucket))
}

/// The counters of the files in one import rule's provider bucket.
pub fn count_key(import_id: Ulid) -> Key {
    import_id.to_bytes().to_vec().into()
}

/// `base-number`; a long base is cut, so the name stays within 63 characters and valid.
pub fn overflow_name(base: &str, number: usize) -> String {
    let suffix = format!("-{number}");
    let room = NAME_MAX_LEN.saturating_sub(suffix.len());
    let base: String = base.chars().take(room).collect();
    // A cut may end on a dot or a hyphen, which some providers refuse before the hyphen.
    format!("{}{suffix}", base.trim_end_matches(['.', '-']))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::structs::storage::group_backend::valid_bucket;

    fn limits(max_objects: Option<u64>, max_bytes: Option<u64>) -> BucketLimits {
        BucketLimits {
            max_objects,
            max_bytes,
        }
    }

    fn counts(objects: u64, logical_bytes: u64) -> BucketCounters {
        BucketCounters {
            objects,
            logical_bytes,
            ..Default::default()
        }
    }

    fn overflow(failure: Option<OpenFailure>) -> BucketOverflow {
        BucketOverflow {
            limits: Some(limits(Some(10), None)),
            open: Ulid::from_bytes([7u8; 16]),
            failure,
        }
    }

    #[test]
    fn checks_limit_values() {
        assert_eq!(limits(None, None).checked(), Err(LimitError::Missing));
        for zero in [
            limits(Some(0), None),
            limits(None, Some(0)),
            limits(Some(0), Some(5)),
            limits(Some(5), Some(0)),
        ] {
            assert_eq!(zero.checked(), Err(LimitError::Zero), "{zero:?}");
        }
        for valid in [limits(Some(1), None), limits(None, Some(1))] {
            assert_eq!(valid.checked(), Ok(valid));
        }
    }

    #[test]
    fn first_limit_fills() {
        let both = limits(Some(10), Some(100));
        assert!(!both.reached(&counts(9, 99)));
        assert!(both.reached(&counts(10, 0)));
        assert!(both.reached(&counts(0, 100)));
        assert!(both.reached(&counts(11, 101)));
        // A value without a limit never fills the bucket.
        assert!(!limits(Some(10), None).reached(&counts(9, u64::MAX)));
        assert!(!limits(None, Some(100)).reached(&counts(u64::MAX, 99)));
    }

    #[test]
    fn room_needs_tenth() {
        let both = limits(Some(10), Some(100));
        assert!(both.has_room(&counts(9, 90)));
        assert!(!both.has_room(&counts(10, 0)));
        assert!(!both.has_room(&counts(0, 91)));
        assert!(!both.has_room(&counts(0, 200)));
        // A tenth of a limit that does not divide evenly rounds up.
        assert!(limits(Some(15), None).has_room(&counts(13, 0)));
        assert!(!limits(Some(15), None).has_room(&counts(14, 0)));
        assert!(!limits(Some(1), None).has_room(&counts(1, 0)));
        assert!(limits(Some(u64::MAX), None).has_room(&counts(0, 0)));
    }

    #[test]
    fn failure_delays_wake() {
        let full = counts(10, 0);
        assert!(overflow(None).wakes(&full, 0));
        assert!(!overflow(None).wakes(&counts(9, 0), 0));
        let failed = overflow(Some(OpenFailure {
            reason: "access denied".to_string(),
            at_ms: 5_000,
        }));
        assert!(!failed.wakes(&full, 5_000));
        assert!(!failed.wakes(&full, 5_000 + OPEN_RETRY_MS - 1));
        assert!(failed.wakes(&full, 5_000 + OPEN_RETRY_MS));
        // A recount may have left the counts just below the limit.
        assert!(failed.wakes(&counts(9, 0), 5_000 + OPEN_RETRY_MS));
        // Without limits nothing opens, however many files there are.
        let mut ended = overflow(None);
        ended.limits = None;
        assert!(!ended.wakes(&counts(u64::MAX, u64::MAX), 0));
    }

    #[test]
    fn rows_round_trip() {
        let failure = OpenFailure {
            reason: "access denied".to_string(),
            at_ms: 1_790_000_000_000,
        };
        for row in [overflow(None), overflow(Some(failure))] {
            let bytes = row.to_bytes().unwrap();
            assert_eq!(BucketOverflow::from_bytes(&bytes).unwrap(), row);
        }
        assert!(BucketOverflow::from_bytes(&[0xff]).is_err());
    }

    #[test]
    fn keys_name_parts() {
        let group_id = Ulid::from_bytes([3u8; 16]);
        let key = overflow_key(group_id, "genes");
        assert!(key.starts_with(overflow_prefix(group_id)));
        assert_eq!(overflow_parts(&key), Some((group_id, "genes")));
        assert_eq!(overflow_parts(&key[..15]), None);
        assert_eq!(count_key(group_id), overflow_prefix(group_id));
    }

    #[test]
    fn names_stay_valid() {
        assert_eq!(overflow_name("aruna-g-b", 2), "aruna-g-b-2");
        assert_eq!(overflow_name("aruna-g-b", 13), "aruna-g-b-13");
        let long = "a".repeat(63);
        assert_eq!(overflow_name(&long, 2), format!("{}-2", "a".repeat(61)));
        // The cut may not leave a dot or a hyphen before the number.
        for mark in [".", "-"] {
            let base = format!("{}{mark}bc", "a".repeat(60));
            assert!(valid_bucket(&base));
            assert_eq!(overflow_name(&base, 2), format!("{}-2", "a".repeat(60)));
        }
        for base in ["abc", "a.b-1", &long] {
            for number in [2, 10, 1_000, usize::MAX] {
                let name = overflow_name(base, number);
                assert!(valid_bucket(&name), "{name}");
                assert!(name.ends_with(&format!("-{number}")), "{name}");
            }
        }
    }
}
