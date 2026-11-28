//! What a table collection keeps: the files live and recently retired metadata reach, and the
//! old versions nothing keeps any more.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::structs::storage::listing::ListVersionsItem;
use aruna_core::structs::storage::release::MembershipQuery;
use aruna_core::structs::storage::table_bucket::{RetiredKind, RetirementEntry, table_root};
use aruna_core::types::Key;

/// The default reader and orphan grace: an append, a schema change or an expiry keeps the
/// files it replaced readable this long. No collection takes less than an hour.
pub const DEFAULT_GRACE_MS: u64 = 72 * 60 * 60 * 1000;
pub const MIN_GRACE_MS: u64 = 60 * 60 * 1000;
/// What the retirement ledger keeps for one table, and its entries whose grace has passed.
#[derive(Debug, Default, PartialEq)]
pub struct Ledger {
    /// Replaced metadata in grace: it and everything it reaches stay.
    pub metadata: Vec<String>,
    /// Manifest lists a commit in grace expired.
    pub lists: Vec<String>,
    /// Roots of incarnations dropped in grace, kept whole.
    pub roots: Vec<String>,
    pub matured: Vec<Key>,
}

impl Ledger {
    /// Sorts one page of a table's entries: an entry keeps its files for the grace from the time
    /// it was retired, whatever age the files have.
    pub fn add(&mut self, rows: Vec<(Key, RetirementEntry)>, (grace_ms, now): (u64, u64)) {
        for (key, entry) in rows {
            if now.saturating_sub(entry.retired_at_ms) >= grace_ms {
                self.matured.push(key);
                continue;
            }
            match entry.kind {
                RetiredKind::ReplacedMetadata => {
                    self.metadata.push(entry.metadata_location);
                    self.lists.extend(entry.removed_manifest_lists);
                }
                RetiredKind::DroppedTable => {
                    let root = table_root(&entry.namespace, &entry.table, &entry.table_uuid);
                    self.roots.push(root);
                }
            }
        }
    }
}

/// What a collection keeps whatever its age: the pointer head, the protected keys and every
/// key below a retired root still in grace.
pub struct Kept<'a> {
    pub pointer: &'a str,
    pub protected: &'a BTreeSet<String>,
    pub roots: &'a [String],
}

/// The versions to purge and how many stay: a version goes once it is older than the grace and
/// nothing keeps it. The current pointer head stays, live or a delete marker, so a dropped
/// table never comes back by promoting an older pointer.
pub fn select(
    items: Vec<ListVersionsItem>,
    kept: &Kept<'_>,
    (grace_ms, now): (u64, u64),
) -> (Vec<MembershipQuery>, usize) {
    let mut candidates = Vec::new();
    let mut retained = 0;
    for item in items {
        let (key, version_id, latest, created) = match item {
            ListVersionsItem::Version {
                key,
                version_id,
                is_latest,
                created_at,
                ..
            }
            | ListVersionsItem::DeleteMarker {
                key,
                version_id,
                is_latest,
                created_at,
            } => (key, version_id, is_latest, created_at),
        };
        let created = created
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let young = created.as_millis() as u64 + grace_ms > now;
        let keeps = match key == kept.pointer {
            true => latest,
            false => kept.protected.contains(&key),
        };
        let rooted = kept.roots.iter().any(|root| key.starts_with(root.as_str()));
        if keeps || rooted || young {
            retained += 1;
        } else {
            candidates.push(MembershipQuery { key, version_id });
        }
    }
    (candidates, retained)
}
