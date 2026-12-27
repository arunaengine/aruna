//! Shares the S3 listing helpers: common prefixes and resume markers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::blob::common_prefix_of;
use aruna_core::structs::storage::distribution::KeyRange;
use std::cmp::Ordering;
use std::collections::VecDeque;
use ulid::Ulid;

/// Resume point of a keyed listing: entries up to and including the marker are
/// skipped, and `id` only orders entries sharing the marker key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListMarker<'a> {
    pub key: &'a str,
    pub id: Option<Ulid>,
}

impl ListMarker<'_> {
    /// Whether `key`/`id` sorts strictly after this marker.
    pub fn is_after(&self, key: &str, id: Ulid) -> bool {
        match key.cmp(self.key) {
            Ordering::Less => false,
            Ordering::Greater => true,
            Ordering::Equal => self.id.is_some_and(|marker| id > marker),
        }
    }
}

/// Common prefixes emitted by one page, the group a resume marker already
/// represents, and the most recently emitted group.
#[derive(Debug, Default, PartialEq)]
pub struct PrefixTracker {
    prefixes: Vec<String>,
    resume: Option<String>,
    last: Option<String>,
}

impl PrefixTracker {
    pub fn count(&self) -> usize {
        self.prefixes.len()
    }

    pub fn take(&mut self) -> Vec<String> {
        std::mem::take(&mut self.prefixes)
    }

    pub fn set_resume(&mut self, group: Option<String>) {
        self.resume = group;
    }

    pub fn resume(&self) -> Option<&str> {
        self.resume.as_deref()
    }

    /// Whether `group` is already represented by the resume marker or the last
    /// emitted group, so its remaining keys can be skipped.
    pub fn already_emitted(&self, group: &str) -> bool {
        self.resume.as_deref() == Some(group) || self.last.as_deref() == Some(group)
    }

    pub fn push(&mut self, group: String) {
        self.last = Some(group.clone());
        self.prefixes.push(group);
    }

    /// Forgets the trailing group so a later key in it is emitted again.
    pub fn clear_last(&mut self) {
        self.last = None;
    }
}

/// Drops the leading `ranges` whose keys all lie in the listed `group`, and tells whether the
/// group reaches into the next one.
pub fn skip_group(
    ranges: &mut VecDeque<KeyRange>,
    group: Option<&str>,
    (prefix, delimiter): (Option<&str>, Option<&str>),
) -> bool {
    let holds =
        |key: &str| group.is_some() && common_prefix_of(key, prefix, delimiter).as_deref() == group;
    while let Some(range) = ranges.front()
        && holds(&range.lower)
    {
        if !range.upper.as_deref().is_some_and(holds) {
            return true;
        }
        ranges.pop_front();
    }
    false
}

/// Returns the entries after the one whose id equals `marker`; no marker keeps the list. A marker
/// deleted since leaves the lower ids, or all where the ids do not follow the order of `entries`.
pub fn split_after_marker<T>(
    mut entries: Vec<T>,
    marker: Option<Ulid>,
    id_of: impl Fn(&T) -> Ulid,
) -> Vec<T> {
    let Some(marker) = marker else {
        return entries;
    };
    match entries.iter().position(|entry| id_of(entry) == marker) {
        Some(index) => entries.split_off(index + 1),
        None => {
            // Out of order an id does not tell the place, and a version must not stay hidden.
            if entries.is_sorted_by(|newer, older| id_of(newer) > id_of(older)) {
                entries.retain(|entry| id_of(entry) < marker);
            }
            entries
        }
    }
}
