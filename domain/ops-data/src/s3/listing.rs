//! Shares the S3 listing helpers: common prefixes and resume markers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::cmp::Ordering;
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

/// Returns the entries after the one whose id equals `marker`; no marker keeps the list. A
/// marker deleted since leaves the lower ids, as ids almost always follow the commit order.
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
            entries.retain(|entry| id_of(entry) < marker);
            entries
        }
    }
}
