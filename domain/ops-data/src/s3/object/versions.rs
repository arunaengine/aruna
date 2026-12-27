//! Runs the S3 ListObjectVersions state machine over version rows and served copies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, IterStart, StorageEffect};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::prefix_upper_bound;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, MANAGED_COPY_KEYSPACE,
    NODE_SUBJECT_KEYSPACE, PENDING_LOCATION_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::placement::node_subject::{NODE_SUBJECT_KEY, NodeSubjectRecord};
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::{
    BackendLocation, BlobHeadKey, BlobLocationKey, BlobVersion, BlobVersionState,
    CurrentVersionPointer, ManagedCopyKey, VersionKey,
};
use aruna_core::structs::storage::listing::{ListVersionsItem, ListVersionsResult};
use aruna_core::types::{Key, Value};
use std::cmp::Reverse;
use std::collections::VecDeque;
use std::time::SystemTime;
use thiserror::Error;
use ulid::Ulid;

use crate::s3::listing::{PrefixTracker, split_after_marker};
use aruna_core::managed_copy::{CopyRequest, validate_registration};
use aruna_core::structs::storage::blob::common_prefix_of;

// One key can hold more versions than a scan page; storage iterates only
// forward, so the version prefix is scanned fully before ordering.
const VERSION_SCAN_LIMIT: usize = 10_000;

#[derive(Debug, Clone, PartialEq)]
pub struct ListVersionsInput {
    pub bucket: String,
    pub prefix: Option<String>,
    pub delimiter: Option<String>,
    pub key_marker: Option<String>,
    pub version_id_marker: Option<Ulid>,
    pub max_keys: Option<usize>,
}

#[derive(Debug, Error, PartialEq)]
pub enum ListVersionsError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("ListObjectVersions failed: unexpected {0}")]
    UnexpectedEvent(&'static str),
    #[error("ListObjectVersions failed")]
    ListVersionsFailed,
    #[error("a key holds more versions than this listing may read")]
    TooManyVersions,
}

impl From<IoError> for ListVersionsError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

type VersionsTurn = Result<Next<ListVersionsResult>, ListVersionsError>;

#[derive(Debug, PartialEq)]
pub struct ListVersionsOperation {
    input: ListVersionsInput,
    state: ListVersionsState,
    scan_prefix: Vec<u8>,
    pending_start: Option<IterStart>,
    last_head_key: Option<Vec<u8>>,
    cursor_group_prefix: Option<Vec<u8>>,
    head_round_limit: usize,
    head_exhausted: bool,
    scan_rounds: usize,
    max_scan_rounds: usize,
    prefixes: PrefixTracker,
    pending_heads: VecDeque<(String, Ulid)>,
    current_key: Option<(String, Ulid)>,
    version_scan_limit: usize,
    /// Version rows the listing reads at most; `None` reads every version.
    row_budget: Option<usize>,
    rows_read: usize,
    version_scan_cursor: Option<Key>,
    version_window: VecDeque<(Ulid, BlobVersion)>,
    current_pending: Vec<PendingItem>,
    items: Vec<ListVersionsItem>,
    is_truncated: bool,
    last_marker: Option<(String, Option<Ulid>)>,
    next_key_marker: Option<String>,
    next_version_marker: Option<Ulid>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ListVersionsState {
    Heads,
    VersionsKey,
    BlobLocations,
}

#[derive(Debug, PartialEq)]
enum PendingItem {
    Ready(ListVersionsItem),
    AwaitingLocation {
        key: String,
        version_id: Ulid,
        is_latest: bool,
        created_at: SystemTime,
        /// Registration this node must hold before the governed location may be
        /// described. `None` leaves an ungoverned version unchanged.
        governed: Option<(ManagedCopyKey, Vec<PlacementPolicyRef>)>,
    },
}

impl Operation for ListVersionsOperation {
    type Output = ListVersionsResult;
    type Error = ListVersionsError;

    fn first(&mut self) -> VersionsTurn {
        self.start_scan()
    }

    fn next(&mut self, result: IoResult) -> VersionsTurn {
        match self.state {
            ListVersionsState::Heads => self.handle_heads_read(result.event()?),
            ListVersionsState::VersionsKey => self.handle_versions_read(result.page()?),
            ListVersionsState::BlobLocations => self.finish_current_key(result.values()?),
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }
}

impl ListVersionsOperation {
    pub const DEFAULT_MAX_KEYS: usize = 1_000;
    const MAX_SCAN_ROUNDS: usize = 100;

    pub fn new(input: ListVersionsInput) -> Self {
        Self {
            input,
            state: ListVersionsState::Heads,
            scan_prefix: Vec::new(),
            pending_start: None,
            last_head_key: None,
            cursor_group_prefix: None,
            head_round_limit: 0,
            head_exhausted: false,
            scan_rounds: 0,
            max_scan_rounds: Self::MAX_SCAN_ROUNDS,
            prefixes: PrefixTracker::default(),
            pending_heads: VecDeque::new(),
            current_key: None,
            version_scan_limit: VERSION_SCAN_LIMIT,
            row_budget: None,
            rows_read: 0,
            version_scan_cursor: None,
            version_window: VecDeque::new(),
            current_pending: Vec::new(),
            items: Vec::new(),
            is_truncated: false,
            last_marker: None,
            next_key_marker: None,
            next_version_marker: None,
        }
    }

    /// Fails with `TooManyVersions` instead of reading more than `budget` version rows.
    pub fn with_row_budget(mut self, budget: usize) -> Self {
        self.row_budget = Some(budget);
        self
    }

    fn max_keys(&self) -> usize {
        self.input.max_keys.unwrap_or(Self::DEFAULT_MAX_KEYS)
    }

    fn emit_count(&self) -> usize {
        self.items.len() + self.prefixes.count()
    }

    fn prefix_str(&self) -> Option<&str> {
        self.input
            .prefix
            .as_deref()
            .filter(|prefix| !prefix.is_empty())
    }

    fn start_scan(&mut self) -> VersionsTurn {
        if self.max_keys() == 0 {
            return Ok(Next::Done(ListVersionsResult {
                items: Vec::new(),
                common_prefixes: Vec::new(),
                is_truncated: false,
                next_key_marker: None,
                next_version_marker: None,
            }));
        }

        let prefix = match self.prefix_str() {
            Some(prefix) => BlobHeadKey::object_prefix(&self.input.bucket, prefix),
            None => BlobHeadKey::bucket_prefix(&self.input.bucket),
        };
        let prefix = prefix?;

        let delimiter = self
            .input
            .delimiter
            .as_deref()
            .filter(|delimiter| !delimiter.is_empty());
        let key_marker = self
            .input
            .key_marker
            .as_deref()
            .filter(|key_marker| !key_marker.is_empty());

        if let (Some(delimiter), Some(key_marker)) = (delimiter, key_marker)
            && key_marker.ends_with(delimiter)
        {
            self.prefixes.set_resume(Some(key_marker.to_string()));
        }

        let start = match key_marker {
            Some(key_marker) => {
                let start_key = BlobHeadKey::object_prefix(&self.input.bucket, key_marker)?;
                if start_key.as_slice() > prefix.as_slice() && !start_key.starts_with(&prefix) {
                    self.scan_prefix = prefix;
                    return self.finish();
                }
                // Include the marker key itself when we still owe its older
                // versions (version_id_marker) or need to skip its group.
                if self.input.version_id_marker.is_some() || self.prefixes.resume().is_some() {
                    Some(IterStart::At(start_key.into()))
                } else {
                    Some(IterStart::After(start_key.into()))
                }
            }
            None => None,
        };

        self.scan_prefix = prefix;
        self.pending_start = start;
        self.issue_head_round()
    }

    fn issue_head_round(&mut self) -> VersionsTurn {
        self.scan_rounds += 1;
        self.head_round_limit = self
            .max_keys()
            .saturating_sub(self.emit_count())
            .saturating_add(1);

        let start = if let Some(start) = self.pending_start.take() {
            Some(start)
        } else if let Some(seek) = self
            .cursor_group_prefix
            .as_deref()
            .and_then(prefix_upper_bound)
        {
            Some(IterStart::At(seek.into()))
        } else {
            self.last_head_key
                .clone()
                .map(|key| IterStart::After(key.into()))
        };

        self.state = ListVersionsState::Heads;
        // An inclusive start needs the storage scan itself; it joins the read snapshot.
        let scan = Effect::Storage(StorageEffect::Iter {
            key_space: BLOB_HEAD_KEYSPACE,
            prefix: Some(self.scan_prefix.clone().into()),
            start,
            limit: self.head_round_limit,
            txn_id: None,
        });
        Ok(Next::Call(scan.into()))
    }

    fn handle_heads_read(&mut self, event: Event) -> VersionsTurn {
        let Event::Storage(StorageEvent::IterResult { values, .. }) = event else {
            return Err(ListVersionsError::UnexpectedEvent(event.label()));
        };

        let round_len = values.len();
        for (key, value) in values {
            let head = BlobHeadKey::from_bytes(key.as_ref())?;
            let pointer = CurrentVersionPointer::from_bytes(value.as_ref())?;
            self.pending_heads.push_back((head.key, pointer.version_id));
        }

        if round_len < self.head_round_limit {
            self.head_exhausted = true;
        }

        self.advance()
    }

    fn advance(&mut self) -> VersionsTurn {
        loop {
            if self.is_truncated {
                return self.finish();
            }

            let Some((key, head_version_id)) = self.pending_heads.pop_front() else {
                if self.head_exhausted {
                    return self.finish();
                }
                if self.scan_rounds >= self.max_scan_rounds {
                    self.truncate();
                    return self.finish();
                }
                return self.issue_head_round();
            };

            self.last_head_key = {
                let bytes = BlobHeadKey::object_prefix(&self.input.bucket, &key)?;
                Some(bytes)
            };

            match common_prefix_of(&key, self.prefix_str(), self.input.delimiter.as_deref()) {
                Some(group) => {
                    let already_emitted = self.prefixes.already_emitted(&group);
                    self.cursor_group_prefix = {
                        let bytes = BlobHeadKey::object_prefix(&self.input.bucket, &group)?;
                        Some(bytes)
                    };
                    if already_emitted {
                        continue;
                    }
                    self.prefixes.set_resume(None);
                    if self.emit_common_prefix(group) {
                        return self.finish();
                    }
                    continue;
                }
                None => {
                    self.prefixes.clear_last();
                    self.prefixes.set_resume(None);
                    self.cursor_group_prefix = None;
                    self.current_key = Some((key.clone(), head_version_id));
                    self.version_window.clear();
                    self.version_scan_cursor = None;
                    return self.issue_version_iter(&key);
                }
            }
        }
    }

    fn issue_version_iter(&mut self, key: &str) -> VersionsTurn {
        let prefix = VersionKey::object_prefix(&self.input.bucket, key)?;
        self.state = ListVersionsState::VersionsKey;
        Ok(Next::Call(IoCall::Page {
            space: BLOB_VERSIONS_KEYSPACE,
            prefix: prefix.into(),
            after: self.version_scan_cursor.take(),
            limit: match self.row_budget {
                Some(budget) => {
                    (budget.saturating_sub(self.rows_read) + 1).min(self.version_scan_limit)
                }
                None => self.version_scan_limit,
            },
        }))
    }

    fn handle_versions_read(
        &mut self,
        (values, next_start_after): (Vec<(Key, Value)>, Option<Key>),
    ) -> VersionsTurn {
        let Some((key, head_version_id)) = self.current_key.clone() else {
            return Err(ListVersionsError::ListVersionsFailed);
        };
        self.rows_read += values.len();
        if self
            .row_budget
            .is_some_and(|budget| self.rows_read > budget)
        {
            return Err(ListVersionsError::TooManyVersions);
        }

        for (version_key, value) in values {
            let version_key = VersionKey::from_bytes(version_key.as_ref())?;
            let version = BlobVersion::from_bytes(value.as_ref())?;
            self.version_window
                .push_back((version_key.version_id, version));
        }
        // Iteration yields oldest -> newest; keep scanning the prefix until it
        // is exhausted so versions beyond one storage page remain reachable.
        if let Some(cursor) = next_start_after {
            self.version_scan_cursor = Some(cursor);
            return self.issue_version_iter(&key);
        }

        // The current version is first, the others follow newest commit first. An id may be
        // minted long before its version commits; rows of one generation order by timestamp.
        let mut versions: Vec<(Ulid, BlobVersion)> = self.version_window.drain(..).collect();
        versions.sort_by_cached_key(|(version_id, version)| {
            let (epoch, generation, _) = version.commit_order(*version_id);
            Reverse((
                *version_id == head_version_id,
                (epoch, generation),
                version.created_at,
                *version_id,
            ))
        });

        let marker = match self.input.key_marker.as_deref() == Some(key.as_str()) {
            true => self.input.version_id_marker,
            false => None,
        };

        let mut location_reads = Vec::new();
        let mut pending = Vec::new();
        for (version_id, version) in
            split_after_marker(versions, marker, |(version_id, _)| *version_id)
        {
            let is_latest = version_id == head_version_id;
            let (read, backend) = match version.state {
                BlobVersionState::Deleted => {
                    pending.push(PendingItem::Ready(ListVersionsItem::DeleteMarker {
                        key: key.clone(),
                        version_id,
                        is_latest,
                        created_at: version.created_at,
                    }));
                    continue;
                }
                BlobVersionState::Reference {
                    cached_metadata,
                    source,
                    ..
                } => {
                    let link = (source.descriptor.kind
                        == aruna_core::structs::execution::source_connector::SourceConnectorKind::ArunaLink)
                        .then_some(source);
                    pending.push(PendingItem::Ready(ListVersionsItem::Version {
                        key: key.clone(),
                        version_id,
                        is_latest,
                        location: None,
                        source_metadata: Some(cached_metadata),
                        created_at: version.created_at,
                        link,
                    }));
                    continue;
                }
                BlobVersionState::Materialized {
                    blob_hash,
                    backend,
                    encoding,
                    ..
                } => {
                    let location = BlobLocationKey::new(blob_hash, encoding, backend.clone());
                    let read = (BLOB_LOCATIONS_KEYSPACE, location.to_bytes());
                    (read, backend)
                }
                BlobVersionState::PendingContent { archive, .. } => {
                    let read = (PENDING_LOCATION_KEYSPACE, archive.to_bytes());
                    (read, archive.backend)
                }
            };
            location_reads.push((read.0, read.1.into()));
            let governed = match version.placement_policies.is_empty() {
                true => None,
                false => {
                    let copy_key = ManagedCopyKey::new(
                        VersionKey::new(self.input.bucket.clone(), key.clone(), version_id),
                        backend,
                    );
                    let bytes = copy_key.to_bytes()?;
                    location_reads.push((MANAGED_COPY_KEYSPACE, bytes.into()));
                    Some((copy_key, version.placement_policies.clone()))
                }
            };
            pending.push(PendingItem::AwaitingLocation {
                key: key.clone(),
                version_id,
                is_latest,
                created_at: version.created_at,
                governed,
            });
        }

        self.current_pending = pending;
        if location_reads.is_empty() {
            return self.finish_current_key(Vec::new());
        }
        // The subject leads the batch so hydration can decide every governed
        // entry as it walks the answers in order.
        if self.pending_subject() {
            location_reads.insert(
                0,
                (
                    NODE_SUBJECT_KEYSPACE,
                    aruna_core::types::Key::from(NODE_SUBJECT_KEY.to_vec()),
                ),
            );
        }

        self.state = ListVersionsState::BlobLocations;
        Ok(Next::Call(IoCall::Read(location_reads)))
    }

    /// Whether this page carries a governed entry, so the batch leads with the
    /// local subject row.
    fn pending_subject(&self) -> bool {
        self.current_pending.iter().any(|item| {
            matches!(
                item,
                PendingItem::AwaitingLocation {
                    governed: Some(_),
                    ..
                }
            )
        })
    }

    fn finish_current_key(&mut self, locations: Vec<Option<Value>>) -> VersionsTurn {
        let mut locations = locations.into_iter();
        let subject = match self.pending_subject() {
            true => locations
                .next()
                .flatten()
                .and_then(|value| NodeSubjectRecord::from_bytes(value.as_ref()).ok()),
            false => None,
        };
        for item in std::mem::take(&mut self.current_pending) {
            let entry = match item {
                PendingItem::Ready(entry) => entry,
                PendingItem::AwaitingLocation {
                    key,
                    version_id,
                    is_latest,
                    created_at,
                    governed,
                } => {
                    let Some(value) = locations.next() else {
                        return Err(ListVersionsError::ListVersionsFailed);
                    };
                    let registration = match governed.as_ref() {
                        Some(_) => match locations.next() {
                            Some(value) => value,
                            None => {
                                return Err(ListVersionsError::ListVersionsFailed);
                            }
                        },
                        None => None,
                    };
                    // A materialized version without a stored location is a data
                    // inconsistency; skip it rather than emitting a partial entry.
                    let Some(value) = value else {
                        continue;
                    };
                    let location = BackendLocation::from_bytes(value.as_ref())?;
                    // A governed head this node cannot answer for is still
                    // listed, but without describing bytes it may not serve.
                    let described = governed.is_none_or(|(copy_key, refs)| {
                        served_copy(registration.as_deref(), &copy_key, &refs, subject.as_ref())
                    });
                    ListVersionsItem::Version {
                        key,
                        version_id,
                        is_latest,
                        location: described.then_some(location),
                        source_metadata: None,
                        created_at,
                        link: None,
                    }
                }
            };
            if self.try_emit(entry) {
                return self.finish();
            }
        }

        self.current_key = None;
        self.advance()
    }

    fn try_emit(&mut self, entry: ListVersionsItem) -> bool {
        if self.emit_count() >= self.max_keys() {
            self.truncate();
            return true;
        }
        let marker = match &entry {
            ListVersionsItem::Version {
                key, version_id, ..
            }
            | ListVersionsItem::DeleteMarker {
                key, version_id, ..
            } => (key.clone(), Some(*version_id)),
        };
        self.last_marker = Some(marker);
        self.items.push(entry);
        false
    }

    fn emit_common_prefix(&mut self, group: String) -> bool {
        if self.emit_count() >= self.max_keys() {
            self.truncate();
            return true;
        }
        self.prefixes.push(group.clone());
        self.last_marker = Some((group, None));
        false
    }

    fn truncate(&mut self) {
        self.is_truncated = true;
        if let Some((key, version_id)) = self.last_marker.clone() {
            self.next_key_marker = Some(key);
            self.next_version_marker = version_id;
        } else if let Some(head) = &self.last_head_key {
            // Only skipped keys so far: without a marker the next page would start over.
            self.next_key_marker = BlobHeadKey::from_bytes(head).ok().map(|head| head.key);
        }
    }

    fn finish(&mut self) -> VersionsTurn {
        Ok(Next::Done(ListVersionsResult {
            items: std::mem::take(&mut self.items),
            common_prefixes: self.prefixes.take(),
            is_truncated: self.is_truncated,
            next_key_marker: self.next_key_marker.take(),
            next_version_marker: self.next_version_marker.take(),
        }))
    }
}

/// Whether this node still holds a serveable registration for one governed
/// copy. A listing never fails on the answer; it only stops describing bytes.
pub fn served_copy(
    registration: Option<&[u8]>,
    key: &ManagedCopyKey,
    refs: &[PlacementPolicyRef],
    subject: Option<&NodeSubjectRecord>,
) -> bool {
    subject.is_some_and(|record| !record.serving_blocked)
        && validate_registration(
            registration,
            &CopyRequest {
                key,
                node_id: None,
                blake3: None,
                refs,
                subject_generation: subject.map(|record| record.subject.generation),
            },
        )
        .is_ok()
}

#[cfg(test)]
#[path = "versions_tests.rs"]
mod test;

/// A listing must keep working for a governed head this node cannot answer
/// for; it simply stops describing bytes it may not serve.
#[cfg(test)]
#[path = "served_copy_tests.rs"]
mod pure_tests;
