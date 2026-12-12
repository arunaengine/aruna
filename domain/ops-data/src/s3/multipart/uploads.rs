//! Lists the multipart uploads of one bucket, keeping one sorted page of candidates in memory.
//! The upload keyspace has no per-bucket index, so the scan has to walk all uploads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::UPLOAD_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::blob::common_prefix_of;
use aruna_core::structs::storage::listing::ListUploadsResult;
use aruna_core::structs::storage::multipart::{MultipartUpload, MultipartUploadStatus};
use aruna_core::types::{Key, Value};
use std::collections::BTreeMap;
use thiserror::Error;
use ulid::Ulid;

use crate::s3::listing::ListMarker;

#[derive(Debug, PartialEq)]
pub struct ListUploadsInput {
    pub bucket: String,
    pub prefix: Option<String>,
    pub delimiter: Option<String>,
    pub key_marker: Option<String>,
    pub upload_id_marker: Option<Ulid>,
    pub max_uploads: usize,
}

#[derive(Debug, Error, PartialEq)]
pub enum ListUploadsError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("ListMultipartUploads failed: {0}")]
    Io(IoError),
}

impl From<IoError> for ListUploadsError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::StorageError(error),
            other => Self::Io(other),
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct ListUploadsOperation {
    input: ListUploadsInput,
    candidates: BTreeMap<SlotKey, Slot>,
    scan_cursor: Option<Key>,
    scan_round_limit: usize,
    include_in_progress: bool,
}

type Step = Result<Next<ListUploadsResult>, ListUploadsError>;

impl Operation for ListUploadsOperation {
    type Output = ListUploadsResult;
    type Error = ListUploadsError;

    fn first(&mut self) -> Step {
        // Mirror the key listings: max_uploads=0 returns an empty,
        // non-truncated result instead of truncating without a resume marker.
        if self.input.max_uploads == 0 {
            return Ok(Next::Done(ListUploadsResult {
                uploads: Vec::new(),
                common_prefixes: Vec::new(),
                is_truncated: false,
                next_key_marker: None,
                next_upload_marker: None,
            }));
        }
        self.upload_round()
    }

    fn next(&mut self, result: IoResult) -> Step {
        let (values, next) = result.page()?;
        self.uploads_read(values, next)
    }

    /// The upload pages are read in one snapshot, so a state change between pages never shows.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }
}

impl ListUploadsOperation {
    pub const DEFAULT_MAX_UPLOADS: usize = 1_000;
    const SCAN_ROUND_LIMIT: usize = 100;

    pub fn new(input: ListUploadsInput) -> Self {
        Self {
            input,
            candidates: BTreeMap::new(),
            scan_cursor: None,
            scan_round_limit: Self::SCAN_ROUND_LIMIT,
            include_in_progress: false,
        }
    }

    /// Internal purge inventory must also see Completing/Aborting rows so its
    /// final emptiness proof cannot race a multipart state transition.
    pub fn including_in_progress(mut self) -> Self {
        self.include_in_progress = true;
        self
    }

    fn upload_round(&mut self) -> Step {
        Ok(Next::Call(IoCall::Page {
            space: UPLOAD_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.scan_cursor.take(),
            limit: self.scan_round_limit,
        }))
    }

    fn prefix(&self) -> Option<&str> {
        self.input
            .prefix
            .as_deref()
            .filter(|prefix| !prefix.is_empty())
    }

    fn uploads_read(&mut self, values: Vec<(Key, Value)>, next_start_after: Option<Key>) -> Step {
        let marker = self.input.key_marker.as_deref().map(|key| ListMarker {
            key,
            id: self.input.upload_id_marker,
        });
        let mut matches = Vec::new();
        for (_key, value) in values {
            let record = MultipartUpload::from_bytes(value.as_ref())?;
            if record.bucket != self.input.bucket
                || (!self.include_in_progress && record.status != MultipartUploadStatus::Open)
            {
                continue;
            }
            if let Some(prefix) = self.prefix()
                && !record.key.starts_with(prefix)
            {
                continue;
            }
            if marker.is_some_and(|marker| !marker.is_after(&record.key, record.upload_id)) {
                continue;
            }
            matches.push(record);
        }
        for record in matches {
            self.retain(record);
        }

        if next_start_after.is_none() {
            return Ok(self.finish());
        }
        self.scan_cursor = next_start_after;
        self.upload_round()
    }

    /// Keeps the first `max_uploads + 1` page slots in key order; the extra
    /// slot only proves truncation. Evicted slots sort after every kept one.
    fn retain(&mut self, upload: MultipartUpload) {
        let position = (upload.key.clone(), upload.upload_id);
        match common_prefix_of(
            &upload.key,
            self.input.prefix.as_deref(),
            self.input.delimiter.as_deref(),
        ) {
            Some(group) => match self.candidates.get_mut(&(group.clone(), None)) {
                Some(Slot::Prefix { last, .. }) => {
                    if position > *last {
                        *last = position;
                    }
                }
                _ => {
                    self.candidates.insert(
                        (group.clone(), None),
                        Slot::Prefix {
                            group,
                            last: position,
                        },
                    );
                }
            },
            None => {
                self.candidates
                    .insert((position.0, Some(position.1)), Slot::Upload(upload));
            }
        }
        if self.candidates.len() > self.input.max_uploads.saturating_add(1) {
            self.candidates.pop_last();
        }
    }

    fn finish(&mut self) -> Next<ListUploadsResult> {
        let candidates = std::mem::take(&mut self.candidates);
        let is_truncated = candidates.len() > self.input.max_uploads;
        let mut uploads = Vec::new();
        let mut common_prefixes = Vec::new();
        let mut last = None;
        for slot in candidates.into_values().take(self.input.max_uploads) {
            match slot {
                Slot::Upload(upload) => {
                    last = Some((upload.key.clone(), upload.upload_id));
                    uploads.push(upload);
                }
                Slot::Prefix { group, last: end } => {
                    last = Some(end);
                    common_prefixes.push(group);
                }
            }
        }
        let (next_key_marker, next_upload_marker) = match last.filter(|_| is_truncated) {
            Some((key, upload_id)) => (Some(key), Some(upload_id)),
            None => (None, None),
        };

        Next::Done(ListUploadsResult {
            uploads,
            common_prefixes,
            is_truncated,
            next_key_marker,
            next_upload_marker,
        })
    }
}

/// Sort position of a page slot: an upload's key and ID, or a common prefix
/// without ID. A prefix orders like each key it groups.
type SlotKey = (String, Option<Ulid>);

/// One entry of the result page, with the last grouped upload as resume marker.
#[derive(Debug, PartialEq)]
enum Slot {
    Upload(MultipartUpload),
    Prefix { group: String, last: (String, Ulid) },
}

#[cfg(test)]
#[path = "uploads_tests.rs"]
mod test;
