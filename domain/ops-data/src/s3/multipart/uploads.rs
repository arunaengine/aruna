//! Lists the multipart uploads of one bucket, sorting and paging them in memory.
//! The upload keyspace has no per-bucket index, so the scan has to walk all uploads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::UPLOAD_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::listing::ListUploadsResult;
use aruna_core::structs::storage::multipart::{MultipartUpload, MultipartUploadStatus};
use aruna_core::types::{Key, Value};
use thiserror::Error;
use ulid::Ulid;

use crate::s3::listing::{ListMarker, build_page, retain_after_marker};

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
    #[error("multipart upload scan budget exhausted")]
    ScanBudgetExceeded,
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
    uploads: Vec<MultipartUpload>,
    scan_cursor: Option<Key>,
    scan_rows: usize,
    scan_round_limit: usize,
    max_scan_rows: usize,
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
    const MAX_SCAN_ROWS: usize = 10_000;

    pub fn new(input: ListUploadsInput) -> Self {
        Self {
            input,
            uploads: Vec::new(),
            scan_cursor: None,
            scan_rows: 0,
            scan_round_limit: Self::SCAN_ROUND_LIMIT,
            max_scan_rows: Self::MAX_SCAN_ROWS,
            include_in_progress: false,
        }
    }

    /// Internal purge inventory must also see Completing/Aborting rows so its
    /// final emptiness proof cannot race a multipart state transition.
    pub fn including_in_progress(mut self) -> Self {
        self.include_in_progress = true;
        self
    }

    /// Deletion inventory cannot mistake the global scan safety budget for a
    /// complete bucket result. Callers still bound the returned page.
    pub fn complete_scan(mut self) -> Self {
        self.max_scan_rows = usize::MAX;
        self
    }

    fn upload_round(&mut self) -> Step {
        let remaining = self.max_scan_rows.saturating_sub(self.scan_rows);
        if remaining == 0 {
            return Err(ListUploadsError::ScanBudgetExceeded);
        }
        Ok(Next::Call(IoCall::Page {
            space: UPLOAD_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.scan_cursor.take(),
            limit: self.scan_round_limit.min(remaining),
        }))
    }

    fn prefix(&self) -> Option<&str> {
        self.input
            .prefix
            .as_deref()
            .filter(|prefix| !prefix.is_empty())
    }

    fn uploads_read(&mut self, values: Vec<(Key, Value)>, next_start_after: Option<Key>) -> Step {
        let remaining = self.max_scan_rows.saturating_sub(self.scan_rows);
        if values.len() > remaining {
            return Err(ListUploadsError::ScanBudgetExceeded);
        }
        self.scan_rows += values.len();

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
            self.uploads.push(record);
        }
        let mut uploads = std::mem::take(&mut self.uploads);
        self.apply_marker(&mut uploads);
        self.uploads = uploads;

        if next_start_after.is_none() {
            return Ok(self.finish_upload_scan());
        }
        if self.scan_rows >= self.max_scan_rows {
            return Err(ListUploadsError::ScanBudgetExceeded);
        }

        self.scan_cursor = next_start_after;
        self.upload_round()
    }

    fn finish_upload_scan(&mut self) -> Next<ListUploadsResult> {
        let mut uploads = std::mem::take(&mut self.uploads);
        uploads.sort_by(|left, right| {
            left.key
                .cmp(&right.key)
                .then_with(|| left.upload_id.cmp(&right.upload_id))
        });
        self.apply_marker(&mut uploads);

        self.finish(uploads)
    }

    fn apply_marker(&self, uploads: &mut Vec<MultipartUpload>) {
        let marker = self.input.key_marker.as_deref().map(|key| ListMarker {
            key,
            id: self.input.upload_id_marker,
        });
        retain_after_marker(
            uploads,
            marker,
            |upload| upload.key.as_str(),
            |upload| upload.upload_id,
        );
    }

    fn finish(&mut self, uploads: Vec<MultipartUpload>) -> Next<ListUploadsResult> {
        let page = build_page(
            &uploads,
            self.input.max_uploads,
            self.input.prefix.as_deref(),
            self.input.delimiter.as_deref(),
            |upload| upload.key.as_str(),
        );
        let (next_key_marker, next_upload_marker) = match page.last_index.filter(|_| page.truncated)
        {
            Some(index) => (
                Some(uploads[index].key.clone()),
                Some(uploads[index].upload_id),
            ),
            None => (None, None),
        };

        Next::Done(ListUploadsResult {
            uploads: page.entries,
            common_prefixes: page.prefixes,
            is_truncated: page.truncated,
            next_key_marker,
            next_upload_marker,
        })
    }
}

#[cfg(test)]
#[path = "uploads_tests.rs"]
mod test;
