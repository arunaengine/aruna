//! Stages an uploaded RO-Crate archive as a hidden blob and tracks its claim and cleanup.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{BlobError, StorageError};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::job_request::UploadClaimError;
use aruna_core::keyspaces::{ROCRATE_UPLOAD_KEYSPACE, UPLOAD_CLEANUP_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::values;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{
    RoCrateMediaType, RoCrateUploadCleanup, RoCrateUploadRecord, upload_key,
};
use aruna_core::structs::storage::blob::HiddenBlobKey;
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::user::id::UserId;
use bytes::Bytes;
use byteview::ByteView;
use std::time::{Duration, Instant};
use thiserror::Error;
use ulid::Ulid;

use crate::jobs::MUTATE_MAX_ATTEMPTS;

#[derive(Debug, PartialEq)]
pub struct CreateRoCrateConfig {
    pub upload_id: Ulid,
    pub owner: UserId,
    pub media_type: RoCrateMediaType,
    pub expires_at_ms: u64,
    pub max_bytes: u64,
    pub deadline: Option<Instant>,
    pub blob: BackendStream<Result<Bytes, StreamError>>,
}

#[derive(Debug, Error, PartialEq)]
pub enum CreateRoCrateError {
    #[error(transparent)]
    Blob(#[from] BlobError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("upload record is invalid: {0}")]
    Invalid(String),
    #[error("RO-Crate upload creation was aborted")]
    Aborted,
    #[error("RO-Crate upload creation did not finish")]
    NotFinished,
    #[error("unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: &'static str,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for CreateRoCrateError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::Storage(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "call",
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished => Self::Aborted,
            IoError::Codec(error) => Self::Invalid(error),
        }
    }
}

type Step = Result<Next<RoCrateUploadRecord>, CreateRoCrateError>;

/// Spools the upload into a hidden blob and records it. A run that fails after the spool
/// deletes the record and the blob, and leaves a cleanup row the hidden-blob sweep finishes.
#[derive(Debug, PartialEq)]
pub struct CreateRoCrateOperation {
    upload_id: Ulid,
    owner: UserId,
    media_type: RoCrateMediaType,
    expires_at_ms: u64,
    max_bytes: u64,
    deadline: Option<Instant>,
    blob: Option<BackendStream<Result<Bytes, StreamError>>>,
    /// The record being written for the spooled blob.
    record: Option<RoCrateUploadRecord>,
    /// The spooled blob until the record holding it is written.
    hidden_key: Option<HiddenBlobKey>,
}

impl CreateRoCrateOperation {
    pub fn new(config: CreateRoCrateConfig) -> Self {
        Self {
            upload_id: config.upload_id,
            owner: config.owner,
            media_type: config.media_type,
            expires_at_ms: config.expires_at_ms,
            max_bytes: config.max_bytes,
            deadline: config.deadline,
            blob: Some(config.blob),
            record: None,
            hidden_key: None,
        }
    }

    /// Writes the record of the spooled blob.
    fn spooled(&mut self, event: Event) -> Step {
        let location = match event.into_blob() {
            Ok(BlobEvent::HiddenSpooled {
                location,
                blake3,
                size,
            }) => (location, blake3, size),
            Ok(BlobEvent::Error(error)) => return Err(error.into()),
            Ok(other) => {
                return Err(CreateRoCrateError::UnexpectedEvent {
                    state: "spool",
                    expected: "Event::Blob(BlobEvent::HiddenSpooled | BlobEvent::Error)",
                    got: other.label(),
                });
            }

            Err(other) => {
                return Err(CreateRoCrateError::UnexpectedEvent {
                    state: "spool",
                    expected: "Event::Blob(BlobEvent::HiddenSpooled | BlobEvent::Error)",
                    got: other.label(),
                });
            }
        };
        let (location, blake3, size) = location;
        self.hidden_key = Some(HiddenBlobKey::try_from(&location).map_err(BlobError::from)?);
        let record = RoCrateUploadRecord {
            upload_id: self.upload_id,
            owner: self.owner,
            location,
            blake3,
            size,
            media_type: self.media_type,
            expires_at_ms: self.expires_at_ms,
            claimed_by: None,
        };
        let value = postcard::to_allocvec(&record)
            .map_err(|error| CreateRoCrateError::Invalid(error.to_string()))?;
        let row = (
            ROCRATE_UPLOAD_KEYSPACE,
            upload_key(self.upload_id),
            ByteView::from(value),
        );
        self.record = Some(record);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

impl Operation for CreateRoCrateOperation {
    type Output = RoCrateUploadRecord;
    type Error = CreateRoCrateError;

    fn first(&mut self) -> Step {
        let blob = self.blob.take().ok_or(CreateRoCrateError::NotFinished)?;
        Ok(Next::Call(IoCall::blob(BlobEffect::SpoolHidden {
            namespace: self.upload_id,
            name: "input".to_string(),
            created_by: self.owner,
            max_bytes: Some(self.max_bytes),
            deadline: self.deadline,
            blob,
        })))
    }

    fn next(&mut self, result: IoResult) -> Step {
        match (self.record.take(), result) {
            (None, IoResult::Event(event)) => self.spooled(*event),
            (Some(record), IoResult::Done) => {
                self.hidden_key = None;
                Ok(Next::Done(record))
            }
            (_, other) => Err(CreateRoCrateError::UnexpectedEvent {
                state: "call",
                expected: "the spool event or the record write",
                got: other.label(),
            }),
        }
    }

    /// Removes what a failed run left: the record, then the blob, with a cleanup row first so
    /// the sweep finishes whatever of it does not land.
    fn abort(&mut self) -> Vec<IoCall> {
        let Some(hidden_key) = self.hidden_key.take() else {
            return Vec::new();
        };
        let mut calls = vec![IoCall::Delete(vec![(
            ROCRATE_UPLOAD_KEYSPACE,
            upload_key(self.upload_id),
        )])];
        let obligation = RoCrateUploadCleanup {
            upload_id: self.upload_id,
            hidden_key: hidden_key.clone(),
        };
        if let Ok(value) = obligation.to_bytes() {
            calls.push(IoCall::Write(vec![(
                UPLOAD_CLEANUP_KEYSPACE,
                upload_key(self.upload_id),
                ByteView::from(value),
            )]));
        }
        calls.push(IoCall::blob(BlobEffect::DeleteHidden { key: hidden_key }));
        calls.push(IoCall::Effect(Box::new(Effect::Task(
            TaskEffect::ShortenTimer {
                key: TaskKey::SweepHiddenBlobs,
                after: Duration::ZERO,
            },
        ))));
        calls
    }
}

/// Claims a stored upload for job `job_id` of `owner` in one write transaction; see
/// [`claim_upload`]. A record the claim leaves unchanged is not written again.
#[derive(Debug, PartialEq)]
pub struct ClaimUploadOperation {
    upload_id: Ulid,
    owner: UserId,
    job_id: JobId,
    now_ms: u64,
    claimed: Option<RoCrateUploadRecord>,
}

impl ClaimUploadOperation {
    pub fn new(upload_id: Ulid, owner: UserId, job_id: JobId, now_ms: u64) -> Self {
        Self {
            upload_id,
            owner,
            job_id,
            now_ms,
            claimed: None,
        }
    }
}

impl Operation for ClaimUploadOperation {
    type Output = RoCrateUploadRecord;
    type Error = UploadClaimError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn conflict_retries() -> u32 {
        MUTATE_MAX_ATTEMPTS - 1
    }

    fn first(&mut self) -> Result<Next<RoCrateUploadRecord>, UploadClaimError> {
        let row = (ROCRATE_UPLOAD_KEYSPACE, upload_key(self.upload_id));
        Ok(Next::Call(IoCall::Read(vec![row])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<RoCrateUploadRecord>, UploadClaimError> {
        if let Some(record) = self.claimed.take() {
            result.done()?;
            return Ok(Next::Done(record));
        }
        let [value] = values::<1>(result)?;
        let value = value.ok_or(UploadClaimError::NotFound)?;
        let invalid = |error: postcard::Error| UploadClaimError::Invalid(error.to_string());
        let mut record: RoCrateUploadRecord = postcard::from_bytes(&value).map_err(invalid)?;
        if !claim_upload(&mut record, self.owner, self.job_id, self.now_ms)? {
            return Ok(Next::Done(record));
        }
        let value = ByteView::from(postcard::to_allocvec(&record).map_err(invalid)?);
        let row = (ROCRATE_UPLOAD_KEYSPACE, upload_key(self.upload_id), value);
        self.claimed = Some(record);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// Claims `record` for job `job_id` of `owner`. A claimed upload stays with its job, also after it
/// expires; an unclaimed one is claimable until it expires. Returns whether the record changed.
pub(crate) fn claim_upload(
    record: &mut RoCrateUploadRecord,
    owner: UserId,
    job_id: JobId,
    now_ms: u64,
) -> Result<bool, UploadClaimError> {
    if record.owner != owner {
        return Err(UploadClaimError::WrongOwner);
    }
    match record.claimed_by {
        Some(existing) if existing != job_id => Err(UploadClaimError::AlreadyClaimed),
        Some(_) => Ok(false),
        None if record.expires_at_ms <= now_ms => Err(UploadClaimError::Expired),
        None => {
            record.claimed_by = Some(job_id);
            Ok(true)
        }
    }
}

#[cfg(test)]
#[path = "archive_upload_tests.rs"]
pub(crate) mod tests;
