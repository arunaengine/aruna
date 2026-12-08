//! Stores one uploaded part: writes the blob, records the part and retries write conflicts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::s3::multipart::target::{StatusCheck, UploadTargetError, validate_upload};
use crate::s3::purge_fence::{PurgeFenceError, check_fence_row, fence_key};
use crate::s3::write_cleanup::{ReleaseWrite, RollbackWrite};
use aruna_core::backoff::conflict_backoff;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    ABE_PENDING_KEYSPACE, BLOB_CLEANUP_KEYSPACE, NODE_SUBJECT_KEYSPACE, PURGE_FENCE_KEYSPACE,
    STORAGE_BACKEND_KEYSPACE, UPLOAD_KEYSPACE, UPLOAD_PART_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{read_row, values};
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::checksum::ExpectedChecksum;
use aruna_core::structs::placement::node_subject::{NODE_SUBJECT_KEY, NodeSubjectRecord};
use aruna_core::structs::storage::abe::ObjectEnvelope;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobCleanupWork, ResolvedBackend, WriteOwner,
};
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::structs::storage::multipart::{
    MultipartPart, MultipartPartKey, MultipartUpload, PartPiece, content_offset,
};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use aruna_ops_identity::groups::backends::{BackendFenceError, RecordReadError, backend_key};
use aruna_ops_identity::placement::policy::gate::PolicyGateError;
use bytes::Bytes;
use std::time::{Duration, SystemTime};
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

/// Bounded retries for an SSI conflict on the part commit. A refused
/// transaction is contention, not a failed request. Each retry waits a jittered backoff.
const CONFLICT_RETRIES: u8 = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PartStep {
    CheckFence,
    ReadUpload,
    ReadSaved,
    WritePart,
    Publish,
    /// Waits out a lost record conflict before the next record transaction.
    Backoff,
    /// The record transaction answered with a failure, so no commit is in flight.
    Refused,
    Release,
}

#[derive(Debug, Error, PartialEq)]
pub enum UploadPartError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    BackendFenceError(#[from] BackendFenceError),
    #[error("Invalid operation state")]
    InvalidOperationState,
    #[error("The specified upload does not exist.")]
    NoSuchUpload,
    #[error("The specified multipart upload does not match the target object.")]
    UploadTargetMismatch,
    #[error("The multipart upload is no longer open.")]
    UploadNotOpen,
    #[error("request body missing")]
    MissingBody,
    #[error("body size did not match Content-Length header")]
    IncompleteBody,
    #[error("a part of this upload needs its Content-Length")]
    MissingContentLength,
    #[error("missing stored checksum for {0}")]
    MissingExpectedChecksum(&'static str),
    #[error("checksum mismatch for {0}")]
    ChecksumMismatch(&'static str),
    #[error("blob write failed: {0}")]
    WriteFailed(String),
    #[error("blob backend write failed: {0}")]
    BlobWriteFailed(String),
    #[error(transparent)]
    PolicyGateError(#[from] PolicyGateError),
    #[error(transparent)]
    PurgeFence(#[from] PurgeFenceError),
}

impl From<IoError> for UploadPartError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

impl From<UploadTargetError> for UploadPartError {
    fn from(error: UploadTargetError) -> Self {
        match error {
            UploadTargetError::TargetMismatch => Self::UploadTargetMismatch,
            UploadTargetError::NotOpen | UploadTargetError::CompletionInProgress => {
                Self::UploadNotOpen
            }
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct UploadPartInput {
    pub bucket: String,
    pub key: String,
    pub upload_id: Ulid,
    pub part_number: u16,
    pub content_length: Option<u64>,
    pub body: Option<BackendStream<Result<Bytes, StreamError>>>,
    pub created_by: UserId,
    pub expected_checksums: Vec<ExpectedChecksum>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UploadPartResult {
    pub location: BackendLocation,
}

type PartTurn = Result<Next<UploadPartResult>, UploadPartError>;

fn part_key(upload_id: Ulid, part_number: u16) -> Result<Key, ConversionError> {
    Ok(MultipartPartKey::new(upload_id, part_number)
        .to_bytes()?
        .into())
}

/// Writes the part's bytes, then records them in a transaction of their own. Bytes no record
/// owns are rolled back by `abort`; bytes a commit may own go to reconciliation.
#[derive(Debug, PartialEq)]
pub struct UploadPartOperation {
    step: PartStep,
    input: UploadPartInput,
    conflicts: u8,
    written_location: Option<BackendLocation>,
    /// The provider's ETag of a part written into its multipart upload.
    backend_etag: Option<String>,
    /// An encrypted upload's part waits here while the saved parts give its content offset.
    sealing: Option<(ResolvedBackend, BackendStream<Result<Bytes, StreamError>>)>,
    /// The piece record of a part of an encrypted upload.
    piece: Option<PartPiece>,
    /// The object public key of the upload's pending envelope, granted every piece.
    object: Option<[u8; 32]>,
    /// Bytes a commit of unknown outcome may own, and their reservation.
    reconcile: Option<BackendLocation>,
    release: Option<Ulid>,
    finished: Option<UploadPartResult>,
}

impl UploadPartOperation {
    pub fn new(input: UploadPartInput) -> Self {
        Self {
            step: PartStep::CheckFence,
            input,
            conflicts: 0,
            written_location: None,
            backend_etag: None,
            sealing: None,
            piece: None,
            object: None,
            reconcile: None,
            release: None,
            finished: None,
        }
    }

    fn call(&mut self, step: PartStep, call: IoCall) -> PartTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    /// Rejects an already-fenced destination before accepting the part body; the commit rechecks
    /// the row after the bytes move. The same round trip reads the upload, the subject that
    /// admitted it and whether this part number is already acknowledged.
    fn fence_checked(&mut self, value: Option<Value>) -> PartTurn {
        let input = &self.input;
        check_fence_row(value.as_deref(), &input.bucket, &input.key)?;
        let id: Key = input.upload_id.to_bytes().to_vec().into();
        let reads = vec![
            (UPLOAD_KEYSPACE, id.clone()),
            (NODE_SUBJECT_KEYSPACE, Key::from(NODE_SUBJECT_KEY.to_vec())),
            (
                UPLOAD_PART_KEYSPACE,
                part_key(input.upload_id, input.part_number)?,
            ),
            (ABE_PENDING_KEYSPACE, id),
        ];
        self.call(PartStep::ReadUpload, IoCall::Read(reads))
    }

    fn upload_read(
        &mut self,
        [value, subject, acknowledged, pending]: [Option<Value>; 4],
    ) -> PartTurn {
        let subject = (subject.as_deref())
            .map(NodeSubjectRecord::from_bytes)
            .transpose()?;
        let value = value.ok_or(UploadPartError::NoSuchUpload)?;
        let record = MultipartUpload::from_bytes(value.as_ref())?;
        let input = &self.input;
        validate_upload(&record, &input.bucket, &input.key, StatusCheck::Open)?;
        // Cheap re-check of the create-time refs: no ref is resolved again, but
        // a subject that moved since then stops the part before any byte moves.
        if !record.admits_part(subject.as_ref()) {
            return Err(PolicyGateError::Drift.into());
        }
        // A provider upload takes the part size before the first byte.
        if record.backend_upload.is_some() && input.content_length.is_none() {
            return Err(UploadPartError::MissingContentLength);
        }
        let blob = self.input.body.take().ok_or(UploadPartError::MissingBody)?;
        if let Some(encryption) = record.encryption {
            // Without a pending envelope the piece goes to the bucket key only.
            if let Some(pending) = pending {
                let envelope = ObjectEnvelope::from_bytes(pending.as_ref())
                    .map_err(|error| UploadPartError::BlobWriteFailed(error.to_string()))?;
                self.object = Some(envelope.context.public_key);
            }
            let resolved = ResolvedBackend::new(record.backend, record.storage_class)
                .with_compression(encryption.compression)
                .with_encryption(Some(encryption.plan));
            return self.read_saved_parts(resolved, blob);
        }
        let write = Effect::blob(BlobEffect::WritePart {
            upload_id: self.input.upload_id,
            part_number: self.input.part_number,
            resolved: ResolvedBackend::new(record.backend, record.storage_class),
            created_by: self.input.created_by,
            // A replacement waits in a blob of its own: a rejected one must leave the
            // acknowledged provider part intact, and completion copies it in.
            backend_upload: record
                .backend_upload
                .filter(|_| acknowledged.is_none())
                .map(Box::new),
            size: self.input.content_length,
            blob,
        });
        self.call(PartStep::WritePart, write.into())
    }

    /// The content offset of a sealed part comes from the parts saved before its bytes arrive.
    fn read_saved_parts(
        &mut self,
        resolved: ResolvedBackend,
        blob: BackendStream<Result<Bytes, StreamError>>,
    ) -> PartTurn {
        let prefix = MultipartPartKey::prefix(self.input.upload_id)?;
        self.sealing = Some((resolved, blob));
        let page = IoCall::Page {
            space: UPLOAD_PART_KEYSPACE,
            prefix: prefix.into(),
            after: None,
            limit: 10_000,
        };
        self.call(PartStep::ReadSaved, page)
    }

    fn write_piece(&mut self, rows: Vec<(Key, Value)>) -> PartTurn {
        let saved = rows
            .iter()
            .map(|(_, value)| MultipartPart::from_bytes(value.as_ref()))
            .map(|part| part.map(|part| (part.part_number, part.location.blob_size)))
            .collect::<Result<Vec<_>, _>>()?;
        let (resolved, blob) = self.sealing.take().ok_or(IoError::Unexpected {
            expected: "a sealed part body",
            got: "none",
        })?;
        let number = self.input.part_number;
        let write = Effect::blob(BlobEffect::WritePiece {
            upload_id: self.input.upload_id,
            part_number: number,
            resolved,
            created_by: self.input.created_by,
            content_offset: content_offset(number, &saved, self.input.content_length),
            object: self.object,
            blob,
        });
        self.call(PartStep::WritePart, write.into())
    }

    fn write_finished(&mut self, event: Event) -> PartTurn {
        let location = match event.into_blob() {
            Ok(BlobEvent::WriteFinished { location }) => location,
            Ok(BlobEvent::PieceWritten { location, piece }) => {
                self.piece = Some(piece);
                location
            }
            Ok(BlobEvent::PartWritten {
                location,
                backend_etag,
            }) => {
                self.backend_etag = Some(backend_etag);
                location
            }
            // Only a client-sourced stream fault may become a client error; a
            // server-side write fault must stay retryable, never a bad digest.
            Ok(BlobEvent::Error(BlobError::StreamFailed(message))) => {
                return Err(UploadPartError::WriteFailed(message));
            }
            Ok(BlobEvent::Error(BlobError::WriteCleanup { location, message })) => {
                self.written_location = Some(location);
                return Err(UploadPartError::BlobWriteFailed(message));
            }
            Ok(BlobEvent::Error(error)) => {
                return Err(UploadPartError::BlobWriteFailed(error.to_string()));
            }
            Ok(other) => {
                return Err(IoError::Unexpected {
                    expected: "the written part",
                    got: other.label(),
                }
                .into());
            }

            Err(other) => {
                return Err(IoError::Unexpected {
                    expected: "the written part",
                    got: other.label(),
                }
                .into());
            }
        };
        self.written_location = Some(location.clone());
        let expected = self.input.content_length;
        if expected.is_some_and(|expected| location.blob_size != expected) {
            return Err(UploadPartError::IncompleteBody);
        }
        for expected in &self.input.expected_checksums {
            let name = expected.algorithm.s3_name();
            let actual = location.hashes.get(expected.algorithm.hash_key());
            let actual = actual.ok_or(UploadPartError::MissingExpectedChecksum(name))?;
            if actual != &expected.digest {
                return Err(UploadPartError::ChecksumMismatch(name));
            }
        }
        self.publish()
    }

    /// A refused commit discarded its writes, so only the record transaction runs again: the
    /// part bytes are already on the backend and are not streamed twice.
    fn publish(&mut self) -> PartTurn {
        let location = self.written_location.clone().ok_or(IoError::Unexpected {
            expected: "the written part",
            got: "none",
        })?;
        let input = &self.input;
        let record = PartRecordWrite {
            bucket: input.bucket.clone(),
            key: input.key.clone(),
            upload_id: input.upload_id,
            part_number: input.part_number,
            location,
            backend_etag: self.backend_etag.clone(),
            piece: self.piece.clone(),
            step: RecordStep::Fence,
            now_ms: 0,
            ids: IdMint::default(),
        };
        self.call(PartStep::Publish, IoCall::child(record))
    }

    fn published(&mut self, published: Result<(), UploadPartError>) -> PartTurn {
        let error = match published {
            Ok(()) => return self.committed(),
            Err(error) => error,
        };
        self.step = PartStep::Refused;
        let UploadPartError::StorageError(storage) = &error else {
            return Err(error);
        };
        if *storage == StorageError::TransactionConflict && self.conflicts < CONFLICT_RETRIES {
            self.conflicts += 1;
            return self.publish_later();
        }
        // Only a proven refusal rolls the part back; any other failure may already own it.
        if !storage.proves_no_commit() {
            self.keep_written(storage);
        }
        Err(error)
    }

    /// Spreads parts that lost one row apart; the written copy's random id seeds the jitter.
    fn publish_later(&mut self) -> PartTurn {
        let seed =
            (self.written_location.as_ref()).map_or([0; 16], |written| written.ulid.to_bytes());
        let attempt = usize::from(self.conflicts.saturating_sub(1));
        let wait = conflict_backoff(attempt, &seed[8..]);
        self.call(PartStep::Backoff, IoCall::Delay(wait))
    }

    /// The bytes go to the reconciliation queue: the committed part record decides their fate.
    fn keep_written(&mut self, error: &StorageError) {
        let Some(location) = self.written_location.take() else {
            return;
        };
        warn!(
            event = "upload_part.commit_outcome_unknown",
            backend = %location.backend,
            blob_size = location.blob_size,
            error = %error,
            "Queuing the written part for reconciliation"
        );
        self.release = Some(location.ulid);
        self.reconcile = Some(location);
    }

    /// The committed record owns the blob now. A refused release does not fail the request:
    /// the reconciliation row committed with the record clears the reservation later.
    fn committed(&mut self) -> PartTurn {
        let location = self.written_location.take().ok_or(IoError::Unexpected {
            expected: "the written part",
            got: "none",
        })?;
        let release = ReleaseWrite::new(location.ulid, None);
        self.finished = Some(UploadPartResult { location });
        self.call(PartStep::Release, IoCall::child(release))
    }

    fn released(&mut self, released: Result<(), StorageError>) -> PartTurn {
        if let Err(error) = released {
            warn!(
                event = "upload_part.release_deferred",
                %error,
                "Deferring the part reservation to reconciliation"
            );
        }
        let finished = self.finished.take().ok_or(IoError::Unexpected {
            expected: "the committed part",
            got: "none",
        })?;
        Ok(Next::Done(finished))
    }

    fn reconcile_row(&self, location: BackendLocation) -> Option<IoCall> {
        let key = location.ulid.to_bytes().to_vec().into();
        let work = reconcile_work(location, self.input.upload_id, self.input.part_number);
        match work.to_bytes() {
            Ok(value) => {
                let row = (BLOB_CLEANUP_KEYSPACE, key, value.into());
                Some(IoCall::Write(vec![row]))
            }
            Err(error) => {
                warn!(%error, "A part reconciliation row could not be encoded");
                None
            }
        }
    }
}

fn reconcile_work(location: BackendLocation, upload_id: Ulid, part_number: u16) -> BlobCleanupWork {
    BlobCleanupWork::ReconcileWrite {
        location,
        owner: WriteOwner::UploadPart {
            upload_id,
            part_number,
        },
    }
}

impl Operation for UploadPartOperation {
    type Output = UploadPartResult;
    type Error = UploadPartError;

    fn first(&mut self) -> PartTurn {
        let fence = read_row(PURGE_FENCE_KEYSPACE, fence_key(&self.input.bucket));
        self.call(PartStep::CheckFence, fence)
    }

    fn next(&mut self, result: IoResult) -> PartTurn {
        match self.step {
            PartStep::CheckFence => self.fence_checked(result.value()?),
            PartStep::ReadUpload => self.upload_read(values::<4>(result)?),
            PartStep::ReadSaved => self.write_piece(result.page()?.0),
            PartStep::WritePart => self.write_finished(result.event()?),
            PartStep::Publish => self.published(result.child::<(), UploadPartError>()?),
            PartStep::Backoff => match result {
                IoResult::Woke => self.publish(),
                other => Err(IoError::Unexpected {
                    expected: "IoResult::Woke",
                    got: other.label(),
                }
                .into()),
            },
            PartStep::Refused => Err(IoError::Unfinished.into()),
            PartStep::Release => self.released(result.child::<(), StorageError>()?),
        }
    }

    /// Rolls written bytes back, or leaves them to reconciliation when a commit may own them,
    /// and releases their reservation, before the run ends.
    fn abort(&mut self) -> Vec<IoCall> {
        // The record transaction was cut off: its commit may have applied.
        if self.step == PartStep::Publish
            && let Some(location) = self.written_location.take()
        {
            self.release = Some(location.ulid);
            self.reconcile = Some(location);
        }
        let mut calls = Vec::new();
        if let Some(location) = self.reconcile.take() {
            calls.extend(self.reconcile_row(location));
        }
        if let Some(location) = self.written_location.take() {
            calls.push(IoCall::child(RollbackWrite::new(location)));
        }
        if let Some(id) = self.release.take() {
            calls.push(Effect::blob(BlobEffect::ReleaseReservation { id }).into());
        }
        calls
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecordStep {
    Fence,
    Backend,
    Upload,
    Existing,
    Write,
}

type RecordTurn = Result<Next<()>, UploadPartError>;

/// Records a written part in one transaction, with the row that reconciles its bytes and the
/// cleanup of the part it replaces.
#[derive(Debug, PartialEq)]
struct PartRecordWrite {
    now_ms: u64,
    ids: IdMint,
    bucket: String,
    key: String,
    upload_id: Ulid,
    part_number: u16,
    location: BackendLocation,
    backend_etag: Option<String>,
    piece: Option<PartPiece>,
    step: RecordStep,
}

impl PartRecordWrite {
    fn call(&mut self, step: RecordStep, call: IoCall) -> RecordTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    /// The pin was taken at creation, so the part write must still prove the tenant backend
    /// is enabled before its record joins the transaction.
    fn fence_checked(&mut self, value: Option<Value>) -> RecordTurn {
        check_fence_row(value.as_deref(), &self.bucket, &self.key)?;
        match self.location.backend {
            BackendRef::Group(backend_id) => {
                let read = read_row(STORAGE_BACKEND_KEYSPACE, backend_key(backend_id));
                self.call(RecordStep::Backend, read)
            }
            _ => self.read_upload(),
        }
    }

    fn backend_read(&mut self, value: Option<Value>) -> RecordTurn {
        let record = (value.as_deref())
            .map(GroupStorage::from_bytes)
            .transpose()
            .map_err(|error| BackendFenceError::Read(RecordReadError::Conversion(error)))?;
        match record {
            Some(record) if !record.disabled => self.read_upload(),
            _ => Err(BackendFenceError::Unavailable.into()),
        }
    }

    fn read_upload(&mut self) -> RecordTurn {
        let read = read_row(UPLOAD_KEYSPACE, self.upload_id.to_bytes().to_vec());
        self.call(RecordStep::Upload, read)
    }

    fn upload_read(&mut self, value: Option<Value>) -> RecordTurn {
        let value = value.ok_or(UploadPartError::NoSuchUpload)?;
        let record = MultipartUpload::from_bytes(value.as_ref())?;
        validate_upload(&record, &self.bucket, &self.key, StatusCheck::Open)?;
        let key = part_key(self.upload_id, self.part_number)?;
        self.call(RecordStep::Existing, read_row(UPLOAD_PART_KEYSPACE, key))
    }

    /// The reconciliation row commits with the record, so the commit can never be ambiguous
    /// about who settles the reservation; a replaced part's bytes go through the cleanup queue.
    fn existing_read(&mut self, value: Option<Value>) -> RecordTurn {
        let replaced = (value.as_deref())
            .map(MultipartPart::from_bytes)
            .transpose()?
            .map(|existing| existing.location);
        let record = MultipartPart {
            part_number: self.part_number,
            location: self.location.clone(),
            created_at: SystemTime::UNIX_EPOCH + Duration::from_millis(self.now_ms),
            backend_etag: self.backend_etag.clone(),
            piece: self.piece.clone(),
        };
        let reconcile = reconcile_work(self.location.clone(), self.upload_id, self.part_number);
        let mut writes = vec![
            (
                UPLOAD_PART_KEYSPACE,
                part_key(self.upload_id, self.part_number)?,
                record.to_bytes()?.into(),
            ),
            (
                BLOB_CLEANUP_KEYSPACE,
                self.location.ulid.to_bytes().to_vec().into(),
                reconcile.to_bytes()?.into(),
            ),
        ];
        if let Some(location) = replaced {
            let work = BlobCleanupWork::DeleteBlob { location };
            writes.push((
                BLOB_CLEANUP_KEYSPACE,
                self.ids.mint(self.now_ms).to_bytes().to_vec().into(),
                work.to_bytes()?.into(),
            ));
        }
        self.call(RecordStep::Write, IoCall::Write(writes))
    }
}

impl Operation for PartRecordWrite {
    type Output = ();
    type Error = UploadPartError;

    fn first(&mut self) -> RecordTurn {
        let fence = read_row(PURGE_FENCE_KEYSPACE, fence_key(&self.bucket));
        self.call(RecordStep::Fence, fence)
    }

    fn next(&mut self, result: IoResult) -> RecordTurn {
        match self.step {
            RecordStep::Fence => self.fence_checked(result.value()?),
            RecordStep::Backend => self.backend_read(result.value()?),
            RecordStep::Upload => self.upload_read(result.value()?),
            RecordStep::Existing => self.existing_read(result.value()?),
            RecordStep::Write => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

#[cfg(test)]
#[path = "part_upload_tests.rs"]
mod test;
