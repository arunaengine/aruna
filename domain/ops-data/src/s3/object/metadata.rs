//! Queues and schedules reference metadata refresh jobs for object versions.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::{Duration, SystemTime};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{REFRESH_DUE_KEYSPACE, REFRESH_JOB_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_core::types::Key;
use byteview::ByteView;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

// Queue writes that lose to a racing drain or request reread the job, up to this often.
const QUEUE_CONFLICT_RETRIES: u32 = 8;

pub const REFRESH_RETRY_AFTER: Duration = Duration::from_secs(1);

type QueueTurn = Result<Next<QueueRefreshResult>, ReferenceRefreshError>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceRefresh {
    pub bucket: String,
    pub key: String,
    pub version_id: Ulid,
    /// `None` asks the worker to observe the source first.
    pub metadata: Option<SourceMetadata>,
    pub refreshed_at: SystemTime,
    /// The node and caller a confirmed change is recorded and replicated for.
    pub node_id: NodeId,
    pub auth_context: AuthContext,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceRefreshRecord {
    pub refresh: ReferenceRefresh,
    pub due_at_ms: u64,
    pub attempts: u32,
    pub last_error: Option<String>,
}

impl ReferenceRefreshRecord {
    pub fn new(refresh: ReferenceRefresh, due_at_ms: u64) -> Self {
        Self {
            refresh,
            due_at_ms,
            attempts: 0,
            last_error: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueRefreshResult {
    pub queued: bool,
    pub scheduled: bool,
}

#[derive(Debug, Error, PartialEq)]
pub enum ReferenceRefreshError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error("reference metadata refresh failed: {0}")]
    Refresh(String),
    #[error("unexpected event while processing reference metadata refresh queue: {0}")]
    UnexpectedEvent(String),
}

impl From<IoError> for ReferenceRefreshError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

#[derive(Debug, PartialEq)]
pub struct QueueRefreshOperation {
    refresh: ReferenceRefresh,
    conflicts: u32,
    scheduling: bool,
}

impl Operation for QueueRefreshOperation {
    type Output = QueueRefreshResult;
    type Error = ReferenceRefreshError;

    fn first(&mut self) -> QueueTurn {
        self.write_job()
    }

    fn next(&mut self, result: IoResult) -> QueueTurn {
        if !self.scheduling {
            return self.job_written(result.child::<(), ReferenceRefreshError>()?);
        }
        // The job is durable, so a drain timer that cannot be set is only reported.
        let scheduled = match result.event() {
            Ok(Event::Task(TaskEvent::TimerScheduled { .. })) => true,
            Ok(Event::Task(TaskEvent::Error { .. })) => false,
            other => {
                warn!(event = ?other, "Reference metadata refresh job persisted but drain scheduling returned an unexpected event");
                false
            }
        };
        Ok(Next::Done(QueueRefreshResult {
            queued: true,
            scheduled,
        }))
    }
}

impl QueueRefreshOperation {
    pub fn new(refresh: ReferenceRefresh) -> Self {
        Self {
            refresh,
            conflicts: 0,
            scheduling: false,
        }
    }

    fn write_job(&self) -> QueueTurn {
        Ok(Next::Call(IoCall::child(RefreshJobWrite {
            refresh: self.refresh.clone(),
            writing: false,
            now_ms: 0,
        })))
    }

    fn job_written(&mut self, written: Result<(), ReferenceRefreshError>) -> QueueTurn {
        match written {
            Ok(()) => {
                self.scheduling = true;
                Ok(Next::Call(schedule_drain().into()))
            }
            Err(ReferenceRefreshError::Storage(StorageError::TransactionConflict))
                if self.conflicts < QUEUE_CONFLICT_RETRIES =>
            {
                self.conflicts += 1;
                self.write_job()
            }
            Err(error) => Err(error),
        }
    }
}

/// One job per version: a newer request replaces the payload of the queued one.
pub fn job_key(refresh: &ReferenceRefresh) -> Result<Key, ConversionError> {
    let identity = ReferenceRefreshIdentity {
        bucket: &refresh.bucket,
        key: &refresh.key,
        version_id: refresh.version_id,
    };
    let mut key = b"v2".to_vec();
    key.extend(postcard::to_allocvec(&identity)?);
    Ok(ByteView::from(key))
}

/// Big-endian due milliseconds, then the job key, so the due index sorts by due time.
pub(super) fn due_key(due_at_ms: u64, job_key: &[u8]) -> Key {
    let mut key = due_at_ms.to_be_bytes().to_vec();
    key.extend_from_slice(job_key);
    ByteView::from(key)
}

pub(super) fn split_due(row: &[u8]) -> Option<(u64, &[u8])> {
    let (due, job_key) = row.split_first_chunk::<8>()?;
    Some((u64::from_be_bytes(*due), job_key))
}

/// The job row and its due index row.
pub(super) fn job_entries(
    record: &ReferenceRefreshRecord,
) -> Result<Vec<(&'static str, Key, ByteView)>, ConversionError> {
    let key = job_key(&record.refresh)?;
    Ok(vec![
        (
            REFRESH_DUE_KEYSPACE,
            due_key(record.due_at_ms, &key),
            ByteView::from(Vec::new()),
        ),
        (
            REFRESH_JOB_KEYSPACE,
            key,
            ByteView::from(postcard::to_allocvec(record)?),
        ),
    ])
}

pub fn schedule_drain() -> Effect {
    Effect::Task(TaskEffect::ResetTimer {
        key: TaskKey::DrainRefreshQueue,
        after: Duration::ZERO,
    })
}

/// Merges one refresh request into its queued job, in one transaction.
#[derive(Debug, PartialEq)]
struct RefreshJobWrite {
    now_ms: u64,
    refresh: ReferenceRefresh,
    writing: bool,
}

impl Operation for RefreshJobWrite {
    type Output = ();
    type Error = ReferenceRefreshError;

    fn first(&mut self) -> Result<Next<()>, ReferenceRefreshError> {
        let key = job_key(&self.refresh)?;
        Ok(Next::Call(read_row(REFRESH_JOB_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, ReferenceRefreshError> {
        if self.writing {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let existing = result.value()?;
        let Some(record) = self.merged(existing.as_deref()) else {
            return Ok(Next::Done(()));
        };
        self.writing = true;
        Ok(Next::Call(IoCall::Write(job_entries(&record)?)))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

impl RefreshJobWrite {
    /// A queued job keeps its due time and attempts; only a newer request replaces its payload.
    fn merged(&self, existing: Option<&[u8]>) -> Option<ReferenceRefreshRecord> {
        match existing.map(postcard::from_bytes::<ReferenceRefreshRecord>) {
            Some(Ok(existing)) if existing.refresh.refreshed_at >= self.refresh.refreshed_at => {
                None
            }
            Some(Ok(existing)) => Some(ReferenceRefreshRecord {
                refresh: self.refresh.clone(),
                ..existing
            }),
            Some(Err(_)) | None => Some(ReferenceRefreshRecord::new(
                self.refresh.clone(),
                self.now_ms,
            )),
        }
    }
}

#[derive(Serialize)]
struct ReferenceRefreshIdentity<'a> {
    bucket: &'a str,
    key: &'a str,
    version_id: Ulid,
}

#[cfg(test)]
#[path = "queued_refresh_tests.rs"]
mod tests;
