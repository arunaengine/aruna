//! Prunes due job records and their artifacts, page by page, and restores the prune timer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::quota::JobReservationRecord;
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::events::BlobEvent;
#[cfg(test)]
use aruna_core::events::Event;
use aruna_core::keyspaces::{ARTIFACT_TOMBSTONE_KEYSPACE, SCHEDULE_INDEX_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::identity::{JobId, PRUNE_INDEX_PREFIX};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{
    JobRecord, JobResultPayload, cleanup_job_id, parse_schedule_key,
};
use aruna_core::structs::execution::job::rows::{JobDeletes, prune_delete_entries};
use aruna_core::structs::storage::blob::HiddenBlobKey;
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{Key, KeySpace, Value};
use thiserror::Error;
use tracing::warn;

use super::lifecycle::LifecycleError;
use super::lifecycle::held::HeldReservations;
use super::store::mutation_error::JobMutationError;
use super::store::row_calls::{
    self, SchedulePage, artifact_tombstone_key, job_entry_deletes, preserve_artifact_tombstone,
    read_job_record, schedule_page, staging_row_deletes,
};
use super::store::store_call::RowBatch;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct JobPruneOutcome {
    pub pruned: usize,
    pub has_more: bool,
    pub next_due_after: Option<Duration>,
    /// Rows the pass deleted, also those of a job whose record stays for a later pass.
    pub deleted_rows: usize,
}

/// A prune step failed; the rows stay for the next pass.
#[derive(Debug, Error, PartialEq)]
#[error("{0}")]
pub struct PruneError(pub String);

impl From<IoError> for PruneError {
    fn from(error: IoError) -> Self {
        Self(error.to_string())
    }
}

impl From<JobMutationError> for PruneError {
    fn from(error: JobMutationError) -> Self {
        Self(error.to_string())
    }
}

/// The due jobs of one window, and the index row to continue after when the window was full.
#[derive(Debug, Default, PartialEq)]
pub struct DueJobs {
    pub jobs: Vec<(JobId, JobPayload)>,
    pub after: Option<Key>,
}

/// The due jobs of the next prune pass, for the payload handlers that may keep one for now.
#[derive(Debug, PartialEq)]
pub struct PruneDueOperation {
    now_ms: u64,
    page_size: usize,
    rows: Vec<(Key, Value)>,
    next_page: Option<Key>,
    due: Vec<(JobId, JobPayload)>,
    reading: Option<JobId>,
    last: Option<Key>,
}

type DueNext = Result<Next<DueJobs>, PruneError>;

impl Operation for PruneDueOperation {
    type Output = DueJobs;
    type Error = PruneError;

    fn first(&mut self) -> DueNext {
        Ok(Next::Call(self.page(self.last.clone())))
    }

    fn next(&mut self, result: IoResult) -> DueNext {
        if let Some(job_id) = self.reading.take() {
            let record = result.child::<Option<JobRecord>, JobMutationError>()??;
            if let Some(record) = record {
                self.due.push((job_id, record.payload));
            }
            return self.next_row();
        }
        let (mut rows, next) = result.child::<SchedulePage, JobMutationError>()??;
        rows.reverse();
        self.rows = rows;
        self.next_page = next;
        self.next_row()
    }
}

impl PruneDueOperation {
    /// Starts after the index row `after`, or at the first row.
    pub fn new(now_ms: u64, page_size: usize, after: Option<Key>) -> Self {
        Self {
            now_ms,
            page_size,
            rows: Vec::new(),
            next_page: None,
            due: Vec::new(),
            reading: None,
            last: after,
        }
    }

    fn done(&mut self, full: bool) -> DueNext {
        let jobs = std::mem::take(&mut self.due);
        let after = if full && !jobs.is_empty() {
            self.last.clone()
        } else {
            None
        };
        Ok(Next::Done(DueJobs { jobs, after }))
    }

    fn page(&self, after: Option<Key>) -> IoCall {
        IoCall::child(schedule_page(PRUNE_INDEX_PREFIX, after, self.page_size))
    }

    fn next_row(&mut self) -> DueNext {
        while let Some((key, _)) = self.rows.pop() {
            let Ok((expiry_ms, job_id)) = parse_schedule_key(key.as_ref()) else {
                continue;
            };
            if expiry_ms > self.now_ms {
                return self.done(false);
            }
            if self.due.len() >= self.page_size.saturating_mul(4) {
                return self.done(true);
            }
            self.last = Some(key);
            self.reading = Some(job_id);
            return Ok(Next::Call(IoCall::child(read_job_record(job_id))));
        }
        match self.next_page.take() {
            Some(next) => Ok(Next::Call(self.page(Some(next)))),
            None => self.done(false),
        }
    }
}

/// Deletes one bounded batch of expired jobs and their rows. Jobs in `kept` stay for now, as
/// does the fence state a queued cleanup still needs after the retention ended.
#[derive(Debug, PartialEq)]
pub struct PruneJobsOperation {
    now_ms: u64,
    page_size: usize,
    deletion_cap: usize,
    kept: BTreeSet<JobId>,
    checked: Option<BTreeSet<JobId>>,
    deletes: Vec<(KeySpace, Key)>,
    outcome: JobPruneOutcome,
    processed: usize,
    rows: Vec<(Key, Value)>,
    next_page: Option<Key>,
    step: PruneStep,
}

#[derive(Debug, PartialEq)]
enum PruneStep {
    /// A job whose reservation is not released yet stays, so its terminal settlement can finish.
    Held,
    Page,
    Record(Key),
    Cleanup(Box<JobRecord>),
    Entries(Box<JobRecord>),
    Staging(Box<JobRecord>),
    Tombstone(Box<JobRecord>),
    Artifact(Box<JobRecord>),
    Deletes,
}

type PruneNext = Result<Next<JobPruneOutcome>, PruneError>;

impl Operation for PruneJobsOperation {
    type Output = JobPruneOutcome;
    type Error = PruneError;

    /// An expired job never changes, and its keys are free only once it is gone.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> PruneNext {
        self.call(PruneStep::Held, IoCall::child(HeldReservations::all()))
    }

    fn next(&mut self, result: IoResult) -> PruneNext {
        match std::mem::replace(&mut self.step, PruneStep::Page) {
            PruneStep::Held => {
                let held = result.child::<Vec<JobReservationRecord>, LifecycleError>()?;
                let held = held.map_err(|error| PruneError(error.to_string()))?;
                self.kept
                    .extend(held.iter().map(|reservation| reservation.job_id));
                let after = self.next_page.take();
                self.page(after)
            }
            PruneStep::Page => {
                let (mut rows, next) = result.child::<SchedulePage, JobMutationError>()??;
                if rows.is_empty() {
                    return self.finish();
                }
                rows.reverse();
                self.rows = rows;
                self.next_page = next;
                self.next_row()
            }
            PruneStep::Record(key) => {
                let record = result.child::<Option<JobRecord>, JobMutationError>()??;
                self.record_read(key, record)
            }
            PruneStep::Cleanup(record) => {
                let cleanup = result.child::<Option<JobRecord>, JobMutationError>()??;
                if cleanup.is_some_and(|cleanup| !cleanup.state.is_terminal()) {
                    return self.next_row();
                }
                self.cleanup_clear(record)
            }
            PruneStep::Entries(record) => {
                let deletes = result.child::<(JobDeletes, bool), JobMutationError>()??;
                self.deletes_read(deletes, record, Self::entries_gone)
            }
            PruneStep::Staging(record) => {
                let deletes = result.child::<(JobDeletes, bool), JobMutationError>()??;
                self.deletes_read(deletes, record, Self::staging_gone)
            }
            PruneStep::Tombstone(record) => {
                result.child::<(), JobMutationError>()??;
                self.delete_artifact(record)
            }
            PruneStep::Artifact(record) => match result.blob()? {
                BlobEvent::HiddenDeleted => self.record_gone(record),
                BlobEvent::Error(error) => Err(PruneError(error.to_string())),
                other => Err(PruneError(format!(
                    "unexpected hidden artifact delete event: {}",
                    other.label()
                ))),
            },
            PruneStep::Deletes => {
                result.child::<(), JobMutationError>()??;
                Ok(Next::Done(std::mem::take(&mut self.outcome)))
            }
        }
    }
}

impl PruneJobsOperation {
    pub fn new(now_ms: u64, page_size: usize, kept: BTreeSet<JobId>) -> Self {
        Self {
            now_ms,
            page_size,
            deletion_cap: page_size.saturating_mul(4),
            kept,
            checked: None,
            deletes: Vec::new(),
            outcome: JobPruneOutcome::default(),
            processed: 0,
            rows: Vec::new(),
            next_page: None,
            step: PruneStep::Held,
        }
    }

    /// Limits the pass to the jobs a due window checked, read after the index row `after`; the
    /// first other job ends the pass.
    pub fn within(mut self, checked: BTreeSet<JobId>, after: Option<Key>) -> Self {
        self.checked = Some(checked);
        self.next_page = after;
        self
    }

    fn call(&mut self, step: PruneStep, call: IoCall) -> PruneNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn page(&mut self, after: Option<Key>) -> PruneNext {
        let page = schedule_page(PRUNE_INDEX_PREFIX, after, self.page_size);
        self.call(PruneStep::Page, IoCall::child(page))
    }

    fn remaining(&self) -> usize {
        self.deletion_cap.saturating_sub(self.deletes.len()).max(1)
    }

    fn finish(&mut self) -> PruneNext {
        let deletes = std::mem::take(&mut self.deletes);
        self.outcome.deleted_rows = deletes.len();
        self.call(PruneStep::Deletes, IoCall::child(RowBatch::delete(deletes)))
    }

    fn more_left(&mut self) -> PruneNext {
        self.outcome.has_more = true;
        self.finish()
    }

    fn next_row(&mut self) -> PruneNext {
        while let Some((key, _)) = self.rows.pop() {
            if self.deletes.len() >= self.deletion_cap {
                return self.more_left();
            }
            let (expiry_ms, job_id) = match parse_schedule_key(key.as_ref()) {
                Ok(parsed) => parsed,
                Err(error) => {
                    warn!(error = %error, "Deleting malformed job prune index row");
                    self.deletes.push((SCHEDULE_INDEX_KEYSPACE, key));
                    continue;
                }
            };
            if expiry_ms > self.now_ms {
                let after = expiry_ms.saturating_sub(self.now_ms);
                self.outcome.next_due_after = Some(Duration::from_millis(after));
                return self.finish();
            }
            let read = IoCall::child(read_job_record(job_id));
            return self.call(PruneStep::Record(key), read);
        }
        match self.next_page.take() {
            Some(next) => self.page(Some(next)),
            None => self.finish(),
        }
    }

    fn counted(&mut self) -> PruneNext {
        self.outcome.pruned = self.outcome.pruned.saturating_add(1);
        self.processed = self.processed.saturating_add(1);
        if self.processed >= self.deletion_cap {
            return self.more_left();
        }
        self.next_row()
    }

    fn record_read(&mut self, key: Key, record: Option<JobRecord>) -> PruneNext {
        let Some(record) = record else {
            let job_id = parse_schedule_key(key.as_ref())
                .map(|(_, job_id)| job_id)
                .map_err(|error| PruneError(error.to_string()))?;
            self.deletes.push((SCHEDULE_INDEX_KEYSPACE, key));
            self.deletes
                .push((ARTIFACT_TOMBSTONE_KEYSPACE, artifact_tombstone_key(job_id)));
            return self.counted();
        };
        if let Some(checked) = &self.checked
            && !checked.contains(&record.job_id)
        {
            return self.more_left();
        }
        if !matches!(&record.payload, JobPayload::Execution(_)) {
            return self.cleanup_clear(Box::new(record));
        }
        let cleanup = read_job_record(cleanup_job_id(record.job_id));
        self.call(PruneStep::Cleanup(Box::new(record)), IoCall::child(cleanup))
    }

    /// No cleanup holds the job back any more, so only a payload handler still can.
    fn cleanup_clear(&mut self, record: Box<JobRecord>) -> PruneNext {
        if self.kept.contains(&record.job_id) {
            return self.next_row();
        }
        let entries = job_entry_deletes(record.job_id, self.remaining());
        self.call(PruneStep::Entries(record), IoCall::child(entries))
    }

    /// A staging job's rows go before its record, so a cleanup the job could not finish is
    /// still completed here.
    fn entries_gone(&mut self, record: Box<JobRecord>) -> PruneNext {
        let staging = staging_row_deletes(record.job_id, self.remaining());
        self.call(PruneStep::Staging(record), IoCall::child(staging))
    }

    fn staging_gone(&mut self, record: Box<JobRecord>) -> PruneNext {
        if let Some(JobResultPayload::ExportRoCrate(result)) = &record.result
            && let Some(artifact) = &result.artifact
        {
            let expires_at_ms = artifact.expires_at_ms.saturating_add(record.retention_ms);
            let keep = preserve_artifact_tombstone(record.job_id, record.created_by, expires_at_ms);
            return self.call(PruneStep::Tombstone(record), IoCall::child(keep));
        }
        self.delete_artifact(record)
    }

    fn delete_artifact(&mut self, record: Box<JobRecord>) -> PruneNext {
        let Some(key) = artifact_key(&record)? else {
            return self.record_gone(record);
        };
        let delete = Effect::blob(BlobEffect::DeleteHidden { key });
        self.call(
            PruneStep::Artifact(record),
            IoCall::Effect(Box::new(delete)),
        )
    }

    fn record_gone(&mut self, record: Box<JobRecord>) -> PruneNext {
        self.deletes.extend(prune_delete_entries(&record));
        self.counted()
    }

    fn deletes_read(
        &mut self,
        (deletes, more): (JobDeletes, bool),
        record: Box<JobRecord>,
        then: fn(&mut Self, Box<JobRecord>) -> PruneNext,
    ) -> PruneNext {
        self.deletes.extend(deletes);
        if more {
            return self.more_left();
        }
        then(self, record)
    }
}

/// Moves the prune timer up to the earliest `prune/` entry. An unreadable index leaves the timer
/// as it is, and the timer call itself is best effort.
#[derive(Debug, PartialEq)]
pub struct PruneTimerOperation {
    now_ms: u64,
}

impl Operation for PruneTimerOperation {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let first = row_calls::first_schedule_entry(PRUNE_INDEX_PREFIX);
        Ok(Next::Call(IoCall::child(first)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        let expiry_ms = match result.child::<Option<(u64, JobId)>, JobMutationError>()? {
            Ok(Some((expiry_ms, _))) => expiry_ms,
            Ok(None) => return Ok(Next::Done(())),
            Err(error) => {
                warn!(error = %error, "Failed to scan job prune index");
                return Ok(Next::Done(()));
            }
        };
        let timer = Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::PruneJobs,
            after: Duration::from_millis(expiry_ms.saturating_sub(self.now_ms)),
        });
        Ok(Next::Then {
            output: (),
            calls: vec![IoCall::Effect(Box::new(timer))],
        })
    }
}

impl PruneTimerOperation {
    pub fn new(now_ms: u64) -> Self {
        Self { now_ms }
    }
}

/// The hidden blob of an export job's artifact, if it has one.
fn artifact_key(record: &JobRecord) -> Result<Option<HiddenBlobKey>, PruneError> {
    let Some(JobResultPayload::ExportRoCrate(result)) = &record.result else {
        return Ok(None);
    };
    let Some(artifact) = &result.artifact else {
        return Ok(None);
    };
    HiddenBlobKey::try_from(&artifact.location)
        .map(Some)
        .map_err(|error| PruneError(error.to_string()))
}

#[cfg(test)]
#[path = "prune_tests.rs"]
pub(crate) mod tests;
