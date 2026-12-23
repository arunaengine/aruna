//! Scans the job schedule index, claims due jobs per class budget and rearms the drain timer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::SCHEDULE_INDEX_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::identity::{
    DUE_INDEX_PREFIX, EXTERNAL_DUE_PREFIX, JobExecutionClass, JobId, LEASE_INDEX_PREFIX,
};
use aruna_core::structs::execution::job::local::{
    JobError, JobRecord, lease_index_key, parse_schedule_key,
};
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{Key, Value};
use thiserror::Error;
use tracing::warn;

use super::store::job_calls::{ClaimOutcome, RequeueOutcome, claim_job, requeue_job};
use super::store::mutation_error::JobMutationError;
use super::store::row_calls::{SchedulePage, first_schedule_entry, read_job_record, schedule_page};
use super::store::store_call::RowBatch;
use super::{DRAIN_BATCH_SIZE, JOB_RECONCILE_REARM};

/// The due queue of each class. Each is scanned only while its class has a free slot, so a pass
/// never steps over jobs it cannot start.
const DUE_QUEUES: [(JobExecutionClass, &[u8]); 2] = [
    (JobExecutionClass::InProcess, DUE_INDEX_PREFIX),
    (JobExecutionClass::ExternalAttempt, EXTERNAL_DUE_PREFIX),
];

/// Per-class claim budget. A job of a saturated class stays queued rather than being claimed
/// and released again.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct JobClassBudget {
    pub in_process: usize,
    pub external: usize,
}

impl JobClassBudget {
    fn remaining(&self, class: JobExecutionClass) -> usize {
        match class {
            JobExecutionClass::InProcess => self.in_process,
            JobExecutionClass::ExternalAttempt => self.external,
        }
    }

    fn take(&mut self, class: JobExecutionClass) {
        match class {
            JobExecutionClass::InProcess => self.in_process = self.in_process.saturating_sub(1),
            JobExecutionClass::ExternalAttempt => self.external = self.external.saturating_sub(1),
        }
    }
}

/// What one drain pass did.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct JobDrainResult {
    pub claimed: Vec<JobRecord>,
    pub terminal: Vec<JobRecord>,
    pub cancelled_fresh: usize,
    pub swept: usize,
    /// Expired external attempts left to reconcile instead of a requeue.
    pub reconciled: usize,
    /// The records of those attempts, which the node reconciles. A node without an executor
    /// must not charge the attempt: it cannot even observe the container.
    pub lost_attempts: Vec<JobRecord>,
    pub next_due_after: Option<Duration>,
    /// A per-job error stopped the batch early; the caller should re-drive after a
    /// backoff. Set so `claimed` is never discarded by a later failure.
    pub retry_after_error: bool,
    /// A due job was left for a later pass because its execution class has no free
    /// slot. Re-arming at zero would busy-loop until a slot opens.
    pub deferred_saturated: bool,
}

/// The first due page could not be read, so nothing was handed off yet.
#[derive(Debug, Error, PartialEq)]
#[error("{0}")]
pub struct DrainError(pub String);

impl From<IoError> for DrainError {
    fn from(error: IoError) -> Self {
        Self(error.to_string())
    }
}

/// Claims due jobs within each class's budget and re-queues expired leases. Only records owned
/// by `owner_node_id` are claimed: a JobId executes on its immutable owner. A job whose class is
/// saturated is skipped without a write, since claiming it would only release it again.
#[derive(Clone, Debug, PartialEq)]
pub struct DrainJobsOperation {
    owner_node_id: NodeId,
    budget: JobClassBudget,
    now_ms: u64,
    result: JobDrainResult,
    step: DrainStep,
    /// The queue the pass scans now, by its place in `DUE_QUEUES`.
    queue: usize,
    /// Rows of the current page still to judge, the next one last.
    rows: Vec<(Key, Value)>,
    next_page: Option<Key>,
    /// Expired leases of the current page still to requeue, the next one last.
    expired: Vec<(u64, JobId)>,
    expired_count: usize,
    reconciled_before: usize,
    lease_pages: u8,
}

#[derive(Clone, Debug, PartialEq)]
enum DrainStep {
    DuePage,
    DueDrop(&'static str),
    DueRecord {
        key: Key,
        job_id: JobId,
    },
    DueClaim {
        key: Key,
        job_id: JobId,
    },
    LeasePage,
    LeaseDrop,
    Requeue {
        ts: u64,
        job_id: JobId,
    },
    LeaseOrphan,
    /// The first row of a due queue, with the wait of the queues before it.
    DueHead(usize, Option<Duration>),
    LeaseHead(Option<Duration>),
}

type DrainNext = Result<Next<JobDrainResult>, DrainError>;

impl Operation for DrainJobsOperation {
    type Output = JobDrainResult;
    type Error = DrainError;

    /// A schedule row goes only when its job is gone or foreign, and both are final.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> DrainNext {
        self.next_queue()
    }

    fn next(&mut self, result: IoResult) -> DrainNext {
        match std::mem::replace(&mut self.step, DrainStep::DuePage) {
            DrainStep::DuePage => {
                let page = result.child::<SchedulePage, JobMutationError>()?;
                self.due_paged(page)
            }
            DrainStep::DueDrop(failure) => match result.child::<(), JobMutationError>()? {
                Ok(()) => self.next_due(),
                Err(error) => self.stop(failure, error),
            },
            DrainStep::DueRecord { key, job_id } => {
                match result.child::<Option<JobRecord>, JobMutationError>()? {
                    Ok(Some(record)) => self.due_record(key, job_id, record),
                    // Orphaned index row (record gone or quarantined): drop it so it cannot
                    // pin the drain timer at zero forever.
                    Ok(None) => self.drop_due(key, "Failed to drop orphaned job due index row"),
                    Err(error) => {
                        warn!(job_id = %job_id, error = %error, "Failed to read due job");
                        self.result.retry_after_error = true;
                        self.read_heads()
                    }
                }
            }
            DrainStep::DueClaim { key, job_id } => {
                let outcome = result.child::<ClaimOutcome, JobMutationError>()?;
                self.claimed(key, job_id, outcome)
            }
            DrainStep::LeasePage => match result.child::<SchedulePage, JobMutationError>()? {
                Ok((mut rows, next)) => {
                    rows.reverse();
                    self.rows = rows;
                    self.next_page = next;
                    self.scan_leases()
                }
                Err(error) => self.stop("Failed to scan expired job leases", error),
            },
            DrainStep::LeaseDrop => match result.child::<(), JobMutationError>()? {
                Ok(()) => self.scan_leases(),
                Err(error) => self.stop("Failed to scan expired job leases", error),
            },
            DrainStep::Requeue { ts, job_id } => {
                let outcome = result.child::<RequeueOutcome, JobMutationError>()?;
                self.requeued(ts, job_id, outcome)
            }
            DrainStep::LeaseOrphan => match result.child::<(), JobMutationError>()? {
                Ok(()) => self.next_requeue(),
                Err(error) => self.stop("Failed to drop orphaned job lease index row", error),
            },
            DrainStep::DueHead(queue, before) => match schedule_head(result)? {
                Ok(head) => {
                    let wait = head.map(|(ts, _)| delay(ts, self.now_ms));
                    let saturated = (DUE_QUEUES.get(queue))
                        .is_some_and(|(class, _)| self.budget.remaining(*class) == 0);
                    self.result.deferred_saturated |= saturated && wait == Some(Duration::ZERO);
                    self.due_head(queue + 1, min_delay(before, wait))
                }
                Err(error) => self.heads_failed(error),
            },
            DrainStep::LeaseHead(due) => match schedule_head(result)? {
                Ok(head) => {
                    let lease = head.map(|(ts, _)| lease_delay(ts, self.now_ms));
                    Self::finish(self.take_result(), min_delay(due, lease))
                }
                Err(error) => self.heads_failed(error),
            },
        }
    }
}

impl DrainJobsOperation {
    pub fn new(owner_node_id: NodeId, budget: JobClassBudget, now_ms: u64) -> Self {
        Self {
            owner_node_id,
            budget,
            now_ms,
            result: JobDrainResult::default(),
            step: DrainStep::DuePage,
            queue: 0,
            rows: Vec::new(),
            next_page: None,
            expired: Vec::new(),
            expired_count: 0,
            reconciled_before: 0,
            lease_pages: 0,
        }
    }

    fn call(&mut self, step: DrainStep, call: IoCall) -> DrainNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    /// Stops the batch for a later retry; what was claimed is still handed off.
    fn stop(&mut self, message: &str, error: impl std::fmt::Display) -> DrainNext {
        warn!(error = %error, "{message}");
        self.result.retry_after_error = true;
        self.read_heads()
    }

    /// Scans the queue the pass is at, or the next one whose class has a free slot, and sweeps
    /// the leases after the last.
    fn next_queue(&mut self) -> DrainNext {
        self.rows.clear();
        self.next_page = None;
        while let Some((class, prefix)) = DUE_QUEUES.get(self.queue) {
            if self.budget.remaining(*class) > 0 {
                return self.due_page(prefix, None);
            }
            self.queue += 1;
        }
        self.lease_page(None)
    }

    /// Leaves the queue the pass is at, which holds nothing more to claim.
    fn leave_queue(&mut self) -> DrainNext {
        self.queue += 1;
        self.next_queue()
    }

    fn due_page(&mut self, prefix: &[u8], after: Option<Key>) -> DrainNext {
        let page = schedule_page(prefix, after, DRAIN_BATCH_SIZE);
        self.call(DrainStep::DuePage, IoCall::child(page))
    }

    fn due_paged(&mut self, page: Result<SchedulePage, JobMutationError>) -> DrainNext {
        let (mut rows, next) = match page {
            Ok(page) => page,
            // Nothing to hand off yet, so a plain failure is enough.
            Err(error) if self.result.claimed.is_empty() => {
                return Err(DrainError(error.to_string()));
            }
            Err(error) => return self.stop("Failed to page due jobs", error),
        };
        if rows.is_empty() {
            return self.leave_queue();
        }
        rows.reverse();
        self.rows = rows;
        self.next_page = next;
        self.next_due()
    }

    fn drop_due(&mut self, key: Key, failure: &'static str) -> DrainNext {
        self.call(DrainStep::DueDrop(failure), drop_row(key))
    }

    fn next_due(&mut self) -> DrainNext {
        if let Some((key, _)) = self.rows.pop() {
            let (ts, job_id) = match parse_schedule_key(key.as_ref()) {
                Ok(parsed) => parsed,
                Err(error) => {
                    warn!(error = %error, "Deleting malformed job due index row");
                    return self.drop_due(key, "Failed to drop malformed job due index row");
                }
            };
            // The index is timestamp-ordered, so the first future row ends the scan.
            if ts > self.now_ms {
                return self.leave_queue();
            }
            let read = IoCall::child(read_job_record(job_id));
            return self.call(DrainStep::DueRecord { key, job_id }, read);
        }
        match (self.next_page.take(), DUE_QUEUES.get(self.queue)) {
            (Some(next), Some((_, prefix))) => self.due_page(prefix, Some(next)),
            _ => self.leave_queue(),
        }
    }

    fn due_record(&mut self, key: Key, job_id: JobId, record: JobRecord) -> DrainNext {
        // A foreign-owned due row is an index inconsistency: only the immutable owner may
        // run the job, so drop it rather than claim it or pin the timer.
        if record.owner_node_id != self.owner_node_id {
            let owner = record.owner_node_id;
            warn!(job_id = %job_id, owner = %owner, "Dropping due row for a foreign-owned job");
            return self.drop_due(key, "Failed to drop foreign-owned job due row");
        }
        if self.budget.remaining(record.execution_class) == 0 {
            self.result.deferred_saturated = true;
            return self.next_due();
        }
        let claim = claim_job(job_id, self.owner_node_id, self.now_ms);
        self.call(DrainStep::DueClaim { key, job_id }, IoCall::child(claim))
    }

    fn claimed(
        &mut self,
        key: Key,
        job_id: JobId,
        outcome: Result<ClaimOutcome, JobMutationError>,
    ) -> DrainNext {
        match outcome {
            Ok(ClaimOutcome::Claimed(record)) => {
                self.budget.take(record.execution_class);
                self.result.claimed.push(record);
                match DUE_QUEUES.get(self.queue) {
                    Some((class, _)) if self.budget.remaining(*class) > 0 => self.next_due(),
                    _ => self.leave_queue(),
                }
            }
            Ok(ClaimOutcome::CancelledFresh(record)) => {
                self.result.cancelled_fresh = self.result.cancelled_fresh.saturating_add(1);
                self.result.terminal.push(record);
                self.next_due()
            }
            Ok(ClaimOutcome::NotEligible) => self.next_due(),
            Err(JobMutationError::NotFound) => {
                self.drop_due(key, "Failed to drop orphaned job due index row")
            }
            // Never discard jobs already claimed in this batch: stop here, hand them off,
            // and let the caller re-drive the remainder after a backoff.
            Err(error) => {
                warn!(job_id = %job_id, error = %error, "Failed to claim due job");
                self.result.retry_after_error = true;
                self.read_heads()
            }
        }
    }

    fn lease_page(&mut self, after: Option<Key>) -> DrainNext {
        self.lease_pages += 1;
        let page = schedule_page(LEASE_INDEX_PREFIX, after, DRAIN_BATCH_SIZE);
        self.call(DrainStep::LeasePage, IoCall::child(page))
    }

    fn scan_leases(&mut self) -> DrainNext {
        while let Some((key, _)) = self.rows.pop() {
            match parse_schedule_key(key.as_ref()) {
                Ok((ts, job_id)) if ts <= self.now_ms => self.expired.push((ts, job_id)),
                Ok(_) => {
                    self.rows.clear();
                    break;
                }
                Err(error) => {
                    warn!(error = %error, "Deleting malformed job schedule index row during scan");
                    return self.call(DrainStep::LeaseDrop, drop_row(key));
                }
            }
        }
        self.expired_count = self.expired.len();
        self.reconciled_before = self.result.reconciled;
        self.expired.reverse();
        self.next_requeue()
    }

    fn next_requeue(&mut self) -> DrainNext {
        let Some((ts, job_id)) = self.expired.pop() else {
            return self.lease_round_done();
        };
        let error = JobError::retryable("lease expired");
        let requeue = requeue_job(job_id, None, self.now_ms, Some(self.now_ms), Some(error));
        self.call(DrainStep::Requeue { ts, job_id }, IoCall::child(requeue))
    }

    /// Only a full page of reconciled attempts hides later rows, so only then look further.
    fn lease_round_done(&mut self) -> DrainNext {
        let reconciled = self
            .result
            .reconciled
            .saturating_sub(self.reconciled_before);
        let full = self.expired_count == DRAIN_BATCH_SIZE && reconciled == self.expired_count;
        match self.next_page.take() {
            Some(next) if full && self.lease_pages < 2 => self.lease_page(Some(next)),
            _ => self.read_heads(),
        }
    }

    fn requeued(
        &mut self,
        ts: u64,
        job_id: JobId,
        outcome: Result<RequeueOutcome, JobMutationError>,
    ) -> DrainNext {
        match outcome {
            Ok(RequeueOutcome::NeedsReconcile(record)) => {
                self.result.lost_attempts.push(record);
                self.result.reconciled = self.result.reconciled.saturating_add(1);
            }
            Ok(RequeueOutcome::Exhausted(record)) => {
                self.result.swept = self.result.swept.saturating_add(1);
                self.result.terminal.push(record);
            }
            Ok(_) => self.result.swept = self.result.swept.saturating_add(1),
            Err(JobMutationError::NotFound) => {
                let orphan = drop_row(lease_index_key(ts, job_id));
                return self.call(DrainStep::LeaseOrphan, orphan);
            }
            Err(error) => {
                warn!(job_id = %job_id, error = %error, "Failed to requeue expired lease");
                self.result.retry_after_error = true;
                return self.read_heads();
            }
        }
        self.next_requeue()
    }

    fn read_heads(&mut self) -> DrainNext {
        self.due_head(0, None)
    }

    /// Reads the first row of a due queue, and after the last queue the first lease.
    fn due_head(&mut self, queue: usize, before: Option<Duration>) -> DrainNext {
        let (step, prefix) = match DUE_QUEUES.get(queue) {
            Some((_, prefix)) => (DrainStep::DueHead(queue, before), *prefix),
            None => (DrainStep::LeaseHead(before), LEASE_INDEX_PREFIX),
        };
        self.call(step, IoCall::child(first_schedule_entry(prefix)))
    }

    fn finish(mut self_result: JobDrainResult, next: Option<Duration>) -> DrainNext {
        self_result.next_due_after = next;
        Ok(Next::Done(self_result))
    }

    fn take_result(&mut self) -> JobDrainResult {
        std::mem::take(&mut self.result)
    }

    fn heads_failed(&mut self, error: JobMutationError) -> DrainNext {
        warn!(error = %error, "Failed to compute next job drain timer");
        self.result.retry_after_error = true;
        Ok(Next::Done(self.take_result()))
    }
}

/// Moves the drain timer up to the earliest due or lease head; never later.
#[derive(Debug, PartialEq)]
pub struct DrainTimerOperation {
    now_ms: u64,
    /// The queue whose first row is read now, by its place in `DUE_QUEUES`, then the leases.
    queue: usize,
    due: Option<Duration>,
}

impl Operation for DrainTimerOperation {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let prefix = (DUE_QUEUES.get(self.queue)).map_or(LEASE_INDEX_PREFIX, |(_, prefix)| *prefix);
        Ok(Next::Call(IoCall::child(first_schedule_entry(prefix))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        let head = match schedule_head(result)? {
            Ok(head) => head,
            Err(error) => {
                warn!(error = %error, "Failed to scan job schedule index");
                return Ok(Next::Done(()));
            }
        };
        if self.queue < DUE_QUEUES.len() {
            self.queue += 1;
            self.due = min_delay(self.due, head.map(|(ts, _)| delay(ts, self.now_ms)));
            return self.first();
        }
        let lease = head.map(|(ts, _)| lease_delay(ts, self.now_ms));
        let Some(after) = min_delay(self.due, lease) else {
            return Ok(Next::Done(()));
        };
        let timer = Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::DrainJobQueue,
            after,
        });
        Ok(Next::Then {
            output: (),
            calls: vec![IoCall::Effect(Box::new(timer))],
        })
    }
}

impl DrainTimerOperation {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms,
            queue: 0,
            due: None,
        }
    }
}

type ScheduleHead = Result<Option<(u64, JobId)>, JobMutationError>;

fn drop_row(key: Key) -> IoCall {
    let row = (SCHEDULE_INDEX_KEYSPACE, key);
    IoCall::child(RowBatch::delete(vec![row]))
}

fn delay(ts: u64, now_ms: u64) -> Duration {
    Duration::from_millis(ts.saturating_sub(now_ms))
}

/// A reconciled attempt keeps its expired lease row, which would pin the lease head at zero;
/// floor only an already-due head, a future one fires on time.
fn lease_delay(ts: u64, now_ms: u64) -> Duration {
    let raw = delay(ts, now_ms);
    if raw.is_zero() {
        JOB_RECONCILE_REARM
    } else {
        raw
    }
}

fn min_delay(due: Option<Duration>, lease: Option<Duration>) -> Option<Duration> {
    match (due, lease) {
        (Some(due), Some(lease)) => Some(due.min(lease)),
        (due, None) => due,
        (None, lease) => lease,
    }
}

fn schedule_head(result: IoResult) -> Result<ScheduleHead, IoError> {
    result.child::<Option<(u64, JobId)>, JobMutationError>()
}

#[cfg(test)]
#[path = "drain_tests.rs"]
mod tests;
