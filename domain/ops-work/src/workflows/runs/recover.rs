//! Ends an attempt whose coordinator broke off, so the next attempt replays its log or the run
//! becomes unknown, and finds the runs a stop left without their job or inside a cancel.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::id::NodeId;
use aruna_core::jobs::JobRunOutcome;
use aruna_core::keyspaces::{RUN_LOG_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::JobError;
use aruna_core::structs::execution::workflow_run::{RunState, WorkflowRunRecord, work_key};
use aruna_core::types::Key;
use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect};
use ulid::Ulid;

use super::run::{ended_outcome, session_name, wake_call, workflow_answer};
use super::tasks::decode_work;
use super::{RunChange, changed, start_call};
use crate::workflows::CatalogError;

/// What an interrupted attempt leaves behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interrupted {
    /// Another attempt runs the run again.
    Retry,
    /// As `Retry`, after an attempt that finished work no earlier one did.
    Progressed,
    /// Attempts are exhausted without a terminal verdict; the run stays `unknown`.
    Exhausted,
    /// The run ended in this state.
    Ended(RunState),
}

/// The state an interrupted attempt leaves: queued again while attempts remain, unknown without
/// a verdict on the last one. A run being cancelled ends as cancelled either way.
pub fn interrupted_state(record: &WorkflowRunRecord, final_attempt: bool) -> RunState {
    match (record.state, final_attempt) {
        (RunState::Cancelling, _) => RunState::Cancelled,
        (_, true) => RunState::Unknown,
        (_, false) => RunState::Queued,
    }
}

/// Maps the result of [`InterruptRunOperation`] to its job outcome.
pub fn interrupt_outcome(
    run_id: Ulid,
    result: Result<Interrupted, CatalogError>,
    reason: String,
) -> JobRunOutcome {
    match result {
        Ok(Interrupted::Retry | Interrupted::Progressed) => {
            JobRunOutcome::Failed(JobError::retryable(reason))
        }
        Ok(Interrupted::Exhausted) => JobRunOutcome::Undecided(JobError::retryable(reason)),
        Ok(Interrupted::Ended(state)) => ended_outcome(run_id, state, Some(reason)),
        Err(error) => JobRunOutcome::Failed(JobError::retryable(error.to_string())),
    }
}

#[derive(Debug, PartialEq)]
enum RecoverStep {
    Read,
    Work(Box<WorkflowRunRecord>),
    Change,
    Close(Interrupted),
}

/// Records an attempt whose coordinator ended without a result, and closes what is left of its
/// session. Children keep running: a later attempt finds them by their keys.
#[derive(Debug, PartialEq)]
pub struct InterruptRunOperation {
    run_id: Ulid,
    final_attempt: bool,
    reason: String,
    /// The finished work the attempt found when it began; `None` when it never began.
    begun: Option<u64>,
    /// The number of the attempt; one that a later attempt replaced changes nothing.
    attempt: Option<u32>,
    progressed: bool,
    step: RecoverStep,
}

impl InterruptRunOperation {
    pub fn new(run_id: Ulid, final_attempt: bool, reason: impl Into<String>) -> Self {
        Self {
            run_id,
            final_attempt,
            reason: reason.into(),
            begun: None,
            attempt: None,
            progressed: false,
            step: RecoverStep::Read,
        }
    }

    /// Lets an attempt that began with `begun` go on past the last one when it finished more work.
    pub fn since(mut self, begun: Option<&WorkflowRunRecord>) -> Self {
        self.begun = begun.map(finished_work);
        self.attempt = begun.map(|begun| begun.attempts);
        self
    }

    fn settle(
        &mut self,
        record: &WorkflowRunRecord,
        repeated: u64,
    ) -> Result<Next<Interrupted>, CatalogError> {
        let old = self.begun.map(|begun| begun + repeated);
        self.progressed = old.is_some_and(|old| finished_work(record) > old);
        let last = self.final_attempt && !self.progressed;
        let state = interrupted_state(record, last);
        let error = match state {
            RunState::Unknown => Some(format!(
                "the coordinator ended without a result: {}",
                self.reason
            )),
            _ => None,
        };
        self.step = RecoverStep::Change;
        Ok(Next::Call(start_call(
            self.run_id,
            self.attempt,
            vec![RunChange::State { state, error }],
        )))
    }
}

impl Operation for InterruptRunOperation {
    type Output = Interrupted;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<Interrupted>, CatalogError> {
        self.step = RecoverStep::Read;
        Ok(Next::Call(super::read_run(self.run_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Interrupted>, CatalogError> {
        match std::mem::replace(&mut self.step, RecoverStep::Change) {
            RecoverStep::Read => {
                let record = super::run_answer(result)?.ok_or(CatalogError::NotFound)?;
                if self
                    .attempt
                    .is_some_and(|attempt| attempt < record.attempts)
                {
                    return Ok(Next::Done(Interrupted::Retry));
                }
                if record.state.is_terminal() {
                    self.step = RecoverStep::Close(Interrupted::Ended(record.state));
                    return Ok(Next::Call(close(&record)));
                }
                if record.attempts > 1 && self.begun.is_some() {
                    self.step = RecoverStep::Work(Box::new(record));
                    return Ok(Next::Call(IoCall::Read(vec![(
                        RUN_LOG_KEYSPACE,
                        work_key(self.run_id),
                    )])));
                }
                self.settle(&record, 0)
            }
            RecoverStep::Work(record) => {
                // A further start repeats what earlier ones finished, by their jobs or the cache.
                let taken = result.value()?.and_then(|bytes| decode_work(&bytes));
                let cached: u64 = record.steps.iter().map(|step| step.cached).sum();
                self.settle(&record, taken.unwrap_or(0) + cached)
            }
            RecoverStep::Change => {
                let record = changed(result)?;
                let outcome = match record.state {
                    state if state.is_terminal() => Interrupted::Ended(state),
                    RunState::Unknown => Interrupted::Exhausted,
                    _ if self.progressed => Interrupted::Progressed,
                    _ => Interrupted::Retry,
                };
                self.step = RecoverStep::Close(outcome);
                Ok(Next::Call(close(&record)))
            }
            // The run's state is settled before this step. A failed close only means this node
            // holds no such session or runs no coordinator, so every close result ends it.
            RecoverStep::Close(outcome) => match workflow_answer(result)? {
                WorkflowAnswer::Closed(_) => Ok(Next::Then {
                    output: outcome,
                    calls: vec![wake_call(self.run_id)],
                }),
                _ => Err(crate::workflows::unexpected("WorkflowAnswer::Closed")),
            },
        }
    }
}

/// The tasks that succeeded and the outputs delivered so far. Log lines do not count: a restarted
/// coordinator writes them again, also when it gets no further.
fn finished_work(run: &WorkflowRunRecord) -> u64 {
    let tasks: u64 = run.steps.iter().map(|step| step.succeeded).sum();
    tasks + run.outputs.len() as u64
}

/// Rows one page of [`UnattachedRunsOperation`] reads.
const RUN_PAGE: usize = 256;

/// One page of runs admitted here before `before_ms` that a stop left without a job, automation
/// runs aside, or inside the cancel of the job named with them, and the next page's cursor.
#[derive(Debug, PartialEq)]
pub struct UnattachedRunsOperation {
    local: NodeId,
    before_ms: u64,
    after: Option<Key>,
}

impl UnattachedRunsOperation {
    pub fn new(local: NodeId, before_ms: u64, after: Option<Key>) -> Self {
        Self {
            local,
            before_ms,
            after,
        }
    }
}

impl Operation for UnattachedRunsOperation {
    type Output = (Vec<(Ulid, Option<JobId>)>, Option<Key>);
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        Ok(Next::Call(IoCall::Page {
            space: WORKFLOW_RUN_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.after.take(),
            limit: RUN_PAGE,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        let (rows, next) = result.page()?;
        let runs = (rows.iter())
            .filter_map(|(_, value)| WorkflowRunRecord::from_bytes(value).ok())
            .filter(|run| {
                let stopped = match run.parent_job_id {
                    None => !run.state.is_terminal() && run.automation.is_none(),
                    Some(_) => run.state == RunState::Cancelling,
                };
                stopped && run.node_id == self.local && run.created_at_ms < self.before_ms
            })
            .map(|run| (run.run_id, run.parent_job_id))
            .collect();
        Ok(Next::Done((runs, next)))
    }
}

fn close(run: &WorkflowRunRecord) -> IoCall {
    let effect = WorkflowEffect::Close {
        session: session_name(run),
    };
    IoCall::Effect(Box::new(Effect::Workflow(Box::new(effect))))
}
