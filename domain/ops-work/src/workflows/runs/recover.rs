//! Ends an attempt whose coordinator broke off: the run waits for the next attempt, which replays
//! its stored log and adopts its keyed children, or becomes unknown once attempts are exhausted.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::jobs::JobRunOutcome;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::local::JobError;
use aruna_core::structs::execution::workflow_run::{RunState, WorkflowRunRecord};
use aruna_core::workflow::WorkflowEffect;
use ulid::Ulid;

use super::run::{ended_outcome, session_name, wake_call};
use super::{RunChange, change_call, changed};
use crate::workflows::CatalogError;

/// What an interrupted attempt leaves behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interrupted {
    /// Another attempt runs the run again.
    Retry,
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
        Ok(Interrupted::Retry) => JobRunOutcome::Failed(JobError::retryable(reason)),
        Ok(Interrupted::Exhausted) => JobRunOutcome::Undecided(JobError::retryable(reason)),
        Ok(Interrupted::Ended(state)) => ended_outcome(run_id, state, Some(reason)),
        Err(error) => JobRunOutcome::Failed(JobError::retryable(error.to_string())),
    }
}

#[derive(Debug, PartialEq)]
enum RecoverStep {
    Read,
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
    step: RecoverStep,
}

impl InterruptRunOperation {
    pub fn new(run_id: Ulid, final_attempt: bool, reason: impl Into<String>) -> Self {
        Self {
            run_id,
            final_attempt,
            reason: reason.into(),
            step: RecoverStep::Read,
        }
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
                if record.state.is_terminal() {
                    self.step = RecoverStep::Close(Interrupted::Ended(record.state));
                    return Ok(Next::Call(close(self.run_id)));
                }
                let state = interrupted_state(&record, self.final_attempt);
                let error = match state {
                    RunState::Unknown => Some(format!(
                        "the coordinator ended without a result: {}",
                        self.reason
                    )),
                    _ => None,
                };
                Ok(Next::Call(change_call(
                    self.run_id,
                    vec![RunChange::State { state, error }],
                )))
            }
            RecoverStep::Change => {
                let record = changed(result)?;
                let outcome = match record.state {
                    state if state.is_terminal() => Interrupted::Ended(state),
                    RunState::Unknown => Interrupted::Exhausted,
                    _ => Interrupted::Retry,
                };
                self.step = RecoverStep::Close(outcome);
                Ok(Next::Call(close(self.run_id)))
            }
            // The session may be gone with its coordinator; either answer ends it here.
            RecoverStep::Close(outcome) => {
                let _ = result.event()?;
                Ok(Next::Then {
                    output: outcome,
                    calls: vec![wake_call(self.run_id)],
                })
            }
        }
    }
}

fn close(run_id: Ulid) -> IoCall {
    let effect = WorkflowEffect::Close {
        session: session_name(run_id),
    };
    IoCall::Effect(Box::new(Effect::Workflow(Box::new(effect))))
}
