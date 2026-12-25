//! Cancels the child jobs of a run that have not ended: one named attempt or all of them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::{RunTasksOperation, creator_auth, tasks_answer};
use super::{job_identity, split_restarts};
use crate::jobs::job::cancel::{CancelJobOutcome, CancelOwnedOperation, CancelReport};
use crate::jobs::job::reads::JobReadError;
use crate::jobs::lifecycle::cancel::CancelFamilyOperation;
use crate::jobs::route::JobRouteError;
use crate::workflows::CatalogError;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::workflow_run::RunState;
use aruna_core::structs::execution::workflow_run::{WorkflowRunRecord, WorkflowTaskRecord};
use aruna_workflow_contract::{ContractError, HostRpcResult};
use tracing::warn;

#[derive(Debug, PartialEq)]
enum StopStep {
    Tasks,
    Cancel(String, Vec<WorkflowTaskRecord>),
    LocalCancel(String, Vec<WorkflowTaskRecord>),
}

/// Cancels child jobs of a run that have not ended: one named attempt for `CancelTask`, one that
/// lost its number to another task, or all of them for `StopOrphans`. Local device runs cancel owned jobs; realm runs cancel families.
#[derive(Debug, PartialEq)]
pub struct StopTasksOperation {
    run: WorkflowRunRecord,
    serving: (NodeId, aruna_core::structs::identity::realm::RealmId),
    name: Option<String>,
    replaced: Option<Box<WorkflowTaskRecord>>,
    stopped: Vec<String>,
    running: Vec<JobId>,
    failed: bool,
    now_ms: u64,
    step: StopStep,
}

type StopNext = Result<Next<HostRpcResult>, CatalogError>;

impl StopTasksOperation {
    /// Stops the attempt `name`, or every running child when `name` is `None`.
    pub fn new(
        run: WorkflowRunRecord,
        serving: (NodeId, aruna_core::structs::identity::realm::RealmId),
        name: Option<String>,
    ) -> Self {
        Self {
            run,
            serving,
            name,
            replaced: None,
            stopped: Vec::new(),
            running: Vec::new(),
            failed: false,
            now_ms: 0,
            step: StopStep::Tasks,
        }
    }

    /// Stops exactly the job of this record.
    pub fn replaced(mut self, task: WorkflowTaskRecord) -> Self {
        self.name = Some(task.name.clone());
        self.replaced = Some(Box::new(task));
        self
    }

    fn cancel_next(&mut self, mut tasks: Vec<WorkflowTaskRecord>) -> StopNext {
        let Some(task) = tasks.pop() else {
            let stopped = std::mem::take(&mut self.stopped);
            let calls: Vec<IoCall> = self
                .running
                .drain(..)
                .map(super::super::run::cancel_job_call)
                .collect();
            let result = match self.name.take() {
                Some(_) if self.failed => HostRpcResult::Failed(ContractError::internal(
                    "the child task could not be cancelled",
                )),
                Some(name) => HostRpcResult::TaskCancelled { name },
                // The coordinator then keeps the run cancelling until a repeat stops them all.
                None if self.failed => HostRpcResult::Failed(ContractError::internal(
                    "a child task could not be stopped",
                )),
                None => HostRpcResult::StopOrphans { stopped },
            };
            if calls.is_empty() {
                return Ok(Next::Done(result));
            }
            return Ok(Next::Then {
                output: result,
                calls,
            });
        };
        let Some(job_id) = task.child_job_id else {
            return self.cancel_next(tasks);
        };
        if self.run.local_only {
            let cancel = CancelOwnedOperation::new(self.run.created_by, job_id, self.now_ms);
            self.step = StopStep::LocalCancel(task.name, tasks);
            return Ok(Next::Call(IoCall::child(cancel)));
        }
        let auth = creator_auth(&self.run);
        // An executor outside the child's family hears of the stop only through this request.
        let token = Some(AuthToken::internal(auth.clone()));
        let cancel =
            CancelFamilyOperation::new(&auth, job_id, token, Some(self.serving), self.now_ms);
        self.step = StopStep::Cancel(task.name, tasks);
        Ok(Next::Call(IoCall::child(cancel)))
    }
}

impl Operation for StopTasksOperation {
    type Output = HostRpcResult;
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> StopNext {
        if let Some(task) = self.replaced.take() {
            let running = !task.state.is_terminal();
            return self.cancel_next(running.then_some(*task).into_iter().collect());
        }
        Ok(Next::Call(IoCall::child(RunTasksOperation::new(
            self.run.run_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> StopNext {
        match std::mem::replace(&mut self.step, StopStep::Tasks) {
            StopStep::Tasks => {
                let name = self.name.clone();
                // A cancelled task keeps its child when the task's own stop did not reach it.
                let tasks = (tasks_answer(result)?.into_iter())
                    .filter(|task| {
                        !task.state.is_terminal()
                            || (name.is_none() && task.state == RunState::Cancelled)
                    })
                    // The coordinator names the job, without the mark of a changed number.
                    .filter(|task| {
                        let job = job_identity(&task.task_key).1.unwrap_or(&task.name);
                        (name.as_ref()).is_none_or(|name| *name == split_restarts(job).0)
                    })
                    .collect();
                self.cancel_next(tasks)
            }
            StopStep::Cancel(name, tasks) => {
                match result.child::<Option<()>, JobRouteError>()? {
                    Ok(Some(())) => self.stopped.push(name),
                    // A bulk stop counts a pruned or absent child as stopped; a named one does not.
                    Ok(None) | Err(JobRouteError::Pruned) if self.name.is_none() => {
                        self.stopped.push(name)
                    }
                    outcome => {
                        self.failed = true;
                        warn!(?outcome, run = %self.run.run_id, task = %name, "a child job was not cancelled");
                    }
                }
                self.cancel_next(tasks)
            }
            StopStep::LocalCancel(name, tasks) => {
                match result.child::<CancelReport<CancelJobOutcome>, JobReadError>()? {
                    Ok(report) => {
                        self.running.extend(report.running);
                        match report.outcome {
                            CancelJobOutcome::Requested(_)
                            | CancelJobOutcome::AlreadyTerminal(_) => {
                                self.stopped.push(name);
                            }
                            CancelJobOutcome::NotFound if self.name.is_some() => {
                                self.failed = true;
                                warn!(run = %self.run.run_id, task = %name, "local child job not found");
                            }
                            CancelJobOutcome::NotFound => self.stopped.push(name),
                        }
                    }
                    Err(error) => {
                        self.failed = true;
                        warn!(%error, run = %self.run.run_id, task = %name, "local child job was not cancelled");
                    }
                }
                self.cancel_next(tasks)
            }
        }
    }
}
