//! Cancels the child jobs of a run that have not ended: one named attempt or all of them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::{RunTasksOperation, creator_auth, tasks_answer};
use super::named_match;
use super::spec::stored_key;
use crate::jobs::job::cancel::{CancelJobOutcome, CancelOwnedOperation, CancelReport};
use crate::jobs::job::reads::JobReadError;
use crate::jobs::lifecycle::cancel::CancelFamilyOperation;
use crate::jobs::lifecycle::submit_external::KeyedJobOperation;
use crate::jobs::route::JobRouteError;
use crate::jobs::submit::local::DedupJobOperation;
use crate::workflows::CatalogError;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::job_request::SubmitJobError;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::user_dedup_key;
use aruna_core::structs::execution::workflow_run::RunState;
use aruna_core::structs::execution::workflow_run::{WorkflowRunRecord, WorkflowTaskRecord};
use aruna_workflow_contract::{ContractError, HostRpcResult};
use std::collections::BTreeSet;
use tracing::warn;

#[derive(Debug, PartialEq)]
enum StopStep {
    Tasks,
    Side(Vec<WorkflowTaskRecord>),
    /// The lookup of a job whose id its task did not keep.
    Find(Box<WorkflowTaskRecord>, Vec<WorkflowTaskRecord>),
    Cancel(String, Vec<WorkflowTaskRecord>),
    LocalCancel(String, Vec<WorkflowTaskRecord>),
}

/// Cancels child jobs of a run that have not ended: one named attempt for `CancelTask`, or all
/// of them (including side rows) for `StopOrphans`. Local runs cancel owned jobs; realm runs
/// cancel families.
#[derive(Debug, PartialEq)]
pub struct StopTasksOperation {
    run: WorkflowRunRecord,
    serving: (NodeId, aruna_core::structs::identity::realm::RealmId),
    name: Option<String>,
    /// Leaves out cancelled tasks, whose jobs may still run when their own stop failed.
    only_running: bool,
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
            only_running: false,
            stopped: Vec::new(),
            running: Vec::new(),
            failed: false,
            now_ms: 0,
            step: StopStep::Tasks,
        }
    }

    pub(crate) fn only_running(mut self) -> Self {
        self.only_running = true;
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
            return self.find_job(task, tasks);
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

    /// A job may be accepted when its task ended meanwhile, or its node stopped before the id was
    /// written. The key it was submitted under still names it.
    fn find_job(&mut self, task: WorkflowTaskRecord, tasks: Vec<WorkflowTaskRecord>) -> StopNext {
        let Some(key) = stored_key(&task) else {
            return self.cancel_next(tasks);
        };
        let creator = self.run.created_by;
        let find = match self.run.local_only {
            true => IoCall::child(DedupJobOperation::new(
                creator,
                &user_dedup_key(creator, &key),
            )),
            false => IoCall::child(KeyedJobOperation::new(self.run.realm_id, creator, key)),
        };
        self.step = StopStep::Find(Box::new(task), tasks);
        Ok(Next::Call(find))
    }

    fn found_job(
        &self,
        result: IoResult,
    ) -> Result<Result<Option<JobId>, SubmitJobError>, IoError> {
        if self.run.local_only {
            let found = result.child::<Option<(JobId, [u8; 32])>, SubmitJobError>()?;
            return Ok(found.map(|found| found.map(|(job_id, _)| job_id)));
        }
        result.child::<Option<JobId>, SubmitJobError>()
    }
}

impl Operation for StopTasksOperation {
    type Output = HostRpcResult;
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> StopNext {
        Ok(Next::Call(IoCall::child(RunTasksOperation::new(
            self.run.run_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> StopNext {
        match std::mem::replace(&mut self.step, StopStep::Tasks) {
            StopStep::Tasks => {
                let name = self.name.clone();
                let bulk = name.is_none() && !self.only_running;
                // A cancelled task keeps its child when the task's own stop did not reach it, and
                // one without an id may have a job that was accepted after that stop.
                let left = |task: &WorkflowTaskRecord| {
                    let lost = name.is_none() && task.child_job_id.is_none();
                    task.state == RunState::Cancelled && (bulk || lost)
                };
                let tasks: Vec<WorkflowTaskRecord> = (tasks_answer(result)?.into_iter())
                    .filter(|task| !task.state.is_terminal() || left(task))
                    .filter(|task| {
                        name.as_ref()
                            .is_none_or(|name| named_match(self.run.run_id, name, task))
                    })
                    // A large scatter has many thousands of tasks that never got a job.
                    .filter(|task| task.child_job_id.is_some() || stored_key(task).is_some())
                    .collect();
                if name.is_none() && self.run.attempts > 1 {
                    self.step = StopStep::Side(tasks);
                    return Ok(Next::Call(IoCall::child(RunTasksOperation::side(
                        self.run.run_id,
                    ))));
                }
                self.cancel_next(tasks)
            }
            StopStep::Side(mut tasks) => {
                let mut seen: BTreeSet<JobId> =
                    tasks.iter().filter_map(|task| task.child_job_id).collect();
                for task in tasks_answer(result)? {
                    let left = !self.only_running || task.child_job_id.is_none();
                    let active =
                        !task.state.is_terminal() || (left && task.state == RunState::Cancelled);
                    if active && task.child_job_id.is_none_or(|job| seen.insert(job)) {
                        tasks.push(task);
                    }
                }
                self.cancel_next(tasks)
            }
            StopStep::Find(mut task, mut tasks) => {
                match self.found_job(result)? {
                    Ok(None) => {}
                    Ok(found) => {
                        task.child_job_id = found;
                        tasks.push(*task);
                    }
                    Err(error) => {
                        self.failed = true;
                        warn!(%error, run = %self.run.run_id, task = %task.name, "the job of a task was not looked up");
                    }
                }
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
