//! Cancels a run with its job and every child job still running, also when only its job is
//! cancelled, and deletes an ended run with its tasks, events and run log.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::automation::keys::active_key;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    APPLETS_KEYSPACE, AUTOMATION_RUNS_KEYSPACE, RUN_EVENT_KEYSPACE, RUN_LOG_KEYSPACE,
    WORKFLOW_CRATE_KEYSPACE, WORKFLOW_RUN_KEYSPACE, WORKFLOW_TASK_KEYSPACE,
};
use aruna_core::metadata::AuthToken;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::execution::workflow_run::{
    RunState, WorkflowRunRecord, WorkflowTaskRecord, run_key, run_prefix,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{Key, KeySpace};
use aruna_workflow_contract::HostRpcResult;
use tracing::warn;
use ulid::Ulid;

use super::admit::{ReconcileRunOperation, ReconciledRun};
use super::run::{FinalizeRunOperation, cancel_job_call, wake_call};
use super::tasks::StopTasksOperation;
use super::{
    RunAccessOperation, RunChange, RunTasksOperation, access_of, change_call, changed,
    creator_auth, tasks_answer,
};
use crate::jobs::job::cancel::{CancelJobOutcome, CancelOwnedOperation, CancelReport};
use crate::jobs::job::cancel::{RoutedCancelOperation, RoutedCancelOutcome};
use crate::jobs::job::reads::{JobReadError, OwnedJobOperation};
use crate::jobs::lifecycle::cancel::CancelFamilyOperation;
use crate::jobs::route::JobRouteError;
use crate::workflows::{CatalogError, Need};

/// Rows one delete page removes.
const DELETE_ROWS: usize = 256;

#[derive(Debug, PartialEq)]
enum CancelStep {
    Access,
    /// The stop of the jobs of a run that ended cancelled before.
    Again(Box<WorkflowRunRecord>),
    Cancelling,
    Reconcile,
    Reread,
    Parent(Box<WorkflowRunRecord>),
    Stopped,
    Finalize(Box<WorkflowRunRecord>),
    Tasks(Box<WorkflowRunRecord>),
    Side(Box<WorkflowRunRecord>, Vec<JobId>),
    Child(Box<WorkflowRunRecord>, Vec<JobId>),
    LocalChild(Box<WorkflowRunRecord>, Vec<JobId>),
}

/// Cancels an active run: the run turns `cancelling`, its job is cancelled, and every child job
/// that has not ended is cancelled through its family as the run's creator. The jobs of a run that
/// ended cancelled are stopped again, as their node may have missed the first stop.
#[derive(Debug, PartialEq)]
pub struct CancelRunOperation {
    auth: AuthContext,
    run_id: Ulid,
    serving: (NodeId, RealmId),
    now_ms: u64,
    running: Vec<JobId>,
    /// The cancelled job whose run cancel is finished here; no caller is checked for it.
    job: Option<JobId>,
    /// The run's job ended, so the run ends cancelled once every child was stopped.
    ended: bool,
    /// A child job that was not stopped; the cancel then answers unavailable.
    failed: bool,
    step: CancelStep,
}

type CancelNext = Result<Next<WorkflowRunRecord>, CatalogError>;

impl CancelRunOperation {
    pub fn new(auth: &AuthContext, run_id: Ulid, serving: (NodeId, RealmId)) -> Self {
        Self {
            auth: auth.clone(),
            run_id,
            serving,
            now_ms: 0,
            running: Vec::new(),
            job: None,
            ended: false,
            failed: false,
            step: CancelStep::Access,
        }
    }

    /// Finishes the run cancel of a cancelled workflow run job on the node that holds the job.
    /// Only a run that an authorized cancel already turned `cancelling` is finished.
    pub fn for_job(record: &JobRecord) -> Option<Self> {
        let (run_id, serving) = run_target(record)?;
        Some(Self::resume(run_id, record.job_id, serving))
    }

    /// Cancels the run of the job `record` for its creator, whose account was switched off. No
    /// right is checked: the creator may have lost those in the run's group as well.
    pub fn switched_off(record: &JobRecord) -> Option<Self> {
        let mut cancel = Self::for_job(record)?;
        cancel.step = CancelStep::Cancelling;
        Some(cancel)
    }

    /// Finishes the cancel of a run that a stop left `cancelling` with its job `job_id`.
    pub fn resume(run_id: Ulid, job_id: JobId, serving: (NodeId, RealmId)) -> Self {
        let mut cancel = Self::new(&AuthContext::anonymous(serving.1), run_id, serving);
        cancel.job = Some(job_id);
        cancel
    }

    fn mark_cancelling(&self) -> CancelNext {
        let change = RunChange::State {
            state: RunState::Cancelling,
            error: None,
        };
        Ok(Next::Call(change_call(self.run_id, vec![change])))
    }

    fn children(&mut self, record: Box<WorkflowRunRecord>) -> CancelNext {
        self.step = CancelStep::Tasks(record);
        Ok(Next::Call(IoCall::child(RunTasksOperation::new(
            self.run_id,
        ))))
    }

    /// Cancels the run's job when it has one, then its children.
    fn stop_parent(&mut self, record: Box<WorkflowRunRecord>) -> CancelNext {
        let Some(job_id) = record.parent_job_id else {
            return self.children(record);
        };
        let cancel = CancelOwnedOperation::new(record.created_by, job_id, self.now_ms);
        self.step = CancelStep::Parent(record);
        Ok(Next::Call(IoCall::child(cancel)))
    }

    fn next_child(&mut self, record: Box<WorkflowRunRecord>, mut jobs: Vec<JobId>) -> CancelNext {
        let Some(job_id) = jobs.pop() else {
            // The run stays cancelling, so a repeated cancel only stops the children again.
            if self.failed {
                return Err(not_stopped());
            }
            if std::mem::take(&mut self.ended) {
                let change = RunChange::State {
                    state: RunState::Cancelled,
                    error: (record.attempts == 0).then(|| "cancelled before it started".into()),
                };
                self.step = CancelStep::Stopped;
                return Ok(Next::Call(change_call(self.run_id, vec![change])));
            }
            let mut calls: Vec<IoCall> = self.running.drain(..).map(cancel_job_call).collect();
            calls.push(wake_call(self.run_id));
            return Ok(Next::Then {
                output: *record,
                calls,
            });
        };
        if record.local_only {
            let cancel = CancelOwnedOperation::new(record.created_by, job_id, self.now_ms);
            self.step = CancelStep::LocalChild(record, jobs);
            return Ok(Next::Call(IoCall::child(cancel)));
        }
        let auth = creator_auth(&record);
        // An executor outside the child's family hears of the cancel only through this request.
        let token = Some(AuthToken::internal(auth.clone()));
        let cancel =
            CancelFamilyOperation::new(&auth, job_id, token, Some(self.serving), self.now_ms);
        self.step = CancelStep::Child(record, jobs);
        Ok(Next::Call(IoCall::child(cancel)))
    }
}

impl Operation for CancelRunOperation {
    type Output = WorkflowRunRecord;
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> CancelNext {
        if self.step == CancelStep::Cancelling {
            return self.mark_cancelling();
        }
        if self.job.is_some() {
            self.step = CancelStep::Reread;
            return Ok(Next::Call(super::read_run(self.run_id)));
        }
        let access = RunAccessOperation::new(&self.auth, self.run_id, Need::Write);
        Ok(Next::Call(IoCall::child(access)))
    }

    fn next(&mut self, result: IoResult) -> CancelNext {
        match std::mem::replace(&mut self.step, CancelStep::Cancelling) {
            CancelStep::Access => {
                let (record, _) = access_of(result)?;
                if record.node_id != self.serving.0 {
                    return Err(CatalogError::Conflict(format!(
                        "the run is coordinated on node {}; cancel it there",
                        record.node_id
                    )));
                }
                if record.state == RunState::Cancelled {
                    let stop = StopTasksOperation::new(record.clone(), self.serving, None);
                    self.step = CancelStep::Again(Box::new(record));
                    return Ok(Next::Call(IoCall::child(stop)));
                }
                if record.state.is_terminal() {
                    return Err(CatalogError::Conflict(format!(
                        "the run already ended as {}",
                        record.state.as_str()
                    )));
                }
                self.mark_cancelling()
            }
            CancelStep::Again(record) => match result.child::<HostRpcResult, CatalogError>()?? {
                HostRpcResult::Failed(_) => Err(not_stopped()),
                _ => Ok(Next::Done(*record)),
            },
            // A run interrupted before its job was attached finds that job by its key first, or
            // ends cancelled when it never had one.
            CancelStep::Cancelling => {
                let record = Box::new(changed(result)?);
                if record.parent_job_id.is_some() {
                    return self.stop_parent(record);
                }
                let reconcile = ReconcileRunOperation::new(self.run_id, self.serving, true, None);
                self.step = CancelStep::Reconcile;
                Ok(Next::Call(IoCall::child(reconcile)))
            }
            // A failed job lookup keeps the run cancelling; repeating the cancel finishes it.
            CancelStep::Reconcile => match result.child::<ReconciledRun, CatalogError>()?? {
                ReconciledRun::Missing(_) => Err(CatalogError::NotFound),
                ReconciledRun::Deferred => Err(CatalogError::Unavailable(
                    "the run's job could not be looked up yet; retry the cancel".into(),
                )),
                ReconciledRun::Ready { .. } | ReconciledRun::Capacity => {
                    self.step = CancelStep::Reread;
                    Ok(Next::Call(super::read_run(self.run_id)))
                }
            },
            CancelStep::Reread => {
                let record = super::run_answer(result)?.ok_or(CatalogError::NotFound)?;
                let held = record.parent_job_id == self.job && record.node_id == self.serving.0;
                if self.job.is_some() && !(held && record.state == RunState::Cancelling) {
                    return Err(CatalogError::Conflict(
                        "the run is not being cancelled".into(),
                    ));
                }
                self.stop_parent(Box::new(record))
            }
            CancelStep::Parent(record) => {
                let report = result.child::<CancelReport<CancelJobOutcome>, JobReadError>()?;
                let report = report.map_err(|error| CatalogError::Storage(error.0))?;
                self.running = report.running;
                // A job that never started ends here; a running one ends the run itself.
                let ended = match &report.outcome {
                    CancelJobOutcome::Requested(job) | CancelJobOutcome::AlreadyTerminal(job) => {
                        job.state.is_terminal()
                    }
                    CancelJobOutcome::NotFound => true,
                };
                self.ended = ended && self.running.is_empty();
                self.children(record)
            }
            CancelStep::Stopped => {
                let record = Box::new(changed(result)?);
                // The coordinator that hands the end of a started run on is gone with its job.
                if record.attempts > 0 {
                    // It also stops jobs whose id no task kept.
                    let finalize = FinalizeRunOperation::new(self.run_id, self.serving);
                    self.step = CancelStep::Finalize(record);
                    return Ok(Next::Call(IoCall::child(finalize)));
                }
                self.next_child(record, Vec::new())
            }
            CancelStep::Finalize(record) => {
                if let Err(error) = result.child::<(), CatalogError>()? {
                    warn!(%error, run = %self.run_id, "the end of a cancelled run was not handed on");
                }
                self.next_child(record, Vec::new())
            }
            CancelStep::Tasks(record) => {
                // A cancelled task keeps its child when the task's own stop did not reach it.
                let jobs: Vec<JobId> = (tasks_answer(result)?.into_iter())
                    .filter(|task| !task.state.is_terminal() || task.state == RunState::Cancelled)
                    .filter_map(|task: WorkflowTaskRecord| task.child_job_id)
                    .collect();
                if record.attempts > 1 {
                    self.step = CancelStep::Side(record, jobs);
                    return Ok(Next::Call(IoCall::child(RunTasksOperation::side(
                        self.run_id,
                    ))));
                }
                self.next_child(record, jobs)
            }
            CancelStep::Side(record, mut jobs) => {
                for task in tasks_answer(result)? {
                    let active = !task.state.is_terminal() || task.state == RunState::Cancelled;
                    if active
                        && let Some(job_id) = task.child_job_id
                        && !jobs.contains(&job_id)
                    {
                        jobs.push(job_id);
                    }
                }
                self.next_child(record, jobs)
            }
            CancelStep::Child(record, jobs) => {
                match result.child::<Option<()>, JobRouteError>()? {
                    // A pruned child ended long before its family was removed.
                    Ok(_) | Err(JobRouteError::Pruned) => {}
                    Err(error) => {
                        self.failed = true;
                        warn!(%error, run = %self.run_id, "a child job was not cancelled")
                    }
                }
                self.next_child(record, jobs)
            }
            CancelStep::LocalChild(record, jobs) => {
                match result.child::<CancelReport<CancelJobOutcome>, JobReadError>()? {
                    Ok(report) => self.running.extend(report.running),
                    Err(error) => {
                        self.failed = true;
                        warn!(%error, run = %self.run_id, "a local child job was not cancelled")
                    }
                }
                self.next_child(record, jobs)
            }
        }
    }

    fn expected_error(error: &CatalogError) -> bool {
        matches!(
            error,
            CatalogError::NotFound | CatalogError::Forbidden | CatalogError::Conflict(_)
        )
    }
}

/// Cancels a caller's job as the jobs route does. The caller's own workflow run job held here is
/// cancelled only when the caller may change the run, and its run is then cancelled with it.
#[derive(Debug, PartialEq)]
pub struct CancelJobOperation {
    auth: AuthContext,
    job_id: JobId,
    token: Option<AuthToken>,
    serving: Option<(NodeId, RealmId)>,
    now_ms: u64,
    step: JobStep,
}

#[derive(Debug, PartialEq)]
enum JobStep {
    Owned,
    Routed,
    /// The run to cancel, and whether its job had not ended when the cancel arrived.
    Access(RunTarget, bool),
    Run(bool),
    Local(bool),
}

/// A run, with the node that holds its job and the run's realm.
type RunTarget = (Ulid, (NodeId, RealmId));
type RoutedReport = CancelReport<RoutedCancelOutcome>;
type JobNext = Result<Next<RoutedReport>, JobRouteError>;

impl Operation for CancelJobOperation {
    type Output = RoutedReport;
    type Error = JobRouteError;

    fn first(&mut self) -> JobNext {
        let owned = OwnedJobOperation::new(self.auth.user_id, self.job_id);
        Ok(Next::Call(IoCall::child(owned)))
    }

    fn next(&mut self, result: IoResult) -> JobNext {
        match std::mem::replace(&mut self.step, JobStep::Routed) {
            // A run job is cancelled where it is held, whatever node its id names.
            JobStep::Owned => {
                let owned = result.child::<Option<JobRecord>, JobReadError>()?;
                let owned = owned.map_err(|error| JobRouteError::Unavailable(error.0))?;
                let Some(target) = owned.as_ref().and_then(run_target) else {
                    return self.route();
                };
                let live = owned.is_some_and(|job| !job.state.is_terminal());
                self.step = JobStep::Access(target, live);
                let access = RunAccessOperation::new(&self.auth, target.0, Need::Write);
                Ok(Next::Call(IoCall::child(access)))
            }
            JobStep::Routed => Ok(Next::Done(result.child::<RoutedReport, JobRouteError>()??)),
            // A caller who may not change the run is refused before anything changes. The run is
            // cancelled first, so a job cancelled here always belongs to a cancelling run.
            JobStep::Access((run_id, serving), live) => {
                access_of(result).map_err(refused_run)?;
                self.step = JobStep::Run(live);
                let cancel = CancelRunOperation::new(&self.auth, run_id, serving);
                Ok(Next::Call(IoCall::child(cancel)))
            }
            // A run that ended or is coordinated elsewhere is left as it is. Any other failure
            // answers unavailable before the job changes, so a repeated cancel finishes it.
            JobStep::Run(live) => {
                match result.child::<WorkflowRunRecord, CatalogError>()? {
                    Ok(_) | Err(CatalogError::Conflict(_)) => {}
                    Err(error) => return Err(JobRouteError::Unavailable(error.to_string())),
                }
                self.step = JobStep::Local(live);
                let cancel = CancelOwnedOperation::new(self.auth.user_id, self.job_id, self.now_ms);
                Ok(Next::Call(IoCall::child(cancel)))
            }
            JobStep::Local(live) => {
                let report = result.child::<CancelReport<CancelJobOutcome>, JobReadError>()?;
                let report = report.map_err(|error| JobRouteError::Unavailable(error.0))?;
                // The run cancel may have ended the job already; this cancel still asked for it.
                let outcome = match report.outcome.into() {
                    RoutedCancelOutcome::AlreadyTerminal(job) if live => {
                        RoutedCancelOutcome::Requested(job)
                    }
                    outcome => outcome,
                };
                let running = report.running;
                Ok(Next::Done(CancelReport { outcome, running }))
            }
        }
    }

    fn expected_error(error: &JobRouteError) -> bool {
        RoutedCancelOperation::expected_error(error)
    }
}

impl CancelJobOperation {
    pub fn new(
        auth: &AuthContext,
        job_id: JobId,
        token: Option<AuthToken>,
        serving: Option<(NodeId, RealmId)>,
        now_ms: u64,
    ) -> Self {
        Self {
            auth: auth.clone(),
            job_id,
            token,
            serving,
            now_ms,
            step: JobStep::Owned,
        }
    }

    fn route(&mut self) -> JobNext {
        self.step = JobStep::Routed;
        let (user_id, token) = (self.auth.user_id, self.token.take());
        let routed =
            RoutedCancelOperation::new(user_id, self.job_id, token, self.serving, self.now_ms);
        Ok(Next::Call(IoCall::child(routed)))
    }
}

/// Keeps a run while its automation firing is active. Deletes the run and visitor index only
/// after the child rows so a retry can finish an interrupted deletion.
#[derive(Debug, PartialEq)]
pub struct DeleteRunOperation {
    auth: AuthContext,
    run_id: Ulid,
    spaces: Vec<KeySpace>,
    accessed: bool,
    checking: bool,
    parent: Vec<(KeySpace, Key)>,
}

impl DeleteRunOperation {
    pub fn new(auth: &AuthContext, run_id: Ulid) -> Self {
        Self {
            auth: auth.clone(),
            run_id,
            spaces: vec![
                WORKFLOW_CRATE_KEYSPACE,
                RUN_LOG_KEYSPACE,
                RUN_EVENT_KEYSPACE,
                WORKFLOW_TASK_KEYSPACE,
            ],
            accessed: false,
            checking: false,
            parent: Vec::new(),
        }
    }

    fn page(&mut self) -> Next<()> {
        match self.spaces.last() {
            Some(space) => Next::Call(IoCall::Page {
                space,
                prefix: run_prefix(self.run_id),
                after: None,
                limit: DELETE_ROWS,
            }),
            None if !self.parent.is_empty() => {
                Next::Call(IoCall::Delete(std::mem::take(&mut self.parent)))
            }
            None => Next::Done(()),
        }
    }
}

impl Operation for DeleteRunOperation {
    type Output = ();
    type Error = CatalogError;

    /// A finished run and its ended firing never change again.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, CatalogError> {
        let access = RunAccessOperation::new(&self.auth, self.run_id, Need::Write);
        Ok(Next::Call(IoCall::child(access)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, CatalogError> {
        if !self.accessed {
            self.accessed = true;
            let (record, _) = access_of(result)?;
            if record.state.is_active() {
                return Err(CatalogError::Conflict(format!(
                    "the run is still {}",
                    record.state.as_str()
                )));
            }
            self.parent = vec![(WORKFLOW_RUN_KEYSPACE, run_key(self.run_id))];
            if let Some(index_key) = record.visitor_index_key() {
                self.parent.push((APPLETS_KEYSPACE, index_key));
            }
            if let Some(origin) = &record.automation {
                self.checking = true;
                let active = (AUTOMATION_RUNS_KEYSPACE, active_key(origin.firing_id));
                return Ok(Next::Call(IoCall::Read(vec![active])));
            }
            return Ok(self.page());
        }
        if std::mem::take(&mut self.checking) {
            if result.value()?.is_some() {
                return Err(CatalogError::Conflict(
                    "the run's automation still needs its result".into(),
                ));
            }
            return Ok(self.page());
        }
        match result {
            IoResult::Done => Ok(self.page()),
            page => {
                let (rows, _) = page.page()?;
                if rows.is_empty() {
                    self.spaces.pop();
                    return Ok(self.page());
                }
                let space = self.spaces.last().cloned().unwrap_or_default();
                let deletes = rows.into_iter().map(|(key, _)| (space, key));
                Ok(Next::Call(IoCall::Delete(deletes.collect())))
            }
        }
    }

    fn expected_error(error: &CatalogError) -> bool {
        matches!(
            error,
            CatalogError::NotFound | CatalogError::Forbidden | CatalogError::Conflict(_)
        )
    }
}

fn not_stopped() -> CatalogError {
    CatalogError::Unavailable("a child job was not stopped; repeat the cancel".into())
}

/// The run a workflow run job drives, with the node that holds the job and the run's realm.
fn run_target(record: &JobRecord) -> Option<RunTarget> {
    let JobPayload::WorkflowRun(spec) = &record.payload else {
        return None;
    };
    Some((spec.run_id, (record.owner_node_id, spec.realm_id)))
}

/// A run the caller may not read answers as a missing job, one it may not change as forbidden.
fn refused_run(error: CatalogError) -> JobRouteError {
    match error {
        CatalogError::NotFound => JobRouteError::NotFound,
        CatalogError::Forbidden => JobRouteError::Forbidden,
        error => JobRouteError::Unavailable(error.to_string()),
    }
}
