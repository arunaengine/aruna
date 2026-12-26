//! Finalizes a compute attempt: stores outputs and writes the terminal job state.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::effect::{ComputeAnswer, ComputeRequest};
use aruna_core::compute::session::EndReason;
use aruna_core::compute::{
    AttemptPhase, AttemptStatus, BackendError, CancelEvidence, LogLimits, LogTails, OOM_KILLED,
};
use aruna_core::events::Event;
use aruna_core::jobs::JobEvent;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::{MAX_MESSAGE_BYTES, tail_str};
use aruna_core::structs::execution::job::input::{PLUGIN_REPORT_TAG, WORKFLOW_SECRETS_TAG, tagged};
use aruna_core::structs::execution::job::local::{
    AttemptControl, JobError, JobErrorKind, JobProgress, JobRecord, JobResultPayload, OutputObject,
};
use aruna_core::structs::storage::table_job::{FinishError, TableFinish};
use aruna_ops_identity::queue_backoff::retry_delay_ms;
use tracing::{info, warn};

use super::attempt::{AttemptScope, stops_call};
use super::compute::compute_answer;
use super::inventory::CollectOutputsOperation;
use super::outputs::{CaptureOutputsOperation, Captured};
use super::prepare::job_bucket;
use super::receipt::{receipt_call, receipt_found};
use super::session::SessionReportOperation;
use super::settle::{
    AnnounceTerminalOperation, EndRunOperation, ParkAttemptOperation, RunEnding, execution_result,
};
use super::table::finish::FinishTableOperation;
use super::workspace::merge_outputs;
use crate::jobs::output_record::StoreOutputsOperation;
use crate::jobs::store::job_calls::{
    ExecutionCompleteOutcome, RunSuccess, complete_execution, record_attempt_started,
    transition_to_cancelling,
};
use crate::jobs::store::mutation_error::JobMutationError;
use crate::jobs::store::row_calls::{read_attempt_control, read_job_record};
use crate::jobs::workflow::task_report::KeepReport;

/// What a run is being finalized for.
#[derive(Debug, PartialEq)]
pub enum FinalizeGoal {
    /// The attempt wait ended with this. Terminalization correlates the durable cancel intent
    /// with the backend exit: Docker cannot tell a SIGKILL 137 from a natural exit.
    Attempt(Result<AttemptStatus, BackendError>),
    /// The job was cancelled.
    Cancel,
    /// A session the client ended, or that went idle: its work is in the workspace bucket.
    Session(EndReason),
    /// The walltime passed.
    Walltime,
    /// The table job's commit receipt is durable: it settles as succeeded without the backend.
    Committed,
}

type FinalNext = Result<Next<()>, IoError>;

/// Reads of the logs of an ended attempt before its known result is written without them.
const LOG_TRIES: u32 = 3;

/// The start of the note that the logs of a run could not be collected.
const NOTE_LEAD: &str = "logs not collected: ";

/// Settles an attempt from the evidence of its end: exports and records its outputs when it
/// succeeded, and writes the terminal state. Whatever cannot be decided yet parks the attempt
/// for a later reconcile pass.
#[derive(Debug, PartialEq)]
pub struct FinalizeOperation {
    scope: Arc<AttemptScope>,
    goal: Option<FinalizeGoal>,
    plan: VecDeque<Task>,
    exit_code: Option<i32>,
    captured: Vec<OutputObject>,
    inventoried: Vec<OutputObject>,
    outputs: Vec<OutputObject>,
    logs: LogTails,
    log_failures: u32,
    /// Why the logs could not be read; their streams then stay empty.
    log_error: Option<String>,
    control: Option<AttemptControl>,
    control_failure: Option<JobError>,
    /// The job's cancel intent while its start evidence is written.
    pending_cancel: bool,
    result: Option<JobResultPayload>,
    now_ms: u64,
    step: Step,
}

impl Operation for FinalizeOperation {
    type Output = ();
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> FinalNext {
        let scope = self.scope.clone();
        match self.goal.take() {
            Some(FinalizeGoal::Attempt(result)) => {
                let read = read_job_record(scope.job_id);
                self.call(Step::Intent(Box::new(result)), IoCall::child(read))
            }
            Some(FinalizeGoal::Cancel) | None => self.cancel(),
            Some(FinalizeGoal::Committed) => self.read_receipt(ReceiptFor::Settle),
            Some(FinalizeGoal::Session(reason)) => self.stop_attempt(StopFor::Session(reason)),
            Some(FinalizeGoal::Walltime) => self.stop_attempt(StopFor::Walltime),
        }
    }

    fn next(&mut self, result: IoResult) -> FinalNext {
        match std::mem::replace(&mut self.step, Step::Last) {
            Step::Intent(attempt) => self.intent_answered(result, *attempt),
            Step::Started(status) => self.start_recorded(result, *status),
            Step::Cancelling(reason) => self.cancelling_written(result, reason),
            Step::Stop(reason) => self.stop_answered(result, reason),
            Step::ControlFirst(evidence) => self.cancel_control_read(result, *evidence),
            Step::ExportRecord { until_stop } => self.export_record_read(result, until_stop),
            Step::Export { until_stop } => self.export_answered(result, until_stop),
            Step::ExportStops(error) => self.export_stops_read(result, error),
            Step::ExportIntent(error) => self.export_intent_read(result, *error),
            Step::CaptureCancelling => self.capture_cancel_written(result),
            Step::Control => self.control_answered(result),
            Step::Collect => self.outputs_collected(result),
            Step::Logs => self.logs_fetched(result),
            Step::LogsWait => self.logs_waited(result),
            Step::Report => self.report_answered(result),
            Step::StoreRecord => self.store_record_read(result),
            Step::Store(record) => self.outputs_stored(result, &record),
            Step::FailRecord(error) => self.fail_record_read(result, *error),
            Step::Progress(payload) => self.progress_read(result, payload),
            Step::Completed(payload) => self.completion_written(result, *payload),
            Step::Receipt(purpose) => self.receipt_read(purpose, receipt_found(result)?),
            Step::ReceiptControl => self.receipt_control_read(result),
            Step::TableRecord => self.table_record_read(result),
            Step::Table => self.table_committed(result.child::<(), FinishError>()?),
            Step::Last => self.settlement_ended(result),
        }
    }
}

impl FinalizeOperation {
    pub fn new(scope: Arc<AttemptScope>, goal: FinalizeGoal) -> Self {
        Self {
            scope,
            goal: Some(goal),
            plan: VecDeque::new(),
            exit_code: None,
            captured: Vec::new(),
            inventoried: Vec::new(),
            outputs: Vec::new(),
            logs: LogTails::default(),
            log_failures: 0,
            log_error: None,
            control: None,
            control_failure: None,
            pending_cancel: false,
            result: None,
            now_ms: 0,
            step: Step::Last,
        }
    }

    fn call(&mut self, step: Step, call: IoCall) -> FinalNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn park(&mut self, error: JobError) -> FinalNext {
        let scope = &self.scope;
        let settle = scope.settle(self.now_ms);
        let park = ParkAttemptOperation::new(scope.job_id, scope.token, error, settle);
        self.call(Step::Last, IoCall::child(park))
    }

    /// Ends the run; logs that could not be read are noted beside its result, never in it.
    fn end(&mut self, mut ending: RunEnding) -> FinalNext {
        let mut note = None;
        match (&mut ending, self.log_error.as_deref()) {
            (RunEnding::Fail { error, .. }, Some(reason)) => {
                error.message = logs_note(&error.message, reason);
            }
            (RunEnding::Complete { .. }, Some(_)) => note = self.success_note(),
            _ => {}
        }
        let scope = &self.scope;
        let settle = scope.settle(self.now_ms);
        let end = EndRunOperation::new(scope.job_id, scope.token, ending, settle);
        self.call(Step::Last, IoCall::child(end.with_note(note)))
    }

    fn success_note(&self) -> Option<String> {
        let reason = self.log_error.as_deref()?;
        Some(logs_note("", reason))
    }

    fn result_now(&mut self) -> JobResultPayload {
        execution_result(
            &self.scope.bucket,
            self.exit_code,
            std::mem::take(&mut self.outputs),
            std::mem::take(&mut self.logs),
        )
    }

    /// Terminalizes on a permanent output error so cleanup runs; a job record that cannot be
    /// read parks the attempt instead, leaving the terminal write to a later pass.
    fn fail_or_park(&mut self, error: JobError) -> FinalNext {
        let read = read_job_record(self.scope.job_id);
        self.call(Step::FailRecord(Box::new(error)), IoCall::child(read))
    }

    fn fail_empty(&mut self, exit_code: Option<i32>, error: JobError) -> FinalNext {
        let bucket = &self.scope.bucket;
        let result = execution_result(bucket, exit_code, Vec::new(), LogTails::default());
        self.end(RunEnding::Fail { error, result })
    }

    fn stop_attempt(&mut self, reason: StopFor) -> FinalNext {
        let scope = &self.scope;
        let write = transition_to_cancelling(scope.job_id, scope.token, self.now_ms);
        self.call(Step::Cancelling(reason), IoCall::child(write))
    }

    /// Plans the end of an attempt whose status is known and whose job is not being cancelled.
    fn plan_status(&mut self, status: AttemptStatus) -> FinalNext {
        use Task::{
            Check, Collect, Control, Export, Finish as End, Logs, Merge, PluginReport, Store,
        };
        match status.phase {
            AttemptPhase::Exited { code: 0 } => {
                self.exit_code = Some(0);
                // Export first: inventory attributes only versions this execution already
                // reserved, so the reservations must be durable before it.
                self.plan = VecDeque::from([
                    PluginReport,
                    Export { until_stop: true },
                    Control,
                    Collect,
                    Merge,
                    Logs,
                    Check,
                    Store,
                    End(Finish::Execution),
                ]);
                if self.table_job() {
                    self.plan.insert(self.plan.len() - 1, Task::Table);
                }
            }
            AttemptPhase::Exited { code } => {
                self.exit_code = Some(code);
                let detail = status.detail.as_deref();
                warn!(
                    job_id = %self.scope.job_id,
                    code,
                    detail_bytes = detail.map_or(0, str::len),
                    "Container exited non-zero"
                );
                let error = JobError::permanent(exit_message(code, detail));
                let end = End(Finish::Fail(error));
                self.plan = VecDeque::from([PluginReport, Control, Collect, Logs, end]);
            }
            AttemptPhase::Failed { reason } => {
                let error = JobError::permanent(format!("backend failure: {reason}"));
                let end = End(Finish::Fail(error));
                // The container ended, so its files can be read, with the code of such a kill.
                self.plan = if reason == OOM_KILLED {
                    self.exit_code = Some(137);
                    VecDeque::from([PluginReport, Control, Collect, Logs, end])
                } else {
                    VecDeque::from([Logs, end])
                };
            }
            // Infrastructure evidence proves nothing about the job: park it so the family may
            // still run it elsewhere instead of writing a terminal row.
            AttemptPhase::SystemError { reason } => {
                let message = format!("backend infrastructure failure: {reason}");
                return self.park(JobError::retryable(message));
            }
            AttemptPhase::Cancelled => return self.stop_attempt(StopFor::Cancel),
            AttemptPhase::Submitted | AttemptPhase::Running => {
                return self.park(JobError::retryable("attempt returned non-terminal"));
            }
        }
        self.next_task()
    }

    /// Plans the end of a cancelled attempt from what stopping it showed.
    fn plan_cancelled(&mut self, evidence: Result<CancelEvidence, BackendError>) -> FinalNext {
        use Task::{Check, Collect, Control, Export, Finish as End, Logs, Merge, Store};
        let table = self.table_job();
        let status = match evidence {
            // A stopped table job ends by its receipt: committed means succeeded.
            Ok(CancelEvidence::Stopped(_) | CancelEvidence::AlreadyGone) if table => {
                self.plan = VecDeque::from([Task::Receipt(ReceiptFor::Cancelled)]);
                return self.next_task();
            }
            Ok(CancelEvidence::Stopped(status)) => status,
            Ok(CancelEvidence::AlreadyGone) => {
                self.plan = VecDeque::from([Collect, End(Finish::Cancel)]);
                return self.next_task();
            }
            // No definitive stop evidence yet.
            Ok(CancelEvidence::Requested) | Err(_) => {
                return self.park(JobError::retryable(
                    "cancel requested without stop evidence",
                ));
            }
        };
        self.plan = match status.phase {
            AttemptPhase::Exited { code: 0 } => {
                self.exit_code = Some(0);
                VecDeque::from([
                    Logs,
                    Export { until_stop: false },
                    Control,
                    Collect,
                    Merge,
                    Check,
                    Store,
                    End(Finish::AfterCancel),
                ])
            }
            AttemptPhase::Exited { code } => {
                self.exit_code = Some(code);
                let message = exit_message(code, status.detail.as_deref());
                let error = JobError::permanent(message);
                VecDeque::from([Logs, Collect, End(Finish::Fail(error))])
            }
            AttemptPhase::Failed { reason } => {
                let error = JobError::permanent(format!("backend failure: {reason}"));
                VecDeque::from([Logs, End(Finish::Fail(error))])
            }
            // Infrastructure evidence is no verdict on the job, so a confirmed stop
            // terminalizes as the requested cancellation, never as failed.
            AttemptPhase::SystemError { reason } => {
                warn!(job_id = %self.scope.job_id, %reason, "Cancelled attempt lost backend evidence");
                VecDeque::from([Logs, End(Finish::Cancel)])
            }
            AttemptPhase::Cancelled | AttemptPhase::Submitted | AttemptPhase::Running => {
                VecDeque::from([Logs, Collect, End(Finish::Cancel)])
            }
        };
        self.next_task()
    }

    /// Plans the end of an attempt stopped because its session or its walltime ended.
    fn plan_stopped(
        &mut self,
        reason: StopFor,
        evidence: Result<CancelEvidence, BackendError>,
    ) -> FinalNext {
        use Task::{Control, Finish as End, Logs, Report, Store};
        let lacking = match reason {
            StopFor::Walltime => "walltime stop lacks evidence",
            _ => "session stop lacks evidence",
        };
        let mut plan = match evidence {
            Ok(CancelEvidence::Stopped(_)) => VecDeque::from([Logs]),
            Ok(CancelEvidence::AlreadyGone) => VecDeque::new(),
            Ok(CancelEvidence::Requested) | Err(_) => {
                return self.park(JobError::retryable(lacking));
            }
        };
        match reason {
            StopFor::Walltime => {
                let error = JobError::permanent("walltime limit exceeded");
                plan.push_back(End(Finish::Fail(error)));
            }
            // A kernel that died is a permanent execution failure, not a session the caller
            // finished; any other end needs a named output record, even with no outputs.
            StopFor::Session(EndReason::KernelExit) => {
                self.exit_code = Some(1);
                plan.push_back(Report(EndReason::KernelExit));
                let error = JobError::permanent("session kernel exited");
                plan.push_back(End(Finish::Fail(error)));
            }
            StopFor::Session(ended) => {
                self.exit_code = Some(0);
                info!(job_id = %self.scope.job_id, reason = ended.as_str(), "Session finished");
                plan.extend([Report(ended), Control, Store, End(Finish::AfterCancel)]);
            }
            StopFor::Cancel => {}
        }
        self.plan = plan;
        self.next_task()
    }

    fn next_task(&mut self) -> FinalNext {
        let Some(task) = self.plan.pop_front() else {
            return Ok(Next::Done(()));
        };
        let scope = self.scope.clone();
        match task {
            Task::Export { until_stop } => {
                if scope.spec.file_outputs.is_empty() {
                    return self.next_task();
                }
                let read = read_job_record(scope.job_id);
                self.call(Step::ExportRecord { until_stop }, IoCall::child(read))
            }
            Task::PluginReport => {
                let path = scope.spec.tags.get(PLUGIN_REPORT_TAG);
                let (Some(path), Some(Ok(task))) = (path, tagged(&scope.spec)) else {
                    return self.next_task();
                };
                let request = ComputeRequest::FetchOutput {
                    path: path.clone(),
                    until_stop: false,
                };
                let ids = (task.install_id, task.work_id);
                let keep = KeepReport::new(ids, scope.backend(request));
                self.call(Step::Report, IoCall::child(keep))
            }
            Task::Control => {
                let epoch = scope.fence.attempt_epoch;
                let read = read_attempt_control(scope.job_id, epoch);
                self.call(Step::Control, IoCall::child(read))
            }
            Task::Collect => {
                let node = scope.wiring.serving.map(|(node, _)| node);
                let control = self.control.clone().ok_or(IoError::Unfinished)?;
                let collect =
                    CollectOutputsOperation::new(&scope.spec, &scope.bucket, control, node);
                self.call(Step::Collect, IoCall::child(collect))
            }
            Task::Merge => {
                let inventoried = std::mem::take(&mut self.inventoried);
                let captured = std::mem::take(&mut self.captured);
                match merge_outputs(inventoried, captured) {
                    Ok(outputs) => {
                        self.outputs = outputs;
                        self.next_task()
                    }
                    Err(error) => {
                        warn!(job_id = %scope.job_id, bucket = %scope.bucket, error = ?error, "Output manifest merge failed permanently; failing");
                        self.fail_or_park(error)
                    }
                }
            }
            Task::Logs => {
                // Never persist container stdout/stderr for secret-bearing workflow tasks.
                if scope.spec.tags.contains_key(WORKFLOW_SECRETS_TAG) {
                    return self.next_task();
                }
                let defaults = LogLimits::default();
                let limits = LogLimits {
                    max_stream_bytes: defaults.inline_tail_bytes,
                    ..defaults
                };
                self.call(Step::Logs, scope.backend(ComputeRequest::FetchLogs(limits)))
            }
            Task::Check => {
                let result = self.result_now();
                let control = self.control.as_ref().ok_or(IoError::Unfinished)?;
                match result.check_outputs(control.execution_id) {
                    Ok(()) => {
                        self.result = Some(result);
                        self.next_task()
                    }
                    // Success is refused when an output cannot be named exactly.
                    Err(error) => {
                        warn!(job_id = %scope.job_id, error = %error, "Output identity incomplete; failing");
                        let message = format!("output identity incomplete: {error}");
                        self.fail_empty(None, JobError::permanent(message))
                    }
                }
            }
            Task::Report(reason) => {
                let report = SessionReportOperation::new(scope.job_id, scope.token, true, reason);
                self.call(Step::Report, IoCall::child(report))
            }
            Task::Store => {
                if self.result.is_none() {
                    self.result = Some(self.result_now());
                }
                let read = read_job_record(scope.job_id);
                self.call(Step::StoreRecord, IoCall::child(read))
            }
            Task::Table => self.read_receipt(ReceiptFor::Commit),
            Task::Receipt(purpose) => self.read_receipt(purpose),
            Task::Finish(finish) => self.finish(finish),
        }
    }

    fn table_job(&self) -> bool {
        self.scope.spec.table_job.is_some()
    }

    fn read_receipt(&mut self, purpose: ReceiptFor) -> FinalNext {
        let read = receipt_call(self.scope.job_id);
        self.call(Step::Receipt(purpose), read)
    }

    /// A cancel of a table job reads its receipt before it contacts the backend.
    fn cancel(&mut self) -> FinalNext {
        match self.table_job() {
            true => self.read_receipt(ReceiptFor::CancelFirst),
            false => self.stop_attempt(StopFor::Cancel),
        }
    }

    /// Goes on from the receipt read for `purpose`.
    fn receipt_read(&mut self, purpose: ReceiptFor, found: bool) -> FinalNext {
        match (purpose, found) {
            (ReceiptFor::Commit, true) => self.next_task(),
            (ReceiptFor::Commit, false) => {
                let read = read_job_record(self.scope.job_id);
                self.call(Step::TableRecord, IoCall::child(read))
            }
            (ReceiptFor::CancelFirst, false) => self.stop_attempt(StopFor::Cancel),
            // The receipt settles the job with the output record its run stored before the commit.
            (_, true) => {
                let epoch = self.scope.fence.attempt_epoch;
                let read = read_attempt_control(self.scope.job_id, epoch);
                self.call(Step::ReceiptControl, IoCall::child(read))
            }
            (ReceiptFor::Cancelled, false) => self.end_cancelled(),
            (ReceiptFor::Settle, false) => {
                self.park(JobError::retryable("the table job receipt is not readable"))
            }
        }
    }

    fn end_cancelled(&mut self) -> FinalNext {
        let bucket = &self.scope.bucket;
        let result = execution_result(bucket, None, Vec::new(), LogTails::default());
        self.end(RunEnding::Cancel { result })
    }

    /// Commits the table job as the attempt this run holds, on this node.
    fn commit_table(&mut self, record: JobRecord) -> FinalNext {
        let scope = self.scope.clone();
        let Some(job) = scope.spec.table_job.clone() else {
            return self.fail_or_park(JobError::permanent("the run is no table job"));
        };
        let Some(ids) = scope.wiring.serving.map(|(node, realm)| (realm, node)) else {
            return self.park(JobError::retryable("the node serves no realm yet"));
        };
        // The stored result names the exact versions this attempt wrote to its workspace.
        let Some(JobResultPayload::Execution { outputs, .. }) = &self.result else {
            return self.park(JobError::retryable("the table job has no stored outputs"));
        };
        let outputs = (outputs.iter())
            .filter(|output| output.bucket == job.workspace)
            .map(|output| (output.key.clone(), output.version_id))
            .collect();
        let finish = TableFinish {
            job_id: scope.job_id,
            token: scope.token,
            attempt: scope.fence.attempt_epoch,
            created_by: record.created_by,
            job,
            outputs,
        };
        let routing = scope.wiring.routing.clone();
        let commit = FinishTableOperation::new(finish, ids, routing);
        self.call(Step::Table, IoCall::child(commit))
    }

    fn table_committed(&mut self, answer: Result<(), FinishError>) -> FinalNext {
        let job_id = self.scope.job_id;
        match answer {
            Ok(()) => self.next_task(),
            Err(FinishError::Cancelled) => self.stop_attempt(StopFor::Cancel),
            Err(FinishError::ClaimLost) => {
                info!(job_id = %job_id, "Table commit superseded by another attempt");
                Ok(Next::Done(()))
            }
            Err(FinishError::Refused(reason)) => {
                warn!(job_id = %job_id, %reason, "Table commit refused; failing");
                let message = format!("table commit refused: {reason}");
                self.fail_or_park(JobError::permanent(message))
            }
            Err(FinishError::Retry(reason)) => {
                let message = format!("table commit not done: {reason}");
                self.park(JobError::retryable(message))
            }
        }
    }

    fn finish(&mut self, finish: Finish) -> FinalNext {
        let result = match self.result.take() {
            Some(result) => result,
            None => self.result_now(),
        };
        match finish {
            Finish::Fail(error) => self.end(RunEnding::Fail { error, result }),
            Finish::Cancel => self.end(RunEnding::Cancel { result }),
            Finish::AfterCancel => self.end(RunEnding::Complete { result }),
            Finish::Execution => {
                let read = read_job_record(self.scope.job_id);
                self.call(Step::Progress(Box::new(result)), IoCall::child(read))
            }
        }
    }

    /// A cancelled run settles without its outputs; cleanup removes its capture helpers.
    fn cancel_capture(&mut self) -> FinalNext {
        let scope = &self.scope;
        let write = transition_to_cancelling(scope.job_id, scope.token, self.now_ms);
        self.call(Step::CaptureCancelling, IoCall::child(write))
    }

    /// A failed capture of a cancelled run settles it as cancelled instead of retrying it.
    fn capture_failed(&mut self, error: JobError) -> FinalNext {
        if error.kind == JobErrorKind::Retryable {
            warn!(job_id = %self.scope.job_id, error = ?error, "Output capture failed; parking");
            return self.park(error);
        }
        self.fail_empty(Some(0), error)
    }

    fn intent_read(
        &mut self,
        cancel_requested: bool,
        result: Result<AttemptStatus, BackendError>,
    ) -> FinalNext {
        let scope = self.scope.clone();
        let status = match result {
            Ok(status) => status,
            // A missing attempt or an unreachable backend after submit is ambiguous: park it,
            // never requeue.
            Err(error) => {
                let message = format!("attempt unobservable: {error}");
                return self.park(JobError::retryable(message));
            }
        };
        if let Some(started_at_ms) = status.started_at_ms {
            let write = record_attempt_started(scope.job_id, scope.token, started_at_ms);
            let status = Box::new(status);
            self.exit_code = None;
            self.pending_cancel = cancel_requested;
            return self.call(Step::Started(status), IoCall::child(write));
        }
        self.judge(cancel_requested, status)
    }

    fn judge(&mut self, cancel_requested: bool, status: AttemptStatus) -> FinalNext {
        match cancel_requested {
            true => self.cancel(),
            false => self.plan_status(status),
        }
    }

    fn intent_answered(
        &mut self,
        result: IoResult,
        attempt: Result<AttemptStatus, BackendError>,
    ) -> FinalNext {
        let record = match result.child::<Option<JobRecord>, JobMutationError>()? {
            Ok(record) => record,
            Err(error) => return self.park(unreadable(error)),
        };
        let cancel_requested = record.is_some_and(|record| record.cancel_requested);
        self.intent_read(cancel_requested, attempt)
    }

    fn start_recorded(&mut self, result: IoResult, status: AttemptStatus) -> FinalNext {
        match result.child::<JobRecord, JobMutationError>()? {
            Ok(_) => self.judge(self.pending_cancel, status),
            Err(error) => {
                warn!(job_id = %self.scope.job_id, error = %error, "Attempt start evidence write failed");
                Ok(Next::Done(()))
            }
        }
    }

    fn cancelling_written(&mut self, result: IoResult, reason: StopFor) -> FinalNext {
        // A re-entry may already be cancelling, so this write may lose harmlessly.
        let _ = result.child::<JobRecord, JobMutationError>()?;
        let stop = self.scope.backend(ComputeRequest::Cancel);
        self.call(Step::Stop(reason), stop)
    }

    fn stop_answered(&mut self, result: IoResult, reason: StopFor) -> FinalNext {
        let evidence = match compute_answer(result)? {
            ComputeAnswer::Cancelled(evidence) => evidence,
            _ => Err(BackendError::Unavailable("no backend".to_string())),
        };
        match reason {
            // The identity is only needed to record outputs, so the stop comes first.
            StopFor::Cancel => {
                let epoch = self.scope.fence.attempt_epoch;
                let read = read_attempt_control(self.scope.job_id, epoch);
                let step = Step::ControlFirst(Box::new(evidence));
                self.call(step, IoCall::child(read))
            }
            other => self.plan_stopped(other, evidence),
        }
    }

    fn cancel_control_read(
        &mut self,
        result: IoResult,
        evidence: Result<CancelEvidence, BackendError>,
    ) -> FinalNext {
        self.control_read(result)?;
        if self.control.is_none() {
            return self.control_failed();
        }
        self.plan_cancelled(evidence)
    }

    fn export_record_read(&mut self, result: IoResult, until_stop: bool) -> FinalNext {
        match result.child::<Option<JobRecord>, JobMutationError>()? {
            Ok(Some(record)) => {
                let capture = self.scope.capture(&Arc::new(record), until_stop);
                let Some(capture) = capture else {
                    let error = JobError::permanent("output capture needs a net handle");
                    return self.fail_empty(Some(0), error);
                };
                let capture = CaptureOutputsOperation::new(capture);
                let step = Step::Export { until_stop };
                self.call(step, IoCall::child(capture))
            }
            Ok(None) => Ok(Next::Done(())),
            Err(error) => {
                let message = format!("output job lookup failed: {error}");
                self.park(JobError::retryable(message))
            }
        }
    }

    fn export_answered(&mut self, result: IoResult, until_stop: bool) -> FinalNext {
        match result.child::<Captured, JobError>()? {
            Ok(captured) => {
                self.captured = captured.outputs;
                // The kept files are stored as after a success, but no table is made of a part.
                if let Some(error) = captured.excess {
                    (self.plan).retain(|task| !matches!(task, Task::Table | Task::Finish(_)));
                    self.plan.push_back(Task::Finish(Finish::Fail(error)));
                }
                self.next_task()
            }
            // The cancel path itself captures what finished before the cancel.
            Err(error) if !until_stop => {
                info!(job_id = %self.scope.job_id, error = ?error, "Output capture of a cancelled run stopped");
                self.cancel_capture()
            }
            Err(error) => self.call(Step::ExportStops(Box::new(error)), stops_call()),
        }
    }

    fn export_stops_read(&mut self, result: IoResult, error: Box<JobError>) -> FinalNext {
        match result.event()? {
            Event::Job(JobEvent::Stops(stops)) if stops.cancelled => {
                info!(job_id = %self.scope.job_id, error = ?error, "Output capture of a cancelled run stopped");
                self.cancel_capture()
            }
            _ => {
                let read = read_job_record(self.scope.job_id);
                self.call(Step::ExportIntent(error), IoCall::child(read))
            }
        }
    }

    fn export_intent_read(&mut self, result: IoResult, error: JobError) -> FinalNext {
        let record = match result.child::<Option<JobRecord>, JobMutationError>()? {
            Ok(record) => record,
            Err(read) => return self.park(unreadable(read)),
        };
        match record.is_some_and(|record| record.cancel_requested) {
            true => {
                info!(job_id = %self.scope.job_id, error = ?error, "Output capture of a cancelled run stopped");
                self.cancel_capture()
            }
            false => self.capture_failed(error),
        }
    }

    fn capture_cancel_written(&mut self, result: IoResult) -> FinalNext {
        let _ = result.child::<JobRecord, JobMutationError>()?;
        let bucket = &self.scope.bucket;
        let result = execution_result(bucket, Some(0), Vec::new(), LogTails::default());
        self.end(RunEnding::Cancel { result })
    }

    fn control_answered(&mut self, result: IoResult) -> FinalNext {
        self.control_read(result)?;
        if self.control.is_none() {
            return self.control_failed();
        }
        self.next_task()
    }

    fn outputs_collected(&mut self, result: IoResult) -> FinalNext {
        let scope = self.scope.clone();
        match result.child::<Vec<OutputObject>, JobError>()? {
            Ok(outputs) => {
                // A plan with a merge keeps both lists; any other keeps the inventory.
                match self.plan.front() {
                    Some(Task::Merge) => self.inventoried = outputs,
                    _ => self.outputs = outputs,
                }
                self.next_task()
            }
            Err(error) if error.kind == JobErrorKind::Permanent => {
                warn!(job_id = %scope.job_id, bucket = %scope.bucket, error = ?error, "Output inventory failed permanently; failing");
                self.fail_or_park(error)
            }
            Err(error) => {
                warn!(job_id = %scope.job_id, bucket = %scope.bucket, error = ?error, "Output inventory failed; parking");
                self.park(error)
            }
        }
    }

    /// Logs are read only once the result is known, so logs that stay unreadable are noted in
    /// it instead of parking the attempt. The cleanup comes with the terminal write after this.
    fn logs_fetched(&mut self, result: IoResult) -> FinalNext {
        let error = match compute_answer(result)? {
            ComputeAnswer::Logs(Ok(logs)) => {
                self.logs = logs;
                return self.next_task();
            }
            ComputeAnswer::Logs(Err(error)) => error.to_string(),
            ComputeAnswer::NoBackend => "backend unavailable".to_string(),
            ComputeAnswer::NoCompute => "compute unavailable".to_string(),
            _ => {
                return Err(IoError::Unexpected {
                    expected: "ComputeAnswer::Logs",
                    got: "another compute answer",
                });
            }
        };
        self.log_failures += 1;
        let failures = self.log_failures;
        warn!(job_id = %self.scope.job_id, error = %error, failures, "Container log capture failed");
        if failures < LOG_TRIES {
            let wait = Duration::from_millis(retry_delay_ms(failures));
            return self.call(Step::LogsWait, IoCall::Delay(wait));
        }
        self.log_error = Some(error);
        self.next_task()
    }

    fn logs_waited(&mut self, result: IoResult) -> FinalNext {
        match result {
            IoResult::Woke => {
                self.plan.push_front(Task::Logs);
                self.next_task()
            }
            other => Err(IoError::Unexpected {
                expected: "IoResult::Woke",
                got: other.label(),
            }),
        }
    }

    fn report_answered(&mut self, result: IoResult) -> FinalNext {
        let _ = result.child::<(), IoError>()?;
        self.next_task()
    }

    fn store_record_read(&mut self, result: IoResult) -> FinalNext {
        match result.child::<Option<JobRecord>, JobMutationError>()? {
            Ok(Some(record)) => {
                let control = self.control.as_ref().ok_or(IoError::Unfinished)?;
                let Some(JobResultPayload::Execution { outputs, .. }) = &self.result else {
                    return Ok(Next::Done(()));
                };
                let store = StoreOutputsOperation::new(
                    &record,
                    control,
                    outputs,
                    self.scope.wiring.serving,
                    self.now_ms,
                );
                self.call(Step::Store(Arc::new(record)), IoCall::child(store))
            }
            _ => self.park(JobError::retryable("output record job lookup failed")),
        }
    }

    /// A success whose immutable output record is not durable must never be published.
    fn outputs_stored(&mut self, result: IoResult, record: &JobRecord) -> FinalNext {
        match result.child::<[u8; 32], JobError>()? {
            Ok(digest) => {
                if let Some(result) = self.result.as_mut() {
                    name_output_record(result, digest);
                }
                self.next_task()
            }
            Err(error) if error.kind == JobErrorKind::Permanent => {
                let scope = &self.scope;
                warn!(job_id = %scope.job_id, bucket = %scope.bucket, error = ?error, "Output record store failed; failing");
                let bucket = job_bucket(record);
                let logs = LogTails::default();
                let result = execution_result(&bucket, self.exit_code, Vec::new(), logs);
                self.end(RunEnding::Fail { error, result })
            }
            Err(error) => self.park(error),
        }
    }

    fn fail_record_read(&mut self, result: IoResult, error: JobError) -> FinalNext {
        match result.child::<Option<JobRecord>, JobMutationError>()? {
            Ok(Some(record)) => {
                let bucket = job_bucket(&record);
                let logs = LogTails::default();
                let result = execution_result(&bucket, self.exit_code, Vec::new(), logs);
                self.end(RunEnding::Fail { error, result })
            }
            _ => self.park(error),
        }
    }

    fn progress_read(&mut self, result: IoResult, payload: Box<JobResultPayload>) -> FinalNext {
        let record = match result.child::<Option<JobRecord>, JobMutationError>()? {
            Ok(record) => record,
            Err(error) => return self.park(unreadable(error)),
        };
        let progress = record.map_or_else(|| JobProgress::new("phases"), |record| record.progress);
        let success = RunSuccess {
            result: (*payload).clone(),
            progress,
            now_ms: self.now_ms,
            note: self.success_note(),
        };
        let write = complete_execution(self.scope.job_id, self.scope.token, success);
        self.call(Step::Completed(payload), IoCall::child(write))
    }

    fn completion_written(&mut self, result: IoResult, payload: JobResultPayload) -> FinalNext {
        let scope = self.scope.clone();
        match result.child::<ExecutionCompleteOutcome, JobMutationError>()? {
            Ok(ExecutionCompleteOutcome::Completed(record)) => {
                let settle = scope.settle(self.now_ms);
                let announce = AnnounceTerminalOperation::new(record, settle);
                self.call(Step::Last, IoCall::child(announce))
            }
            // A table job is committed by now, so a late cancel settles it as succeeded.
            Ok(ExecutionCompleteOutcome::CancelRequested(_)) if self.table_job() => {
                self.end(RunEnding::Complete { result: payload })
            }
            Ok(ExecutionCompleteOutcome::CancelRequested(_)) => {
                *self = Self::new(scope, FinalizeGoal::Cancel).with_clock(self.now_ms);
                self.stop_attempt(StopFor::Cancel)
            }
            Err(error) => {
                warn!(job_id = %scope.job_id, error = %error, "Execution complete write failed");
                Ok(Next::Done(()))
            }
        }
    }

    fn receipt_control_read(&mut self, result: IoResult) -> FinalNext {
        let read = match result.child::<Option<AttemptControl>, JobMutationError>()? {
            Ok(read) => read,
            Err(error) => return self.park(unreadable(error)),
        };
        let Some(digest) = read.and_then(|control| control.output_record) else {
            return self.park(JobError::retryable(
                "the committed run has no output record",
            ));
        };
        let bucket = &self.scope.bucket;
        let mut result = execution_result(bucket, Some(0), Vec::new(), LogTails::default());
        name_output_record(&mut result, digest);
        self.end(RunEnding::Complete { result })
    }

    fn table_record_read(&mut self, result: IoResult) -> FinalNext {
        match result.child::<Option<JobRecord>, JobMutationError>()? {
            Ok(Some(record)) => self.commit_table(record),
            _ => self.park(JobError::retryable("table job lookup failed")),
        }
    }

    fn settlement_ended(&mut self, result: IoResult) -> FinalNext {
        if let Err(error) = result.child::<(), IoError>()? {
            warn!(job_id = %self.scope.job_id, %error, "Attempt settlement failed");
        }
        Ok(Next::Done(()))
    }

    fn with_clock(mut self, now_ms: u64) -> Self {
        self.now_ms = now_ms;
        self
    }

    /// Keeps the physical execution identity of the fenced attempt, when it is readable.
    fn control_read(&mut self, result: IoResult) -> Result<(), IoError> {
        let read = result.child::<Option<AttemptControl>, JobMutationError>()?;
        self.control_failure = None;
        self.control = match read {
            Ok(Some(control)) if !control.execution_id.is_nil() => Some(control),
            Ok(_) => {
                let error = "attempt control carries no execution identity";
                self.control_failure = Some(JobError::retryable(error));
                None
            }
            Err(error) => {
                let message = format!("attempt control lookup failed: {error}");
                self.control_failure = Some(JobError::retryable(message));
                None
            }
        };
        Ok(())
    }

    /// Without the identity no output can be named exactly, so the attempt is parked.
    fn control_failed(&mut self) -> FinalNext {
        let error = self
            .control_failure
            .take()
            .unwrap_or_else(|| JobError::retryable("attempt control lookup failed"));
        self.park(error)
    }
}

/// One piece of work left before the terminal write.
#[derive(Debug, PartialEq)]
enum Task {
    /// Exports the file outputs; with `until_stop` a job stop ends the export.
    Export {
        until_stop: bool,
    },
    /// Keeps a plugin task's report before any export can see the container's files.
    PluginReport,
    Control,
    Collect,
    Merge,
    Logs,
    Check,
    Report(EndReason),
    Store,
    /// Commits a table job, unless its receipt shows the commit already happened.
    Table,
    /// Reads the receipt of a table job whose run is being cancelled or settled.
    Receipt(ReceiptFor),
    Finish(Finish),
}

/// What a table job's receipt is read for.
#[derive(Clone, Copy, Debug, PartialEq)]
enum ReceiptFor {
    Commit,
    /// A cancel that has not stopped the attempt yet: without a receipt the stop goes on.
    CancelFirst,
    /// A stopped cancelled attempt: a receipt still makes it a success.
    Cancelled,
    /// A recovery that found the receipt first.
    Settle,
}

/// The terminal write that ends the plan.
#[derive(Debug, PartialEq)]
enum Finish {
    /// Success, unless a cancel committed first.
    Execution,
    /// Success of a run whose cancel came too late to stop it.
    AfterCancel,
    Fail(JobError),
    Cancel,
}

#[derive(Debug, PartialEq)]
enum Step {
    /// Reads the job's cancel intent before an attempt result is judged.
    Intent(Box<Result<AttemptStatus, BackendError>>),
    Started(Box<AttemptStatus>),
    Cancelling(StopFor),
    Stop(StopFor),
    ControlFirst(Box<Result<CancelEvidence, BackendError>>),
    ExportRecord {
        until_stop: bool,
    },
    Export {
        until_stop: bool,
    },
    ExportStops(Box<JobError>),
    ExportIntent(Box<JobError>),
    CaptureCancelling,
    Control,
    Collect,
    Logs,
    /// The pause before the logs are read again.
    LogsWait,
    Report,
    StoreRecord,
    Store(Arc<JobRecord>),
    FailRecord(Box<JobError>),
    Progress(Box<JobResultPayload>),
    /// The success write of this result.
    Completed(Box<JobResultPayload>),
    Receipt(ReceiptFor),
    /// The attempt control of a job whose receipt settles it, for its output record.
    ReceiptControl,
    TableRecord,
    Table,
    /// A child that ends the operation.
    Last,
}

/// Why the backend is told to stop the attempt.
#[derive(Clone, Copy, Debug, PartialEq)]
enum StopFor {
    Cancel,
    Session(EndReason),
    Walltime,
}

/// A job row that could not be read is a fault for a later pass, never an absent row.
fn unreadable(error: JobMutationError) -> JobError {
    JobError::retryable(format!("the job record is not readable: {error}"))
}

/// `head` and the note that the logs could not be read, within the stored message bound. The
/// reason is cut from its start; a head that leaves no room for the note stays as it is.
fn logs_note(head: &str, reason: &str) -> String {
    let lead = match head.is_empty() {
        true => NOTE_LEAD.to_string(),
        false => format!("{head}; {NOTE_LEAD}"),
    };
    match MAX_MESSAGE_BYTES.checked_sub(lead.len()) {
        Some(room) => format!("{lead}{}", tail_str(reason, room)),
        None => head.to_string(),
    }
}

/// Name the durable output record on a terminal success result.
fn name_output_record(result: &mut JobResultPayload, digest: [u8; 32]) {
    if let JobResultPayload::Execution { output_digest, .. } = result {
        *output_digest = Some(digest);
    }
}

/// Failure message for a non-zero exit, keeping the exit code readable when the
/// backend detail would not fit the stored message.
pub fn exit_message(code: i32, detail: Option<&str>) -> String {
    let head = format!("container exited with code {code}");
    let Some(detail) = detail.map(str::trim).filter(|text| !text.is_empty()) else {
        return head;
    };
    let room = MAX_MESSAGE_BYTES.saturating_sub(head.len() + 2);
    format!("{head}: {}", tail_str(detail, room))
}

#[cfg(test)]
#[path = "finalize_tests.rs"]
mod call_tests;
