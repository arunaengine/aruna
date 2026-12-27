//! Answers a run's calls about its install's jobs from their work rows, starts the jobs of new
//! work, and keeps the rows in step with the jobs they name.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::PLUGIN_WORK_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::plugin_installs::{InstallState, PluginInstall};
use aruna_core::rows::HeldChange;
use aruna_core::structs::execution::job::family::{JobFamilyId, JobProjection, LogicalJobState};
use aruna_core::structs::execution::job::identity::{JobId, RETENTION_MS};
use aruna_core::structs::execution::job::input::{JobPayload, PluginWorkSpec};
use aruna_core::structs::execution::job::local::{JobRecord, WorkspaceMode};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use aruna_plugin_contract::calls::{ErrorKind, Field, HostError, JobStatus};
use base64::Engine;
use serde_json::Value;
use tracing::warn;
use ulid::Ulid;

use super::check::{CallError, RunScope};
use super::grants::short_path;
use super::held::ReplyShown;
use super::host::steps::AdmitCall;
use super::install::{config_answer, config_call};
use super::rows::{Rows, StoreError, decode, read_call, scan_rows, values};
use super::submit::{PrepareWork, PreparedWork, WORK_ACTIVE, WorkRequest};
use super::task::cancel::CancelTask;
use super::unavailable;
use super::work::calls::JobRow;
use super::work::{
    WorkChange, dedup_key, drop_reserved, install_at, open_works, summary_of, update_work,
    work_scan, work_state,
};
use crate::jobs::lifecycle::family_reads::{FamilyProjectionOperation, FamilyView};
use crate::jobs::records::pages::ServingNode;
use crate::jobs::route::JobRouteError;
use crate::jobs::store::job_calls::{CancelRequestOutcome, set_cancel_requested};
use crate::jobs::store::mutation_error::JobMutationError;
use crate::jobs::store::row_calls::read_job_record;
use crate::jobs::submit::SubmitJobSpec;
use crate::jobs::submit::local::{DedupJobOperation, MintJobOperation, QueueJobOperation};
use aruna_core::install_work::{SendBoundary, Summary, WorkKind, WorkRow, WorkState, work_keys};
use aruna_core::install_work::{TaskRow, task_place};
use aruna_core::job_request::{SubmitJobError, SubmitJobResult};

fn record_call(job: JobId) -> IoCall {
    IoCall::child(read_job_record(job))
}

fn record_answer(result: IoResult) -> Result<Result<Option<JobRecord>, String>, IoError> {
    let record = result.child::<Option<JobRecord>, JobMutationError>()?;
    Ok(record.map_err(|error| error.to_string()))
}

fn cancel_call(job: JobId, now_ms: u64) -> IoCall {
    IoCall::child(set_cancel_requested(job, now_ms))
}

fn call_unavailable(message: impl Into<String>) -> CallError {
    CallError(unavailable(message))
}

/// What job `id` did: from its kept summary once settled, else from its job record.
#[derive(Debug, PartialEq)]
pub struct JobState {
    install: PluginInstall,
    local: NodeId,
    id: String,
    row: Option<Box<WorkRow>>,
    now_ms: u64,
}

impl JobState {
    pub fn new((install, local): (&PluginInstall, NodeId), id: &str) -> Self {
        Self {
            install: install.clone(),
            local,
            id: id.to_string(),
            row: None,
            now_ms: 0,
        }
    }

    fn status(&self, row: &WorkRow, record: Option<&JobRecord>) -> JobStatus {
        let state = work_state(row, record);
        let finished = record.and_then(|record| summary_of(Some(record)));
        let summary = row.summary.clone().or(finished);
        let path = match row.kind {
            WorkKind::Copy | WorkKind::Download => row.target.as_deref(),
            WorkKind::Upload => row.source.as_deref(),
            WorkKind::Recipe => None,
        };
        let place = (&self.install, self.local);
        let mut status = JobStatus {
            id: row.work_id.to_string(),
            kind: kind_name(row.kind).to_string(),
            path: path.map_or_else(String::new, |path| short_path(path, place)),
            state: state.to_string(),
            message: None,
            bytes: None,
            version: None,
            reply_status: None,
            reply_headers: Vec::new(),
            reply_body: None,
            exit_code: None,
            report: None,
        };
        if let Some(summary) = summary {
            fill(&mut status, summary);
        } else if let Some(record) = record {
            status.message = (record.last_error.as_ref()).map(|error| error.message.clone());
        }
        // An upload's answer is kept as soon as it came, before the work settles.
        if let (
            None,
            Some(SendBoundary::Sent {
                status: code,
                reply,
                ..
            }),
        ) = (status.reply_status, &row.boundary)
        {
            answer(&mut status, *code, reply.as_deref());
        }
        status
    }
}

impl Operation for JobState {
    type Output = JobStatus;
    type Error = CallError;

    fn first(&mut self) -> Result<Next<JobStatus>, CallError> {
        Ok(Next::Call(IoCall::child(JobRow::new(
            &self.install,
            &self.id,
        ))))
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn next(&mut self, result: IoResult) -> Result<Next<JobStatus>, CallError> {
        if let Some(row) = self.row.take() {
            if row.kind == WorkKind::Recipe {
                let projected = result.child::<Option<FamilyView>, JobRouteError>()?;
                let projected = projected.ok().flatten();
                let projection = projected.and_then(|(projected, _)| projected.projection);
                let mut status = self.status(&row, None);
                status.state = task_state(projection.as_ref()).to_string();
                return Ok(Next::Done(status));
            }
            let record = record_answer(result)?.map_err(call_unavailable)?;
            return Ok(Next::Done(self.status(&row, record.as_ref())));
        }
        let row = result.child::<WorkRow, CallError>()??;
        match (&row.summary, row.job) {
            // A task's family lives at its holders; the receiver shows its last pulled state.
            (None, Some(alias)) if row.kind == WorkKind::Recipe => {
                self.row = Some(Box::new(row));
                let read = FamilyProjectionOperation::new(alias, self.now_ms);
                // Plugin tasks are submitted as the install account.
                let read = read.for_reader(self.install.account);
                Ok(Next::Call(IoCall::child(read)))
            }
            (None, Some(job)) => {
                self.row = Some(Box::new(row));
                Ok(Next::Call(record_call(job)))
            }
            _ => Ok(Next::Done(self.status(&row, None))),
        }
    }
}

/// The state a task shows from its family's projection.
fn task_state(projection: Option<&JobProjection>) -> &'static str {
    match projection.map(|projection| projection.state) {
        None | Some(LogicalJobState::Queued) => "queued",
        Some(LogicalJobState::Running) => "running",
        Some(LogicalJobState::Indeterminate) => "error",
        Some(LogicalJobState::Succeeded) => "succeeded",
        Some(LogicalJobState::Failed) => "failed",
        Some(LogicalJobState::Cancelled) => "cancelled",
        // The guest state set is fixed by the WIT; a family whose nodes all left never ran.
        Some(LogicalJobState::NotRun) => "unknown",
    }
}

/// Records the job of a reserved work whose submission committed but whose answer was lost; the
/// job is found by the work's dedup key. `None` while no job was submitted.
#[derive(Debug, PartialEq)]
pub(crate) struct ReconcileWork {
    install_id: Ulid,
    work_id: Ulid,
    account: UserId,
    found: Option<JobId>,
}

impl ReconcileWork {
    pub(crate) fn new(install_id: Ulid, row: &WorkRow) -> Self {
        Self::for_work(install_id, row.work_id, row.account)
    }

    pub(crate) fn for_work(install_id: Ulid, work_id: Ulid, account: UserId) -> Self {
        Self {
            install_id,
            work_id,
            account,
            found: None,
        }
    }
}

impl Operation for ReconcileWork {
    type Output = Option<JobId>;
    type Error = StoreError;

    fn first(&mut self) -> Result<Next<Option<JobId>>, StoreError> {
        let key = dedup_key(self.work_id);
        let find = DedupJobOperation::new(self.account, &key);
        Ok(Next::Call(IoCall::child(find)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<JobId>>, StoreError> {
        if let Some(job) = self.found {
            result.child::<Option<WorkRow>, StoreError>()??;
            return Ok(Next::Done(Some(job)));
        }
        let found = result.child::<Option<(JobId, [u8; 32])>, SubmitJobError>()?;
        let found = found.map_err(|error| StoreError::Message(error.to_string()))?;
        let Some((job, _)) = found else {
            return Ok(Next::Done(None));
        };
        self.found = Some(job);
        let change = WorkChange::Dispatched(job);
        let update = update_work((self.install_id, self.work_id), change);
        Ok(Next::Call(IoCall::child(update)))
    }
}

fn reconcile_answer(result: IoResult) -> Result<Result<Option<JobId>, StoreError>, IoError> {
    result.child::<Option<JobId>, StoreError>()
}

#[derive(Debug, PartialEq)]
enum CancelPhase {
    Row,
    Reconcile,
    Cancel,
    Task(Box<WorkRow>),
    Config(JobId, JobFamilyId),
    Family,
}

/// Asks the job of `id` to stop. A job that ended, or whose record is gone, has nothing left to
/// stop; a work whose job is not known yet cannot be stopped yet. A running job sees the request
/// at its next lease renewal.
#[derive(Debug, PartialEq)]
pub struct CancelWork {
    install: PluginInstall,
    id: String,
    now_ms: u64,
    phase: CancelPhase,
}

impl CancelWork {
    pub fn new(install: &PluginInstall, id: &str, now_ms: u64) -> Self {
        Self {
            install: install.clone(),
            id: id.to_string(),
            now_ms,
            phase: CancelPhase::Row,
        }
    }

    fn cancel(&mut self, job: JobId) -> Next<()> {
        self.phase = CancelPhase::Cancel;
        Next::Call(cancel_call(job, self.now_ms))
    }

    /// A task is cancelled through its family; one whose send is not settled cannot stop yet.
    fn cancel_task(&mut self, row: &WorkRow, task: Option<TaskRow>) -> Result<Next<()>, CallError> {
        match (row.state, row.job, task.and_then(|task| task.family)) {
            (WorkState::Dispatched, Some(alias), Some(family)) => {
                self.phase = CancelPhase::Config(alias, family);
                Ok(Next::Call(config_call(self.install.account.realm_id)))
            }
            _ => Err(call_unavailable("the task is not admitted yet")),
        }
    }
}

impl Operation for CancelWork {
    type Output = ();
    type Error = CallError;

    fn first(&mut self) -> Result<Next<()>, CallError> {
        Ok(Next::Call(IoCall::child(JobRow::new(
            &self.install,
            &self.id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, CallError> {
        match std::mem::replace(&mut self.phase, CancelPhase::Row) {
            CancelPhase::Row => {
                let row = result.child::<WorkRow, CallError>()??;
                match (row.state, row.job) {
                    (WorkState::Settled, _) => Ok(Next::Done(())),
                    _ if row.kind == WorkKind::Recipe => {
                        let read =
                            read_call(vec![task_place(self.install.install_id, row.work_id)]);
                        self.phase = CancelPhase::Task(Box::new(row));
                        Ok(Next::Call(read))
                    }
                    (_, Some(job)) => Ok(self.cancel(job)),
                    (_, None) => {
                        self.phase = CancelPhase::Reconcile;
                        let reconcile = ReconcileWork::new(self.install.install_id, &row);
                        Ok(Next::Call(IoCall::child(reconcile)))
                    }
                }
            }
            CancelPhase::Reconcile => match reconcile_answer(result)? {
                Ok(Some(job)) => Ok(self.cancel(job)),
                Ok(None) => Err(call_unavailable("the job is not submitted yet")),
                Err(error) => Err(call_unavailable(error.detail())),
            },
            CancelPhase::Cancel => {
                match result.child::<CancelRequestOutcome, JobMutationError>()? {
                    Ok(_) | Err(JobMutationError::NotFound) => Ok(Next::Done(())),
                    Err(error) => Err(call_unavailable(error.to_string())),
                }
            }
            CancelPhase::Task(row) => {
                let [task] =
                    values::<1>(result).map_err(|error| call_unavailable(error.detail()))?;
                let task = task.map(|bytes| decode::<TaskRow>(&bytes)).transpose();
                let task = task.map_err(|error| call_unavailable(error.detail()))?;
                self.cancel_task(&row, task)
            }
            CancelPhase::Config(alias, family) => {
                let config = config_answer(result);
                let config = config.map_err(|error| call_unavailable(error.to_string()))?;
                let install = &self.install;
                let task = (install.account, alias, family);
                let cancel = CancelTask::new(Arc::new(config), install.receiver, task);
                self.phase = CancelPhase::Family;
                Ok(Next::Call(IoCall::child(cancel)))
            }
            CancelPhase::Family => match result.child::<bool, IoError>()? {
                Ok(true) => Ok(Next::Done(())),
                _ => Err(call_unavailable(
                    "no holder of the task's family accepted the cancel yet",
                )),
            },
        }
    }
}

#[derive(Debug, PartialEq)]
enum SettlePhase {
    Scan,
    Reconcile(Ulid, Ulid),
    Drop,
    Record(Ulid, Ulid),
    Update,
}

/// When a reserved work without a job counts as left behind by a call that could not drop it.
const RESERVED_LEFT_MS: u64 = 10 * 60 * 1000;

/// Keeps the summary of every work whose job finished, so its status outlives the job record;
/// a reserved work first takes the job its dedup key names. Answers how many settled.
#[derive(Debug, PartialEq)]
pub struct SettleWork {
    now_ms: u64,
    /// The installs with a run at work, which may take up a reserved work again.
    busy: BTreeSet<Ulid>,
    rows: VecDeque<(Vec<u8>, Vec<u8>)>,
    settled: usize,
    phase: SettlePhase,
}

impl SettleWork {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms,
            busy: BTreeSet::new(),
            rows: VecDeque::new(),
            settled: 0,
            phase: SettlePhase::Scan,
        }
    }

    /// Drops no work that a run of one of the installs `busy` left without a job.
    pub fn beside(mut self, busy: impl IntoIterator<Item = Ulid>) -> Self {
        self.busy.extend(busy);
        self
    }

    fn advance(&mut self) -> Result<Next<usize>, StoreError> {
        while let Some((key, value)) = self.rows.pop_front() {
            let row: WorkRow = decode(&value)?;
            let Some(install_id) = install_at(&key) else {
                continue;
            };
            // A task settles from its family, never from a local job record.
            if row.kind == WorkKind::Recipe {
                continue;
            }
            match (row.state, row.job) {
                (WorkState::Dispatched, Some(job)) => {
                    self.phase = SettlePhase::Record(install_id, row.work_id);
                    return Ok(Next::Call(record_call(job)));
                }
                (WorkState::Reserved, _) => {
                    self.phase = SettlePhase::Reconcile(install_id, row.work_id);
                    let reconcile = ReconcileWork::new(install_id, &row);
                    return Ok(Next::Call(IoCall::child(reconcile)));
                }
                _ => {}
            }
        }
        Ok(Next::Done(self.settled))
    }
}

impl Operation for SettleWork {
    type Output = usize;
    type Error = StoreError;

    fn first(&mut self) -> Result<Next<usize>, StoreError> {
        Ok(Next::Call(IoCall::child(open_works())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<usize>, StoreError> {
        match std::mem::replace(&mut self.phase, SettlePhase::Update) {
            SettlePhase::Scan => {
                self.rows = result.child::<Rows, StoreError>()??.into();
                self.advance()
            }
            SettlePhase::Reconcile(install_id, work_id) => match reconcile_answer(result)?? {
                Some(job) => {
                    self.phase = SettlePhase::Record(install_id, work_id);
                    Ok(Next::Call(record_call(job)))
                }
                None if !self.busy.contains(&install_id)
                    && work_id.timestamp_ms().saturating_add(RESERVED_LEFT_MS) <= self.now_ms =>
                {
                    self.phase = SettlePhase::Drop;
                    let drop = drop_reserved((install_id, work_id));
                    Ok(Next::Call(IoCall::child(drop)))
                }
                None => self.advance(),
            },
            SettlePhase::Drop => {
                result.child::<bool, StoreError>()??;
                self.advance()
            }
            SettlePhase::Record(install_id, work_id) => {
                let record = record_answer(result)?.map_err(StoreError::Message)?;
                let Some(summary) = summary_of(record.as_ref()) else {
                    return self.advance();
                };
                let change = WorkChange::Settled(Box::new(summary), self.now_ms);
                let update = update_work((install_id, work_id), change);
                Ok(Next::Call(IoCall::child(update)))
            }
            SettlePhase::Update => {
                let changed = result.child::<Option<WorkRow>, StoreError>()??;
                self.settled += usize::from(changed.is_some());
                self.advance()
            }
        }
    }
}

/// A work row of a removed install, on its way out.
#[derive(Debug, PartialEq)]
struct RetiredRow {
    key: Vec<u8>,
    /// The row as it is stored; it goes only while it still is.
    seen: Vec<u8>,
    install_id: Ulid,
    row: WorkRow,
}

#[derive(Debug, PartialEq)]
enum RetirePhase {
    Scan,
    /// Reads the installs again, since the works name one the list lacks.
    Listing,
    Reconcile(Box<RetiredRow>),
    Record(Box<RetiredRow>, JobId),
    Cancel(Box<RetiredRow>, JobId),
    Mark,
    Delete(usize),
}

/// Asks the jobs of removed installs to cancel and deletes their rows once each job is settled
/// and kept; a row stays as long as its cancel was not accepted. Answers how many rows went.
#[derive(Debug, PartialEq)]
pub struct RetireWork {
    realm_id: RealmId,
    kept: Vec<Ulid>,
    now_ms: u64,
    rows: VecDeque<(Vec<u8>, Vec<u8>)>,
    dropped: HeldChange,
    phase: RetirePhase,
}

impl RetireWork {
    pub fn new(config: &RealmConfigDocument, now_ms: u64) -> Self {
        Self {
            realm_id: config.realm_id,
            kept: kept_installs(config),
            now_ms,
            rows: VecDeque::new(),
            dropped: HeldChange::default(),
            phase: RetirePhase::Scan,
        }
    }

    fn drop_row(&mut self, item: RetiredRow) {
        let (key, seen) = (item.key.clone().into(), item.seen.into());
        let keys = work_keys(item.install_id, item.row.work_id, item.key);
        let rows = keys.map(|key| (PLUGIN_WORK_KEYSPACE, Key::from(key)));
        self.dropped
            .held
            .push((PLUGIN_WORK_KEYSPACE, key, Some(seen)));
        self.dropped.deletes.extend(rows);
    }

    /// Reads the job of a row that still names one; a row without a live job goes.
    fn check_job(&mut self, item: RetiredRow) -> Option<Next<usize>> {
        let live = item.row.state != WorkState::Settled;
        let Some(job) = item.row.job.filter(|_| live) else {
            self.drop_row(item);
            return None;
        };
        self.phase = RetirePhase::Record(Box::new(item), job);
        Some(Next::Call(record_call(job)))
    }

    fn advance(&mut self) -> Result<Next<usize>, StoreError> {
        while let Some((key, value)) = self.rows.pop_front() {
            let Some(install_id) = install_at(&key) else {
                continue;
            };
            if self.kept.contains(&install_id) {
                continue;
            }
            let row: WorkRow = decode(&value)?;
            // A task's family is retired by its own submission and cancel rules, never by dedup. A
            // settled row goes here, as the task pass reads only open works.
            if row.kind == WorkKind::Recipe && row.state != WorkState::Settled {
                continue;
            }
            let item = RetiredRow {
                key,
                seen: value,
                install_id,
                row,
            };
            if item.row.state == WorkState::Reserved {
                let reconcile = ReconcileWork::new(install_id, &item.row);
                self.phase = RetirePhase::Reconcile(Box::new(item));
                return Ok(Next::Call(IoCall::child(reconcile)));
            }
            if let Some(next) = self.check_job(item) {
                return Ok(next);
            }
        }
        let dropped = std::mem::take(&mut self.dropped);
        self.phase = RetirePhase::Delete(dropped.held.len());
        Ok(Next::Call(dropped.into_call()))
    }
}

impl Operation for RetireWork {
    type Output = usize;
    type Error = StoreError;

    fn first(&mut self) -> Result<Next<usize>, StoreError> {
        Ok(Next::Call(IoCall::child(scan_rows(work_scan()))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<usize>, StoreError> {
        match std::mem::replace(&mut self.phase, RetirePhase::Mark) {
            RetirePhase::Scan => {
                self.rows = result.child::<Rows, StoreError>()??.into();
                let mut installs = self.rows.iter().filter_map(|(key, _)| install_at(key));
                if installs.all(|install| self.kept.contains(&install)) {
                    return self.advance();
                }
                // An install may have come, with its first work, since the list was read.
                self.phase = RetirePhase::Listing;
                Ok(Next::Call(config_call(self.realm_id)))
            }
            RetirePhase::Listing => {
                let config = config_answer(result);
                let config = config.map_err(|error| StoreError::Message(error.to_string()))?;
                self.kept = kept_installs(&config);
                self.advance()
            }
            RetirePhase::Reconcile(mut item) => {
                match reconcile_answer(result)?? {
                    Some(job) => {
                        (item.row.job, item.row.state) = (Some(job), WorkState::Dispatched);
                        if let Some(next) = self.check_job(*item) {
                            return Ok(next);
                        }
                    }
                    None => self.drop_row(*item),
                }
                self.advance()
            }
            RetirePhase::Record(item, job) => {
                let record = record_answer(result)?.map_err(StoreError::Message)?;
                let Some(record) = record else {
                    self.drop_row(*item);
                    return self.advance();
                };
                // A settled job keeps its outcome; the settle step stores it before the row goes.
                if item.row.cancel || record.is_settled() {
                    return self.advance();
                }
                self.phase = RetirePhase::Cancel(item, job);
                Ok(Next::Call(cancel_call(job, self.now_ms)))
            }
            RetirePhase::Cancel(item, job) => {
                match result.child::<CancelRequestOutcome, JobMutationError>()? {
                    Ok(_) => {
                        let change = WorkChange::Cancelling(job);
                        let ids = (item.install_id, item.row.work_id);
                        return Ok(Next::Call(IoCall::child(update_work(ids, change))));
                    }
                    Err(JobMutationError::NotFound) => self.drop_row(*item),
                    Err(error) => {
                        warn!(%error, "A removed install's plugin work did not accept a cancel");
                    }
                }
                self.advance()
            }
            RetirePhase::Mark => {
                result.child::<Option<WorkRow>, StoreError>()??;
                self.advance()
            }
            // After a change by a dispatch the next pass looks at all of them again.
            RetirePhase::Delete(count) => {
                let dropped = result.child::<bool, IoError>()??;
                Ok(Next::Done(if dropped { count } else { 0 }))
            }
        }
    }
}

fn kept_installs(config: &RealmConfigDocument) -> Vec<Ulid> {
    (config.installs.iter())
        .filter(|install| install.state != InstallState::Removing)
        .map(|install| install.install_id)
        .collect()
}

fn fill(status: &mut JobStatus, summary: Summary) {
    status.message = summary.message;
    status.bytes = summary.bytes;
    status.version = summary.version_id.map(|version| version.to_string());
    if let Some(code) = summary.status {
        answer(status, code, summary.reply.as_deref());
    }
    status.exit_code = summary.exit_code;
    status.report = summary.report;
}

/// The status, headers and body of a kept answer, stored as the broker keeps whole answers; a
/// reply that was too large to keep has no headers or body.
fn answer(status: &mut JobStatus, code: u16, reply: Option<&str>) {
    status.reply_status = Some(code);
    let Some(value) = reply.and_then(|reply| serde_json::from_str::<Value>(reply).ok()) else {
        return;
    };
    let headers = value.get("headers").cloned().unwrap_or(Value::Null);
    let headers: Vec<(String, String)> = serde_json::from_value(headers).unwrap_or_default();
    status.reply_headers = (headers.into_iter())
        .map(|(name, value)| Field { name, value })
        .collect();
    let body = value
        .get("body")
        .and_then(Value::as_str)
        .unwrap_or_default();
    status.reply_body = base64::engine::general_purpose::STANDARD.decode(body).ok();
}

fn kind_name(kind: WorkKind) -> &'static str {
    match kind {
        WorkKind::Copy => "copy",
        WorkKind::Download => "download",
        WorkKind::Upload => "upload",
        WorkKind::Recipe => "task",
    }
}

#[derive(Debug, PartialEq)]
enum StartPhase {
    Prepare,
    Mint(UserId, Box<PluginWorkSpec>),
    Queue(UserId, Ulid, Ulid),
    Record(Ulid),
    Check(Ulid, Ulid, CallError),
    Drop(CallError),
}

/// Starts or finds the work of a request and answers its work id. A refusal before a job exists
/// drops the reserved row, so refused work never stays queued.
#[derive(Debug, PartialEq)]
pub(crate) struct StartWork {
    scope: RunScope,
    request: Option<WorkRequest>,
    now_ms: u64,
    work_id: Ulid,
    serving: ServingNode,
    phase: StartPhase,
}

impl StartWork {
    pub(crate) fn new(
        scope: &RunScope,
        request: WorkRequest,
        (now_ms, work_id): (u64, Ulid),
        serving: ServingNode,
    ) -> Self {
        Self {
            scope: scope.clone(),
            request: Some(request),
            now_ms,
            work_id,
            serving,
            phase: StartPhase::Prepare,
        }
    }

    fn queue(&self, account: UserId, spec: PluginWorkSpec, job_id: JobId) -> QueueJobOperation {
        let submitted = SubmitJobSpec {
            dedup_key: Some(dedup_key(spec.work_id)),
            payload: JobPayload::PluginWork(spec),
            created_by: account,
            owner_node_id: self.scope.local,
            now_ms: self.now_ms,
            retention_ms: RETENTION_MS,
            workspace_mode: WorkspaceMode::default(),
            workspace_bucket: None,
            active_cap: Some(WORK_ACTIVE),
        };
        QueueJobOperation::new(submitted, job_id, self.serving)
    }

    fn check_drop(
        &mut self,
        account: UserId,
        (install_id, work_id): (Ulid, Ulid),
        error: SubmitJobError,
    ) -> Next<Ulid> {
        let check = ReconcileWork::for_work(install_id, work_id, account);
        self.phase = StartPhase::Check(install_id, work_id, submit_error(error));
        Next::Call(IoCall::child(check))
    }
}

fn submit_error(error: SubmitJobError) -> CallError {
    CallError(match error {
        SubmitJobError::ActiveJobLimit { limit } => HostError::new(
            ErrorKind::Limit,
            format!("the install has {limit} unfinished work already"),
        ),
        other => unavailable(other.to_string()),
    })
}

impl Operation for StartWork {
    type Output = Ulid;
    type Error = CallError;

    fn first(&mut self) -> Result<Next<Ulid>, CallError> {
        let request = self.request.take().ok_or(IoError::Unfinished)?;
        let minted = (self.now_ms, self.work_id);
        let prepare = PrepareWork::new(&self.scope, request, minted);
        Ok(Next::Call(IoCall::child(prepare)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Ulid>, CallError> {
        match std::mem::replace(&mut self.phase, StartPhase::Prepare) {
            StartPhase::Prepare => match result.child::<PreparedWork, CallError>()?? {
                PreparedWork::Known(work_id) => Ok(Next::Done(work_id)),
                PreparedWork::Submit { account, spec } => {
                    let dedup = dedup_key(spec.work_id);
                    let (realm_id, local) = (self.scope.realm_id, self.scope.local);
                    let mint = MintJobOperation::new(realm_id, local, Some(&dedup), self.serving);
                    self.phase = StartPhase::Mint(account, spec);
                    Ok(Next::Call(IoCall::child(mint)))
                }
            },
            StartPhase::Mint(account, spec) => {
                let job_id = match result.child::<JobId, SubmitJobError>()? {
                    Ok(job_id) => job_id,
                    Err(error) => {
                        let ids = (spec.install_id, spec.work_id);
                        return Ok(self.check_drop(account, ids, error));
                    }
                };
                self.phase = StartPhase::Queue(account, spec.install_id, spec.work_id);
                let queue = self.queue(account, *spec, job_id);
                Ok(Next::Call(IoCall::child(queue)))
            }
            StartPhase::Queue(account, install_id, work_id) => {
                let queued = match result.child::<SubmitJobResult, SubmitJobError>()? {
                    Ok(queued) => queued,
                    Err(error) => {
                        return Ok(self.check_drop(account, (install_id, work_id), error));
                    }
                };
                self.phase = StartPhase::Record(work_id);
                let change = WorkChange::Dispatched(queued.job_id);
                let update = update_work((install_id, work_id), change);
                Ok(Next::Call(IoCall::child(update)))
            }
            StartPhase::Record(work_id) => {
                let recorded = result.child::<Option<WorkRow>, StoreError>()?;
                recorded.map_err(|error| call_unavailable(error.detail()))?;
                Ok(Next::Done(work_id))
            }
            StartPhase::Check(install_id, work_id, refused) => match reconcile_answer(result)? {
                Ok(Some(_)) => Ok(Next::Done(work_id)),
                Ok(None) => {
                    self.phase = StartPhase::Drop(refused);
                    let drop = drop_reserved((install_id, work_id));
                    Ok(Next::Call(IoCall::child(drop)))
                }
                Err(_) => Err(refused),
            },
            StartPhase::Drop(refused) => {
                if let Err(error) = result.child::<bool, StoreError>()? {
                    warn!(%error, "A refused plugin work kept its row");
                }
                Err(refused)
            }
        }
    }
}

#[derive(Debug, PartialEq)]
enum ReadPhase {
    Admit,
    State(Box<PluginInstall>),
    Row(Box<JobStatus>),
    Shown(Box<JobStatus>),
}

/// The state of the run's job `id`, admitted as a host call. A kept reply comes with it only
/// while [`ReplyShown`] says it may be shown; otherwise the state comes without the reply.
#[derive(Debug, PartialEq)]
pub struct ReadJob {
    scope: RunScope,
    holder: Ulid,
    id: String,
    phase: ReadPhase,
}

impl ReadJob {
    /// The state of job `id` for the run's broker `holder`.
    pub fn new((scope, holder): (&RunScope, Ulid), id: &str) -> Self {
        Self {
            scope: scope.clone(),
            holder,
            id: id.to_string(),
            phase: ReadPhase::Admit,
        }
    }
}

/// A job state without its kept reply.
fn without_reply(mut status: JobStatus) -> JobStatus {
    (status.reply_status, status.reply_body) = (None, None);
    status.reply_headers.clear();
    status
}

impl Operation for ReadJob {
    type Output = JobStatus;
    type Error = CallError;

    fn first(&mut self) -> Result<Next<JobStatus>, CallError> {
        let admit = AdmitCall::new(&self.scope, None);
        Ok(Next::Call(IoCall::child(admit)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<JobStatus>, CallError> {
        match std::mem::replace(&mut self.phase, ReadPhase::Admit) {
            ReadPhase::Admit => {
                let install = result.child::<PluginInstall, CallError>()??;
                let state = JobState::new((&install, self.scope.local), &self.id);
                self.phase = ReadPhase::State(Box::new(install));
                Ok(Next::Call(IoCall::child(state)))
            }
            ReadPhase::State(install) => {
                let status = result.child::<JobStatus, CallError>()??;
                if status.reply_status.is_none() {
                    return Ok(Next::Done(status));
                }
                let row = JobRow::new(&install, &self.id);
                self.phase = ReadPhase::Row(Box::new(status));
                Ok(Next::Call(IoCall::child(row)))
            }
            ReadPhase::Row(status) => {
                let row = result.child::<WorkRow, CallError>()??;
                // A refused check answers the state without the reply.
                let Some(context) = &row.context else {
                    return Ok(Next::Done(without_reply(*status)));
                };
                self.phase = ReadPhase::Shown(status);
                let shown = ReplyShown::new((&self.scope, self.holder), context);
                Ok(Next::Call(IoCall::child(shown)))
            }
            ReadPhase::Shown(status) => match result.child::<bool, CallError>()?? {
                true => Ok(Next::Done(*status)),
                false => Ok(Next::Done(without_reply(*status))),
            },
        }
    }
}

#[cfg(test)]
#[path = "job_work_tests.rs"]
mod tests;
