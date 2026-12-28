//! Runs the tasks of a workflow run: an attempt is answered from the task cache, or runs as one
//! keyed child job, submitted once or adopted after a restart, and read back from the run's area.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod aside;
mod control;
mod pages;
mod spec;
mod stop;

pub use aside::SetAsideOperation;
pub(crate) use aside::{RestoreSideOperation, TakeSideOperation, decode_work};
pub use control::{ControlFilesOperation, TAIL_BYTES};
pub use pages::DirPageOperation;
use spec::job_key;
pub use spec::{child_key, task_key_of, task_number, task_spec};
pub(crate) use spec::{
    image_digest, job_identity, job_origin, named_match, restarted_name, site_tags, split_restarts,
    task_record,
};
pub use stop::StopTasksOperation;

use super::cache::{
    CacheEntry, CacheHit, LookupCacheOperation, StoreCacheOperation, deterministic, task_scope,
};
use super::data::{
    ObjectAccessOperation, STAGING_SCHEME, Target, WriteBody, WriteObjectOperation, address_of,
    address_on, area_of, bucket_answer, file_address, resolve,
};
use super::remote::{FindPartOperation, PartAnswer, reads_parts};
use super::rules::{AddRulesOperation, Carrier, rules_answer};
use super::{RunChange, changed, creator_auth, start_call};
use crate::jobs::lifecycle::admit::here::AcceptedSubmission;
use crate::jobs::lifecycle::family_reads::{FamilyProjectionOperation, FamilyView};
use crate::jobs::lifecycle::fetch::PullFamilyOperation;
use crate::jobs::lifecycle::submit_external::{
    ExternalSubmission, IngressNode, SubmitExternalOperation,
};
use crate::jobs::local_run::{LocalExecutionConfig, LocalExecutionError, LocalRunOperation};
use crate::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
use crate::jobs::records::pages::{PageReadError, SpecInputsOperation};
use crate::jobs::route::JobRouteError;
use crate::jobs::store::mutation_error::JobMutationError;
use crate::jobs::store::row_calls;
use crate::jobs::workflow::outputs::{CONTROL_LIMIT, input_refs};
use crate::workflows::CatalogError;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::NetEffect;
use aruna_core::events::{Event, NetEvent};
use aruna_core::heartbeat::{HeartbeatEffect, HeartbeatEvent, MAX_HEARTBEAT_AGE};
use aruna_core::id::NodeId;
use aruna_core::job_request::{SubmissionScope, SubmitJobError, SubmitJobResult};
use aruna_core::keyspaces::{
    BUCKET_ENCRYPTION_KEYSPACE, RUN_LOG_KEYSPACE, S3_BUCKET_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
    WORKFLOW_TASK_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::family::{
    JobFamilyId, JobProjection, LogicalJobSpec, LogicalJobState,
};
use aruna_core::structs::execution::job::identity::{JobId, JobState, RETENTION_MS};
use aruna_core::structs::execution::job::input::{
    ExecutionSpec, InputSource, OutputDestination, run_area_bucket,
};
use aruna_core::structs::execution::job::local::{
    JobRecord, JobResultPayload, OutputObject, WorkspaceMode,
};
use aruna_core::structs::execution::workflow_run::{
    CacheScope, PrecapturedInput, RunFile, RunState, WorkflowRunRecord, WorkflowTaskRecord,
    dir_page_key, run_key, task_key, waiting_key,
};
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::encryption::BucketEncryption;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::types::Key;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_workflow_contract::host::{
    DirectoryFile, STDOUT_FILE, SavedResults, StartTask, TaskFinished, TaskOutput, WRAPPER_ENDED,
};
use aruna_workflow_contract::{ContractError, HostRpcResult};
use byteview::ByteView;
use pages::{StoredDirPage, page_dir_files};
use spec::{attempt_folder, work_in_bucket, work_prefix};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tracing::warn;

/// How long a task waits between two reads of its child job.
pub const POLL_DELAY: Duration = Duration::from_secs(2);
/// The longest pause before a child refused for quota is sent again.
pub const QUOTA_DELAY_CAP: Duration = Duration::from_secs(60);

/// Encoded remote directory manifest bytes kept inline before spilling to paged rows.
const INLINE_DIR_BYTES: usize = 2 * 1024 * 1024;
/// Encoded JSON budget of one paged remote directory manifest reply.
const DIR_PAGE_BYTES: usize = 1024 * 1024;

/// Such a stop was not meant for the run that goes on, so the engine tries the task again.
const STOPPED_BEFORE: &str = "the task's job was stopped before the run started again";

/// Runs one attempt of a task as a keyed child job and answers the coordinator's `StartTask`
/// when the child ended. A child that already exists for the attempt or in a side row of an
/// earlier start is adopted, never doubled.
#[derive(Debug, PartialEq)]
pub struct RunTaskOperation {
    run: WorkflowRunRecord,
    node: IngressNode,
    routing: NodeRouting,
    /// The features this node's operator turned off.
    disabled: BTreeSet<Feature>,
    request: Box<StartTask>,
    /// The original job name from `StartTask`, before any restart mark or adopted job name.
    base_name: String,
    task_id: u64,
    task_key: String,
    scope: CacheScope,
    placed: Option<Placed>,
    /// The `(occurrence, attempt)` of a taken-over queued side row without a child id yet.
    key_origin: Option<(u64, u32)>,
    /// The `(started_at_ms, finished_at_ms)` kept from an adopted side or stored task row.
    prior_times: Option<(Option<u64>, Option<u64>)>,
    /// The storage rules that the files of the ended child were written with.
    written: Vec<PlacementPolicyRef>,
    /// The inputs that lie in other nodes' parts of split buckets, as those nodes admitted them.
    parts: Vec<PrecapturedInput>,
    /// The task files go into a split bucket, which only the node of the run can write.
    split: bool,
    waits: u32,
    /// How often the files of the ended child could not be read.
    rereads: u32,
    pulls: usize,
    started: bool,
    /// The child comes from an earlier start of the run, and a stop of it does too.
    taken: bool,
    /// The realm or local store removed the child that was adopted.
    pruned: bool,
    now_ms: u64,
    step: TaskStep,
}

#[derive(Debug, PartialEq)]
enum TaskStep {
    Stored,
    Side,
    Lookup,
    Copy(Box<Copying>, RunFile),
    Queued,
    /// The wait of a child its group's quota refused, before the realm's members are read.
    Quota,
    /// The realm config read that names the members whose demand the next submission judges.
    Members,
    /// The members' heartbeats; the fresh ones are the view the next submission judges with.
    Demand,
    /// The copy of the staged file of this place in the request from another node.
    Gather(usize),
    CheckAccess(Box<ExecutionSpec>, Vec<(String, String)>),
    CheckWrite(Box<ExecutionSpec>, Vec<(String, String)>),
    /// Who coordinates the input of this place in the spec.
    Part(Box<ExecutionSpec>, usize),
    CheckEncryption(Box<ExecutionSpec>),
    Submit,
    Adopted(JobId),
    Poll(JobId),
    /// The realm config read that says whether the child's family is still held here.
    Holders(JobId, JobFamilyId),
    Pull(JobId),
    Wait(JobId),
    Started(JobId),
    /// The inputs of the ended child, when its record names them only by their pages.
    Inputs(JobId, Box<ChildSummary>),
    /// The storage rules of those inputs, before the workflow learns what the child made.
    Rules(Box<ChildSummary>),
    Control(Box<ChildSummary>),
    Manifest(Box<(WorkflowTaskRecord, TaskFinished)>),
    Pin(Box<(WorkflowTaskRecord, TaskFinished)>),
    /// The saved result that answers the task waits for its verdict too.
    Reuse(Box<(WorkflowTaskRecord, TaskFinished)>),
    Finished(Box<TaskFinished>),
}

type TaskNext = Result<Next<HostRpcResult>, CatalogError>;
type ManifestWrites = Vec<(&'static str, Key, ByteView)>;

impl Operation for RunTaskOperation {
    type Output = HostRpcResult;
    type Error = CatalogError;

    /// Only the attempt that runs the task writes its rows.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> TaskNext {
        let key = task_key(self.run.run_id, self.task_id);
        self.step = TaskStep::Stored;
        let mut reads = vec![
            (WORKFLOW_TASK_KEYSPACE, key),
            (WORKFLOW_RUN_KEYSPACE, run_key(self.run.run_id)),
        ];
        let own = self.run.task_bucket.is_some();
        let output = self.run.output.as_ref().filter(|_| !own);
        reads.extend(output.map(|output| (S3_BUCKET_KEYSPACE, output.bucket.as_bytes().into())));
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> TaskNext {
        match std::mem::replace(&mut self.step, TaskStep::Queued) {
            TaskStep::Stored => {
                let mut rows = result.values()?.into_iter();
                let stored = (rows.next().flatten())
                    .map(|value| WorkflowTaskRecord::from_bytes(&value))
                    .transpose()?;
                // The task knows nothing that the run reads later, so these rules stay its own.
                if let Some(run) = rows.next().flatten() {
                    self.run.storage_rules = WorkflowRunRecord::from_bytes(&run)?.storage_rules;
                }
                let output = rows.next().flatten();
                let output = output.map(|row| BucketInfo::from_bytes(&row)).transpose()?;
                self.split = output.is_some_and(|output| output.distribution.is_some());
                // A stored row belongs to the current start: adopt its child or keep its job name.
                if let Some(task) = stored
                    && task.attempt == self.request.attempt
                    && let (key, job) = job_identity(&task.task_key)
                    && key == self.task_key
                {
                    if let Some(job_id) = task.child_job_id {
                        if let Some(job) = job {
                            self.use_job_name(job);
                        }
                        self.prior_times = Some((task.started_at_ms, task.finished_at_ms));
                        return self.poll(job_id);
                    }
                    if let Some(job) = job {
                        self.use_job_name(job);
                        let fallback = (task.task_id, task.attempt);
                        self.key_origin = Some(job_origin(self.run.run_id, job, fallback));
                        return self.lookup();
                    }
                }
                if self.run.attempts > 1 {
                    let take = TakeSideOperation::new(
                        self.run.run_id,
                        self.task_key.clone(),
                        self.record(RunState::Queued),
                    )
                    .of_start(self.run.attempts);
                    self.step = TaskStep::Side;
                    return Ok(Next::Call(IoCall::retry(take, &self.task_id.to_be_bytes())));
                }
                self.lookup()
            }
            TaskStep::Side => {
                let taken = result.child::<Option<WorkflowTaskRecord>, CatalogError>()??;
                let Some(side) = taken else {
                    let restarts = self.run.attempts.saturating_sub(1);
                    if restarts > 0 {
                        let marked = restarted_name(&self.base_name, restarts);
                        self.use_job_name(&marked);
                    }
                    return self.lookup();
                };
                if let Some(job) = job_identity(&side.task_key).1 {
                    self.use_job_name(job);
                }
                self.prior_times = Some((side.started_at_ms, side.finished_at_ms));
                self.taken = true;
                match side.child_job_id {
                    Some(job_id) => self.poll(job_id),
                    None => {
                        let fallback = (side.task_id, side.attempt);
                        let origin = job_origin(self.run.run_id, &self.request.name, fallback);
                        self.key_origin = Some(origin);
                        self.gather()
                    }
                }
            }
            TaskStep::Lookup => match result.child::<Option<CacheHit>, CatalogError>()? {
                Ok(hit) => self.found(hit),
                Err(error) => {
                    warn!(%error, run = %self.run.run_id, "the task cache was not read");
                    self.queue()
                }
            },
            TaskStep::Copy(copying, file) => self.copied(*copying, file, result),
            TaskStep::Pin(parts) => self.pinned(*parts, result),
            TaskStep::Reuse(parts) => {
                result.done()?;
                self.reused(*parts)
            }
            TaskStep::Queued => {
                if !matches!(result, IoResult::Woke) {
                    changed(result)?;
                }
                self.gather()
            }
            TaskStep::Gather(index) => self.gathered(index, result),
            TaskStep::Quota => match result {
                IoResult::Woke => self.read_members(),
                other => Err(IoError::Unexpected {
                    expected: "IoResult::Woke",
                    got: other.label(),
                }
                .into()),
            },
            TaskStep::Members => self.ask_peers(result),
            TaskStep::Demand => self.refresh_view(result),
            TaskStep::CheckAccess(spec, pending) => match bucket_answer(result) {
                Ok(_) => self.check_access(spec, pending),
                Err(CatalogError::Forbidden | CatalogError::NotFound) => {
                    self.refuse("the run's creator may not read a task input".into(), false)
                }
                Err(error) => Err(error),
            },
            TaskStep::CheckWrite(spec, pending) => self.write_checked(spec, pending, result),
            TaskStep::Part(spec, index) => self.part_found(spec, index, result),
            TaskStep::CheckEncryption(spec) => {
                for row in result.values()? {
                    let settings = BucketEncryption::from_row(row.as_deref())
                        .map_err(|error| CatalogError::Storage(error.to_string()))?;
                    if settings.is_encrypted() {
                        return self.refuse(
                            "encrypted inputs require a protected workflow run".into(),
                            false,
                        );
                    }
                }
                self.submit_spec(*spec)
            }
            TaskStep::Submit => self.submitted(result),
            TaskStep::Adopted(job_id) | TaskStep::Started(job_id) => {
                changed(result)?;
                self.poll(job_id)
            }
            TaskStep::Wait(job_id) => match result {
                IoResult::Woke => self.poll(job_id),
                other => Err(IoError::Unexpected {
                    expected: "IoResult::Woke",
                    got: other.label(),
                }
                .into()),
            },
            TaskStep::Poll(job_id) => self.polled(job_id, result),
            TaskStep::Holders(job_id, family) => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                // An unread config leaves the records here as they are until the next poll.
                let Ok(config) = config else {
                    return self.wait(job_id);
                };
                self.pull(job_id, family, &config)
            }
            TaskStep::Pull(job_id) => {
                result.child::<(), IoError>()??;
                self.wait(job_id)
            }
            TaskStep::Inputs(job_id, summary) => {
                match result.child::<LogicalJobSpec, PageReadError>()? {
                    Ok(spec) => self.take_rules(summary, &spec),
                    Err(error) => {
                        warn!(%error, run = %self.run.run_id, "a child job's inputs could not be read; waiting");
                        self.wait(job_id)
                    }
                }
            }
            TaskStep::Rules(summary) => match rules_answer(result) {
                Ok(rules) => {
                    self.run.storage_rules = rules;
                    self.read_control(*summary)
                }
                Err(CatalogError::StorageRules(reason)) => self.refuse(reason, false),
                Err(error) => Err(error),
            },
            TaskStep::Control(summary) => {
                match result.child::<BTreeMap<String, Vec<u8>>, CatalogError>()? {
                    // A failed job has no result to wait for.
                    Err(CatalogError::Unavailable(_)) if summary.failed => {
                        self.collected(*summary, BTreeMap::new())
                    }
                    Err(CatalogError::Unavailable(error)) => self.reread(summary.job_id, &error),
                    files => self.collected(*summary, files?),
                }
            }
            TaskStep::Manifest(parts) => {
                result.done()?;
                let (task, finished) = *parts;
                if finished.accepted_code.is_none() {
                    return self.keep(task, finished);
                }
                self.change(task, TaskStep::Finished(Box::new(finished)))
            }
            TaskStep::Finished(finished) => {
                changed(result)?;
                Ok(Next::Done(HostRpcResult::TaskFinished(finished)))
            }
        }
    }
}

impl RunTaskOperation {
    pub fn new(run: WorkflowRunRecord, node: IngressNode, request: Box<StartTask>) -> Self {
        let task_key = task_key_of(&request.task_key_seed);
        let scope = task_scope(&run, &request);
        let base_name = request.name.clone();
        let task_id = task_number(&request);
        Self {
            run,
            node,
            routing: NodeRouting::default(),
            disabled: BTreeSet::new(),
            request,
            base_name,
            task_id,
            task_key,
            scope,
            placed: None,
            key_origin: None,
            split: false,
            prior_times: None,
            written: Vec::new(),
            parts: Vec::new(),
            waits: 0,
            rereads: 0,
            pulls: 0,
            started: false,
            taken: false,
            pruned: false,
            now_ms: 0,
            step: TaskStep::Stored,
        }
    }

    /// The node's routing, which a copy of a foreign cache hit writes with.
    pub fn routing(mut self, routing: NodeRouting) -> Self {
        self.routing = routing;
        self
    }

    /// Refuses the task's run where this node's operator turned runs off.
    pub fn disabled(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled = disabled;
        self
    }

    fn record(&self, state: RunState) -> WorkflowTaskRecord {
        let mut task = task_record(&self.run, &self.request, &self.task_key, state);
        if let Some(placed) = &self.placed {
            task.node_id = Some(placed.node_id);
            task.mode = Some(placed.mode.to_owned());
            task.staged_bytes = Some(placed.staged_bytes);
        }
        task
    }

    fn use_job_name(&mut self, name: &str) {
        self.request.task_id = Some(self.task_id);
        self.request.name = name.to_owned();
    }

    /// Asks for a result that may answer the attempt. No verdict on the attempt before means that
    /// only the way to its result failed; a retry that the workflow orders is a `Replace`.
    fn lookup(&mut self) -> TaskNext {
        if self.request.saved_results != SavedResults::Use {
            return self.queue();
        }
        let (run, attempt) = (&self.run, self.request.attempt);
        let mut lookup = LookupCacheOperation::new(run, self.scope, &self.task_key);
        if attempt > 1 {
            let row = waiting_key(run.run_id, run.attempts, self.task_id, attempt - 1);
            lookup = lookup.waiting(row);
        }
        self.step = TaskStep::Lookup;
        Ok(Next::Call(IoCall::child(lookup)))
    }

    /// Queues the attempt for a child job, as no cached result can answer it.
    fn queue(&mut self) -> TaskNext {
        if self.pruned {
            let restarts = self
                .run
                .attempts
                .saturating_sub(1)
                .max(split_restarts(&self.request.name).1 + 1);
            let marked = restarted_name(&self.base_name, restarts);
            self.use_job_name(&marked);
            self.key_origin = None;
            self.prior_times = None;
            self.placed = None;
            (self.taken, self.started) = (false, false);
            let task = self.record(RunState::Queued);
            self.step = TaskStep::Queued;
            let change = RunChange::ReplaceTask(Box::new(task));
            return Ok(Next::Call(start_call(
                self.run.run_id,
                Some(self.run.attempts),
                vec![change],
            )));
        }
        let task = self.record(RunState::Queued);
        self.change(task, TaskStep::Queued)
    }

    /// Whether a later task may read what this one prints.
    fn prints(&self) -> bool {
        let mut expected = self.request.expected_outputs.iter();
        expected.any(|output| output.pattern == STDOUT_FILE)
    }

    fn found(&mut self, hit: Option<CacheHit>) -> TaskNext {
        let prints = self.prints();
        let whole = |file: &RunFile| file.name == STDOUT_FILE;
        // An older saved result has only the end of a long standard output.
        let cut = |hit: &CacheHit| {
            prints
                && hit.record.stdout_tail.len() as u64 >= TAIL_BYTES
                && !hit.record.outputs.iter().any(whole)
        };
        let Some(hit) = hit.filter(|hit| !cut(hit)) else {
            return self.queue();
        };
        if !hit.foreign {
            let outputs = hit.record.outputs.clone();
            return self.reuse(&hit, outputs);
        }
        let pending = hit.record.outputs.iter().rev().cloned().collect();
        let copying = Copying {
            hit,
            pending,
            copied: Vec::new(),
        };
        self.copy_next(copying)
    }

    /// Copies the next output of a foreign hit to where this attempt would have written it.
    fn copy_next(&mut self, mut copying: Copying) -> TaskNext {
        let Some(file) = copying.pending.pop() else {
            let outputs = std::mem::take(&mut copying.copied);
            return self.reuse(&copying.hit, outputs);
        };
        let target = attempt_folder(&self.run, &self.request.name).map(|(bucket, folder)| {
            let key = match file.name.strip_prefix('/') {
                Some(absolute) => format!("{folder}control/root/{absolute}"),
                None => format!("{folder}work/{}", file.name),
            };
            Target {
                bucket,
                key,
                version: None,
                owned: true,
                node: None,
            }
        });
        let version = (file.version_id.as_deref()).and_then(|version| version.parse().ok());
        let (Some(target), Some(bucket), Some(key)) =
            (target, file.bucket.clone(), file.key.clone())
        else {
            return self.queue();
        };
        let source = Target {
            bucket,
            key,
            version,
            owned: false,
            node: file.node_id,
        };
        let write = WriteObjectOperation::new(
            (self.run.clone(), self.run.node_id),
            self.routing.clone(),
            target,
            WriteBody::Copy(source),
        );
        self.step = TaskStep::Copy(Box::new(copying), file);
        Ok(Next::Call(IoCall::child(write)))
    }

    fn copied(&mut self, mut copying: Copying, file: RunFile, result: IoResult) -> TaskNext {
        let receipt = match result.child::<HostRpcResult, CatalogError>()? {
            Ok(HostRpcResult::UploadAck {
                receipt: Some(receipt),
                ..
            }) => receipt,
            // A copy that fails leaves the hit unused; the task runs as if nothing was cached.
            other => {
                warn!(run = %self.run.run_id, task = %self.request.name, ?other, "a cached output was not copied");
                return self.queue();
            }
        };
        let target = resolve(&self.run, &receipt.address).ok();
        copying.copied.push(RunFile {
            name: file.name,
            bucket: target.as_ref().map(|target| target.bucket.clone()),
            key: target.map(|target| target.key),
            version_id: receipt.version,
            node_id: Some(self.run.node_id),
            size: Some(receipt.size),
            digest: file.digest,
        });
        self.copy_next(copying)
    }

    /// Answers the attempt with a cached result. The task record and its events name only the
    /// outputs this run reads, never the run, group or user that made them.
    fn reuse(&mut self, hit: &CacheHit, outputs: Vec<RunFile>) -> TaskNext {
        // One of a task that printed nothing has the log of the container in place of that.
        let tail = &hit.record.stdout_tail;
        let stdout_tail = match tail.trim_ascii_end().ends_with(WRAPPER_ENDED.as_bytes()) {
            true => Vec::new(),
            false => tail.clone(),
        };
        let mut task = self.record(RunState::Succeeded);
        // A result that still waits for its verdict comes from a job of this start.
        task.cached = !hit.record.scope_namespace.is_empty();
        task.exit_code = Some(hit.record.exit_code);
        let (prior_start, prior_end) = self.prior_times.unwrap_or((None, None));
        task.started_at_ms = prior_start.or(Some(self.now_ms));
        task.finished_at_ms = prior_end.or(Some(self.now_ms));
        task.stdout_tail = stdout_tail.clone();
        task.stderr_tail = hit.record.stderr_tail.clone();
        let answered = (outputs.iter())
            .filter_map(|file| {
                Some(TaskOutput {
                    path: file.name.clone(),
                    directory: false,
                    address: file_address(self.run.node_id, file)?,
                    digest: None,
                    size: file.size.unwrap_or_default(),
                    files: Vec::new(),
                    files_token: None,
                })
            })
            .collect();
        task.outputs = outputs;
        let finished = TaskFinished {
            exit_code: Some(hit.record.exit_code),
            outputs: answered,
            stdout_tail,
            stderr_tail: hit.record.stderr_tail.clone(),
            ..TaskFinished::default()
        };
        let (run, attempt) = (&self.run, self.request.attempt);
        let row = waiting_key(run.run_id, run.attempts, self.task_id, attempt);
        let value = ByteView::from(hit.record.to_bytes()?);
        self.step = TaskStep::Reuse(Box::new((task, finished)));
        Ok(Next::Call(IoCall::Write(vec![(
            RUN_LOG_KEYSPACE,
            row,
            value,
        )])))
    }

    fn reused(&mut self, (task, finished): (WorkflowTaskRecord, TaskFinished)) -> TaskNext {
        if self.pruned {
            self.step = TaskStep::Finished(Box::new(finished));
            let change = RunChange::ReplaceTask(Box::new(task));
            return Ok(Next::Call(start_call(
                self.run.run_id,
                Some(self.run.attempts),
                vec![change],
            )));
        }
        self.change(task, TaskStep::Finished(Box::new(finished)))
    }

    /// Keeps the result of a successful attempt until the workflow accepts or refuses it, with its
    /// outputs pinned to the versions it wrote.
    fn keep(&mut self, task: WorkflowTaskRecord, finished: TaskFinished) -> TaskNext {
        let entry = CacheEntry {
            task_key: self.task_key.clone(),
            outputs: task.outputs.clone(),
            stdout_tail: task.stdout_tail.clone(),
            stderr_tail: task.stderr_tail.clone(),
            deterministic: deterministic(&self.request),
            has_secrets: !self.request.secret_placeholders.is_empty(),
            storage_rules: self.written.clone(),
        };
        let attempt = (self.task_id, self.request.attempt);
        let mut store = StoreCacheOperation::new(&self.run, attempt, entry);
        if self.request.saved_results == SavedResults::Ignore {
            store = store.unsaved();
        }
        self.step = TaskStep::Pin(Box::new((task, finished)));
        Ok(Next::Call(IoCall::child(store)))
    }

    fn pinned(
        &mut self,
        (mut task, mut finished): (WorkflowTaskRecord, TaskFinished),
        result: IoResult,
    ) -> TaskNext {
        match result.child::<Vec<RunFile>, CatalogError>()? {
            Ok(pinned) => {
                for output in &mut finished.outputs {
                    if output.directory {
                        continue;
                    }
                    let file = pinned.iter().find(|file| file.name == output.path);
                    if let Some(file) = file.filter(|file| file.version_id.is_some()) {
                        if let Some(address) = file_address(self.run.node_id, file) {
                            output.address = address;
                        }
                        output.size = file.size.unwrap_or(output.size);
                    }
                }
                task.outputs = pinned;
            }
            Err(error) => {
                warn!(%error, run = %self.run.run_id, task = %self.request.name, "a task result was not cached");
            }
        }
        self.change(task, TaskStep::Finished(Box::new(finished)))
    }

    fn change(&mut self, task: WorkflowTaskRecord, step: TaskStep) -> TaskNext {
        self.step = step;
        let change = RunChange::Task(Box::new(task));
        Ok(Next::Call(start_call(
            self.run.run_id,
            Some(self.run.attempts),
            vec![change],
        )))
    }

    /// Ends the attempt without a child: the coordinator decides whether to try again.
    fn refuse(&mut self, error: String, retryable: bool) -> TaskNext {
        let mut task = self.record(RunState::Failed);
        task.error = Some(error.clone());
        task.finished_at_ms = Some(self.now_ms);
        let finished = TaskFinished {
            error: Some(error),
            retryable,
            ..TaskFinished::default()
        };
        self.change(task, TaskStep::Finished(Box::new(finished)))
    }

    /// Copies the next staged file that lies on another node here before the child is submitted,
    /// which reads there only with a grant that the run took when it started.
    fn gather(&mut self) -> TaskNext {
        let run = &self.run;
        let away = (self.request.staged_files.iter().enumerate()).find_map(|(index, file)| {
            let source = resolve(run, file.address.as_deref()?).ok()?;
            source.remote(run.node_id).map(|_| (index, source))
        });
        let Some((index, source)) = away else {
            return self.submit();
        };
        let place = format!("{STAGING_SCHEME}{}/away-{index}", self.request.name);
        let target = match resolve(run, &place) {
            Ok(target) => target,
            Err(error) => return self.refuse(error.to_string(), false),
        };
        let write = WriteObjectOperation::new(
            (run.clone(), run.node_id),
            self.routing.clone(),
            target,
            WriteBody::Copy(source),
        );
        self.step = TaskStep::Gather(index);
        Ok(Next::Call(IoCall::child(write)))
    }

    fn gathered(&mut self, index: usize, result: IoResult) -> TaskNext {
        match result.child::<HostRpcResult, CatalogError>()?? {
            HostRpcResult::UploadAck {
                receipt: Some(receipt),
                ..
            } => {
                self.request.staged_files[index].address = Some(receipt.address);
                self.gather()
            }
            HostRpcResult::Failed(error) => {
                let retryable = matches!(error, ContractError::Internal { .. });
                self.refuse(error.to_string(), retryable)
            }
            _ => Err(crate::workflows::unexpected("HostRpcResult::UploadAck")),
        }
    }

    fn submit(&mut self) -> TaskNext {
        let mut spec = match task_spec(&self.run, &self.request, &self.task_key) {
            Ok(spec) => spec,
            Err(error) => return self.refuse(error.to_string(), false),
        };
        if self.split {
            spec.target_node_id = Some(self.run.node_id);
        }
        if self.run.path_restrictions.is_some() {
            let local = self.run.node_id;
            let area = area_of(&self.run);
            let mut checks = Vec::new();
            for item in &spec.inputs {
                let InputSource::S3 { bucket, key, .. } = &item.source else {
                    continue;
                };
                if item.source_node_id.is_some_and(|node| node != local) {
                    return self.refuse(
                        "a restricted run may not read inputs from another node".into(),
                        false,
                    );
                }
                let owned = area
                    .as_ref()
                    .is_some_and(|(ab, ap)| ab == bucket && key.starts_with(ap));
                if !owned {
                    checks.push((bucket.clone(), key.clone()));
                }
            }
            return self.check_access(Box::new(spec), checks);
        }
        self.parts.clear();
        self.find_part(Box::new(spec), 0)
    }

    /// Asks who coordinates the next input from the one at `from` on.
    fn find_part(&mut self, spec: Box<ExecutionSpec>, from: usize) -> TaskNext {
        let local = self.run.node_id;
        let mut inputs = spec.inputs.iter().enumerate().skip(from);
        let next = inputs.find_map(|(index, input)| match &input.source {
            InputSource::S3 {
                bucket,
                key,
                version_id,
            } if input.source_node_id.is_none_or(|node| node == local) => {
                let version = version_id.as_deref().and_then(|text| text.parse().ok());
                Some((index, resolve(&self.run, &address_of(bucket, key, version))))
            }
            _ => None,
        });
        let Some((index, target)) = next.filter(|_| reads_parts(&self.run)) else {
            return self.check_encryption(spec);
        };
        let target = target.map_err(|error| CatalogError::Invalid(error.to_string()))?;
        self.step = TaskStep::Part(spec, index);
        let find = FindPartOperation::new(creator_auth(&self.run), local, target);
        Ok(Next::Call(IoCall::child(find.described())))
    }

    /// Lets the child read the input only at the node that coordinates it, at the version found.
    fn part_found(
        &mut self,
        mut spec: Box<ExecutionSpec>,
        index: usize,
        result: IoResult,
    ) -> TaskNext {
        let input = &mut spec.inputs[index];
        let InputSource::S3 {
            bucket,
            key,
            version_id,
        } = &mut input.source
        else {
            return Err(IoError::Unfinished.into());
        };
        let (pin_bucket, pin_key) = (bucket.clone(), key.clone());
        match result.child::<PartAnswer, CatalogError>()?? {
            PartAnswer::Here | PartAnswer::There(..) => {}
            PartAnswer::Missing => {
                let address = address_of(bucket, key, None);
                return self.refuse(format!("the file {address} does not exist"), false);
            }
            PartAnswer::Described(captured) => {
                *version_id = Some(captured.version_id.to_string());
                input.source_node_id = Some(captured.source_node_id);
                self.parts.push(PrecapturedInput {
                    pin_node_id: captured.source_node_id,
                    pin_bucket,
                    pin_key,
                    pin_version_id: captured.version_id,
                    resolved: input.clone(),
                    captured: *captured,
                });
            }
            PartAnswer::Ruled(error) => {
                let retryable = matches!(error, CatalogError::Unavailable(_));
                return self.refuse(error.to_string(), retryable);
            }
            PartAnswer::Refused(error) => {
                let retryable = matches!(error, ContractError::Internal { .. });
                return self.refuse(error.to_string(), retryable);
            }
        }
        self.find_part(spec, index + 1)
    }

    fn check_access(
        &mut self,
        spec: Box<ExecutionSpec>,
        mut pending: Vec<(String, String)>,
    ) -> TaskNext {
        let Some((bucket, key)) = pending.pop() else {
            let writes = output_paths(&spec);
            return self.check_write(spec, writes);
        };
        let access = ObjectAccessOperation::new(
            &creator_auth(&self.run),
            self.run.node_id,
            (&bucket, &key),
            Permission::READ,
        );
        self.step = TaskStep::CheckAccess(spec, pending);
        Ok(Next::Call(IoCall::child(access)))
    }

    /// The child writes below the run's output prefix, which the creator's restrictions may not
    /// reach, so each S3 output of a restricted run is checked as the creator first.
    fn check_write(
        &mut self,
        spec: Box<ExecutionSpec>,
        mut pending: Vec<(String, String)>,
    ) -> TaskNext {
        let Some((bucket, key)) = pending.pop() else {
            return self.check_encryption(spec);
        };
        let writer = Some(OutputWriter::submitter(creator_auth(&self.run)));
        let scope = (self.run.group_id, self.run.node_id);
        let access = OutputAccessOperation::new(writer, scope, &bucket).with_key(&key);
        self.step = TaskStep::CheckWrite(spec, pending);
        Ok(Next::Call(IoCall::child(access)))
    }

    /// A denied write ends the attempt for good; a check that decided nothing, like an unread
    /// policy, lets the coordinator try again, as the child's own submission would.
    fn write_checked(
        &mut self,
        spec: Box<ExecutionSpec>,
        pending: Vec<(String, String)>,
        result: IoResult,
    ) -> TaskNext {
        let error = match result.child::<BucketInfo, OutputAccessError>()? {
            Ok(_) => return self.check_write(spec, pending),
            Err(OutputAccessError::Io(error)) => return Err(error.into()),
            Err(error) => SubmitJobError::from(error),
        };
        self.refuse(error.to_string(), retryable_refusal(&error))
    }

    fn check_encryption(&mut self, spec: Box<ExecutionSpec>) -> TaskNext {
        if self.run.protected {
            return self.submit_spec(*spec);
        }
        let local = self.run.node_id;
        let area = area_of(&self.run);
        let mut buckets: Vec<String> = spec
            .inputs
            .iter()
            .filter_map(|item| match &item.source {
                InputSource::S3 { bucket, key, .. }
                    if item.source_node_id.is_none_or(|n| n == local)
                        && !area
                            .as_ref()
                            .is_some_and(|(ab, ap)| ab == bucket && key.starts_with(ap)) =>
                {
                    Some(bucket.clone())
                }
                _ => None,
            })
            .collect();
        buckets.sort_unstable();
        buckets.dedup();
        if buckets.is_empty() {
            return self.submit_spec(*spec);
        }
        let rows = buckets
            .into_iter()
            .map(|bucket| (BUCKET_ENCRYPTION_KEYSPACE, Key::from(bucket.into_bytes())))
            .collect();
        self.step = TaskStep::CheckEncryption(spec);
        Ok(Next::Call(IoCall::Read(rows)))
    }

    fn submit_spec(&mut self, spec: ExecutionSpec) -> TaskNext {
        let origin = (self.key_origin).unwrap_or((self.task_id, self.request.attempt));
        let name = &self.request.name;
        let key = job_key(self.run.run_id, &self.task_key, origin, name);
        if self.run.local_only {
            let local = LocalRunOperation::new(
                LocalExecutionConfig {
                    spec,
                    owner: self.run.created_by,
                    node_id: self.run.node_id,
                    idempotency_key: Some(key),
                    workspace_mode: WorkspaceMode::None,
                    retention_ms: RETENTION_MS,
                },
                None,
            )
            .with_disabled(self.disabled.clone())
            .with_writer(Some(OutputWriter::submitter(creator_auth(&self.run))));
            self.step = TaskStep::Submit;
            return Ok(Next::Call(IoCall::child(local)));
        }
        let submission = ExternalSubmission {
            spec,
            created_by: self.run.created_by,
            scope: SubmissionScope::Keyed(key),
            workspace_mode: WorkspaceMode::None,
            workspace_bucket: None,
            retention_ms: RETENTION_MS,
            auth_token: None,
        };
        let mut node = self.node.clone();
        node.now_ms = self.now_ms.max(node.now_ms);
        // The run's creator, session included, is the submitter whose session the child keeps.
        let writer = Some(OutputWriter::submitter(creator_auth(&self.run)));
        let parts = self.parts.iter().chain(&self.run.captured_remote);
        // Without a caller's token only a holder admits the child, so it takes a family this node
        // holds, if any, and this node admits, polls and cancels it itself.
        let submit = SubmitExternalOperation::new(submission, Some(node))
            .with_precaptured(parts.cloned().collect())
            .with_path_restrictions(self.run.path_restrictions.clone())
            .with_disabled(self.disabled.clone())
            .disallow_encrypted(!self.run.protected)
            .with_writer(writer)
            .local_family(true);
        self.step = TaskStep::Submit;
        Ok(Next::Call(IoCall::child(submit)))
    }

    fn submitted(&mut self, result: IoResult) -> TaskNext {
        if self.run.local_only {
            return self.submitted_local(result);
        }
        let job_id = match result.child::<AcceptedSubmission, SubmitJobError>()? {
            Ok(accepted) => accepted.job_id,
            // Another attempt of this node submitted the child already; it is the same task.
            Err(SubmitJobError::JobPlanConflict { existing_job_id }) => existing_job_id,
            Err(SubmitJobError::QuotaDenied(denied)) if denied.requested <= denied.limit => {
                // Demand frees up as other jobs end; a request above the limit itself never fits.
                self.waits += 1;
                let delay = POLL_DELAY.saturating_mul(1 << self.waits.min(5));
                warn!(run = %self.run.run_id, task = %self.request.name, %denied, "waiting for quota");
                self.step = TaskStep::Quota;
                return Ok(Next::Call(IoCall::Delay(delay.min(QUOTA_DELAY_CAP))));
            }
            Err(error) => return self.refuse(error.to_string(), retryable_refusal(&error)),
        };
        let mut task = self.record(RunState::Queued);
        task.child_job_id = Some(job_id);
        self.change(task, TaskStep::Adopted(job_id))
    }

    fn submitted_local(&mut self, result: IoResult) -> TaskNext {
        let job_id = match result.child::<SubmitJobResult, LocalExecutionError>()? {
            Ok(submitted) => submitted.job_id,
            Err(LocalExecutionError::Submit(SubmitJobError::JobPlanConflict {
                existing_job_id,
            })) => existing_job_id,
            Err(LocalExecutionError::Submit(SubmitJobError::ActiveJobLimit { limit })) => {
                self.waits += 1;
                let delay = POLL_DELAY.saturating_mul(1 << self.waits.min(5));
                warn!(run = %self.run.run_id, task = %self.request.name, limit, "waiting for local slot");
                self.step = TaskStep::Queued;
                return Ok(Next::Call(IoCall::Delay(delay.min(QUOTA_DELAY_CAP))));
            }
            Err(LocalExecutionError::Submit(error)) => {
                return self.refuse(error.to_string(), retryable_refusal(&error));
            }
            Err(
                error @ (LocalExecutionError::NotADevice
                | LocalExecutionError::NotOwner
                | LocalExecutionError::Unsupported(_)
                | LocalExecutionError::Refused(_)
                | LocalExecutionError::InputNotLocal { .. }
                | LocalExecutionError::InputRefused { .. }),
            ) => return self.refuse(error.to_string(), false),
            Err(error) => return self.refuse(error.to_string(), true),
        };
        let mut task = self.record(RunState::Queued);
        task.child_job_id = Some(job_id);
        self.change(task, TaskStep::Adopted(job_id))
    }

    /// Reads the realm's members after a quota wait, so the next submission judges their demand
    /// anew instead of the view the call arrived with.
    fn read_members(&mut self) -> TaskNext {
        self.step = TaskStep::Members;
        let read = GetConfigOperation::new(self.node.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    /// Asks for the members' heartbeats; an unread config empties the view, so a group cap
    /// refuses until the members can be read again.
    fn ask_peers(&mut self, result: IoResult) -> TaskNext {
        let config = result.child::<RealmConfigDocument, GetConfigError>()?;
        let Ok(Ok(holders)) = config.map(|config| config.sync_eligible_nodes()) else {
            self.node.fresh.clear();
            return self.submit();
        };
        self.step = TaskStep::Demand;
        let ask = HeartbeatEffect::Holders {
            holders,
            now_ms: self.now_ms,
        };
        let effect = NetEffect::Heartbeat(Box::new(ask));
        Ok(Next::Call(IoCall::net(effect)))
    }

    /// Keeps the fresh heartbeats as the coordinator does when a call arrives; without a network
    /// none is held.
    fn refresh_view(&mut self, result: IoResult) -> TaskNext {
        let held = match result.event()? {
            Event::Net(NetEvent::Heartbeat(HeartbeatEvent::Holders(facts))) => facts.held,
            Event::Net(NetEvent::Error(_)) => Vec::new(),
            event => {
                return Err(IoError::Unexpected {
                    expected: "HeartbeatEvent::Holders",
                    got: event.label(),
                }
                .into());
            }
        };
        let max_age_ms = MAX_HEARTBEAT_AGE.as_millis() as u64;
        self.node.fresh = (held.into_iter())
            .filter(|held| held.age_ms <= max_age_ms)
            .map(|held| (held.node_id, held))
            .collect();
        self.submit()
    }

    fn poll(&mut self, job_id: JobId) -> TaskNext {
        self.step = TaskStep::Poll(job_id);
        if self.run.local_only {
            return Ok(Next::Call(IoCall::child(row_calls::read_job_record(
                job_id,
            ))));
        }
        let read =
            FamilyProjectionOperation::new(job_id, self.now_ms).for_reader(self.run.created_by);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn polled(&mut self, job_id: JobId, result: IoResult) -> TaskNext {
        if self.run.local_only {
            return self.polled_local(job_id, result);
        }
        let view = match result.child::<Option<FamilyView>, JobRouteError>()? {
            // Of a job that ended long ago not even the note of its removal is left.
            Ok(None) if !self.pruned && self.ended_long_ago() => {
                self.pruned = true;
                return self.lookup();
            }
            Ok(view) => view,
            // The run went on for longer than the realm keeps ended jobs.
            Err(JobRouteError::Pruned) if self.pruned => {
                return self.refuse("the record of the task's job was removed".into(), true);
            }
            Err(JobRouteError::Pruned) => {
                self.pruned = true;
                return self.lookup();
            }
            Err(error) => {
                warn!(%error, run = %self.run.run_id, "a child job could not be read; waiting");
                None
            }
        };
        let Some((family, projection, spec)) = view
            .and_then(|(projected, spec)| Some((projected.family, projected.projection?, spec)))
        else {
            return self.wait(job_id);
        };
        if let Some(placed) = Placed::of(&projection, &spec) {
            self.placed = Some(placed);
        }
        let taken = self.taken;
        self.taken &= projection.cancel_requested;
        match projection.state {
            LogicalJobState::Queued | LogicalJobState::Indeterminate => self.follow(job_id, family),
            LogicalJobState::Running if self.started => self.follow(job_id, family),
            LogicalJobState::Running => {
                self.started = true;
                let mut task = self.record(RunState::Running);
                task.child_job_id = Some(job_id);
                task.started_at_ms = self.prior_times.and_then(|(s, _)| s).or(Some(self.now_ms));
                self.change(task, TaskStep::Started(job_id))
            }
            LogicalJobState::Cancelled if taken => self.refuse(STOPPED_BEFORE.into(), true),
            LogicalJobState::Cancelled => {
                let mut task = self.record(RunState::Cancelled);
                task.child_job_id = Some(job_id);
                task.finished_at_ms = Some(self.now_ms);
                let finished = TaskFinished {
                    cancelled: true,
                    ..TaskFinished::default()
                };
                self.change(task, TaskStep::Finished(Box::new(finished)))
            }
            LogicalJobState::NotRun => {
                self.refuse("the node that ran the task left the realm".into(), true)
            }
            LogicalJobState::Succeeded | LogicalJobState::Failed => {
                let summary = Box::new(ChildSummary::from_projection(&projection));
                if spec.input_pages.is_none() {
                    return self.take_rules(summary, &spec);
                }
                self.step = TaskStep::Inputs(job_id, summary);
                let node = Some((self.run.node_id, self.run.realm_id));
                let read = SpecInputsOperation::new(&spec, node);
                Ok(Next::Call(IoCall::child(read)))
            }
        }
    }

    /// Adds the storage rules of the ended child's inputs to the run before anything the child
    /// made of them is read.
    fn take_rules(&mut self, summary: Box<ChildSummary>, spec: &LogicalJobSpec) -> TaskNext {
        self.written = match input_refs(&spec.payload, &spec.captured_inputs) {
            Ok(written) => written,
            Err(error) => return self.refuse(error.message, false),
        };
        let files: Vec<Carrier> = (spec.captured_inputs.iter())
            .filter(|captured| !captured.policies.is_empty())
            .map(|captured| {
                let mut inputs = spec.payload.inputs.iter();
                let input = inputs.find(|input| input.dest_key == captured.destination_key);
                let name = match input.map(|input| &input.source) {
                    Some(InputSource::S3 { bucket, key, .. }) => address_of(bucket, key, None),
                    _ => captured.destination_key.clone(),
                };
                (format!("the file {name}"), captured.policies.clone())
            })
            .collect();
        match AddRulesOperation::before(&self.run, files) {
            Some(add) => {
                self.step = TaskStep::Rules(summary);
                Ok(Next::Call(add))
            }
            None => self.read_control(*summary),
        }
    }

    /// Whether the last that is known of a job taken over from an earlier start is older than what
    /// the realm keeps of ended jobs. A job that still runs has records.
    fn ended_long_ago(&self) -> bool {
        self.prior_times.is_some_and(|(started, ended)| {
            let last = ended.or(started).unwrap_or(self.run.created_at_ms);
            self.now_ms.saturating_sub(last) > RETENTION_MS
        })
    }

    fn polled_local(&mut self, job_id: JobId, result: IoResult) -> TaskNext {
        let record = match result.child::<Option<JobRecord>, JobMutationError>()? {
            Ok(Some(record)) => record,
            // A local submission returns its id only once the record is stored, so a missing
            // record was removed since; check the cache once before running again.
            Ok(None) if !self.pruned && self.run.attempts > 1 => {
                self.pruned = true;
                return self.lookup();
            }
            Ok(None) => {
                let gone = "the local child job's record is gone; its outcome is unknown";
                return self.refuse(gone.into(), true);
            }
            Err(error) => {
                warn!(%error, run = %self.run.run_id, "a local child job could not be read; waiting");
                return self.wait(job_id);
            }
        };
        self.placed = Some(Placed {
            node_id: self.run.node_id,
            mode: "local",
            staged_bytes: 0,
        });
        let taken = self.taken;
        self.taken &= record.cancel_requested || record.state == JobState::Cancelling;
        match record.state {
            // Spent attempts leave the child undecided, and nothing here runs it again.
            JobState::Indeterminate if record.locally_exhausted => {
                let spent = "the local child job spent its attempts; its outcome is unknown";
                self.refuse(spent.into(), true)
            }
            JobState::Queued
            | JobState::Claimed
            | JobState::Preparing
            | JobState::Ready
            | JobState::Cancelling
            | JobState::Indeterminate
            | JobState::AwaitingKey => self.wait(job_id),
            JobState::Running if self.started => self.wait(job_id),
            JobState::Running => {
                self.started = true;
                let mut task = self.record(RunState::Running);
                task.child_job_id = Some(job_id);
                task.started_at_ms = self.prior_times.and_then(|(s, _)| s).or(Some(self.now_ms));
                self.change(task, TaskStep::Started(job_id))
            }
            JobState::Cancelled if taken => self.refuse(STOPPED_BEFORE.into(), true),
            JobState::Cancelled => {
                let mut task = self.record(RunState::Cancelled);
                task.child_job_id = Some(job_id);
                task.finished_at_ms = Some(self.now_ms);
                let finished = TaskFinished {
                    cancelled: true,
                    ..TaskFinished::default()
                };
                self.change(task, TaskStep::Finished(Box::new(finished)))
            }
            JobState::NotRun => self.refuse("the local child job could not run".into(), true),
            JobState::Succeeded | JobState::Failed => {
                self.read_control(ChildSummary::from_local(&record))
            }
        }
    }

    fn read_control(&mut self, summary: ChildSummary) -> TaskNext {
        let (bucket, folder) = attempt_folder(&self.run, &self.request.name)
            .ok_or_else(|| CatalogError::Invalid("the run names no output bucket".into()))?;
        let read = ControlFilesOperation::new(&self.run, bucket, format!("{folder}control/"))
            .printed(self.prints());
        self.step = TaskStep::Control(Box::new(summary));
        Ok(Next::Call(IoCall::child(read)))
    }

    /// Waits longer each time while the files of the ended child cannot be read, as they are not
    /// lost and the work is not done twice.
    fn reread(&mut self, job_id: JobId, error: &str) -> TaskNext {
        warn!(%error, run = %self.run.run_id, task = %self.request.name, "waiting for the files of an ended job");
        self.rereads += 1;
        let delay = POLL_DELAY.saturating_mul(1 << self.rereads.min(5));
        self.step = TaskStep::Wait(job_id);
        Ok(Next::Call(IoCall::Delay(delay.min(QUOTA_DELAY_CAP))))
    }

    fn wait(&mut self, job_id: JobId) -> TaskNext {
        self.step = TaskStep::Wait(job_id);
        Ok(Next::Call(IoCall::Delay(POLL_DELAY)))
    }

    /// Reads the realm config before an unfinished child's next poll: a coordinator that no longer
    /// holds the child's family receives its later records only by pulling them from the holders.
    fn follow(&mut self, job_id: JobId, family: JobFamilyId) -> TaskNext {
        self.step = TaskStep::Holders(job_id, family);
        let read = GetConfigOperation::new(self.node.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    /// Pulls the family's records here unless this node holds it, then waits for the next poll.
    fn pull(
        &mut self,
        job_id: JobId,
        family: JobFamilyId,
        config: &RealmConfigDocument,
    ) -> TaskNext {
        let family = (family.submission_id, Some(family.request_digest));
        let pull =
            PullFamilyOperation::new(config, self.node.local, family, self.now_ms, self.pulls);
        let Some(pull) = pull else {
            return self.wait(job_id);
        };
        self.pulls += 1;
        self.step = TaskStep::Pull(job_id);
        Ok(Next::Call(IoCall::child(pull)))
    }

    /// Where an output the manifest names lies: an absolute path in the control folder on the
    /// run's node, a relative one in the attempt's work folder there or in the run area of the
    /// node that ran the task. The child's output records give the exact version, size and digest.
    fn output_file(&self, summary: &ChildSummary, path: &str) -> RunFile {
        let (bucket, folder) = attempt_folder(&self.run, &self.request.name).unwrap_or_default();
        let (bucket, key, node) = match path.starts_with('/') {
            true => {
                let abs = normalize_abs(path).unwrap_or_default();
                let key = format!("{folder}control/root/{abs}");
                (bucket, key, self.run.node_id)
            }
            false if work_in_bucket(&self.run) => {
                let rel = normalize_rel(path).unwrap_or_default();
                let key = match rel.is_empty() {
                    true => format!("{folder}work"),
                    false => format!("{folder}work/{rel}"),
                };
                (bucket, key, self.run.node_id)
            }
            false => {
                let node = (self.placed.as_ref()).map_or(self.run.node_id, |placed| placed.node_id);
                let bucket = run_area_bucket(self.run.group_id, node);
                let base = work_prefix(&self.run, &self.request.name);
                let rel = normalize_rel(path).unwrap_or_default();
                let key = match rel.is_empty() {
                    true => base,
                    false => format!("{base}/{rel}"),
                };
                (bucket, key, node)
            }
        };
        let written =
            (summary.outputs.iter()).find(|object| object.bucket == bucket && object.key == key);
        RunFile {
            name: path.to_owned(),
            bucket: Some(bucket),
            key: Some(key),
            version_id: written.map(|object| object.version_id.to_string()),
            node_id: Some(written.map_or(node, |object| object.node_id)),
            size: written.map(|object| object.size),
            digest: written.and_then(|object| object.digest.clone()),
        }
    }

    /// Expands outputs for `TaskFinished`, spilling large or overlapping remote directory
    /// manifests into encoded-size-bounded pages so the reply always fits one channel frame.
    fn build_outputs(
        &self,
        summary: &ChildSummary,
        manifest: &[(String, bool)],
        files: &[RunFile],
        (inline_budget, page_budget): (usize, usize),
    ) -> Result<(Vec<TaskOutput>, ManifestWrites), CatalogError> {
        let mut inline_used = 0usize;
        let mut outputs = Vec::with_capacity(files.len());
        let mut writes = Vec::new();
        let task_id = task_number(&self.request);
        let attempt = self.request.attempt;
        let space = RUN_LOG_KEYSPACE;
        for (index, (file, (_, directory))) in files.iter().zip(manifest).enumerate() {
            if *directory && file.node_id.is_some_and(|node| node != self.run.node_id) {
                let dir_bucket = file.bucket.as_deref().unwrap_or_default();
                let trimmed = file
                    .key
                    .as_deref()
                    .unwrap_or_default()
                    .trim_end_matches('/');
                let dir_prefix = match trimmed.is_empty() {
                    true => String::new(),
                    false => format!("{trimmed}/"),
                };
                let mut dir_files: Vec<DirectoryFile> = summary
                    .outputs
                    .iter()
                    .filter(|obj| obj.bucket == dir_bucket)
                    .filter_map(|obj| {
                        let rel = match dir_prefix.is_empty() {
                            true => obj.key.as_str(),
                            false => obj.key.strip_prefix(&dir_prefix)?,
                        };
                        if rel.is_empty()
                            || rel.contains('\0')
                            || rel
                                .split('/')
                                .any(|part| part.is_empty() || part == "." || part == "..")
                        {
                            return None;
                        }
                        let address = match obj.node_id == self.run.node_id {
                            true => address_of(&obj.bucket, &obj.key, Some(obj.version_id)),
                            false => {
                                address_on(&obj.bucket, &obj.key, Some(obj.version_id), obj.node_id)
                            }
                        };
                        Some(DirectoryFile {
                            path: rel.to_owned(),
                            address,
                            size: obj.size,
                        })
                    })
                    .collect();
                dir_files.sort_by(|a, b| a.path.cmp(&b.path));
                let size = dir_files.iter().map(|entry| entry.size).sum();
                let encoded_size = serde_json::to_vec(&dir_files)
                    .map_err(|error| CatalogError::Storage(error.to_string()))?
                    .len();
                if dir_files.is_empty() || inline_used.saturating_add(encoded_size) <= inline_budget
                {
                    inline_used = inline_used.saturating_add(encoded_size);
                    outputs.push(TaskOutput {
                        path: file.name.clone(),
                        directory: true,
                        address: String::new(),
                        digest: None,
                        size,
                        files: dir_files,
                        files_token: None,
                    });
                } else {
                    let pages = page_dir_files(dir_files, page_budget)?;
                    let total = pages.len();
                    let out_idx = u32::try_from(index)
                        .map_err(|_| CatalogError::Storage("too many task outputs".into()))?;
                    let token = format!("{task_id}:{attempt}:{out_idx}");
                    for (page_idx, page_files) in pages.into_iter().enumerate() {
                        let next_page = (page_idx + 1 < total).then_some((page_idx + 1) as u32);
                        let stored = StoredDirPage {
                            files: page_files,
                            next_page,
                        };
                        let bytes = serde_json::to_vec(&stored)
                            .map_err(|error| CatalogError::Storage(error.to_string()))?;
                        writes.push((
                            space,
                            dir_page_key(
                                self.run.run_id,
                                task_id,
                                attempt,
                                out_idx,
                                page_idx as u32,
                            ),
                            ByteView::from(bytes),
                        ));
                    }
                    outputs.push(TaskOutput {
                        path: file.name.clone(),
                        directory: true,
                        address: String::new(),
                        digest: None,
                        size,
                        files: Vec::new(),
                        files_token: Some(token),
                    });
                }
            } else {
                outputs.push(TaskOutput {
                    path: file.name.clone(),
                    directory: *directory,
                    address: file_address(self.run.node_id, file).unwrap_or_default(),
                    digest: None,
                    size: file.size.unwrap_or_default(),
                    files: Vec::new(),
                    files_token: None,
                });
            }
        }
        Ok((outputs, writes))
    }

    /// The answer of an ended child, from the wrapper's control files where they exist and the
    /// child's own result where they do not.
    fn collected(
        &mut self,
        mut summary: ChildSummary,
        files: BTreeMap<String, Vec<u8>>,
    ) -> TaskNext {
        // A list of results too long to read must never count as a step without results.
        let control = self.request.folders.control.trim_end_matches('/');
        let list = format!("{control}/manifest");
        let unread = |file: &OutputObject| file.container_path == list && file.size > CONTROL_LIMIT;
        if !summary.failed && summary.outputs.iter().any(unread) {
            summary.failed = true;
            summary.error = Some(format!(
                "the list of the step's results is longer than {CONTROL_LIMIT} bytes"
            ));
        }
        // A file that the child stored and that is gone leaves open what the task made. The log of
        // the container cannot stand in for what the task printed when the next one reads that.
        let printed = self.prints().then_some("stdout");
        let needed = ["exit", "manifest", "usage"].into_iter().chain(printed);
        let gone = needed.into_iter().find(|name| {
            let path = format!("{control}/{name}");
            let mut stored = summary.outputs.iter().map(|file| &file.container_path);
            !files.contains_key(*name) && stored.any(|stored| *stored == path)
        });
        if let Some(name) = gone.filter(|_| !summary.failed) {
            return self.refuse(format!("the {name} file is gone"), true);
        }
        let text = |name: &str| {
            files
                .get(name)
                .map(|bytes| String::from_utf8_lossy(bytes).trim().to_owned())
        };
        let mut exit_code = text("exit")
            .and_then(|code| code.parse().ok())
            .or(summary.exit_code);
        let usage = text("usage").unwrap_or_default();
        let noted = |name: &str| -> Option<i32> {
            (usage.lines()).find_map(|line| line.strip_prefix(name)?.parse().ok())
        };
        // The wrapper reports 0 for another code that the task accepts, and notes that one here.
        let mut accepted_code = noted("exit_code ");
        // After a kill for lack of memory the result may lack a part, so zero is not accepted.
        if (exit_code == Some(0) || accepted_code.is_some()) && noted("oom_kills ") > Some(0) {
            (exit_code, accepted_code) = (Some(137), None);
        }
        let has_secrets = !self.request.secret_placeholders.is_empty();
        let tail = |name: &str, fallback: Option<&String>| match (has_secrets, files.get(name)) {
            (true, _) => Vec::new(),
            (false, Some(bytes)) => bytes.clone(),
            (false, None) => fallback.cloned().unwrap_or_default().into_bytes(),
        };
        // A failed child that left no exit code of its own ran no script to its end.
        if summary.failed && (!files.contains_key("exit") || exit_code == Some(0)) {
            let error = (summary.error.clone()).unwrap_or_else(|| "the child job failed".into());
            let mut task = self.record(RunState::Failed);
            task.child_job_id = Some(summary.job_id);
            task.error = Some(error.clone());
            task.finished_at_ms = Some(self.now_ms);
            task.stdout_tail = tail("stdout", summary.stdout.as_ref());
            task.stderr_tail = tail("stderr", summary.stderr.as_ref());
            let mut codes = [exit_code, summary.exit_code].into_iter().flatten();
            task.exit_code = codes.find(|code| *code != 0);
            let finished = TaskFinished {
                exit_code: task.exit_code,
                error: Some(error),
                retryable: false,
                stdout_tail: task.stdout_tail.clone(),
                stderr_tail: task.stderr_tail.clone(),
                ..TaskFinished::default()
            };
            return self.change(task, TaskStep::Finished(Box::new(finished)));
        }
        let manifest_raw = files
            .get("manifest")
            .map(|bytes| String::from_utf8_lossy(bytes));
        let mut seen_paths = BTreeSet::new();
        let manifest: Vec<(String, bool)> = (manifest_raw.as_deref().unwrap_or_default())
            .split_terminator('\n')
            .filter_map(|line| line.split_once(' '))
            .filter_map(|(kind, path)| {
                let directory = match kind {
                    "file" => false,
                    "directory" => true,
                    _ => return None,
                };
                let norm = manifest_path(path, directory)?;
                seen_paths.insert(norm.clone()).then_some((norm, directory))
            })
            .collect();
        let files: Vec<RunFile> = (manifest.iter())
            .map(|(path, _)| self.output_file(&summary, path))
            .collect();
        let (outputs, manifest_writes) = self.build_outputs(
            &summary,
            &manifest,
            &files,
            (INLINE_DIR_BYTES, DIR_PAGE_BYTES),
        )?;
        let seconds = |name: &str| text(name).and_then(|value| value.parse::<f64>().ok());
        let finished = TaskFinished {
            exit_code,
            accepted_code,
            error: None,
            retryable: false,
            cancelled: false,
            outputs,
            stdout_tail: tail("stdout", summary.stdout.as_ref()),
            stderr_tail: tail("stderr", summary.stderr.as_ref()),
            started: seconds("start"),
            ended: seconds("end"),
            usage: None,
        };
        let state = match exit_code {
            Some(0) => RunState::Succeeded,
            _ => RunState::Failed,
        };
        let mut task = self.record(state);
        task.child_job_id = Some(summary.job_id);
        task.exit_code = exit_code;
        // Such as a work folder with more files than the child kept.
        task.error = summary.error.filter(|_| summary.failed);
        let (prior_start, prior_end) = self.prior_times.unwrap_or((None, None));
        task.started_at_ms =
            prior_start.or_else(|| finished.started.map(|seconds| (seconds * 1000.0) as u64));
        task.finished_at_ms = prior_end.or(Some(self.now_ms));
        task.stdout_tail = finished.stdout_tail.clone();
        task.stderr_tail = finished.stderr_tail.clone();
        task.outputs = files;
        if exit_code == Some(0) && !manifest_writes.is_empty() {
            self.step = TaskStep::Manifest(Box::new((task, finished)));
            return Ok(Next::Call(IoCall::Write(manifest_writes)));
        }
        // Only a result with exit code 0 is kept; another one is never reused.
        if exit_code == Some(0) && accepted_code.is_none() {
            return self.keep(task, finished);
        }
        self.change(task, TaskStep::Finished(Box::new(finished)))
    }
}

/// Where a child ran and how its inputs reached it: on the node that held them all, or with
/// some of them staged from another node.
#[derive(Clone, Debug, PartialEq)]
struct Placed {
    node_id: NodeId,
    mode: &'static str,
    staged_bytes: u64,
}

impl Placed {
    /// The placement of the child's canonical execution; its captured inputs name the nodes
    /// that held them when the job was admitted.
    fn of(projection: &JobProjection, spec: &LogicalJobSpec) -> Option<Self> {
        let execution = match projection.canonical_execution_id {
            Some(id) => (projection.executions.iter()).find(|run| run.execution_id == id),
            None => projection.executions.last(),
        }?;
        let node_id = execution.executor_node_id;
        let staged = (spec.captured_inputs.iter()).filter(|input| input.source_node_id != node_id);
        let (count, staged_bytes) = staged.fold((0, 0u64), |(count, sum), input| {
            (count + 1, sum + input.bytes)
        });
        Some(Self {
            node_id,
            mode: match count {
                0 => "compute_to_data",
                _ => "data_to_compute",
            },
            staged_bytes,
        })
    }
}

/// A foreign cache hit whose outputs are copied into the run's area one by one.
#[derive(Debug, PartialEq)]
struct Copying {
    hit: CacheHit,
    pending: Vec<RunFile>,
    copied: Vec<RunFile>,
}

/// The terminal facts of a finished child job, whether it ran through the realm or locally.
#[derive(Debug, PartialEq)]
struct ChildSummary {
    job_id: JobId,
    exit_code: Option<i32>,
    stdout: Option<String>,
    stderr: Option<String>,
    outputs: Vec<OutputObject>,
    /// The child job ended as a failure, whatever its exit code says.
    failed: bool,
    /// Why the child job failed, as its result or record states it.
    error: Option<String>,
}

impl ChildSummary {
    fn from_projection(projection: &JobProjection) -> Self {
        let result = (projection.canonical_execution_id)
            .and_then(|id| {
                projection
                    .executions
                    .iter()
                    .find(|run| run.execution_id == id)
            })
            .and_then(|run| run.result.as_ref());
        Self {
            job_id: projection.canonical_job_id,
            exit_code: result.and_then(|result| result.exit_code),
            stdout: result
                .and_then(|result| result.stdout.as_ref())
                .map(|tail| tail.as_str().to_owned()),
            stderr: result
                .and_then(|result| result.stderr.as_ref())
                .map(|tail| tail.as_str().to_owned()),
            outputs: projection.outputs.as_slice().to_vec(),
            failed: projection.state == LogicalJobState::Failed,
            error: result
                .and_then(|result| result.message.as_ref())
                .map(|message| message.as_str().to_owned()),
        }
    }

    fn from_local(record: &JobRecord) -> Self {
        let (exit_code, stdout, stderr, outputs) = match &record.result {
            Some(JobResultPayload::Execution {
                exit_code,
                outputs,
                stdout,
                stderr,
                ..
            }) => (
                *exit_code,
                (!stdout.is_empty()).then(|| stdout.clone()),
                (!stderr.is_empty()).then(|| stderr.clone()),
                outputs.clone(),
            ),
            _ => (None, None, None, Vec::new()),
        };
        Self {
            job_id: record.job_id,
            exit_code,
            stdout,
            stderr,
            outputs,
            failed: record.state == JobState::Failed,
            error: (record.last_error.as_ref()).map(|error| error.message.clone()),
        }
    }
}

/// Whether a refused child submission may pass when the coordinator tries the task again. The
/// realm and the local path share it after each adopts a plan conflict or waits out its limit.
fn retryable_refusal(error: &SubmitJobError) -> bool {
    match error {
        SubmitJobError::InvalidWorkspace(_)
        | SubmitJobError::AuthorityDenied
        | SubmitJobError::InputDenied(_)
        | SubmitJobError::OutputDenied(_) => false,
        SubmitJobError::QuotaDenied(denied) => denied.requested <= denied.limit,
        SubmitJobError::GroupWrite(_)
        | SubmitJobError::Storage(_)
        | SubmitJobError::Conversion(_)
        | SubmitJobError::ClockHealth(_)
        | SubmitJobError::PlacementUnavailable(_)
        | SubmitJobError::RunsOff
        | SubmitJobError::TableBucket(_)
        | SubmitJobError::DocumentMissing
        | SubmitJobError::JobPlanConflict { .. }
        | SubmitJobError::TooManyOutputs { .. }
        | SubmitJobError::Composition(_)
        | SubmitJobError::ActiveJobLimit { .. }
        | SubmitJobError::Upload(_)
        | SubmitJobError::ImportMissing
        | SubmitJobError::ImportRunning
        | SubmitJobError::SourceMissing
        | SubmitJobError::SourceRunning
        | SubmitJobError::UnexpectedEvent(_)
        | SubmitJobError::RangeMoving(_) => true,
    }
}

/// The S3 objects an attempt writes, as `(bucket, key)`; a folder output is the subtree below it.
fn output_paths(spec: &ExecutionSpec) -> Vec<(String, String)> {
    (spec.file_outputs.iter())
        .filter_map(|output| match &output.destination {
            OutputDestination::S3 { bucket, key } => match output.path_prefix {
                Some(_) => Some((bucket.clone(), format!("{key}/**"))),
                None => Some((bucket.clone(), key.clone())),
            },
            OutputDestination::RunArea { .. } => None,
        })
        .collect()
}

/// Normalizes one manifest path for both storage lookup and coordinator local output joining.
fn manifest_path(path: &str, directory: bool) -> Option<String> {
    if path.starts_with('/') {
        return normalize_abs(path).map(|abs| format!("/{abs}"));
    }
    let rel = normalize_rel(path)?;
    match (rel.is_empty(), directory) {
        (true, true) => Some(".".to_owned()),
        (true, false) => None,
        (false, _) => Some(rel),
    }
}

/// Normalizes an absolute manifest path (stripping repeated leading slashes) to segments under `/`.
fn normalize_abs(path: &str) -> Option<String> {
    let rest = path
        .starts_with('/')
        .then(|| path.trim_start_matches('/'))?;
    normalize_rel(rest).filter(|norm| !norm.is_empty())
}

/// Normalizes a relative manifest path like container output capture; returns `""` for `.`.
fn normalize_rel(path: &str) -> Option<String> {
    if path.contains('\0') || path.starts_with('/') {
        return None;
    }
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => continue,
            ".." => return None,
            normal => parts.push(normal),
        }
    }
    Some(parts.join("/"))
}

#[cfg(test)]
mod tasks_tests;
