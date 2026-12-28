//! Drives one attempt of a run on its coordinator: prepares and opens the session, routes each
//! frame, answers every host call, applies live events and records how the run ended.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::effect::{ComputeAnswer, ComputeEffect};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::jobs::{JobEffect, JobRunOutcome};
use aruna_core::keyspaces::RUN_DELIVERY_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::row_plan::{PlanOperation, PlanRows, PlanStop, Planned, RowPlan};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::{JobError, JobResultPayload};
use aruna_core::structs::execution::workflow::{StoredWorkflowLanguage, ToolRecord};
use aruna_core::structs::execution::workflow_run::{
    RunState, StepRecord, WorkflowRunRecord, WorkflowRunSpec, WorkflowTaskRecord, decode_owed,
    encode_owed, run_key,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect, WorkflowError};
use aruna_workflow_contract::host::{HostRpcRequest, HostRpcResult};
use aruna_workflow_contract::message::{
    CoordinatorMode, CoordinatorToHost, HostToCoordinator, LiveWorkflowEvent, RunFinishedPayload,
    RunStartPayload, TaskChange, TaskState,
};
use aruna_workflow_contract::preflight::{
    ComposedLowering, RunLogEntry, RunLogPage, WorkflowLanguage, WorkflowSource,
};
use aruna_workflow_contract::settings::ArunaStepSettings;
use aruna_workflow_contract::{ContractError, DATA_CHUNK_BYTES, PreflightKind, PreflightResult};
use jsonptr::PointerBuf;
use serde_json::{Map, Value};
use tracing::warn;
use ulid::Ulid;

use super::cache::VerdictOperation;
use super::data::{
    DataCall, ReadDataOperation, Target, WriteBody, WriteObjectOperation, delivery_target, resolve,
    upload_target,
};
use super::log::{AppendLogOperation, LineageLogOperation, LoadLogOperation, pages_answer};
use super::provenance::WriteProvenanceOperation;
use super::replica::{ReplicateLogOperation, SendReport};
use super::tasks::{
    DirPageOperation, RestoreSideOperation, RunTaskOperation, SetAsideOperation, StopTasksOperation,
};
use super::{RunChange, change_call, changed, creator_auth, start_call};
use crate::jobs::fence::{FENCE_RECHECK, fence_read, fence_up};
use crate::jobs::lifecycle::submit_external::IngressNode;
use crate::workflows::import::{COMPOSED_ENTRY, WIR_ENTRY, catalog_tools, lowered_source};
use crate::workflows::versions::{GetVersionOperation, VersionView};
use crate::workflows::{
    CatalogError, ScanOperation, preflight_answer, preflight_call, refused, scan_answer,
};

/// Child submissions one run keeps in flight, below the bound of one demand snapshot.
pub const MAX_PENDING: u32 = 64;
/// How long a cancelled run's coordinator may take to stop its tasks and report.
pub const CANCEL_GRACE: Duration = Duration::from_secs(60);
/// How often a running run sends its new log pages to the holders of its group's records.
pub const REPLICATE_EVERY: Duration = Duration::from_secs(60);
/// Reason recorded when a cancelled coordinator fails to stop within [`CANCEL_GRACE`].
pub const CANCEL_GRACE_REASON: &str = "the coordinator did not stop in time";

/// The digest of a claim token, which ties a coordinator attempt to its claim without the token.
pub fn claim_digest(claim_token: Ulid) -> String {
    let hash = blake3::hash(&claim_token.to_bytes());
    format!("blake3:{}", hash.to_hex())
}

/// The session name of the start of a run that `run` was read in. Every start has its own, so
/// what a late call of an earlier start sends never reaches the coordinator of the next one.
pub fn session_name(run: &WorkflowRunRecord) -> String {
    format!("run-{}-{}", run.run_id, run.attempts)
}

pub(crate) fn workflow_call(effect: WorkflowEffect) -> IoCall {
    IoCall::Effect(Box::new(Effect::Workflow(Box::new(effect))))
}

pub(crate) fn wake_call(run_id: Ulid) -> IoCall {
    workflow_call(WorkflowEffect::WakeRun { run_id })
}

pub(crate) fn cancel_job_call(job_id: JobId) -> IoCall {
    IoCall::Effect(Box::new(Effect::Job(JobEffect::RequestCancel { job_id })))
}

pub(crate) fn workflow_answer(result: IoResult) -> Result<WorkflowAnswer, CatalogError> {
    match result.event()? {
        Event::Workflow(answer) => Ok(*answer),
        _ => Err(crate::workflows::unexpected("Event::Workflow")),
    }
}

/// Maps a workflow run's final state to its job outcome; unknown or non-terminal states stay
/// undecided rather than becoming permanent failures.
pub fn ended_outcome(run_id: Ulid, state: RunState, error: Option<String>) -> JobRunOutcome {
    match state {
        RunState::Succeeded => JobRunOutcome::Succeeded(JobResultPayload::WorkflowRun {
            run_id,
            state: state.as_str().to_owned(),
        }),
        RunState::Cancelled => JobRunOutcome::Cancelled,
        RunState::Failed => JobRunOutcome::Failed(JobError::permanent(
            error.unwrap_or_else(|| "the run ended as failed".to_owned()),
        )),
        other => {
            JobRunOutcome::Undecided(JobError::retryable(error.unwrap_or_else(|| {
                format!("the run ended without a verdict ({})", other.as_str())
            })))
        }
    }
}

/// Maps a non-ready [`Prepared`] result to its job outcome.
pub fn prepared_outcome(
    run_id: Ulid,
    prepared: Prepared,
) -> Result<WorkflowRunRecord, JobRunOutcome> {
    match prepared {
        Prepared::Ready(record) => Ok(*record),
        Prepared::Ended(state) => Err(ended_outcome(run_id, state, None)),
        Prepared::Missing => Err(JobRunOutcome::Undecided(JobError::retryable(format!(
            "workflow run {run_id} record is missing on this node"
        )))),
        Prepared::Fenced => Err(JobRunOutcome::DeferredFor(
            JobError::retryable("waiting for the realm config catch-up after a start"),
            FENCE_RECHECK,
        )),
    }
}

/// Maps the result of [`FinishRunOperation`] to its job outcome.
pub fn finish_outcome(
    run_id: Ulid,
    result: Result<WorkflowRunRecord, CatalogError>,
    error: Option<String>,
) -> JobRunOutcome {
    match result {
        Ok(record) => ended_outcome(run_id, record.state, record.error.or(error)),
        Err(err) => JobRunOutcome::Failed(JobError::retryable(err.to_string())),
    }
}

/// How an attempt can go on after its preparation.
#[derive(Clone, Debug, PartialEq)]
pub enum Prepared {
    /// The session is open and the run started; frames follow.
    Ready(Box<WorkflowRunRecord>),
    /// The run is over already, or ended while it was prepared, in this state.
    Ended(RunState),
    /// The local run record is absent on this node; no verdict is decided here.
    Missing,
    /// The start fence holds, so no coordinator opens yet.
    Fenced,
}

/// Prepares one attempt: marks the run planning, loads its version, lowers a composed text
/// with the group's tools again, loads the stored run log, opens the session and starts the run.
#[derive(Debug, PartialEq)]
pub struct PrepareRunOperation {
    spec: WorkflowRunSpec,
    node_id: NodeId,
    claim: String,
    record: Option<WorkflowRunRecord>,
    used_tools: Vec<(String, String)>,
    step: PrepareStep,
}

type PrepareNext = Result<Next<Prepared>, CatalogError>;

impl PrepareRunOperation {
    pub fn new(spec: &WorkflowRunSpec, node_id: NodeId, claim: String) -> Self {
        Self {
            spec: spec.clone(),
            node_id,
            claim,
            record: None,
            used_tools: Vec::new(),
            step: PrepareStep::Run,
        }
    }
}

impl Operation for PrepareRunOperation {
    type Output = Prepared;
    type Error = CatalogError;

    fn first(&mut self) -> PrepareNext {
        Ok(Next::Call(super::read_run(self.spec.run_id)))
    }

    fn next(&mut self, result: IoResult) -> PrepareNext {
        match std::mem::replace(&mut self.step, PrepareStep::Running) {
            PrepareStep::Run => self.begin_attempt(result),
            PrepareStep::Fence => match fence_up(result) {
                true => Ok(Next::Done(Prepared::Fenced)),
                false => self.claim_attempt(),
            },
            PrepareStep::Begin => self.after_claim(result),
            PrepareStep::Aside => {
                let record = result.child::<WorkflowRunRecord, CatalogError>()??;
                self.read_version(record)
            }
            PrepareStep::Version => match result.child::<VersionView, CatalogError>()? {
                Ok(view) => self.versioned(view),
                Err(CatalogError::NotFound | CatalogError::Forbidden) => {
                    self.fail("the run's creator can no longer read its workflow version".into())
                }
                Err(error) => Err(error),
            },
            PrepareStep::Tools(view) => self.lower_composed(view, result),
            PrepareStep::Lower(view, tool_files) => match preflight_answer(result)? {
                Ok(PreflightResult::LowerComposed(lowering)) => {
                    self.lowered(*view, tool_files, lowering)
                }
                Ok(_) => Err(crate::workflows::unexpected(
                    "PreflightResult::LowerComposed",
                )),
                Err(WorkflowError::Refused(refusal)) => self.fail(refusal.to_string()),
                Err(error) => Err(refused(error)),
            },
            PrepareStep::Lineage(start) => {
                let lineage = pages_answer(result)?;
                self.own_log(*start, lineage)
            }
            PrepareStep::Log { start, lineage } => self.open_session(start, lineage, result),
            PrepareStep::Open {
                start,
                pages,
                resume,
            } => {
                session_opened(result)?;
                self.replay_log(start, replay_chunks(&pages).into(), resume)
            }
            PrepareStep::Replay {
                start,
                queue,
                resume,
            } => {
                message_sent(result)?;
                self.replay_log(start, queue, resume)
            }
            PrepareStep::Send => {
                message_sent(result)?;
                self.mark_running()
            }
            PrepareStep::Running => {
                let record = changed(result)?;
                Ok(Next::Then {
                    output: Prepared::Ready(Box::new(record)),
                    calls: vec![wake_call(self.spec.run_id)],
                })
            }
            PrepareStep::Failed(_) => {
                let record = changed(result)?;
                Ok(Next::Then {
                    output: Prepared::Ended(record.state),
                    calls: vec![wake_call(self.spec.run_id)],
                })
            }
        }
    }
}

impl PrepareRunOperation {
    fn record(&self) -> Result<&WorkflowRunRecord, CatalogError> {
        self.record
            .as_ref()
            .ok_or_else(|| IoError::Unfinished.into())
    }

    /// Ends the run as failed for a reason of its own workflow, which no attempt changes.
    fn fail(&mut self, message: String) -> PrepareNext {
        let change = RunChange::State {
            state: RunState::Failed,
            error: Some(message.clone()),
        };
        self.step = PrepareStep::Failed(message);
        Ok(Next::Call(change_call(self.spec.run_id, vec![change])))
    }

    /// A missing run has no verdict here and an ended run answers its state; a cancelling run
    /// ends cancelled. Otherwise the start fence is read, as nothing starts behind it.
    fn begin_attempt(&mut self, result: IoResult) -> PrepareNext {
        let Some(record) = super::run_answer(result)? else {
            return Ok(Next::Done(Prepared::Missing));
        };
        // A run without a verdict may have delivered outputs, so no attempt starts it again.
        if record.state.is_terminal() || record.state == RunState::Unknown {
            return Ok(Next::Done(Prepared::Ended(record.state)));
        }
        if record.state == RunState::Cancelling {
            let change = RunChange::State {
                state: RunState::Cancelled,
                error: None,
            };
            self.step = PrepareStep::Failed(String::new());
            return Ok(Next::Call(change_call(self.spec.run_id, vec![change])));
        }
        self.step = PrepareStep::Fence;
        Ok(Next::Call(fence_read()))
    }

    /// Records this attempt and marks the run planning.
    fn claim_attempt(&mut self) -> PrepareNext {
        let changes = vec![
            RunChange::Attempt {
                node_id: self.node_id,
                claim: self.claim.clone(),
            },
            RunChange::State {
                state: RunState::Planning,
                error: None,
            },
        ];
        self.step = PrepareStep::Begin;
        Ok(Next::Call(change_call(self.spec.run_id, changes)))
    }

    /// Sets earlier task rows aside on a further attempt, then reads the workflow version.
    fn after_claim(&mut self, result: IoResult) -> PrepareNext {
        let record = changed(result)?;
        if record.attempts > 1 {
            let aside = SetAsideOperation::new(record.run_id, record.attempts);
            self.step = PrepareStep::Aside;
            return Ok(Next::Call(IoCall::child(aside)));
        }
        self.read_version(record)
    }

    /// Reads the run's workflow version with its files, as the run's creator.
    fn read_version(&mut self, record: WorkflowRunRecord) -> PrepareNext {
        let read =
            GetVersionOperation::new(&creator_auth(&record), record.workflow_id, record.version)
                .with_files();
        self.record = Some(record);
        self.step = PrepareStep::Version;
        Ok(Next::Call(IoCall::child(read)))
    }

    fn versioned(&mut self, view: VersionView) -> PrepareNext {
        let version = &view.version;
        if version.language == StoredWorkflowLanguage::Uwe {
            let groups = Some([view.workflow.group_id].into());
            self.step = PrepareStep::Tools(Box::new(view));
            let scan = ScanOperation::<ToolRecord>::of_groups(groups);
            return Ok(Next::Call(IoCall::child(scan)));
        }
        let files = view.files.clone().unwrap_or_default();
        let start = Start {
            source: files.source(),
            entrypoint: version.entrypoint.clone(),
            language: version.language.contract(),
            step_settings: BTreeMap::new(),
            step_names: BTreeMap::new(),
            images: version.images.clone(),
        };
        self.load_log(start)
    }

    /// Lowers the composed text with the group's tools, kept to the versions a resumed run used;
    /// a version without the text fails the run.
    fn lower_composed(&mut self, view: Box<VersionView>, result: IoResult) -> PrepareNext {
        let tools: Vec<ToolRecord> = scan_answer(result)?
            .into_iter()
            .map(|(_, tool)| tool)
            .collect();
        let tools = filter_tools(self.record()?, tools);
        let text = view.version.uwe_yaml.clone().or_else(|| {
            (view.files.as_ref())
                .and_then(|files| files.files.iter().find(|file| file.path == COMPOSED_ENTRY))
                .map(|file| String::from_utf8_lossy(&file.content).into_owned())
        });
        let Some(uwe_yaml) = text else {
            return self.fail("the composed workflow has no .uwe.yaml text".into());
        };
        let (catalog_tools, tool_files) = catalog_tools(&tools, &uwe_yaml)?;
        self.step = PrepareStep::Lower(view, tool_files.clone());
        Ok(Next::Call(preflight_call(PreflightKind::LowerComposed {
            uwe_yaml,
            catalog_tools,
            tool_files,
        })?))
    }

    fn lowered(
        &mut self,
        view: VersionView,
        tool_files: WorkflowSource,
        lowering: ComposedLowering,
    ) -> PrepareNext {
        let Some(source) = lowered_source(&lowering, tool_files)? else {
            let problems: Vec<String> = (lowering.diagnostics.iter())
                .map(|diagnostic| diagnostic.message.clone())
                .collect();
            return self.fail(format!(
                "the composed workflow no longer lowers: {}",
                problems.join("; ")
            ));
        };
        self.used_tools = lowering
            .graph
            .nodes
            .iter()
            .filter_map(|node| {
                (node.kind == aruna_workflow_contract::preflight::NodeKind::Step)
                    .then(|| Some((node.tool.clone()?, node.version.clone()?)))
                    .flatten()
            })
            .collect();
        self.used_tools.sort();
        self.used_tools.dedup();
        let start = Start {
            source,
            entrypoint: WIR_ENTRY.into(),
            language: Some(WorkflowLanguage::Wir),
            step_settings: lowering.step_settings,
            step_names: lowering.step_names,
            images: view.version.images.clone(),
        };
        self.load_log(start)
    }

    /// Loads the run log of a resumed lineage first, then the run's own log.
    fn load_log(&mut self, start: Start) -> PrepareNext {
        if let Some(source) = self.record()?.resumes_run_id {
            self.step = PrepareStep::Lineage(Box::new(start));
            let lineage = LineageLogOperation::new(source);
            return Ok(Next::Call(IoCall::child(lineage)));
        }
        self.own_log(start, Vec::new())
    }

    fn own_log(&mut self, start: Start, lineage: Vec<RunLogPage>) -> PrepareNext {
        self.step = PrepareStep::Log {
            start: Box::new(start),
            lineage,
        };
        Ok(Next::Call(IoCall::child(LoadLogOperation::new(
            self.spec.run_id,
        ))))
    }

    /// Joins the lineage log with the run's own log and opens the coordinator session.
    fn open_session(
        &mut self,
        start: Box<Start>,
        mut pages: Vec<RunLogPage>,
        result: IoResult,
    ) -> PrepareNext {
        let own = pages_answer(result)?;
        let resume = self.resume_of(&pages);
        pages.extend(own);
        let session = self.session()?;
        self.step = PrepareStep::Open {
            start,
            pages,
            resume,
        };
        Ok(Next::Call(workflow_call(WorkflowEffect::Open {
            session,
            mode: CoordinatorMode::Run,
            run_id: self.spec.run_id.to_string(),
            claim_token_digest: self.claim.clone(),
        })))
    }

    fn session(&self) -> Result<String, CatalogError> {
        let record = self.record.as_ref().ok_or(IoError::Unfinished)?;
        Ok(session_name(record))
    }

    /// The run that this one resumes, in every attempt; `None` without its log. What an earlier
    /// attempt of this run did, the node itself answers.
    fn resume_of(&self, lineage: &[RunLogPage]) -> Option<String> {
        let source = self.record.as_ref()?.resumes_run_id?;
        (!lineage.is_empty()).then(|| source.to_string())
    }

    /// Sends the next batch of the stored log to the coordinator, then the run's start.
    fn replay_log(
        &mut self,
        start: Box<Start>,
        mut queue: VecDeque<Vec<RunLogPage>>,
        resume: Option<String>,
    ) -> PrepareNext {
        let session = self.session()?;
        if let Some(pages) = queue.pop_front() {
            self.step = PrepareStep::Replay {
                start,
                queue,
                resume,
            };
            let message = HostToCoordinator::RunReplayPages { pages };
            return Ok(Next::Call(workflow_call(WorkflowEffect::Send {
                session,
                message,
            })));
        }
        let payload = self.payload(*start, Vec::new(), resume)?;
        self.step = PrepareStep::Send;
        Ok(Next::Call(workflow_call(WorkflowEffect::Send {
            session,
            message: HostToCoordinator::RunStart(payload),
        })))
    }

    fn payload(
        &self,
        start: Start,
        pages: Vec<RunLogPage>,
        resume: Option<String>,
    ) -> Result<RunStartPayload, CatalogError> {
        let record = self.record()?;
        let inputs = run_inputs(record)?;
        let namespace = super::cache::namespaces(record, record.cache_scope).pop();
        let output_prefix = record.output.as_ref().map(|output| {
            let prefix = output.prefix.trim_end_matches('/');
            match prefix.is_empty() {
                true => format!("aruna://{}", output.bucket),
                false => format!(
                    "aruna://{}/{}",
                    output.bucket,
                    aruna_workflow_contract::host::encode_key(prefix)
                ),
            }
        });
        Ok(RunStartPayload {
            source: start.source,
            entrypoint: start.entrypoint,
            language: start.language,
            inputs,
            params: Map::new(),
            pinned_images: start.images,
            cache_namespace: namespace,
            resume_lineage: resume,
            secret_names: record.secrets.keys().cloned().collect(),
            network_isolated: true,
            max_pending: Some(MAX_PENDING),
            prior_log_pages: pages,
            step_settings: start.step_settings,
            step_names: start.step_names,
            output_prefix,
            gathers_files: true,
        })
    }

    /// Records the tools a composed run uses and marks the run running.
    fn mark_running(&mut self) -> PrepareNext {
        let mut changes = Vec::new();
        if !self.used_tools.is_empty() {
            changes.push(RunChange::Tools(std::mem::take(&mut self.used_tools)));
        }
        changes.push(RunChange::State {
            state: RunState::Running,
            error: None,
        });
        self.step = PrepareStep::Running;
        Ok(Next::Call(change_call(self.spec.run_id, changes)))
    }
}

/// What a coordinator needs to run a version, as the run prepares it.
#[derive(Clone, Debug, PartialEq)]
struct Start {
    source: WorkflowSource,
    entrypoint: String,
    language: Option<WorkflowLanguage>,
    step_settings: BTreeMap<String, ArunaStepSettings>,
    step_names: BTreeMap<String, Vec<String>>,
    images: BTreeMap<String, String>,
}

/// Largest encoded replay-page batch sent in one `RunReplayPages` frame, well inside 8 MiB.
const REPLAY_CHUNK_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, PartialEq)]
enum PrepareStep {
    Run,
    Fence,
    Begin,
    Aside,
    Version,
    Tools(Box<VersionView>),
    Lower(Box<VersionView>, WorkflowSource),
    Lineage(Box<Start>),
    Log {
        start: Box<Start>,
        lineage: Vec<RunLogPage>,
    },
    Open {
        start: Box<Start>,
        pages: Vec<RunLogPage>,
        resume: Option<String>,
    },
    Replay {
        start: Box<Start>,
        queue: VecDeque<Vec<RunLogPage>>,
        resume: Option<String>,
    },
    Send,
    Running,
    Failed(String),
}

/// Restricts catalog tools to the versions that an earlier attempt of the run or the run it
/// resumes used, so newly imported tool versions cannot invalidate cached step digests.
pub(super) fn filter_tools(
    record: &WorkflowRunRecord,
    mut tools: Vec<ToolRecord>,
) -> Vec<ToolRecord> {
    if !record.used_tools.is_empty() {
        let pinned: std::collections::BTreeSet<&(String, String)> =
            record.used_tools.iter().collect();
        tools.retain(|tool| pinned.contains(&(tool.tool_id.clone(), tool.version.clone())));
    }
    tools
}

/// Splits prior log pages into bounded batches so long lineages never exceed one frame.
pub(super) fn replay_chunks(pages: &[RunLogPage]) -> Vec<Vec<RunLogPage>> {
    let mut chunks: Vec<Vec<RunLogPage>> = Vec::new();
    let mut current: Vec<RunLogPage> = Vec::new();
    let mut bytes = 0usize;
    for page in pages {
        let size = serde_json::to_vec(page).map_or(0, |v| v.len());
        if !current.is_empty() && bytes + size > REPLAY_CHUNK_BYTES {
            chunks.push(std::mem::take(&mut current));
            bytes = 0;
        }
        bytes += size;
        current.push(page.clone());
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

/// The values of a run with its pinned inputs as addresses the coordinator reads through the
/// node, a list where the request pinned several objects for one input.
pub(crate) fn run_inputs(record: &WorkflowRunRecord) -> Result<Value, CatalogError> {
    merge_run_inputs(
        record.node_id,
        &record.values_json,
        record.inputs_json.as_deref(),
    )
}

/// Merges a JSON object of workflow values with optional pinned inputs as `aruna://` addresses.
pub(crate) fn merge_run_inputs(
    local: NodeId,
    values_json: &str,
    inputs_json: Option<&str>,
) -> Result<Value, CatalogError> {
    let mut values: Map<String, Value> = crate::workflows::from_text(values_json)?;
    for value in values.values_mut() {
        normalize_remote_values(value, local);
    }
    let Some(inputs) = inputs_json else {
        return Ok(Value::Object(values));
    };
    let inputs: Map<String, Value> = crate::workflows::from_text(inputs)?;
    // A pin another node holds names that node, so the run reads it there.
    let address = |pin: &Value| -> Option<Value> {
        let bucket = pin.get("bucket")?.as_str()?;
        let key = pin.get("key")?.as_str()?;
        let version = Ulid::from_string(pin.get("version_id")?.as_str()?).ok()?;
        let node = (pin.get("source_node_id").and_then(Value::as_str))
            .and_then(|node| node.parse::<NodeId>().ok())
            .filter(|node| *node != local);
        Some(Value::String(match node {
            Some(node) => super::data::address_on(bucket, key, Some(version), node),
            None => super::data::address_of(bucket, key, Some(version)),
        }))
    };
    let mut merged = Value::Object(values);
    for (name, pin) in inputs {
        let value = match &pin {
            Value::Array(pins) => Value::Array(pins.iter().filter_map(address).collect()),
            other => address(other).unwrap_or(Value::Null),
        };
        // A name starting with `/` is an RFC 6901 pointer to the field or list entry it pins.
        let pointer = match name.starts_with('/') {
            true => {
                PointerBuf::parse(name.as_str()).map_err(|error| pointer_error(&name, &error))?
            }
            false => PointerBuf::from_tokens([name.as_str()]),
        };
        (pointer.assign(&mut merged, value)).map_err(|error| pointer_error(&name, &error))?;
    }
    Ok(merged)
}

/// The error for an input name that is not a valid pointer into the run's values.
fn pointer_error(name: &str, error: &dyn std::fmt::Display) -> CatalogError {
    CatalogError::Invalid(format!("input pointer {name:?} is invalid: {error}"))
}

/// Rewrites unversioned remote `aruna://` or `s3://` URIs in `value` to RFC 3986 `node@bucket`
/// authority form so CWL `loadListing` and IRI joins preserve the holder node across child paths.
fn normalize_remote_values(value: &mut Value, local: NodeId) {
    match value {
        Value::String(text) => {
            let scheme = if text.starts_with("aruna://") {
                Some("aruna://")
            } else if text.starts_with("s3://") {
                Some("s3://")
            } else {
                None
            };
            if let Some(scheme) = scheme
                && let Ok((bucket, key, None, Some(node))) = super::data::parse_address(text)
                && node != local
            {
                *text = super::data::format_address(scheme, &bucket, &key, None, Some(node));
            }
        }
        Value::Array(items) => {
            for item in items {
                normalize_remote_values(item, local);
            }
        }
        Value::Object(map) => {
            for item in map.values_mut() {
                normalize_remote_values(item, local);
            }
        }
        _ => {}
    }
}

/// Checks that the coordinator session opened.
fn session_opened(result: IoResult) -> Result<(), CatalogError> {
    match workflow_answer(result)? {
        WorkflowAnswer::Opened(Ok(())) => Ok(()),
        WorkflowAnswer::Opened(Err(error)) => Err(CatalogError::Coordinator(error)),
        _ => Err(crate::workflows::unexpected("WorkflowAnswer::Opened")),
    }
}

/// Checks that the coordinator took a message.
fn message_sent(result: IoResult) -> Result<(), CatalogError> {
    match workflow_answer(result)? {
        WorkflowAnswer::Sent(Ok(())) => Ok(()),
        WorkflowAnswer::Sent(Err(error)) => Err(CatalogError::Coordinator(error)),
        _ => Err(crate::workflows::unexpected("WorkflowAnswer::Sent")),
    }
}

/// One frame of the coordinator, sorted by what the host does with it.
#[derive(Clone, Debug, PartialEq)]
pub enum Inbound {
    /// A call answered by [`AnswerCallOperation`] beside the other calls.
    Call {
        call_id: u64,
        request: HostRpcRequest,
    },
    /// An upload opens; its chunks follow under the id the host gives.
    UploadStart {
        call_id: u64,
        address: String,
        size: u64,
    },
    /// One chunk of an open upload.
    UploadChunk {
        call_id: u64,
        upload_id: String,
        seq: u64,
        bytes: Vec<u8>,
        eof: bool,
    },
    /// A live event, applied in the order it came.
    Event(LiveWorkflowEvent),
    Finished(RunFinishedPayload),
    /// A frame no run session takes, like a second greeting.
    Unexpected(&'static str),
}

/// Sorts one frame of a run session.
pub fn inbound(frame: CoordinatorToHost) -> Inbound {
    match frame {
        CoordinatorToHost::RpcRequest { call_id, request } => match request {
            HostRpcRequest::StorageUploadStart { address, size, .. } => Inbound::UploadStart {
                call_id,
                address,
                size,
            },
            HostRpcRequest::StorageUploadChunk {
                upload_id,
                seq,
                bytes,
                eof,
            } => Inbound::UploadChunk {
                call_id,
                upload_id,
                seq,
                bytes,
                eof,
            },
            request => Inbound::Call { call_id, request },
        },
        CoordinatorToHost::LiveEvent { event, .. } => Inbound::Event(event),
        CoordinatorToHost::RunFinished(payload) => Inbound::Finished(payload),
        CoordinatorToHost::HelloAck { .. } => Inbound::Unexpected("a second greeting"),
        CoordinatorToHost::PreflightResponse { .. } => Inbound::Unexpected("a preflight answer"),
    }
}

/// What a call needs of this node besides the run: its routing and its view as an ingress.
#[derive(Clone, Debug, PartialEq)]
pub struct CallNode {
    pub node_id: NodeId,
    pub realm_id: RealmId,
    pub routing: NodeRouting,
    pub ingress: IngressNode,
    /// The features this node's operator turned off, which the run's tasks honor.
    pub disabled: std::collections::BTreeSet<aruna_core::structs::identity::features::Feature>,
}

#[derive(Debug, PartialEq)]
enum CallStep {
    Child,
    /// The verdict on an attempt, which its log entry follows.
    Judged(Box<RunLogEntry>, u64),
    Logged(u64),
    Select(String),
    Pin,
    Send(Box<HostRpcResult>),
}

/// Answers one host call of the coordinator and sends the answer: images, tasks, data, deliveries
/// and the run log, whose entry is stored before the acknowledgement leaves.
#[derive(Debug, PartialEq)]
pub struct AnswerCallOperation {
    run: WorkflowRunRecord,
    node: CallNode,
    call_id: u64,
    request: Option<HostRpcRequest>,
    step: CallStep,
}

impl Operation for AnswerCallOperation {
    type Output = HostRpcResult;
    type Error = CatalogError;

    fn first(&mut self) -> CallNext {
        let request = self.request.take().ok_or(IoError::Unfinished)?;
        self.start(request)
    }

    fn next(&mut self, result: IoResult) -> CallNext {
        match std::mem::replace(&mut self.step, CallStep::Child) {
            CallStep::Child => {
                let answer = result.child::<HostRpcResult, CatalogError>()?;
                self.answer(
                    answer.unwrap_or_else(|error| HostRpcResult::Failed(call_failure(error))),
                )
            }
            CallStep::Judged(entry, seq) => match result.child::<(), CatalogError>()? {
                Ok(()) => self.append(*entry, seq),
                Err(error) => self.answer(HostRpcResult::Failed(call_failure(error))),
            },
            CallStep::Logged(seq) => {
                let answer = match result.child::<(), CatalogError>()? {
                    Ok(()) => HostRpcResult::RunLogAck { seq },
                    Err(error) => HostRpcResult::Failed(call_failure(error)),
                };
                self.answer(answer)
            }
            CallStep::Select(image) => match compute_answer(result)? {
                ComputeAnswer::Selected(Some(facts)) => {
                    self.step = CallStep::Pin;
                    let resolve = ComputeEffect::ResolveImage {
                        backend: facts.name,
                        image,
                    };
                    Ok(Next::Call(IoCall::Effect(Box::new(Effect::Compute(
                        Box::new(resolve),
                    )))))
                }
                _ => self.answer(HostRpcResult::PinImage { pinned: None }),
            },
            CallStep::Pin => {
                let pinned = match compute_answer(result)? {
                    ComputeAnswer::Image(Ok(pinned)) => Some(pinned),
                    _ => None,
                };
                self.answer(HostRpcResult::PinImage { pinned })
            }
            CallStep::Send(answer) => match workflow_answer(result)? {
                WorkflowAnswer::Sent(Ok(())) => Ok(Next::Then {
                    output: *answer,
                    calls: vec![wake_call(self.run.run_id)],
                }),
                WorkflowAnswer::Sent(Err(error)) => Err(CatalogError::Coordinator(error)),
                _ => Err(crate::workflows::unexpected("WorkflowAnswer::Sent")),
            },
        }
    }
}

type CallNext = Result<Next<HostRpcResult>, CatalogError>;

impl AnswerCallOperation {
    pub fn new(
        run: WorkflowRunRecord,
        node: CallNode,
        call_id: u64,
        request: HostRpcRequest,
    ) -> Self {
        Self {
            run,
            node,
            call_id,
            request: Some(request),
            step: CallStep::Child,
        }
    }

    fn answer(&mut self, mut result: HostRpcResult) -> CallNext {
        let mut message = HostToCoordinator::RpcResponse {
            call_id: self.call_id,
            result: result.clone(),
        };
        if let Err(error) = aruna_workflow_contract::encode_message(&message) {
            result = HostRpcResult::Failed(ContractError::internal(format!(
                "the host answer could not be framed: {error}"
            )));
            message = HostToCoordinator::RpcResponse {
                call_id: self.call_id,
                result: result.clone(),
            };
        }
        self.step = CallStep::Send(Box::new(result));
        Ok(Next::Call(workflow_call(WorkflowEffect::Send {
            session: session_name(&self.run),
            message,
        })))
    }

    fn child<O>(&mut self, operation: O) -> CallNext
    where
        O: Operation<Output = HostRpcResult, Error = CatalogError> + 'static,
    {
        self.step = CallStep::Child;
        Ok(Next::Call(IoCall::child(operation)))
    }

    fn start(&mut self, request: HostRpcRequest) -> CallNext {
        let run = self.run.clone();
        let serving = (self.node.node_id, self.node.realm_id);
        match request {
            HostRpcRequest::PinImage { image, .. } => {
                self.step = CallStep::Select(image);
                let select = ComputeEffect::Select {
                    backend: None,
                    constraint: None,
                };
                Ok(Next::Call(IoCall::Effect(Box::new(Effect::Compute(
                    Box::new(select),
                )))))
            }
            HostRpcRequest::StartTask(task) => {
                let routing = self.node.routing.clone();
                let task = RunTaskOperation::new(run, self.node.ingress.clone(), task);
                self.child(task.routing(routing).disabled(self.node.disabled.clone()))
            }
            HostRpcRequest::TaskDirectoryPage { token, page } => {
                self.child(DirPageOperation::new(run.run_id, token, page))
            }
            HostRpcRequest::CancelTask { name } => {
                self.child(StopTasksOperation::new(run, serving, Some(name)))
            }
            HostRpcRequest::StopOrphans { .. } => {
                self.child(StopTasksOperation::new(run, serving, None))
            }
            HostRpcRequest::StorageStat { address } => self.read(DataCall::Stat { address }),
            HostRpcRequest::StorageList { address } => self.read(DataCall::List { address }),
            HostRpcRequest::StorageDownload { address, offset } => {
                self.read(DataCall::Download { address, offset })
            }
            HostRpcRequest::DeliverOutput {
                source_ref,
                target_path,
                create_only,
            } => {
                if target_path.ends_with('/') && source_ref.is_empty() {
                    let target = match delivery_target(&run, &target_path) {
                        Ok(target) => target,
                        Err(error) => return self.answer(HostRpcResult::Failed(error)),
                    };
                    let write = WriteObjectOperation::new(
                        (run, self.node.node_id),
                        self.node.routing.clone(),
                        target,
                        WriteBody::Bytes(Vec::new()),
                    )
                    .delivery(target_path)
                    .create_only(create_only);
                    return self.child(write);
                }
                let targets = resolve(&run, &source_ref)
                    .and_then(|source| Ok((source, delivery_target(&run, &target_path)?)));
                let (source, target) = match targets {
                    Ok(targets) => targets,
                    Err(error) => return self.answer(HostRpcResult::Failed(error)),
                };
                let write = WriteObjectOperation::new(
                    (run, self.node.node_id),
                    self.node.routing.clone(),
                    target,
                    WriteBody::Copy(source),
                )
                .delivery(target_path)
                .create_only(create_only);
                self.child(write)
            }
            HostRpcRequest::RunLogBegin { run_start_json } => {
                self.log(RunLogEntry::Begin { run_start_json }, 0)
            }
            HostRpcRequest::RunLogAppend {
                seq, change_json, ..
            } => self.log(RunLogEntry::Change { seq, change_json }, seq),
            HostRpcRequest::StorageUploadStart { .. }
            | HostRpcRequest::StorageUploadChunk { .. } => {
                let refused = ContractError::invalid("uploads are answered on the upload path");
                self.answer(HostRpcResult::Failed(refused))
            }
        }
    }

    fn read(&mut self, call: DataCall) -> CallNext {
        let read = ReadDataOperation::new(self.run.clone(), self.node.node_id, call);
        self.child(read)
    }

    fn log(&mut self, entry: RunLogEntry, seq: u64) -> CallNext {
        let Some((attempt, accepted)) = verdict_of(&entry) else {
            return self.append(entry, seq);
        };
        self.step = CallStep::Judged(Box::new(entry), seq);
        let verdict = VerdictOperation::new(&self.run, attempt, accepted);
        Ok(Next::Call(IoCall::retry(
            verdict,
            &self.run.run_id.to_bytes(),
        )))
    }

    fn append(&mut self, entry: RunLogEntry, seq: u64) -> CallNext {
        self.step = CallStep::Logged(seq);
        let append = AppendLogOperation::new(self.run.run_id, entry);
        Ok(Next::Call(IoCall::retry(
            append,
            &self.run.run_id.to_bytes(),
        )))
    }
}

/// The task number and attempt that a log entry judges, and whether the workflow accepted it.
fn verdict_of(entry: &RunLogEntry) -> Option<((u64, u32), bool)> {
    let RunLogEntry::Change { change_json, .. } = entry else {
        return None;
    };
    if change_json["change"] != "validated" {
        return None;
    }
    let task = change_json["task"].as_u64()?;
    let attempt = change_json["attempt"].as_u64()?.try_into().ok()?;
    Some(((task, attempt), change_json["accepted"].as_bool()?))
}

/// A failed call as the coordinator reads it; only a fault of the node may pass on a retry.
pub fn call_failure(error: CatalogError) -> ContractError {
    match error {
        CatalogError::NotFound => ContractError::NotFound {
            message: "not found".into(),
        },
        CatalogError::Forbidden => ContractError::Denied {
            message: "the run's creator may not do this".into(),
        },
        CatalogError::Invalid(message) | CatalogError::Conflict(message) => {
            ContractError::invalid(message)
        }
        CatalogError::Unsupported(message) => ContractError::unsupported(message),
        CatalogError::StorageRules(message) | CatalogError::Refused(message) => {
            ContractError::Denied { message }
        }
        other => ContractError::internal(other.to_string()),
    }
}

fn compute_answer(result: IoResult) -> Result<ComputeAnswer, CatalogError> {
    match result.event()? {
        Event::Compute(answer) => Ok(*answer),
        _ => Err(crate::workflows::unexpected("Event::Compute")),
    }
}

/// Checks where an upload goes before its chunks arrive; the answer names the upload.
#[derive(Debug, PartialEq)]
pub struct OpenUploadOperation {
    run: WorkflowRunRecord,
    local: NodeId,
    call_id: u64,
    address: String,
    target: Option<Target>,
    sent: bool,
}

impl OpenUploadOperation {
    pub fn new(run: WorkflowRunRecord, local: NodeId, call_id: u64, address: String) -> Self {
        Self {
            run,
            local,
            call_id,
            address,
            target: None,
            sent: false,
        }
    }
}

/// The upload id the host answers for the upload opened by call `call_id`.
pub fn upload_id(call_id: u64) -> String {
    format!("upload-{call_id}")
}

impl Operation for OpenUploadOperation {
    /// The target of an accepted upload; `None` when the call was refused.
    type Output = Option<Target>;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<Option<Target>>, CatalogError> {
        let result = match upload_target(&self.run, self.local, &self.address) {
            Ok(target) => {
                self.target = Some(target);
                HostRpcResult::UploadStarted {
                    upload_id: upload_id(self.call_id),
                }
            }
            Err(error) => HostRpcResult::Failed(error),
        };
        Ok(Next::Call(workflow_call(WorkflowEffect::Send {
            session: session_name(&self.run),
            message: HostToCoordinator::RpcResponse {
                call_id: self.call_id,
                result,
            },
        })))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<Target>>, CatalogError> {
        if std::mem::replace(&mut self.sent, true) {
            return Err(IoError::Unfinished.into());
        }
        match workflow_answer(result)? {
            WorkflowAnswer::Sent(Ok(())) => Ok(Next::Done(self.target.take())),
            WorkflowAnswer::Sent(Err(error)) => Err(CatalogError::Coordinator(error)),
            _ => Err(crate::workflows::unexpected("WorkflowAnswer::Sent")),
        }
    }
}

/// The state a task change of uwe stands for.
fn task_state(state: TaskState) -> RunState {
    match state {
        TaskState::Requested | TaskState::Retried => RunState::Queued,
        TaskState::Started => RunState::Running,
        TaskState::Finished | TaskState::Reused => RunState::Succeeded,
        TaskState::Failed => RunState::Failed,
        TaskState::Stopped => RunState::Cancelled,
    }
}

fn millis(time_ms: i64) -> Option<u64> {
    u64::try_from(time_ms).ok()
}

/// The task record a task change of uwe gives; the stored attempt keeps its child and files.
pub fn changed_task(run_id: Ulid, change: &TaskChange) -> WorkflowTaskRecord {
    let state = task_state(change.state);
    WorkflowTaskRecord {
        run_id,
        task_id: change.task_id,
        task_key: String::new(),
        step: change.step.clone(),
        name: change.name.clone(),
        state,
        attempt: change.attempt.unwrap_or(1),
        index: None,
        child_job_id: None,
        node_id: None,
        mode: None,
        cached: change.cached || change.state == TaskState::Reused,
        cache_key: None,
        deterministic: None,
        staged_bytes: None,
        cpu_seconds: None,
        max_rss_bytes: None,
        started_at_ms: change.started_ms.and_then(millis),
        finished_at_ms: change.ended_ms.and_then(millis),
        exit_code: change.exit_code,
        error: change.error.clone(),
        command: Vec::new(),
        image: None,
        image_digest: None,
        inputs: Vec::new(),
        outputs: Vec::new(),
        stdout_tail: Vec::new(),
        stderr_tail: Vec::new(),
    }
}

/// The changes a live event makes to the run; events without a record of their own make none.
pub fn event_changes(run_id: Ulid, event: &LiveWorkflowEvent) -> Vec<RunChange> {
    match event {
        LiveWorkflowEvent::RunStarted { .. } => vec![RunChange::State {
            state: RunState::Running,
            error: None,
        }],
        LiveWorkflowEvent::TaskChanged(change) => {
            vec![RunChange::Task(Box::new(changed_task(run_id, change)))]
        }
        LiveWorkflowEvent::TaskLog { .. }
        | LiveWorkflowEvent::TaskUsage { .. }
        | LiveWorkflowEvent::TaskMarked { .. }
        | LiveWorkflowEvent::Progress(_)
        | LiveWorkflowEvent::Printed { .. }
        | LiveWorkflowEvent::RunEnded { .. } => Vec::new(),
    }
}

/// The state a finished run ends in. A fault of the host or the coordinator proves no failure
/// of the workflow, so the run stays without a verdict and its job undecided; a stopped run
/// whose child tasks were not all stopped stays cancelling, so a repeated cancel stops them.
pub fn finished_state(finished: &RunFinishedPayload) -> RunState {
    match (finished.stopped, finished.success, finished.retryable) {
        (true, _, true) => RunState::Cancelling,
        (true, ..) => RunState::Cancelled,
        (false, true, _) => RunState::Succeeded,
        (false, false, true) => RunState::Unknown,
        (false, false, false) => RunState::Failed,
    }
}

#[derive(Debug, PartialEq)]
enum FinishStep {
    Record,
    Close(Box<WorkflowRunRecord>),
}

/// Records how a run ended and closes its coordinator session.
#[derive(Debug, PartialEq)]
pub struct FinishRunOperation {
    run_id: Ulid,
    /// The start of the run that ended, and its session.
    attempt: u32,
    session: String,
    state: RunState,
    error: Option<String>,
    step: FinishStep,
}

impl FinishRunOperation {
    pub fn new(run: &WorkflowRunRecord, state: RunState, error: Option<String>) -> Self {
        Self {
            run_id: run.run_id,
            attempt: run.attempts,
            session: session_name(run),
            state,
            error,
            step: FinishStep::Record,
        }
    }

    /// The end the coordinator reported.
    pub fn reported(run: &WorkflowRunRecord, finished: &RunFinishedPayload) -> Self {
        let error = match finished_state(finished) {
            RunState::Succeeded => None,
            _ => finished.error.clone(),
        };
        Self::new(run, finished_state(finished), error)
    }

    /// Ends a cancelled run whose coordinator failed to stop within [`CANCEL_GRACE`].
    pub fn cancel_timed_out(run: &WorkflowRunRecord) -> Self {
        Self::new(
            run,
            RunState::Cancelled,
            Some(CANCEL_GRACE_REASON.to_owned()),
        )
    }
}

impl Operation for FinishRunOperation {
    type Output = WorkflowRunRecord;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        let change = RunChange::State {
            state: self.state,
            error: self.error.clone(),
        };
        let attempt = Some(self.attempt);
        Ok(Next::Call(start_call(self.run_id, attempt, vec![change])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        match std::mem::replace(&mut self.step, FinishStep::Record) {
            FinishStep::Record => {
                let record = changed(result)?;
                self.step = FinishStep::Close(Box::new(record));
                Ok(Next::Call(workflow_call(WorkflowEffect::Close {
                    session: std::mem::take(&mut self.session),
                })))
            }
            // A session that is gone already is closed as far as this run is concerned.
            FinishStep::Close(record) => match workflow_answer(result)? {
                WorkflowAnswer::Closed(_) => Ok(Next::Then {
                    output: *record,
                    calls: vec![wake_call(self.run_id)],
                }),
                _ => Err(crate::workflows::unexpected("WorkflowAnswer::Closed")),
            },
        }
    }
}

#[derive(Debug, PartialEq)]
enum FinalizeStep {
    Run,
    Stop,
    Tasks,
    Provenance,
    Replicate,
    Owe,
}

/// The jobs that a [`FinalizeRunOperation`] stops first, as an ended run needs none of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stops {
    /// Those of tasks that still run by the record: the coordinator reported the end.
    Running,
    /// Also those of cancelled tasks, which no coordinator stopped for sure.
    All,
}

/// Restores the tasks that a continued run did not repeat, writes its provenance crate (if
/// terminal) and replicates its final run log to holders.
/// The holders that missed it go into the run's delivery row, which the prune pass works off.
#[derive(Debug, PartialEq)]
pub struct FinalizeRunOperation {
    run_id: Ulid,
    local: (NodeId, RealmId),
    stops: Stops,
    step: FinalizeStep,
}

impl FinalizeRunOperation {
    pub fn new(run_id: Ulid, local: (NodeId, RealmId)) -> Self {
        Self {
            run_id,
            local,
            stops: Stops::Running,
            step: FinalizeStep::Run,
        }
    }

    /// Which jobs are stopped first, here other than those that still run.
    pub fn stops(mut self, stops: Stops) -> Self {
        self.stops = stops;
        self
    }

    /// The engine stops the tasks beside a failed one itself, and is not told when that did not
    /// reach their node.
    fn stops_all(&self, run: &WorkflowRunRecord) -> bool {
        self.stops == Stops::All || matches!(run.state, RunState::Failed | RunState::Unknown)
    }

    fn restore(&mut self) -> Result<Next<()>, CatalogError> {
        self.step = FinalizeStep::Tasks;
        let restore = RestoreSideOperation::new(self.run_id);
        Ok(Next::Call(IoCall::child(restore)))
    }
}

impl Operation for FinalizeRunOperation {
    type Output = ();
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<()>, CatalogError> {
        self.step = FinalizeStep::Run;
        Ok(Next::Call(super::read_run(self.run_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, CatalogError> {
        match std::mem::replace(&mut self.step, FinalizeStep::Replicate) {
            FinalizeStep::Run => {
                let left = |run: &WorkflowRunRecord| {
                    // The counts tell it without a read of every task; side rows are not in them.
                    let open = |step: &StepRecord| step.queued + step.running + step.cancelled > 0;
                    !run.state.is_active() && (run.attempts > 1 || run.steps.iter().any(open))
                };
                let Some(run) = super::run_answer(result)?.filter(left) else {
                    return self.restore();
                };
                self.step = FinalizeStep::Stop;
                let all = self.stops_all(&run);
                let stop = StopTasksOperation::new(run, self.local, None);
                Ok(Next::Call(IoCall::child(match all {
                    true => stop,
                    false => stop.only_running(),
                })))
            }
            FinalizeStep::Stop => {
                match result.child::<HostRpcResult, CatalogError>()? {
                    Ok(HostRpcResult::Failed(error)) => {
                        warn!(%error, run = %self.run_id, "jobs of an ended run were not stopped");
                    }
                    Err(error) => {
                        warn!(%error, run = %self.run_id, "jobs of an ended run were not stopped");
                    }
                    Ok(_) => {}
                }
                self.restore()
            }
            FinalizeStep::Tasks => {
                if let Err(error) = result.child::<(), CatalogError>()? {
                    warn!(%error, run = %self.run_id, "tasks of earlier starts were not restored");
                }
                self.step = FinalizeStep::Provenance;
                let write = WriteProvenanceOperation::new(self.run_id, self.local);
                Ok(Next::Call(IoCall::child(write)))
            }
            FinalizeStep::Provenance => {
                if let Err(error) = result.child::<WorkflowRunRecord, CatalogError>()? {
                    warn!(%error, run = %self.run_id, "the run crate was not written");
                }
                let replicate = ReplicateLogOperation::new(self.run_id, self.local, 0);
                Ok(Next::Call(IoCall::child(replicate)))
            }
            FinalizeStep::Replicate => {
                let missed = match result.child::<SendReport, CatalogError>()? {
                    Ok(sent) => sent.missed,
                    // A run deleted since it ended owes no copy.
                    Err(CatalogError::NotFound) => return Ok(Next::Done(())),
                    Err(error) => return Err(error),
                };
                if missed.is_empty() {
                    return Ok(Next::Done(()));
                }
                // Written before the job settles: a crash or error before it runs this step again.
                self.step = FinalizeStep::Owe;
                let run_id = self.run_id;
                let build = move || PlanOperation::new(OwePlan(run_id, missed.clone()));
                Ok(Next::Call(IoCall::retry_with(build, &run_id.to_bytes())))
            }
            FinalizeStep::Owe => {
                result.child::<(), CatalogError>()??;
                Ok(Next::Done(()))
            }
        }
    }
}

/// Adds holders to the run's delivery row and counts the miss. The end and the cancel of a run both
/// finalize it, and each may have missed others, or the same ones with a newer copy.
#[derive(Debug, PartialEq)]
pub(super) struct OwePlan(pub(super) Ulid, pub(super) BTreeSet<NodeId>);

impl RowPlan for OwePlan {
    type Output = ();
    type Error = CatalogError;

    fn plan(&self, rows: &mut PlanRows) -> Result<Planned<()>, PlanStop<CatalogError>> {
        let key = run_key(self.0);
        let stored = rows.read(RUN_DELIVERY_KEYSPACE, key.clone())?;
        // A row that does not read names no holder.
        let stored = stored.and_then(|row| decode_owed(&row).ok());
        let (misses, mut owed) = stored.unwrap_or_default();
        owed.extend(&self.1);
        let owed = encode_owed(misses.wrapping_add(1), &owed).into();
        let row = (RUN_DELIVERY_KEYSPACE, key, owed);
        Ok(Planned::changes((), Vec::new(), vec![row]))
    }
}

/// Applies the changes of one live event, in the order the events came.
#[derive(Debug, PartialEq)]
pub struct ApplyEventOperation {
    run_id: Ulid,
    /// The start of the run that the event came from.
    attempt: Option<u32>,
    changes: Vec<RunChange>,
}

impl ApplyEventOperation {
    pub fn new(run_id: Ulid, event: &LiveWorkflowEvent) -> Self {
        Self {
            run_id,
            attempt: None,
            changes: event_changes(run_id, event),
        }
    }

    /// Refuses the event once a later start than `attempt` began.
    pub fn of_start(mut self, attempt: u32) -> Self {
        self.attempt = Some(attempt);
        self
    }
}

impl Operation for ApplyEventOperation {
    /// The run after the event; `None` when the event changes nothing stored.
    type Output = Option<WorkflowRunRecord>;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        if self.changes.is_empty() {
            return Ok(Next::Done(None));
        }
        let changes = std::mem::take(&mut self.changes);
        Ok(Next::Call(start_call(self.run_id, self.attempt, changes)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        Ok(Next::Then {
            output: Some(changed(result)?),
            calls: vec![wake_call(self.run_id)],
        })
    }
}

/// One message to, or the next frame from, a run's coordinator session.
#[derive(Debug, PartialEq)]
pub struct SessionOperation {
    effect: Option<WorkflowEffect>,
    step: SessionStep,
}

/// The effect a [`SessionOperation`] asked for, which decides the one answer kind that fits.
#[derive(Clone, Copy, Debug, PartialEq)]
enum SessionStep {
    Receive,
    Send,
    Close,
}

impl SessionStep {
    fn answer(self) -> &'static str {
        match self {
            Self::Receive => "WorkflowAnswer::Received",
            Self::Send => "WorkflowAnswer::Sent",
            Self::Close => "WorkflowAnswer::Closed",
        }
    }
}

impl SessionOperation {
    /// Waits for the next frame of the run's session.
    pub fn receive(session: String) -> Self {
        Self {
            effect: Some(WorkflowEffect::Receive { session }),
            step: SessionStep::Receive,
        }
    }

    /// Sends one message to the run's session.
    pub fn send(session: String, message: HostToCoordinator) -> Self {
        Self {
            effect: Some(WorkflowEffect::Send { session, message }),
            step: SessionStep::Send,
        }
    }

    /// Asks the coordinator to stop the run's tasks and end it as stopped.
    pub fn cancel(session: String, reason: impl Into<String>) -> Self {
        Self::send(
            session,
            HostToCoordinator::Cancel {
                reason: reason.into(),
            },
        )
    }

    /// Ends the session and its coordinator attempt.
    pub fn close(session: String) -> Self {
        Self {
            effect: Some(WorkflowEffect::Close { session }),
            step: SessionStep::Close,
        }
    }
}

impl Operation for SessionOperation {
    /// The frame a receive got; `None` for every other call and for a channel that ended.
    type Output = Option<CoordinatorToHost>;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        let effect = self.effect.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(workflow_call(effect)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        let answer = match (self.step, workflow_answer(result)?) {
            (SessionStep::Receive, WorkflowAnswer::Received(frame)) => frame,
            (SessionStep::Send, WorkflowAnswer::Sent(sent))
            | (SessionStep::Close, WorkflowAnswer::Closed(sent)) => sent.map(|()| None),
            (step, _) => return Err(crate::workflows::unexpected(step.answer())),
        };
        answer.map(Next::Done).map_err(CatalogError::Coordinator)
    }
}

#[derive(Debug)]
struct OpenUpload {
    next_seq: u64,
    received: u64,
    declared: u64,
}

/// The uploads of one session whose chunks are still arriving.
#[derive(Debug, Default)]
pub struct Uploads {
    open: BTreeMap<String, OpenUpload>,
}

/// What the host does with one upload chunk.
#[derive(Debug, PartialEq)]
pub enum Chunk {
    /// Send this answer now without touching any stream.
    Answer(HostRpcResult),
    /// Drop and abort the open upload stream, then send this refusal.
    Abort(ContractError),
    /// Forward `bytes` into the open upload stream and acknowledge `seq`.
    Forward { seq: u64, bytes: Vec<u8> },
    /// Forward the final `bytes`, close the stream cleanly and reply once stored.
    Finish { seq: u64, bytes: Vec<u8> },
}

impl Uploads {
    /// Starts tracking the chunks of the upload opened by call `call_id`.
    pub fn open(&mut self, call_id: u64, declared: u64) {
        self.open.insert(
            upload_id(call_id),
            OpenUpload {
                next_seq: 0,
                received: 0,
                declared,
            },
        );
    }

    /// Drops tracking for an upload whose backing write failed early.
    pub fn abort(&mut self, upload_id: &str) {
        self.open.remove(upload_id);
    }

    pub fn chunk(&mut self, upload_id: &str, seq: u64, bytes: Vec<u8>, eof: bool) -> Chunk {
        let Some(state) = self.open.get_mut(upload_id) else {
            let refused = ContractError::invalid(format!("no open upload {upload_id}"));
            return Chunk::Answer(HostRpcResult::Failed(refused));
        };
        if seq != state.next_seq {
            let expected = state.next_seq;
            self.open.remove(upload_id);
            let refused = ContractError::invalid(format!(
                "expected chunk {expected} of {upload_id}, got {seq}"
            ));
            return Chunk::Abort(refused);
        }
        if bytes.len() > DATA_CHUNK_BYTES || (bytes.is_empty() && !eof) {
            self.open.remove(upload_id);
            let refused =
                ContractError::invalid(format!("chunk {seq} of {upload_id} is out of bounds"));
            return Chunk::Abort(refused);
        }
        let Some(total) = state.received.checked_add(bytes.len() as u64) else {
            self.open.remove(upload_id);
            let refused = ContractError::invalid(format!("upload {upload_id} size overflows"));
            return Chunk::Abort(refused);
        };
        let declared = state.declared;
        if total > declared || (eof && total != declared) {
            self.open.remove(upload_id);
            let refused = ContractError::invalid(format!(
                "upload {upload_id} size does not match declared length {declared}"
            ));
            return Chunk::Abort(refused);
        }
        state.next_seq += 1;
        state.received = total;
        if !eof {
            return Chunk::Forward { seq, bytes };
        }
        self.open.remove(upload_id);
        Chunk::Finish { seq, bytes }
    }
}
