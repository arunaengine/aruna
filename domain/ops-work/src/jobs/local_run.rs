//! Accepts owner-initiated local runs on a user device and reads its compute plane as calls.
//! Only the owner's work runs here; staging reads the realm-held inputs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::ResourceEnvelope;
use aruna_core::compute::effect::{ComputeAnswer, ComputeEffect};
use aruna_core::id::NodeId;
use aruna_core::node::state::{DrainState, DrainStateError, DrainStateOperation};
use aruna_core::operation::Operation;
use aruna_core::scheduling::eligibility::RejectionVerdict;
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::input::{
    ExecutionSpec, InputMode, InputSource, JobPayload, OutputDestination, WORKFLOW_RUN_TAG,
};
use aruna_core::structs::execution::job::local::{JobRecord, LocalAdmission, WorkspaceMode};
use aruna_core::structs::identity::auth::{AuthContext, SessionRef};
use aruna_core::structs::identity::features::{Feature, resolve};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::read_grant::READ_OPERATION;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use crate::jobs::device_admission::{BackendAdmission, select_offer};
use crate::jobs::lifecycle::{input_reference, source_error, written_buckets};
use crate::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
use crate::jobs::store::list_jobs::{ListJobsError, ListJobsOperation};
use crate::jobs::submit::execution::{ExecutionSubmission, SubmitExecutionOperation};
use crate::jobs::workflow::compute::{compute_answer, compute_call};
use aruna_core::job_request::{SubmitJobError, SubmitJobResult};
use aruna_ops_data::s3::bucket::write_guard::{BucketGuardError, BucketGuardOperation};
use aruna_ops_data::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use aruna_ops_data::s3::object::read_access::{SourceReadError, SourceReadOperation};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::mutate_placement::node_kind;

/// Unfinished runs one page of a status scan reads at a time.
const MAX_RUN_SCAN: usize = 64;

/// One owner-initiated run of the local executor.
#[derive(Clone, Debug, PartialEq)]
pub struct LocalExecutionConfig {
    pub spec: ExecutionSpec,
    /// The user this device is enrolled for; every local run is theirs.
    pub owner: UserId,
    /// This device, which owns the job it is about to accept.
    pub node_id: NodeId,
    pub idempotency_key: Option<String>,
    pub workspace_mode: WorkspaceMode,
    pub retention_ms: u64,
}

/// Why a device refused a local run.
#[derive(Debug, Error, PartialEq)]
pub enum LocalExecutionError {
    #[error("this node is not a user device")]
    NotADevice,
    #[error("this device runs jobs for its owner only")]
    NotOwner,
    #[error("this device's compute plane is paused")]
    Paused,
    #[error("this device has no compute backend for the request")]
    NoExecutor,
    #[error("this device does not run the request: {0}")]
    Unsupported(&'static str),
    /// Every backend of the right kind excludes the request; the first reason is kept.
    #[error("no compute backend on this device takes the request: {}", .0.reason())]
    Refused(RejectionVerdict),
    #[error("input {bucket}/{key} is not on this device")]
    InputNotLocal { bucket: String, key: String },
    /// The request itself asks for a copy this device may never make.
    #[error("input {bucket}/{key} cannot be copied onto this device: {reason}")]
    InputRefused {
        bucket: String,
        key: String,
        reason: String,
    },
    #[error(transparent)]
    Submit(#[from] SubmitJobError),
    #[error("device state unavailable: {0}")]
    Unavailable(String),
}

impl From<IoError> for LocalExecutionError {
    fn from(error: IoError) -> Self {
        Self::Unavailable(error.to_string())
    }
}

/// Accepts one local run. Refusals are decided before the job exists; the admitting transaction
/// bounds concurrent submissions. The run goes to the first backend that takes it by the rules
/// planning applies, and the job stores that backend with the values it was admitted under.
#[derive(Debug, PartialEq)]
pub struct LocalRunOperation {
    config: LocalExecutionConfig,
    serving: Option<(NodeId, RealmId)>,
    /// The chosen backend's concurrency ceiling, which bounds this owner's active runs.
    active_cap: Option<u32>,
    admission: Option<LocalAdmission>,
    /// The features this device's operator turned off.
    disabled: BTreeSet<Feature>,
    /// Who writes the outputs; `None` is the owner with no request context.
    writer: Option<OutputWriter>,
    now_ms: u64,
    step: RunStep,
}

#[derive(Debug, PartialEq)]
enum RunStep {
    Config,
    Drain,
    /// The guards of the buckets the run writes that are left after the one asked.
    Guard(VecDeque<String>),
    /// The write checks of the buckets the run writes that are left after the one asked.
    Access(VecDeque<String>),
    Offers,
    Admission,
    /// The policies of the input at `index` about the assistant tool that submits the run.
    Allowed {
        index: usize,
        version: Option<Ulid>,
    },
    /// The head of the input at `index`, requested at `version` when the run named one.
    Input {
        index: usize,
        version: Option<Ulid>,
    },
    Submit,
}

type RunTurn = Result<Next<SubmitJobResult>, LocalExecutionError>;

impl Operation for LocalRunOperation {
    type Output = SubmitJobResult;
    type Error = LocalExecutionError;

    fn first(&mut self) -> RunTurn {
        let realm_id = self.config.owner.realm_id;
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
    }

    fn next(&mut self, result: IoResult) -> RunTurn {
        match self.step {
            RunStep::Config => match result.child::<RealmConfigDocument, GetConfigError>()? {
                Ok(realm) => self.check_owner(&realm),
                Err(error) => {
                    warn!(%error, "realm config unavailable for a local run");
                    Err(unavailable("realm configuration"))
                }
            },
            RunStep::Drain => {
                let drain = result.child::<DrainState, DrainStateError>()?;
                if drain.map_err(unavailable)?.operator_draining {
                    return Err(LocalExecutionError::Paused);
                }
                local_staging(&self.config.spec, self.config.workspace_mode)?;
                self.access(written_buckets(&self.config.spec, None, None))
            }
            RunStep::Guard(_) => {
                let RunStep::Guard(buckets) = std::mem::replace(&mut self.step, RunStep::Offers)
                else {
                    return Err(unavailable("the run lost its bucket checks"));
                };
                match result.child::<(), BucketGuardError>()? {
                    // Offered directories keep the write rules of their own paths.
                    Ok(()) | Err(BucketGuardError::ReadOnly(_)) => self.guard(buckets),
                    Err(BucketGuardError::TableBucket(bucket)) => {
                        Err(SubmitJobError::TableBucket(bucket).into())
                    }
                    Err(error) => Err(unavailable(error)),
                }
            }
            RunStep::Access(_) => {
                let RunStep::Access(buckets) = std::mem::replace(&mut self.step, RunStep::Offers)
                else {
                    return Err(unavailable("the run lost its bucket checks"));
                };
                let checked = result.child::<BucketInfo, OutputAccessError>()?;
                checked.map_err(SubmitJobError::from)?;
                self.access(buckets)
            }
            RunStep::Offers => self.select(compute_answer(result)?),
            RunStep::Admission => {
                let admission = result.child::<LocalAdmission, LocalExecutionError>()??;
                self.admission = Some(admission);
                self.next_input(0)
            }
            RunStep::Allowed { index, version } => {
                let allowed = result.child::<GroupId, SourceReadError>()?;
                let (bucket, key) = self.object_of(index)?;
                let reference = input_reference(bucket, key, None);
                allowed.map_err(|error| source_error(&reference, error))?;
                self.head_input(index, version)
            }
            RunStep::Input { index, version } => self.pin_input(index, version, result),
            RunStep::Submit => {
                let submitted = result.child::<SubmitJobResult, SubmitJobError>()??;
                Ok(Next::Done(submitted))
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

impl LocalRunOperation {
    pub fn new(config: LocalExecutionConfig, serving: Option<(NodeId, RealmId)>) -> Self {
        Self {
            config,
            serving,
            active_cap: None,
            admission: None,
            disabled: BTreeSet::new(),
            writer: None,
            now_ms: 0,
            step: RunStep::Config,
        }
    }

    /// Refuses the run where this device's operator or the realm turned runs off.
    pub fn with_disabled(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled = disabled;
        self
    }

    /// Checks the output writes for the transport's caller and request context.
    pub fn with_writer(mut self, writer: Option<OutputWriter>) -> Self {
        self.writer = writer;
        self
    }

    /// Chooses the backend; with none, the first backend's reason refuses the run.
    fn select(&mut self, answer: ComputeAnswer) -> RunTurn {
        let ComputeAnswer::Offers(offers) = answer else {
            return Err(LocalExecutionError::NoExecutor);
        };
        let offer = select_offer(&offers, &self.config.spec).map_err(|refusal| {
            refusal.map_or(
                LocalExecutionError::NoExecutor,
                LocalExecutionError::Refused,
            )
        })?;
        self.config.spec.backend = Some(offer.name().to_string());
        self.active_cap = offer.caps().limits.max_concurrent;
        self.step = RunStep::Admission;
        Ok(Next::Call(IoCall::child(BackendAdmission::new(
            offer.clone(),
        ))))
    }

    fn check_owner(&mut self, realm: &RealmConfigDocument) -> RunTurn {
        let owner = node_kind(realm, self.config.node_id)
            .and_then(|kind| kind.owner())
            .ok_or(LocalExecutionError::NotADevice)?;
        if owner != self.config.owner {
            return Err(LocalExecutionError::NotOwner);
        }
        let group = self.config.spec.group_id;
        if !resolve(realm, &self.disabled, Feature::Runs, Some(&group)).on {
            return Err(SubmitJobError::RunsOff.into());
        }
        self.step = RunStep::Drain;
        Ok(Next::Call(IoCall::child(DrainStateOperation::new())))
    }

    /// Refuses a run that writes a table bucket before it takes a backend, one bucket per turn.
    fn guard(&mut self, mut buckets: VecDeque<String>) -> RunTurn {
        let Some(bucket) = buckets.pop_front() else {
            self.step = RunStep::Offers;
            return Ok(Next::Call(compute_call(ComputeEffect::Offers)));
        };
        self.step = RunStep::Guard(buckets);
        Ok(Next::Call(IoCall::child(BucketGuardOperation::new(bucket))))
    }

    /// Refuses a run whose owner may not write a bucket it writes, one bucket per turn. It runs
    /// before the table guards, so a table bucket of another group answers as a missing bucket.
    fn access(&mut self, mut buckets: VecDeque<String>) -> RunTurn {
        let Some(bucket) = buckets.pop_front() else {
            return self.guard(written_buckets(&self.config.spec, None, None));
        };
        let owner = self.config.owner;
        let writer = (self.writer.clone())
            .unwrap_or_else(|| OutputWriter::submitter(AuthContext::new(owner, owner.realm_id)));
        let scope = (self.config.spec.group_id, self.config.node_id);
        let check = OutputAccessOperation::new(Some(writer), scope, &bucket);
        self.step = RunStep::Access(buckets);
        Ok(Next::Call(IoCall::child(check)))
    }

    /// Refuses at submit time what staging could only discover mid-run: other-node inputs are
    /// fetched by exact version, local ones must be readable and open inputs are pinned to the
    /// version staging will read.
    fn next_input(&mut self, start: usize) -> RunTurn {
        let node_id = self.config.node_id;
        for index in start..self.config.spec.inputs.len() {
            let input = &self.config.spec.inputs[index];
            let remote = input.source_node_id.filter(|source| *source != node_id);
            let InputSource::S3 {
                bucket,
                key,
                version_id,
            } = &input.source
            else {
                if self.config.spec.tags.contains_key(WORKFLOW_RUN_TAG) {
                    continue;
                }
                return Err(LocalExecutionError::Unsupported(
                    "inline inputs are for plugin tasks only",
                ));
            };
            if remote.is_some() {
                remote_version(bucket, key, version_id.as_deref())?;
                continue;
            }
            let version = (version_id.as_deref().map(Ulid::from_string))
                .transpose()
                .map_err(|_| missing_input(bucket, key))?;
            let asked = (self.writer.as_ref()).and_then(|writer| Some((writer, writer.tool()?)));
            let Some((writer, tool)) = asked else {
                return self.head_input(index, version);
            };
            // The run reads as its owner later, so only here the tool is known.
            let object = (bucket.as_str(), key.as_str());
            let check =
                SourceReadOperation::of_object(&writer.auth, node_id, object, READ_OPERATION);
            self.step = RunStep::Allowed { index, version };
            return Ok(Next::Call(IoCall::child(check.for_tool(Some(tool)))));
        }
        self.submit()
    }

    /// The bucket and key that the input at `index` names.
    fn object_of(&self, index: usize) -> Result<(&str, &str), LocalExecutionError> {
        let input = (self.config.spec.inputs.get(index)).ok_or(IoError::Unfinished)?;
        match &input.source {
            InputSource::S3 { bucket, key, .. } => Ok((bucket, key)),
            InputSource::Inline { .. } => Err(LocalExecutionError::Unsupported(
                "inline inputs are for plugin tasks only",
            )),
        }
    }

    fn head_input(&mut self, index: usize, version: Option<Ulid>) -> RunTurn {
        let (bucket, key) = self.object_of(index)?;
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            version_id: version,
        });
        self.step = RunStep::Input { index, version };
        Ok(Next::Call(IoCall::child(head)))
    }

    /// Pins the input to the exact local version the run will read, from the head when the
    /// request named none.
    fn pin_input(&mut self, index: usize, version: Option<Ulid>, result: IoResult) -> RunTurn {
        let head = result.child::<HeadObjectResult, HeadObjectError>()?;
        let input = (self.config.spec.inputs.get_mut(index)).ok_or(IoError::Unfinished)?;
        let InputSource::S3 {
            bucket,
            key,
            version_id,
        } = &mut input.source
        else {
            return Err(LocalExecutionError::Unsupported(
                "inline inputs are for plugin tasks only",
            ));
        };
        let pinned = match head {
            Ok(head) => head.resolved_version_id.or(head.version_id).or(version),
            Err(
                HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker,
            ) => None,
            Err(error) => return Err(unavailable(error)),
        };
        let pinned = pinned.ok_or_else(|| missing_input(bucket, key))?;
        *version_id = Some(pinned.to_string());
        self.next_input(index + 1)
    }

    fn submit(&mut self) -> RunTurn {
        let config = &self.config;
        let mut spec = config.spec.clone();
        pin_outputs(&mut spec, config.node_id);
        let session = (self.writer.as_ref()).and_then(|writer| writer.auth.session.as_ref());
        let session = session.map(SessionRef::id_and_kind);
        let submit = SubmitExecutionOperation::new(ExecutionSubmission {
            spec,
            created_by: config.owner,
            owner_node_id: config.node_id,
            idempotency_key: config.idempotency_key.clone(),
            workspace_mode: config.workspace_mode,
            workspace_bucket: None,
            retention_ms: config.retention_ms,
            active_cap: self.active_cap,
            serving: self.serving,
            now_ms: self.now_ms,
            local_admission: self.admission.clone(),
        })
        .with_session(session);
        self.step = RunStep::Submit;
        Ok(Next::Call(IoCall::child(submit)))
    }
}

/// This device's compute plane as the owner's tools see it.
#[derive(Debug, Clone, PartialEq)]
pub struct ComputeStatus {
    pub enabled: bool,
    /// Wire kind of the backend a local run would select.
    pub backend: Option<String>,
    pub healthy: bool,
    /// A paused plane accepts no local run at all.
    pub paused: bool,
    pub limits: ResourceEnvelope,
    pub running: u32,
    pub queued: u32,
    /// Why a local run would be refused right now, if it would be.
    pub message: Option<String>,
}

/// What the selected backend reports about itself.
pub struct BackendState {
    pub kind: Option<String>,
    pub limits: ResourceEnvelope,
    pub failure: Option<String>,
}

pub fn status_of(plane: BackendState, runs: LocalRuns) -> ComputeStatus {
    let enabled = plane.kind.is_some();
    ComputeStatus {
        enabled,
        backend: plane.kind,
        healthy: enabled && plane.failure.is_none(),
        paused: runs.paused,
        limits: plane.limits,
        running: runs.running,
        queued: runs.queued,
        message: match runs.paused {
            true => Some(LocalExecutionError::Paused.to_string()),
            false => plane.failure,
        },
    }
}

/// The owner's runs this device has not finished, and whether its plane is paused.
#[derive(Debug, PartialEq)]
pub struct LocalRuns {
    running: u32,
    queued: u32,
    paused: bool,
}

/// Counts the owner's unfinished runs page by page, then reads the operator drain.
#[derive(Debug, PartialEq)]
pub struct LocalRunsOperation {
    owner: UserId,
    running: u32,
    queued: u32,
    draining: bool,
}

impl Operation for LocalRunsOperation {
    type Output = LocalRuns;
    type Error = LocalExecutionError;

    fn first(&mut self) -> Result<Next<LocalRuns>, LocalExecutionError> {
        Ok(self.page(None))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<LocalRuns>, LocalExecutionError> {
        if self.draining {
            let drain = result.child::<DrainState, DrainStateError>()?;
            return Ok(Next::Done(LocalRuns {
                running: self.running,
                queued: self.queued,
                paused: drain.map_err(unavailable)?.operator_draining,
            }));
        }
        let page = result.child::<(Vec<JobRecord>, Option<Vec<u8>>), ListJobsError>()?;
        let (records, next) = page.map_err(unavailable)?;
        let queued = (records.iter())
            .filter(|record| record.state == JobState::Queued)
            .count();
        self.running = self.running.saturating_add((records.len() - queued) as u32);
        self.queued = self.queued.saturating_add(queued as u32);
        if let Some(cursor) = next {
            return Ok(self.page(Some(cursor)));
        }
        self.draining = true;
        Ok(Next::Call(IoCall::child(DrainStateOperation::new())))
    }
}

impl LocalRunsOperation {
    pub fn new(owner: UserId) -> Self {
        Self {
            owner,
            running: 0,
            queued: 0,
            draining: false,
        }
    }

    fn page(&self, cursor: Option<Vec<u8>>) -> Next<LocalRuns> {
        let filter: fn(&JobRecord) -> bool = unfinished_run;
        let list = ListJobsOperation::new(self.owner, cursor, MAX_RUN_SCAN, filter);
        Next::Call(IoCall::child(list))
    }
}

fn unavailable(error: impl std::fmt::Display) -> LocalExecutionError {
    LocalExecutionError::Unavailable(error.to_string())
}

/// Pins every declared output to this device, the only node that will ever
/// write them.
fn pin_outputs(spec: &mut ExecutionSpec, node_id: NodeId) {
    for output in &mut spec.file_outputs {
        if let OutputDestination::S3 { .. } = output.destination {
            output.destination_node_id = Some(node_id);
        }
    }
}

fn unfinished_run(record: &JobRecord) -> bool {
    matches!(record.payload, JobPayload::Execution(_)) && !record.state.is_terminal()
}

/// A device stages every input as a file and forwards no bucket name: a mount
/// needs an S3 endpoint it does not expose, and it names no workspace bucket.
fn local_staging(spec: &ExecutionSpec, mode: WorkspaceMode) -> Result<(), LocalExecutionError> {
    if mode == WorkspaceMode::Existing {
        return Err(LocalExecutionError::Unsupported(
            "a local run does not accept a workspace bucket",
        ));
    }
    if spec
        .inputs
        .iter()
        .any(|input| input.mode == InputMode::Mount)
    {
        return Err(LocalExecutionError::Unsupported(
            "a mounted input needs an S3 endpoint a device does not expose",
        ));
    }
    Ok(())
}

/// A realm input is fetched by exact version or not at all: a device plans
/// nothing, so the request is the only thing that can name the version.
fn remote_version(
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
) -> Result<(), LocalExecutionError> {
    let refuse = |reason: &str| LocalExecutionError::InputRefused {
        bucket: bucket.to_string(),
        key: key.to_string(),
        reason: reason.to_string(),
    };
    match version_id.map(Ulid::from_string) {
        Some(Ok(_)) => Ok(()),
        Some(Err(_)) => Err(refuse("the version is not a version id")),
        None => Err(refuse("a realm input needs an exact version")),
    }
}

fn missing_input(bucket: &str, key: &str) -> LocalExecutionError {
    LocalExecutionError::InputNotLocal {
        bucket: bucket.to_string(),
        key: key.to_string(),
    }
}

#[cfg(test)]
#[path = "local_run_tests.rs"]
mod tests;
