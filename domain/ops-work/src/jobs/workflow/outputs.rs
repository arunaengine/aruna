//! Exports the file outputs of a finished attempt into their S3 destinations, each under the
//! version reserved for it before the first write.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::effect::{ComputeAnswer, ComputeRequest, OutputBody, OutputFailure};
use aruna_core::compute::{FenceContext, has_wildcard, normalize_container_path};
use aruna_core::effects::{BlobEffect, Effect, OUTPUT_RECORD_BYTES};
use aruna_core::errors::StorageError;
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id::NodeId;
use aruna_core::jobs::{JobEffect, JobEvent};
use aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::execution::job::family::MAX_EXECUTION_OUTPUTS;
use aruna_core::structs::execution::job::input::{
    CapturedInput, ExecutionSpec, OutputSelection, WORKFLOW_CONTROL_TAG, WORKFLOW_RUN_TAG,
    WORKFLOW_SECRETS_TAG, is_run_area, parse_workflow_rules,
};
use aruna_core::structs::execution::job::local::{
    AttemptControl, JobError, JobRecord, OutputObject,
};
use aruna_core::structs::execution::workflow_run::{WorkflowRunRecord, run_key};
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::distribution::hint::SetHint;
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::origin::VersionOrigin;
use aruna_core::structs::storage::replication::ReplicationFailure;
use aruna_core::structs::storage::replication_queue::{
    ReplicateScopeInput, ReplicateScopeTarget, ReplicationMode,
};
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use tracing::debug;
use ulid::Ulid;

use super::compute::{attempt_call, compute_answer};
use super::credential::RunIdentity;
use super::workspace::{
    bucket_lookup_error, capture_cancelled, destination_of, distinct_selections, expand_selection,
    gate_error, gate_stopped, output_metadata, output_object, output_read_error,
    output_replication_error, output_stage_bucket, put_object_error, reserved_version,
    routing_error, write_check_error,
};
use crate::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
use crate::jobs::store::job_calls::reserve_output_commits;
use crate::jobs::store::mutation_error::JobMutationError;
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_ops_data::replication::live_queue::{CompletePutInput, CompletePutOperation};
use aruna_ops_data::replication::managed_read::LocalUserOperation;
use aruna_ops_data::replication::source_rules::SourceAuthOperation;
use aruna_ops_data::replication::version_replication::{
    ReplicateScopeError, ReplicateScopeOperation, ReplicateScopeResult, SourceAuthorization,
    SourceAuthorizationError,
};
use aruna_ops_data::s3::bucket::create::{CreateBucketError, CreateBucketOperation};
use aruna_ops_data::s3::bucket::delete::{DeleteBucketError, DeleteBucketOperation};
use aruna_ops_data::s3::object::delete::{
    DeleteObjectError, DeleteObjectInput, DeleteObjectOperation, DeleteObjectResult,
};
use aruna_ops_data::s3::object::put::{
    PutObjectConfig, PutObjectError, PutObjectInput, PutObjectOperation, PutObjectResult,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::groups::routing::{
    BucketRules, QuotaOperation, RoutingInputsError, SnapshotOperation,
};
use aruna_ops_identity::placement::policy::gate::union_refs;
use aruna_ops_identity::placement::policy::gate::{GateContext, GateContextError, GateOperation};

/// What an output capture works with.
#[derive(Clone, Debug, PartialEq)]
pub struct CaptureScope {
    pub backend: String,
    pub fence: FenceContext,
    pub spec: Arc<ExecutionSpec>,
    pub record: Arc<JobRecord>,
    pub run: RunIdentity,
    pub routing: NodeRouting,
    /// A job stop ends the capture. The cancel path captures what finished before the cancel,
    /// so it runs without this.
    pub until_stop: bool,
    /// The creator's path restrictions, which the capture reads from the run record of a
    /// workflow child pinned to its run's node.
    pub restrictions: Option<Vec<PathRestriction>>,
}

impl CaptureScope {
    fn auth(&self) -> AuthContext {
        AuthContext {
            user_id: self.run.user_id,
            realm_id: self.run.realm_id,
            path_restrictions: self.restrictions.clone(),
            session: self.record.session.clone(),
        }
    }
}

/// The outputs a capture saved. A run that wrote more files than one job keeps ends with
/// `excess` once they are stored.
#[derive(Debug, Default, PartialEq)]
pub struct Captured {
    pub outputs: Vec<OutputObject>,
    pub excess: Option<JobError>,
}

type CaptureNext = Result<Next<Captured>, JobError>;

/// The largest list of results that is read of a step, by its capture and by its run.
pub(crate) const CONTROL_LIMIT: u64 = 4 * 1024 * 1024;

/// How often one output is copied again at once after a conflict at its node.
const COPY_CONFLICTS: u8 = 8;
/// Bytes kept free in an output record for everything beside its list: ids, digests, signature.
const RECORD_HEAD_BYTES: usize = 1024;

/// Exports every declared file output under one write-ahead commit reservation, so an
/// interrupted capture replays into the same versions.
#[derive(Debug, PartialEq)]
pub struct CaptureOutputsOperation {
    scope: Arc<CaptureScope>,
    /// The run area bucket the declared outputs were bound to, which may not exist yet.
    area: Option<String>,
    declared: VecDeque<OutputSelection>,
    /// The declared results of a workflow step that succeeded, the only files kept of its work
    /// folder; `None` keeps every file.
    results: Option<HashSet<PathBuf>>,
    selections: Vec<OutputSelection>,
    destinations: Vec<(NodeId, String, String)>,
    buckets: VecDeque<String>,
    hints: BTreeMap<(NodeId, String), SetHint>,
    control: Option<AttemptControl>,
    inherited: Vec<PlacementPolicyRef>,
    queue: VecDeque<(OutputSelection, (NodeId, String, String))>,
    captured: Captured,
    now_ms: u64,
    step: CaptureStep,
}

impl Operation for CaptureOutputsOperation {
    type Output = Captured;
    type Error = JobError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> CaptureNext {
        let Some(bucket) = self.area.clone() else {
            return self.resolve_next();
        };
        let run = &self.scope.run;
        let create = create_area(&bucket, run.group_id, run.user_id, self.now_ms);
        self.call(CaptureStep::Area, create)
    }

    fn next(&mut self, result: IoResult) -> CaptureNext {
        match std::mem::replace(&mut self.step, CaptureStep::Put) {
            CaptureStep::Area => self.area_created(result),
            CaptureStep::Control(output, name) => self.control_opened(result, output, name),
            CaptureStep::Collect(output, name) => self.control_read(result, output, name),
            CaptureStep::Resolve(output) => self.wildcard_listed(result, output),
            CaptureStep::Declared => opened_output(result).and_then(|_| self.check_declared()),
            CaptureStep::Hint(bucket) => self.hint_read(result, bucket),
            CaptureStep::Reserve => self.commits_reserved(result),
            CaptureStep::Run => self.run_read(result),
            CaptureStep::Role => self.role_read(result),
            CaptureStep::Stops => self.stops_read(result),
            CaptureStep::Put => self.output_put(result),
        }
    }
}

impl CaptureOutputsOperation {
    pub fn new(scope: CaptureScope) -> Self {
        let mut bound = ExecutionSpec::clone(&scope.spec);
        let area = bound.bind_run_areas(scope.run.node_id);
        let declared = bound.file_outputs.into_iter().collect();
        Self {
            scope: Arc::new(scope),
            area,
            declared,
            results: None,
            selections: Vec::new(),
            destinations: Vec::new(),
            buckets: VecDeque::new(),
            hints: BTreeMap::new(),
            control: None,
            inherited: Vec::new(),
            queue: VecDeque::new(),
            captured: Captured::default(),
            now_ms: 0,
            step: CaptureStep::Reserve,
        }
    }

    fn call(&mut self, step: CaptureStep, call: IoCall) -> CaptureNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    /// Expands the next declared output. A wildcard path is expanded against the terminal
    /// attempt; a literal path is uploaded as declared and fails the job when it is missing.
    fn resolve_next(&mut self) -> CaptureNext {
        while let Some(output) = self.declared.pop_front() {
            if !has_wildcard(&output.container_path) {
                self.selections.push(output);
                continue;
            }
            let tags = &self.scope.spec.tags;
            return match tags.get(WORKFLOW_CONTROL_TAG) {
                Some(control) if !output.container_path.starts_with(control.as_str()) => {
                    // What a failed step leaves behind may hold the values of its secrets.
                    if tags.contains_key(WORKFLOW_SECRETS_TAG) {
                        self.results = Some(HashSet::new());
                    }
                    self.open_control(output, "exit")
                }
                _ => self.list(output),
            };
        }
        self.plan()
    }

    fn list(&mut self, output: OutputSelection) -> CaptureNext {
        let request = ComputeRequest::ListOutputs {
            pattern: output.container_path.clone(),
            until_stop: self.scope.until_stop,
        };
        let call = attempt_call(&self.scope.backend, &self.scope.fence, request);
        self.call(CaptureStep::Resolve(output), call)
    }

    /// Opens a control file of a step before its work folder is listed: `exit` says whether the
    /// step succeeded, and `manifest` then names its declared results.
    fn open_control(&mut self, output: OutputSelection, name: &'static str) -> CaptureNext {
        let scope = self.scope.clone();
        let control = scope.spec.tags.get(WORKFLOW_CONTROL_TAG);
        let path = format!("{}/{name}", control.ok_or(IoError::Unfinished)?);
        // Some backends answer a missing file like an outage, so the listing before decides.
        if !(self.selections.iter()).any(|listed| listed.container_path == path) {
            return self.list(output);
        }
        let request = ComputeRequest::FetchOutput {
            path,
            until_stop: scope.until_stop,
        };
        let call = attempt_call(&scope.backend, &scope.fence, request);
        self.call(CaptureStep::Control(output, name), call)
    }

    fn control_opened(
        &mut self,
        result: IoResult,
        output: OutputSelection,
        name: &'static str,
    ) -> CaptureNext {
        match compute_answer(result)? {
            ComputeAnswer::Output(Ok(body)) if body.size <= CONTROL_LIMIT => {
                let collect = BlobEffect::CollectStream {
                    blob: body.bytes,
                    limit: Some(CONTROL_LIMIT),
                };
                self.call(CaptureStep::Collect(output, name), IoCall::blob(collect))
            }
            ComputeAnswer::Output(Err(error)) if error.retryable() => {
                Err(output_read_error(&error))
            }
            // Without this file nothing says that the step succeeded, so its whole folder counts.
            ComputeAnswer::Output(_) => self.list(output),
            ComputeAnswer::Stopped => Err(capture_cancelled()),
            _ => Err(no_backend()),
        }
    }

    fn control_read(
        &mut self,
        result: IoResult,
        output: OutputSelection,
        name: &'static str,
    ) -> CaptureNext {
        let BlobEvent::StreamCollected { bytes: Ok(bytes) } = result.blob()? else {
            let message = format!("the control file `{name}` of the step could not be read");
            return Err(JobError::retryable(message));
        };
        if name == "exit" && bytes.trim_ascii() == b"0" {
            return self.open_control(output, "manifest");
        }
        if name == "manifest" {
            let work = output.path_prefix.as_deref().unwrap_or_default();
            self.results = Some(manifest_paths(&bytes, work));
        }
        self.list(output)
    }

    fn plan(&mut self) -> CaptureNext {
        let mut selections = distinct_selections(std::mem::take(&mut self.selections))?;
        let found = selections.len();
        if recorded_count(&selections)? < found {
            // The logs of a step lie right in its control folder and are kept before all else.
            let control = self.scope.spec.tags.get(WORKFLOW_CONTROL_TAG);
            let rank = |output: &OutputSelection| {
                let name = control.and_then(|control| output.container_path.strip_prefix(control));
                let below = name.and_then(|name| name.strip_prefix('/'));
                let copied = below.is_none_or(|name| name.contains('/'));
                (copied, output.container_path.clone())
            };
            selections.sort_by_cached_key(rank);
            let kept = recorded_count(&selections)?;
            selections.truncate(kept);
            // The listed files exist, but a declared one may be missing, and then none is saved.
            let mut declared = self.scope.spec.file_outputs.clone();
            declared.retain(|output| !has_wildcard(&output.container_path));
            self.declared = declared.into();
            let limit = match kept < MAX_EXECUTION_OUTPUTS {
                true => format!(
                    "the list of results holds at most {} MiB, so {kept} are kept",
                    OUTPUT_RECORD_BYTES >> 20
                ),
                false => format!("at most {MAX_EXECUTION_OUTPUTS} are kept"),
            };
            self.captured.excess = Some(JobError::permanent(format!(
                "the job has {found} output files, but {limit}: only the first ones in sorted \
                 order were saved, the others are missing"
            )));
        }
        self.destinations = selections
            .iter()
            .map(destination_of)
            .collect::<Result<_, _>>()?;
        self.selections = selections;
        let node_id = self.scope.run.node_id;
        let local: BTreeSet<String> = (self.destinations.iter())
            .filter(|(node, ..)| *node == node_id)
            .map(|(_, bucket, _)| bucket.clone())
            .collect();
        self.buckets = local.into_iter().collect();
        self.check_declared()
    }

    /// Opens the next declared result, so a missing one fails the job before a file is saved.
    fn check_declared(&mut self) -> CaptureNext {
        let Some(output) = self.declared.pop_front() else {
            return self.next_hint();
        };
        let request = ComputeRequest::FetchOutput {
            path: output.container_path,
            until_stop: self.scope.until_stop,
        };
        let call = attempt_call(&self.scope.backend, &self.scope.fence, request);
        self.call(CaptureStep::Declared, call)
    }

    /// Reads the set hint of the next local destination bucket. A remote destination has no
    /// hint here, so a write of its reserved id into a distributed bucket is refused.
    fn next_hint(&mut self) -> CaptureNext {
        let Some(bucket) = self.buckets.pop_front() else {
            let reserve = reserve_output_commits(
                self.scope.run.job_id,
                self.destinations.clone(),
                std::mem::take(&mut self.hints),
                self.now_ms,
            );
            return self.call(CaptureStep::Reserve, IoCall::child(reserve));
        };
        let read = GetBucketOperation::new(bucket.clone());
        self.call(CaptureStep::Hint(bucket), IoCall::child(read))
    }

    fn reserved(&mut self, control: AttemptControl) -> CaptureNext {
        if control.attempt_epoch != self.scope.fence.attempt_epoch {
            return Err(JobError::retryable(
                "attempt fence moved during output capture",
            ));
        }
        let selections = std::mem::take(&mut self.selections);
        let destinations = std::mem::take(&mut self.destinations);
        self.queue = selections.into_iter().zip(destinations).collect();
        self.control = Some(control);
        match pinned_run(&self.scope.spec)? {
            Some(run_id) => {
                let read = IoCall::Read(vec![(WORKFLOW_RUN_KEYSPACE, run_key(run_id))]);
                self.call(CaptureStep::Run, read)
            }
            None => self.policies(),
        }
    }

    /// A device captures no inputs and may never read governed content, so its inputs carry no
    /// refs; a realm node must not guess them.
    fn policies(&mut self) -> CaptureNext {
        let scope = self.scope.clone();
        if uncaptured_input(&scope.spec, &scope.record).is_some() {
            let role = LocalUserOperation::new(scope.run.realm_id);
            return self.call(CaptureStep::Role, IoCall::child(role));
        }
        self.inherit()
    }

    fn inherit(&mut self) -> CaptureNext {
        self.inherited = input_refs(&self.scope.spec, &self.scope.record.captured_inputs)?;
        self.next_output()
    }

    fn next_output(&mut self) -> CaptureNext {
        if self.queue.is_empty() {
            return Ok(Next::Done(std::mem::take(&mut self.captured)));
        }
        if self.scope.until_stop {
            let stops = IoCall::Effect(Box::new(Effect::Job(JobEffect::Stops)));
            return self.call(CaptureStep::Stops, stops);
        }
        self.put_next()
    }

    fn put_next(&mut self) -> CaptureNext {
        let control = self.control.as_ref().ok_or(IoError::Unfinished)?;
        let execution_id = control.execution_id;
        let Some((output, (node, bucket, key))) = self.queue.pop_front() else {
            return Ok(Next::Done(std::mem::take(&mut self.captured)));
        };
        let version_id = reserved_version(control, node, &bucket, &key)
            .ok_or_else(|| JobError::retryable("output commit reservation lost"))?;
        let put = PutOutputOperation::new(
            self.scope.clone(),
            output,
            (node, bucket, key),
            (version_id, execution_id),
            self.inherited.clone(),
        );
        self.call(CaptureStep::Put, IoCall::child(put))
    }

    fn area_created(&mut self, result: IoResult) -> CaptureNext {
        match result.child::<BucketInfo, CreateBucketError>()? {
            Ok(_) | Err(CreateBucketError::BucketAlreadyExists) => self.resolve_next(),
            Err(error) => Err(JobError::retryable(format!(
                "the run area bucket was not created: {error}"
            ))),
        }
    }

    fn wildcard_listed(&mut self, result: IoResult, output: OutputSelection) -> CaptureNext {
        let mut matched = match compute_answer(result)? {
            ComputeAnswer::Outputs(matched) => {
                matched.map_err(|error| output_read_error(&error))?
            }
            ComputeAnswer::Stopped => return Err(capture_cancelled()),
            _ => return Err(no_backend()),
        };
        // A manifest names files and folders; what lies below a named folder belongs to it.
        if let Some(results) = &self.results {
            matched.retain(|path| Path::new(path).ancestors().any(|at| results.contains(at)));
        }
        matched.sort();
        matched.dedup();
        debug!(
            pattern = %output.container_path,
            matched = matched.len(),
            "Expanded wildcard output"
        );
        // A step gives back a staged input that it names as a result, as it left the file.
        let inputs = match self.results {
            Some(_) => &[][..],
            None => &self.scope.spec.inputs,
        };
        let expanded = expand_selection(&output, matched, inputs)?;
        self.selections.extend(expanded);
        self.resolve_next()
    }

    fn hint_read(&mut self, result: IoResult, bucket: String) -> CaptureNext {
        match result.child::<BucketInfo, GetBucketError>()? {
            Ok(info) => {
                if let Some(binding) = info.distribution {
                    let key = (self.scope.run.node_id, bucket);
                    self.hints.insert(key, binding.hint());
                }
                self.next_hint()
            }
            Err(GetBucketError::NotFound) => self.next_hint(),
            Err(error) => Err(JobError::retryable(format!(
                "output bucket {bucket} could not be read: {error}"
            ))),
        }
    }

    fn commits_reserved(&mut self, result: IoResult) -> CaptureNext {
        let control = result
            .child::<AttemptControl, JobMutationError>()?
            .map_err(|error| {
                JobError::retryable(format!("output commit reservation failed: {error}"))
            })?;
        self.reserved(control)
    }

    /// Every write of the capture, its replication obligation and its announcement carry the
    /// restrictions of the run's own record on this node; a replica's copy holds none.
    fn run_read(&mut self, result: IoResult) -> CaptureNext {
        let Some(row) = result.value()? else {
            return Err(JobError::permanent(
                "the workflow run of the task is missing",
            ));
        };
        let record = WorkflowRunRecord::from_bytes(&row).map_err(|error| {
            JobError::permanent(format!("workflow run record is corrupt: {error}"))
        })?;
        let run = &self.scope.run;
        let owned = record.realm_id == run.realm_id
            && record.group_id == run.group_id
            && record.created_by == run.user_id
            && record.node_id == run.node_id;
        if !owned {
            return Err(JobError::permanent(
                "the task does not belong to a workflow run of this node",
            ));
        }
        Arc::make_mut(&mut self.scope).restrictions = record.path_restrictions;
        self.policies()
    }

    fn role_read(&mut self, result: IoResult) -> CaptureNext {
        if !result.child::<bool, IoError>()?.unwrap_or(false) {
            let missing = uncaptured_input(&self.scope.spec, &self.scope.record);
            let key = missing.unwrap_or_default();
            return Err(JobError::permanent(format!(
                "input `{key}` has no captured inputs to inherit refs from"
            )));
        }
        self.inherit()
    }

    fn stops_read(&mut self, result: IoResult) -> CaptureNext {
        match result.event()? {
            Event::Job(JobEvent::Stops(stops)) if stops.cancelled => Err(capture_cancelled()),
            _ => self.put_next(),
        }
    }

    fn output_put(&mut self, result: IoResult) -> CaptureNext {
        let output = result.child::<OutputObject, JobError>()??;
        self.captured.outputs.push(output);
        self.next_output()
    }
}

#[derive(Debug, PartialEq)]
enum CaptureStep {
    /// The group's run area bucket on this node is created when it is missing.
    Area,
    /// A control file of a step is opened and then read, before its work folder is listed.
    Control(OutputSelection, &'static str),
    Collect(OutputSelection, &'static str),
    Resolve(OutputSelection),
    /// A declared result is opened, but not saved yet.
    Declared,
    Hint(String),
    Reserve,
    /// The run record of a pinned workflow child names its creator's restrictions.
    Run,
    Role,
    Stops,
    Put,
}

type PutNext = Result<Next<OutputObject>, JobError>;

/// Streams one declared output into its destination under its reserved version. The write
/// fences itself on that id, so a replayed capture resolves to the version it already created.
/// An output for another node is written to a staging bucket here and copied there.
#[derive(Debug, PartialEq)]
pub struct PutOutputOperation {
    scope: Arc<CaptureScope>,
    output: OutputSelection,
    destination_node: NodeId,
    /// The bucket and key the output lands in, bound before the capture.
    target: (String, String),
    version_id: Ulid,
    execution_id: Ulid,
    inherited: Vec<PlacementPolicyRef>,
    write_bucket: String,
    write_key: String,
    quota_ceiling: Option<u64>,
    body: Option<OutputBody>,
    size: u64,
    failure: OutputFailure,
    result: Option<PutObjectResult>,
    /// The copies that a conflict at the destination node undid.
    conflicts: u8,
    now_ms: u64,
    step: PutStep,
}

impl Operation for PutOutputOperation {
    type Output = OutputObject;
    type Error = JobError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> PutNext {
        let scope = self.scope.clone();
        if self.remote() {
            self.write_bucket = output_stage_bucket(&scope.record);
            self.write_key = self.version_id.to_string();
            let info = BucketInfo {
                group_id: scope.run.group_id,
                created_at: SystemTime::UNIX_EPOCH + Duration::from_millis(self.now_ms),
                created_by: scope.run.user_id,
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            };
            let create = CreateBucketOperation::new(self.write_bucket.clone(), info);
            return self.call(PutStep::Stage, IoCall::child(create));
        }
        let (bucket, key) = self.destination();
        let (bucket, key) = (bucket.to_string(), key.to_string());
        // The write is checked when it happens, so a policy added since the submission holds.
        let writer = OutputWriter {
            auth: scope.auth(),
            extras: PolicyRequestExtras::operation("s3.PutObject"),
        };
        let place = (scope.run.group_id, scope.run.node_id);
        let check = OutputAccessOperation::new(Some(writer), place, &bucket).with_key(&key);
        self.write_bucket = bucket;
        self.write_key = key;
        self.call(PutStep::Access, IoCall::child(check))
    }

    fn next(&mut self, result: IoResult) -> PutNext {
        match std::mem::replace(&mut self.step, PutStep::Announce) {
            PutStep::Stage => self.stage_created(result),
            PutStep::Access => self.write_allowed(result),
            PutStep::Config => self.quota_read(result),
            PutStep::Fetch => self.output_fetched(result),
            PutStep::Routing => self.routing_read(result),
            PutStep::Gate(routing) => self.gate_read(result, *routing),
            PutStep::Put => self.put_answered(result),
            PutStep::Source => self.source_authorized(result),
            PutStep::Quota(source) => self.copy_routing_read(result, *source),
            PutStep::Replicate => self.copy_replicated(result),
            PutStep::DeleteCopy => self.copy_deleted(result),
            PutStep::DeleteStage => self.stage_deleted(result),
            PutStep::Announce => self.put_announced(result),
        }
    }
}

impl PutOutputOperation {
    fn new(
        scope: Arc<CaptureScope>,
        output: OutputSelection,
        (destination_node, bucket, key): (NodeId, String, String),
        (version_id, execution_id): (Ulid, Ulid),
        inherited: Vec<PlacementPolicyRef>,
    ) -> Self {
        Self {
            scope,
            output,
            destination_node,
            target: (bucket, key),
            version_id,
            execution_id,
            inherited,
            write_bucket: String::new(),
            write_key: String::new(),
            quota_ceiling: None,
            body: None,
            size: 0,
            failure: OutputFailure::default(),
            result: None,
            conflicts: 0,
            now_ms: 0,
            step: PutStep::Stage,
        }
    }

    fn remote(&self) -> bool {
        self.destination_node != self.scope.run.node_id
    }

    fn call(&mut self, step: PutStep, call: IoCall) -> PutNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn destination(&self) -> (&str, &str) {
        (&self.target.0, &self.target.1)
    }

    fn read_config(&mut self) -> PutNext {
        let read = GetConfigOperation::new(self.scope.run.realm_id);
        self.call(PutStep::Config, IoCall::child(read))
    }

    fn fetch(&mut self) -> PutNext {
        let scope = self.scope.clone();
        let request = ComputeRequest::FetchOutput {
            path: self.output.container_path.clone(),
            until_stop: scope.until_stop,
        };
        let call = attempt_call(&scope.backend, &scope.fence, request);
        self.call(PutStep::Fetch, call)
    }

    fn put(&mut self, routing: RoutingSnapshot, gate: Option<GateContext>) -> PutNext {
        let body = self.body.take().ok_or(IoError::Unfinished)?;
        let scope = self.scope.clone();
        let (_, key) = self.destination();
        let metadata = output_metadata(key);
        let mut operation = PutObjectOperation::new(PutObjectConfig {
            user_id: scope.run.user_id,
            group_id: scope.run.group_id,
            realm_id: scope.run.realm_id,
            node_id: scope.run.node_id,
            request: PutObjectInput {
                bucket: self.write_bucket.clone(),
                key: self.write_key.clone(),
                content_length: Some(self.size),
                body: Some(body.bytes),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: Some(self.version_id),
            quota_ceiling: self.quota_ceiling,
            routing,
        })
        .with_inherited_policies(self.inherited.clone())
        .with_restrictions(scope.restrictions.clone())
        .with_metadata(metadata)
        .with_version_origin(Some(VersionOrigin::Job {
            run_id: Ulid::from_bytes(scope.run.job_id.to_bytes()),
            started_by: Some(scope.run.user_id).filter(|user| !user.is_nil()),
        }));
        // A workflow task's files in its run's internal area are no upload an automation sees.
        if scope.spec.tags.contains_key(WORKFLOW_RUN_TAG) && is_run_area(key) {
            operation = operation.without_journal();
        }
        if let Some(gate) = gate {
            operation = operation.with_gate(gate);
        }
        self.call(PutStep::Put, IoCall::child(operation))
    }

    fn finish(&mut self) -> PutNext {
        let result = self.result.take().ok_or(IoError::Unfinished)?;
        let (bucket, key) = self.destination();
        Ok(Next::Done(output_object(
            &self.output,
            self.destination_node,
            bucket,
            key,
            &result,
            self.execution_id,
        )))
    }

    fn put_done(&mut self, result: PutObjectResult) -> PutNext {
        let version_id = result.version_id;
        let replayed = result.replayed;
        self.result = Some(result);
        let scope = self.scope.clone();
        if self.remote() {
            return self.authorize_source();
        }
        // A retried capture hands back a committed version; its write was already announced.
        if replayed {
            return self.finish();
        }
        let announce = CompletePutOperation::new(CompletePutInput {
            realm_id: scope.run.realm_id,
            node_id: scope.run.node_id,
            auth: scope.auth(),
            group_id: scope.run.group_id,
            bucket: self.write_bucket.clone(),
            key: self.write_key.clone(),
            version_id,
            size_bytes: self.size,
        });
        self.call(PutStep::Announce, IoCall::child(announce))
    }

    fn authorize_source(&mut self) -> PutNext {
        let scope = self.scope.clone();
        let (group_id, owner) = (scope.run.group_id, scope.record.owner_node_id);
        let read = SourceAuthOperation::new(scope.auth(), group_id, owner);
        self.call(PutStep::Source, IoCall::child(read))
    }

    fn replicate(&mut self, source: SourceAuthorization, routing: NodeRouting) -> PutNext {
        let scope = self.scope.clone();
        let version_id = self.result.as_ref().ok_or(IoError::Unfinished)?.version_id;
        let (bucket, key) = self.destination();
        let (bucket, key) = (bucket.to_string(), key.to_string());
        let auth = scope.auth();
        let replicate = ReplicateScopeOperation::new(ReplicateScopeInput {
            bucket: self.write_bucket.clone(),
            target: ReplicateScopeTarget::Version {
                key: self.write_key.clone(),
                version_id,
            },
            target_node_id: self.destination_node,
            auth_context: auth.clone(),
            replicate_delete_markers: false,
            mode: ReplicationMode::OnDemand,
        })
        .with_routing(routing)
        .with_source_authorization(source)
        .with_destination(bucket, key, scope.record.owner_node_id, auth);
        self.call(PutStep::Replicate, IoCall::child(replicate))
    }

    fn delete_copy(&mut self) -> PutNext {
        let scope = self.scope.clone();
        let version_id = self.result.as_ref().ok_or(IoError::Unfinished)?.version_id;
        let delete = DeleteObjectOperation::new(DeleteObjectInput {
            bucket: self.write_bucket.clone(),
            key: self.write_key.clone(),
            version_id: Some(version_id),
            group_id: scope.run.group_id,
            realm_id: scope.run.realm_id,
            node_id: scope.record.owner_node_id,
            deleted_by: scope.run.user_id,
        });
        self.call(PutStep::DeleteCopy, IoCall::child(delete))
    }

    fn stage_created(&mut self, result: IoResult) -> PutNext {
        match result.child::<BucketInfo, CreateBucketError>()? {
            Ok(_) | Err(CreateBucketError::BucketAlreadyExists) => self.read_config(),
            Err(error) => Err(JobError::retryable(format!(
                "output staging bucket create failed: {error}"
            ))),
        }
    }

    fn write_allowed(&mut self, result: IoResult) -> PutNext {
        let checked = result.child::<BucketInfo, OutputAccessError>()?;
        checked.map_err(|error| self.access_error(error))?;
        self.read_config()
    }

    /// A denied write fails the output for good; a check that decided nothing may retry.
    fn access_error(&self, error: OutputAccessError) -> JobError {
        let (bucket, key) = self.destination();
        match error {
            OutputAccessError::NotFound(_) => {
                bucket_lookup_error("output", GetBucketError::NotFound)
            }
            OutputAccessError::Lookup { source, .. } => bucket_lookup_error("output", source),
            OutputAccessError::Denied { .. } => {
                JobError::permanent(format!("output {bucket}/{key} access denied"))
            }
            OutputAccessError::Check { source, .. } => write_check_error("output", source),
            OutputAccessError::Io(error) => JobError::from(error),
        }
    }

    fn quota_read(&mut self, result: IoResult) -> PutNext {
        let config = result
            .child::<RealmConfigDocument, GetConfigError>()?
            .map_err(|error| JobError::retryable(format!("output quota lookup failed: {error}")))?;
        self.quota_ceiling = config
            .quota
            .effective_group_ceiling(&self.scope.run.group_id);
        self.fetch()
    }

    fn output_fetched(&mut self, result: IoResult) -> PutNext {
        let body = opened_output(result)?;
        self.size = body.size;
        self.failure = body.failure.clone();
        self.body = Some(body);
        let routing = SnapshotOperation::new(
            &self.scope.routing,
            self.scope.run.group_id,
            BucketRules::Named(self.write_bucket.clone()),
        );
        self.call(PutStep::Routing, IoCall::child(routing))
    }

    fn routing_read(&mut self, result: IoResult) -> PutNext {
        let routing = result
            .child::<RoutingSnapshot, RoutingInputsError>()?
            .map_err(|error| routing_error("output write", error))?;
        let gate = GateOperation::new(self.scope.run.realm_id, self.now_ms);
        self.call(PutStep::Gate(Box::new(routing)), IoCall::child(gate))
    }

    fn gate_read(&mut self, result: IoResult, routing: RoutingSnapshot) -> PutNext {
        let gate = result
            .child::<Option<GateContext>, GateContextError>()?
            .map_err(|error| gate_error("output write", error))?;
        if gate.as_ref().is_some_and(|gate| !gate.admitting) {
            return Err(gate_stopped("output write"));
        }
        self.put(routing, gate)
    }

    fn put_answered(&mut self, result: IoResult) -> PutNext {
        // A failure caused by the container-side stream keeps its own classification.
        let put = result.child::<PutObjectResult, PutObjectError>()?;
        let put = put.map_err(|error| match self.failure.take() {
            Some(backend) => output_read_error(&backend),
            None => put_object_error("output write", error),
        })?;
        self.put_done(put)
    }

    fn source_authorized(&mut self, result: IoResult) -> PutNext {
        let source = result
            .child::<SourceAuthorization, SourceAuthorizationError>()?
            .map_err(|error| match error {
                SourceAuthorizationError::Denied => {
                    JobError::permanent("output staging read access denied")
                }
                SourceAuthorizationError::Unavailable(error) => {
                    JobError::retryable(format!("output staging authorization failed: {error}"))
                }
            })?;
        let quota = QuotaOperation::new(self.scope.routing.clone());
        self.call(PutStep::Quota(Box::new(source)), IoCall::child(quota))
    }

    fn copy_routing_read(&mut self, result: IoResult, source: SourceAuthorization) -> PutNext {
        let routing = result
            .child::<NodeRouting, RoutingInputsError>()?
            .map_err(|error| routing_error("output copy", error))?;
        self.replicate(source, routing)
    }

    fn copy_replicated(&mut self, result: IoResult) -> PutNext {
        let (failure, reason) = match result.child::<ReplicateScopeResult, ReplicateScopeError>()? {
            Ok(copied) if copied.failed == 0 && copied.replicated + copied.skipped > 0 => {
                return self.delete_copy();
            }
            Ok(copied) => (
                copied.failure.unwrap_or(ReplicationFailure::Other),
                (copied.last_error).unwrap_or("output copy made no progress".to_string()),
            ),
            Err(error) => (error.failure(), error.to_string()),
        };
        // Tasks that end together write to one group there, and one of them may lose.
        let conflict = reason.contains(&StorageError::TransactionConflict.to_string());
        if conflict && self.conflicts < COPY_CONFLICTS {
            self.conflicts += 1;
            return self.authorize_source();
        }
        Err(output_replication_error(failure, reason))
    }

    fn copy_deleted(&mut self, result: IoResult) -> PutNext {
        match result.child::<DeleteObjectResult, DeleteObjectError>()? {
            Ok(_) | Err(DeleteObjectError::NoSuchVersion) => {
                let delete = DeleteBucketOperation::new(self.write_bucket.clone());
                self.call(PutStep::DeleteStage, IoCall::child(delete))
            }
            Err(error) => Err(JobError::retryable(format!(
                "output staging delete failed: {error}"
            ))),
        }
    }

    fn stage_deleted(&mut self, result: IoResult) -> PutNext {
        match result.child::<(), DeleteBucketError>()? {
            // A file of an earlier try may wait there for its own turn.
            Ok(()) | Err(DeleteBucketError::NotFound | DeleteBucketError::NotEmpty) => {
                self.finish()
            }
            Err(error) => Err(JobError::retryable(format!(
                "output staging bucket delete failed: {error}"
            ))),
        }
    }

    fn put_announced(&mut self, result: IoResult) -> PutNext {
        // Live replication and watchers are best effort after a committed put.
        let _ = result.child::<(), IoError>()?;
        self.finish()
    }
}

#[derive(Debug, PartialEq)]
enum PutStep {
    Stage,
    Access,
    Config,
    Fetch,
    Routing,
    Gate(Box<RoutingSnapshot>),
    Put,
    Source,
    Quota(Box<SourceAuthorization>),
    Replicate,
    DeleteCopy,
    DeleteStage,
    Announce,
}

/// Creates the run area bucket of a group on this node.
pub(crate) fn create_area(
    bucket: &str,
    group_id: GroupId,
    created_by: UserId,
    now_ms: u64,
) -> IoCall {
    let info = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH + Duration::from_millis(now_ms),
        created_by,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    IoCall::child(CreateBucketOperation::new(bucket.to_owned(), info))
}

/// How many of the first `selections` one output record can name. The version, size and digest of
/// a file are known only once it is saved, so the longest ones count.
fn recorded_count(selections: &[OutputSelection]) -> Result<usize, JobError> {
    let mut bytes = RECORD_HEAD_BYTES;
    for (index, selection) in selections.iter().enumerate() {
        let (node_id, bucket, key) = destination_of(selection)?;
        let output = OutputObject {
            node_id,
            bucket,
            key,
            version_id: Ulid(u128::MAX),
            execution_id: Ulid(u128::MAX),
            container_path: selection.container_path.clone(),
            size: u64::MAX,
            digest: Some("0".repeat(64)),
        };
        let encoded = postcard::to_allocvec(&output)
            .map_err(|error| JobError::permanent(format!("output does not encode: {error}")))?;
        bytes += encoded.len();
        if index == MAX_EXECUTION_OUTPUTS || bytes > OUTPUT_RECORD_BYTES {
            return Ok(index);
        }
    }
    Ok(selections.len())
}

/// The files and folders below `work` that the manifest of a step's wrapper names. A result at an
/// absolute path is copied below the control folder, so it is left out.
fn manifest_paths(manifest: &[u8], work: &str) -> HashSet<PathBuf> {
    (String::from_utf8_lossy(manifest).split('\n'))
        .filter_map(|line| line.split_once(' '))
        .filter(|(_, path)| !path.starts_with('/'))
        .filter_map(|(_, path)| normalize_container_path(&format!("{work}/{path}")).ok())
        .collect()
}

fn opened_output(result: IoResult) -> Result<OutputBody, JobError> {
    match compute_answer(result)? {
        ComputeAnswer::Output(body) => body.map_err(|error| output_read_error(&error)),
        ComputeAnswer::Stopped => Err(capture_cancelled()),
        _ => Err(no_backend()),
    }
}

fn no_backend() -> JobError {
    JobError::retryable("the attempt's backend is unavailable")
}

/// The run of a workflow child the server pinned to its run's node, as it pins the children of
/// a restricted run; `None` for every other job.
fn pinned_run(spec: &ExecutionSpec) -> Result<Option<Ulid>, JobError> {
    let (Some(_), Some(run_id)) = (spec.target_node_id, spec.tags.get(WORKFLOW_RUN_TAG)) else {
        return Ok(None);
    };
    let run_id = Ulid::from_string(run_id)
        .map_err(|_| JobError::permanent("the workflow run tag is malformed"))?;
    Ok(Some(run_id))
}

/// The first object input the job holds no captured form of; inline inputs are never captured.
pub(super) fn uncaptured_input<'a>(spec: &'a ExecutionSpec, record: &JobRecord) -> Option<&'a str> {
    (spec.inputs.iter())
        .filter(|input| !input.source.is_inline())
        .find(|input| {
            !(record.captured_inputs.iter())
                .any(|captured| captured.destination_key == input.dest_key)
        })
        .map(|input| input.dest_key.as_str())
}

/// Union of the refs of the job's workflow run and of its captured inputs, so an output is never
/// less constrained than what produced it, also on a node that holds no copy of an input.
pub(crate) fn input_refs(
    spec: &ExecutionSpec,
    captured: &[CapturedInput],
) -> Result<Vec<PlacementPolicyRef>, JobError> {
    let invalid =
        |error: String| JobError::permanent(format!("input policy refs invalid: {error}"));
    let run = parse_workflow_rules(&spec.tags).map_err(|error| invalid(error.to_string()))?;
    (captured.iter())
        .filter(|captured| {
            (spec.inputs.iter()).any(|input| input.dest_key == captured.destination_key)
        })
        .try_fold(run, |refs, captured| union_refs(&refs, &captured.policies))
        .map_err(|error| invalid(error.to_string()))
}

#[cfg(test)]
#[path = "outputs_tests.rs"]
mod tests;
