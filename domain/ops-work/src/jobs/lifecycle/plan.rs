//! Builds one planning round: pinned input versions and holders, plus the target candidates.
//! Publisher membership comes from the authenticated realm config, not from advertised claims.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::compute::{ExecutionTargetId, ExecutorCapability, NetworkAccess, StagingMode};
use aruna_core::id::NodeId;
use aruna_core::job_request;
use aruna_core::scheduling::ExecutionPlan;
use aruna_core::scheduling::inputs::{
    InputHolder, MAX_INPUT_HOLDERS, MAX_TARGET_SCAN, PlanRequest, ResolvedInput, TargetCandidate,
};
use aruna_core::scheduling::scan::Planner;
use aruna_core::structs::execution::job::family::LogicalJobSpec;
use aruna_core::structs::execution::job::input::{
    CapturedInput, InputSource, WORKFLOW_SECRETS_TAG, named_install, object_count,
    parse_workflow_secrets, tagged,
};
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::execution::workflow_run::WorkflowSecretScope;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::placement::node_subject::storage_subject;
use aruna_core::structs::placement::policy::{
    PlacementPolicyRef, PlacementSubject, PolicyResolution,
};
use aruna_core::structs::placement::record::LabelMatch;
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_core::structs::storage::node_info::NodeInfoDocument;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use thiserror::Error;
use tracing::debug;
use ulid::Ulid;

use super::advertised::{Advertised, AdvertisementsOperation};
use super::deferred::{DeferredTarget, Signal, reconsidered};
use crate::jobs::lifecycle::screen::{ScreenError, ScreenTask};
use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::events::{Event, GroupEvent};
use aruna_core::heartbeat::{HeldHeartbeat, live_telemetry};
use aruna_core::keyspaces::AUTH_KEYSPACE;
use aruna_core::node::state::{NodeInfoError, ReadInfoOperation};
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::plugin_installs::PluginInstall;
use aruna_core::request_policy::{PolicyRequestExtras, policy_request_with};
use aruna_core::types::{Key, Value};
use aruna_ops_data::blob::holders::{GetHoldersError, GetHoldersOperation};
use aruna_ops_identity::auth::check_permissions::CheckPermissionsConfig;
use aruna_ops_identity::auth::enforcement::{
    PolicyEvaluator, compiled_policies, policy_reads, read_policies,
};
use aruna_ops_identity::auth::permission_rules::{PermissionRules, read_rules};
use aruna_ops_identity::placement::policy::resolve_set::{
    PolicySetError, PolicySetResolver, Resolutions, ResolveMode,
};

/// Tag that pins the container network mode, shared with the executor path.
const NETWORK_TAG_KEY: &str = "aruna-engine.org/network";

/// A launch pins every input to one version and a pinned mount is delivered as
/// staged files, so every realm job stages files. An S3 mount serves the head
/// only and is reachable outside this lifecycle alone.
pub(crate) const REALM_STAGING: StagingMode = StagingMode::Files;

/// The holder lookups of one round run at most this many at a time.
const HOLDER_LOOKUPS: usize = 8;

#[derive(Debug, PartialEq, Error)]
pub enum PlanBuildError {
    #[error("input {key} could not be pinned: {reason}")]
    Input { key: String, reason: String },
    #[error("planning inputs are unavailable: {0}")]
    Unavailable(String),
    #[error(transparent)]
    Plan(#[from] aruna_core::scheduling::inputs::PlanError),
    #[error(transparent)]
    Request(#[from] job_request::RequestError),
}

impl From<IoError> for PlanBuildError {
    fn from(error: IoError) -> Self {
        Self::Unavailable(error.to_string())
    }
}

/// What one planning round starts from.
#[derive(Debug, PartialEq)]
pub struct PlanRound {
    pub config: RealmConfigDocument,
    /// The stored spec with its paged inputs read in.
    pub spec: LogicalJobSpec,
    pub excluded: Vec<ExecutionTargetId>,
    /// Targets set aside after only temporary answers; excluded until reconsidered.
    pub deferred: Vec<DeferredTarget>,
    pub now_ms: u64,
    pub local: NodeId,
    /// The fresh heartbeats whose telemetry overrides the advertised one.
    pub fresh: BTreeMap<NodeId, HeldHeartbeat>,
}

/// Runs one planning round over member advertisements, pinned inputs and holders, policies and
/// per-node grants; declined targets, and deferred ones not reconsidered yet, are excluded. An
/// unread advertisement may hold the only legal target, so the round then continues instead.
#[derive(Debug, PartialEq)]
pub struct BuildPlanOperation {
    round: PlanRound,
    documents: BTreeMap<NodeId, NodeInfoDocument>,
    unread: bool,
    inputs: Vec<ResolvedInput>,
    /// The inputs whose holder lookups run, in the order of their group members.
    lookups: Vec<usize>,
    policies: BTreeMap<Ulid, PolicyResolution>,
    /// Candidate nodes whose policies and grants decide whether the submitter may write there.
    targets: Vec<NodeId>,
    /// The submitter's grants in the group, collected once for every candidate node.
    rules: Option<PermissionRules>,
    allowed: BTreeMap<NodeId, bool>,
    step: PlanStep,
}

#[derive(Debug, PartialEq)]
enum PlanStep {
    Advertisements,
    Holders,
    Policies,
    PolicyRows,
    PolicyCompile,
    Screen,
}

type PlanNext = Result<Next<ExecutionPlan>, PlanBuildError>;

impl Operation for BuildPlanOperation {
    type Output = ExecutionPlan;
    type Error = PlanBuildError;

    fn first(&mut self) -> PlanNext {
        let read = AdvertisementsOperation::new(&self.round.config);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> PlanNext {
        match self.step {
            PlanStep::Advertisements => {
                let read = result.child::<Advertised, IoError>()??;
                self.advertised(read)
            }
            PlanStep::Holders => self.registered(result),
            PlanStep::Policies => {
                let resolved = result.child::<Resolutions, PolicySetError>()?;
                self.policies = resolved.unwrap_or_else(|error| {
                    debug!(error = %error, "Placement policies stayed unresolved for planning");
                    BTreeMap::new()
                });
                self.targets()
            }
            PlanStep::PolicyRows => self.compile_policies(row_values(result)?),
            PlanStep::PolicyCompile => self.judge(compiled_policies(result).ok()),
            PlanStep::Screen => {
                // Only the install's receiver may run the task, and only while it passes.
                if let Ok(install) = result.child::<PluginInstall, ScreenError>()? {
                    self.allowed.insert(install.receiver, true);
                }
                self.finish()
            }
        }
    }
}

impl BuildPlanOperation {
    pub fn new(round: PlanRound) -> Self {
        Self {
            round,
            documents: BTreeMap::new(),
            unread: false,
            inputs: Vec::new(),
            lookups: Vec::new(),
            policies: BTreeMap::new(),
            targets: Vec::new(),
            rules: None,
            allowed: BTreeMap::new(),
            step: PlanStep::Advertisements,
        }
    }

    fn advertised(&mut self, (documents, unread): Advertised) -> PlanNext {
        self.documents = documents;
        self.unread = unread;
        live_telemetry(&self.round.fresh, &mut self.documents, self.round.now_ms);
        let round = &self.round;
        let waiting: Vec<_> = (round.deferred.iter())
            .filter(|entry| {
                let signal = deferral_signal(&self.documents, round, entry);
                !reconsidered(
                    entry,
                    &signal,
                    round.now_ms,
                    round.config.compute.catch_up_ms,
                )
            })
            .map(|entry| entry.target.clone())
            .collect();
        self.round.excluded.extend(waiting);
        self.inputs = pinned_inputs(&self.round.config, &self.round.spec)?;
        self.holders()
    }

    /// Asks the DHT for the registered copies of every input in one group; a reference has no
    /// stored copies to find by content, so its source stays its only holder.
    fn holders(&mut self) -> PlanNext {
        let (realm_id, local) = (self.round.spec.realm_id, self.round.local);
        let mut members = Vec::new();
        for (index, input) in self.inputs.iter().enumerate() {
            if let Some(blake3) = input.content.blake3() {
                let lookup = GetHoldersOperation::new(blake3, realm_id, local);
                members.push(Effect::SubOperation(boxed_suboperation(lookup, |result| {
                    Event::Child(ChildOutcome::new(result))
                })));
                self.lookups.push(index);
            }
        }
        if members.is_empty() {
            return self.resolve();
        }
        self.step = PlanStep::Holders;
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members,
            limit: HOLDER_LOOKUPS,
            form: GroupForm::All { deadline: None },
        })))
    }

    /// Adds the copies each lookup found to the holders of its input.
    fn registered(&mut self, result: IoResult) -> PlanNext {
        let IoResult::Group(GroupEvent::Finished { results }) = result else {
            let got = result.label();
            let expected = "the holder lookup group";
            return Err(IoError::Unexpected { expected, got }.into());
        };
        let lookups = std::mem::take(&mut self.lookups);
        for (index, member) in lookups.into_iter().zip(results) {
            let registered = member.child_outcome::<Vec<NodeId>, GetHoldersError>();
            let registered = registered.and_then(|lookup| {
                (lookup.inspect_err(|error| {
                    debug!(error = %error, "Blob holder lookup found no registered copy");
                }))
                .ok()
            });
            if let Some(input) = self.inputs.get_mut(index) {
                let registered = registered.unwrap_or_default();
                merge_holders(&self.round.config, &mut input.holders, registered);
            }
        }
        self.resolve()
    }

    /// Resolves the placement policies of the inputs and outputs.
    fn resolve(&mut self) -> PlanNext {
        self.step = PlanStep::Policies;
        let refs = self.inputs.iter().flat_map(|input| input.policies.clone());
        let refs: Vec<_> = refs
            .chain(self.round.spec.output_policies.clone())
            .collect();
        let round = &self.round;
        let (realm_id, local, now_ms) = (round.spec.realm_id, round.local, round.now_ms);
        let resolve = PolicySetResolver::new(realm_id, local, now_ms, ResolveMode::Lenient, &refs);
        Ok(Next::Call(IoCall::child(resolve)))
    }

    /// The nodes a candidate may run on, then the request policy rows of the group with the
    /// realm authorization row. A plugin task passes the replicated task check instead of group
    /// WRITE: its account holds only the scoped grants.
    fn targets(&mut self) -> PlanNext {
        let spec = &self.round.spec;
        if tagged(&spec.payload).is_some() {
            let config = std::sync::Arc::new(self.round.config.clone());
            let task = (&spec.payload, spec.created_by, spec.ingress_node_id);
            self.step = PlanStep::Screen;
            return Ok(Next::Call(IoCall::child(ScreenTask::new(config, task))));
        }
        let existing = job_request::workspace_of(&spec.payload).0 == WorkspaceMode::Existing;
        self.targets = (self.documents.keys())
            .filter(|node| !existing || **node == spec.ingress_node_id)
            .filter(|node| node_kind(&self.round.config, **node).is_some())
            .copied()
            .collect();
        self.step = PlanStep::PolicyRows;
        let mut rows = policy_reads(spec.realm_id, Some(spec.group_id));
        let realm_auth = Key::from(spec.realm_id.as_bytes().to_vec());
        rows.push((AUTH_KEYSPACE, realm_auth));
        Ok(Next::Call(IoCall::Read(rows)))
    }

    /// Collects the submitter's grants from the realm and group authorization rows, then
    /// compiles the group's request policy sets; missing state fails every node closed.
    fn compile_policies(&mut self, mut values: Vec<Option<Value>>) -> PlanNext {
        let realm_auth = values.pop().flatten();
        // The group authorization row closes the policy rows.
        let group_auth = values.last().cloned().flatten();
        let spec = &self.round.spec;
        self.rules = read_rules(&submitter(spec), vec![realm_auth, group_auth]).ok();
        match read_policies(spec.realm_id, Some(spec.group_id), values) {
            Ok(sets) => {
                self.step = PlanStep::PolicyCompile;
                Ok(Next::Call(sets.compile()))
            }
            Err(_) => self.judge(None),
        }
    }

    /// Allows a candidate node when the request policies and the submitter's grants both allow
    /// the write there; missing state fails closed.
    fn judge(&mut self, evaluator: Option<PolicyEvaluator>) -> PlanNext {
        let spec = &self.round.spec;
        for node in &self.targets {
            let check = write_check(spec, *node);
            let policy = evaluator.as_ref().is_some_and(|evaluator| {
                let request = policy_request_with(
                    &check.path,
                    &Permission::WRITE,
                    Some(&check.auth_context),
                    PolicyRequestExtras::rest(),
                );
                evaluator.evaluate(&request).is_ok()
            });
            let granted = (self.rules.as_ref())
                .is_some_and(|rules| rules.allows(&check.path, &check.required_permission));
            self.allowed.insert(*node, policy && granted);
        }
        self.finish()
    }

    fn finish(&mut self) -> PlanNext {
        let round = &self.round;
        let mut output_policies: Vec<PlacementPolicyRef> = self
            .inputs
            .iter()
            .flat_map(|input| input.policies.clone())
            .collect();
        output_policies.extend(round.spec.output_policies.clone());
        output_policies.sort_unstable();
        output_policies.dedup();
        let inputs = std::mem::take(&mut self.inputs);
        let policies = std::mem::take(&mut self.policies);
        let request = plan_request(&round.spec, inputs, output_policies, policies, round.now_ms)?;
        let mut planner = Planner::new(&request, &round.config.compute)?;
        let pinned = plugin_target(&round.config, &round.spec);
        let scan = candidates(
            round,
            &self.documents,
            (&self.allowed, pinned),
            &mut planner,
        )?;
        debug!(
            pages = scan.pages,
            scanned = scan.scanned,
            unread = self.unread,
            "Screened the realm advertisements for one planning round"
        );
        Ok(Next::Done(planner.finish(self.unread)))
    }
}

/// Whether a deferred target is a candidate again in this round. Its launch goes out again
/// without a plan, so the target passes the planner's membership, leaving and drain screening.
#[derive(Debug, PartialEq)]
pub struct DeferredReadyOperation {
    round: PlanRound,
    entry: DeferredTarget,
}

impl Operation for DeferredReadyOperation {
    type Output = bool;
    type Error = IoError;

    /// Reads only the target's advertisement; a node that is no sync-eligible member has none.
    fn first(&mut self) -> Result<Next<bool>, IoError> {
        let node_id = self.entry.target.node_id;
        let members = self.round.config.sync_eligible_nodes();
        if !members.is_ok_and(|members| members.contains(&node_id)) {
            return Ok(Next::Done(false));
        }
        let read = ReadInfoOperation::new(vec![node_id]);
        Ok(Next::Call(IoCall::child(read)))
    }

    /// An unreadable advertisement leaves the target waiting.
    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        let read = result.child::<BTreeMap<NodeId, NodeInfoDocument>, NodeInfoError>()?;
        Ok(Next::Done(self.ready(read.unwrap_or_default())))
    }
}

impl DeferredReadyOperation {
    pub fn new(round: PlanRound, entry: DeferredTarget) -> Self {
        Self { round, entry }
    }

    fn ready(&self, mut documents: BTreeMap<NodeId, NodeInfoDocument>) -> bool {
        let (config, node_id) = (&self.round.config, self.entry.target.node_id);
        let drained = (config.placement_entry(node_id)).is_some_and(|entry| entry.draining);
        let offers = documents.get(&node_id).is_some_and(|document| {
            node_kind(config, node_id).is_some() && !document.leaving && !document.compute_draining
        });
        if !offers || drained {
            return false;
        }
        live_telemetry(&self.round.fresh, &mut documents, self.round.now_ms);
        let signal = deferral_signal(&documents, &self.round, &self.entry);
        let floor_ms = config.compute.catch_up_ms;
        reconsidered(&self.entry, &signal, self.round.now_ms, floor_ms)
    }
}

/// What one paged advertisement walk handed to the planner.
struct Scan {
    pages: u32,
    scanned: u64,
}

fn row_values(result: IoResult) -> Result<Vec<Option<Value>>, PlanBuildError> {
    result.values().map_err(Into::into)
}

/// The submitter's write check on the group path of `node`.
fn write_check(spec: &LogicalJobSpec, node: NodeId) -> CheckPermissionsConfig {
    CheckPermissionsConfig {
        auth_context: submitter(spec),
        path: group_permission_path(spec.realm_id, spec.group_id, node),
        required_permission: Permission::WRITE,
    }
}

/// The submitter's unrestricted context, the same on every node.
fn submitter(spec: &LogicalJobSpec) -> AuthContext {
    AuthContext {
        user_id: spec.created_by,
        realm_id: spec.realm_id,
        path_restrictions: None,
        session: spec.session.clone(),
    }
}

/// The pinned values one round screens every advertisement against.
fn plan_request(
    spec: &LogicalJobSpec,
    inputs: Vec<ResolvedInput>,
    output_policies: Vec<PlacementPolicyRef>,
    policies: BTreeMap<Ulid, PolicyResolution>,
    now_ms: u64,
) -> Result<PlanRequest, PlanBuildError> {
    Ok(PlanRequest {
        submission_id: spec.submission_id,
        request_digest: spec.request_digest,
        spec_digest: spec.spec_digest,
        admitted: true,
        resources: spec.resources,
        group_id: spec.group_id,
        image: spec.payload.image.clone(),
        executor_constraint: spec.payload.executor_constraint.clone(),
        backend: spec.payload.backend.clone(),
        target_node_id: spec.payload.target_node_id,
        required_labels: job_request::required_labels(&spec.payload)?,
        staging: REALM_STAGING,
        network: network_access(spec),
        session: job_request::session_of(&spec.payload).is_some(),
        inputs,
        output_policies,
        policies,
        now_ms,
    })
}

/// The first required label no advertised executor carries; no round can place such a request.
pub(super) fn missing_label<'a>(
    documents: &BTreeMap<NodeId, NodeInfoDocument>,
    labels: &'a [LabelMatch],
) -> Option<&'a LabelMatch> {
    let executors = documents.values().flat_map(|document| &document.executors);
    labels.iter().find(|label| {
        !executors.clone().any(|capability| {
            let carried = capability.subject.labels.get(label.key.trim());
            carried.map(|value| value.trim()) == Some(label.value.trim())
        })
    })
}

/// For a plugin task, the only node it may run on: its install's receiver, or `None` when the
/// install is gone. `None` for an ordinary job.
fn plugin_target(config: &RealmConfigDocument, spec: &LogicalJobSpec) -> Option<Option<NodeId>> {
    let tagged = tagged(&spec.payload)?;
    let install = tagged.and_then(|tagged| named_install(&config.installs, tagged));
    Some(install.ok().map(|install| install.receiver))
}

/// What this round sees of a deferred target, from advertisements with live telemetry. An
/// unknown availability field never fits.
fn deferral_signal(
    documents: &BTreeMap<NodeId, NodeInfoDocument>,
    round: &PlanRound,
    entry: &DeferredTarget,
) -> Signal {
    let (target, resources) = (&entry.target, &round.spec.resources);
    let (now_ms, stale_ms) = (round.now_ms, round.config.compute.availability_stale_ms);
    let document = documents.get(&target.node_id);
    let executor = document.and_then(|document| {
        (document.executors.iter()).find(|executor| executor.target(target.node_id) == *target)
    });
    let fits_ms = executor.and_then(|executor| {
        let available = executor.availability?;
        let room = available.free_cpu_cores? >= resources.cpu_cores
            && available.free_ram_bytes? >= resources.ram_bytes
            && available.free_disk_bytes? >= resources.disk_bytes
            && (executor.limits.max_concurrent).is_none_or(|max| available.active_executions < max);
        let recent = now_ms.saturating_sub(available.observed_at_ms) <= stale_ms;
        (room && recent).then_some(available.observed_at_ms)
    });
    let fresh = round.fresh.get(&target.node_id);
    Signal {
        heartbeat_ms: fresh.map(|held| now_ms.saturating_sub(held.age_ms)),
        fits_ms,
        draining: document.map(|document| document.compute_draining),
    }
}

/// One candidate per advertised backend, screened in pages of at most
/// [`MAX_TARGET_SCAN`]. A document may only describe a backend, never its own
/// standing; eligibility is decided by the planner over the whole scan.
fn candidates(
    round: &PlanRound,
    documents: &BTreeMap<NodeId, NodeInfoDocument>,
    (allowed, pinned): (&BTreeMap<NodeId, bool>, Option<Option<NodeId>>),
    planner: &mut Planner<'_>,
) -> Result<Scan, PlanBuildError> {
    let (config, spec, excluded) = (&round.config, &round.spec, &round.excluded);
    let mut scan = Scan {
        pages: 0,
        scanned: 0,
    };
    let mut page = Vec::new();
    let secret_bindings = match spec.payload.tags.contains_key(WORKFLOW_SECRETS_TAG) {
        true => parse_workflow_secrets(&spec.payload.tags).unwrap_or_default(),
        false => BTreeMap::new(),
    };
    let needs_management = secret_bindings
        .values()
        .any(|binding| binding.scope != WorkflowSecretScope::Node);
    let needs_local_vault = secret_bindings
        .values()
        .any(|binding| binding.scope == WorkflowSecretScope::Node);
    // Members come out of the map in node id byte order and every document's
    // backends are walked by name: the canonical order pages must continue in.
    for (node_id, document) in documents {
        if job_request::workspace_of(&spec.payload).0 == WorkspaceMode::Existing
            && *node_id != spec.ingress_node_id
        {
            continue;
        }
        // A plugin task runs only on its install's receiver, whichever holder plans it.
        if pinned.is_some_and(|pinned| pinned != Some(*node_id)) {
            continue;
        }
        if needs_management
            && !aruna_ops_identity::realm::mutate_placement::is_management(config, *node_id)
        {
            continue;
        }
        if needs_local_vault && *node_id != spec.ingress_node_id {
            continue;
        }
        let Some(kind) = node_kind(config, *node_id) else {
            continue;
        };
        let entry = config.placement_entry(*node_id);
        let group_allowed = allowed.get(node_id).copied().unwrap_or(false);
        let mut executors: Vec<&ExecutorCapability> = document.executors.iter().collect();
        executors.sort_unstable_by(|left, right| left.backend.cmp(&right.backend));
        for capability in executors {
            if excluded.contains(&capability.target(*node_id)) {
                continue;
            }
            page.push(TargetCandidate {
                node_id: *node_id,
                node_kind: kind.clone(),
                active: !document.leaving,
                compute_draining: document.compute_draining
                    || entry.is_some_and(|entry| entry.draining),
                group_allowed,
                capability: capability.clone(),
                load_permille: document.utilization.load_permille,
            });
            if page.len() == MAX_TARGET_SCAN {
                flush(planner, &mut page, &mut scan)?;
            }
        }
    }
    flush(planner, &mut page, &mut scan)?;
    Ok(scan)
}

/// Hands one buffered page to the planner. A page is only flushed with
/// advertisements in it, so a scan never ends on an empty page.
fn flush(
    planner: &mut Planner<'_>,
    page: &mut Vec<TargetCandidate>,
    scan: &mut Scan,
) -> Result<(), PlanBuildError> {
    if page.is_empty() {
        return Ok(());
    }
    planner.rank_page(page)?;
    scan.pages += 1;
    scan.scanned += page.len() as u64;
    page.clear();
    Ok(())
}

fn node_kind(config: &RealmConfigDocument, node_id: NodeId) -> Option<RealmNodeKind> {
    config
        .nodes
        .iter()
        .find(|node| node.node_id == node_id.to_string())
        .map(|node| node.kind.clone())
}

/// Pins every declared input to one exact version at its stored source.
/// The source endpoint is each input's first holder; the registered copies follow later.
fn pinned_inputs(
    config: &RealmConfigDocument,
    spec: &LogicalJobSpec,
) -> Result<Vec<ResolvedInput>, PlanBuildError> {
    if spec.captured_inputs.len() != object_count(&spec.payload.inputs) {
        return Err(PlanBuildError::Unavailable(
            "captured inputs are incomplete".to_string(),
        ));
    }
    let mut inputs = Vec::new();
    for input in &spec.payload.inputs {
        let InputSource::S3 {
            bucket,
            key,
            version_id,
        } = &input.source
        else {
            continue;
        };
        let captured: &CapturedInput = spec
            .captured_inputs
            .iter()
            .find(|captured| captured.destination_key == input.dest_key)
            .ok_or_else(|| PlanBuildError::Input {
                key: input.dest_key.clone(),
                reason: "captured inputs are unavailable".to_string(),
            })?;
        // Each input was resolved at its own node, or at ingress when it named none.
        if captured.source_node_id != input.source_node_id.unwrap_or(spec.ingress_node_id) {
            return Err(PlanBuildError::Input {
                key: input.dest_key.clone(),
                reason: "captured input endpoint changed".to_string(),
            });
        }
        if version_id
            .as_deref()
            .map(Ulid::from_string)
            .transpose()
            .map_err(|_| PlanBuildError::Input {
                key: input.dest_key.clone(),
                reason: "version id is not a ulid".to_string(),
            })?
            .is_some_and(|requested| requested != captured.version_id)
        {
            return Err(PlanBuildError::Input {
                key: input.dest_key.clone(),
                reason: "captured input version changed".to_string(),
            });
        }
        let holders = vec![InputHolder {
            subject: holder_subject(config, captured.source_node_id),
            node_id: captured.source_node_id,
        }];
        inputs.push(ResolvedInput {
            destination_key: input.dest_key.clone(),
            source: VersionedObjectArn {
                realm_id: spec.realm_id,
                node_id: captured.source_node_id,
                bucket: bucket.clone(),
                key: key.clone(),
                version: captured.version_id,
            },
            version_id: captured.version_id,
            content: captured.content.clone(),
            bytes: captured.bytes,
            policies: captured.policies.clone(),
            holders,
        });
    }
    Ok(inputs)
}

/// Adds the copies the DHT lists for the content hash to the holders, source endpoint first,
/// without repeats and up to the planner's bound; running next to one saves the transfer, and a
/// failed lookup leaves the source as the only route.
fn merge_holders(
    config: &RealmConfigDocument,
    holders: &mut Vec<InputHolder>,
    registered: Vec<NodeId>,
) {
    for node_id in registered {
        if holders.len() >= MAX_INPUT_HOLDERS {
            return;
        }
        if holders.iter().all(|holder| holder.node_id != node_id) {
            holders.push(InputHolder {
                subject: holder_subject(config, node_id),
                node_id,
            });
        }
    }
}

/// A holder's storage subject comes from its realm placement entry, never an
/// advertised executor site.
fn holder_subject(config: &RealmConfigDocument, node_id: NodeId) -> PlacementSubject {
    let entry = config.placement_entry(node_id);
    if let Some(entry) = entry {
        return storage_subject(entry, 1);
    }
    PlacementSubject {
        node_id,
        generation: 0,
        location: String::new(),
        labels: BTreeMap::new(),
        executor_kind: None,
        local_to_controller: false,
    }
}

/// Network mode pinned by the request tag, defaulting to no egress.
pub(crate) fn network_access(spec: &LogicalJobSpec) -> NetworkAccess {
    match spec.payload.tags.get(NETWORK_TAG_KEY).map(String::as_str) {
        Some("open") => NetworkAccess::Open,
        _ => NetworkAccess::Isolated,
    }
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
