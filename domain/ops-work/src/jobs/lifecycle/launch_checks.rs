//! Decides whether this target may run one offered launch: its own capability, the drain
//! state, the governed-data gate, the submitter's grant, and the placement policies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::{ExecutorCapability, NetworkAccess};
use aruna_core::events::LaunchDecline;
use aruna_core::id::NodeId;
use aruna_core::job_request;
use aruna_core::node::state::{
    DrainState, DrainStateError, DrainStateOperation, NodeInfoError, ReadInfoOperation,
};
use aruna_core::operation::Operation;
use aruna_core::scheduling::PlannedInput;
use aruna_core::structs::execution::job::family::{JobFamilyId, LaunchIntent, LogicalJobSpec};
use aruna_core::structs::execution::job::input::{
    CapturedInput, InputSource, object_count, tagged,
};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::policy::{
    PlacementDecision, PlacementPolicyRef, evaluate_placement,
};
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_core::structs::storage::node_info::NodeInfoDocument;
use aruna_core::types::Value;
use ulid::Ulid;

use super::plan::{REALM_STAGING, network_access};
use crate::jobs::lifecycle::screen::{AdmitTask, ScreenError, ScreenTask};
use aruna_core::plugin_installs::PluginInstall;
use aruna_core::request_policy::{PolicyRequestExtras, policy_request_with};
use aruna_ops_identity::auth::check_permissions::CheckPermissionsConfig;
use aruna_ops_identity::auth::enforcement::{
    PolicySets, compiled_policies, policy_reads, read_policies,
};
use aruna_ops_identity::placement::policy::gate::{GateContext, GateContextError, GateOperation};
use aruna_ops_identity::placement::policy::resolve_set::{
    PolicySetError, PolicySetResolver, Resolutions, ResolveMode,
};

/// What a check answers: the capability that runs the launch, or why this target refuses it.
pub(crate) type Verdict = Result<ExecutorCapability, LaunchDecline>;

/// One offered launch with everything this target checks it against.
#[derive(Debug, PartialEq)]
pub(crate) struct LaunchCheck {
    pub config: RealmConfigDocument,
    pub local: NodeId,
    /// The launch with its planned inputs inline.
    pub planned: LaunchIntent,
    /// The stored spec with its paged inputs read in.
    pub spec: LogicalJobSpec,
    pub now_ms: u64,
}

/// Why the checks left an offer undecided.
#[derive(Debug, PartialEq, thiserror::Error)]
pub(crate) enum CheckError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error("the governed-data gate is unavailable: {0}")]
    Gate(String),
    /// A plugin task's work is not adopted yet, or its install cannot be checked now.
    #[error("{0}")]
    Task(String),
}

/// Checks one launch offer in order: capability, the governed-data gate, the stored submitter's
/// WRITE grant here (from replicated permissions, as no token replicates) and the placement
/// policies this target resolves for its subject. An error leaves the offer undecided.
#[derive(Debug, PartialEq)]
pub(crate) struct LaunchChecksOperation {
    check: LaunchCheck,
    capability: Option<ExecutorCapability>,
    /// The policy sets to evaluate, outputs first, once the pins are checked.
    policy_sets: Vec<Vec<PlacementPolicyRef>>,
    step: CheckStep,
}

#[derive(Debug, PartialEq)]
enum CheckStep {
    Capability,
    Gate,
    Grant,
    Task,
    RequestPolicies,
    Policies,
}

type CheckNext = Result<Next<Verdict>, CheckError>;

impl Operation for LaunchChecksOperation {
    type Output = Verdict;
    type Error = CheckError;

    fn first(&mut self) -> CheckNext {
        let check = &self.check;
        let capability = LocalCapabilityOperation::new(
            check.config.clone(),
            check.local,
            check.planned.clone(),
            check.spec.clone(),
        );
        Ok(Next::Call(IoCall::child(capability)))
    }

    fn next(&mut self, result: IoResult) -> CheckNext {
        match self.step {
            CheckStep::Capability => match result.child::<Verdict, IoError>()?? {
                Ok(capability) => {
                    self.capability = Some(capability);
                    self.step = CheckStep::Gate;
                    let gate = GateOperation::new(self.check.spec.realm_id, self.check.now_ms);
                    Ok(Next::Call(IoCall::child(gate)))
                }
                Err(decline) => Ok(Next::Done(Err(decline))),
            },
            CheckStep::Gate => {
                let gate = result.child::<Option<GateContext>, GateContextError>()?;
                match gate {
                    Ok(Some(gate)) if !gate.admitting => {
                        Ok(Next::Done(Err(LaunchDecline::Draining)))
                    }
                    Err(error) => Err(CheckError::Gate(error.to_string())),
                    Ok(_) if tagged(&self.check.spec.payload).is_some() => self.task(),
                    Ok(_) => self.grant(),
                }
            }
            CheckStep::Grant => {
                let IoResult::Values(rows) = result else {
                    let got = result.label();
                    let expected = "IoResult::Values";
                    return Err(IoError::Unexpected { expected, got }.into());
                };
                let Some(sets) = self.granted(rows) else {
                    return Ok(Next::Done(Err(LaunchDecline::Unauthorized)));
                };
                self.step = CheckStep::RequestPolicies;
                Ok(Next::Call(sets.compile()))
            }
            CheckStep::RequestPolicies => {
                if !self.policies_allow(result) {
                    return Ok(Next::Done(Err(LaunchDecline::Unauthorized)));
                }
                self.policies()
            }
            CheckStep::Task => match result.child::<PluginInstall, ScreenError>()? {
                Ok(_) => self.policies(),
                // A launch before its work is adopted is asked again, never declined for good.
                Err(error @ (ScreenError::Pending | ScreenError::Unavailable(_))) => {
                    Err(CheckError::Task(error.to_string()))
                }
                Err(_) => Ok(Next::Done(Err(LaunchDecline::Unauthorized))),
            },
            CheckStep::Policies => {
                let policies = result.child::<Resolutions, PolicySetError>()?;
                let policies = policies.unwrap_or_default();
                Ok(Next::Done(self.placement(policies)))
            }
        }
    }
}

impl LaunchChecksOperation {
    pub(crate) fn new(check: LaunchCheck) -> Self {
        Self {
            check,
            capability: None,
            policy_sets: Vec::new(),
            step: CheckStep::Capability,
        }
    }

    fn grant_check(&self) -> CheckPermissionsConfig {
        let spec = &self.check.spec;
        CheckPermissionsConfig {
            auth_context: AuthContext {
                user_id: spec.created_by,
                realm_id: spec.realm_id,
                path_restrictions: None,
                session: spec.session.clone(),
            },
            path: group_permission_path(spec.realm_id, spec.group_id, self.check.local),
            required_permission: Permission::WRITE,
        }
    }

    /// Reads the request policies of the group and the submitter's grants at once.
    fn grant(&mut self) -> CheckNext {
        let spec = &self.check.spec;
        let Ok(mut reads) = self.grant_check().reads() else {
            return Ok(Next::Done(Err(LaunchDecline::Unauthorized)));
        };
        reads.extend(policy_reads(spec.realm_id, Some(spec.group_id)));
        self.step = CheckStep::Grant;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// The group's request policy sets when the submitter's grants allow the launch.
    fn granted(&self, mut rows: Vec<Option<Value>>) -> Option<PolicySets> {
        let check = self.grant_check();
        let split = check.reads().map(|reads| reads.len()).ok()?;
        let policies = rows.split_off(split.min(rows.len()));
        let spec = &self.check.spec;
        let sets = read_policies(spec.realm_id, Some(spec.group_id), policies).ok()?;
        check.allowed(rows).unwrap_or(false).then_some(sets)
    }

    /// Whether the compiled request policies allow the launch.
    fn policies_allow(&self, result: IoResult) -> bool {
        let check = self.grant_check();
        let Ok(evaluator) = compiled_policies(result) else {
            return false;
        };
        let request = policy_request_with(
            &check.path,
            &Permission::WRITE,
            Some(&check.auth_context),
            PolicyRequestExtras::rest(),
        );
        evaluator.evaluate(&request).is_ok()
    }

    /// A plugin task passes the receiver's task check instead of group WRITE: its install, its
    /// account, the grants and the work row that adopted this launch's family.
    fn task(&mut self) -> CheckNext {
        let spec = &self.check.spec;
        let config = std::sync::Arc::new(self.check.config.clone());
        let screen = ScreenTask::new(
            config,
            (&spec.payload, spec.created_by, spec.ingress_node_id),
        );
        let family = JobFamilyId {
            submission_id: spec.submission_id,
            request_digest: spec.request_digest,
        };
        let admit = AdmitTask::new(screen, (self.check.local, family));
        self.step = CheckStep::Task;
        Ok(Next::Call(IoCall::child(admit)))
    }

    /// Checks every pin against the stored spec, then resolves the policies it names. Refs of
    /// an input this target cannot resolve yet are enforced again when the bytes are staged.
    fn policies(&mut self) -> CheckNext {
        let local = self.check.local;
        let (inputs, outputs) = match pinned_policies(&self.check.spec, &self.check.planned, local)
        {
            Ok(sets) => sets,
            Err(decline) => return Ok(Next::Done(Err(decline))),
        };
        let mut refs = outputs.clone();
        refs.extend(inputs.iter().flatten().copied());
        self.policy_sets = std::iter::once(outputs).chain(inputs).collect();
        self.step = CheckStep::Policies;
        let (realm_id, now_ms) = (self.check.spec.realm_id, self.check.now_ms);
        let resolve = PolicySetResolver::new(realm_id, local, now_ms, ResolveMode::Lenient, &refs);
        Ok(Next::Call(IoCall::child(resolve)))
    }

    fn placement(&mut self, policies: Resolutions) -> Verdict {
        let capability = self.capability.take().ok_or(LaunchDecline::Draining)?;
        for policy_set in &self.policy_sets {
            match evaluate_placement(policy_set, &policies, &capability.subject) {
                PlacementDecision::Allowed => {}
                decision => {
                    return Err(match aruna_core::events::DeclinedPolicy::new(decision) {
                        Ok(policy) => LaunchDecline::Policy(policy),
                        Err(_) => LaunchDecline::Unauthorized,
                    });
                }
            }
        }
        Ok(capability)
    }
}

/// The executor capability of this node for `intent`: a sync-eligible member, not leaving or
/// draining, whose executor fits the spec. The durable operator flag is read directly, so a stale
/// heartbeat never re-enables offers this node was drained out of.
#[derive(Debug, PartialEq)]
pub(crate) struct LocalCapabilityOperation {
    config: RealmConfigDocument,
    local: NodeId,
    intent: LaunchIntent,
    spec: LogicalJobSpec,
    document: Option<NodeInfoDocument>,
    step: CapabilityStep,
}

#[derive(Debug, PartialEq)]
enum CapabilityStep {
    Advertisement,
    Drain,
}

type CapabilityNext = Result<Next<Verdict>, IoError>;

impl Operation for LocalCapabilityOperation {
    type Output = Verdict;
    type Error = IoError;

    fn first(&mut self) -> CapabilityNext {
        Ok(Next::Call(IoCall::child(ReadInfoOperation::new(vec![
            self.local,
        ]))))
    }

    fn next(&mut self, result: IoResult) -> CapabilityNext {
        match self.step {
            CapabilityStep::Advertisement => {
                let read = result.child::<BTreeMap<NodeId, NodeInfoDocument>, NodeInfoError>()?;
                let document = read
                    .ok()
                    .and_then(|mut documents| documents.remove(&self.local));
                match document {
                    Some(document) => self.member(document),
                    None => Ok(Next::Done(Err(LaunchDecline::Draining))),
                }
            }
            CapabilityStep::Drain => {
                let drain = result.child::<DrainState, DrainStateError>()?;
                let draining = drain.map_or(true, |drain| drain.operator_draining);
                Ok(Next::Done(self.capability(draining)))
            }
        }
    }
}

impl LocalCapabilityOperation {
    pub(crate) fn new(
        config: RealmConfigDocument,
        local: NodeId,
        intent: LaunchIntent,
        spec: LogicalJobSpec,
    ) -> Self {
        Self {
            config,
            local,
            intent,
            spec,
            document: None,
            step: CapabilityStep::Advertisement,
        }
    }

    fn member(&mut self, document: NodeInfoDocument) -> CapabilityNext {
        let (config, local) = (&self.config, self.local);
        if !config
            .sync_eligible_nodes()
            .is_ok_and(|members| members.contains(&local))
        {
            return Ok(Next::Done(Err(LaunchDecline::Unauthorized)));
        }
        let kind = config
            .nodes
            .iter()
            .find(|node| node.node_id == local.to_string())
            .map(|node| &node.kind);
        if !kind.is_some_and(|kind| kind.is_sync_eligible()) {
            return Ok(Next::Done(Err(LaunchDecline::Unauthorized)));
        }
        self.document = Some(document);
        self.step = CapabilityStep::Drain;
        Ok(Next::Call(IoCall::child(DrainStateOperation::new())))
    }

    fn capability(&self, operator_draining: bool) -> Verdict {
        let (spec, local) = (&self.spec, self.local);
        let document = self.document.as_ref().ok_or(LaunchDecline::Draining)?;
        if document.leaving
            || document.compute_draining
            || operator_draining
            || self
                .config
                .placement_entry(local)
                .is_some_and(|entry| entry.draining)
        {
            return Err(LaunchDecline::Draining);
        }
        let capability = document
            .executors
            .iter()
            .find(|capability| {
                let target = &self.intent.target;
                capability.backend == target.backend && capability.kind == target.executor_kind
            })
            .cloned()
            .ok_or(LaunchDecline::Unauthorized)?;
        if capability.policy_draining {
            return Err(LaunchDecline::Draining);
        }
        if capability.validate(local).is_err()
            || spec
                .payload
                .executor_constraint
                .as_deref()
                .is_some_and(|kind| kind.trim() != capability.kind.trim())
            || (spec.payload.backend.as_deref())
                .is_some_and(|name| name.trim() != capability.backend)
            || !capability.supports(REALM_STAGING)
            || !capability.limits.fits(&spec.resources)
        {
            return Err(LaunchDecline::Unauthorized);
        }
        let labels =
            job_request::required_labels(&spec.payload).map_err(|_| LaunchDecline::Unauthorized)?;
        let carried = |key: &str| capability.subject.labels.get(key).map(|value| value.trim());
        if !labels
            .iter()
            .all(|label| carried(label.key.trim()) == Some(label.value.trim()))
        {
            return Err(LaunchDecline::Unauthorized);
        }
        let intent = &self.intent;
        let protected = !intent.output_policies.is_empty()
            || intent.inputs.iter().any(|input| !input.policies.is_empty());
        if protected && network_access(spec) == NetworkAccess::Open && !capability.network_policy {
            return Err(LaunchDecline::Unauthorized);
        }
        Ok(capability)
    }
}

/// The policy refs of every pinned input, and the output refs the launch must carry. Each pin
/// must name the stored input version, content and policies at the source the spec captured.
fn pinned_policies(
    spec: &LogicalJobSpec,
    intent: &LaunchIntent,
    local: NodeId,
) -> Result<(Vec<Vec<PlacementPolicyRef>>, Vec<PlacementPolicyRef>), LaunchDecline> {
    let objects = object_count(&spec.payload.inputs);
    if intent.inputs.len() != objects || spec.captured_inputs.len() != objects {
        return Err(LaunchDecline::Unauthorized);
    }
    let mut inputs: Vec<Vec<PlacementPolicyRef>> = Vec::new();
    for input in &spec.payload.inputs {
        let InputSource::S3 { version_id, .. } = &input.source else {
            continue;
        };
        let pin = intent
            .inputs
            .iter()
            .find(|pin| pin.destination_key == input.dest_key)
            .ok_or(LaunchDecline::Unauthorized)?;
        let requested = version_id
            .as_deref()
            .map(Ulid::from_string)
            .transpose()
            .map_err(|_| LaunchDecline::Unauthorized)?;
        if requested.is_some_and(|requested| requested != pin.version_id) {
            return Err(LaunchDecline::Unauthorized);
        }
        let captured = spec
            .captured_inputs
            .iter()
            .find(|captured| captured.destination_key == input.dest_key)
            .ok_or(LaunchDecline::Unauthorized)?;
        let source = input.source_node_id.unwrap_or(spec.ingress_node_id);
        if !pin_matches(captured, pin, source, local) {
            return Err(LaunchDecline::Unauthorized);
        }
        let mut policies = captured.policies.clone();
        policies.sort_unstable();
        policies.dedup();
        if captured.version_id != pin.version_id
            || captured.content != pin.content
            || policies != pin.policies
        {
            return Err(LaunchDecline::Unauthorized);
        }
        inputs.push(policies);
    }
    let mut outputs = inputs.iter().flatten().copied().collect::<Vec<_>>();
    outputs.extend(spec.output_policies.clone());
    outputs.sort_unstable();
    outputs.dedup();
    if outputs != intent.output_policies {
        return Err(LaunchDecline::Unauthorized);
    }
    Ok((inputs, outputs))
}

/// Whether one pinned input still describes the captured input it names, resolved at
/// `source`. Any node may be the pinned holder, because a registered copy serves the read;
/// version, content and size bind the bytes, and the local target is not a remote read.
pub(crate) fn pin_matches(
    captured: &CapturedInput,
    pin: &PlannedInput,
    source: NodeId,
    local: NodeId,
) -> bool {
    captured.source_node_id == source
        && captured.version_id == pin.version_id
        && captured.content == pin.content
        && captured.bytes == pin.bytes
        && pin.source_node_id != Some(local)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::records::{Family, node};
    use aruna_core::calls::ChildOutcome;

    fn capability_of(family: &Family, local: NodeId) -> LocalCapabilityOperation {
        let spec = family.spec();
        let intent = family.launch(&spec, local, 0);
        LocalCapabilityOperation::new(family.config.clone(), local, intent, spec)
    }

    // A node without its own advertisement drains; one outside the realm members is refused.
    #[test]
    fn capability_needs_membership() {
        let family = Family::new([5u8; 32]);
        let mut unread = capability_of(&family, node(9));
        assert!(matches!(unread.first(), Ok(Next::Call(IoCall::Child(_)))));
        let missing = Ok::<_, NodeInfoError>(BTreeMap::<NodeId, NodeInfoDocument>::new());
        let answer = IoResult::Child(ChildOutcome::new(missing));
        assert_eq!(
            unread.next(answer),
            Ok(Next::Done(Err(LaunchDecline::Draining)))
        );
    }

    fn check(family: &Family) -> LaunchChecksOperation {
        let spec = family.spec();
        let planned = family.launch(&spec, node(9), 0);
        LaunchChecksOperation::new(LaunchCheck {
            config: family.config.clone(),
            local: node(9),
            planned,
            spec,
            now_ms: 9,
        })
    }

    // A refused capability answers at once, before the gate or any grant is read.
    #[test]
    fn checks_stop_early() {
        let family = Family::new([6u8; 32]);
        let mut refused = check(&family);
        assert!(matches!(refused.first(), Ok(Next::Call(IoCall::Child(_)))));
        let verdict: Verdict = Err(LaunchDecline::Unauthorized);
        let answer = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(verdict)));
        assert_eq!(
            refused.next(answer),
            Ok(Next::Done(Err(LaunchDecline::Unauthorized)))
        );
    }

    // Launch grant checks keep the job's stored session for request policies.
    #[test]
    fn launch_keeps_session() {
        use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
        let family = Family::new([7u8; 32]);
        let mut spec = family.spec();
        spec.session = Some(SessionRef {
            sid: "sess-1".to_string(),
            kind: SessionKind::Portal,
            name: None,
            via: None,
        });
        let planned = family.launch(&spec, node(9), 0);
        let op = LaunchChecksOperation::new(LaunchCheck {
            config: family.config.clone(),
            local: node(9),
            planned,
            spec: spec.clone(),
            now_ms: 9,
        });
        assert_eq!(op.grant_check().auth_context.session, spec.session);
    }
}
