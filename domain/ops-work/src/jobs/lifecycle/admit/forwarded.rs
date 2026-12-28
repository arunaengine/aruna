//! Serves one forwarded submission: token, identity and this node's holder standing are
//! revalidated before any commit, and the request is never forwarded a second hop.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::events::PeerAuthRefusal;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::jobs::{SubmissionAck, SubmissionRefusal};
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::plugin_installs::{InstallState, PluginInstall};
use aruna_core::structs::execution::job::family::SubmissionId;
use aruna_core::structs::execution::job::input::{Tagged, plugin_tag, tagged};
use aruna_core::structs::execution::job::pages::{InputPage, PageManifest, spec_entries};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::features::{Feature, resolve};
use aruna_core::structs::identity::group_delete::GroupWriteError;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::storage::blob::{BucketInfo, group_permission_path};
use aruna_core::types::GroupId;
use aruna_ops_data::s3::bucket::write_guard::{BucketGuardError, BucketGuardOperation};
use tracing::warn;

use super::super::resolve_inputs::{ResolveInputsOperation, ResolvedInputs};
use super::super::submission_rules::{
    forwarded_request_fits, is_device, peer_refusal, pin_outputs, refusal_of, refuse_distributed,
    written_buckets,
};
use super::super::submit_external::IngressNode;
use super::here::{AcceptedSubmission, placement_failure};
use crate::jobs::lifecycle::screen::{ScreenError, ScreenTask};
use crate::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
use crate::jobs::records::pages::{LoadChainOperation, PageReadError, StoreEntriesOperation};
use crate::jobs::records::verify::FamilyView;
use aruna_core::job_request::{RequestIdentity, SubmissionRequest, SubmitJobError};
use aruna_core::request_policy::{PolicyRequestExtras, policy_request_with};
use aruna_ops_identity::auth::check_permissions::CheckPermissionsConfig;
use aruna_ops_identity::auth::enforcement::{compiled_policies, policy_reads, read_policies};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::forward::write_peer::WritePeerOperation;
use aruna_ops_identity::realm::peer_trust::peer_acts_for;

/// Admits one submission another node forwarded here.
#[derive(Debug, PartialEq)]
pub struct AdmitForwardedOperation {
    peer: NodeId,
    token: AuthToken,
    submission_id: SubmissionId,
    request: SubmissionRequest,
    node: Option<IngressNode>,
    /// The features this node's operator turned off.
    disabled: BTreeSet<Feature>,
    /// The request operation the caller used, which the forwarding node vouches for.
    operation: String,
    /// The submitter as its token proved it, who must be allowed to write a device run's outputs.
    writer: Option<OutputWriter>,
    ids: IdMint,
    step: ForwardedStep,
}

#[derive(Debug, PartialEq)]
enum ForwardedStep {
    Token,
    Config(Box<AuthContext>),
    Group(Box<RealmConfigDocument>),
    Pages(Box<RealmConfigDocument>),
    Device(Box<RealmConfigDocument>),
    Screen(Box<RealmConfigDocument>),
    /// A plugin task's grants checked again on the inputs its pages brought.
    Rescreen(Box<RealmConfigDocument>),
    /// The group and the caller's write of the next bucket are confirmed before its guard.
    Owner(
        Box<(RealmConfigDocument, RequestIdentity)>,
        VecDeque<String>,
        String,
    ),
    Guard(
        Box<(RealmConfigDocument, RequestIdentity)>,
        VecDeque<String>,
    ),
    Store(Box<(RealmConfigDocument, RequestIdentity)>),
    Admit,
}

type ForwardedNext = Result<Next<SubmissionAck>, SubmissionRefusal>;

impl Operation for AdmitForwardedOperation {
    type Output = SubmissionAck;
    type Error = SubmissionRefusal;

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> ForwardedNext {
        let check = WritePeerOperation::new(self.peer, self.token.clone());
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> ForwardedNext {
        match std::mem::replace(&mut self.step, ForwardedStep::Admit) {
            ForwardedStep::Token => {
                let auth = result.child::<AuthContext, PeerAuthRefusal>()?;
                self.authorized(auth.map_err(peer_refusal)?)
            }
            ForwardedStep::Config(auth) => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.map_err(|_| SubmissionRefusal::Unavailable)?;
                self.configured(&auth, config)
            }
            ForwardedStep::Screen(config) => {
                let install = result.child::<PluginInstall, ScreenError>()?;
                self.screened(*config, install.map_err(screen_refusal)?)
            }
            ForwardedStep::Rescreen(config) => {
                let install = result.child::<PluginInstall, ScreenError>()?;
                install.map_err(screen_refusal)?;
                self.normalize(*config)
            }
            ForwardedStep::Group(config) => match result.child::<bool, IoError>()? {
                Ok(true) => self.load_pages(*config),
                Ok(false) | Err(_) => Err(SubmissionRefusal::Unauthorized),
            },
            ForwardedStep::Pages(config) => {
                let pages = result.child::<Vec<InputPage>, PageReadError>()?;
                let pages = pages.map_err(|_| SubmissionRefusal::Unavailable)?;
                self.with_pages(*config, pages)
            }
            ForwardedStep::Device(config) => {
                let resolved = result.child::<ResolvedInputs, SubmitJobError>()?;
                self.device_resolved(*config, resolved.map_err(device_refusal)?)
            }
            ForwardedStep::Owner(state, buckets, bucket) => {
                match result.child::<BucketInfo, OutputAccessError>()? {
                    Ok(info) => {
                        refuse_distributed(&self.request.spec, &bucket, &info)
                            .map_err(refusal_of)?;
                        self.step = ForwardedStep::Guard(state, buckets);
                        Ok(Next::Call(IoCall::child(BucketGuardOperation::new(bucket))))
                    }
                    // Another group's bucket is refused as a missing one, never as what it is.
                    Err(error) => Err(device_refusal(error.into())),
                }
            }
            ForwardedStep::Guard(state, buckets) => match result.child::<(), BucketGuardError>()? {
                // Offered directories keep the write rules of their own paths.
                Ok(()) | Err(BucketGuardError::ReadOnly(_)) => self.guard(state, buckets),
                Err(BucketGuardError::TableBucket(bucket)) => {
                    Err(SubmissionRefusal::TableBucket { bucket })
                }
                Err(BucketGuardError::Storage(_) | BucketGuardError::Conversion(_)) => {
                    Err(SubmissionRefusal::Unavailable)
                }
            },
            ForwardedStep::Store(state) => {
                let stored = result.child::<Option<PageManifest>, PageReadError>()?;
                let manifest = stored.map_err(|_| SubmissionRefusal::Unavailable)?;
                let (config, identity) = *state;
                self.admit(&config, &identity, manifest)
            }
            ForwardedStep::Admit => {
                let accepted = result.child::<AcceptedSubmission, SubmitJobError>()?;
                let plugin_task = plugin_tag(&self.request.spec.tags).is_some();
                let accepted = accepted.map_err(|error| admission_refusal(error, plugin_task))?;
                Ok(Next::Done(SubmissionAck {
                    job_id: accepted.job_id,
                    created: accepted.created,
                    state: accepted.state,
                }))
            }
        }
    }
}

impl AdmitForwardedOperation {
    pub fn new(
        peer: NodeId,
        token: AuthToken,
        submission_id: SubmissionId,
        request: SubmissionRequest,
        node: Option<IngressNode>,
    ) -> Self {
        Self {
            peer,
            token,
            submission_id,
            request,
            node,
            disabled: BTreeSet::new(),
            operation: PolicyRequestExtras::rest().operation,
            writer: None,
            ids: IdMint::default(),
            step: ForwardedStep::Token,
        }
    }

    /// Refuses the run where this node's operator turned runs off, as the realm policy does.
    pub fn with_disabled(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled = disabled;
        self
    }

    /// Checks the caller's writes as `operation`, the one its request used; an unknown name
    /// refuses the run.
    pub fn with_operation(mut self, operation: String) -> Self {
        self.operation = operation;
        self
    }

    fn node(&self) -> Result<&IngressNode, SubmissionRefusal> {
        self.node.as_ref().ok_or(SubmissionRefusal::Unavailable)
    }

    fn authorized(&mut self, auth: AuthContext) -> ForwardedNext {
        // The forwarded request keeps its own submitter: a relay may not re-attribute
        // a plan to another caller, and the identity is recomputed from that caller.
        if auth.user_id != self.request.created_by {
            return Err(SubmissionRefusal::Unauthorized);
        }
        super::super::submit_external::check_namespace(&self.request.scope).map_err(refused)?;
        let read = GetConfigOperation::new(self.node()?.realm_id);
        self.step = ForwardedStep::Config(Box::new(auth));
        Ok(Next::Call(IoCall::child(read)))
    }

    fn configured(&mut self, auth: &AuthContext, config: RealmConfigDocument) -> ForwardedNext {
        // The submitter may belong to another realm, but must be signed in to this one.
        if auth.realm_id != config.realm_id {
            return Err(SubmissionRefusal::Unauthorized);
        }
        // A user device is owner-bound: whatever token it presents, the submission it
        // forwards must be its owner's own. Its inputs resolve unrestricted, so the token must be.
        if !peer_acts_for(&config, self.peer, auth.user_id) || auth.path_restrictions.is_some() {
            return Err(SubmissionRefusal::Unauthorized);
        }
        // Only realm servers submit workflow child tasks; devices may never forge workflow tags.
        let workflow_tagged = self.request.spec.tags.keys().any(|key| {
            key.starts_with(aruna_core::structs::execution::job::input::WORKFLOW_TAG_PREFIX)
        });
        if workflow_tagged
            && !config
                .node_kind(&self.peer)
                .is_some_and(|kind| kind.is_sync_eligible())
        {
            return Err(SubmissionRefusal::Unauthorized);
        }
        // Only a realm server forwards a table job, and only one pinned to that server, the node
        // of its table.
        let spec = &self.request.spec;
        let server = config
            .node_kind(&self.peer)
            .is_some_and(|kind| kind.is_sync_eligible());
        if spec.table_job.is_some()
            && (is_device(&config, self.peer) || !server || spec.target_node_id != Some(self.peer))
        {
            return Err(SubmissionRefusal::Unauthorized);
        }
        let writer = OutputWriter::forwarded(auth.clone(), &self.operation).ok_or_else(|| {
            SubmissionRefusal::Invalid {
                reason: "the request operation is unknown".to_string(),
            }
        })?;
        let extras = writer.extras.clone();
        self.writer = Some(writer);
        // A plugin task passes the replicated task check, sent by its install's receiver only.
        if let Some(named) = tagged(&self.request.spec) {
            // A new install turns active in a later config revision; the sender asks again.
            if named.is_ok_and(|named| preparing(&config, named)) {
                return Err(SubmissionRefusal::Unavailable);
            }
            let request = &self.request;
            let task = (&request.spec, request.created_by, request.ingress_node_id);
            let screen = ScreenTask::new(std::sync::Arc::new(config.clone()), task);
            self.step = ForwardedStep::Screen(Box::new(config));
            return Ok(Next::Call(IoCall::child(screen)));
        }
        let group_id = self.request.spec.group_id;
        let local = self.node()?.local;
        let check = GroupWriteOperation::new(auth, group_id, local).with_extras(extras);
        self.step = ForwardedStep::Group(Box::new(config));
        Ok(Next::Call(IoCall::child(check)))
    }

    fn screened(&mut self, config: RealmConfigDocument, install: PluginInstall) -> ForwardedNext {
        if install.receiver != self.peer || self.request.ingress_node_id != self.peer {
            return Err(SubmissionRefusal::Unauthorized);
        }
        self.load_pages(config)
    }

    /// Paged inputs come from the forwarding node, checked page by page against the manifest.
    fn load_pages(&mut self, config: RealmConfigDocument) -> ForwardedNext {
        let Some(manifest) = self.request.input_pages.take() else {
            return self.normalize(config);
        };
        let load = LoadChainOperation::new(self.submission_id, manifest, vec![self.peer]);
        self.step = ForwardedStep::Pages(Box::new(config));
        Ok(Next::Call(IoCall::child(load)))
    }

    fn with_pages(&mut self, config: RealmConfigDocument, pages: Vec<InputPage>) -> ForwardedNext {
        let entries = spec_entries(pages).map_err(|_| SubmissionRefusal::IdentityMismatch)?;
        let (inputs, captured): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
        // Paged inputs come first, as the sender had them when it signed the request's digest.
        let paged = &mut self.request.spec.inputs;
        paged.retain(|input| input.source.is_inline());
        paged.splice(0..0, inputs);
        self.request.captured_inputs = captured;
        // The first check saw only the inline inputs; the paged ones need their grants too.
        if tagged(&self.request.spec).is_some() {
            let request = &self.request;
            let task = (&request.spec, request.created_by, request.ingress_node_id);
            let screen = ScreenTask::new(std::sync::Arc::new(config.clone()), task);
            self.step = ForwardedStep::Rescreen(Box::new(config));
            return Ok(Next::Call(IoCall::child(screen)));
        }
        self.normalize(config)
    }

    /// The holder owns what it writes and reads, so a device submission is normalized here
    /// rather than trusted from a node that holds none of it.
    fn normalize(&mut self, config: RealmConfigDocument) -> ForwardedNext {
        if !is_device(&config, self.peer) {
            return self.check_request(config, self.peer);
        }
        let node = self.node()?.clone();
        // The outputs are pinned here, so this node, which holds their buckets, checks each write.
        let writer = self.writer.clone().ok_or(SubmissionRefusal::Unavailable)?;
        let request = &mut self.request;
        pin_outputs(&mut request.spec, node.local);
        let mut scope = node
            .resolve_scope(
                request.created_by,
                &request.scope,
                request.retention_ms,
                Some(self.token.clone()),
            )
            .with_config(&config);
        // Only a bearer verified here proves the session; a device asserts any other token.
        if matches!(self.token, AuthToken::Bearer(_)) {
            scope = scope.with_submitter(&writer.auth);
        }
        let scope = scope.with_writer(writer);
        let resolve = ResolveInputsOperation::new(&request.spec, scope);
        self.step = ForwardedStep::Device(Box::new(config));
        Ok(Next::Call(IoCall::child(resolve)))
    }

    fn device_resolved(
        &mut self,
        config: RealmConfigDocument,
        resolved: ResolvedInputs,
    ) -> ForwardedNext {
        let local = self.node()?.local;
        let request = &mut self.request;
        request.spec.inputs = resolved.inputs;
        request.captured_inputs = resolved.captured;
        request.output_policies = resolved.policies;
        request.ingress_node_id = local;
        self.check_request(config, local)
    }

    fn check_request(&mut self, config: RealmConfigDocument, ingress: NodeId) -> ForwardedNext {
        if !forwarded_request_fits(&self.request, ingress) {
            return Err(SubmissionRefusal::IdentityMismatch);
        }
        let identity = self
            .request
            .identity()
            .map_err(|error| SubmissionRefusal::Invalid {
                reason: error.to_string(),
            })?;
        if identity.submission_id != self.submission_id {
            return Err(SubmissionRefusal::IdentityMismatch);
        }
        let view = FamilyView::resolve(&config, config.realm_id, identity.family())
            .ok_or(SubmissionRefusal::Unavailable)?;
        if !view.holds(self.node()?.local) {
            return Err(SubmissionRefusal::NotHolder);
        }
        // The holder decides the run, its outputs resolved: runs off or a table bucket refuse it.
        // An output or a workspace of another ingress node is that node's bucket, not the holder's.
        let spec = &self.request.spec;
        if !resolve(&config, &self.disabled, Feature::Runs, Some(&spec.group_id)).on {
            return Err(SubmissionRefusal::RunsOff);
        }
        let (_, workspace) = aruna_core::job_request::workspace_of(spec);
        let local = self.node()?.local;
        let workspace = workspace.filter(|_| local == ingress);
        let written = written_buckets(spec, workspace.as_deref(), Some(local));
        self.guard(Box::new((config, identity)), written)
    }

    /// Checks one written bucket per turn, its owner before its kind, then stores the request's
    /// input entries.
    fn guard(
        &mut self,
        state: Box<(RealmConfigDocument, RequestIdentity)>,
        mut buckets: VecDeque<String>,
    ) -> ForwardedNext {
        if let Some(bucket) = buckets.pop_front() {
            let scope = (self.request.spec.group_id, self.node()?.local);
            let owner = OutputAccessOperation::new(self.writer.clone(), scope, &bucket);
            self.step = ForwardedStep::Owner(state, buckets, bucket);
            return Ok(Next::Call(IoCall::child(owner)));
        }
        let store = StoreEntriesOperation::request(
            state.1.submission_id,
            &self.request.spec.inputs,
            &self.request.captured_inputs,
        );
        self.step = ForwardedStep::Store(state);
        Ok(Next::Call(IoCall::child(store)))
    }

    fn admit(
        &mut self,
        config: &RealmConfigDocument,
        identity: &RequestIdentity,
        manifest: Option<PageManifest>,
    ) -> ForwardedNext {
        if manifest.is_some() {
            self.request
                .spec
                .inputs
                .retain(|input| input.source.is_inline());
            self.request.captured_inputs.clear();
        }
        self.request.input_pages = manifest;
        let plugin_task = plugin_tag(&self.request.spec.tags).is_some();
        let node = self.node()?;
        // The spec keeps the session the inputs were read with, which only a bearer proves here.
        let mut caller = node.input_caller(self.request.created_by);
        if let (AuthToken::Bearer(_), Some(writer)) = (&self.token, &self.writer) {
            caller.adopt(&writer.auth);
        }
        let mut mint = self.ids;
        let admit = node.admission(&self.request, identity, config, &mut mint, caller.session);
        self.ids = mint;
        let admit = admit.map_err(|error| admission_refusal(error, plugin_task))?;
        self.step = ForwardedStep::Admit;
        Ok(Next::Call(IoCall::child(admit)))
    }
}

/// Whether the caller may write in a group: its grants, then the request policies.
#[derive(Debug, PartialEq)]
pub(in crate::jobs::lifecycle) struct GroupWriteOperation {
    check: CheckPermissionsConfig,
    group_id: GroupId,
    /// The request context the policies judge the write in.
    extras: PolicyRequestExtras,
    compiling: bool,
}

impl Operation for GroupWriteOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        let Ok(mut reads) = self.check.reads() else {
            return Ok(Next::Done(false));
        };
        let realm_id = self.check.auth_context.realm_id;
        reads.extend(policy_reads(realm_id, Some(self.group_id)));
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        if self.compiling {
            return Ok(Next::Done(self.policies_allow(result)));
        }
        let IoResult::Values(mut rows) = result else {
            let got = result.label();
            let expected = "IoResult::Values";
            return Err(IoError::Unexpected { expected, got });
        };
        let Ok(split) = self.check.reads().map(|reads| reads.len()) else {
            return Ok(Next::Done(false));
        };
        let policies = rows.split_off(split.min(rows.len()));
        if !self.check.allowed(rows).unwrap_or(false) {
            return Ok(Next::Done(false));
        }
        let realm_id = self.check.auth_context.realm_id;
        let Ok(sets) = read_policies(realm_id, Some(self.group_id), policies) else {
            return Ok(Next::Done(false));
        };
        self.compiling = true;
        Ok(Next::Call(sets.compile()))
    }
}

impl GroupWriteOperation {
    pub(in crate::jobs::lifecycle) fn new(
        auth: &AuthContext,
        group_id: GroupId,
        local: NodeId,
    ) -> Self {
        let check = CheckPermissionsConfig {
            auth_context: auth.clone(),
            path: group_permission_path(auth.realm_id, group_id, local),
            required_permission: Permission::WRITE,
        };
        Self {
            check,
            group_id,
            extras: PolicyRequestExtras::rest(),
            compiling: false,
        }
    }

    /// Judges the write in the caller's request context instead of a plain request.
    pub(in crate::jobs::lifecycle) fn with_extras(mut self, extras: PolicyRequestExtras) -> Self {
        self.extras = extras;
        self
    }
}

impl GroupWriteOperation {
    /// Whether the compiled request policies allow the write.
    fn policies_allow(&self, result: IoResult) -> bool {
        let Ok(evaluator) = compiled_policies(result) else {
            return false;
        };
        let request = policy_request_with(
            &self.check.path,
            &Permission::WRITE,
            Some(&self.check.auth_context),
            self.extras.clone(),
        );
        evaluator.evaluate(&request).is_ok()
    }
}

/// A failed task check commits nothing, so the sender may count it as a refusal.
fn screen_refusal(error: ScreenError) -> SubmissionRefusal {
    match error {
        ScreenError::Unavailable(_) => SubmissionRefusal::Unavailable,
        refused => SubmissionRefusal::Invalid {
            reason: refused.to_string(),
        },
    }
}

/// Whether this node's config shows the task's install preparing, not paused and with no failed
/// step, which a config one revision behind the receiver's does while a new install settles.
fn preparing(config: &RealmConfigDocument, named: Tagged) -> bool {
    (config.installs.iter()).any(|install| {
        install.install_id == named.install_id
            && install.state == InstallState::Preparing
            && install.failed.is_none()
            && !install.paused
    })
}

/// A device's caller who may not write an output is refused as unauthorized, so the device
/// answers it as forbidden; every other failure keeps the ordinary refusal.
fn device_refusal(error: SubmitJobError) -> SubmissionRefusal {
    match error {
        SubmitJobError::OutputDenied(_) => SubmissionRefusal::Unauthorized,
        error => refusal_of(placement_failure(error)),
    }
}

fn refused(error: SubmitJobError) -> SubmissionRefusal {
    SubmissionRefusal::Invalid {
        reason: error.to_string(),
    }
}

fn admission_refusal(error: SubmitJobError, plugin_task: bool) -> SubmissionRefusal {
    match placement_failure(error) {
        SubmitJobError::JobPlanConflict { existing_job_id } => {
            SubmissionRefusal::Conflict { existing_job_id }
        }
        SubmitJobError::GroupWrite(GroupWriteError::Frozen) => SubmissionRefusal::GroupFrozen,
        SubmitJobError::GroupWrite(GroupWriteError::Deleted) => SubmissionRefusal::GroupDeleted,
        // A plugin task's sender must tell a refusal that committed nothing from a lost answer.
        error @ (SubmitJobError::QuotaDenied(_) | SubmitJobError::InvalidWorkspace(_))
            if plugin_task =>
        {
            refusal_of(error)
        }
        error => {
            warn!(error = %error, "Forwarded submission could not be admitted");
            SubmissionRefusal::Unavailable
        }
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::tests::records::{Family, REALM, local_ingress, node, payload, user};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::job_request::SubmissionScope;
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::user::id::UserId;
    use ulid::Ulid;

    fn request() -> SubmissionRequest {
        SubmissionRequest {
            created_by: user(),
            spec: payload(),
            scope: SubmissionScope::Keyed("k".to_string()),
            retention_ms: 1000,
            ingress_node_id: node(2),
            captured_inputs: Vec::new(),
            output_policies: Vec::new(),
            input_pages: None,
            admit_by: None,
        }
    }

    fn auth(user_id: UserId) -> AuthContext {
        AuthContext::new(user_id, REALM)
    }

    fn operation(node_view: Option<IngressNode>) -> AdmitForwardedOperation {
        let token = AuthToken::bearer("token").unwrap();
        let id = request().identity().unwrap().submission_id;
        AdmitForwardedOperation::new(node(2), token, id, request(), node_view)
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn calls_child(next: ForwardedNext) {
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))), "{next:?}");
    }

    // A relay may not attribute the plan to another caller.
    #[test]
    fn refuses_other_submitter() {
        let mut admit = operation(Some(local_ingress()));
        calls_child(admit.first());
        let other = auth(UserId::local(Ulid::from_parts(9, 9), REALM));
        assert_eq!(
            admit.next(child(Ok::<_, PeerAuthRefusal>(other))),
            Err(SubmissionRefusal::Unauthorized)
        );
    }

    // A node without a network cannot take the submission.
    #[test]
    fn needs_network() {
        let mut admit = operation(None);
        calls_child(admit.first());
        assert_eq!(
            admit.next(child(Ok::<_, PeerAuthRefusal>(auth(user())))),
            Err(SubmissionRefusal::Unavailable)
        );
    }

    // Without write access to the group, or when that cannot be decided, the caller is refused.
    #[test]
    fn group_check_refuses() {
        let answer = |result: Result<bool, IoError>| {
            let mut admit = operation(Some(local_ingress()));
            let config = Family::new([4; 32]).config;
            admit.step = ForwardedStep::Group(Box::new(config));
            admit.next(child(result))
        };
        assert_eq!(answer(Ok(false)), Err(SubmissionRefusal::Unauthorized));
        assert_eq!(
            answer(Err(IoError::Unfinished)),
            Err(SubmissionRefusal::Unauthorized)
        );
    }

    // A recomputed identity that differs from the forwarded one is refused.
    #[test]
    fn identity_must_match() {
        let mut admit = operation(Some(local_ingress()));
        admit.submission_id = SubmissionId([9; 32]);
        let config = Family::new([4; 32]).config;
        assert_eq!(
            admit.check_request(config, node(2)),
            Err(SubmissionRefusal::IdentityMismatch)
        );
    }

    // A key in the workflow task namespace is refused before anything is written, as no workflow
    // task forwards its child; a key that has the prefix only later in the string passes.
    #[test]
    fn reserves_workflow_keys() {
        use crate::jobs::lifecycle::submit_external::WORKFLOW_KEY_PREFIX;
        let forwarded = |key: String| {
            let mut admit = operation(Some(local_ingress()));
            admit.request.scope = SubmissionScope::Keyed(key);
            calls_child(admit.first());
            admit.next(child(Ok::<_, PeerAuthRefusal>(auth(user()))))
        };
        let reserved = format!("{WORKFLOW_KEY_PREFIX}run/task/1/1");
        for key in [reserved.clone(), format!("{reserved}/3")] {
            assert!(matches!(
                forwarded(key),
                Err(SubmissionRefusal::Invalid { .. })
            ));
        }
        calls_child(forwarded("runs/workflow-task/1".to_string()));
    }

    // A plan conflict is told to the forwarder; other failures only say unavailable.
    #[test]
    fn admission_outcomes() {
        let answer = |error| {
            let mut admit = operation(Some(local_ingress()));
            admit.step = ForwardedStep::Admit;
            admit.next(child(Err::<AcceptedSubmission, _>(error)))
        };
        let existing_job_id = JobId::from_bytes([7; 16]);
        assert_eq!(
            answer(SubmitJobError::JobPlanConflict { existing_job_id }),
            Err(SubmissionRefusal::Conflict { existing_job_id })
        );
        assert_eq!(
            answer(SubmitJobError::UnexpectedEvent("lost".to_string())),
            Err(SubmissionRefusal::Unavailable)
        );
    }

    // A plugin task's paged inputs pass the task check again once they are loaded, so a grant
    // withdrawn since the sender prepared them refuses the submission before admission.
    #[test]
    fn paged_task_rescreened() {
        use aruna_core::structs::execution::job::input::{PLUGIN_INSTALL_TAG, PLUGIN_WORK_TAG};
        let config = Family::new([4; 32]).config;
        let mut admit = operation(Some(local_ingress()));
        let tags = &mut admit.request.spec.tags;
        tags.insert(
            PLUGIN_INSTALL_TAG.to_string(),
            Ulid::from_parts(1, 1).to_string(),
        );
        tags.insert(
            PLUGIN_WORK_TAG.to_string(),
            Ulid::from_parts(2, 2).to_string(),
        );
        let next = admit.with_pages(config.clone(), Vec::new());
        let request = &admit.request;
        let task = (&request.spec, request.created_by, request.ingress_node_id);
        let screen = ScreenTask::new(std::sync::Arc::new(config.clone()), task);
        assert_eq!(next, Ok(Next::Call(IoCall::child(screen))));
        assert_eq!(
            admit.step,
            ForwardedStep::Rescreen(Box::new(config.clone()))
        );
        let withdrawn = ScreenError::Refused("objects.read is not granted".to_string());
        let reason = withdrawn.to_string();
        let refused = admit.next(child(Err::<PluginInstall, _>(withdrawn)));
        assert_eq!(refused, Err(SubmissionRefusal::Invalid { reason }));
        // An ordinary job's pages need no task check.
        let mut plain = operation(Some(local_ingress()));
        let _ = plain.with_pages(config, Vec::new());
        assert!(!matches!(plain.step, ForwardedStep::Rescreen(_)));
    }

    // A holder whose config still shows a new install preparing answers unavailable, which the
    // sender keeps and sends again instead of failing the task; a failed preparation is screened.
    #[test]
    fn preparing_install_waits() {
        use crate::jobs::lifecycle::screen::tests::{install, with_output};
        use crate::plugins::task::change::SendOutcome;
        use crate::plugins::task::send::{classify, decide};
        use aruna_core::structs::execution::job::input::{PLUGIN_INSTALL_TAG, PLUGIN_WORK_TAG};
        let mut preparing = install();
        (preparing.state, preparing.active_since_ms) = (InstallState::Preparing, None);
        let family = Family::new([4; 32]);
        let mut config = family.config.clone();
        config.installs.push(preparing.clone());
        let mut admit = operation(Some(local_ingress()));
        admit.request.spec = with_output();
        let tags = &mut admit.request.spec.tags;
        tags.insert(
            PLUGIN_INSTALL_TAG.to_string(),
            preparing.install_id.to_string(),
        );
        tags.insert(
            PLUGIN_WORK_TAG.to_string(),
            Ulid::from_parts(2, 2).to_string(),
        );
        let answer = admit.configured(&auth(user()), config.clone());
        assert_eq!(answer, Err(SubmissionRefusal::Unavailable));
        // No holder took it, so the forward ends unplaced and the row stays for a resend.
        let unplaced = SubmitJobError::PlacementUnavailable("no holder accepted".to_string());
        let sent = classify(Err(unplaced), family.family());
        assert_eq!(decide(1, false, sent), SendOutcome::Keep);
        // A failed preparation goes to the task check, whose refusal stays final.
        config.installs[0].failed = Some("account".to_string());
        calls_child(admit.configured(&auth(user()), config));
        assert!(matches!(admit.step, ForwardedStep::Screen(_)));
    }

    // Missing grant rows deny the write; a caller is never allowed by default.
    #[test]
    fn missing_rows_deny() {
        let mut check = GroupWriteOperation::new(&auth(user()), Ulid::from_parts(2, 2), node(1));
        let Ok(Next::Call(IoCall::Read(reads))) = check.first() else {
            panic!("the grants and policies are read");
        };
        let rows = IoResult::Values(vec![None; reads.len()]);
        assert_eq!(check.next(rows), Ok(Next::Done(false)));
    }

    // A table job only comes from the realm server it is pinned to, the node of its table.
    #[test]
    fn table_jobs_trusted() {
        let config = Family::new([4; 32]).config;
        let mut plain = operation(Some(local_ingress()));
        calls_child(plain.configured(&auth(user()), config.clone()));
        let table = |target: Option<NodeId>| {
            let mut admit = operation(Some(local_ingress()));
            let spec = crate::jobs::workflow::fixtures::table_spec();
            admit.request.spec.table_job = spec.table_job;
            admit.request.spec.target_node_id = target;
            admit
        };
        for target in [None, Some(node(3))] {
            let turn = table(target).configured(&auth(user()), config.clone());
            assert_eq!(turn, Err(SubmissionRefusal::Unauthorized));
        }
        calls_child(table(Some(node(2))).configured(&auth(user()), config));
    }

    /// A forwarded request from `ingress` with an output and the workspace `work` on it.
    fn written_on(ingress: NodeId) -> AdmitForwardedOperation {
        use aruna_core::structs::execution::job::input::{OutputDestination, OutputSelection};
        let mut request = request();
        request.ingress_node_id = ingress;
        let tag = "aruna-engine.org/workspace-bucket".to_string();
        request.spec.tags.insert(tag, "work".to_string());
        request.spec.file_outputs.push(OutputSelection {
            container_path: "/out/report.txt".to_string(),
            path_prefix: None,
            destination_node_id: Some(ingress),
            destination: OutputDestination::S3 {
                bucket: "results".to_string(),
                key: "report.txt".to_string(),
            },
            name: None,
            description: None,
        });
        let id = request.identity().unwrap().submission_id;
        let token = AuthToken::bearer("token").unwrap();
        AdmitForwardedOperation::new(ingress, token, id, request, Some(local_ingress()))
    }

    // The output and the workspace of another ingress node are that node's buckets: the holder
    // never weighs its own buckets of the same names.
    #[test]
    fn ingress_outputs_unguarded() {
        let mut config = Family::new([4; 32]).config;
        config.seed_job_control(node(1), 0);
        let mut admit = written_on(node(2));
        calls_child(admit.check_request(config, node(2)));
        assert!(
            matches!(admit.step, ForwardedStep::Store(_)),
            "{:?}",
            admit.step
        );
    }

    // When the holder is the ingress node, its workspace and outputs are its own and guarded,
    // each once the run's group is known to own it and the caller may write it.
    #[test]
    fn holder_buckets_guarded() {
        let mut config = Family::new([4; 32]).config;
        config.seed_job_control(node(1), 0);
        let mut admit = written_on(node(1));
        admit.writer = Some(OutputWriter::submitter(auth(user())));
        let scope = (admit.request.spec.group_id, node(1));
        let owner = OutputAccessOperation::new(admit.writer.clone(), scope, "work");
        let owner = IoCall::child(owner);
        assert_eq!(admit.check_request(config, node(1)), Ok(Next::Call(owner)));
        let ForwardedStep::Owner(_, rest, bucket) = &admit.step else {
            panic!(
                "the outputs wait for their owner check, at {:?}",
                admit.step
            );
        };
        assert_eq!(bucket, "work");
        assert_eq!(rest, &VecDeque::from(["results".to_string()]));
    }

    /// A holder of a run of the payload's group waiting for the owner check of bucket `lake`.
    fn owner_waiting() -> AdmitForwardedOperation {
        let mut admit = operation(Some(local_ingress()));
        let state = (Family::new([4; 32]).config, request().identity().unwrap());
        let bucket = "lake".to_string();
        admit.step = ForwardedStep::Owner(Box::new(state), VecDeque::new(), bucket);
        admit
    }

    /// The record of a bucket of `group_id`.
    fn bucket_of(group_id: GroupId) -> BucketInfo {
        BucketInfo {
            group_id,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: user(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: aruna_core::structs::storage::format::Compression::Off,
            distribution: None,
        }
    }

    /// What the asking node makes of `refusal` from its one holder: the error its caller gets.
    fn asked_answer(refusal: SubmissionRefusal) -> SubmitJobError {
        use crate::jobs::lifecycle::forward::ForwardSubmissionOperation;
        use aruna_core::events::{Event, MetadataAnswer, NetEvent};
        use aruna_core::metadata::protocol::{MetadataTransportMessage, encode_message};

        let request = request();
        let identity = request.identity().unwrap();
        let token = Some(AuthToken::bearer("token").unwrap());
        let holders = vec![node(2)];
        let mut forward =
            ForwardSubmissionOperation::new(&request, &identity, holders, token, "rest");
        forward.first().expect("the holder is asked");
        let reply = MetadataTransportMessage::ForwardedJobSubmission {
            result: Err(refusal),
        };
        let answer = MetadataAnswer {
            peer: node(2),
            elapsed: std::time::Duration::ZERO,
            result: Ok(encode_message(&reply).unwrap()),
        };
        let event = Event::Net(NetEvent::MetadataAnswer(Box::new(answer)));
        let refused = forward.next(IoResult::Event(Box::new(event)));
        refused.expect_err("the holder refused")
    }

    // A written bucket of another group, a table bucket among them, is refused as a missing one
    // before its kind is read; a bucket of the run's group goes on to its guard.
    #[test]
    fn foreign_table_hidden() {
        let missing = || OutputAccessError::NotFound("lake".to_string());
        let reason = missing().to_string();
        assert_eq!(reason, "s3://lake: output bucket not found");
        assert_eq!(
            owner_waiting().next(child(Err::<BucketInfo, _>(missing()))),
            Err(SubmissionRefusal::Invalid { reason })
        );
        let mut admit = owner_waiting();
        let guard = IoCall::child(BucketGuardOperation::new("lake"));
        let owned = bucket_of(payload().group_id);
        let answer = admit.next(child(Ok::<_, OutputAccessError>(owned)));
        assert_eq!(answer, Ok(Next::Call(guard)));
        assert!(
            matches!(admit.step, ForwardedStep::Guard(..)),
            "{:?}",
            admit.step
        );
    }

    // Through the asking node, a missing bucket and one of another group refused by the owner
    // check or by a device's resolution read as the local refusal of a missing bucket, and the
    // group's own table bucket as the local table refusal.
    #[test]
    fn matches_local_answers() {
        use aruna_core::bucket_read::GetBucketError;

        let local = SubmitJobError::from(OutputAccessError::NotFound("lake".to_string()));
        let checked = |missing: bool| {
            let found = match missing {
                true => Err(GetBucketError::NotFound),
                false => Ok(bucket_of(ulid::Ulid::from_bytes([9; 16]))),
            };
            let scope = (payload().group_id, node(1));
            let mut check = OutputAccessOperation::new(None, scope, "lake");
            check.first().expect("the bucket is read");
            check
                .next(child(found))
                .expect_err("no bucket of the group")
        };
        for missing in [true, false] {
            let refused = owner_waiting().next(child(Err::<BucketInfo, _>(checked(missing))));
            let refusal = refused.expect_err("the holder refuses");
            assert_eq!(asked_answer(refusal), local);
            // A device's output fails earlier, while the holder resolves the device's request.
            let mut device = operation(Some(local_ingress()));
            device.step = ForwardedStep::Device(Box::new(Family::new([4; 32]).config));
            let resolved = SubmitJobError::from(checked(missing));
            let refused = device.next(child(Err::<ResolvedInputs, _>(resolved)));
            let refusal = refused.expect_err("the holder refuses");
            assert_eq!(asked_answer(refusal), local);
        }
        // The group's own table bucket reads as the local table refusal.
        let refusal = table_refusal().expect_err("the holder refuses");
        let local = SubmitJobError::TableBucket("lake".to_string());
        assert_eq!(asked_answer(refusal), local);
    }

    // A device holds no output bucket: the holder pins its outputs here and checks each write
    // for the submitter its token proved, and a denied write reaches the device as unauthorized.
    #[test]
    fn device_run_checked() {
        use aruna_core::structs::execution::job::input::{OutputDestination, OutputSelection};
        let config = Family::new([4; 32]).config;
        let mut relayed = operation(Some(local_ingress()));
        calls_child(relayed.configured(&auth(user()), config.clone()));
        let writer = OutputWriter::submitter(auth(user()));
        assert_eq!(relayed.writer, Some(writer.clone()));

        let mut request = request();
        request.spec.file_outputs.push(OutputSelection {
            container_path: "/out/report.txt".to_string(),
            path_prefix: None,
            destination_node_id: None,
            destination: OutputDestination::S3 {
                bucket: "results".to_string(),
                key: "report.txt".to_string(),
            },
            name: None,
            description: None,
        });
        let (id, token) = (
            request.identity().unwrap().submission_id,
            AuthToken::bearer("token"),
        );
        let token = token.unwrap();
        let device = node(9);
        let ingress = Some(local_ingress());
        let mut admit = AdmitForwardedOperation::new(device, token.clone(), id, request, ingress);
        assert_eq!(
            admit.normalize(config.clone()),
            Err(SubmissionRefusal::Unavailable),
            "a device run is never resolved without its writer"
        );
        admit.writer = Some(writer.clone());
        let resolving = admit.normalize(config.clone());
        let mut spec = admit.request.spec.clone();
        pin_outputs(&mut spec, node(1));
        assert_eq!(spec.file_outputs[0].destination_node_id, Some(node(1)));
        let scope =
            (local_ingress().resolve_scope(user(), &admit.request.scope, 1000, Some(token)))
                .with_config(&config)
                .with_writer(writer);
        let resolve = ResolveInputsOperation::new(&spec, scope);
        assert_eq!(resolving, Ok(Next::Call(IoCall::child(resolve))));
        let refused = SubmitJobError::OutputDenied("s3://results".to_string());
        let denied = Err::<ResolvedInputs, _>(refused);
        assert_eq!(
            admit.next(child(denied)),
            Err(SubmissionRefusal::Unauthorized)
        );
    }

    // The holder checks the group and output writes as the request operation the caller used,
    // and refuses a name no run is submitted under instead of passing it to a policy.
    #[test]
    fn forwarded_operation_checked() {
        let config = Family::new([4; 32]).config;
        let tool = "mcp:submit_job";
        let mut relayed = operation(Some(local_ingress())).with_operation(tool.to_string());
        let turn = relayed.configured(&auth(user()), config.clone());
        let extras = PolicyRequestExtras::operation(tool);
        let check = GroupWriteOperation::new(&auth(user()), payload().group_id, node(1));
        let check = check.with_extras(extras.clone());
        assert_eq!(turn, Ok(Next::Call(IoCall::child(check))));
        let writer = OutputWriter {
            auth: auth(user()),
            extras,
        };
        assert_eq!(relayed.writer, Some(writer));

        let unknown = "mcp:delete_bucket".to_string();
        let mut refused = operation(Some(local_ingress())).with_operation(unknown);
        let reason = "the request operation is unknown".to_string();
        assert_eq!(
            refused.configured(&auth(user()), config),
            Err(SubmissionRefusal::Invalid { reason })
        );
        assert_eq!(refused.writer, None);
    }

    // A holder whose operator turned runs off refuses the run once it decides it, and the asking
    // node's caller reads the refusal its own node would give.
    #[test]
    fn runs_off_refused() {
        let mut config = Family::new([4; 32]).config;
        config.seed_job_control(node(1), 0);
        let mut admit = operation(Some(local_ingress()));
        admit.disabled = BTreeSet::from([Feature::Runs]);
        let refusal = admit.check_request(config, node(2));
        let refusal = refusal.expect_err("the holder refuses");
        assert_eq!(asked_answer(refusal), SubmitJobError::RunsOff);
    }

    // Through the asking node, a group that is being deleted reads as it does on a holder, so no
    // client repeats the request.
    #[test]
    fn deleted_group_refused() {
        for (deleted, local) in [
            (GroupWriteError::Frozen, GroupWriteError::Frozen),
            (GroupWriteError::Deleted, GroupWriteError::Deleted),
        ] {
            let refusal = admission_refusal(SubmitJobError::GroupWrite(deleted), false);
            assert_eq!(asked_answer(refusal), SubmitJobError::GroupWrite(local));
        }
    }

    /// The holder's refusal of a run that writes the table bucket `lake` of its group.
    fn table_refusal() -> ForwardedNext {
        let config = Family::new([4; 32]).config;
        let identity = request().identity().unwrap();
        let mut admit = operation(Some(local_ingress()));
        admit.step = ForwardedStep::Guard(Box::new((config, identity)), VecDeque::new());
        let refused = BucketGuardError::TableBucket("lake".to_string());
        admit.next(child(Err::<(), _>(refused)))
    }

    // A run that writes a table bucket is refused as one before its inputs are stored.
    #[test]
    fn table_writes_refused() {
        let bucket = "lake".to_string();
        assert_eq!(
            table_refusal(),
            Err(SubmissionRefusal::TableBucket { bucket })
        );
    }

    // A device's job that writes a distributed bucket is refused with the text of a local refusal.
    #[test]
    fn distributed_output_refused() {
        use aruna_ops_data::distribution::test_record::{binding, record};

        let mut distributed = bucket_of(payload().group_id);
        distributed.distribution = Some(binding(&record(true).0, 1, 5));
        let answer = owner_waiting().next(child(Ok::<_, OutputAccessError>(distributed)));
        let refusal = answer.expect_err("the holder refuses");
        let SubmitJobError::InvalidWorkspace(reason) = asked_answer(refusal) else {
            panic!("the device reads the reason");
        };
        assert!(reason.contains("s3://lake is a distributed bucket"));
    }

    // Restoring paged object inputs beside an inline input keeps the sender's request digest.
    #[test]
    fn paged_inputs_match() {
        use aruna_core::structs::execution::job::input::{
            CapturedInput, InputContent, InputMode, InputSelection, InputSource,
        };
        use aruna_core::structs::execution::job::pages::PageEntries;
        let object = InputSelection {
            source: InputSource::S3 {
                bucket: "raw".to_string(),
                key: "reads.fastq".to_string(),
                version_id: None,
            },
            source_node_id: Some(node(2)),
            dest_key: "in/reads.fastq".to_string(),
            mode: InputMode::Snapshot,
            container_path: Some("/in/reads.fastq".to_string()),
            name: None,
            description: None,
        };
        let inline = InputSelection {
            source: InputSource::Inline {
                bytes: b"sample".to_vec(),
            },
            source_node_id: None,
            dest_key: "in/samples.tsv".to_string(),
            mode: InputMode::Snapshot,
            container_path: Some("/in/samples.tsv".to_string()),
            name: None,
            description: None,
        };
        let captured = CapturedInput {
            destination_key: object.dest_key.clone(),
            source_node_id: node(2),
            version_id: Ulid::from_parts(1, 1),
            content: InputContent::Blake3([1; 32]),
            bytes: 4,
            policies: Vec::new(),
            source_group_id: payload().group_id,
            public: false,
            link: None,
            source_pin: None,
            served_by: None,
            database: None,
            releases: Vec::new(),
            releases_complete: false,
            grant: None,
        };
        // ResolveInputsOperation and task::spec put object inputs before inline inputs.
        let mut full = request();
        full.spec.inputs = vec![object.clone(), inline];
        full.captured_inputs = vec![captured.clone()];
        let sender = full.identity().unwrap();
        let mut forwarded = full;
        forwarded
            .spec
            .inputs
            .retain(|input| input.source.is_inline());
        forwarded.captured_inputs.clear();
        let token = AuthToken::bearer("token").unwrap();
        let mut admit = AdmitForwardedOperation::new(
            node(2),
            token,
            sender.submission_id,
            forwarded,
            Some(local_ingress()),
        );
        let page = InputPage {
            index: 0,
            entries: PageEntries::Spec(vec![(object, captured)]),
            next: None,
        };
        let config = Family::new([4; 32]).config;
        let _ = admit.with_pages(config, vec![page]);
        assert_eq!(admit.request.identity().unwrap(), sender);
    }
}
