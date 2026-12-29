//! Takes in one external submission: the receiver commits it when its view makes it a holder.
//! Otherwise it forwards the submission one hop and writes nothing; a device always forwards.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::heartbeat::HeldHeartbeat;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::FAMILY_RECORD_KEYSPACE;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::placement::holds_placement;
use aruna_core::structs::execution::job::family::{
    JobFamilyId, JobFamilyRecord, JobRecordEnvelope, SubmissionId,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::ExecutionSpec;
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::execution::job::pages::PageManifest;
use aruna_core::structs::execution::job::record_keys::submission_prefix;
use aruna_core::structs::execution::job::record_rows::from_bytes;
use aruna_core::structs::execution::workflow_run::PrecapturedInput;
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, SessionRef};
use aruna_core::structs::identity::features::{Feature, resolve};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::{LabelMatch, PlacementRef};
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::user::id::UserId;

use super::admit::here::{
    AcceptedSubmission, AdmitHereOperation, LocalAdmission, placement_failure,
};
use super::advertised::{Advertised, AdvertisementsOperation};
use super::forward::ForwardSubmissionOperation;
use super::input_walk::InputCaller;
use super::plan::missing_label;
use super::resolve_inputs::{ResolveInputsOperation, ResolveScope, ResolvedInputs};
use super::submission_rules::{
    caller_of, family_view, is_device, pin_outputs, reference_shape, refuse_distributed,
    written_buckets,
};
use crate::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
use crate::jobs::records::RECORD_PAGE_SIZE;
use crate::jobs::records::pages::{PageReadError, StoreEntriesOperation};
use crate::jobs::records::verify::FamilyView;
use crate::jobs::submit::execution::validate_execution;
use aruna_core::job_request::{
    self, RequestIdentity, SubmissionRequest, SubmissionScope, SubmitJobError, mint_configured_job,
    store_workspace, submission_of,
};
use aruna_ops_data::s3::bucket::write_guard::{BucketGuardError, BucketGuardOperation};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};

/// The key namespace of workflow task children. Only a workflow task submits a key in it, so no
/// caller's request is ever adopted as a task's child.
pub const WORKFLOW_KEY_PREFIX: &str = "workflow-task/";

/// Why a realm server refuses a run, or the child of a run's task, when it holds no family shard.
pub(crate) const NO_FAMILY_SHARD: &str =
    "this node holds no job family shard; start the run on another realm server";

/// This node as a submission sees it: its identity, its clock and its fresh heartbeats.
#[derive(Clone, Debug, PartialEq)]
pub struct IngressNode {
    pub local: NodeId,
    pub realm_id: RealmId,
    pub now_ms: u64,
    pub fresh: BTreeMap<NodeId, HeldHeartbeat>,
}

impl IngressNode {
    /// The walk's caller for `created_by` on this node.
    pub(super) fn input_caller(&self, created_by: UserId) -> InputCaller {
        InputCaller {
            created_by,
            realm_id: self.realm_id,
            local: self.local,
            path_restrictions: None,
            session: None,
            tool: None,
        }
    }

    /// The resolve of `request`'s inputs here for its submitter.
    pub(super) fn resolve_scope(
        &self,
        created_by: UserId,
        scope: &SubmissionScope,
        retention_ms: u64,
        token: Option<AuthToken>,
    ) -> ResolveScope {
        let (_, submission_id, expires_at) =
            caller_of(created_by, scope, retention_ms, self.now_ms);
        ResolveScope {
            caller: self.input_caller(created_by),
            submission_id,
            expires_at,
            token,
            allowed_remote: None,
            precaptured: Vec::new(),
            disallow_encrypted: false,
            writer: None,
        }
    }

    /// Mints the alias of this accept and admits the submission here, its spec keeping the
    /// `session` its inputs were read with.
    pub(super) fn admission(
        &self,
        request: &SubmissionRequest,
        identity: &RequestIdentity,
        config: &RealmConfigDocument,
        ids: &mut IdMint,
        session: Option<SessionRef>,
    ) -> Result<AdmitHereOperation, SubmitJobError> {
        let subject = identity.submission_id.0.as_slice();
        let job_id = mint_configured_job(config, self.local, subject, ids, self.now_ms)?;
        Ok(AdmitHereOperation::new(LocalAdmission {
            request: request.clone(),
            identity: *identity,
            config: config.clone(),
            local: self.local,
            job_id,
            now_ms: self.now_ms,
            fresh: self.fresh.clone(),
            session,
        }))
    }
}

/// One external execution request as its route received it.
#[derive(Debug, PartialEq)]
pub struct ExternalSubmission {
    pub spec: ExecutionSpec,
    pub created_by: UserId,
    pub scope: SubmissionScope,
    pub workspace_mode: WorkspaceMode,
    pub workspace_bucket: Option<String>,
    pub retention_ms: u64,
    pub auth_token: Option<AuthToken>,
}

/// Normalizes, authorizes and admits one external execution request.
#[derive(Debug, PartialEq)]
pub struct SubmitExternalOperation {
    submission: ExternalSubmission,
    node: Option<IngressNode>,
    labels: Vec<LabelMatch>,
    precaptured: Vec<PrecapturedInput>,
    path_restrictions: Option<Vec<PathRestriction>>,
    disallow_encrypted: bool,
    /// The features this node's operator turned off.
    disabled: BTreeSet<Feature>,
    /// Who writes the outputs; `None` is the submitter under its path restrictions.
    writer: Option<OutputWriter>,
    /// Moves a keyed submission to a variant of its key whose job family this node holds.
    local_family: bool,
    /// The session the inputs were read with, which the admitted spec keeps.
    session: Option<SessionRef>,
    ids: IdMint,
    step: SubmitStep,
}

#[derive(Debug, PartialEq)]
enum SubmitStep {
    Config,
    /// Looks for a family admitted here under the variant of the key at this index.
    Variants(Box<RealmConfigDocument>, Vec<(String, SubmissionId)>, usize),
    /// The group and the caller's write of the next bucket are confirmed before its guard.
    Owner(Box<RealmConfigDocument>, VecDeque<String>, String),
    Guard(Box<RealmConfigDocument>, VecDeque<String>),
    Labels(Box<RealmConfigDocument>),
    Resolve(Box<RealmConfigDocument>),
    Store(Box<(RealmConfigDocument, SubmissionRequest, RequestIdentity)>),
    Accept,
}

type SubmitNext = Result<Next<AcceptedSubmission>, SubmitJobError>;

impl Operation for SubmitExternalOperation {
    type Output = AcceptedSubmission;
    type Error = SubmitJobError;

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> SubmitNext {
        if !self.local_family {
            check_namespace(&self.submission.scope)?;
        }
        let submission = &mut self.submission;
        let bucket = submission.workspace_bucket.clone();
        let mode = submission.workspace_mode;
        validate_execution(&mut submission.spec, mode, bucket.as_deref())?;
        store_workspace(&mut submission.spec, mode, bucket)
            .map_err(|error| SubmitJobError::InvalidWorkspace(error.to_string()))?;
        self.labels = job_request::required_labels(&self.submission.spec)
            .map_err(|error| SubmitJobError::InvalidWorkspace(error.to_string()))?;
        let read = GetConfigOperation::new(self.node()?.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> SubmitNext {
        match std::mem::replace(&mut self.step, SubmitStep::Accept) {
            SubmitStep::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.map_err(|_| unavailable("realm config unavailable"))?;
                self.configured(config)
            }
            SubmitStep::Variants(config, variants, index) => {
                let (rows, _) = result
                    .page()
                    .map_err(SubmitJobError::from)
                    .map_err(placement_failure)?;
                if rows.is_empty() {
                    return self.find_variant(*config, variants, index + 1);
                }
                let found = variants.into_iter().nth(index);
                let (key, _) = found.ok_or_else(|| unavailable("key variant missing"))?;
                self.submission.scope = SubmissionScope::Keyed(key);
                self.guard_writes(*config)
            }
            SubmitStep::Owner(config, buckets, bucket) => {
                match result.child::<BucketInfo, OutputAccessError>()? {
                    Ok(info) => {
                        refuse_distributed(&self.submission.spec, &bucket, &info)?;
                        self.step = SubmitStep::Guard(config, buckets);
                        Ok(Next::Call(IoCall::child(BucketGuardOperation::new(bucket))))
                    }
                    // Not guarded: the output check answers it as it answers a missing bucket.
                    Err(OutputAccessError::NotFound(_)) => self.guard(*config, buckets),
                    Err(error) => Err(error.into()),
                }
            }
            SubmitStep::Guard(config, buckets) => match result.child::<(), BucketGuardError>()? {
                // Offered directories keep the write rules of their own paths.
                Ok(()) | Err(BucketGuardError::ReadOnly(_)) => self.guard(*config, buckets),
                Err(BucketGuardError::TableBucket(bucket)) => {
                    Err(SubmitJobError::TableBucket(bucket))
                }
                Err(BucketGuardError::Storage(error)) => Err(SubmitJobError::Storage(error)),
                Err(BucketGuardError::Conversion(error)) => Err(SubmitJobError::Conversion(error)),
            },
            SubmitStep::Labels(config) => {
                let read = result.child::<Advertised, IoError>()?;
                let read = read
                    .map_err(SubmitJobError::from)
                    .map_err(placement_failure)?;
                self.labelled(*config, read)
            }
            SubmitStep::Resolve(config) => {
                let resolved = result.child::<ResolvedInputs, SubmitJobError>()?;
                self.resolved(*config, resolved.map_err(placement_failure)?)
            }
            SubmitStep::Store(state) => {
                let stored = result.child::<Option<PageManifest>, PageReadError>()?;
                let manifest = stored
                    .map_err(|error| SubmitJobError::PlacementUnavailable(error.to_string()))?;
                self.stored(*state, manifest)
            }
            SubmitStep::Accept => {
                let accepted = result.child::<AcceptedSubmission, SubmitJobError>()?;
                Ok(Next::Done(accepted.map_err(placement_failure)?))
            }
        }
    }
}

impl SubmitExternalOperation {
    /// `node` is `None` on a node without a network, which cannot admit anything.
    pub fn new(submission: ExternalSubmission, node: Option<IngressNode>) -> Self {
        Self {
            submission,
            node,
            labels: Vec::new(),
            precaptured: Vec::new(),
            path_restrictions: None,
            disallow_encrypted: false,
            disabled: BTreeSet::new(),
            writer: None,
            local_family: false,
            session: None,
            ids: IdMint::default(),
            step: SubmitStep::Config,
        }
    }

    /// Refuses the run where this node's operator turned runs off, as the realm policy does.
    pub fn with_disabled(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled = disabled;
        self
    }

    /// Reuses remote inputs already captured and granted during workflow admission.
    pub fn with_precaptured(mut self, precaptured: Vec<PrecapturedInput>) -> Self {
        self.precaptured = precaptured;
        self
    }

    /// Constrains local input walk, link following, and grants to the caller's path restrictions.
    pub fn with_path_restrictions(mut self, restrictions: Option<Vec<PathRestriction>>) -> Self {
        self.path_restrictions = restrictions;
        self
    }

    /// Refuses locally resolved inputs whose final bucket is encrypted (unprotected workflow runs).
    pub fn disallow_encrypted(mut self, disallow: bool) -> Self {
        self.disallow_encrypted = disallow;
        self
    }

    /// Checks the output writes for the transport's caller and request context. A caller that is
    /// the submitter also reads the inputs with its own session and path restrictions.
    pub fn with_writer(mut self, writer: Option<OutputWriter>) -> Self {
        self.writer = writer;
        self
    }

    /// Admits a keyed submission here under the first variant of its key whose family this node
    /// holds, so it needs no caller's token. A variant that already names a family here comes
    /// first, so a repeated submission names the same family after a placement change too.
    pub fn local_family(mut self, local: bool) -> Self {
        self.local_family = local;
        self
    }

    fn node(&self) -> Result<&IngressNode, SubmitJobError> {
        self.node
            .as_ref()
            .ok_or_else(|| unavailable("network handle unavailable"))
    }

    fn request(&self, local: NodeId) -> SubmissionRequest {
        let submission = &self.submission;
        SubmissionRequest {
            created_by: submission.created_by,
            spec: submission.spec.clone(),
            scope: submission.scope.clone(),
            retention_ms: submission.retention_ms,
            ingress_node_id: local,
            captured_inputs: Vec::new(),
            output_policies: Vec::new(),
            input_pages: None,
            admit_by: None,
        }
    }

    fn forward(
        &mut self,
        request: &SubmissionRequest,
        identity: &RequestIdentity,
        view: &FamilyView,
    ) -> SubmitNext {
        let local = self.node()?.local;
        let holders = view.holders().iter().copied();
        let holders = holders.filter(|holder| *holder != local).collect();
        let token = self.submission.auth_token.clone();
        let operation = self.output_writer(self.node()?.realm_id).extras.operation;
        self.step = SubmitStep::Accept;
        let forward =
            ForwardSubmissionOperation::new(request, identity, holders, token, &operation);
        Ok(Next::Call(IoCall::child(forward)))
    }

    /// A device forwards without resolving anything: it holds none of the objects it names, so
    /// only the reference shape is checked and the holder resolves the rest.
    fn forward_device(&mut self, config: &RealmConfigDocument) -> SubmitNext {
        let request = self.request(self.node()?.local);
        reference_shape(&request.spec)?;
        // A device may not assert an auth context for the realm, so the caller's own
        // bearer token is the only credential a holder accepts from it.
        if !matches!(self.submission.auth_token, Some(AuthToken::Bearer(_))) {
            return Err(SubmitJobError::AuthorityDenied);
        }
        let identity = request.identity().map_err(SubmitJobError::Conversion)?;
        let view = family_view(config, &identity)?;
        self.forward(&request, &identity, &view)
    }

    fn configured(&mut self, config: RealmConfigDocument) -> SubmitNext {
        // Every route's run is refused here, at the write boundary, when its group's runs are off.
        let group = self.submission.spec.group_id;
        if !resolve(&config, &self.disabled, Feature::Runs, Some(&group)).on {
            return Err(SubmitJobError::RunsOff);
        }
        // The key is fixed before the inputs resolve, as their capture is bound to the submission.
        // No other node takes a token restricted to paths, so its run joins a family held here.
        let writer = self.writer.as_ref();
        let restricted = writer.is_some_and(|writer| writer.auth.path_restrictions.is_some())
            && !is_device(&config, self.node()?.local);
        if restricted && let SubmissionScope::Unkeyed(id) = self.submission.scope {
            self.submission.scope = SubmissionScope::Keyed(id.to_string());
        }
        if let SubmissionScope::Keyed(key) = &self.submission.scope
            && (self.local_family || restricted)
        {
            let named = |n| match self.local_family {
                true => task_variant(key, n),
                // A caller may name `key/1` itself, but nothing in the reserved namespace.
                false => format!("{WORKFLOW_KEY_PREFIX}token/{n}/{key}"),
            };
            let variants = key_variants(&config, self.submission.created_by, key, named);
            return self.find_variant(config, variants, 0);
        }
        self.guard_writes(config)
    }

    /// Takes the first variant that names a family here already, as an earlier submission
    /// admitted it under the placement of its time, else the first variant this node holds.
    /// A node that holds none refuses the child, which no other node takes without a token.
    fn find_variant(
        &mut self,
        config: RealmConfigDocument,
        variants: Vec<(String, SubmissionId)>,
        index: usize,
    ) -> SubmitNext {
        let Some((_, submission_id)) = variants.get(index) else {
            let local = self.node()?.local;
            match held_key(&config, local, &variants) {
                Some(held) => self.submission.scope = SubmissionScope::Keyed(held),
                None if !variants.is_empty() => return Err(unavailable(NO_FAMILY_SHARD)),
                None => {}
            }
            return self.guard_writes(config);
        };
        let page = IoCall::Page {
            space: FAMILY_RECORD_KEYSPACE,
            prefix: submission_prefix(*submission_id),
            after: None,
            limit: 1,
        };
        self.step = SubmitStep::Variants(Box::new(config), variants, index);
        Ok(Next::Call(page))
    }

    fn guard_writes(&mut self, config: RealmConfigDocument) -> SubmitNext {
        // The holder checks its own buckets; one of the same name here is another bucket.
        if is_device(&config, self.node()?.local) {
            return self.forward_device(&config);
        }
        let submission = &self.submission;
        let written = written_buckets(
            &submission.spec,
            submission.workspace_bucket.as_deref(),
            None,
        );
        self.guard(config, written)
    }

    /// Refuses the run when the caller may not write a bucket, then when it is a table bucket.
    /// A missing bucket and another group's are left to the output check, which answers both alike.
    fn guard(&mut self, config: RealmConfigDocument, mut buckets: VecDeque<String>) -> SubmitNext {
        let Some(bucket) = buckets.pop_front() else {
            return self.guarded(config);
        };
        let node = self.node()?;
        let writer = self.output_writer(node.realm_id);
        let scope = (self.submission.spec.group_id, node.local);
        let owner = OutputAccessOperation::new(Some(writer), scope, &bucket);
        self.step = SubmitStep::Owner(Box::new(config), buckets, bucket);
        Ok(Next::Call(IoCall::child(owner)))
    }

    fn guarded(&mut self, config: RealmConfigDocument) -> SubmitNext {
        if self.labels.is_empty() {
            return self.resolve(config);
        }
        // Only a complete read of the advertisements proves that no executor carries a label.
        let read = AdvertisementsOperation::new(&config);
        self.step = SubmitStep::Labels(Box::new(config));
        Ok(Next::Call(IoCall::child(read)))
    }

    fn labelled(&mut self, config: RealmConfigDocument, read: Advertised) -> SubmitNext {
        let (documents, unread) = read;
        if let Some(label) = missing_label(&documents, &self.labels).filter(|_| !unread) {
            return Err(SubmitJobError::InvalidWorkspace(format!(
                "no executor in the realm carries the label `{}={}`",
                label.key, label.value
            )));
        }
        self.resolve(config)
    }

    fn resolve(&mut self, config: RealmConfigDocument) -> SubmitNext {
        let node = self.node()?.clone();
        pin_outputs(&mut self.submission.spec, node.local);
        let writer = self.output_writer(node.realm_id);
        let submission = &self.submission;
        let scope = node
            .resolve_scope(
                submission.created_by,
                &submission.scope,
                submission.retention_ms,
                submission.auth_token.clone(),
            )
            .with_config(&config)
            .with_precaptured(std::mem::take(&mut self.precaptured))
            .with_path_restrictions(self.path_restrictions.clone())
            .disallow_encrypted(self.disallow_encrypted)
            .with_submitter(&writer.auth)
            .with_writer(writer);
        self.session = scope.caller.session.clone();
        let resolve = ResolveInputsOperation::new(&submission.spec, scope);
        self.step = SubmitStep::Resolve(Box::new(config));
        Ok(Next::Call(IoCall::child(resolve)))
    }

    fn resolved(&mut self, config: RealmConfigDocument, resolved: ResolvedInputs) -> SubmitNext {
        // Directory inputs are stored as the files they expanded to.
        self.submission.spec.inputs = resolved.inputs;
        let mut request = self.request(self.node()?.local);
        request.captured_inputs = resolved.captured;
        request.output_policies = resolved.policies;
        let identity = request.identity().map_err(SubmitJobError::Conversion)?;
        let store = StoreEntriesOperation::request(
            identity.submission_id,
            &request.spec.inputs,
            &request.captured_inputs,
        );
        self.step = SubmitStep::Store(Box::new((config, request, identity)));
        Ok(Next::Call(IoCall::child(store)))
    }

    /// The outputs are written here, so this node checks every output bucket for the writer.
    fn output_writer(&self, realm_id: RealmId) -> OutputWriter {
        self.writer.clone().unwrap_or_else(|| {
            let mut auth = AuthContext::new(self.submission.created_by, realm_id);
            auth.path_restrictions = self.path_restrictions.clone();
            OutputWriter::submitter(auth)
        })
    }

    fn stored(
        &mut self,
        (config, mut request, identity): (RealmConfigDocument, SubmissionRequest, RequestIdentity),
        manifest: Option<PageManifest>,
    ) -> SubmitNext {
        if manifest.is_some() {
            // Inline inputs carry no capture, so they stay in the spec beside the pages.
            request.spec.inputs.retain(|input| input.source.is_inline());
            request.captured_inputs.clear();
        }
        request.input_pages = manifest;
        let view = family_view(&config, &identity)?;
        let node = self.node()?;
        if !view.holds(node.local) {
            return self.forward(&request, &identity, &view);
        }
        let mut mint = self.ids;
        let session = self.session.clone();
        let admit = node.admission(&request, &identity, &config, &mut mint, session)?;
        self.ids = mint;
        self.step = SubmitStep::Accept;
        Ok(Next::Call(IoCall::child(admit)))
    }
}

/// Finds the job that a workflow task submitted under `key` with a family held here, for a task
/// that did not keep the job's id.
#[derive(Debug, PartialEq)]
pub(crate) struct KeyedJobOperation {
    realm_id: RealmId,
    created_by: UserId,
    key: String,
    /// The submissions still to look for; `None` before the realm config is read.
    variants: Option<VecDeque<SubmissionId>>,
}

impl KeyedJobOperation {
    pub(crate) fn new(realm_id: RealmId, created_by: UserId, key: String) -> Self {
        Self {
            realm_id,
            created_by,
            key,
            variants: None,
        }
    }

    fn look(&mut self) -> Result<Next<Option<JobId>>, SubmitJobError> {
        let next = self.variants.as_mut().and_then(VecDeque::pop_front);
        Ok(next.map_or(Next::Done(None), |submission_id| {
            Next::Call(IoCall::Page {
                space: FAMILY_RECORD_KEYSPACE,
                prefix: submission_prefix(submission_id),
                after: None,
                limit: RECORD_PAGE_SIZE,
            })
        }))
    }
}

impl Operation for KeyedJobOperation {
    type Output = Option<JobId>;
    type Error = SubmitJobError;

    fn first(&mut self) -> Result<Next<Option<JobId>>, SubmitJobError> {
        let read = GetConfigOperation::new(self.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<JobId>>, SubmitJobError> {
        if self.variants.is_none() {
            let config = result.child::<RealmConfigDocument, GetConfigError>()?;
            let config = config.map_err(|_| unavailable("realm config unavailable"))?;
            let named = |n| task_variant(&self.key, n);
            let variants = key_variants(&config, self.created_by, &self.key, named);
            self.variants = Some(variants.into_iter().map(|(_, id)| id).collect());
            return self.look();
        }
        let (rows, _) = result.page().map_err(SubmitJobError::from)?;
        let claims = rows.iter().filter_map(|(_, value)| {
            match from_bytes::<JobRecordEnvelope>(value).ok()?.record {
                JobFamilyRecord::Claim(claim) => Some((claim.order_key(), claim.job_id)),
                _ => None,
            }
        });
        match claims.min() {
            Some((_, job_id)) => Ok(Next::Done(Some(job_id))),
            None => self.look(),
        }
    }
}

fn unavailable(reason: &str) -> SubmitJobError {
    SubmitJobError::PlacementUnavailable(reason.to_string())
}

/// Refuses a key in the workflow task namespace. A workflow task's own submission, the only one
/// that may use it, is admitted where it is made and never forwarded.
pub(super) fn check_namespace(scope: &SubmissionScope) -> Result<(), SubmitJobError> {
    if let SubmissionScope::Keyed(key) = scope
        && key.starts_with(WORKFLOW_KEY_PREFIX)
    {
        return Err(SubmitJobError::InvalidWorkspace(format!(
            "the idempotency key prefix `{WORKFLOW_KEY_PREFIX}` is reserved for workflow tasks"
        )));
    }
    Ok(())
}

/// Key variants tried per family shard: with one shard held here, all of them miss with a chance
/// below e^-64.
const KEY_ROUNDS: u64 = 64;

/// The variant `n` of the key of a workflow task's own submission.
fn task_variant(key: &str, n: u64) -> String {
    format!("{key}/{n}")
}

/// The variants of `key` a family choice can take, at most one per job family shard: `key`
/// itself, then as `named` for 1, 2 and on, each where it falls into a shard no earlier one did.
/// Empty while the family placement is undecided.
fn key_variants(
    config: &RealmConfigDocument,
    created_by: UserId,
    key: &str,
    named: impl Fn(u64) -> String,
) -> Vec<(String, SubmissionId)> {
    let Some(strategy) = config.strategy(&config.family_strategy_id) else {
        return Vec::new();
    };
    let shards = u64::from(strategy.shard_count);
    let mut seen = BTreeSet::new();
    let mut variants = Vec::new();
    for variant in 0..shards.saturating_mul(KEY_ROUNDS) {
        let candidate = match variant {
            0 => key.to_owned(),
            n => named(n),
        };
        let submission_id = submission_of(created_by, &SubmissionScope::Keyed(candidate.clone()));
        let Ok(placement) = config.family_placement(submission_id) else {
            return Vec::new();
        };
        if seen.insert(placement.shard) {
            variants.push((candidate, submission_id));
        }
        if seen.len() as u64 >= shards {
            break;
        }
    }
    variants
}

/// The first of `variants` whose job family `local` holds; `None` when it holds none of them.
fn held_key(
    config: &RealmConfigDocument,
    local: NodeId,
    variants: &[(String, SubmissionId)],
) -> Option<String> {
    let held = variants.iter().find(|(_, submission_id)| {
        // Placement follows the submission alone, so any digest names the same holders.
        let family = JobFamilyId {
            submission_id: *submission_id,
            request_digest: [0; 32],
        };
        let view = FamilyView::resolve(config, config.realm_id, family);
        view.is_some_and(|view| view.holds(local))
    });
    held.map(|(key, _)| key.clone())
}

/// Whether the realm places job families and `local` holds none of their shards, so a workflow
/// task here could not admit its child.
pub(crate) fn lacks_family_shard(config: &RealmConfigDocument, local: NodeId) -> bool {
    let Some(strategy) = config.strategy(&config.family_strategy_id) else {
        return false;
    };
    !(0..strategy.shard_count).any(|shard| {
        let placement = PlacementRef {
            strategy_id: strategy.strategy_id,
            shard,
        };
        holds_placement(config, &placement, local)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::records::{Family, REALM, local_ingress, node, payload, user, user_auth};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::errors::StorageError;
    use aruna_core::request_policy::PolicyRequestExtras;
    use aruna_core::structs::execution::job::input::{OutputDestination, OutputSelection};
    use aruna_core::structs::identity::realm::RealmNodeKind;
    use aruna_core::structs::placement::record::DEFAULT_SHARD_COUNT;
    use aruna_core::types::Value;

    fn submission(token: Option<AuthToken>) -> ExternalSubmission {
        ExternalSubmission {
            spec: payload(),
            created_by: user(),
            scope: SubmissionScope::Keyed("k".to_string()),
            workspace_mode: WorkspaceMode::None,
            workspace_bucket: None,
            retention_ms: 1000,
            auth_token: token,
        }
    }

    fn operation() -> SubmitExternalOperation {
        SubmitExternalOperation::new(submission(None), Some(local_ingress()))
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn calls_child(next: SubmitNext) {
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))), "{next:?}");
    }

    /// The record of a bucket of the submission's group.
    fn owned() -> BucketInfo {
        use aruna_core::structs::storage::format::Compression;

        BucketInfo {
            group_id: payload().group_id,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: user(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        }
    }

    // A node without a network admits nothing, and says so as a retryable failure.
    #[test]
    fn needs_network() {
        let mut submit = SubmitExternalOperation::new(submission(None), None);
        assert!(matches!(
            submit.first(),
            Err(SubmitJobError::PlacementUnavailable(_))
        ));
    }

    // An unreadable realm config is retryable.
    #[test]
    fn config_failure_retries() {
        let mut submit = operation();
        calls_child(submit.first());
        let failed = GetConfigError::StorageError(StorageError::Timeout);
        assert!(matches!(
            submit.next(child(Err::<RealmConfigDocument, _>(failed))),
            Err(SubmitJobError::PlacementUnavailable(_))
        ));
    }

    // A device needs the caller's own bearer, the only credential a holder accepts from it.
    #[test]
    fn device_needs_bearer() {
        let mut submit = operation();
        calls_child(submit.first());
        let config = RealmConfigDocument::new(REALM, Vec::new(), 1);
        assert_eq!(
            submit.next(child(Ok::<_, GetConfigError>(config))),
            Err(SubmitJobError::AuthorityDenied)
        );
    }

    // Only a bucket the caller may write is guarded: a table bucket of the group is refused before
    // any input is resolved; a missing bucket and another group's reach the output check alike.
    #[test]
    fn table_writes_refused() {
        let mut config = Family::new([4; 32]).config;
        config.seed_job_control(node(1), 0);
        let two = || {
            let mut two = submission(None);
            for bucket in ["aaa", "lake"] {
                two.spec.file_outputs.push(OutputSelection {
                    container_path: format!("/out/{bucket}.txt"),
                    path_prefix: None,
                    destination_node_id: None,
                    destination: OutputDestination::S3 {
                        bucket: bucket.to_string(),
                        key: "report.txt".to_string(),
                    },
                    name: None,
                    description: None,
                });
            }
            two
        };
        let scope = (payload().group_id, local_ingress().local);
        let owner = |bucket: &str| -> SubmitNext {
            let writer = OutputWriter::submitter(AuthContext::new(user(), REALM));
            let check = OutputAccessOperation::new(Some(writer), scope, bucket);
            Ok(Next::Call(IoCall::child(check)))
        };
        let absent = |bucket: &str| {
            let missing = OutputAccessError::NotFound(bucket.to_string());
            child(Err::<BucketInfo, _>(missing))
        };
        let configured = || {
            let mut submit = SubmitExternalOperation::new(two(), Some(local_ingress()));
            calls_child(submit.first());
            let asked = submit.next(child(Ok::<_, GetConfigError>(config.clone())));
            assert_eq!(asked, owner("aaa"));
            assert_eq!(submit.next(absent("aaa")), owner("lake"));
            submit
        };

        let mut hidden = configured();
        calls_child(hidden.next(absent("lake")));
        assert!(
            matches!(hidden.step, SubmitStep::Resolve(_)),
            "{:?}",
            hidden.step
        );

        let mut held = configured();
        let guard = IoCall::child(BucketGuardOperation::new("lake".to_string()));
        let guarding = held.next(child(Ok::<_, OutputAccessError>(owned())));
        assert_eq!(guarding, Ok(Next::Call(guard)));
        let refused = BucketGuardError::TableBucket("lake".to_string());
        assert_eq!(
            held.next(child(Err::<(), _>(refused))),
            Err(SubmitJobError::TableBucket("lake".to_string()))
        );
    }

    // A single job whose output names a distributed bucket is refused before any input is
    // resolved. A workflow task and a job inside its workspace bucket go on to the guard.
    #[test]
    fn distributed_output_refused() {
        use crate::jobs::lifecycle::screen::tests::with_output;
        use aruna_core::structs::execution::job::input::WORKFLOW_RUN_TAG;
        use aruna_ops_data::distribution::test_record::{binding, record};

        let mut config = Family::new([4; 32]).config;
        config.seed_job_control(node(1), 0);
        let mut distributed = owned();
        distributed.distribution = Some(binding(&record(true).0, 1, 5));
        let answered = |workspace: Option<&str>, tag: Option<&str>| {
            let mut single = submission(None);
            single.spec = with_output();
            let tag = tag.map(|tag| (tag.to_string(), "run".to_string()));
            single.spec.tags.extend(tag);
            if let Some(bucket) = workspace {
                single.workspace_mode = WorkspaceMode::Existing;
                single.workspace_bucket = Some(bucket.to_string());
            }
            let mut submit = SubmitExternalOperation::new(single, Some(local_ingress()));
            calls_child(submit.first());
            calls_child(submit.next(child(Ok::<_, GetConfigError>(config.clone()))));
            submit.next(child(Ok::<_, OutputAccessError>(distributed.clone())))
        };
        let refused = answered(None, None);
        let Err(SubmitJobError::InvalidWorkspace(reason)) = refused else {
            panic!("the job is refused: {refused:?}");
        };
        assert!(reason.contains("s3://results is a distributed bucket"));
        for allowed in [
            answered(None, Some(WORKFLOW_RUN_TAG)),
            answered(Some("results"), None),
        ] {
            let guard = IoCall::child(BucketGuardOperation::new("results"));
            assert_eq!(allowed, Ok(Next::Call(guard)));
        }
    }

    // A realm node resolves the inputs, stores what does not fit, then accepts or forwards.
    #[test]
    fn realm_node_flow() {
        let mut config = Family::new([4; 32]).config;
        config.seed_job_control(node(1), 0);
        let mut submit = operation();
        calls_child(submit.first());
        calls_child(submit.next(child(Ok::<_, GetConfigError>(config))));
        assert!(matches!(submit.step, SubmitStep::Resolve(_)));
        let resolved = ResolvedInputs {
            inputs: Vec::new(),
            captured: Vec::new(),
            policies: Vec::new(),
        };
        calls_child(submit.next(child(Ok::<_, SubmitJobError>(resolved))));
        assert!(matches!(submit.step, SubmitStep::Store(_)));
        calls_child(submit.next(child(Ok::<Option<PageManifest>, PageReadError>(None))));
        assert_eq!(submit.step, SubmitStep::Accept);
    }

    // A realm node writes the outputs, so its resolve checks every output bucket for the
    // transport's caller, or for the submitter when no transport named one.
    #[test]
    fn resolve_checks_writer() {
        let mut config = Family::new([4; 32]).config;
        config.seed_job_control(node(1), 0);
        let caller = OutputWriter {
            auth: user_auth(),
            extras: PolicyRequestExtras::operation("mcp:submit_job"),
        };
        let submitter = OutputWriter::submitter(AuthContext::new(user(), REALM));
        for (given, expected) in [(None, submitter), (Some(caller.clone()), caller)] {
            let mut submit = operation().with_writer(given);
            calls_child(submit.first());
            let resolving = submit.next(child(Ok::<_, GetConfigError>(config.clone())));
            let keyed = SubmissionScope::Keyed("k".to_string());
            let scope = (local_ingress().resolve_scope(user(), &keyed, 1000, None))
                .with_config(&config)
                .with_writer(expected);
            let resolve = ResolveInputsOperation::new(&submit.submission.spec, scope);
            assert_eq!(resolving, Ok(Next::Call(IoCall::child(resolve))));
        }
    }

    // An applet build is checked as its submitter on the held bucket it writes, and a refused
    // write names that bucket, not a persistent id refusal.
    #[test]
    fn applet_build_checked() {
        use crate::applets::build::{Staged, build_spec};
        use crate::jobs::output_access::OutputAccessError;
        use aruna_core::applet::record::held_bucket;
        use aruna_core::applet::settings::{BuildingSettings, default_catalogue};
        use aruna_ops_identity::auth::error::AuthorizeError;

        let mut applet = crate::applets::change::tests::applet();
        applet.host_node = node(1);
        let held = held_bucket(applet.group_id, applet.host_node);
        let settings = BuildingSettings {
            backend: "builders".into(),
            image: format!("builder@sha256:{}", "a".repeat(64)),
            mirror: None,
            max_drafts: 6,
            draft_ttl_hours: 24,
            catalogue: default_catalogue(),
        };
        let staged = Staged {
            applet,
            commit: "abc".into(),
            files: Vec::new(),
        };
        let mut build = submission(None);
        build.spec = build_spec(&staged, ulid::Ulid::from_bytes([8; 16]), &settings);
        let mut submit = SubmitExternalOperation::new(build, Some(local_ingress()));
        calls_child(submit.first());
        let config = Family::new([4; 32]).config;
        let scope = (submit.submission.spec.group_id, local_ingress().local);
        let submitter = OutputWriter::submitter(AuthContext::new(user(), REALM));
        let owner = OutputAccessOperation::new(Some(submitter.clone()), scope, &held);
        let owner = IoCall::child(owner);
        let configured = submit.next(child(Ok::<_, GetConfigError>(config.clone())));
        assert_eq!(configured, Ok(Next::Call(owner)));
        let guard = IoCall::child(BucketGuardOperation::new(held.clone()));
        let guarding = submit.next(child(Ok::<_, OutputAccessError>(owned())));
        assert_eq!(guarding, Ok(Next::Call(guard)));
        let resolving = submit.next(child(Ok::<(), BucketGuardError>(())));
        let keyed = SubmissionScope::Keyed("k".to_string());
        let scope = (local_ingress().resolve_scope(user(), &keyed, 1000, None))
            .with_config(&config)
            .with_writer(submitter);
        let resolve = ResolveInputsOperation::new(&submit.submission.spec, scope);
        assert_eq!(resolving, Ok(Next::Call(IoCall::child(resolve))));

        let denied = OutputAccessError::Denied {
            bucket: held.clone(),
            path: format!("/realm/g/group/data/node/{held}"),
            source: AuthorizeError::PermissionDenied,
        };
        let refused = Err::<ResolvedInputs, _>(SubmitJobError::from(denied));
        let Err(refused) = submit.next(child(refused)) else {
            panic!("a denied output write refuses the build");
        };
        let text = format!("s3://{held}: output write denied");
        assert_eq!(refused.to_string(), text);
    }

    /// The owner of `group` with a portal session, under a request policy that refuses every
    /// request without one, and `bucket` of that group on node 1.
    async fn portal_owner(
        context: &aruna_runner::driver::DriverContext,
        group: aruna_core::types::GroupId,
        bucket: &str,
    ) -> AuthContext {
        use aruna_core::request_policy::{PolicyKind, RequestPolicy};
        use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
        use aruna_runner::testing::{seed_bucket, seed_open_access};

        let policy = RequestPolicy {
            policy_id: ulid::Ulid::from_parts(3, 3),
            name: "portal-reads".to_string(),
            kind: PolicyKind::Require,
            when: None,
            expression: "request.session.kind == 'portal'".to_string(),
            enabled: true,
        };
        let seeded = (REALM, group, node(1));
        let mut owner = seed_open_access(context, seeded, "none/**", None, vec![policy]).await;
        seed_bucket(context, bucket, group, owner.user_id, Vec::new()).await;
        owner.session = Some(SessionRef {
            sid: "portal-session".to_string(),
            kind: SessionKind::Portal,
            name: None,
            via: None,
        });
        owner
    }

    // An applet build reads its staged source as its submitter, portal session included, and its
    // spec keeps it: a policy that requires one admits the read, refuses the caller without it.
    #[tokio::test]
    async fn build_reads_session() {
        use crate::applets::build::{Staged, build_spec};
        use aruna_core::applet::record::held_bucket;
        use aruna_core::applet::settings::{BuildingSettings, default_catalogue};
        use aruna_core::git::StoredObject;
        use aruna_core::structs::execution::job::input::InputSource;
        use aruna_ops_data::s3::object::read_access::SourceReadError;
        use aruna_runner::driver::drive;
        use aruna_runner::testing::test_context;
        use aruna_storage::storage::memory::MemoryStorage;

        let context = test_context(MemoryStorage::open());
        let mut applet = crate::applets::change::tests::applet();
        applet.host_node = node(1);
        let (group, held) = (applet.group_id, held_bucket(applet.group_id, node(1)));
        let portal = portal_owner(&context, group, &held).await;
        let source = StoredObject {
            node_id: node(1),
            group_id: Some(group),
            bucket: held.clone(),
            key: "sources/index.html".to_string(),
            version_id: ulid::Ulid::from_bytes([9; 16]),
            size: 4,
            sha256: "0".repeat(64),
            blake3: [0; 32],
            global: None,
        };
        let settings = BuildingSettings {
            backend: "builders".into(),
            image: format!("builder@sha256:{}", "a".repeat(64)),
            mirror: None,
            max_drafts: 6,
            draft_ttl_hours: 24,
            catalogue: default_catalogue(),
        };
        let staged = Staged {
            applet,
            commit: "abc".into(),
            files: vec![("index.html".into(), source)],
        };
        let mut build = submission(None);
        build.created_by = portal.user_id;
        build.spec = build_spec(&staged, ulid::Ulid::from_bytes([8; 16]), &settings);
        let writer = OutputWriter::submitter(portal.clone());
        let mut submit = SubmitExternalOperation::new(build, Some(local_ingress()))
            .with_writer(Some(writer.clone()));
        calls_child(submit.first());
        let config = Family::new([4; 32]).config;
        calls_child(submit.next(child(Ok::<_, GetConfigError>(config.clone()))));
        calls_child(submit.next(child(Ok::<_, OutputAccessError>(owned()))));
        let resolving = submit.next(child(Ok::<(), BucketGuardError>(())));
        let keyed = SubmissionScope::Keyed("k".to_string());
        let scope = (local_ingress().resolve_scope(portal.user_id, &keyed, 1000, None))
            .with_config(&config)
            .with_submitter(&portal)
            .with_writer(writer);
        let resolve = ResolveInputsOperation::new(&submit.submission.spec, scope.clone());
        assert_eq!(resolving, Ok(Next::Call(IoCall::child(resolve))));
        assert_eq!(scope.caller.session, portal.session);
        assert_eq!(
            submit.session, portal.session,
            "the admitted spec keeps the session"
        );

        let [input] = submit.submission.spec.inputs.as_slice() else {
            panic!("one staged source");
        };
        let InputSource::S3 { bucket, key, .. } = &input.source else {
            panic!("a staged source is an object");
        };
        let read = drive(scope.caller.read_check(bucket, key), &context).await;
        assert_eq!(read, Ok(group));
        let mut bare = scope.caller.clone();
        bare.session = None;
        let refused = drive(bare.read_check(bucket, key), &context).await;
        assert_eq!(refused, Err(SourceReadError::Denied));
    }

    // A restricted portal caller's resolution refuses a link to a target outside its restrictions
    // and a directory with a child outside them: the reads keep the restrictions with the session.
    #[tokio::test]
    async fn restricted_link_refused() {
        use aruna_core::structs::execution::job::input::{InputMode, InputSelection, InputSource};
        use aruna_core::structs::identity::auth::Permission;
        use aruna_core::structs::storage::blob::object_permission_path;
        use aruna_core::structs::storage::link::LinkTarget;
        use aruna_core::structs::storage::replication::VersionedObjectArn;
        use aruna_runner::driver::drive;
        use aruna_runner::testing::test_context;
        use aruna_storage::storage::memory::MemoryStorage;

        let context = test_context(MemoryStorage::open());
        let group = payload().group_id;
        let mut portal = portal_owner(&context, group, "lab").await;
        let readable = |key| PathRestriction {
            pattern: object_permission_path(REALM, group, node(1), "lab", key),
            permission: Permission::READ,
        };
        portal.path_restrictions = Some(vec![readable("link"), readable("dir/open")]);
        let mut config = Family::new([4; 32]).config;
        config.seed_job_control(node(1), 0);
        let mut restricted = submission(None);
        restricted.created_by = portal.user_id;
        let writer = OutputWriter::submitter(portal.clone());
        let mut submit = SubmitExternalOperation::new(restricted, Some(local_ingress()))
            .with_writer(Some(writer.clone()));
        calls_child(submit.first());
        let asked = submit.next(child(Ok::<_, GetConfigError>(config.clone())));
        let resolving = none_found(&mut submit, asked);
        let keyed = SubmissionScope::Keyed("k".to_string());
        let scope = (local_ingress().resolve_scope(portal.user_id, &keyed, 1000, None))
            .with_config(&config)
            .with_submitter(&portal)
            .with_writer(writer);
        let resolve = ResolveInputsOperation::new(&submit.submission.spec, scope.clone());
        assert_eq!(resolving, Ok(Next::Call(IoCall::child(resolve))));
        assert_eq!(scope.caller.path_restrictions, portal.path_restrictions);
        assert_eq!(scope.caller.session, portal.session);

        let version = |seed: u8| ulid::Ulid::from_bytes([seed; 16]);
        let target = LinkTarget {
            arn: VersionedObjectArn {
                realm_id: REALM,
                node_id: node(1),
                bucket: "lab".to_string(),
                key: "target".to_string(),
                version: version(2),
            },
            group_id: group,
        };
        seed_object(&context, "link", version(1), Some(target.binding())).await;
        seed_object(&context, "target", version(2), None).await;
        seed_object(&context, "dir/open", version(3), None).await;
        seed_object(&context, "dir/secret", version(4), None).await;
        let resolve = |key: &str| {
            let mut spec = payload();
            spec.inputs = vec![InputSelection {
                source: InputSource::S3 {
                    bucket: "lab".to_string(),
                    key: key.to_string(),
                    version_id: None,
                },
                source_node_id: None,
                dest_key: key.to_string(),
                mode: InputMode::Snapshot,
                container_path: Some(format!("/in/{key}")),
                name: None,
                description: None,
            }];
            ResolveInputsOperation::new(&spec, scope.clone())
        };
        let followed = drive(resolve("link"), &context).await;
        let reference = format!("s3://lab/target?versionId={}", version(2));
        assert_eq!(followed, Err(SubmitJobError::InputDenied(reference)));
        let listed = drive(resolve("dir/"), &context).await;
        let reference = "s3://lab/dir/".to_string();
        assert_eq!(listed, Err(SubmitJobError::InputDenied(reference)));
        let mut session_only = scope.caller.clone();
        session_only.path_restrictions = None;
        let widened = drive(session_only.read_check("lab", "target"), &context).await;
        assert_eq!(
            widened,
            Ok(group),
            "only the restrictions refuse the target"
        );
    }

    /// One readable object of bucket `lab`, seeded into the rows a head and a listing read: the
    /// current version pointer, the version, which `link` makes a link, and its blob location.
    async fn seed_object(
        context: &aruna_runner::driver::DriverContext,
        key: &str,
        version: ulid::Ulid,
        link: Option<aruna_core::structs::execution::staging::VersionSourceBinding>,
    ) {
        use aruna_core::effects::StorageEffect;
        use aruna_core::keyspaces::{
            BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
        };
        use aruna_core::structs::checksum::HASH_BLAKE3;
        use aruna_core::structs::storage::blob::{
            BackendLocation, BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion,
            CurrentVersionPointer, VersionKey,
        };
        use aruna_core::structs::storage::format::{EncodingClass, StoredFormat};

        let mut hash = [0u8; 32];
        hash[..16].copy_from_slice(&version.to_bytes());
        let created = std::time::SystemTime::UNIX_EPOCH;
        let location = BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "lab".to_string(),
            backend_path: key.to_string(),
            ulid: version,
            format: StoredFormat::default(),
            created_by: user(),
            created_at: created,
            staging: false,
            partial: false,
            blob_size: 4,
            hashes: std::collections::HashMap::from([(HASH_BLAKE3.to_string(), hash.to_vec())]),
        };
        let stored = BlobVersion::materialized(
            hash,
            BackendRef::node_default(),
            EncodingClass::Raw,
            created,
            user(),
            link,
        );
        let location_key =
            BlobLocationKey::new(hash, EncodingClass::Raw, BackendRef::node_default());
        for (key_space, row_key, value) in [
            (
                BLOB_HEAD_KEYSPACE,
                BlobHeadKey::new("lab", key).to_bytes().unwrap(),
                CurrentVersionPointer::new(version).to_bytes().unwrap(),
            ),
            (
                BLOB_VERSIONS_KEYSPACE,
                VersionKey::new("lab", key, version).to_bytes().unwrap(),
                stored.to_bytes().unwrap(),
            ),
            (
                BLOB_LOCATIONS_KEYSPACE,
                location_key.to_bytes(),
                location.to_bytes().unwrap(),
            ),
        ] {
            let write = StorageEffect::Write {
                key_space,
                key: row_key.into(),
                value: value.into(),
                txn_id: None,
            };
            context.storage_handle.send_storage_effect(write).await;
        }
    }

    // Only the submitter's own credential gives the admitted spec a session; a writer of another
    // user, as a transport may name one, leaves the spec without one.
    #[test]
    fn other_writer_sessionless() {
        use aruna_core::structs::identity::auth::{SessionKind, SessionRef};

        let mut config = Family::new([4; 32]).config;
        config.seed_job_control(node(1), 0);
        let session = SessionRef {
            sid: "portal-session".to_string(),
            kind: SessionKind::Portal,
            name: None,
            via: None,
        };
        let mut own = AuthContext::new(user(), REALM);
        own.session = Some(session.clone());
        let mut other = own.clone();
        other.user_id = UserId::new(ulid::Ulid::from_parts(9, 9), REALM);
        for (auth, kept) in [(own, Some(session)), (other, None)] {
            let writer = Some(OutputWriter::submitter(auth));
            let mut submit = operation().with_writer(writer);
            calls_child(submit.first());
            calls_child(submit.next(child(Ok::<_, GetConfigError>(config.clone()))));
            assert_eq!(submit.session, kept);
        }
    }

    // A device that holds no bucket of the output's name forwards the run; the holder that
    // resolves the run checks the write.
    #[test]
    fn device_forwards_outputs() {
        let mut held = submission(Some(AuthToken::bearer("token").expect("bearer token")));
        held.spec.file_outputs.push(OutputSelection {
            container_path: "/out/report.txt".to_string(),
            path_prefix: None,
            destination_node_id: None,
            destination: OutputDestination::S3 {
                bucket: "dest".to_string(),
                key: "report.txt".to_string(),
            },
            name: None,
            description: None,
        });
        let mut device = local_ingress();
        device.local = node(9);
        let mut submit = SubmitExternalOperation::new(held, Some(device));
        calls_child(submit.first());
        let config = Family::new([4; 32]).config;
        calls_child(submit.next(child(Ok::<_, GetConfigError>(config))));
        assert_eq!(submit.step, SubmitStep::Accept);
    }

    // Only a complete read proves that no executor carries a required label.
    #[test]
    fn label_reads_fully() {
        let config = Family::new([4; 32]).config;
        let answer = |unread| {
            let mut submit = operation();
            submit.labels = vec![LabelMatch {
                key: "gpu".to_string(),
                value: "yes".to_string(),
            }];
            submit.step = SubmitStep::Labels(Box::new(config.clone()));
            submit.next(child(Ok::<Advertised, IoError>((BTreeMap::new(), unread))))
        };
        assert!(matches!(
            answer(false),
            Err(SubmitJobError::InvalidWorkspace(_))
        ));
        calls_child(answer(true));
    }

    /// Whether `local` holds the job family that `key` of the test user falls into.
    fn holds(config: &RealmConfigDocument, local: NodeId, key: &str) -> bool {
        let submission_id = submission_of(user(), &SubmissionScope::Keyed(key.to_string()));
        let family = JobFamilyId {
            submission_id,
            request_digest: [0; 32],
        };
        FamilyView::resolve(config, REALM, family).is_some_and(|view| view.holds(local))
    }

    /// A realm of these server nodes, each job family held by two of them.
    fn realm(nodes: &[NodeId]) -> RealmConfigDocument {
        let mut config = RealmConfigDocument::new(REALM, Vec::new(), 2);
        for member in nodes {
            config.ensure_node(*member, RealmNodeKind::Server);
        }
        config.seed_default_placement();
        config.snapshot_candidate_map();
        config
    }

    /// Answers the lookups of the variants of the test key `k`, each a one-row read below the
    /// variant's submission in the family records, in variant order, with a family found only
    /// under the key `found`, and gives the call that follows them.
    fn lookups(
        submit: &mut SubmitExternalOperation,
        mut next: SubmitNext,
        found: Option<&str>,
    ) -> SubmitNext {
        let prefix_of = |key: &str| {
            let scope = SubmissionScope::Keyed(key.to_string());
            submission_prefix(submission_of(user(), &scope))
        };
        let rounds = KEY_ROUNDS * u64::from(DEFAULT_SHARD_COUNT);
        let mut variants = vec![prefix_of("k")];
        variants.extend((1..rounds).map(|n| prefix_of(&format!("k/{n}"))));
        let found = found.map(prefix_of);
        let mut last = None;
        loop {
            let prefix = match &next {
                Ok(Next::Call(IoCall::Page { prefix, .. })) => prefix.clone(),
                _ => return next,
            };
            let page = IoCall::Page {
                space: FAMILY_RECORD_KEYSPACE,
                prefix: prefix.clone(),
                after: None,
                limit: 1,
            };
            assert_eq!(next, Ok(Next::Call(page)));
            let variant = variants.iter().position(|candidate| *candidate == prefix);
            assert!(variant.is_some() && variant > last, "{prefix:?}");
            last = variant;
            let rows = if found.as_ref() == Some(&prefix) {
                vec![(prefix, Value::from(b"claim".as_slice()))]
            } else {
                Vec::new()
            };
            next = submit.next(IoResult::Page { rows, next: None });
        }
    }

    // A node outside the family of a key forwards it, and without the caller's token the forward
    // refuses; a local family moves the key to a variant held here and admits it here, and a
    // node that holds no family shard refuses the child with the reason.
    #[test]
    fn prefers_held_family() {
        let mut config = realm(&(1..=5).map(node).collect::<Vec<_>>());
        let local = (1..=5)
            .map(node)
            .find(|candidate| !holds(&config, *candidate, "k"));
        let local = local.expect("two of five nodes hold each family");
        config.seed_job_control(local, 0);
        let ingress = IngressNode {
            local,
            ..local_ingress()
        };
        let stored = |local_family: bool| {
            let mut submit = SubmitExternalOperation::new(submission(None), Some(ingress.clone()))
                .local_family(local_family);
            calls_child(submit.first());
            let asked = submit.next(child(Ok::<_, GetConfigError>(config.clone())));
            calls_child(lookups(&mut submit, asked, None));
            let resolved = ResolvedInputs {
                inputs: Vec::new(),
                captured: Vec::new(),
                policies: Vec::new(),
            };
            calls_child(submit.next(child(Ok::<_, SubmitJobError>(resolved))));
            submit
        };
        let manifest = || child(Ok::<Option<PageManifest>, PageReadError>(None));

        let mut plain = stored(false);
        let request = plain.request(local);
        let identity = request.identity().expect("identity derives");
        let view = family_view(&config, &identity).expect("family view");
        let holders: Vec<NodeId> = (view.holders().iter())
            .copied()
            .filter(|holder| *holder != local)
            .collect();
        let expected = ForwardSubmissionOperation::new(&request, &identity, holders, None, "rest");
        assert_eq!(
            plain.next(manifest()),
            Ok(Next::Call(IoCall::child(expected)))
        );
        let mut refused =
            ForwardSubmissionOperation::new(&request, &identity, Vec::new(), None, "rest");
        assert!(matches!(
            refused.first(),
            Err(SubmitJobError::PlacementUnavailable(_))
        ));

        let mut held = stored(true);
        let SubmissionScope::Keyed(key) = held.submission.scope.clone() else {
            panic!("the submission stays keyed");
        };
        assert!(key.starts_with("k/"), "{key}");
        assert!(holds(&config, local, &key), "{key}");
        let request = held.request(local);
        let identity = request.identity().expect("identity derives");
        let mut mint = held.ids;
        let admit = ingress.admission(&request, &identity, &config, &mut mint, None);
        let admit = admit.expect("this node admits");
        assert_eq!(held.next(manifest()), Ok(Next::Call(IoCall::child(admit))));
        let outside = IngressNode {
            local: node(9),
            ..local_ingress()
        };
        let mut outsider =
            SubmitExternalOperation::new(submission(None), Some(outside)).local_family(true);
        calls_child(outsider.first());
        let asked = outsider.next(child(Ok::<_, GetConfigError>(config.clone())));
        let refused = lookups(&mut outsider, asked, None);
        assert_eq!(refused, Err(unavailable(NO_FAMILY_SHARD)));
    }

    /// Answers every lookup of a key's variants with no family.
    fn none_found(submit: &mut SubmitExternalOperation, mut next: SubmitNext) -> SubmitNext {
        while matches!(next, Ok(Next::Call(IoCall::Page { .. }))) {
            let rows = Vec::new();
            next = submit.next(IoResult::Page { rows, next: None });
        }
        next
    }

    // A run submitted with a token restricted to paths joins a family this node holds, with or
    // without a key, since a forward of its token is refused.
    #[test]
    fn restricted_stays_here() {
        let nodes: Vec<NodeId> = (1..=5).map(node).collect();
        let mut config = realm(&nodes);
        let outside = (nodes.iter()).find(|candidate| !holds(&config, **candidate, "k"));
        let local = *outside.expect("two of five nodes hold each family");
        config.seed_job_control(local, 0);
        let mut auth = AuthContext::new(user(), REALM);
        auth.path_restrictions = Some(Vec::new());
        let unkeyed = SubmissionScope::Unkeyed(ulid::Ulid::from_parts(1, 1));
        for scope in [SubmissionScope::Keyed("k".to_string()), unkeyed] {
            let ingress = IngressNode {
                local,
                ..local_ingress()
            };
            let submission = ExternalSubmission {
                scope,
                ..submission(None)
            };
            let mut submit = SubmitExternalOperation::new(submission, Some(ingress))
                .with_writer(Some(OutputWriter::submitter(auth.clone())));
            calls_child(submit.first());
            let asked = submit.next(child(Ok::<_, GetConfigError>(config.clone())));
            calls_child(none_found(&mut submit, asked));
            let SubmissionScope::Keyed(key) = &submit.submission.scope else {
                panic!("the submission is keyed");
            };
            assert!(holds(&config, local, key), "{key}");
            // No key of a caller can name the same job.
            let scope = SubmissionScope::Keyed(key.clone());
            assert!(key.len() == 26 || check_namespace(&scope).is_err(), "{key}");
        }
    }

    // A caller's key in the workflow task namespace is refused before anything is read, so no
    // request is adopted as a task's child; the task's own submission and other keys pass.
    #[test]
    fn reserves_workflow_keys() {
        let keyed = |key: &str| ExternalSubmission {
            scope: SubmissionScope::Keyed(key.to_string()),
            ..submission(None)
        };
        let reserved = format!("{WORKFLOW_KEY_PREFIX}run/task/1/1");
        for key in [reserved.clone(), format!("{reserved}/3")] {
            let mut submit = SubmitExternalOperation::new(keyed(&key), Some(local_ingress()));
            assert!(matches!(
                submit.first(),
                Err(SubmitJobError::InvalidWorkspace(_))
            ));
        }
        let mut task = SubmitExternalOperation::new(keyed(&reserved), Some(local_ingress()))
            .local_family(true);
        calls_child(task.first());
        let own = keyed("runs/workflow-task/1");
        let mut own = SubmitExternalOperation::new(own, Some(local_ingress()));
        calls_child(own.first());
    }

    // A replay after a placement change keeps the variant of its first admission, where a fresh
    // choice now takes the key itself, so both name one family and the attempt keeps one child.
    #[test]
    fn replay_keeps_variant() {
        let mut before = realm(&(1..=5).map(node).collect::<Vec<_>>());
        let local = (1..=5)
            .map(node)
            .find(|candidate| !holds(&before, *candidate, "k"));
        let local = local.expect("two of five nodes hold each family");
        before.seed_job_control(local, 0);
        // Two nodes with two replicas each hold every family, the key's too.
        let other = (1..=5).map(node).find(|candidate| *candidate != local);
        let mut after = realm(&[local, other.expect("a second node")]);
        after.seed_job_control(local, 0);
        assert!(holds(&after, local, "k"));
        let ingress = IngressNode {
            local,
            ..local_ingress()
        };
        let admitted = |config: &RealmConfigDocument, found: Option<&str>| {
            let mut submit = SubmitExternalOperation::new(submission(None), Some(ingress.clone()))
                .local_family(true);
            calls_child(submit.first());
            let asked = submit.next(child(Ok::<_, GetConfigError>(config.clone())));
            calls_child(lookups(&mut submit, asked, found));
            let resolved = ResolvedInputs {
                inputs: Vec::new(),
                captured: Vec::new(),
                policies: Vec::new(),
            };
            calls_child(submit.next(child(Ok::<_, SubmitJobError>(resolved))));
            let SubmissionScope::Keyed(key) = submit.submission.scope.clone() else {
                panic!("the submission stays keyed");
            };
            let request = submit.request(local);
            let identity = request.identity().expect("identity derives");
            let mut mint = submit.ids;
            let admit = ingress.admission(&request, &identity, config, &mut mint, None);
            let admit = admit.expect("this node admits");
            let manifest = child(Ok::<Option<PageManifest>, PageReadError>(None));
            assert_eq!(submit.next(manifest), Ok(Next::Call(IoCall::child(admit))));
            (key, identity)
        };

        let (key, first) = admitted(&before, None);
        assert_ne!(key, "k");
        // The child's id was never stored: a fresh choice after the change takes another family,
        assert_eq!(admitted(&after, None).0, "k");
        // but the replay finds the first admission's family here and admits under it again.
        let replay = admitted(&after, Some(key.as_str()));
        assert_eq!(replay, (key, first));
    }
}
