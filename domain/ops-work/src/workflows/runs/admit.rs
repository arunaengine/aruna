//! Starts a workflow run: checks the caller's rights on the group, the version, the pinned inputs
//! and the output, answers a repeated idempotency key with its run, then stores and queues it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::rows::HeldChange;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::compute::valid_vault_env;
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, GroupEvent};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::job_request::{self, SubmissionScope, SubmitJobError, SubmitJobResult};
use aruna_core::keyspaces::{
    APPLETS_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, RUN_EVENT_KEYSPACE, RUN_IDEMPOTENCY_KEYSPACE,
    WORKFLOW_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
};
use aruna_core::metadata::AuthToken;
use aruna_core::operation::{Operation, TransactionMode, boxed_suboperation};
use aruna_core::outbound::RangeEntry;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::execution::job::identity::RETENTION_MS;
use aruna_core::structs::execution::job::input::{
    CapturedInput, InputMode, InputSelection, InputSource, JobPayload, run_area_bucket,
};
use aruna_core::structs::execution::job::local::{WorkspaceMode, user_dedup_key};
use aruna_core::structs::execution::workflow::workflow_key;
use aruna_core::structs::execution::workflow_run::{
    AppletOrigin, AutomationOrigin, CacheScope, DirectoryPin, DirectoryRoot, PrecapturedInput,
    RunKeyRecord, RunLimits, RunOutput, RunState, WorkflowRunRecord, WorkflowRunSpec,
    WorkflowSecretBinding, WorkflowSecretScope, event_key, run_key, run_key_row,
};
use aruna_core::structs::identity::auth::{AuthContext, Permission, SessionRef};
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::{BucketInfo, VersionKey, object_permission_path};
use aruna_core::structs::storage::distribution::DistributionBinding;
use aruna_core::structs::storage::distribution::route::ReadRoute;
use aruna_core::structs::storage::distribution::snapshot::DistributionView;
use aruna_core::structs::storage::encryption::BucketEncryption;
use aruna_core::structs::storage::table_bucket::TableBucket;
use aruna_core::types::{GroupId, Key};
use aruna_ops_data::distribution::guard::GuardError;
use aruna_ops_data::distribution::routing::{bound_view, lists_interval};
use aruna_ops_data::s3::bucket::create::CreateBucketError;
use aruna_ops_data::s3::bucket::table::{ReadTableError, ReadTableOperation};
use aruna_ops_data::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use aruna_ops_data::s3::object::pages::{ListRequest, ObjectPage};
use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::mutate_placement::node_kind;
use aruna_workflow_contract::ContractError;
use byteview::ByteView;
use serde_json::Value;
use ulid::Ulid;

use super::data::{
    ObjectAccessOperation, Target, address_of, address_on, known_part, leads_folder, whole_folder,
};
use super::remote::{FindPartOperation, ListFolderOperation, PartAnswer};
use super::rules::{Carrier, RESUMED_FILE, StartRulesOperation, bucket_name, rules_answer};
use super::run::merge_run_inputs;
use super::{RunChange, change_call, changed, events};
use crate::jobs::lifecycle::remote_inputs::{RemoteInputsOperation, ResolveCaller};
use crate::jobs::lifecycle::submit_external::{NO_FAMILY_SHARD, lacks_family_shard};
use crate::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
use crate::jobs::submit::SubmitJobSpec;
use crate::jobs::submit::local::{DedupJobOperation, SubmitLocalOperation};
use crate::jobs::workflow::outputs::create_area;
use crate::workflows::versions::{GetVersionOperation, VersionView};
use crate::workflows::{
    CatalogError, GroupAccessOperation, access_answer, feature_answer, feature_call,
};

/// One pinned input object of a request, by the input name it fills.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinnedInput {
    pub name: String,
    pub bucket: String,
    pub key: String,
    pub version_id: Ulid,
    pub source_node_id: Option<NodeId>,
}

/// A run as the caller asked for it, with its transport input already checked.
#[derive(Clone, Debug, PartialEq)]
pub struct RunRequest {
    pub group_id: GroupId,
    pub workflow_id: Ulid,
    pub version: u32,
    pub values: Value,
    pub inputs: Vec<PinnedInput>,
    /// The inputs as the request named them, shown again in the snapshot.
    pub inputs_json: Option<String>,
    pub output: Option<RunOutput>,
    pub provenance_crate: bool,
    pub idempotency_key: Option<String>,
    /// Default site for tasks without their own step site; `None` lets each task go where it fits.
    pub placement_site: Option<String>,
    /// Vault secret bindings of the run, by workflow secret name; carries only references.
    pub secrets: BTreeMap<String, WorkflowSecretBinding>,
}

impl RunRequest {
    /// What a repeated key must ask for again: every field that affects execution or publication.
    pub fn digest(&self) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"aruna-workflow-run-request-v2\0");
        hasher.update(&self.group_id.to_bytes());
        hasher.update(&self.workflow_id.to_bytes());
        hasher.update(&self.version.to_be_bytes());
        hasher.update(&[u8::from(self.provenance_crate)]);
        let secrets = serde_json::to_string(&self.secrets).unwrap_or_default();
        let output = self
            .output
            .as_ref()
            .map(|output| {
                format!(
                    "{}\0{}\0{}\0{}",
                    output.bucket,
                    output.prefix,
                    output.node_id.map(|n| n.to_string()).unwrap_or_default(),
                    output.dataset_json.as_deref().unwrap_or_default(),
                )
            })
            .unwrap_or_default();
        let mut pins: Vec<String> = (self.inputs.iter())
            .map(|pin| {
                format!(
                    "{}\0{}\0{}\0{}\0{}",
                    pin.name,
                    pin.bucket,
                    pin.key,
                    pin.version_id,
                    pin.source_node_id
                        .map(|n| n.to_string())
                        .unwrap_or_default(),
                )
            })
            .collect();
        pins.sort();
        for text in [
            self.values.to_string(),
            self.inputs_json.clone().unwrap_or_default(),
            pins.join("\n"),
            output,
            self.placement_site.clone().unwrap_or_default(),
            secrets,
        ] {
            hasher.update(&(text.len() as u64).to_be_bytes());
            hasher.update(text.as_bytes());
        }
        *hasher.finalize().as_bytes()
    }
}

/// Where a new run stands in a lineage: the run it resumes or repeats, and its cache scope.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Lineage {
    /// The first run of the lineage; `None` starts a new one with the run itself.
    pub first: Option<Ulid>,
    pub resumes: Option<Ulid>,
    pub repeats: Option<Ulid>,
    pub cache_scope: CacheScope,
    /// The earlier run was protected, so this one is too.
    pub protected: bool,
    /// Resolved `(tool_id, version)` pairs inherited by a resumed composed run.
    pub used_tools: Vec<(String, String)>,
    /// The storage rules of the resumed run, whose files the new one goes on with.
    pub storage_rules: Vec<PlacementPolicyRef>,
}

/// A run the caller started, and whether this request created it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmittedRun {
    pub record: WorkflowRunRecord,
    pub created: bool,
}

/// Admits one run on this node; see the module comment for the checks, in that order.
#[derive(Debug, PartialEq)]
pub struct StartRunOperation {
    auth: AuthContext,
    token: Option<AuthToken>,
    tool: Option<String>,
    node: (NodeId, RealmId),
    disabled_features: BTreeSet<Feature>,
    request: RunRequest,
    lineage: Lineage,
    limits: Option<RunLimits>,
    automation: Option<AutomationOrigin>,
    applet: Option<AppletOrigin>,
    bad_address: Option<String>,
    pending: Vec<PinnedInput>,
    /// The files that the values name, but for the pinned ones.
    refs: Vec<FileRef>,
    /// The asked files of split buckets, and the storage rules of those on other nodes.
    parts: Vec<PinnedInput>,
    part_rules: Vec<Carrier>,
    protected: bool,
    value_heads: Vec<(String, String)>,
    value_dirs: Vec<(String, String)>,
    value_versions: BTreeMap<(String, String), Ulid>,
    retained_pins: Vec<(String, String, Ulid)>,
    directory_pins: Vec<DirectoryPin>,
    directory_roots: Vec<DirectoryRoot>,
    dir_limit: usize,
    resolved_values: Value,
    pub(super) remote: BTreeMap<NodeId, Vec<(PinnedInput, InputSelection)>>,
    asked: Vec<PinnedInput>,
    pub(super) captured: Vec<PrecapturedInput>,
    /// The storage rules of the output bucket.
    output_rules: Vec<PlacementPolicyRef>,
    /// The split of the output bucket, and the other nodes that keep a part of the output folder.
    split: Option<DistributionBinding>,
    holders: BTreeSet<NodeId>,
    /// Another node keeps a part of the output folder.
    far: bool,
    task_bucket: Option<String>,
    /// The storage rules of the files the run gets, and of the output bucket.
    storage_rules: Vec<PlacementPolicyRef>,
    ids: IdMint,
    now_ms: u64,
    step: AdmitStep,
}

type AdmitNext = Result<Next<AdmittedRun>, CatalogError>;

impl StartRunOperation {
    pub fn new(auth: &AuthContext, node: (NodeId, RealmId), request: RunRequest) -> Self {
        let mut pending = request.inputs.clone();
        // A pin replaces the address of its input, which the run then never reads. Inputs that do
        // not fit the values are refused once the start is checked.
        let (values, inputs) = (request.values.to_string(), &request.inputs_json);
        let merged = merge_run_inputs(node.0, &values, inputs.as_deref());
        let mut refs = Vec::new();
        let named = merged.as_ref().unwrap_or(&request.values);
        let bad_address = value_refs(named, &mut refs).err();
        refs.retain(|(bucket, key, version, holder)| {
            let holder = holder.unwrap_or(node.0);
            !pending.iter().any(|pin| {
                let pinned = (&pin.bucket, &pin.key, Some(pin.version_id));
                pinned == (bucket, key, *version) && pin.source_node_id.unwrap_or(node.0) == holder
            })
        });
        let mut value_heads = Vec::new();
        let mut value_dirs = Vec::new();
        for (bucket, key, version, source_node_id) in refs.clone() {
            if version.is_none() && source_node_id.is_none_or(|n| n == node.0) {
                if key.is_empty() || key.ends_with('/') {
                    if !value_dirs.iter().any(|(b, k)| b == &bucket && k == &key) {
                        value_dirs.push((bucket.clone(), key.clone()));
                    }
                } else if !value_heads.iter().any(|(b, k)| b == &bucket && k == &key) {
                    value_heads.push((bucket.clone(), key.clone()));
                }
            }
            pending.push(PinnedInput {
                name: String::new(),
                bucket,
                key,
                version_id: version.unwrap_or_else(Ulid::nil),
                source_node_id,
            });
        }
        let resolved_values = request.values.clone();
        Self {
            auth: auth.clone(),
            token: None,
            tool: None,
            node,
            disabled_features: BTreeSet::new(),
            pending,
            refs,
            parts: Vec::new(),
            part_rules: Vec::new(),
            protected: false,
            value_heads,
            value_dirs,
            value_versions: BTreeMap::new(),
            retained_pins: Vec::new(),
            directory_pins: Vec::new(),
            directory_roots: Vec::new(),
            dir_limit: MAX_DIR_PINS,
            resolved_values,
            request,
            lineage: Lineage::default(),
            limits: None,
            automation: None,
            applet: None,
            bad_address,
            remote: BTreeMap::new(),
            asked: Vec::new(),
            captured: Vec::new(),
            output_rules: Vec::new(),
            split: None,
            holders: BTreeSet::new(),
            far: false,
            task_bucket: None,
            storage_rules: Vec::new(),
            ids: IdMint::default(),
            now_ms: 0,
            step: AdmitStep::Group,
        }
    }

    /// Supplies the caller's bearer token for resolving remote pinned inputs at admission.
    pub fn with_token(mut self, token: Option<AuthToken>) -> Self {
        self.token = token;
        self
    }

    /// Judges input, folder and output bucket policies for `tool` in addition to `rest`.
    pub fn for_tool(mut self, tool: Option<String>) -> Self {
        self.tool = tool;
        self
    }

    pub fn with_disabled_features(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled_features = disabled;
        self
    }

    /// Carries versioned directory entries and admitted directory roots from an earlier run in
    /// the lineage, rechecking access and exact-version existence for any entries held here.
    pub fn with_directories(mut self, pins: Vec<DirectoryPin>, roots: Vec<DirectoryRoot>) -> Self {
        for pin in &pins {
            if pin.source_node_id.is_none() {
                self.pending.push(PinnedInput {
                    name: String::new(),
                    bucket: pin.bucket.clone(),
                    key: pin.key.clone(),
                    version_id: pin.version_id,
                    source_node_id: None,
                });
                self.retained_pins
                    .push((pin.bucket.clone(), pin.key.clone(), pin.version_id));
            }
        }
        for root in &roots {
            // An input of the request that names the folder is asked as it is spelled there.
            let folder = root.prefix.trim_end_matches('/');
            let named = self.pending.iter().any(|input| {
                input.source_node_id.is_none_or(|node| node == self.node.0)
                    && input.bucket == root.bucket
                    && input.key.trim_end_matches('/') == folder
            });
            let asked = named && root.version_id.is_none();
            if root.source_node_id.is_none() && !asked {
                self.pending.push(PinnedInput {
                    name: String::new(),
                    bucket: root.bucket.clone(),
                    key: root.prefix.clone(),
                    version_id: root.version_id.unwrap_or_else(Ulid::nil),
                    source_node_id: None,
                });
                if let Some(version_id) = root.version_id {
                    self.retained_pins
                        .push((root.bucket.clone(), root.prefix.clone(), version_id));
                }
            }
        }
        self.directory_pins = pins;
        self.directory_roots = roots;
        self
    }

    #[cfg(test)]
    pub(super) fn with_dir_limit(mut self, limit: usize) -> Self {
        self.dir_limit = limit;
        self
    }

    /// Reuses remote inputs already captured and granted for an earlier run in the lineage.
    pub fn with_captured(mut self, captured: Vec<PrecapturedInput>) -> Self {
        self.captured = captured;
        self
    }

    /// Starts the run in an existing lineage, as a resume or a repeat does.
    pub fn in_lineage(mut self, lineage: Lineage) -> Self {
        self.lineage = lineage;
        self
    }

    /// Bounds compute resources and concurrent active runs for this run.
    pub fn with_limits(mut self, limits: RunLimits) -> Self {
        self.limits = (!limits.is_empty()).then_some(limits);
        self
    }

    /// Marks this run as started by an automation firing and stage.
    pub fn with_automation(mut self, origin: AutomationOrigin) -> Self {
        self.automation = Some(origin);
        self
    }

    /// Marks this run as started directly through an applet.
    pub fn with_applet(mut self, origin: AppletOrigin) -> Self {
        self.applet = Some(origin);
        self
    }
}

impl Operation for StartRunOperation {
    type Output = AdmittedRun;
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> AdmitNext {
        if !self.request.values.is_object() {
            return Err(CatalogError::Invalid("values must be a JSON object".into()));
        }
        if let Some(error) = self.bad_address.take() {
            return Err(CatalogError::Invalid(error));
        }
        let (values, inputs) = (self.request.values.to_string(), &self.request.inputs_json);
        merge_run_inputs(self.node.0, &values, inputs.as_deref())?;
        if let Some(limits) = self.limits {
            if limits.active_cap == Some(0) {
                return Err(CatalogError::Capacity(
                    "active workflow run limit reached".into(),
                ));
            }
            if limits.cpu_cores == Some(0)
                || limits.ram_bytes == Some(0)
                || limits.walltime_ms == Some(0)
            {
                return Err(CatalogError::Invalid(
                    "run compute limits must be greater than zero".into(),
                ));
            }
        }
        let Some(output) = &self.request.output else {
            return Err(CatalogError::Invalid(
                "a run needs an output bucket: its task files are kept below the output prefix"
                    .into(),
            ));
        };
        if output.node_id.is_some_and(|node| node != self.node.0) {
            return Err(CatalogError::Invalid(
                "output node must be the local node".into(),
            ));
        }
        if !self.request.secrets.is_empty() {
            if self.auth.path_restrictions.is_some() {
                return Err(CatalogError::Forbidden);
            }
            for (name, binding) in &self.request.secrets {
                if !valid_vault_env(name) {
                    return Err(CatalogError::Invalid(format!(
                        "secret name `{name}` is not an allowed environment variable name"
                    )));
                }
                if let Some(field) = &binding.field {
                    let valid = !field.is_empty()
                        && field.len() <= 32
                        && field
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
                    if !valid {
                        return Err(CatalogError::Invalid(format!(
                            "secret `{name}` names an invalid field `{field}`"
                        )));
                    }
                }
            }
        }
        self.pending.reverse();
        self.step = AdmitStep::Group;
        let check = GroupAccessOperation::new(&self.auth, [self.request.group_id]);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> AdmitNext {
        match std::mem::replace(&mut self.step, AdmitStep::Record) {
            AdmitStep::Group => self.check_group(result),
            AdmitStep::Feature => {
                feature_answer(result)?;
                self.read_version()
            }
            AdmitStep::Version => {
                let view = result.child::<VersionView, CatalogError>()??;
                self.after_version(view)
            }
            AdmitStep::Key(view) => self.find_key(view, result),
            AdmitStep::Existing { view, digest } => self.repeat_key(view, digest, result),
            AdmitStep::Inputs(view, input) => {
                let info = require_bucket(result, "a pinned input's bucket does not exist")?;
                if info.distribution.is_some() && !self.parts.contains(&input) {
                    self.parts.push(input);
                }
                self.next_input(*view)
            }
            AdmitStep::Parts { view, asked, scan } => self.parts_found(view, asked, scan, result),
            AdmitStep::Head { view, bucket, key } => self.pin_head(view, bucket, key, result),
            AdmitStep::DirVersion {
                view,
                bucket,
                key,
                version_id,
            } => self.check_retained(view, bucket, key, version_id, result),
            AdmitStep::DirBucket { view, bucket, key } => self.open_dir(view, bucket, key, result),
            AdmitStep::DirWhole {
                view,
                mut scan,
                member,
            } => {
                // A name without `/` at its end may be a file of another node.
                let name = match scan.folder {
                    true => scan.prefix.as_str(),
                    false => scan.prefix.trim_end_matches('/'),
                };
                let split = result.child::<DistributionView, GuardError>()?;
                let led = split
                    .as_ref()
                    .is_ok_and(|view| leads_folder(view, member, name));
                let route = split.and_then(|split| known_part(&split, member, name, (true, true)));
                scan.copied = !led && matches!(route, Ok(ReadRoute::Local { catching_up: false }));
                let spread = scan.copied || matches!(route, Ok(ReadRoute::Holder { .. }));
                if !spread || !self.reads_parts() {
                    whole_folder(route, &format!("{}/{name}", scan.bucket))?;
                    // This node lists the folder alone, like one of its own bucket.
                    scan.info.distribution = None;
                }
                self.list_dir(*view, *scan)
            }
            AdmitStep::DirList { view, scan } => self.queue_listed(view, *scan, result),
            AdmitStep::DirAuth { view, scan } => self.check_entry(view, *scan, result),
            AdmitStep::Owner(view) => {
                self.output_rules = require_owner(result)?.placement_policies;
                self.next_input(*view)
            }
            AdmitStep::Output(view) => {
                self.split = require_bucket(result, MISSING_OUTPUT)?.distribution;
                self.check_table(*view)
            }
            AdmitStep::OutputWhole(view) => {
                let whole = result.child::<bool, GuardError>()?;
                if !whole.map_err(|error| CatalogError::Unavailable(error.to_string()))? {
                    return Err(CatalogError::Invalid(FAR_OUTPUT.into()));
                }
                self.next_part(*view)
            }
            AdmitStep::OutputParts(view) => self.find_holders(*view, result),
            AdmitStep::OutputRight(view) => {
                require_bucket(result, MISSING_OUTPUT)?;
                self.next_holder(*view)
            }
            AdmitStep::Table { view, bucket } => {
                refuse_table(result, bucket)?;
                self.encryption(*view)
            }
            AdmitStep::Encryption(view) => {
                self.protected = self.protection(result)?;
                self.check_ranges(*view)
            }
            AdmitStep::Config { view, protected } => self.check_node(view, protected, result),
            AdmitStep::Remote {
                view,
                protected,
                local_only,
            } => self.capture_remote(view, protected, local_only, result),
            AdmitStep::Rules {
                view,
                protected,
                local_only,
            } => {
                self.storage_rules = rules_answer(result)?;
                self.make_area(*view, protected, local_only)
            }
            AdmitStep::Area(view, bucket) => {
                if !area_created(result)? {
                    return self.ask_area(view, bucket);
                }
                let scope = (self.request.group_id, self.node.0);
                let writer = Some(OutputWriter::submitter(self.auth.clone()));
                let access = OutputAccessOperation::new(writer, scope, &bucket);
                self.step = AdmitStep::AreaRight(view, bucket);
                Ok(Next::Call(IoCall::child(access)))
            }
            AdmitStep::AreaRight(view, bucket) => {
                match area_allowed(result, &bucket) {
                    Ok(()) => self.task_bucket = Some(bucket),
                    // An own folder can keep the task files too, and the tasks then stay here.
                    Err(CatalogError::Refused(_)) if !self.far => {}
                    Err(error) => return Err(error),
                }
                // Neither a protected run nor one on a device asks for this bucket.
                self.record(*view, false, false)
            }
            AdmitStep::Record => {
                let admitted = result.child::<AdmittedRun, CatalogError>()??;
                match admitted.created {
                    true => self.submit(admitted.record),
                    false => self.replayed(admitted.record),
                }
            }
            AdmitStep::Reconcile => self.reconciled(result),
            AdmitStep::Replayed => {
                let record = super::run_answer(result)?.ok_or_else(gone)?;
                Ok(Next::Done(AdmittedRun {
                    record,
                    created: false,
                }))
            }
            AdmitStep::Submit(record) => self.attach_job(record, result),
            AdmitStep::Job(_) => {
                let record = changed(result)?;
                Ok(Next::Done(AdmittedRun {
                    record,
                    created: true,
                }))
            }
            AdmitStep::Failed(error) => {
                changed(result)?;
                Err(error)
            }
            AdmitStep::Rollback(error) => {
                result.child::<bool, IoError>()??;
                Err(error)
            }
        }
    }

    fn expected_error(error: &CatalogError) -> bool {
        matches!(
            error,
            CatalogError::NotFound
                | CatalogError::Forbidden
                | CatalogError::Refused(_)
                | CatalogError::FeatureOff(..)
                | CatalogError::Invalid(_)
                | CatalogError::Unsupported(_)
                | CatalogError::Conflict(_)
                | CatalogError::Capacity(_)
                | CatalogError::TableBucket(_)
                | CatalogError::StorageRules(_)
        )
    }
}

impl StartRunOperation {
    fn key_row(&self, key: &str) -> Key {
        run_key_row(self.request.group_id, self.auth.user_id, key)
    }

    /// Needs WRITE on the group: READ alone is forbidden and no access hides the group. Then
    /// checks that the group may use workflows.
    fn check_group(&mut self, result: IoResult) -> AdmitNext {
        let access = access_answer(result)?;
        let access = access
            .get(&self.request.group_id)
            .copied()
            .unwrap_or_default();
        match (access.read, access.write) {
            (_, true) => {}
            (true, false) => return Err(CatalogError::Forbidden),
            (false, false) => return Err(CatalogError::NotFound),
        }
        self.step = AdmitStep::Feature;
        Ok(Next::Call(feature_call(
            self.node.1,
            self.request.group_id,
            &self.disabled_features,
        )))
    }

    /// Reads the requested workflow version as the caller may see it.
    fn read_version(&mut self) -> AdmitNext {
        self.step = AdmitStep::Version;
        let read =
            GetVersionOperation::new(&self.auth, self.request.workflow_id, self.request.version);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn after_version(&mut self, view: VersionView) -> AdmitNext {
        let Some(key) = self.request.idempotency_key.clone() else {
            return self.check_owner(view);
        };
        self.step = AdmitStep::Key(Box::new(view));
        let row = self.key_row(&key);
        Ok(Next::Call(IoCall::Read(vec![(
            RUN_IDEMPOTENCY_KEYSPACE,
            row,
        )])))
    }

    /// Reads the run a stored idempotency key started; an unknown key admits a new run.
    fn find_key(&mut self, view: Box<VersionView>, result: IoResult) -> AdmitNext {
        let Some(value) = result.value()? else {
            return self.check_owner(*view);
        };
        let known = RunKeyRecord::from_bytes(&value)?;
        self.step = AdmitStep::Existing {
            view,
            digest: known.request_digest,
        };
        Ok(Next::Call(IoCall::Read(vec![(
            WORKFLOW_RUN_KEYSPACE,
            run_key(known.run_id),
        )])))
    }

    /// Answers a repeated key with its run when the request matches; a key whose run is gone
    /// admits a new run.
    fn repeat_key(
        &mut self,
        view: Box<VersionView>,
        digest: [u8; 32],
        result: IoResult,
    ) -> AdmitNext {
        match super::run_answer(result)? {
            Some(record) if digest == self.request.digest() => self.replayed(record),
            Some(_) => Err(CatalogError::Conflict(
                "the idempotency key started another run with other values".into(),
            )),
            None => self.check_owner(*view),
        }
    }

    /// Answers a replayed run. A run interrupted before its job was attached first finds that job
    /// by its key or queues it once, so a replay never returns a run that nothing drives.
    fn replayed(&mut self, record: WorkflowRunRecord) -> AdmitNext {
        if record.parent_job_id.is_some() || record.state.is_terminal() {
            return Ok(Next::Done(AdmittedRun {
                record,
                created: false,
            }));
        }
        let reconcile = ReconcileRunOperation::new(record.run_id, self.node, false, None).keeping();
        self.step = AdmitStep::Reconcile;
        Ok(Next::Call(IoCall::child(reconcile)))
    }

    /// Reads the reconciled run again; a full active job limit keeps the run and its key.
    fn reconciled(&mut self, result: IoResult) -> AdmitNext {
        match result.child::<ReconciledRun, CatalogError>()?? {
            ReconciledRun::Ready { run_id, .. } => {
                self.step = AdmitStep::Replayed;
                Ok(Next::Call(super::read_run(run_id)))
            }
            ReconciledRun::Capacity => Err(CatalogError::Capacity(
                "active job limit reached; the run is kept for a later retry".into(),
            )),
            ReconciledRun::Missing(_) | ReconciledRun::Deferred => Err(gone()),
        }
    }

    /// The run's group must own the output bucket before any input is read, also one naming the
    /// same bucket, so another group's bucket answers as a missing one.
    fn check_owner(&mut self, view: VersionView) -> AdmitNext {
        let Some(output) = self.request.output.clone() else {
            return self.next_input(view);
        };
        let scope = (self.request.group_id, self.node.0);
        let owner = OutputAccessOperation::new(None, scope, &output.bucket);
        self.step = AdmitStep::Owner(Box::new(view));
        Ok(Next::Call(IoCall::child(owner)))
    }

    /// Checks READ on the next pinned input this node holds; inputs of other nodes are read
    /// there when a task stages them, as the unrestricted creator, so a restricted caller may
    /// name only inputs of this node.
    fn next_input(&mut self, view: VersionView) -> AdmitNext {
        let local = self.node.0;
        let restricted = self.auth.path_restrictions.is_some();
        while let Some(input) = self.pending.pop() {
            if input.source_node_id.is_some_and(|node| node != local) {
                if restricted {
                    return Err(CatalogError::Forbidden);
                }
                continue;
            }
            let access = ObjectAccessOperation::new(
                &self.auth,
                local,
                (&input.bucket, &input.key),
                Permission::READ,
            )
            .for_tool(self.tool.clone())
            .at_version(input.version_id);
            self.step = AdmitStep::Inputs(Box::new(view), input);
            return Ok(Next::Call(IoCall::child(access)));
        }
        self.check_output(view)
    }

    /// Whether the run reads files in the parts of other nodes, as its record will say.
    fn reads_parts(&self) -> bool {
        let limited = self.auth.path_restrictions.is_some() || self.applet.is_some();
        !limited && self.automation.is_none() && !self.protected
    }

    /// Asks for the named files, and for each file that an earlier run captured. This comes once it
    /// is known whether the run is protected.
    fn next_part(&mut self, view: VersionView) -> AdmitNext {
        let mut asked = std::mem::take(&mut self.parts);
        asked.retain(|input| {
            let folder = input.key.is_empty() || input.key.ends_with('/');
            !input.version_id.is_nil() || !(folder || self.is_retained(&input.bucket, &input.key))
        });
        match asked.is_empty() || !self.reads_parts() {
            true => self.next_head(view),
            false => self.ask_parts(Box::new(view), asked, None),
        }
    }

    /// Asks the nodes that coordinate these files for their exact versions and rules.
    fn ask_parts(
        &mut self,
        view: Box<VersionView>,
        asked: Vec<PinnedInput>,
        scan: Option<Box<DirScan>>,
    ) -> AdmitNext {
        let ask = |input: &PinnedInput| {
            let target = Target {
                bucket: input.bucket.clone(),
                key: input.key.clone(),
                version: (!input.version_id.is_nil()).then_some(input.version_id),
                owned: false,
                node: None,
            };
            let find = FindPartOperation::new(self.auth.clone(), self.node.0, target).described();
            Effect::SubOperation(boxed_suboperation(find, |found| {
                Event::Child(ChildOutcome::new(found))
            }))
        };
        let group = EffectGroup {
            members: asked.iter().map(ask).collect(),
            limit: ASKED_AT_ONCE,
            form: GroupForm::All { deadline: None },
        };
        self.step = AdmitStep::Parts { view, asked, scan };
        Ok(Next::Call(IoCall::Group(group)))
    }

    /// Keeps the version and rules of each file; with `scan` they are listed files of a folder.
    fn parts_found(
        &mut self,
        view: Box<VersionView>,
        asked: Vec<PinnedInput>,
        scan: Option<Box<DirScan>>,
        result: IoResult,
    ) -> AdmitNext {
        let IoResult::Group(GroupEvent::Finished { results }) = result else {
            return Err(IoError::Unfinished.into());
        };
        for (input, found) in asked.into_iter().zip(results) {
            let name = (input.bucket, input.key);
            let answer = found.child_outcome::<PartAnswer, CatalogError>();
            match answer.ok_or(IoError::Unfinished)?? {
                PartAnswer::Here | PartAnswer::There(..) if scan.is_none() => continue,
                PartAnswer::Here | PartAnswer::There(..) => {
                    return Err(CatalogError::Unavailable(format!(
                        "{}/{} is moving, or its node does not answer. Try again later.",
                        name.0, name.1
                    )));
                }
                // The name may still be one of a folder; a listed file is deleted by now.
                PartAnswer::Missing if scan.is_none() => self.value_dirs.push(name.clone()),
                PartAnswer::Missing => {}
                PartAnswer::Described(file) => {
                    let carrier = format!("the file {}", address_of(&name.0, &name.1, None));
                    self.part_rules.push((carrier, file.policies));
                    if scan.is_some() {
                        self.capture_entry(&name.0, name.1, file.version_id)?;
                        continue;
                    }
                    self.retained_pins.retain(|pin| pin.2 != file.version_id);
                    if input.version_id.is_nil() {
                        self.value_versions.insert(name.clone(), file.version_id);
                    }
                }
                PartAnswer::Ruled(error) => return Err(error),
                PartAnswer::Refused(ContractError::Internal { message }) => {
                    return Err(CatalogError::Unavailable(message));
                }
                // The same text for each reason, so it does not tell whether the file is there.
                PartAnswer::Refused(ContractError::Denied { message }) => {
                    return Err(CatalogError::Refused(format!(
                        "{}/{}: {message}",
                        name.0, name.1
                    )));
                }
                PartAnswer::Refused(_) => return Err(CatalogError::Forbidden),
            }
            self.value_heads.retain(|head| *head != name);
        }
        match scan {
            Some(scan) => self.next_dir_auth(*view, *scan),
            None => self.next_head(*view),
        }
    }

    /// Resolves head versions of local unversioned file parameters so cross-node resumes keep
    /// exact object identities.
    fn next_head(&mut self, view: VersionView) -> AdmitNext {
        while let Some((bucket, key)) = self.value_heads.pop() {
            if self.is_retained(&bucket, &key) {
                continue;
            }
            let head = HeadObjectOperation::new(HeadObjectInput {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: None,
            });
            self.step = AdmitStep::Head {
                view: Box::new(view),
                bucket,
                key,
            };
            return Ok(Next::Call(IoCall::child(head)));
        }
        if !self.value_versions.is_empty() {
            pin_versions(&mut self.resolved_values, self.node.0, &self.value_versions);
        }
        self.next_retained(view)
    }

    /// Records the head version of a file parameter; a missing object may name a directory.
    fn pin_head(
        &mut self,
        view: Box<VersionView>,
        bucket: String,
        key: String,
        result: IoResult,
    ) -> AdmitNext {
        match result.child::<HeadObjectResult, HeadObjectError>()? {
            Ok(head) => {
                if let Some(version) = head.resolved_version_id.or(head.version_id) {
                    self.value_versions.insert((bucket, key), version);
                }
            }
            Err(
                HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker,
            ) => {
                if !self
                    .value_dirs
                    .iter()
                    .any(|(b, k)| b == &bucket && k == &key)
                {
                    self.value_dirs.push((bucket, key));
                }
            }
            Err(error) => return Err(CatalogError::Storage(error.to_string())),
        }
        self.next_head(*view)
    }

    /// Verifies each retained local directory pin still exists at its exact version.
    fn next_retained(&mut self, view: VersionView) -> AdmitNext {
        if let Some((bucket, key, version_id)) = self.retained_pins.pop() {
            let head = HeadObjectOperation::new(HeadObjectInput {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: Some(version_id),
            });
            self.step = AdmitStep::DirVersion {
                view: Box::new(view),
                bucket,
                key,
                version_id,
            };
            return Ok(Next::Call(IoCall::child(head)));
        }
        self.next_dir(view)
    }

    /// Refuses the run when a retained directory pin no longer exists at its version.
    fn check_retained(
        &mut self,
        view: Box<VersionView>,
        bucket: String,
        key: String,
        version_id: Ulid,
        result: IoResult,
    ) -> AdmitNext {
        match result.child::<HeadObjectResult, HeadObjectError>()? {
            Ok(_) => self.next_retained(*view),
            Err(
                HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker,
            ) => Err(CatalogError::Invalid(format!(
                "pinned directory object {bucket}/{key} version {version_id} is unavailable"
            ))),
            Err(error) => Err(CatalogError::Storage(error.to_string())),
        }
    }

    /// Captures authorized versioned file entries below each local directory-valued parameter.
    fn next_dir(&mut self, view: VersionView) -> AdmitNext {
        while let Some((bucket, key)) = self.value_dirs.pop() {
            let prefix = match key.is_empty() || key.ends_with('/') {
                true => key.clone(),
                false => format!("{key}/"),
            };
            if self.is_retained(&bucket, &prefix) {
                continue;
            }
            // The tool was asked for the path as it was named, and is for each entry below.
            let access = ObjectAccessOperation::new(
                &self.auth,
                self.node.0,
                (&bucket, key.trim_end_matches('/')),
                Permission::READ,
            );
            self.step = AdmitStep::DirBucket {
                view: Box::new(view),
                bucket,
                key,
            };
            return Ok(Next::Call(IoCall::child(access)));
        }
        let protected = self.protected;
        self.read_config(Box::new(view), protected)
    }

    /// Whether a resumed or repeated run holds the address, or a folder it lies in, as the earlier
    /// run saw it. What was missing there then stays missing.
    fn is_retained(&self, bucket: &str, key: &str) -> bool {
        let keep = self.lineage.resumes.is_some() || self.lineage.repeats.is_some();
        keep && self.directory_roots.iter().any(|root| {
            root.source_node_id.is_none()
                && root.bucket == bucket
                && (key.starts_with(&root.prefix) || root.prefix.strip_suffix('/') == Some(key))
        })
    }

    /// Checks that the caller may write the output below its prefix.
    fn check_output(&mut self, view: VersionView) -> AdmitNext {
        let Some(output) = self.request.output.clone() else {
            return self.encryption(view);
        };
        let access = ObjectAccessOperation::new(
            &self.auth,
            self.node.0,
            (&output.bucket, output.prefix.trim_end_matches('/')),
            Permission::WRITE,
        )
        .for_tool(self.tool.clone());
        self.step = AdmitStep::Output(Box::new(view));
        Ok(Next::Call(IoCall::child(access)))
    }

    /// Finds the nodes that take the writes below the output of a distributed bucket. A run that asks
    /// no other node needs this one for all of them.
    fn check_ranges(&mut self, view: VersionView) -> AdmitNext {
        let output = self.request.output.as_ref();
        let Some((binding, output)) = self.split.as_ref().zip(output) else {
            return self.next_part(view);
        };
        if self.reads_parts() {
            let ask = IoCall::child(bound_view(binding));
            self.step = AdmitStep::OutputParts(Box::new(view));
            return Ok(Next::Call(ask));
        }
        let ask = match output.prefix.trim_end_matches('/') {
            "" => lists_interval(binding, "", None),
            // `0` is the character after `/`, so the bounds hold every key of the folder.
            base => lists_interval(binding, &format!("{base}/"), Some(&format!("{base}0"))),
        };
        self.step = AdmitStep::OutputWhole(Box::new(view));
        Ok(Next::Call(IoCall::child(ask)))
    }

    /// Keeps the other nodes with a part of the output folder, once the split bucket takes writes.
    fn find_holders(&mut self, view: VersionView, result: IoResult) -> AdmitNext {
        let split = result.child::<DistributionView, GuardError>()?;
        let split = split.map_err(|error| CatalogError::Unavailable(error.to_string()))?;
        let output = self.request.output.as_ref();
        let (binding, output) = (self.split.as_ref().zip(output)).ok_or(IoError::Unfinished)?;
        let folder = match output.prefix.trim_end_matches('/') {
            "" => String::new(),
            base => format!("{base}/"),
        };
        let snapshot = split.snapshot();
        let route = snapshot.write_route(binding.member_id, &folder);
        route.map_err(|error| CatalogError::Unavailable(error.to_string()))?;
        let ranges = snapshot.listed_ranges(&folder).into_iter();
        let nodes = ranges.filter_map(|range| snapshot.member(range.coordinator));
        self.holders = nodes.map(|member| member.node_id).collect();
        self.holders.remove(&self.node.0);
        self.far = !self.holders.is_empty();
        self.next_holder(view)
    }

    /// Checks WRITE on the output folder at the next of these nodes, by the rights known here.
    fn next_holder(&mut self, view: VersionView) -> AdmitNext {
        let next = self.holders.pop_first().zip(self.request.output.as_ref());
        let Some((node, output)) = next else {
            return self.next_part(view);
        };
        let folder = (&*output.bucket, output.prefix.trim_end_matches('/'));
        let access = ObjectAccessOperation::new(&self.auth, node, folder, Permission::WRITE)
            .for_tool(self.tool.clone());
        self.step = AdmitStep::OutputRight(Box::new(view));
        Ok(Next::Call(IoCall::child(access)))
    }

    /// Makes sure of the bucket for the task files of a run with a split output bucket, into which a
    /// task on another node cannot write. Limited and protected runs keep their files in the output.
    fn make_area(&mut self, view: VersionView, protected: bool, local_only: bool) -> AdmitNext {
        let limited = self.auth.path_restrictions.is_some();
        if self.split.is_none() || limited || protected || local_only {
            return self.record(view, protected, local_only);
        }
        let bucket = run_area_bucket(self.request.group_id, self.node.0);
        self.ask_area(Box::new(view), bucket)
    }

    fn ask_area(&mut self, view: Box<VersionView>, bucket: String) -> AdmitNext {
        let (group_id, user_id) = (self.request.group_id, self.auth.user_id);
        let create = create_area(&bucket, group_id, user_id, self.now_ms);
        self.step = AdmitStep::Area(view, bucket);
        Ok(Next::Call(create))
    }

    /// Reads whether the output bucket is a table bucket, only once the caller may write the
    /// output, so the answer never tells another caller what the bucket is.
    fn check_table(&mut self, view: VersionView) -> AdmitNext {
        let Some(output) = self.request.output.clone() else {
            return self.encryption(view);
        };
        let read = ReadTableOperation::new(output.bucket.clone());
        let view = Box::new(view);
        self.step = AdmitStep::Table {
            view,
            bucket: output.bucket,
        };
        Ok(Next::Call(IoCall::child(read)))
    }

    /// Records a directory parameter the caller may read as a root and lists its entries; a
    /// bucket that is missing or that the caller may not read is skipped.
    fn open_dir(
        &mut self,
        view: Box<VersionView>,
        bucket: String,
        key: String,
        result: IoResult,
    ) -> AdmitNext {
        let info = match super::data::bucket_answer(result) {
            Ok(info) => info,
            Err(CatalogError::NotFound | CatalogError::Forbidden) => return self.next_dir(*view),
            Err(error) => return Err(error),
        };
        let folder = key.is_empty() || key.ends_with('/');
        let prefix = match folder {
            true => key,
            false => format!("{key}/"),
        };
        if !self.directory_roots.iter().any(|root| {
            root.source_node_id.is_none() && root.bucket == bucket && root.prefix == prefix
        }) {
            self.directory_roots.push(DirectoryRoot {
                bucket: bucket.clone(),
                prefix: prefix.clone(),
                version_id: None,
                source_node_id: None,
            });
        }
        let scan = Box::new(DirScan {
            bucket,
            info,
            prefix,
            folder,
            pending: VecDeque::new(),
            checking: None,
            asked: Vec::new(),
            next_cursor: None,
            copied: false,
        });
        let Some(binding) = &scan.info.distribution else {
            return self.list_dir(*view, *scan);
        };
        let (ask, member) = (bound_view(binding), binding.member_id);
        self.step = AdmitStep::DirWhole { view, scan, member };
        Ok(Next::Call(IoCall::child(ask)))
    }

    fn list_dir(&mut self, view: VersionView, mut scan: DirScan) -> AdmitNext {
        let request = ListRequest {
            bucket: scan.bucket.clone(),
            prefix: Some(scan.prefix.clone()),
            delimiter: None,
            cursor: scan.next_cursor.take(),
            limit: DIR_LIST_PAGE,
            partial: false,
        };
        let list = ListFolderOperation::new(&self.auth, self.node, &scan.info, request)
            .with_copy(scan.copied);
        self.step = AdmitStep::DirList {
            view: Box::new(view),
            scan: Box::new(scan),
        };
        Ok(Next::Call(IoCall::child(list)))
    }

    /// Queues a listed page of directory entries for access checks.
    fn queue_listed(
        &mut self,
        view: Box<VersionView>,
        mut scan: DirScan,
        result: IoResult,
    ) -> AdmitNext {
        let listed = result.child::<ObjectPage<RangeEntry>, CatalogError>()??;
        scan.folder |= !listed.objects.is_empty();
        for object in listed.objects {
            // Another node lists a name without its version, which then stays nil here.
            let version_id = object.version_id.parse().unwrap_or_default();
            scan.pending.push_back((object.key, version_id));
        }
        scan.next_cursor = listed.next_cursor;
        if !scan.folder && scan.next_cursor.is_none() {
            // Nothing lies at the address, as with a file pattern or a wrong name.
            self.directory_roots.retain(|root| {
                root.source_node_id.is_some()
                    || root.bucket != scan.bucket
                    || root.prefix != scan.prefix
            });
        }
        self.next_dir_auth(*view, scan)
    }

    fn next_dir_auth(&mut self, view: VersionView, mut scan: DirScan) -> AdmitNext {
        if let Some((key, version_id)) = scan.pending.pop_front() {
            let (local, read) = (self.node.0, Permission::READ);
            let call = if self.tool.is_some() {
                let object = (scan.bucket.as_str(), key.as_str());
                let access = ObjectAccessOperation::new(&self.auth, local, object, read)
                    .for_tool(self.tool.clone())
                    .at_version(version_id);
                IoCall::child(access)
            } else {
                let (realm, group) = (self.auth.realm_id, scan.info.group_id);
                let path = object_permission_path(realm, group, local, &scan.bucket, &key);
                let extras = PolicyRequestExtras::rest();
                IoCall::child(AuthorizeOperation::new(
                    realm, &self.auth, &path, &read, extras,
                ))
            };
            scan.checking = Some((key, version_id));
            self.step = AdmitStep::DirAuth {
                view: Box::new(view),
                scan: Box::new(scan),
            };
            return Ok(Next::Call(call));
        }
        if !scan.asked.is_empty() {
            let asked = std::mem::take(&mut scan.asked);
            return self.ask_parts(Box::new(view), asked, Some(Box::new(scan)));
        }
        if scan.next_cursor.is_some() {
            return self.list_dir(view, scan);
        }
        self.next_dir(view)
    }

    /// Captures the checked directory entry when the caller may read it; a denied entry is
    /// skipped.
    fn check_entry(
        &mut self,
        view: Box<VersionView>,
        mut scan: DirScan,
        result: IoResult,
    ) -> AdmitNext {
        let checking = scan.checking.take();
        let allowed = match self.tool.is_some() {
            true => super::data::bucket_answer(result).map(drop),
            false => result
                .child::<(), AuthorizeError>()?
                .map_err(|error| match error {
                    AuthorizeError::PermissionDenied
                    | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. }) => {
                        CatalogError::Forbidden
                    }
                    error => CatalogError::Storage(error.to_string()),
                }),
        };
        match allowed {
            Ok(()) => match checking {
                Some((key, version_id)) if version_id.is_nil() => scan.asked.push(PinnedInput {
                    name: String::new(),
                    bucket: scan.bucket.clone(),
                    key,
                    version_id,
                    source_node_id: None,
                }),
                Some((key, version_id)) => self.capture_entry(&scan.bucket, key, version_id)?,
                None => {}
            },
            Err(CatalogError::Forbidden | CatalogError::NotFound) => {}
            Err(error) => return Err(error),
        }
        self.next_dir_auth(*view, scan)
    }

    /// Captures a readable entry: a nested directory as a versioned root, a file as a pin, each
    /// within the capture limit.
    fn capture_entry(
        &mut self,
        bucket: &str,
        key: String,
        version_id: Ulid,
    ) -> Result<(), CatalogError> {
        if key.ends_with('/') {
            if let Some(existing) = self.directory_roots.iter_mut().find(|root| {
                root.source_node_id.is_none() && root.bucket == bucket && root.prefix == key
            }) {
                existing.version_id = Some(version_id);
                return Ok(());
            }
            if self.directory_roots.len() >= self.dir_limit {
                return Err(CatalogError::Invalid(format!(
                    "directory inputs exceed the maximum of {} captured directories",
                    self.dir_limit
                )));
            }
            self.directory_roots.push(DirectoryRoot {
                bucket: bucket.to_owned(),
                prefix: key,
                version_id: Some(version_id),
                source_node_id: None,
            });
            return Ok(());
        }
        let known = self
            .directory_pins
            .iter()
            .any(|pin| pin.source_node_id.is_none() && pin.bucket == bucket && pin.key == key);
        if known {
            return Ok(());
        }
        if self.directory_pins.len() >= self.dir_limit {
            return Err(CatalogError::Invalid(format!(
                "directory inputs exceed the maximum of {} captured files",
                self.dir_limit
            )));
        }
        self.directory_pins.push(DirectoryPin {
            bucket: bucket.to_owned(),
            key,
            version_id,
            source_node_id: None,
        });
        Ok(())
    }

    /// Reads whether local input buckets (from pins and `values`) and the output bucket encrypt.
    fn encryption(&mut self, view: VersionView) -> AdmitNext {
        let local = self.node.0;
        let mut buckets: Vec<String> = (self.request.inputs.iter())
            .filter(|input| input.source_node_id.is_none_or(|node| node == local))
            .map(|input| input.bucket.clone())
            .chain(
                (self.refs.iter())
                    .filter(|(_, _, _, node)| node.is_none_or(|n| n == local))
                    .map(|(bucket, _, _, _)| bucket.clone()),
            )
            .collect();
        buckets.sort_unstable();
        buckets.dedup();
        let output = self
            .request
            .output
            .as_ref()
            .map(|output| output.bucket.clone());
        let rows = (buckets.into_iter().chain(output))
            .map(|bucket| {
                let key = Key::from(bucket.into_bytes());
                (BUCKET_ENCRYPTION_KEYSPACE, key)
            })
            .collect();
        self.step = AdmitStep::Encryption(Box::new(view));
        Ok(Next::Call(IoCall::Read(rows)))
    }

    /// Protects a run with an encrypting input or output; an encrypting input needs an
    /// encrypting output bucket, so its results never land in plain storage.
    fn protection(&self, result: IoResult) -> Result<bool, CatalogError> {
        let mut encrypted = Vec::new();
        for row in result.values()? {
            let settings = BucketEncryption::from_row(row.as_deref())
                .map_err(|error| CatalogError::Storage(error.to_string()))?;
            encrypted.push(settings.is_encrypted());
        }
        let output = match self.request.output.is_some() {
            true => encrypted.pop().unwrap_or(false),
            false => false,
        };
        if (encrypted.contains(&true) || self.lineage.protected) && !output {
            return Err(CatalogError::Invalid(
                "a protected run requires an encrypted output bucket".into(),
            ));
        }
        Ok(self.lineage.protected || output || encrypted.contains(&true))
    }

    /// Reads the realm configuration, which says what kind of node this is.
    fn read_config(&mut self, view: Box<VersionView>, protected: bool) -> AdmitNext {
        self.step = AdmitStep::Config { view, protected };
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.node.1,
        ))))
    }

    /// Admits the run on this node: a node a user owns runs only that user's runs, locally and
    /// with node secrets only, and a realm server needs a job family shard for the run's tasks.
    /// Then captures the inputs other nodes hold.
    fn check_node(
        &mut self,
        view: Box<VersionView>,
        protected: bool,
        result: IoResult,
    ) -> AdmitNext {
        let config = result.child::<RealmConfigDocument, GetConfigError>()?;
        let cfg = config.map_err(|error| CatalogError::Storage(error.to_string()))?;
        let kind = node_kind(&cfg, self.node.0).ok_or_else(|| {
            CatalogError::Storage("this node is not in the realm configuration".into())
        })?;
        let local_only = match kind.owner() {
            Some(owner) if owner != self.auth.user_id => {
                return Err(CatalogError::Forbidden);
            }
            Some(_) => true,
            None => false,
        };
        if !local_only && lacks_family_shard(&cfg, self.node.0) {
            return Err(CatalogError::Unavailable(NO_FAMILY_SHARD.into()));
        }
        if local_only
            && self
                .request
                .secrets
                .values()
                .any(|binding| binding.scope != WorkflowSecretScope::Node)
        {
            return Err(CatalogError::Unsupported(
                "user, group, and realm vault secrets require a realm server".into(),
            ));
        }
        self.queue_remote(&cfg, local_only)?;
        self.next_remote(*view, protected, local_only)
    }

    fn record(&mut self, view: VersionView, protected: bool, local_only: bool) -> AdmitNext {
        let run_id = self.ids.mint(self.now_ms);
        let request = &self.request;
        let record = WorkflowRunRecord {
            run_id,
            realm_id: self.node.1,
            group_id: request.group_id,
            workflow_id: request.workflow_id,
            workflow_name: view.workflow.name.clone(),
            version: request.version,
            lineage: self.lineage.first.unwrap_or(run_id),
            state: RunState::Queued,
            node_id: self.node.0,
            created_by: self.auth.user_id,
            created_at_ms: self.now_ms,
            finished_at_ms: None,
            error: None,
            values_json: self.resolved_values.to_string(),
            inputs_json: request.inputs_json.clone(),
            output: request.output.clone(),
            outputs: Vec::new(),
            provenance_crate: request.provenance_crate,
            provenance_document_id: None,
            provenance_status: None,
            last_event_seq: 0,
            local_only,
            origin: None,
            parent_job_id: None,
            claim_token_digest: None,
            attempts: 0,
            steps: Vec::new(),
            resumes_run_id: self.lineage.resumes,
            repeats_run_id: self.lineage.repeats,
            cache_scope: match protected || self.auth.path_restrictions.is_some() {
                true => CacheScope::Run,
                false => self.lineage.cache_scope,
            },
            placement_site: request.placement_site.clone(),
            protected,
            started_at_ms: None,
            secrets: request.secrets.clone(),
            path_restrictions: self.auth.path_restrictions.clone(),
            captured_remote: std::mem::take(&mut self.captured),
            directory_pins: std::mem::take(&mut self.directory_pins),
            directory_roots: std::mem::take(&mut self.directory_roots),
            used_tools: self.lineage.used_tools.clone(),
            limits: self.limits,
            automation: self.automation.clone(),
            applet: self.applet.clone(),
            session: self.auth.session.as_ref().map(SessionRef::id_and_kind),
            storage_rules: std::mem::take(&mut self.storage_rules),
            task_bucket: self.task_bucket.take(),
        };
        let key = request.idempotency_key.as_ref().map(|key| {
            let row = self.key_row(key);
            (row, request.digest())
        });
        self.step = AdmitStep::Record;
        let store = RecordRunOperation::new(record, key);
        Ok(Next::Call(IoCall::retry(store, &run_id.to_bytes())))
    }

    fn next_remote(&mut self, view: VersionView, protected: bool, local_only: bool) -> AdmitNext {
        let Some((node, pairs)) = self.remote.pop_first() else {
            return self.check_rules(view, protected, local_only);
        };
        let (pins, inputs): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
        self.asked = pins;
        let scope = SubmissionScope::Unkeyed(Ulid::nil());
        let caller = ResolveCaller {
            created_by: self.auth.user_id,
            submission_id: job_request::submission_of(self.auth.user_id, &scope),
            expires_at: self.now_ms.saturating_add(RETENTION_MS) / 1000,
            disallow_encrypted: !protected,
        };
        let resolve = RemoteInputsOperation::new(node, inputs, caller, self.token.clone());
        self.step = AdmitStep::Remote {
            view: Box::new(view),
            protected,
            local_only,
        };
        Ok(Next::Call(IoCall::child(resolve)))
    }

    /// Keeps the captures a remote node granted for the asked inputs. A denial refuses the run;
    /// another failure does so unless the run resumes an earlier one.
    fn capture_remote(
        &mut self,
        view: Box<VersionView>,
        protected: bool,
        local_only: bool,
        result: IoResult,
    ) -> AdmitNext {
        type Answers = Vec<(InputSelection, CapturedInput)>;
        let answers = result.child::<Answers, SubmitJobError>()?;
        let asked = std::mem::take(&mut self.asked);
        match answers {
            Ok(answers) => {
                for (pin, (resolved, captured)) in asked.into_iter().zip(answers) {
                    let Some(node) = pin.source_node_id else {
                        continue;
                    };
                    self.captured.retain(|entry| {
                        !(entry.pin_node_id == node
                            && entry.pin_bucket == pin.bucket
                            && entry.pin_key == pin.key
                            && entry.pin_version_id == pin.version_id)
                    });
                    self.captured.push(PrecapturedInput {
                        pin_node_id: node,
                        pin_bucket: pin.bucket,
                        pin_key: pin.key,
                        pin_version_id: pin.version_id,
                        resolved,
                        captured,
                    });
                }
            }
            Err(SubmitJobError::AuthorityDenied | SubmitJobError::InputDenied(_)) => {
                return Err(CatalogError::Forbidden);
            }
            Err(SubmitJobError::InvalidWorkspace(reason)) => {
                return Err(CatalogError::Invalid(reason));
            }
            Err(_) if self.lineage.resumes.is_some() => {}
            Err(other) => return Err(CatalogError::Storage(other.to_string())),
        }
        self.next_remote(*view, protected, local_only)
    }

    /// Checks the storage rules of the files the run gets, the rules of a resumed run and those
    /// of the output bucket against this node, before anything of the run is stored.
    fn check_rules(&mut self, view: VersionView, protected: bool, local_only: bool) -> AdmitNext {
        let local = self.node.0;
        let earlier = self.lineage.storage_rules.clone();
        let mut carriers = vec![(RESUMED_FILE.to_owned(), earlier)];
        carriers.append(&mut self.part_rules);
        let mut files = Vec::new();
        for (node, file) in self.taken_files()? {
            let captured = (self.captured.iter()).find(|entry| {
                entry.pin_node_id == node
                    && entry.pin_bucket == file.bucket
                    && entry.pin_key == file.key
                    && entry.pin_version_id == file.version_id
            });
            if let Some(entry) = captured {
                let name = address_on(&file.bucket, &file.key, None, node);
                carriers.push((format!("the file {name}"), entry.captured.policies.clone()));
            } else if node == local {
                files.push(file);
            }
        }
        let output = self.request.output.as_ref();
        let name = bucket_name(output.map_or("", |output| &output.bucket));
        let output = (self.request.group_id, (name, self.output_rules.clone()));
        let check =
            StartRulesOperation::new(&self.auth, self.node, output, carriers).with_files(files);
        if check.is_empty() {
            return self.make_area(view, protected, local_only);
        }
        self.step = AdmitStep::Rules {
            view: Box::new(view),
            protected,
            local_only,
        };
        Ok(Next::Call(IoCall::child(check)))
    }

    /// The exact files the run really gets, with the node that holds each: a pin replaces the
    /// address of its input, and a folder stands for the files captured below it.
    fn taken_files(&self) -> Result<Vec<(NodeId, VersionKey)>, CatalogError> {
        let local = self.node.0;
        let (values, inputs) = (self.resolved_values.to_string(), &self.request.inputs_json);
        let merged = merge_run_inputs(local, &values, inputs.as_deref())?;
        let mut refs = Vec::new();
        value_refs(&merged, &mut refs).map_err(CatalogError::Invalid)?;
        let mut files = Vec::new();
        for (bucket, key, version, node) in refs {
            let node = node.unwrap_or(local);
            if let Some(version) = version {
                files.push((node, VersionKey::new(bucket, key, version)));
                continue;
            }
            let folder = match key.is_empty() || key.ends_with('/') {
                true => key.clone(),
                false => format!("{key}/"),
            };
            let below = self.directory_pins.iter().filter(|pin| {
                pin.source_node_id.unwrap_or(local) == node
                    && pin.bucket == bucket
                    && (pin.key == key || pin.key.starts_with(&folder))
            });
            files.extend(
                below.map(|pin| (node, VersionKey::new(&bucket, &pin.key, pin.version_id))),
            );
        }
        Ok(files)
    }

    pub(super) fn queue_remote(
        &mut self,
        cfg: &RealmConfigDocument,
        local_only: bool,
    ) -> Result<(), CatalogError> {
        if local_only {
            return Ok(());
        }
        let local = self.node.0;
        let now_secs = self.now_ms / 1000;
        let mut pins = self.request.inputs.clone();
        for (bucket, key, version, source_node_id) in self.refs.clone() {
            if let Some(version_id) = version {
                pins.push(PinnedInput {
                    name: String::new(),
                    bucket,
                    key,
                    version_id,
                    source_node_id,
                });
            }
        }
        for pin in &self.directory_pins {
            pins.push(PinnedInput {
                name: String::new(),
                bucket: pin.bucket.clone(),
                key: pin.key.clone(),
                version_id: pin.version_id,
                source_node_id: pin.source_node_id,
            });
        }
        if self.token.is_some() || self.lineage.resumes.is_none() {
            self.captured.retain(|entry| {
                entry
                    .captured
                    .grant
                    .as_ref()
                    .is_none_or(|g| g.grant.expires_at > now_secs)
            });
        }
        // A grant names the session it was issued to; a caller in another session is resolved
        // again, and its start never falls back to that grant.
        let session = self.auth.session.as_ref().map(SessionRef::id_and_kind);
        self.captured.retain(|entry| {
            (entry.captured.grant.as_ref()).is_none_or(|signed| signed.grant.session == session)
        });
        for root in &self.directory_roots {
            if let Some(node) = root.source_node_id.filter(|n| *n != local) {
                if !cfg
                    .node_kind(&node)
                    .is_some_and(|kind| kind.is_sync_eligible())
                {
                    return Err(CatalogError::Invalid(format!(
                        "input node {node} is not an eligible realm server"
                    )));
                }
                if let Some(version_id) = root.version_id {
                    pins.push(PinnedInput {
                        name: String::new(),
                        bucket: root.bucket.clone(),
                        key: root.prefix.clone(),
                        version_id,
                        source_node_id: Some(node),
                    });
                }
            }
        }
        for pin in pins {
            let Some(node) = pin.source_node_id.filter(|n| *n != local) else {
                continue;
            };
            if !cfg
                .node_kind(&node)
                .is_some_and(|kind| kind.is_sync_eligible())
            {
                return Err(CatalogError::Invalid(format!(
                    "input node {node} is not an eligible realm server"
                )));
            }
            let already = self.captured.iter().any(|entry| {
                entry.pin_node_id == node
                    && entry.pin_bucket == pin.bucket
                    && entry.pin_key == pin.key
                    && entry.pin_version_id == pin.version_id
                    && entry
                        .captured
                        .grant
                        .as_ref()
                        .is_none_or(|g| g.grant.expires_at > now_secs)
            });
            if already {
                continue;
            }
            if self.token.is_none() {
                if self.lineage.resumes.is_some() {
                    continue;
                }
                return Err(CatalogError::Invalid(
                    "an input on another node requires a bearer token".into(),
                ));
            }
            let dest_key = format!("{}/{}", pin.bucket, pin.key);
            let version_text = pin.version_id.to_string();
            let selection = InputSelection {
                source: InputSource::S3 {
                    bucket: pin.bucket.clone(),
                    key: pin.key.clone(),
                    version_id: Some(version_text.clone()),
                },
                source_node_id: Some(node),
                dest_key: dest_key.clone(),
                mode: InputMode::Snapshot,
                container_path: Some(format!("/{dest_key}")),
                name: None,
                description: None,
            };
            let entry = self.remote.entry(node).or_default();
            let duplicate = entry.iter().any(|(existing, _)| {
                existing.bucket == pin.bucket
                    && existing.key == pin.key
                    && existing.version_id == pin.version_id
            });
            if !duplicate {
                entry.push((pin, selection));
            }
        }
        Ok(())
    }

    fn submit(&mut self, record: WorkflowRunRecord) -> AdmitNext {
        let spec = run_job_spec(&record, self.node.0, self.now_ms);
        let serving = (!record.local_only).then_some(self.node);
        let submit = SubmitLocalOperation::new(spec, self.node.1, serving);
        self.step = AdmitStep::Submit(Box::new(record));
        Ok(Next::Call(IoCall::child(submit)))
    }

    /// Attaches the queued job to the run. A full active job limit deletes the new run again;
    /// any other failure marks it failed.
    fn attach_job(&mut self, record: Box<WorkflowRunRecord>, result: IoResult) -> AdmitNext {
        match result.child::<SubmitJobResult, SubmitJobError>()? {
            Ok(submitted) => {
                let run_id = record.run_id;
                self.step = AdmitStep::Job(record);
                let change = RunChange::Job(submitted.job_id);
                Ok(Next::Call(change_call(run_id, vec![change])))
            }
            Err(error @ SubmitJobError::ActiveJobLimit { .. }) => {
                let key = self.request.idempotency_key.as_deref();
                let drop = drop_run(&record, key.map(|key| self.key_row(key)))?;
                self.step = AdmitStep::Rollback(CatalogError::Capacity(error.to_string()));
                Ok(Next::Call(drop))
            }
            Err(error) => {
                let message = format!("the run could not be queued: {error}");
                let change = RunChange::State {
                    state: RunState::Failed,
                    error: Some(message.clone()),
                };
                self.step = AdmitStep::Failed(CatalogError::Storage(message));
                Ok(Next::Call(change_call(record.run_id, vec![change])))
            }
        }
    }
}

/// Upper bound on directory-entry pins captured from directory-valued parameters per run.
const MAX_DIR_PINS: usize = 4096;
/// Objects requested per listing page while capturing local directory parameters.
const DIR_LIST_PAGE: usize = 256;
/// Files whose nodes are asked at the same time.
const ASKED_AT_ONCE: usize = 16;
/// The refusal of an output bucket that is missing or of another group.
const MISSING_OUTPUT: &str = "the output bucket does not exist";
const FAR_OUTPUT: &str = "This node cannot write the whole output folder. Runs with encrypted data or \
                          a limited access key, and runs that start automatically, need a folder \
                          in the part of their own node.";

#[derive(Debug, PartialEq)]
struct DirScan {
    bucket: String,
    /// Names its split only while files of the folder lie on other nodes.
    info: BucketInfo,
    prefix: String,
    /// The address ends like a folder, or something lies below it.
    folder: bool,
    pending: VecDeque<(String, Ulid)>,
    checking: Option<(String, Ulid)>,
    /// The readable files of the page that other nodes listed.
    asked: Vec<PinnedInput>,
    next_cursor: Option<String>,
    /// This node keeps a complete copy of the folder.
    copied: bool,
}

#[derive(Debug, PartialEq)]
enum AdmitStep {
    Group,
    Feature,
    Version,
    Key(Box<VersionView>),
    Existing {
        view: Box<VersionView>,
        digest: [u8; 32],
    },
    Inputs(Box<VersionView>, PinnedInput),
    /// Named files, or the ones of a page of a folder, asked of the nodes that coordinate them.
    Parts {
        view: Box<VersionView>,
        asked: Vec<PinnedInput>,
        scan: Option<Box<DirScan>>,
    },
    Head {
        view: Box<VersionView>,
        bucket: String,
        key: String,
    },
    DirVersion {
        view: Box<VersionView>,
        bucket: String,
        key: String,
        version_id: Ulid,
    },
    DirBucket {
        view: Box<VersionView>,
        bucket: String,
        key: String,
    },
    DirWhole {
        view: Box<VersionView>,
        scan: Box<DirScan>,
        member: Ulid,
    },
    DirList {
        view: Box<VersionView>,
        scan: Box<DirScan>,
    },
    DirAuth {
        view: Box<VersionView>,
        scan: Box<DirScan>,
    },
    Owner(Box<VersionView>),
    Output(Box<VersionView>),
    OutputWhole(Box<VersionView>),
    /// The parts of a split output bucket, then the right at each node that keeps one.
    OutputParts(Box<VersionView>),
    OutputRight(Box<VersionView>),
    Table {
        view: Box<VersionView>,
        bucket: String,
    },
    Encryption(Box<VersionView>),
    Config {
        view: Box<VersionView>,
        protected: bool,
    },
    Remote {
        view: Box<VersionView>,
        protected: bool,
        local_only: bool,
    },
    Rules {
        view: Box<VersionView>,
        protected: bool,
        local_only: bool,
    },
    /// The bucket for the task files is there, then the right to write into it.
    Area(Box<VersionView>, String),
    AreaRight(Box<VersionView>, String),
    Record,
    Reconcile,
    Replayed,
    Submit(Box<WorkflowRunRecord>),
    Job(Box<WorkflowRunRecord>),
    Failed(CatalogError),
    Rollback(CatalogError),
}

/// Bucket, key, version and node of a file that a value names.
type FileRef = (String, String, Option<Ulid>, Option<NodeId>);

/// Extracts `aruna://` and `s3://` addresses from workflow values so access, encryption, and
/// remote capture checks cover file-valued parameters under every scheme the coordinator serves.
fn value_refs(value: &Value, out: &mut Vec<FileRef>) -> Result<(), String> {
    match value {
        Value::String(text) if text.starts_with("aruna://") || text.starts_with("s3://") => {
            let parsed = super::data::parse_value(text).map_err(|error| error.to_string())?;
            out.push(parsed);
        }
        Value::Array(items) => {
            for item in items {
                value_refs(item, out)?;
            }
        }
        Value::Object(map) => {
            for item in map.values() {
                value_refs(item, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Rewrites local unversioned file addresses in `value` with their resolved head versions.
fn pin_versions(value: &mut Value, local: NodeId, versions: &BTreeMap<(String, String), Ulid>) {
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
                && let Ok((bucket, key, None, node)) = super::data::parse_address(text)
                && node.is_none_or(|n| n == local)
                && let Some(&version) = versions.get(&(bucket.clone(), key.clone()))
            {
                *text = super::data::format_address(scheme, &bucket, &key, Some(version), node);
            }
        }
        Value::Array(items) => {
            for item in items {
                pin_versions(item, local, versions);
            }
        }
        Value::Object(map) => {
            for item in map.values_mut() {
                pin_versions(item, local, versions);
            }
        }
        _ => {}
    }
}

fn run_job_dedup(record: &WorkflowRunRecord) -> Vec<u8> {
    let dedup = format!("workflow-run/{}", record.run_id);
    user_dedup_key(record.created_by, &dedup)
}

fn run_job_spec(record: &WorkflowRunRecord, owner: NodeId, now_ms: u64) -> SubmitJobSpec {
    let spec = WorkflowRunSpec {
        run_id: record.run_id,
        group_id: record.group_id,
        created_by: record.created_by,
        realm_id: record.realm_id,
    };
    SubmitJobSpec {
        payload: JobPayload::WorkflowRun(Box::new(spec)),
        created_by: record.created_by,
        owner_node_id: owner,
        dedup_key: Some(run_job_dedup(record)),
        now_ms,
        retention_ms: RETENTION_MS,
        workspace_mode: WorkspaceMode::None,
        workspace_bucket: None,
        active_cap: record.limits.and_then(|limits| limits.active_cap),
    }
}

/// A replayed run whose job could not be found or queued yet; the request may be repeated.
fn gone() -> CatalogError {
    CatalogError::Unavailable("the run could not be queued yet; retry the request".into())
}

/// A bucket answer; a missing bucket makes the request invalid with `missing` as the reason.
fn require_bucket(result: IoResult, missing: &str) -> Result<BucketInfo, CatalogError> {
    super::data::bucket_answer(result).map_err(|error| match error {
        CatalogError::NotFound => CatalogError::Invalid(missing.into()),
        other => other,
    })
}

/// The owner answer of the output bucket; one of another group is refused as a missing one.
fn require_owner(result: IoResult) -> Result<BucketInfo, CatalogError> {
    match result.child::<BucketInfo, OutputAccessError>()? {
        Ok(info) => Ok(info),
        Err(OutputAccessError::NotFound(_)) => Err(CatalogError::Invalid(MISSING_OUTPUT.into())),
        Err(OutputAccessError::Io(error)) => Err(CatalogError::Io(error)),
        Err(error) => Err(CatalogError::Storage(error.to_string())),
    }
}

/// Whether the bucket for the task files is there. When another start of the group made it at the
/// same moment, this one lost the conflict, and asking again finds the bucket.
fn area_created(result: IoResult) -> Result<bool, CatalogError> {
    match result.child::<BucketInfo, CreateBucketError>()? {
        Ok(_) | Err(CreateBucketError::BucketAlreadyExists) => Ok(true),
        Err(CreateBucketError::StorageError(StorageError::TransactionConflict)) => Ok(false),
        Err(error) => Err(CatalogError::Storage(format!(
            "the bucket for the task files was not created: {error}"
        ))),
    }
}

/// Without this right each step would be refused later.
fn area_allowed(result: IoResult, bucket: &str) -> Result<(), CatalogError> {
    match result.child::<BucketInfo, OutputAccessError>()? {
        Ok(_) => Ok(()),
        Err(OutputAccessError::Denied { .. } | OutputAccessError::NotFound(_)) => {
            Err(CatalogError::Refused(format!(
                "The run keeps its task files in the bucket {bucket}, where you may not write. Ask \
                 an admin of the group for that right."
            )))
        }
        Err(OutputAccessError::Io(error)) => Err(CatalogError::Io(error)),
        Err(error) => Err(CatalogError::Storage(error.to_string())),
    }
}

/// The table registration of the output bucket; a table bucket takes no run output, because
/// its files change only through its catalog.
fn refuse_table(result: IoResult, bucket: String) -> Result<(), CatalogError> {
    match result.child::<Option<TableBucket>, ReadTableError>()? {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(CatalogError::TableBucket(bucket)),
        Err(error) => Err(CatalogError::Storage(error.to_string())),
    }
}

/// Stores a new run with its first event and its idempotency row in one transaction; a key that
/// another request stored meanwhile answers that run instead.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordRunOperation {
    record: WorkflowRunRecord,
    key: Option<(Key, [u8; 32])>,
    found_digest: Option<[u8; 32]>,
    stage: u8,
}

impl RecordRunOperation {
    pub fn new(record: WorkflowRunRecord, key: Option<(Key, [u8; 32])>) -> Self {
        Self {
            record,
            key,
            found_digest: None,
            stage: 0,
        }
    }

    fn write(&mut self) -> Result<Next<AdmittedRun>, CatalogError> {
        let mut writes = Vec::new();
        let payload = events::run_json(&self.record);
        events::push(&mut self.record, "run", payload, &mut writes)?;
        writes.push(super::run_row(&self.record)?);
        if let Some(index_key) = self.record.visitor_index_key() {
            writes.push((APPLETS_KEYSPACE, index_key, ByteView::from(Vec::new())));
        }
        if let Some((row, digest)) = &self.key {
            let known = RunKeyRecord {
                run_id: self.record.run_id,
                request_digest: *digest,
            };
            writes.push((
                RUN_IDEMPOTENCY_KEYSPACE,
                row.clone(),
                ByteView::from(known.to_bytes()?),
            ));
        }
        self.stage = 3;
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

impl Operation for RecordRunOperation {
    type Output = AdmittedRun;
    type Error = CatalogError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<AdmittedRun>, CatalogError> {
        // Read with the write, so a delete of the workflow at the same moment stops one of the two.
        let mut reads = vec![(WORKFLOW_KEYSPACE, workflow_key(self.record.workflow_id))];
        let key = self.key.iter();
        reads.extend(key.map(|(row, _)| (RUN_IDEMPOTENCY_KEYSPACE, row.clone())));
        self.stage = 1;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<AdmittedRun>, CatalogError> {
        match self.stage {
            1 => {
                let mut values = result.values()?.into_iter();
                if values.next().flatten().is_none() {
                    return Err(CatalogError::NotFound);
                }
                let Some(value) = values.next().flatten() else {
                    return self.write();
                };
                let known = RunKeyRecord::from_bytes(&value)?;
                self.found_digest = Some(known.request_digest);
                self.stage = 2;
                Ok(Next::Call(super::read_run(known.run_id)))
            }
            2 => match super::run_answer(result)? {
                Some(record) if self.found_digest == self.key.as_ref().map(|(_, d)| *d) => {
                    Ok(Next::Done(AdmittedRun {
                        record,
                        created: false,
                    }))
                }
                Some(_) => Err(CatalogError::Conflict(
                    "the idempotency key started another run with other values".into(),
                )),
                None => self.write(),
            },
            _ => {
                result.done()?;
                Ok(Next::Done(AdmittedRun {
                    record: self.record.clone(),
                    created: true,
                }))
            }
        }
    }
}

/// Outcome of reconciling a recovered workflow run's coordinator job before adoption.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconciledRun {
    Ready { run_id: Ulid, terminal: bool },
    Missing(Ulid),
    Capacity,
    Deferred,
}

/// Loads a recovered run and reconciles a missing `parent_job_id` through its `workflow-run/{id}`
/// job deduplication key before a caller adopts or cancels it.
#[derive(Debug, PartialEq)]
pub struct ReconcileRunOperation {
    run_id: Ulid,
    local: (NodeId, RealmId),
    cancelling: bool,
    idempotency_row: Option<Key>,
    keep: bool,
    now_ms: u64,
    step: ReconcileStep,
}

impl ReconcileRunOperation {
    pub fn new(
        run_id: Ulid,
        local: (NodeId, RealmId),
        cancelling: bool,
        idempotency_row: Option<Key>,
    ) -> Self {
        Self {
            run_id,
            local,
            cancelling,
            idempotency_row,
            keep: false,
            now_ms: 0,
            step: ReconcileStep::ReadRun,
        }
    }

    /// Keeps the run when a full active job limit refuses its job, so a later retry queues it.
    pub fn keeping(mut self) -> Self {
        self.keep = true;
        self
    }
}

impl Operation for ReconcileRunOperation {
    type Output = ReconciledRun;
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<ReconciledRun>, CatalogError> {
        self.step = ReconcileStep::ReadRun;
        Ok(Next::Call(super::read_run(self.run_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ReconciledRun>, CatalogError> {
        match std::mem::replace(&mut self.step, ReconcileStep::ReadRun) {
            ReconcileStep::ReadRun => self.check_run(result),
            ReconcileStep::LookupDedup(record) => self.find_job(record, result),
            ReconcileStep::SubmitJob(record) => self.attach_job(record, result),
            ReconcileStep::Attach => {
                let record = changed(result)?;
                Ok(Next::Done(ReconciledRun::Ready {
                    run_id: record.run_id,
                    terminal: record.state.is_terminal(),
                }))
            }
            ReconcileStep::Rollback => {
                result.child::<bool, IoError>()??;
                Ok(Next::Done(ReconciledRun::Capacity))
            }
        }
    }
}

impl ReconcileRunOperation {
    /// Answers at once for a missing or ended run, one with its job and one another node
    /// coordinates; else looks up its job by the deduplication key.
    fn check_run(&mut self, result: IoResult) -> Result<Next<ReconciledRun>, CatalogError> {
        let Some(record) = super::run_answer(result)? else {
            return Ok(Next::Done(ReconciledRun::Missing(self.run_id)));
        };
        if record.state.is_terminal() {
            return Ok(Next::Done(ReconciledRun::Ready {
                run_id: record.run_id,
                terminal: true,
            }));
        }
        if record.parent_job_id.is_some() || record.node_id != self.local.0 {
            return Ok(Next::Done(ReconciledRun::Ready {
                run_id: record.run_id,
                terminal: false,
            }));
        }
        let dedup = run_job_dedup(&record);
        let find = DedupJobOperation::new(record.created_by, &dedup);
        self.step = ReconcileStep::LookupDedup(Box::new(record));
        Ok(Next::Call(IoCall::child(find)))
    }

    /// Attaches the job its key found. Without one, a cancelling run that never started ends
    /// cancelled; a queued run is cancelled for a cancelling caller or submitted again.
    fn find_job(
        &mut self,
        record: Box<WorkflowRunRecord>,
        result: IoResult,
    ) -> Result<Next<ReconciledRun>, CatalogError> {
        let found = match result.child::<Option<(
            aruna_core::structs::execution::job::identity::JobId,
            [u8; 32],
        )>, SubmitJobError>()?
        {
            Ok(found) => found,
            Err(
                SubmitJobError::Storage(_)
                | SubmitJobError::PlacementUnavailable(_)
                | SubmitJobError::ClockHealth(_)
                | SubmitJobError::RangeMoving(_),
            ) => return Ok(Next::Done(ReconciledRun::Deferred)),
            Err(err) => return Err(CatalogError::Storage(err.to_string())),
        };
        if let Some((job_id, _)) = found {
            self.step = ReconcileStep::Attach;
            return Ok(Next::Call(change_call(
                record.run_id,
                vec![RunChange::Job(job_id)],
            )));
        }
        let never_started =
            record.attempts == 0 && record.started_at_ms.is_none() && record.steps.is_empty();
        if record.state == RunState::Cancelling && never_started {
            self.step = ReconcileStep::Attach;
            let change = RunChange::State {
                state: RunState::Cancelled,
                error: Some("cancelled before it started".into()),
            };
            return Ok(Next::Call(change_call(record.run_id, vec![change])));
        }
        if record.state != RunState::Queued {
            return Ok(Next::Done(ReconciledRun::Ready {
                run_id: record.run_id,
                terminal: false,
            }));
        }
        if self.cancelling {
            self.step = ReconcileStep::Attach;
            let change = RunChange::State {
                state: RunState::Cancelled,
                error: Some("cancelled before it started".into()),
            };
            return Ok(Next::Call(change_call(record.run_id, vec![change])));
        }
        let spec = run_job_spec(&record, self.local.0, self.now_ms);
        let serving = (!record.local_only).then_some(self.local);
        let submit = SubmitLocalOperation::new(spec, self.local.1, serving);
        self.step = ReconcileStep::SubmitJob(record);
        Ok(Next::Call(IoCall::child(submit)))
    }

    /// Attaches the submitted job. A full active job limit deletes the run unless it is kept, a
    /// storage, placement, clock or range move failure defers, and any other failure fails it.
    fn attach_job(
        &mut self,
        record: Box<WorkflowRunRecord>,
        result: IoResult,
    ) -> Result<Next<ReconciledRun>, CatalogError> {
        match result.child::<SubmitJobResult, SubmitJobError>()? {
            Ok(submitted) => {
                self.step = ReconcileStep::Attach;
                Ok(Next::Call(change_call(
                    record.run_id,
                    vec![RunChange::Job(submitted.job_id)],
                )))
            }
            Err(SubmitJobError::ActiveJobLimit { .. }) if self.keep => {
                Ok(Next::Done(ReconciledRun::Capacity))
            }
            Err(SubmitJobError::ActiveJobLimit { .. }) => {
                let drop = drop_run(&record, self.idempotency_row.take())?;
                self.step = ReconcileStep::Rollback;
                Ok(Next::Call(drop))
            }
            Err(
                SubmitJobError::Storage(_)
                | SubmitJobError::PlacementUnavailable(_)
                | SubmitJobError::ClockHealth(_)
                | SubmitJobError::RangeMoving(_),
            ) => Ok(Next::Done(ReconciledRun::Deferred)),
            Err(err) => {
                let change = RunChange::State {
                    state: RunState::Failed,
                    error: Some(format!("the run could not be queued: {err}")),
                };
                self.step = ReconcileStep::Attach;
                Ok(Next::Call(change_call(record.run_id, vec![change])))
            }
        }
    }
}

/// Deletes a run no job was queued for, with its idempotency `key`. A repeat of the request may
/// have queued the run since `record` was stored; then it stays.
fn drop_run(record: &WorkflowRunRecord, key: Option<Key>) -> Result<IoCall, CatalogError> {
    let run = (WORKFLOW_RUN_KEYSPACE, run_key(record.run_id));
    let stored = record.to_bytes()?.into();
    let index = record.visitor_index_key();
    let deletes = [
        run.clone(),
        (RUN_EVENT_KEYSPACE, event_key(record.run_id, 1)),
    ];
    let change = HeldChange {
        held: vec![(run.0, run.1, Some(stored))],
        deletes: (deletes.into_iter())
            .chain(index.map(|index| (APPLETS_KEYSPACE, index)))
            .chain(key.map(|key| (RUN_IDEMPOTENCY_KEYSPACE, key)))
            .collect(),
        ..HeldChange::default()
    };
    Ok(change.into_call())
}

#[derive(Debug, PartialEq)]
enum ReconcileStep {
    ReadRun,
    LookupDedup(Box<WorkflowRunRecord>),
    SubmitJob(Box<WorkflowRunRecord>),
    Attach,
    Rollback,
}

#[cfg(test)]
#[path = "admit_tests.rs"]
mod tests;
