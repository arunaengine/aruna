//! Resumes and repeats an ended run as a new run of its lineage: a resume replays the lineage's
//! run log so finished tasks are not run again, a repeat runs everything again in its own cache.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::applet::record::{Access, Applet, applet_key};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::compute::effect::{ComputeAnswer, ComputeEffect};
use aruna_core::errors::AuthorizationError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::APPLETS_KEYSPACE;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::workflow_run::{
    AppletOrigin, CacheScope, WorkflowRunRecord, WorkflowSecretBinding, WorkflowSecretScope,
};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::RealmId;
use serde_json::Value;
use ulid::Ulid;

use aruna_ops_identity::auth::check_permissions::{
    CheckPermissionsConfig, CheckPermissionsOperation,
};
use aruna_ops_identity::groups::admin_check::realm_groups_path;

use super::admit::{AdmittedRun, Lineage, PinnedInput, RunRequest, StartRunOperation};
use super::{RunAccessOperation, access_of};
use crate::jobs::workflow::compute::{compute_answer, compute_call};
use crate::workflows::{CatalogError, Need};

/// What a new run of a lineage does with the run it follows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Follow {
    /// Replays the lineage's run log; tasks that finished there are not run again.
    Resume,
    /// Runs the same version, values, inputs and images again, reusing no earlier result.
    Repeat,
}

/// Starts a new run that resumes or repeats an ended run. The caller needs WRITE on the group's
/// workflows and every right a start needs; a run that has not ended is a conflict.
#[derive(Debug, PartialEq)]
pub struct FollowRunOperation {
    auth: AuthContext,
    token: Option<AuthToken>,
    tool: Option<String>,
    node: (NodeId, RealmId),
    disabled_features: BTreeSet<Feature>,
    /// The nodes with a fresh heartbeat, as the caller saw them; `None` while not yet known.
    heard: Option<BTreeSet<NodeId>>,
    source: Ulid,
    follow: Follow,
    step: FollowStep,
}

#[derive(Debug, PartialEq)]
enum FollowStep {
    Access,
    /// A copy of a run another node coordinates waits for the realm admin check.
    Admin(Box<WorkflowRunRecord>),
    Applet(Box<WorkflowRunRecord>, Ulid, bool),
    Sandbox(Box<WorkflowRunRecord>, Option<Ulid>),
    Start,
}

impl Operation for FollowRunOperation {
    type Output = WorkflowRunRecord;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        let access = RunAccessOperation::new(&self.auth, self.source, Need::Write);
        Ok(Next::Call(IoCall::child(access)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        match std::mem::replace(&mut self.step, FollowStep::Start) {
            FollowStep::Access => {
                let (source, _) = access_of(result)?;
                match source.state.is_active() {
                    true => self.active(source),
                    false => self.admit(source),
                }
            }
            FollowStep::Admin(source) => {
                let allowed = result.child::<bool, AuthorizationError>()?;
                match allowed {
                    Ok(true) => self.admit(*source),
                    Ok(false) => Err(CatalogError::Forbidden),
                    Err(error) => Err(CatalogError::Storage(error.to_string())),
                }
            }
            FollowStep::Applet(source, applet_id, mut outside_input) => {
                match result.value()? {
                    Some(bytes) => {
                        let applet = Applet::from_bytes(&bytes)
                            .map_err(|err| CatalogError::Storage(err.to_string()))?;
                        outside_input |= applet.access == Access::Public || applet.guests.is_some();
                    }
                    None => {
                        outside_input = true;
                    }
                }
                if outside_input {
                    self.step = FollowStep::Sandbox(source, Some(applet_id));
                    return Ok(Next::Call(compute_call(ComputeEffect::Offers)));
                }
                let visitor = source
                    .applet
                    .as_ref()
                    .and_then(|origin| origin.visitor.clone())
                    .or_else(|| {
                        source
                            .automation
                            .as_ref()
                            .and_then(|origin| origin.visitor.clone())
                    });
                self.launch(
                    &source,
                    Some(AppletOrigin {
                        applet_id,
                        outside_input: false,
                        visitor,
                    }),
                    false,
                )
            }
            FollowStep::Sandbox(source, applet_id) => {
                let ready = match compute_answer(result)? {
                    ComputeAnswer::Offers(offers) => {
                        !offers.is_empty()
                            && offers
                                .iter()
                                .all(|o| o.caps().declared.sandbox && o.caps().declared.public_work)
                    }
                    _ => false,
                };
                if !ready {
                    return Err(CatalogError::Forbidden);
                }
                let visitor = source
                    .applet
                    .as_ref()
                    .and_then(|origin| origin.visitor.clone())
                    .or_else(|| {
                        source
                            .automation
                            .as_ref()
                            .and_then(|origin| origin.visitor.clone())
                    });
                let origin = applet_id.map(|id| AppletOrigin {
                    applet_id: id,
                    outside_input: true,
                    visitor,
                });
                self.launch(&source, origin, true)
            }
            FollowStep::Start => {
                let admitted = result.child::<AdmittedRun, CatalogError>()??;
                Ok(Next::Done(admitted.record))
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
                | CatalogError::Conflict(_)
                | CatalogError::Invalid(_)
                | CatalogError::TableBucket(_)
                | CatalogError::StorageRules(_)
        )
    }
}

impl FollowRunOperation {
    pub fn new(auth: &AuthContext, node: (NodeId, RealmId), source: Ulid, follow: Follow) -> Self {
        Self {
            auth: auth.clone(),
            token: None,
            tool: None,
            node,
            disabled_features: BTreeSet::new(),
            heard: Some(BTreeSet::new()),
            source,
            follow,
            step: FollowStep::Access,
        }
    }

    pub fn with_disabled_features(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled_features = disabled;
        self
    }

    /// Names the nodes with a fresh heartbeat, `None` while not yet known; a copy whose
    /// coordinator is or may be one of them is not resumed here.
    pub fn with_heard(mut self, heard: Option<BTreeSet<NodeId>>) -> Self {
        self.heard = heard;
        self
    }

    /// Supplies the caller's bearer token for resolving remote pinned inputs on repeat or resume.
    pub fn with_token(mut self, token: Option<AuthToken>) -> Self {
        self.token = token;
        self
    }

    /// Judges input, folder and output bucket policies for `tool` in addition to `rest`.
    pub fn for_tool(mut self, tool: Option<String>) -> Self {
        self.tool = tool;
        self
    }

    fn admit(
        &mut self,
        source: WorkflowRunRecord,
    ) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        let applet_id = source
            .applet
            .as_ref()
            .map(|origin| origin.applet_id)
            .or_else(|| {
                source
                    .automation
                    .as_ref()
                    .and_then(|origin| origin.applet_id)
            });
        let outside_input = source
            .applet
            .as_ref()
            .is_some_and(|origin| origin.outside_input)
            || source
                .automation
                .as_ref()
                .is_some_and(|origin| origin.outside_input);
        if let Some(id) = applet_id {
            self.step = FollowStep::Applet(Box::new(source), id, outside_input);
            return Ok(Next::Call(IoCall::Read(vec![(
                APPLETS_KEYSPACE,
                applet_key(id),
            )])));
        }
        if outside_input {
            self.step = FollowStep::Sandbox(Box::new(source), None);
            return Ok(Next::Call(compute_call(ComputeEffect::Offers)));
        }
        self.launch(&source, None, false)
    }

    fn launch(
        &mut self,
        source: &WorkflowRunRecord,
        applet: Option<AppletOrigin>,
        outside_input: bool,
    ) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        let start = self.start(source, applet, outside_input)?;
        self.step = FollowStep::Start;
        Ok(Next::Call(IoCall::child(start)))
    }

    /// Decides on a run that has not ended. Only a copy of a run another node coordinates is
    /// resumed here, while that node sends no fresh heartbeat, and only by its owner or a realm
    /// admin; the copy itself never moves.
    fn active(
        &mut self,
        source: WorkflowRunRecord,
    ) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        if source.node_id == self.node.0 || self.follow != Follow::Resume {
            return Err(CatalogError::Conflict(format!(
                "the run is still {}",
                source.state.as_str()
            )));
        }
        // A coordinator that may still be running can run the tasks a new run would repeat.
        let heard = self.heard.as_ref();
        if heard.is_none_or(|heard| heard.contains(&source.node_id)) {
            return Err(CatalogError::Conflict(format!(
                "the run is still {} on node {}; cancel it there or wait for it to end",
                source.state.as_str(),
                source.node_id
            )));
        }
        if source.created_by == self.auth.user_id {
            return self.admit(source);
        }
        let check = CheckPermissionsOperation::new(CheckPermissionsConfig {
            auth_context: self.auth.clone(),
            path: realm_groups_path(&self.auth),
            required_permission: Permission::WRITE,
        });
        self.step = FollowStep::Admin(Box::new(source));
        Ok(Next::Call(IoCall::child(check)))
    }

    fn start(
        &self,
        source: &WorkflowRunRecord,
        applet: Option<AppletOrigin>,
        outside_input: bool,
    ) -> Result<StartRunOperation, CatalogError> {
        let mut values: Value = crate::workflows::from_text(&source.values_json)?;
        if source.node_id != self.node.0 {
            values_held_by(&mut values, source.node_id);
        }
        let mut inputs_json = source.inputs_json.clone();
        // Pins the run's own node held name it once the run continues on another node.
        if let Some(text) = inputs_json
            .as_deref()
            .filter(|_| source.node_id != self.node.0)
        {
            let mut inputs: Value = crate::workflows::from_text(text)?;
            held_by(&mut inputs, source.node_id);
            inputs_json = Some(crate::workflows::to_text(&inputs)?);
        }
        let inputs = match inputs_json.as_deref() {
            Some(text) => pins_of(&crate::workflows::from_text(text)?)?,
            None => Vec::new(),
        };
        if !may_follow(source, &self.auth) {
            return Err(CatalogError::Forbidden);
        }
        let mut output = source.output.clone();
        // A cross-node failover resume rebinds an output targeting the original coordinator to this
        // surviving holder; admission still checks the bucket exists and is writable here.
        if self.follow == Follow::Resume
            && source.node_id != self.node.0
            && let Some(out) = &mut output
            && out.node_id == Some(source.node_id)
        {
            out.node_id = Some(self.node.0);
        }
        let request = RunRequest {
            group_id: source.group_id,
            workflow_id: source.workflow_id,
            version: source.version,
            values,
            inputs,
            inputs_json,
            output,
            provenance_crate: source.provenance_crate,
            idempotency_key: None,
            placement_site: source.placement_site.clone(),
            secrets: source.secrets.clone(),
        };
        let mut lineage = match self.follow {
            Follow::Resume => Lineage {
                first: Some(source.lineage),
                resumes: Some(source.run_id),
                repeats: None,
                cache_scope: source.cache_scope,
                protected: source.protected,
                used_tools: source.used_tools.clone(),
                storage_rules: source.storage_rules.clone(),
            },
            Follow::Repeat => Lineage {
                first: Some(source.lineage),
                resumes: None,
                repeats: Some(source.run_id),
                cache_scope: CacheScope::Run,
                protected: source.protected,
                used_tools: Vec::new(),
                storage_rules: Vec::new(),
            },
        };
        if outside_input {
            lineage.cache_scope = CacheScope::Run;
        }
        let mut start = StartRunOperation::new(&self.auth, self.node, request)
            .in_lineage(lineage)
            .with_token(self.token.clone())
            .with_disabled_features(self.disabled_features.clone())
            .for_tool(self.tool.clone());
        let mut directory_pins = Vec::new();
        for mut pin in source.directory_pins.clone() {
            if source.node_id != self.node.0 {
                pin.source_node_id.get_or_insert(source.node_id);
            }
            if pin.source_node_id == Some(self.node.0) {
                pin.source_node_id = None;
            }
            directory_pins.push(pin);
        }
        let mut directory_roots = Vec::new();
        for mut root in source.directory_roots.clone() {
            if source.node_id != self.node.0 {
                root.source_node_id.get_or_insert(source.node_id);
            }
            if root.source_node_id == Some(self.node.0) {
                root.source_node_id = None;
            }
            directory_roots.push(root);
        }
        if !directory_pins.is_empty() || !directory_roots.is_empty() {
            start = start.with_directories(directory_pins, directory_roots);
        }
        if let Some(limits) = source.limits {
            start = start.with_limits(limits);
        }
        if let Some(applet) = applet {
            start = start.with_applet(applet);
        }
        if source.created_by == self.auth.user_id && self.auth.path_restrictions.is_none() {
            start = start.with_captured(source.captured_remote.clone());
        }
        Ok(start)
    }
}

/// Whether `auth` may start a run that follows `source`: a run with personal secrets goes on only
/// for its creator, as nobody else holds them.
pub(super) fn may_follow(source: &WorkflowRunRecord, auth: &AuthContext) -> bool {
    let personal = |binding: &WorkflowSecretBinding| binding.scope == WorkflowSecretScope::User;
    source.created_by == auth.user_id || !source.secrets.values().any(personal)
}

/// Names `node` on every `aruna://` or `s3://` file address in `values` that names no node.
pub(super) fn values_held_by(value: &mut Value, node: NodeId) {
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
                && let Ok((bucket, key, version, None)) = super::data::parse_value(text)
            {
                // Without a version the text stays as it is, since it may be a file pattern.
                *text = match version {
                    None => format!("{scheme}{node}@{}", &text[scheme.len()..]),
                    Some(_) => {
                        super::data::format_address(scheme, &bucket, &key, version, Some(node))
                    }
                };
            }
        }
        Value::Array(items) => {
            for item in items {
                values_held_by(item, node);
            }
        }
        Value::Object(map) => {
            for item in map.values_mut() {
                values_held_by(item, node);
            }
        }
        _ => {}
    }
}

/// Names `node` as the holder of every pin that names none.
fn held_by(inputs: &mut Value, node: NodeId) {
    let pins = (inputs.as_object_mut().into_iter()).flat_map(|inputs| inputs.values_mut());
    for value in pins {
        let listed: Vec<&mut Value> = match value {
            Value::Array(items) => items.iter_mut().collect(),
            other => vec![other],
        };
        for pin in listed.into_iter().filter_map(Value::as_object_mut) {
            if !pin.get("source_node_id").is_some_and(Value::is_string) {
                pin.insert("source_node_id".into(), Value::String(node.to_string()));
            }
        }
    }
}

/// The pinned inputs of a stored request: one pin or a list of pins per input name.
pub(crate) fn pins_of(inputs: &Value) -> Result<Vec<PinnedInput>, CatalogError> {
    let invalid = || CatalogError::Storage("the run's stored inputs do not read".into());
    let mut pins = Vec::new();
    for (name, value) in inputs.as_object().ok_or_else(invalid)? {
        let listed = match value {
            Value::Array(items) => items.iter().collect(),
            other => vec![other],
        };
        for pin in listed {
            let text = |field: &str| pin.get(field).and_then(Value::as_str);
            let version = text("version_id").and_then(|version| version.parse().ok());
            let (Some(bucket), Some(key), Some(version_id)) =
                (text("bucket"), text("key"), version)
            else {
                return Err(invalid());
            };
            let source_node_id = match text("source_node_id") {
                Some(node) => Some(node.parse().map_err(|_| invalid())?),
                None => None,
            };
            pins.push(PinnedInput {
                name: name.clone(),
                bucket: bucket.to_owned(),
                key: key.to_owned(),
                version_id,
                source_node_id,
            });
        }
    }
    Ok(pins)
}
