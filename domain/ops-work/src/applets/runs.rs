//! Starts the applet's granted workflow for a visitor or guest as the applet's own account, and
//! decides which runs a visitor may read: those writing below the visitor's own folder.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::applet::record::{
    Access, Applet, StartGrant, visitor_run_id, visitor_run_key, visitor_run_prefix,
};
use aruna_core::applet::usage::{caps, run_limits};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{APPLETS_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::permission_path::{escape_permission_path, pattern_overlaps_subtree};
use aruna_core::structs::execution::workflow::workflow_permission_path;
use aruna_core::structs::execution::workflow_run::{
    AppletOrigin, RunOutput, WorkflowRunRecord, run_key,
};
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission};
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{bucket_permission_path, object_permission_path};
use aruna_core::types::Key;
use serde_json::Value;
use ulid::Ulid;

use super::intake::{Visit, applet_auth};
use super::visits::CountVisitOperation;
use super::{AppletError, feature_answer, feature_call};
use crate::workflows::CatalogError;
use crate::workflows::runs::admit::{AdmittedRun, PinnedInput, RunRequest, StartRunOperation};

/// One hand-in of the visitor that fills a workflow input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunInput {
    pub name: String,
    pub key: String,
    pub version_id: Ulid,
}

pub fn workflow_grant(applet: &Applet) -> Result<(Ulid, u32), AppletError> {
    match &applet.grants.start {
        Some(StartGrant::Workflow {
            workflow_id,
            version,
        }) => Ok((*workflow_id, *version)),
        Some(StartGrant::Tool { .. }) => Err(AppletError::Conflict(
            "a tool grant cannot start runs yet; grant a workflow instead".into(),
        )),
        None => Err(AppletError::Forbidden),
    }
}

/// The visitor's own folder in the submission folder, ending in `/`.
fn visitor_folder(applet: &Applet, visit: &Visit) -> Result<(String, String), AppletError> {
    let folder = (applet.grants.submissions.as_ref()).ok_or_else(|| {
        AppletError::Conflict("runs need a submission folder for their results".into())
    })?;
    let prefix = match folder.prefix.trim_end_matches('/') {
        "" => format!("{}/", visit.pseudonym),
        prefix => format!("{prefix}/{}/", visit.pseudonym),
    };
    Ok((folder.bucket.clone(), prefix))
}

/// The run a visitor's start asks for: the granted workflow version, inputs only from the
/// visitor's own hand-ins, and results below the visitor's folder.
pub fn run_request(
    applet: &Applet,
    visit: &Visit,
    values: Value,
    inputs: Vec<RunInput>,
) -> Result<RunRequest, AppletError> {
    let (workflow_id, version) = workflow_grant(applet)?;
    let (bucket, folder) = visitor_folder(applet, visit)?;
    let mut pinned = Vec::with_capacity(inputs.len());
    for input in inputs {
        if !input.key.starts_with(&folder) || input.key.contains("/../") {
            return Err(AppletError::Forbidden);
        }
        pinned.push(PinnedInput {
            name: input.name,
            bucket: bucket.clone(),
            key: input.key,
            version_id: input.version_id,
            source_node_id: Some(applet.host_node),
        });
    }
    let inputs_json = if pinned.is_empty() {
        None
    } else {
        let mut by_name: std::collections::BTreeMap<String, Vec<Value>> =
            std::collections::BTreeMap::new();
        for pin in &pinned {
            by_name
                .entry(pin.name.clone())
                .or_default()
                .push(serde_json::json!({
                    "bucket": pin.bucket,
                    "key": pin.key,
                    "version_id": pin.version_id.to_string(),
                    "source_node_id": pin.source_node_id.map(|n| n.to_string()),
                }));
        }
        let map: serde_json::Map<String, Value> = by_name
            .into_iter()
            .map(|(name, mut items)| {
                let value = match items.len() {
                    1 => items.pop().unwrap_or(Value::Null),
                    _ => Value::Array(items),
                };
                (name, value)
            })
            .collect();
        serde_json::to_string(&Value::Object(map)).ok()
    };
    Ok(RunRequest {
        group_id: applet.group_id,
        workflow_id,
        version,
        values,
        inputs: pinned,
        inputs_json,
        output: Some(RunOutput {
            bucket,
            prefix: format!("{folder}runs"),
            node_id: Some(applet.host_node),
            dataset_json: None,
        }),
        provenance_crate: false,
        idempotency_key: None,
        placement_site: None,
        secrets: std::collections::BTreeMap::new(),
    })
}

/// Whether `record` is a run of this applet (direct or automation-started) writing below the
/// visitor's own folder.
pub fn visitor_run(applet: &Applet, visit: &Visit, record: &WorkflowRunRecord) -> bool {
    let Ok((bucket, folder)) = visitor_folder(applet, visit) else {
        return false;
    };
    let from_applet = applet.account == Some(record.created_by);
    let from_auto = record
        .automation
        .as_ref()
        .is_some_and(|origin| origin.applet_id == Some(applet.applet_id));
    let ours = record.group_id == applet.group_id && (from_applet || from_auto);
    ours && (record.output.as_ref())
        .is_some_and(|output| output.bucket == bucket && output.prefix.starts_with(&folder))
}

/// Reads one workflow run if it belongs to `visit` on `applet` (direct or automation-started).
#[derive(Debug, PartialEq)]
pub struct VisitorRunOperation {
    applet: Applet,
    visit: Visit,
    run_id: Ulid,
}

impl VisitorRunOperation {
    pub fn new(applet: &Applet, visit: Visit, run_id: Ulid) -> Self {
        Self {
            applet: applet.clone(),
            visit,
            run_id,
        }
    }
}

impl Operation for VisitorRunOperation {
    type Output = WorkflowRunRecord;
    type Error = AppletError;

    fn first(&mut self) -> Result<Next<WorkflowRunRecord>, AppletError> {
        Ok(Next::Call(IoCall::Read(vec![(
            WORKFLOW_RUN_KEYSPACE,
            run_key(self.run_id),
        )])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<WorkflowRunRecord>, AppletError> {
        let value = result.value()?.ok_or(AppletError::NotFound)?;
        let record = WorkflowRunRecord::from_bytes(&value)?;
        match visitor_run(&self.applet, &self.visit, &record) {
            true => Ok(Next::Done(record)),
            false => Err(AppletError::NotFound),
        }
    }

    fn expected_error(error: &AppletError) -> bool {
        matches!(error, AppletError::NotFound)
    }
}

/// One page of workflow runs belonging to an applet visitor, newest first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VisitorRunsPage {
    pub runs: Vec<WorkflowRunRecord>,
    pub next_cursor: Option<Ulid>,
}

#[derive(Debug, PartialEq)]
enum VisitorRunsStep {
    Scan,
    Load(Option<Key>),
}

/// Lists workflow runs belonging to `visit` on `applet` via the per-visitor index, newest first.
#[derive(Debug, PartialEq)]
pub struct VisitorRunsOperation {
    applet: Applet,
    visit: Visit,
    prefix: Key,
    after: Option<Key>,
    limit: usize,
    found: Vec<WorkflowRunRecord>,
    step: VisitorRunsStep,
}

impl VisitorRunsOperation {
    pub fn new(applet: &Applet, visit: Visit, cursor: Option<Ulid>, limit: usize) -> Self {
        let prefix = visitor_run_prefix(applet.applet_id, &visit.pseudonym);
        let after = cursor.map(|id| visitor_run_key(applet.applet_id, &visit.pseudonym, id));
        Self {
            applet: applet.clone(),
            visit,
            prefix,
            after,
            limit: limit.clamp(1, 200),
            found: Vec::new(),
            step: VisitorRunsStep::Scan,
        }
    }

    fn scan_page(&mut self, after: Option<Key>) -> Next<VisitorRunsPage> {
        let need = self
            .limit
            .saturating_sub(self.found.len())
            .saturating_add(1);
        self.step = VisitorRunsStep::Scan;
        Next::Call(IoCall::Page {
            space: APPLETS_KEYSPACE,
            prefix: self.prefix.clone(),
            after,
            limit: need.clamp(1, 256),
        })
    }
}

impl Operation for VisitorRunsOperation {
    type Output = VisitorRunsPage;
    type Error = AppletError;

    fn first(&mut self) -> Result<Next<VisitorRunsPage>, AppletError> {
        let after = self.after.take();
        Ok(self.scan_page(after))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<VisitorRunsPage>, AppletError> {
        match std::mem::replace(&mut self.step, VisitorRunsStep::Scan) {
            VisitorRunsStep::Scan => {
                let (rows, more) = result.page()?;
                let reads: Vec<_> = rows
                    .into_iter()
                    .filter_map(|(key, _)| visitor_run_id(&self.prefix, &key))
                    .map(|run_id| (WORKFLOW_RUN_KEYSPACE, run_key(run_id)))
                    .collect();
                if reads.is_empty() {
                    return match more {
                        Some(after) => Ok(self.scan_page(Some(after))),
                        None => Ok(Next::Done(VisitorRunsPage {
                            runs: std::mem::take(&mut self.found),
                            next_cursor: None,
                        })),
                    };
                }
                self.step = VisitorRunsStep::Load(more);
                Ok(Next::Call(IoCall::Read(reads)))
            }
            VisitorRunsStep::Load(more) => {
                let mut extra_valid = false;
                for value in result.values()?.into_iter().flatten() {
                    let record = WorkflowRunRecord::from_bytes(&value)?;
                    if !visitor_run(&self.applet, &self.visit, &record) {
                        continue;
                    }
                    if self.found.len() < self.limit {
                        self.found.push(record);
                    } else {
                        extra_valid = true;
                        break;
                    }
                }
                if self.found.len() >= self.limit {
                    let runs = std::mem::take(&mut self.found);
                    let next_cursor = (extra_valid || more.is_some())
                        .then(|| runs.last().map(|r| r.run_id))
                        .flatten();
                    return Ok(Next::Done(VisitorRunsPage { runs, next_cursor }));
                }
                match more {
                    Some(after) => Ok(self.scan_page(Some(after))),
                    None => Ok(Next::Done(VisitorRunsPage {
                        runs: std::mem::take(&mut self.found),
                        next_cursor: None,
                    })),
                }
            }
        }
    }
}

pub(crate) fn catalog_error(error: CatalogError) -> AppletError {
    match error {
        CatalogError::NotFound => AppletError::NotFound,
        CatalogError::Forbidden | CatalogError::Refused(_) => AppletError::Forbidden,
        CatalogError::FeatureOff(feature, resolved) => AppletError::FeatureOff(feature, resolved),
        CatalogError::Invalid(reason) | CatalogError::Unsupported(reason) => {
            AppletError::Invalid(reason)
        }
        CatalogError::Conflict(reason) | CatalogError::Capacity(reason) => {
            AppletError::Conflict(reason)
        }
        error @ CatalogError::TableBucket(_) => AppletError::Conflict(error.to_string()),
        // The reason names files that a visitor may not know.
        CatalogError::StorageRules(_) => AppletError::Conflict(
            "the storage rules of the files that this run reads do not allow it here".into(),
        ),
        CatalogError::Unavailable(reason) => AppletError::Unavailable(reason),
        other => AppletError::Storage(other.to_string()),
    }
}

#[derive(Debug, PartialEq)]
enum VisitRunStep {
    Feature,
    Count,
    Start,
}

/// Counts the start against the visitor's caps, then admits the run as the applet's account.
#[derive(Debug, PartialEq)]
pub struct VisitRunOperation {
    applet: Applet,
    visit: Visit,
    node: (NodeId, RealmId),
    disabled_features: BTreeSet<Feature>,
    request: Option<RunRequest>,
    step: VisitRunStep,
}

impl VisitRunOperation {
    pub fn new(
        applet: &Applet,
        visit: Visit,
        node: (NodeId, RealmId),
        request: RunRequest,
    ) -> Self {
        Self {
            applet: applet.clone(),
            visit,
            node,
            disabled_features: BTreeSet::new(),
            request: Some(request),
            step: VisitRunStep::Feature,
        }
    }

    pub fn with_disabled_features(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled_features = disabled;
        self
    }
    /// Narrows the applet account to this visitor's submission folder plus disjoint reference paths
    /// so file-valued workflow parameters cannot read another visitor's uploads.
    fn visitor_auth(&self) -> Result<AuthContext, AppletError> {
        let mut auth = applet_auth(&self.applet, self.node.1).ok_or(AppletError::Forbidden)?;
        let (bucket, folder) = visitor_folder(&self.applet, &self.visit)?;
        let sub_root = self
            .applet
            .grants
            .submissions
            .as_ref()
            .map(|sub| sub.permission_root(self.node.1, self.applet.group_id, self.node.0))
            .unwrap_or_else(|| {
                bucket_permission_path(self.node.1, self.applet.group_id, self.node.0, &bucket)
            });
        let mut restrictions: Vec<PathRestriction> = self
            .applet
            .grants
            .read
            .iter()
            .chain(&self.applet.grants.references)
            .filter(|pattern| !pattern_overlaps_subtree(pattern, &sub_root))
            .map(|pattern| PathRestriction {
                pattern: pattern.clone(),
                permission: Permission::READ,
            })
            .collect();
        let prefix = folder.trim_end_matches('/');
        let path = object_permission_path(
            self.node.1,
            self.applet.group_id,
            self.node.0,
            &bucket,
            prefix,
        );
        let escaped = escape_permission_path(&path);
        restrictions.push(PathRestriction {
            pattern: format!("{escaped}/**"),
            permission: Permission::WRITE,
        });
        restrictions.push(PathRestriction {
            pattern: workflow_permission_path(self.node.1, self.applet.group_id),
            permission: Permission::WRITE,
        });
        auth.path_restrictions = Some(restrictions);
        Ok(auth)
    }
}

impl Operation for VisitRunOperation {
    type Output = AdmittedRun;
    type Error = AppletError;

    fn first(&mut self) -> Result<Next<AdmittedRun>, AppletError> {
        self.visitor_auth()?;
        self.step = VisitRunStep::Feature;
        Ok(Next::Call(feature_call(
            self.node.1,
            self.applet.group_id,
            &self.disabled_features,
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<AdmittedRun>, AppletError> {
        match self.step {
            VisitRunStep::Feature => {
                feature_answer(result)?;
                let caps = caps(&self.applet, self.visit.guest);
                let id = self.applet.applet_id;
                let count = CountVisitOperation::new(id, &self.visit.pseudonym, caps);
                self.step = VisitRunStep::Count;
                Ok(Next::Call(IoCall::child(count)))
            }
            VisitRunStep::Count => {
                result.child::<(), AppletError>()??;
                let request = self.request.take().ok_or(AppletError::Forbidden)?;
                let auth = self.visitor_auth()?;
                let limits = run_limits(&self.applet, self.visit.guest);
                let outside_input = self.visit.guest
                    || self.applet.access == Access::Public
                    || self.applet.guests.is_some();
                let origin = AppletOrigin {
                    applet_id: self.applet.applet_id,
                    outside_input,
                    visitor: Some(self.visit.pseudonym.clone()),
                };
                let start = StartRunOperation::new(&auth, self.node, request)
                    .with_limits(limits)
                    .with_applet(origin)
                    .with_disabled_features(self.disabled_features.clone());
                self.step = VisitRunStep::Start;
                Ok(Next::Call(IoCall::child(start)))
            }
            VisitRunStep::Start => {
                let admitted = result.child::<AdmittedRun, CatalogError>()?;
                admitted.map(Next::Done).map_err(catalog_error)
            }
        }
    }

    fn expected_error(error: &AppletError) -> bool {
        !matches!(error, AppletError::Storage(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::applets::change::tests::applet;
    use aruna_core::applet::record::Folder;

    // A visitor starts only the granted workflow with its own hand-ins and results below its
    // folder; a tool grant or another visitor's file is refused.
    #[test]
    fn runs_stay_inside() {
        let mut applet = applet();
        let visit = Visit {
            pseudonym: "ab".into(),
            guest: true,
        };
        let input = |key: &str| RunInput {
            name: "reads".into(),
            key: key.into(),
            version_id: Ulid::from_bytes([1; 16]),
        };
        let start =
            |applet: &Applet, key: &str| run_request(applet, &visit, Value::Null, vec![input(key)]);
        assert!(matches!(start(&applet, "x"), Err(AppletError::Forbidden)));
        applet.grants.start = Some(StartGrant::Workflow {
            workflow_id: Ulid::from_bytes([2; 16]),
            version: 3,
        });
        assert!(matches!(start(&applet, "x"), Err(AppletError::Conflict(_))));
        applet.grants.submissions = Some(Folder {
            bucket: "uploads".into(),
            prefix: "bakta/".into(),
        });
        let request = start(&applet, "bakta/ab/1-reads.fa").unwrap();
        assert_eq!((request.version, request.inputs.len()), (3, 1));
        assert_eq!(request.output.unwrap().prefix, "bakta/ab/runs");
        for refused in ["bakta/cd/1-reads.fa", "bakta/ab/../cd/1-reads.fa", "other"] {
            assert!(matches!(
                start(&applet, refused),
                Err(AppletError::Forbidden)
            ));
        }
        applet.grants.start = Some(StartGrant::Tool {
            tool_id: "bakta".into(),
            version: "1".into(),
        });
        assert!(workflow_grant(&applet).is_err());
        assert!(matches!(
            start(&applet, "bakta/ab/x"),
            Err(AppletError::Conflict(_))
        ));

        // Visitor auth drops read/reference patterns overlapping the submission folder.
        let realm = aruna_core::structs::identity::realm::RealmId::from_bytes([7; 32]);
        let root = aruna_core::permission_path::role_subtree_root(realm, applet.group_id);
        let node = applet.host_node;
        applet.account = Some(aruna_core::user::id::UserId::local(
            Ulid::from_bytes([9; 16]),
            realm,
        ));
        applet.role_id = Some(Ulid::from_bytes([8; 16]));
        applet.grants.read = vec![
            format!("{root}/data/{node}/uploads/**"),
            format!("{root}/data/{node}/uploads/b\\akta/**"),
            format!("{root}/data/{node}/uploads/ref/**"),
        ];
        applet.grants.references = vec![
            format!("{root}/data/*/uploads/bakta/**"),
            format!("{root}/data/{node}/other/**"),
        ];
        let op = VisitRunOperation::new(
            &applet,
            visit,
            (node, realm),
            RunRequest {
                group_id: applet.group_id,
                workflow_id: Ulid::from_bytes([2; 16]),
                version: 3,
                values: Value::Object(Default::default()),
                inputs: Vec::new(),
                inputs_json: None,
                output: None,
                provenance_crate: false,
                idempotency_key: None,
                placement_site: None,
                secrets: Default::default(),
            },
        );
        let auth = op.visitor_auth().unwrap();
        let patterns: Vec<&str> = auth
            .path_restrictions
            .as_deref()
            .unwrap()
            .iter()
            .map(|r| r.pattern.as_str())
            .collect();
        assert!(patterns.contains(&format!("{root}/data/{node}/uploads/ref/**").as_str()));
        assert!(patterns.contains(&format!("{root}/data/{node}/other/**").as_str()));
        assert!(!patterns.contains(&format!("{root}/data/{node}/uploads/**").as_str()));
        assert!(!patterns.contains(&format!("{root}/data/{node}/uploads/b\\akta/**").as_str()));
        assert!(!patterns.contains(&format!("{root}/data/*/uploads/bakta/**").as_str()));

        // A leading slash in the submission prefix matches intake_key rather than being trimmed.
        applet.grants.submissions = Some(Folder {
            bucket: "uploads".into(),
            prefix: "/bakta/".into(),
        });
        applet.grants.read = vec![format!("{root}/data/{node}/uploads//bakta/**")];
        applet.grants.references = Vec::new();
        let leading = VisitRunOperation::new(
            &applet,
            Visit {
                pseudonym: "ab".into(),
                guest: false,
            },
            (node, realm),
            RunRequest {
                group_id: applet.group_id,
                workflow_id: Ulid::from_bytes([2; 16]),
                version: 3,
                values: Value::Object(Default::default()),
                inputs: Vec::new(),
                inputs_json: None,
                output: None,
                provenance_crate: false,
                idempotency_key: None,
                placement_site: None,
                secrets: Default::default(),
            },
        )
        .visitor_auth()
        .unwrap();
        let leading_pats: Vec<&str> = leading
            .path_restrictions
            .as_deref()
            .unwrap()
            .iter()
            .map(|r| r.pattern.as_str())
            .collect();
        assert!(!leading_pats.contains(&format!("{root}/data/{node}/uploads//bakta/**").as_str()));

        // Glob metacharacters in the submission prefix are escaped in the visitor write grant.
        applet.grants.submissions = Some(Folder {
            bucket: "uploads".into(),
            prefix: "team [1]/".into(),
        });
        applet.grants.read = Vec::new();
        let glob_auth = VisitRunOperation::new(
            &applet,
            Visit {
                pseudonym: "ab".into(),
                guest: false,
            },
            (node, realm),
            RunRequest {
                group_id: applet.group_id,
                workflow_id: Ulid::from_bytes([2; 16]),
                version: 3,
                values: Value::Object(Default::default()),
                inputs: Vec::new(),
                inputs_json: None,
                output: None,
                provenance_crate: false,
                idempotency_key: None,
                placement_site: None,
                secrets: Default::default(),
            },
        )
        .visitor_auth()
        .unwrap();
        let write_pat = glob_auth
            .path_restrictions
            .as_deref()
            .unwrap()
            .iter()
            .find(|r| r.pattern.ends_with("/**"))
            .unwrap();
        assert!(
            write_pat.pattern.ends_with("/uploads/team [[]1[]]/ab/**"),
            "{write_pat:?}"
        );
    }

    #[test]
    fn visitor_runs_paginate() {
        let mut app = applet();
        let realm = RealmId::from_bytes([7; 32]);
        let account = aruna_core::user::id::UserId::local(Ulid::from_bytes([9; 16]), realm);
        app.account = Some(account);
        app.grants.submissions = Some(Folder {
            bucket: "uploads".into(),
            prefix: "bakta/".into(),
        });
        let visit = Visit {
            pseudonym: "ab".into(),
            guest: false,
        };
        let make = |id: Ulid, prefix: &str| WorkflowRunRecord {
            run_id: id,
            realm_id: realm,
            group_id: app.group_id,
            workflow_id: Ulid::from_bytes([2; 16]),
            workflow_name: "w".into(),
            version: 1,
            lineage: id,
            state: aruna_core::structs::execution::workflow_run::RunState::Succeeded,
            node_id: app.host_node,
            created_by: account,
            created_at_ms: 1,
            started_at_ms: None,
            finished_at_ms: Some(2),
            error: None,
            values_json: "{}".into(),
            inputs_json: None,
            output: Some(RunOutput {
                bucket: "uploads".into(),
                prefix: prefix.into(),
                node_id: Some(app.host_node),
                dataset_json: None,
            }),
            outputs: Vec::new(),
            provenance_crate: false,
            provenance_document_id: None,
            provenance_status: None,
            last_event_seq: 0,
            local_only: false,
            origin: None,
            parent_job_id: None,
            claim_token_digest: None,
            attempts: 0,
            steps: Vec::new(),
            resumes_run_id: None,
            repeats_run_id: None,
            cache_scope: aruna_core::structs::execution::workflow_run::CacheScope::Run,
            placement_site: None,
            protected: false,
            secrets: Default::default(),
            path_restrictions: None,
            captured_remote: Vec::new(),
            directory_pins: Vec::new(),
            directory_roots: Vec::new(),
            used_tools: Vec::new(),
            limits: None,
            automation: None,
            applet: Some(AppletOrigin {
                applet_id: app.applet_id,
                outside_input: false,
                visitor: Some("ab".into()),
            }),
            session: None,
            storage_rules: Vec::new(),
            task_bucket: None,
        };
        let r1 = Ulid::from_parts(10, 1);
        let r2 = Ulid::from_parts(20, 2);
        let foreign = Ulid::from_parts(30, 3);
        let mut op = VisitorRunsOperation::new(&app, visit, None, 1);
        assert!(matches!(op.first(), Ok(Next::Call(IoCall::Page { .. }))));
        let rows = vec![
            (
                visitor_run_key(app.applet_id, "ab", foreign),
                Vec::new().into(),
            ),
            (visitor_run_key(app.applet_id, "ab", r2), Vec::new().into()),
            (visitor_run_key(app.applet_id, "ab", r1), Vec::new().into()),
        ];
        assert!(matches!(
            op.next(IoResult::Page { rows, next: None }),
            Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 3
        ));
        let loaded = vec![
            Some(make(foreign, "bakta/other/runs").to_bytes().unwrap().into()),
            Some(make(r2, "bakta/ab/runs").to_bytes().unwrap().into()),
            Some(make(r1, "bakta/ab/runs").to_bytes().unwrap().into()),
        ];
        let Next::Done(page) = op.next(IoResult::Values(loaded)).unwrap() else {
            panic!("expected done");
        };
        assert_eq!(page.runs.len(), 1);
        assert_eq!(page.runs[0].run_id, r2);
        assert_eq!(page.next_cursor, Some(r2));
    }
}
