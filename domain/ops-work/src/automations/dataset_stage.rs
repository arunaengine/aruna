//! Intent-first keyed-create `dataset` stage publishing an RO-Crate below `scope.metadata`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::automation::firing::Firing;
use aruna_core::automation::glob::format_date;
use aruna_core::automation::record::{Automation, StageKind};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{AUTOMATION_CREATES_KEYSPACE, AUTOMATION_INTENTS_KEYSPACE};
use aruna_core::metadata::AuthToken;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::plugin_runs::CallIntent;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::data::identity::ObjectLocation;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_ops_data::metadata::api::MetadataApiError;
use aruna_ops_data::metadata::api::export_types::GetVisibleRequest;
use aruna_ops_data::metadata::forward::authorized_create::{
    CreateAuthorizedError, PinnedCreateOperation,
};
use aruna_ops_data::metadata::forward::pinned::{PinnedCreate, PinnedMintOperation};
use aruna_ops_data::metadata::forward::routed::read::RoutedReadOperation;
use serde_json::json;
use ulid::Ulid;

use super::copy_stage::{StageOutcome, call_intent, stage_intent_id};
use super::run_stage::render_text;
use super::{AutomationError, automation_auth_for};
use crate::plugins::creates::{
    Claim, Lookup, Step as CreateStep, claim_key_in, created_text, next_step, settle_key_in,
};
use crate::plugins::intents::{Begun, begin_in, row_key_in, settled_row_in, unknown_row_in};
use crate::plugins::rows::{StoreError, delete_call};

/// Creates a keyed RO-Crate dataset document below `scope.metadata` describing delivered files.
#[derive(Debug, PartialEq)]
pub struct DatasetStageOp {
    auto: Automation,
    firing: Firing,
    stage_name: String,
    stage_id: Ulid,
    from_stage: String,
    metadata_path: String,
    name: String,
    description: String,
    license: Option<String>,
    public: bool,
    local: (NodeId, RealmId),
    auth: Option<AuthContext>,
    intent: CallIntent,
    pinned: Option<Box<PinnedCreate>>,
    claim: Claim,
    lookup: Option<Lookup>,
    phase: DatasetPhase,
}

#[derive(Debug, PartialEq)]
enum DatasetPhase {
    Begin,
    Mint,
    Claim,
    Lookup,
    Create,
    SettleKey(Result<Ulid, String>),
    RecordIntent(StageOutcome),
}

impl Operation for DatasetStageOp {
    type Output = StageOutcome;
    type Error = AutomationError;

    /// The begun intent makes this run the only writer; a rerun would end as unknown.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<StageOutcome>, AutomationError> {
        let auth = automation_auth_for(&self.auto, &self.firing.spec, self.local.1)
            .ok_or_else(|| AutomationError::Conflict("automation has no active account".into()))?;
        self.auth = Some(auth);
        let begin = begin_in(
            AUTOMATION_INTENTS_KEYSPACE,
            self.stage_id,
            self.intent.clone(),
        );
        Ok(Next::Call(IoCall::child(begin)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<StageOutcome>, AutomationError> {
        match std::mem::replace(&mut self.phase, DatasetPhase::Begin) {
            DatasetPhase::Begin => match result
                .child::<Begun, StoreError>()?
                .map_err(|e| AutomationError::Storage(e.detail()))?
            {
                Begun::Fresh => {
                    let auth = self.auth.as_ref().ok_or(IoError::Unfinished)?;
                    let actor = Actor {
                        node_id: self.local.0,
                        user_id: auth.user_id,
                        realm_id: self.local.1,
                    };
                    let payload = self.rocrate_payload()?;
                    let mint = PinnedMintOperation::new(
                        actor,
                        (self.auto.group_id, &self.metadata_path),
                        (payload, Some(format!("automation {}", self.auto.name))),
                    );
                    self.phase = DatasetPhase::Mint;
                    Ok(Next::Call(IoCall::child(mint)))
                }
                Begun::Settled(reply) => {
                    let doc_id = reply
                        .split_whitespace()
                        .next()
                        .and_then(|s| Ulid::from_string(s).ok())
                        .ok_or_else(|| {
                            AutomationError::Storage("invalid dataset receipt".into())
                        })?;
                    Ok(Next::Done(StageOutcome::Dataset(doc_id)))
                }
                Begun::Changed | Begun::Unknown(_) => Ok(Next::Done(StageOutcome::NeedsAttention(
                    "dataset create outcome unknown".into(),
                    None,
                ))),
            },
            DatasetPhase::Mint => {
                let minted = match result.child::<PinnedCreate, CreateAuthorizedError>()? {
                    Ok(minted) => minted,
                    Err(err) => {
                        let key =
                            row_key_in(AUTOMATION_INTENTS_KEYSPACE, self.stage_id, &self.intent);
                        self.phase =
                            DatasetPhase::RecordIntent(StageOutcome::Failed(err.to_string()));
                        return Ok(Next::Call(delete_call(vec![key])));
                    }
                };
                let auth = self.auth.as_ref().ok_or(IoError::Unfinished)?;
                let claim = claim_key_in(
                    AUTOMATION_CREATES_KEYSPACE,
                    (self.auto.automation_id, auth.user_id, &self.key_name()),
                    minted,
                );
                self.phase = DatasetPhase::Claim;
                Ok(Next::Call(IoCall::child(claim)))
            }
            DatasetPhase::Claim => {
                let (pinned, claim) = result
                    .child::<(PinnedCreate, Claim), StoreError>()?
                    .map_err(|e| AutomationError::Storage(e.detail()))?;
                self.pinned = Some(Box::new(pinned));
                self.claim = claim;
                self.dispatch()
            }
            DatasetPhase::Lookup => {
                let found = result.child::<MetadataRegistryRecord, MetadataApiError>()?;
                self.lookup = Some(match found {
                    Ok(rec) => Lookup::Found(rec.establishing_event_id),
                    Err(MetadataApiError::NotFound) => Lookup::Missing,
                    Err(_) => Lookup::Unreachable,
                });
                self.dispatch()
            }
            DatasetPhase::Create => {
                let auth = self.auth.as_ref().ok_or(IoError::Unfinished)?;
                match result.child::<MetadataRegistryRecord, CreateAuthorizedError>()? {
                    Ok(rec) => {
                        let settle = settle_key_in(
                            AUTOMATION_CREATES_KEYSPACE,
                            (self.auto.automation_id, auth.user_id, &self.key_name()),
                            false,
                        );
                        self.phase = DatasetPhase::SettleKey(Ok(rec.document_id));
                        Ok(Next::Call(IoCall::child(settle)))
                    }
                    Err(
                        err @ (CreateAuthorizedError::EmptyPath | CreateAuthorizedError::Forbidden),
                    ) => {
                        let settle = settle_key_in(
                            AUTOMATION_CREATES_KEYSPACE,
                            (self.auto.automation_id, auth.user_id, &self.key_name()),
                            true,
                        );
                        self.phase = DatasetPhase::SettleKey(Err(err.to_string()));
                        Ok(Next::Call(IoCall::child(settle)))
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        let row = unknown_row_in(
                            AUTOMATION_INTENTS_KEYSPACE,
                            self.stage_id,
                            &self.intent,
                            &msg,
                        )
                        .map_err(|e| AutomationError::Storage(e.detail()))?;
                        self.phase =
                            DatasetPhase::RecordIntent(StageOutcome::NeedsAttention(msg, None));
                        Ok(Next::Call(IoCall::Write(vec![row])))
                    }
                }
            }
            DatasetPhase::SettleKey(outcome) => {
                let _ = result.child::<(), StoreError>()?;
                match outcome {
                    Ok(doc_id) => {
                        let row = settled_row_in(
                            AUTOMATION_INTENTS_KEYSPACE,
                            self.stage_id,
                            &self.intent,
                            created_text(&doc_id, &Ulid::nil()),
                        )
                        .map_err(|e| AutomationError::Storage(e.detail()))?;
                        self.phase = DatasetPhase::RecordIntent(StageOutcome::Dataset(doc_id));
                        Ok(Next::Call(IoCall::Write(vec![row])))
                    }
                    Err(msg) => {
                        let key =
                            row_key_in(AUTOMATION_INTENTS_KEYSPACE, self.stage_id, &self.intent);
                        self.phase = DatasetPhase::RecordIntent(StageOutcome::Failed(msg));
                        Ok(Next::Call(delete_call(vec![key])))
                    }
                }
            }
            DatasetPhase::RecordIntent(outcome) => {
                result.done()?;
                Ok(Next::Done(outcome))
            }
        }
    }
}

impl DatasetStageOp {
    pub fn new(
        auto: Automation,
        firing: Firing,
        stage_idx: usize,
        local: (NodeId, RealmId),
    ) -> Result<Self, AutomationError> {
        let (stage_name, from_stage, metadata_path, name_template, description, license, public) =
            match firing.spec.stages.get(stage_idx) {
                Some(stage) => match &stage.kind {
                    StageKind::Dataset {
                        from_stage,
                        metadata_path,
                        name_template,
                        description,
                        license,
                        public,
                    } => (
                        stage.name.clone(),
                        from_stage.clone(),
                        metadata_path.clone(),
                        name_template.clone(),
                        description.clone(),
                        license.clone(),
                        *public,
                    ),
                    _ => {
                        return Err(AutomationError::Invalid(
                            "stage is not a dataset stage".into(),
                        ));
                    }
                },
                None => return Err(AutomationError::Invalid("missing dataset stage".into())),
            };
        let name = render_text(&name_template, &firing);
        let stage_id = stage_intent_id(firing.firing_id, &stage_name);
        let intent = call_intent(0, &[metadata_path.as_bytes(), name.as_bytes()]);
        Ok(Self {
            auto,
            firing,
            stage_name,
            stage_id,
            from_stage,
            metadata_path,
            name,
            description,
            license,
            public,
            local,
            auth: None,
            intent,
            pinned: None,
            claim: Claim::Fresh,
            lookup: None,
            phase: DatasetPhase::Begin,
        })
    }

    fn key_name(&self) -> String {
        format!("{}:{}", self.firing.firing_id, self.stage_name)
    }

    fn rocrate_payload(&self) -> Result<CreateDocumentPayload, AutomationError> {
        let mut parts = Vec::new();
        let mut graph = vec![json!({
            "@id": "ro-crate-metadata.json",
            "@type": "CreativeWork",
            "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
            "about": {"@id": "./"}
        })];
        if let Some(stage) = self
            .firing
            .stages
            .iter()
            .find(|s| s.name == self.from_stage)
        {
            for file in &stage.receipt.copied {
                let place = (&*file.dest_bucket, &*file.dest_key);
                let id = self.file_id(place, Some(file.dest_version), None);
                parts.push(json!({"@id": id}));
                graph.push(json!({"@id": id, "@type": "File", "contentSize": file.bytes}));
            }
            if parts.is_empty() {
                for file in &stage.receipt.outputs {
                    if let (Some(bucket), Some(key)) = (&file.bucket, &file.key) {
                        let version = file.version_id.as_ref().and_then(|v| v.parse().ok());
                        let id = self.file_id((bucket, key), version, file.node_id);
                        parts.push(json!({"@id": id}));
                        graph.push(json!({"@id": id, "@type": "File", "name": file.name}));
                    }
                }
            }
        }
        let mut root = json!({
            "@id": "./",
            "@type": "Dataset",
            "name": self.name,
            "description": self.description,
            "datePublished": format_date(self.firing.created_at_ms),
            "hasPart": parts,
        });
        if let Some(lic) = &self.license {
            root["license"] = json!(lic);
        }
        if let Some(run_id) = self
            .firing
            .stages
            .iter()
            .find_map(|s| s.receipt.workflow_run_id)
        {
            root["isBasedOn"] = json!({"@id": format!("/compute/workflow-runs/{run_id}")});
        }
        graph.push(root);
        let crate_json = json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": graph,
        });
        let jsonld = serde_json::to_string(&crate_json)
            .map_err(|e| AutomationError::Storage(e.to_string()))?;
        Ok(CreateDocumentPayload::RoCrate { jsonld })
    }

    /// The id a share or an export resolves: the exact version, else the place in the bucket.
    fn file_id(
        &self,
        (bucket, key): (&str, &str),
        version: Option<Ulid>,
        node: Option<NodeId>,
    ) -> String {
        let (realm, node) = (self.local.1, node.unwrap_or(self.local.0));
        match version.map(|version| VersionedObjectArn::new(realm, node, bucket, key, version)) {
            Some(Ok(exact)) => exact.to_w3id(),
            _ => {
                let (bucket, key) = (bucket.into(), key.into());
                ObjectLocation { bucket, key }.to_url()
            }
        }
    }

    fn dispatch(&mut self) -> Result<Next<StageOutcome>, AutomationError> {
        let pinned = self.pinned.as_ref().ok_or(IoError::Unfinished)?;
        let auth = self.auth.clone().ok_or(IoError::Unfinished)?;
        let actor = Actor {
            node_id: self.local.0,
            user_id: auth.user_id,
            realm_id: self.local.1,
        };
        match next_step(self.claim, self.lookup) {
            CreateStep::Dispatch => {
                let extras = PolicyRequestExtras::operation("automation.metadata.create");
                let op = PinnedCreateOperation::new(
                    (actor, Some(self.local.0)),
                    (auth, extras),
                    (**pinned).clone(),
                )
                .with_public(self.public);
                self.phase = DatasetPhase::Create;
                Ok(Next::Call(IoCall::child(op)))
            }
            CreateStep::Lookup => {
                let req = GetVisibleRequest {
                    document_id: pinned.document_id,
                    auth: Some(auth.clone()),
                };
                let read = RoutedReadOperation::new(
                    Some(self.local.0),
                    self.local.1,
                    req,
                    Some(AuthToken::Internal(auth)),
                );
                self.phase = DatasetPhase::Lookup;
                Ok(Next::Call(IoCall::child(read)))
            }
            CreateStep::Adopt(_) => {
                let doc_id = pinned.document_id;
                let settle = settle_key_in(
                    AUTOMATION_CREATES_KEYSPACE,
                    (self.auto.automation_id, auth.user_id, &self.key_name()),
                    false,
                );
                self.phase = DatasetPhase::SettleKey(Ok(doc_id));
                Ok(Next::Call(IoCall::child(settle)))
            }
            CreateStep::Unknown => {
                let msg = "earlier dataset create could not be verified".to_string();
                let row = unknown_row_in(
                    AUTOMATION_INTENTS_KEYSPACE,
                    self.stage_id,
                    &self.intent,
                    &msg,
                )
                .map_err(|e| AutomationError::Storage(e.detail()))?;
                self.phase = DatasetPhase::RecordIntent(StageOutcome::NeedsAttention(msg, None));
                Ok(Next::Call(IoCall::Write(vec![row])))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use aruna_core::automation::firing::{CopiedFile, StageState, TriggerPayload};
    use aruna_core::automation::record::{Spec, Stage, Trigger, When};
    use aruna_core::automation::scope::Scope;
    use aruna_core::metadata::api::{ExportMetadataResult, RoCrateExportView};
    use aruna_core::structs::execution::workflow_run::RunFile;
    use aruna_core::structs::identity::features::{Feature, FeatureMode};
    use aruna_core::structs::storage::data::identity::DataIdentity;
    use aruna_ops_data::metadata::api::export::ExportOperation;
    use aruna_ops_data::metadata::api::export_types::ExportMetadataRequest;
    use aruna_ops_data::metadata::live_records::LiveRecordOperation;
    use aruna_ops_data::metadata::public_preview::is_file;
    use aruna_runner::driver::drive;
    use aruna_test_harness::metadata::process_materialization_batch;
    use aruna_test_harness::plugins::{Fixture, edit_config};
    use aruna_test_harness::projection::drain_projection_queue;

    use super::*;
    use crate::automations::flow_tests::Env;

    #[tokio::test]
    async fn dataset_matches_stage() {
        // A dataset is stored as public exactly when its approved stage says so, and names the
        // files of the stage so that a share or an export finds them.
        let fixture = Fixture::new().await;
        edit_config(&fixture, |config| {
            let on = FeatureMode::Scoped {
                default: true,
                groups: BTreeMap::new(),
            };
            config.features.insert(Feature::Automations, on.clone());
            config.features.insert(Feature::Workflows, on);
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta");
        let node = fixture.actor.node_id;
        let options = aruna_rdf_graph::GraphOptions::default();
        let mut ctx = fixture.ctx.clone();
        let storage = ctx.storage_handle.clone();
        let graph = aruna_rdf_graph::GraphHandle::open(&path, node, None, storage, options);
        let graph = graph.unwrap();
        ctx.storage_handle.install_metadata_indexes(path);
        ctx.graph_handle = Some(graph);
        let env = Env {
            ctx,
            realm: fixture.actor.realm_id,
            node,
            group: fixture.group_id,
            owner: fixture.auth(),
            member: fixture.auth(),
            stranger: fixture.auth(),
        };
        for public in [true, false] {
            let stage = |name: &str, needs: Vec<String>, kind| Stage {
                name: name.into(),
                needs: Some(needs),
                when: When::Passed,
                kind,
            };
            let workflow_id = Ulid::from_bytes([62; 16]);
            let run = StageKind::Run {
                workflow_id,
                version: 1,
                values_json: "{}".into(),
                inputs_json: None,
                output_bucket: None,
                output_prefix: None,
                placement_site: None,
                secrets: BTreeMap::new(),
                provenance_crate: false,
            };
            let dataset = StageKind::Dataset {
                from_stage: "run".into(),
                metadata_path: format!("results/{public}"),
                name_template: "Results".into(),
                description: "Results of a run".into(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".into()),
                public,
            };
            let spec = Spec {
                triggers: vec![Trigger::Manual { form_json: None }],
                conditions: Default::default(),
                stages: vec![
                    stage("run", Vec::new(), run),
                    stage("publish", vec!["run".into()], dataset),
                ],
                scope: Scope {
                    metadata: vec!["results".into()],
                    workflows: vec![(workflow_id, 1)],
                    ..Scope::default()
                },
            };
            let auto = env.create_active(spec.clone()).await;
            let mut firing = Firing::new(
                Ulid::generate(),
                auto.automation_id,
                auto.group_id,
                auto.revision,
                &spec,
                TriggerPayload::Manual {
                    values_json: "{}".into(),
                    actor: env.owner.user_id,
                },
                10,
            );
            firing.stages[0].state = StageState::Succeeded;
            let version = Ulid::from_bytes([7; 16]);
            let output = |key: &str, version_id| RunFile {
                name: key.into(),
                bucket: Some("out".into()),
                key: Some(key.into()),
                version_id,
                ..RunFile::default()
            };
            firing.stages[0].receipt.outputs = vec![
                output("runs/my report.html", Some(version.to_string())),
                output("runs/log.txt", None),
            ];
            if !public {
                firing.stages[0].receipt.copied = vec![CopiedFile {
                    source_key: "runs/my report.html".into(),
                    source_version: version,
                    dest_bucket: "kept".into(),
                    dest_key: "my report.html".into(),
                    dest_version: version,
                    bytes: 4,
                }];
            }
            let stage = DatasetStageOp::new(auto, firing, 1, (env.node, env.realm)).unwrap();
            let outcome = drive(stage, &env.ctx).await.unwrap();
            let StageOutcome::Dataset(document_id) = outcome else {
                panic!("expected a dataset: {outcome:?}");
            };
            drain_projection_queue(&env.ctx).await.unwrap();
            let stored = drive(LiveRecordOperation::new(document_id), &env.ctx).await;
            let stored = stored.unwrap().map(|record| record.public);
            assert_eq!(stored, Some(public));

            process_materialization_batch(&env.ctx).await.unwrap();
            let request = ExportMetadataRequest {
                document_id,
                auth: Some(env.owner.clone()),
                view: RoCrateExportView::Full,
                limit: None,
                offset: None,
                after: None,
            };
            let export = drive(ExportOperation::new(env.realm, request), &env.ctx).await;
            let Ok(ExportMetadataResult::Full { jsonld, .. }) = export else {
                panic!("expected the stored crate: {export:?}");
            };
            let document: serde_json::Value = serde_json::from_str(&jsonld).unwrap();
            let found = |entity: &serde_json::Value| {
                let read = DataIdentity::read(entity["@id"].as_str().unwrap(), &[]);
                (read.exact.map(|exact| exact.to_string()))
                    .or(read.location.map(|place| place.to_url()))
            };
            let mut files: Vec<_> = (document["@graph"].as_array().unwrap().iter())
                .filter(|entity| is_file(&entity["@type"]))
                .map(found)
                .collect();
            files.sort();
            let exact = |object: &str| {
                let (realm, node) = (env.realm, env.node);
                Some(format!("arn:aruna:{realm}:{node}:s3/{object}@{version}"))
            };
            let expected = match public {
                true => vec![
                    exact("out/runs/my%20report.html"),
                    Some("s3://out/runs/log.txt".into()),
                ],
                false => vec![exact("kept/my%20report.html")],
            };
            assert_eq!(files, expected, "{jsonld}");
        }
    }
}
