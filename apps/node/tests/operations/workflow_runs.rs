//! Tests single-node workflow catalog, run lifecycle, provenance crates, secrets and encryption.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use aruna::inbound::initialize_held_holder;
use aruna_api::cors::CorsConfig;
use aruna_api::monitoring::{Readiness, StartWait};
use aruna_api::s3::server::{S3Server, S3ServerHandle, S3Settings};
use aruna_compute::registry::ExecutorRegistry;
use aruna_core::compute::Secret;
use aruna_core::credential_encryption::CredentialEncryptionKey;
use aruna_core::effects::StorageEffect;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, DISTRIBUTION_KEYSPACE, NODE_INFO_KEYSPACE,
    REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE, USER_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
    WORKFLOW_TASK_KEYSPACE,
};
use aruna_core::metrics::NodeMetrics;
use aruna_core::node::vault::NodeVaultKey;
use aruna_core::request_policy::{PolicyKind, RequestPolicy};
use aruna_core::secrets::{
    Delivery, ResponseExposure, SecretConsumer, SecretFields, SecretKind, SecretName, UseRule,
};
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::execution::job::family::LogicalJobSpec;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{
    JobPayload, OutputDestination, RoCrateLimits, parse_workflow_secrets, run_area_bucket,
};
use aruna_core::structs::execution::job::local::{JobError, JobErrorKind, JobRecord};
use aruna_core::structs::execution::workflow::{StoredWorkflowLanguage, WorkflowVisibility};
use aruna_core::structs::execution::workflow_run::{
    RunOutput, RunState, WorkflowRunRecord, WorkflowSecretBinding, WorkflowSecretScope,
    WorkflowTaskRecord, run_key, task_key,
};
use aruna_core::structs::identity::auth::{Permission, Role, SessionKind, SessionRef};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::distribution::snapshot::{DistributionView, SignedSnapshot};
use aruna_core::structs::storage::distribution::{DistributionMember, KeyRange};
use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
use aruna_core::structs::storage::node_info::{
    AdvertisementEpoch, NodeInfoDocument, NodeUrls, NodeUtilization, node_info_key,
};
use aruna_core::structs::storage::origin::VersionOrigin;
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect, WorkflowHost};
use aruna_ops_data::distribution::inventory::open_ranges;
use aruna_ops_data::distribution::test_record::{
    binding, member, realm as test_realm, record, secret,
};
use aruna_ops_data::metadata::record_reads::DocumentRecordOperation;
use aruna_ops_data::s3::object::head::{HeadObjectInput, HeadObjectOperation};
use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use aruna_ops_data::transfer::origin::ReadOriginOperation;
use aruna_ops_identity::secrets::SecretChange;
use aruna_ops_identity::secrets::node::{NodeChange, NodeSecretOperation};
use aruna_ops_work::jobs::lifecycle::family_reads::FamilyProjectionOperation;
use aruna_ops_work::jobs::lifecycle::submit_external::IngressNode;
use aruna_ops_work::jobs::workflow::credential::RunIdentity;
use aruna_ops_work::jobs::workflow::inputs::LoadInputsOperation;
use aruna_ops_work::jobs::workflow::vault_secrets::ReleaseVaultSecrets;
use aruna_ops_work::workflows::CatalogError;
use aruna_ops_work::workflows::import::{CreateWorkflowOperation, NewWorkflow, SourceInput};
use aruna_ops_work::workflows::runs::admit::{PinnedInput, RunRequest, StartRunOperation};
use aruna_ops_work::workflows::runs::control::{Follow, FollowRunOperation};
use aruna_ops_work::workflows::runs::data::{
    WriteBody, WriteObjectOperation, address_of, upload_target,
};
use aruna_ops_work::workflows::runs::events::ReadEventsOperation;
use aruna_ops_work::workflows::runs::provenance::{
    RunCrateOperation, WriteProvenanceOperation, status,
};
use aruna_ops_work::workflows::runs::reads::RunSnapshotOperation;
use aruna_ops_work::workflows::runs::run::{
    AnswerCallOperation, ApplyEventOperation, CallNode, FinishRunOperation, PrepareRunOperation,
    Prepared,
};
use aruna_ops_work::workflows::runs::tasks::{task_key_of, task_spec};
use aruna_ops_work::workflows::versions::GetVersionOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_runner::testing::{read_value, seed_bucket, write_entries, write_value};
use aruna_scheduler::shutdown::Shutdown;
use aruna_workflow_contract::host::{
    DirectInput, SecretPlaceholder, StartTask, TaskFinished, TaskFolders, TaskResources,
};
use aruna_workflow_contract::message::{LiveWorkflowEvent, TaskChange, TaskState};
use aruna_workflow_contract::preflight::{GraphNode, NodeKind, SourceFile, WorkflowGraph};
use aruna_workflow_contract::{
    ContractError, HostRpcRequest, HostRpcResult, PreflightKind, PreflightResult,
};
use futures_util::StreamExt;
use serde_json::json;
use tokio_util::sync::CancellationToken;
use ulid::Ulid;

use super::output_versioning::capture_on;
use crate::federation_regime::workflow_federation::{align_task, seed_blob, seed_policy};
use crate::topology::{TestNode, TestResult, Topology, stop_node, wait_until};

const CWL: &str = "cwlVersion: v1.2\nclass: CommandLineTool\nbaseCommand: echo\n";
const SAMPLE: &[u8] = b"sample-input\n";

struct ScriptedHost;

#[async_trait::async_trait]
impl WorkflowHost for ScriptedHost {
    async fn serve(&self, effect: WorkflowEffect) -> WorkflowAnswer {
        match effect {
            WorkflowEffect::Preflight(PreflightKind::Check { .. }) => {
                WorkflowAnswer::Preflight(Ok(PreflightResult::Check {
                    runnable: true,
                    report_json: json!({"language": "cwl", "parts": []}),
                    images: vec!["debian:stable-slim".into()],
                }))
            }
            WorkflowEffect::Preflight(PreflightKind::Inspect { .. }) => {
                WorkflowAnswer::Preflight(Ok(PreflightResult::Inspect {
                    form_json: json!({"schema": {"type": "object"}}),
                    graph: WorkflowGraph {
                        nodes: vec![GraphNode {
                            id: "echo".into(),
                            label: "echo".into(),
                            kind: NodeKind::Step,
                            tool: None,
                            version: None,
                            file: None,
                            line: None,
                        }],
                        edges: Vec::new(),
                    },
                }))
            }
            WorkflowEffect::Preflight(_) => WorkflowAnswer::Preflight(Err(
                aruna_core::workflow::WorkflowError::Refused(ContractError::unsupported("test")),
            )),
            WorkflowEffect::Open { .. } => WorkflowAnswer::Opened(Ok(())),
            WorkflowEffect::Send { .. } => WorkflowAnswer::Sent(Ok(())),
            WorkflowEffect::Receive { .. } => WorkflowAnswer::Received(Ok(None)),
            WorkflowEffect::Close { .. } => WorkflowAnswer::Closed(Ok(())),
            WorkflowEffect::WakeRun { .. } => WorkflowAnswer::RunWoken,
        }
    }
}

fn with_workflow(node: &TestNode) -> DriverContext {
    let mut ctx = (*node.context).clone();
    let registry = ExecutorRegistry::new().with_workflow(Arc::new(ScriptedHost));
    ctx.compute_handle = Some(Arc::new(registry));
    ctx
}

async fn put_object(
    realm: &Topology,
    node: &TestNode,
    group_id: GroupId,
    bucket: &str,
    key: &str,
    data: &'static [u8],
) -> TestResult<Ulid> {
    let result = drive(
        PutObjectOperation::new(PutObjectConfig {
            user_id: realm.user_id,
            group_id,
            realm_id: realm.realm_id,
            node_id: node.node_id(),
            request: PutObjectInput {
                bucket: bucket.to_owned(),
                key: key.to_owned(),
                content_length: Some(data.len() as u64),
                body: Some(BackendStream::new(tokio_util::io::ReaderStream::new(data))
                    as BackendStream<Result<bytes::Bytes, StreamError>>),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: None,
            routing: RoutingSnapshot::single(group_id),
        }),
        node.context.as_ref(),
    )
    .await?;
    Ok(result.version_id)
}

fn new_workflow(group_id: GroupId) -> NewWorkflow {
    NewWorkflow {
        group_id,
        name: "hello".to_owned(),
        description: Some("End-to-end test workflow".to_owned()),
        language: Some(StoredWorkflowLanguage::Cwl),
        visibility: WorkflowVisibility::Group,
        source: SourceInput::Upload {
            entrypoint: "hello.cwl".to_owned(),
            files: vec![SourceFile {
                path: "hello.cwl".to_owned(),
                content: CWL.as_bytes().to_vec(),
                executable: false,
            }],
        },
    }
}

/// Imports a workflow, runs it end-to-end with pinned inputs, secret bindings and a published
/// realm RO-Crate, then enforces secret-scoped repeat permissions.
#[tokio::test]
async fn drives_workflow_lifecycle() -> TestResult<()> {
    let realm = Topology::spawn(2, 0, 1).await?;
    let group_id = realm.seed_group().await?;
    let other_user = UserId::local(Ulid::generate(), realm.realm_id);
    realm.grant_group_user(group_id, other_user).await?;

    let node = realm.family_nodes()[0];
    let ctx = with_workflow(node);
    let owner = realm.auth_context();
    let other = realm.auth_for(other_user);
    seed_bucket(&ctx, "results", group_id, realm.user_id, Vec::new()).await;
    let input_ver = put_object(&realm, node, group_id, "results", "in.txt", SAMPLE).await?;
    ctx.storage_handle.open_vault(NodeVaultKey::random());

    let created = drive(
        CreateWorkflowOperation::new(&owner, node.node_id(), new_workflow(group_id)),
        &ctx,
    )
    .await?;
    let view = drive(
        GetVersionOperation::new(&owner, created.workflow_id, created.version),
        &ctx,
    )
    .await?;
    assert_eq!(view.workflow.name, "hello");

    drive(
        NodeSecretOperation::new(NodeChange {
            realm_id: realm.realm_id,
            node_id: node.node_id(),
            actor: realm.user_id,
            change: SecretChange::Create {
                name: SecretName::try_from("node-token".to_owned())?,
                kind: SecretKind::parse("bearer").unwrap(),
                description: String::new(),
                settings: BTreeMap::new(),
                uses: vec![UseRule {
                    consumer: SecretConsumer::Workflow {
                        workflow_id: created.workflow_id,
                    },
                    delivery: Delivery::Value,
                    origins: Vec::new(),
                    paths: Vec::new(),
                    methods: Vec::new(),
                    response: ResponseExposure::Status,
                    groups: vec![group_id],
                }],
                fields: SecretFields::new(BTreeMap::from([(
                    "token".to_owned(),
                    Secret::new("synthetic-workflow-secret".to_owned()),
                )])),
            },
            now_ms: aruna_core::time::unix_timestamp_millis(),
            write_id: Ulid::generate(),
        }),
        &ctx,
    )
    .await?;

    let mut secrets = BTreeMap::new();
    secrets.insert(
        "API_TOKEN".to_owned(),
        WorkflowSecretBinding {
            scope: WorkflowSecretScope::User,
            name: SecretName::try_from("my-token".to_owned())?,
            field: None,
        },
    );
    secrets.insert(
        "NODE_TOKEN".to_owned(),
        WorkflowSecretBinding {
            scope: WorkflowSecretScope::Node,
            name: SecretName::try_from("node-token".to_owned())?,
            field: None,
        },
    );
    let request = RunRequest {
        group_id,
        workflow_id: created.workflow_id,
        version: created.version,
        values: json!({"message": "hello"}),
        inputs: vec![PinnedInput {
            name: "sample".to_owned(),
            bucket: "results".to_owned(),
            key: "in.txt".to_owned(),
            version_id: input_ver,
            source_node_id: Some(node.node_id()),
        }],
        inputs_json: None,
        output: Some(RunOutput {
            bucket: "results".to_owned(),
            prefix: "out/".to_owned(),
            node_id: None,
            dataset_json: None,
        }),
        provenance_crate: true,
        idempotency_key: Some("e2e-run-1".to_owned()),
        placement_site: None,
        secrets,
    };
    let serving = (node.node_id(), realm.realm_id);
    let admitted = drive(StartRunOperation::new(&owner, serving, request), &ctx).await?;
    assert!(admitted.created);
    assert!(!admitted.record.local_only);
    let run_id = admitted.record.run_id;

    let spec = aruna_core::structs::execution::workflow_run::WorkflowRunSpec {
        run_id,
        group_id,
        created_by: realm.user_id,
        realm_id: realm.realm_id,
    };
    let prepared = drive(
        PrepareRunOperation::new(&spec, node.node_id(), "blake3:claim".into()),
        &ctx,
    )
    .await?;
    let Prepared::Ready(started) = prepared else {
        panic!("the run starts: {prepared:?}");
    };

    // Build a real secret-bearing child spec and release its vault secret against the stored run.
    let task_req = StartTask {
        task_id: Some(1),
        step_id: "echo".into(),
        name: "echo-1".into(),
        attempt: 1,
        task_key_seed: "echo-seed".into(),
        spec_json: json!({}),
        image: Some("debian:stable-slim".into()),
        command_wrapper_bytes: b"#!/bin/sh\necho ok\n".to_vec(),
        folders: TaskFolders {
            work: "/work".into(),
            control: "/control".into(),
            home: "/home".into(),
        },
        direct_inputs: Vec::new(),
        staged_files: Vec::new(),
        expected_outputs: Vec::new(),
        resources: TaskResources {
            cpus: 1,
            memory_bytes: None,
            disk_bytes: None,
            gpus: 0,
            time_seconds: None,
        },
        site: None,
        step_settings: None,
        saved_results: Default::default(),
        network_allowed: false,
        secret_placeholders: vec![SecretPlaceholder {
            name: "NODE_TOKEN".into(),
            placeholder: "aruna-secret:NODE_TOKEN".into(),
            env_name: Some("NODE_TOKEN".into()),
        }],
    };
    let child_spec = task_spec(&admitted.record, &task_req, &task_key_of("echo-seed"))?;
    let child_bindings = parse_workflow_secrets(&child_spec.tags)?;
    let released = drive(
        ReleaseVaultSecrets::new(
            RunIdentity {
                job_id: JobId::from_bytes([7; 16]),
                user_id: realm.user_id,
                group_id,
                realm_id: realm.realm_id,
                node_id: node.node_id(),
            },
            run_id,
            child_bindings,
        ),
        &ctx,
    )
    .await
    .map_err(|error| format!("secret release failed: {error:?}"))?;
    assert_eq!(released["NODE_TOKEN"].expose(), "synthetic-workflow-secret");

    // Deliver the task output through the coordinator's DeliverOutput RPC and inspect stored output.
    let call_node = CallNode {
        node_id: node.node_id(),
        realm_id: realm.realm_id,
        routing: NodeRouting::default(),
        ingress: IngressNode {
            local: node.node_id(),
            realm_id: realm.realm_id,
            now_ms: 100,
            fresh: BTreeMap::new(),
        },
        disabled: Default::default(),
    };
    let delivery = drive(
        AnswerCallOperation::new(
            (*started).clone(),
            call_node,
            1,
            HostRpcRequest::DeliverOutput {
                source_ref: format!("aruna://results/in.txt?version={input_ver}"),
                target_path: "said.txt".into(),
                create_only: false,
            },
        ),
        &ctx,
    )
    .await?;
    let HostRpcResult::Delivered { location } = delivery else {
        return Err(format!("expected delivery result, got {:?}", delivery).into());
    };
    let out_ver = location
        .split_once("?version=")
        .map(|(_, v)| v.to_owned())
        .ok_or("delivered output location must carry a version id")?;
    let after_deliver = drive(RunSnapshotOperation::new(&owner, run_id), &ctx).await?;
    assert_eq!(after_deliver.record.outputs.len(), 1);
    assert_eq!(after_deliver.record.outputs[0].name, "said.txt");
    assert_eq!(
        after_deliver.record.outputs[0].size,
        Some(SAMPLE.len() as u64)
    );
    assert_eq!(
        after_deliver.record.outputs[0].version_id.as_deref(),
        Some(out_ver.as_str())
    );

    let task_done = LiveWorkflowEvent::TaskChanged(TaskChange {
        task_id: 1,
        step: "echo".into(),
        name: "echo-1".into(),
        attempt: Some(1),
        state: TaskState::Finished,
        time_ms: 100,
        started_ms: Some(10),
        ended_ms: Some(100),
        exit_code: Some(0),
        cached: false,
        error: None,
    });
    drive(ApplyEventOperation::new(run_id, &task_done), &ctx).await?;
    let ended = drive(
        FinishRunOperation::new(&after_deliver.record, RunState::Succeeded, None),
        &ctx,
    )
    .await?;
    assert_eq!(ended.state, RunState::Succeeded);

    let written = drive(WriteProvenanceOperation::new(run_id, serving), &ctx).await?;
    assert_eq!(written.provenance_status.as_deref(), Some(status::WRITTEN));
    let doc_id = written
        .provenance_document_id
        .ok_or("written workflow crate has a document id")?;

    wait_until(
        "published workflow RO-Crate reaches realm",
        node.node_id(),
        || async {
            for member in &realm.nodes {
                if let Ok(Some(record)) = drive(
                    DocumentRecordOperation::new(doc_id),
                    member.context.as_ref(),
                )
                .await
                {
                    assert_eq!(record.group_id, group_id);
                    return true;
                }
            }
            false
        },
    )
    .await?;

    let events = drive(ReadEventsOperation::new(&owner, run_id, 0, 32), &ctx).await?;
    assert!(
        events.events.len() >= 4,
        "events replayed: {}",
        events.events.len()
    );

    // A non-creator group member cannot repeat a run that binds User secrets.
    let refused = drive(
        FollowRunOperation::new(&other, serving, run_id, Follow::Repeat),
        &ctx,
    )
    .await;
    assert_eq!(refused, Err(CatalogError::Forbidden));

    let repeated = drive(
        FollowRunOperation::new(&owner, serving, run_id, Follow::Repeat),
        &ctx,
    )
    .await?;
    assert_eq!(repeated.repeats_run_id, Some(run_id));
    assert_eq!(repeated.secrets.len(), 2);
    Ok(())
}

/// A workflow targeting an encrypted bucket is marked protected and keeps its provenance crate
/// private to the run instead of publishing plain realm metadata.
#[tokio::test]
async fn protects_encrypted_workflow() -> TestResult<()> {
    let realm = Topology::spawn(2, 0, 1).await?;
    let group_id = realm.seed_group().await?;
    let node = realm.family_nodes()[0];
    let ctx = with_workflow(node);
    let owner = realm.auth_context();
    let stranger = realm.auth_for(UserId::local(Ulid::generate(), realm.realm_id));
    seed_bucket(&ctx, "secret-results", group_id, realm.user_id, Vec::new()).await;
    let encryption = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(Ulid::generate()),
        key_generation: 1,
        ..BucketEncryption::default()
    };
    node.context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BUCKET_ENCRYPTION_KEYSPACE,
            key: b"secret-results".to_vec().into(),
            value: encryption.to_bytes()?.into(),
            txn_id: None,
        })
        .await;

    let created = drive(
        CreateWorkflowOperation::new(&owner, node.node_id(), new_workflow(group_id)),
        &ctx,
    )
    .await?;
    let serving = (node.node_id(), realm.realm_id);
    let request = RunRequest {
        group_id,
        workflow_id: created.workflow_id,
        version: created.version,
        values: json!({}),
        inputs: Vec::new(),
        inputs_json: None,
        output: Some(RunOutput {
            bucket: "secret-results".to_owned(),
            prefix: "enc/".to_owned(),
            node_id: None,
            dataset_json: None,
        }),
        provenance_crate: true,
        idempotency_key: None,
        placement_site: None,
        secrets: BTreeMap::new(),
    };
    let run = drive(StartRunOperation::new(&owner, serving, request), &ctx)
        .await?
        .record;
    assert!(run.protected);
    drive(
        FinishRunOperation::new(&run, RunState::Succeeded, None),
        &ctx,
    )
    .await?;
    let written = drive(WriteProvenanceOperation::new(run.run_id, serving), &ctx).await?;
    assert_eq!(
        written.provenance_status.as_deref(),
        Some(status::PROTECTED)
    );
    assert_eq!(written.provenance_document_id, None);
    assert!(
        drive(RunCrateOperation::new(&owner, run.run_id), &ctx)
            .await
            .is_ok()
    );
    assert_eq!(
        drive(RunCrateOperation::new(&stranger, run.run_id), &ctx).await,
        Err(CatalogError::NotFound)
    );
    Ok(())
}

/// Splits a bucket at "m" between two nodes, or joins it again to write into one part of it.
async fn split_bucket(nodes: [&TestNode; 2], bucket: &str, split: bool) -> TestResult<()> {
    let (mut snapshot, _) = record(true);
    snapshot.config.bucket = bucket.to_owned();
    for (member, node) in snapshot.config.members.iter_mut().zip(nodes) {
        member.node_id = node.node_id();
    }
    let head = SignedSnapshot::sign(snapshot.clone(), test_realm(), &secret(1))?;
    let view = DistributionView {
        head,
        conflict: None,
    };
    for (seed, node) in (1..).zip(nodes) {
        let storage = &node.context.storage_handle;
        let set_id = snapshot.set_id().to_bytes().to_vec();
        write_value(storage, DISTRIBUTION_KEYSPACE, set_id, view.to_bytes()?).await;
        let name = bucket.as_bytes().to_vec();
        let row = read_value(storage, S3_BUCKET_KEYSPACE, name.clone()).await;
        let mut info = BucketInfo::from_bytes(&row.ok_or("the bucket exists")?)?;
        info.distribution = split.then(|| binding(&snapshot, seed, 5));
        write_value(storage, S3_BUCKET_KEYSPACE, name, info.to_bytes()?).await;
    }
    Ok(())
}

/// The file of these tests, in the part of the second node.
const FAR_KEY: &str = "z/two.txt";

/// A going run of `person` on the first node, with the bucket `split` cut between that node and a
/// second one.
struct SplitRun {
    realm: Topology,
    group_id: GroupId,
    person: UserId,
    ctx: DriverContext,
    run: WorkflowRunRecord,
}

impl SplitRun {
    async fn start(nodes: usize) -> TestResult<Self> {
        let realm = Topology::spawn(nodes, 0, 1).await?;
        let group_id = realm.seed_group().await?;
        let person = UserId::local(Ulid::generate(), realm.realm_id);
        realm.grant_group_user(group_id, person).await?;
        let here = realm.family_nodes()[0];
        let ctx = with_workflow(here);
        for (node, bucket) in [
            (here, "results"),
            (here, "split"),
            (second(&realm), "split"),
        ] {
            seed_bucket(&node.context, bucket, group_id, realm.user_id, Vec::new()).await;
        }
        let (creator, serving) = (realm.auth_for(person), (here.node_id(), realm.realm_id));
        let workflow = CreateWorkflowOperation::new(&creator, serving.0, new_workflow(group_id));
        let created = drive(workflow, &ctx).await?;
        let workflow = (created.workflow_id, created.version);
        let request = run_request(group_id, workflow, json!({}));
        let admitted = drive(StartRunOperation::new(&creator, serving, request), &ctx).await?;
        let spec = aruna_core::structs::execution::workflow_run::WorkflowRunSpec {
            run_id: admitted.record.run_id,
            group_id,
            created_by: person,
            realm_id: realm.realm_id,
        };
        let prepare = PrepareRunOperation::new(&spec, serving.0, "blake3:claim".into());
        let Prepared::Ready(run) = drive(prepare, &ctx).await? else {
            return Err("the run starts".into());
        };
        Ok(Self {
            realm,
            group_id,
            person,
            ctx,
            run: *run,
        })
    }

    fn here(&self) -> &TestNode {
        self.realm.family_nodes()[0]
    }

    fn there(&self) -> &TestNode {
        second(&self.realm)
    }

    /// Starts another run of the same person that names the file at `address`.
    async fn begin(&self, address: &str) -> Result<WorkflowRunRecord, CatalogError> {
        let workflow = (self.run.workflow_id, self.run.version);
        let request = run_request(self.group_id, workflow, json!({ "reads": address }));
        let creator = self.realm.auth_for(self.person);
        let start = StartRunOperation::new(&creator, self.serving(), request);
        Ok(drive(start, &self.ctx).await?.record)
    }

    fn serving(&self) -> (NodeId, RealmId) {
        (self.here().node_id(), self.realm.realm_id)
    }

    /// Writes the file on its node; the bucket is joined meanwhile.
    async fn put(&self, data: &'static [u8]) -> TestResult<Ulid> {
        let nodes = [self.here(), self.there()];
        split_bucket(nodes, "split", false).await?;
        let (realm, group) = (&self.realm, self.group_id);
        let version = put_object(realm, nodes[1], group, "split", FAR_KEY, data).await?;
        split_bucket(nodes, "split", true).await?;
        Ok(version)
    }

    async fn ask(&self, request: HostRpcRequest) -> HostRpcResult {
        let (node_id, realm_id) = (self.here().node_id(), self.realm.realm_id);
        let node = CallNode {
            node_id,
            realm_id,
            routing: NodeRouting::default(),
            ingress: IngressNode {
                local: node_id,
                realm_id,
                now_ms: aruna_core::time::unix_timestamp_millis(),
                fresh: BTreeMap::new(),
            },
            disabled: Default::default(),
        };
        let call = AnswerCallOperation::new(self.run.clone(), node, 1, request);
        drive(call, &self.ctx).await.unwrap()
    }

    async fn stat(&self, address: &str) -> HostRpcResult {
        let address = address.to_owned();
        self.ask(HostRpcRequest::StorageStat { address }).await
    }

    async fn refusal(&self, address: &str) -> String {
        match self.stat(address).await {
            HostRpcResult::Failed(error) => error.to_string(),
            other => panic!("{address}: {other:?}"),
        }
    }

    async fn current(&self) -> aruna_workflow_contract::host::StorageEntry {
        match self.stat("s3://split/z/two.txt").await {
            HostRpcResult::StorageStat { entry: Some(entry) } => entry,
            other => panic!("{other:?}"),
        }
    }

    async fn content(&self, address: &str) -> (Vec<u8>, Option<String>) {
        let (address, offset) = (address.to_owned(), 0);
        match self
            .ask(HostRpcRequest::StorageDownload { address, offset })
            .await
        {
            HostRpcResult::StorageChunk { bytes, version, .. } => (bytes, version),
            other => panic!("{other:?}"),
        }
    }

    /// Encrypts the bucket on the node of the file, or no longer.
    async fn encrypt(&self, on: bool) -> TestResult<()> {
        let sealed = BucketEncryption {
            mode: EncryptionMode::VaultLocked,
            bucket_id: Some(Ulid::generate()),
            key_generation: 1,
            ..BucketEncryption::default()
        };
        let row = if on {
            sealed
        } else {
            BucketEncryption::default()
        }
        .to_bytes()?;
        let storage = &self.there().context.storage_handle;
        write_value(storage, BUCKET_ENCRYPTION_KEYSPACE, b"split".to_vec(), row).await;
        Ok(())
    }

    /// Switches the person's account off or on, which only the second node knows yet.
    async fn switch_off(&self, off: bool) -> TestResult<()> {
        let mark = off.then(|| (DEACTIVATED_ATTRIBUTE.to_owned(), "admin".to_owned()));
        let user = User {
            user_id: self.person,
            name: "person".to_owned(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: mark.into_iter().collect(),
        };
        let row = user.to_bytes(&self.realm.actor(self.there()))?;
        let storage = &self.there().context.storage_handle;
        write_value(storage, USER_KEYSPACE, self.person.to_bytes().to_vec(), row).await;
        Ok(())
    }

    /// Takes the person out of the group, which only the second node knows yet.
    async fn take_right(&self) -> TestResult<()> {
        let storage = &self.there().context.storage_handle;
        let group = self.group_id.to_bytes().to_vec();
        let row = read_value(storage, AUTH_KEYSPACE, group.clone()).await;
        let mut rights = GroupAuthorizationDocument::from_bytes(&row.ok_or("the group exists")?)?;
        for role in rights.roles.values_mut() {
            role.assigned_users.remove(&self.person);
        }
        let row = rights.to_bytes(&self.realm.actor(self.there()))?;
        write_value(storage, AUTH_KEYSPACE, group, row).await;
        Ok(())
    }

    /// Starts a task that reads the file at `address`, up to the job it submits or its refusal.
    async fn submit(
        &self,
        task_id: u64,
        address: &str,
    ) -> Result<LogicalJobSpec, Box<TaskFinished>> {
        let task = StartTask {
            task_id: Some(task_id),
            step_id: "read".into(),
            name: format!("read-{task_id}"),
            attempt: 1,
            task_key_seed: format!("read-{task_id}"),
            spec_json: json!({}),
            image: Some("debian:stable-slim".into()),
            command_wrapper_bytes: b"#!/bin/sh\necho ok\n".to_vec(),
            folders: TaskFolders {
                work: "/work".into(),
                control: "/control".into(),
                home: "/home".into(),
            },
            direct_inputs: vec![DirectInput {
                path: "two.txt".into(),
                address: address.to_owned(),
                digest: String::new(),
                size: 5,
                executable: false,
                aruna_id: None,
                endpoints: Vec::new(),
            }],
            staged_files: Vec::new(),
            expected_outputs: Vec::new(),
            resources: TaskResources {
                cpus: 1,
                memory_bytes: None,
                disk_bytes: None,
                gpus: 0,
                time_seconds: None,
            },
            site: None,
            step_settings: None,
            saved_results: Default::default(),
            network_allowed: false,
            secret_placeholders: Vec::new(),
        };
        let submitted = wait_until("the task's job", self.here().node_id(), async || {
            self.job_of(task_id).await.is_some()
        });
        tokio::select! {
            answer = self.ask(HostRpcRequest::StartTask(Box::new(task))) => match answer {
                HostRpcResult::TaskFinished(finished) => Err(finished),
                other => panic!("{other:?}"),
            },
            waited = submitted => {
                waited.unwrap();
                Ok(self.job_of(task_id).await.unwrap())
            }
        }
    }

    async fn job_of(&self, task_id: u64) -> Option<LogicalJobSpec> {
        let key = task_key(self.run.run_id, task_id).to_vec();
        let row = read_value(&self.ctx.storage_handle, WORKFLOW_TASK_KEYSPACE, key).await?;
        let job_id = WorkflowTaskRecord::from_bytes(&row).unwrap().child_job_id?;
        let read = FamilyProjectionOperation::new(job_id, 1).for_reader(self.person);
        Some(drive(read, &self.ctx).await.unwrap()?.1)
    }

    /// Reads the task's file on `node`, as planned from the node `planned`.
    async fn load(
        &self,
        node: &TestNode,
        spec: &LogicalJobSpec,
        planned: NodeId,
    ) -> Result<Vec<u8>, JobError> {
        let mut payload = spec.payload.clone();
        payload.inputs.retain(|input| !input.source.is_inline());
        for input in &mut payload.inputs {
            input.source_node_id = Some(planned);
        }
        let execution = JobPayload::Execution(payload.clone());
        let (person, local) = (self.person, node.node_id());
        let mut job = JobRecord::new(spec.job_id, execution, person, local, 1, 1, None);
        job.captured_inputs = spec.captured_inputs.clone();
        let run = RunIdentity::new(&payload, &job, self.realm.realm_id, local);
        let load = LoadInputsOperation::new(run, &payload, Arc::new(job), &Default::default());
        let files = drive(load, node.context.as_ref()).await?;
        let mut stream = files[0].take_stream().unwrap();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| JobError::retryable(error.to_string()))?;
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

fn run_request(
    group_id: GroupId,
    (workflow_id, version): (Ulid, u32),
    values: serde_json::Value,
) -> RunRequest {
    RunRequest {
        group_id,
        workflow_id,
        version,
        values,
        inputs: Vec::new(),
        inputs_json: None,
        output: Some(RunOutput {
            bucket: "results".to_owned(),
            prefix: "out/".to_owned(),
            node_id: None,
            dataset_json: None,
        }),
        provenance_crate: false,
        idempotency_key: None,
        placement_site: None,
        secrets: BTreeMap::new(),
    }
}

fn second(realm: &Topology) -> &TestNode {
    let first = realm.family_nodes()[0].node_id();
    let other = realm.node_ids().into_iter().find(|node| *node != first);
    realm.find(other.expect("the realm has a second node"))
}

/// A run reads a named file in the part of another node, which checks the creator at every read:
/// the right, the account and the encryption. A changed file is read at its version.
#[tokio::test]
async fn reads_other_part() -> TestResult<()> {
    let split = SplitRun::start(2).await?;
    let first = split.put(b"first").await?;
    let entry = split.current().await;
    assert_eq!((entry.size, entry.version), (5, Some(first.to_string())));
    assert!(entry.sha256.is_some());
    // An overwrite there is found by the name, and the first version stays what it was.
    let second = split.put(b"second").await?;
    assert_eq!(split.current().await.version, Some(second.to_string()));
    let named = split.content("s3://split/z/two.txt").await;
    assert_eq!(named, (b"second".to_vec(), Some(second.to_string())));
    let exact = format!("s3://split/{FAR_KEY}?version={first}");
    let kept = split.content(&exact).await;
    assert_eq!(kept, (b"first".to_vec(), Some(first.to_string())));

    let unknown = format!("s3://split/{FAR_KEY}?version={}", split.run.run_id);
    let gone = split.refusal(&unknown).await;
    assert!(gone.contains("moving to another node"), "{gone}");
    // The name may be one of a folder, which this node cannot list without an S3 address.
    let missing = split.refusal("s3://split/z/none.txt").await;
    assert!(missing.contains("cannot be listed completely"), "{missing}");

    split.encrypt(true).await?;
    let encrypted = split.refusal(&exact).await;
    assert!(encrypted.contains("the file is encrypted"), "{encrypted}");
    split.encrypt(false).await?;
    split.current().await;

    split.switch_off(true).await?;
    let off = split.refusal(&exact).await;
    assert!(off.contains("switched off"), "{off}");
    split.switch_off(false).await?;
    split.current().await;
    split.take_right().await?;
    for address in ["s3://split/z/two.txt", &exact] {
        let denied = split.refusal(address).await;
        assert!(denied.contains("may not read it"), "{address}: {denied}");
    }

    split.realm.limit_dials(split.there().node_id()).await;
    stop_node(split.there()).await;
    for address in ["s3://split/z/two.txt", &exact] {
        let away = split.refusal(address).await;
        assert!(away.contains("does not answer"), "{address}: {away}");
    }
    Ok(())
}

/// A task reads the file of another node's part only there, wherever the task runs: at the version
/// it was submitted with, and no more once the creator lost the account or the right.
#[tokio::test]
async fn stages_other_part() -> TestResult<()> {
    let split = SplitRun::start(3).await?;
    let first = split.put(b"first").await?;
    let (here, there) = (split.here(), split.there());
    let third = split.realm.node_ids().into_iter();
    let mut third = third.filter(|node| *node != here.node_id() && *node != there.node_id());
    let third = split
        .realm
        .find(third.next().ok_or("the realm has a third node")?);
    // The third node has the same bytes in a bucket that the person reads.
    let (group, owner) = (split.group_id, split.realm.user_id);
    seed_bucket(&third.context, "copies", group, owner, Vec::new()).await;
    put_object(&split.realm, third, group, "copies", "same.txt", b"first").await?;

    let exact = format!("s3://split/{FAR_KEY}?version={first}");
    let job = split.submit(1, &exact).await.unwrap();
    let [captured] = &job.captured_inputs[..] else {
        return Err("one file is captured".into());
    };
    assert_eq!(captured.source_node_id, there.node_id());
    assert_eq!((captured.version_id, captured.bytes), (first, 5));
    let second = split.put(b"second").await?;
    let newest = split.submit(2, "s3://split/z/two.txt").await.unwrap();
    assert_eq!(newest.captured_inputs[0].version_id, second);
    // A plan may name any node with the same bytes, also the one that runs the task.
    let plans = [there, here, third].map(TestNode::node_id);
    for node in [here, third] {
        for planned in plans {
            assert_eq!(split.load(node, &job, planned).await.unwrap(), b"first");
        }
        let bytes = split.load(node, &newest, there.node_id()).await.unwrap();
        assert_eq!(bytes, b"second");
    }

    let missing = split.submit(3, "s3://split/z/none.txt").await.unwrap_err();
    let error = missing.error.unwrap_or_default();
    assert!(error.contains("z/none.txt does not exist"), "{error}");
    assert!(!missing.retryable);

    for (task_id, account) in [(4, true), (5, false)] {
        match account {
            true => split.switch_off(true).await?,
            false => split.take_right().await?,
        }
        for node in [here, third] {
            for planned in plans {
                let error = split.load(node, &job, planned).await.unwrap_err();
                assert!(
                    error.message.contains("does not give it any more"),
                    "{error:?}"
                );
                assert_eq!(error.kind, JobErrorKind::Permanent);
            }
        }
        let refused = split.submit(task_id, &exact).await.unwrap_err();
        let error = refused.error.unwrap_or_default();
        assert!(error.contains("does not give it to this run"), "{error}");
        assert!(!refused.retryable);
        split.switch_off(false).await?;
    }

    split.realm.limit_dials(there.node_id()).await;
    stop_node(there).await;
    let away = split.submit(6, &exact).await.unwrap_err();
    let error = away.error.unwrap_or_default();
    assert!(
        error.contains("does not answer, try again later"),
        "{error}"
    );
    assert!(away.retryable);
    let error = split.load(third, &job, third.node_id()).await.unwrap_err();
    assert_eq!(error.kind, JobErrorKind::Retryable, "{error:?}");
    assert!(error.message.contains("does not answer"), "{error:?}");
    Ok(())
}

/// A restored node that waits for the others gives no file of its part, and no read takes the file
/// for a missing one. Each can be tried again and works once the node is done.
#[tokio::test]
async fn waiting_owner_refuses() -> TestResult<()> {
    let split = SplitRun::start(3).await?;
    let first = split.put(b"first").await?;
    let (here, there) = (split.here(), split.there());
    let addresses = [
        "s3://split/z/two.txt".to_owned(),
        format!("s3://split/{FAR_KEY}?version={first}"),
    ];
    let job = split.submit(1, &addresses[1]).await.unwrap();

    let (readiness, shutdown) = (Readiness::new(), Shutdown::new());
    readiness.set_waiting(Some(StartWait::Restored));
    initialize_held_holder(
        there.context.clone(),
        RoCrateLimits::default(),
        BTreeSet::new(),
        JobsRuntime::new(),
        &shutdown,
        readiness.clone(),
    );
    let waits = "does not answer, try again later";
    for (task_id, named) in (2..).zip(&addresses) {
        let refused = split.refusal(named).await;
        assert!(refused.contains(waits), "{named}: {refused}");
        let start = split.begin(named).await;
        assert!(
            matches!(&start, Err(CatalogError::Unavailable(text)) if text.contains(waits)),
            "{named}: {start:?}"
        );
        let (address, offset) = (named.clone(), 0);
        let download = HostRpcRequest::StorageDownload { address, offset };
        let HostRpcResult::Failed(refused) = split.ask(download).await else {
            return Err("a waiting node gives no bytes".into());
        };
        assert!(refused.to_string().contains(waits), "{refused}");
        let refused = split.submit(task_id, named).await.unwrap_err();
        let error = refused.error.unwrap_or_default();
        assert!(error.contains(waits), "{error}");
        assert!(refused.retryable);
    }
    let refused = split.load(here, &job, there.node_id()).await.unwrap_err();
    assert_eq!(refused.kind, JobErrorKind::Retryable, "{refused:?}");
    assert!(refused.message.contains(waits), "{refused:?}");

    readiness.set_waiting(None);
    for (task_id, address) in (4..).zip(&addresses) {
        assert_eq!(split.current().await.version, Some(first.to_string()));
        assert_eq!(split.content(address).await.0, b"first");
        split.submit(task_id, address).await.unwrap();
        split.begin(address).await?;
    }
    let bytes = split.load(here, &job, there.node_id()).await.unwrap();
    assert_eq!(bytes, b"first");
    shutdown
        .drain(crate::convergence::NO_PROGRESS_TIMEOUT)
        .await;
    Ok(())
}

/// A run starts with a file of another node's part. The start fixes the version, so a task reads it
/// after an overwrite, and so do a repeat and a resume of the run.
#[tokio::test]
async fn starts_other_part() -> TestResult<()> {
    let mut split = SplitRun::start(3).await?;
    let first = split.put(b"first").await?;
    let run = split.begin("s3://split/z/two.txt").await?;
    let exact = format!("s3://split/{FAR_KEY}?version={first}");
    let values = json!({ "reads": exact }).to_string();
    assert_eq!(run.values_json, values);
    split.put(b"second").await?;
    let there = split.there().node_id();
    split.run = run.clone();
    let job = split.submit(1, &exact).await.unwrap();
    assert_eq!(job.captured_inputs[0].source_node_id, there);
    let bytes = split.load(split.here(), &job, there).await.unwrap();
    assert_eq!(bytes, b"first");

    let creator = split.realm.auth_for(split.person);
    for (follow, state) in [
        (Follow::Repeat, RunState::Succeeded),
        (Follow::Resume, RunState::Failed),
    ] {
        let mut ended = run.clone();
        ended.state = state;
        let (storage, key) = (&split.ctx.storage_handle, run_key(run.run_id).to_vec());
        write_value(storage, WORKFLOW_RUN_KEYSPACE, key, ended.to_bytes()?).await;
        let next = FollowRunOperation::new(&creator, split.serving(), run.run_id, follow);
        let next = drive(next, &split.ctx).await?;
        assert_ne!(next.run_id, run.run_id);
        assert_eq!(next.values_json, values);
    }

    let missing = split.begin("s3://split/z/none.txt").await;
    assert!(
        matches!(&missing, Err(CatalogError::Unavailable(text))
            if text.contains("split/z/none.txt/ cannot be listed completely")),
        "{missing:?}"
    );
    Ok(())
}

/// The node of the file decides about the person at the start too. The refusal names all reasons that
/// it may have, with the same text for a name that has no file.
#[tokio::test]
async fn start_asks_owner() -> TestResult<()> {
    let split = SplitRun::start(2).await?;
    let first = split.put(b"first").await?;
    let exact = format!("s3://split/{FAR_KEY}?version={first}");
    let named = ["s3://split/z/two.txt", &exact, "s3://split/z/none.txt"];
    let refused = async |address: &str| match split.begin(address).await {
        Err(CatalogError::Refused(text)) => text,
        other => panic!("{address}: {other:?}"),
    };
    split.switch_off(true).await?;
    let off = [refused(named[0]).await, refused(named[1]).await];
    split.switch_off(false).await?;
    split.begin(&exact).await?;
    split.encrypt(true).await?;
    let encrypted = [refused(named[0]).await, refused(named[1]).await];
    split.encrypt(false).await?;
    split.take_right().await?;
    let denied = [refused(named[0]).await, refused(named[1]).await];
    assert!(
        off == denied && encrypted == denied,
        "{off:?} {encrypted:?} {denied:?}"
    );
    for reason in ["split/z/two.txt", "may not read it", "is encrypted"] {
        assert!(denied[0].contains(reason), "{}", denied[0]);
    }
    let missing = refused(named[2]).await;
    assert_eq!(missing.replace("none.txt", "two.txt"), denied[0]);

    split.realm.limit_dials(split.there().node_id()).await;
    stop_node(split.there()).await;
    let away = split.begin(&exact).await;
    assert!(
        matches!(&away, Err(CatalogError::Unavailable(text)) if text.contains("does not answer")),
        "{away:?}"
    );
    Ok(())
}

/// A run holds the storage rules of such a file from its start on. One that forbids the node of the
/// run refuses the start and names the file, the rule and the node. A pin of an older version
/// replaces a file with such a rule, or one that the person cannot read.
#[tokio::test]
async fn start_keeps_rules() -> TestResult<()> {
    let split = SplitRun::start(3).await?;
    let (here, there) = (split.here(), split.there());
    let (group, both) = (split.group_id, [here, there]);
    let closed = seed_policy(&split.realm, group, &[there], &both).await?;
    let open = seed_policy(&split.realm, group, &both, &both).await?;
    let (mut starts, mut versions) = (Vec::new(), Vec::new());
    for policy in [open, closed] {
        split_bucket(both, "split", false).await?;
        let storage = &there.context.storage_handle;
        let row = read_value(storage, S3_BUCKET_KEYSPACE, b"split".to_vec()).await;
        let mut info = BucketInfo::from_bytes(&row.ok_or("the bucket exists")?)?;
        info.placement_policies = vec![policy];
        write_value(
            storage,
            S3_BUCKET_KEYSPACE,
            b"split".to_vec(),
            info.to_bytes()?,
        )
        .await;
        versions.push(seed_blob(&split.realm, there, group, "split", FAR_KEY, 5).await?);
        split_bucket(both, "split", true).await?;
        starts.push(split.begin("s3://split/z/two.txt").await);
    }
    assert_eq!(starts[0].as_ref().unwrap().storage_rules, vec![open]);
    let Err(CatalogError::StorageRules(text)) = &starts[1] else {
        return Err(format!("the closed file is refused: {starts:?}").into());
    };
    let (rule, node) = (closed.policy_id.to_string(), here.node_id().to_string());
    for part in [FAR_KEY, &rule, &node] {
        assert!(text.contains(part), "{part} is missing in: {text}");
    }
    let workflow = (split.run.workflow_id, split.run.version);
    let mut request = run_request(group, workflow, json!({}));
    let (bucket, version_id) = ("split".to_owned(), versions[0]);
    let pin = json!({ "bucket": bucket, "key": FAR_KEY, "version_id": version_id.to_string() });
    request.inputs_json = Some(json!({ "reads": pin }).to_string());
    request.inputs = vec![PinnedInput {
        name: "reads".to_owned(),
        bucket,
        key: FAR_KEY.to_owned(),
        version_id,
        source_node_id: None,
    }];
    let creator = split.realm.auth_for(split.person);
    for replaced in ["s3://split/z/two.txt", "s3://nowhere/old.txt"] {
        request.values = json!({ "reads": replaced });
        let start = StartRunOperation::new(&creator, split.serving(), request.clone());
        let pinned = drive(start, &split.ctx).await?.record;
        assert_eq!(pinned.storage_rules, vec![open], "{replaced}");
    }
    Ok(())
}

/// The bucket `spread` of three nodes: the folder `reads/` is cut between all of them, and the first
/// one keeps the run. The two others list their parts over S3.
struct SpreadRun {
    split: SplitRun,
    servers: Vec<S3ServerHandle>,
}

/// Where the parts of the second and the third node begin.
const CUTS: [&str; 2] = ["reads/h", "reads/p"];
/// The node of each file; `reads/none/` is a folder without files.
const SPREAD_KEYS: [(usize, &str); 8] = [
    (0, "reads/a.txt"),
    (0, "reads/deep/one.fastq"),
    (1, "reads/k.txt"),
    (1, "reads/mid/two.fastq"),
    (1, "reads/none/"),
    (2, "reads/q.txt"),
    (2, "reads/z/three.fastq"),
    (2, "rest/four.fastq"),
];
const READS: &str = "s3://spread/reads/";

impl SpreadRun {
    async fn start() -> TestResult<Self> {
        let split = SplitRun::start(3).await?;
        let mut spread = Self {
            split,
            servers: Vec::new(),
        };
        let (group, owner) = (spread.split.group_id, spread.split.realm.user_id);
        for node in spread.nodes() {
            seed_bucket(&node.context, "spread", group, owner, Vec::new()).await;
        }
        for index in [1, 2] {
            let server = spread.serve(index).await?;
            spread.servers.push(server);
        }
        Ok(spread)
    }

    fn nodes(&self) -> [&TestNode; 3] {
        let (realm, first) = (&self.split.realm, self.split.here());
        let others = realm.node_ids().into_iter();
        let mut others = others.filter(|node| *node != first.node_id());
        [
            Some(first.node_id()),
            Some(others.next().unwrap()),
            others.next(),
        ]
        .map(|node| realm.find(node.unwrap()))
    }

    /// Starts the S3 server of a node and tells the first node its address.
    async fn serve(&self, index: usize) -> TestResult<S3ServerHandle> {
        let (node, realm_id) = (self.nodes()[index], self.split.realm.realm_id);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let settings = S3Settings {
            realm_id,
            node_id: node.node_id(),
            encryption_key: CredentialEncryptionKey::random(),
            rocrate_limits: RoCrateLimits::default(),
            cors: CorsConfig::default(),
        };
        let metrics = Arc::new(NodeMetrics::new());
        let context = node.context.clone();
        let server = S3Server::new("127.0.0.1:0", &address, context, settings, metrics).await?;
        let (_, handle) = server.run_with_listener(listener, CancellationToken::new())?;
        let epoch = AdvertisementEpoch {
            membership_generation: 1,
            publisher_generation: 1,
            observed_at_ms: 1,
        };
        let document = NodeInfoDocument {
            node_id: node.node_id(),
            executors: Vec::new(),
            labels: BTreeMap::new(),
            urls: NodeUrls {
                api: None,
                s3: Some(format!("http://{address}")),
            },
            utilization: NodeUtilization {
                storage_bytes_used: 0,
                documents_held: None,
                load_permille: None,
                heartbeat_at_ms: 1,
                download_slots: None,
                storage_capacity_bytes: None,
            },
            updated_at_ms: 1,
            epoch,
            compute_draining: false,
            leaving: false,
            demand: Default::default(),
            reservation: Default::default(),
        };
        let (storage, key) = (
            &self.split.ctx.storage_handle,
            node_info_key(node.node_id()),
        );
        write_value(
            storage,
            NODE_INFO_KEYSPACE,
            key.to_vec(),
            document.to_bytes()?,
        )
        .await;
        Ok(handle)
    }

    /// Cuts the bucket, with a copy of the second part on the node `copy`, or joins it again.
    async fn cut(&self, cut: bool, copy: Option<usize>) -> TestResult<()> {
        let (mut snapshot, _) = record(true);
        let config = &mut snapshot.config;
        config.bucket = "spread".to_owned();
        config.members.push(DistributionMember {
            member_id: member(3),
            ..config.members[1].clone()
        });
        for (member, node) in config.members.iter_mut().zip(self.nodes()) {
            member.node_id = node.node_id();
        }
        config.ranges.push(KeyRange {
            range_id: Ulid::from_bytes([77; 16]),
            lower: CUTS[1].to_owned(),
            coordinator: member(3),
            ..config.ranges[1].clone()
        });
        config.ranges[0].upper = Some(CUTS[0].to_owned());
        config.ranges[1].lower = CUTS[0].to_owned();
        config.ranges[1].upper = Some(CUTS[1].to_owned());
        let copy = copy.map(|index| config.members[index].member_id);
        config.ranges[1].replicas = copy.into_iter().collect();
        let head = SignedSnapshot::sign(snapshot.clone(), test_realm(), &secret(1))?;
        let conflict = None;
        let view = DistributionView { head, conflict }.to_bytes()?;
        for (seed, node) in (1..).zip(self.nodes()) {
            let (storage, name) = (&node.context.storage_handle, b"spread".to_vec());
            let set_id = snapshot.set_id().to_bytes().to_vec();
            write_value(storage, DISTRIBUTION_KEYSPACE, set_id, view.clone()).await;
            let ranges = open_ranges(snapshot.set_id(), &snapshot.config.ranges)?;
            write_entries(storage, ranges).await;
            let row = read_value(storage, S3_BUCKET_KEYSPACE, name.clone()).await;
            let mut info = BucketInfo::from_bytes(&row.ok_or("the bucket exists")?)?;
            info.distribution = cut.then(|| binding(&snapshot, seed, 5));
            write_value(storage, S3_BUCKET_KEYSPACE, name, info.to_bytes()?).await;
        }
        Ok(())
    }

    /// Writes files on their nodes; the bucket is joined meanwhile.
    async fn put(
        &self,
        files: impl IntoIterator<Item = (usize, String)>,
        data: &'static [u8],
    ) -> TestResult<BTreeMap<String, Ulid>> {
        self.cut(false, None).await?;
        let (realm, group, nodes) = (&self.split.realm, self.split.group_id, self.nodes());
        let puts = files.into_iter().map(|(index, key)| async move {
            let version = put_object(realm, nodes[index], group, "spread", &key, data).await;
            version.map(|version| (key, version)).unwrap()
        });
        let versions = futures_util::stream::iter(puts).buffer_unordered(16);
        let versions = versions.collect().await;
        self.cut(true, None).await?;
        Ok(versions)
    }

    async fn fill(&self) -> TestResult<BTreeMap<String, Ulid>> {
        let files = SPREAD_KEYS.map(|(index, key)| (index, key.to_owned()));
        self.put(files, b"first").await
    }

    /// The names of a folder, those of folders in it with `/` at the end.
    async fn names(&self, address: &str) -> Vec<String> {
        let address = address.to_owned();
        let request = HostRpcRequest::StorageList { address };
        let HostRpcResult::StorageList { entries } = self.split.ask(request.clone()).await else {
            panic!("{request:?} is not answered");
        };
        let mark = |directory| if directory { "/" } else { "" };
        let named = entries.into_iter();
        let mut names: Vec<_> = named
            .map(|entry| format!("{}{}", entry.name, mark(entry.directory)))
            .collect();
        names.sort();
        names
    }

    async fn is_folder(&self, address: &str) -> Option<bool> {
        match self.split.stat(address).await {
            HostRpcResult::StorageStat { entry } => entry.map(|entry| entry.directory),
            other => panic!("{address}: {other:?}"),
        }
    }

    /// The refusals of the start with the folder `reads/`, of its listing and of a stat of it.
    async fn refusals(&self) -> (CatalogError, [String; 2]) {
        let start = self.split.begin(READS).await.unwrap_err();
        let address = READS.to_owned();
        let list = self.split.ask(HostRpcRequest::StorageList { address });
        let HostRpcResult::Failed(list) = list.await else {
            panic!("a part of the folder is listed");
        };
        let stat = self.split.refusal("s3://spread/reads").await;
        (start, [list.to_string(), stat])
    }

    /// Changes the rights of the person's role on `nodes`.
    async fn change_role(
        &self,
        nodes: &[&TestNode],
        change: impl Fn(&mut Role, &str),
    ) -> TestResult<()> {
        let (realm, group) = (&self.split.realm, self.split.group_id);
        let data = format!("/{}/g/{group}/data", realm.realm_id);
        for node in nodes {
            let (storage, key) = (&node.context.storage_handle, group.to_bytes().to_vec());
            let row = read_value(storage, AUTH_KEYSPACE, key.clone()).await;
            let mut rights =
                GroupAuthorizationDocument::from_bytes(&row.ok_or("the group exists")?)?;
            let mut roles = rights.roles.values_mut();
            let role = roles.find(|role| role.assigned_users.contains(&self.split.person));
            change(role.ok_or("the person has a role")?, &data);
            let row = rights.to_bytes(&realm.actor(node))?;
            write_value(storage, AUTH_KEYSPACE, key, row).await;
        }
        Ok(())
    }
}

/// The captured files of a run by their names, each of which the run holds once.
fn captured(run: &WorkflowRunRecord) -> BTreeMap<String, Ulid> {
    let pins = run.directory_pins.iter();
    let files: BTreeMap<_, _> = pins.map(|pin| (pin.key.clone(), pin.version_id)).collect();
    assert_eq!(files.len(), run.directory_pins.len());
    files
}

/// A run starts with a folder over three nodes and keeps every file of it in the version it had then,
/// also a repeat and a resume of the run, whatever is written later.
#[tokio::test]
async fn starts_spread_folder() -> TestResult<()> {
    let mut spread = SpreadRun::start().await?;
    let mut files = spread.fill().await?;
    let run = spread.split.begin(READS).await?;
    files.remove("rest/four.fastq");
    let empty = files.remove("reads/none/");
    assert_eq!(captured(&run), files);
    let roots = run.directory_roots.iter();
    let roots: Vec<_> = roots
        .map(|root| (root.prefix.as_str(), root.version_id))
        .collect();
    assert_eq!(roots, [("reads/", None), ("reads/none/", empty)]);

    let later = [(1, "reads/k.txt".to_owned()), (2, "reads/r.txt".to_owned())];
    spread.put(later, b"second").await?;
    spread.split.run = run.clone();
    let names = ["a.txt", "deep/", "k.txt", "mid/", "none/", "q.txt", "z/"];
    assert_eq!(spread.names(READS).await, names);
    assert_eq!(spread.names("s3://spread/reads/mid").await, ["two.fastq"]);
    for folder in ["s3://spread/reads/none/", "s3://spread/reads/z"] {
        assert_eq!(spread.is_folder(folder).await, Some(true), "{folder}");
    }
    let file = "s3://spread/reads/k.txt";
    let first = files["reads/k.txt"];
    let kept = (b"first".to_vec(), Some(first.to_string()));
    assert_eq!(spread.split.content(file).await, kept);
    let job = spread.split.submit(1, file).await.unwrap();
    assert_eq!(job.captured_inputs[0].version_id, first);
    let there = spread.nodes()[1].node_id();
    assert_eq!(job.captured_inputs[0].source_node_id, there);

    let creator = spread.split.realm.auth_for(spread.split.person);
    let follow = async |follow, state| {
        let mut ended = run.clone();
        ended.state = state;
        let storage = &spread.split.ctx.storage_handle;
        let key = run_key(run.run_id).to_vec();
        write_value(storage, WORKFLOW_RUN_KEYSPACE, key, ended.to_bytes()?).await;
        let serving = spread.split.serving();
        let next = FollowRunOperation::new(&creator, serving, run.run_id, follow);
        TestResult::Ok(drive(next, &spread.split.ctx).await)
    };
    let ways = [
        (Follow::Repeat, RunState::Succeeded),
        (Follow::Resume, RunState::Failed),
    ];
    for (way, state) in ways {
        let next = follow(way, state).await??;
        assert_ne!(next.run_id, run.run_id);
        assert_eq!(next.directory_pins, run.directory_pins);
        assert_eq!(next.directory_roots, run.directory_roots);
    }
    // The node of a kept file has to answer for it.
    spread.split.realm.limit_dials(there).await;
    stop_node(spread.nodes()[1]).await;
    for (way, state) in ways {
        let next = follow(way, state).await?;
        assert!(
            matches!(&next, Err(CatalogError::Unavailable(text)) if text.contains("does not answer")),
            "{next:?}"
        );
    }
    Ok(())
}

/// While a workflow lists, it sees the names of all three nodes, as a file pattern needs them. What
/// the person may not read stays hidden, also a whole node.
#[tokio::test]
async fn lists_spread_folder() -> TestResult<()> {
    let spread = SpreadRun::start().await?;
    spread.fill().await?;
    assert_eq!(spread.names("s3://spread/").await, ["reads/", "rest/"]);
    let names = ["a.txt", "deep/", "k.txt", "mid/", "none/", "q.txt", "z/"];
    assert_eq!(spread.names(READS).await, names);
    assert_eq!(spread.names("s3://spread/reads/mid/").await, ["two.fastq"]);
    assert_eq!(spread.names("s3://spread/reads/none/").await, [""; 0]);
    let folders = [("s3://spread/reads/mid", Some(true)), (READS, Some(true))];
    let missing = ["s3://spread/reads/n.txt", "s3://spread/rest/*.fastq"];
    for (address, folder) in folders.into_iter().chain(missing.map(|name| (name, None))) {
        assert_eq!(spread.is_folder(address).await, folder, "{address}");
    }
    for pattern in ["s3://spread/*/*.fastq", missing[0]] {
        let run = spread.split.begin(pattern).await?;
        let kept = (run.directory_pins.len(), run.directory_roots.len());
        assert_eq!(kept, (0, 0), "{pattern}");
    }

    let hide = |role: &mut Role, data: &str| {
        let file = format!("{data}/*/spread/reads/k.txt");
        role.permissions.insert(file, Permission::DENY);
    };
    spread.change_role(&spread.nodes(), hide).await?;
    let names = ["a.txt", "deep/", "mid/", "none/", "q.txt", "z/"];
    assert_eq!(spread.names(READS).await, names);
    let run = spread.split.begin(READS).await?;
    assert_eq!(captured(&run).len(), 5);
    assert!(!captured(&run).contains_key("reads/k.txt"));

    let ids = spread.nodes().map(TestNode::node_id);
    let narrow = |role: &mut Role, data: &str| {
        role.permissions.remove(&format!("{data}/**"));
        for node in [ids[0], ids[2]] {
            let part = format!("{data}/{node}/**");
            role.permissions.insert(part, Permission::WRITE);
        }
    };
    spread.change_role(&spread.nodes(), narrow).await?;
    let names = ["a.txt", "deep/", "q.txt", "z/"];
    assert_eq!(spread.names(READS).await, names);
    let run = spread.split.begin(READS).await?;
    assert_eq!(captured(&run).len(), 4);
    Ok(())
}

/// A folder over several pages of names is listed and kept whole, each file once.
#[tokio::test]
async fn pages_spread_folder() -> TestResult<()> {
    let spread = SpreadRun::start().await?;
    let keys = (0..1100).map(|number| (1 + number % 2, number));
    let keys = keys.map(|(node, number)| (node, format!("reads/{}{number}", ["", "k", "q"][node])));
    let files = spread.put(keys, b"first").await?;
    let names: Vec<_> = files.keys().map(|key| key[6..].to_owned()).collect();
    assert_eq!(spread.names(READS).await, names);
    assert_eq!(captured(&spread.split.begin(READS).await?), files);
    Ok(())
}

/// No run goes on with a part of a folder: neither when a node is away or waits, also with a copy of
/// its part elsewhere, nor when it refuses the person, whom the node of the run still knows.
#[tokio::test]
async fn refuses_partial_folder() -> TestResult<()> {
    let spread = SpreadRun::start().await?;
    spread.fill().await?;
    let there = spread.nodes()[1];
    let denied = async |reason: &str| {
        let (start, calls) = spread.refusals().await;
        let CatalogError::Refused(start) = &start else {
            panic!("{start:?}");
        };
        for text in [start].into_iter().chain(&calls) {
            assert!(text.contains("Files of spread/reads/ cannot be"), "{text}");
            assert!(text.contains(reason), "{text}");
        }
    };
    spread.split.switch_off(true).await?;
    denied("Account is deactivated").await;
    spread.split.switch_off(false).await?;
    spread.split.begin(READS).await?;
    let leave = |role: &mut Role, _: &str| {
        role.assigned_users.remove(&spread.split.person);
    };
    let known = &there.context.storage_handle;
    let group = spread.split.group_id.to_bytes().to_vec();
    let rights = read_value(known, AUTH_KEYSPACE, group.clone()).await;
    spread.change_role(&[there], leave).await?;
    denied("Permission denied").await;
    let rights = rights.ok_or("the group exists")?.to_vec();
    write_value(known, AUTH_KEYSPACE, group, rights).await;

    let (readiness, shutdown) = (Readiness::new(), Shutdown::new());
    readiness.set_waiting(Some(StartWait::Restored));
    initialize_held_holder(
        there.context.clone(),
        RoCrateLimits::default(),
        BTreeSet::new(),
        JobsRuntime::new(),
        &shutdown,
        readiness.clone(),
    );
    let waits = spread.split.begin(READS).await;
    assert!(
        matches!(&waits, Err(CatalogError::Unavailable(text)) if text.contains("does not answer")),
        "{waits:?}"
    );
    // A complete copy here may still be behind the names that the node listed.
    spread.cut(true, Some(0)).await?;
    let behind = spread.split.begin(READS).await;
    assert!(
        matches!(&behind, Err(CatalogError::Unavailable(text)) if text.contains("Try again later")),
        "{behind:?}"
    );
    spread.cut(true, None).await?;
    readiness.set_waiting(None);
    spread.split.begin(READS).await?;

    spread.servers[0].abort();
    for copy in [None, Some(2), Some(0)] {
        spread.cut(true, copy).await?;
        let (start, calls) = spread.refusals().await;
        assert!(matches!(start, CatalogError::Unavailable(_)), "{start:?}");
        for text in [start.to_string()].into_iter().chain(calls) {
            let reason = "cannot be listed completely, since a node does not answer";
            assert!(text.contains(reason), "{copy:?}: {text}");
        }
    }
    shutdown
        .drain(crate::convergence::NO_PROGRESS_TIMEOUT)
        .await;
    Ok(())
}

/// A complete copy of a folder on the run's own node may be behind, so the node that coordinates the
/// folder is asked. The copy counts only while that node is silent, or when the person has no right
/// there. A refusal of a person who should have that right stops the run.
#[tokio::test]
async fn copy_waits_behind() -> TestResult<()> {
    let spread = SpreadRun::start().await?;
    spread.fill().await?;
    let mid = "s3://spread/reads/mid/";
    let named = |node, name: &str| (node, format!("reads/mid/{name}"));
    let older = spread.put([named(0, "two.fastq")], b"older").await?;
    let files = [named(1, "two.fastq"), named(1, "new.fastq")];
    let newest = spread.put(files, b"newest").await?;
    spread.cut(true, Some(0)).await?;
    assert_eq!(spread.names(mid).await, ["new.fastq", "two.fastq"]);
    assert_eq!(captured(&spread.split.begin(mid).await?), newest);

    let there = spread.nodes()[1];
    let leave = |role: &mut Role, _: &str| {
        role.assigned_users.remove(&spread.split.person);
    };
    let known = &there.context.storage_handle;
    let group = spread.split.group_id.to_bytes().to_vec();
    let rights = read_value(known, AUTH_KEYSPACE, group.clone()).await;
    spread.change_role(&[there], leave).await?;
    let refused = spread.split.begin(mid).await;
    assert!(
        matches!(refused, Err(CatalogError::Refused(_))),
        "{refused:?}"
    );
    let rights = rights.ok_or("the group exists")?.to_vec();
    let restore = async || {
        for node in spread.nodes() {
            let storage = &node.context.storage_handle;
            write_value(storage, AUTH_KEYSPACE, group.clone(), rights.clone()).await;
        }
    };
    restore().await;
    let here = spread.nodes()[0].node_id();
    let narrow = |role: &mut Role, data: &str| {
        role.permissions.remove(&format!("{data}/**"));
        let part = format!("{data}/{here}/**");
        role.permissions.insert(part, Permission::WRITE);
    };
    spread.change_role(&spread.nodes(), narrow).await?;
    assert_eq!(spread.names(mid).await, ["two.fastq"]);
    // The whole folder has no complete copy here, so its unreadable parts stay left out.
    assert_eq!(spread.names(READS).await, ["a.txt", "deep/"]);
    restore().await;
    assert_eq!(spread.names(mid).await, ["new.fastq", "two.fastq"]);

    spread.servers[0].abort();
    assert_eq!(spread.names(mid).await, ["two.fastq"]);
    assert_eq!(captured(&spread.split.begin(mid).await?), older);
    Ok(())
}

/// The storage rules of each file of a folder count from the start of the run on. One that does not
/// allow the node of the run refuses the start and names the file.
#[tokio::test]
async fn folder_keeps_rules() -> TestResult<()> {
    let spread = SpreadRun::start().await?;
    spread.fill().await?;
    let (nodes, group) = (spread.nodes(), spread.split.group_id);
    let [here, there, _] = nodes;
    let both = [here, there];
    let closed = seed_policy(&spread.split.realm, group, &[there], &both).await?;
    let open = seed_policy(&spread.split.realm, group, &both, &both).await?;
    let mut starts = Vec::new();
    for policy in [open, closed] {
        spread.cut(false, None).await?;
        let (storage, name) = (&there.context.storage_handle, b"spread".to_vec());
        let row = read_value(storage, S3_BUCKET_KEYSPACE, name.clone()).await;
        let mut info = BucketInfo::from_bytes(&row.ok_or("the bucket exists")?)?;
        info.placement_policies = vec![policy];
        write_value(storage, S3_BUCKET_KEYSPACE, name, info.to_bytes()?).await;
        seed_blob(
            &spread.split.realm,
            there,
            group,
            "spread",
            "reads/k.txt",
            5,
        )
        .await?;
        spread.cut(true, None).await?;
        starts.push(spread.split.begin(READS).await);
    }
    assert_eq!(starts[0].as_ref().unwrap().storage_rules, vec![open]);
    assert!(
        matches!(&starts[1], Err(CatalogError::StorageRules(text)) if text.contains("reads/k.txt")),
        "{starts:?}"
    );
    Ok(())
}

/// The bucket for the task files of a run on the first node.
fn task_bucket(spread: &SpreadRun) -> String {
    run_area_bucket(spread.split.group_id, spread.nodes()[0].node_id())
}

impl SpreadRun {
    /// Starts a run whose results go into `prefix` of the split bucket, up to its first call.
    async fn begin_into(&mut self, prefix: &str) -> Result<(), CatalogError> {
        let split = &self.split;
        let workflow = (split.run.workflow_id, split.run.version);
        let mut request = run_request(split.group_id, workflow, json!({}));
        let output = request.output.as_mut().expect("the request has an output");
        (output.bucket, output.prefix) = ("spread".to_owned(), prefix.to_owned());
        let creator = split.realm.auth_for(split.person);
        let start = StartRunOperation::new(&creator, split.serving(), request);
        let run = drive(start, &split.ctx).await?.record;
        self.split.run = self.prepare(&run).await;
        Ok(())
    }

    async fn prepare(&self, run: &WorkflowRunRecord) -> WorkflowRunRecord {
        let spec = aruna_core::structs::execution::workflow_run::WorkflowRunSpec {
            run_id: run.run_id,
            group_id: run.group_id,
            created_by: run.created_by,
            realm_id: run.realm_id,
        };
        let (node, ctx) = (self.nodes()[0].node_id(), &self.split.ctx);
        let prepare = PrepareRunOperation::new(&spec, node, "blake3:claim".into());
        let Prepared::Ready(run) = drive(prepare, ctx).await.unwrap() else {
            panic!("the run starts");
        };
        *run
    }

    /// Uploads bytes to an address of the run, as the coordinator does.
    async fn upload(&self, address: &str, data: &'static [u8]) -> HostRpcResult {
        let (run, node) = (self.split.run.clone(), self.nodes()[0].node_id());
        let target = upload_target(&run, node, address).unwrap();
        let body = BackendStream::new(tokio_util::io::ReaderStream::new(data));
        let size = Some(data.len() as u64);
        let body = WriteBody::Stream { body, size };
        let write = WriteObjectOperation::new((run, node), NodeRouting::default(), target, body);
        drive(write, &self.split.ctx).await.unwrap()
    }

    /// Delivers a file of the run's own area as `name`, or makes the folder `name`.
    async fn deliver(&self, name: &str, create_only: bool) -> Result<String, ContractError> {
        let source_ref = match name.ends_with('/') {
            true => String::new(),
            false => {
                let place = "aruna-staging://deliveries/0";
                match self.upload(place, b"result").await {
                    HostRpcResult::UploadAck { receipt, .. } => receipt.unwrap().address,
                    other => panic!("{other:?}"),
                }
            }
        };
        let call = HostRpcRequest::DeliverOutput {
            source_ref,
            target_path: name.to_owned(),
            create_only,
        };
        match self.split.ask(call).await {
            HostRpcResult::Delivered { location } => Ok(location),
            HostRpcResult::Failed(error) => Err(error),
            other => panic!("{other:?}"),
        }
    }

    /// Delivers a file until its node decides. A connection may break off before the reason of a refusal
    /// arrives, and then the run tries again as well.
    async fn decided(&self, name: &str) -> Result<String, ContractError> {
        let mut answer = self.deliver(name, false).await;
        for _ in 0..20 {
            if !matches!(answer, Err(ContractError::Internal { .. })) {
                break;
            }
            answer = self.deliver(name, false).await;
        }
        answer
    }

    /// The record of the run as it is stored now.
    async fn stored(&self) -> WorkflowRunRecord {
        let key = run_key(self.split.run.run_id).to_vec();
        let row = read_value(&self.split.ctx.storage_handle, WORKFLOW_RUN_KEYSPACE, key).await;
        WorkflowRunRecord::from_bytes(&row.unwrap()).unwrap()
    }

    /// The newest version of a name on a node, with its size and storage rules; `None` without one.
    async fn newest(
        &self,
        index: usize,
        key: &str,
    ) -> Option<(Ulid, u64, Vec<PlacementPolicyRef>)> {
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: "spread".to_owned(),
            key: key.to_owned(),
            version_id: None,
        });
        let head = drive(head, self.nodes()[index].context.as_ref())
            .await
            .ok()?;
        let version = head.resolved_version_id.or(head.version_id)?;
        Some((version, head.location?.blob_size, head.source_policies))
    }
}

/// A run writes each result to the node that keeps its name, whether its output folder is an own one,
/// one of another node or cut between three. The record, the address and the version there agree.
#[tokio::test]
async fn delivers_across_parts() -> TestResult<()> {
    let mut spread = SpreadRun::start().await?;
    spread.cut(true, None).await?;
    let person = spread.split.person;
    for (prefix, results) in [
        ("a/", &[(0, "one.txt"), (0, "made/")][..]),
        (
            "rest/",
            &[(2, "one.txt"), (2, "deep/two.txt"), (2, "made/")],
        ),
        (
            "reads/",
            &[(0, "a.txt"), (1, "k.txt"), (2, "q.txt"), (1, "mid/")],
        ),
    ] {
        spread.begin_into(prefix).await?;
        let run = &spread.split.run;
        assert_eq!(run.task_bucket, Some(task_bucket(&spread)));
        for (index, name) in results {
            let key = format!("{prefix}{name}");
            let location = spread.deliver(name, false).await.unwrap();
            let mut found = Vec::new();
            for node in 0..3 {
                found.extend(spread.newest(node, &key).await.map(|file| (node, file)));
            }
            let [(holder, (version, size, _))] = &found[..] else {
                return Err(format!("{key} lies on one node: {found:?}").into());
            };
            assert_eq!(holder, index, "{key}");
            let stored = spread.stored().await;
            let file = stored.outputs.iter().find(|file| file.name == *name);
            let file = file.ok_or("the run records the file")?;
            let node = spread.nodes()[*index];
            assert_eq!(file.node_id, Some(node.node_id()), "{key}");
            let place = (file.key.clone(), file.version_id.clone(), file.size);
            assert_eq!(
                place,
                (Some(key.clone()), Some(version.to_string()), Some(*size))
            );
            let local = (stored.realm_id, node.node_id());
            let origin = ReadOriginOperation::new(local.0, "spread", &key, None);
            let origin = drive(origin, node.context.as_ref()).await?.origin;
            let (run_id, started_by) = (stored.run_id, Some(person));
            assert_eq!(
                origin,
                Some(VersionOrigin::Job { run_id, started_by }),
                "{key}"
            );
            if name.ends_with('/') {
                assert_eq!(location, format!("aruna://spread/{key}"));
                continue;
            }
            assert_eq!(location, format!("aruna://spread/{key}?version={version}"));
            let content = spread.split.content(&location).await;
            assert_eq!(content, (b"result".to_vec(), Some(version.to_string())));
        }
        assert_eq!(spread.stored().await.outputs.len(), results.len());
    }
    // A workflow may also name a place in the bucket itself, here in the part of the third node.
    let direct = spread.upload("s3://spread/zoo.txt", b"direct").await;
    let HostRpcResult::UploadAck { receipt, .. } = direct else {
        return Err(format!("the upload arrives: {direct:?}").into());
    };
    let receipt = receipt.ok_or("an upload has a receipt")?;
    let (version, size, _) = spread
        .newest(2, "zoo.txt")
        .await
        .ok_or("the file arrives")?;
    assert_eq!(
        (receipt.version, receipt.size),
        (Some(version.to_string()), size)
    );
    assert!(receipt.sha256.is_some());
    Ok(())
}

/// A task may run on another node, which cannot write into this node's part of a split bucket. So its
/// files come into the bucket for them, and the result goes from there into the output folder.
#[tokio::test]
async fn takes_far_task() -> TestResult<()> {
    let mut spread = SpreadRun::start().await?;
    spread.cut(true, None).await?;
    spread.begin_into("a/").await?;
    let (here, there) = (spread.nodes()[0].node_id(), spread.nodes()[1]);
    let mut spec = task_spec(&spread.split.run, &align_task(1), "key")?;
    // The first output is the control folder, of which one file stands for all.
    spec.file_outputs.truncate(1);
    spec.inputs.clear();
    let output = &mut spec.file_outputs[0];
    (output.container_path, output.path_prefix) = ("/control/exit".to_owned(), None);
    output.destination_node_id = Some(here);
    let saved = capture_on(there.context.as_ref(), spread.split.person, spec).await;
    let saved = saved.map_err(|error| error.message)?;
    let [file] = &saved[..] else {
        return Err(format!("one file is saved: {saved:?}").into());
    };
    assert_eq!((file.node_id, &file.bucket), (here, &task_bucket(&spread)));
    let source_ref = address_of(&file.bucket, &file.key, Some(file.version_id));
    assert_eq!(
        spread.split.content(&source_ref).await.0.len() as u64,
        file.size
    );
    let call = HostRpcRequest::DeliverOutput {
        source_ref,
        target_path: "one.txt".to_owned(),
        create_only: false,
    };
    let answer = spread.split.ask(call).await;
    assert!(
        matches!(answer, HostRpcResult::Delivered { .. }),
        "{answer:?}"
    );
    let result = spread
        .newest(0, "a/one.txt")
        .await
        .ok_or("the result arrives")?;
    assert_eq!(result.1, file.size);
    Ok(())
}

/// A file that must not be replaced stays the newest one on its node and is the result. Without a file
/// there, or without that wish, the result becomes the newest one.
#[tokio::test]
async fn keeps_far_result() -> TestResult<()> {
    let mut spread = SpreadRun::start().await?;
    spread.cut(true, None).await?;
    spread.begin_into("reads/").await?;
    for (index, name) in [(0, "a.txt"), (1, "k.txt")] {
        let key = format!("reads/{name}");
        let first = spread.deliver(name, true).await.unwrap();
        let version = spread
            .newest(index, &key)
            .await
            .ok_or("the file arrives")?
            .0;
        assert_eq!(first, format!("aruna://spread/{key}?version={version}"));
        assert_eq!(spread.deliver(name, true).await.unwrap(), first);
        assert_eq!(
            spread.newest(index, &key).await.map(|file| file.0),
            Some(version)
        );
        assert_ne!(spread.deliver(name, false).await.unwrap(), first);
    }
    // The run did not make a file that was there before.
    let earlier = spread
        .newest(1, "reads/k.txt")
        .await
        .ok_or("the file is there")?
        .0;
    spread.begin_into("reads/").await?;
    spread.deliver("k.txt", true).await.unwrap();
    let stored = spread.stored().await;
    assert_eq!(stored.outputs[0].version_id, Some(earlier.to_string()));
    assert_eq!(stored.outputs[0].node_id, Some(spread.nodes()[1].node_id()));
    assert_eq!(stored.origin, None);
    Ok(())
}

/// The storage rules of a run go with each result. The node of the name refuses a file that such a rule
/// keeps from it, and also one over its quota. Waiting changes neither.
#[tokio::test]
async fn far_node_decides() -> TestResult<()> {
    let mut spread = SpreadRun::start().await?;
    spread.cut(true, None).await?;
    spread.begin_into("reads/").await?;
    let (realm, group) = (&spread.split.realm, spread.split.group_id);
    let [here, there, third] = spread.nodes();
    let all = [here, there, third];
    let open = seed_policy(realm, group, &all, &all).await?;
    let closed = seed_policy(realm, group, &[here, third], &all).await?;
    let rule_run = async |rules: Vec<PlacementPolicyRef>| {
        let mut run = spread.stored().await;
        run.storage_rules = rules;
        let (storage, key) = (&spread.split.ctx.storage_handle, run_key(run.run_id));
        let row = run.to_bytes().unwrap();
        write_value(storage, WORKFLOW_RUN_KEYSPACE, key.to_vec(), row).await;
    };
    for (rule, name, allowed) in [
        (open, "k.txt", true),
        (closed, "n.txt", false),
        (closed, "q.txt", true),
    ] {
        rule_run(vec![rule]).await;
        let answer = spread.decided(name).await;
        if allowed {
            answer.unwrap();
            let index = if name == "k.txt" { 1 } else { 2 };
            let file = spread.newest(index, &format!("reads/{name}")).await;
            assert_eq!(file.map(|file| file.2), Some(vec![rule]), "{name}");
            continue;
        }
        let error = answer.unwrap_err();
        assert!(matches!(error, ContractError::Denied { .. }), "{error:?}");
        assert!(error.to_string().contains("not permitted"), "{error}");
        assert_eq!(spread.newest(1, "reads/n.txt").await, None);
    }

    rule_run(Vec::new()).await;
    let storage = &there.context.storage_handle;
    let id = realm.realm_id.as_bytes().to_vec();
    let row = read_value(storage, REALM_CONFIG_KEYSPACE, id.clone()).await;
    let mut config = RealmConfigDocument::from_bytes(&row.ok_or("a realm config")?)?;
    config.quota.default_quota_bytes = Some(1);
    let row = config.to_bytes(&realm.actor(there))?;
    write_value(storage, REALM_CONFIG_KEYSPACE, id, row).await;
    let error = spread.decided("n.txt").await.unwrap_err();
    assert!(matches!(error, ContractError::Denied { .. }), "{error:?}");
    assert!(error.to_string().contains("quota exceeded"), "{error}");
    assert_eq!(spread.stored().await.outputs.len(), 2);
    Ok(())
}

/// The person needs WRITE at each node that keeps a part of the folder, at the start by what the own
/// node knows, and at each delivery by what the other node knows. A node outside the folder is not asked.
#[tokio::test]
async fn needs_far_right() -> TestResult<()> {
    let mut spread = SpreadRun::start().await?;
    spread.cut(true, None).await?;
    spread.begin_into("reads/").await?;
    let there = spread.nodes()[1];
    let denied = async |reason: &str| {
        let error = spread.decided("k.txt").await.unwrap_err();
        assert!(matches!(error, ContractError::Denied { .. }), "{error:?}");
        assert!(error.to_string().contains(reason), "{error}");
        assert_eq!(spread.newest(1, "reads/k.txt").await, None);
        assert!(spread.stored().await.outputs.is_empty());
    };
    spread.split.switch_off(true).await?;
    denied("Account is deactivated").await;
    spread.split.switch_off(false).await?;
    let ids = spread.nodes().map(TestNode::node_id);
    let narrow = |role: &mut Role, data: &str| {
        role.permissions.remove(&format!("{data}/**"));
        for (node, right) in
            ids.iter()
                .zip([Permission::WRITE, Permission::READ, Permission::WRITE])
        {
            role.permissions.insert(format!("{data}/{node}/**"), right);
        }
    };
    spread.change_role(&[there], narrow).await?;
    denied("Permission denied").await;
    spread.deliver("q.txt", false).await.unwrap();

    // Now the own node knows it too.
    spread.change_role(&[spread.nodes()[0]], narrow).await?;
    for (prefix, allowed) in [
        ("reads/", false),
        ("reads/h", false),
        ("a/", true),
        ("rest/", true),
    ] {
        let start = spread.begin_into(prefix).await;
        match allowed {
            true => start?,
            false => assert!(
                matches!(start, Err(CatalogError::Forbidden)),
                "{prefix}: {start:?}"
            ),
        }
    }
    Ok(())
}

/// A rule of the other node about sessions sees the session that the run was started in.
#[tokio::test]
async fn rules_see_session() -> TestResult<()> {
    let mut spread = SpreadRun::start().await?;
    spread.cut(true, None).await?;
    spread.begin_into("reads/").await?;
    let there = spread.nodes()[1];
    let (storage, group) = (&there.context.storage_handle, spread.split.group_id);
    let key = group.to_bytes().to_vec();
    let row = read_value(storage, AUTH_KEYSPACE, key.clone()).await;
    let mut rights = GroupAuthorizationDocument::from_bytes(&row.ok_or("the group exists")?)?;
    rights.policies.push(RequestPolicy {
        policy_id: Ulid::generate(),
        name: "no-assistants".to_owned(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "request.session.kind == 'assistant'".to_owned(),
        enabled: true,
    });
    let row = rights.to_bytes(&spread.split.realm.actor(there))?;
    write_value(storage, AUTH_KEYSPACE, key, row).await;
    for (kind, allowed) in [(SessionKind::Assistant, false), (SessionKind::Portal, true)] {
        spread.split.run.session = Some(SessionRef {
            sid: "one".to_owned(),
            kind,
            name: None,
            via: None,
        });
        let answer = spread.decided("k.txt").await;
        assert_eq!(answer.is_ok(), allowed, "{kind:?}: {answer:?}");
        if let Err(error) = answer {
            assert!(matches!(error, ContractError::Denied { .. }), "{error:?}");
            // The rule refuses the upload itself, not only the look at what arrived.
            assert_eq!(spread.newest(1, "reads/k.txt").await, None);
        }
    }
    Ok(())
}

/// A person who may write only the output bucket cannot use the bucket for task files. With results for
/// another node the start says so. An own folder keeps the task files itself, and the tasks stay here.
#[tokio::test]
async fn needs_task_bucket() -> TestResult<()> {
    let mut spread = SpreadRun::start().await?;
    spread.put([(0, "a/in.txt".to_owned())], b"first").await?;
    let (bucket, here) = (task_bucket(&spread), spread.nodes()[0].node_id());
    let narrow = |role: &mut Role, data: &str| {
        role.permissions.remove(&format!("{data}/**"));
        for path in ["spread", "spread/**"] {
            role.permissions
                .insert(format!("{data}/*/{path}"), Permission::WRITE);
        }
    };
    spread.change_role(&spread.nodes(), narrow).await?;
    let start = spread.begin_into("reads/").await;
    assert!(
        matches!(&start, Err(CatalogError::Refused(text)) if text.contains(&bucket)),
        "{start:?}"
    );
    spread.begin_into("a/").await?;
    let run = &spread.split.run;
    assert_eq!(run.task_bucket, None);
    let job = spread
        .split
        .submit(1, "s3://spread/a/in.txt")
        .await
        .unwrap();
    assert_eq!(job.payload.target_node_id, Some(here));

    // The bucket stays closed for the person: work files of a step are refused there, as before.
    let mut spec = task_spec(run, &align_task(2), "key")?;
    spec.inputs.clear();
    let mut work = spec.file_outputs.pop().ok_or("a step has a work folder")?;
    assert!(matches!(
        work.destination,
        OutputDestination::RunArea { .. }
    ));
    (work.container_path, work.path_prefix) = ("/work/out.txt".to_owned(), None);
    spec.file_outputs = vec![work];
    let saved = capture_on(&spread.split.ctx, spread.split.person, spec).await;
    let refused = saved.unwrap_err();
    assert_eq!(refused.kind, JobErrorKind::Permanent, "{refused:?}");
    assert!(refused.message.contains("access denied"), "{refused:?}");
    Ok(())
}

/// While the node of a result is away, the delivery is a fault that a later try may pass, and nothing
/// counts as delivered. A resumed run delivers the same files again.
#[tokio::test]
async fn waits_for_node() -> TestResult<()> {
    let mut spread = SpreadRun::start().await?;
    spread.cut(true, None).await?;
    spread.begin_into("reads/").await?;
    spread.servers[0].abort();
    let address = "aruna-staging://tasks/one.txt";
    let HostRpcResult::UploadAck { receipt, .. } = spread.upload(address, b"kept").await else {
        return Err("the own area takes files".into());
    };
    let kept = receipt.ok_or("an upload has a receipt")?.address;
    for create_only in [false, true] {
        let error = spread.deliver("k.txt", create_only).await.unwrap_err();
        assert!(matches!(error, ContractError::Internal { .. }), "{error:?}");
        assert!(error.to_string().contains("does not answer"), "{error}");
    }
    spread.deliver("q.txt", false).await.unwrap();
    let names = |run: &WorkflowRunRecord| {
        let files = run.outputs.iter().map(|file| file.name.clone());
        files.collect::<Vec<_>>()
    };
    assert_eq!(names(&spread.stored().await), ["q.txt"]);

    let server = spread.serve(1).await?;
    spread.servers.push(server);
    spread.deliver("k.txt", false).await.unwrap();
    assert_eq!(names(&spread.stored().await), ["q.txt", "k.txt"]);

    let mut ended = spread.stored().await;
    ended.state = RunState::Failed;
    let key = run_key(ended.run_id).to_vec();
    let storage = &spread.split.ctx.storage_handle;
    write_value(storage, WORKFLOW_RUN_KEYSPACE, key, ended.to_bytes()?).await;
    let creator = spread.split.realm.auth_for(spread.split.person);
    let serving = spread.split.serving();
    let resume = FollowRunOperation::new(&creator, serving, ended.run_id, Follow::Resume);
    let next = drive(resume, &spread.split.ctx).await?;
    assert_eq!(next.task_bucket, ended.task_bucket);
    spread.split.run = spread.prepare(&next).await;
    let call = HostRpcRequest::DeliverOutput {
        source_ref: kept,
        target_path: "k.txt".to_owned(),
        create_only: false,
    };
    let answer = spread.split.ask(call).await;
    let HostRpcResult::Delivered { location } = answer else {
        return Err(format!("the file of the first run arrives: {answer:?}").into());
    };
    assert_eq!(spread.split.content(&location).await.0, b"kept");
    Ok(())
}
