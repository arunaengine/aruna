//! Tests single-node workflow catalog, run lifecycle, provenance crates, secrets and encryption.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use aruna_compute::registry::ExecutorRegistry;
use aruna_core::compute::Secret;
use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, DISTRIBUTION_KEYSPACE, S3_BUCKET_KEYSPACE,
    USER_KEYSPACE,
};
use aruna_core::node::vault::NodeVaultKey;
use aruna_core::secrets::{
    Delivery, ResponseExposure, SecretConsumer, SecretFields, SecretKind, SecretName, UseRule,
};
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::parse_workflow_secrets;
use aruna_core::structs::execution::workflow::{StoredWorkflowLanguage, WorkflowVisibility};
use aruna_core::structs::execution::workflow_run::{
    RunOutput, RunState, WorkflowSecretBinding, WorkflowSecretScope,
};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::distribution::snapshot::{DistributionView, SignedSnapshot};
use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect, WorkflowHost};
use aruna_ops_data::distribution::test_record::{binding, realm as test_realm, record, secret};
use aruna_ops_data::metadata::record_reads::DocumentRecordOperation;
use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use aruna_ops_identity::secrets::SecretChange;
use aruna_ops_identity::secrets::node::{NodeChange, NodeSecretOperation};
use aruna_ops_work::jobs::lifecycle::submit_external::IngressNode;
use aruna_ops_work::jobs::workflow::credential::RunIdentity;
use aruna_ops_work::jobs::workflow::vault_secrets::ReleaseVaultSecrets;
use aruna_ops_work::workflows::CatalogError;
use aruna_ops_work::workflows::import::{CreateWorkflowOperation, NewWorkflow, SourceInput};
use aruna_ops_work::workflows::runs::admit::{PinnedInput, RunRequest, StartRunOperation};
use aruna_ops_work::workflows::runs::control::{Follow, FollowRunOperation};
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
use aruna_runner::testing::{read_value, seed_bucket, write_value};
use aruna_workflow_contract::host::{SecretPlaceholder, StartTask, TaskFolders, TaskResources};
use aruna_workflow_contract::message::{LiveWorkflowEvent, TaskChange, TaskState};
use aruna_workflow_contract::preflight::{GraphNode, NodeKind, SourceFile, WorkflowGraph};
use aruna_workflow_contract::{
    ContractError, HostRpcRequest, HostRpcResult, PreflightKind, PreflightResult,
};
use serde_json::json;
use ulid::Ulid;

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

/// A run reads a named file in the part of another node, which checks the creator at every read:
/// the right, the account and the encryption. A changed file is read at its version.
#[tokio::test]
async fn reads_other_part() -> TestResult<()> {
    let realm = Topology::spawn(2, 0, 1).await?;
    let group_id = realm.seed_group().await?;
    let person = UserId::local(Ulid::generate(), realm.realm_id);
    realm.grant_group_user(group_id, person).await?;
    let here = realm.family_nodes()[0];
    let there = (realm.node_ids().into_iter()).find(|node| *node != here.node_id());
    let there = realm.find(there.ok_or("the realm has a second node")?);
    let nodes = [here, there];
    let ctx = with_workflow(here);
    let creator = realm.auth_for(person);
    seed_bucket(&ctx, "results", group_id, realm.user_id, Vec::new()).await;
    for node in nodes {
        seed_bucket(&node.context, "split", group_id, realm.user_id, Vec::new()).await;
    }
    let key = "z/two.txt";
    let first = put_object(&realm, there, group_id, "split", key, b"first").await?;
    split_bucket(nodes, "split", true).await?;

    let workflow = CreateWorkflowOperation::new(&creator, here.node_id(), new_workflow(group_id));
    let created = drive(workflow, &ctx).await?;
    let request = RunRequest {
        group_id,
        workflow_id: created.workflow_id,
        version: created.version,
        values: json!({}),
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
    };
    let serving = (here.node_id(), realm.realm_id);
    let run = drive(StartRunOperation::new(&creator, serving, request), &ctx).await?;
    let ask = async |request: HostRpcRequest| {
        let node = CallNode {
            node_id: here.node_id(),
            realm_id: realm.realm_id,
            routing: NodeRouting::default(),
            ingress: IngressNode {
                local: here.node_id(),
                realm_id: realm.realm_id,
                now_ms: aruna_core::time::unix_timestamp_millis(),
                fresh: BTreeMap::new(),
            },
            disabled: Default::default(),
        };
        let call = AnswerCallOperation::new(run.record.clone(), node, 1, request);
        drive(call, &ctx).await.unwrap()
    };
    let stat = async |address: &str| {
        let address = address.to_owned();
        ask(HostRpcRequest::StorageStat { address }).await
    };
    let refusal = async |address: &str| match stat(address).await {
        HostRpcResult::Failed(error) => error.to_string(),
        other => panic!("{address}: {other:?}"),
    };
    let current = async || match stat("s3://split/z/two.txt").await {
        HostRpcResult::StorageStat { entry: Some(entry) } => entry,
        other => panic!("{other:?}"),
    };
    let content = async |address: String| {
        let offset = 0;
        match ask(HostRpcRequest::StorageDownload { address, offset }).await {
            HostRpcResult::StorageChunk { bytes, version, .. } => (bytes, version),
            other => panic!("{other:?}"),
        }
    };

    let entry = current().await;
    assert_eq!((entry.size, entry.version), (5, Some(first.to_string())));
    assert!(entry.sha256.is_some());
    // An overwrite there is found by the name, and the first version stays what it was.
    split_bucket(nodes, "split", false).await?;
    let second = put_object(&realm, there, group_id, "split", key, b"second").await?;
    split_bucket(nodes, "split", true).await?;
    assert_eq!(current().await.version, Some(second.to_string()));
    let named = content("s3://split/z/two.txt".to_owned()).await;
    assert_eq!(named, (b"second".to_vec(), Some(second.to_string())));
    let exact = format!("s3://split/{key}?version={first}");
    let kept = content(exact.clone()).await;
    assert_eq!(kept, (b"first".to_vec(), Some(first.to_string())));

    let unknown = format!("s3://split/{key}?version={}", run.record.run_id);
    assert!(refusal(&unknown).await.contains("moving to another node"));
    assert!(
        refusal("s3://split/z/none.txt")
            .await
            .contains("on other nodes")
    );

    let storage = &there.context.storage_handle;
    let sealed = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(Ulid::generate()),
        key_generation: 1,
        ..BucketEncryption::default()
    };
    let space = BUCKET_ENCRYPTION_KEYSPACE;
    write_value(storage, space, b"split".to_vec(), sealed.to_bytes()?).await;
    assert!(refusal(&exact).await.contains("the file is encrypted"));
    let plain = BucketEncryption::default().to_bytes()?;
    write_value(storage, space, b"split".to_vec(), plain).await;
    current().await;

    // Only the other node knows yet that the account is off, then that the right is gone.
    let account = |attributes| User {
        user_id: person,
        name: "person".to_owned(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes,
    };
    let off = [(DEACTIVATED_ATTRIBUTE.to_owned(), "admin".to_owned())];
    let (id, actor) = (person.to_bytes().to_vec(), realm.actor(there));
    let user = account(off.into()).to_bytes(&actor)?;
    write_value(storage, USER_KEYSPACE, id.clone(), user).await;
    assert!(refusal(&exact).await.contains("switched off"));
    let user = account(Default::default()).to_bytes(&actor)?;
    write_value(storage, USER_KEYSPACE, id, user).await;
    current().await;
    let group = group_id.to_bytes().to_vec();
    let row = read_value(storage, AUTH_KEYSPACE, group.clone()).await;
    let mut rights = GroupAuthorizationDocument::from_bytes(&row.ok_or("the group exists")?)?;
    for role in rights.roles.values_mut() {
        role.assigned_users.remove(&person);
    }
    write_value(storage, AUTH_KEYSPACE, group, rights.to_bytes(&actor)?).await;
    assert!(refusal(&exact).await.contains("may not read it"));
    let shown = refusal("s3://split/z/two.txt").await;
    assert!(shown.contains("does not show the file"), "{shown}");

    realm.limit_dials(there.node_id()).await;
    stop_node(there).await;
    for address in ["s3://split/z/two.txt", &exact] {
        let away = refusal(address).await;
        assert!(away.contains("does not answer"), "{address}: {away}");
    }
    Ok(())
}
