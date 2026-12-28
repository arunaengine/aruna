//! Tests multi-node workflow log replication, failover resume and data-aware placement planning.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use aruna_compute::registry::ExecutorRegistry;
use aruna_core::compute::quota::{ComputeDemandSnapshot, ComputeReservationSnapshot};
use aruna_core::compute::{ExecutorAvailability, ExecutorCapability, ResourceEnvelope, Secret};
use aruna_core::effects::StorageEffect;
use aruna_core::heartbeat::{HeldHeartbeat, NodeHeartbeat};
use aruna_core::id::NodeId;
use aruna_core::job_request::{SubmissionScope, submission_of};
use aruna_core::keyspaces::{NODE_INFO_KEYSPACE, NODE_SUBJECT_KEYSPACE, POLICY_CACHE_KEYSPACE};
use aruna_core::node::vault::NodeVaultKey;
use aruna_core::placement::resolve_shard_holders;
use aruna_core::secrets::{
    Delivery, ResponseExposure, SecretConsumer, SecretFields, SecretKind, SecretName, UseRule,
};
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::execution::job::identity::{JobId, RETENTION_MS};
use aruna_core::structs::execution::job::input::{
    InputContent, JobPayload, TaskSecretBinding, WORKFLOW_UNPROTECTED_TAG, parse_workflow_rules,
    run_area_bucket,
};
use aruna_core::structs::execution::job::local::{JobErrorKind, JobRecord, WorkspaceMode};
use aruna_core::structs::execution::workflow::{StoredWorkflowLanguage, WorkflowVisibility};
use aruna_core::structs::execution::workflow_run::{
    RunOutput, RunState, WorkflowRunSpec, WorkflowSecretBinding, WorkflowSecretScope,
};
use aruna_core::structs::placement::node_subject::{
    NODE_SUBJECT_KEY, NodeSubjectRecord, storage_subject,
};
use aruna_core::structs::placement::policy::document::{
    PlacementPolicyDocument, PolicyPublicationClaim,
};
use aruna_core::structs::placement::policy::{
    PlacementPolicy, PlacementPolicyRef, PlacementSelector, PlacementSubject, VerifiedPolicy,
};
use aruna_core::structs::storage::node_info::{
    AdvertisementEpoch, NodeInfoDocument, NodeUrls, NodeUtilization, node_info_key,
};
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_core::time::unix_timestamp_millis;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect, WorkflowError, WorkflowHost};
use aruna_ops_data::s3::object::get::{GetObjectInput, GetObjectOperation};
use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use aruna_ops_identity::placement::policy::cache::{PolicyCacheEntry, cache_key};
use aruna_ops_identity::placement::policy::gate::GateOperation;
use aruna_ops_identity::secrets::SecretChange;
use aruna_ops_identity::secrets::node::{NodeChange, NodeSecretOperation};
use aruna_ops_work::jobs::lifecycle::family_reads::FamilyProjectionOperation;
use aruna_ops_work::jobs::lifecycle::submit_external::{
    ExternalSubmission, IngressNode, SubmitExternalOperation,
};
use aruna_ops_work::jobs::workflow::credential::RunIdentity;
use aruna_ops_work::jobs::workflow::inputs::LoadInputsOperation;
use aruna_ops_work::jobs::workflow::vault_secrets::ReleaseVaultSecrets;
use aruna_ops_work::workflows::CatalogError;
use aruna_ops_work::workflows::import::{CreateWorkflowOperation, NewWorkflow, SourceInput};
use aruna_ops_work::workflows::runs::admit::{PinnedInput, RunRequest, StartRunOperation};
use aruna_ops_work::workflows::runs::control::{Follow, FollowRunOperation};
use aruna_ops_work::workflows::runs::data::{Target, WriteBody, WriteObjectOperation, resolve};
use aruna_ops_work::workflows::runs::log::{
    AppendLogOperation, LineageLogOperation, LoadLogOperation,
};
use aruna_ops_work::workflows::runs::plan::{COMPUTE_TO_DATA, DATA_TO_COMPUTE, PlanRunOperation};
use aruna_ops_work::workflows::runs::reads::{
    GetTaskOperation, ListRunsOperation, RunFilter, RunSnapshotOperation,
};
use aruna_ops_work::workflows::runs::replica::{
    ReplicateLogOperation, UNREACHABLE, record_holders, replica_note,
};
use aruna_ops_work::workflows::runs::run::{
    AnswerCallOperation, CallNode, PrepareRunOperation, Prepared,
};
use aruna_ops_work::workflows::runs::tasks::{task_key_of, task_spec};
use aruna_ops_work::workflows::runs::{ChangeRunOperation, RunChange};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::seed_bucket;
use aruna_workflow_contract::host::{
    DirectInput, HostRpcRequest, HostRpcResult, StagedFile, StartTask, TaskFolders, TaskResources,
};
use aruna_workflow_contract::message::HostToCoordinator;
use aruna_workflow_contract::preflight::{RunLogEntry, SourceFile, WorkflowGraph};
use aruna_workflow_contract::{ContractError, PreflightKind, PreflightResult};
use futures_util::StreamExt;
use serde_json::{Value, json};
use ulid::Ulid;

use crate::topology::{TestNode, TestResult, Topology, wait_until};

const CWL: &str = "cwlVersion: v1.2\nclass: CommandLineTool\nbaseCommand: echo\n";
const BIG_BYTES: usize = 1 << 20;
const SMALL_BYTES: usize = 1024;

struct PlanHost {
    graph: Value,
    sent: Arc<Mutex<Vec<HostToCoordinator>>>,
}

#[async_trait::async_trait]
impl WorkflowHost for PlanHost {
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
                        nodes: Vec::new(),
                        edges: Vec::new(),
                    },
                }))
            }
            WorkflowEffect::Preflight(PreflightKind::ValidateValues { .. }) => {
                WorkflowAnswer::Preflight(Ok(PreflightResult::ValidateValues {
                    valid: true,
                    response_json: json!({}),
                }))
            }
            WorkflowEffect::Preflight(PreflightKind::DryRun { .. }) => {
                WorkflowAnswer::Preflight(Ok(PreflightResult::DryRun {
                    graph_json: self.graph.clone(),
                    tasks: Vec::new(),
                    diagnostics: Vec::new(),
                }))
            }
            WorkflowEffect::Preflight(_) => WorkflowAnswer::Preflight(Err(WorkflowError::Refused(
                ContractError::unsupported("test"),
            ))),
            WorkflowEffect::Open { .. } => WorkflowAnswer::Opened(Ok(())),
            WorkflowEffect::Send { message, .. } => {
                self.sent.lock().unwrap().push(message);
                WorkflowAnswer::Sent(Ok(()))
            }
            WorkflowEffect::Receive { .. } => WorkflowAnswer::Received(Ok(None)),
            WorkflowEffect::Close { .. } => WorkflowAnswer::Closed(Ok(())),
            WorkflowEffect::WakeRun { .. } => WorkflowAnswer::RunWoken,
        }
    }
}

fn attach_host(
    node: &TestNode,
    graph: Value,
) -> (DriverContext, Arc<Mutex<Vec<HostToCoordinator>>>) {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = (*node.context).clone();
    ctx.compute_handle = Some(Arc::new(ExecutorRegistry::new().with_workflow(Arc::new(
        PlanHost {
            graph,
            sent: sent.clone(),
        },
    ))));
    (ctx, sent)
}

pub(crate) async fn seed_blob(
    realm: &Topology,
    node: &TestNode,
    group_id: GroupId,
    bucket: &str,
    key: &str,
    size: usize,
) -> TestResult<Ulid> {
    let body = BackendStream::new(tokio_util::io::ReaderStream::new(std::io::Cursor::new(
        vec![b'A'; size],
    ))) as BackendStream<Result<bytes::Bytes, StreamError>>;
    let gate = GateOperation::new(realm.realm_id, unix_timestamp_millis());
    let gate = drive(gate, node.context.as_ref()).await?;
    let mut put = PutObjectOperation::new(PutObjectConfig {
        user_id: realm.user_id,
        group_id,
        realm_id: realm.realm_id,
        node_id: node.node_id(),
        request: PutObjectInput {
            bucket: bucket.to_owned(),
            key: key.to_owned(),
            content_length: Some(size as u64),
            body: Some(body),
        },
        expected_checksums: Vec::new(),
        checksum_type: None,
        exists: false,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: RoutingSnapshot::single(group_id),
    });
    if let Some(gate) = gate {
        put = put.with_gate(gate);
    }
    Ok(drive(put, node.context.as_ref()).await?.version_id)
}

/// Publishes a policy of the group that admits only `nodes`, and lets `readers` know it.
pub(crate) async fn seed_policy(
    realm: &Topology,
    group_id: GroupId,
    nodes: &[&TestNode],
    readers: &[&TestNode],
) -> TestResult<PlacementPolicyRef> {
    let selectors = nodes.iter().map(|node| PlacementSelector {
        node_id: Some(node.node_id()),
        location: None,
        labels: Vec::new(),
        executor_kind: None,
    });
    let policy = PlacementPolicy::new(Ulid::generate(), "residency".into(), selectors.collect())?;
    let policy = VerifiedPolicy::verify(policy.owned_by(group_id)?)?;
    let claim = PolicyPublicationClaim::new(
        realm.realm_id,
        &policy,
        nodes[0].node_id(),
        realm.user_id,
        Ulid::generate(),
        unix_timestamp_millis(),
        [0; 32],
    );
    let net = nodes[0].context.net_handle.as_ref().ok_or("a net handle")?;
    let claim = claim.signed_with(|message| net.sign(message));
    let document = PlacementPolicyDocument::new(realm.realm_id, &policy, claim);
    let known = PolicyCacheEntry::verified(&document, unix_timestamp_millis());
    for node in readers {
        let placed = realm.config.placement_entry(node.node_id());
        let subject = storage_subject(placed.ok_or("a placed node")?, 1);
        let subject = NodeSubjectRecord::seed(subject)?;
        for (key_space, key, value) in [
            (
                NODE_SUBJECT_KEYSPACE,
                NODE_SUBJECT_KEY.to_vec().into(),
                subject.to_bytes()?,
            ),
            (
                POLICY_CACHE_KEYSPACE,
                cache_key(&policy.policy_ref()),
                known.to_bytes()?,
            ),
        ] {
            let write = StorageEffect::Write {
                key_space,
                key,
                value: value.into(),
                txn_id: None,
            };
            let _ = node.context.storage_handle.send_storage_effect(write).await;
        }
    }
    Ok(policy.policy_ref())
}

/// The placement policies of a stored file.
async fn stored_policies(
    realm: &Topology,
    node: &TestNode,
    (group_id, target): (GroupId, Target),
) -> TestResult<Vec<PlacementPolicyRef>> {
    let get = GetObjectOperation::new(GetObjectInput {
        bucket: target.bucket,
        key: target.key,
        version_id: target.version,
        range: None,
        group_id,
        user_identity: realm.user_id,
        realm_id: realm.realm_id,
        node_id: node.node_id(),
    });
    Ok(drive(get, node.context.as_ref()).await?.source_policies)
}

fn upload_workflow(group_id: GroupId) -> NewWorkflow {
    NewWorkflow {
        group_id,
        name: "fed-hello".to_owned(),
        description: None,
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

async fn advertise_executor(
    realm: &Topology,
    reader: &TestNode,
    target: NodeId,
    gpus: u32,
    now_ms: u64,
) -> TestResult<HeldHeartbeat> {
    let subject = PlacementSubject {
        node_id: target,
        generation: 1,
        location: "eu".to_owned(),
        labels: BTreeMap::new(),
        executor_kind: None,
        local_to_controller: true,
    };
    let mut cap = ExecutorCapability::new("docker".into(), "docker".into(), subject)?;
    cap.file_staging = true;
    cap.declared.gpus = gpus;
    cap.limits = ResourceEnvelope {
        max_cpu_cores: Some(8),
        max_ram_bytes: Some(16 << 30),
        max_disk_bytes: Some(100 << 30),
        max_concurrent: Some(4),
    };
    let availability = ExecutorAvailability {
        free_cpu_cores: Some(8),
        free_ram_bytes: Some(16 << 30),
        free_disk_bytes: Some(100 << 30),
        active_executions: 0,
        observed_at_ms: now_ms,
    };
    cap.availability = Some(availability);
    let epoch = AdvertisementEpoch {
        membership_generation: 1,
        publisher_generation: 1,
        observed_at_ms: now_ms,
    };
    let utilization = NodeUtilization {
        storage_bytes_used: 0,
        documents_held: None,
        load_permille: Some(0),
        heartbeat_at_ms: now_ms,
        download_slots: None,
        storage_capacity_bytes: None,
    };
    let demand = ComputeDemandSnapshot {
        epoch,
        groups: Vec::new(),
        truncated: false,
    };
    let reservation = ComputeReservationSnapshot {
        epoch,
        reserved: Default::default(),
    };
    let doc = NodeInfoDocument {
        node_id: target,
        executors: vec![cap],
        labels: BTreeMap::new(),
        urls: NodeUrls {
            api: None,
            s3: None,
        },
        utilization,
        updated_at_ms: now_ms,
        epoch,
        compute_draining: false,
        leaving: false,
        demand: demand.clone(),
        reservation,
    };
    reader
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: NODE_INFO_KEYSPACE,
            key: node_info_key(target).into(),
            value: postcard::to_allocvec(&doc)?.into(),
            txn_id: None,
        })
        .await;
    Ok(HeldHeartbeat {
        node_id: target,
        heartbeat: NodeHeartbeat {
            realm_id: realm.realm_id,
            epoch,
            sequence: 1,
            utilization,
            availability: vec![("docker".into(), availability)],
            reservation,
            demand,
            jobs: None,
        },
        age_ms: 0,
        received_at_ms: now_ms,
    })
}

/// Replicates an active workflow run and its log pages over real P2P to a group record holder,
/// refuses resume there while the coordinator is heard or to a non-owner, then resumes as owner.
#[tokio::test]
async fn replicates_workflow_run() -> TestResult<()> {
    let realm = Topology::spawn(3, 0, 2).await?;
    let group_id = realm.seed_group().await?;
    let other_user = UserId::local(Ulid::generate(), realm.realm_id);
    realm.grant_group_user(group_id, other_user).await?;

    // Both nodes start a run. Two of the three nodes keep the group's records, so one of these two
    // does; the other one coordinates.
    let mut pair = realm.family_nodes();
    if !record_holders(&realm.config, group_id, pair[0].node_id()).contains(&pair[1].node_id()) {
        pair.reverse();
    }
    let (coord, surviving) = (pair[0], pair[1]);
    let holders = record_holders(&realm.config, group_id, coord.node_id());
    assert!(holders.contains(&surviving.node_id()), "{holders:?}");

    let (coord_ctx, _) = attach_host(coord, Value::Null);
    let (surviving_ctx, surviving_sent) = attach_host(surviving, Value::Null);
    let (owner, other) = (realm.auth_context(), realm.auth_for(other_user));

    seed_bucket(&coord_ctx, "results", group_id, realm.user_id, Vec::new()).await;
    seed_bucket(
        &surviving_ctx,
        "results",
        group_id,
        realm.user_id,
        Vec::new(),
    )
    .await;
    let wf = drive(
        CreateWorkflowOperation::new(&owner, coord.node_id(), upload_workflow(group_id)),
        &coord_ctx,
    )
    .await?;

    let request = RunRequest {
        group_id,
        workflow_id: wf.workflow_id,
        version: wf.version,
        values: json!({"message": "replicate"}),
        inputs: Vec::new(),
        inputs_json: None,
        output: Some(RunOutput {
            bucket: "results".to_owned(),
            prefix: "fed/".to_owned(),
            node_id: None,
            dataset_json: None,
        }),
        provenance_crate: false,
        idempotency_key: None,
        placement_site: None,
        secrets: BTreeMap::new(),
    };
    let coord_serving = (coord.node_id(), realm.realm_id);
    let run_id = drive(
        StartRunOperation::new(&owner, coord_serving, request),
        &coord_ctx,
    )
    .await?
    .record
    .run_id;

    drive(
        ChangeRunOperation::new(
            run_id,
            vec![RunChange::State {
                state: RunState::Running,
                error: None,
            }],
        ),
        &coord_ctx,
    )
    .await?;
    drive(
        AppendLogOperation::new(
            run_id,
            RunLogEntry::Begin {
                run_start_json: json!({"run": run_id.to_string()}),
            },
        ),
        &coord_ctx,
    )
    .await?;
    for seq in 1..=3 {
        drive(
            AppendLogOperation::new(
                run_id,
                RunLogEntry::Change {
                    seq,
                    change_json: json!({"task": seq}),
                },
            ),
            &coord_ctx,
        )
        .await?;
    }

    let sent = drive(
        ReplicateLogOperation::new(run_id, coord_serving, 0),
        &coord_ctx,
    )
    .await?;
    assert_eq!(sent.next_page, 0, "cursor stays on the mutable tail page");
    assert!(
        sent.missed.is_empty(),
        "every holder took the copy: {sent:?}"
    );

    let coord_pages = drive(LoadLogOperation::new(run_id), &coord_ctx).await?;
    let replica_pages = drive(LoadLogOperation::new(run_id), &surviving_ctx).await?;
    assert_eq!(replica_pages, coord_pages);

    let snapshot = drive(RunSnapshotOperation::new(&owner, run_id), &surviving_ctx).await?;
    let (silent, heard) = (BTreeSet::new(), BTreeSet::from([coord.node_id()]));
    let here = surviving.node_id();
    assert_eq!(replica_note(&snapshot.record, here, Some(&heard)), None);
    assert_eq!(
        replica_note(&snapshot.record, here, Some(&silent)),
        Some(UNREACHABLE)
    );

    // While the coordinator sends heartbeats, even the owner cannot resume its run on a holder.
    let surviving_serving = (surviving.node_id(), realm.realm_id);
    let follow = FollowRunOperation::new(&owner, surviving_serving, run_id, Follow::Resume);
    let refused = drive(follow.with_heard(Some(heard)), &surviving_ctx).await;
    let named = coord.node_id().to_string();
    assert!(
        matches!(&refused, Err(CatalogError::Conflict(text)) if text.contains(&named)),
        "{refused:?}"
    );

    // Non-owner non-admin group member cannot resume an unreachable run on the surviving holder.
    let refused = drive(
        FollowRunOperation::new(&other, surviving_serving, run_id, Follow::Resume),
        &surviving_ctx,
    )
    .await;
    assert_eq!(refused, Err(CatalogError::Forbidden));

    // Surviving holder resumes directly from the workflow + log records copied by replication.
    let resumed = drive(
        FollowRunOperation::new(&owner, surviving_serving, run_id, Follow::Resume),
        &surviving_ctx,
    )
    .await?;
    assert_eq!(resumed.resumes_run_id, Some(run_id));
    assert_eq!(resumed.lineage, run_id);
    assert_eq!(resumed.node_id, surviving.node_id());
    let replayed = drive(LineageLogOperation::new(resumed.run_id), &surviving_ctx).await?;
    assert_eq!(replayed, coord_pages);
    let resumed_spec = WorkflowRunSpec {
        run_id: resumed.run_id,
        group_id,
        created_by: realm.user_id,
        realm_id: realm.realm_id,
    };
    let prepared = drive(
        PrepareRunOperation::new(&resumed_spec, surviving.node_id(), "blake3:resume".into()),
        &surviving_ctx,
    )
    .await?;
    assert!(matches!(prepared, Prepared::Ready(_)));
    let messages = surviving_sent.lock().unwrap().clone();
    let replay_pos = messages
        .iter()
        .position(|msg| matches!(msg, HostToCoordinator::RunReplayPages { pages } if *pages == coord_pages))
        .expect("surviving coordinator must stream replicated replay pages");
    let start_pos = messages
        .iter()
        .position(|msg| {
            matches!(
                msg,
                HostToCoordinator::RunStart(payload) if payload.prior_log_pages.is_empty()
            )
        })
        .expect("run start carries empty inline replay after streamed pages");
    assert!(
        replay_pos < start_pos,
        "RunReplayPages must precede RunStart: {messages:?}"
    );
    Ok(())
}

/// Plans a multi-step workflow across a 3-node topology over real P2P input resolution:
/// compute-to-data for bulk CPU, data-to-compute for GPU, and fan-in minimizing staged bytes.
/// The first attempt of an alignment task, without inputs.
pub(crate) fn align_task(task_id: u64) -> StartTask {
    StartTask {
        task_id: Some(task_id),
        step_id: "align".into(),
        name: format!("align-{task_id}"),
        attempt: 1,
        task_key_seed: format!("align-seed-{task_id}"),
        spec_json: json!({}),
        image: Some("tool:1".into()),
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
            cpus: 2,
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
    }
}

// A task gets a file that an earlier task of its run left in the run area of a node, this one or
// another. The child job has no token of the caller to read there, so it must not need one. Each
// copy keeps the placement policies of the file.
#[tokio::test]
async fn stages_earlier_outputs() -> TestResult<()> {
    let realm = Topology::spawn(3, 0, 2).await?;
    let group_id = realm.seed_group().await?;
    // Only a holder of the group's records answers for its files.
    let mut pair = realm.family_nodes();
    if !record_holders(&realm.config, group_id, pair[0].node_id()).contains(&pair[1].node_id()) {
        pair.reverse();
    }
    let (home, away) = (pair[0], pair[1]);
    let (ctx, _) = attach_host(home, Value::Null);
    let owner = realm.auth_context();
    seed_bucket(&ctx, "results", group_id, realm.user_id, Vec::new()).await;
    let workflow = drive(
        CreateWorkflowOperation::new(&owner, home.node_id(), upload_workflow(group_id)),
        &ctx,
    )
    .await?;
    let request = RunRequest {
        group_id,
        workflow_id: workflow.workflow_id,
        version: workflow.version,
        values: json!({"message": "chain"}),
        inputs: Vec::new(),
        inputs_json: None,
        output: Some(RunOutput {
            bucket: "results".to_owned(),
            prefix: "chain/".to_owned(),
            node_id: None,
            dataset_json: None,
        }),
        provenance_crate: false,
        idempotency_key: None,
        placement_site: None,
        secrets: BTreeMap::new(),
    };
    let serving = (home.node_id(), realm.realm_id);
    let run = drive(StartRunOperation::new(&owner, serving, request), &ctx)
        .await?
        .record;
    let both = [home, away];
    let policy = seed_policy(&realm, group_id, &both, &both).await?;
    let call_node = || CallNode {
        node_id: home.node_id(),
        realm_id: realm.realm_id,
        routing: NodeRouting::default(),
        ingress: IngressNode {
            local: home.node_id(),
            realm_id: realm.realm_id,
            now_ms: unix_timestamp_millis(),
            fresh: BTreeMap::new(),
        },
        disabled: BTreeSet::new(),
    };
    for (task_id, node, policies) in [(1, home, Vec::new()), (2, away, vec![policy])] {
        let bucket = run_area_bucket(group_id, node.node_id());
        let context = node.context.as_ref();
        seed_bucket(context, &bucket, group_id, realm.user_id, policies).await;
        let key = format!("{}/tasks/sort-{task_id}-1/work/out.bam", run.run_id);
        let version = seed_blob(&realm, node, group_id, &bucket, &key, SMALL_BYTES).await?;
        let mut address = format!("aruna://{bucket}/{key}?version={version}");
        if node.node_id() != home.node_id() {
            address.push_str(&format!("&node={}", node.node_id()));
        }
        let task = StartTask {
            staged_files: vec![StagedFile {
                path: "out.bam".into(),
                address: Some(address),
                directory: false,
                executable: false,
                size: SMALL_BYTES as u64,
            }],
            ..align_task(task_id)
        };
        let start = HostRpcRequest::StartTask(Box::new(task));
        let call = AnswerCallOperation::new(run.clone(), call_node(), task_id, start);
        let submitted = wait_until("the child job is stored", home.node_id(), || async {
            let read = GetTaskOperation::new(&owner, run.run_id, task_id);
            let task = drive(read, &ctx).await;
            task.is_ok_and(|task| task.child_job_id.is_some())
        });
        // The child waits for an executor that this realm lacks, so only a refusal is answered.
        tokio::select! {
            answer = drive(call, &ctx) => {
                return Err(format!("task {task_id} has no child job: {answer:?}").into());
            }
            stored = submitted => stored?,
        }
    }
    let staged = "aruna-staging://align-2/away-0".to_owned();
    let copy = resolve(&run, &staged)?;
    let copied = stored_policies(&realm, home, (group_id, copy)).await?;
    let deliver = HostRpcRequest::DeliverOutput {
        source_ref: staged,
        target_path: "out.bam".into(),
        create_only: false,
    };
    let call = AnswerCallOperation::new(run.clone(), call_node(), 3, deliver);
    let HostRpcResult::Delivered { location } = drive(call, &ctx).await? else {
        return Err("the copy is not delivered".into());
    };
    let result = resolve(&run, &location)?;
    let delivered = stored_policies(&realm, home, (group_id, result)).await?;
    assert_eq!((copied, delivered), (vec![policy], vec![policy]));

    // A later task without any input carries the rule to whatever node runs it, and is planned
    // only where the rule allows it.
    let start = HostRpcRequest::StartTask(Box::new(align_task(4)));
    let call = AnswerCallOperation::new(run.clone(), call_node(), 4, start);
    let submitted = wait_until("the later job is stored", home.node_id(), || async {
        let task = drive(GetTaskOperation::new(&owner, run.run_id, 4), &ctx).await;
        task.is_ok_and(|task| task.child_job_id.is_some())
    });
    tokio::select! {
        answer = drive(call, &ctx) => {
            return Err(format!("the later task has no child job: {answer:?}").into());
        }
        stored = submitted => stored?,
    }
    let task = drive(GetTaskOperation::new(&owner, run.run_id, 4), &ctx).await?;
    let job_id = task.child_job_id.ok_or("a child job")?;
    let read = FamilyProjectionOperation::new(job_id, unix_timestamp_millis());
    let (_, spec) = drive(read, &ctx)
        .await?
        .ok_or("the job of the later task")?;
    assert!(spec.captured_inputs.is_empty());
    assert_eq!(parse_workflow_rules(&spec.payload.tags)?, vec![policy]);
    assert_eq!(spec.output_policies, vec![policy]);
    Ok(())
}

// A run reads a file of another node only when the rule of the file allows the run's own node, and
// then writes all its files with that rule. The reason of a refusal reaches the coordinator.
#[tokio::test]
async fn reads_remote_rules() -> TestResult<()> {
    let realm = Topology::spawn(3, 0, 2).await?;
    let group_id = realm.seed_group().await?;
    let mut pair = realm.family_nodes();
    if !record_holders(&realm.config, group_id, pair[0].node_id()).contains(&pair[1].node_id()) {
        pair.reverse();
    }
    let (home, away) = (pair[0], pair[1]);
    let (ctx, _) = attach_host(home, Value::Null);
    let owner = realm.auth_context();
    seed_bucket(&ctx, "results", group_id, realm.user_id, Vec::new()).await;
    let workflow = drive(
        CreateWorkflowOperation::new(&owner, home.node_id(), upload_workflow(group_id)),
        &ctx,
    )
    .await?;
    let request = RunRequest {
        group_id,
        workflow_id: workflow.workflow_id,
        version: workflow.version,
        values: json!({"message": "remote"}),
        inputs: Vec::new(),
        inputs_json: None,
        output: Some(RunOutput {
            bucket: "results".to_owned(),
            prefix: "remote/".to_owned(),
            node_id: None,
            dataset_json: None,
        }),
        provenance_crate: false,
        idempotency_key: None,
        placement_site: None,
        secrets: BTreeMap::new(),
    };
    let serving = (home.node_id(), realm.realm_id);
    let start = StartRunOperation::new(&owner, serving, request);
    let run = drive(start, &ctx).await?.record;
    let call_node = || CallNode {
        node_id: home.node_id(),
        realm_id: realm.realm_id,
        routing: NodeRouting::default(),
        ingress: IngressNode {
            local: home.node_id(),
            realm_id: realm.realm_id,
            now_ms: unix_timestamp_millis(),
            fresh: BTreeMap::new(),
        },
        disabled: BTreeSet::new(),
    };
    let both = [home, away];
    let closed = seed_policy(&realm, group_id, &[away], &both).await?;
    let open = seed_policy(&realm, group_id, &both, &both).await?;
    let mut answers = Vec::new();
    for (bucket, policy) in [("closed", closed), ("open", open)] {
        let context = away.context.as_ref();
        seed_bucket(context, bucket, group_id, realm.user_id, vec![policy]).await;
        let version = seed_blob(&realm, away, group_id, bucket, "in.bin", SMALL_BYTES).await?;
        let node = away.node_id();
        let address = format!("aruna://{bucket}/in.bin?version={version}&node={node}");
        let read = HostRpcRequest::StorageDownload { address, offset: 0 };
        let call = AnswerCallOperation::new(run.clone(), call_node(), 1, read);
        answers.push(drive(call, &ctx).await?);
    }
    let HostRpcResult::Failed(ContractError::Denied { message }) = &answers[0] else {
        return Err(format!("the closed file is refused: {answers:?}").into());
    };
    let (rule, here) = (closed.policy_id.to_string(), home.node_id().to_string());
    for part in ["closed/in.bin", &rule, &here] {
        assert!(message.contains(part), "{part} is missing in: {message}");
    }
    assert!(
        matches!(&answers[1], HostRpcResult::StorageChunk { bytes, .. } if !bytes.is_empty()),
        "{answers:?}"
    );
    let target = resolve(&run, "aruna-staging://later/note.txt")?;
    let body = WriteBody::Bytes(b"a note".to_vec());
    let writer = (run.clone(), home.node_id());
    let write = WriteObjectOperation::new(writer, NodeRouting::default(), target.clone(), body);
    drive(write, &ctx).await?;
    let note = stored_policies(&realm, home, (group_id, target)).await?;
    assert_eq!(note, vec![open]);
    Ok(())
}

#[tokio::test]
async fn plans_multi_node() -> TestResult<()> {
    let realm = Topology::spawn(3, 0, 2).await?;
    let group_id = realm.seed_group().await?;
    let all_nodes = [realm.node(0), realm.node(1), realm.node(2)];
    let gpu_node = all_nodes
        .iter()
        .copied()
        .find(|n| record_holders(&realm.config, group_id, n.node_id()).len() == 2)
        .ok_or("expected 1 non-holder in 3-node rf=2 topology")?;
    // The planner admits the child job below without a bearer token, so it must hold the job's
    // family shard. Two of the three nodes hold each shard, so one of the two record holders does.
    let scope = SubmissionScope::Keyed("workflow-task/test/align/1/1".to_owned());
    let family_shard = realm
        .config
        .family_placement(submission_of(realm.user_id, &scope))?;
    let family_holders = resolve_shard_holders(&realm.config, &family_shard);
    let mut holder_ids = record_holders(&realm.config, group_id, gpu_node.node_id());
    holder_ids.sort_by_key(|node| !family_holders.contains(node));
    let (planner, data_node) = (realm.find(holder_ids[0]), realm.find(holder_ids[1]));
    let owner = realm.auth_context();

    for node in [data_node, gpu_node] {
        seed_bucket(
            node.context.as_ref(),
            "data",
            group_id,
            realm.user_id,
            Vec::new(),
        )
        .await;
    }
    let big_ver = seed_blob(&realm, data_node, group_id, "data", "big.bin", BIG_BYTES).await?;
    let small_ver = seed_blob(&realm, gpu_node, group_id, "data", "small.bin", SMALL_BYTES).await?;

    let pin = |name: &str, key: &str, ver: Ulid, node: &TestNode| PinnedInput {
        name: name.to_owned(),
        bucket: "data".to_owned(),
        key: key.to_owned(),
        version_id: ver,
        source_node_id: Some(node.node_id()),
    };
    let big_pin = pin("big", "big.bin", big_ver, data_node);
    let small_pin = pin("small", "small.bin", small_ver, gpu_node);

    let task = |id: u64, step: &str, gpus: Option<u32>, reads: &[&PinnedInput]| {
        let inputs: Vec<Value> = reads
            .iter()
            .map(|p| {
                let src = match p.source_node_id.filter(|n| *n != planner.node_id()) {
                    Some(node) => format!(
                        "aruna://{}/{}?version={}&node={node}",
                        p.bucket, p.key, p.version_id
                    ),
                    None => format!("aruna://{}/{}?version={}", p.bucket, p.key, p.version_id),
                };
                json!({"path": p.key, "source": src, "directory": false})
            })
            .collect();
        json!({"task": {"id": id, "step": step, "image": "tool:1", "inputs": inputs,
            "resources": {"cpus": 2.0, "gpus": gpus}, "after": []}, "markers": []})
    };
    let graph = json!({
        "nodes": [
            task(1, "align", None, &[&big_pin]),
            task(2, "train", Some(1), &[&big_pin]),
            task(3, "merge", None, &[&big_pin, &small_pin]),
        ],
        "edges": [],
    });

    let (ctx, _) = attach_host(planner, graph);
    let created = drive(
        CreateWorkflowOperation::new(&owner, planner.node_id(), upload_workflow(group_id)),
        &ctx,
    )
    .await?;

    let now_ms = unix_timestamp_millis();
    let fresh = BTreeMap::from([
        (
            data_node.node_id(),
            advertise_executor(&realm, planner, data_node.node_id(), 0, now_ms).await?,
        ),
        (
            gpu_node.node_id(),
            advertise_executor(&realm, planner, gpu_node.node_id(), 1, now_ms).await?,
        ),
    ]);
    let ingress = IngressNode {
        local: planner.node_id(),
        realm_id: realm.realm_id,
        now_ms,
        fresh,
    };
    let inputs_json = json!({
        "big": {
            "bucket": big_pin.bucket,
            "key": big_pin.key,
            "version_id": big_pin.version_id.to_string(),
            "source_node_id": big_pin.source_node_id.map(|n| n.to_string()),
        },
        "small": {
            "bucket": small_pin.bucket,
            "key": small_pin.key,
            "version_id": small_pin.version_id.to_string(),
            "source_node_id": small_pin.source_node_id.map(|n| n.to_string()),
        }
    })
    .to_string();
    let request = RunRequest {
        group_id,
        workflow_id: created.workflow_id,
        version: created.version,
        values: json!({}),
        inputs: vec![big_pin, small_pin],
        inputs_json: Some(inputs_json),
        output: None,
        provenance_crate: false,
        idempotency_key: None,
        placement_site: None,
        secrets: BTreeMap::new(),
    };
    let plan = drive(
        PlanRunOperation::new(&owner, ingress.clone(), request.clone())
            .with_token(Some(realm.bearer_token())),
        &ctx,
    )
    .await?;
    assert!(plan.complete, "plan should be complete: {plan:?}");
    assert_eq!(plan.tasks.len(), 3, "{plan:?}");

    let by_step = |name: &str| {
        plan.tasks
            .iter()
            .find(|t| t.step == name)
            .unwrap_or_else(|| panic!("missing step {name} in {plan:?}"))
    };
    let align = by_step("align");
    assert_eq!(align.node_id, Some(data_node.node_id()));
    assert_eq!(align.mode, COMPUTE_TO_DATA);
    assert_eq!(align.bytes, Some(0));

    let train = by_step("train");
    assert_eq!(train.node_id, Some(gpu_node.node_id()));
    assert_eq!(train.mode, DATA_TO_COMPUTE);
    assert_eq!(train.bytes, Some(BIG_BYTES as u64));

    let merge = by_step("merge");
    assert_eq!(merge.node_id, Some(data_node.node_id()));
    assert_eq!(merge.bytes, Some(SMALL_BYTES as u64));

    let listed = drive(
        ListRunsOperation::new(&owner, RunFilter::default(), None, 16),
        &ctx,
    )
    .await?;
    assert_eq!(listed.total, 0, "planning must not admit any runs");

    // Admitting the same remote-pinned run captures input-scoped grants so a child job submits
    // without a bearer token and resolves its remote direct input cleanly.
    seed_bucket(&ctx, "results", group_id, realm.user_id, Vec::new()).await;
    let mut start_req = request;
    start_req.output = Some(RunOutput {
        bucket: "results".to_owned(),
        prefix: "plan/".to_owned(),
        node_id: None,
        dataset_json: None,
    });
    let admitted = drive(
        StartRunOperation::new(&owner, (planner.node_id(), realm.realm_id), start_req)
            .with_token(Some(realm.bearer_token())),
        &ctx,
    )
    .await?;
    assert_eq!(admitted.record.captured_remote.len(), 2);
    assert!(
        admitted
            .record
            .captured_remote
            .iter()
            .all(|entry| entry.captured.grant.is_some()),
        "remote pins carry signed read grants"
    );
    let child_req = StartTask {
        direct_inputs: vec![DirectInput {
            path: "big.bin".into(),
            address: format!(
                "aruna://data/big.bin?version={big_ver}&node={}",
                data_node.node_id()
            ),
            digest: String::new(),
            size: BIG_BYTES as u64,
            executable: false,
            aruna_id: None,
            endpoints: Vec::new(),
        }],
        ..align_task(1)
    };
    let spec = task_spec(&admitted.record, &child_req, &task_key_of("align-seed"))?;
    assert!(
        spec.tags.contains_key(WORKFLOW_UNPROTECTED_TAG),
        "unprotected run child job must carry unprotected staging tag"
    );
    let submission = ExternalSubmission {
        spec: spec.clone(),
        created_by: realm.user_id,
        scope,
        workspace_mode: WorkspaceMode::None,
        workspace_bucket: None,
        retention_ms: RETENTION_MS,
        auth_token: None,
    };
    let accepted = drive(
        SubmitExternalOperation::new(submission, Some(ingress))
            .with_precaptured(admitted.record.captured_remote.clone())
            .local_family(true),
        &ctx,
    )
    .await?;
    assert!(!accepted.job_id.to_string().is_empty());

    // Stage the child job's hashless remote reference on a remote executor (`gpu_node`) through
    // production `LoadInputsOperation` -> `GrantedReadOperation` with no bearer token.
    let big_entry = admitted
        .record
        .captured_remote
        .iter()
        .find(|entry| entry.pin_key == "big.bin")
        .ok_or("missing precaptured entry for big.bin")?;
    let big_input = spec
        .inputs
        .iter()
        .find(|input| input.source_node_id == Some(data_node.node_id()))
        .ok_or("missing remote input on child spec")?;
    let mut ref_capture = big_entry.captured.clone();
    ref_capture.destination_key = big_input.dest_key.clone();
    ref_capture.content = InputContent::Reference {
        etag: None,
        range_bound: false,
    };
    let mut stage_record = JobRecord::new(
        accepted.job_id,
        JobPayload::Execution(spec.clone()),
        realm.user_id,
        gpu_node.node_id(),
        now_ms,
        now_ms,
        None,
    );
    stage_record.captured_inputs = vec![ref_capture];
    let stage_identity = RunIdentity {
        job_id: accepted.job_id,
        user_id: realm.user_id,
        group_id,
        realm_id: realm.realm_id,
        node_id: gpu_node.node_id(),
    };
    let staged_inputs = drive(
        LoadInputsOperation::new(
            stage_identity,
            &spec,
            Arc::new(stage_record),
            &Default::default(),
        ),
        gpu_node.context.as_ref(),
    )
    .await
    .map_err(|error| format!("child granted staging failed: {error:?}"))?;
    let staged_big = staged_inputs
        .iter()
        .find(|item| item.size() == BIG_BYTES as u64)
        .ok_or("missing staged big.bin task input")?;
    let mut stream = staged_big.take_stream().ok_or("missing staged stream")?;
    let mut staged = Vec::new();
    while let Some(chunk) = stream.next().await {
        staged.extend_from_slice(&chunk?);
    }
    assert_eq!(staged.len(), BIG_BYTES);
    assert!(staged.iter().all(|b| *b == b'A'));

    // A remote executor without a local workflow run row verifies the run verdict over P2P
    // from the coordinator before releasing a bound vault secret.
    let secret_name = SecretName::try_from("remote-tok".to_string())?;
    let other_secret = SecretName::try_from("other-tok".to_string())?;
    let mut secret_req =
        RequestWithSecret::make(group_id, created.workflow_id, created.version, &secret_name);
    secret_req.output = Some(RunOutput {
        bucket: "results".to_owned(),
        prefix: "sec/".to_owned(),
        node_id: None,
        dataset_json: None,
    });
    let sec_run = drive(
        StartRunOperation::new(&owner, (planner.node_id(), realm.realm_id), secret_req),
        &ctx,
    )
    .await?
    .record;
    // Confirm `gpu_node` holds no local workflow run row for `sec_run`.
    let local_row = drive(
        RunSnapshotOperation::new(&owner, sec_run.run_id),
        gpu_node.context.as_ref(),
    )
    .await;
    assert_eq!(
        local_row,
        Err(CatalogError::NotFound),
        "gpu_node must not hold a local run row"
    );
    gpu_node
        .context
        .storage_handle
        .open_vault(NodeVaultKey::random());
    for (name, val) in [
        (&secret_name, "remote-verified-secret"),
        (&other_secret, "unbound-secret"),
    ] {
        drive(
            NodeSecretOperation::new(NodeChange {
                realm_id: realm.realm_id,
                node_id: gpu_node.node_id(),
                actor: realm.user_id,
                change: SecretChange::Create {
                    name: name.clone(),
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
                        "token".to_string(),
                        Secret::new(val.to_string()),
                    )])),
                },
                now_ms,
                write_id: Ulid::generate(),
            }),
            gpu_node.context.as_ref(),
        )
        .await?;
    }
    let remote_bindings = BTreeMap::from([(
        "REMOTE_TOK".to_string(),
        TaskSecretBinding {
            workflow_id: created.workflow_id,
            scope: WorkflowSecretScope::Node,
            name: secret_name.clone(),
            field: None,
        },
    )]);
    let remote_identity = RunIdentity {
        job_id: JobId::from_bytes([8; 16]),
        user_id: realm.user_id,
        group_id,
        realm_id: realm.realm_id,
        node_id: gpu_node.node_id(),
    };
    let released = drive(
        ReleaseVaultSecrets::new(remote_identity, sec_run.run_id, remote_bindings.clone()),
        gpu_node.context.as_ref(),
    )
    .await
    .map_err(|error| format!("remote secret release failed: {error:?}"))?;
    assert_eq!(released["REMOTE_TOK"].expose(), "remote-verified-secret");

    // Requesting a valid secret with a valid UseRule that is NOT bound to `sec_run` fails permanently.
    let unbound_bindings = BTreeMap::from([(
        "OTHER_TOK".to_string(),
        TaskSecretBinding {
            workflow_id: created.workflow_id,
            scope: WorkflowSecretScope::Node,
            name: other_secret,
            field: None,
        },
    )]);
    let mismatch = drive(
        ReleaseVaultSecrets::new(remote_identity, sec_run.run_id, unbound_bindings),
        gpu_node.context.as_ref(),
    )
    .await
    .unwrap_err();
    assert_eq!(mismatch.kind, JobErrorKind::Permanent, "{mismatch:?}");

    // A nonexistent run ID also fails closed permanently even with a valid secret and UseRule.
    let absent = drive(
        ReleaseVaultSecrets::new(remote_identity, Ulid::generate(), remote_bindings),
        gpu_node.context.as_ref(),
    )
    .await
    .unwrap_err();
    assert_eq!(absent.kind, JobErrorKind::Permanent, "{absent:?}");
    Ok(())
}

struct RequestWithSecret;

impl RequestWithSecret {
    fn make(group_id: GroupId, workflow_id: Ulid, version: u32, name: &SecretName) -> RunRequest {
        RunRequest {
            group_id,
            workflow_id,
            version,
            values: json!({}),
            inputs: Vec::new(),
            inputs_json: None,
            output: None,
            provenance_crate: false,
            idempotency_key: None,
            placement_site: None,
            secrets: BTreeMap::from([(
                "REMOTE_TOK".to_string(),
                WorkflowSecretBinding {
                    scope: WorkflowSecretScope::Node,
                    name: name.clone(),
                    field: None,
                },
            )]),
        }
    }
}
