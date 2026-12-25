//! Tests the terminal publication a receipted execution owes: outputs, update and projection.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::bucket_read::GetBucketError;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::effect::ComputeAnswer;
use aruna_core::compute::{AttemptRef, FenceContext, ResourceEnvelope};
use aruna_core::effects::JobRecordFrame;
use aruna_core::keyspaces::JOB_RESERVATION_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::{
    ExecutionReceipt, JobFamilyRecord, LogicalJobState, PhysicalExecutionState,
};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::{JobPayload, OutputDestination, OutputSelection};
use aruna_core::structs::execution::job::local::{
    AttemptControl, AttemptIntent, JobClaim, JobError, JobRecord, JobResultPayload, OutputObject,
};
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use tempfile::TempDir;
use ulid::Ulid;

use super::{family_report, resources};
use crate::jobs::lifecycle::chain::ExecutionChainOperation;
use crate::jobs::lifecycle::reservation::{ReserveExecutionConfig, ReserveExecutionOperation};
use crate::jobs::lifecycle::updates::{PublishStateOperation, PublishTerminalOperation};
use crate::jobs::output_record::StoreOutputsOperation;
use crate::jobs::records::append::{AppendRecordConfig, AppendRecordOperation, RecordOrigin};
use crate::jobs::records::family::LoadFamilyOperation;
use crate::jobs::records::reduce::reduce_family;
use crate::jobs::store::attempt_intent::AttemptCommit;
use crate::jobs::store::mutation_error::JobMutationError;
use crate::jobs::workflow::credential::RunIdentity;
use crate::jobs::workflow::fixtures::{child, compute};
use crate::jobs::workflow::outputs::{CaptureOutputsOperation, CaptureScope};
use crate::tests::records::{Family, REALM, context, user_auth};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::scan::iter_prefix_page;

const TOKEN: Ulid = Ulid(0x7E12);

/// The local physical row a target mints for an admitted launch. It is never
/// the logical job id the family records are keyed by.
pub(super) fn physical() -> JobId {
    JobId::from_bytes([31u8; 16])
}

/// One node of the family with a live net handle, so it can sign the records
/// only that node may publish.
pub(super) async fn node_context(
    family: &Family,
    key: &iroh::SecretKey,
) -> (TempDir, DriverContext) {
    let (dir, ctx) = context(&family.config, family.holder.public()).await;
    let net_handle = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("loopback address"),
            secret_key: Some(key.clone()),
            realm_id: REALM,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        ctx.storage_handle.clone(),
    )
    .await
    .expect("net handle starts");
    (
        dir,
        DriverContext {
            net_handle: Some(net_handle),
            ..ctx
        },
    )
}

/// Stores every family record the receipt chains to, exactly as replication
/// delivers them to the target before it admits the launch.
pub(super) async fn seed_family(ctx: &DriverContext, family: &Family) -> ExecutionReceipt {
    let spec = family.spec();
    let launch = family.launch(&spec, family.holder.public(), 0);
    for record in [
        JobFamilyRecord::Spec(Box::new(spec.clone())),
        JobFamilyRecord::Claim(family.claim(&spec)),
        JobFamilyRecord::Budget(family.budget(&spec, family.holder.public())),
        JobFamilyRecord::Launch(Box::new(launch.clone())),
    ] {
        let frame =
            JobRecordFrame::new(family.sign(&family.holder, record)).expect("bounded record");
        drive(
            AppendRecordOperation::new(AppendRecordConfig {
                realm_id: REALM,
                local_node_id: family.target.public(),
                record: frame,
                local: None,
                origin: RecordOrigin::Peer(family.holder.public()),
                now_ms: 3_000,
            }),
            ctx,
        )
        .await
        .expect("append completes");
    }
    family.receipt(&launch, 1)
}

/// Commits the receipt with the reservation that binds the local physical row
/// to the logical job the family knows.
pub(super) async fn reserve_execution(
    ctx: &DriverContext,
    family: &Family,
    receipt: &ExecutionReceipt,
) -> JobRecord {
    let spec = family.spec();
    let launch = family.launch(&spec, family.holder.public(), 0);
    let frame = JobRecordFrame::new(family.sign(
        &family.target,
        JobFamilyRecord::Receipt(Box::new(receipt.clone())),
    ))
    .expect("bounded receipt");
    let mut record = JobRecord::new(
        physical(),
        JobPayload::Execution(spec.payload.clone()),
        spec.created_by,
        family.target.public(),
        4_000,
        4_000,
        None,
    );
    record.state = JobState::Running;
    record.claim = Some(JobClaim {
        holder_node_id: family.target.public(),
        claim_token: TOKEN,
        lease_expires_ms: 100_000,
    });
    drive(
        ReserveExecutionOperation::new(ReserveExecutionConfig {
            realm_id: REALM,
            local_node_id: family.target.public(),
            envelope: ResourceEnvelope::default(),
            receipt: frame,
            launch: Box::new(launch),
            job_id: physical(),
            logical_job_id: spec.job_id,
            execution_id: receipt.execution_id,
            resources: resources(),
            subject_generation: receipt.subject_generation,
            subject_digest: receipt.subject_digest,
            config_generation: receipt.config_generation,
            config_digest: receipt.config_digest,
            record: Box::new(record.clone()),
            now_ms: 4_000,
            fence: None,
        }),
        ctx,
    )
    .await
    .expect("offer is admitted");
    record
}

/// Commits the attempt of the reserved execution, as its submit does.
async fn commit_attempt(ctx: &DriverContext, receipt: &ExecutionReceipt) -> AttemptCommit {
    let intent = AttemptIntent {
        attempt_no: 1,
        external_name: "aruna-terminal-1".to_string(),
        executor_kind: "docker".to_string(),
        pinned_image: "alpine@sha256:0".to_string(),
        attempt_epoch: 0,
        backend: "docker".to_string(),
        config_generation: 0,
        home_digest: aruna_core::compute::identity::home_digest("docker", None),
    };
    let commit = crate::jobs::store::job_calls::record_attempt_intent(
        physical(),
        TOKEN,
        intent,
        Some(receipt.execution_id),
        None,
        4_100,
    );
    drive(commit, ctx).await.expect("attempt intent commits")
}

/// Stores `outputs` under their record and publishes the success of `record` that names it.
async fn publish_success(
    ctx: &DriverContext,
    record: JobRecord,
    (attempt, control): (&JobRecord, &AttemptControl),
    outputs: Vec<OutputObject>,
) {
    let store = StoreOutputsOperation::new(
        attempt,
        control,
        &outputs,
        ctx.node_and_realm(),
        aruna_core::time::unix_timestamp_millis(),
    );
    let output_digest = drive(store, ctx).await.expect("outputs stored");
    let mut terminal = record;
    terminal.state = JobState::Succeeded;
    terminal.finished_at_ms = Some(5_000);
    terminal.result = Some(JobResultPayload::Execution {
        exit_code: Some(0),
        workspace_bucket: None,
        outputs,
        stdout: String::new(),
        stderr: String::new(),
        output_digest: Some(output_digest),
    });
    assert!(publish_terminal(ctx, &terminal).await);
}

#[tokio::test]
async fn publishes_terminal_success() {
    // The whole terminal path of one receipted execution: the local physical
    // job id must never be read as the logical alias the family is keyed by.
    let family = Family::new([21u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    let record = reserve_execution(&ctx, &family, &receipt).await;
    let commit = commit_attempt(&ctx, &receipt).await;
    let executor = family.target.public();
    let destinations = [(executor, "ws".to_string(), "out.txt".to_string())];
    let control = aruna_runner::driver::drive(
        crate::jobs::store::job_calls::reserve_output_commits(
            physical(),
            destinations.to_vec(),
            Default::default(),
            aruna_core::time::unix_timestamp_millis(),
        ),
        &ctx,
    )
    .await
    .expect("output commits reserved");
    let outputs = vec![OutputObject {
        node_id: executor,
        bucket: "ws".to_string(),
        key: "out.txt".to_string(),
        version_id: control.output_commits[0].version_id,
        execution_id: control.execution_id,
        container_path: "/out/out.txt".to_string(),
        size: 3,
        digest: None,
    }];
    publish_success(&ctx, record, (&commit.record, &control), outputs).await;

    let records = drive(LoadFamilyOperation::family(family.family()), &ctx)
        .await
        .expect("family read completes");
    assert!(records.iter().any(|envelope| matches!(
        &envelope.record,
        JobFamilyRecord::Update(update)
            if update.state == PhysicalExecutionState::Succeeded
                && update.execution_id == receipt.execution_id
    )));
    let projection = reduce_family(family.family(), &records)
        .expect("family reduces")
        .expect("family has a projection");
    assert_eq!(projection.state, LogicalJobState::Succeeded);
    assert_eq!(
        projection.canonical_execution_id,
        Some(receipt.execution_id)
    );
    assert_eq!(projection.outputs.as_slice().len(), 1);
    let (held, _) = iter_prefix_page(
        &ctx.storage_handle,
        JOB_RESERVATION_KEYSPACE,
        None,
        None,
        8,
        None,
    )
    .await
    .expect("reservation scan");
    assert!(held.is_empty());
}

/// Runs the reservation a capture asks for, as the runner does.
#[derive(Debug, PartialEq)]
struct ReserveCall(Option<IoCall>);

impl Operation for ReserveCall {
    type Output = AttemptControl;
    type Error = JobMutationError;

    fn first(&mut self) -> Result<Next<AttemptControl>, JobMutationError> {
        Ok(Next::Call(self.0.take().ok_or(IoError::Unfinished)?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<AttemptControl>, JobMutationError> {
        let reserved = result.child::<AttemptControl, JobMutationError>()??;
        Ok(Next::Done(reserved))
    }
}

// A job that left thousands of files keeps every one of them from the listing of its folder over
// the signed record to the report. Only the writes of the files are answered here.
#[tokio::test]
async fn keeps_many_results() {
    let family = Family::new([23u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    let record = reserve_execution(&ctx, &family, &receipt).await;
    let commit = commit_attempt(&ctx, &receipt).await;
    let executor = family.target.public();
    let files: Vec<String> = (0..5_000)
        .map(|index| format!("/out/sample-{index:05}/quality-report.html"))
        .collect();
    let mut spec = family.spec().payload;
    spec.file_outputs.push(OutputSelection {
        container_path: "/out/**".to_string(),
        path_prefix: Some("/out".to_string()),
        destination_node_id: Some(executor),
        destination: OutputDestination::S3 {
            bucket: "ws".to_string(),
            key: "results".to_string(),
        },
        name: None,
        description: None,
    });
    let mut capture = CaptureOutputsOperation::new(CaptureScope {
        backend: "docker".to_string(),
        fence: FenceContext {
            attempt: AttemptRef::new(physical().to_string().to_lowercase(), 1),
            attempt_epoch: commit.control.attempt_epoch,
            controller_generation: commit.control.controller_generation,
        },
        run: RunIdentity::new(&spec, &record, REALM, executor),
        spec: Arc::new(spec),
        record: Arc::new(record.clone()),
        routing: NodeRouting::default(),
        until_stop: false,
        restrictions: None,
    });
    capture.first().expect("the folder is listed");
    let listed = compute(ComputeAnswer::Outputs(Ok(files.clone())));
    capture.next(listed).expect("the bucket is read");
    let no_bucket = child(Err::<BucketInfo, _>(GetBucketError::NotFound));
    let Ok(Next::Call(reserve)) = capture.next(no_bucket) else {
        panic!("the capture reserves its versions");
    };
    let control = drive(ReserveCall(Some(reserve)), &ctx)
        .await
        .expect("the versions are reserved");
    let mut next = capture.next(child(Ok::<_, JobMutationError>(control.clone())));
    for (commit, path) in control.output_commits.iter().zip(&files) {
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
        let written = OutputObject {
            node_id: commit.node_id,
            bucket: commit.bucket.clone(),
            key: commit.key.clone(),
            version_id: commit.version_id,
            execution_id: control.execution_id,
            container_path: path.clone(),
            size: 3,
            digest: Some("0".repeat(64)),
        };
        next = capture.next(child(Ok::<_, JobError>(written)));
    }
    let Ok(Next::Done(captured)) = next else {
        panic!("the capture ends with its last file");
    };
    assert_eq!(captured.excess, None);
    assert_eq!(captured.outputs.len(), files.len());

    let outputs = captured.outputs.clone();
    publish_success(&ctx, record, (&commit.record, &control), outputs).await;
    let report = family_report(&ctx, &user_auth(), family.job_id)
        .await
        .expect("alias names a family")
        .expect("report is readable");
    assert_eq!(report.state, LogicalJobState::Succeeded);
    assert_eq!(report.outputs, captured.outputs);
    let shown = report.job.result.expect("the job has a result");
    assert_eq!(shown["outputs"].as_array().map(Vec::len), Some(files.len()));
}

#[tokio::test]
async fn bumps_dashboard_once() {
    // A new state advances the dashboard revision; a replay of it does not.
    let family = Family::new([22u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    let mut terminal = reserve_execution(&ctx, &family, &receipt).await;
    let chain = drive(ExecutionChainOperation::of_job(physical()), &ctx)
        .await
        .expect("chain read")
        .expect("chain resolves");
    let mut changes = ctx
        .net_handle
        .as_ref()
        .expect("net handle")
        .subscribe_dashboard_changes();
    let before = *changes.borrow_and_update();

    terminal.state = JobState::Cancelled;
    terminal.finished_at_ms = Some(5_000);
    assert!(publish_terminal(&ctx, &terminal).await);
    assert_eq!(*changes.borrow_and_update(), before + 1);

    let publish = PublishStateOperation::new(
        chain,
        (PhysicalExecutionState::Cancelled, None, 5_000),
        ctx.node_and_realm(),
        5_000,
    );
    assert!(aruna_runner::driver::drive(publish, &ctx).await.unwrap());
    assert_eq!(*changes.borrow_and_update(), before + 1);
}

async fn publish_terminal(
    ctx: &aruna_runner::driver::DriverContext,
    record: &aruna_core::structs::execution::job::local::JobRecord,
) -> bool {
    let publish = PublishTerminalOperation::new(
        record.clone(),
        ctx.node_and_realm(),
        aruna_core::time::unix_timestamp_millis(),
    );
    aruna_runner::driver::drive(publish, ctx)
        .await
        .unwrap_or(false)
}
