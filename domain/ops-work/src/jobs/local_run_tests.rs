//! Tests local runs on a device: owner and staging checks, pinned inputs and pauses.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::jobs::workflow::fixtures::compute;
use crate::tests::records::payload;
use aruna_core::calls::ChildOutcome;
use aruna_core::compute::ExecutorKind;
use aruna_core::compute::offer::{BackendCaps, ExecutorOffer};
use aruna_core::compute::{AttemptStatus, BackendError, FenceContext};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::StorageEffect;
use aruna_core::events::LaunchDecline;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::job_request::SubmitJobError;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, FAMILY_OUTBOX_KEYSPACE,
    FAMILY_RECORD_KEYSPACE, S3_BUCKET_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::structs::execution::job::input::{
    InputSelection, InputSource, JobPayload, OutputDestination, OutputSelection,
};
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion, BucketInfo,
    CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::node_info::NodeUrls;
use aruna_runner::driver::{DriverContext, drive};
use tokio_util::sync::CancellationToken;
use ulid::Ulid;

async fn submit_local_execution(
    ctx: &DriverContext,
    config: LocalExecutionConfig,
) -> Result<SubmitJobResult, LocalExecutionError> {
    drive(LocalRunOperation::new(config, ctx.node_and_realm()), ctx).await
}

const REALM: RealmId = RealmId([3u8; 32]);

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn owner(seed: u8) -> UserId {
    UserId::new(Ulid::from_bytes([seed; 16]), REALM)
}

fn realm_config(local: NodeId, kind: RealmNodeKind) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::default_for_realm(REALM, Vec::new());
    config.seed_default_placement();
    config.ensure_node(local, kind);
    config
}

fn run_config(local: NodeId, caller: UserId) -> LocalExecutionConfig {
    LocalExecutionConfig {
        spec: payload(),
        owner: caller,
        node_id: local,
        idempotency_key: None,
        workspace_mode: WorkspaceMode::None,
        retention_ms: 60_000,
    }
}

fn input(bucket: &str, source: Option<NodeId>, version: Option<Ulid>) -> InputSelection {
    InputSelection {
        source: InputSource::S3 {
            bucket: bucket.to_string(),
            key: "reads.fastq".to_string(),
            version_id: version.map(|version| version.to_string()),
        },
        source_node_id: source,
        dest_key: "reads.fastq".to_string(),
        mode: InputMode::Snapshot,
        container_path: Some("/inputs/reads.fastq".to_string()),
        name: None,
        description: None,
    }
}

#[test]
fn refuses_foreign_staging() {
    // A device has no S3 endpoint to mount through and names no bucket.
    let mut spec = payload();
    assert!(matches!(
        local_staging(&spec, WorkspaceMode::Existing),
        Err(LocalExecutionError::Unsupported(_))
    ));

    spec.inputs.push(input("project", None, None));
    spec.inputs[0].mode = InputMode::Mount;
    assert!(matches!(
        local_staging(&spec, WorkspaceMode::None),
        Err(LocalExecutionError::Unsupported(_))
    ));

    spec.inputs[0].mode = InputMode::Snapshot;
    assert!(local_staging(&spec, WorkspaceMode::None).is_ok());
}

fn local_run(config: LocalExecutionConfig) -> LocalRunOperation {
    LocalRunOperation::new(config, None)
}

/// A Docker backend named `default` with one slot, changed by `adjust`.
fn offer(adjust: impl FnOnce(&mut BackendCaps)) -> ExecutorOffer {
    let mut caps = BackendCaps {
        limits: ResourceEnvelope {
            max_concurrent: Some(1),
            ..ResourceEnvelope::default()
        },
        ..BackendCaps::default()
    };
    adjust(&mut caps);
    ExecutorOffer::new(("default".to_string(), "docker".to_string()), [1; 32], caps)
}

/// `run` past its drain read, answered with `offers`.
fn offered(run: &mut LocalRunOperation, offers: Vec<ExecutorOffer>) -> RunTurn {
    run.step = RunStep::Drain;
    let read = Ok(Next::Call(compute_call(ComputeEffect::Offers)));
    assert_eq!(run.next(drain(false)), read);
    run.next(compute(ComputeAnswer::Offers(offers)))
}

fn outcome<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn drain(operator_draining: bool) -> IoResult {
    outcome::<_, DrainStateError>(Ok(DrainState {
        operator_draining,
        departure: None,
        start_fenced: false,
    }))
}

fn head(version: Option<Ulid>) -> HeadObjectInput {
    HeadObjectInput {
        bucket: "project".to_string(),
        key: "reads.fastq".to_string(),
        version_id: version,
    }
}

#[test]
fn run_checks_device() {
    let (local, caller) = (node(1), owner(2));
    let device = realm_config(local, RealmNodeKind::User { owner: caller });
    let config = |result| outcome::<RealmConfigDocument, GetConfigError>(result);
    let mut run = local_run(run_config(local, caller));
    let read = IoCall::child(GetConfigOperation::new(REALM));
    assert_eq!(run.first(), Ok(Next::Call(read)));
    let drain_read = IoCall::child(DrainStateOperation::new());
    let answer = run.next(config(Ok(device.clone())));
    assert_eq!(answer, Ok(Next::Call(drain_read)));
    // A server has no owner, another caller is not the owner, no config is no answer.
    let server = realm_config(local, RealmNodeKind::Server);
    let answer = local_run(run_config(local, caller)).next(config(Ok(server)));
    assert_eq!(answer, Err(LocalExecutionError::NotADevice));
    let answer = local_run(run_config(local, owner(3))).next(config(Ok(device)));
    assert_eq!(answer, Err(LocalExecutionError::NotOwner));
    let answer =
        (local_run(run_config(local, caller))).next(config(Err(GetConfigError::DocumentNotFound)));
    let unavailable = LocalExecutionError::Unavailable("realm configuration".to_string());
    assert_eq!(answer, Err(unavailable));
}

#[test]
fn run_stops_early() {
    let mut paused = local_run(run_config(node(1), owner(2)));
    paused.step = RunStep::Drain;
    assert_eq!(paused.next(drain(true)), Err(LocalExecutionError::Paused));
    // No backend refuses with no reason; backends that all exclude the run give the first.
    let mut bare = local_run(run_config(node(1), owner(2)));
    let answer = offered(&mut bare, Vec::new());
    assert_eq!(answer, Err(LocalExecutionError::NoExecutor));
    let short = offer(|caps| caps.max_walltime_ms = Some(1));
    let mut refused = local_run(run_config(node(1), owner(2)));
    let walltime = LocalExecutionError::Refused(RejectionVerdict::WalltimeLimit);
    assert_eq!(offered(&mut refused, vec![short]), Err(walltime));
}

#[test]
fn runs_off_refused() {
    // A device whose operator turned runs off refuses its owner's run once it read the realm.
    let (local, caller) = (node(1), owner(2));
    let device = realm_config(local, RealmNodeKind::User { owner: caller });
    let disabled = BTreeSet::from([Feature::Runs]);
    let mut run = local_run(run_config(local, caller)).with_disabled(disabled);
    run.first().unwrap();
    let config = outcome::<RealmConfigDocument, GetConfigError>(Ok(device));
    let refused = LocalExecutionError::Submit(SubmitJobError::RunsOff);
    assert_eq!(run.next(config), Err(refused));
}

#[test]
fn table_outputs_refused() {
    // A run whose output lands in a table bucket of its group is refused before it takes a
    // backend, after the owner's write check of that bucket.
    let mut config = run_config(node(1), owner(2));
    config.spec.file_outputs.push(OutputSelection {
        container_path: "/out/rows.parquet".to_string(),
        path_prefix: None,
        destination_node_id: None,
        destination: OutputDestination::S3 {
            bucket: "lake".to_string(),
            key: "rows.parquet".to_string(),
        },
        name: None,
        description: None,
    });
    let group = config.spec.group_id;
    let guarded = |answer: Result<(), BucketGuardError>| {
        let mut run = local_run(config.clone());
        run.step = RunStep::Drain;
        let writer = OutputWriter::submitter(AuthContext::new(owner(2), REALM));
        let check = OutputAccessOperation::new(Some(writer), (group, node(1)), "lake");
        let checking = Ok(Next::Call(IoCall::child(check)));
        assert_eq!(run.next(drain(false)), checking);
        let guard = IoCall::child(BucketGuardOperation::new("lake"));
        let owned = outcome::<_, OutputAccessError>(Ok(bucket_info(group)));
        assert_eq!(run.next(owned), Ok(Next::Call(guard)));
        run.next(outcome(answer))
    };
    let offers = Ok(Next::Call(compute_call(ComputeEffect::Offers)));
    assert_eq!(guarded(Ok(())), offers);
    let refused = guarded(Err(BucketGuardError::TableBucket("lake".into())));
    let table = SubmitJobError::TableBucket("lake".to_string());
    assert_eq!(refused, Err(LocalExecutionError::Submit(table)));
}

fn bucket_info(group_id: Ulid) -> BucketInfo {
    BucketInfo {
        group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: owner(2),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    }
}

// The policies about an assistant tool are asked for each input of the run that it submits here,
// and a refusal ends the run. A person's own run goes on as before.
#[test]
fn tool_policies_apply() {
    use crate::jobs::output_access::OutputWriter;
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_core::structs::storage::read_grant::READ_OPERATION;
    use aruna_ops_data::s3::object::read_access::{SourceReadError, SourceReadOperation};
    let mut config = run_config(node(1), owner(2));
    config.spec.inputs = vec![input("raw", None, None)];
    let auth = AuthContext::new(owner(2), REALM);
    let started = |operation: &str| {
        let writer = OutputWriter::forwarded(auth.clone(), operation);
        let mut run = local_run(config.clone()).with_writer(writer);
        let call = run.next_input(0).unwrap();
        (run, call)
    };
    let head = Next::Call(IoCall::child(HeadObjectOperation::new(HeadObjectInput {
        bucket: "raw".to_string(),
        key: "reads.fastq".to_string(),
        version_id: None,
    })));
    assert_eq!(started("rest").1, head);
    let (mut run, call) = started("mcp:submit_job");
    let object = ("raw", "reads.fastq");
    let check = SourceReadOperation::of_object(&auth, node(1), object, READ_OPERATION)
        .for_tool(Some("mcp:submit_job".to_string()));
    assert_eq!(call, Next::Call(IoCall::child(check)));
    let refused = run.next(outcome::<GroupId, _>(Err(SourceReadError::Denied)));
    let refusal = SubmitJobError::InputDenied("s3://raw/reads.fastq".to_string());
    assert_eq!(refused, Err(LocalExecutionError::Submit(refusal)));
    let (mut run, _) = started("mcp:submit_job");
    let group = config.spec.group_id;
    assert_eq!(run.next(outcome::<_, SourceReadError>(Ok(group))), Ok(head));
}

// The owner must be allowed to write each output bucket of the device, as the transport's caller.
#[test]
fn checks_output_access() {
    use crate::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_ops_identity::auth::error::AuthorizeError;
    let mut config = run_config(node(1), owner(2));
    config.spec.file_outputs.push(OutputSelection {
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
    let group = config.spec.group_id;
    let writer = OutputWriter::submitter(AuthContext::new(owner(2), REALM));
    let checked = |answer: Result<BucketInfo, OutputAccessError>| {
        let mut run = local_run(config.clone()).with_writer(Some(writer.clone()));
        run.step = RunStep::Drain;
        let check = OutputAccessOperation::new(Some(writer.clone()), (group, node(1)), "results");
        let checking = Ok(Next::Call(IoCall::child(check)));
        assert_eq!(run.next(drain(false)), checking);
        run.next(outcome(answer))
    };
    let (bucket, source) = ("results".to_string(), AuthorizeError::PermissionDenied);
    let path = "/realm/g/group/data/node/results".to_string();
    let denied = checked(Err(OutputAccessError::Denied {
        bucket,
        path,
        source,
    }));
    let refused = SubmitJobError::OutputDenied("s3://results".to_string());
    assert_eq!(denied, Err(LocalExecutionError::Submit(refused)));
    let missing = checked(Err(OutputAccessError::NotFound("results".to_string())));
    assert!(matches!(
        missing,
        Err(LocalExecutionError::Submit(
            SubmitJobError::InvalidWorkspace(_)
        ))
    ));
    let guard = IoCall::child(BucketGuardOperation::new("results"));
    assert_eq!(checked(Ok(bucket_info(group))), Ok(Next::Call(guard)));
}

#[test]
fn run_pins_inputs() {
    let version = Ulid::from_bytes([21; 16]);
    let mut config = run_config(node(1), owner(2));
    config.spec.inputs.push(input("project", None, None));
    let mut run = local_run(config);
    run.stamp(7);
    let chosen = offer(|_| {});
    let admit = IoCall::child(BackendAdmission::new(chosen.clone()));
    assert_eq!(offered(&mut run, vec![chosen]), Ok(Next::Call(admit)));
    assert_eq!(run.config.spec.backend.as_deref(), Some("default"));
    let admission = LocalAdmission {
        backend: "default".to_string(),
        config_generation: 1,
        config_digest: [2; 32],
        home_digest: [1; 32],
        subject: None,
    };
    let admitted = outcome::<_, LocalExecutionError>(Ok(admission.clone()));
    let call = IoCall::child(HeadObjectOperation::new(head(None)));
    assert_eq!(run.next(admitted), Ok(Next::Call(call)));
    assert_eq!(
        (run.admission.clone(), run.active_cap),
        (Some(admission), Some(1))
    );
    let found = HeadObjectResult {
        resolved_version_id: Some(version),
        ..head_result()
    };
    let answer = run.next(outcome::<_, HeadObjectError>(Ok(found)));
    assert!(matches!(answer, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(run.step, RunStep::Submit);
    let InputSource::S3 { version_id, .. } = &run.config.spec.inputs[0].source else {
        panic!("the input names an object");
    };
    assert_eq!(version_id.as_deref(), Some(version.to_string().as_str()));
    let job = SubmitJobResult {
        job_id: aruna_core::structs::execution::job::identity::JobId::from_bytes([1; 16]),
        created: true,
    };
    let answer = run.next(outcome::<_, SubmitJobError>(Ok(job.clone())));
    assert_eq!(answer, Ok(Next::Done(job)));
}

fn head_result() -> HeadObjectResult {
    HeadObjectResult {
        location: None,
        metadata: Default::default(),
        source_metadata: None,
        last_refresh: None,
        version_created_at: None,
        version_id: None,
        resolved_version_id: None,
        checksum_type: aruna_core::structs::storage::multipart::MultipartChecksumType::FullObject,
        composite_hashes: Default::default(),
        part_count: None,
        source_policies: Vec::new(),
        source_binding: None,
    }
}

#[test]
fn refuses_missing_input() {
    let mut config = run_config(node(1), owner(2));
    config.spec.inputs.push(input("project", None, None));
    let mut run = local_run(config);
    run.next_input(0).unwrap();
    let answer = run.next(outcome::<HeadObjectResult, _>(Err(
        HeadObjectError::NoSuchKey,
    )));
    assert!(matches!(
        answer,
        Err(LocalExecutionError::InputNotLocal { bucket, .. }) if bucket == "project"
    ));
}

#[test]
fn refuses_floating_copy() {
    // A realm input is copied by exact version or not at all.
    let mut config = run_config(node(1), owner(2));
    config
        .spec
        .inputs
        .push(input("project", Some(node(4)), None));
    let answer = local_run(config).next_input(0);
    assert!(matches!(
        answer,
        Err(LocalExecutionError::InputRefused { reason, .. }) if reason.contains("exact version")
    ));
}

#[test]
fn counts_local_runs() {
    let mut runs = LocalRunsOperation::new(owner(2));
    assert!(matches!(runs.first(), Ok(Next::Call(IoCall::Child(_)))));
    let page = outcome::<(Vec<JobRecord>, Option<Vec<u8>>), ListJobsError>(Ok((Vec::new(), None)));
    let read = IoCall::child(DrainStateOperation::new());
    assert_eq!(runs.next(page), Ok(Next::Call(read)));
    let expected = LocalRuns {
        running: 0,
        queued: 0,
        paused: true,
    };
    assert_eq!(runs.next(drain(true)), Ok(Next::Done(expected)));
}

// A running job older than a full page of waiting ones is still counted; finished ones are not.
#[tokio::test]
async fn counts_behind_queue() {
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::execution::job::rows::job_insert_entries;

    let ctx = test_ctx();
    let (local, caller) = (node(1), owner(2));
    let seed_job = |index: u16, created_at_ms: u64, state: JobState| {
        let mut bytes = [1u8; 16];
        bytes[14..16].copy_from_slice(&index.to_be_bytes());
        let mut record = JobRecord::new(
            JobId::from_bytes(bytes),
            JobPayload::Execution(payload()),
            caller,
            local,
            created_at_ms,
            created_at_ms,
            None,
        );
        record.state = state;
        record
    };
    let mut jobs = vec![
        seed_job(1, 1, JobState::Running),
        seed_job(2, 2, JobState::Succeeded),
    ];
    let queued = MAX_RUN_SCAN + 2;
    for offset in 0..queued {
        jobs.push(seed_job(
            (offset + 3) as u16,
            (offset + 10) as u64,
            JobState::Queued,
        ));
    }
    for record in &jobs {
        for (key_space, key, value) in job_insert_entries(record).unwrap() {
            let event = ctx
                .storage_handle
                .send_storage_effect(StorageEffect::Write {
                    key_space,
                    key,
                    value,
                    txn_id: None,
                })
                .await;
            assert!(matches!(
                event,
                Event::Storage(StorageEvent::WriteResult { .. })
            ));
        }
    }

    let runs = drive(LocalRunsOperation::new(caller), &ctx).await.unwrap();
    assert_eq!(
        runs,
        LocalRuns {
            running: 1,
            queued: queued as u32,
            paused: false,
        }
    );
}

#[test]
fn pause_explains_status() {
    let runs = |paused| LocalRuns {
        running: 1,
        queued: 2,
        paused,
    };
    let healthy = || BackendState {
        kind: Some("local".to_string()),
        limits: ResourceEnvelope::default(),
        failure: None,
    };
    let status = status_of(healthy(), runs(true));
    assert!(status.enabled && status.healthy && status.paused);
    assert_eq!(
        status.message,
        Some(LocalExecutionError::Paused.to_string())
    );
    let failing = BackendState {
        failure: Some("down".to_string()),
        ..healthy()
    };
    let status = status_of(failing, runs(false));
    assert!(!status.healthy);
    assert_eq!(status.message.as_deref(), Some("down"));
}

fn test_ctx() -> DriverContext {
    aruna_runner::testing::memory_context()
}

async fn write_config(ctx: &DriverContext, config: &RealmConfigDocument, local: NodeId) {
    let actor = Actor {
        node_id: local,
        user_id: UserId::nil(REALM),
        realm_id: REALM,
    };
    let target = DocumentTarget::RealmConfig { realm_id: REALM };
    let event = ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: target.storage_keyspace(),
            key: target.storage_key(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

#[tokio::test]
async fn refuses_server_node() {
    // Only a device has an owner to run local jobs for.
    let ctx = test_ctx();
    let local = node(1);
    write_config(&ctx, &realm_config(local, RealmNodeKind::Server), local).await;

    let error = submit_local_execution(&ctx, run_config(local, owner(2)))
        .await
        .expect_err("a server node runs no local job");

    assert!(matches!(error, LocalExecutionError::NotADevice));
}

#[tokio::test]
async fn refuses_foreign_caller() {
    let ctx = test_ctx();
    let local = node(1);
    let config = realm_config(local, RealmNodeKind::User { owner: owner(2) });
    write_config(&ctx, &config, local).await;

    let error = submit_local_execution(&ctx, run_config(local, owner(3)))
        .await
        .expect_err("only the enrolled owner runs jobs here");

    assert!(matches!(error, LocalExecutionError::NotOwner));
}

#[tokio::test]
async fn refuses_while_paused() {
    // Pause stops local compute like it stops serving and syncing.
    let ctx = test_ctx();
    let local = node(1);
    let config = realm_config(local, RealmNodeKind::User { owner: owner(2) });
    write_config(&ctx, &config, local).await;
    aruna_runner::driver::drive(
        crate::node::info::flows::OperatorDrainOperation::new(
            REALM,
            local,
            true,
            aruna_runner::driver::node_facts(&ctx),
        ),
        &ctx,
    )
    .await
    .unwrap();

    let error = submit_local_execution(&ctx, run_config(local, owner(2)))
        .await
        .expect_err("a paused plane accepts nothing");

    assert!(matches!(error, LocalExecutionError::Paused));
}

struct StubBackend;

#[async_trait::async_trait]
impl aruna_compute::executor::ExecutorBackend for StubBackend {
    fn kind(&self) -> ExecutorKind {
        ExecutorKind::Docker
    }
    fn capabilities(&self) -> aruna_core::compute::offer::BackendCaps {
        aruna_core::compute::offer::BackendCaps {
            file_staging: true,
            local_site: true,
            limits: ResourceEnvelope {
                max_concurrent: Some(1),
                ..ResourceEnvelope::default()
            },
            ..Default::default()
        }
    }
    fn run_identity(&self) -> aruna_core::compute::UserSpec {
        aruna_core::compute::NOBODY
    }
    async fn health(&self) -> Result<(), BackendError> {
        Ok(())
    }
    async fn resolve_image(
        &self,
        image: &str,
        _cancel: &CancellationToken,
    ) -> Result<String, BackendError> {
        Ok(image.to_string())
    }
    async fn fence(&self, _context: &FenceContext) -> Result<(), BackendError> {
        unimplemented!()
    }
    async fn submit(
        &self,
        _context: &FenceContext,
        _spec: &aruna_core::compute::TaskSpec,
        _cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        unimplemented!()
    }
    async fn status(&self, _context: &FenceContext) -> Result<AttemptStatus, BackendError> {
        unimplemented!()
    }
    async fn cancel(
        &self,
        _context: &FenceContext,
    ) -> Result<aruna_core::compute::CancelEvidence, BackendError> {
        unimplemented!()
    }
    async fn fetch_logs(
        &self,
        _context: &FenceContext,
        _limits: &aruna_core::compute::LogLimits,
    ) -> Result<aruna_core::compute::LogTails, BackendError> {
        unimplemented!()
    }
    async fn fetch_output(
        &self,
        _context: &FenceContext,
        _path: &str,
    ) -> Result<aruna_core::compute::TaskOutput, BackendError> {
        unimplemented!()
    }
    async fn reconcile(&self, _context: &FenceContext) -> aruna_core::compute::ReconcileEvidence {
        unimplemented!()
    }
    async fn cleanup(&self, _context: &FenceContext) -> Result<(), BackendError> {
        unimplemented!()
    }
}

fn device_ctx() -> DriverContext {
    DriverContext {
        compute_handle: Some(std::sync::Arc::new(
            aruna_compute::registry::ExecutorRegistry::new()
                .with_backend("docker", std::sync::Arc::new(StubBackend)),
        )),
        ..test_ctx()
    }
}

async fn rows(ctx: &DriverContext, key_space: &'static str) -> usize {
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space,
            prefix: None,
            start: None,
            limit: 16,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values.len(),
        other => panic!("unexpected iter result: {other:?}"),
    }
}

#[tokio::test]
async fn keeps_runs_local() {
    // The device owns the job and tells nobody: no outbox row, no family
    // record, and a second run is refused by the owner's own ceiling.
    let ctx = device_ctx();
    let local = node(1);
    let caller = owner(2);
    let config = realm_config(local, RealmNodeKind::User { owner: caller });
    write_config(&ctx, &config, local).await;

    let accepted = submit_local_execution(&ctx, run_config(local, caller))
        .await
        .expect("the owner's run is accepted");

    assert!(accepted.created);
    let (records, _) = drive(ListJobsOperation::new(caller, None, 8, |_| true), &ctx)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].owner_node_id, local);
    assert_eq!(records[0].created_by, caller);
    assert_eq!(rows(&ctx, SYNC_OUTBOX_KEYSPACE).await, 0);
    assert_eq!(rows(&ctx, FAMILY_RECORD_KEYSPACE).await, 0);
    assert_eq!(rows(&ctx, FAMILY_OUTBOX_KEYSPACE).await, 0);

    let error = submit_local_execution(&ctx, run_config(local, caller))
        .await
        .expect_err("the second run exceeds the device ceiling");
    assert!(matches!(
        error,
        LocalExecutionError::Submit(SubmitJobError::ActiveJobLimit { limit }) if limit == 1
    ));
}

#[tokio::test]
async fn refuses_device_launch() {
    // The realm's own launch path declines a device whatever it advertises,
    // so local compute never becomes a dispatch target.
    use crate::tests::records::Family;
    let ctx = test_ctx();
    let local = node(1);
    let config = realm_config(local, RealmNodeKind::User { owner: owner(2) });
    write_config(&ctx, &config, local).await;
    let seed = crate::node::info::flows::SeedInfoOperation::new(
        REALM,
        local,
        NodeUrls {
            api: None,
            s3: None,
        },
        aruna_runner::driver::node_facts(&ctx),
        false,
    );
    drive(seed, &ctx).await.unwrap();

    let family = Family::new([8u8; 32]);
    let spec = family.spec();
    let intent = family.launch(&spec, local, 0);
    let declined = crate::tests::records::local_capability(&ctx, &config, local, &intent, &spec)
        .await
        .expect_err("a device is never a launch target");

    assert!(matches!(declined, LaunchDecline::Unauthorized));
}

#[tokio::test]
async fn pins_output_destination() {
    // A declared output with no endpoint fails capture mid-run, so the
    // device names itself as the writer before the job exists.
    let ctx = device_ctx();
    let local = node(1);
    let group = payload().group_id;
    let scope = (REALM, group, local);
    let caller = aruna_runner::testing::seed_access(&ctx, scope, "none/**")
        .await
        .user_id;
    aruna_runner::testing::seed_bucket(&ctx, "results", group, caller, Vec::new()).await;
    let config = realm_config(local, RealmNodeKind::User { owner: caller });
    write_config(&ctx, &config, local).await;
    let mut run = run_config(local, caller);
    run.spec.file_outputs.push(OutputSelection {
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

    submit_local_execution(&ctx, run)
        .await
        .expect("the owner's run is accepted");

    let (records, _) = drive(ListJobsOperation::new(caller, None, 8, |_| true), &ctx)
        .await
        .unwrap();
    let JobPayload::Execution(spec) = &records[0].payload else {
        panic!("expected an execution payload");
    };
    assert_eq!(spec.file_outputs[0].destination_node_id, Some(local));
}

// A bucket of another group, a table bucket among them, answers exactly as a missing one; the
// owner's own table bucket is still refused as a table bucket.
#[tokio::test]
async fn hides_foreign_buckets() {
    let (group, other) = (payload().group_id, Ulid::from_bytes([9u8; 16]));
    let missing = lake_answer(None).await;
    let text = "s3://lake: output bucket not found".to_string();
    let hidden = LocalExecutionError::Submit(SubmitJobError::InvalidWorkspace(text));
    assert_eq!(missing, Err(hidden));
    assert_eq!(lake_answer(Some((other, false))).await, missing);
    assert_eq!(lake_answer(Some((other, true))).await, missing);
    let table = LocalExecutionError::Submit(SubmitJobError::TableBucket("lake".to_string()));
    assert_eq!(lake_answer(Some((group, true))).await, Err(table));
}

/// The answer to the owner's run that writes bucket `lake`. `recorded` names the bucket's group
/// and whether it is a table bucket; `None` leaves the bucket absent.
async fn lake_answer(
    recorded: Option<(Ulid, bool)>,
) -> Result<SubmitJobResult, LocalExecutionError> {
    use aruna_core::keyspaces::TABLE_BUCKET_KEYSPACE;
    use aruna_core::structs::storage::table_bucket::{TableBucket, bucket_key};
    use aruna_runner::testing::{seed_access, seed_bucket, write_value};

    let ctx = test_ctx();
    let local = node(1);
    let scope = (REALM, payload().group_id, local);
    let caller = seed_access(&ctx, scope, "none/**").await.user_id;
    if let Some((group, table)) = recorded {
        seed_bucket(&ctx, "lake", group, caller, Vec::new()).await;
        if table {
            let row = TableBucket {
                incarnation: 1,
                created_at_ms: 1,
                created_by: caller,
            };
            let (key, value) = (bucket_key("lake"), row.to_bytes().unwrap());
            write_value(&ctx.storage_handle, TABLE_BUCKET_KEYSPACE, key, value).await;
        }
    }
    let config = realm_config(local, RealmNodeKind::User { owner: caller });
    write_config(&ctx, &config, local).await;
    let mut run = run_config(local, caller);
    run.spec.file_outputs.push(OutputSelection {
        container_path: "/out/rows.parquet".to_string(),
        path_prefix: None,
        destination_node_id: None,
        destination: OutputDestination::S3 {
            bucket: "lake".to_string(),
            key: "rows.parquet".to_string(),
        },
        name: None,
        description: None,
    });
    submit_local_execution(&ctx, run).await
}

/// One readable local object, seeded straight into the keyspaces a head read
/// walks: bucket, current version pointer, version, and blob location.
async fn seed_object(ctx: &DriverContext, bucket: &str, key: &str, version: Ulid) {
    let user = owner(2);
    let hash = [17u8; 32];
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: bucket.to_string(),
        backend_path: key.to_string(),
        ulid: version,
        format: StoredFormat::default(),
        created_by: user,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 4,
        hashes: std::collections::HashMap::new(),
    };
    let info = BucketInfo {
        group_id: Ulid::from_bytes([6u8; 16]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: user,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    for (key_space, row_key, value) in [
        (
            S3_BUCKET_KEYSPACE,
            bucket.as_bytes().to_vec(),
            info.to_bytes().unwrap(),
        ),
        (
            BLOB_HEAD_KEYSPACE,
            BlobHeadKey::new(bucket, key).to_bytes().unwrap(),
            CurrentVersionPointer::new(version).to_bytes().unwrap(),
        ),
        (
            BLOB_VERSIONS_KEYSPACE,
            VersionKey::new(bucket, key, version).to_bytes().unwrap(),
            BlobVersion::materialized(
                hash,
                BackendRef::node_default(),
                EncodingClass::Raw,
                std::time::SystemTime::UNIX_EPOCH,
                user,
                None,
            )
            .to_bytes()
            .unwrap(),
        ),
        (
            BLOB_LOCATIONS_KEYSPACE,
            BlobLocationKey::new(hash, EncodingClass::Raw, BackendRef::node_default()).to_bytes(),
            location.to_bytes().unwrap(),
        ),
    ] {
        let _ = ctx
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: row_key.into(),
                value: value.into(),
                txn_id: None,
            })
            .await;
    }
}

#[tokio::test]
async fn runs_without_bucket() {
    // A device run owns no bucket, and an input the request left open is
    // pinned to the version it resolves to at accept time.
    let ctx = device_ctx();
    let local = node(1);
    let caller = owner(2);
    write_config(
        &ctx,
        &realm_config(local, RealmNodeKind::User { owner: caller }),
        local,
    )
    .await;
    let version = Ulid::from_bytes([21u8; 16]);
    seed_object(&ctx, "project", "reads.fastq", version).await;
    let mut run = run_config(local, caller);
    run.spec.inputs.push(input("project", None, None));

    submit_local_execution(&ctx, run)
        .await
        .expect("the owner's run is accepted");

    let (records, _) = drive(ListJobsOperation::new(caller, None, 8, |_| true), &ctx)
        .await
        .unwrap();
    assert_eq!(records[0].workspace_mode, WorkspaceMode::None);
    assert_eq!(records[0].workspace_bucket, None);
    let JobPayload::Execution(spec) = &records[0].payload else {
        panic!("expected an execution payload");
    };
    let InputSource::S3 { version_id, .. } = &spec.inputs[0].source else {
        panic!("the input names an object");
    };
    assert_eq!(version_id.as_deref(), Some(version.to_string().as_str()));
}

#[tokio::test]
async fn keeps_owner_session() {
    // The job keeps the owner's session for the reads of its inputs, with only its id and kind.
    use aruna_core::structs::identity::auth::SessionKind;

    let ctx = device_ctx();
    let local = node(1);
    let caller = owner(2);
    let config = realm_config(local, RealmNodeKind::User { owner: caller });
    write_config(&ctx, &config, local).await;
    let mut auth = AuthContext::new(caller, REALM);
    auth.session = Some(SessionRef {
        sid: "portal-session".to_string(),
        kind: SessionKind::Portal,
        name: Some("Owner".to_string()),
        via: Some(owner(3)),
    });
    let writer = Some(OutputWriter::submitter(auth));
    let run = LocalRunOperation::new(run_config(local, caller), ctx.node_and_realm());
    drive(run.with_writer(writer), &ctx)
        .await
        .expect("the owner's run is accepted");

    let (records, _) = drive(ListJobsOperation::new(caller, None, 8, |_| true), &ctx)
        .await
        .unwrap();
    let kept = SessionRef {
        sid: "portal-session".to_string(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    };
    assert_eq!(records[0].session, Some(kept));
}
