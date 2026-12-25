//! Tests the terminal cleanup job: credential revocation outcomes, retries and orphans.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::format::Compression;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use aruna_compute::executor::ExecutorBackend;
use aruna_compute::registry::ExecutorRegistry;
use aruna_core::compute::identity::home_digest;
use aruna_core::compute::{
    AttemptRef, AttemptStatus, CancelEvidence, ExecutorKind, FenceContext, LogLimits, LogTails,
    NOBODY, ReconcileEvidence, TaskOutput, TaskSpec, TombstoneEvidence, UserSpec,
};
use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, USER_ACCESS_KEYSPACE};
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::input::{ComputeResources, ExecutionSpec, JobPayload};
use aruna_core::structs::execution::job::local::{JobClaim, JobProgress, JobRecord, WorkspaceMode};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    BlobHeadKey, BlobVersion, BucketInfo, CurrentVersionPointer, UserAccess, VersionKey,
};
use aruna_core::user::id::UserId;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use tokio_util::sync::CancellationToken;
use ulid::Ulid;

use super::*;
use aruna_core::bucket_read::GetBucketOperation;
use aruna_core::jobs::ProgressReporter;
use aruna_ops_data::s3::access::get::GetAccessOperation;
use aruna_ops_data::s3::bucket::create::CreateBucketOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::context::JobContext;
use aruna_test_harness::jobs::insert_job;

async fn run_terminal_cleanup(
    ctx: &JobContext,
    for_job: JobId,
    intent: Option<&AttemptIntent>,
    access_key: &str,
) -> JobRunOutcome {
    let serving = ctx.driver.node_and_realm();
    let attempt = (intent.cloned(), access_key);
    let cleanup = TerminalCleanupOperation::new(for_job, ctx.claim_token, attempt, serving);
    cleanup_outcome(drive(cleanup, &ctx.driver).await)
}

struct StubBackend {
    kind: ExecutorKind,
    results: Mutex<VecDeque<Result<(), BackendError>>>,
    calls: AtomicUsize,
}

impl StubBackend {
    fn new(kind: ExecutorKind, results: Vec<Result<(), BackendError>>) -> Arc<Self> {
        Arc::new(Self {
            kind,
            results: Mutex::new(results.into()),
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait::async_trait]
impl ExecutorBackend for StubBackend {
    fn kind(&self) -> ExecutorKind {
        self.kind.clone()
    }

    fn run_identity(&self) -> UserSpec {
        NOBODY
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
        Ok(())
    }

    async fn submit(
        &self,
        _context: &FenceContext,
        _spec: &TaskSpec,
        _cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        Err(BackendError::Unavailable("unused".to_string()))
    }

    async fn status(&self, _context: &FenceContext) -> Result<AttemptStatus, BackendError> {
        Err(BackendError::Unavailable("unused".to_string()))
    }

    async fn cancel(&self, _context: &FenceContext) -> Result<CancelEvidence, BackendError> {
        Err(BackendError::Unavailable("unused".to_string()))
    }

    async fn fetch_logs(
        &self,
        _context: &FenceContext,
        _limits: &LogLimits,
    ) -> Result<LogTails, BackendError> {
        Err(BackendError::Unavailable("unused".to_string()))
    }

    async fn fetch_output(
        &self,
        _context: &FenceContext,
        _path: &str,
    ) -> Result<TaskOutput, BackendError> {
        Err(BackendError::InvalidSpec("no output".to_string()))
    }

    async fn reconcile(&self, _context: &FenceContext) -> ReconcileEvidence {
        ReconcileEvidence::Absent
    }

    async fn tombstone(
        &self,
        context: &FenceContext,
        _spec: &TombstoneSpec,
    ) -> Result<TombstoneEvidence, BackendError> {
        Ok(TombstoneEvidence {
            backend_ref: "stub-tombstone".to_string(),
            attempt_epoch: context.attempt_epoch,
        })
    }

    async fn cleanup(&self, _context: &FenceContext) -> Result<(), BackendError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.results.lock().unwrap().pop_front().unwrap_or(Ok(()))
    }
}

fn job_context(storage: StorageHandle, backends: &[Arc<StubBackend>]) -> JobContext {
    let names: Vec<String> = (backends.iter())
        .map(|backend| backend.kind.as_wire())
        .collect();
    let named: Vec<(&str, &Arc<StubBackend>)> =
        names.iter().map(String::as_str).zip(backends).collect();
    named_context(storage, &named)
}

fn named_context(storage: StorageHandle, backends: &[(&str, &Arc<StubBackend>)]) -> JobContext {
    let mut registry = ExecutorRegistry::new();
    for (name, backend) in backends {
        let backend = Arc::clone(*backend) as Arc<dyn ExecutorBackend>;
        let workspace = aruna_compute::registry::WorkspaceEndpoint::default();
        registry.register(*name, backend, workspace);
    }
    JobContext {
        driver: Arc::new(DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: Some(Arc::new(registry)),
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        }),
        job_id: JobId::from_bytes([0xCB; 16]),
        owner_node_id: iroh::SecretKey::from_bytes(&[0xCD; 32]).public(),
        claim_token: Ulid::from_bytes([0xCC; 16]),
        final_attempt: false,
        cancel: CancellationToken::new(),
        shutdown: CancellationToken::new(),
        progress: ProgressReporter::from_progress(&JobProgress::new("steps")),
        range_turns: Default::default(),
    }
}

fn intent(job_id: JobId, name: &str) -> AttemptIntent {
    let attempt = AttemptRef::new(job_id.to_string().to_lowercase(), 1);
    AttemptIntent {
        attempt_no: 1,
        external_name: attempt.external_name(),
        executor_kind: "docker".to_string(),
        pinned_image:
            "alpine@sha256:0000000000000000000000000000000000000000000000000000000000000000"
                .to_string(),
        attempt_epoch: 1,
        backend: name.to_string(),
        config_generation: 0,
        home_digest: home_digest("docker", None),
    }
}

async fn seed_attempt(
    context: &DriverContext,
    job_id: JobId,
    kind: &str,
    token: Ulid,
) -> AttemptIntent {
    let node_id = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let mut record = JobRecord::new(
        job_id,
        JobPayload::Execution(ExecutionSpec {
            group_id: Ulid::from_bytes([3; 16]),
            name: None,
            description: None,
            tags: Default::default(),
            image: "alpine:3".to_string(),
            entrypoint: None,
            command: Vec::new(),
            workdir: None,
            env: Default::default(),
            resources: ComputeResources::default(),
            executor_constraint: None,
            backend: None,
            inputs: Vec::new(),
            file_outputs: Vec::new(),
            workspace_outputs: Vec::new(),
            output_prefixes: Vec::new(),
            collision_policy: Default::default(),
            target_node_id: None,
            table_job: None,
        }),
        UserId::new(Ulid::from_bytes([2; 16]), RealmId([1; 32])),
        node_id,
        1,
        1,
        None,
    );
    record.state = JobState::Running;
    record.claim = Some(JobClaim {
        holder_node_id: node_id,
        claim_token: token,
        lease_expires_ms: 10_000,
    });
    insert_job(context, &record).await.unwrap();
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::record_attempt_intent(
            job_id,
            token,
            intent(job_id, kind),
            None,
            None,
            2,
        ),
        context,
    )
    .await
    .unwrap()
    .record
    .attempt_intent
    .unwrap()
}

async fn seed_workspace(
    ctx: &JobContext,
    job_id: JobId,
    state: JobState,
    mode: WorkspaceMode,
    bucket: &str,
    with_object: bool,
) {
    let node_id = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let group_id = Ulid::from_bytes([3; 16]);
    let user_id = UserId::new(Ulid::from_bytes([2; 16]), RealmId([1; 32]));
    let mut record = JobRecord::new(
        job_id,
        JobPayload::Execution(ExecutionSpec {
            group_id,
            name: None,
            description: None,
            tags: Default::default(),
            image: "alpine:3".to_string(),
            entrypoint: None,
            command: Vec::new(),
            workdir: None,
            env: Default::default(),
            resources: ComputeResources::default(),
            executor_constraint: None,
            backend: None,
            inputs: Vec::new(),
            file_outputs: Vec::new(),
            workspace_outputs: Vec::new(),
            output_prefixes: Vec::new(),
            collision_policy: Default::default(),
            target_node_id: None,
            table_job: None,
        }),
        user_id,
        node_id,
        1,
        1,
        None,
    );
    record.state = state;
    record.workspace_mode = mode;
    record.workspace_bucket = Some(bucket.to_string());
    insert_job(&ctx.driver, &record).await.unwrap();
    drive(
        CreateBucketOperation::new(
            bucket.to_string(),
            BucketInfo {
                group_id,
                created_at: SystemTime::now(),
                created_by: user_id,
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            },
        ),
        &ctx.driver,
    )
    .await
    .unwrap();

    if with_object {
        let key = "result.txt";
        let version_id = Ulid::from_bytes([11; 16]);
        for (key_space, key, value) in [
            (
                BLOB_HEAD_KEYSPACE,
                BlobHeadKey::new(bucket, key).to_bytes().unwrap(),
                CurrentVersionPointer::new(version_id).to_bytes().unwrap(),
            ),
            (
                BLOB_VERSIONS_KEYSPACE,
                VersionKey::new(bucket, key, version_id).to_bytes().unwrap(),
                BlobVersion::deleted(SystemTime::now(), user_id)
                    .to_bytes()
                    .unwrap(),
            ),
        ] {
            let _ = ctx
                .driver
                .storage_handle
                .send_storage_effect(StorageEffect::Write {
                    key_space,
                    key: key.into(),
                    value: value.into(),
                    txn_id: None,
                })
                .await;
        }
    }
}

async fn bucket_exists(ctx: &JobContext, bucket: &str) -> bool {
    drive(GetBucketOperation::new(bucket.to_string()), &ctx.driver)
        .await
        .is_ok()
}

async fn write_access(context: &DriverContext, access: &UserAccess) {
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: USER_ACCESS_KEYSPACE,
            key: access.access_key.as_bytes().into(),
            value: access.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
}

fn user_access(access_key: &str) -> UserAccess {
    UserAccess {
        access_key: access_key.to_string(),
        user_identity: UserId::new(Ulid::from_bytes([2; 16]), RealmId([1; 32])),
        group_id: Ulid::from_bytes([3; 16]),
        secret: aruna_core::credential_encryption::EncryptedS3Secret::empty(),
        expiry: SystemTime::now() + Duration::from_secs(60),
        path_restrictions: None,
        issued_by: [4; 32],
        revoked_at: None,
        session: None,
    }
}

#[tokio::test]
async fn revoke_failure_cleans() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let access_key = "malformed-access";
    let _ = storage
        .send_storage_effect(StorageEffect::Write {
            key_space: USER_ACCESS_KEYSPACE,
            key: access_key.as_bytes().into(),
            value: vec![0xff].into(),
            txn_id: None,
        })
        .await;
    let backend = StubBackend::new(ExecutorKind::Docker, vec![Ok(())]);
    let ctx = job_context(storage.clone(), std::slice::from_ref(&backend));
    let job_id = JobId::from_bytes([5; 16]);
    let intent = seed_attempt(&context, job_id, "docker", ctx.claim_token).await;

    let outcome = run_terminal_cleanup(&ctx, job_id, Some(&intent), access_key).await;

    // A live workspace key must not be stranded by one revoke failure.
    assert!(matches!(
        outcome,
        JobRunOutcome::Failed(JobError {
            kind: JobErrorKind::Retryable,
            ..
        })
    ));
    assert_eq!(backend.calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn missing_revoke_succeeds() {
    let storage = MemoryStorage::open();
    let ctx = job_context(storage, &[]);

    let outcome =
        run_terminal_cleanup(&ctx, JobId::from_bytes([6; 16]), None, "missing-access").await;

    assert!(matches!(
        outcome,
        JobRunOutcome::Succeeded(JobResultPayload::Cleanup)
    ));
}

#[tokio::test]
async fn orphan_cleanup_fails() {
    let storage = MemoryStorage::open();
    let ctx = job_context(storage, &[]);
    let job_id = JobId::from_bytes([10; 16]);

    let outcome =
        run_terminal_cleanup(&ctx, job_id, Some(&intent(job_id, "docker")), "missing").await;

    assert!(matches!(
        outcome,
        JobRunOutcome::Failed(JobError {
            kind: JobErrorKind::Permanent,
            ..
        })
    ));
}

#[tokio::test]
async fn revoked_revoke_stable() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let mut access = user_access("revoked-access");
    let revoked_at = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
    access.revoked_at = Some(revoked_at);
    write_access(&context, &access).await;
    let ctx = job_context(storage, &[]);

    for _ in 0..2 {
        assert!(matches!(
            run_terminal_cleanup(&ctx, JobId::from_bytes([7; 16]), None, &access.access_key,).await,
            JobRunOutcome::Succeeded(JobResultPayload::Cleanup)
        ));
    }
    let stored = drive(GetAccessOperation::new(access.access_key), &ctx.driver).await;
    assert!(matches!(
        stored,
        Err(aruna_ops_data::s3::access::get::GetAccessError::NotFound)
    ));
}

#[tokio::test]
async fn cleanup_uses_name() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let first = StubBackend::new(ExecutorKind::Docker, vec![Ok(())]);
    let second = StubBackend::new(ExecutorKind::Docker, vec![Ok(())]);
    let ctx = named_context(storage.clone(), &[("docker", &first), ("lab", &second)]);
    let job_id = JobId::from_bytes([8; 16]);
    let intent = seed_attempt(&context, job_id, "lab", ctx.claim_token).await;

    let outcome = run_terminal_cleanup(&ctx, job_id, Some(&intent), "missing-access").await;

    assert!(matches!(
        outcome,
        JobRunOutcome::Succeeded(JobResultPayload::Cleanup)
    ));
    assert_eq!(first.calls.load(Ordering::Relaxed), 0);
    assert_eq!(second.calls.load(Ordering::Relaxed), 1);

    // A backend that moved to another home, or one that is gone, is retried later.
    let moved = JobId::from_bytes([11; 16]);
    let mut intent = seed_attempt(&context, moved, "lab", ctx.claim_token).await;
    intent.home_digest = [9u8; 32];
    let outcome = run_terminal_cleanup(&ctx, moved, Some(&intent), "missing-access").await;
    assert!(matches!(
        outcome,
        JobRunOutcome::Failed(JobError {
            kind: JobErrorKind::Retryable,
            ..
        })
    ));
    assert_eq!(second.calls.load(Ordering::Relaxed), 1);
    let gone = JobId::from_bytes([10; 16]);
    let intent = seed_attempt(&context, gone, "gone", ctx.claim_token).await;
    let outcome = run_terminal_cleanup(&ctx, gone, Some(&intent), "missing-access").await;
    assert!(matches!(
        outcome,
        JobRunOutcome::Failed(JobError {
            kind: JobErrorKind::Retryable,
            ..
        })
    ));
    assert_eq!(first.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn cleanup_retry_succeeds() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let backend = StubBackend::new(
        ExecutorKind::Docker,
        vec![Err(BackendError::Unavailable("down".to_string())), Ok(())],
    );
    let ctx = job_context(storage.clone(), std::slice::from_ref(&backend));
    let job_id = JobId::from_bytes([9; 16]);
    let intent = seed_attempt(&context, job_id, "docker", ctx.claim_token).await;

    assert!(matches!(
        run_terminal_cleanup(&ctx, job_id, Some(&intent), "missing-access").await,
        JobRunOutcome::Failed(JobError {
            kind: JobErrorKind::Retryable,
            ..
        })
    ));
    assert!(matches!(
        run_terminal_cleanup(&ctx, job_id, Some(&intent), "missing-access").await,
        JobRunOutcome::Succeeded(JobResultPayload::Cleanup)
    ));
    assert_eq!(backend.calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn existing_never_deletes() {
    // The bucket a run works inside is the caller's; cleanup never drops it.
    let storage = MemoryStorage::open();
    let ctx = job_context(storage, &[]);
    let job_id = JobId::from_bytes([14; 16]);
    let bucket = "existing-workspace";
    seed_workspace(
        &ctx,
        job_id,
        JobState::Succeeded,
        WorkspaceMode::Existing,
        bucket,
        false,
    )
    .await;

    let outcome = run_terminal_cleanup(&ctx, job_id, None, "missing-access").await;

    assert!(matches!(
        outcome,
        JobRunOutcome::Succeeded(JobResultPayload::Cleanup)
    ));
    assert!(bucket_exists(&ctx, bucket).await);
}
