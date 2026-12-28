//! Tests how many coordinator attempts a workflow run gets before it ends without a result.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aruna_clock::{testing::poll_until, unix_timestamp_millis};
use aruna_compute::registry::ExecutorRegistry;
use aruna_core::effects::StorageEffect;
use aruna_core::events::Event;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, NODE_SUBJECT_KEYSPACE, REALM_CONFIG_KEYSPACE, WORKFLOW_KEYSPACE,
    WORKFLOW_RUN_KEYSPACE, WORKFLOW_SOURCE_KEYSPACE, WORKFLOW_VERSION_KEYSPACE,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::execution::workflow::{
    StoredFile, StoredWorkflowLanguage, WorkflowFiles, WorkflowInspection, WorkflowRecord,
    WorkflowVersionRecord, WorkflowVisibility, version_key, workflow_key,
};
use aruna_core::structs::execution::workflow_run::{
    CacheScope, RunOutput, RunState, WorkflowRunRecord, WorkflowRunSpec, run_key,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::FIRST_GRANTABLE_HANDLE;
use aruna_core::structured_id::{BucketId, PlacementHandle};
use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect, WorkflowHost};
use aruna_ops_data::testing::fresh_job_id;
use aruna_ops_work::jobs::JOB_MAX_ATTEMPTS;
use aruna_ops_work::jobs::store::job_calls::ClaimOutcome;
use aruna_runner::driver::DriverContext;
use aruna_runner::jobs::executor::RangeTurns;
use aruna_runner::jobs::runtime::{Admission, JobsRuntime};
use aruna_runner::testing::{
    read_value, scan_prefix, seed_access, seed_bucket, task_context, with_blob, write_value,
};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::jobs::{claim_job, insert_job};
use aruna_workflow_contract::host::{HostRpcRequest, HostRpcResult};
use aruna_workflow_contract::message::{
    CoordinatorToHost, HostToCoordinator, LiveWorkflowEvent, RunFinishedPayload, TaskChange,
    TaskState,
};
use aruna_workflow_contract::{ContractError, DATA_CHUNK_BYTES, MAX_UPLOAD_BYTES};
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc};
use tokio_util::sync::CancellationToken;
use ulid::Ulid;

use crate::tasks::runner::{run_job, spawn_job};
use crate::tasks::workflow_fixtures::node_id;

const RUN: Ulid = Ulid::from_bytes([10; 16]);
const WORKFLOW: Ulid = Ulid::from_bytes([9; 16]);
/// Only ends a hung session; never a performance assertion.
const HANG_LIMIT: Duration = Duration::from_secs(60);

/// A coordinator that sends its one frame and then breaks off, as at the end of its walltime.
#[derive(Default)]
struct BrokenHost {
    frame: Mutex<Option<CoordinatorToHost>>,
}

#[async_trait::async_trait]
impl WorkflowHost for BrokenHost {
    async fn serve(&self, effect: WorkflowEffect) -> WorkflowAnswer {
        match effect {
            WorkflowEffect::Open { .. } => WorkflowAnswer::Opened(Ok(())),
            WorkflowEffect::Send { .. } => WorkflowAnswer::Sent(Ok(())),
            WorkflowEffect::Receive { .. } => {
                WorkflowAnswer::Received(Ok(self.frame.lock().unwrap().take()))
            }
            WorkflowEffect::Close { .. } => WorkflowAnswer::Closed(Ok(())),
            other => other.unavailable(),
        }
    }
}

struct LongRun {
    context: Arc<DriverContext>,
    host: Arc<BrokenHost>,
    job_id: JobId,
}

impl LongRun {
    async fn new() -> Self {
        let host = Arc::new(BrokenHost::default());
        let mut context = (*task_context(MemoryStorage::open())).clone();
        let registry = ExecutorRegistry::new().with_workflow(host.clone());
        context.compute_handle = Some(Arc::new(registry));
        let context = Arc::new(context);
        let (realm_id, group_id) = (RealmId([7; 32]), Ulid::from_bytes([8; 16]));
        let owner = seed_access(&context, (realm_id, group_id, node_id(7)), "/denied").await;
        let created_by = owner.user_id;
        let actor = Actor {
            node_id: node_id(7),
            user_id: created_by,
            realm_id,
        };
        let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        config.ensure_node(node_id(7), RealmNodeKind::Server);
        config.seed_default_placement();
        let workflow = WorkflowRecord {
            workflow_id: WORKFLOW,
            group_id,
            name: "long".into(),
            description: None,
            language: StoredWorkflowLanguage::Cwl,
            visibility: WorkflowVisibility::Group,
            version_count: 1,
            edam_formats: Vec::new(),
            created_by,
            created_at_ms: 1,
            updated_at_ms: 1,
            automation_id: None,
        };
        let version = WorkflowVersionRecord {
            workflow_id: WORKFLOW,
            version: 1,
            language: StoredWorkflowLanguage::Cwl,
            entrypoint: "main.cwl".into(),
            files: vec!["main.cwl".into()],
            commit: None,
            digest: "d".into(),
            created_by,
            created_at_ms: 1,
            message: None,
            uwe_yaml: None,
            images: BTreeMap::new(),
            inspection: WorkflowInspection::default(),
        };
        let files = WorkflowFiles {
            files: vec![StoredFile {
                path: "main.cwl".into(),
                content: b"cwlVersion: v1.2\nclass: CommandLineTool\nbaseCommand: echo\n".to_vec(),
                executable: false,
            }],
        };
        let handle = PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap();
        let job_id = fresh_job_id(handle, BucketId::new(0).unwrap()).unwrap();
        let run = WorkflowRunRecord {
            run_id: RUN,
            realm_id,
            group_id,
            workflow_id: WORKFLOW,
            workflow_name: "long".into(),
            version: 1,
            lineage: RUN,
            state: RunState::Queued,
            node_id: node_id(7),
            created_by,
            created_at_ms: 1,
            finished_at_ms: None,
            error: None,
            values_json: "{}".into(),
            inputs_json: None,
            output: None,
            outputs: Vec::new(),
            provenance_crate: false,
            provenance_document_id: None,
            provenance_status: None,
            last_event_seq: 0,
            local_only: false,
            origin: None,
            parent_job_id: Some(job_id),
            claim_token_digest: None,
            attempts: 0,
            steps: Vec::new(),
            resumes_run_id: None,
            repeats_run_id: None,
            cache_scope: CacheScope::Run,
            placement_site: None,
            protected: false,
            started_at_ms: None,
            secrets: BTreeMap::new(),
            path_restrictions: None,
            captured_remote: Vec::new(),
            directory_pins: Vec::new(),
            directory_roots: Vec::new(),
            used_tools: Vec::new(),
            limits: None,
            automation: None,
            applet: None,
            session: None,
            storage_rules: Vec::new(),
            task_bucket: None,
        };
        let version_row = version_key(WORKFLOW, 1).to_vec();
        for (space, key, value) in [
            (
                REALM_CONFIG_KEYSPACE,
                realm_id.as_bytes().to_vec(),
                config.to_bytes(&actor),
            ),
            (
                WORKFLOW_KEYSPACE,
                workflow_key(WORKFLOW).to_vec(),
                workflow.to_bytes(),
            ),
            (
                WORKFLOW_VERSION_KEYSPACE,
                version_row.clone(),
                version.to_bytes(),
            ),
            (WORKFLOW_SOURCE_KEYSPACE, version_row, files.to_bytes()),
            (WORKFLOW_RUN_KEYSPACE, run_key(RUN).to_vec(), run.to_bytes()),
        ] {
            write_value(&context.storage_handle, space, key, value.unwrap()).await;
        }
        let payload = JobPayload::WorkflowRun(Box::new(WorkflowRunSpec {
            run_id: RUN,
            group_id,
            created_by,
            realm_id,
        }));
        let job = JobRecord::new(job_id, payload, created_by, node_id(7), 1, 1, None);
        insert_job(&context, &job).await.unwrap();
        Self {
            context,
            host,
            job_id,
        }
    }

    /// Runs one attempt whose coordinator reports task `task_id` as finished and breaks off;
    /// the node answers one that an earlier attempt finished from its cache.
    async fn attempt(&self, task_id: u64, cached: bool) -> RunState {
        let event = LiveWorkflowEvent::TaskChanged(TaskChange {
            task_id,
            name: format!("echo-{task_id}-1"),
            step: "echo".into(),
            state: TaskState::Finished,
            attempt: Some(1),
            time_ms: 2,
            started_ms: Some(1),
            ended_ms: Some(2),
            cached,
            exit_code: Some(0),
            error: None,
        });
        *self.host.frame.lock().unwrap() = Some(CoordinatorToHost::LiveEvent { seq: 1, event });
        let claim = claim_job(
            &self.context,
            self.job_id,
            node_id(7),
            unix_timestamp_millis(),
        );
        let ClaimOutcome::Claimed(record) = claim.await.unwrap() else {
            panic!("the job waits for its next attempt");
        };
        let token = record.claim.as_ref().unwrap().claim_token;
        run_job(
            self.context.clone(),
            record,
            token,
            (CancellationToken::new(), None),
            (CancellationToken::new(), RangeTurns::default()),
            None,
        )
        .await;
        let key = run_key(RUN).to_vec();
        let row = read_value(&self.context.storage_handle, WORKFLOW_RUN_KEYSPACE, key).await;
        WorkflowRunRecord::from_bytes(&row.unwrap()).unwrap().state
    }
}

// An attempt that finished a task no earlier one did starts a new count, so a long run goes on.
// One that only reports the same task again does not, and the last such attempt ends the run.
#[tokio::test]
async fn progress_renews_attempts() {
    let run = LongRun::new().await;
    let tasks = u64::from(JOB_MAX_ATTEMPTS) + 1;
    for task in 1..=tasks {
        assert_eq!(
            run.attempt(task, false).await,
            RunState::Queued,
            "task {task}"
        );
    }
    for attempt in 2..JOB_MAX_ATTEMPTS {
        let state = run.attempt(tasks, true).await;
        assert_eq!(state, RunState::Queued, "attempt {attempt}");
    }
    assert_eq!(run.attempt(tasks, true).await, RunState::Unknown);
}

struct DuplexHost {
    inbound: AsyncMutex<mpsc::Receiver<CoordinatorToHost>>,
    outbound: mpsc::Sender<HostToCoordinator>,
}

impl DuplexHost {
    async fn send(&self, message: HostToCoordinator) {
        let _ = self.outbound.send(message).await;
    }
}

#[async_trait::async_trait]
impl WorkflowHost for DuplexHost {
    async fn serve(&self, effect: WorkflowEffect) -> WorkflowAnswer {
        match effect {
            WorkflowEffect::Open { .. } => WorkflowAnswer::Opened(Ok(())),
            WorkflowEffect::Send { message, .. } => {
                self.send(message).await;
                WorkflowAnswer::Sent(Ok(()))
            }
            WorkflowEffect::Receive { .. } => {
                let frame = self.inbound.lock().await.recv().await;
                WorkflowAnswer::Received(Ok(frame))
            }
            WorkflowEffect::Close { .. } => {
                self.send(HostToCoordinator::Shutdown).await;
                WorkflowAnswer::Closed(Ok(()))
            }
            WorkflowEffect::WakeRun { .. } => WorkflowAnswer::RunWoken,
            other => other.unavailable(),
        }
    }
}

async fn next_rpc(rx: &mut mpsc::Receiver<HostToCoordinator>) -> (u64, HostRpcResult) {
    while let Some(msg) = rx.recv().await {
        if let HostToCoordinator::RpcResponse { call_id, result } = msg {
            return (call_id, result);
        }
    }
    panic!("host closed before answering rpc");
}

struct UploadSession {
    _dir: tempfile::TempDir,
    to_host: mpsc::Sender<CoordinatorToHost>,
    from_host: mpsc::Receiver<HostToCoordinator>,
    cancel: CancellationToken,
    driver: tokio::task::JoinHandle<()>,
}

async fn upload_session(quota: Option<u64>) -> UploadSession {
    upload_session_on(MemoryStorage::open(), quota).await
}

async fn upload_session_on(storage: StorageHandle, quota: Option<u64>) -> UploadSession {
    let run = claimed_run(storage, quota).await;
    let cancel = CancellationToken::new();
    let token = run.job.claim.as_ref().unwrap().claim_token;
    let driver = tokio::spawn(run_job(
        run.context,
        run.job,
        token,
        (cancel.clone(), None),
        (CancellationToken::new(), RangeTurns::default()),
        None,
    ));
    UploadSession {
        _dir: run.dir,
        to_host: run.to_host,
        from_host: run.from_host,
        cancel,
        driver,
    }
}

/// A stored run with its claimed job, and the channel to the coordinator it will get.
struct ClaimedRun {
    dir: tempfile::TempDir,
    context: Arc<DriverContext>,
    job: JobRecord,
    to_host: mpsc::Sender<CoordinatorToHost>,
    from_host: mpsc::Receiver<HostToCoordinator>,
}

async fn claimed_run(storage: StorageHandle, quota: Option<u64>) -> ClaimedRun {
    let dir = tempfile::tempdir().unwrap();
    let (to_host, inbound) = mpsc::channel(8);
    let (outbound, from_host) = mpsc::channel(64);
    let host = Arc::new(DuplexHost {
        inbound: AsyncMutex::new(inbound),
        outbound,
    });
    let base = task_context(storage);
    let mut context = with_blob(&base, dir.path()).await;
    context.compute_handle = Some(Arc::new(ExecutorRegistry::new().with_workflow(host)));
    let context = Arc::new(context);

    let (realm_id, group_id) = (RealmId([7; 32]), Ulid::from_bytes([8; 16]));
    let owner = seed_access(&context, (realm_id, group_id, node_id(7)), "/denied").await;
    let created_by = owner.user_id;
    let actor = Actor {
        node_id: node_id(7),
        user_id: created_by,
        realm_id,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(node_id(7), RealmNodeKind::Server);
    config.seed_default_placement();
    config.quota.default_quota_bytes = quota;
    config.quota.grace_factor_percent = 100;
    seed_bucket(&context, "results", group_id, created_by, Vec::new()).await;

    let workflow = WorkflowRecord {
        workflow_id: WORKFLOW,
        group_id,
        name: "large".into(),
        description: None,
        language: StoredWorkflowLanguage::Cwl,
        visibility: WorkflowVisibility::Group,
        version_count: 1,
        edam_formats: Vec::new(),
        created_by,
        created_at_ms: 1,
        updated_at_ms: 1,
        automation_id: None,
    };
    let version = WorkflowVersionRecord {
        workflow_id: WORKFLOW,
        version: 1,
        language: StoredWorkflowLanguage::Cwl,
        entrypoint: "main.cwl".into(),
        files: vec!["main.cwl".into()],
        commit: None,
        digest: "d".into(),
        created_by,
        created_at_ms: 1,
        message: None,
        uwe_yaml: None,
        images: BTreeMap::new(),
        inspection: WorkflowInspection::default(),
    };
    let files = WorkflowFiles {
        files: vec![StoredFile {
            path: "main.cwl".into(),
            content: b"cwlVersion: v1.2\nclass: CommandLineTool\nbaseCommand: echo\n".to_vec(),
            executable: false,
        }],
    };
    let handle = PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap();
    let job_id = fresh_job_id(handle, BucketId::new(0).unwrap()).unwrap();
    let run = WorkflowRunRecord {
        run_id: RUN,
        realm_id,
        group_id,
        workflow_id: WORKFLOW,
        workflow_name: "large".into(),
        version: 1,
        lineage: RUN,
        state: RunState::Queued,
        node_id: node_id(7),
        created_by,
        created_at_ms: 1,
        finished_at_ms: None,
        error: None,
        values_json: "{}".into(),
        inputs_json: None,
        output: Some(RunOutput {
            bucket: "results".into(),
            prefix: "out".into(),
            dataset_json: None,
            node_id: None,
        }),
        outputs: Vec::new(),
        provenance_crate: false,
        provenance_document_id: None,
        provenance_status: None,
        last_event_seq: 0,
        local_only: false,
        origin: None,
        parent_job_id: Some(job_id),
        claim_token_digest: None,
        attempts: 0,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: CacheScope::Run,
        placement_site: None,
        protected: false,
        started_at_ms: None,
        secrets: BTreeMap::new(),
        path_restrictions: None,
        captured_remote: Vec::new(),
        directory_pins: Vec::new(),
        directory_roots: Vec::new(),
        used_tools: Vec::new(),
        limits: None,
        automation: None,
        applet: None,
        session: None,
        storage_rules: Vec::new(),
        task_bucket: None,
    };
    let version_row = version_key(WORKFLOW, 1).to_vec();
    for (space, key, value) in [
        (
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            config.to_bytes(&actor),
        ),
        (
            WORKFLOW_KEYSPACE,
            workflow_key(WORKFLOW).to_vec(),
            workflow.to_bytes(),
        ),
        (
            WORKFLOW_VERSION_KEYSPACE,
            version_row.clone(),
            version.to_bytes(),
        ),
        (WORKFLOW_SOURCE_KEYSPACE, version_row, files.to_bytes()),
        (WORKFLOW_RUN_KEYSPACE, run_key(RUN).to_vec(), run.to_bytes()),
    ] {
        write_value(&context.storage_handle, space, key, value.unwrap()).await;
    }
    let payload = JobPayload::WorkflowRun(Box::new(WorkflowRunSpec {
        run_id: RUN,
        group_id,
        created_by,
        realm_id,
    }));
    let job = JobRecord::new(job_id, payload, created_by, node_id(7), 1, 1, None);
    insert_job(&context, &job).await.unwrap();
    let ClaimOutcome::Claimed(record) =
        claim_job(&context, job_id, node_id(7), unix_timestamp_millis())
            .await
            .unwrap()
    else {
        panic!("expected claimed job");
    };
    ClaimedRun {
        dir,
        context,
        job: record,
        to_host,
        from_host,
    }
}

async fn finish_session(session: UploadSession) {
    session
        .to_host
        .send(CoordinatorToHost::RunFinished(RunFinishedPayload {
            success: true,
            stopped: false,
            retryable: false,
            error: None,
            final_summary_json: serde_json::Value::Null,
        }))
        .await
        .unwrap();
    session.driver.await.unwrap();
}

// A coordinator file larger than MAX_UPLOAD_BYTES streams to storage without failing on the cap.
#[tokio::test]
async fn streams_large_upload() {
    let mut session = upload_session(None).await;
    let chunks = (MAX_UPLOAD_BYTES / DATA_CHUNK_BYTES) + 1;
    let total = (chunks * DATA_CHUNK_BYTES) as u64;
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 1,
            request: HostRpcRequest::StorageUploadStart {
                address: "aruna-staging://deliveries/0".into(),
                size: total,
                digest: None,
            },
        })
        .await
        .unwrap();
    let (id, answer) = next_rpc(&mut session.from_host).await;
    assert_eq!(id, 1);
    let HostRpcResult::UploadStarted { upload_id } = answer else {
        panic!("expected UploadStarted, got {answer:?}");
    };

    let mut final_receipt = None;
    for seq in 0..chunks {
        let eof = seq + 1 == chunks;
        let call_id = (seq + 2) as u64;
        session
            .to_host
            .send(CoordinatorToHost::RpcRequest {
                call_id,
                request: HostRpcRequest::StorageUploadChunk {
                    upload_id: upload_id.clone(),
                    seq: seq as u64,
                    bytes: vec![(seq & 0xff) as u8; DATA_CHUNK_BYTES],
                    eof,
                },
            })
            .await
            .unwrap();
        let (ack_id, answer) = next_rpc(&mut session.from_host).await;
        assert_eq!(ack_id, call_id);
        match answer {
            HostRpcResult::UploadAck {
                seq: acked,
                receipt,
            } => {
                assert_eq!(acked, seq as u64);
                if eof {
                    final_receipt = receipt;
                }
            }
            other => panic!("chunk {seq} failed: {other:?}"),
        }
    }
    let receipt = final_receipt.expect("final chunk returns receipt");
    assert_eq!(receipt.size, total);
    finish_session(session).await;
}

/// Uploads one file of `size` bytes in one chunk and gives the answer to that chunk.
async fn upload_once(session: &mut UploadSession, call_id: u64, size: usize) -> HostRpcResult {
    let start = HostRpcRequest::StorageUploadStart {
        address: format!("aruna-staging://deliveries/{call_id}"),
        size: size as u64,
        digest: None,
    };
    let request = |call_id, request| CoordinatorToHost::RpcRequest { call_id, request };
    session.to_host.send(request(call_id, start)).await.unwrap();
    let answer = next_rpc(&mut session.from_host).await;
    let (_, HostRpcResult::UploadStarted { upload_id }) = answer else {
        panic!("expected UploadStarted, got {answer:?}");
    };
    let chunk = HostRpcRequest::StorageUploadChunk {
        upload_id,
        seq: 0,
        bytes: vec![1; size],
        eof: true,
    };
    let chunk = request(call_id + 1, chunk);
    session.to_host.send(chunk).await.unwrap();
    let (id, answer) = next_rpc(&mut session.from_host).await;
    assert_eq!(id, call_id + 1);
    answer
}

// A file above the group quota, or above what is left of it, is refused for good.
#[tokio::test]
async fn enforces_upload_quota() {
    let mut session = upload_session(Some(1024)).await;
    let refused = |answer: &HostRpcResult| {
        let kind = |error: &ContractError| matches!(error, ContractError::Unsupported { .. });
        matches!(answer, HostRpcResult::Failed(error) if kind(error))
    };
    let answer = upload_once(&mut session, 1, 2048).await;
    assert!(refused(&answer), "{answer:?}");
    let answer = upload_once(&mut session, 3, 800).await;
    assert!(
        matches!(answer, HostRpcResult::UploadAck { .. }),
        "{answer:?}"
    );
    let answer = upload_once(&mut session, 5, 800).await;
    assert!(refused(&answer), "{answer:?}");
    finish_session(session).await;
}

// A repeated or out-of-order chunk aborts the streaming upload and refuses further chunks.
#[tokio::test]
async fn rejects_broken_upload() {
    let mut session = upload_session(None).await;
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 1,
            request: HostRpcRequest::StorageUploadStart {
                address: "aruna-staging://deliveries/0".into(),
                size: 8,
                digest: None,
            },
        })
        .await
        .unwrap();
    let (_, HostRpcResult::UploadStarted { upload_id }) = next_rpc(&mut session.from_host).await
    else {
        panic!("expected UploadStarted");
    };
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 2,
            request: HostRpcRequest::StorageUploadChunk {
                upload_id: upload_id.clone(),
                seq: 0,
                bytes: b"abcd".to_vec(),
                eof: false,
            },
        })
        .await
        .unwrap();
    assert_eq!(
        next_rpc(&mut session.from_host).await,
        (
            2,
            HostRpcResult::UploadAck {
                seq: 0,
                receipt: None
            }
        )
    );
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 3,
            request: HostRpcRequest::StorageUploadChunk {
                upload_id: upload_id.clone(),
                seq: 0,
                bytes: b"efgh".to_vec(),
                eof: true,
            },
        })
        .await
        .unwrap();
    let (id, answer) = next_rpc(&mut session.from_host).await;
    assert_eq!(id, 3);
    assert!(
        matches!(answer, HostRpcResult::Failed(ContractError::Invalid { .. })),
        "expected invalid seq refusal, got {answer:?}"
    );
    finish_session(session).await;
}

/// Forwards storage effects to `real`, holding `NODE_SUBJECT_KEYSPACE` reads while `armed` is
/// set so an upload's `WriteObjectOperation` stalls before reading chunks.
fn gated_storage(
    real: StorageHandle,
) -> (StorageHandle, Arc<AtomicBool>, Arc<Notify>, Arc<Notify>) {
    let (proxy, receivers) = real.proxy_channels();
    let armed = Arc::new(AtomicBool::new(false));
    let arrived = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    for lane in [receivers.foreground, receivers.bulk] {
        let rx = lane.into_async();
        let (real, armed, arrived, release) = (
            real.clone(),
            armed.clone(),
            arrived.clone(),
            release.clone(),
        );
        tokio::spawn(async move {
            while let Ok((effect, response, ..)) = rx.recv().await {
                let held = armed.load(Ordering::Acquire)
                    && match &effect {
                        StorageEffect::Read { key_space, .. } => {
                            *key_space == NODE_SUBJECT_KEYSPACE
                        }
                        StorageEffect::BatchRead { reads, .. } => reads
                            .iter()
                            .any(|(space, _)| *space == NODE_SUBJECT_KEYSPACE),
                        _ => false,
                    };
                if held {
                    let (real, arrived, release) = (real.clone(), arrived.clone(), release.clone());
                    tokio::spawn(async move {
                        arrived.notify_one();
                        release.notified().await;
                        let Event::Storage(event) = real.send_storage_effect(effect).await else {
                            unreachable!("storage answers with storage events");
                        };
                        let _ = response.send(event);
                    });
                } else {
                    let Event::Storage(event) = real.send_storage_effect(effect).await else {
                        unreachable!("storage answers with storage events");
                    };
                    let _ = response.send(event);
                }
            }
        });
    }
    (proxy, armed, arrived, release)
}

// While storage is slow to take upload chunks, another call of the same run is still answered.
#[tokio::test]
async fn slow_upload_unblocked() {
    let real = MemoryStorage::open();
    let (proxy, armed, arrived, release) = gated_storage(real);
    let mut session = upload_session_on(proxy, None).await;
    armed.store(true, Ordering::Release);
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 1,
            request: HostRpcRequest::StorageUploadStart {
                address: "aruna-staging://deliveries/0".into(),
                size: 12,
                digest: None,
            },
        })
        .await
        .unwrap();
    let (_, HostRpcResult::UploadStarted { upload_id }) = next_rpc(&mut session.from_host).await
    else {
        panic!("expected UploadStarted");
    };
    arrived.notified().await;

    // Chunk 0 fills the single-slot stream buffer; chunk 1 then waits for storage to take it.
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 2,
            request: HostRpcRequest::StorageUploadChunk {
                upload_id: upload_id.clone(),
                seq: 0,
                bytes: b"aaaa".to_vec(),
                eof: false,
            },
        })
        .await
        .unwrap();
    assert_eq!(
        next_rpc(&mut session.from_host).await,
        (
            2,
            HostRpcResult::UploadAck {
                seq: 0,
                receipt: None
            }
        )
    );
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 3,
            request: HostRpcRequest::StorageUploadChunk {
                upload_id: upload_id.clone(),
                seq: 1,
                bytes: b"bbbb".to_vec(),
                eof: false,
            },
        })
        .await
        .unwrap();
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 99,
            request: HostRpcRequest::StorageStat {
                address: "aruna://results/missing.txt".into(),
            },
        })
        .await
        .unwrap();
    let (id, answer) = tokio::time::timeout(HANG_LIMIT, next_rpc(&mut session.from_host))
        .await
        .expect("other call answered while upload waits");
    assert_eq!(id, 99);
    assert!(matches!(answer, HostRpcResult::StorageStat { entry: None }));

    // Releasing storage lets the waiting chunk ack and the final chunk commit the upload.
    armed.store(false, Ordering::Release);
    release.notify_waiters();
    let (id, answer) = tokio::time::timeout(HANG_LIMIT, next_rpc(&mut session.from_host))
        .await
        .expect("stalled chunk acks once storage resumes");
    assert_eq!(
        (id, answer),
        (
            3,
            HostRpcResult::UploadAck {
                seq: 1,
                receipt: None
            }
        )
    );
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 4,
            request: HostRpcRequest::StorageUploadChunk {
                upload_id,
                seq: 2,
                bytes: b"cccc".to_vec(),
                eof: true,
            },
        })
        .await
        .unwrap();
    let (id, answer) = tokio::time::timeout(HANG_LIMIT, next_rpc(&mut session.from_host))
        .await
        .expect("final chunk commits");
    assert_eq!(id, 4);
    let HostRpcResult::UploadAck {
        seq: 2,
        receipt: Some(receipt),
    } = answer
    else {
        panic!("expected final upload receipt, got {answer:?}");
    };
    assert_eq!(receipt.size, 12);
    finish_session(session).await;
}

// Cancelling the run while an upload chunk waits on storage reaches the coordinator and leaves
// no partial object stored.
#[tokio::test]
async fn cancel_during_upload() {
    let real = MemoryStorage::open();
    let (proxy, armed, arrived, release) = gated_storage(real);
    let mut session = upload_session_on(proxy, None).await;
    armed.store(true, Ordering::Release);
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 1,
            request: HostRpcRequest::StorageUploadStart {
                address: "aruna-staging://deliveries/0".into(),
                size: 12,
                digest: None,
            },
        })
        .await
        .unwrap();
    let (_, HostRpcResult::UploadStarted { upload_id }) = next_rpc(&mut session.from_host).await
    else {
        panic!("expected UploadStarted");
    };
    arrived.notified().await;

    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 2,
            request: HostRpcRequest::StorageUploadChunk {
                upload_id: upload_id.clone(),
                seq: 0,
                bytes: b"aaaa".to_vec(),
                eof: false,
            },
        })
        .await
        .unwrap();
    assert_eq!(
        next_rpc(&mut session.from_host).await,
        (
            2,
            HostRpcResult::UploadAck {
                seq: 0,
                receipt: None
            }
        )
    );
    session
        .to_host
        .send(CoordinatorToHost::RpcRequest {
            call_id: 3,
            request: HostRpcRequest::StorageUploadChunk {
                upload_id,
                seq: 1,
                bytes: b"bbbb".to_vec(),
                eof: false,
            },
        })
        .await
        .unwrap();

    // Cancel reaches the coordinator while storage is still blocked.
    session.cancel.cancel();
    let msg = tokio::time::timeout(HANG_LIMIT, session.from_host.recv())
        .await
        .expect("cancel delivered while upload waits")
        .expect("host stays open for cancel");
    assert!(
        matches!(msg, HostToCoordinator::Cancel { .. }),
        "expected Cancel frame, got {msg:?}"
    );
    session
        .to_host
        .send(CoordinatorToHost::RunFinished(RunFinishedPayload {
            success: false,
            stopped: true,
            retryable: false,
            error: None,
            final_summary_json: serde_json::Value::Null,
        }))
        .await
        .unwrap();
    tokio::time::timeout(HANG_LIMIT, session.driver)
        .await
        .expect("session exits without waiting on stalled storage")
        .unwrap();
    armed.store(false, Ordering::Release);
    release.notify_waiters();
}

// An upload that is complete is published to its end, also when the run ends meanwhile.
#[tokio::test]
async fn publish_outlives_run() {
    let real = MemoryStorage::open();
    let (proxy, armed, arrived, release) = gated_storage(real.clone());
    let mut session = upload_session_on(proxy, None).await;
    let start = HostRpcRequest::StorageUploadStart {
        address: "aruna-staging://deliveries/0".into(),
        size: 3,
        digest: None,
    };
    let request = |call_id, request| CoordinatorToHost::RpcRequest { call_id, request };
    session.to_host.send(request(1, start)).await.unwrap();
    let answer = next_rpc(&mut session.from_host).await;
    let (_, HostRpcResult::UploadStarted { upload_id }) = answer else {
        panic!("expected UploadStarted, got {answer:?}");
    };
    let chunk = |seq: u64| HostRpcRequest::StorageUploadChunk {
        upload_id: upload_id.clone(),
        seq,
        bytes: vec![1],
        eof: seq == 2,
    };
    // Storage has taken the first chunk once the second one is answered.
    for seq in [0, 1] {
        session
            .to_host
            .send(request(seq + 2, chunk(seq)))
            .await
            .unwrap();
        let (_, answer) = next_rpc(&mut session.from_host).await;
        assert!(
            matches!(answer, HostRpcResult::UploadAck { .. }),
            "{answer:?}"
        );
    }
    armed.store(true, Ordering::Release);
    session.to_host.send(request(4, chunk(2))).await.unwrap();
    arrived.notified().await;
    let published = async || scan_prefix(&real, BLOB_HEAD_KEYSPACE, &[]).await.len();
    assert_eq!(
        published().await,
        0,
        "the bytes are written, the version is not"
    );

    finish_session(session).await;
    armed.store(false, Ordering::Release);
    release.notify_waiters();
    let ended = async || (published().await == 1).then_some(());
    assert_eq!(poll_until(HANG_LIMIT, ended).await, Some(()));
}

// A run whose job is handed out again while its earlier start still goes on here, as after a long
// standstill of the node, begins only when that start is over.
#[tokio::test]
async fn waits_for_earlier() {
    let mut run = claimed_run(MemoryStorage::open(), None).await;
    let runtime = JobsRuntime::new();
    let earlier = runtime.admit(&run.job, unix_timestamp_millis(), |_| {
        unreachable!("no stop")
    });
    let Admission::Run(earlier) = earlier else {
        panic!("the earlier start runs");
    };
    spawn_job(&runtime, run.context.clone(), run.job.clone());
    let begun = tokio::time::timeout(Duration::from_secs(1), run.from_host.recv()).await;
    assert!(begun.is_err(), "began beside the earlier start: {begun:?}");

    drop(earlier.ended);
    let begun = tokio::time::timeout(HANG_LIMIT, run.from_host.recv()).await;
    assert!(
        matches!(begun, Ok(Some(HostToCoordinator::RunStart(_)))),
        "{begun:?}"
    );
}

// Another node took the run over: the start is dropped where it stands, and its coordinator is
// told to stop.
#[tokio::test]
async fn lost_start_closes() {
    let mut session = upload_session(None).await;
    let request = HostRpcRequest::StorageStat {
        address: "aruna-staging://none".into(),
    };
    let request = CoordinatorToHost::RpcRequest {
        call_id: 1,
        request,
    };
    session.to_host.send(request).await.unwrap();
    // Once a call is answered, the start has begun its session.
    next_rpc(&mut session.from_host).await;
    session.driver.abort();
    assert!(session.driver.await.unwrap_err().is_cancelled());
    let closed = tokio::time::timeout(HANG_LIMIT, session.from_host.recv()).await;
    assert!(
        matches!(closed, Ok(Some(HostToCoordinator::Shutdown))),
        "{closed:?}"
    );
}
