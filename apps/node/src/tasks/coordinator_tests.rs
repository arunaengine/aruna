//! Tests how many coordinator attempts a workflow run gets before it ends without a result.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use aruna_clock::unix_timestamp_millis;
use aruna_compute::registry::ExecutorRegistry;
use aruna_core::keyspaces::{
    REALM_CONFIG_KEYSPACE, WORKFLOW_KEYSPACE, WORKFLOW_RUN_KEYSPACE, WORKFLOW_SOURCE_KEYSPACE,
    WORKFLOW_VERSION_KEYSPACE,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::execution::workflow::{
    StoredFile, StoredWorkflowLanguage, WorkflowFiles, WorkflowInspection, WorkflowRecord,
    WorkflowVersionRecord, WorkflowVisibility, version_key, workflow_key,
};
use aruna_core::structs::execution::workflow_run::{
    CacheScope, RunState, WorkflowRunRecord, WorkflowRunSpec, run_key,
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
use aruna_runner::testing::{read_value, seed_access, task_context, write_value};
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::jobs::{claim_job, insert_job};
use aruna_workflow_contract::message::{
    CoordinatorToHost, LiveWorkflowEvent, TaskChange, TaskState,
};
use tokio_util::sync::CancellationToken;
use ulid::Ulid;

use crate::tasks::runner::run_job;
use crate::tasks::workflow_fixtures::node_id;

const RUN: Ulid = Ulid::from_bytes([10; 16]);
const WORKFLOW: Ulid = Ulid::from_bytes([9; 16]);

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
