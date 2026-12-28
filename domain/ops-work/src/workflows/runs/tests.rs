//! Tests of workflow runs on memory storage with a scripted coordinator: admission and its key,
//! a whole run with its log and events, child tasks, cancellation, deletion and recovery.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use aruna_compute::registry::ExecutorRegistry;
use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::compute::quota::{QuotaDenied, QuotaDimension, QuotaScope};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::job_request::SubmitJobError;
use aruna_core::keyspaces::{
    APPLETS_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, REALM_CONFIG_KEYSPACE, RUN_EVENT_KEYSPACE,
    RUN_LOG_KEYSPACE, WORKFLOW_CRATE_KEYSPACE, WORKFLOW_RUN_KEYSPACE, WORKFLOW_TASK_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{
    InputMode, InputSelection, InputSource, OutputDestination, WORKFLOW_CONTROL_TAG,
    WORKFLOW_RUN_TAG, WORKFLOW_TASK_TAG, is_run_area, node_tag,
};
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::execution::workflow_run::{
    AppletOrigin, CacheScope, RunOutput, RunState, WorkflowRunRecord, WorkflowTaskRecord, run_key,
    run_prefix, task_key, waiting_key,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect, WorkflowError, WorkflowHost};
use aruna_runner::driver::{DriverContext, drive};
use aruna_workflow_contract::host::{
    DirectInput, HostRpcRequest, HostRpcResult, SavedResults, StagedFile, StartTask, TaskFolders,
    TaskResources,
};
use aruna_workflow_contract::message::{
    CoordinatorToHost, HostToCoordinator, LiveWorkflowEvent, RunFinishedPayload, TaskChange,
    TaskState,
};
use aruna_workflow_contract::preflight::RunLogEntry;
use serde_json::{Value, json};
use ulid::Ulid;

use super::admit::{
    AdmittedRun, PinnedInput, ReconcileRunOperation, ReconciledRun, RecordRunOperation, RunRequest,
    StartRunOperation,
};
use super::cancel::{CancelRunOperation, DeleteRunOperation};
use super::data::{area_of, resolve};
use super::events::ReadEventsOperation;
use super::log::{AppendLogOperation, LoadLogOperation};
use super::reads::{ListTasksOperation, RunSnapshotOperation, TaskFilter, log_chunk};
use super::recover::{InterruptRunOperation, Interrupted, UnattachedRunsOperation};
use super::run::{
    AnswerCallOperation, ApplyEventOperation, CallNode, Chunk, FinishRunOperation, Inbound,
    PrepareRunOperation, Prepared, SessionOperation, Uploads, inbound, session_name,
};
use super::tasks::{POLL_DELAY, RunTaskOperation, child_key, task_key_of, task_spec};
use super::{ChangeRunOperation, RunChange};
use crate::jobs::lifecycle::admit::here::AcceptedSubmission;
use crate::jobs::lifecycle::family_reads::{FamilyProjectionOperation, FamilyView};
use crate::jobs::lifecycle::submit_external::IngressNode;
use crate::workflows::import::SourceInput;
use crate::workflows::tests::{COMPOSED, Fixture, answer, fixture, new_workflow, upload, write};
use crate::workflows::{CatalogError, unexpected};

const CWL: &str = "cwlVersion: v1.2\nclass: CommandLineTool\nbaseCommand: echo\n";

/// A coordinator that answers preflight requests like the catalog tests and plays a scripted
/// run: it hands out queued frames and keeps every message the node sent.
#[derive(Default)]
pub(super) struct RunHost {
    frames: Mutex<VecDeque<CoordinatorToHost>>,
    /// The messages with the sessions they went to.
    sent: Mutex<Vec<(String, HostToCoordinator)>>,
    opened: Mutex<Vec<(String, aruna_workflow_contract::CoordinatorMode)>>,
    closed: Mutex<Vec<String>>,
}

impl RunHost {
    pub(super) fn script(&self, frames: Vec<CoordinatorToHost>) {
        self.frames.lock().unwrap().extend(frames);
    }

    pub(super) fn sent(&self) -> Vec<HostToCoordinator> {
        let sent = self.sent.lock().unwrap();
        sent.iter().map(|(_, message)| message.clone()).collect()
    }

    /// The sessions opened so far with their modes, and the sessions closed.
    pub(super) fn sessions(
        &self,
    ) -> (
        Vec<(String, aruna_workflow_contract::CoordinatorMode)>,
        Vec<String>,
    ) {
        let opened = self.opened.lock().unwrap().clone();
        (opened, self.closed.lock().unwrap().clone())
    }
}

#[async_trait::async_trait]
impl WorkflowHost for RunHost {
    async fn serve(&self, effect: WorkflowEffect) -> WorkflowAnswer {
        match effect {
            WorkflowEffect::Preflight(kind) => WorkflowAnswer::Preflight(answer(kind)),
            WorkflowEffect::Open { session, mode, .. } => {
                self.opened.lock().unwrap().push((session, mode));
                WorkflowAnswer::Opened(Ok(()))
            }
            WorkflowEffect::Send { session, message } => {
                self.sent.lock().unwrap().push((session, message));
                WorkflowAnswer::Sent(Ok(()))
            }
            WorkflowEffect::Receive { .. } => {
                WorkflowAnswer::Received(Ok(self.frames.lock().unwrap().pop_front()))
            }
            WorkflowEffect::Close { session } => {
                self.closed.lock().unwrap().push(session);
                WorkflowAnswer::Closed(Ok(()))
            }
            WorkflowEffect::WakeRun { .. } => WorkflowAnswer::RunWoken,
        }
    }
}

pub(super) struct Runs {
    pub(super) fixture: Fixture,
    pub(super) host: Arc<RunHost>,
    pub(super) workflow_id: Ulid,
}

pub(super) async fn runs() -> Runs {
    let mut runs = Runs::over(fixture().await);
    runs.seed().await;
    runs
}

impl Runs {
    /// The runs of `fixture` with a coordinator to script; [`Self::seed`] stores a workflow.
    pub(super) fn over(mut fixture: Fixture) -> Self {
        let host = Arc::new(RunHost::default());
        let registry = ExecutorRegistry::new().with_workflow(host.clone());
        fixture.context.compute_handle = Some(Arc::new(registry));
        Self {
            fixture,
            host,
            workflow_id: Ulid::nil(),
        }
    }

    /// Stores the output bucket, a node that mints run jobs and the workflow the runs start.
    pub(super) async fn seed(&mut self) {
        let (context, group, owner) = (
            &self.fixture.context,
            self.fixture.group_a,
            self.fixture.alice.user_id,
        );
        aruna_runner::testing::seed_bucket(context, "results", group, owner, Vec::new()).await;
        // Run jobs are minted on this node, so it holds a job-control band like an onboarded node.
        let realm_id = self.fixture.alice.realm_id;
        let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        config.ensure_node(self.fixture.node, RealmNodeKind::Server);
        config.seed_default_placement();
        config.seed_job_control(self.fixture.node, 0);
        let actor = Actor {
            node_id: self.fixture.node,
            user_id: owner,
            realm_id,
        };
        let bytes = config.to_bytes(&actor).unwrap();
        write(
            context,
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            bytes,
        )
        .await;
        let workflow = new_workflow(self.fixture.group_a, "hello", upload(CWL));
        let created = self
            .fixture
            .create(&self.fixture.alice, workflow)
            .await
            .unwrap();
        self.workflow_id = created.workflow_id;
    }

    pub(super) fn request(&self, key: Option<&str>, values: Value) -> RunRequest {
        RunRequest {
            group_id: self.fixture.group_a,
            workflow_id: self.workflow_id,
            version: 1,
            values,
            inputs: Vec::new(),
            inputs_json: None,
            output: Some(RunOutput {
                bucket: "results".into(),
                prefix: "hello/".into(),
                node_id: None,
                dataset_json: None,
            }),
            provenance_crate: false,
            idempotency_key: key.map(Into::into),
            placement_site: None,
            secrets: BTreeMap::new(),
        }
    }

    pub(super) fn serving(
        &self,
    ) -> (
        aruna_core::id::NodeId,
        aruna_core::structs::identity::realm::RealmId,
    ) {
        (self.fixture.node, self.fixture.alice.realm_id)
    }

    pub(super) async fn start(
        &self,
        auth: &aruna_core::structs::identity::auth::AuthContext,
        request: RunRequest,
    ) -> Result<AdmittedRun, CatalogError> {
        let start = StartRunOperation::new(auth, self.serving(), request);
        drive(start, &self.fixture.context).await
    }

    pub(super) async fn started(&self) -> WorkflowRunRecord {
        let request = self.request(None, json!({"message": "Hola"}));
        self.start(&self.fixture.alice, request)
            .await
            .unwrap()
            .record
    }

    pub(super) async fn prepare(&self, record: &WorkflowRunRecord) -> Prepared {
        let spec = aruna_core::structs::execution::workflow_run::WorkflowRunSpec {
            run_id: record.run_id,
            group_id: record.group_id,
            created_by: record.created_by,
            realm_id: record.realm_id,
        };
        let prepare = PrepareRunOperation::new(&spec, self.fixture.node, "blake3:claim".into());
        drive(prepare, &self.fixture.context).await.unwrap()
    }

    pub(super) fn call_node(&self) -> CallNode {
        let (node_id, realm_id) = self.serving();
        CallNode {
            node_id,
            realm_id,
            routing: NodeRouting::default(),
            ingress: IngressNode {
                local: node_id,
                realm_id,
                now_ms: 1,
                fresh: BTreeMap::new(),
            },
            disabled: Default::default(),
        }
    }

    /// Plays the scripted frames the way the node's session loop does, until the run ends or
    /// the script runs out.
    pub(super) async fn play(&self, record: &WorkflowRunRecord) -> Option<WorkflowRunRecord> {
        let context = &self.fixture.context;
        let run_id = record.run_id;
        loop {
            let frame = drive(SessionOperation::receive(session_name(record)), context)
                .await
                .unwrap()?;
            match inbound(frame) {
                Inbound::Call { call_id, request } => {
                    let call = AnswerCallOperation::new(
                        record.clone(),
                        self.call_node(),
                        call_id,
                        request,
                    );
                    drive(call, context).await.unwrap();
                }
                Inbound::Event(event) => {
                    drive(ApplyEventOperation::new(run_id, &event), context)
                        .await
                        .unwrap();
                }
                Inbound::Finished(finished) => {
                    let finish = FinishRunOperation::reported(record, &finished);
                    return Some(drive(finish, context).await.unwrap());
                }
                other => panic!("an unexpected frame {other:?}"),
            }
        }
    }

    async fn events(&self, run_id: Ulid, after: u64) -> Vec<(u64, String)> {
        let read = ReadEventsOperation::new(&self.fixture.alice, run_id, after, 100);
        let batch = drive(read, &self.fixture.context).await.unwrap();
        (batch.events.into_iter())
            .map(|event| (event.seq, event.event_type))
            .collect()
    }
}

pub(super) fn call(call_id: u64, request: HostRpcRequest) -> CoordinatorToHost {
    CoordinatorToHost::RpcRequest { call_id, request }
}

pub(super) fn event(seq: u64, event: LiveWorkflowEvent) -> CoordinatorToHost {
    CoordinatorToHost::LiveEvent { seq, event }
}

pub(super) fn task(state: TaskState, exit_code: Option<i32>) -> LiveWorkflowEvent {
    LiveWorkflowEvent::TaskChanged(TaskChange {
        task_id: 1,
        name: "echo-1-1".into(),
        step: "echo".into(),
        state,
        attempt: Some(1),
        time_ms: 2,
        started_ms: Some(2),
        ended_ms: exit_code.map(|_| 3),
        cached: false,
        exit_code,
        error: None,
    })
}

pub(super) fn log_calls() -> Vec<CoordinatorToHost> {
    vec![
        call(
            1,
            HostRpcRequest::RunLogBegin {
                run_start_json: json!({"run": "begin"}),
            },
        ),
        call(
            2,
            HostRpcRequest::RunLogAppend {
                seq: 1,
                change_json: json!({"task": 1}),
                is_event: false,
            },
        ),
    ]
}

// A composed run starts from its lowered wir and the source files of the tools its steps use,
// which the wir names by their relative paths; other tools of the group stay out.
#[tokio::test]
async fn composed_ships_tools() {
    let mut runs = runs().await;
    let fixture = &runs.fixture;
    let (alice, group) = (&fixture.alice, fixture.group_a);
    fixture.tool(alice, group).await.unwrap();
    let text = SourceInput::UweYaml(COMPOSED.into());
    let workflow = new_workflow(group, "composed", text);
    runs.workflow_id = fixture.create(alice, workflow).await.unwrap().workflow_id;
    let record = runs.started().await;
    assert!(matches!(runs.prepare(&record).await, Prepared::Ready(_)));
    let sent = runs.host.sent();
    let start = sent.iter().find_map(|message| match message {
        HostToCoordinator::RunStart(start) => Some(start),
        _ => None,
    });
    let files = start.unwrap().source.files.iter();
    let paths: Vec<_> = files.map(|file| file.path.as_str()).collect();
    assert_eq!(paths, ["reverse/1/tools/reverse.yaml", "workflow.wir.json"]);
}

// An output bucket of another group answers exactly as a missing one, before its write is
// checked and before an input that names the same bucket is read, so the caller learns neither
// that it exists nor what it is.
#[tokio::test]
async fn foreign_output_hidden() {
    let runs = runs().await;
    let (group_b, bob) = (runs.fixture.group_b, runs.fixture.bob.user_id);
    let context = &runs.fixture.context;
    aruna_runner::testing::seed_bucket(context, "foreign", group_b, bob, Vec::new()).await;
    let mut answers = Vec::new();
    for (bucket, shared) in [
        ("absent", false),
        ("foreign", false),
        ("absent", true),
        ("foreign", true),
    ] {
        let mut request = runs.request(None, json!({"message": "Hola"}));
        request.output.as_mut().unwrap().bucket = bucket.into();
        if shared {
            request.inputs.push(super::admit::PinnedInput {
                name: "reads".into(),
                bucket: bucket.into(),
                key: "reads.fastq".into(),
                version_id: Ulid::from_bytes([4; 16]),
                source_node_id: None,
            });
        }
        answers.push(runs.start(&runs.fixture.alice, request).await);
    }
    let refusal = CatalogError::Invalid("the output bucket does not exist".into());
    assert_eq!(answers[0], Err(refusal));
    for answer in &answers[1..] {
        assert_eq!(answer, &answers[0]);
    }
}

// A table bucket of the run's group is refused as the output with its own refusal, once the
// caller may write it, while a key that already started a run still answers that run.
#[tokio::test]
async fn table_output_refused() {
    use aruna_core::keyspaces::TABLE_BUCKET_KEYSPACE;
    use aruna_core::structs::storage::table_bucket::{TableBucket, bucket_key};

    let runs = runs().await;
    let alice = runs.fixture.alice.clone();
    let values = json!({"message": "Hola"});
    let first = runs.start(&alice, runs.request(Some("k1"), values.clone()));
    let first = first.await.unwrap();
    let row = TableBucket {
        incarnation: 1,
        created_at_ms: 1,
        created_by: alice.user_id,
    };
    let (key, value) = (bucket_key("results"), row.to_bytes().unwrap());
    write(&runs.fixture.context, TABLE_BUCKET_KEYSPACE, key, value).await;
    let again = runs.start(&alice, runs.request(Some("k1"), values.clone()));
    let again = again.await.unwrap();
    assert!(!again.created);
    assert_eq!(again.record.run_id, first.record.run_id);
    let refused = runs.start(&alice, runs.request(None, values)).await;
    assert_eq!(refused, Err(CatalogError::TableBucket("results".into())));
}

// Admission checks the group and the output, and one key starts one run.
#[tokio::test]
async fn admits_once() {
    let runs = runs().await;
    let values = json!({"message": "Hola"});
    let stranger = runs.fixture.stranger.clone();
    let hidden = runs
        .start(&stranger, runs.request(None, values.clone()))
        .await;
    assert_eq!(hidden, Err(CatalogError::NotFound));
    let mut bare = runs.request(None, values.clone());
    bare.output = None;
    let refused = runs.start(&runs.fixture.alice, bare).await;
    assert!(
        matches!(refused, Err(CatalogError::Invalid(_))),
        "{refused:?}"
    );
    let mut elsewhere = runs.request(None, values.clone());
    elsewhere.output.as_mut().unwrap().bucket = "absent".into();
    let missing = runs.start(&runs.fixture.alice, elsewhere).await;
    assert!(
        matches!(missing, Err(CatalogError::Invalid(_))),
        "{missing:?}"
    );

    let alice = runs.fixture.alice.clone();
    let first = runs
        .start(&alice, runs.request(Some("k1"), values.clone()))
        .await
        .unwrap();
    assert!(first.created);
    assert_eq!(first.record.state, RunState::Queued);
    assert!(first.record.parent_job_id.is_some());
    let again = runs
        .start(&alice, runs.request(Some("k1"), values))
        .await
        .unwrap();
    assert_eq!(
        (again.created, again.record.run_id),
        (false, first.record.run_id)
    );
    let other = runs.request(Some("k1"), json!({"message": "Ciao"}));
    let conflict = runs.start(&alice, other).await;
    assert!(
        matches!(conflict, Err(CatalogError::Conflict(_))),
        "{conflict:?}"
    );
    let events = runs.events(first.record.run_id, 0).await;
    assert_eq!(events, vec![(1, "run".to_owned())]);
}

// A run interrupted before its job was submitted or attached gets exactly one job on replay.
#[tokio::test]
async fn replays_interrupted_admission() {
    let runs = runs().await;
    let alice = runs.fixture.alice.clone();
    let request = runs.request(Some("before"), json!({"message": "Hola"}));
    let unsubmitted = record_only(&runs, &request, 31).await;
    let first = runs.start(&alice, request.clone()).await.unwrap();
    assert_eq!(
        (first.created, first.record.run_id),
        (false, unsubmitted.run_id)
    );
    let job = first
        .record
        .parent_job_id
        .expect("the replay queues the job");
    let again = runs.start(&alice, request).await.unwrap();
    assert_eq!(again.record.parent_job_id, Some(job));
    assert_eq!(run_job(&runs, &unsubmitted).await, Some(job));

    let request = runs.request(Some("after"), json!({"message": "Hola"}));
    let admitted = runs.start(&alice, request.clone()).await.unwrap().record;
    let job = admitted.parent_job_id.unwrap();
    detach(&runs, &admitted).await;
    let replayed = runs.start(&alice, request).await.unwrap();
    assert_eq!(
        (replayed.record.run_id, replayed.record.parent_job_id),
        (admitted.run_id, Some(job))
    );
}

// Cancelling a run without an attached job attaches and cancels its job, or ends it cancelled.
#[tokio::test]
async fn cancels_unattached_runs() {
    let runs = runs().await;
    let (context, alice) = (&runs.fixture.context, runs.fixture.alice.clone());
    let request = runs.request(Some("never"), json!({"message": "Hola"}));
    let unsubmitted = record_only(&runs, &request, 32).await;
    let cancel = CancelRunOperation::new(&alice, unsubmitted.run_id, runs.serving());
    let cancelled = drive(cancel, context).await.unwrap();
    assert_eq!(
        (cancelled.state, cancelled.parent_job_id),
        (RunState::Cancelled, None)
    );
    assert_eq!(run_job(&runs, &unsubmitted).await, None);

    let admitted = runs.started().await;
    detach(&runs, &admitted).await;
    let cancel = CancelRunOperation::new(&alice, admitted.run_id, runs.serving());
    let cancelled = drive(cancel, context).await.unwrap();
    assert_eq!(
        (cancelled.state, cancelled.parent_job_id),
        (RunState::Cancelled, admitted.parent_job_id)
    );
}

// A failed job lookup while cancelling a run without a job answers a retryable error.
#[tokio::test]
async fn defers_failed_lookup() {
    let runs = runs().await;
    let mut record = sample_run();
    (record.node_id, record.parent_job_id) = (runs.fixture.node, None);
    let mut cancel = CancelRunOperation::new(&runs.fixture.alice, record.run_id, runs.serving());
    assert!(matches!(cancel.first(), Ok(Next::Call(IoCall::Child(_)))));
    let access = crate::workflows::Access {
        read: true,
        write: true,
    };
    let accessed = ChildOutcome::new(Ok::<_, CatalogError>((record.clone(), access)));
    let marking = cancel.next(IoResult::Child(accessed));
    assert!(matches!(marking, Ok(Next::Call(IoCall::Child(_)))));
    record.state = RunState::Cancelling;
    let marked = ChildOutcome::new(Ok::<_, CatalogError>(record));
    let lookup = cancel.next(IoResult::Child(marked));
    assert!(matches!(lookup, Ok(Next::Call(IoCall::Child(_)))));
    let deferred = ChildOutcome::new(Ok::<_, CatalogError>(ReconciledRun::Deferred));
    let answer = cancel.next(IoResult::Child(deferred));
    assert!(
        matches!(answer, Err(CatalogError::Unavailable(_))),
        "{answer:?}"
    );
}

// A full active job limit on replay keeps the run and its key, and a later replay queues it.
#[tokio::test]
async fn keeps_capped_replay() {
    use aruna_core::structs::execution::workflow_run::RunLimits;

    let runs = runs().await;
    let (context, alice) = (&runs.fixture.context, runs.fixture.alice.clone());
    let cap = RunLimits {
        active_cap: Some(1),
        ..RunLimits::default()
    };
    let start = StartRunOperation::new(&alice, runs.serving(), runs.request(None, json!({})));
    let active = drive(start.with_limits(cap), context).await.unwrap().record;
    let request = runs.request(Some("capped"), json!({"message": "Hola"}));
    let mut capped = active.clone();
    capped.run_id = Ulid::from_bytes([33; 16]);
    let capped = record_with(&runs, &request, capped).await;
    let refused = runs.start(&alice, request.clone()).await;
    assert!(
        matches!(refused, Err(CatalogError::Capacity(_))),
        "{refused:?}"
    );

    let cancel = CancelRunOperation::new(&alice, active.run_id, runs.serving());
    drive(cancel, context).await.unwrap();
    let replayed = runs.start(&alice, request).await.unwrap();
    assert_eq!(replayed.record.run_id, capped.run_id);
    assert!(replayed.record.parent_job_id.is_some());
}

// A restart queues the job of a run stopped before submission and attaches the job of one
// stopped before attachment, without a client retry; attached and later runs are left alone.
#[tokio::test]
async fn recovers_unattached_runs() {
    let runs = runs().await;
    let (context, local) = (&runs.fixture.context, runs.serving());
    let unsubmitted = record_only(&runs, &runs.request(None, json!({})), 34).await;
    let submitted = runs.started().await;
    detach(&runs, &submitted).await;
    let list = |before_ms| UnattachedRunsOperation::new(local.0, before_ms, None);
    let (later, _) = drive(list(0), context).await.unwrap();
    assert!(later.is_empty());
    let (mut found, _) = drive(list(u64::MAX), context).await.unwrap();
    found.sort();
    let mut expected = vec![(unsubmitted.run_id, None), (submitted.run_id, None)];
    expected.sort();
    assert_eq!(found, expected);

    for (run_id, _) in found {
        let reconcile = ReconcileRunOperation::new(run_id, local, false, None).keeping();
        let reconciled = drive(reconcile, context).await.unwrap();
        assert!(
            matches!(reconciled, ReconciledRun::Ready { .. }),
            "{reconciled:?}"
        );
    }
    let queued = stored_run(&runs, unsubmitted.run_id).await;
    assert!(queued.parent_job_id.is_some());
    assert_eq!(queued.parent_job_id, run_job(&runs, &unsubmitted).await);
    let attached = stored_run(&runs, submitted.run_id).await;
    assert_eq!(attached.parent_job_id, submitted.parent_job_id);
    let (rest, _) = drive(list(u64::MAX), context).await.unwrap();
    assert!(rest.is_empty());
}

/// Stores a run with its key the way admission does, without submitting its job.
async fn record_only(runs: &Runs, request: &RunRequest, seed: u8) -> WorkflowRunRecord {
    let mut record = runs.started().await;
    record.run_id = Ulid::from_bytes([seed; 16]);
    record_with(runs, request, record).await
}

async fn record_with(
    runs: &Runs,
    request: &RunRequest,
    mut record: WorkflowRunRecord,
) -> WorkflowRunRecord {
    use aruna_core::structs::execution::workflow_run::run_key_row;

    (record.lineage, record.parent_job_id, record.last_event_seq) = (record.run_id, None, 0);
    let key = (request.idempotency_key.as_deref()).map(|key| {
        let row = run_key_row(request.group_id, runs.fixture.alice.user_id, key);
        (row, request.digest())
    });
    let store = RecordRunOperation::new(record, key);
    let stored = drive(store, &runs.fixture.context).await.unwrap();
    assert!(stored.created);
    stored.record
}

// A workflow deleted after a caller read it starts no run any more.
#[tokio::test]
async fn deleted_workflow_refused() {
    use aruna_core::keyspaces::WORKFLOW_KEYSPACE;
    use aruna_core::structs::execution::workflow::workflow_key;

    let runs = runs().await;
    let mut record = runs.started().await;
    record.run_id = Ulid::from_bytes([71; 16]);
    let effect = aruna_core::effects::StorageEffect::Delete {
        key_space: WORKFLOW_KEYSPACE,
        key: workflow_key(runs.workflow_id),
        txn_id: None,
    };
    let context = &runs.fixture.context;
    context.storage_handle.send_storage_effect(effect).await;
    let refused = drive(RecordRunOperation::new(record, None), context).await;
    assert_eq!(refused, Err(CatalogError::NotFound));
}

/// Drops the run's job from its record, as a stop between submission and attachment leaves it.
async fn detach(runs: &Runs, record: &WorkflowRunRecord) {
    use aruna_core::structs::execution::workflow_run::run_key;

    let mut detached = record.clone();
    detached.parent_job_id = None;
    aruna_runner::testing::write_value(
        &runs.fixture.context.storage_handle,
        aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE,
        run_key(record.run_id),
        detached.to_bytes().unwrap(),
    )
    .await;
}

async fn stored_run(runs: &Runs, run_id: Ulid) -> WorkflowRunRecord {
    use aruna_core::structs::execution::workflow_run::run_key;

    let stored = aruna_runner::testing::read_value(
        &runs.fixture.context.storage_handle,
        aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE,
        run_key(run_id).to_vec(),
    )
    .await;
    WorkflowRunRecord::from_bytes(&stored.unwrap()).unwrap()
}

/// The job the run's deduplication key names.
async fn run_job(runs: &Runs, record: &WorkflowRunRecord) -> Option<JobId> {
    use aruna_core::structs::execution::job::local::user_dedup_key;

    let dedup = user_dedup_key(
        record.created_by,
        &format!("workflow-run/{}", record.run_id),
    );
    let find = crate::jobs::submit::local::DedupJobOperation::new(record.created_by, &dedup);
    let found = drive(find, &runs.fixture.context).await.unwrap();
    found.map(|(job_id, _)| job_id)
}

/// Marks `bucket` as encrypting, the way enabling bucket encryption stores it.
pub(super) async fn encrypt(runs: &Runs, bucket: &str) {
    let settings = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(Ulid::from_bytes([30; 16])),
        key_generation: 1,
        ..BucketEncryption::default()
    };
    let (context, key) = (&runs.fixture.context, bucket.as_bytes().to_vec());
    write(
        context,
        BUCKET_ENCRYPTION_KEYSPACE,
        key,
        settings.to_bytes().unwrap(),
    )
    .await;
}

// An encrypting input needs an encrypting output; such a run is protected, reuses only its own
// tasks and keeps its work files in its own area of the output bucket.
#[tokio::test]
async fn protects_encrypted_runs() {
    let runs = runs().await;
    let (context, group, alice) = (
        &runs.fixture.context,
        runs.fixture.group_a,
        &runs.fixture.alice,
    );
    aruna_runner::testing::seed_bucket(context, "secret", group, alice.user_id, Vec::new()).await;
    encrypt(&runs, "secret").await;
    let mut request = runs.request(None, json!({"message": "Hola"}));
    request.inputs.push(PinnedInput {
        name: "reads".into(),
        bucket: "secret".into(),
        key: "a.txt".into(),
        version_id: Ulid::from_bytes([31; 16]),
        source_node_id: None,
    });
    let refused = runs.start(alice, request.clone()).await;
    assert!(
        matches!(refused, Err(CatalogError::Invalid(_))),
        "{refused:?}"
    );
    let mut no_output = request.clone();
    no_output.output = None;
    let refused_run_area = runs.start(alice, no_output).await;
    assert!(
        matches!(refused_run_area, Err(CatalogError::Invalid(_))),
        "{refused_run_area:?}"
    );
    let open = runs.started().await;
    assert!(!open.protected);

    encrypt(&runs, "results").await;
    let run = runs.start(alice, request).await.unwrap().record;
    assert!(run.protected);
    assert_eq!(run.cache_scope, CacheScope::Run);
    let spec = task_spec(&run, &start_task(), "key").unwrap();
    let (bucket, area) = area_of(&run).unwrap();
    let work = OutputDestination::S3 {
        bucket,
        key: format!("{area}tasks/run-7-1/work"),
    };
    assert_eq!(spec.file_outputs[1].destination, work);
}

// A whole run: the session starts, the log is stored before each acknowledgement, live events
// change the records and the stream, and the reported end closes the run.
#[tokio::test]
async fn plays_whole_run() {
    let runs = runs().await;
    let record = runs.started().await;
    let Prepared::Ready(record) = runs.prepare(&record).await else {
        panic!("the run is prepared");
    };
    assert_eq!((record.state, record.attempts), (RunState::Running, 1));
    let mut frames = log_calls();
    frames.extend([
        event(
            1,
            LiveWorkflowEvent::RunStarted {
                run_id: record.run_id.to_string(),
                time_ms: 1,
            },
        ),
        event(2, task(TaskState::Requested, None)),
        event(3, task(TaskState::Started, None)),
        event(4, task(TaskState::Finished, Some(0))),
        call(
            3,
            HostRpcRequest::StorageStat {
                address: "aruna://results/hello/missing.txt".into(),
            },
        ),
        CoordinatorToHost::RunFinished(RunFinishedPayload {
            success: true,
            error: None,
            retryable: false,
            stopped: false,
            final_summary_json: json!({}),
        }),
    ]);
    runs.host.script(frames);
    let ended = runs.play(&record).await.expect("the run ends");
    assert_eq!(ended.state, RunState::Succeeded);
    assert!(ended.finished_at_ms.is_some());
    let step = &ended.steps[0];
    assert_eq!(
        (step.step.as_str(), step.succeeded, step.total()),
        ("echo", 1, 1)
    );

    let sent = runs.host.sent();
    let HostToCoordinator::RunStart(start) = &sent[0] else {
        panic!("the run starts first: {sent:?}");
    };
    assert_eq!(start.inputs, json!({"message": "Hola"}));
    assert!(start.prior_log_pages.is_empty() && start.resume_lineage.is_none());
    let answers: Vec<(u64, HostRpcResult)> = (sent.iter())
        .filter_map(|message| match message {
            HostToCoordinator::RpcResponse { call_id, result } => Some((*call_id, result.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        answers,
        vec![
            (1, HostRpcResult::RunLogAck { seq: 0 }),
            (2, HostRpcResult::RunLogAck { seq: 1 }),
            (3, HostRpcResult::StorageStat { entry: None }),
        ]
    );
    let pages = drive(LoadLogOperation::new(record.run_id), &runs.fixture.context)
        .await
        .unwrap();
    assert_eq!((pages.len(), pages[0].entries.len()), (1, 2));

    let events = runs.events(record.run_id, 0).await;
    let kinds: Vec<&str> = events.iter().map(|(_, kind)| kind.as_str()).collect();
    assert_eq!(
        kinds,
        [
            "run", "run", "state", "state", "task", "step", "task", "step", "task", "step", "state"
        ]
    );
    let tail = runs.events(record.run_id, 9).await;
    assert_eq!(
        tail,
        vec![(10, "step".to_owned()), (11, "state".to_owned())]
    );

    let context = &runs.fixture.context;
    let read = RunSnapshotOperation::new(&runs.fixture.alice, record.run_id);
    let snapshot = drive(read, context).await.unwrap();
    assert_eq!(snapshot.listed["echo"][0].state, RunState::Succeeded);
    let filter = TaskFilter {
        step: Some("echo".into()),
        state: Some(RunState::Succeeded),
    };
    let list = ListTasksOperation::new(&runs.fixture.alice, record.run_id, filter, (None, 10));
    let page = drive(list, context).await.unwrap();
    assert_eq!((page.total, page.items[0].task_id), (1, 1));
}

// A coordinator that broke off leaves the run for the next attempt, which replays the stored
// log; the last attempt leaves the run unknown and keeps the reason.
#[tokio::test]
async fn recovers_from_log() {
    let runs = runs().await;
    let record = runs.started().await;
    let Prepared::Ready(record) = runs.prepare(&record).await else {
        panic!("the run is prepared");
    };
    runs.host.script(log_calls());
    assert_eq!(runs.play(&record).await, None);
    let context = &runs.fixture.context;
    let again = AppendLogOperation::new(
        record.run_id,
        RunLogEntry::Change {
            seq: 1,
            change_json: json!({"task": 1}),
        },
    );
    drive(again, context).await.unwrap();

    let interrupt = InterruptRunOperation::new(record.run_id, false, "channel closed");
    assert_eq!(drive(interrupt, context).await, Ok(Interrupted::Retry));
    let Prepared::Ready(resumed) = runs.prepare(&record).await else {
        panic!("the next attempt starts");
    };
    assert_eq!(resumed.attempts, 2);
    let sent = runs.host.sent();
    let Some(HostToCoordinator::RunStart(start)) = sent.last() else {
        panic!("the next attempt starts the run again: {sent:?}");
    };
    let Some(HostToCoordinator::RunReplayPages { pages }) = sent.get(sent.len().saturating_sub(2))
    else {
        panic!("replay pages precede RunStart: {sent:?}");
    };
    assert_eq!(pages.len(), 1);
    assert_eq!(pages[0].entries.len(), 2);
    assert!(start.prior_log_pages.is_empty());
    assert_eq!(start.resume_lineage, None);

    // A new log line without a finished task is no progress, so this was the last attempt.
    let begin = RunLogEntry::Begin {
        run_start_json: json!({"run": "again"}),
    };
    let line = RunLogEntry::Change {
        seq: 2,
        change_json: json!({"task": 1}),
    };
    // The attempt begins the log again; the same start right after it is stored once.
    for entry in [begin.clone(), begin.clone(), line.clone()] {
        let append = AppendLogOperation::new(record.run_id, entry);
        drive(append, context).await.unwrap();
    }
    let log = LoadLogOperation::new(record.run_id);
    let log = drive(log, context).await.unwrap();
    assert_eq!(log[0].entries[2..], [begin, line]);
    let last = InterruptRunOperation::new(record.run_id, true, "channel closed");
    let ended = drive(last.since(Some(&resumed)), context).await;
    assert_eq!(ended, Ok(Interrupted::Exhausted));
    let after = drive(
        RunSnapshotOperation::new(&runs.fixture.alice, record.run_id),
        context,
    )
    .await
    .unwrap();
    assert_eq!(after.record.state, RunState::Unknown);
    let reason = "the coordinator ended without a result: channel closed";
    assert_eq!(after.record.error.as_deref(), Some(reason));
    let read = ReadEventsOperation::new(&runs.fixture.alice, record.run_id, 0, 100);
    let batch = drive(read, context).await.unwrap();
    let streamed = batch.events.last().expect("the state change is streamed");
    let payload: Value = serde_json::from_str(&streamed.payload_json).unwrap();
    assert_eq!(streamed.event_type, "state");
    assert_eq!(
        (payload["state"].as_str(), payload["error"].as_str()),
        (Some("unknown"), Some(reason))
    );
}

// An interrupted attempt ends on every close result, also one that finds no session or no
// coordinator, and refuses an answer that no close gives.
#[test]
fn interrupt_checks_close() {
    let mut record = sample_run();
    record.state = RunState::Succeeded;
    let row = record.to_bytes().unwrap();
    let reply = |answer: WorkflowAnswer| {
        let mut interrupt = InterruptRunOperation::new(record.run_id, false, "channel closed");
        assert!(matches!(interrupt.first(), Ok(Next::Call(IoCall::Read(_)))));
        let read = IoResult::Values(vec![Some(row.clone().into())]);
        assert!(matches!(
            interrupt.next(read),
            Ok(Next::Call(IoCall::Effect(_)))
        ));
        interrupt.next(IoResult::Event(Box::new(Event::Workflow(Box::new(answer)))))
    };
    let ended: Result<_, CatalogError> = Ok(Next::Then {
        output: Interrupted::Ended(RunState::Succeeded),
        calls: vec![super::run::wake_call(record.run_id)],
    });
    let gone = WorkflowError::UnknownSession(session_name(&record));
    for closed in [Ok(()), Err(gone), Err(WorkflowError::Unavailable)] {
        assert_eq!(reply(WorkflowAnswer::Closed(closed)), ended);
    }
    let others = [
        WorkflowAnswer::Sent(Ok(())),
        WorkflowAnswer::Received(Ok(None)),
        WorkflowAnswer::RunWoken,
    ];
    for other in others {
        let error = reply(other).unwrap_err();
        assert_eq!(error, unexpected("WorkflowAnswer::Closed"));
    }
}

// A delete stopped after its first page of child rows keeps the run, and a retry removes every
// child row, then the run row and its visitor index.
#[tokio::test]
async fn retries_interrupted_delete() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let queued = runs.started().await;
    let cancel = CancelRunOperation::new(&alice, queued.run_id, runs.serving());
    let mut record = drive(cancel, context).await.unwrap();
    record.applet = Some(AppletOrigin {
        applet_id: Ulid(7),
        outside_input: false,
        visitor: Some("visitor".into()),
    });
    let run_id = record.run_id;
    let index_key = record.visitor_index_key().unwrap();
    let run_row = record.to_bytes().unwrap();
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        run_key(run_id).to_vec(),
        run_row,
    )
    .await;
    write(context, APPLETS_KEYSPACE, index_key.to_vec(), vec![1]).await;
    // More task rows than one delete page holds, so the delete needs several pages.
    for task_id in 0..300 {
        let key = task_key(run_id, task_id).to_vec();
        write(context, WORKFLOW_TASK_KEYSPACE, key, vec![1]).await;
    }
    let spaces = [
        RUN_EVENT_KEYSPACE,
        RUN_LOG_KEYSPACE,
        WORKFLOW_CRATE_KEYSPACE,
    ];
    for space in spaces {
        let mut key = run_prefix(run_id).to_vec();
        key.push(1);
        write(context, space, key, vec![1]).await;
    }

    let stopped = FirstPage {
        delete: DeleteRunOperation::new(&alice, run_id),
        deletes: 0,
    };
    assert!(drive(stopped, context).await.is_err());
    let left = rows(context, WORKFLOW_TASK_KEYSPACE, run_prefix(run_id).to_vec()).await;
    assert!((1..300).contains(&left));
    assert_eq!(
        rows(context, WORKFLOW_RUN_KEYSPACE, run_key(run_id).to_vec()).await,
        1
    );
    assert_eq!(rows(context, APPLETS_KEYSPACE, index_key.to_vec()).await, 1);

    let retry = DeleteRunOperation::new(&alice, run_id);
    assert_eq!(drive(retry, context).await, Ok(()));
    for space in spaces
        .into_iter()
        .chain([WORKFLOW_TASK_KEYSPACE, WORKFLOW_RUN_KEYSPACE])
    {
        assert_eq!(rows(context, space, run_prefix(run_id).to_vec()).await, 0);
    }
    assert_eq!(rows(context, APPLETS_KEYSPACE, index_key.to_vec()).await, 0);
    let twice = DeleteRunOperation::new(&alice, run_id);
    assert_eq!(drive(twice, context).await, Err(CatalogError::NotFound));
}

/// A run delete that stops before its second delete call, like a restart after the first page.
#[derive(Debug, PartialEq)]
struct FirstPage {
    delete: DeleteRunOperation,
    deletes: usize,
}

impl Operation for FirstPage {
    type Output = ();
    type Error = CatalogError;

    fn transaction(&self) -> TransactionMode {
        self.delete.transaction()
    }

    fn first(&mut self) -> Result<Next<()>, CatalogError> {
        self.delete.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, CatalogError> {
        let next = self.delete.next(result)?;
        if matches!(next, Next::Call(IoCall::Delete(_))) {
            self.deletes += 1;
            if self.deletes > 1 {
                return Err(CatalogError::Storage("stopped".into()));
            }
        }
        Ok(next)
    }
}

/// The number of rows under `prefix` in `space`.
async fn rows(context: &DriverContext, space: &'static str, prefix: Vec<u8>) -> usize {
    let effect = StorageEffect::Iter {
        key_space: space,
        prefix: Some(prefix.into()),
        start: None,
        limit: 1000,
        txn_id: None,
    };
    match context.storage_handle.send_storage_effect(effect).await {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values.len(),
        other => panic!("unexpected iter: {other:?}"),
    }
}

// Cancel ends a run whose job never started, another one leaves it so, and delete waits for the end.
#[tokio::test]
async fn cancels_and_deletes() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let serving = runs.serving();
    let alice = runs.fixture.alice.clone();
    let queued = runs.started().await;
    let stranger = CancelRunOperation::new(&runs.fixture.stranger, queued.run_id, serving);
    assert_eq!(drive(stranger, context).await, Err(CatalogError::NotFound));
    let active = DeleteRunOperation::new(&alice, queued.run_id);
    assert!(matches!(
        drive(active, context).await,
        Err(CatalogError::Conflict(_))
    ));

    let cancel = CancelRunOperation::new(&alice, queued.run_id, serving);
    let cancelled = drive(cancel, context).await.unwrap();
    assert_eq!(cancelled.state, RunState::Cancelled);
    let again = CancelRunOperation::new(&alice, queued.run_id, serving);
    assert_eq!(drive(again, context).await, Ok(cancelled));

    let delete = DeleteRunOperation::new(&alice, queued.run_id);
    assert_eq!(drive(delete, context).await, Ok(()));
    let read = ReadEventsOperation::new(&alice, queued.run_id, 0, 10);
    assert_eq!(drive(read, context).await, Err(CatalogError::NotFound));
    let twice = DeleteRunOperation::new(&alice, queued.run_id);
    assert_eq!(drive(twice, context).await, Err(CatalogError::NotFound));
}

// Delete keeps an ended automation run while its firing is active, then removes it once it ends.
#[tokio::test]
async fn deletes_after_firing() {
    use aruna_core::automation::keys::active_key;
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::{AUTOMATION_RUNS_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
    use aruna_core::structs::execution::workflow_run::{AutomationOrigin, run_key};
    use aruna_runner::testing::{read_value, write_value};

    let runs = runs().await;
    let context = &runs.fixture.context;
    let store = &context.storage_handle;
    let alice = runs.fixture.alice.clone();
    let mut ended = runs.started().await;
    let firing_id = Ulid::from_bytes([91; 16]);
    let automation_id = Ulid::from_bytes([92; 16]);
    ended.state = RunState::Succeeded;
    ended.finished_at_ms = Some(100);
    ended.automation = Some(AutomationOrigin {
        automation_id,
        firing_id,
        stage: "run".into(),
        applet_id: None,
        visitor: None,
        outside_input: false,
        depth: 0,
    });
    let row = run_key(ended.run_id);
    write_value(
        store,
        WORKFLOW_RUN_KEYSPACE,
        row.clone(),
        ended.to_bytes().unwrap(),
    )
    .await;
    let active = active_key(firing_id);
    let firing = automation_id.to_bytes().to_vec();
    write_value(store, AUTOMATION_RUNS_KEYSPACE, active.clone(), firing).await;

    let events = rows(context, RUN_EVENT_KEYSPACE, row.to_vec()).await;
    assert!(events > 0);
    let held = DeleteRunOperation::new(&alice, ended.run_id);
    assert!(matches!(
        drive(held, context).await,
        Err(CatalogError::Conflict(_))
    ));
    let kept = read_value(store, WORKFLOW_RUN_KEYSPACE, row.to_vec()).await;
    assert!(kept.is_some(), "the firing still reads the run's outputs");
    assert_eq!(
        rows(context, RUN_EVENT_KEYSPACE, row.to_vec()).await,
        events
    );

    let finish = StorageEffect::Delete {
        key_space: AUTOMATION_RUNS_KEYSPACE,
        key: active,
        txn_id: None,
    };
    store.send_storage_effect(finish).await;
    let delete = DeleteRunOperation::new(&alice, ended.run_id);
    assert_eq!(drive(delete, context).await, Ok(()));
    assert_eq!(rows(context, RUN_EVENT_KEYSPACE, row.to_vec()).await, 0);
    assert!(
        read_value(store, WORKFLOW_RUN_KEYSPACE, row.to_vec())
            .await
            .is_none()
    );
}

// Cancelling a running run stops its child jobs that have not ended, as its creator.
#[tokio::test]
async fn cancels_children() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let record = runs.started().await;
    let Prepared::Ready(record) = runs.prepare(&record).await else {
        panic!("the run is prepared");
    };
    let mut child = changed_task(&record, RunState::Running);
    child.child_job_id = Some(JobId::from_bytes([7; 16]));
    let change = ChangeRunOperation::new(record.run_id, vec![RunChange::Task(Box::new(child))]);
    drive(change, context).await.unwrap();
    let cancel = CancelRunOperation::new(&runs.fixture.alice, record.run_id, runs.serving());
    let cancelled = drive(cancel, context).await.unwrap();
    assert!(matches!(
        cancelled.state,
        RunState::Cancelling | RunState::Cancelled
    ));
}

// A delete leaves a run's job alone. Once that job is cancelled, it finishes only a run cancel
// that was already given, which also stops the child job of its task.
#[tokio::test]
async fn cancels_for_job() {
    use crate::jobs::job::cancel::CancelOwnedOperation;
    use crate::jobs::job::delete::DeleteOwnedOperation;
    use crate::jobs::store::RunDelete;
    use crate::jobs::store::row_calls::{insert_job, read_job_record};
    use aruna_core::structs::execution::job::identity::JobState;
    use aruna_core::structs::execution::job::input::JobPayload;
    use aruna_core::structs::execution::job::local::JobRecord;

    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.user_id;
    let mut record = runs.started().await;
    let parent = run_job(&runs, &record).await.expect("the run's job");
    record = stored_run(&runs, record.run_id).await;
    record.local_only = true;
    record.provenance_crate = true;
    record.attempts = 1;
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        run_key(record.run_id).to_vec(),
        record.to_bytes().unwrap(),
    )
    .await;
    let child_id = JobId::from_bytes([7; 16]);
    let probe = JobPayload::Probe {
        steps: 1,
        step_sleep_ms: 0,
        fail_at: None,
        panic_at: None,
        cleanup_marker: None,
    };
    let local = JobRecord::new(child_id, probe, alice, runs.fixture.node, 1, 1, None);
    drive(insert_job(&local), context).await.unwrap();
    let mut task = changed_task(&record, RunState::Running);
    task.child_job_id = Some(child_id);
    let change = ChangeRunOperation::new(record.run_id, vec![RunChange::Task(Box::new(task))]);
    drive(change, context).await.unwrap();
    let delete = DeleteOwnedOperation::new(&runs.fixture.alice, parent, None, 5);
    let kept = drive(delete, context).await.unwrap();
    assert!(matches!(kept, RunDelete::Unfinished(_)), "{kept:?}");
    let owned = CancelOwnedOperation::new(alice, parent, 5);
    drive(owned, context).await.unwrap();
    let job = drive(read_job_record(parent), context).await.unwrap();
    let job = job.expect("the run's job");
    assert_eq!(job.state, JobState::Cancelled);

    let cancel = CancelRunOperation::for_job(&job).expect("a run");
    let refused = drive(cancel, context).await;
    assert!(matches!(refused, Err(CatalogError::Conflict(_))));
    let state = RunChange::State {
        state: RunState::Cancelling,
        error: None,
    };
    let change = ChangeRunOperation::new(record.run_id, vec![state]);
    drive(change, context).await.unwrap();
    let cancel = CancelRunOperation::for_job(&job).expect("a run");
    let ended = drive(cancel, context).await.unwrap();
    assert_eq!(ended.state, RunState::Cancelled);
    let stored = stored_run(&runs, record.run_id).await;
    assert_eq!(stored.state, RunState::Cancelled);
    // The run had started, so its end is handed on as its coordinator would have done.
    assert!(stored.provenance_status.is_some());
    let stopped = drive(read_job_record(child_id), context).await.unwrap();
    assert_eq!(stopped.map(|job| job.state), Some(JobState::Cancelled));
    assert_eq!(CancelRunOperation::for_job(&local), None);
}

// A cancel of a queued run's job through the jobs route ends the run cancelled and stops the
// child job of its task, as a run cancel does. A device run's child is a local job read back here.
// A caller whose session a policy refuses the run write is refused, and nothing changes.
#[tokio::test]
async fn cancels_through_job() {
    use super::cancel::CancelJobOperation;
    use crate::jobs::job::cancel::RoutedCancelOutcome;
    use crate::jobs::route::JobRouteError;
    use crate::jobs::store::row_calls::{insert_job, read_job_record};
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::structs::execution::job::identity::JobState;
    use aruna_core::structs::execution::job::input::JobPayload;
    use aruna_core::structs::execution::job::local::JobRecord;
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
    use aruna_runner::testing::read_value;

    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.user_id;
    let mut record = runs.started().await;
    let parent = run_job(&runs, &record).await.expect("the run's job");
    record = stored_run(&runs, record.run_id).await;
    record.local_only = true;
    record.provenance_crate = true;
    record.attempts = 1;
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        run_key(record.run_id).to_vec(),
        record.to_bytes().unwrap(),
    )
    .await;
    let child_id = JobId::from_bytes([7; 16]);
    let probe = JobPayload::Probe {
        steps: 1,
        step_sleep_ms: 0,
        fail_at: None,
        panic_at: None,
        cleanup_marker: None,
    };
    let local = JobRecord::new(child_id, probe, alice, runs.fixture.node, 1, 1, None);
    drive(insert_job(&local), context).await.unwrap();
    let mut task = changed_task(&record, RunState::Running);
    task.child_job_id = Some(child_id);
    let change = ChangeRunOperation::new(record.run_id, vec![RunChange::Task(Box::new(task))]);
    drive(change, context).await.unwrap();
    let key = record.realm_id.as_bytes().to_vec();
    let store = &context.storage_handle;
    let row = read_value(store, REALM_CONFIG_KEYSPACE, key.clone()).await;
    let mut config = RealmConfigDocument::from_bytes(&row.unwrap()).unwrap();
    config.request_policies.push(RequestPolicy {
        policy_id: Ulid::from_bytes([12; 16]),
        name: "no assistant workflow writes".into(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "permission == 'write' && request.session.kind == 'assistant'".into(),
        enabled: true,
    });
    let actor = Actor {
        node_id: runs.fixture.node,
        user_id: alice,
        realm_id: record.realm_id,
    };
    let bytes = config.to_bytes(&actor).unwrap();
    write(context, REALM_CONFIG_KEYSPACE, key, bytes).await;
    let caller = |kind| {
        let mut auth = runs.fixture.alice.clone();
        auth.session = Some(SessionRef {
            sid: "session".into(),
            kind,
            name: None,
            via: None,
        });
        auth
    };

    let refused = CancelJobOperation::new(&caller(SessionKind::Assistant), parent, None, None, 5);
    let answer = drive(refused, context).await;
    assert_eq!(answer, Err(JobRouteError::Forbidden));
    let kept = drive(read_job_record(parent), context).await.unwrap();
    let kept = kept.expect("the run's job");
    assert!(
        kept.state == JobState::Queued && !kept.cancel_requested,
        "{kept:?}"
    );
    let run = stored_run(&runs, record.run_id).await;
    assert_eq!(run.state, record.state);

    let cancel = CancelJobOperation::new(&caller(SessionKind::Portal), parent, None, None, 5);
    let report = drive(cancel, context).await.unwrap();
    let RoutedCancelOutcome::Requested(job) = &report.outcome else {
        panic!("the job cancel is recorded: {report:?}");
    };
    assert_eq!(job.state, JobState::Cancelled);
    let run = stored_run(&runs, record.run_id).await;
    assert_eq!(run.state, RunState::Cancelled);
    assert!(
        run.provenance_status.is_some(),
        "a run that had started is handed on"
    );
    let stopped = drive(read_job_record(child_id), context).await.unwrap();
    assert_eq!(stopped.map(|job| job.state), Some(JobState::Cancelled));
}

// A child that was not stopped is kept through the other stops, which include a cancelled task's
// child and skip a succeeded one: the cancel answers unavailable and leaves the run cancelling,
// even when its job already ended, so a repeated cancel stops the children again.
#[test]
fn keeps_failed_stop() {
    use super::RunTasksOperation;
    use crate::jobs::job::cancel::{CancelJobOutcome, CancelReport};
    use crate::jobs::job::reads::JobReadError;
    use crate::jobs::route::JobRouteError;

    let mut record = sample_run();
    record.parent_job_id = Some(JobId::from_bytes([8; 16]));
    let serving = (record.node_id, record.realm_id);
    let auth = super::creator_auth(&record);
    let mut cancel = CancelRunOperation::new(&auth, record.run_id, serving);
    assert!(matches!(cancel.first(), Ok(Next::Call(IoCall::Child(_)))));
    let access = crate::workflows::Access {
        read: true,
        write: true,
    };
    let marking = cancel.next(child(Ok::<_, CatalogError>((record.clone(), access))));
    assert!(matches!(marking, Ok(Next::Call(_))), "{marking:?}");
    record.state = RunState::Cancelling;
    let parent = cancel.next(child(Ok::<_, CatalogError>(record.clone())));
    assert!(
        matches!(parent, Ok(Next::Call(IoCall::Child(_)))),
        "{parent:?}"
    );
    let ended = CancelReport {
        outcome: CancelJobOutcome::NotFound,
        running: Vec::new(),
    };
    let tasks = cancel.next(child(Ok::<_, JobReadError>(ended)));
    let read = IoCall::child(RunTasksOperation::new(record.run_id));
    assert_eq!(tasks, Ok(Next::Call(read)));
    let children: Vec<WorkflowTaskRecord> = [
        (7, RunState::Cancelled),
        (8, RunState::Succeeded),
        (9, RunState::Running),
    ]
    .map(|(seed, state)| {
        let mut task = changed_task(&record, state);
        task.state = state;
        task.child_job_id = Some(JobId::from_bytes([seed; 16]));
        task
    })
    .into();
    let first = cancel.next(child(Ok::<_, CatalogError>(children)));
    assert!(
        matches!(first, Ok(Next::Call(IoCall::Child(_)))),
        "{first:?}"
    );
    let refused = Err::<Option<()>, _>(JobRouteError::Unavailable("down".into()));
    let second = cancel.next(child(refused));
    assert!(
        matches!(second, Ok(Next::Call(IoCall::Child(_)))),
        "{second:?}"
    );
    let answer = cancel.next(child(Ok::<Option<()>, JobRouteError>(Some(()))));
    assert!(
        matches!(answer, Err(CatalogError::Unavailable(_))),
        "{answer:?}"
    );
}

// Unknown, missing, and exhausted workflow runs never collapse into permanent Failed outcomes.
#[test]
fn undecided_outcomes_preserved() {
    use super::recover::interrupt_outcome;
    use super::run::{ended_outcome, prepared_outcome};
    use aruna_core::jobs::JobRunOutcome;

    let run_id = Ulid::from_bytes([9; 16]);
    assert!(matches!(
        ended_outcome(run_id, RunState::Unknown, None),
        JobRunOutcome::Undecided(_)
    ));
    assert!(matches!(
        ended_outcome(run_id, RunState::Running, None),
        JobRunOutcome::Undecided(_)
    ));
    assert!(matches!(
        prepared_outcome(run_id, Prepared::Missing),
        Err(JobRunOutcome::Undecided(_))
    ));
    assert!(matches!(
        interrupt_outcome(run_id, Ok(Interrupted::Exhausted), "lost".into()),
        JobRunOutcome::Undecided(_)
    ));
    // A stopped run whose child tasks were not all stopped stays cancelling, its job undecided.
    let unstopped = RunFinishedPayload {
        success: false,
        error: None,
        retryable: true,
        stopped: true,
        final_summary_json: json!({}),
    };
    assert_eq!(super::run::finished_state(&unstopped), RunState::Cancelling);
    assert!(matches!(
        ended_outcome(run_id, RunState::Cancelling, None),
        JobRunOutcome::Undecided(_)
    ));
    assert!(matches!(
        ended_outcome(run_id, RunState::Failed, Some("task failed".into())),
        JobRunOutcome::Failed(err)
            if err.kind == aruna_core::structs::execution::job::local::JobErrorKind::Permanent
    ));
}

// Behind the start fence a run claims no attempt and opens no coordinator; its job waits.
#[tokio::test]
async fn fenced_run_waits() {
    use super::run::prepared_outcome;
    use aruna_core::jobs::JobRunOutcome;
    use aruna_core::keyspaces::COMPUTE_DEPARTURE_KEYSPACE;
    use aruna_core::node::state::START_FENCE_KEY;

    let runs = runs().await;
    let record = runs.started().await;
    let fence = START_FENCE_KEY.to_vec();
    write(
        &runs.fixture.context,
        COMPUTE_DEPARTURE_KEYSPACE,
        fence,
        Vec::new(),
    )
    .await;
    assert_eq!(runs.prepare(&record).await, Prepared::Fenced);
    assert!(runs.host.sessions().0.is_empty(), "no coordinator opened");
    let outcome = prepared_outcome(record.run_id, Prepared::Fenced);
    let recheck = crate::jobs::fence::FENCE_RECHECK;
    assert!(matches!(outcome, Err(JobRunOutcome::DeferredFor(_, wait)) if wait == recheck));
}

// A fault of the host or the coordinator, such as a storage outage while outputs are delivered,
// leaves the run without a verdict and its job undecided; a workflow failure stays permanent.
#[tokio::test]
async fn retryable_end_undecided() {
    use super::run::finish_outcome;
    use aruna_core::jobs::JobRunOutcome;
    use aruna_core::structs::execution::job::local::JobErrorKind;

    for (retryable, state) in [(true, RunState::Unknown), (false, RunState::Failed)] {
        let runs = runs().await;
        let record = runs.started().await;
        let Prepared::Ready(record) = runs.prepare(&record).await else {
            panic!("the run is prepared");
        };
        let error = "internal failure: storage write failed".to_owned();
        runs.host
            .script(vec![CoordinatorToHost::RunFinished(RunFinishedPayload {
                success: false,
                error: Some(error.clone()),
                retryable,
                stopped: false,
                final_summary_json: json!({}),
            })]);
        let ended = runs.play(&record).await.expect("the run ends");
        assert_eq!(ended.state, state);
        // A job attempt after a failed finalize opens no coordinator and runs nothing again.
        let opened = runs.host.sessions().0.len();
        assert_eq!(runs.prepare(&ended).await, Prepared::Ended(state));
        assert_eq!(runs.host.sessions().0.len(), opened);
        let outcome = finish_outcome(record.run_id, Ok(ended), Some(error.clone()));
        let job = match (retryable, outcome) {
            (true, JobRunOutcome::Undecided(job)) => {
                (job.kind == JobErrorKind::Retryable).then_some(job)
            }
            (false, JobRunOutcome::Failed(job)) => {
                (job.kind == JobErrorKind::Permanent).then_some(job)
            }
            _ => None,
        };
        assert_eq!(
            job.map(|job| job.message),
            Some(error),
            "retryable: {retryable}"
        );
    }
}

pub(super) fn changed_task(record: &WorkflowRunRecord, state: RunState) -> WorkflowTaskRecord {
    super::run::changed_task(
        record.run_id,
        &TaskChange {
            task_id: 7,
            name: "echo-7-1".into(),
            step: "echo".into(),
            state: match state {
                RunState::Running => TaskState::Started,
                _ => TaskState::Requested,
            },
            attempt: Some(1),
            time_ms: 1,
            started_ms: None,
            ended_ms: None,
            cached: false,
            exit_code: None,
            error: None,
        },
    )
}

// Two ends of a run may publish its crate; an id that comes after a failed one names no document.
#[test]
fn late_crate_unlinked() {
    let mut run = sample_run();
    run.state = RunState::Succeeded;
    run.provenance_crate = true;
    run.provenance_status = Some("failed".into());
    let claim = RunChange::CrateId(Ulid::from_bytes([7; 16]));
    super::change_run(&mut run, claim, 1, &mut Vec::new()).unwrap();
    assert_eq!(run.crate_document(), None);
}

pub(super) fn sample_run() -> WorkflowRunRecord {
    WorkflowRunRecord {
        run_id: Ulid::from_bytes([3; 16]),
        realm_id: aruna_core::structs::identity::realm::RealmId([5; 32]),
        group_id: Ulid::from_bytes([10; 16]),
        workflow_id: Ulid::from_bytes([4; 16]),
        workflow_name: "hello".into(),
        version: 1,
        lineage: Ulid::from_bytes([3; 16]),
        state: RunState::Running,
        node_id: aruna_ops_identity::testing::node(3),
        created_by: aruna_core::user::id::UserId::default(),
        created_at_ms: 1,
        finished_at_ms: None,
        error: None,
        values_json: "{}".into(),
        inputs_json: None,
        output: Some(RunOutput {
            bucket: "results".into(),
            prefix: "hello".into(),
            node_id: None,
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
        attempts: 1,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: Default::default(),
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
    }
}

pub(super) fn start_task() -> StartTask {
    StartTask {
        task_key_seed: "{\"command\":\"echo hi\"}".into(),
        step_id: "echo".into(),
        task_id: Some(7),
        attempt: 1,
        name: "run-7-1".into(),
        spec_json: json!({}),
        command_wrapper_bytes: b"#!/bin/sh\necho hi\n".to_vec(),
        folders: TaskFolders {
            work: "/uwe/work".into(),
            control: "/uwe/control".into(),
            home: "/uwe/home".into(),
        },
        image: Some("debian:stable-slim".into()),
        resources: TaskResources {
            cpus: 2,
            ..TaskResources::default()
        },
        site: None,
        network_allowed: false,
        direct_inputs: vec![DirectInput {
            path: "in.txt".into(),
            address: format!("aruna://reads/a.txt?version={}", Ulid::from_bytes([8; 16])),
            digest: "sha256:00".into(),
            size: 3,
            executable: false,
            aruna_id: None,
            endpoints: Vec::new(),
        }],
        staged_files: vec![StagedFile {
            path: "script.py".into(),
            address: Some("aruna-staging://run-7-1/0".into()),
            directory: false,
            executable: true,
            size: 4,
        }],
        expected_outputs: Vec::new(),
        secret_placeholders: Vec::new(),
        step_settings: None,
        saved_results: SavedResults::Use,
    }
}

pub(super) fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

pub(super) fn ingress() -> IngressNode {
    let node = aruna_ops_identity::testing::node(3);
    IngressNode {
        local: node,
        realm_id: aruna_core::structs::identity::realm::RealmId([5; 32]),
        now_ms: 1,
        fresh: BTreeMap::new(),
    }
}

// The child spec carries the reserved tags, the wrapper as an inline file, the inputs by their
// exact versions and the attempt's folders as outputs in the run's area.
#[test]
fn builds_child_spec() {
    let run = sample_run();
    let request = start_task();
    let key = task_key_of(&request.task_key_seed);
    let spec = task_spec(&run, &request, &key).unwrap();
    assert_eq!(spec.tags[WORKFLOW_RUN_TAG], run.run_id.to_string());
    assert_eq!(spec.tags[WORKFLOW_TASK_TAG], key);
    assert_eq!(node_tag(&spec.tags), Some(WORKFLOW_CONTROL_TAG));
    assert_eq!(
        spec.entrypoint,
        Some(vec!["/bin/sh".into(), "/uwe/task.sh".into()])
    );
    assert!(spec.inputs[0].source.is_inline());
    let InputSource::S3 {
        bucket,
        key: object,
        version_id,
    } = &spec.inputs[1].source
    else {
        panic!("a direct input names its object");
    };
    assert_eq!((bucket.as_str(), object.as_str()), ("reads", "a.txt"));
    assert!(version_id.is_some());
    let (_, area) = area_of(&run).unwrap();
    assert_eq!(area, format!("hello/.uwe/runs/{}/", run.run_id));
    let InputSource::S3 { key: staged, .. } = &spec.inputs[2].source else {
        panic!("a staged file lands in the area");
    };
    assert_eq!(*staged, format!("{area}staging/run-7-1/0"));
    assert_eq!(spec.file_outputs.len(), 2);
    assert_eq!(spec.resources.cpu_cores, Some(2));
    assert_eq!(
        child_key(run.run_id, &key, 7, 1),
        child_key(run.run_id, &key, 7, 1)
    );
    assert_ne!(
        child_key(run.run_id, &key, 7, 1),
        child_key(run.run_id, &key, 7, 2)
    );
    assert!(resolve(&run, "ftp://x/y").is_err());
    assert!(resolve(&run, "aruna-staging://../x").is_err());
}

// Inline inputs are for plugin and workflow tasks only.
#[test]
fn inline_needs_tag() {
    let run = sample_run();
    let mut spec = task_spec(&run, &start_task(), "key").unwrap();
    let checked = crate::jobs::submit::execution::validate_execution(
        &mut spec.clone(),
        WorkspaceMode::None,
        None,
    );
    assert!(checked.is_ok(), "{checked:?}");
    spec.tags.clear();
    spec.inputs.push(InputSelection {
        source: InputSource::Inline { bytes: vec![1] },
        source_node_id: None,
        dest_key: "/x".into(),
        mode: InputMode::Snapshot,
        container_path: Some("/x".into()),
        name: None,
        description: None,
    });
    let refused =
        crate::jobs::submit::execution::validate_execution(&mut spec, WorkspaceMode::None, None);
    assert!(matches!(refused, Err(SubmitJobError::InvalidWorkspace(_))));
}

// An attempt whose child a former attempt of this node submitted adopts it and never submits.
#[test]
fn adopts_stored_child() {
    let run = sample_run();
    let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
    task.stamp(5);
    assert!(matches!(task.first(), Ok(Next::Call(IoCall::Read(_)))));
    let job_id = JobId::from_bytes([9; 16]);
    let mut stored = changed_task(&run, RunState::Running);
    stored.child_job_id = Some(job_id);
    stored.task_key = task_key_of(&start_task().task_key_seed);
    let value = stored.to_bytes().unwrap();
    let poll = task
        .next(IoResult::Values(vec![Some(value.into())]))
        .unwrap();
    let read = FamilyProjectionOperation::new(job_id, 5).for_reader(run.created_by);
    assert_eq!(poll, Next::Call(IoCall::child(read)));
    let unseen = task
        .next(child(Ok::<
            Option<FamilyView>,
            crate::jobs::route::JobRouteError,
        >(None)))
        .unwrap();
    assert_eq!(unseen, Next::Call(IoCall::Delay(POLL_DELAY)));
}

// A retry after its child was not run leaves that child behind: the coordinator's report of the
// new attempt keeps no child id, so the attempt looks up the cache on its way to its own child.
#[test]
fn retry_drops_child() {
    let run = sample_run();
    let mut failed = changed_task(&run, RunState::Queued);
    failed.state = RunState::Failed;
    failed.child_job_id = Some(JobId::from_bytes([9; 16]));
    let mut started = changed_task(&run, RunState::Running);
    started.attempt = 2;
    let mut merge = ChangeRunOperation::new(run.run_id, vec![RunChange::Task(Box::new(started))]);
    assert!(matches!(merge.first(), Ok(Next::Call(IoCall::Read(_)))));
    let rows = vec![
        Some(run.to_bytes().unwrap().into()),
        Some(failed.to_bytes().unwrap().into()),
    ];
    let Ok(Next::Call(IoCall::Write(writes))) = merge.next(IoResult::Values(rows)) else {
        panic!("the new attempt is stored");
    };
    let (_, _, row) = (writes.iter())
        .find(|(space, _, _)| *space == WORKFLOW_TASK_KEYSPACE)
        .expect("task row");
    let stored = WorkflowTaskRecord::from_bytes(row).unwrap();
    assert_eq!((stored.attempt, stored.child_job_id), (2, None));

    let mut request = start_task();
    request.attempt = 2;
    let key = task_key_of(&request.task_key_seed);
    let scope = super::cache::task_scope(&run, &request);
    let lookup = super::cache::LookupCacheOperation::new(&run, scope, &key).waiting(waiting_key(
        run.run_id,
        run.attempts,
        7,
        1,
    ));
    let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(request));
    assert!(matches!(task.first(), Ok(Next::Call(IoCall::Read(_)))));
    let value = stored.to_bytes().unwrap();
    let next = task.next(IoResult::Values(vec![Some(value.into())]));
    assert_eq!(next, Ok(Next::Call(IoCall::child(lookup))));
}

/// Answers for each input of a task that this node coordinates it, up to the encryption check.
fn inputs_here(task: &mut RunTaskOperation, mut next: Next<HostRpcResult>) -> Next<HostRpcResult> {
    while matches!(next, Next::Call(IoCall::Child(_))) {
        let here = child(Ok::<_, CatalogError>(super::remote::PartAnswer::Here));
        next = task.next(here).unwrap();
    }
    next
}

// A child refused for quota waits and is sent again, with its view as it was when the members
// cannot be read; a plan conflict names the child to adopt.
#[test]
fn waits_for_quota() {
    use aruna_ops_identity::document_repository::GetConfigError;

    let run = sample_run();
    let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
    task.stamp(5);
    task.first().unwrap();
    let lookup = task.next(IoResult::Values(vec![None])).unwrap();
    assert!(matches!(lookup, Next::Call(IoCall::Child(_))));
    let miss = Ok::<Option<super::cache::CacheHit>, CatalogError>(None);
    let queued = task.next(child(miss)).unwrap();
    assert!(matches!(queued, Next::Call(IoCall::Child(_))));
    let check = task.next(child(Ok::<_, CatalogError>(run.clone())));
    let check = inputs_here(&mut task, check.unwrap());
    assert!(matches!(check, Next::Call(IoCall::Read(_))));
    let submit = task.next(IoResult::Values(vec![None])).unwrap();
    assert!(matches!(submit, Next::Call(IoCall::Child(_))));
    let denied = QuotaDenied {
        scope: QuotaScope::Group,
        dimension: QuotaDimension::CpuCores,
        observed: 8,
        requested: 2,
        limit: 8,
    };
    let refused: Result<AcceptedSubmission, SubmitJobError> = Err(denied.into());
    let wait = task.next(child(refused)).unwrap();
    assert!(matches!(wait, Next::Call(IoCall::Delay(_))));
    let members = task.next(IoResult::Woke).unwrap();
    assert!(matches!(members, Next::Call(IoCall::Child(_))));
    let unread = Err::<RealmConfigDocument, _>(GetConfigError::DocumentNotFound);
    let recheck = task.next(child(unread));
    let recheck = inputs_here(&mut task, recheck.unwrap());
    assert!(matches!(recheck, Next::Call(IoCall::Read(_))));
    let again = task.next(IoResult::Values(vec![None])).unwrap();
    assert!(matches!(again, Next::Call(IoCall::Child(_))));
    let existing = JobId::from_bytes([9; 16]);
    let conflict: Result<AcceptedSubmission, SubmitJobError> =
        Err(SubmitJobError::JobPlanConflict {
            existing_job_id: existing,
        });
    assert!(matches!(
        task.next(child(conflict)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let poll = task
        .next(child(Ok::<_, CatalogError>(run.clone())))
        .unwrap();
    let read = FamilyProjectionOperation::new(existing, 5).for_reader(run.created_by);
    assert_eq!(poll, Next::Call(IoCall::child(read)));
}

// Upload chunks stream in seq order until EOF, enforcing the declared size and the order.
#[test]
fn collects_uploads() {
    let mut uploads = Uploads::default();
    uploads.open(4, 3);
    let id = super::run::upload_id(4);
    assert_eq!(
        uploads.chunk(&id, 0, b"ab".to_vec(), false),
        Chunk::Forward {
            seq: 0,
            bytes: b"ab".to_vec(),
        }
    );
    assert_eq!(
        uploads.chunk(&id, 1, b"c".to_vec(), true),
        Chunk::Finish {
            seq: 1,
            bytes: b"c".to_vec(),
        }
    );
    assert!(matches!(
        uploads.chunk(&id, 2, Vec::new(), true),
        Chunk::Answer(HostRpcResult::Failed(_))
    ));

    // A repeated or skipped chunk sequence aborts the open upload.
    uploads.open(5, 3);
    let dup = super::run::upload_id(5);
    assert!(matches!(
        uploads.chunk(&dup, 0, b"a".to_vec(), false),
        Chunk::Forward { seq: 0, .. }
    ));
    assert!(matches!(
        uploads.chunk(&dup, 0, b"b".to_vec(), false),
        Chunk::Abort(aruna_workflow_contract::ContractError::Invalid { .. })
    ));
    assert!(matches!(
        uploads.chunk(&dup, 1, b"c".to_vec(), true),
        Chunk::Answer(HostRpcResult::Failed(_))
    ));

    // More bytes than declared abort the upload.
    uploads.open(6, 4);
    let capped = super::run::upload_id(6);
    assert!(matches!(
        uploads.chunk(&capped, 0, b"123".to_vec(), false),
        Chunk::Forward { seq: 0, .. }
    ));
    assert!(matches!(
        uploads.chunk(&capped, 1, b"45".to_vec(), true),
        Chunk::Abort(aruna_workflow_contract::ContractError::Invalid { .. })
    ));
}

// A session step takes only the answer kind of its own effect. A failure of that effect stays a
// coordinator error, and an answer of another kind is refused.
#[test]
fn session_checks_answer() {
    let reply = |mut session: SessionOperation, answer: WorkflowAnswer| {
        assert!(matches!(session.first(), Ok(Next::Call(IoCall::Effect(_)))));
        session.next(IoResult::Event(Box::new(Event::Workflow(Box::new(answer)))))
    };
    let name = || session_name(&sample_run());
    let receive = || SessionOperation::receive(name());
    let send = || SessionOperation::send(name(), HostToCoordinator::Shutdown);
    let close = || SessionOperation::close(name());

    let frame = event(1, task(TaskState::Started, None));
    let received = WorkflowAnswer::Received(Ok(Some(frame.clone())));
    assert_eq!(reply(receive(), received), Ok(Next::Done(Some(frame))));
    let ended = WorkflowAnswer::Received(Ok(None));
    assert_eq!(reply(receive(), ended), Ok(Next::Done(None)));
    let sent = WorkflowAnswer::Sent(Ok(()));
    assert_eq!(reply(send(), sent), Ok(Next::Done(None)));
    let closed = WorkflowAnswer::Closed(Ok(()));
    assert_eq!(reply(close(), closed), Ok(Next::Done(None)));
    let gone = WorkflowError::UnknownSession(name());
    let failed = WorkflowAnswer::Closed(Err(gone.clone()));
    assert_eq!(reply(close(), failed), Err(CatalogError::Coordinator(gone)));
    let crashed = WorkflowError::Crashed("channel broke".to_string());
    let failed = WorkflowAnswer::Received(Err(crashed.clone()));
    let error = reply(receive(), failed);
    assert_eq!(error, Err(CatalogError::Coordinator(crashed)));
    let late = WorkflowError::Timeout { seconds: 30 };
    let failed = WorkflowAnswer::Sent(Err(late.clone()));
    let error = reply(send(), failed);
    assert_eq!(error, Err(CatalogError::Coordinator(late)));

    let sent = WorkflowAnswer::Sent(Ok(()));
    let error = reply(receive(), sent).unwrap_err();
    assert_eq!(error, unexpected("WorkflowAnswer::Received"));
    let ended = WorkflowAnswer::Received(Ok(None));
    let error = reply(send(), ended).unwrap_err();
    assert_eq!(error, unexpected("WorkflowAnswer::Sent"));
    let opened = WorkflowAnswer::Opened(Ok(()));
    let error = reply(close(), opened).unwrap_err();
    assert_eq!(error, unexpected("WorkflowAnswer::Closed"));
    let error = reply(receive(), WorkflowAnswer::RunWoken).unwrap_err();
    assert_eq!(error, unexpected("WorkflowAnswer::Received"));
}

// A stale report of a task never replaces a newer one, and the tails read back by offset.
#[tokio::test]
async fn keeps_newest_attempt() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let record = runs.started().await;
    let mut done = changed_task(&record, RunState::Running);
    done.state = RunState::Succeeded;
    done.stdout_tail = b"hello world".to_vec();
    done.child_job_id = Some(JobId::from_bytes([7; 16]));
    let late = changed_task(&record, RunState::Running);
    let changes = vec![RunChange::Task(Box::new(done))];
    drive(ChangeRunOperation::new(record.run_id, changes), context)
        .await
        .unwrap();
    let changes = vec![RunChange::Task(Box::new(late))];
    let changed = drive(ChangeRunOperation::new(record.run_id, changes), context)
        .await
        .unwrap();
    assert_eq!(
        (changed.steps[0].succeeded, changed.steps[0].running),
        (1, 0)
    );
    // The engine may spell the step in another way than the child job; the task counts once.
    let mut respelled = changed_task(&record, RunState::Running);
    respelled.state = RunState::Succeeded;
    respelled.step = "echo:other".into();
    let changes = vec![RunChange::Task(Box::new(respelled))];
    let changed = drive(ChangeRunOperation::new(record.run_id, changes), context)
        .await
        .unwrap();
    let counts: Vec<_> = changed.steps.iter().map(|step| step.succeeded).collect();
    assert_eq!(counts, [1]);
    let read = super::reads::GetTaskOperation::new(&runs.fixture.alice, record.run_id, 7);
    let stored = drive(read, context).await.unwrap();
    assert_eq!(stored.state, RunState::Succeeded);
    let chunk = log_chunk(
        &stored,
        aruna_workflow_contract::message::LogStream::Stdout,
        6,
    );
    assert_eq!(
        (chunk.text.as_str(), chunk.next_offset, chunk.complete),
        ("world", 11, true)
    );
}

// A path-restricted token starts a run only with the exact workflow marker, and never names an
// input of another node, which would be staged later as the unrestricted creator.
#[tokio::test]
async fn restricted_needs_marker() {
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::blob::bucket_permission_path;

    let runs = runs().await;
    let (realm_id, group) = (runs.fixture.alice.realm_id, runs.fixture.group_a);
    let results = bucket_permission_path(realm_id, group, runs.fixture.node, "results");
    let restricted = |patterns: Vec<String>| {
        let mut auth = runs.fixture.alice.clone();
        let restrictions = (patterns.into_iter())
            .map(|pattern| PathRestriction {
                pattern,
                permission: Permission::WRITE,
            })
            .collect();
        auth.path_restrictions = Some(restrictions);
        auth
    };
    let request = || runs.request(None, json!({"message": "Hola"}));
    let folder_only = restricted(vec![format!("{results}/**")]);
    let refused = runs.start(&folder_only, request()).await;
    assert_eq!(refused.unwrap_err(), CatalogError::NotFound);

    let marked = restricted(vec![
        crate::workflows::workflow_path(realm_id, group),
        format!("{results}/**"),
    ]);
    let admitted = runs.start(&marked, request()).await;
    assert!(admitted.is_ok(), "{admitted:?}");

    let mut remote = request();
    remote.inputs.push(super::admit::PinnedInput {
        name: "reads".into(),
        bucket: "results".into(),
        key: "reads.fastq".into(),
        version_id: Ulid::from_bytes([4; 16]),
        source_node_id: Some(aruna_ops_identity::testing::node(8)),
    });
    let elsewhere = runs.start(&marked, remote).await;
    assert_eq!(elsewhere.unwrap_err(), CatalogError::Forbidden);
}

// Secret bindings flow from admission to coordinator start and child task spec; unbound or
// reserved names and restricted tokens are refused.
#[tokio::test]
async fn binds_workflow_secrets() {
    use aruna_core::secrets::SecretName;
    use aruna_core::structs::execution::job::input::parse_workflow_secrets;
    use aruna_core::structs::execution::workflow_run::{
        WorkflowSecretBinding, WorkflowSecretScope,
    };
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_workflow_contract::host::SecretPlaceholder;

    let runs = runs().await;
    let binding = |scope, name: &str| WorkflowSecretBinding {
        scope,
        name: SecretName::try_from(name.to_string()).unwrap(),
        field: None,
    };
    let mut bad = runs.request(None, json!({}));
    bad.secrets.insert(
        "ARUNA_TOKEN".into(),
        binding(WorkflowSecretScope::User, "tok"),
    );
    assert!(matches!(
        runs.start(&runs.fixture.alice, bad).await,
        Err(CatalogError::Invalid(_))
    ));

    let mut req = runs.request(None, json!({}));
    req.secrets
        .insert("API_KEY".into(), binding(WorkflowSecretScope::User, "tok"));
    let mut restricted = runs.fixture.alice.clone();
    restricted.path_restrictions = Some(vec![PathRestriction {
        pattern: "/**".into(),
        permission: Permission::WRITE,
    }]);
    assert_eq!(
        runs.start(&restricted, req.clone()).await.unwrap_err(),
        CatalogError::Forbidden
    );

    let admitted = runs.start(&runs.fixture.alice, req).await.unwrap().record;
    assert!(matches!(runs.prepare(&admitted).await, Prepared::Ready(_)));
    let sent = runs.host.sent();
    let Some(HostToCoordinator::RunStart(start)) = sent.first() else {
        panic!("expected RunStart, got {sent:?}");
    };
    assert!(start.network_isolated);
    assert_eq!(start.secret_names, ["API_KEY"]);

    let mut task = start_task();
    task.secret_placeholders.push(SecretPlaceholder {
        name: "API_KEY".into(),
        placeholder: "__ARUNA_SECRET_x_API_KEY__".into(),
        env_name: Some("MY_KEY".into()),
    });
    let spec = task_spec(&admitted, &task, "k").unwrap();
    let parsed = parse_workflow_secrets(&spec.tags).unwrap();
    assert_eq!(parsed["MY_KEY"].name.as_str(), "tok");
    assert_eq!(parsed["MY_KEY"].scope, WorkflowSecretScope::User);

    let mut unbound = start_task();
    unbound.secret_placeholders.push(SecretPlaceholder {
        name: "OTHER".into(),
        placeholder: "__ARUNA_SECRET_x_OTHER__".into(),
        env_name: None,
    });
    assert!(task_spec(&admitted, &unbound, "k").is_err());
}

// Remote pins in `values` or `inputs` require a bearer token on new runs and refresh expired
// grants on repeat instead of reusing stale grants.
#[tokio::test]
async fn refreshes_remote_grants() {
    use aruna_core::id::NodeId;
    use aruna_core::metadata::AuthToken;
    use aruna_core::structs::execution::job::family::SubmissionId;
    use aruna_core::structs::execution::job::input::{
        CapturedInput, InputContent, InputMode, InputSelection, InputSource,
    };
    use aruna_core::structs::execution::workflow_run::PrecapturedInput;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNode, RealmNodeKind};
    use aruna_core::structs::storage::read_grant::{GrantScope, ReadGrant};
    use aruna_core::structs::storage::replication::VersionedObjectArn;

    let runs = runs().await;
    let realm_id = runs.fixture.alice.realm_id;
    let group_id = runs.fixture.group_a;
    let peer: NodeId = aruna_ops_identity::testing::node(8);
    let mut cfg = RealmConfigDocument::new(realm_id, Vec::new(), 1);
    cfg.nodes.push(RealmNode {
        node_id: runs.fixture.node.to_string(),
        kind: RealmNodeKind::Server,
    });
    cfg.nodes.push(RealmNode {
        node_id: peer.to_string(),
        kind: RealmNodeKind::Server,
    });
    let ver = Ulid::from_bytes([6; 16]);
    let mut req = runs.request(
        None,
        json!({"file": format!("aruna://data/f.bin?version={ver}&node={peer}")}),
    );
    // New run with remote file-valued parameter and no bearer token is rejected at admission.
    let mut no_bearer = StartRunOperation::new(&runs.fixture.alice, runs.serving(), req.clone());
    no_bearer.stamp(10_000);
    assert!(matches!(
        no_bearer.queue_remote(&cfg, false),
        Err(CatalogError::Invalid(_))
    ));

    // With a bearer token, an expired grant is dropped and queued for refresh from the holder.
    let expired_grant = ReadGrant {
        realm_id,
        issuer: peer,
        submission_id: SubmissionId([1; 32]),
        user_id: runs.fixture.alice.user_id,
        restrictions: None,
        scope: GrantScope::Version(VersionedObjectArn {
            realm_id,
            node_id: peer,
            bucket: "data".into(),
            key: "f.bin".into(),
            version: ver,
        }),
        operations: vec!["s3.GetObject".into()],
        expires_at: 5,
        session: None,
    }
    .sign(&iroh::SecretKey::from_bytes(&[8; 32]))
    .unwrap();
    let selection = InputSelection {
        source: InputSource::S3 {
            bucket: "data".into(),
            key: "f.bin".into(),
            version_id: Some(ver.to_string()),
        },
        source_node_id: Some(peer),
        dest_key: "data/f.bin".into(),
        mode: InputMode::Snapshot,
        container_path: Some("/data/f.bin".into()),
        name: None,
        description: None,
    };
    let stale = PrecapturedInput {
        pin_node_id: peer,
        pin_bucket: "data".into(),
        pin_key: "f.bin".into(),
        pin_version_id: ver,
        resolved: selection,
        captured: CapturedInput {
            destination_key: "data/f.bin".into(),
            source_node_id: peer,
            version_id: ver,
            content: InputContent::Reference {
                etag: None,
                range_bound: false,
            },
            bytes: 10,
            policies: Vec::new(),
            source_group_id: group_id,
            public: false,
            link: None,
            source_pin: None,
            served_by: None,
            database: None,
            releases: Vec::new(),
            releases_complete: false,
            grant: Some(expired_grant),
        },
    };
    let bearer = Some(AuthToken::bearer("fresh-token").unwrap());
    let mut refresh = StartRunOperation::new(&runs.fixture.alice, runs.serving(), req.clone())
        .with_token(bearer)
        .with_captured(vec![stale]);
    refresh.stamp(10_000);
    refresh.queue_remote(&cfg, false).unwrap();
    assert!(refresh.captured.is_empty(), "expired grant must be dropped");
    assert_eq!(refresh.remote.get(&peer).map(Vec::len), Some(1));

    // Fresh grant is reused without re-queuing.
    let mut fresh_grant = ReadGrant {
        realm_id,
        issuer: peer,
        submission_id: SubmissionId([1; 32]),
        user_id: runs.fixture.alice.user_id,
        restrictions: None,
        scope: GrantScope::Version(VersionedObjectArn {
            realm_id,
            node_id: peer,
            bucket: "data".into(),
            key: "f.bin".into(),
            version: ver,
        }),
        operations: vec!["s3.GetObject".into()],
        expires_at: 999,
        session: None,
    }
    .sign(&iroh::SecretKey::from_bytes(&[8; 32]))
    .unwrap();
    let mut reused = PrecapturedInput {
        pin_node_id: peer,
        pin_bucket: "data".into(),
        pin_key: "f.bin".into(),
        pin_version_id: ver,
        resolved: InputSelection {
            source: InputSource::S3 {
                bucket: "data".into(),
                key: "f.bin".into(),
                version_id: Some(ver.to_string()),
            },
            source_node_id: Some(peer),
            dest_key: "data/f.bin".into(),
            mode: InputMode::Snapshot,
            container_path: Some("/data/f.bin".into()),
            name: None,
            description: None,
        },
        captured: CapturedInput {
            destination_key: "data/f.bin".into(),
            source_node_id: peer,
            version_id: ver,
            content: InputContent::Reference {
                etag: None,
                range_bound: false,
            },
            bytes: 10,
            policies: Vec::new(),
            source_group_id: group_id,
            public: false,
            link: None,
            source_pin: None,
            served_by: None,
            database: None,
            releases: Vec::new(),
            releases_complete: false,
            grant: Some(fresh_grant.clone()),
        },
    };
    fresh_grant.grant.expires_at = 999;
    reused.captured.grant = Some(fresh_grant);
    req.values = json!({"file": format!("s3://data/f.bin?version={ver}&node={peer}")});
    let mut keep = StartRunOperation::new(&runs.fixture.alice, runs.serving(), req)
        .with_captured(vec![reused]);
    keep.stamp(10_000);
    keep.queue_remote(&cfg, false).unwrap();
    assert_eq!(keep.captured.len(), 1);
    assert!(keep.remote.is_empty());
}

// Workflow addresses encode `?`, `%`, and `#` in object keys so pinned inputs and data calls
// round-trip special prefixes losslessly while still refusing encoded `..` traversal.
#[tokio::test]
async fn round_trips_addresses() {
    let runs = runs().await;
    let mut record = runs.started().await;
    let peer = aruna_ops_identity::testing::node(9);
    let ver = Ulid::from_bytes([33; 16]);
    let key = "team\\west?/a?b%25#1/file.txt";
    record.inputs_json = Some(
        json!({
            "local": {
                "bucket": "results",
                "key": key,
                "version_id": ver.to_string(),
            },
            "remote": {
                "bucket": "results",
                "key": key,
                "version_id": ver.to_string(),
                "source_node_id": peer.to_string(),
            }
        })
        .to_string(),
    );
    let values = super::run::run_inputs(&record).unwrap();
    let local_addr = values["local"].as_str().unwrap();
    let remote_addr = values["remote"].as_str().unwrap();
    let local_target = resolve(&record, local_addr).unwrap();
    assert_eq!(local_target.bucket, "results");
    assert_eq!(local_target.key, key);
    assert_eq!(local_target.version, Some(ver));
    assert_eq!(local_target.node, None);
    let remote_target = resolve(&record, remote_addr).unwrap();
    assert_eq!(remote_target.bucket, "results");
    assert_eq!(remote_target.key, key);
    assert_eq!(remote_target.version, Some(ver));
    assert_eq!(remote_target.node, Some(peer));
    assert!(resolve(&record, "aruna://results/%2E%2E/secret.txt").is_err());
    assert!(resolve(&record, "aruna://results/bad%2").is_err());

    // Admission rejects malformed `aruna://` and `s3://` values instead of dropping their checks.
    for bad in [
        "aruna://results/%2E%2E/secret.txt",
        "s3://results/bad%2",
        "aruna://results/ok.txt?unknown=1",
    ] {
        let req = runs.request(None, json!({ "input": bad }));
        let err = drive(
            StartRunOperation::new(&runs.fixture.alice, runs.serving(), req),
            &runs.fixture.context,
        )
        .await;
        assert!(
            matches!(err, Err(CatalogError::Invalid(_))),
            "{bad} => {err:?}"
        );
    }
}

/// Seeds a local materialized object version so `HeadObjectOperation` resolves its head version.
// Pins named by JSON pointers replace the field they point at, so a later head version of the
// same key never overrides the pinned version in the run's merged values.
#[tokio::test]
async fn pins_pointer_inputs() {
    let runs = runs().await;
    let pinned = Ulid::from_bytes([61; 16]);
    let later = Ulid::from_bytes([62; 16]);
    seed_object(&runs, "results", "inputs/a.txt", pinned).await;
    seed_object(&runs, "results", "inputs/a.txt", later).await;
    let mut req = runs.request(
        None,
        json!({
            "reads": "s3://results/inputs/a.txt",
            "sample": {"reads": "s3://results/inputs/a.txt", "label": "s1"},
        }),
    );
    let pin = json!({"bucket": "results", "key": "inputs/a.txt", "version_id": pinned.to_string()});
    req.inputs_json = Some(json!({"/reads": pin, "/sample/reads": pin}).to_string());
    req.inputs = ["/reads", "/sample/reads"]
        .map(|name| PinnedInput {
            name: name.into(),
            bucket: "results".into(),
            key: "inputs/a.txt".into(),
            version_id: pinned,
            source_node_id: None,
        })
        .into();
    let record = runs.start(&runs.fixture.alice, req).await.unwrap().record;
    let values = super::run::run_inputs(&record).unwrap();
    let address = super::data::address_of("results", "inputs/a.txt", Some(pinned));
    assert_eq!(values["reads"], address);
    assert_eq!(values["sample"]["reads"], address);
    assert_eq!(values["sample"]["label"], "s1");
    assert!(values.get("/reads").is_none() && values.get("/sample/reads").is_none());
}

// Admission refuses an input pointer outside the values before it stores a run or a key.
#[tokio::test]
async fn refuses_bad_pointer() {
    let runs = runs().await;
    let mut req = runs.request(Some("bad-pointer"), json!({"reads": ["a"]}));
    let pin = json!({"bucket": "results", "key": "a.txt", "version_id": Ulid::nil().to_string()});
    req.inputs_json = Some(json!({"/reads/7": pin}).to_string());
    let refused = runs.start(&runs.fixture.alice, req).await;
    assert!(
        matches!(refused, Err(CatalogError::Invalid(_))),
        "{refused:?}"
    );
    use aruna_core::keyspaces::{RUN_IDEMPOTENCY_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
    let storage = &runs.fixture.context.storage_handle;
    for keyspace in [WORKFLOW_RUN_KEYSPACE, RUN_IDEMPOTENCY_KEYSPACE] {
        let rows = aruna_runner::testing::scan_prefix(storage, keyspace, &[]).await;
        assert!(rows.is_empty(), "{keyspace} holds {} rows", rows.len());
    }
}

// Pointer pins keep list positions, remote holders and bare names, decode `~0` and `~1`, and
// reject malformed pointers.
#[test]
fn merges_pointer_lists() {
    let local = aruna_ops_identity::testing::node(1);
    let peer = aruna_ops_identity::testing::node(9);
    let ver = Ulid::from_bytes([63; 16]);
    let values = json!({
        "reads": ["s3://results/a.fq", "s3://results/dir/", "s3://results/b.fq"],
        "plain": "s3://results/old.txt",
    })
    .to_string();
    let pin = |key: &str, node: Option<aruna_core::id::NodeId>| {
        let mut pin = json!({"bucket": "results", "key": key, "version_id": ver.to_string()});
        if let Some(node) = node {
            pin["source_node_id"] = json!(node.to_string());
        }
        pin
    };
    let inputs = json!({
        "/reads/0": pin("a.fq", None),
        "/reads/2": pin("b.fq", Some(peer)),
        "/inputs/0": pin("c.fq", None),
        "/a~1b~0c": pin("d.fq", None),
        "plain": pin("new.txt", None),
    })
    .to_string();
    let merged = super::run::merge_run_inputs(local, &values, Some(&inputs)).unwrap();
    assert_eq!(
        merged["reads"],
        json!([
            super::data::address_of("results", "a.fq", Some(ver)),
            "s3://results/dir/",
            super::data::address_on("results", "b.fq", Some(ver), peer),
        ])
    );
    let address = |key| super::data::address_of("results", key, Some(ver));
    assert_eq!(merged["inputs"], json!([address("c.fq")]));
    assert_eq!(merged["a/b~c"], address("d.fq"));
    assert_eq!(merged["plain"], address("new.txt"));
    for bad in ["/reads/x~2", "/reads/7", "/reads/x"] {
        let inputs = json!({ bad: pin("a.fq", None) }).to_string();
        let err = super::run::merge_run_inputs(local, &values, Some(&inputs));
        assert!(
            matches!(err, Err(CatalogError::Invalid(_))),
            "{bad} => {err:?}"
        );
    }
}

pub(super) async fn seed_object(runs: &Runs, bucket: &str, key: &str, version_id: Ulid) {
    seed_version(runs, (bucket, key, version_id), None).await;
}

/// One readable object; `link` makes its version a link.
pub(super) async fn seed_version(
    runs: &Runs,
    (bucket, key, version_id): (&str, &str, Ulid),
    link: Option<aruna_core::structs::execution::staging::VersionSourceBinding>,
) {
    use aruna_core::keyspaces::{
        BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    };
    use aruna_core::structs::checksum::HASH_BLAKE3;
    use aruna_core::structs::storage::blob::{
        BackendLocation, BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion,
        CurrentVersionPointer, VersionKey,
    };
    use aruna_core::structs::storage::format::{EncodingClass, StoredFormat};
    use std::collections::HashMap;
    use std::time::SystemTime;

    let mut hashes = HashMap::new();
    hashes.insert(HASH_BLAKE3.to_string(), vec![7; 32]);
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: bucket.to_string(),
        backend_path: key.to_string(),
        ulid: version_id,
        format: StoredFormat::default(),
        created_at: SystemTime::now(),
        created_by: Default::default(),
        staging: false,
        partial: false,
        blob_size: 4,
        hashes,
    };
    let head_key = BlobHeadKey::new(bucket, key).to_bytes().unwrap();
    write(
        &runs.fixture.context,
        BLOB_HEAD_KEYSPACE,
        head_key,
        CurrentVersionPointer::new(version_id).to_bytes().unwrap(),
    )
    .await;
    write(
        &runs.fixture.context,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new(bucket, key, version_id).to_bytes().unwrap(),
        BlobVersion::materialized(
            [7; 32],
            BackendRef::node_default(),
            EncodingClass::Raw,
            location.created_at,
            location.created_by,
            link,
        )
        .to_bytes()
        .unwrap(),
    )
    .await;
    write(
        &runs.fixture.context,
        BLOB_LOCATIONS_KEYSPACE,
        BlobLocationKey::from_blake3(&[7; 32], EncodingClass::Raw, BackendRef::node_default())
            .unwrap()
            .to_bytes(),
        location.to_bytes().unwrap(),
    )
    .await;
}

// Cancelling a run on a replica holder refuses with Conflict without altering stored state.
#[tokio::test]
async fn rejects_replica_cancel() {
    let runs = runs().await;
    let record = runs.started().await;
    let other_node = aruna_ops_identity::testing::node(9);
    let err = drive(
        CancelRunOperation::new(
            &runs.fixture.alice,
            record.run_id,
            (other_node, runs.fixture.alice.realm_id),
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CatalogError::Conflict(_)), "{err:?}");
    let after = drive(
        RunSnapshotOperation::new(&runs.fixture.alice, record.run_id),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(after.record.state, RunState::Queued);
}

// Admission pins local unversioned file values without changing idempotency digests, and
// cross-node resume attaches the original coordinator node to local file-valued parameters.
#[tokio::test]
async fn pins_value_versions() {
    use super::control::{Follow, FollowRunOperation};
    use aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE;

    let runs = runs().await;
    let version = Ulid::from_bytes([51; 16]);
    seed_object(&runs, "results", "inputs/a.txt", version).await;
    let req = runs.request(
        Some("pin-key"),
        json!({
            "one": "s3://results/inputs/a.txt",
            "many": ["aruna://results/inputs/a.txt"],
            "plain": "hello",
        }),
    );
    let first = runs.start(&runs.fixture.alice, req.clone()).await.unwrap();
    assert!(first.created);
    let values: Value = serde_json::from_str(&first.record.values_json).unwrap();
    assert_eq!(
        values["one"],
        format!("s3://results/inputs/a.txt?version={version}")
    );
    assert_eq!(
        values["many"][0],
        format!("aruna://results/inputs/a.txt?version={version}")
    );
    assert_eq!(values["plain"], "hello");

    // Retrying with the same unversioned request hits the idempotency key cleanly.
    let retry = runs.start(&runs.fixture.alice, req).await.unwrap();
    assert!(!retry.created);
    assert_eq!(retry.record.run_id, first.record.run_id);

    // Cross-node resume attaches `node=<origin>` to values held on the original coordinator node.
    let origin = aruna_ops_identity::testing::node(9);
    let peer = aruna_ops_identity::testing::node(10);
    let mut copy = first.record.clone();
    copy.run_id = Ulid::from_bytes([52; 16]);
    copy.lineage = copy.run_id;
    copy.node_id = origin;
    copy.state = RunState::Running;
    copy.values_json = json!({
        "local": format!("s3://results/inputs/a.txt?version={version}"),
        "already": format!("aruna://results/inputs/a.txt?version={version}&node={peer}"),
        "nested": [{"f": format!("aruna://results/inputs/a.txt?version={version}")}],
    })
    .to_string();
    write(
        &runs.fixture.context,
        WORKFLOW_RUN_KEYSPACE,
        super::run_key(copy.run_id).to_vec(),
        copy.to_bytes().unwrap(),
    )
    .await;
    let mut rewritten = json!({
        "local": format!("s3://results/inputs/a.txt?version={version}"),
        "already": format!("aruna://results/inputs/a.txt?version={version}&node={peer}"),
        "nested": [{"f": format!("aruna://results/inputs/a.txt?version={version}")}],
    });
    super::control::values_held_by(&mut rewritten, origin);
    assert_eq!(
        rewritten["local"],
        format!("s3://results/inputs/a.txt?version={version}&node={origin}")
    );
    assert_eq!(
        rewritten["already"],
        format!("aruna://results/inputs/a.txt?version={version}&node={peer}")
    );
    assert_eq!(
        rewritten["nested"][0]["f"],
        format!("aruna://results/inputs/a.txt?version={version}&node={origin}")
    );

    // End-to-end: resuming `copy` on a different node rewrites local value addresses to `origin`,
    // so admission enforces remote capture instead of silently reading locally.
    let err = drive(
        FollowRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            copy.run_id,
            Follow::Resume,
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CatalogError::Invalid(_)), "{err:?}");
}

// Coordinator uploads targeting a remote node are rejected before UploadStarted or writing locally.
#[tokio::test]
async fn rejects_remote_upload() {
    use super::data::{WriteBody, WriteObjectOperation, upload_target};
    use super::run::OpenUploadOperation;

    let runs = runs().await;
    let record = runs.started().await;
    let remote = aruna_ops_identity::testing::node(9);
    let addr = format!("s3://results/hello/out.txt?node={remote}");
    assert!(upload_target(&record, runs.fixture.node, &addr).is_err());

    let opened = drive(
        OpenUploadOperation::new(record.clone(), runs.fixture.node, 7, addr.clone()),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert!(opened.is_none());
    assert!(runs.host.sent().iter().any(|msg| matches!(
        msg,
        HostToCoordinator::RpcResponse {
            call_id: 7,
            result: HostRpcResult::Failed(_),
        }
    )));

    let target = resolve(&record, &addr).unwrap();
    let result = drive(
        WriteObjectOperation::new(
            (record, runs.fixture.node),
            NodeRouting::default(),
            target,
            WriteBody::Bytes(b"abc".to_vec()),
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert!(matches!(result, HostRpcResult::Failed(_)), "{result:?}");
}

// Explicitly staged empty directories are created by a launcher script while preserving wrapper $0.
#[tokio::test]
async fn stages_empty_directories() {
    let runs = runs().await;
    let record = runs.started().await;
    let mut task = start_task();
    task.staged_files.push(StagedFile {
        path: "nested/dir with 'quotes'".into(),
        address: None,
        directory: true,
        executable: false,
        size: 0,
    });
    let spec = task_spec(&record, &task, "k").unwrap();
    assert_eq!(
        spec.entrypoint.as_deref(),
        Some(&["/bin/sh".to_owned(), "/uwe/task.sh".to_owned()][..])
    );
    let inline = |path: &str| {
        spec.inputs.iter().find_map(|file| match &file.source {
            InputSource::Inline { bytes } if file.container_path.as_deref() == Some(path) => {
                Some(bytes.as_slice())
            }
            _ => None,
        })
    };
    let wrapper = inline("/uwe/wrapper.sh").expect("original wrapper stays at /uwe/wrapper.sh");
    assert_eq!(wrapper, task.command_wrapper_bytes.as_slice());
    let launcher = inline("/uwe/task.sh").expect("launcher script");
    let text = String::from_utf8(launcher.to_vec()).unwrap();
    assert!(
        text.contains("mkdir -p -- '/uwe/work/nested/dir with '\\''quotes'\\'''"),
        "{text}"
    );
    assert!(text.contains("exec /bin/sh '/uwe/wrapper.sh'"));

    let mut bad_dir = start_task();
    bad_dir.staged_files.push(StagedFile {
        path: "../escape".into(),
        address: None,
        directory: true,
        executable: false,
        size: 0,
    });
    assert!(task_spec(&record, &bad_dir, "k").is_err());

    let mut missing_addr = start_task();
    missing_addr.staged_files.push(StagedFile {
        path: "plain.txt".into(),
        address: None,
        directory: false,
        executable: false,
        size: 0,
    });
    assert!(task_spec(&record, &missing_addr, "k").is_err());
}

// Deleting a run lets the same idempotency key be reused for a fresh run instead of failing
// NotFound.
#[tokio::test]
async fn reuses_deleted_idempotency() {
    let runs = runs().await;
    let req = runs.request(Some("idem-del"), json!({"message": "first"}));
    let first = runs.start(&runs.fixture.alice, req.clone()).await.unwrap();
    drive(
        CancelRunOperation::new(&runs.fixture.alice, first.record.run_id, runs.serving()),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    drive(
        DeleteRunOperation::new(&runs.fixture.alice, first.record.run_id),
        &runs.fixture.context,
    )
    .await
    .unwrap();

    // Retrying with the same key and even different values succeeds cleanly with a new run.
    let req2 = runs.request(Some("idem-del"), json!({"message": "second"}));
    let second = runs.start(&runs.fixture.alice, req2).await.unwrap();
    assert!(second.created);
    assert_ne!(second.record.run_id, first.record.run_id);
}

// Local directory-valued parameters capture versioned entries at admission so cross-node resume
// can list the remote folder and resolve exact versions for child reads and task staging.
#[tokio::test]
async fn resumes_directory_values() {
    use super::control::{Follow, FollowRunOperation};
    use super::data::DataCall;
    use super::remote::{RemoteReadOperation, resolve_precaptured};
    use aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE;

    let runs = runs().await;
    let ver_a = Ulid::from_bytes([61; 16]);
    let ver_b = Ulid::from_bytes([62; 16]);
    seed_object(&runs, "results", "folder/a.txt", ver_a).await;
    seed_object(&runs, "results", "folder/sub/b.txt", ver_b).await;

    let req = runs.request(None, json!({ "dir": "s3://results/folder/" }));
    let admitted = runs.start(&runs.fixture.alice, req).await.unwrap().record;
    assert_eq!(
        admitted.directory_pins.len(),
        2,
        "{:?}",
        admitted.directory_pins
    );
    assert!(
        admitted
            .directory_pins
            .iter()
            .any(|p| p.key == "folder/a.txt" && p.version_id == ver_a)
    );
    assert!(
        admitted
            .directory_pins
            .iter()
            .any(|p| p.key == "folder/sub/b.txt" && p.version_id == ver_b)
    );

    // Replicate as an active run on another realm server and resume it here.
    let origin = aruna_ops_identity::testing::node(9);
    let realm_id = runs.fixture.alice.realm_id;
    let mut cfg = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    cfg.ensure_node(runs.fixture.node, RealmNodeKind::Server);
    cfg.ensure_node(origin, RealmNodeKind::Server);
    cfg.seed_default_placement();
    cfg.seed_job_control(runs.fixture.node, 0);
    let actor = Actor {
        node_id: runs.fixture.node,
        user_id: runs.fixture.alice.user_id,
        realm_id,
    };
    write(
        &runs.fixture.context,
        REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        cfg.to_bytes(&actor).unwrap(),
    )
    .await;
    let mut copy = admitted.clone();
    copy.run_id = Ulid::from_bytes([63; 16]);
    copy.lineage = copy.run_id;
    copy.node_id = origin;
    copy.state = RunState::Running;
    write(
        &runs.fixture.context,
        WORKFLOW_RUN_KEYSPACE,
        super::run_key(copy.run_id).to_vec(),
        copy.to_bytes().unwrap(),
    )
    .await;
    let resumed = drive(
        FollowRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            copy.run_id,
            Follow::Resume,
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    let resumed_values: Value = serde_json::from_str(&resumed.values_json).unwrap();
    assert_eq!(
        resumed_values["dir"],
        format!("s3://{origin}@results/folder/")
    );
    assert_eq!(resumed.directory_pins.len(), 2);
    assert!(
        resumed
            .directory_pins
            .iter()
            .all(|p| p.source_node_id == Some(origin))
    );

    // RemoteReadOperation live-authorizes captured entries on the holder before serving stat/list.
    use aruna_core::replication_protocol::BaoReadRefusal;
    use aruna_ops_data::replication::bao_read::{BaoReadError, BaoReadOutput};
    let ok_meta = || {
        IoResult::Child(ChildOutcome::new(Ok::<BaoReadOutput, BaoReadError>(
            BaoReadOutput::Metadata {
                size: 4,
                blake3: [7; 32],
                etag: None,
                hashes: Default::default(),
                policies: Vec::new(),
            },
        )))
    };
    let denied_meta = || {
        IoResult::Child(ChildOutcome::new(Err::<BaoReadOutput, BaoReadError>(
            BaoReadError::Refused(BaoReadRefusal::ReadDenied),
        )))
    };
    let remote_dir = format!("s3://{origin}@results/folder/");
    let dir_target = resolve(&resumed, &remote_dir).unwrap();
    assert_eq!(dir_target.node, Some(origin));
    assert_eq!(dir_target.bucket, "results");
    assert_eq!(dir_target.key, "folder/");
    let mut stat_op = RemoteReadOperation::new(
        resumed.clone(),
        dir_target.clone(),
        origin,
        DataCall::Stat {
            address: remote_dir.clone(),
        },
    );
    assert!(matches!(
        stat_op.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    match stat_op.next(ok_meta()).unwrap() {
        Next::Done(HostRpcResult::StorageStat { entry: Some(entry) }) => {
            assert!(entry.directory);
        }
        other => panic!("expected directory stat, got {other:?}"),
    }
    let mut list_op = RemoteReadOperation::new(
        resumed.clone(),
        dir_target.clone(),
        origin,
        DataCall::List {
            address: remote_dir.clone(),
        },
    );
    assert!(matches!(
        list_op.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert!(matches!(
        list_op.next(ok_meta()).unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    match list_op.next(ok_meta()).unwrap() {
        Next::Done(HostRpcResult::StorageList { entries }) => {
            assert_eq!(entries.len(), 2, "{entries:?}");
            assert!(entries.iter().any(|e| e.name == "a.txt" && !e.directory));
            assert!(entries.iter().any(|e| e.name == "sub" && e.directory));
        }
        other => panic!("expected directory listing, got {other:?}"),
    }

    // Revoked READ on a remote empty directory marker hides it from both Stat and List.
    let marker_ver = Ulid::from_bytes([66; 16]);
    let mut with_empty = resumed.clone();
    with_empty.directory_roots.push(
        aruna_core::structs::execution::workflow_run::DirectoryRoot {
            bucket: "results".into(),
            prefix: "empty_remote/".into(),
            version_id: Some(marker_ver),
            source_node_id: Some(origin),
        },
    );
    with_empty.directory_roots.push(
        aruna_core::structs::execution::workflow_run::DirectoryRoot {
            bucket: "results".into(),
            prefix: "unversioned_empty/".into(),
            version_id: None,
            source_node_id: Some(origin),
        },
    );
    let empty_addr = format!("s3://{origin}@results/empty_remote/");
    let empty_target = resolve(&with_empty, &empty_addr).unwrap();
    let mut denied_stat = RemoteReadOperation::new(
        with_empty.clone(),
        empty_target.clone(),
        origin,
        DataCall::Stat {
            address: empty_addr.clone(),
        },
    );
    assert!(matches!(
        denied_stat.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert_eq!(
        denied_stat.next(denied_meta()).unwrap(),
        Next::Done(HostRpcResult::StorageStat { entry: None })
    );
    let mut denied_list = RemoteReadOperation::new(
        with_empty.clone(),
        empty_target,
        origin,
        DataCall::List {
            address: empty_addr,
        },
    );
    assert!(matches!(
        denied_list.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert!(matches!(
        denied_list.next(denied_meta()).unwrap(),
        Next::Done(HostRpcResult::Failed(
            aruna_workflow_contract::ContractError::Denied { .. }
        ))
    ));
    // Unversioned remote empty roots are never exposed without holder authorization.
    let unv_addr = format!("s3://{origin}@results/unversioned_empty/");
    let unv_target = resolve(&with_empty, &unv_addr).unwrap();
    let mut unv_list = RemoteReadOperation::new(
        with_empty,
        unv_target,
        origin,
        DataCall::List { address: unv_addr },
    );
    assert!(matches!(
        unv_list.first().unwrap(),
        Next::Done(HostRpcResult::Failed(_))
    ));

    // Unversioned child reads and task DirectInputs resolve to the captured exact version.
    let child_addr = format!("s3://results/folder/a.txt?node={origin}");
    let child = resolve_precaptured(
        &resumed,
        resolve(&resumed, &child_addr).unwrap(),
        runs.fixture.node,
    );
    assert_eq!(child.version, Some(ver_a));
    assert_eq!(child.node, Some(origin));

    let mut task = start_task();
    task.direct_inputs.push(DirectInput {
        path: "a.txt".into(),
        address: child_addr,
        digest: "sha256:00".into(),
        size: 4,
        executable: false,
        aruna_id: None,
        endpoints: Vec::new(),
    });
    let spec = task_spec(&resumed, &task, "k").unwrap();
    assert!(spec.inputs.iter().any(|i| matches!(
        &i.source,
        InputSource::S3 { bucket, key, version_id }
            if bucket == "results" && key == "folder/a.txt" && version_id.as_deref() == Some(&ver_a.to_string())
    )));

    // A precaptured remote link keeps its original pin identity in `task_spec` for grant lookup.
    let link_ver = Ulid::from_bytes([64; 16]);
    let real_ver = Ulid::from_bytes([65; 16]);
    let mut linked = resumed.clone();
    let target_sel = InputSelection {
        source: InputSource::S3 {
            bucket: "results".into(),
            key: "folder/real.txt".into(),
            version_id: Some(real_ver.to_string()),
        },
        source_node_id: Some(origin),
        dest_key: "results/folder/alias.link".into(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let mut cap = crate::tests::records::captured_input(&target_sel, origin);
    cap.version_id = real_ver;
    linked.captured_remote.push(
        aruna_core::structs::execution::workflow_run::PrecapturedInput {
            pin_node_id: origin,
            pin_bucket: "results".into(),
            pin_key: "folder/alias.link".into(),
            pin_version_id: link_ver,
            resolved: target_sel,
            captured: cap,
        },
    );
    let mut link_task = start_task();
    link_task.direct_inputs.push(DirectInput {
        path: "alias.link".into(),
        address: format!("aruna://results/folder/alias.link?version={link_ver}&node={origin}"),
        digest: "sha256:00".into(),
        size: 4,
        executable: false,
        aruna_id: None,
        endpoints: Vec::new(),
    });
    let link_spec = task_spec(&linked, &link_task, "k").unwrap();
    assert!(link_spec.inputs.iter().any(|i| matches!(
        &i.source,
        InputSource::S3 { bucket, key, version_id }
            if bucket == "results"
                && key == "folder/alias.link"
                && version_id.as_deref() == Some(&link_ver.to_string())
    )));

    // Two-chunk ReadDataOperation on an unversioned directory child link keeps `link_ver` across
    // chunk 1 and chunk 2 while reading bytes from `folder/real.txt@real_ver`.
    use aruna_core::events::Event;
    use aruna_core::jobs::JobEvent;
    use aruna_core::stream::BackendStream;
    use aruna_workflow_contract::DATA_CHUNK_BYTES;
    linked
        .directory_pins
        .push(aruna_core::structs::execution::workflow_run::DirectoryPin {
            bucket: "results".into(),
            key: "folder/alias.link".into(),
            version_id: link_ver,
            source_node_id: Some(origin),
        });
    let chunk1_addr = format!("s3://{origin}@results/folder/alias.link");
    let read1 = super::data::ReadDataOperation::new(
        linked.clone(),
        runs.fixture.node,
        DataCall::Download {
            address: chunk1_addr.clone(),
            offset: 0,
        },
    );
    let (req1, target1) = read1.prepare_read().unwrap();
    assert_eq!(req1.key, "folder/alias.link");
    assert_eq!(req1.version, Some(link_ver));
    assert_eq!(target1.key, "folder/real.txt");
    assert_eq!(target1.version, Some(real_ver));
    let mut rem1 = RemoteReadOperation::new(
        linked.clone(),
        req1,
        target1.remote(runs.fixture.node).unwrap(),
        DataCall::Download {
            address: chunk1_addr,
            offset: 0,
        },
    );
    let ok_auth = || {
        IoResult::Child(ChildOutcome::new(Ok::<BaoReadOutput, BaoReadError>(
            BaoReadOutput::Authorized,
        )))
    };
    let pin1 = rem1.first().unwrap();
    assert!(format!("{pin1:?}").contains("LinkAccess"));
    assert!(format!("{pin1:?}").contains("folder/alias.link"));
    assert!(matches!(
        rem1.next(ok_auth()).unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    let total_size = (DATA_CHUNK_BYTES + 4) as u64;
    let meta_large = IoResult::Child(ChildOutcome::new(Ok::<BaoReadOutput, BaoReadError>(
        BaoReadOutput::Metadata {
            size: total_size,
            blake3: [7; 32],
            etag: None,
            hashes: Default::default(),
            policies: Vec::new(),
        },
    )));
    assert!(matches!(
        rem1.next(meta_large).unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    let stream_ok = || {
        IoResult::Child(ChildOutcome::new(Ok::<BaoReadOutput, BaoReadError>(
            BaoReadOutput::Stream {
                blob: BackendStream::empty(),
                size: total_size,
                blake3: [7; 32],
                etag: None,
                hashes: Default::default(),
                policies: Vec::new(),
                encrypted: false,
            },
        )))
    };
    assert!(matches!(
        rem1.next(stream_ok()).unwrap(),
        Next::Call(IoCall::Effect(_))
    ));
    let chunk1_ver = match rem1
        .next(IoResult::Event(Box::new(Event::Job(
            JobEvent::CollectedUpTo(Ok(Some(vec![1; DATA_CHUNK_BYTES]))),
        ))))
        .unwrap()
    {
        Next::Done(HostRpcResult::StorageChunk {
            eof: false,
            version: Some(ver),
            ..
        }) => ver,
        other => panic!("expected chunk 1 with link version, got {other:?}"),
    };
    assert_eq!(chunk1_ver, link_ver.to_string());

    // Chunk 2 pins the original link URI with chunk 1's reported version and resolves cleanly.
    let chunk2_addr = format!("s3://{origin}@results/folder/alias.link?version={chunk1_ver}");
    let read2 = super::data::ReadDataOperation::new(
        linked.clone(),
        runs.fixture.node,
        DataCall::Download {
            address: chunk2_addr.clone(),
            offset: DATA_CHUNK_BYTES as u64,
        },
    );
    let (req2, target2) = read2.prepare_read().unwrap();
    assert_eq!(req2.key, "folder/alias.link");
    assert_eq!(req2.version, Some(link_ver));
    assert_eq!(target2.key, "folder/real.txt");
    assert_eq!(target2.version, Some(real_ver));
    let mut rem2 = RemoteReadOperation::new(
        linked,
        req2,
        target2.remote(runs.fixture.node).unwrap(),
        DataCall::Download {
            address: chunk2_addr,
            offset: DATA_CHUNK_BYTES as u64,
        },
    );
    let pin2 = rem2.first().unwrap();
    assert!(format!("{pin2:?}").contains("LinkAccess"));
    assert!(matches!(
        rem2.next(ok_auth()).unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    let meta_large2 = IoResult::Child(ChildOutcome::new(Ok::<BaoReadOutput, BaoReadError>(
        BaoReadOutput::Metadata {
            size: total_size,
            blake3: [7; 32],
            etag: None,
            hashes: Default::default(),
            policies: Vec::new(),
        },
    )));
    assert!(matches!(
        rem2.next(meta_large2).unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert!(matches!(
        rem2.next(stream_ok()).unwrap(),
        Next::Call(IoCall::Effect(_))
    ));
    assert_eq!(
        rem2.next(IoResult::Event(Box::new(Event::Job(
            JobEvent::CollectedUpTo(Ok(Some(vec![2; 4]))),
        ))))
        .unwrap(),
        Next::Done(HostRpcResult::StorageChunk {
            bytes: vec![2; 4],
            eof: true,
            version: Some(link_ver.to_string()),
        })
    );

    // An uncaptured remote directory prefix is still refused.
    let other_target = resolve(&resumed, &format!("s3://results/other/?node={origin}")).unwrap();
    let mut refused = RemoteReadOperation::new(
        resumed,
        other_target,
        origin,
        DataCall::List {
            address: format!("s3://results/other/?node={origin}"),
        },
    );
    assert!(matches!(
        refused.first().unwrap(),
        Next::Done(HostRpcResult::Failed(_))
    ));
}

// Admission explicitly rejects directory inputs whose readable file count exceeds the cap.
#[tokio::test]
async fn rejects_oversized_dir() {
    let runs = runs().await;
    seed_object(&runs, "results", "many/a.txt", Ulid::from_bytes([71; 16])).await;
    seed_object(&runs, "results", "many/b.txt", Ulid::from_bytes([72; 16])).await;
    seed_object(&runs, "results", "many/c.txt", Ulid::from_bytes([73; 16])).await;

    let req = runs.request(None, json!({ "dir": "s3://results/many/" }));
    let over = drive(
        StartRunOperation::new(&runs.fixture.alice, runs.serving(), req.clone()).with_dir_limit(2),
        &runs.fixture.context,
    )
    .await;
    assert!(matches!(over, Err(CatalogError::Invalid(_))), "{over:?}");

    let exact = drive(
        StartRunOperation::new(&runs.fixture.alice, runs.serving(), req).with_dir_limit(3),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(exact.record.directory_pins.len(), 3);
}

// A folder above a captured one is listed as it is, and an address with nothing below it is no folder.
#[tokio::test]
async fn lists_parent_folders() {
    use super::data::{DataCall, ReadDataOperation};
    let runs = runs().await;
    seed_object(&runs, "results", "reads/a.txt", Ulid::from_bytes([74; 16])).await;
    seed_object(
        &runs,
        "results",
        "reads/b/c.txt",
        Ulid::from_bytes([75; 16]),
    )
    .await;
    let read = async |values: Value, call: DataCall| {
        let started = runs
            .start(&runs.fixture.alice, runs.request(None, values))
            .await;
        let record = started.unwrap().record;
        let read = ReadDataOperation::new(record, runs.fixture.node, call);
        drive(read, &runs.fixture.context).await.unwrap()
    };
    let list = || DataCall::List {
        address: "s3://results/reads/".into(),
    };
    for name in ["*.txt", "?.txt", "b"] {
        let value = json!({ "reads": format!("s3://results/reads/{name}") });
        let HostRpcResult::StorageList { mut entries } = read(value, list()).await else {
            panic!("no listing for {name}");
        };
        entries.sort_by(|one, other| one.name.cmp(&other.name));
        let names: Vec<_> = entries.iter().map(|entry| entry.name.as_str()).collect();
        assert_eq!(names, ["a.txt", "b"], "{name}");
    }
    let stat = |address: &str| DataCall::Stat {
        address: address.into(),
    };
    let missing = HostRpcResult::StorageStat { entry: None };
    let wrong = "s3://results/raeds";
    assert_eq!(read(json!({ "reads": wrong }), stat(wrong)).await, missing);
    let inside = stat("s3://results/reads/missing.txt");
    let folder = json!({ "reads": "s3://results/reads/" });
    assert_eq!(read(folder, inside).await, missing);
}

// What was missing in a captured folder stays missing in a repeated run.
#[tokio::test]
async fn repeats_missing_folder() {
    use super::control::{Follow, FollowRunOperation};
    let runs = runs().await;
    seed_object(&runs, "results", "reads/a.txt", Ulid::from_bytes([76; 16])).await;
    let values = json!({ "reads": "s3://results/reads", "lane": "s3://results/reads/lane" });
    let started = runs
        .start(&runs.fixture.alice, runs.request(None, values))
        .await;
    let mut record = started.unwrap().record;
    record.state = RunState::Succeeded;
    write(
        &runs.fixture.context,
        WORKFLOW_RUN_KEYSPACE,
        super::run_key(record.run_id).to_vec(),
        record.to_bytes().unwrap(),
    )
    .await;
    seed_object(&runs, "results", "reads", Ulid::from_bytes([78; 16])).await;
    seed_object(
        &runs,
        "results",
        "reads/lane/new.txt",
        Ulid::from_bytes([77; 16]),
    )
    .await;
    let follow = FollowRunOperation::new(
        &runs.fixture.alice,
        runs.serving(),
        record.run_id,
        Follow::Repeat,
    );
    let repeated = drive(follow, &runs.fixture.context).await.unwrap();
    assert_eq!(repeated.directory_pins, record.directory_pins);
    assert_eq!(repeated.directory_roots, record.directory_roots);
    assert_eq!(repeated.values_json, record.values_json);
}

// A run that another node repeats reads a file pattern on the node of the first run.
#[test]
fn holds_file_patterns() {
    let node = aruna_ops_identity::testing::node(8);
    let mut values = json!([
        "s3://b/reads/?.txt",
        "s3://b/reads/*.txt",
        "s3://b/a%3F.txt"
    ]);
    super::control::values_held_by(&mut values, node);
    let held = ["reads/?.txt", "reads/*.txt", "a%3F.txt"].map(|key| format!("s3://{node}@b/{key}"));
    assert_eq!(values, json!(held));
}

// Same-node resume retains local directory pins, serves captured membership on list, and pins
// child reads to the original versions even after objects are overwritten or added.
#[tokio::test]
async fn retains_local_pins() {
    use super::control::{Follow, FollowRunOperation};
    use super::data::{DataCall, ReadDataOperation};
    use aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE;

    let runs = runs().await;
    let ver_old = Ulid::from_bytes([81; 16]);
    let ver_new = Ulid::from_bytes([82; 16]);
    let ver_extra = Ulid::from_bytes([83; 16]);
    seed_object(&runs, "results", "snap/a.txt", ver_old).await;

    let req = runs.request(None, json!({ "dir": "s3://results/snap/" }));
    let mut started = runs.start(&runs.fixture.alice, req).await.unwrap().record;
    assert_eq!(started.directory_pins.len(), 1);
    assert_eq!(started.directory_pins[0].version_id, ver_old);

    // Replace `a.txt` with a newer head and upload a new sibling before resuming on this node.
    seed_object(&runs, "results", "snap/a.txt", ver_new).await;
    seed_object(&runs, "results", "snap/extra.txt", ver_extra).await;
    started.state = RunState::Failed;
    write(
        &runs.fixture.context,
        WORKFLOW_RUN_KEYSPACE,
        super::run_key(started.run_id).to_vec(),
        started.to_bytes().unwrap(),
    )
    .await;

    let resumed = drive(
        FollowRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            started.run_id,
            Follow::Resume,
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(
        resumed.directory_pins.len(),
        1,
        "{:?}",
        resumed.directory_pins
    );
    assert_eq!(resumed.directory_pins[0].key, "snap/a.txt");
    assert_eq!(resumed.directory_pins[0].version_id, ver_old);
    assert_eq!(resumed.directory_pins[0].source_node_id, None);

    // Local listing returns only the captured membership, omitting `extra.txt`.
    let listed = drive(
        ReadDataOperation::new(
            resumed.clone(),
            runs.fixture.node,
            DataCall::List {
                address: "s3://results/snap/".into(),
            },
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    match listed {
        HostRpcResult::StorageList { entries } => {
            assert_eq!(entries.len(), 1, "{entries:?}");
            assert_eq!(entries[0].name, "a.txt");
        }
        other => panic!("expected captured local listing, got {other:?}"),
    }

    // Local stat and task_spec resolve the unversioned child to `ver_old`, not `ver_new`.
    let statted = drive(
        ReadDataOperation::new(
            resumed.clone(),
            runs.fixture.node,
            DataCall::Stat {
                address: "s3://results/snap/a.txt".into(),
            },
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    match statted {
        HostRpcResult::StorageStat { entry: Some(entry) } => {
            assert_eq!(entry.version.as_deref(), Some(ver_old.to_string().as_str()));
        }
        other => panic!("expected pinned stat, got {other:?}"),
    }
    let mut task = start_task();
    task.direct_inputs.push(DirectInput {
        path: "a.txt".into(),
        address: "s3://results/snap/a.txt".into(),
        digest: "sha256:00".into(),
        size: 4,
        executable: false,
        aruna_id: None,
        endpoints: Vec::new(),
    });
    let spec = task_spec(&resumed, &task, "k").unwrap();
    assert!(spec.inputs.iter().any(|i| matches!(
        &i.source,
        InputSource::S3 { bucket, key, version_id }
            if bucket == "results"
                && key == "snap/a.txt"
                && version_id.as_deref() == Some(&ver_old.to_string())
    )));

    // Empty admitted directory is retained in `directory_roots` and never picks up later files.
    let empty_req = runs.request(None, json!({ "empty": "s3://results/snap_empty/" }));
    let mut empty_run = runs
        .start(&runs.fixture.alice, empty_req)
        .await
        .unwrap()
        .record;
    assert!(empty_run.directory_pins.is_empty());
    assert!(
        empty_run
            .directory_roots
            .iter()
            .any(|r| r.bucket == "results" && r.prefix == "snap_empty/")
    );
    seed_object(
        &runs,
        "results",
        "snap_empty/late.txt",
        Ulid::from_bytes([84; 16]),
    )
    .await;
    empty_run.state = RunState::Succeeded;
    write(
        &runs.fixture.context,
        WORKFLOW_RUN_KEYSPACE,
        super::run_key(empty_run.run_id).to_vec(),
        empty_run.to_bytes().unwrap(),
    )
    .await;
    let repeated = drive(
        FollowRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            empty_run.run_id,
            Follow::Repeat,
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert!(repeated.directory_pins.is_empty());
    let empty_list = drive(
        ReadDataOperation::new(
            repeated,
            runs.fixture.node,
            DataCall::List {
                address: "s3://results/snap_empty/".into(),
            },
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(
        empty_list,
        HostRpcResult::StorageList {
            entries: Vec::new()
        }
    );

    // Local captured list and stat run per-entry READ authorization and hide denied children.
    use aruna_core::structs::storage::blob::object_permission_path;
    let mut restricted_parent = resumed.clone();
    restricted_parent.path_restrictions = Some(vec![
        aruna_core::structs::identity::auth::PathRestriction {
            pattern: object_permission_path(
                runs.fixture.alice.realm_id,
                runs.fixture.group_a,
                runs.fixture.node,
                "results",
                "snap/",
            ),
            permission: aruna_core::structs::identity::auth::Permission::READ,
        },
        aruna_core::structs::identity::auth::PathRestriction {
            pattern: object_permission_path(
                runs.fixture.alice.realm_id,
                runs.fixture.group_a,
                runs.fixture.node,
                "results",
                "snap",
            ),
            permission: aruna_core::structs::identity::auth::Permission::READ,
        },
    ]);
    let hidden_list = drive(
        ReadDataOperation::new(
            restricted_parent.clone(),
            runs.fixture.node,
            DataCall::List {
                address: "s3://results/snap/".into(),
            },
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(
        hidden_list,
        HostRpcResult::StorageList {
            entries: Vec::new()
        }
    );
    let hidden_stat = drive(
        ReadDataOperation::new(
            restricted_parent,
            runs.fixture.node,
            DataCall::Stat {
                address: "s3://results/snap/".into(),
            },
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(hidden_stat, HostRpcResult::StorageStat { entry: None });

    // Same-name file and directory merge into a single directory entry in local captured list.
    seed_object(&runs, "results", "clash/sample", Ulid::from_bytes([85; 16])).await;
    seed_object(
        &runs,
        "results",
        "clash/sample/result.txt",
        Ulid::from_bytes([86; 16]),
    )
    .await;
    let clash_req = runs.request(None, json!({ "dir": "s3://results/clash/" }));
    let clash_run = runs
        .start(&runs.fixture.alice, clash_req)
        .await
        .unwrap()
        .record;
    let clash_list = drive(
        ReadDataOperation::new(
            clash_run,
            runs.fixture.node,
            DataCall::List {
                address: "s3://results/clash/".into(),
            },
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    match clash_list {
        HostRpcResult::StorageList { entries } => {
            assert_eq!(entries.len(), 1, "{entries:?}");
            assert_eq!(entries[0].name, "sample");
            assert!(entries[0].directory);
        }
        other => panic!("expected merged directory entry, got {other:?}"),
    }
}

// A delivery that must not overwrite keeps the file of an earlier run, and the run that goes on
// names that file as delivered, but not as made by itself. Where nothing lies it writes as always.
#[tokio::test]
async fn keeps_published_file() {
    let runs = runs().await;
    let root = tempfile::tempdir().unwrap();
    let context = &aruna_runner::testing::with_blob(&runs.fixture.context, root.path()).await;
    let first = runs.started().await;
    let deliver = async |run: &WorkflowRunRecord, target: &str, (source, create_only)| {
        let request = HostRpcRequest::DeliverOutput {
            source_ref: source,
            target_path: target.into(),
            create_only,
        };
        let call = AnswerCallOperation::new(run.clone(), runs.call_node(), 1, request);
        match drive(call, context).await.unwrap() {
            HostRpcResult::Delivered { location } => location,
            other => panic!("{target} is delivered: {other:?}"),
        }
    };
    let folder = deliver(&first, "made/", (String::new(), false)).await;
    let source = || folder.clone();
    let kept = deliver(&first, "a.txt", (source(), false)).await;

    let second = runs.started().await;
    assert_ne!(second.run_id, first.run_id);
    for target in ["a.txt", "a.txt", "made/"] {
        let named = deliver(&second, target, (source(), true)).await;
        let there = if target == "a.txt" { &kept } else { &folder };
        assert_eq!(&named, there, "{target}");
    }
    let made = stored_run(&runs, first.run_id).await;
    let listed = stored_run(&runs, second.run_id).await;
    let mut outputs = made.outputs.clone();
    outputs.sort_by(|one, other| one.name.cmp(&other.name));
    assert_eq!(listed.outputs, outputs);
    assert!(made.origin.is_some() && listed.origin.is_none());

    let fresh = deliver(&second, "b.txt", (source(), true)).await;
    assert!(fresh.contains("hello/b.txt?version="), "{fresh}");
    assert!(stored_run(&runs, second.run_id).await.origin.is_some());
    assert_ne!(deliver(&second, "a.txt", (source(), false)).await, kept);
}

// A workflow delivers into a distributed bucket on the member that holds the key, and nowhere else.
// Such a member may hold an old version, so the write decides about a file that lies there, not a
// look at the copy at hand.
#[tokio::test]
async fn delivers_to_distributed() {
    use super::data::{WriteBody, WriteObjectOperation};
    use aruna_core::keyspaces::{DISTRIBUTION_KEYSPACE, S3_BUCKET_KEYSPACE};
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_ops_data::distribution::inventory::open_ranges;
    use aruna_ops_data::distribution::test_record::{binding, record};
    use aruna_runner::testing::{read_value, write_entries};

    let runs = runs().await;
    let run = runs.started().await;
    let root = tempfile::tempdir().unwrap();
    let context = &aruna_runner::testing::with_blob(&runs.fixture.context, root.path()).await;
    let handle = &context.storage_handle;
    let (snapshot, set) = record(true);
    let id = snapshot.set_id().to_bytes().to_vec();
    write(context, DISTRIBUTION_KEYSPACE, id, set).await;
    let ranges = open_ranges(snapshot.set_id(), &snapshot.config.ranges).unwrap();
    write_entries(handle, ranges).await;
    let name = b"results".to_vec();
    let row = read_value(handle, S3_BUCKET_KEYSPACE, name.clone()).await;
    let mut bucket = BucketInfo::from_bytes(&row.unwrap()).unwrap();

    let deliver = async |source_ref: &str, target: &str, create_only| {
        let request = HostRpcRequest::DeliverOutput {
            source_ref: source_ref.into(),
            target_path: target.into(),
            create_only,
        };
        let call = AnswerCallOperation::new(run.clone(), runs.call_node(), 1, request);
        drive(call, context).await.unwrap()
    };
    // The first member holds the keys before "m", the second one those after it.
    for (member, holds) in [(1, true), (2, false)] {
        bucket.distribution = Some(binding(&snapshot, member, 5));
        let row = bucket.to_bytes().unwrap();
        write(context, S3_BUCKET_KEYSPACE, name.clone(), row).await;
        let folder = match deliver("", "made/", false).await {
            HostRpcResult::Delivered { location } => location,
            other => {
                assert!(!holds, "{other:?}");
                continue;
            }
        };
        assert!(holds, "{folder}");
        // The address of a file names its version, which stays when the file must not be replaced.
        let first = deliver(&folder, "a.txt", false).await;
        assert!(format!("{first:?}").contains("a.txt?version="), "{first:?}");
        assert_eq!(deliver(&folder, "a.txt", true).await, first);
        assert_ne!(deliver(&folder, "a.txt", false).await, first);
    }

    for distribution in [None, bucket.distribution.clone()] {
        bucket.distribution = distribution;
        let mut write = WriteObjectOperation::new(
            (run.clone(), runs.fixture.node),
            NodeRouting::default(),
            resolve(&run, "aruna://results/a.txt").unwrap(),
            WriteBody::Bytes(b"new".to_vec()),
        )
        .create_only(true);
        write.first().unwrap();
        let answer = ChildOutcome::new(Ok::<_, CatalogError>(bucket.clone()));
        write.next(IoResult::Child(answer)).unwrap();
        assert_eq!(write.looks_first(), bucket.distribution.is_none());
    }
}

/// The run as one that never asks another node for a file: with path limits, of an applet, of an
/// automation, protected.
pub(super) fn runs_left_out(run: &WorkflowRunRecord) -> [WorkflowRunRecord; 4] {
    use aruna_core::structs::execution::workflow_run::AutomationOrigin;
    use aruna_core::structs::identity::auth::PathRestriction;

    let mut runs = std::array::from_fn(|_| run.clone());
    runs[0].path_restrictions = Some(vec![PathRestriction {
        pattern: "/**".into(),
        permission: aruna_core::structs::identity::auth::Permission::READ,
    }]);
    runs[1].applet = Some(AppletOrigin {
        applet_id: run.run_id,
        outside_input: false,
        visitor: None,
    });
    runs[2].automation = Some(AutomationOrigin {
        automation_id: run.run_id,
        firing_id: run.run_id,
        stage: "one".into(),
        applet_id: None,
        visitor: None,
        outside_input: false,
        depth: 0,
    });
    runs[3].protected = true;
    runs
}

// A member of a split bucket knows only the files of its own part. While the other one cannot be
// asked, no run sees a part of a folder or takes a file as missing. A run that may not ask is refused
// at once, also for results that belong to another node.
#[tokio::test]
async fn refuses_split_folders() {
    use super::data::{DataCall, ReadDataOperation};
    use aruna_core::keyspaces::{DISTRIBUTION_KEYSPACE, S3_BUCKET_KEYSPACE};
    use aruna_core::structs::identity::auth::Permission;
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::distribution::snapshot::{DistributionView, SignedSnapshot};
    use aruna_ops_data::distribution::test_record::{binding, realm, record, replicated, secret};
    use aruna_runner::testing::read_value;

    let runs = runs().await;
    let context = &runs.fixture.context;
    let version_id = Ulid::from_bytes([84; 16]);
    seed_object(&runs, "results", "a/one.txt", version_id).await;
    let run = runs.started().await;
    let name = b"results".to_vec();
    let row = read_value(&context.storage_handle, S3_BUCKET_KEYSPACE, name.clone()).await;
    let mut bucket = BucketInfo::from_bytes(&row.unwrap()).unwrap();
    // With a copy on the other member, both know every file.
    let mut join = async |member, copies, cut: &str| {
        let (mut snapshot, _) = replicated(true, copies);
        snapshot.config.ranges[0].upper = Some(cut.to_string());
        snapshot.config.ranges[1].lower = cut.to_string();
        let head = SignedSnapshot::sign(snapshot.clone(), realm(), &secret(1)).unwrap();
        let conflict = None;
        let set = DistributionView { head, conflict }.to_bytes().unwrap();
        let id = snapshot.set_id().to_bytes().to_vec();
        write(context, DISTRIBUTION_KEYSPACE, id, set).await;
        bucket.distribution = Some(binding(&snapshot, member, 5));
        let row = bucket.to_bytes().unwrap();
        write(context, S3_BUCKET_KEYSPACE, name.clone(), row).await;
    };
    let ask_as = async |run: &WorkflowRunRecord, call: DataCall| {
        let read = ReadDataOperation::new(run.clone(), runs.fixture.node, call);
        drive(read, context).await.unwrap()
    };
    let ask = async |call: DataCall| ask_as(&run, call).await;
    let list = |address: &str| DataCall::List {
        address: address.into(),
    };
    let stat = |address: &str| DataCall::Stat {
        address: address.into(),
    };
    let start = async |values: Value, prefix: &str| {
        let mut request = runs.request(None, values);
        request.output.as_mut().unwrap().prefix = prefix.into();
        runs.start(&runs.fixture.alice, request).await.map(drop)
    };
    let refused = |answer: HostRpcResult| match answer {
        HostRpcResult::Failed(error) => assert!(error.to_string().contains("on other nodes")),
        other => panic!("{other:?}"),
    };
    let left_out = runs_left_out(&run);
    let incomplete = async |call: DataCall| {
        let read = ReadDataOperation::new(run.clone(), runs.fixture.node, call.clone());
        let answer = drive(read, context).await;
        assert!(
            matches!(&answer, Err(CatalogError::Unavailable(text)) if text.contains("cannot be listed completely")),
            "{call:?}: {answer:?}"
        );
        for run in &left_out {
            refused(ask_as(run, call.clone()).await);
        }
    };

    // The other part begins with a longer name, which is no reason to refuse the shorter one.
    join(1, 0, "a2").await;
    let folder = ask(stat("s3://results/a")).await;
    assert!(
        matches!(folder, HostRpcResult::StorageStat { entry: Some(_) }),
        "{folder:?}"
    );
    // The cut lies between a file and the folder of its name.
    join(1, 0, "a/").await;
    incomplete(stat("s3://results/a")).await;
    join(2, 0, "a/").await;
    let started = start(json!({ "reads": "s3://results/a" }), "hello").await;
    assert!(
        matches!(started, Err(CatalogError::Unavailable(_))),
        "{started:?}"
    );

    join(1, 0, "m").await;
    let HostRpcResult::StorageList { entries } = ask(list("s3://results/a/")).await else {
        panic!("the own part is listed");
    };
    assert_eq!(entries.len(), 1);
    let missing = HostRpcResult::StorageStat { entry: None };
    for address in ["a/none.txt", &format!("a/none.txt?version={}", run.run_id)] {
        let answer = ask(stat(&format!("s3://results/{address}"))).await;
        assert_eq!(answer, missing, "{address}");
    }
    let download = |address: &str| DataCall::Download {
        address: address.into(),
        offset: 0,
    };
    let HostRpcResult::Failed(gone) = ask(download("s3://results/a/none.txt")).await else {
        panic!("a missing file is downloaded");
    };
    assert!(gone.to_string().contains("does not exist"), "{gone}");
    // The other member is asked for its names and files, which this test has no network for.
    for folder in ["s3://results/", "s3://results/z/"] {
        incomplete(list(folder)).await;
        incomplete(stat(folder)).await;
    }
    // A version names one file, so its address is none of a folder that is listed instead.
    refused(ask(stat(&format!("s3://results/z/?version={}", run.run_id))).await);
    for call in [
        download("s3://results/z/two.txt"),
        stat("s3://results/z/two.txt"),
        stat(&format!("s3://results/z/two.txt?version={}", run.run_id)),
        stat("s3://results/z"),
    ] {
        let HostRpcResult::Failed(error) = ask(call.clone()).await else {
            panic!("{call:?} is answered");
        };
        assert!(error.to_string().contains("does not answer"), "{error}");
        for run in &left_out {
            refused(ask_as(run, call.clone()).await);
        }
    }
    start(json!({ "reads": "s3://results/a/" }), "hello")
        .await
        .unwrap();
    let far = json!({ "reads": "s3://results/z/two.txt" });
    let asked = start(far.clone(), "hello").await;
    assert!(
        matches!(&asked, Err(CatalogError::Unavailable(text)) if text.contains("does not answer")),
        "{asked:?}"
    );
    for reads in ["s3://results/", "s3://results/z/"] {
        let started = start(json!({ "reads": reads }), "hello").await;
        assert!(
            matches!(&started, Err(CatalogError::Unavailable(text)) if text.contains("cannot be listed completely")),
            "{reads}: {started:?}"
        );
    }
    // A pin replaces the folder, so nobody is asked for it.
    let mut pinned = runs.request(None, json!({ "reads": "s3://results/z/" }));
    let pin =
        json!({ "bucket": "results", "key": "a/one.txt", "version_id": version_id.to_string() });
    pinned.inputs_json = Some(json!({ "reads": pin }).to_string());
    pinned.inputs = vec![PinnedInput {
        name: "reads".into(),
        bucket: "results".into(),
        key: "a/one.txt".into(),
        version_id,
        source_node_id: None,
    }];
    runs.start(&runs.fixture.alice, pinned).await.unwrap();
    // Before each member is admitted, its node may have another bucket of this name.
    let (snapshot, pending) = record(false);
    let id = snapshot.set_id().to_bytes().to_vec();
    write(context, DISTRIBUTION_KEYSPACE, id, pending).await;
    for call in [list("s3://results/"), stat("s3://results/z")] {
        let read = ReadDataOperation::new(run.clone(), runs.fixture.node, call);
        let answer = drive(read, context).await;
        assert!(
            matches!(&answer, Err(CatalogError::Unavailable(text)) if text.contains("still being admitted"))
                || matches!(&answer, Ok(HostRpcResult::Failed(error)) if error.to_string().contains("still being admitted")),
            "{answer:?}"
        );
    }
    for values in [json!({ "reads": "s3://results/" }), json!({})] {
        let started = start(values, "hello").await;
        assert!(
            matches!(&started, Err(CatalogError::Unavailable(text)) if text.contains("still being admitted")),
            "{started:?}"
        );
    }
    // The own area of the run is listed here, whoever has its part by now.
    join(2, 0, "m").await;
    let (_, area) = super::data::area_of(&run).unwrap();
    let area = ask(list(&format!("s3://results/{area}"))).await;
    assert!(
        matches!(area, HostRpcResult::StorageList { .. }),
        "{area:?}"
    );

    join(2, 1, "m").await;
    for folder in ["s3://results/", "s3://results/a/", "s3://results/z/"] {
        let answer = ask(list(folder)).await;
        assert!(
            matches!(answer, HostRpcResult::StorageList { .. }),
            "{folder}"
        );
    }
    start(json!({ "reads": "s3://results/" }), "z")
        .await
        .unwrap();
    join(1, 0, "m").await;
    let [limited, applet, automation, _] = left_out;
    let mut narrow = runs.fixture.alice.clone();
    narrow.path_restrictions = limited.path_restrictions.map(|mut paths| {
        paths[0].permission = Permission::WRITE;
        paths
    });
    let alice = &runs.fixture.alice;
    let begin = |index: usize, values: &Value, prefix: &str| {
        let mut request = runs.request(None, values.clone());
        request.output.as_mut().unwrap().prefix = prefix.into();
        let begin = |auth| StartRunOperation::new(auth, runs.serving(), request);
        match index {
            0 => begin(&narrow),
            1 => begin(alice).with_applet(applet.applet.clone().unwrap()),
            2 => begin(alice).with_automation(automation.automation.clone().unwrap()),
            _ => begin(alice),
        }
    };
    let own = "need a folder in the part of their own node";
    let none = json!({});
    for index in 0..4 {
        if index == 3 {
            // The last one is protected by its output bucket.
            encrypt(&runs, "results").await;
        }
        for (values, prefix, reason) in [
            (&none, "", Some(own)),
            (&none, "z", Some(own)),
            (&none, "zebra/out/", Some(own)),
            (&far, "hello", Some("on other nodes")),
            (&none, "hello", None),
        ] {
            match (drive(begin(index, values, prefix), context).await, reason) {
                // Path limits and encryption keep the task files below the output.
                (Ok(started), None) => {
                    let has_bucket = started.record.task_bucket.is_some();
                    assert_eq!(has_bucket, index == 1 || index == 2, "{index}");
                }
                (
                    Err(CatalogError::Invalid(text) | CatalogError::Unsupported(text)),
                    Some(reason),
                ) if text.contains(reason) => {}
                (answer, _) => panic!("{index}, {prefix}: {answer:?}"),
            }
        }
    }
}

// Delivering an empty output directory persists a folder marker visible to stat and list.
#[tokio::test]
async fn delivers_empty_dir() {
    use super::data::{
        DataCall, ReadDataOperation, WriteBody, WriteObjectOperation, delivery_target,
    };
    use aruna_blob::blob::BlobHandler;
    use aruna_core::egress::EgressPolicy;
    use aruna_core::structs::storage::blob::{Backend, BackendConfig};
    use aruna_p2p::NetHandle;
    use std::collections::HashMap;

    let mut runs = runs().await;
    let dir = tempfile::tempdir().unwrap();
    let blob_root = dir.path().join("blobs").to_string_lossy().into_owned();
    std::fs::create_dir_all(&blob_root).unwrap();
    let net = NetHandle::new(
        aruna_runner::testing::local_net(),
        runs.fixture.context.storage_handle.clone(),
    )
    .await
    .unwrap();
    let blob = BlobHandler::with_egress(
        BackendConfig {
            backend_type: Backend::FileSystem,
            bucket_prefix: Some("aruna_".to_string()),
            max_bucket_size: Some(100_000),
            multipart_bucket: Some("multipart".to_string()),
            root: blob_root,
            service_config: HashMap::new(),
            timeouts: Default::default(),
        },
        runs.fixture.context.storage_handle.clone(),
        net.clone(),
        EgressPolicy::loopback(),
    )
    .await
    .unwrap();
    runs.fixture.context.net_handle = Some(net);
    runs.fixture.context.blob_handle = Some(blob);

    let record = runs.started().await;
    let target = delivery_target(&record, "empty/").unwrap();
    assert_eq!(target.bucket, "results");
    assert_eq!(target.key, "hello/empty/");

    let delivered = drive(
        WriteObjectOperation::new(
            (record.clone(), runs.fixture.node),
            NodeRouting::default(),
            target,
            WriteBody::Bytes(Vec::new()),
        )
        .delivery("empty/"),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(
        delivered,
        HostRpcResult::Delivered {
            location: "aruna://results/hello/empty/".into(),
        }
    );

    // Stat finds the empty directory with or without trailing slash.
    for addr in [
        "aruna://results/hello/empty/",
        "aruna://results/hello/empty",
    ] {
        let stat = drive(
            ReadDataOperation::new(
                record.clone(),
                runs.fixture.node,
                DataCall::Stat {
                    address: addr.into(),
                },
            ),
            &runs.fixture.context,
        )
        .await
        .unwrap();
        match stat {
            HostRpcResult::StorageStat { entry: Some(entry) } => {
                assert!(entry.directory, "{addr}: {entry:?}");
            }
            other => panic!("{addr}: expected directory stat, got {other:?}"),
        }
    }

    // Listing inside the empty directory returns empty, while parent listing shows `empty`.
    let inner = drive(
        ReadDataOperation::new(
            record.clone(),
            runs.fixture.node,
            DataCall::List {
                address: "aruna://results/hello/empty/".into(),
            },
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(
        inner,
        HostRpcResult::StorageList {
            entries: Vec::new()
        }
    );

    let parent = drive(
        ReadDataOperation::new(
            record,
            runs.fixture.node,
            DataCall::List {
                address: "aruna://results/hello/".into(),
            },
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    match parent {
        HostRpcResult::StorageList { entries } => {
            assert!(
                entries.iter().any(|e| e.name == "empty" && e.directory),
                "{entries:?}"
            );
        }
        other => panic!("expected parent listing with empty dir, got {other:?}"),
    }
}

#[tokio::test]
async fn run_area_untracked() {
    // Internal `.uwe/runs/...` scratch writes skip journaling while delivered outputs journal.
    let runs = runs().await;
    let dir = tempfile::tempdir().unwrap();
    let context = aruna_runner::testing::with_blob(&runs.fixture.context, dir.path()).await;
    let record = runs.started().await;
    let staging = resolve(&record, "aruna-staging://step/tmp.bin").unwrap();
    assert!(staging.owned && is_run_area(&staging.key));
    let op = super::data::WriteObjectOperation::new(
        (record.clone(), runs.fixture.node),
        NodeRouting::default(),
        staging,
        super::data::WriteBody::Bytes(b"scratch".to_vec()),
    );
    let ack = drive(op, &context).await.unwrap();
    assert!(matches!(ack, HostRpcResult::UploadAck { .. }), "{ack:?}");

    let delivered = super::data::Target {
        bucket: "results".to_string(),
        key: "out/final.bin".to_string(),
        version: None,
        owned: false,
        node: None,
    };
    let op = super::data::WriteObjectOperation::new(
        (record.clone(), runs.fixture.node),
        NodeRouting::default(),
        delivered,
        super::data::WriteBody::Bytes(b"final".to_vec()),
    )
    .delivery("final.bin");
    let res = drive(op, &context).await.unwrap();
    assert!(matches!(res, HostRpcResult::Delivered { .. }), "{res:?}");

    let rows = aruna_runner::testing::scan_prefix(
        &context.storage_handle,
        aruna_core::keyspaces::EVENT_JOURNAL_KEYSPACE,
        &[aruna_core::plugin_runs::JOURNAL_ROW],
    )
    .await;
    assert_eq!(rows.len(), 1);
    let event = aruna_core::plugin_runs::SourceEvent::from_bytes(&rows[0].1).unwrap();
    assert_eq!(event.actor, Some(record.created_by));
    assert!(event.path.ends_with("/results/out/final.bin"));
}

// A restricted creator's staging write is checked against its paths also in the run's own area:
// a grant of the exact output prefix does not cover the staging key, a grant of the bucket does.
#[tokio::test]
async fn restricted_staging_checked() {
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::blob::{bucket_permission_path, object_permission_path};
    use aruna_workflow_contract::ContractError;

    for covered in [false, true] {
        let runs = runs().await;
        let (alice, node) = (runs.fixture.alice.clone(), runs.fixture.node);
        let (realm_id, group) = (alice.realm_id, runs.fixture.group_a);
        let output = match covered {
            true => bucket_permission_path(realm_id, group, node, "results") + "/**",
            false => object_permission_path(realm_id, group, node, "results", "hello"),
        };
        let marker = crate::workflows::workflow_path(realm_id, group);
        let restrictions = [marker, output].map(|pattern| PathRestriction {
            pattern,
            permission: Permission::WRITE,
        });
        let mut auth = alice;
        auth.path_restrictions = Some(restrictions.to_vec());
        let request = runs.request(None, json!({"message": "Hola"}));
        let record = runs.start(&auth, request).await.unwrap().record;
        let staging = resolve(&record, "aruna-staging://step/tmp.bin").unwrap();
        assert!(staging.owned);
        let dir = tempfile::tempdir().unwrap();
        let context = aruna_runner::testing::with_blob(&runs.fixture.context, dir.path()).await;
        let body = super::data::WriteBody::Bytes(b"input".to_vec());
        let routing = NodeRouting::default();
        let op = super::data::WriteObjectOperation::new((record, node), routing, staging, body);
        let answer = drive(op, &context).await.unwrap();
        let uploaded = matches!(answer, HostRpcResult::UploadAck { .. });
        let denied = matches!(answer, HostRpcResult::Failed(ContractError::Denied { .. }));
        assert_eq!((uploaded, denied), (covered, !covered), "{answer:?}");
    }
}

// Local empty-file reads of a standalone precaptured link check the link pin and keep its version.
#[test]
fn keeps_empty_link() {
    use super::data::{DataCall, ReadDataOperation};
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_core::replication_protocol::BaoReadRefusal;
    use aruna_core::structs::execution::job::input::{InputMode, InputSelection, InputSource};
    use aruna_core::structs::execution::workflow_run::{
        CacheScope, PrecapturedInput, RunState, WorkflowRunRecord,
    };
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::multipart::MultipartChecksumType;
    use aruna_ops_data::replication::bao_read::{BaoReadError, BaoReadOutput};
    use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectResult};
    use aruna_ops_data::s3::object::head::{HeadObjectError, HeadObjectResult};
    use aruna_workflow_contract::ContractError;

    let local = crate::tests::records::node(1);
    let remote_node = crate::tests::records::node(2);
    let link_ver = Ulid::from_parts(8, 1);
    let target_ver = Ulid::from_parts(9, 1);
    let sel = InputSelection {
        source: InputSource::S3 {
            bucket: "results".into(),
            key: "folder/empty.dat".into(),
            version_id: Some(target_ver.to_string()),
        },
        source_node_id: Some(local),
        dest_key: "results/folder/empty.link".into(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let mut cap = crate::tests::records::captured_input(&sel, local);
    cap.version_id = target_ver;
    let make_run = |pin_node| WorkflowRunRecord {
        run_id: Ulid::from_parts(1, 1),
        lineage: Ulid::from_parts(1, 1),
        group_id: aruna_core::types::GroupId::from_bytes([1; 16]),
        workflow_id: Ulid::from_parts(1, 2),
        workflow_name: "demo".into(),
        version: 1,
        realm_id: crate::tests::records::REALM,
        node_id: local,
        local_only: false,
        last_event_seq: 0,
        state: RunState::Running,
        created_by: crate::tests::records::user(),
        created_at_ms: 1,
        started_at_ms: None,
        finished_at_ms: None,
        error: None,
        values_json: "{}".into(),
        inputs_json: None,
        output: None,
        provenance_crate: false,
        provenance_status: None,
        provenance_document_id: None,
        outputs: Vec::new(),
        origin: None,
        parent_job_id: None,
        claim_token_digest: None,
        attempts: 1,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: CacheScope::Group,
        placement_site: None,
        protected: false,
        secrets: Default::default(),
        path_restrictions: None,
        captured_remote: vec![PrecapturedInput {
            pin_node_id: pin_node,
            pin_bucket: "results".into(),
            pin_key: "folder/empty.link".into(),
            pin_version_id: link_ver,
            resolved: sel.clone(),
            captured: cap.clone(),
        }],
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
    let info = || BucketInfo {
        group_id: aruna_core::types::GroupId::from_bytes([1; 16]),
        created_at: std::time::UNIX_EPOCH,
        created_by: crate::tests::records::user(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let head = HeadObjectResult {
        location: None,
        metadata: Default::default(),
        source_metadata: None,
        last_refresh: None,
        version_created_at: None,
        version_id: Some(link_ver),
        resolved_version_id: Some(link_ver),
        checksum_type: MultipartChecksumType::FullObject,
        composite_hashes: Default::default(),
        part_count: None,
        source_policies: Vec::new(),
        source_binding: None,
    };

    // Unversioned standalone local link checks original pin READ first, then keeps link_ver on EOF.
    let local_run = make_run(local);
    let mut read = ReadDataOperation::new(
        local_run.clone(),
        local,
        DataCall::Download {
            address: "s3://results/folder/empty.link".into(),
            offset: 0,
        },
    );
    let pin_access = read.first().unwrap();
    assert!(format!("{pin_access:?}").contains("folder/empty.link"));
    assert!(matches!(
        read.next(IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(
            info()
        ))))
        .unwrap(),
        Next::Call(IoCall::Read(_))
    ));
    let pin_head = read.next(IoResult::Values(vec![None])).unwrap();
    assert!(format!("{pin_head:?}").contains("folder/empty.link"));
    let target_access = read
        .next(IoResult::Child(ChildOutcome::new(
            Ok::<_, HeadObjectError>(head),
        )))
        .unwrap();
    assert!(format!("{target_access:?}").contains("folder/empty.dat"));
    assert!(matches!(
        read.next(IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(
            info()
        ))))
        .unwrap(),
        Next::Call(IoCall::Read(_))
    ));
    let get_call = read.next(IoResult::Values(vec![None])).unwrap();
    assert!(format!("{get_call:?}").contains("folder/empty.dat"));
    let eof = read
        .next(IoResult::Child(ChildOutcome::new(Err::<
            GetObjectResult,
            GetObjectError,
        >(
            GetObjectError::InvalidRange,
        ))))
        .unwrap();
    assert_eq!(
        eof,
        Next::Done(HostRpcResult::StorageChunk {
            bytes: Vec::new(),
            eof: true,
            version: Some(link_ver.to_string()),
        })
    );

    // Revoked READ on the local link fails immediately without checking the target.
    let mut denied = ReadDataOperation::new(
        local_run,
        local,
        DataCall::Download {
            address: "s3://results/folder/empty.link".into(),
            offset: 0,
        },
    );
    assert!(matches!(
        denied.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert!(matches!(
        denied
            .next(IoResult::Child(ChildOutcome::new(Err::<
                BucketInfo,
                CatalogError,
            >(
                CatalogError::Forbidden
            ))))
            .unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Denied { .. }))
    ));

    // A remote link resolving to a local target checks LinkAccess at the remote holder first.
    let mut remote_link = ReadDataOperation::new(
        make_run(remote_node),
        local,
        DataCall::Download {
            address: format!("s3://{remote_node}@results/folder/empty.link"),
            offset: 0,
        },
    );
    let pin_call = remote_link.first().unwrap();
    assert!(format!("{pin_call:?}").contains("LinkAccess"));
    assert!(format!("{pin_call:?}").contains("folder/empty.link"));
    assert!(matches!(
        remote_link
            .next(IoResult::Child(ChildOutcome::new(Err::<
                BaoReadOutput,
                BaoReadError,
            >(
                BaoReadError::Refused(BaoReadRefusal::ReadDenied)
            ))))
            .unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Denied { .. }))
    ));
}

#[tokio::test]
async fn enforces_run_limits() {
    // Admission enforces active_cap and rejects zero caps; task_spec clamps and enforces compute.
    use aruna_core::structs::execution::workflow_run::RunLimits;

    let mut run = sample_run();
    run.limits = Some(RunLimits {
        cpu_cores: Some(2),
        ram_bytes: Some(1024),
        walltime_ms: Some(30_000),
        active_cap: Some(1),
    });
    let mut task = start_task();
    task.resources = TaskResources::default();
    let spec = task_spec(&run, &task, "k1").unwrap();
    assert_eq!(spec.resources.cpu_cores, Some(2));
    assert_eq!(spec.resources.ram_bytes, Some(1024));
    assert_eq!(spec.resources.max_walltime_ms, Some(30_000));

    task.resources.cpus = 4;
    assert!(matches!(
        task_spec(&run, &task, "k2"),
        Err(aruna_workflow_contract::ContractError::Denied { .. })
    ));
    task.resources.cpus = 1;
    task.resources.memory_bytes = Some(2048);
    assert!(matches!(
        task_spec(&run, &task, "k3"),
        Err(aruna_workflow_contract::ContractError::Denied { .. })
    ));
    task.resources.memory_bytes = Some(512);
    task.resources.time_seconds = Some(60);
    assert!(matches!(
        task_spec(&run, &task, "k4"),
        Err(aruna_workflow_contract::ContractError::Denied { .. })
    ));

    let runs = runs().await;
    let cap = RunLimits {
        cpu_cores: Some(2),
        ram_bytes: Some(1024),
        walltime_ms: Some(30_000),
        active_cap: Some(1),
    };
    let first = drive(
        StartRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            runs.request(None, json!({})),
        )
        .with_limits(cap),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(first.record.limits, Some(cap));
    let second = drive(
        StartRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            runs.request(None, json!({})),
        )
        .with_limits(cap),
        &runs.fixture.context,
    )
    .await;
    assert!(
        matches!(second, Err(CatalogError::Capacity(_))),
        "{second:?}"
    );
    let stored = aruna_runner::testing::scan_prefix(
        &runs.fixture.context.storage_handle,
        aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE,
        &[],
    )
    .await;
    assert_eq!(stored.len(), 1, "capacity refusal leaves no failed run");

    // Repeating an automation run with outside_input preserves applet origin and enforces sandbox.
    use super::control::{Follow, FollowRunOperation};
    use aruna_core::applet::record::{Access, applet_key};
    use aruna_core::keyspaces::APPLETS_KEYSPACE;
    use aruna_core::structs::execution::workflow_run::{AutomationOrigin, CacheScope};

    let app_id = Ulid::from_bytes([79; 16]);
    let mut applet = crate::applets::change::tests::applet();
    applet.applet_id = app_id;
    applet.group_id = runs.fixture.group_a;
    applet.host_node = runs.fixture.node;
    applet.access = Access::GroupMembers;
    applet.guests = None;
    aruna_runner::testing::write_value(
        &runs.fixture.context.storage_handle,
        APPLETS_KEYSPACE,
        applet_key(app_id),
        applet.to_bytes().unwrap(),
    )
    .await;

    let mut ended = first.record.clone();
    ended.state = RunState::Succeeded;
    ended.finished_at_ms = Some(100);
    ended.limits = None;
    ended.automation = Some(AutomationOrigin {
        automation_id: Ulid::from_bytes([78; 16]),
        firing_id: Ulid::from_bytes([77; 16]),
        stage: "run".into(),
        applet_id: Some(app_id),
        visitor: None,
        outside_input: true,
        depth: 0,
    });
    aruna_runner::testing::write_value(
        &runs.fixture.context.storage_handle,
        aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE,
        aruna_core::structs::execution::workflow_run::run_key(ended.run_id),
        ended.to_bytes().unwrap(),
    )
    .await;
    // Without a sandboxed backend, repeating an outside-input automation run is forbidden.
    let denied = drive(
        FollowRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            ended.run_id,
            Follow::Repeat,
        ),
        &runs.fixture.context,
    )
    .await;
    assert_eq!(denied, Err(CatalogError::Forbidden));

    // With a group-only applet and outside_input=false, follow preserves applet_id.
    ended.automation.as_mut().unwrap().outside_input = false;
    aruna_runner::testing::write_value(
        &runs.fixture.context.storage_handle,
        aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE,
        aruna_core::structs::execution::workflow_run::run_key(ended.run_id),
        ended.to_bytes().unwrap(),
    )
    .await;
    let repeated = drive(
        FollowRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            ended.run_id,
            Follow::Repeat,
        ),
        &runs.fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(
        repeated.applet,
        Some(aruna_core::structs::execution::workflow_run::AppletOrigin {
            applet_id: app_id,
            outside_input: false,
            visitor: None,
        })
    );
    assert_eq!(repeated.cache_scope, CacheScope::Run);
}

#[test]
fn preserves_task_command() {
    use aruna_workflow_contract::host::SecretPlaceholder;

    let run = sample_run();
    let mut request = start_task();
    request.image = Some("quay.io/biocontainers/fastqc:0.12@sha256:0123456789abcdef".into());
    request.spec_json = json!({
        "arguments": ["fastqc", "--threads", "2", "secret=__ARUNA_SECRET_TOKEN__"]
    });
    request.secret_placeholders = vec![SecretPlaceholder {
        name: "TOKEN".into(),
        placeholder: "__ARUNA_SECRET_TOKEN__".into(),
        env_name: None,
    }];
    let key = super::tasks::task_key_of(&request.task_key_seed);
    let stored = super::tasks::task_record(&run, &request, &key, RunState::Queued);
    assert_eq!(
        stored.command,
        vec!["fastqc", "--threads", "2", "secret=[REDACTED]"]
    );
    assert_eq!(
        stored.image.as_deref(),
        Some("quay.io/biocontainers/fastqc:0.12@sha256:0123456789abcdef")
    );
    assert_eq!(
        stored.image_digest.as_deref(),
        Some("sha256:0123456789abcdef")
    );

    let mut op = RunTaskOperation::new(run.clone(), ingress(), Box::new(request));
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert!(matches!(
        op.next(IoResult::Values(vec![None])),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let miss = Ok::<Option<super::cache::CacheHit>, CatalogError>(None);
    let queued = op.next(child(miss)).unwrap();
    assert_eq!(
        queued,
        Next::Call(super::start_call(
            run.run_id,
            Some(run.attempts),
            vec![RunChange::Task(Box::new(stored.clone()))],
        ))
    );

    // A later live TaskChanged event leaves command/image empty; merge keeps them.
    let mut update = changed_task(&run, RunState::Running);
    update.task_id = stored.task_id;
    let mut merge = ChangeRunOperation::new(run.run_id, vec![RunChange::Task(Box::new(update))]);
    assert!(matches!(merge.first(), Ok(Next::Call(IoCall::Read(_)))));
    let Next::Call(IoCall::Write(merged_writes)) = merge
        .next(IoResult::Values(vec![
            Some(run.to_bytes().unwrap().into()),
            Some(stored.to_bytes().unwrap().into()),
        ]))
        .unwrap()
    else {
        panic!("expected write of merged task");
    };
    let merged = merged_writes
        .iter()
        .find(|(space, _, _)| *space == aruna_core::keyspaces::WORKFLOW_TASK_KEYSPACE)
        .map(|(_, _, val)| WorkflowTaskRecord::from_bytes(val).unwrap())
        .expect("merged task row");
    assert_eq!(merged.command, stored.command);
    assert_eq!(merged.image, stored.image);
    assert_eq!(merged.image_digest, stored.image_digest);

    // Same attempt with a new unpinned image must not inherit the old digest.
    let mut changed_image = changed_task(&run, RunState::Running);
    changed_image.task_id = stored.task_id;
    changed_image.image = Some("quay.io/biocontainers/fastqc:0.13".into());
    let mut merge =
        ChangeRunOperation::new(run.run_id, vec![RunChange::Task(Box::new(changed_image))]);
    assert!(matches!(merge.first(), Ok(Next::Call(IoCall::Read(_)))));
    let Next::Call(IoCall::Write(updated_writes)) = merge
        .next(IoResult::Values(vec![
            Some(run.to_bytes().unwrap().into()),
            Some(stored.to_bytes().unwrap().into()),
        ]))
        .unwrap()
    else {
        panic!("expected write of updated image task");
    };
    let updated = updated_writes
        .iter()
        .find(|(space, _, _)| *space == aruna_core::keyspaces::WORKFLOW_TASK_KEYSPACE)
        .map(|(_, _, val)| WorkflowTaskRecord::from_bytes(val).unwrap())
        .expect("updated task row");
    assert_eq!(
        updated.image.as_deref(),
        Some("quay.io/biocontainers/fastqc:0.13")
    );
    assert_eq!(updated.image_digest, None);

    // A retry (newer attempt) must not inherit the prior attempt's outcome, logs, or image.
    let mut failed = stored.clone();
    failed.state = RunState::Failed;
    failed.started_at_ms = Some(10);
    failed.finished_at_ms = Some(20);
    failed.exit_code = Some(1);
    failed.error = Some("exit status 1".into());
    let output = aruna_core::structs::execution::workflow_run::RunFile {
        name: "partial.txt".into(),
        ..Default::default()
    };
    failed.outputs.push(output);
    failed.stdout_tail = b"old out".to_vec();
    failed.stderr_tail = b"old err".to_vec();
    let mut retry = changed_task(&run, RunState::Queued);
    retry.task_id = failed.task_id;
    retry.attempt = failed.attempt + 1;
    let mut merge = ChangeRunOperation::new(run.run_id, vec![RunChange::Task(Box::new(retry))]);
    assert!(matches!(merge.first(), Ok(Next::Call(IoCall::Read(_)))));
    let Next::Call(IoCall::Write(retry_writes)) = merge
        .next(IoResult::Values(vec![
            Some(run.to_bytes().unwrap().into()),
            Some(failed.to_bytes().unwrap().into()),
        ]))
        .unwrap()
    else {
        panic!("expected write of retry task");
    };
    let retried = retry_writes
        .iter()
        .find(|(space, _, _)| *space == aruna_core::keyspaces::WORKFLOW_TASK_KEYSPACE)
        .map(|(_, _, val)| WorkflowTaskRecord::from_bytes(val).unwrap())
        .expect("retried task row");
    assert!(retried.command.is_empty());
    assert_eq!(retried.image, None);
    assert_eq!(retried.image_digest, None);
    assert_eq!(retried.started_at_ms, None);
    assert_eq!(retried.finished_at_ms, None);
    assert_eq!(retried.exit_code, None);
    assert_eq!(retried.error, None);
    assert!(retried.outputs.is_empty());
    assert!(retried.stdout_tail.is_empty());
    assert!(retried.stderr_tail.is_empty());
}

// A run keeps only the id and kind of its starter's session; a start without one keeps none.
#[tokio::test]
async fn start_keeps_session() {
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};

    let runs = runs().await;
    let mut portal = runs.fixture.alice.clone();
    portal.session = Some(SessionRef {
        sid: "portal-session".into(),
        kind: SessionKind::Portal,
        name: Some("Alice".into()),
        via: Some(runs.fixture.stranger.user_id),
    });
    let request = runs.request(None, json!({"message": "Hola"}));
    let started = runs.start(&portal, request).await.unwrap().record;
    let kept = portal.session.as_ref().map(SessionRef::id_and_kind);
    assert_eq!(started.session, kept);
    assert_eq!(stored_run(&runs, started.run_id).await.session, kept);
    assert_eq!(runs.started().await.session, None);
}

// Resume and repeat start the new run as their caller, restrictions included, so it keeps the
// caller's session and never the one of the run it follows.
#[tokio::test]
async fn follow_takes_session() {
    use super::control::{Follow, FollowRunOperation};
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};

    let runs = runs().await;
    let with = |kind: SessionKind, sid: &str| {
        let mut auth = runs.fixture.alice.clone();
        auth.session = Some(SessionRef {
            sid: sid.into(),
            kind,
            name: None,
            via: None,
        });
        auth
    };
    let api = with(SessionKind::Api, "api-session");
    let portal = with(SessionKind::Portal, "portal-session");
    let bare = runs.fixture.alice.clone();
    for (follow, caller) in [(Follow::Resume, portal), (Follow::Repeat, bare)] {
        let request = runs.request(None, json!({"message": "Hola"}));
        let mut source = runs.start(&api, request).await.unwrap().record;
        assert_eq!(source.session, api.session);
        source.state = RunState::Failed;
        let row = run_key(source.run_id).to_vec();
        let context = &runs.fixture.context;
        write(
            context,
            WORKFLOW_RUN_KEYSPACE,
            row,
            source.to_bytes().unwrap(),
        )
        .await;
        let next = FollowRunOperation::new(&caller, runs.serving(), source.run_id, follow);
        let next = drive(next, context).await.unwrap();
        assert_eq!(next.session, caller.session, "{follow:?}");
    }
}

// The run reads as its creator in the session it was started in: a rule that requires a portal
// session admits its stat of an input object and refuses the same run without a session.
#[tokio::test]
async fn run_reads_session() {
    use super::data::{DataCall, ReadDataOperation};
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};

    let runs = runs().await;
    let (context, node) = (&runs.fixture.context, runs.fixture.node);
    let mut portal = runs.fixture.alice.clone();
    portal.session = Some(SessionRef {
        sid: "portal-session".into(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    });
    let request = runs.request(None, json!({"message": "Hola"}));
    let started = runs.start(&portal, request).await.unwrap().record;
    seed_object(&runs, "results", "in/a.txt", Ulid::from_bytes([91; 16])).await;
    let realm_id = runs.fixture.alice.realm_id;
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(node, RealmNodeKind::Server);
    config.seed_default_placement();
    config.seed_job_control(node, 0);
    config.request_policies = vec![RequestPolicy {
        policy_id: Ulid::from_parts(3, 3),
        name: "portal-reads".to_string(),
        kind: PolicyKind::Require,
        when: None,
        expression: "request.session.kind == 'portal'".to_string(),
        enabled: true,
    }];
    let actor = Actor {
        node_id: node,
        user_id: runs.fixture.alice.user_id,
        realm_id,
    };
    let row = realm_id.as_bytes().to_vec();
    write(
        context,
        REALM_CONFIG_KEYSPACE,
        row,
        config.to_bytes(&actor).unwrap(),
    )
    .await;

    let mut bare = started.clone();
    bare.session = None;
    for (run, allowed) in [(started, true), (bare, false)] {
        let address = "s3://results/in/a.txt".to_string();
        let stat = ReadDataOperation::new(run, node, DataCall::Stat { address });
        let answer = drive(stat, context).await.unwrap();
        let passed = matches!(answer, HostRpcResult::StorageStat { entry: Some(_) });
        let refused = matches!(answer, HostRpcResult::Failed(_));
        assert!(if allowed { passed } else { refused }, "{answer:?}");
    }
}

// Policy state that cannot be read is a fault to retry; only a real denial refuses the object.
#[test]
fn policy_fault_retried() {
    use super::data::ObjectAccessOperation;
    use aruna_core::bucket_read::GetBucketError;
    use aruna_core::structs::identity::auth::Permission;
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::format::Compression;
    use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};

    let record = sample_run();
    let auth = super::creator_auth(&record);
    let info = BucketInfo {
        group_id: Ulid::from_bytes([3; 16]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: record.created_by,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let checked = |verdict: AuthorizeError| {
        let target = ("bucket", "key");
        let mut access =
            ObjectAccessOperation::new(&auth, record.node_id, target, Permission::WRITE);
        access.first().unwrap();
        let found = child(Ok::<_, GetBucketError>(info.clone()));
        access.next(found).unwrap();
        access.next(child(Err::<(), _>(verdict)))
    };
    let down = PolicyEnforcementError::Unavailable("down".into());
    let fault = checked(AuthorizeError::Policy(down));
    assert!(matches!(fault, Err(CatalogError::Storage(_))), "{fault:?}");
    let denied = PolicyEnforcementError::Denied {
        name: "rule".into(),
        reason: "no".into(),
    };
    let refused = checked(AuthorizeError::Policy(denied));
    assert_eq!(refused, Err(CatalogError::Forbidden));
}

#[test]
fn stats_linked_size() {
    use super::data::{DataCall, ReadDataOperation};
    use aruna_core::structs::execution::source_access::SourceMetadata;
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::format::Compression;
    use aruna_core::structs::storage::multipart::MultipartChecksumType;
    use aruna_ops_data::s3::object::head::{HeadObjectError, HeadObjectResult};
    use std::collections::HashMap;

    let run = sample_run();
    let info = BucketInfo {
        group_id: run.group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: run.created_by,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let ver = Ulid::from_bytes([12; 16]);
    let head = HeadObjectResult {
        location: None,
        metadata: HashMap::new(),
        source_metadata: Some(SourceMetadata {
            content_length: 10,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: BTreeMap::new(),
        }),
        last_refresh: None,
        version_created_at: None,
        version_id: Some(ver),
        resolved_version_id: Some(ver),
        checksum_type: MultipartChecksumType::FullObject,
        composite_hashes: HashMap::new(),
        part_count: None,
        source_policies: Vec::new(),
        source_binding: None,
    };
    let call = DataCall::Stat {
        address: "s3://results/in/linked.dat".into(),
    };
    let mut op = ReadDataOperation::new(run.clone(), run.node_id, call);
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Child(_)))));
    let enc = op.next(child(Ok::<_, CatalogError>(info)));
    assert!(matches!(enc, Ok(Next::Call(IoCall::Read(_)))));
    let stat = op.next(IoResult::Values(vec![None]));
    assert!(matches!(stat, Ok(Next::Call(IoCall::Child(_)))));
    let done = op.next(child(Ok::<_, HeadObjectError>(head))).unwrap();
    let Next::Done(HostRpcResult::StorageStat { entry: Some(entry) }) = done else {
        panic!("expected StorageStat entry, got {done:?}");
    };
    assert_eq!(entry.size, 10);
}

/// Stops a batched `SetAsideOperation` after its first batch, like a break mid-move.
#[derive(Debug, PartialEq)]
struct FirstAsideBatch {
    aside: super::tasks::SetAsideOperation,
    batches: usize,
}

impl Operation for FirstAsideBatch {
    type Output = WorkflowRunRecord;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        self.batches = 1;
        self.aside.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        let next = self.aside.next(result)?;
        if matches!(next, Next::Call(IoCall::Child(_))) {
            self.batches += 1;
            if self.batches > 1 {
                return Err(CatalogError::Storage("stopped".into()));
            }
        }
        Ok(next)
    }
}

// Moving tasks aside runs in bounded batches, survives a break in the middle without losing or
// doubling rows, drops failed/cancelled/unknown rows, and keeps pre-change rows for cancel only.
#[tokio::test]
async fn sets_tasks_aside() {
    use super::RunTasksOperation;
    use super::tasks::{SetAsideOperation, TakeSideOperation};
    use aruna_core::structs::execution::workflow_run::{side_prefix, work_key};
    use aruna_runner::testing::read_value;

    let runs = runs().await;
    let context = &runs.fixture.context;
    let record = runs.started().await;
    let Prepared::Ready(record) = runs.prepare(&record).await else {
        panic!("run prepared");
    };
    let run_id = record.run_id;

    let make = |id: u64, state: RunState, key: &str, child_id: Option<u8>| {
        let mut task = changed_task(&record, state);
        task.task_id = id;
        task.state = state;
        task.task_key = key.into();
        task.child_job_id = child_id.map(|seed| JobId::from_bytes([seed; 16]));
        task
    };
    let tasks = vec![
        make(1, RunState::Running, "k1/run-1-1", Some(1)),
        make(2, RunState::Succeeded, "k2/run-2-1", Some(2)),
        make(3, RunState::Queued, "k3/run-3-1", None),
        make(4, RunState::Failed, "k4/run-4-1", Some(4)),
        make(5, RunState::Cancelled, "k5/run-5-1", Some(5)),
        make(6, RunState::Unknown, "k6/run-6-1", Some(6)),
        make(7, RunState::Running, "legacy-key", Some(7)),
        make(8, RunState::Queued, "", None),
    ];
    let changes: Vec<_> = tasks
        .into_iter()
        .map(|task| RunChange::Task(Box::new(task)))
        .collect();
    let changed = drive(ChangeRunOperation::new(run_id, changes), context)
        .await
        .unwrap();
    assert!(!changed.steps.is_empty());

    let broken = FirstAsideBatch {
        aside: SetAsideOperation::new(run_id, 2).with_batch(2),
        batches: 0,
    };
    assert!(drive(broken, context).await.is_err());
    let left = rows(context, WORKFLOW_TASK_KEYSPACE, run_prefix(run_id).to_vec()).await;
    assert_eq!(left, 6);
    // The counts fit the rows that are left, of which an unknown one is never counted.
    let run = read_value(
        &context.storage_handle,
        WORKFLOW_RUN_KEYSPACE,
        run_key(run_id).to_vec(),
    );
    let run = WorkflowRunRecord::from_bytes(&run.await.expect("the run")).unwrap();
    let counted: u64 = run.steps.iter().map(|step| step.total()).sum();
    assert_eq!(counted, 5);

    let finished = drive(SetAsideOperation::new(run_id, 3).with_batch(2), context)
        .await
        .unwrap();
    assert!(finished.steps.is_empty());
    assert_eq!(
        rows(context, WORKFLOW_TASK_KEYSPACE, run_prefix(run_id).to_vec()).await,
        0
    );
    assert_eq!(
        rows(context, RUN_LOG_KEYSPACE, side_prefix(run_id).to_vec()).await,
        6
    );
    let side = drive(RunTasksOperation::side(run_id), context)
        .await
        .unwrap();
    let ids: Vec<u64> = side.iter().map(|task| task.task_id).collect();
    assert_eq!(side.len(), 6);
    for expected in [1, 2, 3, 5, 6, 7] {
        assert!(ids.contains(&expected), "{ids:?}");
    }
    // A stopped job may still run, so it can be stopped again, but no task takes it over.
    let probe = make(9, RunState::Queued, "k5/run-9-1", None);
    let take = TakeSideOperation::new(run_id, "k5".into(), probe);
    assert_eq!(drive(take, context).await.unwrap(), None);
    // The pre-change row without a job name is never taken over by TakeSideOperation.
    let probe = make(9, RunState::Queued, "legacy-key/run-9-1", None);
    let take = TakeSideOperation::new(run_id, "legacy-key".into(), probe);
    assert_eq!(drive(take, context).await.unwrap(), None);

    // The new start took over nothing yet.
    let raw = read_value(
        &context.storage_handle,
        RUN_LOG_KEYSPACE,
        work_key(run_id).to_vec(),
    )
    .await
    .expect("the count of the start");
    assert_eq!(super::tasks::decode_work(&raw), Some(0));
}

/// Drives `TakeSideOperation` inside `IoCall::retry`, as `RunTaskOperation` does.
#[derive(Debug, PartialEq)]
struct RetryTake {
    run_id: Ulid,
    take: Option<super::tasks::TakeSideOperation>,
}

impl Operation for RetryTake {
    type Output = Option<WorkflowTaskRecord>;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        let take = self.take.take().expect("one take");
        Ok(Next::Call(IoCall::retry(take, &self.run_id.to_bytes())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        Ok(Next::Done(result.child::<Self::Output, CatalogError>()??))
    }
}

// Two identical tasks asking at the same time never take the same side row: one gets it and
// writes its new task record, the other gets None.
#[tokio::test]
async fn claims_side_once() {
    use super::tasks::{SetAsideOperation, TakeSideOperation};
    use aruna_core::structs::execution::workflow_run::side_prefix;

    let runs = runs().await;
    let context = &runs.fixture.context;
    let record = runs.started().await;
    let Prepared::Ready(record) = runs.prepare(&record).await else {
        panic!("run prepared");
    };
    let run_id = record.run_id;

    let mut original = changed_task(&record, RunState::Running);
    original.task_id = 7;
    original.task_key = "same-key/run-7-1".into();
    original.child_job_id = Some(JobId::from_bytes([9; 16]));
    drive(
        ChangeRunOperation::new(run_id, vec![RunChange::Task(Box::new(original))]),
        context,
    )
    .await
    .unwrap();
    drive(SetAsideOperation::new(run_id, 2), context)
        .await
        .unwrap();

    let req = |id: u64| {
        let mut task = changed_task(&record, RunState::Queued);
        task.task_id = id;
        task.task_key = format!("same-key/run-{id}-1");
        RetryTake {
            run_id,
            take: Some(TakeSideOperation::new(run_id, "same-key".into(), task)),
        }
    };
    let (a, b) = tokio::join!(drive(req(1), context), drive(req(2), context));
    let outcomes = [a.unwrap().is_some(), b.unwrap().is_some()];
    assert_eq!(outcomes.into_iter().filter(|got| *got).count(), 1);
    assert_eq!(
        rows(context, RUN_LOG_KEYSPACE, side_prefix(run_id).to_vec()).await,
        0
    );
    assert_eq!(
        rows(context, WORKFLOW_TASK_KEYSPACE, run_prefix(run_id).to_vec()).await,
        1
    );
}

// PrepareRunOperation on a second start moves tasks aside and resets step counts to zero, while
// InterruptRunOperation counts only what no earlier start finished as progress.
#[tokio::test]
async fn resets_steps_aside() {
    use super::tasks::TakeSideOperation;

    let runs = runs().await;
    let context = &runs.fixture.context;
    let record = runs.started().await;
    let Prepared::Ready(first) = runs.prepare(&record).await else {
        panic!("first attempt prepared");
    };
    let run_id = first.run_id;
    let make = |id: u64, key: &str, seed: u8| {
        let mut task = changed_task(&first, RunState::Succeeded);
        task.task_id = id;
        task.state = RunState::Succeeded;
        task.task_key = format!("{key}/run-{id}-1");
        task.child_job_id = Some(JobId::from_bytes([seed; 16]));
        task
    };
    drive(
        ChangeRunOperation::new(
            run_id,
            vec![
                RunChange::Task(Box::new(make(1, "k1", 1))),
                RunChange::Task(Box::new(make(2, "k2", 2))),
            ],
        ),
        context,
    )
    .await
    .unwrap();
    let interrupted = drive(InterruptRunOperation::new(run_id, false, "lost"), context)
        .await
        .unwrap();
    assert_eq!(interrupted, Interrupted::Retry);

    let Prepared::Ready(second) = runs.prepare(&first).await else {
        panic!("second attempt prepared");
    };
    assert_eq!(second.attempts, 2);
    assert!(second.steps.is_empty());

    // Taking over a finished task is no progress.
    let mut req = make(10, "k1", 1);
    req.state = RunState::Queued;
    req.child_job_id = None;
    let took = drive(TakeSideOperation::new(run_id, "k1".into(), req), context)
        .await
        .unwrap();
    assert!(took.is_some());
    let stored = stored_run(&runs, run_id).await;
    assert_eq!(stored.steps.len(), 1);
    assert_eq!(stored.steps[0].succeeded, 1);

    let interrupt = InterruptRunOperation::new(run_id, false, "lost").since(Some(&second));
    let verdict = drive(interrupt, context).await.unwrap();
    assert_eq!(verdict, Interrupted::Retry);

    // A new result is progress, also when the start broke off before it repeated the old ones.
    let Prepared::Ready(third) = runs.prepare(&second).await else {
        panic!("third attempt prepared");
    };
    let mut req = make(11, "k1", 1);
    (req.state, req.child_job_id) = (RunState::Queued, None);
    let take = TakeSideOperation::new(run_id, "k1".into(), req);
    assert!(drive(take, context).await.unwrap().is_some());
    // The second start is outdated, so its end changes nothing, not even as the last attempt.
    let late = InterruptRunOperation::new(run_id, true, "late").since(Some(&second));
    assert_eq!(drive(late, context).await.unwrap(), Interrupted::Retry);
    let stored = stored_run(&runs, run_id).await;
    assert_eq!((stored.state, stored.attempts), (third.state, 3));
    let new = RunChange::Task(Box::new(make(12, "k3", 3)));
    drive(ChangeRunOperation::new(run_id, vec![new]), context)
        .await
        .unwrap();
    let interrupt = InterruptRunOperation::new(run_id, false, "lost").since(Some(&third));
    let verdict = drive(interrupt, context).await.unwrap();
    assert_eq!(verdict, Interrupted::Progressed);
}

// What a start of a run does after the next one began reaches neither the coordinator of that one
// nor its tasks: every coordinator counts its calls from one, so a late answer could pass there
// for the answer to another call.
#[tokio::test]
async fn late_start_ignored() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let record = runs.started().await;
    let Prepared::Ready(first) = runs.prepare(&record).await else {
        panic!("first start prepared");
    };
    let interrupt = InterruptRunOperation::new(record.run_id, false, "lost");
    drive(interrupt, context).await.unwrap();
    let Prepared::Ready(second) = runs.prepare(&first).await else {
        panic!("second start prepared");
    };
    let names: Vec<_> = (runs.host.sessions().0.into_iter().map(|(name, _)| name)).collect();
    let [old, new] = names.as_slice() else {
        panic!("two sessions: {names:?}");
    };
    let sent_to = |name: &String| {
        let sent = runs.host.sent.lock().unwrap();
        sent.iter().filter(|(session, _)| session == name).count()
    };
    let (before, others) = (sent_to(old), sent_to(new));

    let stat = HostRpcRequest::StorageStat {
        address: "aruna://results/none.txt".into(),
    };
    let late = AnswerCallOperation::new((*first).clone(), runs.call_node(), 1, stat);
    drive(late, context).await.unwrap();
    assert_eq!((sent_to(old), sent_to(new)), (before + 1, others));

    let event = task(TaskState::Started, None);
    let told = |attempt| ApplyEventOperation::new(record.run_id, &event).of_start(attempt);
    let refused = drive(told(first.attempts), context).await;
    assert!(
        matches!(refused, Err(CatalogError::Conflict(_))),
        "{refused:?}"
    );
    assert!(stored_run(&runs, record.run_id).await.steps.is_empty());
    drive(told(second.attempts), context).await.unwrap();
    let end = |run| FinishRunOperation::new(run, RunState::Failed, None);
    let refused = drive(end(&first), context).await;
    assert!(
        matches!(refused, Err(CatalogError::Conflict(_))),
        "{refused:?}"
    );
    let stored = stored_run(&runs, record.run_id).await;
    assert_eq!((stored.steps.len(), stored.state), (1, second.state));
    drive(end(&second), context).await.unwrap();
}

// The end of a run stops the jobs that nobody stopped before: those of tasks that still run, those
// whose task did not keep their id, and those of all cancelled tasks when the run failed or no
// coordinator reported the end.
#[tokio::test]
async fn end_stops_jobs() {
    use super::run::{FinalizeRunOperation, Stops};
    use super::tasks::SetAsideOperation;
    use crate::jobs::store::row_calls::{insert_job, read_job_record};
    use aruna_core::structs::execution::job::identity::JobState;
    use aruna_core::structs::execution::job::input::JobPayload;
    use aruna_core::structs::execution::job::local::{JobRecord, user_dedup_key};

    use RunState::{Cancelled, Failed, Unknown};
    let kinds = [
        (Stops::Running, Cancelled, [true, false, true]),
        (Stops::Running, Failed, [true, true, true]),
        (Stops::Running, Unknown, [true, true, true]),
        (Stops::All, Cancelled, [true, true, true]),
        (Stops::All, Unknown, [true, true, true]),
    ];
    // A first start has its tasks in the list, a further one has those of the first set aside.
    for ((stops, end, stopped), attempts) in
        kinds.into_iter().flat_map(|kind| [(kind, 1), (kind, 2)])
    {
        let runs = runs().await;
        let (context, node) = (&runs.fixture.context, runs.fixture.node);
        let run_id = runs.started().await.run_id;
        let store = async |record: &WorkflowRunRecord| {
            let (key, row) = (run_key(run_id).to_vec(), record.to_bytes().unwrap());
            write(context, WORKFLOW_RUN_KEYSPACE, key, row).await;
        };
        let mut record = stored_run(&runs, run_id).await;
        (record.local_only, record.attempts, record.state) = (true, attempts, RunState::Running);
        store(&record).await;

        let jobs = [12, 13, 14].map(|seed| JobId::from_bytes([seed; 16]));
        let states = [RunState::Running, Cancelled, Cancelled];
        let mut changes = Vec::new();
        for (number, (job_id, state)) in jobs.into_iter().zip(states).enumerate() {
            let probe = JobPayload::Probe {
                steps: 1,
                step_sleep_ms: 0,
                fail_at: None,
                panic_at: None,
                cleanup_marker: None,
            };
            let alice = runs.fixture.alice.user_id;
            let (id, key) = (number as u64 + 1, format!("k{number}"));
            let dedup = user_dedup_key(alice, &child_key(run_id, &key, id, 1));
            let job = JobRecord::new(job_id, probe, alice, node, 1, 1, Some(dedup));
            drive(insert_job(&job), context).await.unwrap();
            let mut task = changed_task(&record, state);
            (task.task_id, task.state) = (id, state);
            task.task_key = format!("{key}/run-{id}-1");
            // The last job was accepted, but its task did not keep the id.
            task.child_job_id = (number < 2).then_some(job_id);
            changes.push(RunChange::Task(Box::new(task)));
        }
        drive(ChangeRunOperation::new(run_id, changes), context)
            .await
            .unwrap();
        let mut record = stored_run(&runs, run_id).await;
        if attempts > 1 {
            let aside = SetAsideOperation::new(run_id, attempts);
            record = drive(aside, context).await.unwrap();
        }
        record.state = end;
        store(&record).await;

        let finalize = FinalizeRunOperation::new(run_id, (node, record.realm_id)).stops(stops);
        drive(finalize, context).await.unwrap();
        for (job_id, stopped) in jobs.into_iter().zip(stopped) {
            let job = drive(read_job_record(job_id), context).await.unwrap();
            let ended = job.expect("the job").state == JobState::Cancelled;
            assert_eq!(ended, stopped, "{stops:?} {end:?} {attempts} {job_id}");
        }
        let tasks = drive(super::RunTasksOperation::new(run_id), context);
        let tasks = tasks.await.unwrap();
        // A run without a verdict leaves the states of its tasks as they are.
        let ended = |task: &WorkflowTaskRecord| end == Unknown || task.state == Cancelled;
        assert!(tasks.len() == 3 && (attempts == 1 || tasks.iter().all(ended)));
    }
}

// The run of a creator whose account was switched off ends with its steps, also when that person
// lost every right in the run's group. The run of an active person goes on.
#[tokio::test]
async fn switched_off_ends() {
    use crate::jobs::store::row_calls::{insert_job, read_job_record};
    use crate::node::stop_work::StopWorkOperation;
    use crate::tests::records::account_row;
    use aruna_core::keyspaces::{JOB_KEYSPACE, USER_KEYSPACE};
    use aruna_core::structs::execution::job::identity::JobState;
    use aruna_core::structs::execution::job::input::JobPayload;
    use aruna_core::structs::execution::job::local::{JobRecord, job_record_key};
    use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;

    let off: &[(&str, &str)] = &[(DEACTIVATED_ATTRIBUTE, "true")];
    let ends = [
        (off, RunState::Cancelled, [JobState::Cancelled; 2]),
        (
            &[],
            RunState::Queued,
            [JobState::Queued, JobState::AwaitingKey],
        ),
    ];
    for (marks, run_state, job_states) in ends {
        let runs = runs().await;
        let (context, (node, realm_id)) = (&runs.fixture.context, runs.serving());
        let alice = runs.fixture.alice.user_id;
        let mut record = runs.started().await;
        (record.group_id, record.local_only) = (runs.fixture.group_b, true);
        let (key, row) = (run_key(record.run_id).to_vec(), record.to_bytes().unwrap());
        write(context, WORKFLOW_RUN_KEYSPACE, key, row).await;
        let child = JobId::from_bytes([7; 16]);
        let probe = JobPayload::Probe {
            steps: 1,
            step_sleep_ms: 0,
            fail_at: None,
            panic_at: None,
            cleanup_marker: None,
        };
        // A job that waits for a key stands in no index, so only the cancel of its run finds it.
        let mut job = JobRecord::new(child, probe, alice, node, 1, 1, None);
        job.state = JobState::AwaitingKey;
        drive(insert_job(&job), context).await.unwrap();
        let mut task = changed_task(&record, RunState::Running);
        task.child_job_id = Some(child);
        let change = ChangeRunOperation::new(record.run_id, vec![RunChange::Task(Box::new(task))]);
        drive(change, context).await.unwrap();
        let account = account_row(alice, marks);
        write(context, USER_KEYSPACE, alice.to_bytes().to_vec(), account).await;

        // The pass leaves alone what began a moment ago.
        let parent = record.parent_job_id.unwrap();
        let mut job = drive(read_job_record(parent), context)
            .await
            .unwrap()
            .unwrap();
        job.created_at_ms = 1;
        let (key, row) = (job_record_key(parent).to_vec(), job.to_bytes().unwrap());
        write(context, JOB_KEYSPACE, key, row).await;

        let stop = StopWorkOperation::new(node, realm_id);
        drive(stop, context).await.unwrap();
        assert_eq!(stored_run(&runs, record.run_id).await.state, run_state);
        let jobs = [parent, child];
        for (job_id, state) in jobs.into_iter().zip(job_states) {
            let job = drive(read_job_record(job_id), context).await.unwrap();
            assert_eq!(job.unwrap().state, state, "{marks:?} {job_id}");
        }
    }
}

// Cancelling a run whose coordinator is gone also stops a job that was accepted before its id
// reached the task.
#[tokio::test]
async fn cancel_stops_lost() {
    use crate::jobs::store::row_calls::{insert_job, read_job_record};
    use aruna_core::structs::execution::job::identity::JobState;
    use aruna_core::structs::execution::job::input::JobPayload;
    use aruna_core::structs::execution::job::local::{JobRecord, user_dedup_key};

    let runs = runs().await;
    let (context, alice) = (&runs.fixture.context, runs.fixture.alice.clone());
    let run_id = runs.started().await.run_id;
    let mut record = stored_run(&runs, run_id).await;
    (record.local_only, record.attempts, record.state) = (true, 1, RunState::Running);
    let (key, row) = (run_key(run_id).to_vec(), record.to_bytes().unwrap());
    write(context, WORKFLOW_RUN_KEYSPACE, key, row).await;
    let probe = JobPayload::Probe {
        steps: 1,
        step_sleep_ms: 0,
        fail_at: None,
        panic_at: None,
        cleanup_marker: None,
    };
    let job_id = JobId::from_bytes([12; 16]);
    let dedup = user_dedup_key(alice.user_id, &child_key(run_id, "k0", 1, 1));
    let node = runs.fixture.node;
    let job = JobRecord::new(job_id, probe, alice.user_id, node, 1, 1, Some(dedup));
    drive(insert_job(&job), context).await.unwrap();
    let mut task = changed_task(&record, RunState::Queued);
    (task.task_id, task.child_job_id) = (1, None);
    task.task_key = "k0/run-1-1".into();
    let change = ChangeRunOperation::new(run_id, vec![RunChange::Task(Box::new(task))]);
    drive(change, context).await.unwrap();

    let cancel = CancelRunOperation::new(&alice, run_id, runs.serving());
    let cancelled = drive(cancel, context).await.unwrap();
    assert_eq!(cancelled.state, RunState::Cancelled);
    let job = drive(read_job_record(job_id), context).await.unwrap();
    assert_eq!(job.expect("the job").state, JobState::Cancelled);
}

// The node of a job may have missed the cancel of its run. Another cancel of the ended run sends
// the stop again, while a run that ended otherwise has nothing to cancel.
#[tokio::test]
async fn cancels_again() {
    use crate::jobs::store::row_calls::{insert_job, read_job_record};
    use aruna_core::structs::execution::job::identity::JobState;
    use aruna_core::structs::execution::job::input::JobPayload;
    use aruna_core::structs::execution::job::local::JobRecord;

    let runs = runs().await;
    let (context, alice) = (&runs.fixture.context, runs.fixture.alice.clone());
    let run_id = runs.started().await.run_id;
    let probe = JobPayload::Probe {
        steps: 1,
        step_sleep_ms: 0,
        fail_at: None,
        panic_at: None,
        cleanup_marker: None,
    };
    let job_id = JobId::from_bytes([12; 16]);
    let job = JobRecord::new(job_id, probe, alice.user_id, runs.fixture.node, 1, 1, None);
    drive(insert_job(&job), context).await.unwrap();
    let mut record = stored_run(&runs, run_id).await;
    let mut task = changed_task(&record, RunState::Cancelled);
    (task.task_id, task.child_job_id) = (1, Some(job_id));
    let change = ChangeRunOperation::new(run_id, vec![RunChange::Task(Box::new(task))]);
    drive(change, context).await.unwrap();

    (record.local_only, record.attempts) = (true, 1);
    for (state, stopped) in [
        (RunState::Failed, false),
        (RunState::Cancelled, true),
        (RunState::Cancelled, true),
    ] {
        record.state = state;
        let (key, row) = (run_key(run_id).to_vec(), record.to_bytes().unwrap());
        write(context, WORKFLOW_RUN_KEYSPACE, key, row).await;
        let cancel = CancelRunOperation::new(&alice, run_id, runs.serving());
        match drive(cancel, context).await {
            Ok(run) => assert!(stopped && run.state == RunState::Cancelled, "{state:?}"),
            Err(CatalogError::Conflict(_)) => assert!(!stopped, "{state:?} is refused"),
            Err(error) => panic!("{state:?}: {error}"),
        }
        let job = drive(read_job_record(job_id), context).await.unwrap();
        let ended = job.expect("the job").state == JobState::Cancelled;
        assert_eq!(ended, stopped, "{state:?}");
    }
}

// Cancelling a continued run stops both current tasks and leftover side tasks (including a
// pre-change row with no job name).
#[tokio::test]
async fn cancels_continued_run() {
    use super::tasks::SetAsideOperation;
    use crate::jobs::store::row_calls::{insert_job, read_job_record};
    use aruna_core::structs::execution::job::identity::JobState;
    use aruna_core::structs::execution::job::input::JobPayload;
    use aruna_core::structs::execution::job::local::JobRecord;

    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.user_id;
    let mut record = runs.started().await;
    record = stored_run(&runs, record.run_id).await;
    record.local_only = true;
    record.attempts = 2;
    record.state = RunState::Running;
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        run_key(record.run_id).to_vec(),
        record.to_bytes().unwrap(),
    )
    .await;

    let probe = || JobPayload::Probe {
        steps: 1,
        step_sleep_ms: 0,
        fail_at: None,
        panic_at: None,
        cleanup_marker: None,
    };
    let done_id = JobId::from_bytes([14; 16]);
    let current_id = JobId::from_bytes([11; 16]);
    let side_id = JobId::from_bytes([12; 16]);
    let legacy_id = JobId::from_bytes([13; 16]);
    for id in [current_id, side_id, legacy_id] {
        let job = JobRecord::new(id, probe(), alice, runs.fixture.node, 1, 1, None);
        drive(insert_job(&job), context).await.unwrap();
    }

    let make = |id: u64, key: &str, job_id: JobId| {
        let mut task = changed_task(&record, RunState::Running);
        task.task_id = id;
        task.task_key = key.into();
        task.child_job_id = Some(job_id);
        task
    };
    drive(
        ChangeRunOperation::new(
            record.run_id,
            vec![
                RunChange::Task(Box::new(make(1, "k1/run-1-1", side_id))),
                RunChange::Task(Box::new(make(2, "legacy-key", legacy_id))),
                RunChange::Task(Box::new({
                    let mut done = make(3, "k4/run-3-1", done_id);
                    done.state = RunState::Succeeded;
                    done
                })),
            ],
        ),
        context,
    )
    .await
    .unwrap();
    drive(SetAsideOperation::new(record.run_id, 2), context)
        .await
        .unwrap();
    drive(
        ChangeRunOperation::new(
            record.run_id,
            vec![RunChange::Task(Box::new(make(
                3,
                "k3/run-3-1.restart1",
                current_id,
            )))],
        ),
        context,
    )
    .await
    .unwrap();

    let cancel = CancelRunOperation::new(&runs.fixture.alice, record.run_id, runs.serving());
    let ended = drive(cancel, context).await.unwrap();
    assert_eq!(ended.state, RunState::Cancelled);
    for id in [current_id, side_id, legacy_id] {
        let job = drive(read_job_record(id), context).await.unwrap().unwrap();
        assert_eq!(job.state, JobState::Cancelled, "job {id} was not stopped");
    }

    // What the last start did not repeat is back in the list, under a free number if needed.
    let tasks = drive(super::RunTasksOperation::new(record.run_id), context)
        .await
        .unwrap();
    let shown: Vec<_> = tasks
        .iter()
        .map(|task| (task.task_id, task.state, task.child_job_id))
        .collect();
    assert_eq!(
        shown,
        [
            (1, RunState::Cancelled, Some(side_id)),
            (2, RunState::Cancelled, Some(legacy_id)),
            (3, RunState::Running, Some(current_id)),
            (4, RunState::Succeeded, Some(done_id)),
        ]
    );
    let ended = stored_run(&runs, record.run_id).await;
    let succeeded: u64 = ended.steps.iter().map(|step| step.succeeded).sum();
    assert_eq!(
        (
            ended.steps.iter().map(|step| step.total()).sum::<u64>(),
            succeeded
        ),
        (4, 1)
    );
}

fn mcp_deny(expression: &str) -> aruna_core::request_policy::RequestPolicy {
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    RequestPolicy {
        policy_id: Ulid::from_parts(8, 8),
        name: "deny-mcp".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: expression.to_string(),
        enabled: true,
    }
}

/// Grants `alice` viewer READ on `group_b` with `policies`, so bucket `shared` enforces them.
async fn seed_shared_policy(runs: &Runs, policies: Vec<aruna_core::request_policy::RequestPolicy>) {
    use aruna_core::keyspaces::AUTH_KEYSPACE;
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;
    let fixture = &runs.fixture;
    let realm_id = fixture.alice.realm_id;
    let actor = Actor {
        node_id: fixture.node,
        user_id: fixture.bob.user_id,
        realm_id,
    };
    let mut doc = GroupAuthorizationDocument::default_group_doc(
        fixture.bob.user_id,
        realm_id,
        fixture.group_b,
    );
    for role in doc.roles.values_mut() {
        if role.name == "viewer" {
            role.assigned_users.insert(fixture.alice.user_id);
        }
    }
    doc.policies = policies;
    write(
        &fixture.context,
        AUTH_KEYSPACE,
        fixture.group_b.to_bytes().to_vec(),
        doc.to_bytes(&actor).unwrap(),
    )
    .await;
}

// Starting and planning a run enforce assistant-tool policies on another group's pinned inputs,
// s3:// values and folders, while REST calls and groups without policies keep working.
#[tokio::test]
async fn tool_policy_start() {
    use super::plan::PlanRunOperation;
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = &runs.fixture.alice;
    aruna_runner::testing::seed_bucket(
        context,
        "shared",
        runs.fixture.group_b,
        runs.fixture.bob.user_id,
        Vec::new(),
    )
    .await;
    let ver_pin = Ulid::from_bytes([81; 16]);
    let ver_val = Ulid::from_bytes([82; 16]);
    let ver_a = Ulid::from_bytes([83; 16]);
    let ver_b = Ulid::from_bytes([84; 16]);
    seed_object(&runs, "shared", "pinned.txt", ver_pin).await;
    seed_object(&runs, "shared", "val.txt", ver_val).await;
    seed_object(&runs, "shared", "dir/a.txt", ver_a).await;
    seed_object(&runs, "shared", "dir/secret.txt", ver_b).await;

    let tool = Some("mcp:start_workflow_run".to_string());
    let start = |req: RunRequest, tool: Option<String>| {
        drive(
            StartRunOperation::new(alice, runs.serving(), req).for_tool(tool),
            context,
        )
    };
    let pin_req = || {
        let mut req = runs.request(None, json!({"message": "Hola"}));
        req.inputs.push(PinnedInput {
            name: "reads".into(),
            bucket: "shared".into(),
            key: "pinned.txt".into(),
            version_id: ver_pin,
            source_node_id: None,
        });
        req
    };
    let val_req = || runs.request(None, json!({"file": "s3://shared/val.txt"}));
    let dir_req = || runs.request(None, json!({"dir": "s3://shared/dir/"}));

    // Without policies on group_b, naming the assistant tool changes nothing.
    seed_shared_policy(&runs, Vec::new()).await;
    assert!(start(pin_req(), tool.clone()).await.is_ok());
    assert!(start(val_req(), tool.clone()).await.is_ok());
    assert!(start(dir_req(), tool.clone()).await.is_ok());

    // A rule forbidding mcp: refuses pinned inputs, s3:// values and folders with the tool.
    seed_shared_policy(&runs, vec![mcp_deny("operation.startsWith('mcp:')")]).await;
    for req in [pin_req(), val_req(), dir_req()] {
        assert_eq!(
            start(req.clone(), tool.clone()).await,
            Err(CatalogError::Forbidden)
        );
        assert!(start(req, None).await.is_ok());
    }

    // PlanRunOperation checks pinned inputs against the tool policy too.
    let plan = |tool: Option<String>| {
        let ingress = runs.call_node().ingress;
        drive(
            PlanRunOperation::new(alice, ingress, pin_req()).for_tool(tool),
            context,
        )
    };
    assert_eq!(
        plan(Some("mcp:plan_workflow_run".into())).await,
        Err(CatalogError::Forbidden)
    );
    assert!(plan(None).await.is_ok());

    // A per-key folder rule omits the blocked entry under the tool and keeps it without one.
    let path_rule = mcp_deny("operation.startsWith('mcp:') && path.endsWith('/secret.txt')");
    seed_shared_policy(&runs, vec![path_rule]).await;
    let mcp_run = start(dir_req(), tool).await.unwrap().record;
    let mcp_keys: Vec<_> = mcp_run
        .directory_pins
        .iter()
        .map(|p| p.key.as_str())
        .collect();
    assert_eq!(mcp_keys, ["dir/a.txt"]);
    let rest_run = start(dir_req(), None).await.unwrap().record;
    assert_eq!(rest_run.directory_pins.len(), 2);

    // A rule about the name of the folder alone keeps neither the folder nor its entries out.
    let name_rule = mcp_deny("operation.startsWith('mcp:') && path.endsWith('/shared/dir')");
    seed_shared_policy(&runs, vec![name_rule]).await;
    let named = start(dir_req(), Some("mcp:start_workflow_run".into())).await;
    assert_eq!(named.unwrap().record.directory_pins.len(), 2);
    // Nor when the run is repeated with the folder it kept, however its name was spelled.
    let bare = "s3://shared/dir".to_string();
    let placed = format!("{bare}?node={}", runs.serving().0);
    let bare_req = |dir: String| runs.request(None, json!({"dir": dir}));
    for (request, spelled) in [
        (dir_req(), "/shared/dir"),
        (bare_req(bare), "/shared/dir/"),
        (bare_req(placed), "/shared/dir/"),
    ] {
        let rule = format!("operation.startsWith('mcp:') && path.endsWith('{spelled}')");
        seed_shared_policy(&runs, vec![mcp_deny(&rule)]).await;
        let first = start(request.clone(), Some("mcp:start_workflow_run".into())).await;
        let first = first.unwrap().record;
        let again = StartRunOperation::new(alice, runs.serving(), request)
            .for_tool(Some("mcp:rerun_workflow".into()))
            .with_directories(first.directory_pins, first.directory_roots);
        let again = drive(again, context).await.unwrap().record;
        assert_eq!(again.directory_pins.len(), 2, "{spelled}");
    }
}

// A link in a bucket that allows assistants does not lead one into a group that forbids them, as a
// pinned input, a value, an entry of a folder or in a plan. A person follows it as before.
#[tokio::test]
async fn tool_policy_links() {
    use super::plan::PlanRunOperation;
    use aruna_core::structs::storage::link::LinkTarget;
    use aruna_core::structs::storage::replication::VersionedObjectArn;
    let runs = runs().await;
    let (context, alice) = (&runs.fixture.context, &runs.fixture.alice);
    for (bucket, group, owner) in [
        ("shared", runs.fixture.group_b, runs.fixture.bob.user_id),
        ("open", runs.fixture.group_a, alice.user_id),
    ] {
        aruna_runner::testing::seed_bucket(context, bucket, group, owner, Vec::new()).await;
    }
    let version = |seed: u8| Ulid::from_bytes([seed; 16]);
    let link = |bucket: &str, key: &str, version, group_id| {
        let target = LinkTarget {
            arn: VersionedObjectArn {
                realm_id: alice.realm_id,
                node_id: runs.fixture.node,
                bucket: bucket.to_string(),
                key: key.to_string(),
                version,
            },
            group_id,
        };
        Some(target.binding())
    };
    let (group_a, group_b) = (runs.fixture.group_a, runs.fixture.group_b);
    seed_object(&runs, "shared", "secret.txt", version(91)).await;
    let secret = link("shared", "secret.txt", version(91), group_b);
    seed_version(&runs, ("open", "alias.txt", version(92)), secret.clone()).await;
    seed_version(&runs, ("open", "dir/alias.txt", version(93)), secret).await;
    seed_object(&runs, "open", "dir/plain.txt", version(94)).await;
    let alias = link("open", "alias.txt", version(92), group_a);
    seed_version(&runs, ("open", "twice.txt", version(95)), alias).await;
    let circle = link("open", "circle.txt", version(96), group_a);
    seed_version(&runs, ("open", "circle.txt", version(96)), circle).await;
    seed_shared_policy(&runs, vec![mcp_deny("operation.startsWith('mcp:')")]).await;

    let start = |req: RunRequest, tool: Option<&str>| {
        let start = StartRunOperation::new(alice, runs.serving(), req);
        drive(start.for_tool(tool.map(str::to_string)), context)
    };
    let pinned = |key: &str, version_id| {
        let mut req = runs.request(None, json!({"message": "Hola"}));
        req.inputs.push(PinnedInput {
            name: "reads".into(),
            bucket: "open".into(),
            key: key.into(),
            version_id,
            source_node_id: None,
        });
        req
    };
    let value = runs.request(None, json!({"file": "s3://open/alias.txt"}));
    let tool = Some("mcp:start_workflow_run");
    for req in [
        pinned("alias.txt", version(92)),
        pinned("twice.txt", version(95)),
        value,
    ] {
        assert_eq!(start(req.clone(), tool).await, Err(CatalogError::Forbidden));
        assert!(start(req, None).await.is_ok());
    }
    assert!(start(pinned("circle.txt", version(96)), tool).await.is_ok());

    for (tool, keys) in [
        (tool, vec!["dir/plain.txt"]),
        (None, vec!["dir/alias.txt", "dir/plain.txt"]),
    ] {
        let folder = runs.request(None, json!({"dir": "s3://open/dir/"}));
        let pins = start(folder, tool).await.unwrap().record.directory_pins;
        let mut found: Vec<_> = pins.iter().map(|pin| pin.key.as_str()).collect();
        found.sort();
        assert_eq!(found, keys);
    }

    let plan = |tool: Option<&str>| {
        let request = pinned("alias.txt", version(92));
        let plan = PlanRunOperation::new(alice, runs.call_node().ingress, request);
        drive(plan.for_tool(tool.map(str::to_string)), context)
    };
    let refused = plan(Some("mcp:plan_workflow_run")).await;
    assert_eq!(refused, Err(CatalogError::Forbidden));
    assert!(plan(None).await.is_ok());
}

// Repeat and resume refuse a run that read a bucket whose group forbids mcp: when called from
// an assistant tool, and succeed without a tool.
#[tokio::test]
async fn tool_policy_follow() {
    use super::control::{Follow, FollowRunOperation};
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = &runs.fixture.alice;
    aruna_runner::testing::seed_bucket(
        context,
        "shared",
        runs.fixture.group_b,
        runs.fixture.bob.user_id,
        Vec::new(),
    )
    .await;
    let ver = Ulid::from_bytes([85; 16]);
    seed_object(&runs, "shared", "val.txt", ver).await;
    seed_shared_policy(&runs, Vec::new()).await;

    let req = runs.request(None, json!({"file": "s3://shared/val.txt"}));
    let mut source = runs.start(alice, req).await.unwrap().record;
    source.state = RunState::Succeeded;
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        run_key(source.run_id).to_vec(),
        source.to_bytes().unwrap(),
    )
    .await;

    seed_shared_policy(&runs, vec![mcp_deny("operation.startsWith('mcp:')")]).await;
    for (how, tool) in [
        (Follow::Repeat, "mcp:repeat_workflow_run"),
        (Follow::Resume, "mcp:resume_workflow_run"),
    ] {
        let refused = drive(
            FollowRunOperation::new(alice, runs.serving(), source.run_id, how)
                .for_tool(Some(tool.to_string())),
            context,
        )
        .await;
        assert_eq!(refused, Err(CatalogError::Forbidden), "{how:?}");
        let allowed = drive(
            FollowRunOperation::new(alice, runs.serving(), source.run_id, how),
            context,
        )
        .await;
        assert!(allowed.is_ok(), "{how:?}: {allowed:?}");
    }
}

#[test]
fn snapshot_bounds_pages() {
    use aruna_core::structs::execution::workflow_run::{LogHead, encode_page, head_key, page_key};
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_workflow_contract::preflight::RunLogPage;

    let mut record = sample_run();
    let run_id = record.run_id;
    let auth = AuthContext::new(record.created_by, record.realm_id);
    let access = crate::workflows::Access {
        read: true,
        write: true,
    };
    let head = |pages| {
        let bytes = LogHead {
            pages,
            entries: 1,
            begun: true,
            last_seq: Some(u64::from(pages)),
        }
        .to_bytes()
        .unwrap();
        IoResult::Values(vec![Some(bytes.into())])
    };
    let page_val = |entries| {
        let bytes = encode_page(&RunLogPage { entries }).unwrap();
        IoResult::Values(vec![Some(bytes.into())])
    };
    let plain = |seq| RunLogEntry::Change {
        seq,
        change_json: json!({"change": "started"}),
    };
    let results = |seq, values| RunLogEntry::Change {
        seq,
        change_json: json!({"change": "outputs", "schema": {}, "values": values}),
    };

    // A running run does not touch the run log.
    let mut running = RunSnapshotOperation::new(&auth, run_id);
    assert!(matches!(running.first(), Ok(Next::Call(IoCall::Child(_)))));
    let done = running
        .next(child::<_, CatalogError>(Ok((record.clone(), access))))
        .unwrap();
    let Next::Done(snap) = done else {
        panic!("expected done for running run");
    };
    assert_eq!(snap.result_values, None);

    // A caller who may not read the run gets NotFound before reading the log.
    let mut denied = RunSnapshotOperation::new(&auth, run_id);
    assert!(matches!(denied.first(), Ok(Next::Call(IoCall::Child(_)))));
    let err = denied.next(child::<(WorkflowRunRecord, crate::workflows::Access), _>(
        Err(CatalogError::NotFound),
    ));
    assert_eq!(err, Err(CatalogError::NotFound));

    // A succeeded run with 5 pages reads at most head + page 4 + page 3.
    record.state = RunState::Succeeded;
    let mut missing = RunSnapshotOperation::new(&auth, run_id);
    assert!(matches!(missing.first(), Ok(Next::Call(IoCall::Child(_)))));
    let call = missing
        .next(child::<_, CatalogError>(Ok((record.clone(), access))))
        .unwrap();
    assert_eq!(
        call,
        Next::Call(IoCall::Read(vec![(RUN_LOG_KEYSPACE, head_key(run_id))]))
    );
    let call = missing.next(head(5)).unwrap();
    assert_eq!(
        call,
        Next::Call(IoCall::Read(vec![(RUN_LOG_KEYSPACE, page_key(run_id, 4))]))
    );
    let call = missing.next(page_val(vec![plain(5)])).unwrap();
    assert_eq!(
        call,
        Next::Call(IoCall::Read(vec![(RUN_LOG_KEYSPACE, page_key(run_id, 3))]))
    );
    let Next::Done(snap) = missing.next(page_val(vec![plain(4)])).unwrap() else {
        panic!("must stop after two pages");
    };
    assert_eq!(snap.result_values, None);

    // Results on page 3 (the page before last) are found on the second page read.
    let mut prev = RunSnapshotOperation::new(&auth, run_id);
    prev.first().unwrap();
    prev.next(child::<_, CatalogError>(Ok((record.clone(), access))))
        .unwrap();
    prev.next(head(5)).unwrap();
    prev.next(page_val(vec![plain(5)])).unwrap();
    let Next::Done(snap) = prev
        .next(page_val(vec![results(4, json!({"code": 1}))]))
        .unwrap()
    else {
        panic!("expected values from previous page");
    };
    assert_eq!(
        snap.result_values.map(Value::Object),
        Some(json!({"code": 1}))
    );

    // Results or a new Begin on the last page stop after one page read.
    let mut hit = RunSnapshotOperation::new(&auth, run_id);
    hit.first().unwrap();
    hit.next(child::<_, CatalogError>(Ok((record.clone(), access))))
        .unwrap();
    hit.next(head(5)).unwrap();
    let Next::Done(snap) = hit
        .next(page_val(vec![results(5, json!({"code": 2}))]))
        .unwrap()
    else {
        panic!("expected values from last page");
    };
    assert_eq!(
        snap.result_values.map(Value::Object),
        Some(json!({"code": 2}))
    );

    let mut fresh = RunSnapshotOperation::new(&auth, run_id);
    fresh.first().unwrap();
    fresh
        .next(child::<_, CatalogError>(Ok((record, access))))
        .unwrap();
    fresh.next(head(5)).unwrap();
    let begin = RunLogEntry::Begin {
        run_start_json: json!({}),
    };
    let Next::Done(snap) = fresh.next(page_val(vec![begin, plain(5)])).unwrap() else {
        panic!("must stop at Begin on last page");
    };
    assert_eq!(snap.result_values, None);
}
