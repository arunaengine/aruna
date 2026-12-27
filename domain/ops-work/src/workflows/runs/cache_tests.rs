//! Tests of the task cache, resume and repeat on memory storage: scopes, verdicts, reuse within a
//! group, isolation of groups, the READ recheck, anonymous foreign hits and the lineage of runs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::keyspaces::{RUN_LOG_KEYSPACE, WORKFLOW_CACHE_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{JobRecord, JobResultPayload};
use aruna_core::structs::execution::workflow_run::{
    CacheScope, RunFile, RunState, WorkflowCacheRecord, WorkflowRunRecord, cache_row, run_key,
    waiting_key,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_ops_data::s3::object::put::{PutObjectError, PutObjectOperation, PutObjectResult};
use aruna_ops_data::testing_objects::put_config;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::read_value;
use aruna_workflow_contract::host::{SavedResults, SecretPlaceholder, StartTask, TaskFinished};
use aruna_workflow_contract::message::HostToCoordinator;
use aruna_workflow_contract::preflight::RunLogEntry;
use aruna_workflow_contract::{HostRpcRequest, HostRpcResult};
use serde_json::json;
use ulid::Ulid;

use super::super::control::{Follow, FollowRunOperation};
use super::super::events::{ReadEventsOperation, task_json};
use super::super::log::{AppendLogOperation, LoadLogOperation};
use super::super::reads::GetTaskOperation;
use super::super::run::{AnswerCallOperation, FinishRunOperation, Prepared};
use super::super::tasks::{RunTaskOperation, task_key_of, task_record};
use super::super::tests::{Runs, changed_task, runs, sample_run, start_task};
use super::super::{ChangeRunOperation, RunChange};
use super::{
    CacheEntry, CacheHit, LookupCacheOperation, StoreCacheOperation, deterministic, namespaces,
    task_scope,
};
use crate::jobs::store::row_calls::insert_job;
use crate::workflows::CatalogError;
use crate::workflows::tests::write;

/// A task whose result depends only on its key: no network or secrets, a pinned image.
fn pinned_task() -> StartTask {
    let mut task = start_task();
    task.image = Some(format!("debian@sha256:{}", "a".repeat(64)));
    task
}

/// The runs' context with a file system blob store below `root`, so objects can be written.
async fn blobs(runs: &Runs, root: &std::path::Path) -> DriverContext {
    aruna_runner::testing::with_blob(&runs.fixture.context, root).await
}

async fn put(
    runs: &Runs,
    context: &DriverContext,
    (bucket, key): (&str, &str),
    data: &'static [u8],
) -> Ulid {
    let fixture = &runs.fixture;
    let config = put_config(
        fixture.alice.realm_id,
        fixture.group_a,
        fixture.node,
        bucket,
        key,
        data,
    );
    let put = drive(PutObjectOperation::new(config), context).await;
    let put: Result<PutObjectResult, PutObjectError> = put;
    put.expect("the object is written").version_id
}

fn output(key: &str, version: Option<Ulid>) -> RunFile {
    RunFile {
        name: "out.txt".into(),
        bucket: Some("results".into()),
        key: Some(key.into()),
        version_id: version.map(|version| version.to_string()),
        ..RunFile::default()
    }
}

fn entry(task_key: &str, outputs: Vec<RunFile>) -> CacheEntry {
    CacheEntry {
        task_key: task_key.into(),
        outputs,
        stdout_tail: b"said".to_vec(),
        stderr_tail: Vec::new(),
        deterministic: true,
        has_secrets: false,
        storage_rules: Vec::new(),
    }
}

async fn lookup(
    context: &DriverContext,
    run: &WorkflowRunRecord,
    scope: CacheScope,
    key: &str,
) -> Option<CacheHit> {
    let lookup = LookupCacheOperation::new(run, scope, key);
    drive(lookup, context).await.expect("the cache is read")
}

/// The same run as created by another caller of another group, or of the same group.
fn run_of(run: &WorkflowRunRecord, auth: &AuthContext, group: Ulid) -> WorkflowRunRecord {
    let mut other = run.clone();
    other.run_id = Ulid::from_bytes([42; 16]);
    other.workflow_id = Ulid::from_bytes([43; 16]);
    other.created_by = auth.user_id;
    other.group_id = group;
    other
}

/// The first start of a new run of alice's group, whose jobs run on this node alone.
async fn local_run(runs: &Runs) -> WorkflowRunRecord {
    let mut record = runs.started().await;
    record.local_only = true;
    let (key, row) = (run_key(record.run_id).to_vec(), record.to_bytes().unwrap());
    write(&runs.fixture.context, WORKFLOW_RUN_KEYSPACE, key, row).await;
    next_start(runs, &record).await
}

async fn next_start(runs: &Runs, record: &WorkflowRunRecord) -> WorkflowRunRecord {
    match runs.prepare(record).await {
        Prepared::Ready(record) => *record,
        other => panic!("the start is prepared: {other:?}"),
    }
}

/// Gives the task a job that ended well, which the next call for the task finds.
async fn end_job(runs: &Runs, run: &WorkflowRunRecord, request: &StartTask) {
    let context = &runs.fixture.context;
    let job_id = JobId::from_bytes(run.run_id.to_bytes());
    let probe = JobPayload::Probe {
        steps: 1,
        step_sleep_ms: 0,
        fail_at: None,
        panic_at: None,
        cleanup_marker: None,
    };
    let mut job = JobRecord::new(job_id, probe, run.created_by, run.node_id, 1, 1, None);
    job.state = JobState::Succeeded;
    job.result = Some(JobResultPayload::Execution {
        exit_code: Some(0),
        workspace_bucket: None,
        outputs: Vec::new(),
        stdout: "said".into(),
        stderr: String::new(),
        output_digest: None,
    });
    drive(insert_job(&job), context).await.unwrap();
    let key = task_key_of(&request.task_key_seed);
    let mut task = task_record(run, request, &key, RunState::Running);
    task.child_job_id = Some(job_id);
    let change = ChangeRunOperation::new(run.run_id, vec![RunChange::Task(Box::new(task))]);
    drive(change, context).await.unwrap();
}

/// Answers the call for a task whose job ended or that a saved result answers.
async fn run_task(runs: &Runs, run: &WorkflowRunRecord, request: &StartTask) {
    let finished = answer_task(runs, run, request).await;
    assert_eq!(finished.exit_code, Some(0), "{finished:?}");
}

/// Answers the call for a task. This node runs no jobs, so one that needs a job gets an error.
async fn answer_task(runs: &Runs, run: &WorkflowRunRecord, request: &StartTask) -> TaskFinished {
    let ingress = runs.call_node().ingress;
    let task = RunTaskOperation::new(run.clone(), ingress, Box::new(request.clone()));
    let task = drive(task, &runs.fixture.context);
    let answered = tokio::time::timeout(Duration::from_secs(60), task).await;
    let answered = answered.expect("nothing is left to run").unwrap();
    let HostRpcResult::TaskFinished(finished) = answered else {
        panic!("a finished task: {answered:?}");
    };
    *finished
}

/// The next attempt of the task as the engine asks for it.
fn second_try(request: &StartTask) -> StartTask {
    StartTask {
        attempt: 2,
        name: "run-7-2".into(),
        ..request.clone()
    }
}

/// Sends the verdict of the workflow on an attempt as the coordinator does.
async fn judge(
    runs: &Runs,
    run: &WorkflowRunRecord,
    seq: u64,
    (task, attempt): (u64, u32),
    accepted: bool,
) -> HostRpcResult {
    let request = HostRpcRequest::RunLogAppend {
        seq,
        change_json: json!({
            "change": "validated",
            "task": task,
            "attempt": attempt,
            "accepted": accepted,
            "time": 5,
        }),
        is_event: true,
    };
    let call = AnswerCallOperation::new(run.clone(), runs.call_node(), seq, request);
    drive(call, &runs.fixture.context).await.unwrap()
}

/// A new run whose task `7` ended well and got this verdict.
async fn judged_run(runs: &Runs, request: &StartTask, accepted: bool) -> WorkflowRunRecord {
    let run = local_run(runs).await;
    end_job(runs, &run, request).await;
    run_task(runs, &run, request).await;
    let answer = judge(runs, &run, 1, (7, 1), accepted).await;
    assert_eq!(answer, HostRpcResult::RunLogAck { seq: 1 });
    run
}

/// The run whose saved result another run of the group gets for the task.
async fn producer(runs: &Runs, run: &WorkflowRunRecord, request: &StartTask) -> Option<Ulid> {
    let other = run_of(run, &runs.fixture.alice, run.group_id);
    let key = task_key_of(&request.task_key_seed);
    let hit = lookup(&runs.fixture.context, &other, CacheScope::Group, &key).await;
    hit.map(|hit| hit.record.producer_run_id)
}

// Only a deterministic task uses the run's scope; network, secrets, an unpinned image or an
// unpinned input narrow it to the run, as a repeat does for every task.
#[test]
fn narrows_scopes() {
    let mut run = sample_run();
    assert!(deterministic(&pinned_task()));
    assert_eq!(task_scope(&run, &pinned_task()), CacheScope::Group);
    let mut open = pinned_task();
    open.network_allowed = true;
    let mut secret = pinned_task();
    secret.secret_placeholders.push(SecretPlaceholder {
        name: "TOKEN".into(),
        placeholder: "@@TOKEN@@".into(),
        env_name: None,
    });
    let mut unpinned = pinned_task();
    unpinned.direct_inputs[0].address = "aruna://reads/a.txt".into();
    let mut undigested = pinned_task();
    undigested.direct_inputs[0].digest = String::new();
    for task in [open, secret, unpinned, undigested, start_task()] {
        assert!(!deterministic(&task), "{task:?}");
        assert_eq!(task_scope(&run, &task), CacheScope::Run);
    }
    run.cache_scope = CacheScope::Realm;
    let group = format!("group:{}", run.group_id);
    assert_eq!(namespaces(&run, CacheScope::Realm), [group, "realm".into()]);
    run.cache_scope = CacheScope::Run;
    assert_eq!(task_scope(&run, &pinned_task()), CacheScope::Run);
    assert_eq!(
        namespaces(&run, CacheScope::Run),
        [format!("run:{}", run.run_id)]
    );
}

// A result is reused across runs and workflows of its group, never by another group, never
// without READ on its outputs, and never once an output version is gone.
#[tokio::test]
async fn reuses_group_results() {
    let runs = runs().await;
    let root = tempfile::tempdir().unwrap();
    let context = &blobs(&runs, root.path()).await;
    let first = runs.started().await;
    let version = put(&runs, context, ("results", "hello/out.txt"), b"hello").await;
    let saved = entry("k1", vec![output("hello/out.txt", None)]);
    let store = StoreCacheOperation::new(&first, (1, 1), saved);
    let pinned = drive(store, context).await.unwrap();
    judge(&runs, &first, 1, (1, 1), true).await;
    assert_eq!(pinned[0].version_id, Some(version.to_string()));
    assert!(pinned[0].digest.is_some());

    let alice = runs.fixture.alice.clone();
    let other = run_of(&first, &alice, runs.fixture.group_a);
    let hit = lookup(context, &other, CacheScope::Group, "k1")
        .await
        .unwrap();
    assert!(!hit.foreign);
    assert_eq!(hit.record.outputs, pinned);
    assert_eq!(hit.record.stdout_tail, b"said");

    let bob = runs.fixture.bob.clone();
    let foreign = run_of(&first, &bob, runs.fixture.group_b);
    assert_eq!(
        lookup(context, &foreign, CacheScope::Group, "k1").await,
        None
    );
    let mut wide = first.clone();
    wide.cache_scope = CacheScope::Realm;
    let saved = entry("k2", vec![output("hello/out.txt", None)]);
    let shared = StoreCacheOperation::new(&wide, (2, 1), saved);
    drive(shared, context).await.unwrap();
    judge(&runs, &wide, 2, (2, 1), true).await;
    // The realm row is there, but bob may not read the outputs of group a.
    assert_eq!(
        lookup(context, &foreign, CacheScope::Realm, "k2").await,
        None
    );
    let stranger = runs.fixture.stranger.clone();
    let revoked = run_of(&first, &stranger, runs.fixture.group_a);
    assert_eq!(
        lookup(context, &revoked, CacheScope::Group, "k1").await,
        None
    );

    let namespace = format!("group:{}", first.group_id);
    let gone = WorkflowCacheRecord {
        task_key: "k3".into(),
        scope_namespace: namespace.clone(),
        exit_code: 0,
        outputs: vec![output("hello/out.txt", Some(Ulid::from_bytes([1; 16])))],
        stdout_tail: Vec::new(),
        stderr_tail: Vec::new(),
        created_at_ms: 1,
        producer_group_id: first.group_id,
        producer_run_id: first.run_id,
        deterministic: true,
        has_secrets: false,
        storage_rules: Vec::new(),
    };
    let row = cache_row(&namespace, "k3").to_vec();
    write(
        context,
        WORKFLOW_CACHE_KEYSPACE,
        row,
        gone.to_bytes().unwrap(),
    )
    .await;
    assert_eq!(lookup(context, &other, CacheScope::Group, "k3").await, None);
    let mut failed = gone;
    failed.task_key = "k4".into();
    failed.exit_code = 1;
    failed.outputs = pinned;
    let row = cache_row(&namespace, "k4").to_vec();
    write(
        context,
        WORKFLOW_CACHE_KEYSPACE,
        row,
        failed.to_bytes().unwrap(),
    )
    .await;
    assert_eq!(lookup(context, &other, CacheScope::Group, "k4").await, None);
}

/// Saves an accepted result of `run`, whose files were written with `rules`.
async fn saved_with(
    runs: &Runs,
    context: &DriverContext,
    (run, key, task): (&WorkflowRunRecord, &str, u64),
    rules: &[PlacementPolicyRef],
) {
    let mut result = entry(key, vec![output("hello/out.txt", None)]);
    result.storage_rules = rules.to_vec();
    let store = StoreCacheOperation::new(run, (task, 1), result);
    drive(store, context).await.unwrap();
    judge(runs, run, task, (task, 1), true).await;
}

// Runs with the same storage rules share their saved results, and no run gets one of a run with
// other rules. A run that found a rule after a step was sent keeps the result to itself. What the
// coordinator is told of the cache stays, so a resumed run repeats nothing.
#[tokio::test]
async fn separates_ruled_results() {
    let rule = |seed: u8| PlacementPolicyRef {
        policy_id: Ulid::from_bytes([seed; 16]),
        digest: [seed; 32],
    };
    let runs = runs().await;
    let root = tempfile::tempdir().unwrap();
    let context = &blobs(&runs, root.path()).await;
    put(&runs, context, ("results", "hello/out.txt"), b"hello").await;
    let run = runs.started().await;
    let change = ChangeRunOperation::new(run.run_id, vec![RunChange::Rules(vec![rule(1)])]);
    let ruled = drive(change, context).await.unwrap();
    let reader = |rules: &[PlacementPolicyRef]| WorkflowRunRecord {
        storage_rules: rules.to_vec(),
        ..run_of(&run, &runs.fixture.alice, run.group_id)
    };
    // The coordinator's older copy of the run knows nothing of the rule.
    saved_with(&runs, context, (&run, "k1", 1), &[rule(1)]).await;
    saved_with(&runs, context, (&run, "k2", 2), &[]).await;
    for (key, rules, shared) in [
        ("k1", vec![rule(1)], true),
        ("k1", vec![], false),
        ("k1", vec![rule(1), rule(2)], false),
        ("k2", vec![], false),
        ("k2", vec![rule(1)], false),
    ] {
        let hit = lookup(context, &reader(&rules), CacheScope::Group, key).await;
        assert_eq!(hit.is_some(), shared, "{key} with {rules:?}");
    }
    let own = lookup(context, &ruled, CacheScope::Run, "k2").await;
    assert!(own.is_some());

    let plain = runs.started().await;
    saved_with(&runs, context, (&plain, "k3", 1), &[]).await;
    let row = cache_row(&format!("group:{}", run.group_id), "k3").to_vec();
    let stored = read_value(&context.storage_handle, WORKFLOW_CACHE_KEYSPACE, row).await;
    assert!(stored.is_some(), "a run without rules saves where it did");

    next_start(&runs, &ruled).await;
    let namespace = runs
        .host
        .sent()
        .into_iter()
        .find_map(|message| match message {
            HostToCoordinator::RunStart(start) => start.cache_namespace,
            _ => None,
        });
    assert_eq!(namespace, Some(format!("group:{}", run.group_id)));
}

// A result that ended well for its job reaches the group only once the workflow accepted it, and
// never when it refused it, such as one without its output file.
#[tokio::test]
async fn shares_accepted_results() {
    let runs = runs().await;
    let request = pinned_task();
    for accepted in [false, true] {
        let run = local_run(&runs).await;
        end_job(&runs, &run, &request).await;
        run_task(&runs, &run, &request).await;
        assert_eq!(producer(&runs, &run, &request).await, None);
        judge(&runs, &run, 1, (7, 1), accepted).await;
        let shared = producer(&runs, &run, &request).await;
        assert_eq!(shared, accepted.then_some(run.run_id));
    }
}

// A refused result leaves what another run of the group saved for the same task.
#[tokio::test]
async fn refusal_keeps_others() {
    let runs = runs().await;
    let request = pinned_task();
    let good = judged_run(&runs, &request, true).await;
    let bad = judged_run(&runs, &request, false).await;
    let kept = producer(&runs, &bad, &request).await;
    assert_eq!(kept, Some(good.run_id));
}

// A refused saved result answers nobody again, but one that replaced it meanwhile stays.
#[tokio::test]
async fn drops_refused_hits() {
    let runs = runs().await;
    let request = pinned_task();
    for (accepted, replaced) in [(true, false), (false, false), (false, true)] {
        let maker = judged_run(&runs, &request, true).await;
        let run = local_run(&runs).await;
        run_task(&runs, &run, &request).await;
        let read = GetTaskOperation::new(&runs.fixture.alice, run.run_id, 7);
        assert!(drive(read, &runs.fixture.context).await.unwrap().cached);
        let next = match replaced {
            true => Some(judged_run(&runs, &request, true).await),
            false => None,
        };
        judge(&runs, &run, 1, (7, 1), accepted).await;
        let left = producer(&runs, &run, &request).await;
        let kept = next.or(accepted.then_some(maker)).map(|run| run.run_id);
        assert_eq!(left, kept, "accepted {accepted}, replaced {replaced}");
    }
}

// A task that leaves no result never reaches the group; one that replaces the saved result does
// so after its verdict.
#[tokio::test]
async fn follows_saved_setting() {
    let runs = runs().await;
    let first = judged_run(&runs, &pinned_task(), true).await.run_id;
    for (saved_results, replaces) in [(SavedResults::Ignore, false), (SavedResults::Replace, true)]
    {
        let request = StartTask {
            saved_results,
            ..pinned_task()
        };
        let run = local_run(&runs).await;
        end_job(&runs, &run, &request).await;
        run_task(&runs, &run, &request).await;
        assert_eq!(producer(&runs, &run, &request).await, Some(first));
        judge(&runs, &run, 1, (7, 1), true).await;
        let expected = if replaces { run.run_id } else { first };
        assert_eq!(producer(&runs, &run, &request).await, Some(expected));
    }
}

// Every start of a run judges its own attempts, also those with the numbers of an earlier start.
// A finished job that a start takes over is shared after the verdict of that start.
#[tokio::test]
async fn waits_per_start() {
    let runs = runs().await;
    let request = pinned_task();
    let first = local_run(&runs).await;
    end_job(&runs, &first, &request).await;
    run_task(&runs, &first, &request).await;
    let waits = async |run: &WorkflowRunRecord| {
        let key = waiting_key(run.run_id, run.attempts, 7, 1).to_vec();
        let storage = &runs.fixture.context.storage_handle;
        read_value(storage, RUN_LOG_KEYSPACE, key).await.is_some()
    };

    let second = next_start(&runs, &first).await;
    assert_eq!((first.attempts, second.attempts), (1, 2));
    judge(&runs, &second, 1, (7, 1), true).await;
    assert_eq!(producer(&runs, &first, &request).await, None);
    assert!(waits(&first).await && !waits(&second).await);

    run_task(&runs, &second, &request).await;
    assert_eq!(producer(&runs, &first, &request).await, None);
    assert!(waits(&second).await);
    judge(&runs, &second, 2, (7, 1), true).await;
    let shared = producer(&runs, &first, &request).await;
    assert_eq!(shared, Some(first.run_id));
    assert!(waits(&first).await && !waits(&second).await);
}

// A second attempt gets the result of the first when the workflow judged that one never, as when
// the coordinator could not fetch its files. It counts as run, and is shared after its verdict.
#[tokio::test]
async fn answers_unjudged_retry() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let mut open = pinned_task();
    open.network_allowed = true;
    let mut secret = pinned_task();
    secret.secret_placeholders.push(SecretPlaceholder {
        name: "TOKEN".into(),
        placeholder: "@@TOKEN@@".into(),
        env_name: None,
    });
    let cases = [(pinned_task(), true), (open, false), (secret, false)];
    for (number, (mut request, shares)) in cases.into_iter().enumerate() {
        request.task_key_seed = number.to_string();
        let run = local_run(&runs).await;
        end_job(&runs, &run, &request).await;
        run_task(&runs, &run, &request).await;
        run_task(&runs, &run, &second_try(&request)).await;
        let read = GetTaskOperation::new(&runs.fixture.alice, run.run_id, 7);
        let task = drive(read, context).await.unwrap();
        assert_eq!((task.attempt, task.cached), (2, false));
        assert_eq!(producer(&runs, &run, &request).await, None);

        judge(&runs, &run, 1, (7, 2), true).await;
        let shared = producer(&runs, &run, &request).await;
        assert_eq!(shared, shares.then_some(run.run_id), "case {number}");
        let scope = if shares {
            CacheScope::Group
        } else {
            CacheScope::Run
        };
        let key = task_key_of(&request.task_key_seed);
        assert!(lookup(context, &run, scope, &key).await.is_some());
    }
}

// Only an unjudged result of the same start answers a second attempt. After a refused one, for a
// task that has to run and in another start the task needs a job.
#[tokio::test]
async fn reruns_judged_retry() {
    let runs = runs().await;
    let [mut replace, mut ignore] = [pinned_task(), pinned_task()];
    replace.saved_results = SavedResults::Replace;
    ignore.saved_results = SavedResults::Ignore;
    let mut answered = Vec::new();
    for (request, refused, start) in [
        (pinned_task(), false, 1),
        (pinned_task(), true, 1),
        (replace, false, 1),
        (ignore, false, 1),
        (pinned_task(), false, 2),
    ] {
        let mut run = local_run(&runs).await;
        end_job(&runs, &run, &request).await;
        run_task(&runs, &run, &request).await;
        if refused {
            judge(&runs, &run, 1, (7, 1), false).await;
        }
        run.attempts = start;
        let finished = answer_task(&runs, &run, &second_try(&request)).await;
        assert_eq!(finished.exit_code.is_none(), finished.error.is_some());
        answered.push(finished.exit_code == Some(0));
    }
    assert_eq!(answered, [true, false, false, false, false]);
}

// An accepted result with network, secrets or an unpinned image stays with its run, and so does
// every result of a run whose creator is restricted to some paths.
#[tokio::test]
async fn keeps_private_results() {
    let runs = runs().await;
    let mut open = pinned_task();
    open.network_allowed = true;
    let mut secret = pinned_task();
    secret.secret_placeholders.push(SecretPlaceholder {
        name: "TOKEN".into(),
        placeholder: "@@TOKEN@@".into(),
        env_name: None,
    });
    let cases = [
        (open, false),
        (secret, false),
        (start_task(), false),
        (pinned_task(), true),
    ];
    for (request, restricted) in cases {
        let mut run = local_run(&runs).await;
        run.path_restrictions = restricted.then(Vec::new);
        end_job(&runs, &run, &request).await;
        run_task(&runs, &run, &request).await;
        judge(&runs, &run, 1, (7, 1), true).await;
        assert_eq!(producer(&runs, &run, &request).await, None, "{request:?}");
        let key = task_key_of(&request.task_key_seed);
        let own = lookup(&runs.fixture.context, &run, CacheScope::Run, &key).await;
        let own = own.expect("the run itself gets the result").record;
        assert_eq!(own.stdout_tail.is_empty(), own.has_secrets);
    }
}

// A repeated verdict changes nothing and one without a waiting result is only logged. When the
// result cannot be judged, the call fails and logs nothing.
#[tokio::test]
async fn repeats_verdicts() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let request = pinned_task();
    let run = judged_run(&runs, &request, true).await;
    let key = task_key_of(&request.task_key_seed);
    let shared = lookup(context, &run, CacheScope::Group, &key).await;
    assert!(shared.is_some());
    for (seq, task, accepted) in [(2, 7, true), (3, 7, false), (4, 9, false)] {
        let answer = judge(&runs, &run, seq, (task, 1), accepted).await;
        assert_eq!(answer, HostRpcResult::RunLogAck { seq });
        let left = lookup(context, &run, CacheScope::Group, &key).await;
        assert_eq!(left, shared);
    }

    let broken = waiting_key(run.run_id, run.attempts, 8, 1).to_vec();
    write(context, RUN_LOG_KEYSPACE, broken, vec![0xff]).await;
    let answer = judge(&runs, &run, 5, (8, 1), true).await;
    assert!(matches!(answer, HostRpcResult::Failed(_)), "{answer:?}");
    let pages = drive(LoadLogOperation::new(run.run_id), context).await;
    assert_eq!(pages.unwrap()[0].entries.len(), 4);
}

// A realm hit of another group is copied into the run's area: the task is answered as cached
// without a child and stays so when the engine reports its end, and nothing the run stores or
// streams names the producer.
#[tokio::test]
async fn hides_foreign_producer() {
    let runs = runs().await;
    let root = tempfile::tempdir().unwrap();
    let context = &blobs(&runs, root.path()).await;
    let mut run = runs.started().await;
    run.cache_scope = CacheScope::Realm;
    let version = put(&runs, context, ("results", "elsewhere/out.txt"), b"shared").await;
    let producer = Ulid::from_bytes([77; 16]);
    let request = pinned_task();
    let key = task_key_of(&request.task_key_seed);
    let record = WorkflowCacheRecord {
        task_key: key.clone(),
        scope_namespace: "realm".into(),
        exit_code: 0,
        outputs: vec![output("elsewhere/out.txt", Some(version))],
        stdout_tail: b"from elsewhere".to_vec(),
        stderr_tail: Vec::new(),
        created_at_ms: 1,
        producer_group_id: runs.fixture.group_b,
        producer_run_id: producer,
        deterministic: true,
        has_secrets: false,
        storage_rules: Vec::new(),
    };
    let row = cache_row("realm", &key).to_vec();
    write(
        context,
        WORKFLOW_CACHE_KEYSPACE,
        row,
        record.to_bytes().unwrap(),
    )
    .await;

    let task = RunTaskOperation::new(run.clone(), runs.call_node().ingress, Box::new(request))
        .routing(NodeRouting::default());
    let answered = tokio::time::timeout(Duration::from_secs(60), drive(task, context))
        .await
        .expect("a cached task needs no child")
        .unwrap();
    let HostRpcResult::TaskFinished(finished) = answered else {
        panic!("a finished task: {answered:?}");
    };
    assert_eq!(finished.exit_code, Some(0));
    assert_eq!(finished.stdout_tail, b"from elsewhere");
    let address = &finished.outputs[0].address;
    assert!(address.contains(&run.run_id.to_string()), "{address}");
    assert!(!address.contains("elsewhere"), "{address}");

    let mut ended = changed_task(&run, RunState::Queued);
    ended.state = RunState::Succeeded;
    let report = ChangeRunOperation::new(run.run_id, vec![RunChange::Task(Box::new(ended))]);
    drive(report, context).await.unwrap();
    let read = GetTaskOperation::new(&runs.fixture.alice, run.run_id, 7);
    let stored = drive(read, context).await.unwrap();
    assert!(stored.cached && stored.child_job_id.is_none());
    let step = drive(
        super::super::RunAccessOperation::new(
            &runs.fixture.alice,
            run.run_id,
            crate::workflows::Need::Read,
        ),
        context,
    )
    .await
    .unwrap()
    .0;
    assert_eq!(step.steps[0].cached, 1);
    let events = ReadEventsOperation::new(&runs.fixture.alice, run.run_id, 0, 100);
    let events = drive(events, context).await.unwrap();
    let mut shown: Vec<String> = (events.events.iter())
        .map(|event| event.payload_json.clone())
        .collect();
    shown.push(task_json(&stored).to_string());
    for text in shown {
        assert!(!text.contains(&producer.to_string()), "{text}");
        assert!(!text.contains(&runs.fixture.group_b.to_string()), "{text}");
        assert!(
            !text.contains(&runs.fixture.bob.user_id.to_string()),
            "{text}"
        );
    }
}

// Resume and repeat refuse a run that has not ended; both start a new run of the same lineage,
// a resume with the lineage's run log, a repeat in a cache of its own.
#[tokio::test]
async fn follows_lineage() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let first = runs.started().await;
    let resume = |run_id, how| FollowRunOperation::new(&alice, runs.serving(), run_id, how);
    let active = drive(resume(first.run_id, Follow::Resume), context).await;
    assert!(
        matches!(active, Err(CatalogError::Conflict(_))),
        "{active:?}"
    );
    let hidden = FollowRunOperation::new(
        &runs.fixture.stranger,
        runs.serving(),
        first.run_id,
        Follow::Repeat,
    );
    assert_eq!(drive(hidden, context).await, Err(CatalogError::NotFound));

    let begin = RunLogEntry::Begin {
        run_start_json: json!({"run": first.run_id.to_string()}),
    };
    drive(AppendLogOperation::new(first.run_id, begin), context)
        .await
        .unwrap();
    drive(
        super::super::ChangeRunOperation::new(
            first.run_id,
            vec![super::super::RunChange::Tools(vec![(
                "reverse".into(),
                "1".into(),
            )])],
        ),
        context,
    )
    .await
    .unwrap();
    let finish = FinishRunOperation::new(&first, RunState::Succeeded, None);
    drive(finish, context).await.unwrap();

    let resumed = drive(resume(first.run_id, Follow::Resume), context)
        .await
        .unwrap();
    assert_ne!(resumed.run_id, first.run_id);
    assert_eq!(resumed.lineage, first.lineage);
    assert_eq!(resumed.resumes_run_id, Some(first.run_id));
    assert_eq!(resumed.cache_scope, CacheScope::Group);
    assert_eq!(resumed.values_json, first.values_json);
    assert_eq!(resumed.used_tools, vec![("reverse".into(), "1".into())]);
    let repeated = drive(resume(first.run_id, Follow::Repeat), context)
        .await
        .unwrap();
    assert_eq!(repeated.lineage, first.lineage);
    assert_eq!(repeated.repeats_run_id, Some(first.run_id));
    assert_eq!(repeated.cache_scope, CacheScope::Run);
    assert!(repeated.used_tools.is_empty());

    let tool = |version: &str| aruna_core::structs::execution::workflow::ToolRecord {
        tool_id: "reverse".into(),
        version: version.into(),
        group_id: first.group_id,
        title: "reverse".into(),
        curation: Default::default(),
        definition: "{}".into(),
        files: Vec::new(),
        created_by: first.created_by,
        created_at_ms: 1,
    };
    let pinned = super::super::run::filter_tools(&resumed, vec![tool("1"), tool("2")]);
    assert_eq!(pinned.len(), 1);
    assert_eq!(pinned[0].version, "1");
    // A further attempt of the same run keeps its versions too.
    let mut again = resumed.clone();
    again.resumes_run_id = None;
    let pinned = super::super::run::filter_tools(&again, vec![tool("1"), tool("2")]);
    assert_eq!(pinned.len(), 1);
    let unpinned = super::super::run::filter_tools(&repeated, vec![tool("1"), tool("2")]);
    assert_eq!(unpinned.len(), 2);

    assert!(matches!(runs.prepare(&resumed).await, Prepared::Ready(_)));
    assert!(matches!(runs.prepare(&repeated).await, Prepared::Ready(_)));
    let sent = runs.host.sent();
    let replayed: Vec<_> = sent
        .iter()
        .filter_map(|message| match message {
            HostToCoordinator::RunReplayPages { pages } => Some(pages.len()),
            _ => None,
        })
        .collect();
    assert_eq!(replayed, vec![1]);
    let starts: Vec<_> = (sent.into_iter())
        .filter_map(|message| match message {
            HostToCoordinator::RunStart(start) => Some(start),
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 2);
    assert_eq!(starts[0].resume_lineage, Some(first.run_id.to_string()));
    assert!(starts[0].prior_log_pages.is_empty());
    assert_eq!(
        starts[0].cache_namespace,
        Some(format!("group:{}", first.group_id))
    );
    assert_eq!(starts[1].resume_lineage, None);
    assert!(starts[1].prior_log_pages.is_empty());
    assert_eq!(
        starts[1].cache_namespace,
        Some(format!("run:{}", repeated.run_id))
    );
}

// A cached output naming the coordinating node itself stays on the local check path.
#[test]
fn checks_local_cache() {
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_core::structs::storage::blob::BucketInfo;

    let run = sample_run();
    let version = Ulid::from_bytes([9; 16]);
    let record = WorkflowCacheRecord {
        task_key: "k-local".into(),
        scope_namespace: format!("group:{}", run.group_id),
        exit_code: 0,
        outputs: vec![RunFile {
            name: "out.txt".into(),
            bucket: Some("results".into()),
            key: Some("run/tasks/t/work/out.txt".into()),
            version_id: Some(version.to_string()),
            node_id: Some(run.node_id),
            size: Some(5),
            digest: None,
        }],
        stdout_tail: Vec::new(),
        stderr_tail: Vec::new(),
        created_at_ms: 1,
        producer_group_id: run.group_id,
        producer_run_id: run.run_id,
        deterministic: true,
        has_secrets: false,
        storage_rules: Vec::new(),
    };
    let info = BucketInfo {
        group_id: run.group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: run.created_by,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let mut op = LookupCacheOperation::new(&run, CacheScope::Group, "k-local");
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Read(_)))));
    let next = op
        .next(IoResult::Values(vec![Some(
            record.to_bytes().unwrap().into(),
        )]))
        .unwrap();
    let text = format!("{next:?}");
    assert!(text.contains("ObjectAccessOperation"), "{text}");
    assert!(!text.contains("ManagedReadOperation"), "{text}");
    let head = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(
            info,
        ))))
        .unwrap();
    assert!(
        format!("{head:?}").contains("HeadObjectOperation"),
        "{head:?}"
    );
}

// Listing a folder outside the run's own area filters objects and common prefixes through the
// creator's scoped READ permissions so explicitly denied child names are never disclosed.
#[tokio::test]
async fn hides_denied_listing() {
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::blob::bucket_permission_path;
    use aruna_workflow_contract::host::{HostRpcResult, ListEntry};

    let runs = runs().await;
    let root = tempfile::tempdir().unwrap();
    let context = blobs(&runs, root.path()).await;
    let group = runs.fixture.group_a;
    let owner = runs.fixture.alice.user_id;
    let node = runs.fixture.node;
    let realm = runs.fixture.alice.realm_id;
    aruna_runner::testing::seed_bucket(&context, "reads", group, owner, Vec::new()).await;
    for key in [
        "dir/public.txt",
        "dir/hidden.txt",
        "dir/open/a.txt",
        "dir/secret/b.txt",
    ] {
        put(&runs, &context, ("reads", key), b"ok").await;
    }

    let mut record = runs.started().await;
    let base = bucket_permission_path(realm, group, node, "reads");
    record.path_restrictions = Some(vec![
        PathRestriction {
            pattern: format!("{base}/**"),
            permission: Permission::READ,
        },
        PathRestriction {
            pattern: format!("{base}/dir/hidden.txt"),
            permission: Permission::DENY,
        },
        PathRestriction {
            pattern: format!("{base}/dir/secret/**"),
            permission: Permission::DENY,
        },
    ]);
    let listed = drive(
        super::super::data::ReadDataOperation::new(
            record.clone(),
            node,
            super::super::data::DataCall::List {
                address: "aruna://reads/dir/".into(),
            },
        ),
        &context,
    )
    .await
    .unwrap();
    let HostRpcResult::StorageList { mut entries } = listed else {
        panic!("expected StorageList, got {listed:?}");
    };
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(
        entries,
        vec![
            ListEntry {
                name: "open".into(),
                directory: true,
            },
            ListEntry {
                name: "public.txt".into(),
                directory: false,
            },
        ]
    );

    // Policy unavailability during listing must fail the call instead of silently dropping items.
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};
    let mut op = super::super::data::ReadDataOperation::new(
        record,
        node,
        super::super::data::DataCall::List {
            address: "aruna://reads/dir/".into(),
        },
    );
    let Next::Call(IoCall::Child(_)) = op.first().unwrap() else {
        panic!("expected bucket access");
    };
    let bucket_info = aruna_core::structs::storage::blob::BucketInfo {
        group_id: group,
        created_at: std::time::UNIX_EPOCH,
        created_by: owner,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let _ = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(
            bucket_info,
        ))))
        .unwrap();
    let _ = op.next(IoResult::Values(vec![None])).unwrap();
    let listed_page = aruna_ops_data::s3::object::list::ListBucketResult {
        objects: Vec::new(),
        common_prefixes: vec!["dir/open/".into()],
        continuation_token: None,
    };
    let Next::Call(IoCall::Child(_)) = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            _,
            aruna_ops_data::s3::object::list::ListBucketError,
        >(listed_page))))
        .unwrap()
    else {
        panic!("expected entry authorize check");
    };
    let unavailable = op.next(IoResult::Child(ChildOutcome::new(
        Err::<(), AuthorizeError>(AuthorizeError::Policy(PolicyEnforcementError::Unavailable(
            "policy store down".into(),
        ))),
    )));
    assert!(matches!(unavailable, Err(CatalogError::Storage(_))));
}

// A cached output written on another executor node must be verified on that node, not locally.
#[test]
fn checks_remote_cache() {
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_ops_data::replication::bao_read::{BaoReadError, BaoReadOutput};

    let run = sample_run();
    let executor = aruna_ops_identity::testing::node(9);
    assert_ne!(executor, run.node_id);
    let version = Ulid::from_bytes([9; 16]);
    let record = WorkflowCacheRecord {
        task_key: "k-remote".into(),
        scope_namespace: format!("group:{}", run.group_id),
        exit_code: 0,
        outputs: vec![RunFile {
            name: "out.txt".into(),
            bucket: Some("run-area-other".into()),
            key: Some("run/tasks/t/work/out.txt".into()),
            version_id: Some(version.to_string()),
            node_id: Some(executor),
            size: Some(5),
            digest: None,
        }],
        stdout_tail: Vec::new(),
        stderr_tail: Vec::new(),
        created_at_ms: 1,
        producer_group_id: run.group_id,
        producer_run_id: run.run_id,
        deterministic: true,
        has_secrets: false,
        storage_rules: Vec::new(),
    };
    let mut op = LookupCacheOperation::new(&run, CacheScope::Group, "k-remote");
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Read(_)))));
    let next = op
        .next(IoResult::Values(vec![Some(
            record.to_bytes().unwrap().into(),
        )]))
        .unwrap();
    assert!(
        format!("{next:?}").contains("ManagedReadOperation"),
        "{next:?}"
    );
    // A node that does not answer is an error, so a preview does not wait for it again.
    let silent = ChildOutcome::new(Err::<BaoReadOutput, _>(BaoReadError::NotFinished));
    assert!(op.next(IoResult::Child(silent)).is_err());
}
