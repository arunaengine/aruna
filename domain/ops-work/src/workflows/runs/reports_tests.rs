//! Tests of run reports and the run crate on memory storage with a scripted coordinator: why,
//! compare with both reads, time, changes, the HTML report, the crate merge and its writer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, Next};
use aruna_core::keyspaces::WORKFLOW_RUN_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::workflow_run::{
    RunFile, RunOutput, RunState, StepRecord, WorkflowRunRecord, WorkflowTaskRecord, run_key,
};
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::data::identity::content_id;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_runner::driver::drive;
use aruna_workflow_contract::message::{
    CoordinatorMode, CoordinatorToHost, HostToCoordinator, LiveWorkflowEvent,
};
use aruna_workflow_contract::preflight::{RunLogEntry, RunLogPage};
use aruna_workflow_contract::{ContractError, PreflightKind, PreflightResult};
use serde_json::{Value, json};
use ulid::Ulid;

use super::super::admit::PinnedInput;
use super::super::data::Target;
use super::super::events::{ReadEventsOperation, time_text};
use super::super::log::AppendLogOperation;
use super::super::provenance::{
    PROCESS_PROFILE, PROVENANCE_PROFILE, RunCrateOperation, WORKFLOW_PROFILE,
    WriteProvenanceOperation, action_id, crate_json, status,
};
use super::super::remote::{FindPartOperation, PartAnswer};
use super::super::run::{ApplyEventOperation, FinishRunOperation};
use super::super::tests::{Runs, child, encrypt, runs, sample_run, seed_object, task};
use super::super::{ChangeRunOperation, RunChange, RunTasksOperation};
use super::{
    ChangesStep, CompareRunsOperation, Found, RunChangesOperation, RunReportOperation,
    RunTimeOperation, TaskWhyOperation, logged_end, time_json,
};
use crate::workflows::CatalogError;
use crate::workflows::tests::write;
use aruna_workflow_contract::message::TaskState;

fn answer(result: PreflightResult) -> CoordinatorToHost {
    CoordinatorToHost::PreflightResponse {
        request_id: 1,
        result: Ok(result),
    }
}

/// A run with task 1 finished, ended as succeeded; with `logged`, its run log holds its start.
async fn ended(runs: &Runs, values: Value, logged: bool) -> WorkflowRunRecord {
    let request = runs.request(None, values);
    let run = runs
        .start(&runs.fixture.alice, request)
        .await
        .unwrap()
        .record;
    ended_run(runs, run, logged).await
}

async fn ended_run(runs: &Runs, run: WorkflowRunRecord, logged: bool) -> WorkflowRunRecord {
    let context = &runs.fixture.context;
    let finished = task(TaskState::Finished, Some(0));
    drive(ApplyEventOperation::new(run.run_id, &finished), context)
        .await
        .unwrap();
    if logged {
        let begin = RunLogEntry::Begin {
            run_start_json: json!({"run": run.run_id.to_string()}),
        };
        let end = RunLogEntry::Change {
            seq: 1,
            change_json: json!({"change": "ended"}),
        };
        for entry in [begin, end] {
            drive(AppendLogOperation::new(run.run_id, entry), context)
                .await
                .unwrap();
        }
    }
    let finish = FinishRunOperation::new(&run, RunState::Succeeded, None);
    drive(finish, context).await.unwrap()
}

/// The requests sent to report sessions so far.
fn asked(runs: &Runs) -> Vec<PreflightKind> {
    (runs.host.sent().into_iter())
        .filter_map(|message| match message {
            HostToCoordinator::PreflightRequest { kind, .. } => Some(kind),
            _ => None,
        })
        .collect()
}

// Without a run log the record answers; with one, uwe's comparison through a report session
// that is opened in report mode and closed again.
#[tokio::test]
async fn explains_tasks() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let plain = ended(&runs, json!({"message": "Hola"}), false).await;
    let why = drive(TaskWhyOperation::new(&alice, plain.run_id, 1), context)
        .await
        .unwrap();
    assert_eq!(
        (why["verdict"].as_str(), why["source"].as_str()),
        (Some("ran"), Some("record"))
    );
    assert!(runs.host.sessions().0.is_empty());

    let run = ended(&runs, json!({"message": "Hola"}), true).await;
    let earlier = json!({"run": "01K8W1Z0000000000000000000", "task": 1,
        "changes": ["the input `a.txt` changed: 6 bytes before, 10 now"]});
    runs.host.script(vec![answer(PreflightResult::ComputeWhy {
        why_json: Some(earlier),
    })]);
    let why = drive(TaskWhyOperation::new(&alice, run.run_id, 1), context)
        .await
        .unwrap();
    assert_eq!(why["verdict"], "reran", "{why}");
    assert_eq!(why["source"], "uwe");
    assert_eq!(
        why["changes"][0]["field"],
        "the input `a.txt` changed: 6 bytes before, 10 now"
    );
    let (opened, closed) = runs.host.sessions();
    assert_eq!(opened.len(), 1);
    assert_eq!(opened[0].1, CoordinatorMode::Report);
    assert!(
        closed.contains(&opened[0].0),
        "the report session is closed"
    );
    let sent = runs.host.sent();
    let streamed: usize = sent
        .iter()
        .filter_map(|msg| match msg {
            HostToCoordinator::RunReplayPages { pages } => Some(pages.len()),
            _ => None,
        })
        .sum();
    assert_eq!(streamed, 1, "log pages stream before the report request");
    let asked = asked(&runs);
    let Some(PreflightKind::ComputeWhy {
        task_id, log_pages, ..
    }) = asked.first()
    else {
        panic!("a why request: {asked:?}");
    };
    assert_eq!((*task_id, log_pages.len()), (1, 0));

    let hidden = TaskWhyOperation::new(&runs.fixture.stranger, run.run_id, 1);
    assert_eq!(drive(hidden, context).await, Err(CatalogError::NotFound));
    let unknown = TaskWhyOperation::new(&alice, run.run_id, 99);
    assert_eq!(drive(unknown, context).await, Err(CatalogError::NotFound));
}

// A comparison needs READ on both runs; it diffs values and adds uwe's comparison of the logs.
#[tokio::test]
async fn compares_readable_runs() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let first = ended(&runs, json!({"message": "Hola"}), true).await;
    let second = ended(&runs, json!({"message": "Ciao"}), true).await;
    runs.host
        .script(vec![answer(PreflightResult::ComputeCompare {
            comparison_json: Some(json!({"tasks": []})),
        })]);
    let compared = CompareRunsOperation::new(&alice, first.run_id, second.run_id);
    let compared = drive(compared, context).await.unwrap();
    assert_eq!(compared["same_version"], true);
    assert_eq!(
        compared["values"],
        json!([{"path": "/message", "first": "Hola", "second": "Ciao", "kind": "changed"}])
    );
    assert_eq!(compared["comparison"], json!({"tasks": []}));
    assert_eq!(compared["second"]["run_id"], second.run_id.to_string());

    let mut foreign = first.clone();
    foreign.run_id = Ulid::from_bytes([55; 16]);
    foreign.group_id = runs.fixture.group_b;
    foreign.created_by = runs.fixture.bob.user_id;
    let row = run_key(foreign.run_id).to_vec();
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        row,
        foreign.to_bytes().unwrap(),
    )
    .await;
    for (left, right) in [
        (first.run_id, foreign.run_id),
        (foreign.run_id, first.run_id),
    ] {
        let hidden = CompareRunsOperation::new(&alice, left, right);
        assert_eq!(drive(hidden, context).await, Err(CatalogError::NotFound));
    }
    let missing = CompareRunsOperation::new(&alice, first.run_id, Ulid::from_bytes([56; 16]));
    assert_eq!(drive(missing, context).await, Err(CatalogError::NotFound));
    let bob = CompareRunsOperation::new(&runs.fixture.bob, foreign.run_id, first.run_id);
    assert_eq!(drive(bob, context).await, Err(CatalogError::NotFound));
}

// Large report logs split across bounded RunReplayPages frames before the PreflightRequest.
#[tokio::test]
async fn chunks_large_reports() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let run_id = Ulid::from_bytes([88; 16]);
    let big = "x".repeat(1_200_000);
    let page = |seq: u64| aruna_workflow_contract::preflight::RunLogPage {
        entries: vec![RunLogEntry::Change {
            seq,
            change_json: json!({"payload": big}),
        }],
    };
    let kind = PreflightKind::ComputeCompare {
        first_run_id: "r1".into(),
        second_run_id: "r2".into(),
        first_log_pages: vec![page(1), page(2)],
        second_log_pages: vec![page(3), page(4)],
    };
    runs.host
        .script(vec![answer(PreflightResult::ComputeCompare {
            comparison_json: Some(json!({"tasks": []})),
        })]);
    let call = super::ReportCallOperation::new(run_id, kind);
    let reply = drive(call, context).await.unwrap().unwrap();
    assert!(matches!(reply, PreflightResult::ComputeCompare { .. }));
    let sent = runs.host.sent();
    let replay_frames: Vec<usize> = sent
        .iter()
        .filter_map(|msg| match msg {
            HostToCoordinator::RunReplayPages { pages } => Some(pages.len()),
            _ => None,
        })
        .collect();
    assert!(
        replay_frames.len() >= 2,
        "expected multiple replay chunks, got {replay_frames:?}"
    );
    assert_eq!(replay_frames.iter().sum::<usize>(), 4);
    for msg in &sent {
        assert!(
            aruna_workflow_contract::encode_message(msg).is_ok(),
            "every frame fits inside MAX_FRAME_BYTES"
        );
    }
    let Some(HostToCoordinator::PreflightRequest {
        kind:
            PreflightKind::ComputeCompare {
                first_log_pages,
                second_log_pages,
                ..
            },
        ..
    }) = sent.last()
    else {
        panic!("expected final PreflightRequest, got {:?}", sent.last());
    };
    assert!(first_log_pages.is_empty() && second_log_pages.is_empty());
}

// Time, changes and the HTML report answer from the records without a log and from uwe with one.
#[tokio::test]
async fn reports_time_changes() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let plain = ended(&runs, json!({"message": "Hola"}), false).await;
    let time = drive(RunTimeOperation::new(&alice, plain.run_id), context)
        .await
        .unwrap();
    assert_eq!(time["source"], "record");
    assert_eq!(time["started"], plain.created_at_ms);
    assert_eq!(time["tasks"], 1);
    for field in [
        "ended", "ran", "waited", "busy", "before", "after", "reused",
    ] {
        assert!(time[field].is_u64(), "{field}: {time}");
    }
    assert!(time["critical_path"].is_array() && time["steps"].is_array());
    let changes = drive(
        RunChangesOperation::new(&alice, runs.fixture.node, plain.run_id),
        context,
    )
    .await
    .unwrap();
    assert_eq!(
        (changes["changed"].as_bool(), &changes["recorded"]),
        (Some(false), &Value::Null)
    );
    let html = drive(RunReportOperation::new(&alice, plain.run_id), context)
        .await
        .unwrap();
    assert!(html.contains("<html") && html.contains(&plain.run_id.to_string()));

    // A run that waited in the queue starts when it begins to run.
    let queued = WorkflowRunRecord {
        started_at_ms: Some(plain.created_at_ms + 5),
        finished_at_ms: Some(plain.created_at_ms + 9),
        ..plain.clone()
    };
    let time = time_json(&queued, &[], 0);
    assert_eq!(time["started"], plain.created_at_ms + 5);

    let run = ended(&runs, json!({"message": "Hola"}), true).await;
    let spent = json!({"run": run.run_id.to_string(), "started": 1, "ended": 5, "tasks": 1,
        "reused": 0, "ran": 3, "waited": 0, "busy": 3, "before": 1, "after": 0,
        "critical_path": [], "steps": []});
    let recorded = json!({"run": {"id": run.run_id.to_string()},
        "images": [{"named": "debian:stable-slim", "ran": "debian@sha256:00"}]});
    runs.host.script(vec![
        answer(PreflightResult::ComputeTime {
            time_json: Some(spent),
        }),
        answer(PreflightResult::ComputeChanges {
            changes_json: recorded.clone(),
        }),
        answer(PreflightResult::BuildReport {
            html: "<html>uwe</html>".into(),
        }),
    ]);
    let time = drive(RunTimeOperation::new(&alice, run.run_id), context)
        .await
        .unwrap();
    assert_eq!(
        (time["source"].as_str(), time["ended"].as_u64()),
        (Some("uwe"), Some(5))
    );
    let changes = drive(
        RunChangesOperation::new(&alice, runs.fixture.node, run.run_id),
        context,
    )
    .await
    .unwrap();
    assert_eq!(changes["recorded"], recorded);
    let html = drive(RunReportOperation::new(&alice, run.run_id), context)
        .await
        .unwrap();
    assert_eq!(html, "<html>uwe</html>");
    let hidden = RunReportOperation::new(&runs.fixture.stranger, run.run_id);
    assert_eq!(drive(hidden, context).await, Err(CatalogError::NotFound));
}

// The run log ends before the results are stored. When that failed, the records tell the end.
#[tokio::test]
async fn failed_storing_told() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let mut run = ended(&runs, json!({"message": "Hola"}), true).await;
    (run.state, run.error) = (RunState::Failed, Some("the bucket is full".to_string()));
    run.started_at_ms = Some(run.created_at_ms + 60_000);
    let (row, value) = (run_key(run.run_id).to_vec(), run.to_bytes().unwrap());
    write(context, WORKFLOW_RUN_KEYSPACE, row, value).await;
    let report = RunReportOperation::new(&runs.fixture.alice, run.run_id);
    let html = drive(report, context).await.unwrap();
    let started = run.started_at_ms.and_then(time_text).unwrap();
    for told in ["State: failed", "the bucket is full", started.as_str()] {
        assert!(html.contains(told), "{told}: {html}");
    }
}

// A terminal run without a logged end is answered from its records, not replayed as running.
#[tokio::test]
async fn unended_terminal_report() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    for state in [RunState::Cancelled, RunState::Failed] {
        let request = runs.request(None, json!({"message": "Hola"}));
        let run = runs.start(&alice, request).await.unwrap().record;
        let finished = task(TaskState::Finished, Some(0));
        drive(ApplyEventOperation::new(run.run_id, &finished), context)
            .await
            .unwrap();
        let begin = RunLogEntry::Begin {
            run_start_json: json!({"run": run.run_id.to_string()}),
        };
        let started = RunLogEntry::Change {
            seq: 1,
            change_json: json!({"change": "started"}),
        };
        for entry in [begin, started] {
            drive(AppendLogOperation::new(run.run_id, entry), context)
                .await
                .unwrap();
        }
        let finish = FinishRunOperation::new(&run, state, Some("stopped".into()));
        let run = drive(finish, context).await.unwrap();
        runs.host.script(vec![answer(PreflightResult::BuildReport {
            html: "<html>still-running</html>".into(),
        })]);
        let html = drive(RunReportOperation::new(&alice, run.run_id), context)
            .await
            .unwrap();
        assert!(
            html.contains(&format!("State: {}", state.as_str())),
            "{html}"
        );
        assert!(runs.host.sessions().0.is_empty());
    }
}

// Node cache hits recorded on steps raise uwe's reused count without altering durations.
#[tokio::test]
async fn counts_cached_reused() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let mut run = ended(&runs, json!({"message": "Hola"}), true).await;
    run.steps = vec![
        StepRecord {
            step: "prep".into(),
            succeeded: 2,
            cached: 2,
            ..StepRecord::default()
        },
        StepRecord {
            step: "align".into(),
            succeeded: 1,
            cached: 1,
            ..StepRecord::default()
        },
    ];
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        run_key(run.run_id).to_vec(),
        run.to_bytes().unwrap(),
    )
    .await;

    let report = |reused: u64| {
        json!({
            "run": run.run_id.to_string(),
            "started": 1,
            "ended": 50,
            "tasks": 3,
            "reused": reused,
            "ran": 40,
            "waited": 5,
            "busy": 40,
            "before": 2,
            "after": 1,
            "critical_path": [],
            "steps": [],
        })
    };
    runs.host.script(vec![
        answer(PreflightResult::ComputeTime {
            time_json: Some(report(0)),
        }),
        answer(PreflightResult::ComputeTime {
            time_json: Some(report(5)),
        }),
    ]);

    let first = drive(RunTimeOperation::new(&alice, run.run_id), context)
        .await
        .unwrap();
    assert_eq!(first["reused"], 3, "{first}");
    assert_eq!(first["source"], "uwe");
    assert_eq!(
        (
            first["ran"].as_u64(),
            first["waited"].as_u64(),
            first["busy"].as_u64()
        ),
        (Some(40), Some(5), Some(40))
    );

    let second = drive(RunTimeOperation::new(&alice, run.run_id), context)
        .await
        .unwrap();
    assert_eq!(second["reused"], 5, "{second}");
}

// A replica copy's pinned input held on this node is checked locally under this node's rights.
#[tokio::test]
async fn checks_here_pin() {
    use aruna_core::structs::execution::workflow::workflow_permission_path;
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::blob::group_permission_path;

    let runs = runs().await;
    let context = &runs.fixture.context;
    let here = runs.fixture.node;
    let origin = aruna_ops_identity::testing::node(9);
    assert_ne!(origin, here);
    let mut copy = ended(&runs, json!({"message": "Hola"}), false).await;
    copy.run_id = Ulid::from_bytes([67; 16]);
    copy.lineage = copy.run_id;
    copy.node_id = origin;
    copy.inputs_json = Some(
        json!({
            "reads": {
                "bucket": "results",
                "key": "a.txt",
                "version_id": Ulid::from_bytes([12; 16]).to_string(),
                "source_node_id": here.to_string(),
            }
        })
        .to_string(),
    );
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        run_key(copy.run_id).to_vec(),
        copy.to_bytes().unwrap(),
    )
    .await;

    let changes = drive(
        RunChangesOperation::new(&runs.fixture.alice, here, copy.run_id),
        context,
    )
    .await
    .unwrap();
    assert_eq!(changes["changed"], true, "{changes}");
    assert_eq!(changes["changes"][0]["summary"], "the input was deleted");

    // Access restricted to the origin node's data path cannot read this node's input.
    let (realm, group) = (runs.fixture.alice.realm_id, runs.fixture.group_a);
    let mut origin_only = runs.fixture.alice.clone();
    origin_only.path_restrictions = Some(vec![
        PathRestriction {
            pattern: workflow_permission_path(realm, group),
            permission: Permission::READ,
        },
        PathRestriction {
            pattern: format!("{}/**", group_permission_path(realm, group, origin)),
            permission: Permission::READ,
        },
    ]);
    let denied = drive(
        RunChangesOperation::new(&origin_only, here, copy.run_id),
        context,
    )
    .await
    .unwrap();
    assert_eq!(
        denied["changes"][0]["summary"], "the input is no longer readable",
        "{denied}"
    );
}

/// The bucket `results` of `group`, split at "m"; this node keeps the part of the lower names.
fn split_bucket(group: Ulid) -> BucketInfo {
    use aruna_ops_data::distribution::test_record::{binding, record};

    let mut bucket = aruna_test_harness::s3::bucket_info(group, crate::tests::records::user());
    bucket.distribution = Some(binding(&record(true).0, 1, 5));
    bucket
}

// An input in the part of a node that does not answer is not called deleted, while one in the part
// of this node is still compared.
#[tokio::test]
async fn silent_part_untold() {
    use aruna_core::keyspaces::{DISTRIBUTION_KEYSPACE, S3_BUCKET_KEYSPACE};
    use aruna_ops_data::distribution::test_record::record;

    let runs = runs().await;
    let context = &runs.fixture.context;
    let (old, new) = (Ulid::from_bytes([11; 16]), Ulid::from_bytes([12; 16]));
    let mut run = ended(&runs, json!({"message": "Hola"}), false).await;
    run.values_json = json!({
        "far": format!("s3://results/z.txt?version={old}"),
        "near": format!("s3://results/a.txt?version={old}"),
    })
    .to_string();
    let row = run.to_bytes().unwrap();
    let key = run_key(run.run_id).to_vec();
    write(context, WORKFLOW_RUN_KEYSPACE, key, row).await;
    seed_object(&runs, "results", "a.txt", new).await;
    let row = split_bucket(runs.fixture.group_a).to_bytes().unwrap();
    write(context, S3_BUCKET_KEYSPACE, b"results".to_vec(), row).await;
    let (snapshot, row) = record(true);
    let key = snapshot.set_id().to_bytes().to_vec();
    write(context, DISTRIBUTION_KEYSPACE, key, row).await;

    let changes = RunChangesOperation::new(&runs.fixture.alice, runs.fixture.node, run.run_id);
    let changes = drive(changes, context).await.unwrap();
    let list = changes["changes"].as_array().unwrap();
    assert_eq!(list.len(), 1, "{changes}");
    assert_eq!(list[0]["field"], "values.near");
    assert_eq!(list[0]["summary"], "the input has a newer version");
}

// An input in another node's part is compared with the version there, is deleted only when that
// node says so, and is left out when it does not tell.
#[test]
fn compares_other_part() {
    let run = sample_run();
    let auth = super::super::creator_auth(&run);
    let (old, new) = (Ulid::from_bytes([11; 16]), Ulid::from_bytes([12; 16]));
    let target = Target {
        bucket: "results".into(),
        key: "z.txt".into(),
        version: None,
        owned: false,
        node: None,
    };
    let there = |version| {
        let version = Some(version);
        let target = target.clone();
        Ok(PartAnswer::There(run.node_id, Target { version, ..target }))
    };
    let silent = ContractError::internal("the node does not answer");
    for (answer, summary) in [
        (there(new), Some("the input has a newer version")),
        (there(old), None),
        (Ok(PartAnswer::Missing), Some("the input was deleted")),
        (Ok(PartAnswer::Refused(silent)), None),
        (Err(CatalogError::Unavailable("moving".into())), None),
    ] {
        let mut changes = RunChangesOperation::new(&auth, run.node_id, run.run_id);
        let found = Found {
            record: run.clone(),
            recorded: None,
            changes: Vec::new(),
            pending: Vec::new(),
        };
        let pin = PinnedInput {
            name: "values.far".into(),
            bucket: "results".into(),
            key: "z.txt".into(),
            version_id: old,
            source_node_id: None,
        };
        changes.step = ChangesStep::Input(Box::new(found), pin);
        let bucket = split_bucket(run.group_id);
        let asked = changes.next(child(Ok::<_, CatalogError>(bucket)));
        let find = FindPartOperation::new(auth.clone(), run.node_id, target.clone());
        assert_eq!(asked, Ok(Next::Call(IoCall::child(find.from_owner()))));
        let Ok(Next::Done(told)) = changes.next(child(answer)) else {
            panic!("the last input ends the report");
        };
        assert_eq!(told["changes"][0]["summary"].as_str(), summary, "{told}");
    }
}

// Versioned file addresses in values are checked once, after inputs_json, leaving other nodes out.
#[tokio::test]
async fn checks_value_pins() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let here = runs.fixture.node;
    let origin = aruna_ops_identity::testing::node(9);
    let reads_old = Ulid::from_bytes([11; 16]);
    let reads_new = Ulid::from_bytes([12; 16]);
    let extra_old = Ulid::from_bytes([13; 16]);
    let extra_new = Ulid::from_bytes([14; 16]);
    let shared_old = Ulid::from_bytes([15; 16]);
    let shared_new = Ulid::from_bytes([16; 16]);
    let dir_ver = Ulid::from_bytes([17; 16]);
    let remote_ver = Ulid::from_bytes([18; 16]);
    seed_object(&runs, "results", "reads.txt", reads_old).await;
    seed_object(&runs, "results", "extra.txt", extra_old).await;
    seed_object(&runs, "results", "shared.txt", shared_old).await;
    seed_object(&runs, "results", "unused.txt", extra_old).await;
    seed_object(&runs, "results", "dir/a.txt", dir_ver).await;

    let mut request = runs.request(
        None,
        json!({
            "dir": "aruna://results/dir/",
            "nested": {"extra": "s3://results/extra.txt"},
            "reads": "aruna://results/reads.txt",
            "same": "aruna://results/shared.txt",
            // The input of this name replaces the value.
            "shared": "aruna://results/unused.txt",
            "second": "s3://results/reads.txt",
        }),
    );
    request.inputs = vec![PinnedInput {
        name: "shared".into(),
        bucket: "results".into(),
        key: "shared.txt".into(),
        version_id: shared_old,
        source_node_id: None,
    }];
    request.inputs_json = Some(
        json!({
            "shared": {
                "bucket": "results",
                "key": "shared.txt",
                "version_id": shared_old.to_string(),
            }
        })
        .to_string(),
    );
    let mut run = runs.start(&alice, request).await.unwrap().record;
    let mut values: Value = serde_json::from_str(&run.values_json).unwrap();
    values["remote"] = json!(format!(
        "aruna://results/remote.txt?version={remote_ver}&node={origin}"
    ));
    run.values_json = values.to_string();
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        run_key(run.run_id).to_vec(),
        run.to_bytes().unwrap(),
    )
    .await;

    seed_object(&runs, "results", "reads.txt", reads_new).await;
    seed_object(&runs, "results", "extra.txt", extra_new).await;
    seed_object(&runs, "results", "shared.txt", shared_new).await;
    seed_object(&runs, "results", "unused.txt", extra_new).await;

    let changes = drive(RunChangesOperation::new(&alice, here, run.run_id), context)
        .await
        .unwrap();
    assert_eq!(changes["changed"], true, "{changes}");
    let list = changes["changes"].as_array().unwrap();
    let fields: Vec<&str> = list
        .iter()
        .filter_map(|item| item["field"].as_str())
        .collect();
    assert_eq!(
        fields,
        vec!["inputs.shared", "values.nested.extra", "values.reads"],
        "{changes}"
    );
    assert_eq!(
        list[2]["before"],
        format!("s3://results/reads.txt@{reads_old}")
    );
    assert_eq!(
        list[2]["after"],
        format!("s3://results/reads.txt@{reads_new}")
    );
}

// A run that ended without a logged end is dated by its records, whatever an earlier run logged.
#[test]
fn own_end_counts() {
    let begin = || RunLogEntry::Begin {
        run_start_json: json!({}),
    };
    let change = |change: &str| RunLogEntry::Change {
        seq: 1,
        change_json: json!({"change": change}),
    };
    let page = |entries| RunLogPage { entries };
    let earlier = page(vec![begin(), change("ended")]);
    assert_eq!(logged_end(std::slice::from_ref(&earlier)), Some(true));
    let cut = page(vec![begin(), change("started")]);
    assert_eq!(logged_end(&[earlier, cut]), None);
}

fn by_id<'a>(document: &'a Value, id: &str) -> &'a Value {
    (document["@graph"].as_array().unwrap().iter())
        .find(|entity| entity["@id"] == id)
        .unwrap_or_else(|| panic!("no entity {id} in {document}"))
}

fn ids(value: &Value) -> Vec<String> {
    match value {
        Value::Array(items) => items.iter().flat_map(ids).collect(),
        Value::Object(map) => map["@id"].as_str().map(str::to_owned).into_iter().collect(),
        _ => Vec::new(),
    }
}

// uwe's crate keeps its task actions; the run action takes the portal's id, the context and
// descriptor move to RO-Crate 1.2, and Aruna's facts join without duplicating uwe's entities.
#[test]
fn merges_uwe_crate() {
    let mut record = super::super::tests::sample_run();
    record.state = RunState::Succeeded;
    let run = record.run_id;
    let uwe = json!({
        "@context": "https://w3id.org/ro/crate/1.1/context",
        "@graph": [
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork", "about": {"@id": "./"},
                "conformsTo": [{"@id": "https://w3id.org/ro/crate/1.1"},
                    {"@id": "https://w3id.org/workflowhub/workflow-ro-crate/1.0"}]},
            {"@id": "./", "@type": "Dataset", "mainEntity": {"@id": "Snakefile"},
                "mentions": {"@id": format!("#run/{run}")},
                "conformsTo": [{"@id": PROCESS_PROFILE}, {"@id": WORKFLOW_PROFILE},
                    {"@id": PROVENANCE_PROFILE}]},
            {"@id": format!("#run/{run}"), "@type": "CreateAction", "instrument": {"@id": "Snakefile"}},
            {"@id": "#task/7", "@type": "CreateAction", "name": "echo-7", "result": {"@id": "#data/aa"}}
        ]
    });
    let tasks = vec![super::super::run::changed_task(
        run,
        &aruna_workflow_contract::message::TaskChange {
            task_id: 7,
            name: "echo-7-1".into(),
            step: "echo".into(),
            state: TaskState::Reused,
            attempt: Some(1),
            time_ms: 1,
            started_ms: None,
            ended_ms: None,
            cached: true,
            exit_code: Some(0),
            error: None,
        },
    )];
    let merged = crate_json(&record, &tasks, Some(uwe));
    assert_eq!(
        merged["@context"],
        json!([
            "https://w3id.org/ro/crate/1.2/context",
            "https://w3id.org/ro/terms/workflow-run/context"
        ])
    );
    let descriptor = by_id(&merged, "ro-crate-metadata.json");
    let specs = ids(&descriptor["conformsTo"]);
    assert_eq!(specs[0], "https://w3id.org/ro/crate/1.2");
    assert!(!specs.iter().any(|spec| spec.ends_with("/1.1")));
    let root = by_id(&merged, "./");
    assert_eq!(ids(&root["mentions"]), [action_id(run)]);
    let graph = merged["@graph"].as_array().unwrap();
    assert!(
        !graph
            .iter()
            .any(|entity| entity["@id"] == format!("#run/{run}"))
    );
    let action = by_id(&merged, &action_id(run));
    assert_eq!(action["url"], format!("/compute/workflow-runs/{run}"));
    assert_eq!(action["instrument"]["@id"], "Snakefile");
    let task = by_id(&merged, "#task/7");
    assert_eq!(task["result"]["@id"], "#data/aa");
    let tasks_seen = graph
        .iter()
        .filter(|entity| entity["@id"] == "#task/7")
        .count();
    assert_eq!(tasks_seen, 1);
    let reuse = by_id(&merged, "#task/7/aruna/cache-reuse");
    assert_eq!(reuse["value"], "reused");
    assert!(ids(&task["additionalProperty"]).contains(&"#task/7/aruna/cache-reuse".to_owned()));
}

// Each event lists all outputs so far, so a run with many files tells them ever more rarely while
// it runs. When it ends, the stream has all of them.
#[tokio::test]
async fn many_outputs_told() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let request = runs.request(None, json!({"message": "Hola"}));
    let run = runs.start(&alice, request).await.unwrap().record;
    let delivered = |number: usize| RunChange::Delivered {
        file: RunFile {
            name: format!("part-{number}.txt"),
            ..RunFile::default()
        },
        origin: None,
    };
    let told = async || {
        let read = ReadEventsOperation::new(&alice, run.run_id, 0, 500);
        let batch = drive(read, context).await.unwrap();
        (batch.events.iter())
            .filter(|event| event.event_type == "state")
            .filter_map(|event| {
                let payload: Value = serde_json::from_str(&event.payload_json).unwrap();
                payload["outputs"].as_array().map(Vec::len)
            })
            .collect::<Vec<_>>()
    };
    // A coordinator that starts again delivers the files of its first start again.
    for range in [1..=32, 1..=32, 33..=41] {
        let change = ChangeRunOperation::new(run.run_id, range.map(delivered).collect());
        drive(change, context).await.unwrap();
    }
    let mut expected: Vec<usize> = (1..=16).collect();
    expected.extend([18, 20, 22, 24, 26, 28, 30, 32, 36, 40]);
    assert_eq!(told().await, expected);

    // An end that nobody knows closes the stream as well, and a run can go on from it.
    for state in [RunState::Unknown, RunState::Running] {
        let change = RunChange::State { state, error: None };
        let change = ChangeRunOperation::new(run.run_id, vec![change]);
        drive(change, context).await.unwrap();
    }
    expected.push(41);
    assert_eq!(told().await, expected);
    let run = ended_run(&runs, run.clone(), false).await;
    expected.push(41);
    assert_eq!(told().await, expected);
    let late = ChangeRunOperation::new(run.run_id, vec![delivered(42)]);
    drive(late, context).await.unwrap();
    expected.push(42);
    assert_eq!(told().await, expected, "a file after the end is told");
}

// The writer stores the crate of an ended run once, records how its publication went, and the
// crate names the run's outputs by exact version and digest and takes the dataset's metadata.
#[tokio::test]
async fn writes_run_crate() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let mut request = runs.request(None, json!({"message": "Hola"}));
    request.provenance_crate = true;
    request.output = Some(RunOutput {
        bucket: "results".into(),
        prefix: "hello/".into(),
        node_id: None,
        dataset_json: Some(
            json!({"name": "Greetings", "description": "Said hello",
                "license": "https://spdx.org/licenses/CC-BY-4.0", "public": false})
            .to_string(),
        ),
    });
    let run = runs.start(&alice, request).await.unwrap().record;
    let active = drive(RunCrateOperation::new(&alice, run.run_id), context).await;
    assert!(
        matches!(active, Err(CatalogError::Conflict(_))),
        "{active:?}"
    );
    let version = Ulid::from_bytes([21; 16]);
    let hash = [7u8; 32];
    let delivered = RunChange::Delivered {
        file: RunFile {
            name: "said.txt".into(),
            bucket: Some("results".into()),
            key: Some("hello/said.txt".into()),
            version_id: Some(version.to_string()),
            node_id: Some(runs.fixture.node),
            size: Some(5),
            digest: Some(hex::encode(hash)),
        },
        origin: None,
    };
    drive(
        ChangeRunOperation::new(run.run_id, vec![delivered]),
        context,
    )
    .await
    .unwrap();
    let run = ended_run(&runs, run, false).await;

    let write = WriteProvenanceOperation::new(run.run_id, runs.serving());
    let written = drive(write, context).await.unwrap();
    let outcome = written
        .provenance_status
        .clone()
        .expect("a recorded status");
    assert!(
        [status::WRITTEN, status::FAILED, status::DENIED].contains(&outcome.as_str()),
        "{outcome}"
    );
    assert_eq!(written.state, RunState::Succeeded);
    let again = WriteProvenanceOperation::new(run.run_id, runs.serving());
    assert_eq!(drive(again, context).await.unwrap(), written);

    let stored = drive(RunCrateOperation::new(&alice, run.run_id), context)
        .await
        .unwrap();
    let root = by_id(&stored, "./");
    let profiles = ids(&root["conformsTo"]);
    for profile in [PROCESS_PROFILE, WORKFLOW_PROFILE, PROVENANCE_PROFILE] {
        assert!(profiles.contains(&profile.to_owned()), "{profiles:?}");
    }
    assert_eq!(root["name"], "Greetings");
    assert_eq!(
        root["license"]["@id"],
        "https://spdx.org/licenses/CC-BY-4.0"
    );
    assert_eq!(ids(&root["mentions"]), [action_id(run.run_id)]);
    assert!(root["description"].as_str().is_some_and(|d| !d.is_empty()));
    let action = by_id(&stored, &action_id(run.run_id));
    assert_eq!(
        action["url"],
        format!("/compute/workflow-runs/{}", run.run_id)
    );
    assert_eq!(
        action["actionStatus"],
        "http://schema.org/CompletedActionStatus"
    );
    let arn = VersionedObjectArn::new(
        run.realm_id,
        runs.fixture.node,
        "results",
        "hello/said.txt",
        version,
    )
    .unwrap()
    .to_w3id();
    assert_eq!(ids(&root["hasPart"]), std::slice::from_ref(&arn));
    assert_eq!(ids(&action["result"]), std::slice::from_ref(&arn));
    let file = by_id(&stored, &arn);
    assert_eq!(file["identifier"], content_id(hash));
    assert_eq!(file["contentUrl"][0], "s3://results/hello/said.txt");
    let tasks = drive(RunTasksOperation::new(run.run_id), context)
        .await
        .unwrap();
    let task = by_id(&stored, &format!("#task/{}", tasks[0].task_id));
    assert_eq!(task["@type"], "CreateAction");
    let hidden = RunCrateOperation::new(&runs.fixture.stranger, run.run_id);
    assert_eq!(drive(hidden, context).await, Err(CatalogError::NotFound));
}

// The crate of a protected run stays beside the run, readable with it, and is never published
// as a document of its group.
#[tokio::test]
async fn keeps_protected_crate() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    encrypt(&runs, "results").await;
    let mut request = runs.request(None, json!({"message": "Hola"}));
    request.provenance_crate = true;
    let run = runs
        .start(&runs.fixture.alice, request)
        .await
        .unwrap()
        .record;
    assert!(run.protected);
    let run = ended_run(&runs, run, false).await;
    let write = WriteProvenanceOperation::new(run.run_id, runs.serving());
    let written = drive(write, context).await.unwrap();
    assert_eq!(
        written.provenance_status.as_deref(),
        Some(status::PROTECTED)
    );
    assert_eq!(written.provenance_document_id, None);
    let stored = RunCrateOperation::new(&runs.fixture.alice, run.run_id);
    assert!(drive(stored, context).await.is_ok());
}

// A run that asked for no crate gets none written, but a reader still gets one built for it.
#[tokio::test]
async fn builds_missing_crate() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let run = ended(&runs, json!({"message": "Hola"}), false).await;
    let write = WriteProvenanceOperation::new(run.run_id, runs.serving());
    let untouched = drive(write, context).await.unwrap();
    assert_eq!(untouched.provenance_status, None);
    let built = drive(
        RunCrateOperation::new(&runs.fixture.alice, run.run_id),
        context,
    )
    .await
    .unwrap();
    assert_eq!(
        by_id(&built, "ro-crate-metadata.json")["about"]["@id"],
        "./"
    );
    let action = by_id(&built, &action_id(run.run_id));
    assert_eq!(action["identifier"], run.run_id.to_string());
}

// uwe dates the run, its own part in it and a cached task when it reads the run log, long after
// the run. The crate gives their recorded times, and keeps uwe's times of a task that ran.
#[test]
fn crate_keeps_times() {
    let mut record = super::super::tests::sample_run();
    record.started_at_ms = Some(record.created_at_ms + 1000);
    record.finished_at_ms = Some(record.created_at_ms + 5000);
    let run = record.run_id;
    let late = "2030-01-01T00:00:00+00:00";
    let action = |id: String, kind: &str| json!({"@id": id, "@type": kind, "startTime": late, "endTime": late});
    let mut engine = action(format!("#engine/{run}"), "OrganizeAction");
    engine["result"] = json!({"@id": format!("#run/{run}")});
    let uwe = json!({"@graph": [
        action(format!("#run/{run}"), "CreateAction"),
        engine,
        action("#task/1".into(), "CreateAction"),
        action("#task/2".into(), "CreateAction")
    ]});
    let at = |after: u64| json!(time_text(record.created_at_ms + after));
    let LiveWorkflowEvent::TaskChanged(change) = task(TaskState::Finished, Some(0)) else {
        panic!("a task change");
    };
    let ran = super::super::run::changed_task(run, &change);
    let cached = WorkflowTaskRecord {
        task_id: 2,
        cached: true,
        started_at_ms: Some(record.created_at_ms + 2000),
        finished_at_ms: Some(record.created_at_ms + 2000),
        ..ran.clone()
    };
    let merged = crate_json(&record, &[ran, cached], Some(uwe));
    let times = |id: &str| {
        let entity = by_id(&merged, id);
        [entity["startTime"].clone(), entity["endTime"].clone()]
    };
    for id in [action_id(run), format!("#engine/{run}")] {
        assert_eq!(times(&id), [at(1000), at(5000)], "{id}");
    }
    assert_eq!(times("#task/1"), [json!(late), json!(late)]);
    assert_eq!(times("#task/2"), [at(2000), at(2000)]);
}

// A real UWE crate with relative @id tool URLs and URI @id URLs passes the embedded SHACL shapes.
#[test]
fn validates_uwe_crate() {
    use aruna_core::profile_shapes::ProfileShapes;
    use aruna_ops_data::metadata::builtin::{BUILTIN_REVISION, builtin_shapes};
    use aruna_rdf_graph::shacl::ProfileShaclEngine;

    let mut record = super::super::tests::sample_run();
    record.state = RunState::Succeeded;
    record.finished_at_ms = Some(record.created_at_ms + 5000);
    let run = record.run_id;
    let uwe = json!({
        "@context": "https://w3id.org/ro/crate/1.1/context",
        "@graph": [
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork", "about": {"@id": "./"},
                "conformsTo": [{"@id": "https://w3id.org/ro/crate/1.1"}]},
            {"@id": "./", "@type": "Dataset", "mainEntity": {"@id": "Snakefile"},
                "mentions": [{"@id": format!("#run/{run}")}, {"@id": "#task/1"}],
                "conformsTo": [{"@id": PROCESS_PROFILE}, {"@id": WORKFLOW_PROFILE},
                    {"@id": PROVENANCE_PROFILE}]},
            {"@id": "Snakefile", "@type": ["File", "SoftwareSourceCode", "ComputationalWorkflow"],
                "name": "Snakefile", "url": "file://Snakefile"},
            {"@id": "#tool/echo", "@type": "SoftwareApplication",
                "name": "echo", "url": {"@id": "Snakefile"}},
            {"@id": "#tool/ext", "@type": "SoftwareApplication",
                "name": "ext", "url": [{"@id": "Snakefile"}, "https://example.org/tool"]},
            {"@id": "#image/0", "@type": "ContainerImage",
                "additionalType": {"@id": "https://w3id.org/ro/terms/workflow-run#DockerImage"},
                "registry": "docker.io", "name": "library/debian", "tag": "stable-slim",
                "url": {"@id": "https://hub.docker.com/_/debian"}},
            {"@id": format!("#run/{run}"), "@type": "CreateAction",
                "name": "Run", "description": "uwe run Snakefile",
                "instrument": {"@id": "Snakefile"},
                "actionStatus": "http://schema.org/CompletedActionStatus",
                "startTime": "2026-11-24T08:00:00+00:00",
                "endTime": "2026-11-24T08:00:05+00:00"},
            {"@id": "#task/1", "@type": "CreateAction",
                "name": "echo-1", "description": "echo hi",
                "instrument": {"@id": "#tool/echo"},
                "containerImage": {"@id": "#image/0"},
                "actionStatus": "http://schema.org/CompletedActionStatus",
                "startTime": "2026-11-24T08:00:01+00:00",
                "endTime": "2026-11-24T08:00:04+00:00"}
        ]
    });
    let merged = crate_json(&record, &[], Some(uwe));
    assert!(by_id(&merged, "#tool/echo").get("url").is_none());
    assert_eq!(
        by_id(&merged, "#tool/ext")["url"],
        "https://example.org/tool"
    );
    assert_eq!(
        by_id(&merged, "#image/0")["url"],
        "https://hub.docker.com/_/debian"
    );

    let directory = tempfile::tempdir().unwrap();
    let engine = ProfileShaclEngine::open(directory.path(), Default::default()).unwrap();
    let report = engine
        .evaluate(
            &ProfileShapes {
                graph_iri: format!("{PROCESS_PROFILE}#shapes/{BUILTIN_REVISION}"),
                sources: builtin_shapes(PROCESS_PROFILE)
                    .unwrap()
                    .iter()
                    .map(|shapes| shapes.to_string())
                    .collect(),
            },
            &merged.to_string(),
        )
        .unwrap();
    let blocking: Vec<_> = report
        .results
        .iter()
        .filter(|result| !result.severity.0.contains("Warning"))
        .collect();
    assert!(blocking.is_empty(), "{blocking:#?}");
    assert!(report.structural.is_empty(), "{:#?}", report.structural);
}

// A replica copy's inputs held on its origin node must not be checked against this node's
// local buckets under the origin node's permission path.
#[tokio::test]
async fn replica_changes_local() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let alice = runs.fixture.alice.clone();
    let origin = aruna_ops_identity::testing::node(9);
    assert_ne!(origin, runs.fixture.node);
    let mut copy = ended(&runs, json!({"message": "Hola"}), false).await;
    copy.run_id = Ulid::from_bytes([66; 16]);
    copy.lineage = copy.run_id;
    copy.node_id = origin;
    copy.inputs_json = Some(
        json!({
            "reads": {
                "bucket": "origin-only",
                "key": "a.txt",
                "version_id": Ulid::from_bytes([12; 16]).to_string(),
            }
        })
        .to_string(),
    );
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        run_key(copy.run_id).to_vec(),
        copy.to_bytes().unwrap(),
    )
    .await;
    let changes = drive(
        RunChangesOperation::new(&alice, runs.fixture.node, copy.run_id),
        context,
    )
    .await
    .unwrap();
    assert_eq!(changes["changed"], false, "{changes}");
}
