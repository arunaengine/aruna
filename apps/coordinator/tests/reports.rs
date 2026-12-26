//! Reports over recorded run logs: two real runs of one lineage go through a mocked node, then
//! a report session answers why, time, compare, changes, the run crate and the HTML report.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_workflow_contract::preflight::{RunLogEntry, RunLogPage, WorkflowSource};
use aruna_workflow_contract::{ContractError, CoordinatorMode, PreflightKind, PreflightResult};
use serde_json::Value;

use crate::host::{FakeHost, MockNode, TaskMode};
use crate::lifecycle::{code_start, finished_run, log_pages, snakemake_start};
use crate::workflows::{SNAKEMAKE, source};

/// The pages of a first run and of a second run that resumes it.
async fn recorded_runs() -> (Vec<RunLogPage>, Vec<RunLogPage>) {
    let first = finished_run(
        "run-first",
        snakemake_start(),
        MockNode::new(TaskMode::Succeed),
    )
    .await;
    let first_pages = log_pages(&first);
    let mut start = snakemake_start();
    start.resume_lineage = Some("run-first".into());
    start.prior_log_pages = first_pages.clone();
    let second = finished_run("run-second", start, MockNode::new(TaskMode::Succeed)).await;
    // The node logs only what the second run adds; the first run is in its own log.
    let begun = (second.log.iter())
        .filter(|entry| matches!(entry, RunLogEntry::Begin { .. }))
        .count();
    assert_eq!(begun, 1);
    (first_pages, log_pages(&second))
}

fn snakefile() -> WorkflowSource {
    source(&[("Snakefile", SNAKEMAKE)])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reports_recorded_runs() {
    let (first, second) = recorded_runs().await;
    let lineage: Vec<RunLogPage> = first.iter().chain(&second).cloned().collect();
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Report, "run-second").await;

    let why = host
        .preflight(PreflightKind::ComputeWhy {
            run_id: "run-second".into(),
            task_id: 1,
            log_pages: lineage.clone(),
        })
        .await;
    let Ok(PreflightResult::ComputeWhy { why_json }) = why else {
        panic!("{why:?}");
    };
    assert!(why_json.is_some_and(|why| why.is_object()));

    let time = host
        .preflight(PreflightKind::ComputeTime {
            run_id: "run-first".into(),
            log_pages: first.clone(),
        })
        .await;
    let Ok(PreflightResult::ComputeTime { time_json }) = time else {
        panic!("{time:?}");
    };
    assert!(time_json.is_some_and(|time| time.is_object()));

    let compare = host
        .preflight(PreflightKind::ComputeCompare {
            first_run_id: "run-first".into(),
            second_run_id: "run-second".into(),
            first_log_pages: first.clone(),
            second_log_pages: second.clone(),
        })
        .await;
    let Ok(PreflightResult::ComputeCompare { comparison_json }) = compare else {
        panic!("{compare:?}");
    };
    assert!(comparison_json.is_some_and(|comparison| comparison.is_object()));

    let changes = host
        .preflight(PreflightKind::ComputeChanges {
            run_id: "run-first".into(),
            log_pages: first.clone(),
        })
        .await;
    let Ok(PreflightResult::ComputeChanges { changes_json }) = changes else {
        panic!("{changes:?}");
    };
    assert_eq!(changes_json["run"]["id"], "run-first");
    let images = changes_json["images"].as_array().expect("images");
    assert!(images.iter().any(|image| {
        image["ran"]
            .as_str()
            .is_some_and(|ran| ran.contains("@sha256:"))
    }));

    let crate_result = host
        .preflight(PreflightKind::BuildRunCrate {
            run_id: "run-first".into(),
            log_pages: first.clone(),
            base_uri: "https://w3id.org/aruna/data/".into(),
            source: snakefile(),
            entrypoint: "Snakefile".into(),
        })
        .await;
    let Ok(PreflightResult::BuildRunCrate {
        metadata_json,
        files,
    }) = crate_result
    else {
        panic!("{crate_result:?}");
    };
    assert!(metadata_json["@graph"].is_array(), "{metadata_json}");
    assert!(
        files.contains(&"ro-crate-metadata.json".to_owned()),
        "{files:?}"
    );
    assert!(files.contains(&"Snakefile".to_owned()), "{files:?}");

    let report = host
        .preflight(PreflightKind::BuildReport {
            run_id: "run-first".into(),
            log_pages: first.clone(),
        })
        .await;
    let Ok(PreflightResult::BuildReport { html }) = report else {
        panic!("{report:?}");
    };
    assert!(html.contains("<html"), "{}", &html[..html.len().min(200)]);
    assert!(html.contains("run-first"));

    // Streamed replay pages work for single-run reports and two-run comparisons alike.
    for page in &first {
        host.send(
            &aruna_workflow_contract::HostToCoordinator::RunReplayPages {
                pages: vec![page.clone()],
            },
        )
        .await;
    }
    for page in &second {
        host.send(
            &aruna_workflow_contract::HostToCoordinator::RunReplayPages {
                pages: vec![page.clone()],
            },
        )
        .await;
    }
    let streamed = host
        .preflight(PreflightKind::ComputeCompare {
            first_run_id: "run-first".into(),
            second_run_id: "run-second".into(),
            first_log_pages: Vec::new(),
            second_log_pages: Vec::new(),
        })
        .await;
    let Ok(PreflightResult::ComputeCompare { comparison_json }) = streamed else {
        panic!("{streamed:?}");
    };
    assert!(comparison_json.is_some_and(|comparison| comparison.is_object()));

    host.shutdown().await.expect("a clean end");
}

/// The records in the log pages, as the coordinator wrote them.
fn records(pages: &mut [RunLogPage]) -> impl Iterator<Item = &mut Value> {
    let entries = pages.iter_mut().flat_map(|page| &mut page.entries);
    entries.map(|entry| match entry {
        RunLogEntry::Begin { run_start_json } => run_start_json,
        RunLogEntry::Change { change_json, .. } => change_json,
    })
}

// A run from before logs held times lies before the run that resumed it, also in a later replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn untimed_runs_first() {
    let (mut first, second) = recorded_runs().await;
    records(&mut first).for_each(|record| drop(record["time"].take()));
    let lineage: Vec<RunLogPage> = first.into_iter().chain(second).collect();
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Report, "run-second").await;
    let mut started = Vec::new();
    for run_id in ["run-first", "run-second"] {
        let kind = PreflightKind::ComputeChanges {
            run_id: run_id.into(),
            log_pages: lineage.clone(),
        };
        let changes = host.preflight(kind).await;
        let Ok(PreflightResult::ComputeChanges { changes_json }) = changes else {
            panic!("{changes:?}");
        };
        started.push(changes_json["run"]["started"].as_i64().expect("a start"));
    }
    assert!(started[0] < started[1], "{started:?}");
    host.shutdown().await.expect("a clean end");
}

// A report dates a run by the times in its log, however much later it reads the log. For a log
// from before it held times there is no time report.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_keeps_times() {
    let run = finished_run(
        "run-timed",
        snakemake_start(),
        MockNode::new(TaskMode::Succeed),
    )
    .await;
    let mut pages = log_pages(&run);
    let (mut started, mut ended) = (0, 0);
    for record in records(&mut pages) {
        let time = record["time"].as_i64().expect("a time") - 3_600_000;
        record["time"] = time.into();
        match record["change"].as_str() {
            None => started = time,
            Some("ended") => ended = time,
            Some(_) => {}
        }
    }
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Report, "run-timed").await;
    let mut report = async |log_pages: &[RunLogPage]| {
        let kind = PreflightKind::ComputeTime {
            run_id: "run-timed".into(),
            log_pages: log_pages.to_vec(),
        };
        match host.preflight(kind).await {
            Ok(PreflightResult::ComputeTime { time_json }) => time_json,
            other => panic!("{other:?}"),
        }
    };
    let time = report(&pages).await.expect("a time report");
    assert_eq!(
        (&time["started"], &time["ended"]),
        (&started.into(), &ended.into())
    );
    records(&mut pages).for_each(|record| drop(record["time"].take()));
    assert_eq!(report(&pages).await, None);
    host.shutdown().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_broken_logs() {
    let first = finished_run(
        "run-log",
        snakemake_start(),
        MockNode::new(TaskMode::Succeed),
    )
    .await;
    let pages = log_pages(&first);
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Report, "run-log").await;
    let unknown = host
        .preflight(PreflightKind::ComputeTime {
            run_id: "run-other".into(),
            log_pages: pages.clone(),
        })
        .await;
    assert!(
        matches!(unknown, Err(ContractError::NotFound { .. })),
        "{unknown:?}"
    );
    let mut reordered: Vec<RunLogEntry> =
        pages.iter().flat_map(|page| page.entries.clone()).collect();
    reordered.swap(1, 2);
    let reordered = vec![RunLogPage { entries: reordered }];
    let out_of_order = host
        .preflight(PreflightKind::BuildReport {
            run_id: "run-log".into(),
            log_pages: reordered,
        })
        .await;
    assert!(
        matches!(out_of_order, Err(ContractError::Invalid { .. })),
        "{out_of_order:?}"
    );
    let headless = vec![RunLogPage {
        entries: pages[0].entries[1..].to_vec(),
    }];
    let without_start = host
        .preflight(PreflightKind::ComputeTime {
            run_id: "run-log".into(),
            log_pages: headless,
        })
        .await;
    assert!(
        matches!(without_start, Err(ContractError::Invalid { .. })),
        "{without_start:?}"
    );
    host.shutdown().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replays_logged_results() {
    let mut node = MockNode::new(TaskMode::Succeed);
    node.accepted_code = Some(1);
    let first = finished_run("run-val-first", code_start(), node).await;
    let with_results = log_pages(&first);
    let has_results = with_results.iter().flat_map(|page| &page.entries).any(
        |entry| matches!(entry, RunLogEntry::Change { change_json, .. } if is_results(change_json)),
    );
    assert!(has_results, "first run log holds results");

    let without_results: Vec<RunLogPage> = with_results
        .iter()
        .map(|page| RunLogPage {
            entries: page
                .entries
                .iter()
                .filter(|entry| {
                    !matches!(entry, RunLogEntry::Change { change_json, .. } if is_results(change_json))
                })
                .cloned()
                .collect(),
        })
        .filter(|page| !page.entries.is_empty())
        .collect();

    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Report, "run-val-first").await;
    let time_with = host
        .preflight(PreflightKind::ComputeTime {
            run_id: "run-val-first".into(),
            log_pages: with_results.clone(),
        })
        .await
        .expect("time with results");
    let time_without = host
        .preflight(PreflightKind::ComputeTime {
            run_id: "run-val-first".into(),
            log_pages: without_results.clone(),
        })
        .await
        .expect("time without results");
    assert_eq!(time_with, time_without);

    let changes_with = host
        .preflight(PreflightKind::ComputeChanges {
            run_id: "run-val-first".into(),
            log_pages: with_results.clone(),
        })
        .await
        .expect("changes with results");
    let changes_without = host
        .preflight(PreflightKind::ComputeChanges {
            run_id: "run-val-first".into(),
            log_pages: without_results.clone(),
        })
        .await
        .expect("changes without results");
    assert_eq!(changes_with, changes_without);

    let report_json = |result: PreflightResult| -> Value {
        let PreflightResult::BuildReport { html } = result else {
            panic!("unexpected report result");
        };
        let start = html.find("id=\"report\">").expect("report json") + "id=\"report\">".len();
        let rest = &html[start..];
        let end = rest.find("</script>").expect("report end");
        let mut data: Value = serde_json::from_str(&rest[..end]).expect("valid json");
        data["written"] = Value::Null;
        data
    };
    let report_with = host
        .preflight(PreflightKind::BuildReport {
            run_id: "run-val-first".into(),
            log_pages: with_results.clone(),
        })
        .await
        .expect("report with results");
    let report_without = host
        .preflight(PreflightKind::BuildReport {
            run_id: "run-val-first".into(),
            log_pages: without_results,
        })
        .await
        .expect("report without results");
    assert_eq!(report_json(report_with), report_json(report_without));
    host.shutdown().await.expect("a clean end");

    let mut start = code_start();
    start.resume_lineage = Some("run-val-first".into());
    start.prior_log_pages = with_results;
    let mut second_node = MockNode::new(TaskMode::Succeed);
    second_node.accepted_code = Some(1);
    let _second = finished_run("run-val-second", start, second_node).await;
}

/// Whether a change of the run log holds the result values of the run.
fn is_results(change: &Value) -> bool {
    change["change"] == "outputs" && change["values"].is_object()
}
