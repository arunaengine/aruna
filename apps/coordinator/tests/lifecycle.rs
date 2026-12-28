//! Whole runs against a mocked node: the run start, image pins, the run log, task calls with
//! wrappers, uploads and step settings, live events, the end of the run and cancellation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_workflow_contract::host::SavedResults;
use aruna_workflow_contract::message::{RunStartPayload, TaskState};
use aruna_workflow_contract::preflight::{RunLogEntry, RunLogPage, WorkflowLanguage};
use aruna_workflow_contract::{
    ContractError, CoordinatorMode, CoordinatorToHost, HostRpcRequest, HostToCoordinator,
    LiveWorkflowEvent, PreflightKind, PreflightResult,
};
use serde_json::{Map, Value, json};

use crate::host::{FakeHost, MockNode, TaskMode, drive_run};
use crate::workflows::{
    ARGO, COMPOSED, COMPOSED_NEXTFLOW, CWL, EQUAL_FILES, FIXTURES, FOLDER_INPUT, REVERSE_TOOL,
    SHOUT_PROCESS, SHOUT_TOOL, SNAKEMAKE, source,
};

pub fn snakemake_start() -> RunStartPayload {
    RunStartPayload {
        source: source(&[("Snakefile", SNAKEMAKE)]),
        entrypoint: "Snakefile".into(),
        language: Some(WorkflowLanguage::Snakemake),
        inputs: Value::Null,
        params: Map::new(),
        pinned_images: BTreeMap::new(),
        cache_namespace: Some("group:test".into()),
        resume_lineage: None,
        secret_names: Vec::new(),
        network_isolated: true,
        max_pending: Some(4),
        prior_log_pages: Vec::new(),
        step_settings: BTreeMap::new(),
        step_names: BTreeMap::new(),
        output_prefix: Some("aruna://delivered".into()),
        gathers_files: true,
    }
}

/// Runs a workflow to its end against a node that finishes every task, and gives the node.
pub async fn finished_run(run_id: &str, start: RunStartPayload, node: MockNode) -> MockNode {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Run, run_id).await;
    let mut node = node;
    host.send(&HostToCoordinator::RunStart(start)).await;
    let finished = drive_run(&mut host, &mut node, None).await;
    assert!(finished.success, "the run failed: {:?}", finished.error);
    assert!(!finished.stopped);
    assert_eq!(finished.final_summary_json["run_id"], run_id);
    // A run session ends after its run.
    assert!(host.receive().await.is_none());
    host.finished().await.expect("a clean end");
    node
}

/// The run log of a node as pages of three entries, as the node pages it.
pub fn log_pages(node: &MockNode) -> Vec<RunLogPage> {
    node.pages(3)
}

// The node starts a run again under its own id when its coordinator broke off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continues_interrupted_run() {
    let node = MockNode::new(TaskMode::Succeed);
    let mut node = finished_run("run-broken", snakemake_start(), node).await;
    // The coordinator broke off before the last task started.
    let started = |entry: &RunLogEntry| match entry {
        RunLogEntry::Change { change_json, .. } => change_json["change"] == "started",
        RunLogEntry::Begin { .. } => false,
    };
    let last = node.log.iter().rposition(started).expect("a started task");
    node.log.truncate(last);
    let next = |run, pages| {
        let mut start = snakemake_start();
        start.resume_lineage = Some("run-broken".into());
        start.prior_log_pages = pages;
        finished_run(run, start, MockNode::new(TaskMode::Succeed))
    };
    // Another run may continue the broken one as well.
    next("run-other", log_pages(&node)).await;
    // One with saved results of its own, as a repeated run has them, starts from the beginning.
    let mut start = snakemake_start();
    start.resume_lineage = Some("run-broken".into());
    start.prior_log_pages = log_pages(&node);
    start.cache_namespace = Some("run:run-other".into());
    finished_run("run-other", start, MockNode::new(TaskMode::Succeed)).await;
    // A further start that was stopped at once, which the report below must not show instead.
    let logged = node.log.len();
    node.log.push(node.log[0].clone());
    node.log.push(RunLogEntry::Change {
        seq: 1000,
        change_json: json!({ "change": "ended", "error": null, "stopped": true }),
    });
    let stopped = log_pages(&node);
    next("run-other", stopped.clone()).await;
    node.log.truncate(logged);

    // The node knows the jobs of the first attempt by these, and does not run them again.
    let jobs = |node: &MockNode| -> BTreeMap<String, Value> {
        let tasks = node.tasks.iter();
        tasks
            .map(|task| (task.name.clone(), json!(task.task_key_seed)))
            .collect()
    };
    // A normal run ending on its own asks for no orphan stop.
    assert!(node.stopped_runs.is_empty());
    let second = next("run-broken", log_pages(&node)).await;
    assert_eq!(jobs(&second), jobs(&node));
    // A continued run ending on its own asks to stop any leftover side jobs.
    assert_eq!(second.stopped_runs, ["run-broken"]);
    // A failed orphan stop on a continued run warns and does not change the run result.
    let mut start = snakemake_start();
    start.resume_lineage = Some("run-broken".into());
    start.prior_log_pages = log_pages(&node);
    let mut failing = MockNode::new(TaskMode::Succeed);
    failing.fail_stop = true;
    let failing = finished_run("run-broken", start, failing).await;
    assert_eq!(failing.stopped_runs, ["run-broken"]);
    let sequence = |entry: &RunLogEntry| match entry {
        RunLogEntry::Change { seq, .. } => Some(*seq),
        RunLogEntry::Begin { .. } => None,
    };
    let newest = node.log.iter().rev().find_map(sequence);
    let first = second.log.iter().find_map(sequence);
    assert_eq!(first, newest.map(|newest| newest + 1));

    // The log with both attempts serves a further attempt, also when one broke off at once.
    node.log.extend(second.log);
    let begin = node.log[0].clone();
    node.log.push(begin.clone());
    next("run-broken", log_pages(&node)).await;
    node.log.pop();
    let start_only = vec![RunLogPage {
        entries: vec![begin],
    }];
    next("run-broken", start_only).await;

    // Reports show the last attempt; the time of a run with several comes from the node.
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Report, "run-broken").await;
    let report = host.preflight(PreflightKind::BuildReport {
        run_id: "run-broken".into(),
        log_pages: stopped,
    });
    let Ok(PreflightResult::BuildReport { html }) = report.await else {
        panic!("a report of the stopped run");
    };
    assert!(html.contains("greet"), "the tasks of the first start");
    let kinds = [
        PreflightKind::ComputeTime {
            run_id: "run-broken".into(),
            log_pages: log_pages(&node),
        },
        PreflightKind::ComputeWhy {
            run_id: "run-broken".into(),
            task_id: 1,
            log_pages: log_pages(&node),
        },
    ];
    for kind in kinds {
        let report = host.preflight(kind).await;
        let known = matches!(
            &report,
            Ok(PreflightResult::ComputeTime { time_json: None }
                | PreflightResult::ComputeWhy { why_json: None })
        );
        assert!(known, "{report:?}");
    }
}

// A run that resumes another one still does so when it starts again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continues_resumed_run() {
    let node = MockNode::new(TaskMode::Succeed);
    let first = finished_run("run-source", snakemake_start(), node).await;
    let mut pages = log_pages(&first);
    let resumed = |pages: &[RunLogPage]| {
        let mut start = snakemake_start();
        start.resume_lineage = Some("run-source".into());
        start.prior_log_pages = pages.to_vec();
        finished_run("run-next", start, MockNode::new(TaskMode::Succeed))
    };
    let mut broken = resumed(&pages).await;
    broken.log.truncate(broken.log.len() / 2);
    pages.extend(log_pages(&broken));
    let again = resumed(&pages).await;
    let begun = again.log.iter().find_map(|entry| match entry {
        RunLogEntry::Begin { run_start_json } => Some(run_start_json["resumes"].clone()),
        RunLogEntry::Change { .. } => None,
    });
    assert_eq!(begun, Some(json!("run-source")));

    // Its own log is enough for its report, and for a further run once its source is deleted.
    let own = log_pages(&again);
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Report, "run-next").await;
    let kind = PreflightKind::BuildReport {
        run_id: "run-next".into(),
        log_pages: own.clone(),
    };
    let report = host.preflight(kind).await;
    let built =
        matches!(&report, Ok(PreflightResult::BuildReport { html }) if html.contains("greet"));
    assert!(built, "{report:?}");
    let mut start = snakemake_start();
    start.resume_lineage = Some("run-next".into());
    start.prior_log_pages = own;
    finished_run("run-third", start, MockNode::new(TaskMode::Succeed)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_mocked_tasks() {
    let node = MockNode::new(TaskMode::Succeed);
    let node = finished_run("run-life", snakemake_start(), node).await;
    let steps: Vec<&str> = node
        .tasks
        .iter()
        .map(|task| task.step_id.as_str())
        .collect();
    assert!(
        steps.contains(&"greet") && steps.contains(&"collect"),
        "{steps:?}"
    );
    for task in &node.tasks {
        let wrapper = String::from_utf8_lossy(&task.command_wrapper_bytes);
        assert!(
            wrapper.starts_with("#!/bin/sh\n# The uwe task wrapper."),
            "{wrapper}"
        );
        assert!(task.name.starts_with("run-life-"), "{}", task.name);
        assert_eq!(task.attempt, 1);
        assert!(
            !task.network_allowed,
            "an isolated run gives no task the network"
        );
        assert!(
            task.image
                .as_deref()
                .is_some_and(|image| image.contains("@sha256:"))
        );
        assert!(!task.task_key_seed.is_empty());
        assert!(task.spec_json["format"].is_u64(), "{}", task.spec_json);
    }
    // The outputs of the greetings reach the collecting task by their addresses on the node, as
    // an upload could not carry a large one.
    let collect = (node.tasks.iter())
        .find(|task| task.step_id == "collect")
        .expect("collect");
    let known: Vec<_> = (collect.staged_files.iter())
        .filter_map(|file| file.address.as_deref())
        .collect();
    assert_eq!(known.len(), 2, "{:?}", collect.staged_files);
    assert!(
        (known.iter()).all(|address| address.starts_with("aruna://object/run-life-")
            && address.ends_with("?version=v1")),
        "{known:?}"
    );
    assert!(
        node.pinned
            .iter()
            .any(|image| image.contains("debian:stable-slim"))
    );
    // The run log starts with the run and numbers its changes from 1 without gaps.
    assert!(matches!(node.log.first(), Some(RunLogEntry::Begin { .. })));
    let seqs: Vec<u64> = (node.log.iter())
        .filter_map(|entry| match entry {
            RunLogEntry::Change { seq, .. } => Some(*seq),
            RunLogEntry::Begin { .. } => None,
        })
        .collect();
    assert_eq!(seqs, (1..=seqs.len() as u64).collect::<Vec<_>>());
    let ended = (node.log.iter()).any(|entry| {
        matches!(entry, RunLogEntry::Change { change_json, .. } if change_json["change"] == "ended")
    });
    assert!(ended, "the log records the end of the run");
    // Live events come in order: the start, task changes with counts, the end.
    assert!(node.event_seqs.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(matches!(
        node.events.first(),
        Some(LiveWorkflowEvent::RunStarted { .. })
    ));
    assert!(matches!(
        node.events.last(),
        Some(LiveWorkflowEvent::RunEnded { error: None, .. })
    ));
    let finished = (node.events.iter()).any(|event| {
        matches!(event, LiveWorkflowEvent::TaskChanged(change) if change.state == TaskState::Finished)
    });
    assert!(finished);
    let counts = (node.events.iter()).rev().find_map(|event| match event {
        LiveWorkflowEvent::Progress(counts) => Some(*counts),
        _ => None,
    });
    let counts = counts.expect("progress counts");
    assert_eq!((counts.running, counts.failed), (0, 0));
    assert_eq!(counts.finished, counts.requested);
}

fn composed_start(composed: &str) -> RunStartPayload {
    let mut start = snakemake_start();
    start.source = source(&[
        ("twice.uwe.yaml", composed),
        ("tools/reverse.yaml", REVERSE_TOOL),
        ("tools/shout.yaml", SHOUT_TOOL),
    ]);
    start.entrypoint = "twice.uwe.yaml".into();
    start.language = None;
    start.network_isolated = false;
    start.inputs = json!({"text": INPUT});
    start
}

const INPUT: &str = "aruna://object/input-text";

pub fn input_node() -> MockNode {
    let mut node = MockNode::new(TaskMode::Succeed);
    node.files
        .insert(INPUT.into(), b"first line\nsecond line\n".to_vec());
    node
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn applies_step_settings() {
    let node = finished_run("run-composed", composed_start(COMPOSED), input_node()).await;
    let task = |step: &str| {
        (node.tasks.iter())
            .find(|task| task.step_id == step)
            .unwrap_or_else(|| panic!("a task of {step}"))
    };
    let first = task("reverse");
    let settings = first
        .step_settings
        .as_ref()
        .expect("the settings of step first");
    assert_eq!(settings.resources.cpus, Some(2.0));
    assert_eq!(first.resources.cpus, 2);
    assert_eq!(first.resources.memory_bytes, Some(1536 << 20));
    assert!(!first.network_allowed, "step first runs without network");
    assert_eq!(first.site, None);
    let second = task("shout");
    assert_eq!(second.site.as_deref(), Some("giessen"));
    assert!(second.network_allowed);
    // The node gives the first step the input itself; the second gets the first's output.
    let direct: Vec<_> = first
        .direct_inputs
        .iter()
        .map(|input| &input.address)
        .collect();
    assert_eq!(direct, [&format!("{INPUT}?version=v1")]);
    assert_eq!(
        first.direct_inputs[0].aruna_id.as_deref(),
        Some("input-text")
    );
    assert!(first.staged_files.is_empty(), "{:?}", first.staged_files);
    let staged: Vec<_> = second
        .staged_files
        .iter()
        .map(|file| file.path.as_str())
        .collect();
    assert_eq!(staged, ["/tmp/in/text.txt"]);
}

// Files of equal content can have different placement policies. So a task and a result get each
// file from the task that made it, whichever of the files came last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn separates_equal_files() {
    for content in ["", "done\n"] {
        equal_files_run(content).await;
    }
    // A result of Snakemake goes through the folder of the workflow first.
    let mut node = MockNode::new(TaskMode::Succeed);
    node.content = Some("done\n");
    let node = finished_run("run-folder", snakemake_start(), node).await;
    let from = (node.delivered.iter()).map(|(from, _)| from.as_str());
    let from: Vec<_> = from.collect();
    assert!(
        matches!(from[..], [from] if from.contains("-collect-")),
        "{from:?}"
    );
}

async fn equal_files_run(content: &'static str) {
    let mut start = snakemake_start();
    start.source = source(&[("main.nf", EQUAL_FILES)]);
    start.entrypoint = "main.nf".into();
    start.language = Some(WorkflowLanguage::Nextflow);
    let mut node = MockNode::new(TaskMode::Succeed);
    node.content = Some(content);
    let node = finished_run("run-equal", start, node).await;
    let read = (node.tasks.iter())
        .find(|task| task.step_id == "READ")
        .expect("READ");
    let staged = (read.staged_files.iter())
        .filter_map(|file| Some((file.path.as_str(), file.address.as_deref()?)));
    let staged: BTreeMap<&str, &str> = staged.collect();
    let sent = (node.delivered.iter()).map(|(from, to)| (to.as_str(), from.as_str()));
    let sent: BTreeMap<&str, &str> = sent.collect();
    // Only the results that the workflow must not overwrite keep a file that lies there.
    assert_eq!(node.kept, ["late/done.txt"]);
    let made = |maker: &str| format!("aruna://object/run-equal-{maker}-1-");
    for (files, path, from) in [
        (&staged, "early.txt", made("EARLY-1")),
        (&staged, "late.txt", made("LATE-2")),
        (&staged, "dir/in.txt", made("EARLY-1")),
        // No task made this one, and its content does not tell which policies it needs.
        (&staged, "merged.txt", "aruna-staging://".into()),
        (&sent, "early/done.txt", made("EARLY-1")),
        (&sent, "early/dir/in.txt", made("EARLY-1")),
        (&sent, "late/done.txt", made("LATE-2")),
    ] {
        let known = files
            .get(path)
            .is_some_and(|address| address.starts_with(&from));
        assert!(known, "{path} is not from {from}: {files:?}");
    }
}

// A file that lies on another node keeps its placement policies only when the node copies it, so
// it goes by its address, unless the node is too old for that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stages_away_files() {
    for gathers_files in [true, false] {
        let mut start = snakemake_start();
        start.gathers_files = gathers_files;
        let mut node = MockNode::new(TaskMode::Succeed);
        node.away = true;
        let node = finished_run("run-away", start, node).await;
        let collect = (node.tasks.iter())
            .find(|task| task.step_id == "collect")
            .expect("collect");
        let known = (collect.staged_files.iter())
            .filter_map(|file| file.address.as_deref())
            .filter(|address| address.contains("node=peer"));
        assert_eq!(known.count(), if gathers_files { 2 } else { 0 });
    }
}

// A tool that ends with another code its task accepts keeps that code, which its outputs may read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keeps_accepted_code() {
    let tool = r#"cwlVersion: v1.2
class: CommandLineTool
baseCommand: [grep, nothing, /dev/null]
successCodes: [0, 1]
hints:
  DockerRequirement:
    dockerPull: debian:stable-slim
inputs: []
outputs:
  code:
    type: int
    outputBinding:
      outputEval: $(runtime.exitCode)
"#;
    let mut start = snakemake_start();
    start.source = source(&[("tool.cwl", tool)]);
    start.entrypoint = "tool.cwl".into();
    start.language = Some(WorkflowLanguage::Cwl);
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Run, "run-code").await;
    let mut node = MockNode::new(TaskMode::Succeed);
    node.accepted_code = Some(1);
    host.send(&HostToCoordinator::RunStart(start)).await;
    let finished = drive_run(&mut host, &mut node, None).await;
    assert!(finished.success, "the run failed: {:?}", finished.error);
    assert_eq!(finished.final_summary_json["outputs"]["code"], 1);
    assert_eq!(finished.final_summary_json["failed_tasks"], 0);
    let codes = (node.events.iter()).filter_map(|event| match event {
        LiveWorkflowEvent::TaskChanged(change) if change.state == TaskState::Finished => {
            Some(change.exit_code)
        }
        _ => None,
    });
    assert_eq!(codes.collect::<Vec<_>>(), [Some(1)]);
    assert!(host.receive().await.is_none());
    host.finished().await.expect("a clean end");
}

const GROWING: &str = r#"process GROW {
    container 'debian:stable-slim'
    memory { 1.GB * task.attempt }
    errorStrategy { task.exitStatus == 137 ? 'retry' : 'terminate' }
    maxRetries 1

    output:
    path 'grown.txt'

    script:
    'touch grown.txt'
}

workflow {
    GROW()
}
"#;

// A step that the cluster killed for lack of memory follows the rules of its workflow: this one
// tries again with more, once. The run then ends with the reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retries_killed_step() {
    for (killed, success) in [(1, true), (2, false)] {
        let mut start = snakemake_start();
        start.source = source(&[("main.nf", GROWING)]);
        start.entrypoint = "main.nf".into();
        start.language = Some(WorkflowLanguage::Nextflow);
        let (mut host, _) = FakeHost::greeted(CoordinatorMode::Run, "run-killed").await;
        let mut node = MockNode::new(TaskMode::Succeed);
        node.killed = killed;
        host.send(&HostToCoordinator::RunStart(start)).await;
        let finished = drive_run(&mut host, &mut node, None).await;
        assert_eq!(finished.success, success, "{:?}", finished.error);
        let memory = (node.tasks.iter()).map(|task| task.resources.memory_bytes);
        assert_eq!(memory.collect::<Vec<_>>(), [Some(1 << 30), Some(2 << 30)]);
        if !success {
            let error = finished.error.expect("the reason");
            assert!(error.contains("exit status (137)"), "{error}");
        }
        host.finished().await.expect("a clean end");
    }
}

const FORGETFUL: &str = r#"process WRITE {
    container 'debian:stable-slim'
    errorStrategy 'retry'
    maxRetries 1

    output:
    path 'written.txt'

    script:
    'touch written.txt'
}

workflow {
    WRITE()
}
"#;

/// The task number and attempt of each verdict in the run log, and whether it accepted them, as
/// the node reads them.
fn verdicts(node: &MockNode) -> Vec<(Option<u64>, u64, bool)> {
    let changes = node.log.iter().filter_map(|entry| match entry {
        RunLogEntry::Change { change_json, .. } => Some(change_json),
        RunLogEntry::Begin { .. } => None,
    });
    (changes.filter(|change| change["change"] == "validated"))
        .map(|change| {
            let attempt = change["attempt"].as_u64().expect("an attempt");
            let accepted = change["accepted"].as_bool().expect("a verdict");
            (change["task"].as_u64(), attempt, accepted)
        })
        .collect()
}

// A task that ends with 0 but writes no output file counts as failed. The node hears that verdict
// before the task is tried again, so it shares only the result of the second try.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reports_missing_output() {
    let mut start = snakemake_start();
    start.source = source(&[("main.nf", FORGETFUL)]);
    start.entrypoint = "main.nf".into();
    start.language = Some(WorkflowLanguage::Nextflow);
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Run, "run-forgetful").await;
    let mut node = MockNode::new(TaskMode::Succeed);
    node.forgetful = 1;
    host.send(&HostToCoordinator::RunStart(start)).await;
    let finished = loop {
        match host.receive().await.expect("an open channel") {
            CoordinatorToHost::RpcRequest { call_id, request } => {
                if let HostRpcRequest::StartTask(task) = &request {
                    let judged = verdicts(&node).len() as u32;
                    assert_eq!(judged + 1, task.attempt, "{}", task.name);
                }
                let result = node.answer(request).expect("an answer");
                let answer = HostToCoordinator::RpcResponse { call_id, result };
                host.send(&answer).await;
            }
            CoordinatorToHost::LiveEvent { .. } => {}
            CoordinatorToHost::RunFinished(finished) => break finished,
            other => panic!("unexpected frame {other:?}"),
        }
    };
    assert!(finished.success, "{:?}", finished.error);
    let seeds: Vec<_> = (node.tasks.iter())
        .map(|task| &task.task_key_seed)
        .collect();
    assert!(
        matches!(&seeds[..], [first, second] if first == second),
        "both tries have one key"
    );
    let saved = node.tasks.iter().map(|task| task.saved_results);
    let saved: Vec<_> = saved.collect();
    assert_eq!(saved, [SavedResults::Use, SavedResults::Replace]);
    let number = node.tasks[0].task_id;
    assert!(number.is_some());
    assert_eq!(verdicts(&node), [(number, 1, false), (number, 2, true)]);
    host.finished().await.expect("a clean end");
}

// In every language the workflow accepts each attempt that ended well by the task number and the
// attempt it started with, also after the node lost the first attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn judges_started_attempts() {
    for fixture in &FIXTURES {
        let mut start = snakemake_start();
        start.source = fixture.source();
        start.entrypoint = fixture.entrypoint.into();
        start.language = fixture.language;
        let (mut lost, mut again) = (1, None);
        match fixture.name {
            "argo" => {
                let rule = "retryStrategy: {retryPolicy: Always}\n    container:";
                let text = ARGO.replace("container:", rule);
                start.source = source(&[(fixture.entrypoint, &text)]);
                // Argo makes every try a task of its own.
                again = Some((Some(2), 1));
            }
            // Its Argo tools have no rule for another try.
            "composed" => {
                start.inputs = json!({"text": INPUT});
                (lost, again) = (0, Some((Some(2), 1)));
            }
            "galaxy" => start.inputs = json!({"input": INPUT}),
            _ => {}
        }
        let mut node = input_node();
        node.lost = lost;
        let node = finished_run(&format!("run-{}", fixture.name), start, node).await;
        // WDL and Galaxy write the files of their results as text.
        let values = logged_results(&node);
        assert!(values.is_empty(), "{}: {values:?}", fixture.name);
        let started = (node.tasks.iter()).map(|task| (task.task_id, u64::from(task.attempt)));
        let started: Vec<_> = started.collect();
        let again = again.unwrap_or((started[0].0, 2));
        let numbered = started.iter().all(|(task, _)| task.is_some());
        let whole = numbered && started.contains(&again);
        assert!(whole, "{}: {started:?}", fixture.name);
        let mut accepted: Vec<_> = (verdicts(&node).into_iter())
            // A task without a job, like a Snakemake target, is accepted too.
            .filter(|(task, attempt, yes)| *yes && started.contains(&(*task, *attempt)))
            .map(|(task, attempt, _)| (task, attempt))
            .collect();
        let mut expected = started[lost..].to_vec();
        accepted.sort_unstable();
        expected.sort_unstable();
        assert_eq!(accepted, expected, "{}", fixture.name);
    }
}

const UNCACHED: &str = r#"process KEEP {
    container 'debian:stable-slim'

    output:
    path 'kept.txt'

    script:
    'touch kept.txt'
}

process STAMP {
    container 'debian:stable-slim'
    cache false

    output:
    path 'stamp.txt'

    script:
    'date > stamp.txt'
}

workflow {
    KEEP()
    STAMP()
}
"#;

const UNREUSED: &str = r#"cwlVersion: v1.2
class: CommandLineTool
baseCommand: [date]
hints:
  DockerRequirement:
    dockerPull: debian:stable-slim
  WorkReuse:
    enableReuse: false
inputs: []
outputs: []
"#;

// Nextflow's `cache false` and CWL's `enableReuse: false` reach the node, which then answers with
// no saved result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sends_cache_directive() {
    let mut start = snakemake_start();
    start.source = source(&[("main.nf", UNCACHED)]);
    start.entrypoint = "main.nf".into();
    start.language = Some(WorkflowLanguage::Nextflow);
    let node = MockNode::new(TaskMode::Succeed);
    let node = finished_run("run-uncached", start, node).await;
    let mut saved: Vec<_> = (node.tasks.iter())
        .map(|task| (task.step_id.as_str(), task.saved_results))
        .collect();
    saved.sort_by_key(|(step, _)| *step);
    let expected = [("KEEP", SavedResults::Use), ("STAMP", SavedResults::Ignore)];
    assert_eq!(saved, expected);

    let mut start = snakemake_start();
    start.source = source(&[("tool.cwl", UNREUSED)]);
    start.entrypoint = "tool.cwl".into();
    start.language = Some(WorkflowLanguage::Cwl);
    let node = MockNode::new(TaskMode::Succeed);
    let node = finished_run("run-unreused", start, node).await;
    let saved: Vec<_> = node.tasks.iter().map(|task| task.saved_results).collect();
    assert_eq!(saved, [SavedResults::Replace]);
}

const PRINTING: &str = r#"process SAY {
    container 'debian:stable-slim'

    output:
    stdout

    script:
    'seq 20000'
}

process COUNT {
    container 'debian:stable-slim'

    input:
    val said

    output:
    path 'count.txt'

    script:
    "echo said ${said.size()} from ${said.take(3).trim()} > count.txt"
}

workflow {
    COUNT(SAY())
}
"#;

// A Nextflow step gets the whole text that another one printed, also when it is longer than the
// end of it that a node answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn passes_long_stdout() {
    for lines in [3, 20_000] {
        let mut start = snakemake_start();
        start.source = source(&[("main.nf", PRINTING)]);
        start.entrypoint = "main.nf".into();
        start.language = Some(WorkflowLanguage::Nextflow);
        let printed: String = (1..=lines).map(|line| format!("{line}\n")).collect();
        let told = format!("echo said {} from 1", printed.len());
        let mut node = MockNode::new(TaskMode::Succeed);
        node.printed = Some(printed);
        let node = finished_run("run-printing", start, node).await;
        let scripts = (node.files.values()).map(|bytes| String::from_utf8_lossy(bytes));
        let scripts: Vec<_> = scripts.filter(|text| text.contains("echo said")).collect();
        assert!(
            matches!(&scripts[..], [one] if one.contains(&told)),
            "{told}: {scripts:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_ambiguous_settings() {
    let shared = COMPOSED
        .replace("tool: shout", "tool: reverse")
        .replace("second/shouted", "second/reversed");
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Run, "run-shared").await;
    let mut node = input_node();
    host.send(&HostToCoordinator::RunStart(composed_start(&shared)))
        .await;
    let finished = drive_run(&mut host, &mut node, None).await;
    assert!(!finished.success);
    let error = finished.error.unwrap_or_default();
    assert!(error.contains("distinct tools"), "{error}");
    assert!(
        node.tasks.is_empty(),
        "no task starts with settings it cannot place"
    );
    assert!(host.receive().await.is_none());
    host.finished().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancels_running_tasks() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Run, "run-cancel").await;
    let mut node = MockNode::new(TaskMode::Hold);
    host.send(&HostToCoordinator::RunStart(snakemake_start()))
        .await;
    let finished = drive_run(&mut host, &mut node, Some(1)).await;
    assert!(finished.stopped, "{finished:?}");
    assert!(!finished.success);
    assert!(!node.tasks.is_empty());
    let started: Vec<&str> = node.tasks.iter().map(|task| task.name.as_str()).collect();
    assert!(
        !node.cancelled.is_empty(),
        "the node is asked to cancel the running tasks"
    );
    assert!(
        node.cancelled
            .iter()
            .all(|name| started.contains(&name.as_str()))
    );
    assert_eq!(node.stopped_runs, ["run-cancel"]);
    assert!(host.receive().await.is_none());
    host.finished().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolates_step_network() {
    let composed = COMPOSED
        .replace("      execution:\n        network: false\n", "")
        .replace(
            "      placement:\n        site: giessen\n",
            "      placement:\n        site: giessen\n      execution:\n        network: true\n",
        );
    let mut start = composed_start(&composed);
    start.network_isolated = true;
    let node = finished_run("run-net", start, input_node()).await;
    let first = (node.tasks.iter())
        .find(|task| task.step_id == "reverse")
        .expect("reverse");
    let second = (node.tasks.iter())
        .find(|task| task.step_id == "shout")
        .expect("shout");
    assert!(
        !first.network_allowed,
        "isolated run keeps default steps offline"
    );
    assert!(second.network_allowed, "step opting into network gets it");
    let targets: Vec<&str> = node
        .delivered
        .iter()
        .map(|(_, path)| path.as_str())
        .collect();
    assert!(
        targets.iter().any(|path| path.ends_with("shouted.txt")),
        "declared workflow outputs are delivered through host: {targets:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivers_declared_outputs() {
    let node = finished_run("run-deliver", composed_start(COMPOSED), input_node()).await;
    assert_eq!(node.delivered.len(), 1, "{:?}", node.delivered);
    assert_eq!(node.delivered[0].1, "shouted.txt");
    assert!(
        node.delivered[0].0.starts_with("aruna://object/"),
        "task output is delivered by reference: {:?}",
        node.delivered
    );

    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Run, "run-deliver-fail").await;
    let mut failing = input_node();
    failing.fail_delivery = Some(ContractError::Denied {
        message: "output bucket denied".into(),
    });
    host.send(&HostToCoordinator::RunStart(composed_start(COMPOSED)))
        .await;
    let finished = drive_run(&mut host, &mut failing, None).await;
    assert!(!finished.success, "delivery refusal fails the run");
    assert!(!finished.retryable, "a refusal is no fault of the host");
    let error = finished.error.unwrap_or_default();
    assert!(error.contains("output bucket denied"), "{error}");
    assert!(host.receive().await.is_none());
    host.finished().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_outage_passes() {
    // A short storage outage of the host while outputs are delivered is waited for.
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Run, "run-deliver-outage").await;
    let mut failing = input_node();
    failing.fail_delivery = Some(ContractError::internal("object storage unavailable"));
    host.send(&HostToCoordinator::RunStart(composed_start(COMPOSED)))
        .await;
    let finished = drive_run(&mut host, &mut failing, None).await;
    assert!(finished.success, "{:?}", finished.error);
    assert!(
        !failing.delivered.is_empty(),
        "the result arrives after all"
    );
    let told = failing.events.iter().any(|event| {
        matches!(event, LiveWorkflowEvent::Printed { text }
            if text.contains("Waiting to write the result") && text.contains("unavailable"))
    });
    assert!(told, "the run says what it waits for");
    assert!(host.receive().await.is_none());
    host.finished().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stages_remote_directory() {
    let tool = r#"cwlVersion: v1.2
class: CommandLineTool
baseCommand: [ls]
requirements:
  DockerRequirement:
    dockerPull: debian:stable-slim
inputs:
  folder:
    type: Directory
    inputBinding:
      position: 1
outputs:
  done:
    type: File
    outputBinding:
      glob: done.txt
"#;
    let remote = "s3://results/folder/?node=node-remote";
    let start = || {
        let mut s = snakemake_start();
        s.source = source(&[("tool.cwl", tool)]);
        s.entrypoint = "tool.cwl".into();
        s.language = Some(WorkflowLanguage::Cwl);
        s.inputs = json!({
            "folder": {
                "class": "Directory",
                "location": remote,
            }
        });
        s
    };

    // Direct-staged remote directory: UWE walks and stages query-bearing child URIs cleanly.
    let mut direct_node = MockNode::new(TaskMode::Succeed);
    direct_node.files.insert(
        "s3://results/folder/a.txt?node=node-remote".into(),
        b"alpha\n".to_vec(),
    );
    direct_node.files.insert(
        "s3://results/folder/sub/b.txt?node=node-remote".into(),
        b"beta\n".to_vec(),
    );
    let direct_node = finished_run("run-dir-direct", start(), direct_node).await;
    assert_eq!(direct_node.tasks.len(), 1);
    let addrs: Vec<&str> = direct_node.tasks[0]
        .direct_inputs
        .iter()
        .map(|d| d.address.as_str())
        .collect();
    assert!(
        addrs.contains(&"s3://results/folder/a.txt?node=node-remote&version=v1"),
        "{addrs:?}"
    );
    assert!(
        addrs.contains(&"s3://results/folder/sub/b.txt?node=node-remote&version=v1"),
        "{addrs:?}"
    );

    // Download-staged remote directory: UWE fetches each child via query-aware StorageDownload.
    let mut fetch_node = MockNode::new(TaskMode::Succeed);
    fetch_node.omit_sha256 = true;
    fetch_node.files.insert(
        "s3://results/folder/a.txt?node=node-remote".into(),
        b"alpha\n".to_vec(),
    );
    fetch_node.files.insert(
        "s3://results/folder/sub/b.txt?node=node-remote".into(),
        b"beta\n".to_vec(),
    );
    let fetch_node = finished_run("run-dir-fetch", start(), fetch_node).await;
    assert_eq!(fetch_node.tasks.len(), 1);
    assert!(!fetch_node.tasks[0].staged_files.is_empty());

    // CWL deep loadListing preserves RFC 3986 `node@bucket` authority across nested subdirs.
    let deep_tool = r#"cwlVersion: v1.2
class: CommandLineTool
baseCommand: [ls]
requirements:
  DockerRequirement:
    dockerPull: debian:stable-slim
  LoadListingRequirement:
    loadListing: deep_listing
inputs:
  folder:
    type: Directory
    inputBinding:
      position: 1
outputs:
  done:
    type: File
    outputBinding:
      glob: done.txt
"#;
    let mut deep_start = snakemake_start();
    deep_start.source = source(&[("tool.cwl", deep_tool)]);
    deep_start.entrypoint = "tool.cwl".into();
    deep_start.language = Some(WorkflowLanguage::Cwl);
    deep_start.inputs = json!({
        "folder": {
            "class": "Directory",
            "location": "s3://node-remote@results/folder/",
        }
    });
    let mut deep_node = MockNode::new(TaskMode::Succeed);
    deep_node.files.insert(
        "s3://node-remote@results/folder/a.txt".into(),
        b"remote-alpha\n".to_vec(),
    );
    deep_node.files.insert(
        "s3://node-remote@results/folder/sub/b.txt".into(),
        b"remote-beta\n".to_vec(),
    );
    // Decoy local files under the same bucket/key must never be listed by deep loadListing.
    deep_node.files.insert(
        "s3://results/folder/sub/decoy.txt".into(),
        b"local-decoy\n".to_vec(),
    );
    let deep_node = finished_run("run-dir-deep", deep_start, deep_node).await;
    assert!(
        deep_node
            .listed
            .iter()
            .any(|addr| addr.starts_with("s3://node-remote@results/folder/sub")),
        "{:?}",
        deep_node.listed
    );
    assert!(
        deep_node
            .listed
            .iter()
            .all(|addr| addr.starts_with("s3://node-remote@results/")),
        "deep loadListing leaked onto local coordinator: {:?}",
        deep_node.listed
    );
}

// A `path` of Nextflow does not say whether it is a file or a folder, so the storage decides.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stages_nextflow_folder() {
    let mut start = snakemake_start();
    start.source = source(&[("main.nf", FOLDER_INPUT)]);
    start.entrypoint = "main.nf".into();
    start.language = Some(WorkflowLanguage::Nextflow);
    start.inputs = json!({"index": "s3://results/index"});
    let mut node = MockNode::new(TaskMode::Succeed);
    for name in ["genome.fa", "parts/a%b.txt"] {
        let address = format!("s3://results/index/{name}");
        node.files.insert(address, name.as_bytes().to_vec());
    }
    let node = finished_run("run-folder", start, node).await;
    let inputs = node.tasks[0].direct_inputs.iter();
    let staged: BTreeMap<&str, u64> = inputs
        .map(|input| (input.path.as_str(), input.size))
        .collect();
    let expected = BTreeMap::from([("index/genome.fa", 9), ("index/parts/a%b.txt", 13)]);
    assert_eq!(staged, expected);
}

// The node learns the engine from the constant, and the build takes it from the manifest.
#[test]
fn names_linked_engine() {
    let manifest = include_str!("../Cargo.toml");
    let engine = manifest.lines().filter(|line| line.contains("uwe-rs\""));
    let wrong: Vec<&str> = engine
        .filter(|line| !line.contains(aruna_coordinator::UWE_REVISION))
        .collect();
    assert!(wrong.is_empty(), "{wrong:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stages_percent_children() {
    let tool = r#"cwlVersion: v1.2
class: CommandLineTool
baseCommand: [ls]
requirements:
  DockerRequirement:
    dockerPull: debian:stable-slim
inputs:
  folder:
    type: Directory
    inputBinding:
      position: 1
outputs:
  done:
    type: File
    outputBinding:
      glob: done.txt
"#;
    let start = || {
        let mut s = snakemake_start();
        s.source = source(&[("tool.cwl", tool)]);
        s.entrypoint = "tool.cwl".into();
        s.language = Some(WorkflowLanguage::Cwl);
        s.inputs = json!({
            "folder": {
                "class": "Directory",
                "location": "s3://results/folder/",
            }
        });
        s
    };

    // Siblings `a%20b`, `a b`, `a?b`, and `a%3Fb` coexist without URI collision or redirection.
    let mut direct_node = MockNode::new(TaskMode::Succeed);
    direct_node
        .files
        .insert("s3://results/folder/a%20b".into(), b"percent".to_vec());
    direct_node
        .files
        .insert("s3://results/folder/a b".into(), b"space".to_vec());
    direct_node
        .files
        .insert("s3://results/folder/a?b".into(), b"question".to_vec());
    direct_node
        .files
        .insert("s3://results/folder/a%3Fb".into(), b"escaped".to_vec());
    let direct_node = finished_run("run-pct-direct", start(), direct_node).await;
    let addrs: Vec<(&str, &str)> = direct_node.tasks[0]
        .direct_inputs
        .iter()
        .map(|d| (d.address.as_str(), d.digest.as_str()))
        .collect();
    let q_digest = task_model::Digest::sha256(b"question").to_string();
    let e_digest = task_model::Digest::sha256(b"escaped").to_string();
    assert!(
        addrs
            .iter()
            .any(|(a, _)| *a == "s3://results/folder/a%2520b?version=v1"),
        "expected encoded percent child in direct inputs: {addrs:?}"
    );
    assert!(
        addrs
            .iter()
            .any(|(a, _)| *a == "s3://results/folder/a b?version=v1"),
        "expected space child in direct inputs: {addrs:?}"
    );
    assert!(
        addrs
            .iter()
            .any(|(a, d)| *a == "s3://results/folder/a%3Fb?version=v1" && *d == q_digest),
        "expected distinct digest for a?b: {addrs:?}"
    );
    assert!(
        addrs
            .iter()
            .any(|(a, d)| *a == "s3://results/folder/a%253Fb?version=v1" && *d == e_digest),
        "expected distinct digest for a%3Fb: {addrs:?}"
    );

    // Without stored SHA-256, provider hashes each encoded URI directly with zero shared aliases.
    let mut fetch_node = MockNode::new(TaskMode::Succeed);
    fetch_node.omit_sha256 = true;
    fetch_node
        .files
        .insert("s3://results/folder/a%20b".into(), b"percent".to_vec());
    fetch_node
        .files
        .insert("s3://results/folder/a b".into(), b"space".to_vec());
    fetch_node
        .files
        .insert("s3://results/folder/a?b".into(), b"question".to_vec());
    fetch_node
        .files
        .insert("s3://results/folder/a%3Fb".into(), b"escaped".to_vec());
    let fetch_node = finished_run("run-pct-fetch", start(), fetch_node).await;
    assert!(
        fetch_node
            .downloads
            .iter()
            .any(|addr| addr == "s3://results/folder/a%2520b?version=v1"),
        "must hash encoded percent child: {:?}",
        fetch_node.downloads
    );
    assert!(
        fetch_node
            .downloads
            .iter()
            .any(|addr| addr == "s3://results/folder/a%3Fb?version=v1"),
        "must hash encoded question child: {:?}",
        fetch_node.downloads
    );
    assert!(
        fetch_node
            .downloads
            .iter()
            .any(|addr| addr == "s3://results/folder/a%253Fb?version=v1"),
        "must hash double-encoded escaped child: {:?}",
        fetch_node.downloads
    );
    let hashed: Vec<(&str, &str)> = fetch_node.tasks[0]
        .direct_inputs
        .iter()
        .map(|d| (d.address.as_str(), d.digest.as_str()))
        .collect();
    assert!(
        hashed
            .iter()
            .any(|(a, d)| a.starts_with("s3://results/folder/a%3Fb") && *d == q_digest),
        "expected verified a?b digest: {hashed:?}"
    );
    assert!(
        hashed
            .iter()
            .any(|(a, d)| a.starts_with("s3://results/folder/a%253Fb") && *d == e_digest),
        "expected verified a%3Fb digest: {hashed:?}"
    );
}

/// The start of a composed workflow in the form that a node stores it in.
pub async fn lowered_start(uwe_yaml: &str, tool_files: &[(&str, &str)]) -> RunStartPayload {
    use aruna_workflow_contract::{PreflightKind, PreflightResult};

    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-lower-run").await;
    let mut catalog_tools = Vec::new();
    for (entry, _) in tool_files {
        let extracted = host
            .preflight(PreflightKind::ExtractTools {
                source: source(tool_files),
                language: None,
                entrypoint: (*entry).into(),
            })
            .await
            .expect("tool extracts");
        let PreflightResult::ExtractTools { tools } = extracted else {
            panic!("unexpected extract result");
        };
        catalog_tools.extend(tools);
    }
    let lowered = host
        .preflight(PreflightKind::LowerComposed {
            uwe_yaml: uwe_yaml.into(),
            catalog_tools,
            tool_files: source(tool_files),
        })
        .await
        .expect("composed lowers");
    let PreflightResult::LowerComposed(lowering) = lowered else {
        panic!("unexpected lowering result");
    };
    host.shutdown().await.expect("a clean end");

    let wir = lowering.wir_json.expect("a wir document").to_string();
    let mut files = vec![("workflow.wir.json", wir.as_str())];
    files.extend(tool_files.iter().copied());
    let mut workflow = source(&files);
    workflow.files.extend(lowering.files);
    let mut start = snakemake_start();
    start.source = workflow;
    start.entrypoint = "workflow.wir.json".into();
    start.language = Some(WorkflowLanguage::Wir);
    start.network_isolated = false;
    start.inputs = json!({"text": INPUT});
    start.step_settings = lowering.step_settings;
    start.step_names = lowering.step_names;
    start
}

// The settings of a step also reach a tool that is a Nextflow process, for which uwe writes a
// workflow of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nextflow_step_settings() {
    let files = [("tools/shout.nf", SHOUT_PROCESS)];
    let start = lowered_start(COMPOSED_NEXTFLOW, &files).await;
    let node = finished_run("run-process", start, input_node()).await;
    let cpus = (node.tasks.iter()).map(|task| (task.step_id.as_str(), task.resources.cpus));
    let cpus: Vec<_> = cpus.collect();
    assert_eq!(cpus, [("node_SHOUT", 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lowered_step_settings() {
    let tool_files = [
        ("tools/reverse.yaml", REVERSE_TOOL),
        ("tools/shout.yaml", SHOUT_TOOL),
    ];
    let start = lowered_start(COMPOSED, &tool_files).await;
    let node = finished_run("run-lowered", start, input_node()).await;
    let first = node
        .tasks
        .iter()
        .find(|t| t.step_id == "reverse")
        .expect("reverse");
    assert!(
        first.step_settings.is_some(),
        "lowered step keeps aruna settings"
    );
    assert_eq!(first.resources.cpus, 2);
    assert!(!first.network_allowed);
    let second = node
        .tasks
        .iter()
        .find(|t| t.step_id == "shout")
        .expect("shout");
    assert_eq!(second.site.as_deref(), Some("giessen"));
}

pub fn code_start() -> RunStartPayload {
    let tool = r#"cwlVersion: v1.2
class: CommandLineTool
baseCommand: [grep, nothing, /dev/null]
successCodes: [0, 1]
hints:
  DockerRequirement:
    dockerPull: debian:stable-slim
inputs: []
outputs:
  code:
    type: int
    outputBinding:
      outputEval: $(runtime.exitCode)
"#;
    let mut start = snakemake_start();
    start.source = source(&[("tool.cwl", tool)]);
    start.entrypoint = "tool.cwl".into();
    start.language = Some(WorkflowLanguage::Cwl);
    start
}

fn logged_results(node: &MockNode) -> Vec<Value> {
    (node.log.iter())
        .filter_map(|entry| match entry {
            RunLogEntry::Change { change_json, .. } if change_json["change"] == "outputs" => {
                change_json.get("values").cloned()
            }
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn logs_result_values() {
    let mut int_node = MockNode::new(TaskMode::Succeed);
    int_node.accepted_code = Some(1);
    let int_node = finished_run("run-val-int", code_start(), int_node).await;
    assert_eq!(logged_results(&int_node), [json!({"code": 1})]);
    let seqs: Vec<u64> = (int_node.log.iter())
        .filter_map(|entry| match entry {
            RunLogEntry::Change { seq, .. } => Some(*seq),
            RunLogEntry::Begin { .. } => None,
        })
        .collect();
    assert_eq!(seqs, (1..=seqs.len() as u64).collect::<Vec<_>>());

    let mut file_start = snakemake_start();
    file_start.source = source(&[("hello.cwl", CWL)]);
    file_start.entrypoint = "hello.cwl".into();
    file_start.language = Some(WorkflowLanguage::Cwl);
    let file_node =
        finished_run("run-val-file", file_start, MockNode::new(TaskMode::Succeed)).await;
    assert!(logged_results(&file_node).is_empty());

    let record_tool = r#"cwlVersion: v1.2
class: CommandLineTool
baseCommand: [grep, nothing, /dev/null]
successCodes: [0, 1]
hints:
  DockerRequirement:
    dockerPull: debian:stable-slim
inputs: []
outputs:
  code:
    type: int
    outputBinding:
      outputEval: $(runtime.exitCode)
  bundle:
    type:
      type: record
      fields:
        count:
          type: int
          outputBinding:
            outputEval: $(runtime.exitCode)
        file:
          type: File
          outputBinding:
            glob: out.txt
"#;
    let mut rec_start = snakemake_start();
    rec_start.source = source(&[("record.cwl", record_tool)]);
    rec_start.entrypoint = "record.cwl".into();
    rec_start.language = Some(WorkflowLanguage::Cwl);
    let mut rec_node = MockNode::new(TaskMode::Succeed);
    rec_node.accepted_code = Some(1);
    let rec_node = finished_run("run-val-rec", rec_start, rec_node).await;
    assert_eq!(logged_results(&rec_node), [json!({"code": 1})]);
}
