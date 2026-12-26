//! JavaScript of CWL documents in the real coordinator program: requests and runs that need it,
//! the limits of its worker process, and that no worker outlives its request or run.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_workflow_contract::message::RunStartPayload;
use aruna_workflow_contract::preflight::{Severity, WorkflowLanguage};
use aruna_workflow_contract::{
    CoordinatorMode, CoordinatorToHost, HostToCoordinator, PreflightKind, PreflightResult,
};
use serde_json::{Value, json};

use crate::host::{FakeHost, MockNode, TaskMode, drive_run};
use crate::lifecycle::snakemake_start;
use crate::workflows::source;

/// A tool that says what its script makes of the message.
const TOOL: &str = r#"cwlVersion: v1.2
class: CommandLineTool
baseCommand: echo
requirements:
  InlineJavascriptRequirement: {}
hints:
  DockerRequirement:
    dockerPull: debian:stable-slim
inputs:
  message:
    type: string
    default: hello
    inputBinding:
      valueFrom: "${SCRIPT}"
outputs:
  said:
    type: stdout
stdout: said.txt
"#;

/// Two tools with an expression between them that reads the file of the first.
const STEPS: &str = r#"cwlVersion: v1.2
class: Workflow
requirements:
  InlineJavascriptRequirement: {}
hints:
  DockerRequirement:
    dockerPull: debian:stable-slim
inputs:
  message:
    type: string
    default: hello
outputs:
  said:
    type: File
    outputSource: last/said
steps:
  first:
    in: {message: message}
    out: [said]
    run:
      class: CommandLineTool
      baseCommand: echo
      inputs:
        message:
          type: string
          inputBinding: {valueFrom: $(self.toUpperCase())}
      outputs:
        said: {type: stdout}
      stdout: first.txt
  middle:
    in: {said: first/said}
    out: [words]
    run:
      class: ExpressionTool
      inputs:
        said: {type: File, loadContents: true}
      outputs:
        words: string
      expression: "${return {words: inputs.said.contents.trim().split(' ').reverse().join('-')};}"
  last:
    in: {words: middle/words}
    out: [said]
    run:
      class: CommandLineTool
      baseCommand: echo
      inputs:
        words:
          type: string
          inputBinding: {position: 1}
      outputs:
        said: {type: stdout}
      stdout: last.txt
"#;

const SHOUT: &str = "return inputs.message.toUpperCase();";
/// Its turns are long searches in one call of the engine, so the time runs out before any count
/// of steps does.
const ENDLESS: &str =
    "var text = 'x'; while (text.length < 8388608) text += text; while (true) text.indexOf('y');";

fn tool(script: &str) -> String {
    TOOL.replace("SCRIPT", script)
}

fn start(entry: &str, document: &str) -> RunStartPayload {
    let mut start = snakemake_start();
    start.source = source(&[(entry, document)]);
    start.entrypoint = entry.into();
    start.language = Some(WorkflowLanguage::Cwl);
    start
}

/// The tasks a dry run plans with a script, or the reason why it failed.
async fn dry_run(host: &mut FakeHost, script: &str, message: &str) -> Result<String, String> {
    let kind = PreflightKind::DryRun {
        source: source(&[("tool.cwl", &tool(script))]),
        language: Some(WorkflowLanguage::Cwl),
        entrypoint: "tool.cwl".into(),
        inputs: json!({"message": message}),
        params: Default::default(),
    };
    match host.preflight(kind).await {
        Ok(PreflightResult::DryRun {
            graph_json,
            diagnostics,
            ..
        }) => match (diagnostics.iter()).find(|found| found.severity == Severity::Error) {
            Some(error) => Err(error.message.clone()),
            None => Ok(graph_json.to_string()),
        },
        Err(error) => Err(error.to_string()),
        other => panic!("expected a dry run, got {other:?}"),
    }
}

/// The time on a processor, in ticks of the kernel, of each process that `parent` started and
/// that still exists. One that ended counts too until its parent waited for it.
fn children(parent: u32) -> Vec<u64> {
    let processes = std::fs::read_dir("/proc").expect("a process list");
    (processes.flatten())
        .filter_map(|process| std::fs::read_to_string(process.path().join("stat")).ok())
        .filter_map(|stat| {
            let fields: Vec<&str> = stat.rsplit(") ").next()?.split(' ').collect();
            (fields.get(1)?.parse() == Ok(parent)).then(|| fields.get(11)?.parse().ok())?
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answers_with_javascript() {
    let (mut host, id) = FakeHost::program(CoordinatorMode::Preflight, "js-answers").await;
    let planned = dry_run(&mut host, SHOUT, "hola").await.expect("a plan");
    assert!(planned.contains("HOLA"), "{planned}");
    let (source, language) = (source(&[("steps.cwl", STEPS)]), Some(WorkflowLanguage::Cwl));
    let entrypoint = "steps.cwl".to_owned();
    let result = host
        .preflight(PreflightKind::Check {
            source: source.clone(),
            language,
            entrypoint: entrypoint.clone(),
        })
        .await;
    let Ok(PreflightResult::Check { report_json, .. }) = result else {
        panic!("{result:?}");
    };
    let problems = report_json["problems"].as_array().into_iter().flatten();
    let errors: Vec<&Value> = problems.filter(|one| one["kind"] == "error").collect();
    assert!(errors.is_empty(), "{errors:?}");
    let result = host
        .preflight(PreflightKind::Inspect {
            source: source.clone(),
            language,
            entrypoint: entrypoint.clone(),
        })
        .await;
    let Ok(PreflightResult::Inspect { graph, .. }) = result else {
        panic!("{result:?}");
    };
    assert!(!graph.nodes.is_empty(), "{graph:?}");
    let result = host
        .preflight(PreflightKind::ValidateValues {
            source,
            language,
            entrypoint,
            values: json!({"message": "hola"}),
        })
        .await;
    assert!(
        matches!(
            result,
            Ok(PreflightResult::ValidateValues { valid: true, .. })
        ),
        "{result:?}"
    );
    assert_eq!(children(id), [0; 0]);
    host.shutdown().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_expression_step() {
    let (mut host, id) = FakeHost::program(CoordinatorMode::Run, "js-run").await;
    let mut node = MockNode::new(TaskMode::Succeed);
    host.send(&HostToCoordinator::RunStart(start("steps.cwl", STEPS)))
        .await;
    let finished = drive_run(&mut host, &mut node, None).await;
    assert_eq!(children(id), [0; 0]);
    assert!(finished.success, "the run failed: {:?}", finished.error);
    let told: Vec<String> = (node.tasks.iter())
        .map(|task| task.spec_json.to_string())
        .collect();
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(told[0].contains("HELLO"), "{}", told[0]);
    assert!(told[1].contains("first-of-first.txt-output"), "{}", told[1]);
    host.shutdown().await.expect("a clean end");
}

// The standard output is the channel to the node here, so a CWL tool in a Snakemake rule must not
// print its results there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_snakemake_rule() {
    let (mut host, id) = FakeHost::program(CoordinatorMode::Run, "js-rule").await;
    let mut node = MockNode::new(TaskMode::Succeed);
    let rule =
        "rule shout:\n    output: 'said.txt'\n    params: message='hola'\n    cwl: 'tool.cwl'\n";
    let mut start = snakemake_start();
    start.source = source(&[("Snakefile", rule), ("tool.cwl", &tool(SHOUT))]);
    host.send(&HostToCoordinator::RunStart(start)).await;
    let finished = drive_run(&mut host, &mut node, None).await;
    assert_eq!(children(id), [0; 0]);
    assert!(finished.success, "the run failed: {:?}", finished.error);
    let told: Vec<String> = (node.tasks.iter())
        .map(|task| task.spec_json.to_string())
        .collect();
    assert!(told.iter().any(|spec| spec.contains("HOLA")), "{told:?}");
    host.shutdown().await.expect("a clean end");
}

// A script at a limit of its worker ends its own request with a reason, and the coordinator
// answers the next request with a new worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn survives_greedy_scripts() {
    let (mut host, id) = FakeHost::program(CoordinatorMode::Preflight, "js-limits").await;
    let deep = "var deep = 1; for (var i = 0; i < 1000; i++) deep = [deep]; return deep;";
    let deeper = &deep.replace("1000", "100000");
    let hungry = "var text = 'x'; while (true) text += text;";
    for (script, limit) in [
        (deep, "exceeds 64"),
        (deeper, "nested too deeply"),
        (hungry, "limit of 256 MiB"),
        (ENDLESS, "limit of 20"),
    ] {
        let error = dry_run(&mut host, script, "hola").await.expect_err(script);
        assert!(error.contains(limit), "{script}: {error}");
        assert_eq!(children(id), [0; 0], "{script}");
        let planned = dry_run(&mut host, SHOUT, "next").await.expect("a plan");
        assert!(planned.contains("NEXT"), "{planned}");
    }
    host.shutdown().await.expect("a clean end");
}

// One coordinator answers requests of different users, so nothing of one may reach the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn separates_two_requests() {
    let (mut host, id) = FakeHost::program(CoordinatorMode::Preflight, "js-users").await;
    let keep = "var kept = inputs.message; globalThis.kept = kept; Object.prototype.kept = kept; \
                return kept + '-kept';";
    let planned = dry_run(&mut host, keep, "secret").await.expect("a plan");
    assert_eq!(children(id), [0; 0], "a worker outlived its request");
    assert!(planned.contains("secret-kept"), "{planned}");
    let look = "return inputs.message + '-sees-' + typeof globalThis.kept + '-' + typeof {}.kept;";
    let planned = dry_run(&mut host, look, "other").await.expect("a plan");
    assert_eq!(children(id), [0; 0], "a worker outlived its request");
    assert!(
        planned.contains("other-sees-undefined-undefined"),
        "{planned}"
    );
    assert!(!planned.contains("secret"), "{planned}");
    host.shutdown().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_ends_worker() {
    let (mut host, id) = FakeHost::program(CoordinatorMode::Run, "js-cancel").await;
    let mut node = MockNode::new(TaskMode::Succeed);
    host.send(&HostToCoordinator::RunStart(start(
        "tool.cwl",
        &tool(ENDLESS),
    )))
    .await;
    let mut poll = tokio::time::interval(Duration::from_millis(10));
    let mut cancelled = false;
    let finished = loop {
        tokio::select! {
            frame = host.receive() => match frame {
                Some(CoordinatorToHost::RpcRequest { call_id, request }) => {
                    let result = node.answer(request).expect("an answer");
                    host.send(&HostToCoordinator::RpcResponse { call_id, result }).await;
                }
                Some(CoordinatorToHost::RunFinished(finished)) => break finished,
                Some(_) => {}
                None => panic!("the coordinator closed the channel before the run ended"),
            },
            // Half a second of work is more than a start takes, so the cancel meets the loop.
            _ = poll.tick(), if !cancelled => if children(id).iter().any(|ticks| *ticks >= 50) {
                cancelled = true;
                let reason = "the owner cancelled the run".to_owned();
                host.send(&HostToCoordinator::Cancel { reason }).await;
            },
        }
    };
    assert_eq!(children(id), [0; 0], "the worker outlived its run");
    assert!(cancelled && finished.stopped, "{finished:?}");
    assert!(node.tasks.is_empty(), "{:?}", node.tasks);
    host.shutdown().await.expect("a clean end");
}

/// Returns its input as it is and in a folder that the run puts together.
const RETURNED: &str = r#"cwlVersion: v1.2
class: ExpressionTool
requirements:
  InlineJavascriptRequirement: {}
inputs:
  text: File
outputs:
  single: File
  folder: Directory
expression: |
  ${
    var folder = { class: "Directory", basename: "folder", listing: [inputs.text] };
    return { single: inputs.text, folder: folder };
  }
"#;

// An input that a run returns unchanged is delivered as the object itself, whose placement
// policies an upload would lose, also inside a folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returns_input_unchanged() {
    let address = "aruna://object/input.txt?version=v7";
    let mut start = start("returned.cwl", RETURNED);
    start.inputs = json!({ "text": { "class": "File", "location": address } });
    let mut node = MockNode::new(TaskMode::Succeed);
    node.files.insert(address.into(), b"text\n".to_vec());
    let (mut host, _) = FakeHost::program(CoordinatorMode::Run, "run-returned").await;
    host.send(&HostToCoordinator::RunStart(start)).await;
    let finished = drive_run(&mut host, &mut node, None).await;
    assert!(finished.success, "{:?}", finished.error);
    let from: Vec<&str> = (node.delivered.iter())
        .map(|(from, _)| from.as_str())
        .collect();
    assert_eq!(from, [address, address], "{:?}", node.delivered);
}
