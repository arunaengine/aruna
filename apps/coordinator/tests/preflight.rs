//! Preflight requests against real workflows of every language, composed ones with their Aruna
//! step settings included: checks, forms, value checks, dry runs, tool cards and lowering.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The offline check sets an environment variable, which edition 2024 makes unsafe.
#![allow(unsafe_code)]

use aruna_workflow_contract::preflight::{
    NodeKind, Severity, SuggestDirection, WorkflowLanguage, WorkflowSource,
};
use aruna_workflow_contract::{ContractError, CoordinatorMode, PreflightKind, PreflightResult};
use serde_json::{Value, json};

use crate::host::FakeHost;
use crate::workflows::{
    COMPOSED, CWL, FIXTURES, Fixture, NEXTFLOW, REVERSE_TOOL, SHOUT_TOOL, source,
};

fn check(fixture: &Fixture) -> PreflightKind {
    PreflightKind::Check {
        source: fixture.source(),
        language: fixture.language,
        entrypoint: fixture.entrypoint.into(),
    }
}

fn dry_run(fixture: &Fixture, inputs: Value) -> PreflightKind {
    PreflightKind::DryRun {
        source: fixture.source(),
        language: fixture.language,
        entrypoint: fixture.entrypoint.into(),
        inputs,
        params: Default::default(),
    }
}

/// The language uwe reports; wir documents and composed workflows run as wir.
fn reported(fixture: &Fixture) -> &'static str {
    match fixture.name {
        "composed" => "wir",
        name => name,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checks_every_language() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-check").await;
    for fixture in &FIXTURES {
        let result = host.preflight(check(fixture)).await;
        let Ok(PreflightResult::Check {
            runnable,
            report_json,
            images,
        }) = result
        else {
            panic!("{}: {result:?}", fixture.name);
        };
        assert!(runnable, "{}: {report_json}", fixture.name);
        assert_eq!(
            report_json["language"],
            reported(fixture),
            "{}",
            fixture.name
        );
        assert_eq!(images, ["debian:stable-slim"], "{}", fixture.name);
    }
    host.shutdown().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspects_every_language() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-inspect").await;
    for fixture in &FIXTURES {
        let result = host
            .preflight(PreflightKind::Inspect {
                source: fixture.source(),
                language: fixture.language,
                entrypoint: fixture.entrypoint.into(),
            })
            .await;
        let Ok(PreflightResult::Inspect { form_json, graph }) = result else {
            panic!("{}: {result:?}", fixture.name);
        };
        assert_eq!(form_json["language"], reported(fixture), "{}", fixture.name);
        assert_eq!(form_json["schema"]["type"], "object", "{}", fixture.name);
        // A Galaxy tool needs its input before it simulates; its form says so.
        if fixture.name == "galaxy" {
            assert_eq!(form_json["schema"]["required"], json!(["input"]));
            continue;
        }
        assert!(!graph.nodes.is_empty(), "{}", fixture.name);
    }
    let composed = &FIXTURES[7];
    let result = host
        .preflight(PreflightKind::Inspect {
            source: composed.source(),
            language: None,
            entrypoint: composed.entrypoint.into(),
        })
        .await;
    let Ok(PreflightResult::Inspect { graph, .. }) = result else {
        panic!("{result:?}");
    };
    let nodes: Vec<(&str, NodeKind)> = (graph.nodes.iter())
        .map(|node| (node.id.as_str(), node.kind))
        .collect();
    let expected = [
        ("input:text", NodeKind::Input),
        ("first", NodeKind::Step),
        ("second", NodeKind::Step),
        ("output:result", NodeKind::Output),
    ];
    assert_eq!(nodes, expected);
    let edges: Vec<(&str, &str)> = (graph.edges.iter())
        .map(|edge| (edge.from.as_str(), edge.to.as_str()))
        .collect();
    assert_eq!(
        edges,
        [
            ("input:text", "first"),
            ("first", "second"),
            ("second", "output:result")
        ]
    );
    host.shutdown().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validates_input_values() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-values").await;
    let validate = |values: Value| PreflightKind::ValidateValues {
        source: source(&[("hello.cwl", CWL)]),
        language: Some(WorkflowLanguage::Cwl),
        entrypoint: "hello.cwl".into(),
        values,
    };
    let accepted = host.preflight(validate(json!({"message": "Hola"}))).await;
    let Ok(PreflightResult::ValidateValues {
        valid,
        response_json,
    }) = accepted
    else {
        panic!("{accepted:?}");
    };
    assert!(valid, "{response_json}");
    let refused = host.preflight(validate(json!({"message": 3}))).await;
    let Ok(PreflightResult::ValidateValues {
        valid,
        response_json,
    }) = refused
    else {
        panic!("{refused:?}");
    };
    assert!(!valid);
    let diagnostics = response_json["diagnostics"]
        .as_array()
        .expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic["input"] == "message")
    );
    host.shutdown().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simulates_every_language() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-dry").await;
    for fixture in &FIXTURES {
        let result = host.preflight(dry_run(fixture, Value::Null)).await;
        if fixture.name == "galaxy" {
            assert!(
                matches!(result, Err(ContractError::Workflow { .. })),
                "{result:?}"
            );
            continue;
        }
        let Ok(PreflightResult::DryRun {
            graph_json, tasks, ..
        }) = result
        else {
            panic!("{}: {result:?}", fixture.name);
        };
        assert!(graph_json["simulation"].is_string(), "{}", fixture.name);
        assert!(!tasks.is_empty(), "{}", fixture.name);
    }
    let steps = |tasks: &[Value]| -> Vec<String> {
        (tasks.iter())
            .map(|task| task["step"].as_str().unwrap_or_default().to_owned())
            .collect()
    };
    let result = host.preflight(dry_run(&FIXTURES[1], Value::Null)).await;
    let Ok(PreflightResult::DryRun { tasks, .. }) = result else {
        panic!("{result:?}");
    };
    assert_eq!(steps(&tasks)[..3], ["greet", "greet", "collect"]);
    let values = json!({"text": "aruna://object/text"});
    let result = host.preflight(dry_run(&FIXTURES[7], values)).await;
    let Ok(PreflightResult::DryRun { tasks, .. }) = result else {
        panic!("{result:?}");
    };
    assert_eq!(steps(&tasks), ["reverse", "shout"]);
    host.shutdown().await.expect("a clean end");
}

async fn tool_cards(host: &mut FakeHost, files: &[(&str, &str)], entry: &str) -> Vec<Value> {
    let result = host
        .preflight(PreflightKind::ExtractTools {
            source: source(files),
            language: None,
            entrypoint: entry.into(),
        })
        .await;
    match result {
        Ok(PreflightResult::ExtractTools { tools }) => tools,
        other => panic!("{entry}: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extracts_tool_cards() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-tools").await;
    for fixture in FIXTURES.iter().filter(|fixture| fixture.name != "wir") {
        let entry = match fixture.name {
            "composed" => "tools/reverse.yaml",
            _ => fixture.entrypoint,
        };
        let tools = tool_cards(&mut host, fixture.files, entry).await;
        assert!(!tools.is_empty(), "{}", fixture.name);
        for tool in &tools {
            assert_eq!(tool["source"]["address"], entry, "{}: {tool}", fixture.name);
        }
    }
    let result = host
        .preflight(PreflightKind::ExtractTools {
            source: FIXTURES[6].source(),
            language: None,
            entrypoint: FIXTURES[6].entrypoint.into(),
        })
        .await;
    assert!(
        matches!(result, Err(ContractError::Workflow { .. })),
        "{result:?}"
    );
    let escaping = PreflightKind::ExtractTools {
        source: source(&[("../main.nf", "")]),
        language: None,
        entrypoint: "../main.nf".into(),
    };
    assert!(matches!(
        host.preflight(escaping).await,
        Err(ContractError::Invalid { .. })
    ));
    host.shutdown().await.expect("a clean end");
}

/// A tool that uwe runs from its file, since the card cannot express its input stream.
const SHOUT_CWL: &str = r#"cwlVersion: v1.2
class: CommandLineTool
baseCommand: [tr, a-z, A-Z]
hints:
  DockerRequirement:
    dockerPull: debian:stable-slim
inputs:
  text: File
stdin: $(inputs.text.path)
outputs:
  shouted:
    type: stdout
stdout: shouted.txt
"#;

const SHOUT_NF: &str = r#"process SHOUT {
    container 'debian:stable-slim'

    input:
    path text

    output:
    path 'shouted.txt', emit: shouted

    script:
    """
    tr a-z A-Z < $text > shouted.txt
    """
}

workflow {
    SHOUT(channel.fromPath(params.text))
}
"#;

const SHOUT_RULE: &str = r#"rule shout:
    input:
        text="text.txt"
    output:
        shouted="shouted.txt"
    container:
        "docker://debian:stable-slim"
    shell:
        "tr a-z A-Z < {input.text} > {output.shouted}"
"#;

/// A rule that runs a script of its own beside it.
const SCRIPT_RULE: &str = r#"rule shout:
    input:
        text="text.txt"
    output:
        shouted="shouted.txt"
    container:
        "docker://debian:stable-slim"
    script:
        "scripts/shout.py"
"#;

/// Lowers a workflow with two steps of the tool in the first of `files` and plays it with the wir
/// and `beside`. Answers the scripts that lowering made, or nothing when it does not play.
async fn plays_beside(
    host: &mut FakeHost,
    files: &[(&str, &str)],
    beside: &[(&str, &str)],
) -> Option<String> {
    let catalog_tools = tool_cards(host, files, files[0].0).await;
    let (id, version) = (&catalog_tools[0]["id"], &catalog_tools[0]["version"]);
    let uwe_yaml = format!(
        "uwe_version: \"1\"\nname: loud\ninputs:\n  text:\n    type: file\nsteps:\n  first:\n    \
         tool: {id}\n    version: {version}\n    in:\n      text: text\n  second:\n    \
         tool: {id}\n    version: {version}\n    in:\n      text: text\n"
    );
    let result = host
        .preflight(PreflightKind::LowerComposed {
            uwe_yaml,
            catalog_tools,
            tool_files: source(files),
        })
        .await;
    let Ok(PreflightResult::LowerComposed(lowering)) = result else {
        panic!("{result:?}");
    };
    let wir = lowering.wir_json.expect("a wir document").to_string();
    let mut files = vec![("workflow.wir.json", wir.as_str())];
    files.extend(beside);
    let mut source = source(&files);
    let scripts = lowering.files.iter().map(|file| file.content.as_slice());
    let scripts = String::from_utf8(scripts.collect::<Vec<_>>().concat()).expect("text");
    source.files.extend(lowering.files);
    let result = host
        .preflight(PreflightKind::DryRun {
            source,
            language: Some(WorkflowLanguage::Wir),
            entrypoint: "workflow.wir.json".into(),
            inputs: json!({"text": "aruna://object/text"}),
            params: Default::default(),
        })
        .await;
    let Ok(PreflightResult::DryRun { diagnostics, .. }) = result else {
        return None;
    };
    let failed = (diagnostics.iter()).any(|diagnostic| diagnostic.severity == Severity::Error);
    (!failed).then_some(scripts)
}

// The wir of a composed workflow names the file of a tool by its relative path, so the node sends
// that file with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lowered_reads_tools() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-files").await;
    let file = ("shout/1/shout.cwl", SHOUT_CWL);
    assert!(plays_beside(&mut host, &[file], &[]).await.is_none());
    assert!(plays_beside(&mut host, &[file], &[file]).await.is_some());
    host.shutdown().await.expect("a clean end");
}

// Argo, Nextflow and Snakemake tools run from a script that lowering made, which comes back with
// the wir and names the tool from its own folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lowered_brings_wrappers() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-wrap").await;
    let script = ("shout/3/scripts/shout.py", "print('SHOUT')");
    let tools: [(&[_], &str); 4] = [
        (&[("reverse/1/reverse.yaml", REVERSE_TOOL)], "reverse"),
        (&[("shout/1/main.nf", SHOUT_NF)], "../shout/1/main.nf"),
        (&[("shout/2/Snakefile", SHOUT_RULE)], "rule shout"),
        (
            &[("shout/3/Snakefile", SCRIPT_RULE), script],
            "../shout/3/scripts/shout.py",
        ),
    ];
    for (files, named) in tools {
        let scripts = plays_beside(&mut host, files, files).await;
        let scripts = scripts.unwrap_or_else(|| panic!("{} does not play", files[0].0));
        assert!(scripts.contains(named), "{scripts}");
    }
    host.shutdown().await.expect("a clean end");
}

const TOOL_FILES: [(&str, &str); 2] = [
    ("tools/reverse.yaml", REVERSE_TOOL),
    ("tools/shout.yaml", SHOUT_TOOL),
];

async fn catalog(host: &mut FakeHost) -> Vec<Value> {
    let mut tools = tool_cards(host, &TOOL_FILES, "tools/reverse.yaml").await;
    tools.extend(tool_cards(host, &TOOL_FILES, "tools/shout.yaml").await);
    tools
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lowers_composed_workflows() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-lower").await;
    let catalog_tools = catalog(&mut host).await;
    let lower = |uwe_yaml: String| PreflightKind::LowerComposed {
        uwe_yaml,
        catalog_tools: catalog_tools.clone(),
        tool_files: source(&TOOL_FILES),
    };
    let result = host.preflight(lower(COMPOSED.into())).await;
    let Ok(PreflightResult::LowerComposed(lowering)) = result else {
        panic!("{result:?}");
    };
    let errors: Vec<_> = (lowering.diagnostics.iter())
        .filter(|diagnostic| diagnostic.severity == Severity::Error)
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
    let wir = lowering.wir_json.as_ref().expect("a wir document");
    assert!(wir["wir_version"].is_string(), "{wir}");
    assert_eq!(lowering.step_settings.len(), 2);
    assert_eq!(
        lowering.step_settings["first"].resources.memory_gib,
        Some(1.5)
    );
    let site = lowering.step_settings["second"].placement.site.as_deref();
    assert_eq!(site, Some("giessen"));
    assert_eq!(lowering.graph.nodes.len(), 4);
    let lines: Vec<_> = lowering.graph.nodes.iter().map(|node| node.line).collect();
    assert_eq!(lines, [None, Some(12), Some(22), None]);
    assert!(lowering.check_json.is_some());

    let broken = COMPOSED
        .replace("cpus: 2", "cpus: 0")
        .replace("site: giessen", "site: giessen\n      queue: fast");
    let result = host.preflight(lower(broken)).await;
    let Ok(PreflightResult::LowerComposed(lowering)) = result else {
        panic!("{result:?}");
    };
    assert!(lowering.wir_json.is_none());
    let pointers: Vec<_> = (lowering.diagnostics.iter())
        .filter(|diagnostic| diagnostic.severity == Severity::Error)
        .map(|diagnostic| {
            let pointer = &diagnostic.pointer;
            (
                pointer.node.as_deref(),
                pointer.field.as_deref(),
                pointer.line,
            )
        })
        .collect();
    assert_eq!(
        pointers,
        [
            (Some("first"), Some("aruna.resources.cpus"), Some(16)),
            (Some("second"), Some("aruna"), Some(26)),
        ]
    );

    let misfit = COMPOSED.replace("text: first/reversed", "text: first/missing");
    let result = host.preflight(lower(misfit)).await;
    let Ok(PreflightResult::LowerComposed(lowering)) = result else {
        panic!("{result:?}");
    };
    assert!(lowering.wir_json.is_none());
    let edge = (lowering.diagnostics.iter())
        .find(|diagnostic| diagnostic.severity == Severity::Error)
        .expect("a refused edge or step");
    assert_eq!(edge.pointer.node.as_deref(), Some("second"), "{edge:?}");
    host.shutdown().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn suggests_catalog_tools() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-suggest").await;
    let catalog_tools = catalog(&mut host).await;
    let suggest = |direction: SuggestDirection, limit: u32| PreflightKind::SuggestTools {
        catalog_tools: catalog_tools.clone(),
        direction,
        kind: json!("file"),
        cardinality: json!("one"),
        formats: Vec::new(),
        conditions: Vec::new(),
        limit,
    };
    for (direction, ports) in [
        (SuggestDirection::Followers, ["text", "text"]),
        (SuggestDirection::Producers, ["reversed", "shouted"]),
    ] {
        let result = host.preflight(suggest(direction, 10)).await;
        let Ok(PreflightResult::SuggestTools { suggestions }) = result else {
            panic!("{result:?}");
        };
        let mut found: Vec<&str> = (suggestions.iter())
            .filter_map(|suggestion| suggestion["port"].as_str())
            .collect();
        found.sort_unstable();
        assert_eq!(found, ports, "{direction:?}");
        let result = host.preflight(suggest(direction, 1)).await;
        let Ok(PreflightResult::SuggestTools { suggestions }) = result else {
            panic!("{result:?}");
        };
        assert_eq!(suggestions.len(), 1);
    }
    // Bare Condition values (as the portal sends) also work for Followers alongside full Facts.
    let mut with_condition = suggest(SuggestDirection::Followers, 10);
    if let PreflightKind::SuggestTools { conditions, .. } = &mut with_condition {
        *conditions = vec![json!("indexed")];
    }
    let result = host.preflight(with_condition).await;
    assert!(
        matches!(result, Ok(PreflightResult::SuggestTools { suggestions }) if !suggestions.is_empty()),
        "bare conditions work for followers"
    );
    let mut wrong = suggest(SuggestDirection::Followers, 1);
    if let PreflightKind::SuggestTools { kind, .. } = &mut wrong {
        *kind = json!("folder");
    }
    assert!(matches!(
        host.preflight(wrong).await,
        Err(ContractError::Invalid { .. })
    ));
    host.shutdown().await.expect("a clean end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_order_checks() {
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-order").await;
    let result = host
        .preflight(PreflightKind::CheckOrder {
            source: FIXTURES[0].source(),
            language: FIXTURES[0].language,
            entrypoint: FIXTURES[0].entrypoint.into(),
        })
        .await;
    assert!(
        matches!(result, Err(ContractError::Unsupported { .. })),
        "{result:?}"
    );
    let missing = PreflightKind::Check {
        source: WorkflowSource::default(),
        language: None,
        entrypoint: "main.nf".into(),
    };
    assert!(matches!(
        host.preflight(missing).await,
        Err(ContractError::Invalid { .. })
    ));
    host.shutdown().await.expect("a clean end");
}

/// A check of `main.nf` beside this `nextflow.config`, with the offline flag that the
/// coordinator process sets in `main`.
async fn offline_check(
    host: &mut FakeHost,
    config: &str,
) -> Result<PreflightResult, ContractError> {
    static OFFLINE: std::sync::Once = std::sync::Once::new();
    // SAFETY: one write per process, of the value every coordinator holds. `std::env` readers
    // lock against it; C readers linked through uwe (SQLite) do not, which this test accepts.
    OFFLINE.call_once(|| unsafe { std::env::set_var("NXF_OFFLINE", "true") });
    let kind = PreflightKind::Check {
        source: source(&[("main.nf", NEXTFLOW), ("nextflow.config", config)]),
        language: Some(WorkflowLanguage::Nextflow),
        entrypoint: "main.nf".into(),
    };
    // Far below the two minutes a dropped connection waits, so a hang fails the test.
    tokio::time::timeout(std::time::Duration::from_secs(30), host.preflight(kind))
        .await
        .expect("the check ends without waiting on the network")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn skips_guarded_includes() {
    // Accepts connections and never answers, as dropped egress looks to a client.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("a local port");
    let port = silent.local_addr().expect("an address").port();
    let config = format!(
        "includeConfig !System.getenv('NXF_OFFLINE') ? 'http://127.0.0.1:{port}/custom.config' \
         : '/dev/null'\n"
    );
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-offline").await;
    let result = offline_check(&mut host, &config).await;
    let Ok(PreflightResult::Check {
        runnable,
        report_json,
        ..
    }) = result
    else {
        panic!("{result:?}");
    };
    assert!(runnable, "{report_json}");
    assert!(errors(&report_json).is_empty(), "{report_json}");
    host.shutdown().await.expect("a clean end");
}

/// The messages of the error problems of a check report.
fn errors(report_json: &Value) -> Vec<&str> {
    (report_json["problems"].as_array().into_iter().flatten())
        .filter(|problem| problem["kind"] == "error")
        .filter_map(|problem| problem["message"].as_str())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_remote_includes() {
    let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("a local port");
    let port = silent.local_addr().expect("an address").port();
    let config = format!("includeConfig 'http://127.0.0.1:{port}/custom.config'\n");
    let (mut host, _) = FakeHost::greeted(CoordinatorMode::Preflight, "pre-remote").await;
    let result = offline_check(&mut host, &config).await;
    let Ok(PreflightResult::Check { report_json, .. }) = result else {
        panic!("{result:?}");
    };
    let errors = errors(&report_json);
    assert_eq!(errors.len(), 1, "{report_json}");
    assert!(errors[0].contains("no network access"), "{report_json}");
    host.shutdown().await.expect("a clean end");
}
