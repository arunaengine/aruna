//! Secrets that the processes of a Nextflow workflow name, in the real coordinator program.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_workflow_contract::message::{RunFinishedPayload, RunStartPayload};
use aruna_workflow_contract::preflight::WorkflowLanguage;
use aruna_workflow_contract::{CoordinatorMode, HostToCoordinator, PreflightKind};

use crate::host::{FakeHost, MockNode, TaskMode, drive_run};
use crate::lifecycle::{finished_run, input_node, log_pages, lowered_start, snakemake_start};
use crate::workflows::{COMPOSED_NEXTFLOW, SHOUT_PROCESS, source};

/// Two processes, of which only one asks for the secret.
const PROCESSES: &str = r#"process USE {
    container 'debian:stable-slim'
    secret 'TOKEN'

    output:
    path 'done.txt'

    script:
    '''
    test -n "$TOKEN" && touch done.txt
    '''
}

process OTHER {
    container 'debian:stable-slim'

    input:
    path done

    output:
    path 'other.txt'

    script:
    "cp $done other.txt"
}

workflow {
    OTHER(USE())
}
"#;

fn start(files: &[(&str, &str)], secrets: &[&str]) -> RunStartPayload {
    let mut start = snakemake_start();
    start.source = source(files);
    start.entrypoint = "main.nf".into();
    start.language = Some(WorkflowLanguage::Nextflow);
    start.secret_names = secrets.iter().map(|name| (*name).to_owned()).collect();
    start
}

async fn run(start: RunStartPayload) -> (MockNode, RunFinishedPayload) {
    let mut node = MockNode::new(TaskMode::Succeed);
    let (mut host, _) = FakeHost::program(CoordinatorMode::Run, "run-secret").await;
    host.send(&HostToCoordinator::RunStart(start)).await;
    let finished = drive_run(&mut host, &mut node, None).await;
    host.shutdown().await.expect("a clean end");
    (node, finished)
}

// Only the process that names a secret gets it, by its name. The node alone puts the value in, and
// the text that stands for it here shows in no task, key, log, event or summary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn names_process_secret() {
    let mut keys = Vec::new();
    for _ in 0..2 {
        // The secret comes before a variable of the same name in the config.
        let config = ("nextflow.config", "env { TOKEN = 'from-config' }\n");
        let files = [("main.nf", PROCESSES), config];
        let (node, finished) = run(start(&files, &["TOKEN", "UNUSED"])).await;
        assert!(finished.success, "{:?}", finished.error);
        let task = |step: &str| {
            (node.tasks.iter())
                .find(|task| task.step_id == step)
                .unwrap_or_else(|| panic!("a task of {step}"))
        };
        let [secret] = &task("USE").secret_placeholders[..] else {
            panic!("{:?}", task("USE").secret_placeholders);
        };
        assert_eq!((secret.name.as_str(), &secret.env_name), ("TOKEN", &None));
        assert!(task("OTHER").secret_placeholders.is_empty());
        let mut shown = format!("{:?}{:?}{:?}", node.log, node.events, finished);
        for task in &node.tasks {
            let mut task = task.clone();
            task.secret_placeholders.clear();
            shown.push_str(&String::from_utf8_lossy(&task.command_wrapper_bytes));
            task.command_wrapper_bytes.clear();
            shown.push_str(&format!("{task:?}"));
        }
        assert!(!shown.contains("__ARUNA_SECRET_"), "{shown}");
        assert!(!shown.contains("/run/uwe/secrets"), "{shown}");
        for left in ["UWE_SECRET", "from-config"] {
            assert!(!task("USE").spec_json.to_string().contains(left), "{left}");
        }
        assert!(task("OTHER").spec_json.to_string().contains("from-config"));
        keys.push(task("USE").task_key_seed.clone());
    }
    assert_eq!(keys[0], keys[1], "a further run finds the task again");
    assert!(keys[0].contains("secret:TOKEN"), "{}", keys[0]);
}

// The crate, the report and the explanations of a run name the secret but hold nothing that stands
// for its value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hides_reported_secrets() {
    let files = [("main.nf", PROCESSES)];
    let (node, finished) = run(start(&files, &["TOKEN"])).await;
    assert!(finished.success, "{:?}", finished.error);
    let (run_id, log_pages) = ("run-secret".to_owned(), log_pages(&node));
    let (mut host, _) = FakeHost::program(CoordinatorMode::Report, "run-secret").await;
    let asked = [
        PreflightKind::BuildRunCrate {
            run_id: run_id.clone(),
            log_pages: log_pages.clone(),
            base_uri: "https://w3id.org/aruna/data/".into(),
            source: source(&files),
            entrypoint: "main.nf".into(),
        },
        PreflightKind::ComputeWhy {
            run_id: run_id.clone(),
            task_id: 1,
            log_pages: log_pages.clone(),
        },
        PreflightKind::BuildReport { run_id, log_pages },
    ];
    for kind in asked {
        let made = host.preflight(kind).await.expect("an answer");
        let shown = serde_json::to_string(&made).expect("JSON");
        assert!(shown.contains("USE"), "{shown}");
        for hidden in ["__ARUNA_SECRET_", "/run/uwe/secrets"] {
            assert!(!shown.contains(hidden), "{hidden}: {shown}");
        }
    }
    host.shutdown().await.expect("a clean end");
}

// A run that was not given the secret ends before the task starts, and says what is missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_missing_secret() {
    for given in [&[][..], &["OTHER"]] {
        let (node, finished) = run(start(&[("main.nf", PROCESSES)], given)).await;
        assert!(node.tasks.is_empty(), "{:?}", node.tasks);
        let error = finished.error.expect("the run fails");
        assert!(error.contains("asks for the secret TOKEN"), "{error}");
    }
}

// The config cannot hand a secret to every task: the run ends with the way to name it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_config_secret() {
    let config = ("nextflow.config", "env { TOKEN = secrets.TOKEN }\n");
    let (node, finished) = run(start(&[("main.nf", PROCESSES), config], &["TOKEN"])).await;
    assert!(node.tasks.is_empty(), "{:?}", node.tasks);
    let error = finished.error.expect("the run fails");
    assert!(error.contains("process `secret` directive"), "{error}");
    assert!(!error.contains("__ARUNA_SECRET_"), "{error}");
}

// A process that is the tool of a composed step gets the secrets it names, each once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn names_composed_secrets() {
    let named = "SHOUT {\n    secret 'TOKEN'\n    secret 'KEY'\n    secret 'TOKEN'\n";
    let process = SHOUT_PROCESS.replacen("SHOUT {\n", named, 1);
    let files = [("tools/shout.nf", process.as_str())];
    let mut start = lowered_start(COMPOSED_NEXTFLOW, &files).await;
    start.secret_names = ["KEY", "TOKEN", "UNUSED"].map(String::from).to_vec();
    let node = finished_run("run-composed-secret", start, input_node()).await;
    let [task] = &node.tasks[..] else {
        panic!("one task: {:?}", node.tasks);
    };
    let mut names: Vec<_> = (task.secret_placeholders.iter())
        .map(|secret| secret.name.as_str())
        .collect();
    names.sort_unstable();
    assert_eq!(names, ["KEY", "TOKEN"]);
}
