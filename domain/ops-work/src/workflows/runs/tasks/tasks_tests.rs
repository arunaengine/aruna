//! Tests where a workflow task runs and where its outputs stay: the child spec's GPUs, site and
//! node labels and run area, the placement the task records, and outputs on another node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::job_request::LABEL_TAG_PREFIX;
use aruna_core::structs::execution::job::family::{
    ExecutionRole, OutputSet, PhysicalExecutionState, ProjectedExecution,
};
use aruna_core::structs::execution::job::input::{
    InputMode, InputSelection, OutputDestination, WORKFLOW_CONTROL_TAG,
};
use aruna_core::structs::execution::job::local::OutputObject;
use aruna_core::structs::execution::workflow_run::named_task;
use aruna_core::structs::storage::node_info::{LOCATION_LABEL_KEY, NODE_LABEL_KEY};
use aruna_workflow_contract::settings::StepPlacement;
use aruna_workflow_contract::{ArunaStepSettings, HostToCoordinator};
use ulid::Ulid;

use super::super::change_task;
use super::super::data::address_on;
use super::super::tests::{child, ingress, runs, sample_run, start_task};
use super::*;
use crate::jobs::workflow::outputs::CONTROL_LIMIT;
use crate::tests::records::{Family, captured_input, node};

fn label(key: &str) -> String {
    format!("{LABEL_TAG_PREFIX}{key}")
}

/// A projection whose canonical execution ran on `executor` and wrote `outputs`.
fn projection(fixture: &Family, executor: NodeId, outputs: Vec<OutputObject>) -> JobProjection {
    let family = fixture.family();
    let execution_id = Ulid::from_bytes([6; 16]);
    JobProjection {
        submission_id: family.submission_id,
        request_digest: family.request_digest,
        canonical_job_id: fixture.spec().job_id,
        aliases: Vec::new(),
        state: LogicalJobState::Succeeded,
        canonical_execution_id: Some(execution_id),
        executions: vec![ProjectedExecution {
            execution_id,
            executor_node_id: executor,
            state: PhysicalExecutionState::Succeeded,
            role: ExecutionRole::Canonical,
            started_at_ms: Some(1),
            observed_at_ms: Some(2),
            result: None,
        }],
        outputs: OutputSet::canonical(outputs).expect("ordered outputs"),
        cancel_requested: false,
        expiry_reason: None,
    }
}

/// The sample run, started with a credential that may write only below its output prefix.
fn restricted_run() -> WorkflowRunRecord {
    use aruna_core::structs::identity::auth::PathRestriction;

    let mut run = sample_run();
    run.path_restrictions = Some(vec![PathRestriction {
        pattern: "/realm/g/group/data/node/results/hello/**".into(),
        permission: Permission::WRITE,
    }]);
    run
}

/// The work file `out.txt` a child wrote on `node_id` at `bucket` and `key`.
fn work_output(node_id: NodeId, bucket: &str, key: &str) -> OutputObject {
    OutputObject {
        node_id,
        bucket: bucket.to_owned(),
        key: key.to_owned(),
        version_id: Ulid::from_bytes([9; 16]),
        execution_id: Ulid::from_bytes([6; 16]),
        container_path: "/uwe/work/out.txt".into(),
        size: 12,
        digest: None,
    }
}

// The child asks for the task's GPUs, pins its site and node as required labels, reads an input
// on another node there, and keeps its work folder in the run area of the node that runs it.
#[test]
fn maps_task_placement() {
    let mut run = sample_run();
    run.placement_site = Some("eu-west".into());
    let holder = node(7);
    let mut request = start_task();
    request.resources.gpus = 2;
    let version = Ulid::from_bytes([8; 16]);
    request.direct_inputs[0].address = address_on("reads", "a.txt", Some(version), holder);
    request.step_settings = Some(ArunaStepSettings {
        placement: StepPlacement {
            node: Some(holder.to_string()),
            site: None,
        },
        ..ArunaStepSettings::default()
    });

    let spec = task_spec(&run, &request, "key").unwrap();
    assert_eq!(spec.resources.gpus, Some(2));
    assert_eq!(spec.tags[&label(LOCATION_LABEL_KEY)], "eu-west");
    assert_eq!(spec.tags[&label(NODE_LABEL_KEY)], holder.to_string());
    let required = aruna_core::job_request::required_labels(&spec).unwrap();
    assert_eq!(required.len(), 2);
    assert_eq!(spec.inputs[1].source_node_id, Some(holder));
    let [control, work] = spec.file_outputs.as_slice() else {
        panic!("a control and a work folder: {:?}", spec.file_outputs);
    };
    assert!(
        matches!(&control.destination, OutputDestination::S3 { bucket, .. } if bucket == "results")
    );
    let prefix = format!("{}/tasks/run-7-1/work", run.run_id);
    assert_eq!(work.destination, OutputDestination::RunArea { prefix });
    assert_eq!(work.destination_node_id, None);
    // The child reads here which files of the work folder are the step's results.
    assert_eq!(spec.tags[WORKFLOW_CONTROL_TAG], "/uwe/control");

    // The task's own site wins over the run's; no site leaves the task free.
    request.site = Some("eu-central".into());
    let spec = task_spec(&run, &request, "key").unwrap();
    assert_eq!(spec.tags[&label(LOCATION_LABEL_KEY)], "eu-central");
    let spec = task_spec(&sample_run(), &start_task(), "key").unwrap();
    assert!(
        aruna_core::job_request::required_labels(&spec)
            .unwrap()
            .is_empty()
    );
    assert_eq!(spec.resources.gpus, None);
}

// A child that ran where all its inputs were runs compute to data; one that staged an input
// from another node runs data to compute and counts the staged bytes.
#[test]
fn records_child_placement() {
    let fixture = Family::new([1; 32]);
    let (executor, holder) = (node(2), node(3));
    let mut spec = fixture.spec();
    let input = |key: &str| InputSelection {
        source: InputSource::S3 {
            bucket: "data".into(),
            key: key.into(),
            version_id: None,
        },
        source_node_id: None,
        dest_key: key.into(),
        mode: InputMode::Snapshot,
        container_path: Some(format!("/{key}")),
        name: None,
        description: None,
    };
    spec.captured_inputs = vec![captured_input(&input("local"), executor)];
    let ran = projection(&fixture, executor, Vec::new());
    let local = Placed::of(&ran, &spec).unwrap();
    assert_eq!(
        (local.node_id, local.mode, local.staged_bytes),
        (executor, "compute_to_data", 0)
    );

    let mut staged = captured_input(&input("remote"), holder);
    staged.bytes = 4_096;
    spec.captured_inputs.push(staged);
    let moved = Placed::of(&ran, &spec).unwrap();
    assert_eq!((moved.mode, moved.staged_bytes), ("data_to_compute", 4_096));

    let mut task = RunTaskOperation::new(sample_run(), ingress(), Box::new(start_task()));
    task.placed = Some(moved);
    let record = task.record(RunState::Running);
    assert_eq!(record.node_id, Some(executor));
    assert_eq!(record.mode.as_deref(), Some("data_to_compute"));
    assert_eq!(record.staged_bytes, Some(4_096));
}

// An output a task wrote on another node keeps its node and exact version, so its address
// reads it there and a later task stages it from there.
#[test]
fn reads_remote_outputs() {
    let fixture = Family::new([1; 32]);
    let run = sample_run();
    let executor = node(4);
    let bucket = run_area_bucket(run.group_id, executor);
    let key = format!("{}/tasks/run-7-1/work/out.txt", run.run_id);
    let version = Ulid::from_bytes([9; 16]);
    let written = OutputObject {
        node_id: executor,
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: version,
        execution_id: Ulid::from_bytes([6; 16]),
        container_path: "/uwe/work/out.txt".into(),
        size: 12,
        digest: Some("ab".into()),
    };
    let ran = projection(&fixture, executor, vec![written]);
    let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
    task.placed = Placed::of(&ran, &fixture.spec());

    let file = task.output_file(&ChildSummary::from_projection(&ran), "out.txt");
    assert_eq!(file.node_id, Some(executor));
    assert_eq!(file.version_id, Some(version.to_string()));
    assert_eq!(
        (file.bucket.as_deref(), file.size),
        (Some(bucket.as_str()), Some(12))
    );
    let address = file_address(run.node_id, &file).unwrap();
    let target = resolve(&run, &address).unwrap();
    assert_eq!(target.remote(run.node_id), Some(executor));
    assert_eq!((target.key, target.version), (key, Some(version)));
    // A file of this node keeps the plain address.
    let mut here = file.clone();
    here.node_id = Some(run.node_id);
    assert!(!file_address(run.node_id, &here).unwrap().contains("node="));

    // A remote directory output expands into exact-version child addresses, including `.` for
    // the work root, POSIX filenames containing `\`, `//abs` paths, and size-bounded paging.
    let dir_child_key = format!("{}/tasks/run-7-1/work/outdir/sub/a\\b.csv", run.run_id);
    let dir_child_ver = Ulid::from_bytes([11; 16]);
    let root_file_key = format!("{}/tasks/run-7-1/work/root.txt", run.run_id);
    let root_file_ver = Ulid::from_bytes([12; 16]);
    let dir_child = OutputObject {
        node_id: executor,
        bucket: bucket.clone(),
        key: dir_child_key.clone(),
        version_id: dir_child_ver,
        execution_id: Ulid::from_bytes([6; 16]),
        container_path: "/uwe/work/outdir/sub/a\\b.csv".into(),
        size: 7,
        digest: None,
    };
    let root_file = OutputObject {
        node_id: executor,
        bucket: bucket.clone(),
        key: root_file_key.clone(),
        version_id: root_file_ver,
        execution_id: Ulid::from_bytes([6; 16]),
        container_path: "/uwe/work/root.txt".into(),
        size: 5,
        digest: None,
    };
    let dir_ran = projection(&fixture, executor, vec![dir_child, root_file]);
    let mut dir_task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
    dir_task.placed = Placed::of(&dir_ran, &fixture.spec());
    let summary = ChildSummary::from_projection(&dir_ran);
    let mut control_files = BTreeMap::new();
    control_files.insert("exit".into(), b"0\n".to_vec());
    control_files.insert(
        "manifest".into(),
        b"directory .\ndirectory ./outdir/\nfile //tmp/result\nfile /tmp/result\nfile a\\b "
            .to_vec(),
    );
    let _ = dir_task.collected(summary, control_files).unwrap();
    let TaskStep::Pin(ref parts) = dir_task.step else {
        panic!("expected pinned task answer");
    };
    let (_, finished) = parts.as_ref();
    assert_eq!(finished.outputs.len(), 4);
    let dot_out = &finished.outputs[0];
    assert!(dot_out.directory && dot_out.address.is_empty() && dot_out.files_token.is_none());
    assert_eq!(dot_out.path, ".");
    assert_eq!(dot_out.files.len(), 2);
    assert_eq!(dot_out.files[0].path, "outdir/sub/a\\b.csv");
    assert_eq!(dot_out.files[1].path, "root.txt");
    let sub_out = &finished.outputs[1];
    assert!(sub_out.directory && sub_out.address.is_empty() && sub_out.files_token.is_none());
    assert_eq!(sub_out.path, "outdir");
    assert_eq!(sub_out.files.len(), 1);
    assert_eq!(sub_out.files[0].path, "sub/a\\b.csv");
    assert_eq!(
        sub_out.files[0].address,
        address_on(&bucket, &dir_child_key, Some(dir_child_ver), executor)
    );
    let abs_out = &finished.outputs[2];
    assert!(!abs_out.directory);
    assert_eq!(abs_out.path, "/tmp/result");
    assert!(abs_out.address.ends_with("control/root/tmp/result"));
    let space_out = &finished.outputs[3];
    assert!(!space_out.directory);
    assert_eq!(space_out.path, "a\\b ");
    let space_target = resolve(&run, &space_out.address).unwrap();
    assert!(space_target.key.ends_with("/work/a\\b "));

    // Paging bounds the full `RpcResponse` size strictly and rejects entries that cannot fit alone.
    let summary = ChildSummary::from_projection(&dir_ran);
    let manifest = vec![(".".to_owned(), true), ("outdir".to_owned(), true)];
    let run_files: Vec<RunFile> = manifest
        .iter()
        .map(|(path, _)| dir_task.output_file(&summary, path))
        .collect();
    let one_reply = HostToCoordinator::RpcResponse {
        call_id: u64::MAX,
        result: HostRpcResult::TaskDirectoryPage {
            files: vec![dot_out.files[0].clone()],
            next_page: Some(u32::MAX),
        },
    };
    let tight_budget = serde_json::to_vec(&one_reply).unwrap().len();
    assert!(
        matches!(
            dir_task.build_outputs(&summary, &manifest, &run_files, (0, tight_budget - 1)),
            Err(CatalogError::Invalid(_))
        ),
        "an entry larger than the reply budget must be rejected"
    );
    let (paged_outputs, writes) = dir_task
        .build_outputs(&summary, &manifest, &run_files, (0, tight_budget))
        .unwrap();
    assert!(paged_outputs[0].files.is_empty());
    let token = paged_outputs[0].files_token.clone().expect("paged token");
    assert_eq!(writes.len(), 3, "2 pages for `.` plus 1 page for `outdir`");
    for (page_num, expected_path, expected_next) in [
        (0u32, "outdir/sub/a\\b.csv", Some(1u32)),
        (1u32, "root.txt", None),
    ] {
        let mut reader = DirPageOperation::new(run.run_id, token.clone(), page_num);
        let Next::Call(IoCall::Read(keys)) = reader.first().unwrap() else {
            panic!("expected read call for page {page_num}");
        };
        let row = writes
            .iter()
            .find(|(_, k, _)| *k == keys[0].1)
            .expect("page row")
            .2
            .clone();
        let Next::Done(reply) = reader.next(IoResult::Values(vec![Some(row)])).unwrap() else {
            panic!("expected directory page {page_num}");
        };
        let encoded = serde_json::to_vec(&HostToCoordinator::RpcResponse {
            call_id: u64::MAX,
            result: reply.clone(),
        })
        .unwrap();
        assert!(
            encoded.len() <= tight_budget,
            "encoded page {} ({}) exceeds budget {tight_budget}",
            page_num,
            encoded.len()
        );
        let HostRpcResult::TaskDirectoryPage { files, next_page } = reply else {
            panic!("expected TaskDirectoryPage");
        };
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, expected_path);
        assert_eq!(next_page, expected_next);
    }
}

// A child job that failed before its script wrote an exit code ends the task with the job's own
// error; the exit code 0 of the wrapper never turns it into a success without outputs.
#[test]
fn reports_failed_child() {
    use aruna_core::structs::execution::job::family::{PhysicalExecutionResult, ResultMessage};

    let fixture = Family::new([1; 32]);
    let executor = node(2);
    let mut ran = projection(&fixture, executor, Vec::new());
    ran.state = LogicalJobState::Failed;
    ran.executions[0].state = PhysicalExecutionState::Failed;
    ran.executions[0].result = Some(PhysicalExecutionResult {
        exit_code: Some(0),
        output_digest: None,
        message: Some(ResultMessage::new("input staging failed".into()).unwrap()),
        stdout: None,
        stderr: None,
    });
    let summary = ChildSummary::from_projection(&ran);
    assert!(summary.failed);
    assert_eq!(summary.error.as_deref(), Some("input staging failed"));

    for files in [
        BTreeMap::new(),
        BTreeMap::from([("exit".to_owned(), b"0\n".to_vec())]),
    ] {
        let mut task = RunTaskOperation::new(sample_run(), ingress(), Box::new(start_task()));
        let summary = ChildSummary::from_projection(&ran);
        let _ = task.collected(summary, files).unwrap();
        let TaskStep::Finished(ref finished) = task.step else {
            panic!("expected a finished task, got {:?}", task.step);
        };
        assert_eq!(finished.error.as_deref(), Some("input staging failed"));
        assert!(!finished.retryable);
        assert_eq!(finished.exit_code, None);
        assert!(finished.outputs.is_empty());
    }

    // The script's own non-zero exit code still counts as the task's result.
    let mut task = RunTaskOperation::new(sample_run(), ingress(), Box::new(start_task()));
    let files = BTreeMap::from([("exit".to_owned(), b"3\n".to_vec())]);
    let change = task.collected(summary, files).unwrap();
    // The task's record says why its child failed, such as a work folder with too many files.
    assert!(format!("{change:?}").contains("input staging failed"));
    let TaskStep::Finished(ref finished) = task.step else {
        panic!("expected a finished task, got {:?}", task.step);
    };
    assert_eq!(
        (finished.exit_code, finished.error.as_deref()),
        (Some(3), None)
    );
}

// A tool that lost a process for lack of memory may have left a part of its result, so no code of
// it is accepted and the task fails with the code of a kill.
#[test]
fn killed_tool_fails() {
    let ran = projection(&Family::new([1; 32]), node(2), Vec::new());
    for (kills, codes) in [(0, (Some(0), Some(1))), (2, (Some(137), None))] {
        let usage = format!("memory_peak 2048\noom_kills {kills}\nexit_code 1\n");
        let files = [("exit", "0\n"), ("usage", usage.as_str())];
        let files = files.map(|(name, text)| (name.to_owned(), text.as_bytes().to_vec()));
        let mut task = RunTaskOperation::new(sample_run(), ingress(), Box::new(start_task()));
        let _ = task
            .collected(ChildSummary::from_projection(&ran), files.into())
            .expect("an answer");
        let TaskStep::Finished(ref finished) = task.step else {
            panic!("expected a finished task, got {:?}", task.step);
        };
        assert_eq!((finished.exit_code, finished.accepted_code), codes);
        assert_eq!(finished.usage, None);
    }
}

// Even when the tool itself exits 0, a cgroup OOM kill fails the task so half results are refused.
#[test]
fn oom_exits_zero() {
    let ran = projection(&Family::new([1; 32]), node(2), Vec::new());
    let files = BTreeMap::from([
        ("exit".to_owned(), b"0\n".to_vec()),
        (
            "usage".to_owned(),
            b"memory_peak 2048\noom_kills 1\n".to_vec(),
        ),
    ]);
    let mut task = RunTaskOperation::new(sample_run(), ingress(), Box::new(start_task()));
    let _ = task
        .collected(ChildSummary::from_projection(&ran), files)
        .expect("an answer");
    let TaskStep::Finished(ref finished) = task.step else {
        panic!("expected a finished task, got {:?}", task.step);
    };
    assert_eq!(finished.exit_code, Some(137));
}

/// Stores a control file of the sample task as its child job would.
async fn store_control(
    context: &aruna_runner::driver::DriverContext,
    run: &WorkflowRunRecord,
    (name, text): (&str, &str),
) {
    let (bucket, folder) = attempt_folder(run, "run-7-1").expect("an output bucket");
    let target = Target {
        bucket,
        key: format!("{folder}control/{name}"),
        version: None,
        owned: true,
        node: None,
    };
    let write = WriteObjectOperation::new(
        (run.clone(), run.node_id),
        NodeRouting::default(),
        target,
        WriteBody::Bytes(text.into()),
    );
    let answer = aruna_runner::driver::drive(write, context).await;
    assert!(
        matches!(answer, Ok(HostRpcResult::UploadAck { .. })),
        "{answer:?}"
    );
}

// The code of an accepted end reaches the coordinator from the stored control files, without the
// other numbers beside it, and the result is not kept, as a reuse would answer with 0.
#[tokio::test]
async fn passes_accepted_code() {
    use aruna_runner::driver::drive;

    let runs = runs().await;
    let dir = tempfile::tempdir().expect("a folder");
    let context = aruna_runner::testing::with_blob(&runs.fixture.context, dir.path()).await;
    let run = runs.started().await;
    let usage = "vmem 4096\nmemory_peak 2048\nexit_code 1\n";
    for file in [
        ("exit", "0\n"),
        ("manifest", "file out.txt\n"),
        ("usage", usage),
    ] {
        store_control(&context, &run, file).await;
    }
    let (bucket, folder) = attempt_folder(&run, "run-7-1").expect("an output bucket");
    let read = ControlFilesOperation::new(&run, bucket, format!("{folder}control/"));
    let files = drive(read, &context).await.expect("the control files");

    let ran = projection(&Family::new([1; 32]), run.node_id, Vec::new());
    let mut task = RunTaskOperation::new(run, ingress(), Box::new(start_task()));
    let _ = task
        .collected(ChildSummary::from_projection(&ran), files)
        .expect("an answer");
    let TaskStep::Finished(ref finished) = task.step else {
        panic!("expected a result that is not kept, got {:?}", task.step);
    };
    assert_eq!(
        (finished.exit_code, finished.accepted_code),
        (Some(0), Some(1))
    );
    assert_eq!((finished.outputs.len(), finished.usage), (1, None));
}

// A file that is not there says that the wrapper wrote none: one that cannot be read fails the
// read where it tells how the task ended or what it made, so that no wrong result is kept.
#[tokio::test]
async fn unread_control_fails() {
    use aruna_runner::driver::drive;

    let runs = runs().await;
    let run = runs.started().await;
    let (bucket, folder) = attempt_folder(&run, "run-7-1").expect("an output bucket");
    let folder = format!("{folder}control/");
    for name in ["exit", "manifest", "usage"] {
        let dir = tempfile::tempdir().expect("a folder");
        let context = aruna_runner::testing::with_blob(&runs.fixture.context, dir.path()).await;
        let read = || ControlFilesOperation::new(&run, bucket.clone(), folder.clone());
        store_control(&context, &run, (name, "1\n")).await;
        let there = drive(read(), &context).await.expect("the control files");
        assert!(there.contains_key(name), "{name}");
        std::fs::remove_dir_all(dir.path()).expect("removes the stored bytes");
        let unread = drive(read(), &context).await;
        assert!(unread.is_err(), "{name}: {unread:?}");
    }
}

// A control file that the child stored and that is gone now leaves open what the task made.
#[test]
fn lost_control_retries() {
    for name in ["exit", "manifest", "usage"] {
        let mut stored = work_output(node(2), "results", "control/file");
        stored.container_path = format!("/uwe/control/{name}");
        let ran = projection(&Family::new([1; 32]), node(2), vec![stored]);
        let texts = ["exit", "manifest", "usage"].map(|file| (file.to_owned(), b"0\n".to_vec()));
        let mut files = BTreeMap::from(texts);
        for there in [true, false] {
            if !there {
                files.remove(name);
            }
            let mut task = RunTaskOperation::new(sample_run(), ingress(), Box::new(start_task()));
            let summary = ChildSummary::from_projection(&ran);
            let _ = task.collected(summary, files.clone()).unwrap();
            let again = matches!(&task.step, TaskStep::Finished(end) if end.retryable);
            assert_eq!(again, !there, "{name}: {:?}", task.step);
        }
    }
}

// A storage that does not answer for a while costs no work: the task asks for the files of its
// ended job again, each time after a longer pause. A file that is lost for good still fails it.
#[test]
fn waits_for_files() {
    use aruna_core::bucket_read::GetBucketError;
    use aruna_core::errors::StorageError;
    use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectResult};

    let run = sample_run();
    for (error, passing) in [
        (GetObjectError::GetObjectFailed, true),
        (GetObjectError::StorageError(StorageError::Timeout), true),
        (GetObjectError::FileChanged, false),
    ] {
        let mut read = ControlFilesOperation::new(&run, "results".into(), "control/".into());
        read.first().unwrap();
        let bucket = BucketInfo {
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
        read.next(child(Ok::<_, GetBucketError>(bucket))).unwrap();
        let name = format!("{error:?}");
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
        let failed = read.next(child(Err::<GetObjectResult, _>(error)));
        let failed = failed.expect_err("the exit file is not read");
        let ran = projection(&Family::new([1; 32]), node(2), Vec::new());
        for seconds in [4, 8, 16, 32, 60, 60] {
            let summary = ChildSummary::from_projection(&ran);
            let job_id = summary.job_id;
            task.step = TaskStep::Control(Box::new(summary));
            let failed = CatalogError::clone(&failed);
            let next = task.next(child(Err::<BTreeMap<String, Vec<u8>>, _>(failed)));
            if !passing {
                assert!(next.is_err(), "{name}: {next:?}");
                break;
            }
            let pause = IoCall::Delay(Duration::from_secs(seconds));
            assert_eq!(next, Ok(Next::Call(pause)), "{name}");
            task.next(IoResult::Woke).expect("asks for the job again");
            assert_eq!(task.step, TaskStep::Poll(job_id), "{name}");
        }
        // A failed job has no result, so its task ends at once.
        let mut summary = ChildSummary::from_projection(&ran);
        summary.failed = true;
        task.step = TaskStep::Control(Box::new(summary));
        let away = CatalogError::Unavailable("away".into());
        let next = task.next(child(Err::<BTreeMap<String, Vec<u8>>, _>(away)));
        assert!(
            !matches!(next, Ok(Next::Call(IoCall::Delay(_)))),
            "{next:?}"
        );
        assert!(!matches!(task.step, TaskStep::Wait(_)), "{:?}", task.step);
    }
}

// A task with secrets gives back its usage file, and nothing fails where the wrapper wrote none:
// only a pattern may match no file. The output streams stay out.
#[test]
fn secrets_keep_usage() {
    use aruna_core::compute::{OutputMatcher, has_wildcard};
    use aruna_core::secrets::SecretName;
    use aruna_core::structs::execution::workflow_run::{
        WorkflowSecretBinding, WorkflowSecretScope,
    };
    use aruna_workflow_contract::host::SecretPlaceholder;

    let mut run = sample_run();
    let binding = WorkflowSecretBinding {
        scope: WorkflowSecretScope::User,
        name: SecretName::try_from("tok".to_owned()).expect("a name"),
        field: None,
    };
    run.secrets.insert("TOKEN".into(), binding);
    let mut request = start_task();
    request.secret_placeholders.push(SecretPlaceholder {
        name: "TOKEN".into(),
        placeholder: "@@TOKEN@@".into(),
        env_name: None,
    });
    let spec = task_spec(&run, &request, "key").expect("a child spec");
    let taking = |name: &str| -> Vec<&str> {
        (spec.file_outputs.iter())
            .map(|output| output.container_path.as_str())
            .filter(|path| {
                let matcher = OutputMatcher::new([*path]).expect("a pattern");
                matcher.is_match(&format!("/uwe/control/{name}"))
            })
            .collect()
    };
    let usage = taking("usage");
    assert!(usage.len() == 1 && has_wildcard(usage[0]), "{usage:?}");
    // Kubernetes lists a pattern only when a declared one matches its text.
    let itself = OutputMatcher::new(usage.iter().copied()).expect("a pattern");
    assert!(itself.is_match(usage[0]), "{usage:?}");
    for name in ["stdout", "stderr"] {
        assert!(taking(name).is_empty(), "{name}");
    }
    let (_, folder) = attempt_folder(&run, &request.name).expect("an output bucket");
    let output = (spec.file_outputs.iter())
        .find(|output| output.container_path == usage[0])
        .expect("the usage output");
    assert_eq!(output.path_prefix.as_deref(), Some("/uwe/control"));
    let key = format!("{folder}control");
    let stored = matches!(&output.destination, OutputDestination::S3 { key: to, .. } if *to == key);
    assert!(stored, "{:?}", output.destination);
}

// A staged file on another node is copied here before the child is submitted. A fault of the copy
// lets the coordinator try again, a refusal ends the attempt for good.
#[test]
fn gathers_away_files() {
    use aruna_workflow_contract::host::UploadReceipt;

    let run = sample_run();
    let version = Ulid::from_bytes([8; 16]);
    let mut request = start_task();
    let away = address_on("runs-area", "out.bam", Some(version), node(9));
    request.staged_files[0].address = Some(away);
    let copying = || {
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(request.clone()));
        task.step = TaskStep::Queued;
        let turn = task.next(IoResult::Woke);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))), "{turn:?}");
        assert_eq!(task.step, TaskStep::Gather(0));
        task
    };
    let answer = |answer: HostRpcResult| child(Ok::<_, CatalogError>(answer));

    let mut task = copying();
    let here = "aruna://results/hello/out.bam".to_owned();
    let receipt = UploadReceipt {
        address: here.clone(),
        size: 4,
        version: None,
        sha256: None,
    };
    let receipt = Some(receipt);
    let _ = task
        .next(answer(HostRpcResult::UploadAck { seq: 0, receipt }))
        .expect("the child is prepared");
    assert_eq!(task.request.staged_files[0].address, Some(here));
    assert!(!matches!(task.step, TaskStep::Gather(_)), "{:?}", task.step);

    let denied = ContractError::Denied {
        message: "no".into(),
    };
    for (error, retryable) in [(denied, false), (ContractError::internal("down"), true)] {
        let mut task = copying();
        let _ = task
            .next(answer(HostRpcResult::Failed(error)))
            .expect("an answer");
        let TaskStep::Finished(ref finished) = task.step else {
            panic!("expected a refused task, got {:?}", task.step);
        };
        assert_eq!(finished.retryable, retryable);
    }
}

// The run reads a list of results as long as the capture takes it, and of the logs only a tail.
#[test]
fn reads_long_list() {
    use aruna_core::bucket_read::GetBucketError;
    use aruna_core::effects::Effect;
    use aruna_core::jobs::{JobEffect, JobEvent};
    use aruna_core::stream::BackendStream;
    use aruna_core::structs::storage::multipart::MultipartChecksumType;
    use aruna_core::structs::storage::object_read::ObjectInfo;
    use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectResult};

    let found = || GetObjectResult {
        blob: BackendStream::empty(),
        location: None,
        metadata: Default::default(),
        info: ObjectInfo {
            size: 3,
            version_created_at: None,
            etag: None,
            checksum_type: MultipartChecksumType::FullObject,
            hashes: Default::default(),
            composite_hashes: Default::default(),
            part_count: None,
        },
        source_metadata: None,
        source_binding: None,
        last_refresh: None,
        version_id: None,
        resolved_version_id: None,
        resolved_range: None,
        source_policies: Vec::new(),
        served_source: None,
        reference_bound: true,
        holder_encrypted: false,
    };
    let run = sample_run();
    let mut read = ControlFilesOperation::new(&run, "results".into(), "control/".into());
    read.first().unwrap();
    let bucket = BucketInfo {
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
    let mut next = read.next(child(Ok::<_, GetBucketError>(bucket))).unwrap();
    let mut limits = Vec::new();
    while let Next::Call(_) = next {
        let collect = read.next(child(Ok::<_, GetObjectError>(found()))).unwrap();
        let Next::Call(IoCall::Effect(effect)) = collect else {
            panic!("a found control file is read: {collect:?}");
        };
        let Effect::Job(JobEffect::CollectUpTo { limit, .. }) = *effect else {
            panic!("a control file is read up to a limit: {effect:?}");
        };
        limits.push(limit);
        // A list above its limit is left out, and its size then fails the task.
        let read_bytes = (limit != CONTROL_LIMIT).then(Vec::new);
        let bytes = JobEvent::CollectedUpTo(Ok(read_bytes));
        next = read
            .next(IoResult::Event(Box::new(Event::Job(bytes))))
            .unwrap();
    }
    // The order is exit, start, end, manifest, usage, stdout and stderr.
    let mut expected = [TAIL_BYTES; 7];
    expected[3] = CONTROL_LIMIT;
    assert_eq!(limits, expected);
}

// An empty output has no last part to read. It is empty all the same, so the logs of the container
// never stand in for it.
#[test]
fn keeps_empty_output() {
    use aruna_core::bucket_read::GetBucketError;
    use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectResult};

    let run = sample_run();
    let mut read = ControlFilesOperation::new(&run, "results".into(), "control/".into());
    read.first().unwrap();
    let bucket = BucketInfo {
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
    let mut next = read.next(child(Ok::<_, GetBucketError>(bucket))).unwrap();
    // The two streams come last.
    for name in [
        "exit", "start", "end", "manifest", "usage", "stdout", "stderr",
    ] {
        let error = match name {
            "stdout" => GetObjectError::InvalidRange,
            _ => GetObjectError::NoSuchKey,
        };
        next = read.next(child(Err::<GetObjectResult, _>(error))).unwrap();
    }
    let empty = BTreeMap::from([("stdout".to_owned(), Vec::new())]);
    assert_eq!(next, Next::Done(empty));
}

// A list of results above the limit ends the task with an error, never as an empty success.
#[test]
fn refuses_long_list() {
    let fixture = Family::new([1; 32]);
    let executor = node(2);
    for (size, refused) in [(CONTROL_LIMIT, false), (CONTROL_LIMIT + 1, true)] {
        let mut list = work_output(executor, "results", "control/manifest");
        list.container_path = "/uwe/control/manifest".into();
        list.size = size;
        let ran = projection(&fixture, executor, vec![list]);
        let mut task = RunTaskOperation::new(sample_run(), ingress(), Box::new(start_task()));
        let files = BTreeMap::from([("exit".to_owned(), b"0\n".to_vec())]);
        let _ = task
            .collected(ChildSummary::from_projection(&ran), files)
            .unwrap();
        let error = match &task.step {
            TaskStep::Finished(finished) if !finished.retryable => finished.error.as_deref(),
            _ => None,
        };
        let named = error.is_some_and(|error| error.contains("list of the step's results"));
        assert_eq!(named, refused, "{size}: {:?}", task.step);
    }
}

// A step that ended with 0 but whose child failed, such as over too many files, still shows its
// logs; those of a step with secrets are never stored.
#[test]
fn failed_child_logs() {
    use aruna_workflow_contract::host::SecretPlaceholder;

    let fixture = Family::new([1; 32]);
    let mut ran = projection(&fixture, node(2), Vec::new());
    ran.state = LogicalJobState::Failed;
    let files = ["exit", "stdout", "stderr"].map(|name| (name.to_owned(), b"0".to_vec()));
    for secret in [false, true] {
        let mut request = start_task();
        if secret {
            request.secret_placeholders.push(SecretPlaceholder {
                name: "TOKEN".into(),
                placeholder: "__TOKEN__".into(),
                env_name: None,
            });
        }
        let run = sample_run();
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(request));
        let summary = ChildSummary::from_projection(&ran);
        let mut expected = task.record(RunState::Failed);
        expected.child_job_id = Some(summary.job_id);
        expected.error = Some("the child job failed".into());
        expected.finished_at_ms = Some(0);
        if !secret {
            expected.stdout_tail = b"0".to_vec();
            expected.stderr_tail = b"0".to_vec();
        }
        let change = task.collected(summary, BTreeMap::from(files.clone()));
        let stored = start_call(
            run.run_id,
            Some(run.attempts),
            vec![RunChange::Task(Box::new(expected))],
        );
        assert_eq!(change, Ok(Next::Call(stored)), "secret: {secret}");
    }
}

// What a step printed cannot be told when its file was stored but not read. A task whose text a
// later one may read is then tried again, and another one shows the log of its container.
#[test]
fn retries_unread_output() {
    use aruna_workflow_contract::host::ExpectedOutput;

    let fixture = Family::new([1; 32]);
    let executor = node(2);
    let mut printed = work_output(executor, "results", "control/stdout");
    printed.container_path = "/uwe/control/stdout".into();
    let ran = projection(&fixture, executor, vec![printed]);
    for asks in [true, false] {
        let mut start = start_task();
        if asks {
            let pattern = STDOUT_FILE.to_owned();
            start.expected_outputs.push(ExpectedOutput { pattern });
        }
        let mut task = RunTaskOperation::new(sample_run(), ingress(), Box::new(start));
        let files = BTreeMap::from([("exit".to_owned(), b"0\n".to_vec())]);
        let _ = task
            .collected(ChildSummary::from_projection(&ran), files)
            .unwrap();
        let again = matches!(&task.step, TaskStep::Finished(finished) if finished.retryable);
        assert_eq!(again, asks, "{:?}", task.step);
    }
}

// The code of a child that was killed reaches the engine, whatever its wrapper still wrote.
#[test]
fn killed_child_code() {
    let fixture = Family::new([1; 32]);
    let mut ran = projection(&fixture, node(2), Vec::new());
    ran.state = LogicalJobState::Failed;
    for exit in [None, Some("0"), Some("137")] {
        let mut task = RunTaskOperation::new(sample_run(), ingress(), Box::new(start_task()));
        let mut summary = ChildSummary::from_projection(&ran);
        summary.exit_code = Some(137);
        let files = exit.map(|code| ("exit".to_owned(), code.as_bytes().to_vec()));
        task.collected(summary, files.into_iter().collect())
            .unwrap();
        let code = match &task.step {
            TaskStep::Finished(finished) => finished.exit_code,
            _ => None,
        };
        assert_eq!(code, Some(137), "{exit:?}: {:?}", task.step);
    }
}

/// What a task does with a refused child submission.
#[derive(Debug, PartialEq)]
enum Outcome {
    Adopt,
    Wait,
    Retry,
    Final,
}

/// Hands one refused child submission to a task on the realm or the local path.
fn refused_step(local_only: bool, refusal: SubmitJobError) -> TaskStep {
    let mut run = sample_run();
    run.local_only = local_only;
    let mut task = RunTaskOperation::new(run, ingress(), Box::new(start_task()));
    task.step = TaskStep::Submit;
    let refused = if local_only {
        child(Err::<SubmitJobResult, _>(LocalExecutionError::Submit(
            refusal,
        )))
    } else {
        child(Err::<AcceptedSubmission, _>(refusal))
    };
    task.next(refused).expect("the refusal is handled");
    task.step
}

// On both paths a denied output write, an unknown bucket and a persistent id refusal fail for good
// with their own text, and an output check that could not run is tried again.
#[test]
fn names_output_refusals() {
    use crate::jobs::output_access::OutputAccessError;
    use aruna_ops_identity::auth::error::AuthorizeError;

    let path = "/realm/g/group/data/node/results";
    let unchecked = || {
        SubmitJobError::from(OutputAccessError::Check {
            path: path.into(),
            source: AuthorizeError::CheckFailed("unread".into()),
        })
    };
    for local_only in [false, true] {
        let denied = SubmitJobError::from(OutputAccessError::Denied {
            bucket: "results".into(),
            path: path.into(),
            source: AuthorizeError::PermissionDenied,
        });
        let missing = SubmitJobError::from(OutputAccessError::NotFound("results".into()));
        let cases = [
            (denied, "s3://results: output write denied"),
            (
                missing,
                "invalid workspace: s3://results: output bucket not found",
            ),
            (
                SubmitJobError::AuthorityDenied,
                "persistent id submission is not authorized",
            ),
        ];
        for (refusal, text) in cases {
            let TaskStep::Finished(finished) = refused_step(local_only, refusal) else {
                panic!("{text}: expected a finished task");
            };
            assert_eq!(finished.error.as_deref(), Some(text));
            assert!(!finished.retryable, "{text}, local {local_only}");
        }

        let TaskStep::Finished(finished) = refused_step(local_only, unchecked()) else {
            panic!("an unchecked write ends the attempt");
        };
        assert_eq!(finished.error, Some(unchecked().to_string()));
        assert!(finished.retryable, "an unchecked write is retried");
    }
}

// A restricted run checks each output its child writes as the creator, restrictions included,
// before it submits the child: a grant of exactly the output prefix ends the attempt for good, a
// grant of its descendants submits the child, and the local path hands the child the same writer.
#[tokio::test]
async fn checks_restricted_outputs() {
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::blob::object_permission_path;
    use aruna_runner::driver::drive;

    let runs = runs().await;
    let fixture = &runs.fixture;
    let (realm_id, group) = (fixture.alice.realm_id, fixture.group_a);
    let prefix = object_permission_path(realm_id, group, fixture.node, "results", "hello");
    let marker = crate::workflows::workflow_path(realm_id, group);
    let exact = vec![marker, prefix.clone()];
    let mut below = exact.clone();
    below.push(format!("{prefix}/**"));
    for (patterns, granted) in [(exact, false), (below, true)] {
        let mut auth = fixture.alice.clone();
        let restrictions = (patterns.into_iter())
            .map(|pattern| PathRestriction {
                pattern,
                permission: Permission::WRITE,
            })
            .collect();
        auth.path_restrictions = Some(restrictions);
        let request = runs.request(None, serde_json::json!({"message": "Hola"}));
        let admitted = runs.start(&auth, request).await.expect("admitted");
        for local_only in [false, true] {
            let mut run = admitted.record.clone();
            run.local_only = local_only;
            let mut start = start_task();
            start.direct_inputs.clear();
            start.staged_files.clear();
            let key = task_key_of(&start.task_key_seed);
            let spec = task_spec(&run, &start, &key).expect("child spec");
            let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start.clone()));
            let mut turn = task.submit();
            for (bucket, path) in output_paths(&spec).into_iter().rev() {
                assert!(path.ends_with("/**"), "{path}");
                let scope = (run.group_id, run.node_id);
                let access = || {
                    let writer = Some(OutputWriter::submitter(creator_auth(&run)));
                    OutputAccessOperation::new(writer, scope, &bucket).with_key(&path)
                };
                assert_eq!(turn, Ok(Next::Call(IoCall::child(access()))));
                let answer = drive(access(), &fixture.context).await;
                let denied = matches!(answer, Err(OutputAccessError::Denied { .. }));
                match granted {
                    true => assert!(answer.is_ok(), "{path}: {answer:?}"),
                    false => assert!(denied, "{path}: {answer:?}"),
                }
                turn = task.next(child(answer));
                if !granted {
                    break;
                }
            }
            if !granted {
                let TaskStep::Finished(finished) = &task.step else {
                    panic!("a refused output ends the attempt, local {local_only}");
                };
                let refusal = "s3://results: output write denied";
                assert_eq!(finished.error.as_deref(), Some(refusal));
                assert!(!finished.retryable);
                continue;
            }
            assert_eq!(task.step, TaskStep::Submit);
            if !local_only {
                assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))), "{turn:?}");
                continue;
            }
            let occurrence = task_number(&start);
            let config = LocalExecutionConfig {
                spec,
                owner: run.created_by,
                node_id: run.node_id,
                idempotency_key: Some(child_key(run.run_id, &key, occurrence, start.attempt)),
                workspace_mode: WorkspaceMode::None,
                retention_ms: RETENTION_MS,
            };
            let writer = OutputWriter::submitter(creator_auth(&run));
            let local = LocalRunOperation::new(config, None)
                .with_disabled(BTreeSet::new())
                .with_writer(Some(writer));
            assert_eq!(turn, Ok(Next::Call(IoCall::child(local))));
        }
    }
}

// A denied output write ends a restricted run's attempt for good; a write check that decided
// nothing, like an unread policy, lets the coordinator try the task again.
#[test]
fn classifies_write_refusals() {
    use aruna_core::structs::identity::auth::PathRestriction;
    use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};

    let mut run = sample_run();
    run.path_restrictions = Some(vec![PathRestriction {
        pattern: "/realm/g/group/data/node/results/hello/**".into(),
        permission: Permission::WRITE,
    }]);
    let path = "/realm/g/group/data/node/results/hello/**".to_string();
    let denied = OutputAccessError::Denied {
        bucket: "results".into(),
        path: path.clone(),
        source: AuthorizeError::PermissionDenied,
    };
    let unread = PolicyEnforcementError::Unavailable("unread".into());
    let undecided = OutputAccessError::Check {
        path,
        source: AuthorizeError::Policy(unread),
    };
    for (refusal, retryable) in [(denied, false), (undecided, true)] {
        let mut start = start_task();
        start.direct_inputs.clear();
        start.staged_files.clear();
        let spec = task_spec(&run, &start, &task_key_of(&start.task_key_seed)).expect("spec");
        let (bucket, key) = output_paths(&spec).pop().expect("an output");
        let writer = Some(OutputWriter::submitter(creator_auth(&run)));
        let scope = (run.group_id, run.node_id);
        let check = OutputAccessOperation::new(writer, scope, &bucket).with_key(&key);
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start));
        assert_eq!(task.submit(), Ok(Next::Call(IoCall::child(check))));
        let turn = task.next(child(Err::<BucketInfo, _>(refusal)));
        assert!(matches!(turn, Ok(Next::Call(_))), "{turn:?}");
        let TaskStep::Finished(finished) = &task.step else {
            panic!("a refused output ends the attempt: {:?}", task.step);
        };
        assert_eq!(finished.retryable, retryable, "{:?}", finished.error);
        if !retryable {
            let text = "s3://results: output write denied";
            assert_eq!(finished.error.as_deref(), Some(text));
        }
    }
}

// A restricted run keeps its work folder in its area of the output bucket, below the prefix its
// credential may write, and pins its child to the run's node; other runs keep their placement.
#[test]
fn pins_restricted_child() {
    let run = restricted_run();
    let (bucket, area) = area_of(&run).expect("an output bucket");
    let spec = task_spec(&run, &start_task(), "key").expect("child spec");
    let work = OutputDestination::S3 {
        bucket: bucket.clone(),
        key: format!("{area}tasks/run-7-1/work"),
    };
    assert_eq!(spec.file_outputs[1].destination, work);
    for output in &spec.file_outputs {
        let OutputDestination::S3 {
            bucket: target,
            key,
        } = &output.destination
        else {
            panic!("a restricted child writes no run area: {output:?}");
        };
        assert!(
            *target == bucket && key.starts_with(&area),
            "{target}/{key}"
        );
    }
    assert_eq!(spec.clone().bind_run_areas(node(4)), None);
    assert_eq!(spec.target_node_id, Some(run.node_id));

    let open = task_spec(&sample_run(), &start_task(), "key").expect("child spec");
    assert!(matches!(
        open.file_outputs[1].destination,
        OutputDestination::RunArea { .. }
    ));
    assert_eq!(open.target_node_id, None);
    let mut protected = sample_run();
    protected.protected = true;
    let mut local = run;
    local.local_only = true;
    for other in [protected, local] {
        let spec = task_spec(&other, &start_task(), "key").expect("child spec");
        assert_eq!(
            (&spec.file_outputs[1].destination, spec.target_node_id),
            (&work, None)
        );
    }
}

// The pinned child of a restricted run leaves its work file at an exact version on the run's
// node, and a later task of the run reads it there as the run's own file, without a read check.
#[test]
fn reads_restricted_work() {
    let fixture = Family::new([1; 32]);
    let run = restricted_run();
    let (bucket, area) = area_of(&run).expect("an output bucket");
    let key = format!("{area}tasks/run-7-1/work/out.txt");
    let mut logical = fixture.spec();
    logical.payload = task_spec(&run, &start_task(), "key").expect("child spec");
    let ran = projection(
        &fixture,
        run.node_id,
        vec![work_output(run.node_id, &bucket, &key)],
    );
    let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
    task.placed = Placed::of(&ran, &logical);
    let file = task.output_file(&ChildSummary::from_projection(&ran), "out.txt");
    let version = Ulid::from_bytes([9; 16]);
    assert_eq!(
        (file.bucket.as_deref(), file.key.as_deref()),
        (Some(bucket.as_str()), Some(key.as_str()))
    );
    assert_eq!(file.node_id, Some(run.node_id));
    assert_eq!(file.version_id, Some(version.to_string()));

    let address = file_address(run.node_id, &file).expect("an address");
    assert!(resolve(&run, &address).expect("a target").owned);
    let mut later = start_task();
    later.direct_inputs[0].address = address;
    let mut next = RunTaskOperation::new(run, ingress(), Box::new(later));
    let turn = next.submit();
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))), "{turn:?}");
    let TaskStep::CheckWrite(spec, _) = &next.step else {
        panic!("the write check comes first: {:?}", next.step);
    };
    let path = Some("/uwe/work/in.txt");
    let input = (spec.inputs.iter())
        .find(|input| input.container_path.as_deref() == path)
        .expect("the earlier output is an input");
    let source = InputSource::S3 {
        bucket,
        key,
        version_id: Some(version.to_string()),
    };
    assert_eq!((&input.source, input.source_node_id), (&source, None));
}

// A restricted task never reads an input from another node, and another attempt may not either.
#[test]
fn refuses_remote_input() {
    let mut start = start_task();
    let version = Some(Ulid::from_bytes([9; 16]));
    start.direct_inputs[0].address = address_on("reads", "a.txt", version, node(4));
    let mut task = RunTaskOperation::new(restricted_run(), ingress(), Box::new(start));
    let refused = task.submit();
    assert!(matches!(refused, Ok(Next::Call(_))), "{refused:?}");
    let TaskStep::Finished(finished) = &task.step else {
        panic!("the remote input is refused: {:?}", task.step);
    };
    let message = "a restricted run may not read inputs from another node";
    assert_eq!(finished.error.as_deref(), Some(message));
    assert!(!finished.retryable);
}

// Each child refusal has one class on both paths. Only the realm path waits out a quota and only
// the local path its run limit; a plan conflict adopts the child that holds the key.
#[test]
fn classifies_submit_refusals() {
    use Outcome::{Adopt, Final, Retry, Wait};
    use aruna_core::compute::quota::{QuotaDenied, QuotaDimension, QuotaScope};
    use aruna_core::errors::{ConversionError, StorageError};
    use aruna_core::job_request::UploadClaimError;
    use aruna_core::structs::execution::job::input::CompositionError;
    use aruna_core::structs::identity::group_delete::GroupWriteError;
    use aruna_core::structured_id::clock_health::ClockHealthError;

    let quota = QuotaDenied {
        scope: QuotaScope::Group,
        dimension: QuotaDimension::Jobs,
        observed: 4,
        requested: 1,
        limit: 4,
    };
    let refusals = || {
        let existing_job_id = JobId::from_bytes([9; 16]);
        let clock = ClockHealthError::TimestampOverflow { timestamp_ms: 1 };
        let composition = CompositionError::KeyConflict("reads".into());
        [
            (
                SubmitJobError::GroupWrite(GroupWriteError::Frozen),
                Retry,
                Retry,
            ),
            (
                SubmitJobError::Storage(StorageError::TransactionConflict),
                Retry,
                Retry,
            ),
            (
                SubmitJobError::Conversion(ConversionError::InvalidUserId),
                Retry,
                Retry,
            ),
            (SubmitJobError::ClockHealth(clock), Retry, Retry),
            (
                SubmitJobError::PlacementUnavailable("busy".into()),
                Retry,
                Retry,
            ),
            (SubmitJobError::RunsOff, Retry, Retry),
            (SubmitJobError::TableBucket("tables".into()), Retry, Retry),
            (SubmitJobError::DocumentMissing, Retry, Retry),
            (SubmitJobError::AuthorityDenied, Final, Final),
            (
                SubmitJobError::InputDenied("s3://reads".into()),
                Final,
                Final,
            ),
            (
                SubmitJobError::OutputDenied("s3://results".into()),
                Final,
                Final,
            ),
            (
                SubmitJobError::JobPlanConflict { existing_job_id },
                Adopt,
                Adopt,
            ),
            (
                SubmitJobError::InvalidWorkspace("no bucket".into()),
                Final,
                Final,
            ),
            (SubmitJobError::TooManyOutputs { limit: 1 }, Retry, Retry),
            (SubmitJobError::QuotaDenied(quota), Wait, Retry),
            (SubmitJobError::Composition(composition), Retry, Retry),
            (SubmitJobError::ActiveJobLimit { limit: 1 }, Retry, Wait),
            (
                SubmitJobError::Upload(UploadClaimError::NotFound),
                Retry,
                Retry,
            ),
            (SubmitJobError::ImportMissing, Retry, Retry),
            (SubmitJobError::ImportRunning, Retry, Retry),
            (SubmitJobError::SourceMissing, Retry, Retry),
            (SubmitJobError::SourceRunning, Retry, Retry),
            (
                SubmitJobError::UnexpectedEvent("event".into()),
                Retry,
                Retry,
            ),
            (
                SubmitJobError::RangeMoving(Ulid::from_bytes([2; 16])),
                Retry,
                Retry,
            ),
        ]
    };
    for local_only in [false, true] {
        for (refusal, realm, local) in refusals() {
            let label = format!("{refusal:?}, local {local_only}");
            let outcome = match refused_step(local_only, refusal) {
                TaskStep::Adopted(_) => Adopt,
                TaskStep::Queued | TaskStep::Quota => Wait,
                TaskStep::Finished(finished) if finished.retryable => Retry,
                TaskStep::Finished(_) => Final,
                other => panic!("{label}: unexpected step {other:?}"),
            };
            let expected = if local_only { local } else { realm };
            assert_eq!(outcome, expected, "{label}");
        }
    }
}

// A child that asks for more than one job may ever use ends the task on both paths at once, for
// good and with the limit in its reason, where a group quota only makes the realm path wait.
#[test]
fn refuses_job_quota() {
    use aruna_core::compute::quota::{QuotaDenied, QuotaDimension, QuotaScope};

    let denied = QuotaDenied {
        scope: QuotaScope::Job,
        dimension: QuotaDimension::CpuCores,
        observed: 0,
        requested: 8,
        limit: 4,
    };
    let text =
        "compute quota denied: Job CpuCores quota exceeded: 8 requested, 0 in use, 4 allowed";
    for local_only in [false, true] {
        let refusal = SubmitJobError::QuotaDenied(denied);
        let TaskStep::Finished(finished) = refused_step(local_only, refusal) else {
            panic!("a job quota ends the task, local {local_only}");
        };
        assert_eq!(finished.error.as_deref(), Some(text));
        assert!(!finished.retryable, "final, local {local_only}");
    }
}

// A child refused for its group's quota reads the members' heartbeats after the wait and is sent
// again with the fresh ones, so a peer whose job ended no longer holds the task back.
#[test]
fn refreshes_peer_demand() {
    use crate::jobs::demand::merge_view;
    use aruna_core::compute::quota::{
        ComputeDemandSnapshot, ComputeQuota, DemandFamily, DemandGroup, admits,
    };
    use aruna_core::heartbeat::{HeldHeartbeat, HolderFacts, NodeHeartbeat};
    use aruna_core::structs::execution::job::family::{EffectiveResources, SubmissionId};
    use aruna_core::structs::identity::realm::RealmNodeKind;
    use aruna_core::structs::storage::node_info::NodeUtilization;

    let (run, peer) = (sample_run(), node(2));
    let resources = EffectiveResources {
        cpu_cores: 1,
        ram_bytes: 0,
        disk_bytes: 0,
        max_walltime_ms: 1,
        preemptible: false,
        gpus: 0,
    };
    let held = |families: Vec<DemandFamily>| HeldHeartbeat {
        node_id: peer,
        heartbeat: NodeHeartbeat {
            realm_id: ingress().realm_id,
            epoch: Default::default(),
            sequence: 1,
            utilization: NodeUtilization {
                storage_bytes_used: 0,
                documents_held: None,
                load_permille: None,
                heartbeat_at_ms: 0,
                download_slots: None,
                storage_capacity_bytes: None,
            },
            availability: Vec::new(),
            reservation: Default::default(),
            demand: ComputeDemandSnapshot {
                groups: vec![DemandGroup {
                    group_id: run.group_id,
                    families,
                    rest: Default::default(),
                }],
                ..Default::default()
            },
            jobs: None,
        },
        age_ms: 0,
        received_at_ms: 0,
    };
    let busy = held(vec![DemandFamily {
        submission_id: SubmissionId([1; 32]),
        request_digest: [2; 32],
        resources,
    }]);
    let idle = held(Vec::new());
    let mut config = RealmConfigDocument::new(ingress().realm_id, Vec::new(), 5);
    config.ensure_node(ingress().local, RealmNodeKind::Server);
    config.ensure_node(peer, RealmNodeKind::Server);
    let members = config.sync_eligible_nodes().expect("realm members");
    // The group may hold one job: the peer's job fills it, and the task's child needs the slot.
    let quota = ComputeQuota {
        max_jobs: Some(1),
        ..ComputeQuota::default()
    };
    let judge = |fresh: &BTreeMap<NodeId, HeldHeartbeat>| {
        let local = ComputeDemandSnapshot::default();
        let (view, truncated) = merge_view(local, &members, ingress().local, fresh, &run.group_id);
        assert!(!truncated, "every member has a fresh heartbeat");
        admits(&view, &quota, &resources)
    };

    let first = IngressNode {
        fresh: BTreeMap::from([(peer, busy)]),
        ..ingress()
    };
    let denied = judge(&first.fresh).unwrap_err();
    let mut task = RunTaskOperation::new(run.clone(), first, Box::new(start_task()));
    task.stamp(5);
    task.step = TaskStep::Submit;
    let refusal = Err::<AcceptedSubmission, _>(SubmitJobError::from(denied));
    let refused = task.next(child(refusal));
    assert!(
        matches!(refused, Ok(Next::Call(IoCall::Delay(_)))),
        "{refused:?}"
    );
    let read = GetConfigOperation::new(ingress().realm_id);
    let woke = task.next(IoResult::Woke);
    assert_eq!(woke, Ok(Next::Call(IoCall::child(read))));
    let ask = HeartbeatEffect::Holders {
        holders: members.clone(),
        now_ms: 5,
    };
    let heartbeats = IoCall::net(NetEffect::Heartbeat(Box::new(ask)));
    let asked = task.next(child(Ok::<_, GetConfigError>(config)));
    assert_eq!(asked, Ok(Next::Call(heartbeats)));
    let facts = HolderFacts {
        local: ingress().local,
        realm_id: ingress().realm_id,
        held: vec![idle.clone()],
        avoided: Vec::new(),
    };
    let holders = HeartbeatEvent::Holders(Box::new(facts));
    let event = Event::Net(NetEvent::Heartbeat(holders));
    let resent = task.next(IoResult::Event(Box::new(event)));
    let resent = keep_parts(&mut task, resent);
    assert!(
        matches!(resent, Ok(Next::Call(IoCall::Read(_)))),
        "{resent:?}"
    );
    assert_eq!(task.node.fresh, BTreeMap::from([(peer, idle)]));
    assert_eq!(judge(&task.node.fresh), Ok(()));
}

/// Answers for each input that this node coordinates it, up to the call after them.
fn keep_parts(task: &mut RunTaskOperation, mut turn: TaskNext) -> TaskNext {
    while matches!(task.step, TaskStep::Part(..)) {
        turn = task.next(child(Ok::<_, CatalogError>(PartAnswer::Here)));
    }
    turn
}

// Only a run that reads the parts of other nodes asks who coordinates the inputs of its tasks.
#[test]
fn left_out_refused() {
    use super::super::tests::runs_left_out;

    let run = sample_run();
    let asks = |run: &WorkflowRunRecord| {
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
        task.submit().expect("the child is prepared");
        matches!(task.step, TaskStep::Part(..))
    };
    assert!(asks(&run));
    for run in runs_left_out(&run) {
        assert!(!asks(&run), "{run:?}");
    }
}

// A task submits its child into a family this coordinator holds, whatever family the child's own
// key falls into, then polls the child in its own projection and cancels it as the run's creator.
#[test]
fn follows_child_here() {
    use crate::jobs::lifecycle::cancel::CancelFamilyOperation;
    use aruna_core::metadata::AuthToken;
    use aruna_core::structs::execution::job::family::SubmissionId;

    let (run, start) = (sample_run(), start_task());
    let key = task_key_of(&start.task_key_seed);
    let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start.clone()));
    let asked = task.submit();
    let checking = keep_parts(&mut task, asked);
    assert!(matches!(checking, Ok(Next::Call(IoCall::Read(_)))));
    let occurrence = task_number(&start);
    let submission = ExternalSubmission {
        spec: task_spec(&run, &start, &key).expect("child spec"),
        created_by: run.created_by,
        scope: SubmissionScope::Keyed(child_key(run.run_id, &key, occurrence, start.attempt)),
        workspace_mode: WorkspaceMode::None,
        workspace_bucket: None,
        retention_ms: RETENTION_MS,
        auth_token: None,
    };
    let submit = SubmitExternalOperation::new(submission, Some(ingress()))
        .disallow_encrypted(true)
        .with_writer(Some(OutputWriter::submitter(creator_auth(&run))))
        .local_family(true);
    let submitted = task.next(IoResult::Values(vec![None]));
    assert_eq!(submitted, Ok(Next::Call(IoCall::child(submit))));

    let job_id = JobId::from_bytes([9; 16]);
    let accepted = AcceptedSubmission {
        job_id,
        created: true,
        submission_id: SubmissionId([1; 32]),
        state: LogicalJobState::Queued,
    };
    let recorded = task.next(child(Ok::<_, SubmitJobError>(accepted)));
    assert!(
        matches!(recorded, Ok(Next::Call(IoCall::Child(_)))),
        "{recorded:?}"
    );
    let poll = FamilyProjectionOperation::new(job_id, 0).for_reader(run.created_by);
    let polled = task.next(child(Ok::<_, CatalogError>(run.clone())));
    assert_eq!(polled, Ok(Next::Call(IoCall::child(poll))));

    let mut stored = task_record(&run, &start, &key, RunState::Queued);
    stored.child_job_id = Some(job_id);
    let serving = (run.node_id, run.realm_id);
    let mut stop = StopTasksOperation::new(run.clone(), serving, Some(start.name.clone()));
    assert!(matches!(stop.first(), Ok(Next::Call(IoCall::Child(_)))));
    let auth = creator_auth(&run);
    let token = Some(AuthToken::internal(auth.clone()));
    let cancel = CancelFamilyOperation::new(&auth, job_id, token, Some(serving), 0);
    let tasks = child(Ok::<_, CatalogError>(vec![stored]));
    assert_eq!(stop.next(tasks), Ok(Next::Call(IoCall::child(cancel))));
}

// A coordinator that no longer holds its child's family pulls the family's records from the
// holders before each wait, and reads the child's end from them as a holder reads its own.
#[test]
fn follows_remote_child() {
    use crate::jobs::records::project::ProjectedFamily;

    let fixture = Family::new([1; 32]);
    let run = sample_run();
    let outside = IngressNode {
        local: node(9),
        ..ingress()
    };
    let mut task = RunTaskOperation::new(run.clone(), outside, Box::new(start_task()));
    task.stamp(5);
    assert!(matches!(task.first(), Ok(Next::Call(IoCall::Read(_)))));
    let job_id = JobId::from_bytes([9; 16]);
    let mut stored = task_record(&run, &start_task(), &task.task_key, RunState::Running);
    stored.child_job_id = Some(job_id);
    let row = stored.to_bytes().expect("a task row");
    let read = || FamilyProjectionOperation::new(job_id, 5).for_reader(run.created_by);
    let poll = task.next(IoResult::Values(vec![Some(row.into())]));
    assert_eq!(poll, Ok(Next::Call(IoCall::child(read()))));
    let view = |state: LogicalJobState| {
        let mut current = projection(&fixture, node(4), Vec::new());
        current.state = state;
        let projected = ProjectedFamily {
            family: fixture.family(),
            revision: 0,
            projection: Some(current),
            truncated: false,
            cached: false,
        };
        child(Ok::<_, JobRouteError>(Some((projected, fixture.spec()))))
    };

    let holders = task.next(view(LogicalJobState::Queued));
    let config = GetConfigOperation::new(ingress().realm_id);
    assert_eq!(holders, Ok(Next::Call(IoCall::child(config))));
    let ids = (fixture.submission_id, Some(fixture.request_digest));
    let pull = PullFamilyOperation::new(&fixture.config, node(9), ids, 5, 0).expect("a pull");
    let pulled = task.next(child(Ok::<_, GetConfigError>(fixture.config.clone())));
    assert_eq!(pulled, Ok(Next::Call(IoCall::child(pull))));
    let waited = task.next(child(Ok::<(), IoError>(())));
    assert_eq!(waited, Ok(Next::Call(IoCall::Delay(POLL_DELAY))));
    let polled = task.next(IoResult::Woke);
    assert_eq!(polled, Ok(Next::Call(IoCall::child(read()))));
    let ended = task.next(view(LogicalJobState::Succeeded));
    assert!(
        matches!(ended, Ok(Next::Call(IoCall::Child(_)))),
        "{ended:?}"
    );
    assert!(matches!(task.step, TaskStep::Control(_)), "{:?}", task.step);
}

// A task takes the storage rules the stored run holds, not those of its coordinator's older copy,
// and its job carries them; the job of a run without rules has no such tag.
#[test]
fn carries_run_rules() {
    use aruna_core::structs::execution::job::input::{WORKFLOW_RULES_TAG, parse_workflow_rules};

    let rule = |seed: u8| PlacementPolicyRef {
        policy_id: Ulid::from_bytes([seed; 16]),
        digest: [seed; 32],
    };
    let run = sample_run();
    for rules in [vec![rule(1), rule(2)], Vec::new()] {
        let stored = WorkflowRunRecord {
            storage_rules: rules.clone(),
            ..run.clone()
        };
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
        task.first().expect("reads its rows");
        let row = stored.to_bytes().expect("a run row");
        task.next(IoResult::Values(vec![None, Some(row.into())]))
            .expect("asks for a saved result");
        let spec = task_spec(&task.run, &task.request, &task.task_key).expect("a child spec");
        assert_eq!(parse_workflow_rules(&spec.tags).expect("rules"), rules);
        assert_eq!(
            spec.tags.contains_key(WORKFLOW_RULES_TAG),
            !rules.is_empty()
        );
    }
}

// The storage rules of the inputs of an ended job join the run before its control files are read,
// also when the record of the job names them only by pages. A refusal ends the task for good.
#[test]
fn adds_input_rules() {
    use crate::jobs::records::project::ProjectedFamily;
    use aruna_core::structs::execution::job::pages::PageManifest;

    let rule = PlacementPolicyRef {
        policy_id: Ulid::from_bytes([7; 16]),
        digest: [7; 32],
    };
    let fixture = Family::new([1; 32]);
    let run = sample_run();
    let mut spec = fixture.spec();
    spec.payload = task_spec(&run, &start_task(), "key").expect("a child spec");
    let file = (spec.payload.inputs.iter()).find(|input| !input.source.is_inline());
    let mut captured = captured_input(file.expect("an object input"), node(4));
    captured.policies = vec![rule];
    spec.captured_inputs = vec![captured];
    for paged in [false, true] {
        let mut read = spec.clone();
        if paged {
            read.input_pages = Some(PageManifest {
                count: 1,
                pages: 1,
                first: [1; 32],
            });
            read.captured_inputs.clear();
        }
        let projected = ProjectedFamily {
            family: fixture.family(),
            revision: 0,
            projection: Some(projection(&fixture, node(4), Vec::new())),
            truncated: false,
            cached: false,
        };
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
        let view = child(Ok::<_, JobRouteError>(Some((projected, read))));
        task.polled(JobId::from_bytes([9; 16]), view)
            .expect("goes on");
        if paged {
            assert!(matches!(task.step, TaskStep::Inputs(..)), "{:?}", task.step);
            task.next(child(Ok::<_, PageReadError>(spec.clone())))
                .expect("goes on");
        }
        assert!(matches!(task.step, TaskStep::Rules(_)), "{:?}", task.step);
        assert_eq!(task.written, vec![rule]);
        if paged {
            let refusal = CatalogError::StorageRules("not here".into());
            task.next(child(Err::<Vec<PlacementPolicyRef>, _>(refusal)))
                .expect("ends the task");
            let TaskStep::Finished(ended) = &task.step else {
                panic!("the task ends: {:?}", task.step);
            };
            assert_eq!(
                (ended.error.as_deref(), ended.retryable),
                (Some("not here"), false)
            );
        } else {
            task.next(child(Ok::<_, CatalogError>(vec![rule])))
                .expect("reads the control files");
            assert!(matches!(task.step, TaskStep::Control(_)), "{:?}", task.step);
            assert_eq!(task.run.storage_rules, vec![rule]);
        }
    }
}

// A device task waits while its local child is queued. A child that spent its attempts without a
// verdict, or whose record is gone, also one adopted after a restart, ends the task failed with an
// unknown outcome.
#[test]
fn fails_undecided_child() {
    use crate::jobs::store::row_calls::read_job_record;
    use aruna_core::structs::execution::job::input::JobPayload;

    let mut run = sample_run();
    run.local_only = true;
    let job_id = JobId::from_bytes([9; 16]);
    let spec = task_spec(&run, &start_task(), "key").expect("child spec");
    let payload = JobPayload::Execution(spec);
    let queued = JobRecord::new(job_id, payload, run.created_by, run.node_id, 1, 1, None);
    let mut spent = queued.clone();
    spent.state = JobState::Indeterminate;
    spent.locally_exhausted = true;
    let row = |record: Option<&JobRecord>| child(Ok::<_, JobMutationError>(record.cloned()));
    let read = || -> TaskNext { Ok(Next::Call(IoCall::child(read_job_record(job_id)))) };

    for (last, reason) in [(Some(&spent), "spent"), (None, "gone")] {
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
        assert_eq!(task.poll(job_id), read());
        let waiting = task.next(row(Some(&queued)));
        assert_eq!(waiting, Ok(Next::Call(IoCall::Delay(POLL_DELAY))));
        assert_eq!(task.next(IoResult::Woke), read());
        let ended = task.next(row(last));
        assert!(
            matches!(ended, Ok(Next::Call(IoCall::Child(_)))),
            "{ended:?}"
        );
        let TaskStep::Finished(finished) = &task.step else {
            panic!("the task ends: {:?}", task.step);
        };
        let error = finished.error.as_deref().unwrap_or_default();
        assert!(error.contains(reason), "{error}");
        assert!(error.ends_with("its outcome is unknown"), "{error}");
        assert!(finished.retryable && finished.exit_code.is_none());
    }

    let mut adopted = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
    assert!(matches!(adopted.first(), Ok(Next::Call(IoCall::Read(_)))));
    let mut stored = task_record(&run, &start_task(), &adopted.task_key, RunState::Running);
    stored.child_job_id = Some(job_id);
    let stored = stored.to_bytes().expect("a task row");
    let polled = adopted.next(IoResult::Values(vec![Some(stored.into())]));
    assert_eq!(polled, read());
    let ended = adopted.next(row(None));
    assert!(
        matches!(ended, Ok(Next::Call(IoCall::Child(_)))),
        "{ended:?}"
    );
    let TaskStep::Finished(finished) = &adopted.step else {
        panic!("the adopted task ends: {:?}", adopted.step);
    };
    let error = finished.error.as_deref().unwrap_or_default();
    assert!(error.contains("gone"), "{error}");
}

// A stop of a child whose family this coordinator no longer holds finds the alias in the pulled
// records and forwards the cancel, in the run creator's name, to a holder of the family.
#[test]
fn stop_reaches_holders() {
    use crate::jobs::lifecycle::cancel::{CancelFamilyOperation, PublishCancelOperation};
    use crate::jobs::records::project::ProjectedFamily;
    use crate::jobs::route::JobRouteOperation;
    use crate::tests::records::REALM;
    use aruna_core::jobs::JobRequest;
    use aruna_core::metadata::AuthToken;
    use aruna_core::structs::execution::job::family::CancelAuthority;

    let fixture = Family::new([1; 32]);
    let mut run = sample_run();
    run.created_by = fixture.spec().created_by;
    let auth = creator_auth(&run);
    let serving = Some((node(9), REALM));
    let mut cancel = CancelFamilyOperation::new(&auth, fixture.job_id, None, serving, 5);
    assert!(matches!(cancel.first(), Ok(Next::Call(IoCall::Child(_)))));
    let alias = child(Ok::<_, JobRouteError>(Some(fixture.family())));
    assert!(matches!(
        cancel.next(alias),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let mut running = projection(&fixture, node(4), Vec::new());
    running.state = LogicalJobState::Running;
    let projected = ProjectedFamily {
        family: fixture.family(),
        revision: 0,
        projection: Some(running),
        truncated: false,
        cached: false,
    };
    let view = child(Ok::<_, JobRouteError>(Some((projected, fixture.spec()))));
    let authority = CancelAuthority::Submitter;
    let publishing = || PublishCancelOperation::new(fixture.spec(), &auth, authority, serving, 5);
    assert_eq!(
        cancel.next(view),
        Ok(Next::Call(IoCall::child(publishing())))
    );

    let mut publish = publishing();
    assert!(matches!(publish.first(), Ok(Next::Call(IoCall::Child(_)))));
    let request = JobRequest::Cancel {
        auth_token: AuthToken::internal(auth.clone()),
        job_id: fixture.job_id,
    };
    let holder = fixture.view().holders()[0];
    let route = JobRouteOperation::new(REALM, node(9), fixture.job_id, Some(request))
        .with_responder(Some(holder));
    let config = child(Ok::<_, GetConfigError>(fixture.config.clone()));
    assert_eq!(publish.next(config), Ok(Next::Call(IoCall::child(route))));
}

// A bulk stop asks the executors of a child, even one of a cancelled task, to stop as the run's
// creator, so an executor that holds no shard of the family stops its run as well.
#[test]
fn stop_reaches_executor() {
    use crate::jobs::lifecycle::cancel::CancelFamilyOperation;
    use crate::jobs::records::project::ProjectedFamily;
    use crate::jobs::route::JobRouteOperation;
    use aruna_core::jobs::JobRequest;
    use aruna_core::metadata::AuthToken;

    let fixture = Family::new([1; 32]);
    let mut run = sample_run();
    run.created_by = fixture.spec().created_by;
    let start = start_task();
    let key = task_key_of(&start.task_key_seed);
    let mut stored = task_record(&run, &start, &key, RunState::Cancelled);
    stored.child_job_id = Some(fixture.job_id);
    let serving = (run.node_id, run.realm_id);
    let mut stop = StopTasksOperation::new(run.clone(), serving, None);
    assert!(matches!(stop.first(), Ok(Next::Call(IoCall::Child(_)))));
    let auth = creator_auth(&run);
    let token = AuthToken::internal(auth.clone());
    let family_cancel =
        || CancelFamilyOperation::new(&auth, fixture.job_id, Some(token.clone()), Some(serving), 0);
    let tasks = child(Ok::<_, CatalogError>(vec![stored]));
    assert_eq!(
        stop.next(tasks),
        Ok(Next::Call(IoCall::child(family_cancel())))
    );
    // A pruned child counts as stopped in a bulk stop.
    let pruned = child(Err::<Option<()>, _>(JobRouteError::Pruned));
    let stopped = vec![start.name.clone()];
    assert_eq!(
        stop.next(pruned),
        Ok(Next::Done(HostRpcResult::StopOrphans { stopped }))
    );

    let mut cancel = family_cancel();
    assert!(matches!(cancel.first(), Ok(Next::Call(IoCall::Child(_)))));
    let alias = child(Ok::<_, JobRouteError>(Some(fixture.family())));
    assert!(matches!(
        cancel.next(alias),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let executor = node(9);
    let mut running = projection(&fixture, executor, Vec::new());
    running.state = LogicalJobState::Running;
    running.executions[0].state = PhysicalExecutionState::Running;
    let projected = ProjectedFamily {
        family: fixture.family(),
        revision: 0,
        projection: Some(running),
        truncated: false,
        cached: false,
    };
    let view = child(Ok::<_, JobRouteError>(Some((projected, fixture.spec()))));
    assert!(matches!(
        cancel.next(view),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let published = child(Ok::<(), JobRouteError>(()));
    assert!(matches!(
        cancel.next(published),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let request = JobRequest::Cancel {
        auth_token: token.clone(),
        job_id: fixture.job_id,
    };
    let route = JobRouteOperation::new(run.realm_id, run.node_id, fixture.job_id, Some(request))
        .with_responder(Some(executor));
    let flagged = child(Ok::<(), IoError>(()));
    assert_eq!(cancel.next(flagged), Ok(Next::Call(IoCall::child(route))));
}

// A task submits its child as the run's creator, session included: the realm path names that
// writer, whose session the admitted spec keeps, and the local path hands it to the device run.
#[test]
fn child_keeps_session() {
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};

    let mut run = sample_run();
    run.session = Some(SessionRef {
        sid: "portal-session".into(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    });
    let writer = OutputWriter::submitter(creator_auth(&run));
    assert_eq!(writer.auth.session, run.session);
    for local_only in [false, true] {
        run.local_only = local_only;
        let mut start = start_task();
        start.direct_inputs.clear();
        start.staged_files.clear();
        let key = task_key_of(&start.task_key_seed);
        let spec = task_spec(&run, &start, &key).expect("child spec");
        let keyed = child_key(run.run_id, &key, task_number(&start), start.attempt);
        let child = match local_only {
            false => {
                let submission = ExternalSubmission {
                    spec,
                    created_by: run.created_by,
                    scope: SubmissionScope::Keyed(keyed),
                    workspace_mode: WorkspaceMode::None,
                    workspace_bucket: None,
                    retention_ms: RETENTION_MS,
                    auth_token: None,
                };
                let submit = SubmitExternalOperation::new(submission, Some(ingress()))
                    .with_precaptured(run.captured_remote.clone())
                    .with_path_restrictions(run.path_restrictions.clone())
                    .with_disabled(BTreeSet::new())
                    .disallow_encrypted(!run.protected)
                    .with_writer(Some(writer.clone()))
                    .local_family(true);
                IoCall::child(submit)
            }
            true => {
                let config = LocalExecutionConfig {
                    spec,
                    owner: run.created_by,
                    node_id: run.node_id,
                    idempotency_key: Some(keyed),
                    workspace_mode: WorkspaceMode::None,
                    retention_ms: RETENTION_MS,
                };
                let local = LocalRunOperation::new(config, None)
                    .with_disabled(BTreeSet::new())
                    .with_writer(Some(writer.clone()));
                IoCall::child(local)
            }
        };
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start));
        assert_eq!(task.submit(), Ok(Next::Call(child)), "local {local_only}");
    }
}

// A normal run without a break reads its task row, checks the cache directly, and submits under
// the original job name and idempotency key without touching side rows.
#[test]
fn keeps_normal_run() {
    let mut run = sample_run();
    run.attempts = 1;
    let mut start = start_task();
    start.direct_inputs.clear();
    start.staged_files.clear();
    let key = task_key_of(&start.task_key_seed);

    let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start.clone()));
    assert_eq!(
        task.first(),
        Ok(Next::Call(IoCall::Read(vec![
            (WORKFLOW_TASK_KEYSPACE, task_key(run.run_id, 7)),
            (WORKFLOW_RUN_KEYSPACE, run_key(run.run_id)),
            (S3_BUCKET_KEYSPACE, b"results".to_vec().into()),
        ])))
    );
    let lookup = task.next(IoResult::Values(vec![None]));
    assert!(matches!(lookup, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(task.step, TaskStep::Lookup);

    let miss = child(Ok::<Option<CacheHit>, CatalogError>(None));
    let queued = task.next(miss).expect("queues the task");
    let expected = task_record(&run, &start, &key, RunState::Queued);
    assert_eq!(expected.task_key, format!("{key}/run-7-1"));
    assert_eq!(
        queued,
        Next::Call(start_call(
            run.run_id,
            Some(run.attempts),
            vec![RunChange::Task(Box::new(expected))]
        ))
    );

    let submit = task.next(child(Ok::<_, CatalogError>(run.clone())));
    assert!(matches!(submit, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(task.step, TaskStep::Submit);
    assert_eq!(task.request.name, "run-7-1");

    // A bulk stop on a normal run skips scanning side rows.
    let serving = (run.node_id, run.realm_id);
    let mut stop = StopTasksOperation::new(run.clone(), serving, None);
    assert!(matches!(stop.first(), Ok(Next::Call(IoCall::Child(_)))));
    let empty = child(Ok::<Vec<WorkflowTaskRecord>, CatalogError>(Vec::new()));
    assert_eq!(
        stop.next(empty),
        Ok(Next::Done(HostRpcResult::StopOrphans {
            stopped: Vec::new()
        }))
    );
}

// Stopping a run passes over any number of tasks without a job on a small stack.
#[test]
fn stops_large_scatter() {
    let run = sample_run();
    let key = task_key_of(&start_task().task_key_seed);
    let mut waiting = task_record(&run, &start_task(), &key, RunState::Cancelled);
    waiting.task_key = key;
    let mut stop = StopTasksOperation::new(run.clone(), (run.node_id, run.realm_id), None);
    let thread = std::thread::Builder::new().stack_size(256 * 1024);
    let stopped = thread.spawn(move || {
        stop.first().expect("the tasks are read");
        stop.next(child(Ok::<_, CatalogError>(vec![waiting; 20_000])))
    });
    let stopped = stopped.expect("a thread").join().expect("no overflow");
    let none = Vec::new();
    assert_eq!(
        stopped,
        Ok(Next::Done(HostRpcResult::StopOrphans { stopped: none }))
    );
}

// When task numbers swap places after a break, each task takes its own side row by content key,
// keeps the old job's folder, and preserves start and end times.
#[test]
fn swaps_task_numbers() {
    use crate::jobs::records::project::ProjectedFamily;

    let fixture = Family::new([1; 32]);
    let mut run = sample_run();
    run.attempts = 2;

    let mut req_b = start_task();
    req_b.task_id = Some(1);
    req_b.name = "run-1-1".into();
    req_b.task_key_seed = "seed-b".into();
    let key_b = task_key_of(&req_b.task_key_seed);
    let mut side_b = task_record(&run, &req_b, &key_b, RunState::Succeeded);
    side_b.task_id = 2;
    side_b.task_key = format!("{key_b}/run-2-1");
    side_b.child_job_id = Some(fixture.job_id);
    side_b.started_at_ms = Some(10);
    side_b.finished_at_ms = Some(25);

    let mut task_b = RunTaskOperation::new(run.clone(), ingress(), Box::new(req_b));
    task_b.stamp(99);
    task_b.first().expect("reads stored row");
    task_b
        .next(IoResult::Values(vec![None]))
        .expect("checks side");
    assert_eq!(task_b.step, TaskStep::Side);
    let poll = task_b.next(child(Ok::<_, CatalogError>(Some(side_b))));
    let read = FamilyProjectionOperation::new(fixture.job_id, 99).for_reader(run.created_by);
    assert_eq!(poll, Ok(Next::Call(IoCall::child(read))));
    assert_eq!(task_b.request.name, "run-2-1");

    let projected = ProjectedFamily {
        family: fixture.family(),
        revision: 0,
        projection: Some(projection(&fixture, run.node_id, Vec::new())),
        truncated: false,
        cached: false,
    };
    let control = task_b
        .next(child(Ok::<_, JobRouteError>(Some((
            projected,
            fixture.spec(),
        )))))
        .expect("reads control files");
    let expected_ctrl = ControlFilesOperation::new(
        &run,
        "results".into(),
        format!("hello/.uwe/runs/{}/tasks/run-2-1/control/", run.run_id),
    );
    assert_eq!(control, Next::Call(IoCall::child(expected_ctrl)));

    let files = BTreeMap::from([(String::from("exit"), b"0\n".to_vec())]);
    let pin = task_b
        .next(child(Ok::<_, CatalogError>(files)))
        .expect("pins cache");
    assert!(matches!(pin, Next::Call(IoCall::Child(_))));
    let saved = task_b
        .next(child(Ok::<Vec<RunFile>, CatalogError>(Vec::new())))
        .expect("stores finished task");
    let Next::Call(IoCall::Child(call)) = saved else {
        panic!("expected ChangeRunOperation, got {saved:?}");
    };
    let text = format!("{call:?}");
    assert!(text.contains("started_at_ms: Some(10)"), "{text}");
    assert!(text.contains("finished_at_ms: Some(25)"), "{text}");
    assert!(text.contains(&format!("{key_b}/run-2-1")), "{text}");

    let mut req_a = start_task();
    req_a.task_id = Some(2);
    req_a.name = "run-2-1".into();
    req_a.task_key_seed = "seed-a".into();
    let key_a = task_key_of(&req_a.task_key_seed);
    let job_a = JobId::from_bytes([8; 16]);
    let mut side_a = task_record(&run, &req_a, &key_a, RunState::Running);
    side_a.task_id = 1;
    side_a.task_key = format!("{key_a}/run-1-1");
    side_a.child_job_id = Some(job_a);
    side_a.started_at_ms = Some(5);

    let mut task_a = RunTaskOperation::new(run.clone(), ingress(), Box::new(req_a));
    task_a.stamp(99);
    task_a.first().expect("reads stored row");
    task_a
        .next(IoResult::Values(vec![None]))
        .expect("checks side");
    let poll_a = task_a.next(child(Ok::<_, CatalogError>(Some(side_a))));
    let read_a = FamilyProjectionOperation::new(job_a, 99).for_reader(run.created_by);
    assert_eq!(poll_a, Ok(Next::Call(IoCall::child(read_a))));
    assert_eq!(task_a.request.name, "run-1-1");
}

// A job that was stopped before the run started again is no reason to end the run: the engine
// tries the task again. A stop after that counts as before.
#[test]
fn retries_stopped_side() {
    let mut run = sample_run();
    run.attempts = 2;
    run.local_only = true;
    let start = start_task();
    let key = task_key_of(&start.task_key_seed);
    let job_id = JobId::from_bytes([8; 16]);
    let mut side = task_record(&run, &start, &key, RunState::Running);
    side.child_job_id = Some(job_id);
    let job = |state: JobState| {
        let payload = aruna_core::structs::execution::job::input::JobPayload::Probe {
            steps: 1,
            step_sleep_ms: 0,
            fail_at: None,
            panic_at: None,
            cleanup_marker: None,
        };
        let owner = run.created_by;
        let mut job = JobRecord::new(job_id, payload, owner, run.node_id, 1, 1, None);
        job.state = state;
        child(Ok::<_, JobMutationError>(Some(job)))
    };
    for (states, cancelled) in [
        (vec![JobState::Cancelled], false),
        (vec![JobState::Cancelling, JobState::Cancelled], false),
        (vec![JobState::Running, JobState::Cancelled], true),
    ] {
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start.clone()));
        task.first().expect("reads the stored row");
        task.next(IoResult::Values(vec![None]))
            .expect("looks for a job of an earlier start");
        task.next(child(Ok::<_, CatalogError>(Some(side.clone()))))
            .expect("reads the job");
        for state in states {
            task.step = TaskStep::Poll(job_id);
            task.next(job(state)).expect("goes on");
        }
        let TaskStep::Finished(finished) = &task.step else {
            panic!("the attempt ended: {:?}", task.step);
        };
        assert_eq!(
            (finished.cancelled, finished.retryable),
            (cancelled, !cancelled)
        );
    }
}

// A Queued side row without a child id submits under the old job name and old idempotency key,
// finds an existing job on conflict, and keeps the original origin across a third start.
#[test]
fn adopts_queued_side() {
    for (attempts, side_task_id) in [(2, 7), (3, 3)] {
        let mut run = sample_run();
        run.attempts = attempts;
        let mut start = start_task();
        start.task_id = Some(3);
        start.name = "run-3-1".into();
        start.direct_inputs.clear();
        start.staged_files.clear();
        let key = task_key_of(&start.task_key_seed);

        let mut side = task_record(&run, &start, &key, RunState::Queued);
        side.task_id = side_task_id;
        side.attempt = 1;
        side.task_key = format!("{key}/run-7-1");
        side.child_job_id = None;

        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start.clone()));
        task.first().expect("reads stored row");
        task.next(IoResult::Values(vec![None]))
            .expect("checks side");
        let submitted = task
            .next(child(Ok::<_, CatalogError>(Some(side))))
            .expect("submits directly");
        assert_eq!(task.step, TaskStep::Submit);
        assert_eq!(task.request.name, "run-7-1");
        let expected_key = child_key(run.run_id, &key, 7, 1);
        let text = format!("{submitted:?}");
        assert!(text.contains(&expected_key), "{text}");

        let existing = JobId::from_bytes([6; 16]);
        let conflict = Err::<AcceptedSubmission, _>(SubmitJobError::JobPlanConflict {
            existing_job_id: existing,
        });
        let adopted = task.next(child(conflict)).expect("adopts existing job");
        assert!(matches!(adopted, Next::Call(IoCall::Child(_))));
        assert_eq!(task.step, TaskStep::Adopted(existing));
    }
}

// The number and attempt of an old job come from its name, also when the step is a number.
#[test]
fn reads_job_origin() {
    let run_id = sample_run().run_id;
    let fallback = (99, 9);
    let origin = |job: &str| job_origin(run_id, &format!("{run_id}-{job}"), fallback);
    assert_eq!(origin("align-reads-7-2.restart1"), (7, 2));
    let digits = format!("{run_id}-12-1");
    assert_eq!(origin("12-1"), (named_task(&digits), 1));
    assert_eq!(job_origin(run_id, "other", fallback), fallback);
}

// When a retry had another command and broke during attempt 2, attempt 1 gets a fresh restart
// name and attempt 2 takes over the side row by its own content key.
#[test]
fn adopts_retried_attempt() {
    let mut run = sample_run();
    run.attempts = 2;

    let mut first = start_task();
    first.task_id = Some(1);
    first.attempt = 1;
    first.name = "run-1-1".into();
    first.task_key_seed = "cmd-attempt-1".into();
    let mut op1 = RunTaskOperation::new(run.clone(), ingress(), Box::new(first));
    op1.first().expect("reads stored");
    op1.next(IoResult::Values(vec![None])).expect("checks side");
    op1.next(child(Ok::<Option<WorkflowTaskRecord>, CatalogError>(None)))
        .expect("looks up cache");
    assert_eq!(op1.step, TaskStep::Lookup);
    assert_eq!(op1.request.name, "run-1-1.restart1");

    let mut second = start_task();
    second.task_id = Some(1);
    second.attempt = 2;
    second.name = "run-1-2".into();
    second.task_key_seed = "cmd-attempt-2".into();
    let key2 = task_key_of(&second.task_key_seed);
    let job2 = JobId::from_bytes([5; 16]);
    let mut side2 = task_record(&run, &second, &key2, RunState::Running);
    side2.task_id = 7;
    side2.task_key = format!("{key2}/run-7-2");
    side2.child_job_id = Some(job2);

    let mut op2 = RunTaskOperation::new(run.clone(), ingress(), Box::new(second));
    op2.first().expect("reads stored");
    op2.next(IoResult::Values(vec![None])).expect("checks side");
    let poll = op2.next(child(Ok::<_, CatalogError>(Some(side2))));
    let read = FamilyProjectionOperation::new(job2, 0).for_reader(run.created_by);
    assert_eq!(poll, Ok(Next::Call(IoCall::child(read))));
    assert_eq!(op2.request.name, "run-7-2");
}

// A task that has to run asks for no saved result, and one that must leave none saves none.
#[test]
fn skips_saved_results() {
    let run = sample_run();
    for saved_results in [SavedResults::Replace, SavedResults::Ignore] {
        let request = StartTask {
            saved_results,
            ..start_task()
        };
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(request.clone()));
        task.first().expect("reads stored");
        task.next(IoResult::Values(vec![None])).expect("queues");
        assert_eq!(task.step, TaskStep::Queued);

        let record = task.record(RunState::Succeeded);
        let mut store = StoreCacheOperation::new(
            &run,
            (7, 1),
            CacheEntry {
                task_key: task.task_key.clone(),
                outputs: Vec::new(),
                stdout_tail: Vec::new(),
                stderr_tail: Vec::new(),
                deterministic: false,
                has_secrets: false,
                storage_rules: Vec::new(),
            },
        );
        if saved_results == SavedResults::Ignore {
            store = store.unsaved();
        }
        let kept = task.keep(record, TaskFinished::default());
        assert_eq!(kept, Ok(Next::Call(IoCall::child(store))));
    }
}

// A failed task that is tried again gets a job of its own, also when the engine tells of the new
// attempt before it asks for the job.
#[test]
fn retries_run_again() {
    let mut run = sample_run();
    let mut request = start_task();
    (request.task_id, request.attempt) = (Some(1), 1);
    request.name = "run-1-1".into();
    let key = task_key_of(&request.task_key_seed);
    let mut failed = task_record(&run, &request, &key, RunState::Failed);
    failed.task_key = format!("{key}/run-1-1");
    failed.child_job_id = Some(JobId::from_bytes([5; 16]));

    let mut told = WorkflowTaskRecord {
        attempt: 2,
        state: RunState::Running,
        child_job_id: None,
        ..failed.clone()
    };
    told.task_key.clear();
    let mut writes = Vec::new();
    change_task(&mut run, Some(failed), told, &mut writes).unwrap();
    let mut rows = writes.into_iter();
    let row = rows.find(|(space, ..)| *space == aruna_core::keyspaces::WORKFLOW_TASK_KEYSPACE);

    (request.attempt, request.name) = (2, "run-1-2".into());
    let mut task = RunTaskOperation::new(run, ingress(), Box::new(request));
    task.first().expect("reads stored");
    let (_, _, value) = row.expect("the row of the new attempt");
    task.next(IoResult::Values(vec![Some(value)]))
        .expect("looks up cache");
    assert_eq!(task.step, TaskStep::Lookup);
    assert_eq!(task.request.name, "run-1-2");
    assert_eq!(task.key_origin, None);
}

// A result saved without the whole standard output that its task asks for is no answer: the task
// runs again. Other tasks take a result as it is.
#[test]
fn skips_cut_stdout() {
    use aruna_core::structs::execution::workflow_run::WorkflowCacheRecord;
    use aruna_workflow_contract::host::ExpectedOutput;

    let run = sample_run();
    let output = |name: &str| RunFile {
        name: name.into(),
        ..RunFile::default()
    };
    let long = |length: u64| vec![b'x'; length as usize];
    // What stood in for an empty output before.
    let log = format!("{WRAPPER_ENDED}\n").into_bytes();
    for (asks, tail, kept, reused) in [
        (true, long(TAIL_BYTES), false, false),
        (true, long(TAIL_BYTES), true, true),
        (true, long(TAIL_BYTES - 1), false, true),
        (false, long(TAIL_BYTES), false, true),
        (true, log.clone(), false, true),
        (false, log.clone(), false, true),
    ] {
        let mut start = start_task();
        if asks {
            let pattern = STDOUT_FILE.to_owned();
            start.expected_outputs.push(ExpectedOutput { pattern });
        }
        let record = WorkflowCacheRecord {
            task_key: task_key_of(&start.task_key_seed),
            scope_namespace: format!("run:{}", run.run_id),
            exit_code: 0,
            outputs: match kept {
                true => vec![output("out.txt"), output(STDOUT_FILE)],
                false => vec![output("out.txt")],
            },
            stdout_tail: tail.clone(),
            stderr_tail: Vec::new(),
            created_at_ms: 5,
            producer_group_id: run.group_id,
            producer_run_id: run.run_id,
            deterministic: true,
            has_secrets: false,
            storage_rules: Vec::new(),
        };
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start));
        task.step = TaskStep::Lookup;
        let foreign = false;
        let hit = Ok::<_, CatalogError>(Some(CacheHit { record, foreign }));
        task.next(child(hit)).expect("goes on");
        if matches!(task.step, TaskStep::Reuse(_)) {
            task.next(IoResult::Done).expect("answers");
        }
        let case = (asks, tail.len(), kept);
        assert_eq!(
            matches!(task.step, TaskStep::Finished(_)),
            reused,
            "{case:?}"
        );
        assert_eq!(task.step == TaskStep::Queued, !reused, "{case:?}");
        if let TaskStep::Finished(finished) = &task.step {
            let expected = if tail == log { Vec::new() } else { tail };
            assert!(finished.stdout_tail == expected, "{case:?}");
        }
    }
}

// A finished side row not stored in the cache (an accepted non-zero exit code or a directory
// output) is still adopted directly from its child job and keeps its times.
#[test]
fn adopts_uncached_finished() {
    use crate::jobs::records::project::ProjectedFamily;

    let fixture = Family::new([2; 32]);
    let mut run = sample_run();
    run.attempts = 2;

    // Case 1: accepted non-zero exit code skips cache storage yet adopts via side row.
    let mut req = start_task();
    req.spec_json = serde_json::json!({"format": 1, "success_codes": [0, 2]});
    let key = task_key_of(&req.task_key_seed);
    let mut side = task_record(&run, &req, &key, RunState::Succeeded);
    side.task_key = format!("{key}/run-7-1");
    side.child_job_id = Some(fixture.job_id);
    side.started_at_ms = Some(11);
    side.finished_at_ms = Some(22);

    let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(req));
    task.stamp(88);
    task.first().expect("reads stored");
    task.next(IoResult::Values(vec![None]))
        .expect("checks side");
    task.next(child(Ok::<_, CatalogError>(Some(side))))
        .expect("polls child");
    let projected = ProjectedFamily {
        family: fixture.family(),
        revision: 0,
        projection: Some(projection(&fixture, run.node_id, Vec::new())),
        truncated: false,
        cached: false,
    };
    task.next(child(Ok::<_, JobRouteError>(Some((
        projected,
        fixture.spec(),
    )))))
    .expect("reads control");
    let files = BTreeMap::from([
        (String::from("exit"), b"0\n".to_vec()),
        (String::from("usage"), b"exit_code 2\n".to_vec()),
    ]);
    let done = task
        .next(child(Ok::<_, CatalogError>(files)))
        .expect("finishes");
    let TaskStep::Finished(finished) = &task.step else {
        panic!("expected Finished without cache pin, got {:?}", task.step);
    };
    assert_eq!(
        (finished.exit_code, finished.accepted_code),
        (Some(0), Some(2))
    );
    let text = format!("{done:?}");
    assert!(text.contains("started_at_ms: Some(11)"), "{text}");
    assert!(text.contains("finished_at_ms: Some(22)"), "{text}");

    // Case 2: directory output in manifest is returned from the adopted child job.
    let req = start_task();
    let key = task_key_of(&req.task_key_seed);
    let mut side = task_record(&run, &req, &key, RunState::Succeeded);
    side.task_key = format!("{key}/run-7-1");
    side.child_job_id = Some(fixture.job_id);
    let mut dir_task = RunTaskOperation::new(run.clone(), ingress(), Box::new(req));
    dir_task.first().expect("reads stored");
    dir_task
        .next(IoResult::Values(vec![None]))
        .expect("checks side");
    dir_task
        .next(child(Ok::<_, CatalogError>(Some(side))))
        .expect("polls child");
    let dir_file = OutputObject {
        node_id: run.node_id,
        bucket: "results".into(),
        key: format!("hello/runs/{}/tasks/run-7-1/work/out/a.txt", run.run_id),
        version_id: Ulid::from_bytes([9; 16]),
        execution_id: Ulid::from_bytes([6; 16]),
        container_path: "/uwe/work/out/a.txt".into(),
        size: 5,
        digest: None,
    };
    let projected = ProjectedFamily {
        family: fixture.family(),
        revision: 0,
        projection: Some(projection(&fixture, run.node_id, vec![dir_file])),
        truncated: false,
        cached: false,
    };
    dir_task
        .next(child(Ok::<_, JobRouteError>(Some((
            projected,
            fixture.spec(),
        )))))
        .expect("reads control");
    let files = BTreeMap::from([
        (String::from("exit"), b"0\n".to_vec()),
        (String::from("manifest"), b"directory out\n".to_vec()),
    ]);
    dir_task
        .next(child(Ok::<_, CatalogError>(files)))
        .expect("collects dir");
    let TaskStep::Pin(parts) = &dir_task.step else {
        panic!("expected Pin for directory output, got {:?}", dir_task.step);
    };
    assert!(
        parts
            .1
            .outputs
            .iter()
            .any(|out| out.path == "out" && out.directory),
        "{:?}",
        parts.1.outputs
    );
}

// A job whose record is gone checks the cache once: a hit replaces its row; a miss replaces it
// with a fresh restart name and records the new job, so that it can be stopped.
#[test]
fn recovers_pruned_job() {
    use aruna_core::structs::execution::workflow_run::WorkflowCacheRecord;

    // The coordinator that waited for the last job was gone when it ended.
    for (local_only, gone, ended) in [
        (false, false, Some(5)),
        (true, false, Some(5)),
        (false, true, Some(5)),
        (false, true, None),
    ] {
        let mut run = sample_run();
        run.attempts = 2;
        run.local_only = local_only;
        run.created_at_ms = 5;
        let mut start = start_task();
        start.task_id = Some(1);
        start.name = "run-1-1".into();
        start.direct_inputs.clear();
        start.staged_files.clear();
        let key = task_key_of(&start.task_key_seed);
        let old_job = JobId::from_bytes([4; 16]);
        let mut side = task_record(&run, &start, &key, RunState::Succeeded);
        side.task_id = 7;
        side.task_key = format!("{key}/run-7-1");
        side.child_job_id = Some(old_job);
        side.finished_at_ms = ended;

        let pruned_result = || match (local_only, gone) {
            (false, false) => child(Err::<Option<FamilyView>, _>(JobRouteError::Pruned)),
            (false, true) => child(Ok::<Option<FamilyView>, JobRouteError>(None)),
            (true, _) => child(Ok::<Option<JobRecord>, JobMutationError>(None)),
        };
        let now_ms = 6 + RETENTION_MS;

        // Path A: cache hit replaces the pruned task row and finishes.
        let mut hit_op = RunTaskOperation::new(run.clone(), ingress(), Box::new(start.clone()));
        hit_op.stamp(now_ms);
        hit_op.first().expect("reads stored");
        hit_op
            .next(IoResult::Values(vec![None]))
            .expect("checks side");
        hit_op
            .next(child(Ok::<_, CatalogError>(Some(side.clone()))))
            .expect("polls");
        hit_op.next(pruned_result()).expect("checks cache");
        assert_eq!(hit_op.step, TaskStep::Lookup);
        let hit = CacheHit {
            record: WorkflowCacheRecord {
                task_key: key.clone(),
                scope_namespace: format!("run:{}", run.run_id),
                exit_code: 0,
                outputs: Vec::new(),
                stdout_tail: Vec::new(),
                stderr_tail: Vec::new(),
                created_at_ms: 5,
                producer_group_id: run.group_id,
                producer_run_id: run.run_id,
                deterministic: true,
                has_secrets: false,
                storage_rules: Vec::new(),
            },
            foreign: false,
        };
        hit_op
            .next(child(Ok::<_, CatalogError>(Some(hit))))
            .expect("reuses");
        let replaced = hit_op.next(IoResult::Done).expect("replaces row");
        assert!(
            format!("{replaced:?}").contains("ReplaceTask"),
            "{replaced:?}"
        );
        assert!(matches!(hit_op.step, TaskStep::Finished(_)));

        // Path B: cache miss replaces the pruned row with a fresh restart job and records its id.
        let mut miss_op = RunTaskOperation::new(run.clone(), ingress(), Box::new(start.clone()));
        miss_op.stamp(now_ms);
        miss_op.first().expect("reads stored");
        miss_op
            .next(IoResult::Values(vec![None]))
            .expect("checks side");
        miss_op
            .next(child(Ok::<_, CatalogError>(Some(side))))
            .expect("polls");
        miss_op.next(pruned_result()).expect("checks cache");
        assert_eq!(miss_op.step, TaskStep::Lookup);
        let queued = miss_op
            .next(child(Ok::<Option<CacheHit>, CatalogError>(None)))
            .expect("replaces row");
        assert_eq!(miss_op.request.name, "run-1-1.restart1");
        let queued_text = format!("{queued:?}");
        assert!(queued_text.contains("ReplaceTask"), "{queued_text}");
        assert!(queued_text.contains("child_job_id: None"), "{queued_text}");
        let submitted = miss_op
            .next(child(Ok::<_, CatalogError>(run.clone())))
            .expect("submits fresh");
        let fresh_key = format!("{}/restart/1", child_key(run.run_id, &key, 1, 1));
        assert!(
            format!("{submitted:?}").contains(&fresh_key),
            "{submitted:?}"
        );

        // Path C: a second removal refuses retryably instead of looping.
        if gone {
            continue;
        }
        miss_op.step = TaskStep::Poll(old_job);
        miss_op.next(pruned_result()).expect("ends retryably");
        let TaskStep::Finished(finished) = &miss_op.step else {
            panic!("expected retryable end: {:?}", miss_op.step);
        };
        assert!(finished.retryable);
    }
}

// Across three starts in a row, fresh jobs advance from no mark to .restart1 and .restart2,
// and a repeated call within one start keeps the same job name and idempotency key.
#[test]
fn keeps_three_starts() {
    let mut start = start_task();
    start.task_id = Some(1);
    start.name = "run-1-1".into();
    start.direct_inputs.clear();
    start.staged_files.clear();
    let key = task_key_of(&start.task_key_seed);

    for (attempts, expected_name, suffix) in [
        (2, "run-1-1.restart1", "/restart/1"),
        (3, "run-1-1.restart2", "/restart/2"),
    ] {
        let mut run = sample_run();
        run.attempts = attempts;
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start.clone()));
        task.first().expect("reads stored");
        task.next(IoResult::Values(vec![None]))
            .expect("checks side");
        task.next(child(Ok::<Option<WorkflowTaskRecord>, CatalogError>(None)))
            .expect("looks up cache");
        assert_eq!(task.request.name, expected_name);
        task.next(child(Ok::<Option<CacheHit>, CatalogError>(None)))
            .expect("queues");
        let submitted = task
            .next(child(Ok::<_, CatalogError>(run.clone())))
            .expect("submits");
        let expected_key = format!("{}{suffix}", child_key(run.run_id, &key, 1, 1));
        assert!(
            format!("{submitted:?}").contains(&expected_key),
            "{submitted:?}"
        );

        // A repeated call within the same start keeps the stored restart name and key.
        let mut stored = task_record(&run, &start, &key, RunState::Queued);
        stored.task_key = format!("{key}/{expected_name}");
        let mut repeat = RunTaskOperation::new(run.clone(), ingress(), Box::new(start.clone()));
        repeat.first().expect("reads stored");
        let bytes = Some(stored.to_bytes().unwrap().into());
        repeat
            .next(IoResult::Values(vec![bytes]))
            .expect("looks up");
        assert_eq!(repeat.request.name, expected_name);
        repeat
            .next(child(Ok::<Option<CacheHit>, CatalogError>(None)))
            .expect("queues");
        let submitted = repeat
            .next(child(Ok::<_, CatalogError>(run.clone())))
            .expect("submits same key");
        assert!(
            format!("{submitted:?}").contains(&expected_key),
            "{submitted:?}"
        );
    }
}

// Bulk stop on a continued run also stops active side rows (including pre-change rows without
// a job name). Named cancel matches only the current start's task number, never another task
// that took over the old job name.
#[test]
fn stops_continued_tasks() {
    let mut run = sample_run();
    run.attempts = 2;
    let serving = (run.node_id, run.realm_id);
    let current_job = JobId::from_bytes([1; 16]);
    let side_job = JobId::from_bytes([2; 16]);
    let old_format_job = JobId::from_bytes([3; 16]);

    let mut current = task_record(&run, &start_task(), "k1", RunState::Running);
    current.task_id = 1;
    current.task_key = "k1/run-2-1".into();
    current.child_job_id = Some(current_job);

    let mut side = task_record(&run, &start_task(), "k2", RunState::Running);
    side.task_id = 9;
    side.task_key = "k2/run-9-1".into();
    side.child_job_id = Some(side_job);

    let mut legacy = task_record(&run, &start_task(), "k3", RunState::Running);
    legacy.task_id = 10;
    legacy.task_key = "k3".into();
    legacy.child_job_id = Some(old_format_job);

    let mut bulk = StopTasksOperation::new(run.clone(), serving, None);
    bulk.first().expect("reads current tasks");
    let read_side = bulk.next(child(Ok::<_, CatalogError>(vec![current.clone()])));
    assert_eq!(
        read_side,
        Ok(Next::Call(IoCall::child(
            super::super::RunTasksOperation::side(run.run_id)
        )))
    );
    let first_stop = bulk
        .next(child(Ok::<_, CatalogError>(vec![side, legacy])))
        .expect("cancels first");
    assert!(matches!(first_stop, Next::Call(IoCall::Child(_))));
    let second_stop = bulk
        .next(child(Ok::<Option<()>, JobRouteError>(Some(()))))
        .expect("cancels second");
    assert!(matches!(second_stop, Next::Call(IoCall::Child(_))));
    let third_stop = bulk
        .next(child(Ok::<Option<()>, JobRouteError>(Some(()))))
        .expect("cancels third");
    assert!(matches!(third_stop, Next::Call(IoCall::Child(_))));
    let done = bulk
        .next(child(Ok::<Option<()>, JobRouteError>(Some(()))))
        .expect("done");
    let Next::Done(HostRpcResult::StopOrphans { stopped }) = done else {
        panic!("expected StopOrphans, got {done:?}");
    };
    assert_eq!(stopped.len(), 3);

    // Task 1 took over old job run-2-1; Task 2 is a new job run-2-1.restart1.
    let job_two = JobId::from_bytes([4; 16]);
    let mut task_two = task_record(&run, &start_task(), "k4", RunState::Running);
    task_two.task_id = 2;
    task_two.task_key = "k4/run-2-1.restart1".into();
    task_two.child_job_id = Some(job_two);

    let mut cancel_one = StopTasksOperation::new(run.clone(), serving, Some("run-1-1".into()));
    cancel_one.first().expect("reads tasks");
    let next = cancel_one
        .next(child(Ok::<_, CatalogError>(vec![
            current.clone(),
            task_two.clone(),
        ])))
        .expect("cancels task 1");
    assert!(
        format!("{next:?}").contains(&format!("{current_job:?}")),
        "{next:?}"
    );
    assert!(matches!(
        cancel_one.next(child(Ok::<Option<()>, JobRouteError>(Some(())))),
        Ok(Next::Done(HostRpcResult::TaskCancelled { .. }))
    ));

    let mut cancel_two = StopTasksOperation::new(run.clone(), serving, Some("run-2-1".into()));
    cancel_two.first().expect("reads tasks");
    let next = cancel_two
        .next(child(Ok::<_, CatalogError>(vec![current, task_two])))
        .expect("cancels only task 2");
    assert!(
        format!("{next:?}").contains(&format!("{job_two:?}")),
        "{next:?}"
    );
    assert!(matches!(
        cancel_two.next(child(Ok::<Option<()>, JobRouteError>(Some(())))),
        Ok(Next::Done(HostRpcResult::TaskCancelled { .. }))
    ));
}

// Recorded WDL commands replace uwe's internal `/@uwe@/` work marker with the real work folder.
#[test]
fn cleans_wdl_command() {
    let run = sample_run();
    let here = "case $PWD in *[![:alnum:]._/+@%:=,-]*) uwe_here=;; *) uwe_here=$PWD/;; esac\n";
    let resolve_words = "uwe_words=()\nfor uwe_word; do uwe_words+=(\"${uwe_word//\\/@uwe@\\//$uwe_here}\"); done\n";

    // WIR-lowered WDL command wrapped in `exec "${uwe_words[@]}"`.
    let mut exec_req = start_task();
    exec_req.spec_json = serde_json::json!({
        "arguments": [
            "bash",
            "-c",
            format!("{here}{resolve_words}exec \"${{uwe_words[@]}}\"\n"),
            "uwe",
            "fastqc",
            "/@uwe@/inputs/0/reads.fq"
        ]
    });
    let stored = task_record(&run, &exec_req, "k1", RunState::Queued);
    assert_eq!(
        stored.command,
        vec!["fastqc", "/uwe/work/inputs/0/reads.fq"]
    );

    // WIR-lowered WDL `bash -c` command wrapped with `set -- "${uwe_words[@]}"`.
    let mut set_req = start_task();
    set_req.spec_json = serde_json::json!({
        "arguments": [
            "bash",
            "-c",
            format!("{here}{resolve_words}set -- \"${{uwe_words[@]}}\"\ncat \"$1\""),
            "wdl",
            "/@uwe@/inputs/0/a.txt"
        ]
    });
    let stored = task_record(&run, &set_req, "k2", RunState::Queued);
    assert_eq!(
        stored.command,
        vec![
            "bash",
            "-c",
            "cat \"$1\"",
            "wdl",
            "/uwe/work/inputs/0/a.txt"
        ]
    );

    // Direct WDL task runner that runs `sed "s|/@uwe@/|$uwe_here|g"` on staged files.
    let runner = "mkdir -p .wdl\nbash .wdl/command.sh > .wdl/stdout 2> .wdl/stderr\nstatus=$?\ncat .wdl/stdout\ncat .wdl/stderr >&2\nexit $status\n";
    let resolve_files = "for uwe_file; do\n  sed \"s|/@uwe@/|$uwe_here|g\" \"$uwe_file\" > \"$uwe_file.new\" && mv -f \"$uwe_file.new\" \"$uwe_file\" || {\n    echo \"uwe: cannot put the work folder in $uwe_file; the image needs sed and mv\" >&2\n    exit 125\n  }\ndone\nprintf '%s' \"$PWD\" > .wdl/folder\n";
    let mut direct_req = start_task();
    direct_req.spec_json = serde_json::json!({
        "arguments": [
            "bash",
            "-c",
            format!("{here}{resolve_files}{runner}"),
            "uwe",
            ".wdl/command.sh"
        ]
    });
    let stored = task_record(&run, &direct_req, "k3", RunState::Queued);
    assert_eq!(stored.command, vec!["bash", "-c", runner]);
    assert!(!stored.command.iter().any(|arg| arg.contains("/@uwe@/")));
}

// Task files below the output lie in the output bucket. When that one is split, no other node can
// write them, so the tasks run on the node of the run; with a plain bucket or one of their own they
// run anywhere.
#[test]
fn split_output_pins() {
    use aruna_ops_data::distribution::test_record::{binding, record};

    for (own, split, pinned) in [
        (false, true, true),
        (false, false, false),
        (true, true, false),
    ] {
        let mut run = sample_run();
        run.task_bucket = own.then(|| "runs-own".to_owned());
        let mut bucket = aruna_test_harness::s3::bucket_info(run.group_id, run.created_by);
        bucket.distribution = split.then(|| binding(&record(true).0, 1, 5));
        let mut task = RunTaskOperation::new(run.clone(), ingress(), Box::new(start_task()));
        let Ok(Next::Call(IoCall::Read(reads))) = task.first() else {
            panic!("the task reads its rows");
        };
        assert_eq!(reads.len(), if own { 2 } else { 3 });
        let mut rows = vec![None, None];
        rows.extend((!own).then(|| Some(bucket.to_bytes().unwrap().into())));
        task.next(IoResult::Values(rows)).unwrap();
        task.request.staged_files.clear();
        task.request.direct_inputs.clear();
        let call = format!("{:?}", task.submit().unwrap());
        let target = format!("target_node_id: Some({:?})", run.node_id);
        assert_eq!(call.contains(&target), pinned, "{own} {split}: {call}");
    }
}
