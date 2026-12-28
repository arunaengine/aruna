//! Tests how file outputs are captured, by the calls and results of their operations.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::compute::BackendError;
use aruna_core::effects::JobRecordFrame;
use aruna_core::keyspaces::REPLICATION_OBLIGATION_KEYSPACE;
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::job::family::{JobFamilyRecord, OutputSet};
use aruna_core::structs::execution::job::input::{
    InputMode, InputSelection, InputSource, OutputDestination, WORKFLOW_CONTROL_TAG,
    WORKFLOW_SECRETS_TAG, run_area_bucket,
};
use aruna_core::structs::execution::job::local::{JobErrorKind, OutputCommitIntent};
use aruna_core::structs::execution::workflow_run::{CacheScope, RunState};
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, bucket_permission_path, object_permission_path,
};
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::replication_queue::LiveObligationRecord;
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{memory_context, scan_prefix, seed_access, seed_bucket, with_blob};
use bytes::Bytes;

use super::super::attempt::stops_call;
use super::super::fixtures::{
    EPOCH, child, compute, control, fence, is_child, job, node, realm, record, spec, stops,
};
use super::*;
use crate::tests::records::Family;

const NOW: u64 = 11;
const PATH: &str = "/out/a.txt";

fn version() -> Ulid {
    Ulid::from_bytes([7; 16])
}

fn execution() -> Ulid {
    control().execution_id
}

fn other_node() -> NodeId {
    iroh::SecretKey::from_bytes(&[9; 32]).public()
}

fn output(container_path: &str, node_id: NodeId) -> OutputSelection {
    OutputSelection {
        container_path: container_path.to_string(),
        path_prefix: None,
        destination_node_id: Some(node_id),
        destination: OutputDestination::S3 {
            bucket: "out".to_string(),
            key: "a.txt".to_string(),
        },
        name: None,
        description: None,
    }
}

fn scope_of(spec: ExecutionSpec, until_stop: bool) -> CaptureScope {
    let record = record();
    CaptureScope {
        backend: "docker".to_string(),
        fence: fence(),
        run: RunIdentity::new(&spec, &record, realm(), node()),
        spec: Arc::new(spec),
        record: Arc::new(record),
        routing: NodeRouting::default(),
        until_stop,
        restrictions: None,
    }
}

fn spec_with(selection: OutputSelection) -> ExecutionSpec {
    let mut spec = spec();
    spec.file_outputs.push(selection);
    spec
}

fn capture_of(selection: OutputSelection, until_stop: bool) -> CaptureOutputsOperation {
    CaptureOutputsOperation::new(scope_of(spec_with(selection), until_stop))
}

// A run area output binds to the group's one run area bucket on the executing node, which is
// created when it is missing and reused by every later job of the group.
#[test]
fn binds_run_area() {
    let area = OutputSelection {
        container_path: PATH.to_string(),
        path_prefix: None,
        destination_node_id: None,
        destination: OutputDestination::RunArea {
            prefix: "run-1/tasks/a/work/".to_string(),
        },
        name: None,
        description: None,
    };
    let bucket = run_area_bucket(spec().group_id, node());
    let mut capture = capture_of(area.clone(), false);
    let created = capture.first();
    assert!(is_child(&created), "{created:?}");
    let exists = Err::<BucketInfo, _>(CreateBucketError::BucketAlreadyExists);
    let hint = capture.next(child(exists)).unwrap();
    let read = GetBucketOperation::new(bucket.clone());
    assert_eq!(hint, Next::Call(IoCall::child(read)));
    let missing = Err::<BucketInfo, _>(GetBucketError::NotFound);
    let reserve = capture.next(child(missing)).unwrap();
    let key = "run-1/tasks/a/work".to_string();
    assert_eq!(reserve, reserve_call(vec![(node(), bucket.clone(), key)]));

    let mut later = spec_with(area);
    later.name = Some("a later task".to_string());
    let later = CaptureOutputsOperation::new(scope_of(later, false));
    assert_eq!(later.area, Some(bucket));
    let elsewhere = run_area_bucket(spec().group_id, other_node());
    assert_ne!(later.area, Some(elsewhere));
}

fn reserve_call(destinations: Vec<(NodeId, String, String)>) -> Next<Captured> {
    let reserve = reserve_output_commits(job(), destinations, BTreeMap::new(), 0);
    Next::Call(IoCall::child(reserve))
}

fn destination() -> (NodeId, String, String) {
    (node(), "out".to_string(), "a.txt".to_string())
}

fn committed() -> AttemptControl {
    let mut reserved = control();
    reserved.output_commits.push(OutputCommitIntent {
        node_id: node(),
        bucket: "out".to_string(),
        key: "a.txt".to_string(),
        version_id: version(),
    });
    reserved
}

fn reserved(control: AttemptControl) -> IoResult {
    child(Ok::<_, JobMutationError>(control))
}

fn no_bucket() -> IoResult {
    child(Err::<BucketInfo, _>(GetBucketError::NotFound))
}

fn location() -> BackendLocation {
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "bucket".to_string(),
        backend_path: "path".to_string(),
        ulid: Ulid::from_bytes([3; 16]),
        format: StoredFormat::default(),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        staging: false,
        partial: false,
        blob_size: 3,
        hashes: HashMap::new(),
    }
}

fn put_result(replayed: bool) -> PutObjectResult {
    PutObjectResult {
        location: location(),
        version_id: version(),
        replayed,
    }
}

fn object(node_id: NodeId) -> OutputObject {
    let selection = output(PATH, node_id);
    output_object(
        &selection,
        node_id,
        "out",
        "a.txt",
        &put_result(false),
        execution(),
    )
}

fn put_call(until_stop: bool) -> IoCall {
    let selection = output(PATH, node());
    let scope = Arc::new(scope_of(spec_with(selection.clone()), until_stop));
    let ids = (version(), execution());
    let target = (node(), "out".to_string(), "a.txt".to_string());
    let put = PutOutputOperation::new(scope, selection, target, ids, Vec::new());
    IoCall::child(put)
}

/// Every put holds its own failure slot and never equals another, so their printed forms compare.
fn assert_put(next: CaptureNext, until_stop: bool) {
    let expected: CaptureNext = Ok(Next::Call(put_call(until_stop)));
    assert_eq!(format!("{next:?}"), format!("{expected:?}"));
}

/// A capture of one literal output whose commit reservation came back as `control`.
fn reserved_capture(control: AttemptControl, until_stop: bool) -> CaptureOutputsOperation {
    let mut capture = capture_of(output(PATH, node()), until_stop);
    capture.first().unwrap();
    assert_eq!(
        capture.next(no_bucket()),
        Ok(reserve_call(vec![destination()]))
    );
    capture
        .next(reserved(control))
        .expect("the reservation is accepted");
    capture
}

// A run without outputs still reserves, so a replay finds the same empty set.
#[test]
fn empty_capture_reserves() {
    let mut capture = CaptureOutputsOperation::new(scope_of(spec(), true));
    assert_eq!(capture.first(), Ok(reserve_call(Vec::new())));
    assert_eq!(
        capture.next(reserved(control())),
        Ok(Next::Done(Captured::default()))
    );
}

// A reservation that failed or belongs to a later attempt stops the capture for a retry.
#[test]
fn bad_reservation_retries() {
    let mut moved = control();
    moved.attempt_epoch = EPOCH + 1;
    let error = JobMutationError::NotFound;
    let cases = [
        (
            reserved(moved),
            "attempt fence moved during output capture".to_string(),
        ),
        (
            child(Err::<AttemptControl, _>(JobMutationError::NotFound)),
            format!("output commit reservation failed: {error}"),
        ),
    ];
    for (reply, message) in cases {
        let mut capture = CaptureOutputsOperation::new(scope_of(spec(), true));
        capture.first().unwrap();
        assert_eq!(capture.next(reply), Err(JobError::retryable(message)));
    }
}

// A wildcard is listed against the attempt, and every failed listing ends the capture.
#[test]
fn wildcard_listed_first() {
    let lost = BackendError::Unavailable("lost".to_string());
    let cases = [
        (ComputeAnswer::Stopped, capture_cancelled()),
        (ComputeAnswer::NoBackend, no_backend()),
        (
            ComputeAnswer::Outputs(Err(lost.clone())),
            output_read_error(&lost),
        ),
    ];
    for (answer, expected) in cases {
        let mut capture = capture_of(output("/out/*.txt", node()), true);
        let request = ComputeRequest::ListOutputs {
            pattern: "/out/*.txt".to_string(),
            until_stop: true,
        };
        let list = attempt_call("docker", &fence(), request);
        assert_eq!(capture.first(), Ok(Next::Call(list)));
        assert_eq!(capture.next(compute(answer)), Err(expected));
    }
}

/// The capture of a job that left `files` in the folder `/out`.
fn folder_capture(files: &[String]) -> CaptureOutputsOperation {
    let mut folder = output("/out/**", node());
    folder.path_prefix = Some("/out".to_string());
    let mut capture = capture_of(folder, false);
    capture.first().unwrap();
    let listed = ComputeAnswer::Outputs(Ok(files.to_vec()));
    let next = capture.next(compute(listed));
    assert!(next.is_ok(), "{next:?}");
    capture
}

// More results than the 1,024 a submission may declare are all kept.
#[test]
fn keeps_many_files() {
    let files: Vec<_> = (0..1_025)
        .map(|index| format!("/out/{index:05}.txt"))
        .collect();
    let capture = folder_capture(&files);
    let saved = capture
        .selections
        .iter()
        .map(|output| &output.container_path);
    assert!(saved.eq(&files));
    assert_eq!(capture.captured.excess, None);
}

// Files whose names are too long together for one output record are cut like too many files, so
// the record of the kept ones can be published.
#[test]
fn long_names_cut() {
    let files: Vec<_> = (0..9_000)
        .map(|index| format!("/out/{index:05}-{}.txt", "n".repeat(400)))
        .collect();
    let capture = folder_capture(&files);
    let kept = capture.selections.len();
    let excess = capture.captured.excess.expect("some files are missing");
    assert_eq!(excess.kind, JobErrorKind::Permanent);
    assert_eq!(
        excess.message,
        format!(
            "the job has 9000 output files, but the list of results holds at most 4 MiB, so \
             {kept} are kept: only the first ones in sorted order were saved, the others are missing"
        )
    );

    let family = Family::new([1; 32]);
    let receipt = family.receipt(&family.launch(&family.spec(), family.holder.public(), 0), 1);
    let published = |count: usize| {
        let outputs = files[..count].iter().map(|path| OutputObject {
            node_id: node(),
            bucket: "out".to_string(),
            key: format!("a.txt/{}", &path["/out/".len()..]),
            version_id: version(),
            execution_id: execution(),
            container_path: path.clone(),
            size: u64::MAX,
            digest: Some("0".repeat(64)),
        });
        let mut record = family.output(&receipt);
        record.outputs = OutputSet::canonical(outputs.collect()).unwrap();
        let record = JobFamilyRecord::Output(Box::new(record));
        JobRecordFrame::new(family.sign(&family.target, record))
    };
    assert!(published(kept).is_ok());
    assert!(published(kept + 2).is_err());
}

// Of a folder with too many files the first ones in sorted order are saved, and the error names
// the real number; a staged input in the folder does not count.
#[test]
fn captures_large_folder() {
    let mut folder = output("/out/**", node());
    folder.path_prefix = Some("/out".to_string());
    let mut spec = spec_with(folder);
    spec.inputs.push(InputSelection {
        source: InputSource::Inline { bytes: Vec::new() },
        source_node_id: None,
        dest_key: "/out/00000.txt".to_string(),
        mode: InputMode::Snapshot,
        container_path: Some("/out/00000.txt".to_string()),
        name: None,
        description: None,
    });
    let mut capture = CaptureOutputsOperation::new(scope_of(spec, false));
    capture.first().unwrap();
    let files = (0..=MAX_EXECUTION_OUTPUTS + 5).map(|index| format!("/out/{index:05}.txt"));
    let listed = ComputeAnswer::Outputs(Ok(files.rev().collect()));
    let next = capture.next(compute(listed));
    assert!(next.is_ok(), "{next:?}");
    let saved: Vec<_> = (capture.selections.iter())
        .map(|output| output.container_path.clone())
        .collect();
    let first = (1..=MAX_EXECUTION_OUTPUTS).map(|index| format!("/out/{index:05}.txt"));
    assert_eq!(saved, first.collect::<Vec<_>>());
    let Ok(Next::Done(captured)) = capture.next_output() else {
        panic!("no output is reserved yet");
    };
    let excess = captured.excess.expect("the run wrote too many files");
    assert_eq!(excess.kind, JobErrorKind::Permanent);
    let found = format!("{} output files", MAX_EXECUTION_OUTPUTS + 5);
    assert!(excess.message.contains(&found), "{excess:?}");
}

// Every declared file is opened before one is saved or the number is told: a missing one fails the
// job like any missing result, and only those that exist count.
#[test]
fn cut_result_opened() {
    let mut folder = output("/out/**", node());
    folder.path_prefix = Some("/out".to_string());
    let mut spec = spec_with(folder);
    for name in ["a", "z"] {
        let mut declared = output(&format!("/{name}/summary.txt"), node());
        declared.destination = OutputDestination::S3 {
            bucket: "out".to_string(),
            key: format!("{name}.txt"),
        };
        spec.file_outputs.push(declared);
    }
    let absent = |name: &str| {
        BackendError::InvalidSpec(format!("output path `/{name}/summary.txt` does not exist"))
    };
    // The first one is among the kept files, the second one is cut off.
    let opened = |missing: Option<&str>| {
        let mut capture = CaptureOutputsOperation::new(scope_of(spec.clone(), false));
        capture.first().unwrap();
        let files = (0..MAX_EXECUTION_OUTPUTS).map(|index| format!("/out/{index:05}.txt"));
        let mut next = capture.next(compute(ComputeAnswer::Outputs(Ok(files.collect()))));
        for name in ["a", "z"] {
            let request = ComputeRequest::FetchOutput {
                path: format!("/{name}/summary.txt"),
                until_stop: false,
            };
            let open = attempt_call("docker", &fence(), request);
            assert_eq!(next, Ok(Next::Call(open)));
            let answer = match missing == Some(name) {
                true => Err(absent(name)),
                false => Ok(OutputBody {
                    size: 3,
                    bytes: BackendStream::empty(),
                    failure: OutputFailure::default(),
                }),
            };
            next = capture.next(compute(ComputeAnswer::Output(answer)));
            if missing == Some(name) {
                break;
            }
        }
        (capture, next)
    };
    for name in ["a", "z"] {
        let (_, failed) = opened(Some(name));
        assert_eq!(failed, Err(output_read_error(&absent(name))));
    }

    let (capture, next) = opened(None);
    let read = GetBucketOperation::new("out".to_string());
    assert_eq!(next, Ok(Next::Call(IoCall::child(read))));
    let excess = capture.captured.excess.expect("some files are missing");
    let found = format!("{} output files", MAX_EXECUTION_OUTPUTS + 2);
    assert!(excess.message.contains(&found), "{excess:?}");
}

/// The capture of a step whose control folder holds the files `control`, and its turn after that
/// folder was listed.
fn step_capture(control: &[&str]) -> (CaptureOutputsOperation, CaptureNext) {
    tagged_capture(control, &[])
}

fn tagged_capture(control: &[&str], tags: &[&str]) -> (CaptureOutputsOperation, CaptureNext) {
    let folder = |name: &str| OutputSelection {
        path_prefix: Some(format!("/uwe/{name}")),
        ..output(&format!("/uwe/{name}/**"), node())
    };
    let mut spec = spec_with(folder("control"));
    spec.file_outputs.push(folder("work"));
    let tag = "/uwe/control".to_string();
    spec.tags.insert(WORKFLOW_CONTROL_TAG.to_string(), tag);
    let tags = tags.iter().map(|tag| (tag.to_string(), "{}".to_string()));
    spec.tags.extend(tags);
    let mut capture = CaptureOutputsOperation::new(scope_of(spec, false));
    capture.first().unwrap();
    let listed = control.iter().map(|name| format!("/uwe/control/{name}"));
    let next = capture.next(compute(ComputeAnswer::Outputs(Ok(listed.collect()))));
    (capture, next)
}

/// Answers the open and the read of the step's control file `name` with `text`.
fn answer_control(capture: &mut CaptureOutputsOperation, text: &str) -> CaptureNext {
    let body = OutputBody {
        size: text.len() as u64,
        bytes: BackendStream::empty(),
        failure: OutputFailure::default(),
    };
    capture.next(compute(ComputeAnswer::Output(Ok(body))))?;
    let bytes = Ok(text.as_bytes().to_vec());
    let read = Event::Blob(Box::new(BlobEvent::StreamCollected { bytes }));
    capture.next(IoResult::Event(Box::new(read)))
}

fn control_call(name: &str) -> CaptureNext {
    let request = ComputeRequest::FetchOutput {
        path: format!("/uwe/control/{name}"),
        until_stop: false,
    };
    Ok(Next::Call(attempt_call("docker", &fence(), request)))
}

/// More temporary files than a job keeps.
const TEMPORARY: usize = MAX_EXECUTION_OUTPUTS + 76;

/// The work files a step saves of its results and of its temporary files.
fn step_saves(capture: &mut CaptureOutputsOperation) -> Vec<String> {
    let results = ["out.txt", "plots/deep/a.png", "sub/b.txt", "sub/b.txt.log"];
    let files = results.into_iter().map(str::to_string);
    let files = files.chain((0..TEMPORARY).map(|index| format!("tmp/{index:05}")));
    let listed = files.map(|name| format!("/uwe/work/{name}")).collect();
    let next = capture.next(compute(ComputeAnswer::Outputs(Ok(listed))));
    assert!(next.is_ok(), "{next:?}");
    let saved = capture
        .selections
        .iter()
        .map(|output| &output.container_path);
    (saved.filter(|path| path.starts_with("/uwe/work/")).cloned()).collect()
}

// A step that succeeded saves the files and folders its manifest names, never its other files.
#[test]
fn step_saves_results() {
    let control = ["exit", "manifest"];
    let (mut capture, first) = step_capture(&control);
    assert_eq!(first, control_call("exit"));
    assert_eq!(
        answer_control(&mut capture, "0\n"),
        control_call("manifest")
    );
    let manifest = "file out.txt\nfile sub//b.txt\ndirectory plots\nfile /data/x\nfile ../y\n";
    answer_control(&mut capture, manifest).unwrap();
    assert_eq!(
        step_saves(&mut capture),
        [
            "/uwe/work/out.txt",
            "/uwe/work/plots/deep/a.png",
            "/uwe/work/sub/b.txt"
        ]
    );
    assert_eq!(capture.captured.excess, None);

    // A manifest that names the work folder itself names every file.
    let (mut whole, _) = step_capture(&control);
    answer_control(&mut whole, "0\n").unwrap();
    answer_control(&mut whole, "directory .\n").unwrap();
    assert_eq!(step_saves(&mut whole).len(), MAX_EXECUTION_OUTPUTS - 2);
    // One without a result saves nothing.
    let (mut none, _) = step_capture(&control);
    answer_control(&mut none, "0\n").unwrap();
    answer_control(&mut none, "").unwrap();
    assert!(step_saves(&mut none).is_empty());
}

// A staged input that a step names as its result is saved as the step left it, beside a new file.
// One that it does not name stays out, and so do all of a step that failed.
#[test]
fn named_inputs_saved() {
    let paths = ["in/ref.fa", "in/x.bam", "in/x.bam.bai"];
    for (code, manifest, expected) in [
        ("0\n", "file in/x.bam\nfile in/x.bam.bai\n", &paths[1..]),
        ("0\n", "directory in\n", &paths[..]),
        ("0\n", "directory .\n", &paths[..]),
        ("0\n", "file in/x.bam.bai\n", &paths[2..]),
        ("1\n", "file in/x.bam\n", &paths[2..]),
    ] {
        let (mut capture, _) = step_capture(&["exit", "manifest"]);
        let scope = Arc::get_mut(&mut capture.scope).expect("the only owner");
        for path in &paths[..2] {
            let mut input = spec_with_input().inputs.remove(0);
            input.container_path = Some(format!("/uwe/work/{path}"));
            Arc::make_mut(&mut scope.spec).inputs.push(input);
        }
        answer_control(&mut capture, code).unwrap();
        if code == "0\n" {
            answer_control(&mut capture, manifest).unwrap();
        }
        let listed = paths.map(|path| format!("/uwe/work/{path}")).to_vec();
        capture
            .next(compute(ComputeAnswer::Outputs(Ok(listed))))
            .unwrap();
        let saved: Vec<_> = (capture.selections.iter())
            .filter_map(|output| output.container_path.strip_prefix("/uwe/work/"))
            .collect();
        assert_eq!(saved, expected, "{code}{manifest}");
    }
}

// A step that failed keeps the first files of its whole work folder. So does one without an exit
// file, which is never fetched, as some backends answer a missing file like an outage.
#[test]
fn failed_step_kept() {
    for control in [["exit", "manifest"], ["stderr", "stdout"]] {
        let (mut capture, first) = step_capture(&control);
        match control.contains(&"exit") {
            true => drop(answer_control(&mut capture, "3\n").unwrap()),
            false => assert_ne!(first, control_call("exit")),
        }
        let saved = step_saves(&mut capture);
        assert_eq!(saved.len(), MAX_EXECUTION_OUTPUTS - 2);
        assert_eq!(saved[4], "/uwe/work/tmp/00000");
        let excess = capture.captured.excess.expect("some files are missing");
        let found = format!("{} output files", TEMPORARY + 6);
        assert!(excess.message.contains(&found), "{excess:?}");
    }
    let lost = BackendError::Unavailable("lost".to_string());
    let (mut capture, _) = step_capture(&["exit"]);
    let answer = compute(ComputeAnswer::Output(Err(lost.clone())));
    assert_eq!(capture.next(answer), Err(output_read_error(&lost)));
}

// The work folder of a step with secrets may hold their values, so only its results are saved.
#[test]
fn failed_secrets_dropped() {
    for (code, saved) in [(Some("3\n"), 0), (Some("0\n"), 1), (None, 0)] {
        let control = [if code.is_some() { "exit" } else { "stderr" }, "manifest"];
        let (mut capture, _) = tagged_capture(&control, &[WORKFLOW_SECRETS_TAG]);
        if let Some(code) = code {
            answer_control(&mut capture, code).unwrap();
        }
        if saved > 0 {
            answer_control(&mut capture, "file out.txt\n").unwrap();
        }
        assert_eq!(step_saves(&mut capture).len(), saved, "{code:?}");
    }
}

// A result folder at an absolute path is copied below the control folder, before the logs in order.
#[test]
fn logs_outlast_folders() {
    let copied: Vec<_> = (0..TEMPORARY)
        .map(|index| format!("root/{index:05}"))
        .collect();
    let mut control: Vec<_> = copied.iter().map(String::as_str).collect();
    control.extend(["stderr", "stdout"]);
    let (mut capture, _) = step_capture(&control);
    step_saves(&mut capture);
    let kept = |name: &str| {
        let path = format!("/uwe/control/{name}");
        (capture.selections.iter()).any(|output| output.container_path == path)
    };
    assert_eq!(capture.selections.len(), MAX_EXECUTION_OUTPUTS);
    assert!(kept("stderr") && kept("stdout") && kept("root/00000"));
}

// A local destination's bucket is read for its hint; a remote one has none here.
#[test]
fn only_local_hinted() {
    let mut local = capture_of(output(PATH, node()), true);
    let read = GetBucketOperation::new("out".to_string());
    assert_eq!(local.first(), Ok(Next::Call(IoCall::child(read))));
    let mut remote = capture_of(output(PATH, other_node()), true);
    let target = (other_node(), "out".to_string(), "a.txt".to_string());
    assert_eq!(remote.first(), Ok(reserve_call(vec![target])));
}

// A job stop is checked before every put, and the finished put is collected.
#[test]
fn stop_checked_first() {
    let mut stopped = reserved_capture(committed(), true);
    assert_eq!(stopped.step, CaptureStep::Stops);
    assert_eq!(stopped.next(stops(true)), Err(capture_cancelled()));
    let mut running = reserved_capture(committed(), true);
    assert_put(running.next(stops(false)), true);
    let put = child(Ok::<_, JobError>(object(node())));
    let captured = Captured {
        outputs: vec![object(node())],
        excess: None,
    };
    assert_eq!(running.next(put), Ok(Next::Done(captured)));
}

// The stop check itself asks the job's host.
#[test]
fn stop_asks_host() {
    let mut capture = capture_of(output(PATH, node()), true);
    capture.first().unwrap();
    capture.next(no_bucket()).unwrap();
    assert_eq!(
        capture.next(reserved(committed())),
        Ok(Next::Call(stops_call()))
    );
}

// The cancel path captures what finished, so it never checks for a stop.
#[test]
fn cancel_capture_continues() {
    let mut capture = capture_of(output(PATH, node()), false);
    capture.first().unwrap();
    capture.next(no_bucket()).unwrap();
    assert_put(capture.next(reserved(committed())), false);
}

// An output without its reserved version is never written under another one.
#[test]
fn lost_commit_retries() {
    let mut capture = reserved_capture(control(), true);
    assert_eq!(
        capture.next(stops(false)),
        Err(JobError::retryable("output commit reservation lost"))
    );
}

fn spec_with_input() -> ExecutionSpec {
    let mut spec = spec();
    spec.inputs.push(InputSelection {
        source: InputSource::S3 {
            bucket: "in".to_string(),
            key: "a.txt".to_string(),
            version_id: None,
        },
        source_node_id: None,
        dest_key: "a.txt".to_string(),
        mode: InputMode::Snapshot,
        container_path: Some("/in/a.txt".to_string()),
        name: None,
        description: None,
    });
    spec
}

// Only a device may lack captured inputs: a realm node must not guess their refs.
#[test]
fn uncaptured_needs_device() {
    let start = || {
        let mut capture = CaptureOutputsOperation::new(scope_of(spec_with_input(), true));
        capture.first().unwrap();
        let role = LocalUserOperation::new(realm());
        assert_eq!(
            capture.next(reserved(control())),
            Ok(Next::Call(IoCall::child(role)))
        );
        capture
    };
    let device = child(Ok::<_, IoError>(true));
    assert_eq!(start().next(device), Ok(Next::Done(Captured::default())));
    let refused = JobError::permanent("input `a.txt` has no captured inputs to inherit refs from");
    for reply in [
        child(Ok::<_, IoError>(false)),
        child(Err::<bool, _>(IoError::Unfinished)),
    ] {
        assert_eq!(start().next(reply), Err(refused.clone()));
    }
}

fn put_to(destination_node: NodeId) -> PutOutputOperation {
    let selection = output(PATH, destination_node);
    let scope = Arc::new(scope_of(spec_with(selection.clone()), true));
    let ids = (version(), execution());
    let target = (destination_node, "out".to_string(), "a.txt".to_string());
    let mut put = PutOutputOperation::new(scope, selection, target, ids, Vec::new());
    put.stamp(NOW);
    put
}

fn bucket_info(group_id: Ulid) -> BucketInfo {
    BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH + Duration::from_millis(NOW),
        created_by: record().created_by,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    }
}

fn read_config() -> Next<OutputObject> {
    Next::Call(IoCall::child(GetConfigOperation::new(realm())))
}

/// A local put that has passed its first call and waits at `step`.
fn put_at(step: PutStep) -> PutOutputOperation {
    let mut put = put_to(node());
    put.first().unwrap();
    put.step = step;
    put
}

/// The write check of the local destination object, for the run's creator as an S3 put.
fn access_call() -> Next<OutputObject> {
    let scope = scope_of(spec_with(output(PATH, node())), true);
    let writer = OutputWriter {
        auth: scope.auth(),
        extras: PolicyRequestExtras::operation("s3.PutObject"),
    };
    let place = (spec().group_id, node());
    let check = OutputAccessOperation::new(Some(writer), place, "out").with_key("a.txt");
    Next::Call(IoCall::child(check))
}

// A destination bucket of another group, which the check answers as absent, is refused for good
// before any byte moves.
#[test]
fn foreign_bucket_refused() {
    let mut put = put_to(node());
    assert_eq!(put.first(), Ok(access_call()));
    let foreign = OutputAccessError::NotFound("out".to_string());
    assert_eq!(
        put.next(child(Err::<BucketInfo, _>(foreign))),
        Err(JobError::permanent(
            "output bucket lookup failed: Bucket not found"
        ))
    );
}

// The creator needs write permission on the exact destination object when it is written, and a
// request policy that refuses it, also one added after the submission, fails the output.
#[test]
fn write_permission_checked() {
    use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};
    let policy = PolicyEnforcementError::Denied {
        name: "no-out-writes".to_string(),
        reason: "denied".to_string(),
    };
    let path = "/out/a.txt".to_string();
    for source in [
        AuthorizeError::PermissionDenied,
        AuthorizeError::Policy(policy),
    ] {
        let mut put = put_at(PutStep::Access);
        let denied = OutputAccessError::Denied {
            bucket: "out".to_string(),
            path: path.clone(),
            source,
        };
        assert_eq!(
            put.next(child(Err::<BucketInfo, _>(denied))),
            Err(JobError::permanent("output out/a.txt access denied"))
        );
    }
    let unread = PolicyEnforcementError::Unavailable("unread".to_string());
    let source = AuthorizeError::Policy(unread);
    let failed = OutputAccessError::Check { path, source };
    let retried = put_at(PutStep::Access).next(child(Err::<BucketInfo, _>(failed)));
    let message = "output authorization failed: policy state unavailable: unread";
    assert_eq!(retried, Err(JobError::retryable(message)));
    let mut allowed = put_at(PutStep::Access);
    let granted = child(Ok::<_, OutputAccessError>(bucket_info(spec().group_id)));
    assert_eq!(allowed.next(granted), Ok(read_config()));
}

// An output for another node goes to a staging bucket, which may already exist.
#[test]
fn remote_output_staged() {
    let mut put = put_to(other_node());
    let info = bucket_info(spec().group_id);
    let create = CreateBucketOperation::new(output_stage_bucket(&record()), info);
    assert_eq!(put.first(), Ok(Next::Call(IoCall::child(create))));
    assert_eq!(put.write_key, version().to_string());
    let exists = child(Err::<BucketInfo, _>(CreateBucketError::BucketAlreadyExists));
    assert_eq!(put.next(exists), Ok(read_config()));
}

// The output is opened under the stop rule of the capture.
#[test]
fn output_fetch_requested() {
    let request = ComputeRequest::FetchOutput {
        path: PATH.to_string(),
        until_stop: true,
    };
    let fetch = attempt_call("docker", &fence(), request);
    assert_eq!(put_at(PutStep::Fetch).fetch(), Ok(Next::Call(fetch)));
}

// Every failed fetch ends the put with the error of its cause.
#[test]
fn failed_fetch_classified() {
    let lost = BackendError::Unavailable("lost".to_string());
    let cases = [
        (ComputeAnswer::Stopped, capture_cancelled()),
        (ComputeAnswer::NoBackend, no_backend()),
        (
            ComputeAnswer::Output(Err(lost.clone())),
            output_read_error(&lost),
        ),
    ];
    for (answer, expected) in cases {
        let mut put = put_at(PutStep::Fetch);
        assert_eq!(put.next(compute(answer)), Err(expected));
    }
}

// An opened output keeps its size and stream for the write.
#[test]
fn opened_output_kept() {
    let mut put = put_at(PutStep::Fetch);
    let body = OutputBody {
        size: 3,
        bytes: BackendStream(Box::pin(futures_util::stream::empty())),
        failure: OutputFailure::default(),
    };
    let opened = compute(ComputeAnswer::Output(Ok(body)));
    assert!(is_child(&put.next(opened)));
    assert_eq!(put.size, 3);
    assert!(put.body.is_some());
}

// A failure of the container's stream decides over the put error it caused.
#[test]
fn stream_failure_decides() {
    let lost = BackendError::Unavailable("lost".to_string());
    let mut broken = put_at(PutStep::Put);
    broken.failure.record(lost.clone());
    let failed = child(Err::<PutObjectResult, _>(PutObjectError::Unmapped));
    assert_eq!(broken.next(failed), Err(output_read_error(&lost)));
    let mut plain = put_at(PutStep::Put);
    let failed = child(Err::<PutObjectResult, _>(PutObjectError::Unmapped));
    assert_eq!(
        plain.next(failed),
        Err(put_object_error("output write", PutObjectError::Unmapped))
    );
}

// A new local version is announced; announcing is best effort.
#[test]
fn new_put_announced() {
    let mut put = put_at(PutStep::Put);
    put.size = 3;
    let scope = put.scope.clone();
    let announce = CompletePutOperation::new(CompletePutInput {
        realm_id: realm(),
        node_id: node(),
        auth: scope.auth(),
        group_id: spec().group_id,
        bucket: "out".to_string(),
        key: "a.txt".to_string(),
        version_id: version(),
        size_bytes: 3,
    });
    let written = child(Ok::<_, PutObjectError>(put_result(false)));
    assert_eq!(put.next(written), Ok(Next::Call(IoCall::child(announce))));
    let failed = child(Err::<(), _>(IoError::Unfinished));
    assert_eq!(put.next(failed), Ok(Next::Done(object(node()))));
}

// A replayed put was announced by the capture that committed it.
#[test]
fn replayed_put_ends() {
    let mut put = put_at(PutStep::Put);
    let replayed = child(Ok::<_, PutObjectError>(put_result(true)));
    assert_eq!(put.next(replayed), Ok(Next::Done(object(node()))));
}

// A staged copy is authorized for its way to the destination node.
#[test]
fn staged_put_authorized() {
    let mut put = put_to(other_node());
    put.first().unwrap();
    put.step = PutStep::Put;
    let scope = put.scope.clone();
    let source = SourceAuthOperation::new(scope.auth(), spec().group_id, record().owner_node_id);
    let written = child(Ok::<_, PutObjectError>(put_result(false)));
    assert_eq!(put.next(written), Ok(Next::Call(IoCall::child(source))));
}

// The staged copy and its bucket go away; both may be gone already, and a file of an earlier try
// may still lie there.
#[test]
fn staging_removed_after() {
    let mut put = put_to(other_node());
    put.first().unwrap();
    put.result = Some(put_result(false));
    put.step = PutStep::DeleteCopy;
    let gone = child(Err::<DeleteObjectResult, _>(
        DeleteObjectError::NoSuchVersion,
    ));
    let bucket = DeleteBucketOperation::new(put.write_bucket.clone());
    assert_eq!(put.next(gone), Ok(Next::Call(IoCall::child(bucket))));
    for left in [DeleteBucketError::NotFound, DeleteBucketError::NotEmpty] {
        (put.step, put.result) = (PutStep::DeleteStage, Some(put_result(false)));
        let left = child(Err::<(), _>(left));
        assert_eq!(put.next(left), Ok(Next::Done(object(other_node()))));
    }
}

// Outputs of tasks that end together may conflict at their node, which a new copy passes.
#[test]
fn conflicting_copy_repeated() {
    let mut put = put_to(other_node());
    put.first().unwrap();
    put.result = Some(put_result(false));
    let failed = |reason: String| {
        child(Ok::<_, ReplicateScopeError>(ReplicateScopeResult {
            failed: 1,
            last_error: Some(reason),
            ..Default::default()
        }))
    };
    let conflict = format!(
        "Replication rejected: {}",
        StorageError::TransactionConflict
    );
    for _ in 0..COPY_CONFLICTS {
        put.step = PutStep::Replicate;
        assert!(is_child(&put.next(failed(conflict.clone()))));
        assert_eq!(put.step, PutStep::Source);
    }
    for (conflicts, reason) in [(COPY_CONFLICTS, conflict), (0, "no space".to_string())] {
        (put.step, put.conflicts) = (PutStep::Replicate, conflicts);
        let message = format!("output copy failed: {reason}");
        assert_eq!(put.next(failed(reason)), Err(JobError::retryable(message)));
    }
}

fn run_id() -> Ulid {
    Ulid::from_bytes([8; 16])
}

/// A child of the workflow run `run_id()`, pinned to this node when `pinned`.
fn workflow_spec(pinned: bool) -> ExecutionSpec {
    let (mut spec, run) = (spec_with(output(PATH, node())), run_id().to_string());
    spec.tags.insert(WORKFLOW_RUN_TAG.to_string(), run);
    spec.target_node_id = pinned.then(node);
    spec
}

/// The run's own record on this node, started with `restrictions`.
fn run_record(restrictions: Option<Vec<PathRestriction>>) -> WorkflowRunRecord {
    WorkflowRunRecord {
        run_id: run_id(),
        realm_id: realm(),
        group_id: spec().group_id,
        workflow_id: Ulid::from_bytes([9; 16]),
        workflow_name: "hello".to_string(),
        version: 1,
        lineage: run_id(),
        state: RunState::Running,
        node_id: node(),
        created_by: record().created_by,
        created_at_ms: 1,
        finished_at_ms: None,
        error: None,
        values_json: "{}".to_string(),
        inputs_json: None,
        output: None,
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
        cache_scope: CacheScope::Run,
        placement_site: None,
        protected: false,
        started_at_ms: None,
        secrets: BTreeMap::new(),
        path_restrictions: restrictions,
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

fn run_row(record: &WorkflowRunRecord) -> IoResult {
    IoResult::Values(vec![Some(record.to_bytes().unwrap().into())])
}

/// A capture of a child of the workflow run `run_id()` that `creator` started.
fn workflow_capture(pinned: bool, creator: UserId) -> CaptureOutputsOperation {
    let mut scope = scope_of(workflow_spec(pinned), true);
    let mut job = record();
    job.created_by = creator;
    scope.run = RunIdentity::new(&scope.spec, &job, realm(), node());
    scope.record = Arc::new(job);
    CaptureOutputsOperation::new(scope)
}

/// A capture of the pinned child, driven to the read of its run record after the reservation.
fn pinned_capture(creator: UserId) -> CaptureOutputsOperation {
    let mut capture = workflow_capture(true, creator);
    capture.first().unwrap();
    capture.next(no_bucket()).unwrap();
    let read = IoCall::Read(vec![(WORKFLOW_RUN_KEYSPACE, run_key(run_id()))]);
    assert_eq!(capture.next(reserved(committed())), Ok(Next::Call(read)));
    capture
}

/// The local put of the capture's one output.
fn local_put(capture: &CaptureOutputsOperation) -> PutOutputOperation {
    let (scope, ids) = (capture.scope.clone(), (version(), execution()));
    PutOutputOperation::new(scope, output(PATH, node()), destination(), ids, Vec::new())
}

/// The printed write of a put past its write check, which names its replication writer.
fn printed_write(put: &mut PutOutputOperation) -> String {
    put.size = 3;
    put.body = Some(OutputBody {
        size: 3,
        bytes: BackendStream(Box::pin(futures_util::stream::empty())),
        failure: OutputFailure::default(),
    });
    let routing = RoutingSnapshot::single(spec().group_id);
    format!("{:?}", put.put(routing, None))
}

/// A store with a blob backend and the output bucket, whose group owner may write the group's
/// data on every node.
async fn sync_context(root: &std::path::Path) -> (DriverContext, UserId) {
    let context = with_blob(&memory_context(), root).await;
    let group = spec().group_id;
    let closed = bucket_permission_path(realm(), group, node(), "closed");
    let owner = seed_access(&context, (realm(), group, node()), &closed).await;
    seed_bucket(&context, "out", group, owner.user_id, Vec::new()).await;
    (context, owner.user_id)
}

/// Writes the put's output on `context` and answers the writer its replication obligation
/// stores, which a sync of the output presents to the destination.
async fn stored_writer(context: &DriverContext, put: &mut PutOutputOperation) -> AuthContext {
    put.size = 3;
    put.body = Some(OutputBody {
        size: 3,
        bytes: BackendStream::once(Bytes::from_static(b"abc")),
        failure: OutputFailure::default(),
    });
    let routing = RoutingSnapshot::single(spec().group_id);
    let Ok(Next::Call(call)) = put.put(routing, None) else {
        panic!("the capture writes its output");
    };
    let written = drive(PutCall(Some(call)), context).await;
    assert!(written.is_ok(), "{written:?}");
    let space = REPLICATION_OBLIGATION_KEYSPACE;
    let rows = scan_prefix(&context.storage_handle, space, &[]).await;
    assert_eq!(rows.len(), 1, "one replication obligation");
    LiveObligationRecord::from_bytes(&rows[0].1)
        .unwrap()
        .auth_context
}

/// Whether a sync destination on `node_id` admits `writer` for the output, by the authorization
/// it runs for the writer of every incoming version.
async fn destination_allows(
    context: &DriverContext,
    writer: &AuthContext,
    node_id: NodeId,
) -> bool {
    let path = object_permission_path(realm(), spec().group_id, node_id, "out", "a.txt");
    let extras = PolicyRequestExtras::operation("s3.PutObject");
    let write = &Permission::WRITE;
    let check = AuthorizeOperation::new(writer.realm_id, writer, &path, write, extras);
    match drive(check, context).await {
        Ok(()) => true,
        Err(aruna_ops_identity::auth::error::AuthorizeError::PermissionDenied) => false,
        Err(error) => panic!("the destination decides: {error:?}"),
    }
}

/// Runs the one call a put made, as the runner runs it for the capture.
#[derive(Debug, PartialEq)]
struct PutCall(Option<IoCall>);

impl Operation for PutCall {
    type Output = PutObjectResult;
    type Error = JobError;

    fn first(&mut self) -> Result<Next<PutObjectResult>, JobError> {
        Ok(Next::Call(self.0.take().ok_or(IoError::Unfinished)?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PutObjectResult>, JobError> {
        let written = result.child::<PutObjectResult, PutObjectError>()?;
        let written = written.map_err(|error| JobError::permanent(error.to_string()))?;
        Ok(Next::Done(written))
    }
}

// A pinned workflow child's put stores its replication obligation with the run's restricted
// writer, and the check a sync destination runs on that stored writer refuses another node.
#[tokio::test]
async fn restricted_sync_denied() {
    let dir = tempfile::tempdir().unwrap();
    let (context, owner) = sync_context(dir.path()).await;
    let group = spec().group_id;
    let bucket = bucket_permission_path(realm(), group, node(), "out");
    let restrictions = vec![PathRestriction {
        pattern: format!("{bucket}/**"),
        permission: Permission::WRITE,
    }];
    let mut capture = pinned_capture(owner);
    let mut run = run_record(Some(restrictions.clone()));
    run.created_by = owner;
    assert_eq!(capture.next(run_row(&run)), Ok(Next::Call(stops_call())));
    let writer = capture.scope.auth();
    assert_eq!(writer.path_restrictions.as_ref(), Some(&restrictions));
    let output_writer = OutputWriter {
        auth: writer.clone(),
        extras: PolicyRequestExtras::operation("s3.PutObject"),
    };
    let check = OutputAccessOperation::new(Some(output_writer), (group, node()), "out");
    let check = Next::Call(IoCall::child(check.with_key("a.txt")));
    let mut put = local_put(&capture);
    assert_eq!(put.first(), Ok(check));
    let stored = stored_writer(&context, &mut put).await;
    assert_eq!(stored, writer);
    assert!(destination_allows(&context, &stored, node()).await);
    assert!(!destination_allows(&context, &stored, other_node()).await);
    let announce = CompletePutOperation::new(CompletePutInput {
        realm_id: realm(),
        node_id: node(),
        auth: writer.clone(),
        group_id: group,
        bucket: "out".to_string(),
        key: "a.txt".to_string(),
        version_id: version(),
        size_bytes: 3,
    });
    let written = child(Ok::<_, PutObjectError>(put_result(false)));
    assert_eq!(put.next(written), Ok(Next::Call(IoCall::child(announce))));
}

// The unpinned child of an unrestricted run reads no run record, and its obligation stores the
// unrestricted creator, whom a sync destination on another node admits as before.
#[tokio::test]
async fn open_sync_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let (context, owner) = sync_context(dir.path()).await;
    let mut capture = workflow_capture(false, owner);
    capture.first().unwrap();
    capture.next(no_bucket()).unwrap();
    assert_eq!(
        capture.next(reserved(committed())),
        Ok(Next::Call(stops_call()))
    );
    let mut put = local_put(&capture);
    put.first().unwrap();
    let stored = stored_writer(&context, &mut put).await;
    assert_eq!(stored, capture.scope.auth());
    assert_eq!(stored.path_restrictions, None);
    assert!(destination_allows(&context, &stored, other_node()).await);
}

// A pinned child whose run record is missing, names another creator or is the copy of a run on
// another node fails for good instead of writing without the creator's restrictions.
#[test]
fn foreign_run_refused() {
    let mut foreign = run_record(None);
    foreign.created_by = UserId::local(Ulid::from_bytes([7; 16]), realm());
    let mut replica = run_record(None);
    replica.node_id = other_node();
    let missing = "the workflow run of the task is missing";
    let refused = "the task does not belong to a workflow run of this node";
    let cases = [
        (IoResult::Values(vec![None]), missing),
        (run_row(&foreign), refused),
        (run_row(&replica), refused),
    ];
    for (row, message) in cases {
        let mut capture = pinned_capture(record().created_by);
        assert_eq!(capture.next(row), Err(JobError::permanent(message)));
    }
}

// A workflow task's file in its run's internal area journals no upload, so an automation on the
// output prefix fires only for the delivered file, which journals as before.
#[test]
fn area_skips_journal() {
    let scope = Arc::new(scope_of(workflow_spec(false), true));
    let cases = [
        ("hello/.uwe/runs/run/tasks/a/work/x.csv", false),
        ("hello/x.csv", true),
    ];
    for (key, journal) in cases {
        let (selection, ids) = (output(PATH, node()), (version(), execution()));
        let target = (node(), "out".to_string(), key.to_string());
        let mut put = PutOutputOperation::new(scope.clone(), selection, target, ids, Vec::new());
        put.first().unwrap();
        let (printed, expected) = (printed_write(&mut put), format!("journal: {journal}"));
        assert!(printed.contains(&expected), "{printed}");
    }
}

// Output capture keeps the job record's stored session for request policies.
#[test]
fn capture_keeps_session() {
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
    let mut scope = scope_of(spec(), true);
    let session = Some(SessionRef {
        sid: "sess-1".to_string(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    });
    Arc::make_mut(&mut scope.record).session = session.clone();
    assert_eq!(scope.auth().session, session);
}
