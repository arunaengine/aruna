//! Tests the Apptainer executor: cgroup limits, workspace cleanup, attempts and status reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::compute::{AttemptRef, NOBODY, TaskInput};
use aruna_core::structs::execution::job::family::EffectiveResources;
use tempfile::tempdir;

#[tokio::test]
async fn hanging_inspect_ends() {
    // An inspection that never answers must not keep the lock of its image.
    let hanging = || {
        let mut command = TokioCommand::new("sleep");
        command.arg("3600");
        command
    };
    let cancel = CancellationToken::new();
    let late = bounded_output(hanging(), Duration::ZERO, &cancel).await;
    assert!(matches!(late, Err(BackendError::Timeout(_))));
    cancel.cancel();
    let stopped = bounded_output(hanging(), Duration::from_secs(3600), &cancel).await;
    assert!(matches!(stopped, Err(BackendError::Cancelled)));
}

#[tokio::test]
async fn absent_cleanup_passes() {
    let root = tempdir().unwrap();
    let backend = ApptainerBackend::with_config(ApptainerConfig {
        state_root: root.path().join("state"),
        sif_cache: root.path().join("cache"),
        cgroup_root: root.path().join("cgroup"),
        stop_grace: Duration::from_secs(1),
        pull_deadline: Duration::from_secs(30),
        ..Default::default()
    })
    .unwrap();
    let context = FenceContext {
        attempt: AttemptRef::new("job", 1),
        attempt_epoch: 1,
        controller_generation: 1,
    };

    backend.cleanup(&context).await.unwrap();
}

async fn launch_record(config: ApptainerConfig, spec: &TaskSpec) -> Result<LaunchRecord, String> {
    let backend = ApptainerBackend::with_config(config).map_err(|error| error.to_string())?;
    let context = FenceContext {
        attempt: AttemptRef::new("job", 1),
        attempt_epoch: 1,
        controller_generation: 1,
    };
    let metadata = OciMetadata {
        entrypoint: vec!["/bin/true".to_string()],
        command: Vec::new(),
    };
    let guard = backend
        .state
        .control(&context)
        .map_err(|error| error.to_string())?;
    let (_guard, directory) = backend
        .prepare_attempt(guard, &context, spec, PathBuf::from("/image.sif"), metadata)
        .await
        .map_err(|error| error.to_string())?;
    read_json(&directory.join("launch.json")).map_err(|error| error.to_string())
}

#[tokio::test]
async fn binds_final_folder() {
    // The staging folder is renamed before the job starts, so a bind must name the new folder.
    let root = tempdir().unwrap();
    let config = ApptainerConfig {
        state_root: root.path().join("state"),
        sif_cache: root.path().join("cache"),
        cgroup_root: root.path().join("cgroup"),
        ..Default::default()
    };
    let mut spec = TaskSpec::new(AttemptRef::new("job", 1), "alpine");
    spec.inputs = vec![TaskInput::from_bytes("/in/data.txt", b"data".to_vec())];
    spec.output_paths = vec!["/out/result.txt".to_string()];

    let record = launch_record(config, &spec).await.expect("prepared");
    let bound: Vec<_> = (record.binds.iter())
        .map(|bind| (bind.container.to_str().unwrap(), bind.host.exists()))
        .collect();
    assert_eq!(bound, [("/in/data.txt", true), ("/out", true)]);
}

#[tokio::test]
async fn reaches_deep_socket() {
    // The path of an attempt is longer than the address of a socket may be.
    let root = tempdir().unwrap();
    let backend = test_backend(&root.path().join("s".repeat(120)));
    let context = FenceContext {
        attempt: AttemptRef::new("job", 1),
        attempt_epoch: 1,
        controller_generation: 1,
    };
    let mut spec = TaskSpec::new(context.attempt.clone(), "alpine");
    spec.session = true;
    spec.workdir = Some("/work".to_string());
    let guard = backend.state.control(&context).unwrap();
    let metadata = OciMetadata {
        entrypoint: vec!["/bin/true".to_string()],
        command: Vec::new(),
    };
    let (_guard, directory) = backend
        .prepare_attempt(
            guard,
            &context,
            &spec,
            PathBuf::from("/image.sif"),
            metadata,
        )
        .await
        .unwrap();
    let socket = (directory.join("workspace/root/work")).join(SESSION_SOCKET_PATH);
    std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
    let (_folder, short) = runtime::short_socket(&socket).unwrap();
    let _listener = std::os::unix::net::UnixListener::bind(short).unwrap();

    backend.open_session(&context).await.unwrap();
}

#[tokio::test]
async fn enforces_cgroup_ceilings() {
    // Every attempt runs inside a cgroup limit: the stored ceiling when it
    // has one, the backend default otherwise, and never none at all.
    let root = tempdir().unwrap();
    let config = ApptainerConfig {
        state_root: root.path().join("state"),
        sif_cache: root.path().join("cache"),
        cgroup_root: root.path().join("cgroup"),
        ..Default::default()
    };
    let mut spec = TaskSpec::new(AttemptRef::new("job", 1), "alpine");

    let record = launch_record(config.clone(), &spec)
        .await
        .expect("prepared");
    assert_eq!(Some(record.memory_bytes), config.default_mem_bytes);
    assert_eq!(Some(record.cpu_cores), config.default_cpu_cores);

    spec.resources.ram_bytes = Some(4_096);
    spec.resources.cpu_cores = Some(3);
    let record = launch_record(config.clone(), &spec)
        .await
        .expect("prepared");
    assert_eq!(record.memory_bytes, 4_096);
    assert_eq!(record.cpu_cores, 3);

    let unbounded = ApptainerConfig {
        default_mem_bytes: None,
        default_cpu_cores: None,
        ..config
    };
    assert!(
        launch_record(
            unbounded,
            &TaskSpec::new(AttemptRef::new("job", 1), "alpine")
        )
        .await
        .is_err()
    );
}

#[test]
fn lists_matching_files() {
    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join("out/sub")).unwrap();
    for path in ["out/a.txt", "out/b.csv", "out/sub/c.txt"] {
        std::fs::write(root.join(path), b"x").unwrap();
    }
    std::os::unix::fs::symlink(root.join("out/a.txt"), root.join("out/link.txt")).unwrap();
    let glob = OutputMatcher::new(["/out/*.txt"]).unwrap();

    let matched = list_workspace(root, &root.join("out"), &glob).unwrap();

    // Symlinks never resolve, and `*` stops at the separator.
    assert_eq!(matched, vec!["/out/a.txt".to_string()]);
    assert!(
        list_workspace(root, &root.join("absent"), &glob)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn lists_large_folder() {
    let root = tempdir().unwrap();
    let work = root.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    for index in 0..=1024 {
        std::fs::write(work.join(index.to_string()), b"x").unwrap();
    }
    let glob = OutputMatcher::new(["/work/**"]).unwrap();
    let matched = list_workspace(root.path(), &work, &glob).unwrap();
    assert_eq!(matched.len(), 1025);
}

#[test]
fn skips_invalid_name() {
    // A lossy name matches the pattern but addresses no file, so the fetch
    // that follows would fail forever.
    use std::os::unix::ffi::OsStrExt;

    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join("out")).unwrap();
    std::fs::write(root.join("out/a.txt"), b"x").unwrap();
    let invalid = std::ffi::OsStr::from_bytes(b"\xff\xfe.txt");
    std::fs::write(root.join("out").join(invalid), b"y").unwrap();
    let glob = OutputMatcher::new(["/out/*.txt"]).unwrap();

    let matched = list_workspace(root, &root.join("out"), &glob).unwrap();

    assert_eq!(matched, vec!["/out/a.txt".to_string()]);
}

#[test]
fn sweeps_generation_temps() {
    // Only this attempt's temps go, whatever generation named them.
    let root = tempdir().unwrap();
    let directory = root.path().join("job-1");
    let foreign = root.path().join("job-1.7.tmp");
    let sibling = root.path().join("job-12.7.tmp");
    for path in [&directory, &foreign, &sibling] {
        std::fs::create_dir_all(path.join("workspace")).unwrap();
    }

    remove_staging_temps(&directory).unwrap();

    assert!(!foreign.exists());
    assert!(directory.exists());
    assert!(sibling.exists());
}

#[tokio::test]
async fn commit_replaces_attempt() {
    let root = tempdir().unwrap();
    let directory = root.path().join("job-1");
    let stale = root.path().join("job-1.2.tmp");
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("old"), b"old").unwrap();
    std::fs::create_dir_all(&stale).unwrap();

    let (held, temp) = stage_attempt(&directory, 5, 7u8).await.unwrap();
    assert!(!stale.exists());
    assert!(temp.join("workspace/root").is_dir());
    assert!(temp.join("logs").is_dir());
    let held = commit_attempt(temp.clone(), directory.clone(), held, |temp| {
        std::fs::write(temp.join("new"), b"new").map_err(io_error)
    })
    .await
    .unwrap();

    assert_eq!(held, 7);
    assert!(!temp.exists());
    assert!(!directory.join("old").exists());
    assert_eq!(std::fs::read(directory.join("new")).unwrap(), b"new");
}

#[tokio::test]
async fn keeps_old_attempt() {
    // A failed write must leave the committed attempt untouched.
    let root = tempdir().unwrap();
    let directory = root.path().join("job-1");
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("old"), b"old").unwrap();

    let (held, temp) = stage_attempt(&directory, 5, ()).await.unwrap();
    let result = commit_attempt(temp.clone(), directory.clone(), held, |_| {
        Err(BackendError::Api("write failed".to_string()))
    })
    .await;

    assert!(result.is_err());
    assert!(temp.is_dir());
    assert_eq!(std::fs::read(directory.join("old")).unwrap(), b"old");
}

#[tokio::test]
async fn removes_foreign_temps() {
    // A temp stranded by an earlier generation must not survive cleanup.
    let root = tempdir().unwrap();
    let backend = test_backend(root.path());
    let context = FenceContext {
        attempt: AttemptRef::new("job", 9),
        attempt_epoch: 1,
        controller_generation: 3,
    };
    let foreign = backend.state.attempt_dir(&context).with_extension("1.tmp");
    std::fs::create_dir_all(foreign.join("workspace")).unwrap();

    backend.cleanup(&context).await.unwrap();

    assert!(!foreign.exists());
}

#[tokio::test]
async fn removes_ended_workspace() {
    let root = tempdir().unwrap();
    let backend = test_backend(root.path());
    let context = FenceContext {
        attempt: AttemptRef::new("job", 4),
        attempt_epoch: 1,
        controller_generation: 3,
    };
    let directory = backend.state.attempt_dir(&context);
    std::fs::create_dir_all(directory.join("workspace/root/in")).unwrap();
    std::fs::create_dir_all(directory.join("logs")).unwrap();
    std::fs::write(directory.join("workspace/root/in/data"), b"plain").unwrap();
    std::fs::write(directory.join("logs/stdout"), b"log").unwrap();
    let status = StatusRecord {
        phase: AttemptPhase::Exited { code: 0 },
        started_at_ms: Some(1),
        finished_at_ms: 2,
    };
    write_json(&directory.join("status.json"), &status).unwrap();

    backend.cleanup(&context).await.unwrap();

    assert!(!directory.join("workspace").exists());
    assert!(directory.join("logs/stdout").exists());
    assert!(directory.join("status.json").exists());
}

#[tokio::test]
async fn missing_output_permanent() {
    // The ended task never wrote its output, and a second read finds the same workspace.
    let root = tempdir().unwrap();
    let backend = test_backend(root.path());
    let context = identity_context();
    drop(backend.state.control(&context).unwrap());
    let directory = backend.state.attempt_dir(&context);
    std::fs::create_dir_all(directory.join("workspace/root/out")).unwrap();
    let attempt = AttemptRecord {
        attempt_epoch: 1,
        pinned_image: "alpine".to_string(),
        layout_digest: String::new(),
        output_paths: vec!["/out/result.txt".to_string()],
    };
    write_json(&directory.join("attempt.json"), &attempt).unwrap();
    let status = StatusRecord {
        phase: AttemptPhase::Exited { code: 0 },
        started_at_ms: Some(1),
        finished_at_ms: 2,
    };
    write_json(&directory.join("status.json"), &status).unwrap();

    let output = directory.join("workspace/root/out/result.txt");
    for looped in [false, true] {
        if looped {
            std::os::unix::fs::symlink("result.txt", &output).unwrap();
        }
        let fetched = backend.fetch_output(&context, "/out/result.txt").await;

        let error = fetched.unwrap_err();
        assert!(
            matches!(&error, BackendError::InvalidSpec(reason) if reason.contains("/out/result.txt")),
            "{error}"
        );
    }
}

#[test]
fn removes_locked_folder() {
    // A job may take away the right to read its own folders; its run must still be deletable.
    let root = tempdir().unwrap();
    let locked = root.path().join("workspace/out/locked");
    std::fs::create_dir_all(locked.join("inner")).unwrap();
    std::fs::write(locked.join("inner/data.txt"), b"data").unwrap();
    for folder in [locked.join("inner"), locked] {
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o000)).unwrap();
    }
    let workspace = root.path().join("workspace");
    assert!(std::fs::remove_dir_all(&workspace).is_err());
    remove_tree(&workspace).unwrap();
    assert!(!workspace.exists());
}

#[tokio::test]
async fn unreadable_folder_permanent() {
    // An unreadable folder or file in the task workspace fails permanently and names the path.
    let root = tempdir().unwrap();
    let backend = test_backend(root.path());
    let context = identity_context();
    drop(backend.state.control(&context).unwrap());
    let directory = backend.state.attempt_dir(&context);
    let locked = directory.join("workspace/root/out/locked");
    std::fs::create_dir_all(&locked).unwrap();
    let secret = directory.join("workspace/root/out/secret.txt");
    std::fs::write(&secret, b"data").unwrap();
    let attempt = AttemptRecord {
        attempt_epoch: 1,
        pinned_image: "alpine".to_string(),
        layout_digest: String::new(),
        output_paths: vec!["/out/**".to_string(), "/out/secret.txt".to_string()],
    };
    write_json(&directory.join("attempt.json"), &attempt).unwrap();
    let status = StatusRecord {
        phase: AttemptPhase::Exited { code: 0 },
        started_at_ms: Some(1),
        finished_at_ms: 2,
    };
    write_json(&directory.join("status.json"), &status).unwrap();

    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
    let listed = backend.list_outputs(&context, "/out/**").await;
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
    let error = listed.unwrap_err();
    assert!(!error.retryable(), "{error}");
    assert!(
        matches!(&error, BackendError::InvalidSpec(reason) if reason.contains("/out/locked")),
        "{error}"
    );

    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o000)).unwrap();
    let fetched = backend.fetch_output(&context, "/out/secret.txt").await;
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    let error = fetched.unwrap_err();
    assert!(!error.retryable(), "{error}");
    assert!(
        matches!(&error, BackendError::InvalidSpec(reason) if reason.contains("/out/secret.txt")),
        "{error}"
    );
}

#[tokio::test]
async fn dotted_job_temp() {
    let root = tempdir().unwrap();
    let backend = test_backend(root.path());
    let context = FenceContext {
        attempt: AttemptRef::new("job.with.dots", 0),
        attempt_epoch: 1,
        controller_generation: 3,
    };
    let directory = backend.state.attempt_dir(&context);
    let name = directory
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let parent = directory.parent().unwrap().to_path_buf();
    let stale = parent.join(format!("{name}.1.tmp"));
    std::fs::create_dir_all(stale.join("workspace")).unwrap();

    let mut spec = TaskSpec::new(context.attempt.clone(), "alpine");
    let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"data"))]);
    spec.inputs = vec![TaskInput::from_stream("/input", 8, Box::pin(stream))];
    let metadata = OciMetadata {
        entrypoint: vec!["/bin/true".to_string()],
        command: Vec::new(),
    };
    let guard = backend.state.control(&context).unwrap();
    assert!(
        backend
            .prepare_attempt(
                guard,
                &context,
                &spec,
                PathBuf::from("/image.sif"),
                metadata
            )
            .await
            .is_err()
    );

    assert!(!stale.exists());
    assert!(parent.join(format!("{name}.3.tmp")).is_dir());
}

fn test_backend(root: &Path) -> ApptainerBackend {
    ApptainerBackend::with_config(ApptainerConfig {
        state_root: root.join("state"),
        sif_cache: root.join("cache"),
        cgroup_root: root.join("cgroup"),
        stop_grace: Duration::from_secs(1),
        pull_deadline: Duration::from_secs(30),
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn accepts_disk_requests() {
    // A CWL tool always asks for disk space. The task runs, and no enforced size is reported.
    let root = tempdir().unwrap();
    let backend = test_backend(root.path());
    assert!(backend.capabilities().limits.fits(&disk_request(1)));
    let context = FenceContext {
        attempt: AttemptRef::new("job", 1),
        attempt_epoch: 1,
        controller_generation: 1,
    };
    let mut spec = TaskSpec::new(
        context.attempt.clone(),
        format!("alpine@sha256:{}", "0".repeat(64)),
    );
    spec.security.run_as = process_identity();
    spec.resources.disk_bytes = Some(1);
    assert_eq!(
        validate_spec(&context, &spec).is_ok(),
        !is_root(spec.security.run_as)
    );
    assert_eq!(backend.granted(&spec).unwrap().disk_bytes, None);
}

/// A request for one core and `disk_bytes` of disk.
pub(super) fn disk_request(disk_bytes: u64) -> EffectiveResources {
    EffectiveResources {
        cpu_cores: 1,
        ram_bytes: 1,
        disk_bytes,
        max_walltime_ms: 1,
        preemptible: false,
        gpus: 0,
    }
}

fn live_record() -> ProcessRecord {
    runtime::process_record(std::process::id()).unwrap()
}

/// Own pid with foreign start ticks: the pidfd opens but identity mismatches.
fn dead_record() -> ProcessRecord {
    ProcessRecord {
        pid: std::process::id(),
        start_ticks: u64::MAX,
    }
}

fn reaped_attempt(backend: &ApptainerBackend, context: &FenceContext) -> PathBuf {
    let directory = backend.state.attempt_dir(context);
    std::fs::create_dir_all(&directory).unwrap();
    write_json(
        &directory.join("payload.json"),
        &PayloadRecord {
            process: dead_record(),
            cgroup: backend.cgroup_path(context),
            started_at_ms: Some(1),
        },
    )
    .unwrap();
    directory
}

#[tokio::test]
async fn pending_stays_running() {
    // Payload reaped and cgroup drained, but the supervisor has not written
    // status.json yet: a success must never latch as terminally Failed.
    let root = tempdir().unwrap();
    let backend = test_backend(root.path());
    let context = FenceContext {
        attempt: AttemptRef::new("job", 6),
        attempt_epoch: 1,
        controller_generation: 1,
    };
    drop(backend.state.control(&context).unwrap());
    let directory = reaped_attempt(&backend, &context);
    write_json(&directory.join("supervisor.json"), &live_record()).unwrap();

    let status = backend.attempt_status(&context).unwrap();

    assert!(!status.is_terminal(), "got {status:?}");
    assert_eq!(status.started_at_ms, Some(1));
}

#[tokio::test]
async fn lost_supervisor_fails() {
    // Same evidence, but with the supervisor gone the record can never land.
    let root = tempdir().unwrap();
    let backend = test_backend(root.path());
    let context = FenceContext {
        attempt: AttemptRef::new("job", 7),
        attempt_epoch: 1,
        controller_generation: 1,
    };
    drop(backend.state.control(&context).unwrap());
    let directory = reaped_attempt(&backend, &context);
    write_json(&directory.join("supervisor.json"), &dead_record()).unwrap();

    let status = backend.attempt_status(&context).unwrap();

    assert!(matches!(status.phase, AttemptPhase::SystemError { .. }));
}

#[test]
fn reads_late_status() {
    // The record may land between the caller's first read and this check.
    let root = tempdir().unwrap();
    write_json(&root.path().join("supervisor.json"), &dead_record()).unwrap();
    write_json(
        &root.path().join("status.json"),
        &StatusRecord {
            phase: AttemptPhase::Exited { code: 0 },
            started_at_ms: Some(1),
            finished_at_ms: 2,
        },
    )
    .unwrap();

    let status = settle_status(root.path(), running_status(root.path(), Some(1))).unwrap();

    assert!(matches!(status.phase, AttemptPhase::Exited { code: 0 }));
}

#[tokio::test]
async fn failed_delete_unrecorded() {
    let root = tempdir().unwrap();
    let backend = ApptainerBackend::with_config(ApptainerConfig {
        state_root: root.path().join("state"),
        sif_cache: root.path().join("cache"),
        cgroup_root: root.path().join("cgroup"),
        stop_grace: Duration::from_secs(1),
        pull_deadline: Duration::from_secs(30),
        ..Default::default()
    })
    .unwrap();
    let context = FenceContext {
        attempt: AttemptRef::new("job", 2),
        attempt_epoch: 1,
        controller_generation: 1,
    };
    let cgroup = backend.cgroup_path(&context);
    std::fs::create_dir_all(&cgroup).unwrap();
    std::fs::write(cgroup.join("cgroup.procs"), []).unwrap();

    backend
        .tombstone(&context, &TombstoneSpec { terminal_ref: None })
        .await
        .unwrap_err();
    assert!(
        backend
            .state
            .read(&context)
            .unwrap()
            .unwrap()
            .tombstone_ref
            .is_none()
    );
}

fn identity_spec(context: &FenceContext) -> TaskSpec {
    TaskSpec::new(
        context.attempt.clone(),
        "repo@sha256:0000000000000000000000000000000000000000000000000000000000000000",
    )
}

fn identity_context() -> FenceContext {
    FenceContext {
        attempt: AttemptRef::new("job", 3),
        attempt_epoch: 1,
        controller_generation: 1,
    }
}

#[test]
fn accepts_matching_identity() {
    // Identities are injected: the check must hold whatever uid the runner has.
    let user = UserSpec { uid: 1234, gid: 56 };

    assert!(check_identity(user, user).is_ok());
}

#[test]
fn rejects_foreign_identity() {
    let process = UserSpec { uid: 1234, gid: 56 };
    let foreign = UserSpec { uid: 1235, gid: 56 };

    assert!(check_identity(foreign, process).is_err());
    assert!(check_identity(NOBODY, process).is_err());
}

#[test]
fn rejects_root_identity() {
    // Root must lose even when it matches a root service, which is health's gate.
    let root = UserSpec { uid: 0, gid: 0 };
    let root_group = UserSpec { uid: 1234, gid: 0 };

    assert!(check_identity(root, root).is_err());
    assert!(check_identity(root_group, root_group).is_err());
    assert!(is_root(root) && is_root(root_group));
    assert!(!is_root(UserSpec { uid: 1234, gid: 56 }));
}

#[test]
fn spec_uses_identity() {
    // Wiring check: a foreign run_as is rejected under any runner uid.
    let context = identity_context();
    let mut spec = identity_spec(&context);
    spec.security.run_as = process_identity();
    assert_eq!(
        validate_spec(&context, &spec).is_ok(),
        !is_root(spec.security.run_as)
    );

    spec.security.run_as.uid ^= 1;
    assert!(validate_spec(&context, &spec).is_err());
}

#[test]
fn rejects_bind_separators() {
    // Apptainer splits `--bind` at commas and colons, so bound paths with either are refused.
    let context = identity_context();
    for path in ["/in/a,b.txt", "/in/run:1/data.txt"] {
        let mut spec = identity_spec(&context);
        spec.security.run_as = process_identity();
        spec.inputs
            .push(TaskInput::from_bytes(path, b"data".to_vec()));
        assert!(
            matches!(
                validate_spec(&context, &spec),
                Err(BackendError::InvalidSpec(reason)) if reason.contains("must not contain")
            ),
            "accepted ambiguous input path {path}"
        );
    }

    let mut output = identity_spec(&context);
    output.security.run_as = process_identity();
    output
        .output_paths
        .push("/out/run:1/result.txt".to_string());
    assert!(matches!(
        validate_spec(&context, &output),
        Err(BackendError::InvalidSpec(reason)) if reason.contains("must not contain")
    ));

    // A comma in an output filename is not part of the bound parent directory `/out`.
    let mut allowed = identity_spec(&context);
    allowed.security.run_as = process_identity();
    allowed.output_paths.push("/out/a,b.txt".to_string());
    assert_eq!(
        validate_spec(&context, &allowed).is_ok(),
        !is_root(allowed.security.run_as)
    );
}

#[test]
fn classifies_registry_failure() {
    assert!(image_missing("MANIFEST_UNKNOWN: manifest unknown"));
    assert!(!image_missing("dial tcp: connection timed out"));
}

#[test]
fn classifies_pull_error() {
    // A hopeless pull must be permanent; only a blip may be retried.
    use std::os::unix::process::ExitStatusExt;
    let status = ExitStatus::from_raw(256);
    let missing = pull_error("FATAL: manifest unknown", status);
    let denied = pull_error("FATAL: unauthorized: authentication required", status);
    let blip = pull_error("dial tcp: connection timed out", status);
    assert!(matches!(missing, BackendError::ImageNotFound(_)));
    assert!(matches!(denied, BackendError::ImageUnauthorized(_)));
    assert!(matches!(blip, BackendError::Unavailable(_)));
    assert!(!missing.retryable() && !denied.retryable() && blip.retryable());
}

#[tokio::test]
async fn pull_observes_cancel() {
    let root = tempdir().unwrap();
    let backend = ApptainerBackend::with_config(ApptainerConfig {
        state_root: root.path().join("state"),
        sif_cache: root.path().join("cache"),
        cgroup_root: root.path().join("cgroup"),
        stop_grace: Duration::from_secs(1),
        pull_deadline: Duration::from_secs(30),
        ..Default::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();

    let error = backend
        .ensure_sif(
            "repo@sha256:0000000000000000000000000000000000000000000000000000000000000000",
            &cancel,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, BackendError::Cancelled));
}

#[test]
fn combines_oci_command() {
    let mut spec = TaskSpec::new(
        AttemptRef::new("job", 0),
        "repo@sha256:0000000000000000000000000000000000000000000000000000000000000000",
    );
    spec.command = vec!["argument".to_string()];
    let metadata = OciMetadata {
        entrypoint: vec!["/bin/tool".to_string()],
        command: vec!["default".to_string()],
    };
    assert_eq!(
        command_argv(&spec, &metadata).unwrap(),
        vec!["/bin/tool", "argument"]
    );
}

#[test]
fn drops_oci_command() {
    let mut spec = TaskSpec::new(
        AttemptRef::new("job", 0),
        "repo@sha256:0000000000000000000000000000000000000000000000000000000000000000",
    );
    spec.entrypoint = Some(vec!["/bin/tool".to_string()]);
    let metadata = OciMetadata {
        entrypoint: Vec::new(),
        command: vec!["default".to_string()],
    };

    assert_eq!(command_argv(&spec, &metadata).unwrap(), vec!["/bin/tool"]);
}

#[test]
fn parses_oci_metadata() {
    let metadata = parse_metadata(
        br#"{"data":{"attributes":{"config":{"Entrypoint":["/bin/tool"],"Cmd":["run"]}}}}"#,
    )
    .unwrap();
    assert_eq!(metadata.entrypoint, ["/bin/tool"]);
    assert_eq!(metadata.command, ["run"]);
}

#[test]
fn strips_image_tag() {
    assert_eq!(
        repository_name("registry:5000/team/image:tag"),
        "registry:5000/team/image"
    );
    assert_eq!(repository_name("alpine:3.24"), "alpine");
}

// Logs that cannot be kept within their limit end the job; its supervisor stays until then.
#[test]
fn trim_failure_ends() {
    assert_eq!(runtime::trim_failure(Ok(false)), None);
    let full = runtime::trim_failure(Ok(true));
    assert!(matches!(full, Some(AttemptPhase::Failed { .. })));
    let broken = runtime::trim_failure(Err(BackendError::Api("disk error".to_string())));
    let Some(AttemptPhase::SystemError { reason }) = broken else {
        panic!("a failed trim is a system error");
    };
    assert!(reason.contains("disk error"), "{reason}");
}

#[tokio::test]
async fn reads_punched_tail() {
    let root = tempdir().unwrap();
    let stdout = root.path().join("stdout");
    let stderr = root.path().join("stderr");
    let limit = 64 * 1024u64;

    let mut payload = vec![b'a'; 192 * 1024];
    let mut expected = vec![b'b'; 64 * 1024];
    expected[0] = b'S';
    *expected.last_mut().unwrap() = b'E';
    payload.extend_from_slice(&expected);
    std::fs::write(&stdout, &payload).unwrap();

    let mut last_cut = None;
    assert!(!runtime::trim_log(&stdout, &mut last_cut, limit, limit).unwrap());
    assert_eq!(last_cut, Some(192 * 1024));

    // Requesting more than `file_limit` still skips the punched prefix and marks truncation.
    let (full, full_total, full_cut) = read_log_tail(&stdout, 128 * 1024, limit).await.unwrap();
    assert_eq!(full, expected);
    assert_eq!(full_total, 256 * 1024);
    assert!(full_cut);

    // Requesting a smaller inline tail returns only those trailing bytes and marks truncation.
    let (part, part_total, part_cut) = read_log_tail(&stdout, 1024, limit).await.unwrap();
    assert_eq!(part, expected[expected.len() - 1024..]);
    assert_eq!(part_total, 256 * 1024);
    assert!(part_cut);

    let (empty, empty_total, empty_cut) = read_log_tail(&stdout, 0, limit).await.unwrap();
    assert!(empty.is_empty());
    assert_eq!(empty_total, 256 * 1024);
    assert!(empty_cut);

    // Small unpunched output returns intact without marking truncation.
    std::fs::write(&stderr, b"short output").unwrap();
    let (short, short_total, short_cut) = read_log_tail(&stderr, 1024, limit).await.unwrap();
    assert_eq!(short, b"short output");
    assert_eq!(short_total, 12);
    assert!(!short_cut);
}
