//! Tests the Docker executor: daemon checks, image digests, limits, logs and networking.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::session::session_gateway;
use super::*;

/// A byte bound tests pass explicitly, the size of the former fixed limit.
const TEST_LIMIT: u64 = 4 * 1024 * 1024 * 1024;
use aruna_core::compute::TaskInput;
use bytes::Bytes;
use std::io::Read;
use std::path::Path;

fn fence() -> FenceContext {
    FenceContext {
        attempt: AttemptRef::new("j1", 0),
        attempt_epoch: 1,
        controller_generation: 1,
    }
}

/// A socket of this host without a daemon behind it, and its address; the client only needs the
/// file to exist.
#[cfg(unix)]
fn local_socket(dir: &std::path::Path) -> (std::os::unix::net::UnixListener, String) {
    let path = dir.join("docker.sock");
    let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
    (listener, format!("unix://{}", path.display()))
}

#[cfg(unix)]
#[tokio::test]
async fn remote_daemon_unproven() {
    // A daemon reached over the network is not this node: no local site, no sessions.
    let dir = tempfile::tempdir().unwrap();
    let backend = |host: &str, root: &str| {
        DockerBackend::with_config(DockerConfig {
            docker_host: Some(host.to_string()),
            state_root: dir.path().join(root),
            ..DockerConfig::default()
        })
        .unwrap()
        .capabilities()
    };

    let remote = backend("tcp://10.0.0.5:2376", "remote");
    assert!(!remote.local_site && !remote.session);
    let (_listener, socket) = local_socket(dir.path());
    let local = backend(&socket, "local");
    assert!(local.local_site && local.session);
}

#[cfg(unix)]
#[tokio::test]
async fn digests_follow_config() {
    // A new daemon address moves the home and the config; a new envelope only the config.
    let dir = tempfile::tempdir().unwrap();
    let digests = |host: &str, cores: Option<u32>| {
        let config = DockerConfig {
            docker_host: Some(host.to_string()),
            state_root: dir.path().join("state"),
            envelope: aruna_core::compute::ResourceEnvelope {
                max_cpu_cores: cores,
                ..Default::default()
            },
            ..DockerConfig::default()
        };
        let backend = Arc::new(DockerBackend::with_config(config).unwrap());
        let registry = crate::registry::ExecutorRegistry::new().with_backend("lab", backend);
        let home = registry.home_digest("lab").unwrap();
        (home, registry.config_digest("lab").unwrap())
    };
    let (_listener, socket) = local_socket(dir.path());
    let local = socket.as_str();

    let base = digests(local, Some(4));
    assert_eq!(
        digests(local, Some(4)),
        base,
        "an unchanged config keeps its digests"
    );
    let moved = digests("tcp://10.0.0.5:2376", Some(4));
    assert!(moved.0 != base.0 && moved.1 != base.1);
    let grown = digests(local, Some(8));
    assert!(grown.0 == base.0 && grown.1 != base.1);
}

#[test]
fn image_split() {
    // Tag, digest, registry-port, and bare-name references all parse.
    assert_eq!(
        split_image_ref("alpine"),
        ("alpine".into(), Some("latest".into()))
    );
    assert_eq!(
        split_image_ref("alpine:3.20"),
        ("alpine".into(), Some("3.20".into()))
    );
    assert_eq!(
        split_image_ref("reg:5000/repo/img:tag"),
        ("reg:5000/repo/img".into(), Some("tag".into()))
    );
    assert_eq!(
        split_image_ref("localhost:5000/img"),
        ("localhost:5000/img".into(), Some("latest".into()))
    );
    assert_eq!(
        split_image_ref("repo@sha256:abc"),
        ("repo".into(), Some("sha256:abc".into()))
    );
}

#[test]
fn validates_digest_pin() {
    assert!(digest_pinned(
        "alpine@sha256:0000000000000000000000000000000000000000000000000000000000000000"
    ));
    assert!(!digest_pinned("alpine:3.24"));
    assert!(!digest_pinned("@sha256:abcd"));
}

#[test]
fn label_gate() {
    use bollard::models::ContainerConfig;
    let attempt = AttemptRef::new("j1", 0);
    let mut inspect = ContainerInspectResponse {
        config: Some(ContainerConfig {
            labels: Some(attempt.labels().into_iter().collect()),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(labels_match(&inspect, &attempt));
    // Another job, another attempt number, or an unlabeled container never matches.
    assert!(!labels_match(&inspect, &AttemptRef::new("j2", 0)));
    assert!(!labels_match(&inspect, &AttemptRef::new("j1", 1)));
    inspect.config.as_mut().unwrap().labels = None;
    assert!(!labels_match(&inspect, &attempt));
}

#[test]
fn default_ceilings() {
    // Portable defaults cover CPU, memory and walltime; disk is operator configured.
    let config = DockerConfig::default();
    let spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    let body = build_config(&config, &fence(), &spec).unwrap();
    let host = body.host_config.unwrap();
    assert!(host.memory.is_some());
    assert_eq!(host.memory, config.default_mem_bytes);
    assert!(host.nano_cpus.is_some());
    assert_eq!(host.nano_cpus, config.default_nano_cpus);
    assert!(host.storage_opt.is_none());
    assert_eq!(host.network_mode.as_deref(), Some("none"));
    assert_eq!(host.cap_drop, Some(vec!["ALL".to_string()]));
    assert_eq!(body.user.as_deref(), Some("65534:65534"));
    let labels = body.labels.unwrap();
    assert_eq!(
        labels.get(WALLTIME_LABEL).unwrap(),
        &(24 * 60 * 60 * 1000).to_string()
    );
}

#[test]
fn drops_image_command() {
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.entrypoint = Some(vec!["echo".to_string()]);

    assert_eq!(
        build_config(&DockerConfig::default(), &fence(), &spec)
            .unwrap()
            .cmd,
        Some(Vec::new())
    );
}

#[test]
fn rotates_task_logs() {
    let spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    let log = build_config(&DockerConfig::default(), &fence(), &spec)
        .unwrap()
        .host_config
        .unwrap()
        .log_config
        .unwrap();

    assert_eq!(log.typ.as_deref(), Some("json-file"));
    assert_eq!(log.config.as_ref().unwrap().get("max-size").unwrap(), "10m");
    assert_eq!(log.config.unwrap().get("max-file").unwrap(), "3");
}

#[test]
fn disk_default_applies() {
    let config = DockerConfig {
        default_disk_bytes: Some(2u64 << 30),
        ..DockerConfig::default()
    };
    let spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    let host = build_config(&config, &fence(), &spec)
        .unwrap()
        .host_config
        .unwrap();
    assert_eq!(
        host.storage_opt.unwrap().get("size").unwrap(),
        &(2u64 << 30).to_string()
    );
}

#[test]
fn granted_matches_container() {
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.resources.ram_bytes = Some(3 << 30);
    spec.resources.max_walltime = Some(Duration::from_secs(600));
    for default_disk in [None, Some(2u64 << 30)] {
        let config = DockerConfig {
            default_disk_bytes: default_disk,
            ..DockerConfig::default()
        };
        let granted = granted_resources(&config, &spec);
        let body = build_config(&config, &fence(), &spec).unwrap();
        let host = body.host_config.unwrap();
        assert_eq!(granted.ram_bytes, host.memory.map(|bytes| bytes as u64));
        assert_eq!(granted.nano_cpus, host.nano_cpus.map(|nanos| nanos as u64));
        let size = host
            .storage_opt
            .and_then(|options| options.get("size").cloned());
        assert_eq!(granted.disk_bytes.map(|bytes| bytes.to_string()), size);
        assert_eq!(granted.disk_bytes, default_disk);
        let walltime = body.labels.unwrap().get(WALLTIME_LABEL).cloned();
        assert_eq!(walltime.as_deref(), Some("600000"));
        assert_eq!(granted.walltime_ms, Some(600_000));
    }
}

#[test]
fn rejects_volume_images() {
    let inspect = ImageInspect {
        config: Some(bollard::models::ImageConfig {
            volumes: Some(vec!["/data".to_string()]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let limited = DockerConfig {
        default_disk_bytes: Some(2u64 << 30),
        ..DockerConfig::default()
    };

    assert!(matches!(
        validate_image_volumes(&limited, &inspect),
        Err(BackendError::InvalidSpec(_))
    ));
    assert!(validate_image_volumes(&DockerConfig::default(), &inspect).is_ok());
}

#[test]
fn refuses_unbounded_attempt() {
    // With no stored ceiling and no backend default, the container would run
    // against the whole host, so it must never be created.
    let unbounded = DockerConfig {
        default_mem_bytes: None,
        default_nano_cpus: None,
        ..DockerConfig::default()
    };
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    assert!(validate_spec(&unbounded, &spec).is_err());

    spec.resources.ram_bytes = Some(64 * 1024 * 1024);
    assert!(validate_spec(&unbounded, &spec).is_err());
    spec.resources.cpu_cores = Some(1);
    assert!(validate_spec(&unbounded, &spec).is_ok());
}

#[test]
fn gateway_first_host() {
    // Docker gives the bridge the first host address of the subnet.
    assert_eq!(
        session_gateway("172.30.255.0/24").expect("a /24 has host addresses"),
        std::net::Ipv4Addr::new(172, 30, 255, 1)
    );
    assert!(session_gateway("not-a-cidr").is_err());
    assert!(session_gateway("172.30.255.0/32").is_err());
}

#[test]
fn network_fails_closed() {
    // Docker enforces no S3-only egress, so that mode must not open the
    // network even if it ever reached the container body.
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.security.network = NetworkAccess::S3Only;
    let host = build_config(&DockerConfig::default(), &fence(), &spec)
        .unwrap()
        .host_config
        .unwrap();
    assert_eq!(host.network_mode.as_deref(), Some("none"));
    assert!(validate_spec(&DockerConfig::default(), &spec).is_err());
}

#[test]
fn rejects_unsafe_spec() {
    let config = DockerConfig::default();
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.security.run_as.uid = 0;
    assert!(validate_spec(&config, &spec).is_err());

    spec.security.run_as.uid = 65_534;
    spec.security.network = NetworkAccess::Open;
    assert!(validate_spec(&config, &spec).is_ok());

    spec.security.network = NetworkAccess::Isolated;
    spec.security.read_only_rootfs = true;
    spec.output_paths = vec!["/output/result".to_string()];
    assert!(validate_spec(&config, &spec).is_err());
}

#[test]
fn request_ceilings() {
    // Explicit requests win over defaults; disk becomes a storage quota.
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.resources.ram_bytes = Some(64 * 1024 * 1024);
    spec.resources.cpu_cores = Some(1);
    spec.resources.disk_bytes = Some(1 << 30);
    spec.resources.max_walltime = Some(Duration::from_secs(600));
    let config = DockerConfig {
        default_disk_bytes: Some(2u64 << 30),
        ..DockerConfig::default()
    };
    let body = build_config(&config, &fence(), &spec).unwrap();
    let host = body.host_config.unwrap();
    assert_eq!(host.memory, Some(64 * 1024 * 1024));
    assert_eq!(host.nano_cpus, Some(1_000_000_000));
    assert_eq!(
        host.storage_opt.unwrap().get("size").unwrap(),
        &(1u64 << 30).to_string()
    );
    assert_eq!(body.labels.unwrap().get(WALLTIME_LABEL).unwrap(), "600000");
}

#[test]
fn disk_request_unenforced() {
    let config = DockerConfig::default();
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.resources.disk_bytes = Some(1 << 30);
    let host = build_config(&config, &fence(), &spec)
        .unwrap()
        .host_config
        .unwrap();
    assert!(host.storage_opt.is_none());
}

#[test]
fn workdir_gets_tmpfs() {
    // The coordinator's shape: a read-only root writes only in its workdir, sized by its disk.
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.session = true;
    spec.workdir = Some("/tmp".to_string());
    spec.security.read_only_rootfs = true;
    spec.resources.disk_bytes = Some(1 << 30);
    let host = build_config(&DockerConfig::default(), &fence(), &spec)
        .unwrap()
        .host_config
        .unwrap();
    assert_eq!(host.readonly_rootfs, Some(true));
    let tmpfs = Mount {
        target: Some("/tmp".to_string()),
        typ: Some(MountType::TMPFS),
        tmpfs_options: Some(MountTmpfsOptions {
            size_bytes: Some(1 << 30),
            mode: Some(0o1777),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(host.mounts, Some(vec![tmpfs]));
    // The read-only layer takes no upload, and the tmpfs replaces the workdir there.
    assert!(ArchivePlan::new(&spec).unwrap().directories.is_empty());
}

#[test]
fn taken_workdir_skipped() {
    // A tmpfs would hide a file staged below the workdir, so that one stays in the container layer.
    let mut staged = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    staged.session = true;
    staged.workdir = Some("/work".to_string());
    staged.security.read_only_rootfs = true;
    staged.inputs.push(TaskInput::from_bytes(
        "/work/script.py",
        b"print()".to_vec(),
    ));
    assert!(validate_spec(&DockerConfig::default(), &staged).is_ok());
    let host = build_config(&DockerConfig::default(), &fence(), &staged)
        .unwrap()
        .host_config
        .unwrap();
    assert_eq!(host.mounts, None);
    let plan = ArchivePlan::new(&staged).unwrap();
    assert_eq!(plan.directories[Path::new("work")], 0o777);

    // An output parent needs a writable root, which keeps the workdir in the container layer.
    let mut output = TaskSpec::new(AttemptRef::new("j2", 0), "alpine");
    output.session = true;
    output.workdir = Some("/results".to_string());
    output.output_paths.push("/results/out.txt".to_string());
    let host = build_config(&DockerConfig::default(), &fence(), &output)
        .unwrap()
        .host_config
        .unwrap();
    assert_eq!(host.mounts, None);
    output.security.read_only_rootfs = true;
    assert!(validate_spec(&DockerConfig::default(), &output).is_err());
}

#[test]
fn skips_missing_workdir() {
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.session = true;
    spec.security.read_only_rootfs = true;
    spec.resources.disk_bytes = Some(1 << 30);
    let host = build_config(&DockerConfig::default(), &fence(), &spec)
        .unwrap()
        .host_config
        .unwrap();
    assert_eq!(host.mounts, None);
}

#[test]
fn session_only_tmpfs() {
    // A batch task with a read-only root keeps what its image ships in the workdir, as before.
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.workdir = Some("/app".to_string());
    spec.security.read_only_rootfs = true;
    spec.resources.disk_bytes = Some(1 << 30);
    let host = build_config(&DockerConfig::default(), &fence(), &spec)
        .unwrap()
        .host_config
        .unwrap();
    assert_eq!(host.mounts, None);
}

#[test]
fn writable_root_unchanged() {
    // A writable root keeps the archive-created workdir, so inputs staged below it stay visible.
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.inputs.push(TaskInput::from_bytes(
        "/work/script.py",
        b"print()".to_vec(),
    ));
    spec.workdir = Some("/work".to_string());
    let host = build_config(&DockerConfig::default(), &fence(), &spec)
        .unwrap()
        .host_config
        .unwrap();
    assert_eq!(host.mounts, None);
    let plan = ArchivePlan::new(&spec).unwrap();
    assert_eq!(plan.directories[Path::new("work")], 0o777);
}

#[test]
fn freshness_gate() {
    let fresh = AttemptStatus {
        phase: AttemptPhase::Submitted,
        backend_ref: "id".to_string(),
        started_at_ms: None,
        finished_at_ms: None,
        detail: None,
    };
    assert!(is_fresh_created(&fresh));
    // Anything that ever ran (or whose state is unreadable but timestamped)
    // must be adopted as evidence, never started again.
    assert!(!is_fresh_created(&AttemptStatus {
        started_at_ms: Some(1),
        ..fresh.clone()
    }));
    assert!(!is_fresh_created(&AttemptStatus {
        finished_at_ms: Some(2),
        ..fresh.clone()
    }));
    assert!(!is_fresh_created(&AttemptStatus {
        phase: AttemptPhase::Exited { code: 0 },
        ..fresh.clone()
    }));
    assert!(!is_fresh_created(&AttemptStatus {
        phase: AttemptPhase::Running,
        ..fresh
    }));
}

#[tokio::test]
async fn pull_deadline_expires() {
    // A registry that accepts but never answers must yield a retryable
    // timeout instead of pinning the supervision slot forever.
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _tarpit = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    let docker = Docker::connect_with_http(
        &format!("http://127.0.0.1:{port}"),
        3600,
        bollard::API_DEFAULT_VERSION,
    )
    .unwrap();
    let backend = DockerBackend::from_parts(
        docker,
        DockerConfig {
            state_root: root.path().to_path_buf(),
            pull_deadline: Duration::from_millis(100),
            ..DockerConfig::default()
        },
    )
    .unwrap();

    let error = backend
        .pull_image("alpine:3.20", &CancellationToken::new())
        .await
        .unwrap_err();

    assert!(matches!(error, BackendError::Timeout(_)), "got {error:?}");
    assert!(error.retryable());
}

/// Answers container inspect, then streams one log frame and stalls.
async fn fake_docker(listener: tokio::net::TcpListener, frames: tokio::sync::mpsc::Sender<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    while let Ok((mut stream, _)) = listener.accept().await {
        let frames = frames.clone();
        tokio::spawn(async move {
            loop {
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                loop {
                    let read = stream.read(&mut buf).await.unwrap_or(0);
                    if read == 0 {
                        return;
                    }
                    request.extend_from_slice(&buf[..read]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                if String::from_utf8_lossy(&request).contains("/logs") {
                    let head = "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.docker.raw-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
                    let frame = [1u8, 0, 0, 0, 0, 0, 0, 5, b'h', b'e', b'l', b'l', b'o'];
                    let framed = stream.write_all(head.as_bytes()).await.is_ok()
                        && stream.write_all(b"d\r\n").await.is_ok()
                        && stream.write_all(&frame).await.is_ok()
                        && stream.write_all(b"\r\n").await.is_ok()
                        && stream.flush().await.is_ok();
                    if !framed {
                        return;
                    }
                    let _ = frames.send(()).await;
                    // Keep the body open without a terminating chunk.
                    std::future::pending::<()>().await;
                } else {
                    let body = serde_json::to_vec(&serde_json::json!({
                        "Id": "abc",
                        "Config": {"Labels": {
                            "aruna-engine.org/job-id": "j1",
                            "aruna-engine.org/attempt": "0"
                        }}
                    }))
                    .expect("encode inspect response");
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                    let _ = stream.flush().await;
                }
            }
        });
    }
}

#[tokio::test(start_paused = true)]
async fn stalled_logs_timeout() {
    // A logs stream that stalls after one frame must surface the pull
    // deadline per item instead of hanging the capture.
    tokio::time::resume();
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (frame_tx, mut frame_rx) = tokio::sync::mpsc::channel(1);
    let daemon = tokio::spawn(fake_docker(listener, frame_tx));
    let docker = Docker::connect_with_http(
        &format!("http://127.0.0.1:{port}"),
        3600,
        bollard::API_DEFAULT_VERSION,
    )
    .unwrap();
    let backend = DockerBackend::from_parts(
        docker,
        DockerConfig {
            state_root: root.path().to_path_buf(),
            pull_deadline: Duration::from_millis(100),
            ..DockerConfig::default()
        },
    )
    .unwrap();
    // Warm the pooled connection, then let the virtual clock drive the stall.
    backend
        .inspect(&fence().attempt)
        .await
        .expect("warm up the fake daemon");
    tokio::time::pause();

    let result = backend.fetch_logs(&fence(), &LogLimits::default()).await;

    assert!(
        matches!(result, Err(BackendError::Timeout(_))),
        "got {result:?}"
    );
    tokio::time::timeout(Duration::from_secs(60), frame_rx.recv())
        .await
        .expect("the fake daemon never wrote the log frame")
        .expect("the fake daemon stopped");
    daemon.abort();
}

#[test]
fn pull_classification() {
    use bollard::errors::Error;
    // A registry 404 ("pull access denied", "repository does not exist") is a
    // permanent image error, never a retryable attempt-NotFound.
    let denied = Error::DockerResponseServerError {
        status_code: 404,
        message: "pull access denied for private/img".to_string(),
    };
    let classified = classify_pull(&denied);
    assert!(matches!(classified, BackendError::ImageNotFound(_)));
    assert!(!classified.retryable());

    let unauthorized = Error::DockerResponseServerError {
        status_code: 403,
        message: "forbidden".to_string(),
    };
    let classified = classify_pull(&unauthorized);
    assert!(matches!(classified, BackendError::ImageUnauthorized(_)));
    assert!(!classified.retryable());

    // A daemon 500 wrapping a registry auth failure is still permanent.
    let wrapped = Error::DockerResponseServerError {
        status_code: 500,
        message: "unauthorized: authentication required".to_string(),
    };
    assert!(!classify_pull(&wrapped).retryable());

    // Genuinely transient faults stay retryable.
    let flaky = Error::DockerResponseServerError {
        status_code: 500,
        message: "registry timeout".to_string(),
    };
    assert!(classify_pull(&flaky).retryable());
    let io = Error::IOError {
        err: std::io::Error::other("socket closed"),
    };
    assert!(classify_pull(&io).retryable());
}

#[test]
fn pull_stream_classification() {
    let error = bollard::errors::Error::DockerStreamError {
        error: "manifest unknown".to_string(),
    };
    let classified = classify_pull(&error);
    assert!(matches!(classified, BackendError::ImageNotFound(_)));
    assert!(!classified.retryable());
}

#[test]
fn storage_opt_classification() {
    let error = bollard::errors::Error::DockerResponseServerError {
        status_code: 500,
        message: "--storage-opt is supported only for overlay over xfs with 'pquota'".to_string(),
    };
    let classified = classify(&error);
    assert!(matches!(classified, BackendError::InvalidSpec(_)));
    assert!(!classified.retryable());
}

/// Drive the blocking archive builder over `plan` and collect the tar bytes.
async fn collect_archive(
    plan: &ArchivePlan<'_>,
    directories: &BTreeMap<PathBuf, u32>,
    limit: u64,
) -> Result<Vec<u8>, BackendError> {
    let mut files = Vec::new();
    for (path, input) in &plan.inputs {
        files.push((path.clone(), input.size(), input.take_stream().unwrap()));
    }
    let directories = directories.clone();
    let handle = Handle::current();
    let (tx, mut rx) = mpsc::channel(4);
    let task =
        tokio::task::spawn_blocking(move || build_archive(tx, handle, &directories, files, limit));
    let mut bytes = Vec::new();
    while let Some(chunk) = rx.recv().await {
        if let Ok(chunk) = chunk {
            bytes.extend_from_slice(&chunk);
        }
    }
    match task.await.unwrap() {
        Ok(()) => Ok(bytes),
        Err(BuildError::Failed(error)) => Err(error),
        Err(BuildError::Aborted) => panic!("archive build aborted"),
    }
}

/// Run the streaming output parser over in-memory archive bytes.
async fn parse_bytes(
    archive: Vec<u8>,
    expected: &Path,
    limit: u64,
) -> Result<(u64, Vec<u8>), BackendError> {
    let raw = futures_util::stream::iter([Ok::<_, io::Error>(Bytes::from(archive))]);
    let counted = Box::pin(count_limited(raw, limit));
    let reader = SyncIoBridge::new_with_handle(StreamReader::new(counted), Handle::current());
    let (header_tx, header_rx) = oneshot::channel();
    let (tx, mut rx) = mpsc::channel(4);
    let expected = expected.to_path_buf();
    tokio::task::spawn_blocking(move || stream_output(reader, &expected, header_tx, tx));
    let size = header_rx.await.expect("header result")?;
    let mut bytes = Vec::new();
    while let Some(chunk) = rx.recv().await {
        bytes.extend_from_slice(&chunk?);
    }
    Ok((size, bytes))
}

fn read_entries(bytes: Vec<u8>) -> BTreeMap<PathBuf, (tar::EntryType, u32, Vec<u8>)> {
    let mut archive = tar::Archive::new(io::Cursor::new(bytes));
    let mut found = BTreeMap::new();
    for entry in archive.entries().unwrap() {
        let mut entry = entry.unwrap();
        let path = entry.path().unwrap().into_owned();
        let mode = entry.header().mode().unwrap();
        let kind = entry.header().entry_type();
        let mut contents = Vec::new();
        entry.read_to_end(&mut contents).unwrap();
        found.insert(path, (kind, mode, contents));
    }
    found
}

#[tokio::test]
async fn staging_archive() {
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.inputs
        .push(TaskInput::from_bytes("/data/input.txt", b"hello".to_vec()));
    spec.output_paths.push("/results/output.txt".to_string());
    let plan = ArchivePlan::new(&spec).unwrap();
    let directories = BTreeMap::from([(PathBuf::from("results"), 0o777)]);
    let bytes = collect_archive(&plan, &directories, TEST_LIMIT)
        .await
        .unwrap();
    let found = read_entries(bytes);
    assert!(!found.contains_key(Path::new("data")));
    assert_eq!(found[Path::new("results")].1 & 0o777, 0o777);
    assert_eq!(found[Path::new("data/input.txt")].1 & 0o777, 0o444);
    assert_eq!(found[Path::new("data/input.txt")].2, b"hello");
    assert!(found[Path::new("data/input.txt")].0.is_file());
}

#[test]
fn workdir_is_writable() {
    // Tools write caches relative to the workdir, so it plans as 0o777
    // even when the spec declares no output below it.
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.inputs.push(TaskInput::from_bytes(
        "/work/script.py",
        b"print()".to_vec(),
    ));
    spec.workdir = Some("/work".to_string());
    let plan = ArchivePlan::new(&spec).unwrap();
    assert_eq!(plan.directories[Path::new("work")], 0o777);

    let mut nested = TaskSpec::new(AttemptRef::new("j2", 0), "alpine");
    nested.workdir = Some("/scratch/run".to_string());
    nested.output_paths.push("/results/out.txt".to_string());
    let plan = ArchivePlan::new(&nested).unwrap();
    assert_eq!(plan.directories[Path::new("scratch")], 0o755);
    assert_eq!(plan.directories[Path::new("scratch/run")], 0o777);
    assert_eq!(plan.directories[Path::new("results")], 0o777);
}

#[tokio::test]
async fn session_workdir_archive() {
    let mut spec = TaskSpec::new(AttemptRef::new("session", 0), "session:latest");
    spec.session = true;
    spec.workdir = Some("/work".to_string());
    let plan = ArchivePlan::new(&spec).unwrap();
    let bytes = collect_archive(&plan, &plan.directories, TEST_LIMIT)
        .await
        .unwrap();
    let found = read_entries(bytes);
    assert!(found[Path::new("work")].0.is_dir());
    assert_eq!(found[Path::new("work")].1 & 0o777, 0o777);
}

#[tokio::test]
async fn chunked_input() {
    // A multi-chunk input stream must land as one contiguous archive entry.
    let mut contents = vec![b'a'; 700];
    contents.extend_from_slice(&[b'b'; 300]);
    contents.extend_from_slice(&[b'c'; 24]);
    let chunks: Vec<io::Result<Bytes>> = vec![
        Ok(Bytes::from(vec![b'a'; 700])),
        Ok(Bytes::from(vec![b'b'; 300])),
        Ok(Bytes::from(vec![b'c'; 24])),
    ];
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.inputs.push(TaskInput::from_stream(
        "/data/blob.bin",
        contents.len() as u64,
        Box::pin(futures_util::stream::iter(chunks)),
    ));
    let plan = ArchivePlan::new(&spec).unwrap();
    let bytes = collect_archive(&plan, &BTreeMap::new(), TEST_LIMIT)
        .await
        .unwrap();
    let found = read_entries(bytes);
    assert_eq!(found[Path::new("data/blob.bin")].2, contents);
}

#[tokio::test]
async fn size_mismatch_fails() {
    // A stream shorter or longer than its declared size must not corrupt the tar.
    for (declared, actual) in [(10u64, 5usize), (5, 10)] {
        let chunk: Vec<io::Result<Bytes>> = vec![Ok(Bytes::from(vec![b'x'; actual]))];
        let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
        spec.inputs.push(TaskInput::from_stream(
            "/data/blob.bin",
            declared,
            Box::pin(futures_util::stream::iter(chunk)),
        ));
        let plan = ArchivePlan::new(&spec).unwrap();
        let result = collect_archive(&plan, &BTreeMap::new(), TEST_LIMIT).await;
        assert!(
            matches!(result, Err(BackendError::Unavailable(_))),
            "declared {declared} actual {actual} must fail"
        );
    }
}

#[tokio::test]
async fn exact_budget_uploads() {
    // Inputs that fill the disk request exactly still stage, although the tar stream that
    // carries them is larger by its headers and padding.
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.resources.disk_bytes = Some(1000);
    let full = Bytes::from(vec![7u8; 1000]);
    spec.inputs
        .push(TaskInput::from_bytes("/data/in.bin", full));
    let plan = ArchivePlan::new(&spec).unwrap();
    let bytes = collect_archive(&plan, &plan.directories, UPLOAD_LIMIT)
        .await
        .unwrap();
    assert!(bytes.len() > 1000);
    spec.inputs.push(TaskInput::from_bytes(
        "/data/more.bin",
        Bytes::from_static(b"x"),
    ));
    assert!(matches!(
        ArchivePlan::new(&spec),
        Err(BackendError::InvalidSpec(_))
    ));
}

#[test]
fn budget_bounds_plan() {
    // Staged inputs above the run's disk request reject before any I/O; without a
    // request, inputs past the former 4 GiB guard are planned.
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.inputs.push(TaskInput::from_stream(
        "/big.bin",
        TEST_LIMIT + 1,
        Box::pin(futures_util::stream::empty()),
    ));
    assert!(ArchivePlan::new(&spec).is_ok());
    spec.resources.disk_bytes = Some(TEST_LIMIT);
    assert!(matches!(
        ArchivePlan::new(&spec),
        Err(BackendError::InvalidSpec(_))
    ));
}

#[test]
fn path_safety() {
    for path in ["relative", "/", "/../secret", "/a/./b", "/a//b"] {
        assert!(container_path(path).is_err(), "accepted unsafe path {path}");
    }
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.inputs
        .push(TaskInput::from_bytes("/data", Bytes::new()));
    spec.output_paths.push("/data/output".to_string());
    assert!(ArchivePlan::new(&spec).is_err());
}

fn make_archive(entries: &[(&str, tar::EntryType, &[u8])]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for (path, kind, contents) in entries {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(*kind);
        header.set_mode(0o644);
        header.set_size(contents.len() as u64);
        if kind.is_symlink() {
            header.set_link_name("target").unwrap();
        }
        builder.append_data(&mut header, path, *contents).unwrap();
    }
    builder.into_inner().unwrap()
}

#[tokio::test]
async fn output_archive() {
    let bytes = make_archive(&[("output.txt", tar::EntryType::Regular, b"done")]);
    let (size, contents) = parse_bytes(bytes, Path::new("output.txt"), TEST_LIMIT)
        .await
        .unwrap();
    assert_eq!(size, 4);
    assert_eq!(contents, b"done");

    let link = make_archive(&[("output.txt", tar::EntryType::Symlink, b"")]);
    assert!(matches!(
        parse_bytes(link, Path::new("output.txt"), TEST_LIMIT).await,
        Err(BackendError::InvalidSpec(_))
    ));
    let unexpected = make_archive(&[("other.txt", tar::EntryType::Regular, b"x")]);
    assert!(
        parse_bytes(unexpected, Path::new("output.txt"), TEST_LIMIT)
            .await
            .is_err()
    );
    let multiple = make_archive(&[
        ("output.txt", tar::EntryType::Regular, b"x"),
        ("other.txt", tar::EntryType::Regular, b"y"),
    ]);
    assert!(
        parse_bytes(multiple, Path::new("output.txt"), TEST_LIMIT)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn traversal_rejected() {
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(tar::EntryType::Regular);
    header.set_mode(0o644);
    header.set_size(1);
    header.as_mut_bytes()[..13].copy_from_slice(b"../output.txt");
    header.set_cksum();
    let mut builder = tar::Builder::new(Vec::new());
    builder.append(&header, &b"x"[..]).unwrap();
    let bytes = builder.into_inner().unwrap();
    assert!(matches!(
        parse_bytes(bytes, Path::new("output.txt"), TEST_LIMIT).await,
        Err(BackendError::InvalidSpec(_))
    ));
}

#[tokio::test]
async fn transfer_limits() {
    // The aggregate guard trips while bytes stream, on build and on parse.
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    spec.inputs
        .push(TaskInput::from_bytes("/input.txt", b"data".to_vec()));
    let plan = ArchivePlan::new(&spec).unwrap();
    assert!(matches!(
        collect_archive(&plan, &BTreeMap::new(), 100).await,
        Err(BackendError::InvalidSpec(_))
    ));

    let bytes = make_archive(&[("output.txt", tar::EntryType::Regular, b"done")]);
    let limit = (bytes.len() - 1) as u64;
    assert!(matches!(
        parse_bytes(bytes, Path::new("output.txt"), limit).await,
        Err(BackendError::InvalidSpec(_))
    ));
}

#[test]
fn lists_past_transfer() {
    // Name collection streams the whole prefix archive but uploads nothing,
    // so scratch payload must not be charged to the transfer cap.
    let scratch = vec![b'x'; 256 * 1024];
    let bytes = make_archive(&[
        ("out/a.txt", tar::EntryType::Regular, b"1"),
        ("out/scratch.bin", tar::EntryType::Regular, &scratch),
        ("out/b.txt", tar::EntryType::Regular, b"2"),
    ]);
    let glob = OutputMatcher::new(["/out/*.txt"]).unwrap();

    let matched = list_archive(io::Cursor::new(bytes), Path::new("/"), &glob).unwrap();

    assert_eq!(matched, vec!["/out/a.txt", "/out/b.txt"]);
    const { assert!(MAX_SCAN_BYTES > TEST_LIMIT) };
}

#[test]
fn lists_large_folder() {
    let names: Vec<_> = (0..=1024).map(|index| format!("work/{index}")).collect();
    let entries: Vec<_> = (names.iter())
        .map(|name| (name.as_str(), tar::EntryType::Regular, b"1".as_slice()))
        .collect();
    let glob = OutputMatcher::new(["/work/**"]).unwrap();
    let archive = io::Cursor::new(make_archive(&entries));
    let matched = list_archive(archive, Path::new("/"), &glob).unwrap();
    assert_eq!(matched.len(), names.len());
}

#[test]
fn lists_matched_directory() {
    // MultiQC's `*_data` names a directory, so the files below it are the outputs.
    let bytes = make_archive(&[
        (
            "work/multiqc_data/multiqc.log",
            tar::EntryType::Regular,
            b"1",
        ),
        (
            "work/multiqc_data/plots/a.txt",
            tar::EntryType::Regular,
            b"2",
        ),
        ("work/multiqc_report.html", tar::EntryType::Regular, b"3"),
    ]);
    let glob = OutputMatcher::new(["/work/*_data"]).unwrap();

    let matched = list_archive(io::Cursor::new(bytes), Path::new("/"), &glob).unwrap();

    assert_eq!(
        matched,
        vec![
            "/work/multiqc_data/multiqc.log",
            "/work/multiqc_data/plots/a.txt"
        ]
    );
}

#[test]
fn skips_invalid_listing() {
    // A file whose name is not UTF-8 cannot be addressed as an output, but
    // it must not fail the capture of the files that can be.
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(tar::EntryType::Regular);
    header.set_mode(0o644);
    header.set_size(1);
    header.as_mut_bytes()[..10].copy_from_slice(b"out/\xff\xfe.txt");
    header.set_cksum();
    let mut builder = tar::Builder::new(Vec::new());
    builder.append(&header, &b"x"[..]).unwrap();
    builder
        .append_data(
            &mut {
                let mut header = tar::Header::new_gnu();
                header.set_entry_type(tar::EntryType::Regular);
                header.set_mode(0o644);
                header.set_size(1);
                header
            },
            "out/a.txt",
            &b"1"[..],
        )
        .unwrap();
    let bytes = builder.into_inner().unwrap();
    let glob = OutputMatcher::new(["/out/*.txt"]).unwrap();

    let matched = list_archive(io::Cursor::new(bytes), Path::new("/"), &glob).unwrap();

    assert_eq!(matched, vec!["/out/a.txt"]);
}

#[test]
fn archive_classification() {
    let forbidden = bollard::errors::Error::DockerResponseServerError {
        status_code: 403,
        message: "forbidden".to_string(),
    };
    assert!(matches!(
        classify_archive(&forbidden),
        BackendError::InvalidSpec(_)
    ));
    let missing = bollard::errors::Error::DockerResponseServerError {
        status_code: 404,
        message: "missing".to_string(),
    };
    assert!(matches!(
        classify_archive(&missing),
        BackendError::NotFound(_)
    ));
}

#[test]
fn rfc3339_epoch() {
    // Epoch, sub-second, the daemon zero value, and junk.
    assert_eq!(parse_rfc3339_ms("1970-01-01T00:00:00Z"), Some(0));
    assert_eq!(
        parse_rfc3339_ms("2024-01-01T00:00:00Z"),
        Some(1_704_067_200_000)
    );
    assert_eq!(
        parse_rfc3339_ms("2024-01-01T00:00:00.5Z"),
        Some(1_704_067_200_500)
    );
    assert_eq!(parse_rfc3339_ms("0001-01-01T00:00:00Z"), None);
    assert_eq!(parse_rfc3339_ms("garbage"), None);
}

// A malformed calendar field must be rejected, not folded into a garbage epoch.
#[test]
fn rfc3339_calendar() {
    assert_eq!(parse_rfc3339_ms("2024-13-01T00:00:00Z"), None);
    assert_eq!(parse_rfc3339_ms("2024-00-01T00:00:00Z"), None);
    assert_eq!(parse_rfc3339_ms("2024-01-32T00:00:00Z"), None);
    assert_eq!(parse_rfc3339_ms("2024-01-01T24:00:00Z"), None);
    assert_eq!(parse_rfc3339_ms("2024-01-01T00:60:00Z"), None);
}

fn inspect_with(state: bollard::models::ContainerState) -> ContainerInspectResponse {
    ContainerInspectResponse {
        id: Some("abc".to_string()),
        state: Some(state),
        ..Default::default()
    }
}

// A container that died without an exit code is NOT a clean success, and it
// says nothing about the payload, so it is infrastructure evidence.
#[test]
fn dead_without_code() {
    let status = inspect_to_status(inspect_with(bollard::models::ContainerState {
        status: Some(ContainerStateStatusEnum::DEAD),
        exit_code: None,
        ..Default::default()
    }));
    assert!(
        matches!(status.phase, AttemptPhase::SystemError { .. }),
        "dead-without-exit-code must be a system error, got {:?}",
        status.phase
    );

    // A real exit code still reports as a genuine exit, zero included.
    let status = inspect_to_status(inspect_with(bollard::models::ContainerState {
        status: Some(ContainerStateStatusEnum::EXITED),
        exit_code: Some(0),
        ..Default::default()
    }));
    assert_eq!(status.phase, AttemptPhase::Exited { code: 0 });
}

// An OOM kill is a backend failure, not the exit code the kernel left behind.
#[test]
fn oom_is_failed() {
    let status = inspect_to_status(inspect_with(bollard::models::ContainerState {
        status: Some(ContainerStateStatusEnum::EXITED),
        exit_code: Some(0),
        oom_killed: Some(true),
        ..Default::default()
    }));
    assert!(
        matches!(status.phase, AttemptPhase::Failed { .. }),
        "oom-killed must be Failed, got {:?}",
        status.phase
    );
}

#[test]
fn passes_vault_env() {
    let mut spec = TaskSpec::new(AttemptRef::new("j1", 0), "alpine");
    let password = aruna_core::compute::Secret::new("canary-5e1f");
    spec.vault_env
        .insert("WEBIN_PASSWORD".to_string(), password);
    let body = build_config(&DockerConfig::default(), &fence(), &spec).unwrap();
    let env = body.env.unwrap();
    assert!(env.iter().any(|item| item == "WEBIN_PASSWORD=canary-5e1f"));
}

async fn keep_daemon(
    listener: tokio::net::TcpListener,
    exit_code: i64,
    removed: Arc<std::sync::atomic::AtomicBool>,
) {
    use std::sync::atomic::Ordering;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    while let Ok((mut stream, _)) = listener.accept().await {
        let removed = Arc::clone(&removed);
        tokio::spawn(async move {
            loop {
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                loop {
                    let read = stream.read(&mut buf).await.unwrap_or(0);
                    if read == 0 {
                        return;
                    }
                    request.extend_from_slice(&buf[..read]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                if request.starts_with(b"DELETE ") {
                    removed.store(true, Ordering::SeqCst);
                    let head = b"HTTP/1.1 204 No Content\r\n\r\n";
                    if stream.write_all(head).await.is_err() || stream.flush().await.is_err() {
                        return;
                    }
                    continue;
                }
                let (status, body) = if removed.load(Ordering::SeqCst) {
                    (
                        "404 Not Found",
                        serde_json::to_vec(&serde_json::json!({"message": "gone"})).unwrap(),
                    )
                } else {
                    let inspect = ContainerInspectResponse {
                        id: Some("abc".to_string()),
                        config: Some(bollard::models::ContainerConfig {
                            labels: Some(fence().attempt.labels().into_iter().collect()),
                            ..Default::default()
                        }),
                        state: Some(bollard::models::ContainerState {
                            status: Some(ContainerStateStatusEnum::EXITED),
                            exit_code: Some(exit_code),
                            ..Default::default()
                        }),
                        ..Default::default()
                    };
                    ("200 OK", serde_json::to_vec(&inspect).unwrap())
                };
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                );
                if stream.write_all(head.as_bytes()).await.is_err()
                    || stream.write_all(&body).await.is_err()
                    || stream.flush().await.is_err()
                {
                    return;
                }
            }
        });
    }
}

#[tokio::test]
async fn keeps_failed_container() {
    // Cleanup and tombstone keep a failed container when keep_failed is set, and remove a clean one
    // and one that the node stopped.
    use std::sync::atomic::{AtomicBool, Ordering};

    for (exit_code, kept) in [(1, true), (0, false), (143, false)] {
        let root = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let removed = Arc::new(AtomicBool::new(false));
        let daemon = tokio::spawn(keep_daemon(listener, exit_code, Arc::clone(&removed)));
        let docker = Docker::connect_with_http(
            &format!("http://127.0.0.1:{port}"),
            3600,
            bollard::API_DEFAULT_VERSION,
        )
        .unwrap();
        let backend = DockerBackend::from_parts(
            docker,
            DockerConfig {
                state_root: root.path().to_path_buf(),
                keep_failed: true,
                ..DockerConfig::default()
            },
        )
        .unwrap();

        backend.cleanup(&fence()).await.unwrap();
        backend
            .tombstone(&fence(), &TombstoneSpec { terminal_ref: None })
            .await
            .unwrap();

        assert_eq!(
            !removed.load(Ordering::SeqCst),
            kept,
            "exit code {exit_code}"
        );
        assert_eq!(backend.inspect(&fence().attempt).await.is_ok(), kept);
        daemon.abort();
    }
}
