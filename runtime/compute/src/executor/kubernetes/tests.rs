//! Tests the Kubernetes backend against fake API servers: fencing, volumes, cancel and outputs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::compute::{AttemptRef, CancelEvidence, LogLimits, TombstoneSpec};
use bytes::Bytes;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::archive::{ExecJoin, RangeBody, exec_result, read_size, select_listed, stream_ranges};
use super::pods::{pod_settled, same_pod_uid};
use super::status::{pull_refused, task_started};
use super::*;

fn two_contexts(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("kubeconfig");
    std::fs::write(
        &path,
        "apiVersion: v1\nkind: Config\ncurrent-context: dev\n\
         clusters:\n\
         - name: a\n  cluster:\n    server: https://a.example:6443\n\
         - name: b\n  cluster:\n    server: https://b.example:6443\n\
         contexts:\n\
         - name: dev\n  context:\n    cluster: a\n\
         - name: prod\n  context:\n    cluster: b\n",
    )
    .unwrap();
    path
}

#[tokio::test]
async fn client_per_context() {
    // Each backend's kubeconfig context gives that backend its own API server.
    let dir = tempfile::tempdir().unwrap();
    let path = two_contexts(dir.path());

    let prod = client_config(&path, Some("prod")).await.unwrap();
    let current = client_config(&path, None).await.unwrap();

    assert_eq!(prod.cluster_url.host(), Some("b.example"));
    assert_eq!(current.cluster_url.host(), Some("a.example"));
    assert!(client_config(&path, Some("missing")).await.is_err());
    let config = KubernetesConfig {
        context: Some("prod".to_string()),
        ..test_config()
    };
    assert!(matches!(
        KubernetesBackend::with_config(config).await,
        Err(BackendError::InvalidSpec(_))
    ));
}

#[test]
fn server_from_context() {
    let dir = tempfile::tempdir().unwrap();
    let path = two_contexts(dir.path());

    assert_eq!(
        api_server(Some(&path), None).unwrap(),
        "https://a.example:6443"
    );
    assert_eq!(
        api_server(Some(&path), Some("prod")).unwrap(),
        "https://b.example:6443"
    );
    assert!(api_server(Some(&path), Some("missing")).is_err());
    assert!(api_server(None, Some("prod")).is_err());
}

fn context() -> FenceContext {
    FenceContext {
        attempt: AttemptRef::new("job", 1),
        attempt_epoch: 7,
        controller_generation: 3,
    }
}

fn test_config() -> KubernetesConfig {
    KubernetesConfig {
        namespace: "compute".to_string(),
        storage_class: "csi".to_string(),
        helper_image: "helper:latest".to_string(),
        pull_deadline: Duration::from_secs(30),
        s3_cidrs: Vec::new(),
        s3_port: 443,
        s3_mount_driver: None,
        ..Default::default()
    }
}

fn fake_client<F>(handler: F) -> Client
where
    F: Fn(&str, &str) -> (u16, Value) + Send + Sync + 'static,
{
    let handler = std::sync::Arc::new(handler);
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let handler = handler.clone();
        async move {
            let (method, path) = (request.method().as_str(), request.uri().path());
            // A Pod watch lists by name first; answer it as the handler answers a get.
            let name = (request.uri().query().unwrap_or_default().split('&'))
                .find_map(|pair| pair.strip_prefix("fieldSelector=metadata.name%3D"));
            let (status, body) = match name {
                Some(name) => {
                    let (status, pod) = handler(method, &format!("{path}/{name}"));
                    let items = if status == 200 { vec![pod] } else { Vec::new() };
                    let metadata = json!({"resourceVersion": "1"});
                    (
                        200,
                        json!({"kind": "PodList", "metadata": metadata, "items": items}),
                    )
                }
                None => handler(method, path),
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(
                        serde_json::to_vec(&body).expect("serialize fake response"),
                    ))
                    .expect("build fake response"),
            )
        }
    });
    Client::new(service, "compute")
}

fn status_json(code: u16) -> Value {
    let reason = if code == 404 {
        "NotFound"
    } else {
        "BadRequest"
    };
    json!({
        "kind": "Status", "apiVersion": "v1", "status": "Failure",
        "message": "fake error", "reason": reason, "code": code
    })
}

fn job_json(state: &str) -> Value {
    json!({
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {
            "name": "aruna-job-a1", "namespace": "compute",
            "uid": "job-uid", "resourceVersion": "1",
            "annotations": {
                EPOCH_ANNOTATION: "7",
                GENERATION_ANNOTATION: "3",
                STATE_ANNOTATION: state,
            }
        },
        "spec": {"suspend": false},
        "status": {"active": 1}
    })
}

fn parked_job(state: &str) -> Value {
    let mut job = job_json(state);
    job["spec"] = json!({"suspend": true});
    job
}

fn core_object(kind: &str, name: &str) -> Value {
    json!({
        "apiVersion": "v1", "kind": kind,
        "metadata": {"name": name, "namespace": "compute", "uid": "acc-uid"}
    })
}

fn pod_list() -> Value {
    json!({
        "apiVersion": "v1", "kind": "PodList", "metadata": {},
        "items": [{
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {
                "name": "task-pod", "namespace": "compute", "uid": "pod-uid",
                "labels": {ROLE_LABEL: "task"}
            }
        }]
    })
}

fn stage_list() -> Value {
    json!({
        "apiVersion": "v1", "kind": "PodList", "metadata": {},
        "items": [{
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {
                "name": "aruna-job-a1-stage", "namespace": "compute", "uid": "stage-uid",
                "labels": {ROLE_LABEL: "stage"}
            }
        }]
    })
}

#[test]
fn accepts_pattern_output() {
    // A declared wildcard output authorizes every path it selects.
    let job: Job = serde_json::from_value(json!({
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {
            "name": "aruna-job-a1", "namespace": "compute",
            "annotations": {"aruna-engine.org/output-paths": r#"["/out/*.txt","/log/run.txt"]"#}
        }
    }))
    .expect("build job");

    assert!(validate_output(&job, "/out/a.txt").is_ok());
    assert!(validate_output(&job, "/out/*.txt").is_ok());
    assert!(validate_output(&job, "/log/run.txt").is_ok());
    assert!(validate_output(&job, "/out/sub/a.txt").is_err());
    assert!(validate_output(&job, "/out/a.csv").is_err());
}

#[test]
fn lists_workflow_patterns() {
    // A workflow task with secrets declares these patterns, and each is listed by its own text.
    let patterns = [
        "/uwe/control/usage*",
        "/uwe/control/root/**",
        "/uwe/work/**",
    ];
    let declared = serde_json::to_string(&patterns).expect("encodes");
    let job: Job = serde_json::from_value(json!({
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"annotations": {"aruna-engine.org/output-paths": declared}}
    }))
    .expect("build job");
    for pattern in patterns {
        let checked = validate_output(&job, pattern);
        assert!(checked.is_ok(), "{pattern}: {checked:?}");
    }
}

#[test]
fn lists_brace_patterns() {
    let patterns = ["/out/*.{bam,bai}", "/out/*.bam{,.bai}", "/out/[ab].txt"];
    let declared = serde_json::to_string(&patterns).expect("encodes");
    let job: Job = serde_json::from_value(json!({
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {
            "name": "aruna-job-a1", "namespace": "compute",
            "annotations": {"aruna-engine.org/output-paths": declared}
        }
    }))
    .expect("build job");

    let refused: Vec<_> = patterns
        .into_iter()
        .filter_map(|pattern| {
            validate_output(&job, pattern)
                .err()
                .map(|error| (pattern, error))
        })
        .collect();
    assert!(refused.is_empty(), "declared patterns refused: {refused:?}");

    assert!(validate_output(&job, "/out/sample.bam").is_ok());
    assert!(validate_output(&job, "/out/sample.bai").is_ok());
    assert!(validate_output(&job, "/out/sample.bam.bai").is_ok());
    assert!(validate_output(&job, "/out/a.txt").is_ok());
    assert!(validate_output(&job, "/out/sample.sam").is_err());
    assert!(validate_output(&job, "/out/c.txt").is_err());
    assert!(validate_output(&job, "/out/*.sam").is_err());
    assert!(validate_output(&job, "/out/*.{bam,sam}").is_err());
    assert!(validate_output(&job, "/out/[ac].txt").is_err());
}

fn listing(paths: &[&[u8]]) -> Vec<u8> {
    let mut listing = Vec::new();
    for path in paths {
        listing.extend_from_slice(path);
        listing.push(0);
    }
    listing.push(0);
    listing.extend_from_slice(paths.len().to_string().as_bytes());
    listing.push(0);
    listing
}

#[test]
fn rejects_cut_listing() {
    // Without the terminator a capped read would upload a partial listing
    // while the job still reported success.
    let glob = OutputMatcher::new(["/out/*.txt"]).expect("build matcher");
    let full = listing(&[b"/out/a.txt", b"/out/b.txt"]);
    assert_eq!(
        select_listed(&full, &glob).expect("accept full listing"),
        vec!["/out/a.txt".to_string(), "/out/b.txt".to_string()]
    );

    for cut in [full.len() - 1, full.len() - 4, 11, 0] {
        assert!(
            matches!(
                select_listed(&full[..cut], &glob),
                Err(BackendError::InvalidSpec(_))
            ),
            "listing cut at {cut} was accepted"
        );
    }
    // A terminator that disagrees with the records is equally unusable.
    let mut miscounted = listing(&[b"/out/a.txt"]);
    miscounted.pop();
    miscounted.pop();
    miscounted.extend_from_slice(b"2\0");
    assert!(matches!(
        select_listed(&miscounted, &glob),
        Err(BackendError::InvalidSpec(_))
    ));
    assert!(
        select_listed(&listing(&[]), &glob)
            .expect("accept empty listing")
            .is_empty()
    );
}

#[test]
fn skips_invalid_listing() {
    // A file whose name is not UTF-8 cannot be addressed, but it must not
    // fail the capture of the files that can be.
    let glob = OutputMatcher::new(["/out/*.txt"]).expect("build matcher");
    let listing = listing(&[b"/out/a.txt", b"/out/\xff\xfe.txt", b"/out/b.txt"]);

    assert_eq!(
        select_listed(&listing, &glob).expect("accept mixed listing"),
        vec!["/out/a.txt".to_string(), "/out/b.txt".to_string()]
    );
}

#[test]
fn selects_large_folder() {
    let names: Vec<_> = (0..=1024).map(|index| format!("/work/{index}")).collect();
    let paths: Vec<_> = names.iter().map(|name| name.as_bytes()).collect();
    let glob = OutputMatcher::new(["/work/**"]).expect("build matcher");
    let matched = select_listed(&listing(&paths), &glob).unwrap();
    assert_eq!(matched.len(), names.len());
}

#[test]
fn selects_matched_directory() {
    // MultiQC's `*_data` names a directory, so the files below it are the outputs.
    let glob = OutputMatcher::new(["/work/*_data"]).expect("build matcher");
    let listing = listing(&[b"/work/multiqc_data/a.log", b"/work/multiqc_report.html"]);

    assert_eq!(
        select_listed(&listing, &glob).expect("accept listing"),
        vec!["/work/multiqc_data/a.log".to_string()]
    );
}

/// Requests as `(method, path, body)`, in their order.
type Requests = std::sync::Arc<std::sync::Mutex<Vec<(String, String, String)>>>;

/// A fake API server that records each request with its body. The handler also gets how
/// many earlier requests used the same method.
fn body_client<F>(handler: F) -> (Client, Requests)
where
    F: Fn(&str, &str, usize) -> (u16, Value) + Send + Sync + 'static,
{
    let handler = std::sync::Arc::new(handler);
    let seen = Requests::default();
    let recorder = seen.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let (handler, recorder) = (handler.clone(), recorder.clone());
        async move {
            let (parts, body) = request.into_parts();
            let bytes = body.collect_bytes().await.expect("read fake request");
            let (method, path) = (parts.method.to_string(), parts.uri.path().to_string());
            let earlier = {
                let mut seen = recorder.lock().expect("record request");
                let earlier = seen.iter().filter(|(known, ..)| *known == method).count();
                let text = String::from_utf8_lossy(&bytes).into_owned();
                seen.push((method.clone(), path.clone(), text));
                earlier
            };
            let (status, body) = handler(&method, &path, earlier);
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(
                        serde_json::to_vec(&body).expect("serialize fake response"),
                    ))
                    .expect("build fake response"),
            )
        }
    });
    (Client::new(service, "compute"), seen)
}

fn fake_backend(client: Client) -> KubernetesBackend {
    KubernetesBackend {
        client,
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    }
}

fn patches(seen: &Requests) -> Vec<Value> {
    (seen.lock().expect("read requests").iter())
        .filter(|(method, ..)| method == "PATCH")
        .map(|(.., body)| serde_json::from_str(body).expect("a JSON patch"))
        .collect()
}

fn touches(patch: &Value, path: &str) -> bool {
    (patch.as_array().expect("patch operations").iter()).any(|operation| operation["path"] == path)
}

#[tokio::test]
async fn retries_stale_patch() {
    // A stale resourceVersion fails the CAS test with 422; a fresh read then applies.
    let (client, seen) = body_client(|method, _, earlier| match (method, earlier) {
        ("GET", read) => {
            let mut job = job_json("running");
            job["metadata"]["resourceVersion"] = json!((read + 1).to_string());
            (200, job)
        }
        ("PATCH", 0) => (422, status_json(422)),
        ("PATCH", _) => (200, parked_job("cancelled")),
        _ => (404, status_json(404)),
    });

    let job = fake_backend(client)
        .patch_state(&context(), "cancelled", true)
        .await
        .unwrap();

    assert_eq!(job_state(&job), Some("cancelled"));
    let patches = patches(&seen);
    assert_eq!(patches.len(), 2);
    assert_eq!(patches[1][1]["value"], "2");
    assert!(touches(&patches[1], "/spec/suspend"));
}

#[tokio::test]
async fn keeps_finished_suspend() {
    // Kubernetes refuses a suspend change on a failed Job, so only the state changes.
    let mut failed = job_json("running");
    failed["status"] = json!({"conditions": [{"type": "Failed", "status": "True"}]});
    let (client, seen) = body_client(move |method, _, _| match method {
        "GET" => (200, failed.clone()),
        "PATCH" => (200, job_json("tombstone")),
        _ => (404, status_json(404)),
    });

    fake_backend(client)
        .patch_state(&context(), "tombstone", true)
        .await
        .unwrap();

    let patches = patches(&seen);
    assert_eq!(patches.len(), 1);
    assert!(!touches(&patches[0], "/spec/suspend"));
    let state = format!("/metadata/annotations/{}", escape_pointer(STATE_ANNOTATION));
    assert!(touches(&patches[0], &state));
}

#[tokio::test]
async fn strips_after_conflict() {
    // A conflict re-reads the Job; only the attempt protection finalizer goes.
    let guarded = |version: &str| {
        let mut job = job_json("tombstone");
        job["metadata"]["resourceVersion"] = json!(version);
        job["metadata"]["finalizers"] = json!([PROTECTION_FINALIZER, "example.org/keep"]);
        job
    };
    let fresh = guarded("2");
    let (client, seen) = body_client(move |method, _, earlier| match (method, earlier) {
        ("GET", _) => (200, fresh.clone()),
        ("PATCH", 0) => (409, status_json(409)),
        ("PATCH", _) => (200, job_json("tombstone")),
        _ => (404, status_json(404)),
    });
    let stale: Job = serde_json::from_value(guarded("1")).expect("build job");

    fake_backend(client)
        .strip_finalizer(&context(), &stale)
        .await
        .unwrap();

    let patches = patches(&seen);
    assert_eq!(patches.len(), 2);
    assert_eq!(patches[1][1]["value"], "2");
    assert_eq!(patches[1][2]["value"], json!(["example.org/keep"]));
}

#[tokio::test]
async fn tombstones_absent_job() {
    // Cancel between ready and submit leaves no Job; terminal cleanup
    // must still converge instead of retrying forever.
    let backend = KubernetesBackend {
        client: fake_client(|_, _| (404, status_json(404))),
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };

    let evidence = backend
        .tombstone(&context(), &TombstoneSpec { terminal_ref: None })
        .await
        .unwrap();

    assert_eq!(evidence.backend_ref, "aruna-job-a1");
    assert_eq!(evidence.attempt_epoch, 7);
}

#[tokio::test]
async fn deletes_job_last() {
    // Deleting the Job before the accessories would make a cleanup retry
    // observe NotFound, discharging the obligation and leaking the PVC.
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let client = fake_client(move |method, path| {
        recorder
            .lock()
            .expect("record request")
            .push(format!("{method} {path}"));
        match (method, path) {
            ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, job_json("tombstone"))
            }
            ("GET", "/api/v1/namespaces/compute/pods") => (200, pod_list()),
            ("GET", "/api/v1/namespaces/compute/persistentvolumeclaims") => (
                200,
                json!({"apiVersion":"v1","kind":"PersistentVolumeClaimList","items":[]}),
            ),
            ("GET", "/api/v1/persistentvolumes") => (
                200,
                json!({"apiVersion":"v1","kind":"PersistentVolumeList","items":[]}),
            ),
            ("DELETE", "/api/v1/namespaces/compute/pods/task-pod") => {
                (200, core_object("Pod", "task-pod"))
            }
            ("DELETE", "/api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-ws") => {
                (200, core_object("PersistentVolumeClaim", "aruna-job-a1-ws"))
            }
            ("DELETE", "/api/v1/namespaces/compute/secrets/aruna-job-a1-env") => {
                (200, core_object("Secret", "aruna-job-a1-env"))
            }
            ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-logs")
            | ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-staged") => {
                (200, core_object("ConfigMap", "marker"))
            }
            ("DELETE", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, job_json("tombstone"))
            }
            _ => (404, status_json(404)),
        }
    });
    let backend = KubernetesBackend {
        client,
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };

    backend.cleanup(&context()).await.unwrap();

    let seen = seen.lock().expect("read requests").clone();
    for accessory in [
        "DELETE /api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-ws",
        "DELETE /api/v1/namespaces/compute/secrets/aruna-job-a1-env",
        "DELETE /api/v1/namespaces/compute/secrets/aruna-job-a1-mount",
        "DELETE /api/v1/namespaces/compute/configmaps/aruna-job-a1-logs",
        "DELETE /api/v1/namespaces/compute/configmaps/aruna-job-a1-staged",
    ] {
        assert!(seen.iter().any(|entry| entry == accessory), "{accessory}");
    }
    assert_eq!(
        seen.last().map(String::as_str),
        Some("DELETE /apis/batch/v1/namespaces/compute/jobs/aruna-job-a1")
    );
}

#[tokio::test]
async fn cleans_without_job() {
    // A submit that failed before its Job leaves a DataNode and the run Secret, which
    // cleanup deletes before it reports the Job absent; this fake has them gone already.
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let nodes = "/apis/kubedal.arunaengine.org/v1alpha1/namespaces/compute/datanodes";
    let client = fake_client(move |method, path| {
        recorder
            .lock()
            .expect("record request")
            .push(format!("{method} {path}"));
        let empty = |kind: &str| json!({"apiVersion": "v1", "kind": kind, "items": []});
        match (method, path) {
            ("GET", "/api/v1/namespaces/compute/pods") => (200, empty("PodList")),
            ("GET", "/api/v1/namespaces/compute/persistentvolumeclaims") => {
                (200, empty("PersistentVolumeClaimList"))
            }
            ("GET", "/api/v1/persistentvolumes") => (200, empty("PersistentVolumeList")),
            ("GET", path) if path == nodes => (
                200,
                json!({
                    "apiVersion": "kubedal.arunaengine.org/v1alpha1", "kind": "DataNodeList",
                    "items": [{
                        "apiVersion": "kubedal.arunaengine.org/v1alpha1", "kind": "DataNode",
                        "metadata": {"name": "in-job", "namespace": "compute"}
                    }]
                }),
            ),
            _ => (404, status_json(404)),
        }
    });
    let mut config = test_config();
    config.kubedal = Some(Box::new(crate::executor::config::KubedalMount {
        driver: "kubedal.arunaengine.org".to_string(),
        endpoint: "https://s3.example".to_string(),
        region: String::new(),
        cache: None,
    }));
    let backend = KubernetesBackend {
        client,
        config,
        policies: Vec::new(),
        server: String::new(),
    };

    let result = backend.cleanup(&context()).await;

    assert!(
        matches!(result, Err(BackendError::NotFound(_))),
        "{result:?}"
    );
    let seen = seen.lock().expect("read requests").clone();
    for accessory in [
        format!("DELETE {nodes}/in-job"),
        "DELETE /api/v1/namespaces/compute/secrets/aruna-job-a1-env".to_string(),
    ] {
        assert!(seen.contains(&accessory), "{accessory}");
    }
}

#[tokio::test]
async fn creates_data_volume() {
    // A session with a workspace and a recorded mount gets its data PV and PVC.
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let client = fake_client(move |method, path| {
        recorder
            .lock()
            .expect("record request")
            .push(format!("{method} {path}"));
        match (method, path) {
            ("POST", "/api/v1/persistentvolumes") => {
                (201, core_object("PersistentVolume", "aruna-job-a1-data"))
            }
            ("POST", "/api/v1/namespaces/compute/persistentvolumeclaims") => (
                201,
                core_object("PersistentVolumeClaim", "aruna-job-a1-data"),
            ),
            _ => (404, status_json(404)),
        }
    });
    let mut config = test_config();
    config.s3_mount_driver = Some("s3.csi.scality.com".to_string());
    let backend = KubernetesBackend {
        client,
        config,
        policies: Vec::new(),
        server: String::new(),
    };
    let mut spec = TaskSpec::new(context().attempt, "session:latest");
    spec.session = true;
    spec.workdir = Some("/work".to_string());
    backend.ensure_data(&context(), &spec).await.unwrap();
    assert!(seen.lock().expect("read requests").is_empty());

    spec.workspace = Some(aruna_core::compute::WorkspaceBinding {
        s3_endpoint: "https://s3.example".to_string(),
        bucket_name: "workspace-bucket".to_string(),
        region: String::new(),
    });
    backend.ensure_data(&context(), &spec).await.unwrap();
    assert!(seen.lock().expect("read requests").is_empty());

    spec.session_mount = Some(aruna_core::compute::SessionMount {
        prefix: "data/".to_string(),
        path: "/work/data".to_string(),
    });
    backend.ensure_data(&context(), &spec).await.unwrap();
    assert_eq!(
        seen.lock().expect("read requests").clone(),
        [
            "POST /api/v1/persistentvolumes",
            "POST /api/v1/namespaces/compute/persistentvolumeclaims",
        ]
    );
}

#[tokio::test]
async fn creates_session_node() {
    // With KubeDAL configured the session gets its own DataNode and no Mountpoint volume.
    let nodes = "/apis/kubedal.arunaengine.org/v1alpha1/namespaces/compute/datanodes";
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let client = fake_client(move |method, path| {
        recorder
            .lock()
            .expect("record request")
            .push(format!("{method} {path}"));
        match (method, path) {
            ("POST", path) if path == nodes => (201, core_object("DataNode", "aruna-job-a1-data")),
            ("POST", "/api/v1/namespaces/compute/secrets") => {
                (201, core_object("Secret", "aruna-job-a1-mount"))
            }
            _ => (404, status_json(404)),
        }
    });
    let mut config = test_config();
    config.s3_mount_driver = Some("s3.csi.scality.com".to_string());
    config.kubedal = Some(Box::new(crate::executor::config::KubedalMount {
        driver: "kubedal.arunaengine.org".to_string(),
        endpoint: "https://s3.example".to_string(),
        region: String::new(),
        cache: None,
    }));
    let backend = KubernetesBackend {
        client,
        config,
        policies: Vec::new(),
        server: String::new(),
    };
    let mut spec = TaskSpec::new(context().attempt, "session:latest");
    spec.session = true;
    spec.workspace = Some(aruna_core::compute::WorkspaceBinding {
        s3_endpoint: "https://s3.example".to_string(),
        bucket_name: "workspace-bucket".to_string(),
        region: String::new(),
    });
    spec.session_mount = Some(aruna_core::compute::SessionMount {
        prefix: "data/".to_string(),
        path: "/work/data".to_string(),
    });
    backend.ensure_data(&context(), &spec).await.unwrap();
    assert_eq!(
        seen.lock().expect("read requests").clone(),
        [
            "POST /api/v1/namespaces/compute/secrets".to_string(),
            format!("POST {nodes}")
        ]
    );
}

#[tokio::test]
async fn removes_data_volume() {
    // Cleanup finds the data mount through the shared s3-mount role label.
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let client = fake_client(move |method, path| {
        recorder
            .lock()
            .expect("record request")
            .push(format!("{method} {path}"));
        match (method, path) {
            ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, job_json("tombstone"))
            }
            ("GET", "/api/v1/namespaces/compute/pods") => (200, pod_list()),
            ("GET", "/api/v1/namespaces/compute/persistentvolumeclaims") => (
                200,
                json!({
                    "apiVersion":"v1","kind":"PersistentVolumeClaimList",
                    "items":[core_object("PersistentVolumeClaim", "aruna-job-a1-data")]
                }),
            ),
            ("GET", "/api/v1/persistentvolumes") => (
                200,
                json!({
                    "apiVersion":"v1","kind":"PersistentVolumeList",
                    "items":[core_object("PersistentVolume", "aruna-job-a1-data")]
                }),
            ),
            ("DELETE", "/api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-data") => (
                200,
                core_object("PersistentVolumeClaim", "aruna-job-a1-data"),
            ),
            ("DELETE", "/api/v1/persistentvolumes/aruna-job-a1-data") => {
                (200, core_object("PersistentVolume", "aruna-job-a1-data"))
            }
            ("DELETE", "/api/v1/namespaces/compute/pods/task-pod") => {
                (200, core_object("Pod", "task-pod"))
            }
            ("DELETE", "/api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-ws") => {
                (200, core_object("PersistentVolumeClaim", "aruna-job-a1-ws"))
            }
            ("DELETE", "/api/v1/namespaces/compute/secrets/aruna-job-a1-env") => {
                (200, core_object("Secret", "aruna-job-a1-env"))
            }
            ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-logs")
            | ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-staged") => {
                (200, core_object("ConfigMap", "marker"))
            }
            ("DELETE", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, job_json("tombstone"))
            }
            _ => (404, status_json(404)),
        }
    });
    let backend = KubernetesBackend {
        client,
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };

    backend.cleanup(&context()).await.unwrap();

    let seen = seen.lock().expect("read requests").clone();
    for volume in [
        "DELETE /api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-data",
        "DELETE /api/v1/persistentvolumes/aruna-job-a1-data",
    ] {
        assert!(seen.iter().any(|entry| entry == volume), "{volume}");
    }
}

#[tokio::test]
async fn cancels_without_logs() {
    // A stuck pod rejects log reads with 400; cancel must still complete.
    let client = fake_client(|method, path| match (method, path) {
        ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
            (200, job_json("running"))
        }
        ("PATCH", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
            (200, job_json("cancelled"))
        }
        ("GET", "/api/v1/namespaces/compute/pods") => (200, pod_list()),
        ("GET", "/api/v1/namespaces/compute/pods/task-pod/log") => (400, status_json(400)),
        ("DELETE", "/api/v1/namespaces/compute/pods/task-pod") => (
            200,
            json!({"apiVersion":"v1","kind":"Pod","metadata":{"name":"task-pod","uid":"pod-uid"}}),
        ),
        _ => (404, status_json(404)),
    });
    let backend = KubernetesBackend {
        client,
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };

    let evidence = backend.cancel(&context()).await.unwrap();

    match evidence {
        CancelEvidence::Stopped(status) => assert_eq!(status.phase, AttemptPhase::Cancelled),
        other => panic!("unexpected cancel evidence: {other:?}"),
    }
}

#[tokio::test]
async fn cancels_before_create() {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let backend = KubernetesBackend {
        client: fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record request")
                .push(format!("{method} {path}"));
            (404, status_json(404))
        }),
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };
    let context = context();
    let spec = TaskSpec::new(context.attempt.clone(), "registry.example/task:latest");
    let cancel = CancellationToken::new();
    cancel.cancel();

    let result = backend.submit(&context, &spec, &cancel).await;

    assert!(matches!(result, Err(BackendError::Cancelled)));
    assert!(seen.lock().expect("read requests").is_empty());
}

#[tokio::test]
async fn cancels_during_stage() {
    // Cancelling as the helper Pod is created must stop submit before the
    // stage exec and leave the Pod to cleanup.
    const STAGE_POD: &str = "DELETE /api/v1/namespaces/compute/pods/aruna-job-a1-stage";
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let created = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let recorder = seen.clone();
    let pod_created = created.clone();
    let client = fake_client(move |method, path| {
        recorder
            .lock()
            .expect("record request")
            .push(format!("{method} {path}"));
        match (method, path) {
            ("POST", "/api/v1/namespaces/compute/pods") => {
                pod_created.store(true, std::sync::atomic::Ordering::SeqCst);
                token.cancel();
                (200, core_object("Pod", "aruna-job-a1-stage"))
            }
            ("POST", "/apis/batch/v1/namespaces/compute/jobs")
            | ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, parked_job("active"))
            }
            ("GET", "/api/v1/namespaces/compute/pods") => {
                if pod_created.load(std::sync::atomic::Ordering::SeqCst) {
                    (200, stage_list())
                } else {
                    (
                        200,
                        json!({"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}),
                    )
                }
            }
            ("POST", "/api/v1/namespaces/compute/persistentvolumeclaims") => {
                (200, core_object("PersistentVolumeClaim", "aruna-job-a1-ws"))
            }
            (
                "PATCH",
                "/apis/networking.k8s.io/v1/namespaces/compute/networkpolicies/aruna-compute-deny",
            ) => (
                200,
                json!({
                    "apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy",
                    "metadata":{"name":"aruna-compute-deny","namespace":"compute"}
                }),
            ),
            ("PATCH", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, job_json("tombstone"))
            }
            ("DELETE", "/api/v1/namespaces/compute/pods/aruna-job-a1-stage") => {
                (200, core_object("Pod", "aruna-job-a1-stage"))
            }
            ("DELETE", "/api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-ws") => {
                (200, core_object("PersistentVolumeClaim", "aruna-job-a1-ws"))
            }
            ("DELETE", "/api/v1/namespaces/compute/secrets/aruna-job-a1-env") => {
                (200, core_object("Secret", "aruna-job-a1-env"))
            }
            ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-logs")
            | ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-staged") => {
                (200, core_object("ConfigMap", "marker"))
            }
            ("DELETE", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, job_json("tombstone"))
            }
            ("GET", "/api/v1/namespaces/compute/persistentvolumeclaims")
            | ("GET", "/api/v1/persistentvolumes") => (
                200,
                json!({"apiVersion":"v1","kind":"List","metadata":{},"items":[]}),
            ),
            _ => (404, status_json(404)),
        }
    });
    let backend = KubernetesBackend {
        client,
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };
    let context = context();
    let mut spec = TaskSpec::new(context.attempt.clone(), "registry.example/task:latest");
    spec.output_paths.push("/output/a".to_string());

    let result = backend.submit(&context, &spec, &cancel).await;

    assert!(matches!(result, Err(BackendError::Cancelled)), "{result:?}");
    let during_submit = seen.lock().expect("read requests").clone();
    assert!(!during_submit.iter().any(|entry| entry == STAGE_POD));

    backend.cleanup(&context).await.expect("cleanup succeeds");

    assert!(
        seen.lock()
            .expect("read requests")
            .iter()
            .any(|entry| entry == STAGE_POD),
        "cleanup must delete the stage helper Pod"
    );
}

#[tokio::test]
async fn cancels_after_stage() {
    // The fake client cannot speak the helper exec websocket, so the
    // deterministic post-staging cancel is taken at the DirectS3 Secret.
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let recorder = seen.clone();
    let client = fake_client(move |method, path| {
        recorder
            .lock()
            .expect("record request")
            .push(format!("{method} {path}"));
        match (method, path) {
            ("POST", "/api/v1/namespaces/compute/secrets") => {
                token.cancel();
                (200, core_object("Secret", "aruna-job-a1-env"))
            }
            ("POST", "/apis/batch/v1/namespaces/compute/jobs")
            | ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, parked_job("active"))
            }
            ("GET", "/api/v1/namespaces/compute/pods") => (
                200,
                json!({"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}),
            ),
            ("PATCH", _) => (
                200,
                json!({
                    "apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy",
                    "metadata":{"name":"aruna-compute-s3","namespace":"compute"}
                }),
            ),
            _ => (404, status_json(404)),
        }
    });
    let mut config = test_config();
    config.s3_cidrs.push("10.0.0.0/24".to_string());
    let backend = KubernetesBackend {
        client,
        config,
        policies: Vec::new(),
        server: String::new(),
    };
    let context = context();
    let mut spec = TaskSpec::new(context.attempt.clone(), "registry.example/task:latest");
    spec.staging_mode = StagingMode::DirectS3;
    spec.security.network = aruna_core::compute::NetworkAccess::S3Only;

    let result = backend.submit(&context, &spec, &cancel).await;

    assert!(matches!(result, Err(BackendError::Cancelled)), "{result:?}");
    assert!(
        !seen
            .lock()
            .expect("read requests")
            .iter()
            .any(|entry| entry == "PATCH /apis/batch/v1/namespaces/compute/jobs/aruna-job-a1"),
        "a cancelled submit must not unsuspend the Job"
    );
}

#[test]
fn delete_is_graceful() {
    let params = DeleteParams {
        grace_period_seconds: Some(30),
        preconditions: Some(Preconditions {
            uid: Some("uid".to_string()),
            resource_version: None,
        }),
        ..DeleteParams::default()
    };
    assert_ne!(params.grace_period_seconds, Some(0));
    assert_eq!(params.preconditions.unwrap().uid.as_deref(), Some("uid"));
}

#[test]
fn patch_tests_uid() {
    let job = Job {
        metadata: ObjectMeta {
            uid: Some("uid".to_string()),
            resource_version: Some("9".to_string()),
            ..ObjectMeta::default()
        },
        ..Job::default()
    };
    let patch = cas_patch(&job, vec![("/spec/suspend".to_string(), json!(false))]).unwrap();
    let value = serde_json::to_value(patch).unwrap();
    assert_eq!(value[0]["op"], "test");
    assert_eq!(value[0]["path"], "/metadata/uid");
}

#[test]
fn session_requires_egress() {
    let mut spec = TaskSpec::new(context().attempt, "session:latest");
    spec.session = true;
    let mut config = test_config();
    config.s3_cidrs.clear();
    assert!(validate_spec(&context(), &spec, &config).is_err());
    config.s3_cidrs.push("10.0.0.0/24".to_string());
    assert!(validate_spec(&context(), &spec, &config).is_ok());
    config.s3_cidrs.clear();
    spec.security.network = aruna_core::compute::NetworkAccess::Open;
    assert!(validate_spec(&context(), &spec, &config).is_ok());
}

#[test]
fn validates_helper_digest() {
    let config = KubernetesConfig {
        namespace: "compute".to_string(),
        storage_class: "csi".to_string(),
        helper_image: "helper:latest".to_string(),
        pull_deadline: Duration::from_secs(30),
        s3_cidrs: Vec::new(),
        s3_port: 443,
        s3_mount_driver: None,
        ..Default::default()
    };
    assert!(validate_config(&config).is_err());
}

#[tokio::test]
async fn accepts_task_images() {
    let backend = KubernetesBackend {
        client: fake_client(|_, _| (404, status_json(404))),
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };
    let cancel = CancellationToken::new();

    for image in [
        "registry.example/task:latest",
        "registry.example/task@sha256:0000000000000000000000000000000000000000000000000000000000000000",
    ] {
        let resolved = backend.resolve_image(image, &cancel).await.unwrap();
        let context = context();
        let spec = TaskSpec::new(context.attempt.clone(), resolved.clone());

        assert_eq!(resolved, image);
        assert!(validate_spec(&context, &spec, &backend.config).is_ok());
    }
}

#[test]
fn selector_is_stable() {
    assert_eq!(
        attempt_selector(&context()),
        "aruna-engine.org/job-id=job,aruna-engine.org/attempt=1"
    );
}

#[test]
fn rejects_disabled_mount() {
    // A disabled backend must refuse S3Mount specs before submission.
    let context = context();
    let mut spec = TaskSpec::new(context.attempt.clone(), "registry.example/task:latest");
    spec.staging_mode = StagingMode::S3Mount;
    assert!(matches!(
        validate_spec(&context, &spec, &test_config()),
        Err(BackendError::InvalidSpec(_))
    ));
}

#[tokio::test]
async fn gates_driver_check() {
    // Health probes the CSIDriver only when the S3-mount driver is set.
    fn probe_client(seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>) -> Client {
        fake_client(move |method, path| {
            seen.lock().expect("record request").push(path.to_string());
            if method == "POST" {
                return (
                    200,
                    json!({
                        "apiVersion":"authorization.k8s.io/v1",
                        "kind":"SelfSubjectAccessReview",
                        "status":{"allowed":true}
                    }),
                );
            }
            if path.contains("storageclasses") {
                return (
                    200,
                    json!({
                        "apiVersion":"storage.k8s.io/v1","kind":"StorageClass",
                        "metadata":{"name":"csi"},"provisioner":"driver"
                    }),
                );
            }
            if path.contains("csidrivers") {
                return (
                    200,
                    json!({
                        "apiVersion":"storage.k8s.io/v1","kind":"CSIDriver",
                        "metadata":{"name":"driver"},"spec":{}
                    }),
                );
            }
            if path.contains("serviceaccounts") {
                return (
                    200,
                    json!({
                        "apiVersion":"v1","kind":"ServiceAccount",
                        "metadata":{"name":crate::executor::config::DEFAULT_WORKLOAD_SA}
                    }),
                );
            }
            (
                200,
                json!({
                    "apiVersion":"v1","kind":"Namespace","metadata":{"name":"compute"}
                }),
            )
        })
    }

    let disabled = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let backend = KubernetesBackend {
        client: probe_client(disabled.clone()),
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };
    backend.health().await.unwrap();
    assert!(
        !disabled
            .lock()
            .expect("read requests")
            .iter()
            .any(|path| path.contains("csidrivers"))
    );

    let enabled = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut config = test_config();
    config.s3_mount_driver = Some("s3.csi.scality.com".to_string());
    let backend = KubernetesBackend {
        client: probe_client(enabled.clone()),
        config,
        policies: Vec::new(),
        server: String::new(),
    };
    backend.health().await.unwrap();
    assert!(
        enabled
            .lock()
            .expect("read requests")
            .iter()
            .any(|path| path.contains("csidrivers"))
    );
}

#[tokio::test]
async fn advertises_session_egress() {
    // Without S3 CIDRs an isolated session is refused at submit, so the
    // node must not advertise one the planner could still pick.
    let backend = KubernetesBackend {
        client: fake_client(|_, _| (200, json!({}))),
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };
    assert!(!backend.capabilities().session);

    let mut config = test_config();
    config.s3_cidrs.push("10.0.0.0/8".to_string());
    let backend = KubernetesBackend {
        client: fake_client(|_, _| (200, json!({}))),
        config,
        policies: Vec::new(),
        server: String::new(),
    };
    assert!(backend.capabilities().session);
}

#[tokio::test]
async fn applies_startup_policies() {
    // A pod keeps the policy it started with, so an upgraded node must
    // patch both of them before it serves an already running session.
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let client = fake_client(move |method, path| {
        recorder
            .lock()
            .expect("record requests")
            .push(format!("{method} {path}"));
        (
            200,
            json!({
                "apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy",
                "metadata":{"name":"aruna-compute-deny","namespace":"compute"}
            }),
        )
    });
    let mut config = test_config();
    config.s3_cidrs.push("10.0.0.0/8".to_string());
    let backend = KubernetesBackend {
        client,
        config,
        policies: Vec::new(),
        server: String::new(),
    };

    backend.apply_network().await.expect("the policies apply");

    let seen = seen.lock().expect("read requests").clone();
    let patched: Vec<&String> = seen
        .iter()
        .filter(|entry| entry.starts_with("PATCH"))
        .collect();
    assert_eq!(patched.len(), 2);
    assert!(
        patched
            .iter()
            .all(|entry| entry.contains("networkpolicies"))
    );
    assert!(patched[1].contains("aruna-compute-s3"));
}

#[tokio::test]
async fn patches_policy_manifest() {
    // The kind comes from discovery, so the apply must reach the plural
    // path of the operator's own kind in the compute namespace.
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = seen.clone();
    let client = fake_client(move |method, path| {
        recorder
            .lock()
            .expect("record requests")
            .push(format!("{method} {path}"));
        if path == "/apis/cilium.io/v2" {
            return (
                200,
                json!({
                    "kind":"APIResourceList","apiVersion":"v1",
                    "groupVersion":"cilium.io/v2",
                    "resources":[{
                        "name":"ciliumnetworkpolicies",
                        "singularName":"ciliumnetworkpolicy",
                        "namespaced":true,"kind":"CiliumNetworkPolicy",
                        "verbs":["create","get","patch"]
                    }]
                }),
            );
        }
        (
            200,
            json!({
                "apiVersion":"cilium.io/v2","kind":"CiliumNetworkPolicy",
                "metadata":{"name":"s3-ingress","namespace":"compute"}
            }),
        )
    });
    let object = serde_json::from_value(json!({
        "apiVersion":"cilium.io/v2","kind":"CiliumNetworkPolicy",
        "metadata":{"name":"s3-ingress","namespace":"compute"}
    }))
    .expect("build the manifest");
    let backend = KubernetesBackend {
        client,
        config: test_config(),
        policies: vec![PolicyManifest {
            source: std::path::PathBuf::from("policies.yaml"),
            object,
        }],
        server: String::new(),
    };

    backend
        .apply_manifests()
        .await
        .expect("the manifest applies");

    let seen = seen.lock().expect("read requests").clone();
    assert!(seen.iter().any(|entry| entry
        == "PATCH /apis/cilium.io/v2/namespaces/compute/ciliumnetworkpolicies/s3-ingress"));
}

const POD_START: &str = "2027-01-01T00:00:00Z";

fn probe_now(after: i64) -> Timestamp {
    let start: Timestamp = POD_START.parse().expect("parse pod start");
    Timestamp::from_second(start.as_second() + after).expect("build probe time")
}

fn task_pod(state: Value, started: &str) -> Pod {
    serde_json::from_value(json!({
        "apiVersion":"v1","kind":"Pod",
        "metadata":{
            "name":"task-pod","namespace":"compute","uid":"pod-uid",
            "labels":{ROLE_LABEL:"task"}
        },
        "status":{
            "phase":"Pending","startTime":started,
            "containerStatuses":[{
                "name":"task","image":"registry.example/task:1","imageID":"",
                "ready":false,"restartCount":0,"state":state
            }]
        }
    }))
    .expect("build task pod")
}

fn waiting_pod(reason: &str, started: &str) -> Pod {
    task_pod(
        json!({"waiting":{"reason":reason,"message":"pull access failed"}}),
        started,
    )
}

#[test]
fn fails_invalid_image() {
    // A malformed reference is permanent, so the deadline must not apply.
    let pod = waiting_pod("InvalidImageName", POD_START);
    let reason = pod_stuck_reason(&pod, Duration::from_secs(300), probe_now(1))
        .expect("reject invalid image");
    assert!(reason.contains("InvalidImageName"), "{reason}");
}

#[test]
fn fails_refused_pull() {
    // A registry refusal is final, so a single try already ends the attempt.
    let pod = task_pod(
        json!({"waiting":{"reason":"ErrImagePull","message":
            "failed to authorize: unexpected status from GET request: 403 Forbidden"}}),
        POD_START,
    );
    let reason = pod_stuck_reason(&pod, Duration::from_secs(300), probe_now(1))
        .expect("reject refused pull");
    assert!(reason.contains("403 Forbidden"), "{reason}");
    let pod = task_pod(
        json!({"waiting":{"reason":"ErrImagePull","message":"rpc error: manifest unknown"}}),
        POD_START,
    );
    assert!(pod_stuck_reason(&pod, Duration::from_secs(300), probe_now(1)).is_some());
}

// The parsing fixture table: only the published refusal texts refuse an
// attempt. Every unknown message, missing message, or non-pull reason stays
// retryable instead of being inferred into a failure.
#[test]
fn classifies_registry_refusals() {
    let fixtures = [
        ("ErrImagePull", "401 Unauthorized", true),
        ("ErrImagePull", "403 Forbidden", true),
        ("ErrImagePull", "404 Not Found", true),
        ("ErrImagePull", "manifest unknown", true),
        ("ErrImagePull", "name unknown", true),
        ("ErrImagePull", "pull access denied", true),
        ("ErrImagePull", "repository does not exist", true),
        ("ImagePullBackOff", "401 unauthorized", true),
        ("ErrImagePull", "connection reset by peer", false),
        ("ErrImagePull", "i/o timeout", false),
        ("ErrImagePull", "", false),
        ("InvalidImageName", "401 Unauthorized", false),
        ("CreateContainerError", "403 Forbidden", false),
    ];
    for (reason, message, refused) in fixtures {
        assert_eq!(
            pull_refused(reason, Some(message)),
            refused,
            "{reason}: {message}"
        );
    }
    assert!(!pull_refused("ErrImagePull", None));
}

#[test]
fn waits_pull_backoff() {
    // A registry blip inside the deadline must stay Running.
    let pod = waiting_pod("ImagePullBackOff", POD_START);
    assert_eq!(
        pod_stuck_reason(&pod, Duration::from_secs(30), probe_now(5)),
        None
    );
}

#[test]
fn fails_stalled_pull() {
    // Only a reason implying repeated failures may end the attempt, and
    // then only past the deadline.
    for reason in [
        "ImagePullBackOff",
        "CreateContainerConfigError",
        "CreateContainerError",
    ] {
        let pod = waiting_pod(reason, POD_START);
        let stuck = pod_stuck_reason(&pod, Duration::from_secs(30), probe_now(120))
            .expect("reject stalled pull");
        assert!(stuck.contains(reason), "{stuck}");
        assert!(stuck.contains("pull access failed"), "{stuck}");
    }
}

#[test]
fn waits_single_pull() {
    // The deadline starts at the Pod, so scheduling and volume attach time
    // count against it; one observed ErrImagePull is not repeated failure.
    let pod = waiting_pod("ErrImagePull", POD_START);
    assert_eq!(
        pod_stuck_reason(&pod, Duration::from_secs(30), probe_now(9_000)),
        None
    );
}

#[test]
fn ignores_running_pod() {
    let pod = task_pod(json!({"running":{"startedAt":POD_START}}), POD_START);
    assert_eq!(
        pod_stuck_reason(&pod, Duration::from_secs(30), probe_now(9_000)),
        None
    );
    assert!(task_started(&pod));
}

#[test]
fn keeps_exit_detail() {
    // Reason and message join plainly, and only the end of a long message
    // survives because that is where the failure shows.
    let terminated = |state: Value| -> Option<String> {
        let pod = task_pod(json!({ "terminated": state }), POD_START);
        let state = task_state(&pod).and_then(|state| state.terminated.clone());
        termination_detail(&state.expect("terminated state"))
    };

    assert_eq!(
        terminated(json!({"exitCode":2,"reason":"Error","message":" boom\n"})),
        Some("Error: boom".to_string())
    );
    assert_eq!(
        terminated(json!({"exitCode":2,"reason":"OOMKilled"})),
        Some("OOMKilled".to_string())
    );
    assert_eq!(terminated(json!({"exitCode":2})), None);
    assert_eq!(terminated(json!({"exitCode":2,"message":"  "})), None);

    let long = terminated(json!({"exitCode":2,"message":"a".repeat(4096) + "end"}))
        .expect("bounded detail");
    assert_eq!(long.len(), MAX_TERMINATION_DETAIL);
    assert!(long.ends_with("end"), "{long}");
}

#[test]
fn maps_job_times() {
    // Without these the task log has no duration and the walltime cap has
    // no anchor.
    let job: Job = serde_json::from_value(json!({
        "apiVersion":"batch/v1","kind":"Job",
        "metadata":{"name":"aruna-job-a1","namespace":"compute","uid":"job-uid"},
        "status":{
            "startTime":POD_START,
            "completionTime":"2027-01-01T00:01:00Z",
            "conditions":[{"type":"Complete","status":"True"}]
        }
    }))
    .expect("build job");

    let status = job_status(&job);

    assert_eq!(status.phase, AttemptPhase::Exited { code: 0 });
    assert_eq!(
        status.started_at_ms,
        u64::try_from(probe_now(0).as_millisecond()).ok()
    );
    assert_eq!(
        status.finished_at_ms,
        u64::try_from(probe_now(60).as_millisecond()).ok()
    );
}

#[tokio::test]
async fn prefers_pod_start() {
    // The Job publishes startTime only once its controller processed it, so
    // the running container is the earlier evidence.
    let client = fake_client(|method, path| match (method, path) {
        ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
            let mut job = job_json("running");
            job["status"] = json!({"active": 1, "ready": 1});
            (200, job)
        }
        ("GET", "/api/v1/namespaces/compute/pods") => {
            let pod = task_pod(json!({"running":{"startedAt":POD_START}}), POD_START);
            (
                200,
                json!({
                    "apiVersion":"v1","kind":"PodList","metadata":{},
                    "items":[serde_json::to_value(pod).expect("encode running pod")]
                }),
            )
        }
        _ => (404, status_json(404)),
    });
    let backend = KubernetesBackend {
        client,
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };

    let status = backend.status(&context()).await.unwrap();

    assert_eq!(status.phase, AttemptPhase::Running);
    assert_eq!(
        status.started_at_ms,
        u64::try_from(probe_now(0).as_millisecond()).ok()
    );
}

fn stuck_list() -> Value {
    let pod = waiting_pod("ImagePullBackOff", "2020-01-01T00:00:00Z");
    json!({
        "apiVersion":"v1","kind":"PodList","metadata":{},
        "items":[serde_json::to_value(pod).expect("encode stuck pod")]
    })
}

fn stuck_client() -> Client {
    fake_client(|method, path| match (method, path) {
        ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
            (200, job_json("running"))
        }
        ("GET", "/api/v1/namespaces/compute/pods") => (200, stuck_list()),
        _ => (404, status_json(404)),
    })
}

#[tokio::test]
async fn status_fails_stuck() {
    // The Job stays active forever, so the stuck Pod must drive the phase.
    let backend = KubernetesBackend {
        client: stuck_client(),
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };

    let status = backend.status(&context()).await.unwrap();

    match status.phase {
        AttemptPhase::SystemError { reason } => {
            assert!(reason.contains("ImagePullBackOff"), "{reason}");
        }
        other => panic!("unexpected phase: {other:?}"),
    }
}

const POD_END: &str = "2027-01-01T00:01:00Z";

fn failed_job() -> Value {
    let mut job = job_json("running");
    job["status"] = json!({
        "startTime": POD_START,
        "conditions": [{
            "type": "Failed", "status": "True", "reason": "BackoffLimitExceeded",
            "message": "Job has reached the specified backoff limit"
        }]
    });
    job
}

/// A task Pod whose task container ended with `code` and `reason`, plus the Pod status `fields`.
fn ended_pod(code: i32, reason: &str, fields: Value) -> Value {
    let terminated = json!({"terminated": {
        "exitCode": code, "reason": reason, "startedAt": POD_START, "finishedAt": POD_END
    }});
    let mut pod = serde_json::to_value(task_pod(terminated, POD_START)).expect("encode ended pod");
    let phase = match code {
        0 => "Succeeded",
        _ => "Failed",
    };
    pod["status"]["phase"] = json!(phase);
    if let (Some(object), Some(fields)) = (pod["status"].as_object_mut(), fields.as_object()) {
        object.extend(fields.clone());
    }
    pod
}

/// `pod` under its own `name`, created at `created`.
fn dated_pod(mut pod: Value, name: &str, created: &str) -> Value {
    pod["metadata"]["name"] = json!(name);
    pod["metadata"]["creationTimestamp"] = json!(created);
    pod
}

fn both_orders(first: &Value, second: &Value) -> [Vec<Value>; 2] {
    [
        vec![first.clone(), second.clone()],
        vec![second.clone(), first.clone()],
    ]
}

fn scheduler_preemption() -> Value {
    json!({
        "conditions": [{
            "type": "DisruptionTarget", "status": "True", "reason": "PreemptionByScheduler",
            "message": "default-scheduler: preempting to accommodate a higher priority pod"
        }]
    })
}

async fn ended_status(job: Value, pods: Vec<Value>) -> AttemptStatus {
    let client = fake_client(move |method, path| match (method, path) {
        ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => (200, job.clone()),
        ("GET", "/api/v1/namespaces/compute/pods") => (
            200,
            json!({"apiVersion":"v1","kind":"PodList","metadata":{},"items":pods.clone()}),
        ),
        _ => (404, status_json(404)),
    });
    let backend = KubernetesBackend {
        client,
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };
    backend.status(&context()).await.unwrap()
}

fn system_reason(status: AttemptStatus) -> String {
    match status.phase {
        AttemptPhase::SystemError { reason } => reason,
        other => panic!("unexpected phase: {other:?}"),
    }
}

#[tokio::test]
async fn evicted_pod_retryable() {
    // The kubelet killed the task for node pressure, so its exit code proves nothing about the job.
    let fields = json!({
        "reason": "Evicted",
        "message": "The node was low on resource: memory. ",
        "conditions": [{
            "type": "DisruptionTarget", "status": "True", "reason": "TerminationByKubelet",
            "message": "The node was low on resource: memory. "
        }]
    });

    let status = ended_status(failed_job(), vec![ended_pod(137, "Error", fields)]).await;

    let reason = system_reason(status);
    assert!(reason.contains("TerminationByKubelet"), "{reason}");
    assert!(reason.contains("low on resource"), "{reason}");
}

#[tokio::test]
async fn storage_eviction_permanent() {
    // The kubelet also evicts a Pod over its own storage limit, without the disruption condition.
    let fields = json!({
        "reason": "Evicted",
        "message": "Usage of EmptyDir volume \"scratch\" exceeds the limit \"4Gi\". "
    });

    let status = ended_status(failed_job(), vec![ended_pod(137, "Error", fields)]).await;

    assert_eq!(status.phase, AttemptPhase::Exited { code: 137 });
}

#[tokio::test]
async fn preempted_pod_retryable() {
    // A kubelet that sets no disruption condition still names the preemption in the Pod reason.
    let fields = json!({
        "reason": "Preempting",
        "message": "Preempted in order to admit critical pod"
    });

    let status = ended_status(failed_job(), vec![ended_pod(137, "Error", fields)]).await;

    assert!(system_reason(status).contains("Preempting"));
}

#[tokio::test]
async fn disruption_condition_retryable() {
    // Scheduler preemption, API eviction, taints and Pod garbage collection set only the condition.
    let pod = ended_pod(143, "Error", scheduler_preemption());

    let status = ended_status(failed_job(), vec![pod]).await;

    let reason = system_reason(status);
    assert!(reason.contains("PreemptionByScheduler"), "{reason}");
}

#[tokio::test]
async fn newest_pod_decides() {
    // Exit code and disruption come from the Pod the Job created last, in either list order.
    let preempted = ended_pod(143, "Error", scheduler_preemption());
    let failed = ended_pod(1, "Error", json!({}));

    let older = dated_pod(preempted.clone(), "task-a", POD_START);
    let newer = dated_pod(failed.clone(), "task-b", POD_END);
    for pods in both_orders(&older, &newer) {
        let status = ended_status(failed_job(), pods).await;
        assert_eq!(status.phase, AttemptPhase::Exited { code: 1 });
    }

    let older = dated_pod(failed, "task-a", POD_START);
    let newer = dated_pod(preempted, "task-b", POD_END);
    for pods in both_orders(&older, &newer) {
        let status = ended_status(failed_job(), pods).await;
        assert!(system_reason(status).contains("PreemptionByScheduler"));
    }
}

#[tokio::test]
async fn task_exit_permanent() {
    // The task's own nonzero exit, also a kill at its own memory limit, stays its failure.
    let status = ended_status(failed_job(), vec![ended_pod(1, "Error", json!({}))]).await;
    assert_eq!(status.phase, AttemptPhase::Exited { code: 1 });

    let status = ended_status(failed_job(), vec![ended_pod(137, "OOMKilled", json!({}))]).await;
    assert_eq!(status.phase, AttemptPhase::Exited { code: 137 });
    assert_eq!(status.detail.as_deref(), Some("OOMKilled"));
}

#[tokio::test]
async fn oom_zero_fails() {
    // An OOM kill never counts as a success, also when the container ended with zero.
    let mut job = job_json("running");
    job["status"] = json!({
        "startTime": POD_START, "completionTime": POD_END,
        "conditions": [{"type": "Complete", "status": "True"}]
    });
    let status = ended_status(job, vec![ended_pod(0, "OOMKilled", json!({}))]).await;
    assert!(
        matches!(status.phase, AttemptPhase::Failed { .. }),
        "oom-killed with exit 0 must be Failed, got {:?}",
        status.phase
    );
    assert_eq!(status.detail.as_deref(), Some("OOMKilled"));
}

#[tokio::test]
async fn deadline_exceeded_fails() {
    // A Job ended at its activeDeadlineSeconds exceeded its walltime, not the cluster.
    let mut job = failed_job();
    job["status"]["conditions"][0]["reason"] = json!("DeadlineExceeded");
    job["status"]["conditions"][0]["message"] =
        json!("Job was active longer than specified deadline");

    let status = ended_status(job.clone(), vec![]).await;
    assert_eq!(
        status.phase,
        AttemptPhase::Failed {
            reason: "walltime limit exceeded".to_string(),
        }
    );

    let status = ended_status(job, vec![ended_pod(143, "Error", json!({}))]).await;
    assert_eq!(
        status.phase,
        AttemptPhase::Failed {
            reason: "walltime limit exceeded".to_string(),
        }
    );
}

#[tokio::test]
async fn success_ignores_disruption() {
    // A completed Job stays a success beside an older disrupted Pod and under an unused condition.
    let mut job = job_json("running");
    job["status"] = json!({
        "startTime": POD_START, "completionTime": POD_END,
        "conditions": [{"type": "Complete", "status": "True"}]
    });
    let fields = json!({
        "conditions": [{
            "type": "DisruptionTarget", "status": "True", "reason": "EvictionByEvictionAPI"
        }]
    });
    let preempted = ended_pod(143, "Error", scheduler_preemption());
    let older = dated_pod(preempted, "task-a", POD_START);
    let newer = dated_pod(ended_pod(0, "Completed", fields), "task-b", POD_END);

    for pods in both_orders(&older, &newer) {
        let status = ended_status(job.clone(), pods).await;
        assert_eq!(status.phase, AttemptPhase::Exited { code: 0 });
    }
}

#[tokio::test]
async fn completed_job_succeeds() {
    // Only an older failed Pod is still listed, and the completed Job stays a success.
    let mut job = job_json("running");
    job["status"] = json!({
        "startTime": POD_START, "completionTime": POD_END,
        "conditions": [{"type": "Complete", "status": "True"}]
    });
    let failed = dated_pod(ended_pod(1, "Error", json!({})), "task-a", POD_START);

    let status = ended_status(job, vec![failed]).await;
    assert_eq!(status.phase, AttemptPhase::Exited { code: 0 });
    assert_eq!(status.detail, None);
}

#[tokio::test]
async fn skips_unstarted_logs() {
    // Terminal handling parks the job when log capture errors, so a Pod
    // that never started must report empty logs instead of failing.
    let backend = KubernetesBackend {
        client: stuck_client(),
        config: test_config(),
        policies: Vec::new(),
        server: String::new(),
    };

    let tails = backend
        .fetch_logs(&context(), &LogLimits::default())
        .await
        .unwrap();

    assert!(tails.stdout.is_empty());
    assert_eq!(tails.stdout_total, 0);
}

/// A backend whose API server lists `pods` and serves what `log` gives for a pod name, cut at
/// `limitBytes` as a kubelet cuts it.
fn log_backend(pods: Vec<Value>, log: fn(&str) -> Vec<u8>) -> (KubernetesBackend, Requests) {
    let seen = Requests::default();
    let recorder = seen.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let (pods, recorder) = (pods.clone(), recorder.clone());
        async move {
            let (parts, body) = request.into_parts();
            let bytes = body.collect_bytes().await.expect("read fake request");
            let (method, path) = (parts.method.to_string(), parts.uri.path().to_string());
            let limit = (parts.uri.query().unwrap_or_default().split('&'))
                .find_map(|pair| pair.strip_prefix("limitBytes=")?.parse().ok());
            let pod = (path.strip_prefix("/api/v1/namespaces/compute/pods/"))
                .and_then(|rest| rest.strip_suffix("/log"));
            let (status, body) = match (method.as_str(), pod) {
                ("GET", Some(pod)) => {
                    let mut text = log(pod);
                    text.truncate(limit.unwrap_or(usize::MAX));
                    (200, text)
                }
                ("GET", None) if path.ends_with("/pods") => {
                    let list = json!({"kind": "PodList", "metadata": {}, "items": pods});
                    (200, list.to_string().into_bytes())
                }
                ("POST", None) => (201, bytes.to_vec()),
                _ => (404, status_json(404).to_string().into_bytes()),
            };
            let text = String::from_utf8_lossy(&bytes).into_owned();
            (recorder.lock().expect("record request")).push((method, path, text));
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .body(kube::client::Body::from(body))
                    .expect("build fake response"),
            )
        }
    });
    (fake_backend(Client::new(service, "compute")), seen)
}

fn saved_logs(seen: &Requests) -> Value {
    let seen = seen.lock().expect("read requests");
    let saved = seen.iter().rfind(|(method, ..)| method == "POST");
    let record: Value = serde_json::from_str(&saved.expect("a logs record").2).expect("JSON");
    record["data"].clone()
}

fn small_limits() -> LogLimits {
    LogLimits {
        max_stream_bytes: 8192,
        ..LogLimits::default()
    }
}

#[tokio::test]
async fn fetches_log_end() {
    // A failed task names its reason last, so a long log loses its start and says so.
    let log = |_: &str| [vec![b'x'; 100 * 1024], b"last line".to_vec()].concat();
    let (backend, _) = log_backend(vec![ended_pod(1, "Error", json!({}))], log);

    let tails = backend.fetch_logs(&context(), &small_limits()).await;

    let tails = tails.unwrap();
    assert!(tails.stdout.ends_with(b"last line"), "the end is missing");
    assert_eq!(tails.stdout.len(), 8192);
    assert_eq!(tails.stdout_total, 100 * 1024 + 9);
    assert!(tails.stdout_truncated);
}

#[tokio::test]
async fn saves_log_end() {
    // The record outlives the pods, so it keeps the end of a long log as well.
    let log = |_: &str| [vec![b'x'; 600 * 1024], b"last line".to_vec()].concat();
    let (backend, seen) = log_backend(vec![ended_pod(0, "Completed", json!({}))], log);

    backend.save_logs(&context()).await.unwrap();

    let saved = saved_logs(&seen);
    let text = saved["stdout"].as_str().expect("saved text");
    assert!(text.ends_with("last line"), "the end is missing");
    assert_eq!(text.len(), 512 * 1024);
}

#[tokio::test]
async fn reads_binary_logs() {
    // Output that is no UTF-8 is still read, and its replaced bytes keep the record in bounds.
    let log = |_: &str| [vec![0xff; 600 * 1024], b"last line".to_vec()].concat();
    let (backend, seen) = log_backend(vec![ended_pod(1, "Error", json!({}))], log);

    backend.save_logs(&context()).await.unwrap();
    let tails = backend.fetch_logs(&context(), &small_limits()).await;

    let saved = saved_logs(&seen);
    let text = saved["stdout"].as_str().unwrap_or_else(|| {
        panic!("the log was not saved: {saved}");
    });
    assert!(text.ends_with("last line") && text.len() <= 512 * 1024);
    assert!(tails.unwrap().stdout.ends_with(b"last line"));
}

#[tokio::test]
async fn reads_newest_logs() {
    // The exit code comes from the Pod the Job created last, and so does the log.
    let older = dated_pod(ended_pod(143, "Error", json!({})), "task-a", POD_START);
    let newer = dated_pod(ended_pod(1, "Error", json!({})), "task-b", POD_END);
    for pods in both_orders(&older, &newer) {
        let (backend, seen) = log_backend(pods, |pod| pod.as_bytes().to_vec());

        let tails = backend.fetch_logs(&context(), &small_limits()).await;
        backend.save_logs(&context()).await.unwrap();

        assert_eq!(tails.unwrap().stdout, b"task-b");
        assert_eq!(saved_logs(&seen), json!({"stdout": "task-b"}));
    }
}

/// A completed Job that declares one literal output and one output pattern.
fn completed_job() -> Value {
    let mut job = job_json("running");
    job["metadata"]["annotations"]["aruna-engine.org/output-paths"] =
        json!(r#"["/out/result.txt","/out/*.csv"]"#);
    job["status"] = json!({"conditions": [{"type": "Complete", "status": "True"}]});
    job
}

// An export whose log read fails keeps that failure in the logs record, then removes the task
// pods and goes on, for a literal output and for a pattern.
#[tokio::test]
async fn export_keeps_unread() {
    for literal in [true, false] {
        let started = ended_pod(0, "Completed", json!({}));
        let (client, seen) = body_client(move |method, path, _| match (method, path) {
            ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, completed_job())
            }
            ("GET", "/api/v1/namespaces/compute/pods") => (
                200,
                json!({"apiVersion":"v1","kind":"PodList","metadata":{},"items":[started.clone()]}),
            ),
            ("GET", "/api/v1/namespaces/compute/pods/task-pod/log") => (503, status_json(503)),
            ("POST", "/api/v1/namespaces/compute/configmaps") => {
                (201, core_object("ConfigMap", "aruna-job-a1-logs"))
            }
            _ => (404, status_json(404)),
        });
        let backend = fake_backend(client);
        let outcome = match literal {
            true => (backend.fetch_output(&context(), "/out/result.txt").await).map(drop),
            false => (backend.list_outputs(&context(), "/out/*.csv").await).map(drop),
        };

        assert!(
            matches!(outcome, Err(BackendError::NotFound(_))),
            "only the refused helper pod ends the export"
        );
        let seen = seen.lock().expect("read requests");
        let position = |method: &str, path: &str| {
            (seen.iter()).position(|(known, at, _)| known == method && at == path)
        };
        let saved = position("POST", "/api/v1/namespaces/compute/configmaps");
        let removed = position("DELETE", "/api/v1/namespaces/compute/pods/task-pod");
        let (Some(saved), Some(removed)) = (saved, removed) else {
            panic!("the failure is kept and the pods are removed: {seen:?}");
        };
        assert!(saved < removed, "the failure is kept before the pods go");
        let record: Value = serde_json::from_str(&seen[saved].2).expect("a logs record");
        assert!(
            record["data"][UNREAD_KEY]
                .as_str()
                .is_some_and(|text| !text.is_empty())
        );
        assert!(
            record["data"].get("stdout").is_none(),
            "no empty logs are kept"
        );
    }
}

// A logs record that kept a failed read answers as an error, never as empty logs.
#[tokio::test]
async fn reports_kept_unread() {
    let client = fake_client(|method, path| match (method, path) {
        ("GET", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-logs") => {
            let mut record = core_object("ConfigMap", "aruna-job-a1-logs");
            record["data"] = json!({UNREAD_KEY: "Kubernetes API: unavailable"});
            (200, record)
        }
        _ => (404, status_json(404)),
    });

    let error = fake_backend(client)
        .fetch_logs(&context(), &LogLimits::default())
        .await
        .unwrap_err();

    assert!(
        matches!(&error, BackendError::Unavailable(reason) if reason.contains("unavailable")),
        "{error}"
    );
}

async fn drain_stream(
    mut rx: mpsc::Receiver<Result<Bytes, BackendError>>,
) -> Vec<Result<Bytes, BackendError>> {
    let mut items = Vec::new();
    while let Some(item) = rx.recv().await {
        items.push(item);
    }
    items
}

fn exec(bytes: &[u8], status: Result<(), BackendError>) -> (RangeBody, ExecJoin) {
    let reader: RangeBody = Box::pin(std::io::Cursor::new(bytes.to_vec()));
    (reader, Box::pin(std::future::ready(status)))
}

fn dropped() -> Result<(), BackendError> {
    Err(BackendError::Api("websocket reset".to_string()))
}

// A stream cut mid-range resumes at the last received byte instead of failing.
#[tokio::test]
async fn resumes_dropped_range() {
    let (tx, rx) = mpsc::channel(4);
    let opened = std::sync::Mutex::new(Vec::new());
    let open = |range| {
        opened.lock().unwrap().push(range);
        let (reader, join) = exec(b"defghij", Ok(()));
        std::future::ready(Ok((10, reader, join)))
    };

    let streamed = stream_ranges("/out/data", 10, exec(b"abc", dropped()), open, tx);
    let (_, items) = tokio::join!(streamed, drain_stream(rx));

    let bytes: Vec<u8> = items
        .into_iter()
        .flat_map(|item| item.expect("no range may fail").to_vec())
        .collect();
    assert_eq!(bytes, b"abcdefghij");
    assert_eq!(*opened.lock().unwrap(), vec![(3, 7)]);
}

// A link that drops every few bytes still finishes: each resume keeps the range end and
// asks only for the rest, and a try that moved bytes is not a failed try.
#[tokio::test]
async fn finishes_dropping_range() {
    let size = FETCH_RANGE_BYTES + 6;
    let (tx, mut rx) = mpsc::channel(4);
    let opened = std::sync::Mutex::new(Vec::new());
    let open = |(offset, length): (u64, u64)| {
        opened.lock().unwrap().push((offset, length));
        let tail = offset + length == size;
        // A third of a range at most per exec, and never past what was asked.
        let sent = length.min(FETCH_RANGE_BYTES / 3 + 1);
        let (reader, join) = match sent == length && tail {
            true => exec(&vec![1; sent as usize], Ok(())),
            false => exec(&vec![1; sent as usize], dropped()),
        };
        std::future::ready(Ok((size, reader, join)))
    };
    let first = exec(&vec![1; (FETCH_RANGE_BYTES / 3) as usize], dropped());

    let streamed = stream_ranges("/out/data", size, first, open, tx);
    let counted = async {
        let mut total = 0;
        while let Some(item) = rx.recv().await {
            total += item.expect("no range may fail").len() as u64;
        }
        total
    };
    let (_, total) = tokio::join!(streamed, counted);

    assert_eq!(total, size);
    let opened = opened.lock().unwrap();
    assert!(opened.iter().all(|(offset, length)| {
        offset + length == FETCH_RANGE_BYTES || offset + length == size
    }));
}

// A range that keeps dropping ends the output with its cause after bounded tries.
#[tokio::test]
async fn bounds_range_retries() {
    let (tx, rx) = mpsc::channel(4);
    let opened = std::sync::atomic::AtomicU32::new(0);
    let open = |_| {
        opened.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let (reader, join) = exec(b"", dropped());
        std::future::ready(Ok((10, reader, join)))
    };

    let streamed = stream_ranges("/out/data", 10, exec(b"ab", dropped()), open, tx);
    let (_, items) = tokio::join!(streamed, drain_stream(rx));

    // The first exec moved two bytes, so only the five empty resumes count.
    assert_eq!(opened.into_inner(), RANGE_TRIES);
    match items
        .last()
        .unwrap()
        .as_ref()
        .expect_err("the output must fail")
    {
        BackendError::Api(message) => assert_eq!(
            message,
            "output /out/data failed at byte 2 after 5 tries: backend api error: websocket reset"
        ),
        other => panic!("unexpected error: {other:?}"),
    }
}

// A file that changes between ranges must not be stitched together.
#[tokio::test]
async fn rejects_changed_size() {
    let (tx, rx) = mpsc::channel(4);
    let open = |_| {
        let (reader, join) = exec(b"cdefghijkl", Ok(()));
        std::future::ready(Ok((12, reader, join)))
    };

    let streamed = stream_ranges("/out/data", 10, exec(b"ab", dropped()), open, tx);
    let (_, items) = tokio::join!(streamed, drain_stream(rx));

    assert!(matches!(
        items.last().unwrap(),
        Err(BackendError::Conflict(message)) if message.contains("changed from 10 to 12")
    ));
}

// A size that never arrives in full is a transport failure: the exec status holds
// the real cause.
#[tokio::test]
async fn torn_size_joins() {
    let (mut reader, join) = exec(&[0, 0, 0], dropped());

    let Err(error) = read_size("/out/data", &mut reader, join).await else {
        panic!("a short size must fail");
    };
    assert!(matches!(&error, BackendError::Api(message) if message == "websocket reset"));

    // An older helper answers with a tar header, whose path is no size.
    let (mut reader, join) = exec(b"out/data\0\0\0\0", Ok(()));
    let Err(error) = read_size("/out/data", &mut reader, join).await else {
        panic!("a tar header must not pass as a size");
    };
    assert!(matches!(error, BackendError::InvalidSpec(_)));
}

/// What the exec of a helper that ended with `code` answers.
fn ended(code: &str) -> Result<(), BackendError> {
    let status = json!({
        "status": "Failure", "reason": "NonZeroExitCode",
        "message": format!("command terminated with non-zero exit code {code}"),
        "details": {"causes": [{"reason": "ExitCode", "message": code}]}
    });
    exec_result(serde_json::from_value(status).expect("an exec status"))
}

// A folder the helper may not read stays unreadable, so the job fails and is not tried again.
#[test]
fn unreadable_output_permanent() {
    let error = ended("5").unwrap_err();
    assert!(!error.retryable(), "{error}");
    assert!(ended("1").unwrap_err().retryable());
}

// The helper's own exit code for a missing output is a fact about the task; any other failed
// exec may pass.
#[tokio::test]
async fn missing_output_permanent() {
    let (mut reader, join) = exec(b"", ended("3"));
    let Err(error) = read_size("/out/result.txt", &mut reader, join).await else {
        panic!("a missing output must fail");
    };
    assert!(
        matches!(&error, BackendError::InvalidSpec(reason) if reason.contains("/out/result.txt")),
        "{error}"
    );

    let (mut reader, join) = exec(b"", ended("1"));
    let Err(error) = read_size("/out/result.txt", &mut reader, join).await else {
        panic!("a failed exec must fail");
    };
    assert!(error.retryable(), "{error}");
}

// A folder over the limits of a listing stays over them, so its job fails and names them.
#[test]
fn large_listing_permanent() {
    let error = ended("4").expect_err("a listing over its limits must fail");
    assert!(!error.retryable(), "{error}");
    let message = error.to_string();
    assert!(message.contains("100000 files"), "{message}");
    assert!(message.contains("16 MiB"), "{message}");
}

#[test]
fn checks_pod_uid() {
    let pod = |uid: Option<&str>, phase: &str| Pod {
        metadata: ObjectMeta {
            uid: uid.map(str::to_owned),
            ..Default::default()
        },
        status: Some(k8s_openapi::api::core::v1::PodStatus {
            phase: Some(phase.to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    };

    assert!(pod_settled(None, Some("uid-1")));
    assert!(pod_settled(
        Some(&pod(Some("uid-2"), "Running")),
        Some("uid-1")
    ));
    assert!(!pod_settled(
        Some(&pod(Some("uid-1"), "Pending")),
        Some("uid-1")
    ));
    assert!(pod_settled(
        Some(&pod(Some("uid-1"), "Running")),
        Some("uid-1")
    ));
    assert!(!same_pod_uid(&pod(Some("uid-2"), "Running"), Some("uid-1")));
    assert!(same_pod_uid(&pod(Some("uid-1"), "Running"), Some("uid-1")));
}
