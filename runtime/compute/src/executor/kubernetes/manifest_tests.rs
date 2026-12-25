//! Tests the Kubernetes manifests: selectors, resources, volumes, mounts and secrets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::compute::{AttemptRef, S3Mount, Secret, SessionMount, TaskInput, WorkspaceBinding};

use super::*;

fn context() -> FenceContext {
    FenceContext {
        attempt: AttemptRef::new("job", 1),
        attempt_epoch: 7,
        controller_generation: 3,
    }
}

fn config() -> KubernetesConfig {
    KubernetesConfig {
        namespace: "compute".to_string(),
        storage_class: "csi".to_string(),
        helper_image:
            "helper@sha256:0000000000000000000000000000000000000000000000000000000000000000"
                .to_string(),
        pull_deadline: std::time::Duration::from_secs(30),
        s3_cidrs: Vec::new(),
        s3_port: 443,
        s3_mount_driver: Some("s3.csi.scality.com".to_string()),
        ..Default::default()
    }
}

#[test]
fn stamps_worker_selector() {
    // Every pod of a declared worker site must be pinned to it, or the
    // advertised placement would be a claim Kubernetes never honours.
    let base = config();
    let mut config = base.clone();
    config.node_selector = BTreeMap::from([("zone".to_string(), "dc-b".to_string())]);
    config.service_account = "aruna-restricted".to_string();
    let spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    let layout = StageLayout::from_spec(&spec).unwrap();

    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &config, &layout).unwrap()).unwrap();
    let pod = &job["spec"]["template"]["spec"];
    assert_eq!(pod["nodeSelector"]["zone"], "dc-b");
    assert_eq!(pod["serviceAccountName"], "aruna-restricted");

    let helper = serde_json::to_value(helper_pod(&context(), &config, "drain").unwrap()).unwrap();
    assert_eq!(helper["spec"]["nodeSelector"]["zone"], "dc-b");
    assert_eq!(helper["spec"]["serviceAccountName"], "aruna-restricted");

    // Without a configured selector no pod carries an empty one.
    let plain =
        serde_json::to_value(job_manifest(&context(), &spec, &base, &layout).unwrap()).unwrap();
    assert!(plain["spec"]["template"]["spec"]["nodeSelector"].is_null());
}

#[test]
fn granted_matches_manifest() {
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    spec.output_paths.push("/output/a".to_string());
    spec.resources.ram_bytes = Some(2_048);
    spec.resources.max_walltime = Some(std::time::Duration::from_millis(1_500));
    let mut config = config();
    config.default_cpu_cores = Some(3);
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &config, &layout).unwrap()).unwrap();
    let granted = granted_resources(&spec, &config).unwrap();
    let limits = &job["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"];
    assert_eq!(limits["cpu"], "3");
    assert_eq!(granted.nano_cpus, Some(3_000_000_000));
    assert_eq!(limits["memory"], "2048");
    assert_eq!(granted.ram_bytes, Some(2_048));
    assert!(limits["ephemeral-storage"].is_null());
    assert_eq!(granted.disk_bytes, None);
    assert_eq!(job["spec"]["activeDeadlineSeconds"], 1);
    assert_eq!(granted.walltime_ms, Some(1_000));
    assert_eq!(granted.workspace_bytes, Some(workspace_bytes(&spec)));
    spec.staging_mode = StagingMode::DirectS3;
    assert_eq!(
        granted_resources(&spec, &config).unwrap().workspace_bytes,
        None
    );
}

#[test]
fn bounds_task_resources() {
    // The stored envelope wins, the backend default fills a gap, and an
    // attempt neither of them bounds never becomes a manifest.
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    spec.resources.cpu_cores = Some(4);
    spec.resources.ram_bytes = Some(2_048);
    spec.resources.disk_bytes = Some(4_096);
    let layout = StageLayout::from_spec(&spec).unwrap();

    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &config(), &layout).unwrap()).unwrap();
    let limits = &job["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"];
    assert_eq!(limits["cpu"], "4");
    assert_eq!(limits["memory"], "2048");
    assert_eq!(limits["ephemeral-storage"], "4096");

    let empty = TaskSpec::new(context().attempt, "registry.example/task:latest");
    let job = serde_json::to_value(job_manifest(&context(), &empty, &config(), &layout).unwrap())
        .unwrap();
    let limits = &job["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"];
    assert_eq!(limits["cpu"], "2");
    assert_eq!(limits["memory"], (2u64 * 1024 * 1024 * 1024).to_string());

    let mut unbounded = config();
    unbounded.default_cpu_cores = None;
    unbounded.default_mem_bytes = None;
    assert!(job_manifest(&context(), &empty, &unbounded, &layout).is_err());
}

#[test]
fn uses_rwop_only() {
    let pvc = pvc_manifest(&context(), &config(), 1024).unwrap();
    assert_eq!(
        pvc.spec.unwrap().access_modes.unwrap(),
        ["ReadWriteOncePod"]
    );
}

#[test]
fn gates_task_start() {
    let mut spec = TaskSpec::new(
        context().attempt,
        "task@sha256:0000000000000000000000000000000000000000000000000000000000000000",
    );
    spec.inputs.push(TaskInput::from_bytes("/input/a", "a"));
    spec.output_paths.push("/output/a".to_string());
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    assert_eq!(pod.init_containers.unwrap().len(), 1);
    assert!(pod.containers[0].startup_probe.is_some());
}

#[test]
fn keeps_exit_evidence() {
    // The task container must fall back to its logs, or a non-zero exit
    // leaves no terminated message behind.
    let spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    assert_eq!(
        pod.containers[0].termination_message_policy.as_deref(),
        Some("FallbackToLogsOnError")
    );
}

#[test]
fn runs_without_workspace() {
    for (mode, session) in [(StagingMode::Files, true), (StagingMode::S3Mount, false)] {
        let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
        spec.staging_mode = mode;
        spec.session = session;
        let layout = StageLayout::from_spec(&spec).unwrap();
        let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
        let pod = job.spec.unwrap().template.spec.unwrap();

        assert!(pod.volumes.unwrap_or_default().is_empty());
        assert!(pod.init_containers.unwrap_or_default().is_empty());
        assert!(pod.containers[0].startup_probe.is_none());
        assert_eq!(
            granted_resources(&spec, &config()).unwrap().workspace_bytes,
            None
        );
    }
}

#[test]
fn session_uses_s3() {
    let mut spec = TaskSpec::new(context().attempt, "registry.example/session:latest");
    spec.session = true;
    spec.workdir = Some("/work".to_string());
    spec.inputs.push(TaskInput::from_bytes(
        "/inputs/requirements.txt",
        b"numpy".to_vec(),
    ));
    spec.secret_env.insert(
        "AWS_ACCESS_KEY_ID".to_string(),
        Secret::new("session-access"),
    );
    spec.secret_env.insert(
        "AWS_SECRET_ACCESS_KEY".to_string(),
        Secret::new("session-secret"),
    );
    let layout = StageLayout::from_spec(&spec).unwrap();
    for (network, label) in [
        (NetworkAccess::Isolated, "s3"),
        (NetworkAccess::Open, "task"),
    ] {
        spec.security.network = network;
        let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
        let template = job.spec.unwrap().template;
        assert_eq!(
            template.metadata.unwrap().labels.unwrap()["aruna-engine.org/network"],
            label
        );
        let pod = template.spec.unwrap();
        let task = &pod.containers[0];
        assert_eq!(
            task.env_from.as_ref().unwrap()[0]
                .secret_ref
                .as_ref()
                .unwrap()
                .name,
            secret_name(&context().attempt.external_name())
        );
        assert!(
            task.env
                .as_ref()
                .unwrap()
                .iter()
                .all(|entry| entry.name != "AWS_SECRET_ACCESS_KEY")
        );
        assert!(task.volume_mounts.as_ref().unwrap().iter().any(|mount| {
            mount.mount_path == "/inputs/requirements.txt" && mount.read_only == Some(true)
        }));
    }
}

#[test]
fn mounts_through_kubedal() {
    // KubeDAL reads the run's own DataNode: this node's gateway, the view bucket and the
    // run secret, read only, as one inline FUSE volume with a sub path per input.
    let mut kubedal = config();
    kubedal.kubedal = Some(Box::new(crate::executor::config::KubedalMount {
        driver: "kubedal.arunaengine.org".to_string(),
        endpoint: "https://s3.node-2.example".to_string(),
        region: "us-east-1".to_string(),
        cache: None,
    }));
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    spec.staging_mode = StagingMode::S3Mount;
    spec.s3_mounts.push(S3Mount {
        bucket: "in-run".to_string(),
        key: "db/bakta.db".to_string(),
        path: "/db/bakta.db".to_string(),
        cached: false,
    });
    spec.secret_env
        .insert("access_key_id".to_string(), Secret::new("temporary-access"));
    spec.secret_env.insert(
        "secret_access_key".to_string(),
        Secret::new("temporary-secret"),
    );
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &kubedal, &layout).unwrap()).unwrap();
    let pod = &job["spec"]["template"]["spec"];
    let volume = pod["volumes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|volume| volume.get("csi").is_some())
        .expect("inline volume");
    let name = mount_name(&context().attempt.external_name(), 0);
    assert_eq!(volume["csi"]["driver"], "kubedal.arunaengine.org");
    assert_eq!(volume["csi"]["readOnly"], true);
    assert_eq!(volume["csi"]["volumeAttributes"]["dataNode"], name.as_str());
    assert_eq!(volume["csi"]["volumeAttributes"]["mount"], "fuse-read-only");
    assert!(volume.get("persistentVolumeClaim").is_none());
    let mounts = pod["containers"][0]["volumeMounts"].as_array().unwrap();
    assert!(mounts.iter().any(|mount| mount["subPath"] == "db/bakta.db"
        && mount["mountPath"] == "/db/bakta.db"
        && mount["readOnly"] == true));
    let node = data_node_manifest(&context(), &kubedal, 0, "in-run").unwrap();
    assert_eq!(node["kind"], "DataNode");
    assert_eq!(node["spec"]["read_only"], true);
    assert_eq!(node["spec"]["config"]["bucket"], "in-run");
    assert_eq!(
        node["spec"]["config"]["endpoint"],
        "https://s3.node-2.example"
    );
    assert_eq!(
        node["spec"]["secretRef"]["name"],
        secret_name(&context().attempt.external_name()).as_str()
    );
    assert_eq!(node["metadata"]["labels"][ROLE_LABEL], "s3-mount");
    assert!(data_node_manifest(&context(), &config(), 0, "in-run").is_err());
}

#[test]
fn kubedal_caches_inputs() {
    // Cached inputs come from a KubeDAL file list with the shared scope; others stay FUSE.
    let mut cached = config();
    cached.kubedal = Some(Box::new(crate::executor::config::KubedalMount {
        driver: "kubedal.arunaengine.org".to_string(),
        endpoint: "https://s3.node-2.example".to_string(),
        region: "us-east-1".to_string(),
        cache: Some(KubedalCache {
            scope: "node-2".to_string(),
            worker_labels: BTreeMap::from([("cache".to_string(), "large".to_string())]),
        }),
    }));
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    spec.staging_mode = StagingMode::S3Mount;
    for (key, cached) in [("db/bakta.db", true), ("reads.fq", false)] {
        spec.s3_mounts.push(S3Mount {
            bucket: "in-run".to_string(),
            key: key.to_string(),
            path: format!("/{key}"),
            cached,
        });
    }
    spec.secret_env
        .insert("access_key_id".to_string(), Secret::new("temporary-access"));
    spec.secret_env.insert(
        "secret_access_key".to_string(),
        Secret::new("temporary-secret"),
    );
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &cached, &layout).unwrap()).unwrap();
    let pod = &job["spec"]["template"]["spec"];
    let name = context().attempt.external_name();
    let volumes = pod["volumes"].as_array().unwrap();
    let volume = |volume: &str| {
        volumes
            .iter()
            .find(|entry| entry["name"] == volume)
            .unwrap_or_else(|| panic!("volume {volume}"))
    };
    let list = volume(&cache_name(&name, 0));
    assert_eq!(list["csi"]["readOnly"], true);
    assert_eq!(
        list["csi"]["volumeAttributes"]["manifest"],
        CACHE_MANIFEST_KEY
    );
    assert_eq!(
        list["csi"]["volumeAttributes"]["dataNode"],
        mount_name(&name, 0).as_str()
    );
    let fuse = volume(&mount_name(&name, 0));
    assert_eq!(fuse["csi"]["volumeAttributes"]["mount"], "fuse-read-only");
    let mounts = pod["containers"][0]["volumeMounts"].as_array().unwrap();
    let source = |path: &str| {
        mounts
            .iter()
            .find(|mount| mount["mountPath"] == path)
            .map(|mount| mount["name"].clone())
    };
    assert_eq!(source("/db/bakta.db"), Some(json!(cache_name(&name, 0))));
    assert_eq!(source("/reads.fq"), Some(json!(mount_name(&name, 0))));
    let preferred =
        &pod["affinity"]["nodeAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"][0];
    assert_eq!(
        preferred["preference"]["matchExpressions"][0],
        json!({"key":"cache","operator":"In","values":["large"]})
    );
    let node = data_node_manifest(&context(), &cached, 0, "in-run").unwrap();
    assert_eq!(node["spec"]["cacheScope"], "node-2");
    let session = session_node_manifest(&context(), &cached, "work").unwrap();
    assert!(session["spec"].get("cacheScope").is_none());

    // Without a configured cache, the same spec mounts everything through FUSE.
    cached.kubedal.as_mut().unwrap().cache = None;
    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &cached, &layout).unwrap()).unwrap();
    let pod = &job["spec"]["template"]["spec"];
    assert_eq!(pod["volumes"].as_array().unwrap().len(), 1);
    assert!(pod["affinity"].is_null());
    let node = data_node_manifest(&context(), &cached, 0, "in-run").unwrap();
    assert!(node["spec"].get("cacheScope").is_none());
}

#[test]
fn mounts_s3_inputs() {
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    spec.staging_mode = StagingMode::S3Mount;
    spec.s3_mounts.push(S3Mount {
        bucket: "input-bucket".to_string(),
        key: "data/input.txt".to_string(),
        path: "/input.txt".to_string(),
        cached: false,
    });
    spec.secret_env
        .insert("access_key_id".to_string(), Secret::new("temporary-access"));
    spec.secret_env.insert(
        "secret_access_key".to_string(),
        Secret::new("temporary-secret"),
    );
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    let mount = pod.containers[0]
        .volume_mounts
        .as_ref()
        .unwrap()
        .iter()
        .find(|mount| mount.mount_path == "/input.txt")
        .unwrap();
    assert_eq!(mount.sub_path.as_deref(), Some("data/input.txt"));
    assert_eq!(mount.read_only, Some(true));

    let pv =
        serde_json::to_value(mount_pv_manifest(&context(), &config(), 0, "input-bucket").unwrap())
            .unwrap();
    assert_eq!(pv["spec"]["csi"]["driver"], "s3.csi.scality.com");
    assert_eq!(
        pv["spec"]["csi"]["volumeAttributes"]["bucketName"],
        "input-bucket"
    );
    assert_eq!(
        pv["spec"]["csi"]["nodePublishSecretRef"]["name"],
        "aruna-job-a1-env"
    );
    assert_eq!(pv["spec"]["csi"]["readOnly"], true);
}

#[test]
fn stages_pinned_input() {
    // A version-pinned input is delivered as a read-only copy in the
    // per-attempt workspace; no CSI volume can serve a version.
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    spec.inputs
        .push(TaskInput::from_bytes("/in/data.csv", "a,b"));
    spec.output_paths.push("/out/report.txt".to_string());
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();

    let mount = pod.containers[0]
        .volume_mounts
        .as_ref()
        .unwrap()
        .iter()
        .find(|mount| mount.mount_path == "/in/data.csv")
        .unwrap();
    assert_eq!(mount.name, "workspace");
    assert_eq!(mount.sub_path.as_deref(), Some("in/data.csv"));
    assert_eq!(mount.read_only, Some(true));

    let volumes: Vec<_> = pod
        .volumes
        .unwrap()
        .into_iter()
        .map(|volume| volume.name)
        .collect();
    assert_eq!(volumes, ["workspace", "marker", "tools"]);
    assert_eq!(pod.init_containers.unwrap().len(), 1);
    assert!(pod.containers[0].startup_probe.is_some());
}

#[test]
fn isolates_mount_secret() {
    // KubeDAL merges every Secret key into the OpenDAL config, which reads AWS_* names as
    // aliases; the session DataNode's Secret must hold the two mount keys and nothing else.
    let mut spec = session_spec();
    spec.secret_env.insert(
        "AWS_SESSION_TOKEN".to_string(),
        Secret::new("session-token"),
    );
    let secret = mount_secret_manifest(&context(), &config(), &spec).unwrap();
    assert_eq!(secret.metadata.name.as_deref(), Some("aruna-job-a1-mount"));
    assert_eq!(secret.metadata.labels.unwrap()[ROLE_LABEL], "credentials");
    assert_eq!(
        secret.string_data.unwrap(),
        BTreeMap::from([
            ("access_key_id".to_string(), "session-access".to_string()),
            (
                "secret_access_key".to_string(),
                "session-secret".to_string()
            ),
        ])
    );
}

#[test]
fn uses_configured_driver() {
    let mut config = config();
    config.s3_mount_driver = Some("s3.csi.example.org".to_string());
    let pv =
        serde_json::to_value(mount_pv_manifest(&context(), &config, 0, "input-bucket").unwrap())
            .unwrap();
    assert_eq!(pv["spec"]["csi"]["driver"], "s3.csi.example.org");
}

fn session_spec() -> TaskSpec {
    let mut spec = TaskSpec::new(context().attempt, "registry.example/session:latest");
    spec.session = true;
    spec.workdir = Some("/work".to_string());
    spec.workspace = Some(WorkspaceBinding {
        s3_endpoint: "https://s3.example".to_string(),
        bucket_name: "workspace-bucket".to_string(),
        region: "us-east-1".to_string(),
    });
    spec.session_mount = Some(SessionMount {
        prefix: "data/".to_string(),
        path: "/work/data".to_string(),
    });
    spec.secret_env.insert(
        "AWS_ACCESS_KEY_ID".to_string(),
        Secret::new("session-access"),
    );
    spec.secret_env.insert(
        "AWS_SECRET_ACCESS_KEY".to_string(),
        Secret::new("session-secret"),
    );
    spec
}

#[test]
fn mounts_session_data() {
    // The workspace bucket's data prefix shows up writable below the workdir.
    let spec = session_spec();
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    let mounts = pod.containers[0].volume_mounts.clone().unwrap();
    assert!(mounts.iter().any(|mount| mount.mount_path == "/work"));
    let data = mounts
        .iter()
        .find(|mount| mount.mount_path == "/work/data")
        .unwrap();
    assert_eq!(data.name, "aruna-job-a1-data");
    assert_eq!(data.read_only, Some(false));
    let volume = pod
        .volumes
        .unwrap()
        .into_iter()
        .find(|volume| volume.name == "aruna-job-a1-data")
        .unwrap();
    assert_eq!(
        volume.persistent_volume_claim.unwrap().claim_name,
        "aruna-job-a1-data"
    );

    let pv = serde_json::to_value(
        data_pv_manifest(&context(), &config(), "workspace-bucket", "data/").unwrap(),
    )
    .unwrap();
    assert_eq!(pv["metadata"]["name"], "aruna-job-a1-data");
    assert_eq!(pv["metadata"]["labels"][ROLE_LABEL], "s3-mount");
    assert_eq!(pv["metadata"]["annotations"][EPOCH_ANNOTATION], "7");
    assert_eq!(
        pv["spec"]["mountOptions"],
        json!([
            "uid=65534",
            "gid=65534",
            "allow-other",
            "prefix=data/",
            "allow-delete",
            "allow-overwrite",
            "file-mode=0644",
            "dir-mode=0755"
        ])
    );
    assert_eq!(pv["spec"]["csi"]["readOnly"], false);
    assert_eq!(
        pv["spec"]["csi"]["volumeAttributes"]["bucketName"],
        "workspace-bucket"
    );
    assert_eq!(
        pv["spec"]["csi"]["nodePublishSecretRef"]["name"],
        "aruna-job-a1-env"
    );
    let pvc = serde_json::to_value(data_pvc_manifest(&context(), &config()).unwrap()).unwrap();
    assert_eq!(pvc["metadata"]["labels"][ROLE_LABEL], "s3-mount");
    assert_eq!(pvc["metadata"]["annotations"][EPOCH_ANNOTATION], "7");
    assert_eq!(pvc["spec"]["volumeName"], "aruna-job-a1-data");

    let secret = secret_manifest(&context(), &config(), &spec).unwrap();
    let data = secret.string_data.unwrap();
    assert_eq!(data["access_key_id"], "session-access");
    assert_eq!(data["secret_access_key"], "session-secret");
    assert_eq!(data["AWS_ACCESS_KEY_ID"], "session-access");
}

#[test]
fn workspace_run_reaches() {
    // A batch run bound to its bucket gets the credential, endpoint and S3-only egress.
    let mut spec = session_spec();
    spec.session = false;
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &config(), &layout).unwrap()).unwrap();
    let template = &job["spec"]["template"];
    assert_eq!(
        template["metadata"]["labels"]["aruna-engine.org/network"],
        "s3"
    );
    let container = &template["spec"]["containers"][0];
    assert_eq!(
        container["envFrom"][0]["secretRef"]["name"],
        "aruna-job-a1-env"
    );
    let env = container["env"].as_array().unwrap();
    assert!(
        env.iter()
            .any(|entry| entry["name"] == "AWS_ENDPOINT_URL"
                && entry["value"] == "https://s3.example")
    );
    assert!(
        env.iter()
            .any(|entry| entry["name"] == "ARUNA_WORKSPACE_BUCKET"
                && entry["value"] == "workspace-bucket")
    );
    let volumes = template["spec"]["volumes"].as_array().unwrap();
    assert!(
        volumes
            .iter()
            .all(|volume| volume["name"] != "aruna-job-a1-data")
    );

    // An unbound batch run stays without any network.
    spec.workspace = None;
    spec.secret_env.clear();
    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &config(), &layout).unwrap()).unwrap();
    let template = &job["spec"]["template"];
    assert_eq!(
        template["metadata"]["labels"]["aruna-engine.org/network"],
        "none"
    );
    assert!(
        template["spec"]["containers"][0]["envFrom"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn mounts_session_kubedal() {
    // With KubeDAL the data volume never uses the driver wide Mountpoint endpoint.
    let spec = session_spec();
    let mut config = config();
    config.kubedal = Some(Box::new(crate::executor::config::KubedalMount {
        driver: "kubedal.arunaengine.org".to_string(),
        endpoint: "https://s3.node-2.example".to_string(),
        region: "us-east-1".to_string(),
        cache: None,
    }));
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &config, &layout).unwrap()).unwrap();
    let pod = &job["spec"]["template"]["spec"];
    let volume = pod["volumes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|volume| volume["name"] == "aruna-job-a1-data")
        .unwrap();
    assert!(volume.get("persistentVolumeClaim").is_none());
    assert_eq!(volume["csi"]["driver"], "kubedal.arunaengine.org");
    assert_eq!(volume["csi"]["readOnly"], false);
    let attributes = &volume["csi"]["volumeAttributes"];
    assert_eq!(attributes["dataNode"], "aruna-job-a1-data");
    assert_eq!(attributes["mount"], "fuse-read-write");
    assert_eq!(attributes["path"], "data/");
    let mounts = pod["containers"][0]["volumeMounts"].as_array().unwrap();
    assert!(
        mounts
            .iter()
            .any(|mount| mount["mountPath"] == "/work/data" && mount["readOnly"] == false)
    );
    let node = session_node_manifest(&context(), &config, "workspace-bucket").unwrap();
    assert_eq!(node["metadata"]["name"], "aruna-job-a1-data");
    assert_eq!(node["metadata"]["labels"][ROLE_LABEL], "s3-mount");
    assert_eq!(node["spec"]["read_only"], false);
    assert_eq!(node["spec"]["config"]["bucket"], "workspace-bucket");
    assert_eq!(
        node["spec"]["config"]["endpoint"],
        "https://s3.node-2.example"
    );
    assert_eq!(node["spec"]["secretRef"]["name"], "aruna-job-a1-mount");

    // The whole bucket needs no path; KubeDAL alone also enables the mount.
    let mut spec = spec;
    spec.session_mount.as_mut().unwrap().prefix = String::new();
    config.s3_mount_driver = None;
    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &config, &layout).unwrap()).unwrap();
    let volume = job["spec"]["template"]["spec"]["volumes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|volume| volume["name"] == "aruna-job-a1-data")
        .cloned()
        .unwrap();
    assert!(volume["csi"]["volumeAttributes"].get("path").is_none());
}

#[test]
fn mounts_chosen_prefix() {
    // The submission picks the bucket slice and the folder it appears at;
    // the whole bucket needs no prefix option at all.
    let mut spec = session_spec();
    spec.session_mount = Some(SessionMount {
        prefix: "raw/2024/".to_string(),
        path: "/work/project/raw".to_string(),
    });
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    let mounts = pod.containers[0].volume_mounts.clone().unwrap();
    let data = mounts
        .iter()
        .find(|mount| mount.name == "aruna-job-a1-data")
        .unwrap();
    assert_eq!(data.mount_path, "/work/project/raw");
    assert!(mounts.iter().all(|mount| mount.mount_path != "/work/data"));
    let pv = serde_json::to_value(
        data_pv_manifest(&context(), &config(), "workspace-bucket", "raw/2024/").unwrap(),
    )
    .unwrap();
    assert_eq!(pv["spec"]["mountOptions"][3], "prefix=raw/2024/");

    let whole = serde_json::to_value(
        data_pv_manifest(&context(), &config(), "workspace-bucket", "").unwrap(),
    )
    .unwrap();
    let options = whole["spec"]["mountOptions"].as_array().unwrap();
    assert!(
        options
            .iter()
            .all(|option| !option.as_str().unwrap().starts_with("prefix="))
    );
    assert!(options.iter().any(|option| option == "allow-delete"));

    // A session that recorded no mount keeps its plain scratch workdir.
    spec.session_mount = None;
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    let mounts = pod.containers[0].volume_mounts.clone().unwrap();
    assert!(mounts.iter().all(|mount| mount.name != "aruna-job-a1-data"));
}

#[test]
fn skips_data_mount() {
    // Without a CSI driver a session keeps its plain scratch workdir.
    let spec = session_spec();
    let mut config = config();
    config.s3_mount_driver = None;
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config, &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    let mounts = pod.containers[0].volume_mounts.clone().unwrap();
    assert!(mounts.iter().any(|mount| mount.mount_path == "/work"));
    assert!(mounts.iter().all(|mount| mount.mount_path != "/work/data"));
    assert!(
        pod.volumes
            .unwrap()
            .iter()
            .all(|volume| volume.name != "aruna-job-a1-data")
    );
    let secret = secret_manifest(&context(), &config, &spec).unwrap();
    assert!(!secret.string_data.unwrap().contains_key("access_key_id"));
}

#[test]
fn replaces_folder_inputs() {
    // A task may replace a file of its work folder, like the script of a WDL task, which no
    // mount of its own allows; other inputs stay read-only mounts.
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    for path in ["/uwe/task.sh", "/uwe/work/.wdl/command.sh"] {
        spec.inputs.push(TaskInput::from_bytes(path, "echo"));
    }
    spec.output_paths.push("/uwe/work/**".to_string());
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    let mounts = pod.containers[0].volume_mounts.clone().unwrap();
    let shown: Vec<_> = (mounts.iter())
        .filter_map(|mount| Some((mount.sub_path.as_deref()?, mount.read_only)))
        .collect();
    assert_eq!(
        shown,
        [("uwe/task.sh", Some(true)), ("uwe/work", Some(false))]
    );
}

#[test]
fn keeps_hidden_inputs() {
    // The scratch or session folder hides what the output folder around it shows, so an input
    // there still needs its own mount.
    let mut batch = TaskSpec::new(context().attempt, "registry.example/task:latest");
    batch.workdir = Some("/work/run".to_string());
    batch.output_paths.push("/work/result.txt".to_string());
    batch
        .inputs
        .push(TaskInput::from_bytes("/work/run/start.sh", "echo"));
    let mut session = session_spec();
    session.output_paths.push("/work/result.txt".to_string());
    session
        .inputs
        .push(TaskInput::from_bytes("/work/data/start.sh", "echo"));
    for (spec, path) in [
        (batch, "/work/run/start.sh"),
        (session, "/work/data/start.sh"),
    ] {
        let layout = StageLayout::from_spec(&spec).unwrap();
        let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
        let pod = job.spec.unwrap().template.spec.unwrap();
        let mounts = pod.containers[0].volume_mounts.clone().unwrap();
        assert!(
            mounts.iter().any(|mount| mount.mount_path == path),
            "{path}"
        );
    }
}

#[test]
fn mounts_scratch_dir() {
    // Mounted jobs get a writable working directory instead of a workspace.
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    spec.staging_mode = StagingMode::S3Mount;
    spec.workdir = Some("/work".to_string());
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();

    let mount = pod.containers[0]
        .volume_mounts
        .as_ref()
        .unwrap()
        .iter()
        .find(|mount| mount.mount_path == "/work")
        .unwrap();
    assert_eq!(mount.name, "scratch");
    assert_ne!(mount.read_only, Some(true));
    let volume = pod
        .volumes
        .unwrap()
        .into_iter()
        .find(|volume| volume.name == "scratch")
        .unwrap();
    assert!(volume.empty_dir.is_some());
}

#[test]
fn files_workdir_writable() {
    // Staged jobs mount inputs read-only, so the workdir needs its own scratch.
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    spec.staging_mode = StagingMode::Files;
    spec.workdir = Some("/work".to_string());
    spec.inputs.push(TaskInput::from_bytes(
        "/work/quickruns/hello.py",
        "print(1)",
    ));
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    let mounts = pod.containers[0].volume_mounts.clone().unwrap();
    let scratch = mounts
        .iter()
        .find(|mount| mount.mount_path == "/work")
        .unwrap();
    assert_eq!(scratch.name, "scratch");
    assert_ne!(scratch.read_only, Some(true));
    let script = mounts
        .iter()
        .find(|mount| mount.mount_path == "/work/quickruns/hello.py")
        .unwrap();
    assert_eq!(script.read_only, Some(true));
}

#[test]
fn selects_pull_policy() {
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    assert_eq!(
        pod.containers[0].image_pull_policy.as_deref(),
        Some("Always")
    );

    spec.image = "registry.example/task@sha256:0000000000000000000000000000000000000000000000000000000000000000".to_string();
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();
    let pod = job.spec.unwrap().template.spec.unwrap();
    assert_eq!(
        pod.containers[0].image_pull_policy.as_deref(),
        Some("IfNotPresent")
    );
}

#[test]
fn labels_open_network() {
    let mut spec = TaskSpec::new(context().attempt, "registry.example/task:latest");
    spec.security.network = NetworkAccess::Open;
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job = job_manifest(&context(), &spec, &config(), &layout).unwrap();

    assert_eq!(
        job.spec.unwrap().template.metadata.unwrap().labels.unwrap()["aruna-engine.org/network"],
        "task"
    );
}

// Only a workflow coordinator Job carries the owner node; other Jobs stay unmarked.
#[test]
fn stamps_coordinator_owner() {
    let config = KubernetesConfig {
        owner_node: Some("node-a".to_string()),
        ..config()
    };
    let owner = |context: &FenceContext| {
        let spec = TaskSpec::new(context.attempt.clone(), "registry.example/task:latest");
        let layout = StageLayout::from_spec(&spec).unwrap();
        let job = job_manifest(context, &spec, &config, &layout).unwrap();
        job.metadata
            .annotations
            .unwrap()
            .get(OWNER_ANNOTATION)
            .cloned()
    };
    let coordinator = FenceContext {
        attempt: AttemptRef::new("wf-01abc", 1),
        ..context()
    };
    assert_eq!(owner(&coordinator), Some("node-a".to_string()));
    assert_eq!(owner(&context()), None);
}

#[test]
fn allows_dns_port() {
    // A host-network resolver such as node-local DNS is neither a kube-system
    // pod nor a CIDR peer under Cilium, so the DNS rule carries no peer.
    let mut config = config();
    config.s3_cidrs.push("10.0.0.0/8".to_string());

    let policies = network_policies(&config).unwrap();
    let policy = serde_json::to_value(&policies[1]).unwrap();
    let s3 = &policy["spec"]["egress"][0];
    let dns = &policy["spec"]["egress"][1];

    assert_eq!(s3["to"][0]["ipBlock"]["cidr"], "10.0.0.0/8");
    assert_eq!(s3["ports"][0]["port"], 443);
    assert!(dns.get("to").is_none());
    assert_eq!(dns["ports"][0]["protocol"], "UDP");
    assert_eq!(dns["ports"][0]["port"], 53);
    assert_eq!(dns["ports"][1]["protocol"], "TCP");
    assert_eq!(dns["ports"][1]["port"], 53);
}

fn policy_file(dir: &Path, name: &str, text: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, text).expect("write manifest");
    path
}

#[test]
fn loads_policy_documents() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = policy_file(
        dir.path(),
        "policies.yaml",
        "---\napiVersion: cilium.io/v2\nkind: CiliumNetworkPolicy\nmetadata:\n  name: s3-ingress\n---\napiVersion: networking.k8s.io/v1\nkind: NetworkPolicy\nmetadata:\n  name: extra\n  namespace: compute\n",
    );
    let mut config = config();
    config.policy_manifests = vec![path.clone()];

    let manifests = policy_manifests(&config).expect("the documents load");

    assert_eq!(manifests.len(), 2);
    assert_eq!(manifests[0].source, path);
    assert_eq!(
        manifests[0].object.types.as_ref().expect("types").kind,
        "CiliumNetworkPolicy"
    );
    assert_eq!(
        manifests[0].object.metadata.namespace.as_deref(),
        Some("compute")
    );
    assert_eq!(manifests[1].object.metadata.name.as_deref(), Some("extra"));
}

#[test]
fn refuses_foreign_namespace() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = policy_file(
        dir.path(),
        "foreign.yaml",
        "apiVersion: cilium.io/v2\nkind: CiliumNetworkPolicy\nmetadata:\n  name: s3\n  namespace: other\n",
    );
    let mut config = config();
    config.policy_manifests = vec![path];

    let error = policy_manifests(&config).expect_err("a foreign namespace is refused");

    let message = error.to_string();
    assert!(message.contains("foreign.yaml"), "{message}");
    assert!(message.contains("document 0"), "{message}");
    assert!(message.contains("namespace `compute`"), "{message}");
}

#[test]
fn refuses_broken_document() {
    let dir = tempfile::tempdir().expect("temp dir");
    let missing_kind = policy_file(
        dir.path(),
        "kindless.yaml",
        "apiVersion: cilium.io/v2\nmetadata:\n  name: s3\n",
    );
    let missing_name = policy_file(
        dir.path(),
        "nameless.yaml",
        "apiVersion: cilium.io/v2\nkind: CiliumNetworkPolicy\nmetadata: {}\n",
    );
    let mut config = config();
    config.policy_manifests = vec![missing_kind];
    let kind_error = policy_manifests(&config).expect_err("a document without a kind is refused");
    config.policy_manifests = vec![missing_name];
    let name_error = policy_manifests(&config).expect_err("a document without a name is refused");

    let kind_error = kind_error.to_string();
    let name_error = name_error.to_string();
    assert!(kind_error.contains("kindless.yaml") && kind_error.contains("has no kind"));
    assert!(name_error.contains("nameless.yaml") && name_error.contains("metadata.name"));
}

#[test]
fn refuses_unreadable_file() {
    let dir = tempfile::tempdir().expect("temp dir");
    let mut config = config();
    config.policy_manifests = vec![dir.path().join("missing.yaml")];

    let error = policy_manifests(&config).expect_err("a missing file is refused");

    assert!(error.to_string().contains("missing.yaml"), "{error}");
}

#[test]
fn vault_env_secret() {
    // A released value rides the attempt's Secret in Files staging; the pod spec never
    // holds it.
    let mut spec = TaskSpec::new(AttemptRef::new("job", 1), "image");
    let password = Secret::new("canary-5e1f");
    spec.vault_env
        .insert("WEBIN_PASSWORD".to_string(), password);
    let layout = StageLayout::from_spec(&spec).unwrap();
    let job =
        serde_json::to_value(job_manifest(&context(), &spec, &config(), &layout).unwrap()).unwrap();
    assert!(!job.to_string().contains("canary"));
    let container = &job["spec"]["template"]["spec"]["containers"][0];
    assert_eq!(
        container["envFrom"][0]["secretRef"]["name"],
        "aruna-job-a1-env"
    );
    let secret = secret_manifest(&context(), &config(), &spec).unwrap();
    assert_eq!(secret.string_data.unwrap()["WEBIN_PASSWORD"], "canary-5e1f");
}
