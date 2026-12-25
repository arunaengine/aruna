//! Tests compute setting parsing: backends, disk limits, pod and S3 endpoints and cache scopes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

// The whole collection runs from a supplied map: no process environment is
// read or mutated, and only the selected backend's values are parsed.
#[test]
fn collects_from_map() {
    let env = BTreeMap::from([
        ("ARUNA_COMPUTE_EXECUTOR".to_string(), "none".to_string()),
        ("ARUNA_COMPUTE_OPTIONAL".to_string(), "true".to_string()),
        ("ARUNA_COMPUTE_LOCAL_ONLY".to_string(), "1".to_string()),
        (
            "ARUNA_COMPUTE_S3_URL".to_string(),
            " https://s3.example.test ".to_string(),
        ),
        // An unused backend's invalid value must not fail the collection.
        (
            "ARUNA_COMPUTE_STOP_GRACE".to_string(),
            "not-a-number".to_string(),
        ),
    ]);
    let settings = collect(&env).expect("the supplied map collects");
    assert!(matches!(settings.backend, BackendSettings::None));
    assert!(settings.optional);
    assert!(settings.local_only);
    assert_eq!(settings.s3_url.as_deref(), Some("https://s3.example.test"));
    assert!(settings.envelope.is_none(), "no backend means no envelope");

    let unknown = BTreeMap::from([("ARUNA_COMPUTE_EXECUTOR".to_string(), "podman".to_string())]);
    assert!(collect(&unknown).is_err());

    // The environment backend reads its daemon address here, never at connect time.
    let docker = BTreeMap::from([
        ("ARUNA_COMPUTE_EXECUTOR".to_string(), "docker".to_string()),
        ("DOCKER_HOST".to_string(), "tcp://10.0.0.5:2376".to_string()),
    ]);
    let BackendSettings::Docker(docker) = collect(&docker).expect("docker collects").backend else {
        panic!("docker was selected");
    };
    assert_eq!(docker.docker_host.as_deref(), Some("tcp://10.0.0.5:2376"));
}

#[test]
fn collects_workflow_settings() {
    let off = collect(&BTreeMap::new()).expect("an empty map collects");
    assert!(!off.workflow.enabled());
    let env = BTreeMap::from([
        (
            "ARUNA_WORKFLOW_COORDINATOR_IMAGE".to_string(),
            "ghcr.io/arunaengine/aruna-coordinator:1".to_string(),
        ),
        (
            "ARUNA_WORKFLOW_PREFLIGHT_WORKERS".to_string(),
            "4".to_string(),
        ),
        (
            "ARUNA_WORKFLOW_REQUEST_TIMEOUT".to_string(),
            "30".to_string(),
        ),
        (
            "ARUNA_WORKFLOW_MEMORY_BYTES".to_string(),
            "1073741824".to_string(),
        ),
        ("ARUNA_WORKFLOW_WALLTIME".to_string(), "600".to_string()),
    ]);
    let workflow = collect(&env)
        .expect("the workflow settings collect")
        .workflow;
    assert!(workflow.enabled() && workflow.binary.is_none());
    assert_eq!(workflow.preflight_workers, 4);
    assert_eq!(workflow.request_timeout, Duration::from_secs(30));
    assert_eq!(workflow.limits.memory_bytes, 1 << 30);
    assert_eq!(workflow.limits.walltime, Duration::from_secs(600));
    assert_eq!(
        workflow.limits.pids,
        aruna_workflow::ContainerLimits::default().pids
    );
    let zero = BTreeMap::from([("ARUNA_WORKFLOW_PIDS".to_string(), "0".to_string())]);
    assert!(collect(&zero).is_err());
}

#[test]
fn selects_known_backends() {
    assert_eq!(selected_backend("none").unwrap(), SelectedBackend::None);
    assert_eq!(selected_backend("off").unwrap(), SelectedBackend::None);
    assert_eq!(selected_backend("").unwrap(), SelectedBackend::None);
    assert_eq!(selected_backend(" none ").unwrap(), SelectedBackend::None);
    assert_eq!(selected_backend("docker").unwrap(), SelectedBackend::Docker);
    assert_eq!(
        selected_backend("apptainer").unwrap(),
        SelectedBackend::Apptainer
    );
    assert_eq!(
        selected_backend("kubernetes").unwrap(),
        SelectedBackend::Kubernetes
    );
    assert_eq!(selected_backend("slurm").unwrap(), SelectedBackend::Slurm);
    let error = selected_backend("podman").unwrap_err();
    assert!(
        matches!(&error, ComputeBuildError::Invalid(message) if message.contains("podman")),
        "unknown backend must be a configuration error: {error:?}"
    );
}

#[cfg(feature = "docker")]
#[test]
fn session_gateway_derived() {
    let address = session_s3_address(Some("127.0.0.1:9000"), "172.30.255.0/24")
        .expect("a docker subnet yields a gateway on the S3 port");
    assert_eq!(address.port(), 9000);
    assert!(session_s3_address(None, "172.30.255.0/24").is_none());
    assert!(session_s3_address(Some("127.0.0.1:9000"), "not-a-subnet").is_none());
}

// The accepted spellings are fixed: case-sensitive booleans, exact
// durations, trimmed numbers and labels, blank means unset.
#[test]
fn documents_parser_conventions() {
    assert!(parse_bool(Some("1")));
    assert!(parse_bool(Some("true")));
    assert!(parse_bool(Some("yes")));
    assert!(!parse_bool(Some("TRUE")));
    assert!(!parse_bool(Some(" true")));
    assert!(!parse_bool(Some("")));
    assert!(!parse_bool(None));

    assert_eq!(parse_nonempty(Some(" x ")), Some("x".to_string()));
    assert_eq!(parse_nonempty(Some("   ")), None);
    assert_eq!(parse_nonempty(None), None);

    assert_eq!(parse_path(Some(" /tmp/x ")), Some(PathBuf::from("/tmp/x")));
    assert_eq!(parse_path(Some("")), None);

    assert_eq!(parse_duration("K", None, 7), Ok(Duration::from_secs(7)));
    assert_eq!(
        parse_duration("K", Some("10"), 7),
        Ok(Duration::from_secs(10))
    );
    assert!(parse_duration("K", Some(" 10 "), 7).is_err());
    assert!(parse_duration("K", Some("0"), 7).is_err());
    assert!(parse_duration("K", Some(""), 7).is_err());

    assert_eq!(parse_number::<u32>("K", None), Ok(None));
    assert_eq!(parse_number::<u32>("K", Some(" 4 ")), Ok(Some(4)));
    assert!(parse_number::<u32>("K", Some("0")).is_err());
    assert!(parse_number::<u32>("K", Some("")).is_err());

    assert_eq!(parse_labels("K", None), Ok(BTreeMap::new()));
    assert_eq!(
        parse_labels("K", Some(" a = 1 , b=2 ")),
        Ok(BTreeMap::from([
            ("a".to_string(), "1".to_string()),
            ("b".to_string(), "2".to_string())
        ]))
    );
    assert!(parse_labels("K", Some("=x")).is_err());
    assert!(parse_labels("K", Some("a")).is_err());
}

#[test]
fn accepts_disk_limit() {
    assert_eq!(
        parse_disk_limit("LIMIT", Some("10737418240")),
        Ok(Some(10_737_418_240))
    );
}

#[test]
fn rejects_disk_limit() {
    assert_eq!(parse_disk_limit("LIMIT", None), Ok(None));
    for value in ["invalid", "0"] {
        let error = parse_disk_limit("LIMIT", Some(value)).unwrap_err();
        assert!(error.starts_with("LIMIT "), "{error}");
    }
}

/// Keeps the name of every compute setting asked for; only the backend is set.
struct Asked {
    backend: &'static str,
    names: std::cell::RefCell<Vec<String>>,
}

impl aruna_config::settings::SettingsEnv for Asked {
    fn var(&self, key: &str) -> Option<String> {
        self.names.borrow_mut().push(key.to_string());
        (key == "ARUNA_COMPUTE_EXECUTOR").then(|| self.backend.to_string())
    }
}

// A setting read here and missing in the list of known names would be reported as a typo.
#[test]
fn read_names_known() {
    for backend in ["none", "docker", "apptainer", "kubernetes", "slurm"] {
        let asked = Asked {
            backend,
            names: Default::default(),
        };
        let _ = collect(&asked);
        let names = asked.names.into_inner();
        let unknown: Vec<_> = (names.iter())
            .filter(|name| name.starts_with("ARUNA_"))
            .filter(|name| !aruna_config::settings::is_known(name))
            .collect();
        assert!(unknown.is_empty(), "{backend}: {unknown:?}");
    }
}

#[test]
fn skips_s3_checks() {
    // A device has no S3 listener and hands its containers no endpoint.
    assert_eq!(docker_workspace(true, None, None).unwrap(), None);
    assert_eq!(
        docker_workspace(true, Some("http://127.0.0.1:9000"), Some("127.0.0.1:9000")).unwrap(),
        None
    );
    assert_eq!(
        docker_workspace(false, Some("https://s3.example.test"), Some("0.0.0.0:9000")).unwrap(),
        Some("https://s3.example.test".to_string())
    );
    assert!(docker_workspace(false, None, Some("0.0.0.0:9000")).is_err());
    assert!(docker_workspace(false, Some("http://localhost:9000"), Some("0.0.0.0:9000")).is_err());
    assert!(
        docker_workspace(
            false,
            Some("https://s3.example.test"),
            Some("127.0.0.1:9000")
        )
        .is_err()
    );
}

#[test]
fn checks_pod_endpoint() {
    let service = "http://aruna-v3-debug-node-2.aruna-v3-debug.svc:1337";
    assert_eq!(pod_endpoint(service).unwrap(), service);
    assert!(pod_endpoint("aruna-v3-debug-node-2:1337").is_err());
    assert!(pod_endpoint("ftp://node:21").is_err());
}

#[test]
fn derives_s3_port() {
    // An explicit setting stays authoritative; otherwise the policy port is
    // the one pods reach the endpoint on.
    assert_eq!(session_s3_port(Some("9000"), None), Ok(9000));
    assert_eq!(
        session_s3_port(Some("9000"), Some("https://s3.example.test")),
        Ok(9000)
    );
    assert!(session_s3_port(Some("no"), None).is_err());
    assert_eq!(session_s3_port(None, None), Ok(443));
    assert_eq!(
        session_s3_port(None, Some("https://s3.example.test")),
        Ok(443)
    );
    assert_eq!(
        session_s3_port(None, Some("http://s3.example.test")),
        Ok(80)
    );
    assert_eq!(
        session_s3_port(None, Some("https://s3.example.test:9000/")),
        Ok(9000)
    );
}

#[test]
fn guards_pod_endpoint() {
    // A pod cannot reach the controller's loopback, so an unreachable
    // endpoint must refuse startup instead of staging unreadable data.
    assert_eq!(kubernetes_workspace(true, None).unwrap(), None);
    assert_eq!(
        kubernetes_workspace(false, Some("https://s3.example.test")).unwrap(),
        Some("https://s3.example.test".to_string())
    );
    assert!(kubernetes_workspace(false, None).is_err());
    assert!(kubernetes_workspace(false, Some("http://127.0.0.1:9000")).is_err());
    assert!(kubernetes_workspace(false, Some("http://0.0.0.0:9000")).is_err());
    assert!(kubernetes_workspace(false, Some("http://localhost:9000")).is_err());
    assert_eq!(
        kubernetes_s3_access(
            None,
            vec!["10.0.0.0/8".to_string()],
            Some("mount.example".to_string()),
        ),
        (Vec::new(), None)
    );
    assert_eq!(
        kubernetes_s3_access(
            Some("https://s3.example.test"),
            vec!["10.0.0.0/8".to_string()],
            Some("mount.example".to_string()),
        ),
        (
            vec!["10.0.0.0/8".to_string()],
            Some("mount.example".to_string())
        )
    );
}

#[test]
fn rejects_zero_ceiling() {
    // A zero ceiling would silently make this node ineligible for every
    // execution instead of leaving the dimension unmeasured.
    assert_eq!(
        parse_positive::<u32>("ARUNA_COMPUTE_MAX_CONCURRENT", "4"),
        Ok(4)
    );
    assert!(parse_positive::<u32>("ARUNA_COMPUTE_MAX_CONCURRENT", "0").is_err());
    assert!(parse_positive::<u64>("ARUNA_COMPUTE_MAX_RAM_BYTES", "-1").is_err());
}

#[test]
fn cache_needs_scope() {
    // Worker labels alone never turn on the cache.
    let env = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let labels = (
        "ARUNA_COMPUTE_K8S_KUBEDAL_CACHE_WORKER_LABELS",
        "cache=large",
    );
    assert_eq!(kubedal_cache(&env(&[labels])), Ok(None));
    let scope = ("ARUNA_COMPUTE_K8S_KUBEDAL_CACHE_SCOPE", "node-2");
    let cache = kubedal_cache(&env(&[scope, labels])).unwrap().unwrap();
    assert_eq!(cache.scope, "node-2");
    assert_eq!(
        cache.worker_labels.get("cache").map(String::as_str),
        Some("large")
    );
    let bad = ("ARUNA_COMPUTE_K8S_KUBEDAL_CACHE_WORKER_LABELS", "no-value");
    assert!(kubedal_cache(&env(&[scope, bad])).is_err());
}

fn share_env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

#[test]
fn share_stays_optional() {
    // Nothing set keeps the S3 and KubeDAL mounts unchanged.
    assert_eq!(share_mount(&share_env(&[])), Ok(None));
}

#[test]
fn parses_share_drivers() {
    use aruna_compute::executor::config::{ShareDriver, ShareMount};
    let host = (SHARE_HOST, "node-2.example.test");
    let smb = share_env(&[host, (SHARE_DRIVER, "smb"), (SHARE_INPUTS, "true")]);
    let expected = ShareMount {
        host: "node-2.example.test".to_string(),
        driver: ShareDriver::Smb {
            inputs: true,
            sessions: false,
        },
    };
    assert_eq!(share_mount(&smb), Ok(Some(expected)));
    let host_id = (NFS_HOST_ID, "01JABCDEF0123456789ABCDEFG");
    let nfs = share_env(&[
        host,
        host_id,
        (SHARE_DRIVER, "nfs"),
        (SHARE_SESSIONS, "true"),
    ]);
    let share = share_mount(&nfs).unwrap().unwrap();
    let driver = ShareDriver::Nfs {
        host_id: "01JABCDEF0123456789ABCDEFG".parse().unwrap(),
        inputs: false,
        sessions: true,
    };
    assert_eq!(share.driver, driver);
}

#[test]
fn rejects_partial_shares() {
    let host = (SHARE_HOST, "node-2.example.test");
    let refused = |pairs: &[(&str, &str)]| share_mount(&share_env(pairs)).is_err();
    assert!(refused(&[host]));
    assert!(refused(&[(SHARE_DRIVER, "smb"), (SHARE_INPUTS, "true")]));
    assert!(refused(&[(SHARE_INPUTS, "true")]));
    assert!(refused(&[host, (SHARE_DRIVER, "smb")]));
    assert!(refused(&[
        host,
        (SHARE_DRIVER, "cifs"),
        (SHARE_INPUTS, "1")
    ]));
    assert!(refused(&[
        host,
        (SHARE_DRIVER, "smb"),
        (SHARE_INPUTS, "TRUE")
    ]));
    // A static binding id would hand one export to every attempt.
    assert!(refused(&[
        host,
        (SHARE_DRIVER, "nfs"),
        (SHARE_INPUTS, "01JABCDEF0123456789ABCDEFG")
    ]));
    let url = (SHARE_HOST, "smb://node-2.example.test");
    assert!(refused(&[url, (SHARE_DRIVER, "smb"), (SHARE_INPUTS, "1")]));
}

#[test]
fn checks_nfs_host() {
    let host = (SHARE_HOST, "node-2.example.test");
    let host_id = (NFS_HOST_ID, "01JABCDEF0123456789ABCDEFG");
    let refused = |pairs: &[(&str, &str)]| share_mount(&share_env(pairs)).is_err();
    // NFS bindings are issued for one enrolled host, so the driver needs its id.
    assert!(refused(&[host, (SHARE_DRIVER, "nfs"), (SHARE_INPUTS, "1")]));
    let malformed = (NFS_HOST_ID, "node-2");
    assert!(refused(&[
        host,
        malformed,
        (SHARE_DRIVER, "nfs"),
        (SHARE_INPUTS, "1")
    ]));
    // A host id beside another driver or no share at all is contradictory.
    assert!(refused(&[
        host,
        host_id,
        (SHARE_DRIVER, "smb"),
        (SHARE_INPUTS, "1")
    ]));
    assert!(refused(&[host_id]));
}

// An empty folder counts as not set, and never as the folder the node was started in.
#[test]
fn empty_folders_default() {
    let names = ["CGROUP_ROOT", "STATE_ROOT", "SIF_CACHE"];
    let names = names.map(|name| format!("ARUNA_COMPUTE_APPTAINER_{name}"));
    let mut env: BTreeMap<_, _> = (names.iter())
        .map(|name| (name.clone(), " ".to_string()))
        .collect();
    assert!(collect_apptainer(&env).is_err(), "the cgroup is required");
    env.insert(names[0].clone(), "/sys/fs/cgroup/aruna".to_string());
    let settings = collect_apptainer(&env).unwrap();
    let folders = [settings.state_root, settings.sif_cache];
    assert_eq!(
        folders,
        ["./compute-state/apptainer", "./compute-state/sif"].map(PathBuf::from)
    );
}
