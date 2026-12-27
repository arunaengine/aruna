//! Finds `ARUNA_*` environment names that no Aruna program reads, such as a misspelt setting.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

const PREFIX: &str = "ARUNA_";

/// What the node and its gateway mode read. A new setting belongs here, or it is reported.
const NODE_NAMES: &[&str] = &[
    "ARUNA_COMPUTE_APPTAINER_CGROUP_ROOT",
    "ARUNA_COMPUTE_APPTAINER_PULL_DEADLINE",
    "ARUNA_COMPUTE_APPTAINER_SIF_CACHE",
    "ARUNA_COMPUTE_APPTAINER_STATE_ROOT",
    "ARUNA_COMPUTE_DOCKER_DISK_BYTES",
    "ARUNA_COMPUTE_DOCKER_PULL_DEADLINE",
    "ARUNA_COMPUTE_DOCKER_SESSION_SUBNET",
    "ARUNA_COMPUTE_EXECUTOR",
    "ARUNA_COMPUTE_K8S_EXECUTION_LABELS",
    "ARUNA_COMPUTE_K8S_EXECUTION_LOCATION",
    "ARUNA_COMPUTE_K8S_HELPER_IMAGE",
    "ARUNA_COMPUTE_K8S_KUBEDAL_CACHE_SCOPE",
    "ARUNA_COMPUTE_K8S_KUBEDAL_CACHE_WORKER_LABELS",
    "ARUNA_COMPUTE_K8S_KUBEDAL_DRIVER",
    "ARUNA_COMPUTE_K8S_NAMESPACE",
    "ARUNA_COMPUTE_K8S_NFS_HOST_ID",
    "ARUNA_COMPUTE_K8S_NODE_SELECTOR",
    "ARUNA_COMPUTE_K8S_POLICY_MANIFESTS",
    "ARUNA_COMPUTE_K8S_PULL_DEADLINE",
    "ARUNA_COMPUTE_K8S_S3_CIDRS",
    "ARUNA_COMPUTE_K8S_S3_MOUNT_DRIVER",
    "ARUNA_COMPUTE_K8S_S3_PORT",
    "ARUNA_COMPUTE_K8S_S3_SESSION_ENDPOINT",
    "ARUNA_COMPUTE_K8S_SERVICE_ACCOUNT",
    "ARUNA_COMPUTE_K8S_SHARE_DRIVER",
    "ARUNA_COMPUTE_K8S_SHARE_HOST",
    "ARUNA_COMPUTE_K8S_SHARE_INPUTS",
    "ARUNA_COMPUTE_K8S_SHARE_SESSIONS",
    "ARUNA_COMPUTE_K8S_STORAGE_CLASS",
    "ARUNA_COMPUTE_KEEP_FAILED",
    "ARUNA_COMPUTE_LOCAL_ONLY",
    "ARUNA_COMPUTE_MAX_CONCURRENT",
    "ARUNA_COMPUTE_MAX_CPU_CORES",
    "ARUNA_COMPUTE_MAX_DISK_BYTES",
    "ARUNA_COMPUTE_MAX_RAM_BYTES",
    "ARUNA_COMPUTE_OPTIONAL",
    "ARUNA_COMPUTE_S3_URL",
    "ARUNA_COMPUTE_SLURM_ACCOUNT",
    "ARUNA_COMPUTE_SLURM_EXECUTION_LABELS",
    "ARUNA_COMPUTE_SLURM_EXECUTION_LOCATION",
    "ARUNA_COMPUTE_SLURM_PARTITION",
    "ARUNA_COMPUTE_SLURM_STATE_ROOT",
    "ARUNA_COMPUTE_STATE_ROOT",
    "ARUNA_COMPUTE_STOP_GRACE",
    "ARUNA_DANGEROUSLY_USE_DEFAULT_ENV",
    "ARUNA_DATABASE",
    "ARUNA_DEVICE_CACHE_BYTES",
    "ARUNA_DISABLED_FEATURES",
    "ARUNA_EXTRA_CA_PATH",
    "ARUNA_FJALL_CACHE_MIB",
    "ARUNA_FJALL_PERSIST_MODE",
    "ARUNA_FJALL_SLOW_CALL_MS",
    "ARUNA_GATEWAY_HOST_CACHE",
    "ARUNA_GATEWAY_LISTEN",
    "ARUNA_GATEWAY_METRICS",
    "ARUNA_GATEWAY_TRUSTED_PROXY",
    "ARUNA_GATEWAY_UPSTREAMS",
    "ARUNA_NODE_LABELS",
    "ARUNA_NODE_LOCATION",
    "ARUNA_NODE_WEIGHT",
    "ARUNA_QUERY_JOB_IMAGE",
    "ARUNA_SHUTDOWN_GRACE_SECS",
    "ARUNA_SLOW_REQUEST_THRESHOLD_MS",
    "ARUNA_VFS_GROUP_STAGE_BYTES",
    "ARUNA_VFS_NFS_CERTIFICATE_PATH",
    "ARUNA_VFS_NFS_KEY_PATH",
    "ARUNA_VFS_NFS_LEASE_SECS",
    "ARUNA_VFS_NFS_LISTEN_ADDR",
    "ARUNA_VFS_NFS_LOOPBACK_CLEARTEXT",
    "ARUNA_VFS_NODE_STAGE_BYTES",
    "ARUNA_VFS_PEER_CONNECTIONS",
    "ARUNA_VFS_PRINCIPAL_OPERATIONS",
    "ARUNA_VFS_SMB_LISTEN_ADDR",
    "ARUNA_VFS_SMB_TUNNEL",
    "ARUNA_VFS_STAGE_DIR",
    "ARUNA_VFS_STAGE_RETENTION_SECS",
    "ARUNA_VFS_TOMBSTONE_RETENTION_SECS",
    "ARUNA_WORKFLOW_COORDINATOR_BIN",
    "ARUNA_WORKFLOW_COORDINATOR_IMAGE",
    "ARUNA_WORKFLOW_CPUS",
    "ARUNA_WORKFLOW_DISK_BYTES",
    "ARUNA_WORKFLOW_MEMORY_BYTES",
    "ARUNA_WORKFLOW_PIDS",
    "ARUNA_WORKFLOW_PREFLIGHT_RECYCLE",
    "ARUNA_WORKFLOW_PREFLIGHT_WORKERS",
    "ARUNA_WORKFLOW_REQUEST_TIMEOUT",
    "ARUNA_WORKFLOW_WALLTIME",
];

/// What the other programs, scripts and job containers read. They often share one environment file
/// with the node, so these names are no mistake.
const SHARED_NAMES: &[&str] = &[
    "ARUNA_API",
    "ARUNA_API_A",
    "ARUNA_API_B",
    "ARUNA_API_URL",
    "ARUNA_ARCITECT",
    "ARUNA_ARC_PYTHON",
    "ARUNA_ARN_PREFIX",
    "ARUNA_BIN",
    "ARUNA_BUCKET",
    "ARUNA_COMPUTE_HELPER_IMAGE",
    "ARUNA_CONFIG_DIR",
    "ARUNA_DB_SNAPSHOT",
    "ARUNA_DOCTOR_BIN",
    "ARUNA_DOCUMENT_ID",
    "ARUNA_GROUP_ID",
    "ARUNA_IMAGE",
    "ARUNA_IMAGE_PREFIX",
    "ARUNA_JOB_ID",
    "ARUNA_LOGIN_TOKEN",
    "ARUNA_MOUNT_ACCESS_KEY",
    "ARUNA_MOUNT_SECRET_KEY",
    "ARUNA_NODE_BIN",
    "ARUNA_OIDC_PASSWORD",
    "ARUNA_OPENAPI_ARTIFACT",
    "ARUNA_OTHER_TOKEN",
    "ARUNA_OUTPUT_DIR",
    "ARUNA_PORTAL_REPO",
    "ARUNA_PORTAL_TAG",
    "ARUNA_PREVIEW_SOURCE_MAP",
    "ARUNA_QUERY_INPUTS",
    "ARUNA_QUERY_OUTPUT",
    "ARUNA_READ_TOKEN",
    "ARUNA_S3_ENDPOINT",
    "ARUNA_S3_URL",
    "ARUNA_SOURCE_DIR",
    "ARUNA_STARTER_DIR",
    "ARUNA_TOKEN",
    "ARUNA_WORKSPACE_BUCKET",
    "ARUNA_WRITE_LAYOUT",
    "ARUNA_XVFB",
];

/// Families of names of the other programs and of the scripts and tests that start a node.
const SHARED_PREFIXES: &[&str] = &[
    "ARUNA_ALPHA_",
    "ARUNA_COMPOSE_",
    "ARUNA_DESKTOP_",
    "ARUNA_GIT_",
    "ARUNA_GRAFANA_",
    "ARUNA_KEYCLOAK_",
    "ARUNA_PROMETHEUS_",
    "ARUNA_REGISTRY_",
    "ARUNA_RESOLVER_",
    "ARUNA_SESSION_",
    "ARUNA_TEST_",
    "ARUNA_TWO_REALMS_",
];

/// An `ARUNA_*` name nothing reads and the known name closest to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownName {
    pub name: String,
    pub closest: &'static str,
}

/// The unknown names of the process environment, in order; values are never read.
pub fn unknown_env() -> Vec<UnknownName> {
    let names = std::env::vars_os().filter_map(|(name, _)| name.into_string().ok());
    // Windows finds a variable whatever the case of its name.
    unknown_names(names.map(|name| match cfg!(windows) {
        true => name.to_ascii_uppercase(),
        false => name,
    }))
}

/// Whether some Aruna program reads `name`.
pub fn is_known(name: &str) -> bool {
    NODE_NAMES.contains(&name)
        || SHARED_NAMES.contains(&name)
        || (SHARED_PREFIXES.iter()).any(|prefix| name.starts_with(prefix))
}

fn unknown_names(names: impl IntoIterator<Item = String>) -> Vec<UnknownName> {
    let names: BTreeSet<String> = (names.into_iter())
        .filter(|name| name.starts_with(PREFIX))
        .collect();
    // Kubernetes sets variables for each service of the namespace, always with its host.
    let services: Vec<&str> = (names.iter())
        .filter_map(|name| name.strip_suffix("_SERVICE_HOST"))
        .collect();
    (names.iter())
        .filter(|name| !is_known(name) && !names_service(name, &services))
        .map(|name| UnknownName {
            name: name.clone(),
            closest: closest_name(name),
        })
        .collect()
}

fn names_service(name: &str, services: &[&str]) -> bool {
    services.iter().any(|service| {
        name.strip_prefix(service).is_some_and(|rest| {
            rest == "_PORT" || rest.starts_with("_PORT_") || rest.starts_with("_SERVICE_")
        })
    })
}

fn closest_name(name: &str) -> &'static str {
    (NODE_NAMES.iter().copied())
        .min_by_key(|known| strsim::damerau_levenshtein(name, known))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unknown(names: &[&str]) -> Vec<(String, &'static str)> {
        let found = unknown_names(names.iter().map(|name| name.to_string()));
        found
            .into_iter()
            .map(|unknown| (unknown.name, unknown.closest))
            .collect()
    }

    #[test]
    fn misspelt_name_found() {
        let names = [
            "ARUNA_FJALL_PERSIST_MOD",
            "ARUNA_FJALL_PERSIST_MODE",
            "DATABASE_DIRR",
        ];
        let expected = (names[0].to_string(), "ARUNA_FJALL_PERSIST_MODE");
        assert_eq!(unknown(&names), vec![expected]);
        let swapped = unknown(&["ARUNA_NODE_LOCATOIN"]);
        assert_eq!(swapped[0].1, "ARUNA_NODE_LOCATION");
    }

    // Kubernetes links every service of the namespace into the environment of a pod.
    #[test]
    fn service_links_pass() {
        let links = [
            "ARUNA_SERVICE_HOST",
            "ARUNA_SERVICE_PORT",
            "ARUNA_SERVICE_PORT_HTTP",
            "ARUNA_PORT",
            "ARUNA_PORT_3000_TCP_ADDR",
            "ARUNA_S3_SERVICE_HOST",
            "ARUNA_S3_PORT_1337_TCP",
        ];
        assert_eq!(unknown(&links), Vec::new());
        let typo = [links[0], "ARUNA_PORTAL_MODE"];
        assert_eq!(unknown(&typo).len(), 1, "a typo beside a service is found");
    }

    // An operator who follows the guides or runs the scripts never sees a warning.
    #[test]
    fn documented_names_pass() {
        let guides = [
            include_str!("../../../../docs/deployment.md"),
            include_str!("../../../../README.md"),
            include_str!("../../../../scripts/arc-native/README.md"),
            include_str!("../../../../scripts/testbed/README.md"),
            include_str!("../../../../scripts/compose.aruna.env"),
            include_str!("../../../../scripts/arc-native/test_holders.py"),
            include_str!("../../../../scripts/arc-native/test_native.py"),
            include_str!("../../../../apps/applet-builder/build.sh"),
            include_str!("../../../../apps/compute-helper/build.sh"),
            include_str!("../../../../.github/workflows/ci.yml"),
            include_str!("../../../../REPO_STRUCTURE.md"),
        ];
        let words = guides
            .iter()
            .flat_map(|guide| guide.split(|c: char| !c.is_ascii_alphanumeric() && c != '_'))
            // A trailing underscore is a family such as `ARUNA_COMPUTE_*`.
            .filter(|word| !word.ends_with('_'));
        let names: BTreeSet<&str> = words.filter(|word| word.starts_with(PREFIX)).collect();
        assert!(names.len() > 20, "the guides name the settings");
        let names: Vec<&str> = names.into_iter().collect();
        assert_eq!(unknown(&names), Vec::new());
    }

    #[test]
    fn template_covers_node() {
        let template = include_str!("../../../../.env.example");
        let names = NODE_NAMES.iter().copied();
        let missing: Vec<&str> = names.filter(|name| !template.contains(name)).collect();
        assert_eq!(missing, Vec::<&str>::new());
    }
}
