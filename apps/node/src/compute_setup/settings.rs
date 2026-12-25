//! Reads and parses every compute setting from one operator input source into typed values.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use aruna_core::compute::ResourceEnvelope;

use super::{BackendSettings, ComputeBuildError, ComputeSettings};
use aruna_config::Config;

/// One selected compute backend with its already-parsed settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SelectedBackend {
    None,
    Docker,
    Apptainer,
    Kubernetes,
    Slurm,
}

/// Parses the operator's backend choice. Pure so the accepted spellings are
/// testable without touching the process environment.
pub(super) fn selected_backend(selected: &str) -> Result<SelectedBackend, ComputeBuildError> {
    match selected.trim() {
        // A supervisor that turns compute off writes a disabling value rather
        // than unsetting the key, which an inherited environment would refill.
        "none" | "off" | "" => Ok(SelectedBackend::None),
        "docker" => Ok(SelectedBackend::Docker),
        "apptainer" => Ok(SelectedBackend::Apptainer),
        "kubernetes" => Ok(SelectedBackend::Kubernetes),
        "slurm" => Ok(SelectedBackend::Slurm),
        other => Err(ComputeBuildError::Invalid(format!(
            "unknown ARUNA_COMPUTE_EXECUTOR `{other}`"
        ))),
    }
}

/// Reads every compute setting once. Backend-specific settings are parsed only
/// for the selected backend, so an invalid value for an unused backend never
/// fails a start.
pub(super) fn collect(
    env: &dyn aruna_config::settings::SettingsEnv,
) -> Result<ComputeSettings, ComputeBuildError> {
    let selected = env
        .var("ARUNA_COMPUTE_EXECUTOR")
        .unwrap_or_else(|| "none".to_string());
    let backend = match selected_backend(&selected)? {
        SelectedBackend::None => BackendSettings::None,
        SelectedBackend::Docker => BackendSettings::Docker(collect_docker(env)?),
        SelectedBackend::Apptainer => BackendSettings::Apptainer(collect_apptainer(env)?),
        SelectedBackend::Kubernetes => {
            BackendSettings::Kubernetes(Box::new(collect_kubernetes(env)?))
        }
        SelectedBackend::Slurm => BackendSettings::Slurm(collect_slurm(env)?),
    };
    let has_backend = !matches!(backend, BackendSettings::None);
    Ok(ComputeSettings {
        backend,
        optional: parse_bool(env.var("ARUNA_COMPUTE_OPTIONAL").as_deref()),
        local_only: parse_bool(env.var("ARUNA_COMPUTE_LOCAL_ONLY").as_deref()),
        s3_url: parse_nonempty(env.var("ARUNA_COMPUTE_S3_URL").as_deref()),
        envelope: match has_backend {
            true => Some(compute_envelope(env)?),
            false => None,
        },
        workflow: collect_workflow(env)?,
    })
}

/// The workflow coordinator settings; without an image or a binary the node runs none.
fn collect_workflow(
    env: &dyn aruna_config::settings::SettingsEnv,
) -> Result<aruna_workflow::WorkflowSettings, String> {
    let defaults = aruna_workflow::WorkflowSettings::default();
    let limits = defaults.limits;
    let number = |name: &str| parse_number::<u64>(name, env.var(name).as_deref());
    let seconds = |name: &str, default: std::time::Duration| {
        parse_duration(name, env.var(name).as_deref(), default.as_secs())
    };
    Ok(aruna_workflow::WorkflowSettings {
        image: parse_nonempty(env.var("ARUNA_WORKFLOW_COORDINATOR_IMAGE").as_deref()),
        binary: parse_path(env.var("ARUNA_WORKFLOW_COORDINATOR_BIN").as_deref()),
        preflight_workers: parse_number(
            "ARUNA_WORKFLOW_PREFLIGHT_WORKERS",
            env.var("ARUNA_WORKFLOW_PREFLIGHT_WORKERS").as_deref(),
        )?
        .unwrap_or(defaults.preflight_workers),
        request_timeout: seconds("ARUNA_WORKFLOW_REQUEST_TIMEOUT", defaults.request_timeout)?,
        recycle_after: number("ARUNA_WORKFLOW_PREFLIGHT_RECYCLE")?
            .unwrap_or(defaults.recycle_after),
        limits: aruna_workflow::ContainerLimits {
            cpus: parse_number(
                "ARUNA_WORKFLOW_CPUS",
                env.var("ARUNA_WORKFLOW_CPUS").as_deref(),
            )?
            .unwrap_or(limits.cpus),
            memory_bytes: number("ARUNA_WORKFLOW_MEMORY_BYTES")?.unwrap_or(limits.memory_bytes),
            disk_bytes: number("ARUNA_WORKFLOW_DISK_BYTES")?.unwrap_or(limits.disk_bytes),
            pids: number("ARUNA_WORKFLOW_PIDS")?.unwrap_or(limits.pids),
            walltime: seconds("ARUNA_WORKFLOW_WALLTIME", limits.walltime)?,
        },
    })
}

/// The session subnet an operator configured, else the default. Read once,
/// inside the one collection boundary.
fn session_subnet(env: &dyn aruna_config::settings::SettingsEnv) -> String {
    env.var("ARUNA_COMPUTE_DOCKER_SESSION_SUBNET")
        .unwrap_or_else(|| aruna_compute::executor::config::DEFAULT_SESSION_SUBNET.to_string())
}

fn collect_docker(
    env: &dyn aruna_config::settings::SettingsEnv,
) -> Result<super::DockerSettings, ComputeBuildError> {
    Ok(super::DockerSettings {
        disk_bytes: parse_disk_limit(
            "ARUNA_COMPUTE_DOCKER_DISK_BYTES",
            env.var("ARUNA_COMPUTE_DOCKER_DISK_BYTES").as_deref(),
        )?,
        session_subnet: session_subnet(env),
        pull_deadline: parse_duration(
            "ARUNA_COMPUTE_DOCKER_PULL_DEADLINE",
            env.var("ARUNA_COMPUTE_DOCKER_PULL_DEADLINE").as_deref(),
            300,
        )?,
        keep_failed: parse_bool(env.var("ARUNA_COMPUTE_KEEP_FAILED").as_deref()),
        state_root: parse_path(env.var("ARUNA_COMPUTE_STATE_ROOT").as_deref()),
        docker_host: parse_nonempty(env.var("DOCKER_HOST").as_deref()),
    })
}

fn collect_apptainer(
    env: &dyn aruna_config::settings::SettingsEnv,
) -> Result<super::ApptainerSettings, ComputeBuildError> {
    let cgroup_root = env
        .var("ARUNA_COMPUTE_APPTAINER_CGROUP_ROOT")
        .filter(|value| !value.trim().is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| {
            ComputeBuildError::Invalid(
                "Apptainer executor requires ARUNA_COMPUTE_APPTAINER_CGROUP_ROOT".to_string(),
            )
        })?;
    let state_root = env
        .var("ARUNA_COMPUTE_APPTAINER_STATE_ROOT")
        .filter(|value| !value.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("./compute-state/apptainer"));
    let sif_cache = env
        .var("ARUNA_COMPUTE_APPTAINER_SIF_CACHE")
        .filter(|value| !value.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("./compute-state/sif"));
    Ok(super::ApptainerSettings {
        cgroup_root,
        state_root,
        sif_cache,
        stop_grace: parse_duration(
            "ARUNA_COMPUTE_STOP_GRACE",
            env.var("ARUNA_COMPUTE_STOP_GRACE").as_deref(),
            10,
        )?,
        pull_deadline: parse_duration(
            "ARUNA_COMPUTE_APPTAINER_PULL_DEADLINE",
            env.var("ARUNA_COMPUTE_APPTAINER_PULL_DEADLINE").as_deref(),
            300,
        )?,
    })
}

fn collect_slurm(
    env: &dyn aruna_config::settings::SettingsEnv,
) -> Result<super::SlurmSettings, ComputeBuildError> {
    // Compute nodes read the staged inputs and write logs there, so no default fits.
    let state_root = env
        .var("ARUNA_COMPUTE_SLURM_STATE_ROOT")
        .map(PathBuf::from)
        .ok_or_else(|| {
            ComputeBuildError::Invalid(
                "Slurm executor requires ARUNA_COMPUTE_SLURM_STATE_ROOT on a shared filesystem"
                    .to_string(),
            )
        })?;
    Ok(super::SlurmSettings {
        state_root,
        partition: parse_nonempty(env.var("ARUNA_COMPUTE_SLURM_PARTITION").as_deref()),
        account: parse_nonempty(env.var("ARUNA_COMPUTE_SLURM_ACCOUNT").as_deref()),
        execution_location: env
            .var("ARUNA_COMPUTE_SLURM_EXECUTION_LOCATION")
            .unwrap_or_default(),
        execution_labels: parse_labels(
            "ARUNA_COMPUTE_SLURM_EXECUTION_LABELS",
            env.var("ARUNA_COMPUTE_SLURM_EXECUTION_LABELS").as_deref(),
        )?,
    })
}

fn collect_kubernetes(
    env: &dyn aruna_config::settings::SettingsEnv,
) -> Result<super::KubernetesSettings, ComputeBuildError> {
    let storage_class = env.var("ARUNA_COMPUTE_K8S_STORAGE_CLASS").ok_or_else(|| {
        ComputeBuildError::Invalid(
            "Kubernetes executor requires ARUNA_COMPUTE_K8S_STORAGE_CLASS".to_string(),
        )
    })?;
    let helper_image = env.var("ARUNA_COMPUTE_K8S_HELPER_IMAGE").ok_or_else(|| {
        ComputeBuildError::Invalid(
            "Kubernetes executor requires ARUNA_COMPUTE_K8S_HELPER_IMAGE".to_string(),
        )
    })?;
    let s3_cidrs = env
        .var("ARUNA_COMPUTE_K8S_S3_CIDRS")
        .map(|value| parse_s3_cidrs(&value))
        .transpose()?
        .unwrap_or_default();
    let policy_manifests = env
        .var("ARUNA_COMPUTE_K8S_POLICY_MANIFESTS")
        .map(|value| policy_paths(&value))
        .transpose()?
        .unwrap_or_default();
    Ok(super::KubernetesSettings {
        namespace: env
            .var("ARUNA_COMPUTE_K8S_NAMESPACE")
            .unwrap_or_else(|| "default".to_string()),
        storage_class,
        helper_image,
        s3_cidrs,
        s3_port: parse_nonempty(env.var("ARUNA_COMPUTE_K8S_S3_PORT").as_deref()),
        mount_driver: parse_nonempty(env.var("ARUNA_COMPUTE_K8S_S3_MOUNT_DRIVER").as_deref()),
        kubedal_driver: parse_nonempty(env.var("ARUNA_COMPUTE_K8S_KUBEDAL_DRIVER").as_deref()),
        kubedal_cache: kubedal_cache(env)?,
        share_mount: share_mount(env)?,
        session_endpoint: parse_nonempty(
            env.var("ARUNA_COMPUTE_K8S_S3_SESSION_ENDPOINT").as_deref(),
        )
        .map(|value| pod_endpoint(&value))
        .transpose()?,
        policy_manifests,
        service_account: env
            .var("ARUNA_COMPUTE_K8S_SERVICE_ACCOUNT")
            .unwrap_or_else(|| aruna_compute::executor::config::DEFAULT_WORKLOAD_SA.to_string()),
        execution_location: env
            .var("ARUNA_COMPUTE_K8S_EXECUTION_LOCATION")
            .unwrap_or_default(),
        execution_labels: parse_labels(
            "ARUNA_COMPUTE_K8S_EXECUTION_LABELS",
            env.var("ARUNA_COMPUTE_K8S_EXECUTION_LABELS").as_deref(),
        )?,
        node_selector: parse_labels(
            "ARUNA_COMPUTE_K8S_NODE_SELECTOR",
            env.var("ARUNA_COMPUTE_K8S_NODE_SELECTOR").as_deref(),
        )?,
        pull_deadline: parse_duration(
            "ARUNA_COMPUTE_K8S_PULL_DEADLINE",
            env.var("ARUNA_COMPUTE_K8S_PULL_DEADLINE").as_deref(),
            300,
        )?,
    })
}

/// The KubeDAL worker cache: a scope enables it, worker labels are optional.
fn kubedal_cache(
    env: &dyn aruna_config::settings::SettingsEnv,
) -> Result<Option<aruna_compute::executor::config::KubedalCache>, String> {
    let Some(scope) = parse_nonempty(env.var("ARUNA_COMPUTE_K8S_KUBEDAL_CACHE_SCOPE").as_deref())
    else {
        return Ok(None);
    };
    let worker_labels = parse_labels(
        "ARUNA_COMPUTE_K8S_KUBEDAL_CACHE_WORKER_LABELS",
        env.var("ARUNA_COMPUTE_K8S_KUBEDAL_CACHE_WORKER_LABELS")
            .as_deref(),
    )?;
    Ok(Some(aruna_compute::executor::config::KubedalCache {
        scope,
        worker_labels,
    }))
}

const SHARE_HOST: &str = "ARUNA_COMPUTE_K8S_SHARE_HOST";
const SHARE_DRIVER: &str = "ARUNA_COMPUTE_K8S_SHARE_DRIVER";
const SHARE_INPUTS: &str = "ARUNA_COMPUTE_K8S_SHARE_INPUTS";
const SHARE_SESSIONS: &str = "ARUNA_COMPUTE_K8S_SHARE_SESSIONS";
const NFS_HOST_ID: &str = "ARUNA_COMPUTE_K8S_NFS_HOST_ID";

/// The node's SMB or NFS share that takes over run inputs or session data. Nothing set keeps
/// the S3 and KubeDAL mounts; a partial or contradictory setting is refused.
pub(super) fn share_mount(
    env: &dyn aruna_config::settings::SettingsEnv,
) -> Result<Option<aruna_compute::executor::config::ShareMount>, String> {
    use aruna_compute::executor::config::{ShareDriver, ShareMount};

    let value = |key: &str| parse_nonempty(env.var(key).as_deref());
    let (host, driver) = (value(SHARE_HOST), value(SHARE_DRIVER));
    let (inputs, sessions) = (value(SHARE_INPUTS), value(SHARE_SESSIONS));
    let host_id = value(NFS_HOST_ID);
    let (host, driver) = match (host, driver) {
        (None, None) if inputs.is_none() && sessions.is_none() && host_id.is_none() => {
            return Ok(None);
        }
        (Some(host), Some(driver)) => (share_host(&host)?, driver),
        _ => {
            return Err(format!(
                "{SHARE_HOST} and {SHARE_DRIVER} configure a share together, with {SHARE_INPUTS} \
                 or {SHARE_SESSIONS}"
            ));
        }
    };
    let inputs = share_switch(SHARE_INPUTS, inputs.as_deref())?;
    let sessions = share_switch(SHARE_SESSIONS, sessions.as_deref())?;
    let driver = match driver.as_str() {
        "smb" if host_id.is_some() => {
            return Err(format!("{NFS_HOST_ID} is only valid with the nfs driver"));
        }
        "smb" => ShareDriver::Smb { inputs, sessions },
        "nfs" => ShareDriver::Nfs {
            host_id: nfs_host(host_id.as_deref())?,
            inputs,
            sessions,
        },
        other => return Err(format!("{SHARE_DRIVER} must be smb or nfs, not {other:?}")),
    };
    let share = ShareMount { host, driver };
    match share.inputs() || share.sessions() {
        true => Ok(Some(share)),
        false => Err(format!(
            "the share takes over nothing; set {SHARE_INPUTS} or {SHARE_SESSIONS}"
        )),
    }
}

/// A bare DNS name or address of the pinned node, without scheme, path or port.
fn share_host(host: &str) -> Result<String, String> {
    let bare = !host.contains("://") && !host.contains('/') && !host.contains(char::is_whitespace);
    match bare {
        true => Ok(host.to_string()),
        false => Err(format!(
            "{SHARE_HOST} must be a bare host name, not {host:?}"
        )),
    }
}

/// The enrolled worker-pool host the per-attempt NFS bindings are issued for.
fn nfs_host(value: Option<&str>) -> Result<ulid::Ulid, String> {
    let value = value.ok_or_else(|| format!("the nfs driver requires {NFS_HOST_ID}"))?;
    value
        .parse::<ulid::Ulid>()
        .map_err(|error| format!("{NFS_HOST_ID} must be a ULID, not {value:?}: {error}"))
}

/// A share switch: an exact boolean spelling, since a typo must not silently disable it.
/// NFS bindings come per attempt, so a node setting never names one.
fn share_switch(key: &str, value: Option<&str>) -> Result<bool, String> {
    match value {
        None | Some("0" | "false" | "no") => Ok(false),
        Some("1" | "true" | "yes") => Ok(true),
        Some(other) => Err(format!("{key} must be true or false, not {other:?}")),
    }
}

/// The gateway address of the Docker session bridge, on the configured S3 port.
/// It is what a session container targets, whatever the node itself binds.
/// Pure in the typed settings: the caller already knows the selected backend.
#[cfg(feature = "docker")]
pub(super) fn session_s3_address(
    s3_address: Option<&str>,
    subnet: &str,
) -> Option<std::net::SocketAddr> {
    use aruna_compute::executor::docker::session::session_gateway;

    let port = s3_address?.parse::<std::net::SocketAddr>().ok()?.port();
    match session_gateway(subnet) {
        Ok(gateway) => Some(std::net::SocketAddr::new(gateway.into(), port)),
        Err(error) => {
            tracing::warn!(subnet = %subnet, error = %error, "Session subnet has no gateway; sessions reach no S3 endpoint");
            None
        }
    }
}

#[cfg(not(feature = "docker"))]
pub(super) fn session_s3_address(
    _s3_address: Option<&str>,
    _subnet: &str,
) -> Option<std::net::SocketAddr> {
    None
}

/// The container-facing S3 endpoint, from the compute override else the
/// portal-facing public url.
pub(super) fn compute_s3_endpoint(settings: &ComputeSettings, config: &Config) -> Option<String> {
    settings
        .s3_url
        .clone()
        .or_else(|| config.s3_public_url.clone())
}

/// A configured string; blank and absent both mean unset. The value is trimmed.
pub(super) fn parse_nonempty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// The accepted boolean spellings are exact and case-sensitive; use `1`, `true`
/// or `yes`. `` `TRUE` ``, `1 ` and an absent value are all false.
pub(super) fn parse_bool(value: Option<&str>) -> bool {
    matches!(value, Some("1" | "true" | "yes"))
}

/// A configured path; blank and absent both mean unset.
pub(super) fn parse_path(value: Option<&str>) -> Option<PathBuf> {
    parse_nonempty(value).map(PathBuf::from)
}

fn compute_envelope(
    env: &dyn aruna_config::settings::SettingsEnv,
) -> Result<ResourceEnvelope, String> {
    Ok(ResourceEnvelope {
        max_cpu_cores: parse_number(
            "ARUNA_COMPUTE_MAX_CPU_CORES",
            env.var("ARUNA_COMPUTE_MAX_CPU_CORES").as_deref(),
        )?,
        max_ram_bytes: parse_number(
            "ARUNA_COMPUTE_MAX_RAM_BYTES",
            env.var("ARUNA_COMPUTE_MAX_RAM_BYTES").as_deref(),
        )?,
        max_disk_bytes: parse_number(
            "ARUNA_COMPUTE_MAX_DISK_BYTES",
            env.var("ARUNA_COMPUTE_MAX_DISK_BYTES").as_deref(),
        )?,
        max_concurrent: parse_number(
            "ARUNA_COMPUTE_MAX_CONCURRENT",
            env.var("ARUNA_COMPUTE_MAX_CONCURRENT").as_deref(),
        )?,
    })
}

/// An unset value stays unmeasured; a set value is trimmed and must parse and
/// be non-zero.
pub(super) fn parse_number<T: std::str::FromStr + Default + PartialEq>(
    name: &str,
    value: Option<&str>,
) -> Result<Option<T>, String> {
    value
        .map(|value| parse_positive(name, value.trim()))
        .transpose()
}

/// Zero is rejected rather than silently making this node ineligible: leaving
/// the variable unset is how a dimension stays unmeasured.
pub(super) fn parse_positive<T: std::str::FromStr + Default + PartialEq>(
    name: &str,
    value: &str,
) -> Result<T, String> {
    let parsed = value
        .parse::<T>()
        .map_err(|_| format!("{name} must be a positive integer"))?;
    match parsed == T::default() {
        true => Err(format!("{name} must be greater than zero")),
        false => Ok(parsed),
    }
}

/// A duration in whole seconds. Absent means the default; a present value is
/// parsed exactly, so surrounding whitespace is an error rather than a trim.
pub(super) fn parse_duration(
    name: &str,
    value: Option<&str>,
    default: u64,
) -> Result<Duration, String> {
    let Some(value) = value else {
        return Ok(Duration::from_secs(default));
    };
    let seconds = value
        .parse::<u64>()
        .map_err(|_| format!("{name} must be a positive integer"))?;
    if seconds == 0 {
        return Err(format!("{name} must be greater than zero"));
    }
    Ok(Duration::from_secs(seconds))
}

/// Parses a bounded `key=value,key2=value2` label or selector list. Entries and
/// keys are trimmed; absent means an empty map.
pub(super) fn parse_labels(
    name: &str,
    value: Option<&str>,
) -> Result<BTreeMap<String, String>, String> {
    let Some(value) = value else {
        return Ok(BTreeMap::new());
    };
    value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            entry
                .split_once('=')
                .filter(|(key, _)| !key.trim().is_empty())
                .map(|(key, value)| (key.trim().to_string(), value.trim().to_string()))
                .ok_or_else(|| format!("{name} entries must be key=value"))
        })
        .collect()
}

/// Expands a comma-separated list of manifest files and directories. A
/// directory contributes its YAML files in name order.
pub(super) fn policy_paths(value: &str) -> Result<Vec<PathBuf>, String> {
    let mut paths = Vec::new();
    for entry in value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let path = PathBuf::from(entry);
        let metadata = std::fs::metadata(&path).map_err(|error| {
            format!("ARUNA_COMPUTE_K8S_POLICY_MANIFESTS entry `{entry}` is unreadable: {error}")
        })?;
        if !metadata.is_dir() {
            paths.push(path);
            continue;
        }
        let mut found = Vec::new();
        for file in std::fs::read_dir(&path).map_err(|error| {
            format!("ARUNA_COMPUTE_K8S_POLICY_MANIFESTS entry `{entry}` is unreadable: {error}")
        })? {
            let file = file
                .map_err(|error| {
                    format!("ARUNA_COMPUTE_K8S_POLICY_MANIFESTS entry `{entry}`: {error}")
                })?
                .path();
            if file
                .extension()
                .is_some_and(|suffix| suffix == "yaml" || suffix == "yml")
            {
                found.push(file);
            }
        }
        found.sort();
        paths.append(&mut found);
    }
    Ok(paths)
}

pub(super) fn parse_s3_cidrs(value: &str) -> Result<Vec<String>, String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|cidr| !cidr.is_empty())
        .map(|cidr| {
            let (address, prefix) = cidr
                .split_once('/')
                .ok_or_else(|| format!("invalid Kubernetes S3 CIDR `{cidr}`"))?;
            let address = address
                .parse::<std::net::IpAddr>()
                .map_err(|_| format!("invalid Kubernetes S3 CIDR `{cidr}`"))?;
            let prefix = prefix
                .parse::<u8>()
                .map_err(|_| format!("invalid Kubernetes S3 CIDR `{cidr}`"))?;
            let max_prefix = if address.is_ipv4() { 32 } else { 128 };
            if prefix > max_prefix {
                return Err(format!("invalid Kubernetes S3 CIDR `{cidr}`"));
            }
            Ok(cidr.to_string())
        })
        .collect()
}

pub(super) fn parse_disk_limit(name: &str, value: Option<&str>) -> Result<Option<u64>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    let bytes = value
        .parse::<u64>()
        .map_err(|_| format!("{name} must be an integer byte count"))?;
    if bytes == 0 {
        return Err(format!("{name} must be greater than zero"));
    }
    Ok(Some(bytes))
}

pub(super) fn container_local_endpoint(endpoint: &str) -> bool {
    let Some(host) = reqwest::Url::parse(endpoint)
        .ok()
        .and_then(|url| url.host_str().map(str::to_owned))
    else {
        return true;
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback() || address.is_unspecified())
}

/// The container-facing S3 endpoint the Docker registry carries, or `None` in
/// the local-only profile a user device runs: it exposes no S3 listener, so the
/// checks that keep a shared deployment reachable would only refuse it.
pub(super) fn docker_workspace(
    local_only: bool,
    endpoint: Option<&str>,
    s3_address: Option<&str>,
) -> Result<Option<String>, ComputeBuildError> {
    if local_only {
        return Ok(None);
    }
    let endpoint = endpoint.ok_or_else(|| {
        "Docker executor requires ARUNA_COMPUTE_S3_URL or S3_PUBLIC_URL".to_string()
    })?;
    if container_local_endpoint(endpoint) {
        return Err(
            "Docker executor requires a container-reachable S3_PUBLIC_URL"
                .to_string()
                .into(),
        );
    }
    if !s3_address
        .and_then(|address| address.parse::<std::net::SocketAddr>().ok())
        .is_some_and(|address| !address.ip().is_loopback())
    {
        return Err("Docker executor requires a non-loopback S3_ADDRESS"
            .to_string()
            .into());
    }
    Ok(Some(endpoint.to_string()))
}

/// The pod-facing S3 endpoint sessions and direct-S3 tasks read, or `None` in
/// the local-only profile, which exposes no S3 listener for them at all.
pub(super) fn kubernetes_workspace(
    local_only: bool,
    endpoint: Option<&str>,
) -> Result<Option<String>, ComputeBuildError> {
    if local_only {
        return Ok(None);
    }
    let endpoint = endpoint.ok_or_else(|| {
        "Kubernetes executor requires ARUNA_COMPUTE_S3_URL or S3_PUBLIC_URL".to_string()
    })?;
    if container_local_endpoint(endpoint) {
        return Err("Kubernetes executor requires a pod-reachable S3_PUBLIC_URL"
            .to_string()
            .into());
    }
    Ok(Some(endpoint.to_string()))
}

/// The port the S3 network policy opens. Without an explicit setting it follows
/// the endpoint pods actually connect to, so policy and endpoint cannot drift.
pub(super) fn session_s3_port(
    setting: Option<&str>,
    endpoint: Option<&str>,
) -> Result<u16, String> {
    if let Some(value) = setting {
        return value
            .trim()
            .parse::<u16>()
            .map_err(|_| "ARUNA_COMPUTE_K8S_S3_PORT must be a valid port".to_string());
    }
    Ok(endpoint
        .and_then(|value| reqwest::Url::parse(value).ok())
        .and_then(|url| url.port_or_known_default())
        .unwrap_or(443))
}

/// An `http` or `https` URL with a host, which task pods use as their S3 endpoint.
fn pod_endpoint(value: &str) -> Result<String, ComputeBuildError> {
    let url = reqwest::Url::parse(value)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https") && url.host_str().is_some());
    match url {
        Some(_) => Ok(value.to_string()),
        None => Err(ComputeBuildError::Invalid(
            "ARUNA_COMPUTE_K8S_S3_SESSION_ENDPOINT must be an http or https URL".to_string(),
        )),
    }
}

pub(super) fn kubernetes_s3_access(
    workspace: Option<&str>,
    cidrs: Vec<String>,
    mount_driver: Option<String>,
) -> (Vec<String>, Option<String>) {
    match workspace {
        Some(_) => (cidrs, mount_driver),
        None => (Vec::new(), None),
    }
}

#[cfg(test)]
#[path = "settings_tests.rs"]
mod pure_tests;
