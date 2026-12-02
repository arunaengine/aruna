//! Holds the compute backend settings for Docker, Apptainer, Kubernetes and Slurm.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::compute::{NfsShareConfig, ResourceEnvelope};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use super::WorkerSite;

/// Node selector entries one backend stamps on every pod it creates.
pub const MAX_SELECTOR_ENTRIES: usize = 16;
/// Name of the internal bridge network interactive sessions join.
pub const SESSION_NETWORK: &str = "aruna-sessions";
/// Subnet of that network when the operator configures none.
pub const DEFAULT_SESSION_SUBNET: &str = "172.30.255.0/24";

#[derive(Clone, Debug)]
pub enum ComputeConfig {
    Disabled,
    Docker(DockerConfig),
    Apptainer(ApptainerConfig),
    Kubernetes(Box<KubernetesConfig>),
}

#[derive(Clone, Debug)]
pub struct DockerConfig {
    pub state_root: PathBuf,
    pub stop_grace_secs: i32,
    pub keep_failed: bool,
    pub default_mem_bytes: Option<i64>,
    pub default_nano_cpus: Option<i64>,
    pub default_disk_bytes: Option<u64>,
    pub default_max_walltime: Option<Duration>,
    pub pids_limit: i64,
    /// Subnet of the internal bridge interactive sessions join. The node's S3
    /// server listens on its gateway, the only endpoint a session reaches.
    pub session_subnet: String,
    pub pull_deadline: Duration,
    /// Static ceilings this host offers. Hard eligibility plus the basis of the
    /// advertised ranking availability.
    pub envelope: ResourceEnvelope,
    /// Daemon address; `None` takes `DOCKER_HOST`, else the platform's default socket.
    pub docker_host: Option<String>,
}

impl Default for DockerConfig {
    fn default() -> Self {
        Self {
            state_root: PathBuf::from("./compute-state"),
            stop_grace_secs: 10,
            keep_failed: false,
            default_mem_bytes: Some(2 * 1024 * 1024 * 1024),
            default_nano_cpus: Some(2_000_000_000),
            default_disk_bytes: None,
            default_max_walltime: Some(Duration::from_secs(24 * 60 * 60)),
            pids_limit: 2048,
            session_subnet: DEFAULT_SESSION_SUBNET.to_string(),
            pull_deadline: Duration::from_secs(300),
            envelope: ResourceEnvelope::default(),
            docker_host: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ApptainerConfig {
    pub state_root: PathBuf,
    pub sif_cache: PathBuf,
    pub cgroup_root: PathBuf,
    pub stop_grace: Duration,
    pub pull_deadline: Duration,
    /// Applied when a request declares no ceiling, so no attempt runs outside a
    /// cgroup limit.
    pub default_mem_bytes: Option<u64>,
    pub default_cpu_cores: Option<u32>,
    pub envelope: ResourceEnvelope,
}

impl Default for ApptainerConfig {
    fn default() -> Self {
        Self {
            state_root: PathBuf::from("./compute-state/apptainer"),
            sif_cache: PathBuf::from("./compute-state/sif"),
            cgroup_root: PathBuf::from("/sys/fs/cgroup/aruna"),
            stop_grace: Duration::from_secs(10),
            pull_deadline: Duration::from_secs(300),
            default_mem_bytes: Some(2 * 1024 * 1024 * 1024),
            default_cpu_cores: Some(2),
            envelope: ResourceEnvelope::default(),
        }
    }
}

/// One Slurm cluster whose compute nodes run Apptainer and share `state_root` with this node.
#[derive(Clone, Debug)]
pub struct SlurmConfig {
    pub state_root: PathBuf,
    pub sbatch: PathBuf,
    pub squeue: PathBuf,
    pub sacct: PathBuf,
    pub scancel: PathBuf,
    /// The Apptainer command on the compute nodes.
    pub apptainer: String,
    pub partition: Option<String>,
    pub account: Option<String>,
    /// How long one Slurm command may take.
    pub command_timeout: Duration,
    /// Applied when a request declares no ceiling, so no job runs without one.
    pub default_mem_bytes: Option<u64>,
    pub default_cpu_cores: Option<u32>,
    /// Placement location of the compute nodes; empty leaves their site unproven.
    pub execution_location: String,
    pub execution_labels: BTreeMap<String, String>,
    pub envelope: ResourceEnvelope,
}

impl Default for SlurmConfig {
    fn default() -> Self {
        Self {
            state_root: PathBuf::from("./compute-state/slurm"),
            sbatch: PathBuf::from("sbatch"),
            squeue: PathBuf::from("squeue"),
            sacct: PathBuf::from("sacct"),
            scancel: PathBuf::from("scancel"),
            apptainer: "apptainer".to_string(),
            partition: None,
            account: None,
            command_timeout: Duration::from_secs(30),
            default_mem_bytes: Some(2 * 1024 * 1024 * 1024),
            default_cpu_cores: Some(2),
            execution_location: String::new(),
            execution_labels: BTreeMap::new(),
            envelope: ResourceEnvelope::default(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct KubernetesConfig {
    pub namespace: String,
    pub service_account: String,
    pub storage_class: String,
    pub helper_image: String,
    pub pull_deadline: Duration,
    pub s3_cidrs: Vec<String>,
    pub s3_port: u16,
    /// CSI driver name for S3 mounts; `None` disables the feature.
    pub s3_mount_driver: Option<String>,
    /// KubeDAL mounts run input views and session data with their own endpoint and credential;
    /// `None` mounts them through `s3_mount_driver`, whose endpoint is driver wide.
    pub kubedal: Option<Box<KubedalMount>>,
    /// Mounts inputs or session data from a node's SMB or NFS share instead; `None` keeps
    /// the S3 and KubeDAL mounts.
    pub share_mount: Option<Box<ShareMount>>,
    /// Manifest files the operator adds to the compute namespace, such as a
    /// network policy for a cluster the standard policies cannot express.
    pub policy_manifests: Vec<PathBuf>,
    /// Placement location of the worker nodes, which are not the controller's
    /// site. Empty means the operator has not declared it, so this backend
    /// advertises no location or labels at all instead of the controller's.
    pub execution_location: String,
    /// Placement labels of those worker nodes.
    pub execution_labels: BTreeMap<String, String>,
    /// Stamped on every task and helper pod, so a declared worker site is also
    /// the site Kubernetes schedules on.
    pub node_selector: BTreeMap<String, String>,
    /// Applied when a request declares no ceiling, so no pod runs unbounded.
    pub default_mem_bytes: Option<u64>,
    pub default_cpu_cores: Option<u32>,
    pub default_disk_bytes: Option<u64>,
    /// Configured namespace envelope: Kubernetes exposes no immutable ceiling
    /// this backend could read instead.
    pub envelope: ResourceEnvelope,
    /// Kubeconfig file and context of the cluster; neither set infers the client as before.
    pub kubeconfig: Option<PathBuf>,
    pub context: Option<String>,
    /// The node that runs this backend, stamped on its workflow coordinator Jobs so its next
    /// start reaps the ones it left behind; `None` stamps nothing.
    pub owner_node: Option<String>,
}

impl Default for KubernetesConfig {
    fn default() -> Self {
        Self {
            namespace: "default".to_string(),
            service_account: DEFAULT_WORKLOAD_SA.to_string(),
            storage_class: String::new(),
            helper_image: String::new(),
            pull_deadline: Duration::from_secs(300),
            s3_cidrs: Vec::new(),
            s3_port: 443,
            s3_mount_driver: None,
            kubedal: None,
            share_mount: None,
            policy_manifests: Vec::new(),
            execution_location: String::new(),
            execution_labels: BTreeMap::new(),
            node_selector: BTreeMap::new(),
            default_mem_bytes: Some(2 * 1024 * 1024 * 1024),
            default_cpu_cores: Some(2),
            default_disk_bytes: None,
            envelope: ResourceEnvelope::default(),
            kubeconfig: None,
            context: None,
            owner_node: None,
        }
    }
}

/// The KubeDAL driver and the S3 gateway of this node as the cluster's hosts reach it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KubedalMount {
    pub driver: String,
    pub endpoint: String,
    pub region: String,
    /// Worker cache for cached inputs; `None` mounts every input through FUSE.
    pub cache: Option<KubedalCache>,
}

/// The KubeDAL content cache this node's runs share on their workers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KubedalCache {
    /// KubeDAL `cacheScope` of the runs' DataNodes, shared inside the compute namespace.
    pub scope: String,
    /// Labels of workers with a cache volume, which runs with cached inputs prefer.
    pub worker_labels: BTreeMap<String, String>,
}

/// The node share that a stock CSI driver mounts. Every volume reads from `host` for its
/// whole life, so all clients of one volume talk to the same node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShareMount {
    /// DNS name of the node as the workers reach it.
    pub host: String,
    pub driver: ShareDriver,
}

/// The CSI driver of the share and which mounts it takes over.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShareDriver {
    /// `csi-driver-smb`: each attempt logs in with its own access key.
    Smb { inputs: bool, sessions: bool },
    /// `csi-driver-nfs` on trusted, enrolled workers. Each attempt brings its own NFS
    /// bindings; the worker's mTLS identity logs in, so only isolated pods may mount them.
    Nfs {
        /// Enrolled worker-pool host that the per-attempt bindings are issued for.
        host_id: ulid::Ulid,
        inputs: bool,
        sessions: bool,
    },
}

impl ShareMount {
    pub fn inputs(&self) -> bool {
        match &self.driver {
            ShareDriver::Smb { inputs, .. } | ShareDriver::Nfs { inputs, .. } => *inputs,
        }
    }

    pub fn sessions(&self) -> bool {
        match &self.driver {
            ShareDriver::Smb { sessions, .. } | ShareDriver::Nfs { sessions, .. } => *sessions,
        }
    }
}

impl KubernetesConfig {
    /// Whether any driver can mount a run's inputs.
    pub fn mounts_inputs(&self) -> bool {
        self.s3_mount_driver.is_some() || self.kubedal.is_some() || self.share_inputs().is_some()
    }

    /// Whether any driver can mount a session's workspace data.
    pub fn mounts_sessions(&self) -> bool {
        self.s3_mount_driver.is_some() || self.kubedal.is_some() || self.share_sessions().is_some()
    }

    /// The share that mounts run inputs, when it takes them over.
    pub fn share_inputs(&self) -> Option<&ShareMount> {
        self.share_mount.as_deref().filter(|share| share.inputs())
    }

    /// The share that mounts session data, when it takes it over.
    pub fn share_sessions(&self) -> Option<&ShareMount> {
        self.share_mount.as_deref().filter(|share| share.sessions())
    }

    /// Enrolled worker-pool NFS host configuration when NFS takes over inputs or sessions.
    pub fn nfs_share(&self) -> Option<NfsShareConfig> {
        match self.share_mount.as_deref()?.driver {
            ShareDriver::Nfs {
                host_id,
                inputs,
                sessions,
            } if inputs || sessions => Some(NfsShareConfig {
                host_id,
                inputs,
                sessions,
            }),
            ShareDriver::Nfs { .. } | ShareDriver::Smb { .. } => None,
        }
    }
}

/// Service account every workload pod runs as unless the operator names another.
pub const DEFAULT_WORKLOAD_SA: &str = "aruna-workload";

impl KubernetesConfig {
    /// The worker execution site, when the operator declared one and pods are
    /// actually pinned to it. Without both, worker placement is unproven.
    pub fn worker_site(&self) -> Option<WorkerSite> {
        match self.execution_location.trim().is_empty() || self.node_selector.is_empty() {
            true => None,
            false => Some(WorkerSite {
                location: self.execution_location.trim().to_string(),
                labels: self.execution_labels.clone(),
            }),
        }
    }
}
