//! Owns the compute contracts: executor advertisements, task specs and output path rules.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;

use bytes::Bytes;
use futures_core::Stream;
use futures_util::StreamExt;
use globset::{Glob, GlobBuilder, GlobMatcher, GlobSet, GlobSetBuilder};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use thiserror::Error;
use zeroize::Zeroize;

use crate::calls::{IoCall, IoError, IoResult};
use crate::effects::{Effect, NetEffect};
use crate::events::{Event, NetEvent};
use crate::id::NodeId;
use crate::stream::{BackendStream, StreamError};
use crate::structs::execution::job::family::EffectiveResources;
use crate::structs::placement::policy::{MAX_KIND_LEN, PlacementPolicyError, PlacementSubject};

pub mod backend;
pub mod effect;
pub mod identity;
pub mod offer;
pub mod quota;
pub mod runtimes;
pub mod session;

pub use offer::NfsShareConfig;

/// Maximum executor backends one node advertises.
pub const MAX_ADVERTISED_EXECUTORS: usize = 8;
/// Group ids one backend's allow-list may name (owner decision 2026-11-17).
pub const MAX_BACKEND_GROUPS: usize = 64;

/// Pattern characters of IEEE Std 1003.1-2017 (POSIX) 12.13, the only wildcards
/// TES 1.1 allows in `tesOutput.path`.
const WILDCARDS: [char; 3] = ['*', '?', '['];

/// Upper bound on the files one listing names, the same as in the Kubernetes helper. It bounds
/// the memory of a listing; a job keeps far fewer files.
pub const MAX_OUTPUT_MATCHES: usize = 100_000;

pub type InputStream = Pin<Box<dyn Stream<Item = io::Result<Bytes>> + Send>>;
pub type OutputChunks = Pin<Box<dyn Stream<Item = Result<Bytes, BackendError>> + Send + Sync>>;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ExecutorKind {
    Docker,
    Apptainer,
    Kubernetes,
    Slurm,
    Ext(String),
}

/// Why one advertised backend or node advertisement is not trustworthy.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum AdvertisementError {
    #[error("a node advertises at most {MAX_ADVERTISED_EXECUTORS} executors")]
    ExecutorCount,
    #[error("executor kind must be 1..={MAX_KIND_LEN} bytes")]
    InvalidKind,
    #[error("compute backend name must be 1..={MAX_KIND_LEN} bytes")]
    InvalidBackend,
    #[error("compute backend {backend} is advertised twice")]
    DuplicateBackend { backend: String },
    #[error("a compute backend allows at most {MAX_BACKEND_GROUPS} groups")]
    GroupCount,
    #[error("advertised subject belongs to node {node_id} instead of the publisher")]
    ForeignSubject { node_id: NodeId },
    #[error("advertised subject does not name executor kind {kind}")]
    SubjectKind { kind: String },
    #[error("subject generation zero is never a published subject")]
    ZeroGeneration,
    #[error("advertised subject digest does not match the advertised subject")]
    SubjectDrift,
    #[error("a node advertises a bounded label set")]
    LabelCount,
    #[error("advertised label key or value exceeds its bound")]
    InvalidLabel,
    #[error("advertised url exceeds its bound")]
    InvalidUrl,
    #[error(transparent)]
    Snapshot(#[from] crate::compute::quota::SnapshotError),
    #[error(transparent)]
    Subject(#[from] PlacementPolicyError),
}

/// One backend a node offers as an execution target, with the execution-site
/// details a remote planner needs. Static fields hard-filter; `availability` is
/// stale telemetry that may only rank.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutorCapability {
    /// Node-local name of the backend; unique among this node's backends.
    pub backend: String,
    pub kind: String,
    pub file_staging: bool,
    pub direct_s3: bool,
    pub s3_mount: bool,
    /// The backend proves worker placement and enforces network isolation,
    /// which protected data requires before open networking is allowed.
    pub network_policy: bool,
    /// The backend can open a session channel that reaches S3 without the open
    /// network.
    #[serde(default)]
    pub session: bool,
    /// Execution site this backend runs on, carrying its own generation.
    pub subject: PlacementSubject,
    /// Digest of `subject`; a mismatch is drift and never eligible.
    pub subject_digest: [u8; 32],
    /// The site is resolving a subject transition and takes no protected work.
    pub policy_draining: bool,
    pub limits: ResourceEnvelope,
    pub availability: Option<ExecutorAvailability>,
    /// Operator ranking preference; higher ranks earlier and grants nothing.
    pub compute_priority: u32,
    /// Digest of everything placement and admission read of this backend, home included.
    pub config_digest: [u8; 32],
    /// Advances only when `config_digest` changes on the publishing node.
    pub config_generation: u64,
    /// The longest run the operator allows here; `None` is unbounded.
    pub max_walltime_ms: Option<u64>,
    pub declared: backend::DeclaredCapabilities,
    pub suitability: backend::WorkloadSuitability,
    /// Groups allowed to run here; empty allows every group.
    pub groups: Vec<crate::types::GroupId>,
}

impl ExecutorCapability {
    /// Advertisement of backend `backend` at `subject`. The subject's executor kind
    /// is pinned to `kind` and its digest stored, so later drift is detectable.
    pub fn new(
        backend: String,
        kind: String,
        subject: PlacementSubject,
    ) -> Result<Self, PlacementPolicyError> {
        let subject = PlacementSubject {
            executor_kind: Some(kind.clone()),
            ..subject
        };
        let subject_digest = subject.digest()?;
        let suitability = backend::WorkloadSuitability::of_kind(&ExecutorKind::from_wire(&kind));
        Ok(Self {
            backend,
            kind,
            file_staging: false,
            direct_s3: false,
            s3_mount: false,
            network_policy: false,
            session: false,
            subject,
            subject_digest,
            policy_draining: false,
            limits: ResourceEnvelope::default(),
            availability: None,
            compute_priority: 0,
            config_digest: [0u8; 32],
            config_generation: 0,
            max_walltime_ms: None,
            declared: backend::DeclaredCapabilities::default(),
            suitability,
            groups: Vec::new(),
        })
    }

    pub fn target(&self, node_id: NodeId) -> ExecutionTargetId {
        ExecutionTargetId {
            node_id,
            backend: self.backend.clone(),
            executor_kind: self.kind.clone(),
        }
    }

    /// Bounds and self-consistency of one advertised backend against the node
    /// that published it.
    pub fn validate(&self, node_id: NodeId) -> Result<(), AdvertisementError> {
        let backend = &self.backend;
        if backend.is_empty() || backend.len() > MAX_KIND_LEN || backend.trim() != backend {
            return Err(AdvertisementError::InvalidBackend);
        }
        if self.groups.len() > MAX_BACKEND_GROUPS {
            return Err(AdvertisementError::GroupCount);
        }
        let kind = self.kind.trim();
        if kind.is_empty() || kind.len() > MAX_KIND_LEN {
            return Err(AdvertisementError::InvalidKind);
        }
        if self.subject.node_id != node_id {
            return Err(AdvertisementError::ForeignSubject {
                node_id: self.subject.node_id,
            });
        }
        if self.subject.executor_kind.as_deref().map(str::trim) != Some(kind) {
            return Err(AdvertisementError::SubjectKind {
                kind: self.kind.clone(),
            });
        }
        if self.subject.generation == 0 {
            return Err(AdvertisementError::ZeroGeneration);
        }
        if self.subject.digest()? != self.subject_digest {
            return Err(AdvertisementError::SubjectDrift);
        }
        Ok(())
    }

    /// Whether the backend can stage inputs the requested way.
    pub fn supports(&self, staging: StagingMode) -> bool {
        match staging {
            StagingMode::Files => self.file_staging,
            StagingMode::DirectS3 => self.direct_s3,
            StagingMode::S3Mount => self.s3_mount,
        }
    }
}

/// One advertised execution target: a controller node plus the named backend it
/// exposes there. Targets order by node, then backend name.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ExecutionTargetId {
    pub node_id: NodeId,
    pub backend: String,
    pub executor_kind: String,
}

/// Whether `image` names its content by a sha256 digest instead of a movable tag.
pub fn digest_pinned(image: &str) -> bool {
    image
        .rsplit_once("@sha256:")
        .is_some_and(|(repository, digest)| {
            !repository.is_empty()
                && digest.len() == 64
                && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        })
}

/// Static ceilings of one backend. These are hard eligibility limits: a request
/// that cannot fit is not schedulable here. `None` means unmeasured, so it never
/// filters a backend out.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceEnvelope {
    pub max_cpu_cores: Option<u32>,
    pub max_ram_bytes: Option<u64>,
    pub max_disk_bytes: Option<u64>,
    pub max_concurrent: Option<u32>,
}

impl ResourceEnvelope {
    /// A zero concurrency ceiling admits no execution at all, so it filters like
    /// any other static ceiling.
    pub fn fits(&self, resources: &EffectiveResources) -> bool {
        self.max_concurrent.is_none_or(|max| max > 0)
            && self
                .max_cpu_cores
                .is_none_or(|max| resources.cpu_cores <= max)
            && self
                .max_ram_bytes
                .is_none_or(|max| resources.ram_bytes <= max)
            && self
                .max_disk_bytes
                .is_none_or(|max| resources.disk_bytes <= max)
    }
}

/// Stale telemetry that may only rank targets. It carries no eligibility method
/// on purpose: free capacity is never a hard planner limit, and exact admission
/// happens at the target.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutorAvailability {
    pub free_cpu_cores: Option<u32>,
    pub free_ram_bytes: Option<u64>,
    pub free_disk_bytes: Option<u64>,
    pub active_executions: u32,
    pub observed_at_ms: u64,
}

impl ExecutorKind {
    pub fn as_wire(&self) -> String {
        match self {
            ExecutorKind::Docker => "docker".to_string(),
            ExecutorKind::Apptainer => "apptainer".to_string(),
            ExecutorKind::Kubernetes => "kubernetes".to_string(),
            ExecutorKind::Slurm => "slurm".to_string(),
            ExecutorKind::Ext(name) => name.clone(),
        }
    }

    pub fn from_wire(value: &str) -> Self {
        match value {
            "docker" => ExecutorKind::Docker,
            "apptainer" => ExecutorKind::Apptainer,
            "kubernetes" => ExecutorKind::Kubernetes,
            "slurm" => ExecutorKind::Slurm,
            other => ExecutorKind::Ext(other.to_string()),
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum BackendError {
    #[error("image not found: {0}")]
    ImageNotFound(String),
    #[error("image access unauthorized: {0}")]
    ImageUnauthorized(String),
    #[error("invalid spec: {0}")]
    InvalidSpec(String),
    #[error("backend submission cancelled")]
    Cancelled,
    #[error("attempt not found: {0}")]
    NotFound(String),
    #[error("backend unavailable: {0}")]
    Unavailable(String),
    #[error("backend conflict: {0}")]
    Conflict(String),
    #[error("backend timeout: {0}")]
    Timeout(String),
    #[error("backend api error: {0}")]
    Api(String),
    #[error("controller generation is fenced")]
    Fenced,
}

impl BackendError {
    pub fn retryable(&self) -> bool {
        match self {
            BackendError::ImageNotFound(_)
            | BackendError::ImageUnauthorized(_)
            | BackendError::InvalidSpec(_)
            | BackendError::Cancelled
            | BackendError::Fenced => false,
            BackendError::NotFound(_)
            | BackendError::Unavailable(_)
            | BackendError::Conflict(_)
            | BackendError::Timeout(_)
            | BackendError::Api(_) => true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptRef {
    pub job_id: String,
    pub attempt: u32,
}

impl AttemptRef {
    pub fn new(job_id: impl Into<String>, attempt: u32) -> Self {
        Self {
            job_id: job_id.into(),
            attempt,
        }
    }

    pub fn external_name(&self) -> String {
        format!("aruna-{}-a{}", self.job_id.to_lowercase(), self.attempt)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.job_id.is_empty() {
            return Err("job_id is empty".to_string());
        }
        let valid = self
            .job_id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-'));
        if !valid {
            return Err(format!(
                "job_id `{}` contains characters outside [a-z0-9._-]",
                self.job_id
            ));
        }
        Ok(())
    }

    pub fn labels(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("aruna-engine.org/job-id".to_string(), self.job_id.clone()),
            (
                "aruna-engine.org/attempt".to_string(),
                self.attempt.to_string(),
            ),
        ])
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FenceContext {
    pub attempt: AttemptRef,
    pub attempt_epoch: u64,
    pub controller_generation: u64,
}

/// The limits a backend enforces for one exact task; `None` means it bounds no such dimension.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantedResources {
    pub nano_cpus: Option<u64>,
    pub ram_bytes: Option<u64>,
    /// Container disk, such as Docker's storage size or Kubernetes ephemeral storage.
    pub disk_bytes: Option<u64>,
    /// Size of the workspace volume the backend creates for the task.
    pub workspace_bytes: Option<u64>,
    pub walltime_ms: Option<u64>,
}

impl GrantedResources {
    /// The task's own ceilings, for a backend that adds no defaults of its own.
    pub fn requested(resources: &ResourceRequest) -> Self {
        Self {
            nano_cpus: resources
                .cpu_cores
                .map(|cores| u64::from(cores) * 1_000_000_000),
            ram_bytes: resources.ram_bytes,
            disk_bytes: resources.disk_bytes,
            workspace_bytes: None,
            walltime_ms: resources.max_walltime.map(crate::telemetry::duration_ms),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceRequest {
    pub cpu_cores: Option<u32>,
    pub ram_bytes: Option<u64>,
    pub disk_bytes: Option<u64>,
    pub max_walltime: Option<Duration>,
    pub preemptible: bool,
    pub backend_extensions: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceBinding {
    pub s3_endpoint: String,
    pub bucket_name: String,
    pub region: String,
}

/// The slice of the workspace bucket a session sees as a folder below its
/// working directory, served by the backend's S3 mount driver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMount {
    /// Key prefix inside the bucket, empty for the whole bucket, else `/` terminated.
    pub prefix: String,
    /// Absolute container path the prefix appears at.
    pub path: String,
}

/// Per-attempt NFS mount binding ids provisioned for one worker and target; never shared.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NfsBindings {
    /// Binding id for this attempt's read-only job input view.
    #[serde(default)]
    pub input: Option<String>,
    /// Binding id for this attempt's scoped workspace session folder.
    #[serde(default)]
    pub session: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3Mount {
    pub bucket: String,
    pub key: String,
    pub path: String,
    /// A worker cache may keep the content; it is listed in the bucket's cache manifest.
    pub cached: bool,
}

/// Key of the file list that names a run's cached inputs in its input view.
pub const CACHE_MANIFEST_KEY: &str = ".aruna-cache-manifest.json";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StagingMode {
    Files,
    DirectS3,
    S3Mount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserSpec {
    pub uid: u32,
    pub gid: u32,
}

/// The unprivileged identity backends pin when they perform a real user switch.
pub const NOBODY: UserSpec = UserSpec {
    uid: 65_534,
    gid: 65_534,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NetworkAccess {
    Isolated,
    S3Only,
    Open,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityContext {
    pub run_as: UserSpec,
    pub drop_all_caps: bool,
    pub no_new_privileges: bool,
    pub network: NetworkAccess,
    pub read_only_rootfs: bool,
    pub pids_limit: Option<u64>,
    pub seccomp_default: bool,
}

impl Default for SecurityContext {
    fn default() -> Self {
        Self {
            run_as: NOBODY,
            drop_all_caps: true,
            no_new_privileges: true,
            network: NetworkAccess::Isolated,
            read_only_rootfs: false,
            pids_limit: Some(2048),
            seccomp_default: true,
        }
    }
}

pub struct TaskInput {
    pub path: String,
    pub workspace_key: String,
    size: u64,
    stream: Mutex<Option<InputStream>>,
}

impl TaskInput {
    pub fn from_stream(path: impl Into<String>, size: u64, stream: InputStream) -> Self {
        let path = path.into();
        Self {
            workspace_key: path.clone(),
            path,
            size,
            stream: Mutex::new(Some(stream)),
        }
    }

    pub fn from_workspace(
        path: impl Into<String>,
        workspace_key: impl Into<String>,
        size: u64,
        stream: InputStream,
    ) -> Self {
        Self {
            path: path.into(),
            workspace_key: workspace_key.into(),
            size,
            stream: Mutex::new(Some(stream)),
        }
    }

    /// An input read from a backend stream, whose errors become I/O errors.
    pub fn from_blob(
        path: impl Into<String>,
        size: u64,
        blob: BackendStream<Result<Bytes, StreamError>>,
    ) -> Self {
        let stream = blob.map(|chunk| chunk.map_err(io::Error::other));
        Self::from_stream(path, size, Box::pin(stream))
    }

    pub fn from_bytes(path: impl Into<String>, bytes: impl Into<Bytes>) -> Self {
        let bytes = bytes.into();
        let size = bytes.len() as u64;
        Self::from_stream(
            path,
            size,
            Box::pin(futures_util::stream::iter([Ok(bytes)])),
        )
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn take_stream(&self) -> Option<InputStream> {
        self.stream.lock().ok()?.take()
    }
}

impl fmt::Debug for TaskInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskInput")
            .field("path", &self.path)
            .field("workspace_key", &self.workspace_key)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl PartialEq for TaskInput {
    fn eq(&self, other: &Self) -> bool {
        self.path == other.path
            && self.workspace_key == other.workspace_key
            && self.size == other.size
    }
}

impl Eq for TaskInput {}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

impl Drop for Secret {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// The call that draws a secret of `length` letters and digits from the OS random source.
pub fn draw_secret(length: usize) -> IoCall {
    Effect::Net(NetEffect::DrawSecret(length)).into()
}

/// The secret a draw answered.
pub fn drawn_secret(result: IoResult) -> Result<Secret, IoError> {
    match result.event()? {
        Event::Net(NetEvent::SecretDrawn(secret)) => Ok(secret),
        other => Err(IoError::Unexpected {
            expected: "NetEvent::SecretDrawn",
            got: other.label(),
        }),
    }
}

/// Secret bytes such as keys or sealed payloads in plain form. Debug output is
/// redacted, the bytes are zeroed on drop, and equality runs in constant time.
#[derive(Clone, Serialize, Deserialize)]
pub struct SecretBytes(Vec<u8>);

impl SecretBytes {
    pub fn new(value: Vec<u8>) -> Self {
        Self(value)
    }

    pub fn expose(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretBytes(***)")
    }
}

impl PartialEq for SecretBytes {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_slice().ct_eq(other.0.as_slice()).into()
    }
}

impl Eq for SecretBytes {}

impl Drop for SecretBytes {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// One secret allocation that several effects use in turn, so an operation can hand a key on
/// after an effect used it. A clone shares the allocation and never copies the bytes; they are
/// zeroed when the last handle drops.
#[derive(Clone, PartialEq, Eq)]
pub struct SharedSecret(std::sync::Arc<SecretBytes>);

impl SharedSecret {
    pub fn new(secret: SecretBytes) -> Self {
        Self(std::sync::Arc::new(secret))
    }

    pub fn bytes(&self) -> &SecretBytes {
        &self.0
    }
}

impl fmt::Debug for SharedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SharedSecret(***)")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogLimits {
    #[serde(rename = "max_bytes_per_stream")]
    pub max_stream_bytes: usize,
    pub inline_tail_bytes: usize,
}

impl Default for LogLimits {
    fn default() -> Self {
        Self {
            max_stream_bytes: 256 * 1024,
            inline_tail_bytes: 8 * 1024,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct TaskSpec {
    pub attempt: AttemptRef,
    pub image: String,
    pub entrypoint: Option<Vec<String>>,
    pub command: Vec<String>,
    pub workdir: Option<String>,
    pub inputs: Vec<TaskInput>,
    pub s3_mounts: Vec<S3Mount>,
    pub staging_mode: StagingMode,
    pub output_paths: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub secret_env: BTreeMap<String, Secret>,
    /// Values released from the secret vault for this attempt, by env name; never stored and
    /// delivered in every staging mode, apart from the S3 credential.
    pub vault_env: BTreeMap<String, Secret>,
    pub resources: ResourceRequest,
    pub workspace: Option<WorkspaceBinding>,
    pub security: SecurityContext,
    pub log_limits: LogLimits,
    /// The task is an interactive session: it stays running until the node ends
    /// it, and the node opens a byte channel to the helper inside it.
    pub session: bool,
    /// Set for a session only: where its workspace bucket is mounted.
    pub session_mount: Option<SessionMount>,
    /// The NFS bindings made for this attempt alone; an NFS share mount refuses without one.
    pub nfs_mounts: NfsBindings,
}

impl TaskSpec {
    pub fn new(attempt: AttemptRef, image: impl Into<String>) -> Self {
        Self {
            attempt,
            image: image.into(),
            entrypoint: None,
            command: Vec::new(),
            workdir: None,
            inputs: Vec::new(),
            s3_mounts: Vec::new(),
            staging_mode: StagingMode::Files,
            output_paths: Vec::new(),
            env: BTreeMap::new(),
            secret_env: BTreeMap::new(),
            vault_env: BTreeMap::new(),
            resources: ResourceRequest::default(),
            workspace: None,
            security: SecurityContext::default(),
            log_limits: LogLimits::default(),
            session: false,
            session_mount: None,
            nfs_mounts: NfsBindings::default(),
        }
    }

    /// Whether the task reaches its workspace bucket over S3: a session, or a run bound to one.
    pub fn reaches_s3(&self) -> bool {
        self.session || self.workspace.is_some()
    }

    pub fn effective_env(&self) -> BTreeMap<String, String> {
        let mut env = self.env.clone();
        env.insert("ARUNA_JOB_ID".to_string(), self.attempt.job_id.clone());
        // Such a task reaches its bucket over S3, whatever the staging mode of its inputs is.
        if self.staging_mode == StagingMode::DirectS3 || self.reaches_s3() {
            if let Some(workspace) = &self.workspace {
                env.insert(
                    "AWS_ENDPOINT_URL".to_string(),
                    workspace.s3_endpoint.clone(),
                );
                env.insert("AWS_REGION".to_string(), workspace.region.clone());
                env.insert(
                    "ARUNA_WORKSPACE_BUCKET".to_string(),
                    workspace.bucket_name.clone(),
                );
            }
            for (key, value) in &self.secret_env {
                env.insert(key.clone(), value.expose().to_string());
            }
        }
        for (key, value) in &self.vault_env {
            env.insert(key.clone(), value.expose().to_string());
        }
        env
    }

    /// Refuses a released value whose env name is not a plain variable name or would shadow
    /// the task's own env, its credential or a name Aruna or S3 tools read.
    pub fn check_vault_env(&self) -> Result<(), String> {
        for name in self.vault_env.keys() {
            let taken = self.env.contains_key(name) || self.secret_env.contains_key(name);
            if !valid_vault_env(name) || taken {
                return Err(format!("`{name}` cannot carry a released secret"));
            }
        }
        Ok(())
    }
}

/// Whether `name` is a plain environment variable name that never shadows Aruna or AWS names.
pub fn valid_vault_env(name: &str) -> bool {
    let plain = !name.is_empty()
        && !name.as_bytes()[0].is_ascii_digit()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    plain && !name.starts_with("ARUNA_") && !name.starts_with("AWS_")
}

pub fn normalize_container_path(path: &str) -> Result<PathBuf, String> {
    let path = Path::new(path);
    if !path.is_absolute() || path == Path::new("/") {
        return Err("container path must be absolute and non-root".to_string());
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::RootDir => normalized.push("/"),
            Component::Normal(part) if !part.as_encoded_bytes().contains(&0) => {
                normalized.push(part)
            }
            _ => return Err("container path contains an unsafe component".to_string()),
        }
    }
    Ok(normalized)
}

pub fn paths_overlap(input: &str, output_parent: &str) -> Result<bool, String> {
    let input = normalize_container_path(input)?;
    let output_parent = normalize_container_path(output_parent)?;
    Ok(input == output_parent || output_parent.starts_with(&input))
}

/// True when a container path carries a POSIX 12.13 wildcard.
pub fn has_wildcard(path: &str) -> bool {
    path.contains(WILDCARDS)
}

/// Brace alternatives such as `*.{bam,bai}` expand and a `**` component spans
/// directories, as in Nextflow's Java globs.
fn build_glob(pattern: &str) -> Result<Glob, String> {
    // `literal_separator` keeps `*` and `?` inside one path component, as POSIX requires.
    GlobBuilder::new(pattern)
        .literal_separator(true)
        .empty_alternates(true)
        .build()
        .map_err(|error| error.to_string())
}

/// Compile one output pattern into a matcher anchored at the absolute pattern.
pub fn output_glob(pattern: &str) -> Result<GlobMatcher, String> {
    normalize_container_path(pattern)?;
    Ok(build_glob(pattern)?.compile_matcher())
}

/// The pattern that selects every file below the literal directory `path`.
pub fn directory_pattern(path: &str) -> String {
    format!("{}/*", globset::escape(path))
}

/// Deepest ancestor of a pattern free of wildcards and braces, which is the directory
/// a backend enumerates. A path without either yields itself.
pub fn literal_prefix(pattern: &str) -> Result<PathBuf, String> {
    let normalized = normalize_container_path(pattern)?;
    let mut prefix = PathBuf::from("/");
    for component in normalized.components() {
        let Component::Normal(part) = component else {
            continue;
        };
        let name = part.to_string_lossy();
        if name.contains(WILDCARDS) || name.contains('{') {
            break;
        }
        prefix.push(part);
    }
    Ok(prefix)
}

/// The part of `path` below `prefix`, split on a path-component boundary.
/// `None` when `prefix` is not a strict ancestor of `path`.
pub fn output_suffix(path: &str, prefix: &str) -> Option<String> {
    let path = normalize_container_path(path).ok()?;
    let prefix = normalize_container_path(prefix).ok()?;
    let suffix = path.strip_prefix(&prefix).ok()?.to_str()?;
    (!suffix.is_empty()).then(|| suffix.to_string())
}

/// The declared outputs of one attempt: a wildcard path selects every file it
/// matches or that lies below a directory it matches, a wildcard-free path only itself.
#[derive(Debug)]
pub struct OutputMatcher {
    literals: Vec<String>,
    patterns: GlobSet,
}

impl OutputMatcher {
    pub fn new<'a>(declared: impl IntoIterator<Item = &'a str>) -> Result<Self, String> {
        let mut literals = Vec::new();
        let mut builder = GlobSetBuilder::new();
        for path in declared {
            normalize_container_path(path)?;
            if has_wildcard(path) {
                builder.add(build_glob(path)?);
            } else {
                literals.push(path.to_string());
            }
        }
        Ok(Self {
            literals,
            patterns: builder.build().map_err(|error| error.to_string())?,
        })
    }

    pub fn is_match(&self, path: &str) -> bool {
        self.literals.iter().any(|literal| literal == path)
            || Path::new(path)
                .ancestors()
                .any(|ancestor| self.patterns.is_match(ancestor))
    }
}

/// The reason of a `Failed` attempt that was killed for lack of memory.
pub const OOM_KILLED: &str = "oom-killed";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AttemptPhase {
    Submitted,
    Running,
    Exited {
        code: i32,
    },
    /// The payload itself is why the attempt ended: job-specific evidence that
    /// is permanent wherever the same work runs.
    Failed {
        reason: String,
    },
    /// The attempt ended without job-specific evidence, so only this node's
    /// infrastructure failed and the same work may still succeed elsewhere.
    SystemError {
        reason: String,
    },
    Cancelled,
}

impl AttemptPhase {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            AttemptPhase::Exited { .. }
                | AttemptPhase::Failed { .. }
                | AttemptPhase::SystemError { .. }
                | AttemptPhase::Cancelled
        )
    }

    pub fn tes_state(&self) -> TesState {
        match self {
            AttemptPhase::Submitted => TesState::Initializing,
            AttemptPhase::Running => TesState::Running,
            AttemptPhase::Exited { code: 0 } => TesState::Complete,
            AttemptPhase::Exited { .. } | AttemptPhase::Failed { .. } => TesState::ExecutorError,
            AttemptPhase::SystemError { .. } => TesState::SystemError,
            AttemptPhase::Cancelled => TesState::Canceled,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TesState {
    Queued,
    Initializing,
    Running,
    Complete,
    ExecutorError,
    SystemError,
    Canceled,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptStatus {
    pub phase: AttemptPhase,
    pub backend_ref: String,
    pub started_at_ms: Option<u64>,
    pub finished_at_ms: Option<u64>,
    /// Bounded human-readable termination evidence, such as a reason plus a
    /// message, that a backend may attach to a terminal phase.
    pub detail: Option<String>,
}

impl AttemptStatus {
    pub fn is_terminal(&self) -> bool {
        self.phase.is_terminal()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResumePoint {
    Observe,
    Submit,
    Stage,
    Unsuspend,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdoptableEvidence {
    pub status: AttemptStatus,
    pub resume: ResumePoint,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactEvidence {
    pub artifact_kind: String,
    pub backend_ref: Option<String>,
    pub observed_epoch: Option<u64>,
    pub observed_generation: Option<u64>,
    pub exact_identity: bool,
    pub multiple: bool,
    pub foreign: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReconcileEvidence {
    Adoptable(AdoptableEvidence),
    Unadoptable(ArtifactEvidence),
    Absent,
    Tombstoned(TombstoneEvidence),
    Unavailable(BackendError),
}

#[derive(Debug, PartialEq, Eq)]
pub enum CancelEvidence {
    Stopped(AttemptStatus),
    Requested,
    AlreadyGone,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogTails {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub stdout_total: u64,
    pub stderr_total: u64,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

pub struct TaskOutput {
    pub size: u64,
    pub chunks: OutputChunks,
}

impl fmt::Debug for TaskOutput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskOutput")
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl PartialEq for TaskOutput {
    fn eq(&self, other: &Self) -> bool {
        self.size == other.size
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TombstoneSpec {
    pub terminal_ref: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TombstoneEvidence {
    pub backend_ref: String,
    pub attempt_epoch: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vault_env_checked() {
        // A released value reaches the task in every staging mode, never under a taken name.
        let spec = |name: &str| {
            let mut spec = TaskSpec::new(AttemptRef::new("job", 0), "image");
            spec.env.insert("MODE".to_string(), "fast".to_string());
            spec.vault_env
                .insert(name.to_string(), Secret::new("canary-5e1f"));
            spec
        };
        let good = spec("WEBIN_PASSWORD");
        assert_eq!(good.check_vault_env(), Ok(()));
        assert_eq!(good.staging_mode, StagingMode::Files);
        assert_eq!(good.effective_env()["WEBIN_PASSWORD"], "canary-5e1f");
        assert!(!format!("{good:?}").contains("canary"));
        for taken in [
            "MODE",
            "ARUNA_JOB_ID",
            "AWS_SECRET_ACCESS_KEY",
            "1PASS",
            "A-B",
            "",
        ] {
            assert!(spec(taken).check_vault_env().is_err(), "{taken}");
        }
    }

    #[test]
    fn secret_bytes_redacted() {
        let secret = SecretBytes::new(b"canary-3c9d".to_vec());
        let rendered = format!("{secret:?} {:?}", Some(&secret));
        assert!(!rendered.contains("canary") && !rendered.contains("99, 97"));
        assert_eq!(secret, SecretBytes::new(b"canary-3c9d".to_vec()));
        assert_ne!(secret, SecretBytes::new(b"canary-3c9e".to_vec()));
        assert_ne!(secret, SecretBytes::new(b"canary".to_vec()));
    }

    const LISTING: [&str; 6] = [
        "/out/a.txt",
        "/out/b.txt",
        "/out/ab.txt",
        "/out/report.csv",
        "/out/sub/c.txt",
        "/out/sub/deep/d.txt",
    ];

    fn matched(pattern: &str) -> Vec<&'static str> {
        let glob = output_glob(pattern).unwrap();
        LISTING
            .into_iter()
            .filter(|path| glob.is_match(path))
            .collect()
    }

    #[test]
    fn expands_posix_pattern() {
        // `*` and `?` must stay inside one path component; `[..]` is a class.
        assert_eq!(
            matched("/out/*.txt"),
            vec!["/out/a.txt", "/out/b.txt", "/out/ab.txt"]
        );
        assert_eq!(matched("/out/?.txt"), vec!["/out/a.txt", "/out/b.txt"]);
        assert_eq!(matched("/out/[ab].txt"), vec!["/out/a.txt", "/out/b.txt"]);
        assert_eq!(matched("/out/sub/*.txt"), vec!["/out/sub/c.txt"]);
        assert!(matched("/out/*.md").is_empty());
        // A `**` component spans any number of directories; inside a name it is one `*`.
        assert_eq!(
            matched("/out/**/*.txt"),
            vec![
                "/out/a.txt",
                "/out/b.txt",
                "/out/ab.txt",
                "/out/sub/c.txt",
                "/out/sub/deep/d.txt"
            ]
        );
        assert_eq!(matched("/out/a**.txt"), vec!["/out/a.txt", "/out/ab.txt"]);
        assert!(output_glob("/out/[a.txt").is_err());
    }

    #[test]
    fn expands_brace_alternatives() {
        // Nextflow sends Java globs, so `*.{bam,bai}` selects both suffixes.
        let glob = output_glob("/out/*.{bam,bai}").unwrap();
        assert!(glob.is_match("/out/a.bam"));
        assert!(glob.is_match("/out/a.bai"));
        assert!(!glob.is_match("/out/a.sam"));
        assert!(!glob.is_match("/out/a.{bam,bai}"));
        // An empty alternative and a group in a group select as in Bash.
        let glob = output_glob("/out/*.bam{,.{bai,csi}}").unwrap();
        for path in ["/out/a.bam", "/out/a.bam.bai", "/out/.b.bam.csi"] {
            assert!(glob.is_match(path), "{path}");
        }
        assert!(!glob.is_match("/out/a.bam.md5"));
        let glob = output_glob("/out/{a,b}/*.txt").unwrap();
        assert!(glob.is_match("/out/a/x.txt"));
        assert!(!glob.is_match("/out/c/x.txt"));
        // Enumeration starts above the brace, so `{a,b}` is never created as a directory.
        assert_eq!(
            literal_prefix("/out/{a,b}/*.txt").unwrap(),
            Path::new("/out")
        );

        // Without a wildcard the path is one literal file, braces included.
        assert!(!has_wildcard("/out/{a,b}.csv"));
        let matcher = OutputMatcher::new(["/out/{a,b}.csv", "/out/[ab]{x,y}.txt"]).unwrap();
        assert!(matcher.is_match("/out/{a,b}.csv"));
        assert!(!matcher.is_match("/out/a.csv"));
        assert!(matcher.is_match("/out/ay.txt"));
        assert!(!matcher.is_match("/out/a{x,y}.txt"));
    }

    #[test]
    fn detects_wildcards() {
        assert!(has_wildcard("/out/*.txt"));
        assert!(has_wildcard("/out/?.txt"));
        assert!(has_wildcard("/out/[ab].txt"));
        assert!(!has_wildcard("/out/report.txt"));
    }

    #[test]
    fn finds_literal_prefix() {
        assert_eq!(literal_prefix("/out/*.txt").unwrap(), Path::new("/out"));
        assert_eq!(literal_prefix("/out/*/x.txt").unwrap(), Path::new("/out"));
        assert_eq!(literal_prefix("/*.txt").unwrap(), Path::new("/"));
        assert_eq!(
            literal_prefix("/out/report.txt").unwrap(),
            Path::new("/out/report.txt")
        );
        assert!(literal_prefix("out/*.txt").is_err());
    }

    #[test]
    fn strips_output_prefix() {
        assert_eq!(output_suffix("/out/a.txt", "/out").unwrap(), "a.txt");
        assert_eq!(
            output_suffix("/out/sub/deep/d.txt", "/out").unwrap(),
            "sub/deep/d.txt"
        );
        assert_eq!(
            output_suffix("/out/sub/c.txt", "/out/sub").unwrap(),
            "c.txt"
        );
        // A prefix must end on a component boundary and stay a strict ancestor.
        assert!(output_suffix("/output/a.txt", "/out").is_none());
        assert!(output_suffix("/out", "/out").is_none());
        assert!(output_suffix("/other/a.txt", "/out").is_none());
    }

    fn resources() -> EffectiveResources {
        EffectiveResources {
            cpu_cores: 8,
            ram_bytes: 1024,
            disk_bytes: 2048,
            max_walltime_ms: 60_000,
            preemptible: false,
            gpus: 0,
        }
    }

    #[test]
    fn envelope_filters_requests() {
        // An unmeasured ceiling is unknown, never zero, so it must not filter.
        assert!(ResourceEnvelope::default().fits(&resources()));
        assert!(
            ResourceEnvelope {
                max_cpu_cores: Some(8),
                max_ram_bytes: Some(1024),
                max_disk_bytes: Some(2048),
                max_concurrent: None,
            }
            .fits(&resources())
        );
        for envelope in [
            ResourceEnvelope {
                max_cpu_cores: Some(4),
                ..Default::default()
            },
            ResourceEnvelope {
                max_ram_bytes: Some(512),
                ..Default::default()
            },
            ResourceEnvelope {
                max_disk_bytes: Some(1024),
                ..Default::default()
            },
        ] {
            assert!(!envelope.fits(&resources()), "{envelope:?}");
        }
    }

    #[test]
    fn roundtrips_target_id() {
        let target = ExecutionTargetId {
            node_id: iroh::SecretKey::from_bytes(&[3u8; 32]).public(),
            backend: "docker".to_string(),
            executor_kind: "docker".to_string(),
        };
        let encoded = postcard::to_allocvec(&target).unwrap();
        assert_eq!(encoded.len(), 46);
        assert_eq!(
            postcard::from_bytes::<ExecutionTargetId>(&encoded).unwrap(),
            target
        );

        let availability = ExecutorAvailability {
            free_cpu_cores: Some(2),
            free_ram_bytes: None,
            free_disk_bytes: None,
            active_executions: 1,
            observed_at_ms: 1_700_000_000_000,
        };
        assert_eq!(
            postcard::from_bytes::<ExecutorAvailability>(
                &postcard::to_allocvec(&availability).unwrap()
            )
            .unwrap(),
            availability
        );
        // Canonical empty encodings: every unknown field is one absent-option byte.
        assert_eq!(
            postcard::to_allocvec(&ResourceEnvelope::default()).unwrap(),
            vec![0u8; 4]
        );
    }

    fn subject(node_id: NodeId) -> PlacementSubject {
        PlacementSubject {
            node_id,
            generation: 2,
            location: "eu-west".to_string(),
            labels: BTreeMap::new(),
            executor_kind: None,
            local_to_controller: true,
        }
    }

    #[test]
    fn capability_pins_kind() {
        // The advertised subject must name the backend it describes, otherwise a
        // policy that selects an executor kind would evaluate the wrong site.
        let node_id = iroh::SecretKey::from_bytes(&[5u8; 32]).public();
        let capability =
            ExecutorCapability::new("docker".to_string(), "docker".to_string(), subject(node_id))
                .expect("subject is valid");

        assert_eq!(capability.subject.executor_kind.as_deref(), Some("docker"));
        assert_eq!(capability.target(node_id).executor_kind, "docker");
        assert!(capability.validate(node_id).is_ok());
        assert!(!capability.supports(StagingMode::Files));

        let mut foreign = capability.clone();
        foreign.kind = "apptainer".to_string();
        assert!(foreign.validate(node_id).is_err());
    }

    #[test]
    fn zero_concurrency_filters() {
        // A backend that admits no concurrent execution can never fit a request.
        assert!(
            !ResourceEnvelope {
                max_concurrent: Some(0),
                ..Default::default()
            }
            .fits(&resources())
        );
    }

    #[test]
    fn classifies_failures() {
        // Job-specific evidence is an executor error; infrastructure evidence is
        // a system error, which is what keeps it retryable elsewhere.
        let failed = AttemptPhase::Failed {
            reason: OOM_KILLED.to_string(),
        };
        let lost = AttemptPhase::SystemError {
            reason: "lost evidence after recorded start".to_string(),
        };
        assert_eq!(failed.tes_state(), TesState::ExecutorError);
        assert_eq!(lost.tes_state(), TesState::SystemError);
        assert!(failed.is_terminal());
        assert!(lost.is_terminal());
    }

    #[test]
    fn matches_declared_outputs() {
        let matcher = OutputMatcher::new(["/out/report.txt", "/out/*.csv"]).unwrap();
        assert!(matcher.is_match("/out/report.txt"));
        assert!(matcher.is_match("/out/report.csv"));
        assert!(!matcher.is_match("/out/sub/report.csv"));
        assert!(!matcher.is_match("/out/other.txt"));
    }

    #[test]
    fn matches_directory_files() {
        // A pattern naming a directory, like Nextflow's `*_data`, selects every file below it.
        let matcher = OutputMatcher::new(["/work/*_data"]).unwrap();
        assert!(matcher.is_match("/work/multiqc_data/multiqc.log"));
        assert!(matcher.is_match("/work/multiqc_data/plots/a.txt"));
        assert!(!matcher.is_match("/work/multiqc_report.html"));
        assert!(!matcher.is_match("/other/multiqc_data/multiqc.log"));
    }

    #[test]
    fn selects_directory_files() {
        // A directory name keeps its glob characters literal.
        let matcher = OutputMatcher::new([directory_pattern("/out/a{b,c}").as_str()]).unwrap();
        assert!(matcher.is_match("/out/a{b,c}/report.txt"));
        assert!(matcher.is_match("/out/a{b,c}/deep/plot.txt"));
        assert!(!matcher.is_match("/out/ab/report.txt"));
        assert!(!matcher.is_match("/out/a{b,c}"));
    }
}
