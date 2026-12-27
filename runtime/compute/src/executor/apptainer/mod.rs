//! Runs tasks in Apptainer containers and reports their attempt status.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::SeekFrom;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Output, Stdio};
use std::time::{Duration, Instant};

use aruna_core::compute::backend::RuntimeDestination;
use aruna_core::compute::runtimes::SESSION_SOCKET_PATH;
use aruna_core::compute::{
    AdoptableEvidence, ArtifactEvidence, AttemptPhase, AttemptStatus, BackendError, CancelEvidence,
    ExecutorKind, FenceContext, GrantedResources, LogLimits, LogTails, MAX_OUTPUT_MATCHES,
    NetworkAccess, OutputMatcher, ReconcileEvidence, ResumePoint, StagingMode, TaskOutput,
    TaskSpec, TombstoneEvidence, TombstoneSpec, UserSpec, literal_prefix, normalize_container_path,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::process::Command as TokioCommand;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::channel::ChannelStream;
use super::config::ApptainerConfig;
use super::logs::BoundedTail;
use super::staging::{StageLayout, StagePlan};
use super::{
    BackendCaps, ExecutorBackend, SessionChannel, digest_pinned, enforced_limit, host_capabilities,
};
use aruna_clock::unix_timestamp_millis;

mod runtime;
#[cfg(feature = "slurm")]
pub mod slurm;
mod state;

use state::{
    AttemptRecord, BindMount, ControlGuard, ControlRecord, LaunchRecord, OciMetadata,
    PayloadRecord, ProcessRecord, StateRoot, StatusRecord, read_json, read_optional, sync_dir,
    write_json,
};

/// How long the installed Apptainer may take to tell its version.
const VERSION_DEADLINE: Duration = Duration::from_secs(30);

pub struct ApptainerBackend {
    config: ApptainerConfig,
    state: StateRoot,
}

impl ApptainerBackend {
    pub fn with_config(config: ApptainerConfig) -> Result<Self, BackendError> {
        let state = StateRoot::open(&config.state_root)?;
        std::fs::create_dir_all(&config.sif_cache).map_err(io_error)?;
        Ok(Self { config, state })
    }

    pub fn config(&self) -> &ApptainerConfig {
        &self.config
    }

    fn attempt_status(&self, context: &FenceContext) -> Result<AttemptStatus, BackendError> {
        validate_control(self.state.read(context)?, context)?;
        let directory = self.state.attempt_dir(context);
        if let Some(status) = read_optional::<StatusRecord>(&directory.join("status.json"))? {
            return Ok(to_status(&directory, status));
        }
        if let Some(payload) = read_optional::<PayloadRecord>(&directory.join("payload.json"))? {
            let running = running_status(&directory, payload.started_at_ms);
            if runtime::process_live(&payload.process)? || !runtime::cgroup_empty(&payload.cgroup)?
            {
                return Ok(running);
            }
            return settle_status(&directory, running);
        }
        if directory.join("supervisor.json").exists() {
            return settle_status(&directory, submitted_status(&directory));
        }
        Err(BackendError::NotFound(context.attempt.external_name()))
    }

    fn existing_status(
        &self,
        context: &FenceContext,
    ) -> Result<Option<AttemptStatus>, BackendError> {
        match self.attempt_status(context) {
            Ok(status) => Ok(Some(status)),
            Err(BackendError::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn cgroup_path(&self, context: &FenceContext) -> PathBuf {
        self.config
            .cgroup_root
            .join(context.attempt.external_name())
    }

    /// Stages the attempt directory. `guard` moves into each blocking task, so a
    /// cancelled caller never releases the fence while files are still replaced.
    async fn prepare_attempt(
        &self,
        guard: ControlGuard,
        context: &FenceContext,
        spec: &TaskSpec,
        sif: PathBuf,
        metadata: OciMetadata,
    ) -> Result<(ControlGuard, PathBuf), BackendError> {
        let mut plan = StagePlan::from_spec(spec)?;
        // The helper's socket lives in the working directory, so a session
        // needs it bound as a host directory the node can reach.
        if spec.session
            && let Some(workdir) = &spec.workdir
        {
            plan.layout.output_parents.insert(PathBuf::from(workdir));
        }
        let directory = self.state.attempt_dir(context);
        let (guard, temp) = stage_attempt(&directory, context.controller_generation, guard).await?;
        let layout_digest = plan.layout.digest();
        let binds = stage_files(&temp, &directory, plan).await?;
        let argv = command_argv(spec, &metadata)?;
        let record = AttemptRecord {
            attempt_epoch: context.attempt_epoch,
            pinned_image: spec.image.clone(),
            layout_digest,
            output_paths: spec.output_paths.clone(),
        };
        let (memory, cores) = enforced_limits(&self.config, spec)?;
        let launch = LaunchRecord {
            sif,
            argv,
            binds,
            workdir: spec.workdir.clone(),
            cgroup: self.cgroup_path(context),
            control: self.state.control_dir(context).join("control.json"),
            stop_grace_ms: self
                .config
                .stop_grace
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
            walltime_ms: spec
                .resources
                .max_walltime
                .map(|duration| duration.as_millis().try_into().unwrap_or(u64::MAX)),
            pids_limit: spec.security.pids_limit.unwrap_or(2048),
            memory_bytes: memory,
            cpu_cores: u32::try_from(cores).unwrap_or(u32::MAX),
            isolated_network: spec.security.network == NetworkAccess::Isolated,
        };
        let guard = commit_attempt(temp, directory.clone(), guard, move |temp| {
            write_json(&temp.join("attempt.json"), &record)?;
            write_json(&temp.join("launch.json"), &launch)
        })
        .await?;
        Ok((guard, directory))
    }

    async fn spawn_supervisor(
        &self,
        directory: &Path,
        spec: &TaskSpec,
        cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        let mut command = Command::new(std::env::current_exe().map_err(io_error)?);
        command
            .arg("apptainer-supervisor")
            .arg(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("APPTAINERENV_") {
                command.env_remove(key);
            }
        }
        for (key, value) in spec.effective_env() {
            validate_env_key(&key)?;
            command.env(format!("APPTAINERENV_{key}"), value);
        }
        let mut child = command.spawn().map_err(io_error)?;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if cancel.is_cancelled() {
                reap(child).await;
                return Err(BackendError::Cancelled);
            }
            if directory.join("supervisor.json").exists() {
                return Ok(submitted_status(directory));
            }
            if let Some(status) = child.try_wait().map_err(io_error)? {
                return Err(BackendError::Api(format!(
                    "Apptainer supervisor exited before readiness: {status}"
                )));
            }
            if Instant::now() >= deadline {
                reap(child).await;
                return Err(BackendError::Timeout(
                    "Apptainer supervisor readiness timed out".to_string(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn ensure_sif(
        &self,
        image: &str,
        cancel: &CancellationToken,
    ) -> Result<(PathBuf, OciMetadata), BackendError> {
        let digest = image
            .rsplit_once("@sha256:")
            .map(|(_, digest)| digest)
            .ok_or_else(|| BackendError::InvalidSpec("image must be digest-pinned".to_string()))?;
        let sif = self.config.sif_cache.join(format!("{digest}.sif"));
        let metadata_path = self.config.sif_cache.join(format!("{digest}.json"));
        let lock_path = self.config.sif_cache.join(format!("{digest}.lock"));
        let _lock = tokio::task::spawn_blocking(move || -> Result<File, BackendError> {
            let lock = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(lock_path)
                .map_err(io_error)?;
            lock.lock().map_err(io_error)?;
            Ok(lock)
        })
        .await
        .map_err(|error| BackendError::Api(format!("Apptainer lock task failed: {error}")))??;
        if sif.exists() && metadata_path.exists() {
            return Ok((sif, read_json(&metadata_path)?));
        }
        if cancel.is_cancelled() {
            return Err(BackendError::Cancelled);
        }
        let temp = self.config.sif_cache.join(format!("{digest}.sif.tmp"));
        let mut command = TokioCommand::new("apptainer");
        command
            .args(["pull", "--disable-cache", "--force"])
            .arg(&temp)
            .arg(format!("docker://{image}"))
            .kill_on_drop(true);
        let output = tokio::select! {
            _ = cancel.cancelled() => return Err(BackendError::Cancelled),
            result = tokio::time::timeout(self.config.pull_deadline, command.output()) => {
                result
                    .map_err(|_| BackendError::Timeout("Apptainer image pull timed out".to_string()))?
                    .map_err(io_error)?
            }
        };
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(pull_error(&stderr, output.status));
        }
        File::open(&temp)
            .and_then(|file| file.sync_all())
            .map_err(io_error)?;
        std::fs::rename(&temp, &sif).map_err(io_error)?;
        sync_dir(&self.config.sif_cache)?;
        let metadata = inspect_metadata(&sif, self.config.pull_deadline, cancel).await?;
        write_json(&metadata_path, &metadata)?;
        Ok((sif, metadata))
    }
}

/// Memory bytes and CPU cores an attempt of `spec` is launched with.
fn enforced_limits(config: &ApptainerConfig, spec: &TaskSpec) -> Result<(u64, u64), BackendError> {
    let memory = enforced_limit(spec.resources.ram_bytes, config.default_mem_bytes, "memory")?;
    let cores = enforced_limit(
        spec.resources.cpu_cores.map(u64::from),
        config.default_cpu_cores.map(u64::from),
        "cpu",
    )?;
    Ok((memory, cores.min(u64::from(u32::MAX))))
}

#[async_trait]
impl ExecutorBackend for ApptainerBackend {
    fn kind(&self) -> ExecutorKind {
        ExecutorKind::Apptainer
    }

    fn destination(&self) -> Option<RuntimeDestination> {
        Some(RuntimeDestination::Apptainer {
            state_root: self.config.state_root.display().to_string(),
        })
    }

    fn capabilities(&self) -> BackendCaps {
        host_capabilities(self.config.envelope)
    }

    fn granted(&self, spec: &TaskSpec) -> Result<GrantedResources, BackendError> {
        let (memory, cores) = enforced_limits(&self.config, spec)?;
        Ok(GrantedResources {
            nano_cpus: Some(cores * 1_000_000_000),
            ram_bytes: Some(memory),
            // Apptainer cannot limit the disk space of a job, so a request for it is no promise.
            disk_bytes: None,
            workspace_bytes: None,
            walltime_ms: spec
                .resources
                .max_walltime
                .map(aruna_core::telemetry::duration_ms),
        })
    }

    /// Apptainer performs no user switch, so tasks inherit the service identity.
    fn run_identity(&self) -> UserSpec {
        process_identity()
    }

    async fn health(&self) -> Result<(), BackendError> {
        let version = TokioCommand::new("apptainer")
            .arg("version")
            .kill_on_drop(true)
            .output();
        let output = tokio::time::timeout(VERSION_DEADLINE, version)
            .await
            .map_err(|_| BackendError::Unavailable("Apptainer does not answer".to_string()))?
            .map_err(io_error)?;
        if !output.status.success() || output.stdout.is_empty() {
            return Err(BackendError::Unavailable(
                "Apptainer version check failed".to_string(),
            ));
        }
        if is_root(process_identity()) {
            return Err(BackendError::Unavailable(
                "Apptainer executor must run as a non-root user".to_string(),
            ));
        }
        self.state.verify()?;
        runtime::probe_cgroup(&self.config.cgroup_root)
    }

    async fn resolve_image(
        &self,
        image: &str,
        cancel: &CancellationToken,
    ) -> Result<String, BackendError> {
        if digest_pinned(image) {
            Ok(image.to_string())
        } else {
            resolve_digest(image, self.config.pull_deadline, cancel).await
        }
    }

    async fn fence(&self, context: &FenceContext) -> Result<(), BackendError> {
        context
            .attempt
            .validate()
            .map_err(BackendError::InvalidSpec)?;
        self.state.control(context).map(|_| ())
    }

    async fn submit(
        &self,
        context: &FenceContext,
        spec: &TaskSpec,
        cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        validate_spec(context, spec)?;
        let guard = self.state.control(context)?;
        if guard.tombstone().is_some() {
            return Err(BackendError::Conflict("attempt is tombstoned".to_string()));
        }
        if let Some(status) = self.existing_status(context)? {
            if matches!(status.phase, AttemptPhase::SystemError { .. }) {
                return Ok(status);
            }
            let payload = self.state.attempt_dir(context).join("payload.json");
            let supervisor = self.state.attempt_dir(context).join("supervisor.json");
            if payload.exists()
                || read_optional::<ProcessRecord>(&supervisor)?
                    .is_some_and(|record| runtime::process_live(&record).unwrap_or(false))
                || status.is_terminal()
            {
                return Ok(status);
            }
        }
        if !runtime::cgroup_empty(&self.cgroup_path(context))? {
            return Err(BackendError::Conflict(
                "attempt cgroup contains an unowned process".to_string(),
            ));
        }
        if cancel.is_cancelled() {
            return Err(BackendError::Cancelled);
        }
        let (sif, metadata) = self.ensure_sif(&spec.image, cancel).await?;
        let (_guard, directory) = self
            .prepare_attempt(guard, context, spec, sif, metadata)
            .await?;
        self.spawn_supervisor(&directory, spec, cancel).await
    }

    async fn stage(
        &self,
        _context: &FenceContext,
        _spec: &TaskSpec,
        _cancel: &CancellationToken,
    ) -> Result<(), BackendError> {
        Err(BackendError::InvalidSpec(
            "Apptainer stages during submit".to_string(),
        ))
    }

    async fn unsuspend(
        &self,
        _context: &FenceContext,
        _cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        Err(BackendError::InvalidSpec(
            "Apptainer starts during submit".to_string(),
        ))
    }

    async fn status(&self, context: &FenceContext) -> Result<AttemptStatus, BackendError> {
        self.attempt_status(context)
    }

    async fn cancel(&self, context: &FenceContext) -> Result<CancelEvidence, BackendError> {
        let mut guard = self.state.control(context)?;
        let status = match self.existing_status(context)? {
            Some(status) if matches!(status.phase, AttemptPhase::SystemError { .. }) => {
                guard.mark_cancel()?;
                return Ok(CancelEvidence::Stopped(AttemptStatus {
                    phase: AttemptPhase::Cancelled,
                    ..status
                }));
            }
            Some(status) if status.is_terminal() => return Ok(CancelEvidence::Stopped(status)),
            Some(status) => status,
            None => return Ok(CancelEvidence::AlreadyGone),
        };
        guard.mark_cancel()?;
        let directory = self.state.attempt_dir(context);
        let payload = read_optional::<PayloadRecord>(&directory.join("payload.json"))?;
        let cgroup = self.cgroup_path(context);
        let grace = self.config.stop_grace;
        tokio::task::spawn_blocking(move || runtime::terminate(&cgroup, payload.as_ref(), grace))
            .await
            .map_err(|error| {
                BackendError::Api(format!("Apptainer terminate task failed: {error}"))
            })??;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Some(status) = self.existing_status(context)?
                && status.is_terminal()
            {
                return Ok(CancelEvidence::Stopped(status));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if matches!(
            status.phase,
            AttemptPhase::Running | AttemptPhase::Submitted
        ) {
            Ok(CancelEvidence::Requested)
        } else {
            Ok(CancelEvidence::Stopped(status))
        }
    }

    async fn fetch_logs(
        &self,
        context: &FenceContext,
        limits: &LogLimits,
    ) -> Result<LogTails, BackendError> {
        attempt_logs(&self.state, context, limits).await
    }

    async fn fetch_output(
        &self,
        context: &FenceContext,
        path: &str,
    ) -> Result<TaskOutput, BackendError> {
        let status = self.attempt_status(context)?;
        if !status.is_terminal() {
            return Err(BackendError::InvalidSpec(
                "attempt is not terminal".to_string(),
            ));
        }
        let directory = self.state.attempt_dir(context);
        let attempt: AttemptRecord = read_json(&directory.join("attempt.json"))?;
        if !declared_outputs(&attempt)?.is_match(path) {
            return Err(BackendError::InvalidSpec(
                "output path was not declared".to_string(),
            ));
        }
        let normalized = normalize_container_path(path).map_err(BackendError::InvalidSpec)?;
        let root = directory
            .join("workspace/root")
            .canonicalize()
            .map_err(io_error)?;
        let candidate = host_path(&root, &normalized)
            .canonicalize()
            .map_err(|error| output_error(error, path))?;
        if !candidate.starts_with(&root) || !candidate.is_file() {
            return Err(BackendError::InvalidSpec(
                "output is not a regular workspace file".to_string(),
            ));
        }
        let file = tokio::fs::File::open(&candidate)
            .await
            .map_err(|error| output_error(error, path))?;
        let size = file.metadata().await.map_err(io_error)?.len();
        let (tx, rx) = mpsc::channel(4);
        tokio::spawn(stream_file(file, tx));
        Ok(TaskOutput {
            size,
            chunks: Box::pin(ChannelStream(rx)),
        })
    }

    async fn list_outputs(
        &self,
        context: &FenceContext,
        pattern: &str,
    ) -> Result<Vec<String>, BackendError> {
        let status = self.attempt_status(context)?;
        if !status.is_terminal() {
            return Err(BackendError::InvalidSpec(
                "attempt is not terminal".to_string(),
            ));
        }
        let directory = self.state.attempt_dir(context);
        let attempt: AttemptRecord = read_json(&directory.join("attempt.json"))?;
        if !attempt.output_paths.iter().any(|output| output == pattern) {
            return Err(BackendError::InvalidSpec(
                "output path was not declared".to_string(),
            ));
        }
        let glob = OutputMatcher::new([pattern]).map_err(BackendError::InvalidSpec)?;
        let prefix = literal_prefix(pattern).map_err(BackendError::InvalidSpec)?;
        let root = directory
            .join("workspace/root")
            .canonicalize()
            .map_err(io_error)?;
        list_workspace(&root, &host_path(&root, &prefix), &glob)
    }

    /// Apptainer binds the working directory from the host, so the node reaches
    /// the helper's socket directly instead of running a second process.
    async fn open_session(&self, context: &FenceContext) -> Result<SessionChannel, BackendError> {
        let directory = self.state.attempt_dir(context);
        let launch: LaunchRecord = read_json(&directory.join("launch.json"))?;
        let workdir = launch.workdir.ok_or_else(|| {
            BackendError::InvalidSpec("a session needs a working directory".to_string())
        })?;
        let root = directory.join("workspace/root");
        let socket = host_path(&root, Path::new(&workdir)).join(SESSION_SOCKET_PATH);
        let unreachable = |error: std::io::Error| {
            BackendError::Conflict(format!("session socket is not reachable: {error}"))
        };
        let (_folder, short) = runtime::short_socket(&socket).map_err(unreachable)?;
        let stream = UnixStream::connect(short).await.map_err(unreachable)?;
        let (output, input) = stream.into_split();
        Ok(SessionChannel {
            input: Box::pin(input),
            output: Box::pin(output),
        })
    }

    async fn reconcile(&self, context: &FenceContext) -> ReconcileEvidence {
        let control = match self.state.read(context) {
            Ok(control) => control,
            Err(error) => return ReconcileEvidence::Unavailable(error),
        };
        if let Err(error) = validate_control(control.clone(), context) {
            return ReconcileEvidence::Unavailable(error);
        }
        if let Some(reference) = control.and_then(|record| record.tombstone_ref) {
            return ReconcileEvidence::Tombstoned(TombstoneEvidence {
                backend_ref: reference,
                attempt_epoch: context.attempt_epoch,
            });
        }
        let payload = match read_optional::<PayloadRecord>(
            &self.state.attempt_dir(context).join("payload.json"),
        ) {
            Ok(payload) => payload,
            Err(error) => return ReconcileEvidence::Unavailable(error),
        };
        if let Some(payload) = payload {
            let live = match runtime::process_live(&payload.process) {
                Ok(live) => live,
                Err(error) => return ReconcileEvidence::Unavailable(error),
            };
            if !live {
                match runtime::cgroup_empty(&payload.cgroup) {
                    Ok(false) => {
                        return ReconcileEvidence::Unadoptable(ArtifactEvidence {
                            artifact_kind: "apptainer-cgroup".to_string(),
                            backend_ref: Some(payload.cgroup.display().to_string()),
                            observed_epoch: Some(context.attempt_epoch),
                            observed_generation: Some(context.controller_generation),
                            exact_identity: true,
                            multiple: false,
                            foreign: false,
                        });
                    }
                    Ok(true) => {}
                    Err(error) => return ReconcileEvidence::Unavailable(error),
                }
            }
        }
        match self.attempt_status(context) {
            Ok(status) => {
                let resume = if matches!(status.phase, AttemptPhase::Submitted) {
                    ResumePoint::Submit
                } else {
                    ResumePoint::Observe
                };
                ReconcileEvidence::Adoptable(AdoptableEvidence { status, resume })
            }
            Err(BackendError::NotFound(_)) => {
                let cgroup = self.cgroup_path(context);
                match runtime::cgroup_empty(&cgroup) {
                    Ok(true) => ReconcileEvidence::Absent,
                    Ok(false) => ReconcileEvidence::Unadoptable(ArtifactEvidence {
                        artifact_kind: "apptainer-cgroup".to_string(),
                        backend_ref: Some(cgroup.display().to_string()),
                        observed_epoch: None,
                        observed_generation: None,
                        exact_identity: false,
                        multiple: false,
                        foreign: true,
                    }),
                    Err(error) => ReconcileEvidence::Unavailable(error),
                }
            }
            Err(error) => ReconcileEvidence::Unavailable(error),
        }
    }

    async fn tombstone(
        &self,
        context: &FenceContext,
        _spec: &TombstoneSpec,
    ) -> Result<TombstoneEvidence, BackendError> {
        let mut guard = self.state.control(context)?;
        if let Some(tombstone) = guard.tombstone() {
            return Ok(tombstone);
        }
        if !runtime::cgroup_empty(&self.cgroup_path(context))? {
            return Err(BackendError::Conflict(
                "cannot tombstone a live Apptainer cgroup".to_string(),
            ));
        }
        let directory = self.state.attempt_dir(context);
        if let Some(payload) = read_optional::<PayloadRecord>(&directory.join("payload.json"))?
            && runtime::process_live(&payload.process)?
        {
            return Err(BackendError::Conflict(
                "cannot tombstone a live Apptainer payload".to_string(),
            ));
        }
        let reference = self
            .state
            .control_dir(context)
            .join("tombstone.json")
            .display()
            .to_string();
        write_json(
            &PathBuf::from(&reference),
            &BTreeMap::from([
                ("attempt_epoch", context.attempt_epoch.to_string()),
                ("external_name", context.attempt.external_name()),
            ]),
        )?;
        remove_tree(&directory)?;
        remove_cgroup(&self.cgroup_path(context))?;
        guard.store(reference)
    }

    async fn cleanup(&self, context: &FenceContext) -> Result<(), BackendError> {
        let _guard = self.state.control(context)?;
        let status = self.existing_status(context)?;
        if (status.as_ref().is_some_and(AttemptStatus::is_terminal)
            || (status.is_none() && !self.state.attempt_dir(context).exists()))
            && runtime::cgroup_empty(&self.cgroup_path(context))?
        {
            let directory = self.state.attempt_dir(context);
            remove_staging_temps(&directory)?;
            // Staged inputs and outputs are plaintext; logs and status stay as evidence.
            return remove_tree(&directory.join("workspace"));
        }
        Err(BackendError::Conflict(
            "Apptainer cleanup requires terminal evidence and an empty cgroup".to_string(),
        ))
    }
}

pub fn dispatch(mode: &str) -> i32 {
    let Some(path) = std::env::args_os().nth(2).map(PathBuf::from) else {
        return 64;
    };
    let result = match mode {
        "apptainer-supervisor" => runtime::supervisor(&path),
        "payload-launcher" => runtime::launcher(&path),
        _ => return 64,
    };
    if result.is_ok() { 0 } else { 1 }
}

/// Read live rather than cached so the manifest identity can never disagree
/// with the identity `validate_spec` checks at launch.
fn process_identity() -> UserSpec {
    UserSpec {
        uid: rustix::process::geteuid().as_raw(),
        gid: rustix::process::getegid().as_raw(),
    }
}

fn is_root(user: UserSpec) -> bool {
    user.uid == 0 || user.gid == 0
}

/// Apptainer performs no user switch, so a `run_as` other than the process
/// identity would make the manifest lie about who the task ran as.
fn check_identity(run_as: UserSpec, process: UserSpec) -> Result<(), BackendError> {
    if is_root(run_as) {
        return Err(BackendError::InvalidSpec(
            "Apptainer tasks must not run as root".to_string(),
        ));
    }
    if run_as != process {
        return Err(BackendError::InvalidSpec(
            "Apptainer run_as must match the Aruna process user".to_string(),
        ));
    }
    Ok(())
}

fn validate_spec(context: &FenceContext, spec: &TaskSpec) -> Result<(), BackendError> {
    if context.attempt != spec.attempt {
        return Err(BackendError::InvalidSpec(
            "fence and task attempt differ".to_string(),
        ));
    }
    if !digest_pinned(&spec.image) {
        return Err(BackendError::InvalidSpec(
            "task image must be digest-pinned".to_string(),
        ));
    }
    let layout = StageLayout::from_spec(spec)?;
    check_binds(&layout, spec)?;
    check_identity(spec.security.run_as, process_identity())?;
    match (spec.staging_mode, spec.security.network) {
        (StagingMode::Files, NetworkAccess::Isolated | NetworkAccess::Open)
        | (StagingMode::DirectS3, NetworkAccess::Open) => {}
        (StagingMode::DirectS3, _) => {
            return Err(BackendError::InvalidSpec(
                "DirectS3 requires open networking for Apptainer".to_string(),
            ));
        }
        (StagingMode::Files, _) => {
            return Err(BackendError::InvalidSpec(
                "Files staging does not support S3-only networking".to_string(),
            ));
        }
        (StagingMode::S3Mount, _) => {
            return Err(BackendError::InvalidSpec(
                "S3 mounts are supported only by Kubernetes".to_string(),
            ));
        }
    }
    if let Some(extension) = spec.resources.backend_extensions.keys().next() {
        return Err(BackendError::InvalidSpec(format!(
            "backend extension `{extension}` is not supported by Apptainer"
        )));
    }
    Ok(())
}

/// Apptainer splits `--bind` at commas and colons, so bound paths must avoid both.
fn check_binds(layout: &StageLayout, spec: &TaskSpec) -> Result<(), BackendError> {
    let session_dir = spec
        .workdir
        .as_deref()
        .filter(|_| spec.session)
        .map(Path::new);
    let paths = layout
        .files
        .iter()
        .map(|file| file.path.as_path())
        .chain(layout.output_parents.iter().map(PathBuf::as_path))
        .chain(session_dir);
    for path in paths {
        check_bind_path(path)?;
    }
    Ok(())
}

fn check_bind_path(path: &Path) -> Result<(), BackendError> {
    let bytes = path.as_os_str().as_encoded_bytes();
    if bytes.contains(&b',') || bytes.contains(&b':') {
        return Err(BackendError::InvalidSpec(format!(
            "Apptainer bind path `{}` must not contain `,` or `:`",
            path.display()
        )));
    }
    Ok(())
}

/// Writes the inputs and output folders below `temp`. The binds name `directory`, the folder that
/// `commit_attempt` renames `temp` to before the job starts.
async fn stage_files(
    temp: &Path,
    directory: &Path,
    plan: StagePlan,
) -> Result<Vec<BindMount>, BackendError> {
    let root = temp.join("workspace/root");
    let bound = directory.join("workspace/root");
    let mut binds = Vec::new();
    for mut entry in plan.entries {
        let host = host_path(&root, &entry.path);
        if let Some(parent) = host.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(io_error)?;
        }
        let mut file = tokio::fs::File::create(&host).await.map_err(io_error)?;
        let mut written = 0u64;
        while let Some(chunk) = entry.stream.next().await {
            let chunk = chunk.map_err(io_error)?;
            written = written.checked_add(chunk.len() as u64).ok_or_else(|| {
                BackendError::InvalidSpec("input byte count overflows".to_string())
            })?;
            if written > entry.size {
                return Err(BackendError::InvalidSpec(format!(
                    "input `{}` exceeds its declared size",
                    entry.path.display()
                )));
            }
            file.write_all(&chunk).await.map_err(io_error)?;
        }
        if written != entry.size {
            return Err(BackendError::InvalidSpec(format!(
                "input `{}` size does not match its declaration",
                entry.path.display()
            )));
        }
        file.sync_all().await.map_err(io_error)?;
        tokio::fs::set_permissions(&host, std::fs::Permissions::from_mode(0o555))
            .await
            .map_err(io_error)?;
        binds.push(BindMount {
            host: host_path(&bound, &entry.path),
            container: entry.path,
            writable: false,
        });
    }
    for output in plan.layout.output_parents {
        let host = host_path(&root, &output);
        tokio::fs::create_dir_all(&host).await.map_err(io_error)?;
        tokio::fs::set_permissions(&host, std::fs::Permissions::from_mode(0o770))
            .await
            .map_err(io_error)?;
        binds.push(BindMount {
            host: host_path(&bound, &output),
            container: output,
            writable: true,
        });
    }
    let root = tokio::fs::File::open(&root).await.map_err(io_error)?;
    root.sync_all().await.map_err(io_error)?;
    Ok(binds)
}

/// Clears stale temps and creates the empty staging tree on the blocking pool. `held`
/// moves into the task, so a cancelled caller never releases it while files change.
async fn stage_attempt<T: Send + 'static>(
    directory: &Path,
    generation: u64,
    held: T,
) -> Result<(T, PathBuf), BackendError> {
    let name = directory
        .file_name()
        .map(|name| name.to_string_lossy())
        .unwrap_or_default();
    let temp = directory.with_file_name(format!("{name}.{generation}.tmp"));
    let (target, staging) = (directory.to_path_buf(), temp.clone());
    let held = tokio::task::spawn_blocking(move || -> Result<T, BackendError> {
        remove_staging_temps(&target)?;
        std::fs::create_dir_all(staging.join("workspace/root")).map_err(io_error)?;
        std::fs::create_dir_all(staging.join("logs")).map_err(io_error)?;
        Ok(held)
    })
    .await
    .map_err(|error| BackendError::Api(format!("attempt staging task failed: {error}")))??;
    Ok((held, temp))
}

/// Writes and syncs the last files into `temp`, syncs `temp`, then removes any prior
/// `directory` and renames `temp` over it before syncing the parent directory. A failure before
/// publish keeps any earlier `directory` untouched; after removal, retry re-stages cleanly.
async fn commit_attempt<T, F>(
    temp: PathBuf,
    directory: PathBuf,
    held: T,
    write: F,
) -> Result<T, BackendError>
where
    T: Send + 'static,
    F: FnOnce(&Path) -> Result<(), BackendError> + Send + 'static,
{
    tokio::task::spawn_blocking(move || -> Result<T, BackendError> {
        write(&temp)?;
        sync_dir(&temp)?;
        remove_tree(&directory)?;
        std::fs::rename(&temp, &directory).map_err(io_error)?;
        sync_dir(
            directory
                .parent()
                .ok_or_else(|| BackendError::Api("attempt path has no parent".to_string()))?,
        )?;
        Ok(held)
    })
    .await
    .map_err(|error| BackendError::Api(format!("attempt commit task failed: {error}")))?
}

fn command_argv(spec: &TaskSpec, metadata: &OciMetadata) -> Result<Vec<String>, BackendError> {
    let mut argv = spec
        .entrypoint
        .clone()
        .unwrap_or_else(|| metadata.entrypoint.clone());
    if spec.command.is_empty() && spec.entrypoint.is_none() {
        argv.extend(metadata.command.clone());
    } else {
        argv.extend(spec.command.clone());
    }
    if argv.is_empty() {
        return Err(BackendError::InvalidSpec(
            "image and task do not define a command".to_string(),
        ));
    }
    Ok(argv)
}

async fn inspect_metadata(
    sif: &Path,
    deadline: Duration,
    cancel: &CancellationToken,
) -> Result<OciMetadata, BackendError> {
    let mut command = TokioCommand::new("apptainer");
    command.args(["inspect", "--json"]).arg(sif);
    let output = bounded_output(command, deadline, cancel).await?;
    if !output.status.success() {
        return Err(BackendError::Api(format!(
            "Apptainer inspect failed with {}",
            output.status
        )));
    }
    parse_metadata(&output.stdout)
}

/// Runs `command` until `deadline` or a cancel, which both kill it: its caller holds the image lock.
async fn bounded_output(
    mut command: TokioCommand,
    deadline: Duration,
    cancel: &CancellationToken,
) -> Result<Output, BackendError> {
    command.kill_on_drop(true);
    tokio::select! {
        _ = cancel.cancelled() => Err(BackendError::Cancelled),
        result = tokio::time::timeout(deadline, command.output()) => result
            .map_err(|_| BackendError::Timeout("Apptainer image inspect timed out".to_string()))?
            .map_err(io_error),
    }
}

fn parse_metadata(bytes: &[u8]) -> Result<OciMetadata, BackendError> {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|error| BackendError::Api(format!("decode Apptainer inspect: {error}")))?;
    Ok(OciMetadata {
        entrypoint: find_strings(&value, "Entrypoint").unwrap_or_default(),
        command: find_strings(&value, "Cmd").unwrap_or_default(),
    })
}

fn find_strings(value: &serde_json::Value, key: &str) -> Option<Vec<String>> {
    match value {
        serde_json::Value::Object(object) => {
            if let Some(serde_json::Value::Array(values)) = object.get(key) {
                let strings = values
                    .iter()
                    .map(|value| value.as_str().map(str::to_string))
                    .collect::<Option<Vec<_>>>()?;
                return Some(strings);
            }
            object.values().find_map(|value| find_strings(value, key))
        }
        serde_json::Value::Array(values) => {
            values.iter().find_map(|value| find_strings(value, key))
        }
        _ => None,
    }
}

async fn resolve_digest(
    image: &str,
    deadline: Duration,
    cancel: &CancellationToken,
) -> Result<String, BackendError> {
    let mut command = TokioCommand::new("apptainer");
    command
        .args(["inspect", "--json"])
        .arg(format!("docker://{image}"))
        .kill_on_drop(true);
    let output = tokio::select! {
        _ = cancel.cancelled() => return Err(BackendError::Cancelled),
        result = tokio::time::timeout(deadline, command.output()) => result
            .map_err(|_| BackendError::Timeout("Apptainer image inspect timed out".to_string()))?
            .map_err(io_error)?,
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if image_missing(&stderr) {
            return Err(BackendError::ImageNotFound(image.to_string()));
        }
        return Err(BackendError::Unavailable(format!(
            "Apptainer image inspect failed with {}: {}",
            output.status,
            stderr.trim()
        )));
    }
    let value: serde_json::Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| BackendError::Api(format!("decode Apptainer inspect: {error}")))?;
    let digest = find_digest(&value).ok_or_else(|| {
        BackendError::Api(format!("image `{image}` did not expose an OCI digest"))
    })?;
    Ok(format!("{}@{digest}", repository_name(image)))
}

/// A pull that can never succeed must be permanent, or the attempt is requeued
/// until the park budget runs out instead of failing with the registry cause.
fn pull_error(stderr: &str, status: ExitStatus) -> BackendError {
    let detail = format!(
        "Apptainer image pull failed with {status}: {}",
        stderr.trim()
    );
    if image_missing(stderr) {
        BackendError::ImageNotFound(detail)
    } else if image_denied(stderr) {
        BackendError::ImageUnauthorized(detail)
    } else {
        BackendError::Unavailable(detail)
    }
}

fn image_denied(stderr: &str) -> bool {
    let stderr = stderr.to_ascii_lowercase();
    ["unauthorized", "denied", "forbidden", "authentication"]
        .iter()
        .any(|message| stderr.contains(message))
}

fn image_missing(stderr: &str) -> bool {
    let stderr = stderr.to_ascii_lowercase();
    ["image not found", "manifest unknown", "name unknown"]
        .iter()
        .any(|message| stderr.contains(message))
}

fn find_digest(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(value)
            if value.len() == 71
                && value.starts_with("sha256:")
                && value[7..].bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            Some(value.clone())
        }
        serde_json::Value::Object(object) => object.values().find_map(find_digest),
        serde_json::Value::Array(values) => values.iter().find_map(find_digest),
        _ => None,
    }
}

fn repository_name(image: &str) -> &str {
    let without_digest = image.split_once('@').map_or(image, |(name, _)| name);
    let slash = without_digest.rfind('/');
    let colon = without_digest.rfind(':');
    if colon.is_some_and(|colon| slash.is_none_or(|slash| colon > slash)) {
        &without_digest[..colon.unwrap_or(without_digest.len())]
    } else {
        without_digest
    }
}

/// The log tails of a fenced attempt, read from its state directory.
async fn attempt_logs(
    state: &StateRoot,
    context: &FenceContext,
    limits: &LogLimits,
) -> Result<LogTails, BackendError> {
    validate_control(state.read(context)?, context)?;
    let logs = state.attempt_dir(context).join("logs");
    let stdout = read_log(&logs.join("stdout"), limits).await?;
    let stderr = read_log(&logs.join("stderr"), limits).await?;
    Ok(LogTails {
        stdout: stdout.0,
        stderr: stderr.0,
        stdout_total: stdout.1,
        stderr_total: stderr.1,
        stdout_truncated: stdout.2,
        stderr_truncated: stderr.2,
    })
}

async fn read_log(path: &Path, limits: &LogLimits) -> Result<(Vec<u8>, u64, bool), BackendError> {
    read_log_tail(path, limits.max_stream_bytes, runtime::LOG_FILE_LIMIT).await
}

/// Reads at most the newest `min(max_bytes, file_limit)` bytes by seeking past any punched prefix.
async fn read_log_tail(
    path: &Path,
    max_bytes: usize,
    file_limit: u64,
) -> Result<(Vec<u8>, u64, bool), BackendError> {
    let mut file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((Vec::new(), 0, false));
        }
        Err(error) => return Err(io_error(error)),
    };
    let length = file.metadata().await.map_err(io_error)?.len();
    let keep = (max_bytes as u64).min(file_limit);
    if keep == 0 {
        return Ok((Vec::new(), length, length > 0));
    }
    let start = length.saturating_sub(keep);
    if start > 0 {
        file.seek(SeekFrom::Start(start)).await.map_err(io_error)?;
    }
    let mut tail = BoundedTail::new(keep as usize);
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).await.map_err(io_error)?;
        if count == 0 {
            break;
        }
        tail.push(&buffer[..count]);
    }
    let total = start.saturating_add(tail.total());
    let truncated = start > 0 || tail.truncated();
    Ok((tail.into_bytes(), total, truncated))
}

async fn stream_file(mut file: tokio::fs::File, tx: mpsc::Sender<Result<Bytes, BackendError>>) {
    let result = async {
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            let count = file.read(&mut buffer).await.map_err(io_error)?;
            if count == 0 {
                return Ok(());
            }
            if tx
                .send(Ok(Bytes::copy_from_slice(&buffer[..count])))
                .await
                .is_err()
            {
                return Ok(());
            }
        }
    }
    .await;
    if let Err(error) = result {
        let _ = tx.send(Err(error)).await;
    }
}

fn validate_control(
    record: Option<ControlRecord>,
    context: &FenceContext,
) -> Result<(), BackendError> {
    let record = record.ok_or_else(|| BackendError::NotFound("control record".to_string()))?;
    if record.attempt_epoch != context.attempt_epoch {
        return Err(BackendError::Conflict("attempt epoch mismatch".to_string()));
    }
    if context.controller_generation < record.highest_generation {
        return Err(BackendError::Fenced);
    }
    Ok(())
}

fn to_status(directory: &Path, record: StatusRecord) -> AttemptStatus {
    AttemptStatus {
        phase: record.phase,
        backend_ref: directory.display().to_string(),
        started_at_ms: record.started_at_ms,
        finished_at_ms: Some(record.finished_at_ms),
        detail: None,
    }
}

fn submitted_status(directory: &Path) -> AttemptStatus {
    AttemptStatus {
        phase: AttemptPhase::Submitted,
        backend_ref: directory.display().to_string(),
        started_at_ms: None,
        finished_at_ms: None,
        detail: None,
    }
}

fn running_status(directory: &Path, started_at_ms: Option<u64>) -> AttemptStatus {
    AttemptStatus {
        phase: AttemptPhase::Running,
        backend_ref: directory.display().to_string(),
        started_at_ms,
        finished_at_ms: None,
        detail: None,
    }
}

fn lost_status(directory: &Path) -> AttemptStatus {
    AttemptStatus {
        phase: AttemptPhase::SystemError {
            reason: "lost evidence after recorded launch".to_string(),
        },
        backend_ref: directory.display().to_string(),
        started_at_ms: None,
        finished_at_ms: Some(unix_timestamp_millis()),
        detail: None,
    }
}

/// The supervisor writes `status.json` only after reaping the payload, so a live
/// supervisor means the terminal record is still pending rather than lost.
fn settle_status(directory: &Path, pending: AttemptStatus) -> Result<AttemptStatus, BackendError> {
    let supervisor = read_optional::<ProcessRecord>(&directory.join("supervisor.json"))?;
    if supervisor
        .map(|record| runtime::process_live(&record))
        .transpose()?
        .unwrap_or(false)
    {
        return Ok(pending);
    }
    // Re-read: the supervisor may have written the record and exited since.
    if let Some(status) = read_optional::<StatusRecord>(&directory.join("status.json"))? {
        return Ok(to_status(directory, status));
    }
    Ok(lost_status(directory))
}

fn host_path(root: &Path, path: &Path) -> PathBuf {
    root.join(path.strip_prefix("/").unwrap_or(path))
}

fn validate_env_key(key: &str) -> Result<(), BackendError> {
    if key.is_empty()
        || !key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(BackendError::InvalidSpec(format!(
            "invalid environment key `{key}`"
        )));
    }
    Ok(())
}

/// Kills a supervisor process and waits for its exit on the blocking pool.
async fn reap(mut child: std::process::Child) {
    let _ = child.kill();
    let _ = tokio::task::spawn_blocking(move || child.wait()).await;
}

/// Staging temps are generation-keyed, so a handoff strands foreign generations
/// that only a prefix sweep reclaims.
fn remove_staging_temps(directory: &Path) -> Result<(), BackendError> {
    let (Some(parent), Some(name)) = (directory.parent(), directory.file_name()) else {
        return Ok(());
    };
    let prefix = format!("{}.", name.to_string_lossy());
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io_error(error)),
    };
    for entry in entries {
        let entry = entry.map_err(io_error)?;
        let entry_name = entry.file_name();
        let entry_name = entry_name.to_string_lossy();
        if entry_name.starts_with(&prefix) && entry_name.ends_with(".tmp") {
            remove_tree(&entry.path())?;
        }
    }
    Ok(())
}

/// Removes a folder, also when a job took away the right to read one of the folders in it.
fn remove_tree(path: &Path) -> Result<(), BackendError> {
    let mut removed = std::fs::remove_dir_all(path);
    if (removed.as_ref()).is_err_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied) {
        open_folders(path).map_err(io_error)?;
        removed = std::fs::remove_dir_all(path);
    }
    match removed {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(error)),
    }
}

/// Gives the owner access to `folder` and all folders in it. Links are not followed.
fn open_folders(folder: &Path) -> std::io::Result<()> {
    std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o700))?;
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            open_folders(&entry.path())?;
        }
    }
    Ok(())
}

fn remove_cgroup(path: &Path) -> Result<(), BackendError> {
    match std::fs::remove_dir(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(error)),
    }
}

fn io_error(error: std::io::Error) -> BackendError {
    BackendError::Api(format!("Apptainer backend: {error}"))
}

/// The task has ended, so a missing or unreadable output in its workspace is final.
fn output_error(error: std::io::Error, path: &str) -> BackendError {
    // A link that points to itself never leads to a file either.
    let looped = error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error());
    if looped || error.kind() == std::io::ErrorKind::NotFound {
        BackendError::InvalidSpec(format!("output path `{path}` does not exist"))
    } else if error.kind() == std::io::ErrorKind::PermissionDenied {
        BackendError::InvalidSpec(format!("output path `{path}` is not readable: {error}"))
    } else {
        io_error(error)
    }
}

fn declared_outputs(attempt: &AttemptRecord) -> Result<OutputMatcher, BackendError> {
    OutputMatcher::new(attempt.output_paths.iter().map(String::as_str))
        .map_err(BackendError::InvalidSpec)
}

/// Regular files below `start` whose container path the pattern selects.
/// Symlinks are skipped, so a listing can never leave the workspace root.
fn list_workspace(
    root: &Path,
    start: &Path,
    glob: &OutputMatcher,
) -> Result<Vec<String>, BackendError> {
    let mut matched = Vec::new();
    let mut pending = vec![start.to_path_buf()];
    while let Some(directory) = pending.pop() {
        let entries = match std::fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(folder_error(root, &directory, error)),
        };
        for entry in entries {
            let entry = entry.map_err(|error| folder_error(root, &directory, error))?;
            let file_type = entry
                .file_type()
                .map_err(|error| folder_error(root, &directory, error))?;
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                pending.push(entry.path());
                continue;
            }
            if !file_type.is_file() {
                continue;
            }
            let path = entry.path();
            let relative = path.strip_prefix(root).map_err(|_| {
                BackendError::InvalidSpec("listing escaped the workspace".to_string())
            })?;
            // A lossy name would address a file that does not exist, so skip it.
            let Some(relative) = relative.to_str() else {
                tracing::warn!(
                    path = %relative.display(),
                    "skipping output path that is not UTF-8"
                );
                continue;
            };
            let absolute = format!("/{relative}");
            if glob.is_match(&absolute) {
                if matched.len() >= MAX_OUTPUT_MATCHES {
                    return Err(BackendError::InvalidSpec(
                        "pattern matches too many files".to_string(),
                    ));
                }
                matched.push(absolute);
            }
        }
    }
    matched.sort();
    Ok(matched)
}

fn folder_error(root: &Path, directory: &Path, error: std::io::Error) -> BackendError {
    if error.kind() == std::io::ErrorKind::PermissionDenied {
        let folder = directory
            .strip_prefix(root)
            .map(|relative| format!("/{}", relative.display()))
            .unwrap_or_else(|_| directory.display().to_string());
        BackendError::InvalidSpec(format!("output folder `{folder}` is not readable: {error}"))
    } else {
        io_error(error)
    }
}

#[cfg(test)]
mod tests;
