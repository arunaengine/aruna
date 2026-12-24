//! Runs tasks as Docker containers through the daemon API and reports their status.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use aruna_core::compute::backend::{DOCKER_DEFAULT_HOST, RuntimeDestination, local_daemon};
use aruna_core::compute::runtimes::{SESSION_CLIENT_MODE, SESSION_HELPER_PATH};
use aruna_core::compute::{
    AdoptableEvidence, ArtifactEvidence, AttemptPhase, AttemptRef, AttemptStatus, BackendError,
    CancelEvidence, ExecutorKind, FenceContext, GrantedResources, LogLimits, LogTails, NOBODY,
    NetworkAccess, OutputMatcher, ReconcileEvidence, ResumePoint, StagingMode, TaskOutput,
    TaskSpec, TombstoneEvidence, TombstoneSpec, UserSpec, literal_prefix,
};
use async_trait::async_trait;
use bollard::container::{StartContainerResult, StopContainerResult};
use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use bollard::models::{
    ContainerCreateBody, ContainerInspectResponse, ContainerStateStatusEnum, HostConfig,
    HostConfigLogConfig, ImageInspect, Mount, MountTmpfsOptions, MountType,
};
use bollard::query_parameters::{
    ContainerArchiveInfoOptionsBuilder, CreateContainerOptionsBuilder, CreateImageOptionsBuilder,
    DownloadFromContainerOptionsBuilder, InspectContainerOptions, InspectImageOptions,
    ListContainersOptionsBuilder, ListImagesOptions, LogsOptionsBuilder,
    RemoveContainerOptionsBuilder, StartContainerOptions, StopContainerOptionsBuilder,
    UploadToContainerOptionsBuilder,
};
use bollard::{Docker, body_try_stream};
use futures_util::StreamExt;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tokio_util::io::{StreamReader, SyncIoBridge};
use tokio_util::sync::CancellationToken;

use super::channel::ChannelStream;
use super::config::{DockerConfig, SESSION_NETWORK};
use super::logs::BoundedTail;
use super::staging::StageLayout;
use super::{
    BackendCaps, ExecutorBackend, SessionChannel, digest_pinned, enforced_limit, host_capabilities,
};
use aruna_clock::unix_timestamp_millis;

mod archive;
mod control;
pub mod session;

use archive::{
    ArchivePlan, BuildError, UPLOAD_LIMIT, build_archive, container_path, count_limited,
    list_archive, output_spec, stream_output,
};
use control::{ControlGuard, ControlRecord, DaemonLock};

/// Label recording the effective walltime ceiling in milliseconds.
const WALLTIME_LABEL: &str = "aruna-engine.org/max-walltime-ms";
const EPOCH_LABEL: &str = "aruna-engine.org/attempt-epoch";
const GENERATION_LABEL: &str = "aruna-engine.org/controller-generation";
/// Docker encodes directory type with Go's `os.ModeDir` bit.
const DIRECTORY_MODE: u32 = 1 << 31;
const NON_REGULAR_MODES: u32 =
    DIRECTORY_MODE | (1 << 27) | (1 << 26) | (1 << 25) | (1 << 24) | (1 << 21) | (1 << 19);
/// A wildcard listing streams the whole prefix archive to read its headers and
/// uploads none of it. This bound only stops an archive that never ends.
const MAX_SCAN_BYTES: u64 = 4 * 1024 * 1024 * 1024 * 1024;

/// Local Docker/OCI executor backend over bollard.
pub struct DockerBackend {
    docker: Docker,
    config: DockerConfig,
    daemon_lock: Arc<DaemonLock>,
    /// The daemon runs on this node; a remote daemon is no local site and hosts no sessions.
    local: bool,
}

impl DockerBackend {
    /// Connect using the environment's default transport (unix socket / npipe / DOCKER_HOST).
    pub fn connect() -> Result<Self, BackendError> {
        Self::with_config(DockerConfig::default())
    }

    pub fn with_config(config: DockerConfig) -> Result<Self, BackendError> {
        let host = config
            .docker_host
            .clone()
            .or_else(|| std::env::var("DOCKER_HOST").ok())
            .unwrap_or_else(|| DOCKER_DEFAULT_HOST.to_string());
        let docker = Docker::connect_with_host(&host).map_err(|e| classify(&e))?;
        let config = DockerConfig {
            docker_host: Some(host),
            ..config
        };
        Self::from_parts(docker, config)
    }

    /// A client without an address in `config` counts as the local daemon.
    pub fn from_parts(docker: Docker, config: DockerConfig) -> Result<Self, BackendError> {
        let daemon_lock = Arc::new(DaemonLock::acquire(&config.state_root)?);
        let local = config.docker_host.as_deref().is_none_or(local_daemon);
        Ok(Self {
            docker,
            config,
            daemon_lock,
            local,
        })
    }

    pub fn config(&self) -> &DockerConfig {
        &self.config
    }

    async fn control_guard(&self, context: &FenceContext) -> Result<ControlGuard, BackendError> {
        let daemon_lock = Arc::clone(&self.daemon_lock);
        let context = context.clone();
        tokio::task::spawn_blocking(move || daemon_lock.control(&context))
            .await
            .map_err(|error| BackendError::Api(format!("Docker control task failed: {error}")))?
    }

    /// The attempt's control record, read on the blocking pool.
    async fn control_record(
        &self,
        context: &FenceContext,
    ) -> Result<Option<ControlRecord>, BackendError> {
        let daemon_lock = Arc::clone(&self.daemon_lock);
        let context = context.clone();
        tokio::task::spawn_blocking(move || daemon_lock.read(&context))
            .await
            .map_err(|error| BackendError::Api(format!("Docker control task failed: {error}")))?
    }

    async fn probe_disk_limit(&self, bytes: u64) -> Result<(), BackendError> {
        let image = self
            .docker
            .list_images(None::<ListImagesOptions>)
            .await
            .map_err(|error| classify(&error))?
            .into_iter()
            .next()
            .ok_or_else(|| {
                BackendError::Unavailable(
                    "Docker disk ceiling probe requires a locally cached image; load one or disable the ceiling"
                        .to_string(),
                )
            })?;
        let body = ContainerCreateBody {
            image: Some(image.id),
            host_config: Some(HostConfig {
                storage_opt: Some(HashMap::from([("size".to_string(), bytes.to_string())])),
                ..Default::default()
            }),
            ..Default::default()
        };
        let created = self
            .docker
            .create_container(Some(CreateContainerOptionsBuilder::new().build()), body)
            .await
            .map_err(|error| {
                BackendError::InvalidSpec(format!(
                    "Docker disk ceilings require overlay2 over XFS with pquota; disable the ceiling or reconfigure Docker: {error}"
                ))
            })?;
        self.docker
            .remove_container(
                &created.id,
                Some(RemoveContainerOptionsBuilder::new().force(true).build()),
            )
            .await
            .map_err(|error| classify(&error))
    }

    /// Raw inspect by attempt name (backend-specific; used for resource assertions).
    pub async fn inspect(
        &self,
        attempt: &AttemptRef,
    ) -> Result<ContainerInspectResponse, BackendError> {
        self.docker
            .inspect_container(&attempt.external_name(), None::<InspectContainerOptions>)
            .await
            .map_err(|e| classify(&e))
    }

    async fn inspect_matching_attempt(
        &self,
        attempt: &AttemptRef,
    ) -> Result<ContainerInspectResponse, BackendError> {
        let inspect = self.inspect(attempt).await?;
        if !labels_match(&inspect, attempt) {
            return Err(BackendError::Conflict(format!(
                "container `{}` exists but is not this attempt",
                attempt.external_name()
            )));
        }
        Ok(inspect)
    }

    async fn status_attempt(&self, attempt: &AttemptRef) -> Result<AttemptStatus, BackendError> {
        attempt.validate().map_err(BackendError::InvalidSpec)?;
        Ok(inspect_to_status(
            self.inspect_matching_attempt(attempt).await?,
        ))
    }

    /// Whether the node shall keep this container, whose program ended with an error. One that
    /// the node stopped itself, such as that of an ended session, is no failure.
    fn keep_container(&self, status: &AttemptStatus) -> bool {
        let ended = matches!(
            status.phase,
            AttemptPhase::Exited {
                code: 0 | 137 | 143
            }
        );
        self.config.keep_failed && status.is_terminal() && !ended
    }

    async fn ensure_image(
        &self,
        image: &str,
        cancel: &CancellationToken,
    ) -> Result<(), BackendError> {
        check_cancel(cancel)?;
        let inspected = tokio::select! {
            _ = cancel.cancelled() => return Err(BackendError::Cancelled),
            result = self.docker.inspect_image(image, None::<InspectImageOptions>) => result,
        };
        check_cancel(cancel)?;
        match inspected {
            Ok(_) => Ok(()),
            Err(e) => match classify(&e) {
                BackendError::NotFound(_) => self.pull_image(image, cancel).await,
                other => Err(other),
            },
        }
    }

    /// A tarpitting registry must not pin the supervision slot forever, so the
    /// pull is bounded even while the stream itself stays open.
    async fn pull_image(
        &self,
        image: &str,
        cancel: &CancellationToken,
    ) -> Result<(), BackendError> {
        tokio::time::timeout(self.config.pull_deadline, self.pull_stream(image, cancel))
            .await
            .map_err(|_| BackendError::Timeout("Docker image pull timed out".to_string()))?
    }

    async fn pull_stream(
        &self,
        image: &str,
        cancel: &CancellationToken,
    ) -> Result<(), BackendError> {
        let (from_image, tag) = split_image_ref(image);
        let mut builder = CreateImageOptionsBuilder::new().from_image(&from_image);
        if let Some(tag) = &tag {
            builder = builder.tag(tag);
        }
        let mut stream = self.docker.create_image(Some(builder.build()), None, None);
        loop {
            check_cancel(cancel)?;
            let item = tokio::select! {
                _ = cancel.cancelled() => return Err(BackendError::Cancelled),
                item = stream.next() => item,
            };
            let Some(item) = item else {
                break;
            };
            match item {
                Ok(info) => {
                    if let Some(err) = info.error_detail.and_then(|detail| detail.message) {
                        return Err(classify_pull_error(&err));
                    }
                }
                Err(e) => return Err(classify_pull(&e)),
            }
        }
        check_cancel(cancel)
    }

    async fn force_remove(&self, attempt: &AttemptRef) -> Result<RemoveOutcome, BackendError> {
        let inspect = match self.inspect(attempt).await {
            Ok(inspect) => inspect,
            Err(BackendError::NotFound(_)) => return Ok(RemoveOutcome::Gone),
            Err(other) => return Err(other),
        };
        if !labels_match(&inspect, attempt) {
            return Ok(RemoveOutcome::Foreign);
        }
        let container_id = inspect.id.as_deref().ok_or_else(|| {
            BackendError::Api("Docker inspect response omitted the container ID".to_string())
        })?;
        let opts = RemoveContainerOptionsBuilder::new()
            .v(true)
            .force(true)
            .build();
        match self.docker.remove_container(container_id, Some(opts)).await {
            Ok(()) => Ok(RemoveOutcome::Removed),
            Err(e) => match classify(&e) {
                BackendError::NotFound(_) => Ok(RemoveOutcome::Gone),
                other => Err(other),
            },
        }
    }

    async fn cancel_submission(
        &self,
        attempt: &AttemptRef,
        cancel: &CancellationToken,
    ) -> Result<(), BackendError> {
        if !cancel.is_cancelled() {
            return Ok(());
        }
        match self.status_attempt(attempt).await {
            Ok(status) if status.is_terminal() => return Ok(()),
            Ok(_) => {}
            Err(BackendError::NotFound(_)) => return Err(BackendError::Cancelled),
            Err(other) => return Err(other),
        }
        match self.force_remove(attempt).await? {
            RemoveOutcome::Removed | RemoveOutcome::Gone => Err(BackendError::Cancelled),
            RemoveOutcome::Foreign => Err(BackendError::Conflict(format!(
                "refusing to remove foreign container `{}`",
                attempt.external_name()
            ))),
        }
    }

    /// Stop a matching attempt by ID, tolerating 304 or removal after inspection.
    async fn stop_attempt(&self, attempt: &AttemptRef) -> Result<bool, BackendError> {
        let inspect = self.inspect_matching_attempt(attempt).await?;
        let container_id = inspect.id.as_deref().ok_or_else(|| {
            BackendError::Api("Docker inspect response omitted the container ID".to_string())
        })?;
        let opts = StopContainerOptionsBuilder::new()
            .t(self.config.stop_grace_secs)
            .build();
        match self.docker.stop_container(container_id, Some(opts)).await {
            Ok(StopContainerResult::Stopped) => Ok(true),
            Ok(StopContainerResult::AlreadyStopped) => Ok(false),
            Err(e) => match classify(&e) {
                BackendError::NotFound(_) | BackendError::Conflict(_) => Ok(false),
                other => Err(other),
            },
        }
    }

    async fn start_by_name(&self, name: &str) -> Result<(), BackendError> {
        match self
            .docker
            .start_container(name, None::<StartContainerOptions>)
            .await
        {
            // 304 Not Modified: already running (submit race). Treat as success.
            Ok(StartContainerResult::Started | StartContainerResult::AlreadyStarted) => Ok(()),
            Err(e) => match classify(&e) {
                BackendError::Conflict(_) => Ok(()),
                other => Err(other),
            },
        }
    }

    /// Stream the staging archive into the container: a blocking task builds the
    /// tar into a bounded channel that feeds the request body chunk by chunk.
    async fn upload_archive(
        &self,
        container: &str,
        plan: &ArchivePlan<'_>,
        directories: &BTreeMap<PathBuf, u32>,
    ) -> Result<(), BackendError> {
        let mut files = Vec::with_capacity(plan.inputs.len());
        for (path, input) in &plan.inputs {
            let stream = input.take_stream().ok_or_else(|| {
                BackendError::Unavailable(format!(
                    "input `{}` stream is already consumed",
                    input.path
                ))
            })?;
            files.push((path.clone(), input.size(), stream));
        }
        let directories = directories.clone();
        let handle = Handle::current();
        let (tx, rx) = mpsc::channel(4);
        let builder = tokio::task::spawn_blocking(move || {
            build_archive(tx, handle, &directories, files, UPLOAD_LIMIT)
        });
        let options = UploadToContainerOptionsBuilder::new()
            .path("/")
            .no_overwrite_dir_non_dir("true")
            .build();
        let uploaded = self
            .docker
            .upload_to_container(container, Some(options), body_try_stream(ChannelStream(rx)))
            .await;
        let built = match builder.await {
            Ok(built) => built,
            Err(join_error) => Err(BuildError::Failed(BackendError::Api(format!(
                "archive build task failed: {join_error}"
            )))),
        };
        // A build failure is authoritative even when the daemon accepted the
        // truncated body; the container is never started on this path.
        match (built, uploaded) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(BuildError::Failed(error)), _) => Err(error),
            (_, Err(error)) => Err(classify_archive(&error)),
            (Err(BuildError::Aborted), Ok(())) => Err(BackendError::Api(
                "archive upload ended before the archive was complete".to_string(),
            )),
        }
    }

    async fn prepare_created(
        &self,
        attempt: &AttemptRef,
        plan: Option<&ArchivePlan<'_>>,
        inspect: ContainerInspectResponse,
        cancel: &CancellationToken,
        guard: &mut ControlGuard,
    ) -> Result<AttemptStatus, BackendError> {
        self.cancel_submission(attempt, cancel).await?;
        let status = inspect_to_status(inspect.clone());
        if !is_fresh_created(&status) {
            return Ok(status);
        }
        let container_id = inspect.id.as_deref().ok_or_else(|| {
            BackendError::Api("Docker inspect response omitted the container ID".to_string())
        })?;
        if let Some(plan) = plan {
            let directories = self.prepare_dirs(container_id, &plan.directories).await;
            self.cancel_submission(attempt, cancel).await?;
            let directories = directories?;
            if !plan.inputs.is_empty() || !directories.is_empty() {
                let uploaded = self.upload_archive(container_id, plan, &directories).await;
                self.cancel_submission(attempt, cancel).await?;
                uploaded?;
            }
            self.verify_layout(container_id, plan).await?;
        }
        self.cancel_submission(attempt, cancel).await?;
        guard.mark_start().await?;
        let started = self.start_by_name(container_id).await;
        self.cancel_submission(attempt, cancel).await?;
        started?;
        let status = self.status_attempt(attempt).await;
        self.cancel_submission(attempt, cancel).await?;
        status
    }

    async fn prepare_dirs(
        &self,
        container: &str,
        directories: &BTreeMap<PathBuf, u32>,
    ) -> Result<BTreeMap<PathBuf, u32>, BackendError> {
        let mut missing = BTreeMap::new();
        for (path, mode) in directories {
            let absolute = format!("/{}", path.display());
            let options = ContainerArchiveInfoOptionsBuilder::new()
                .path(&absolute)
                .build();
            match self
                .docker
                .get_container_archive_info(container, Some(options))
                .await
            {
                Ok(stat) if stat.file_mode & DIRECTORY_MODE != 0 => {
                    if *mode & 0o002 != 0 && stat.file_mode & 0o002 == 0 {
                        missing.insert(path.clone(), *mode);
                    }
                }
                Ok(_) => {
                    return Err(BackendError::InvalidSpec(format!(
                        "container parent path `{absolute}` is not a directory"
                    )));
                }
                Err(error) => match classify_archive(&error) {
                    BackendError::NotFound(_) => {
                        missing.insert(path.clone(), *mode);
                    }
                    other => return Err(other),
                },
            }
        }
        Ok(missing)
    }

    async fn verify_layout(
        &self,
        container: &str,
        plan: &ArchivePlan<'_>,
    ) -> Result<(), BackendError> {
        for (path, mode) in &plan.directories {
            let absolute = format!("/{}", path.display());
            let options = ContainerArchiveInfoOptionsBuilder::new()
                .path(&absolute)
                .build();
            let stat = self
                .docker
                .get_container_archive_info(container, Some(options))
                .await
                .map_err(|error| classify_archive(&error))?;
            if stat.file_mode & DIRECTORY_MODE == 0
                || (*mode & 0o002 != 0 && stat.file_mode & 0o002 == 0)
            {
                return Err(BackendError::InvalidSpec(format!(
                    "container output parent `{absolute}` is not writable"
                )));
            }
        }
        for path in &plan.outputs {
            let absolute = format!("/{}", path.display());
            let options = ContainerArchiveInfoOptionsBuilder::new()
                .path(&absolute)
                .build();
            match self
                .docker
                .get_container_archive_info(container, Some(options))
                .await
            {
                Ok(stat)
                    if stat.file_mode & NON_REGULAR_MODES == 0
                        && stat.link_target.is_empty()
                        && stat.file_mode & 0o002 != 0 => {}
                Ok(_) => {
                    return Err(BackendError::InvalidSpec(format!(
                        "existing output `{absolute}` is not a writable regular file"
                    )));
                }
                Err(error) => match classify_archive(&error) {
                    BackendError::NotFound(_) => {}
                    other => return Err(other),
                },
            }
        }
        Ok(())
    }
}

#[async_trait]
impl ExecutorBackend for DockerBackend {
    fn kind(&self) -> ExecutorKind {
        ExecutorKind::Docker
    }

    fn destination(&self) -> Option<RuntimeDestination> {
        Some(RuntimeDestination::Docker {
            host: (self.config.docker_host.clone()).unwrap_or_else(|| DOCKER_DEFAULT_HOST.into()),
            state_root: self.config.state_root.display().to_string(),
        })
    }

    fn capabilities(&self) -> BackendCaps {
        // A remote daemon runs elsewhere, so it holds no session and no local site.
        BackendCaps {
            local_site: self.local,
            session: self.local,
            ..host_capabilities(self.config.envelope)
        }
    }

    fn granted(&self, spec: &TaskSpec) -> Result<GrantedResources, BackendError> {
        validate_spec(&self.config, spec)?;
        Ok(granted_resources(&self.config, spec))
    }

    /// Docker switches users at launch via `--user`, so the identity is pinned.
    fn run_identity(&self) -> UserSpec {
        NOBODY
    }

    async fn health(&self) -> Result<(), BackendError> {
        self.docker.ping().await.map_err(|e| classify(&e))?;
        let daemon_lock = Arc::clone(&self.daemon_lock);
        tokio::task::spawn_blocking(move || daemon_lock.verify())
            .await
            .map_err(|error| BackendError::Api(format!("Docker health task failed: {error}")))??;
        if let Some(bytes) = self.config.default_disk_bytes {
            self.probe_disk_limit(bytes).await?;
        }
        Ok(())
    }

    async fn resolve_image(
        &self,
        image: &str,
        cancel: &CancellationToken,
    ) -> Result<String, BackendError> {
        self.ensure_image(image, cancel).await?;
        let inspect = self
            .docker
            .inspect_image(image, None::<InspectImageOptions>)
            .await
            .map_err(|error| classify(&error))?;
        validate_image_volumes(&self.config, &inspect)?;
        if digest_pinned(image) {
            return Ok(image.to_string());
        }
        inspect
            .repo_digests
            .and_then(|digests| digests.into_iter().next())
            .filter(|digest| digest_pinned(digest))
            .ok_or_else(|| BackendError::Api(format!("image `{image}` has no repository digest")))
    }

    async fn fence(&self, context: &FenceContext) -> Result<(), BackendError> {
        context
            .attempt
            .validate()
            .map_err(BackendError::InvalidSpec)?;
        self.control_guard(context).await.map(|_| ())
    }

    async fn submit(
        &self,
        context: &FenceContext,
        spec: &TaskSpec,
        cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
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
        validate_spec(&self.config, spec)?;
        let mut guard = self.control_guard(context).await?;
        if guard.tombstone().is_some() {
            return Err(BackendError::Conflict("attempt is tombstoned".to_string()));
        }
        spec.attempt.validate().map_err(BackendError::InvalidSpec)?;
        check_cancel(cancel)?;
        // Never accept a resource request this backend cannot honor.
        if let Some(extension) = spec.resources.backend_extensions.keys().next() {
            return Err(BackendError::InvalidSpec(format!(
                "backend extension `{extension}` is not supported by the docker backend"
            )));
        }
        let plan = (spec.session || !spec.inputs.is_empty() || !spec.output_paths.is_empty())
            .then(|| ArchivePlan::new(spec))
            .transpose()?;
        let name = spec.attempt.external_name();
        // Once a start is durably recorded, an absent container is lost evidence:
        // creating a second one would run the same attempt twice.
        if guard.started() {
            return match self.inspect_matching_attempt(&spec.attempt).await {
                Ok(inspect) => {
                    self.prepare_created(&spec.attempt, plan.as_ref(), inspect, cancel, &mut guard)
                        .await
                }
                Err(BackendError::NotFound(_)) => Ok(lost_status(&name)),
                Err(other) => Err(other),
            };
        }
        self.ensure_image(&spec.image, cancel).await?;
        if spec.reaches_s3() && spec.security.network != NetworkAccess::Open {
            self.ensure_session_network().await?;
        }

        let create_opts = CreateContainerOptionsBuilder::new().name(&name).build();
        let body = build_config(&self.config, context, spec)?;
        let created = self.docker.create_container(Some(create_opts), body).await;
        self.cancel_submission(&spec.attempt, cancel).await?;
        match created {
            Ok(response) => {
                for warning in &response.warnings {
                    tracing::warn!(container = %name, warning = %warning, "Docker create warning");
                }
                let inspect = self.inspect_matching_attempt(&spec.attempt).await;
                self.cancel_submission(&spec.attempt, cancel).await?;
                self.prepare_created(&spec.attempt, plan.as_ref(), inspect?, cancel, &mut guard)
                    .await
            }
            // Name collision: adopt the existing attempt, never start a second run.
            Err(e) => match classify(&e) {
                BackendError::Conflict(_) => {
                    let inspect = self.inspect_matching_attempt(&spec.attempt).await;
                    self.cancel_submission(&spec.attempt, cancel).await?;
                    self.prepare_created(&spec.attempt, plan.as_ref(), inspect?, cancel, &mut guard)
                        .await
                }
                other => {
                    self.cancel_submission(&spec.attempt, cancel).await?;
                    Err(other)
                }
            },
        }
    }

    async fn stage(
        &self,
        _context: &FenceContext,
        _spec: &TaskSpec,
        _cancel: &CancellationToken,
    ) -> Result<(), BackendError> {
        Err(BackendError::InvalidSpec(
            "Docker stages during submit".to_string(),
        ))
    }

    async fn unsuspend(
        &self,
        _context: &FenceContext,
        _cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        Err(BackendError::InvalidSpec(
            "Docker starts during submit".to_string(),
        ))
    }

    async fn status(&self, context: &FenceContext) -> Result<AttemptStatus, BackendError> {
        let control = self.control_record(context).await?;
        validate_control(control.clone(), context)?;
        let inspect = match self.inspect_matching_attempt(&context.attempt).await {
            Ok(inspect) => inspect,
            Err(BackendError::NotFound(_)) if control_started(control.as_ref()) => {
                return Ok(lost_status(&context.attempt.external_name()));
            }
            Err(other) => return Err(other),
        };
        validate_labels(&inspect, context)?;
        Ok(inspect_to_status(inspect))
    }

    async fn wait(
        &self,
        context: &FenceContext,
        cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        context
            .attempt
            .validate()
            .map_err(BackendError::InvalidSpec)?;
        // The daemon's wait endpoint answers instantly for a created-but-never-started
        // container; poll inspect to terminal evidence or the cancel token instead.
        loop {
            let control = self.control_record(context).await?;
            validate_control(control.clone(), context)?;
            let inspect = match self.inspect_matching_attempt(&context.attempt).await {
                Ok(inspect) => inspect,
                Err(BackendError::NotFound(_)) if control_started(control.as_ref()) => {
                    return Ok(lost_status(&context.attempt.external_name()));
                }
                Err(other) => return Err(other),
            };
            validate_labels(&inspect, context)?;
            let status = inspect_to_status(inspect);
            if status.is_terminal() {
                return Ok(status);
            }
            tokio::select! {
                _ = cancel.cancelled() => return self.status(context).await,
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
    }

    async fn cancel(&self, context: &FenceContext) -> Result<CancelEvidence, BackendError> {
        let _guard = self.control_guard(context).await?;
        let attempt = &context.attempt;
        attempt.validate().map_err(BackendError::InvalidSpec)?;
        // A container that had already exited on its own must keep its real exit evidence:
        // reporting Cancelled over it would fabricate a cancellation that never happened.
        let status = match self.status_attempt(attempt).await {
            Ok(status) => status,
            Err(BackendError::NotFound(_)) => return Ok(CancelEvidence::AlreadyGone),
            Err(other) => return Err(other),
        };
        if matches!(status.phase, AttemptPhase::Submitted) {
            return match self.force_remove(attempt).await? {
                RemoveOutcome::Removed | RemoveOutcome::Gone => Ok(CancelEvidence::AlreadyGone),
                RemoveOutcome::Foreign => Err(BackendError::Conflict(format!(
                    "refusing to remove foreign container `{}`",
                    attempt.external_name()
                ))),
            };
        }
        let was_running = matches!(status.phase, AttemptPhase::Running);
        let stop_effective = match self.stop_attempt(attempt).await {
            Ok(stop_effective) => stop_effective,
            Err(error) => {
                return match error {
                    BackendError::NotFound(_) => Ok(CancelEvidence::AlreadyGone),
                    other => Err(other),
                };
            }
        };
        let status = match self.status_attempt(attempt).await {
            Ok(status) => status,
            Err(BackendError::NotFound(_)) => return Ok(CancelEvidence::AlreadyGone),
            Err(other) => return Err(other),
        };
        if status.is_terminal() {
            if was_running && stop_effective {
                Ok(CancelEvidence::Stopped(AttemptStatus {
                    phase: AttemptPhase::Cancelled,
                    ..status
                }))
            } else {
                Ok(CancelEvidence::Stopped(status))
            }
        } else {
            Ok(CancelEvidence::Requested)
        }
    }

    async fn fetch_logs(
        &self,
        context: &FenceContext,
        limits: &LogLimits,
    ) -> Result<LogTails, BackendError> {
        validate_control(self.control_record(context).await?, context)?;
        let attempt = &context.attempt;
        attempt.validate().map_err(BackendError::InvalidSpec)?;
        let inspect = self.inspect_matching_attempt(attempt).await?;
        let container_id = inspect.id.as_deref().ok_or_else(|| {
            BackendError::Api("Docker inspect response omitted the container ID".to_string())
        })?;
        let opts = LogsOptionsBuilder::new()
            .stdout(true)
            .stderr(true)
            .follow(false)
            .build();
        let mut stream = self.docker.logs(container_id, Some(opts));
        let mut stdout = BoundedTail::new(limits.max_stream_bytes);
        let mut stderr = BoundedTail::new(limits.max_stream_bytes);
        while let Some(item) = tokio::time::timeout(self.config.pull_deadline, stream.next())
            .await
            .map_err(|_| BackendError::Timeout("Docker log fetch timed out".to_string()))?
        {
            use bollard::container::LogOutput;
            match item.map_err(|e| classify(&e))? {
                LogOutput::StdOut { message } | LogOutput::Console { message } => {
                    stdout.push(&message);
                }
                LogOutput::StdErr { message } => {
                    stderr.push(&message);
                }
                LogOutput::StdIn { .. } => {}
            }
        }
        Ok(LogTails {
            stdout_total: stdout.total(),
            stderr_total: stderr.total(),
            stdout_truncated: stdout.truncated(),
            stderr_truncated: stderr.truncated(),
            stdout: stdout.into_bytes(),
            stderr: stderr.into_bytes(),
        })
    }

    async fn fetch_output(
        &self,
        context: &FenceContext,
        path: &str,
    ) -> Result<TaskOutput, BackendError> {
        let _guard = self.control_guard(context).await?;
        let attempt = &context.attempt;
        attempt.validate().map_err(BackendError::InvalidSpec)?;
        let output_path = container_path(path)?;
        let expected = output_path
            .file_name()
            .map(PathBuf::from)
            .ok_or_else(|| output_spec("path has no file name"))?;
        let inspect = self.inspect_matching_attempt(attempt).await?;
        let status = inspect_to_status(inspect.clone());
        if !status.is_terminal() {
            return Err(output_spec("attempt is not terminal"));
        }
        let container_id = inspect.id.as_deref().ok_or_else(|| {
            BackendError::Api("Docker inspect response omitted the container ID".to_string())
        })?;
        let options = DownloadFromContainerOptionsBuilder::new()
            .path(path)
            .build();
        let raw = self
            .docker
            .download_from_container(container_id, Some(options))
            .map(|chunk| chunk.map_err(|error| io::Error::other(classify_archive(&error))));
        let counted = Box::pin(count_limited(raw, u64::MAX));
        let reader = SyncIoBridge::new_with_handle(StreamReader::new(counted), Handle::current());
        let (header_tx, header_rx) = oneshot::channel();
        let (tx, rx) = mpsc::channel(4);
        tokio::task::spawn_blocking(move || stream_output(reader, &expected, header_tx, tx));
        match header_rx.await {
            Ok(Ok(size)) => Ok(TaskOutput {
                size,
                chunks: Box::pin(ChannelStream(rx)),
            }),
            Ok(Err(error)) => {
                if matches!(&error, BackendError::NotFound(_)) {
                    return match self.inspect_matching_attempt(attempt).await {
                        Ok(_) => Err(output_spec(format!("path `{path}` does not exist"))),
                        Err(error) => Err(error),
                    };
                }
                Err(error)
            }
            Err(_) => Err(BackendError::Api(
                "output parse stopped before the tar header".to_string(),
            )),
        }
    }

    async fn list_outputs(
        &self,
        context: &FenceContext,
        pattern: &str,
    ) -> Result<Vec<String>, BackendError> {
        let _guard = self.control_guard(context).await?;
        let attempt = &context.attempt;
        attempt.validate().map_err(BackendError::InvalidSpec)?;
        let glob = OutputMatcher::new([pattern]).map_err(BackendError::InvalidSpec)?;
        let prefix = literal_prefix(pattern).map_err(BackendError::InvalidSpec)?;
        // Entries of a directory archive are relative to the requested directory.
        let base = prefix
            .parent()
            .ok_or_else(|| output_spec("pattern has no literal parent"))?
            .to_path_buf();
        let inspect = self.inspect_matching_attempt(attempt).await?;
        if !inspect_to_status(inspect.clone()).is_terminal() {
            return Err(output_spec("attempt is not terminal"));
        }
        let container_id = inspect.id.as_deref().ok_or_else(|| {
            BackendError::Api("Docker inspect response omitted the container ID".to_string())
        })?;
        let options = DownloadFromContainerOptionsBuilder::new()
            .path(&prefix.to_string_lossy())
            .build();
        let raw = self
            .docker
            .download_from_container(container_id, Some(options))
            .map(|chunk| chunk.map_err(|error| io::Error::other(classify_archive(&error))));
        let counted = Box::pin(count_limited(raw, MAX_SCAN_BYTES));
        let reader = SyncIoBridge::new_with_handle(StreamReader::new(counted), Handle::current());
        let listed = tokio::task::spawn_blocking(move || list_archive(reader, &base, &glob))
            .await
            .map_err(|error| BackendError::Api(format!("output listing stopped: {error}")))?;
        match listed {
            // An absent output directory selects nothing rather than failing.
            Err(BackendError::NotFound(_)) => Ok(Vec::new()),
            other => other,
        }
    }

    /// Bridges standard input and output of one exec to the helper socket. The
    /// exec inherits the container's user and is never privileged.
    async fn open_session(&self, context: &FenceContext) -> Result<SessionChannel, BackendError> {
        let attempt = &context.attempt;
        let inspect = self.inspect_matching_attempt(attempt).await?;
        if !is_running(&inspect) {
            return Err(BackendError::Conflict(format!(
                "attempt `{}` is not running",
                attempt.external_name()
            )));
        }
        let user = inspect
            .config
            .as_ref()
            .and_then(|config| config.user.clone())
            .unwrap_or_else(|| format!("{}:{}", NOBODY.uid, NOBODY.gid));
        let created = self
            .docker
            .create_exec(
                &attempt.external_name(),
                CreateExecOptions {
                    attach_stdin: Some(true),
                    attach_stdout: Some(true),
                    attach_stderr: Some(false),
                    tty: Some(false),
                    privileged: Some(false),
                    user: Some(user),
                    cmd: Some(vec![
                        SESSION_HELPER_PATH.to_string(),
                        SESSION_CLIENT_MODE.to_string(),
                    ]),
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| classify(&error))?;
        let started = self
            .docker
            .start_exec(&created.id, Some(StartExecOptions::default()))
            .await
            .map_err(|error| classify(&error))?;
        match started {
            StartExecResults::Attached { output, input } => {
                let bytes = output.map(|frame| match frame {
                    Ok(frame) => Ok(frame.into_bytes()),
                    Err(error) => Err(io::Error::other(error.to_string())),
                });
                Ok(SessionChannel {
                    input,
                    output: Box::pin(StreamReader::new(bytes)),
                })
            }
            StartExecResults::Detached => {
                Err(BackendError::Api("session exec did not attach".to_string()))
            }
        }
    }

    async fn reconcile(&self, context: &FenceContext) -> ReconcileEvidence {
        let control = match self.control_record(context).await {
            Ok(control) => control,
            Err(error) => return ReconcileEvidence::Unavailable(error),
        };
        if let Err(error) = validate_control(control.clone(), context) {
            return ReconcileEvidence::Unavailable(error);
        }
        if let Some(record) = control
            && record.tombstone
        {
            return ReconcileEvidence::Tombstoned(TombstoneEvidence {
                backend_ref: record
                    .tombstone_ref
                    .unwrap_or_else(|| "control.json".to_string()),
                attempt_epoch: record.attempt_epoch,
            });
        }
        let labels = context.attempt.labels();
        let filters = HashMap::from([(
            "label".to_string(),
            labels
                .iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect(),
        )]);
        let options = ListContainersOptionsBuilder::new()
            .all(true)
            .filters(&filters)
            .build();
        let summaries = match self.docker.list_containers(Some(options)).await {
            Ok(summaries) => summaries,
            Err(error) => return ReconcileEvidence::Unavailable(classify(&error)),
        };
        let mut matches = Vec::new();
        let mut foreign = false;
        for summary in summaries {
            let Some(id) = summary.id else {
                continue;
            };
            match self
                .docker
                .inspect_container(&id, None::<InspectContainerOptions>)
                .await
            {
                Ok(inspect) if labels_epoch(&inspect) == Some(context.attempt_epoch) => {
                    matches.push(inspect)
                }
                Ok(_) => foreign = true,
                Err(error) => return ReconcileEvidence::Unavailable(classify(&error)),
            }
        }
        if matches.len() == 1 && !foreign {
            let status = inspect_to_status(matches.remove(0));
            let resume = if matches!(status.phase, AttemptPhase::Submitted) {
                ResumePoint::Submit
            } else {
                ResumePoint::Observe
            };
            return ReconcileEvidence::Adoptable(AdoptableEvidence { status, resume });
        }
        if !matches.is_empty() || foreign {
            return ReconcileEvidence::Unadoptable(ArtifactEvidence {
                artifact_kind: "docker-container".to_string(),
                backend_ref: matches.first().and_then(|inspect| inspect.id.clone()),
                observed_epoch: matches.first().and_then(labels_epoch),
                observed_generation: matches.first().and_then(labels_generation),
                exact_identity: !matches.is_empty(),
                multiple: matches.len() > 1,
                foreign,
            });
        }
        match self.inspect(&context.attempt).await {
            Ok(inspect) => ReconcileEvidence::Unadoptable(ArtifactEvidence {
                artifact_kind: "docker-container".to_string(),
                backend_ref: inspect.id.clone(),
                observed_epoch: labels_epoch(&inspect),
                observed_generation: labels_generation(&inspect),
                exact_identity: false,
                multiple: false,
                foreign: true,
            }),
            Err(BackendError::NotFound(_)) => ReconcileEvidence::Absent,
            Err(error) => ReconcileEvidence::Unavailable(error),
        }
    }

    async fn tombstone(
        &self,
        context: &FenceContext,
        _spec: &TombstoneSpec,
    ) -> Result<TombstoneEvidence, BackendError> {
        let mut guard = self.control_guard(context).await?;
        if let Some(evidence) = guard.tombstone() {
            return Ok(evidence);
        }
        match self.status_attempt(&context.attempt).await {
            Ok(status) if !status.is_terminal() => {
                return Err(BackendError::Conflict(
                    "cannot tombstone a live attempt".to_string(),
                ));
            }
            Ok(status) if self.keep_container(&status) => {}
            Ok(_) => match self.force_remove(&context.attempt).await? {
                RemoveOutcome::Removed | RemoveOutcome::Gone => {}
                RemoveOutcome::Foreign => {
                    return Err(BackendError::Conflict(
                        "cannot tombstone a foreign container".to_string(),
                    ));
                }
            },
            Err(BackendError::NotFound(_)) => {}
            Err(error) => return Err(error),
        }
        let backend_ref = format!(
            "{}/docker/attempts/{}/control.json",
            self.config.state_root.display(),
            context.attempt.external_name()
        );
        guard.store(backend_ref).await
    }

    async fn cleanup(&self, context: &FenceContext) -> Result<(), BackendError> {
        let _guard = self.control_guard(context).await?;
        let attempt = &context.attempt;
        attempt.validate().map_err(BackendError::InvalidSpec)?;
        if self.config.keep_failed {
            match self.status_attempt(attempt).await {
                Ok(status) if self.keep_container(&status) => return Ok(()),
                Ok(_) => {}
                Err(BackendError::NotFound(_)) => return Ok(()),
                Err(error) => return Err(error),
            }
        }
        match self.force_remove(attempt).await? {
            RemoveOutcome::Removed | RemoveOutcome::Gone => Ok(()),
            RemoveOutcome::Foreign => Err(BackendError::Conflict(format!(
                "refusing to remove foreign container `{}`",
                attempt.external_name()
            ))),
        }
    }
}

enum RemoveOutcome {
    Removed,
    Gone,
    Foreign,
}

fn validate_spec(config: &DockerConfig, spec: &TaskSpec) -> Result<(), BackendError> {
    StageLayout::from_spec(spec)?;
    let security = &spec.security;
    if security.run_as.uid == 0 {
        return Err(BackendError::InvalidSpec(
            "Docker tasks must not run as uid 0".to_string(),
        ));
    }
    if !security.drop_all_caps || !security.no_new_privileges || !security.seccomp_default {
        return Err(BackendError::InvalidSpec(
            "Docker security hardening cannot be disabled".to_string(),
        ));
    }
    match (spec.staging_mode, security.network) {
        (StagingMode::Files, NetworkAccess::Isolated | NetworkAccess::Open)
        | (StagingMode::DirectS3, NetworkAccess::Open) => {}
        (StagingMode::DirectS3, NetworkAccess::S3Only) => {
            return Err(BackendError::InvalidSpec(
                "S3-only networking is supported only by Kubernetes".to_string(),
            ));
        }
        _ => {
            return Err(BackendError::InvalidSpec(
                "staging mode and network access are incompatible".to_string(),
            ));
        }
    }
    let pids = security
        .pids_limit
        .map(i64::try_from)
        .transpose()
        .map_err(|_| BackendError::InvalidSpec("PID limit exceeds i64".to_string()))?
        .unwrap_or(config.pids_limit);
    if pids <= 0
        || spec.resources.cpu_cores == Some(0)
        || spec.resources.ram_bytes == Some(0)
        || spec
            .resources
            .ram_bytes
            .is_some_and(|bytes| i64::try_from(bytes).is_err())
        || spec.resources.disk_bytes == Some(0)
        || spec.resources.max_walltime == Some(Duration::ZERO)
    {
        return Err(BackendError::InvalidSpec(
            "resource ceilings must be greater than zero".to_string(),
        ));
    }
    // The container is created with these two ceilings, so an attempt neither
    // the stored spec nor the backend bounds must never start.
    enforced_limit(
        spec.resources.ram_bytes,
        config
            .default_mem_bytes
            .and_then(|bytes| u64::try_from(bytes).ok()),
        "memory",
    )?;
    enforced_limit(
        spec.resources.cpu_cores.map(u64::from),
        config
            .default_nano_cpus
            .and_then(|cpus| u64::try_from(cpus).ok()),
        "cpu",
    )?;
    Ok(())
}

/// The limits a container of `spec` is created with; disk only when the backend sets a default.
fn granted_resources(config: &DockerConfig, spec: &TaskSpec) -> GrantedResources {
    let positive = |value: i64| u64::try_from(value).ok();
    GrantedResources {
        nano_cpus: spec
            .resources
            .cpu_cores
            .map(|cores| u64::from(cores) * 1_000_000_000)
            .or(config.default_nano_cpus.and_then(positive)),
        ram_bytes: spec
            .resources
            .ram_bytes
            .or(config.default_mem_bytes.and_then(positive)),
        disk_bytes: config
            .default_disk_bytes
            .map(|default| spec.resources.disk_bytes.unwrap_or(default)),
        workspace_bytes: None,
        walltime_ms: spec
            .resources
            .max_walltime
            .or(config.default_max_walltime)
            .map(aruna_core::telemetry::duration_ms),
    }
}

fn build_config(
    config: &DockerConfig,
    context: &FenceContext,
    spec: &TaskSpec,
) -> Result<ContainerCreateBody, BackendError> {
    let env: Vec<String> = spec
        .effective_env()
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    let mut labels: HashMap<String, String> = spec.attempt.labels().into_iter().collect();
    labels.insert(EPOCH_LABEL.to_string(), context.attempt_epoch.to_string());
    labels.insert(
        GENERATION_LABEL.to_string(),
        context.controller_generation.to_string(),
    );
    let granted = granted_resources(config, spec);
    if let Some(walltime) = granted.walltime_ms {
        labels.insert(WALLTIME_LABEL.to_string(), walltime.to_string());
    }

    let memory = granted.ram_bytes.map(|bytes| bytes as i64);
    let nano_cpus = granted.nano_cpus.map(|nanos| nanos as i64);
    let storage_opt = granted
        .disk_bytes
        .map(|bytes| HashMap::from([("size".to_string(), bytes.to_string())]));
    // The tmpfs is sized like the Kubernetes scratch volume; mode 1777 lets the run identity write.
    let mounts = writable_workdir(spec)?.map(|path| {
        vec![Mount {
            target: Some(path.display().to_string()),
            typ: Some(MountType::TMPFS),
            tmpfs_options: Some(MountTmpfsOptions {
                size_bytes: spec
                    .resources
                    .disk_bytes
                    .map(|bytes| i64::try_from(bytes).unwrap_or(i64::MAX)),
                mode: Some(0o1777),
                ..Default::default()
            }),
            ..Default::default()
        }]
    });

    let host_config = HostConfig {
        memory,
        memory_swap: memory,
        nano_cpus,
        storage_opt,
        log_config: Some(HostConfigLogConfig {
            typ: Some("json-file".to_string()),
            config: Some(HashMap::from([
                ("max-size".to_string(), "10m".to_string()),
                ("max-file".to_string(), "3".to_string()),
            ])),
        }),
        pids_limit: Some(
            spec.security
                .pids_limit
                .and_then(|limit| i64::try_from(limit).ok())
                .unwrap_or(config.pids_limit),
        ),
        cap_drop: Some(vec!["ALL".to_string()]),
        security_opt: Some(vec!["no-new-privileges".to_string()]),
        network_mode: match spec.security.network {
            // A task reaching its bucket uses the node's S3 plane over the internal bridge and
            // nothing else, so it is isolated from everything external.
            _ if spec.reaches_s3() && spec.security.network != NetworkAccess::Open => {
                Some(SESSION_NETWORK.to_string())
            }
            NetworkAccess::Isolated => Some("none".to_string()),
            NetworkAccess::Open => None,
            // Docker enforces no S3-only egress, so the mode fails closed here
            // as well as in validation instead of opening the network.
            NetworkAccess::S3Only => Some("none".to_string()),
        },
        readonly_rootfs: Some(spec.security.read_only_rootfs),
        mounts,
        auto_remove: Some(false),
        ..Default::default()
    };

    Ok(ContainerCreateBody {
        image: Some(spec.image.clone()),
        entrypoint: spec.entrypoint.clone(),
        cmd: if spec.entrypoint.is_some() || !spec.command.is_empty() {
            Some(spec.command.clone())
        } else {
            None
        },
        env: Some(env),
        working_dir: spec.workdir.clone(),
        user: Some(format!(
            "{}:{}",
            spec.security.run_as.uid, spec.security.run_as.gid
        )),
        labels: Some(labels),
        host_config: Some(host_config),
        ..Default::default()
    })
}

/// The working directory that gets a writable tmpfs: only a session task's below a read-only root,
/// which the workflow coordinator asks for, and never over a file staged below it. Its size is the
/// disk request, but its pages count against the memory limit, which the coordinator shares.
fn writable_workdir(spec: &TaskSpec) -> Result<Option<PathBuf>, BackendError> {
    if !spec.session || !spec.security.read_only_rootfs {
        return Ok(None);
    }
    let layout = StageLayout::from_spec(spec)?;
    let scratch = layout.scratch_path(spec)?;
    Ok(scratch.filter(|path| !layout.files.iter().any(|file| file.path.starts_with(path))))
}

fn validate_image_volumes(
    config: &DockerConfig,
    inspect: &ImageInspect,
) -> Result<(), BackendError> {
    if config.default_disk_bytes.is_some()
        && inspect
            .config
            .as_ref()
            .and_then(|config| config.volumes.as_ref())
            .is_some_and(|volumes| !volumes.is_empty())
    {
        return Err(BackendError::InvalidSpec(
            "image-declared volumes are incompatible with Docker disk limits".to_string(),
        ));
    }
    Ok(())
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), BackendError> {
    if cancel.is_cancelled() {
        Err(BackendError::Cancelled)
    } else {
        Ok(())
    }
}

/// The container carries this attempt's `aruna-engine.org/*` labels; matching by the
/// deterministic name alone would adopt (or remove) a same-named container
/// created by another instance.
fn labels_match(inspect: &ContainerInspectResponse, attempt: &AttemptRef) -> bool {
    let Some(labels) = inspect
        .config
        .as_ref()
        .and_then(|config| config.labels.as_ref())
    else {
        return false;
    };
    attempt
        .labels()
        .iter()
        .all(|(key, value)| labels.get(key) == Some(value))
}

fn labels_epoch(inspect: &ContainerInspectResponse) -> Option<u64> {
    inspect
        .config
        .as_ref()?
        .labels
        .as_ref()?
        .get(EPOCH_LABEL)?
        .parse()
        .ok()
}

fn labels_generation(inspect: &ContainerInspectResponse) -> Option<u64> {
    inspect
        .config
        .as_ref()?
        .labels
        .as_ref()?
        .get(GENERATION_LABEL)?
        .parse()
        .ok()
}

fn validate_labels(
    inspect: &ContainerInspectResponse,
    context: &FenceContext,
) -> Result<(), BackendError> {
    if labels_epoch(inspect) != Some(context.attempt_epoch) {
        return Err(BackendError::Conflict(
            "container attempt epoch mismatch".to_string(),
        ));
    }
    Ok(())
}

/// A session channel needs a container that is up right now.
fn is_running(inspect: &ContainerInspectResponse) -> bool {
    inspect
        .state
        .as_ref()
        .and_then(|state| state.status)
        .is_some_and(|status| status == ContainerStateStatusEnum::RUNNING)
}

fn validate_control(
    record: Option<ControlRecord>,
    context: &FenceContext,
) -> Result<(), BackendError> {
    let Some(record) = record else {
        return Ok(());
    };
    if record.attempt_epoch != context.attempt_epoch {
        return Err(BackendError::Conflict(
            "Docker control epoch mismatch".to_string(),
        ));
    }
    if context.controller_generation < record.highest_generation {
        return Err(BackendError::Fenced);
    }
    Ok(())
}

fn control_started(record: Option<&ControlRecord>) -> bool {
    record.is_some_and(|record| record.started)
}

/// A start was durably recorded but the container is gone, so the attempt may
/// have run: terminal evidence, never a licence to create a second container.
fn lost_status(name: &str) -> AttemptStatus {
    AttemptStatus {
        phase: AttemptPhase::SystemError {
            reason: "lost evidence after recorded start".to_string(),
        },
        backend_ref: name.to_string(),
        started_at_ms: None,
        finished_at_ms: Some(unix_timestamp_millis()),
        detail: None,
    }
}

/// A container created by a partial submit that never started a run: only such a
/// fresh attempt may be started when adopting a name collision.
fn is_fresh_created(status: &AttemptStatus) -> bool {
    matches!(status.phase, AttemptPhase::Submitted)
        && status.started_at_ms.is_none()
        && status.finished_at_ms.is_none()
}

fn inspect_to_status(inspect: ContainerInspectResponse) -> AttemptStatus {
    let backend_ref = inspect.id.clone().unwrap_or_default();
    let state = inspect.state.unwrap_or_default();
    let started_at_ms = state.started_at.as_deref().and_then(parse_rfc3339_ms);
    let finished_at_ms = state.finished_at.as_deref().and_then(parse_rfc3339_ms);
    // An absent exit code is NOT a zero exit code: defaulting it would report a container
    // that died without ever reporting status as a clean success.
    let exit_code = state.exit_code.map(|code| code as i32);
    let detail = match state.oom_killed {
        Some(true) => Some("OOMKilled".to_string()),
        _ => state
            .error
            .as_deref()
            .map(str::trim)
            .filter(|error| !error.is_empty())
            .map(str::to_string),
    };

    let phase = match state.status.unwrap_or(ContainerStateStatusEnum::EMPTY) {
        ContainerStateStatusEnum::RUNNING
        | ContainerStateStatusEnum::PAUSED
        | ContainerStateStatusEnum::RESTARTING
        | ContainerStateStatusEnum::REMOVING
        | ContainerStateStatusEnum::STOPPING => AttemptPhase::Running,
        ContainerStateStatusEnum::CREATED | ContainerStateStatusEnum::EMPTY => {
            AttemptPhase::Submitted
        }
        ContainerStateStatusEnum::EXITED
        | ContainerStateStatusEnum::STOPPED
        | ContainerStateStatusEnum::DEAD
            if state.oom_killed == Some(true) =>
        {
            AttemptPhase::Failed {
                reason: "oom-killed".to_string(),
            }
        }
        // No exit code is no evidence about the payload itself, so the daemon,
        // not the job, is what failed here.
        ContainerStateStatusEnum::EXITED | ContainerStateStatusEnum::STOPPED => match exit_code {
            Some(code) => AttemptPhase::Exited { code },
            None => AttemptPhase::SystemError {
                reason: state
                    .error
                    .unwrap_or_else(|| "container exited without an exit code".to_string()),
            },
        },
        ContainerStateStatusEnum::DEAD => match exit_code {
            Some(code) => AttemptPhase::Exited { code },
            None => AttemptPhase::SystemError {
                reason: state
                    .error
                    .unwrap_or_else(|| "container died without an exit code".to_string()),
            },
        },
    };

    AttemptStatus {
        phase,
        backend_ref,
        started_at_ms,
        finished_at_ms,
        detail,
    }
}

fn classify(err: &bollard::errors::Error) -> BackendError {
    use bollard::errors::Error;
    match err {
        Error::DockerResponseServerError {
            status_code: _,
            message,
        } if message
            .to_ascii_lowercase()
            .contains("storage-opt is supported only for overlay over xfs") =>
        {
            BackendError::InvalidSpec(message.clone())
        }
        Error::DockerResponseServerError {
            status_code,
            message,
        } => match status_code {
            304 | 409 => BackendError::Conflict(message.clone()),
            400 => BackendError::InvalidSpec(message.clone()),
            401 | 403 => BackendError::ImageUnauthorized(message.clone()),
            404 => BackendError::NotFound(message.clone()),
            500..=599 => BackendError::Unavailable(message.clone()),
            other => BackendError::Api(format!("status {other}: {message}")),
        },
        Error::IOError { .. } | Error::DockerStreamError { .. } => {
            BackendError::Unavailable(err.to_string())
        }
        _ => BackendError::Api(err.to_string()),
    }
}

fn classify_archive(err: &bollard::errors::Error) -> BackendError {
    use bollard::errors::Error;
    match err {
        Error::DockerResponseServerError {
            status_code,
            message,
        } => match status_code {
            400 => BackendError::InvalidSpec(message.clone()),
            404 => BackendError::NotFound(message.clone()),
            409 => BackendError::Conflict(message.clone()),
            500..=599 => BackendError::Unavailable(message.clone()),
            401 | 403 => BackendError::InvalidSpec(message.clone()),
            other => BackendError::Api(format!("archive status {other}: {message}")),
        },
        Error::IOError { .. } | Error::DockerStreamError { .. } => {
            BackendError::Unavailable(err.to_string())
        }
        _ => BackendError::Api(format!("Docker archive error: {err}")),
    }
}

/// Pull-scoped HTTP classification. Registries answer a missing or unreadable
/// repository with a 404 ("pull access denied", "repository does not exist"),
/// which must become a permanent Image* error, never a retryable `NotFound`.
fn classify_pull(err: &bollard::errors::Error) -> BackendError {
    use bollard::errors::Error;
    match err {
        Error::DockerResponseServerError {
            status_code,
            message,
        } => match status_code {
            400 => BackendError::InvalidSpec(message.clone()),
            401 | 403 => BackendError::ImageUnauthorized(message.clone()),
            404 => BackendError::ImageNotFound(message.clone()),
            _ => classify_pull_error(message),
        },
        Error::DockerStreamError { error } => classify_pull_error(error),
        _ => classify(err),
    }
}

fn classify_pull_error(message: &str) -> BackendError {
    let lower = message.to_lowercase();
    if lower.contains("not found")
        || lower.contains("manifest unknown")
        || lower.contains("repository does not exist")
        || lower.contains("no such")
    {
        BackendError::ImageNotFound(message.to_string())
    } else if lower.contains("unauthorized")
        || lower.contains("denied")
        || lower.contains("authentication")
        || lower.contains("forbidden")
    {
        BackendError::ImageUnauthorized(message.to_string())
    } else {
        BackendError::Unavailable(message.to_string())
    }
}

/// Split an image reference into (repo, tag-or-digest) for the pull API.
fn split_image_ref(image: &str) -> (String, Option<String>) {
    if let Some((repo, digest)) = image.split_once('@') {
        return (repo.to_string(), Some(digest.to_string()));
    }
    let last_slash = image.rfind('/');
    if let Some(colon) = image.rfind(':')
        && last_slash.is_none_or(|slash| colon > slash)
    {
        return (
            image[..colon].to_string(),
            Some(image[colon + 1..].to_string()),
        );
    }
    (image.to_string(), Some("latest".to_string()))
}

/// Parse a Docker RFC3339 UTC timestamp to epoch milliseconds. Returns `None`
/// for the daemon's zero value and anything unparseable.
fn parse_rfc3339_ms(s: &str) -> Option<u64> {
    chrono::DateTime::parse_from_rfc3339(s)
        .ok()?
        .timestamp_millis()
        .try_into()
        .ok()
}

#[cfg(test)]
mod tests;
