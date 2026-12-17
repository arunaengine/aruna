//! Implements the executor backend contract on Kubernetes Jobs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::compute::backend::RuntimeDestination;
use aruna_core::compute::{
    AdoptableEvidence, ArtifactEvidence, AttemptPhase, AttemptStatus, BackendError, CancelEvidence,
    ExecutorKind, FenceContext, GrantedResources, LogLimits, LogTails, NOBODY, OutputMatcher,
    ReconcileEvidence, ResumePoint, StagingMode, TaskOutput, TaskSpec, TombstoneEvidence,
    TombstoneSpec, UserSpec, literal_prefix,
};
use async_trait::async_trait;
use k8s_openapi::api::core::v1::{Namespace, ServiceAccount};
use k8s_openapi::api::storage::v1::{CSIDriver, StorageClass};
use kube::ResourceExt;
use kube::api::{Api, LogParams, Patch, PatchParams};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use super::manifest::{
    self, StageMarker, csi, marker_name, mount_buckets, needs_workspace, session_mount,
};
use super::status::{job_status, task_started};
use super::{
    KubernetesBackend, UNREAD_KEY, cas_patch, delete_named, job_epoch, job_generation, job_state,
    job_uid, job_workspace, kube_error, logs_name, session, validate_epoch, validate_job,
    validate_marker, validate_name, validate_output, validate_spec,
};
use crate::executor::logs::BoundedTail;
use crate::executor::staging::{StageLayout, StagePlan};
use crate::executor::{BackendCaps, ExecutorBackend, SessionChannel};

#[async_trait]
impl ExecutorBackend for KubernetesBackend {
    fn kind(&self) -> ExecutorKind {
        ExecutorKind::Kubernetes
    }

    /// Workers do not run on the controller: the advertised site is the
    /// configured worker placement, and network isolation only counts as proven
    /// when those pods are actually pinned to it.
    fn destination(&self) -> Option<RuntimeDestination> {
        Some(RuntimeDestination::Kubernetes {
            server: self.server.clone(),
            namespace: self.config.namespace.clone(),
        })
    }

    fn capabilities(&self) -> BackendCaps {
        let worker_site = self.config.worker_site();
        BackendCaps {
            file_staging: true,
            direct_s3: !self.config.s3_cidrs.is_empty(),
            s3_mount: self.config.mounts_inputs(),
            network_policy: worker_site.is_some(),
            local_site: false,
            worker_site,
            limits: self.config.envelope,
            session: !self.config.s3_cidrs.is_empty(),
            nfs_share: self.config.nfs_share(),
            ..BackendCaps::default()
        }
    }

    fn granted(&self, spec: &TaskSpec) -> Result<GrantedResources, BackendError> {
        manifest::granted_resources(spec, &self.config)
    }

    /// The pod securityContext switches users at launch, so the identity is pinned.
    fn run_identity(&self) -> UserSpec {
        NOBODY
    }

    async fn health(&self) -> Result<(), BackendError> {
        let namespaces: Api<Namespace> = Api::all(self.client.clone());
        namespaces
            .get(&self.config.namespace)
            .await
            .map_err(kube_error)?;
        let classes: Api<StorageClass> = Api::all(self.client.clone());
        classes
            .get(&self.config.storage_class)
            .await
            .map_err(kube_error)?;
        let drivers: Api<CSIDriver> = Api::all(self.client.clone());
        if let Some(driver) = &self.config.s3_mount_driver {
            drivers.get(driver).await.map_err(kube_error)?;
        }
        if let Some(kubedal) = &self.config.kubedal {
            drivers.get(&kubedal.driver).await.map_err(kube_error)?;
        }
        if let Some(driver) = csi::share_driver(&self.config) {
            drivers.get(driver).await.map_err(kube_error)?;
        }
        let accounts: Api<ServiceAccount> =
            Api::namespaced(self.client.clone(), &self.config.namespace);
        accounts
            .get(&self.config.service_account)
            .await
            .map_err(kube_error)?;
        for (group, resource, subresource, verb) in session::required_access(
            self.config.s3_mount_driver.is_some() || self.config.share_mount.is_some(),
            self.config.kubedal.is_some(),
        ) {
            session::check_access(
                self.client.clone(),
                &self.config.namespace,
                group,
                resource,
                subresource,
                verb,
            )
            .await?;
        }
        Ok(())
    }

    async fn resolve_image(
        &self,
        image: &str,
        _cancel: &CancellationToken,
    ) -> Result<String, BackendError> {
        Ok(image.to_string())
    }

    async fn fence(&self, context: &FenceContext) -> Result<(), BackendError> {
        validate_name(&context.attempt.external_name())?;
        match self.jobs().get_opt(&context.attempt.external_name()).await {
            Ok(Some(job)) => {
                validate_epoch(&job, context)?;
                self.cas_generation(context, job).await
            }
            Ok(None) => Ok(()),
            Err(error) => Err(kube_error(error)),
        }
    }

    async fn submit(
        &self,
        context: &FenceContext,
        spec: &TaskSpec,
        cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        if cancel.is_cancelled() {
            return Err(BackendError::Cancelled);
        }
        validate_spec(context, spec, &self.config)?;
        self.apply_network().await?;
        let layout = StageLayout::from_spec(spec)?;
        let job = self.ensure_job(context, spec, &layout).await?;
        validate_job(&job, context)?;
        if job_state(&job) == Some("tombstone") {
            return Err(BackendError::Conflict("attempt is tombstoned".to_string()));
        }
        let status = job_status(&job);
        if status.is_terminal()
            || job
                .spec
                .as_ref()
                .is_some_and(|spec| spec.suspend == Some(false))
        {
            return Ok(status);
        }
        self.remove_helpers(context).await?;
        self.remove_marker(context).await?;
        if spec.reaches_s3() || !spec.vault_env.is_empty() {
            self.ensure_secret(context, spec).await?;
        }
        if spec.reaches_s3() && session_mount(spec, &self.config).is_some() {
            self.ensure_data(context, spec).await?;
        }
        match spec.staging_mode {
            StagingMode::Files => {}
            StagingMode::DirectS3 => self.ensure_secret(context, spec).await?,
            StagingMode::S3Mount => {
                if !spec.s3_mounts.is_empty() {
                    self.ensure_secret(context, spec).await?;
                    let buckets = mount_buckets(&layout);
                    let share =
                        csi::input_source(&self.config, spec, &spec.attempt.job_id, &buckets)?;
                    match (share, self.config.kubedal.is_some()) {
                        (Some(source), _) => {
                            let name = csi::share_input_name(&context.attempt.external_name());
                            self.ensure_share(context, spec, &name, &source, true)
                                .await?
                        }
                        (None, true) => self.ensure_data_nodes(context, &layout).await?,
                        (None, false) => self.ensure_mounts(context, &layout).await?,
                    }
                }
            }
        }
        if needs_workspace(spec) {
            self.ensure_pvc(context, manifest::workspace_bytes(spec))
                .await?;
            self.stage(context, spec, cancel).await?;
        }
        if cancel.is_cancelled() {
            return Err(BackendError::Cancelled);
        }
        self.unsuspend(context, cancel).await
    }

    async fn stage(
        &self,
        context: &FenceContext,
        spec: &TaskSpec,
        cancel: &CancellationToken,
    ) -> Result<(), BackendError> {
        if !needs_workspace(spec) {
            return Ok(());
        }
        let job = self.get_job(context).await?;
        if job
            .spec
            .as_ref()
            .is_some_and(|spec| spec.suspend == Some(false))
        {
            return Err(BackendError::Conflict(
                "cannot stage an unsuspended Job".to_string(),
            ));
        }
        self.remove_marker(context).await?;
        let plan = StagePlan::from_spec(spec)?;
        let marker = StageMarker {
            job_uid: job_uid(&job)?,
            attempt_epoch: context.attempt_epoch,
            controller_generation: context.controller_generation,
            layout_digest: plan.layout.digest(),
        };
        let pod = self.create_helper(context, "stage", cancel).await?;
        let staged = self.stage_archive(&pod, plan, &marker).await;
        self.delete_pod(&pod).await?;
        staged?;
        self.write_marker(context, &marker).await
    }

    async fn unsuspend(
        &self,
        context: &FenceContext,
        _cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        let job = self.get_job(context).await?;
        if job_state(&job) == Some("tombstone") {
            return Err(BackendError::Conflict("attempt is tombstoned".to_string()));
        }
        if job
            .spec
            .as_ref()
            .is_some_and(|spec| spec.suspend == Some(false))
        {
            return Ok(job_status(&job));
        }
        let staging = job
            .metadata
            .annotations
            .as_ref()
            .and_then(|annotations| annotations.get("aruna-engine.org/staging-mode"))
            .map(String::as_str);
        if matches!(staging, Some("files" | "s3-mount")) && job_workspace(&job) {
            let marker = self
                .markers()
                .get(&marker_name(&context.attempt.external_name()))
                .await
                .map_err(kube_error)?;
            validate_marker(&marker, &job, context)?;
        }
        let lower = self.lower_helpers(context).await?;
        if !lower.is_empty() {
            for pod in lower {
                self.delete_pod(&pod).await?;
            }
            return Err(BackendError::Conflict(
                "lower-generation helper appeared; restaging is required".to_string(),
            ));
        }
        let patch = cas_patch(&job, vec![("/spec/suspend".to_string(), json!(false))])?;
        let job = self
            .jobs()
            .patch(
                &context.attempt.external_name(),
                &PatchParams::default(),
                &Patch::Json::<()>(patch),
            )
            .await
            .map_err(kube_error)?;
        Ok(job_status(&job))
    }

    async fn status(&self, context: &FenceContext) -> Result<AttemptStatus, BackendError> {
        let job = self.get_job(context).await?;
        self.observed_status(context, &job).await
    }

    async fn cancel(&self, context: &FenceContext) -> Result<CancelEvidence, BackendError> {
        let job = match self.get_job(context).await {
            Ok(job) => job,
            Err(BackendError::NotFound(_)) => return Ok(CancelEvidence::AlreadyGone),
            Err(error) => return Err(error),
        };
        let status = job_status(&job);
        if status.is_terminal() {
            return Ok(CancelEvidence::Stopped(status));
        }
        self.remove_helpers(context).await?;
        // Logs from a stuck pod may be unavailable; that must not block cancel.
        if let Err(error) = self.save_logs(context).await {
            tracing::warn!(%error, "log capture failed during cancel");
        }
        for pod in self.task_pods(context).await? {
            self.delete_pod(&pod).await?;
        }
        let job = self.patch_state(context, "cancelled", true).await?;
        Ok(CancelEvidence::Stopped(AttemptStatus {
            phase: AttemptPhase::Cancelled,
            ..job_status(&job)
        }))
    }

    async fn fetch_logs(
        &self,
        context: &FenceContext,
        limits: &LogLimits,
    ) -> Result<LogTails, BackendError> {
        let mut stored = self
            .markers()
            .get_opt(&logs_name(&context.attempt.external_name()))
            .await
            .map_err(kube_error)?
            .and_then(|marker| marker.data)
            .unwrap_or_default();
        // A read that failed before the pods went is reported, never answered as empty logs.
        if let Some(reason) = stored.remove(UNREAD_KEY) {
            let message = format!("task logs were not saved: {reason}");
            return Err(BackendError::Unavailable(message));
        }
        let bytes = if let Some(stored) = stored.remove("stdout") {
            stored.into_bytes()
        } else {
            let pods = self.task_pods(context).await?;
            let Some(pod) = pods.first() else {
                return Ok(LogTails::default());
            };
            // A container that never started rejects log reads, which must not
            // block the terminal handling that reaps the attempt.
            if !task_started(pod) {
                return Ok(LogTails::default());
            }
            self.pods()
                .logs(
                    &pod.name_any(),
                    &LogParams {
                        container: Some("task".to_string()),
                        limit_bytes: i64::try_from(limits.max_stream_bytes).ok(),
                        ..LogParams::default()
                    },
                )
                .await
                .map_err(kube_error)?
                .into_bytes()
        };
        let mut tail = BoundedTail::new(limits.max_stream_bytes);
        tail.push(&bytes);
        Ok(LogTails {
            stdout_total: tail.total(),
            stdout_truncated: tail.truncated(),
            stdout: tail.into_bytes(),
            ..LogTails::default()
        })
    }

    async fn fetch_output(
        &self,
        context: &FenceContext,
        path: &str,
    ) -> Result<TaskOutput, BackendError> {
        let job = self.get_job(context).await?;
        if !job_status(&job).is_terminal() {
            return Err(BackendError::InvalidSpec(
                "attempt is not terminal".to_string(),
            ));
        }
        validate_output(&job, path)?;
        self.save_logs(context).await?;
        self.delete_tasks(context).await?;
        Box::pin(self.fetch_archive(context, path)).await
    }

    async fn list_outputs(
        &self,
        context: &FenceContext,
        pattern: &str,
    ) -> Result<Vec<String>, BackendError> {
        let job = self.get_job(context).await?;
        if !job_status(&job).is_terminal() {
            return Err(BackendError::InvalidSpec(
                "attempt is not terminal".to_string(),
            ));
        }
        validate_output(&job, pattern)?;
        let glob = OutputMatcher::new([pattern]).map_err(BackendError::InvalidSpec)?;
        let prefix = literal_prefix(pattern).map_err(BackendError::InvalidSpec)?;
        // The listing helper needs the workspace claim, which the task pods hold
        // until they are reaped.
        self.save_logs(context).await?;
        self.delete_tasks(context).await?;
        Box::pin(self.list_archive(context, &prefix.to_string_lossy(), &glob)).await
    }

    /// Runs the helper in client mode inside the task container and hands the
    /// exec's standard input and output to the caller.
    async fn open_session(&self, context: &FenceContext) -> Result<SessionChannel, BackendError> {
        session::open(self, context).await
    }

    async fn reconcile(&self, context: &FenceContext) -> ReconcileEvidence {
        match self.jobs().get_opt(&context.attempt.external_name()).await {
            Ok(Some(job)) => {
                if validate_epoch(&job, context).is_err() {
                    return ReconcileEvidence::Unadoptable(ArtifactEvidence {
                        artifact_kind: "kubernetes-job".to_string(),
                        backend_ref: job.metadata.uid.clone(),
                        observed_epoch: job_epoch(&job).ok(),
                        observed_generation: job_generation(&job).ok(),
                        exact_identity: false,
                        multiple: false,
                        foreign: true,
                    });
                }
                if job_state(&job) == Some("tombstone") {
                    return ReconcileEvidence::Tombstoned(TombstoneEvidence {
                        backend_ref: job.metadata.uid.clone().unwrap_or_else(|| job.name_any()),
                        attempt_epoch: context.attempt_epoch,
                    });
                }
                let status = match self.observed_status(context, &job).await {
                    Ok(status) => status,
                    Err(error) => return ReconcileEvidence::Unavailable(error),
                };
                let resume = if job
                    .spec
                    .as_ref()
                    .is_some_and(|spec| spec.suspend == Some(true))
                {
                    if !job_workspace(&job) {
                        ResumePoint::Unsuspend
                    } else {
                        let marker = self
                            .markers()
                            .get_opt(&marker_name(&context.attempt.external_name()))
                            .await;
                        if marker.is_ok_and(|marker| {
                            marker.is_some_and(|marker| {
                                validate_marker(&marker, &job, context).is_ok()
                            })
                        }) {
                            ResumePoint::Unsuspend
                        } else {
                            ResumePoint::Stage
                        }
                    }
                } else {
                    ResumePoint::Observe
                };
                ReconcileEvidence::Adoptable(AdoptableEvidence { status, resume })
            }
            Ok(None) => match self.orphan_evidence(context).await {
                Ok(Some(evidence)) => ReconcileEvidence::Unadoptable(evidence),
                Ok(None) => ReconcileEvidence::Absent,
                Err(error) => ReconcileEvidence::Unavailable(error),
            },
            Err(error) => ReconcileEvidence::Unavailable(kube_error(error)),
        }
    }

    async fn tombstone(
        &self,
        context: &FenceContext,
        _spec: &TombstoneSpec,
    ) -> Result<TombstoneEvidence, BackendError> {
        // A cancel racing submit leaves no Job; the absence itself is terminal.
        let mut job = match self.get_job(context).await {
            Ok(job) => job,
            Err(BackendError::NotFound(_)) => {
                return Ok(TombstoneEvidence {
                    backend_ref: context.attempt.external_name(),
                    attempt_epoch: context.attempt_epoch,
                });
            }
            Err(error) => return Err(error),
        };
        if job_state(&job) != Some("tombstone") {
            job = self.patch_state(context, "tombstone", true).await?;
        }
        self.strip_finalizer(context, &job).await?;
        Ok(TombstoneEvidence {
            backend_ref: job_uid(&job)?,
            attempt_epoch: context.attempt_epoch,
        })
    }

    async fn cleanup(&self, context: &FenceContext) -> Result<(), BackendError> {
        let mut job = match self.get_job(context).await {
            Ok(job) => job,
            // A submit that failed before its Job still leaves what it created first.
            Err(BackendError::NotFound(reason)) => {
                self.remove_accessories(context).await?;
                return Err(BackendError::NotFound(reason));
            }
            Err(error) => return Err(error),
        };
        if job_state(&job) != Some("tombstone") {
            job = self.patch_state(context, "tombstone", true).await?;
        }
        self.strip_finalizer(context, &job).await?;
        self.remove_accessories(context).await?;
        // The Job goes last: deleting it earlier makes a cleanup retry observe
        // NotFound, which discharges the obligation and leaks the PVC and Secret.
        delete_named(self.jobs(), &context.attempt.external_name()).await
    }
}
