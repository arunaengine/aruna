//! Runs tasks as Kubernetes Jobs and moves files in and out of their pods.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fmt::Debug;
use std::io;
use std::path::Path;
use std::time::Duration;

use aruna_core::compute::{
    ArtifactEvidence, AttemptPhase, AttemptStatus, BackendError, FenceContext, NOBODY, OOM_KILLED,
    OutputMatcher, StagingMode, TaskSpec, normalize_container_path,
};
use aruna_core::structs::execution::job::family::tail_str;
use futures_util::io::AsyncReadExt;
use json_patch::Patch as JsonPatch;
use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::api::core::v1::{ConfigMap, PersistentVolume, PersistentVolumeClaim, Pod, Secret};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::jiff::Timestamp;
use kube::api::{
    Api, DeleteParams, ListParams, LogParams, Patch, PatchParams, PostParams, Preconditions,
};
use kube::api::{DynamicObject, GroupVersionKind};
use kube::discovery::Scope;
use kube::{Client, ResourceExt};
use serde_json::{Value, json};

use super::config::{KubernetesConfig, MAX_SELECTOR_ENTRIES};
use super::logs::BoundedTail;
use super::staging::StageLayout;
use super::{ExecutorBackend, SessionChannel, digest_pinned};

mod archive;
mod backend;
mod manifest;
mod pods;
mod session;
mod status;
mod sweep;

use manifest::csi::{self, ShareSource};
use manifest::{
    PolicyManifest, StageMarker, data_node_manifest, data_pv_manifest, data_pvc_manifest,
    job_manifest, marker_manifest, marker_name, mount_buckets, mount_pv_manifest,
    mount_pvc_manifest, mount_secret_manifest, mount_secret_name, network_policies,
    policy_manifests, pvc_manifest, secret_manifest, secret_name, session_node_manifest,
    workspace_name,
};
use status::{
    disruption_reason, job_pending, job_status, newest_pod, pod_started, pod_stuck_reason,
    task_started, task_state, termination_detail, time_ms,
};

pub const EPOCH_ANNOTATION: &str = "aruna-engine.org/attempt-epoch";
pub const GENERATION_ANNOTATION: &str = "aruna-engine.org/controller-generation";
pub const STATE_ANNOTATION: &str = "aruna-engine.org/state";
pub const ROLE_LABEL: &str = "aruna-engine.org/role";
/// The node whose workflow coordinator a Job runs.
pub const OWNER_ANNOTATION: &str = "aruna-engine.org/owner-node";
/// Job id prefix of workflow coordinator attempts.
pub const COORDINATOR_PREFIX: &str = "wf-";
const DEFAULT_WORKSPACE_BYTES: u64 = 10 * 1024 * 1024 * 1024;
/// Bounds one helper listing response; the helper enforces the same bound.
const MAX_LISTING_BYTES: u64 = 16 * 1024 * 1024;
/// Bounds the wait for an exec status so a stalled helper cannot hang a capture.
const EXEC_JOIN_TIMEOUT: Duration = Duration::from_secs(120);
/// Attach buffer for the helper standard streams, several times the archive read
/// size. kube-rs otherwise defaults to 1 KiB, which throttles a transfer to a trickle
/// and, on the read side, blocks the frame loop that drives its keepalive ping.
const STREAM_BUF_BYTES: usize = 512 * 1024;
/// Bytes one fetch exec reads, so each exec stays short: a proxy on the API path
/// may cut a long exec stream.
const FETCH_RANGE_BYTES: u64 = 32 * 1024 * 1024;
/// Execs per range before the output fails; each retry resumes at the last byte.
const RANGE_TRIES: u32 = 5;
/// Tries of a Job patch that a stale `resourceVersion` refused.
const CONFLICT_ATTEMPTS: u32 = 5;
/// The finalizer that keeps a Job until its attempt is tombstoned.
const PROTECTION_FINALIZER: &str = "aruna-engine.org/attempt-protection";
/// Bounds the log text one logs record keeps; a ConfigMap holds at most 1 MiB.
const SAVED_LOG_BYTES: usize = 512 * 1024;
/// Bounds the termination evidence kept on a terminal status.
const MAX_TERMINATION_DETAIL: usize = 2048;
/// The key of the logs record that keeps why the task logs could not be read.
const UNREAD_KEY: &str = "unread";

/// The API server a kubeconfig context names, or the in-cluster one without a
/// kubeconfig. Without a context the kubeconfig's current context applies.
pub fn api_server(kubeconfig: Option<&Path>, context: Option<&str>) -> Result<String, String> {
    let Some(path) = kubeconfig else {
        if context.is_some() {
            return Err("a Kubernetes context needs a kubeconfig".to_string());
        }
        let config = kube::Config::incluster().map_err(|error| error.to_string())?;
        return Ok(config.cluster_url.to_string());
    };
    let file = kube::config::Kubeconfig::read_from(path).map_err(|error| error.to_string())?;
    let name = context
        .map(str::to_string)
        .or(file.current_context.clone())
        .ok_or_else(|| "the kubeconfig sets no current context".to_string())?;
    let cluster = file
        .contexts
        .iter()
        .find(|named| named.name == name)
        .and_then(|named| named.context.as_ref())
        .map(|context| context.cluster.clone())
        .ok_or_else(|| format!("the kubeconfig has no context `{name}`"))?;
    file.clusters
        .iter()
        .find(|named| named.name == cluster)
        .and_then(|named| named.cluster.as_ref())
        .and_then(|cluster| cluster.server.clone())
        .ok_or_else(|| format!("the kubeconfig names no server for cluster `{cluster}`"))
}

/// The client settings of one context of a kubeconfig file, else its current context.
async fn client_config(path: &Path, context: Option<&str>) -> Result<kube::Config, BackendError> {
    let invalid =
        |error: kube::config::KubeconfigError| BackendError::InvalidSpec(error.to_string());
    let file = kube::config::Kubeconfig::read_from(path).map_err(invalid)?;
    let options = kube::config::KubeConfigOptions {
        context: context.map(str::to_string),
        ..Default::default()
    };
    kube::Config::from_custom_kubeconfig(file, &options)
        .await
        .map_err(invalid)
}

#[derive(Clone)]
pub struct KubernetesBackend {
    client: Client,
    config: KubernetesConfig,
    policies: Vec<PolicyManifest>,
    /// The API server the client talks to, part of where this backend's attempts live.
    server: String,
}

impl KubernetesBackend {
    pub async fn with_config(config: KubernetesConfig) -> Result<Self, BackendError> {
        let settings = match &config.kubeconfig {
            Some(path) => client_config(path, config.context.as_deref()).await?,
            None if config.context.is_some() => {
                return Err(BackendError::InvalidSpec(
                    "a Kubernetes context needs a kubeconfig".to_string(),
                ));
            }
            None => kube::Config::infer()
                .await
                .map_err(|error| kube_error(kube::Error::InferConfig(error)))?,
        };
        let server = settings.cluster_url.to_string();
        let client = Client::try_from(settings).map_err(kube_error)?;
        let mut backend = Self::from_client(client, config)?;
        backend.server = server;
        Ok(backend)
    }

    /// A backend on `client`, whose API server address it cannot name.
    pub fn from_client(client: Client, config: KubernetesConfig) -> Result<Self, BackendError> {
        validate_config(&config)?;
        let policies = policy_manifests(&config)?;
        Ok(Self {
            client,
            config,
            policies,
            server: String::new(),
        })
    }

    pub fn config(&self) -> &KubernetesConfig {
        &self.config
    }

    fn jobs(&self) -> Api<Job> {
        Api::namespaced(self.client.clone(), &self.config.namespace)
    }

    fn pods(&self) -> Api<Pod> {
        Api::namespaced(self.client.clone(), &self.config.namespace)
    }

    fn pvcs(&self) -> Api<PersistentVolumeClaim> {
        Api::namespaced(self.client.clone(), &self.config.namespace)
    }

    fn pvs(&self) -> Api<PersistentVolume> {
        Api::all(self.client.clone())
    }

    fn markers(&self) -> Api<ConfigMap> {
        Api::namespaced(self.client.clone(), &self.config.namespace)
    }

    fn secrets(&self) -> Api<Secret> {
        Api::namespaced(self.client.clone(), &self.config.namespace)
    }

    async fn get_job(&self, context: &FenceContext) -> Result<Job, BackendError> {
        let job = self
            .jobs()
            .get(&context.attempt.external_name())
            .await
            .map_err(kube_error)?;
        validate_job(&job, context)?;
        Ok(job)
    }

    async fn ensure_job(
        &self,
        context: &FenceContext,
        spec: &TaskSpec,
        layout: &StageLayout,
    ) -> Result<Job, BackendError> {
        let manifest = job_manifest(context, spec, &self.config, layout)?;
        match self.jobs().create(&PostParams::default(), &manifest).await {
            Ok(job) => Ok(job),
            Err(error) if api_code(&error) == Some(409) => self.get_job(context).await,
            Err(error) => Err(kube_error(error)),
        }
    }

    async fn ensure_pvc(&self, context: &FenceContext, bytes: u64) -> Result<(), BackendError> {
        let pvc = pvc_manifest(context, &self.config, bytes)?;
        match self.pvcs().create(&PostParams::default(), &pvc).await {
            Ok(_) => Ok(()),
            Err(error) if api_code(&error) == Some(409) => {
                let existing = self
                    .pvcs()
                    .get(&workspace_name(&context.attempt.external_name()))
                    .await
                    .map_err(kube_error)?;
                let spec = existing.spec.ok_or_else(|| {
                    BackendError::Conflict("workspace PVC has no spec".to_string())
                })?;
                if spec.access_modes.as_deref() != Some(&["ReadWriteOncePod".to_string()])
                    || spec.storage_class_name.as_deref() != Some(&self.config.storage_class)
                {
                    return Err(BackendError::Conflict(
                        "workspace PVC does not satisfy the RWOP contract".to_string(),
                    ));
                }
                Ok(())
            }
            Err(error) => Err(kube_error(error)),
        }
    }

    async fn ensure_secret(
        &self,
        context: &FenceContext,
        spec: &TaskSpec,
    ) -> Result<(), BackendError> {
        let secret = secret_manifest(context, &self.config, spec)?;
        self.create_secret(context, secret).await
    }

    async fn create_secret(
        &self,
        context: &FenceContext,
        secret: Secret,
    ) -> Result<(), BackendError> {
        match self.secrets().create(&PostParams::default(), &secret).await {
            Ok(_) => Ok(()),
            Err(error) if api_code(&error) == Some(409) => {
                let existing = self
                    .secrets()
                    .get(&secret.name_any())
                    .await
                    .map_err(kube_error)?;
                let epoch = existing
                    .metadata
                    .annotations
                    .as_ref()
                    .and_then(|annotations| annotations.get(EPOCH_ANNOTATION))
                    .and_then(|epoch| epoch.parse::<u64>().ok());
                if epoch == Some(context.attempt_epoch) {
                    Ok(())
                } else {
                    Err(BackendError::Conflict(
                        "DirectS3 credential Secret belongs to another epoch".to_string(),
                    ))
                }
            }
            Err(error) => Err(kube_error(error)),
        }
    }

    async fn ensure_mounts(
        &self,
        context: &FenceContext,
        layout: &StageLayout,
    ) -> Result<(), BackendError> {
        for (index, bucket) in mount_buckets(layout).iter().enumerate() {
            let pv = mount_pv_manifest(context, &self.config, index, bucket)?;
            let pvc = mount_pvc_manifest(context, &self.config, index)?;
            self.ensure_volume(context, pv, pvc).await?;
        }
        Ok(())
    }

    /// One KubeDAL DataNode per mounted bucket; a node left by this same attempt is reused.
    async fn ensure_data_nodes(
        &self,
        context: &FenceContext,
        layout: &StageLayout,
    ) -> Result<(), BackendError> {
        for (index, bucket) in mount_buckets(layout).iter().enumerate() {
            let value = data_node_manifest(context, &self.config, index, bucket)?;
            self.ensure_data_node(context, value, bucket).await?;
        }
        Ok(())
    }

    async fn ensure_data_node(
        &self,
        context: &FenceContext,
        value: Value,
        bucket: &str,
    ) -> Result<(), BackendError> {
        let node: DynamicObject = serde_json::from_value(value)
            .map_err(|error| BackendError::InvalidSpec(error.to_string()))?;
        let name = node.name_any();
        match self
            .data_nodes()
            .create(&PostParams::default(), &node)
            .await
        {
            Ok(_) => Ok(()),
            Err(error) if api_code(&error) == Some(409) => {
                let existing = self.data_nodes().get(&name).await.map_err(kube_error)?;
                let epoch = existing
                    .metadata
                    .annotations
                    .as_ref()
                    .and_then(|annotations| annotations.get(EPOCH_ANNOTATION))
                    .and_then(|epoch| epoch.parse::<u64>().ok());
                let same = epoch == Some(context.attempt_epoch)
                    && existing.data["spec"]["config"]["bucket"].as_str() == Some(bucket);
                match same {
                    true => Ok(()),
                    false => Err(BackendError::Conflict(format!(
                        "DataNode `{name}` belongs to another attempt"
                    ))),
                }
            }
            Err(error) => Err(kube_error(error)),
        }
    }

    fn data_nodes(&self) -> Api<DynamicObject> {
        let gvk = GroupVersionKind::gvk("kubedal.arunaengine.org", "v1alpha1", "DataNode");
        let resource = kube::api::ApiResource::from_gvk_with_plural(&gvk, "datanodes");
        Api::namespaced_with(self.client.clone(), &self.config.namespace, &resource)
    }

    async fn ensure_data(
        &self,
        context: &FenceContext,
        spec: &TaskSpec,
    ) -> Result<(), BackendError> {
        let Some((workspace, mount)) = spec.workspace.as_ref().zip(spec.session_mount.as_ref())
        else {
            return Ok(());
        };
        let bucket = &workspace.bucket_name;
        if let Some(source) = csi::session_source(&self.config, spec, bucket, mount)? {
            let name = csi::share_data_name(&context.attempt.external_name());
            return self
                .ensure_share(context, spec, &name, &source, false)
                .await;
        }
        if self.config.kubedal.is_some() {
            let secret = mount_secret_manifest(context, &self.config, spec)?;
            self.create_secret(context, secret).await?;
            let value = session_node_manifest(context, &self.config, bucket)?;
            return self.ensure_data_node(context, value, bucket).await;
        }
        let pv = data_pv_manifest(context, &self.config, bucket, &mount.prefix)?;
        let pvc = data_pvc_manifest(context, &self.config)?;
        self.ensure_volume(context, pv, pvc).await
    }

    /// One attempt's share volume, and its SMB login when the share is SMB.
    async fn ensure_share(
        &self,
        context: &FenceContext,
        spec: &TaskSpec,
        name: &str,
        source: &ShareSource,
        read_only: bool,
    ) -> Result<(), BackendError> {
        if matches!(source, ShareSource::Smb { .. }) {
            let secret = csi::share_secret_manifest(context, &self.config, spec)?;
            self.create_secret(context, secret).await?;
        }
        let pv = csi::share_pv_manifest(context, &self.config, name, source, read_only)?;
        let pvc = csi::share_pvc_manifest(context, &self.config, name)?;
        self.ensure_volume(context, pv, pvc).await
    }

    /// Creates the volume and its claim. One left by this attempt is kept when its CSI
    /// driver, handle and attributes match the wanted volume.
    async fn ensure_volume(
        &self,
        context: &FenceContext,
        pv: PersistentVolume,
        pvc: PersistentVolumeClaim,
    ) -> Result<(), BackendError> {
        let wanted = pv.spec.as_ref().and_then(|spec| spec.csi.as_ref());
        let name = pv.name_any();
        match self.pvs().create(&PostParams::default(), &pv).await {
            Ok(_) => {}
            Err(error) if api_code(&error) == Some(409) => {
                let existing = self.pvs().get(&name).await.map_err(kube_error)?;
                let valid = existing
                    .metadata
                    .annotations
                    .as_ref()
                    .and_then(|annotations| annotations.get(EPOCH_ANNOTATION))
                    .and_then(|epoch| epoch.parse::<u64>().ok())
                    == Some(context.attempt_epoch)
                    && existing
                        .spec
                        .as_ref()
                        .and_then(|spec| spec.csi.as_ref())
                        .zip(wanted)
                        .is_some_and(|(csi, wanted)| {
                            csi.driver == wanted.driver
                                && csi.volume_handle == wanted.volume_handle
                                && csi.volume_attributes == wanted.volume_attributes
                        });
                if !valid {
                    return Err(BackendError::Conflict(format!(
                        "S3 PersistentVolume `{name}` belongs to another attempt"
                    )));
                }
            }
            Err(error) => return Err(kube_error(error)),
        }
        match self.pvcs().create(&PostParams::default(), &pvc).await {
            Ok(_) => {}
            Err(error) if api_code(&error) == Some(409) => {
                let existing = self.pvcs().get(&name).await.map_err(kube_error)?;
                let valid = existing
                    .metadata
                    .annotations
                    .as_ref()
                    .and_then(|annotations| annotations.get(EPOCH_ANNOTATION))
                    .and_then(|epoch| epoch.parse::<u64>().ok())
                    == Some(context.attempt_epoch)
                    && existing
                        .spec
                        .as_ref()
                        .and_then(|spec| spec.volume_name.as_deref())
                        == Some(name.as_str());
                if !valid {
                    return Err(BackendError::Conflict(format!(
                        "S3 PersistentVolumeClaim `{name}` belongs to another attempt"
                    )));
                }
            }
            Err(error) => return Err(kube_error(error)),
        }
        Ok(())
    }

    async fn remove_mounts(&self, context: &FenceContext) -> Result<(), BackendError> {
        let selector = format!("{},{}=s3-mount", attempt_selector(context), ROLE_LABEL);
        for pvc in self
            .pvcs()
            .list(&ListParams::default().labels(&selector))
            .await
            .map_err(kube_error)?
        {
            delete_named(self.pvcs(), &pvc.name_any()).await?;
        }
        for pv in self
            .pvs()
            .list(&ListParams::default().labels(&selector))
            .await
            .map_err(kube_error)?
        {
            delete_named(self.pvs(), &pv.name_any()).await?;
        }
        if self.config.kubedal.is_some() {
            let params = ListParams::default().labels(&selector);
            for node in self.data_nodes().list(&params).await.map_err(kube_error)? {
                match self
                    .data_nodes()
                    .delete(&node.name_any(), &DeleteParams::default())
                    .await
                {
                    Ok(_) => {}
                    Err(error) if api_code(&error) == Some(404) => {}
                    Err(error) => return Err(kube_error(error)),
                }
            }
        }
        Ok(())
    }

    /// Creates or patches both network policies. Running pods keep the policy
    /// they were started with, so a node applies them at startup too.
    pub async fn apply_network(&self) -> Result<(), BackendError> {
        let policies: Api<NetworkPolicy> =
            Api::namespaced(self.client.clone(), &self.config.namespace);
        let params = PatchParams::apply("aruna-compute");
        for policy in network_policies(&self.config)? {
            policies
                .patch(&policy.name_any(), &params, &Patch::Apply(&policy))
                .await
                .map_err(kube_error)?;
        }
        self.apply_manifests().await
    }

    /// Applies the operator's own manifests in the compute namespace. The
    /// operator listed them deliberately, so an unknown kind is an error.
    async fn apply_manifests(&self) -> Result<(), BackendError> {
        let params = PatchParams::apply("aruna-compute").force();
        for manifest in &self.policies {
            let source = manifest.source.display();
            let gvk = manifest
                .object
                .types
                .as_ref()
                .and_then(|types| GroupVersionKind::try_from(types).ok())
                .ok_or_else(|| {
                    BackendError::InvalidSpec(format!("policy manifest `{source}` has no kind"))
                })?;
            let (resource, capabilities) = kube::discovery::pinned_kind(&self.client, &gvk)
                .await
                .map_err(|error| {
                BackendError::Api(format!(
                    "policy manifest `{source}` kind {} is not served: {error}",
                    gvk.kind
                ))
            })?;
            if capabilities.scope != Scope::Namespaced {
                return Err(BackendError::InvalidSpec(format!(
                    "policy manifest `{source}` kind {} is not namespaced",
                    gvk.kind
                )));
            }
            let objects: Api<DynamicObject> =
                Api::namespaced_with(self.client.clone(), &self.config.namespace, &resource);
            objects
                .patch(
                    &manifest.object.name_any(),
                    &params,
                    &Patch::Apply(&manifest.object),
                )
                .await
                .map_err(kube_error)?;
        }
        Ok(())
    }

    async fn remove_marker(&self, context: &FenceContext) -> Result<(), BackendError> {
        let name = marker_name(&context.attempt.external_name());
        match self.markers().get_opt(&name).await.map_err(kube_error)? {
            Some(marker) => {
                let uid = marker
                    .metadata
                    .uid
                    .ok_or_else(|| BackendError::Api("stage marker has no UID".to_string()))?;
                let params = DeleteParams {
                    preconditions: Some(Preconditions {
                        uid: Some(uid),
                        resource_version: None,
                    }),
                    ..DeleteParams::default()
                };
                self.markers()
                    .delete(&name, &params)
                    .await
                    .map_err(kube_error)?;
                Ok(())
            }
            None => Ok(()),
        }
    }

    async fn write_marker(
        &self,
        context: &FenceContext,
        marker: &StageMarker,
    ) -> Result<(), BackendError> {
        let manifest = marker_manifest(context, &self.config, marker)?;
        self.markers()
            .create(&PostParams::default(), &manifest)
            .await
            .map(|_| ())
            .map_err(kube_error)
    }

    async fn cas_generation(&self, context: &FenceContext, job: Job) -> Result<(), BackendError> {
        let observed = job_generation(&job)?;
        if observed > context.controller_generation {
            return Err(BackendError::Fenced);
        }
        if observed == context.controller_generation {
            return Ok(());
        }
        let patch = cas_patch(
            &job,
            vec![(
                format!(
                    "/metadata/annotations/{}",
                    escape_pointer(GENERATION_ANNOTATION)
                ),
                json!(context.controller_generation.to_string()),
            )],
        )?;
        self.jobs()
            .patch(
                &context.attempt.external_name(),
                &PatchParams::default(),
                &Patch::Json::<()>(patch),
            )
            .await
            .map(|_| ())
            .map_err(kube_error)
    }

    /// Sets the state annotation and, where Kubernetes accepts it, the suspend flag. A conflict
    /// re-reads the Job and tries again, as another writer or the Job controller moved it.
    async fn patch_state(
        &self,
        context: &FenceContext,
        state: &str,
        suspend: bool,
    ) -> Result<Job, BackendError> {
        let mut attempt = 1;
        loop {
            let job = self.get_job(context).await?;
            // A finished Job refuses a change of its suspend flag.
            let flip = match suspend {
                true => !job_status(&job).is_terminal() && !job_suspended(&job),
                false => job_suspended(&job),
            };
            if job_state(&job) == Some(state) && !flip {
                return Ok(job);
            }
            let mut changes = vec![(
                format!("/metadata/annotations/{}", escape_pointer(STATE_ANNOTATION)),
                json!(state),
            )];
            if flip {
                changes.push(("/spec/suspend".to_string(), json!(suspend)));
            }
            let patch = cas_patch(&job, changes)?;
            let result = self
                .jobs()
                .patch(
                    &context.attempt.external_name(),
                    &PatchParams::default(),
                    &Patch::Json::<()>(patch),
                )
                .await
                .map_err(kube_error);
            match result {
                Err(BackendError::Conflict(_)) if attempt < CONFLICT_ATTEMPTS => attempt += 1,
                result => return result,
            }
        }
    }

    /// Removes only the attempt protection finalizer, re-reading the Job after a conflict.
    async fn strip_finalizer(&self, context: &FenceContext, job: &Job) -> Result<(), BackendError> {
        let mut job = job.clone();
        let mut attempt = 1;
        loop {
            let finalizers = job.metadata.finalizers.clone().unwrap_or_default();
            if !finalizers.iter().any(|name| name == PROTECTION_FINALIZER) {
                return Ok(());
            }
            let kept: Vec<String> = (finalizers.into_iter())
                .filter(|name| name != PROTECTION_FINALIZER)
                .collect();
            let patch = cas_patch(
                &job,
                vec![("/metadata/finalizers".to_string(), json!(kept))],
            )?;
            let result = self
                .jobs()
                .patch(
                    &context.attempt.external_name(),
                    &PatchParams::default(),
                    &Patch::Json::<()>(patch),
                )
                .await
                .map_err(kube_error);
            match result {
                Ok(_) | Err(BackendError::NotFound(_)) => return Ok(()),
                Err(BackendError::Conflict(_)) if attempt < CONFLICT_ATTEMPTS => attempt += 1,
                Err(error) => return Err(error),
            }
            job = match self.get_job(context).await {
                Ok(job) => job,
                Err(BackendError::NotFound(_)) => return Ok(()),
                Err(error) => return Err(error),
            };
        }
    }

    async fn observed_status(
        &self,
        context: &FenceContext,
        job: &Job,
    ) -> Result<AttemptStatus, BackendError> {
        let mut status = job_status(job);
        if status.is_terminal() {
            let failed = matches!(status.phase, AttemptPhase::SystemError { .. });
            let completed = matches!(status.phase, AttemptPhase::Exited { .. });
            let deadline = matches!(status.phase, AttemptPhase::Failed { .. });
            let pods = self.task_pods(context).await?;
            // The exit code and a disruption come from the same Pod, the one the Job ran last.
            let newest = newest_pod(&pods);
            let terminated = newest.and_then(|pod| task_state(pod)?.terminated.as_ref());
            // A completed Job stays a success, also when only a failed Pod is still listed.
            let terminated = terminated.filter(|ended| !completed || ended.exit_code == 0);
            if let Some(terminated) = terminated {
                if !deadline {
                    // An OOM kill never counts as a success, also when the container exited 0.
                    status.phase = if terminated.reason.as_deref() == Some("OOMKilled")
                        && terminated.exit_code == 0
                    {
                        AttemptPhase::Failed {
                            reason: OOM_KILLED.to_string(),
                        }
                    } else {
                        AttemptPhase::Exited {
                            code: terminated.exit_code,
                        }
                    };
                }
                status.detail = termination_detail(terminated);
                // A failed Job carries no completionTime, so the container is the
                // only terminal timing evidence.
                status.started_at_ms = status
                    .started_at_ms
                    .or_else(|| time_ms(terminated.started_at.as_ref()));
                status.finished_at_ms = status
                    .finished_at_ms
                    .or_else(|| time_ms(terminated.finished_at.as_ref()));
            }
            // A Pod the platform ended dies with a kill signal that says nothing about the task.
            if failed && let Some(reason) = newest.and_then(disruption_reason) {
                status.phase = AttemptPhase::SystemError { reason };
            }
            return Ok(status);
        }
        let pending = job_pending(job);
        if !pending && status.started_at_ms.is_some() {
            return Ok(status);
        }
        // Costs one extra Pod list per poll until a start time is observed: the
        // Job reports startTime only once its controller has processed the Job.
        let pods = self.task_pods(context).await?;
        if pending {
            let now = Timestamp::now();
            if let Some(reason) = pods
                .iter()
                .find_map(|pod| pod_stuck_reason(pod, self.config.pull_deadline, now))
            {
                tracing::warn!(
                    attempt = %context.attempt.external_name(),
                    %reason,
                    "failing attempt whose container cannot start"
                );
                status.phase = AttemptPhase::SystemError { reason };
                return Ok(status);
            }
        }
        status.started_at_ms = status
            .started_at_ms
            .or_else(|| pods.iter().find_map(pod_started));
        Ok(status)
    }

    /// The last `cap` bytes of the task log. It is read to its end, because `limitBytes`
    /// keeps the start of a log.
    async fn log_tail(&self, pod: &Pod, cap: usize) -> Result<BoundedTail, BackendError> {
        let params = LogParams {
            container: Some("task".to_string()),
            ..LogParams::default()
        };
        let pods = self.pods();
        let mut log = (pods.log_stream(&pod.name_any(), &params).await).map_err(kube_error)?;
        let mut tail = BoundedTail::new(cap);
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            let count = log.read(&mut buffer).await.map_err(io_error)?;
            if count == 0 {
                return Ok(tail);
            }
            tail.push(&buffer[..count]);
        }
    }

    async fn save_logs(&self, context: &FenceContext) -> Result<(), BackendError> {
        let name = logs_name(&context.attempt.external_name());
        if self
            .markers()
            .get_opt(&name)
            .await
            .map_err(kube_error)?
            .is_some()
        {
            return Ok(());
        }
        let pods = self.task_pods(context).await?;
        let Some(pod) = newest_pod(&pods).filter(|pod| task_started(pod)) else {
            return Ok(());
        };
        // The pods go after this save, so a failed read is kept for the later log fetch.
        let data = match self.log_tail(pod, SAVED_LOG_BYTES).await {
            Ok(tail) => {
                // Text that replaces invalid bytes is longer than they were, so it is cut again.
                let bytes = tail.into_bytes();
                let text = String::from_utf8_lossy(&bytes);
                json!({"stdout": tail_str(&text, SAVED_LOG_BYTES)})
            }
            Err(error) => json!({UNREAD_KEY: error.to_string()}),
        };
        let marker: ConfigMap = serde_json::from_value(json!({
            "apiVersion":"v1","kind":"ConfigMap",
            "metadata":{"name":name,"namespace":self.config.namespace},
            "data":data
        }))
        .map_err(|error| BackendError::Api(format!("build log record: {error}")))?;
        self.markers()
            .create(&PostParams::default(), &marker)
            .await
            .map(|_| ())
            .or_else(|error| {
                if api_code(&error) == Some(409) {
                    Ok(())
                } else {
                    Err(error)
                }
            })
            .map_err(kube_error)
    }
}

impl KubernetesBackend {
    /// Everything an attempt owns besides its Job.
    async fn remove_accessories(&self, context: &FenceContext) -> Result<(), BackendError> {
        self.remove_helpers(context).await?;
        self.delete_tasks(context).await?;
        self.remove_mounts(context).await?;
        delete_named(
            self.pvcs(),
            &workspace_name(&context.attempt.external_name()),
        )
        .await?;
        delete_named(
            self.secrets(),
            &secret_name(&context.attempt.external_name()),
        )
        .await?;
        delete_named(
            self.secrets(),
            &mount_secret_name(&context.attempt.external_name()),
        )
        .await?;
        delete_named(self.markers(), &logs_name(&context.attempt.external_name())).await?;
        delete_named(
            self.markers(),
            &marker_name(&context.attempt.external_name()),
        )
        .await
    }
}

impl KubernetesBackend {
    async fn orphan_evidence(
        &self,
        context: &FenceContext,
    ) -> Result<Option<ArtifactEvidence>, BackendError> {
        let pods = self
            .pods()
            .list(&ListParams::default().labels(&attempt_selector(context)))
            .await
            .map_err(kube_error)?;
        let pvc = self
            .pvcs()
            .get_opt(&workspace_name(&context.attempt.external_name()))
            .await
            .map_err(kube_error)?;
        let marker = self
            .markers()
            .get_opt(&marker_name(&context.attempt.external_name()))
            .await
            .map_err(kube_error)?;
        let mount_selector = format!("{},{}=s3-mount", attempt_selector(context), ROLE_LABEL);
        let mounts = self
            .pvs()
            .list(&ListParams::default().labels(&mount_selector))
            .await
            .map_err(kube_error)?;
        // A DataNode left alone is still this attempt's, so cleanup must not skip it.
        let data_nodes = match self.config.kubedal.is_some() {
            true => {
                let params = ListParams::default().labels(&mount_selector);
                self.data_nodes()
                    .list(&params)
                    .await
                    .map_err(kube_error)?
                    .items
                    .len()
            }
            false => 0,
        };
        if pods.items.is_empty()
            && pvc.is_none()
            && marker.is_none()
            && mounts.items.is_empty()
            && data_nodes == 0
        {
            return Ok(None);
        }
        let reference = pods
            .items
            .first()
            .and_then(|pod| pod.metadata.uid.clone())
            .or_else(|| pvc.and_then(|pvc| pvc.metadata.uid))
            .or_else(|| marker.and_then(|marker| marker.metadata.uid))
            .or_else(|| {
                mounts
                    .items
                    .first()
                    .and_then(|mount| mount.metadata.uid.clone())
            });
        Ok(Some(ArtifactEvidence {
            artifact_kind: "kubernetes-accessory".to_string(),
            backend_ref: reference,
            observed_epoch: Some(context.attempt_epoch),
            observed_generation: None,
            exact_identity: true,
            multiple: pods.items.len() + mounts.items.len() > 1,
            foreign: false,
        }))
    }
}

fn validate_config(config: &KubernetesConfig) -> Result<(), BackendError> {
    if config.namespace.is_empty() || config.storage_class.is_empty() {
        return Err(BackendError::InvalidSpec(
            "Kubernetes namespace and StorageClass are required".to_string(),
        ));
    }
    if !digest_pinned(&config.helper_image) {
        return Err(BackendError::InvalidSpec(
            "Kubernetes helper image must be explicitly configured by digest".to_string(),
        ));
    }
    if config.pull_deadline.is_zero() || config.s3_port == 0 {
        return Err(BackendError::InvalidSpec(
            "Kubernetes deadlines and ports must be nonzero".to_string(),
        ));
    }
    if config.service_account.trim().is_empty() {
        return Err(BackendError::InvalidSpec(
            "Kubernetes workload service account is required".to_string(),
        ));
    }
    let bounded = |entries: &std::collections::BTreeMap<String, String>| {
        entries.len() <= MAX_SELECTOR_ENTRIES && entries.keys().all(|key| !key.trim().is_empty())
    };
    let cache = config
        .kubedal
        .as_ref()
        .and_then(|kubedal| kubedal.cache.as_ref());
    let cache_labels = cache.map(|cache| &cache.worker_labels);
    if !bounded(&config.node_selector)
        || !bounded(&config.execution_labels)
        || !cache_labels.is_none_or(bounded)
    {
        return Err(BackendError::InvalidSpec(format!(
            "Kubernetes selectors and worker labels are at most \
             {MAX_SELECTOR_ENTRIES} named entries"
        )));
    }
    if cache.is_some_and(|cache| cache.scope.trim().is_empty()) {
        return Err(BackendError::InvalidSpec(
            "the KubeDAL cache scope must not be empty".to_string(),
        ));
    }
    csi::check_config(config)
}

fn validate_spec(
    context: &FenceContext,
    spec: &TaskSpec,
    config: &KubernetesConfig,
) -> Result<(), BackendError> {
    if context.attempt != spec.attempt {
        return Err(BackendError::InvalidSpec(
            "fence and task attempt differ".to_string(),
        ));
    }
    validate_name(&context.attempt.external_name())?;
    StageLayout::from_spec(spec)?;
    if spec.security.run_as != NOBODY {
        return Err(BackendError::InvalidSpec(
            "Kubernetes tasks must run as 65534:65534".to_string(),
        ));
    }
    if spec.staging_mode == StagingMode::S3Mount && !config.mounts_inputs() {
        return Err(BackendError::InvalidSpec(
            "S3 mounts are disabled on this backend".to_string(),
        ));
    }
    if spec.reaches_s3()
        && spec.security.network != aruna_core::compute::NetworkAccess::Open
        && config.s3_cidrs.is_empty()
    {
        return Err(BackendError::InvalidSpec(
            "sessions require configured S3 CIDRs for S3-only networking".to_string(),
        ));
    }
    match (spec.staging_mode, spec.security.network) {
        (
            StagingMode::Files,
            aruna_core::compute::NetworkAccess::Isolated | aruna_core::compute::NetworkAccess::Open,
        ) => {}
        (StagingMode::DirectS3, aruna_core::compute::NetworkAccess::S3Only)
            if !config.s3_cidrs.is_empty() => {}
        (StagingMode::DirectS3, _) => {
            return Err(BackendError::InvalidSpec(
                "DirectS3 requires S3Only networking and configured S3 CIDRs".to_string(),
            ));
        }
        (StagingMode::Files, _) => {
            return Err(BackendError::InvalidSpec(
                "Files staging does not support S3-only networking".to_string(),
            ));
        }
        (
            StagingMode::S3Mount,
            aruna_core::compute::NetworkAccess::Isolated | aruna_core::compute::NetworkAccess::Open,
        ) => {}
        (StagingMode::S3Mount, _) => {
            return Err(BackendError::InvalidSpec(
                "S3Mount does not expose S3 networking to the task".to_string(),
            ));
        }
    }
    if spec.staging_mode == StagingMode::S3Mount
        && !spec.s3_mounts.is_empty()
        && !["access_key_id", "secret_access_key"]
            .iter()
            .all(|key| spec.secret_env.contains_key(*key))
    {
        return Err(BackendError::InvalidSpec(
            "S3Mount credentials are incomplete".to_string(),
        ));
    }
    if let Some(extension) = spec.resources.backend_extensions.keys().next() {
        return Err(BackendError::InvalidSpec(format!(
            "backend extension `{extension}` is not supported by Kubernetes"
        )));
    }
    Ok(())
}

fn validate_name(name: &str) -> Result<(), BackendError> {
    if name.len() > 54
        || name.is_empty()
        || name.starts_with('-')
        || name.ends_with('-')
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(BackendError::InvalidSpec(
            "attempt name is not a Kubernetes DNS label with room for helpers".to_string(),
        ));
    }
    Ok(())
}

fn validate_job(job: &Job, context: &FenceContext) -> Result<(), BackendError> {
    validate_epoch(job, context)?;
    let generation = job_generation(job)?;
    if generation > context.controller_generation {
        return Err(BackendError::Fenced);
    }
    if generation < context.controller_generation {
        return Err(BackendError::Conflict(
            "Job generation has not been fenced".to_string(),
        ));
    }
    Ok(())
}

fn validate_epoch(job: &Job, context: &FenceContext) -> Result<(), BackendError> {
    if job_epoch(job)? != context.attempt_epoch {
        return Err(BackendError::Conflict(
            "Job attempt epoch mismatch".to_string(),
        ));
    }
    Ok(())
}

fn validate_marker(
    marker: &ConfigMap,
    job: &Job,
    context: &FenceContext,
) -> Result<StageMarker, BackendError> {
    let value = marker
        .data
        .as_ref()
        .and_then(|data| data.get("marker"))
        .ok_or_else(|| BackendError::Conflict("stage marker data is missing".to_string()))?;
    let marker: StageMarker = serde_json::from_str(value)
        .map_err(|error| BackendError::Conflict(format!("invalid stage marker: {error}")))?;
    let digest = job
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get("aruna-engine.org/layout-digest"))
        .ok_or_else(|| BackendError::Conflict("Job layout digest is missing".to_string()))?;
    if marker.job_uid != job_uid(job)?
        || marker.attempt_epoch != context.attempt_epoch
        || marker.controller_generation != context.controller_generation
        || &marker.layout_digest != digest
    {
        return Err(BackendError::Conflict(
            "stage marker does not match the fenced Job".to_string(),
        ));
    }
    Ok(marker)
}

/// A path is valid when it was declared literally or matches a declared pattern.
fn validate_output(job: &Job, path: &str) -> Result<(), BackendError> {
    normalize_container_path(path).map_err(BackendError::InvalidSpec)?;
    let outputs = job
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get("aruna-engine.org/output-paths"))
        .ok_or_else(|| BackendError::Conflict("Job output declarations are missing".to_string()))?;
    let outputs: Vec<String> = serde_json::from_str(outputs)
        .map_err(|error| BackendError::Conflict(format!("invalid Job outputs: {error}")))?;
    let declared = OutputMatcher::new(outputs.iter().map(String::as_str))
        .map_err(BackendError::InvalidSpec)?;
    // A pattern with braces or brackets does not match itself.
    if !outputs.iter().any(|output| output == path) && !declared.is_match(path) {
        return Err(BackendError::InvalidSpec(
            "output path was not declared".to_string(),
        ));
    }
    Ok(())
}

fn job_epoch(job: &Job) -> Result<u64, BackendError> {
    annotation_u64(job, EPOCH_ANNOTATION)
}

fn job_generation(job: &Job) -> Result<u64, BackendError> {
    annotation_u64(job, GENERATION_ANNOTATION)
}

fn annotation_u64(job: &Job, key: &str) -> Result<u64, BackendError> {
    job.metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(key))
        .ok_or_else(|| BackendError::Conflict(format!("Job annotation `{key}` is missing")))?
        .parse()
        .map_err(|error| BackendError::Conflict(format!("invalid Job annotation `{key}`: {error}")))
}

fn job_uid(job: &Job) -> Result<String, BackendError> {
    job.metadata
        .uid
        .clone()
        .ok_or_else(|| BackendError::Api("Job has no UID".to_string()))
}

fn job_suspended(job: &Job) -> bool {
    (job.spec.as_ref()).is_some_and(|spec| spec.suspend == Some(true))
}

fn job_state(job: &Job) -> Option<&str> {
    job.metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(STATE_ANNOTATION))
        .map(String::as_str)
}

fn job_workspace(job: &Job) -> bool {
    job.metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get("aruna-engine.org/workspace"))
        .is_some_and(|value| value == "true")
}

fn cas_patch(job: &Job, replacements: Vec<(String, Value)>) -> Result<JsonPatch, BackendError> {
    let uid = job_uid(job)?;
    let version = job
        .metadata
        .resource_version
        .clone()
        .ok_or_else(|| BackendError::Api("Job has no resourceVersion".to_string()))?;
    let mut operations = vec![
        json!({"op":"test","path":"/metadata/uid","value":uid}),
        json!({"op":"test","path":"/metadata/resourceVersion","value":version}),
    ];
    operations.extend(
        replacements
            .into_iter()
            .map(|(path, value)| json!({"op":"replace","path":path,"value":value})),
    );
    serde_json::from_value(Value::Array(operations))
        .map_err(|error| BackendError::Api(format!("build Kubernetes CAS patch: {error}")))
}

fn escape_pointer(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}

fn attempt_selector(context: &FenceContext) -> String {
    format!(
        "aruna-engine.org/job-id={},aruna-engine.org/attempt={}",
        context.attempt.job_id, context.attempt.attempt
    )
}

fn logs_name(name: &str) -> String {
    format!("{name}-logs")
}

async fn delete_named<K>(api: Api<K>, name: &str) -> Result<(), BackendError>
where
    K: Clone + Debug + serde::de::DeserializeOwned + kube::Resource<DynamicType = ()> + Send + Sync,
{
    match api.delete(name, &DeleteParams::default()).await {
        Ok(_) => Ok(()),
        Err(error) if api_code(&error) == Some(404) => Ok(()),
        Err(error) => Err(kube_error(error)),
    }
}

fn api_code(error: &kube::Error) -> Option<u16> {
    match error {
        kube::Error::Api(response) => Some(response.code),
        _ => None,
    }
}

fn kube_error(error: kube::Error) -> BackendError {
    match &error {
        kube::Error::Api(response) if response.code == 404 => {
            BackendError::NotFound(response.message.clone())
        }
        kube::Error::Api(response) if response.code == 409 || response.code == 422 => {
            BackendError::Conflict(response.message.clone())
        }
        kube::Error::Api(response) if response.code == 401 || response.code == 403 => {
            BackendError::Unavailable(response.message.clone())
        }
        _ => BackendError::Api(format!("Kubernetes API: {error}")),
    }
}

fn io_error(error: io::Error) -> BackendError {
    BackendError::Api(format!("Kubernetes stream: {error}"))
}

fn remote_error(error: impl std::fmt::Display) -> BackendError {
    BackendError::Api(format!("Kubernetes exec: {error}"))
}

#[cfg(test)]
mod tests;
