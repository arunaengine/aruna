//! Runs tasks as Kubernetes Jobs and moves files in and out of their pods.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fmt::Debug;
use std::future::Future;
use std::io::{self, Read, Write};
use std::path::Path;
use std::pin::Pin;
use std::time::Duration;

use aruna_core::compute::backend::RuntimeDestination;
use aruna_core::compute::{
    AdoptableEvidence, ArtifactEvidence, AttemptPhase, AttemptStatus, BackendError, CancelEvidence,
    ExecutorKind, FenceContext, GrantedResources, LogLimits, LogTails, MAX_OUTPUT_MATCHES, NOBODY,
    OutputMatcher, ReconcileEvidence, ResumePoint, StagingMode, TaskOutput, TaskSpec,
    TombstoneEvidence, TombstoneSpec, UserSpec, literal_prefix, normalize_container_path,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use json_patch::Patch as JsonPatch;
use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::api::core::v1::{
    ConfigMap, Namespace, PersistentVolume, PersistentVolumeClaim, Pod, Secret, ServiceAccount,
};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::storage::v1::{CSIDriver, StorageClass};
use k8s_openapi::jiff::Timestamp;
use kube::api::{
    Api, AttachParams, DeleteParams, ListParams, LogParams, Patch, PatchParams, PostParams,
    Preconditions,
};
use kube::api::{DynamicObject, GroupVersionKind};
use kube::discovery::Scope;
use kube::runtime::wait::{await_condition, conditions};
use kube::{Client, ResourceExt};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio_util::io::{StreamReader, SyncIoBridge};
use tokio_util::sync::CancellationToken;

use super::channel::ChannelStream;
use super::config::{KubernetesConfig, MAX_SELECTOR_ENTRIES};
use super::logs::BoundedTail;
use super::staging::{StageLayout, StagePlan};
use super::{BackendCaps, ExecutorBackend, SessionChannel, digest_pinned};

mod manifest;
mod session;
mod status;
mod sweep;

use manifest::csi::{self, ShareSource};
use manifest::{
    HELPER_PATH, PolicyManifest, StageMarker, WORKSPACE_PATH, data_node_manifest, data_pv_manifest,
    data_pvc_manifest, helper_name, helper_pod, job_manifest, marker_manifest, marker_name,
    mount_buckets, mount_pv_manifest, mount_pvc_manifest, mount_secret_manifest, mount_secret_name,
    needs_workspace, network_policies, policy_manifests, pvc_manifest, secret_manifest,
    secret_name, session_mount, session_node_manifest, workspace_name,
};
use status::{
    job_pending, job_status, pod_started, pod_stuck_reason, task_started, task_state,
    termination_detail, time_ms,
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
/// Bounds the termination evidence kept on a terminal status.
const MAX_TERMINATION_DETAIL: usize = 2048;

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

    async fn remove_helpers(&self, context: &FenceContext) -> Result<(), BackendError> {
        let selector = attempt_selector(context);
        let pods = self
            .pods()
            .list(&ListParams::default().labels(&selector))
            .await
            .map_err(kube_error)?;
        for pod in pods {
            let role = pod
                .metadata
                .labels
                .as_ref()
                .and_then(|labels| labels.get(ROLE_LABEL))
                .map(String::as_str);
            if matches!(role, Some("stage" | "fetch")) {
                self.delete_pod(&pod).await?;
            }
        }
        Ok(())
    }

    async fn lower_helpers(&self, context: &FenceContext) -> Result<Vec<Pod>, BackendError> {
        let selector = attempt_selector(context);
        let pods = self
            .pods()
            .list(&ListParams::default().labels(&selector))
            .await
            .map_err(kube_error)?;
        Ok(pods
            .into_iter()
            .filter(|pod| {
                let role = pod
                    .metadata
                    .labels
                    .as_ref()
                    .and_then(|labels| labels.get(ROLE_LABEL))
                    .map(String::as_str);
                let generation = pod
                    .metadata
                    .annotations
                    .as_ref()
                    .and_then(|annotations| annotations.get(GENERATION_ANNOTATION))
                    .and_then(|generation| generation.parse::<u64>().ok());
                matches!(role, Some("stage" | "fetch"))
                    && generation
                        .is_some_and(|generation| generation < context.controller_generation)
            })
            .collect())
    }

    async fn delete_pod(&self, pod: &Pod) -> Result<(), BackendError> {
        let name = pod.name_any();
        let uid = pod
            .metadata
            .uid
            .clone()
            .ok_or_else(|| BackendError::Api(format!("Pod `{name}` has no UID")))?;
        let params = DeleteParams {
            grace_period_seconds: Some(30),
            preconditions: Some(Preconditions {
                uid: Some(uid.clone()),
                resource_version: None,
            }),
            ..DeleteParams::default()
        };
        match self.pods().delete(&name, &params).await {
            Ok(_) => self.wait_pod_gone(&name, &uid).await,
            Err(error) if api_code(&error) == Some(404) => Ok(()),
            Err(error) => Err(kube_error(error)),
        }
    }

    /// Watches the deleted Pod until it is gone or replaced, bounded by the pull deadline.
    async fn wait_pod_gone(&self, name: &str, uid: &str) -> Result<(), BackendError> {
        let gone = await_condition(self.pods(), name, conditions::is_deleted(uid));
        match tokio::time::timeout(self.config.pull_deadline, gone).await {
            Ok(result) => result.map(drop).map_err(|error| watch_error(name, error)),
            Err(_) => Err(BackendError::Timeout(format!(
                "Pod `{name}` did not terminate gracefully"
            ))),
        }
    }

    /// Watches a helper Pod until it runs, ends, disappears, or is replaced by another UID,
    /// bounded by the pull deadline and `cancel`.
    async fn wait_pod(
        &self,
        name: &str,
        uid: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<Pod, BackendError> {
        let expected = uid.map(str::to_owned);
        let settled = move |pod: Option<&Pod>| pod_settled(pod, expected.as_deref());
        let wait = await_condition(self.pods(), name, settled);
        let waited = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(BackendError::Cancelled),
            waited = tokio::time::timeout(self.config.pull_deadline, wait) => waited,
        };
        let pod = match waited {
            Ok(result) => result.map_err(|error| watch_error(name, error))?,
            Err(_) => {
                return Err(BackendError::Timeout(format!(
                    "helper Pod `{name}` did not mount its RWOP workspace"
                )));
            }
        };
        let running = |pod: &Pod| {
            let phase = pod
                .status
                .as_ref()
                .and_then(|status| status.phase.as_deref());
            phase == Some("Running")
        };
        match pod {
            Some(pod) if same_pod_uid(&pod, uid) && running(&pod) => Ok(pod),
            Some(pod) if !same_pod_uid(&pod, uid) => Err(BackendError::Api(format!(
                "helper Pod `{name}` was replaced before use"
            ))),
            None => Err(BackendError::Api(format!(
                "helper Pod `{name}` disappeared before use"
            ))),
            _ => Err(BackendError::Api(format!(
                "helper Pod `{name}` terminated before use"
            ))),
        }
    }

    async fn create_helper(
        &self,
        context: &FenceContext,
        role: &str,
        cancel: &CancellationToken,
    ) -> Result<Pod, BackendError> {
        let pod = helper_pod(context, &self.config, role)?;
        let name = pod.name_any();
        let created = match self.pods().create(&PostParams::default(), &pod).await {
            Ok(created) => created,
            Err(error) if api_code(&error) == Some(409) => {
                let existing = self.pods().get(&name).await.map_err(kube_error)?;
                self.delete_pod(&existing).await?;
                self.pods()
                    .create(&PostParams::default(), &pod)
                    .await
                    .map_err(kube_error)?
            }
            Err(error) => return Err(kube_error(error)),
        };
        self.wait_pod(&name, created.metadata.uid.as_deref(), cancel)
            .await
    }

    /// The running fetch helper of this attempt, created once and reused by every
    /// listing and fetch until cleanup removes it.
    async fn fetch_helper(&self, context: &FenceContext) -> Result<Pod, BackendError> {
        let name = helper_name(&context.attempt.external_name(), "fetch");
        if let Some(pod) = self.pods().get_opt(&name).await.map_err(kube_error)? {
            let running = pod.metadata.deletion_timestamp.is_none()
                && pod
                    .status
                    .as_ref()
                    .and_then(|status| status.phase.as_deref())
                    == Some("Running");
            let generation = pod
                .metadata
                .annotations
                .as_ref()
                .and_then(|annotations| annotations.get(GENERATION_ANNOTATION));
            if running && generation == Some(&context.controller_generation.to_string()) {
                return Ok(pod);
            }
        }
        self.create_helper(context, "fetch", &CancellationToken::new())
            .await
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

    async fn stage_archive(
        &self,
        pod: &Pod,
        plan: StagePlan,
        marker: &StageMarker,
    ) -> Result<(), BackendError> {
        let marker = serde_json::to_string(marker)
            .map_err(|error| BackendError::Api(format!("serialize stage marker: {error}")))?;
        let params = AttachParams::default()
            .container("helper")
            .stdin(true)
            .stdout(false)
            .stderr(false)
            .max_stdin_buf_size(STREAM_BUF_BYTES);
        let mut attached = self
            .pods()
            .exec(
                &pod.name_any(),
                [
                    HELPER_PATH,
                    "stage",
                    "--workspace",
                    "/workspace",
                    "--sentinel",
                    "/workspace/.aruna-stage",
                    "--marker",
                    &marker,
                ],
                &params,
            )
            .await
            .map_err(kube_error)?;
        let mut stdin = attached.stdin().ok_or_else(|| {
            BackendError::Api("stage exec did not expose standard input".to_string())
        })?;
        let (tx, mut rx) = mpsc::channel(4);
        let builder = tokio::task::spawn_blocking(move || build_archive(tx, plan));
        while let Some(chunk) = rx.recv().await {
            stdin.write_all(&chunk?).await.map_err(io_error)?;
        }
        stdin.shutdown().await.map_err(io_error)?;
        drop(stdin);
        let built = builder
            .await
            .map_err(|error| BackendError::Api(format!("stage archive task failed: {error}")))?;
        built?;
        join_exec(attached).await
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

    async fn task_pods(&self, context: &FenceContext) -> Result<Vec<Pod>, BackendError> {
        let selector = format!("{},{}=task", attempt_selector(context), ROLE_LABEL);
        self.pods()
            .list(&ListParams::default().labels(&selector))
            .await
            .map(|pods| pods.items)
            .map_err(kube_error)
    }

    async fn observed_status(
        &self,
        context: &FenceContext,
        job: &Job,
    ) -> Result<AttemptStatus, BackendError> {
        let mut status = job_status(job);
        if status.is_terminal() {
            let pods = self.task_pods(context).await?;
            if let Some(terminated) = pods
                .iter()
                .find_map(|pod| task_state(pod)?.terminated.as_ref())
            {
                status.phase = AttemptPhase::Exited {
                    code: terminated.exit_code,
                };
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
        let Some(pod) = pods.first() else {
            return Ok(());
        };
        let logs = self
            .pods()
            .logs(
                &pod.name_any(),
                &LogParams {
                    container: Some("task".to_string()),
                    limit_bytes: Some(512 * 1024),
                    ..LogParams::default()
                },
            )
            .await
            .map_err(kube_error)?;
        let marker: ConfigMap = serde_json::from_value(json!({
            "apiVersion":"v1","kind":"ConfigMap",
            "metadata":{"name":name,"namespace":self.config.namespace},
            "data":{"stdout":logs}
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

    async fn delete_tasks(&self, context: &FenceContext) -> Result<(), BackendError> {
        for pod in self.task_pods(context).await? {
            self.delete_pod(&pod).await?;
        }
        Ok(())
    }

    /// Enumerate the workspace below `prefix` through a helper Pod and keep the
    /// paths the pattern selects. The helper emits NUL-terminated paths closed
    /// by an empty record and the decimal path count.
    async fn list_archive(
        &self,
        context: &FenceContext,
        prefix: &str,
        glob: &OutputMatcher,
    ) -> Result<Vec<String>, BackendError> {
        let pod = self.fetch_helper(context).await?;
        let params = AttachParams::default()
            .container("helper")
            .stdin(false)
            .stdout(true)
            .stderr(false)
            .max_stdout_buf_size(STREAM_BUF_BYTES);
        async {
            let mut attached = self
                .pods()
                .exec(
                    &pod.name_any(),
                    [
                        HELPER_PATH,
                        "list",
                        "--workspace",
                        WORKSPACE_PATH,
                        "--prefix",
                        prefix,
                    ],
                    &params,
                )
                .await
                .map_err(kube_error)?;
            let stdout = attached.stdout().ok_or_else(|| {
                BackendError::Api("list exec did not expose standard output".to_string())
            })?;
            let mut listing = Vec::new();
            // A helper wedged mid-listing must not stall the capture forever.
            let read = tokio::time::timeout(
                EXEC_JOIN_TIMEOUT,
                stdout.take(MAX_LISTING_BYTES).read_to_end(&mut listing),
            )
            .await
            .map_err(|_| BackendError::Timeout("output listing read timed out".to_string()))?;
            if let Err(error) = read {
                return Err(joined_error(join_exec(attached), io_error(error)).await);
            }
            join_exec(attached).await?;
            select_listed(&listing, glob)
        }
        .await
    }

    async fn fetch_archive(
        &self,
        context: &FenceContext,
        path: &str,
    ) -> Result<TaskOutput, BackendError> {
        let pod = self.fetch_helper(context).await?.name_any();
        let (size, reader, join) = self.open_range(&pod, path, (0, FETCH_RANGE_BYTES)).await?;
        let (tx, rx) = mpsc::channel(4);
        let backend = self.clone();
        let path = path.to_string();
        tokio::spawn(async move {
            let open = |range| backend.open_range(&pod, &path, range);
            stream_ranges(&path, size, (reader, join), open, tx).await;
        });
        Ok(TaskOutput {
            size,
            chunks: Box::pin(ChannelStream(rx)),
        })
    }

    /// Start one fetch exec from `offset` and read the file size it reports first.
    async fn open_range(
        &self,
        pod: &str,
        path: &str,
        (offset, length): (u64, u64),
    ) -> Result<(u64, RangeBody, ExecJoin), BackendError> {
        let params = AttachParams::default()
            .container("helper")
            .stdin(false)
            .stdout(true)
            .stderr(false)
            .max_stdout_buf_size(STREAM_BUF_BYTES);
        let (offset, length) = (offset.to_string(), length.to_string());
        let mut attached = self
            .pods()
            .exec(
                pod,
                [
                    HELPER_PATH,
                    "fetch",
                    "--workspace",
                    WORKSPACE_PATH,
                    "--path",
                    path,
                    "--offset",
                    &offset,
                    "--length",
                    &length,
                ],
                &params,
            )
            .await
            .map_err(kube_error)?;
        let stdout = attached.stdout().ok_or_else(|| {
            BackendError::Api("fetch exec did not expose standard output".to_string())
        })?;
        let mut reader: RangeBody = Box::pin(stdout);
        let (size, join) = read_size(&mut reader, Box::pin(join_exec(attached))).await?;
        Ok((size, reader, join))
    }
}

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
        let stored = self
            .markers()
            .get_opt(&logs_name(&context.attempt.external_name()))
            .await
            .map_err(kube_error)?
            .and_then(|marker| marker.data)
            .and_then(|mut data| data.remove("stdout"));
        let bytes = if let Some(stored) = stored {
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
    if !declared.is_match(path) {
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

fn build_archive(
    tx: mpsc::Sender<Result<Bytes, BackendError>>,
    plan: StagePlan,
) -> Result<(), BackendError> {
    // The workspace volume is sized for the inputs; their sum only must not wrap.
    plan.entries
        .iter()
        .try_fold(0u64, |total, entry| total.checked_add(entry.size))
        .ok_or_else(|| BackendError::InvalidSpec("staged input size overflows".to_string()))?;
    let writer = ArchiveWriter { tx };
    let mut builder = tar::Builder::new(writer);
    for output in &plan.layout.output_parents {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Directory);
        header.set_mode(0o770);
        header.set_size(0);
        header.set_cksum();
        builder
            .append_data(
                &mut header,
                output.strip_prefix("/").unwrap_or(output),
                io::empty(),
            )
            .map_err(io_error)?;
    }
    let handle = Handle::current();
    for entry in plan.entries {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Regular);
        header.set_mode(0o440);
        header.set_size(entry.size);
        header.set_cksum();
        let stream = entry
            .stream
            .map(|chunk| chunk.map_err(|error| io::Error::other(error.to_string())));
        let reader = SyncIoBridge::new_with_handle(StreamReader::new(stream), handle.clone());
        let mut reader = ExactReader {
            inner: reader,
            remaining: entry.size,
        };
        builder
            .append_data(
                &mut header,
                entry.path.strip_prefix("/").unwrap_or(&entry.path),
                &mut reader,
            )
            .map_err(io_error)?;
        if reader.remaining != 0 {
            return Err(BackendError::InvalidSpec(format!(
                "input `{}` ended before its declared size",
                entry.path.display()
            )));
        }
        let mut extra = [0u8; 1];
        if reader.inner.read(&mut extra).map_err(io_error)? != 0 {
            return Err(BackendError::InvalidSpec(format!(
                "input `{}` exceeds its declared size",
                entry.path.display()
            )));
        }
    }
    builder.finish().map_err(io_error)
}

struct ExactReader<R> {
    inner: R,
    remaining: u64,
}

impl<R: Read> Read for ExactReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Ok(0);
        }
        let limit = usize::try_from(self.remaining)
            .unwrap_or(usize::MAX)
            .min(buffer.len());
        let read = self.inner.read(&mut buffer[..limit])?;
        self.remaining = self.remaining.saturating_sub(read as u64);
        Ok(read)
    }
}

struct ArchiveWriter {
    tx: mpsc::Sender<Result<Bytes, BackendError>>,
}

impl Write for ArchiveWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.tx
            .blocking_send(Ok(Bytes::copy_from_slice(buffer)))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "stage receiver closed"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Split a helper listing into its path records, rejecting a stream whose
/// terminator is missing or whose count disagrees: a short read must fail the
/// capture instead of silently dropping matches.
fn listed_paths(listing: &[u8]) -> Result<Vec<&[u8]>, BackendError> {
    let truncated = || BackendError::InvalidSpec("output listing is truncated".to_string());
    let body = listing.strip_suffix(&[0]).ok_or_else(truncated)?;
    let mut records: Vec<&[u8]> = body.split(|byte| *byte == 0).collect();
    let count = records.pop().ok_or_else(truncated)?;
    if records.pop() != Some(&b""[..]) {
        return Err(truncated());
    }
    let count = std::str::from_utf8(count)
        .ok()
        .and_then(|count| count.parse::<usize>().ok())
        .ok_or_else(truncated)?;
    if count != records.len() || records.iter().any(|path| path.is_empty()) {
        return Err(BackendError::InvalidSpec(
            "output listing is inconsistent".to_string(),
        ));
    }
    Ok(records)
}

/// Listed paths the pattern selects. A path that is not UTF-8 cannot be
/// addressed as an output, so it is skipped instead of failing the capture.
fn select_listed(listing: &[u8], glob: &OutputMatcher) -> Result<Vec<String>, BackendError> {
    let mut matched = Vec::new();
    for path in listed_paths(listing)? {
        let Ok(path) = std::str::from_utf8(path) else {
            tracing::warn!(
                path = %String::from_utf8_lossy(path),
                "skipping output path that is not UTF-8"
            );
            continue;
        };
        if !glob.is_match(path) {
            continue;
        }
        if matched.len() >= MAX_OUTPUT_MATCHES {
            return Err(BackendError::InvalidSpec(
                "pattern matches too many files".to_string(),
            ));
        }
        matched.push(path.to_string());
    }
    matched.sort();
    Ok(matched)
}

type RangeBody = Pin<Box<dyn AsyncRead + Send>>;
type ExecJoin = Pin<Box<dyn Future<Output = Result<(), BackendError>> + Send>>;

/// Read the file size the fetch helper writes first. A torn read reports the exec
/// status, which holds its real cause.
async fn read_size(
    reader: &mut RangeBody,
    join: ExecJoin,
) -> Result<(u64, ExecJoin), BackendError> {
    let mut size = [0u8; 8];
    if let Err(error) = reader.read_exact(&mut size).await {
        return Err(joined_error(join, io_error(error)).await);
    }
    // No file reaches 64 PiB; an older helper starts with a tar path instead of a size.
    if size[0] != 0 {
        return Err(BackendError::InvalidSpec(
            "the fetch helper sent no file size; deploy the helper image of this release".into(),
        ));
    }
    Ok((u64::from_be_bytes(size), join))
}

/// Send `size` bytes range by range: `first` reads from offset 0 and `open` starts
/// the exec of a later range. A dropped range resumes at its last received byte.
async fn stream_ranges<O, F>(
    path: &str,
    size: u64,
    first: (RangeBody, ExecJoin),
    mut open: O,
    tx: mpsc::Sender<Result<Bytes, BackendError>>,
) where
    O: FnMut((u64, u64)) -> F,
    F: Future<Output = Result<(u64, RangeBody, ExecJoin), BackendError>>,
{
    let mut offset = 0;
    let mut tries = 0;
    let mut current = Some(first);
    let mut buffer = vec![0u8; 64 * 1024];
    // A resumed range keeps its end, so a link that drops midway still finishes it.
    let mut end = FETCH_RANGE_BYTES.min(size);
    while offset < size {
        if offset >= end {
            end = offset.saturating_add(FETCH_RANGE_BYTES).min(size);
        }
        let started = offset;
        let opened = match current.take() {
            Some(exec) => Ok(exec),
            None => match open((offset, end - offset)).await {
                Ok((found, ..)) if found != size => {
                    let changed = format!("output {path} changed from {size} to {found} bytes");
                    let _ = tx.send(Err(BackendError::Conflict(changed))).await;
                    return;
                }
                Ok((_, reader, join)) => Ok((reader, join)),
                Err(error) => Err(error),
            },
        };
        let failure = match opened {
            Ok((mut reader, join)) => {
                match read_range(&mut reader, &mut offset, end, &tx, &mut buffer).await {
                    Ok(true) => {
                        // Every byte of the range arrived, so a lost exec status costs nothing.
                        if let Err(error) = join.await {
                            tracing::warn!(%error, "fetch exec status lost after a full range");
                        }
                        tries = 0;
                        continue;
                    }
                    Ok(false) => return,
                    Err(error) => {
                        drop(reader);
                        joined_error(join, error).await
                    }
                }
            }
            Err(error) => error,
        };
        // Only a try that moved no byte counts toward the limit.
        tries = match offset > started {
            true => 0,
            false => tries + 1,
        };
        if tries >= RANGE_TRIES || !failure.retryable() {
            let message =
                format!("output {path} failed at byte {offset} after {tries} tries: {failure}");
            let error = if failure.retryable() {
                BackendError::Api(message)
            } else {
                BackendError::InvalidSpec(message)
            };
            let _ = tx.send(Err(error)).await;
            return;
        }
        tracing::debug!(%failure, offset, "fetch range dropped; resuming");
    }
}

/// Send the bytes up to `end`, advancing `offset` per chunk. `Ok(false)` means the
/// receiver is gone.
async fn read_range(
    reader: &mut RangeBody,
    offset: &mut u64,
    end: u64,
    tx: &mpsc::Sender<Result<Bytes, BackendError>>,
    buffer: &mut [u8],
) -> Result<bool, BackendError> {
    while *offset < end {
        let limit = usize::try_from(end - *offset)
            .unwrap_or(usize::MAX)
            .min(buffer.len());
        let read = tokio::time::timeout(EXEC_JOIN_TIMEOUT, reader.read(&mut buffer[..limit]))
            .await
            .map_err(|_| BackendError::Timeout("fetch exec stalled".to_string()))?
            .map_err(io_error)?;
        if read == 0 {
            return Err(BackendError::Api(format!(
                "fetch exec ended at byte {offset} of a range ending at {end}"
            )));
        }
        if tx
            .send(Ok(Bytes::copy_from_slice(&buffer[..read])))
            .await
            .is_err()
        {
            return Ok(false);
        }
        *offset += read as u64;
    }
    let mut sink = tokio::io::sink();
    let _ = tokio::time::timeout(EXEC_JOIN_TIMEOUT, tokio::io::copy(reader, &mut sink)).await;
    Ok(true)
}

/// kube-rs reports a websocket failure or an unexpected close as a plain EOF or IO
/// error, so the real cause survives only in the exec status. `fallback` is reported
/// when the status itself is clean.
async fn joined_error(
    join: impl Future<Output = Result<(), BackendError>>,
    fallback: BackendError,
) -> BackendError {
    join.await.err().unwrap_or(fallback)
}

async fn join_exec(mut attached: kube::api::AttachedProcess) -> Result<(), BackendError> {
    let status = attached.take_status().ok_or_else(|| {
        BackendError::Api("Kubernetes exec status stream is unavailable".to_string())
    })?;
    let joined = async {
        attached.join().await.map_err(remote_error)?;
        status
            .await
            .ok_or_else(|| BackendError::Api("Kubernetes exec returned no status".to_string()))
    };
    // A helper that stops writing must not hold the capture open forever.
    let status = tokio::time::timeout(EXEC_JOIN_TIMEOUT, joined)
        .await
        .map_err(|_| BackendError::Timeout("Kubernetes exec did not finish".to_string()))??;
    if status.status.as_deref() == Some("Success") {
        return Ok(());
    }
    Err(BackendError::Api(
        status
            .message
            .or(status.reason)
            .unwrap_or_else(|| "Kubernetes exec failed".to_string()),
    ))
}

fn api_code(error: &kube::Error) -> Option<u16> {
    match error {
        kube::Error::Api(response) => Some(response.code),
        _ => None,
    }
}

fn watch_error(name: &str, error: kube::runtime::wait::Error) -> BackendError {
    BackendError::Api(format!("watching Pod `{name}` failed: {error}"))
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
mod tests {
    use aruna_core::compute::AttemptRef;
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

    use super::status::pull_refused;
    use super::*;

    fn two_contexts(dir: &Path) -> std::path::PathBuf {
        let path = dir.join("kubeconfig");
        std::fs::write(
            &path,
            "apiVersion: v1\nkind: Config\ncurrent-context: dev\n\
             clusters:\n\
             - name: a\n  cluster:\n    server: https://a.example:6443\n\
             - name: b\n  cluster:\n    server: https://b.example:6443\n\
             contexts:\n\
             - name: dev\n  context:\n    cluster: a\n\
             - name: prod\n  context:\n    cluster: b\n",
        )
        .unwrap();
        path
    }

    #[tokio::test]
    async fn client_per_context() {
        // Each backend's kubeconfig context gives that backend its own API server.
        let dir = tempfile::tempdir().unwrap();
        let path = two_contexts(dir.path());

        let prod = client_config(&path, Some("prod")).await.unwrap();
        let current = client_config(&path, None).await.unwrap();

        assert_eq!(prod.cluster_url.host(), Some("b.example"));
        assert_eq!(current.cluster_url.host(), Some("a.example"));
        assert!(client_config(&path, Some("missing")).await.is_err());
        let config = KubernetesConfig {
            context: Some("prod".to_string()),
            ..test_config()
        };
        assert!(matches!(
            KubernetesBackend::with_config(config).await,
            Err(BackendError::InvalidSpec(_))
        ));
    }

    #[test]
    fn server_from_context() {
        let dir = tempfile::tempdir().unwrap();
        let path = two_contexts(dir.path());

        assert_eq!(
            api_server(Some(&path), None).unwrap(),
            "https://a.example:6443"
        );
        assert_eq!(
            api_server(Some(&path), Some("prod")).unwrap(),
            "https://b.example:6443"
        );
        assert!(api_server(Some(&path), Some("missing")).is_err());
        assert!(api_server(None, Some("prod")).is_err());
    }

    fn context() -> FenceContext {
        FenceContext {
            attempt: AttemptRef::new("job", 1),
            attempt_epoch: 7,
            controller_generation: 3,
        }
    }

    fn test_config() -> KubernetesConfig {
        KubernetesConfig {
            namespace: "compute".to_string(),
            storage_class: "csi".to_string(),
            helper_image: "helper:latest".to_string(),
            pull_deadline: Duration::from_secs(30),
            s3_cidrs: Vec::new(),
            s3_port: 443,
            s3_mount_driver: None,
            ..Default::default()
        }
    }

    fn fake_client<F>(handler: F) -> Client
    where
        F: Fn(&str, &str) -> (u16, Value) + Send + Sync + 'static,
    {
        let handler = std::sync::Arc::new(handler);
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let handler = handler.clone();
            async move {
                let (method, path) = (request.method().as_str(), request.uri().path());
                // A Pod watch lists by name first; answer it as the handler answers a get.
                let name = (request.uri().query().unwrap_or_default().split('&'))
                    .find_map(|pair| pair.strip_prefix("fieldSelector=metadata.name%3D"));
                let (status, body) = match name {
                    Some(name) => {
                        let (status, pod) = handler(method, &format!("{path}/{name}"));
                        let items = if status == 200 { vec![pod] } else { Vec::new() };
                        let metadata = json!({"resourceVersion": "1"});
                        (
                            200,
                            json!({"kind": "PodList", "metadata": metadata, "items": items}),
                        )
                    }
                    None => handler(method, path),
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(
                            serde_json::to_vec(&body).expect("serialize fake response"),
                        ))
                        .expect("build fake response"),
                )
            }
        });
        Client::new(service, "compute")
    }

    fn status_json(code: u16) -> Value {
        let reason = if code == 404 {
            "NotFound"
        } else {
            "BadRequest"
        };
        json!({
            "kind": "Status", "apiVersion": "v1", "status": "Failure",
            "message": "fake error", "reason": reason, "code": code
        })
    }

    fn job_json(state: &str) -> Value {
        json!({
            "apiVersion": "batch/v1", "kind": "Job",
            "metadata": {
                "name": "aruna-job-a1", "namespace": "compute",
                "uid": "job-uid", "resourceVersion": "1",
                "annotations": {
                    EPOCH_ANNOTATION: "7",
                    GENERATION_ANNOTATION: "3",
                    STATE_ANNOTATION: state,
                }
            },
            "spec": {"suspend": false},
            "status": {"active": 1}
        })
    }

    fn parked_job(state: &str) -> Value {
        let mut job = job_json(state);
        job["spec"] = json!({"suspend": true});
        job
    }

    fn core_object(kind: &str, name: &str) -> Value {
        json!({
            "apiVersion": "v1", "kind": kind,
            "metadata": {"name": name, "namespace": "compute", "uid": "acc-uid"}
        })
    }

    fn pod_list() -> Value {
        json!({
            "apiVersion": "v1", "kind": "PodList", "metadata": {},
            "items": [{
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {
                    "name": "task-pod", "namespace": "compute", "uid": "pod-uid",
                    "labels": {ROLE_LABEL: "task"}
                }
            }]
        })
    }

    fn stage_list() -> Value {
        json!({
            "apiVersion": "v1", "kind": "PodList", "metadata": {},
            "items": [{
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {
                    "name": "aruna-job-a1-stage", "namespace": "compute", "uid": "stage-uid",
                    "labels": {ROLE_LABEL: "stage"}
                }
            }]
        })
    }

    #[test]
    fn accepts_pattern_output() {
        // A declared wildcard output authorizes every path it selects.
        let job: Job = serde_json::from_value(json!({
            "apiVersion": "batch/v1", "kind": "Job",
            "metadata": {
                "name": "aruna-job-a1", "namespace": "compute",
                "annotations": {"aruna-engine.org/output-paths": r#"["/out/*.txt","/log/run.txt"]"#}
            }
        }))
        .expect("build job");

        assert!(validate_output(&job, "/out/a.txt").is_ok());
        assert!(validate_output(&job, "/out/*.txt").is_ok());
        assert!(validate_output(&job, "/log/run.txt").is_ok());
        assert!(validate_output(&job, "/out/sub/a.txt").is_err());
        assert!(validate_output(&job, "/out/a.csv").is_err());
    }

    fn listing(paths: &[&[u8]]) -> Vec<u8> {
        let mut listing = Vec::new();
        for path in paths {
            listing.extend_from_slice(path);
            listing.push(0);
        }
        listing.push(0);
        listing.extend_from_slice(paths.len().to_string().as_bytes());
        listing.push(0);
        listing
    }

    #[test]
    fn rejects_cut_listing() {
        // Without the terminator a capped read would upload a partial listing
        // while the job still reported success.
        let glob = OutputMatcher::new(["/out/*.txt"]).expect("build matcher");
        let full = listing(&[b"/out/a.txt", b"/out/b.txt"]);
        assert_eq!(
            select_listed(&full, &glob).expect("accept full listing"),
            vec!["/out/a.txt".to_string(), "/out/b.txt".to_string()]
        );

        for cut in [full.len() - 1, full.len() - 4, 11, 0] {
            assert!(
                matches!(
                    select_listed(&full[..cut], &glob),
                    Err(BackendError::InvalidSpec(_))
                ),
                "listing cut at {cut} was accepted"
            );
        }
        // A terminator that disagrees with the records is equally unusable.
        let mut miscounted = listing(&[b"/out/a.txt"]);
        miscounted.pop();
        miscounted.pop();
        miscounted.extend_from_slice(b"2\0");
        assert!(matches!(
            select_listed(&miscounted, &glob),
            Err(BackendError::InvalidSpec(_))
        ));
        assert!(
            select_listed(&listing(&[]), &glob)
                .expect("accept empty listing")
                .is_empty()
        );
    }

    #[test]
    fn skips_invalid_listing() {
        // A file whose name is not UTF-8 cannot be addressed, but it must not
        // fail the capture of the files that can be.
        let glob = OutputMatcher::new(["/out/*.txt"]).expect("build matcher");
        let listing = listing(&[b"/out/a.txt", b"/out/\xff\xfe.txt", b"/out/b.txt"]);

        assert_eq!(
            select_listed(&listing, &glob).expect("accept mixed listing"),
            vec!["/out/a.txt".to_string(), "/out/b.txt".to_string()]
        );
    }

    #[test]
    fn selects_matched_directory() {
        // MultiQC's `*_data` names a directory, so the files below it are the outputs.
        let glob = OutputMatcher::new(["/work/*_data"]).expect("build matcher");
        let listing = listing(&[b"/work/multiqc_data/a.log", b"/work/multiqc_report.html"]);

        assert_eq!(
            select_listed(&listing, &glob).expect("accept listing"),
            vec!["/work/multiqc_data/a.log".to_string()]
        );
    }

    /// Requests as `(method, path, body)`, in their order.
    type Requests = std::sync::Arc<std::sync::Mutex<Vec<(String, String, String)>>>;

    /// A fake API server that records each request with its body. The handler also gets how
    /// many earlier requests used the same method.
    fn body_client<F>(handler: F) -> (Client, Requests)
    where
        F: Fn(&str, &str, usize) -> (u16, Value) + Send + Sync + 'static,
    {
        let handler = std::sync::Arc::new(handler);
        let seen = Requests::default();
        let recorder = seen.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let (handler, recorder) = (handler.clone(), recorder.clone());
            async move {
                let (parts, body) = request.into_parts();
                let bytes = body.collect_bytes().await.expect("read fake request");
                let (method, path) = (parts.method.to_string(), parts.uri.path().to_string());
                let earlier = {
                    let mut seen = recorder.lock().expect("record request");
                    let earlier = seen.iter().filter(|(known, ..)| *known == method).count();
                    let text = String::from_utf8_lossy(&bytes).into_owned();
                    seen.push((method.clone(), path.clone(), text));
                    earlier
                };
                let (status, body) = handler(&method, &path, earlier);
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(
                            serde_json::to_vec(&body).expect("serialize fake response"),
                        ))
                        .expect("build fake response"),
                )
            }
        });
        (Client::new(service, "compute"), seen)
    }

    fn fake_backend(client: Client) -> KubernetesBackend {
        KubernetesBackend {
            client,
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        }
    }

    fn patches(seen: &Requests) -> Vec<Value> {
        (seen.lock().expect("read requests").iter())
            .filter(|(method, ..)| method == "PATCH")
            .map(|(.., body)| serde_json::from_str(body).expect("a JSON patch"))
            .collect()
    }

    fn touches(patch: &Value, path: &str) -> bool {
        (patch.as_array().expect("patch operations").iter())
            .any(|operation| operation["path"] == path)
    }

    #[tokio::test]
    async fn retries_stale_patch() {
        // A stale resourceVersion fails the CAS test with 422; a fresh read then applies.
        let (client, seen) = body_client(|method, _, earlier| match (method, earlier) {
            ("GET", read) => {
                let mut job = job_json("running");
                job["metadata"]["resourceVersion"] = json!((read + 1).to_string());
                (200, job)
            }
            ("PATCH", 0) => (422, status_json(422)),
            ("PATCH", _) => (200, parked_job("cancelled")),
            _ => (404, status_json(404)),
        });

        let job = fake_backend(client)
            .patch_state(&context(), "cancelled", true)
            .await
            .unwrap();

        assert_eq!(job_state(&job), Some("cancelled"));
        let patches = patches(&seen);
        assert_eq!(patches.len(), 2);
        assert_eq!(patches[1][1]["value"], "2");
        assert!(touches(&patches[1], "/spec/suspend"));
    }

    #[tokio::test]
    async fn keeps_finished_suspend() {
        // Kubernetes refuses a suspend change on a failed Job, so only the state changes.
        let mut failed = job_json("running");
        failed["status"] = json!({"conditions": [{"type": "Failed", "status": "True"}]});
        let (client, seen) = body_client(move |method, _, _| match method {
            "GET" => (200, failed.clone()),
            "PATCH" => (200, job_json("tombstone")),
            _ => (404, status_json(404)),
        });

        fake_backend(client)
            .patch_state(&context(), "tombstone", true)
            .await
            .unwrap();

        let patches = patches(&seen);
        assert_eq!(patches.len(), 1);
        assert!(!touches(&patches[0], "/spec/suspend"));
        let state = format!("/metadata/annotations/{}", escape_pointer(STATE_ANNOTATION));
        assert!(touches(&patches[0], &state));
    }

    #[tokio::test]
    async fn strips_after_conflict() {
        // A conflict re-reads the Job; only the attempt protection finalizer goes.
        let guarded = |version: &str| {
            let mut job = job_json("tombstone");
            job["metadata"]["resourceVersion"] = json!(version);
            job["metadata"]["finalizers"] = json!([PROTECTION_FINALIZER, "example.org/keep"]);
            job
        };
        let fresh = guarded("2");
        let (client, seen) = body_client(move |method, _, earlier| match (method, earlier) {
            ("GET", _) => (200, fresh.clone()),
            ("PATCH", 0) => (409, status_json(409)),
            ("PATCH", _) => (200, job_json("tombstone")),
            _ => (404, status_json(404)),
        });
        let stale: Job = serde_json::from_value(guarded("1")).expect("build job");

        fake_backend(client)
            .strip_finalizer(&context(), &stale)
            .await
            .unwrap();

        let patches = patches(&seen);
        assert_eq!(patches.len(), 2);
        assert_eq!(patches[1][1]["value"], "2");
        assert_eq!(patches[1][2]["value"], json!(["example.org/keep"]));
    }

    #[tokio::test]
    async fn tombstones_absent_job() {
        // Cancel between ready and submit leaves no Job; terminal cleanup
        // must still converge instead of retrying forever.
        let backend = KubernetesBackend {
            client: fake_client(|_, _| (404, status_json(404))),
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };

        let evidence = backend
            .tombstone(&context(), &TombstoneSpec { terminal_ref: None })
            .await
            .unwrap();

        assert_eq!(evidence.backend_ref, "aruna-job-a1");
        assert_eq!(evidence.attempt_epoch, 7);
    }

    #[tokio::test]
    async fn deletes_job_last() {
        // Deleting the Job before the accessories would make a cleanup retry
        // observe NotFound, discharging the obligation and leaking the PVC.
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = seen.clone();
        let client = fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record request")
                .push(format!("{method} {path}"));
            match (method, path) {
                ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                    (200, job_json("tombstone"))
                }
                ("GET", "/api/v1/namespaces/compute/pods") => (200, pod_list()),
                ("GET", "/api/v1/namespaces/compute/persistentvolumeclaims") => (
                    200,
                    json!({"apiVersion":"v1","kind":"PersistentVolumeClaimList","items":[]}),
                ),
                ("GET", "/api/v1/persistentvolumes") => (
                    200,
                    json!({"apiVersion":"v1","kind":"PersistentVolumeList","items":[]}),
                ),
                ("DELETE", "/api/v1/namespaces/compute/pods/task-pod") => {
                    (200, core_object("Pod", "task-pod"))
                }
                ("DELETE", "/api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-ws") => {
                    (200, core_object("PersistentVolumeClaim", "aruna-job-a1-ws"))
                }
                ("DELETE", "/api/v1/namespaces/compute/secrets/aruna-job-a1-env") => {
                    (200, core_object("Secret", "aruna-job-a1-env"))
                }
                ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-logs")
                | ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-staged") => {
                    (200, core_object("ConfigMap", "marker"))
                }
                ("DELETE", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                    (200, job_json("tombstone"))
                }
                _ => (404, status_json(404)),
            }
        });
        let backend = KubernetesBackend {
            client,
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };

        backend.cleanup(&context()).await.unwrap();

        let seen = seen.lock().expect("read requests").clone();
        for accessory in [
            "DELETE /api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-ws",
            "DELETE /api/v1/namespaces/compute/secrets/aruna-job-a1-env",
            "DELETE /api/v1/namespaces/compute/secrets/aruna-job-a1-mount",
            "DELETE /api/v1/namespaces/compute/configmaps/aruna-job-a1-logs",
            "DELETE /api/v1/namespaces/compute/configmaps/aruna-job-a1-staged",
        ] {
            assert!(seen.iter().any(|entry| entry == accessory), "{accessory}");
        }
        assert_eq!(
            seen.last().map(String::as_str),
            Some("DELETE /apis/batch/v1/namespaces/compute/jobs/aruna-job-a1")
        );
    }

    #[tokio::test]
    async fn cleans_without_job() {
        // A submit that failed before its Job leaves a DataNode and the run Secret, which
        // cleanup deletes before it reports the Job absent; this fake has them gone already.
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = seen.clone();
        let nodes = "/apis/kubedal.arunaengine.org/v1alpha1/namespaces/compute/datanodes";
        let client = fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record request")
                .push(format!("{method} {path}"));
            let empty = |kind: &str| json!({"apiVersion": "v1", "kind": kind, "items": []});
            match (method, path) {
                ("GET", "/api/v1/namespaces/compute/pods") => (200, empty("PodList")),
                ("GET", "/api/v1/namespaces/compute/persistentvolumeclaims") => {
                    (200, empty("PersistentVolumeClaimList"))
                }
                ("GET", "/api/v1/persistentvolumes") => (200, empty("PersistentVolumeList")),
                ("GET", path) if path == nodes => (
                    200,
                    json!({
                        "apiVersion": "kubedal.arunaengine.org/v1alpha1", "kind": "DataNodeList",
                        "items": [{
                            "apiVersion": "kubedal.arunaengine.org/v1alpha1", "kind": "DataNode",
                            "metadata": {"name": "in-job", "namespace": "compute"}
                        }]
                    }),
                ),
                _ => (404, status_json(404)),
            }
        });
        let mut config = test_config();
        config.kubedal = Some(Box::new(crate::executor::config::KubedalMount {
            driver: "kubedal.arunaengine.org".to_string(),
            endpoint: "https://s3.example".to_string(),
            region: String::new(),
            cache: None,
        }));
        let backend = KubernetesBackend {
            client,
            config,
            policies: Vec::new(),
            server: String::new(),
        };

        let result = backend.cleanup(&context()).await;

        assert!(
            matches!(result, Err(BackendError::NotFound(_))),
            "{result:?}"
        );
        let seen = seen.lock().expect("read requests").clone();
        for accessory in [
            format!("DELETE {nodes}/in-job"),
            "DELETE /api/v1/namespaces/compute/secrets/aruna-job-a1-env".to_string(),
        ] {
            assert!(seen.contains(&accessory), "{accessory}");
        }
    }

    #[tokio::test]
    async fn creates_data_volume() {
        // A session with a workspace and a recorded mount gets its data PV and PVC.
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = seen.clone();
        let client = fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record request")
                .push(format!("{method} {path}"));
            match (method, path) {
                ("POST", "/api/v1/persistentvolumes") => {
                    (201, core_object("PersistentVolume", "aruna-job-a1-data"))
                }
                ("POST", "/api/v1/namespaces/compute/persistentvolumeclaims") => (
                    201,
                    core_object("PersistentVolumeClaim", "aruna-job-a1-data"),
                ),
                _ => (404, status_json(404)),
            }
        });
        let mut config = test_config();
        config.s3_mount_driver = Some("s3.csi.scality.com".to_string());
        let backend = KubernetesBackend {
            client,
            config,
            policies: Vec::new(),
            server: String::new(),
        };
        let mut spec = TaskSpec::new(context().attempt, "session:latest");
        spec.session = true;
        spec.workdir = Some("/work".to_string());
        backend.ensure_data(&context(), &spec).await.unwrap();
        assert!(seen.lock().expect("read requests").is_empty());

        spec.workspace = Some(aruna_core::compute::WorkspaceBinding {
            s3_endpoint: "https://s3.example".to_string(),
            bucket_name: "workspace-bucket".to_string(),
            region: String::new(),
        });
        backend.ensure_data(&context(), &spec).await.unwrap();
        assert!(seen.lock().expect("read requests").is_empty());

        spec.session_mount = Some(aruna_core::compute::SessionMount {
            prefix: "data/".to_string(),
            path: "/work/data".to_string(),
        });
        backend.ensure_data(&context(), &spec).await.unwrap();
        assert_eq!(
            seen.lock().expect("read requests").clone(),
            [
                "POST /api/v1/persistentvolumes",
                "POST /api/v1/namespaces/compute/persistentvolumeclaims",
            ]
        );
    }

    #[tokio::test]
    async fn creates_session_node() {
        // With KubeDAL configured the session gets its own DataNode and no Mountpoint volume.
        let nodes = "/apis/kubedal.arunaengine.org/v1alpha1/namespaces/compute/datanodes";
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = seen.clone();
        let client = fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record request")
                .push(format!("{method} {path}"));
            match (method, path) {
                ("POST", path) if path == nodes => {
                    (201, core_object("DataNode", "aruna-job-a1-data"))
                }
                ("POST", "/api/v1/namespaces/compute/secrets") => {
                    (201, core_object("Secret", "aruna-job-a1-mount"))
                }
                _ => (404, status_json(404)),
            }
        });
        let mut config = test_config();
        config.s3_mount_driver = Some("s3.csi.scality.com".to_string());
        config.kubedal = Some(Box::new(crate::executor::config::KubedalMount {
            driver: "kubedal.arunaengine.org".to_string(),
            endpoint: "https://s3.example".to_string(),
            region: String::new(),
            cache: None,
        }));
        let backend = KubernetesBackend {
            client,
            config,
            policies: Vec::new(),
            server: String::new(),
        };
        let mut spec = TaskSpec::new(context().attempt, "session:latest");
        spec.session = true;
        spec.workspace = Some(aruna_core::compute::WorkspaceBinding {
            s3_endpoint: "https://s3.example".to_string(),
            bucket_name: "workspace-bucket".to_string(),
            region: String::new(),
        });
        spec.session_mount = Some(aruna_core::compute::SessionMount {
            prefix: "data/".to_string(),
            path: "/work/data".to_string(),
        });
        backend.ensure_data(&context(), &spec).await.unwrap();
        assert_eq!(
            seen.lock().expect("read requests").clone(),
            [
                "POST /api/v1/namespaces/compute/secrets".to_string(),
                format!("POST {nodes}")
            ]
        );
    }

    #[tokio::test]
    async fn removes_data_volume() {
        // Cleanup finds the data mount through the shared s3-mount role label.
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = seen.clone();
        let client = fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record request")
                .push(format!("{method} {path}"));
            match (method, path) {
                ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                    (200, job_json("tombstone"))
                }
                ("GET", "/api/v1/namespaces/compute/pods") => (200, pod_list()),
                ("GET", "/api/v1/namespaces/compute/persistentvolumeclaims") => (
                    200,
                    json!({
                        "apiVersion":"v1","kind":"PersistentVolumeClaimList",
                        "items":[core_object("PersistentVolumeClaim", "aruna-job-a1-data")]
                    }),
                ),
                ("GET", "/api/v1/persistentvolumes") => (
                    200,
                    json!({
                        "apiVersion":"v1","kind":"PersistentVolumeList",
                        "items":[core_object("PersistentVolume", "aruna-job-a1-data")]
                    }),
                ),
                (
                    "DELETE",
                    "/api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-data",
                ) => (
                    200,
                    core_object("PersistentVolumeClaim", "aruna-job-a1-data"),
                ),
                ("DELETE", "/api/v1/persistentvolumes/aruna-job-a1-data") => {
                    (200, core_object("PersistentVolume", "aruna-job-a1-data"))
                }
                ("DELETE", "/api/v1/namespaces/compute/pods/task-pod") => {
                    (200, core_object("Pod", "task-pod"))
                }
                ("DELETE", "/api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-ws") => {
                    (200, core_object("PersistentVolumeClaim", "aruna-job-a1-ws"))
                }
                ("DELETE", "/api/v1/namespaces/compute/secrets/aruna-job-a1-env") => {
                    (200, core_object("Secret", "aruna-job-a1-env"))
                }
                ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-logs")
                | ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-staged") => {
                    (200, core_object("ConfigMap", "marker"))
                }
                ("DELETE", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                    (200, job_json("tombstone"))
                }
                _ => (404, status_json(404)),
            }
        });
        let backend = KubernetesBackend {
            client,
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };

        backend.cleanup(&context()).await.unwrap();

        let seen = seen.lock().expect("read requests").clone();
        for volume in [
            "DELETE /api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-data",
            "DELETE /api/v1/persistentvolumes/aruna-job-a1-data",
        ] {
            assert!(seen.iter().any(|entry| entry == volume), "{volume}");
        }
    }

    #[tokio::test]
    async fn cancels_without_logs() {
        // A stuck pod rejects log reads with 400; cancel must still complete.
        let client = fake_client(|method, path| match (method, path) {
            ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, job_json("running"))
            }
            ("PATCH", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, job_json("cancelled"))
            }
            ("GET", "/api/v1/namespaces/compute/pods") => (200, pod_list()),
            ("GET", "/api/v1/namespaces/compute/pods/task-pod/log") => (400, status_json(400)),
            ("DELETE", "/api/v1/namespaces/compute/pods/task-pod") => (
                200,
                json!({"apiVersion":"v1","kind":"Pod","metadata":{"name":"task-pod","uid":"pod-uid"}}),
            ),
            _ => (404, status_json(404)),
        });
        let backend = KubernetesBackend {
            client,
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };

        let evidence = backend.cancel(&context()).await.unwrap();

        match evidence {
            CancelEvidence::Stopped(status) => assert_eq!(status.phase, AttemptPhase::Cancelled),
            other => panic!("unexpected cancel evidence: {other:?}"),
        }
    }

    #[tokio::test]
    async fn cancels_before_create() {
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = seen.clone();
        let backend = KubernetesBackend {
            client: fake_client(move |method, path| {
                recorder
                    .lock()
                    .expect("record request")
                    .push(format!("{method} {path}"));
                (404, status_json(404))
            }),
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };
        let context = context();
        let spec = TaskSpec::new(context.attempt.clone(), "registry.example/task:latest");
        let cancel = CancellationToken::new();
        cancel.cancel();

        let result = backend.submit(&context, &spec, &cancel).await;

        assert!(matches!(result, Err(BackendError::Cancelled)));
        assert!(seen.lock().expect("read requests").is_empty());
    }

    #[tokio::test]
    async fn cancels_during_stage() {
        // Cancelling as the helper Pod is created must stop submit before the
        // stage exec and leave the Pod to cleanup.
        const STAGE_POD: &str = "DELETE /api/v1/namespaces/compute/pods/aruna-job-a1-stage";
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let created = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let recorder = seen.clone();
        let pod_created = created.clone();
        let client = fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record request")
                .push(format!("{method} {path}"));
            match (method, path) {
                ("POST", "/api/v1/namespaces/compute/pods") => {
                    pod_created.store(true, std::sync::atomic::Ordering::SeqCst);
                    token.cancel();
                    (200, core_object("Pod", "aruna-job-a1-stage"))
                }
                ("POST", "/apis/batch/v1/namespaces/compute/jobs")
                | ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                    (200, parked_job("active"))
                }
                ("GET", "/api/v1/namespaces/compute/pods") => {
                    if pod_created.load(std::sync::atomic::Ordering::SeqCst) {
                        (200, stage_list())
                    } else {
                        (
                            200,
                            json!({"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}),
                        )
                    }
                }
                ("POST", "/api/v1/namespaces/compute/persistentvolumeclaims") => {
                    (200, core_object("PersistentVolumeClaim", "aruna-job-a1-ws"))
                }
                (
                    "PATCH",
                    "/apis/networking.k8s.io/v1/namespaces/compute/networkpolicies/aruna-compute-deny",
                ) => (
                    200,
                    json!({
                        "apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy",
                        "metadata":{"name":"aruna-compute-deny","namespace":"compute"}
                    }),
                ),
                ("PATCH", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                    (200, job_json("tombstone"))
                }
                ("DELETE", "/api/v1/namespaces/compute/pods/aruna-job-a1-stage") => {
                    (200, core_object("Pod", "aruna-job-a1-stage"))
                }
                ("DELETE", "/api/v1/namespaces/compute/persistentvolumeclaims/aruna-job-a1-ws") => {
                    (200, core_object("PersistentVolumeClaim", "aruna-job-a1-ws"))
                }
                ("DELETE", "/api/v1/namespaces/compute/secrets/aruna-job-a1-env") => {
                    (200, core_object("Secret", "aruna-job-a1-env"))
                }
                ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-logs")
                | ("DELETE", "/api/v1/namespaces/compute/configmaps/aruna-job-a1-staged") => {
                    (200, core_object("ConfigMap", "marker"))
                }
                ("DELETE", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                    (200, job_json("tombstone"))
                }
                ("GET", "/api/v1/namespaces/compute/persistentvolumeclaims")
                | ("GET", "/api/v1/persistentvolumes") => (
                    200,
                    json!({"apiVersion":"v1","kind":"List","metadata":{},"items":[]}),
                ),
                _ => (404, status_json(404)),
            }
        });
        let backend = KubernetesBackend {
            client,
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };
        let context = context();
        let mut spec = TaskSpec::new(context.attempt.clone(), "registry.example/task:latest");
        spec.output_paths.push("/output/a".to_string());

        let result = backend.submit(&context, &spec, &cancel).await;

        assert!(matches!(result, Err(BackendError::Cancelled)), "{result:?}");
        let during_submit = seen.lock().expect("read requests").clone();
        assert!(!during_submit.iter().any(|entry| entry == STAGE_POD));

        backend.cleanup(&context).await.expect("cleanup succeeds");

        assert!(
            seen.lock()
                .expect("read requests")
                .iter()
                .any(|entry| entry == STAGE_POD),
            "cleanup must delete the stage helper Pod"
        );
    }

    #[tokio::test]
    async fn cancels_after_stage() {
        // The fake client cannot speak the helper exec websocket, so the
        // deterministic post-staging cancel is taken at the DirectS3 Secret.
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let recorder = seen.clone();
        let client = fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record request")
                .push(format!("{method} {path}"));
            match (method, path) {
                ("POST", "/api/v1/namespaces/compute/secrets") => {
                    token.cancel();
                    (200, core_object("Secret", "aruna-job-a1-env"))
                }
                ("POST", "/apis/batch/v1/namespaces/compute/jobs")
                | ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                    (200, parked_job("active"))
                }
                ("GET", "/api/v1/namespaces/compute/pods") => (
                    200,
                    json!({"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}),
                ),
                ("PATCH", _) => (
                    200,
                    json!({
                        "apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy",
                        "metadata":{"name":"aruna-compute-s3","namespace":"compute"}
                    }),
                ),
                _ => (404, status_json(404)),
            }
        });
        let mut config = test_config();
        config.s3_cidrs.push("10.0.0.0/24".to_string());
        let backend = KubernetesBackend {
            client,
            config,
            policies: Vec::new(),
            server: String::new(),
        };
        let context = context();
        let mut spec = TaskSpec::new(context.attempt.clone(), "registry.example/task:latest");
        spec.staging_mode = StagingMode::DirectS3;
        spec.security.network = aruna_core::compute::NetworkAccess::S3Only;

        let result = backend.submit(&context, &spec, &cancel).await;

        assert!(matches!(result, Err(BackendError::Cancelled)), "{result:?}");
        assert!(
            !seen
                .lock()
                .expect("read requests")
                .iter()
                .any(|entry| entry == "PATCH /apis/batch/v1/namespaces/compute/jobs/aruna-job-a1"),
            "a cancelled submit must not unsuspend the Job"
        );
    }

    #[test]
    fn delete_is_graceful() {
        let params = DeleteParams {
            grace_period_seconds: Some(30),
            preconditions: Some(Preconditions {
                uid: Some("uid".to_string()),
                resource_version: None,
            }),
            ..DeleteParams::default()
        };
        assert_ne!(params.grace_period_seconds, Some(0));
        assert_eq!(params.preconditions.unwrap().uid.as_deref(), Some("uid"));
    }

    #[test]
    fn patch_tests_uid() {
        let job = Job {
            metadata: ObjectMeta {
                uid: Some("uid".to_string()),
                resource_version: Some("9".to_string()),
                ..ObjectMeta::default()
            },
            ..Job::default()
        };
        let patch = cas_patch(&job, vec![("/spec/suspend".to_string(), json!(false))]).unwrap();
        let value = serde_json::to_value(patch).unwrap();
        assert_eq!(value[0]["op"], "test");
        assert_eq!(value[0]["path"], "/metadata/uid");
    }

    #[test]
    fn session_requires_egress() {
        let mut spec = TaskSpec::new(context().attempt, "session:latest");
        spec.session = true;
        let mut config = test_config();
        config.s3_cidrs.clear();
        assert!(validate_spec(&context(), &spec, &config).is_err());
        config.s3_cidrs.push("10.0.0.0/24".to_string());
        assert!(validate_spec(&context(), &spec, &config).is_ok());
        config.s3_cidrs.clear();
        spec.security.network = aruna_core::compute::NetworkAccess::Open;
        assert!(validate_spec(&context(), &spec, &config).is_ok());
    }

    #[test]
    fn validates_helper_digest() {
        let config = KubernetesConfig {
            namespace: "compute".to_string(),
            storage_class: "csi".to_string(),
            helper_image: "helper:latest".to_string(),
            pull_deadline: Duration::from_secs(30),
            s3_cidrs: Vec::new(),
            s3_port: 443,
            s3_mount_driver: None,
            ..Default::default()
        };
        assert!(validate_config(&config).is_err());
    }

    #[tokio::test]
    async fn accepts_task_images() {
        let backend = KubernetesBackend {
            client: fake_client(|_, _| (404, status_json(404))),
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };
        let cancel = CancellationToken::new();

        for image in [
            "registry.example/task:latest",
            "registry.example/task@sha256:0000000000000000000000000000000000000000000000000000000000000000",
        ] {
            let resolved = backend.resolve_image(image, &cancel).await.unwrap();
            let context = context();
            let spec = TaskSpec::new(context.attempt.clone(), resolved.clone());

            assert_eq!(resolved, image);
            assert!(validate_spec(&context, &spec, &backend.config).is_ok());
        }
    }

    #[test]
    fn selector_is_stable() {
        assert_eq!(
            attempt_selector(&context()),
            "aruna-engine.org/job-id=job,aruna-engine.org/attempt=1"
        );
    }

    #[test]
    fn rejects_disabled_mount() {
        // A disabled backend must refuse S3Mount specs before submission.
        let context = context();
        let mut spec = TaskSpec::new(context.attempt.clone(), "registry.example/task:latest");
        spec.staging_mode = StagingMode::S3Mount;
        assert!(matches!(
            validate_spec(&context, &spec, &test_config()),
            Err(BackendError::InvalidSpec(_))
        ));
    }

    #[tokio::test]
    async fn gates_driver_check() {
        // Health probes the CSIDriver only when the S3-mount driver is set.
        fn probe_client(seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>) -> Client {
            fake_client(move |method, path| {
                seen.lock().expect("record request").push(path.to_string());
                if method == "POST" {
                    return (
                        200,
                        json!({
                            "apiVersion":"authorization.k8s.io/v1",
                            "kind":"SelfSubjectAccessReview",
                            "status":{"allowed":true}
                        }),
                    );
                }
                if path.contains("storageclasses") {
                    return (
                        200,
                        json!({
                            "apiVersion":"storage.k8s.io/v1","kind":"StorageClass",
                            "metadata":{"name":"csi"},"provisioner":"driver"
                        }),
                    );
                }
                if path.contains("csidrivers") {
                    return (
                        200,
                        json!({
                            "apiVersion":"storage.k8s.io/v1","kind":"CSIDriver",
                            "metadata":{"name":"driver"},"spec":{}
                        }),
                    );
                }
                if path.contains("serviceaccounts") {
                    return (
                        200,
                        json!({
                            "apiVersion":"v1","kind":"ServiceAccount",
                            "metadata":{"name":crate::executor::config::DEFAULT_WORKLOAD_SA}
                        }),
                    );
                }
                (
                    200,
                    json!({
                        "apiVersion":"v1","kind":"Namespace","metadata":{"name":"compute"}
                    }),
                )
            })
        }

        let disabled = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let backend = KubernetesBackend {
            client: probe_client(disabled.clone()),
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };
        backend.health().await.unwrap();
        assert!(
            !disabled
                .lock()
                .expect("read requests")
                .iter()
                .any(|path| path.contains("csidrivers"))
        );

        let enabled = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut config = test_config();
        config.s3_mount_driver = Some("s3.csi.scality.com".to_string());
        let backend = KubernetesBackend {
            client: probe_client(enabled.clone()),
            config,
            policies: Vec::new(),
            server: String::new(),
        };
        backend.health().await.unwrap();
        assert!(
            enabled
                .lock()
                .expect("read requests")
                .iter()
                .any(|path| path.contains("csidrivers"))
        );
    }

    #[tokio::test]
    async fn advertises_session_egress() {
        // Without S3 CIDRs an isolated session is refused at submit, so the
        // node must not advertise one the planner could still pick.
        let backend = KubernetesBackend {
            client: fake_client(|_, _| (200, json!({}))),
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };
        assert!(!backend.capabilities().session);

        let mut config = test_config();
        config.s3_cidrs.push("10.0.0.0/8".to_string());
        let backend = KubernetesBackend {
            client: fake_client(|_, _| (200, json!({}))),
            config,
            policies: Vec::new(),
            server: String::new(),
        };
        assert!(backend.capabilities().session);
    }

    #[tokio::test]
    async fn applies_startup_policies() {
        // A pod keeps the policy it started with, so an upgraded node must
        // patch both of them before it serves an already running session.
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = seen.clone();
        let client = fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record requests")
                .push(format!("{method} {path}"));
            (
                200,
                json!({
                    "apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy",
                    "metadata":{"name":"aruna-compute-deny","namespace":"compute"}
                }),
            )
        });
        let mut config = test_config();
        config.s3_cidrs.push("10.0.0.0/8".to_string());
        let backend = KubernetesBackend {
            client,
            config,
            policies: Vec::new(),
            server: String::new(),
        };

        backend.apply_network().await.expect("the policies apply");

        let seen = seen.lock().expect("read requests").clone();
        let patched: Vec<&String> = seen
            .iter()
            .filter(|entry| entry.starts_with("PATCH"))
            .collect();
        assert_eq!(patched.len(), 2);
        assert!(
            patched
                .iter()
                .all(|entry| entry.contains("networkpolicies"))
        );
        assert!(patched[1].contains("aruna-compute-s3"));
    }

    #[tokio::test]
    async fn patches_policy_manifest() {
        // The kind comes from discovery, so the apply must reach the plural
        // path of the operator's own kind in the compute namespace.
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = seen.clone();
        let client = fake_client(move |method, path| {
            recorder
                .lock()
                .expect("record requests")
                .push(format!("{method} {path}"));
            if path == "/apis/cilium.io/v2" {
                return (
                    200,
                    json!({
                        "kind":"APIResourceList","apiVersion":"v1",
                        "groupVersion":"cilium.io/v2",
                        "resources":[{
                            "name":"ciliumnetworkpolicies",
                            "singularName":"ciliumnetworkpolicy",
                            "namespaced":true,"kind":"CiliumNetworkPolicy",
                            "verbs":["create","get","patch"]
                        }]
                    }),
                );
            }
            (
                200,
                json!({
                    "apiVersion":"cilium.io/v2","kind":"CiliumNetworkPolicy",
                    "metadata":{"name":"s3-ingress","namespace":"compute"}
                }),
            )
        });
        let object = serde_json::from_value(json!({
            "apiVersion":"cilium.io/v2","kind":"CiliumNetworkPolicy",
            "metadata":{"name":"s3-ingress","namespace":"compute"}
        }))
        .expect("build the manifest");
        let backend = KubernetesBackend {
            client,
            config: test_config(),
            policies: vec![PolicyManifest {
                source: std::path::PathBuf::from("policies.yaml"),
                object,
            }],
            server: String::new(),
        };

        backend
            .apply_manifests()
            .await
            .expect("the manifest applies");

        let seen = seen.lock().expect("read requests").clone();
        assert!(seen.iter().any(|entry| entry
            == "PATCH /apis/cilium.io/v2/namespaces/compute/ciliumnetworkpolicies/s3-ingress"));
    }

    const POD_START: &str = "2027-01-01T00:00:00Z";

    fn probe_now(after: i64) -> Timestamp {
        let start: Timestamp = POD_START.parse().expect("parse pod start");
        Timestamp::from_second(start.as_second() + after).expect("build probe time")
    }

    fn task_pod(state: Value, started: &str) -> Pod {
        serde_json::from_value(json!({
            "apiVersion":"v1","kind":"Pod",
            "metadata":{
                "name":"task-pod","namespace":"compute","uid":"pod-uid",
                "labels":{ROLE_LABEL:"task"}
            },
            "status":{
                "phase":"Pending","startTime":started,
                "containerStatuses":[{
                    "name":"task","image":"registry.example/task:1","imageID":"",
                    "ready":false,"restartCount":0,"state":state
                }]
            }
        }))
        .expect("build task pod")
    }

    fn waiting_pod(reason: &str, started: &str) -> Pod {
        task_pod(
            json!({"waiting":{"reason":reason,"message":"pull access failed"}}),
            started,
        )
    }

    #[test]
    fn fails_invalid_image() {
        // A malformed reference is permanent, so the deadline must not apply.
        let pod = waiting_pod("InvalidImageName", POD_START);
        let reason = pod_stuck_reason(&pod, Duration::from_secs(300), probe_now(1))
            .expect("reject invalid image");
        assert!(reason.contains("InvalidImageName"), "{reason}");
    }

    #[test]
    fn fails_refused_pull() {
        // A registry refusal is final, so a single try already ends the attempt.
        let pod = task_pod(
            json!({"waiting":{"reason":"ErrImagePull","message":
                "failed to authorize: unexpected status from GET request: 403 Forbidden"}}),
            POD_START,
        );
        let reason = pod_stuck_reason(&pod, Duration::from_secs(300), probe_now(1))
            .expect("reject refused pull");
        assert!(reason.contains("403 Forbidden"), "{reason}");
        let pod = task_pod(
            json!({"waiting":{"reason":"ErrImagePull","message":"rpc error: manifest unknown"}}),
            POD_START,
        );
        assert!(pod_stuck_reason(&pod, Duration::from_secs(300), probe_now(1)).is_some());
    }

    // The parsing fixture table: only the published refusal texts refuse an
    // attempt. Every unknown message, missing message, or non-pull reason stays
    // retryable instead of being inferred into a failure.
    #[test]
    fn classifies_registry_refusals() {
        let fixtures = [
            ("ErrImagePull", "401 Unauthorized", true),
            ("ErrImagePull", "403 Forbidden", true),
            ("ErrImagePull", "404 Not Found", true),
            ("ErrImagePull", "manifest unknown", true),
            ("ErrImagePull", "name unknown", true),
            ("ErrImagePull", "pull access denied", true),
            ("ErrImagePull", "repository does not exist", true),
            ("ImagePullBackOff", "401 unauthorized", true),
            ("ErrImagePull", "connection reset by peer", false),
            ("ErrImagePull", "i/o timeout", false),
            ("ErrImagePull", "", false),
            ("InvalidImageName", "401 Unauthorized", false),
            ("CreateContainerError", "403 Forbidden", false),
        ];
        for (reason, message, refused) in fixtures {
            assert_eq!(
                pull_refused(reason, Some(message)),
                refused,
                "{reason}: {message}"
            );
        }
        assert!(!pull_refused("ErrImagePull", None));
    }

    #[test]
    fn waits_pull_backoff() {
        // A registry blip inside the deadline must stay Running.
        let pod = waiting_pod("ImagePullBackOff", POD_START);
        assert_eq!(
            pod_stuck_reason(&pod, Duration::from_secs(30), probe_now(5)),
            None
        );
    }

    #[test]
    fn fails_stalled_pull() {
        // Only a reason implying repeated failures may end the attempt, and
        // then only past the deadline.
        for reason in [
            "ImagePullBackOff",
            "CreateContainerConfigError",
            "CreateContainerError",
        ] {
            let pod = waiting_pod(reason, POD_START);
            let stuck = pod_stuck_reason(&pod, Duration::from_secs(30), probe_now(120))
                .expect("reject stalled pull");
            assert!(stuck.contains(reason), "{stuck}");
            assert!(stuck.contains("pull access failed"), "{stuck}");
        }
    }

    #[test]
    fn waits_single_pull() {
        // The deadline starts at the Pod, so scheduling and volume attach time
        // count against it; one observed ErrImagePull is not repeated failure.
        let pod = waiting_pod("ErrImagePull", POD_START);
        assert_eq!(
            pod_stuck_reason(&pod, Duration::from_secs(30), probe_now(9_000)),
            None
        );
    }

    #[test]
    fn ignores_running_pod() {
        let pod = task_pod(json!({"running":{"startedAt":POD_START}}), POD_START);
        assert_eq!(
            pod_stuck_reason(&pod, Duration::from_secs(30), probe_now(9_000)),
            None
        );
        assert!(task_started(&pod));
    }

    #[test]
    fn keeps_exit_detail() {
        // Reason and message join plainly, and only the end of a long message
        // survives because that is where the failure shows.
        let terminated = |state: Value| -> Option<String> {
            let pod = task_pod(json!({ "terminated": state }), POD_START);
            let state = task_state(&pod).and_then(|state| state.terminated.clone());
            termination_detail(&state.expect("terminated state"))
        };

        assert_eq!(
            terminated(json!({"exitCode":2,"reason":"Error","message":" boom\n"})),
            Some("Error: boom".to_string())
        );
        assert_eq!(
            terminated(json!({"exitCode":2,"reason":"OOMKilled"})),
            Some("OOMKilled".to_string())
        );
        assert_eq!(terminated(json!({"exitCode":2})), None);
        assert_eq!(terminated(json!({"exitCode":2,"message":"  "})), None);

        let long = terminated(json!({"exitCode":2,"message":"a".repeat(4096) + "end"}))
            .expect("bounded detail");
        assert_eq!(long.len(), MAX_TERMINATION_DETAIL);
        assert!(long.ends_with("end"), "{long}");
    }

    #[test]
    fn maps_job_times() {
        // Without these the task log has no duration and the walltime cap has
        // no anchor.
        let job: Job = serde_json::from_value(json!({
            "apiVersion":"batch/v1","kind":"Job",
            "metadata":{"name":"aruna-job-a1","namespace":"compute","uid":"job-uid"},
            "status":{
                "startTime":POD_START,
                "completionTime":"2027-01-01T00:01:00Z",
                "conditions":[{"type":"Complete","status":"True"}]
            }
        }))
        .expect("build job");

        let status = job_status(&job);

        assert_eq!(status.phase, AttemptPhase::Exited { code: 0 });
        assert_eq!(
            status.started_at_ms,
            u64::try_from(probe_now(0).as_millisecond()).ok()
        );
        assert_eq!(
            status.finished_at_ms,
            u64::try_from(probe_now(60).as_millisecond()).ok()
        );
    }

    #[tokio::test]
    async fn prefers_pod_start() {
        // The Job publishes startTime only once its controller processed it, so
        // the running container is the earlier evidence.
        let client = fake_client(|method, path| match (method, path) {
            ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                let mut job = job_json("running");
                job["status"] = json!({"active": 1, "ready": 1});
                (200, job)
            }
            ("GET", "/api/v1/namespaces/compute/pods") => {
                let pod = task_pod(json!({"running":{"startedAt":POD_START}}), POD_START);
                (
                    200,
                    json!({
                        "apiVersion":"v1","kind":"PodList","metadata":{},
                        "items":[serde_json::to_value(pod).expect("encode running pod")]
                    }),
                )
            }
            _ => (404, status_json(404)),
        });
        let backend = KubernetesBackend {
            client,
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };

        let status = backend.status(&context()).await.unwrap();

        assert_eq!(status.phase, AttemptPhase::Running);
        assert_eq!(
            status.started_at_ms,
            u64::try_from(probe_now(0).as_millisecond()).ok()
        );
    }

    fn stuck_list() -> Value {
        let pod = waiting_pod("ImagePullBackOff", "2020-01-01T00:00:00Z");
        json!({
            "apiVersion":"v1","kind":"PodList","metadata":{},
            "items":[serde_json::to_value(pod).expect("encode stuck pod")]
        })
    }

    fn stuck_client() -> Client {
        fake_client(|method, path| match (method, path) {
            ("GET", "/apis/batch/v1/namespaces/compute/jobs/aruna-job-a1") => {
                (200, job_json("running"))
            }
            ("GET", "/api/v1/namespaces/compute/pods") => (200, stuck_list()),
            _ => (404, status_json(404)),
        })
    }

    #[tokio::test]
    async fn status_fails_stuck() {
        // The Job stays active forever, so the stuck Pod must drive the phase.
        let backend = KubernetesBackend {
            client: stuck_client(),
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };

        let status = backend.status(&context()).await.unwrap();

        match status.phase {
            AttemptPhase::SystemError { reason } => {
                assert!(reason.contains("ImagePullBackOff"), "{reason}");
            }
            other => panic!("unexpected phase: {other:?}"),
        }
    }

    #[tokio::test]
    async fn skips_unstarted_logs() {
        // Terminal handling parks the job when log capture errors, so a Pod
        // that never started must report empty logs instead of failing.
        let backend = KubernetesBackend {
            client: stuck_client(),
            config: test_config(),
            policies: Vec::new(),
            server: String::new(),
        };

        let tails = backend
            .fetch_logs(&context(), &LogLimits::default())
            .await
            .unwrap();

        assert!(tails.stdout.is_empty());
        assert_eq!(tails.stdout_total, 0);
    }

    async fn drain_stream(
        mut rx: mpsc::Receiver<Result<Bytes, BackendError>>,
    ) -> Vec<Result<Bytes, BackendError>> {
        let mut items = Vec::new();
        while let Some(item) = rx.recv().await {
            items.push(item);
        }
        items
    }

    fn exec(bytes: &[u8], status: Result<(), BackendError>) -> (RangeBody, ExecJoin) {
        let reader: RangeBody = Box::pin(std::io::Cursor::new(bytes.to_vec()));
        (reader, Box::pin(std::future::ready(status)))
    }

    fn dropped() -> Result<(), BackendError> {
        Err(BackendError::Api("websocket reset".to_string()))
    }

    // A stream cut mid-range resumes at the last received byte instead of failing.
    #[tokio::test]
    async fn resumes_dropped_range() {
        let (tx, rx) = mpsc::channel(4);
        let opened = std::sync::Mutex::new(Vec::new());
        let open = |range| {
            opened.lock().unwrap().push(range);
            let (reader, join) = exec(b"defghij", Ok(()));
            std::future::ready(Ok((10, reader, join)))
        };

        let streamed = stream_ranges("/out/data", 10, exec(b"abc", dropped()), open, tx);
        let (_, items) = tokio::join!(streamed, drain_stream(rx));

        let bytes: Vec<u8> = items
            .into_iter()
            .flat_map(|item| item.expect("no range may fail").to_vec())
            .collect();
        assert_eq!(bytes, b"abcdefghij");
        assert_eq!(*opened.lock().unwrap(), vec![(3, 7)]);
    }

    // A link that drops every few bytes still finishes: each resume keeps the range end and
    // asks only for the rest, and a try that moved bytes is not a failed try.
    #[tokio::test]
    async fn finishes_dropping_range() {
        let size = FETCH_RANGE_BYTES + 6;
        let (tx, mut rx) = mpsc::channel(4);
        let opened = std::sync::Mutex::new(Vec::new());
        let open = |(offset, length): (u64, u64)| {
            opened.lock().unwrap().push((offset, length));
            let tail = offset + length == size;
            // A third of a range at most per exec, and never past what was asked.
            let sent = length.min(FETCH_RANGE_BYTES / 3 + 1);
            let (reader, join) = match sent == length && tail {
                true => exec(&vec![1; sent as usize], Ok(())),
                false => exec(&vec![1; sent as usize], dropped()),
            };
            std::future::ready(Ok((size, reader, join)))
        };
        let first = exec(&vec![1; (FETCH_RANGE_BYTES / 3) as usize], dropped());

        let streamed = stream_ranges("/out/data", size, first, open, tx);
        let counted = async {
            let mut total = 0;
            while let Some(item) = rx.recv().await {
                total += item.expect("no range may fail").len() as u64;
            }
            total
        };
        let (_, total) = tokio::join!(streamed, counted);

        assert_eq!(total, size);
        let opened = opened.lock().unwrap();
        assert!(opened.iter().all(|(offset, length)| {
            offset + length == FETCH_RANGE_BYTES || offset + length == size
        }));
    }

    // A range that keeps dropping ends the output with its cause after bounded tries.
    #[tokio::test]
    async fn bounds_range_retries() {
        let (tx, rx) = mpsc::channel(4);
        let opened = std::sync::atomic::AtomicU32::new(0);
        let open = |_| {
            opened.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let (reader, join) = exec(b"", dropped());
            std::future::ready(Ok((10, reader, join)))
        };

        let streamed = stream_ranges("/out/data", 10, exec(b"ab", dropped()), open, tx);
        let (_, items) = tokio::join!(streamed, drain_stream(rx));

        // The first exec moved two bytes, so only the five empty resumes count.
        assert_eq!(opened.into_inner(), RANGE_TRIES);
        match items
            .last()
            .unwrap()
            .as_ref()
            .expect_err("the output must fail")
        {
            BackendError::Api(message) => assert_eq!(
                message,
                "output /out/data failed at byte 2 after 5 tries: backend api error: websocket reset"
            ),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    // A file that changes between ranges must not be stitched together.
    #[tokio::test]
    async fn rejects_changed_size() {
        let (tx, rx) = mpsc::channel(4);
        let open = |_| {
            let (reader, join) = exec(b"cdefghijkl", Ok(()));
            std::future::ready(Ok((12, reader, join)))
        };

        let streamed = stream_ranges("/out/data", 10, exec(b"ab", dropped()), open, tx);
        let (_, items) = tokio::join!(streamed, drain_stream(rx));

        assert!(matches!(
            items.last().unwrap(),
            Err(BackendError::Conflict(message)) if message.contains("changed from 10 to 12")
        ));
    }

    // A size that never arrives in full is a transport failure: the exec status holds
    // the real cause.
    #[tokio::test]
    async fn torn_size_joins() {
        let (mut reader, join) = exec(&[0, 0, 0], dropped());

        let Err(error) = read_size(&mut reader, join).await else {
            panic!("a short size must fail");
        };
        assert!(matches!(&error, BackendError::Api(message) if message == "websocket reset"));

        // An older helper answers with a tar header, whose path is no size.
        let (mut reader, join) = exec(b"out/data\0\0\0\0", Ok(()));
        let Err(error) = read_size(&mut reader, join).await else {
            panic!("a tar header must not pass as a size");
        };
        assert!(matches!(error, BackendError::InvalidSpec(_)));
    }

    #[test]
    fn checks_pod_uid() {
        let pod = |uid: Option<&str>, phase: &str| Pod {
            metadata: ObjectMeta {
                uid: uid.map(str::to_owned),
                ..Default::default()
            },
            status: Some(k8s_openapi::api::core::v1::PodStatus {
                phase: Some(phase.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };

        assert!(pod_settled(None, Some("uid-1")));
        assert!(pod_settled(
            Some(&pod(Some("uid-2"), "Running")),
            Some("uid-1")
        ));
        assert!(!pod_settled(
            Some(&pod(Some("uid-1"), "Pending")),
            Some("uid-1")
        ));
        assert!(pod_settled(
            Some(&pod(Some("uid-1"), "Running")),
            Some("uid-1")
        ));
        assert!(!same_pod_uid(&pod(Some("uid-2"), "Running"), Some("uid-1")));
        assert!(same_pod_uid(&pod(Some("uid-1"), "Running"), Some("uid-1")));
    }
}

fn same_pod_uid(pod: &Pod, uid: Option<&str>) -> bool {
    uid.is_none_or(|expected| pod.metadata.uid.as_deref() == Some(expected))
}

fn pod_settled(pod: Option<&Pod>, uid: Option<&str>) -> bool {
    let Some(pod) = pod else {
        return true;
    };
    if !same_pod_uid(pod, uid) {
        return true;
    }
    let phase = pod
        .status
        .as_ref()
        .and_then(|status| status.phase.as_deref());
    matches!(phase, Some("Running" | "Failed" | "Succeeded"))
}
