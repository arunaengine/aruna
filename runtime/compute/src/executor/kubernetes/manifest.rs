//! Builds the Kubernetes objects an attempt needs, from Job to volumes and policies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use aruna_core::compute::{
    BackendError, CACHE_MANIFEST_KEY, FenceContext, GrantedResources, NetworkAccess, SessionMount,
    StagingMode, TaskSpec, normalize_container_path,
};
use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::api::core::v1::{ConfigMap, PersistentVolume, PersistentVolumeClaim, Pod, Secret};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use kube::api::DynamicObject;
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{
    COORDINATOR_PREFIX, EPOCH_ANNOTATION, GENERATION_ANNOTATION, OWNER_ANNOTATION, ROLE_LABEL,
    STATE_ANNOTATION,
};
use crate::executor::config::{KubedalCache, KubernetesConfig};
use crate::executor::staging::StageLayout;
use crate::executor::{digest_pinned, enforced_limit};

#[path = "csi.rs"]
pub mod csi;

pub const WORKSPACE_PATH: &str = "/workspace";
pub const MARKER_PATH: &str = "/aruna-marker/marker";
pub const SENTINEL_PATH: &str = "/workspace/.aruna-stage";
pub const TASK_SENTINEL: &str = "/aruna-workspace/.aruna-stage";
pub const HELPER_PATH: &str = "/aruna-compute-helper";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageMarker {
    pub job_uid: String,
    pub attempt_epoch: u64,
    pub controller_generation: u64,
    pub layout_digest: String,
}

pub fn job_manifest(
    context: &FenceContext,
    spec: &TaskSpec,
    config: &KubernetesConfig,
    layout: &StageLayout,
) -> Result<Job, BackendError> {
    let name = context.attempt.external_name();
    let mut labels = labels(context, "task");
    labels.insert(
        "aruna-engine.org/network".to_string(),
        match spec.security.network {
            NetworkAccess::Isolated if spec.reaches_s3() => "s3",
            NetworkAccess::Isolated => "none",
            NetworkAccess::S3Only => "s3",
            NetworkAccess::Open => "task",
        }
        .to_string(),
    );
    let mut annotations = annotations(context, "active", layout, spec)?;
    if let Some(owner) = config.owner_node.as_ref()
        && context.attempt.job_id.starts_with(COORDINATOR_PREFIX)
    {
        annotations.insert(OWNER_ANNOTATION.to_string(), owner.clone());
    }
    let mut volumes = Vec::new();
    let mut mounts = Vec::new();
    let mut init = Vec::new();
    let mut env_from = Vec::new();
    // A worker's NFS identity covers every pod on it, so the pod must prove its isolation.
    let mut nfs = false;
    if needs_workspace(spec) {
        volumes.extend([
            json!({"name":"workspace","persistentVolumeClaim":{"claimName":workspace_name(&name)}}),
            json!({"name":"marker","configMap":{"name":marker_name(&name)}}),
            json!({"name":"tools","emptyDir":{}}),
        ]);
        // Copied inputs come from the workspace. An output folder shows its own without a mount, so
        // that a task may replace them, unless the scratch or session folder hides them.
        let scratch = layout.scratch_path(spec)?;
        let data = session_mount(spec, config).map(|mount| Path::new(&mount.path));
        let hidden = |path: &Path| {
            (scratch.as_deref().into_iter().chain(data)).any(|over| path.starts_with(over))
        };
        let shown = |path: &Path| {
            !hidden(path) && (layout.output_parents.iter()).any(|out| path.starts_with(out))
        };
        for input in layout.files.iter().filter(|input| !shown(&input.path)) {
            mounts.push(json!({
                "name":"workspace",
                "mountPath":input.path,
                "subPath":relative_path(&input.path)?,
                "readOnly":true
            }));
        }
        for output in &layout.output_parents {
            mounts.push(json!({
                "name":"workspace",
                "mountPath":output,
                "subPath":relative_path(output)?,
                "readOnly":false
            }));
        }
        mounts.extend([
            json!({"name":"workspace","mountPath":"/aruna-workspace","readOnly":true}),
            json!({"name":"marker","mountPath":"/aruna-marker","readOnly":true}),
            json!({"name":"tools","mountPath":"/aruna-tools","readOnly":true}),
        ]);
        init.push(json!({
            "name":"stage-gate",
            "image":config.helper_image,
            "imagePullPolicy":"IfNotPresent",
            "command":[HELPER_PATH],
            "args":["probe","--install","/tools/probe","--marker",MARKER_PATH,"--sentinel",SENTINEL_PATH],
            "securityContext":container_security(true),
            "volumeMounts":[
                {"name":"workspace","mountPath":WORKSPACE_PATH,"readOnly":true},
                {"name":"marker","mountPath":"/aruna-marker","readOnly":true},
                {"name":"tools","mountPath":"/tools"}
            ]
        }));
    }
    if spec.staging_mode == StagingMode::S3Mount {
        let mut buckets = mount_buckets(layout);
        let share = csi::input_source(config, spec, &spec.attempt.job_id, &buckets)?;
        if let Some(source) = share.filter(|_| !layout.mounts.is_empty()) {
            let volume = csi::share_input_name(&name);
            nfs |= matches!(source, csi::ShareSource::Nfs { .. });
            volumes.push(json!({"name":volume,"persistentVolumeClaim":{"claimName":volume}}));
            for input in &layout.mounts {
                mounts.push(json!({
                    "name":volume,
                    "mountPath":input.path,
                    "subPath":input.key,
                    "readOnly":true
                }));
            }
            buckets.clear();
        }
        for (index, bucket) in buckets.iter().enumerate() {
            let inputs = layout.mounts.iter().filter(|input| &input.bucket == bucket);
            let (cached, streamed): (Vec<_>, Vec<_>) =
                inputs.partition(|input| input.cached && cache_of(config).is_some());
            // Cached inputs come from a KubeDAL file list that the worker keeps between runs.
            if let (Some(kubedal), false) = (&config.kubedal, cached.is_empty()) {
                let volume = cache_name(&name, index);
                volumes.push(json!({"name":volume,"csi":{
                    "driver":kubedal.driver,
                    "readOnly":true,
                    "volumeAttributes":{"dataNode":mount_name(&name,index),"manifest":CACHE_MANIFEST_KEY}
                }}));
                for input in &cached {
                    mounts.push(json!({
                        "name":volume,
                        "mountPath":input.path,
                        "subPath":input.key,
                        "readOnly":true
                    }));
                }
            }
            if streamed.is_empty() {
                continue;
            }
            // KubeDAL reads its endpoint and credential from the run's own DataNode.
            let source = match &config.kubedal {
                Some(kubedal) => json!({"csi":{
                    "driver":kubedal.driver,
                    "readOnly":true,
                    "volumeAttributes":{"dataNode":mount_name(&name,index),"mount":"fuse-read-only"}
                }}),
                None => json!({"persistentVolumeClaim":{"claimName":mount_name(&name,index)}}),
            };
            let mut volume = json!({"name":mount_name(&name,index)});
            if let (Some(volume), Some(source)) = (volume.as_object_mut(), source.as_object()) {
                volume.extend(source.clone());
            }
            volumes.push(volume);
            for input in streamed {
                mounts.push(json!({
                    "name":mount_name(&name,index),
                    "mountPath":input.path,
                    "subPath":input.key,
                    "readOnly":true
                }));
            }
        }
    }
    if spec.staging_mode == StagingMode::DirectS3 || spec.reaches_s3() || !spec.vault_env.is_empty()
    {
        env_from.push(json!({"secretRef":{"name":secret_name(&name)}}));
    }
    // Tools write caches relative to the working directory, so the non-root
    // task gets a writable one that read-only inputs nest beneath.
    if let Some(scratch) = layout.scratch_path(spec)? {
        let empty_dir = match spec.resources.disk_bytes {
            Some(bytes) => json!({"sizeLimit":bytes.to_string()}),
            None => json!({}),
        };
        volumes.push(json!({"name":"scratch","emptyDir":empty_dir}));
        mounts.push(json!({"name":"scratch","mountPath":scratch}));
    }
    // The data mount nests inside the scratch directory, so it comes after it.
    if let Some(mount) = session_mount(spec, config) {
        let path = normalize_container_path(&mount.path).map_err(BackendError::InvalidSpec)?;
        let bucket = spec
            .workspace
            .as_ref()
            .map(|workspace| &workspace.bucket_name);
        let share = bucket
            .map(|bucket| csi::session_source(config, spec, bucket, mount))
            .transpose()?
            .flatten();
        let volume = match share {
            Some(_) => csi::share_data_name(&name),
            None => data_name(&name),
        };
        // KubeDAL writes through the session's own DataNode, so the credential stays on this realm.
        volumes.push(match (&share, &config.kubedal) {
            (Some(source), _) => {
                nfs |= matches!(source, csi::ShareSource::Nfs { .. });
                json!({"name":volume,"persistentVolumeClaim":{"claimName":volume}})
            }
            (None, Some(kubedal)) => {
                let mut attributes = json!({"dataNode":volume,"mount":"fuse-read-write"});
                if !mount.prefix.is_empty() {
                    attributes["path"] = json!(mount.prefix);
                }
                json!({"name":volume,"csi":{
                    "driver":kubedal.driver,
                    "readOnly":false,
                    "volumeAttributes":attributes
                }})
            }
            (None, None) => json!({"name":volume,"persistentVolumeClaim":{"claimName":volume}}),
        });
        mounts.push(json!({
            "name":volume,
            "mountPath":path,
            "readOnly":false
        }));
    }
    // The credential Secret rides `envFrom`, which any inline entry of the same
    // name would shadow, so the stored secret always wins here too.
    let mut env = spec
        .env
        .iter()
        .filter(|(name, _)| {
            !spec.secret_env.contains_key(*name) && !spec.vault_env.contains_key(*name)
        })
        .map(|(name, value)| json!({"name":name,"value":value}))
        .collect::<Vec<_>>();
    env.push(json!({"name":"ARUNA_JOB_ID","value":spec.attempt.job_id}));
    if let Some(workspace) = &spec.workspace {
        env.extend([
            json!({"name":"AWS_ENDPOINT_URL","value":workspace.s3_endpoint}),
            json!({"name":"AWS_REGION","value":workspace.region}),
            json!({"name":"ARUNA_WORKSPACE_BUCKET","value":workspace.bucket_name}),
        ]);
    }
    let startup_probe = needs_workspace(spec).then(|| {
        json!({
            "exec":{"command":["/aruna-tools/probe","probe","--marker",MARKER_PATH,"--sentinel",TASK_SENTINEL]},
            "failureThreshold":3,
            "periodSeconds":2,
            "timeoutSeconds":2
        })
    });
    // Tags can move between attempts, so Kubernetes must pull them every time.
    let image_pull_policy = if digest_pinned(&spec.image) {
        "IfNotPresent"
    } else {
        "Always"
    };
    let container = json!({
        "name":"task",
        "image":spec.image,
        "imagePullPolicy":image_pull_policy,
        "command":spec.entrypoint,
        "args":if spec.command.is_empty() { None::<Vec<String>> } else { Some(spec.command.clone()) },
        "workingDir":spec.workdir,
        "env":env,
        "envFrom":env_from,
        "resources":resource_limits(spec, config)?,
        "securityContext":container_security(spec.security.read_only_rootfs),
        "startupProbe":startup_probe,
        // When the container writes no termination log, Kubernetes reports its
        // last log lines as the terminated message of a non-zero exit.
        "terminationMessagePolicy":"FallbackToLogsOnError",
        "volumeMounts":mounts
    });
    let deadline = deadline_secs(spec);
    let job: Job = serde_json::from_value(json!({
        "apiVersion":"batch/v1",
        "kind":"Job",
        "metadata":{
            "name":name,
            "namespace":config.namespace,
            "labels":labels,
            "annotations":annotations,
            "finalizers":["aruna-engine.org/attempt-protection"]
        },
        "spec":{
            "suspend":true,
            "backoffLimit":0,
            "completions":1,
            "parallelism":1,
            "activeDeadlineSeconds":deadline,
            "template":{
                "metadata":{"labels":labels},
                "spec":{
                    "restartPolicy":"Never",
                    "serviceAccountName":config.service_account,
                    "automountServiceAccountToken":false,
                    "nodeSelector":node_selector(config),
                    "affinity":cache_affinity(config, layout),
                    "securityContext":pod_security(),
                    "initContainers":init,
                    "containers":[container],
                    "volumes":volumes
                }
            }
        }
    }))
    .map_err(manifest_error)?;
    if nfs {
        let pod = job
            .spec
            .as_ref()
            .and_then(|spec| spec.template.spec.as_ref());
        let pod = pod.ok_or_else(|| BackendError::Api("task Job has no pod".to_string()))?;
        csi::check_isolation(pod)?;
    }
    Ok(job)
}

pub fn pvc_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    bytes: u64,
) -> Result<PersistentVolumeClaim, BackendError> {
    serde_json::from_value(json!({
        "apiVersion":"v1",
        "kind":"PersistentVolumeClaim",
        "metadata":{
            "name":workspace_name(&context.attempt.external_name()),
            "namespace":config.namespace,
            "labels":labels(context,"workspace"),
            "annotations":annotations_base(context,"active")
        },
        "spec":{
            "accessModes":["ReadWriteOncePod"],
            "storageClassName":config.storage_class,
            "resources":{"requests":{"storage":bytes.to_string()}}
        }
    }))
    .map_err(manifest_error)
}

pub fn mount_pv_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    index: usize,
    bucket: &str,
) -> Result<PersistentVolume, BackendError> {
    let name = mount_name(&context.attempt.external_name(), index);
    let options = ["file-mode=0444", "dir-mode=0555"];
    s3_pv_manifest(context, config, &name, bucket, &options, true)
}

/// The KubeDAL DataNode one mounted bucket reads through: this node's gateway, the bucket
/// and the run's own secret, read only. The run's labels and epoch let cleanup find it.
pub fn data_node_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    index: usize,
    bucket: &str,
) -> Result<serde_json::Value, BackendError> {
    let name = context.attempt.external_name();
    let node = mount_name(&name, index);
    kubedal_node(context, config, &node, &secret_name(&name), bucket, true)
}

/// The session's writable DataNode for its workspace bucket, named like its data volume.
/// It reads only the mount Secret: OpenDAL rejects the env Secret's AWS_* aliases as duplicates.
pub fn session_node_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    bucket: &str,
) -> Result<serde_json::Value, BackendError> {
    let name = context.attempt.external_name();
    let secret = mount_secret_name(&name);
    kubedal_node(context, config, &data_name(&name), &secret, bucket, false)
}

fn kubedal_node(
    context: &FenceContext,
    config: &KubernetesConfig,
    node: &str,
    secret: &str,
    bucket: &str,
    read_only: bool,
) -> Result<serde_json::Value, BackendError> {
    let kubedal = config.kubedal.as_ref().ok_or_else(|| {
        BackendError::InvalidSpec("KubeDAL mounts are disabled on this backend".to_string())
    })?;
    let mut spec = json!({
        "backend":"S3",
        "read_only":read_only,
        "secretRef":{"name":secret},
        "config":{
            "bucket":bucket,
            "endpoint":kubedal.endpoint,
            "region":kubedal.region
        }
    });
    // Runs share cached content by its digest; a session's writable node never caches.
    if let Some(cache) = kubedal.cache.as_ref().filter(|_| read_only) {
        spec["cacheScope"] = json!(cache.scope);
    }
    Ok(json!({
        "apiVersion":"kubedal.arunaengine.org/v1alpha1",
        "kind":"DataNode",
        "metadata":{
            "name":node,
            "namespace":config.namespace,
            "labels":labels(context,"s3-mount"),
            "annotations":annotations_base(context,"active")
        },
        "spec":spec
    }))
}

pub fn mount_pvc_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    index: usize,
) -> Result<PersistentVolumeClaim, BackendError> {
    s3_pvc_manifest(
        context,
        config,
        &mount_name(&context.attempt.external_name(), index),
    )
}

/// The session's writable view of the workspace bucket below `prefix`; an
/// empty prefix serves the whole bucket.
pub fn data_pv_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    bucket: &str,
    prefix: &str,
) -> Result<PersistentVolume, BackendError> {
    let name = data_name(&context.attempt.external_name());
    let prefix = format!("prefix={prefix}");
    let mut options = vec![
        "allow-delete",
        "allow-overwrite",
        "file-mode=0644",
        "dir-mode=0755",
    ];
    if prefix != "prefix=" {
        options.insert(0, prefix.as_str());
    }
    s3_pv_manifest(context, config, &name, bucket, &options, false)
}

pub fn data_pvc_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
) -> Result<PersistentVolumeClaim, BackendError> {
    s3_pvc_manifest(
        context,
        config,
        &data_name(&context.attempt.external_name()),
    )
}

fn s3_pv_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    name: &str,
    bucket: &str,
    options: &[&str],
    read_only: bool,
) -> Result<PersistentVolume, BackendError> {
    let driver = config.s3_mount_driver.as_deref().ok_or_else(|| {
        BackendError::InvalidSpec("S3 mounts are disabled on this backend".to_string())
    })?;
    let mut mount_options = vec!["uid=65534", "gid=65534", "allow-other"];
    mount_options.extend_from_slice(options);
    serde_json::from_value(json!({
        "apiVersion":"v1",
        "kind":"PersistentVolume",
        "metadata":{
            "name":name,
            "labels":labels(context,"s3-mount"),
            "annotations":annotations_base(context,"active")
        },
        "spec":{
            "capacity":{"storage":"1Gi"},
            "accessModes":["ReadWriteMany"],
            "persistentVolumeReclaimPolicy":"Retain",
            "storageClassName":"",
            "claimRef":{"namespace":config.namespace,"name":name},
            "mountOptions":mount_options,
            "csi":{
                "driver":driver,
                "volumeHandle":name,
                "readOnly":read_only,
                "volumeAttributes":{
                    "bucketName":bucket,
                    "authenticationSource":"secret"
                },
                "nodePublishSecretRef":{
                    "name":secret_name(&context.attempt.external_name()),
                    "namespace":config.namespace
                }
            }
        }
    }))
    .map_err(manifest_error)
}

fn s3_pvc_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    name: &str,
) -> Result<PersistentVolumeClaim, BackendError> {
    serde_json::from_value(json!({
        "apiVersion":"v1",
        "kind":"PersistentVolumeClaim",
        "metadata":{
            "name":name,
            "namespace":config.namespace,
            "labels":labels(context,"s3-mount"),
            "annotations":annotations_base(context,"active")
        },
        "spec":{
            "accessModes":["ReadWriteMany"],
            "storageClassName":"",
            "volumeName":name,
            "resources":{"requests":{"storage":"1Gi"}}
        }
    }))
    .map_err(manifest_error)
}

pub fn helper_pod(
    context: &FenceContext,
    config: &KubernetesConfig,
    role: &str,
) -> Result<Pod, BackendError> {
    let name = helper_name(&context.attempt.external_name(), role);
    serde_json::from_value(json!({
        "apiVersion":"v1",
        "kind":"Pod",
        "metadata":{
            "name":name,
            "namespace":config.namespace,
            "labels":labels(context,role),
            "annotations":annotations_base(context,"active")
        },
        "spec":{
            "restartPolicy":"Never",
            "serviceAccountName":config.service_account,
            "automountServiceAccountToken":false,
            "nodeSelector":node_selector(config),
            "securityContext":pod_security(),
            "containers":[{
                "name":"helper",
                "image":config.helper_image,
                "imagePullPolicy":"IfNotPresent",
                "command":[HELPER_PATH],
                "args":["probe","--hold"],
                "securityContext":container_security(true),
                "volumeMounts":[{"name":"workspace","mountPath":WORKSPACE_PATH}]
            }],
            "volumes":[{
                "name":"workspace",
                "persistentVolumeClaim":{"claimName":workspace_name(&context.attempt.external_name())}
            }]
        }
    }))
    .map_err(manifest_error)
}

pub fn marker_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    marker: &StageMarker,
) -> Result<ConfigMap, BackendError> {
    let value = serde_json::to_string(marker)
        .map_err(|error| BackendError::Api(format!("serialize stage marker: {error}")))?;
    serde_json::from_value(json!({
        "apiVersion":"v1",
        "kind":"ConfigMap",
        "metadata":{
            "name":marker_name(&context.attempt.external_name()),
            "namespace":config.namespace,
            "labels":labels(context,"marker"),
            "annotations":annotations_base(context,"active")
        },
        "data":{"marker":value}
    }))
    .map_err(manifest_error)
}

pub fn secret_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    spec: &TaskSpec,
) -> Result<Secret, BackendError> {
    // Released values ride the same Secret, never the pod spec.
    let mut values = (spec.secret_env.iter())
        .chain(&spec.vault_env)
        .map(|(key, value)| (key.clone(), value.expose().to_string()))
        .collect::<BTreeMap<_, _>>();
    // The CSI driver reads the data mount credential under its own key names.
    if session_mount(spec, config).is_some() {
        for (key, value) in mount_keys(spec) {
            values.entry(key).or_insert(value);
        }
    }
    credential_secret(
        context,
        config,
        &secret_name(&context.attempt.external_name()),
        values,
    )
}

/// The session DataNode's Secret: only the two S3 keys the mount needs, none of the task env.
pub fn mount_secret_manifest(
    context: &FenceContext,
    config: &KubernetesConfig,
    spec: &TaskSpec,
) -> Result<Secret, BackendError> {
    let name = mount_secret_name(&context.attempt.external_name());
    credential_secret(context, config, &name, mount_keys(spec))
}

fn mount_keys(spec: &TaskSpec) -> BTreeMap<String, String> {
    [
        ("AWS_ACCESS_KEY_ID", "access_key_id"),
        ("AWS_SECRET_ACCESS_KEY", "secret_access_key"),
    ]
    .into_iter()
    .filter_map(|(env, key)| {
        let value = spec.secret_env.get(env)?;
        Some((key.to_string(), value.expose().to_string()))
    })
    .collect()
}

fn credential_secret(
    context: &FenceContext,
    config: &KubernetesConfig,
    name: &str,
    values: BTreeMap<String, String>,
) -> Result<Secret, BackendError> {
    serde_json::from_value(json!({
        "apiVersion":"v1",
        "kind":"Secret",
        "metadata":{
            "name":name,
            "namespace":config.namespace,
            "labels":labels(context,"credentials"),
            "annotations":annotations_base(context,"active")
        },
        "type":"Opaque",
        "stringData":values
    }))
    .map_err(manifest_error)
}

pub fn network_policies(config: &KubernetesConfig) -> Result<Vec<NetworkPolicy>, BackendError> {
    let deny = serde_json::from_value(json!({
        "apiVersion":"networking.k8s.io/v1",
        "kind":"NetworkPolicy",
        "metadata":{"name":"aruna-compute-deny","namespace":config.namespace},
        "spec":{
            "podSelector":{"matchLabels":{"aruna-engine.org/network":"none"}},
            "policyTypes":["Ingress","Egress"],
            "ingress":[],
            "egress":[]
        }
    }))
    .map_err(manifest_error)?;
    let cidrs = config
        .s3_cidrs
        .iter()
        .map(|cidr| json!({"ipBlock":{"cidr":cidr}}))
        .collect::<Vec<_>>();
    if config.s3_cidrs.is_empty() {
        return Ok(vec![deny]);
    }
    let s3 = serde_json::from_value(json!({
        "apiVersion":"networking.k8s.io/v1",
        "kind":"NetworkPolicy",
        "metadata":{"name":"aruna-compute-s3","namespace":config.namespace},
        "spec":{
            "podSelector":{"matchLabels":{"aruna-engine.org/network":"s3"}},
            "policyTypes":["Ingress","Egress"],
            "ingress":[],
            "egress":[
                {"to":cidrs,"ports":[{"protocol":"TCP","port":config.s3_port}]},
                {"ports":[{"protocol":"UDP","port":53},{"protocol":"TCP","port":53}]}
            ]
        }
    }))
    .map_err(manifest_error)?;
    Ok(vec![deny, s3])
}

/// An operator manifest with the file it was read from, so a later discovery
/// or apply failure can name that file.
#[derive(Clone, Debug)]
pub struct PolicyManifest {
    pub source: PathBuf,
    pub object: DynamicObject,
}

/// Reads the configured manifest files, including multi-document files. The
/// node applies these objects itself, so a broken document is refused here.
pub fn policy_manifests(config: &KubernetesConfig) -> Result<Vec<PolicyManifest>, BackendError> {
    let mut manifests = Vec::new();
    for path in &config.policy_manifests {
        let text = std::fs::read_to_string(path).map_err(|error| {
            BackendError::InvalidSpec(format!(
                "policy manifest `{}` is unreadable: {error}",
                path.display()
            ))
        })?;
        let documents: Vec<serde_json::Value> = serde_saphyr::from_multiple(&text)
            .map_err(|error| policy_error(path, 0, &error.to_string()))?;
        for (index, value) in documents.into_iter().enumerate() {
            if value.is_null() {
                continue;
            }
            manifests.push(PolicyManifest {
                source: path.clone(),
                object: policy_object(config, path, index, value)?,
            });
        }
    }
    Ok(manifests)
}

/// Namespaced objects only: the node applies them in its compute namespace.
fn policy_object(
    config: &KubernetesConfig,
    path: &Path,
    index: usize,
    mut value: serde_json::Value,
) -> Result<DynamicObject, BackendError> {
    for field in ["apiVersion", "kind"] {
        if named_field(&value, field).is_none() {
            return Err(policy_error(path, index, &format!("has no {field}")));
        }
    }
    if named_field(&value["metadata"], "name").is_none() {
        return Err(policy_error(path, index, "has no metadata.name"));
    }
    match value["metadata"].get("namespace") {
        None | Some(serde_json::Value::Null) => {
            value["metadata"]["namespace"] = json!(config.namespace);
        }
        Some(namespace) if namespace.as_str() == Some(config.namespace.as_str()) => {}
        Some(_) => {
            return Err(policy_error(
                path,
                index,
                &format!("is not in namespace `{}`", config.namespace),
            ));
        }
    }
    serde_json::from_value(value).map_err(|error| policy_error(path, index, &error.to_string()))
}

fn named_field<'a>(value: &'a serde_json::Value, field: &str) -> Option<&'a str> {
    value
        .get(field)
        .and_then(serde_json::Value::as_str)
        .filter(|text| !text.trim().is_empty())
}

fn policy_error(path: &Path, index: usize, detail: &str) -> BackendError {
    BackendError::InvalidSpec(format!(
        "policy manifest `{}` document {index} {detail}",
        path.display()
    ))
}

pub fn marker_name(name: &str) -> String {
    format!("{name}-staged")
}

pub fn workspace_name(name: &str) -> String {
    format!("{name}-ws")
}

pub fn mount_name(name: &str, index: usize) -> String {
    format!("{name}-s3-{index}")
}

pub fn cache_name(name: &str, index: usize) -> String {
    format!("{name}-cache-{index}")
}

pub fn data_name(name: &str) -> String {
    format!("{name}-data")
}

/// The bucket slice a session sees as a folder, when this backend can mount it.
pub fn session_mount<'a>(
    spec: &'a TaskSpec,
    config: &KubernetesConfig,
) -> Option<&'a SessionMount> {
    if !spec.session || spec.workspace.is_none() || !config.mounts_sessions() {
        return None;
    }
    spec.session_mount.as_ref()
}

pub fn mount_buckets(layout: &StageLayout) -> Vec<String> {
    layout
        .mounts
        .iter()
        .map(|mount| mount.bucket.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

pub fn needs_workspace(spec: &TaskSpec) -> bool {
    matches!(spec.staging_mode, StagingMode::Files | StagingMode::S3Mount)
        && (!spec.output_paths.is_empty() || !spec.inputs.is_empty())
}

pub fn secret_name(name: &str) -> String {
    format!("{name}-env")
}

pub fn mount_secret_name(name: &str) -> String {
    format!("{name}-mount")
}

pub fn helper_name(name: &str, role: &str) -> String {
    format!("{name}-{role}")
}

fn labels(context: &FenceContext, role: &str) -> BTreeMap<String, String> {
    let network = if role == "task" { "task" } else { "none" };
    BTreeMap::from([
        (
            "aruna-engine.org/job-id".to_string(),
            context.attempt.job_id.clone(),
        ),
        (
            "aruna-engine.org/attempt".to_string(),
            context.attempt.attempt.to_string(),
        ),
        (ROLE_LABEL.to_string(), role.to_string()),
        (
            "aruna-engine.org/generation".to_string(),
            context.controller_generation.to_string(),
        ),
        ("aruna-engine.org/network".to_string(), network.to_string()),
    ])
}

fn annotations(
    context: &FenceContext,
    state: &str,
    layout: &StageLayout,
    spec: &TaskSpec,
) -> Result<BTreeMap<String, String>, BackendError> {
    let mut annotations = annotations_base(context, state);
    annotations.insert(
        "aruna-engine.org/layout-digest".to_string(),
        layout.digest(),
    );
    annotations.insert(
        "aruna-engine.org/staging-mode".to_string(),
        match spec.staging_mode {
            StagingMode::Files => "files",
            StagingMode::DirectS3 => "direct-s3",
            StagingMode::S3Mount => "s3-mount",
        }
        .to_string(),
    );
    annotations.insert(
        "aruna-engine.org/workspace".to_string(),
        needs_workspace(spec).to_string(),
    );
    annotations.insert(
        "aruna-engine.org/output-paths".to_string(),
        serde_json::to_string(&spec.output_paths)
            .map_err(|error| BackendError::Api(format!("serialize output paths: {error}")))?,
    );
    Ok(annotations)
}

fn annotations_base(context: &FenceContext, state: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            EPOCH_ANNOTATION.to_string(),
            context.attempt_epoch.to_string(),
        ),
        (
            GENERATION_ANNOTATION.to_string(),
            context.controller_generation.to_string(),
        ),
        (STATE_ANNOTATION.to_string(), state.to_string()),
    ])
}

fn relative_path(path: &Path) -> Result<String, BackendError> {
    let normalized = normalize_container_path(
        path.to_str()
            .ok_or_else(|| BackendError::InvalidSpec("container path is not UTF-8".to_string()))?,
    )
    .map_err(BackendError::InvalidSpec)?;
    normalized
        .strip_prefix("/")
        .map(|path| path.display().to_string())
        .map_err(|_| BackendError::InvalidSpec("container path is not absolute".to_string()))
}

fn pod_security() -> serde_json::Value {
    json!({
        "runAsNonRoot":true,
        "runAsUser":65534,
        "runAsGroup":65534,
        "fsGroup":65534,
        "fsGroupChangePolicy":"OnRootMismatch",
        "seccompProfile":{"type":"RuntimeDefault"}
    })
}

fn container_security(read_only: bool) -> serde_json::Value {
    json!({
        "allowPrivilegeEscalation":false,
        "capabilities":{"drop":["ALL"]},
        "readOnlyRootFilesystem":read_only,
        "runAsNonRoot":true,
        "runAsUser":65534,
        "runAsGroup":65534,
        "seccompProfile":{"type":"RuntimeDefault"}
    })
}

/// Requests and limits of the task container. CPU and memory always carry a
/// bound: an attempt the stored spec and the backend both leave open would run
/// against the whole node.
fn resource_limits(
    spec: &TaskSpec,
    config: &KubernetesConfig,
) -> Result<serde_json::Value, BackendError> {
    let mut limits = BTreeMap::new();
    limits.insert("cpu", cpu_cores(spec, config)?.to_string());
    limits.insert(
        "memory",
        enforced_limit(spec.resources.ram_bytes, config.default_mem_bytes, "memory")?.to_string(),
    );
    if let Some(disk) = spec.resources.disk_bytes.or(config.default_disk_bytes) {
        limits.insert("ephemeral-storage", disk.to_string());
    }
    Ok(json!({"limits":limits,"requests":limits}))
}

fn cpu_cores(spec: &TaskSpec, config: &KubernetesConfig) -> Result<u64, BackendError> {
    enforced_limit(
        spec.resources.cpu_cores.map(u64::from),
        config.default_cpu_cores.map(u64::from),
        "cpu",
    )
}

/// Seconds of the Job's `activeDeadlineSeconds`, at least one.
fn deadline_secs(spec: &TaskSpec) -> Option<i64> {
    spec.resources
        .max_walltime
        .map(|duration| i64::try_from(duration.as_secs().max(1)).unwrap_or(i64::MAX))
}

/// The workspace volume of a run: its disk request, else its staged inputs plus room to work.
pub fn workspace_bytes(spec: &TaskSpec) -> u64 {
    spec.resources.disk_bytes.unwrap_or_else(|| {
        (spec.inputs.iter()).fold(super::DEFAULT_WORKSPACE_BYTES, |total, input| {
            total.saturating_add(input.size())
        })
    })
}

/// The limits the task pod and its workspace volume are created with.
pub fn granted_resources(
    spec: &TaskSpec,
    config: &KubernetesConfig,
) -> Result<GrantedResources, BackendError> {
    Ok(GrantedResources {
        nano_cpus: Some(cpu_cores(spec, config)?.saturating_mul(1_000_000_000)),
        ram_bytes: Some(enforced_limit(
            spec.resources.ram_bytes,
            config.default_mem_bytes,
            "memory",
        )?),
        disk_bytes: spec.resources.disk_bytes.or(config.default_disk_bytes),
        workspace_bytes: needs_workspace(spec).then(|| workspace_bytes(spec)),
        walltime_ms: deadline_secs(spec).map(|secs| (secs as u64).saturating_mul(1000)),
    })
}

/// The selector every task and helper pod carries, so a declared worker site is
/// the site Kubernetes actually schedules on.
fn node_selector(config: &KubernetesConfig) -> Option<serde_json::Value> {
    match config.node_selector.is_empty() {
        true => None,
        false => Some(json!(config.node_selector)),
    }
}

/// Runs with cached inputs prefer workers with a cache volume, but may run elsewhere.
fn cache_affinity(config: &KubernetesConfig, layout: &StageLayout) -> Option<serde_json::Value> {
    let cache = cache_of(config).filter(|cache| !cache.worker_labels.is_empty())?;
    if !layout.mounts.iter().any(|input| input.cached) {
        return None;
    }
    let expressions = cache
        .worker_labels
        .iter()
        .map(|(key, value)| json!({"key":key,"operator":"In","values":[value]}))
        .collect::<Vec<_>>();
    Some(
        json!({"nodeAffinity":{"preferredDuringSchedulingIgnoredDuringExecution":[
            {"weight":100,"preference":{"matchExpressions":expressions}}
        ]}}),
    )
}

fn cache_of(config: &KubernetesConfig) -> Option<&KubedalCache> {
    config.kubedal.as_ref()?.cache.as_ref()
}

fn manifest_error(error: serde_json::Error) -> BackendError {
    BackendError::Api(format!("build Kubernetes manifest: {error}"))
}

#[cfg(test)]
#[path = "manifest_tests.rs"]
mod tests;
