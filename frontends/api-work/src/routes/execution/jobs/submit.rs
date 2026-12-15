//! Accepts a container execution job and maps its REST request onto the submit command.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_ops_work::jobs::command::{
    CollisionPolicy as CommandCollisionPolicy, ExecutionInput, ExecutionOutput,
    ExecutionTarget as CommandExecutionTarget, InputMode as CommandInputMode, SessionMountSpec,
    SubmitExecutionCommand, WorkspaceMode as CommandWorkspaceMode, WorkspaceSpec,
};
use rmcp::schemars;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct ExecutionInputRequest {
    /// Source bucket holding the object, for example `project-data`.
    pub bucket: String,
    /// Source object key inside `bucket`, for example `inputs/reads.fastq.gz`.
    /// A relative key without a leading slash and without `..` segments.
    pub key: String,
    /// Exact object version to stage. Required by `exact_reference` mode and
    /// refused by `floating_reference` mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    /// Realm node holding this object. Only a `local` run accepts it: the named
    /// version is copied onto the device before the run and `version_id` is
    /// then required. A realm run refuses it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_node_id: Option<String>,
    /// Input name, for example `reads.fastq.gz`; it names no bucket key. Must
    /// not be empty and must be unique across the declared inputs.
    pub dest_key: String,
    /// Absolute container path; defaults to `/inputs/<dest_key>`. It must be
    /// absolute, must not be `/`, must carry no `.` or `..` component, and must
    /// be unique across the declared inputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_path: Option<String>,
    /// Composition mode; defaults to `snapshot`.
    #[serde(default)]
    pub mode: InputModeRequest,
}

/// Per-input composition mode. `exact_reference` requires `version_id`,
/// `floating_reference` rejects it.
#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, ToSchema, rmcp::schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum InputModeRequest {
    #[default]
    Snapshot,
    FloatingReference,
    ExactReference,
}

/// How a claimed destination key is resolved. `reject` refuses the submission,
/// `replace` lets the later declaration win, and `keep_existing` keeps the first.
#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, ToSchema, rmcp::schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum CollisionPolicyRequest {
    #[default]
    Reject,
    Replace,
    KeepExisting,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct ExecutionOutputRequest {
    /// Absolute container path captured after the task exits, for example
    /// `/work/result.json`. Must be unique across the declared outputs.
    pub container_path: String,
    /// Destination key this output is written to, for example
    /// `results/result.json`. Must not be empty and must be unique per bucket.
    pub dest_key: String,
    /// Destination bucket of this output, for example `project-data`. Required
    /// when `workspace.mode` is `none`, and defaults to the workspace bucket
    /// under `existing`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
}

/// Which bucket a run works inside. `none` creates and touches no bucket of its
/// own, and `existing` runs inside the named bucket the caller already owns.
#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, ToSchema, rmcp::schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum WorkspaceModeRequest {
    #[default]
    None,
    Existing,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct WorkspaceRequest {
    /// `none` runs without a bucket of its own, `existing` runs inside the named
    /// bucket. An omitted workspace block is `none`.
    pub mode: WorkspaceModeRequest,
    /// Required by `existing` mode and refused by `none`. The bucket must exist,
    /// belong to the same group, and be writable by the caller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
}

/// The slice of the workspace bucket a session sees as a folder. Everything
/// written below that folder lands in the bucket and every object under the
/// prefix shows up in it, when the executing backend has an S3 mount driver.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct SessionMountRequest {
    /// Folder in the bucket, for example `raw/2024`; an empty string mounts the
    /// whole bucket. Omitted, the `data/` folder is mounted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// Absolute folder below the working directory the prefix appears at, for
    /// example `/work/raw`. Omitted, it is `data` below the working directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

/// Where a submission runs. `local` is served by a user device only, and runs
/// the job on that machine for its owner.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Serialize,
    Deserialize,
    ToSchema,
    rmcp::schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum ExecutionTarget {
    #[default]
    Realm,
    Local,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct SubmitExecutionRequest {
    /// Owning group's bare 26-character ULID, for example
    /// `01JZ8Y6T0K4W7M2N9Q5R3S8V1X`. The caller needs write permission on it.
    pub group_id: String,
    /// Short human name for the run, for example `GC content by sample`. Shown
    /// wherever the run is listed. Defaults to absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Longer note about what the run does and why. Defaults to absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// OCI image the task runs, for example `docker.io/library/python:3.13-slim`.
    /// Must not be blank unless `runtime` names a session runtime, which fills
    /// the image, entrypoint and command instead.
    #[serde(default)]
    pub image: String,
    /// Session runtime catalog id, for example `python-notebook`. Required by a
    /// submission carrying the tag `aruna-engine.org/session`, refused without
    /// it. It fills `image`, `entrypoint` and `command`, which must be empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<String>,
    /// Idle wait of a session job in milliseconds, for example `600000` for ten
    /// minutes. The executing node clamps it to the realm's value, so a longer
    /// request never extends the session. Refused outside a session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "session_idle_after_ms")]
    pub session_idle_ms: Option<u64>,
    /// Which part of the workspace bucket a session mounts, and where. Refused
    /// outside a session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_mount: Option<SessionMountRequest>,
    /// Replaces the image ENTRYPOINT. Omit to keep the image default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<Vec<String>>,
    /// Argument vector appended after the entrypoint, for example
    /// `["python", "/work/script.py"]`. Defaults to empty.
    #[serde(default)]
    pub command: Vec<String>,
    /// Environment variables for the task. Defaults to empty.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Scheduling tags. `aruna-engine.org/label/<key>` demands a matching target
    /// label, at most 16 of them. The workspace tags of that namespace and every
    /// `aruna-engine.org/plugin-` tag are reserved and refused. Defaults to empty.
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
    /// Absolute working directory inside the container, for example `/work`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workdir: Option<String>,
    /// Whole CPU cores reserved. Defaults to 1; `0` is refused and the group's
    /// compute quota may cap it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_cores: Option<u32>,
    /// RAM reserved in bytes, for example `1073741824` for 1 GiB. Defaults to
    /// 1 GiB; `0` and anything above 9223372036854775807 are refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ram_bytes: Option<u64>,
    /// Wall-clock limit in milliseconds, for example `600000` for ten minutes.
    /// Defaults to 86400000, one day; the group's compute quota may cap it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_walltime_ms: Option<u64>,
    /// Optional executor selector. Leave unset unless the realm documents one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor_constraint: Option<String>,
    /// Optional compute backend name, for example `default`. Names are node-local, so a name
    /// matches that backend on every node; a node label pins one node as well.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    /// Objects staged into or mounted for the run.
    #[serde(default)]
    pub inputs: Vec<ExecutionInputRequest>,
    /// Container paths captured after the run, at most 1024. Each names the
    /// bucket it lands in, or falls back to the workspace bucket.
    #[serde(default)]
    pub outputs: Vec<ExecutionOutputRequest>,
    #[serde(default)]
    /// Workspace prefixes whose versions this execution wrote and inventories at completion.
    /// Requires `workspace.mode` `existing` and at least one bucket-qualified output.
    pub output_prefixes: Vec<String>,
    /// How a destination key already claimed by another declared input or by an
    /// object in the workspace bucket is resolved. Defaults to `reject`.
    #[serde(default)]
    pub collision_policy: CollisionPolicyRequest,
    /// Caller-chosen key that makes a resubmission return the same job instead
    /// of starting a second one. A different request under a used key is a 409.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Which bucket the run works inside. Absent means `none`: the run touches
    /// no bucket of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<WorkspaceRequest>,
    /// `realm` (the default) admits the job into the realm; `local` runs it on
    /// this machine and is served by a user device only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<ExecutionTarget>,
}

/// REST maps its schema-bearing request body into the transport-independent
/// application command the admission entry point consumes.
impl From<SubmitExecutionRequest> for SubmitExecutionCommand {
    fn from(request: SubmitExecutionRequest) -> Self {
        Self {
            group_id: request.group_id,
            name: request.name,
            description: request.description,
            image: request.image,
            runtime: request.runtime,
            session_idle_ms: request.session_idle_ms,
            session_mount: request.session_mount.map(Into::into),
            entrypoint: request.entrypoint,
            command: request.command,
            env: request.env,
            tags: request.tags,
            workdir: request.workdir,
            cpu_cores: request.cpu_cores,
            ram_bytes: request.ram_bytes,
            max_walltime_ms: request.max_walltime_ms,
            executor_constraint: request.executor_constraint,
            backend: request.backend,
            inputs: request.inputs.into_iter().map(Into::into).collect(),
            outputs: request.outputs.into_iter().map(Into::into).collect(),
            output_prefixes: request.output_prefixes,
            collision_policy: request.collision_policy.into(),
            idempotency_key: request.idempotency_key,
            workspace: request.workspace.map(Into::into),
            target: request.target.map(Into::into),
        }
    }
}

impl From<ExecutionInputRequest> for ExecutionInput {
    fn from(input: ExecutionInputRequest) -> Self {
        Self {
            bucket: input.bucket,
            key: input.key,
            version_id: input.version_id,
            source_node_id: input.source_node_id,
            dest_key: input.dest_key,
            container_path: input.container_path,
            mode: input.mode.into(),
        }
    }
}

impl From<ExecutionOutputRequest> for ExecutionOutput {
    fn from(output: ExecutionOutputRequest) -> Self {
        Self {
            container_path: output.container_path,
            dest_key: output.dest_key,
            bucket: output.bucket,
        }
    }
}

impl From<InputModeRequest> for CommandInputMode {
    fn from(mode: InputModeRequest) -> Self {
        match mode {
            InputModeRequest::Snapshot => Self::Snapshot,
            InputModeRequest::FloatingReference => Self::FloatingReference,
            InputModeRequest::ExactReference => Self::ExactReference,
        }
    }
}

impl From<CollisionPolicyRequest> for CommandCollisionPolicy {
    fn from(policy: CollisionPolicyRequest) -> Self {
        match policy {
            CollisionPolicyRequest::Reject => Self::Reject,
            CollisionPolicyRequest::Replace => Self::Replace,
            CollisionPolicyRequest::KeepExisting => Self::KeepExisting,
        }
    }
}

impl From<WorkspaceModeRequest> for CommandWorkspaceMode {
    fn from(mode: WorkspaceModeRequest) -> Self {
        match mode {
            WorkspaceModeRequest::None => Self::None,
            WorkspaceModeRequest::Existing => Self::Existing,
        }
    }
}

impl From<WorkspaceRequest> for WorkspaceSpec {
    fn from(workspace: WorkspaceRequest) -> Self {
        Self {
            mode: workspace.mode.into(),
            bucket: workspace.bucket,
        }
    }
}

impl From<SessionMountRequest> for SessionMountSpec {
    fn from(mount: SessionMountRequest) -> Self {
        Self {
            prefix: mount.prefix,
            path: mount.path,
        }
    }
}

impl From<ExecutionTarget> for CommandExecutionTarget {
    fn from(target: ExecutionTarget) -> Self {
        match target {
            ExecutionTarget::Realm => Self::Realm,
            ExecutionTarget::Local => Self::Local,
        }
    }
}
