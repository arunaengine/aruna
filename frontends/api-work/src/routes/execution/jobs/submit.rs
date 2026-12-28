//! Accepts a container execution job and maps its REST request onto the submit command.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_work::jobs::command::{
    CollisionPolicy as CommandCollisionPolicy, ExecutionInput, ExecutionOutput,
    ExecutionTarget as CommandExecutionTarget, InputMode as CommandInputMode, SessionMountSpec,
    SubmitExecutionCommand, WorkspaceMode as CommandWorkspaceMode, WorkspaceSpec,
};
use axum::extract::State;
use axum::http::StatusCode;
use axum::{Extension, Json};
use rmcp::schemars;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::auth::ValidatedBearer;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::jobs::{SubmitJobResponse, admit_execution, job_urls};
use crate::server::state::ServerState;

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
    /// under `existing`. A distributed bucket other than the workspace is refused.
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

#[utoipa::path(
    post,
    path = "/compute/jobs",
    tag = "compute/jobs",
    summary = "Submit a container execution job",
    description = r#"Accepts a container execution job for asynchronous execution and returns the id to poll.

**Authentication**: realm bearer token with WRITE on the target group's data. An existing
workspace bucket and every bucket an output names must belong to the same group and need WRITE
on that bucket. A path-restricted token needs no WRITE on the whole bucket: its own paths decide
each object it writes, and a role DENY or a request policy on the bucket still refuses it.

**Behavior**
- A path-restricted (delegated) token must name the group's data path on this node exactly with
  WRITE. It may use no workspace, output prefixes or `local` target, and every input and output
  must be an object of the group on this node inside its restrictions: READ for inputs, WRITE for
  outputs.
- A 2xx means the request is durably admitted into its replicated submission family and queued,
  never that it started, finished or produced outputs.
- The job is not anchored to one node: any node that reduced the family answers for it, and
  `origin_node_url` is a preferred route rather than an owner.
- The response carries the opaque `submission_id` of the request itself and the alias this
  responder currently reduces as canonical; `job_id` stays the caller's stable handle even when a
  later merge moves the canonical alias.
- Execution is at-least-once: a partition may admit and run duplicates, whose outputs stay
  retrievable and auditable while one canonical success supplies the result.
- `idempotency_key` is scoped to the caller: replaying it with the same plan answers 200 with
  `created` false and the state this responder currently reduces, so a running or finished request
  reads `running`, `succeeded`, `failed`, `cancelled` or `indeterminate` rather than `queued`.
- The group's standing quota is decided against a replicated demand view, but a replay of a key
  this node already claimed is settled before any quota is read and is never quota-refused.
- A run never creates a bucket. Omitting `workspace` (or `workspace.mode` `none`) captures the
  declared outputs to the buckets they name, so every output needs its own `bucket`;
  `workspace.mode` `existing` runs inside a bucket the caller already owns, which is where an
  output without a `bucket` and `output_prefixes` resolve their `dest_key`. Where the backend
  gives sessions S3 access, such a run also gets a credential for that bucket only, with
  `AWS_ENDPOINT_URL`, `AWS_REGION` and `ARUNA_WORKSPACE_BUCKET` set.
- Every bucket a run writes into, the workspace and each output destination alike, must exist,
  belong to the execution group, and take the caller's write as above. A bucket of another group
  answers as a missing one; a bucket record this node cannot read answers 503.
- A single job cannot write its outputs into a distributed bucket: such an output answers 400 before
  anything runs. Name an ordinary bucket, or use a workflow run, which delivers there. A distributed
  workspace bucket is accepted, but an output declared there is saved only under a key that this
  node coordinates; what the run writes over S3 lands under any key.
- On a user device a `realm` request is always forwarded under the caller's own bearer token: the
  inputs stay referenced, the outputs land on the admitting realm holder, and the device itself
  never executes, admits or stores any part of the job.
- `target` `local` is served by a user device only and runs the job on that machine for the user
  the device is enrolled for. Nothing about it is forwarded, replicated or offered to the realm,
  and the response carries no `submission_id`: a local run belongs to no submission family.
- A local run stages inputs the device holds, each pinned to the version it resolves to at accept
  time. An input naming `source_node_id` and `version_id` is read at that exact version, so an
  unreachable holder fails the run rather than the submission.
- A local run's outputs stay node-local until the owner publishes them with
  `POST /device/compute/runs/{job_id}/publish`. A mounted input and
  `workspace.mode` `existing` are both refused: a device stages files, exposes no S3 endpoint a
  container could reach, and names no workspace bucket.

- A submission tagged `aruna-engine.org/session` with value `notebook` starts an interactive
  session. It names a `runtime` from the session catalog instead of an image, runs inside an
  existing workspace bucket, and stays running until the caller ends it, the idle wait passes with
  no cell queued or running, the walltime is reached, or it is cancelled. `session_idle_after_ms`
  asks for a shorter idle wait than the realm's; the executing node clamps it, so a longer request
  never extends the session.
  Omitted resource limits default to 2 CPU cores and 4 GB RAM (4,000,000,000 bytes).
- `session_mount` picks the slice of the workspace bucket the kernel sees as a folder: `prefix`
  is a folder in the bucket (an empty string is the whole bucket) and `path` a folder below the
  working directory. Omitted, the `data/` folder appears at `<workdir>/data`. The caller needs
  write permission on that bucket folder, checked on its own path so a policy can refuse the
  folder alone (403 otherwise). The folder is served by the executing backend's S3 mount driver;
  without one the session reaches the bucket over S3 only.

**Limits** (all refused with 400)
- An empty image without a `runtime`, a `cpu_cores` of 0, or a `ram_bytes` of 0 or above 2^63-1.
- A `runtime`, `session_idle_after_ms` or `session_mount` without the session tag, an unknown
  runtime id, a session without an existing workspace bucket, or a session that also names an
  image, entrypoint or command.
- A `session_mount.prefix` that is absolute or carries an empty or `..` segment, or a
  `session_mount.path` that is not a folder below the working directory or lies under `.aruna`.
- More than 1024 outputs or more than 32 output prefixes.
- An `idempotency_key` that starts with `workflow-task/`, which only a workflow run's tasks use.
- An empty `dest_key`, or a container path that is not absolute and traversal-free.
- An output without a `bucket` under `workspace.mode` `none`, named in the message.
- Two inputs sharing a container path, or two outputs sharing a container path or one destination.
  Two inputs sharing a `dest_key` are instead resolved by `mode` and `collision_policy`."#,
    request_body(
        content = SubmitExecutionRequest,
        description = "Container image, command and the inputs and outputs to stage around it. Without a workspace every output names the bucket it lands in; inside an existing workspace an output may leave `bucket` out and resolve against it.",
        examples(
            ("Capture outputs without a workspace" = (
                summary = "Workspace mode `none`: the run touches no bucket of its own and each output names its destination",
                value = json!({
                    "group_id": "01JABCDEF0123456789ABCDEFG",
                    "image": "registry.example.test/tools/fastqc:0.12.1",
                    "command": ["fastqc", "--outdir", "/outputs", "/inputs/reads.fastq"],
                    "env": {
                        "FASTQC_THREADS": "2"
                    },
                    "workdir": "/work",
                    "cpu_cores": 2,
                    "ram_bytes": 4294967296_i64,
                    "max_walltime_ms": 3600000,
                    "inputs": [
                        {
                            "bucket": "project-data",
                            "key": "raw/reads.fastq",
                            "dest_key": "reads.fastq"
                        }
                    ],
                    "outputs": [
                        {
                            "container_path": "/outputs/reads_fastqc.html",
                            "dest_key": "reports/reads_fastqc.html",
                            "bucket": "project-results"
                        }
                    ],
                    "idempotency_key": "fastqc-reads-2026-04-09",
                    "workspace": {
                        "mode": "none"
                    }
                })
            )),
            ("Run inside an existing bucket" = (
                summary = "Workspace mode `existing`: an output without a `bucket` resolves its `dest_key` in the workspace",
                value = json!({
                    "group_id": "01JABCDEF0123456789ABCDEFG",
                    "image": "registry.example.test/tools/fastqc:0.12.1",
                    "command": ["fastqc", "--outdir", "/outputs", "/inputs/reads.fastq"],
                    "tags": {
                        "aruna-engine.org/label/accelerator": "gpu"
                    },
                    "workdir": "/work",
                    "cpu_cores": 2,
                    "ram_bytes": 4294967296_i64,
                    "inputs": [
                        {
                            "bucket": "project-data",
                            "key": "raw/reads.fastq",
                            "dest_key": "reads.fastq"
                        }
                    ],
                    "outputs": [
                        {
                            "container_path": "/outputs/reads_fastqc.html",
                            "dest_key": "reports/reads_fastqc.html"
                        }
                    ],
                    "idempotency_key": "fastqc-reads-2026-04-09-ws",
                    "workspace": {
                        "mode": "existing",
                        "bucket": "project-data"
                    }
                })
            ))
        )
    ),
    responses(
        (
            status = 201,
            description = "Job durably accepted and queued on the owning node; poll `status_url` for progress",
            body = SubmitJobResponse,
            example = json!({
                "job_id": "01JJRSTVWXYZ0123456789ABCD",
                "created": true,
                "submission_id": "6b1f8c9d0e2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4",
                "canonical_job_id": "01JJRSTVWXYZ0123456789ABCD",
                "state": "queued",
                "origin_node_url": "https://node.example.test/api/v1",
                "status_url": "https://node.example.test/api/v1/compute/jobs/01JJRSTVWXYZ0123456789ABCD"
            })
        ),
        (
            status = 200,
            description = "Replay of an idempotency key naming this exact plan; nothing new was admitted and `state` reports what this responder currently reduces",
            body = SubmitJobResponse,
            example = json!({
                "job_id": "01JJRSTVWXYZ0123456789ABCD",
                "created": false,
                "submission_id": "6b1f8c9d0e2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4",
                "canonical_job_id": "01JJRSTVWXYZ0123456789ABCD",
                "state": "running",
                "origin_node_url": "https://node.example.test/api/v1",
                "status_url": "https://node.example.test/api/v1/compute/jobs/01JJRSTVWXYZ0123456789ABCD"
            })
        ),
        (status = 400, description = "Malformed body, malformed group id, empty image, out-of-range resources, an invalid or duplicated input, output or container path, an output without a `bucket` while `workspace.mode` is `none`, a workspace or output bucket that does not exist or belongs to another group, an output in a distributed bucket other than the workspace, `target` `local` on a node that serves no device plane, or a local run naming an input this device cannot read", body = ErrorResponse),
        (status = 409, description = "The idempotency key is bound to a different plan, the composition conflicts on a staged key under `collision_policy` `reject`, the active RO-Crate job limit is reached, the group is being deleted, or this device's compute plane is paused, absent or already at its run ceiling, which is counted in the admitting transaction so two submissions cannot both pass it. A quota refusal carries the exact scope, dimension and numbers in `quota`; a demand view that understates the group is refused like an exceeded cap, with `observed` at the limit", body = ErrorResponse),
        (status = 403, description = "A path-restricted token outside its scope (no exact group marker, a workspace, or an input or output outside its restrictions or on another node), the caller lacks WRITE on the group, on the named existing workspace bucket or on a bucket an output writes into, a role DENY or a request policy refuses such a bucket write, also for a path-restricted token, or a local run was requested by someone other than this device's owner", body = ErrorResponse),
        (status = 503, description = "Retryable, and the caller may submit again with the same idempotency key: no family holder could admit the request, a workspace or output bucket record could not be read or its write check decided nothing, the demand view could not be read or kept moving under three reads, three admission transactions in a row lost to a concurrent submission of the same group, or the id clock is unhealthy. A device submission whose referenced inputs sit on no holder of its family answers the same 503 and retrying does not clear it; submit from a node that holds the inputs, or replicate them first", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn submit_job(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    JsonBody(request): JsonBody<SubmitExecutionRequest>,
) -> ServerResult<(StatusCode, Json<SubmitJobResponse>)> {
    let response = admit_execution(
        state.as_ref(),
        auth,
        bearer,
        request.into(),
        PolicyRequestExtras::rest(),
    )
    .await
    .map_err(ServerError::from)?;
    // The transport owns the HTTP status; the application outcome is `created`.
    let status = if response.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let urls = job_urls(state.as_ref(), response.job_id).await?;
    Ok((
        status,
        Json(SubmitJobResponse {
            job_id: response.job_id.to_string(),
            created: response.created,
            submission_id: response.submission_id,
            canonical_job_id: response.canonical_job_id.to_string(),
            state: response.state,
            origin_node_url: urls.owner_node_url,
            status_url: urls.status_url,
        }),
    ))
}
