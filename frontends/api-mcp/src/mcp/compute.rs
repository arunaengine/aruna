//! MCP tools that start sessions, run scripts, and submit or cancel compute jobs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::data::{map_bucket_error, write_text};
use super::{
    JsonPayload, McpServer, bad_request, empty_extras, explained, internal_error, parse_ulid,
    request_auth, server_error, tool_extras,
};
use crate::job_service::{cancel_job_routed, list_owned_jobs, read_job_routed};
use crate::jobs::family_report;
use crate::routes::storage::writes::WriteObjectInput;
use aruna_core::bucket_read::GetBucketError;
use aruna_core::compute::runtimes::{
    QUICK_RUNTIMES, QuickRuntime, SCRIPTS_FOLDER, SESSION_RUNTIMES, SESSION_TAG,
    SESSION_TAG_NOTEBOOK, SessionRuntime, quick_runtime,
};
use aruna_core::compute::session::{EndReason, SessionAnswer, SessionRequest};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::blob::{CONTENT_TYPE_KEY, key_content_type};
use aruna_ops_data::s3::object::head::{HeadObjectInput, HeadObjectOperation};
use aruna_ops_work::jobs::command::{
    AcceptedExecution, CollisionPolicy, ExecutionInput, ExecutionOutput, ExecutionTarget,
    InputMode, SessionMountSpec, SubmitExecutionCommand, WorkspaceMode, WorkspaceSpec,
};
use aruna_ops_work::jobs::job::cancel::RoutedCancelOutcome;
use aruna_runner::driver::drive;
use rmcp::Json;
use rmcp::handler::server::tool::Extension;
use rmcp::model::CallToolResult;
use rmcp::{schemars, tool, tool_router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use ulid::Ulid;

const NETWORK_TAG: &str = "aruna-engine.org/network";
const WORKDIR: &str = "/work";

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct RuntimeOutput {
    pub id: String,
    pub label: String,
    pub hint: String,
    pub image: String,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub file: String,
    pub lang: String,
    pub content_type: String,
    pub template: String,
}

impl From<&QuickRuntime> for RuntimeOutput {
    fn from(runtime: &QuickRuntime) -> Self {
        Self {
            id: runtime.id.to_string(),
            label: runtime.label.to_string(),
            hint: runtime.hint.to_string(),
            image: runtime.image.to_string(),
            command: runtime
                .command
                .iter()
                .map(|value| (*value).to_string())
                .collect(),
            env: runtime
                .env
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
            file: runtime.file.to_string(),
            lang: runtime.lang.to_string(),
            content_type: runtime.content_type.to_string(),
            template: runtime.template.to_string(),
        }
    }
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct RuntimesOutput {
    pub runtimes: Vec<RuntimeOutput>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct SessionRuntimeOutput {
    pub id: String,
    pub label: String,
    pub hint: String,
    pub image: String,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub lang: String,
}

impl From<&SessionRuntime> for SessionRuntimeOutput {
    fn from(runtime: &SessionRuntime) -> Self {
        Self {
            id: runtime.id.to_string(),
            label: runtime.label.to_string(),
            hint: runtime.hint.to_string(),
            image: runtime.image.to_string(),
            command: runtime
                .command
                .iter()
                .map(|value| (*value).to_string())
                .collect(),
            env: runtime
                .env
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
            lang: runtime.lang.to_string(),
        }
    }
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct SessionRuntimesOutput {
    pub runtimes: Vec<SessionRuntimeOutput>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct RunScriptInput {
    /// Owning group's bare 26-character ULID, for example
    /// `01JZ8Y6T0K4W7M2N9Q5R3S8V1X`. Call `list_groups` for the ids the caller
    /// may use; the caller needs write permission on the group.
    pub group_id: String,
    /// Short human name for the run, for example `GC content by sample`. Always
    /// pass one so the run is recognizable in the run list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Longer note about what the run does and why. Optional.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Existing workspace bucket. Scripts use `.aruna/scripts/<run id>/` and write outputs here.
    /// Call `list_buckets` for readable names.
    pub bucket: String,
    /// Runtime id from `list_runtimes`: `python-uv`, `deno`, or `bash`.
    pub runtime: String,
    /// Full source text of the script, for example
    /// `print("hello from aruna")`. It is stored as the runtime's file name and
    /// executed from the container's `/work` directory.
    pub script: String,
    /// Packages to resolve before the run: PyPI requirements for `python-uv`
    /// such as `httpx>=0.27`, npm specifications for `deno` such as `chalk@5`.
    /// `bash` refuses any. A non-empty list opens container network access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependencies: Option<Vec<String>>,
    /// Objects staged into the container next to the script. The script itself
    /// is added automatically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inputs: Option<Vec<ExecutionInput>>,
    /// Container paths written back after the run, into `bucket` unless an
    /// entry names one of its own. Omit when the script only prints to stdout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outputs: Option<Vec<ExecutionOutput>>,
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
    /// `realm` (the default) admits the run into the realm; `local` runs it on
    /// this machine and is served by a user device node only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<ExecutionTarget>,
    /// Extra tags recorded on the run, for example who started it. A key under
    /// `aruna-engine.org/label/` demands a matching target label. The runtime
    /// sets its own network tag and keeps it; `aruna-engine.org/plugin-` keys are refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<std::collections::BTreeMap<String, String>>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct SubmitJobInput {
    /// The complete native execution request. `group_id` and `image` are
    /// required; every other field has a default. Prefer `run_script` for a
    /// plain Python, Deno, or Bash script.
    pub spec: SubmitExecutionCommand,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct GetJobInput {
    /// The job's bare 26-character ULID, for example
    /// `01JZ8Y6T0K4W7M2N9Q5R3S8V1X`. Read it from the `job_id` returned by
    /// `run_script` or `submit_job`, or from a `list_jobs` entry.
    pub id: String,
}

/// One object a job wrote, with everything a caller needs to render or fetch it.
#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct JobArtifactOutput {
    pub job_id: String,
    /// Physical execution that produced the object.
    pub execution_id: String,
    pub bucket: String,
    pub key: String,
    /// The exact version this execution created; the key's latest version may be
    /// a later, unrelated write, so always fetch this version.
    pub version_id: String,
    pub filename: String,
    pub container_path: String,
    /// The stored type, or the type the key's extension implies. Never null.
    pub content_type: String,
    pub size: u64,
    pub digest: Option<String>,
    /// Node that owns this version. Null when the answer does not name it.
    pub node_id: Option<String>,
    /// Node-local S3 endpoint owning this exact version. Use it with bucket,
    /// key, and version_id to retrieve the bytes.
    pub endpoint_url: Option<String>,
    pub last_modified: Option<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct JobOutputsOutput {
    pub job_id: String,
    pub state: String,
    pub workspace_bucket: Option<String>,
    pub outputs: Vec<JobArtifactOutput>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ListJobsInput {
    /// Optional filter: keep only jobs submitted for this group's bare
    /// 26-character ULID. Call `list_groups` for the ids the caller may use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// Optional filter on the job state. One of `queued`, `claimed`,
    /// `preparing`, `ready`, `running`, `cancelling`, `indeterminate`,
    /// `succeeded`, `failed`, or `cancelled`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Maximum number of jobs to return, newest first. Defaults to 50 and is
    /// capped at 200. Only the first page is returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct StartSessionInput {
    /// Owning group's bare 26-character ULID, for example
    /// `01JZ8Y6T0K4W7M2N9Q5R3S8V1X`. Call `list_groups` for the ids the caller
    /// may use.
    pub group_id: String,
    /// Name of an existing bucket in that group, for example `lab-data`. It is
    /// the session's workspace: the notebook and its outputs live there.
    pub bucket: String,
    /// Session runtime id from `list_session_runtimes`, for example
    /// `python-notebook`.
    pub runtime: String,
    /// Short human name for the session. Always pass one so it is
    /// recognizable in the run list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Idle wait in milliseconds before the node ends the session. The realm
    /// value caps it, so a longer request never extends the session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_after_ms: Option<u64>,
    /// Whole CPU cores reserved. Defaults to 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_cores: Option<u32>,
    /// RAM reserved in bytes. Defaults to 4 GB (4,000,000,000 bytes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ram_bytes: Option<u64>,
    /// Folder of the bucket the kernel sees as a folder, for example
    /// `raw/2024`; an empty string mounts the whole bucket. Defaults to `data`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_prefix: Option<String>,
    /// Absolute folder below `/work` that bucket folder appears at, for example
    /// `/work/raw`. Defaults to `/work/data`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_path: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct RunCellInput {
    /// The session job's bare 26-character ULID, as returned by
    /// `start_session`.
    pub id: String,
    /// Cell id, 1 to 64 characters of `A-Z`, `a-z`, `0-9`, `_` and `-`.
    pub cell_id: String,
    /// The cell source. The node forwards it to the kernel unchanged.
    pub code: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ReadOutputsInput {
    /// The session job's bare 26-character ULID.
    pub id: String,
    /// Cell id whose outputs to read.
    pub cell_id: String,
    /// Read only outputs after this event id. Pass the `last_event_id` of the
    /// previous answer to page forward. Defaults to 0, the oldest kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct SessionInput {
    /// The session job's bare 26-character ULID.
    pub id: String,
}

struct ScriptPlan {
    script_key: String,
    script_text: String,
    script_type: String,
    dependency: Option<(String, String)>,
    request: SubmitExecutionCommand,
}

pub(crate) fn toolset() -> rmcp::handler::server::router::tool::ToolRouter<McpServer> {
    McpServer::compute_router()
}

#[tool_router(router = compute_router)]
impl McpServer {
    #[tool(
        description = "List the pinned quick-run runtimes that run_script accepts. Each entry carries the runtime id, its container image, the script file name it writes, the content type, and a starter template. Call this before run_script to choose a runtime id and to see which runtimes resolve dependencies. Takes no arguments.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_runtimes(
        &self,
        Extension(parts): Extension<http::request::Parts>,
    ) -> Result<Json<RuntimesOutput>, CallToolResult> {
        let auth = request_auth(&parts)?;
        compute_probe(self, &auth, Permission::READ, empty_extras("list_runtimes")).await?;
        Ok(Json(RuntimesOutput {
            runtimes: QUICK_RUNTIMES.iter().map(Into::into).collect(),
        }))
    }

    #[tool(
        description = "List the pinned session runtimes an interactive notebook session accepts. Each entry carries the runtime id, its container image, the language and the command the node runs. Call this before start_session to choose a runtime id. Takes no arguments.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_session_runtimes(
        &self,
        Extension(parts): Extension<http::request::Parts>,
    ) -> Result<Json<SessionRuntimesOutput>, CallToolResult> {
        let auth = request_auth(&parts)?;
        compute_probe(
            self,
            &auth,
            Permission::READ,
            empty_extras("list_session_runtimes"),
        )
        .await?;
        Ok(Json(SessionRuntimesOutput {
            runtimes: SESSION_RUNTIMES.iter().map(Into::into).collect(),
        }))
    }

    #[tool(
        description = "Start an interactive notebook session as a job and return its job_id. The session stays running until end_session, the idle wait passes with no cell queued or running, the walltime is reached, or it is cancelled. It runs inside an existing bucket of the group, which is where the notebook and every result belong; the container's scratch directory is not kept. On a backend with an S3 mount driver the bucket folder mount_prefix (default data, an empty string for the whole bucket) appears as the kernel folder mount_path (default /work/data), so files written there land in the bucket. Call list_session_runtimes first for the runtime id. Then run_cell to execute code and read_cell_outputs for what it produced.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn start_session(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<StartSessionInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let extras = tool_extras("start_session", &input)?;
        let mut tags = BTreeMap::new();
        tags.insert(SESSION_TAG.to_string(), SESSION_TAG_NOTEBOOK.to_string());
        let request = SubmitExecutionCommand {
            group_id: input.group_id,
            name: input.name,
            description: None,
            image: String::new(),
            runtime: Some(input.runtime),
            session_idle_ms: input.idle_after_ms,
            session_mount: (input.mount_prefix.is_some() || input.mount_path.is_some()).then_some(
                SessionMountSpec {
                    prefix: input.mount_prefix,
                    path: input.mount_path,
                },
            ),
            entrypoint: None,
            command: Vec::new(),
            env: BTreeMap::new(),
            tags,
            workdir: None,
            cpu_cores: input.cpu_cores,
            ram_bytes: input.ram_bytes,
            max_walltime_ms: None,
            executor_constraint: None,
            backend: None,
            inputs: Vec::new(),
            outputs: Vec::new(),
            output_prefixes: Vec::new(),
            collision_policy: Default::default(),
            idempotency_key: None,
            workspace: Some(WorkspaceSpec {
                mode: WorkspaceMode::Existing,
                bucket: Some(input.bucket),
            }),
            target: None,
        };
        let response = crate::jobs::admit_execution(
            &self.state,
            Some(auth),
            request_bearer(&parts),
            request,
            extras,
        )
        .await
        .map_err(|error| submit_error(error.into()))?;
        accepted_payload(&self.state, response).await
    }

    #[tool(
        description = "Queue one cell of code in a running notebook session and return its place in the queue. The cell runs asynchronously: call read_cell_outputs for what it produced. A submit resets the session's idle wait, and a queued or running cell keeps the session open up to its walltime. Cell traffic creates no job records.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn run_cell(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<RunCellInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        session_probe(
            self,
            &auth,
            Permission::WRITE,
            tool_extras("run_cell", &input)?,
        )
        .await?;
        let submit = SessionRequest::SubmitCell {
            cell_id: input.cell_id.clone(),
            code: input.code,
        };
        let position = match crate::jobs::caller_session(&self.state, &auth, &input.id, submit)
            .await
            .map_err(|error| job_error(error.into()))?
        {
            SessionAnswer::Position(position) => position,
            answer => return Err(session_refusal(answer)),
        };
        Ok(Json(JsonPayload(json!({
            "cell_id": input.cell_id,
            "position": position,
        }))))
    }

    #[tool(
        description = "Read the outputs one cell of a notebook session produced, as nbformat output objects. Pass the returned last_event_id back as `after` to read only what is new. Outputs older than the node keeps are gone; re-run the cell to produce them again.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn read_cell_outputs(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<ReadOutputsInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        session_probe(
            self,
            &auth,
            Permission::READ,
            tool_extras("read_cell_outputs", &input)?,
        )
        .await?;
        let read = SessionRequest::CellOutputs {
            cell_id: input.cell_id.clone(),
            after: input.after.unwrap_or_default(),
        };
        let (last_event_id, outputs) =
            match crate::jobs::caller_session(&self.state, &auth, &input.id, read)
                .await
                .map_err(|error| job_error(error.into()))?
            {
                SessionAnswer::Outputs {
                    last_event_id,
                    outputs,
                } => (last_event_id, outputs),
                answer => return Err(session_refusal(answer)),
            };
        Ok(Json(JsonPayload(json!({
            "cell_id": input.cell_id,
            "last_event_id": last_event_id,
            "outputs": outputs,
        }))))
    }

    #[tool(
        description = "Interrupt the cell a notebook session is running and drop everything still queued. Use it when a cell runs longer than intended; the session itself stays open.",
        annotations(read_only_hint = false, destructive_hint = true)
    )]
    pub async fn interrupt_session(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<SessionInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        session_probe(
            self,
            &auth,
            Permission::WRITE,
            tool_extras("interrupt_session", &input)?,
        )
        .await?;
        let request = SessionRequest::Interrupt;
        match crate::jobs::caller_session(&self.state, &auth, &input.id, request)
            .await
            .map_err(|error| job_error(error.into()))?
        {
            SessionAnswer::Done => {}
            answer => return Err(session_refusal(answer)),
        }
        Ok(Json(JsonPayload(json!({ "interrupted": true }))))
    }

    #[tool(
        description = "End a notebook session. The job finishes succeeded; whatever the session wrote is already in its workspace bucket. Ending is asynchronous, so poll get_job for the settled state.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true
        )
    )]
    pub async fn end_session(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<SessionInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        session_probe(
            self,
            &auth,
            Permission::WRITE,
            tool_extras("end_session", &input)?,
        )
        .await?;
        let request = SessionRequest::End(EndReason::Ended);
        crate::jobs::caller_session(&self.state, &auth, &input.id, request)
            .await
            .map_err(|error| job_error(error.into()))?;
        Ok(Json(JsonPayload(json!({ "ended": true }))))
    }

    #[tool(
        description = "Stage one script into an existing bucket and submit it as a container job, returning job_id and the state at accept. Use it for plain Python, Deno, or Bash work, and submit_job when a specific image or entrypoint is needed, or when the run should touch no bucket at all (workspace mode `none`). The script is written under `.aruna/scripts/<run id>/` in `bucket`, which is the run's workspace (mode `existing`), so the caller needs write permission on that bucket and on the group. Poll get_job with the returned job_id for state, result, and log tails. A file the script writes is kept only when it is declared in outputs as {container_path, dest_key}: to produce a chart, choose runtime `python-uv` with dependencies [\"matplotlib\"], write the figure to /work/chart.png, and pass outputs [{\"container_path\": \"/work/chart.png\", \"dest_key\": \"results/<run>/chart.png\"}]. Once the job succeeds, call list_job_outputs for the captured objects with their content type and version_id.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn run_script(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<RunScriptInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        // A run on the caller's own device never leaves it.
        if input.target != Some(ExecutionTarget::Local) {
            let node = self.bucket_node((&parts, &auth), &input.bucket, None, SCRIPTS_FOLDER);
            if let Some(node_id) = node.await? {
                let started = self.forward(&parts, node_id, "run_script", &input).await?;
                return Ok(Json(started));
            }
        }
        let extras = tool_extras("run_script", &input)?;
        // A bucket of that name in another group is refused as a missing one before the write.
        let owner = self.bucket_info(&input.bucket).await?.group_id;
        if Ulid::from_string(&input.group_id).is_ok_and(|group_id| group_id != owner) {
            return Err(map_bucket_error(GetBucketError::NotFound));
        }
        compute_probe(self, &auth, Permission::WRITE, extras.clone()).await?;
        let plan = plan_script(input)?;
        let bearer = request_bearer(&parts);
        let relay = (&parts.headers, bearer.as_ref());
        write_text(
            self,
            &auth,
            WriteObjectInput {
                node_id: None,
                bucket: plan
                    .request
                    .workspace
                    .as_ref()
                    .and_then(|workspace| workspace.bucket.clone())
                    .ok_or_else(|| internal_error("script workspace bucket is missing"))?,
                key: plan.script_key,
                text: plan.script_text,
                content_type: Some(plan.script_type),
            },
            extras.clone(),
            relay,
        )
        .await?;
        if let Some((key, text)) = plan.dependency {
            let bucket = plan
                .request
                .workspace
                .as_ref()
                .and_then(|workspace| workspace.bucket.clone())
                .ok_or_else(|| internal_error("script workspace bucket is missing"))?;
            write_text(
                self,
                &auth,
                WriteObjectInput {
                    node_id: None,
                    bucket,
                    key,
                    text,
                    content_type: Some("application/json".to_string()),
                },
                extras.clone(),
                relay,
            )
            .await?;
        }
        let response = crate::jobs::admit_execution(
            &self.state,
            Some(auth),
            request_bearer(&parts),
            plan.request,
            extras,
        )
        .await
        .map_err(|error| submit_error(error.into()))?;
        accepted_payload(&self.state, response).await
    }

    #[tool(
        description = "Submit the complete native execution request: image, command, environment, resources, staged inputs, captured outputs, and workspace mode, which is `none` (the default: the run touches no bucket of its own and every input is read from where it lives) or `existing` (the run works inside a bucket the caller already owns; a run never creates a bucket). Under `none` every entry in outputs must name the bucket it lands in, as {container_path, dest_key, bucket}; under `existing` an output that leaves bucket out resolves its dest_key in the workspace bucket, which is also what output_prefixes resolve against. Every bucket an output names must belong to the group and grant the caller write permission. Use run_script instead for a plain Python, Deno, or Bash script. Returns job_id, whether this call created the job, and the family state at accept. Poll get_job with job_id; a replay under the same idempotency_key returns the existing job rather than a second one.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn submit_job(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<SubmitJobInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let extras = tool_extras("submit_job", &input)?;
        compute_probe(self, &auth, Permission::WRITE, extras.clone()).await?;
        let response = crate::jobs::admit_execution(
            &self.state,
            Some(auth),
            request_bearer(&parts),
            input.spec,
            extras,
        )
        .await
        .map_err(|error| submit_error(error.into()))?;
        accepted_payload(&self.state, response).await
    }

    #[tool(
        description = "Read one owned job by id: state, attempts, timestamps, progress, result, workspace bucket, and the bounded stdout and stderr tails the result carries. Use list_jobs to find an id and this tool to follow one run. The states queued, claimed, preparing, ready, running, and cancelling are still in flight, while succeeded, failed, and cancelled are terminal and indeterminate means the outcome is not yet proven. Poll it rather than assuming a submission finished.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn get_job(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<GetJobInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        job_probe(
            self,
            (&parts, &auth),
            Permission::READ,
            tool_extras("get_job", &input)?,
        )
        .await?;
        let job_id = parse_job(&input.id)?;
        let response = if let Some(report) =
            family_report(&self.state.get_ctx(), &auth, job_id).await
        {
            let report = report
                .map_err(crate::jobs::map_job_route)
                .map_err(job_error)?;
            let mut response = crate::jobs::job_view_response(&report.job);
            let family = crate::jobs::family_response(&report);
            crate::jobs::bind_output_routes(&mut response.result, &family.outputs)
                .map_err(crate::jobs::map_job_route)
                .map_err(server_error)?;
            response.family = Some(family);
            response
        } else {
            let routed = read_job_routed(
                &self.state.get_ctx(),
                &auth,
                job_id,
                crate::jobs::forwarded_job_auth(request_bearer(&parts)).map_err(server_error)?,
            )
            .await
            .map_err(crate::jobs::map_job_route)
            .map_err(job_error)?;
            let mut response = crate::jobs::job_view_response(&routed.job);
            response.run_crate = routed.run_crate;
            response
        };
        Ok(Json(JsonPayload(
            serde_json::to_value(response).map_err(internal_error)?,
        )))
    }

    #[tool(
        description = "List the objects one owned job wrote, each with content type, filename, size, bucket, key, the exact version_id, the owning node's S3 endpoint, and the execution that produced it. Call it once get_job reports succeeded. The entries are metadata only: fetch the bytes through the S3 surface with bucket, key, and version_id, which is how an image such as a captured chart is displayed. A job that captured nothing answers with an empty list rather than an error.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_job_outputs(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<GetJobInput>,
    ) -> Result<Json<JobOutputsOutput>, CallToolResult> {
        let auth = request_auth(&parts)?;
        job_probe(
            self,
            (&parts, &auth),
            Permission::READ,
            tool_extras("list_job_outputs", &input)?,
        )
        .await?;
        let job_id = parse_job(&input.id)?;
        let (view, outputs) = if let Some(report) =
            family_report(&self.state.get_ctx(), &auth, job_id).await
        {
            let report = report
                .map_err(crate::jobs::map_job_route)
                .map_err(job_error)?;
            let outputs = report
                .outputs
                .iter()
                .map(|output| {
                    (
                        crate::jobs::output_response(
                            output,
                            report.output_endpoints.get(&output.node_id),
                        ),
                        Some(output.node_id),
                    )
                })
                .collect::<Vec<_>>();
            (crate::jobs::job_view_response(&report.job), outputs)
        } else {
            let routed = read_job_routed(
                &self.state.get_ctx(),
                &auth,
                job_id,
                crate::jobs::forwarded_job_auth(request_bearer(&parts)).map_err(server_error)?,
            )
            .await
            .map_err(crate::jobs::map_job_route)
            .map_err(job_error)?;
            let view = crate::jobs::job_view_response(&routed.job);
            let outputs = result_outputs(view.result.as_ref())?
                .into_iter()
                .map(|output| (output, None))
                .collect::<Vec<_>>();
            (view, outputs)
        };
        let mut artifacts = Vec::with_capacity(outputs.len());
        for (output, node_id) in outputs {
            artifacts.push(artifact_output(self, &view.job_id, output, node_id).await);
        }
        Ok(Json(JobOutputsOutput {
            job_id: view.job_id,
            state: view.state,
            workspace_bucket: view.workspace_bucket,
            outputs: artifacts,
        }))
    }

    #[tool(
        description = "List the caller's own jobs on this node, newest first, with optional group, state, and limit filters. Each entry carries job_id, kind, state, attempts, timestamps, progress, and any error, but never the run crate or the family detail; call get_job for those. Only the first page is returned, at most 200 entries. Use it to recover a job_id that was not kept from the submission.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_jobs(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<ListJobsInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let extras = tool_extras("list_jobs", &input)?;
        let group_id = input
            .group_id
            .as_deref()
            .map(|group_id| {
                parse_ulid(
                    "group_id",
                    group_id,
                    "call list_groups for the ids the caller may use, or omit it to list every owned job",
                )
            })
            .transpose()?;
        // Only the caller's own jobs are listed, so a group filter needs no group grant.
        compute_probe(self, &auth, Permission::READ, extras).await?;
        let state_filter = input.state.as_deref().map(parse_job_state).transpose()?;
        let limit = input
            .limit
            .filter(|limit| *limit > 0)
            .unwrap_or(50)
            .min(200);
        let (records, next_cursor) = list_owned_jobs(
            &self.state.get_ctx(),
            auth.user_id,
            None,
            limit,
            move |record| {
                let matches_state = state_filter.is_none_or(|state| record.state == state);
                let matches_group = group_id.is_none_or(|group_id| {
                    matches!(&record.payload, JobPayload::Execution(spec) if spec.group_id == group_id)
                });
                matches_state && matches_group
            },
        )
        .await
        .map_err(internal_error)?;
        let response = crate::jobs::JobListResponse {
            jobs: records
                .iter()
                .map(crate::jobs::job_status_response)
                .collect(),
            next_cursor: crate::jobs::encode_cursor(next_cursor),
        };
        Ok(Json(JsonPayload(
            serde_json::to_value(response).map_err(internal_error)?,
        )))
    }

    #[tool(
        description = "Request cancellation of one owned job and return its current view. Cancellation is a request, not an immediate stop: an in-flight job moves to cancelling and reaches cancelled once the executor confirms. A job already in a terminal state comes back unchanged. Cancelling a workflow run's job on the node that coordinates the run also cancels the run and stops its child jobs, and a caller who may not change the run is refused without any change; while this node's own runs or a child job could not be stopped the call fails as unavailable, and repeating it reuses the recorded cancellation and only retries the stops; if that answer persists, an operator has to check that node's job storage. Poll get_job for the settled state.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true
        )
    )]
    pub async fn cancel_job(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<GetJobInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        job_probe(
            self,
            (&parts, &auth),
            Permission::WRITE,
            tool_extras("cancel_job", &input)?,
        )
        .await?;
        let job_id = parse_job(&input.id)?;
        let outcome = cancel_job_routed(
            &self.state.get_ctx(),
            &self.state.jobs_runtime(),
            &auth,
            job_id,
            crate::jobs::forwarded_job_auth(request_bearer(&parts)).map_err(server_error)?,
        )
        .await
        .map_err(crate::jobs::map_job_route)
        .map_err(job_error)?;
        let job = match outcome {
            RoutedCancelOutcome::NotFound => {
                return Err(job_error(crate::error::ServerError::NotFound));
            }
            RoutedCancelOutcome::AlreadyTerminal(job) | RoutedCancelOutcome::Requested(job) => job,
        };
        let response = crate::jobs::job_view_response(&job);
        Ok(Json(JsonPayload(
            serde_json::to_value(response).map_err(internal_error)?,
        )))
    }
}

/// Outputs of a job with no replicated family live in its own result payload.
fn result_outputs(
    result: Option<&serde_json::Value>,
) -> Result<Vec<crate::jobs::JobOutputResponse>, CallToolResult> {
    let Some(outputs) = result.and_then(|result| result.get("outputs")) else {
        return Ok(Vec::new());
    };
    serde_json::from_value(outputs.clone()).map_err(internal_error)
}

/// Adds the details a caller needs to render an object: the stored content type,
/// the filename, and when the version was written. A version owned by another
/// node keeps the type its key implies, since only its owner can be asked.
async fn artifact_output(
    server: &McpServer,
    job_id: &str,
    output: crate::jobs::JobOutputResponse,
    node_id: Option<aruna_core::id::NodeId>,
) -> JobArtifactOutput {
    let local = node_id.is_none_or(|node_id| node_id == server.state.get_node_id());
    let head = match (local, Ulid::from_string(&output.version_id)) {
        (true, Ok(version_id)) => drive(
            HeadObjectOperation::new(HeadObjectInput {
                bucket: output.bucket.clone(),
                key: output.key.clone(),
                version_id: Some(version_id),
            }),
            &server.state.get_ctx(),
        )
        .await
        .ok(),
        _ => None,
    };
    let content_type = head
        .as_ref()
        .and_then(|head| head.metadata.get(CONTENT_TYPE_KEY).cloned())
        .or_else(|| {
            head.as_ref()
                .and_then(|head| head.source_metadata.as_ref())
                .and_then(|metadata| metadata.content_type.clone())
        })
        .unwrap_or_else(|| {
            if output.content_type.is_empty() {
                key_content_type(&output.key).to_string()
            } else {
                output.content_type.clone()
            }
        });
    let last_modified = head
        .as_ref()
        .and_then(|head| head.version_created_at)
        .map(|time| chrono::DateTime::<chrono::Utc>::from(time).to_rfc3339());
    JobArtifactOutput {
        job_id: job_id.to_string(),
        execution_id: output.execution_id,
        filename: super::data::filename_of(&output.key),
        bucket: output.bucket,
        key: output.key,
        version_id: output.version_id,
        container_path: output.container_path,
        content_type,
        size: output.size,
        digest: output.digest,
        node_id: node_id.map(|node_id| node_id.to_string()),
        endpoint_url: output.endpoint_url,
        last_modified,
    }
}

/// Answers with the REST submit response, including the owner and status URLs.
async fn accepted_payload(
    state: &crate::server::state::ServerState,
    accepted: AcceptedExecution,
) -> Result<Json<JsonPayload>, CallToolResult> {
    let urls = crate::jobs::job_urls(state, accepted.job_id)
        .await
        .map_err(server_error)?;
    let response = crate::jobs::SubmitJobResponse {
        job_id: accepted.job_id.to_string(),
        created: accepted.created,
        submission_id: accepted.submission_id,
        canonical_job_id: accepted.canonical_job_id.to_string(),
        state: accepted.state,
        origin_node_url: urls.owner_node_url,
        status_url: urls.status_url,
    };
    Ok(Json(JsonPayload(
        serde_json::to_value(response).map_err(internal_error)?,
    )))
}

pub(super) fn request_bearer(parts: &http::request::Parts) -> Option<crate::auth::ValidatedBearer> {
    parts
        .extensions
        .get::<Option<crate::auth::ValidatedBearer>>()
        .cloned()
        .flatten()
}

/// A malformed job id is absence to the shared parser, which reads to a caller
/// as a missing job rather than a wrong argument.
fn parse_job(
    id: &str,
) -> Result<aruna_core::structs::execution::job::identity::JobId, CallToolResult> {
    crate::jobs::parse_job_id(id).map_err(|_| {
        bad_request(
            "id must be a 26-character job ULID such as 01JZ8Y6T0K4W7M2N9Q5R3S8V1X; read job_id \
             from run_script, submit_job, or a list_jobs entry",
        )
    })
}

fn parse_job_state(
    value: &str,
) -> Result<aruna_core::structs::execution::job::identity::JobState, CallToolResult> {
    crate::jobs::parse_state(value).map_err(|_| {
        bad_request(
            "state must be one of queued, claimed, preparing, ready, running, cancelling, \
             indeterminate, succeeded, failed, or cancelled",
        )
    })
}

fn job_error(error: crate::error::ServerError) -> CallToolResult {
    match error {
        crate::error::ServerError::NotFound => explained(
            error,
            "no job with that id belongs to the caller on this node; call list_jobs for visible ids",
        ),
        crate::error::ServerError::Forbidden => {
            explained(error, "the caller does not own that job")
        }
        // Only a provably invalid id is absence here; an owner this node cannot
        // reach is unavailable, which a caller may retry.
        error @ crate::error::ServerError::ServiceUnavailableReason(_) => explained(
            error,
            "the node that owns that job did not answer; retry, and call list_jobs to confirm the \
             id",
        ),
        error => server_error(error),
    }
}

/// The submit route refuses several argument shapes with a bare "Bad request".
fn submit_error(error: crate::error::ServerError) -> CallToolResult {
    match error {
        crate::error::ServerError::BadRequest => explained(
            error,
            "check group_id as a 26-character ULID, a non-blank image, cpu_cores above 0, \
             ram_bytes between 1 and 9223372036854775807, unique input container_path and output \
             dest_key values, an existing same-group bucket for workspace mode `existing`, and no \
             outputs or output_prefixes under workspace mode `none`",
        ),
        crate::error::ServerError::Forbidden => explained(
            error,
            "the caller needs write permission on the group, on the workspace bucket and on each \
             mounted folder",
        ),
        error => server_error(error),
    }
}

async fn compute_probe(
    server: &McpServer,
    auth: &aruna_core::structs::identity::auth::AuthContext,
    permission: Permission,
    extras: aruna_core::request_policy::PolicyRequestExtras,
) -> Result<(), CallToolResult> {
    super::authorize_self(&server.state, auth, permission, extras)
        .await
        .map_err(server_error)
}

/// Also asks the policies of the group whose job the tool names; the caller must see the job.
async fn job_probe(
    server: &McpServer,
    (parts, auth): (
        &http::request::Parts,
        &aruna_core::structs::identity::auth::AuthContext,
    ),
    permission: Permission,
    extras: aruna_core::request_policy::PolicyRequestExtras,
) -> Result<(), CallToolResult> {
    compute_probe(server, auth, permission.clone(), extras.clone()).await?;
    // The tool itself refuses a malformed id.
    let Some(Ok(job_id)) = extras.params.get("id").map(|id| parse_job(id)) else {
        return Ok(());
    };
    let token = crate::jobs::forwarded_job_auth(request_bearer(parts)).map_err(server_error)?;
    let read = read_job_routed(&server.state.get_ctx(), auth, job_id, token).await;
    let read = read.map_err(crate::jobs::map_job_route);
    let Some(group_id) = read.map_err(job_error)?.job.group_id else {
        return Ok(());
    };
    let group = format!("g/{group_id}");
    super::ask_policies(&server.state, auth, group, &permission, extras)
        .await
        .map_err(server_error)
}

/// As `job_probe`, for the tools of a session: what is no session of the caller on this node
/// names no group here, so the tool itself answers for it.
async fn session_probe(
    server: &McpServer,
    auth: &aruna_core::structs::identity::auth::AuthContext,
    permission: Permission,
    extras: aruna_core::request_policy::PolicyRequestExtras,
) -> Result<(), CallToolResult> {
    use crate::jobs::JobRequestError::{BadRequest, BadRequestMessage, NotFound};
    compute_probe(server, auth, permission.clone(), extras.clone()).await?;
    let id = extras.params.get("id").map(String::as_str);
    let record =
        match crate::jobs::owned_session_job(&server.state, auth, id.unwrap_or_default()).await {
            Ok((record, Some(_))) if record.owner_node_id == server.state.get_node_id() => record,
            Ok(_) => return Ok(()),
            Err(NotFound | BadRequest | BadRequestMessage(_)) => return Ok(()),
            Err(error) => return Err(job_error(error.into())),
        };
    let Some(group_id) = record.payload.owner_group() else {
        return Ok(());
    };
    let group = format!("g/{group_id}");
    super::ask_policies(&server.state, auth, group, &permission, extras)
        .await
        .map_err(server_error)
}

/// Each run gets a fresh id, so it stages its own script and is not a replay of an earlier run.
fn plan_script(input: RunScriptInput) -> Result<ScriptPlan, CallToolResult> {
    build_script(input, &Ulid::generate().to_string())
}

fn build_script(input: RunScriptInput, run_id: &str) -> Result<ScriptPlan, CallToolResult> {
    parse_ulid(
        "group_id",
        &input.group_id,
        "call list_groups for the ids the caller may use",
    )?;
    let runtime = quick_runtime(&input.runtime).ok_or_else(|| {
        let ids = QUICK_RUNTIMES
            .iter()
            .map(|runtime| runtime.id)
            .collect::<Vec<_>>()
            .join(", ");
        bad_request(format!(
            "runtime must be one of {ids}; call list_runtimes for the full entries"
        ))
    })?;
    let dependencies = input
        .dependencies
        .unwrap_or_default()
        .into_iter()
        .map(|dependency| dependency.trim().to_string())
        .filter(|dependency| !dependency.is_empty())
        .collect::<Vec<_>>();
    if runtime.id == "bash" && !dependencies.is_empty() {
        return Err(bad_request(
            "the bash runtime resolves no dependencies; omit dependencies or choose the python-uv \
             or deno runtime",
        ));
    }
    let prefix = format!("{SCRIPTS_FOLDER}{run_id}");
    let script_key = format!("{prefix}/{}", runtime.file);
    let script_path = format!("{WORKDIR}/{}", runtime.file);
    let mut script_text = input.script;
    if runtime.id == "python-uv" && !dependencies.is_empty() {
        let lines = dependencies
            .iter()
            .map(|dependency| {
                serde_json::to_string(dependency)
                    .map(|dependency| format!("#   {dependency},"))
                    .map_err(internal_error)
            })
            .collect::<Result<Vec<_>, _>>()?
            .join("\n");
        script_text = format!(
            "# /// script\n# requires-python = \">=3.13\"\n# dependencies = [\n{lines}\n# ]\n# ///\n{script_text}"
        );
    }
    let dependency = if runtime.id == "deno" && !dependencies.is_empty() {
        let imports = dependencies
            .iter()
            .map(|dependency| {
                (
                    npm_package_name(dependency).to_string(),
                    format!("npm:{dependency}"),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let text = serde_json::to_string_pretty(&serde_json::json!({ "imports": imports }))
            .map_err(internal_error)?;
        Some((format!("{prefix}/deno.json"), text))
    } else {
        None
    };
    let mut command = runtime
        .command
        .iter()
        .map(|value| (*value).to_string())
        .collect::<Vec<_>>();
    if dependency.is_some() {
        command.push(format!("--config={WORKDIR}/deno.json"));
    }
    command.push(script_path.clone());
    let mut inputs = vec![ExecutionInput {
        bucket: input.bucket.clone(),
        key: script_key.clone(),
        version_id: None,
        source_node_id: None,
        dest_key: runtime.file.to_string(),
        container_path: Some(script_path),
        mode: InputMode::Snapshot,
    }];
    if dependency.is_some() {
        inputs.push(ExecutionInput {
            bucket: input.bucket.clone(),
            key: format!("{prefix}/deno.json"),
            version_id: None,
            source_node_id: None,
            dest_key: "deno.json".to_string(),
            container_path: Some(format!("{WORKDIR}/deno.json")),
            mode: InputMode::Snapshot,
        });
    }
    inputs.extend(input.inputs.unwrap_or_default());
    let env = runtime
        .env
        .iter()
        .map(|(key, value)| ((*key).to_string(), format!("{WORKDIR}/{value}")))
        .collect();
    let mut tags = input.tags.unwrap_or_default();
    if !dependencies.is_empty() {
        tags.insert(NETWORK_TAG.to_string(), "open".to_string());
    }
    Ok(ScriptPlan {
        script_key,
        script_text,
        script_type: runtime.content_type.to_string(),
        dependency,
        request: SubmitExecutionCommand {
            group_id: input.group_id,
            name: input.name,
            description: input.description,
            image: runtime.image.to_string(),
            runtime: None,
            session_idle_ms: None,
            session_mount: None,
            entrypoint: None,
            command,
            env,
            tags,
            workdir: Some(WORKDIR.to_string()),
            cpu_cores: input.cpu_cores,
            ram_bytes: input.ram_bytes,
            max_walltime_ms: input.max_walltime_ms,
            executor_constraint: None,
            backend: None,
            inputs,
            outputs: input.outputs.unwrap_or_default(),
            output_prefixes: Vec::new(),
            collision_policy: CollisionPolicy::Reject,
            idempotency_key: Some(run_id.to_string()),
            workspace: Some(WorkspaceSpec {
                mode: WorkspaceMode::Existing,
                bucket: Some(input.bucket),
            }),
            target: Some(input.target.unwrap_or_default()),
        },
    })
}

fn npm_package_name(spec: &str) -> &str {
    if !spec.starts_with('@') {
        return spec.split('@').next().unwrap_or(spec);
    }
    let Some(slash) = spec.find('/') else {
        return spec;
    };
    spec[slash + 1..]
        .find('@')
        .map(|version| &spec[..slash + 1 + version])
        .unwrap_or(spec)
}

/// A session answer other than the one a tool asked for: a refusal keeps its reason.
fn session_refusal(answer: SessionAnswer) -> CallToolResult {
    match answer {
        SessionAnswer::Refused(error) => bad_request(error),
        _ => internal_error("unexpected session answer"),
    }
}

#[cfg(test)]
#[path = "compute_tests.rs"]
mod pure_tests;
