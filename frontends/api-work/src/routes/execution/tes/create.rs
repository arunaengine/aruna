//! Accepts a TES task after checking its target, the local owner and group and bucket writes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::jobs::{submission_scope, submit_with_writer};
use aruna_core::structs::identity::auth::{AuthContext, NodeCapabilities};
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_ops_work::jobs::lifecycle::submit_external::ExternalSubmission;
use aruna_ops_work::jobs::local_run::LocalExecutionConfig;
use aruna_ops_work::jobs::output_access::OutputWriter;
use aruna_runner::driver::drive;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use ulid::Ulid;

use super::spec::{map_execution_spec, resolve_task_group, target_modes};
use super::wire::{TesTask, TesTaskResponse};
use super::{
    TARGET_TAG_KEY, TesCaller, TesError, TesErrorPayload, authenticate_tes, tes_json_response,
};
use crate::auth::ValidatedBearer;
use crate::auth::require_owner;
use crate::error::ServerError;
use crate::routes::execution::jobs::ExecutionTarget;
use crate::server::state::ServerState;

#[utoipa::path(
    post,
    path = "/ga4gh/tes/v1/tasks",
    tag = "tes",
    summary = "Create a TES task",
    description = r#"Accepts a task for asynchronous execution and returns the id to poll.

**Authentication**: realm bearer token, or HTTP Basic with an access key and secret issued by this
node. The caller needs WRITE on the target group and on every bucket an output names, which must
belong to that group. Basic authentication takes the group from the credential and refuses an
`aruna-engine.org/group` tag naming a different one; a bearer token requires that tag.

**Behavior**
- A path-restricted credential must name the group's data path on this node exactly and may use
  no workspace; every input and output must be an object of the group on this node inside its
  restrictions (READ for inputs, WRITE for outputs). It needs no WRITE on a whole output bucket,
  but a role DENY or a request policy on that bucket still refuses it.
- A bucket of another group answers as a missing one; a bucket record this node cannot read
  answers 503.
- A task cannot write into a distributed bucket: an output url that names one answers 400 before
  anything runs. Name an ordinary bucket, or use a workflow run, which delivers there.
- 200 means the task was durably accepted and queued, never that it started or finished.
- State runs `QUEUED`, `INITIALIZING`, `RUNNING`, then `COMPLETE`, `EXECUTOR_ERROR`,
  `SYSTEM_ERROR` or `CANCELED`; `PAUSED` shows while waiting for a locked bucket key, `CANCELING`
  while a cancellation is in flight and `UNKNOWN` when the outcome cannot be determined.
  `PREEMPTED` is never emitted.
- A permanent, job-specific failure surfaces as `EXECUTOR_ERROR` and suppresses retry, while an
  infrastructure or retryable error surfaces as `SYSTEM_ERROR` and is re-planned, so the two
  classes stay distinguishable through the facade.
- An `aruna-engine.org/idempotency-key` tag deduplicates submissions per caller; reusing a key
  bound to a different task is a 409 carrying that task id. A replay is settled before any quota
  is read and is never quota-refused.
- On a user device this facade only proxies: the task is forwarded to a realm holder that pins the
  outputs to itself and resolves the referenced inputs, and the device never executes a task. The
  device forwards the caller's own bearer token, so basic authentication is refused there even
  though it is accepted on a realm node.
- An `aruna-engine.org/target` tag of `local` runs the task on a user device instead, for the owner
  of that device only. `realm`, the default, is the behavior above; either way the tag stays on the
  task and is reported back with it.
- A local task reads objects this device holds and writes each declared output to the device-local
  bucket its `s3://` url names, which must belong to the execution group and grant the owner WRITE;
  the run's own workspace bucket holds the staged inputs. Nothing about it is forwarded or
  replicated.
- An input url may instead be a versioned object ARN,
  `arn:aruna:<realm>:<node>:s3/<bucket>/<key>@<version>`. A local task then copies that exact
  version from the named realm node while staging; an unreachable node fails the run, not the
  submission. A task reports every input as the ARN of the exact version it read, so its inputs
  can be submitted again unchanged.
- A realm task reads every input from the bucket its `s3://` url names, at the version resolved
  when the task was accepted, so a later write to the source key never changes what a running task
  reads. Each declared output is written to the bucket its own url names. No bucket is created for
  a run and none is dropped afterwards.

**Limits** (all refused with 400)
- Exactly one executor whose `command` is the full argv.
- `id`, `state`, `logs` and `creation_time` are read only, as are the derived tags
  `aruna-engine.org/job-id`, `aruna-engine.org/logical-state`, `aruna-engine.org/executor-kind`,
  `aruna-engine.org/estimated-transfer-bytes`, `aruna-engine.org/node-id` and
  `aruna-engine.org/waiting-for`; naming one, or any tag starting with `aruna-engine.org/plugin-`
  (set only on plugin tasks) or `aruna-engine.org/workflow-` (set only on jobs the node starts), is
  refused with error code `reserved_tag`.
- Input urls must be `s3://bucket/key` or a versioned object ARN, output urls `s3://bucket/key`;
  container paths must be absolute, canonical and
  may not overlap between inputs and outputs; at most 1024 declared outputs.
- A `DIRECTORY` input names an `s3://bucket/prefix`; admission pins every object below the prefix
  at its current version and places it below the input path.
- An output path with POSIX wildcards additionally requires `path_prefix`, the literal ancestor
  stripped from each match before it is appended to the destination url. Such outputs may share
  one url. A pattern that matches a directory captures every file below it, and a staged input it
  matches is never captured. A `DIRECTORY` output captures every file below its path under its url.
  Neither follows or reports a symbolic link: a file that is only linked there is left out, so
  the task has to copy it. A hard link is captured like any other file.
  A task that leaves more than 10000 output files, or whose list of results exceeds 4 MiB because
  of long names, is not refused here: when its program ends with exit code 0, it keeps the first
  ones that fit in sorted order and then ends as `SYSTEM_ERROR`, and its system log names the
  limit and the real number.
  Within a pattern, brace alternatives such as `*.{bam,bai}` select each listed form and a `**`
  component spans any number of directories, as in Nextflow.
- An `aruna-engine.org/idempotency-key` tag value that starts with `workflow-task/`, which only a
  workflow run's tasks use.
- Unsupported: inline input content, wildcards in an input path, volumes,
  executor stdin/stdout/stderr redirection, resource zones and `backend_parameters` together with
  `backend_parameters_strict`. Without it, `backend_parameters` are ignored, and so are
  `ignore_error` and `streamable`."#,
    request_body(
        content = TesTask,
        description = "Task definition: one executor, s3:// inputs and outputs, and optional resources and tags",
        example = json!({
            "name": "align-reads",
            "description": "align one fastq against the reference",
            "executors": [
                {
                    "image": "ghcr.io/example/aligner:1.4.0",
                    "command": [
                        "/usr/bin/align",
                        "--in",
                        "/data/input.fastq",
                        "--out",
                        "/data/out/aligned.bam"
                    ],
                    "workdir": "/data",
                    "env": {
                        "THREADS": "4"
                    }
                }
            ],
            "inputs": [
                {
                    "name": "reads",
                    "url": "s3://example-bucket/reads/input.fastq",
                    "path": "/data/input.fastq",
                    "type": "FILE"
                }
            ],
            "outputs": [
                {
                    "name": "aligned",
                    "url": "s3://example-bucket/results/aligned.bam",
                    "path": "/data/out/aligned.bam",
                    "type": "FILE"
                }
            ],
            "resources": {
                "cpu_cores": 4,
                "ram_gb": 8.0,
                "disk_gb": 20.0,
                "preemptible": false
            },
            "tags": {
                "aruna-engine.org/group": "01JABCDEF0123456789ABCDEFG",
                "aruna-engine.org/idempotency-key": "align-reads-2026-04-09-001"
            }
        })
    ),
    responses(
        (
            status = 200,
            description = "Task durably accepted and queued; the body carries the id to poll and cancel with",
            body = TesTaskResponse,
            example = json!({
                "id": "01JABCDEF0123456789ABCDEFG"
            })
        ),
        (status = 400, description = "Malformed task, an unsupported TES feature, an input that is not a readable object, an output bucket that does not exist, belongs to another group or is a distributed bucket, more outputs than a task may declare, a reserved tag, an unknown target tag value, or the local target on a node that serves no device plane", body = TesErrorPayload, example = json!({
            "status_code": 400, "msg": "s3://results: output bucket not found"
        })),
        (status = 401, description = "Missing or invalid bearer token or basic credential", body = TesErrorPayload),
        (status = 403, description = "No WRITE permission on the target group or on a bucket an output names, a role DENY or a request policy refusing such a bucket write, also for a path-restricted credential, a group tag contradicting the credential, a path-restricted credential outside its scope, a routed authority refusing the submission, runs that are turned off, or a local task from someone other than this device's owner", body = TesErrorPayload, example = json!({
            "status_code": 403, "msg": "forbidden"
        })),
        (status = 409, description = "The idempotency key tag is already bound to a different task, the composition conflicts on a staged key, an output bucket is a table bucket, the group is being deleted, or this device's compute plane is paused, absent or at its run ceiling. The group's standing compute quota also refuses this admission when its demand view understates the group, exactly as an exceeded cap does", body = TesErrorPayload),
        (status = 503, description = "Retryable admission failure, and the caller may create the task again with the same idempotency key: an unreachable family holder, an output bucket record that could not be read or a write check that decided nothing, a demand view that could not be read or did not settle, admission losing three transactions in a row to concurrent submissions of the same group, or an unhealthy id clock. A task forwarded from a device whose referenced inputs sit on no holder of its family answers the same 503 and retrying does not clear it; submit from a node that holds the inputs, or replicate them first", body = TesErrorPayload, example = json!({
            "status_code": 503, "msg": "job_placement_unavailable"
        }))
    ),
    security(("bearer_auth" = []), ("basic_auth" = []))
)]
pub async fn create_task(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    headers: HeaderMap,
    Json(task): Json<TesTask>,
) -> Response {
    let caller = match authenticate_tes(&state, auth, &headers, true).await {
        Ok(caller) => caller,
        Err(error) => return error.into_response(),
    };

    let target = match task_target(&task.tags) {
        Ok(target) => target,
        Err(error) => return error.into_response(),
    };
    let caller = match local_owner(&state, caller, target).await {
        Ok(caller) => caller,
        Err(error) => return error.into_response(),
    };

    // Authorize before parsing: the group comes from the tag or credential
    // alone, so the unbounded payload is only validated for permitted callers.
    let group_id = match resolve_task_group(&task, caller.credential_group) {
        Ok(group_id) => group_id,
        Err(error) => return error.into_response(),
    };
    if let Err(error) = ensure_group_write(&state, &caller.auth, group_id).await {
        return error.into_response();
    }
    if let Err(error) = crate::features::require(&state, Feature::Runs, Some(group_id)).await {
        return error.into_response();
    }

    let (spec, idempotency_key) = match map_execution_spec(&task, caller.credential_group, target) {
        Ok(mapped) => mapped,
        Err(error) => return error.into_response(),
    };
    let workspace_mode = target_modes(target).1;

    if caller.auth.path_restrictions.is_some()
        && let Err(error) = crate::jobs::restricted_scope(
            &state,
            &caller.auth,
            &spec,
            None,
            aruna_core::request_policy::PolicyRequestExtras::rest(),
        )
        .await
    {
        return TesError::from_server(ServerError::from(error)).into_response();
    }

    // The run's operation checks every bucket it writes for this caller, as REST does.
    let writer = OutputWriter::submitter(caller.auth.clone());
    if target == ExecutionTarget::Local {
        let config = LocalExecutionConfig {
            spec,
            owner: caller.auth.user_id,
            node_id: state.get_node_id(),
            idempotency_key,
            workspace_mode,
            retention_ms: state.rocrate_limits().artifact_retention_ms,
        };
        let context = state.get_ctx();
        return match drive(
            aruna_ops_work::jobs::local_run::LocalRunOperation::new(
                config,
                context.node_and_realm(),
            )
            .with_disabled(state.disabled_features())
            .with_writer(Some(writer)),
            context.as_ref(),
        )
        .await
        {
            Ok(result) => tes_json_response(
                StatusCode::OK,
                TesTaskResponse {
                    id: result.job_id.to_string(),
                },
            ),
            Err(error) => TesError::from_server(ServerError::from(error)).into_response(),
        };
    }

    let forwarded = match crate::jobs::forwarded_job_auth(bearer) {
        Ok(token) => token.or_else(|| {
            Some(aruna_core::metadata::AuthToken::internal(
                caller.auth.clone(),
            ))
        }),
        Err(error) => return error.into_response(),
    };
    let submission = ExternalSubmission {
        spec,
        created_by: caller.auth.user_id,
        scope: submission_scope(idempotency_key),
        workspace_mode,
        workspace_bucket: None,
        retention_ms: state.rocrate_limits().artifact_retention_ms,
        auth_token: forwarded,
    };
    match submit_with_writer(&state, submission, Some(writer)).await {
        Ok(result) => tes_json_response(
            StatusCode::OK,
            TesTaskResponse {
                id: result.job_id.to_string(),
            },
        ),
        Err(error) => TesError::from_submit(error).into_response(),
    }
}

/// Where the task runs, from its tag. An unknown value is refused rather than
/// silently sent to the realm.
pub(super) fn task_target(tags: &BTreeMap<String, String>) -> Result<ExecutionTarget, TesError> {
    match tags.get(TARGET_TAG_KEY).map(String::as_str) {
        None | Some("realm") => Ok(ExecutionTarget::Realm),
        Some("local") => Ok(ExecutionTarget::Local),
        Some(other) => Err(TesError::bad_request(format!(
            "unknown `{TARGET_TAG_KEY}` value `{other}`"
        ))),
    }
}

/// Binds a local task to the owner this device is enrolled for. A node that
/// serves no device plane refuses the target itself, not the caller.
async fn local_owner(
    state: &ServerState,
    caller: TesCaller,
    target: ExecutionTarget,
) -> Result<TesCaller, TesError> {
    if target == ExecutionTarget::Realm {
        return Ok(caller);
    }
    if !matches!(state.node_capabilities(), NodeCapabilities::User { .. }) {
        return Err(TesError::bad_request(format!(
            "`{TARGET_TAG_KEY}` `local` is served by a user device only"
        )));
    }
    let auth = require_owner(state, Some(caller.auth))
        .await
        .map_err(TesError::from_server)?;
    Ok(TesCaller { auth, ..caller })
}

async fn ensure_group_write(
    state: &ServerState,
    auth: &AuthContext,
    group_id: Ulid,
) -> Result<(), TesError> {
    crate::auth::ensure_permission(
        state,
        auth,
        group_permission_path(state.get_realm_id(), group_id, state.get_node_id()),
        aruna_core::structs::identity::auth::Permission::WRITE,
    )
    .await
    .map_err(|error| match error {
        crate::error::ServerError::InternalError(message) => {
            TesError::internal(message.to_string())
        }
        _ => TesError::forbidden("no write access to group"),
    })
}
