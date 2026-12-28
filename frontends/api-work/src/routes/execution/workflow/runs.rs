//! Serves workflow runs: start one under an idempotency key, list, read the snapshot and the
//! graph, find the origin, cancel, resume, repeat and delete.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use aruna_core::heartbeat::MAX_HEARTBEAT_AGE;
use aruna_core::secrets::SecretName;
use aruna_core::structs::execution::workflow_run::{
    RunOutput, RunState, WorkflowRunRecord, WorkflowSecretBinding, WorkflowSecretScope,
};
use aruna_ops_work::workflows::runs::admit::{PinnedInput, RunRequest, StartRunOperation};
use aruna_ops_work::workflows::runs::cancel::{CancelRunOperation, DeleteRunOperation};
use aruna_ops_work::workflows::runs::control::{Follow, FollowRunOperation};
use aruna_ops_work::workflows::runs::reads::{
    ListRunsOperation, RunFilter, RunGraphOperation, RunOriginOperation, RunSnapshotOperation,
};
use aruna_ops_work::workflows::runs::replica::replica_note;
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use ulid::Ulid;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::run_wire::{
    PinnedInputBody, PinnedInputs, RunOriginBody, RunSnapshotBody, WorkflowRunBody,
    WorkflowRunPage, WorkflowRunQuery, WorkflowRunRequest,
};
use super::wire::WorkflowGraphBody;
use super::{catalog_error, limit, ulid};
use crate::auth::RealmAuth;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::server::state::ServerState;

/// The header that makes a repeated start answer the run it started.
const IDEMPOTENCY_HEADER: &str = "idempotency-key";
/// The longest idempotency key a caller may send.
const MAX_KEY_BYTES: usize = 256;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(list_runs, start_run))
        .routes(routes!(get_run, delete_run))
        .routes(routes!(run_graph))
        .routes(routes!(run_origin))
        .routes(routes!(cancel_run))
        .routes(routes!(resume_run))
        .routes(routes!(repeat_run))
}

/// The run id of a path; one that is no ULID names no run.
pub(super) fn run_id(text: &str) -> Result<Ulid, ServerError> {
    Ulid::from_string(text).map_err(|_| ServerError::NotFound)
}

fn node_id(text: &str, name: &str) -> Result<aruna_core::id::NodeId, ServerError> {
    text.parse()
        .map_err(|_| ServerError::BadRequestReason(format!("{name} is no node id")))
}

fn pinned(name: &str, pin: &PinnedInputBody) -> Result<PinnedInput, ServerError> {
    let version_id = Ulid::from_string(&pin.version_id).map_err(|_| {
        ServerError::BadRequestReason(format!("the version of input {name} is not a ULID"))
    })?;
    Ok(PinnedInput {
        name: name.to_owned(),
        bucket: pin.bucket.clone(),
        key: pin.key.clone(),
        version_id,
        source_node_id: (pin.source_node_id.as_deref())
            .map(|node| node_id(node, "source_node_id"))
            .transpose()?,
    })
}

/// The domain request of a start, with every id and pin checked.
pub(super) fn run_request(
    state: &ServerState,
    request: WorkflowRunRequest,
    idempotency_key: Option<String>,
) -> Result<RunRequest, ServerError> {
    let here = state.get_node_id();
    let placed = request
        .placement
        .as_ref()
        .and_then(|placement| placement.node_id.as_deref());
    if placed
        .map(|node| node_id(node, "placement.node_id"))
        .transpose()?
        .is_some_and(|node| node != here)
    {
        return Err(ServerError::BadRequestReason(
            "a run runs on the node that takes it; send it to the node named in placement".into(),
        ));
    }
    let version = request.version.parse().map_err(|_| {
        ServerError::BadRequestReason(format!("{} is no version number", request.version))
    })?;
    let mut inputs = Vec::new();
    for (name, pins) in request.inputs.iter().flatten() {
        match pins {
            PinnedInputs::One(pin) => inputs.push(pinned(name, pin)?),
            PinnedInputs::Many(pins) => {
                for pin in pins {
                    inputs.push(pinned(name, pin)?);
                }
            }
        }
    }
    let inputs_json = (request.inputs.as_ref())
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| ServerError::BadRequestReason(error.to_string()))?;
    let output = match request.output {
        Some(output) => Some(RunOutput {
            bucket: output.bucket,
            prefix: output.prefix.unwrap_or_default(),
            node_id: (output.node_id.as_deref())
                .map(|node| node_id(node, "output.node_id"))
                .transpose()?,
            dataset_json: (output.dataset.as_ref())
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| ServerError::BadRequestReason(error.to_string()))?,
        }),
        None => None,
    };
    let mut secrets = BTreeMap::new();
    for (name, binding) in request.secrets {
        let scope = match binding.scope.as_str() {
            "user" => WorkflowSecretScope::User,
            "group" => WorkflowSecretScope::Group,
            "realm" => WorkflowSecretScope::Realm,
            "node" => WorkflowSecretScope::Node,
            other => {
                return Err(ServerError::BadRequestReason(format!(
                    "{other} is not a secret scope"
                )));
            }
        };
        let secret_name = SecretName::try_from(binding.name)
            .map_err(|error| ServerError::BadRequestReason(error.to_string()))?;
        secrets.insert(
            name,
            WorkflowSecretBinding {
                scope,
                name: secret_name,
                field: binding.field,
            },
        );
    }
    Ok(RunRequest {
        group_id: ulid(&request.group_id, "group_id")?,
        workflow_id: ulid(&request.workflow_id, "workflow_id")?,
        version,
        values: request.values,
        inputs,
        inputs_json,
        output,
        provenance_crate: (request
            .provenance
            .and_then(|provenance| provenance.run_crate))
        .unwrap_or(false),
        idempotency_key,
        placement_site: (request.placement)
            .and_then(|placement| placement.site)
            .filter(|site| !site.trim().is_empty()),
        secrets,
    })
}

/// Shows that another node coordinates a run that has not ended, when this node holds a copy.
fn noted(body: &mut WorkflowRunBody, note: Option<&str>) {
    body.notice = note.map(str::to_owned);
}

/// A run the caller just changed, which needed WRITE on its group and is this node's own.
fn written(record: &WorkflowRunRecord, here: aruna_core::id::NodeId) -> WorkflowRunBody {
    let mut body = WorkflowRunBody {
        writable: Some(true),
        ..WorkflowRunBody::from(record)
    };
    noted(&mut body, replica_note(record, here, None));
    body
}

/// The nodes that sent this node a fresh heartbeat; `None` until it has been up for one
/// heartbeat window, as a heartbeat not received yet proves nothing.
fn heard_nodes(state: &ServerState) -> Option<BTreeSet<aruna_core::id::NodeId>> {
    let fresh = state.get_ctx().fresh_heartbeats().into_keys().collect();
    (state.uptime() >= MAX_HEARTBEAT_AGE).then_some(fresh)
}

fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>, ServerError> {
    let Some(value) = headers.get(IDEMPOTENCY_HEADER) else {
        return Ok(None);
    };
    let key = value.to_str().map_err(|_| {
        ServerError::BadRequestReason("the Idempotency-Key header is not text".into())
    })?;
    if key.is_empty() || key.len() > MAX_KEY_BYTES {
        return Err(ServerError::BadRequestReason(format!(
            "the Idempotency-Key header must hold 1 to {MAX_KEY_BYTES} bytes"
        )));
    }
    Ok(Some(key.to_owned()))
}

#[utoipa::path(
    post,
    path = "/compute/workflow-runs",
    operation_id = "start_workflow_run",
    tag = "compute/workflow-runs",
    summary = "Start a workflow run",
    description = r#"Starts one run of a workflow version on this node and answers at once.

**Authentication**: realm bearer token with WRITE on the group's workflows.

**Behavior**
- The caller must read the version, read every pinned input this node holds and write the
  output bucket below its prefix. The run's control files are kept below
  `<prefix>/.uwe/runs/<run_id>/`, so a run needs an output bucket. The files of each task
  stay on the node that runs it, in the group's run area bucket there, which is named
  `runs-<group id>-<node prefix>` and created once when it is missing.
- With an output bucket that is split over several nodes, the control files are kept in the run
  area bucket of this node, which the caller must be able to write too, and each result goes to
  the node that keeps its part of the bucket, where the caller needs WRITE as well. A run that is
  protected, limited to some paths or started automatically needs an output folder in the part of
  this node, and a protected or limited one keeps its control files there.
- A task that succeeds keeps only its declared results, none of its temporary files. A task
  that fails keeps its logs and its work folder. A task keeps at most 10000 files, control
  files included, and its list of results holds at most 4 MiB, which only long names exceed: with
  more it keeps the first ones that fit in sorted order, fails, and its `error` names the limit
  and the real number.
- `placement.site` pins tasks to that site unless a step's own settings name another; a
  task never falls back to another site.
- A run is `protected` when a pinned input bucket of this node or the output bucket encrypts:
  it reuses only its own tasks, keeps the files of every task below its output prefix and
  never publishes its crate as a group document. An encrypting input needs an encrypting output
  bucket. The encryption of inputs held by other nodes is not known here and protects nothing.
- The files a run writes take over the storage rules (placement policies) of all files the run
  has read by then: of its inputs from the start on, and of a file it finds while it works from
  that read on. A file whose rule leaves this node out is refused before its content is read.
  The log and messages of a run, its result values and its provenance are not files and are not
  covered.
- The same `Idempotency-Key` header with the same request answers the run it started, never a
  second one; with another request it is a 409.
- The run is queued as a job of this node and runs as its creator. Its progress follows on
  `GET /compute/workflow-runs/{run_id}/events`.

**Errors**
- 400 for malformed ids, a version that is no number, values that are no object, no output, a
  missing bucket, an output bucket of another group, an encrypting input with a plain output
  bucket, or a placement on another node.
- 403 without WRITE on the group's workflows, on the output or on a bucket that keeps the
  control files, or without READ on an input.
- 404 when the group or the version is not visible to the caller.
- 409 with `table_bucket` when the output is a table bucket of the group.
- 409 with `storage_rules` when the storage rules of the inputs contradict each other or this
  node, which keeps the results. The message names the file, the rule and the node; write the
  results to a bucket on a node that all rules allow, or start without that input.
- 503 when this realm server holds no job family shard, so it cannot admit the run's tasks, or when
  a node that keeps a named file or a part of a folder of a distributed bucket does not answer."#,
    params(("Idempotency-Key" = Option<String>, Header, description = "Starts the run once; 1 to 256 bytes")),
    request_body(content = WorkflowRunRequest, example = json!({
        "group_id": "01JABCDEF0123456789ABCDEFG", "workflow_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2",
        "version": "1", "values": {"message": "Hola"},
        "inputs": {"reads": {"bucket": "reads", "key": "run1/a.fastq", "version_id": "01K8W1C0000000000000000000"}},
        "output": {"bucket": "results", "prefix": "hello/"}
    })),
    responses(
        (status = 202, description = "The run, queued or as it stands", body = WorkflowRunBody, example = json!({
            "run_id": "01K8W2A0000000000000000000", "group_id": "01JABCDEF0123456789ABCDEFG",
            "workflow_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2", "version": "1", "state": "queued",
            "node_id": "4f0c9d1e2b3a495867788990aabbccddeeff00112233445566778899aabbccdd",
            "created_at": "2026-11-24T08:00:00+00:00", "finished_at": null,
            "created_by": "01K8W1A0000000000000000000", "error": null,
            "lineage": "01K8W2A0000000000000000000", "workflow_name": "hello", "local_only": false,
            "protected": false, "writable": true
        })),
        (status = 400, description = "An invalid request", body = ErrorResponse),
        (status = 403, description = "A missing permission", body = ErrorResponse),
        (status = 404, description = "The group or version is not visible", body = ErrorResponse),
        (status = 409, description = "The key started another run, the output is a table bucket, or the storage rules of the inputs do not fit", body = ErrorResponse),
        (status = 503, description = "This node holds no job family shard, or the node of an input does not answer", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn start_run(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    axum::extract::Extension(bearer): axum::extract::Extension<
        Option<crate::auth::ValidatedBearer>,
    >,
    headers: HeaderMap,
    JsonBody(request): JsonBody<WorkflowRunRequest>,
) -> ServerResult<(StatusCode, Json<WorkflowRunBody>)> {
    let key = idempotency_key(&headers)?;
    start_for(&state, &auth, bearer, key, request, None).await
}

pub async fn start_for(
    state: &ServerState,
    auth: &aruna_core::structs::identity::auth::AuthContext,
    bearer: Option<crate::auth::ValidatedBearer>,
    key: Option<String>,
    request: WorkflowRunRequest,
    tool: Option<String>,
) -> ServerResult<(StatusCode, Json<WorkflowRunBody>)> {
    let token = crate::jobs::forwarded_job_auth(bearer)?;
    let request = run_request(state, request, key)?;
    let node = (state.get_node_id(), state.get_realm_id());
    let start = StartRunOperation::new(auth, node, request)
        .with_token(token)
        .with_disabled_features(state.disabled_features())
        .for_tool(tool);
    let admitted = drive(start, &state.get_ctx())
        .await
        .map_err(catalog_error)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(written(&admitted.record, state.get_node_id())),
    ))
}

#[utoipa::path(
    get,
    path = "/compute/workflow-runs",
    operation_id = "list_workflow_runs",
    tag = "compute/workflow-runs",
    summary = "List workflow runs",
    description = r#"Lists the runs of this node whose group the caller reads, newest first.

**Authentication**: realm bearer token.

**Behavior**
- `group_id`, `state` and `workflow_id` narrow the list; `next_cursor` continues it and `total`
  counts every match."#,
    params(WorkflowRunQuery),
    responses(
        (status = 200, description = "One page of runs", body = WorkflowRunPage, example = json!({
            "items": [{
            "run_id": "01K8W2A0000000000000000000", "group_id": "01JABCDEF0123456789ABCDEFG",
            "workflow_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2", "version": "1", "state": "running",
            "node_id": "4f0c9d1e2b3a495867788990aabbccddeeff00112233445566778899aabbccdd",
            "created_at": "2026-11-24T08:00:00+00:00", "finished_at": null,
            "created_by": "01K8W1A0000000000000000000", "error": null,
            "lineage": "01K8W2A0000000000000000000", "workflow_name": "hello", "local_only": false,
            "protected": false, "writable": true
        }], "next_cursor": null, "total": 1
        })),
        (status = 400, description = "A malformed id, state or cursor", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_runs(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(query): Query<WorkflowRunQuery>,
) -> ServerResult<Json<WorkflowRunPage>> {
    let filter =
        RunFilter {
            group_id: (query.group_id.as_deref())
                .map(|group| ulid(group, "group_id"))
                .transpose()?,
            state: match query.state.as_deref() {
                Some(text) => Some(RunState::parse(text).ok_or_else(|| {
                    ServerError::BadRequestReason(format!("{text} is no run state"))
                })?),
                None => None,
            },
            workflow_id: (query.workflow_id.as_deref())
                .map(|workflow| ulid(workflow, "workflow_id"))
                .transpose()?,
            automation_id: (query.automation_id.as_deref())
                .map(|id| ulid(id, "automation_id"))
                .transpose()?,
            firing_id: (query.firing_id.as_deref())
                .map(|id| ulid(id, "firing_id"))
                .transpose()?,
        };
    let after = (query.cursor.as_deref())
        .map(|cursor| ulid(cursor, "cursor"))
        .transpose()?;
    let list = ListRunsOperation::new(&auth, filter, after, limit(query.limit));
    let page = drive(list, &state.get_ctx()).await.map_err(catalog_error)?;
    let (here, heard) = (state.get_node_id(), heard_nodes(&state));
    Ok(Json(WorkflowRunPage {
        items: (page.items.iter())
            .map(|record| {
                let mut body = WorkflowRunBody::from(record);
                body.writable = Some(page.writable.contains(&record.group_id));
                noted(&mut body, replica_note(record, here, heard.as_ref()));
                body
            })
            .collect(),
        next_cursor: page.next.map(|run| run.to_string()),
        total: Some(page.total as u64),
    }))
}

#[utoipa::path(
    get,
    path = "/compute/workflow-runs/{run_id}",
    operation_id = "get_workflow_run",
    tag = "compute/workflow-runs",
    summary = "Read a workflow run",
    description = r#"Returns a run with its steps, inputs, outputs and provenance in one read.

**Authentication**: realm bearer token.

**Behavior**
- Each step counts its tasks by state; a step with at most 25 tasks lists them.
- `last_event_id` is the newest event the snapshot includes; the event stream continues after
  it.
- `result_values` holds the non-file results of an ended run by name, and is omitted when there are
  none.
- A run the caller cannot read is not found."#,
    params(("run_id" = String, Path, description = "Run id, as a 26-character ULID")),
    responses(
        (status = 200, description = "The run", body = RunSnapshotBody, example = json!({
            "run_id": "01K8W2A0000000000000000000", "group_id": "01JABCDEF0123456789ABCDEFG",
            "workflow_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2", "version": "1", "state": "running",
            "node_id": "4f0c9d1e2b3a495867788990aabbccddeeff00112233445566778899aabbccdd",
            "created_at": "2026-11-24T08:00:00+00:00", "finished_at": null,
            "created_by": "01K8W1A0000000000000000000", "error": null,
            "lineage": "01K8W2A0000000000000000000", "workflow_name": "hello", "local_only": false,
            "protected": false, "writable": true, "resumable": true,
            "steps": [{"step": "echo", "state": "running", "total": 2, "counts": {"queued": 0,
                "running": 1, "succeeded": 1, "failed": 0, "cancelled": 0, "cached": 0},
                "node_id": null, "mode": "compute_to_data", "tasks": [
                    {"task_id": "1", "state": "succeeded", "index": null, "cached": false},
                    {"task_id": "2", "state": "running", "index": null, "cached": false}]}],
            "values": {"message": "Hola"}, "inputs": null, "outputs": [],
            "output": {"bucket": "results", "prefix": "hello/"}, "provenance": null,
            "last_event_id": 12
        })),
        (status = 404, description = "Unknown, or not visible to the caller", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_run(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(run): Path<String>,
) -> ServerResult<Json<RunSnapshotBody>> {
    let read = RunSnapshotOperation::new(&auth, run_id(&run)?);
    let snapshot = drive(read, &state.get_ctx()).await.map_err(catalog_error)?;
    let heard = heard_nodes(&state);
    let note = replica_note(&snapshot.record, state.get_node_id(), heard.as_ref());
    let mut body: RunSnapshotBody = snapshot.into();
    noted(&mut body.run, note);
    Ok(Json(body))
}

#[utoipa::path(
    delete,
    path = "/compute/workflow-runs/{run_id}",
    tag = "compute/workflow-runs",
    summary = "Delete a workflow run",
    description = r#"Deletes an ended run with its tasks, events and run log on this node.

**Authentication**: realm bearer token with WRITE on the group's workflows.

**Behavior**
- Only this node's rows are removed, copies on other nodes stay. They go with the retention of the
  run, except for a run whose end is `unknown`.
- The files the run wrote stay in their buckets.

**Errors**
- 404 for an unknown run or one the caller cannot read; a second delete is a 404.
- 409 while the run is queued, planning, running or cancelling.
- 409 while the automation firing that started the run is still active, even if the run has ended."#,
    params(("run_id" = String, Path, description = "Run id, as a 26-character ULID")),
    responses(
        (status = 204, description = "Deleted"),
        (status = 403, description = "No WRITE on the group's workflows", body = ErrorResponse),
        (status = 404, description = "Unknown, or not visible to the caller", body = ErrorResponse),
        (status = 409, description = "The run or its automation firing is still active", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn delete_run(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(run): Path<String>,
) -> ServerResult<StatusCode> {
    let delete = DeleteRunOperation::new(&auth, run_id(&run)?);
    drive(delete, &state.get_ctx())
        .await
        .map_err(catalog_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/compute/workflow-runs/{run_id}/graph",
    tag = "compute/workflow-runs",
    summary = "Read the graph of a workflow run",
    description = r#"Returns the step graph of the run's workflow version.

**Authentication**: realm bearer token.

**Behavior**
- Task states follow from the run's steps and events.
- The graph is read as the run's creator once the caller may read the run."#,
    params(("run_id" = String, Path, description = "Run id, as a 26-character ULID")),
    responses(
        (status = 200, description = "The step graph", body = WorkflowGraphBody, example = json!({
            "nodes": [{"id": "echo", "label": "echo", "kind": "step"}],
            "edges": [{"from": {"node": "input:message", "port": "message"},
                "to": {"node": "echo", "port": ""}}],
            "complete": false
        })),
        (status = 404, description = "Unknown, or not visible to the caller", body = ErrorResponse),
        (status = 503, description = "No workflow coordinator answered", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn run_graph(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(run): Path<String>,
) -> ServerResult<Json<WorkflowGraphBody>> {
    let read = RunGraphOperation::new(&auth, run_id(&run)?);
    let graph = drive(read, &state.get_ctx()).await.map_err(catalog_error)?;
    Ok(Json(graph.into()))
}

#[utoipa::path(
    get,
    path = "/compute/workflow-runs/{run_id}/origin",
    tag = "compute/workflow-runs",
    summary = "Read the origin of a workflow run",
    description = r#"Returns the first object version the run delivered to its output.

**Authentication**: realm bearer token.

**Behavior**
- Every version the run wrote names the run as its origin.

**Errors**
- 404 for an unknown run, one the caller cannot read, or one that delivered nothing yet."#,
    params(("run_id" = String, Path, description = "Run id, as a 26-character ULID")),
    responses(
        (status = 200, description = "The origin", body = RunOriginBody, example = json!({
            "bucket": "results", "key": "hello/said.txt", "version_id": "01K8W2F0000000000000000000"
        })),
        (status = 404, description = "No origin yet, or not visible", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn run_origin(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(run): Path<String>,
) -> ServerResult<Json<RunOriginBody>> {
    let read = RunOriginOperation::new(&auth, run_id(&run)?);
    let origin = drive(read, &state.get_ctx()).await.map_err(catalog_error)?;
    Ok(Json(origin.into()))
}

#[utoipa::path(
    post,
    path = "/compute/workflow-runs/{run_id}/cancel",
    operation_id = "cancel_workflow_run",
    tag = "compute/workflow-runs",
    summary = "Cancel a workflow run",
    description = r#"Stops a run, which turns `cancelling` and ends `cancelled` once its tasks stopped.

**Authentication**: realm bearer token with WRITE on the group's workflows.

**Behavior**
- The run's job and every child job that has not ended are cancelled; a run that never started
  ends at once.
- A node that cannot be reached may go on with a job of a run that ended `cancelled`. Another
  cancel of that run sends the stop again and leaves the run as it is.

**Errors**
- 404 for an unknown run or one the caller cannot read.
- 409 when the run already ended in another way.
- 503 when a child job could not be stopped; the run stays `cancelling`, and a repeated cancel
  stops the children again."#,
    params(("run_id" = String, Path, description = "Run id, as a 26-character ULID")),
    responses(
        (status = 202, description = "The run as it stands", body = WorkflowRunBody, example = json!({
            "run_id": "01K8W2A0000000000000000000", "group_id": "01JABCDEF0123456789ABCDEFG",
            "workflow_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2", "version": "1", "state": "cancelling",
            "node_id": "4f0c9d1e2b3a495867788990aabbccddeeff00112233445566778899aabbccdd",
            "created_at": "2026-11-24T08:00:00+00:00", "finished_at": null,
            "created_by": "01K8W1A0000000000000000000", "error": null,
            "lineage": "01K8W2A0000000000000000000", "workflow_name": "hello", "local_only": false,
            "protected": false, "writable": true
        })),
        (status = 403, description = "No WRITE on the group's workflows", body = ErrorResponse),
        (status = 404, description = "Unknown, or not visible to the caller", body = ErrorResponse),
        (status = 409, description = "The run already ended in another way", body = ErrorResponse),
        (status = 503, description = "A child job was not stopped", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn cancel_run(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(run): Path<String>,
) -> ServerResult<(StatusCode, Json<WorkflowRunBody>)> {
    let record = cancel(&state, &auth, run_id(&run)?).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(written(&record, state.get_node_id())),
    ))
}

/// Cancels a run and stops its running jobs here at once.
pub(super) async fn cancel(
    state: &ServerState,
    auth: &aruna_core::structs::identity::auth::AuthContext,
    run_id: Ulid,
) -> ServerResult<WorkflowRunRecord> {
    let node = (state.get_node_id(), state.get_realm_id());
    let cancel = CancelRunOperation::new(auth, run_id, node);
    drive(cancel, &state.get_ctx()).await.map_err(catalog_error)
}

#[utoipa::path(
    post,
    path = "/compute/workflow-runs/{run_id}/resume",
    tag = "compute/workflow-runs",
    summary = "Resume a workflow run",
    description = r#"Starts a new run of the lineage that replays the run log of an ended run.

**Authentication**: realm bearer token with WRITE on the group's workflows.

**Behavior**
- The new run keeps the lineage, workflow version, values, inputs, output and crate setting of
  the run it resumes, and names it as `resumes`.
- Its coordinator gets the run logs of the lineage, so tasks that finished there are reused
  instead of run again.
- Its files take over the storage rules of all files that the run it resumes has read.
- Admission checks the same rights as a new start.

- A node that holds a copy of a run another node coordinates shows it with the notice
  `coordinator node unreachable` while it has not ended and that node sends no fresh
  heartbeat. Its owner or a realm admin may resume it there; nothing takes the run over on its
  own, and its output bucket must exist on this node.
- For three minutes after this node starts it has no heartbeat evidence yet: it shows no such
  notice and resumes no copy of a run that has not ended.
- A resume after a real coordinator loss can run tasks again that the lost coordinator had
  started.

**Errors**
- 400 when the saved output bucket is missing or belongs to another group.
- 403 when another node coordinates the run and the caller is neither its owner nor a realm
  admin.
- 404 for an unknown run or one the caller cannot read.
- 409 while the run is queued, planning, running or cancelling on this node, while the node
  that coordinates it still sends fresh heartbeats or this node started less than three
  minutes ago (the message names that node), or with `table_bucket` when the saved output is a
  table bucket, or with `storage_rules` when these storage rules leave this node out.
- 503 when this realm server holds no job family shard, so it cannot admit the run's tasks."#,
    params(("run_id" = String, Path, description = "Run id, as a 26-character ULID")),
    responses(
        (status = 202, description = "The new run, queued", body = WorkflowRunBody, example = json!({
            "run_id": "01K8W2B0000000000000000000", "group_id": "01JABCDEF0123456789ABCDEFG",
            "workflow_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2", "version": "1", "state": "queued",
            "node_id": "4f0c9d1e2b3a495867788990aabbccddeeff00112233445566778899aabbccdd",
            "created_at": "2026-11-24T09:00:00+00:00", "finished_at": null,
            "created_by": "01K8W1A0000000000000000000", "error": null,
            "lineage": "01K8W2A0000000000000000000", "workflow_name": "hello", "local_only": false,
            "protected": false, "writable": true
        })),
        (status = 400, description = "The saved output bucket is missing or of another group", body = ErrorResponse),
        (status = 403, description = "No WRITE on the group's workflows", body = ErrorResponse),
        (status = 404, description = "Unknown, or not visible to the caller", body = ErrorResponse),
        (status = 409, description = "The run has not ended, its output is a table bucket, or storage rules do not fit", body = ErrorResponse),
        (status = 503, description = "This node holds no job family shard", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn resume_run(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    axum::extract::Extension(bearer): axum::extract::Extension<
        Option<crate::auth::ValidatedBearer>,
    >,
    Path(run): Path<String>,
) -> ServerResult<(StatusCode, Json<WorkflowRunBody>)> {
    follow_for(&state, &auth, bearer, &run, Follow::Resume, None).await
}

#[utoipa::path(
    post,
    path = "/compute/workflow-runs/{run_id}/repeat",
    tag = "compute/workflow-runs",
    summary = "Repeat a workflow run",
    description = r#"Starts a new run of the lineage from the same sources, values, inputs and images.

**Authentication**: realm bearer token with WRITE on the group's workflows.

**Behavior**
- The new run keeps the lineage, workflow version with its pinned images, values, inputs,
  output and crate setting of the run it repeats, and names it as `repeats`.
- Its tasks use a cache of their own, so every task runs again and no earlier result is reused.
- Admission checks the same rights as a new start.

**Errors**
- 400 when the saved output bucket is missing or belongs to another group.
- 404 for an unknown run or one the caller cannot read.
- 409 while the run is queued, planning, running or cancelling, with `table_bucket` when the
  saved output is a table bucket, or with `storage_rules` as for a new start.
- 503 when this realm server holds no job family shard, so it cannot admit the run's tasks."#,
    params(("run_id" = String, Path, description = "Run id, as a 26-character ULID")),
    responses(
        (status = 202, description = "The new run, queued", body = WorkflowRunBody, example = json!({
            "run_id": "01K8W2C0000000000000000000", "group_id": "01JABCDEF0123456789ABCDEFG",
            "workflow_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2", "version": "1", "state": "queued",
            "node_id": "4f0c9d1e2b3a495867788990aabbccddeeff00112233445566778899aabbccdd",
            "created_at": "2026-11-24T09:00:00+00:00", "finished_at": null,
            "created_by": "01K8W1A0000000000000000000", "error": null,
            "lineage": "01K8W2A0000000000000000000", "workflow_name": "hello", "local_only": false,
            "protected": false, "writable": true
        })),
        (status = 400, description = "The saved output bucket is missing or of another group", body = ErrorResponse),
        (status = 403, description = "No WRITE on the group's workflows", body = ErrorResponse),
        (status = 404, description = "Unknown, or not visible to the caller", body = ErrorResponse),
        (status = 409, description = "The run has not ended, its output is a table bucket, or storage rules do not fit", body = ErrorResponse),
        (status = 503, description = "This node holds no job family shard", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn repeat_run(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    axum::extract::Extension(bearer): axum::extract::Extension<
        Option<crate::auth::ValidatedBearer>,
    >,
    Path(run): Path<String>,
) -> ServerResult<(StatusCode, Json<WorkflowRunBody>)> {
    follow_for(&state, &auth, bearer, &run, Follow::Repeat, None).await
}

pub async fn follow_for(
    state: &ServerState,
    auth: &aruna_core::structs::identity::auth::AuthContext,
    bearer: Option<crate::auth::ValidatedBearer>,
    run: &str,
    how: Follow,
    tool: Option<String>,
) -> ServerResult<(StatusCode, Json<WorkflowRunBody>)> {
    let token = crate::jobs::forwarded_job_auth(bearer)?;
    let run = run_id(run)?;
    let node = (state.get_node_id(), state.get_realm_id());
    let follow = FollowRunOperation::new(auth, node, run, how)
        .with_token(token)
        .with_heard(heard_nodes(state))
        .with_disabled_features(state.disabled_features())
        .for_tool(tool);
    let record = drive(follow, &state.get_ctx())
        .await
        .map_err(catalog_error)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(written(&record, state.get_node_id())),
    ))
}
