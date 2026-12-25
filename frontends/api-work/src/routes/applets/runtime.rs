//! The `/_aruna/` runtime the edge relays for applet pages: the visitor's session, uploads,
//! form submissions and runs of the applet's granted workflow.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use aruna_core::applet::record::{
    Access, Applet, Serving, SubmissionFile, guest_pseudonym, pseudonym,
};
use aruna_core::applet::usage::caps;
use aruna_core::git::StoredObject;
use aruna_core::stream::{BackendStream, ByteStream};
use aruna_ops_work::applets::backends::{SandboxOperation, public_ready};
use aruna_ops_work::applets::intake::{IntakeOperation, Visit, applet_auth};
use aruna_ops_work::applets::reads::LoadAppletOperation;
use aruna_ops_work::applets::runs::{
    RunInput, VisitRunOperation, VisitorRunOperation, VisitorRunsOperation, run_request,
    workflow_grant,
};
use aruna_ops_work::applets::{AppletAccessOperation, Need};
use aruna_runner::driver::drive;
use axum::Json;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::edge::{edge_auth, previewer, visitor};
use super::{applet_error, applet_id};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::jobs::rfc3339;
use crate::routes::git::git_node;
use crate::routes::rocrate_import::upload_body_stream;
use crate::server::state::ServerState;

/// The longest one upload may take; a stalled body ends sooner, at the stream's idle timeout.
const UPLOAD_TIME: Duration = Duration::from_secs(24 * 60 * 60);

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(session))
        .routes(routes!(upload))
        .routes(routes!(submit))
        .routes(routes!(list_runs, start_run))
        .routes(routes!(run_status))
        .routes(routes!(run_results))
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(as = AppletCaps)]
pub struct CapsBody {
    pub hourly: Option<u32>,
    pub daily: Option<u32>,
    pub applet_daily: Option<u32>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(as = AppletSession, example = json!({
    "applet_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2", "pseudonym": "4f0c9d1e2b3a495867788990aabbccdd",
    "guest": false, "user_id": "01K8W1A0000000000000000000@realm", "previewer": false,
    "can_submit": true, "can_run": true, "upload_bytes": 104857600,
    "caps": {"hourly": 10, "daily": 50, "applet_daily": 1000}
}))]
pub struct SessionBody {
    pub applet_id: String,
    /// The visitor's folder name; it never reveals who the visitor is.
    pub pseudonym: String,
    pub guest: bool,
    /// The signed-in visitor's own id; never set for a guest.
    pub user_id: Option<String>,
    pub previewer: bool,
    /// Uploads and form submissions are taken.
    pub can_submit: bool,
    /// The granted workflow can be started: Workflows is on and, where needed, this node runs
    /// sandboxed public work, as a start checks.
    pub can_run: bool,
    /// The most bytes one upload may hold.
    pub upload_bytes: Option<u64>,
    /// Days after which this guest's files are deleted; left out for a signed-in visitor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiry_days: Option<u32>,
    pub caps: CapsBody,
}

#[derive(Clone, Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct UploadQuery {
    /// The file name; only its last path segment is kept.
    pub name: String,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(as = AppletHandIn, example = json!({
    "bucket": "uploads", "key": "bakta/4f0c9d1e2b3a495867788990aabbccdd/1764000000000-reads.fasta",
    "version_id": "01K8W1C0000000000000000000", "size": 1024
}))]
pub struct HandInBody {
    pub bucket: String,
    /// Name it as an input key of a run.
    pub key: String,
    pub version_id: String,
    pub size: u64,
}

#[derive(Clone, Debug, Deserialize, ToSchema)]
#[schema(as = AppletRunInput)]
pub struct RunInputBody {
    /// The workflow input this file fills.
    pub name: String,
    /// The key of one of the visitor's own uploads.
    pub key: String,
    pub version_id: String,
}

#[derive(Clone, Debug, Deserialize, ToSchema)]
#[schema(as = AppletRunRequest, example = json!({
    "values": {"genus": "Escherichia"},
    "inputs": [{"name": "reads", "version_id": "01K8W1C0000000000000000000",
        "key": "bakta/4f0c9d1e2b3a495867788990aabbccdd/1764000000000-reads.fasta"}]
}))]
pub struct RunRequestBody {
    #[serde(default = "empty_values")]
    pub values: serde_json::Value,
    #[serde(default)]
    pub inputs: Vec<RunInputBody>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(as = AppletRun, example = json!({
    "run_id": "01K8W2A0000000000000000000", "state": "running",
    "created_at": "2026-11-24T08:00:00+00:00", "finished_at": null, "error": null
}))]
pub struct RunBody {
    pub run_id: String,
    pub state: String,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct RunsQuery {
    /// Maximum runs to return (1..=200, default 50).
    pub limit: Option<usize>,
    /// Last run id from the previous page.
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(as = AppletRunPage, example = json!({
    "items": [{
        "run_id": "01K8W2A0000000000000000000", "state": "running",
        "created_at": "2026-11-24T08:00:00+00:00", "finished_at": null, "error": null
    }],
    "next_cursor": null
}))]
pub struct RunPageBody {
    pub items: Vec<RunBody>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(as = AppletRunFile)]
pub struct RunFileBody {
    pub name: String,
    pub bucket: Option<String>,
    pub key: Option<String>,
    pub version_id: Option<String>,
    pub size: Option<u64>,
    /// BLAKE3 digest as hex, when known.
    pub digest: Option<String>,
}

#[utoipa::path(
    get,
    path = "/edge/v1/applets/{applet_id}/session",
    tag = "applets",
    summary = "Describe the visitor of an applet page",
    description = r#"Answers who visits an applet page and what the page may do for them.

**Authentication**: the configured edge key in `X-Aruna-Edge-Key`, plus the visitor's sealed
token in `X-Aruna-Visitor`, or the edge's sealed guest session id in `X-Aruna-Guest` where guests
are allowed.

**Behavior**
- The pseudonym is a keyed hash of the account or guest id; the raw guest id is never stored.
- A group members applet needs a visitor who reads the group's data; a private applet and a
  preview need the creator or an approver.
- `expiry_days` tells a guest after how many days their files are deleted."#,
    params(("applet_id" = String, Path, description = "Applet id; an unparseable id is 404")),
    responses(
        (status = 200, description = "The visitor and what the page may do", body = SessionBody),
        (status = 401, description = "No valid edge key, or neither visitor nor allowed guest", body = ErrorResponse),
        (status = 403, description = "The visitor may not use this applet", body = ErrorResponse),
        (status = 404, description = "No such applet, or taken down", body = ErrorResponse),
        (status = 503, description = "The applet is paused", body = ErrorResponse)
    )
)]
pub async fn session(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> ServerResult<Json<SessionBody>> {
    let caller = caller(&state, &headers, &id).await?;
    let applet = &caller.applet;
    let account = applet_auth(applet, state.get_realm_id()).is_some();
    let can_submit = account && applet.grants.submissions.is_some();
    let can_run = can_submit
        && workflow_grant(applet).is_ok()
        && run_allowed(&state, applet, caller.visit.guest)
            .await
            .is_ok();
    let caps = caps(applet, caller.visit.guest);
    let upload_bytes = match (&applet.guests, caller.visit.guest) {
        (Some(policy), true) => Some(policy.file_bytes),
        _ => applet.grants.limits.upload_bytes,
    };
    let expiry_days = (applet.guests.as_ref())
        .map(|policy| policy.expiry_days)
        .filter(|days| caller.visit.guest && *days > 0);
    Ok(Json(SessionBody {
        applet_id: applet.applet_id.to_string(),
        pseudonym: caller.visit.pseudonym,
        guest: caller.visit.guest,
        user_id: caller.user_id,
        previewer: caller.previewer,
        can_submit,
        can_run,
        upload_bytes,
        expiry_days,
        caps: CapsBody {
            hourly: caps.hourly,
            daily: caps.daily,
            applet_daily: caps.applet_daily,
        },
    }))
}

#[utoipa::path(
    post,
    path = "/edge/v1/applets/{applet_id}/uploads",
    operation_id = "upload_applet_file",
    tag = "applets",
    summary = "Take in a visitor's file",
    description = r#"Writes the request body as one file below the visitor's folder of the applet's submission folder.

**Authentication**: as for `GET /edge/v1/applets/{applet_id}/session`.

**Behavior**
- The file is written as the applet's own account, which holds WRITE only below the approved
  submission folder.
- Each upload counts against the visitor's hourly and daily caps and the applet's daily cap,
  except one that full storage or a placement rule refuses;
  a guest is held to the guest policy's file size."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        UploadQuery
    ),
    request_body(content = Vec<u8>, content_type = "application/octet-stream"),
    responses(
        (status = 201, description = "The stored file", body = HandInBody),
        (status = 400, description = "No file name, or no Content-Length", body = ErrorResponse),
        (status = 401, description = "No valid edge key, or neither visitor nor allowed guest", body = ErrorResponse),
        (status = 403, description = "No submission folder, no approved account, or no access", body = ErrorResponse),
        (status = 404, description = "No such applet", body = ErrorResponse),
        (status = 409, description = "The group's storage is full, or a placement rule refuses it", body = ErrorResponse),
        (status = 413, description = "The file is larger than the session's `upload_bytes`", body = ErrorResponse),
        (status = 503, description = "The applet is paused", body = ErrorResponse)
    )
)]
pub async fn upload(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<UploadQuery>,
    body: Body,
) -> ServerResult<(StatusCode, Json<HandInBody>)> {
    let caller = caller(&state, &headers, &id).await?;
    let name = query.name.rsplit('/').next().unwrap_or_default().trim();
    if name.is_empty() || name == "." || name == ".." {
        return Err(ServerError::BadRequestReason("name a file".to_string()));
    }
    let size = (headers.get(header::CONTENT_LENGTH))
        .and_then(|value| value.to_str().ok()?.parse().ok())
        .ok_or_else(|| ServerError::BadRequestReason("send a Content-Length".to_string()))?;
    let body = upload_body_stream(body, tokio::time::Instant::now() + UPLOAD_TIME);
    hand_in(&state, caller, (name, size, body), None).await
}

#[utoipa::path(
    post,
    path = "/edge/v1/applets/{applet_id}/submissions",
    tag = "applets",
    summary = "Take in a visitor's form",
    description = r#"Writes one JSON form submission below the visitor's folder of the applet's submission folder.

**Authentication**: as for `GET /edge/v1/applets/{applet_id}/session`.

**Behavior**
- Stored as `<time>-submission.json` by the applet's own account; it counts against the same
  caps as an upload."#,
    params(("applet_id" = String, Path, description = "Applet id; an unparseable id is 404")),
    request_body(content = Object, content_type = "application/json",
        example = json!({"sample": "soil-07", "depth_cm": 20})),
    responses(
        (status = 201, description = "The stored submission", body = HandInBody),
        (status = 400, description = "Malformed body", body = ErrorResponse),
        (status = 401, description = "No valid edge key, or neither visitor nor allowed guest", body = ErrorResponse),
        (status = 403, description = "No submission folder, no approved account, or no access", body = ErrorResponse),
        (status = 404, description = "No such applet", body = ErrorResponse),
        (status = 409, description = "The group's storage is full, or a placement rule refuses it", body = ErrorResponse),
        (status = 413, description = "The form is larger than the session's `upload_bytes`", body = ErrorResponse),
        (status = 503, description = "The applet is paused", body = ErrorResponse)
    )
)]
pub async fn submit(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    JsonBody(form): JsonBody<serde_json::Value>,
) -> ServerResult<(StatusCode, Json<HandInBody>)> {
    let caller = caller(&state, &headers, &id).await?;
    let files = submission_files(&caller.applet, &form)?;
    let bytes =
        serde_json::to_vec(&form).map_err(|error| ServerError::InternalError(error.into()))?;
    let (size, body) = (bytes.len() as u64, BackendStream::once(Bytes::from(bytes)));
    let form = ("submission.json", size, body);
    hand_in(&state, caller, form, Some(files)).await
}

#[utoipa::path(
    get,
    path = "/edge/v1/applets/{applet_id}/runs",
    operation_id = "list_applet_runs",
    tag = "applets",
    summary = "List a visitor's runs for an applet",
    description = r#"Lists runs started for this visitor by the applet or by an automation triggered by their submission.

**Authentication**: as for `GET /edge/v1/applets/{applet_id}/session`.

**Behavior**
- Only runs whose results stay below the visitor's own folder are returned; downstream automation
  delivery targets outside the visitor's folder are never exposed."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        RunsQuery
    ),
    responses(
        (status = 200, description = "One page of the visitor's runs, newest first", body = RunPageBody),
        (status = 400, description = "Invalid cursor", body = ErrorResponse),
        (status = 401, description = "No valid edge key, or neither visitor nor allowed guest", body = ErrorResponse),
        (status = 403, description = "The visitor may not use this applet", body = ErrorResponse),
        (status = 404, description = "No such applet", body = ErrorResponse),
        (status = 503, description = "The applet is paused", body = ErrorResponse)
    )
)]
pub async fn list_runs(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<RunsQuery>,
) -> ServerResult<Json<RunPageBody>> {
    let caller = caller(&state, &headers, &id).await?;
    let cursor = query
        .cursor
        .as_deref()
        .map(|raw| {
            Ulid::from_string(raw)
                .map_err(|_| ServerError::BadRequestReason("cursor is not a ULID".into()))
        })
        .transpose()?;
    let limit = query.limit.unwrap_or(50);
    let list = VisitorRunsOperation::new(&caller.applet, caller.visit, cursor, limit);
    let page = drive(list, &state.get_ctx()).await.map_err(applet_error)?;
    Ok(Json(RunPageBody {
        items: page.runs.iter().map(run_body).collect(),
        next_cursor: page.next_cursor.map(|run_id| run_id.to_string()),
    }))
}

#[utoipa::path(
    post,
    path = "/edge/v1/applets/{applet_id}/runs",
    operation_id = "start_applet_run",
    tag = "applets",
    summary = "Start the applet's workflow for a visitor",
    description = r#"Starts the approved workflow version of the applet with the visitor's values and uploads.

**Authentication**: as for `GET /edge/v1/applets/{applet_id}/session`.

**Behavior**
- The run starts as the applet's own account, restricted to its approved paths; its inputs must
  be the visitor's own uploads and its results go below the visitor's folder.
- Each start counts against the visitor's caps. A guest, or any visitor of a public applet, may
  start work only when every backend of this node declares a kernel sandbox and public work.
- A tool grant cannot start runs yet."#,
    params(("applet_id" = String, Path, description = "Applet id; an unparseable id is 404")),
    request_body = RunRequestBody,
    responses(
        (status = 202, description = "The started run", body = RunBody),
        (status = 400, description = "Malformed body", body = ErrorResponse),
        (status = 401, description = "No valid edge key, or neither visitor nor allowed guest", body = ErrorResponse),
        (status = 403, description = "No granted workflow, another visitor's input, no sandbox, or no access", body = ErrorResponse),
        (status = 404, description = "No such applet", body = ErrorResponse),
        (status = 409, description = "No submission folder, a table bucket as the submission folder, or a tool grant", body = ErrorResponse),
        (status = 503, description = "The applet is paused, or this node cannot admit the run's tasks", body = ErrorResponse)
    )
)]
pub async fn start_run(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    JsonBody(body): JsonBody<RunRequestBody>,
) -> ServerResult<(StatusCode, Json<RunBody>)> {
    let caller = caller(&state, &headers, &id).await?;
    run_allowed(&state, &caller.applet, caller.visit.guest).await?;
    let mut inputs = Vec::with_capacity(body.inputs.len());
    for input in body.inputs {
        let version_id = Ulid::from_string(&input.version_id)
            .map_err(|_| ServerError::BadRequestReason("version_id is not a ULID".to_string()))?;
        inputs.push(RunInput {
            name: input.name,
            key: input.key,
            version_id,
        });
    }
    let request =
        run_request(&caller.applet, &caller.visit, body.values, inputs).map_err(applet_error)?;
    let node = (state.get_node_id(), state.get_realm_id());
    let start = VisitRunOperation::new(&caller.applet, caller.visit, node, request)
        .with_disabled_features(state.disabled_features());
    let admitted = drive(start, &state.get_ctx()).await.map_err(applet_error)?;
    Ok((StatusCode::ACCEPTED, Json(run_body(&admitted.record))))
}

#[utoipa::path(
    get,
    path = "/edge/v1/applets/{applet_id}/runs/{run_id}",
    operation_id = "get_applet_run_status",
    tag = "applets",
    summary = "Read a visitor's run",
    description = r#"Answers the state of a run the visitor started.

**Authentication**: as for `GET /edge/v1/applets/{applet_id}/session`.

**Behavior**
- Another visitor's run, and a run of another applet, answers 404."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        ("run_id" = String, Path, description = "Run id; an unparseable id is 404")
    ),
    responses(
        (status = 200, description = "The run", body = RunBody),
        (status = 401, description = "No valid edge key, or neither visitor nor allowed guest", body = ErrorResponse),
        (status = 404, description = "No such run of this visitor", body = ErrorResponse)
    )
)]
pub async fn run_status(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path((id, run)): Path<(String, String)>,
) -> ServerResult<Json<RunBody>> {
    let caller = caller(&state, &headers, &id).await?;
    let record = visitor_record(&state, &caller, &run).await?;
    Ok(Json(run_body(&record)))
}

#[utoipa::path(
    get,
    path = "/edge/v1/applets/{applet_id}/runs/{run_id}/results",
    tag = "applets",
    summary = "List the result files of a visitor's run",
    description = r#"Lists the output files of a run the visitor started, each pinned to its exact version.

**Authentication**: as for `GET /edge/v1/applets/{applet_id}/session`.

**Behavior**
- The list is empty until the run produced outputs; every file lies below the visitor's folder."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        ("run_id" = String, Path, description = "Run id; an unparseable id is 404")
    ),
    responses(
        (status = 200, description = "The result files", body = Vec<RunFileBody>,
            example = json!([{"name": "annotation.gff3", "bucket": "uploads",
                "key": "bakta/4f0c9d1e2b3a495867788990aabbccdd/runs/annotation.gff3",
                "version_id": "01K8W1C0000000000000000000", "size": 2048,
                "digest": "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"}])),
        (status = 401, description = "No valid edge key, or neither visitor nor allowed guest", body = ErrorResponse),
        (status = 404, description = "No such run of this visitor", body = ErrorResponse)
    )
)]
pub async fn run_results(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path((id, run)): Path<(String, String)>,
) -> ServerResult<Json<Vec<RunFileBody>>> {
    let caller = caller(&state, &headers, &id).await?;
    let record = visitor_record(&state, &caller, &run).await?;
    let files = (record.outputs.into_iter())
        .map(|file| RunFileBody {
            name: file.name,
            bucket: file.bucket,
            key: file.key,
            version_id: file.version_id,
            size: file.size,
            digest: file.digest,
        })
        .collect();
    Ok(Json(files))
}

/// One caller through the edge: the applet as it serves now and who is visiting.
struct Caller {
    applet: Applet,
    visit: Visit,
    user_id: Option<String>,
    /// The visitor may see private versions, as a creator or approver does.
    previewer: bool,
}

/// Checks the edge key, what the applet serves and who may use it: a signed-in visitor by the
/// applet's access, else a guest where the node and the applet allow guests.
async fn caller(state: &ServerState, headers: &HeaderMap, id: &str) -> ServerResult<Caller> {
    let settings = edge_auth(state, headers)?.clone();
    let id = applet_id(id)?;
    let load = drive(LoadAppletOperation::new(id), &state.get_ctx()).await;
    let applet = load.map_err(applet_error)?.ok_or(ServerError::NotFound)?;
    let visitor = visitor(state, headers, id).await;
    let previewer = previewer(state, &applet, visitor.as_ref()).await;
    let serving = super::serving(state, &applet).await?;
    let allowed = match (serving, applet.access, &visitor) {
        (Serving::Live { .. }, Access::Public, _) => true,
        (Serving::Live { .. }, Access::GroupMembers, Some(visitor)) => {
            let check = AppletAccessOperation::new(visitor, id, Need::Read);
            drive(check, &state.get_ctx()).await.is_ok()
        }
        (Serving::Live { .. } | Serving::Preview { .. }, _, _) => previewer,
        (Serving::Gone, ..) => return Err(ServerError::NotFound),
        _ => {
            let reason = "the applet is paused".to_string();
            return Err(ServerError::ServiceUnavailableReason(reason));
        }
    };
    if !allowed {
        return Err(ServerError::Forbidden);
    }
    let salt = &applet.visitor_salt;
    let (visit, user_id) = match &visitor {
        Some(visitor) => {
            let pseudonym = pseudonym(salt, &visitor.user_id);
            let visit = Visit {
                pseudonym,
                guest: false,
            };
            (visit, Some(visitor.user_id.to_string()))
        }
        None if settings.guests && applet.guests.is_some() => {
            let guest = guest_id(headers).ok_or(ServerError::Unauthorized)?;
            let visit = Visit {
                pseudonym: guest_pseudonym(salt, &guest),
                guest: true,
            };
            (visit, None)
        }
        None => return Err(ServerError::Unauthorized),
    };
    Ok(Caller {
        applet,
        visit,
        user_id,
        previewer,
    })
}

/// The guest session id the edge sealed in its host-bound cookie, stored only as a salted hash.
fn guest_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-aruna-guest")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

/// Workflows must be on for the applet's group, and a guest or any visitor of a public applet
/// needs every backend of this node to declare a kernel sandbox and public work.
async fn run_allowed(state: &ServerState, applet: &Applet, guest: bool) -> ServerResult<()> {
    let workflows = aruna_core::structs::identity::features::Feature::Workflows;
    crate::features::require(state, workflows, Some(applet.group_id)).await?;
    if guest || applet.access == Access::Public {
        let backends = drive(SandboxOperation, &state.get_ctx())
            .await
            .map_err(applet_error)?;
        if !public_ready(&backends) {
            return Err(ServerError::Forbidden);
        }
    }
    Ok(())
}

async fn hand_in(
    state: &ServerState,
    caller: Caller,
    file: (&str, u64, ByteStream),
    submission: Option<Vec<SubmissionFile>>,
) -> ServerResult<(StatusCode, Json<HandInBody>)> {
    let node = git_node(state);
    let mut intake = IntakeOperation::new(&node, &caller.applet, caller.visit, file)
        .with_disabled_features(state.disabled_features());
    if let Some(files) = submission {
        intake = intake.with_submission(files);
    }
    let stored: StoredObject = drive(intake, &state.get_ctx())
        .await
        .map_err(applet_error)?;
    Ok((
        StatusCode::CREATED,
        Json(HandInBody {
            bucket: stored.bucket,
            key: stored.key,
            version_id: stored.version_id.to_string(),
            size: stored.size,
        }),
    ))
}

fn submission_files(
    applet: &Applet,
    form: &serde_json::Value,
) -> ServerResult<Vec<SubmissionFile>> {
    let Some(items) = form.get("files").and_then(serde_json::Value::as_array) else {
        return Ok(Vec::new());
    };
    let default_bucket = applet
        .grants
        .submissions
        .as_ref()
        .map(|folder| folder.bucket.as_str())
        .unwrap_or_default();
    let mut files = Vec::new();
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let (Some(key), Some(ver)) = (
            obj.get("key").and_then(serde_json::Value::as_str),
            obj.get("version_id").and_then(serde_json::Value::as_str),
        ) else {
            continue;
        };
        let version_id = Ulid::from_string(ver)
            .map_err(|_| ServerError::BadRequestReason("file version_id is not a ULID".into()))?;
        let name = obj
            .get("name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(key)
            .to_string();
        let bucket = obj
            .get("bucket")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(default_bucket)
            .to_string();
        files.push(SubmissionFile {
            name,
            bucket,
            key: key.to_string(),
            version_id,
        });
    }
    Ok(files)
}

fn empty_values() -> serde_json::Value {
    serde_json::json!({})
}

fn run_body(record: &aruna_core::structs::execution::workflow_run::WorkflowRunRecord) -> RunBody {
    RunBody {
        run_id: record.run_id.to_string(),
        state: record.state.as_str().to_string(),
        created_at: rfc3339(record.created_at_ms),
        finished_at: record.finished_at_ms.map(rfc3339),
        error: record.error.clone(),
    }
}

/// A run of this applet belonging to this visitor; any other run reads as missing.
async fn visitor_record(
    state: &ServerState,
    caller: &Caller,
    run: &str,
) -> ServerResult<aruna_core::structs::execution::workflow_run::WorkflowRunRecord> {
    let run_id = Ulid::from_string(run).map_err(|_| ServerError::NotFound)?;
    let read = VisitorRunOperation::new(&caller.applet, caller.visit.clone(), run_id);
    drive(read, &state.get_ctx()).await.map_err(applet_error)
}

#[cfg(test)]
mod tests {
    use aruna_api::server::{Server, ServerConfig};
    use aruna_compute::registry::ExecutorRegistry;
    use aruna_core::applet::record::{
        Embedding, Folder, Grants, GuestPolicy, Lifecycle, SubmissionReceipt, applet_key,
        submission_key,
    };
    use aruna_core::applet::settings::{AppletSettings, HostingSettings};
    use aruna_core::effects::StorageEffect;
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::keyspaces::{APPLETS_KEYSPACE, REALM_CONFIG_KEYSPACE};
    use aruna_core::listener::MAX_BODY_SIZE;
    use aruna_core::structs::checksum::Hasher;
    use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
    use aruna_core::structs::identity::features::{Feature, FeatureMode};
    use aruna_core::user::id::UserId;
    use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect, WorkflowHost};
    use aruna_ops_work::applets::AppletError;
    use aruna_ops_work::applets::expiry::ExpireGuestsOperation;
    use aruna_runner::testing::read_value;
    use tower::ServiceExt;

    use super::*;
    use crate::routes::applets::{applet_body, realm_config};
    use crate::tests::distributed::{BUCKET, node_state, write};
    use crate::tests::realms::admin_state;
    use crate::tests::routes::test_state;

    struct Idle;

    #[async_trait::async_trait]
    impl WorkflowHost for Idle {
        async fn serve(&self, effect: WorkflowEffect) -> WorkflowAnswer {
            effect.unavailable()
        }
    }

    fn sample_applet(state: &ServerState, admin: UserId, access: Access) -> Applet {
        Applet {
            applet_id: Ulid::generate(),
            group_id: Ulid::generate(),
            name: "Bakta".into(),
            slug: "bakta".into(),
            host: "bakta.apps.example.net".into(),
            repository: None,
            host_node: state.get_node_id(),
            lifecycle: Lifecycle::Live,
            access,
            live: Some(1),
            versions: Vec::new(),
            drafts: Vec::new(),
            grants: Grants::default(),
            embedding: Embedding::default(),
            guests: None,
            domains: Vec::new(),
            pending: None,
            account: None,
            role_id: None,
            visitor_salt: [0; 32],
            created_by: admin,
            created_at_ms: 0,
            revision: 1,
            automations: Vec::new(),
        }
    }

    #[tokio::test]
    async fn run_needs_gates() {
        // `session` reports `can_run` from the same gate a start passes. The node runs workflows
        // but has no backend, so none declares a sandbox for public work.
        let (_dir, base, admin) = admin_state().await;
        let mut context = (*base.get_ctx()).clone();
        let registry = ExecutorRegistry::new().with_workflow(Arc::new(Idle));
        context.compute_handle = Some(Arc::new(registry));
        let user_node = NodeCapabilities::user_node(base.get_realm_id()).unwrap();
        let (realm_id, node_id) = (base.get_realm_id(), base.get_node_id());
        let state = test_state(Arc::new(context), realm_id, node_id, user_node).await;
        let members = sample_applet(&state, admin, Access::GroupMembers);
        let public = sample_applet(&state, admin, Access::Public);
        let mut config = realm_config(&state).await.unwrap();
        let actor = Actor {
            node_id: state.get_node_id(),
            user_id: admin,
            realm_id: state.get_realm_id(),
        };
        let on = FeatureMode::Scoped {
            default: true,
            groups: Default::default(),
        };
        config.features.insert(Feature::Runs, on.clone());
        for (enabled, mode) in [(false, FeatureMode::ForcedOff), (true, on)] {
            config.features.insert(Feature::Workflows, mode);
            let written = state
                .get_ctx()
                .storage_handle
                .send_storage_effect(StorageEffect::Write {
                    key_space: REALM_CONFIG_KEYSPACE,
                    key: state.get_realm_id().as_bytes().to_vec().into(),
                    value: config.to_bytes(&actor).unwrap().into(),
                    txn_id: None,
                })
                .await;
            assert!(matches!(
                written,
                Event::Storage(StorageEvent::WriteResult { .. })
            ));
            let answer = run_allowed(&state, &members, false).await;
            match enabled {
                true => assert!(answer.is_ok(), "{answer:?}"),
                false => assert!(matches!(answer, Err(ServerError::FeatureOff(..)))),
            }
            for (applet, guest) in [(&public, false), (&members, true)] {
                let answer = run_allowed(&state, applet, guest).await;
                let refused = match enabled {
                    true => matches!(answer, Err(ServerError::Forbidden)),
                    false => matches!(answer, Err(ServerError::FeatureOff(..))),
                };
                assert!(refused, "{answer:?}");
            }
        }
    }

    /// A REST server with a public applet that takes files of at most 3 MiB from guests and keeps
    /// them for a day, in a group with `quota` bytes.
    async fn guest_server(quota: Option<u64>) -> (Arc<ServerState>, axum::Router, Applet) {
        let node = node_state().await;
        let (realm_id, node_id) = (node.owner.realm_id, node.state.get_node_id());
        let user_node = NodeCapabilities::user_node(realm_id).unwrap();
        let edge_key = Hasher::new_with_bytes(b"edge-secret").to_map();
        let hosting = HostingSettings {
            applet_domain: "apps.example.net".into(),
            edge_key_sha256: edge_key["sha256"].as_slice().try_into().unwrap(),
            custom_domains: false,
            guests: true,
            embedding: false,
            max_origins: 1,
            portal_origin: None,
            protected_hosts: Vec::new(),
        };
        let state = test_state(node.state.get_ctx(), realm_id, node_id, user_node)
            .await
            .with_applets(AppletSettings {
                hosting: Some(hosting),
                building: None,
            });
        let mut config = realm_config(&state).await.unwrap();
        let on = FeatureMode::Scoped {
            default: true,
            groups: Default::default(),
        };
        config.features.insert(Feature::Applets, on);
        config.quota.default_quota_bytes = quota;
        let actor = Actor {
            node_id,
            user_id: node.owner.user_id,
            realm_id,
        };
        let key = realm_id.as_bytes().to_vec();
        let value = config.to_bytes(&actor).unwrap();
        write(&state, REALM_CONFIG_KEYSPACE, key, value).await;
        let mut applet = sample_applet(&state, node.owner.user_id, Access::Public);
        applet.group_id = node.group_id;
        applet.account = Some(node.owner.user_id);
        applet.role_id = Some(Ulid::from_bytes([1; 16]));
        applet.grants.submissions = Some(Folder {
            bucket: BUCKET.into(),
            prefix: "in".into(),
        });
        applet.guests = Some(GuestPolicy {
            enabled_by: node.owner.user_id,
            in_frames: false,
            cpu_cores: 1,
            ram_bytes: 1,
            walltime_ms: 1,
            file_bytes: 3 << 20,
            hourly: 5,
            daily: 5,
            expiry_days: 1,
        });
        let key = applet_key(applet.applet_id).to_vec();
        write(&state, APPLETS_KEYSPACE, key, applet.to_bytes().unwrap()).await;
        let config = ServerConfig {
            http_addr: "127.0.0.1:0".parse().unwrap(),
            max_body_size: MAX_BODY_SIZE,
            cors: Default::default(),
        };
        let state = Arc::new(state);
        let router = Server::new(state.clone(), config).build_router();
        (state, router, applet)
    }

    /// The status and body `router` answers a guest at `path` of the applet.
    async fn guest_call(
        router: axum::Router,
        applet: &Applet,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> (StatusCode, serde_json::Value) {
        let uri = format!("/api/v1/edge/v1/applets/{}/{path}", applet.applet_id);
        let method = if body.is_some() { "POST" } else { "GET" };
        let body = body.unwrap_or_default();
        let request = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header("x-aruna-edge-key", "edge-secret")
            .header("x-aruna-guest", "guest")
            .header(axum::http::header::CONTENT_LENGTH, body.len())
            .body(axum::body::Body::from(body))
            .unwrap();
        let response = router.oneshot(request).await.unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
        let text = String::from_utf8(body.unwrap().to_vec()).unwrap();
        let body = serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text));
        (status, body)
    }

    async fn guest_upload(size: usize, quota: Option<u64>) -> (StatusCode, serde_json::Value) {
        let (_state, router, applet) = guest_server(quota).await;
        let body = Some(vec![7; size]);
        guest_call(router, &applet, "uploads?name=reads.fasta", body).await
    }

    // A plain upload of a guest leaves a receipt, the proof that its expiry needs.
    #[tokio::test]
    async fn guest_upload_receipted() {
        let (state, router, applet) = guest_server(None).await;
        let body = Some(vec![7; 10]);
        let (status, body) = guest_call(router, &applet, "uploads?name=a.fasta", body).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let version_id = Ulid::from_string(body["version_id"].as_str().unwrap()).unwrap();
        let key = submission_key(applet.applet_id, version_id).to_vec();
        let row = read_value(&state.get_ctx().storage_handle, APPLETS_KEYSPACE, key).await;
        let receipt = SubmissionReceipt::from_bytes(&row.expect("a receipt")).unwrap();
        assert!(receipt.guest && receipt.files.is_empty());
        assert_eq!(receipt.key, body["key"].as_str().unwrap());
    }

    // The visitor's page gets the number of days, the applet the first moment of a deletion.
    #[tokio::test]
    async fn answers_name_days() {
        let (state, router, mut applet) = guest_server(None).await;
        let (status, body) = guest_call(router, &applet, "session", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["expiry_days"], 1);
        let before = applet_body(&state, &applet).await.unwrap();
        assert_eq!(before.guest_deletion_at, None);
        let first_pass = ExpireGuestsOperation::new(&applet, state.get_realm_id(), 1_000);
        drive(first_pass, &state.get_ctx()).await.unwrap();
        applet.guests = None;
        let after = applet_body(&state, &applet).await.unwrap();
        let first = Some("1970-01-02T00:00:01+00:00".to_string());
        assert_eq!(after.guest_deletion_at, first);
        applet.lifecycle = Lifecycle::TakenDown;
        let ended = applet_body(&state, &applet).await.unwrap();
        assert_eq!(ended.guest_deletion_at, None);
    }

    // A paused applet says that a person switched its account off, not that its own pause did.
    #[tokio::test]
    async fn names_stopped_account() {
        use aruna_core::keyspaces::USER_KEYSPACE;
        use aruna_core::structs::identity::user::User;
        use aruna_core::user::validation::{DEACTIVATED_ATTRIBUTE, STOPPED_BY_INSTALL};
        let (state, _, mut applet) = guest_server(None).await;
        let account = UserId::local(applet.applet_id, state.get_realm_id());
        applet.account = Some(account);
        applet.lifecycle = Lifecycle::Paused;
        let actor = Actor {
            node_id: state.get_node_id(),
            user_id: account,
            realm_id: state.get_realm_id(),
        };
        for (value, named) in [("true", true), (STOPPED_BY_INSTALL, false)] {
            let user = User {
                user_id: account,
                name: "applet".into(),
                subject_ids: Vec::new(),
                alias_user_ids: Default::default(),
                attributes: [(DEACTIVATED_ATTRIBUTE.to_string(), value.to_string())].into(),
            };
            let row = user.to_bytes(&actor).unwrap();
            write(&state, USER_KEYSPACE, account.to_bytes(), row).await;
            let body = applet_body(&state, &applet).await.unwrap();
            assert_eq!(body.account_off, named, "{value}");
        }
    }

    // The applet's own file size decides, never the general body limit of the REST server.
    #[tokio::test]
    async fn large_upload_stored() {
        let (status, body) = guest_upload(2 << 20, None).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        assert_eq!(body["size"], 2 << 20);
        let (status, body) = guest_upload(4 << 20, None).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
        assert_eq!(body["code"], "Payload too large");
    }

    // A full group is told as such, as for an upload through a share link.
    #[tokio::test]
    async fn full_group_named() {
        let (status, body) = guest_upload(10, Some(1)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body["error"].as_str().unwrap().contains("quota"), "{body}");
    }

    #[test]
    fn storage_not_missing() {
        // A failed run read is a server fault, never a missing run.
        let error = applet_error(AppletError::Storage("disk".into()));
        assert!(matches!(error, ServerError::InternalError(_)));
        assert!(matches!(
            applet_error(AppletError::NotFound),
            ServerError::NotFound
        ));
        // A node that cannot admit the run says why, as a 503.
        let reason = applet_error(AppletError::Unavailable("busy".into()));
        assert!(matches!(reason, ServerError::ServiceUnavailableReason(text) if text == "busy"));
    }
}
