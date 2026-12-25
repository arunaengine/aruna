//! Serves where a run id leads: its run crate, read on the node that ran it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use crate::job_service::{read_run, resolve_job_owner};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_ops_work::jobs::route::JobRouteError;
use aruna_ops_work::jobs::runs::RunReadError;
use aruna_ops_work::workflows::runs::RunAccessOperation;
use aruna_ops_work::workflows::{CatalogError, Need};
use aruna_runner::driver::drive;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::RealmAuth;
use crate::auth::ValidatedBearer;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::routes::relay::{node_directed, node_read};
use crate::server::state::ServerState;

/// How long a run read relayed to the node that ran it may take, body included.
const RELAY_DEADLINE: Duration = Duration::from_secs(30);

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(get_run))
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RunResponse {
    pub run_id: String,
    /// The submitted job; shown to the submitter only.
    pub logical_job_id: Option<String>,
    /// The run crate document, once written.
    pub run_crate: Option<String>,
    pub run_crate_iri: Option<String>,
    /// The crate's state for the submitter: `pending`, `written`, `protected`, `denied`, `failed`
    /// or `local`, with a `message` when it was not written.
    #[schema(value_type = Option<Object>)]
    pub run_crate_status: Option<serde_json::Value>,
}

#[utoipa::path(
    get,
    path = "/compute/runs/{run_id}",
    operation_id = "get_compute_run",
    tag = "compute/jobs",
    summary = "Read where a run leads",
    description = r#"Returns the run crate of one run, by the run id a file's origin names.

**Authentication**: realm bearer token. The submitter needs a token without path
restrictions; anyone else needs READ on the run crate with their own token.

**Behavior**
- The node that ran the job keeps the link, also after the job record is pruned. Any other
  node relays the call there with the caller's token.
- Runs made before links were kept answer only while their job record exists.
- A caller who may not see the run gets 404, as for job reads.
- The submitter also gets `run_crate_status`, so a crate that is still being written
  (`pending`), kept beside a protected run (`protected`), denied, failed or kept on a device
  says why instead of only being absent.
- A workflow run id of this node leads to the run's crate document too; anyone who reads the
  run sees it.

**Limits**
- One run per call."#,
    params(("run_id" = String, Path, description = "Run id, as named in a file's origin")),
    responses(
        (status = 200, description = "The run's links", body = RunResponse, example = json!({
            "run_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2",
            "logical_job_id": "01K8W1A0000000000000000000",
            "run_crate": "01K8W1C0000000000000000000",
            "run_crate_iri": "https://w3id.org/aruna/01K8W1C0000000000000000000",
            "run_crate_status": { "status": "written", "resource": "01K8W1C0000000000000000000" }
        })),
        (status = 404, description = "Unknown run, or not visible to the caller", body = ErrorResponse),
        (status = 409, description = "The read was directed at another node", body = ErrorResponse),
        (status = 503, description = "The node that ran the job did not answer", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_run(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
) -> ServerResult<Json<RunResponse>> {
    let deadline = tokio::time::Instant::now() + RELAY_DEADLINE;
    run_answer(&state, &auth, bearer, &headers, (&run_id, deadline)).await
}

/// What a reader of a workflow run of this node sees of its crate; `None` for any other id.
async fn workflow_run(
    state: &ServerState,
    auth: &AuthContext,
    run_id: &str,
) -> ServerResult<Option<RunResponse>> {
    let Ok(id) = ulid::Ulid::from_string(run_id) else {
        return Ok(None);
    };
    let access = RunAccessOperation::new(auth, id, Need::Read);
    let record = match drive(access, &state.get_ctx()).await {
        Ok((record, _)) => record,
        Err(CatalogError::NotFound | CatalogError::Forbidden) => return Ok(None),
        Err(error) => return Err(ServerError::ServiceUnavailableReason(error.to_string())),
    };
    let creator = auth.user_id == record.created_by && auth.path_restrictions.is_none();
    // A run that ended before its first attempt, or whose end nobody knows, writes no crate.
    let writes = record.provenance_crate
        && (record.state.is_active() || (record.state.is_terminal() && record.attempts > 0));
    let status = record
        .provenance_status
        .as_deref()
        .or(writes.then_some("pending"))
        .map(|status| {
            serde_json::json!({
                "status": status,
                "resource": record.provenance_document_id.map(|id| id.to_string()),
            })
        });
    Ok(Some(RunResponse {
        run_id: record.run_id.to_string(),
        logical_job_id: (record.parent_job_id.filter(|_| creator)).map(|id| id.to_string()),
        run_crate: record.provenance_document_id.map(|id| id.to_string()),
        run_crate_iri: record
            .provenance_document_id
            .map(MetadataRegistryRecord::graph_iri_for),
        run_crate_status: status.filter(|_| creator),
    }))
}

/// What the caller may see of run `run_id`, read on the node that ran it.
pub(crate) async fn run_answer(
    state: &ServerState,
    auth: &AuthContext,
    bearer: Option<ValidatedBearer>,
    headers: &HeaderMap,
    (run_id, deadline): (&str, tokio::time::Instant),
) -> ServerResult<Json<RunResponse>> {
    if let Some(answer) = workflow_run(state, auth, run_id).await? {
        return Ok(Json(answer));
    }
    let run_id = crate::jobs::parse_job_id(run_id).map_err(|_| ServerError::NotFound)?;
    let context = state.get_ctx();
    if !node_directed(state, headers)? && context.net_handle.is_some() {
        let owner = resolve_job_owner(&context, run_id)
            .await
            .map_err(|error| match error {
                JobRouteError::Unavailable(reason) => ServerError::ServiceUnavailableReason(reason),
                _ => ServerError::NotFound,
            })?;
        if owner != state.get_node_id() {
            let path = format!("/compute/runs/{run_id}");
            let answer = node_read(state, owner, &path, bearer.as_ref(), deadline).await?;
            return Ok(Json(answer));
        }
    }
    let view = read_run(&context, state.get_realm_id(), auth, run_id)
        .await
        .map_err(|error| match error {
            RunReadError::NotFound => ServerError::NotFound,
            RunReadError::Unavailable(reason) => ServerError::ServiceUnavailableReason(reason),
        })?;
    Ok(Json(RunResponse {
        run_id: view.run_id.to_string(),
        logical_job_id: view.logical_job_id.map(|id| id.to_string()),
        run_crate: view.run_crate.map(|id| id.to_string()),
        run_crate_iri: view.run_crate.map(MetadataRegistryRecord::graph_iri_for),
        run_crate_status: view.run_crate_status,
    }))
}

#[cfg(test)]
#[path = "runs_tests.rs"]
mod tests;
