//! Serves the staging routes for single and batch stages, staging jobs and references.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod batch;
mod blob;
mod jobs;
mod references;
mod submit;

pub use self::batch::{
    StageBatchItem, StageBatchPrefix, StageBatchRequest, StageBatchResponse, StageBatchResult,
    StageBatchStatus, stage_batch,
};
pub use self::blob::{
    StageRequest, StageResponse, StageTargetRequest, queue_live_replication, stage_blob,
};
pub use self::jobs::{
    StagingErrorResponse, StagingJobQuery, StagingJobResponse, StagingListResponse,
    StagingProgressResponse, get_staging_job, list_staging_jobs,
};
pub use self::references::{
    ReferenceListEntry, ReferenceListQuery, ReferenceListResponse, list_references,
};
pub use self::submit::submit_staging;
use crate::auth::{ValidatedBearer, blob_permission_path, ensure_permission};
use crate::error::{ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::routes::relay::{RestForward, relay_json};
use crate::routes::storage::connectors::{CreateConnectorRequest, SourceConnectorResponse};
use crate::server::state::ServerState;
use aruna_core::job_request::SubmitJobError;
use aruna_core::structs::execution::table::{
    TableImport, TableSource, source_path as table_source_path,
};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_ops_data::connectors::get_connector::{GetSourceOperation, GetSourceResult};
use aruna_ops_data::distribution::routing::bound_view;
use aruna_runner::driver::drive;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use std::path::{Component, Path as FsPath};
use std::sync::Arc;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(blob::stage_blob))
        .routes(routes!(batch::stage_batch))
        .routes(routes!(jobs::list_staging_jobs, submit::submit_staging))
        .routes(routes!(jobs::get_staging_job))
        .routes(routes!(references::list_references))
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ApiStagingStrategy {
    Snapshot,
    Reference,
    Sync,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[schema(as = SubmitStagingJobResponse)]
pub struct SubmitStagingResponse {
    /// This node's job, or the first coordinator's when this node coordinates no range of a
    /// distributed bucket.
    pub job_id: String,
    /// The jobs the other coordinators of a distributed bucket run for their own keys.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub coordinator_jobs: Vec<CoordinatorJobResponse>,
}

/// A coordinator's job of a distributed bucket import, or why it was not started.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct CoordinatorJobResponse {
    pub node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The job's connector as this node stores it; a coordinator imports only with its own copy.
async fn local_connector(
    state: &ServerState,
    group_id: aruna_core::types::GroupId,
    connector_id: ulid::Ulid,
) -> ServerResult<GetSourceResult> {
    use aruna_ops_data::connectors::get_connector::{GetSourceError, GetSourceInput};
    let input = GetSourceInput {
        group_id,
        connector_id,
    };
    match drive(GetSourceOperation::new(input), &state.get_ctx()).await {
        Ok(source) => Ok(source),
        Err(GetSourceError::NotFound) => Err(ServerError::Refused(
            StatusCode::NOT_FOUND,
            "connector_not_found",
            format!(
                "connector {connector_id} is not registered on this node; register it here under \
                 the same connector_id"
            ),
        )),
        Err(error) => Err(ServerError::InternalError(error.into())),
    }
}

/// Registers a connector without credentials on another coordinator under its own id;
/// credentials are never sent, so a connector holding some must be registered there by its owner.
async fn share_connector(
    state: &ServerState,
    forward: &RestForward,
    bearer: Option<&ValidatedBearer>,
    source: &GetSourceResult,
) -> ServerResult<()> {
    if source.has_secret_config {
        return Ok(());
    }
    let connector = &source.connector;
    let request = CreateConnectorRequest {
        name: connector.name.clone(),
        kind: connector.kind.into(),
        public_config: connector.public_config.clone(),
        secret_config: Default::default(),
        connector_id: Some(connector.connector_id.to_string()),
    };
    let path = format!("/data/groups/{}/connectors", connector.group_id);
    relay_json::<SourceConnectorResponse>(state, forward, &path, bearer, &request).await?;
    Ok(())
}

/// Starts the job on every other coordinator of a distributed bucket with the caller's bearer;
/// reports whether this node coordinates a range itself.
async fn coordinator_jobs(
    state: &ServerState,
    binding: &aruna_core::structs::storage::distribution::DistributionBinding,
    (bearer, request): (Option<&ValidatedBearer>, &StageBatchRequest),
    source: &GetSourceResult,
) -> ServerResult<(bool, Vec<CoordinatorJobResponse>)> {
    let view = drive(bound_view(binding), state.get_ctx().as_ref())
        .await
        .map_err(ServerError::from)?;
    let snapshot = view.snapshot();
    // Refused before any relay, as the local job would be while a range moves away from here.
    let moving = (snapshot.lifecycle.transfers.iter()).any(|open| open.from == binding.member_id);
    if moving {
        let error = SubmitJobError::RangeMoving(binding.set_id);
        return Err(ServerError::ServiceUnavailableReason(error.to_string()));
    }
    let local = state.get_node_id();
    let (mut coordinates, mut nodes) = (false, Vec::<RestForward>::new());
    for range in &snapshot.config.ranges {
        let Some(member) = snapshot.member(range.coordinator) else {
            continue;
        };
        if member.node_id == local {
            coordinates = true;
        } else if !nodes
            .iter()
            .any(|forward| forward.node_id == member.node_id)
        {
            nodes.push(RestForward {
                set_id: binding.set_id,
                range_id: range.range_id,
                node_id: member.node_id,
            });
        }
    }
    let mut jobs = Vec::with_capacity(nodes.len());
    for forward in nodes {
        let path = "/data/staging/jobs";
        let answer = async {
            share_connector(state, &forward, bearer, source).await?;
            relay_json::<SubmitStagingResponse>(state, &forward, path, bearer, request).await
        };
        let (job_id, error) = match answer.await {
            Ok((_, answer)) => (Some(answer.job_id), None),
            Err(error) => (None, Some(error.to_string())),
        };
        jobs.push(CoordinatorJobResponse {
            node_id: forward.node_id.to_string(),
            job_id,
            error,
        });
    }
    Ok((coordinates, jobs))
}

/// Checks a table descriptor, READ on the table and WRITE on the destination bucket; the rows
/// are authorized by the job, row by row.
async fn check_table(
    state: &ServerState,
    auth: &AuthContext,
    (group_id, connector_id): (ulid::Ulid, ulid::Ulid),
    bucket: &str,
    table: &TableImport,
) -> ServerResult<()> {
    table
        .validate()
        .map_err(|error| ServerError::BadRequestReason(error.to_string()))?;
    match &table.source {
        TableSource::Connector(path) => {
            let source = local_connector(state, group_id, connector_id).await?;
            let path = table_source_path(path, source.connector.base_url().as_deref())
                .map_err(ServerError::BadRequestReason)?;
            ensure_source_permission(state, auth, group_id, connector_id, &path).await?;
        }
        TableSource::Object { bucket, key } => {
            let info = bucket_info(state, bucket).await?;
            let path = blob_permission_path(state, info.group_id, bucket, key);
            ensure_permission(state, auth, path, Permission::READ).await?;
        }
    }
    let target = blob_permission_path(state, group_id, bucket, "");
    ensure_permission(state, auth, target, Permission::WRITE).await
}

async fn ensure_source_permission(
    state: &ServerState,
    auth: &AuthContext,
    group_id: ulid::Ulid,
    connector_id: ulid::Ulid,
    source_path: &str,
) -> ServerResult<()> {
    validate_source_path(source_path)?;

    ensure_permission(
        state,
        auth,
        connector_permission_path(state, group_id, connector_id, source_path),
        Permission::READ,
    )
    .await
}

async fn ensure_prefix_permission(
    state: &ServerState,
    auth: &AuthContext,
    group_id: ulid::Ulid,
    connector_id: ulid::Ulid,
    source_prefix: &str,
) -> ServerResult<()> {
    ensure_permission(
        state,
        auth,
        connector_permission_path(state, group_id, connector_id, source_prefix),
        Permission::READ,
    )
    .await
}

fn connector_permission_path(
    state: &ServerState,
    group_id: ulid::Ulid,
    connector_id: ulid::Ulid,
    source_path: &str,
) -> String {
    format!(
        "/{}/g/{group_id}/data/{}/_sources/{connector_id}/{source_path}",
        state.get_realm_id(),
        state.get_node_id(),
    )
}

fn validate_source_path(source_path: &str) -> ServerResult<()> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err(ServerError::BadRequest);
    }

    let mut has_normal_component = false;
    if trimmed
        .split('/')
        .any(|segment| segment == "." || segment == "..")
    {
        return Err(ServerError::BadRequest);
    }
    for component in FsPath::new(trimmed).components() {
        match component {
            Component::Normal(_) => has_normal_component = true,
            Component::CurDir
            | Component::ParentDir
            | Component::RootDir
            | Component::Prefix(_) => {
                return Err(ServerError::BadRequest);
            }
        }
    }

    has_normal_component
        .then_some(())
        .ok_or(ServerError::BadRequest)
}

#[cfg(test)]
#[path = "staging_tests.rs"]
mod tests;
