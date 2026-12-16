//! Registers the staging routes and holds the shared strategy type and source path checks.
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
pub use self::submit::{CoordinatorJobResponse, SubmitStagingResponse, submit_staging};
use crate::auth::ensure_permission;
use crate::error::{ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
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
