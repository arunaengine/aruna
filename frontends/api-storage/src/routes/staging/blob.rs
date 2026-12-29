//! Serves the single-object staging route, which snapshots or references one source object.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{ApiStagingStrategy, ensure_source_permission};
use crate::auth::{
    RealmAuth, ValidatedBearer, blob_permission_path, ensure_permission, parse_connector_id,
    parse_group_id,
};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::routes::relay::{relay_json, rest_target};
use crate::server::state::ServerState;
use aruna_core::live_version::LiveVersionInput;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_ops_data::replication::live_queue::QueueLiveOperation;
use aruna_ops_data::s3::object::reference::{
    MaterializeReferenceInput, MaterializeReferenceOperation,
};
use aruna_ops_data::staging::snapshot::{MaterializeSnapshotInput, stage_snapshot_blob};
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_runner::driver::{drive, node_routing};
use axum::extract::State;
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tracing::warn;
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[schema(as = StageBlobTargetRequest)]
pub struct StageTargetRequest {
    pub group_id: String,
    pub connector_id: String,
    pub source_path: String,
    pub bucket: String,
    pub key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "strategy", rename_all = "snake_case")]
#[schema(as = StageBlobRequest)]
pub enum StageRequest {
    Snapshot(StageTargetRequest),
    Reference(StageTargetRequest),
    Sync(StageTargetRequest),
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[schema(as = StageBlobResponse)]
pub struct StageResponse {
    pub strategy: ApiStagingStrategy,
    pub bucket: String,
    pub key: String,
    pub version_id: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<String>,
}

#[utoipa::path(
    post,
    path = "/data/staging",
    tag = "data/staging",
    summary = "Stage a single source object into a bucket",
    description = r#"Stages one source object into a bucket, either by copying its bytes now or by recording a pointer.

**Authentication**: realm bearer token with WRITE on the target bucket key and READ on the
connector's source path, both checked against the concrete path rather than a prefix alone.

**Behavior**
- `snapshot` reads the object from the source connector and commits its bytes to this node's storage
  before answering, so it is as slow as the transfer.
- `reference` records the object as a pointer to its source and copies nothing, so the bytes are
  fetched on demand at read time.
- `sync` is accepted by the schema but not implemented and always fails.
- A 201 means the new version is committed here and immediately readable through S3; propagating it
  to any sync target is queued afterwards and neither awaited nor reported here.
- In a distributed bucket only the coordinator of the key's range writes. Another member relays
  the request there with the caller's bearer token, and the coordinator checks it again. An
  unreachable coordinator answers 503 and the write is not queued.

**Limits**
- A snapshot is charged against the realm's quota ceiling for the group."#,
    request_body(
        content = StageRequest,
        description = "The staging strategy and the source and target it applies to",
        example = json!({
            "strategy": "snapshot",
            "group_id": "01JABCDEF0123456789ABCDEFG",
            "connector_id": "01JCONNECTOR0123456789ABCD",
            "source_path": "refseq/2026/genome.fna.gz",
            "bucket": "research-raw",
            "key": "genomes/2026/genome.fna.gz"
        })
    ),
    responses(
        (
            status = 201,
            description = "The object version committed on this node; content type, entity tag and modification time are echoed from the source when it reported them",
            body = StageResponse,
            example = json!({
                "strategy": "snapshot",
                "bucket": "research-raw",
                "key": "genomes/2026/genome.fna.gz",
                "version_id": "01JVERSION0123456789ABCDE",
                "size": 1048576,
                "content_type": "application/gzip",
                "etag": "9b2cf5d8a1e04c7fb3d20e6a5c81f47b",
                "last_modified": "2026-04-09T14:23:11.123+00:00"
            })
        ),
        (status = 400, description = "Malformed body, the group or connector id does not parse, the source path is empty, absolute or contains a `.` or `..` segment, the key is too long for the group's storage, or a placement rule refuses this node (`placement_policy_denied`)", body = ErrorResponse),
        (status = 403, description = "Token from another realm, no WRITE on the target key or READ on the source path, or the snapshot would exceed the group's quota ceiling", body = ErrorResponse),
        (status = 404, description = "The bucket is unknown to this node or belongs to another group, the connector does not exist, or the source object is absent", body = ErrorResponse),
        (status = 409, description = "The storage behind the bucket is full, another write took the key meanwhile, or the bucket is being deleted; or `table_bucket`: a linked file goes to a table bucket", body = ErrorResponse),
        (status = 501, description = "The `sync` strategy is declared but not implemented", body = ErrorResponse),
        (status = 502, description = "The source connector could not be read; nothing was staged and the caller may retry", body = ErrorResponse),
        (status = 503, description = "The coordinator of the key's distributed range is unreachable, the bucket is not active yet, a permanent deletion suspends its writes, a placement rule cannot be read, or the usage is being counted anew; retry later", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn stage_blob(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    headers: axum::http::HeaderMap,
    JsonBody(request): JsonBody<StageRequest>,
) -> ServerResult<(StatusCode, Json<StageResponse>)> {
    // A member that does not coordinate the key's range relays the write with the bearer.
    if let StageRequest::Snapshot(target) | StageRequest::Reference(target) = &request {
        let bucket_info = bucket_info(&state, &target.bucket).await?;
        let forward = rest_target(&state, &bucket_info, &target.key, &headers).await?;
        if let Some(forward) = forward {
            let path = "/data/staging";
            let (status, answer) =
                relay_json(&state, &forward, path, bearer.as_ref(), &request).await?;
            return Ok((status, Json(answer)));
        }
    }

    match request {
        StageRequest::Snapshot(request) => snapshot_blob(state, auth, request).await,
        StageRequest::Reference(request) => reference_blob(state, auth, request).await,
        StageRequest::Sync(_) => Err(ServerError::Unimplemented),
    }
}

pub(super) async fn snapshot_blob(
    state: Arc<ServerState>,
    auth: AuthContext,
    request: StageTargetRequest,
) -> ServerResult<(StatusCode, Json<StageResponse>)> {
    let group_id = parse_group_id(&request.group_id)?;
    let connector_id = parse_connector_id(&request.connector_id)?;
    let bucket_info = bucket_info(&state, &request.bucket).await?;
    if bucket_info.group_id != group_id {
        return Err(ServerError::NotFound);
    }

    ensure_permission(
        &state,
        &auth,
        blob_permission_path(&state, group_id, &request.bucket, &request.key),
        Permission::WRITE,
    )
    .await?;
    ensure_source_permission(&state, &auth, group_id, connector_id, &request.source_path).await?;

    let quota_ceiling = resolve_quota_ceiling(&state, group_id).await?;

    let result = drive(
        stage_snapshot_blob(
            &node_routing(&state.get_ctx()),
            MaterializeSnapshotInput {
                job_id: None,
                group_id,
                user_id: auth.user_id,
                realm_id: state.get_realm_id(),
                node_id: state.get_node_id(),
                connector_id,
                source_path: request.source_path,
                bucket: request.bucket.clone(),
                key: request.key.clone(),
                quota_ceiling,
                retry_key: None,
                expected_bucket: bucket_info,
                restrictions: auth.path_restrictions.clone(),
                expected_checksums: Vec::new(),
            },
        ),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;

    queue_live_replication(
        &state,
        auth,
        request.bucket.clone(),
        request.key.clone(),
        result.version_id,
        false,
    )
    .await;

    Ok((
        StatusCode::CREATED,
        Json(StageResponse {
            strategy: ApiStagingStrategy::Snapshot,
            bucket: request.bucket,
            key: request.key,
            version_id: result.version_id.to_string(),
            size: result.location.blob_size,
            content_type: result.source_metadata.content_type,
            etag: result.source_metadata.etag,
            last_modified: result.source_metadata.last_modified.map(format_system_time),
        }),
    ))
}

pub(super) async fn reference_blob(
    state: Arc<ServerState>,
    auth: AuthContext,
    request: StageTargetRequest,
) -> ServerResult<(StatusCode, Json<StageResponse>)> {
    let group_id = parse_group_id(&request.group_id)?;
    let connector_id = parse_connector_id(&request.connector_id)?;
    let bucket_info = bucket_info(&state, &request.bucket).await?;
    if bucket_info.group_id != group_id {
        return Err(ServerError::NotFound);
    }

    ensure_permission(
        &state,
        &auth,
        blob_permission_path(&state, group_id, &request.bucket, &request.key),
        Permission::WRITE,
    )
    .await?;
    ensure_source_permission(&state, &auth, group_id, connector_id, &request.source_path).await?;

    let materialize = MaterializeReferenceOperation::new(
        MaterializeReferenceInput {
            job_id: None,
            group_id,
            user_id: auth.user_id,
            realm_id: state.get_realm_id(),
            node_id: state.get_node_id(),
            connector_id,
            source_path: request.source_path,
            bucket: request.bucket.clone(),
            key: request.key.clone(),
            expected_bucket: bucket_info,
            inherited_policies: Vec::new(),
            restrictions: auth.path_restrictions.clone(),
            mirrors: Vec::new(),
        },
        std::time::SystemTime::now(),
        ulid::Ulid::generate(),
    );
    let result = drive(materialize, &state.get_ctx())
        .await
        .map_err(ServerError::from)?;

    queue_live_replication(
        &state,
        auth,
        request.bucket.clone(),
        request.key.clone(),
        result.version_id,
        false,
    )
    .await;

    Ok((
        StatusCode::CREATED,
        Json(StageResponse {
            strategy: ApiStagingStrategy::Reference,
            bucket: request.bucket,
            key: request.key,
            version_id: result.version_id.to_string(),
            size: result.source_metadata.content_length,
            content_type: result.source_metadata.content_type,
            etag: result.source_metadata.etag,
            last_modified: result.source_metadata.last_modified.map(format_system_time),
        }),
    ))
}

/// Resolves the hard byte ceiling for a group's realm-wide `logical_bytes` from
/// the realm quota config, mirroring the S3 surface's `resolve_quota_ceiling`.
/// `None` means the group is unlimited.
async fn resolve_quota_ceiling(
    state: &ServerState,
    group_id: ulid::Ulid,
) -> ServerResult<Option<u64>> {
    let config = drive(
        GetConfigOperation::new(state.get_realm_id()),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| ServerError::InternalError(err.into()))?;
    Ok(config.quota.effective_group_ceiling(&group_id))
}

pub async fn queue_live_replication(
    state: &ServerState,
    auth_context: AuthContext,
    bucket: String,
    key: String,
    version_id: ulid::Ulid,
    delete_marker: bool,
) {
    if let Err(error) = drive(
        QueueLiveOperation::new(LiveVersionInput {
            local_node_id: state.get_node_id(),
            auth_context,
            bucket: bucket.clone(),
            key: key.clone(),
            version_id,
            delete_marker,
        }),
        &state.get_ctx(),
    )
    .await
    {
        warn!(
            error = %error,
            bucket,
            key,
            version_id = %version_id,
            delete_marker,
            "Failed to queue live replication after committed staging snapshot; durable obligation remains for repair"
        );
    }
}

fn format_system_time(value: std::time::SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(value).to_rfc3339()
}
