//! Serves the sync routes that create, list, read, edit, run and delete bucket relationships.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::UnrestrictedAuth;
use crate::auth::{ValidatedBearer, ensure_permission, ensure_permission_with};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::routes::storage::blobs::plaintext_holder;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::id::NodeId;
use aruna_core::metadata::AuthToken;
use aruna_core::metadata::MetadataError;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{bucket_permission_path, ensure_confined_path};
use aruna_core::structs::storage::mirror_repair::SyncMirrorIntent;
use aruna_core::structs::storage::replication::ArunaArn;
use aruna_core::structs::storage::replication_queue::ReplicationMode;
use aruna_core::structs::storage::replication_queue::{ReplicateScopeInput, ReplicateScopeTarget};
use aruna_core::structs::sync_relationship::{
    ReferenceHandling, SyncMode, SyncRelationship, SyncState, SyncStatusSnapshot,
};
use aruna_ops_data::distribution::routing::bound_view;
use aruna_ops_data::replication::mirror_repair::kick::KickRepairOperation;
use aruna_ops_data::replication::mirror_repair::record::MirrorRecordOperation;
use aruna_ops_data::replication::mirror_repair::remove::RemoveMirrorOperation;
use aruna_ops_data::replication::mirror_repair::request::MirrorRequestOperation;
use aruna_ops_data::replication::mirror_repair::status::StoreStatusOperation;
use aruna_ops_data::replication::parking::AwaitingJobsOperation;
use aruna_ops_data::replication::plaintext::{
    ConsentReadOperation, ConsentStoreOperation, EncryptionCheckOperation, consent_delete,
    consent_write, relationship_consent,
};
use aruna_ops_data::replication::queue::JobStatsOperation;
use aruna_ops_data::replication::queue::QueueBlobOperation;
use aruna_ops_data::replication::sync_relationship::create::CreateRelationshipOperation;
use aruna_ops_data::replication::sync_relationship::delete::DeleteRelationshipOperation;
use aruna_ops_data::replication::sync_relationship::get::GetRelationshipOperation;
use aruna_ops_data::replication::sync_relationship::list::ListRelationshipsOperation;
use aruna_ops_data::replication::sync_relationship::remove::RemoveOutgoingOperation;
use aruna_ops_data::replication::sync_relationship::store::StoreRelationshipOperation;
use aruna_ops_data::replication::sync_relationship::{
    SyncRelationshipDirection, SyncRelationshipError, blocks_create,
};
use aruna_runner::driver::{drive, drive_retry};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::Path as StdPath;
use std::str::FromStr;
use std::sync::Arc;
use std::time::SystemTime;
use tracing::warn;
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub mod quarantine;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(create_sync, list_sync))
        .routes(routes!(get_sync, update_sync, delete_sync))
        .routes(routes!(run_sync))
}

#[derive(Debug, Clone, Deserialize, Serialize, ToSchema, PartialEq, Eq)]
pub struct SyncSourceRequest {
    pub bucket: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, ToSchema, PartialEq, Eq)]
pub struct SyncTargetRequest {
    pub node_id: String,
    pub bucket: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ApiSyncMode {
    Once,
    Reference,
    Continuous,
}

impl From<ApiSyncMode> for SyncMode {
    fn from(value: ApiSyncMode) -> Self {
        match value {
            ApiSyncMode::Once => Self::Once,
            ApiSyncMode::Reference => Self::Reference,
            ApiSyncMode::Continuous => Self::Continuous,
        }
    }
}

impl From<SyncMode> for ApiSyncMode {
    fn from(value: SyncMode) -> Self {
        match value {
            SyncMode::Once => Self::Once,
            SyncMode::Reference => Self::Reference,
            SyncMode::Continuous => Self::Continuous,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ApiReferenceHandling {
    #[default]
    Materialize,
    Preserve,
    Skip,
}

impl From<ApiReferenceHandling> for ReferenceHandling {
    fn from(value: ApiReferenceHandling) -> Self {
        match value {
            ApiReferenceHandling::Materialize => Self::Materialize,
            ApiReferenceHandling::Preserve => Self::Preserve,
            ApiReferenceHandling::Skip => Self::Skip,
        }
    }
}

impl From<ReferenceHandling> for ApiReferenceHandling {
    fn from(value: ReferenceHandling) -> Self {
        match value {
            ReferenceHandling::Materialize => Self::Materialize,
            ReferenceHandling::Preserve => Self::Preserve,
            ReferenceHandling::Skip => Self::Skip,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, ToSchema, PartialEq, Eq)]
pub struct CreateSyncRequest {
    pub source: SyncSourceRequest,
    pub target: SyncTargetRequest,
    pub mode: ApiSyncMode,
    #[serde(default)]
    pub reference_handling: ApiReferenceHandling,
    #[serde(default)]
    pub replicate_deletes: bool,
    /// Copies objects of an encrypted source bucket as plaintext when the target bucket does not
    /// encrypt. Only for a current key holder of the source bucket.
    #[serde(default)]
    pub plaintext: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SyncCountersResponse {
    pub versions_synced: u64,
    pub bytes_synced: u64,
    pub failures: u64,
    pub consecutive_failures: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SyncStatusResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_synced_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Copy jobs of this relationship that wait for the source bucket key, counted when read.
    pub awaiting_key: usize,
    pub counters: SyncCountersResponse,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SyncRelationshipResponse {
    pub id: String,
    pub source: String,
    pub target: String,
    pub mode: ApiSyncMode,
    pub reference_handling: ApiReferenceHandling,
    pub replicate_deletes: bool,
    /// A plaintext copy was asked for; it applies while its creator holds the source key.
    pub plaintext: bool,
    pub created_by: String,
    pub created_at: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    pub status: SyncStatusResponse,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SyncListResponse {
    pub outgoing: Vec<SyncRelationshipResponse>,
    pub incoming: Vec<SyncRelationshipResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SyncDetailResponse {
    pub relationship: SyncRelationshipResponse,
    pub pending_jobs: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_lag_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_synced_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SyncRunResponse {
    pub relationship_id: String,
    pub queued: usize,
}

/// The two states a caller may set. `failed` and `detached` are outcomes the
/// node records itself and are never requested.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ApiSyncState {
    Enabled,
    Paused,
}

impl From<ApiSyncState> for SyncState {
    fn from(value: ApiSyncState) -> Self {
        match value {
            ApiSyncState::Enabled => Self::Enabled,
            ApiSyncState::Paused => Self::Paused,
        }
    }
}

/// Both fields are optional; a body may carry either or both.
#[derive(Debug, Clone, Default, Deserialize, Serialize, ToSchema, PartialEq, Eq)]
pub struct UpdateSyncRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_handling: Option<ApiReferenceHandling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<ApiSyncState>,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SyncDirectionParam {
    Out,
    In,
    #[default]
    Both,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SyncListParams {
    #[serde(default)]
    pub bucket: Option<String>,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub direction: SyncDirectionParam,
}

#[utoipa::path(
    post,
    path = "/data/sync/relationships",
    tag = "data/sync",
    summary = "Create a bucket sync relationship",
    description = r#"Creates a bucket sync relationship from this node to a bucket on a target node.

**Authentication**: realm bearer token; a token confined to a path subset is refused, because this
surface cannot honor that confinement. READ on the source bucket is checked here, and the target
node checks WRITE on the target bucket before it accepts its half of the relationship.

**Behavior**
- A 201 means the relationship record is durable here and its mirror is durable on the target node;
  no data has been copied yet.
- `once` and `reference` mode queue an initial backfill run as part of creation; `continuous`
  instead replicates versions as they are written.
- `reference` mode forces `preserve` reference handling whatever the body asks for.
- An encrypting target receives each copy sealed to its own key. A locked source key leaves
  copies waiting until the next unlock of the source bucket; `status.awaiting_key` counts them.
- An encrypted source refuses a target bucket that does not encrypt unless `plaintext` is true and
  the creator is a current key holder of the source bucket, checked here and before each run. A
  refusal found later fails the relationship with `failure_reason` `plaintext_required`.
- With encryption off and no retained encrypted archives, `plaintext` has no effect.
- Completion is observed by polling the relationship, whose `pending_jobs`, `last_synced_at` and
  counters advance as replication drains.

**Limits**
- Source and target must differ.
- A second relationship with the same source, target and mode is refused with 409. One that failed
  because its creator lost the access does not count for anybody else: the files it linked keep
  their names and versions and are linked again through the new relationship. `reference` mode does
  so at once; a `continuous` one with `preserve` needs one run of the new relationship for it. The
  older relationship cannot be resumed while the new one exists.
- Bucket names must be non-empty and free of `/`, and workspace buckets are refused.
- A bucket stored on several nodes is refused as source and as target. A distributed bucket with
  one member node is refused as target only.
- A prefix, when given, must be a confined relative path. A source prefix without a slash at its end
  is one object or one folder: `raw` takes `raw` and `raw/a.txt`, never `raw-old/a.txt`.
- A create that reaches the target more than 10 s after this node gave up on it can store the
  target's mirror again after the rollback removed it. That mirror receives no data."#,
    request_body(
        content = CreateSyncRequest,
        description = "Source endpoint on this node, target endpoint on the receiving node, and the sync mode. `reference_handling` defaults to `materialize` and `replicate_deletes` to false.",
        example = json!({
            "source": {
                "bucket": "research-raw",
                "prefix": "2026/"
            },
            "target": {
                "node_id": "2a3b4c5d6e7f80910a1b2c3d4e5f60710a1b2c3d4e5f60710a1b2c3d4e5f6071",
                "bucket": "research-mirror",
                "prefix": "2026/"
            },
            "mode": "once",
            "reference_handling": "materialize",
            "replicate_deletes": false,
            "plaintext": false
        })
    ),
    responses(
        (
            status = 201,
            description = "The relationship as stored on both nodes; counters are still zero because nothing has replicated yet",
            body = SyncRelationshipResponse,
            example = json!({
                "id": "01JSYNC0123456789ABCDEFGHJ",
                "source": "arn:aruna:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8:1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978:s3/research-raw/2026/",
                "target": "arn:aruna:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8:2a3b4c5d6e7f80910a1b2c3d4e5f60710a1b2c3d4e5f60710a1b2c3d4e5f6071:s3/research-mirror/2026/",
                "mode": "once",
                "reference_handling": "materialize",
                "replicate_deletes": false,
                "plaintext": false,
                "created_by": "01JUSER01ABCDEFGHJKMNPQRST@AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
                "created_at": "2026-04-09T14:23:11.123+00:00",
                "state": "enabled",
                "status": {
                    "awaiting_key": 0,
                    "counters": {
                        "versions_synced": 0,
                        "bytes_synced": 0,
                        "failures": 0,
                        "consecutive_failures": 0
                    }
                }
            })
        ),
        (status = 400, description = "Malformed body, the endpoints are identical, a bucket name is empty or contains `/`, the bucket is a workspace bucket, the prefix is not a confined relative path, or the target node id does not parse", body = ErrorResponse),
        (
            status = 403,
            description = "Token from another realm or path-restricted, no READ on the source bucket, the target node refused the mirror, `not_holder` when `plaintext` is set and the caller is no current key holder of the encrypted source bucket, or `plaintext_required` when the encrypted source would copy into a bucket of this node that does not encrypt",
            body = ErrorResponse,
            examples(
                ("Not a key holder" = (
                    summary = "plaintext was asked for by a caller who holds no source key",
                    value = json!({"error": "the caller holds no key of bucket research-raw", "code": "not_holder"})
                )),
                ("Plaintext required" = (
                    summary = "an encrypted source would copy into a bucket that does not encrypt",
                    value = json!({"error": "an encrypted source copies into a bucket that does not encrypt only with plaintext", "code": "plaintext_required"})
                ))
            )
        ),
        (status = 404, description = "The source bucket is unknown to this node, or the target node does not know the target bucket", body = ErrorResponse),
        (status = 409, description = "A relationship with the same source, target and mode already exists, or the source or target bucket is stored on several nodes", body = ErrorResponse),
        (status = 502, description = "The target node could not be reached to store its mirror; nothing was created, a partial mirror is repaired in the background, and the caller may retry", body = ErrorResponse),
        (status = 503, description = "This node has no readable record of the members of the source bucket yet; the caller may retry", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn create_sync(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    JsonBody(request): JsonBody<CreateSyncRequest>,
) -> ServerResult<(StatusCode, Json<SyncRelationshipResponse>)> {
    let bearer = bearer.ok_or(ServerError::Unauthorized)?;
    validate_endpoint(&request.source.bucket, request.source.prefix.as_deref())?;
    validate_endpoint(&request.target.bucket, request.target.prefix.as_deref())?;

    let target_node = NodeId::from_str(&request.target.node_id)
        .map_err(|_| ServerError::BadRequestReason("invalid target node id".to_string()))?;
    let source = make_endpoint(
        state.get_realm_id(),
        state.get_node_id(),
        &request.source.bucket,
        request.source.prefix.as_deref(),
    )?;
    let target = make_endpoint(
        state.get_realm_id(),
        target_node,
        &request.target.bucket,
        request.target.prefix.as_deref(),
    )?;
    if source == target {
        return Err(ServerError::BadRequestReason(
            "sync source and target must differ".to_string(),
        ));
    }

    let source_info = bucket_info(&state, &request.source.bucket).await?;
    ensure_permission(
        &state,
        &auth,
        bucket_permission_path(
            state.get_realm_id(),
            source_info.group_id,
            state.get_node_id(),
            &request.source.bucket,
        ),
        Permission::READ,
    )
    .await?;
    if let Some(binding) = &source_info.distribution {
        let view = drive(bound_view(binding), state.get_ctx().as_ref()).await?;
        if !view.snapshot().sole_member(binding.member_id) {
            return Err(SyncRelationshipError::Distributed.into());
        }
    }
    let plaintext = match request.plaintext {
        true => plaintext_holder(&state, &request.source.bucket, auth.user_id).await?,
        false => false,
    };
    if !request.plaintext && target_node == state.get_node_id() {
        refuse_plain_target(&state, &request.source.bucket, &request.target.bucket).await?;
    }

    let mode = SyncMode::from(request.mode);
    let reference_handling = if mode == SyncMode::Reference {
        ReferenceHandling::Preserve
    } else {
        request.reference_handling.into()
    };
    let existing = list_relationships(
        &state,
        SyncRelationshipDirection::Outgoing,
        Some(request.source.bucket.clone()),
    )
    .await?;
    let relationship = SyncRelationship {
        id: Ulid::generate(),
        source,
        target,
        mode,
        reference_handling,
        reference_serving: reference_handling == ReferenceHandling::Preserve,
        replicate_deletes: request.replicate_deletes,
        created_by: auth.user_id,
        created_at: SystemTime::now(),
        state: SyncState::Enabled,
        status: SyncStatusSnapshot::default(),
    };
    let mut existing = existing.iter();
    if existing.any(|existing| blocks_create(existing, &relationship)) {
        return Err(SyncRelationshipError::Duplicate.into());
    }
    let context = state.get_ctx();
    drive(
        MirrorRecordOperation::stage(relationship.clone(), SyncMirrorIntent::Reconcile),
        &context,
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;
    if let Err(error) = create_mirror(
        &state,
        &auth,
        &bearer,
        source_info.group_id,
        relationship.clone(),
    )
    .await
    {
        let _ = drive(KickRepairOperation::new(), &context).await;
        return Err(error);
    }

    if plaintext {
        let consent = consent_write(relationship_consent(relationship.id), auth.user_id)
            .map_err(|error| ServerError::InternalError(error.into()))?;
        drive(ConsentStoreOperation::new(consent), &context)
            .await
            .map_err(|error| ServerError::InternalError(error.into()))?;
    }
    activate_sync(&state, &relationship).await?;

    if matches!(relationship.mode, SyncMode::Once | SyncMode::Reference)
        && let Err(error) = queue_relationship(&state, &auth, &relationship).await
    {
        if drive(
            MirrorRecordOperation::stage(relationship.clone(), SyncMirrorIntent::Delete),
            &context,
        )
        .await
        .is_ok()
        {
            let _ = delete_relationship(
                &state,
                relationship.clone(),
                SyncRelationshipDirection::Outgoing,
            )
            .await;
            let _ = drive(KickRepairOperation::new(), &context).await;
            if remove_mirror(&state, &relationship).await {
                clear_repair(&state, &relationship, SyncMirrorIntent::Delete).await;
            }
        }
        return Err(error);
    }

    clear_repair(&state, &relationship, SyncMirrorIntent::Reconcile).await;

    let mut response = map_relationship(&relationship);
    response.plaintext = plaintext;
    Ok((StatusCode::CREATED, Json(response)))
}

#[utoipa::path(
    get,
    path = "/data/sync/relationships",
    tag = "data/sync",
    summary = "List the sync relationships held on this node",
    description = r#"Lists the caller's own sync relationships held on this node, split by direction.

**Authentication**: realm bearer token; a token confined to a path subset is refused.

**Behavior**
- Only relationships created by the calling user are returned, so this is not a realm-wide view.
- `outgoing` holds relationships whose source bucket lives on this node, `incoming` the mirror
  records this node keeps as a replication target; one relationship therefore appears in `outgoing`
  on one node and in `incoming` on the other.
- The `prefix` filter matches an overlap in either direction, so `2026/` matches both `2026/runs/`
  and `2026`, and a relationship covering a whole bucket always matches.
- Detached serving stubs, left behind when a reference relationship is deleted, are hidden.

**Limits**
- The read is node-local and unpaginated: every matching record comes back in one response, in no
  guaranteed order."#,
    params(
        ("bucket" = Option<String>, Query, description = "Keep only relationships whose endpoint for the listed direction uses this bucket: source for outgoing, target for incoming. Omit for all buckets"),
        ("prefix" = Option<String>, Query, description = "Keep only relationships whose endpoint prefix overlaps this one, in either direction. Omit for no prefix filter"),
        ("direction" = Option<String>, Query, description = "Which lists to populate: `out` for source-side relationships, `in` for mirrors held here, `both` for either. Defaults to `both`; the list that is not requested comes back empty")
    ),
    responses(
        (
            status = 200,
            description = "The caller's own relationships held on this node, split by direction; a list is empty when it was filtered out or has no matches",
            body = SyncListResponse,
            example = json!({
                "outgoing": [
                    {
                        "id": "01JSYNC0123456789ABCDEFGHJ",
                        "source": "arn:aruna:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8:1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978:s3/research-raw/2026/",
                        "target": "arn:aruna:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8:2a3b4c5d6e7f80910a1b2c3d4e5f60710a1b2c3d4e5f60710a1b2c3d4e5f6071:s3/research-mirror/2026/",
                        "mode": "continuous",
                        "reference_handling": "materialize",
                        "replicate_deletes": true,
                        "plaintext": false,
                        "created_by": "01JUSER01ABCDEFGHJKMNPQRST@AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
                        "created_at": "2026-04-09T14:23:11.123+00:00",
                        "state": "enabled",
                        "status": {
                            "awaiting_key": 0,
                            "last_synced_at": "2026-04-09T15:02:44.907+00:00",
                            "counters": {
                                "versions_synced": 128,
                                "bytes_synced": 4294967296_i64,
                                "failures": 0,
                                "consecutive_failures": 0
                            }
                        }
                    }
                ],
                "incoming": []
            })
        ),
        (status = 400, description = "The bucket or prefix filter was present but empty", body = ErrorResponse),
        (status = 403, description = "Token from another realm or path-restricted", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_sync(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Query(params): Query<SyncListParams>,
) -> ServerResult<Json<SyncListResponse>> {
    if params.bucket.as_deref().is_some_and(str::is_empty)
        || params.prefix.as_deref().is_some_and(str::is_empty)
    {
        return Err(ServerError::BadRequest);
    }

    let outgoing = if matches!(
        params.direction,
        SyncDirectionParam::Out | SyncDirectionParam::Both
    ) {
        list_relationships(
            &state,
            SyncRelationshipDirection::Outgoing,
            params.bucket.clone(),
        )
        .await?
    } else {
        Vec::new()
    };
    let incoming = if matches!(
        params.direction,
        SyncDirectionParam::In | SyncDirectionParam::Both
    ) {
        list_relationships(
            &state,
            SyncRelationshipDirection::Incoming,
            params.bucket.clone(),
        )
        .await?
    } else {
        Vec::new()
    };

    let mut response = SyncListResponse {
        outgoing: filter_relationships(
            outgoing,
            auth.user_id,
            SyncRelationshipDirection::Outgoing,
            params.prefix.as_deref(),
        ),
        incoming: filter_relationships(
            incoming,
            auth.user_id,
            SyncRelationshipDirection::Incoming,
            params.prefix.as_deref(),
        ),
    };
    for relationship in response.outgoing.iter_mut() {
        annotate(&state, relationship).await?;
    }
    Ok(Json(response))
}

#[utoipa::path(
    get,
    path = "/data/sync/relationships/{id}",
    tag = "data/sync",
    summary = "Read one sync relationship and its progress",
    description = r#"Reads one sync relationship with this node's replication progress for it.

**Authentication**: realm bearer token; a token confined to a path subset is refused, and only the
creator may read a relationship, so one created by somebody else is refused rather than hidden.

**Behavior**
- Either end can be inspected on the node that holds it, source-side record or mirror alike.
- `pending_jobs` and `oldest_lag_ms` come from this node's own replication queue: the jobs still
  queued for this relationship, and the age in milliseconds of the oldest of them.
- `pending_jobs` reaching zero with no `last_error` is how a caller sees an accepted run finish; the
  counters advance only as replication reports back, so they lag the objects already written.
- A linked file whose source gives no ETag, date or checksum to verify it with is not copied. A run
  that left such files out still ends, and `last_error` then says how many, until the next run or
  copied object succeeds."#,
    params(("id" = String, Path, description = "Relationship id as a 26-character ULID, as returned when the relationship was created")),
    responses(
        (
            status = 200,
            description = "The relationship with this node's queue depth and last outcome; lag, last sync time and last error are omitted when there is nothing to report",
            body = SyncDetailResponse,
            example = json!({
                "relationship": {
                    "id": "01JSYNC0123456789ABCDEFGHJ",
                    "source": "arn:aruna:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8:1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978:s3/research-raw/2026/",
                    "target": "arn:aruna:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8:2a3b4c5d6e7f80910a1b2c3d4e5f60710a1b2c3d4e5f60710a1b2c3d4e5f6071:s3/research-mirror/2026/",
                    "mode": "once",
                    "reference_handling": "materialize",
                    "replicate_deletes": false,
                    "plaintext": false,
                    "created_by": "01JUSER01ABCDEFGHJKMNPQRST@AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
                    "created_at": "2026-04-09T14:23:11.123+00:00",
                    "state": "enabled",
                    "status": {
                        "awaiting_key": 0,
                        "last_synced_at": "2026-04-09T15:02:44.907+00:00",
                        "counters": {
                            "versions_synced": 128,
                            "bytes_synced": 4294967296_i64,
                            "failures": 0,
                            "consecutive_failures": 0
                        }
                    }
                },
                "pending_jobs": 1,
                "oldest_lag_ms": 8421,
                "last_synced_at": "2026-04-09T15:02:44.907+00:00"
            })
        ),
        (status = 400, description = "The path segment is not a valid relationship ULID", body = ErrorResponse),
        (status = 403, description = "Token from another realm or path-restricted, or the relationship was created by another user", body = ErrorResponse),
        (status = 404, description = "This node holds no relationship with that id, or it is a detached serving stub", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_sync(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(id): Path<String>,
) -> ServerResult<Json<SyncDetailResponse>> {
    let id = parse_id(&id)?;
    let (relationship, _) = load_relationship(&state, id).await?;
    ensure_creator(&auth, &relationship)?;
    let (pending_jobs, oldest_lag_ms) = load_job_stats(&state, id).await?;
    let last_synced_at = map_time(relationship.status.last_synced_at);
    let last_error = relationship.status.last_error.clone();

    let mut response = map_relationship(&relationship);
    annotate(&state, &mut response).await?;
    Ok(Json(SyncDetailResponse {
        relationship: response,
        pending_jobs,
        oldest_lag_ms,
        last_synced_at,
        last_error,
    }))
}

#[utoipa::path(
    patch,
    path = "/data/sync/relationships/{id}",
    tag = "data/sync",
    summary = "Pause, resume or change a relationship's reference handling",
    description = r#"Pauses or resumes an existing sync relationship and changes how it handles referenced objects.

**Authentication**: realm bearer token; a token confined to a path subset is refused. Only the
creator may change a relationship, and READ on the source bucket is checked as well.

**Behavior**
- Only the source side can be changed: a mirror this node merely holds as a target reads as not
  found, so the call must go to the node that owns the source bucket.
- The body may carry `reference_handling`, `state`, or both; an omitted field stays as it is.
- `state` of `paused` stops the relationship from queueing further work and copies nothing new;
  no data is removed on either side, and `enabled` resumes it. Resuming a relationship that had
  failed also clears its last error and consecutive-failure count.
- Returning a relationship to `enabled` from any other state also queues one catch-up backfill over
  its whole scope, because versions written while it was paused or failed were never queued and are
  otherwise never replicated. A 200 therefore means that job is durably queued as well, and the
  relationship's `pending_jobs` returns to zero when it has drained.
- A resume that stores the new state but cannot queue that job answers 500 with the state already
  changed; the backfill is then queued by calling the run endpoint.
- Submitting the values the relationship already has returns it unchanged and touches nothing.
- Otherwise the target's mirror is updated before the local record, so an unreachable target leaves
  the stored values as they were and the caller may retry.
- The new handling applies to versions replicated after the change; objects already copied or
  already left as references are not rewritten, and a relationship that has ever used `preserve`
  keeps serving the references it handed out even after switching to `materialize`.

**Limits**
- Reference handling and state are the only mutable fields; mode, endpoints and delete behavior are
  fixed at creation.
- A relationship in `reference` mode accepts only `preserve`.
- `failed` and `detached` are outcomes the node records itself and cannot be requested."#,
    params(("id" = String, Path, description = "Relationship id as a 26-character ULID; must name a relationship whose source bucket is on this node")),
    request_body(
        content = UpdateSyncRequest,
        description = "Optional new reference handling (`materialize` copies referenced source bytes, `preserve` replicates the reference itself, `skip` leaves referenced objects out of the sync) and optional new state (`enabled` or `paused`).",
        examples(
            ("Change reference handling" = (
                summary = "Replicate the reference itself instead of copying the source bytes",
                value = json!({"reference_handling": "preserve"})
            )),
            ("Pause the relationship" = (
                summary = "Stop queueing further replication work without deleting anything",
                value = json!({"state": "paused"})
            ))
        )
    ),
    responses(
        (
            status = 200,
            description = "The relationship after the change, or unchanged when the requested values were already in effect; a resume also has its catch-up backfill queued by now",
            body = SyncRelationshipResponse,
            example = json!({
                "id": "01JSYNC0123456789ABCDEFGHJ",
                "source": "arn:aruna:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8:1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978:s3/research-raw/2026/",
                "target": "arn:aruna:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8:2a3b4c5d6e7f80910a1b2c3d4e5f60710a1b2c3d4e5f60710a1b2c3d4e5f6071:s3/research-mirror/2026/",
                "mode": "continuous",
                "reference_handling": "preserve",
                "replicate_deletes": false,
                "plaintext": false,
                "created_by": "01JUSER01ABCDEFGHJKMNPQRST@AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
                "created_at": "2026-04-09T14:23:11.123+00:00",
                "state": "enabled",
                "status": {
                    "awaiting_key": 0,
                    "counters": {
                        "versions_synced": 128,
                        "bytes_synced": 4294967296_i64,
                        "failures": 0,
                        "consecutive_failures": 0
                    }
                }
            })
        ),
        (status = 400, description = "Malformed body, the path segment is not a valid relationship ULID, or the relationship is in reference mode and the request asked for anything other than preserve", body = ErrorResponse),
        (status = 403, description = "Token from another realm or path-restricted, the relationship was created by another user, or no READ on the source bucket", body = ErrorResponse),
        (status = 404, description = "This node holds no source-side relationship with that id, or the source bucket has gone", body = ErrorResponse),
        (status = 409, description = "The target bucket is stored on several nodes and takes no sync, so the relationship can only be deleted; or it would be enabled again while another one has the same source, target and mode", body = ErrorResponse),
        (status = 500, description = "The change could not be stored, or a resume stored the new state but failed to queue its catch-up backfill; that backfill is then queued with the run endpoint", body = ErrorResponse),
        (status = 502, description = "The target node could not be reached to update its mirror; the stored handling is unchanged and the caller may retry", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn update_sync(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(id): Path<String>,
    JsonBody(request): JsonBody<UpdateSyncRequest>,
) -> ServerResult<Json<SyncRelationshipResponse>> {
    let bearer = bearer.ok_or(ServerError::Unauthorized)?;
    let id = parse_id(&id)?;
    let mut relationship =
        get_relationship(&state, id, SyncRelationshipDirection::Outgoing).await?;
    ensure_creator(&auth, &relationship)?;
    ensure_source_read(&state, &auth, &relationship).await?;

    let before = relationship.state.clone();
    let was_enabled = before == SyncState::Enabled;
    let mut changed = false;
    if let Some(requested) = request.reference_handling {
        let handling = ReferenceHandling::from(requested);
        if relationship.mode == SyncMode::Reference && handling != ReferenceHandling::Preserve {
            return Err(ServerError::BadRequestReason(
                "reference sync mode requires preserve reference handling".to_string(),
            ));
        }
        if relationship.reference_handling != handling {
            relationship.set_reference_handling(handling);
            changed = true;
        }
    }
    if let Some(requested) = request.state {
        changed |= apply_state(&mut relationship, requested.into());
    }
    if !changed {
        let mut response = map_relationship(&relationship);
        annotate(&state, &mut response).await?;
        return Ok(Json(response));
    }
    // A paused one counts like an enabled one, so it may not come back beside another either.
    if !was_enabled && relationship.state != before {
        refuse_double(&state, &relationship).await?;
    }
    let source_group_id = bucket_info(
        &state,
        relationship
            .source
            .bucket()
            .ok_or_else(|| ServerError::BadRequestReason("invalid source ARN".to_string()))?,
    )
    .await?
    .group_id;
    let context = state.get_ctx();
    drive(
        MirrorRecordOperation::stage(relationship.clone(), SyncMirrorIntent::Reconcile),
        &context,
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;
    if let Err(error) = create_mirror(
        &state,
        &auth,
        &bearer,
        source_group_id,
        relationship.clone(),
    )
    .await
    {
        let _ = drive(KickRepairOperation::new(), &context).await;
        return Err(error);
    }
    let store = StoreRelationshipOperation::update(relationship, before);
    let updated = match drive(store, &context).await {
        Ok(updated) => updated,
        Err(error) => {
            let _ = drive(KickRepairOperation::new(), &context).await;
            return Err(match error {
                SyncRelationshipError::NotFound => ServerError::NotFound,
                error => ServerError::InternalError(error.into()),
            });
        }
    };
    clear_repair(&state, &updated, SyncMirrorIntent::Reconcile).await;
    // Nothing was queued while the relationship was not enabled, so resuming it
    // has to catch up on the versions written in the meantime.
    if !was_enabled && updated.state == SyncState::Enabled {
        queue_relationship(&state, &auth, &updated).await?;
    }
    let mut response = map_relationship(&updated);
    annotate(&state, &mut response).await?;
    Ok(Json(response))
}

#[utoipa::path(
    post,
    path = "/data/sync/relationships/{id}/run",
    operation_id = "run_sync_relationship",
    tag = "data/sync",
    summary = "Trigger a backfill run of an existing relationship",
    description = r#"Queues one backfill run over the whole scope of an existing relationship.

**Authentication**: realm bearer token; a token confined to a path subset is refused. Only the
creator may run a relationship, and READ on the source bucket is checked as well.

**Behavior**
- Only the source node can run it: a mirror this node merely holds as a target reads as not found.
- A relationship left in the failed state is returned to enabled first, with its last error and
  consecutive-failure count cleared, so a run is also how a stalled relationship is resumed.
- A paused relationship is refused with 409; resume it through PATCH before starting a run.
- The 202 means the backfill job is durably queued on this node; nothing has been copied and no
  object has been compared yet.
- The call is idempotent per relationship: the job is keyed by the relationship and its scope, so
  running one while a pass is in flight re-arms the drain over the same job instead of starting a
  second pass.
- `queued` counts the scope jobs enqueued, so it is 1 on every success and is not a count of
  objects.
- Progress is observed by polling the relationship, whose `pending_jobs` returns to zero when the
  run has drained."#,
    params(("id" = String, Path, description = "Relationship id as a 26-character ULID; must name a relationship whose source bucket is on this node")),
    responses(
        (
            status = 202,
            description = "A backfill job over the relationship's whole scope is durably queued; the copying happens afterwards",
            body = SyncRunResponse,
            example = json!({
                "relationship_id": "01JSYNC0123456789ABCDEFGHJ",
                "queued": 1
            })
        ),
        (status = 400, description = "The path segment is not a valid relationship ULID, or the stored relationship has no usable source bucket", body = ErrorResponse),
        (status = 403, description = "Token from another realm or path-restricted, the relationship was created by another user, or no READ on the source bucket", body = ErrorResponse),
        (status = 404, description = "This node holds no source-side relationship with that id, or the source bucket has gone", body = ErrorResponse),
        (status = 409, description = "The relationship is paused, so resume it before starting a run; or it failed and another one has the same source, target and mode by now", body = ErrorResponse),
    ),
    security(("bearer_auth" = []))
)]
pub async fn run_sync(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(id): Path<String>,
) -> ServerResult<(StatusCode, Json<SyncRunResponse>)> {
    let id = parse_id(&id)?;
    let mut relationship =
        get_relationship(&state, id, SyncRelationshipDirection::Outgoing).await?;
    ensure_creator(&auth, &relationship)?;
    ensure_source_read(&state, &auth, &relationship).await?;
    if matches!(relationship.state, SyncState::Paused) {
        return Err(ServerError::Conflict(
            "sync relationship is paused; resume it before running".to_string(),
        ));
    }
    if matches!(relationship.state, SyncState::Failed { .. }) {
        refuse_double(&state, &relationship).await?;
        relationship.state = SyncState::Enabled;
        relationship.status.last_error = None;
        relationship.status.counters.consecutive_failures = 0;
        let context = state.get_ctx();
        if !drive(StoreStatusOperation::new(relationship.clone()), &context)
            .await
            .map_err(|error| ServerError::InternalError(error.into()))?
        {
            return Err(ServerError::NotFound);
        }
        let _ = drive(KickRepairOperation::new(), &context).await;
    }
    let queued = queue_relationship(&state, &auth, &relationship).await?;

    Ok((
        StatusCode::ACCEPTED,
        Json(SyncRunResponse {
            relationship_id: id.to_string(),
            queued,
        }),
    ))
}

#[utoipa::path(
    delete,
    path = "/data/sync/relationships/{id}",
    tag = "data/sync",
    summary = "Delete a sync relationship",
    description = r#"Deletes one end of a sync relationship from the node that holds it.

**Authentication**: realm bearer token; a token confined to a path subset is refused. Only the
creator may delete a relationship, and WRITE is checked on whichever bucket this node holds for it:
the source bucket for a source-side relationship, the target bucket for a mirror.

**Behavior**
- Objects already synchronized are never removed, on either side; only the relationship goes away,
  and continuous replication simply stops.
- Deleting a source-side `reference` relationship leaves a detached serving stub behind so that data
  the target still holds as references stays readable; the stub is invisible to this API, so reading
  or deleting the same id afterwards is not found. Other modes are removed outright.
- The peer is asked to drop its half as part of the call, and a peer that cannot be reached does not
  fail the delete: the removal is retried in the background until the mirror is gone."#,
    params(("id" = String, Path, description = "Relationship id as a 26-character ULID, from either end of the relationship")),
    responses(
        (status = 204, description = "The relationship is removed on this node and the peer's mirror is being dropped; synchronized objects are retained on both sides"),
        (status = 400, description = "The path segment is not a valid relationship ULID, or the stored relationship has no usable bucket for this node's side", body = ErrorResponse),
        (status = 403, description = "Token from another realm or path-restricted, the relationship was created by another user, or no WRITE on this node's endpoint bucket", body = ErrorResponse),
        (status = 404, description = "This node holds no relationship with that id, it is already a detached serving stub, or the endpoint bucket has gone", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn delete_sync(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(id): Path<String>,
) -> ServerResult<StatusCode> {
    let id = parse_id(&id)?;
    let (relationship, direction) = load_relationship(&state, id).await?;
    ensure_creator(&auth, &relationship)?;
    ensure_sync_write(&state, &auth, &relationship, direction).await?;

    let context = state.get_ctx();
    drive(
        MirrorRecordOperation::stage(relationship.clone(), SyncMirrorIntent::Delete),
        &context,
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;
    match direction {
        // References retain a serving stub for target-held data; other modes are removed.
        SyncRelationshipDirection::Outgoing => {
            drive(RemoveOutgoingOperation::new(relationship.clone()), &context)
                .await
                .map_err(|error| ServerError::InternalError(error.into()))?;
        }
        SyncRelationshipDirection::Incoming => {
            delete_relationship(&state, relationship.clone(), direction).await?;
        }
    }
    let _ = drive(KickRepairOperation::new(), &context).await;
    if remove_mirror(&state, &relationship).await {
        clear_repair(&state, &relationship, SyncMirrorIntent::Delete).await;
    }
    let consent = consent_delete(relationship_consent(relationship.id));
    if let Err(error) = drive(ConsentStoreOperation::new(consent), &context).await {
        warn!(%error, relationship_id = %relationship.id, "Failed to remove a plaintext copy request");
    }

    Ok(StatusCode::NO_CONTENT)
}

fn validate_endpoint(bucket: &str, prefix: Option<&str>) -> ServerResult<()> {
    if bucket.is_empty() || bucket.contains('/') {
        return Err(ServerError::BadRequestReason(
            "bucket must be non-empty and must not contain '/'".to_string(),
        ));
    }
    if bucket.starts_with("ws-") {
        return Err(ServerError::BadRequestReason(
            "workspace buckets cannot be synchronized".to_string(),
        ));
    }
    if let Some(prefix) = prefix {
        if prefix.is_empty() {
            return Err(ServerError::BadRequestReason(
                "prefix must be non-empty when provided".to_string(),
            ));
        }
        // Replicated prefixes must obey object-key confinement to remain readable through S3.
        ensure_confined_path(StdPath::new(prefix))
            .map_err(|error| ServerError::BadRequestReason(format!("invalid prefix: {error}")))?;
    }
    Ok(())
}

fn make_endpoint(
    realm_id: aruna_core::structs::identity::realm::RealmId,
    node_id: NodeId,
    bucket: &str,
    prefix: Option<&str>,
) -> ServerResult<ArunaArn> {
    match prefix {
        Some(prefix) => ArunaArn::s3_object_prefix(realm_id, node_id, bucket, prefix),
        None => ArunaArn::s3_bucket(realm_id, node_id, bucket),
    }
    .map_err(|error| ServerError::BadRequestReason(error.to_string()))
}

async fn ensure_source_read(
    state: &ServerState,
    auth: &AuthContext,
    relationship: &SyncRelationship,
) -> ServerResult<()> {
    let bucket = relationship
        .source
        .bucket()
        .ok_or_else(|| ServerError::BadRequestReason("invalid source ARN".to_string()))?;
    let bucket_info = bucket_info(state, bucket).await?;
    ensure_permission(
        state,
        auth,
        bucket_permission_path(
            state.get_realm_id(),
            bucket_info.group_id,
            state.get_node_id(),
            bucket,
        ),
        Permission::READ,
    )
    .await
}

async fn ensure_sync_write(
    state: &ServerState,
    auth: &AuthContext,
    relationship: &SyncRelationship,
    direction: SyncRelationshipDirection,
) -> ServerResult<()> {
    let bucket = match direction {
        SyncRelationshipDirection::Outgoing => relationship.source.bucket(),
        SyncRelationshipDirection::Incoming => relationship.target.bucket(),
    }
    .ok_or_else(|| ServerError::BadRequestReason("invalid sync bucket ARN".to_string()))?;
    let bucket_info = bucket_info(state, bucket).await?;
    ensure_permission_with(
        state,
        auth,
        bucket_permission_path(
            state.get_realm_id(),
            bucket_info.group_id,
            state.get_node_id(),
            bucket,
        ),
        Permission::WRITE,
        PolicyRequestExtras::operation("s3.DeleteBucketReplication"),
    )
    .await
}

async fn create_mirror(
    state: &ServerState,
    auth: &AuthContext,
    bearer: &ValidatedBearer,
    source_group_id: Ulid,
    relationship: SyncRelationship,
) -> ServerResult<()> {
    if relationship.target.node_id == state.get_node_id() {
        let bucket = relationship
            .target
            .bucket()
            .ok_or(ServerError::BadRequest)?;
        let bucket_info = bucket_info(state, bucket).await?;
        ensure_permission_with(
            state,
            auth,
            bucket_permission_path(
                state.get_realm_id(),
                bucket_info.group_id,
                state.get_node_id(),
                bucket,
            ),
            Permission::WRITE,
            PolicyRequestExtras::operation("s3.PutBucketReplication"),
        )
        .await?;
        if bucket_info.distribution.is_some() {
            return Err(SyncRelationshipError::Distributed.into());
        }
        return store_relationship(state, relationship, SyncRelationshipDirection::Incoming)
            .await
            .map(|_| ());
    }

    let auth_token = AuthToken::bearer(bearer.as_str().to_string())
        .map_err(|error| ServerError::BadRequestReason(error.to_string()))?;
    let request = MirrorRequestOperation::create(
        relationship.target.node_id,
        auth_token,
        source_group_id,
        relationship.clone(),
        PolicyRequestExtras::operation("s3.PutBucketReplication"),
    );
    drive(request, &state.get_ctx())
        .await
        .map_err(map_mirror_error)
}

/// Stores the outgoing record, or removes the mirror again when that fails. A create that repair
/// already rolled back stays with repair: an ordinary delete could leave a detached stub.
async fn activate_sync(state: &ServerState, relationship: &SyncRelationship) -> ServerResult<()> {
    let context = state.get_ctx();
    let error = match drive_retry(
        || CreateRelationshipOperation::new(relationship.clone()),
        &context,
        &relationship.id.to_bytes(),
    )
    .await
    {
        Ok(_) => return Ok(()),
        Err(SyncRelationshipError::RolledBack) => {
            let _ = drive(KickRepairOperation::new(), &context).await;
            return Err(ServerError::from(SyncRelationshipError::RolledBack));
        }
        Err(error) => ServerError::from(error),
    };
    if let Err(stage_error) = drive(
        MirrorRecordOperation::stage(relationship.clone(), SyncMirrorIntent::Delete),
        &context,
    )
    .await
    {
        warn!(%stage_error, relationship_id = %relationship.id, "Failed to stage sync mirror rollback");
    }
    let _ = drive(KickRepairOperation::new(), &context).await;
    if remove_mirror(state, relationship).await {
        clear_repair(state, relationship, SyncMirrorIntent::Delete).await;
    }
    Err(error)
}

async fn remove_mirror(state: &ServerState, relationship: &SyncRelationship) -> bool {
    let remove = RemoveMirrorOperation::new(state.get_node_id(), relationship.clone());
    if let Err(error) = drive(remove, &state.get_ctx()).await {
        warn!(%error, relationship_id = %relationship.id, "Failed to remove remote sync mirror");
        return false;
    }
    true
}

async fn clear_repair(
    state: &ServerState,
    relationship: &SyncRelationship,
    expected: SyncMirrorIntent,
) {
    let context = state.get_ctx();
    if let Err(error) = drive(
        MirrorRecordOperation::clear(relationship.clone(), expected),
        &context,
    )
    .await
    {
        warn!(%error, relationship_id = %relationship.id, "Failed to clear sync mirror repair");
        let _ = drive(KickRepairOperation::new(), &context).await;
    }
}

/// A failure without a verdict of the target is a retryable 502 that names its cause.
fn map_mirror_error(error: MetadataError) -> ServerError {
    let message = match &error {
        MetadataError::Backend(message) | MetadataError::InvalidInput(message) => message.as_str(),
        _ => "",
    };
    match message {
        "access_denied" => ServerError::Forbidden,
        "not_found" => ServerError::NotFound,
        "invalid_relationship" => ServerError::BadRequest,
        "distributed_bucket" => SyncRelationshipError::Distributed.into(),
        _ => ServerError::BadGatewayReason(format!("the target did not store the mirror: {error}")),
    }
}

async fn queue_relationship(
    state: &ServerState,
    auth: &AuthContext,
    relationship: &SyncRelationship,
) -> ServerResult<usize> {
    let bucket = relationship
        .source
        .bucket()
        .ok_or_else(|| ServerError::BadRequestReason("invalid source ARN".to_string()))?;
    let target = relationship
        .source
        .key_prefix()
        .map(|prefix| ReplicateScopeTarget::Prefix(prefix.to_string()))
        .unwrap_or(ReplicateScopeTarget::Bucket);
    let result = drive(
        QueueBlobOperation::new_relationship(
            ReplicateScopeInput {
                bucket: bucket.to_string(),
                target,
                target_node_id: relationship.target.node_id,
                auth_context: auth.clone(),
                replicate_delete_markers: relationship.mode != SyncMode::Once
                    && relationship.replicate_deletes,
                mode: ReplicationMode::OnDemand,
            },
            None,
            relationship.id,
        ),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;
    Ok(result.queued)
}

async fn store_relationship(
    state: &ServerState,
    relationship: SyncRelationship,
    direction: SyncRelationshipDirection,
) -> ServerResult<SyncRelationship> {
    drive(
        StoreRelationshipOperation::new(relationship, direction),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))
}

async fn delete_relationship(
    state: &ServerState,
    relationship: SyncRelationship,
    direction: SyncRelationshipDirection,
) -> ServerResult<()> {
    drive(
        DeleteRelationshipOperation::new(relationship, direction),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))
}

async fn list_relationships(
    state: &ServerState,
    direction: SyncRelationshipDirection,
    bucket: Option<String>,
) -> ServerResult<Vec<SyncRelationship>> {
    drive(
        ListRelationshipsOperation::new(direction, bucket),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))
}

/// Detached stubs only keep retained reference data readable; the management
/// API treats them exactly like removed relationships.
fn visible(relationship: SyncRelationship) -> ServerResult<SyncRelationship> {
    if relationship.state == SyncState::Detached {
        return Err(ServerError::NotFound);
    }
    Ok(relationship)
}

async fn get_relationship(
    state: &ServerState,
    id: Ulid,
    direction: SyncRelationshipDirection,
) -> ServerResult<SyncRelationship> {
    drive(
        GetRelationshipOperation::new(id, direction),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| match error {
        SyncRelationshipError::NotFound => ServerError::NotFound,
        other => ServerError::InternalError(other.into()),
    })
    .and_then(visible)
}

async fn load_relationship(
    state: &ServerState,
    id: Ulid,
) -> ServerResult<(SyncRelationship, SyncRelationshipDirection)> {
    match drive(
        GetRelationshipOperation::new(id, SyncRelationshipDirection::Outgoing),
        &state.get_ctx(),
    )
    .await
    {
        Ok(relationship) => Ok((visible(relationship)?, SyncRelationshipDirection::Outgoing)),
        Err(SyncRelationshipError::NotFound) => {
            get_relationship(state, id, SyncRelationshipDirection::Incoming)
                .await
                .map(|relationship| (relationship, SyncRelationshipDirection::Incoming))
        }
        Err(error) => Err(ServerError::InternalError(error.into())),
    }
}

async fn load_job_stats(state: &ServerState, id: Ulid) -> ServerResult<(usize, Option<u64>)> {
    let (pending, oldest) = drive(JobStatsOperation::new(id), &state.get_ctx())
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
    Ok((
        pending,
        oldest.map(|oldest| unix_timestamp_millis().saturating_sub(oldest)),
    ))
}

fn filter_relationships(
    relationships: Vec<SyncRelationship>,
    user_id: aruna_core::user::id::UserId,
    direction: SyncRelationshipDirection,
    prefix: Option<&str>,
) -> Vec<SyncRelationshipResponse> {
    relationships
        .into_iter()
        .filter(|relationship| relationship.state != SyncState::Detached)
        .filter(|relationship| relationship.created_by == user_id)
        .filter(|relationship| {
            prefix.is_none_or(|prefix| {
                let endpoint = match direction {
                    SyncRelationshipDirection::Outgoing => &relationship.source,
                    SyncRelationshipDirection::Incoming => &relationship.target,
                };
                endpoint.key_prefix().is_none_or(|relationship_prefix| {
                    relationship_prefix.starts_with(prefix)
                        || prefix.starts_with(relationship_prefix)
                })
            })
        })
        .map(|relationship| map_relationship(&relationship))
        .collect()
}

/// Refuses to switch `relationship` on again while another one does the same, as after somebody
/// else made the sync again while its creator had no access.
async fn refuse_double(state: &ServerState, relationship: &SyncRelationship) -> ServerResult<()> {
    let bucket = relationship.source.bucket().map(str::to_string);
    let others = list_relationships(state, SyncRelationshipDirection::Outgoing, bucket).await?;
    let mut others = others.iter().filter(|other| other.id != relationship.id);
    match others.any(|other| blocks_create(other, relationship)) {
        true => Err(SyncRelationshipError::Duplicate.into()),
        false => Ok(()),
    }
}

/// Applies a requested state and reports whether anything changed. Resuming a
/// stalled relationship clears its failure, exactly as a run does.
fn apply_state(relationship: &mut SyncRelationship, requested: SyncState) -> bool {
    if relationship.state == requested {
        return false;
    }
    if requested == SyncState::Enabled && matches!(relationship.state, SyncState::Failed { .. }) {
        relationship.status.last_error = None;
        relationship.status.counters.consecutive_failures = 0;
    }
    relationship.state = requested;
    true
}

fn ensure_creator(auth: &AuthContext, relationship: &SyncRelationship) -> ServerResult<()> {
    if relationship.created_by == auth.user_id {
        Ok(())
    } else {
        Err(ServerError::Forbidden)
    }
}

fn parse_id(id: &str) -> ServerResult<Ulid> {
    Ulid::from_string(id)
        .map_err(|_| ServerError::BadRequestReason("invalid relationship id".to_string()))
}

fn map_relationship(relationship: &SyncRelationship) -> SyncRelationshipResponse {
    let (state, failure_reason) = match &relationship.state {
        SyncState::Enabled => ("enabled", None),
        SyncState::Paused => ("paused", None),
        SyncState::Failed { reason } => ("failed", Some(reason.clone())),
        SyncState::Detached => ("detached", None),
    };
    SyncRelationshipResponse {
        id: relationship.id.to_string(),
        source: relationship.source.to_string(),
        target: relationship.target.to_string(),
        mode: relationship.mode.into(),
        reference_handling: relationship.reference_handling.into(),
        replicate_deletes: relationship.replicate_deletes,
        plaintext: false,
        created_by: relationship.created_by.to_string(),
        created_at: map_time(Some(relationship.created_at)).unwrap_or_default(),
        state: state.to_string(),
        failure_reason,
        status: SyncStatusResponse {
            last_synced_at: map_time(relationship.status.last_synced_at),
            last_error: relationship.status.last_error.clone(),
            awaiting_key: 0,
            counters: SyncCountersResponse {
                versions_synced: relationship.status.counters.versions_synced,
                bytes_synced: relationship.status.counters.bytes_synced,
                failures: relationship.status.counters.failures,
                consecutive_failures: relationship.status.counters.consecutive_failures,
            },
        },
    }
}

/// Fills what this node keeps beside a relationship: the plaintext request of its creator and
/// the copy jobs that wait for a source key now.
async fn annotate(
    state: &ServerState,
    response: &mut SyncRelationshipResponse,
) -> ServerResult<()> {
    let id = parse_id(&response.id)?;
    let context = state.get_ctx();
    let consent = drive(
        ConsentReadOperation::new(relationship_consent(id)),
        &context,
    )
    .await;
    response.plaintext = consent
        .map_err(|error| ServerError::InternalError(error.into()))?
        .is_some();
    let awaiting = drive(AwaitingJobsOperation::new(id), &context).await;
    response.status.awaiting_key =
        awaiting.map_err(|error| ServerError::InternalError(error.into()))?;
    Ok(())
}

/// An encrypted source refuses a target bucket of this node that does not encrypt.
async fn refuse_plain_target(state: &ServerState, source: &str, target: &str) -> ServerResult<()> {
    let context = state.get_ctx();
    let encrypted = |bucket| drive(EncryptionCheckOperation::new(bucket, false), &context);
    let source = encrypted(source)
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
    if !source
        || encrypted(target)
            .await
            .map_err(|error| ServerError::InternalError(error.into()))?
    {
        return Ok(());
    }
    Err(ServerError::Refused(
        StatusCode::FORBIDDEN,
        "plaintext_required",
        "an encrypted source copies into a bucket that does not encrypt only with plaintext"
            .to_string(),
    ))
}

fn map_time(value: Option<SystemTime>) -> Option<String> {
    value.map(|value| DateTime::<Utc>::from(value).to_rfc3339())
}

#[cfg(test)]
mod tests;
