//! Serves the provider bucket limits of a bucket: read, set and clear them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::routing::ensure_group_admin;
use crate::auth::RealmAuth;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::overflow::{BucketLimits, OpenFailure};
use aruna_ops_data::s3::imports::overflow::{
    OverflowStatus, ProviderBucket, ReadOverflowOperation, SetOverflowOperation,
};
use aruna_ops_work::jobs::backend_import::schedule::WakeScheduleOperation;
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::SystemTime;
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(
        get_bucket_overflow,
        put_bucket_overflow,
        delete_bucket_overflow
    ))
}

/// When a provider bucket is full: at the first limit its files reach.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BucketLimitsBody {
    /// Number of files in one provider bucket; omitted sets no such limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_objects: Option<u64>,
    /// Bytes of the files in one provider bucket; omitted sets no such limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

impl From<BucketLimitsBody> for BucketLimits {
    fn from(body: BucketLimitsBody) -> Self {
        Self {
            max_objects: body.max_objects,
            max_bytes: body.max_bytes,
        }
    }
}

impl From<BucketLimits> for BucketLimitsBody {
    fn from(limits: BucketLimits) -> Self {
        Self {
            max_objects: limits.max_objects,
            max_bytes: limits.max_bytes,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
pub struct OverflowQuery {
    /// `true` counts the files of a bucket without limits; a bucket with limits is counted anyway.
    #[serde(default)]
    pub count: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BucketOverflowResponse {
    pub bucket: String,
    /// Absent while the bucket has no limits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<BucketLimitsBody>,
    /// The last try to open a provider bucket, if it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<OpenFailureResponse>,
    /// Why the bucket takes no limits; absent when it does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
    /// The provider buckets linked whole to the bucket, oldest first.
    pub provider_buckets: Vec<OverflowBucketResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct OpenFailureResponse {
    /// Why the provider bucket could not be opened, as a short reason.
    pub reason: String,
    pub at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct OverflowBucketResponse {
    /// The backend import that links the provider bucket.
    pub import_id: String,
    pub backend_id: String,
    /// Name of the bucket at the provider.
    pub bucket: String,
    /// Files in it; absent when they were not counted. While the bucket has limits, deletes do
    /// not lower the number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objects: Option<u64>,
    /// Bytes of these files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// New files go to this provider bucket.
    pub open: bool,
}

impl BucketOverflowResponse {
    fn new(bucket: String, status: OverflowStatus) -> Self {
        Self {
            bucket,
            limits: status.limits.map(Into::into),
            failure: status.failure.map(Into::into),
            blocked: status.blocked,
            provider_buckets: status.buckets.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<OpenFailure> for OpenFailureResponse {
    fn from(failure: OpenFailure) -> Self {
        Self {
            reason: failure.reason,
            at_ms: failure.at_ms,
        }
    }
}

impl From<ProviderBucket> for OverflowBucketResponse {
    fn from(found: ProviderBucket) -> Self {
        Self {
            import_id: found.import_id.to_string(),
            backend_id: found.backend_id.to_string(),
            bucket: found.bucket,
            objects: found.objects,
            bytes: found.bytes,
            open: found.open,
        }
    }
}

#[utoipa::path(
    get,
    path = "/data/buckets/{bucket}/storage/overflow",
    tag = "data/storage",
    summary = "Read a bucket's provider bucket limits",
    description = r#"Returns when a bucket on this node gets its next provider bucket, and the provider buckets it has now.

**Authentication**: realm bearer token with WRITE on the owning group's admin path.

**Behavior**
- `limits` is absent while the bucket has none; no further provider bucket opens then.
- `provider_buckets` lists every provider bucket linked whole to the bucket, oldest first, and is
  empty without one. New files go to the one with `open`; an overwrite stays in the provider bucket
  that holds the file under the key's current name.
- While the bucket has limits, deletes do not lower `objects` and `bytes`, so they can be too high;
  the files are counted again before the next provider bucket opens. Without limits both are
  absent, unless `count=true` asks to count the files, which takes longer for a large bucket.
- The numbers of a provider bucket that takes no new files miss what changed there while the
  bucket had no limits.
- `blocked` says why the bucket takes no limits, as when it is not linked whole to a provider
  bucket or its storage has a fixed bucket; a `PUT` answers 400 with the same text then.
- `failure` is present when the last try to open a provider bucket failed. New files go to the
  current one meanwhile, and the next try follows by itself.

**Limits**
- The limits and provider buckets of a bucket with the same name on another node are separate.
- A table bucket answers 409 `table_bucket`."#,
    params(
        ("bucket" = String, Path, description = "Bucket name as used on the S3 surface, without a leading slash"),
        OverflowQuery
    ),
    responses(
        (
            status = 200,
            description = "The limits and the provider buckets",
            body = BucketOverflowResponse,
            example = json!({
                "bucket": "research-raw",
                "limits": { "max_objects": 100000, "max_bytes": 5000000000000_u64 },
                "failure": {
                    "reason": "No access to bucket `aruna-research-raw-2`. Check that the key may use it.",
                    "at_ms": 1790000000000_u64
                },
                "provider_buckets": [{
                    "import_id": "01JMPRT0123456789ABCDEFGHJ",
                    "backend_id": "01JBCKND0123456789ABCDEFGH",
                    "bucket": "aruna-research-raw",
                    "objects": 100000,
                    "bytes": 820000000000_u64,
                    "open": true
                }]
            })
        ),
        (status = 403, description = "Token from another realm, or no WRITE on the group admin path", body = ErrorResponse),
        (status = 404, description = "Bucket not found on this node", body = ErrorResponse),
        (status = 409, description = "`table_bucket`: the bucket is a table bucket", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_bucket_overflow(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(bucket): Path<String>,
    Query(query): Query<OverflowQuery>,
) -> ServerResult<Json<BucketOverflowResponse>> {
    let group_id = admin_of_bucket(&state, &auth, &bucket).await?;
    read_status(&state, group_id, bucket, query.count).await
}

#[utoipa::path(
    put,
    path = "/data/buckets/{bucket}/storage/overflow",
    tag = "data/storage",
    summary = "Set a bucket's provider bucket limits",
    description = r#"Sets the number of files or bytes at which this node opens the next provider bucket for a bucket.

**Authentication**: realm bearer token with WRITE on the owning group's admin path.

**Behavior**
- When the provider bucket that takes new files reaches a limit, Aruna creates the next one and
  new files go there. After `aruna-data` come `aruna-data-2`, `aruna-data-3` and so on; a name in
  use is skipped.
- Existing files stay where they are. An overwrite stays in the provider bucket that holds the
  file under the key's current name; after a rename of the key or a changed write pattern it goes
  to the open one. The bucket keeps its name, keys and versions on every interface.
- Files in a provider bucket that no longer takes new files keep their names, so rename files of
  an earlier write pattern before setting limits.
- Limits can be set on an existing bucket at any time and replace the stored ones whole. The first
  ones count the files the bucket has, which takes longer for a large bucket; a request cut off
  while it counts stores nothing and can be sent again. A bucket that is already full gets its
  next provider bucket at once, and the answer names it.
- If the provider refuses the next bucket, the limits are stored anyway and `failure` says why.
  Uploads never wait or fail for it: new files go to the current provider bucket and the next
  try follows by itself.
- Deletes do not lower the counts, so they can be too high. The files are counted again before a
  provider bucket opens, and none opens while a tenth of each limit is free.

**Limits**
- The limits are soft: files written while the next provider bucket opens still go to the current
  one, and uploads already running when the first limits are set are not counted.
- Files that other clients change or add at the provider count once an import run saw them.
- At least one of `max_objects` and `max_bytes`, each greater than zero.
- The bucket must be linked whole to a provider bucket, by a `bucket_template` or a 1:1 backend
  import, on an enabled S3 storage without a fixed bucket; else 400.
- The limits apply on this node only. A table bucket answers 409 `table_bucket`."#,
    params(("bucket" = String, Path, description = "Bucket name as used on the S3 surface, without a leading slash")),
    request_body(
        content = BucketLimitsBody,
        description = "The new limits of each provider bucket. An omitted value sets no such limit.",
        example = json!({ "max_objects": 100000, "max_bytes": 5000000000000_u64 })
    ),
    responses(
        (
            status = 200,
            description = "The stored limits and the provider buckets",
            body = BucketOverflowResponse,
            example = json!({
                "bucket": "research-raw",
                "limits": { "max_objects": 100000, "max_bytes": 5000000000000_u64 },
                "provider_buckets": [
                    {
                        "import_id": "01JMPRT0123456789ABCDEFGHJ",
                        "backend_id": "01JBCKND0123456789ABCDEFGH",
                        "bucket": "aruna-research-raw",
                        "objects": 100000,
                        "bytes": 820000000000_u64,
                        "open": false
                    },
                    {
                        "import_id": "01JMPRT0123456789ABCDEFGHK",
                        "backend_id": "01JBCKND0123456789ABCDEFGH",
                        "bucket": "aruna-research-raw-2",
                        "objects": 0,
                        "bytes": 0,
                        "open": true
                    }
                ]
            })
        ),
        (status = 400, description = "Malformed body, no limit or a limit of zero, or a bucket that is not linked whole to a provider bucket on an enabled S3 storage without a fixed bucket", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or no WRITE on the group admin path", body = ErrorResponse),
        (status = 404, description = "Bucket not found on this node", body = ErrorResponse),
        (status = 409, description = "`table_bucket`: the bucket is a table bucket; or its provider buckets changed during the save, or the group is being deleted", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn put_bucket_overflow(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(bucket): Path<String>,
    JsonBody(request): JsonBody<BucketLimitsBody>,
) -> ServerResult<Json<BucketOverflowResponse>> {
    let group_id = admin_of_bucket(&state, &auth, &bucket).await?;
    let limits = BucketLimits::from(request)
        .checked()
        .map_err(|error| ServerError::BadRequestMessage(error.to_string()))?;
    set_limits(&state, group_id, &bucket, Some(limits)).await?;
    read_status(&state, group_id, bucket, false).await
}

#[utoipa::path(
    delete,
    path = "/data/buckets/{bucket}/storage/overflow",
    tag = "data/storage",
    summary = "Clear a bucket's provider bucket limits",
    description = r#"Removes the limits of a bucket, so this node opens no further provider bucket for it.

**Authentication**: realm bearer token with WRITE on the owning group's admin path.

**Behavior**
- The provider buckets opened so far stay linked and keep their files. New files still go to the
  last opened one, and an overwrite stays in the provider bucket that holds the file under the
  key's current name.
- A bucket without limits answers 204 as well.

**Limits**
- A table bucket answers 409 `table_bucket`."#,
    params(("bucket" = String, Path, description = "Bucket name as used on the S3 surface, without a leading slash")),
    responses(
        (status = 204, description = "The bucket has no limits"),
        (status = 403, description = "Token from another realm, or no WRITE on the group admin path", body = ErrorResponse),
        (status = 404, description = "Bucket not found on this node", body = ErrorResponse),
        (status = 409, description = "`table_bucket`: the bucket is a table bucket; or the group is being deleted", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn delete_bucket_overflow(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(bucket): Path<String>,
) -> ServerResult<StatusCode> {
    let group_id = admin_of_bucket(&state, &auth, &bucket).await?;
    set_limits(&state, group_id, &bucket, None).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The group that owns `bucket`, for a caller who may administer it. A table bucket is refused.
async fn admin_of_bucket(
    state: &ServerState,
    auth: &AuthContext,
    bucket: &str,
) -> ServerResult<Ulid> {
    let group_id = bucket_info(state, bucket).await?.group_id;
    ensure_group_admin(state, auth, group_id).await?;
    crate::routes::iceberg::refuse_table(state, bucket).await?;
    Ok(group_id)
}

/// Stores or clears the limits and wakes the schedule, which opens full buckets later on.
async fn set_limits(
    state: &ServerState,
    group_id: Ulid,
    bucket: &str,
    limits: Option<BucketLimits>,
) -> ServerResult<()> {
    let set = SetOverflowOperation::new(group_id, bucket.to_string(), limits, SystemTime::now());
    drive(set, &state.get_ctx())
        .await
        .map_err(ServerError::from)?;
    drive(WakeScheduleOperation, &state.get_ctx()).await.ok();
    Ok(())
}

async fn read_status(
    state: &ServerState,
    group_id: Ulid,
    bucket: String,
    count: bool,
) -> ServerResult<Json<BucketOverflowResponse>> {
    let read = ReadOverflowOperation::new(group_id, bucket.clone()).counting(count);
    let status = drive(read, &state.get_ctx())
        .await
        .map_err(ServerError::from)?;
    Ok(Json(BucketOverflowResponse::new(bucket, status)))
}

#[cfg(test)]
#[path = "overflow_tests.rs"]
pub(crate) mod tests;
