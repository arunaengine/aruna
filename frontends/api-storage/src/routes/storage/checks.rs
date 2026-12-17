//! Serves the bucket storage check routes: find broken files and delete them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::routing::ensure_group_admin;
use crate::auth::RealmAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{bucket_permission_path, object_permission_path};
use aruna_core::structs::storage::broken::{BrokenReason, StorageCheck};
use aruna_ops_data::blob::migration::broken::{
    IsCurrentOperation, ListBrokenOperation, ReadCheckOperation,
};
use aruna_ops_data::s3::bucket::storage_check::{StartCheckError, StartCheckOperation};
use aruna_ops_data::s3::object::delete::DeleteObjectInput;
use aruna_ops_data::transfer::broken::CleanBrokenOperation;
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

/// Broken versions one listing or cleanup request handles at most.
const PAGE_MAX: usize = 1000;
/// Recorded rows one request reads at most, hidden ones included.
const SCAN_MAX: usize = 10_000;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(get_bucket_check, start_bucket_check))
        .routes(routes!(clean_bucket_check))
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
pub struct BucketCheckQuery {
    /// The `next` value of the previous page; omitted starts at the first broken file.
    #[serde(default)]
    pub after: Option<String>,
    /// Broken files per page, 1 to 1000; omitted is 100.
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Progress of this node's last check of the bucket.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct CheckProgress {
    /// Current versions checked so far.
    pub checked: u64,
    /// Broken versions the check found.
    pub broken: u64,
    /// Versions whose storage could not answer; a later check tries them again.
    pub failed: u64,
    pub started_at_ms: u64,
    /// Set once every current version was checked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<u64>,
}

impl From<StorageCheck> for CheckProgress {
    fn from(check: StorageCheck) -> Self {
        Self {
            checked: check.checked,
            broken: check.broken,
            failed: check.failed,
            started_at_ms: check.started_at_ms,
            finished_at_ms: check.finished_at_ms,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BrokenCause {
    /// Aruna has no record of the stored copy.
    MissingRecord,
    /// The group storage holding the copy was removed.
    StorageRemoved,
    /// The storage has no file at the copy's path.
    MissingBlob,
}

impl From<BrokenReason> for BrokenCause {
    fn from(reason: BrokenReason) -> Self {
        match reason {
            BrokenReason::MissingRecord => Self::MissingRecord,
            BrokenReason::StorageRemoved => Self::StorageRemoved,
            BrokenReason::MissingBlob => Self::MissingBlob,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BrokenFile {
    pub key: String,
    pub version_id: String,
    pub reason: BrokenCause,
    pub found_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BucketCheckResponse {
    pub bucket: String,
    /// Absent before the first check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<CheckProgress>,
    /// One page of the recorded broken files, in key order.
    pub broken: Vec<BrokenFile>,
    /// Pass as `after` for the next page; absent on the last page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BucketCleanupResponse {
    pub bucket: String,
    /// Broken versions deleted by this request.
    pub deleted: u64,
    /// Recorded versions that changed since the check, for which this node records another
    /// place for their bytes, that a realm holder may serve, that a release pins, whose storage
    /// could not answer again, or that could not be deleted; they stay listed.
    pub kept: u64,
    /// The kept versions this cleanup confirmed a release holds: release crates and versions the
    /// release check found pinned. A version kept earlier, on a device or for another copy, is
    /// not checked and not counted here.
    pub pinned: u64,
    /// Recorded versions whose storage has a file at the copy's place again, found by an existence
    /// request that reads no bytes; they leave the list and are not deleted.
    pub healed: u64,
    /// Recorded versions the caller may not delete by object permission or policy; they stay.
    pub denied: u64,
    /// This node's kind in the realm config could not be confirmed, so it deleted nothing.
    pub role_unknown: bool,
    /// Pass as `after` to clean the next page; absent after the last page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
pub struct CleanupQuery {
    /// The `next` value of the previous cleanup; omitted starts at the first broken file.
    #[serde(default)]
    pub after: Option<String>,
}

fn parse_after(after: Option<&str>) -> ServerResult<Option<aruna_core::types::Key>> {
    match after.map(hex::decode).transpose() {
        Ok(after) => Ok(after.map(Into::into)),
        Err(_) => Err(ServerError::BadRequestReason("invalid `after`".to_string())),
    }
}

async fn ensure_bucket(
    state: &ServerState,
    auth: &AuthContext,
    bucket: &str,
    group_id: ulid::Ulid,
    permission: Permission,
) -> ServerResult<()> {
    let path = bucket_permission_path(state.get_realm_id(), group_id, state.get_node_id(), bucket);
    crate::auth::ensure_permission(state, auth, path, permission).await
}

#[utoipa::path(
    get,
    path = "/data/buckets/{bucket}/storage/check",
    tag = "data/storage",
    summary = "List a bucket's broken files",
    description = r#"Returns the progress of this node's last storage check of a bucket and one page of the files it found broken.

**Authentication**: realm bearer token with READ on the bucket.

**Behavior**
- A file is broken when its current version cannot be served: Aruna has no record of the stored
  copy (`missing_record`), its group storage was removed (`storage_removed`), or the storage has
  no file at its path (`missing_blob`). A disabled storage still serves its copies, so its files
  are checked like any other.
- On a User node (a device) a version without a local copy is not broken: a realm holder may
  serve it.
- The list is kept until the next check or a cleanup. A storage move also records a version it
  cannot read because its copy is broken.
- Only versions that are still the current version of their key are listed, and only for
  objects the caller may read (object READ and request policies). Hidden rows are skipped
  until `limit` files are found; `next` always names the last listed file.
- One request reads at most 10000 recorded files. If none of them can be listed it answers 503.
- `progress.broken` counts what the last check found; the list also shrinks with cleanups.

**Limits**
- `limit` is 1 to 1000; the default is 100."#,
    params(
        ("bucket" = String, Path, description = "Bucket name as used on the S3 surface, without a leading slash"),
        BucketCheckQuery
    ),
    responses(
        (
            status = 200,
            description = "The last check and one page of broken files",
            body = BucketCheckResponse,
            example = json!({
                "bucket": "research-raw",
                "progress": {
                    "checked": 1200,
                    "broken": 2,
                    "failed": 0,
                    "started_at_ms": 1790000000000_u64,
                    "finished_at_ms": 1790000060000_u64
                },
                "broken": [{
                    "key": "genes/a.faa.gz",
                    "version_id": "01JMPRT0123456789ABCDEFGHJ",
                    "reason": "missing_blob",
                    "found_at_ms": 1790000030000_u64
                }]
            })
        ),
        (status = 400, description = "Invalid `after` or `limit`", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or no READ on the bucket", body = ErrorResponse),
        (status = 404, description = "Bucket not found on this node", body = ErrorResponse),
        (status = 503, description = "10000 recorded files were read without one this caller may see", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_bucket_check(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(bucket): Path<String>,
    Query(query): Query<BucketCheckQuery>,
) -> ServerResult<Json<BucketCheckResponse>> {
    let limit = query.limit.unwrap_or(100);
    if !(1..=PAGE_MAX).contains(&limit) {
        return Err(ServerError::BadRequestReason(
            "`limit` must be 1 to 1000".to_string(),
        ));
    }
    let after = parse_after(query.after.as_deref())?;
    let group_id = bucket_info(&state, &bucket).await?.group_id;
    ensure_bucket(&state, &auth, &bucket, group_id, Permission::READ).await?;
    let ctx = state.get_ctx();
    let progress = drive(ReadCheckOperation::new(&bucket), &ctx)
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
    let (broken, next) =
        visible_page(&state, &auth, group_id, &bucket, after, limit, SCAN_MAX).await?;
    Ok(Json(BucketCheckResponse {
        bucket,
        progress: progress.map(Into::into),
        broken,
        next: next.map(hex::encode),
    }))
}

/// Up to `limit` listed files after `after`, reading past hidden rows but at most `scan` rows.
/// `next` names the last listed file; a budget spent before any file is listed is refused.
async fn visible_page(
    state: &ServerState,
    auth: &AuthContext,
    group_id: ulid::Ulid,
    bucket: &str,
    after: Option<aruna_core::types::Key>,
    limit: usize,
    scan: usize,
) -> ServerResult<(Vec<BrokenFile>, Option<Vec<u8>>)> {
    let ctx = state.get_ctx();
    let (mut after, mut broken, mut next, mut examined) = (after, Vec::new(), None, 0);
    loop {
        if examined == scan {
            if broken.is_empty() {
                return Err(scan_limit());
            }
            return Ok((broken, next));
        }
        let page = limit.min(scan - examined);
        let (rows, more) = drive(ListBrokenOperation::new(bucket, after.take(), page), &ctx)
            .await
            .map_err(|error| ServerError::InternalError(error.into()))?;
        for (key, row) in rows {
            if broken.len() == limit {
                return Ok((broken, next));
            }
            examined += 1;
            if !visible(state, auth, group_id, &key).await? {
                continue;
            }
            next = Some(
                key.to_bytes()
                    .map_err(|e| ServerError::InternalError(e.into()))?,
            );
            broken.push(BrokenFile {
                key: key.key,
                version_id: key.version_id.to_string(),
                reason: row.reason.into(),
                found_at_ms: row.found_at_ms,
            });
        }
        match more {
            Some(more) => after = Some(more),
            None => return Ok((broken, None)),
        }
    }
}

/// The answer when a request read its whole row budget without finding a row it may show.
fn scan_limit() -> ServerError {
    ServerError::ServiceUnavailableReason(
        "scan limit reached: too many recorded files this caller may not see".to_string(),
    )
}

/// Only current versions, and only objects the caller may read, are listed.
async fn visible(
    state: &ServerState,
    auth: &AuthContext,
    group_id: ulid::Ulid,
    key: &aruna_core::structs::storage::blob::VersionKey,
) -> ServerResult<bool> {
    if !drive(IsCurrentOperation::new(key), &state.get_ctx())
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?
    {
        return Ok(false);
    }
    let path = object_permission_path(
        state.get_realm_id(),
        group_id,
        state.get_node_id(),
        &key.bucket,
        &key.key,
    );
    crate::auth::permission_granted(state, auth, path, Permission::READ).await
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/storage/check",
    tag = "data/storage",
    summary = "Check a bucket for broken files",
    description = r#"Starts this node's background check of the current version of every key in a bucket.

**Authentication**: realm bearer token with WRITE on the owning group's admin path.

**Behavior**
- Each current version is checked for its record of the stored copy, for its group storage and
  with one existence request to the storage. Nothing is read or changed.
- Broken versions are recorded; a version found healthy again leaves the list.
- A new request restarts the check from the first key. A node restart resumes it.
- `GET` on this path reports the progress and the broken files."#,
    params(("bucket" = String, Path, description = "Bucket name as used on the S3 surface, without a leading slash")),
    responses(
        (
            status = 202,
            description = "The check as started; it runs in the background",
            body = CheckProgress,
            example = json!({
                "checked": 0,
                "broken": 0,
                "failed": 0,
                "started_at_ms": 1790000000000_u64
            })
        ),
        (status = 403, description = "Token from another realm, or no WRITE on the group admin path", body = ErrorResponse),
        (status = 404, description = "Bucket not found on this node, or no longer owned by the authorized group", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn start_bucket_check(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(bucket): Path<String>,
) -> ServerResult<(StatusCode, Json<CheckProgress>)> {
    let group_id = bucket_info(&state, &bucket).await?.group_id;
    ensure_group_admin(&state, &auth, group_id).await?;
    let operation = StartCheckOperation::new(bucket, group_id, unix_timestamp_millis());
    let record = drive(operation, &state.get_ctx())
        .await
        .map_err(|error| match error {
            StartCheckError::NoSuchBucket => ServerError::NotFound,
            other => ServerError::InternalError(other.into()),
        })?;
    Ok((StatusCode::ACCEPTED, Json(record.into())))
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/storage/check/cleanup",
    tag = "data/storage",
    summary = "Delete a bucket's broken files",
    description = r#"Deletes the versions the last storage check recorded as broken, like an S3 `DeleteObject` with their version id.

**Authentication**: realm bearer token with WRITE on the bucket, as for deleting objects, and WRITE
on the owning group's admin path, as for the bucket's storage settings.

**Behavior**
- Each file also needs WRITE on its own object path and must pass the request policies, as in an
  S3 `DeleteObjects`; denied files stay listed and count in `denied`.
- Each file is first checked again, as the check does, which updates its record. A file that its
  storage has at its place again is not deleted and leaves the list (`healed`); the existence
  request reads no bytes. A file whose storage cannot answer stays listed and counts in `kept`.
- A version is not deleted while this node records another place for its bytes; it stays listed
  and counts in `kept`. Such a place is a local copy elsewhere, a file a linked storage import
  registered for the version (also on a disabled storage), the file it was imported from when that
  is not its lost file, or another version of the same key with the same content. Import
  registrations are found among the import rows a key rename moved to the key, and among the rows
  of the bucket's linked storages whose path starts with a path the rule gives the key: its
  imported file, or a file of its current or an earlier write pattern, so a tagged copy counts as
  well. A path comes from the key without the rule's key prefix, as for an upload, and from the
  whole key, as for a file the import found.
  A key inside a folder of a discovery mapping keeps its versions, because its files may
  have any path. Without a record of its copy (`missing_record`) any registration keeps it, its
  own included. The cleanup asks no storage about these places, and a lookup that fails keeps the
  version. The lookup runs again in the delete's own transaction, so a place an import records
  meanwhile keeps the version too.
- So two versions of a key with the same content keep each other even when both files are lost;
  delete such a version on purpose with an S3 `DeleteObject` that names its version id. The same
  bytes under another key are not looked for.
- A User node (a device) deletes no version: a realm holder may serve it. Its broken files stay
  listed and count in `kept`. A node the realm config does not list, or whose config is missing
  or unreadable, deletes none either and answers with `role_unknown` set; a storage error while
  reading the config fails the request instead.
- Only versions whose record did not change since the check are deleted, decided in the delete's
  own transaction. Others stay recorded until the next check. A version already deleted
  otherwise only loses its record and does not count in `deleted`.
- A version a release pins is not deleted, as for an S3 `DeleteObject` of one version. It stays
  listed and counts in `kept`, and in `pinned` when the release check ran for it; a version kept
  earlier, on a device or for another copy, is not checked. A release published meanwhile fails
  the delete in its own transaction.
- A release crate is not deleted either, so the release check of its members does not depend on
  the order of the files. It stays listed and counts in `kept`, and in `pinned` when nothing kept
  it earlier; delete it with an explicit permanent delete of its version.
- A deleted current version makes the key show its previous version, if one exists.
- One request handles up to 1000 recorded versions after `after`, and starts no further one after
  about 30 seconds of work, so it answers inside the request deadline; pass `next` to go on. It
  reads at most 10000 recorded files and answers 503 if it may delete none of them."#,
    params(
        ("bucket" = String, Path, description = "Bucket name as used on the S3 surface, without a leading slash"),
        CleanupQuery
    ),
    responses(
        (
            status = 200,
            description = "What the request deleted",
            body = BucketCleanupResponse,
            example = json!({
                "bucket": "research-raw",
                "deleted": 2,
                "kept": 1,
                "pinned": 1,
                "healed": 0,
                "denied": 0,
                "role_unknown": false,
                "next": "0c72657365617263682d7261770e67656e65732f612e6661612e677a1a30314a4d5052543031323334353637383941424344454647484a"
            })
        ),
        (status = 400, description = "Invalid `after`", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or no WRITE on the bucket or the group admin path", body = ErrorResponse),
        (status = 404, description = "Bucket not found on this node", body = ErrorResponse),
        (status = 503, description = "10000 recorded files were read without one this caller may see", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn clean_bucket_check(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(bucket): Path<String>,
    Query(query): Query<CleanupQuery>,
) -> ServerResult<Json<BucketCleanupResponse>> {
    let after = parse_after(query.after.as_deref())?;
    let group_id = bucket_info(&state, &bucket).await?.group_id;
    ensure_bucket(&state, &auth, &bucket, group_id, Permission::WRITE).await?;
    ensure_group_admin(&state, &auth, group_id).await?;
    let template = DeleteObjectInput {
        bucket: bucket.clone(),
        key: String::new(),
        version_id: None,
        group_id,
        realm_id: state.get_realm_id(),
        node_id: state.get_node_id(),
        deleted_by: auth.user_id,
    };
    let clean = CleanBrokenOperation::new(&template, &auth, after, (PAGE_MAX, SCAN_MAX));
    let cleaned = drive(clean, &state.get_ctx())
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
    if cleaned.exhausted {
        return Err(scan_limit());
    }
    Ok(Json(BucketCleanupResponse {
        bucket,
        deleted: cleaned.deleted,
        kept: cleaned.kept,
        pinned: cleaned.pinned,
        healed: cleaned.healed,
        denied: cleaned.denied,
        role_unknown: cleaned.role_unknown,
        next: cleaned.next.map(|key| hex::encode(key.as_ref() as &[u8])),
    }))
}

#[cfg(test)]
#[path = "checks_tests.rs"]
mod tests;
