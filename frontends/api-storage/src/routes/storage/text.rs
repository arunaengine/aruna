//! Serves small text writes over REST, the route a member relays an MCP text write to when the
//! coordinator of the key's range of a distributed bucket is another node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::blob::object_permission_path;
use aruna_ops_data::s3::bucket::write_guard::BucketGuardOperation;
use aruna_ops_data::staging::offered_directory::OfferedDirectoryError;
use aruna_runner::driver::drive;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::HeaderMap;
use axum::{Extension, Json};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::RealmAuth;
use crate::auth::{ValidatedBearer, ensure_permission};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::routes::relay::{relay_json, rest_target};
use crate::routes::storage::writes::{
    TextObjectRequest, WriteObjectInput, WriteObjectOutput, store_text,
};
use crate::server::state::ServerState;

/// The largest text body one write stores, as for the MCP text tool.
const MAX_TEXT_BYTES: usize = 1024 * 1024;
/// Room for JSON framing and worst-case `\uXXXX` escapes around a 1 MiB text body.
const MAX_TEXT_BODY: usize = MAX_TEXT_BYTES * 6 + 64 * 1024;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(write_text_object))
        .layer(DefaultBodyLimit::max(MAX_TEXT_BODY))
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/objects/text",
    tag = "data/storage",
    summary = "Write a small text object",
    description = r#"Stores at most 1 MiB of UTF-8 text as a new version of one key.

**Authentication**: realm bearer token with WRITE on the object's path on this node.

**Behavior**
- The whole body is replaced; an existing key gets a new version.
- In a distributed bucket only the coordinator of the key's range writes: another member relays the
  request there with the caller's bearer token, and the coordinator checks the caller again on its
  own path. An unreachable coordinator fails the write at once."#,
    params(("bucket" = String, Path, description = "Bucket name as used by the S3 surface")),
    request_body(
        content = TextObjectRequest,
        example = json!({
            "key": "notes/summary.md",
            "text": "# Summary\n",
            "content_type": "text/markdown"
        })
    ),
    responses(
        (status = 200, description = "The stored version", body = WriteObjectOutput, example = json!({
            "bucket": "project-data",
            "key": "notes/summary.md",
            "version_id": "01JMPRT0123456789ABCDEFGHJ",
            "size": 10,
            "content_type": "text/markdown",
            "node_id": "1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978"
        })),
        (status = 400, description = "Malformed body, the key is not a valid object key or too long for the group's storage, or a placement rule refuses this node (`placement_policy_denied`)", body = ErrorResponse),
        (status = 403, description = "No WRITE on the object's path, or the bucket is a read-only offered directory", body = ErrorResponse),
        (status = 404, description = "No such bucket", body = ErrorResponse),
        (status = 409, description = "The group's quota or the storage behind the bucket is full, or the bucket is being deleted", body = ErrorResponse),
        (status = 413, description = "The text is larger than 1 MiB", body = ErrorResponse),
        (status = 503, description = "The coordinator of the key's range is unreachable, the bucket is not active yet, a permanent deletion suspends its writes, a placement rule cannot be read, or the usage is being counted anew; retry later", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn write_text_object(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    headers: HeaderMap,
    Path(bucket): Path<String>,
    JsonBody(request): JsonBody<TextObjectRequest>,
) -> ServerResult<Json<WriteObjectOutput>> {
    crate::object_key::validate_object_key(&request.key)
        .map_err(|_| ServerError::BadRequestReason("the key is not a valid object key".into()))?;
    if request.text.len() > MAX_TEXT_BYTES {
        return Err(ServerError::PayloadTooLarge(format!(
            "text is {} bytes and one write stores at most {MAX_TEXT_BYTES}",
            request.text.len()
        )));
    }
    drive(
        BucketGuardOperation::new(bucket.as_str()),
        state.get_ctx().as_ref(),
    )
    .await
    .map_err(OfferedDirectoryError::from)
    .map_err(|error| match error {
        OfferedDirectoryError::ReadOnly(_) => ServerError::Forbidden,
        error => ServerError::InternalError(error.into()),
    })?;
    let info = bucket_info(&state, &bucket).await?;
    let path = object_permission_path(
        state.get_realm_id(),
        info.group_id,
        state.get_node_id(),
        &bucket,
        &request.key,
    );
    ensure_permission(&state, &auth, path, Permission::WRITE).await?;
    if let Some(forward) = rest_target(&state, &info, &request.key, &headers).await? {
        let path = format!("/data/buckets/{bucket}/objects/text");
        let (_, answer) = relay_json(&state, &forward, &path, bearer.as_ref(), &request).await?;
        return Ok(Json(answer));
    }
    let input = WriteObjectInput {
        node_id: None,
        bucket,
        key: request.key,
        text: request.text,
        content_type: request.content_type,
    };
    let stored = store_text(&state, &auth, &info, input, Default::default()).await?;
    Ok(Json(stored))
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
