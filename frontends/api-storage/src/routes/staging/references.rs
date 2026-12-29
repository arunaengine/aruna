//! Serves the reference listing route: a bucket's objects with their source bindings.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::{RealmAuth, ensure_permission};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::routes::storage::connectors::ApiConnectorKind;
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::blob::bucket_permission_path;
use aruna_core::structs::storage::distribution::route::ReadRoute;
use aruna_ops_data::distribution::routing::route_read;
use aruna_ops_data::s3::object::list::{
    ListBucketInput, ListBucketOperation, ListContinuationToken,
};
use aruna_ops_identity::auth::request_authorization::BucketAccessOperation;
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::ToSchema;

const DEFAULT_REFERENCE_LIMIT: usize = 500;
const MAX_REFERENCE_LIMIT: usize = 1000;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct ReferenceListQuery {
    pub bucket: String,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ReferenceListEntry {
    pub key: String,
    pub size: u64,
    pub referenced: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<ApiConnectorKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connector_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_node_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ReferenceListResponse {
    /// Includes materialized and referenced objects so clients can aggregate totals.
    pub entries: Vec<ReferenceListEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// False when this member of a distributed bucket does not keep every range the listing
    /// reaches, or is still catching up, so objects may be missing.
    pub complete: bool,
}

#[utoipa::path(
    get,
    path = "/data/staging/references",
    tag = "data/staging",
    summary = "List a bucket's objects with their source bindings",
    description = r#"Lists a bucket's live objects in key order, saying for each whether it is stored here or referenced.

**Authentication**: realm bearer token with READ on the bucket, checked against the group that owns
the bucket, which is resolved first. Keys the caller may not read, for example under a deny or
outside a path restriction, are left out of the page.

**Behavior**
- This is a node-local listing of the bucket as this node currently sees it, so objects written
  elsewhere appear once they have replicated here.
- In a distributed bucket `complete` is false when this node does not keep every key range the
  prefix reaches, or is still catching up; the page then lists only what this node holds, and
  a node that keeps every range answers in full.
- Every live object is returned, materialized and referenced alike, which is what lets a caller
  total a bucket in one pass.
- `referenced` false means the bytes are stored here and `size` is the stored blob size.
- `referenced` true means the object is still only a pointer, `size` is the length its source
  reported, and `kind` with `source_path` describe where it points, `connector_id` for an external
  source connector or `origin_node_id` for another Aruna node."#,
    params(
        ("bucket" = String, Query, description = "Bucket to list, as used by the S3 surface"),
        ("prefix" = Option<String>, Query, description = "Return only objects whose key starts with this prefix; an empty value is treated as no prefix"),
        ("limit" = Option<usize>, Query, description = "Page size; defaults to 500 when absent or zero and is capped at 1000"),
        ("cursor" = Option<String>, Query, description = "Opaque `next_cursor` from the previous page, passed back unchanged; omit for the first page")
    ),
    responses(
        (
            status = 200,
            description = "One page of the bucket's objects with their binding details; `next_cursor` appears only when a further page exists",
            body = ReferenceListResponse,
            example = json!({
                "entries": [
                    {
                        "key": "genomes/2026/a.fna.gz",
                        "size": 1048576,
                        "referenced": false
                    },
                    {
                        "key": "genomes/2026/b.fna.gz",
                        "size": 2097152,
                        "referenced": true,
                        "kind": "http",
                        "source_path": "refseq/2026/b.fna.gz",
                        "connector_id": "01JCONNECTOR0123456789ABCD"
                    }
                ],
                "next_cursor": "AWdlbm9tZXMvMjAyNi9iLmZuYS5neg",
                "complete": true
            })
        ),
        (status = 400, description = "The cursor could not be decoded", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or no READ on the bucket", body = ErrorResponse),
        (status = 404, description = "No bucket of that name is known to this node", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_references(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(query): Query<ReferenceListQuery>,
) -> ServerResult<(StatusCode, Json<ReferenceListResponse>)> {
    let bucket_info = bucket_info(&state, &query.bucket).await?;
    let bucket_path = bucket_permission_path(
        state.get_realm_id(),
        bucket_info.group_id,
        state.get_node_id(),
        &query.bucket,
    );
    ensure_permission(&state, &auth, bucket_path, Permission::READ).await?;
    // Denies, path restrictions and request rules below the bucket hide single keys.
    let ids = (
        state.get_realm_id(),
        bucket_info.group_id,
        state.get_node_id(),
    );
    let load = BucketAccessOperation::new(&auth, ids, &query.bucket);
    let access = drive(load, &state.get_ctx())
        .await
        .map_err(ServerError::from)?;

    let continuation_token = decode_reference_cursor(query.cursor.as_deref())?;
    let limit = query
        .limit
        .filter(|limit| *limit > 0)
        .unwrap_or(DEFAULT_REFERENCE_LIMIT)
        .min(MAX_REFERENCE_LIMIT);
    let prefix = query.prefix.filter(|prefix| !prefix.is_empty());
    let complete = match bucket_info.distribution.as_ref() {
        None => true,
        Some(binding) => {
            let reach = prefix.as_deref().unwrap_or_default();
            let route = drive(route_read(binding, reach, true), state.get_ctx().as_ref()).await;
            matches!(route, Ok(ReadRoute::Local { catching_up: false }))
        }
    };
    let result = drive(
        ListBucketOperation::new(ListBucketInput {
            bucket: query.bucket,
            group_id: bucket_info.group_id,
            continuation_token,
            max_keys: Some(limit),
            prefix,
            delimiter: None,
            start_after: None,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;

    let entries = result
        .objects
        .into_iter()
        .filter(|object| access.allows(Some(&object.head.key), &Permission::READ))
        .map(|object| ReferenceListEntry {
            size: object
                .location
                .as_ref()
                .map(|location| location.blob_size)
                .or_else(|| {
                    object
                        .source_metadata
                        .as_ref()
                        .map(|metadata| metadata.content_length)
                })
                .unwrap_or_default(),
            key: object.head.key,
            referenced: object.referenced,
            kind: object.kind.map(Into::into),
            source_path: object.source_path,
            connector_id: object.connector_id.map(|id| id.to_string()),
            origin_node_id: object.origin_node_id.map(|id| id.to_string()),
        })
        .collect();
    let next_cursor = result
        .continuation_token
        .map(encode_reference_cursor)
        .transpose()?;

    Ok((
        StatusCode::OK,
        Json(ReferenceListResponse {
            entries,
            next_cursor,
            complete,
        }),
    ))
}

fn decode_reference_cursor(cursor: Option<&str>) -> ServerResult<Option<ListContinuationToken>> {
    cursor
        .map(|cursor| {
            let bytes = aruna_core::cursor::decode(cursor).map_err(|_| ServerError::BadRequest)?;
            ListContinuationToken::from_bytes(&bytes).map_err(|_| ServerError::BadRequest)
        })
        .transpose()
}

fn encode_reference_cursor(token: ListContinuationToken) -> ServerResult<String> {
    token
        .to_bytes()
        .map(aruna_core::cursor::encode)
        .map_err(|error| ServerError::InternalError(error.into()))
}
