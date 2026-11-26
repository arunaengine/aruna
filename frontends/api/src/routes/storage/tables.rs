//! Creates and lists table buckets: node-local buckets whose objects follow the table layout and
//! change only through the Iceberg catalog and the few S3 writes that layout allows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::SystemTime;

use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::blob::{
    BucketInfo, bucket_permission_path, group_permission_path,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::table_bucket::TableBucket;
use aruna_ops_data::s3::bucket::create::{CreateBucketError, CreateBucketOperation};
use aruna_ops_data::s3::bucket::table::ListTablesOperation;
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::{RealmAuth, ensure_permission};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(create_table_bucket, list_table_buckets))
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct CreateTableBucket {
    /// The bucket name, as for S3 buckets.
    pub name: String,
}

/// One table bucket of a group.
#[derive(Debug, Serialize, Deserialize, ToSchema, PartialEq)]
pub struct TableBucketView {
    pub name: String,
    pub group_id: String,
    pub created_at_ms: u64,
    pub created_by: String,
}

impl TableBucketView {
    fn new(name: String, group_id: Ulid, row: &TableBucket) -> Self {
        Self {
            name,
            group_id: group_id.to_string(),
            created_at_ms: row.created_at_ms,
            created_by: row.created_by.to_string(),
        }
    }
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct TablePageParams {
    /// The `next_cursor` of the previous page.
    pub cursor: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TableBucketPage {
    pub buckets: Vec<TableBucketView>,
    /// Present while more buckets may follow.
    pub next_cursor: Option<String>,
}

#[utoipa::path(
    post,
    path = "/data/groups/{group_id}/table-buckets",
    tag = "data/tables",
    summary = "Create a table bucket",
    description = r#"Creates a node-local bucket for Apache Iceberg tables in the group.

**Authentication**: realm bearer token with WRITE on the new bucket's path on this node.

**Behavior**
- The bucket and its table registration are created in one transaction; compression is off,
  since Parquet compresses its own pages.
- Tables are created and committed through the Iceberg REST catalog under `/iceberg/v1`; S3 writes
  are limited to new table files, and deletes to release crates by version.
- A table bucket cannot be distributed or vault locked."#,
    params(("group_id" = String, Path, description = "Group id (ULID)")),
    request_body = CreateTableBucket,
    responses(
        (status = 201, description = "The table bucket", body = TableBucketView, example = json!({
            "name": "sensors",
            "group_id": "01JD8ZQ4N8M0V3XJ9Q4N8M0V3X",
            "created_at_ms": 1764115200000u64,
            "created_by": "01JD8ZQ4N8M0V3XJ9Q4N8M0V3Y"
        })),
        (status = 400, description = "The name is no valid bucket name", body = ErrorResponse),
        (status = 403, description = "No WRITE on the bucket path", body = ErrorResponse),
        (status = 409, description = "A bucket of the name exists", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn create_table_bucket(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(group_id): Path<Ulid>,
    Json(request): Json<CreateTableBucket>,
) -> ServerResult<(StatusCode, Json<TableBucketView>)> {
    if !s3s::path::check_bucket_name(&request.name) {
        return Err(ServerError::BadRequestReason(
            "the name is no valid bucket name".to_string(),
        ));
    }
    let (realm, node) = (state.get_realm_id(), state.get_node_id());
    let path = bucket_permission_path(realm, group_id, node, &request.name);
    ensure_permission(&state, &auth, path, Permission::WRITE).await?;
    let info = BucketInfo {
        group_id,
        created_at: SystemTime::now(),
        created_by: auth.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let create = CreateBucketOperation::new(request.name.clone(), info).as_table();
    let context = state.get_ctx();
    let created = drive(create, context.as_ref()).await;
    let created = created.map_err(|error| match error {
        CreateBucketError::BucketAlreadyExists => {
            ServerError::Conflict("a bucket of this name exists".to_string())
        }
        error => ServerError::InternalError(error.into()),
    })?;
    let view = TableBucketView {
        name: request.name,
        group_id: group_id.to_string(),
        created_at_ms: unix_ms(created.created_at),
        created_by: created.created_by.to_string(),
    };
    Ok((StatusCode::CREATED, Json(view)))
}

#[utoipa::path(
    get,
    path = "/data/groups/{group_id}/table-buckets",
    tag = "data/tables",
    summary = "List the table buckets of a group",
    description = r#"Lists the group's table buckets on this node by name, one page at a time.

**Authentication**: realm bearer token with READ on the group's data path on this node."#,
    params(("group_id" = String, Path, description = "Group id (ULID)"), TablePageParams),
    responses(
        (status = 200, description = "One page of table buckets", body = TableBucketPage),
        (status = 403, description = "No READ on the group's data path", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_table_buckets(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(group_id): Path<Ulid>,
    Query(params): Query<TablePageParams>,
) -> ServerResult<Json<TableBucketPage>> {
    let path = group_permission_path(state.get_realm_id(), group_id, state.get_node_id());
    ensure_permission(&state, &auth, path, Permission::READ).await?;
    let list = ListTablesOperation::new(group_id, params.cursor.as_deref());
    let context = state.get_ctx();
    let listed = drive(list, context.as_ref()).await;
    let (rows, next_cursor) = listed.map_err(|error| ServerError::InternalError(error.into()))?;
    let buckets = (rows.into_iter())
        .map(|(name, row)| TableBucketView::new(name, group_id, &row))
        .collect();
    Ok(Json(TableBucketPage {
        buckets,
        next_cursor,
    }))
}

fn unix_ms(time: SystemTime) -> u64 {
    let since = time
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}
