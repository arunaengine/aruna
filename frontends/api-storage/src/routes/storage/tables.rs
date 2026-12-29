//! Creates and lists table buckets, node-local buckets whose objects change only through the
//! Iceberg catalog, and inspects and releases their tables.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use aruna_core::structs::identity::identifier::{Identifier, IdentifierTarget};
use aruna_ops_data::transfer::release::publish::ReleaseSpec;
use axum::Extension;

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

use super::bucket::metadata::BucketIdentifierBody;
use super::query::{
    AdmittedTables, InlineFormat, PlanReads, SqlAnswer, SqlRequest, SqlRows, TableSource,
    admit_tables, answer_admitted, caller_token, readable_bucket, run_planning,
};
use super::table_jobs::{
    Draft, JobOutput, JobResources, QueryJobAccepted, TARGET_BYTES, executor_here, group_write,
    job_prefix, output_bucket, submit,
};
use crate::auth::{RealmAuth, ValidatedBearer, ensure_permission};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::routes::iceberg::job_target;
use crate::routes::iceberg::{collect, releases, sql_input};
use crate::server::state::ServerState;
use aruna_core::query::InputTable;
use aruna_core::query::{IcebergInput, JobPlan, QueryTask, ReadReach};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::table_job::{TableJob, TableJobKind};
use aruna_ops_data::transfer::collect::DEFAULT_GRACE_MS;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(create_table_bucket, list_table_buckets))
        .routes(routes!(inspect_table))
        .routes(routes!(release_table))
        .routes(routes!(collect_table))
        .routes(routes!(ingest_table))
        .routes(routes!(compact_table))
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

#[derive(Debug, Deserialize, IntoParams)]
pub struct TableInspectParams {
    /// Sample rows to return, 50 by default.
    pub rows: Option<u64>,
    /// The snapshot to read; the current one, or the release's, when absent.
    pub snapshot_id: Option<i64>,
    /// A release label, read exactly as it was published.
    pub release: Option<String>,
}

/// The schema and first rows of one table snapshot.
#[derive(Debug, Serialize, ToSchema)]
pub struct TableInspectReport {
    pub metadata_location: String,
    pub snapshot_id: Option<i64>,
    #[serde(flatten)]
    pub sample: SqlRows,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct TableReleaseRequest {
    /// The release label: letters, digits, `.`, `_` and `-`.
    pub label: String,
    /// Where the release came from, such as its DOI.
    #[serde(default)]
    pub upstream: Vec<BucketIdentifierBody>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TableReleaseResponse {
    /// The server-chosen crate key, `_releases/<namespace>/<table>/<label>.rocrate.json`.
    pub key: String,
    pub version_id: String,
    pub files: usize,
    pub replayed: bool,
    pub metadata_location: String,
    pub snapshot_id: Option<i64>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct TableCollectRequest {
    /// Hours a replaced or unreferenced file stays readable; 72 by default, at least 1.
    pub grace_hours: Option<u64>,
    /// Expires the snapshots committed more than this many hours ago, but the current one and
    /// those a branch or tag names.
    pub expire_after_hours: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TableCollectReport {
    pub expired_snapshots: usize,
    /// Versions permanently deleted, their bytes and quota freed.
    pub purged: usize,
    /// Versions a release pins, which stay.
    pub pinned: usize,
    /// Versions still reachable, inside the grace or kept as the pointer head.
    pub retained: usize,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TableIngestRequest {
    /// The bucket the source is read from.
    pub source_bucket: String,
    /// One key, every object of one format below a prefix, or an Iceberg table.
    pub source: TableSource,
    /// Columns the rows are sorted by, so row group statistics prune lookups.
    #[serde(default)]
    pub sort_by: Vec<String>,
    /// Columns that get Bloom filters for exact-key lookups.
    #[serde(default)]
    pub lookup: Vec<String>,
    /// About this many bytes per written file; 128 MiB by default.
    pub target_bytes: Option<u64>,
    /// An ordinary bucket of the table's group on this node where the files wait for the commit.
    pub workspace: String,
    #[serde(default)]
    pub resources: JobResources,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TableCompactRequest {
    /// About this many bytes per written file; 128 MiB by default.
    pub target_bytes: Option<u64>,
    /// An ordinary bucket of the table's group on this node where the files wait for the commit.
    pub workspace: String,
    #[serde(default)]
    pub resources: JobResources,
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
    request_body(content = CreateTableBucket, example = json!({ "name": "sensors" })),
    responses(
        (status = 201, description = "The table bucket", body = TableBucketView, example = json!({
            "name": "sensors",
            "group_id": "01JD8ZQ4N8M0V3XJ9Q4N8M0V3X",
            "created_at_ms": 1764115200000u64,
            "created_by": "01JD8ZQ4N8M0V3XJ9Q4N8M0V3Y"
        })),
        (status = 400, description = "Malformed body, or the name is no valid bucket name", body = ErrorResponse),
        (status = 403, description = "No WRITE on the bucket path", body = ErrorResponse),
        (status = 409, description = "A bucket of the name exists", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn create_table_bucket(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(group_id): Path<Ulid>,
    JsonBody(request): JsonBody<CreateTableBucket>,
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
        created_at_ms: (created.created_at.duration_since(SystemTime::UNIX_EPOCH))
            .map_or(0, |since| since.as_millis() as u64),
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
        (status = 200, description = "One page of table buckets", body = TableBucketPage, example = json!({
            "buckets": [{
                "name": "sensors",
                "group_id": "01JD8ZQ4N8M0V3XJ9Q4N8M0V3X",
                "created_at_ms": 1764115200000u64,
                "created_by": "01JD8ZQ4N8M0V3XJ9Q4N8M0V3Y"
            }],
            "next_cursor": null
        })),
        (status = 400, description = "The cursor is not one a previous page returned", body = ErrorResponse),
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
    let list = ListTablesOperation::new(Some(group_id), params.cursor.as_deref());
    let list = list.map_err(|_| ServerError::BadRequestReason("the cursor is not valid".into()))?;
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

#[utoipa::path(
    get,
    path = "/data/buckets/{bucket}/tables/{namespace}/{table}/inspect",
    tag = "data/tables",
    summary = "Inspect an Iceberg table",
    description = r#"Reads the columns and first rows of a table snapshot in a query worker.

**Authentication**: realm bearer token with READ on the table's path, and on the release crate
when `release` is given.

**Behavior**
- The worker reads only the files of the table's own location through the loopback S3 listener.
- `release` reads the snapshot the release pinned, also after the snapshot expired."#,
    params(
        ("bucket" = String, Path, description = "Table bucket name"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name"),
        TableInspectParams
    ),
    responses(
        (status = 200, description = "The table sample", body = TableInspectReport, example = json!({
            "metadata_location": "s3://sensors/_tables/lab/samples/0198a5b2-7c1e-7000-8000-000000000001/metadata/00001-5f0c.metadata.json",
            "snapshot_id": 3051729675574597004i64,
            "columns": [{ "name": "id", "data_type": "Int64", "nullable": false }],
            "rows": [{ "id": 1 }, { "id": 2 }],
            "row_count": 2,
            "truncated": false
        })),
        (status = 400, description = "The bucket is no table bucket", body = ErrorResponse),
        (status = 403, description = "No READ on the table", body = ErrorResponse),
        (status = 404, description = "No such table, snapshot or release", body = ErrorResponse),
        (status = 422, description = "The table could not be read (`query_failed`)", body = ErrorResponse),
        (status = 503, description = "No query worker is available on this node", body = ErrorResponse),
        (status = 504, description = "The inspection exceeded the query time limit (`query_deadline`)", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn inspect_table(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path((bucket, namespace, table)): Path<(String, String, String)>,
    Query(params): Query<TableInspectParams>,
) -> ServerResult<Json<TableInspectReport>> {
    let name = format!("{namespace}.{table}");
    let source = (name.as_str(), params.snapshot_id, params.release.as_deref());
    // A locked bucket refuses before the catalog reads anything of it.
    let (info, incarnation) = readable_bucket(&state, &bucket).await?;
    // The sample reads exactly the snapshot resolved here, which the report names.
    let (input, root) = sql_input(&state, &auth, &bucket, source).await?;
    let admitted = AdmittedTables {
        info,
        incarnation,
        tables: vec![InputTable {
            alias: "sampled".to_string(),
            files: Vec::new(),
            iceberg: Some(input.clone()),
        }],
        keys: vec![ReadReach::Folder(root)],
    };
    let request = SqlRequest {
        sql: format!("SELECT * FROM sampled LIMIT {}", params.rows.unwrap_or(50)),
        tables: BTreeMap::new(),
        format: InlineFormat::Json,
        inline_max_bytes: None,
        strict_inline: false,
        output: None,
    };
    let answered = answer_admitted((&state, &auth, bearer.as_ref()), &bucket, admitted, request);
    match answered.await? {
        SqlAnswer::Rows(sample) => Ok(Json(TableInspectReport {
            metadata_location: input.metadata_location,
            snapshot_id: input.snapshot_id,
            sample,
        })),
        _ => Err(ServerError::InternalError(
            "the worker answered another task".to_string().into(),
        )),
    }
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/tables/{namespace}/{table}/releases",
    tag = "data/tables",
    summary = "Release a table snapshot",
    description = r#"Publishes a release crate that pins every current file of the table and its pointer.

The current snapshot then stays readable with `release=<label>` after it expires.

**Authentication**: realm bearer token with READ on the table and the permissions of an ordinary
release publish.

**Behavior**
- The crate key is chosen by the server; a table bucket takes no release at any other key.
- Publishing an unchanged release again answers the existing version with `replayed`. A label that
  names another state of the table is refused with 409."#,
    params(
        ("bucket" = String, Path, description = "Table bucket name"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name")
    ),
    request_body(content = TableReleaseRequest, example = json!({
        "label": "2026-11",
        "upstream": [{ "name": "DOI", "value": "10.5281/zenodo.1", "url": "https://doi.org/10.5281/zenodo.1" }]
    })),
    responses(
        (status = 200, description = "The release", body = TableReleaseResponse, example = json!({
            "key": "_releases/lab/samples/2026-11.rocrate.json",
            "version_id": "01JMPRT0123456789ABCDEFGHJ",
            "files": 7,
            "replayed": false,
            "metadata_location": "s3://sensors/_tables/lab/samples/0198a5b2-7c1e-7000-8000-000000000001/metadata/00001-5f0c.metadata.json",
            "snapshot_id": 3051729675574597004i64
        })),
        (status = 400, description = "Malformed body, the label or bucket is not valid", body = ErrorResponse),
        (status = 403, description = "No permission to release", body = ErrorResponse),
        (status = 404, description = "No such table", body = ErrorResponse),
        (status = 409, description = "The label names another state of the table, or the release key changed during the publish", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn release_table(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path((bucket, namespace, table)): Path<(String, String, String)>,
    JsonBody(request): JsonBody<TableReleaseRequest>,
) -> ServerResult<Json<TableReleaseResponse>> {
    let upstream: Vec<Identifier> = (request.upstream.iter())
        .map(|identifier| Identifier {
            name: identifier.name.clone(),
            value: identifier.value.clone(),
            url: identifier.url.clone(),
            target: IdentifierTarget::Key,
        })
        .collect();
    aruna_core::structs::storage::bucket_metadata::validate_identifiers(&upstream)
        .map_err(ServerError::BadRequestReason)?;
    let spec = ReleaseSpec {
        label: request.label,
        prefix: String::new(),
        upstream,
        preparation: Vec::new(),
    };
    let bearer = bearer.as_ref().map(|bearer| bearer.as_str().to_string());
    let target = (bucket.as_str(), namespace.as_str(), table.as_str());
    let release = releases::publish(&state, &auth, bearer, target, spec).await?;
    Ok(Json(TableReleaseResponse {
        key: release.key,
        version_id: release.version_id.to_string(),
        files: release.files,
        replayed: release.replayed,
        metadata_location: release.metadata_location,
        snapshot_id: release.snapshot_id,
    }))
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/tables/{namespace}/{table}/collect",
    tag = "data/tables",
    summary = "Collect a table's unreferenced files",
    description = r#"Expires old snapshots and permanently deletes the table's file versions nothing reaches any more.

**Authentication**: realm bearer token with WRITE on the table's path on its owner node.

**Behavior**
- Kept are the pointer head (also a dropped table's), the live metadata file and everything its
  snapshots reach, and what metadata replaced within the grace window reaches.
- A version is deleted only once it is older than the grace window and no release pins it.
- Every delete requires the pointer head to be as it was planned: a commit meanwhile ends the
  collection with 409, and a later one plans again."#,
    params(
        ("bucket" = String, Path, description = "Table bucket name"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name")
    ),
    request_body(content = TableCollectRequest, example = json!({
        "grace_hours": 72,
        "expire_after_hours": 720
    })),
    responses(
        (status = 200, description = "What the collection did", body = TableCollectReport, example = json!({
            "expired_snapshots": 3,
            "purged": 41,
            "pinned": 6,
            "retained": 128
        })),
        (status = 400, description = "Malformed body, or the bucket is no table bucket", body = ErrorResponse),
        (status = 403, description = "No WRITE on the table", body = ErrorResponse),
        (status = 409, description = "The table changed during the collection", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn collect_table(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path((bucket, namespace, table)): Path<(String, String, String)>,
    JsonBody(request): JsonBody<TableCollectRequest>,
) -> ServerResult<Json<TableCollectReport>> {
    let hour = 60 * 60 * 1000;
    let grace = request
        .grace_hours
        .map_or(DEFAULT_GRACE_MS, |hours| hours.saturating_mul(hour));
    let now = aruna_clock::unix_timestamp_millis();
    let expire =
        (request.expire_after_hours).map(|hours| now.saturating_sub(hours.saturating_mul(hour)));
    let target = (bucket.as_str(), namespace.as_str(), table.as_str());
    let token = caller_token(bearer.as_ref())?;
    let report = collect::collect((&state, &auth, &token), target, (grace, expire)).await?;
    Ok(Json(TableCollectReport {
        expired_snapshots: report.expired_snapshots,
        purged: report.report.purged,
        pinned: report.report.pinned,
        retained: report.report.retained,
    }))
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/tables/{namespace}/{table}/ingest",
    tag = "data/tables",
    summary = "Ingest files into a table",
    description = r#"Appends the rows of tabular files to an Iceberg table through a compute job.

**Authentication**: realm bearer token with READ on the source, WRITE on the table, the workspace
bucket and the table's group.

**Behavior**
- The source is Parquet, Arrow IPC, CSV, TSV, JSON Lines or XLSX files, text also gzip or zstd
  compressed, or an Iceberg table. The files of one source share a format and compression, CSV
  and TSV files also their column names and the order of them.
- An XLSX file is read from its first sheet with cells, the first row naming the columns.
- The job is pinned by the server to the table's node; a node without an executor refuses it.
- The rows are sorted by `sort_by`, written in the table's schema with Bloom filters on `lookup`,
  and appended in one snapshot once the job finished, at most once however often it is retried.
- Columns are matched by name and cast to the table's types; every table column must be present.
- A `vault_locked` bucket is refused.
- A workspace that is missing or belongs to another group is not found; a table bucket as
  the workspace is refused with `table_bucket`."#,
    params(
        ("bucket" = String, Path, description = "Table bucket name"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name")
    ),
    request_body(content = TableIngestRequest, example = json!({
        "source_bucket": "raw",
        "source": { "prefix": "readings/2026-11/", "format": "parquet" },
        "sort_by": ["sensor_id"],
        "lookup": ["sensor_id"],
        "workspace": "scratch"
    })),
    responses(
        (status = 202, description = "The admitted job", body = QueryJobAccepted, example = json!({
            "job_id": "01JMPRT0123456789ABCDEFGHJ",
            "state": "queued",
            "output_bucket": "scratch",
            "output_prefix": "_query_jobs/01jmprt0123456789abcdefghk/"
        })),
        (status = 400, description = "The request, a column or the source is not valid", body = ErrorResponse),
        (status = 403, description = "A permission is missing or a bucket is vault locked", body = ErrorResponse),
        (status = 404, description = "No such table, or no such workspace in the table's group", body = ErrorResponse),
        (status = 409, description = "The table's node has no executor, the workspace is a table bucket, or the source is a prefix of a distributed bucket", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn ingest_table(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path((bucket, namespace, table)): Path<(String, String, String)>,
    JsonBody(request): JsonBody<TableIngestRequest>,
) -> ServerResult<(StatusCode, Json<QueryJobAccepted>)> {
    // A workspace named as the source too is checked before the source is read, so the source
    // read cannot tell a bucket of another group from a missing one.
    if request.source_bucket == request.workspace {
        let names = (bucket.as_str(), namespace.as_str(), table.as_str());
        let target = job_target(&state, &auth, names).await?;
        group_write(&state, &auth, target.info.group_id).await?;
        output_bucket(&state, &auth, target.info.group_id, &request.workspace).await?;
    }
    let sources = BTreeMap::from([("source".to_string(), request.source)]);
    let source = admit_tables(&state, &auth, &request.source_bucket, &sources).await?;
    let source_table = source.tables.into_iter().next();
    let source_table =
        source_table.ok_or_else(|| ServerError::BadRequestReason("no source".into()))?;
    let keys = PlanReads {
        info: source.info,
        incarnation: source.incarnation,
        bucket: request.source_bucket,
        reach: source.keys,
    };
    let (sort_by, lookup) = (request.sort_by, request.lookup);
    let target_bytes = request.target_bytes.unwrap_or(TARGET_BYTES);
    let plan = |target| {
        let plan = JobPlan::Ingest {
            source: source_table,
            target,
            sort_by,
            lookup,
            target_bytes,
        };
        Ok((plan, vec![keys]))
    };
    let names = (bucket.as_str(), namespace.as_str(), table.as_str());
    let job = (TableJobKind::Ingest, request.workspace, request.resources);
    let accepted = table_job(&state, (&auth, bearer), names, job, plan).await?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/tables/{namespace}/{table}/compact",
    tag = "data/tables",
    summary = "Compact a table",
    description = r#"Rewrites the current snapshot of an Iceberg table into target-sized files, deletes applied.

**Authentication**: realm bearer token with WRITE on the table, the workspace bucket and the
table's group.

**Behavior**
- The job is pinned by the server to the table's node; a node without an executor refuses it.
- The snapshot and the files it replaces are captured at admission. The replacement commits only
  while none of them was removed and no delete file was added meanwhile.
- A `vault_locked` bucket is refused.
- A workspace that is missing or belongs to another group is not found; a table bucket as
  the workspace is refused with `table_bucket`."#,
    params(
        ("bucket" = String, Path, description = "Table bucket name"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name")
    ),
    request_body(content = TableCompactRequest, example = json!({
        "target_bytes": 268435456u64,
        "workspace": "scratch"
    })),
    responses(
        (status = 202, description = "The admitted job", body = QueryJobAccepted, example = json!({
            "job_id": "01JMPRT0123456789ABCDEFGHJ",
            "state": "queued",
            "output_bucket": "scratch",
            "output_prefix": "_query_jobs/01jmprt0123456789abcdefghk/"
        })),
        (status = 400, description = "Malformed body, or the table has nothing to compact", body = ErrorResponse),
        (status = 403, description = "A permission is missing or a bucket is vault locked", body = ErrorResponse),
        (status = 404, description = "No such table, or no such workspace in the table's group", body = ErrorResponse),
        (status = 409, description = "The table's node has no executor, or the workspace is a table bucket", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn compact_table(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path((bucket, namespace, table)): Path<(String, String, String)>,
    JsonBody(request): JsonBody<TableCompactRequest>,
) -> ServerResult<(StatusCode, Json<QueryJobAccepted>)> {
    let target_bytes = request.target_bytes.unwrap_or(TARGET_BYTES);
    let plan = |table| {
        Ok((
            JobPlan::Compact {
                table,
                target_bytes,
            },
            Vec::new(),
        ))
    };
    let names = (bucket.as_str(), namespace.as_str(), table.as_str());
    let job = (TableJobKind::Compact, request.workspace, request.resources);
    let accepted = table_job(&state, (&auth, bearer), names, job, plan).await?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

/// Admits a table job of `kind` on `target`, planned from `plan`, pinned to this node.
async fn table_job(
    state: &ServerState,
    (auth, bearer): (&AuthContext, Option<ValidatedBearer>),
    (bucket, namespace, table): (&str, &str, &str),
    (kind, workspace, resources): (TableJobKind, String, JobResources),
    plan: impl FnOnce(IcebergInput) -> ServerResult<(JobPlan, Vec<PlanReads>)>,
) -> ServerResult<QueryJobAccepted> {
    let target = job_target(state, auth, (bucket, namespace, table)).await?;
    group_write(state, auth, target.info.group_id).await?;
    output_bucket(state, auth, target.info.group_id, &workspace).await?;
    executor_here(state)?;
    let input = IcebergInput {
        bucket: bucket.to_string(),
        metadata_location: target.pointer.metadata_location.clone(),
        snapshot_id: None,
    };
    let (plan, extra) = plan(input)?;
    let mut reads = vec![PlanReads {
        info: target.info.clone(),
        incarnation: target.incarnation,
        bucket: bucket.to_string(),
        reach: vec![ReadReach::Folder(target.root.clone())],
    }];
    reads.extend(extra);
    let task = QueryTask::PlanJob {
        node_id: state.get_node_id(),
        plan,
    };
    let planned = run_planning(state, (auth, bearer.as_ref()), reads, task).await?;
    let prefix = job_prefix();
    let job = TableJob {
        kind,
        bucket: bucket.to_string(),
        incarnation: target.incarnation,
        namespace: namespace.to_string(),
        table: table.to_string(),
        table_uuid: target.pointer.table_uuid.clone(),
        base_snapshot_id: None,
        replaced: Vec::new(),
        workspace: workspace.clone(),
        prefix: prefix.clone(),
        auth: auth.clone(),
        grant: caller_token(bearer.as_ref())?,
    };
    let draft = Draft {
        group_id: target.info.group_id,
        name: format!("{kind:?} into {namespace}.{table}").to_lowercase(),
        output: JobOutput {
            bucket: workspace,
            prefix,
        },
        table: Some(job),
        target_node_id: Some(state.get_node_id()),
        resources,
    };
    submit(state, (auth, bearer), draft, planned).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::storage::writes::{WriteObjectInput, store_text};
    use crate::tests::distributed::{BUCKET, bucket_info, node_state, write};
    use aruna_core::keyspaces::{
        BUCKET_ENCRYPTION_KEYSPACE, S3_BUCKET_KEYSPACE, TABLE_BUCKET_KEYSPACE,
    };
    use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
    use aruna_core::structs::storage::table_bucket::{TablePointer, bucket_key, pointer_key};
    use axum::response::IntoResponse;

    // An ingest that names one bucket as its source and its workspace checks the workspace
    // first, so a vault locked bucket of another group answers exactly as a missing one.
    #[tokio::test]
    async fn shared_source_hidden() {
        let node = node_state().await;
        let pointer = TablePointer {
            table_uuid: "0198a5b2-7c1e-7000-8000-000000000002".to_string(),
            format_version: 2,
            sequence_number: 1,
            metadata_location: format!("s3://{BUCKET}/_tables/lab/runs/metadata/00001.json"),
            updated_at_ms: 1,
        };
        let written = WriteObjectInput {
            bucket: BUCKET.into(),
            key: pointer_key("lab", "runs"),
            text: String::from_utf8(pointer.to_json().unwrap()).unwrap(),
            content_type: None,
            node_id: None,
        };
        let info = bucket_info(node.group_id, None);
        let stored = store_text(&node.state, &node.owner, &info, written, Default::default());
        stored.await.unwrap();
        let row = TableBucket {
            incarnation: 1,
            created_at_ms: 1,
            created_by: node.owner.user_id,
        };
        let (key, value) = (bucket_key(BUCKET), row.to_bytes().unwrap());
        write(&node.state, TABLE_BUCKET_KEYSPACE, key, value).await;
        let other = bucket_info(Ulid::from_bytes([40; 16]), None)
            .to_bytes()
            .unwrap();
        write(&node.state, S3_BUCKET_KEYSPACE, "locked".into(), other).await;
        let locked = BucketEncryption {
            mode: EncryptionMode::VaultLocked,
            bucket_id: Some(Ulid::from_bytes([30; 16])),
            key_generation: 1,
            ..BucketEncryption::default()
        };
        let locked = locked.to_bytes().unwrap();
        write(
            &node.state,
            BUCKET_ENCRYPTION_KEYSPACE,
            "locked".into(),
            locked,
        )
        .await;
        let mut answers = Vec::new();
        for bucket in ["absent", "locked"] {
            let request = TableIngestRequest {
                source_bucket: bucket.into(),
                source: TableSource::Key {
                    key: "rows.parquet".into(),
                    version_id: None,
                },
                sort_by: Vec::new(),
                lookup: Vec::new(),
                target_bytes: None,
                workspace: bucket.into(),
                resources: JobResources::default(),
            };
            let path = Path((BUCKET.to_string(), "lab".to_string(), "runs".to_string()));
            let bearer = Extension(Some(ValidatedBearer::new_for_test("caller-token")));
            let (state, auth) = (State(node.state.clone()), RealmAuth(node.owner.clone()));
            let answer = ingest_table(state, auth, bearer, path, JsonBody(request)).await;
            let response = answer.expect_err("refused").into_response();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
            answers.push((status, body.unwrap()));
        }
        // The answer of a missing workspace, not the one of a missing table.
        let missing = ServerError::NotFound.into_response();
        let status = missing.status();
        let body = axum::body::to_bytes(missing.into_body(), usize::MAX).await;
        assert_eq!(answers[0], (status, body.unwrap()));
        assert_eq!(answers[1], answers[0]);
    }
}
