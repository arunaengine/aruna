//! Inspects tabular files and runs read-only SQL over a bucket in query workers; every input is
//! authorized before a worker starts and read again under the caller, so one denial fails all.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use aruna_core::query::{
    ColumnInfo, FileCompression, FileFormat, FileReport, GrantOwner, InputFile, InputTable,
    QueryError, QueryGrant, QueryOutput, QueryTask, ReadReach, ReadScope, ResultFormat,
    ResultIntent, ResultScope, ResultTarget, RowGroupInfo, WorkClass,
};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::structs::storage::blob::{BucketInfo, object_permission_path};
use aruna_core::structs::storage::encryption::EncryptionMode;
use aruna_ops_data::s3::bucket::encryption::ReadModeOperation;
use aruna_ops_data::s3::bucket::metadata::ReadIncarnationOperation;
use aruna_ops_data::s3::bucket::write_guard::BucketGuardOperation;
use aruna_ops_data::s3::object::list::{ListBucketInput, ListBucketOperation};
use aruna_ops_data::transfer::result_expiry::OpenIntentOperation;
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use rmcp::schemars;
use serde::{Deserialize, Deserializer, Serialize};
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use aruna_ops_identity::auth::error::token_grant;

use crate::auth::{RealmAuth, ValidatedBearer, ensure_permission};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::routes::iceberg::sql_input;
use crate::server::state::ServerState;

/// Encoded inline bytes a SQL answer holds unless the request asks for less.
pub const INLINE_MAX_BYTES: u64 = 4 << 20;
/// How long a materialized result under the default prefix lives unless the request says.
const DEFAULT_RESULT_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// The deadline of interactive work; a result must outlive it so no upload races its expiry.
const INTERACTIVE_DEADLINE: Duration = Duration::from_secs(30);
/// Table reads and job plans run in maintenance slots, which allow this long.
const READING_DEADLINE: Duration = Duration::from_secs(300);
const RESULT_PREFIX: &str = "_query_results/";
const SAMPLE_ROWS: u64 = 50;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(inspect_object))
        .routes(routes!(run_sql))
}

/// One column of a file or a result.
#[derive(
    Clone, Debug, Deserialize, Serialize, ToSchema, PartialEq, Eq, rmcp::schemars::JsonSchema,
)]
pub struct QueryColumn {
    pub name: String,
    /// The Arrow data type, such as `Int64` or `Utf8`.
    pub data_type: String,
    pub nullable: bool,
}

impl From<ColumnInfo> for QueryColumn {
    fn from(column: ColumnInfo) -> Self {
        Self {
            name: column.name,
            data_type: column.data_type,
            nullable: column.nullable,
        }
    }
}

/// Statistics of one column chunk; bounds as text.
#[derive(
    Clone, Debug, Deserialize, Serialize, ToSchema, PartialEq, Eq, rmcp::schemars::JsonSchema,
)]
pub struct ColumnRange {
    pub column: String,
    pub null_count: Option<u64>,
    pub min: Option<String>,
    pub max: Option<String>,
}

#[derive(
    Clone, Debug, Deserialize, Serialize, ToSchema, PartialEq, Eq, rmcp::schemars::JsonSchema,
)]
pub struct RowGroupStats {
    pub rows: u64,
    pub bytes: u64,
    pub columns: Vec<ColumnRange>,
}

impl From<RowGroupInfo> for RowGroupStats {
    fn from(group: RowGroupInfo) -> Self {
        Self {
            rows: group.rows,
            bytes: group.bytes,
            columns: (group.columns.into_iter())
                .map(|column| ColumnRange {
                    column: column.column,
                    null_count: column.null_count,
                    min: column.min,
                    max: column.max,
                })
                .collect(),
        }
    }
}

/// What an inspected file holds.
#[derive(Clone, Debug, Deserialize, Serialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct InspectReport {
    /// `parquet`, `arrow_ipc`, `csv`, `tsv` or `json_lines`.
    pub format: String,
    /// `none`, `gzip` or `zstd`.
    pub compression: String,
    pub columns: Vec<QueryColumn>,
    /// Exact for Parquet; absent for formats that are not counted without a full read.
    pub row_count: Option<u64>,
    pub row_groups: Vec<RowGroupStats>,
    /// Sample rows from `offset`, as JSON objects.
    #[schema(value_type = Vec<Object>)]
    pub rows: Vec<serde_json::Value>,
}

impl From<FileReport> for InspectReport {
    fn from(report: FileReport) -> Self {
        let format = match report.format {
            FileFormat::Parquet => "parquet",
            FileFormat::ArrowIpc => "arrow_ipc",
            FileFormat::Csv => "csv",
            FileFormat::Tsv => "tsv",
            FileFormat::JsonLines => "json_lines",
        };
        let compression = match report.compression {
            FileCompression::None => "none",
            FileCompression::Gzip => "gzip",
            FileCompression::Zstd => "zstd",
        };
        Self {
            format: format.to_string(),
            compression: compression.to_string(),
            columns: report.columns.into_iter().map(QueryColumn::from).collect(),
            row_count: report.row_count,
            row_groups: report
                .row_groups
                .into_iter()
                .map(RowGroupStats::from)
                .collect(),
            rows: report.rows,
        }
    }
}

#[derive(Debug, Deserialize, IntoParams, Serialize, rmcp::schemars::JsonSchema)]
pub struct InspectParams {
    /// The object key; its extension names the format, such as `.parquet` or `.csv.gz`.
    pub key: String,
    /// The first sample row, counted from zero.
    #[serde(default)]
    pub offset: u64,
    /// Sample rows to return; 50 by default.
    pub rows: Option<u64>,
    /// The exact version to read; the current version when absent.
    pub version_id: Option<String>,
}

#[utoipa::path(
    get,
    path = "/data/buckets/{bucket}/objects/inspect",
    tag = "data/query",
    summary = "Inspect a tabular file",
    description = r#"Reads the schema, statistics and sample rows of one tabular file in a query worker.

Supported are Parquet, Arrow IPC, CSV, TSV and JSON Lines files, text also gzip or zstd compressed.

**Authentication**: realm bearer token with READ on the object's path on this node.

**Behavior**
- The format follows the key's extension; any other extension is refused with 400.
- The worker reads the current version through this node's loopback S3 listener with the caller's
  own authority, so access policies and decryption apply as for any read.
- Parquet files report their row count and the statistics of every row group.
- A `vault_locked` bucket is refused."#,
    params(("bucket" = String, Path, description = "Bucket name as used by the S3 surface"), InspectParams),
    responses(
        (status = 200, description = "The file's report", body = InspectReport, example = json!({
            "format": "parquet",
            "compression": "none",
            "columns": [{ "name": "id", "data_type": "Int64", "nullable": false }],
            "row_count": 100,
            "row_groups": [{ "rows": 100, "bytes": 1024, "columns": [
                { "column": "id", "null_count": 0, "min": "1", "max": "100" }
            ] }],
            "rows": [{ "id": 1 }, { "id": 2 }]
        })),
        (status = 400, description = "The key names no supported format", body = ErrorResponse),
        (status = 403, description = "No READ on the object, or the bucket is vault locked", body = ErrorResponse),
        (status = 404, description = "No such bucket", body = ErrorResponse),
        (status = 422, description = "The file could not be read or parsed", body = ErrorResponse),
        (status = 503, description = "No query worker is available on this node", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn inspect_object(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(bucket): Path<String>,
    Query(params): Query<InspectParams>,
) -> ServerResult<Json<InspectReport>> {
    inspect_file(&state, &auth, bearer.as_ref(), &bucket, params)
        .await
        .map(Json)
}

/// Inspects one file of `bucket` for the caller; the REST route and the MCP tool share it.
pub(crate) async fn inspect_file(
    state: &ServerState,
    auth: &AuthContext,
    bearer: Option<&ValidatedBearer>,
    bucket: &str,
    params: InspectParams,
) -> ServerResult<InspectReport> {
    let (state, auth, bucket) = (state, auth, bucket.to_string());
    let (info, incarnation) = readable_bucket(state, &bucket).await?;
    let file = input_file(&bucket, &params.key, params.version_id.clone())?;
    authorize_read(state, auth, &info, &bucket, &params.key).await?;
    let scope = (&info, incarnation);
    let reach = vec![ReadReach::File(params.key.clone())];
    let grant = grant(auth, caller_token(bearer)?, scope, &bucket, reach);
    let task = QueryTask::Inspect {
        file,
        offset: params.offset,
        rows: params.rows.unwrap_or(SAMPLE_ROWS),
    };
    match run(state, grant, task).await? {
        QueryOutput::Inspected(report) => Ok(InspectReport::from(report)),
        _ => Err(ServerError::InternalError(
            "the worker answered another task".to_string().into(),
        )),
    }
}

/// The files a SQL table name binds: one key, or every object below a prefix in one format.
#[derive(Clone, Debug, Deserialize, Serialize, ToSchema, rmcp::schemars::JsonSchema)]
#[serde(untagged)]
pub enum TableSource {
    Key {
        key: String,
        /// The exact version to read; the current version when absent.
        #[serde(default)]
        version_id: Option<String>,
    },
    Prefix {
        prefix: String,
        format: SourceFormat,
    },
    /// An Iceberg table of a table bucket, as `<namespace>.<table>`.
    Table {
        table: String,
        /// The snapshot to read; the current one, or the release's, when absent.
        #[serde(default)]
        snapshot_id: Option<i64>,
        /// A release label of the table, read exactly as it was published.
        #[serde(default)]
        release: Option<String>,
    },
}

#[derive(
    Clone, Copy, Debug, Deserialize, Serialize, ToSchema, PartialEq, Eq, rmcp::schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum SourceFormat {
    Parquet,
    ArrowIpc,
    Csv,
    Tsv,
    JsonLines,
}

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    Deserialize,
    Serialize,
    ToSchema,
    PartialEq,
    Eq,
    rmcp::schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum InlineFormat {
    #[default]
    Json,
    ArrowIpc,
}

#[derive(
    Clone, Copy, Debug, Deserialize, Serialize, ToSchema, PartialEq, Eq, rmcp::schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum StoredFormat {
    Parquet,
    Csv,
    ArrowIpc,
}

/// Where a materialized result goes.
#[derive(Clone, Debug, Deserialize, Serialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct SqlOutput {
    /// An ordinary bucket on this node the caller may write to.
    pub bucket: String,
    /// A key without any version history; `_query_results/<query_id>.<ext>` by default.
    pub key: Option<String>,
    /// The stored file format: `parquet`, `csv` or `arrow_ipc`.
    pub format: StoredFormat,
    /// Seconds until the result is purged. Absent: a day under the default prefix and kept
    /// elsewhere; `null` keeps it.
    #[serde(default, deserialize_with = "present")]
    #[schema(value_type = Option<u64>)]
    pub expires_in_seconds: Option<Option<u64>>,
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct SqlRequest {
    /// One read-only `SELECT`, `WITH` or `EXPLAIN` statement.
    pub sql: String,
    /// The table names the statement may use.
    pub tables: BTreeMap<String, TableSource>,
    /// The inline encoding; ignored with `output`.
    #[serde(default)]
    pub format: InlineFormat,
    /// Encoded inline bytes at most, 4 MiB by default.
    pub inline_max_bytes: Option<u64>,
    /// Answer 413 instead of a truncated inline result.
    #[serde(default)]
    pub strict_inline: bool,
    pub output: Option<SqlOutput>,
}

/// An inline JSON answer.
#[derive(Clone, Debug, Deserialize, Serialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct SqlRows {
    pub columns: Vec<QueryColumn>,
    /// The rows as JSON objects.
    #[schema(value_type = Vec<Object>)]
    #[schemars(with = "Vec<serde_json::Map<String, serde_json::Value>>")]
    pub rows: serde_json::Value,
    pub row_count: u64,
    /// More rows existed than `inline_max_bytes` holds.
    pub truncated: bool,
}

/// A materialized answer.
#[derive(Clone, Debug, Deserialize, Serialize, ToSchema, rmcp::schemars::JsonSchema)]
pub struct SqlStored {
    pub query_id: String,
    pub bucket: String,
    pub key: String,
    pub row_count: u64,
    pub bytes: u64,
    /// When the result is purged, `null` when it is kept.
    pub expires_at_ms: Option<u64>,
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/sql",
    tag = "data/query",
    summary = "Run a SQL query over a bucket's files",
    description = r#"Runs one read-only statement with Apache DataFusion over the bucket's files.

Tables are named by key or by prefix; a query worker runs the statement.

**Authentication**: realm bearer token with READ on every input object, and WRITE on the
result key when the result is stored.

**Behavior**
- `CREATE`, `INSERT`, `COPY`, `SET` and URL tables are refused with 400; only the named tables
  exist.
- Every object a table names is listed and authorized before the worker starts; the worker reads
  each again with the caller's authority. One denied or unreadable file fails the whole query.
- Without `output` the answer is inline, at most `inline_max_bytes` encoded bytes (4 MiB by
  default). The node has the whole answer before it sends a header: a longer result is truncated
  (`truncated: true`, or `x-aruna-truncated: true` for Arrow IPC), or refused with 413 when
  `strict_inline` is set. JSON answers carry rows as objects; `arrow_ipc` answers are an Arrow IPC
  stream.
- With `output` the result is stored as one new object in an ordinary bucket on this node, charged
  to that bucket's group. The key must never have had a version. A result that expires is purged by
  exact version once due; a later object at the same key is not touched.
- A `vault_locked` bucket is refused."#,
    params(("bucket" = String, Path, description = "Bucket whose files the tables name")),
    request_body(content = SqlRequest, example = json!({
        "sql": "SELECT species, count(*) AS n FROM samples GROUP BY species ORDER BY n DESC",
        "tables": { "samples": { "prefix": "runs/2026/", "format": "csv" } }
    })),
    responses(
        (status = 200, description = "Inline rows, an Arrow IPC stream, or the stored result", body = SqlRows, example = json!({
            "columns": [
                { "name": "species", "data_type": "Utf8", "nullable": true },
                { "name": "n", "data_type": "Int64", "nullable": false }
            ],
            "rows": [{ "species": "E. coli", "n": 42 }],
            "row_count": 1,
            "truncated": false
        })),
        (status = 400, description = "The statement is not read-only, names an unknown table, or a source has no files", body = ErrorResponse),
        (status = 403, description = "An input or the result key is not allowed, or a bucket is vault locked", body = ErrorResponse),
        (status = 404, description = "No such bucket", body = ErrorResponse),
        (status = 412, description = "The result key has history, or the result expired before it was written", body = ErrorResponse),
        (status = 413, description = "The inline result is larger than `inline_max_bytes` and `strict_inline` is set", body = ErrorResponse),
        (status = 422, description = "The query failed, for example on an unreadable input", body = ErrorResponse),
        (status = 503, description = "Every query worker slot is busy, or none is available", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn run_sql(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(bucket): Path<String>,
    Json(request): Json<SqlRequest>,
) -> ServerResult<Response> {
    Ok(
        match answer_sql(&state, &auth, bearer.as_ref(), &bucket, request).await? {
            SqlAnswer::Rows(rows) => Json(rows).into_response(),
            SqlAnswer::Stored(stored) => Json(stored).into_response(),
            SqlAnswer::Stream { data, truncated } => (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "application/vnd.apache.arrow.stream"),
                    (
                        header::HeaderName::from_static("x-aruna-truncated"),
                        if truncated { "true" } else { "false" },
                    ),
                ],
                data,
            )
                .into_response(),
        },
    )
}

/// The answer of one SQL request, decided in full before any byte is sent.
pub(crate) enum SqlAnswer {
    Rows(SqlRows),
    Stream { data: Vec<u8>, truncated: bool },
    Stored(SqlStored),
}

/// Admits, runs and answers one SQL request; the REST route and the MCP tool share it.
pub(crate) async fn answer_sql(
    state: &ServerState,
    auth: &AuthContext,
    bearer: Option<&ValidatedBearer>,
    bucket: &str,
    request: SqlRequest,
) -> ServerResult<SqlAnswer> {
    let admitted = admit_tables(state, auth, bucket, &request.tables).await?;
    answer_admitted((state, auth, bearer), bucket, admitted, request).await
}

/// Runs `request` over tables admitted already; its own table map is not read again.
pub(crate) async fn answer_admitted(
    (state, auth, bearer): (&ServerState, &AuthContext, Option<&ValidatedBearer>),
    bucket: &str,
    admitted: AdmittedTables,
    request: SqlRequest,
) -> ServerResult<SqlAnswer> {
    let bucket = bucket.to_string();
    let AdmittedTables {
        info,
        incarnation,
        tables,
        keys,
    } = admitted;
    let mut grant = grant(
        auth,
        caller_token(bearer)?,
        (&info, incarnation),
        &bucket,
        keys,
    );
    let inline_max_bytes = request.inline_max_bytes.unwrap_or(INLINE_MAX_BYTES);
    let query_id = Ulid::generate();
    let (target, expires_at_ms) = match &request.output {
        Some(output) => {
            let (scope, target, expires_at_ms) =
                result_scope(state, auth, output, query_id).await?;
            grant.write = Some(scope);
            (Some(target), expires_at_ms)
        }
        None => (None, None),
    };
    let format = match (&target, request.format) {
        (Some(target), _) => target.format,
        (None, InlineFormat::Json) => ResultFormat::Json,
        (None, InlineFormat::ArrowIpc) => ResultFormat::ArrowIpc,
    };
    let task = QueryTask::Sql {
        sql: request.sql,
        tables,
        inline_max_bytes,
        format,
        target,
    };
    match run(state, grant, task).await? {
        QueryOutput::Rows {
            truncated: true, ..
        } if request.strict_inline => Err(ServerError::PayloadTooLarge(format!(
            "the result is larger than {inline_max_bytes} encoded bytes"
        ))),
        QueryOutput::Rows {
            format: ResultFormat::ArrowIpc,
            data,
            truncated,
            ..
        } => Ok(SqlAnswer::Stream { data, truncated }),
        QueryOutput::Rows {
            columns,
            data,
            row_count,
            truncated,
            ..
        } => {
            let rows = serde_json::from_slice(&data)
                .map_err(|error| ServerError::InternalError(error.into()))?;
            Ok(SqlAnswer::Rows(SqlRows {
                columns: columns.into_iter().map(QueryColumn::from).collect(),
                rows,
                row_count,
                truncated,
            }))
        }
        QueryOutput::Stored {
            bucket,
            key,
            row_count,
            bytes,
        } => Ok(SqlAnswer::Stored(SqlStored {
            query_id: query_id.to_string(),
            bucket,
            key,
            row_count,
            bytes,
            expires_at_ms,
        })),
        QueryOutput::Inspected(_)
        | QueryOutput::Metadata { .. }
        | QueryOutput::Files { .. }
        | QueryOutput::Committed { .. }
        | QueryOutput::Planned { .. } => Err(ServerError::InternalError(
            "the worker answered another task".to_string().into(),
        )),
    }
}

/// The tables of one bucket a statement may read, each file authorized for the caller, and the
/// files and table roots a worker grant must cover.
pub(crate) struct AdmittedTables {
    pub info: BucketInfo,
    pub incarnation: u128,
    pub tables: Vec<InputTable>,
    pub keys: Vec<ReadReach>,
}

pub(crate) async fn admit_tables(
    state: &ServerState,
    auth: &AuthContext,
    bucket: &str,
    sources: &BTreeMap<String, TableSource>,
) -> ServerResult<AdmittedTables> {
    let (info, incarnation) = readable_bucket(state, bucket).await?;
    let mut tables = Vec::with_capacity(sources.len());
    let mut keys = Vec::new();
    for (alias, source) in sources {
        if let TableSource::Table {
            table,
            snapshot_id,
            release,
        } = source
        {
            let source = (table.as_str(), *snapshot_id, release.as_deref());
            let (input, root) = sql_input(state, auth, bucket, source).await?;
            keys.push(ReadReach::Folder(root));
            tables.push(InputTable {
                alias: alias.clone(),
                files: Vec::new(),
                iceberg: Some(input),
            });
            continue;
        }
        let files = resolve(state, &info, bucket, source).await?;
        for file in &files {
            authorize_read(state, auth, &info, bucket, &file.key).await?;
            keys.push(ReadReach::File(file.key.clone()));
        }
        tables.push(InputTable {
            alias: alias.clone(),
            files,
            iceberg: None,
        });
    }
    Ok(AdmittedTables {
        info,
        incarnation,
        tables,
        keys,
    })
}

/// Plans a query job in a maintenance slot, reading `keys` of each bucket as the caller.
pub(crate) async fn run_planning(
    state: &ServerState,
    (auth, bearer): (&AuthContext, Option<&ValidatedBearer>),
    reads: Vec<(&BucketInfo, u128, &str, Vec<ReadReach>)>,
    task: QueryTask,
) -> ServerResult<QueryOutput> {
    let token = caller_token(bearer)?;
    let mut scopes = Vec::new();
    let mut planning: Option<QueryGrant> = None;
    for (info, incarnation, bucket, keys) in reads {
        let owner = GrantOwner::Caller(token.clone());
        let grant = reading_grant(auth, owner, (info, incarnation), bucket, keys);
        scopes.extend(grant.reads.iter().cloned());
        planning.get_or_insert(grant);
    }
    let mut grant = planning.ok_or_else(|| ServerError::BadRequestReason("no input".into()))?;
    grant.reads = scopes;
    run_class(state, WorkClass::Maintenance, grant, task).await
}

/// Distinguishes an absent field from an explicit `null`.
fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Option<u64>>, D::Error> {
    Ok(Some(Option::deserialize(deserializer)?))
}

/// A bucket this node holds that is not vault locked.
/// Answers the bucket with its incarnation, which every grant pins.
pub(crate) async fn readable_bucket(
    state: &ServerState,
    bucket: &str,
) -> ServerResult<(BucketInfo, u128)> {
    let info = bucket_info(state, bucket).await?;
    let context = state.get_ctx();
    let incarnation = drive(ReadIncarnationOperation::new(bucket), context.as_ref());
    let incarnation = incarnation
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
    let mode = drive(ReadModeOperation::new(bucket), state.get_ctx().as_ref()).await;
    match mode.map_err(|error| ServerError::InternalError(error.into()))? {
        EncryptionMode::VaultLocked => Err(ServerError::Refused(
            StatusCode::FORBIDDEN,
            "bucket_locked",
            "server-side SQL and inspection do not read vault locked buckets".to_string(),
        )),
        _ => Ok((info, incarnation)),
    }
}

fn input_file(bucket: &str, key: &str, version_id: Option<String>) -> ServerResult<InputFile> {
    crate::s3::util::validate_object_key(key)
        .map_err(|_| ServerError::BadRequestReason("the key is not a valid object key".into()))?;
    let (format, compression) = FileFormat::of_key(key).ok_or_else(|| {
        ServerError::BadRequestReason(format!(
            "`{key}` names no supported format: .parquet, .arrow, .csv, .tsv or .jsonl, \
             text optionally .gz or .zst"
        ))
    })?;
    Ok(InputFile {
        bucket: bucket.to_string(),
        key: key.to_string(),
        version_id,
        format,
        compression,
    })
}

pub(crate) async fn authorize_read(
    state: &ServerState,
    auth: &AuthContext,
    info: &BucketInfo,
    bucket: &str,
    key: &str,
) -> ServerResult<()> {
    let path = object_permission_path(
        state.get_realm_id(),
        info.group_id,
        state.get_node_id(),
        bucket,
        key,
    );
    ensure_permission(state, auth, path, Permission::READ).await
}

/// The files of one table: a key as it is, or every object below a prefix, all listed before
/// any is read; a prefix's objects take the named format and their own compression.
pub(crate) async fn resolve(
    state: &ServerState,
    info: &BucketInfo,
    bucket: &str,
    source: &TableSource,
) -> ServerResult<Vec<InputFile>> {
    let (prefix, format) = match source {
        TableSource::Key { key, version_id } => {
            return Ok(vec![input_file(bucket, key, version_id.clone())?]);
        }
        TableSource::Prefix { prefix, format } => (prefix, *format),
        TableSource::Table { .. } => {
            return Err(ServerError::BadRequestReason(
                "an Iceberg table is read through its catalog".into(),
            ));
        }
    };
    let format = match format {
        SourceFormat::Parquet => FileFormat::Parquet,
        SourceFormat::ArrowIpc => FileFormat::ArrowIpc,
        SourceFormat::Csv => FileFormat::Csv,
        SourceFormat::Tsv => FileFormat::Tsv,
        SourceFormat::JsonLines => FileFormat::JsonLines,
    };
    let mut files = Vec::new();
    let mut continuation = None;
    loop {
        let listing = drive(
            ListBucketOperation::new(ListBucketInput {
                bucket: bucket.to_string(),
                group_id: info.group_id,
                continuation_token: continuation.take(),
                max_keys: None,
                prefix: Some(prefix.clone()),
                delimiter: None,
                start_after: None,
            }),
            state.get_ctx().as_ref(),
        )
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
        for object in listing.objects {
            let key = object.head.key.clone();
            let compression = match FileFormat::of_key(&key) {
                Some((found, compression)) if found == format => compression,
                _ => FileCompression::None,
            };
            files.push(InputFile {
                bucket: bucket.to_string(),
                key,
                version_id: None,
                format,
                compression,
            });
        }
        match listing.continuation_token {
            Some(token) => continuation = Some(token),
            None => break,
        }
    }
    if files.is_empty() {
        return Err(ServerError::BadRequestReason(format!(
            "no object is below `{prefix}`"
        )));
    }
    let first = files[0].compression;
    if files.iter().any(|file| file.compression != first) {
        return Err(ServerError::BadRequestReason(format!(
            "the objects below `{prefix}` mix compressions; name one kind per table"
        )));
    }
    Ok(files)
}

fn unix_ms() -> u64 {
    (std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH))
        .map_or(0, |since| since.as_millis() as u64)
}

/// The token the caller's request validated; a worker request rechecks it each time.
pub(crate) fn caller_token(bearer: Option<&ValidatedBearer>) -> ServerResult<TokenGrant> {
    let bearer = bearer.ok_or(ServerError::Unauthorized)?;
    token_grant(bearer.as_str()).map_err(|_| ServerError::Unauthorized)
}

/// The end of a grant `lasting` from now: never past a caller's own token.
fn grant_end(owner: &GrantOwner, lasting: Duration) -> u64 {
    let deadline = unix_ms() + lasting.as_millis() as u64 * 2;
    match owner {
        GrantOwner::Caller(token) => deadline.min(token.expires_at_secs.saturating_mul(1000)),
        GrantOwner::Node => deadline,
    }
}

/// The caller's authority narrowed to `reach` of `bucket`, ending with its token.
fn grant(
    auth: &AuthContext,
    token: TokenGrant,
    scope: (&BucketInfo, u128),
    bucket: &str,
    reach: Vec<ReadReach>,
) -> QueryGrant {
    let owner = GrantOwner::Caller(token);
    let mut grant = reading_grant(auth, owner, scope, bucket, reach);
    grant.expires_at_ms = grant_end(&grant.owner, INTERACTIVE_DEADLINE);
    grant
}

/// A grant for a table read or job plan, lasting as long as a maintenance slot may run.
pub(crate) fn reading_grant(
    auth: &AuthContext,
    owner: GrantOwner,
    (info, incarnation): (&BucketInfo, u128),
    bucket: &str,
    reach: Vec<ReadReach>,
) -> QueryGrant {
    let reads = reach.into_iter().map(|reach| ReadScope {
        group_id: info.group_id,
        bucket: bucket.to_string(),
        incarnation,
        reach,
    });
    QueryGrant {
        auth: auth.clone(),
        reads: reads.collect(),
        write: None,
        expires_at_ms: grant_end(&owner, READING_DEADLINE),
        owner,
    }
}

/// A result's empty-head and expiry fences hold only on this node, so a distributed bucket,
/// whose keys other members may coordinate, takes no result.
fn undistributed(info: &BucketInfo) -> ServerResult<()> {
    match info.distribution {
        None => Ok(()),
        Some(_) => Err(ServerError::Refused(
            StatusCode::CONFLICT,
            "distributed_bucket",
            "query results are stored in buckets that are not distributed".to_string(),
        )),
    }
}

/// Checks the result target and opens its expiry intent before any worker runs.
async fn result_scope(
    state: &ServerState,
    auth: &AuthContext,
    output: &SqlOutput,
    query_id: Ulid,
) -> ServerResult<(ResultScope, ResultTarget, Option<u64>)> {
    let (info, incarnation) = readable_bucket(state, &output.bucket).await?;
    undistributed(&info)?;
    // An offered directory or a synced folder is read-only to every writer.
    drive(
        BucketGuardOperation::new(output.bucket.as_str()),
        state.get_ctx().as_ref(),
    )
    .await
    .map_err(|_| ServerError::Forbidden)?;
    let extension = match output.format {
        StoredFormat::Parquet => "parquet",
        StoredFormat::Csv => "csv",
        StoredFormat::ArrowIpc => "arrow",
    };
    let default_key = output.key.is_none();
    let key =
        (output.key.clone()).unwrap_or_else(|| format!("{RESULT_PREFIX}{query_id}.{extension}"));
    crate::s3::util::validate_object_key(&key).map_err(|_| {
        ServerError::BadRequestReason("the result key is not a valid object key".into())
    })?;
    let path = object_permission_path(
        state.get_realm_id(),
        info.group_id,
        state.get_node_id(),
        &output.bucket,
        &key,
    );
    ensure_permission(state, auth, path, Permission::WRITE).await?;
    let ttl = match output.expires_in_seconds {
        Some(seconds) => seconds.map(Duration::from_secs),
        None => default_key.then_some(DEFAULT_RESULT_TTL),
    };
    let floor = INTERACTIVE_DEADLINE + Duration::from_secs(60);
    if ttl.is_some_and(|ttl| ttl < floor) {
        return Err(ServerError::BadRequestReason(format!(
            "a result must live at least {} seconds",
            floor.as_secs()
        )));
    }
    let format = match output.format {
        StoredFormat::Parquet => ResultFormat::Parquet,
        StoredFormat::Csv => ResultFormat::Csv,
        StoredFormat::ArrowIpc => ResultFormat::ArrowIpc,
    };
    let mut scope = ResultScope {
        group_id: info.group_id,
        bucket: output.bucket.clone(),
        incarnation,
        key: key.clone(),
        query_id,
        intent: None,
    };
    let mut expires_at_ms = None;
    if let Some(ttl) = ttl {
        let due = unix_ms() + ttl.as_millis() as u64;
        let intent = ResultIntent {
            state: aruna_core::query::IntentState::Open,
            group_id: info.group_id,
            bucket: output.bucket.clone(),
            key: key.clone(),
            query_id,
        };
        let open = OpenIntentOperation::new(due, intent.clone());
        let intent_key = open.key().to_vec();
        drive(open, state.get_ctx().as_ref())
            .await
            .map_err(|error| ServerError::InternalError(error.into()))?;
        scope.intent = Some(
            intent
                .fence(intent_key)
                .map_err(|error| ServerError::InternalError(error.into()))?,
        );
        expires_at_ms = Some(due);
    }
    let target = ResultTarget {
        bucket: output.bucket.clone(),
        key,
        format,
    };
    Ok((scope, target, expires_at_ms))
}

async fn run(state: &ServerState, grant: QueryGrant, task: QueryTask) -> ServerResult<QueryOutput> {
    run_class(state, WorkClass::Interactive, grant, task).await
}

async fn run_class(
    state: &ServerState,
    class: WorkClass,
    grant: QueryGrant,
    task: QueryTask,
) -> ServerResult<QueryOutput> {
    let context = state.get_ctx();
    let runner = context.query_handle.as_ref().ok_or_else(|| {
        ServerError::ServiceUnavailableReason("this node runs no query workers".into())
    })?;
    runner.run(class, grant, task).await.map_err(query_error)
}

/// Runs a catalog task in a slot SQL never takes; the grant admits no read or write.
pub(crate) async fn run_catalog(
    state: &ServerState,
    (auth, token): (&AuthContext, &TokenGrant),
    task: QueryTask,
) -> ServerResult<QueryOutput> {
    let owner = GrantOwner::Caller(token.clone());
    let grant = QueryGrant {
        auth: auth.clone(),
        reads: Vec::new(),
        write: None,
        expires_at_ms: grant_end(&owner, INTERACTIVE_DEADLINE),
        owner,
    };
    run_class(state, WorkClass::Catalog, grant, task).await
}

/// Runs a task that reads the files below `root` of `bucket` in a maintenance slot, as the
/// caller whose token `token` is.
pub(crate) async fn run_reading(
    (state, auth, token): (&ServerState, &AuthContext, &TokenGrant),
    scope: (&BucketInfo, u128),
    (bucket, root): (&str, &str),
    task: QueryTask,
) -> ServerResult<QueryOutput> {
    let owner = GrantOwner::Caller(token.clone());
    run_owned((state, auth, owner), scope, (bucket, root), task).await
}

/// Runs a table read as `owner`: a caller, or the node for its own collection.
pub(crate) async fn run_owned(
    (state, auth, owner): (&ServerState, &AuthContext, GrantOwner),
    scope: (&BucketInfo, u128),
    (bucket, root): (&str, &str),
    task: QueryTask,
) -> ServerResult<QueryOutput> {
    let reach = vec![ReadReach::Folder(root.to_string())];
    let grant = reading_grant(auth, owner, scope, bucket, reach);
    run_class(state, WorkClass::Maintenance, grant, task).await
}

pub(crate) fn query_error(error: QueryError) -> ServerError {
    match error {
        QueryError::Refused(reason) => ServerError::BadRequestReason(reason),
        QueryError::Taken(reason) => ServerError::PreconditionFailed(reason),
        QueryError::Conflict(reason) => ServerError::Conflict(reason),
        QueryError::Failed(reason) => {
            ServerError::Refused(StatusCode::UNPROCESSABLE_ENTITY, "query_failed", reason)
        }
        QueryError::Deadline => ServerError::Refused(
            StatusCode::GATEWAY_TIMEOUT,
            "query_deadline",
            "the query ran past its deadline; run large queries as compute jobs".to_string(),
        ),
        QueryError::Busy => {
            ServerError::ServiceUnavailableReason("every query worker slot is busy".into())
        }
        QueryError::Unavailable(reason) => ServerError::ServiceUnavailableReason(reason),
    }
}

#[cfg(test)]
#[path = "query_tests.rs"]
mod tests;
