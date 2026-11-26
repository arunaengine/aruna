//! Inspects tabular files and runs read-only SQL over a bucket's files in query workers. Every
//! input object is resolved and authorized before a worker starts, and read again by it under
//! the caller's own authority, so one denied or unreadable file fails the whole query.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use aruna_core::query::{
    ColumnInfo, FileCompression, FileFormat, FileReport, InputFile, QueryError, QueryGrant,
    QueryOutput, QueryTask, ReadScope, RowGroupInfo, WorkClass,
};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{BucketInfo, object_permission_path};
use aruna_core::structs::storage::encryption::EncryptionMode;
use aruna_ops_data::s3::bucket::encryption::ReadModeOperation;
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use rmcp::schemars;
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::{RealmAuth, ValidatedBearer, ensure_permission};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::server::state::ServerState;

/// The deadline of interactive work; a result must outlive it so no upload races its expiry.
const INTERACTIVE_DEADLINE: Duration = Duration::from_secs(30);
const SAMPLE_ROWS: u64 = 50;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(inspect_object))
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
    let info = readable_bucket(state, &bucket).await?;
    let file = input_file(&bucket, &params.key)?;
    authorize_read(state, auth, &info, &bucket, &params.key).await?;
    let grant = grant(auth, bearer, &info, &bucket, vec![params.key.clone()]);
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

/// A bucket this node holds that is not vault locked.
async fn readable_bucket(state: &ServerState, bucket: &str) -> ServerResult<BucketInfo> {
    let info = bucket_info(state, bucket).await?;
    let mode = drive(ReadModeOperation::new(bucket), state.get_ctx().as_ref()).await;
    match mode.map_err(|error| ServerError::InternalError(error.into()))? {
        EncryptionMode::VaultLocked => Err(ServerError::Refused(
            StatusCode::FORBIDDEN,
            "bucket_locked",
            "server-side SQL and inspection do not read vault locked buckets".to_string(),
        )),
        _ => Ok(info),
    }
}

fn input_file(bucket: &str, key: &str) -> ServerResult<InputFile> {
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
        format,
        compression,
    })
}

async fn authorize_read(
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

fn unix_ms() -> u64 {
    (std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH))
        .map_or(0, |since| since.as_millis() as u64)
}

/// The caller's authority narrowed to `keys` of `bucket`, ending with the bearer token.
fn grant(
    auth: &AuthContext,
    bearer: Option<&ValidatedBearer>,
    info: &BucketInfo,
    bucket: &str,
    keys: Vec<String>,
) -> QueryGrant {
    let now = unix_ms();
    let deadline = now + INTERACTIVE_DEADLINE.as_millis() as u64 * 2;
    let bearer_end = bearer.map_or(u64::MAX, |bearer| {
        bearer.expires_at_secs().saturating_mul(1000)
    });
    QueryGrant {
        auth: auth.clone(),
        reads: (keys.into_iter())
            .map(|key| ReadScope {
                group_id: info.group_id,
                bucket: bucket.to_string(),
                prefix: Some(key),
            })
            .collect(),
        write: None,
        expires_at_ms: deadline.min(bearer_end),
        issued_at_ms: now,
    }
}

async fn run(state: &ServerState, grant: QueryGrant, task: QueryTask) -> ServerResult<QueryOutput> {
    let runner = state.query_runner().ok_or_else(|| {
        ServerError::ServiceUnavailableReason("this node runs no query workers".into())
    })?;
    runner
        .run(WorkClass::Interactive, grant, task)
        .await
        .map_err(query_error)
}

fn query_error(error: QueryError) -> ServerError {
    match error {
        QueryError::Refused(reason) => ServerError::BadRequestReason(reason),
        QueryError::Taken(reason) => ServerError::PreconditionFailed(reason),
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
