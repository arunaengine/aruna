//! Previews uploaded tabular files, imports them into the tables of a table bucket and exports a
//! table snapshot as one file; query workers parse and encode every file, never the node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use aruna_core::query::{
    ColumnOverride, FileCompression, FileFormat, InferredColumn, InputTable, QueryOutput,
    QueryTask, ReadReach, WorkClass,
};
use axum::extract::multipart::{Field, MultipartError};
use axum::extract::{DefaultBodyLimit, Multipart, Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::query::{
    AdmittedTables, InlineFormat, SourceFormat, SqlAnswer, SqlRequest, answer_admitted,
    caller_token, content_type, file_format, format_names, readable_bucket, run_unread,
};
use crate::auth::{RealmAuth, ValidatedBearer};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::routes::iceberg::import::{ImportMode, ImportPlan, Upload, import, import_allowed};
use crate::routes::iceberg::sql_input;
use crate::server::state::ServerState;

/// Bytes of one uploaded file; larger files go to a bucket and in through an ingest job.
pub const IMPORT_MAX_BYTES: usize = 32 << 20;
/// Bytes of one exported file.
const EXPORT_MAX_BYTES: u64 = 32 << 20;
/// Bytes of one form field other than the file.
const FIELD_MAX_BYTES: usize = 1 << 20;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    let uploads = OpenApiRouter::new()
        .routes(routes!(preview_import))
        .routes(routes!(import_table))
        // The multipart framing around the file needs room beyond the file itself.
        .layer(DefaultBodyLimit::max(IMPORT_MAX_BYTES + (2 << 20)));
    OpenApiRouter::new()
        .merge(uploads)
        .routes(routes!(export_table))
}

/// One column of an uploaded file or an imported table.
#[derive(Clone, Debug, Serialize, ToSchema, PartialEq, Eq)]
pub struct TableColumn {
    pub name: String,
    /// The Iceberg type, such as `long` or `timestamp`; `unsupported` for a nested column.
    pub iceberg_type: String,
    /// The Arrow type read from the file, such as `Int64`.
    pub arrow_type: String,
    pub nullable: bool,
}

impl From<InferredColumn> for TableColumn {
    fn from(column: InferredColumn) -> Self {
        Self {
            name: column.name,
            iceberg_type: column.iceberg_type,
            arrow_type: column.arrow_type,
            nullable: column.nullable,
        }
    }
}

/// The multipart form of a preview.
#[derive(ToSchema)]
#[allow(dead_code)]
pub struct PreviewForm {
    /// The file, at most 32 MiB.
    #[schema(value_type = String, format = Binary)]
    pub file: Vec<u8>,
    /// The file name whose extension names the format, such as `runs.csv.gz`; the file
    /// part's own name when absent.
    pub filename: Option<String>,
    /// The format, overriding the extension.
    pub format: Option<SourceFormat>,
    /// The XLSX sheet to read; the first sheet with cells when absent.
    pub sheet: Option<String>,
    /// Whether the first row names the columns; `true` by default.
    pub has_header: Option<bool>,
    /// Sample rows to return, 20 by default and 100 at most.
    pub sample_rows: Option<u64>,
}

/// What an uploaded file holds and the table columns it would create.
#[derive(Debug, Serialize, ToSchema)]
pub struct ImportPreview {
    /// `parquet`, `arrow_ipc`, `csv`, `tsv`, `json_lines` or `xlsx`.
    pub format: String,
    /// `none`, `gzip` or `zstd`.
    pub compression: String,
    /// The sheets of an XLSX workbook, empty for other formats.
    pub sheets: Vec<String>,
    pub selected_sheet: Option<String>,
    pub columns: Vec<TableColumn>,
    pub row_count: u64,
    /// The first rows as JSON objects. A decimal is text when it has more than 15 digits, not
    /// counting zeros at the end of its fraction.
    #[schema(value_type = Vec<Object>)]
    pub sample_rows: Vec<serde_json::Value>,
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/tables/import/preview",
    tag = "data/tables",
    summary = "Preview a tabular file for import",
    description = r#"Reads an uploaded tabular file in a query worker and answers its columns and first rows.

**Authentication**: realm bearer token with WRITE on the bucket's tables.

**Behavior**
- The form carries the `file` and optionally `filename`, `format`, `sheet`, `has_header` and
  `sample_rows`.
- Supported are CSV, TSV, JSON Lines, Arrow IPC, Parquet and XLSX files, text also gzip or zstd
  compressed. The format follows `format`, else the file name's extension.
- Each column names the Iceberg type a new table would give it. A workbook lists its sheets.
- Nothing is stored.

**Limits**
- The file holds at most 32 MiB; larger files are uploaded to a bucket and ingested by a job."#,
    params(("bucket" = String, Path, description = "Table bucket name")),
    request_body(content = PreviewForm, content_type = "multipart/form-data"),
    responses(
        (status = 200, description = "The file's columns and first rows", body = ImportPreview, example = json!({
            "format": "xlsx",
            "compression": "none",
            "sheets": ["Notes", "Readings"],
            "selected_sheet": "Readings",
            "columns": [
                { "name": "sensor", "iceberg_type": "long", "arrow_type": "Int64", "nullable": false },
                { "name": "value", "iceberg_type": "double", "arrow_type": "Float64", "nullable": true }
            ],
            "row_count": 2,
            "sample_rows": [{ "sensor": 1, "value": 0.5 }, { "sensor": 2, "value": 1.5 }]
        })),
        (status = 400, description = "The form, the format or the file is not valid, or the bucket is no table bucket", body = ErrorResponse),
        (status = 403, description = "No WRITE on the tables, or the bucket is vault locked", body = ErrorResponse),
        (status = 404, description = "No such bucket", body = ErrorResponse),
        (status = 413, description = "The file is larger than 32 MiB", body = ErrorResponse),
        (status = 422, description = "The file could not be read (`query_failed`)", body = ErrorResponse),
        (status = 503, description = "Every query worker slot is busy, or none is available", body = ErrorResponse),
        (status = 504, description = "The preview exceeded the query time limit (`query_deadline`)", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn preview_import(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(bucket): Path<String>,
    multipart: Multipart,
) -> ServerResult<Json<ImportPreview>> {
    let token = caller_token(bearer.as_ref())?;
    import_allowed(&state, &auth, &bucket, None).await?;
    let mut form = read_form(multipart).await?;
    let format = form.take_field("format")?;
    let (format, compression) = upload_format(format, form.filename()?.as_deref())?;
    let sample_rows = form.take_field::<u64>("sample_rows")?.unwrap_or(20);
    let task = QueryTask::PreviewTabular {
        sheet: form.take_text("sheet"),
        has_header: form.take_field("has_header")?.unwrap_or(true),
        data: form.file()?,
        format,
        compression,
        sample_rows,
    };
    form.finish()?;
    let previewed = run_unread(&state, (&auth, &token), WorkClass::Interactive, task).await?;
    let QueryOutput::TabularPreview {
        format,
        compression,
        sheets,
        selected_sheet,
        columns,
        row_count,
        rows,
    } = previewed
    else {
        return Err(ServerError::InternalError(
            "the worker answered another task".to_string().into(),
        ));
    };
    let (format, compression) = format_names(format, compression);
    Ok(Json(ImportPreview {
        format: format.to_string(),
        compression: compression.to_string(),
        sheets,
        selected_sheet,
        columns: columns.into_iter().map(TableColumn::from).collect(),
        row_count,
        sample_rows: rows,
    }))
}

/// Whether an import creates its table, appends to it, or either.
#[derive(Clone, Copy, Debug, Default, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ImportTarget {
    /// Creates the table; 409 when it exists.
    #[default]
    Create,
    /// Appends to the table; 404 when it is missing.
    Append,
    /// Creates the table when it is missing, else appends.
    CreateOrAppend,
}

/// A caller's choice for one column of a new table.
#[derive(Clone, Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ImportColumn {
    pub name: String,
    /// An Iceberg primitive type, such as `int`, `decimal(10,2)` or `timestamptz`.
    pub iceberg_type: Option<String>,
    /// `false` makes the column required.
    pub nullable: Option<bool>,
}

/// The `options` field of an import form, as JSON.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ImportOptions {
    #[serde(default)]
    pub mode: ImportTarget,
    /// Creates a missing namespace; otherwise a missing one answers 404.
    #[serde(default)]
    pub create_namespace: bool,
    /// The file name whose extension names the format; the file part's own name when absent.
    pub filename: Option<String>,
    /// The format, overriding the extension.
    pub format: Option<SourceFormat>,
    /// The XLSX sheet to read; the first sheet with cells when absent.
    pub sheet: Option<String>,
    /// Whether the first row names the columns; `true` by default.
    pub has_header: Option<bool>,
    /// Types and required columns of a new table; ignored on an append.
    #[serde(default)]
    pub columns: Vec<ImportColumn>,
    /// Columns the rows are sorted by.
    #[serde(default)]
    pub sort_by: Vec<String>,
    /// Columns that get Bloom filters for exact-key lookups.
    #[serde(default)]
    pub lookup: Vec<String>,
}

/// The multipart form of an import.
#[derive(ToSchema)]
#[allow(dead_code)]
pub struct ImportForm {
    /// The file, at most 32 MiB.
    #[schema(value_type = String, format = Binary)]
    pub file: Vec<u8>,
    /// The import options as JSON text.
    pub options: Option<ImportOptions>,
}

/// What an import changed.
#[derive(Debug, Serialize, ToSchema)]
pub struct TableImportResponse {
    pub namespace: String,
    pub table: String,
    pub created_namespace: bool,
    pub created_table: bool,
    /// The appended snapshot; `null` when a new table got no data row.
    pub snapshot_id: Option<i64>,
    pub row_count: u64,
    /// Bytes of the written Parquet data file.
    pub bytes: u64,
    pub columns: Vec<TableColumn>,
    pub metadata_location: String,
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/tables/{namespace}/{table}/import",
    tag = "data/tables",
    summary = "Import a tabular file into a table",
    description = r#"Converts an uploaded tabular file to Parquet in a query worker and appends it to a table in one snapshot.

**Authentication**: realm bearer token with WRITE on the table, and on the namespace when it is
created.

**Behavior**
- The form carries the `file` and an optional `options` field with JSON import options.
- `mode` is `create` (default), `append` or `create_or_append`. A new table takes the file's
  columns in order, with the inferred or chosen Iceberg types; columns are optional unless chosen
  `nullable: false`.
- An append matches columns by name and casts them to the table's types. A missing optional
  column is null; an unknown column, a missing required one or a failed cast answers 400.
- Rows are sorted by `sort_by` and written with Bloom filters on `lookup`.
- The data file is stored create-only in the table; the pointer moves by compare-and-swap and a
  commit that lost to another writer is built again, up to five times.
- A file with only a header creates an empty table; an append needs at least one row.
- When the rows cannot be appended to a new table, the table is dropped again.

**Limits**
- The file holds at most 32 MiB; larger files are uploaded to a bucket and ingested by a job."#,
    params(
        ("bucket" = String, Path, description = "Table bucket name"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name")
    ),
    request_body(content = ImportForm, content_type = "multipart/form-data"),
    responses(
        (status = 200, description = "The rows were appended to the existing table", body = TableImportResponse, example = json!({
            "namespace": "lab",
            "table": "readings",
            "created_namespace": false,
            "created_table": false,
            "snapshot_id": 3051729675574597004i64,
            "row_count": 2,
            "bytes": 1024,
            "columns": [{ "name": "sensor", "iceberg_type": "long", "arrow_type": "Int64", "nullable": true }],
            "metadata_location": "s3://sensors/_tables/lab/readings/0198a5b2-7c1e-7000-8000-000000000001/metadata/00001-5f0c.metadata.json"
        })),
        (status = 201, description = "The table was created with the rows", body = TableImportResponse, example = json!({
            "namespace": "lab",
            "table": "readings",
            "created_namespace": true,
            "created_table": true,
            "snapshot_id": 3051729675574597004i64,
            "row_count": 2,
            "bytes": 1024,
            "columns": [{ "name": "sensor", "iceberg_type": "long", "arrow_type": "Int64", "nullable": true }],
            "metadata_location": "s3://sensors/_tables/lab/readings/0198a5b2-7c1e-7000-8000-000000000001/metadata/00001-5f0c.metadata.json"
        })),
        (status = 400, description = "The form, the file or a column does not fit, or the bucket is no table bucket", body = ErrorResponse),
        (status = 403, description = "A permission is missing or the bucket is vault locked", body = ErrorResponse),
        (status = 404, description = "No such bucket, namespace or table", body = ErrorResponse),
        (status = 409, description = "The table exists, or it kept changing during the commit", body = ErrorResponse),
        (status = 413, description = "The file is larger than 32 MiB", body = ErrorResponse),
        (status = 503, description = "Every query worker slot is busy, or none is available", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn import_table(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path((bucket, namespace, table)): Path<(String, String, String)>,
    multipart: Multipart,
) -> ServerResult<(StatusCode, Json<TableImportResponse>)> {
    let token = caller_token(bearer.as_ref())?;
    let names = (namespace.as_str(), table.as_str());
    import_allowed(&state, &auth, &bucket, Some(names)).await?;
    let mut form = read_form(multipart).await?;
    let options: ImportOptions = match form.take_text("options") {
        Some(text) => serde_json::from_str(&text).map_err(|error| {
            ServerError::BadRequestReason(format!("the options are not valid: {error}"))
        })?,
        None => ImportOptions::default(),
    };
    let filename = options.filename.clone().or(form.filename()?);
    let (format, compression) = upload_format(options.format, filename.as_deref())?;
    let upload = Upload {
        data: form.file()?,
        format,
        compression,
        sheet: options.sheet,
        has_header: options.has_header.unwrap_or(true),
    };
    form.finish()?;
    let columns = (options.columns.into_iter())
        .map(|column| ColumnOverride {
            name: column.name,
            iceberg_type: column.iceberg_type,
            nullable: column.nullable,
        })
        .collect();
    let plan = ImportPlan {
        mode: match options.mode {
            ImportTarget::Create => ImportMode::Create,
            ImportTarget::Append => ImportMode::Append,
            ImportTarget::CreateOrAppend => ImportMode::Either,
        },
        create_namespace: options.create_namespace,
        columns,
        sort_by: options.sort_by,
        lookup: options.lookup,
    };
    let target = (bucket.as_str(), namespace.as_str(), table.as_str());
    let imported = import((&state, &auth, &token), target, plan, upload).await?;
    let status = match imported.created_table {
        true => StatusCode::CREATED,
        false => StatusCode::OK,
    };
    Ok((
        status,
        Json(TableImportResponse {
            namespace,
            table,
            created_namespace: imported.created_namespace,
            created_table: imported.created_table,
            snapshot_id: imported.snapshot_id,
            row_count: imported.row_count,
            bytes: imported.bytes,
            columns: imported
                .columns
                .into_iter()
                .map(TableColumn::from)
                .collect(),
            metadata_location: imported.metadata_location,
        }),
    ))
}

/// The format of an export.
#[derive(Clone, Copy, Debug, Default, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExportFormat {
    #[default]
    Csv,
    Tsv,
    Parquet,
    Xlsx,
    ArrowIpc,
}

impl ExportFormat {
    fn encoding(self) -> (InlineFormat, &'static str) {
        match self {
            Self::Csv => (InlineFormat::Csv, "csv"),
            Self::Tsv => (InlineFormat::Tsv, "tsv"),
            Self::Parquet => (InlineFormat::Parquet, "parquet"),
            Self::Xlsx => (InlineFormat::Xlsx, "xlsx"),
            Self::ArrowIpc => (InlineFormat::ArrowIpc, "arrows"),
        }
    }
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct ExportParams {
    /// `csv` (default), `tsv`, `parquet`, `xlsx` or `arrow_ipc` (an Arrow IPC stream).
    pub format: Option<ExportFormat>,
    /// The snapshot to read; the current one, or the release's, when absent.
    pub snapshot_id: Option<i64>,
    /// A release label, read exactly as it was published.
    pub release: Option<String>,
    /// Rows to export at most.
    pub limit: Option<u64>,
}

#[utoipa::path(
    get,
    path = "/data/buckets/{bucket}/tables/{namespace}/{table}/export",
    tag = "data/tables",
    summary = "Export a table as a file",
    description = r#"Encodes the rows of a table snapshot as one CSV, TSV, Parquet, XLSX or Arrow IPC file in a query worker.

**Authentication**: realm bearer token with READ on the table's path, and on the release crate
when `release` is given.

**Behavior**
- The answer is a download named `<namespace>_<table>.<extension>`.
- `snapshot_id` or `release` choose the snapshot; `limit` bounds the rows.
- A file larger than the limit is refused whole, never cut short.

**Limits**
- The file holds at most 32 MiB; a larger table is exported by a SQL result stored in a bucket."#,
    params(
        ("bucket" = String, Path, description = "Table bucket name"),
        ("namespace" = String, Path, description = "Namespace name"),
        ("table" = String, Path, description = "Table name"),
        ExportParams
    ),
    responses(
        (status = 200, description = "The table as a file in the requested format", content_type = "application/octet-stream", body = Vec<u8>),
        (status = 400, description = "The bucket is no table bucket, or a parameter is not valid", body = ErrorResponse),
        (status = 403, description = "No READ on the table, or the bucket is vault locked", body = ErrorResponse),
        (status = 404, description = "No such table, snapshot or release", body = ErrorResponse),
        (status = 413, description = "The file would be larger than 32 MiB", body = ErrorResponse),
        (status = 422, description = "The table could not be read (`query_failed`)", body = ErrorResponse),
        (status = 503, description = "Every query worker slot is busy, or none is available", body = ErrorResponse),
        (status = 504, description = "The export exceeded the query time limit (`query_deadline`)", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn export_table(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path((bucket, namespace, table)): Path<(String, String, String)>,
    Query(params): Query<ExportParams>,
) -> ServerResult<Response> {
    let name = format!("{namespace}.{table}");
    let source = (name.as_str(), params.snapshot_id, params.release.as_deref());
    // A locked bucket refuses before the catalog reads anything of it.
    let (info, incarnation) = readable_bucket(&state, &bucket).await?;
    let (input, root) = sql_input(&state, &auth, &bucket, source).await?;
    let admitted = AdmittedTables {
        info,
        incarnation,
        tables: vec![InputTable {
            alias: "exported".to_string(),
            files: Vec::new(),
            iceberg: Some(input),
        }],
        keys: vec![ReadReach::Folder(root)],
    };
    let (format, extension) = params.format.unwrap_or_default().encoding();
    let sql = match params.limit {
        Some(limit) => format!("SELECT * FROM exported LIMIT {limit}"),
        None => "SELECT * FROM exported".to_string(),
    };
    let request = SqlRequest {
        sql,
        tables: BTreeMap::new(),
        format,
        inline_max_bytes: Some(EXPORT_MAX_BYTES),
        strict_inline: true,
        output: None,
    };
    let answered = answer_admitted((&state, &auth, bearer.as_ref()), &bucket, admitted, request);
    let SqlAnswer::Stream { format, data, .. } = answered.await? else {
        return Err(ServerError::InternalError(
            "the worker answered another encoding".to_string().into(),
        ));
    };
    let filename = format!("{}_{}.{extension}", plain(&namespace), plain(&table));
    let disposition = format!("attachment; filename=\"{filename}\"");
    let headers = [
        (header::CONTENT_TYPE, content_type(format).to_string()),
        (header::CONTENT_DISPOSITION, disposition),
    ];
    Ok((StatusCode::OK, headers, data).into_response())
}

/// A name with every character but lowercase letters, digits and `_` replaced by `_`.
fn plain(name: &str) -> String {
    let keep = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
    name.chars()
        .map(|c| if keep(c) { c } else { '_' })
        .collect()
}

/// The format and compression of an upload: `format` when given, else the file name's.
fn upload_format(
    format: Option<SourceFormat>,
    filename: Option<&str>,
) -> ServerResult<(FileFormat, FileCompression)> {
    let named = filename.and_then(FileFormat::of_key);
    match (format.map(file_format), named) {
        (Some(format), Some((found, compression))) if found == format => Ok((format, compression)),
        (Some(format), _) => Ok((format, FileCompression::None)),
        (None, Some(found)) => Ok(found),
        (None, None) => Err(ServerError::BadRequestReason(
            "name the format, or a file name ending in .csv, .tsv, .jsonl, .arrow, .parquet or \
             .xlsx, text optionally .gz or .zst"
                .to_string(),
        )),
    }
}

/// The parts of an upload form: the file with its part's file name, and the text fields.
struct Form {
    file: Option<(Vec<u8>, Option<String>)>,
    fields: BTreeMap<String, String>,
}

impl Form {
    fn file(&mut self) -> ServerResult<Vec<u8>> {
        let file = self.file.as_mut().map(|(data, _)| std::mem::take(data));
        file.ok_or_else(|| ServerError::BadRequestReason("the form has no file field".into()))
    }

    /// The `filename` field, else the file part's own name.
    fn filename(&mut self) -> ServerResult<Option<String>> {
        let named = self.take_text("filename");
        Ok(named.or_else(|| self.file.as_ref().and_then(|(_, name)| name.clone())))
    }

    fn take_text(&mut self, name: &str) -> Option<String> {
        self.fields.remove(name).filter(|text| !text.is_empty())
    }

    /// A field read as a JSON value, such as `true`, `20` or `"csv"`, or as bare text.
    fn take_field<T: serde::de::DeserializeOwned>(
        &mut self,
        name: &str,
    ) -> ServerResult<Option<T>> {
        let Some(text) = self.take_text(name) else {
            return Ok(None);
        };
        let parsed = serde_json::from_str(&text)
            .or_else(|_| serde_json::from_value(serde_json::Value::String(text.clone())));
        let invalid = |_| ServerError::BadRequestReason(format!("the {name} field is not valid"));
        parsed.map(Some).map_err(invalid)
    }

    /// Refuses a field the route does not take.
    fn finish(self) -> ServerResult<()> {
        match self.fields.into_keys().next() {
            Some(name) => Err(ServerError::BadRequestReason(format!(
                "the form field {name} is not known"
            ))),
            None => Ok(()),
        }
    }
}

fn multipart_error(error: MultipartError) -> ServerError {
    match error.status() {
        StatusCode::PAYLOAD_TOO_LARGE => too_large(),
        _ => ServerError::BadRequestReason(error.body_text()),
    }
}

fn too_large() -> ServerError {
    ServerError::PayloadTooLarge(format!(
        "the file is larger than {IMPORT_MAX_BYTES} bytes; upload it to a bucket and ingest it \
         with a job"
    ))
}

/// Reads the form, the file bounded to the import limit as it arrives.
async fn read_form(mut multipart: Multipart) -> ServerResult<Form> {
    let mut form = Form {
        file: None,
        fields: BTreeMap::new(),
    };
    while let Some(field) = multipart.next_field().await.map_err(multipart_error)? {
        let name = field.name().unwrap_or_default().to_string();
        if form.fields.contains_key(&name) || (name == "file" && form.file.is_some()) {
            return Err(ServerError::BadRequestReason(format!(
                "the form repeats the {name} field"
            )));
        }
        match name.as_str() {
            "file" => {
                let filename = field.file_name().map(str::to_string);
                form.file = Some((bounded(field, IMPORT_MAX_BYTES).await?, filename));
            }
            _ => {
                let bytes = bounded(field, FIELD_MAX_BYTES).await?;
                let text = String::from_utf8(bytes).map_err(|_| {
                    ServerError::BadRequestReason(format!("the {name} field is no UTF-8 text"))
                })?;
                form.fields.insert(name, text);
            }
        }
    }
    Ok(form)
}

/// The bytes of a form field, refused once they pass `limit`.
async fn bounded(mut field: Field<'_>, limit: usize) -> ServerResult<Vec<u8>> {
    let mut data = Vec::new();
    while let Some(chunk) = field.chunk().await.map_err(multipart_error)? {
        if data.len() + chunk.len() > limit {
            return Err(match limit {
                IMPORT_MAX_BYTES => too_large(),
                _ => ServerError::BadRequestReason("a form field is too long".to_string()),
            });
        }
        data.extend_from_slice(&chunk);
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_follow_names() {
        let csv = upload_format(None, Some("Runs.CSV.gz")).unwrap();
        assert_eq!(csv, (FileFormat::Csv, FileCompression::Gzip));
        let chosen = upload_format(Some(SourceFormat::Tsv), Some("runs.csv.gz")).unwrap();
        assert_eq!(chosen, (FileFormat::Tsv, FileCompression::None));
        let workbook = upload_format(Some(SourceFormat::Xlsx), None).unwrap();
        assert_eq!(workbook, (FileFormat::Xlsx, FileCompression::None));
        assert!(upload_format(None, Some("runs.txt")).is_err());
        assert!(upload_format(None, Some("book.xlsx.gz")).is_err());
        assert!(upload_format(None, None).is_err());
        assert_eq!(plain("lab"), "lab");
        assert_eq!(plain("a\"b/c"), "a_b_c");
    }

    #[test]
    fn options_parse_defaults() {
        let options: ImportOptions = serde_json::from_str("{}").unwrap();
        assert_eq!(options.mode, ImportTarget::Create);
        assert!(!options.create_namespace && options.columns.is_empty());
        let options: ImportOptions = serde_json::from_str(
            r#"{"mode":"create_or_append","format":"xlsx","columns":[{"name":"id","nullable":false}]}"#,
        )
        .unwrap();
        assert_eq!(options.mode, ImportTarget::CreateOrAppend);
        assert_eq!(options.format, Some(SourceFormat::Xlsx));
        assert!(serde_json::from_str::<ImportOptions>(r#"{"other":1}"#).is_err());
    }
}
