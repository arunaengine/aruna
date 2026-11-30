//! Previews uploaded tabular files and converts them into one Parquet data file of an Iceberg
//! table, inside the worker: the node never parses an uploaded file itself.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use aruna_core::query::{
    ColumnOverride, FileCompression, FileFormat, InferredColumn, QueryError, QueryOutput, QueryTask,
};
use datafusion::arrow::array::{ArrayRef, RecordBatch, new_null_array};
use datafusion::arrow::compute::{
    CastOptions, SortColumn, SortOptions, cast_with_options, concat_batches, lexsort_to_indices,
    take_record_batch,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::MemTable;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::{DataFrame, SessionContext};
use iceberg::spec::{NestedField, Type};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;

use crate::encode::{failed, json_lines};
use crate::frames::WorkerReply;
use crate::job::lookup_properties;
use crate::xlsx::unique_names;

/// Sample rows a preview returns at most.
const MAX_SAMPLE: u64 = 100;
/// The host an upload is read from; no bucket takes a name with `_`.
const UPLOAD_HOST: &str = "s3://import_upload";
const UPLOAD_KEY: &str = "upload";

fn refused(reason: impl Into<String>) -> QueryError {
    QueryError::Refused(reason.into())
}

/// The rows of one uploaded file, its columns named uniquely, and its workbook sheets.
struct Loaded {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    sheets: Vec<String>,
    selected: Option<String>,
}

/// The upload a preview or conversion reads, as the task names it.
struct Upload<'a> {
    data: &'a [u8],
    format: FileFormat,
    compression: FileCompression,
    sheet: Option<&'a str>,
    has_header: bool,
}

/// Runs a preview or conversion task.
pub(crate) async fn run(context: &SessionContext, task: &QueryTask) -> WorkerReply {
    match task {
        QueryTask::PreviewTabular {
            data,
            format,
            compression,
            sheet,
            has_header,
            sample_rows,
        } => {
            let upload = Upload {
                data,
                format: *format,
                compression: *compression,
                sheet: sheet.as_deref(),
                has_header: *has_header,
            };
            preview(context, upload, *sample_rows).await
        }
        QueryTask::ConvertTabular {
            data,
            format,
            compression,
            sheet,
            has_header,
            target_schema_json,
            column_overrides,
            sort_by,
            lookup,
        } => {
            let upload = Upload {
                data,
                format: *format,
                compression: *compression,
                sheet: sheet.as_deref(),
                has_header: *has_header,
            };
            let loaded = load(context, upload).await?;
            let target = target_schema_json.as_deref();
            convert(loaded, (target, column_overrides), (sort_by, lookup))
        }
        _ => Err(refused("the task is no tabular import")),
    }
}

async fn preview(context: &SessionContext, upload: Upload<'_>, sample: u64) -> WorkerReply {
    let (format, compression) = (upload.format, upload.compression);
    let loaded = load(context, upload).await?;
    let mut rows = Vec::new();
    let mut wanted = sample.min(MAX_SAMPLE) as usize;
    for batch in &loaded.batches {
        if wanted == 0 {
            break;
        }
        let slice = batch.slice(0, wanted.min(batch.num_rows()));
        wanted -= slice.num_rows();
        for line in json_lines(&slice)? {
            rows.push(serde_json::from_slice(&line).map_err(failed)?);
        }
    }
    let columns = (loaded.schema.fields().iter())
        .map(|field| inferred(field, iceberg_type(field.data_type())))
        .collect();
    Ok(QueryOutput::TabularPreview {
        format,
        compression,
        sheets: loaded.sheets,
        selected_sheet: loaded.selected,
        columns,
        row_count: loaded.batches.iter().map(|b| b.num_rows() as u64).sum(),
        rows,
    })
}

fn inferred(field: &Field, iceberg_type: Option<String>) -> InferredColumn {
    InferredColumn {
        name: field.name().clone(),
        iceberg_type: iceberg_type.unwrap_or_else(|| "unsupported".to_string()),
        arrow_type: field.data_type().to_string(),
        nullable: field.is_nullable(),
    }
}

/// Reads the upload in its format; an empty or unreadable file is refused.
async fn load(context: &SessionContext, upload: Upload<'_>) -> Result<Loaded, QueryError> {
    if upload.data.is_empty() {
        return Err(refused("the file is empty"));
    }
    if upload.format == FileFormat::Xlsx {
        let sheet = crate::xlsx::read(upload.data, upload.sheet, upload.has_header)?;
        return Ok(Loaded {
            schema: sheet.batch.schema(),
            batches: vec![sheet.batch],
            sheets: sheet.sheets,
            selected: Some(sheet.selected),
        });
    }
    let store = InMemory::new();
    let path = Path::from(UPLOAD_KEY);
    let put = store.put(&path, upload.data.to_vec().into());
    put.await.map_err(failed)?;
    let host = url::Url::parse(UPLOAD_HOST).map_err(failed)?;
    context.register_object_store(&host, Arc::new(store));
    let url = format!("{UPLOAD_HOST}/{UPLOAD_KEY}");
    let format = (upload.format, upload.compression, upload.has_header);
    let unreadable = |error: QueryError| match error {
        QueryError::Failed(reason) => refused(format!("the file could not be read: {reason}")),
        error => error,
    };
    let frame = crate::execute::read_files(context, vec![url], format).await;
    let frame = frame.map_err(unreadable)?;
    let read = frame.collect().await.map_err(failed).map_err(unreadable)?;
    let names = (read.first().map(RecordBatch::schema))
        .map(|schema| schema.fields().iter().map(|f| f.name().clone()).collect())
        .unwrap_or_default();
    let schema = match read.first() {
        Some(batch) => renamed(&batch.schema(), unique_names(names)),
        None => Arc::new(Schema::empty()),
    };
    let batches = (read.into_iter())
        .map(|batch| RecordBatch::try_new(schema.clone(), batch.columns().to_vec()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(failed)?;
    Ok(Loaded {
        schema,
        batches,
        sheets: Vec::new(),
        selected: None,
    })
}

fn renamed(schema: &Schema, names: Vec<String>) -> SchemaRef {
    let fields = (schema.fields().iter().zip(names))
        .map(|(field, name)| field.as_ref().clone().with_name(name));
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

/// The sheets of one table's workbooks as one frame; their columns must agree.
pub(crate) fn sheets_frame(
    context: &SessionContext,
    sheets: Vec<RecordBatch>,
) -> Result<DataFrame, QueryError> {
    let first = sheets
        .first()
        .ok_or_else(|| refused("a table names no file"))?;
    let shape = |batch: &RecordBatch| -> Vec<(String, DataType)> {
        let fields = batch.schema().fields().clone();
        (fields.iter())
            .map(|field| (field.name().clone(), field.data_type().clone()))
            .collect()
    };
    let expected = shape(first);
    if sheets.iter().any(|sheet| shape(sheet) != expected) {
        return Err(refused(
            "the workbooks of one table must share their column names and types",
        ));
    }
    let fields = (expected.into_iter()).map(|(name, data_type)| Field::new(name, data_type, true));
    let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    let batches = (sheets.into_iter())
        .map(|sheet| RecordBatch::try_new(schema.clone(), sheet.columns().to_vec()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(failed)?;
    let table = MemTable::try_new(schema, vec![batches]).map_err(failed)?;
    context.read_table(Arc::new(table)).map_err(failed)
}

/// The Iceberg primitive type of an Arrow type; nested types have none.
fn iceberg_type(data_type: &DataType) -> Option<String> {
    let name = match data_type {
        DataType::Boolean => "boolean",
        DataType::Int8 | DataType::Int16 | DataType::Int32 => "int",
        DataType::UInt8 | DataType::UInt16 => "int",
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => "long",
        DataType::Float16 | DataType::Float32 => "float",
        DataType::Float64 => "double",
        DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "binary",
        DataType::FixedSizeBinary(_) => "binary",
        DataType::Date32 | DataType::Date64 => "date",
        DataType::Time32(_) | DataType::Time64(_) => "time",
        DataType::Timestamp(_, None) => "timestamp",
        DataType::Timestamp(_, Some(_)) => "timestamptz",
        DataType::Decimal128(precision, scale) if *scale >= 0 && *precision <= 38 => {
            return Some(format!("decimal({precision},{scale})"));
        }
        DataType::Dictionary(_, values) => return iceberg_type(values),
        _ => return None,
    };
    Some(name.to_string())
}

/// An Iceberg type name a caller or the inference chose, which must be primitive.
fn parse_type(column: &str, name: &str) -> Result<Type, QueryError> {
    let parsed = serde_json::from_value::<Type>(serde_json::Value::String(name.to_string()));
    match parsed {
        Ok(found @ Type::Primitive(_)) => Ok(found),
        _ => Err(refused(format!(
            "column {column}: {name} is no Iceberg primitive type"
        ))),
    }
}

type Choices<'a> = (Option<&'a str>, &'a [ColumnOverride]);

/// The upload's rows in the table's Iceberg schema, sorted, as one Parquet file.
fn convert(
    loaded: Loaded,
    (target, overrides): Choices<'_>,
    (sort_by, lookup): (&[String], &[String]),
) -> WorkerReply {
    if loaded.schema.fields().is_empty() {
        return Err(refused("the file holds no columns"));
    }
    let schema = match target {
        Some(json) => serde_json::from_str(json)
            .map_err(|error| QueryError::Failed(format!("the table schema: {error}")))?,
        None => new_schema(&loaded.schema, overrides)?,
    };
    let named = sort_by.iter().chain(lookup);
    if let Some(missing) = named
        .into_iter()
        .find(|c| schema.field_by_name(c).is_none())
    {
        return Err(refused(format!("the table has no column {missing}")));
    }
    let arrow = iceberg::arrow::schema_to_arrow_schema(&schema).map_err(failed)?;
    let arrow = Arc::new(arrow);
    let rows = concat_batches(&loaded.schema, &loaded.batches).map_err(failed)?;
    let fitted = fit(&rows, &arrow)?;
    let fitted = sorted(fitted, sort_by)?;
    let mut parquet = Vec::new();
    let properties = Some(lookup_properties(lookup));
    let mut writer =
        ArrowWriter::try_new(&mut parquet, arrow.clone(), properties).map_err(failed)?;
    if fitted.num_rows() > 0 {
        writer.write(&fitted).map_err(failed)?;
    }
    writer.close().map_err(failed)?;
    let columns = (schema.as_struct().fields().iter().zip(arrow.fields()))
        .map(|(field, arrow)| {
            let name = serde_json::to_value(field.field_type.as_ref()).ok();
            let name = name.and_then(|name| name.as_str().map(str::to_string));
            inferred(arrow, name)
        })
        .collect();
    Ok(QueryOutput::ConvertedParquet {
        schema_json: serde_json::to_string(&schema).map_err(failed)?,
        parquet_bytes: parquet,
        row_count: fitted.num_rows() as u64,
        columns,
    })
}

/// A new table's schema: each column's inferred or chosen type, ids from 1 in file order, and
/// optional unless the caller requires it.
fn new_schema(
    found: &Schema,
    overrides: &[ColumnOverride],
) -> Result<iceberg::spec::Schema, QueryError> {
    let mut chosen: BTreeMap<&str, &ColumnOverride> = BTreeMap::new();
    for choice in overrides {
        if found.field_with_name(&choice.name).is_err() {
            return Err(refused(format!("the file has no column {}", choice.name)));
        }
        chosen.insert(choice.name.as_str(), choice);
    }
    let mut fields = Vec::with_capacity(found.fields().len());
    for (index, field) in found.fields().iter().enumerate() {
        let name = field.name();
        let choice = chosen.get(name.as_str());
        let type_name = choice.and_then(|choice| choice.iceberg_type.clone());
        let type_name = type_name.or_else(|| iceberg_type(field.data_type()));
        let type_name = type_name.ok_or_else(|| {
            refused(format!(
                "column {name} has the nested type {}; choose a type for it",
                field.data_type()
            ))
        })?;
        let required = choice.and_then(|choice| choice.nullable) == Some(false);
        let field_type = parse_type(name, &type_name)?;
        fields.push(Arc::new(NestedField::new(
            index as i32 + 1,
            name,
            field_type,
            required,
        )));
    }
    let schema = iceberg::spec::Schema::builder().with_schema_id(0);
    schema
        .with_fields(fields)
        .build()
        .map_err(|error| refused(format!("the columns make no Iceberg schema: {error}")))
}

/// The rows cast to `target`: columns matched by name, a missing optional one all null.
fn fit(rows: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, QueryError> {
    let known: HashSet<&str> = target.fields().iter().map(|f| f.name().as_str()).collect();
    let incoming = rows.schema();
    if let Some(extra) = (incoming.fields().iter()).find(|f| !known.contains(f.name().as_str())) {
        return Err(refused(format!("the table has no column {}", extra.name())));
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        let name = field.name();
        let column = match rows.column_by_name(name) {
            Some(column) => {
                cast_with_options(column, field.data_type(), &options).map_err(|e| {
                    refused(format!(
                        "column {name} cannot be read as {}: {e}",
                        field.data_type()
                    ))
                })?
            }
            None if field.is_nullable() => new_null_array(field.data_type(), rows.num_rows()),
            None => {
                return Err(refused(format!(
                    "the file lacks the required column {name}"
                )));
            }
        };
        columns.push(column);
    }
    RecordBatch::try_new(target.clone(), columns).map_err(|error| refused(error.to_string()))
}

/// The rows in ascending order of `sort_by`, nulls last.
fn sorted(rows: RecordBatch, sort_by: &[String]) -> Result<RecordBatch, QueryError> {
    if sort_by.is_empty() || rows.num_rows() == 0 {
        return Ok(rows);
    }
    let mut seen = HashSet::new();
    let mut keys = Vec::new();
    for name in sort_by.iter().filter(|name| seen.insert(name.as_str())) {
        let values = rows.column_by_name(name);
        let values = values.ok_or_else(|| refused(format!("the table has no column {name}")))?;
        keys.push(SortColumn {
            values: values.clone(),
            options: Some(SortOptions {
                descending: false,
                nulls_first: false,
            }),
        });
    }
    let order = lexsort_to_indices(&keys, None).map_err(failed)?;
    take_record_batch(&rows, &order).map_err(failed)
}
