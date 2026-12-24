//! Previews uploaded tabular files and converts them into one Parquet data file of an Iceberg
//! table, inside the worker: the node never parses an uploaded file itself.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use aruna_core::query::{
    ColumnOverride, FileCompression, FileFormat, InferredColumn, QueryError, QueryOutput, QueryTask,
};
use datafusion::arrow::array::{ArrayRef, AsArray, RecordBatch, new_null_array};
use datafusion::arrow::compute::kernels::cmp::neq;
use datafusion::arrow::compute::{
    CastOptions, SortColumn, SortOptions, cast_with_options, concat_batches, lexsort_to_indices,
    take_record_batch,
};
use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::datasource::MemTable;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::{DataFrame, SessionContext};
use iceberg::spec::{NestedField, PrimitiveType, Type};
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
            let target = target_schema_json.as_deref();
            let text = match target {
                Some(json) => text_columns(json)?,
                None => (column_overrides.iter())
                    .filter(|choice| choice.iceberg_type.as_deref() == Some("string"))
                    .map(|choice| choice.name.clone())
                    .collect(),
            };
            let loaded = load(context, upload, &text).await?;
            convert(loaded, (target, column_overrides), (sort_by, lookup))
        }
        _ => Err(refused("the task is no tabular import")),
    }
}

async fn preview(context: &SessionContext, upload: Upload<'_>, sample: u64) -> WorkerReply {
    let (format, compression) = (upload.format, upload.compression);
    let loaded = load(context, upload, &[]).await?;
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

/// The text columns of an Iceberg schema: a file is read with them as text, as digits read as
/// a number first would lose their leading zeros.
pub(crate) fn text_columns(schema: &str) -> Result<Vec<String>, QueryError> {
    let schema: iceberg::spec::Schema = serde_json::from_str(schema)
        .map_err(|error| QueryError::Failed(format!("the table schema: {error}")))?;
    let fields = schema.as_struct().fields().iter();
    let text = fields.filter(|field| *field.field_type == Type::Primitive(PrimitiveType::String));
    Ok(text.map(|field| field.name.clone()).collect())
}

/// Reads the upload in its format, the `text` columns of CSV and TSV as text; an empty or
/// unreadable file is refused.
async fn load(
    context: &SessionContext,
    upload: Upload<'_>,
    text: &[String],
) -> Result<Loaded, QueryError> {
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
    crate::execute::keep_order(context);
    let url = format!("{UPLOAD_HOST}/{UPLOAD_KEY}");
    let format = (upload.format, upload.compression, upload.has_header);
    let unreadable = |error: QueryError| match error {
        QueryError::Failed(reason) => refused(format!("the file could not be read: {reason}")),
        error => error,
    };
    // The upload is small and in memory, so its types come from every record of it.
    let columns = (usize::MAX, text, unique_names as fn(_) -> _);
    let frame = crate::execute::read_files(context, vec![url], format, columns).await;
    let frame = frame.map_err(unreadable)?;
    // A file with a header and no rows yields no batch; its columns stay in the frame's schema.
    let header = frame.schema().inner().clone();
    let read = frame.collect().await.map_err(failed).map_err(unreadable)?;
    let found = read.first().map_or(header, RecordBatch::schema);
    let names = found.fields().iter().map(|f| f.name().clone()).collect();
    let schema = renamed(&found, unique_names(names));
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

pub(crate) fn renamed(schema: &Schema, names: Vec<String>) -> SchemaRef {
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

/// The type of the values in a column that may be stored encoded.
fn value_type(stored: &DataType) -> &DataType {
    match stored {
        DataType::Dictionary(_, values) => value_type(values),
        DataType::RunEndEncoded(_, values) => value_type(values.data_type()),
        plain => plain,
    }
}

/// Whether a cast to integers can cut something off a column of this type without an error.
pub(crate) fn holds_fractions(stored: &DataType) -> bool {
    match value_type(stored) {
        DataType::Decimal32(_, scale)
        | DataType::Decimal64(_, scale)
        | DataType::Decimal128(_, scale)
        | DataType::Decimal256(_, scale) => *scale > 0,
        plain => plain.is_floating(),
    }
}

/// Whether `column`, the integers cast from `read`, still holds all of its values.
fn all_whole(read: &ArrayRef, column: &ArrayRef) -> Result<bool, ArrowError> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let plain = value_type(read.data_type());
    if plain.is_floating() {
        // A float rounds integers from 2^53 on, so such a value may have been another one.
        let read = cast_with_options(read, &DataType::Float64, &options)?;
        let mut values = read.as_primitive::<Float64Type>().iter().flatten();
        return Ok(
            values.all(|value| value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0)
        );
    }
    let read = cast_with_options(read, plain, &options)?;
    let back = cast_with_options(column, plain, &options)?;
    Ok(neq(&back, &read)?.true_count() == 0)
}

/// The rows cast to `target`: columns matched by name, a missing optional one all null.
pub(crate) fn fit(rows: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, QueryError> {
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
        // The cast cuts fractions off without an error.
        if let Some(read) = rows.column_by_name(name)
            && holds_fractions(read.data_type())
            && column.data_type().is_integer()
            && !all_whole(read, &column).map_err(failed)?
        {
            return Err(refused(format!(
                "column {name} holds fractions, or decimals beside very large numbers, and \
                 cannot be read as {}",
                field.data_type()
            )));
        }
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

#[cfg(test)]
mod tests {
    use aruna_core::query::QueryTask;
    use datafusion::arrow::array::{AsArray, Int32Array, StringArray};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use datafusion::prelude::SessionConfig;

    use super::*;

    const CSV: &[u8] = b"id,name,\n2,b,x\n1,a,\n";

    fn convert_task(data: &[u8], format: FileFormat, target: Option<String>) -> QueryTask {
        QueryTask::ConvertTabular {
            data: data.to_vec(),
            format,
            compression: FileCompression::None,
            sheet: None,
            has_header: true,
            target_schema_json: target,
            column_overrides: Vec::new(),
            sort_by: vec!["id".into()],
            lookup: vec!["id".into()],
        }
    }

    fn converted(output: QueryOutput) -> (String, Vec<RecordBatch>, u64) {
        let QueryOutput::ConvertedParquet {
            schema_json,
            parquet_bytes,
            row_count,
            ..
        } = output
        else {
            panic!("no conversion");
        };
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet_bytes));
        let batches = reader
            .unwrap()
            .build()
            .unwrap()
            .map(Result::unwrap)
            .collect();
        (schema_json, batches, row_count)
    }

    #[tokio::test]
    async fn previews_text_files() {
        let task = QueryTask::PreviewTabular {
            data: b"a\tb\n1\tx\n2\ty\n3\tz\n".to_vec(),
            format: FileFormat::Tsv,
            compression: FileCompression::None,
            sheet: None,
            has_header: true,
            sample_rows: 2,
        };
        let output = run(&SessionContext::new(), &task).await.unwrap();
        let QueryOutput::TabularPreview {
            columns,
            row_count,
            rows,
            sheets,
            ..
        } = output
        else {
            panic!("no preview");
        };
        assert_eq!((row_count, rows.len(), sheets.len()), (3, 2, 0));
        assert_eq!(columns[0].iceberg_type, "long");
        assert_eq!(columns[1].iceberg_type, "string");
        assert_eq!(rows[0], serde_json::json!({ "a": 1, "b": "x" }));
    }

    #[tokio::test]
    async fn previews_arrow_files() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let ids = Arc::new(Int32Array::from(vec![4, 5]));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids]).unwrap();
        let mut data = Vec::new();
        let mut writer =
            datafusion::arrow::ipc::writer::FileWriter::try_new(&mut data, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        let task = QueryTask::PreviewTabular {
            data,
            format: FileFormat::ArrowIpc,
            compression: FileCompression::None,
            sheet: None,
            has_header: true,
            sample_rows: 5,
        };
        let output = run(&SessionContext::new(), &task).await.unwrap();
        let QueryOutput::TabularPreview {
            row_count, columns, ..
        } = output
        else {
            panic!("no preview");
        };
        assert_eq!((row_count, columns[0].iceberg_type.as_str()), (2, "int"));
    }

    #[tokio::test]
    async fn converts_new_tables() {
        let task = convert_task(CSV, FileFormat::Csv, None);
        let (schema, batches, rows) = converted(run(&SessionContext::new(), &task).await.unwrap());
        assert_eq!(rows, 2);
        let schema: iceberg::spec::Schema = serde_json::from_str(&schema).unwrap();
        let names: Vec<_> = (schema.as_struct().fields().iter())
            .map(|field| (field.id, field.name.clone()))
            .collect();
        assert_eq!(
            names,
            [(1, "id".into()), (2, "name".into()), (3, "col_3".into())]
        );
        let ids = batches[0].column(0).as_primitive::<Int64Type>();
        assert_eq!(ids.values(), &[1, 2]);
        let field = batches[0].schema().field(0).clone();
        assert_eq!(
            field.metadata().get("PARQUET:field_id").map(String::as_str),
            Some("1")
        );
    }

    #[tokio::test]
    async fn appends_cast_columns() {
        let target = serde_json::json!({ "type": "struct", "schema-id": 0, "fields": [
            { "id": 1, "name": "id", "required": true, "type": "int" },
            { "id": 2, "name": "site", "required": false, "type": "string" }
        ]})
        .to_string();
        let task = convert_task(b"id\n5\n3\n", FileFormat::Csv, Some(target.clone()));
        let (_, batches, rows) = converted(run(&SessionContext::new(), &task).await.unwrap());
        assert_eq!(rows, 2);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.values(), &[3, 5]);
        assert_eq!(batches[0].column(1).null_count(), 2);
        let refusals: [&[u8]; 3] = [b"site\nx\n", b"id,other\n1,2\n", b"id\nabc\n"];
        for data in refusals {
            let task = convert_task(data, FileFormat::Csv, Some(target.clone()));
            let refused = run(&SessionContext::new(), &task).await;
            assert!(
                matches!(refused, Err(QueryError::Refused(_))),
                "{refused:?}"
            );
        }
    }

    #[tokio::test]
    async fn keeps_late_values() {
        // The first value of a sparse column may stand far below the rows a query samples.
        let mut csv = "id,note\n".to_string();
        let mut json = String::new();
        for id in 1..=1500 {
            let late = id > 1200;
            csv += &format!("{id},{}\n", if late { "late" } else { "" });
            json += if late {
                r#"{"id":1,"note":"late"}"#
            } else {
                r#"{"id":1}"#
            };
            json += "\n";
        }
        let mut filled = Vec::new();
        for (data, format) in [(csv, FileFormat::Csv), (json, FileFormat::JsonLines)] {
            let task = convert_task(data.as_bytes(), format, None);
            let output = run(&SessionContext::new(), &task).await.unwrap();
            let (_, batches, rows) = converted(output);
            assert_eq!(rows, 1500);
            let notes = batches.iter().filter_map(|b| b.column_by_name("note"));
            filled.push(notes.map(|n| n.len() - n.null_count()).sum::<usize>());
        }
        assert_eq!(filled, [300, 300]);
    }

    #[tokio::test]
    async fn types_whole_upload() {
        // A type the first rows suggest holds only when every later row agrees.
        for (late, expected) in [("1.5", "double"), ("n/a", "string")] {
            let mut data = "id,depth\n".to_string();
            for id in 1..=1500 {
                data += &format!("{id},{}\n", if id > 1200 { late } else { "7" });
            }
            let task = convert_task(data.as_bytes(), FileFormat::Csv, None);
            let output = run(&SessionContext::new(), &task).await.unwrap();
            let (schema, _, rows) = converted(output);
            assert_eq!(rows, 1500);
            let schema: iceberg::spec::Schema = serde_json::from_str(&schema).unwrap();
            let depth = schema.field_by_name("depth").unwrap();
            assert_eq!(depth.field_type.to_string(), expected);
        }
    }

    #[tokio::test]
    async fn refuses_cut_fractions() {
        // Late fractions make the whole column a float, which an integer column cannot hold.
        let target = serde_json::json!({ "type": "struct", "schema-id": 0, "fields": [
            { "id": 1, "name": "id", "required": false, "type": "long" }
        ]});
        // A float cannot tell 9007199254740993 from its neighbour, so it is refused as well.
        for (first, late, fits) in [
            ("7", "2.0", true),
            ("7", "-0.0", true),
            ("7", "1.5", false),
            ("9007199254740993", "2.0", false),
        ] {
            let data = format!("id\n{}{late}\n", format!("{first}\n").repeat(1200));
            let target = Some(target.to_string());
            let task = convert_task(data.as_bytes(), FileFormat::Csv, target);
            let output = run(&SessionContext::new(), &task).await;
            assert_eq!(output.is_ok(), fits, "{first} {late}");
        }
    }

    #[tokio::test]
    async fn chosen_column_only() {
        // Two headers that differ by a blank become `id` and `id_2`; only the chosen one is text.
        let mut chosen = convert_task(b"id ,id\n001,10\n002,2\n", FileFormat::Csv, None);
        if let QueryTask::ConvertTabular {
            column_overrides, ..
        } = &mut chosen
        {
            column_overrides.push(ColumnOverride {
                name: "id".into(),
                iceberg_type: Some("string".into()),
                nullable: None,
            });
        }
        let output = run(&SessionContext::new(), &chosen).await.unwrap();
        let (schema, _, _) = converted(output);
        let schema: iceberg::spec::Schema = serde_json::from_str(&schema).unwrap();
        let types = ["id", "id_2"].map(|name| schema.field_by_name(name).unwrap());
        let types = types.map(|field| field.field_type.to_string());
        assert_eq!(types, ["string", "long"]);
    }

    #[tokio::test]
    async fn text_keeps_digits() {
        // A column that becomes text holds what the file says, not a number printed again.
        let data = b"barcode,,id\n00123,1.10,1\n00456,2.00,2\n";
        let mut chosen = convert_task(data, FileFormat::Csv, None);
        if let QueryTask::ConvertTabular {
            column_overrides, ..
        } = &mut chosen
        {
            *column_overrides = ["barcode", "col_2"]
                .map(|name| ColumnOverride {
                    name: name.into(),
                    iceberg_type: Some("string".into()),
                    nullable: None,
                })
                .to_vec();
        }
        let target = serde_json::json!({ "type": "struct", "schema-id": 0, "fields": [
            { "id": 1, "name": "barcode", "required": false, "type": "string" },
            { "id": 2, "name": "col_2", "required": false, "type": "string" },
            { "id": 3, "name": "id", "required": false, "type": "long" }
        ]});
        let appended = convert_task(data, FileFormat::Csv, Some(target.to_string()));
        for task in [chosen, appended] {
            let output = run(&SessionContext::new(), &task).await.unwrap();
            let (_, batches, _) = converted(output);
            let text = |index: usize| -> Vec<String> {
                let column = batches[0].column(index).as_string::<i32>();
                column.iter().flatten().map(str::to_string).collect()
            };
            assert_eq!(text(0), ["00123", "00456"]);
            assert_eq!(text(1), ["1.10", "2.00"]);
            let ids = batches[0].column(2).as_primitive::<Int64Type>();
            assert_eq!(ids.values(), &[1, 2]);
        }
    }

    #[tokio::test]
    async fn converts_workbooks() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![9, 4])),
                Arc::new(StringArray::from(vec!["i", "d"])),
            ],
        )
        .unwrap();
        let workbook = crate::xlsx::write_all(&schema, &[batch]).unwrap();
        let task = convert_task(&workbook, FileFormat::Xlsx, None);
        let (_, batches, rows) = converted(run(&SessionContext::new(), &task).await.unwrap());
        assert_eq!(rows, 2);
        assert_eq!(
            batches[0].column(0).as_primitive::<Int64Type>().values(),
            &[4, 9]
        );
        assert_eq!(batches[0].column(1).as_string::<i32>().value(0), "d");
    }

    #[tokio::test]
    async fn reads_compressed_overrides() {
        let task = convert_task(b"", FileFormat::Csv, None);
        let refused = run(&SessionContext::new(), &task).await;
        assert!(matches!(refused, Err(QueryError::Refused(_))));
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(&mut gzip, CSV).unwrap();
        let task = QueryTask::ConvertTabular {
            data: gzip.finish().unwrap(),
            format: FileFormat::Csv,
            compression: FileCompression::Gzip,
            sheet: None,
            has_header: true,
            target_schema_json: None,
            column_overrides: vec![ColumnOverride {
                name: "id".into(),
                iceberg_type: Some("int".into()),
                nullable: Some(false),
            }],
            sort_by: Vec::new(),
            lookup: Vec::new(),
        };
        let (schema, _, rows) = converted(run(&SessionContext::new(), &task).await.unwrap());
        assert_eq!(rows, 2);
        assert!(
            schema.contains(r#""required":true,"type":"int""#),
            "{schema}"
        );
    }

    #[tokio::test]
    async fn previews_header_only() {
        let task = QueryTask::PreviewTabular {
            data: b"sample_id,depth\n".to_vec(),
            format: FileFormat::Csv,
            compression: FileCompression::None,
            sheet: None,
            has_header: true,
            sample_rows: 5,
        };
        let output = run(&SessionContext::new(), &task).await.unwrap();
        let QueryOutput::TabularPreview {
            columns,
            row_count,
            rows,
            ..
        } = output
        else {
            panic!("no preview");
        };
        assert_eq!((row_count, rows.len()), (0, 0));
        let names: Vec<_> = columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["sample_id", "depth"]);
    }

    #[tokio::test]
    async fn converts_header_only() {
        let column = |name: &str, iceberg_type: &str, nullable| ColumnOverride {
            name: name.into(),
            iceberg_type: Some(iceberg_type.into()),
            nullable: Some(nullable),
        };
        let task = QueryTask::ConvertTabular {
            data: b"sample_id,depth\n".to_vec(),
            format: FileFormat::Csv,
            compression: FileCompression::None,
            sheet: None,
            has_header: true,
            target_schema_json: None,
            column_overrides: vec![
                column("sample_id", "string", false),
                column("depth", "long", true),
            ],
            sort_by: Vec::new(),
            lookup: Vec::new(),
        };
        let (schema, batches, rows) = converted(run(&SessionContext::new(), &task).await.unwrap());
        assert_eq!((rows, batches.len()), (0, 0));
        let schema: iceberg::spec::Schema = serde_json::from_str(&schema).unwrap();
        let fields: Vec<_> = (schema.as_struct().fields().iter())
            .map(|field| (field.name.as_str(), field.required))
            .collect();
        assert_eq!(fields, [("sample_id", true), ("depth", false)]);
        let depth = schema.field_by_name("depth").unwrap();
        assert_eq!(depth.field_type.to_string(), "long");
    }

    #[tokio::test]
    async fn keeps_file_order() {
        // The engine splits files from 10 MiB on; here it may split one of any size.
        let config = SessionConfig::new()
            .with_target_partitions(4)
            .with_repartition_file_min_size(0);
        let context = SessionContext::new_with_config(config);
        let lines: String = (0..100_000)
            .map(|id| format!("{{\"id\":{id}}}\n"))
            .collect();
        let mut task = convert_task(lines.as_bytes(), FileFormat::JsonLines, None);
        if let QueryTask::ConvertTabular { sort_by, .. } = &mut task {
            sort_by.clear();
        }
        let (_, batches, rows) = converted(run(&context, &task).await.unwrap());
        assert_eq!(rows, 100_000);
        let ids = (batches.iter()).flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        });
        let moved = ids.enumerate().find(|(row, id)| *row as i64 != *id);
        assert_eq!(moved, None, "the row and the id it holds");
    }
}
