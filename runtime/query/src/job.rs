//! Runs one `aruna query-job` from its spec: SQL over staged inputs, ingestion into sorted
//! Parquet with Bloom filters, or compaction of a planned scan, written to the job's output.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use aruna_core::id::NodeId;
use aruna_core::query::{FileCompression, FileFormat, QueryError};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::TableProvider;
use datafusion::datasource::file_format::DEFAULT_SCHEMA_INFER_MAX_RECORD;
use datafusion::parquet::arrow::AsyncArrowWriter;
use datafusion::parquet::arrow::async_writer::ParquetObjectWriter;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::parquet::schema::types::ColumnPath;
use datafusion::prelude::{DataFrame, SQLOptions, SessionContext};
use futures::{StreamExt, TryStreamExt, stream};
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::io::FileIOBuilder;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Runtime, TableIdent};
use iceberg_datafusion::IcebergStaticTableProvider;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};

use crate::import::{fit, holds_fractions};
use crate::mapped::{MappedStorage, MappedStorageFactory};
use crate::wire::WireTask;

/// The version a job spec is written for; a worker image of another version refuses it.
pub const JOB_PROTOCOL: u32 = 1;
/// The commit spec an ingest or compaction leaves beside its files.
pub const COMMIT_SPEC: &str = "commit-spec.json";

/// One captured input, staged at `query/f{index}` of the job's input store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedInput {
    pub index: usize,
    pub source_node_id: NodeId,
    pub bucket: String,
    pub key: String,
    pub version_id: Option<String>,
}

impl StagedInput {
    pub fn path(&self) -> String {
        format!("query/f{}", self.index)
    }
}

/// A table name and what it reads: staged plain files by index, or one Iceberg snapshot.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobTable {
    pub alias: String,
    pub source: JobSource,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum JobSource {
    /// Plain files in one format; each index is its own input, never a shared key.
    Files {
        indexes: Vec<usize>,
        format: FileFormat,
        /// How text files are compressed; columnar files compress inside.
        #[serde(default)]
        compression: FileCompression,
    },
    /// An Iceberg snapshot; `files` maps every location it reaches to a staged input index.
    Iceberg {
        metadata_location: String,
        snapshot_id: Option<i64>,
        files: HashMap<String, usize>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum JobTask {
    /// One read-only statement, its rows written as one Parquet file.
    Sql { sql: String, tables: Vec<JobTable> },
    /// The rows of `source` sorted by `sort_by`, with Bloom filters on the `lookup` columns.
    Ingest {
        source: JobTable,
        sort_by: Vec<String>,
        lookup: Vec<String>,
        target_bytes: u64,
        /// The target table's Iceberg schema as JSON; its columns, types and field ids are
        /// what the files are written with.
        #[serde(default)]
        schema: Option<String>,
    },
    /// The rows a planned scan reads, deletes applied, rewritten into target-sized files.
    Compact {
        tasks: Vec<WireTask>,
        files: HashMap<String, usize>,
        target_bytes: u64,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobSpec {
    pub protocol: u32,
    pub inputs: Vec<StagedInput>,
    pub task: JobTask,
}

/// One written file of a job's output.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WrittenFile {
    pub path: String,
    pub records: u64,
    pub bytes: u64,
}

/// What an ingest or compaction leaves for the node's finish commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitSpec {
    pub files: Vec<WrittenFile>,
    pub sort_by: Vec<String>,
    pub lookup: Vec<String>,
}

fn failed(error: impl std::fmt::Display) -> QueryError {
    QueryError::Failed(error.to_string())
}

/// Runs `spec` reading inputs from `inputs` and writing to `output`, both object stores: a
/// folder of the job's container or the job's own buckets.
pub async fn run_job(
    spec: &JobSpec,
    inputs: Arc<dyn ObjectStore>,
    output: Arc<dyn ObjectStore>,
) -> Result<Vec<WrittenFile>, QueryError> {
    if spec.protocol != JOB_PROTOCOL {
        return Err(QueryError::Refused(format!(
            "the job spec is protocol {}, this worker runs {JOB_PROTOCOL}",
            spec.protocol
        )));
    }
    let context = SessionContext::new();
    let staged = Staged {
        inputs,
        spec,
        context: &context,
    };
    match &spec.task {
        JobTask::Sql { sql, tables } => {
            for table in tables {
                staged.register(table, &[]).await?;
            }
            let options = SQLOptions::new()
                .with_allow_ddl(false)
                .with_allow_dml(false)
                .with_allow_statements(false);
            let frame = context.sql_with_options(sql, options).await;
            let frame = frame.map_err(|error| QueryError::Refused(error.to_string()))?;
            let properties = WriterProperties::builder().build();
            let (schema, batches) = frame_stream(frame).await?;
            // An empty batch at the end opens the result file of a query without rows.
            let empty = schema.clone().map(RecordBatch::new_empty).map(Ok);
            let batches = Box::pin(batches.chain(stream::iter(empty)));
            write_stream((schema, batches), &output, ("result", u64::MAX), properties).await
        }
        JobTask::Ingest {
            source,
            sort_by,
            lookup,
            target_bytes,
            schema,
        } => {
            let text = schema.as_deref().map(crate::import::text_columns);
            let text = text.transpose()?.unwrap_or_default();
            staged.register(source, &text).await?;
            let frame = context.table(source.alias.as_str()).await.map_err(failed)?;
            let mut seen = std::collections::HashSet::new();
            let sort_by: Vec<_> = sort_by
                .iter()
                .filter(|column| seen.insert(*column))
                .cloned()
                .collect();
            let frame = if sort_by.is_empty() {
                frame
            } else {
                let order = sort_by
                    .iter()
                    .map(|column| datafusion::prelude::ident(column).sort(true, false));
                frame.sort(order.collect()).map_err(failed)?
            };
            let properties = lookup_properties(lookup);
            let naming = ("part", *target_bytes);
            let batches = match schema {
                Some(schema) => table_stream(frame, schema).await?,
                None => frame_stream(frame).await?,
            };
            let written = write_stream(batches, &output, naming, properties).await?;
            let commit = CommitSpec {
                files: written.clone(),
                sort_by,
                lookup: lookup.clone(),
            };
            put_json(&output, COMMIT_SPEC, &commit).await?;
            Ok(written)
        }
        JobTask::Compact {
            tasks,
            files,
            target_bytes,
        } => {
            let batches = compacted(&staged, tasks, files).await?;
            let properties = WriterProperties::builder().build();
            let naming = ("part", *target_bytes);
            let written = write_stream(batches, &output, naming, properties).await?;
            if written.is_empty() {
                return Err(QueryError::Refused("the scan reads no rows".to_string()));
            }
            let commit = CommitSpec {
                files: written.clone(),
                sort_by: Vec::new(),
                lookup: Vec::new(),
            };
            put_json(&output, COMMIT_SPEC, &commit).await?;
            Ok(written)
        }
    }
}

struct Staged<'a> {
    inputs: Arc<dyn ObjectStore>,
    spec: &'a JobSpec,
    context: &'a SessionContext,
}

impl Staged<'_> {
    fn input(&self, index: usize) -> Result<&StagedInput, QueryError> {
        let input = self.spec.inputs.iter().find(|input| input.index == index);
        input.ok_or_else(|| QueryError::Refused(format!("the job names no input {index}")))
    }

    /// The staged path of every location, each refused unless it names an input of the job.
    fn mapped(&self, files: &HashMap<String, usize>) -> Result<MappedStorage, QueryError> {
        let mut map = HashMap::with_capacity(files.len());
        for (location, index) in files {
            map.insert(location.clone(), self.input(*index)?.path());
        }
        Ok(MappedStorage::new(map, self.inputs.clone()))
    }

    /// An input staged no more is a plan whose inputs were purged meanwhile.
    async fn present(&self, input: &StagedInput) -> Result<(), QueryError> {
        match self.inputs.head(&Path::from(input.path())).await {
            Ok(_) => Ok(()),
            Err(error) => Err(QueryError::Failed(format!(
                "stale query plan: input {} ({}/{}) is gone: {error}",
                input.index, input.bucket, input.key
            ))),
        }
    }

    /// The first sheet with cells of a staged workbook.
    async fn sheet(&self, input: &StagedInput) -> Result<RecordBatch, QueryError> {
        let path = Path::from(input.path());
        let read = self.inputs.get(&path).await.map_err(failed)?;
        if read.meta.size > crate::xlsx::MAX_BYTES {
            return Err(QueryError::Refused(format!(
                "input {} is larger than the {} byte XLSX read limit",
                input.index,
                crate::xlsx::MAX_BYTES
            )));
        }
        let bytes = read.bytes().await.map_err(failed)?;
        Ok(crate::xlsx::read(&bytes, None, true)?.batch)
    }

    /// Registers `table`, the `text` columns of its CSV or TSV files read as text.
    async fn register(&self, table: &JobTable, text: &[String]) -> Result<(), QueryError> {
        let provider: Arc<dyn TableProvider> = match &table.source {
            JobSource::Files {
                indexes,
                format,
                compression,
            } => {
                let root = staged_url()?;
                self.context
                    .register_object_store(&root, self.inputs.clone());
                let mut urls = Vec::with_capacity(indexes.len());
                let mut sheets = Vec::new();
                for index in indexes {
                    let input = self.input(*index)?;
                    self.present(input).await?;
                    if *format == FileFormat::Xlsx {
                        sheets.push(self.sheet(input).await?);
                    }
                    urls.push(format!("{root}{}", input.path()));
                }
                let frame = match format {
                    FileFormat::Xlsx => crate::import::sheets_frame(self.context, sheets)?,
                    format => {
                        let read = (*format, *compression, true);
                        let columns = (
                            DEFAULT_SCHEMA_INFER_MAX_RECORD,
                            text,
                            (|names| names) as fn(_) -> _,
                        );
                        crate::execute::read_files(self.context, urls, read, columns).await?
                    }
                };
                frame.into_view()
            }
            JobSource::Iceberg {
                metadata_location,
                snapshot_id,
                files,
            } => {
                for index in files.values() {
                    self.present(self.input(*index)?).await?;
                }
                let table = self.table(metadata_location, files).await?;
                let provider = match snapshot_id {
                    Some(id) => {
                        IcebergStaticTableProvider::try_new_from_table_snapshot(table, *id).await
                    }
                    None => IcebergStaticTableProvider::try_new_from_table(table).await,
                };
                Arc::new(provider.map_err(failed)?)
            }
        };
        let registered = self.context.register_table(table.alias.as_str(), provider);
        registered.map_err(failed).map(drop)
    }

    /// The table at `metadata_location`, every file it reaches read from its staged input.
    async fn table(
        &self,
        metadata_location: &str,
        files: &HashMap<String, usize>,
    ) -> Result<Table, QueryError> {
        let storage = self.mapped(files)?;
        let io = FileIOBuilder::new(Arc::new(MappedStorageFactory::new(storage))).build();
        let bytes = io
            .new_input(metadata_location)
            .map_err(failed)?
            .read()
            .await;
        let metadata: TableMetadata =
            serde_json::from_slice(&bytes.map_err(failed)?).map_err(failed)?;
        let table = Table::builder().metadata(metadata).file_io(io);
        let table = table.metadata_location(metadata_location.to_string());
        let ident = TableIdent::from_strs(["job", "table"]).map_err(failed)?;
        let table = table
            .identifier(ident)
            .readonly(true)
            .runtime(Runtime::current());
        table.build().map_err(failed)
    }
}

/// The URL the staged inputs are registered under; no bucket of a node takes this name.
fn staged_url() -> Result<url::Url, QueryError> {
    url::Url::parse("s3://staged-inputs/").map_err(failed)
}

/// The batches of a planned scan as they are read, its position and equality deletes applied.
async fn compacted(
    staged: &Staged<'_>,
    tasks: &[WireTask],
    files: &HashMap<String, usize>,
) -> Result<Batches, QueryError> {
    let storage = staged.mapped(files)?;
    let io = FileIOBuilder::new(Arc::new(MappedStorageFactory::new(storage))).build();
    let tasks: Vec<_> = tasks
        .iter()
        .map(|task| task.clone().into_task())
        .collect::<Result<_, _>>()?;
    let reader = ArrowReaderBuilder::new(io, Runtime::current()).build();
    let stream = reader.read(Box::pin(stream::iter(tasks.into_iter().map(Ok))));
    let batches = stream.map_err(failed)?.stream().map_err(failed);
    Ok((None, Box::pin(batches)))
}

/// Page statistics everywhere and Bloom filters on the exact-lookup columns.
pub fn lookup_properties(lookup: &[String]) -> WriterProperties {
    let mut properties = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(64 * 1024));
    for column in lookup {
        let path = ColumnPath::from(column.as_str());
        properties = properties.set_column_bloom_filter_enabled(path, true);
    }
    properties.build()
}

/// The batches of a written job, as they are computed, and their schema when it is known
/// before the first batch.
type Batches = (
    Option<SchemaRef>,
    std::pin::Pin<Box<dyn futures::Stream<Item = Result<RecordBatch, QueryError>> + Send>>,
);

/// Bytes a written file is uploaded in, so no file is held in memory whole.
const UPLOAD_CHUNK: usize = 8 << 20;

async fn frame_stream(frame: DataFrame) -> Result<Batches, QueryError> {
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let stream = frame.execute_stream().await.map_err(failed)?;
    Ok((Some(schema), Box::pin(stream.map_err(failed))))
}

/// The frame's columns in the table's order and types, as batches of the table's Arrow schema,
/// whose fields carry the Iceberg field ids a commit reads back.
async fn table_stream(frame: DataFrame, schema: &str) -> Result<Batches, QueryError> {
    let refused = |error: String| QueryError::Refused(error);
    let schema: iceberg::spec::Schema =
        serde_json::from_str(schema).map_err(|error| refused(error.to_string()))?;
    let arrow = iceberg::arrow::schema_to_arrow_schema(&schema).map_err(failed)?;
    let arrow = Arc::new(arrow);
    let columns = arrow.fields().iter().map(|field| {
        let column = datafusion::prelude::ident(field.name());
        // `fit` casts these itself, because a cast here would cut fractions off without an error.
        let read = frame.schema().field_with_unqualified_name(field.name());
        if field.data_type().is_integer()
            && read.is_ok_and(|read| holds_fractions(read.data_type()))
        {
            return column;
        }
        datafusion::prelude::cast(column, field.data_type().clone()).alias(field.name())
    });
    let columns: Vec<_> = columns.collect();
    let frame = frame.select(columns);
    let frame = frame.map_err(|error| refused(error.to_string()))?;
    let stream = frame.execute_stream().await.map_err(failed)?;
    let fitted = arrow.clone();
    let batches = stream
        .map_err(failed)
        .and_then(move |batch| std::future::ready(fit(&batch, &fitted)));
    Ok((Some(arrow), Box::pin(batches)))
}

/// Writes the batches as they arrive as Parquet files of about `target` bytes each,
/// `<prefix>-<n>.parquet`, each uploaded in parts while it is written.
async fn write_stream(
    batches: Batches,
    output: &Arc<dyn ObjectStore>,
    naming: (&str, u64),
    properties: WriterProperties,
) -> Result<Vec<WrittenFile>, QueryError> {
    write_parts(batches, output, naming, (properties, UPLOAD_CHUNK)).await
}

type OpenFile = (AsyncArrowWriter<ParquetObjectWriter>, String, u64);

async fn write_parts(
    (schema, mut batches): Batches,
    output: &Arc<dyn ObjectStore>,
    (prefix, target): (&str, u64),
    (properties, chunk): (WriterProperties, usize),
) -> Result<Vec<WrittenFile>, QueryError> {
    let mut written = Vec::new();
    let mut open: Option<OpenFile> = None;
    while let Some(batch) = batches.try_next().await? {
        let full = {
            let (writer, _, records) = match &mut open {
                Some(open) => open,
                None => {
                    let path = format!("{prefix}-{}.parquet", written.len());
                    let target = Path::from(path.as_str());
                    let upload = BufWriter::with_capacity(output.clone(), target, chunk);
                    let upload = ParquetObjectWriter::from_buf_writer(upload);
                    let schema = schema.clone().unwrap_or_else(|| batch.schema());
                    let properties = Some(properties.clone());
                    let writer = AsyncArrowWriter::try_new(upload, schema, properties);
                    open.insert((writer.map_err(failed)?, path, 0))
                }
            };
            *records += batch.num_rows() as u64;
            writer.write(&batch).await.map_err(failed)?;
            (writer.bytes_written() + writer.in_progress_size()) as u64 >= target
        };
        if full && let Some(file) = open.take() {
            written.push(closed(file, output).await?);
        }
    }
    if let Some(file) = open.take() {
        written.push(closed(file, output).await?);
    }
    Ok(written)
}

/// Finishes the upload of one file and answers what it holds.
async fn closed(
    (writer, path, records): OpenFile,
    output: &Arc<dyn ObjectStore>,
) -> Result<WrittenFile, QueryError> {
    writer.close().await.map_err(failed)?;
    let stored = output
        .head(&Path::from(path.as_str()))
        .await
        .map_err(failed)?;
    Ok(WrittenFile {
        path,
        records,
        bytes: stored.size,
    })
}

async fn put_json<T: Serialize>(
    output: &Arc<dyn ObjectStore>,
    path: &str,
    value: &T,
) -> Result<(), QueryError> {
    let bytes = serde_json::to_vec(value).map_err(failed)?;
    output
        .put(&Path::from(path), bytes.into())
        .await
        .map_err(failed)
        .map(drop)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Decimal128Array, Float64Array, Int64Array};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test]
    async fn refuses_cut_fractions() {
        // A column of whole numbers takes no fraction, and no float that may have been rounded.
        let target = r#"{"type":"struct","schema-id":0,"fields":[
            {"id":1,"name":"id","required":false,"type":"long"}]}"#;
        let floats = |values: Vec<f64>| Arc::new(Float64Array::from(values)) as ArrayRef;
        let decimals = |scale, value: i128| {
            let decimals = Decimal128Array::from(vec![7 * 10_i128.pow(scale), value]);
            Arc::new(decimals.with_precision_and_scale(38, scale as i8).unwrap()) as ArrayRef
        };
        let encoded = |value: f64| {
            let encoded = DataType::Dictionary(DataType::Int32.into(), DataType::Float64.into());
            cast(&floats(vec![7.0, value]), &encoded).unwrap()
        };
        let one = 10_i128.pow(18);
        for (column, fits) in [
            (floats(vec![7.0, -0.0]), true),
            (floats(vec![7.0, 1.5]), false),
            (floats(vec![9_007_199_254_740_992.0]), false),
            (decimals(2, 200), true),
            (decimals(2, 150), false),
            // A float would round the first one to 1 and give the second one a fraction.
            (decimals(18, one - 1), false),
            (decimals(18, 3001 * one), true),
            (decimals(2, 9_007_199_254_740_993 * 100), true),
            (encoded(2.0), true),
            (encoded(1.5), false),
        ] {
            let read = format!("{column:?}");
            let batch = RecordBatch::try_from_iter([("id", column)]).unwrap();
            let frame = SessionContext::new().read_batch(batch).unwrap();
            let (_, batches) = table_stream(frame, target).await.unwrap();
            let batches = batches.try_collect::<Vec<_>>().await;
            let types = batches.map(|batches| batches[0].schema().field(0).data_type().clone());
            assert_eq!(types.ok(), fits.then_some(DataType::Int64), "{read}");
        }
    }

    #[tokio::test]
    async fn streams_rotating_files() {
        // Batches are written as they come, in upload parts smaller than a file, and a file ends
        // once it reaches the target size; every row lands in exactly one file.
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batches: Vec<Result<RecordBatch, QueryError>> = (0..40)
            .map(|start| {
                let ids: ArrayRef =
                    Arc::new(Int64Array::from_iter_values(start * 500..(start + 1) * 500));
                Ok(RecordBatch::try_new(schema.clone(), vec![ids]).unwrap())
            })
            .collect();
        let stream: Batches = (Some(schema), Box::pin(stream::iter(batches)));
        let output: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1_000))
            .build();
        let written = write_parts(stream, &output, ("part", 16 << 10), (properties, 4 << 10));
        let written = written.await.unwrap();
        assert!(written.len() > 1, "{written:?}");
        assert_eq!(written.iter().map(|file| file.records).sum::<u64>(), 20_000);
        for file in &written {
            let bytes = output.get(&Path::from(file.path.as_str())).await.unwrap();
            let bytes = bytes.bytes().await.unwrap();
            assert_eq!(bytes.len() as u64, file.bytes);
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            let rows: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
            assert_eq!(rows as u64, file.records);
        }
    }
}
