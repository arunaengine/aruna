//! Runs one `aruna query-job` from its spec: SQL over staged inputs, ingestion into sorted
//! Parquet with Bloom filters, or compaction of a planned scan, written to the job's output.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use aruna_core::id::NodeId;
use aruna_core::query::{FileFormat, QueryError};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::TableProvider;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::parquet::schema::types::ColumnPath;
use datafusion::prelude::{DataFrame, ParquetReadOptions, SQLOptions, SessionContext};
use futures::{TryStreamExt, stream};
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::io::FileIOBuilder;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Runtime, TableIdent};
use iceberg_datafusion::IcebergStaticTableProvider;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};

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
                staged.register(table).await?;
            }
            let options = SQLOptions::new()
                .with_allow_ddl(false)
                .with_allow_dml(false)
                .with_allow_statements(false);
            let frame = context.sql_with_options(sql, options).await;
            let frame = frame.map_err(|error| QueryError::Refused(error.to_string()))?;
            let properties = WriterProperties::builder().build();
            write_frame(frame, &output, ("result", u64::MAX), properties).await
        }
        JobTask::Ingest {
            source,
            sort_by,
            lookup,
            target_bytes,
            schema,
        } => {
            staged.register(source).await?;
            let frame = context.table(source.alias.as_str()).await.map_err(failed)?;
            let order = sort_by
                .iter()
                .map(|column| datafusion::prelude::ident(column).sort(true, false));
            let frame = frame.sort(order.collect()).map_err(failed)?;
            let properties = lookup_properties(lookup);
            let naming = ("part", *target_bytes);
            let written = match schema {
                Some(schema) => {
                    let batches = table_batches(frame, schema).await?;
                    write_batches(batches, &output, naming, properties).await?
                }
                None => write_frame(frame, &output, naming, properties).await?,
            };
            let commit = CommitSpec {
                files: written.clone(),
                sort_by: sort_by.clone(),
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
            let frame = compacted(&staged, tasks, files).await?;
            let properties = WriterProperties::builder().build();
            let written =
                write_batches(frame, &output, ("part", *target_bytes), properties).await?;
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

    async fn register(&self, table: &JobTable) -> Result<(), QueryError> {
        let provider: Arc<dyn TableProvider> = match &table.source {
            JobSource::Files { indexes, format } => {
                let root = staged_url()?;
                self.context
                    .register_object_store(&root, self.inputs.clone());
                let mut urls = Vec::with_capacity(indexes.len());
                for index in indexes {
                    let input = self.input(*index)?;
                    self.present(input).await?;
                    urls.push(format!("{root}{}", input.path()));
                }
                let frame = match format {
                    FileFormat::Parquet => {
                        let options = ParquetReadOptions::new().file_extension("");
                        self.context.read_parquet(urls, options).await
                    }
                    _ => {
                        return Err(QueryError::Refused(
                            "query jobs read Parquet inputs".to_string(),
                        ));
                    }
                };
                frame.map_err(failed)?.into_view()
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

/// The batches of a planned scan, its position and equality deletes applied.
async fn compacted(
    staged: &Staged<'_>,
    tasks: &[WireTask],
    files: &HashMap<String, usize>,
) -> Result<(SchemaRef, Vec<RecordBatch>), QueryError> {
    let storage = staged.mapped(files)?;
    let io = FileIOBuilder::new(Arc::new(MappedStorageFactory::new(storage))).build();
    let tasks: Vec<_> = tasks
        .iter()
        .map(|task| task.clone().into_task())
        .collect::<Result<_, _>>()?;
    let reader = ArrowReaderBuilder::new(io, Runtime::current()).build();
    let stream = reader.read(Box::pin(stream::iter(tasks.into_iter().map(Ok))));
    let batches: Vec<RecordBatch> = stream
        .map_err(failed)?
        .stream()
        .try_collect()
        .await
        .map_err(failed)?;
    let schema = batches.first().map(RecordBatch::schema);
    let schema = schema.ok_or_else(|| QueryError::Refused("the scan reads no rows".to_string()))?;
    Ok((schema, batches))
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

/// The frame's columns in the table's order and types, as batches of the table's Arrow schema,
/// whose fields carry the Iceberg field ids a commit reads back.
async fn table_batches(
    frame: DataFrame,
    schema: &str,
) -> Result<(SchemaRef, Vec<RecordBatch>), QueryError> {
    let refused = |error: String| QueryError::Refused(error);
    let schema: iceberg::spec::Schema =
        serde_json::from_str(schema).map_err(|error| refused(error.to_string()))?;
    let arrow = iceberg::arrow::schema_to_arrow_schema(&schema).map_err(failed)?;
    let arrow = Arc::new(arrow);
    let columns = arrow.fields().iter().map(|field| {
        let column = datafusion::prelude::ident(field.name());
        datafusion::prelude::cast(column, field.data_type().clone()).alias(field.name())
    });
    let frame = frame.select(columns.collect::<Vec<_>>());
    let frame = frame.map_err(|error| refused(error.to_string()))?;
    let batches = frame.collect().await.map_err(failed)?;
    let batches = batches.into_iter().map(|batch| {
        RecordBatch::try_new(arrow.clone(), batch.columns().to_vec())
            .map_err(|error| refused(error.to_string()))
    });
    let batches = batches.collect::<Result<_, _>>()?;
    Ok((arrow, batches))
}

async fn write_frame(
    frame: DataFrame,
    output: &Arc<dyn ObjectStore>,
    naming: (&str, u64),
    properties: WriterProperties,
) -> Result<Vec<WrittenFile>, QueryError> {
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let batches = frame.collect().await.map_err(failed)?;
    write_batches((schema, batches), output, naming, properties).await
}

/// Writes the batches as Parquet files of about `target` bytes each, `<prefix>-<n>.parquet`.
async fn write_batches(
    (schema, batches): (SchemaRef, Vec<RecordBatch>),
    output: &Arc<dyn ObjectStore>,
    (prefix, target): (&str, u64),
    properties: WriterProperties,
) -> Result<Vec<WrittenFile>, QueryError> {
    let mut written = Vec::new();
    let mut batches = batches.into_iter().peekable();
    while batches.peek().is_some() {
        let properties = Some(properties.clone());
        let mut writer =
            ArrowWriter::try_new(Vec::new(), schema.clone(), properties).map_err(failed)?;
        let mut records = 0;
        for batch in batches.by_ref() {
            records += batch.num_rows() as u64;
            writer.write(&batch).map_err(failed)?;
            if (writer.bytes_written() + writer.in_progress_size()) as u64 >= target {
                break;
            }
        }
        let bytes = writer.into_inner().map_err(failed)?;
        let path = format!("{prefix}-{}.parquet", written.len());
        let size = bytes.len() as u64;
        output
            .put(&Path::from(path.as_str()), bytes.into())
            .await
            .map_err(failed)?;
        written.push(WrittenFile {
            path,
            records,
            bytes: size,
        });
    }
    Ok(written)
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
