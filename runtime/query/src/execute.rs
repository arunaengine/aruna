//! Runs one query task with DataFusion inside a worker: only the admitted files are tables, only
//! read-only statements plan, and every byte is read through the loopback S3 endpoint.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use aruna_core::query::{
    ColumnStats, FileCompression, FileFormat, FileReport, InputFile, InputTable, QueryError,
    QueryOutput, QueryTask, ResultTarget, RowGroupInfo,
};
use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::csv::reader::Format;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::ipc::convert::fb_to_schema;
use datafusion::arrow::ipc::reader::{StreamReader, read_footer_length};
use datafusion::arrow::ipc::root_as_footer;
use datafusion::common::DataFusionError;
use datafusion::datasource::file_format::DEFAULT_SCHEMA_INFER_MAX_RECORD;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::options::{ArrowReadOptions, JsonReadOptions};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::parquet::arrow::ParquetRecordBatchStreamBuilder;
use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use datafusion::parquet::arrow::async_reader::ParquetObjectReader;
use datafusion::parquet::errors::ParquetError;
use datafusion::parquet::file::metadata::RowGroupMetaData;
use datafusion::parquet::file::statistics::Statistics;
use datafusion::parquet::schema::types::{SchemaDescriptor, Type};
use datafusion::prelude::{
    CsvReadOptions, DataFrame, ParquetReadOptions, SQLOptions, SessionConfig, SessionContext,
};
use futures::StreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::io::AsyncWriteExt;
use tokio_util::io::{StreamReader as ByteReader, SyncIoBridge};

use crate::encode::{StreamEncoder, columns, failed, inline, json_lines};
use crate::frames::{WorkerLimits, WorkerReply, WorkerRequest};
use crate::pinned::PinnedStore;

/// Key characters kept as they are in an object URL; the rest is percent-encoded.
const KEY_SAFE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');
/// Files of one table whose headers are read at the same time.
const HEADER_READS: usize = 16;

fn refused(error: impl std::fmt::Display) -> QueryError {
    QueryError::Refused(error.to_string())
}

/// Runs the task of `request` and answers it.
pub async fn execute(request: &WorkerRequest) -> WorkerReply {
    run(&Worker::new(request)?, &request.task).await
}

async fn run(worker: &Worker<'_>, task: &QueryTask) -> WorkerReply {
    match task {
        QueryTask::Inspect { file, offset, rows } => worker.inspect(file, *offset, *rows).await,
        QueryTask::Sql {
            sql,
            tables,
            inline_max_bytes,
            format,
            target,
        } => {
            for table in tables {
                worker.register(table).await?;
            }
            let frame = worker.plan(sql).await?;
            match target {
                Some(target) => worker.materialize(frame, target).await,
                None => inline(frame, *format, *inline_max_bytes).await,
            }
        }
        QueryTask::CreateTable {
            request,
            location,
            table_uuid,
        } => crate::catalog::create_table(request, location, table_uuid),
        QueryTask::TableFiles {
            input,
            all_snapshots,
        } => crate::catalog::table_files(worker.store(&input.bucket)?, input, *all_snapshots).await,
        QueryTask::CommitTable {
            metadata,
            metadata_location,
            commit,
        } => crate::catalog::commit_table(metadata, metadata_location, commit),
        QueryTask::PlanJob { node_id, plan } => {
            let stores = |bucket: &str| worker.store(bucket);
            crate::plan::plan_job(&stores, *node_id, plan).await
        }
        QueryTask::FinishCommit {
            input,
            files,
            base_snapshot_id,
            replaced,
        } => {
            let store = worker.store(&input.bucket)?;
            let base = (*base_snapshot_id, replaced.as_slice());
            crate::finish::finish_commit(store, input, files, base).await
        }
        QueryTask::PreviewTabular { .. } | QueryTask::ConvertTabular { .. } => {
            crate::import::run(&worker.context, task).await
        }
    }
}

struct Worker<'a> {
    context: SessionContext,
    request: &'a WorkerRequest,
    stores: std::sync::Mutex<HashMap<String, Arc<dyn ObjectStore>>>,
    pins: AtomicUsize,
}

impl<'a> Worker<'a> {
    fn new(request: &'a WorkerRequest) -> Result<Self, QueryError> {
        let context = session(&request.limits).map_err(failed)?;
        Ok(Self {
            context,
            request,
            stores: Default::default(),
            pins: AtomicUsize::new(0),
        })
    }

    /// Binds `bucket` to `store` instead of the loopback endpoint.
    #[cfg(test)]
    fn bind(&self, bucket: &str, store: Arc<dyn ObjectStore>) {
        let url = url::Url::parse(&format!("s3://{bucket}")).unwrap();
        self.context.register_object_store(&url, store.clone());
        self.stores
            .lock()
            .unwrap()
            .insert(bucket.to_string(), store);
    }

    /// A store that reads `version` of `bucket`'s objects, registered under its own host so two
    /// versions of one key never share a URL; the host is no valid bucket name.
    fn pin(
        &self,
        bucket: &str,
        version: &str,
    ) -> Result<(String, Arc<dyn ObjectStore>), QueryError> {
        let inner = self.store(bucket)?;
        let host = format!("pinned_{}", self.pins.fetch_add(1, Ordering::Relaxed));
        let store: Arc<dyn ObjectStore> = Arc::new(PinnedStore::new(inner, version.to_string()));
        let url = url::Url::parse(&format!("s3://{host}")).map_err(refused)?;
        self.context.register_object_store(&url, store.clone());
        Ok((host, store))
    }

    /// The loopback client of `bucket`, registered with DataFusion on first use.
    fn store(&self, bucket: &str) -> Result<Arc<dyn ObjectStore>, QueryError> {
        let mut stores = self.stores.lock().map_err(failed)?;
        if let Some(store) = stores.get(bucket) {
            return Ok(store.clone());
        }
        let credential = &self.request.credential;
        let store = AmazonS3Builder::new()
            .with_endpoint(&self.request.endpoint)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_region("us-east-1")
            .with_bucket_name(bucket)
            .with_access_key_id(&credential.access_key)
            .with_secret_access_key(&credential.secret)
            .build()
            .map_err(failed)?;
        let store: Arc<dyn ObjectStore> = Arc::new(store);
        let url = url::Url::parse(&format!("s3://{bucket}")).map_err(refused)?;
        self.context.register_object_store(&url, store.clone());
        stores.insert(bucket.to_string(), store.clone());
        Ok(store)
    }

    async fn frame(&self, files: &[InputFile]) -> Result<DataFrame, QueryError> {
        let first = files
            .first()
            .ok_or_else(|| refused("a table names no file"))?;
        if (files.iter())
            .any(|file| (file.format, file.compression) != (first.format, first.compression))
        {
            return Err(refused(
                "the files of one table must share a format and compression",
            ));
        }
        let mut urls = Vec::with_capacity(files.len());
        let mut sheets = Vec::new();
        for file in files {
            let (host, store) = match file.version_id.as_ref() {
                Some(version) => self.pin(&file.bucket, version)?,
                None => (file.bucket.clone(), self.store(&file.bucket)?),
            };
            // `Path::from` would encode characters such as `[`, which names another object.
            let path = Path::parse(&file.key).map_err(failed)?;
            // A URL naming no object lists as an empty folder, so a missing input would drop
            // its rows silently; every input must be found before the query runs.
            let head = store.head(&path).await.map_err(|error| {
                QueryError::Failed(format!("`{}` could not be read: {error}", file.key))
            })?;
            if first.format == FileFormat::Xlsx {
                sheets.push(read_sheet(&store, &path, head.size).await?);
            }
            urls.push(object_url(&host, &file.key));
        }
        if first.format == FileFormat::Xlsx {
            return crate::import::sheets_frame(&self.context, sheets);
        }
        let format = (first.format, first.compression, true);
        read_files(
            &self.context,
            urls,
            format,
            (DEFAULT_SCHEMA_INFER_MAX_RECORD, &[], |names| names),
        )
        .await
    }

    async fn register(&self, table: &InputTable) -> Result<(), QueryError> {
        let provider = match &table.iceberg {
            Some(input) => crate::catalog::provider(self.store(&input.bucket)?, input).await?,
            None => self.frame(&table.files).await?.into_view(),
        };
        self.context
            .register_table(table.alias.as_str(), provider)
            .map_err(refused)?;
        Ok(())
    }

    /// Plans one statement; DDL, DML, `SET`-like statements and URL tables are refused.
    async fn plan(&self, sql: &str) -> Result<DataFrame, QueryError> {
        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        self.context
            .sql_with_options(sql, options)
            .await
            .map_err(refused)
    }

    async fn inspect(&self, file: &InputFile, offset: u64, rows: u64) -> WorkerReply {
        keep_order(&self.context);
        let frame = self.frame(std::slice::from_ref(file)).await?;
        let columns = columns(frame.schema().as_arrow());
        self.context
            .register_table("inspected", frame.into_view())
            .map_err(failed)?;
        let sample = format!("SELECT * FROM inspected LIMIT {rows} OFFSET {offset}");
        let frame = self.context.sql(&sample).await.map_err(failed)?;
        let batches = frame.collect().await.map_err(failed)?;
        let mut sample = Vec::new();
        for batch in &batches {
            for line in json_lines(batch)? {
                sample.push(serde_json::from_slice(&line).map_err(failed)?);
            }
        }
        let (row_count, row_groups) = match file.format {
            FileFormat::Parquet => self.parquet_stats(file).await?,
            _ => (None, Vec::new()),
        };
        Ok(QueryOutput::Inspected(FileReport {
            format: file.format,
            compression: file.compression,
            columns,
            row_count,
            row_groups,
            rows: sample,
        }))
    }

    async fn parquet_stats(
        &self,
        file: &InputFile,
    ) -> Result<(Option<u64>, Vec<RowGroupInfo>), QueryError> {
        let store = match file.version_id.as_ref() {
            Some(version) => self.pin(&file.bucket, version)?.1,
            None => self.store(&file.bucket)?,
        };
        let path = Path::parse(&file.key).map_err(failed)?;
        let reader = ParquetObjectReader::new(store, path);
        let builder = ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .map_err(failed)?;
        let metadata = builder.metadata();
        let rows = u64::try_from(metadata.file_metadata().num_rows()).ok();
        let groups = metadata.row_groups();
        let bounds = text_bounds(builder.schema(), builder.parquet_schema(), groups);
        let bounds = bounds.map_err(failed)?;
        let groups = (groups.iter().enumerate())
            .map(|(row, group)| RowGroupInfo {
                rows: u64::try_from(group.num_rows()).unwrap_or_default(),
                bytes: u64::try_from(group.total_byte_size()).unwrap_or_default(),
                columns: (group.columns().iter().zip(&bounds))
                    .map(|(column, (mins, maxes))| {
                        let stats = column.statistics();
                        ColumnStats {
                            column: column.column_path().string(),
                            null_count: stats.and_then(Statistics::null_count_opt),
                            min: mins.as_ref().and_then(|mins| mins[row].clone()),
                            max: maxes.as_ref().and_then(|maxes| maxes[row].clone()),
                        }
                    })
                    .collect(),
            })
            .collect();
        Ok((rows, groups))
    }

    /// Writes every row to the target key in one create request; the node checks the key is new.
    async fn materialize(&self, frame: DataFrame, target: &ResultTarget) -> WorkerReply {
        let store = self.store(&target.bucket)?;
        let schema = Arc::new(frame.schema().as_arrow().clone());
        let mut stream = frame.execute_stream().await.map_err(failed)?;
        let mut encoder = StreamEncoder::new(&schema, target.format)?;
        // Small results go up in one request, large ones as a multipart upload; both are fenced.
        let path = Path::parse(&target.key).map_err(failed)?;
        let mut upload = BufWriter::new(store, path);
        let (mut row_count, mut size) = (0u64, 0u64);
        let streamed: Result<(), QueryError> = async {
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(failed)?;
                row_count += batch.num_rows() as u64;
                let bytes = encoder.write(&batch)?;
                size += bytes.len() as u64;
                upload.write_all(&bytes).await.map_err(upload_error)?;
            }
            let bytes = encoder.finish()?;
            size += bytes.len() as u64;
            upload.write_all(&bytes).await.map_err(upload_error)
        }
        .await;
        if let Err(error) = streamed {
            // An unfinished multipart upload is aborted, so no part outlives the query.
            if let Err(abort) = upload.abort().await {
                tracing::warn!(error = %abort, "An unfinished query result upload stays for the sweep");
            }
            return Err(error);
        }
        // A refused completion leaves its upload to the stale upload sweep.
        upload.shutdown().await.map_err(upload_error)?;
        Ok(QueryOutput::Stored {
            bucket: target.bucket.clone(),
            key: target.key.clone(),
            row_count,
            bytes: size,
        })
    }
}

/// Has `context` read each file in one piece: the parts of a split file arrive in any order.
pub(crate) fn keep_order(context: &SessionContext) {
    let state = context.state_ref();
    let mut state = state.write();
    let options = state.config_mut().options_mut();
    options.optimizer.repartition_file_scans = false;
}

/// The names a caller knows the columns of a file by, from those in its header.
type Naming = fn(Vec<String>) -> Vec<String>;

/// The rows of the files at `urls`, all of one format but XLSX. The first `sample` records of
/// the first file give a text format its types; CSV and TSV columns in `text` stay text.
pub(crate) async fn read_files(
    context: &SessionContext,
    urls: Vec<String>,
    (format, compression, has_header): (FileFormat, FileCompression, bool),
    (sample, text, naming): (usize, &[String], Naming),
) -> Result<DataFrame, QueryError> {
    let compression = match compression {
        FileCompression::None => FileCompressionType::UNCOMPRESSED,
        FileCompression::Gzip => FileCompressionType::GZIP,
        FileCompression::Zstd => FileCompressionType::ZSTD,
    };
    let frame = match format {
        FileFormat::Parquet => {
            let options = ParquetReadOptions::new().file_extension("");
            context.read_parquet(urls, options).await
        }
        FileFormat::Csv | FileFormat::Tsv => {
            let delimiter = if format == FileFormat::Tsv {
                b'\t'
            } else {
                b','
            };
            // Without `newlines_in_values` a large file is cut at line ends, also inside a cell.
            let options = CsvReadOptions::new()
                .delimiter(delimiter)
                .has_header(has_header)
                .schema_infer_max_records(sample)
                .newlines_in_values(true)
                .file_extension("");
            let options = options.file_compression_type(compression);
            check_headers(context, &urls, &options).await?;
            let (mut schema, mut more) = (Schema::empty(), false);
            for (index, url) in urls.iter().enumerate() {
                let (found, rows) = csv_schema(context, url, &options).await?;
                if rows > 0 || schema.fields().is_empty() {
                    schema = found;
                }
                if rows > 0 {
                    more = rows == sample || index + 1 < urls.len();
                    break;
                }
            }
            let schema = text_schema(&schema, (text, naming), more);
            context.read_csv(urls, options.schema(&schema)).await
        }
        FileFormat::JsonLines => {
            let options = JsonReadOptions::default()
                .schema_infer_max_records(sample)
                .file_extension("");
            let options = options.file_compression_type(compression);
            context.read_json(urls, options).await
        }
        FileFormat::ArrowIpc => {
            let first = urls
                .first()
                .ok_or_else(|| refused("a table names no file"))?;
            let schema = ipc_schema(context, first).await?;
            let options = ArrowReadOptions {
                file_extension: "",
                schema: Some(&schema),
                ..Default::default()
            };
            context.read_arrow(urls, options).await
        }
        FileFormat::Xlsx => return Err(refused("an XLSX file is read as a workbook")),
    };
    frame.map_err(failed)
}

/// Refuses text files whose header differs from the first one's: cells are read by position, so
/// a column at another place would pass for the wrong one.
async fn check_headers(
    context: &SessionContext,
    urls: &[String],
    options: &CsvReadOptions<'_>,
) -> Result<(), QueryError> {
    if urls.len() < 2 {
        return Ok(());
    }
    let headers = futures::stream::iter(urls).map(|url| async move {
        let options = options.clone().schema_infer_max_records(0);
        let (file, _) = csv_schema(context, url, &options).await?;
        let fields = file.fields().iter();
        let names: Vec<_> = fields.map(|field| field.name().clone()).collect();
        Ok::<_, QueryError>((url, names))
    });
    let mut headers = headers.buffered(HEADER_READS);
    let mut first = None;
    while let Some(header) = headers.next().await.transpose()? {
        let (url, names) = header;
        // An empty file has no header, and no row that could be misread.
        if !names.is_empty() && *first.get_or_insert_with(|| names.clone()) != names {
            return Err(refused(format!(
                "`{url}` has another header than the files before it; the CSV or TSV files of \
                 one table must share their column names and order"
            )));
        }
    }
    Ok(())
}

/// The schema of the CSV file at `url` and the rows read for it, by one reader: DataFusion would
/// cut the file into pieces for this, also at line ends inside a cell.
async fn csv_schema(
    context: &SessionContext,
    url: &str,
    options: &CsvReadOptions<'_>,
) -> Result<(Schema, usize), QueryError> {
    let url = ListingTableUrl::parse(url).map_err(failed)?;
    let store = context.runtime_env().object_store(&url).map_err(failed)?;
    let read = store.get(url.prefix()).await.map_err(failed)?;
    if read.meta.size == 0 {
        return Ok((Schema::empty(), 0));
    }
    let bytes = (read.into_stream()).map(|part| part.map_err(DataFusionError::from));
    let bytes = (options.file_compression_type).convert_stream(bytes.boxed());
    let reader = SyncIoBridge::new(ByteReader::new(bytes.map_err(failed)?));
    let format = Format::default().with_delimiter(options.delimiter);
    let format = format.with_header(options.has_header);
    let records = Some(options.schema_infer_max_records);
    let found = tokio::task::spawn_blocking(move || format.infer_schema(reader, records));
    let found = found.await.map_err(failed)?;
    let unreadable = |error| QueryError::Failed(format!("`{}`: {error}", url.prefix()));
    found.map_err(unreadable)
}

/// `found` with the `text` columns, named by `naming`, as text, and while `more` rows may follow
/// also every one without a value so far: the null type reads each row as empty.
fn text_schema(found: &Schema, (text, naming): (&[String], Naming), more: bool) -> Schema {
    let names = found.fields().iter().map(|field| field.name().clone());
    let names = naming(names.collect());
    let fields = found.fields().iter().zip(names).map(|(field, name)| {
        let field = field.as_ref().clone();
        match (more && field.data_type().is_null()) || text.contains(&name) {
            true => field.with_data_type(DataType::Utf8),
            false => field,
        }
    });
    Schema::new(fields.collect::<Vec<_>>())
}

/// The schema of the Arrow IPC file or stream at `url`: DataFusion assumes eight bytes after
/// the file magic, but writers pad it to their alignment, so it is read from the footer here.
async fn ipc_schema(context: &SessionContext, url: &str) -> Result<Schema, QueryError> {
    let url = url::Url::parse(url).map_err(failed)?;
    let base = ObjectStoreUrl::parse(&url[..url::Position::BeforePath]).map_err(failed)?;
    let store = context.runtime_env().object_store(&base).map_err(failed)?;
    let path = Path::from_url_path(url.path()).map_err(failed)?;
    let suffix = |length: u64| GetOptions {
        range: Some(GetRange::Suffix(length)),
        ..Default::default()
    };
    let unreadable = |error: &dyn std::fmt::Display| {
        QueryError::Failed(format!("`{path}` is no Arrow IPC file: {error}"))
    };
    let read = store.get_opts(&path, suffix(10)).await.map_err(failed)?;
    let tail = read.bytes().await.map_err(failed)?;
    let footer = <[u8; 10]>::try_from(tail.as_ref()).ok();
    if let Some(length) = footer.and_then(|tail| read_footer_length(tail).ok()) {
        let read = store.get_opts(&path, suffix(10 + length as u64)).await;
        let footer = read.map_err(failed)?.bytes().await.map_err(failed)?;
        let footer = root_as_footer(&footer[..length]).map_err(|e| unreadable(&e))?;
        let schema = footer.schema().ok_or_else(|| unreadable(&"no schema"))?;
        return Ok(fb_to_schema(schema));
    }
    // A stream has no footer; its first message is the schema.
    let bytes = store.get(&path).await.map_err(failed)?.bytes().await;
    let reader = StreamReader::try_new(std::io::Cursor::new(bytes.map_err(failed)?), None);
    Ok(reader
        .map_err(|e| unreadable(&e))?
        .schema()
        .as_ref()
        .clone())
}

/// The first sheet with cells of the workbook at `path`, its first row naming the columns.
async fn read_sheet(
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    size: u64,
) -> Result<datafusion::arrow::array::RecordBatch, QueryError> {
    if size > crate::xlsx::MAX_BYTES {
        return Err(refused(format!(
            "`{path}` is larger than the {} byte XLSX read limit",
            crate::xlsx::MAX_BYTES
        )));
    }
    let read = store.get(path).await.map_err(failed)?;
    let bytes = read.bytes().await.map_err(failed)?;
    Ok(crate::xlsx::read(&bytes, None, true)?.batch)
}

/// A refused result write is the key's history or a closed intent, not a failed query.
fn upload_error(error: std::io::Error) -> QueryError {
    let refused = (error.get_ref())
        .and_then(|inner| inner.downcast_ref::<object_store::Error>())
        .is_some_and(|inner| matches!(inner, object_store::Error::Precondition { .. }));
    match refused {
        true => QueryError::Taken(error.to_string()),
        false => failed(error),
    }
}

fn session(limits: &WorkerLimits) -> Result<SessionContext, DataFusionError> {
    let pool = usize::try_from(limits.memory_bytes).unwrap_or(usize::MAX);
    let spill = DiskManagerBuilder::default()
        .with_mode(DiskManagerMode::Directories(vec![PathBuf::from(
            &limits.spill_dir,
        )]))
        .with_max_temp_directory_size(limits.spill_bytes);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(pool)))
        .with_disk_manager_builder(spill)
        .build_arc()?;
    Ok(SessionContext::new_with_config_rt(
        SessionConfig::new(),
        runtime,
    ))
}

/// The object URL of `key` below `host`, a bucket or a pinned version's own store.
fn object_url(host: &str, key: &str) -> String {
    let segments = key
        .split('/')
        .map(|segment| utf8_percent_encode(segment, KEY_SAFE).to_string());
    format!("s3://{host}/{}", segments.collect::<Vec<_>>().join("/"))
}

/// One bound of a column as text by row group, where its type has a text form.
type Bounds = Option<Vec<Option<String>>>;

/// The minimum and maximum of each leaf column in the form of its Arrow type, as in the rows.
fn text_bounds(
    schema: &Schema,
    parquet: &SchemaDescriptor,
    groups: &[RowGroupMetaData],
) -> Result<Vec<(Bounds, Bounds)>, ParquetError> {
    // The converter finds only top-level columns by name, so each leaf becomes one of its own.
    let mut leaves = Vec::new();
    schema.fields().filter_leaves(|index, field| {
        leaves.push(field.as_ref().clone().with_name(index.to_string()));
        true
    });
    let schema = Schema::new(leaves);
    let leaves = parquet.columns().iter().map(|leaf| leaf.self_type_ptr());
    let root = Type::group_type_builder("leaves").with_fields(leaves.collect());
    let parquet = SchemaDescriptor::new(Arc::new(root.build()?));
    let text = |values: Result<ArrayRef, ParquetError>| {
        let values = cast(&values.ok()?, &DataType::Utf8).ok()?;
        let values = values.as_string::<i32>().iter();
        Some(values.map(|value| value.map(str::to_string)).collect())
    };
    (schema.fields().iter())
        .map(|leaf| {
            let bounds = StatisticsConverter::try_new(leaf.name(), &schema, &parquet)?;
            let maxes = bounds.row_group_maxes(groups);
            Ok((text(bounds.row_group_mins(groups)), text(maxes)))
        })
        .collect()
}

#[cfg(test)]
#[path = "execute_tests.rs"]
mod tests;
