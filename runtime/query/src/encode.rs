//! Encodes query answers: whole results in a stored format, and inline rows under a byte cap
//! that is decided before the node sends a header.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};

use aruna_core::query::{ColumnInfo, QueryError, QueryOutput, ResultFormat};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::prelude::DataFrame;
use futures::StreamExt;

use crate::frames::WorkerReply;

pub(crate) fn failed(error: impl std::fmt::Display) -> QueryError {
    QueryError::Failed(error.to_string())
}

pub(crate) fn columns(schema: &Schema) -> Vec<ColumnInfo> {
    (schema.fields().iter())
        .map(|field| ColumnInfo {
            name: field.name().clone(),
            data_type: field.data_type().to_string(),
            nullable: field.is_nullable(),
        })
        .collect()
}

/// One JSON object per row of `batch`.
pub(crate) fn json_lines(batch: &RecordBatch) -> Result<Vec<Vec<u8>>, QueryError> {
    let mut buffer = Vec::new();
    let mut writer = datafusion::arrow::json::LineDelimitedWriter::new(&mut buffer);
    writer.write(batch).map_err(failed)?;
    writer.finish().map_err(failed)?;
    drop(writer);
    Ok((buffer.split(|byte| *byte == b'\n'))
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect())
}

/// Encodes whole batches in a stored result format.
#[cfg(test)]
pub(crate) fn encode_all(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    format: ResultFormat,
) -> Result<Vec<u8>, QueryError> {
    let mut encoder = StreamEncoder::new(schema, format)?;
    let mut bytes = Vec::new();
    for batch in batches {
        bytes.extend(encoder.write(batch)?);
    }
    bytes.extend(encoder.finish()?);
    Ok(bytes)
}

/// The bytes a format writer produced since they were last taken.
#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Vec<u8>>>);

impl Shared {
    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Write for Shared {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut buffer = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        buffer.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

enum Sink {
    Parquet(datafusion::parquet::arrow::ArrowWriter<Shared>),
    Csv(datafusion::arrow::csv::Writer<Shared>),
    Ipc(datafusion::arrow::ipc::writer::FileWriter<Shared>),
    Json { rows: u64 },
}

/// Encodes a stored result one batch at a time, so only a batch and the format's own buffer
/// are in memory while the bytes go out.
pub(crate) struct StreamEncoder {
    sink: Sink,
    buffer: Shared,
}

impl StreamEncoder {
    pub(crate) fn new(schema: &Arc<Schema>, format: ResultFormat) -> Result<Self, QueryError> {
        let buffer = Shared::default();
        let sink = match format {
            ResultFormat::Parquet => Sink::Parquet(
                datafusion::parquet::arrow::ArrowWriter::try_new(
                    buffer.clone(),
                    schema.clone(),
                    None,
                )
                .map_err(failed)?,
            ),
            ResultFormat::Csv => Sink::Csv(datafusion::arrow::csv::Writer::new(buffer.clone())),
            ResultFormat::ArrowIpc => Sink::Ipc(
                datafusion::arrow::ipc::writer::FileWriter::try_new(buffer.clone(), schema)
                    .map_err(failed)?,
            ),
            ResultFormat::Json => Sink::Json { rows: 0 },
        };
        Ok(Self { sink, buffer })
    }

    /// Encodes `batch` and answers the bytes ready to send.
    pub(crate) fn write(&mut self, batch: &RecordBatch) -> Result<Vec<u8>, QueryError> {
        match &mut self.sink {
            Sink::Parquet(writer) => writer.write(batch).map_err(failed)?,
            Sink::Csv(writer) => writer.write(batch).map_err(failed)?,
            Sink::Ipc(writer) => writer.write(batch).map_err(failed)?,
            Sink::Json { rows } => {
                let mut bytes = Vec::new();
                for line in json_lines(batch)? {
                    bytes.push(if *rows == 0 { b'[' } else { b',' });
                    bytes.extend_from_slice(&line);
                    *rows += 1;
                }
                return Ok(bytes);
            }
        }
        Ok(self.buffer.take())
    }

    /// Closes the format and answers its last bytes, such as a Parquet footer.
    pub(crate) fn finish(self) -> Result<Vec<u8>, QueryError> {
        match self.sink {
            Sink::Parquet(writer) => drop(writer.close().map_err(failed)?),
            Sink::Csv(writer) => drop(writer),
            Sink::Ipc(mut writer) => writer.finish().map_err(failed)?,
            Sink::Json { rows: 0 } => return Ok(b"[]".to_vec()),
            Sink::Json { .. } => return Ok(b"]".to_vec()),
        }
        Ok(self.buffer.take())
    }
}

fn json_array<'b>(lines: impl Iterator<Item = &'b Vec<u8>>) -> Vec<u8> {
    let mut array = vec![b'['];
    for (index, line) in lines.enumerate() {
        if index > 0 {
            array.push(b',');
        }
        array.extend_from_slice(line);
    }
    array.push(b']');
    array
}

/// Streams the rows and keeps as many as fit `cap` encoded bytes, stopping at the first row
/// that would not, so the node knows the whole answer before it sends a header.
pub(crate) async fn inline(frame: DataFrame, format: ResultFormat, cap: u64) -> WorkerReply {
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let columns = columns(&schema);
    let mut fit = InlineFit::new(format, &schema, cap)?;
    let mut stream = frame.execute_stream().await.map_err(failed)?;
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(failed)?;
        if !fit.push(&batch)? {
            break;
        }
    }
    let (data, row_count, truncated) = fit.finish()?;
    Ok(QueryOutput::Rows {
        format,
        columns,
        data,
        row_count,
        truncated,
    })
}

/// Rows accepted under a byte cap, in the inline format.
struct InlineFit {
    format: ResultFormat,
    schema: Arc<Schema>,
    cap: u64,
    lines: Vec<Vec<u8>>,
    batches: Vec<RecordBatch>,
    /// Encoded bytes so far, with the format's framing counted.
    used: u64,
    /// Bytes of an Arrow IPC stream with no batch: the schema message and the end marker.
    framing: u64,
    rows: u64,
    truncated: bool,
}

impl InlineFit {
    fn new(format: ResultFormat, schema: &Arc<Schema>, cap: u64) -> Result<Self, QueryError> {
        let schema = match format {
            ResultFormat::ArrowIpc => plain_schema(schema),
            _ => schema.clone(),
        };
        let framing = match format {
            ResultFormat::ArrowIpc => ipc_stream(&schema, &[])?.len() as u64,
            // The brackets of the JSON array.
            _ => 2,
        };
        if framing > cap {
            return Err(QueryError::InlineTooLarge {
                minimum: framing,
                cap,
            });
        }
        Ok(Self {
            format,
            schema,
            cap,
            lines: Vec::new(),
            batches: Vec::new(),
            used: framing,
            framing,
            rows: 0,
            truncated: false,
        })
    }

    /// Takes the rows of `batch` that fit; `false` once a row did not.
    fn push(&mut self, batch: &RecordBatch) -> Result<bool, QueryError> {
        match self.format {
            ResultFormat::ArrowIpc => self.push_ipc(batch),
            _ => self.push_json(batch),
        }
    }

    fn push_json(&mut self, batch: &RecordBatch) -> Result<bool, QueryError> {
        for line in json_lines(batch)? {
            let comma = u64::from(!self.lines.is_empty());
            let next = self.used + comma + line.len() as u64;
            if next > self.cap {
                self.truncated = true;
                return Ok(false);
            }
            self.used = next;
            self.rows += 1;
            self.lines.push(line);
        }
        Ok(true)
    }

    fn push_ipc(&mut self, batch: &RecordBatch) -> Result<bool, QueryError> {
        let batch = &plain_batch(batch, &self.schema)?;
        let size = |rows: usize| -> Result<u64, QueryError> {
            let slice = batch.slice(0, rows);
            Ok(ipc_stream(&self.schema, &[slice])?.len() as u64 - self.framing)
        };
        let mut rows = batch.num_rows();
        if self.used + size(rows)? > self.cap {
            // The largest prefix of the batch that still fits.
            let (mut low, mut high) = (0, rows);
            while low < high {
                let middle = (low + high).div_ceil(2);
                match self.used + size(middle)? <= self.cap {
                    true => low = middle,
                    false => high = middle - 1,
                }
            }
            rows = low;
            self.truncated = true;
        }
        if rows > 0 {
            self.used += size(rows)?;
            self.rows += rows as u64;
            self.batches.push(batch.slice(0, rows));
        }
        Ok(!self.truncated)
    }

    fn finish(self) -> Result<(Vec<u8>, u64, bool), QueryError> {
        let data = match self.format {
            ResultFormat::ArrowIpc => ipc_stream(&self.schema, &self.batches)?,
            _ => json_array(self.lines.iter()),
        };
        Ok((data, self.rows, self.truncated))
    }
}

/// `schema` with string and binary views as plain arrays: a sliced view keeps all its data
/// buffers, so only plain arrays encode a row prefix at its own size, and every reader opens them.
fn plain_schema(schema: &Schema) -> Arc<Schema> {
    let fields = schema.fields().iter().map(|field| {
        let data_type = match field.data_type() {
            DataType::Utf8View => DataType::Utf8,
            DataType::BinaryView => DataType::Binary,
            other => other.clone(),
        };
        field.as_ref().clone().with_data_type(data_type)
    });
    Arc::new(Schema::new_with_metadata(
        fields.collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

fn plain_batch(batch: &RecordBatch, schema: &Arc<Schema>) -> Result<RecordBatch, QueryError> {
    let columns = (batch.columns().iter().zip(schema.fields()))
        .map(|(column, field)| cast(column, field.data_type()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(failed)?;
    RecordBatch::try_new(schema.clone(), columns).map_err(failed)
}

fn ipc_stream(schema: &Arc<Schema>, batches: &[RecordBatch]) -> Result<Vec<u8>, QueryError> {
    let mut buffer = Vec::new();
    let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut buffer, schema)
        .map_err(failed)?;
    for batch in batches {
        writer.write(batch).map_err(failed)?;
    }
    writer.finish().map_err(failed)?;
    drop(writer);
    Ok(buffer)
}
