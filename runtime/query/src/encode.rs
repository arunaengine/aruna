//! Encodes query answers: whole results in a stored format, and inline rows under a byte cap
//! that is decided before the node sends a header.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashSet;
use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};

use aruna_core::query::{ColumnInfo, QueryError, QueryOutput, ResultFormat};
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::writer::{LineDelimited, NullableEncoder};
use datafusion::arrow::json::{Encoder, EncoderFactory, EncoderOptions, WriterBuilder};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::prelude::DataFrame;
use futures::StreamExt;

use crate::frames::WorkerReply;
use crate::xlsx::{MAX_ROWS, SheetWriter};

/// Arrow bytes a whole-file inline format holds per byte of its cap before it stops reading.
const HELD_FACTOR: u64 = 4;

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
            ResultFormat::Csv | ResultFormat::Tsv => {
                let mut writer = datafusion::arrow::csv::WriterBuilder::new()
                    .with_delimiter(delimiter(format))
                    .build(buffer.clone());
                // Puts the header line out, also for a result without rows.
                let empty = RecordBatch::new_empty(schema.clone());
                writer.write(&empty).map_err(failed)?;
                Sink::Csv(writer)
            }
            ResultFormat::Xlsx => Sink::Xlsx(Box::new(SheetWriter::new(schema)?)),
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
            Sink::Xlsx(writer) => writer.write(batch)?,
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
            Sink::Xlsx(writer) => return writer.finish(),
            Sink::Json { rows: 0 } => return Ok(b"[]".to_vec()),
            Sink::Json { .. } => return Ok(b"]".to_vec()),
        }
        Ok(self.buffer.take())
    }
}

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
    let named = distinct_names(&batch.schema())
        .map(|schema| RecordBatch::try_new(schema, batch.columns().to_vec()))
        .transpose()
        .map_err(failed)?;
    let mut buffer = Vec::new();
    let mut writer = WriterBuilder::new()
        .with_encoder_factory(Arc::new(DecimalEncoders))
        .build::<_, LineDelimited>(&mut buffer);
    writer
        .write(named.as_ref().unwrap_or(batch))
        .map_err(failed)?;
    writer.finish().map_err(failed)?;
    drop(writer);
    Ok((buffer.split(|byte| *byte == b'\n'))
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect())
}

/// Encodes whole batches in a stored result format.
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

/// Streams the rows and keeps as many as fit `cap` encoded bytes, stopping at the first row
/// that would not, so the node knows the whole answer before it sends a header.
pub(crate) async fn inline(frame: DataFrame, format: ResultFormat, cap: u64) -> WorkerReply {
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let named = (format == ResultFormat::Json).then(|| distinct_names(&schema));
    let columns = columns(named.flatten().as_ref().unwrap_or(&schema));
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

/// `schema` with a free suffix on repeated names, when there are any: a JSON object keeps only
/// one value per name.
fn distinct_names(schema: &Schema) -> Option<SchemaRef> {
    let names = schema.fields().iter().map(|field| field.name().clone());
    let mut taken: HashSet<_> = names.clone().collect();
    let repeated = taken.len() < names.len();
    let mut seen = HashSet::new();
    let names = names.map(|name| {
        if seen.insert(name.clone()) {
            return name;
        }
        let mut free = (2..).map(|number| format!("{name}_{number}"));
        free.find(|free| taken.insert(free.clone())).unwrap_or(name)
    });
    repeated.then(|| crate::import::renamed(schema, names.collect()))
}

/// Has decimals written by `DecimalEncoder`, also those inside lists and structs.
#[derive(Debug)]
struct DecimalEncoders;

impl EncoderFactory for DecimalEncoders {
    fn make_default_encoder<'a>(
        &self,
        _field: &'a FieldRef,
        array: &'a dyn Array,
        _options: &'a EncoderOptions,
    ) -> Result<Option<NullableEncoder<'a>>, ArrowError> {
        if !array.data_type().is_decimal() {
            return Ok(None);
        }
        let numbers = ArrayFormatter::try_new(array, &FormatOptions::new())?;
        let encoder = Box::new(DecimalEncoder(numbers));
        Ok(Some(NullableEncoder::new(encoder, array.nulls().cloned())))
    }
}

/// Writes a decimal as a number, or as text when it has more digits than a 64-bit float keeps:
/// readers of JSON parse a number into such a float and would change its last digits.
struct DecimalEncoder<'a>(ArrayFormatter<'a>);

impl Encoder for DecimalEncoder<'_> {
    fn encode(&mut self, index: usize, out: &mut Vec<u8>) {
        let number = self.0.value(index).to_string();
        // Zeros that pad a fraction are left out; every other digit can make a parser round.
        let short = match number.contains('.') {
            true => number.trim_end_matches('0').trim_end_matches('.'),
            false => &number,
        };
        let digits = short.trim_start_matches(['-', '0']).bytes();
        match digits.filter(u8::is_ascii_digit).count() > f64::DIGITS as usize {
            true => out.extend(format!("\"{number}\"").into_bytes()),
            false => out.extend(short.bytes()),
        }
    }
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
    Json {
        rows: u64,
    },
    /// A workbook is written whole once the rows end.
    Xlsx(Box<SheetWriter>),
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
    /// Bytes of the format with no row: an Arrow IPC schema and end marker, a CSV header, or a
    /// whole Parquet or XLSX file.
    framing: u64,
    /// Arrow bytes of the rows a whole-file format holds until it encodes them.
    held: u64,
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
            ResultFormat::Csv | ResultFormat::Tsv => {
                text_rows(&schema, &[], delimiter(format), true)?.len() as u64
            }
            ResultFormat::Parquet | ResultFormat::Xlsx => {
                encode_all(&schema, &[], format)?.len() as u64
            }
            // The brackets of the JSON array.
            ResultFormat::Json => 2,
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
            held: 0,
            rows: 0,
            truncated: false,
        })
    }

    /// Takes the rows of `batch` that fit; `false` once a row did not.
    fn push(&mut self, batch: &RecordBatch) -> Result<bool, QueryError> {
        match self.format {
            ResultFormat::ArrowIpc => {
                let batch = plain_batch(batch, &self.schema)?;
                self.push_prefix(&batch)
            }
            ResultFormat::Csv | ResultFormat::Tsv => self.push_prefix(batch),
            ResultFormat::Parquet | ResultFormat::Xlsx => self.push_whole(batch),
            ResultFormat::Json => self.push_json(batch),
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

    /// Takes the longest prefix of `batch` that fits a stream format; a row's encoded bytes
    /// never depend on the other rows.
    fn push_prefix(&mut self, batch: &RecordBatch) -> Result<bool, QueryError> {
        let (format, schema, framing) = (self.format, self.schema.clone(), self.framing);
        let size = |rows: usize| -> Result<u64, QueryError> {
            let rows = batch.slice(0, rows);
            Ok(match format {
                ResultFormat::ArrowIpc => ipc_stream(&schema, &[rows])?.len() as u64 - framing,
                format => text_rows(&schema, &[rows], delimiter(format), false)?.len() as u64,
            })
        };
        let mut rows = batch.num_rows();
        if self.used + size(rows)? > self.cap {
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

    /// Holds `batch` for a whole-file format, which is sized only once it is encoded; reading
    /// stops once the held rows outgrow the cap by far or an XLSX sheet is full.
    fn push_whole(&mut self, batch: &RecordBatch) -> Result<bool, QueryError> {
        let mut rows = batch.num_rows() as u64;
        if self.format == ResultFormat::Xlsx {
            let room = u64::from(MAX_ROWS - 1).saturating_sub(self.rows);
            self.truncated |= rows > room;
            rows = rows.min(room);
        }
        let batch = batch.slice(0, rows as usize);
        self.held += batch.get_array_memory_size() as u64;
        self.rows += rows;
        self.batches.push(batch);
        self.truncated |= self.held > self.cap.saturating_mul(HELD_FACTOR);
        Ok(!self.truncated)
    }

    fn finish(self) -> Result<(Vec<u8>, u64, bool), QueryError> {
        let data = match self.format {
            ResultFormat::ArrowIpc => ipc_stream(&self.schema, &self.batches)?,
            ResultFormat::Csv | ResultFormat::Tsv => {
                text_rows(&self.schema, &self.batches, delimiter(self.format), true)?
            }
            ResultFormat::Parquet | ResultFormat::Xlsx => return self.finish_whole(),
            ResultFormat::Json => json_array(self.lines.iter()),
        };
        Ok((data, self.rows, self.truncated))
    }

    /// The whole file of the held rows, or of the longest halved prefix that fits; never a
    /// file cut short.
    fn finish_whole(self) -> Result<(Vec<u8>, u64, bool), QueryError> {
        let (mut rows, mut truncated) = (self.rows, self.truncated);
        loop {
            let data = encode_all(&self.schema, &prefix(&self.batches, rows), self.format)?;
            if data.len() as u64 <= self.cap {
                return Ok((data, rows, truncated));
            }
            // The empty file fit when the fit began, so halving ends.
            truncated = true;
            rows /= 2;
        }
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

/// The first `rows` rows of `batches`.
fn prefix(batches: &[RecordBatch], mut rows: u64) -> Vec<RecordBatch> {
    let mut taken = Vec::new();
    for batch in batches {
        if rows == 0 {
            break;
        }
        let take = rows.min(batch.num_rows() as u64);
        taken.push(batch.slice(0, take as usize));
        rows -= take;
    }
    taken
}

fn delimiter(format: ResultFormat) -> u8 {
    match format {
        ResultFormat::Tsv => b'\t',
        _ => b',',
    }
}

/// Delimited text of `batches`, led by the header line, even with no row, when `header`.
fn text_rows(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    delimiter: u8,
    header: bool,
) -> Result<Vec<u8>, QueryError> {
    let mut buffer = Vec::new();
    let mut writer = datafusion::arrow::csv::WriterBuilder::new()
        .with_delimiter(delimiter)
        .with_header(header)
        .build(&mut buffer);
    if header {
        writer
            .write(&RecordBatch::new_empty(schema.clone()))
            .map_err(failed)?;
    }
    for batch in batches {
        writer.write(batch).map_err(failed)?;
    }
    drop(writer);
    Ok(buffer)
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
