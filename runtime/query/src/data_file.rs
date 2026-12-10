//! Builds the Iceberg data file entry of a written Parquet file from its footer: sizes, counts,
//! and bounds by Parquet field id, since Iceberg 0.11 keeps its own helper for this private.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::query::QueryError;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::statistics::Statistics;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, PrimitiveType, Schema, Type,
};

/// The data file at `location`, `size` bytes, from its Parquet footer and the table `schema`.
/// Columns carry their Iceberg field id as `PARQUET:field_id`; a column without one has no
/// metrics, and a bound is kept only from row groups that all have statistics.
pub fn parquet_data_file(
    location: &str,
    size: u64,
    metadata: &ParquetMetaData,
    schema: &Schema,
) -> Result<DataFile, QueryError> {
    let mut column_sizes: HashMap<i32, u64> = HashMap::new();
    let mut value_counts: HashMap<i32, u64> = HashMap::new();
    let mut null_counts: HashMap<i32, u64> = HashMap::new();
    let mut lower: HashMap<i32, Datum> = HashMap::new();
    let mut upper: HashMap<i32, Datum> = HashMap::new();
    let mut unbounded: Vec<i32> = Vec::new();
    let mut offsets = Vec::with_capacity(metadata.num_row_groups());
    for group in metadata.row_groups() {
        offsets.push(group.file_offset().unwrap_or_default());
        for column in group.columns() {
            let info = column.column_descr().self_type().get_basic_info();
            if !info.has_id() {
                continue;
            }
            let id = info.id();
            *column_sizes.entry(id).or_default() += column.compressed_size() as u64;
            *value_counts.entry(id).or_default() += column.num_values() as u64;
            let kind = schema
                .field_by_id(id)
                .map(|field| field.field_type.as_ref().clone());
            let Some(statistics) = column.statistics() else {
                unbounded.push(id);
                continue;
            };
            if let Some(nulls) = statistics.null_count_opt() {
                *null_counts.entry(id).or_default() += nulls;
            }
            let Some(Type::Primitive(kind)) = kind else {
                continue;
            };
            match (
                bound(statistics, &kind, true),
                bound(statistics, &kind, false),
            ) {
                (Some(low), Some(high)) => {
                    let keep = |current: &Datum, new: &Datum, less: bool| (new < current) == less;
                    let entry = lower.entry(id).or_insert_with(|| low.clone());
                    if keep(entry, &low, true) {
                        *entry = low;
                    }
                    let entry = upper.entry(id).or_insert_with(|| high.clone());
                    if keep(entry, &high, false) {
                        *entry = high;
                    }
                }
                _ => unbounded.push(id),
            }
        }
    }
    for id in unbounded {
        lower.remove(&id);
        upper.remove(&id);
    }
    let rows = u64::try_from(metadata.file_metadata().num_rows()).map_err(failed)?;
    let mut builder = DataFileBuilder::default();
    builder
        .content(DataContentType::Data)
        .file_path(location.to_string())
        .file_format(DataFileFormat::Parquet)
        .record_count(rows)
        .file_size_in_bytes(size)
        .column_sizes(column_sizes)
        .value_counts(value_counts)
        .null_value_counts(null_counts)
        .lower_bounds(lower)
        .upper_bounds(upper)
        .split_offsets(Some(offsets));
    builder.build().map_err(failed)
}

fn failed(error: impl std::fmt::Display) -> QueryError {
    QueryError::Failed(format!("the data file entry could not be built: {error}"))
}

/// The bound of `statistics` as a value of `kind`, the minimum or the maximum; `None` where the
/// statistics carry none or the types do not meet.
fn bound(statistics: &Statistics, kind: &PrimitiveType, min: bool) -> Option<Datum> {
    fn pick<T>(min: bool, low: Option<T>, high: Option<T>) -> Option<T> {
        if min { low } else { high }
    }
    match (statistics, kind) {
        (Statistics::Boolean(s), PrimitiveType::Boolean) => {
            pick(min, s.min_opt(), s.max_opt()).map(|v| Datum::bool(*v))
        }
        (Statistics::Int32(s), PrimitiveType::Int) => {
            pick(min, s.min_opt(), s.max_opt()).map(|v| Datum::int(*v))
        }
        (Statistics::Int32(s), PrimitiveType::Date) => {
            pick(min, s.min_opt(), s.max_opt()).map(|v| Datum::date(*v))
        }
        (Statistics::Int64(s), PrimitiveType::Long) => {
            pick(min, s.min_opt(), s.max_opt()).map(|v| Datum::long(*v))
        }
        (Statistics::Int64(s), PrimitiveType::Timestamp) => {
            pick(min, s.min_opt(), s.max_opt()).map(|v| Datum::timestamp_micros(*v))
        }
        (Statistics::Int64(s), PrimitiveType::Timestamptz) => {
            pick(min, s.min_opt(), s.max_opt()).map(|v| Datum::timestamptz_micros(*v))
        }
        (Statistics::Float(s), PrimitiveType::Float) => {
            pick(min, s.min_opt(), s.max_opt()).map(|v| Datum::float(*v))
        }
        (Statistics::Double(s), PrimitiveType::Double) => {
            pick(min, s.min_opt(), s.max_opt()).map(|v| Datum::double(*v))
        }
        (Statistics::ByteArray(s), PrimitiveType::String) => {
            let value = pick(min, s.min_opt(), s.max_opt())?;
            value.as_utf8().ok().map(Datum::string)
        }
        (Statistics::ByteArray(s), PrimitiveType::Binary) => {
            let value = pick(min, s.min_opt(), s.max_opt())?;
            Some(Datum::binary(value.data().to_vec()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
    use iceberg::spec::NestedField;

    use super::*;

    fn field(name: &str, kind: DataType, id: i32) -> Field {
        let metadata = HashMap::from([("PARQUET:field_id".to_string(), id.to_string())]);
        Field::new(name, kind, true).with_metadata(metadata)
    }

    #[test]
    fn metrics_from_footer() {
        // Two row groups: counts add up, bounds span both, and each group starts a split.
        let schema = Arc::new(ArrowSchema::new(vec![
            field("id", DataType::Int64, 1),
            field("site", DataType::Utf8, 2),
        ]));
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![Some(4), Some(9), None, Some(2)]));
        let sites: ArrayRef = Arc::new(StringArray::from(vec!["b", "a", "d", "c"]));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids, sites]).unwrap();
        let properties = datafusion::parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = buffer.len() as u64;
        let reader = SerializedFileReader::new(bytes::Bytes::from(buffer)).unwrap();
        let table = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "site", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let file = parquet_data_file("s3://t/data/a.parquet", size, reader.metadata(), &table);
        let file = file.unwrap();
        assert_eq!(file.record_count(), 4);
        assert_eq!(file.file_size_in_bytes(), size);
        assert_eq!(file.value_counts()[&1], 4);
        assert_eq!(file.null_value_counts()[&1], 1);
        assert_eq!(file.lower_bounds()[&1], Datum::long(2));
        assert_eq!(file.upper_bounds()[&1], Datum::long(9));
        assert_eq!(file.lower_bounds()[&2], Datum::string("a"));
        assert_eq!(file.upper_bounds()[&2], Datum::string("d"));
        assert_eq!(file.split_offsets().map(<[i64]>::len), Some(2));
        assert_eq!(file.content_type(), DataContentType::Data);
    }
}
