//! Reads one sheet of an XLSX workbook as Arrow rows with inferred column types, and writes Arrow
//! rows as a one-sheet workbook; both stay inside Excel's limits and the worker's bounds.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashSet;
use std::io::Cursor;
use std::sync::Arc;

use aruna_core::query::QueryError;
use calamine::{DataRef, Reader, Xlsx};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
    RecordBatchOptions, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Field, Float64Type, Int64Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use datafusion::arrow::temporal_conversions::{date32_to_datetime, timestamp_us_to_datetime};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use rust_xlsxwriter::{Format, Workbook, Worksheet};

/// Rows of an Excel sheet, the header row included.
pub(crate) const MAX_ROWS: u32 = 1_048_576;
/// Columns of an Excel sheet.
pub(crate) const MAX_COLUMNS: u32 = 16_384;
/// Workbook bytes a worker reads at most.
pub(crate) const MAX_BYTES: u64 = 64 << 20;
/// Bytes the workbook's parts may declare once decompressed, against archive bombs.
const MAX_EXPANDED: u128 = 1 << 30;
/// Cells of the used rectangle of a sheet, empty ones included.
const MAX_CELLS: u64 = 16 << 20;
const MAX_SHEETS: usize = 1024;
const DAY_MICROS: i64 = 86_400_000_000;
/// Days from Excel's 1900 epoch, as Excel counts them, to 1970-01-01.
const UNIX_SERIAL: f64 = 25_569.0;
/// Excel serials of 1900-03-01, after its leap year bug, and the day after 9999-12-31.
const SERIAL_RANGE: std::ops::Range<f64> = 61.0..2_958_466.0;
/// Integers above this lose digits as Excel numbers, so they are written as text.
const EXACT_INTEGER: i64 = 1 << 53;

/// The sheet a workbook read selected, as one batch, with the names of every sheet.
pub(crate) struct Sheet {
    pub sheets: Vec<String>,
    pub selected: String,
    pub batch: RecordBatch,
}

/// Writes rows as one sheet: a bold header row, then each value in its native Excel type.
pub(crate) struct SheetWriter {
    worksheet: Worksheet,
    row: u32,
    date: Format,
    stamp: Format,
}

impl SheetWriter {
    pub(crate) fn new(schema: &SchemaRef) -> Result<Self, QueryError> {
        if schema.fields().len() as u64 > u64::from(MAX_COLUMNS) {
            return Err(refused(format!(
                "an XLSX sheet holds at most {MAX_COLUMNS} columns"
            )));
        }
        let mut worksheet = Worksheet::new();
        let bold = Format::new().set_bold();
        for (index, field) in schema.fields().iter().enumerate() {
            let written = worksheet.write_string_with_format(0, index as u16, field.name(), &bold);
            written.map_err(excel_error)?;
        }
        Ok(Self {
            worksheet,
            row: 1,
            date: Format::new().set_num_format("yyyy-mm-dd"),
            stamp: Format::new().set_num_format("yyyy-mm-dd hh:mm:ss"),
        })
    }

    pub(crate) fn write(&mut self, batch: &RecordBatch) -> Result<(), QueryError> {
        let rows = batch.num_rows() as u64;
        if u64::from(self.row) + rows > u64::from(MAX_ROWS) {
            return Err(refused(format!(
                "an XLSX sheet holds at most {} data rows",
                MAX_ROWS - 1
            )));
        }
        for (index, array) in batch.columns().iter().enumerate() {
            self.column(index as u16, array)?;
        }
        self.row += rows as u32;
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<Vec<u8>, QueryError> {
        let mut workbook = Workbook::new();
        workbook.push_worksheet(self.worksheet);
        workbook.save_to_buffer().map_err(excel_error)
    }

    fn column(&mut self, index: u16, array: &ArrayRef) -> Result<(), QueryError> {
        let failed =
            |error: datafusion::arrow::error::ArrowError| QueryError::Failed(error.to_string());
        let (row, sheet) = (self.row, &mut self.worksheet);
        let at = |offset: usize| row + offset as u32;
        match array.data_type() {
            DataType::Null => {}
            DataType::Boolean => {
                for (offset, value) in array.as_boolean().iter().enumerate() {
                    if let Some(value) = value {
                        sheet
                            .write_boolean(at(offset), index, value)
                            .map_err(excel_error)?;
                    }
                }
            }
            data_type if data_type.is_integer() => {
                let values = cast(array, &DataType::Int64).map_err(failed)?;
                let text = ArrayFormatter::try_new(array, &FormatOptions::default());
                let text = text.map_err(failed)?;
                for (offset, value) in values.as_primitive::<Int64Type>().iter().enumerate() {
                    match value {
                        Some(value) if value.abs() <= EXACT_INTEGER => {
                            sheet.write_number(at(offset), index, value as f64)
                        }
                        // An unsigned value above the signed range has no `value`, only its text.
                        _ if array.is_valid(offset) => {
                            sheet.write_string(at(offset), index, text.value(offset).to_string())
                        }
                        _ => continue,
                    }
                    .map_err(excel_error)?;
                }
            }
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                let values = cast(array, &DataType::Float64).map_err(failed)?;
                for (offset, value) in values.as_primitive::<Float64Type>().iter().enumerate() {
                    match value {
                        Some(value) if value.is_finite() => {
                            sheet.write_number(at(offset), index, value)
                        }
                        Some(value) => sheet.write_string(at(offset), index, value.to_string()),
                        None => continue,
                    }
                    .map_err(excel_error)?;
                }
            }
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
                let date = matches!(array.data_type(), DataType::Date32);
                let format = if date { &self.date } else { &self.stamp };
                let micros = microseconds(array).map_err(failed)?;
                let text = ArrayFormatter::try_new(array, &FormatOptions::default());
                let text = text.map_err(failed)?;
                for (offset, value) in micros.iter().enumerate() {
                    let Some(value) = value else {
                        continue;
                    };
                    let serial = value as f64 / DAY_MICROS as f64 + UNIX_SERIAL;
                    match SERIAL_RANGE.contains(&serial) {
                        true => sheet.write_number_with_format(at(offset), index, serial, format),
                        false => {
                            sheet.write_string(at(offset), index, text.value(offset).to_string())
                        }
                    }
                    .map_err(excel_error)?;
                }
            }
            _ => {
                let text = ArrayFormatter::try_new(array, &FormatOptions::default());
                let text = text.map_err(failed)?;
                for offset in 0..array.len() {
                    if array.is_valid(offset) {
                        let value = text.value(offset).to_string();
                        sheet
                            .write_string(at(offset), index, value)
                            .map_err(excel_error)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Reads `sheet`, or the first sheet with a cell, of the workbook in `bytes`; with `has_header`
/// its first row names the columns.
pub(crate) fn read(
    bytes: &[u8],
    sheet: Option<&str>,
    has_header: bool,
) -> Result<Sheet, QueryError> {
    if bytes.len() as u64 > MAX_BYTES {
        return Err(refused(format!(
            "the workbook is larger than {MAX_BYTES} bytes"
        )));
    }
    let not_workbook =
        |error: &dyn std::fmt::Display| refused(format!("no XLSX workbook: {error}"));
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes)).map_err(|e| not_workbook(&e))?;
    let mut expanded = 0u128;
    for index in 0..archive.len() {
        let entry = archive.by_index_raw(index).map_err(|e| not_workbook(&e))?;
        expanded += u128::from(entry.size());
    }
    if expanded > MAX_EXPANDED {
        return Err(refused("the workbook expands beyond the read limit"));
    }
    let mut workbook: Xlsx<_> =
        calamine::open_workbook_from_rs(Cursor::new(bytes)).map_err(|e| not_workbook(&e))?;
    let sheets = workbook.sheet_names();
    if sheets.is_empty() || sheets.len() > MAX_SHEETS {
        return Err(refused(format!(
            "a workbook holds 1 to {MAX_SHEETS} sheets, this one {}",
            sheets.len()
        )));
    }
    let (selected, cells) = match sheet {
        Some(name) => {
            if !sheets.iter().any(|known| known == name) {
                return Err(refused(format!("the workbook has no sheet {name}")));
            }
            (name.to_string(), cells(&mut workbook, name)?)
        }
        None => {
            let mut chosen = None;
            for name in &sheets {
                let found = cells(&mut workbook, name)?;
                if !found.is_empty() {
                    chosen = Some((name.clone(), found));
                    break;
                }
            }
            chosen.unwrap_or_else(|| (sheets[0].clone(), Vec::new()))
        }
    };
    let batch = table(cells, has_header)?;
    Ok(Sheet {
        sheets,
        selected,
        batch,
    })
}

/// Column names that are neither blank nor repeated: a blank one becomes `col_<n>`, a repeated
/// one gets `_2`, `_3` and so on.
pub(crate) fn unique_names(raw: Vec<String>) -> Vec<String> {
    let mut taken = HashSet::new();
    let mut names = Vec::with_capacity(raw.len());
    for (index, name) in raw.into_iter().enumerate() {
        let name = name.trim();
        let base = match name.is_empty() {
            true => format!("col_{}", index + 1),
            false => name.to_string(),
        };
        let mut candidate = base.clone();
        let mut suffix = 2;
        while !taken.insert(candidate.clone()) {
            candidate = format!("{base}_{suffix}");
            suffix += 1;
        }
        names.push(candidate);
    }
    names
}

/// One non-empty cell, owned so the workbook can be read further.
#[derive(Clone, Debug, PartialEq)]
enum Cell {
    Bool(bool),
    Int(i64),
    Float(f64),
    /// Microseconds since 1970-01-01, as the workbook shows them, with no time zone.
    Stamp(i64),
    Text(String),
}

/// The Arrow type a column of cells widens to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Null,
    Bool,
    Int,
    Float,
    Date,
    Stamp,
    Text,
}

impl Kind {
    fn of(cell: &Cell) -> Self {
        match cell {
            Cell::Bool(_) => Self::Bool,
            Cell::Int(_) => Self::Int,
            Cell::Float(value) if integral(*value).is_some() => Self::Int,
            Cell::Float(_) => Self::Float,
            Cell::Stamp(micros) if micros.rem_euclid(DAY_MICROS) == 0 => Self::Date,
            Cell::Stamp(_) => Self::Stamp,
            Cell::Text(_) => Self::Text,
        }
    }

    /// The narrowest kind holding both; numbers widen to floats, dates to timestamps.
    fn widen(self, other: Self) -> Self {
        match (self, other) {
            (left, right) if left == right => left,
            (Self::Null, kind) | (kind, Self::Null) => kind,
            (Self::Int, Self::Float) | (Self::Float, Self::Int) => Self::Float,
            (Self::Date, Self::Stamp) | (Self::Stamp, Self::Date) => Self::Stamp,
            _ => Self::Text,
        }
    }
}

fn refused(reason: impl Into<String>) -> QueryError {
    QueryError::Refused(reason.into())
}

/// An Excel number that is an exact integer.
fn integral(value: f64) -> Option<i64> {
    let exact = value.fract() == 0.0 && value.abs() <= EXACT_INTEGER as f64;
    exact.then_some(value as i64)
}

type Placed = (u32, u32, Cell);

/// The non-empty cells of sheet `name` with their row and column.
fn cells(workbook: &mut Xlsx<Cursor<&[u8]>>, name: &str) -> Result<Vec<Placed>, QueryError> {
    let unreadable = |error: calamine::XlsxError| refused(format!("sheet {name}: {error}"));
    let mut reader = workbook.worksheet_cells_reader(name).map_err(unreadable)?;
    let mut cells = Vec::new();
    while let Some(cell) = reader.next_cell().map_err(unreadable)? {
        let (row, column) = cell.get_position();
        if row >= MAX_ROWS || column >= MAX_COLUMNS {
            return Err(refused(format!("sheet {name} exceeds Excel's sheet size")));
        }
        let value = match cell.get_value() {
            DataRef::Bool(value) => Cell::Bool(*value),
            DataRef::Int(value) => Cell::Int(*value),
            DataRef::Float(value) => Cell::Float(*value),
            DataRef::String(text) if text.is_empty() => continue,
            DataRef::String(text) | DataRef::DateTimeIso(text) | DataRef::DurationIso(text) => {
                Cell::Text(text.clone())
            }
            DataRef::SharedString("") => continue,
            DataRef::SharedString(text) => Cell::Text((*text).to_string()),
            DataRef::DateTime(value) if value.is_duration() => Cell::Float(value.as_f64()),
            DataRef::DateTime(value) => match value.as_datetime() {
                Some(stamp) => Cell::Stamp(stamp.and_utc().timestamp_micros()),
                None => Cell::Float(value.as_f64()),
            },
            // Error values such as `#N/A` and empty cells hold no value.
            DataRef::Error(_) | DataRef::Empty => continue,
        };
        cells.push((row, column, value));
        if cells.len() as u64 > MAX_CELLS {
            return Err(refused(format!(
                "sheet {name} holds more than {MAX_CELLS} cells"
            )));
        }
    }
    Ok(cells)
}

/// The used rectangle of `cells` as one batch, its first row as names when `has_header`.
fn table(mut cells: Vec<Placed>, has_header: bool) -> Result<RecordBatch, QueryError> {
    let top = cells.iter().map(|cell| cell.0).min();
    let Some(rows) = top.zip(cells.iter().map(|cell| cell.0).max()) else {
        return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
    };
    let first_column = cells.iter().map(|cell| cell.1).min().unwrap_or(0);
    let last_column = cells.iter().map(|cell| cell.1).max().unwrap_or(0);
    let width = u64::from(last_column - first_column + 1);
    let height = u64::from(rows.1 - rows.0 + 1);
    if width * height > MAX_CELLS {
        return Err(refused(format!(
            "the sheet's used range holds more than {MAX_CELLS} cells"
        )));
    }
    let first_row = rows.0 + u32::from(has_header);
    let count = (rows.1 + 1).saturating_sub(first_row) as usize;
    cells.sort_by_key(|cell| (cell.1, cell.0));
    let mut headers = vec![String::new(); width as usize];
    let mut columns: Vec<Vec<Option<Cell>>> = vec![Vec::new(); width as usize];
    for (row, column, value) in cells {
        let index = (column - first_column) as usize;
        if has_header && row == rows.0 {
            headers[index] = text(&value);
            continue;
        }
        let values = &mut columns[index];
        values.resize((row - first_row) as usize, None);
        values.push(Some(value));
    }
    let names = match has_header {
        true => unique_names(headers),
        false => unique_names(vec![String::new(); width as usize]),
    };
    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays = Vec::with_capacity(columns.len());
    for (name, mut values) in names.into_iter().zip(columns) {
        values.resize(count, None);
        let (data_type, array) = column(&values);
        fields.push(Field::new(
            name,
            data_type,
            array.null_count() > 0 || count == 0,
        ));
        arrays.push(array);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(count));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), arrays, &options)
        .map_err(|error| QueryError::Failed(error.to_string()))
}

/// A cell as text: header names and the values of a text column.
fn text(cell: &Cell) -> String {
    match cell {
        Cell::Bool(value) => value.to_string(),
        Cell::Int(value) => value.to_string(),
        Cell::Float(value) => value.to_string(),
        Cell::Stamp(micros) if micros.rem_euclid(DAY_MICROS) == 0 => {
            let days = micros.div_euclid(DAY_MICROS) as i32;
            date32_to_datetime(days).map_or_else(|| micros.to_string(), |at| at.date().to_string())
        }
        Cell::Stamp(micros) => timestamp_us_to_datetime(*micros).map_or_else(
            || micros.to_string(),
            |at| at.format("%Y-%m-%dT%H:%M:%S%.f").to_string(),
        ),
        Cell::Text(text) => text.clone(),
    }
}

/// The inferred type of one column and its values in that type.
fn column(values: &[Option<Cell>]) -> (DataType, ArrayRef) {
    let kind = values
        .iter()
        .flatten()
        .map(Kind::of)
        .fold(Kind::Null, Kind::widen);
    match kind {
        Kind::Bool => {
            let array: BooleanArray = (values.iter())
                .map(|cell| match cell {
                    Some(Cell::Bool(value)) => Some(*value),
                    _ => None,
                })
                .collect();
            (DataType::Boolean, Arc::new(array))
        }
        Kind::Int => {
            let array: Int64Array = (values.iter())
                .map(|cell| match cell {
                    Some(Cell::Int(value)) => Some(*value),
                    Some(Cell::Float(value)) => integral(*value),
                    _ => None,
                })
                .collect();
            (DataType::Int64, Arc::new(array))
        }
        Kind::Float => {
            let array: Float64Array = (values.iter())
                .map(|cell| match cell {
                    Some(Cell::Int(value)) => Some(*value as f64),
                    Some(Cell::Float(value)) => Some(*value),
                    _ => None,
                })
                .collect();
            (DataType::Float64, Arc::new(array))
        }
        Kind::Date => {
            let array: Date32Array = (values.iter())
                .map(|cell| match cell {
                    Some(Cell::Stamp(micros)) => Some(micros.div_euclid(DAY_MICROS) as i32),
                    _ => None,
                })
                .collect();
            (DataType::Date32, Arc::new(array))
        }
        Kind::Stamp => {
            let array: TimestampMicrosecondArray = (values.iter())
                .map(|cell| match cell {
                    Some(Cell::Stamp(micros)) => Some(*micros),
                    _ => None,
                })
                .collect();
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                Arc::new(array),
            )
        }
        // A column without a value is text, so a later file can fill it.
        Kind::Text | Kind::Null => {
            let array: StringArray = values.iter().map(|cell| cell.as_ref().map(text)).collect();
            (DataType::Utf8, Arc::new(array))
        }
    }
}

/// A date or timestamp column as microseconds since 1970-01-01 in its own clock, or UTC.
fn microseconds(
    array: &ArrayRef,
) -> Result<TimestampMicrosecondArray, datafusion::arrow::error::ArrowError> {
    let zone = match array.data_type() {
        DataType::Timestamp(_, zone) => zone.clone(),
        _ => None,
    };
    let target = DataType::Timestamp(TimeUnit::Microsecond, zone);
    let cast = cast(array, &target)?;
    Ok(cast.as_primitive::<TimestampMicrosecondType>().clone())
}

/// A value Excel cannot hold, such as text above 32,767 characters, refuses the file.
fn excel_error(error: rust_xlsxwriter::XlsxError) -> QueryError {
    refused(format!("the XLSX file cannot hold the result: {error}"))
}

/// Encodes whole batches as one workbook.
#[cfg(test)]
pub(crate) fn write_all(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<Vec<u8>, QueryError> {
    let mut writer = SheetWriter::new(schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, UInt64Array};

    use super::*;

    /// A workbook with an empty first sheet and a second sheet of mixed cells.
    fn workbook() -> Vec<u8> {
        let mut workbook = Workbook::new();
        workbook.add_worksheet().set_name("Empty").unwrap();
        let sheet = workbook.add_worksheet().set_name("Data").unwrap();
        let date = Format::new().set_num_format("yyyy-mm-dd");
        for (column, name) in ["id", "", "id", "ratio", "when", "flag", "mixed"]
            .iter()
            .enumerate()
        {
            sheet.write_string(0, column as u16, *name).unwrap();
        }
        // 2024-01-02 is serial 45293; its noon is a timestamp.
        let rows: [(f64, f64, f64, f64, bool); 2] = [
            (1.0, 10.0, 0.5, 45293.0, true),
            (2.0, 11.0, 2.0, 45293.5, false),
        ];
        for (offset, (id, other, ratio, when, flag)) in rows.into_iter().enumerate() {
            let row = offset as u32 + 1;
            sheet.write_number(row, 0, id).unwrap();
            sheet.write_number(row, 2, other).unwrap();
            sheet.write_number(row, 3, ratio).unwrap();
            sheet.write_number_with_format(row, 4, when, &date).unwrap();
            sheet.write_boolean(row, 5, flag).unwrap();
        }
        sheet.write_number(1, 6, 7.0).unwrap();
        sheet.write_string(2, 6, "seven").unwrap();
        workbook.save_to_buffer().unwrap()
    }

    #[test]
    fn selects_first_filled() {
        let read = read(&workbook(), None, true).unwrap();
        assert_eq!(read.sheets, ["Empty", "Data"]);
        assert_eq!(read.selected, "Data");
        assert_eq!(read.batch.num_rows(), 2);
        let empty = super::read(&workbook(), Some("Empty"), true).unwrap();
        assert_eq!((empty.batch.num_rows(), empty.batch.num_columns()), (0, 0));
        let missing = super::read(&workbook(), Some("Other"), true);
        assert!(matches!(missing, Err(QueryError::Refused(_))));
    }

    #[test]
    fn infers_widened_types() {
        let batch = read(&workbook(), Some("Data"), true).unwrap().batch;
        let schema = batch.schema();
        let found: Vec<_> = (schema.fields().iter())
            .map(|field| (field.name().as_str(), field.data_type().clone()))
            .collect();
        let stamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        assert_eq!(
            found,
            [
                ("id", DataType::Int64),
                ("col_2", DataType::Utf8),
                ("id_2", DataType::Int64),
                ("ratio", DataType::Float64),
                ("when", stamp),
                ("flag", DataType::Boolean),
                ("mixed", DataType::Utf8),
            ]
        );
        let mixed = batch.column(6).as_string::<i32>();
        assert_eq!((mixed.value(0), mixed.value(1)), ("7", "seven"));
        let when = batch.column(4).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(when.value(0), 1_704_153_600_000_000);
        assert_eq!(when.value(1) - when.value(0), DAY_MICROS / 2);
        assert_eq!(batch.column(1).null_count(), 2);
    }

    #[test]
    fn names_headerless_columns() {
        let batch = read(&workbook(), Some("Data"), false).unwrap().batch;
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.schema().field(0).name(), "col_1");
        assert_eq!(batch.schema().field(0).data_type(), &DataType::Utf8);
        assert_eq!(
            unique_names(vec!["a".into(), " ".into(), "a".into(), "a_2".into()]),
            ["a", "col_2", "a_2", "a_2_2"]
        );
    }

    #[test]
    fn rows_round_trip() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("day", DataType::Date32, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("big", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Date32Array::from(vec![Some(19_724), None])),
                Arc::new(StringArray::from(vec![Some("a"), None])),
                Arc::new(Int64Array::from(vec![Some(1 << 60), Some(3)])),
            ],
        )
        .unwrap();
        let bytes = write_all(&schema, &[batch]).unwrap();
        let read = read(&bytes, None, true).unwrap().batch;
        assert_eq!(read.num_rows(), 2);
        let types: Vec<_> = read
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        assert_eq!(
            types,
            [
                DataType::Int64,
                DataType::Date32,
                DataType::Utf8,
                DataType::Utf8
            ]
        );
        assert_eq!(
            read.column(1)
                .as_primitive::<datafusion::arrow::datatypes::Date32Type>()
                .value(0),
            19_724
        );
        assert_eq!(
            read.column(3).as_string::<i32>().value(0),
            (1i64 << 60).to_string()
        );
        assert_eq!(read.column(2).null_count(), 1);
    }

    #[test]
    fn writes_large_unsigned() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, true)]));
        let ids = UInt64Array::from(vec![Some(u64::MAX), None, Some(42)]);
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(ids)]).unwrap();
        let read = read(&write_all(&schema, &[batch]).unwrap(), None, true).unwrap();
        let ids = cast(read.batch.column(0), &DataType::Utf8).unwrap();
        let ids: Vec<_> = ids.as_string::<i32>().iter().collect();
        assert_eq!(ids, [Some("18446744073709551615"), None, Some("42")]);
    }

    #[test]
    fn refuses_other_files() {
        assert!(matches!(
            read(b"id,name\n1,a\n", None, true),
            Err(QueryError::Refused(_))
        ));
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, true)]));
        let long = StringArray::from(vec!["x".repeat(40_000)]);
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(long)]).unwrap();
        assert!(matches!(
            write_all(&schema, &[batch]),
            Err(QueryError::Refused(_))
        ));
    }
}
