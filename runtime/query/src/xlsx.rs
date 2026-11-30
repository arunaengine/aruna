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

fn refused(reason: impl Into<String>) -> QueryError {
    QueryError::Refused(reason.into())
}

/// The sheet a workbook read selected, as one batch, with the names of every sheet.
pub(crate) struct Sheet {
    pub sheets: Vec<String>,
    pub selected: String,
    pub batch: RecordBatch,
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

/// An Excel number that is an exact integer.
fn integral(value: f64) -> Option<i64> {
    let exact = value.fract() == 0.0 && value.abs() <= EXACT_INTEGER as f64;
    exact.then_some(value as i64)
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
            DataRef::SharedString(text) if text.is_empty() => continue,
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
