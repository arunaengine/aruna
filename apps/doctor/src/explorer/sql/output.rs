//! Prints query rows as a text table, JSON or CSV while the query runs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::io::Write;

use rusqlite::types::Value;
use serde_json::Value as Json;

use crate::cli::SqlFormat;
use crate::explorer::ExplorerError;

/// Rows a table holds back to fit its column widths; later rows keep those widths.
const SAMPLE_ROWS: usize = 200;
/// Characters of a cell in a text table. JSON and CSV print every cell whole.
const CELL_WIDTH: usize = 80;
/// The end of a cell that was cut.
const CUT_MARK: &str = "...";

/// Prints `rows` under the names of `columns` and answers how many there were.
pub(super) fn print_rows(
    output: &mut dyn Write,
    format: SqlFormat,
    columns: &[String],
    rows: &mut dyn Iterator<Item = rusqlite::Result<Vec<Value>>>,
) -> Result<u64, ExplorerError> {
    match format {
        SqlFormat::Table => print_table(output, columns, rows),
        SqlFormat::Json => print_json(output, columns, rows),
        SqlFormat::Csv => print_csv(output, columns, rows),
    }
}

fn print_table(
    output: &mut dyn Write,
    columns: &[String],
    rows: &mut dyn Iterator<Item = rusqlite::Result<Vec<Value>>>,
) -> Result<u64, ExplorerError> {
    let cells = |row: Vec<Value>| row.iter().map(table_cell).collect::<Vec<_>>();
    let mut sample = Vec::new();
    for row in (&mut *rows).take(SAMPLE_ROWS) {
        sample.push(cells(row?));
    }
    let width = |text: &String| text.chars().count();
    let widths: Vec<usize> = (columns.iter().enumerate())
        .map(|(at, name)| {
            let widest = sample.iter().map(|row| width(&row[at])).max();
            width(name).max(widest.unwrap_or(0))
        })
        .collect();
    print_line(output, columns, &widths)?;
    let rule: Vec<_> = widths.iter().map(|width| "-".repeat(*width)).collect();
    writeln!(output, "{}", rule.join("-+-"))?;
    let mut printed = 0;
    for row in sample {
        print_line(output, &row, &widths)?;
        printed += 1;
    }
    for row in rows {
        print_line(output, &cells(row?), &widths)?;
        printed += 1;
    }
    writeln!(
        output,
        "({printed} {})",
        if printed == 1 { "row" } else { "rows" }
    )?;
    Ok(printed)
}

fn print_line(
    output: &mut dyn Write,
    cells: &[String],
    widths: &[usize],
) -> Result<(), ExplorerError> {
    let cells = cells.iter().zip(widths);
    let padded: Vec<_> = cells
        .map(|(cell, width)| format!("{cell:<width$}"))
        .collect();
    writeln!(output, "{}", padded.join(" | ").trim_end())?;
    Ok(())
}

/// One cell on one line. Control characters are escaped, so a stored name cannot steer the
/// terminal.
fn table_cell(value: &Value) -> String {
    let text: String = (plain_text(value).chars())
        .flat_map(|part| match part.is_control() {
            true => part.escape_default().collect::<Vec<_>>(),
            false => vec![part],
        })
        .take(CELL_WIDTH + 1)
        .collect();
    if text.chars().count() <= CELL_WIDTH {
        return text;
    }
    let kept: String = text.chars().take(CELL_WIDTH - CUT_MARK.len()).collect();
    kept + CUT_MARK
}

fn print_json(
    output: &mut dyn Write,
    columns: &[String],
    rows: &mut dyn Iterator<Item = rusqlite::Result<Vec<Value>>>,
) -> Result<u64, ExplorerError> {
    let names = unique_names(columns);
    let mut printed = 0;
    for row in rows {
        let row = row?;
        let fields = names.iter().cloned().zip(row.iter().map(json_cell));
        let start = if printed == 0 { "[" } else { "," };
        // One object per line keeps a long result readable and easy to filter.
        write!(output, "{start}\n  ")?;
        serde_json::to_writer(&mut *output, &Json::Object(fields.collect()))
            .map_err(std::io::Error::from)?;
        printed += 1;
    }
    writeln!(output, "{}", if printed == 0 { "[]" } else { "\n]" })?;
    Ok(printed)
}

/// Column names as object keys: a repeated name gets its position, so no cell is lost.
fn unique_names(columns: &[String]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for (at, name) in columns.iter().enumerate() {
        names.push(match names.contains(name) {
            true => format!("{name}_{}", at + 1),
            false => name.clone(),
        });
    }
    names
}

fn json_cell(value: &Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Integer(value) => Json::from(*value),
        Value::Real(value) => Json::from(*value),
        Value::Text(_) | Value::Blob(_) => Json::from(plain_text(value)),
    }
}

fn print_csv(
    output: &mut dyn Write,
    columns: &[String],
    rows: &mut dyn Iterator<Item = rusqlite::Result<Vec<Value>>>,
) -> Result<u64, ExplorerError> {
    let mut writer = csv::Writer::from_writer(output);
    writer.write_record(columns).map_err(csv_error)?;
    let mut printed = 0;
    for row in rows {
        let cells = row?;
        writer
            .write_record(cells.iter().map(plain_text))
            .map_err(csv_error)?;
        printed += 1;
    }
    writer.flush()?;
    Ok(printed)
}

fn csv_error(error: csv::Error) -> ExplorerError {
    match error.into_kind() {
        csv::ErrorKind::Io(error) => error.into(),
        kind => std::io::Error::other(format!("{kind:?}")).into(),
    }
}

fn plain_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Integer(value) => value.to_string(),
        Value::Real(value) => value.to_string(),
        Value::Text(value) => value.clone(),
        Value::Blob(value) => hex::encode(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn printed(format: SqlFormat, columns: &[&str], rows: Vec<Vec<Value>>) -> String {
        let columns: Vec<_> = columns.iter().map(ToString::to_string).collect();
        let mut output = Vec::new();
        print_rows(&mut output, format, &columns, &mut rows.into_iter().map(Ok)).unwrap();
        String::from_utf8(output).unwrap()
    }

    #[test]
    fn table_fits_cells() {
        let rows = vec![
            vec![Value::Text("a\u{1b}[2Jb".into()), Value::Integer(7)],
            vec![Value::Text("x".repeat(90)), Value::Null],
        ];
        let text = printed(SqlFormat::Table, &["name", "size"], rows);
        let lines: Vec<_> = text.lines().collect();
        assert!(lines[2].starts_with("a\\u{1b}[2Jb "));
        assert!(lines[2].ends_with("| 7"));
        assert!(lines[3].starts_with(&format!("{}...", "x".repeat(77))));
        assert_eq!(lines[4], "(2 rows)");
    }

    #[test]
    fn json_keeps_repeats() {
        let row = vec![Value::Integer(1), Value::Text("b\"".into())];
        let text = printed(SqlFormat::Json, &["key", "key"], vec![row.clone(), row]);
        let read: Json = serde_json::from_str(&text).unwrap();
        assert_eq!(read[1], serde_json::json!({ "key": 1, "key_2": "b\"" }));
        assert_eq!(printed(SqlFormat::Json, &["key"], Vec::new()), "[]\n");
    }

    #[test]
    fn csv_quotes_cells() {
        let row = vec![Value::Text("a,\"b\"\nc".into()), Value::Null];
        let text = printed(SqlFormat::Csv, &["name", "size"], vec![row]);
        assert_eq!(text, "name,size\n\"a,\"\"b\"\"\nc\",\n");
    }
}
