//! Runs queries on an open database: one from the command line, or a prompt that reads lines.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::io::{BufRead, Write};

use rusqlite::Batch;
use rusqlite::fallible_iterator::FallibleIterator;
use rusqlite::types::Value;

use super::engine::Engine;
use super::output::print_rows;
use super::tables::VIEWS;
use crate::cli::SqlFormat;
use crate::explorer::ExplorerError;
use crate::explorer::reader::KeyRange;

const PROMPT: &str = "sql> ";
const HELP: &str = "\
Type one SQLite query per line. The database is only read.
  .tables          list the views and the tables that hold rows
  .columns TABLE   list the columns of a table
  .quit            leave (or press Ctrl-D)
SELECT * leaves out the detail columns; .columns names them. SELECT * FROM tables lists every
table and whether its raw values are shown.";

/// Runs every statement of `sql` and prints its rows.
pub(super) fn run_query(
    engine: &Engine,
    sql: &str,
    format: SqlFormat,
    output: &mut dyn Write,
) -> Result<(), ExplorerError> {
    let mut statements = Batch::new(&engine.connection, sql);
    while let Some(mut statement) = statements.next()? {
        let columns: Vec<_> = statement.column_names().map(str::to_string).collect();
        let width = columns.len();
        let mut rows = statement.query_map([], |row| {
            (0..width).map(|at| row.get::<_, Value>(at)).collect()
        })?;
        print_rows(output, format, &columns, &mut rows)?;
    }
    output.flush()?;
    Ok(())
}

/// Answers each line of `input`. `interactive` shows the prompt and goes on after an error;
/// piped input stops at the first one.
pub(super) fn run_prompt(
    engine: &Engine,
    format: SqlFormat,
    input: &mut dyn BufRead,
    output: &mut dyn Write,
    interactive: bool,
) -> Result<(), ExplorerError> {
    if interactive {
        list_tables(engine, output)?;
        writeln!(output, "\n{HELP}")?;
    }
    let mut line = String::new();
    loop {
        if interactive {
            write!(output, "{PROMPT}")?;
            output.flush()?;
        }
        line.clear();
        if input.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let mut words = line.split_whitespace();
        let answered = match (words.next(), words.next()) {
            (None, _) => Ok(()),
            (Some(".quit" | ".exit"), _) => return Ok(()),
            (Some(".help"), _) => writeln!(output, "{HELP}").map_err(Into::into),
            (Some(".tables"), _) => list_tables(engine, output),
            (Some(".columns"), Some(name)) => list_columns(engine, name, output),
            (Some(command), _) if command.starts_with('.') => Err(ExplorerError::Refused(format!(
                "no command {}; .help lists the commands",
                line.trim()
            ))),
            _ => run_query(engine, &line, format, output),
        };
        match answered {
            Err(ExplorerError::Io(error)) => return Err(error.into()),
            Err(error) if interactive => writeln!(output, "error: {error}")?,
            answered => answered?,
        }
    }
}

/// Names each view and each table with rows, with the plain columns of both.
fn list_tables(engine: &Engine, output: &mut dyn Write) -> Result<(), ExplorerError> {
    let mut lines = Vec::new();
    for view in VIEWS {
        lines.push((view.name, view.columns.to_string()));
    }
    let views = lines.len();
    let source = &engine.source;
    for table in &source.tables {
        let mut rows = source.reader.pairs(&table.name, KeyRange::all())?;
        if rows.next().transpose()?.is_some() {
            let plain = table.columns().filter(|column| !column.detail);
            let plain: Vec<_> = plain.map(|column| column.name).collect();
            lines.push((table.name.as_str(), plain.join(", ")));
        }
    }
    let width = lines.iter().map(|(name, _)| name.len()).max().unwrap_or(0);
    for (at, (name, columns)) in lines.iter().enumerate() {
        match at {
            0 => writeln!(output, "Views:")?,
            at if at == views => writeln!(output, "Tables with rows:")?,
            _ => {}
        }
        writeln!(output, "  {name:<width$}  {columns}")?;
    }
    let empty = source.tables.len() + views - lines.len();
    writeln!(output, "{empty} more tables are empty.")?;
    Ok(())
}

fn list_columns(engine: &Engine, name: &str, output: &mut dyn Write) -> Result<(), ExplorerError> {
    let name = name.trim_end_matches(';').trim_matches('"');
    if let Some(view) = VIEWS.iter().find(|view| view.name == name) {
        writeln!(output, "{}", view.columns)?;
        return Ok(());
    }
    let Some(table) = engine.source.table(name) else {
        return Err(ExplorerError::KeyspaceNotFound(name.to_string()));
    };
    let (detail, plain): (Vec<_>, Vec<_>) = table.columns().partition(|column| column.detail);
    for (title, columns) in [("columns", plain), ("detail columns", detail)] {
        let names: Vec<_> = columns.iter().map(|column| column.name).collect();
        writeln!(output, "{title}: {}", names.join(", "))?;
    }
    if let Some(reason) = table.hidden {
        writeln!(output, "value_hex stays empty: the table {reason}")?;
    }
    Ok(())
}
