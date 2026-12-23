//! Writes chosen tables to an SQL script for SQLite and PostgreSQL, or to an SQLite database.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, ErrorKind, Write};
use std::path::{Path, PathBuf};

use rusqlite::types::Value;
use rusqlite::{Connection, Statement, params_from_iter};
use serde::Serialize;

use super::engine::Engine;
use super::tables::{Table, VIEWS, View, quoted};
use crate::explorer::ExplorerError;

/// What an export writes and where.
pub(super) struct ExportPlan {
    pub(super) target: PathBuf,
    /// Table and view names; empty takes every keyspace the database has, and every view.
    pub(super) tables: Vec<String>,
    pub(super) overwrite: bool,
}

#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub(super) struct ExportSummary {
    pub(super) target_path: String,
    /// Rows by table.
    pub(super) tables: BTreeMap<String, u64>,
    pub(super) views: Vec<&'static str>,
}

/// Fills an owner-only temporary file beside the target and publishes it once it is complete.
pub(super) fn export_tables(
    engine: &Engine,
    database_path: &Path,
    plan: &ExportPlan,
) -> Result<ExportSummary, ExplorerError> {
    let target = &plan.target;
    let script = match target.extension().and_then(|name| name.to_str()) {
        Some("sql") => true,
        Some("db" | "sqlite" | "sqlite3") => false,
        _ => {
            return Err(ExplorerError::Refused(format!(
                "the name of {} must end in .sql for a script, or in .db, .sqlite or .sqlite3 \
                 for an SQLite database",
                target.display()
            )));
        }
    };
    if !plan.overwrite && target.exists() {
        return Err(target_exists(target));
    }
    let folder = match target.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    if folder
        .canonicalize()?
        .starts_with(database_path.canonicalize()?)
    {
        return Err(ExplorerError::Refused(format!(
            "{} lies inside the database folder",
            target.display()
        )));
    }
    let (tables, views) = chosen(engine, &plan.tables)?;
    // Every error drops the temporary file, which removes it.
    let partial = tempfile::Builder::new()
        .prefix(".sql-export-")
        .suffix(".partial")
        .tempfile_in(folder)?
        .into_temp_path();
    let mut sink = match script {
        true => Sink::script(&partial)?,
        false => Sink::database(&partial)?,
    };
    let mut summary = ExportSummary {
        target_path: target.display().to_string(),
        ..Default::default()
    };
    for table in tables {
        let rows = write_table(engine, table, &mut sink)?;
        summary.tables.insert(table.name.clone(), rows);
    }
    for view in views {
        sink.run(&view.create_sql())?;
        summary.views.push(view.name);
    }
    sink.finish()?;
    // Windows syncs a file only through a handle that may write.
    OpenOptions::new().write(true).open(&partial)?.sync_all()?;
    let published = match plan.overwrite {
        true => partial.persist(target),
        false => partial.persist_noclobber(target),
    };
    published.map_err(|failed| match failed.error.kind() {
        ErrorKind::AlreadyExists => target_exists(target),
        _ => failed.error.into(),
    })?;
    Ok(summary)
}

fn target_exists(target: &Path) -> ExplorerError {
    ExplorerError::Refused(format!(
        "{} exists already; choose another name or pass --overwrite",
        target.display()
    ))
}

/// The tables to write, in name order, and the views over them.
fn chosen<'a>(
    engine: &'a Engine,
    names: &[String],
) -> Result<(Vec<&'a Table>, Vec<&'static View>), ExplorerError> {
    let all = &engine.source.tables;
    let mut wanted = BTreeSet::new();
    let mut views = Vec::new();
    for name in names {
        if let Some(view) = VIEWS.iter().find(|view| view.name == name) {
            if !views.iter().any(|chosen: &&View| chosen.name == name) {
                views.push(view);
            }
        } else if engine.source.table(name).is_some() {
            wanted.insert(name.as_str());
        } else {
            return Err(ExplorerError::KeyspaceNotFound(name.clone()));
        }
    }
    if names.is_empty() {
        wanted.extend((all.iter()).filter_map(|table| table.stored.then_some(table.name.as_str())));
        views.extend(VIEWS);
    }
    for view in &views {
        wanted.extend(view.sources);
    }
    let tables = all.iter().map(AsRef::as_ref);
    let tables = tables.filter(|table: &&Table| wanted.contains(table.name.as_str()));
    Ok((tables.collect(), views))
}

/// Copies one table row by row, details included.
fn write_table(engine: &Engine, table: &Table, sink: &mut Sink) -> Result<u64, ExplorerError> {
    let columns: Vec<_> = table.columns().collect();
    let name = quoted(&table.name);
    let declared: Vec<_> = (columns.iter())
        .map(|column| format!("{} {}", quoted(column.name), column.kind.sql_name()))
        .collect();
    sink.run(&format!("CREATE TABLE {name} ({})", declared.join(", ")))?;
    let names: Vec<_> = columns.iter().map(|column| quoted(column.name)).collect();
    let query = format!("SELECT {} FROM {name}", names.join(", "));
    let mut statement = engine.connection.prepare(&query)?;
    let mut rows = statement.query([])?;
    let mut target = sink.rows(name, columns.len())?;
    let mut written = 0;
    while let Some(row) = rows.next()? {
        let cells = (0..columns.len()).map(|at| row.get::<_, Value>(at));
        target.insert(cells.collect::<Result<_, _>>()?)?;
        written += 1;
    }
    Ok(written)
}

/// Takes the statements of an export; each kind keeps them in one transaction.
enum Sink {
    Script(BufWriter<File>),
    Database(Connection),
}

impl Sink {
    fn script(path: &Path) -> Result<Self, ExplorerError> {
        let mut file = BufWriter::new(File::create(path)?);
        file.write_all(
            b"-- Tables of an Aruna node database, for SQLite and PostgreSQL.\nBEGIN;\n",
        )?;
        Ok(Self::Script(file))
    }

    /// The file is new and unpublished until it is complete, so it needs no journal of its own.
    fn database(path: &Path) -> Result<Self, ExplorerError> {
        let connection = Connection::open(path)?;
        connection.execute_batch("PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF; BEGIN;")?;
        Ok(Self::Database(connection))
    }

    fn run(&mut self, statement: &str) -> Result<(), ExplorerError> {
        match self {
            Self::Script(file) => writeln!(file, "{statement};")?,
            Self::Database(connection) => connection.execute_batch(statement)?,
        }
        Ok(())
    }

    /// Takes the rows of the quoted `table`, which has `width` columns.
    fn rows(&mut self, table: String, width: usize) -> Result<RowSink<'_>, ExplorerError> {
        Ok(match self {
            Self::Script(file) => RowSink::Script(file, table),
            Self::Database(connection) => {
                let marks = vec!["?"; width].join(", ");
                let insert = format!("INSERT INTO {table} VALUES ({marks})");
                RowSink::Database(connection.prepare(&insert)?)
            }
        })
    }

    fn finish(self) -> Result<(), ExplorerError> {
        match self {
            Self::Script(mut file) => {
                file.write_all(b"COMMIT;\n")?;
                file.flush()?;
            }
            Self::Database(connection) => {
                connection.execute_batch("COMMIT")?;
                connection.close().map_err(|(_, error)| error)?;
            }
        }
        Ok(())
    }
}

enum RowSink<'a> {
    Script(&'a mut BufWriter<File>, String),
    Database(Statement<'a>),
}

impl RowSink<'_> {
    fn insert(&mut self, cells: Vec<Value>) -> Result<(), ExplorerError> {
        match self {
            Self::Script(file, table) => {
                let cells: Vec<_> = cells.iter().map(literal).collect();
                writeln!(file, "INSERT INTO {table} VALUES ({});", cells.join(", "))?;
            }
            Self::Database(insert) => {
                insert.execute(params_from_iter(cells))?;
            }
        }
        Ok(())
    }
}

/// A literal both databases read alike: a quote is doubled and a backslash stays itself.
fn literal(cell: &Value) -> String {
    match cell {
        Value::Null => "NULL".to_string(),
        Value::Integer(value) => value.to_string(),
        Value::Real(value) => value.to_string(),
        Value::Text(value) => format!("'{}'", value.replace('\'', "''")),
        Value::Blob(value) => format!("'{}'", hex::encode(value)),
    }
}
