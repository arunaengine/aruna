//! Answers SQL queries over a stopped node's database and exports its tables.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod columns;
mod engine;
mod export;
mod output;
mod prompt;
pub(super) mod secrets;
mod tables;
#[cfg(test)]
mod tests;

use std::io::{BufWriter, ErrorKind, IsTerminal};
use std::path::{Path, PathBuf};

use self::engine::Engine;
use self::export::{ExportPlan, export_tables};
use self::prompt::{run_prompt, run_query};
use super::ExplorerError;
use super::reader::Reader;
use crate::cli::SqlFormat;
use crate::error::CliError;

/// Runs `query`, or reads queries line by line from standard input when there is none.
pub async fn run_sql(
    database_path: String,
    query: Option<String>,
    format: SqlFormat,
) -> Result<(), CliError> {
    let run = move || {
        let engine = Engine::open(Reader::open(&database_path)?)?;
        let output = &mut BufWriter::new(std::io::stdout().lock());
        let answered = match query {
            Some(query) => run_query(&engine, &query, format, output),
            None => {
                let mut input = std::io::stdin().lock();
                let interactive = input.is_terminal();
                run_prompt(&engine, format, &mut input, output, interactive)
            }
        };
        match answered {
            // The reader of a pipe, such as `head`, took what it wanted.
            Err(ExplorerError::Io(error)) if error.kind() == ErrorKind::BrokenPipe => Ok(()),
            answered => answered,
        }
    };
    tokio::task::spawn_blocking(run)
        .await
        .map_err(std::io::Error::other)??;
    Ok(())
}

/// Writes `tables`, or every table without a choice, to the new file `target_path`.
pub async fn export_sql(
    database_path: String,
    target_path: String,
    tables: Vec<String>,
    overwrite: bool,
) -> Result<(), CliError> {
    let run = move || {
        let engine = Engine::open(Reader::open(&database_path)?)?;
        let plan = ExportPlan {
            target: PathBuf::from(target_path),
            tables,
            overwrite,
        };
        export_tables(&engine, Path::new(&database_path), &plan)
    };
    let summary = tokio::task::spawn_blocking(run)
        .await
        .map_err(std::io::Error::other)??;
    println!("{}", serde_json::to_string_pretty(&summary)?);
    Ok(())
}
