//! Writes the stored rows of one database of a stopped node to a file that other programs read.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::bundle::check_target_path;
use crate::cli::RawFormat;
use crate::error::CliError;
use crate::explorer::ExplorerError;
use crate::repair::node_layout::open_stopped;
use crate::storage::ensure_target_path;
use commonstorage::OpenOptions;
use commonstorage::export::{export_lines, export_sqlite};
use commonstorage::migrate::KeyspaceRows;
use std::path::PathBuf;

/// One `export-raw` invocation.
#[derive(Debug)]
pub struct RawExport {
    pub database_path: PathBuf,
    pub target_path: PathBuf,
    pub format: RawFormat,
    /// The keyspaces to write; all when it is empty.
    pub keyspaces: Vec<String>,
}

pub async fn export_raw(request: RawExport) -> Result<(), CliError> {
    let target = request.target_path.display().to_string();
    let exported = tokio::task::spawn_blocking(move || write_export(&request)).await??;
    let entries: u64 = exported.iter().map(|keyspace| keyspace.rows).sum();
    println!(
        "Raw export written: keyspaces={}, entries={entries}, target={target}",
        exported.len()
    );
    println!("It holds every secret of this database. Keep it as safe as the node itself.");
    Ok(())
}

fn write_export(request: &RawExport) -> Result<Vec<KeyspaceRows>, ExplorerError> {
    let target = &request.target_path;
    ensure_target_path(target)?;
    check_target_path(&[&request.database_path], target)
        .map_err(|error| ExplorerError::Refused(error.to_string()))?;
    let options = OpenOptions::new().read_only(true);
    let database = open_stopped(&request.database_path, options)?;
    let names: Vec<_> = request.keyspaces.iter().map(String::as_str).collect();
    let chosen = (!names.is_empty()).then_some(&names[..]);
    Ok(match request.format {
        RawFormat::Sqlite => export_sqlite(&database, target, chosen)?,
        RawFormat::JsonLines => export_lines(&database, target, chosen)?,
    })
}

#[cfg(test)]
mod tests {
    use super::{RawExport, RawFormat, write_export};
    use crate::bundle::tests::{leftovers, stopped_node};
    use crate::explorer::ExplorerError;
    use crate::tests::fixtures::open_database;
    use commonstorage::migrate::count_rows;
    use std::path::Path;

    fn request(from: &Path, to: &Path, format: RawFormat) -> RawExport {
        RawExport {
            database_path: from.to_path_buf(),
            target_path: to.to_path_buf(),
            format,
            keyspaces: Vec::new(),
        }
    }

    // The SQLite file is a database with the same rows again, and the lines count each row.
    #[test]
    fn exports_stored_rows() {
        let dir = tempfile::tempdir().unwrap();
        let source = stopped_node(dir.path()).database_dir;
        let expected = count_rows(&open_database(&source)).unwrap();
        let folder = tempfile::tempdir_in(dir.path()).unwrap();
        let file = folder.path().join("database.sqlite");
        let written = write_export(&request(&source, &file, RawFormat::Sqlite)).unwrap();
        assert_eq!(written, expected);
        assert_eq!(count_rows(&open_database(folder.path())).unwrap(), expected);

        let file = folder.path().join("node.jsonl");
        write_export(&request(&source, &file, RawFormat::JsonLines)).unwrap();
        let lines = std::fs::read_to_string(&file).unwrap().lines().count() as u64;
        let rows: u64 = expected.iter().map(|keyspace| keyspace.rows + 1).sum();
        assert_eq!(lines, rows);
        #[cfg(unix)]
        for name in ["database.sqlite", "node.jsonl"] {
            use std::os::unix::fs::PermissionsExt;
            let found = std::fs::metadata(folder.path().join(name)).unwrap();
            assert_eq!(found.permissions().mode() & 0o777, 0o600, "{name}");
        }
    }

    // A file `database.sqlite` beside the files of Fjall would hide that database from every tool.
    #[test]
    fn keeps_source_clean() {
        let dir = tempfile::tempdir().unwrap();
        let from = stopped_node(dir.path()).database_dir;
        let to = from.join("export.sqlite");
        let refused = write_export(&request(&from, &to, RawFormat::Sqlite)).unwrap_err();
        assert!(refused.to_string().contains("lies inside"), "{refused}");
        assert!(!to.exists());
    }

    #[test]
    fn refused_exports_unwritten() {
        let dir = tempfile::tempdir().unwrap();
        let from = stopped_node(dir.path()).database_dir;
        let to = dir.path().join("node.export");
        for format in [RawFormat::Sqlite, RawFormat::JsonLines] {
            let running = open_database(&from);
            let refused = write_export(&request(&from, &to, format)).unwrap_err();
            assert!(matches!(refused, ExplorerError::InUse(_)), "{refused}");
            drop(running);
            let mut unknown = request(&from, &to, format);
            unknown.keyspaces = vec!["bundle-test".to_string(), "wrong".to_string()];
            let refused = write_export(&unknown).unwrap_err();
            assert!(refused.to_string().contains("wrong"), "{refused}");
            assert!(!to.exists() && !leftovers(dir.path()));

            std::fs::write(&to, "kept").unwrap();
            assert!(write_export(&request(&from, &to, format)).is_err());
            assert_eq!(std::fs::read(&to).unwrap(), b"kept");
            std::fs::remove_file(&to).unwrap();
            unknown.keyspaces.pop();
            assert_eq!(write_export(&unknown).unwrap().len(), 1);
            std::fs::remove_file(&to).unwrap();
        }
    }
}
