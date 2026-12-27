//! Copies the databases of a stopped node beside its new folder. Every step works on the copy, so
//! the old folder keeps each byte and its release can go on with it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::explorer::ExplorerError;
use crate::migrate::refused;
use commonstorage::DatabaseKind;
use commonstorage::backup::BackupError;
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// How the working folder begins its name.
pub(super) const COPY_PREFIX: &str = ".migrate-";
/// The file that Fjall locks while a database is open.
const LOCK_FILE: &str = "lock";
/// The folders of Fjall whose files never change once they have their name.
const FIXED_FOLDERS: [&str; 2] = ["tables", "blobs"];

/// The working copy of the databases in some folders. It goes when it is dropped, and the old
/// databases stay locked until then.
#[derive(Debug)]
pub(super) struct OldCopy {
    folder: TempDir,
    /// The old folder of each database, and its copy.
    places: Vec<(PathBuf, PathBuf)>,
    _locks: Vec<File>,
    /// The bytes that the copy itself needs, since it cannot link to them.
    pub(super) copied_bytes: u64,
}

impl OldCopy {
    /// Locks the databases in `folders` and names their copies in a new folder in `beside`, without
    /// copying anything yet. Only Fjall databases get a copy, since no old release had another one.
    pub(super) fn plan(folders: &[&Path], beside: &Path) -> Result<Self, BackupError> {
        let mut builder = tempfile::Builder::new();
        builder.prefix(COPY_PREFIX);
        #[cfg(unix)]
        builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        let folder = builder.tempdir_in(beside).map_err(|error| {
            refused(format!(
                "no working folder can be made in {}: {error}",
                beside.display()
            ))
        })?;
        let mut copy = Self {
            folder,
            places: Vec::new(),
            _locks: Vec::new(),
            copied_bytes: 0,
        };
        for (number, from) in folders.iter().enumerate() {
            if DatabaseKind::detect(from)? != Some(DatabaseKind::Fjall) {
                continue;
            }
            copy._locks.push(lock_database(from)?);
            let to = copy.folder.path().join(number.to_string());
            std::fs::create_dir(&to)?;
            let linked = can_link(&from.join(LOCK_FILE), &to.join(LOCK_FILE))?;
            for (file, bytes) in database_files(from, DatabaseKind::Fjall)? {
                if !(linked && is_fixed(&file)) {
                    copy.copied_bytes += bytes;
                }
            }
            copy.places.push((from.to_path_buf(), to));
        }
        Ok(copy)
    }

    /// Links the files that never change and copies all others.
    pub(super) fn fill(&self) -> Result<(), BackupError> {
        println!(
            "Working on a copy in {}. A run that is killed can leave that folder behind.",
            self.folder.path().display()
        );
        for (from, to) in &self.places {
            for (file, _) in database_files(from, DatabaseKind::Fjall)? {
                let (old, new) = (from.join(&file), to.join(&file));
                if let Some(folder) = new.parent() {
                    std::fs::create_dir_all(folder)?;
                }
                if !is_fixed(&file) || std::fs::hard_link(&old, &new).is_err() {
                    std::fs::copy(&old, &new)?;
                }
            }
        }
        Ok(())
    }

    /// Where to read the database of the old folder `from`.
    pub(super) fn place(&self, from: &Path) -> PathBuf {
        let mut places = self.places.iter();
        let copy = places.find(|(old, _)| old == from);
        copy.map_or_else(|| from.to_path_buf(), |(_, copy)| copy.clone())
    }
}

/// The bytes of all files of the database in `folder`.
pub(super) fn database_bytes(folder: &Path) -> Result<u64, BackupError> {
    let Some(kind) = DatabaseKind::detect(folder)? else {
        return Ok(0);
    };
    let files = database_files(folder, kind)?.into_iter();
    Ok(files.map(|(_, bytes)| bytes).sum())
}

/// Keeps the old node from starting, as an open database does.
pub(super) fn lock_database(folder: &Path) -> Result<File, BackupError> {
    let name = || folder.display().to_string();
    let file = File::open(folder.join(LOCK_FILE))
        .map_err(|_| refused(ExplorerError::MissingDatabase(name()).to_string()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(refused(ExplorerError::InUse(name()).to_string())),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

/// Whether both folders are on one disk that knows links.
fn can_link(from: &Path, to: &Path) -> Result<bool, BackupError> {
    let linked = std::fs::hard_link(from, to).is_ok();
    if linked {
        std::fs::remove_file(to)?;
    }
    Ok(linked)
}

/// The files of the database of `kind` in `folder`, as paths below it with their sizes.
fn database_files(folder: &Path, kind: DatabaseKind) -> Result<Vec<(PathBuf, u64)>, BackupError> {
    let mut files = Vec::new();
    let mut open = vec![PathBuf::new()];
    while let Some(below) = open.pop() {
        for entry in std::fs::read_dir(folder.join(&below))? {
            let entry = entry?;
            let name = entry.file_name();
            let is_top = below.as_os_str().is_empty();
            if is_top && !kind.owns_file(&name.to_string_lossy()) {
                continue;
            }
            // The folder of a database can hold links to other disks.
            let (file, data) = (below.join(name), std::fs::metadata(entry.path())?);
            match data.is_dir() {
                true => open.push(file),
                false => files.push((file, data.len())),
            }
        }
    }
    Ok(files)
}

fn is_fixed(file: &Path) -> bool {
    let folder = file.parent().and_then(Path::file_name);
    folder.is_some_and(|folder| FIXED_FOLDERS.iter().any(|fixed| folder == *fixed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle::tests::insert;
    use crate::copy::tests::node_rows;
    use commonstorage::{Database, KeyspaceOptions, OpenOptions};
    use std::collections::BTreeMap;

    /// Every file of `folder` with its content.
    fn contents(folder: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        let files = database_files(folder, DatabaseKind::Fjall)
            .unwrap()
            .into_iter();
        let read = |(file, _): (PathBuf, u64)| {
            let content = std::fs::read(folder.join(&file)).unwrap();
            (file, content)
        };
        files.map(read).collect()
    }

    // The copy holds every row, also those that only stand in the log. Changing it leaves every
    // byte of the old folder, which nobody else can open meanwhile.
    #[test]
    fn copy_leaves_original() {
        let dir = tempfile::tempdir().unwrap();
        let (from, other) = (dir.path().join("old"), dir.path().join("notes.txt"));
        std::fs::write(&other, b"other").unwrap();
        let database = Database::open(DatabaseKind::Fjall, &from, OpenOptions::new()).unwrap();
        for number in 0..2000_u32 {
            insert(&database, "rows", &number.to_be_bytes(), &[7; 4096]);
        }
        database.trim_journal().unwrap();
        insert(&database, "rows", b"last", b"only in the log");
        drop(database);
        let before = contents(&from);
        assert!(before.keys().any(|file| is_fixed(file)), "a table exists");

        let copy = OldCopy::plan(&[&from], dir.path()).unwrap();
        copy.fill().unwrap();
        let place = copy.place(&from);
        assert_ne!(place, from);
        assert!(OldCopy::plan(&[&from], dir.path()).is_err(), "locked");
        assert_eq!(copy.place(&other), other);
        let database = Database::open_existing(&place, OpenOptions::new()).unwrap();
        let rows = database.keyspace("rows", KeyspaceOptions::default());
        rows.unwrap().clear().unwrap();
        database.trim_journal().unwrap();
        drop(database);
        assert_eq!(contents(&from), before);
        drop(copy);
        assert!(!place.exists());
        assert_eq!(node_rows(&from).len(), 2001);
    }
}
