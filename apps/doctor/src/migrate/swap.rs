//! Gives a migrated node the place of the old one inside the node folder. So a mounted folder needs
//! no other place, and files of buckets keep the paths that rows name.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::kinds::{Entry, graph_entry, node_entry};
use super::old_copy::{COPY_PREFIX, lock_database};
use super::refused;
use aruna_core::structs::identity::node_layout::{NEW_NODE, PLACED_NODE};
use commonstorage::DatabaseKind;
use commonstorage::backup::BackupError;
use std::fs::{File, TryLockError};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

/// The folder below that of the node, and below its metadata folder, that keeps the old entries.
pub(super) const OLD_NODE: &str = "before-migration";
/// What the migration did and what the operator has to know, beside the old entries.
pub(super) const REPORT_FILE: &str = "report.json";

/// The change of places in one node folder. Each step can be repeated after a kill.
pub(super) struct Swap<'a> {
    main: &'a Path,
    /// The metadata folder, unless it goes aside with the node folder.
    craqle: Option<&'a Path>,
}

impl<'a> Swap<'a> {
    pub(super) fn new(main: &'a Path, craqle: &'a Path) -> Self {
        let craqle = Some(craqle).filter(|craqle| **craqle != main.join("craqle"));
        Self { main, craqle }
    }

    /// Where the finished new node waits for its place.
    pub(super) fn target(&self) -> PathBuf {
        self.main.join(NEW_NODE)
    }

    pub(super) fn report(&self) -> PathBuf {
        self.main.join(OLD_NODE).join(REPORT_FILE)
    }

    /// Answers whether an earlier run had begun to move entries, and removes what one left behind
    /// that had not. The old release may have run since then, so its new folder is worth nothing.
    pub(super) fn is_begun(&self) -> Result<bool, BackupError> {
        let has_old = holds_entries(&self.main.join(OLD_NODE))?;
        if self.main.join(PLACED_NODE).exists() || has_old && self.target().exists() {
            return Ok(true);
        }
        if DatabaseKind::detect(self.main)? != Some(DatabaseKind::Fjall) {
            return Ok(false);
        }
        let _lock = lock_database(self.main)?;
        for entry in std::fs::read_dir(self.main)? {
            let name = entry?.file_name();
            if name.to_string_lossy().starts_with(COPY_PREFIX) || name == NEW_NODE {
                std::fs::remove_dir_all(self.main.join(name))?;
            }
        }
        Ok(false)
    }

    /// Refuses a node whose old entries would mix with those of an earlier migration.
    pub(super) fn check_aside(&self) -> Result<(), BackupError> {
        for folder in [Some(self.main), self.craqle].into_iter().flatten() {
            let aside = folder.join(OLD_NODE);
            if holds_entries(&aside)? {
                return Err(refused(format!(
                    "{} holds an old node already. Move it to another place first",
                    aside.display()
                )));
            }
        }
        Ok(())
    }

    /// Moves the old entries aside and the new ones to their places. A node refuses to start until
    /// this is done.
    pub(super) fn finish(&self) -> Result<(), BackupError> {
        self.move_entries().map_err(|error| {
            refused(format!(
                "the old node and the new one change their places, which stopped: {error}. Run this \
                 command again to finish it"
            ))
        })
    }

    fn move_entries(&self) -> Result<(), BackupError> {
        let (new, placed) = (self.target(), self.main.join(PLACED_NODE));
        let is_waiting = new.exists();
        let _lock = lock_folder(if is_waiting { &new } else { &placed })?;
        if is_waiting {
            let kind = DatabaseKind::Fjall;
            // Release 3.0.0-alpha.232 kept open writes of its file server there.
            let old = |name: &str| name == "vfs-stage" || is_old(node_entry(name, kind));
            set_aside(self.main, &old)?;
            if let Some(craqle) = self.craqle.filter(|craqle| craqle.exists()) {
                set_aside(craqle, &|name| is_old(graph_entry(name)))?;
            }
            move_entry(&new, &placed)?;
            sync_folder(self.main)?;
        }
        for entry in std::fs::read_dir(&placed)? {
            let name = entry?.file_name();
            let to = match name == REPORT_FILE {
                true => self.report(),
                false => self.main.join(&name),
            };
            move_entry(&placed.join(name), &to)?;
        }
        sync_folder(&self.main.join(OLD_NODE))?;
        sync_folder(self.main)?;
        std::fs::remove_dir(&placed)?;
        Ok(())
    }

    /// How to go back to the old release.
    pub(super) fn way_back(&self) -> String {
        let folders = [Some(self.main), self.craqle];
        let folders = folders.into_iter().flatten();
        let names: Vec<_> = folders.map(|name| name.display().to_string()).collect();
        format!(
            "Way back, which loses what was written since: stop all nodes of the realm. In {}, \
             delete the new entries (all but {OLD_NODE} and files of buckets) and move those of \
             {OLD_NODE} back. Then start the old release",
            names.join(" and in ")
        )
    }
}

/// Locks the folder `new` against a second run, which would move the same entries.
fn lock_folder(new: &Path) -> Result<Option<File>, BackupError> {
    let Ok(folder) = File::open(new) else {
        // Windows opens no folder as a file.
        return Ok(None);
    };
    match folder.try_lock() {
        Err(TryLockError::WouldBlock) => Err(refused(format!(
            "another run works on {} right now",
            new.display()
        ))),
        // Some file systems lock no folders, and a second run is an accident at most.
        _ => Ok(Some(folder)),
    }
}

/// Entries that neither the migration nor its operator has to look at.
pub(super) fn is_own(name: &str) -> bool {
    [OLD_NODE, NEW_NODE, "lost+found"].contains(&name) || name.starts_with(COPY_PREFIX)
}

fn is_old(entry: Option<Entry>) -> bool {
    matches!(entry, Some(Entry::Database | Entry::Remade))
}

/// Moves the entries of `folder` that `is_old` names into its folder for the old node.
fn set_aside(folder: &Path, is_old: &dyn Fn(&str) -> bool) -> Result<(), BackupError> {
    let aside = folder.join(OLD_NODE);
    if !aside.exists() {
        std::fs::create_dir(&aside)?;
    }
    for entry in std::fs::read_dir(folder)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if !is_old(&name) {
            continue;
        }
        let from = folder.join(&name);
        match move_entry(&from, &aside.join(&name)) {
            // A folder of its own disk cannot move, but its entries can.
            Err(error) if error.kind() == ErrorKind::ResourceBusy => match name.as_str() {
                "craqle" => set_aside(&from, &|name| self::is_old(graph_entry(name)))?,
                "document-sync" => set_aside(&from, &|name| DatabaseKind::Fjall.owns_file(name))?,
                _ => {}
            },
            moved => moved?,
        }
    }
    sync_folder(&aside)?;
    sync_folder(folder)?;
    Ok(())
}

/// Never replaces an entry.
fn move_entry(from: &Path, to: &Path) -> std::io::Result<()> {
    if to.symlink_metadata().is_ok() {
        let message = format!("{} exists already", to.display());
        return Err(std::io::Error::new(ErrorKind::AlreadyExists, message));
    }
    #[cfg(test)]
    tests::count_move()?;
    std::fs::rename(from, to)
}

fn holds_entries(folder: &Path) -> std::io::Result<bool> {
    match std::fs::read_dir(folder) {
        Ok(mut entries) => Ok(entries.next().is_some()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// Makes the names in `folder` durable, where a folder can be opened.
fn sync_folder(folder: &Path) -> std::io::Result<()> {
    File::open(folder).map_or(Ok(()), |folder| folder.sync_all())
}

#[cfg(test)]
#[path = "swap_tests.rs"]
mod tests;
