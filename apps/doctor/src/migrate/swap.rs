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
/// How to go back to the old release, beside the old entries.
const BACK_FILE: &str = "way-back.txt";
/// A file that every Fjall database needs. The old one goes first, and a folder has its name until the
/// last move, so the old release cannot start in between and change what a later run puts aside.
const OLD_MARK: &str = "version";
/// A folder that every Fjall database needs. Where an old database lay and none is now, a text file
/// has this name. Otherwise the old release would make an empty one there and serve without the rows.
const OLD_STOP: &str = "keyspaces";
const STOP_TEXT: &str = "This node was migrated, so an earlier release cannot start on this folder. \
     The old node lies in `before-migration` of the node folder, where `way-back.txt` tells how to go \
     back.\n";

/// The change of places in one node folder. Each step can be repeated after a kill.
pub(super) struct Swap<'a> {
    main: &'a Path,
    /// The metadata folder, unless it goes aside with the node folder.
    craqle: Option<&'a Path>,
}

impl<'a> Swap<'a> {
    pub(super) fn new(main: &'a Path, craqle: &'a Path) -> Self {
        // The settings may write one folder in two ways. Of a link only the link goes aside.
        let nested = main.join("craqle");
        let real = |folder: &Path| {
            let found = folder.canonicalize();
            found.or_else(|_| std::path::absolute(folder)).ok()
        };
        let craqle = Some(craqle).filter(|craqle| {
            **craqle != nested && (nested.is_symlink() || real(craqle) != real(&nested))
        });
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
        self.clear_work()?;
        Ok(false)
    }

    /// Removes the working folders of runs that ended. They hold copies of the old rows.
    pub(super) fn clear_work(&self) -> std::io::Result<()> {
        for entry in std::fs::read_dir(self.main)? {
            let name = entry?.file_name();
            if name.to_string_lossy().starts_with(COPY_PREFIX) || name == NEW_NODE {
                std::fs::remove_dir_all(self.main.join(name))?;
            }
        }
        Ok(())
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
            let (mark, aside) = (self.main.join(OLD_MARK), self.main.join(OLD_NODE));
            if !aside.exists() {
                std::fs::create_dir(&aside)?;
            }
            if !aside.join(OLD_MARK).exists() {
                move_entry(&mark, &aside.join(OLD_MARK))?;
            }
            if !mark.exists() {
                std::fs::create_dir(&mark)?;
            }
            set_aside(self.main, &|name| name != OLD_MARK && is_node_entry(name))?;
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
                false if name == OLD_MARK => continue,
                false => self.main.join(&name),
            };
            move_entry(&placed.join(name), &to)?;
        }
        let mark = self.main.join(OLD_MARK);
        if mark.is_dir() {
            std::fs::remove_dir(&mark)?;
        }
        // Not every database has such a file.
        if placed.join(OLD_MARK).exists() {
            move_entry(&placed.join(OLD_MARK), &mark)?;
        }
        stop_old(self.main, self.craqle.unwrap_or(&self.main.join("craqle")))?;
        std::fs::write(self.main.join(OLD_NODE).join(BACK_FILE), self.way_back()?)?;
        sync_folder(&self.main.join(OLD_NODE))?;
        sync_folder(self.main)?;
        std::fs::remove_dir(&placed)?;
        Ok(())
    }

    /// How to go back to the old release, with everything that is not of the new node by name.
    pub(super) fn way_back(&self) -> std::io::Result<String> {
        // Folders on disks of their own kept their entries, and stay for that in the node folder.
        let nested = ["craqle", "document-sync"];
        let is_nested =
            |name: &str| nested.contains(&name) && self.main.join(name).join(OLD_NODE).exists();
        let mut steps = Vec::new();
        let mut step = |folder: &Path, is_new: &dyn Fn(&str) -> bool| -> std::io::Result<()> {
            if !folder.join(OLD_NODE).exists() {
                return Ok(());
            }
            let mut stays = Vec::new();
            for entry in std::fs::read_dir(folder)? {
                let name = entry?.file_name().to_string_lossy().into_owned();
                let is_work = name == PLACED_NODE || name.starts_with(COPY_PREFIX);
                if !is_new(&name) && !is_work && name != OLD_NODE {
                    stays.push(format!("`{name}`"));
                }
            }
            stays.sort();
            stays.insert(0, format!("`{OLD_NODE}`"));
            steps.push(format!(
                "In {}, delete everything but {}, and move what is in `{OLD_NODE}` back there.",
                folder.display(),
                stays.join(", ")
            ));
            Ok(())
        };
        step(self.main, &|name| is_node_entry(name) && !is_nested(name))?;
        let nested_graphs = self.main.join("craqle");
        // Both can lead to one folder, whose entries must not go twice.
        let apart = self
            .craqle
            .filter(|craqle| craqle.canonicalize().ok() != nested_graphs.canonicalize().ok());
        for folder in [Some(&*nested_graphs), apart].into_iter().flatten() {
            let store = folder.join("store");
            let is_nested = |name: &str| name == "store" && store.join(OLD_NODE).exists();
            step(folder, &|name| {
                is_old(graph_entry(name)) && !is_nested(name)
            })?;
            step(&store, &|name| name == OLD_STOP)?;
        }
        step(&self.main.join("document-sync"), &|name| name == OLD_STOP)?;
        Ok(format!(
            "Way back, which loses what was written since: stop all nodes of the realm. {} Then \
             start the old release on all nodes.\n",
            steps.join(" ")
        ))
    }
}

/// Lets no old release begin with empty databases in the new node folder `main` and its metadata
/// folder `craqle`.
pub(super) fn stop_old(main: &Path, craqle: &Path) -> std::io::Result<()> {
    for folder in [main, &main.join("document-sync"), &craqle.join("store")] {
        let stop = folder.join(OLD_STOP);
        if !stop.exists() {
            std::fs::create_dir_all(folder)?;
            std::fs::write(&stop, STOP_TEXT)?;
        }
    }
    Ok(())
}

/// Whether the node database of any kind or something that a node makes again has this name.
fn is_node_entry(name: &str) -> bool {
    // Release 3.0.0-alpha.232 kept open writes of its file server in the first one.
    let mut kinds = DatabaseKind::DURABLE.iter();
    name == "vfs-stage" || kinds.any(|kind| is_old(node_entry(name, *kind)))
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
        let moved = match name == "craqle" && is_mounted(&from.join("store")) {
            true => Err(ErrorKind::ResourceBusy.into()),
            false => move_entry(&from, &aside.join(&name)),
        };
        match moved {
            // A folder of its own disk cannot move, but its entries can.
            Err(error) if error.kind() == ErrorKind::ResourceBusy => match name.as_str() {
                "craqle" => set_aside(&from, &|name| self::is_old(graph_entry(name)))?,
                "document-sync" | "store" => {
                    set_aside(&from, &|name| DatabaseKind::Fjall.owns_file(name))?
                }
                _ => {}
            },
            moved => moved?,
        }
    }
    sync_folder(&aside)?;
    sync_folder(folder)?;
    Ok(())
}

/// Whether `folder` is a disk of its own. A folder above it can move, but the next start mounts the
/// disk at the old place again.
fn is_mounted(folder: &Path) -> bool {
    #[cfg(test)]
    if tests::is_disk(folder) {
        return true;
    }
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    let places = mounts.lines().filter_map(|line| line.split(' ').nth(4));
    let mut places = places.map(|place| place.replace("\\040", " "));
    (folder.canonicalize()).is_ok_and(|folder| places.any(|place| folder == Path::new(&place)))
}

/// Never replaces an entry.
fn move_entry(from: &Path, to: &Path) -> std::io::Result<()> {
    if to.symlink_metadata().is_ok() {
        let message = format!("{} exists already", to.display());
        return Err(std::io::Error::new(ErrorKind::AlreadyExists, message));
    }
    #[cfg(test)]
    tests::count_move(from)?;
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
