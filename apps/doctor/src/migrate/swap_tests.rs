//! Tests that a node is migrated in its own folder, also with a kill between any two moves.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::bundle::tests::leftovers;
use crate::copy::tests::node_rows;
use crate::migrate::tests::OldFolder;
use crate::migrate::{MigrateRequest, Migration, migrate_from};
use crate::tests::fixtures::named_kind;
use commonstorage::{Database, OpenOptions};
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;

thread_local! {
    /// How many moves still work.
    static MOVES: Cell<usize> = const { Cell::new(usize::MAX) };
    /// A folder that is a disk of its own, which no move takes away.
    static DISK: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

/// Fails as a killed run ends, once no move is left, or as the move of a mounted folder does.
pub(super) fn count_move(from: &Path) -> std::io::Result<()> {
    if is_disk(from) {
        return Err(ErrorKind::ResourceBusy.into());
    }
    let left = MOVES.get();
    MOVES.set(left.saturating_sub(1));
    match left {
        0 => Err(std::io::Error::other("killed")),
        _ => Ok(()),
    }
}

pub(super) fn is_disk(folder: &Path) -> bool {
    DISK.with_borrow(|disk| {
        let real = |folder: &Path| folder.canonicalize().ok();
        disk.as_ref().is_some_and(|disk| real(disk) == real(folder))
    })
}

fn names(folder: &Path) -> BTreeSet<String> {
    let entries = std::fs::read_dir(folder).unwrap();
    let name = |entry: std::io::Result<std::fs::DirEntry>| {
        entry.unwrap().file_name().into_string().unwrap()
    };
    entries.map(name).collect()
}

fn request(old: &OldFolder) -> MigrateRequest {
    MigrateRequest {
        from: old.from.clone(),
        to: None,
        database: named_kind(),
        craqle_path: None,
        sync_path: None,
        open_shards: None,
        without: Default::default(),
        abandon_attempts: false,
        dry_run: false,
    }
}

fn run(request: &MigrateRequest) -> Result<Migration, BackupError> {
    migrate_from(request, None, |_| Ok(u64::MAX))
}

// One call is enough: the new node is in the folder of the old one, whose rows went aside, and files
// of buckets are where rows name them. A second call changes nothing.
#[test]
fn migrates_in_place() {
    let old = OldFolder::new(DatabaseKind::Fjall, 1);
    let graphs = old.from.with_file_name("graphs");
    std::fs::rename(old.from.join("craqle"), &graphs).unwrap();
    let sync = old.from.join("sync");
    std::fs::rename(old.from.join("document-sync"), &sync).unwrap();
    let file = old.from.join("blobstore/file");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, b"kept").unwrap();
    std::fs::create_dir(old.from.join("lost+found")).unwrap();
    // What a killed run left.
    std::fs::create_dir_all(old.from.join(".migrate-old/0")).unwrap();
    std::fs::create_dir(old.from.join(NEW_NODE)).unwrap();
    let before = node_rows(&old.from);
    let mut request = request(&old);
    request.craqle_path = Some(graphs.clone());
    request.sync_path = Some(sync);

    let done = run(&request).unwrap();

    assert!(matches!(&done, Migration::Done(output) if output.problems.is_empty()));
    let aside = old.from.join(OLD_NODE);
    assert_eq!(node_rows(&aside), before);
    assert_eq!(DatabaseKind::detect(&old.from).unwrap(), Some(named_kind()));
    assert_eq!(std::fs::read(&file).unwrap(), b"kept");
    assert_eq!(
        names(&graphs),
        BTreeSet::from([OLD_NODE, "store"].map(str::to_string))
    );
    // An old release that starts here by mistake must not begin with an empty metadata database.
    let mut stopped = vec![graphs.join("store"), old.from.join("document-sync")];
    if named_kind() != DatabaseKind::Fjall {
        stopped.push(old.from.clone());
    }
    for folder in stopped {
        assert!(Database::open(DatabaseKind::Fjall, &folder, OpenOptions::new()).is_err());
        assert!(!folder.join("version").exists());
    }
    assert!(names(&graphs.join(OLD_NODE)).contains("store"));
    let report = std::fs::read_to_string(aside.join(REPORT_FILE)).unwrap();
    assert!(report.contains("\"keyspaces\""));
    // Only these stay when somebody goes back, also a folder of another name.
    let back = std::fs::read_to_string(aside.join(BACK_FILE)).unwrap();
    let kept = format!("In {}, delete everything but", old.from.display());
    let kept = format!("{kept} `{OLD_NODE}`, `blobstore`, `lost+found`, `sync`,");
    assert!(back.contains(&kept), "{back}");
    assert!(back.contains(&format!("In {}, delete", graphs.display())));
    assert!(!leftovers(&old.from) && !old.from.join(PLACED_NODE).exists());
    let (rows, entries) = (node_rows(&old.from), names(&old.from));
    assert!(matches!(run(&request).unwrap(), Migration::Current));
    assert_eq!((node_rows(&old.from), names(&old.from)), (rows, entries));
}

// The graphs of the old node may lie on a disk of their own. They stay there, the new node counts as
// migrated, and the way back deletes none of them.
#[test]
fn mounted_store_stays() {
    for (is_apart, is_linked) in [(false, false), (true, false), (true, cfg!(unix))] {
        let old = OldFolder::new(DatabaseKind::Fjall, 1);
        let mut request = request(&old);
        let mut graphs = old.from.join("craqle");
        // The same folder, written in another way than the node folder.
        let node = old.from.file_name().unwrap();
        request.craqle_path = Some(old.from.join("..").join(node).join("craqle"));
        if is_apart {
            let apart = old.from.with_file_name("graphs");
            std::fs::rename(&graphs, &apart).unwrap();
            graphs = apart.clone();
            request.craqle_path = Some(apart);
        }
        if is_linked {
            #[cfg(unix)]
            std::os::unix::fs::symlink(&graphs, old.from.join("craqle")).unwrap();
            graphs = old.from.join("craqle");
        }
        let store = graphs.join("store");
        let before = names(&store);

        DISK.set(Some(store.clone()));
        let done = run(&request);
        DISK.set(None);

        assert!(matches!(done.unwrap(), Migration::Done(output) if output.problems.is_empty()));
        assert_eq!(names(&store.join(OLD_NODE)), before);
        assert!(matches!(run(&request).unwrap(), Migration::Current));
        let back = std::fs::read_to_string(old.from.join(OLD_NODE).join(BACK_FILE)).unwrap();
        let mut stays = vec![
            (&graphs, "`before-migration`, `store`, and"),
            (&store, "`before-migration`, and"),
        ];
        if !is_apart || is_linked {
            stays.push((&old.from, "`before-migration`, `craqle`, and"));
        }
        assert_eq!(back.matches("delete everything but").count(), 3);
        for (folder, stays) in stays {
            let folder = folder.display();
            let text = format!("In {folder}, delete everything but {stays}");
            assert!(back.contains(&text), "{back}");
        }
    }
}

// The graph folder can be a link to the folder that the settings name.
#[cfg(unix)]
#[test]
fn linked_graphs_move() {
    let old = OldFolder::new(DatabaseKind::Fjall, 1);
    let graphs = old.from.with_file_name("graphs");
    std::fs::rename(old.from.join("craqle"), &graphs).unwrap();
    std::os::unix::fs::symlink(&graphs, old.from.join("craqle")).unwrap();
    let mut request = request(&old);
    request.craqle_path = Some(graphs.clone());
    let done = run(&request).unwrap();
    assert!(matches!(done, Migration::Done(output) if output.problems.is_empty()));
    assert!(names(&graphs.join(OLD_NODE)).contains("store"));
    assert!(matches!(run(&request).unwrap(), Migration::Current));
}

#[test]
fn continues_after_kill() {
    let mut kills = 0;
    loop {
        let dir = tempfile::tempdir().unwrap();
        let (main, craqle) = (dir.path().join("node"), dir.path().join("graphs"));
        let make = |folder: &Path| {
            let made = Database::open(DatabaseKind::Fjall, folder, OpenOptions::new());
            drop(made.unwrap());
            names(folder)
        };
        let database = make(&main);
        make(&craqle.join("store"));
        make(&main.join("document-sync"));
        std::fs::create_dir(main.join("blobstore")).unwrap();
        let swap = Swap::new(&main, &craqle);
        make(&swap.target());
        std::fs::write(swap.target().join(REPORT_FILE), b"{}").unwrap();

        MOVES.set(kills);
        let killed = swap.finish();
        MOVES.set(usize::MAX);
        let is_begun = swap.is_begun().unwrap();
        if killed.is_ok() {
            assert!(!is_begun && kills > 8, "{kills}");
            break;
        }
        assert_eq!(is_begun, kills > 0);
        // The old release finds no database any more once something has moved.
        assert_eq!(main.join(OLD_MARK).is_file(), !is_begun);
        if is_begun {
            std::fs::create_dir(main.join(".migrate-copy")).unwrap();
            swap.finish().unwrap();
            swap.clear_work().unwrap();
            let mut entries = database.clone();
            entries.extend(["blobstore", "document-sync", OLD_NODE].map(str::to_string));
            assert_eq!(names(&main), entries, "{kills}");
            let mut aside = database;
            aside.extend(["document-sync", REPORT_FILE, BACK_FILE].map(str::to_string));
            assert_eq!(names(&main.join(OLD_NODE)), aside, "{kills}");
            assert_eq!(names(&craqle.join(OLD_NODE)).len(), 1, "{kills}");
            for folder in [craqle.join("store"), main.join("document-sync")] {
                assert!(folder.join(OLD_STOP).is_file(), "{kills}");
            }
            assert!(swap.check_aside().is_err());
        } else {
            // Nothing had moved, so the old node is whole and the next run begins anew.
            assert!(!swap.target().exists() && names(&main).is_superset(&database));
        }
        kills += 1;
    }
}

// A call without a folder takes those that the settings of the node name, also the old name.
#[test]
fn reads_node_settings() {
    let old = OldFolder::new(DatabaseKind::Fjall, 1);
    let settings = |name: &str| {
        let value = match name {
            "STORAGE_PATH" => "/old",
            "CRAQLE_STORAGE_PATH" => "/graphs",
            "DOCUMENT_SYNC_STORAGE_PATH" => " ",
            "ARUNA_DATABASE" => "sqlite",
            _ => return None,
        };
        Some(value.to_string())
    };
    let mut named = request(&old);
    named.read_settings(None, settings).unwrap();
    assert_eq!((&named.from, &named.craqle_path), (&old.from, &None));
    assert_eq!(named.database, DatabaseKind::Sqlite);
    let mut bare = request(&old);
    bare.from = PathBuf::new();
    assert!(bare.read_settings(None, |_| None).is_err());
    let fjall = Some(DatabaseKind::Fjall);
    bare.read_settings(fjall, settings).unwrap();
    assert_eq!(bare.from, Path::new("/old"));
    assert_eq!(bare.craqle_path, Some(PathBuf::from("/graphs")));
    assert_eq!((bare.sync_path, bare.database), (None, DatabaseKind::Fjall));
}

// A folder on a disk of its own keeps its old entries, so the way back must not delete it first.
#[test]
fn nested_disks_stay() {
    let dir = tempfile::tempdir().unwrap();
    let (main, craqle) = (dir.path().join("node"), dir.path().join("node/craqle"));
    for folder in [
        main.join(OLD_NODE),
        craqle.join(OLD_NODE),
        craqle.join("search"),
        main.join("document-sync").join(OLD_NODE),
    ] {
        std::fs::create_dir_all(folder).unwrap();
    }
    std::fs::write(main.join("version"), b"").unwrap();
    stop_old(&main, &craqle).unwrap();
    let back = Swap::new(&main, &craqle).way_back().unwrap();
    let step = |folder: &Path, stays: &str| {
        let text = format!(
            "In {}, delete everything but {stays}, and",
            folder.display()
        );
        assert!(back.contains(&text), "{back}");
    };
    step(&main, "`before-migration`, `craqle`, `document-sync`");
    step(&craqle, "`before-migration`");
    step(&main.join("document-sync"), "`before-migration`");
}
