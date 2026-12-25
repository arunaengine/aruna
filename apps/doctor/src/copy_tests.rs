//! Tests that a copied node holds the rows and files of its source and serves its object, and that
//! a refused or damaged copy leaves no target behind.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{BEFORE_CHECK, CopyRequest, FileCopy, copy_node};
use crate::bundle::tests::{check_serves, insert, leftovers, seed_stopped, stopped_node};
use crate::tests::fixtures::{built_kinds, env_lock, named_kind, node_env};
use crate::tests::fixtures::{open_database, open_graphs, open_sync};
use commonstorage::backup::BackupError;
use commonstorage::{Database, DatabaseKind, ErrorKind, KeyspaceOptions};
use std::collections::BTreeMap;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

/// Every row of a node, by keyspace and key.
pub(crate) type NodeRows = BTreeMap<(String, Vec<u8>), Vec<u8>>;

pub(crate) fn node_rows(root: &Path) -> NodeRows {
    database_rows(&open_database(root))
}

pub(crate) fn database_rows(database: &Database) -> NodeRows {
    let mut rows = NodeRows::new();
    for name in database.keyspace_names().unwrap() {
        let keyspace = database.keyspace(&name, KeyspaceOptions::default());
        for row in keyspace.unwrap().iter() {
            let (key, value) = row.into_inner().unwrap();
            rows.insert((name.clone(), key.to_vec()), value.to_vec());
        }
    }
    rows
}

fn request(from: &Path, to: PathBuf, kind: DatabaseKind) -> CopyRequest {
    CopyRequest {
        from: from.to_path_buf(),
        to,
        kind,
        craqle_path: None,
    }
}

fn io_kind(error: &BackupError) -> Option<std::io::ErrorKind> {
    match error {
        BackupError::Io(error) => Some(error.kind()),
        _ => None,
    }
}

// A copy to each database, and a copy of that back, hold exactly the source's rows. The source
// keeps its rows, and Irokle and Craqle open the copy.
#[test]
fn copies_every_row() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let before = node_rows(&sources.database_dir);
    for kind in built_kinds() {
        let there = dir.path().join(kind.label());
        let output = copy_node(&request(&sources.database_dir, there.clone(), kind)).unwrap();
        assert_eq!(output.stores.len(), 1);
        assert_eq!(DatabaseKind::detect(&there).unwrap(), Some(kind));
        assert!(!there.join("craqle/store").exists());
        assert_eq!(node_rows(&there), before, "{kind}");
        assert_eq!(node_rows(&sources.database_dir), before, "the source");

        let back = dir.path().join(format!("{kind}-back"));
        copy_node(&request(&there, back.clone(), named_kind())).unwrap();
        assert_eq!(node_rows(&back), before, "{kind} and back");

        let main = open_database(&there);
        open_sync(&main);
        open_graphs(&main, &there.join("craqle"));
        assert!(!leftovers(dir.path()));
    }
}

// The first open of new graph rows writes marker rows. A source without them keeps the repairs
// they stand for, so its copy has none. The sequence goes on where the source ended.
#[test]
fn adds_no_marker() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let store = open_database(&sources.database_dir);
    let graphs = |name: &String| name.starts_with("graph/");
    for name in store
        .keyspace_names()
        .unwrap()
        .iter()
        .filter(|name| graphs(name))
    {
        let keyspace = store.keyspace(name, KeyspaceOptions::default());
        keyspace.unwrap().clear().unwrap();
    }
    store.raise_sequence(1 << 40).unwrap();
    insert(&store, "graph/bundle-test", b"key", b"only");
    let sequence = store.sequence().unwrap();
    drop(store);
    for kind in built_kinds() {
        let to = dir.path().join(kind.label());
        copy_node(&request(&sources.database_dir, to.clone(), kind)).unwrap();
        let rows = node_rows(&to);
        let rows: Vec<_> = rows.keys().filter(|(name, _)| graphs(name)).collect();
        assert_eq!(rows.len(), 1, "{kind}: {rows:?}");
        let copy = open_database(&to);
        assert!(copy.sequence().unwrap() >= sequence, "{kind}");
    }
}

// Git repositories, open file server writes and the full text index are copied with their
// permissions. Locks and temporary files are not, and what is left is named.
#[test]
fn copies_node_files() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let from = &sources.database_dir;
    std::fs::create_dir_all(from.join("vfs-stage")).unwrap();
    std::fs::write(from.join("vfs-stage/stage.lock"), "open write").unwrap();
    let stages = Path::new("craqle").join("stages");
    let made = ["spool", "query-spill", "config", "craqle/range-indexes"].map(Path::new);
    for folder in made.into_iter().chain([stages.as_path()]) {
        std::fs::create_dir_all(from.join(folder)).unwrap();
    }
    let object = from.join("git/one.git/object");
    std::fs::write(&object, "object").unwrap();
    let mut permissions = std::fs::metadata(&object).unwrap().permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&object, permissions).unwrap();
    #[cfg(unix)]
    let private = PermissionsExt::from_mode(0o710);
    #[cfg(unix)]
    std::fs::set_permissions(from.join("git/one.git/refs"), private).unwrap();

    let to = dir.path().join("copy");
    let output = copy_node(&request(from, to.clone(), named_kind())).unwrap();
    assert_eq!(
        output.git,
        Some(FileCopy {
            files: 2,
            bytes: 10
        })
    );
    let git = to.join("git/one.git");
    assert_eq!(
        std::fs::read(git.join("refs/heads/main")).unwrap(),
        b"abc\n"
    );
    let copied = std::fs::metadata(git.join("object")).unwrap();
    assert!(copied.permissions().readonly());
    #[cfg(unix)]
    let folder = std::fs::metadata(git.join("refs")).unwrap();
    #[cfg(unix)]
    assert_eq!(folder.permissions().mode() & 0o777, 0o710);
    assert!(!git.join("index.lock").exists(), "Git locks stay behind");
    assert_eq!(
        output.vfs_stage,
        Some(FileCopy {
            files: 1,
            bytes: 10
        })
    );
    assert_eq!(
        std::fs::read(to.join("vfs-stage/stage.lock")).unwrap(),
        b"open write"
    );
    assert!(output.search.is_some_and(|search| search.files > 0));
    assert_eq!(output.search_error, None);
    let index_id = "craqle/search/.craqle-index-id";
    assert_eq!(
        std::fs::read(to.join(index_id)).unwrap(),
        std::fs::read(from.join(index_id)).unwrap()
    );
    let stages = stages.display().to_string();
    assert_eq!(output.left_behind, ["blobstore", "config", &stages]);
    for absent in ["blobstore", "spool", "query-spill", "craqle/range-indexes"] {
        assert!(!to.join(absent).exists(), "{absent}");
    }
    assert!(output.next_steps[1].contains("blobstore, config"));
    assert!(output.next_steps[2].contains("ARUNA_VFS_STAGE_DIR"));
    let setting = format!("ARUNA_DATABASE={}", named_kind());
    assert!(output.next_steps[3].contains(&setting));
}

// The node's own hook link is kept as a link. Any other link stops the copy, but in the full
// text index it only leaves the index out, as the node builds it again.
#[cfg(unix)]
#[test]
fn keeps_only_hooks() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let from = &sources.database_dir;
    let hooks = from.join("git/one.git/hooks");
    std::fs::create_dir_all(&hooks).unwrap();
    symlink("/run/aruna", hooks.join("pre-receive")).unwrap();
    symlink("/etc", from.join("craqle/search/outside")).unwrap();

    let to = dir.path().join("copy");
    let output = copy_node(&request(from, to.clone(), named_kind())).unwrap();
    let hook = std::fs::read_link(to.join("git/one.git/hooks/pre-receive")).unwrap();
    assert_eq!(hook, Path::new("/run/aruna"));
    assert_eq!(output.search, None);
    assert!(output.search_error.unwrap().contains("outside"));
    assert!(!to.join("craqle/search").exists());

    symlink("/etc", from.join("git/one.git/outside")).unwrap();
    let to = dir.path().join("refused");
    let refused = copy_node(&request(from, to.clone(), named_kind())).unwrap_err();
    assert_eq!(io_kind(&refused), Some(std::io::ErrorKind::Unsupported));
    assert!(!to.exists() && !leftovers(dir.path()));
}

// A full text index outside the node folder is read from there. The copy has the default layout,
// and the operator is told which setting still names the old place.
#[test]
fn copies_moved_index() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let before = node_rows(&sources.database_dir);
    let craqle = dir.path().join("moved-meta");
    std::fs::rename(&sources.craqle_path, &craqle).unwrap();
    let to = dir.path().join("copy");
    let moved = CopyRequest {
        craqle_path: Some(craqle),
        ..request(&sources.database_dir, to.clone(), named_kind())
    };
    let output = copy_node(&moved).unwrap();
    assert_eq!(node_rows(&to), before);
    assert!(
        output
            .search
            .as_ref()
            .is_some_and(|search| search.files > 0)
    );
    assert_eq!(output.left_behind, ["blobstore"]);
    let steps = output.next_steps.join("\n");
    assert!(steps.contains("CRAQLE_STORAGE_PATH"), "{steps}");
}

// A node of an earlier release is only brought here by the migration.
#[test]
fn refuses_old_stores() {
    for store in ["document-sync", "craqle/store"] {
        let dir = tempfile::tempdir().unwrap();
        let from = stopped_node(dir.path()).database_dir;
        drop(open_database(from.join(store)));
        let to = dir.path().join("copy");
        let refused = copy_node(&request(&from, to.clone(), named_kind()));
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("aruna-doctor migrate"), "{refused}");
        assert!(!to.exists() && !leftovers(dir.path()));
    }
}

// The database tells a running node, and a folder without a database is no node.
#[test]
fn refuses_running_node() {
    let dir = tempfile::tempdir().unwrap();
    let from = stopped_node(dir.path()).database_dir;
    let to = dir.path().join("copy");
    let copy = || copy_node(&request(&from, to.clone(), named_kind()));
    let running = open_database(&from);
    let refused = copy().unwrap_err();
    assert_eq!(io_kind(&refused), Some(std::io::ErrorKind::WouldBlock));
    assert!(refused.to_string().contains("stop the node"), "{refused}");
    assert!(!to.exists() && !leftovers(dir.path()));
    drop(running);
    let empty = dir.path().join("empty");
    std::fs::create_dir(&empty).unwrap();
    let refused = copy_node(&request(&empty, to.clone(), named_kind())).unwrap_err();
    assert_eq!(io_kind(&refused), Some(std::io::ErrorKind::NotFound));
    assert_eq!(std::fs::read_dir(&empty).unwrap().count(), 0);
    copy().unwrap();
}

#[test]
fn refuses_used_target() {
    let dir = tempfile::tempdir().unwrap();
    let from = stopped_node(dir.path()).database_dir;
    let to = dir.path().join("copy");
    std::fs::create_dir(&to).unwrap();
    let refused = copy_node(&request(&from, to.clone(), named_kind()));
    let kind = io_kind(&refused.unwrap_err());
    assert_eq!(kind, Some(std::io::ErrorKind::AlreadyExists));
    assert_eq!(std::fs::read_dir(&to).unwrap().count(), 0);

    let nested = from.join("copy");
    let refused = copy_node(&request(&from, nested.clone(), named_kind()));
    let kind = io_kind(&refused.unwrap_err());
    assert_eq!(kind, Some(std::io::ErrorKind::InvalidInput));
    assert!(!nested.exists() && !leftovers(&from));
}

// A row that changed, vanished or appeared between the write and the check fails the copy, which
// then leaves neither a target nor a staging folder. The source can be copied again.
#[test]
fn damaged_copy_unpublished() {
    let dir = tempfile::tempdir().unwrap();
    let from = stopped_node(dir.path()).database_dir;
    let before = node_rows(&from);
    let to = dir.path().join("copy");
    let damages: [fn(&Path); 3] = [
        |folder| insert(&open_database(folder), "bundle-test", b"key", b"changed"),
        |folder| {
            let database = open_database(folder);
            let rows = database.keyspace("bundle-test", KeyspaceOptions::default());
            rows.unwrap().remove(b"key").unwrap();
        },
        |folder| insert(&open_database(folder), "added", b"key", b"new"),
    ];
    for kind in built_kinds() {
        for damage in damages {
            BEFORE_CHECK.set(Some(Box::new(damage)));
            let refused = copy_node(&request(&from, to.clone(), kind));
            BEFORE_CHECK.set(None);
            let refused = refused.unwrap_err();
            let damaged = matches!(&refused, BackupError::Database(error)
                if error.kind() == ErrorKind::Damaged);
            assert!(damaged, "{refused}");
            assert!(!to.exists() && !leftovers(dir.path()), "{refused}");
        }
    }
    assert_eq!(node_rows(&from), before);
    copy_node(&request(&from, to, named_kind())).unwrap();
}

const CHILD_ENV: &str = "ARUNA_DOCTOR_COPY_CHILD";
const CHILD_TEST: &str = "copy::tests::child_dies_copying";
/// The exit code that tells that the child got as far as it should.
const CHILD_CODE: i32 = 77;

/// Ends its process between the write and the check, as a kill would.
#[test]
#[ignore = "spawned by killed_copy_unpublished"]
fn child_dies_copying() {
    let Some(dir) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let dir = PathBuf::from(dir);
    BEFORE_CHECK.set(Some(Box::new(|_| std::process::exit(CHILD_CODE))));
    let to = dir.join("copy");
    let _ = copy_node(&request(&dir.join("data"), to, named_kind()));
}

// A copy that dies leaves its source as it was and nothing under the name of the target. Its
// unfinished folder stays and does not stop the next copy.
#[test]
fn killed_copy_unpublished() {
    let dir = tempfile::tempdir().unwrap();
    let from = stopped_node(dir.path()).database_dir;
    let before = node_rows(&from);
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", CHILD_TEST])
        .env(CHILD_ENV, dir.path())
        .output()
        .unwrap();
    assert_eq!(child.status.code(), Some(CHILD_CODE), "{child:?}");
    let to = dir.path().join("copy");
    assert!(!to.exists());
    assert!(leftovers(dir.path()), "the unfinished folder is left");
    assert_eq!(node_rows(&from), before);
    copy_node(&request(&from, to.clone(), named_kind())).unwrap();
    assert_eq!(node_rows(&to), before);
}

// A node started on a copy, and on a copy of that copy, keeps its identity, opens its stored
// credentials and serves its object, while the source is gone.
#[tokio::test]
async fn copied_node_serves() {
    let _guard = env_lock().lock().await;
    let dir = tempfile::tempdir().unwrap();
    let (source, blobs) = (dir.path().join("source"), dir.path().join("blobs"));
    let facts = seed_stopped(dir.path(), &source, &blobs);
    let mut copies = Vec::new();
    for kind in built_kinds() {
        let there = dir.path().join(kind.label());
        let back = dir.path().join(format!("{kind}-back"));
        copy_node(&request(&source, there.clone(), kind)).unwrap();
        copy_node(&request(&there, back.clone(), named_kind())).unwrap();
        copies.extend([(there, kind), (back, named_kind())]);
    }
    std::fs::remove_dir_all(&source).unwrap();
    for (folder, kind) in copies {
        let mut env = node_env(&folder, &blobs);
        env.push(("ARUNA_DATABASE", kind.label().to_string()));
        check_serves(&env, &facts).await;
    }
}
