//! Tests that a node of the old realm keeps every row the table names, that whatever nobody named
//! stops the run, and that a refused run leaves no new folder.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::admin_events::OpenChange;
use super::kinds::{Kind, kind_of};
use super::rows::{NewRows, OldNode, RowCount, Run};
use super::{MigrateOutput, MigrateRequest, migrate};
use crate::bundle::tests::{insert, leftovers};
use crate::copy::tests::{NodeRows, database_rows, node_rows};
use crate::repair::node_layout::open_stopped;
use crate::repair::node_state;
use crate::tests::fixtures::{built_kinds, named_kind, open_database, write_realm_node};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, JOB_KEYSPACE, NODE_STATE_KEYSPACE, RECENT_INDEX_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::structs::identity::node_layout::{LAYOUT_ROW, MIGRATION_ROW, encode_layout};
use commonstorage::backup::BackupError;
use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};
use std::path::{Path, PathBuf};

type CheckHook = Box<dyn Fn(&Path)>;

thread_local! {
    /// Runs on the new database after it was closed and before it is compared.
    pub(super) static BEFORE_CHECK: std::cell::RefCell<Option<CheckHook>> =
        const { std::cell::RefCell::new(None) };
}

/// The folders of one node of the old realm and of its migration.
pub(super) struct OldFolder {
    _dir: tempfile::TempDir,
    pub(super) from: PathBuf,
    pub(super) to: PathBuf,
}

impl OldFolder {
    pub(super) fn new(kind: DatabaseKind, number: u8) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("old"), dir.path().join("new"));
        write_realm_node(&from, kind, number);
        Self {
            _dir: dir,
            from,
            to,
        }
    }

    pub(super) fn run(&self, dry_run: bool) -> Result<MigrateOutput, BackupError> {
        let request = MigrateRequest {
            from: self.from.clone(),
            to: (!dry_run).then(|| self.to.clone()),
            craqle_path: None,
            sync_path: None,
            open_shards: None,
            dry_run,
        };
        migrate(&request, |_| Ok(u64::MAX))
    }

    pub(super) fn open(&self) -> OldNode {
        let main = open_stopped(&self.from, OpenOptions::new()).unwrap();
        let (sync, graph) = (
            self.from.join("document-sync"),
            self.from.join("craqle/store"),
        );
        OldNode::open(main, &sync, &graph).unwrap()
    }

    /// Runs only the step of the keyspace `name`, and answers the rows it writes.
    pub(super) fn step(&self, name: &str) -> Stepped {
        let old = self.open();
        let database = Database::memory();
        let mut run = Run::new(&old, NewRows::stored(database.clone()));
        let Some(Kind::Step(step)) = kind_of(name) else {
            panic!("{name} has no step");
        };
        step(&mut run, name).unwrap();
        run.new.finish().unwrap();
        Stepped {
            rows: database_rows(&database),
            unreadable: run.counts.iter().filter_map(RowCount::problem).collect(),
            open_changes: run.open_changes,
            notes: run.notes,
        }
    }

    /// The problems of a dry run and of a real one, which leaves nothing behind if it has any.
    fn problems(&self) -> Vec<String> {
        let found = self.run(true).unwrap().problems;
        assert_eq!(self.run(false).unwrap().problems, found);
        assert_eq!(self.to.exists(), found.is_empty());
        assert!(!leftovers(self.from.parent().unwrap()));
        found
    }

    /// Clears the rows that a step moves, so that the others can be compared.
    fn clear_steps(&self) {
        let folders = [
            ("", ""),
            ("craqle/store", "graph/"),
            ("document-sync", "sync/"),
        ];
        for (folder, prefix) in folders {
            let database = open_database(self.from.join(folder));
            for name in database.keyspace_names().unwrap() {
                if let Some(Kind::Step(_)) = kind_of(&format!("{prefix}{name}")) {
                    let rows = database.keyspace(&name, KeyspaceOptions::default());
                    rows.unwrap().clear().unwrap();
                }
            }
        }
    }
}

/// What one step wrote and told.
pub(super) struct Stepped {
    pub(super) rows: NodeRows,
    pub(super) unreadable: Vec<String>,
    pub(super) open_changes: Vec<OpenChange>,
    pub(super) notes: Vec<String>,
}

#[test]
fn knows_old_nodes() {
    for number in 1..=6 {
        let old = OldFolder::new(named_kind(), number);
        let mut odd = old.problems();
        // The nodes of the second realm were stopped while shards moved.
        let is_moving = |problem: &String| problem.contains("placement changes are not finished");
        assert_eq!(odd.iter().any(is_moving), number > 3, "node {number}");
        odd.retain(|problem| !is_moving(problem));
        assert_eq!(odd, Vec::<String>::new(), "node {number}");
    }
}

#[test]
fn keeps_named_rows() {
    for kind in built_kinds() {
        let old = OldFolder::new(kind, 1);
        old.clear_steps();
        let before = node_rows(&old.from);

        let output = old.run(false).unwrap();

        assert_eq!(output.problems, Vec::<String>::new());
        assert_eq!(node_rows(&old.from), before, "the old node is only read");
        let mut kept = before;
        kept.retain(|(name, _), _| matches!(kind_of(name), Some(Kind::Keep | Kind::Rights)));
        assert!(kept.keys().any(|(name, _)| name == AUTH_KEYSPACE));
        let open = (NODE_STATE_KEYSPACE.to_string(), MIGRATION_ROW.to_vec());
        kept.insert(open, b"[]".to_vec());
        // The node announces its own usage, info and watch interest.
        let mut written = node_rows(&old.to);
        written.retain(|(name, _), _| name != SYNC_OUTBOX_KEYSPACE);
        assert_eq!(written, kept);
        assert!(!leftovers(old.from.parent().unwrap()));
    }
}

#[test]
fn stops_at_unknown() {
    let old = OldFolder::new(named_kind(), 1);
    old.clear_steps();
    // An unknown keyspace counts even without a row.
    let main = open_database(&old.from);
    drop(
        main.keyspace("new-kind", KeyspaceOptions::default())
            .unwrap(),
    );
    insert(&main, RECENT_INDEX_KEYSPACE, b"key", b"");
    drop(main);
    let sync = open_database(old.from.join("document-sync"));
    insert(&sync, "new-records", b"key", b"");
    drop(sync);
    std::fs::write(old.from.join("notes.txt"), b"").unwrap();
    std::fs::create_dir(old.from.join("craqle/other")).unwrap();
    std::fs::write(old.from.join("craqle/store/copy"), b"").unwrap();

    let problems = old.problems();

    let expected = [
        "notes.txt",
        "other",
        "copy",
        "new-kind",
        RECENT_INDEX_KEYSPACE,
        "new-records",
    ];
    assert_eq!(problems.len(), expected.len(), "{problems:?}");
    for name in expected {
        assert!(
            problems.iter().any(|problem| problem.contains(name)),
            "{name}"
        );
    }
}

#[test]
fn refuses_other_forms() {
    let old = OldFolder::new(named_kind(), 1);
    let refusal = || old.run(true).unwrap_err().to_string();
    let main = || open_database(&old.from);
    for layout in [1, 2] {
        insert(
            &main(),
            NODE_STATE_KEYSPACE,
            LAYOUT_ROW,
            &encode_layout(layout),
        );
        assert!(refusal().contains("a7e94a903a"), "{}", refusal());
    }
    insert(&main(), NODE_STATE_KEYSPACE, LAYOUT_ROW, &encode_layout(4));
    assert!(refusal().contains("newer"), "{}", refusal());
    insert(&main(), NODE_STATE_KEYSPACE, LAYOUT_ROW, &encode_layout(3));
    insert(&main(), "graph/quads", b"key", b"");
    assert!(refusal().contains("already"), "{}", refusal());
}

#[test]
fn refuses_foreign_shards() {
    let old = OldFolder::new(named_kind(), 1);
    let path = old.from.with_file_name("shards.json");
    let request = MigrateRequest {
        from: old.from.clone(),
        to: None,
        craqle_path: None,
        sync_path: None,
        open_shards: Some(path.clone()),
        dry_run: true,
    };
    let state = node_state(&open_database(&old.from)).unwrap().unwrap();
    let realm = state.realm_id.to_string();
    let reasons = [
        ("another", "the shards of realm another"),
        (&realm, "without the file of this node"),
    ];
    for (realm, reason) in reasons {
        let foreign = format!(r#"{{"realm": "{realm}", "nodes": ["another"], "shards": {{}}}}"#);
        std::fs::write(&path, foreign).unwrap();
        let refused = migrate(&request, |_| Ok(u64::MAX)).unwrap_err();
        assert!(refused.to_string().contains(reason), "{refused}");
    }
}

#[test]
fn finds_damaged_rows() {
    let old = OldFolder::new(named_kind(), 1);
    old.clear_steps();
    let damages: [fn(&Path); 3] = [
        |folder| insert(&open_database(folder), JOB_KEYSPACE, b"one more", b""),
        |folder| {
            let rows = open_database(folder).keyspace(JOB_KEYSPACE, KeyspaceOptions::default());
            let rows = rows.unwrap();
            let (key, _) = rows.iter().next().unwrap().into_inner().unwrap();
            rows.insert(key, &b"changed"[..]).unwrap();
        },
        |folder| {
            let rows = open_database(folder).keyspace(JOB_KEYSPACE, KeyspaceOptions::default());
            let rows = rows.unwrap();
            let (key, _) = rows.iter().next().unwrap().into_inner().unwrap();
            rows.remove(key).unwrap();
        },
    ];
    for damage in damages {
        BEFORE_CHECK.set(Some(Box::new(damage)));
        let error = old.run(false).unwrap_err().to_string();
        BEFORE_CHECK.set(None);
        assert!(error.contains("differs"), "{error}");
        assert!(!old.to.exists());
        assert!(!leftovers(old.from.parent().unwrap()));
    }
}
