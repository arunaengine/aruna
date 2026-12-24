//! Tests that the results of `check` tell every gap and change apart, between the nodes of the old
//! realm and between a node before and after its migration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::compare::Comparison;
use super::super::tests::OldFolder;
use super::*;
use crate::bundle::tests::insert;
use crate::copy::tests::{NodeRows, node_rows};
use crate::tests::fixtures::{built_kinds, named_kind, open_database};
use aruna_core::structs::placement::transition::TransitionStatus;
use commonstorage::{DatabaseKind, KeyspaceOptions};
use std::collections::BTreeSet;

/// The groups that node 1 and node 2 of the old realm lost. Node 3 made all of them.
static LOST_GROUPS: [[&str; 5]; 2] = [
    [
        "01MAKP28G0NFGK4B9TV8T3ZWWD",
        "01MAKP2FJ8ESTY3S8F29G8YYJF",
        "01MAKP3515Q6DQ473BWDQCZARC",
        "01MAKP3K902Z02FSCXYK0JE9D0",
        "01MAKP41V4G9GPQZJKFYR9SJ7X",
    ],
    [
        "01MAKP2PP8XE7EPA81MAWGFZ6N",
        "01MAKP2XQJ5B6TSB249MW552RS",
        "01MAKP3C9M7S2W8WYWSEWM78ER",
        "01MAKP3T85ECW2T4M5J526225W",
        "01MAKP48WMPE6C1WRXKXP7YC2A",
    ],
];

/// A node of the old realm with a file for each stored copy, and a folder for the results.
struct Checked {
    old: OldFolder,
    dir: tempfile::TempDir,
}

impl Checked {
    fn new(kind: DatabaseKind, number: u8) -> Self {
        let checked = Self {
            old: OldFolder::new(kind, number),
            dir: tempfile::tempdir().unwrap(),
        };
        for ((space, _), value) in node_rows(&checked.old.from) {
            if [
                names::BLOB_LOCATIONS_KEYSPACE,
                names::PENDING_LOCATION_KEYSPACE,
            ]
            .contains(&space.as_str())
            {
                let location: BackendLocation = decode(&value).unwrap();
                let path = checked.files().join(location.get_storage_path().unwrap());
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                let file = File::create(path).unwrap();
                file.set_len(location.stored_size()).unwrap();
            }
        }
        checked
    }

    fn files(&self) -> PathBuf {
        self.dir.path().join("files")
    }

    fn request(&self, folder: &Path) -> CheckRequest {
        CheckRequest {
            database_path: folder.to_path_buf(),
            files_at: Some(self.files()),
            ..CheckRequest::default()
        }
    }

    /// Writes the result for `folder` into the file `name`.
    fn check(&self, folder: &Path, name: &str) -> PathBuf {
        let path = self.dir.path().join(name);
        let check = Check::read(self.request(folder)).unwrap();
        check.write(File::create(&path).unwrap()).unwrap();
        path
    }

    /// The rows of the node in the form of this release, as each step of the migration writes them.
    fn new_rows(&self) -> NodeRows {
        let mut rows = NodeRows::new();
        let mut steps = BTreeSet::new();
        for ((space, key), value) in node_rows(&self.old.from) {
            match kind_of(&space) {
                Some(Kind::Keep | Kind::Rights) => {
                    rows.insert((space, key), value);
                }
                Some(Kind::Step(_)) => {
                    steps.insert(space);
                }
                Some(Kind::Drop | Kind::Absent) | None => {}
            }
        }
        for space in steps {
            let step = self.old.step(&space);
            assert_eq!(step.unreadable, Vec::<String>::new());
            rows.extend(step.rows);
        }
        for ((space, key), value) in node_rows(&self.old.from.join("craqle/store")) {
            let space = format!("{}{space}", names::GRAPH_SPACE_PREFIX);
            rows.insert((space, key), value);
        }
        rows
    }
}

fn write_rows(folder: &Path, rows: &NodeRows) {
    std::fs::create_dir_all(folder).unwrap();
    let database = open_database(folder);
    for ((space, key), value) in rows {
        insert(&database, space, key, value);
    }
}

fn of_kind(texts: &[String], kind: &str) -> Vec<String> {
    let texts = texts.iter().filter(|text| text.starts_with(kind));
    texts.cloned().collect()
}

#[test]
fn finds_missing_groups() {
    for kind in built_kinds() {
        let nodes = [1, 2, 3].map(|number| Checked::new(kind, number));
        let names = ["one", "two", "three"];
        let files = std::array::from_fn::<_, 3, _>(|at| {
            nodes[at].check(&nodes[at].old.from, &format!("{}.json", names[at]))
        });

        let found = Comparison::read(&files).unwrap();

        let missing = |at: usize, other| {
            let ids = LOST_GROUPS[at].iter();
            let at = names[at];
            ids.map(move |id| format!("group {id}: missing on {at}, there on {other} and three"))
        };
        let mut expected: Vec<_> = missing(0, "two").chain(missing(1, "one")).collect();
        expected.sort();
        assert_eq!(of_kind(&found.differences, "group "), expected);
        for kind in [
            "user ",
            "realm ",
            "revoked ",
            "vault ",
            "watch ",
            "distributed ",
        ] {
            assert_eq!(of_kind(&found.differences, kind), Vec::<String>::new());
        }
    }
}

#[test]
fn migrated_node_agrees() {
    for kind in built_kinds() {
        let node = Checked::new(kind, 1);
        let new = node.dir.path().join("new");
        write_rows(&new, &node.new_rows());
        let files = [
            node.check(&node.old.from, "before.json"),
            node.check(&new, "after.json"),
        ];

        let found = Comparison::read(&files).unwrap();

        assert_eq!(found.differences, Vec::<String>::new());
        let dropped = format!("{}: 68 rows before and 0 on after", "metadata_holders");
        assert_eq!(of_kind(&found.expected, &dropped).len(), 1);
        assert!(found.to_string().contains("YES"), "{found}");
    }
}

type Damage = (&'static str, fn(&mut NodeRows), &'static str);

/// Removes the first row of the keyspace `space`.
fn remove_row(rows: &mut NodeRows, space: &str) {
    let mut keys = rows.keys().filter(|(name, _)| name == space);
    let key = keys.next().unwrap().clone();
    rows.remove(&key);
}

/// Changes the last byte of the first value in the keyspace `space`.
fn change_row(rows: &mut NodeRows, space: &str) {
    let mut found = rows.iter_mut().filter(|((name, _), _)| name == space);
    let (_, value) = found.next().unwrap();
    *value.last_mut().unwrap() ^= 1;
}

/// Each case is a migration that went wrong, and what the operator reads then.
const DAMAGES: &[Damage] = &[
    (
        "group",
        |rows| remove_row(rows, names::GROUP_KEYSPACE),
        "changed on after: record: 1 before, none after",
    ),
    (
        "user",
        |rows| remove_row(rows, names::USER_KEYSPACE),
        "changed on after: record: 1 before, none after",
    ),
    (
        "user",
        |rows| remove_row(rows, names::SUBJECT_INDEX_KEYSPACE),
        "logins: ",
    ),
    (
        "document",
        |rows| remove_row(rows, names::EVENT_LOG_KEYSPACE),
        "events: ",
    ),
    (
        "document",
        |rows| remove_row(rows, names::CRAQLE_QUADS_KEYSPACE),
        "quads: ",
    ),
    (
        "document",
        |rows| remove_row(rows, names::DOCUMENT_LIFECYCLE_KEYSPACE),
        "delete: 1 before, none after",
    ),
    (
        "document",
        |rows| remove_row(rows, names::DOCUMENT_IRI_KEYSPACE),
        "links: ",
    ),
    (
        "persistent id",
        |rows| remove_row(rows, names::ID_MAPPING_KEYSPACE),
        "content: 1 before, none after",
    ),
    (
        "revoked token",
        |rows| {
            let mut found = (rows.iter_mut()).filter(|((name, _), _)| name == "realm_config");
            let (_, value) = found.next().unwrap();
            let mut config: RealmConfigDocument = decode(value).unwrap();
            config.revoked_tokens[0].expires_at -= LASTING_GRANT_SECS;
            *value = encoded(&config).unwrap();
        },
        "refused until: ",
    ),
    (
        "bucket",
        |rows| remove_row(rows, names::BLOB_VERSIONS_KEYSPACE),
        "versions: ",
    ),
    (
        "keyspace jobs",
        |rows| change_row(rows, names::JOB_KEYSPACE),
        "another content of rows (before against after)",
    ),
    (
        "keyspace notification_inbox",
        |rows| remove_row(rows, names::NOTIFICATION_INBOX_KEYSPACE),
        "rows: ",
    ),
    (
        "keyspace job_schedule_index",
        |rows| remove_row(rows, names::SCHEDULE_INDEX_KEYSPACE),
        "rows: ",
    ),
    (
        "after, metadata_recent_index",
        |rows| remove_row(rows, names::RECENT_INDEX_KEYSPACE),
        "1 documents that a list of documents lacks",
    ),
    (
        "after, node:default",
        |rows| {
            // A copy whose row names another file.
            let mut found = (rows.iter_mut()).filter(|((name, _), _)| name == "blob_locations");
            let (_, value) = found.next().unwrap();
            let mut location: BackendLocation = decode(value).unwrap();
            location.backend_path.push_str("-other");
            *value = encoded(&location).unwrap();
        },
        "1 stored copies without their file",
    ),
];

#[test]
fn names_each_damage() {
    let node = Checked::new(named_kind(), 1);
    let before = node.check(&node.old.from, "before.json");
    let rows = node.new_rows();
    for (number, (what, damage, text)) in DAMAGES.iter().enumerate() {
        let mut rows = rows.clone();
        damage(&mut rows);
        let new = node.dir.path().join(format!("new-{number}"));
        write_rows(&new, &rows);
        let after = node.check(&new, "after.json");

        let found = Comparison::read(&[before.clone(), after]).unwrap();

        let told = of_kind(&found.differences, what);
        assert!(
            told.iter().any(|told| told.contains(text)),
            "{what}, {text}: {found}"
        );
        assert!(found.to_string().contains("\nNO: "), "{found}");
    }
}
