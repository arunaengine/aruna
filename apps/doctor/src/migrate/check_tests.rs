//! Tests that the results of `check` tell every gap and change apart, between the nodes of the old
//! realm and between a node before and after its migration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::compare::{Comparison, OpenShards};
use super::super::decide::tests::decided;
use super::super::export::tests::states_of;
use super::super::take::{TakeRequest, take_decision};
use super::super::tests::OldFolder;
use super::super::{MigrateRequest, migrate};
use super::*;
use crate::bundle::tests::insert;
use crate::copy::tests::{NodeRows, database_rows, node_rows};
use crate::tests::fixtures::{built_kinds, named_kind, open_database};
use aruna_core::compute::ExecutorCapability;
use aruna_core::credential_encryption::{CredentialEncryptionKey, open_bytes, seal_bytes};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord};
use aruna_core::metadata::deletion::SeenDelete;
use aruna_core::metadata::{MetadataLifecycleRecord, MetadataMergedRevision};
use aruna_core::structs::identity::node_layout::LAYOUT_ROW;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::PlacementSubject;
use aruna_core::structs::placement::transition::TransitionStatus;
use aruna_core::structs::storage::node_info::NodeInfoDocument;
use aruna_core::structs::storage::share::{ShareLink, ShareTarget};
use aruna_ops_data::shares::rules::opens_place;
use aruna_storage::storage::sealing::row_aad;
use commonstorage::{DatabaseKind, KeyspaceOptions};
use iroh::SecretKey;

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

    /// Ends what makes a migration refuse the node: its open placement changes and unsent events.
    fn settle(&self) {
        let main = open_database(&self.old.from);
        let configs = main.keyspace(names::REALM_CONFIG_KEYSPACE, KeyspaceOptions::default());
        let config = configs.unwrap().iter().next().unwrap().into_inner();
        let (key, config) = config.unwrap();
        let mut config: RealmConfigDocument = decode(&config).unwrap();
        config.placement_transitions.clear();
        let config = encoded(&config).unwrap();
        insert(&main, names::REALM_CONFIG_KEYSPACE, &key, &config);
        let outbox = main.keyspace(names::SYNC_OUTBOX_KEYSPACE, KeyspaceOptions::default());
        outbox.unwrap().clear().unwrap();
    }

    /// Shortens the rows that the first step of the migration ended with empty fields.
    fn shorten(&self) {
        let main = open_database(&self.old.from);
        for ((space, key), value) in database_rows(&main) {
            let short = match space.as_str() {
                names::REALM_CONFIG_KEYSPACE => value.strip_suffix(&[0; 6]).unwrap().to_vec(),
                names::ID_MAPPING_KEYSPACE => value.strip_suffix(&[0]).unwrap().to_vec(),
                names::BLOB_HEAD_KEYSPACE => {
                    let head: CurrentVersionPointer = decode(&value).unwrap();
                    encoded(&(head.version_id, head.generation, head.epoch)).unwrap()
                }
                _ => continue,
            };
            insert(&main, &space, &key, &short);
        }
    }

    /// Makes the node as it was before the first step.
    fn untouch(&self) {
        self.shorten();
        let main = open_database(&self.old.from);
        let states = main.keyspace(names::NODE_STATE_KEYSPACE, KeyspaceOptions::default());
        states.unwrap().remove(LAYOUT_ROW).unwrap();
    }

    /// The rows of the node after its migration.
    fn new_rows(&self) -> NodeRows {
        self.migrated(None)
    }

    /// The same after a comparison of all nodes that found their holders equal.
    fn compared_rows(&self, realm: RealmId) -> NodeRows {
        let open = OpenShards {
            realm: realm.to_string(),
            nodes: vec![self.old.open().node.to_string()],
            shards: ShardSet::default(),
        };
        let path = self.dir.path().join("open.json");
        open.write(&path).unwrap();
        self.migrated(Some(path))
    }

    fn migrated(&self, open_shards: Option<PathBuf>) -> NodeRows {
        let to = self.dir.path().join("migrated");
        let request = MigrateRequest {
            from: self.old.from.clone(),
            to: Some(to.clone()),
            database: named_kind(),
            craqle_path: None,
            sync_path: None,
            open_shards: open_shards.or_else(|| self.old.compared()),
            abandon_attempts: false,
            dry_run: false,
        };
        let output = migrate(&request, |_| Ok(u64::MAX)).unwrap();
        assert_eq!(output.problems, Vec::<String>::new());
        node_rows(&to)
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
    // The second one has revoked keys and encrypted buckets.
    for (kind, number) in built_kinds()
        .into_iter()
        .flat_map(|kind| [(kind, 1), (kind, 5)])
    {
        let node = Checked::new(kind, number);
        node.settle();
        let new = node.dir.path().join("new");
        write_rows(&new, &node.new_rows());
        let files = [
            node.check(&node.old.from, "before.json"),
            node.check(&new, "after.json"),
        ];

        let found = Comparison::read(&files).unwrap();

        assert_eq!(found.differences, Vec::<String>::new(), "node {number}");
        assert_eq!(of_kind(&found.expected, "metadata_holders: ").len(), 1);
        assert!(found.to_string().contains("\nYES: "), "{found}");
        let waits = format!("after, this node, {NOT_READY}");
        assert_eq!(
            of_kind(&found.notes, "after, this node, not ready"),
            [waits]
        );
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

/// The row with the metadata of the first graph, whose policy begins with whether it is public.
fn graph_row(rows: &mut NodeRows) -> (String, Vec<u8>) {
    let mut keys = rows.keys();
    let found = keys.find(|(space, key)| {
        space == names::CRAQLE_GRAPHS_KEYSPACE && (key[0], key.len()) == (b'M', 17)
    });
    found.unwrap().clone()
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
        "document",
        |rows| {
            let mut texts = rows.iter_mut();
            let found = texts.find_map(|((space, _), value)| {
                let is_text = space == names::RAW_REVISION_KEYSPACE;
                let state = is_text.then(|| decode::<ShownState>(value).unwrap());
                state.filter(|state| state.2.is_some()).zip(Some(value))
            });
            let (mut state, value) = found.unwrap();
            // The edit that the owner still has to correct.
            state.2.as_mut().unwrap().merged = Some(MetadataMergedRevision {
                jsonld: "{}".to_string(),
                findings: 1,
            });
            *value = encoded(&state).unwrap();
        },
        "another content of kept text (before against after)",
    ),
    (
        "document",
        |rows| {
            let row = graph_row(rows);
            rows.get_mut(&row).unwrap()[0] ^= 1;
        },
        "another content of graph rights (before against after)",
    ),
    (
        "document",
        |rows| {
            let row = graph_row(rows);
            rows.remove(&row);
        },
        "graph rights: 1 before, none after",
    ),
    (
        "realm settings",
        |rows| {
            let mut found = (rows.iter_mut()).filter(|((name, _), _)| name == "realm_config");
            let (_, value) = found.next().unwrap();
            let mut config: RealmConfigDocument = decode(value).unwrap();
            config.revocation_floor = 0;
            *value = encoded(&config).unwrap();
        },
        "revocation floor: ",
    ),
    (
        "after, metadata_raw_budgets",
        |rows| {
            let row = ("metadata_raw_budgets".to_string(), vec![1]);
            rows.insert(row, vec![1]);
        },
        "rows with which this release does not start: 1,",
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
        "revoked token",
        |rows| {
            let mut found = (rows.iter_mut()).filter(|((name, _), _)| name == "realm_config");
            let (_, value) = found.next().unwrap();
            let mut config: RealmConfigDocument = decode(value).unwrap();
            let token = &mut config.revoked_tokens[0].token_hash;
            let last = if token.pop() == Some('0') { '1' } else { '0' };
            token.push(last);
            *value = encoded(&config).unwrap();
        },
        "another content of token (before against after)",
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
        "documents that a list of documents lacks: 1,",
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
        "stored copies without their file: 1,",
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

// A row from before holds the joined text beside an older one, a new row shows it itself.
#[test]
fn same_text_shown() {
    let node = Checked::new(named_kind(), 1);
    let migrated = node.new_rows();
    let read = |name: &str, older: bool| {
        let mut rows = migrated.clone();
        let mut texts = rows.iter_mut();
        let found = texts.find_map(|((space, _), value)| {
            let is_text = space == names::RAW_REVISION_KEYSPACE;
            let state = is_text.then(|| decode::<ShownState>(value).unwrap());
            state.filter(|state| state.2.is_some()).zip(Some(value))
        });
        let (mut state, value) = found.unwrap();
        let shown = state.2.as_mut().unwrap();
        let jsonld = "{}".to_string();
        if !older {
            (shown.winning_event_id, shown.jsonld) = (state.1, jsonld.clone());
        }
        let findings = 1;
        shown.merged = Some(MetadataMergedRevision { jsonld, findings });
        *value = encoded(&state).unwrap();
        let folder = node.dir.path().join(name);
        write_rows(&folder, &rows);
        let check = Check::read(node.request(&folder)).unwrap();
        let facts = check.entries.into_values().flat_map(|held| held.facts);
        let texts = facts.filter(|(name, ..)| name == "shown text");
        let sums = texts.map(|(.., fact)| match fact {
            Fact::Rows(rows, sum) => (rows, sum),
            _ => panic!("texts are summed up"),
        });
        sums.collect::<Vec<_>>()
    };
    let older = read("older", true);
    assert!(!older.is_empty());
    assert_eq!(older, read("joined", false));
}

// A node that ran since its migration has deletions that name what their authors had seen. They are
// read like the ones that the migration wrote.
#[test]
fn reads_seen_deletions() {
    let node = Checked::new(named_kind(), 1);
    let mut rows = node.new_rows();
    let findings = |name: &str, rows: &NodeRows| {
        let folder = node.dir.path().join(name);
        write_rows(&folder, rows);
        let check = Check::read(node.request(&folder)).unwrap();
        let findings = check.findings().into_iter();
        let texts: Vec<_> = findings.map(|finding| format!("{finding:?}")).collect();
        texts
    };
    let before = findings("migrated", &rows);
    let mut changed = 0;
    for ((space, _), value) in &mut rows {
        if space == names::DOCUMENT_LIFECYCLE_KEYSPACE {
            let MetadataLifecycleRecord::Delete { event } = decode(value).unwrap() else {
                panic!("the migration only writes deletions here");
            };
            let delete = Box::new(SeenDelete {
                newest: event,
                seen: BTreeMap::new(),
            });
            *value = encoded(&MetadataLifecycleRecord::DeleteSeen { delete }).unwrap();
            changed += 1;
        }
    }
    assert!(changed > 0);
    assert_eq!(findings("used", &rows), before);
}

#[test]
fn tells_lost_files() {
    let node = Checked::new(named_kind(), 1);
    let rows = node_rows(&node.old.from);
    let copies = rows
        .iter()
        .filter(|((space, _), _)| space == names::BLOB_LOCATIONS_KEYSPACE);
    let copies: Vec<BackendLocation> = copies.map(|(_, value)| decode(value).unwrap()).collect();
    let path = |copy: &BackendLocation| node.files().join(copy.get_storage_path().unwrap());
    let mut filled = copies.iter().filter(|copy| copy.stored_size() > 1);
    let (gone, cut) = (filled.next().unwrap(), filled.next().unwrap());
    std::fs::remove_file(path(gone)).unwrap();
    File::create(path(cut)).unwrap().set_len(1).unwrap();

    let told = |request| {
        let mut numbers = BTreeMap::<String, u64>::new();
        for found in Check::read(request).unwrap().findings() {
            *numbers.entry(found.what).or_default() += found.number;
        }
        numbers
    };
    let request = node.request(&node.old.from);
    let found = told(request.clone());
    assert_eq!(found[NO_FILE], 1);
    assert_eq!(found["stored copies whose file has another size"], 1);
    assert!(found["versions whose file is gone or damaged"] >= 2);

    // The files hold zeros, so that no other copy has its content.
    let hashed = told(CheckRequest {
        hash_files: true,
        ..request.clone()
    });
    assert!(hashed["stored copies whose file has another content"] > 1);

    let moved = told(CheckRequest {
        files_at: Some(node.dir.path().join("elsewhere")),
        ..request
    });
    assert_eq!(moved[NO_FOLDER], copies.len() as u64);
}

// The old node may have stored its folder relative to its own place.
#[test]
fn checks_relative_root() {
    let node = Checked::new(named_kind(), 1);
    let rows = node_rows(&node.old.from);
    let mut rows = rows.iter();
    let copy = rows.find(|((space, _), _)| space == names::BLOB_LOCATIONS_KEYSPACE);
    let ((_, key), value) = copy.unwrap();
    let mut location: BackendLocation = decode(value).unwrap();
    location.backend = BackendRef::node_default();
    location.root = "blobstore".to_string();
    let request = CheckRequest {
        files_at: Some(node.dir.path().join("elsewhere")),
        ..node.request(&node.old.from)
    };
    let mut check = Check::open(request).unwrap();
    check.add_copy(key, &location).unwrap();
    assert!(check.findings().iter().any(|found| found.what == NO_FOLDER));
}

/// Every file below `folder` with its content and the time of its last change.
fn all_files(folder: &Path) -> BTreeMap<PathBuf, (Vec<u8>, std::time::SystemTime)> {
    let mut files = BTreeMap::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(all_files(&path));
        } else {
            let changed = path.metadata().unwrap().modified().unwrap();
            files.insert(path.clone(), (std::fs::read(&path).unwrap(), changed));
        }
    }
    files
}

#[test]
fn leaves_node_alone() {
    for kind in built_kinds() {
        let node = Checked::new(kind, 1);
        let new = node.dir.path().join("new");
        write_rows(&new, &node.new_rows());
        let rows = |folder: &Path| {
            let stores = ["", "document-sync", "craqle/store"].map(|store| folder.join(store));
            let stores = stores.into_iter().filter(|store| store.exists());
            stores.map(|store| node_rows(&store)).collect::<Vec<_>>()
        };
        for folder in [&node.old.from, &new] {
            let (rows_before, before) = (rows(folder), all_files(folder));
            node.check(folder, "result.json");
            // Fjall finishes at each opening what the last stop left open, which changes no row.
            if kind != DatabaseKind::Fjall {
                assert!(all_files(folder) == before, "{kind:?} changed its files");
            }
            assert!(rows(folder) == rows_before, "{kind:?} changed its rows");

            let inside = CheckRequest {
                output: Some(folder.join("result.json")),
                ..node.request(folder)
            };
            let error = write_result(inside).unwrap_err().to_string();
            assert!(error.contains("lies inside"), "{error}");
            let beside = |path: PathBuf| CheckRequest {
                database_path: node.dir.path().join("elsewhere"),
                output: Some(path.join("result.json")),
                ..CheckRequest::default()
            };
            let folder = folder.to_path_buf();
            for inside in [
                CheckRequest {
                    craqle_path: Some(folder.clone()),
                    ..beside(folder.clone())
                },
                CheckRequest {
                    sync_path: Some(folder.clone()),
                    ..beside(folder.clone())
                },
                CheckRequest {
                    files_at: Some(folder.clone()),
                    ..beside(folder.clone())
                },
            ] {
                let error = write_result(inside).unwrap_err().to_string();
                assert!(error.contains("lies inside"), "{error}");
            }
        }
    }
}

#[test]
fn refuses_running_node() {
    for kind in built_kinds() {
        let node = Checked::new(kind, 1);
        for folder in ["", "document-sync", "craqle/store"] {
            let running = open_database(node.old.from.join(folder));
            let error = Check::read(node.request(&node.old.from)).err().unwrap();
            assert!(error.to_string().contains("is in use"), "{error}");
            drop(running);
        }
    }
}

#[test]
fn refuses_unknown_data() {
    let node = Checked::new(named_kind(), 1);
    let main = open_database(&node.old.from);
    drop(main.keyspace("later", KeyspaceOptions::default()).unwrap());
    insert(&main, names::USER_KEYSPACE, b"odd", b"");
    insert(&main, names::EVENT_LOG_KEYSPACE, &[0; 32], b"odd");
    drop(main);

    let new = node.dir.path().join("new");
    let mut rows = Checked::new(named_kind(), 1).new_rows();
    rows.insert(("later".to_string(), vec![1]), Vec::new());
    write_rows(&new, &rows);
    let error = Check::read(node.request(&new)).err().unwrap().to_string();
    assert!(
        error.ends_with("\n- this command does not know the keyspace later"),
        "{error}"
    );

    let error = Check::read(node.request(&node.old.from)).err().unwrap();
    let error = error.to_string();
    for text in [
        "does not know the keyspace later",
        "1 rows of the keyspace users",
        "1 rows of the keyspace metadata_event_log",
    ] {
        assert!(error.contains(text), "{error}");
    }
}

#[test]
fn wants_own_settings() {
    let node = Checked::new(named_kind(), 1);
    let rows = node.new_rows();
    let settings = |rows: &NodeRows| {
        let mut found = rows.iter();
        let found = found.find(|((space, _), _)| space == names::REALM_CONFIG_KEYSPACE);
        let (row, value) = found.unwrap();
        (row.clone(), value.clone())
    };
    let ((space, key), value) = settings(&rows);
    let foreign = (space.clone(), vec![9; 32]);
    let mut further = rows.clone();
    further.insert(foreign.clone(), value.clone());
    let mut moved = further.clone();
    moved.remove(&(space, key));
    for (name, rows, reason) in [
        ("further", further, "not of the realm of this node"),
        ("moved", moved, "holds no settings of its realm"),
    ] {
        let folder = node.dir.path().join(name);
        write_rows(&folder, &rows);
        let error = Check::read(node.request(&folder)).err().unwrap();
        assert!(error.to_string().contains(reason), "{error}");
    }
}

/// The differences between the files `one` and `two` of the packed nodes 1 and 2.
fn differences(files: [PathBuf; 2]) -> Vec<String> {
    Comparison::read(&files).unwrap().differences
}

#[test]
fn expects_own_cleanups() {
    let [one, two] = [1, 2].map(|number| Checked::new(named_kind(), number));
    let first = one.check(&one.old.from, "one.json");
    let before = differences([first.clone(), two.check(&two.old.from, "two.json")]);
    let rows = node_rows(&two.old.from);
    let main = open_database(&two.old.from);
    // The second node became a holder of all deleted documents only after they had gone.
    let deletions = rows.iter().filter(|((space, _), value)| {
        space == names::DOCUMENT_LIFECYCLE_KEYSPACE && value.first() == Some(&1)
    });
    let deleted: BTreeSet<_> = deletions.map(|((_, key), _)| &key[..16]).collect();
    let events = main.keyspace(names::EVENT_LOG_KEYSPACE, KeyspaceOptions::default());
    let events = events.unwrap();
    let logged = rows
        .keys()
        .filter(|(space, key)| space == names::EVENT_LOG_KEYSPACE && deleted.contains(&key[..16]));
    let logged: Vec<_> = logged.collect();
    assert!(!logged.is_empty());
    for (_, key) in logged {
        events.remove(key.as_slice()).unwrap();
    }
    for ((space, key), value) in &rows {
        match space.as_str() {
            // It has cleared the ended moves away, and the maps that only those named.
            names::REALM_CONFIG_KEYSPACE => {
                let mut config: RealmConfigDocument = decode(value).unwrap();
                assert!(!config.placement_transitions.is_empty());
                let maps = config.candidate_maps.len();
                config = lasting(&config);
                assert!(config.candidate_maps.len() < maps);
                insert(&main, space, key, &encoded(&config).unwrap());
            }
            names::USER_KEYSPACE => {
                let mut user: User = decode(value).unwrap();
                user.subject_ids.reverse();
                insert(&main, space, key, &encoded(&user).unwrap());
            }
            _ => {}
        }
    }
    drop((events, main));
    let after = differences([first, two.check(&two.old.from, "two.json")]);
    assert_eq!(after, before);
}

#[test]
fn compares_pack_data() {
    let nodes = [1, 2].map(|number| Checked::new(named_kind(), number));
    let logs = nodes.each_ref().map(|node| node_rows(&node.old.from));
    let first = nodes[0].check(&nodes[0].old.from, "one.json");
    let two = &nodes[1];
    let compare = || differences([first.clone(), two.check(&two.old.from, "two.json")]);
    let before = compare();
    let (row, value) = (logs[1].iter())
        .find(|(row, value)| row.0 == names::GIT_PACK_KEYSPACE && logs[0].get(*row) == Some(value))
        .unwrap();
    // The second node packed the same data itself.
    let event_id = Ulid::from_bytes([1; 16]);
    let mut pack: GitPackRecord = decode(value).unwrap();
    (pack.event_id, pack.occurred_at_ms) = (event_id, 7);
    pack.node_id = SecretKey::from_bytes(&[5; 32]).public();
    let store = |space: &str, key: &[u8], value: Vec<u8>| {
        insert(&open_database(&two.old.from), space, key, &value);
    };
    store(&row.0, &row.1, encoded(&pack).unwrap());
    let listed = logs[1].iter().find_map(|((space, key), value)| {
        let is_entry = space == names::SHARD_MANIFEST_KEYSPACE;
        let entry: ShardManifestEntry = is_entry.then(|| decode(value).unwrap())?;
        (matches!(entry.target, DocumentTarget::GitPack { .. })
            && entry.target.storage_key().as_ref() == row.1.as_slice())
        .then_some((key, entry))
    });
    let (key, mut entry) = listed.unwrap();
    entry.revision.event_id = event_id;
    store(
        names::SHARD_MANIFEST_KEYSPACE,
        key,
        encoded(&entry).unwrap(),
    );
    assert_eq!(compare(), before);

    let mut other = pack.bytes.to_vec();
    *other.last_mut().unwrap() ^= 1;
    pack.bytes = other.into();
    store(&row.0, &row.1, encoded(&pack).unwrap());
    let after = compare();
    let new: Vec<_> = after.iter().filter(|line| !before.contains(line)).collect();
    assert_eq!(new.len(), 1, "{new:?}");
    assert!(new[0].contains("another content of Git packs"), "{new:?}");
}

#[test]
fn compares_restated_edits() {
    let nodes = [1, 2].map(|number| Checked::new(named_kind(), number));
    let logs = nodes.each_ref().map(|node| node_rows(&node.old.from));
    // A document with a graph on both nodes, which got an edit before release 3.0.0-alpha.134.
    let has_document = |key: &[u8]| {
        let index = (
            names::DOCUMENT_INDEX_KEYSPACE.to_string(),
            key[..16].to_vec(),
        );
        logs.iter().all(|rows| rows.contains_key(&index))
    };
    let create = logs[0].iter().find(|(row, value)| {
        row.0 == names::EVENT_LOG_KEYSPACE
            && logs[1].get(*row) == Some(value)
            && has_document(&row.1)
    });
    let ((_, key), value) = create.unwrap();
    type Head = (Ulid, MetadataRegistryRecord, UserId, NodeId);
    let (head, _) = postcard::take_from_bytes::<Head>(value).unwrap();
    let event_id = Ulid::from_parts(head.0.timestamp_ms() + 1, 1);
    let replaced = (2_u8, "{}", 7_u64);
    // The entry has other readers by now, which the new form of the edit takes over.
    let then = MetadataRegistryRecord {
        public: !head.1.public,
        ..head.1.clone()
    };
    let edit = encoded(&((event_id, then, head.2, head.3), replaced)).unwrap();
    let key = [&key[..16], &event_id.to_bytes()].concat();
    let row = (names::EVENT_LOG_KEYSPACE.to_string(), key);
    // The old release wrote a checkpoint of its own later.
    let later = Ulid::from_parts(head.0.timestamp_ms() + 2, 1);
    let mut state = GraphReplicaSnapshot {
        graph: craqle::GraphId::new(&head.1.graph_iri),
        clock: VectorClock::new(),
        quads: Vec::new(),
    };
    state.clock.0.insert(craqle::ActorId([5; 32]), 3);
    let nobody = UserId::nil(head.1.realm_id);
    let written = |number: u8, state: Option<&GraphReplicaSnapshot>| {
        encoded(&((later, &head.1, nobody, head.3), number, state, 8_u64)).unwrap()
    };
    let own = [&row.1[..16], &later.to_bytes()].concat();
    let own = (row.0.clone(), own);
    let mut new = nodes.each_ref().map(|node| {
        let main = open_database(&node.old.from);
        insert(&main, &row.0, &row.1, &edit);
        insert(&main, &own.0, &own.1, &written(6, Some(&state)));
        drop(main);
        node.compared_rows(head.1.realm_id)
    });
    assert_eq!(new[0][&own], written(3, Some(&state)));
    let mut lost = new[0].clone();
    lost.insert(own, written(3, None));
    let mut checked = |name: &str, change: &dyn Fn(&mut GraphReplicaSnapshot)| {
        type Restated = (Head, u8, Option<GraphReplicaSnapshot>, u64);
        let value = new[1].get_mut(&row).unwrap();
        let mut event: Restated = decode(value).unwrap();
        change(event.2.as_mut().unwrap());
        *value = encoded(&event).unwrap();
        let folders = nodes.each_ref().map(|node| node.dir.path().join(name));
        let files = std::array::from_fn::<_, 2, _>(|at| {
            write_rows(&folders[at], &new[at]);
            nodes[at].check(&folders[at], &format!("{name}-{at}.json"))
        });
        let mut found = differences(files.clone());
        found.retain(|text| text.contains(GRAPH_STATE));
        (files, found)
    };
    // The second node also knows an actor without a change.
    let (files, found) = checked("same", &|state| {
        state.clock.0.insert(craqle::ActorId([5; 32]), 0);
    });
    assert_eq!(found, Vec::<String>::new());
    let old = nodes[0].check(&nodes[0].old.from, "old.json");
    let [first, _] = files;
    assert_eq!(differences([old.clone(), first]), Vec::<String>::new());
    let folder = nodes[0].dir.path().join("lost");
    write_rows(&folder, &lost);
    let found = differences([old, nodes[0].check(&folder, "lost.json")]);
    assert!(
        found.len() == 1 && found[0].contains(&later.to_string()),
        "{found:?}"
    );
    let (files, found) = checked("other", &|state| {
        state.clock.0.insert(craqle::ActorId([5; 32]), 1);
    });
    assert_eq!(found.len(), 1, "{found:?}");
    // Other readers of the document itself are found by its entry.
    let mut opened = new[1].clone();
    let entry = metadata_registry_key(head.1.group_id, head.1.document_id).to_vec();
    let entry = opened.get_mut(&(names::METADATA_INDEX_KEYSPACE.to_string(), entry));
    let entry = entry.unwrap();
    let mut record: MetadataRegistryRecord = decode(entry).unwrap();
    record.public = !record.public;
    *entry = encoded(&record).unwrap();
    let folder = nodes[1].dir.path().join("opened");
    write_rows(&folder, &opened);
    let [first, _] = files;
    let found = differences([first, nodes[1].check(&folder, "opened.json")]);
    let document = format!("document {}: ", head.1.document_id);
    let document = found.iter().find(|text| text.starts_with(&document));
    let document = document.expect("a difference of the document");
    assert!(document.contains("another content of record"), "{document}");
}

#[tokio::test]
async fn expects_the_decision() {
    let (nodes, cut) = decided([1, 2, 3]);
    let dir = tempfile::tempdir().unwrap();
    let check = |folder: &Path, name: String| {
        let path = dir.path().join(name);
        let request = CheckRequest {
            database_path: folder.to_path_buf(),
            ..CheckRequest::default()
        };
        let check = Check::read(request).unwrap();
        check.write(File::create(&path).unwrap()).unwrap();
        path
    };
    let mut files = Vec::new();
    for (number, (folder, _)) in nodes.iter().enumerate() {
        files.push(check(&folder.from, format!("before-{number}")));
        let database_path = folder.to.clone();
        let cut = cut.clone();
        take_decision(TakeRequest { database_path, cut })
            .await
            .unwrap();
        files.push(check(&folder.to, format!("after-{number}")));
    }

    let found = Comparison::read(&files).unwrap();

    // The nodes lacked these groups before. Nothing else changed, and the nodes agree now.
    assert_eq!(of_kind(&found.expected, "group ").len(), 10);
    let is_odd = |text: &&String| {
        let changes = ["changed on", "is gone on", "is new on"];
        let decided = ["group ", "user ", "realm ", "revoked "];
        changes.iter().any(|change| text.contains(change))
            || decided.iter().any(|kind| text.starts_with(kind)) && text.contains("after-")
    };
    let odd: Vec<_> = found.differences.iter().filter(is_odd).collect();
    assert_eq!(odd, Vec::<&String>::new());
}

/// The whole way of one node: its new rows, what the migration told, and the comparison of the node
/// before and after it. The realm can decide with the node afterwards.
fn whole_way(node: Checked) -> (NodeRows, Vec<String>, Comparison) {
    let before = node.check(&node.old.from, "before.json");
    let output = node.old.run(false).unwrap();
    assert_eq!(output.problems, Vec::<String>::new());
    let after = node.check(&node.old.to, "after.json");
    let found = Comparison::read(&[before, after]).unwrap();
    assert!(found.to_string().contains("\nYES: "), "{found}");
    let (folder, _) = states_of(node.old);
    (node_rows(&folder.to), output.notes, found)
}

/// Opens and seals the links of the old node.
fn link_key(node: &Checked) -> CredentialEncryptionKey {
    let rows = node_rows(&node.old.from);
    let state = (
        names::NODE_STATE_KEYSPACE.to_string(),
        names::NODE_STATE_KEY.to_vec(),
    );
    let state: PersistedNodeState = decode(&rows[&state]).unwrap();
    CredentialEncryptionKey::derive(&state.net_secret_key)
}

// The old release stored of a dataset only its id. Nobody knows where its parts lay in buckets of
// other groups when the link was made, so the link opens none there.
#[test]
fn narrows_dataset_links() {
    let node = Checked::new(named_kind(), 1);
    node.settle();
    let space = names::SHARE_LINK_KEYSPACE;
    let secret = link_key(&node);
    let open = |key: &[u8], value: &[u8]| -> ShareLink {
        decode(&open_bytes(&secret, value, &row_aad(space, key)).unwrap()).unwrap()
    };
    let rows = node_rows(&node.old.from);
    let mut links = rows.iter().filter(|((name, _), _)| name == space);
    let ((_, key), value) = links.next().unwrap();
    let kept = open(key, value);
    let [id, document_id, other] = [7, 8, 9].map(|byte| Ulid::from_bytes([byte; 16]));
    for (id, revoked_at) in [(id, None), (other, Some(5_u64))] {
        let target = (3_u8, document_id);
        let secrets = (kept.secret, kept.signing_key, revoked_at);
        let made = (kept.created_by, 4_u64, "parts", None::<u64>);
        let link = (id, kept.group_id, target, kept.mode, made, &kept.password);
        let link = encoded(&(link, secrets)).unwrap();
        let key = id.to_bytes();
        let link = seal_bytes(&secret, &link, &row_aad(space, &key), [1; 24]).unwrap();
        insert(&open_database(&node.old.from), space, &key, &link);
    }

    // A later release is told of them before its first step changes the folder.
    for (release, is_told) in [(None, false), (Some(Release::Alpha232), true)] {
        let request = CheckRequest {
            release,
            ..node.request(&node.old.from)
        };
        let found = Check::read(request).unwrap().findings();
        let narrow = found.iter().any(|found| found.what == NARROW_LINKS);
        assert_eq!(narrow, is_told, "{release:?}");
    }

    let (rows, notes, found) = whole_way(node);

    let row = |id: Ulid| (space.to_string(), id.to_bytes().to_vec());
    let link = open(&id.to_bytes(), &rows[&row(id)]);
    let opens = |group| opens_place(&link, (group, true), ("data", "a.txt"), None, false);
    assert!(opens(link.group_id) && !opens(other));
    let expected = ShareLink {
        id,
        target: ShareTarget::Dataset {
            document_id,
            places: Some(Vec::new()),
            contents: Vec::new(),
        },
        created_at: 4,
        label: "parts".to_string(),
        expires_at: None,
        revoked_at: None,
        ..kept.clone()
    };
    assert_eq!(link, expected);
    assert_eq!(rows[&(space.to_string(), key.clone())], *value);
    // Nobody needs a new link for a revoked one.
    let told = "links to datasets that open only the buckets of their own group now: 1";
    assert!(notes.iter().any(|note| note.starts_with(told)), "{notes:?}");
    let told = format!("after, this node, {told}, the first is {id}");
    assert!(found.notes.contains(&told), "{found}");

    // A new link may name only contents, and nobody has to make it again.
    let (node, mut rows) = (Checked::new(named_kind(), 1), rows);
    let target = ShareTarget::Dataset {
        document_id,
        places: Some(Vec::new()),
        contents: vec![[1; 32]],
    };
    let made = ShareLink { target, ..link }.to_bytes().unwrap();
    let sealed = seal_bytes(
        &secret,
        &made,
        &row_aad(space, &document_id.to_bytes()),
        [1; 24],
    );
    rows.insert(row(document_id), sealed.unwrap());
    let folder = node.dir.path().join("new");
    write_rows(&folder, &rows);
    let found = Check::read(node.request(&folder)).unwrap().findings();
    let mut narrow = found.into_iter().filter(|found| found.what == NARROW_LINKS);
    assert_eq!(narrow.next().unwrap().number, 1);
}

// The old release stored the open jobs of a group in another form. A node counts them anew at its
// start, but needs what else its row tells. The facts of others come from their own nodes.
#[test]
fn drops_old_demand() {
    let node = Checked::new(named_kind(), 1);
    node.settle();
    let space = names::NODE_INFO_KEYSPACE;
    let rows = node_rows(&node.old.from);
    let own = node.old.open().node;
    let row = |node: NodeId| (space.to_string(), node.as_bytes().to_vec());
    let mut stored = rows.iter().filter(|((name, _), _)| name == space);
    let mut facts: NodeInfoDocument = decode(stored.next().unwrap().1).unwrap();
    let mut expected = BTreeMap::new();
    let other = iroh::SecretKey::from_bytes(&[9; 32]).public();
    for node_id in [own, other] {
        facts.node_id = node_id;
        let subject = PlacementSubject {
            node_id,
            generation: 3,
            location: "here".to_string(),
            labels: BTreeMap::new(),
            executor_kind: None,
            local_to_controller: true,
        };
        let docker = || "docker".to_string();
        facts.executors = vec![ExecutorCapability::new(docker(), docker(), subject).unwrap()];
        facts.leaving = true;
        facts.demand.epoch = facts.epoch;
        let family = (
            [1_u8; 32],
            [2_u8; 32],
            (4_u32, 5_u64, 6_u64, 7_u64, true, 0_u32),
        );
        let group = (Ulid::from_bytes([3; 16]), vec![family], true);
        let head = (
            facts.node_id,
            &facts.executors,
            &facts.labels,
            &facts.urls,
            &facts.utilization,
            facts.updated_at_ms,
            facts.epoch,
            (facts.compute_draining, facts.leaving),
        );
        let demand = (facts.epoch, vec![group], false);
        let old = encoded(&(head, demand, facts.reservation)).unwrap();
        insert(&open_database(&node.old.from), space, &row(node_id).1, &old);
        // The view of others has to know that something is missing.
        facts.demand.groups = Vec::new();
        facts.demand.truncated = true;
        expected.insert(row(node_id), facts.to_bytes().unwrap());
    }

    let (rows, _, found) = whole_way(node);

    expected.retain(|(_, key), _| key == own.as_bytes());
    let mut kept = rows.clone();
    kept.retain(|(name, _), _| name == space);
    assert_eq!(kept, expected);
    let told = "node_info: 3 rows before and 0 on after";
    assert_eq!(of_kind(&found.expected, told).len(), 1, "{found}");
    assert!(!found.to_string().contains(NO_FACTS), "{found}");
    let announced = rows.iter().filter_map(|((name, _), value)| {
        let is_outbox = name == names::SYNC_OUTBOX_KEYSPACE;
        is_outbox.then(|| decode::<DocumentOutboxRecord>(value).unwrap())
    });
    let own = expected[&row(own)].clone();
    let told = announced.filter_map(|record| match (record.target, record.event) {
        (DocumentTarget::NodeInfo { .. }, DocumentOutboxEvent::Upsert { bytes, .. }) => Some(bytes),
        _ => None,
    });
    assert_eq!(told.collect::<Vec<_>>(), [own]);
}

// The first step of the migration deleted the facts of this node, since they named open jobs.
#[test]
fn tells_missing_facts() {
    let node = Checked::new(named_kind(), 1);
    node.settle();
    let (_, _, found) = whole_way(node);
    let told = format!("after, this node, {NO_FACTS}. It was so before the migration");
    assert!(found.notes.contains(&told), "{found}");
}

#[test]
fn enters_unlisted_documents() {
    let node = Checked::new(named_kind(), 1);
    let rows = node_rows(&node.old.from);
    let entries = (rows.iter()).filter(|((space, _), _)| space == names::SHARD_MANIFEST_KEYSPACE);
    let entries = entries.map(|((_, key), value)| (key, decode::<ShardManifestEntry>(value)));
    let entries: Vec<_> = entries.map(|(key, entry)| (key, entry.unwrap())).collect();
    let is_live = |entry: &ShardManifestEntry| match entry.target {
        DocumentTarget::MetadataDocumentLifecycle { document_id } => {
            let key = metadata_document_key(document_id).to_vec();
            rows.contains_key(&(names::DOCUMENT_INDEX_KEYSPACE.to_string(), key))
        }
        _ => false,
    };
    let (document, _) = entries.iter().find(|(_, entry)| is_live(entry)).unwrap();
    let is_save =
        |entry: &ShardManifestEntry| matches!(entry.target, DocumentTarget::VaultRevision { .. });
    let (_, save) = entries.iter().find(|(_, entry)| is_save(entry)).unwrap();
    // A save that a later one replaced, of which only its entry is left.
    let mut replaced = save.clone();
    if let DocumentTarget::VaultRevision { revision_id, .. } = &mut replaced.target {
        *revision_id = Ulid::from_bytes([1; 16]);
    }
    let placement = |key: &[u8]| PlacementRef {
        strategy_id: Ulid::from_bytes(*key.first_chunk().unwrap()),
        shard: u32::from_be_bytes(*key[24..].first_chunk().unwrap()),
    };
    let (save, _) = entries.iter().find(|(_, entry)| is_save(entry)).unwrap();
    let gone = replaced.target.storage_key();
    insert(
        &open_database(&node.old.from),
        names::VAULT_RETIRED_KEYSPACE,
        &gone,
        b"",
    );
    let whole = node.check(&node.old.from, "whole.json");
    let main = open_database(&node.old.from);
    let manifest = main.keyspace(names::SHARD_MANIFEST_KEYSPACE, KeyspaceOptions::default());
    manifest.unwrap().remove(document.as_slice()).unwrap();
    insert(
        &main,
        names::SHARD_MANIFEST_KEYSPACE,
        &shard_manifest_key(&placement(save), &replaced.target),
        &encoded(&replaced).unwrap(),
    );
    drop(main);

    let same = |path: &Path| {
        let text = std::fs::read_to_string(path).unwrap();
        let lines = text.lines().filter(|line| line.starts_with("{\"entry\""));
        lines.map(String::from).collect::<Vec<_>>()
    };
    let after = node.check(&node.old.from, "after.json");
    assert_eq!(same(&after), same(&whole));

    // A migrated node has to list the document.
    let mut rows = node.new_rows();
    rows.remove(&(
        names::SHARD_MANIFEST_KEYSPACE.to_string(),
        document.to_vec(),
    ));
    let new = node.dir.path().join("new");
    write_rows(&new, &rows);
    let found = Check::read(node.request(&new)).unwrap().findings();
    let mut lost = found.iter().filter(|found| found.weight == Weight::Lost);
    assert!(lost.any(|found| found.what == "documents that their shard does not list"));
}

#[test]
fn names_undefined_administrators() {
    let node = Checked::new(named_kind(), 1);
    let undefined = |folder: &Path| {
        let mut found = Check::read(node.request(folder)).unwrap().findings();
        found.retain(|found| found.what == NO_DEFINITION);
        found
    };
    assert!(undefined(&node.old.from).is_empty());

    // An old state may know the administrator roles of a group and of the realm only by their ids.
    let rows = node_rows(&node.old.from);
    let main = open_database(&node.old.from);
    let mut expected = Vec::new();
    let documents = rows
        .iter()
        .filter(|((space, _), _)| space == names::AUTH_KEYSPACE);
    let (mut groups, realms): (Vec<_>, Vec<_>) =
        documents.partition(|((_, key), _)| key.len() == 16);
    groups.truncate(1);
    for ((_, key), value) in groups.into_iter().chain(realms) {
        let (target, roles, of) = match <[u8; 16]>::try_from(key.as_slice()) {
            Ok(group) => {
                let group_id = Ulid::from_bytes(group);
                let rights: GroupAuthorizationDocument = decode(value).unwrap();
                let target = AdminDocumentTarget::Group { group_id };
                (target, rights.roles, format!("(admin) of group {group_id}"))
            }
            Err(_) => {
                let rights: RealmAuthorizationDocument = decode(value).unwrap();
                let realm_id = rights.realm_id;
                let target = AdminDocumentTarget::Realm { realm_id };
                (
                    target,
                    rights.roles,
                    "(realm_admin) of the realm".to_string(),
                )
            }
        };
        let key = reducer_state_key(&target);
        let state = &rows[&(names::DOCUMENT_STATE_KEYSPACE.to_string(), key.to_vec())];
        let mut state: AdminDocumentState = decode(state).unwrap();
        let mut roles = roles.values();
        let role = roles.find(|role| role.name.ends_with("admin")).unwrap();
        let version = (state.user_subject_ids.iter_mut())
            .find(|(path, _)| path.ends_with(&format!(".roles.{}", role.role_id)));
        version.unwrap().1.value = Some(role.role_id.to_string());
        let state = postcard::to_allocvec(&state).unwrap();
        insert(&main, names::DOCUMENT_STATE_KEYSPACE, &key, &state);
        expected.push(format!("role {} {of}", role.role_id));
    }
    drop(main);
    let new = node.dir.path().join("new");
    write_rows(&new, &node.new_rows());

    for (folder, weight) in [(&node.old.from, Weight::Left), (&new, Weight::Lost)] {
        let found = undefined(folder);
        assert_eq!(
            (found.len(), found[0].weight, found[0].number),
            (1, weight, 2)
        );
        assert_eq!(found[0].first, expected.join(", "));
    }
    let files = [
        node.check(&node.old.from, "before.json"),
        node.check(&new, "after.json"),
    ];
    let found = Comparison::read(&files).unwrap();
    let text = format!(
        "after, this node, {NO_DEFINITION}: 2: {}",
        expected.join(", ")
    );
    assert_eq!(found.differences, [text]);
}

#[test]
fn names_open_changes() {
    let node = Checked::new(named_kind(), 1);
    let open = || {
        let mut found = Check::read(node.request(&node.old.from))
            .unwrap()
            .findings();
        found.retain(|found| found.what == OPEN_CHANGES);
        found
    };
    assert!(open().is_empty(), "the old realm had finished its changes");

    let rows = node_rows(&node.old.from);
    let mut configs = rows
        .iter()
        .filter(|((space, _), _)| space == names::REALM_CONFIG_KEYSPACE);
    let ((_, key), value) = configs.next().unwrap();
    let mut config: RealmConfigDocument = decode(value).unwrap();
    let change = config.placement_transitions.first_mut().unwrap();
    (change.status, change.completed) = (TransitionStatus::Active, Vec::new());
    change.plan.buckets.truncate(2);
    // One of the nodes that have to hand their shards over left the realm.
    let gone = iroh::SecretKey::from_bytes(&[9; 32]).public();
    change.plan.buckets[1].old_holders = vec![gone];
    let shards = change.plan.buckets.iter().map(|plan| plan.bucket);
    let shards = tell_ranges(shards.collect());
    let change = change.plan.transition_id.to_string();
    let main = open_database(&node.old.from);
    insert(
        &main,
        names::REALM_CONFIG_KEYSPACE,
        key,
        &encoded(&config).unwrap(),
    );
    drop(main);

    let found = open();
    assert_eq!((found.len(), found[0].weight), (1, Weight::Lost));
    assert_eq!(
        (found[0].at.as_str(), found[0].number),
        (change.as_str(), 2)
    );
    let text = &found[0].first;
    assert!(
        text.starts_with(&format!("shards {shards} of strategy")),
        "{text}"
    );
    let gone = &gone.to_string()[..8];
    assert!(
        text.contains(&format!("{gone} (no node of the realm)")),
        "{text}"
    );
    assert_eq!(text.matches("(no node of the realm)").count(), 1);
}

#[test]
fn reads_untouched_nodes() {
    let nodes = [1, 2, 3].map(|number| Checked::new(DatabaseKind::Fjall, number));
    let check = |kind: &str| {
        let names = ["one", "two", "three"];
        std::array::from_fn::<_, 3, _>(|at| {
            let node = &nodes[at];
            let path = node.check(&node.old.from, &format!("{}.json", names[at]));
            let kept = node.dir.path().join(kind);
            std::fs::create_dir_all(&kept).unwrap();
            let kept = kept.join(path.file_name().unwrap());
            std::fs::rename(path, &kept).unwrap();
            kept
        })
    };
    let prepared = check("prepared");
    nodes.iter().for_each(Checked::untouch);
    let untouched = check("untouched");

    let found = Comparison::read(&untouched).unwrap();

    assert!(of_kind(&found.differences, "group ").len() == 10);
    let expected = Comparison::read(&prepared).unwrap().differences;
    assert_eq!(found.differences, expected);
}

/// The first steps run on a copy, so an untouched node becomes the same as a prepared one, and its
/// own folder keeps the old form.
#[test]
fn prepares_untouched_nodes() {
    for number in [1, 2, 3] {
        let made = |is_untouched: bool| {
            let node = Checked::new(DatabaseKind::Fjall, number);
            let shards = node.old.compared();
            if is_untouched {
                node.untouch();
            }
            let before = node_rows(&node.old.from);
            let mut rows = node.migrated(shards);
            assert_eq!(node_rows(&node.old.from), before, "node {number}");
            // Each announcement has a new number.
            rows.retain(|(space, _), _| {
                ![names::SYNC_OUTBOX_KEYSPACE, names::OUTBOX_INDEX_KEYSPACE]
                    .contains(&space.as_str())
            });
            rows
        };
        assert_eq!(made(true), made(false), "node {number}");
    }
}

#[test]
fn names_older_rows() {
    let node = Checked::new(named_kind(), 1);
    // A node after the first step has no shorter rows.
    node.shorten();
    let error = Check::read(node.request(&node.old.from)).err().unwrap();
    assert!(error.to_string().contains("unknown form"), "{error}");
}

#[test]
fn shortens_shard_lists() {
    let numbers = [0, 1, 2, 5, 7, 8];
    assert_eq!(tell_ranges(numbers.into_iter().collect()), "0-2 5 7-8");
}
