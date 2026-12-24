//! Tests that a merged node holds every row of its three databases, that a stop at any step leaves
//! the old databases usable or the new one complete, and that the node serves afterwards.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{GraphId, node_id};
use super::{MergeChecks, MergeOutput, MergeRequest, free_space, merge_node, stored_merge};
use super::{OwnMark, check_state};
use crate::bundle::tests::{check_serves, insert, seed_stopped, stopped_node};
use crate::repair::topic_rows::{self, persisted_node_state};
use crate::tests::fixtures::{built_kinds, env_lock, node_env, open_database};
use crate::tests::fixtures::{
    named_kind, open_graphs, open_sync, write_old_node, write_realm_node,
};
use aruna_core::document_apply::cursor::AppliedCursor;
use aruna_core::keyspaces::{
    APPLIED_OPS_KEYSPACE, CRAQLE_GRAPHS_KEYSPACE, GRAPH_SPACE_PREFIX, MATERIALIZATION_JOB_KEYSPACE,
    MATERIALIZATION_STATUS_KEYSPACE, METADATA_ACTOR_KEYSPACE, SYNC_SPACE_PREFIX,
};
use aruna_core::metadata::{MaterializationState, MaterializationStatusRecord, MetadataActor};
use aruna_core::structs::identity::node_layout::StoreMerge;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use commonstorage::backup::BackupError;
use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};
use irokle::oplog::Oplog;
use irokle::{Ed25519Signer, ReplicationPolicy, Signer, TopicGenesis, TopicId, actor_id_for};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use ulid::Ulid;

type StepHook = Box<dyn FnMut(&'static str)>;

thread_local! {
    /// Runs at every step of a merge on this thread.
    pub(super) static AT_STEP: std::cell::RefCell<Option<StepHook>> =
        const { std::cell::RefCell::new(None) };
}

/// Every row of a database by keyspace and key.
type Rows = BTreeMap<(String, Vec<u8>), Vec<u8>>;

const PARTS: [(&str, &str); 2] = [
    (SYNC_SPACE_PREFIX, "document-sync"),
    (GRAPH_SPACE_PREFIX, "craqle/store"),
];

fn rows(database: &Database) -> Rows {
    let mut rows = Rows::new();
    for name in database.keyspace_names().unwrap() {
        let keyspace = database.keyspace(&name, KeyspaceOptions::default());
        for row in keyspace.unwrap().iter() {
            let (key, value) = row.into_inner().unwrap();
            rows.insert((name.clone(), key.to_vec()), value.to_vec());
        }
    }
    rows
}

fn rows_at(folder: &Path) -> Rows {
    rows(&open_database(folder))
}

/// Takes the sync rows and graphs of the node below `root` out into databases of their own, as an
/// earlier release kept them, and answers all rows the node had. `kind` is that of the parts.
pub(super) fn split_node(root: &Path, kind: DatabaseKind) -> Rows {
    let main = open_database(root);
    let whole = rows(&main);
    for (prefix, folder) in PARTS {
        let folder = root.join(folder);
        std::fs::create_dir_all(folder.parent().unwrap()).unwrap();
        let part = Database::open(kind, &folder, OpenOptions::new()).unwrap();
        for ((name, key), value) in &whole {
            if let Some(name) = name.strip_prefix(prefix) {
                insert(&part, name, key, value);
            }
        }
        for name in main.keyspace_names().unwrap() {
            if name.starts_with(prefix) {
                let keyspace = main.keyspace(&name, KeyspaceOptions::default());
                keyspace.unwrap().clear().unwrap();
            }
        }
        part.sync(commonstorage::Durability::SyncAll).unwrap();
    }
    whole
}

fn request(root: &Path) -> MergeRequest {
    MergeRequest {
        database_path: root.to_path_buf(),
        craqle_path: None,
        sync_path: None,
    }
}

pub(crate) fn merge(root: &Path) -> Result<MergeOutput, BackupError> {
    merge_node(&request(root), free_space)
}

/// Runs a merge that calls `hook` at each step.
fn merge_with(root: &Path, hook: StepHook) -> Result<MergeOutput, BackupError> {
    AT_STEP.set(Some(hook));
    let merged = merge(root);
    AT_STEP.set(None);
    merged
}

/// A node of an earlier release on `kind`, whose other two databases are of `parts`, and all its
/// rows as this release names them.
fn old_node(dir: &Path, kind: DatabaseKind, parts: DatabaseKind) -> (PathBuf, Rows) {
    let source = stopped_node(dir).database_dir;
    let root = dir.join("node");
    write_node(&root, kind, &rows_at(&source));
    let whole = split_node(&root, parts);
    (root, whole)
}

fn write_node(root: &Path, kind: DatabaseKind, rows: &Rows) {
    let database = Database::open(kind, root, OpenOptions::new()).unwrap();
    for ((name, key), value) in rows {
        insert(&database, name, key, value);
    }
}

/// [`old_node`] with every database of the default kind.
fn default_node(dir: &Path) -> (PathBuf, Rows) {
    let kind = named_kind();
    old_node(dir, kind, kind)
}

/// The rows the node has now, without what the merge notes for itself.
pub(super) fn merged_rows(root: &Path) -> Rows {
    let mut rows = rows_at(root);
    let merge = aruna_core::structs::identity::node_layout::MERGE_ROWS;
    rows.retain(|(_, key), _| !key.starts_with(merge));
    rows
}

fn moved_folders(root: &Path) -> usize {
    let count = |folder: PathBuf| {
        let entries = std::fs::read_dir(folder).unwrap();
        let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        names.filter(|name| name.contains(".merged-")).count()
    };
    count(root.to_path_buf()) + count(root.join("craqle"))
}

// Every row is where this release looks for it, for each pair of databases. The old folders stay
// under another name with all their rows, and another run changes nothing.
#[test]
fn merges_every_row() {
    for kind in built_kinds() {
        for part_kind in built_kinds() {
            let dir = tempfile::tempdir().unwrap();
            let (root, whole) = old_node(dir.path(), kind, part_kind);
            let parts = PARTS.map(|(_, folder)| rows_at(&root.join(folder)));

            let output = merge(&root).unwrap();
            assert_eq!(merged_rows(&root), whole, "{kind} with {part_kind}");
            assert_eq!(DatabaseKind::detect(&root).unwrap(), Some(kind));
            for (store, part) in output.stores.iter().zip(&parts) {
                assert!(DatabaseKind::detect(&store.from).unwrap().is_none());
                assert_eq!(&rows_at(Path::new(&store.moved_to)), part);
            }
            assert_eq!(moved_folders(&root), 2);
            let again = merge(&root).unwrap();
            assert!(again.stores.is_empty());
            assert_eq!(merged_rows(&root), whole);
        }
    }
}

// The sequence goes on above those of all three databases, since rows may hold numbers of theirs.
#[test]
fn sequence_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let (root, _) = default_node(dir.path());
    let graphs = open_database(root.join("craqle/store"));
    graphs.raise_sequence(1 << 40).unwrap();
    insert(&graphs, "bundle-test", b"late", b"row");
    let sequence = graphs.sequence().unwrap();
    drop(graphs);
    merge(&root).unwrap();
    assert!(open_database(&root).sequence().unwrap() >= sequence);
}

const CHILD_ENV: &str = "ARUNA_DOCTOR_MERGE_CHILD";
const STEP_ENV: &str = "ARUNA_DOCTOR_MERGE_STEP";
const CHILD_TEST: &str = "merge::tests::child_stops_merging";
/// The exit code that tells that the child reached its step.
const STOPPED: i32 = 78;

/// Ends its process at one step of the merge, as a kill would.
#[test]
#[ignore = "spawned by stopped_merge_recovers"]
fn child_stops_merging() {
    let (Some(root), Ok(stop)) = (std::env::var_os(CHILD_ENV), std::env::var(STEP_ENV)) else {
        return;
    };
    let mut left: usize = stop.parse().unwrap();
    let hook = move |_: &'static str| match left.checked_sub(1) {
        Some(rest) => left = rest,
        None => std::process::exit(STOPPED),
    };
    merge_with(Path::new(&root), Box::new(hook)).unwrap();
}

// A merge may stop at any step. Before the switch both old databases are as they were, from the
// switch on the node database holds every row, and the next run finishes in each case.
#[test]
fn stopped_merge_recovers() {
    for kind in built_kinds() {
        let mut switched = Vec::new();
        for step in 0.. {
            let dir = tempfile::tempdir().unwrap();
            let (root, whole) = old_node(dir.path(), kind, kind);
            let parts = PARTS.map(|(_, folder)| rows_at(&root.join(folder)));
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", CHILD_TEST])
                .env(CHILD_ENV, &root)
                .env(STEP_ENV, step.to_string())
                .output()
                .unwrap();
            let main = open_database(&root);
            let states = PARTS.map(|(prefix, _)| stored_merge(&main, prefix).unwrap());
            drop(main);
            let is_done = |state: &Option<StoreMerge>| matches!(state, Some(StoreMerge::Done(_)));
            let done = states.iter().all(is_done);
            assert_eq!(
                done,
                states.iter().any(is_done),
                "{kind} {step}: one switch for both"
            );
            switched.push(done);
            match done {
                true => assert_eq!(merged_rows(&root), whole, "{kind} {step}"),
                false => {
                    for ((_, folder), part) in PARTS.iter().zip(&parts) {
                        assert_eq!(&rows_at(&root.join(folder)), part, "{kind} {step}");
                    }
                }
            }
            merge(&root).unwrap();
            assert_eq!(
                merged_rows(&root),
                whole,
                "{kind} {step}: the next run finishes"
            );
            assert_eq!(moved_folders(&root), 2);
            match child.status.code() {
                Some(STOPPED) => {}
                Some(0) => break,
                _ => panic!("the child failed: {child:?}"),
            }
        }
        assert!(
            switched.len() > 9 && switched.is_sorted(),
            "{kind}: {switched:?}"
        );
        assert_eq!((switched[0], switched.last()), (false, Some(&true)));
    }
}

// A row that changed, vanished or appeared between the copy and the check stops the merge before
// the switch. The old databases are unchanged, and the next run copies them again.
#[test]
fn damaged_copy_refused() {
    let damages: [fn(&Database); 3] = [
        |main| insert(main, "graph/bundle-test", b"key", b"changed"),
        |main| {
            let rows = main.keyspace("sync/bundle-test", KeyspaceOptions::default());
            rows.unwrap().remove(b"key").unwrap();
        },
        |main| insert(main, "sync/added", b"key", b"new"),
    ];
    for kind in built_kinds() {
        for damage in damages {
            let dir = tempfile::tempdir().unwrap();
            let (root, whole) = old_node(dir.path(), kind, kind);
            let parts = PARTS.map(|(_, folder)| rows_at(&root.join(folder)));
            let folder = root.clone();
            let hook = move |step| {
                if step == "synced" {
                    damage(&open_database(&folder));
                }
            };
            let refused = merge_with(&root, Box::new(hook)).unwrap_err();
            assert!(refused.to_string().contains("differs from it"), "{refused}");
            for ((prefix, folder), part) in PARTS.iter().zip(&parts) {
                assert_eq!(&rows_at(&root.join(folder)), part);
                let state = stored_merge(&open_database(&root), prefix).unwrap();
                assert_eq!(state, Some(StoreMerge::Begun));
            }
            merge(&root).unwrap();
            let mut merged = merged_rows(&root);
            merged.retain(|(name, _), _| name != "sync/added");
            assert_eq!(merged, whole);
        }
    }
}

#[test]
fn needs_free_space() {
    let dir = tempfile::tempdir().unwrap();
    let (root, whole) = default_node(dir.path());
    let before = rows_at(&root);
    let refused = merge_node(&request(&root), |_| Ok(100)).unwrap_err();
    assert!(refused.to_string().contains("free space"), "{refused}");
    assert_eq!(rows_at(&root), before);
    assert!(free_space(&root).unwrap() > 100);
    assert_eq!(moved_folders(&root), 0);
    merge(&root).unwrap();
    assert_eq!(merged_rows(&root), whole);
}

// All three databases tell a running node.
#[test]
fn refuses_running_node() {
    let dir = tempfile::tempdir().unwrap();
    let (root, _) = default_node(dir.path());
    for folder in ["", "document-sync", "craqle/store"] {
        let running = open_database(root.join(folder));
        let refused = merge(&root).unwrap_err();
        assert!(refused.to_string().contains("stop the node"), "{refused}");
        drop(running);
    }
    merge(&root).unwrap();
}

// An earlier release that ran again after the switch wrote to its own databases. They are merged
// again, unless the node database changed too: nobody can tell then which rows are right.
#[test]
fn later_rows_kept() {
    for changed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (root, _) = default_node(dir.path());
        let stop = |step| {
            if step == "switched" {
                panic!("stopped by the test");
            }
        };
        let folder = root.clone();
        let stopped = std::thread::spawn(move || merge_with(&folder, Box::new(stop)));
        assert!(stopped.join().is_err());
        let sync = root.join("document-sync");
        insert(&open_database(&sync), "bundle-test", b"key", b"later");
        if changed {
            insert(&open_database(&root), "sync/bundle-test", b"own", b"row");
        }
        let merged = merge(&root);
        assert_eq!(merged.is_err(), changed);
        let key = ("sync/bundle-test".to_string(), b"key".to_vec());
        let expected: &[u8] = if changed { b"sync" } else { b"later" };
        assert_eq!(merged_rows(&root)[&key], expected);
    }
}

// Rows the node database holds already are never replaced by a database that was put beside it,
// and a merge that began does not end without the database it read.
#[test]
fn foreign_rows_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (root, _) = default_node(dir.path());
    insert(&open_database(&root), "sync/records", b"own", b"row");
    let refused = merge(&root).unwrap_err();
    assert!(
        refused.to_string().contains("holds such rows already"),
        "{refused}"
    );

    let dir = tempfile::tempdir().unwrap();
    let (root, _) = default_node(dir.path());
    let hook = |step| {
        if step == "begun" {
            panic!("stopped by the test");
        }
    };
    let folder = root.clone();
    let stopped = std::thread::spawn(move || merge_with(&folder, Box::new(hook)));
    assert!(stopped.join().is_err());
    std::fs::rename(root.join("document-sync"), root.join("elsewhere")).unwrap();
    let refused = merge(&root).unwrap_err();
    assert!(refused.to_string().contains("holds none now"), "{refused}");
    let named = MergeRequest {
        sync_path: Some(root.join("elsewhere")),
        ..request(&root)
    };
    merge_node(&named, free_space).unwrap();
}

// The checks find a graph with later edits than the node knows, and count open work as it is.
#[test]
fn checks_name_gaps() {
    use craqle::{AllowAllAuthorizer, CraqleNode, EncodedTerm, MaterializedQuadChange};

    let dir = tempfile::tempdir().unwrap();
    let root = stopped_node(dir.path()).database_dir;
    let main = open_database(&root);
    let actor = craqle::ActorId::from_bytes([4; 32]);
    let document_id = Ulid::from_parts(4, 4);
    let graph = GraphId::new(&MetadataRegistryRecord::graph_iri_for(document_id));
    let shared = craqle::SharedStore {
        database: main.clone(),
        prefix: GRAPH_SPACE_PREFIX,
        search_folder: Path::new(""),
    };
    let options = craqle::CraqleOptions::new()
        .with_actor(actor)
        .with_search_storage(craqle::SearchStorage::Memory);
    let graphs = CraqleNode::open_shared(shared, options).unwrap();
    for object in ["<urn:a>", "<urn:b>"] {
        let term = |text: &str| EncodedTerm(text.to_string());
        let change = MaterializedQuadChange::Insert {
            graph: graph.clone(),
            subject: term("<urn:s>"),
            predicate: term("<urn:p>"),
            object: term(object),
        };
        graphs
            .apply_changes(&AllowAllAuthorizer, &graph, vec![change])
            .unwrap();
    }
    drop(graphs);
    for (document_id, counter) in [(document_id, 1), (Ulid::from_parts(5, 5), 3)] {
        let own = MetadataActor {
            document_id,
            actor: *actor.as_bytes(),
            counter,
            last_event_id: document_id,
            rejected: Vec::new(),
        };
        let own = postcard::to_allocvec(&own).unwrap();
        insert(
            &main,
            METADATA_ACTOR_KEYSPACE,
            &document_id.to_bytes(),
            &own,
        );
    }
    insert(&main, MATERIALIZATION_JOB_KEYSPACE, b"job", b"open");
    drop(main);
    split_node(&root, named_kind());
    let checks = merge(&root).unwrap().checks;
    let expected = MergeChecks {
        actors: 2,
        actors_behind: 1,
        open_work: checks.open_work.clone(),
        ..MergeChecks::default()
    };
    assert_eq!(checks, expected);
    assert_eq!(checks.open_work[MATERIALIZATION_JOB_KEYSPACE], 1);
}

// Own events are in the mark of a topic, not in its cursor. They count as open only in neither.
#[test]
fn own_events_counted() {
    let dir = tempfile::tempdir().unwrap();
    let main = open_database(&stopped_node(dir.path()).database_dir);
    let key = persisted_node_state(&main).unwrap().unwrap().net_secret_key;
    let signer = Ed25519Signer::from_bytes(&key);
    let topic = TopicId::hash(b"own");
    let actor = actor_id_for(topic, signer.peer_id());
    let genesis = TopicGenesis {
        event_type_id: "test".to_string(),
        initial_peers: Default::default(),
        replication_policy: ReplicationPolicy::default(),
    };
    let sync = open_sync(&main);
    let created = Oplog::with_storage(sync).create_topic_genesis(topic, actor, genesis, &signer);
    let op_id = created.unwrap().id;
    let cursor = AppliedCursor {
        lineage: op_id,
        ..AppliedCursor::default()
    };
    let cursor = postcard::to_allocvec(&cursor).unwrap();
    insert(
        &main,
        APPLIED_OPS_KEYSPACE,
        &topic_rows::cursor_key(&topic),
        &cursor,
    );
    let marks = format!("{SYNC_SPACE_PREFIX}{}", topic_rows::PUBLISHED_KEYSPACE);
    for (applied, behind) in [(0, 1), (1, 0)] {
        let mark = OwnMark {
            seq: 1,
            op_id,
            applied,
        };
        insert(&main, &marks, topic.as_bytes(), &mark.row());
        let checks = check_state(&main).unwrap();
        assert_eq!((checks.cursors, checks.cursors_behind), (1, behind));
    }
}

/// The document whose graph [`write_old_node`] wrote with one edit, and one with only a policy.
const OLD_DOCUMENTS: [Ulid; 2] = [Ulid(42), Ulid(43)];

/// Lets the node at `root` count `document_id` as built and as edited by itself up to `counter`.
fn insert_document(root: &Path, document_id: Ulid, counter: u64) {
    let main = open_database(root);
    let own = MetadataActor {
        document_id,
        actor: node_id(&main).unwrap(),
        counter,
        last_event_id: document_id,
        rejected: Vec::new(),
    };
    let status = MaterializationStatusRecord {
        document_id,
        event_id: document_id,
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        context_digest: None,
        dataset_digest: None,
        state: MaterializationState::Materialized,
        attempts: 1,
        failures: 0,
        last_error: None,
        updated_at_ms: 1,
    };
    let (own, status) = (postcard::to_allocvec(&own), postcard::to_allocvec(&status));
    let key = document_id.to_bytes();
    insert(&main, METADATA_ACTOR_KEYSPACE, &key, &own.unwrap());
    insert(
        &main,
        MATERIALIZATION_STATUS_KEYSPACE,
        &key,
        &status.unwrap(),
    );
}

/// The format of Craqle's rows in the node database at `root`.
fn graph_format(root: &Path) -> Vec<u8> {
    let key = b"\0craqle-authoritative-format".to_vec();
    rows_at(root)[&(CRAQLE_GRAPHS_KEYSPACE.to_string(), key)].clone()
}

// The checks read the graphs of a real node of an earlier release, whose rows are of format 1.0.
// The merge leaves the rows in that format, and the start of the node converts them.
#[test]
fn merges_old_graphs() {
    for kind in built_kinds() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_old_node(root, kind);
        for (document_id, counter) in OLD_DOCUMENTS.into_iter().zip([0, 1]) {
            insert_document(root, document_id, counter);
        }
        insert_document(root, Ulid(44), 1);
        let graphs = rows_at(&root.join("craqle/store"));
        let checks = merge(root).unwrap().checks;
        let expected = MergeChecks {
            actors: 3,
            actors_behind: 1,
            documents: 3,
            documents_missing: 1,
            open_work: checks.open_work.clone(),
            ..MergeChecks::default()
        };
        assert_eq!(checks, expected, "{kind}");
        let mut merged = merged_rows(root);
        merged.retain(|(name, _), _| name.starts_with(GRAPH_SPACE_PREFIX));
        let named = |((name, key), value)| ((format!("{GRAPH_SPACE_PREFIX}{name}"), key), value);
        assert_eq!(merged, graphs.into_iter().map(named).collect());
        assert_eq!(graph_format(root), [0, 1, 0, 0]);

        assert_old_graphs(root);
        assert_eq!(graph_format(root), [0, 1, 0, 1]);
    }
}

/// Craqle opens the node database at `root` and finds the graphs of [`write_old_node`] in it.
pub(crate) fn assert_old_graphs(root: &Path) {
    let node = open_graphs(&open_database(root), &root.join("craqle"));
    let quads = OLD_DOCUMENTS.map(|document_id| {
        let graph = GraphId::new(&MetadataRegistryRecord::graph_iri_for(document_id));
        assert!(node.contains_graph(&graph).unwrap());
        node.graph_snapshot(&graph).unwrap().quads.len()
    });
    assert_eq!(quads, [7, 0]);
    assert!(node.verify_query_indexes(true).unwrap().valid);
}

// A graph that cannot be read is named as such. It counts neither as up to date nor as missing,
// and a database without one readable graph is not taken for that of this node.
#[test]
fn unreadable_graphs_named() {
    let damage = |root: &Path, kind: u8| {
        let graphs = open_database(root.join("craqle/store"));
        for ((name, key), value) in rows(&graphs) {
            if name == "graphs" && key.len() == 17 && key[0] == kind {
                insert(&graphs, &name, &key, &value[..value.len() - 1]);
            }
        }
    };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write_old_node(root, named_kind());
    for document_id in OLD_DOCUMENTS {
        insert_document(root, document_id, 0);
    }
    // Only the graph with an edit has a clock of its own.
    damage(root, b'K');
    damage(root, b'M');
    let before = rows_at(&root.join("craqle/store"));
    let refused = merge(root).unwrap_err();
    assert!(
        refused.to_string().contains("nothing readable"),
        "{refused}"
    );
    assert_eq!(rows_at(&root.join("craqle/store")), before);

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write_old_node(root, named_kind());
    for document_id in OLD_DOCUMENTS {
        insert_document(root, document_id, 0);
    }
    damage(root, b'K');
    let checks = merge(root).unwrap().checks;
    let expected = MergeChecks {
        actors: 2,
        actors_unreadable: 1,
        documents: 2,
        documents_unreadable: 1,
        open_work: checks.open_work.clone(),
        ..MergeChecks::default()
    };
    assert_eq!(checks, expected);
}

/// `migrate` takes such a node, whose rows a merge alone makes readable for no release.
#[test]
fn refuses_retired_rows() {
    let dir = tempfile::tempdir().unwrap();
    write_realm_node(dir.path(), named_kind(), 1);
    let before = rows_at(dir.path());
    let refused = merge(dir.path()).unwrap_err().to_string();
    assert!(refused.contains("aruna-doctor migrate"), "{refused}");
    assert_eq!(rows_at(dir.path()), before);
}

// A node whose databases were merged keeps its identity, opens its stored credentials and serves
// its object on either database.
#[tokio::test]
async fn merged_node_serves() {
    let _guard = env_lock().lock().await;
    for kind in built_kinds() {
        let dir = tempfile::tempdir().unwrap();
        let (source, blobs) = (dir.path().join("source"), dir.path().join("blobs"));
        let facts = seed_stopped(dir.path(), &source, &blobs);
        let root = dir.path().join(kind.label());
        write_node(&root, kind, &rows_at(&source));
        let whole = split_node(&root, kind);
        let output = merge(&root).unwrap();
        assert_eq!(output.checks.cursors_unknown, 0);
        assert_eq!(merged_rows(&root), whole);
        let mut env = node_env(&root, &blobs);
        env.push(("ARUNA_DATABASE", kind.label().to_string()));
        check_serves(&env, &facts).await;
    }
}
