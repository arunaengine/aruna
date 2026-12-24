//! Tests that every graph of the old realm is the same after the move, that one with an old sync
//! topic can be deleted, and that a changed or unknown row is found.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{META_PREFIX, compare_graphs, graph_id, graph_of, state_key};
use crate::bundle::tests::insert;
use crate::copy::tests::{NodeRows, database_rows};
use crate::migrate::rows::OldNode;
use crate::migrate::tests::OldFolder;
use crate::repair::cursor_repair::graph_meta;
use crate::repair::node_layout::open_stopped;
use crate::tests::fixtures::{built_kinds, named_kind, open_database, open_graphs, open_sync};
use aruna_core::keyspaces::{
    CRAQLE_GRAPHS_KEYSPACE, CRAQLE_QUADS_KEYSPACE, DOCUMENT_INDEX_KEYSPACE,
    MATERIALIZATION_STATUS_KEYSPACE,
};
use aruna_core::metadata::{MaterializationState, MaterializationStatusRecord};
use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};
use craqle::{
    AllowAllAuthorizer, CraqleIrokleOptions, CraqleNode, CraqleOptions, GraphId,
    QueryIndexVerificationMode, SearchRequest, SearchStorage, SharedStore,
};
use irokle::{Ed25519Signer, Irokle};
use std::path::Path;
use ulid::Ulid;

/// The rows of the old graph database under their names in the database of a node.
fn old_rows(old: &OldFolder) -> NodeRows {
    let rows = database_rows(&open_database(old.from.join("craqle/store")));
    let named = |((name, key), value)| ((format!("graph/{name}"), key), value);
    rows.into_iter().map(named).collect()
}

/// What the steps of all graph keyspaces write, and what they tell.
fn moved_rows(old: &OldFolder) -> (NodeRows, Vec<String>) {
    let names = open_database(old.from.join("craqle/store")).keyspace_names();
    let (mut rows, mut notes) = (NodeRows::new(), Vec::new());
    for name in names.unwrap() {
        let stepped = old.step(&format!("graph/{name}"));
        assert_eq!(stepped.unreadable, Vec::<String>::new());
        rows.extend(stepped.rows);
        notes.extend(stepped.notes);
    }
    let index = notes
        .iter()
        .position(|note| note.starts_with("the text index stays"));
    notes.remove(index.unwrap());
    (rows, notes)
}

fn write_node(folder: &Path, kind: DatabaseKind, rows: &NodeRows) -> Database {
    let database = Database::open(kind, folder, OpenOptions::new()).unwrap();
    for ((name, key), value) in rows {
        insert(&database, name, key, value);
    }
    database
}

/// Opens the graphs of `main` as a node does, which syncs them.
fn open_synced(main: &Database) -> CraqleNode {
    let irokle = Irokle::builder().with_signer(Ed25519Signer::from_bytes(&[7; 32]));
    let irokle = irokle.with_storage(open_sync(main)).build().unwrap();
    let options = CraqleOptions::new().with_search_storage(SearchStorage::Memory);
    let shared = SharedStore {
        database: main.clone(),
        prefix: "graph/",
        search_folder: Path::new(""),
    };
    let options = options.with_irokle(irokle, CraqleIrokleOptions::new());
    CraqleNode::open_shared(shared, options).unwrap()
}

fn delete_graph(main: &Database, graph: &GraphId) -> Result<(), Box<craqle::CraqleError>> {
    let node = open_synced(main);
    let mut change = node.begin_change([graph.clone()])?;
    let mut tx = main.transaction().unwrap();
    change
        .stage(&mut tx)
        .delete_graph(&AllowAllAuthorizer, graph)?;
    tx.commit().unwrap();
    change.publish().follow_up()?;
    assert!(!node.contains_graph(graph)?);
    Ok(())
}

/// The graphs whose rows name a sync topic.
fn bound_graphs(rows: &NodeRows) -> Vec<[u8; 16]> {
    let states = rows.iter().filter_map(|((name, key), value)| {
        let id = graph_of(META_PREFIX, key).filter(|_| name == CRAQLE_GRAPHS_KEYSPACE)?;
        let meta = graph_meta(value).ok().unwrap();
        meta.irokle_topic.map(|_| id)
    });
    states.collect()
}

#[test]
fn keeps_every_graph() {
    let mut cases: Vec<_> = built_kinds().into_iter().map(|kind| (kind, 1)).collect();
    cases.extend([(named_kind(), 2), (named_kind(), 3)]);
    for (kind, number) in cases {
        let old = OldFolder::new(kind, number);
        let (rows, notes) = moved_rows(&old);
        let dir = tempfile::tempdir().unwrap();
        // The earlier command copies all rows as they are, and Craqle reads them itself.
        let copied = write_node(&dir.path().join("copied"), kind, &old_rows(&old));
        let moved = write_node(&dir.path().join("moved"), kind, &rows);
        let before = open_graphs(&copied, &dir.path().join("copied/craqle"));
        let after = open_graphs(&moved, &dir.path().join("moved/craqle"));

        let graphs = before.graphs().unwrap();
        assert_eq!(after.graphs().unwrap(), graphs);
        let (mut quads, mut named) = (0, Vec::new());
        for graph in &graphs {
            let snapshot = before.graph_snapshot(graph).unwrap();
            quads += snapshot.quads.len() as u64;
            let texts = snapshot.quads.iter().map(|quad| quad.object.0.as_str());
            if texts
                .into_iter()
                .any(|text| text.starts_with('"') && text.contains("release"))
            {
                named.push(graph.to_string());
            }
            assert_eq!(after.graph_snapshot(graph).unwrap(), snapshot);
            assert_eq!(
                after.graph_policy(graph).unwrap(),
                before.graph_policy(graph).unwrap()
            );
            let export =
                |node: &CraqleNode| node.export_rocrate(&AllowAllAuthorizer, graph).unwrap();
            assert_eq!(export(&after), export(&before));
        }
        assert!(graphs.len() >= 64 && quads > 400, "{quads} quads");
        assert_eq!(notes, waiting_note(number));

        after.wait_query_index().unwrap();
        let index = after.verify_query_indexes(QueryIndexVerificationMode::Full);
        let index = index.unwrap();
        assert!(index.valid && index.indexed_quads == quads, "{index:?}");
        // The text index is built from nothing, though the old one knew a deleted graph.
        after.flush_search_updates().unwrap();
        let (query, limit) = ("release", 1_000);
        let hits = after.search(&AllowAllAuthorizer, SearchRequest { query, limit });
        let mut found: Vec<_> = hits.unwrap().into_iter().map(|hit| hit.graph_id).collect();
        found.sort();
        found.dedup();
        named.sort();
        assert!(!named.is_empty());
        assert_eq!(found, named);
    }
}

/// What the realm tells of its documents: those that were created right before the stop.
fn waiting_note(number: u8) -> Vec<String> {
    let waiting = [4, 3, 0][usize::from(number) - 1];
    let note = format!(
        "documents that wait for their graph, which the node builds after its start: {waiting}"
    );
    (waiting > 0).then_some(note).into_iter().collect()
}

#[test]
fn drops_old_topics() {
    for number in 1..=3 {
        let old = OldFolder::new(named_kind(), number);
        let mut expected = old_rows(&old);
        assert!(bound_graphs(&expected).len() > 20);
        let (rows, _) = moved_rows(&old);

        assert_eq!(bound_graphs(&rows), Vec::<[u8; 16]>::new());
        expected.retain(|(name, key), _| match name.as_str() {
            CRAQLE_GRAPHS_KEYSPACE => !matches!(key[0], b'C' | b'T'),
            "graph/qv2_meta" => key == b"H",
            _ => !name.starts_with("graph/qv") && !name.starts_with("graph/search"),
        });
        let without_metas = |mut rows: NodeRows| {
            rows.retain(|(_, key), _| graph_of(META_PREFIX, key).is_none());
            rows
        };
        assert!(
            expected.keys().any(|(_, key)| key[0] == b'Z'),
            "a deleted graph"
        );
        assert_eq!(without_metas(rows), without_metas(expected));
    }
}

#[test]
fn deletes_bound_graphs() {
    for kind in built_kinds() {
        let old = OldFolder::new(kind, 1);
        let copied = old_rows(&old);
        let id = bound_graphs(&copied)[0];
        let term = &copied[&("graph/terms".to_string(), id.to_vec())];
        let term = String::from_utf8(term.clone()).unwrap();
        let graph = GraphId::new(term.trim_matches(['<', '>']));
        let dir = tempfile::tempdir().unwrap();

        let moved = write_node(&dir.path().join("moved"), kind, &moved_rows(&old).0);
        delete_graph(&moved, &graph).unwrap();

        // With the name of its topic, which nobody has any more, the graph would stay for ever.
        let copied = write_node(&dir.path().join("copied"), kind, &copied);
        delete_graph(&copied, &graph).unwrap_err();
    }
}

#[test]
fn finds_changed_graphs() {
    let old = OldFolder::new(named_kind(), 1);
    let (rows, _) = moved_rows(&old);
    let open = |folder: &str| {
        let folder = old.from.join(folder);
        open_stopped(&folder, OpenOptions::new().read_only(true)).unwrap()
    };
    let node = OldNode::open(
        open(""),
        &old.from.join("document-sync"),
        &old.from.join("craqle/store"),
    )
    .unwrap();
    let compare = |rows: &NodeRows| {
        let new = Database::memory();
        for ((name, key), value) in rows {
            insert(&new, name, key, value);
        }
        compare_graphs(&node, &new).map_err(|error| error.to_string())
    };
    let same = compare(&rows).unwrap();
    assert!(same.starts_with("64 graphs with 479 quads"), "{same}");

    let find = |space: &str, prefix: u8| {
        let mut keys = rows.keys();
        let found = keys.find(|(name, key)| name == space && (prefix == 0 || key[0] == prefix));
        found.unwrap().clone()
    };
    let meta = find(CRAQLE_GRAPHS_KEYSPACE, META_PREFIX);
    let clock = find(CRAQLE_GRAPHS_KEYSPACE, b'K');
    let quad = find(CRAQLE_QUADS_KEYSPACE, 0);
    let changes: [&dyn Fn(&mut NodeRows); 6] = [
        // The policy begins the metadata with whether the graph is public.
        &|rows| rows.get_mut(&meta).unwrap()[0] ^= 1,
        &|rows| *rows.get_mut(&clock).unwrap().last_mut().unwrap() ^= 1,
        &|rows| *rows.get_mut(&quad).unwrap().last_mut().unwrap() ^= 1,
        &|rows| drop(rows.remove(&quad)),
        &|rows| drop(rows.remove(&meta)),
        &|rows| {
            let key = [&[0xff; 16][..], &quad.1[16..]].concat();
            let dots = rows[&quad].clone();
            rows.insert((quad.0.clone(), key), dots);
        },
    ];
    for (index, change) in changes.iter().enumerate() {
        let mut changed = rows.clone();
        change(&mut changed);
        let error = compare(&changed).unwrap_err();
        assert!(error.contains("differs"), "change {index}: {error}");
    }
}

#[test]
fn names_missing_graphs() {
    let old = OldFolder::new(named_kind(), 3);
    let main = open_database(&old.from);
    let index = main.keyspace(DOCUMENT_INDEX_KEYSPACE, KeyspaceOptions::default());
    let index = index.unwrap();
    let mut keys = index.iter().map(|row| row.key().unwrap());
    let [unknown, without, waiting] = [(); 3].map(|()| {
        let key = keys.next().unwrap();
        Ulid::from_bytes((*key).try_into().unwrap())
    });
    index.remove(unknown.to_bytes()).unwrap();
    let states = main.keyspace(MATERIALIZATION_STATUS_KEYSPACE, KeyspaceOptions::default());
    let states = states.unwrap();
    let status = states.get(waiting.to_bytes()).unwrap().unwrap();
    let mut status: MaterializationStatusRecord = postcard::from_bytes(&status).unwrap();
    status.state = MaterializationState::Pending;
    let status = postcard::to_allocvec(&status).unwrap();
    states.insert(waiting.to_bytes(), status).unwrap();
    drop((keys, index, states, main));
    let store = open_database(old.from.join("craqle/store"));
    let graphs = store
        .keyspace("graphs", KeyspaceOptions::default())
        .unwrap();
    let iri = |document: Ulid| format!("https://w3id.org/aruna/{document}");
    for document in [without, waiting] {
        let key = state_key(META_PREFIX, &graph_id(&iri(document)));
        assert!(graphs.get(key).unwrap().is_some());
        graphs.remove(key).unwrap();
    }
    drop((graphs, store));

    let (_, mut notes) = moved_rows(&old);
    let mut expected = vec![
        format!(
            "the graph {} belongs to no document, and is taken along",
            iri(unknown)
        ),
        format!("the document {without} has no graph"),
        "documents that wait for their graph, which the node builds after its start: 1".to_string(),
        format!(
            "quads are left of the graph {}, which is gone",
            iri(without)
        ),
        format!(
            "quads are left of the graph {}, which is gone",
            iri(waiting)
        ),
    ];
    notes.sort();
    expected.sort();
    assert_eq!(notes, expected);
}

#[test]
fn refuses_unknown_rows() {
    let old = OldFolder::new(named_kind(), 1);
    let graph = [&b"M"[..], &[1; 16]].concat();
    let rows: [(&str, &[u8], &[u8]); 8] = [
        ("graphs", super::FORMAT_KEY, &[0, 1, 0, 1]),
        ("graphs", b"\0later", b""),
        ("graphs", b"N0123456789abcdef", b""),
        ("graphs", &graph, b"\0"),
        ("quads", b"short", b""),
        ("quads", &[1; 64], b"D123"),
        ("terms", &[1; 16], &[0xff]),
        ("log", b"later", b""),
    ];
    for (space, key, value) in rows {
        let store = open_database(old.from.join("craqle/store"));
        let keyspace = store.keyspace(space, KeyspaceOptions::default()).unwrap();
        let before = keyspace.get(key).unwrap();
        keyspace.insert(key, value).unwrap();
        drop((keyspace, store));

        let unreadable = old.step(&format!("graph/{space}")).unreadable;
        assert_eq!(unreadable.len(), 1, "{space}");
        assert!(unreadable[0].contains(&hex::encode(key)), "{unreadable:?}");

        let store = open_database(old.from.join("craqle/store"));
        let keyspace = store.keyspace(space, KeyspaceOptions::default()).unwrap();
        match before {
            Some(before) => keyspace.insert(key, before).unwrap(),
            None => keyspace.remove(key).unwrap(),
        }
    }
}
