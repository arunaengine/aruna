//! Tests that nothing of the old history is carried over, and that each change which only it holds
//! is named with its document, author and time.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{Change, DOCUMENT_EVENTS, FANOUT, GRAPH_EVENTS, RECORDS, SCHEMA, own_peer, shown_time};
use crate::bundle::tests::insert;
use crate::copy::tests::NodeRows;
use crate::migrate::rows::OldNode;
use crate::migrate::tests::{OldFolder, Stepped};
use crate::repair::topic_rows::cursor_key;
use crate::tests::fixtures::{built_kinds, named_kind, open_database};
use aruna_core::document_apply::cursor::AppliedCursor;
use aruna_core::keyspaces::{
    APPLIED_OPS_KEYSPACE, QUARANTINE_USAGE_KEYSPACE, SYNC_QUARANTINE_KEYSPACE,
};
use commonstorage::{Database, KeyspaceOptions};
use irokle::storage::TopicState;
use irokle::{EvictedOp, Op, TopicEviction, TopicId, TopicPayload};
use serde::de::DeserializeOwned;

fn records(old: &OldFolder) -> Database {
    open_database(old.from.join("document-sync"))
}

/// The keys and values of the old records of one kind.
fn read_kind<T: DeserializeOwned>(
    sync: &Database,
    kind: &[u8],
    length: usize,
) -> Vec<(Vec<u8>, T)> {
    let rows = sync
        .keyspace("records", KeyspaceOptions::default())
        .unwrap();
    let rows = rows.prefix(kind).map(|row| row.into_inner().unwrap());
    let rows = rows.filter(|(key, _)| key.len() == length);
    rows.map(|(key, value)| (key.to_vec(), postcard::from_bytes(&value).unwrap()))
        .collect()
}

/// The first event that another node published to a topic of documents, with what it changed.
fn foreign_event(old: &OldFolder) -> (Op, Change) {
    let folders = ["document-sync", "craqle/store"].map(|folder| old.from.join(folder));
    let node = OldNode::open(open_database(&old.from), &folders[0], &folders[1]).unwrap();
    let own = own_peer(&node).unwrap();
    drop(node);
    let ops = read_kind::<Op>(&records(old), b"o", 33);
    let found = ops.into_iter().find_map(|(_, op)| {
        let body = &op.signed.body;
        let is_document = matches!(&body.payload, TopicPayload::Event(event)
            if event.type_id == DOCUMENT_EVENTS);
        let change = Change::of_payload(&body.topic_id, body.author, &body.payload);
        let change = change.filter(|change| change.subject.starts_with("the document"));
        (is_document && body.author != own).then_some((op.clone(), change?))
    });
    found.unwrap()
}

fn line(kind: &str, change: &Change) -> String {
    let (subject, author) = (&change.subject, &change.author);
    let last = shown_time(change.at_ms);
    assert!(last.ends_with('Z'), "{last}");
    format!("{kind}: {subject}, changes by {author}: 1, the last one at {last}")
}

fn numbers(stepped: &Stepped) -> [u64; 6] {
    let numbers = stepped.notes[0]
        .split(' ')
        .filter_map(|word| word.trim_end_matches('.').parse().ok());
    numbers.collect::<Vec<_>>().try_into().unwrap()
}

#[test]
fn leaves_old_history() {
    let expected = [
        [2927, 246, 0, 0, 0, 13],
        [2921, 246, 0, 0, 0, 7],
        [2917, 241, 0, 0, 0, 8],
    ];
    for kind in built_kinds() {
        for (number, expected) in (1..).zip(expected) {
            let old = OldFolder::new(kind, number);
            for name in [RECORDS, FANOUT, APPLIED_OPS_KEYSPACE] {
                let stepped = old.step(name);
                assert_eq!(stepped.unreadable, Vec::<String>::new());
                assert_eq!(stepped.rows, NodeRows::new());
                if name == RECORDS {
                    assert_eq!(numbers(&stepped), expected, "{}", stepped.notes[0]);
                    let mut named = 0;
                    for note in &stepped.notes[1..] {
                        assert!(note.starts_with("confirmed by no other node: "), "{note}");
                        let (_, count) = note.rsplit_once(": ").unwrap();
                        named += count.split(',').next().unwrap().parse::<u64>().unwrap();
                    }
                    assert_eq!(named, expected[5]);
                }
            }
        }
    }
}

#[test]
fn names_unapplied_changes() {
    let old = OldFolder::new(named_kind(), 1);
    let (op, change) = foreign_event(&old);
    let body = &op.signed.body;
    let main = open_database(&old.from);
    let cursors = main.keyspace(APPLIED_OPS_KEYSPACE, KeyspaceOptions::default());
    let cursors = cursors.unwrap();
    let key = cursor_key(&body.topic_id);
    let stored = cursors.get(&key).unwrap().unwrap();
    let mut cursor: AppliedCursor = postcard::from_bytes(&stored).unwrap();
    let later = cursor.clock.get(&body.actor_id) - body.actor_seq;
    // The cursor stands before the event, as if the node had stopped there.
    let mut clock = irokle::ActorClock::default();
    for (actor, seq) in cursor
        .clock
        .iter()
        .filter(|(actor, _)| **actor != body.actor_id)
    {
        clock.observe(*actor, *seq);
    }
    cursor.marks.remove(&body.actor_id);
    if let Some(before) = body.actor_prev {
        clock.observe(body.actor_id, body.actor_seq - 1);
        cursor.marks.insert(body.actor_id, before);
    }
    cursor.clock = clock;
    let cursor = postcard::to_allocvec(&cursor).unwrap();
    cursors.insert(&key[..], cursor).unwrap();
    drop((cursors, main));

    let stepped = old.step(RECORDS);
    assert_eq!(numbers(&stepped)[2], later + 1);
    let expected = (change.subject, format!("changes by {}", change.author));
    let named = |note: &&String| note.contains(&expected.0) && note.contains(&expected.1);
    let note = stepped.notes.iter().find(named).unwrap();
    assert!(note.starts_with("never applied here: "), "{note}");
}

#[test]
fn names_unapplied_graphs() {
    let old = OldFolder::new(named_kind(), 1);
    let sync = records(&old);
    let topics = read_kind::<TopicState>(&sync, b"ts", 34);
    drop(sync);
    let store = open_database(old.from.join("craqle/store"));
    let graphs = store
        .keyspace("graphs", KeyspaceOptions::default())
        .unwrap();
    for (_, topic) in topics {
        if topic.event_type_id == GRAPH_EVENTS {
            let key = [b"C", &topic.topic_id.as_bytes()[..]].concat();
            graphs.remove(key).unwrap();
        }
    }
    drop((graphs, store));

    let stepped = old.step(RECORDS);
    // Of 50 events of graphs, 49 only found a topic.
    assert_eq!(numbers(&stepped)[2], 1);
    let named =
        |note: &&String| note.starts_with("never applied here: the graph https://w3id.org/");
    assert!(
        stepped.notes.iter().any(|note| named(&note)),
        "{:?}",
        stepped.notes
    );
}

#[test]
fn names_kept_back() {
    let old = OldFolder::new(named_kind(), 1);
    let (op, change) = foreign_event(&old);
    let (id, body) = (op.id, op.signed.body.clone());
    let sync = records(&old);
    let waiting = [b"pp", &id.as_bytes()[..]].concat();
    insert(
        &sync,
        "records",
        &waiting,
        &postcard::to_allocvec(&op).unwrap(),
    );
    let eviction = TopicEviction {
        topic_id: body.topic_id,
        losing_genesis: id,
        winning_genesis: id,
        evicted: vec![EvictedOp {
            op_id: id,
            actor_id: body.actor_id,
            author: body.author,
            actor_seq: body.actor_seq,
            payload: body.payload,
        }],
    };
    let key = [b"ev", &id.as_bytes()[..]].concat();
    insert(
        &sync,
        "records",
        &key,
        &postcard::to_allocvec(&eviction).unwrap(),
    );
    insert(&sync, "records", &[b"bn", &[1; 64][..]].concat(), b"");
    insert(&sync, "records", &[b"se", &[1; 32][..]].concat(), b"");
    drop(sync);

    let stepped = old.step(RECORDS);
    assert_eq!(stepped.unreadable, Vec::<String>::new());
    assert_eq!(numbers(&stepped)[2..5], [0, 1, 1]);
    for expected in [
        line("waits for an earlier change", &change),
        line("put out of its topic and not sent again", &change),
        "topics it began to copy from another node, which has them: 1".to_string(),
        "topics it had closed, since it was giving them away: 1".to_string(),
    ] {
        assert!(
            stepped.notes.contains(&expected),
            "{expected}: {:?}",
            stepped.notes
        );
    }
}

#[test]
fn counts_lone_topics() {
    let old = OldFolder::new(named_kind(), 1);
    let sync = records(&old);
    let mut left = 0;
    for (key, mut topic) in read_kind::<TopicState>(&sync, b"ts", 34) {
        left = topic.members.len();
        // The node that is alone in the topic holds events that nobody else has.
        topic.members.retain(|_| false);
        insert(
            &sync,
            "records",
            &key,
            &postcard::to_allocvec(&topic).unwrap(),
        );
    }
    assert!(left > 1);
    for (key, _) in read_kind::<irokle::storage::PeerAck>(&sync, b"ak", 66) {
        let rows = sync.keyspace("records", KeyspaceOptions::default());
        rows.unwrap().remove(key).unwrap();
    }
    drop(sync);
    let stepped = old.step(RECORDS);
    assert_eq!(numbers(&stepped)[5], 0);
    let expected = [
        "events in topics that only this node holds: 2927",
        "topics that only this node holds: 246",
    ];
    assert_eq!(stepped.notes[1..], expected);
}

#[test]
fn names_refused_changes() {
    let old = OldFolder::new(named_kind(), 2);
    let stepped = old.step(SYNC_QUARANTINE_KEYSPACE);
    assert_eq!(stepped.unreadable, Vec::<String>::new());
    assert_eq!(stepped.rows, NodeRows::new());
    let [note] = &stepped.notes[..] else {
        panic!("{:?}", stepped.notes);
    };
    for part in [
        "this node refused at 2026-",
        "the group ",
        "Z: ",
        "does not exist",
    ] {
        assert!(note.contains(part), "{part}: {note}");
    }
    assert_eq!(old.step(QUARANTINE_USAGE_KEYSPACE).rows, NodeRows::new());

    let main = open_database(&old.from);
    let rows = main.keyspace(SYNC_QUARANTINE_KEYSPACE, KeyspaceOptions::default());
    let (_, value) = rows.unwrap().iter().next().unwrap().into_inner().unwrap();
    insert(&main, SYNC_QUARANTINE_KEYSPACE, &[1; 72], &value);
    insert(&main, SYNC_QUARANTINE_KEYSPACE, &[2; 72], b"later form");
    drop(main);
    let unreadable = old.step(SYNC_QUARANTINE_KEYSPACE).unreadable;
    assert!(unreadable[0].starts_with("2 rows of the keyspace sync_quarantine"));
}

#[test]
fn refuses_unknown_records() {
    let old = OldFolder::new(named_kind(), 1);
    let topic = TopicId::from_bytes([1; 32]);
    let state = |sync: &Database| {
        let (_, mut state) = read_kind::<TopicState>(sync, b"ts", 34).remove(0);
        state.topic_id = topic;
        state.event_type_id = "aruna.later.v1".to_string();
        postcard::to_allocvec(&state).unwrap()
    };
    let state = state(&records(&old));
    let rows: [(&str, Vec<u8>, &[u8]); 5] = [
        ("records", b"zz".to_vec(), b""),
        ("records", [b"zm", &[1; 32][..]].concat(), b""),
        ("records", b"sv".to_vec(), &[SCHEMA as u8 - 1]),
        ("records", [b"ts", &topic.as_bytes()[..]].concat(), &state),
        ("document-sync-fanout", b"later".to_vec(), b""),
    ];
    for (space, key, value) in rows {
        let sync = records(&old);
        let keyspace = sync.keyspace(space, KeyspaceOptions::default()).unwrap();
        let before = keyspace.get(&key).unwrap();
        keyspace.insert(&key[..], value).unwrap();
        drop((keyspace, sync));

        let unreadable = old.step(&format!("sync/{space}")).unreadable;
        assert_eq!(unreadable.len(), 1, "{}", hex::encode(&key));
        assert!(unreadable[0].contains(&hex::encode(&key)), "{unreadable:?}");

        let sync = records(&old);
        let keyspace = sync.keyspace(space, KeyspaceOptions::default()).unwrap();
        match before {
            Some(before) => keyspace.insert(&key[..], before).unwrap(),
            None => keyspace.remove(&key[..]).unwrap(),
        }
    }
}
