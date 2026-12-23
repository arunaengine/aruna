//! Tests that documents worked off as one set end as they do one after another, also when a row
//! changes meanwhile or one document of the set is broken.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::document::DocumentReconcileResult;
use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, LINK_CHANGE_KEYSPACE, PENDING_PROJECTION_KEYSPACE, PRUNE_JOB_KEYSPACE,
};
use aruna_core::metadata::{GraphLifecycleRecord, MetadataQueryResults};
use aruna_core::storage_entries::{
    create_projection_entries, graph_lifecycle_entry, metadata_document_key,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::task::{PersistedTaskTimer, TaskKey};
use aruna_rdf_graph::{GraphHandle, GraphOptions};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{
    run_between, seed_open_access, test_context, write_entries, write_value,
};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::metadata::export_rocrate_jsonld;

use super::tests::{create_event, node};
use super::*;
use crate::metadata::after_sync::AfterSyncOperation;
use crate::metadata::local_query::LocalQueryOperation;
use crate::metadata::projection::ProjectEventsOperation;

/// Longer than every retry of a failed job.
const LATER_MS: u64 = 24 * 60 * 60 * 1000;

/// The keyspace and the key of a row.
type RowKey = (&'static str, Vec<u8>);

/// What a run leaves: its rows without their times, and the graph of each document.
#[derive(Debug, PartialEq)]
struct Left {
    rows: BTreeMap<RowKey, Vec<u8>>,
    graphs: BTreeMap<Ulid, Option<String>>,
}

/// One change a node received: a logged event, or the deletion of a document's graph.
#[derive(Clone, Debug)]
enum Change {
    Event(MetadataEventRecord),
    Delete(GraphLifecycleRecord),
}

struct Node {
    storage: StorageHandle,
    context: DriverContext,
    _files: tempfile::TempDir,
}

impl Node {
    fn new() -> Self {
        let files = tempfile::tempdir().expect("a folder for the graph store");
        let options = GraphOptions::default();
        let storage = MemoryStorage::open();
        let graph = GraphHandle::open(files.path(), node(9), None, storage.clone(), options);
        let context = DriverContext {
            graph_handle: Some(graph.expect("the graph store opens")),
            ..test_context(storage.clone())
        };
        Self {
            storage,
            context,
            _files: files,
        }
    }

    /// Stores what applying `changes` stores for their follow-ups.
    async fn receive(&self, changes: &[Change]) {
        for change in changes {
            let rows = match change {
                Change::Event(event) => create_projection_entries(event).unwrap(),
                Change::Delete(tombstone) => vec![graph_lifecycle_entry(tombstone).unwrap()],
            };
            write_entries(&self.storage, rows).await;
        }
    }

    async fn follow_up(&self, changes: &[Change]) -> bool {
        let mut result = DocumentReconcileResult::default();
        for change in changes.iter().cloned() {
            match change {
                Change::Event(event) => result.metadata_create_events.push(event),
                Change::Delete(tombstone) => result.metadata_graph_tombstones.push(tombstone),
            }
        }
        let after = AfterSyncOperation::new(Some(node(9)), result);
        drive(after, &self.context).await.is_ok()
    }

    /// Materializes until nothing is due: the documents of a pass as a set, or one after
    /// another.
    async fn materialize(&self, as_set: bool) {
        for _ in 0..20 {
            let pass = drive(Pass::new(as_set), &self.context).await;
            if pass.expect("the pass ends") == 0 {
                return;
            }
        }
        panic!("the queue never empties");
    }

    async fn graph(&self, document_id: Ulid) -> Option<String> {
        let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
        export_rocrate_jsonld(&self.context, graph_iri).await.ok()
    }

    async fn left(&self, documents: &[Ulid]) -> Left {
        let mut graphs = BTreeMap::new();
        for document_id in documents {
            graphs.insert(*document_id, self.graph(*document_id).await);
        }
        let rows = MemoryStorage::rows(&self.storage).into_iter();
        Left {
            rows: rows.filter_map(untimed).collect(),
            graphs,
        }
    }
}

/// A row without the times it carries; a wake-up timer is left out.
fn untimed(
    ((space, key), value): ((&'static str, ByteView), ByteView),
) -> Option<(RowKey, Vec<u8>)> {
    let (mut key, mut value) = (key.to_vec(), value.to_vec());
    if postcard::from_bytes::<PersistedTaskTimer>(&value).is_ok()
        && postcard::from_bytes::<TaskKey>(&key).is_ok()
    {
        return None;
    }
    match space {
        MATERIALIZATION_STATUS_KEYSPACE => {
            let mut status: Status = postcard::from_bytes(&value).unwrap();
            status.updated_at_ms = 0;
            value = postcard::to_allocvec(&status).unwrap();
        }
        DEAD_LETTER_KEYSPACE => {
            let mut dead_letter: DeadLetterRecord = postcard::from_bytes(&value).unwrap();
            dead_letter.job.due_at_ms = 0;
            (dead_letter.parked_at_ms, dead_letter.requeue_at_ms) = (0, 0);
            value = postcard::to_allocvec(&dead_letter).unwrap();
        }
        // The time leads the key.
        LINK_CHANGE_KEYSPACE => key = key.split_off(8),
        PRUNE_JOB_KEYSPACE => {
            key = key.split_off(8);
            value.clear();
        }
        _ => {}
    }
    Some(((space, key), value))
}

/// One materialization pass, as if every retry were due.
#[derive(Debug, PartialEq)]
struct Pass {
    as_set: bool,
    batch: MaterializationBatchOperation,
}

impl Pass {
    fn new(as_set: bool) -> Self {
        let batch = MaterializationBatchOperation::new(GitNode::default(), 4, false);
        Self { as_set, batch }
    }

    /// Runs the members of a set one after another, unless they run as a set.
    fn turn(&self, next: Next<MetadataDrainResult>) -> Next<usize> {
        match next {
            Next::Call(IoCall::Group(mut group)) if !self.as_set => {
                (group.limit, group.form) = (1, GroupForm::All { deadline: None });
                Next::Call(IoCall::Group(group))
            }
            Next::Call(call) => Next::Call(call),
            Next::Done(drained) => Next::Done(drained.processed),
            other => panic!("unexpected turn: {other:?}"),
        }
    }
}

impl Operation for Pass {
    type Output = usize;
    type Error = MetadataMaterializationError;

    fn stamp(&mut self, now_ms: u64) {
        self.batch.stamp(now_ms + LATER_MS);
    }

    fn first(&mut self) -> MaterializationTurn<usize> {
        self.batch.first().map(|next| self.turn(next))
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<usize> {
        self.batch.next(result).map(|next| self.turn(next))
    }
}

fn document(number: u64) -> Ulid {
    Ulid::from_parts(100, u128::from(number))
}

/// The next random number below `bound`.
fn below(random: &mut u64, bound: u64) -> u64 {
    *random = random
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (*random >> 33) % bound
}

fn crate_payload(document_id: Ulid, name: &str) -> MetadataEventPayload {
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    MetadataEventPayload::RoCrate {
        jsonld: serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                    "about": {"@id": graph_iri}
                },
                {
                    "@id": graph_iri,
                    "@type": "Dataset",
                    "name": name,
                    "description": "Worked off in a set",
                    "datePublished": "2026-01-01",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
                }
            ]
        })
        .to_string(),
    }
}

/// Random creates, replacements, broken crates, checkpoints and deletions of ten documents.
fn random_changes(seed: u64) -> Vec<Change> {
    let mut random = seed;
    let mut changes = Vec::new();
    let mut created = BTreeSet::new();
    for turn in 1..=30u64 {
        let document_id = document(below(&mut random, 10));
        let event_id = Ulid::from_parts(1_000 + turn, 1);
        let name = format!("turn {turn}");
        let mut event = create_event(document_id, event_id, "set");
        event.record.updated_at_ms = turn;
        event.occurred_at_ms = turn;
        match below(&mut random, 12) {
            0 => {
                let record = &event.record;
                let (graph_iri, realm_id) = (record.graph_iri.clone(), record.realm_id);
                let group_id = record.group_id;
                changes.push(Change::Delete(GraphLifecycleRecord::deleted(
                    graph_iri,
                    realm_id,
                    group_id,
                    document_id,
                    turn,
                )));
                continue;
            }
            1 => {
                let jsonld = "{\"@graph\": 7}".to_string();
                event.payload = MetadataEventPayload::RoCrate { jsonld };
            }
            2 => event.payload = MetadataEventPayload::Checkpoint { snapshot: None },
            // Only a create scaffolds a document.
            3..=6 if !created.contains(&document_id) => {}
            _ => event.payload = crate_payload(document_id, &name),
        }
        created.insert(document_id);
        changes.push(Change::Event(event));
    }
    changes
}

fn documents_of(changes: &[Change]) -> Vec<Ulid> {
    let documents: BTreeSet<Ulid> = (changes.iter())
        .map(|change| match change {
            Change::Event(event) => event.record.document_id,
            Change::Delete(tombstone) => tombstone.document_id,
        })
        .collect();
    documents.into_iter().collect()
}

// Random creates, updates and deletes leave the same rows, graphs and open work whether they
// are worked off as sets or one after another.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sets_match_single() {
    let (mut deleted, mut failed) = (0, 0);
    for seed in 1..=12 {
        let changes = random_changes(seed);
        let documents = documents_of(&changes);
        let (set, single) = (Node::new(), Node::new());
        set.receive(&changes).await;
        single.receive(&changes).await;
        let mut single_ok = true;
        for change in &changes {
            single_ok &= single.follow_up(std::slice::from_ref(change)).await;
        }
        assert_eq!(set.follow_up(&changes).await, single_ok, "seed {seed}");
        set.materialize(true).await;
        single.materialize(false).await;
        let (set, single) = (set.left(&documents).await, single.left(&documents).await);
        assert_eq!(set, single, "seed {seed}");
        deleted += set.graphs.values().filter(|graph| graph.is_none()).count();
        failed += (set.rows.iter())
            .filter(|((space, _), _)| *space == MATERIALIZATION_STATUS_KEYSPACE)
            .map(|(_, value)| postcard::from_bytes::<Status>(value).unwrap())
            .filter(|status| status.state == MaterializationState::Failed)
            .count();
    }
    assert!(
        deleted > 5 && failed > 5,
        "{deleted} deleted, {failed} failed"
    );
}

/// Three documents, and a newer version of the one in the middle.
fn three_documents() -> (Vec<Change>, MetadataEventRecord) {
    let events = (1..=3).map(|number| {
        let event_id = Ulid::from_parts(1_000 + number, 1);
        let mut event = create_event(document(number), event_id, "set");
        event.payload = crate_payload(document(number), "first");
        Change::Event(event)
    });
    let mut newer = create_event(document(2), Ulid::from_parts(2_000, 1), "set");
    newer.payload = crate_payload(document(2), "newer");
    (newer.record.updated_at_ms, newer.occurred_at_ms) = (9, 9);
    (events.collect(), newer)
}

// A newer event of one document, or its deletion, arrives between any two calls of the set that
// projects it: what is left is what one of the two orders leaves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projection_sees_change() {
    let (changes, newer) = three_documents();
    let documents = documents_of(&changes);
    let record = newer.record.clone();
    let tombstone = GraphLifecycleRecord::deleted(
        record.graph_iri,
        record.realm_id,
        record.group_id,
        record.document_id,
        9,
    );
    for racing in [Change::Event(newer), Change::Delete(tombstone)] {
        let racing = [racing];
        let run = async |at: Option<usize>, first: bool| {
            let node = Node::new();
            node.receive(&changes).await;
            let race = async {
                node.receive(&racing).await;
                assert!(node.follow_up(&racing).await);
            };
            let set = async { assert!(node.follow_up(&changes).await) };
            match at {
                None if first => {
                    race.await;
                    set.await;
                }
                None => {
                    set.await;
                    race.await;
                }
                Some(at) => {
                    run_between(&node.storage, at, set, race).await?;
                }
            }
            node.materialize(true).await;
            Some(node.left(&documents).await)
        };
        let orders = [run(None, true).await, run(None, false).await];
        for at in 0.. {
            let Some(left) = run(Some(at), true).await else {
                assert!(at > 5, "the set makes too few calls");
                break;
            };
            assert!(
                orders.contains(&Some(left)),
                "{racing:?} at call {at} left what no order leaves"
            );
        }
    }
}

// The same while the set materializes: a newer event is projected between any two of its calls,
// also when the older one is broken. The status never goes back to the older one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn materializing_sees_change() {
    for broken in [false, true] {
        let (mut changes, newer) = three_documents();
        if broken && let Change::Event(event) = &mut changes[1] {
            let jsonld = "{\"@graph\": 7}".to_string();
            event.payload = MetadataEventPayload::RoCrate { jsonld };
        }
        let documents = documents_of(&changes);
        let racing_id = newer.event_id;
        let racing = [Change::Event(newer)];
        let run = async |at: Option<usize>| {
            let node = Node::new();
            node.receive(&changes).await;
            assert!(node.follow_up(&changes).await);
            let race = async {
                node.receive(&racing).await;
                assert!(node.follow_up(&racing).await);
            };
            match at {
                None => race.await,
                Some(at) => {
                    let pass = drive(Pass::new(true), &node.context);
                    run_between(&node.storage, at, pass, race).await?.unwrap();
                }
            }
            assert_eq!(
                status_event(&node, document(2)),
                racing_id,
                "{at:?}, {broken}"
            );
            node.materialize(true).await;
            Some(node.left(&documents).await)
        };
        let expected = run(None).await.unwrap();
        for at in 0.. {
            let Some(left) = run(Some(at)).await else {
                assert!(at > 10, "the set makes too few calls");
                break;
            };
            let at = format!("call {at}, broken {broken}");
            assert_eq!(left.graphs, expected.graphs, "{at}");
            let open = |left: &Left| {
                (left.rows.keys())
                    .filter(|(space, _)| {
                        [MATERIALIZATION_JOB_KEYSPACE, DOCUMENT_JOB_KEYSPACE].contains(space)
                    })
                    .count()
            };
            assert_eq!(open(&left), 0, "{at}");
            let statuses = |left: &Left| -> Vec<_> {
                (left.rows.iter())
                    .filter(|((space, _), _)| *space == MATERIALIZATION_STATUS_KEYSPACE)
                    .map(|(row, value)| (row.clone(), value.clone()))
                    .collect()
            };
            assert_eq!(statuses(&left), statuses(&expected), "{at}");
        }
    }
}

/// The names an anonymous caller finds.
async fn open_names(node: &Node, realm_id: RealmId) -> Vec<String> {
    let names = "SELECT ?name WHERE { ?s <http://schema.org/name> ?name }";
    let query = LocalQueryOperation::new((realm_id, None), None, names.into());
    match drive(query, &node.context).await {
        Ok(MetadataQueryResults::Solutions(rows)) => {
            rows.into_iter().flat_map(|row| row.into_values()).collect()
        }
        other => panic!("the query answers: {other:?}"),
    }
}

/// Whether the registry row of document 1 lets everybody read.
fn is_open(node: &Node) -> bool {
    let row = (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document(1)));
    let row = &MemoryStorage::rows(&node.storage)[&row];
    postcard::from_bytes::<MetadataRegistryRecord>(row)
        .unwrap()
        .public
}

/// The first and a later revision of document 1 with these readers.
fn two_revisions(readers: [bool; 2]) -> [Change; 2] {
    let mut turn = 0;
    readers.map(|public| {
        turn += 1;
        let mut event = create_event(document(1), Ulid::from_parts(1_000 + turn, 1), "readers");
        let name = if public { "open" } else { "secret" };
        event.payload = crate_payload(document(1), &format!("{name} {turn}"));
        event.record.public = public;
        (event.record.updated_at_ms, event.occurred_at_ms) = (turn, turn);
        Change::Event(event)
    })
}

/// A node with a readable realm where the first revision is there and the later one is known.
async fn revised_node(changes: &[Change; 2]) -> (Node, RealmId) {
    let node = Node::new();
    let Change::Event(event) = &changes[0] else {
        panic!("a revision is an event");
    };
    let scope = (
        event.record.realm_id,
        event.record.group_id,
        super::tests::node(9),
    );
    seed_open_access(&node.context, scope, "/denied", None, Vec::new()).await;
    for change in changes {
        let change = std::slice::from_ref(change);
        node.receive(change).await;
        assert!(node.follow_up(change).await);
        if node.graph(document(1)).await.is_none() {
            node.materialize(true).await;
        }
    }
    (node, event.record.realm_id)
}

// The readers of a revision come with its graph: a private one is never shown because the next
// is public, and a document that becomes private is closed at once. A caller reads between any
// two calls of the materialization.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readers_follow_graph() {
    for readers in [[false, true], [true, false], [false, false]] {
        let changes = two_revisions(readers);
        for at in 0.. {
            let (node, realm_id) = revised_node(&changes).await;
            assert!(!is_open(&node), "{readers:?} opened before its graph");
            let early = open_names(&node, realm_id).await;
            assert_eq!(early, [""; 0], "{readers:?} was read early");
            let read = async {
                let names = open_names(&node, realm_id).await;
                assert!(!names.iter().any(|name| name.contains("secret")));
                assert!(names.is_empty() || readers[1], "{readers:?} at call {at}");
            };
            let pass = drive(Pass::new(true), &node.context);
            if run_between(&node.storage, at, pass, read).await.is_none() {
                assert!(at > 5, "the pass makes too few calls");
                break;
            }
            node.materialize(true).await;
            assert_eq!(is_open(&node), readers[1]);
            let shown = open_names(&node, realm_id).await;
            assert_eq!(shown, vec!["\"open 2\""; usize::from(readers[1])]);
        }
    }
}

/// The event the stored status of a document names.
fn status_event(node: &Node, document_id: Ulid) -> Ulid {
    let (space, key) = status_read(document_id);
    let rows = MemoryStorage::rows(&node.storage);
    let status: Status = postcard::from_bytes(&rows[&(space, key)]).unwrap();
    status.event_id
}

/// The documents whose registry rows are there.
fn registered(node: &Node) -> Vec<Ulid> {
    (MemoryStorage::rows(&node.storage).into_keys())
        .filter(|(space, _)| *space == DOCUMENT_INDEX_KEYSPACE)
        .filter_map(|(_, key)| <[u8; 16]>::try_from(key.as_ref()).ok())
        .map(Ulid::from_bytes)
        .collect()
}

// The row of the document in the middle does not decode: the others are projected and built,
// and it goes too once its row is healed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broken_document_waits() {
    let (changes, _) = three_documents();
    let node = Node::new();
    node.receive(&changes).await;
    let row = metadata_document_key(document(2));
    let space = DOCUMENT_INDEX_KEYSPACE;
    write_value(&node.storage, space, row.clone(), vec![0xff]).await;
    assert!(!node.follow_up(&changes).await, "the failure is reported");
    node.materialize(true).await;
    let left = node.left(&documents_of(&changes)).await;
    let built: Vec<_> = (left.graphs.iter())
        .filter_map(|(document_id, graph)| graph.as_ref().map(|_| *document_id))
        .collect();
    assert_eq!(built, [document(1), document(3)]);
    let markers = |node: &Node| {
        (MemoryStorage::rows(&node.storage).keys())
            .filter(|(space, _)| *space == PENDING_PROJECTION_KEYSPACE)
            .count()
    };
    assert_eq!(markers(&node), 1, "the broken document stays queued");

    let delete = StorageEffect::Delete {
        key_space: space,
        key: row,
        txn_id: None,
    };
    node.storage.send_storage_effect(delete).await;
    assert!(node.follow_up(&changes).await);
    node.materialize(true).await;
    assert_eq!(registered(&node), [document(1), document(2), document(3)]);
    assert_eq!(markers(&node), 0);
    let healthy = Node::new();
    healthy.receive(&changes).await;
    assert!(healthy.follow_up(&changes).await);
    healthy.materialize(true).await;
    let documents = documents_of(&changes);
    let (healed, healthy) = (node.left(&documents).await, healthy.left(&documents).await);
    assert_eq!(healed.graphs, healthy.graphs);
}

// The logged event of the document in the middle does not decode: the set finishes the other
// two, reports the failure and keeps the job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broken_event_waits() {
    let (changes, _) = three_documents();
    let node = Node::new();
    node.receive(&changes).await;
    let project = |event: &MetadataEventRecord| {
        ProjectEventsOperation::new(vec![event.clone()], Some(super::tests::node(9)))
    };
    for change in &changes {
        let Change::Event(event) = change else {
            continue;
        };
        drive(project(event), &node.context).await.unwrap();
    }
    let (space, key) = event_read(document(2), Ulid::from_parts(1_002, 1));
    write_value(&node.storage, space, key, vec![0xff]).await;
    let pass = drive(Pass::new(true), &node.context).await;
    assert!(matches!(
        pass,
        Err(MetadataMaterializationError::Conversion(_))
    ));
    let left = node.left(&documents_of(&changes)).await;
    let built: Vec<_> = left.graphs.values().map(Option::is_some).collect();
    assert_eq!(built, [true, false, true]);
    let jobs = |space| left.rows.keys().filter(|row| row.0 == space).count();
    assert_eq!(jobs(MATERIALIZATION_JOB_KEYSPACE), 1);
    assert_eq!(jobs(DOCUMENT_JOB_KEYSPACE), 1);
}
