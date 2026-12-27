//! Tests that documents worked off as one set end as they do one after another, also when a row
//! changes meanwhile or one document of the set is broken.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::path::Path;
use std::task::Poll;

use aruna_core::document::DocumentReconcileResult;
use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{
    DATA_LINK_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, EVENT_LOG_KEYSPACE, LINK_CHANGE_KEYSPACE,
    NODE_STATE_KEYSPACE, PENDING_PROJECTION_KEYSPACE, PRUNE_JOB_KEYSPACE, RAW_REVISION_KEYSPACE,
    VALIDATION_STATUS_KEYSPACE,
};
use aruna_core::metadata::api::{
    ExportMetadataResult, MetadataRawView, RoCrateExportView, UpdateDocumentMutation,
};
use aruna_core::metadata::{
    CRATE_PROFILE_IRI, GraphLifecycleRecord, MetadataBatch, MetadataBatchSource, MetadataDot,
    MetadataQuadOp, MetadataQueryResults, MetadataRawRevision, MetadataSearchHit,
    ProfileValidationState, ProfileValidationStatus,
};
use aruna_core::shard_records::leave_records;
use aruna_core::storage_entries::{
    create_event_key, create_projection_entries, graph_lifecycle_entry, metadata_document_key,
    profile_validation_key, raw_revision_key,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::data::identity::content_id;
use aruna_core::structs::storage::data::link::LinkPosting;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::task::{PersistedTaskTimer, TaskKey};
use aruna_core::time::unix_timestamp_millis;
use aruna_core::user::id::UserId;
use aruna_ops_identity::shard::records::ShardRecordsOperation;
use aruna_ops_identity::sync::shard_placement::sort_node_ids;
use aruna_rdf_graph::{GraphHandle, GraphOptions};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{
    run_between, seed_open_access, send_metadata_effect, test_context, write_entries, write_value,
};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::metadata::export_rocrate_jsonld;

use super::tests::{create_event, node};
use super::*;
use crate::metadata::after_sync::AfterSyncOperation;
use crate::metadata::api::MetadataApiError;
use crate::metadata::api::export::ExportOperation;
use crate::metadata::api::export_types::ExportMetadataRequest;
use crate::metadata::deletion_guard::PruneGraphsOperation;
use crate::metadata::local_query::LocalQueryOperation;
use crate::metadata::profile::validation::{RevalidateOperation, ValidationStatusOperation};
use crate::metadata::projection::{ProjectEventsOperation, ReplayPageOperation};
use crate::metadata::raw_events::RawRevisionState;
use crate::metadata::raw_revision::rendered_revision;
use crate::metadata::text_search::LocalSearchOperation;
use crate::metadata::update_document::{
    UpdateDocumentConfig, UpdateDocumentError, UpdateDocumentOperation,
};
use crate::metadata::update_entry::UpdateEntryOperation;
use crate::tests::metadata_api::rename_payload;

/// Longer than every retry of a failed job.
const LATER_MS: u64 = 24 * 60 * 60 * 1000;
/// The realm of the documents.
const REALM: RealmId = RealmId([7; 32]);

/// The keyspace and the key of a row.
type RowKey = (&'static str, Vec<u8>);

/// What a run leaves: its rows without their times, and the graph of each document.
#[derive(Debug, PartialEq)]
struct Left {
    rows: BTreeMap<RowKey, Vec<u8>>,
    graphs: BTreeMap<Ulid, Option<String>>,
}

impl Left {
    /// Panics with the rows and graphs that differ from `other`.
    fn assert_same(&self, other: &Self, at: &str) {
        assert_eq!(self.graphs, other.graphs, "{at}");
        let rows = self.rows.keys().chain(other.rows.keys());
        let differ: BTreeSet<_> = rows
            .filter(|row| self.rows.get(*row) != other.rows.get(*row))
            .map(|(space, key)| (space, String::from_utf8_lossy(key)))
            .collect();
        assert!(differ.is_empty(), "{at}: {differ:?}");
    }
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

    /// Materializes until nothing is due: the documents as sets, or one after another.
    async fn materialize(&self, as_set: bool) {
        self.work_off(|| Pass::new(as_set)).await;
    }

    async fn work_off(&self, pass: impl Fn() -> Pass) {
        // A retry waits for its time, so the time passes only once nothing else is due.
        let mut waited = false;
        for _ in 0..200 {
            let mut pass = pass();
            pass.ahead_ms = if waited { LATER_MS } else { 0 };
            let done = drive(pass, &self.context).await.expect("the pass ends");
            if waited && done == 0 {
                return;
            }
            waited = done == 0;
        }
        panic!("the queue never empties");
    }

    async fn graph(&self, document_id: Ulid) -> Option<String> {
        let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
        export_rocrate_jsonld(&self.context, graph_iri).await.ok()
    }

    /// Lets everybody read the public documents.
    async fn open(&self) {
        let scope = (REALM, Ulid::from_parts(7, 1), node(9));
        seed_open_access(&self.context, scope, "/denied", None, Vec::new()).await;
    }

    /// What everybody gets of a document.
    async fn export(
        &self,
        document_id: Ulid,
        view: RoCrateExportView,
    ) -> Result<ExportMetadataResult, MetadataApiError> {
        let request = ExportMetadataRequest {
            document_id,
            auth: None,
            view,
            limit: None,
            offset: None,
            after: None,
        };
        drive(ExportOperation::new(REALM, request), &self.context).await
    }

    async fn raw(&self, document_id: Ulid) -> Option<MetadataRawView> {
        match self.export(document_id, RoCrateExportView::Raw).await {
            Ok(ExportMetadataResult::Raw { raw, .. }) => Some(raw),
            _ => None,
        }
    }

    /// What everybody finds by the mention of a thing.
    async fn found(&self, turn: u64) -> Vec<MetadataSearchHit> {
        let reference = ("http://schema.org/mentions".to_string(), thing(turn));
        let words = (String::new(), 10);
        let search = LocalSearchOperation::new((REALM, None), (None, None), words, Some(reference));
        let hits = drive(search, &self.context).await;
        hits.expect("the search answers")
    }

    /// Lets this node change a document with its own clock.
    async fn change(
        &self,
        record: &MetadataRegistryRecord,
        mutation: UpdateDocumentMutation,
        expected_revision: Option<Ulid>,
    ) -> Result<MetadataRegistryRecord, UpdateDocumentError> {
        let update = UpdateDocumentOperation::new(UpdateDocumentConfig {
            actor: Actor {
                node_id: node(9),
                user_id: UserId::local(Ulid::from_parts(7, 2), REALM),
                realm_id: REALM,
            },
            group_id: record.group_id,
            document_id: record.document_id,
            public: None,
            mutation,
            expected_revision,
        });
        let entry = UpdateEntryOperation::new(update, Some(node(9)));
        let changed = drive(entry, &self.context).await;
        self.materialize(true).await;
        changed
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

/// One materialization run at a later time, when every retry is due.
#[derive(Debug, PartialEq)]
struct Pass {
    batch: MaterializationBatchOperation,
    ahead_ms: u64,
}

impl Pass {
    /// Works off the due documents in sets of up to three, or one document after another.
    fn new(as_set: bool) -> Self {
        let mut batch = MaterializationBatchOperation::new(GitNode::default(), 4, false);
        let (sets, documents) = if as_set { (4, 3) } else { (1, 1) };
        batch.limits = SetLimits {
            sets,
            documents,
            ..batch.limits
        };
        let ahead_ms = LATER_MS;
        Self { batch, ahead_ms }
    }

    /// Changes the graphs ahead of their rows.
    fn ahead() -> Self {
        let mut pass = Self::new(true);
        pass.batch.mode.stages = false;
        pass
    }

    /// Works off one set after another, so that every run makes the same calls.
    fn steady() -> Self {
        let mut pass = Self::new(true);
        pass.batch = pass.batch.steady();
        pass
    }

    fn turn(&self, next: Next<MetadataDrainResult>) -> Next<usize> {
        match next {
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
        self.batch.stamp(now_ms + self.ahead_ms);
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

/// Something that a document mentions, whose address is a reference and a data link at once.
fn thing(turn: u64) -> String {
    content_id([turn as u8; 32])
}

/// A merge that lets the root of a document mention one thing more.
fn mention(document_id: Ulid, turn: u64) -> MetadataEventPayload {
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    let (actor, counter) = ([turn as u8; 32], 1);
    MetadataEventPayload::ApplyBatch {
        batch: MetadataBatch {
            ops: vec![MetadataQuadOp::Add {
                subject: format!("<{graph_iri}>"),
                predicate: "<http://schema.org/mentions>".to_string(),
                object: format!("<{}>", thing(turn)),
                dot: MetadataDot { actor, counter },
            }],
            graph_iri,
            actor,
            counter,
            base_clock: craqle::VectorClock::default(),
            timestamp_millis: 1,
        },
        authored: MetadataBatchSource::UpsertContextualEntity {
            jsonld: "{}".to_string(),
        },
    }
}

/// Random creates, also broken ones, merges, checkpoints and deletions of ten documents.
fn random_changes(seed: u64) -> Vec<Change> {
    let mut random = seed;
    let mut changes = Vec::new();
    let mut created = BTreeMap::<Ulid, (Ulid, bool)>::new();
    for turn in 1..=30u64 {
        let document_id = document(below(&mut random, 10));
        let event_id = Ulid::from_parts(1_000 + turn, 1);
        let name = format!("turn {turn}");
        let mut event = create_event(document_id, event_id, "set");
        event.record.updated_at_ms = turn;
        event.occurred_at_ms = turn;
        event.record.public = below(&mut random, 2) == 0;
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
            // A document has one create, which any later event names. Nobody changes one whose
            // create is broken, as no node accepts such a create of its own.
            kind if created.contains_key(&document_id) => {
                let (create_id, broken) = created[&document_id];
                event.record.establishing_event_id = create_id;
                event.payload = match kind {
                    4.. if !broken => mention(document_id, turn),
                    _ => MetadataEventPayload::Checkpoint { snapshot: None },
                };
                // Without a graph each of them fails, and an opening waits for all before it.
                event.record.public &= !broken;
            }
            1..=2 => {
                let jsonld = "{\"@graph\": 7}".to_string();
                event.payload = MetadataEventPayload::RoCrate { jsonld };
                created.insert(document_id, (event_id, true));
            }
            3..=6 => {}
            _ => event.payload = crate_payload(document_id, &name),
        }
        created.entry(document_id).or_insert((event_id, false));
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

// Random creates, updates, deletes and changes of the readers leave the same rows, graphs and
// open work whether they are worked off as sets or one after another, and whether a graph is
// staged with its rows or changed ahead of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sets_match_single() {
    let (mut deleted, mut failed, mut merged) = (0, 0, 0);
    for seed in 1..=12 {
        let changes = random_changes(seed);
        let documents = documents_of(&changes);
        let (set, single, ahead) = (Node::new(), Node::new(), Node::new());
        for node in [&set, &single, &ahead] {
            node.receive(&changes).await;
        }
        let mut single_ok = true;
        for change in &changes {
            single_ok &= single.follow_up(std::slice::from_ref(change)).await;
        }
        assert_eq!(set.follow_up(&changes).await, single_ok, "seed {seed}");
        ahead.follow_up(&changes).await;
        set.materialize(true).await;
        single.materialize(false).await;
        ahead.work_off(Pass::ahead).await;
        let (set, single) = (set.left(&documents).await, single.left(&documents).await);
        set.assert_same(&single, &format!("seed {seed}, one by one"));
        let ahead = ahead.left(&documents).await;
        set.assert_same(&ahead, &format!("seed {seed}, graphs ahead"));
        deleted += set.graphs.values().filter(|graph| graph.is_none()).count();
        let mentions = |graph: &&String| (1..=30).any(|turn| graph.contains(&thing(turn)));
        merged += set.graphs.values().flatten().filter(mentions).count();
        failed += (set.rows.iter())
            .filter(|((space, _), _)| *space == MATERIALIZATION_STATUS_KEYSPACE)
            .map(|(_, value)| postcard::from_bytes::<Status>(value).unwrap())
            .filter(|status| status.state == MaterializationState::Failed)
            .count();
    }
    assert!(
        deleted > 5 && failed > 5 && merged > 5,
        "{deleted} deleted, {failed} failed, {merged} merged"
    );
}

// The merges reach a node after everything else, each after the graph with the later ones was
// built. Its graphs, raw revisions and answers to a search are those of a node that got them in
// their order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_merges_match() {
    let is_merge = |change: &Change| {
        matches!(change, Change::Event(event)
            if matches!(event.payload, MetadataEventPayload::ApplyBatch { .. }))
    };
    let mut found = 0;
    for seed in 1..=6 {
        let changes = random_changes(seed);
        let (merges, others): (Vec<_>, Vec<_>) = changes.iter().cloned().partition(is_merge);
        let mut late = vec![others];
        late.extend(merges.into_iter().rev().map(|merge| vec![merge]));
        let ordered = [changes.clone()];
        let mut expected = None;
        for (parts, stages) in [(&ordered[..], true), (&late[..], true), (&late[..], false)] {
            let node = Node::new();
            for part in parts {
                node.receive(part).await;
                node.follow_up(part).await;
                let pass = || match stages {
                    true => Pass::new(true),
                    false => Pass::ahead(),
                };
                node.work_off(pass).await;
            }
            node.open().await;
            let (mut documents, mut hits) = (Vec::new(), Vec::new());
            for document_id in documents_of(&changes) {
                documents.push((node.graph(document_id).await, node.raw(document_id).await));
            }
            for turn in 1..=30 {
                hits.push(node.found(turn).await);
            }
            found += hits.iter().flatten().count();
            let (same, same_hits) =
                expected.get_or_insert_with(|| (documents.clone(), hits.clone()));
            let at = format!("seed {seed}, {} parts, staged {stages}", parts.len());
            assert_eq!(&hits, same_hits, "{at}");
            assert_eq!(&documents, same, "{at}");
        }
    }
    assert!(found > 5, "{found} found");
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
    newer.record.establishing_event_id = Ulid::from_parts(1_002, 1);
    newer.payload = mention(document(2), 9);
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

// A deletion between any two calls of a set wins: the graph never comes back, and nothing stays
// due. The other documents of the set are built.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn materializing_sees_deletion() {
    let (changes, newer) = three_documents();
    let record = newer.record;
    let tombstone = GraphLifecycleRecord::deleted(
        record.graph_iri,
        record.realm_id,
        record.group_id,
        record.document_id,
        9,
    );
    let racing = [Change::Delete(tombstone)];
    for at in 0.. {
        let node = Node::new();
        node.receive(&changes).await;
        assert!(node.follow_up(&changes).await);
        let race = async {
            node.receive(&racing).await;
            assert!(node.follow_up(&racing).await);
            // Nobody prunes the graph again, so a commit after this must not bring it.
            let pruned = drive(PruneGraphsOperation::new(), &node.context).await;
            pruned.expect("the prune ends");
        };
        let pass = drive(Pass::new(true), &node.context);
        if run_between(&node.storage, at, pass, race).await.is_none() {
            assert!(at > 5, "the set makes too few calls");
            break;
        }
        node.materialize(true).await;
        let left = node.left(&documents_of(&changes)).await;
        let built: Vec<_> = left.graphs.values().map(Option::is_some).collect();
        assert_eq!(built, [true, false, true], "call {at}");
        let jobs = left.rows.keys().filter(|(space, _)| {
            [MATERIALIZATION_JOB_KEYSPACE, DOCUMENT_JOB_KEYSPACE].contains(space)
        });
        assert_eq!(jobs.count(), 0, "call {at}");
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

/// Revisions of document 1 one after another with these readers: its create and changes of its
/// name.
fn revisions(readers: &[bool]) -> Vec<Change> {
    let named = |turn: u64| {
        let name = if readers[turn as usize - 1] {
            "open"
        } else {
            "secret"
        };
        (Ulid::from_parts(1_000 + turn, 1), format!("{name} {turn}"))
    };
    let revision = |(turn, public): (u64, &bool)| {
        let (event_id, name) = named(turn);
        let mut event = create_event(document(1), event_id, "readers");
        event.payload = crate_payload(document(1), &name);
        if turn > 1
            && let MetadataEventPayload::RoCrate { jsonld } = &event.payload
        {
            let (old_id, old_name) = named(turn - 1);
            let (old, new) = ((old_id, old_name.as_str()), (event_id, name.as_str()));
            let known: Vec<_> = (1..turn).map(|before| named(before).0).collect();
            let crate_of = (jsonld.clone(), &known[..]);
            event.payload = rename_payload(&event.record.graph_iri, old, new, crate_of);
        }
        event.record.public = *public;
        event.record.establishing_event_id = Ulid::from_parts(1_001, 1);
        (event.record.updated_at_ms, event.occurred_at_ms) = (turn, turn);
        Change::Event(event)
    };
    (1..).zip(readers).map(revision).collect()
}

/// A node with a readable realm where the first revision is there and the others are known.
async fn revised_node(changes: &[Change]) -> (Node, RealmId) {
    let node = Node::new();
    node.open().await;
    for change in changes {
        let change = std::slice::from_ref(change);
        node.receive(change).await;
        assert!(node.follow_up(change).await);
        if node.graph(document(1)).await.is_none() {
            node.materialize(true).await;
        }
    }
    (node, REALM)
}

// The readers of a revision come with its graph: a private one is never shown because the next
// is public, and a document that becomes private is closed at once. A caller reads between any
// two calls of the materialization.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readers_follow_graph() {
    for readers in [
        &[false, true][..],
        &[true, false],
        &[false, true, false],
        &[true, false, true],
    ] {
        let changes = revisions(readers);
        let last = readers[readers.len() - 1];
        for at in 0.. {
            let (node, realm_id) = revised_node(&changes).await;
            assert!(!is_open(&node), "{readers:?} opened before its graph");
            let early = open_names(&node, realm_id).await;
            assert_eq!(early, [""; 0], "{readers:?} was read early");
            let read = async {
                let names = open_names(&node, realm_id).await;
                assert!(!names.iter().any(|name| name.contains("secret")));
                assert!(names.is_empty() || last, "{readers:?} at call {at}");
            };
            let pass = drive(Pass::new(true), &node.context);
            if run_between(&node.storage, at, pass, read).await.is_none() {
                assert!(at > 5, "the pass makes too few calls");
                break;
            }
            node.materialize(true).await;
            assert_eq!(is_open(&node), last);
            let shown = open_names(&node, realm_id).await;
            let name = format!("\"open {}\"", readers.len());
            assert_eq!(shown, vec![name; usize::from(last)], "{readers:?}");
        }
    }
}

// The change that closes a document may have a lower id than the save it closes, as when the clocks
// of two holders differ. The graph of the higher id must not open the document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn newest_row_decides() {
    let mut changes = revisions(&[false, true, false]);
    if let Change::Event(event) = &mut changes[1] {
        event.event_id = Ulid::from_parts(2_000, 1);
        event.record.last_event_id = event.event_id;
    }
    let (node, realm_id) = revised_node(&changes).await;
    node.materialize(true).await;
    assert!(!is_open(&node), "the save did not know the closing");
    assert_eq!(open_names(&node, realm_id).await, [""; 0]);
}

// The row of a revision is stored, but the cache does not have it when the graph follows, as
// when the projection stops in between. Nobody reads the new content under the old readers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uncached_row_counts() {
    let changes = revisions(&[true, false]);
    let (node, realm_id) = revised_node(&changes[..1]).await;
    assert_eq!(open_names(&node, realm_id).await, ["\"open 1\""]);
    node.receive(&changes[1..]).await;
    let Change::Event(event) = &changes[1] else {
        panic!("a revision is an event");
    };
    let project = ProjectEventsOperation::new(vec![event.clone()], None);
    let cacheless = test_context(node.storage.clone());
    drive(project, &cacheless).await.expect("the projection");
    node.materialize(true).await;
    assert!(node.graph(document(1)).await.unwrap().contains("secret 2"));
    assert_eq!(open_names(&node, realm_id).await, [""; 0]);
}

// An event is logged before its row says who may read it. Until then the raw view shows the
// revision before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_view_waits() {
    let changes = revisions(&[true, false]);
    let (node, _) = revised_node(&changes[..1]).await;
    node.receive(&changes[1..]).await;
    let raw = node.raw(document(1)).await;
    let raw = raw.expect("everybody may read the first revision");
    assert!(raw.revision.jsonld.contains("open 1"));
    assert!(node.follow_up(&changes[1..]).await);
    let raw = node.raw(document(1)).await;
    assert_eq!(raw, None, "the document is private now");
}

/// Four due documents, one of them broken and one with a further revision, and their run.
struct DocumentSet {
    changes: Vec<Change>,
    /// What a run without a fault leaves.
    left: std::sync::OnceLock<Left>,
}

impl DocumentSet {
    fn new() -> Self {
        let (mut changes, newer) = three_documents();
        let event_id = Ulid::from_parts(1_004, 1);
        changes.push(Change::Event(create_event(document(4), event_id, "set")));
        if let Change::Event(event) = &mut changes[0] {
            let jsonld = "{\"@graph\": 7}".to_string();
            event.payload = MetadataEventPayload::RoCrate { jsonld };
        }
        changes.push(Change::Event(newer));
        let left = std::sync::OnceLock::new();
        Self { changes, left }
    }

    fn node(context: &DriverContext) -> Node {
        Node {
            storage: context.storage_handle.clone(),
            context: context.clone(),
            _files: tempfile::tempdir().expect("a folder"),
        }
    }
}

impl Scenario for DocumentSet {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        let (files, options) = (files.join("meta"), GraphOptions::default());
        let graph = GraphHandle::open(files, node(9), None, storage.clone(), options);
        DriverContext {
            graph_handle: Some(graph.expect("the graph store opens")),
            ..test_context(storage)
        }
    }

    async fn seed(&self, context: &DriverContext) {
        let node = Self::node(context);
        node.receive(&self.changes).await;
        assert!(node.follow_up(&self.changes).await);
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let pass = drive(Pass::steady(), context).await;
        pass.map(|_| ()).map_err(|error| error.to_string())
    }

    async fn recover(&self, context: &DriverContext) {
        Self::node(context).materialize(true).await;
    }

    async fn check(&self, context: &DriverContext, _: &Path, _: bool) -> Vec<String> {
        let left = (Self::node(context))
            .left(&documents_of(&self.changes))
            .await;
        // A fault that hit an attempt is counted, which changes nothing else.
        let left = Left {
            rows: (left.rows.into_iter())
                .filter(|((space, _), _)| *space != MATERIALIZATION_STATUS_KEYSPACE)
                .collect(),
            ..left
        };
        let expected = self.left.get_or_init(|| Left {
            rows: left.rows.clone(),
            graphs: left.graphs.clone(),
        });
        let rows = |left: &Left| left.rows.keys().cloned().collect::<BTreeSet<_>>();
        let mut problems = Vec::new();
        if left.graphs != expected.graphs {
            problems.push("the graphs differ".to_string());
        }
        for row in rows(&left).symmetric_difference(&rows(expected)) {
            problems.push(format!("{row:?} is there only once"));
        }
        problems
    }
}

// Whatever call of a set fails or is the last one of the process, the next runs leave the same
// graphs, rows and open work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn faults_leave_sets() {
    assert_sound(&DocumentSet::new()).await;
}

/// Polls `run` at most `polls` times and drops it then; whether it ended before.
async fn ends_within(run: impl Future, polls: usize) -> bool {
    let mut run = std::pin::pin!(run);
    let mut left = polls;
    std::future::poll_fn(|cx| {
        let Some(fewer) = left.checked_sub(1) else {
            return Poll::Ready(false);
        };
        left = fewer;
        run.as_mut().poll(cx).map(|_| true)
    })
    .await
}

// The run is gone after any of its polls, perhaps while its graphs are being staged on another
// thread. Nothing of the set stays held, and the next runs leave what one run leaves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_run_resumes() {
    let set = DocumentSet::new();
    let documents = documents_of(&set.changes);
    let run = async |polls: usize| {
        let node = Node::new();
        set.seed(&node.context).await;
        let ended = ends_within(drive(Pass::new(true), &node.context), polls).await;
        node.materialize(true).await;
        (ended, node.left(&documents).await)
    };
    let (_, whole) = run(usize::MAX).await;
    for polls in 0.. {
        let (ended, left) = run(polls).await;
        left.assert_same(&whole, &format!("{polls} polls"));
        if ended {
            assert!(polls > 3, "the run takes too few polls");
            break;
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

// A graph is there although nothing of its document was finished, as after a run that changed the
// graph ahead of its rows and stopped. The set leaves it out, and the document goes alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leftover_graph_replaced() {
    let (changes, _) = three_documents();
    let (node, healthy) = (Node::new(), Node::new());
    for node in [&node, &healthy] {
        node.receive(&changes).await;
        assert!(node.follow_up(&changes).await);
    }
    let Change::Event(event) = &changes[1] else {
        panic!("a revision is an event");
    };
    let mut leftover = event.clone();
    leftover.payload = crate_payload(document(2), "leftover");
    let apply = graph_materialization_effect(&leftover);
    let applied = send_metadata_effect(&node.context, apply).await;
    let applied_event = matches!(
        applied,
        Event::Metadata(MetadataEvent::ApplyRoCrateResult { .. })
    );
    assert!(applied_event, "{applied:?}");
    node.materialize(true).await;
    healthy.materialize(true).await;
    let documents = documents_of(&changes);
    let (left, healthy) = (node.left(&documents).await, healthy.left(&documents).await);
    left.assert_same(&healthy, "with a leftover graph");
}

/// A node where the second of three changes of document 1 comes after the graph with the third was
/// built. Each of the two is a merge that mentions one thing.
async fn late_node(pass: fn() -> Pass) -> Node {
    let mut changes = revisions(&[true; 3]);
    for (turn, change) in (1..).zip(&mut changes).skip(1) {
        if let Change::Event(event) = change {
            event.payload = mention(document(1), turn);
        }
    }
    changes.swap(1, 2);
    let (node, _) = revised_node(&changes[..1]).await;
    for change in changes[1..].chunks(1) {
        node.receive(change).await;
        assert!(node.follow_up(change).await);
        node.work_off(pass).await;
    }
    node
}

// A merge that comes late stores its references and links under the event that the registry row
// names, so that readers find what each merge mentions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_merge_lookup() {
    for pass in [|| Pass::new(true), Pass::ahead] {
        let node = late_node(pass).await;
        let found = [node.found(2).await.len(), node.found(3).await.len()];
        assert_eq!(found, [1, 1]);
        let newest = Ulid::from_parts(1_003, 1);
        assert_eq!(status_event(&node, document(1)), newest);
        let links: Vec<Ulid> = (MemoryStorage::rows(&node.storage).into_iter())
            .filter(|((space, _), _)| *space == DATA_LINK_KEYSPACE)
            .map(|(_, posting)| LinkPosting::from_bytes(&posting).unwrap().cursor)
            .collect();
        assert_eq!(links, [newest; 2]);
    }
}

// The status names the newest event with the graph as the late merge left it, so the raw view
// knows which event it shows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_merge_status() {
    for pass in [|| Pass::new(true), Pass::ahead] {
        let raw = late_node(pass).await.raw(document(1)).await;
        let raw = raw.expect("everybody may read the document");
        let shown = [2, 3].map(|turn| raw.revision.jsonld.contains(&thing(turn)));
        assert_eq!(shown, [true, true]);
        assert_eq!(raw.projection_state, MaterializationState::Materialized);
        assert_eq!(raw.projected_event_id, Some(Ulid::from_parts(1_003, 1)));
    }
}

/// Document 1 on a node that holds it too and whose clock is behind the last change.
async fn behind_node() -> (Node, MetadataRegistryRecord) {
    let mut changes = revisions(&[true, true]);
    let ahead_ms = unix_timestamp_millis() + 240_000;
    for (index, change) in changes.iter_mut().enumerate() {
        let Change::Event(event) = change else {
            panic!("a revision is an event");
        };
        event.record.holder_node_ids.push(node(9));
        sort_node_ids(&mut event.record.holder_node_ids);
        if index == 1 {
            event.event_id = Ulid::from_parts(ahead_ms, 1);
            event.record.last_event_id = event.event_id;
            (event.record.updated_at_ms, event.occurred_at_ms) = (ahead_ms, ahead_ms);
        }
    }
    let (node, _) = revised_node(&changes).await;
    node.materialize(true).await;
    let Change::Event(event) = changes.remove(1) else {
        panic!("a revision is an event");
    };
    (node, event.record)
}

fn new_file() -> UpdateDocumentMutation {
    UpdateDocumentMutation::UpsertDataEntity {
        jsonld: r#"{"@id":"new.csv","@type":"File","name":"New"}"#.to_string(),
    }
}

// A change with a clock behind the last one is the newest all the same. The replay of the log at
// a start keeps its row, and the document stays readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_preserves_export() {
    let (holder, record) = behind_node().await;
    let changed = holder.change(&record, new_file(), None).await.unwrap();
    let full = || holder.export(document(1), RoCrateExportView::Full);
    let before = full().await.expect("the document is readable");
    let replay = ReplayPageOperation::new(None, Some(node(9)));
    let (_, next) = drive(replay, &holder.context).await.unwrap();
    assert_eq!(next, None);
    holder.materialize(true).await;
    assert_eq!(full().await, Ok(before));
    assert_eq!(status_event(&holder, document(1)), changed.last_event_id);
}

/// Moves the entry of a document aside, as a node does that left the shard.
async fn move_aside(node: &Node, document_id: Ulid) {
    let row = (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id));
    let row = MemoryStorage::rows(&node.storage).remove(&row).unwrap();
    let record: MetadataRegistryRecord = postcard::from_bytes(&row).unwrap();
    let left = leave_records(
        (NODE_STATE_KEYSPACE, Key::default(), None),
        &[(record, row)],
    );
    let deletes = StorageEffect::BatchDelete {
        deletes: left.deletes,
        txn_id: None,
    };
    node.storage.send_storage_effect(deletes).await;
    write_entries(&node.storage, left.writes).await;
}

// A node starts again after it left the shard of a document, which others may have deleted since.
// The replay of its log must not bring the entry back. Once the node holds the shard again, it has
// the rows and graphs of a node that never left, whenever it built the document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn left_document_returns() {
    let (changes, newer) = three_documents();
    let documents = documents_of(&changes);
    let placement = newer.record.placement;
    let newer = [Change::Event(newer)];
    let run = async |away: bool, built: usize| {
        let node = Node::new();
        node.receive(&changes).await;
        assert!(node.follow_up(&changes).await);
        for step in 0..3 {
            if step == built {
                node.materialize(true).await;
            }
            if step == 0 && away {
                move_aside(&node, document(2)).await;
                let replay = ReplayPageOperation::new(None, Some(super::tests::node(9)));
                let replayed = drive(replay, &node.context).await;
                assert_eq!(replayed.expect("the replay runs").1, None);
                let row = (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document(2)));
                let rows = MemoryStorage::rows(&node.storage);
                assert!(
                    !rows.contains_key(&row),
                    "the replay brought the entry back"
                );
            }
            if step == 1 && away {
                let enter = ShardRecordsOperation::new(REALM, placement);
                drive(enter, &node.context)
                    .await
                    .expect("the entry returns");
            }
        }
        node.receive(&newer).await;
        assert!(node.follow_up(&newer).await);
        node.materialize(true).await;
        node.left(&documents).await
    };
    for built in 0..3 {
        let (stayed, returned) = (run(false, built).await, run(true, built).await);
        returned.assert_same(&stayed, &format!("built at step {built}"));
    }
}

/// The create of document 1 with a Profile, and two saves of its name and license that do not know
/// each other.
fn crossed_saves() -> [Change; 3] {
    let create_id = Ulid::from_parts(1_001, 1);
    let license = |name: &str| format!("https://example.org/{name}");
    [(1, "base"), (2, "alpha"), (3, "beta")].map(|(turn, name)| {
        let event_id = Ulid::from_parts(1_000 + turn, 1);
        let mut event = create_event(document(1), event_id, "crossed");
        let MetadataEventPayload::RoCrate { jsonld } = crate_payload(document(1), name) else {
            panic!("the payload is a crate");
        };
        let mut saved: serde_json::Value = serde_json::from_str(&jsonld).unwrap();
        let root = &mut saved["@graph"][1];
        root["conformsTo"] = serde_json::json!({"@id": CRATE_PROFILE_IRI});
        root["license"] = serde_json::json!({"@id": license(name)});
        let jsonld = saved.to_string();
        event.payload = match turn {
            1 => MetadataEventPayload::RoCrate { jsonld },
            _ => {
                let (old, new) = ((create_id, "base"), (event_id, name));
                rename_payload(&event.record.graph_iri, old, new, (jsonld, &[create_id]))
            }
        };
        if let MetadataEventPayload::ApplyBatch { batch, .. } = &mut event.payload {
            let mut licensed = batch.ops.clone();
            for op in &mut licensed {
                let (MetadataQuadOp::Add {
                    predicate, object, ..
                }
                | MetadataQuadOp::Remove {
                    predicate, object, ..
                }) = op;
                *predicate = "<http://schema.org/license>".to_string();
                *object = format!("<{}>", license(object.trim_matches('"')));
            }
            batch.ops.extend(licensed);
        }
        event.record.establishing_event_id = create_id;
        (event.record.updated_at_ms, event.occurred_at_ms) = (turn, turn);
        Change::Event(event)
    })
}

// Each of two saves fits the Profile, both together give the dataset two licenses. Whichever comes
// first, every server shows the joined text and says how much of it does not fit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crossed_saves_agree() {
    let [create, first, second] = crossed_saves();
    let mut shown = Vec::new();
    for order in [[&create, &first, &second], [&create, &second, &first]] {
        let node = Node::new();
        node.open().await;
        for (step, change) in order.into_iter().enumerate() {
            node.receive(std::slice::from_ref(change)).await;
            assert!(node.follow_up(std::slice::from_ref(change)).await);
            node.materialize(true).await;
            let raw = node.raw(document(1)).await.expect("everybody may read");
            assert_eq!(raw.revision.merged.is_some(), step == 2, "{raw:?}");
        }
        shown.push(node.raw(document(1)).await.unwrap().revision);
    }
    let revision = &shown[0];
    let licenses = ["base", "alpha", "beta"].map(|name| format!("example.org/{name}"));
    let shows = licenses.map(|license| revision.jsonld.contains(&license));
    assert_eq!(shows, [false, true, true]);
    assert_eq!(revision.winning_event_id, Ulid::from_parts(1_003, 1));
    let note = revision.merged.as_ref().expect("the note is there");
    assert_eq!((&note.jsonld, note.findings), (&revision.jsonld, 1));
    assert_eq!(revision, &shown[1]);
}

// A third save is there but waits for a change that this node does not have. The joined text of the
// first two is shown meanwhile, with its note.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_save_noted() {
    let [create, first, second] = crossed_saves();
    let mut third = create_event(document(1), Ulid::from_parts(1_004, 1), "crossed");
    third.record.establishing_event_id = Ulid::from_parts(1_001, 1);
    third.payload = mention(document(1), 4);
    if let MetadataEventPayload::ApplyBatch { batch, .. } = &mut third.payload {
        let missing = craqle::ActorId::from_bytes([5; 32]);
        batch.base_clock.advance(missing, 1);
    }
    let (node, _) = revised_node(&[create, first]).await;
    node.materialize(true).await;
    let late = [second, Change::Event(third)];
    node.receive(&late).await;
    assert!(node.follow_up(&late).await);
    let _ = drive(Pass::new(true), &node.context).await;
    let revision = node.raw(document(1)).await.unwrap().revision;
    assert_eq!(revision.winning_event_id, Ulid::from_parts(1_003, 1));
    assert_eq!(revision.merged.map(|note| note.findings), Some(1));
}

// A row from before holds the save that came first, with the joined text beside it. It is read as
// the joined text all the same, and its check counts until the document is checked again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn older_row_joined() {
    let changes = crossed_saves();
    let (node, _) = revised_node(&changes).await;
    node.materialize(true).await;
    let joined = node.raw(document(1)).await.unwrap().revision;
    let rows = MemoryStorage::rows(&node.storage);
    let raw_key = (RAW_REVISION_KEYSPACE, raw_revision_key(document(1)));
    let status_key = (
        VALIDATION_STATUS_KEYSPACE,
        profile_validation_key(document(1)),
    );
    let row = (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document(1)));
    let record: MetadataRegistryRecord = postcard::from_bytes(&rows[&row]).unwrap();
    let MetadataEventPayload::RoCrate { jsonld } = crate_payload(document(1), "alpha") else {
        panic!("the payload is a crate");
    };
    let older = rendered_revision(jsonld, Ulid::from_parts(1_002, 1)).unwrap();
    let mut status: ProfileValidationStatus = postcard::from_bytes(&rows[&status_key]).unwrap();
    status.dataset_digest = older.dataset_digest;
    let mut state: RawRevisionState = postcard::from_bytes(&rows[&raw_key]).unwrap();
    state.revision = Some(MetadataRawRevision {
        merged: joined.merged.clone(),
        ..older
    });
    let state = postcard::to_allocvec(&state).unwrap();
    let status = postcard::to_allocvec(&status).unwrap();
    let old_rows = vec![
        (raw_key.0, raw_key.1, state.into()),
        (status_key.0, status_key.1, status.into()),
    ];
    write_entries(&node.storage, old_rows).await;
    for checked in [false, true] {
        if checked {
            let check = RevalidateOperation::new(None, record.clone());
            drive(check, &node.context).await.expect("the check runs");
        }
        assert_eq!(node.raw(document(1)).await.unwrap().revision, joined);
        let status = ValidationStatusOperation::new(None, record.clone());
        let status = drive(status, &node.context).await.unwrap();
        assert_eq!(status.state, ProfileValidationState::Invalid);
    }
}

// An opening that is built while the entry is aside keeps no text from before either: everybody
// may read the document once it returns. The text before it comes from a public change that did not
// know the document as closed, and the opening has a description too many for its Profile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aside_opening_forgets() {
    let mut changes = revisions(&[false, true]);
    let Some(Change::Event(mut opening)) = changes.pop() else {
        panic!("a revision is an event");
    };
    let mut noted = create_event(document(1), Ulid::from_parts(1_001, 5), "readers");
    noted.payload = mention(document(1), 3);
    noted.record.establishing_event_id = Ulid::from_parts(1_001, 1);
    (noted.record.updated_at_ms, noted.occurred_at_ms) = (1, 1);
    assert!(noted.record.public);
    changes.push(Change::Event(noted));
    let placement = opening.record.placement;
    let MetadataEventPayload::ApplyBatch { batch, .. } = &mut opening.payload else {
        panic!("the second revision is a merge");
    };
    let (actor, counter) = (batch.actor, batch.counter);
    let profile = format!("<{CRATE_PROFILE_IRI}>");
    for (predicate, object) in [
        ("<http://purl.org/dc/terms/conformsTo>", profile.as_str()),
        ("<http://schema.org/description>", "\"One too many\""),
    ] {
        batch.ops.push(MetadataQuadOp::Add {
            subject: format!("<{}>", batch.graph_iri),
            predicate: predicate.to_string(),
            object: object.to_string(),
            dot: MetadataDot { actor, counter },
        });
    }
    let opening = [Change::Event(opening)];
    for (away, as_set) in [(false, true), (true, true), (true, false)] {
        let (node, _) = revised_node(&changes).await;
        node.materialize(true).await;
        assert!(!is_open(&node));
        node.receive(&opening).await;
        assert!(node.follow_up(&opening).await);
        if away {
            move_aside(&node, document(1)).await;
        }
        node.materialize(as_set).await;
        if away {
            let enter = ShardRecordsOperation::new(REALM, placement);
            let entered = drive(enter, &node.context).await;
            entered.expect("the entry returns");
        }
        let key = (
            VALIDATION_STATUS_KEYSPACE,
            profile_validation_key(document(1)),
        );
        let verdict = MemoryStorage::rows(&node.storage).remove(&key).unwrap();
        let verdict: ProfileValidationStatus = postcard::from_bytes(&verdict).unwrap();
        assert_eq!(verdict.state, ProfileValidationState::Invalid);
        let raw = node.raw(document(1)).await;
        let raw = raw.expect("everybody may read the document");
        let shown = ["secret 1", "open 2"].map(|name| raw.revision.jsonld.contains(name));
        assert_eq!(shown, [false, true], "away: {away}, as a set: {as_set}");
    }
}

// A build that stopped left its hold on the Git view of the document. The next one takes it away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn left_hold_goes() {
    let (node, _) = revised_node(&revisions(&[true, true])).await;
    let hold = document_job_key(document(1), Ulid::from_parts(1_002, 1));
    let space = MATERIALIZATION_CAPTURE_KEYSPACE;
    write_entries(
        &node.storage,
        vec![(space, hold.clone(), Vec::new().into())],
    )
    .await;
    node.materialize(true).await;
    assert_eq!(status_event(&node, document(1)), Ulid::from_parts(1_002, 1));
    assert!(!MemoryStorage::rows(&node.storage).contains_key(&(space, hold)));
}

// The clock of the node that made an old edit was behind that of the create. The edit holds the
// whole graph of now, so it is joined after the create, which would take its content away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn old_edit_waits() {
    let (migrated, _) = revised_node(&revisions(&[true, true])).await;
    migrated.materialize(true).await;
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document(1));
    let graph = MetadataEffect::GraphSnapshot { graph_iri };
    let graph = send_metadata_effect(&migrated.context, graph).await;
    let Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) = graph else {
        panic!("the graph is there: {graph:?}");
    };
    let mut edit = create_event(document(1), Ulid::from_parts(1_000, 1), "readers");
    edit.record.establishing_event_id = Ulid::from_parts(1_001, 1);
    edit.payload = MetadataEventPayload::Checkpoint {
        snapshot: Some(snapshot),
    };
    assert!(edit.restates());
    // An old edit that closed the document keeps it closed when its shard leaves and comes back.
    let mut private = edit.clone();
    private.record.public = false;
    let placement = private.record.placement;
    let (node, realm) = revised_node(&revisions(&[true])).await;
    let private = [Change::Event(private)];
    node.receive(&private).await;
    assert!(node.follow_up(&private).await);
    node.materialize(true).await;
    assert!(!is_open(&node));
    move_aside(&node, document(1)).await;
    let enter = ShardRecordsOperation::new(REALM, placement);
    drive(enter, &node.context).await.unwrap();
    assert!(!is_open(&node), "nobody opened the document again");
    assert!(open_names(&node, realm).await.is_empty());

    let mut changes = revisions(&[true]);
    changes.push(Change::Event(edit));
    for as_set in [true, false] {
        let node = Node::new();
        node.receive(&changes).await;
        assert!(node.follow_up(&changes).await);
        node.materialize(as_set).await;
        let graph = node.graph(document(1)).await.expect("the graph is there");
        assert!(graph.contains("open 2"), "as a set: {as_set}");
    }
    // The edit can also be here, and its turn come, before the create has arrived at all.
    let edit = changes.split_off(1);
    for as_set in [true, false] {
        let node = Node::new();
        node.receive(&edit).await;
        assert!(node.follow_up(&edit).await);
        let _ = drive(Pass::new(as_set), &node.context).await.unwrap();
        node.receive(&changes).await;
        assert!(node.follow_up(&changes).await);
        node.materialize(as_set).await;
        let graph = node.graph(document(1)).await.expect("the graph is there");
        assert!(graph.contains("open 2"), "edit first, as a set: {as_set}");
    }
}

// The queue goes on past a document whose status cannot be read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreadable_status_passed() {
    let (changes, _) = three_documents();
    let node = Node::new();
    node.receive(&changes).await;
    assert!(node.follow_up(&changes).await);
    let key = materialization_status_key(document(1));
    let broken = (MATERIALIZATION_STATUS_KEYSPACE, key, vec![255; 3].into());
    write_entries(&node.storage, vec![broken]).await;
    let _ = drive(Pass::new(true), &node.context).await;
    assert!(node.graph(document(2)).await.is_some());
    // Nothing else waits, so the queue does not look again every second.
    let waiting = drive(JobsExistOperation::new(), &node.context).await;
    assert!(!waiting.unwrap());
}

// A change that a device made and a checkpoint come after the last event too, also with a clock
// behind it, so that the next change can name them as its base.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn device_revision_advances() {
    let MetadataEventPayload::ApplyBatch { batch, authored } = mention(document(1), 9) else {
        panic!("a mention is a merge");
    };
    let batch = Box::new(batch);
    for (mutation, mentions) in [
        (UpdateDocumentMutation::ApplyBatch { batch, authored }, true),
        (UpdateDocumentMutation::Checkpoint, false),
    ] {
        let (node, record) = behind_node().await;
        let changed = node.change(&record, mutation, None).await.unwrap();
        let newest = Some(changed.last_event_id);
        let next = node.change(&record, new_file(), newest).await;
        next.expect("the change is the newest event");
        let graph = node.graph(document(1)).await.unwrap();
        assert!(graph.contains("new.csv"));
        assert_eq!(graph.contains(&thing(9)), mentions);
    }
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
    let key = create_event_key(document(2));
    write_value(&node.storage, EVENT_LOG_KEYSPACE, key, vec![0xff]).await;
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

// The try of a create that failed comes behind more edits than one scan reads, and still builds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retried_create_progresses() {
    let node = Node::new();
    let changes = revisions(&[true; MATERIALIZATION_BATCH_SIZE + 1]);
    node.receive(&changes).await;
    assert!(node.follow_up(&changes).await);
    let mut rows = Vec::new();
    for change in &changes {
        let Change::Event(event) = change else {
            unreachable!()
        };
        let due_at_ms = if event.is_create() { 2 } else { 1 };
        let mut job = MetadataMaterializationRecord::new(event, due_at_ms);
        job.attempts = u32::from(event.is_create());
        rows.push(materialization_job_entry(&job).unwrap());
        rows.push(document_job_entry(&job).unwrap());
    }
    write_entries(&node.storage, rows).await;
    drive(Pass::new(true), &node.context).await.unwrap();
    assert!(node.graph(document(1)).await.is_some());
}

// A create whose lone build stopped is built with others later, and its Git view goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_releases_hold() {
    let node = Node::new();
    let changes = revisions(&[true]);
    node.receive(&changes).await;
    assert!(node.follow_up(&changes).await);
    let Change::Event(create) = &changes[0] else {
        unreachable!()
    };
    let effect = graph_materialization_effect(create);
    let _ = send_metadata_effect(&node.context, effect).await;
    let hold = document_job_key(document(1), create.event_id);
    let space = MATERIALIZATION_CAPTURE_KEYSPACE;
    write_entries(
        &node.storage,
        vec![(space, hold.clone(), Vec::new().into())],
    )
    .await;
    node.materialize(true).await;
    assert!(node.graph(document(1)).await.is_some());
    assert!(!MemoryStorage::rows(&node.storage).contains_key(&(space, hold)));
}

// A save opens the document and an edit follows, while the shard is away. The document is open when
// it comes back, as if the shard had stayed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opening_survives_move() {
    let mut changes = revisions(&[false, true, true]);
    let Change::Event(edit) = &mut changes[2] else {
        unreachable!()
    };
    edit.payload = mention(document(1), 3);
    let placement = edit.record.placement;
    for away in [false, true] {
        let (holder, _) = revised_node(&changes).await;
        if away {
            move_aside(&holder, document(1)).await;
        }
        holder.materialize(true).await;
        if away {
            let enter = ShardRecordsOperation::new(REALM, placement);
            drive(enter, &holder.context).await.unwrap();
        }
        assert!(is_open(&holder), "away: {away}");
    }
}
