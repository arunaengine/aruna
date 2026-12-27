//! Tests that the announcements of the old nodes bring each document to every node, in an order
//! that blocks no reader, and that a node which has a document already changes nothing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::compare::Comparison;
use super::super::events::tests::{OldEdit, add_edit, first_create};
use super::super::kinds::{Kind, kind_of};
use super::super::rows::{NewRows, RowCount, Run};
use super::super::tests::OldFolder;
use super::*;
use crate::bundle::tests::insert;
use crate::copy::tests::{NodeRows, database_rows, node_rows};
use crate::tests::fixtures::{named_kind, open_database};
use aruna_core::document::{AppliedStep, DocumentEvent, DocumentOutboxRecord};
use aruna_core::document_apply::create::CreateBatchPlan;
use aruna_core::document_apply::events::{ApplyEventPlan, ApplyOutcome};
use aruna_core::document_apply::followups::FollowUpNode;
use aruna_core::keyspaces::{
    DOCUMENT_STATE_KEYSPACE, GIT_PACK_KEYSPACE, GIT_RECORD_KEYSPACE, ID_MAPPING_KEYSPACE,
    KEYSPACE_CATALOG, PLACEMENT_POLICY_KEYSPACE, VAULT_REVISION_KEYSPACE,
};
use aruna_core::metadata::MetadataEventPayload;
use aruna_core::placement::cover::ShardSet;
use aruna_core::row_plan::PlanOperation;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::user::vault::head_rows;
use aruna_core::structs::placement::transition::{
    BucketCompletion, BucketDrain, BucketPlan, PlacementTransition, TransitionLimits,
    TransitionPlan, TransitionStatus,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
use aruna_core::user::id::UserId;
use aruna_ops_identity::migrated::part::{OpenCause, OpenChange};
use aruna_ops_identity::shard::verify::ShardVerifiedOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{scan_prefix, test_context, write_entries};
use aruna_storage::storage::memory::MemoryStorage;
use commonstorage::{Database, KeyspaceOptions};
use craqle::{ActorId, GraphId, GraphReplicaSnapshot, VectorClock};
use nodes::check_folder;
use std::collections::BTreeSet;

#[path = "node_tests.rs"]
pub(in crate::migrate) mod nodes;

/// What every node has to hold in the same form after all announcements.
const AGREED_SPACES: [&str; 10] = [
    SHARD_MANIFEST_KEYSPACE,
    EVENT_LOG_KEYSPACE,
    ID_MAPPING_KEYSPACE,
    GIT_RECORD_KEYSPACE,
    GIT_PACK_KEYSPACE,
    VAULT_REVISION_KEYSPACE,
    PLACEMENT_POLICY_KEYSPACE,
    WATCH_SUBSCRIPTIONS_KEYSPACE,
    COMMIT_MESSAGE_KEYSPACE,
    DOCUMENT_LIFECYCLE_KEYSPACE,
];

/// What the step of one node announces and tells.
struct Announced {
    node: NodeId,
    realm: RealmId,
    /// The outbox in the order in which the node publishes it.
    records: Vec<DocumentOutboxRecord>,
    notes: Vec<String>,
    problems: Vec<String>,
}

impl Announced {
    fn of(folder: &OldFolder, open: Option<ShardSet>) -> Self {
        let old = folder.open();
        let open = open.map(|shards| OpenShards {
            realm: String::new(),
            nodes: Vec::new(),
            shards,
        });
        let database = Database::memory();
        let mut run = Run::new(&old, NewRows::stored(database.clone()));
        run.open_shards = open.as_ref();
        let announcer = Announcer::new(&run).unwrap().unwrap();
        let (node, realm) = (announcer.node, announcer.realm);
        announce_documents(&mut run).unwrap();
        run.new.finish().unwrap();
        // The keys of the rows are in the order of the outbox.
        let rows = database_rows(&database);
        assert!(rows.keys().all(|(space, _)| space == SYNC_OUTBOX_KEYSPACE));
        let records = rows.values().map(|value| decode(value).unwrap()).collect();
        Self {
            node,
            realm,
            records,
            notes: run.notes,
            problems: run.problems,
        }
    }

    /// The change ids of everything it announces.
    fn told(&self) -> BTreeSet<(Vec<u8>, Ulid)> {
        let told = self.records.iter().map(told);
        told.collect()
    }
}

/// One document with one of its changes.
fn told(record: &DocumentOutboxRecord) -> (Vec<u8>, Ulid) {
    let change = change_of(record);
    (
        sync_revision_key(&record.target).to_vec(),
        change.current.event_id,
    )
}

fn change_of(record: &DocumentOutboxRecord) -> DocumentChange {
    match &record.event {
        DocumentOutboxEvent::Upsert { change, .. } | DocumentOutboxEvent::Delete { change } => {
            *change
        }
        DocumentOutboxEvent::AdminOperation { .. } | DocumentOutboxEvent::AdminState { .. } => {
            panic!("an admin event was announced")
        }
    }
}

/// The metadata event that `record` announces, unless it announces something else.
fn logged(record: &DocumentOutboxRecord) -> Option<MetadataEventRecord> {
    let DocumentOutboxEvent::Upsert { bytes, .. } = &record.event else {
        return None;
    };
    let is_lifecycle = matches!(
        record.target,
        DocumentTarget::MetadataDocumentLifecycle { .. }
    );
    let lifecycle = is_lifecycle.then(|| decode::<MetadataLifecycleRecord>(bytes).unwrap());
    lifecycle.and_then(|lifecycle| lifecycle.upsert().cloned())
}

/// The rows of a migrated node without its graphs, its announcements and the old history.
fn migrated(folder: &OldFolder) -> NodeRows {
    let old = node_rows(&folder.from);
    let spaces: BTreeSet<_> = old.keys().map(|(space, _)| space.clone()).collect();
    let mut new = old;
    new.retain(|(space, _), _| matches!(kind_of(space), Some(Kind::Keep | Kind::Rights)));
    for space in spaces {
        if let Some(Kind::Step(_)) = kind_of(&space) {
            new.extend(folder.step(&space).rows);
        }
    }
    new
}

/// A node that receives announcements with the code of a real one.
struct Receiver {
    context: DriverContext,
    node: NodeId,
    realm: RealmId,
}

impl Receiver {
    async fn new(rows: &NodeRows, (node, realm): (NodeId, RealmId)) -> Self {
        let context = test_context(MemoryStorage::open());
        let rows = rows.iter().filter_map(|((space, key), value)| {
            let space = KEYSPACE_CATALOG.iter().find(|name| *name == space)?;
            Some((*space, key.clone().into(), value.clone().into()))
        });
        write_entries(&context.storage_handle, rows.collect()).await;
        Self {
            context,
            node,
            realm,
        }
    }

    /// Applies `records` of `publisher` in passes as large as those of a node. Answers how many
    /// events it took, and why it refused or held others.
    async fn receive(
        &self,
        publisher: NodeId,
        records: &[DocumentOutboxRecord],
    ) -> (usize, Vec<String>) {
        let (mut taken, mut odd) = (0, Vec::new());
        let mut topics = BTreeMap::<_, Vec<_>>::new();
        for record in records {
            let topic = record.target.sync_topic_id(self.realm, &record.placement);
            topics.entry(topic).or_default().push(record);
        }
        let node = self.node;
        let followups = FollowUpNode {
            node_id: node,
            realm_id: self.realm,
            from: AppliedStep::Usage,
        };
        for (topic, records) in topics {
            let actor =
                irokle::actor_id_for(topic, irokle::PeerId::from_bytes(*publisher.as_bytes()));
            for (seq, records) in (1..).zip(records.chunks(1_024)) {
                let (mut pending, mut late) = (Vec::new(), Vec::new());
                for (position, record) in (0..).zip(records) {
                    let plan = ApplyEventPlan {
                        topic_id: topic,
                        actor_id: actor,
                        realm_id: self.realm,
                        identity: SyncQuarantineIdentity {
                            topic,
                            actor,
                            actor_seq: seq,
                            position,
                        },
                        event: received(record),
                    };
                    if matches!(record.target, DocumentTarget::PersistentIdMapping { .. }) {
                        late.push(plan);
                        continue;
                    }
                    match drive(PlanOperation::new(plan), &self.context)
                        .await
                        .unwrap()
                    {
                        ApplyOutcome::Applied { .. } => taken += 1,
                        ApplyOutcome::Skipped => {}
                        ApplyOutcome::Pending(event) => pending.push(*event),
                        ApplyOutcome::Rejected(refused) => odd.push(refused.reason),
                        ApplyOutcome::Deferred(waits) => odd.push(format!("{waits:?}")),
                    }
                }
                let batch = CreateBatchPlan::new(pending, Vec::new(), Vec::new()).unwrap();
                let batch = batch.applying(late).queuing(Some(followups));
                let done = drive(PlanOperation::new(batch), &self.context)
                    .await
                    .unwrap();
                taken += done.accepted.len() + done.applied.len();
                odd.extend(done.notes.into_iter().map(|note| note.message));
                odd.extend(done.deferred.iter().map(|waits| format!("{waits:?}")));
                odd.extend(done.failed.map(|error| error.to_string()));
            }
        }
        (taken, odd)
    }

    async fn rows(&self) -> NodeRows {
        let mut rows = NodeRows::new();
        for space in KEYSPACE_CATALOG {
            for (key, value) in scan_prefix(&self.context.storage_handle, space, b"").await {
                rows.insert((space.to_string(), key.to_vec()), value.to_vec());
            }
        }
        rows
    }
}

/// The event that a receiver reads from the history of the publisher.
fn received(record: &DocumentOutboxRecord) -> DocumentEvent {
    let (event_id, target) = (record.outbox_id, record.target.clone());
    match record.event.clone() {
        DocumentOutboxEvent::Upsert { bytes, change } => DocumentEvent::Upsert {
            event_id,
            target,
            bytes,
            change,
        },
        DocumentOutboxEvent::Delete { change } => DocumentEvent::Delete {
            event_id,
            target,
            change,
        },
        DocumentOutboxEvent::AdminOperation { .. } | DocumentOutboxEvent::AdminState { .. } => {
            panic!("an admin event was announced")
        }
    }
}

fn rows_of<'a>(rows: &'a NodeRows, name: &'a str) -> impl Iterator<Item = (&'a [u8], &'a [u8])> {
    let rows = rows.iter().filter(move |((space, _), _)| space == name);
    rows.map(|((_, key), value)| (&key[..], &value[..]))
}

fn old_nodes() -> [OldFolder; 3] {
    [1, 2, 3].map(|number| OldFolder::new(named_kind(), number))
}

/// The nodes of the second realm after their open placement changes ended with every node as a
/// holder of all shards.
fn settled_nodes() -> [OldFolder; 3] {
    let folders = [4, 5, 6].map(|number| OldFolder::new(named_kind(), number));
    let rows = node_rows(&folders[0].from);
    let (key, value) = rows_of(&rows, REALM_CONFIG_KEYSPACE).next().unwrap();
    let mut config: RealmConfigDocument = decode(value).unwrap();
    config.placement_transitions.clear();
    config.placement_activations.clear();
    for strategy in &mut config.strategies {
        strategy.replica_count = None;
    }
    config.snapshot_candidate_map();
    let value = postcard::to_allocvec(&config).unwrap();
    for folder in &folders {
        insert(
            &open_database(&folder.from),
            REALM_CONFIG_KEYSPACE,
            key,
            &value,
        );
    }
    folders
}

// In the history of each node a create comes before the changes of its document, and every node has
// all creates in its own history, also those that others made.
#[test]
fn creates_lead_changes() {
    for folder in old_nodes() {
        for open in [None, Some(ShardSet::default())] {
            let is_open = open.is_none();
            let announced = Announced::of(&folder, open);
            assert_eq!(announced.problems, Vec::<String>::new());
            let events: Vec<_> = announced.records.iter().filter_map(logged).collect();
            let mut created = BTreeSet::new();
            for event in &events {
                let document_id = event.record.document_id;
                match event.is_create() {
                    true => assert!(created.insert(document_id), "{document_id} came twice"),
                    false => assert!(created.contains(&document_id), "{document_id} came late"),
                }
            }
            assert!(
                events.len() > created.len() || !is_open,
                "no change was announced"
            );
            let rows = node_rows(&folder.from);
            let deleted: BTreeSet<_> = rows_of(&rows, DOCUMENT_LIFECYCLE_KEYSPACE)
                .filter(|(_, value)| value[0] == 1)
                .map(|(key, _)| key.to_vec())
                .collect();
            let live: BTreeSet<_> = rows_of(&rows, EVENT_LOG_KEYSPACE)
                .map(|(key, _)| key[..16].to_vec())
                .filter(|document| !deleted.contains(document))
                .collect();
            let created: BTreeSet<_> = created.iter().map(|id| id.to_bytes().to_vec()).collect();
            assert_eq!(created, live);
        }
    }
}

// Without a list each holder announces all it has. With one, only the author does so, except in the
// shards of the list, and together the nodes leave nothing out.
#[test]
fn open_shards_repeat() {
    let folders = old_nodes();
    let all = folders.each_ref().map(|folder| Announced::of(folder, None));
    let none = Some(ShardSet::default());
    let shared = folders
        .each_ref()
        .map(|folder| Announced::of(folder, none.clone()));
    let union = |nodes: &[Announced; 3]| -> BTreeSet<_> {
        nodes.iter().flat_map(Announced::told).collect()
    };
    assert_eq!(union(&all), union(&shared));
    let author_only = |record: &DocumentOutboxRecord| {
        matches!(
            record.target,
            DocumentTarget::PersistentIdMapping { .. } | DocumentTarget::PlacementPolicy { .. }
        )
    };
    let is_create =
        |record: &DocumentOutboxRecord| logged(record).is_some_and(|event| event.is_create());
    for (all, shared) in all.iter().zip(&shared) {
        for record in &shared.records {
            let is_own = change_of(record).current.actor == shared.node;
            assert!(is_own || is_create(record), "{:?}", record.target);
        }
        let foreign = |record: &&DocumentOutboxRecord| {
            change_of(record).current.actor != all.node && !is_create(record)
        };
        let foreign: Vec<_> = all.records.iter().filter(foreign).collect();
        assert!(!foreign.is_empty());
        assert!(!foreign.iter().any(|record| author_only(record)));
    }
    // One open shard is announced as without a list, and the others as with an empty one.
    let shard = all[0]
        .records
        .iter()
        .find(|record| change_of(record).current.actor != all[0].node && !is_create(record));
    let shard = shard.unwrap().placement;
    let one = Announced::of(&folders[0], Some([shard].into_iter().collect()));
    let expected = |record: &&DocumentOutboxRecord| {
        record.placement == shard || shared[0].told().contains(&told(record))
    };
    let expected: Vec<_> = all[0].records.iter().filter(expected).collect();
    assert_eq!(one.records.iter().collect::<Vec<_>>(), expected);
}

// By the settings of the third node only the second one is still a holder, which the others do not
// know. The first node can no longer deliver what it wrote, so the second one announces all of it.
#[test]
fn disputed_holders_announce() {
    let folders = old_nodes();
    let holder = folders[1].open().node;
    let rows = node_rows(&folders[2].from);
    let (key, value) = rows_of(&rows, REALM_CONFIG_KEYSPACE).next().unwrap();
    let mut config: RealmConfigDocument = decode(value).unwrap();
    for map in &mut config.candidate_maps {
        map.nodes.retain(|node| node.node_id == holder);
    }
    let value = postcard::to_allocvec(&config).unwrap();
    let database = open_database(&folders[2].from);
    insert(&database, REALM_CONFIG_KEYSPACE, key, &value);
    drop(database);
    let files = folders.each_ref().map(|folder| check_folder(&folder.from));
    let open = Comparison::read(&files).unwrap().open_shards().unwrap();
    let told = |open| Announced::of(&folders[1], open).told();
    assert_eq!(told(Some(open.shards)), told(None));
}

// A node that has everything already takes nothing: no row, no projection and no other follow-up.
#[tokio::test]
async fn known_documents_skip() {
    let folder = OldFolder::new(named_kind(), 1);
    let announced = Announced::of(&folder, None);
    // Another holder that has the same documents and announces them too.
    let publisher = Announced::of(&OldFolder::new(named_kind(), 2), None).node;
    let records = announced.records.into_iter().filter(|record| {
        let target = &record.target;
        let own_only = matches!(
            target,
            DocumentTarget::NodeUsage { .. }
                | DocumentTarget::NodeInfo { .. }
                | DocumentTarget::WatchInterest { .. }
                | DocumentTarget::WatchSubscription { .. }
                | DocumentTarget::PlacementPolicy { .. }
                | DocumentTarget::PersistentIdMapping { .. }
        );
        !own_only
    });
    let records: Vec<_> = records.collect();
    assert!(records.len() > 200, "{}", records.len());
    let ids = (announced.node, announced.realm);
    let receiver = Receiver::new(&migrated(&folder), ids).await;
    let before = receiver.rows().await;
    assert_eq!(receiver.receive(publisher, &records).await, (0, Vec::new()));
    let after = receiver.rows().await;
    assert_eq!(after.len(), before.len());
    assert!(after == before, "a known document changed a row");
}

/// The rows of the three nodes and of one that joins, after each took the announcements of all
/// others. The rights and the config of the joining one come with the state events of the cut.
async fn converge(folders: &[OldFolder; 3]) -> Vec<NodeRows> {
    let announced = folders.each_ref().map(|folder| Announced::of(folder, None));
    let realm = announced[0].realm;
    let mut starts: Vec<_> = folders.iter().map(migrated).collect();
    let mut joining = starts[0].clone();
    joining.retain(|(space, _), _| is_enrolled(space));
    starts.push(joining);
    let joining = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let nodes = announced.iter().map(|node| node.node).chain([joining]);
    let mut ends = Vec::new();
    for (rows, node) in starts.iter().zip(nodes) {
        let receiver = Receiver::new(rows, (node, realm)).await;
        for other in announced.iter().filter(|other| other.node != node) {
            let (taken, odd) = receiver.receive(other.node, &other.records).await;
            assert_eq!(odd, Vec::<String>::new());
            assert!(taken > 0, "the announcements brought nothing new");
        }
        ends.push(receiver.rows().await);
    }
    ends
}

/// Whether a node gets the rows of `space` when it joins a realm.
fn is_enrolled(space: &str) -> bool {
    let settings = [REALM_CONFIG_KEYSPACE, DOCUMENT_STATE_KEYSPACE];
    settings.contains(&space) || matches!(kind_of(space), Some(Kind::Rights))
}

fn entered(rows: &NodeRows, space: &str) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let rows = rows_of(rows, space);
    rows.map(|(key, value)| (key.to_vec(), value.to_vec()))
        .collect()
}

/// The documents of a node by kind. The events of a deleted document are left out: nobody can read
/// them any more, and a node that joins later gets only the deletion.
fn documents(rows: &NodeRows) -> BTreeMap<&'static str, BTreeMap<Vec<u8>, Vec<u8>>> {
    let spaces = AGREED_SPACES.iter();
    let mut found: BTreeMap<_, _> = spaces.map(|space| (*space, entered(rows, space))).collect();
    let deleted = entered(rows, DOCUMENT_LIFECYCLE_KEYSPACE);
    let logged = found.get_mut(EVENT_LOG_KEYSPACE).unwrap();
    logged.retain(|key, _| !deleted.contains_key(&key[..16]));
    found
}

// The three nodes lack documents of each other. After all announcements each of them, and a node
// that had nothing before, hold the same documents with the same revisions.
#[tokio::test]
async fn all_nodes_agree() {
    for folders in [old_nodes(), settled_nodes()] {
        let before: Vec<_> = folders.iter().map(migrated).collect();
        let ends = converge(&folders).await;
        let joined = documents(ends.last().unwrap());
        for (rows, end) in before.iter().zip(&ends) {
            // The node enters its own waiting creates at its next start, which no test runs here.
            let waiting: BTreeSet<_> = rows_of(rows, PENDING_PROJECTION_KEYSPACE)
                .map(|(key, _)| key[..16].to_vec())
                .collect();
            let mut expected = joined.clone();
            let listed = expected.get_mut(SHARD_MANIFEST_KEYSPACE).unwrap();
            listed.retain(
                |_, value| match decode::<ShardManifestEntry>(value).unwrap().target {
                    DocumentTarget::MetadataDocumentLifecycle { document_id } => {
                        !waiting.contains(&document_id.to_bytes()[..])
                    }
                    _ => true,
                },
            );
            assert!(
                documents(end) == expected,
                "a node differs from the joined one"
            );
            assert!(
                documents(rows) != expected,
                "the node lacked nothing before"
            );
        }
    }
}

// A later save of a vault replaces the row of an earlier one, whose entry in the shard manifest no
// later node could ever get. Without the entry a node that joins proves the shard.
#[tokio::test]
async fn replaced_saves_go() {
    let folders = old_nodes();
    let rows = node_rows(&folders[0].from);
    let (_, value) = rows_of(&rows, VAULT_REVISION_KEYSPACE).next().unwrap();
    let first: VaultRevision = decode(value).unwrap();
    let states = folders.iter().map(|folder| {
        let rows = node_rows(&folder.from);
        let (_, state) = (rows_of(&rows, NODE_STATE_KEYSPACE))
            .find(|(key, _)| *key == NODE_STATE_KEY)
            .unwrap();
        decode::<PersistedNodeState>(state).unwrap()
    });
    let keys = states.map(|state| iroh::SecretKey::from_bytes(&state.net_secret_key));
    let author = { keys }.find(|key| key.public() == first.node_id).unwrap();
    let mut second = first.clone();
    second.revision_id = first.revision_id.increment().unwrap();
    second.predecessors = vec![first.revision_id];
    second.signature = None;
    second.signature = Some(author.sign(&second.signing_bytes().unwrap()));
    let bytes = second.to_bytes().unwrap();
    let (writes, deletes) = head_rows(&second, &bytes).unwrap();
    for folder in &folders {
        let database = open_database(&folder.from);
        for (space, key, value) in &writes {
            insert(&database, space, key, value);
        }
        for (space, key) in &deletes {
            let rows = database.keyspace(space, KeyspaceOptions::default());
            rows.unwrap().remove(key.clone()).unwrap();
        }
    }
    let replaced = shard_manifest_key(&first.placement, &first.target()).to_vec();
    let saved = shard_manifest_key(&first.placement, &second.target()).to_vec();
    for (number, rows) in (1..).zip(converge(&folders).await) {
        let listed = entered(&rows, SHARD_MANIFEST_KEYSPACE);
        assert!(listed.contains_key(&saved), "node {number}");
        assert!(!listed.contains_key(&replaced), "node {number}");
    }
    let old = entered(&node_rows(&folders[0].from), SHARD_MANIFEST_KEYSPACE);
    assert!(old.contains_key(&replaced));
}

/// The events that node 1 announces of a document with a change, the create first.
fn changed_document() -> (OldFolder, Vec<MetadataEventRecord>) {
    let folder = OldFolder::new(named_kind(), 1);
    let events: Vec<_> = (Announced::of(&folder, None).records.iter())
        .filter_map(logged)
        .collect();
    let changed = events.iter().find(|event| !event.is_create()).unwrap();
    let document_id = changed.record.document_id;
    let of_document = |event: &MetadataEventRecord| event.record.document_id == document_id;
    let events = events.into_iter().filter(of_document).collect();
    (folder, events)
}

// The clock of a node was behind when it changed a document of another node, so its change stands
// before the create in the log. The create is announced first all the same.
#[test]
fn late_clock_ordered() {
    let (folder, events) = changed_document();
    let (create, change) = (&events[0], &events[1]);
    let document_id = create.record.document_id;
    let key = document_event_key(document_id, change.event_id);
    let rows = node_rows(&folder.from);
    let old = &rows[&(EVENT_LOG_KEYSPACE.to_string(), key.to_vec())];
    // The old form differs only in the number of the payload.
    let new = postcard::to_allocvec(change).unwrap();
    let number = (0..new.len()).find(|at| new[*at] != old[*at]).unwrap();
    let mut early = change.clone();
    let before_ms = create.event_id.timestamp_ms() - 1_000;
    early.event_id = Ulid::from_parts(before_ms, change.event_id.random());
    early.record.last_event_id = early.event_id;
    let mut value = postcard::to_allocvec(&early).unwrap();
    value[number] = old[number];
    let database = open_database(&folder.from);
    let log = database.keyspace(EVENT_LOG_KEYSPACE, KeyspaceOptions::default());
    log.unwrap().remove(key).unwrap();
    let key = document_event_key(document_id, early.event_id);
    insert(&database, EVENT_LOG_KEYSPACE, &key, &value);
    drop(database);
    let announced = Announced::of(&folder, None);
    assert_eq!(announced.problems, Vec::<String>::new());
    let told = announced.records.iter().filter_map(logged);
    let told: Vec<_> = told
        .filter(|event| event.record.document_id == document_id)
        .map(|event| event.event_id)
        .collect();
    assert_eq!(told.len(), events.len());
    assert_eq!(told[..2], [create.event_id, early.event_id]);
}

// The holders may have different graphs, so only the first one tells the graph that an edit from
// before release 3.0.0-alpha.134 stands for, and not its author. It comes right behind the create.
#[test]
fn one_holder_restates() {
    let folders = old_nodes();
    let (_, create) = first_create(&folders[0]);
    let edits = folders.each_ref().map(|folder| {
        let jsonld = "{}".to_string();
        let ahead_ms = 1_000_000_000;
        add_edit(
            folder,
            &create,
            ahead_ms,
            OldEdit::UpsertDataEntity { jsonld },
        )
    });
    let tellers = |open: Option<ShardSet>| {
        let mut nodes = Vec::new();
        for folder in &folders {
            let announced = Announced::of(folder, open.clone());
            let told = announced.records.iter().filter_map(logged);
            let told: Vec<_> = told
                .filter(|event| event.record.document_id == create.record.document_id)
                .collect();
            if let Some(at) = told.iter().position(MetadataEventRecord::restates) {
                assert!(at == 1 && told[0].is_create());
                nodes.push((folder, told));
            }
        }
        nodes
    };
    let mut agreed = tellers(Some(ShardSet::default()));
    assert_eq!(agreed.len(), 1);
    let (teller, told) = agreed.remove(0);
    sole_holder_refused(teller, told);
    // Nothing is told where nobody compared the holders, or while the graph lacks a change.
    let refused = |folder: &OldFolder, open: Option<ShardSet>, reason: &str| {
        let problems = Announced::of(folder, open).problems;
        let document = create.record.document_id.to_string();
        let named = |problem: &String| problem.contains(&document) && problem.contains(reason);
        assert!(problems.iter().any(named), "{problems:?}");
    };
    assert!(tellers(None).is_empty());
    for (folder, edit) in folders.iter().zip(&edits) {
        refused(folder, None, "were not compared");
        let database = open_database(&folder.from);
        insert(&database, DOCUMENT_JOB_KEYSPACE, edit, b"");
        drop(database);
        refused(folder, Some(ShardSet::default()), "lacks a later one");
    }
}

/// A node that counts itself as the only holder tells the `events` with an old edit only if the
/// nodes were compared and agree, and if the edit fits into one frame.
fn sole_holder_refused(folder: &OldFolder, mut events: Vec<MetadataEventRecord>) {
    let old = folder.open();
    let placement = events[1].record.placement;
    let problems = |open: Option<ShardSet>, events: &[MetadataEventRecord]| {
        let open = open.map(|shards| OpenShards {
            realm: String::new(),
            nodes: Vec::new(),
            shards,
        });
        let mut run = Run::new(&old, NewRows::counted());
        run.open_shards = open.as_ref();
        let mut announcer = Announcer::new(&run).unwrap().unwrap();
        let shard = (placement.strategy_id, placement.shard);
        announcer.holders.insert(shard, vec![announcer.node]);
        let events = events.to_vec();
        announcer.announce_document(&mut run.new, events).unwrap();
        announcer.refused.join(" ")
    };
    let agreed = || Some(ShardSet::default());
    let disputed = Some([placement].into_iter().collect());
    assert_eq!(problems(agreed(), &events), "");
    assert!(problems(None, &events).contains("were not compared"));
    assert!(problems(disputed, &events).contains("disagree"));
    let size = |event: &MetadataEventRecord| postcard::experimental::serialized_size(event);
    let padding = RAW_BYTES_LIMIT as usize - size(&events[1]).unwrap() - 16;
    let MetadataEventPayload::Checkpoint { snapshot } = &mut events[1].payload else {
        panic!("an old edit becomes a checkpoint");
    };
    let quads = &mut snapshot.as_mut().unwrap().quads;
    quads[0].object.0.insert_str(1, &"x".repeat(padding));
    assert!(size(&events[1]).unwrap() <= RAW_BYTES_LIMIT as usize);
    assert!(problems(agreed(), &events).contains("too large"));
}

// A document from before the shard manifest is entered there, with its newest change.
#[test]
fn unlisted_document_entered() {
    let (folder, events) = changed_document();
    let record = &events[0].record;
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: record.document_id,
    };
    let key = shard_manifest_key(&record.placement, &target);
    let listed = (SHARD_MANIFEST_KEYSPACE.to_string(), key.to_vec());
    let before = node_rows(&folder.from)[&listed].clone();
    let database = open_database(&folder.from);
    let manifest = database.keyspace(SHARD_MANIFEST_KEYSPACE, KeyspaceOptions::default());
    manifest.unwrap().remove(key).unwrap();
    drop(database);
    let (old, new) = (folder.open(), Database::memory());
    let mut run = Run::new(&old, NewRows::stored(new.clone()));
    announce_documents(&mut run).unwrap();
    run.new.finish().unwrap();
    assert_eq!(run.problems, Vec::<String>::new());
    assert!(
        run.notes
            .iter()
            .any(|note| note.starts_with("1 documents were missing"))
    );
    assert_eq!(database_rows(&new).get(&listed), Some(&before));
}

// Rows that contradict each other stop the command, which names the document.
#[test]
fn odd_documents_named() {
    let (folder, events) = changed_document();
    let rows = node_rows(&folder.from);
    let database = open_database(&folder.from);
    let create = document_event_key(events[0].record.document_id, events[0].event_id);
    let log = database.keyspace(EVENT_LOG_KEYSPACE, KeyspaceOptions::default());
    log.unwrap().remove(create).unwrap();
    let mut lifecycles = rows_of(&rows, DOCUMENT_LIFECYCLE_KEYSPACE);
    let (deleted, _) = lifecycles.find(|(_, value)| value[0] == 1).unwrap();
    insert(&database, DOCUMENT_INDEX_KEYSPACE, deleted, b"");
    drop(database);
    let problems = Announced::of(&folder, None).problems;
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].starts_with("2 documents cannot be announced"));
    let without = format!("{} (it has no create)", events[0].record.document_id);
    assert!(problems[0].contains(&without), "{problems:?}");
    let deleted = Ulid::from_bytes(deleted.try_into().unwrap());
    assert!(problems[0].contains(&format!("{deleted} (it is deleted")));
}

// An edit from before release 3.0.0-alpha.134 stands for the state of its graph. Without that graph
// it would get lost, unless the document is deleted or belongs to other nodes.
#[test]
fn lost_edit_named() {
    let (folder, events) = changed_document();
    let document_id = events[0].record.document_id;
    let rows = node_rows(&folder.from);
    let mut deletions = rows_of(&rows, DOCUMENT_LIFECYCLE_KEYSPACE);
    let (deleted, _) = deletions.find(|(_, value)| value[0] == 1).unwrap();
    let deleted = Ulid::from_bytes(deleted.try_into().unwrap());
    let add = |document_id: Ulid, later: u64, payload: &[u8]| {
        let mut log = rows_of(&rows, EVENT_LOG_KEYSPACE);
        let (_, value) = log
            .find(|(key, _)| key[..16] == document_id.to_bytes())
            .unwrap();
        type Head = (Ulid, MetadataRegistryRecord, UserId, NodeId);
        let (mut head, _) = postcard::take_from_bytes::<Head>(value).unwrap();
        head.0 = Ulid::from_parts(head.0.timestamp_ms() + later, 1);
        let key = document_event_key(document_id, head.0);
        let value = [&postcard::to_allocvec(&head).unwrap()[..], payload].concat();
        insert(
            &open_database(&folder.from),
            EVENT_LOG_KEYSPACE,
            &key,
            &value,
        );
    };
    let edit = postcard::to_allocvec(&(2_u8, "{}", 7_u64)).unwrap();
    add(deleted, 1, &edit);
    let checkpoint = |state: Option<&GraphReplicaSnapshot>| {
        add(
            document_id,
            1,
            &postcard::to_allocvec(&(6_u8, state, 7_u64)).unwrap(),
        );
    };
    let problems = || Announced::of(&folder, Some(ShardSet::default())).problems;
    let store = open_database(folder.from.join("craqle/store"));
    let graphs = store
        .keyspace("graphs", KeyspaceOptions::default())
        .unwrap();
    let iri = &events[0].record.graph_iri;
    let id = blake3::hash(format!("craqle-term/v1\0<{iri}>").as_bytes());
    for prefix in [b"M", b"K"] {
        graphs
            .remove([&prefix[..], &id.as_bytes()[..16]].concat())
            .unwrap();
    }
    drop((graphs, store));
    // The old release wrote this checkpoint itself, before the document had a graph.
    checkpoint(None);
    assert_eq!(problems(), Vec::<String>::new());
    add(document_id, 2, &edit);
    let mut state = GraphReplicaSnapshot {
        graph: GraphId::new(iri),
        clock: VectorClock::new(),
        quads: Vec::new(),
    };
    state.clock.0.insert(ActorId([5; 32]), 3);
    for state in [None, Some(&state)] {
        checkpoint(state);
        let found = problems();
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].starts_with("1 documents cannot be announced"));
        assert!(found[0].contains(&format!("{document_id} (it has no graph")));
    }

    let rows = node_rows(&folder.from);
    let (key, value) = rows_of(&rows, REALM_CONFIG_KEYSPACE).next().unwrap();
    let mut config: RealmConfigDocument = decode(value).unwrap();
    let node = folder.open().node;
    for map in &mut config.candidate_maps {
        map.nodes.retain(|other| other.node_id != node);
    }
    let value = postcard::to_allocvec(&config).unwrap();
    insert(
        &open_database(&folder.from),
        REALM_CONFIG_KEYSPACE,
        key,
        &value,
    );
    assert_eq!(problems(), Vec::<String>::new());
}

// A persistent id whose author is gone can be announced by nobody, so the command names it.
#[test]
fn lost_author_named() {
    let folder = OldFolder::new(named_kind(), 1);
    let gone = iroh::SecretKey::from_bytes(&[77; 32]).public();
    let rows = node_rows(&folder.from);
    let (key, value) = rows_of(&rows, ID_MAPPING_KEYSPACE).next().unwrap();
    let mut mapping: PersistentIdMapping = decode(value).unwrap();
    mapping.revision.actor = gone;
    let database = open_database(&folder.from);
    insert(
        &database,
        ID_MAPPING_KEYSPACE,
        key,
        &mapping.to_bytes().unwrap(),
    );
    let target = DocumentTarget::PersistentIdMapping {
        document_id: mapping.target,
    };
    let is_listed =
        |(_, value): &(&[u8], &[u8])| decode::<ShardManifestEntry>(value).unwrap().target == target;
    let (key, value) = rows_of(&rows, SHARD_MANIFEST_KEYSPACE)
        .find(is_listed)
        .unwrap();
    let mut entry: ShardManifestEntry = decode(value).unwrap();
    entry.revision.actor = gone;
    let entry = postcard::to_allocvec(&entry).unwrap();
    insert(&database, SHARD_MANIFEST_KEYSPACE, key, &entry);
    drop(database);
    let Announced {
        notes, problems, ..
    } = Announced::of(&folder, None);
    assert_eq!(problems, Vec::<String>::new());
    let named = |note: &String| {
        note.contains(&gone.to_string()) && note.contains(&mapping.target.to_string())
    };
    assert_eq!(
        notes.iter().filter(|note| named(note)).count(),
        1,
        "{notes:?}"
    );
    // A dry run, which writes nothing, tells the same.
    let old = folder.open();
    let mut run = Run::new(&old, NewRows::counted());
    announce_documents(&mut run).unwrap();
    assert_eq!(run.notes, notes);
}

/// What stops `folder` whose only placement change takes shard 3 from `former`. It is open, unless
/// `edit` ends it.
fn move_problems(
    folder: &OldFolder,
    former: NodeId,
    edit: impl Fn(&mut PlacementTransition),
) -> Vec<String> {
    let rows = node_rows(&folder.from);
    let (key, value) = rows_of(&rows, REALM_CONFIG_KEYSPACE).next().unwrap();
    let mut config: RealmConfigDocument = decode(value).unwrap();
    let mut change = PlacementTransition::new(TransitionPlan {
        transition_id: Ulid::from_parts(1, 1),
        strategy_id: config.strategies[0].strategy_id,
        buckets: vec![BucketPlan {
            bucket: 3,
            old_holders: vec![former],
            target_holders: Vec::new(),
            predecessor_epoch: 1,
        }],
        target_map_epoch: 1,
        limits: TransitionLimits::default(),
        created_by: former,
        created_at_ms: 1,
    });
    edit(&mut change);
    config.placement_transitions = vec![change];
    let value = postcard::to_allocvec(&config).unwrap();
    insert(
        &open_database(&folder.from),
        REALM_CONFIG_KEYSPACE,
        key,
        &value,
    );
    Announced::of(folder, None).problems
}

// The barriers of an open placement change count events of the old history, so it has to be
// finished before. A finished one is no obstacle.
#[test]
fn open_placement_stops() {
    let folder = OldFolder::new(named_kind(), 1);
    let node = folder.open().node;
    let found = move_problems(&folder, node, |_| ());
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("counts no active transition"));
    let abort = |change: &mut PlacementTransition| change.status = TransitionStatus::Aborted;
    assert_eq!(move_problems(&folder, node, abort), Vec::<String>::new());
}

// A node that lost a shard in a finished change may hold changes that it never sent. It stops the
// command until it reported that it sent all. No other node waits for it, since it can be gone.
#[test]
fn former_holder_stops() {
    let folder = OldFolder::new(named_kind(), 1);
    let node = folder.open().node;
    let other = iroh::SecretKey::from_bytes(&[77; 32]).public();
    let finish = |change: &mut PlacementTransition| {
        change.completed.push(BucketCompletion {
            bucket: 3,
            completed_at_ms: 1,
        });
    };
    let report = |change: &mut PlacementTransition| {
        finish(change);
        change.drained.push(BucketDrain {
            bucket: 3,
            reported_by: node,
        });
    };
    let found = move_problems(&folder, node, finish);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].starts_with("1 shards moved away from this node"));
    assert_eq!(move_problems(&folder, node, report), Vec::<String>::new());
    assert_eq!(move_problems(&folder, other, finish), Vec::<String>::new());
}

// A node answers for a shard with a stored proof without a comparison. None of the old history may
// count for the new one, in which a document may still be missing.
#[tokio::test]
async fn no_proof_stays() {
    let folder = OldFolder::new(named_kind(), 1);
    let old = node_rows(&folder.from);
    let Announced { node, realm, .. } = Announced::of(&folder, None);
    let config: RealmConfigDocument =
        decode(rows_of(&old, REALM_CONFIG_KEYSPACE).next().unwrap().1).unwrap();
    let mut proven = Vec::new();
    for rows in [&old, &migrated(&folder)] {
        let receiver = Receiver::new(rows, (node, realm)).await;
        let mut count = 0;
        for strategy in &config.strategies {
            for shard in 0..strategy.shard_count {
                let placement = PlacementRef {
                    strategy_id: strategy.strategy_id,
                    shard,
                };
                let ask = ShardVerifiedOperation::new(realm, &placement);
                count += u32::from(drive(ask, &receiver.context).await.unwrap());
            }
        }
        proven.push(count);
    }
    assert!(proven[0] > 0, "the old node proved its shards");
    assert_eq!(proven[1], 0);
}

// The old outbox goes, since its documents are announced and its changes of rights are listed. A
// change that neither of both gets stops the command.
#[test]
fn open_rows_checked() {
    let renewed = |folder: &OldFolder| {
        let old = folder.open();
        let mut run = Run::new(&old, NewRows::counted());
        renew_outbox(&mut run, SYNC_OUTBOX_KEYSPACE).unwrap();
        let unreadable = run.counts.iter().filter_map(RowCount::problem);
        assert_eq!(unreadable.count(), 0);
        assert!(run.new.finish().unwrap().is_empty());
        (run.problems, run.open_changes)
    };
    for folder in old_nodes() {
        assert_eq!(renewed(&folder), (Vec::new(), Vec::new()));
    }
    let folder = OldFolder::new(named_kind(), 1);
    let rows = node_rows(&folder.from);
    let open = rows_of(&rows, SYNC_OUTBOX_KEYSPACE);
    let mut open = open.map(|(_, value)| decode::<DocumentOutboxRecord>(value).unwrap());
    let open = open.find_map(|record| match record.target {
        DocumentTarget::MetadataDocumentLifecycle { document_id } => Some((record, document_id)),
        _ => None,
    });
    let (open, document_id) = open.unwrap();
    let logged = document_event_key(document_id, change_of(&open).current.event_id);
    let database = open_database(&folder.from);
    let log = database.keyspace(EVENT_LOG_KEYSPACE, KeyspaceOptions::default());
    log.unwrap().remove(logged).unwrap();
    drop(database);
    let (problems, _) = renewed(&folder);
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].starts_with("1 changes of documents that this node lacks"));

    // This node was stopped before it sent its changes of rights.
    let folder = OldFolder::new(named_kind(), 5);
    let (problems, unsent) = renewed(&folder);
    assert_eq!(problems, Vec::<String>::new());
    assert_eq!(unsent.len(), 256);
    assert!(
        unsent
            .iter()
            .all(|change| change.cause == OpenCause::Unsent)
    );
    // Without the state of a document, nobody is known to hold its changes.
    let node = folder.open().node;
    let own = unsent.iter().find(|change| change.node_id == node).unwrap();
    let database = open_database(&folder.from);
    let states = database.keyspace(DOCUMENT_STATE_KEYSPACE, KeyspaceOptions::default());
    let state = reducer_state_key(&own.target);
    states.unwrap().remove(state).unwrap();
    drop(database);
    let (problems, listed) = renewed(&folder);
    let is_lost = |change: &&OpenChange| change.target == own.target && change.node_id == node;
    let lost = unsent.iter().filter(is_lost).count();
    assert_eq!((problems.len(), listed.len()), (lost, unsent.len() - lost));
    let named = format!("number {} of node {node}, did not reach", own.sequence);
    assert!(problems.iter().any(|text| text.contains(&named)));
    let way_out = "Start all nodes of the old release";
    assert!(problems.iter().all(|text| text.contains(way_out)));
}
