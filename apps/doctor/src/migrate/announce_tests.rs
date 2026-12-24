//! Tests that the announcements of the old nodes bring each document to every node, in an order that
//! blocks no reader, and that a node which has a document already changes nothing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::kinds::{Kind, kind_of};
use super::super::rows::{NewRows, OldNode, RowCount, Run};
use super::super::tests::OldFolder;
use super::*;
use crate::bundle::tests::insert;
use crate::copy::tests::{NodeRows, database_rows, node_rows};
use crate::repair::node_layout::open_stopped;
use crate::tests::fixtures::{named_kind, open_database};
use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::document::{AppliedStep, DocumentEvent};
use aruna_core::document_apply::create::CreateBatchPlan;
use aruna_core::document_apply::events::{ApplyEventPlan, ApplyOutcome};
use aruna_core::document_apply::followups::FollowUpNode;
use aruna_core::keyspaces::{
    GIT_PACK_KEYSPACE, GIT_RECORD_KEYSPACE, ID_MAPPING_KEYSPACE, KEYSPACE_CATALOG,
    PLACEMENT_POLICY_KEYSPACE, VAULT_REVISION_KEYSPACE,
};
use aruna_core::placement::cover::ShardSet;
use aruna_core::row_plan::PlanOperation;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::user::vault::head_rows;
use aruna_core::structs::placement::transition::{
    BucketPlan, PlacementTransition, TransitionLimits, TransitionPlan, TransitionStatus,
};
use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
use aruna_core::user::id::UserId;
use aruna_ops_identity::shard::verify::ShardVerifiedOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{scan_prefix, test_context, write_entries};
use aruna_storage::storage::memory::MemoryStorage;
use commonstorage::{Database, KeyspaceOptions, OpenOptions};
use std::collections::BTreeSet;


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

fn open_node(folder: &OldFolder) -> OldNode {
    let main = open_stopped(&folder.from, OpenOptions::new()).unwrap();
    let sync = folder.from.join("document-sync");
    OldNode::open(main, &sync, &folder.from.join("craqle/store")).unwrap()
}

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
        let old = open_node(folder);
        let open = open.map(|shards| OpenShards {
            realm: String::new(),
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
        DocumentOutboxEvent::AdminOperation { .. } => panic!("an admin event was announced"),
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
                odd.extend(done.held.iter().map(|topic| format!("{topic} is held")));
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
        DocumentOutboxEvent::AdminOperation { .. } => panic!("an admin event was announced"),
    }
}

fn rows_of<'a>(rows: &'a NodeRows, name: &'a str) -> impl Iterator<Item = (&'a [u8], &'a [u8])> {
    let rows = rows.iter().filter(move |((space, _), _)| space == name);
    rows.map(|((_, key), value)| (&key[..], &value[..]))
}

fn old_nodes() -> [OldFolder; 3] {
    [1, 2, 3].map(|number| OldFolder::new(named_kind(), number))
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
    joining.retain(|(space, _), _| {
        matches!(kind_of(space), Some(Kind::Rights)) || space == REALM_CONFIG_KEYSPACE
    });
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
    let folders = old_nodes();
    let before: Vec<_> = folders.iter().map(migrated).collect();
    let ends = converge(&folders).await;
    let joined = documents(ends.last().unwrap());
    for (rows, end) in before.iter().zip(&ends) {
        // The node enters its own waiting creates at its next start, which this test does not run.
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
