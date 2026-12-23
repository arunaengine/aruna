//! Follows random histories of documents on two holders and compares what each reader of the
//! document rows says with what the history says.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::calls::{IoResult, Next};
use aruna_core::document::{
    DocumentChange, DocumentEvent, DocumentOutboxEvent, DocumentOutboxRecord,
    DocumentReconcileResult, DocumentSyncRevision, DocumentTarget,
};
use aruna_core::document_apply::ApplyError;
use aruna_core::document_apply::create::CreateBatchPlan;
use aruna_core::document_apply::events::{ApplyEventPlan, ApplyOutcome};
use aruna_core::errors::StorageError;
use aruna_core::events::Event;
use aruna_core::git::{CaptureMark, GitNode};
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DOCUMENT_IRI_KEYSPACE, EVENT_JOURNAL_KEYSPACE, IRI_INDEX_KEYSPACE,
    MATERIALIZATION_CAPTURE_KEYSPACE, SHARD_MANIFEST_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
    SYNC_REVISION_KEYSPACE,
};
use aruna_core::metadata::api::{CreateDocumentPayload, UpdateDocumentMutation};
use aruna_core::metadata::{
    EventSize, MetadataEffect, MetadataError, MetadataEvent, MetadataEventRecord,
    MetadataLifecycleRecord, ProfileValidationState,
};
use aruna_core::operation::Operation;
use aruna_core::plugin_runs::{JOURNAL_ROW, PENDING_ROW, SourceEvent};
use aruna_core::row_plan::PlanOperation;
use aruna_core::storage_entries::{iri_reference_key, shard_revision_read, shard_revision_value};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::{
    DocumentClass, FIRST_GRANTABLE_HANDLE, HANDLE_RANGE_SIZE, HandleRange, PlacementBinding,
    PlacementScope,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
use aruna_core::structured_id::PlacementHandle;
use aruna_core::time::unix_timestamp_millis;
use aruna_core::user::id::UserId;
use aruna_rdf_graph::{GraphHandle, GraphOptions};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{run_between, scan_prefix, send_metadata_effect, test_context};
use aruna_storage::storage::memory::MemoryStorage;
use ulid::Ulid;

use super::after_sync::AfterSyncOperation;
use super::audit::LocalPageOperation;
use super::checkpoint_window::CheckpointWindowOperation;
use super::create_document::{CreateDocumentConfig, CreateDocumentOperation};
use super::create_entry::CreateEntryOperation;
use super::delete_document::DeleteDocumentOperation;
use super::forward::replay::CreateRowsOperation;
use super::iri_index::{BacklinksOperation, listed_postings};
use super::live_records::LiveRecordsOperation;
use super::materialization_queue::MaterializationBatchOperation;
use super::profile::validation::ValidationStatusOperation;
use super::projection::DrainProjectionOperation;
use super::prune_queue::PruneBatchOperation;
use super::raw_events::{RawEventsOperation, RawLoadBudget};
use super::raw_revision::created_raw_state;
use super::revision_read::{RawStateOperation, RawViewOperation};
use super::update_document::{UpdateDocumentConfig, UpdateDocumentError, UpdateDocumentOperation};
use super::update_entry::{ReadyBaseOperation, UpdateEntryOperation};

/// Longer than every retry of a failed job.
const LATER_MS: u64 = 24 * 60 * 60 * 1000;
const DOCUMENTS: usize = 4;
const TURNS: usize = 40;

/// What one holder accepted of a document.
#[derive(Clone, Debug, Default)]
struct History {
    create: Option<MetadataEventRecord>,
    later: BTreeMap<Ulid, MetadataEventRecord>,
    revision: Option<DocumentSyncRevision>,
    /// The node that deleted the document, and the last event it knew.
    deleted: Option<(NodeId, Ulid)>,
}

impl History {
    fn events(&self) -> Vec<MetadataEventRecord> {
        let create = self.create.iter();
        create.chain(self.later.values()).cloned().collect()
    }

    /// The event the registry shows.
    fn newest(&self) -> MetadataEventRecord {
        let events = self.events().into_iter();
        let newest = events.max_by_key(|event| (event.record.updated_at_ms, event.event_id));
        newest.expect("an accepted document has a create")
    }
}

/// A change of a document as its holder publishes it.
#[derive(Clone, Debug)]
struct Message {
    record: MetadataLifecycleRecord,
    change: DocumentChange,
    /// The lifecycle event, and with a delete its graph and registry events.
    events: Vec<DocumentEvent>,
}

/// What became of a received event.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Received {
    Accepted,
    Refused,
    /// Its document is not known yet.
    Early,
}

/// One of the two holders, with the events of the other that are still on their way to it.
struct Holder {
    node_id: NodeId,
    context: DriverContext,
    histories: BTreeMap<Ulid, History>,
    inbox: Vec<Message>,
    _files: tempfile::TempDir,
}

/// Runs an operation as if the clock were past every retry.
#[derive(Debug, PartialEq)]
struct Later<O>(O);

impl<O: Operation> Operation for Later<O> {
    type Output = O::Output;
    type Error = O::Error;

    fn stamp(&mut self, now_ms: u64) {
        self.0.stamp(now_ms + LATER_MS);
    }

    fn first(&mut self) -> Result<Next<O::Output>, O::Error> {
        self.0.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<O::Output>, O::Error> {
        self.0.next(result)
    }
}

fn realm_id() -> RealmId {
    RealmId::from_bytes([7; 32])
}

fn group_id() -> Ulid {
    Ulid::from_parts(7, 1)
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn realm_config() -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 2);
    config.seed_default_placement();
    for (index, seed) in (0u32..).zip([1, 2]) {
        config.ensure_node(node(seed), RealmNodeKind::Server);
        let range_id = Ulid::from_bytes([seed; 16]);
        let start = FIRST_GRANTABLE_HANDLE + index * HANDLE_RANGE_SIZE;
        config.placement_handle_ranges.push(HandleRange {
            range_id,
            owner: node(seed),
            start,
            end: start + HANDLE_RANGE_SIZE,
        });
        if index == 0 {
            config.placement_bindings.push(PlacementBinding {
                handle: PlacementHandle::new(start).unwrap(),
                scope: PlacementScope::Realm(realm_id()),
                document_class: DocumentClass::JobControl,
                strategy_id: config.default_strategy_id.unwrap(),
                allocator_range_id: Some(range_id),
                allocated_by: Some(node(seed)),
                allocated_at_ms: Some(1),
            });
        }
    }
    config.snapshot_candidate_map();
    config
}

impl Holder {
    async fn new(seed: u8) -> Self {
        let files = tempfile::tempdir().expect("a folder for the graph store");
        let storage = MemoryStorage::open();
        let node_id = node(seed);
        let options = GraphOptions::default();
        let graph = GraphHandle::open(files.path(), node_id, None, storage.clone(), options);
        storage.install_metadata_indexes(files.path());
        let context = DriverContext {
            graph_handle: Some(graph.expect("the graph store opens")),
            ..test_context(storage)
        };
        let holder = Self {
            node_id,
            context,
            histories: BTreeMap::new(),
            inbox: Vec::new(),
            _files: files,
        };
        let target = DocumentTarget::RealmConfig {
            realm_id: realm_id(),
        };
        let bytes = realm_config().to_bytes(&holder.actor()).unwrap();
        let write = aruna_ops_identity::document_repository::write_effect(&target, bytes, None);
        holder.context.storage_handle.send_effect(write).await;
        holder
    }

    fn actor(&self) -> Actor {
        Actor {
            node_id: self.node_id,
            user_id: UserId::local(Ulid::from_parts(7, 2), realm_id()),
            realm_id: realm_id(),
        }
    }

    async fn rows(&self, space: &'static str, prefix: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let rows = scan_prefix(&self.context.storage_handle, space, prefix).await;
        let row =
            |(key, value): (byteview::ByteView, byteview::ByteView)| (key.to_vec(), value.to_vec());
        rows.into_iter().map(row).collect()
    }

    /// Documents both known and alive here.
    fn live(&self) -> Vec<Ulid> {
        let live = |history: &History| history.create.is_some() && history.deleted.is_none();
        let histories = self.histories.iter();
        let live = histories.filter(|(_, history)| live(history));
        live.map(|(document_id, _)| *document_id).collect()
    }

    async fn create(&self, number: usize, as_crate: bool) {
        let name = format!("Document {number}");
        let payload = match as_crate {
            true => CreateDocumentPayload::RoCrate {
                jsonld: crate_json(&name),
            },
            false => CreateDocumentPayload::Scaffold {
                name,
                description: "Follows a random history".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            },
        };
        let create = CreateDocumentOperation::new(CreateDocumentConfig {
            actor: self.actor(),
            group_id: group_id(),
            document_id: Ulid::nil(),
            document_path: format!("datasets/{number}"),
            public: number.is_multiple_of(2),
            payload,
        });
        let entry = CreateEntryOperation::new(create, Some(self.node_id));
        drive(entry, &self.context).await.expect("a create");
    }

    /// Changes a document or its visibility; a graph still behind refuses for a retry.
    async fn update(&self, document_id: Ulid, public: bool, number: usize) {
        let update = UpdateDocumentOperation::new(UpdateDocumentConfig {
            actor: self.actor(),
            group_id: group_id(),
            document_id,
            public,
            mutation: UpdateDocumentMutation::UpsertDataEntity {
                jsonld: format!(
                    r#"{{"@id":"{number}.csv","@type":"File","name":"Table {number}"}}"#
                ),
            },
            expected_revision: None,
        });
        let entry = UpdateEntryOperation::new(update, Some(self.node_id));
        match drive(entry, &self.context).await {
            Ok(_)
            | Err(
                UpdateDocumentError::GraphPending { .. }
                | UpdateDocumentError::GraphChanged
                | UpdateDocumentError::MetadataError(MetadataError::GraphNotFound),
            ) => {}
            Err(error) => panic!("the update of {document_id} failed: {error:?}"),
        }
    }

    async fn delete(&self, document_id: Ulid) {
        let delete = DeleteDocumentOperation::new(self.actor(), group_id(), document_id);
        drive(delete, &self.context).await.expect("a delete");
    }

    async fn project(&self) {
        loop {
            let drain = DrainProjectionOperation::new(Some(self.node_id));
            let drained = drive(drain, &self.context).await.expect("a projection");
            if !drained.has_more {
                return;
            }
        }
    }

    /// Runs the queues once; a job that waits for a change still on its way stays queued.
    async fn work(&self) -> usize {
        self.project().await;
        let build = MaterializationBatchOperation::new(GitNode::default(), 4, false);
        let built = drive(Later(build), &self.context).await.expect("a pass");
        let prune = PruneBatchOperation::new(self.context.node_scope());
        drive(Later(prune), &self.context).await.expect("a prune");
        built.processed
    }

    /// Takes the events this holder publishes out of its outbox and into its own history. The
    /// clock then moves on, so whatever follows is newer.
    async fn published(&mut self) -> Vec<Message> {
        let mut messages = Vec::<Message>::new();
        let mut companions = Vec::new();
        let rows = self.rows(SYNC_OUTBOX_KEYSPACE, &[]).await;
        let mut deletes = Vec::new();
        for (key, value) in rows {
            deletes.push((SYNC_OUTBOX_KEYSPACE, key.into()));
            let Ok(record) = postcard::from_bytes::<DocumentOutboxRecord>(&value) else {
                continue;
            };
            let (event_id, target) = (record.outbox_id, record.target);
            let lifecycle = matches!(target, DocumentTarget::MetadataDocumentLifecycle { .. });
            match record.event {
                DocumentOutboxEvent::Upsert { bytes, change } if lifecycle => {
                    let record: MetadataLifecycleRecord = postcard::from_bytes(&bytes).unwrap();
                    let event = DocumentEvent::Upsert {
                        event_id: record.event_id(),
                        target,
                        bytes,
                        change,
                    };
                    messages.push(Message {
                        record,
                        change,
                        events: vec![event],
                    });
                }
                DocumentOutboxEvent::Upsert { bytes, change } => {
                    companions.push(DocumentEvent::Upsert {
                        event_id,
                        target,
                        bytes,
                        change,
                    });
                }
                DocumentOutboxEvent::Delete { change } => companions.push(DocumentEvent::Delete {
                    event_id,
                    target,
                    change,
                }),
                DocumentOutboxEvent::AdminOperation { .. } => {}
            }
        }
        for message in messages.iter_mut() {
            if message.record.upsert().is_none() {
                let document_id = message.record.document_id();
                let of_document = |event: &&DocumentEvent| names(event.target(), document_id);
                let companions = companions.iter().filter(of_document).cloned();
                message.events.extend(companions);
            }
        }
        let effect = aruna_core::effects::StorageEffect::BatchDelete {
            deletes,
            txn_id: None,
        };
        (self.context.storage_handle)
            .send_storage_effect(effect)
            .await;
        for message in &messages {
            self.accept(message);
            while unix_timestamp_millis() <= message.change.current.generation {
                tokio::task::yield_now().await;
            }
        }
        messages
    }

    fn accept(&mut self, message: &Message) {
        let history = self.histories.entry(message.record.document_id());
        let history = history.or_default();
        let revision = message.change.current;
        match message.record.upsert() {
            Some(event) if event.is_create() => history.create = Some(event.clone()),
            Some(event) => {
                history.later.insert(event.event_id, event.clone());
            }
            None => {
                let MetadataLifecycleRecord::Delete { event } = &message.record else {
                    unreachable!("a record without an event deletes");
                };
                history.deleted = Some((revision.actor, event.deleted_after_id));
            }
        }
        history.revision = history.revision.max(Some(revision));
    }

    /// Receives one change into the rows and the history. Answers whether it has to come again.
    async fn take(&mut self, message: &Message, follow_up: bool) -> bool {
        let received = self.receive(message, follow_up).await;
        if received == Received::Accepted {
            self.accept(message);
        }
        received == Received::Early
    }

    /// Applies one received change as a sync does and runs its follow-ups, or leaves them to the
    /// queues.
    async fn receive(&self, message: &Message, follow_up: bool) -> Received {
        let mut received = Received::Refused;
        for (index, event) in message.events.iter().enumerate() {
            let outcome = self
                .apply(message.record.document_id(), event, follow_up)
                .await;
            if index == 0 {
                received = outcome;
            }
        }
        received
    }

    async fn apply(&self, document_id: Ulid, event: &DocumentEvent, follow_up: bool) -> Received {
        let identity = SyncQuarantineIdentity::from_parts([1; 32], [2; 32], 1);
        let plan = ApplyEventPlan {
            topic_id: identity.topic,
            actor_id: identity.actor,
            realm_id: realm_id(),
            identity,
            event: event.clone(),
        };
        let mut result = DocumentReconcileResult::default();
        let applied = drive(PlanOperation::new(plan), &self.context).await;
        match applied.unwrap() {
            ApplyOutcome::Pending(pending) => {
                let batch = loop {
                    let creates = vec![(*pending).clone()];
                    let plan = CreateBatchPlan::new(creates, Vec::new(), Vec::new()).unwrap();
                    match drive(PlanOperation::new(plan), &self.context).await {
                        // The sync runs a batch that lost a conflict again.
                        Err(ApplyError::Storage(StorageError::TransactionConflict)) => {}
                        applied => break applied.expect("the batch applies"),
                    }
                };
                assert_eq!(batch.failed, None);
                if batch.accepted.is_empty() {
                    let known = self.histories.get(&document_id);
                    let known = known.is_some_and(|known| {
                        known.create.is_some() || known.deleted.is_some() || batch.notes.is_empty()
                    });
                    return match known {
                        true => Received::Refused,
                        false => Received::Early,
                    };
                }
                let events = batch.accepted.into_iter().map(|(_, event)| event);
                result.metadata_create_events.extend(events);
            }
            ApplyOutcome::Applied { tombstone, .. } => {
                (result.metadata_graph_tombstones).extend(tombstone.map(|tombstone| *tombstone));
            }
            ApplyOutcome::Skipped => return Received::Refused,
            other => panic!("unexpected outcome {other:?}"),
        }
        if follow_up || !result.metadata_graph_tombstones.is_empty() {
            let after = AfterSyncOperation::new(Some(self.node_id), result);
            drive(after, &self.context).await.expect("the follow-ups");
        }
        Received::Accepted
    }
}
