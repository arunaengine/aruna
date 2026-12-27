//! Follows random histories of documents on two holders and compares what each reader of the
//! document rows says with what the history says.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::document::{
    AppliedStep, DocumentChange, DocumentEvent, DocumentOutboxEvent, DocumentOutboxRecord,
    DocumentReconcileResult, DocumentSyncRevision, DocumentTarget,
};
use aruna_core::document_apply::ApplyError;
use aruna_core::document_apply::create::CreateBatchPlan;
use aruna_core::document_apply::events::{ApplyEventPlan, ApplyOutcome};
use aruna_core::document_apply::followups::{FollowUpNode, QueuedApply};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::Event;
use aruna_core::git::{CaptureMark, GitAnswer, GitNode};
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DOCUMENT_IRI_KEYSPACE, DOCUMENT_LIFECYCLE_KEYSPACE, EVENT_JOURNAL_KEYSPACE, EVENT_LOG_KEYSPACE,
    HIDDEN_RECORD_KEYSPACE, IRI_INDEX_KEYSPACE, LEFT_RECORD_KEYSPACE,
    MATERIALIZATION_CAPTURE_KEYSPACE, NODE_STATE_KEYSPACE, NOTIFICATION_OUTBOX_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE, SHARD_MANIFEST_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
    SYNC_REVISION_KEYSPACE,
};
use aruna_core::metadata::api::{CreateDocumentPayload, UpdateDocumentMutation};
use aruna_core::metadata::deletion::SeenDelete;
use aruna_core::metadata::{
    EventSize, MetadataEffect, MetadataError, MetadataEvent, MetadataEventRecord,
    MetadataLifecycleRecord, OpeningRule, ProfileValidationState,
};
use aruna_core::operation::{HoldScope, Operation, SubOperation, TransactionMode};
use aruna_core::plugin_runs::{DEDUP_RETENTION_MS, JOURNAL_ROW, PENDING_ROW, SourceEvent};
use aruna_core::row_plan::PlanOperation;
use aruna_core::shard_records::leave_records;
use aruna_core::storage_entries::{
    document_lifecycle_key, iri_reference_key, lifecycle_revision_change,
    pending_projection_target, shard_revision_read, shard_revision_value,
};
use aruna_core::structs::execution::notification::NotificationOutboxRecord;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::{
    DocumentClass, FIRST_GRANTABLE_HANDLE, HANDLE_RANGE_SIZE, HandleRange, PlacementBinding,
    PlacementRef, PlacementScope,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
use aruna_core::structured_id::PlacementHandle;
use aruna_core::time::unix_timestamp_millis;
use aruna_core::types::{Effects, Key};
use aruna_core::user::id::UserId;
use aruna_ops_identity::shard::records::ShardRecordsOperation;
use aruna_rdf_graph::{GraphHandle, GraphOptions};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{
    run_between, scan_prefix, send_metadata_effect, test_context, write_entries,
};
use aruna_storage::storage::memory::MemoryStorage;
use ulid::Ulid;

use super::after_sync::AfterSyncOperation;
use super::audit::LocalPageOperation;
use super::checkpoint_window::CheckpointWindowOperation;
use super::create_document::{CreateDocumentConfig, CreateDocumentOperation};
use super::create_entry::CreateEntryOperation;
use super::delete_document::{DeleteDocumentError, DeleteDocumentOperation};
use super::forward::replay::CreateRowsOperation;
use super::iri_index::{BacklinksOperation, listed_postings};
use super::live_records::LiveRecordsOperation;
use super::materialization_queue::MaterializationBatchOperation;
use super::profile::validation::ValidationStatusOperation;
use super::projection::DrainProjectionOperation;
use super::prune_queue::PruneBatchOperation;
use super::raw_events::{RawEventsOperation, RawLoadBudget};
use super::raw_revision::created_raw_state;
use super::record_reads::DocumentRecordOperation;
use super::revision_read::{RawStateOperation, RawViewOperation};
use super::update_document::{UpdateDocumentConfig, UpdateDocumentError, UpdateDocumentOperation};
use super::update_entry::{ReadyBaseOperation, UpdateEntryOperation};

const DAY_MS: u64 = 24 * 60 * 60 * 1000;
/// Longer than every retry of a failed job.
const LATER_MS: u64 = DAY_MS;
const DOCUMENTS: usize = 4;
const TURNS: usize = 40;

/// What one holder accepted of a document.
#[derive(Clone, Debug, Default)]
struct History {
    create: Option<MetadataEventRecord>,
    later: BTreeMap<Ulid, MetadataEventRecord>,
    revision: Option<DocumentSyncRevision>,
    /// The deletions that reached the holder, with what each had seen.
    deleted: Option<SeenDelete>,
}

impl History {
    fn events(&self) -> Vec<MetadataEventRecord> {
        let create = self.create.iter();
        create.chain(self.later.values()).cloned().collect()
    }

    /// The event the registry shows.
    fn newest(&self) -> MetadataEventRecord {
        let events = self.events().into_iter();
        let newest = events.max_by_key(|event| event.record.freshness());
        newest.expect("an accepted document has a create")
    }

    /// Whether nobody sees the document. It stays if each deletion had missed a change of at most
    /// seven days before or after it, and if one change is unknown to all of them.
    fn is_hidden(&self) -> bool {
        let events = self.events();
        let Some(delete) = &self.deleted else {
            return false;
        };
        let overruled = delete.seen.iter().all(|(deletion, seen)| {
            let near = |event: &&MetadataEventRecord| {
                let days = event.occurred_at_ms.abs_diff(deletion.timestamp_ms());
                days <= 7 * DAY_MS
            };
            events.iter().filter(near).any(|event| seen.misses(event))
        });
        !(overruled && self.leaves_out())
    }

    /// Whether no deletion had seen some change.
    fn leaves_out(&self) -> bool {
        let deletions = self.deleted.iter().flat_map(|delete| delete.seen.values());
        let deletions: Vec<_> = deletions.collect();
        let events = self.events();
        let mut events = events.iter();
        events.any(|event| deletions.iter().all(|seen| seen.misses(event)))
    }

    /// Whether everybody may read the document once all its events are built.
    fn is_open(&self) -> bool {
        let mut rule = OpeningRule::default();
        let events = self.events();
        let closed = events.iter().any(MetadataEventRecord::closes);
        events
            .into_iter()
            .for_each(|event| rule.take(event, |_| true));
        !closed || rule.opens()
    }
}

/// A change of a document as its holder publishes it.
#[derive(Clone, Debug)]
struct Message {
    record: MetadataLifecycleRecord,
    change: DocumentChange,
    /// The lifecycle event, and with a delete its graph event.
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
    /// How far the clock is ahead of the real one.
    ahead_ms: u64,
    _files: tempfile::TempDir,
}

/// Runs an operation as if its clock were ahead by so many milliseconds, without its pauses and
/// on a node with a Git store.
#[derive(Debug, PartialEq)]
struct Ahead<O>(O, u64);

impl<O: Operation> Ahead<O> {
    fn turn(&mut self, next: Next<O::Output>) -> Result<Next<O::Output>, O::Error> {
        if let Next::Call(IoCall::Delay(_)) = &next {
            return self.next(IoResult::Woke);
        }
        if let Next::Call(IoCall::Child(child)) = next {
            let child = AheadChild(child, self.1);
            return Ok(Next::Call(IoCall::Child(Box::new(child))));
        }
        if let Next::Call(IoCall::Effect(effect)) = &next
            && matches!(**effect, Effect::Git(_))
        {
            let configured = Event::Git(Box::new(GitAnswer::Configured(true)));
            return self.next(IoResult::Event(Box::new(configured)));
        }
        Ok(next)
    }
}

impl<O: Operation> Operation for Ahead<O> {
    type Output = O::Output;
    type Error = O::Error;

    fn transaction(&self) -> TransactionMode {
        self.0.transaction()
    }

    fn stamp(&mut self, now_ms: u64) {
        self.0.stamp(now_ms + self.1);
    }

    fn first(&mut self) -> Result<Next<O::Output>, O::Error> {
        let next = self.0.first()?;
        self.turn(next)
    }

    fn next(&mut self, result: IoResult) -> Result<Next<O::Output>, O::Error> {
        let next = self.0.next(result)?;
        self.turn(next)
    }
}

/// A child of an operation that runs [`Ahead`], which has the clock of its parent.
#[derive(Debug)]
struct AheadChild(Box<dyn SubOperation>, u64);

impl AheadChild {
    fn wrapped(&self, effect: Effect) -> Effect {
        match effect {
            Effect::SubOperation(child) => Effect::SubOperation(Box::new(Self(child, self.1))),
            Effect::Group(mut group) => {
                let members = group.members.into_iter();
                group.members = members.map(|member| self.wrapped(member)).collect();
                Effect::Group(group)
            }
            other => other,
        }
    }
}

impl SubOperation for AheadChild {
    fn start(&mut self) -> Effects {
        let effects = self.0.start().into_iter();
        effects.map(|effect| self.wrapped(effect)).collect()
    }

    fn step(&mut self, event: Event) -> Effects {
        let effects = self.0.step(event).into_iter();
        effects.map(|effect| self.wrapped(effect)).collect()
    }

    fn is_complete(&self) -> bool {
        self.0.is_complete()
    }

    fn finalize(self: Box<Self>) -> Event {
        self.0.finalize()
    }

    fn abort(&mut self) -> Effects {
        self.0.abort()
    }

    fn stamp(&mut self, now_ms: u64) {
        self.0.stamp(now_ms + self.1);
    }

    fn seed(&mut self, entropy: u128) {
        self.0.seed(entropy);
    }

    fn hold_scope(&self) -> Option<HoldScope> {
        self.0.hold_scope()
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn eq_dyn(&self, other: &dyn SubOperation) -> bool {
        let other = other.as_any().downcast_ref::<Self>();
        other.is_some_and(|other| *self.0 == *other.0)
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
            ahead_ms: 0,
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
        let live = |history: &History| history.create.is_some() && !history.is_hidden();
        let histories = self.histories.iter();
        let live = histories.filter(|(_, history)| live(history));
        live.map(|(document_id, _)| *document_id).collect()
    }

    async fn create(&self, number: usize, as_crate: bool) {
        let name = format!("Document {number}");
        let payload = match as_crate {
            true => CreateDocumentPayload::RoCrate {
                jsonld: crate_json(&name, "licenses/by/4.0/"),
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
        let entry = Ahead(entry, self.ahead_ms);
        drive(entry, &self.context).await.expect("a create");
    }

    /// Changes a document or its visibility and tells whether that was accepted; a graph still
    /// behind refuses for a retry. Every third change replaces the crate, so that references go.
    async fn update(&self, document_id: Ulid, public: Option<bool>, number: usize) -> bool {
        let mutation = match number.is_multiple_of(3) {
            true => UpdateDocumentMutation::ReplaceRoCrate {
                jsonld: crate_json(&format!("Replaced {number}"), "publicdomain/zero/1.0/"),
            },
            false => UpdateDocumentMutation::UpsertDataEntity {
                jsonld: format!(
                    r#"{{"@id":"{number}.csv","@type":"File","name":"Table {number}"}}"#
                ),
            },
        };
        let update = UpdateDocumentOperation::new(UpdateDocumentConfig {
            actor: self.actor(),
            group_id: group_id(),
            document_id,
            public,
            mutation,
            expected_revision: None,
        });
        let entry = UpdateEntryOperation::new(update, Some(self.node_id)).impatient();
        match drive(Ahead(entry, self.ahead_ms), &self.context).await {
            Ok(_) => true,
            Err(
                UpdateDocumentError::GraphPending { .. }
                | UpdateDocumentError::GraphChanged
                | UpdateDocumentError::MetadataError(MetadataError::GraphNotFound),
            ) => false,
            Err(error) => panic!("the update of {document_id} failed: {error:?}"),
        }
    }

    async fn delete(&self, document_id: Ulid) {
        loop {
            let delete = DeleteDocumentOperation::new(self.actor(), group_id(), document_id);
            match drive(Ahead(delete, self.ahead_ms), &self.context).await {
                // The caller runs a delete that lost a conflict again.
                Err(DeleteDocumentError::StorageError(StorageError::TransactionConflict)) => {}
                deleted => break deleted.expect("a delete"),
            }
        }
    }

    async fn project(&self) {
        loop {
            let drain = DrainProjectionOperation::new(Some(self.node_id));
            let drain = Ahead(drain, self.ahead_ms);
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
        let later_ms = self.ahead_ms + LATER_MS;
        let built = drive(Ahead(build, later_ms), &self.context)
            .await
            .expect("a pass");
        let prune = PruneBatchOperation::new(self.context.node_scope());
        drive(Ahead(prune, later_ms), &self.context)
            .await
            .expect("a prune");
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
                DocumentOutboxEvent::AdminOperation { .. }
                | DocumentOutboxEvent::AdminState { .. } => {}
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
        let effect = StorageEffect::BatchDelete {
            deletes,
            txn_id: None,
        };
        (self.context.storage_handle)
            .send_storage_effect(effect)
            .await;
        for message in &messages {
            self.accept(message);
            let generation = message.change.current.generation;
            // Only the next milliseconds are waited for, not a time that lies days ahead.
            let is_next = |now: u64| now <= generation && generation - now < 1_000;
            while is_next(unix_timestamp_millis() + self.ahead_ms) {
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
                let MetadataLifecycleRecord::DeleteSeen { delete } = &message.record else {
                    unreachable!("a record without an event deletes");
                };
                match &mut history.deleted {
                    Some(deleted) => deleted.merge(delete),
                    None => history.deleted = Some((**delete).clone()),
                }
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
            let outcome = self.apply(message, event, follow_up).await;
            if index == 0 {
                received = outcome;
            }
        }
        received
    }

    async fn apply(&self, message: &Message, event: &DocumentEvent, follow_up: bool) -> Received {
        let document_id = message.record.document_id();
        let identity = SyncQuarantineIdentity::from_parts([1; 32], [2; 32], 1);
        let publisher = irokle::PeerId::from_bytes(*message.change.current.actor.as_bytes());
        let plan = ApplyEventPlan {
            topic_id: identity.topic,
            actor_id: irokle::actor_id_for(identity.topic, publisher),
            realm_id: realm_id(),
            identity,
            event: event.clone(),
        };
        let node = FollowUpNode {
            node_id: self.node_id,
            realm_id: realm_id(),
            from: AppliedStep::Metadata,
        };
        let plan = QueuedApply {
            plan,
            node,
            identity,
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
                    let known =
                        known.is_some_and(|known| known.create.is_some() || batch.notes.is_empty());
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
            let after = Ahead(after, self.ahead_ms);
            drive(after, &self.context).await.expect("the follow-ups");
        }
        Received::Accepted
    }

    /// Compares what the readers of the document rows say with the histories, and answers how
    /// many postings the documents list.
    async fn check(&self) -> usize {
        let mut objects = BTreeMap::<String, BTreeSet<Ulid>>::new();
        let mut listed = BTreeSet::new();
        for (document_id, history) in &self.histories {
            let document_id = *document_id;
            self.check_revision(document_id, history).await;
            self.check_trail(document_id, history).await;
            let prefix = document_id.to_bytes();
            let lists = self.rows(DOCUMENT_IRI_KEYSPACE, &prefix).await;
            let postings = lists.iter();
            let postings = postings.flat_map(|(_, list)| listed_postings(document_id, list));
            let postings: BTreeSet<Vec<u8>> = postings.collect();
            listed.extend(postings.iter().cloned());
            if history.is_hidden() {
                self.check_deleted(document_id).await;
                let rows = CreateRowsOperation::new(document_id);
                assert_eq!(drive(rows, &self.context).await, Ok(None));
                continue;
            }
            self.check_events(document_id, history).await;
            self.check_revisions(document_id, history).await;
            let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
            let effect = MetadataEffect::IriReferences { graph_iri };
            let Event::Metadata(MetadataEvent::IriReferences { references }) =
                send_metadata_effect(&self.context, effect).await
            else {
                panic!("the references of {document_id} are readable");
            };
            let mut shown = BTreeSet::new();
            for (_, predicate, object) in &references {
                let key = iri_reference_key(predicate, object, document_id);
                if postings.contains(&key[..]) {
                    let documents = objects.entry(object.clone()).or_default();
                    documents.insert(document_id);
                }
                shown.insert(key.to_vec());
            }
            assert_eq!(postings, shown, "{document_id}");
        }
        let index = self.rows(IRI_INDEX_KEYSPACE, &[]).await.into_iter();
        let index: BTreeSet<Vec<u8>> = index.map(|(key, _)| key).collect();
        assert_eq!(index, listed);
        for (object, documents) in objects {
            let budget = super::data_links::LinkBudget {
                seeks: 100,
                rows: 1000,
            };
            let read = BacklinksOperation::new((&object, None), (None, 100), budget);
            let (page, _) = drive(read, &self.context).await.expect("backlinks");
            // Who asks for backlinks drops the deleted documents.
            let mut found: BTreeSet<Ulid> = page.documents.into_keys().collect();
            found.retain(|document_id| self.live().contains(document_id));
            assert_eq!(found, documents, "{object}");
        }
        listed.len()
    }

    /// The event readers: the accepted create, the log in order, the window and the newest event.
    async fn check_events(&self, document_id: Ulid, history: &History) {
        let (create, newest) = (history.create.clone(), history.newest());
        let rows = drive(CreateRowsOperation::new(document_id), &self.context).await;
        let (record, accepted) = rows.unwrap().expect("a registry row");
        assert_eq!(accepted, create);
        assert_eq!(record.last_event_id, newest.event_id);
        assert_eq!(record.public, history.is_open());
        let budget = RawLoadBudget::default();
        let read = RawEventsOperation::new(document_id, None, None, None, budget);
        let events = drive(read, &self.context).await.unwrap();
        assert_eq!(events, history.events());

        let mut used = BTreeMap::<NodeId, (u64, u64)>::new();
        for event in &events {
            let used = used.entry(event.node_id).or_default();
            (used.0, used.1) = (used.0 + 1, used.1 + EventSize::of(event).unwrap().bytes);
        }
        let most = used.into_values();
        let most = most.fold((0, 0), |most, used| {
            (most.0.max(used.0), most.1.max(used.1))
        });
        let window = CheckpointWindowOperation::new(document_id, None);
        assert_eq!(drive(window, &self.context).await, Ok(most));

        let last = events.last().unwrap().event_id;
        assert_eq!(last, newest.event_id, "the times are in another order");
        let ready = drive(ReadyBaseOperation::new(document_id, last), &self.context).await;
        assert_eq!(ready, Ok(()));
        let wrong = ReadyBaseOperation::new(document_id, Ulid::nil());
        let conflict = UpdateDocumentError::RevisionConflict {
            expected: Ulid::nil(),
            current: last,
        };
        assert_eq!(drive(wrong, &self.context).await, Err(conflict));
        let live = LiveRecordsOperation::new(vec![record.clone()], None);
        assert_eq!(drive(live, &self.context).await, Ok(vec![record]));
    }

    /// The displayed revision, the raw state behind it, the validation status and the snapshots
    /// queued for Git.
    async fn check_revisions(&self, document_id: Ulid, history: &History) {
        let create = history.create.as_ref().unwrap();
        let merged = !history.later.is_empty();
        let state = drive(RawStateOperation::new(document_id), &self.context).await;
        let state = state.unwrap().expect("a raw state");
        assert_eq!(state.merged, merged);
        if !merged {
            assert_eq!(state, created_raw_state(create).unwrap());
        }
        let view = drive(RawViewOperation::revision(document_id), &self.context).await;
        let (_, revision) = view.unwrap();
        assert_eq!(revision, state.revision);

        let prefix = document_id.to_bytes();
        let marks = self.rows(MATERIALIZATION_CAPTURE_KEYSPACE, &prefix).await;
        let last = marks.last().expect("a snapshot is queued");
        let last = CaptureMark::from_bytes(&last.1).unwrap();
        if let Some(revision) = &revision {
            assert_eq!(last.jsonld, revision.jsonld, "{document_id}");
        }

        let status = ValidationStatusOperation::new(Some(self.node_id), history.newest().record);
        let status = drive(status, &self.context).await.unwrap();
        let missing = Some("validation_status_missing".to_string());
        if merged {
            assert_ne!(status.stale_reason, missing);
        } else if create.node_id == self.node_id {
            assert_eq!(status.state, ProfileValidationState::NotProfiled);
            assert_eq!(status.dataset_revision, create.event_id);
            assert_eq!(status.validated_at_ms, Some(create.occurred_at_ms));
            assert_eq!(status.stale_reason, None);
        } else {
            assert_eq!(status.stale_reason, missing);
        }
    }

    /// The newest revision, which the shard manifest alone holds.
    async fn check_revision(&self, document_id: Ulid, history: &History) {
        let Some(create) = &history.create else {
            return;
        };
        let placement = create.record.placement;
        let target = DocumentTarget::MetadataDocumentLifecycle { document_id };
        let (space, key) = shard_revision_read(&target, &placement);
        assert_eq!(space, SHARD_MANIFEST_KEYSPACE);
        let rows = self.rows(space, &key).await;
        let stored = shard_revision_value(space, &rows[0].1).unwrap();
        assert_eq!(Some(stored), history.revision);
        assert_eq!(self.rows(SYNC_REVISION_KEYSPACE, &[]).await, []);
    }

    /// The audit trail names every event it holds once, and each create or change is journaled
    /// once for plugins.
    async fn check_trail(&self, document_id: Ulid, history: &History) {
        let page = LocalPageOperation::new(realm_id(), group_id(), Some(document_id), None, 100);
        let page = drive(page, &self.context).await.expect("an audit page");
        let audited: BTreeSet<Vec<u8>> = (page.records.iter())
            .map(|entry| entry.key[32..].to_vec())
            .collect();
        assert_eq!(audited.len(), page.records.len());
        let deleted_first = history.deleted.is_some();
        for event in history.events() {
            let own = event.node_id == self.node_id;
            if own || (event.is_create() && !deleted_first) {
                assert!(audited.contains(event.event_id.to_bytes().as_slice()));
            }
        }
        for kind in [JOURNAL_ROW, PENDING_ROW] {
            let rows = self.rows(EVENT_JOURNAL_KEYSPACE, &[kind]).await.into_iter();
            let sources: Vec<String> = rows
                .map(|(_, value)| SourceEvent::from_bytes(&value).unwrap())
                .filter(|event| event.resource == document_id.to_string())
                .map(|event| event.source)
                .collect();
            let unique: BTreeSet<_> = sources.iter().collect();
            assert_eq!(unique.len(), sources.len(), "an event is journaled twice");
            let now_ms = unix_timestamp_millis() + self.ahead_ms;
            let events = history.events().into_iter();
            // An event that arrives after the time of the journal is not entered any more.
            let (due, late): (Vec<_>, Vec<_>) = events
                .filter(|event| event.node_id == self.node_id || !deleted_first)
                .filter_map(|event| SourceEvent::from_metadata(&event, 0))
                .partition(|event| now_ms <= event.anchor_ms + DEDUP_RETENTION_MS);
            assert!(due.iter().all(|event| sources.contains(&event.source)));
            if !deleted_first {
                let known: Vec<_> = due.iter().chain(&late).map(|event| &event.source).collect();
                assert!(sources.iter().all(|source| known.contains(&source)));
            }
        }
    }

    /// Moves the registry record aside, as a node does that left the shard of the document.
    async fn leave_shard(&self, document_id: Ulid) {
        let read = DocumentRecordOperation::new(document_id);
        let Some(record) = drive(read, &self.context).await.unwrap() else {
            return;
        };
        let bytes = postcard::to_allocvec(&record).unwrap().into();
        let held = (NODE_STATE_KEYSPACE, Key::default(), None);
        let left = leave_records(held, &[(record, bytes)]);
        let deletes = StorageEffect::BatchDelete {
            deletes: left.deletes,
            txn_id: None,
        };
        let storage = &self.context.storage_handle;
        storage.send_storage_effect(deletes).await;
        write_entries(storage, left.writes).await;
    }

    /// Enters what lies aside of the shard, as a node does that holds it again.
    async fn enter_shard(&self, placement: PlacementRef) {
        let enter = ShardRecordsOperation::new(realm_id(), placement);
        drive(enter, &self.context)
            .await
            .expect("the shard is entered");
    }

    async fn check_deleted(&self, document_id: Ulid) {
        let view = drive(RawViewOperation::revision(document_id), &self.context).await;
        assert_eq!(view, Ok((None, None)));
    }
}

fn names(target: &DocumentTarget, id: Ulid) -> bool {
    let graph = MetadataRegistryRecord::graph_iri_for(id);
    matches!(target, DocumentTarget::MetadataGraphLifecycle { graph_iri } if *graph_iri == graph)
}

/// A whole crate under a license of Creative Commons.
fn crate_json(name: &str, license: &str) -> String {
    serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": "./"}
            },
            {
                "@id": "./",
                "@type": "Dataset",
                "name": name,
                "description": "Follows a random history",
                "datePublished": "2026-01-01",
                "license": {"@id": format!("https://creativecommons.org/{license}")}
            }
        ]
    })
    .to_string()
}

/// The next random number below `bound`.
fn below(random: &mut u64, bound: usize) -> usize {
    *random = random
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (*random >> 33) as usize % bound
}

/// Lets two holders create, change, show, hide and delete documents over days, while their events
/// arrive in any order, and checks both in the end. Answers for each document with a deletion
/// whether it is hidden, and whether a change was unknown to all its deletions.
async fn follow(seed: u64) -> Vec<(bool, bool)> {
    let mut random = seed;
    let mut holders = [Holder::new(1).await, Holder::new(2).await];
    let mut created = 0;
    for turn in 0..TURNS {
        if below(&mut random, 4) == 0 {
            pass_days(&mut holders, below(&mut random, 9) as u64);
        }
        let at = below(&mut random, 2);
        let live = holders[at].live();
        let mut picked = (!live.is_empty()).then(|| live[below(&mut random, live.len())]);
        // A received create is known to callers once it is projected.
        if let Some(document_id) = picked {
            let rows = CreateRowsOperation::new(document_id);
            let known = drive(rows, &holders[at].context).await.unwrap();
            picked = known.map(|_| document_id);
        }
        match (below(&mut random, 12), picked) {
            (0..=1, _) if created < DOCUMENTS => {
                holders[at]
                    .create(created, below(&mut random, 2) == 0)
                    .await;
                holders[at].project().await;
                created += 1;
            }
            (0..=4, Some(document_id)) => {
                let public = [None, Some(true), Some(false)][below(&mut random, 3)];
                if !holders[at].update(document_id, public, turn).await {
                    holders[at].work().await;
                    holders[at].update(document_id, public, turn).await;
                }
            }
            (5, Some(document_id)) => holders[at].delete(document_id).await,
            (6..=8, _) if !holders[at].inbox.is_empty() => {
                let picked = below(&mut random, holders[at].inbox.len());
                let message = holders[at].inbox.swap_remove(picked);
                let follow_up = below(&mut random, 2) == 0;
                // A node projects in the order of acceptance, so what waits goes first.
                if follow_up {
                    holders[at].project().await;
                }
                if holders[at].take(&message, follow_up).await {
                    holders[at].inbox.push(message);
                }
            }
            _ => {
                holders[at].work().await;
            }
        }
        let messages = holders[at].published().await;
        holders[1 - at].inbox.extend(messages);
    }
    while created < DOCUMENTS {
        holders[0].create(created, true).await;
        holders[0].project().await;
        created += 1;
    }
    let listed = settle(&mut holders).await;
    assert!(listed > 0, "the documents refer to nothing");
    let known = holders[0].histories.values();
    let deleted = known.filter(|history| history.deleted.is_some());
    let end = |history: &History| (history.is_hidden(), history.leaves_out());
    deleted.map(end).collect()
}

fn pass_days(holders: &mut [Holder; 2], days: u64) {
    for holder in holders {
        holder.ahead_ms += days * DAY_MS;
    }
}

/// Delivers every event and empties the queues, then checks both holders and answers how many
/// postings they list.
async fn settle(holders: &mut [Holder; 2]) -> usize {
    for _ in 0..20 {
        for at in [0, 1] {
            holders[at].work().await;
            let messages = holders[at].published().await;
            holders[1 - at].inbox.extend(messages);
            for message in std::mem::take(&mut holders[at].inbox) {
                if holders[at].take(&message, true).await {
                    holders[at].inbox.push(message);
                }
            }
        }
        if holders.iter().all(|holder| holder.inbox.is_empty())
            && holders[0].work().await + holders[1].work().await == 0
        {
            break;
        }
    }
    let mut listed = 0;
    for holder in holders.iter() {
        assert!(holder.inbox.is_empty(), "an event never arrives");
        listed += holder.check().await;
    }
    // Both know the same events, deletions and revision of each document, and show it alike.
    let [one, other] = holders;
    assert_eq!(one.live(), other.live());
    for (document_id, known) in &one.histories {
        let told = &other.histories[document_id];
        assert_eq!(
            (known.events(), &known.deleted, known.revision),
            (told.events(), &told.deleted, told.revision)
        );
        let deletion = document_lifecycle_key(*document_id);
        let rows = one.rows(DOCUMENT_LIFECYCLE_KEYSPACE, &deletion).await;
        assert_eq!(
            rows,
            other.rows(DOCUMENT_LIFECYCLE_KEYSPACE, &deletion).await
        );
    }
    listed
}

/// Two holders that both know document 0.
async fn sharing() -> ([Holder; 2], Ulid) {
    let mut holders = [Holder::new(1).await, Holder::new(2).await];
    holders[0].create(0, true).await;
    holders[0].work().await;
    for message in holders[0].published().await {
        holders[1].take(&message, false).await;
    }
    let document_id = holders[0].live()[0];
    (holders, document_id)
}

/// What a holder does while a change of the other holder arrives.
#[derive(Clone, Copy, Debug)]
enum Work {
    Update,
    Delete,
    Project,
    Build,
}

/// Lets a change arrive right before storage call `at` of `work`, which writes the same revision,
/// audit, journal and posting rows. Answers whether `work` has that call.
async fn meet(work: Work, at: usize) -> bool {
    let (mut holders, document_id) = sharing().await;
    if !matches!(work, Work::Project) {
        holders[1].work().await;
    }
    if matches!(work, Work::Build) {
        holders[1].update(document_id, Some(false), 2).await;
    }
    holders[0].update(document_id, Some(true), 3).await;
    let change = holders[0].published().await;
    assert_eq!(change.len(), 1);

    let holder = &holders[1];
    let one = async {
        match work {
            Work::Update => {
                holder.update(document_id, None, 2).await;
            }
            Work::Delete => holder.delete(document_id).await,
            Work::Project => holder.project().await,
            Work::Build => {
                holder.work().await;
            }
        }
    };
    let mut received = Received::Early;
    let two = async { received = holder.receive(&change[0], false).await };
    let met = run_between(&holder.context.storage_handle, at, one, two).await;
    if met.is_none() {
        return false;
    }
    if received == Received::Accepted {
        holders[1].accept(&change[0]);
    }
    let messages = holders[1].published().await;
    holders[0].inbox.extend(messages);
    settle(&mut holders).await;
    true
}

/// How far a change of the other holder comes while a holder makes its own.
#[derive(Clone, Copy, Debug)]
enum Arrival {
    Underway,
    Logged,
    Projected,
}

/// Lets the other holder make a whole change right before storage call `at` of a change that began
/// earlier. Answers whether that one has the call before it is stored.
async fn overtake(arrival: Arrival, at: usize) -> bool {
    let (mut holders, document_id) = sharing().await;
    holders[1].work().await;
    let [other, holder] = &mut holders;
    let mut overtaking = Vec::new();
    let two = async {
        if holder.rows(EVENT_LOG_KEYSPACE, &[]).await.len() > 1 {
            return;
        }
        assert!(other.update(document_id, None, 1).await);
        overtaking = other.published().await;
        let follow_up = matches!(arrival, Arrival::Projected);
        if !matches!(arrival, Arrival::Underway) {
            let received = holder.receive(&overtaking[0], follow_up).await;
            assert_eq!(received, Received::Accepted);
        }
    };
    let one = holder.update(document_id, None, 2);
    let storage = holder.context.storage_handle.clone();
    let changed = run_between(&storage, at, one, two).await;
    let (Some(changed), Some(change)) = (changed, overtaking.pop()) else {
        return false;
    };
    match arrival {
        Arrival::Underway => holder.inbox.push(change),
        _ => holder.accept(&change),
    }
    if !changed {
        holder.work().await;
        assert!(holder.update(document_id, None, 2).await);
    }
    let messages = holder.published().await;
    other.inbox.extend(messages);
    settle(&mut holders).await;
    true
}

/// A change that began earlier commits after a whole change of the other holder. On both holders
/// the same event is the last one of the log and the one that the document shows.
async fn overtaken_settles(arrival: Arrival) {
    let mut at = 0;
    while overtake(arrival, at).await {
        at += 1;
    }
    assert!(at > 5, "the change makes too few calls");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overtaken_underway_settles() {
    overtaken_settles(Arrival::Underway).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overtaken_logged_settles() {
    overtaken_settles(Arrival::Logged).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overtaken_projected_settles() {
    overtaken_settles(Arrival::Projected).await;
}

// A crate that replaces another takes back all of it, also when the graph of the other one was not
// built yet: a public revision must not show the words of the private one before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replaced_words_go() {
    let mut holder = Holder::new(1).await;
    holder.create(0, true).await;
    holder.project().await;
    holder.published().await;
    let document_id = holder.live()[0];
    assert!(
        !holder.update(document_id, Some(false), 3).await,
        "no graph"
    );
    holder.work().await;
    assert!(holder.update(document_id, Some(false), 3).await);
    if !holder.update(document_id, Some(true), 6).await {
        holder.work().await;
        assert!(holder.update(document_id, Some(true), 6).await);
    }
    holder.work().await;
    // An export shows one name of several, so the graph itself is asked.
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    let snapshot = MetadataEffect::GraphSnapshot { graph_iri };
    let snapshot = send_metadata_effect(&holder.context, snapshot).await;
    let Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) = snapshot else {
        panic!("the graph is there: {snapshot:?}");
    };
    let objects = snapshot.quads.iter().map(|quad| quad.object.0.as_str());
    let names: Vec<&str> = objects.filter(|name| name.contains("Replaced")).collect();
    assert_eq!(names, ["\"Replaced 6\""]);
}

// The marker of a create stays while no holder can open its topic. Its graph is there, so it holds
// back no change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kept_marker_passes() {
    let mut holder = Holder::new(1).await;
    for (number, as_crate) in [(0, true), (1, false)] {
        holder.create(number, as_crate).await;
        let markers = holder.rows(PENDING_PROJECTION_KEYSPACE, &[]).await;
        holder.work().await;
        holder.published().await;
        let (document_id, _) = pending_projection_target(&markers[0].0).unwrap();
        let writes = markers.into_iter();
        let writes =
            writes.map(|(key, value)| (PENDING_PROJECTION_KEYSPACE, key.into(), value.into()));
        let effect = StorageEffect::BatchWrite {
            writes: writes.collect(),
            txn_id: None,
        };
        (holder.context.storage_handle)
            .send_storage_effect(effect)
            .await;
        assert!(holder.update(document_id, None, 3).await);
        holder.work().await;
        assert_eq!(holder.rows(PENDING_PROJECTION_KEYSPACE, &[]).await, []);
    }
}

// Two writers of one row, at every storage call: neither loses what the other wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writers_share_rows() {
    for work in [Work::Update, Work::Delete, Work::Project, Work::Build] {
        let mut at = 0;
        while meet(work, at).await {
            at += 1;
        }
        assert!(at > 0, "{work:?} makes no storage call");
    }
}

/// Lets another create of the same document arrive right before storage call `at` of the first.
async fn rival(at: usize) -> bool {
    let mut holders = [Holder::new(1).await, Holder::new(2).await];
    holders[0].create(0, true).await;
    holders[0].project().await;
    let messages = holders[0].published().await;
    let mut other = messages[0].clone();
    let MetadataLifecycleRecord::Create { event, .. } = &mut other.record else {
        panic!("a create is published");
    };
    event.event_id = Ulid::from_parts(event.event_id.timestamp_ms(), 1);
    event.record.establishing_event_id = event.event_id;
    event.record.last_event_id = event.event_id;
    other.change.current.event_id = event.event_id;
    other.events = vec![DocumentEvent::Upsert {
        event_id: event.event_id,
        target: messages[0].events[0].target().clone(),
        bytes: postcard::to_allocvec(&other.record).unwrap(),
        change: other.change,
    }];

    let holder = &holders[1];
    let mut second = Received::Early;
    let one = holder.receive(&messages[0], false);
    let two = async { second = holder.receive(&other, false).await };
    let Some(first) = run_between(&holder.context.storage_handle, at, one, two).await else {
        return false;
    };
    let accepted = match (first, second) {
        (Received::Accepted, Received::Refused | Received::Early) => &messages[0],
        (Received::Refused | Received::Early, Received::Accepted) => &other,
        both => panic!("not one create of the two is accepted: {both:?}"),
    };
    holders[1].accept(accepted);
    while holders[1].work().await > 0 {}
    holders[1].check().await;
    true
}

// A document has one create: of two that meet, one is stored whole and the other refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_create_wins() {
    let mut at = 0;
    while rival(at).await {
        at += 1;
    }
    assert!(at > 0, "a received create makes no storage call");
}

// A user saves and deletes at once, so the edit is stored but not built. The deletion had seen it all
// the same, and the document stays hidden on both holders, whichever event comes first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unbuilt_edit_seen() {
    for deletion_first in [false, true] {
        let (mut holders, document_id) = sharing().await;
        holders[1].work().await;
        assert!(holders[0].update(document_id, None, 4).await);
        holders[0].delete(document_id).await;
        let mut messages = holders[0].published().await;
        assert_eq!(messages.len(), 2);
        if deletion_first {
            messages.reverse();
        }
        for message in &messages {
            assert!(!holders[1].take(message, true).await);
        }
        settle(&mut holders).await;
        for holder in &holders {
            assert!(holder.live().is_empty(), "the own edit brought it back");
        }
    }
}

/// What happens to a holder whose shard comes and goes around a deletion and a change that it had
/// not seen.
#[derive(Clone, Copy, Debug)]
enum Move {
    Delete,
    Change,
    Leave,
    Enter,
}

// A document is hidden and its shard is away, both at once and in any order. The return of the
// shard shows nothing of it, and the change that nobody had seen brings it back whole, also when it
// arrives while the shard is away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hidden_outlasts_moves() {
    use Move::{Change, Delete, Enter, Leave};
    let orders: [&[Move]; 4] = [
        &[Delete, Leave, Enter, Change],
        &[Delete, Leave, Change, Leave, Enter],
        &[Leave, Delete, Enter, Change],
        &[Leave, Delete, Change, Leave, Enter],
    ];
    // The change is a public one of a part, or a private save of the whole. In the last case the
    // document was closed before, which the author of the public change of a part did not know.
    let cases = [(false, false), (true, false), (false, true)];
    let cases = cases
        .into_iter()
        .flat_map(|case| orders.map(|order| (order, case)));
    for (order, (private, was_closed)) in cases {
        let ([mut deleter, mut holder], document_id) = sharing().await;
        holder.work().await;
        let mut author = Holder::new(1).await;
        let create = holder.histories[&document_id].create.clone().unwrap();
        let placement = create.record.placement;
        let created = MetadataLifecycleRecord::for_event(create, None);
        author
            .take(&message_of(created, node(1), placement), true)
            .await;
        author.work().await;
        author.published().await;
        let (public, number) = match private {
            true => (Some(false), 3),
            false => (None, 4),
        };
        assert!(author.update(document_id, public, number).await);
        let change = author.published().await.remove(0);
        if was_closed {
            assert!(deleter.update(document_id, Some(false), 3).await);
            let closing = deleter.published().await.remove(0);
            assert!(!holder.take(&closing, true).await);
            holder.work().await;
        }
        deleter.delete(document_id).await;
        let deletion = deleter.published().await.remove(0);

        for step in order {
            match step {
                Delete => assert!(!holder.take(&deletion, true).await, "{order:?}"),
                Change => assert!(!holder.take(&change, true).await, "{order:?}"),
                Leave => holder.leave_shard(document_id).await,
                Enter => holder.enter_shard(placement).await,
            }
            holder.work().await;
            if holder.histories[&document_id].is_hidden() {
                holder.check().await;
            }
        }
        for space in [LEFT_RECORD_KEYSPACE, HIDDEN_RECORD_KEYSPACE] {
            assert!(holder.rows(space, &[]).await.is_empty(), "{order:?}");
        }
        assert_eq!(holder.live(), [document_id], "{order:?}");
        holder.check().await;
    }
}

/// `record` as the node `author` publishes it.
fn message_of(record: MetadataLifecycleRecord, author: NodeId, placement: PlacementRef) -> Message {
    let change = lifecycle_revision_change(&record, author, placement);
    let event = DocumentEvent::Upsert {
        event_id: record.event_id(),
        target: DocumentTarget::MetadataDocumentLifecycle {
            document_id: record.document_id(),
        },
        bytes: postcard::to_allocvec(&record).unwrap(),
        change,
    };
    Message {
        record,
        change,
        events: vec![event],
    }
}

// Random creates, changes, visibility changes and deletes on two holders, whose events arrive in
// any order, leave every reader with the answer the history gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readers_follow_history() {
    let mut ends = Vec::new();
    for seed in 1..=16 {
        println!("seed {seed}");
        ends.extend(follow(seed).await);
    }
    // Some deleted documents stay hidden, also without a change that came too late, and some outlive
    // their deletion.
    for end in [(true, false), (true, true), (false, true)] {
        assert!(ends.contains(&end), "{end:?} is not in {ends:?}");
    }
}

// A server whose clock is two days ahead deletes the document, which outlives that with a change of
// the other server. The next edit there keeps its own time, so both build it at once, and it moves
// the revision that they compare on neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn edit_outlives_ahead() {
    let (mut holders, document_id) = sharing().await;
    holders[1].work().await;
    assert!(holders[1].update(document_id, None, 4).await);
    let change = holders[1].published().await.remove(0);
    holders[0].ahead_ms = 2 * DAY_MS;
    holders[0].delete(document_id).await;
    let deletion = holders[0].published().await.remove(0);
    holders[0].ahead_ms = 0;
    assert!(!holders[0].take(&change, true).await);
    assert!(!holders[1].take(&deletion, true).await);
    for holder in &holders {
        while holder.work().await > 0 {}
        assert_eq!(holder.live(), [document_id]);
    }

    assert!(holders[1].update(document_id, None, 5).await);
    let edit = holders[1].published().await.remove(0);
    let stamped_ms = edit.record.upsert().unwrap().occurred_at_ms;
    let is_past = stamped_ms <= unix_timestamp_millis();
    assert!(is_past, "every server holds the edit back until then");
    assert!(!holders[0].take(&edit, true).await);
    for holder in &holders {
        while holder.work().await > 0 {}
        let waiting = holder.rows(PENDING_PROJECTION_KEYSPACE, &[]).await;
        assert_eq!(waiting, [], "the edit is not built");
        holder.check().await;
    }
}

// A server without a connection takes a change, and the document is deleted on another one days
// later. After three days the change brings it back, and the user who deleted it is told. After ten
// days it stays hidden everywhere, and the author of the change is told.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_change_limited() {
    for (days, is_back) in [(3, true), (10, false)] {
        let (mut holders, document_id) = sharing().await;
        holders[1].work().await;
        assert!(holders[1].update(document_id, None, 4).await);
        let change = holders[1].published().await.remove(0);
        pass_days(&mut holders, days);
        holders[0].delete(document_id).await;
        let deletion = holders[0].published().await.remove(0);
        assert!(!holders[0].take(&change, true).await);
        assert!(!holders[1].take(&deletion, true).await);
        settle(&mut holders).await;

        let [deleter, offline] = &holders;
        let expected = Vec::from_iter(is_back.then_some(document_id));
        for holder in [deleter, offline] {
            assert_eq!(holder.live(), expected, "{days} days");
        }
        let told = async |holder: &Holder| {
            let rows = holder.rows(NOTIFICATION_OUTBOX_KEYSPACE, &[]).await;
            let rows = rows.iter();
            let kinds = rows.map(|(_, row)| {
                let notice = NotificationOutboxRecord::from_bytes(row).unwrap();
                notice.record.kind.name()
            });
            kinds.collect::<Vec<_>>()
        };
        let (kept, dropped): (&[&str], &[&str]) = match is_back {
            true => (&["dataset_kept"], &[]),
            false => (&[], &["change_dropped"]),
        };
        assert_eq!(told(deleter).await, kept, "{days} days");
        assert_eq!(told(offline).await, dropped, "{days} days");

        // A third server did neither. It ends alike in both orders and tells nobody.
        let create = deleter.histories[&document_id].create.clone().unwrap();
        let placement = create.record.placement;
        let created = MetadataLifecycleRecord::for_event(create, None);
        let create = message_of(created, node(1), placement);
        for order in [[&change, &deletion], [&deletion, &change]] {
            let mut third = Holder::new(1).await;
            third.ahead_ms = deleter.ahead_ms;
            for message in [&create].into_iter().chain(order) {
                assert!(!third.take(message, true).await);
                third.work().await;
            }
            assert_eq!(third.live(), expected, "{days} days");
            assert!(told(&third).await.is_empty(), "{days} days");
            third.check().await;
        }
    }
}
