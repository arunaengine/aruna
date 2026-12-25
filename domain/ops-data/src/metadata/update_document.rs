//! Runs the update operation that plans a document change and logs its event.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::crate_ids::encode_document;
use aruna_core::effects::{Effect, IterStart, StorageEffect};
use aruna_core::errors::ConversionError;
use aruna_core::events::Event;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    CREATE_ACCEPTANCE_KEYSPACE, EVENT_LOG_KEYSPACE, EVENT_SIZE_KEYSPACE,
    MATERIALIZATION_STATUS_KEYSPACE, METADATA_ACTOR_KEYSPACE, METADATA_CHECKPOINT_KEYSPACE,
    METADATA_INDEX_KEYSPACE, PENDING_PROJECTION_KEYSPACE, RAW_BUDGET_KEYSPACE,
    REALM_CONFIG_KEYSPACE,
};
use aruna_core::metadata::api::UpdateDocumentMutation;
use aruna_core::metadata::{
    EVENT_LIMIT, MaterializationState, MaterializationStatusRecord, MetadataActor, MetadataBatch,
    MetadataBatchSource, MetadataEffect, MetadataError, MetadataEvent, MetadataEventPayload,
    MetadataEventRecord, MetadataLifecycleRecord, MetadataMaterializationRecord,
    ProfileValidationStatus, RAW_BYTES_LIMIT, RawOriginBudget, raw_quotas,
};
use aruna_core::operation::{AfterConflict, Operation, TransactionMode};
use aruna_core::plugin_runs::{SourceEvent, SourceKind, journal_entries};
use aruna_core::rows::read_row;
use aruna_core::storage_entries::{
    commit_message_entry, create_acceptance_key, document_lifecycle_entry, event_log_key,
    event_log_prefix, materialization_status_key, metadata_actor_entry, metadata_actor_key,
    metadata_registry_key, pending_projection_key, pending_projection_target,
    profile_validation_entry, raw_budget_entry, raw_budget_key, sync_revision_entry,
};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::{
    MetadataAuditRecord, MetadataRegistryRecord,
};
use aruna_core::types::{GroupId, Key, Value};
use byteview::ByteView;
use craqle::GraphReplicaSnapshot;
use thiserror::Error;
use ulid::Ulid;

use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::profile::rules::{
    batch_adds_profile, not_profiled_status, profile_path_rule, stale_status, stamp_unprofiled,
    submission_profile_tag,
};
use crate::metadata::repository::{
    create_outbox_record, event_projection_entries, event_record, registry_outbox_record,
    schedule_materialization,
};
use aruna_ops_identity::sync::outbox::record::{outbox_write_entry, schedule_drain_effect};
use aruna_ops_identity::sync::shard_placement::sort_node_ids;

const RAW_EVENT_LIMIT: usize = EVENT_LIMIT as usize;

type UpdateTurn = Result<Next<MetadataRegistryRecord>, UpdateDocumentError>;

type CommitTurn = Result<Next<MetadataRegistryRecord>, UpdateDocumentError>;

#[derive(Debug, Clone, PartialEq)]
pub struct UpdateDocumentConfig {
    pub actor: aruna_core::structs::identity::auth::Actor,
    pub group_id: GroupId,
    pub document_id: Ulid,
    /// Whether everybody may read the document; `None` keeps what its newest event says.
    pub public: Option<bool>,
    pub mutation: UpdateDocumentMutation,
    /// The newest event the caller based the change on; any later event fails the update.
    pub expected_revision: Option<Ulid>,
}

#[derive(Debug, Error, PartialEq)]
pub enum UpdateDocumentError {
    #[error(transparent)]
    StorageError(#[from] aruna_core::errors::StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    MetadataError(#[from] MetadataError),
    #[error("document not found")]
    DocumentNotFound,
    #[error("metadata raw update budget exceeded")]
    RawLimit,
    #[error("the document's bucket cut over to a new holder set; retry the update")]
    PlacementFenced,
    #[error("topic announcement failed: {0}")]
    TopicAnnouncement(String),
    #[error("the document changed since revision {expected}; it is now at {current}")]
    RevisionConflict { expected: Ulid, current: Ulid },
    #[error("the graph here has not applied revision {expected} yet; retry")]
    GraphPending { expected: Ulid },
    #[error("the metadata graph changed since the version the update was based on")]
    GraphChanged,
    #[error(transparent)]
    Io(IoError),
}

impl From<IoError> for UpdateDocumentError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Conflict => {
                Self::StorageError(aruna_core::errors::StorageError::TransactionConflict)
            }
            other => Self::Io(other),
        }
    }
}

/// Validates a metadata update outside a transaction, then commits it as a write child.
/// Success means the event and its projection work are durable, not that the graph converged.
#[derive(Debug, PartialEq)]
pub struct UpdateDocumentOperation {
    pub(super) config: UpdateDocumentConfig,
    /// Minted before the batch is planned: it is the batch actor as well as the
    /// event id, so a plan can never be attributed to another event.
    event_id: Ulid,
    record: Option<MetadataRegistryRecord>,
    planned_batch: Option<MetadataBatch>,
    /// This node's actor after this update's dot, written with the event.
    actor: Option<MetadataActor>,
    /// A checkpoint's graph state; `Some(None)` when too large to carry.
    snapshot: Option<Option<Box<GraphReplicaSnapshot>>>,
    realm_config: Option<RealmConfigDocument>,
    pub(super) route_profile_status: Option<ProfileValidationStatus>,
    /// The graph version the caller based its change on; any other refuses the update.
    expected_graph: Option<String>,
    /// The author's commit message for the ARC snapshot of this update.
    message: Option<String>,
    /// The runner's time of the current step.
    now_ms: u64,
    /// The fresh ids of this run.
    ids: IdMint,
    /// Whether a try before this one lost to another change.
    retried: bool,
    /// The document and the id of the last event in the log, which only a retry reads.
    logged: Option<(Ulid, Ulid)>,
    stage: UpdateStage,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum UpdateStage {
    /// Reading the last event of the log, whose registry row may still be missing.
    Logged,
    /// Reading the registry row outside any transaction.
    Record,
    /// Reading the realm config and, for a planned change, this node's actor.
    Config,
    /// Taking a checkpoint's graph state.
    Snapshot,
    /// Planning the batch against the local graph.
    Plan,
    /// Running the transactional commit as a child.
    Commit,
}

impl Operation for UpdateDocumentOperation {
    type Output = MetadataRegistryRecord;
    type Error = UpdateDocumentError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> UpdateTurn {
        if self.event_id.is_nil() {
            self.event_id = self.ids.mint(self.now_ms);
        }
        if self.retried {
            self.stage = UpdateStage::Logged;
            let last = StorageEffect::Last {
                key_space: EVENT_LOG_KEYSPACE,
                prefix: Some(event_log_prefix(self.config.document_id)),
                txn_id: None,
            };
            return Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(last)))));
        }
        self.read_record()
    }

    /// A received change may be in the log without its registry row, so a retry looks there too.
    fn on_conflict(&mut self, attempt: u32) -> AfterConflict<MetadataRegistryRecord> {
        self.retried = true;
        AfterConflict::rerun_within(attempt, Self::conflict_retries())
    }

    fn next(&mut self, result: IoResult) -> UpdateTurn {
        match self.stage {
            UpdateStage::Logged => {
                let (rows, _) = result.page()?;
                self.logged = (rows.first()).and_then(|(key, _)| pending_projection_target(key));
                self.read_record()
            }
            UpdateStage::Record => self.record_read(result),
            UpdateStage::Config => self.config_read(result),
            UpdateStage::Snapshot => self.snapshot_taken(result),
            UpdateStage::Plan => self.batch_planned(result),
            UpdateStage::Commit => self.committed(result),
        }
    }
}

impl UpdateDocumentOperation {
    pub fn new(mut config: UpdateDocumentConfig) -> Self {
        if let UpdateDocumentMutation::ReplaceRoCrate { jsonld } = &mut config.mutation {
            encode_document(jsonld);
        }
        let route_profile_status = match &config.mutation {
            UpdateDocumentMutation::ReplaceRoCrate { jsonld }
                if !submission_profile_tag(jsonld) =>
            {
                Some(not_profiled_status(config.document_id))
            }
            UpdateDocumentMutation::ReplaceRoCrate { .. } => None,
            UpdateDocumentMutation::UpsertDataEntity { .. }
            | UpdateDocumentMutation::UpsertContextualEntity { .. }
            | UpdateDocumentMutation::ReplaceDataEntity { .. }
            | UpdateDocumentMutation::RemoveDataEntity { .. }
            | UpdateDocumentMutation::ApplyBatch { .. }
            | UpdateDocumentMutation::Checkpoint => {
                Some(stale_status(config.document_id, "dataset_revision_changed"))
            }
        };
        let planned_batch = match &config.mutation {
            UpdateDocumentMutation::ApplyBatch { batch, .. } => Some((**batch).clone()),
            _ => None,
        };
        Self {
            config,
            // The event identity is minted on the first step, after the runner stamped and
            // seeded the run.
            event_id: Ulid::nil(),
            record: None,
            planned_batch,
            actor: None,
            snapshot: None,
            realm_config: None,
            route_profile_status,
            expected_graph: None,
            message: None,
            now_ms: 0,
            ids: IdMint::new(0),
            retried: false,
            logged: None,
            stage: UpdateStage::Record,
        }
    }

    /// Refuses the update unless it is planned against the graph at `version`, so a change
    /// computed from an older graph never removes values that arrived since.
    pub fn with_expected_graph(mut self, version: String) -> Self {
        self.expected_graph = Some(version);
        self
    }

    /// A pristine operation with the same inputs, for a conflict retry: it plans again against
    /// the graph the winning commit left.
    pub fn fresh_copy(&self) -> Self {
        let mut fresh = Self::new(self.config.clone()).with_message(self.message.clone());
        fresh.expected_graph = self.expected_graph.clone();
        fresh.route_profile_status = self.route_profile_status.clone();
        fresh
    }

    /// Records `message` as the commit message of this update's ARC snapshot.
    pub fn with_message(mut self, message: Option<String>) -> Self {
        self.message = message;
        self
    }

    /// Plans the change set against the local graph. The planner runs the same
    /// structural validation the applying call would, so this replaces it.
    fn plan_batch_effect(
        &self,
        record: &MetadataRegistryRecord,
    ) -> Result<Option<MetadataEffect>, MetadataError> {
        match &self.config.mutation {
            // A device already planned its batch, so there is nothing to plan.
            UpdateDocumentMutation::ApplyBatch { .. } | UpdateDocumentMutation::Checkpoint => {
                return Ok(None);
            }
            UpdateDocumentMutation::ReplaceRoCrate { .. } => {}
            UpdateDocumentMutation::UpsertDataEntity { jsonld }
            | UpdateDocumentMutation::UpsertContextualEntity { jsonld }
            | UpdateDocumentMutation::ReplaceDataEntity { jsonld } => {
                validate_entity_jsonld(jsonld)?;
            }
            UpdateDocumentMutation::RemoveDataEntity { id } if id.trim().is_empty() => {
                return Err(MetadataError::InvalidInput(
                    "a removal names the entity's @id".to_string(),
                ));
            }
            UpdateDocumentMutation::RemoveDataEntity { .. } => {}
        }
        let Some(actor) = self.actor.as_ref() else {
            return Err(MetadataError::Backend(
                "metadata actor is missing before planning".to_string(),
            ));
        };
        Ok(Some(MetadataEffect::PlanBatch {
            graph_iri: record.graph_iri.clone(),
            actor: actor.actor,
            counter: actor.counter,
            source: batch_source(&self.config.mutation)
                .ok_or_else(|| MetadataError::Backend("a checkpoint plans no batch".to_string()))?,
        }))
    }

    fn record(&self) -> Result<&MetadataRegistryRecord, UpdateDocumentError> {
        self.record
            .as_ref()
            .ok_or(UpdateDocumentError::DocumentNotFound)
    }

    /// Whether the mutation plans against this node's actor; a device batch and a checkpoint
    /// do not.
    fn plans_with_actor(&self) -> bool {
        !matches!(
            self.config.mutation,
            UpdateDocumentMutation::ApplyBatch { .. } | UpdateDocumentMutation::Checkpoint
        )
    }

    fn read_record(&mut self) -> UpdateTurn {
        self.stage = UpdateStage::Record;
        let key = metadata_registry_key(self.config.group_id, self.config.document_id);
        let mut read = vec![(METADATA_INDEX_KEYSPACE, key)];
        read.extend(self.logged.map(|(document_id, last)| {
            let marker = pending_projection_key(document_id, last);
            (PENDING_PROJECTION_KEYSPACE, marker)
        }));
        Ok(Next::Call(IoCall::Read(read)))
    }

    fn record_read(&mut self, result: IoResult) -> UpdateTurn {
        let mut values = result.values()?.into_iter();
        let bytes = (values.next().flatten()).ok_or(UpdateDocumentError::DocumentNotFound)?;
        let record: MetadataRegistryRecord =
            postcard::from_bytes(&bytes).map_err(ConversionError::from)?;
        if let Some((_, last)) = self.logged {
            // An event that this node holds back must not pass its time on to this change.
            let is_held = values.next().flatten().is_some();
            if is_held && last > record.last_event_id {
                return Err(UpdateDocumentError::GraphPending { expected: last });
            }
            self.follow(last)?;
        }
        let mut reads = vec![(
            REALM_CONFIG_KEYSPACE,
            ByteView::from(*record.realm_id.as_bytes()),
        )];
        if self.plans_with_actor() {
            reads.push((
                METADATA_ACTOR_KEYSPACE,
                metadata_actor_key(self.config.document_id),
            ));
        }
        self.record = Some(record);
        self.stage = UpdateStage::Config;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn config_read(&mut self, result: IoResult) -> UpdateTurn {
        let mut values = result.values()?.into_iter();
        if let Some(bytes) = values.next().flatten() {
            self.realm_config = Some(RealmConfigDocument::from_bytes(&bytes)?);
        }
        self.follow(self.record()?.last_event_id)?;
        if let UpdateDocumentMutation::Checkpoint = self.config.mutation {
            let graph_iri = self.record()?.graph_iri.clone();
            self.stage = UpdateStage::Snapshot;
            let snapshot = MetadataEffect::GraphSnapshot { graph_iri };
            return Ok(Next::Call(metadata_call(snapshot)));
        }
        if !self.plans_with_actor() {
            return self.commit();
        }
        self.take_actor(values.next().flatten())
    }

    /// Raises the event id above `last`, as a document's events apply in id order. It keeps the
    /// random part of this run, so holders with a clock behind `last` never make the same id.
    fn follow(&mut self, last: Ulid) -> Result<(), UpdateDocumentError> {
        if self.event_id <= last {
            let next_ms = last.timestamp_ms() + 1;
            if next_ms >> Ulid::TIME_BITS != 0 {
                return Err(UpdateDocumentError::RawLimit);
            }
            self.event_id = self.ids.mint(next_ms);
        }
        Ok(())
    }

    /// Takes this node's next dot for the document. The event id is raised above the
    /// node's previous one, so materialization applies the actor's dots in order.
    fn take_actor(&mut self, value: Option<Value>) -> UpdateTurn {
        let current = value
            .as_deref()
            .map(postcard::from_bytes::<MetadataActor>)
            .transpose()
            .map_err(ConversionError::from)?;
        if let Some(current) = &current {
            self.follow(current.last_event_id)?;
        }
        self.actor = MetadataActor::next(
            current.as_ref(),
            self.config.document_id,
            self.config.actor.node_id,
            self.event_id,
        );
        if self.actor.is_none() {
            return Err(UpdateDocumentError::RawLimit);
        }
        let record = self.record()?.clone();
        match self.plan_batch_effect(&record)? {
            Some(effect) => {
                self.stage = UpdateStage::Plan;
                Ok(Next::Call(metadata_call(effect)))
            }
            None => self.commit(),
        }
    }

    /// Keeps graph state small enough that the checkpoint fits a fresh window.
    fn snapshot_taken(&mut self, result: IoResult) -> UpdateTurn {
        match result.event()? {
            Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) => {
                let fits = postcard::experimental::serialized_size(&snapshot)
                    .is_ok_and(|size| size as u64 <= RAW_BYTES_LIMIT / 4);
                self.snapshot = Some(fits.then_some(snapshot));
                self.commit()
            }
            Event::Metadata(MetadataEvent::Error { error, .. }) => Err(error.into()),
            other => Err(unexpected("the checkpoint graph state", &other)),
        }
    }

    fn batch_planned(&mut self, result: IoResult) -> UpdateTurn {
        match result.event()? {
            Event::Metadata(MetadataEvent::BatchPlanned { batch, .. }) => {
                if let Some(expected) = &self.expected_graph
                    && aruna_core::metadata::graph_version(&batch.base_clock) != *expected
                {
                    return Err(UpdateDocumentError::GraphChanged);
                }
                self.planned_batch = Some(batch);
                self.commit()
            }
            Event::Metadata(MetadataEvent::Error { error, .. }) => Err(error.into()),
            other => Err(unexpected("the metadata batch plan", &other)),
        }
    }

    /// Hands the planned change to the transactional commit.
    fn commit(&mut self) -> UpdateTurn {
        let commit = self.commit_operation()?;
        self.stage = UpdateStage::Commit;
        Ok(Next::Call(IoCall::child(commit)))
    }

    /// The transactional commit of the planned change, after the Profile path rule.
    fn commit_operation(&mut self) -> Result<UpdateCommitOperation, UpdateDocumentError> {
        if let (Some(record), Some(batch)) = (&self.record, &self.planned_batch) {
            profile_path_rule(&record.document_path, || batch_adds_profile(batch))?;
        }
        Ok(UpdateCommitOperation {
            config: self.config.clone(),
            event_id: self.event_id,
            stored: None,
            update_event: None,
            planned_batch: self.planned_batch.take(),
            actor: self.actor.take(),
            snapshot: self.snapshot.take(),
            realm_config: self.realm_config.take(),
            route_profile_status: self.route_profile_status.take(),
            message: self.message.clone(),
            raw_budget: None,
            accepted_create: None,
            window: None,
            opening: None,
            fenced: Vec::new(),
            stage: CommitStage::Registry,
            now_ms: 0,
        })
    }

    /// After the commit: wake the materialization queue and the sync outbox drain. Their
    /// durable rows cover a failed wake.
    fn committed(&mut self, result: IoResult) -> UpdateTurn {
        let record = result.child::<MetadataRegistryRecord, UpdateDocumentError>()??;
        Ok(Next::Then {
            output: record,
            calls: vec![
                IoCall::Effect(Box::new(schedule_materialization())),
                IoCall::Effect(Box::new(schedule_drain_effect())),
            ],
        })
    }
}

/// Writes one planned update in a single write transaction, behind the bucket fences and this
/// node's raw budget, and answers with the updated registry row.
#[derive(Debug, PartialEq)]
pub struct UpdateCommitOperation {
    config: UpdateDocumentConfig,
    event_id: Ulid,
    /// The registry row the update replaces.
    stored: Option<MetadataRegistryRecord>,
    update_event: Option<MetadataEventRecord>,
    planned_batch: Option<MetadataBatch>,
    actor: Option<MetadataActor>,
    snapshot: Option<Option<Box<GraphReplicaSnapshot>>>,
    realm_config: Option<RealmConfigDocument>,
    route_profile_status: Option<ProfileValidationStatus>,
    message: Option<String>,
    raw_budget: Option<RawOriginBudget>,
    accepted_create: Option<MetadataEventRecord>,
    /// The latest checkpoint; raw budgets count events from it on.
    window: Option<Ulid>,
    /// That checkpoint's event, which sets the window's quota.
    opening: Option<MetadataEventRecord>,
    /// Buckets this update publishes onto and the activation generation each
    /// resolved at, read as a fence inside the write transaction.
    fenced: Vec<(PlacementRef, u64)>,
    stage: CommitStage,
    now_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum CommitStage {
    /// Re-reading the registry row inside the transaction.
    Registry,
    /// Reading the newest event of a document, for a change that names no visibility.
    Newest,
    /// Reading whether the public event that a closed document has is built.
    Opening(Ulid),
    /// Reading the latest checkpoint, which opens the current history window.
    Window,
    /// Reading this node's budget, the accepted create, the fences and the window's opening.
    Sidecars,
    /// Reading the history window's event sizes.
    History,
    /// Writing the event, its projection work and the sidecars.
    Write,
}

impl Operation for UpdateCommitOperation {
    type Output = MetadataRegistryRecord;
    type Error = UpdateDocumentError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> CommitTurn {
        let key = metadata_registry_key(self.config.group_id, self.config.document_id);
        let read = vec![(METADATA_INDEX_KEYSPACE, key)];
        Ok(Next::Call(IoCall::Read(read)))
    }

    fn next(&mut self, result: IoResult) -> CommitTurn {
        match self.stage {
            CommitStage::Registry => self.registry_read(result),
            CommitStage::Newest => self.newest_read(result),
            CommitStage::Opening(event_id) => self.opening_read(result, event_id),
            CommitStage::Window => self.window_read(result),
            CommitStage::Sidecars => self.sidecars_read(result),
            CommitStage::History => self.history_read(result),
            CommitStage::Write => {
                result.done()?;
                Ok(Next::Done(self.update_event()?.record.clone()))
            }
        }
    }
}

impl UpdateCommitOperation {
    fn updated_record(&self, mut record: MetadataRegistryRecord) -> MetadataRegistryRecord {
        // Readers take the newest record by time and the newest graph by event id, so the time is
        // that of the event and never below the time of the record before.
        record.updated_at_ms = (record.updated_at_ms).max(self.event_id.timestamp_ms());
        record
    }

    fn update_event_payload(&self) -> Result<MetadataEventPayload, UpdateDocumentError> {
        if let UpdateDocumentMutation::Checkpoint = self.config.mutation {
            let Some(snapshot) = self.snapshot.clone() else {
                return Err(MetadataError::Backend(
                    "checkpoint graph state is missing before commit".to_string(),
                )
                .into());
            };
            // The graph of a closed document stays here, also while an opening is still built.
            let open = self.stored.as_ref().is_some_and(|stored| stored.public);
            let snapshot = snapshot.filter(|_| open);
            return Ok(MetadataEventPayload::Checkpoint { snapshot });
        }
        let (Some(batch), Some(authored)) = (
            self.planned_batch.clone(),
            batch_source(&self.config.mutation),
        ) else {
            return Err(MetadataError::Backend(
                "metadata batch is missing before update commit".to_string(),
            )
            .into());
        };
        Ok(MetadataEventPayload::ApplyBatch { batch, authored })
    }

    fn update_event_record(
        &self,
        record: &MetadataRegistryRecord,
    ) -> Result<MetadataEventRecord, UpdateDocumentError> {
        let mut record = record.clone();
        record.last_event_id = self.event_id;
        let occurred_at_ms = record.updated_at_ms;
        Ok(MetadataEventRecord {
            event_id: self.event_id,
            record,
            user_id: self.config.actor.user_id,
            node_id: self.config.actor.node_id,
            payload: self.update_event_payload()?,
            occurred_at_ms,
        })
    }

    fn update_event(&self) -> Result<&MetadataEventRecord, UpdateDocumentError> {
        self.update_event.as_ref().ok_or_else(|| {
            MetadataError::Backend("the update event is missing before commit".to_string()).into()
        })
    }

    fn audit_record(&self, event: &MetadataEventRecord) -> MetadataAuditRecord {
        MetadataAuditRecord {
            realm_id: event.record.realm_id,
            group_id: event.record.group_id,
            document_id: event.record.document_id,
            graph_iri: event.record.graph_iri.clone(),
            user_id: self.config.actor.user_id,
            node_id: self.config.actor.node_id,
            operation: event.payload.audit_operation(),
            occurred_at_ms: event.occurred_at_ms,
            details: Some(audit_details(
                event.payload.materialization_kind(),
                self.message.as_deref(),
            )),
        }
    }

    /// The buckets this update publishes onto and the generation each resolves
    /// at. Empty before the realm's first candidate map, where no activation
    /// exists and no transition can be in flight.
    fn fenced_buckets(&self, record: &MetadataRegistryRecord) -> Vec<(PlacementRef, u64)> {
        let Some(config) = self.realm_config.as_ref() else {
            return Vec::new();
        };
        [
            record.placement,
            aruna_core::placement::registry_placement(config, record),
        ]
        .into_iter()
        .filter_map(|placement| {
            let generation = aruna_core::placement::fence::write_generation(config, &placement)?;
            Some((placement, generation))
        })
        .collect()
    }

    fn generation_of(&self, placement: &PlacementRef) -> u64 {
        self.fenced
            .iter()
            .find(|(bucket, _)| bucket == placement)
            .map_or(0, |(_, generation)| *generation)
    }

    fn update_rows(
        &self,
        next_raw_budget: &RawOriginBudget,
    ) -> Result<Vec<(&'static str, Key, Value)>, UpdateDocumentError> {
        let event = self.update_event()?;
        let now = self.now_ms;
        let audit = self.audit_record(event);
        // Updating an existing document is a mutation, not an origin write, so it
        // never mints the lifecycle sync topic genesis.
        let message = self.message.as_deref();
        let lifecycle_outbox =
            create_outbox_record(event, message, self.realm_config.as_ref(), false)
                .fenced_at(self.generation_of(&event.record.placement));
        let outbox = (!event.record.holder_node_ids.is_empty()).then_some(&lifecycle_outbox);
        let status = MaterializationStatusRecord::pending(event, now);
        let job = MetadataMaterializationRecord::new(event, now);
        let record = event_record(self.stored.as_ref(), event);
        let mut writes = event_projection_entries(event, &record, &audit, outbox, &status, &job)?;
        // Refresh the everywhere-bound registry row so non-holders see the new
        // revision, not just the bucket's holders.
        if let Some(registry_outbox) =
            registry_outbox_record(event, self.realm_config.as_ref(), false).map(|record| {
                let generation = self.generation_of(&record.placement);
                record.fenced_at(generation)
            })
        {
            writes.push(outbox_write_entry(&registry_outbox).map_err(ConversionError::from)?);
        }
        if let Some(message) = message {
            writes.push(commit_message_entry(event, message)?);
        }
        let lifecycle = MetadataLifecycleRecord::for_event(event.clone(), self.message.clone());
        writes.push(document_lifecycle_entry(&lifecycle)?);
        // The accepting node journals a content change for plugins in its commit batch.
        if let Some(updated) = SourceEvent::from_metadata(event, now)
            && updated.kind == SourceKind::DatasetUpdated
        {
            writes.extend(journal_entries(&updated)?);
        }
        if outbox.is_none() {
            let aruna_core::document::DocumentOutboxEvent::Upsert { change, .. } =
                lifecycle_outbox.event
            else {
                unreachable!("metadata lifecycle update outbox must be an upsert");
            };
            writes.push(sync_revision_entry(&lifecycle_outbox.target, &change)?);
        }
        writes.push(raw_budget_entry(next_raw_budget)?);
        if let Some(actor) = &self.actor {
            writes.push(metadata_actor_entry(actor)?);
        }
        let Some(mut profile_status) = self.route_profile_status.clone() else {
            return Err(MetadataError::Backend(
                "profile validation status is missing before update commit".to_string(),
            )
            .into());
        };
        profile_status.document_id = event.record.document_id;
        profile_status.dataset_revision = event.event_id;
        stamp_unprofiled(&mut profile_status, self.now_ms);
        // The merged render is only known once the batch materializes, so the
        // accepted status carries no digest to be fresh against yet.
        profile_status.dataset_digest = None;
        writes.push(profile_validation_entry(&profile_status)?);
        Ok(writes)
    }

    fn origin_quota(
        &self,
        event: &MetadataEventRecord,
    ) -> Result<RawOriginBudget, UpdateDocumentError> {
        if event.record.document_id != self.config.document_id
            || event.record.establishing_event_id != event.event_id
            || event.record.last_event_id != event.event_id
            || !matches!(
                event.payload,
                MetadataEventPayload::Scaffold { .. } | MetadataEventPayload::RoCrate { .. }
            )
        {
            return Err(UpdateDocumentError::RawLimit);
        }
        let mut origins = event.record.holder_node_ids.clone();
        if origins.is_empty() {
            return Err(UpdateDocumentError::RawLimit);
        }
        let original = origins.clone();
        sort_node_ids(&mut origins);
        if origins != original {
            return Err(UpdateDocumentError::RawLimit);
        }
        let encoded_bytes = postcard::experimental::serialized_size(event)
            .map_err(|_| UpdateDocumentError::RawLimit)
            .and_then(|size| u64::try_from(size).map_err(|_| UpdateDocumentError::RawLimit))?;
        raw_quotas(
            event.record.document_id,
            &origins,
            event.node_id,
            encoded_bytes,
        )
        .and_then(|budgets| {
            budgets
                .into_iter()
                .find(|budget| budget.node_id == self.config.actor.node_id)
        })
        .ok_or(UpdateDocumentError::RawLimit)
    }

    /// A checkpoint splits the create's origins' quotas anew, like a create does.
    fn window_quota(
        &self,
        checkpoint: &MetadataEventRecord,
    ) -> Result<RawOriginBudget, UpdateDocumentError> {
        let Some(create) = self.accepted_create.as_ref() else {
            return Err(UpdateDocumentError::RawLimit);
        };
        if checkpoint.record.document_id != self.config.document_id
            || !matches!(checkpoint.payload, MetadataEventPayload::Checkpoint { .. })
        {
            return Err(UpdateDocumentError::RawLimit);
        }
        let encoded_bytes = postcard::experimental::serialized_size(checkpoint)
            .map_err(|_| UpdateDocumentError::RawLimit)
            .and_then(|size| u64::try_from(size).map_err(|_| UpdateDocumentError::RawLimit))?;
        raw_quotas(
            checkpoint.record.document_id,
            &create.record.holder_node_ids,
            checkpoint.node_id,
            encoded_bytes,
        )
        .and_then(|budgets| {
            budgets
                .into_iter()
                .find(|budget| budget.node_id == self.config.actor.node_id)
        })
        .ok_or(UpdateDocumentError::RawLimit)
    }

    fn valid_budget(&self, budget: &RawOriginBudget, quota: &RawOriginBudget) -> bool {
        budget.document_id == self.config.document_id
            && budget.node_id == self.config.actor.node_id
            && budget.event_limit == quota.event_limit
            && budget.byte_limit == quota.byte_limit
            && budget.events >= quota.events
            && budget.encoded_bytes >= quota.encoded_bytes
            && budget.events <= budget.event_limit
            && budget.encoded_bytes <= budget.byte_limit
    }

    fn history_budget(
        &self,
        values: &[(ByteView, ByteView)],
        next_start_after: Option<&ByteView>,
    ) -> Result<(RawOriginBudget, usize, u64), UpdateDocumentError> {
        if values.len() > RAW_EVENT_LIMIT || next_start_after.is_some() {
            return Err(UpdateDocumentError::RawLimit);
        }
        let Some(create) = self.accepted_create.as_ref() else {
            return Err(UpdateDocumentError::RawLimit);
        };
        // A window opens at its checkpoint, which then stands in for the create.
        let opening = match self.window {
            Some(checkpoint) => {
                let opening = self.opening.as_ref().ok_or(UpdateDocumentError::RawLimit)?;
                let first = values
                    .first()
                    .and_then(|(key, _)| key.get(16..32))
                    .and_then(|bytes| <[u8; 16]>::try_from(bytes).ok())
                    .map(Ulid::from_bytes);
                if opening.event_id != checkpoint || first != Some(checkpoint) {
                    return Err(UpdateDocumentError::RawLimit);
                }
                opening
            }
            None => create,
        };
        let quota = match self.window {
            Some(_) => self.window_quota(opening)?,
            None => self.origin_quota(create)?,
        };
        let prefix = event_log_prefix(self.config.document_id);
        let mut events = 0u32;
        let mut encoded_bytes = 0u64;
        let mut total_bytes = 0u64;
        let mut saw_create = false;
        for (key, value) in values {
            let size: aruna_core::metadata::EventSize =
                postcard::from_bytes(value).map_err(|_| UpdateDocumentError::RawLimit)?;
            if key.len() != 32 || !key.starts_with(&prefix) {
                return Err(UpdateDocumentError::RawLimit);
            }
            total_bytes = total_bytes
                .checked_add(size.bytes)
                .ok_or(UpdateDocumentError::RawLimit)?;
            if total_bytes > RAW_BYTES_LIMIT {
                return Err(UpdateDocumentError::RawLimit);
            }
            if key.get(16..32) == Some(opening.event_id.to_bytes().as_slice()) {
                saw_create = true;
            }
            if size.node_id == self.config.actor.node_id {
                events = events.checked_add(1).ok_or(UpdateDocumentError::RawLimit)?;
                encoded_bytes = encoded_bytes
                    .checked_add(size.bytes)
                    .ok_or(UpdateDocumentError::RawLimit)?;
            }
        }
        if !saw_create || events > quota.event_limit || encoded_bytes > quota.byte_limit {
            return Err(UpdateDocumentError::RawLimit);
        }
        Ok((
            RawOriginBudget {
                document_id: quota.document_id,
                node_id: quota.node_id,
                event_limit: quota.event_limit,
                byte_limit: quota.byte_limit,
                events,
                encoded_bytes,
            },
            values.len(),
            total_bytes,
        ))
    }

    fn check_raw_budget(
        &self,
        history_events: usize,
        history_bytes: u64,
        quota: &RawOriginBudget,
    ) -> Result<RawOriginBudget, UpdateDocumentError> {
        let event = self.update_event()?;
        if history_events >= RAW_EVENT_LIMIT {
            return Err(UpdateDocumentError::RawLimit);
        }
        let Some(budget) = self.raw_budget.as_ref() else {
            return Err(UpdateDocumentError::RawLimit);
        };
        if !self.valid_budget(budget, quota) || budget.events >= budget.event_limit {
            return Err(UpdateDocumentError::RawLimit);
        }
        let event_bytes =
            postcard::experimental::serialized_size(event).map_err(ConversionError::from)?;
        let event_bytes = u64::try_from(event_bytes).map_err(|_| UpdateDocumentError::RawLimit)?;
        if history_bytes
            .checked_add(event_bytes)
            .is_none_or(|bytes| bytes > RAW_BYTES_LIMIT)
        {
            return Err(UpdateDocumentError::RawLimit);
        }
        let encoded_bytes = budget
            .encoded_bytes
            .checked_add(event_bytes)
            .ok_or(UpdateDocumentError::RawLimit)?;
        if encoded_bytes > budget.byte_limit {
            return Err(UpdateDocumentError::RawLimit);
        }
        Ok(RawOriginBudget {
            document_id: budget.document_id,
            node_id: budget.node_id,
            event_limit: budget.event_limit,
            byte_limit: budget.byte_limit,
            events: budget
                .events
                .checked_add(1)
                .ok_or(UpdateDocumentError::RawLimit)?,
            encoded_bytes,
        })
    }
    fn registry_read(&mut self, result: IoResult) -> CommitTurn {
        let bytes = result
            .value()?
            .ok_or(UpdateDocumentError::DocumentNotFound)?;
        let record: MetadataRegistryRecord =
            postcard::from_bytes(&bytes).map_err(ConversionError::from)?;
        self.stored = Some(record);
        if let Some(public) = self.config.public {
            return self.open_window(public);
        }
        // The row may hold back readers until its graph is there, or lack a change logged already.
        self.stage = CommitStage::Newest;
        let last = StorageEffect::Last {
            key_space: EVENT_LOG_KEYSPACE,
            prefix: Some(event_log_prefix(self.config.document_id)),
            txn_id: None,
        };
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(last)))))
    }

    fn newest_read(&mut self, result: IoResult) -> CommitTurn {
        let (rows, _) = result.page()?;
        let newest = (rows.first())
            .map(|(_, event)| postcard::from_bytes::<MetadataEventRecord>(event))
            .transpose()
            .map_err(ConversionError::from)?;
        let stored = (self.stored.as_ref()).ok_or(UpdateDocumentError::DocumentNotFound)?;
        let known = newest.filter(|event| event.record.freshness() >= stored.freshness());
        let public = stored.public;
        let Some(event) = known else {
            return self.open_window(public);
        };
        if public || !event.record.public {
            return self.open_window(public && !event.closes());
        }
        // Until the change that may open the document is built, the graph shows the content before
        // it. Only the checkpoint within that build is planned on its graph, and it opens nothing.
        let checkpoint = matches!(self.config.mutation, UpdateDocumentMutation::Checkpoint);
        if checkpoint && self.config.expected_revision == Some(event.event_id) {
            return self.open_window(true);
        }
        self.stage = CommitStage::Opening(event.event_id);
        let status = materialization_status_key(self.config.document_id);
        Ok(Next::Call(read_row(
            MATERIALIZATION_STATUS_KEYSPACE,
            status,
        )))
    }

    /// A public change that is built and left the document closed did not know what closed it.
    fn opening_read(&mut self, result: IoResult, expected: Ulid) -> CommitTurn {
        let status = result.value()?.map(|value| postcard::from_bytes(&value));
        let status: Option<MaterializationStatusRecord> =
            status.transpose().map_err(ConversionError::from)?;
        let built = status.is_some_and(|status| {
            status.event_id == expected && status.state == MaterializationState::Materialized
        });
        if !built {
            return Err(UpdateDocumentError::GraphPending { expected });
        }
        self.open_window(false)
    }

    /// Prepares the event and reads the checkpoint that opens the document's history window.
    fn open_window(&mut self, public: bool) -> CommitTurn {
        let stored = (self.stored.as_ref()).ok_or(UpdateDocumentError::DocumentNotFound)?;
        let mut record = self.updated_record(stored.clone());
        record.public = public;
        self.update_event = Some(self.update_event_record(&record)?);
        self.fenced = self.fenced_buckets(&record);
        self.stage = CommitStage::Window;
        let last = StorageEffect::Last {
            key_space: METADATA_CHECKPOINT_KEYSPACE,
            prefix: Some(event_log_prefix(self.config.document_id)),
            txn_id: None,
        };
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(last)))))
    }

    fn window_read(&mut self, result: IoResult) -> CommitTurn {
        let (values, _) = result.page()?;
        self.window = match values.first() {
            Some((key, _)) => Some(
                key.get(16..32)
                    .and_then(|bytes| <[u8; 16]>::try_from(bytes).ok())
                    .map(Ulid::from_bytes)
                    .ok_or(UpdateDocumentError::RawLimit)?,
            ),
            None => None,
        };
        let realm_id = self.update_event()?.record.realm_id;
        let mut reads = vec![
            (
                RAW_BUDGET_KEYSPACE,
                raw_budget_key(self.config.document_id, self.config.actor.node_id),
            ),
            (
                CREATE_ACCEPTANCE_KEYSPACE,
                create_acceptance_key(self.config.document_id),
            ),
        ];
        // The fence joins this transaction's read set, so a
        // departing holder's close conflicts an uncommitted write.
        reads.extend(
            self.fenced.iter().map(|(placement, _)| {
                aruna_core::placement::fence::fence_read(&realm_id, placement)
            }),
        );
        reads.extend(self.window.map(|checkpoint| {
            (
                EVENT_LOG_KEYSPACE,
                event_log_key(self.config.document_id, checkpoint),
            )
        }));
        self.stage = CommitStage::Sidecars;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// Checks the fences, the accepted create and this node's budget row.
    fn sidecars_read(&mut self, result: IoResult) -> CommitTurn {
        let values = result.values()?;
        let [raw_budget, accepted_create, rest @ ..] = values.as_slice() else {
            return Err(UpdateDocumentError::Io(IoError::Unexpected {
                expected: "the raw sidecar values",
                got: "fewer values",
            }));
        };
        let (fences, opening) = match self.window {
            Some(_) => match rest.split_last() {
                Some((opening, fences)) => (fences, opening.clone()),
                None => return Err(UpdateDocumentError::RawLimit),
            },
            None => (rest, None),
        };
        if self.window.is_some() {
            self.opening = match opening
                .as_deref()
                .map(postcard::from_bytes::<MetadataEventRecord>)
            {
                Some(Ok(checkpoint)) => Some(checkpoint),
                _ => return Err(UpdateDocumentError::RawLimit),
            };
        }
        if fences.len() != self.fenced.len() {
            return Err(UpdateDocumentError::Io(IoError::Unexpected {
                expected: "one fence value per fenced bucket",
                got: "another count of fence values",
            }));
        }
        let admitted = self
            .fenced
            .iter()
            .zip(fences)
            .all(|((_, generation), value)| {
                aruna_core::placement::fence::admits(value.as_ref(), *generation)
            });
        if !admitted {
            return Err(UpdateDocumentError::PlacementFenced);
        }
        let create: MetadataEventRecord = accepted_create
            .as_deref()
            .and_then(|value| postcard::from_bytes(value).ok())
            .ok_or(UpdateDocumentError::RawLimit)?;
        let quota = self.origin_quota(&create)?;
        self.accepted_create = Some(create);
        self.raw_budget = raw_budget
            .as_deref()
            .map(postcard::from_bytes::<RawOriginBudget>)
            .transpose()
            .map_err(|_| UpdateDocumentError::RawLimit)?;
        // Within a checkpoint window the log recount replaces the stored row.
        if self.window.is_some() {
            self.raw_budget = None;
        } else if self
            .raw_budget
            .as_ref()
            .is_some_and(|budget| !self.valid_budget(budget, &quota))
        {
            return Err(UpdateDocumentError::RawLimit);
        }
        let start = self
            .window
            .map(|checkpoint| IterStart::At(event_log_key(self.config.document_id, checkpoint)));
        self.stage = CommitStage::History;
        // Size rows stand in for the events, so the budget never decodes the history.
        let sizes = StorageEffect::Iter {
            key_space: EVENT_SIZE_KEYSPACE,
            prefix: Some(event_log_prefix(self.config.document_id)),
            start,
            limit: RAW_EVENT_LIMIT,
            txn_id: None,
        };
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(sizes)))))
    }

    /// Counts the window's history against the budget and writes the update.
    fn history_read(&mut self, result: IoResult) -> CommitTurn {
        let (values, next_start_after) = result.page()?;
        let (reconstructed, history_events, history_bytes) =
            self.history_budget(&values, next_start_after.as_ref())?;
        // Log keys end in the event id, so the last one is the newest event.
        let logged = values
            .last()
            .and_then(|(key, _)| key.get(16..32))
            .and_then(|bytes| <[u8; 16]>::try_from(bytes).ok())
            .map_or(Ulid::nil(), Ulid::from_bytes);
        // An entry can arrive before its event, and a change has to follow that one as well.
        let current = (self.stored.as_ref()).map_or(logged, |row| logged.max(row.last_event_id));
        if let Some(expected) = self.config.expected_revision
            && expected != current
        {
            return Err(UpdateDocumentError::RevisionConflict { expected, current });
        }
        // What this holder does not have yet of a closed document, no change here can take back.
        if current > logged && self.stored.as_ref().is_some_and(|row| !row.public) {
            return Err(UpdateDocumentError::GraphPending { expected: current });
        }
        // A later event came since the change was planned, which then has to follow that one.
        if self.event_id <= current {
            return Err(IoError::Conflict.into());
        }
        let quota = RawOriginBudget {
            events: 0,
            encoded_bytes: 0,
            ..reconstructed.clone()
        };
        if self
            .raw_budget
            .as_ref()
            .is_some_and(|stored| stored != &reconstructed)
        {
            return Err(UpdateDocumentError::RawLimit);
        }
        self.raw_budget = Some(reconstructed);
        let next_raw_budget = match self.config.mutation {
            // The checkpoint is the first event of the window it opens.
            UpdateDocumentMutation::Checkpoint => {
                let checkpoint = self.update_event()?;
                let bytes = postcard::experimental::serialized_size(checkpoint)
                    .map_err(|_| UpdateDocumentError::RawLimit)? as u64;
                RawOriginBudget {
                    events: 1,
                    encoded_bytes: bytes,
                    ..self.window_quota(checkpoint)?
                }
            }
            _ => self.check_raw_budget(history_events, history_bytes, &quota)?,
        };
        let writes = self.update_rows(&next_raw_budget)?;
        self.stage = CommitStage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

/// The batch source a mutation plans from; a checkpoint plans none.
fn batch_source(mutation: &UpdateDocumentMutation) -> Option<MetadataBatchSource> {
    match mutation {
        UpdateDocumentMutation::ReplaceRoCrate { jsonld } => {
            Some(MetadataBatchSource::ReplaceRoCrate {
                jsonld: jsonld.clone(),
            })
        }
        UpdateDocumentMutation::UpsertDataEntity { jsonld } => {
            Some(MetadataBatchSource::UpsertDataEntity {
                jsonld: jsonld.clone(),
            })
        }
        UpdateDocumentMutation::UpsertContextualEntity { jsonld } => {
            Some(MetadataBatchSource::UpsertContextualEntity {
                jsonld: jsonld.clone(),
            })
        }
        UpdateDocumentMutation::ReplaceDataEntity { jsonld } => {
            Some(MetadataBatchSource::ReplaceDataEntity {
                jsonld: jsonld.clone(),
            })
        }
        UpdateDocumentMutation::RemoveDataEntity { id } => {
            Some(MetadataBatchSource::RemoveDataEntity { id: id.clone() })
        }
        UpdateDocumentMutation::ApplyBatch { authored, .. } => Some(authored.clone()),
        UpdateDocumentMutation::Checkpoint => None,
    }
}

fn unexpected(expected: &'static str, event: &Event) -> UpdateDocumentError {
    UpdateDocumentError::Io(IoError::Unexpected {
        expected,
        got: event.label(),
    })
}

fn validate_entity_jsonld(jsonld: &str) -> Result<(), MetadataError> {
    let value: serde_json::Value = serde_json::from_str(jsonld)
        .map_err(|error| MetadataError::InvalidInput(error.to_string()))?;
    let object = value.as_object().ok_or_else(|| {
        MetadataError::InvalidInput("entity payload must be a JSON object".to_string())
    })?;
    if object.contains_key("@graph") || object.contains_key("graph") {
        return Err(MetadataError::InvalidInput(
            "entity payload must not contain `@graph`; send a single JSON-LD entity object"
                .to_string(),
        ));
    }
    let has_id = object
        .get("@id")
        .or_else(|| object.get("id"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|value| !value.trim().is_empty());
    if !has_id {
        return Err(MetadataError::InvalidInput(
            "entity payload must define string `@id`".to_string(),
        ));
    }
    let entity_type = object
        .get("@type")
        .or_else(|| object.get("type"))
        .ok_or_else(|| {
            MetadataError::InvalidInput("entity payload must define `@type`".to_string())
        })?;
    let has_type = match entity_type {
        serde_json::Value::String(value) => !value.trim().is_empty(),
        serde_json::Value::Array(values) => {
            !values.is_empty()
                && values
                    .iter()
                    .all(|value| value.as_str().is_some_and(|value| !value.trim().is_empty()))
        }
        _ => false,
    };
    if !has_type {
        return Err(MetadataError::InvalidInput(
            "entity `@type` must be a string or non-empty string array".to_string(),
        ));
    }
    let has_name = object
        .get("name")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|value| !value.trim().is_empty());
    if !has_name {
        return Err(MetadataError::InvalidInput(
            "entity payload must define string `name`".to_string(),
        ));
    }
    Ok(())
}

/// The audit details of an update: what it changed, and the commit message that names who
/// made it, such as a plugin with its install and run.
fn audit_details(kind: &str, message: Option<&str>) -> String {
    match message {
        Some(message) => format!("{kind}; {message}"),
        None => kind.to_string(),
    }
}

#[cfg(test)]
#[path = "document_update_tests.rs"]
mod call_tests;
