//! Creates a metadata document: mints its id, picks its placement and writes the registry row.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::id_mint::IdMint;
use aruna_core::metadata::api::CreateDocumentPayload;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::Effect;
use aruna_core::errors::StorageError;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, EVENT_LOG_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
};
use aruna_core::metadata::{
    GraphLifecycleRecord, MaterializationStatusRecord, MetadataCrateRequest, MetadataEffect,
    MetadataError, MetadataEvent, MetadataEventPayload, MetadataEventRecord, MetadataGraphPolicy,
    MetadataMaterializationRecord, MetadataRequestDurability, ProfileValidationStatus,
    RAW_BYTES_LIMIT, raw_quotas,
};
use aruna_core::operation::{AfterConflict, Operation, TransactionMode};
use aruna_core::storage_entries::{
    commit_message_entry, create_event_key, graph_lifecycle_key, logged_event_entries,
    metadata_document_key, profile_validation_entry,
};
use aruna_core::structs::execution::job::identity::RETENTION_MS;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{JobRecord, WorkspaceMode, pid_dedup_key};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::persistent_id::{MintPersistentSpec, PersistentIdMapping};
use aruna_core::structs::placement::binding_directory::BindingError;
use aruna_core::structs::placement::record::{
    DocumentClass, PlacementRef, PlacementScope, PlacementStrategy, shard_for_subject,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::clock_health::ClockHealthError;
use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};
use aruna_core::types::{GroupId, Key, Value};
use thiserror::Error;
use ulid::Ulid;

use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::id_mapping::{mapping_revision, mapping_route_for, transition_entries};
use crate::metadata::profile::rules::{
    CrateRoot, not_profiled_status, profile_path_rule, unprofiled_create,
};
use crate::metadata::repository::{
    audit_entry, create_materialization_entries, create_outbox_record, event_audit,
    schedule_materialization, schedule_projection,
};
use aruna_core::placement::fence::write_generation;
use aruna_core::placement::resolver::{
    PlacementResolutionContext, meta_bucket_subject, strategy_for_target,
};
use aruna_core::placement::{choose_origin_bucket, holds_placement, resolve_shard_holders};
use aruna_core::plugin_runs::{SourceEvent, audited_entries};
use aruna_core::storage_entries::create_projection_entries;
use aruna_ops_identity::sync::outbox::record::schedule_drain_effect;
use aruna_ops_identity::sync::shard_placement::sort_node_ids;

/// The largest time and the largest nonce of a structured id, both 48 bits wide.
const FIELD_MAX: u64 = (1 << 48) - 1;

#[derive(Debug, Clone, PartialEq)]
pub struct CreateDocumentConfig {
    pub actor: Actor,
    pub group_id: GroupId,
    pub document_id: Ulid,
    pub document_path: String,
    pub public: bool,
    pub payload: CreateDocumentPayload,
}

/// Result returned after a metadata create is durably accepted.
///
/// Graph materialization and replica convergence may still be pending.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateDocumentResult {
    /// Registry state accepted for the create event.
    pub record: MetadataRegistryRecord,
    /// Durable event id used by projection and replication workers.
    pub event_id: Ulid,
}

#[derive(Debug, Error, PartialEq)]
pub enum CreateDocumentError {
    #[error(transparent)]
    GroupWrite(#[from] aruna_core::structs::identity::group_delete::GroupWriteError),
    #[error(transparent)]
    StorageError(#[from] aruna_core::errors::StorageError),
    #[error(transparent)]
    ConversionError(#[from] aruna_core::errors::ConversionError),
    #[error(transparent)]
    MetadataError(#[from] MetadataError),
    #[error("document already exists")]
    DocumentAlreadyExists,
    /// The receiving node holds no bucket of the governing strategy, so it can
    /// never publish this document. The caller forwards the create to a holder.
    #[error("create-receiving node holds no bucket of the governing strategy")]
    HoldsNoBucket,
    /// The id's placement handle resolves to no binding, or no strategy/binding
    /// governs the create target. Fails closed rather than guessing a placement.
    #[error("placement_binding_unavailable: {0}")]
    PlacementBindingUnavailable(String),
    #[error(transparent)]
    PlacementBinding(#[from] BindingError),
    /// The structured-id generator refused to mint under a clock-health fault.
    #[error(transparent)]
    ClockHealth(#[from] aruna_core::structured_id::clock_health::ClockHealthError),
    #[error("metadata raw update budget exceeded")]
    RawLimit,
    #[error("topic announcement failed: {0}")]
    TopicAnnouncement(String),
    #[error("persistent id mapping bucket is closing; retry the create")]
    PlacementFenced,
    #[error(transparent)]
    Io(IoError),
}

// A storage failure keeps its own transience; a lost conflict is the conflict the retry reruns.
impl From<IoError> for CreateDocumentError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            other => Self::Io(other),
        }
    }
}

/// Validates metadata create input outside a transaction, then appends the durable create
/// event in a write child. Success means pipeline acceptance, not materialization or replication.
#[derive(Debug, PartialEq)]
pub struct CreateDocumentOperation {
    pub config: CreateDocumentConfig,
    skip_existing_check: bool,
    /// Set when a non-holder forwarded this create; the id was already minted at
    /// the origin with the blind-hash bucket, so this node keeps it unchanged.
    pub forwarded: bool,
    /// Set on a rerun after a lost conflict: it goes straight to the commit, whose fence read
    /// finds a concurrent identical create.
    conflict_recheck: bool,
    stage: CreateStage,
    pub route_profile_status: Option<ProfileValidationStatus>,
    /// The root of the crate; none for a scaffold and for a crate that cannot be read.
    root: Option<CrateRoot>,
    /// This node, whose own creates write the rows of their document in their commit.
    local_node: Option<NodeId>,
    /// The author's commit message for the ARC snapshot of this create.
    message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum CreateStage {
    /// Validating the crate against the graph.
    Validate,
    /// Checking that no registry row holds the id yet.
    Existing,
    /// Waiting for the write child.
    Commit,
}

type CreateTurn = Result<Next<CreateDocumentResult>, CreateDocumentError>;

impl Operation for CreateDocumentOperation {
    type Output = CreateDocumentResult;
    type Error = CreateDocumentError;

    fn first(&mut self) -> CreateTurn {
        if self.conflict_recheck {
            return self.commit();
        }
        let is_profile = self.root.as_ref().is_some_and(|root| root.is_profile);
        profile_path_rule(&self.config.document_path, || is_profile)?;
        let validation = self.graph_validation_effect();
        Ok(Next::Call(IoCall::Effect(Box::new(validation))))
    }

    fn next(&mut self, result: IoResult) -> CreateTurn {
        match self.stage {
            CreateStage::Validate => self.validated(result),
            CreateStage::Existing => self.existing_read(result),
            CreateStage::Commit => Ok(Next::Done(
                result.child::<CreateDocumentResult, CreateDocumentError>()??,
            )),
        }
    }

    fn on_conflict(&mut self, attempt: u32) -> AfterConflict<CreateDocumentResult> {
        self.conflict_recheck = true;
        AfterConflict::rerun_within(attempt, Self::conflict_retries())
    }
}

impl CreateDocumentOperation {
    pub fn new(config: CreateDocumentConfig) -> Self {
        let (root, tagged) = match &config.payload {
            CreateDocumentPayload::Scaffold { .. } => (None, false),
            CreateDocumentPayload::RoCrate { jsonld } => {
                let root = CrateRoot::read(jsonld).ok();
                let tagged = root.as_ref().is_none_or(|root| !root.tags.is_empty());
                (root, tagged)
            }
        };
        let route_profile_status = (!tagged).then(|| not_profiled_status(config.document_id));
        Self {
            config,
            skip_existing_check: false,
            forwarded: false,
            conflict_recheck: false,
            stage: CreateStage::Validate,
            route_profile_status,
            root,
            local_node: None,
            message: None,
        }
    }

    /// Runs the create on the node `local_node`.
    pub(super) fn on_node(mut self, local_node: Option<NodeId>) -> Self {
        self.local_node = local_node;
        self
    }

    pub fn new_generated_id(config: CreateDocumentConfig) -> Self {
        let mut operation = Self::new(config);
        operation.skip_existing_check = true;
        operation
    }

    /// A create a non-holder forwarded here. The document's bucket is its blind
    /// hash rather than this node's pick, so every holder the forwarder may try
    /// stamps the same bucket.
    pub fn new_forwarded(config: CreateDocumentConfig) -> Self {
        let mut operation = Self::new(config);
        operation.forwarded = true;
        operation
    }

    pub fn config(&self) -> &CreateDocumentConfig {
        &self.config
    }

    pub(super) fn root(&self) -> Option<&CrateRoot> {
        self.root.as_ref()
    }

    /// Records `message` as the commit message of this create's ARC snapshot.
    pub fn with_message(mut self, message: Option<String>) -> Self {
        self.message = message;
        self
    }

    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }

    /// A pristine operation with the same inputs, for a conflict retry.
    pub fn fresh_copy(&self) -> Self {
        Self {
            config: self.config.clone(),
            skip_existing_check: self.skip_existing_check,
            forwarded: self.forwarded,
            conflict_recheck: false,
            stage: CreateStage::Validate,
            route_profile_status: self.route_profile_status.clone(),
            root: self.root.clone(),
            local_node: self.local_node,
            message: self.message.clone(),
        }
    }

    pub fn create_event_payload(config: &CreateDocumentConfig) -> MetadataEventPayload {
        match &config.payload {
            CreateDocumentPayload::Scaffold {
                name,
                description,
                date_published,
                license,
            } => MetadataEventPayload::Scaffold {
                name: name.clone(),
                description: description.clone(),
                date_published: date_published.clone(),
                license: license.clone(),
            },
            CreateDocumentPayload::RoCrate { jsonld } => MetadataEventPayload::RoCrate {
                jsonld: jsonld.clone(),
            },
        }
    }

    fn graph_policy(&self) -> MetadataGraphPolicy {
        MetadataGraphPolicy {
            public: self.config.public,
            permission_paths: vec![permission_path(&self.config)],
        }
        .normalized()
    }

    fn graph_validation_effect(&self) -> Effect {
        let graph_iri = graph_iri(&self.config);
        let policy = self.graph_policy();
        match &self.config.payload {
            CreateDocumentPayload::Scaffold {
                name,
                description,
                date_published,
                license,
            } => Effect::Metadata(MetadataEffect::ValidateCreateCrate {
                request: Box::new(MetadataCrateRequest {
                    graph_iri,
                    name: name.clone(),
                    description: description.clone(),
                    date_published: date_published.clone(),
                    license: license.clone(),
                    policy,
                    durability: MetadataRequestDurability::WalAlreadyDurable,
                    deterministic_actor: None,
                }),
            }),
            CreateDocumentPayload::RoCrate { jsonld } => {
                Effect::Metadata(MetadataEffect::ValidateRoCrate {
                    request: aruna_core::metadata::ApplyRoCrateRequest {
                        graph_iri,
                        jsonld: jsonld.clone(),
                        policy,
                        durability: MetadataRequestDurability::WalAlreadyDurable,
                        deterministic_actor: None,
                    },
                })
            }
        }
    }

    fn validated(&mut self, result: IoResult) -> CreateTurn {
        match result.event()? {
            Event::Metadata(MetadataEvent::ValidationResult { .. }) if self.skip_existing_check => {
                self.commit()
            }
            Event::Metadata(MetadataEvent::ValidationResult { .. }) => {
                self.stage = CreateStage::Existing;
                let key = metadata_document_key(self.config.document_id);
                Ok(Next::Call(IoCall::Read(vec![(
                    DOCUMENT_INDEX_KEYSPACE,
                    key,
                )])))
            }
            Event::Metadata(MetadataEvent::Error { error, .. }) => Err(error.into()),
            other => Err(unexpected("metadata validation result", &other)),
        }
    }

    fn existing_read(&mut self, result: IoResult) -> CreateTurn {
        match result.value()? {
            Some(bytes) => {
                postcard::from_bytes::<MetadataRegistryRecord>(&bytes)
                    .map_err(aruna_core::errors::ConversionError::from)?;
                Err(CreateDocumentError::DocumentAlreadyExists)
            }
            None => self.commit(),
        }
    }

    /// Hands the validated create to the transactional commit.
    fn commit(&mut self) -> CreateTurn {
        self.stage = CreateStage::Commit;
        Ok(Next::Call(IoCall::child(self.commit_operation())))
    }

    fn commit_operation(&self) -> CreateCommitOperation {
        CreateCommitOperation {
            config: self.config.clone(),
            route_profile_status: self.route_profile_status.clone(),
            message: self.message.clone(),
            ids: IdMint::new(0),
            stage: CommitStage::Fence,
            writes_rows: self.local_node == Some(self.config.actor.node_id),
            pending: None,
            created: None,
            now_ms: 0,
        }
    }
}

/// The write transaction of a metadata create: reads its fences, resolves the placement from
/// the id and appends the create event with all its rows. A matching accepted create is replayed.
/// On its own node it leaves what the projection would, else a marker for the projection.
#[derive(Debug, PartialEq)]
pub struct CreateCommitOperation {
    config: CreateDocumentConfig,
    route_profile_status: Option<ProfileValidationStatus>,
    message: Option<String>,
    /// The fresh ids of this run.
    ids: IdMint,
    stage: CommitStage,
    /// Whether the rows of the document go into this commit.
    writes_rows: bool,
    pending: Option<Resolved>,
    created: Option<CreateDocumentResult>,
    now_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum CommitStage {
    /// Reading the accepted create, the realm config and the group fence.
    Fence,
    /// Reading the persistent id mapping's bucket fence.
    PidFence,
    /// Writing the create event and its rows.
    Write,
}

/// The persistent id mapping of a new document and the rows it brings.
type PidRows = (PersistentIdMapping, Vec<(&'static str, Key, Value)>);

/// The placement a create resolved, kept while its persistent id fence is read.
type Resolved = (RealmConfigDocument, PlacementRef, Vec<NodeId>);

type CommitTurn = Result<Next<CreateDocumentResult>, CreateDocumentError>;

impl Operation for CreateCommitOperation {
    type Output = CreateDocumentResult;
    type Error = CreateDocumentError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> CommitTurn {
        Ok(Next::Call(IoCall::Read(self.fence_reads())))
    }

    fn next(&mut self, result: IoResult) -> CommitTurn {
        match self.stage {
            CommitStage::Fence => self.fence_read(result),
            CommitStage::PidFence => self.pid_fence_read(result),
            CommitStage::Write => {
                result.done()?;
                let created = self.created.clone().ok_or(IoError::Unfinished)?;
                Ok(self.finished(created))
            }
        }
    }
}

impl CreateCommitOperation {
    fn holder_node_ids(
        &self,
        config: Option<&RealmConfigDocument>,
        placement: &PlacementRef,
    ) -> Result<Vec<NodeId>, CreateDocumentError> {
        let Some(config) = config else {
            return Err(CreateDocumentError::PlacementBindingUnavailable(
                "realm config unavailable".to_string(),
            ));
        };
        let mut holders = resolve_shard_holders(config, placement);
        sort_node_ids(&mut holders);
        if !holders.contains(&self.config.actor.node_id) {
            return Err(CreateDocumentError::HoldsNoBucket);
        }
        Ok(holders)
    }

    /// Resolves placement from the minted id, never from current path policy.
    /// Non-holders and unresolved bindings fail closed for routed handling.
    fn placement_from_id(
        &self,
        config: Option<&RealmConfigDocument>,
    ) -> Result<PlacementRef, CreateDocumentError> {
        let Some(config) = config else {
            return Err(CreateDocumentError::PlacementBindingUnavailable(
                "realm config unavailable".to_string(),
            ));
        };
        let placement = resolve_metadata_id(
            config,
            self.config.actor.realm_id,
            Some(self.config.group_id),
            self.config.document_id,
        )?;
        if !holds_placement(config, &placement, self.config.actor.node_id) {
            return Err(CreateDocumentError::HoldsNoBucket);
        }
        Ok(placement)
    }

    fn build_record(
        &self,
        holder_node_ids: Vec<NodeId>,
        placement: PlacementRef,
    ) -> MetadataRegistryRecord {
        let now = self.now_ms;
        MetadataRegistryRecord {
            realm_id: self.config.actor.realm_id,
            group_id: self.config.group_id,
            document_id: self.config.document_id,
            document_path: MetadataRegistryRecord::normalize_document_path(
                &self.config.document_path,
            ),
            graph_iri: graph_iri(&self.config),
            public: self.config.public,
            permission_path: permission_path(&self.config),
            placement,
            holder_node_ids,
            created_at_ms: now,
            updated_at_ms: now,
            establishing_event_id: Ulid::nil(),
            last_event_id: Ulid::nil(),
        }
    }

    fn create_event_record(&mut self, record: &MetadataRegistryRecord) -> MetadataEventRecord {
        let event_id = self.ids.mint(self.now_ms);
        let mut record = record.clone();
        record.establishing_event_id = event_id;
        record.last_event_id = event_id;
        let occurred_at_ms = record.created_at_ms;
        MetadataEventRecord {
            event_id,
            record,
            user_id: self.config.actor.user_id,
            node_id: self.config.actor.node_id,
            payload: CreateDocumentOperation::create_event_payload(&self.config),
            occurred_at_ms,
        }
    }

    /// The realm config joins the fence read set read-only: it is never written
    /// back, so concurrent creates stay conflict-free, while a real config change
    /// conflicts the commit and makes the retry re-choose its placement.
    fn fence_reads(&self) -> Vec<(&'static str, Key)> {
        let realm_target = DocumentTarget::RealmConfig {
            realm_id: self.config.actor.realm_id,
        };
        let mut reads = vec![
            (
                EVENT_LOG_KEYSPACE,
                create_event_key(self.config.document_id),
            ),
            (realm_target.storage_keyspace(), realm_target.storage_key()),
            aruna_ops_identity::groups::fence::group_fence_key(self.config.group_id),
        ];
        if self.writes_rows {
            let lifecycle = graph_lifecycle_key(&graph_iri(&self.config));
            let registry = metadata_document_key(self.config.document_id);
            reads.push((GRAPH_LIFECYCLE_KEYSPACE, lifecycle));
            reads.push((DOCUMENT_INDEX_KEYSPACE, registry));
        }
        reads
    }

    /// A deleted graph and a document the node knows already are left to the projection.
    fn is_new(rows: &[Option<Value>]) -> Result<bool, CreateDocumentError> {
        let [lifecycle, registry] = rows else {
            return Ok(false);
        };
        let lifecycle = (lifecycle.as_ref())
            .map(|bytes| postcard::from_bytes::<GraphLifecycleRecord>(bytes))
            .transpose()
            .map_err(aruna_core::errors::ConversionError::from)?;
        Ok(registry.is_none() && !lifecycle.is_some_and(|record| record.is_deleted()))
    }

    /// Wakes the drains that go on with the rows. The answer follows the news to the caches, so
    /// a list its caller asks for next holds the document.
    fn finished(&self, created: CreateDocumentResult) -> Next<CreateDocumentResult> {
        let mut calls = match self.writes_rows {
            true => vec![
                metadata_call(MetadataEffect::CacheRecords {
                    records: vec![created.record.clone()],
                    generation: None,
                }),
                IoCall::Effect(Box::new(schedule_drain_effect())),
            ],
            false => vec![IoCall::Effect(Box::new(schedule_projection(
                Duration::ZERO,
            )))],
        };
        calls.push(IoCall::Effect(Box::new(schedule_materialization())));
        Next::Then {
            output: created,
            calls,
        }
    }

    fn fence_read(&mut self, result: IoResult) -> CommitTurn {
        let mut values = result.values()?;
        let known = values.split_off(values.len().min(3));
        self.writes_rows = self.writes_rows && Self::is_new(&known)?;
        let [acceptance, realm_config, group_fence] =
            <[_; 3]>::try_from(values).map_err(|_| IoError::Unexpected {
                expected: "three create fence values",
                got: "another count of values",
            })?;
        aruna_core::structs::identity::group_delete::check_group_write(group_fence.as_deref())?;
        if let Some(bytes) = acceptance {
            let event: MetadataEventRecord =
                postcard::from_bytes(&bytes).map_err(aruna_core::errors::ConversionError::from)?;
            if !accepted_create_matches(&self.config, &event) {
                return Err(CreateDocumentError::DocumentAlreadyExists);
            }
            // This run writes nothing, and the event may still wait for its projection.
            self.writes_rows = false;
            return Ok(self.finished(CreateDocumentResult {
                record: event.record,
                event_id: event.event_id,
            }));
        }
        let Some(config_bytes) = realm_config else {
            return Err(CreateDocumentError::PlacementBindingUnavailable(
                "realm config unavailable".to_string(),
            ));
        };
        let config = RealmConfigDocument::from_bytes(&config_bytes)?;
        let placement = self.placement_from_id(Some(&config))?;
        let holders = self.holder_node_ids(Some(&config), &placement)?;
        self.ensure_pid_fence(config, placement, holders)
    }

    fn ensure_pid_fence(
        &mut self,
        realm_config: RealmConfigDocument,
        placement: PlacementRef,
        holders: Vec<NodeId>,
    ) -> CommitTurn {
        let route = mapping_route_for(
            &realm_config,
            self.config.actor.realm_id,
            self.config.document_id,
            self.config.actor.node_id,
        );
        let Some(route) = route else {
            return self.append_create_event(&realm_config, placement, holders);
        };
        if route.peers.first().copied() != Some(self.config.actor.node_id) {
            return Err(CreateDocumentError::HoldsNoBucket);
        }
        if route.generation == 0 {
            return self.append_create_event(&realm_config, placement, holders);
        }
        let read = aruna_core::placement::fence::fence_read(&route.realm_id, &route.placement);
        self.pending = Some((realm_config, placement, holders));
        self.stage = CommitStage::PidFence;
        Ok(Next::Call(IoCall::Read(vec![read])))
    }

    fn pid_fence_read(&mut self, result: IoResult) -> CommitTurn {
        let value = result.value()?;
        let Some((config, placement, holders)) = self.pending.take() else {
            return Err(CreateDocumentError::PlacementFenced);
        };
        let Some(route) = mapping_route_for(
            &config,
            self.config.actor.realm_id,
            self.config.document_id,
            self.config.actor.node_id,
        ) else {
            return Err(CreateDocumentError::PlacementFenced);
        };
        if !aruna_core::placement::fence::admits(value.as_ref(), route.generation) {
            return Err(CreateDocumentError::PlacementFenced);
        }
        self.append_create_event(&config, placement, holders)
    }

    fn append_create_event(
        &mut self,
        realm_config: &RealmConfigDocument,
        placement: PlacementRef,
        holders: Vec<NodeId>,
    ) -> CommitTurn {
        let record = self.build_record(holders, placement);
        let create_event = self.create_event_record(&record);
        let encoded_bytes = postcard::experimental::serialized_size(&create_event)
            .map_err(aruna_core::errors::ConversionError::from)?;
        let encoded_bytes =
            u64::try_from(encoded_bytes).map_err(|_| CreateDocumentError::RawLimit)?;
        if encoded_bytes > RAW_BYTES_LIMIT {
            return Err(CreateDocumentError::RawLimit);
        }
        let quotas = raw_quotas(
            create_event.record.document_id,
            &create_event.record.holder_node_ids,
            create_event.node_id,
            encoded_bytes,
        );
        if quotas.is_none() {
            return Err(CreateDocumentError::RawLimit);
        }
        let Some(mut status) = self.route_profile_status.clone() else {
            return Err(MetadataError::Backend(
                "profile validation status is missing before create commit".to_string(),
            )
            .into());
        };
        status.document_id = create_event.record.document_id;
        status.dataset_revision = create_event.event_id;
        let mut writes = match self.writes_rows {
            true => logged_event_entries(&create_event)?,
            false => create_projection_entries(&create_event)?,
        };
        // The event itself tells a create without a Profile, all but the time of its check.
        let unprofiled = ProfileValidationStatus {
            validated_at_ms: status.validated_at_ms,
            ..unprofiled_create(&create_event)
        };
        if status != unprofiled {
            writes.push(profile_validation_entry(&status)?);
        }
        // The accepting node journals the creation for plugins in its commit batch.
        let created = SourceEvent::dataset_created(&create_event, self.now_ms);
        writes.extend(audited_entries(&created)?);
        let audit = event_audit(&create_event, self.message.as_deref());
        writes.push(audit_entry(&audit, create_event.event_id)?);
        if let Some(message) = &self.message {
            writes.push(commit_message_entry(&create_event, message)?);
        }
        let (mapping, rows) = self.pid_entries(realm_config, &create_event)?;
        writes.extend(rows);
        if self.writes_rows {
            writes.extend(self.document_rows(realm_config, &create_event, mapping)?);
        }
        self.created = Some(CreateDocumentResult {
            record: create_event.record,
            event_id: create_event.event_id,
        });
        self.stage = CommitStage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// The registry rows, the event for the other holders and the graph job, as the projection
    /// writes them for an event of this node. The audit row is in the commit already.
    fn document_rows(
        &self,
        realm_config: &RealmConfigDocument,
        event: &MetadataEventRecord,
        mapping: PersistentIdMapping,
    ) -> Result<Vec<(&'static str, Key, Value)>, aruna_core::errors::ConversionError> {
        let mapping = Some(mapping).filter(PersistentIdMapping::is_active);
        let news = (self.message.as_deref(), mapping);
        let generation = write_generation(realm_config, &event.record.placement).unwrap_or(0);
        let outbox =
            create_outbox_record(event, news, Some(realm_config), true).fenced_at(generation);
        create_materialization_entries(
            &event.record,
            None,
            event.event_id,
            Some(&outbox),
            &MaterializationStatusRecord::pending(event, self.now_ms),
            &MetadataMaterializationRecord::new(event, self.now_ms),
        )
    }

    /// The persistent id mapping of the new document. The document's authority decides mints, so
    /// a create there stores it as active and its event brings it to the other holders; elsewhere
    /// it is requested, with the job that mints it.
    fn pid_entries(
        &mut self,
        realm_config: &RealmConfigDocument,
        create_event: &MetadataEventRecord,
    ) -> Result<PidRows, aruna_core::errors::ConversionError> {
        let profile = match &self.config.payload {
            CreateDocumentPayload::Scaffold { .. } => false,
            CreateDocumentPayload::RoCrate { jsonld } => {
                crate::metadata::profile::rules::rocrate_is_profile(
                    jsonld,
                    &create_event.record.graph_iri,
                )
                .map_err(aruna_core::errors::ConversionError::FromStrError)?
            }
        };
        let route = mapping_route_for(
            realm_config,
            create_event.record.realm_id,
            create_event.record.document_id,
            create_event.node_id,
        );
        let authority = (route.as_ref()).and_then(|route| route.peers.first().copied());
        let (job, mut writes) = match authority == Some(create_event.node_id) {
            true => (None, Vec::new()),
            false => {
                let job = self.mint_job(realm_config, create_event)?;
                let rows = aruna_core::structs::execution::job::rows::job_insert_entries(&job)?;
                (Some(job.job_id), rows)
            }
        };
        let revision_id = self.ids.mint(self.now_ms);
        let revision = mapping_revision(&route, revision_id, create_event.occurred_at_ms);
        let mut mapping = PersistentIdMapping::requested(
            create_event.record.document_id,
            profile,
            create_event.user_id,
            job,
            create_event.record.public,
            create_event.record.permission_path.clone(),
            revision,
        );
        if job.is_none() {
            mapping.activate(create_event.user_id, revision);
        }
        let outbox_id = job.map(|_| self.ids.mint(self.now_ms));
        writes.extend(
            transition_entries(&route, &mapping, outbox_id).map_err(|error| {
                aruna_core::errors::ConversionError::FromStrError(error.to_string())
            })?,
        );
        Ok((mapping, writes))
    }

    /// The job that mints the document's persistent id on its authority.
    fn mint_job(
        &mut self,
        realm_config: &RealmConfigDocument,
        create_event: &MetadataEventRecord,
    ) -> Result<JobRecord, aruna_core::errors::ConversionError> {
        let dedup_key = pid_dedup_key(create_event.record.document_id);
        let job_id = aruna_core::job_request::mint_configured_job(
            realm_config,
            create_event.node_id,
            &dedup_key,
            &mut self.ids,
            self.now_ms,
        )
        .map_err(|error| aruna_core::errors::ConversionError::FromStrError(error.to_string()))?;
        let mut job = JobRecord::new(
            job_id,
            JobPayload::MintPersistentId(MintPersistentSpec {
                document_id: create_event.record.document_id,
                minted_by: create_event.user_id,
            }),
            create_event.user_id,
            create_event.node_id,
            create_event.occurred_at_ms,
            create_event.occurred_at_ms,
            Some(dedup_key),
        );
        job.workspace_mode = WorkspaceMode::None;
        job.retention_ms = RETENTION_MS;
        Ok(job)
    }
}

pub fn accepted_create_matches(config: &CreateDocumentConfig, event: &MetadataEventRecord) -> bool {
    let normalized_path = MetadataRegistryRecord::normalize_document_path(&config.document_path);
    event.event_id != Ulid::nil()
        && event.record.document_id == config.document_id
        && event.record.realm_id == config.actor.realm_id
        && event.record.group_id == config.group_id
        && event.record.document_path == normalized_path
        && event.record.graph_iri == MetadataRegistryRecord::graph_iri_for(config.document_id)
        && event.record.permission_path
            == MetadataRegistryRecord::permission_path_for(
                &config.actor.realm_id,
                config.group_id,
                &normalized_path,
                config.document_id,
            )
        && event.record.public == config.public
        && event.record.created_at_ms == event.record.updated_at_ms
        && event.record.created_at_ms == event.occurred_at_ms
        && event.record.establishing_event_id == event.event_id
        && event.record.last_event_id == event.event_id
        && event.user_id == config.actor.user_id
        && event.payload == CreateDocumentOperation::create_event_payload(config)
}

pub fn resolve_metadata_id(
    config: &RealmConfigDocument,
    realm_id: RealmId,
    group_id: Option<GroupId>,
    document_id: Ulid,
) -> Result<PlacementRef, CreateDocumentError> {
    let id = MetaResourceId::from_bytes(document_id.to_bytes()).map_err(|error| {
        CreateDocumentError::PlacementBindingUnavailable(format!(
            "document id is not a structured id: {error}"
        ))
    })?;
    let resolved = config.binding_directory().resolve_id(&id, |strategy_id| {
        config
            .strategy(&strategy_id)
            .and_then(|strategy| u16::try_from(strategy.shard_count).ok())
    })?;
    if resolved.document_class != DocumentClass::Metadata {
        return Err(CreateDocumentError::PlacementBindingUnavailable(
            "document id does not name metadata placement".to_string(),
        ));
    }
    let scope_matches = match resolved.scope {
        PlacementScope::Realm(id) => id == realm_id,
        PlacementScope::Group(id) => group_id.is_none_or(|group_id| id == group_id),
    };
    if !scope_matches {
        return Err(CreateDocumentError::PlacementBindingUnavailable(
            "document id placement scope does not match create target".to_string(),
        ));
    }
    Ok(PlacementRef {
        strategy_id: resolved.strategy_id,
        shard: u32::from(resolved.bucket.get()),
    })
}

/// Mints a local held-bucket id from an already-loaded config.
pub fn mint_local_document(
    config: &RealmConfigDocument,
    actor: &Actor,
    group_id: GroupId,
    document_path: &str,
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<MetaResourceId, CreateDocumentError> {
    mint_document_for(config, actor, group_id, document_path, false, ids, now_ms)
}

/// Mints a forwarded blind-bucket id from an already-loaded config.
pub fn mint_forward_document(
    config: &RealmConfigDocument,
    actor: &Actor,
    group_id: GroupId,
    document_path: &str,
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<MetaResourceId, CreateDocumentError> {
    mint_document_for(config, actor, group_id, document_path, true, ids, now_ms)
}

pub fn mint_document_for(
    config: &RealmConfigDocument,
    actor: &Actor,
    group_id: GroupId,
    document_path: &str,
    forward_blind: bool,
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<MetaResourceId, CreateDocumentError> {
    let normalized = MetadataRegistryRecord::normalize_document_path(document_path);
    let (handle, placement) =
        resolve_create_placement(config, actor, group_id, &normalized, forward_blind)?;
    mint_document_id(handle, &placement, ids, now_ms)
}

fn unexpected(expected: &'static str, event: &Event) -> CreateDocumentError {
    CreateDocumentError::Io(IoError::Unexpected {
        expected,
        got: event.label(),
    })
}

fn graph_iri(config: &CreateDocumentConfig) -> String {
    MetadataRegistryRecord::graph_iri_for(config.document_id)
}

fn permission_path(config: &CreateDocumentConfig) -> String {
    MetadataRegistryRecord::permission_path_for(
        &config.actor.realm_id,
        config.group_id,
        &config.document_path,
        config.document_id,
    )
}

/// Resolves the `(handle, placement)` a create's id must embed. The handle comes
/// from the pre-provisioned binding for `(scope, Metadata, strategy)` (group
/// scope preferred, realm scope as fallback), and is never allocated here.
fn resolve_create_placement(
    config: &RealmConfigDocument,
    actor: &Actor,
    group_id: GroupId,
    normalized_path: &str,
    forward_blind: bool,
) -> Result<(PlacementHandle, PlacementRef), CreateDocumentError> {
    // A create has no minted id yet, so placement resolves by class/path/group
    // rather than a per-document override (there is no document to key on).
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: Ulid::nil(),
    };
    let context = PlacementResolutionContext {
        group_id: Some(group_id),
        metadata_path: Some(normalized_path),
    };
    let Some((strategy, _)) = strategy_for_target(config, &target, context) else {
        return Err(CreateDocumentError::PlacementBindingUnavailable(
            "no strategy governs the metadata create target".to_string(),
        ));
    };
    let handle = create_handle(config, actor.realm_id, group_id, strategy)?;
    let subject = meta_bucket_subject(actor.realm_id, group_id, normalized_path);
    let placement = if forward_blind {
        PlacementRef {
            strategy_id: strategy.strategy_id,
            shard: shard_for_subject(&subject, strategy.shard_count),
        }
    } else {
        choose_origin_bucket(config, strategy, actor.node_id, &subject)
            .ok_or(CreateDocumentError::HoldsNoBucket)?
    };
    Ok((handle, placement))
}

/// The pre-provisioned handle for `(scope, Metadata, strategy)`, group scope
/// preferred over realm. Fail loud when neither is provisioned.
fn create_handle(
    config: &RealmConfigDocument,
    realm_id: RealmId,
    group_id: GroupId,
    strategy: &PlacementStrategy,
) -> Result<PlacementHandle, CreateDocumentError> {
    let directory = config.binding_directory();
    directory
        .handle_for(
            PlacementScope::Group(group_id),
            DocumentClass::Metadata,
            strategy.strategy_id,
        )
        .or_else(|| {
            directory.handle_for(
                PlacementScope::Realm(realm_id),
                DocumentClass::Metadata,
                strategy.strategy_id,
            )
        })
        .ok_or_else(|| {
            CreateDocumentError::PlacementBindingUnavailable(format!(
                "no metadata binding for strategy {} in group {group_id} or realm {realm_id}",
                strategy.strategy_id
            ))
        })
}

/// A document id at `now_ms` with its time and nonce from the run's `ids`. The ids of one run
/// strictly increase; ids of separate runs differ by their random nonce.
fn mint_document_id(
    handle: PlacementHandle,
    placement: &PlacementRef,
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<MetaResourceId, CreateDocumentError> {
    let bucket = bucket_from_placement(placement)?;
    let overflow = |timestamp_ms| ClockHealthError::TimestampOverflow { timestamp_ms };
    if now_ms > FIELD_MAX {
        return Err(overflow(now_ms).into());
    }
    let minted = ids.mint(now_ms);
    let nonce = minted.random() as u64 & FIELD_MAX;
    MetaResourceId::from_parts(minted.timestamp_ms(), handle, bucket, nonce)
        .map_err(|_| overflow(minted.timestamp_ms()).into())
}

fn bucket_from_placement(placement: &PlacementRef) -> Result<BucketId, CreateDocumentError> {
    let shard = u16::try_from(placement.shard).map_err(|_| {
        CreateDocumentError::PlacementBindingUnavailable(format!(
            "bucket {} exceeds the 12-bit id field",
            placement.shard
        ))
    })?;
    BucketId::new(shard)
        .map_err(|error| CreateDocumentError::PlacementBindingUnavailable(error.to_string()))
}

#[cfg(test)]
#[path = "document_create_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "own_rows_tests.rs"]
mod row_tests;
