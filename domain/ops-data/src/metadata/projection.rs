//! Projects logged metadata events into the registry, and drains and replays the event log
//! into that projection.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    COMMIT_MESSAGE_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, EVENT_JOURNAL_KEYSPACE, EVENT_LOG_KEYSPACE,
    GRAPH_LIFECYCLE_KEYSPACE, ID_MAPPING_KEYSPACE, LEFT_RECORD_KEYSPACE,
    MATERIALIZATION_STATUS_KEYSPACE, METADATA_AUDIT_KEYSPACE, NODE_STATE_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE, SHARD_MANIFEST_KEYSPACE, SYNC_REVISION_KEYSPACE,
};
use aruna_core::metadata::{
    GraphLifecycleRecord, GraphLifecycleStatus, MaterializationStatusRecord, MetadataEffect,
    MetadataError, MetadataEvent, MetadataEventPayload, MetadataEventRecord,
    MetadataMaterializationRecord,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::fence::WriteFence;
use aruna_core::placement::resolve_shard_holders;
use aruna_core::plugin_runs::{
    DEDUP_RETENTION_MS, SourceEvent, audited_entries, journal_entries, source_key,
};
use aruna_core::rows::read_row;
use aruna_core::shard_records::left_record_key;
use aruna_core::storage_entries::{
    delete_projection_entry, document_event_key, document_job_entry, graph_lifecycle_key,
    hidden_record_entry, hidden_record_row, logged_event_reads, logged_event_value,
    materialization_job_entry, materialization_status_key, metadata_document_key,
    pending_projection_key, pending_projection_target, registry_delete_entries,
    registry_write_entries, shard_revision_value, stale_index_deletes,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::persistent_id::{PersistentIdMapping, persistent_id_key};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::owned_events::{Owned, OwnedEventsOperation};
use crate::metadata::record_reads::DocumentRecordOperation;
use crate::metadata::repository::{
    create_materialization_entries, create_outbox_entries, create_outbox_record, event_audit,
    event_record, metadata_audit_key, schedule_materialization, schedule_projection,
};
use aruna_core::errors::StorageReadError;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::mutate_placement::node_kind;
use aruna_ops_identity::sync::outbox::record::schedule_drain_effect;
use aruna_ops_identity::sync::shard_placement::sort_node_ids;

const REPLAY_PAGE_SIZE: usize = 1_024;
const PROJECTION_PAGE_SIZE: usize = 256;
/// The events whose rows one read brings.
const PROJECTION_READ_EVENTS: usize = 256;
pub const PROJECTION_RETRY_AFTER: Duration = Duration::from_secs(5);

/// Conflict resolution is last-writer-wins on wall-clock time, so an event stamped far ahead
/// would win forever. Events beyond the configured skew are deferred until retry; operators must
/// run NTP.
pub const DEFAULT_SKEW_MS: u64 = 300_000;

/// The row of `NODE_STATE_KEYSPACE` that holds the largest clock skew a projection accepts.
const CLOCK_SKEW_KEY: &[u8] = b"max_clock_skew";

/// How often one run plans its events again after a row it read changed before the commit.
const MAX_REPLANS: u32 = 4;

type ProjectTurn = Result<Next<usize>, MetadataProjectionError>;

type Row = (&'static str, Key);

type LoggedTurn = Result<Next<LoggedProjection>, MetadataProjectionError>;

type DrainTurn = Result<Next<PendingProjectionResult>, MetadataProjectionError>;

type RunTurn = Result<Next<Option<Duration>>, IoError>;

#[derive(Debug, Error, PartialEq)]
pub enum MetadataProjectionError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("{0}")]
    Conversion(String),
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    #[error("metadata create event log record not found for {document_id}/{event_id}")]
    CreateEventMissing { document_id: Ulid, event_id: Ulid },
    #[error("deferred {deferred} metadata create event(s) stamped too far in the future")]
    ClockSkewDeferred { deferred: usize },
    #[error("the document's bucket cut over to a new holder set; retry the projection")]
    PlacementFenced,
    #[error("unexpected event while projecting metadata create event: {0}")]
    UnexpectedEvent(String),
}

impl From<ConversionError> for MetadataProjectionError {
    fn from(error: ConversionError) -> Self {
        Self::Conversion(error.to_string())
    }
}

impl From<StorageReadError> for MetadataProjectionError {
    fn from(error: StorageReadError) -> Self {
        match error {
            StorageReadError::Storage(error) => error.into(),
            StorageReadError::Conversion(error) => error.into(),
        }
    }
}

impl From<IoError> for MetadataProjectionError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            other => Self::UnexpectedEvent(other.to_string()),
        }
    }
}

/// Stores the largest clock skew a projection accepts; startup writes it each time the node
/// starts.
pub fn store_clock_skew(skew_ms: u64) -> StoreSkewOperation {
    StoreSkewOperation(skew_ms)
}

#[derive(Debug, PartialEq)]
pub struct StoreSkewOperation(u64);

impl Operation for StoreSkewOperation {
    type Output = ();
    type Error = IoError;

    /// The row holds the last skew that was measured.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let row = (
            NODE_STATE_KEYSPACE,
            CLOCK_SKEW_KEY.to_vec().into(),
            self.0.to_be_bytes().to_vec().into(),
        );
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        result.done()?;
        Ok(Next::Done(()))
    }
}

/// Projects logged metadata events into the registry: their registry rows, materialization
/// jobs, outboxes and audit rows, fenced on the graph lifecycle and the bucket fence. It plans
/// again when a row it planned from changed, and splits its events when one of them fails.
#[derive(Debug, PartialEq)]
pub struct ProjectEventsOperation {
    events: VecDeque<MetadataEventRecord>,
    local_node: Option<NodeId>,
    /// The node's skew setting, read in the first step so one run uses one value.
    max_skew_ms: Option<u64>,
    now_ms: u64,
    started: bool,
    cache_generation: Option<u64>,
    realm_configs: BTreeMap<RealmId, Option<RealmConfigDocument>>,
    lifecycle_cache: BTreeMap<String, Option<GraphLifecycleStatus>>,
    registry_cache: BTreeMap<Ulid, Option<MetadataRegistryRecord>>,
    status_cache: BTreeMap<Ulid, Option<MaterializationStatusRecord>>,
    /// The registry, status and journal rows the plan rests on, as they were read.
    held: BTreeMap<(&'static str, Key), Option<Value>>,
    /// The events planned so far, to plan them again.
    planned: Vec<MetadataEventRecord>,
    replans: u32,
    writes: Vec<(&'static str, ByteView, ByteView)>,
    repair_deletes: Vec<(&'static str, ByteView)>,
    /// Index rows of the entries that the planned writes replace.
    stale_rows: Vec<(&'static str, ByteView)>,
    repaired: Vec<Ulid>,
    has_outboxes: bool,
    pending_deletes: BTreeSet<(Ulid, Ulid)>,
    pending_retries: BTreeSet<(Ulid, Ulid)>,
    mint_retries: BTreeSet<(Ulid, Ulid)>,
    needs_materialization_drain: bool,
    projected: usize,
    projected_records: Vec<MetadataRegistryRecord>,
    late_graphs: BTreeSet<String>,
    fence: WriteFence,
    journaled: BTreeSet<String>,
    current: Option<Current>,
    /// The rows of the next `loaded_events` events, read in one call; a step that asks for one of
    /// them is answered from here.
    loaded: BTreeMap<Row, Option<Value>>,
    loaded_events: usize,
    /// The rows a running read brings.
    loading: Vec<Row>,
    /// The parts still to project alone after one document failed them all, and the first
    /// failure of a part.
    parts: Option<Vec<Vec<MetadataEventRecord>>>,
    failed: Option<MetadataProjectionError>,
    committed: bool,
    tail: VecDeque<Tail>,
    finishing: Option<Answer>,
    generation_read: bool,
}

/// Where one event's projection stands; each step waits for the answer of one call.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Step {
    /// Whether the event's graph is deleted.
    Lifecycle,
    /// The registry row a deleted graph's repair removes.
    DeletedRegistry,
    /// The realm config of an event authored here.
    Config,
    Registry,
    /// The entry of a document whose shard this node left before.
    Moved,
    Status,
    /// The realm config that says whether this node journals.
    JournalConfig,
    /// Whether this node already journaled the event's source.
    Journaled,
    /// Whether a superseded batch is already in the graph.
    Dot,
    /// Whether a surviving marker means a deferred lifecycle mint.
    Marker,
    /// The author's commit message for the lifecycle outbox.
    OutboxMessage,
    /// The persistent id a create authored here brings to the other holders.
    Mapping,
    /// The commit message the audit row carries.
    Message,
}

/// One event in progress with what its steps learned.
#[derive(Debug, PartialEq)]
struct Current {
    event: MetadataEventRecord,
    step: Step,
    /// Whether the document is hidden, so that its record is written aside.
    is_hidden: bool,
    registry: Option<MetadataRegistryRecord>,
    needs_materialization: bool,
    needs_projection: bool,
    mint_pending: bool,
    /// The event as this node still has to journal it.
    source: Option<SourceEvent>,
    /// Whether the event's audit row is stored already.
    audited: bool,
    outbox_message: Option<String>,
    mapping: Option<PersistentIdMapping>,
}

/// A drain the projection wakes after its writes.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Wake {
    Outbox,
    Materialization,
    /// A later pass that retries deferred lifecycle mints.
    Projection,
}

impl Wake {
    fn effect(self) -> Effect {
        match self {
            Wake::Outbox => schedule_drain_effect(),
            Wake::Materialization => schedule_materialization(),
            Wake::Projection => schedule_projection(PROJECTION_RETRY_AFTER),
        }
    }
}

/// How a tail call is answered.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Answer {
    Done,
    Child,
    /// A cache answer; the cache refills from storage when it missed a change.
    Ignored,
    Wake,
}

/// What the projection does after its events: each call is answered in turn.
#[derive(Debug, PartialEq)]
enum Tail {
    /// Removes the rows of documents whose graph is deleted.
    Repair,
    /// Drops one repaired document from the registry cache.
    Uncache(Ulid),
    /// Commits the projection writes in their fenced transaction.
    Commit,
    /// Caches the projected rows.
    Cache,
    /// Wakes a drain; the durable rows cover a failed wake.
    Wake(Wake),
    /// Keeps markers for a later retry.
    Markers(Vec<(Ulid, Ulid)>),
    /// Removes the markers of projected events.
    Unmark,
}

/// What a step decided.
enum Flow {
    Call(IoCall),
    Continue,
    EventDone,
}

impl Operation for ProjectEventsOperation {
    type Output = usize;
    type Error = MetadataProjectionError;

    /// The commit child checks every row the plan rests on; markers belong to their event.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        if !self.started {
            self.now_ms = now_ms;
        }
    }

    fn first(&mut self) -> ProjectTurn {
        self.started = true;
        if self.events.is_empty() {
            return Ok(Next::Done(0));
        }
        Ok(Next::Call(read_row(
            NODE_STATE_KEYSPACE,
            CLOCK_SKEW_KEY.to_vec(),
        )))
    }

    fn next(&mut self, result: IoResult) -> ProjectTurn {
        if self.parts.is_some() {
            return self.part_ended(result);
        }
        match self.answered(result) {
            Err(error) if self.splits(&error) => self.split(),
            turn => turn,
        }
    }
}

impl ProjectEventsOperation {
    /// `local_node` is this node on the network.
    pub fn new(events: Vec<MetadataEventRecord>, local_node: Option<NodeId>) -> Self {
        Self {
            events: events.into(),
            local_node,
            max_skew_ms: None,
            now_ms: 0,
            started: false,
            cache_generation: None,
            realm_configs: BTreeMap::new(),
            lifecycle_cache: BTreeMap::new(),
            registry_cache: BTreeMap::new(),
            status_cache: BTreeMap::new(),
            held: BTreeMap::new(),
            planned: Vec::new(),
            replans: 0,
            writes: Vec::new(),
            repair_deletes: Vec::new(),
            stale_rows: Vec::new(),
            repaired: Vec::new(),
            has_outboxes: false,
            pending_deletes: BTreeSet::new(),
            pending_retries: BTreeSet::new(),
            mint_retries: BTreeSet::new(),
            needs_materialization_drain: false,
            projected: 0,
            projected_records: Vec::new(),
            late_graphs: BTreeSet::new(),
            fence: WriteFence::default(),
            journaled: BTreeSet::new(),
            current: None,
            loaded: BTreeMap::new(),
            loaded_events: 0,
            loading: Vec::new(),
            parts: None,
            failed: None,
            committed: false,
            tail: VecDeque::new(),
            finishing: None,
            generation_read: false,
        }
    }

    fn answered(&mut self, result: IoResult) -> ProjectTurn {
        if self.max_skew_ms.is_none() {
            // A node that never stored the setting keeps the default.
            let stored = result
                .value()?
                .and_then(|bytes| <[u8; 8]>::try_from(bytes.as_ref()).ok());
            self.max_skew_ms = Some(stored.map_or(DEFAULT_SKEW_MS, u64::from_be_bytes));
            return Ok(Next::Call(metadata_call(MetadataEffect::CacheGeneration)));
        }
        if !self.generation_read {
            // The answer to the cache generation read; a node without the cache has none.
            if let Ok(Event::Metadata(MetadataEvent::CacheGeneration { generation })) =
                result.event()
            {
                self.cache_generation = Some(generation);
            }
            self.generation_read = true;
            return self.advance(None);
        }
        self.advance(Some(result))
    }

    fn authored_here(&self, event: &MetadataEventRecord) -> bool {
        self.local_node == Some(event.node_id)
    }

    fn config_for(&self, realm_id: &RealmId) -> Option<&RealmConfigDocument> {
        self.realm_configs.get(realm_id).and_then(Option::as_ref)
    }

    /// Runs the events' steps until one needs a call, then the tail.
    fn advance(&mut self, mut answer: Option<IoResult>) -> ProjectTurn {
        if !self.loading.is_empty() {
            let values = answer.take().ok_or(IoError::Unfinished)?.values()?;
            self.loaded = std::mem::take(&mut self.loading)
                .into_iter()
                .zip(values)
                .collect();
        }
        loop {
            if let Some(finishing) = self.finishing.take() {
                return match self.tail_answered(finishing, answer.take())? {
                    true => self.next_tail(),
                    false => self.replan(),
                };
            }
            let Some(mut current) = self.current.take() else {
                if self.loaded_events == 0
                    && let Some(load) = self.load()
                {
                    return Ok(Next::Call(load));
                }
                self.loaded_events = self.loaded_events.saturating_sub(1);
                let Some(event) = self.events.pop_front() else {
                    self.plan_tail();
                    return self.next_tail();
                };
                if let Some(current) = self.begin(event) {
                    self.current = Some(current);
                }
                continue;
            };
            let flow = match self.step(&mut current, answer.take()) {
                Ok(flow) => flow,
                Err(error) => {
                    self.current = Some(current);
                    return Err(error);
                }
            };
            match flow {
                Flow::Call(call) => {
                    self.current = Some(current);
                    match self.loaded_answer(&call) {
                        Some(loaded) => answer = Some(loaded),
                        None => return Ok(Next::Call(call)),
                    }
                }
                Flow::Continue => self.current = Some(current),
                Flow::EventDone => {
                    if let Some(source) = current.source.take() {
                        self.writes.extend(journal_entries(&source)?);
                        // A skipped projection still fences the batch on the document's lifecycle.
                        let graph_iri = current.event.record.graph_iri.clone();
                        self.late_graphs.insert(graph_iri);
                    }
                    self.planned.push(current.event);
                }
            }
        }
    }

    /// Reads the rows that the next events ask for at most, all in one call.
    fn load(&mut self) -> Option<IoCall> {
        self.loaded_events = self.events.len().min(PROJECTION_READ_EVENTS);
        let max_skew_ms = self.max_skew_ms.unwrap_or(DEFAULT_SKEW_MS);
        let rows: BTreeSet<Row> = (self.events.iter())
            .take(self.loaded_events)
            .filter(|event| !exceeds_clock_skew(event, self.now_ms, max_skew_ms))
            .flat_map(|event| {
                let brings_mapping = event.is_create() && self.authored_here(event);
                let mapping = brings_mapping.then(|| mapping_row(event.record.document_id));
                event_rows(event, self.now_ms).into_iter().chain(mapping)
            })
            .collect();
        self.loading = rows.into_iter().collect();
        (!self.loading.is_empty()).then(|| IoCall::Read(self.loading.clone()))
    }

    /// The answer to a read of one row that was loaded.
    fn loaded_answer(&self, call: &IoCall) -> Option<IoResult> {
        let IoCall::Read(rows) = call else {
            return None;
        };
        let values = rows.iter().map(|row| self.loaded.get(row).cloned());
        values.collect::<Option<Vec<_>>>().map(IoResult::Values)
    }

    /// Whether a failure may come from one document alone, so the others can go without it.
    fn splits(&self, error: &MetadataProjectionError) -> bool {
        let own = !matches!(error, MetadataProjectionError::Storage(error)
            if *error != StorageError::TransactionConflict);
        own && !self.committed && self.open_documents().len() > 1
    }

    /// The documents of the events that are not projected yet.
    fn open_documents(&self) -> BTreeSet<Ulid> {
        let current = self.current.iter().map(|current| &current.event);
        (self.planned.iter().chain(current).chain(&self.events))
            .map(|event| event.record.document_id)
            .collect()
    }

    /// Projects each half of the open documents alone; a half that fails splits again. The
    /// events of one document stay together, so none of them passes one that fails.
    fn split(&mut self) -> ProjectTurn {
        let documents = self.open_documents();
        let half = documents.iter().nth(documents.len() / 2).copied();
        let mut events = std::mem::take(&mut self.planned);
        events.extend(self.current.take().map(|current| current.event));
        events.extend(std::mem::take(&mut self.events));
        let (first, later) = (events.into_iter())
            .partition(|event| half.is_none_or(|half| event.record.document_id < half));
        *self = Self {
            max_skew_ms: self.max_skew_ms,
            now_ms: self.now_ms,
            started: true,
            pending_retries: std::mem::take(&mut self.pending_retries),
            parts: Some(vec![later, first]),
            ..Self::new(Vec::new(), self.local_node)
        };
        self.next_part()
    }

    fn next_part(&mut self) -> ProjectTurn {
        if let Some(events) = self.parts.as_mut().and_then(Vec::pop) {
            let part = Self::new(events, self.local_node);
            return Ok(Next::Call(IoCall::child(part)));
        }
        self.parts = None;
        self.plan_tail();
        self.next_tail()
    }

    fn part_ended(&mut self, result: IoResult) -> ProjectTurn {
        match result.child::<usize, MetadataProjectionError>()? {
            Ok(projected) => self.projected = self.projected.saturating_add(projected),
            Err(error) => {
                self.failed.get_or_insert(error);
            }
        }
        self.next_part()
    }

    /// Plans every event again from the rows as they are now.
    fn replan(&mut self) -> ProjectTurn {
        let fresh = Self::new(std::mem::take(&mut self.planned), self.local_node);
        *self = Self {
            max_skew_ms: self.max_skew_ms,
            now_ms: self.now_ms,
            started: true,
            replans: self.replans.saturating_add(1),
            pending_retries: std::mem::take(&mut self.pending_retries),
            ..fresh
        };
        Ok(Next::Call(metadata_call(MetadataEffect::CacheGeneration)))
    }

    /// Reads a row the plan rests on and keeps it for the commit.
    fn held_value(
        &mut self,
        (space, key): (&'static str, Key),
        result: IoResult,
    ) -> Result<Option<Value>, MetadataProjectionError> {
        let value = result.value()?;
        self.held
            .entry((space, key))
            .or_insert_with(|| value.clone());
        Ok(value)
    }

    /// Starts one event, or defers it when it is stamped too far in the future.
    fn begin(&mut self, event: MetadataEventRecord) -> Option<Current> {
        let document_id = event.record.document_id;
        let max_skew_ms = self.max_skew_ms.unwrap_or(DEFAULT_SKEW_MS);
        if exceeds_clock_skew(&event, self.now_ms, max_skew_ms) {
            warn!(
                event = "metadata.event.rejected",
                reason = "clock_skew",
                event_id = %event.event_id,
                document_id = %document_id,
                node_id = %event.node_id,
                updated_at_ms = event.record.updated_at_ms,
                occurred_at_ms = event.occurred_at_ms,
                now_ms = self.now_ms,
                "Deferring metadata event stamped too far in the future; check NTP on the emitting node"
            );
            self.pending_retries.insert((document_id, event.event_id));
            return None;
        }
        self.pending_deletes.insert((document_id, event.event_id));
        Some(Current {
            event,
            step: Step::Lifecycle,
            is_hidden: false,
            registry: None,
            needs_materialization: false,
            needs_projection: false,
            mint_pending: false,
            source: None,
            audited: false,
            outbox_message: None,
            mapping: None,
        })
    }

    fn step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        match current.step {
            Step::Lifecycle => self.lifecycle_step(current, answer),
            Step::DeletedRegistry => self.deleted_registry_step(current, answer),
            Step::Config => self.config_step(current, answer),
            Step::Registry => self.registry_step(current, answer),
            Step::Moved => self.moved_step(current, answer),
            Step::Status => self.status_step(current, answer),
            Step::JournalConfig => self.journal_config_step(current, answer),
            Step::Journaled => self.journaled_step(current, answer),
            Step::Dot => self.dot_step(current, answer),
            Step::Marker => self.marker_step(current, answer),
            Step::OutboxMessage => self.outbox_message_step(current, answer),
            Step::Mapping => self.mapping_step(current, answer),
            Step::Message => self.message_step(current, answer),
        }
    }

    fn lifecycle_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        let graph_iri = current.event.record.graph_iri.clone();
        let status = match (self.lifecycle_cache.get(&graph_iri), answer) {
            (Some(status), _) => *status,
            (None, None) => {
                let key = graph_lifecycle_key(&graph_iri);
                return Ok(Flow::Call(read_row(GRAPH_LIFECYCLE_KEYSPACE, key)));
            }
            (None, Some(result)) => {
                let lifecycle = result
                    .value()?
                    .map(|bytes| decode::<GraphLifecycleRecord>(&bytes));
                let status = lifecycle.transpose()?.map(|record| record.status);
                self.lifecycle_cache.insert(graph_iri, status);
                status
            }
        };
        current.is_hidden = status == Some(GraphLifecycleStatus::Hidden);
        if status == Some(GraphLifecycleStatus::Deleted) {
            current.step = Step::DeletedRegistry;
            return Ok(Flow::Continue);
        }
        current.event = expand_event_holders(current.event.clone());
        current.step = Step::Config;
        Ok(Flow::Continue)
    }

    fn deleted_registry_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        let document_id = current.event.record.document_id;
        let existing = match (self.registry_cache.get(&document_id), answer) {
            (Some(record), _) => record.clone(),
            (None, None) => {
                return Ok(Flow::Call(IoCall::child(DocumentRecordOperation::new(
                    document_id,
                ))));
            }
            (None, Some(result)) => {
                result.child::<Option<MetadataRegistryRecord>, StorageReadError>()??
            }
        };
        let stale = existing.unwrap_or_else(|| current.event.record.clone());
        self.repair_deletes.extend(registry_delete_entries(&stale));
        self.repaired.push(stale.document_id);
        self.registry_cache.insert(document_id, None);
        self.status_cache.insert(document_id, None);
        Ok(Flow::EventDone)
    }

    fn config_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        let realm_id = current.event.record.realm_id;
        if self.authored_here(&current.event) && !self.realm_configs.contains_key(&realm_id) {
            let Some(result) = answer else {
                return Ok(Flow::Call(IoCall::child(GetConfigOperation::new(realm_id))));
            };
            let config = optional_config(result.child::<RealmConfigDocument, GetConfigError>()?)?;
            self.realm_configs.insert(realm_id, config);
        }
        current.step = Step::Registry;
        Ok(Flow::Continue)
    }

    fn registry_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        let document_id = current.event.record.document_id;
        let row = match current.is_hidden {
            true => hidden_record_row(document_id),
            false => (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id)),
        };
        let existing = match (self.registry_cache.get(&document_id), answer) {
            (Some(record), _) => record.clone(),
            (None, None) => return Ok(Flow::Call(IoCall::Read(vec![row]))),
            (None, Some(result)) => {
                let record = self.held_value(row, result)?;
                let record = record.map(|bytes| decode::<MetadataRegistryRecord>(&bytes));
                let record = record.transpose()?;
                self.registry_cache.insert(document_id, record.clone());
                record
            }
        };
        current.registry = existing;
        current.step = Step::Moved;
        Ok(Flow::Continue)
    }

    /// The entry this node moved aside when it left the shard tells who could read the graph it
    /// still has, which an update after the return must not show to others.
    fn moved_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        if current.registry.is_none() && !current.is_hidden {
            let record = &current.event.record;
            let key = left_record_key(&record.placement, record.document_id);
            let row = (LEFT_RECORD_KEYSPACE, key);
            let Some(result) = answer else {
                return Ok(Flow::Call(IoCall::Read(vec![row])));
            };
            let moved = self.held_value(row, result)?;
            let moved = moved.map(|bytes| decode::<MetadataRegistryRecord>(&bytes));
            current.registry = moved.transpose()?;
        }
        current.step = Step::Status;
        Ok(Flow::Continue)
    }

    /// The materialization status tracks the newest event whose materialization was enqueued or
    /// finished, so re-deliveries decide the skip path from storage.
    fn status_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        let document_id = current.event.record.document_id;
        current.needs_materialization = match &current.registry {
            None => true,
            Some(_) => {
                let key = materialization_status_key(document_id);
                let row = (MATERIALIZATION_STATUS_KEYSPACE, key);
                let status = match (self.status_cache.get(&document_id), answer) {
                    (Some(status), _) => status.clone(),
                    (None, None) => return Ok(Flow::Call(IoCall::Read(vec![row]))),
                    (None, Some(result)) => {
                        let status = self
                            .held_value(row, result)?
                            .map(|bytes| decode::<MaterializationStatusRecord>(&bytes))
                            .transpose()?;
                        self.status_cache.insert(document_id, status.clone());
                        status
                    }
                };
                status.is_none_or(|status| status.event_id < current.event.event_id)
            }
        };
        // Each infrastructure holder journals a create or change once by its source id, also an
        // older merge, while a receiver could still run it; a late one counts a gap.
        current.source = SourceEvent::from_metadata(&current.event, self.now_ms)
            .filter(|_| !current.is_hidden)
            .filter(|source| self.now_ms <= source.anchor_ms.saturating_add(DEDUP_RETENTION_MS))
            .filter(|source| self.journaled.insert(source.source.clone()));
        current.step = Step::JournalConfig;
        Ok(Flow::Continue)
    }

    /// Servers and management nodes keep a plugin event journal; devices do not, since their
    /// commits are journaled by the holders that accept them.
    fn journal_config_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        let (Some(source), Some(local)) = (current.source.as_ref(), self.local_node) else {
            current.source = None;
            current.step = Step::Dot;
            return Ok(Flow::Continue);
        };
        let rows = journaled_rows(&current.event, source).to_vec();
        let realm_id = current.event.record.realm_id;
        if let std::collections::btree_map::Entry::Vacant(e) = self.realm_configs.entry(realm_id) {
            let Some(result) = answer else {
                return Ok(Flow::Call(IoCall::child(GetConfigOperation::new(realm_id))));
            };
            let config = optional_config(result.child::<RealmConfigDocument, GetConfigError>()?)?;
            e.insert(config);
        }
        let kind = self
            .config_for(&realm_id)
            .and_then(|config| node_kind(config, local));
        if !matches!(
            kind,
            Some(RealmNodeKind::Server | RealmNodeKind::Management)
        ) {
            current.source = None;
            current.step = Step::Dot;
            return Ok(Flow::Continue);
        }
        current.step = Step::Journaled;
        Ok(Flow::Call(IoCall::Read(rows)))
    }

    /// An event's audit row is written with its journal rows, so it says that the event is
    /// journaled, as does the source-id row of one that was journaled without a projection.
    fn journaled_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        if let (Some(source), Some(result)) = (current.source.as_ref(), answer) {
            let rows = journaled_rows(&current.event, source);
            let values = result.values()?;
            current.audited = values.first().is_some_and(Option::is_some);
            if values.iter().any(Option::is_some) {
                current.source = None;
            }
            for (row, value) in rows.into_iter().zip(values) {
                self.held.entry(row).or_insert(value);
            }
        }
        current.step = Step::Dot;
        Ok(Flow::Continue)
    }

    /// A merge older than the recorded status still has to apply, so it only queues its own
    /// job; an equal status means that event's job is already queued.
    fn dot_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        let document_id = current.event.record.document_id;
        let superseded = (self.status_cache.get(&document_id))
            .and_then(Option::as_ref)
            .is_some_and(|status| status.event_id > current.event.event_id);
        let restates = current.event.restates();
        let asks = match &current.event.payload {
            MetadataEventPayload::ApplyBatch { batch, .. } if superseded => {
                Some(metadata_call(MetadataEffect::ContainsDot {
                    graph_iri: current.event.record.graph_iri.clone(),
                    actor: batch.actor,
                    counter: batch.counter,
                }))
            }
            // The marker of its arrival goes with the job, so a replay joins its graph no second time.
            _ if superseded && restates => {
                let key = pending_projection_key(document_id, current.event.event_id);
                Some(read_row(PENDING_PROJECTION_KEYSPACE, key))
            }
            _ => None,
        };
        if let Some(call) = asks {
            let Some(result) = answer else {
                return Ok(Flow::Call(call));
            };
            let is_missing = match restates {
                true => result.value()?.is_some(),
                false => !dot_answer(result.event()?)?,
            };
            if is_missing {
                let job = MetadataMaterializationRecord::new(&current.event, self.now_ms);
                self.writes.push(materialization_job_entry(&job)?);
                self.writes.push(document_job_entry(&job)?);
                self.late_graphs
                    .insert(current.event.record.graph_iri.clone());
                self.needs_materialization_drain = true;
                // Nobody who knew this closing can be built yet, so it always counts.
                if current.event.closes()
                    && let Some(open) = current.registry.clone().filter(|record| record.public)
                {
                    let closed = MetadataRegistryRecord {
                        public: false,
                        ..open
                    };
                    self.drop_stale(current, &closed);
                    let rows = registry_write_entries(&closed)?;
                    self.plan_rows(current, &closed, rows)?;
                    self.enter(closed);
                }
                return Ok(Flow::EventDone);
            }
        }
        let event_is_newer = current.registry.as_ref().is_none_or(|record| {
            (current.event.event_id, current.event.record.updated_at_ms) > record.freshness()
        });
        let holders_changed = holders_changed(current);
        current.needs_projection = current.registry.is_none()
            || event_is_newer
            || holders_changed
            || current.needs_materialization;
        current.step = Step::Marker;
        Ok(Flow::Continue)
    }

    /// A surviving marker on a locally authored event means its one-shot lifecycle mint was
    /// deferred; the skip path must re-attempt it.
    fn marker_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        if !current.needs_projection && self.authored_here(&current.event) {
            let Some(result) = answer else {
                let key = pending_projection_key(
                    current.event.record.document_id,
                    current.event.event_id,
                );
                return Ok(Flow::Call(read_row(PENDING_PROJECTION_KEYSPACE, key)));
            };
            current.mint_pending = result.value()?.is_some();
        }
        if !current.needs_projection && !current.mint_pending {
            return Ok(Flow::EventDone);
        }
        current.step = Step::OutboxMessage;
        Ok(Flow::Continue)
    }

    fn authored_change(&self, current: &Current) -> bool {
        let holders_changed = holders_changed(current);
        self.authored_here(&current.event)
            && (current.registry.is_none()
                || current.needs_materialization
                || holders_changed
                || current.mint_pending)
    }

    fn live_holders(&self, current: &Current) -> bool {
        self.config_for(&current.event.record.realm_id)
            .is_some_and(|config| {
                !resolve_shard_holders(config, &current.event.record.placement).is_empty()
            })
    }

    /// The local node authored this event, so it originates the document's lifecycle sync topic
    /// and may mint its genesis; that outbox carries the author's commit message.
    fn outbox_message_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        if self.authored_change(current) && self.live_holders(current) {
            let Some(result) = answer else {
                return Ok(Flow::Call(author_message_read(&current.event)));
            };
            current.outbox_message = message_value(result)?;
        }
        current.step = Step::Mapping;
        Ok(Flow::Continue)
    }

    /// Only the active persistent id this node made travels with its create. One that a job
    /// still has to mint or that another node changed has an event of its own.
    fn mapping_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        if current.event.is_create() && self.authored_change(current) && self.live_holders(current)
        {
            let Some(result) = answer else {
                let (space, key) = mapping_row(current.event.record.document_id);
                return Ok(Flow::Call(read_row(space, key)));
            };
            let mapping = (result.value()?)
                .map(|bytes| PersistentIdMapping::from_bytes(&bytes))
                .transpose()?;
            let author = current.event.node_id;
            current.mapping =
                mapping.filter(|mapping| mapping.is_active() && mapping.revision.actor == author);
        }
        current.step = Step::Message;
        Ok(Flow::Continue)
    }

    /// The commit message of an event, which every holder stores with the event.
    fn message_step(
        &mut self,
        current: &mut Current,
        answer: Option<IoResult>,
    ) -> Result<Flow, MetadataProjectionError> {
        let Some(result) = answer else {
            return Ok(Flow::Call(author_message_read(&current.event)));
        };
        let message = message_value(result)?;
        self.finish_event(current, message)
    }

    /// Plans the rows of one projected event.
    fn finish_event(
        &mut self,
        current: &mut Current,
        message: Option<String>,
    ) -> Result<Flow, MetadataProjectionError> {
        let event = current.event.clone();
        let document_id = event.record.document_id;
        let realm_id = event.record.realm_id;
        let authored_here = self.authored_change(current);
        let has_live_holders = self.live_holders(current);
        if authored_here && let Some(config) = self.config_for(&realm_id).cloned() {
            self.fence.add(realm_id, &config, [event.record.placement]);
        }
        let realm_config = self.config_for(&realm_id).cloned();
        let outbox = if authored_here && has_live_holders {
            Some(
                create_outbox_record(
                    &event,
                    (current.outbox_message.as_deref(), current.mapping.take()),
                    realm_config.as_ref(),
                    true,
                )
                .fenced_at(self.fence.generation(&realm_id, &event.record.placement)),
            )
        } else {
            if authored_here {
                // No live holder can accept the genesis yet; keep the marker so a later
                // placement change retries the lifecycle mint.
                self.mint_retries.insert((document_id, event.event_id));
                self.pending_deletes.remove(&(document_id, event.event_id));
            }
            None
        };
        if let Some(source) = current.source.take() {
            self.writes.extend(audited_entries(&source)?);
        }
        let audit = (!current.audited).then(|| event_audit(&event, message.as_deref()));
        // An older event may still owe its outbox row or its job, but the newer entry stays. One that
        // closes the document lets nobody new in either while its graph is built.
        let record = match &current.registry {
            Some(newer) if newer.freshness() > event.record.freshness() => MetadataRegistryRecord {
                public: newer.public && !(event.closes() && current.needs_materialization),
                ..newer.clone()
            },
            stored => event_record(stored.as_ref(), &event),
        };
        self.drop_stale(current, &record);
        if current.needs_materialization {
            let status = MaterializationStatusRecord::pending(&event, self.now_ms);
            let job = MetadataMaterializationRecord::new(&event, self.now_ms);
            let rows = create_materialization_entries(
                &record,
                audit.as_ref(),
                event.event_id,
                outbox.as_ref(),
                &status,
                &job,
            )?;
            self.plan_rows(current, &record, rows)?;
            self.needs_materialization_drain = true;
            self.status_cache.insert(document_id, Some(status));
        } else {
            let audit = audit.as_ref();
            let rows = create_outbox_entries(&record, audit, event.event_id, outbox.as_ref())?;
            self.plan_rows(current, &record, rows)?;
        }
        self.has_outboxes |= outbox.is_some();
        self.enter(record);
        self.projected = self.projected.saturating_add(1);
        Ok(Flow::EventDone)
    }

    /// Plans the rows of a document. While it is hidden its record stays out of all lists.
    fn plan_rows(
        &mut self,
        current: &Current,
        record: &MetadataRegistryRecord,
        mut rows: Vec<(&'static str, ByteView, ByteView)>,
    ) -> Result<(), MetadataProjectionError> {
        if current.is_hidden {
            let listed = registry_delete_entries(record);
            rows.retain(|(space, key, _)| !listed.contains(&(*space, key.clone())));
            rows.push(hidden_record_entry(record)?);
        }
        self.writes.extend(rows);
        Ok(())
    }

    /// Deletes the index rows of the stored entry that `record` leaves behind.
    fn drop_stale(&mut self, current: &Current, record: &MetadataRegistryRecord) {
        if let Some(stored) = &current.registry {
            let stale = stale_index_deletes(stored, record);
            // An earlier event of this batch may have planned such a row, which must not return.
            self.writes
                .retain(|(space, key, _)| !stale.iter().any(|row| *row == (*space, key.clone())));
            self.stale_rows.extend(stale);
        }
    }

    /// Notes the entry that the commit stores, for the events after it and the cache.
    fn enter(&mut self, record: MetadataRegistryRecord) {
        self.registry_cache
            .insert(record.document_id, Some(record.clone()));
        self.projected_records.push(record);
    }

    fn plan_tail(&mut self) {
        if !self.repair_deletes.is_empty() {
            self.tail.push_back(Tail::Repair);
            for document_id in std::mem::take(&mut self.repaired) {
                self.tail.push_back(Tail::Uncache(document_id));
            }
        }
        if !self.writes.is_empty() {
            self.tail.push_back(Tail::Commit);
            self.tail.push_back(Tail::Cache);
        }
        if self.has_outboxes {
            self.tail.push_back(Tail::Wake(Wake::Outbox));
        }
        if self.needs_materialization_drain {
            self.tail.push_back(Tail::Wake(Wake::Materialization));
        }
        for markers in [&self.pending_retries, &self.mint_retries] {
            if !markers.is_empty() {
                self.tail
                    .push_back(Tail::Markers(markers.iter().copied().collect()));
            }
        }
        // A commit takes the markers along, so that no stop leaves one behind a change that is in.
        if !self.pending_deletes.is_empty() && self.writes.is_empty() {
            self.tail.push_back(Tail::Unmark);
        }
        if !self.mint_retries.is_empty() {
            self.tail.push_back(Tail::Wake(Wake::Projection));
        }
    }

    fn next_tail(&mut self) -> ProjectTurn {
        let Some(tail) = self.tail.pop_front() else {
            if let Some(error) = self.failed.take() {
                return Err(error);
            }
            if !self.pending_retries.is_empty() {
                return Err(MetadataProjectionError::ClockSkewDeferred {
                    deferred: self.pending_retries.len(),
                });
            }
            return Ok(Next::Done(self.projected));
        };
        let (call, answer) = match tail {
            Tail::Repair => (
                IoCall::Delete(std::mem::take(&mut self.repair_deletes)),
                Answer::Done,
            ),
            Tail::Uncache(document_id) => (
                metadata_call(MetadataEffect::UncacheRecord { document_id }),
                Answer::Ignored,
            ),
            Tail::Commit => {
                let markers = std::mem::take(&mut self.pending_deletes).into_iter();
                (self.stale_rows).extend(
                    markers.map(|(document, event)| delete_projection_entry(document, event)),
                );
                let graph_iris = (self.projected_records.iter())
                    .map(|record| record.graph_iri.clone())
                    .chain(std::mem::take(&mut self.late_graphs));
                let states = &self.lifecycle_cache;
                let planned = |graph_iri: &String| states.get(graph_iri).copied().flatten();
                let graphs = graph_iris.map(|graph_iri| (graph_iri.clone(), planned(&graph_iri)));
                let graphs = graphs.collect();
                let commit = ProjectionCommitOperation {
                    deletes: std::mem::take(&mut self.stale_rows),
                    writes: std::mem::take(&mut self.writes),
                    graphs,
                    held: (std::mem::take(&mut self.held).into_iter())
                        .map(|((space, key), value)| (space, key, value))
                        .collect(),
                    fence: self.fence.clone(),
                };
                (IoCall::child(commit), Answer::Child)
            }
            Tail::Cache => (
                metadata_call(MetadataEffect::CacheRecords {
                    records: std::mem::take(&mut self.projected_records),
                    generation: self.cache_generation,
                }),
                Answer::Ignored,
            ),
            Tail::Wake(wake) => (effect_call(wake.effect()), Answer::Wake),
            Tail::Markers(targets) => {
                let rows = (targets.iter())
                    .map(|(document_id, event_id)| {
                        (
                            PENDING_PROJECTION_KEYSPACE,
                            pending_projection_key(*document_id, *event_id),
                            ByteView::from(Vec::new()),
                        )
                    })
                    .collect();
                (IoCall::Write(rows), Answer::Done)
            }
            Tail::Unmark => {
                let deletes = std::mem::take(&mut self.pending_deletes)
                    .into_iter()
                    .map(|(document_id, event_id)| delete_projection_entry(document_id, event_id))
                    .collect();
                (IoCall::Delete(deletes), Answer::Done)
            }
        };
        self.finishing = Some(answer);
        Ok(Next::Call(call))
    }

    /// Takes the answer of a tail call; `false` when the commit lost a row the plan rests on and
    /// the events have to be planned again.
    fn tail_answered(
        &mut self,
        expected: Answer,
        answer: Option<IoResult>,
    ) -> Result<bool, MetadataProjectionError> {
        let Some(result) = answer else {
            return Err(MetadataProjectionError::UnexpectedEvent(
                "no answer".to_string(),
            ));
        };
        match expected {
            Answer::Done => result.done()?,
            Answer::Child => match result.child::<(), MetadataProjectionError>()? {
                Err(MetadataProjectionError::Storage(StorageError::TransactionConflict))
                    if self.replans < MAX_REPLANS =>
                {
                    return Ok(false);
                }
                committed => {
                    committed?;
                    self.committed = true;
                }
            },
            Answer::Ignored => {
                let _ = result.event();
            }
            Answer::Wake => {
                if let Ok(Event::Task(aruna_core::task::TaskEvent::Error { message, .. })) =
                    result.event()
                {
                    warn!(%message, "Failed to wake a metadata drain after projection");
                }
            }
        }
        Ok(true)
    }
}

/// Writes a projection's rows in one transaction that reads the graph lifecycle of every
/// projected graph, the rows it was planned from and the bucket fence, so a deletion, a return, a
/// newer event or a departing holder's close conflicts the write instead of being undone by it.
#[derive(Debug, PartialEq)]
pub struct ProjectionCommitOperation {
    /// Go before the writes, which may bring one of these rows back.
    deletes: Vec<(&'static str, ByteView)>,
    writes: Vec<(&'static str, ByteView, ByteView)>,
    /// The graphs of the documents, with the state that the writes were planned for.
    graphs: BTreeMap<String, Option<GraphLifecycleStatus>>,
    /// The rows the writes were planned from, as they were read.
    held: Vec<(&'static str, Key, Option<Value>)>,
    fence: WriteFence,
}

impl Operation for ProjectionCommitOperation {
    type Output = ();
    type Error = MetadataProjectionError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, MetadataProjectionError> {
        if self.graphs.is_empty() {
            return Err(MetadataProjectionError::UnexpectedEvent(
                "metadata projection write missing lifecycle fence".to_string(),
            ));
        }
        let mut reads: Vec<(&'static str, Key)> = (self.graphs.keys())
            .map(|graph_iri| (GRAPH_LIFECYCLE_KEYSPACE, graph_lifecycle_key(graph_iri)))
            .collect();
        reads.extend((self.held.iter()).map(|(space, key, _)| (*space, key.clone())));
        reads.extend(self.fence.reads());
        reads.extend(self.revisions());
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, MetadataProjectionError> {
        if self.writes.is_empty() {
            result.done()?;
            return Ok(Next::Done(()));
        }
        if matches!(result, IoResult::Done) {
            return Ok(Next::Call(IoCall::Write(std::mem::take(&mut self.writes))));
        }
        let read: Vec<Option<Value>> = result.values()?;
        let lifecycle_reads = self.graphs.len();
        let held_reads = lifecycle_reads + self.held.len();
        let fence_end = held_reads + self.fence.reads().len();
        if read.len() != fence_end + self.revisions().len() {
            return Err(MetadataProjectionError::UnexpectedEvent(
                "a short projection fence read".to_string(),
            ));
        }
        let fence_reads: Vec<(Key, Option<Value>)> = (self.fence.reads().into_iter())
            .map(|(_, key)| key)
            .zip(read[held_reads..fence_end].iter().cloned())
            .collect();
        if !self.fence.admits(&fence_reads) {
            return Err(MetadataProjectionError::PlacementFenced);
        }
        for (value, planned) in read[..lifecycle_reads].iter().zip(self.graphs.values()) {
            let state = value.as_deref().map(decode::<GraphLifecycleRecord>);
            if state.transpose()?.map(|record| record.status) != *planned {
                return Err(StorageError::TransactionConflict.into());
            }
        }
        let held = self.held.iter().map(|(_, _, value)| value);
        if !held.eq(&read[lifecycle_reads..held_reads]) {
            return Err(StorageError::TransactionConflict.into());
        }
        self.drop_older(&read[fence_end..])?;
        if !self.deletes.is_empty() {
            return Ok(Next::Call(IoCall::Delete(std::mem::take(
                &mut self.deletes,
            ))));
        }
        Ok(Next::Call(IoCall::Write(std::mem::take(&mut self.writes))))
    }
}

impl ProjectionCommitOperation {
    /// The rows among the writes that name the newest revision of a document.
    fn revisions(&self) -> Vec<Row> {
        let rows = self.writes.iter().filter(|(space, ..)| is_revision(space));
        rows.map(|(space, key, _)| (*space, key.clone())).collect()
    }

    /// Leaves out each revision older than its `stored` one or than another of the writes. The
    /// change still goes out, but one planned late, as by the replay at a start, moves nothing back.
    fn drop_older(&mut self, stored: &[Option<Value>]) -> Result<(), MetadataProjectionError> {
        let mut stored = stored.iter();
        let mut newest = BTreeMap::new();
        for (space, key, value) in std::mem::take(&mut self.writes) {
            if is_revision(space) {
                let read = |row: &Value| shard_revision_value(space, row);
                let row = stored.next().and_then(Option::as_ref).map(read);
                let newest = newest.entry(key.clone()).or_insert(row.transpose()?);
                let revision = Some(read(&value)?);
                if *newest > revision {
                    continue;
                }
                *newest = revision;
            }
            self.writes.push((space, key, value));
        }
        Ok(())
    }
}

fn is_revision(space: &str) -> bool {
    matches!(space, SYNC_REVISION_KEYSPACE | SHARD_MANIFEST_KEYSPACE)
}

/// Reads logged events by their targets and projects them. A marker whose event is gone is an
/// orphan: a drain deletes it, a direct projection fails.
#[derive(Debug, PartialEq)]
pub struct ProjectLoggedOperation {
    targets: Vec<(Ulid, Ulid)>,
    delete_orphans: bool,
    local_node: Option<NodeId>,
    stage: LoggedStage,
    existing: usize,
    /// The projection that runs once the orphan markers are gone.
    project: Option<ProjectEventsOperation>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum LoggedStage {
    Events,
    Orphans,
    Project,
}

/// What a logged projection did: the events it projected and the events it found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoggedProjection {
    pub projected: usize,
    pub existing: usize,
}

impl Operation for ProjectLoggedOperation {
    type Output = LoggedProjection;
    type Error = MetadataProjectionError;

    /// A marker and its event are stored together, so a missing event never comes back.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> LoggedTurn {
        if self.targets.is_empty() {
            return Ok(Next::Done(LoggedProjection {
                projected: 0,
                existing: 0,
            }));
        }
        let reads = (self.targets.iter())
            .flat_map(|(document_id, event_id)| logged_event_reads(*document_id, *event_id))
            .collect();
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> LoggedTurn {
        match self.stage {
            LoggedStage::Events => self.events_read(result),
            LoggedStage::Orphans => {
                result.done()?;
                let project = self.project.take().ok_or_else(|| {
                    MetadataProjectionError::UnexpectedEvent("the projection is missing".into())
                })?;
                self.stage = LoggedStage::Project;
                Ok(Next::Call(IoCall::child(project)))
            }
            LoggedStage::Project => {
                let projected = result.child::<usize, MetadataProjectionError>()??;
                Ok(Next::Done(LoggedProjection {
                    projected,
                    existing: self.existing,
                }))
            }
        }
    }
}

impl ProjectLoggedOperation {
    pub fn new(
        targets: impl IntoIterator<Item = (Ulid, Ulid)>,
        delete_orphans: bool,
        local_node: Option<NodeId>,
    ) -> Self {
        let mut seen = BTreeSet::new();
        let targets = targets
            .into_iter()
            .filter(|target| seen.insert(*target))
            .collect();
        Self {
            targets,
            delete_orphans,
            local_node,
            stage: LoggedStage::Events,
            existing: 0,
            project: None,
        }
    }

    fn events_read(&mut self, result: IoResult) -> LoggedTurn {
        let mut read = result.values()?.into_iter();
        let mut events = Vec::new();
        let mut orphans = Vec::new();
        for (document_id, event_id) in self.targets.iter().copied() {
            let Some(value) = logged_event_value(event_id, &mut read) else {
                if !self.delete_orphans {
                    return Err(MetadataProjectionError::CreateEventMissing {
                        document_id,
                        event_id,
                    });
                }
                warn!(%document_id, %event_id, "Deleting orphan metadata pending projection marker");
                orphans.push(delete_projection_entry(document_id, event_id));
                continue;
            };
            let event: MetadataEventRecord = decode(&value)?;
            if event.record.document_id != document_id || event.event_id != event_id {
                return Err(MetadataProjectionError::UnexpectedEvent(format!(
                    "metadata create event log target {document_id}/{event_id} did not match payload {}/{}",
                    event.record.document_id, event.event_id
                )));
            }
            events.push(event);
        }
        self.existing = events.len();
        let project = ProjectEventsOperation::new(events, self.local_node);
        if orphans.is_empty() {
            self.stage = LoggedStage::Project;
            return Ok(Next::Call(IoCall::child(project)));
        }
        self.project = Some(project);
        self.stage = LoggedStage::Orphans;
        Ok(Next::Call(IoCall::Delete(orphans)))
    }
}

/// One drain pass of the pending projection queue: projects the events of the first page of
/// markers and deletes malformed and orphan markers. Events a queued applied batch owns stay for
/// the applied drain, which projects them in acceptance order; a page of only those reads on.
#[derive(Debug, PartialEq)]
pub struct DrainProjectionOperation {
    local_node: Option<NodeId>,
    stage: DrainStage,
    has_more: bool,
    after: Option<Key>,
    /// Markers left for the applied drain; they count as examined.
    deferred: usize,
    /// Events stamped too far ahead, which wait for the next run.
    skewed: usize,
}

#[derive(Debug, PartialEq)]
enum DrainStage {
    Page,
    Malformed(Vec<(Ulid, Ulid)>),
    Owned(Vec<(Ulid, Ulid)>),
    Project,
}

/// What one drain pass did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingProjectionResult {
    pub markers_examined: usize,
    pub projected: usize,
    pub has_more: bool,
}

impl Operation for DrainProjectionOperation {
    type Output = PendingProjectionResult;
    type Error = MetadataProjectionError;

    /// Only markers with a malformed key are deleted here, and nobody writes those.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> DrainTurn {
        self.page()
    }

    fn next(&mut self, result: IoResult) -> DrainTurn {
        match std::mem::replace(&mut self.stage, DrainStage::Project) {
            DrainStage::Page => {
                let (rows, next) = result.page()?;
                self.has_more = next.is_some();
                self.after = next;
                let mut targets = Vec::with_capacity(rows.len());
                let mut malformed = Vec::new();
                for (key, _) in rows {
                    match pending_projection_target(key.as_ref()) {
                        Some(target) => targets.push(target),
                        None => {
                            warn!(key = ?key.to_vec(), "Deleting malformed metadata pending projection marker");
                            malformed.push((PENDING_PROJECTION_KEYSPACE, key));
                        }
                    }
                }
                if malformed.is_empty() {
                    return self.check_owned(targets);
                }
                self.stage = DrainStage::Malformed(targets);
                Ok(Next::Call(IoCall::Delete(malformed)))
            }
            DrainStage::Malformed(targets) => {
                result.done()?;
                self.check_owned(targets)
            }
            DrainStage::Owned(mut targets) => {
                let owned = result.child::<Owned, IoError>()??;
                let examined = targets.len();
                targets.retain(|target| !owned.contains(target));
                self.deferred = self.deferred.saturating_add(examined - targets.len());
                if targets.is_empty() && self.has_more {
                    return self.page();
                }
                self.project(targets)
            }
            DrainStage::Project => {
                let logged = match result.child::<LoggedProjection, MetadataProjectionError>()? {
                    Err(MetadataProjectionError::ClockSkewDeferred { deferred }) => {
                        self.skewed = self.skewed.saturating_add(deferred);
                        None
                    }
                    logged => Some(logged?),
                };
                // The markers behind an event that waits do not wait with it.
                if self.skewed > 0 && self.has_more {
                    return self.page();
                }
                let Some(logged) = logged.filter(|_| self.skewed == 0) else {
                    let deferred = self.skewed;
                    return Err(MetadataProjectionError::ClockSkewDeferred { deferred });
                };
                Ok(Next::Done(PendingProjectionResult {
                    markers_examined: logged.existing.saturating_add(self.deferred),
                    projected: logged.projected,
                    has_more: self.has_more,
                }))
            }
        }
    }
}

impl DrainProjectionOperation {
    pub fn new(local_node: Option<NodeId>) -> Self {
        Self {
            local_node,
            stage: DrainStage::Page,
            has_more: false,
            after: None,
            deferred: 0,
            skewed: 0,
        }
    }

    fn page(&mut self) -> DrainTurn {
        self.stage = DrainStage::Page;
        Ok(Next::Call(IoCall::Page {
            space: PENDING_PROJECTION_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.after.clone(),
            limit: PROJECTION_PAGE_SIZE,
        }))
    }

    fn check_owned(&mut self, targets: Vec<(Ulid, Ulid)>) -> DrainTurn {
        if targets.is_empty() {
            return self.project(targets);
        }
        let owned = OwnedEventsOperation::new(targets.iter().map(|(document_id, _)| *document_id));
        self.stage = DrainStage::Owned(targets);
        Ok(Next::Call(IoCall::child(owned)))
    }

    fn project(&mut self, targets: Vec<(Ulid, Ulid)>) -> DrainTurn {
        self.stage = DrainStage::Project;
        let logged = ProjectLoggedOperation::new(targets, true, self.local_node);
        Ok(Next::Call(IoCall::child(logged)))
    }
}

/// Replays one page of the event log into the projection; answers what it projected and where
/// the next page starts, so a shell can stop at a page boundary. Events a queued applied batch
/// owns are left to the applied drain. A document whose entry this node moved aside stays out.
#[derive(Debug, PartialEq)]
pub struct ReplayPageOperation {
    after: Option<Key>,
    local_node: Option<NodeId>,
    next: Option<Key>,
    /// The page's events while the entries moved aside are read.
    page: Option<Vec<MetadataEventRecord>>,
    /// The page's events while the owned ones are looked up.
    events: Option<Vec<MetadataEventRecord>>,
    projecting: bool,
}

impl Operation for ReplayPageOperation {
    type Output = (usize, Option<Key>);
    type Error = MetadataProjectionError;

    fn first(&mut self) -> Result<Next<Self::Output>, MetadataProjectionError> {
        Ok(Next::Call(IoCall::Page {
            space: EVENT_LOG_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.after.clone(),
            limit: REPLAY_PAGE_SIZE,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, MetadataProjectionError> {
        if self.projecting {
            let projected = match result.child::<usize, MetadataProjectionError>()? {
                // The others of the page are projected, and the markers of these stay for the drain.
                Err(MetadataProjectionError::ClockSkewDeferred { deferred }) => {
                    warn!(
                        deferred,
                        "Replay leaves events stamped too far ahead for later"
                    );
                    0
                }
                projected => projected?,
            };
            return Ok(Next::Done((projected, self.next.take())));
        }
        if let Some(mut events) = self.events.take() {
            let owned = result.child::<Owned, IoError>()??;
            events.retain(|event| !owned.contains(&(event.record.document_id, event.event_id)));
            self.projecting = true;
            let project = ProjectEventsOperation::new(events, self.local_node);
            return Ok(Next::Call(IoCall::child(project)));
        }
        if let Some(mut events) = self.page.take() {
            // Nobody tells this node any more what became of such a document, and its entry returns
            // with the shard. An event that still waits has a marker for the drain.
            let mut left = result.values()?.into_iter();
            events.retain(|_| left.next().is_some_and(|row| row.is_none()));
            let documents = events.iter().map(|event| event.record.document_id);
            let owned = OwnedEventsOperation::new(documents);
            self.events = Some(events);
            return Ok(Next::Call(IoCall::child(owned)));
        }
        let (rows, next) = result.page()?;
        self.next = next;
        let events = (rows.iter())
            .map(|(_, value)| decode::<MetadataEventRecord>(value))
            .collect::<Result<Vec<_>, _>>()?;
        let left = events.iter().map(|event| {
            let key = left_record_key(&event.record.placement, event.record.document_id);
            (LEFT_RECORD_KEYSPACE, key)
        });
        let reads = left.collect();
        self.page = Some(events);
        Ok(Next::Call(IoCall::Read(reads)))
    }
}

impl ReplayPageOperation {
    pub fn new(after: Option<Key>, local_node: Option<NodeId>) -> Self {
        Self {
            after,
            local_node,
            next: None,
            page: None,
            events: None,
            projecting: false,
        }
    }
}

/// Whether a batch's dot is in the local graph; a node without the graph store has nothing to
/// apply, and a deleted graph applies nothing more.
#[derive(Debug, PartialEq)]
pub struct DotAppliedOperation {
    graph_iri: String,
    actor: [u8; 32],
    counter: u64,
}

impl Operation for DotAppliedOperation {
    type Output = bool;
    type Error = MetadataProjectionError;

    fn first(&mut self) -> Result<Next<bool>, MetadataProjectionError> {
        Ok(Next::Call(metadata_call(MetadataEffect::ContainsDot {
            graph_iri: self.graph_iri.clone(),
            actor: self.actor,
            counter: self.counter,
        })))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, MetadataProjectionError> {
        Ok(Next::Done(dot_answer(result.event()?)?))
    }
}

impl DotAppliedOperation {
    pub fn new(graph_iri: &str, batch: &aruna_core::metadata::MetadataBatch) -> Self {
        Self {
            graph_iri: graph_iri.to_string(),
            actor: batch.actor,
            counter: batch.counter,
        }
    }
}

/// Wakes the projection drain after `after`; the runner persists the timer first.
#[derive(Debug, PartialEq)]
pub struct ProjectionWakeOperation {
    after: Duration,
}

impl Operation for ProjectionWakeOperation {
    type Output = ();
    type Error = MetadataProjectionError;

    fn first(&mut self) -> Result<Next<()>, MetadataProjectionError> {
        Ok(Next::Call(effect_call(schedule_projection(self.after))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, MetadataProjectionError> {
        match result.event()? {
            Event::Task(aruna_core::task::TaskEvent::Error { message, .. }) => {
                Err(MetadataProjectionError::UnexpectedEvent(message))
            }
            _ => Ok(Next::Done(())),
        }
    }
}

impl ProjectionWakeOperation {
    pub fn new(after: Duration) -> Self {
        Self { after }
    }
}

/// Arms the projection drain at start when a pending marker survived the restart.
#[derive(Debug, PartialEq)]
pub struct ProjectionTimerOperation {
    waking: bool,
}

impl Operation for ProjectionTimerOperation {
    type Output = ();
    type Error = MetadataProjectionError;

    fn first(&mut self) -> Result<Next<()>, MetadataProjectionError> {
        Ok(Next::Call(IoCall::Page {
            space: PENDING_PROJECTION_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: None,
            limit: 1,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, MetadataProjectionError> {
        if self.waking {
            if let Event::Task(aruna_core::task::TaskEvent::Error { message, .. }) =
                result.event()?
            {
                warn!(message = %message, "Failed to restore metadata projection timer");
            }
            return Ok(Next::Done(()));
        }
        let (rows, _) = result.page()?;
        if rows.is_empty() {
            return Ok(Next::Done(()));
        }
        self.waking = true;
        Ok(Next::Call(effect_call(schedule_projection(Duration::ZERO))))
    }
}

impl ProjectionTimerOperation {
    pub fn new() -> Self {
        Self { waking: false }
    }
}

impl Default for ProjectionTimerOperation {
    fn default() -> Self {
        Self::new()
    }
}

/// One projection timer run: drains a page of pending markers. Outputs when the timer runs again.
/// An empty queue ends it: an event commits with its marker, and node start replays the whole log
/// for one logged without.
#[derive(Clone, Debug, PartialEq)]
pub struct ProjectionRunOperation {
    local_node: Option<NodeId>,
}

impl Operation for ProjectionRunOperation {
    type Output = Option<Duration>;
    type Error = IoError;

    fn first(&mut self) -> RunTurn {
        let drain = DrainProjectionOperation::new(self.local_node);
        Ok(Next::Call(IoCall::child(drain)))
    }

    fn next(&mut self, result: IoResult) -> RunTurn {
        match result.child::<PendingProjectionResult, MetadataProjectionError>()? {
            Ok(drained) if drained.has_more => Ok(Next::Done(Some(Duration::ZERO))),
            Ok(_) => Ok(Next::Done(None)),
            Err(error) => {
                warn!(%error, "Failed to drain metadata projection queue");
                Ok(Next::Done(Some(PROJECTION_RETRY_AFTER)))
            }
        }
    }
}

impl ProjectionRunOperation {
    pub fn new(local_node: Option<NodeId>) -> Self {
        Self { local_node }
    }
}

/// The rows the steps of one event may read. A step that needs another one, such as the marker of
/// an event authored here, still asks for it alone.
fn event_rows(event: &MetadataEventRecord, now_ms: u64) -> Vec<Row> {
    let document_id = event.record.document_id;
    let mut rows = vec![
        (
            GRAPH_LIFECYCLE_KEYSPACE,
            graph_lifecycle_key(&event.record.graph_iri),
        ),
        (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id)),
        (
            LEFT_RECORD_KEYSPACE,
            left_record_key(&event.record.placement, document_id),
        ),
        (
            MATERIALIZATION_STATUS_KEYSPACE,
            materialization_status_key(document_id),
        ),
        (
            COMMIT_MESSAGE_KEYSPACE,
            document_event_key(document_id, event.event_id),
        ),
    ];
    if let Some(source) = SourceEvent::from_metadata(event, now_ms) {
        rows.extend(journaled_rows(event, &source));
    }
    rows
}

/// The rows that say an event is journaled: its audit row, or its source-id row.
fn journaled_rows(event: &MetadataEventRecord, source: &SourceEvent) -> [Row; 2] {
    let record = &event.record;
    let audit = metadata_audit_key(record.group_id, record.document_id, event.event_id);
    let source = Key::from(source_key(&source.source));
    [
        (METADATA_AUDIT_KEYSPACE, audit),
        (EVENT_JOURNAL_KEYSPACE, source),
    ]
}

/// Whether the entry lists other holders than its event. The entry of a newer event keeps its own,
/// so an older one is not planned again each time it arrives.
fn holders_changed(current: &Current) -> bool {
    let event = &current.event;
    (current.registry.as_ref()).is_some_and(|stored| {
        stored.freshness() <= (event.event_id, event.record.updated_at_ms)
            && stored.holder_node_ids != event.record.holder_node_ids
    })
}

fn mapping_row(document_id: Ulid) -> Row {
    let key = Key::from(persistent_id_key(document_id));
    (ID_MAPPING_KEYSPACE, key)
}

fn exceeds_clock_skew(event: &MetadataEventRecord, now_ms: u64, max_skew_ms: u64) -> bool {
    let limit = now_ms.saturating_add(max_skew_ms);
    event.record.updated_at_ms > limit || event.occurred_at_ms > limit
}

/// Sorts the holders an event carries: the create event freezes its origins, so replays never
/// mint new holders.
fn expand_event_holders(mut event: MetadataEventRecord) -> MetadataEventRecord {
    event.record.last_event_id = event.event_id;
    let mut holders = event.record.holder_node_ids.clone();
    sort_node_ids(&mut holders);
    event.record.holder_node_ids = holders;
    event
}

/// A realm config read result where a missing config is `None`.
fn optional_config(
    result: Result<RealmConfigDocument, GetConfigError>,
) -> Result<Option<RealmConfigDocument>, MetadataProjectionError> {
    match result {
        Ok(config) => Ok(Some(config)),
        Err(GetConfigError::DocumentNotFound) => Ok(None),
        Err(GetConfigError::StorageError(error)) => Err(error.into()),
        Err(GetConfigError::ConversionError(error)) => Err(error.into()),
        Err(other) => Err(MetadataProjectionError::UnexpectedEvent(other.to_string())),
    }
}

/// Whether a batch's dot is in the graph; a node without the graph store has nothing to apply.
fn dot_answer(event: Event) -> Result<bool, MetadataProjectionError> {
    match event {
        Event::Metadata(MetadataEvent::ContainsDotResult { contains, .. }) => Ok(contains),
        Event::Metadata(MetadataEvent::Error {
            error: MetadataError::HandleMissing,
            ..
        }) => Ok(true),
        Event::Metadata(MetadataEvent::Error { error, .. }) => Err(error.into()),
        other => Err(MetadataProjectionError::UnexpectedEvent(
            other.label().to_string(),
        )),
    }
}

fn author_message_read(event: &MetadataEventRecord) -> IoCall {
    let key = document_event_key(event.record.document_id, event.event_id);
    read_row(COMMIT_MESSAGE_KEYSPACE, key)
}

fn message_value(result: IoResult) -> Result<Option<String>, MetadataProjectionError> {
    result
        .value()?
        .map(|bytes| decode::<String>(&bytes))
        .transpose()
}

fn effect_call(effect: Effect) -> IoCall {
    IoCall::Effect(Box::new(effect))
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, MetadataProjectionError> {
    Ok(postcard::from_bytes(bytes).map_err(ConversionError::from)?)
}

#[cfg(test)]
#[path = "projection_tests.rs"]
mod tests;
