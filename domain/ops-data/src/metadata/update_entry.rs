//! Runs a metadata document update under this node's per-document hold, once the graph here holds
//! what the update changes, and keeps the registry cache in step.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::ConversionError;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DEAD_LETTER_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, DOCUMENT_JOB_KEYSPACE, EVENT_LOG_KEYSPACE,
    MATERIALIZATION_STATUS_KEYSPACE, PENDING_PROJECTION_KEYSPACE,
};
use aruna_core::metadata::{
    MaterializationState, MaterializationStatusRecord, MetadataEffect, MetadataError,
    MetadataEvent, MetadataEventPayload, MetadataEventRecord, deterministic_materialization_actor,
};
use aruna_core::operation::{HoldScope, Operation};
use aruna_core::rows::read_row;
use aruna_core::storage_entries::{
    document_job_prefix, event_log_prefix, logged_event_reads, logged_event_value,
    materialization_status_key, metadata_document_key, pending_projection_target,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::Key;
use std::time::Duration;
use ulid::Ulid;

use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::profile::rules::stale_status;
use crate::metadata::profile::validation::{
    MetadataProfilePreview, ProfileAssessOperation, submission_verdict,
};
use crate::metadata::update_document::{UpdateDocumentError, UpdateDocumentOperation};
use aruna_core::metadata::api::UpdateDocumentMutation;

/// Pending projection markers read per page while looking for an unapplied event.
const MARKER_PAGE: usize = 100;
/// How long a change waits for its turn and for the graph here, before its caller has to retry.
const TURN_LIMIT_MS: u64 = 10_000;
const FIRST_WAIT: Duration = Duration::from_millis(10);
const LONGEST_WAIT: Duration = Duration::from_millis(160);

type BaseTurn = Result<Next<()>, UpdateDocumentError>;

type EntryTurn = Result<Next<MetadataRegistryRecord>, UpdateDocumentError>;

/// A metadata document update from its entry. A change is planned on the graph here, so it waits
/// until that holds every revision this node knows: it could not take back what is missing there.
#[derive(Debug, PartialEq)]
pub struct UpdateEntryOperation {
    turn: Option<TurnOperation>,
}

impl Operation for UpdateEntryOperation {
    type Output = MetadataRegistryRecord;
    type Error = UpdateDocumentError;

    fn stamp(&mut self, now_ms: u64) {
        if let Some(turn) = &mut self.turn {
            turn.until_ms = now_ms.saturating_add(TURN_LIMIT_MS);
        }
    }

    fn first(&mut self) -> EntryTurn {
        let turn = self.turn.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(turn)))
    }

    fn next(&mut self, result: IoResult) -> EntryTurn {
        result
            .child::<MetadataRegistryRecord, UpdateDocumentError>()?
            .map(Next::Done)
    }
}

impl UpdateEntryOperation {
    /// `local_node` is this node on the network, which a Profile fetch needs.
    pub fn new(operation: UpdateDocumentOperation, local_node: Option<NodeId>) -> Self {
        Self {
            turn: Some(TurnOperation {
                operation,
                local_node,
                until_ms: 0,
                now_ms: 0,
                pause: FIRST_WAIT,
            }),
        }
    }

    /// The change without its patience: a graph that is behind refuses it at once.
    #[cfg(test)]
    pub(super) fn impatient(self) -> TurnOperation {
        self.turn.expect("the change has not started")
    }
}

/// One change in the line of its document. Only the first in line looks for the graph, so no
/// change is overtaken and none of the others asks in vain.
#[derive(Debug, PartialEq)]
pub(super) struct TurnOperation {
    operation: UpdateDocumentOperation,
    local_node: Option<NodeId>,
    until_ms: u64,
    now_ms: u64,
    pause: Duration,
}

impl Operation for TurnOperation {
    type Output = MetadataRegistryRecord;
    type Error = UpdateDocumentError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    /// Only for a change that waits for the graph. A checkpoint runs within a build, which the first
    /// in line may be waiting for, and a planned batch would pass its check for a second copy early.
    fn hold_scope(&self) -> Option<HoldScope> {
        let config = &self.operation.config;
        let queued = plans_on_graph(&config.mutation);
        queued.then_some(HoldScope::DocumentTurn(config.document_id))
    }

    fn first(&mut self) -> EntryTurn {
        // The wait is outside of the write hold, which the work on the graph may need too.
        let update = HeldUpdateOperation::new(self.operation.fresh_copy(), self.local_node);
        Ok(Next::Call(IoCall::child(update)))
    }

    fn next(&mut self, result: IoResult) -> EntryTurn {
        if let IoResult::Woke = result {
            return self.first();
        }
        let updated = result.child::<MetadataRegistryRecord, UpdateDocumentError>()?;
        // A checkpoint would hold up the build it runs in; the next one checks the window again.
        let waits = self.hold_scope().is_some() && self.now_ms < self.until_ms;
        if waits && matches!(updated, Err(UpdateDocumentError::GraphPending { .. })) {
            let pause = self.pause;
            self.pause = (pause * 2).min(LONGEST_WAIT);
            return Ok(Next::Call(IoCall::Delay(pause)));
        }
        updated.map(Next::Done)
    }
}

/// One try of an update. It holds this node's writes to the document, so its actor's dots stay in
/// order, checks its base and the Profile verdict, and caches the updated row unless the registry
/// cache changed meanwhile.
#[derive(Debug, PartialEq)]
struct HeldUpdateOperation {
    operation: Option<UpdateDocumentOperation>,
    local_node: Option<NodeId>,
    stage: EntryStage,
    generation: Option<u64>,
    updated: Option<MetadataRegistryRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum EntryStage {
    Ready,
    Validate,
    Generation,
    Update,
    /// The row a public update left, which may hold back readers until its graph is there.
    Row,
    Cache,
}

impl Operation for HeldUpdateOperation {
    type Output = MetadataRegistryRecord;
    type Error = UpdateDocumentError;

    fn hold_scope(&self) -> Option<HoldScope> {
        let operation = self.operation.as_ref()?;
        Some(HoldScope::DocumentWrite(operation.config.document_id))
    }

    fn first(&mut self) -> EntryTurn {
        let config = &self.update()?.config;
        if !plans_on_graph(&config.mutation) {
            return self.validate();
        }
        let ready = match config.expected_revision {
            Some(expected) => ReadyBaseOperation::new(config.document_id, expected),
            None => ReadyBaseOperation::known(config.document_id),
        };
        Ok(Next::Call(IoCall::child(ready)))
    }

    fn next(&mut self, result: IoResult) -> EntryTurn {
        match self.stage {
            EntryStage::Ready => {
                result.child::<(), UpdateDocumentError>()??;
                self.validate()
            }
            EntryStage::Validate => self.validated(result),
            EntryStage::Generation => self.generation_read(result),
            EntryStage::Update => self.updated(result),
            EntryStage::Row => self.cache(result),
            EntryStage::Cache => {
                // The row is committed; a cache that missed it refills from storage.
                let _ = result.event();
                self.done()
            }
        }
    }
}

impl HeldUpdateOperation {
    fn new(operation: UpdateDocumentOperation, local_node: Option<NodeId>) -> Self {
        Self {
            operation: Some(operation),
            local_node,
            stage: EntryStage::Ready,
            generation: None,
            updated: None,
        }
    }

    fn update(&mut self) -> Result<&mut UpdateDocumentOperation, UpdateDocumentError> {
        self.operation
            .as_mut()
            .ok_or_else(|| MetadataError::Backend("the update was already started".into()).into())
    }

    fn validate(&mut self) -> EntryTurn {
        let local_node = self.local_node;
        let operation = self.update()?;
        let document_id = operation.config.document_id;
        match &operation.config.mutation {
            UpdateDocumentMutation::ReplaceRoCrate { jsonld } => {
                let assess = ProfileAssessOperation::write(
                    local_node,
                    document_id,
                    operation.config.group_id,
                    jsonld.clone(),
                );
                self.stage = EntryStage::Validate;
                Ok(Next::Call(IoCall::child(assess)))
            }
            UpdateDocumentMutation::UpsertDataEntity { .. }
            | UpdateDocumentMutation::UpsertContextualEntity { .. }
            | UpdateDocumentMutation::ReplaceDataEntity { .. }
            | UpdateDocumentMutation::RemoveDataEntity { .. }
            | UpdateDocumentMutation::ApplyBatch { .. }
            | UpdateDocumentMutation::Checkpoint => {
                operation.route_profile_status =
                    Some(stale_status(document_id, "dataset_revision_changed"));
                self.read_generation()
            }
        }
    }

    fn validated(&mut self, result: IoResult) -> EntryTurn {
        let assessed = result.child::<MetadataProfilePreview, MetadataError>()?;
        let operation = self.update()?;
        let jsonld = match &operation.config.mutation {
            UpdateDocumentMutation::ReplaceRoCrate { jsonld } => jsonld.as_str(),
            _ => "",
        };
        let status = submission_verdict(assessed, operation.config.document_id, jsonld)?;
        operation.route_profile_status = Some(status);
        self.read_generation()
    }

    /// The cache generation before the update, so a fill that started meanwhile wins.
    fn read_generation(&mut self) -> EntryTurn {
        self.stage = EntryStage::Generation;
        Ok(Next::Call(metadata_call(MetadataEffect::CacheGeneration)))
    }

    fn generation_read(&mut self, result: IoResult) -> EntryTurn {
        // A node without the metadata handle keeps no cache.
        if let Event::Metadata(MetadataEvent::CacheGeneration { generation }) = result.event()? {
            self.generation = Some(generation);
        }
        let operation = self
            .operation
            .take()
            .ok_or_else(|| MetadataError::Backend("the update was already started".into()))?;
        self.stage = EntryStage::Update;
        // A lost commit conflict plans and commits again after a backoff, as a create does.
        let seed = operation.config.document_id.to_bytes();
        let update = IoCall::retry_with(move || operation.fresh_copy(), &seed);
        Ok(Next::Call(update))
    }

    fn updated(&mut self, result: IoResult) -> EntryTurn {
        let updated = result.child::<MetadataRegistryRecord, UpdateDocumentError>()??;
        if self.generation.is_none() {
            return Ok(Next::Done(updated));
        }
        let key = metadata_document_key(updated.document_id);
        self.updated = Some(updated);
        self.stage = EntryStage::Row;
        Ok(Next::Call(read_row(DOCUMENT_INDEX_KEYSPACE, key)))
    }

    /// Caches the row as it is stored; without it the cache refills from storage.
    fn cache(&mut self, result: IoResult) -> EntryTurn {
        let row = result.value().ok().flatten();
        let cache = MetadataEffect::CacheRecords {
            records: (row.iter())
                .filter_map(|row| postcard::from_bytes(row).ok())
                .collect(),
            generation: self.generation,
        };
        self.stage = EntryStage::Cache;
        Ok(Next::Call(metadata_call(cache)))
    }

    fn done(&mut self) -> EntryTurn {
        let updated = (self.updated.take())
            .ok_or_else(|| MetadataError::Backend("the updated row is missing".into()))?;
        Ok(Next::Done(updated))
    }
}

/// Refuses a change this holder cannot plan yet: a named base other than its newest event
/// conflicts; one its graph has not applied (status short of it, event not handed on, job queued)
/// is retryable. The transactional revision check still runs later.
#[derive(Debug, PartialEq)]
pub struct ReadyBaseOperation {
    document_id: Ulid,
    /// The base the change names; without one every event this node knows is its base.
    expected: Option<Ulid>,
    stage: BaseStage,
}

#[derive(Debug, Clone, PartialEq)]
enum BaseStage {
    /// Reading the newest event of the document's log.
    Newest,
    /// Reading the materialization status.
    Status,
    /// Paging the pending projection markers, after the given key.
    Markers,
    /// Reading the logged event of one marker, which it names; the rest of the page waits.
    Marker(Ulid, Vec<Key>, Option<Key>),
    /// Asking the graph whether one marker's event is applied.
    Dot(Ulid, Vec<Key>, Option<Key>),
    /// Looking for a job that is set aside until its next try, from where it goes to the queue.
    Parked,
    /// Reading whether the document is closed, for the event of a job that is set aside.
    Entry(Ulid),
    /// Looking for a queued materialization job.
    Jobs,
}

impl Operation for ReadyBaseOperation {
    type Output = ();
    type Error = UpdateDocumentError;

    fn first(&mut self) -> BaseTurn {
        if self.expected.is_none() {
            return self.markers(None);
        }
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(
            StorageEffect::Last {
                key_space: EVENT_LOG_KEYSPACE,
                prefix: Some(event_log_prefix(self.document_id)),
                txn_id: None,
            },
        )))))
    }

    fn next(&mut self, result: IoResult) -> BaseTurn {
        match std::mem::replace(&mut self.stage, BaseStage::Newest) {
            BaseStage::Newest => self.newest_read(result),
            BaseStage::Status => self.status_read(result),
            BaseStage::Markers => self.markers_read(result),
            BaseStage::Marker(event_id, keys, next) => {
                self.marker_read(result, event_id, (keys, next))
            }
            BaseStage::Dot(event_id, keys, next) => self.dot_read(result, event_id, (keys, next)),
            BaseStage::Parked => {
                let (parked, _) = result.page()?;
                let Some((key, _)) = parked.first() else {
                    return self.jobs(BaseStage::Jobs, DOCUMENT_JOB_KEYSPACE);
                };
                self.stage = BaseStage::Entry(named_event(key));
                let row = metadata_document_key(self.document_id);
                Ok(Next::Call(read_row(DOCUMENT_INDEX_KEYSPACE, row)))
            }
            // An open document goes on without the change that is set aside.
            BaseStage::Entry(parked) => {
                let row = (result.value()?).map(|row| postcard::from_bytes(&row));
                let row: Option<MetadataRegistryRecord> =
                    row.transpose().map_err(ConversionError::from)?;
                match row {
                    Some(row) if !row.public => Err(self.pending(parked)),
                    _ => self.jobs(BaseStage::Jobs, DOCUMENT_JOB_KEYSPACE),
                }
            }
            BaseStage::Jobs => {
                let (queued, _) = result.page()?;
                match queued.first() {
                    Some((key, _)) => Err(self.pending(named_event(key))),
                    None => Ok(Next::Done(())),
                }
            }
        }
    }
}

impl ReadyBaseOperation {
    pub fn new(document_id: Ulid, expected: Ulid) -> Self {
        Self {
            document_id,
            expected: Some(expected),
            stage: BaseStage::Newest,
        }
    }

    /// The check for a change that names no base.
    fn known(document_id: Ulid) -> Self {
        Self {
            document_id,
            expected: None,
            stage: BaseStage::Markers,
        }
    }

    /// The graph has not applied `event_id` of the base yet.
    fn pending(&self, event_id: Ulid) -> UpdateDocumentError {
        UpdateDocumentError::GraphPending {
            expected: self.expected.unwrap_or(event_id),
        }
    }

    fn newest_read(&mut self, result: IoResult) -> BaseTurn {
        let (rows, _) = result.page()?;
        let current = rows.first().and_then(|(key, value)| match key.get(16..32) {
            Some(event_id) => <[u8; 16]>::try_from(event_id).ok().map(Ulid::from_bytes),
            // The create's key names no event.
            None => (postcard::from_bytes::<MetadataEventRecord>(value).ok())
                .map(|event| event.event_id),
        });
        let current = current.unwrap_or(Ulid::nil());
        if let Some(expected) = self.expected.filter(|expected| *expected != current) {
            return Err(UpdateDocumentError::RevisionConflict { expected, current });
        }
        self.stage = BaseStage::Status;
        let key = materialization_status_key(self.document_id);
        Ok(Next::Call(read_row(MATERIALIZATION_STATUS_KEYSPACE, key)))
    }

    fn status_read(&mut self, result: IoResult) -> BaseTurn {
        let status = result
            .value()?
            .and_then(|bytes| postcard::from_bytes::<MaterializationStatusRecord>(&bytes).ok());
        let expected = self.expected.unwrap_or(Ulid::nil());
        let applied = status.is_some_and(|status| {
            status.state == MaterializationState::Materialized && status.event_id >= expected
        });
        if !applied {
            return Err(self.pending(expected));
        }
        self.markers(None)
    }

    /// A received event keeps its projection marker until the projector has written its
    /// materialization job, so markers read before jobs miss no event moving between them.
    fn markers(&mut self, after: Option<Key>) -> BaseTurn {
        self.stage = BaseStage::Markers;
        Ok(Next::Call(IoCall::Page {
            space: PENDING_PROJECTION_KEYSPACE,
            prefix: event_log_prefix(self.document_id),
            after,
            limit: MARKER_PAGE,
        }))
    }

    fn markers_read(&mut self, result: IoResult) -> BaseTurn {
        let (rows, next) = result.page()?;
        let keys = rows.into_iter().map(|(key, _)| key).collect();
        self.next_marker(keys, next)
    }

    fn next_marker(&mut self, mut keys: Vec<Key>, next: Option<Key>) -> BaseTurn {
        if keys.is_empty() {
            return match next {
                Some(after) => self.markers(Some(after)),
                None => self.jobs(BaseStage::Parked, DEAD_LETTER_KEYSPACE),
            };
        }
        let event_id = named_event(&keys.remove(0));
        self.stage = BaseStage::Marker(event_id, keys, next);
        let reads = logged_event_reads(self.document_id, event_id);
        Ok(Next::Call(IoCall::Read(reads.to_vec())))
    }

    /// A marker of an applied event is only a deferred lifecycle mint; any other one is a change
    /// the graph has not applied.
    fn marker_read(&mut self, result: IoResult, event_id: Ulid, rest: MarkerRest) -> BaseTurn {
        let event = logged_event_value(event_id, &mut result.values()?.into_iter())
            .and_then(|bytes| postcard::from_bytes::<MetadataEventRecord>(&bytes).ok());
        let Some(event) = event else {
            return Err(self.pending(event_id));
        };
        let (actor, counter) = match &event.payload {
            MetadataEventPayload::ApplyBatch { batch, .. } => (batch.actor, batch.counter),
            _ if event.is_create() => (deterministic_materialization_actor(event_id), 1),
            _ => return Err(self.pending(event_id)),
        };
        self.stage = BaseStage::Dot(event_id, rest.0, rest.1);
        let contains = MetadataEffect::ContainsDot {
            graph_iri: event.record.graph_iri,
            actor,
            counter,
        };
        Ok(Next::Call(metadata_call(contains)))
    }

    fn dot_read(&mut self, result: IoResult, event_id: Ulid, rest: MarkerRest) -> BaseTurn {
        match result.event()? {
            Event::Metadata(MetadataEvent::ContainsDotResult { contains: true, .. })
            // A node without the graph store has nothing to wait for.
            | Event::Metadata(MetadataEvent::Error {
                error: MetadataError::HandleMissing,
                ..
            }) => self.next_marker(rest.0, rest.1),
            Event::Metadata(MetadataEvent::ContainsDotResult { contains: false, .. }) => {
                Err(self.pending(event_id))
            }
            Event::Metadata(MetadataEvent::Error { error, .. }) => {
                Err(MetadataError::Backend(error.to_string()).into())
            }
            other => Err(MetadataError::Backend(format!(
                "unexpected dot check answer: {}",
                other.label()
            ))
            .into()),
        }
    }

    fn jobs(&mut self, stage: BaseStage, space: &'static str) -> BaseTurn {
        self.stage = stage;
        Ok(Next::Call(IoCall::Page {
            space,
            prefix: document_job_prefix(self.document_id),
            after: None,
            limit: 1,
        }))
    }
}

/// The markers of a page behind the one in work, and where the next page starts.
type MarkerRest = (Vec<Key>, Option<Key>);

/// The event that the key of a marker or a job names behind its document.
fn named_event(key: &Key) -> Ulid {
    pending_projection_target(key).map_or(Ulid::nil(), |(_, event_id)| event_id)
}

/// Whether a mutation is planned against this holder's graph, so its base must be applied here
/// first.
fn plans_on_graph(mutation: &UpdateDocumentMutation) -> bool {
    matches!(
        mutation,
        UpdateDocumentMutation::ReplaceRoCrate { .. }
            | UpdateDocumentMutation::UpsertDataEntity { .. }
            | UpdateDocumentMutation::UpsertContextualEntity { .. }
            | UpdateDocumentMutation::ReplaceDataEntity { .. }
            | UpdateDocumentMutation::RemoveDataEntity { .. }
    )
}

#[cfg(test)]
mod tests {
    //! Drives the update entry and its readiness check through their calls without I/O.

    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::events::StorageEvent;
    use aruna_core::storage_entries::document_event_key;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::RealmId;

    use crate::metadata::update_document::UpdateDocumentConfig;

    fn document() -> Ulid {
        Ulid::from_parts(3, 3)
    }

    fn expected() -> Ulid {
        Ulid::from_parts(4, 4)
    }

    fn event(event: Event) -> IoResult {
        IoResult::Event(Box::new(event))
    }

    fn newest(event_id: Ulid) -> IoResult {
        let key = document_event_key(document(), event_id);
        event(Event::Storage(StorageEvent::IterResult {
            values: vec![(key, Vec::new().into())],
            next_start_after: None,
        }))
    }

    fn status(event_id: Ulid, state: MaterializationState) -> IoResult {
        let status = MaterializationStatusRecord {
            document_id: document(),
            event_id,
            graph_iri: String::new(),
            context_digest: None,
            dataset_digest: None,
            state,
            attempts: 0,
            failures: 0,
            last_error: None,
            updated_at_ms: 1,
        };
        IoResult::Values(vec![Some(postcard::to_allocvec(&status).unwrap().into())])
    }

    fn page(keys: Vec<Key>) -> IoResult {
        IoResult::Page {
            rows: keys
                .into_iter()
                .map(|key| (key, Vec::new().into()))
                .collect(),
            next: None,
        }
    }

    fn ready_at_markers() -> ReadyBaseOperation {
        let mut ready = ReadyBaseOperation::new(document(), expected());
        ready.first().unwrap();
        ready.next(newest(expected())).unwrap();
        let Ok(Next::Call(IoCall::Page { space, .. })) =
            ready.next(status(expected(), MaterializationState::Materialized))
        else {
            panic!("expected the marker page");
        };
        assert_eq!(space, PENDING_PROJECTION_KEYSPACE);
        ready
    }

    #[test]
    fn stale_base_conflicts() {
        let mut ready = ReadyBaseOperation::new(document(), expected());
        assert!(matches!(ready.first(), Ok(Next::Call(IoCall::Effect(_)))));
        let newer = Ulid::from_parts(5, 5);
        assert_eq!(
            ready.next(newest(newer)),
            Err(UpdateDocumentError::RevisionConflict {
                expected: expected(),
                current: newer,
            })
        );
    }

    #[test]
    fn unapplied_base_pends() {
        let mut ready = ReadyBaseOperation::new(document(), expected());
        ready.first().unwrap();
        ready.next(newest(expected())).unwrap();
        assert_eq!(
            ready.next(status(expected(), MaterializationState::Pending)),
            Err(UpdateDocumentError::GraphPending {
                expected: expected()
            })
        );
    }

    /// Steps on through empty pages to the page of queued jobs.
    fn ready_at_jobs() -> ReadyBaseOperation {
        let mut ready = ready_at_markers();
        for looked in [DEAD_LETTER_KEYSPACE, DOCUMENT_JOB_KEYSPACE] {
            assert_eq!(ready.next(page(Vec::new())), job_page(looked));
        }
        ready
    }

    fn job_page(space: &'static str) -> BaseTurn {
        Ok(Next::Call(IoCall::Page {
            space,
            prefix: document_job_prefix(document()),
            after: None,
            limit: 1,
        }))
    }

    #[test]
    fn applied_base_ready() {
        let mut ready = ready_at_jobs();
        assert_eq!(ready.next(page(Vec::new())), Ok(Next::Done(())));

        let mut queued = ready_at_jobs();
        assert_eq!(
            queued.next(page(vec![Key::from(vec![1])])),
            Err(UpdateDocumentError::GraphPending {
                expected: expected()
            })
        );
    }

    // A change whose build is set aside is missing from the graph. A closed document waits for it,
    // while an open one goes on without it.
    #[test]
    fn closed_base_pends() {
        let aside = || page(vec![document_event_key(document(), Ulid::from_parts(2, 2))]);
        let pending = Err(UpdateDocumentError::GraphPending {
            expected: expected(),
        });
        for (public, answer) in [(false, pending), (true, job_page(DOCUMENT_JOB_KEYSPACE))] {
            let mut ready = ready_at_markers();
            ready.next(page(Vec::new())).unwrap();
            let entry = metadata_document_key(document());
            let read = Next::Call(read_row(DOCUMENT_INDEX_KEYSPACE, entry));
            assert_eq!(ready.next(aside()), Ok(read));
            let row = MetadataRegistryRecord { public, ..record() };
            let row = postcard::to_allocvec(&row).unwrap().into();
            assert_eq!(ready.next(IoResult::Values(vec![Some(row)])), answer);
        }
    }

    #[test]
    fn unprojected_marker_pends() {
        // A marker whose event is no applied batch is a received change not handed on yet.
        let mut ready = ready_at_markers();
        let marker = document_event_key(document(), Ulid::from_parts(6, 6));
        let reads = logged_event_reads(document(), Ulid::from_parts(6, 6));
        assert_eq!(
            ready.next(page(vec![marker])),
            Ok(Next::Call(IoCall::Read(reads.to_vec())))
        );
        assert_eq!(
            ready.next(IoResult::Values(vec![None, None])),
            Err(UpdateDocumentError::GraphPending {
                expected: expected()
            })
        );
    }

    // A change without a named base needs no status, which a refused event leaves behind.
    #[test]
    fn known_base_checked() {
        let mut ready = ReadyBaseOperation::known(document());
        assert_eq!(
            ready.first(),
            ReadyBaseOperation::known(document()).markers(None)
        );
        assert_eq!(ready.next(page(Vec::new())), job_page(DEAD_LETTER_KEYSPACE));
        ready.next(page(Vec::new())).unwrap();
        let waiting = Ulid::from_parts(6, 6);
        assert_eq!(
            ready.next(page(vec![document_event_key(document(), waiting)])),
            Err(UpdateDocumentError::GraphPending { expected: waiting })
        );
    }

    // Each change waits in the line of its document, and the first one for the graph.
    #[test]
    fn update_awaits_graph() {
        let pending = || UpdateDocumentError::GraphPending {
            expected: expected(),
        };
        let refused = || child(Err::<MetadataRegistryRecord, _>(pending()));
        let removal = || UpdateDocumentMutation::RemoveDataEntity { id: "a".into() };
        for base in [None, Some(expected())] {
            let mut entry = UpdateEntryOperation::new(planned(removal(), base), None);
            assert_eq!(
                entry.hold_scope(),
                None,
                "the arrival is noted before the line"
            );
            entry.stamp(5);
            let started = entry.first();
            assert!(matches!(started, Ok(Next::Call(IoCall::Child(_)))));
            let entry = UpdateEntryOperation::new(planned(removal(), base), None);
            let mut turn = entry.impatient();
            turn.until_ms = 5 + TURN_LIMIT_MS;
            let line = Some(HoldScope::DocumentTurn(document()));
            assert_eq!(turn.hold_scope(), line);
            turn.stamp(4 + TURN_LIMIT_MS);
            turn.first().unwrap();
            let waits = [1, 2, 4, 8, 16, 16].map(|factor| FIRST_WAIT * factor);
            for wait in waits {
                assert_eq!(turn.next(refused()), Ok(Next::Call(IoCall::Delay(wait))));
                let again = turn.next(IoResult::Woke);
                assert!(matches!(again, Ok(Next::Call(IoCall::Child(_)))));
            }
            // Who came too long ago gives up at once, so that the line behind moves on.
            turn.stamp(5 + TURN_LIMIT_MS);
            assert_eq!(turn.next(refused()), Err(pending()));
        }
        // A build waits for its checkpoint, so that one neither queues nor waits.
        let checkpoint = planned(UpdateDocumentMutation::Checkpoint, None);
        let mut turn = UpdateEntryOperation::new(checkpoint, None).impatient();
        turn.until_ms = TURN_LIMIT_MS;
        assert_eq!(turn.hold_scope(), None);
        turn.first().unwrap();
        assert_eq!(turn.next(refused()), Err(pending()));
    }

    fn update(
        mutation: UpdateDocumentMutation,
        expected_revision: Option<Ulid>,
    ) -> HeldUpdateOperation {
        HeldUpdateOperation::new(planned(mutation, expected_revision), None)
    }

    fn planned(
        mutation: UpdateDocumentMutation,
        expected_revision: Option<Ulid>,
    ) -> UpdateDocumentOperation {
        let realm_id = RealmId::from_bytes([1; 32]);
        UpdateDocumentOperation::new(UpdateDocumentConfig {
            actor: Actor {
                node_id: iroh::SecretKey::from_bytes(&[2; 32]).public(),
                user_id: aruna_core::user::id::UserId::local(Ulid::from_parts(1, 1), realm_id),
                realm_id,
            },
            group_id: Ulid::from_parts(2, 2),
            document_id: document(),
            public: Some(false),
            mutation,
            expected_revision,
        })
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn record() -> MetadataRegistryRecord {
        MetadataRegistryRecord {
            realm_id: RealmId::from_bytes([1; 32]),
            group_id: Ulid::from_parts(2, 2),
            document_id: document(),
            document_path: "datasets/entry".to_string(),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document()),
            public: false,
            permission_path: String::new(),
            placement: aruna_core::structs::placement::record::PlacementRef::NIL,
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms: 2,
            establishing_event_id: Ulid::from_parts(1, 1),
            last_event_id: expected(),
        }
    }

    #[test]
    fn update_holds_document() {
        let mut entry = update(UpdateDocumentMutation::Checkpoint, None);
        assert_eq!(
            entry.hold_scope(),
            Some(HoldScope::DocumentWrite(document()))
        );
        // A checkpoint plans on no base and carries no Profile verdict.
        assert_eq!(
            entry.first(),
            Ok(Next::Call(metadata_call(MetadataEffect::CacheGeneration)))
        );
        let generation = event(Event::Metadata(MetadataEvent::CacheGeneration {
            generation: 7,
        }));
        assert!(matches!(
            entry.next(generation),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        // The caller hears of its public event; the cache takes the row, which still holds back
        // the new readers.
        let public = || MetadataRegistryRecord {
            public: true,
            ..record()
        };
        let key = metadata_document_key(document());
        assert_eq!(
            entry.next(child(Ok::<_, UpdateDocumentError>(public()))),
            Ok(Next::Call(read_row(DOCUMENT_INDEX_KEYSPACE, key)))
        );
        let row = Some(postcard::to_allocvec(&record()).unwrap().into());
        assert_eq!(
            entry.next(IoResult::Values(vec![row])),
            Ok(Next::Call(metadata_call(MetadataEffect::CacheRecords {
                records: vec![record()],
                generation: Some(7),
            })))
        );
        let cached = event(Event::Metadata(MetadataEvent::CacheGeneration {
            generation: 8,
        }));
        assert_eq!(entry.next(cached), Ok(Next::Done(public())));
    }

    #[test]
    fn uncached_update_done() {
        let mut entry = update(UpdateDocumentMutation::Checkpoint, None);
        entry.first().unwrap();
        let missing = event(Event::Metadata(MetadataEvent::Error {
            graph_iri: None,
            error: MetadataError::HandleMissing,
        }));
        entry.next(missing).unwrap();
        let updated = child(Ok::<_, UpdateDocumentError>(record()));
        assert_eq!(entry.next(updated), Ok(Next::Done(record())));
    }

    #[test]
    fn checked_base_first() {
        let jsonld = r#"{"@id":"./data/file.txt","@type":"File"}"#.to_string();
        let mut entry = update(
            UpdateDocumentMutation::UpsertDataEntity { jsonld },
            Some(expected()),
        );
        assert!(matches!(entry.first(), Ok(Next::Call(IoCall::Child(_)))));
        let pending = || UpdateDocumentError::GraphPending {
            expected: expected(),
        };
        assert_eq!(entry.next(child(Err::<(), _>(pending()))), Err(pending()));
    }
}
