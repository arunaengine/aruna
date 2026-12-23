//! Applies one owner edit to a local replica and queues it for the realm.
//! The holder re-checks authority when the queued edit is forwarded.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::METADATA_ACTOR_KEYSPACE;
use aruna_core::metadata::{
    MetadataActor, MetadataBatch, MetadataBatchSource, MetadataEffect, MetadataError, MetadataEvent,
};
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::storage_entries::{metadata_actor_entry, metadata_actor_key};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_core::user::id::UserId;
use craqle::ActorId;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use crate::device::enqueue_draft::{EnqueueDraftError, EnqueueDraftInput, EnqueueDraftOperation};
use crate::device::publish_queue::{PublishEntry, PublishKind, PublishState};
use crate::device::replica::{ReplicaRecord, mark_edited};
use crate::device::replica_store::{read_replica, store_replica};
use crate::device::sync_status::read_publish_entries;
use crate::metadata::deletion_guard::metadata_call;
use aruna_core::metadata::api::UpdateDocumentMutation;

#[derive(Debug, Error, PartialEq)]
pub enum DeviceEditError {
    #[error("this device holds no usable replica of the document")]
    NoReplica,
    #[error("the device store is unavailable")]
    Unavailable,
    #[error("{0}")]
    Invalid(String),
    #[error("the authoring queue already holds the maximum of {limit} entries")]
    QueueFull { limit: usize },
}

impl From<IoError> for DeviceEditError {
    fn from(_: IoError) -> Self {
        Self::Unavailable
    }
}

/// Applies one edit to the local replica and queues it for the realm. The holder merges the
/// same craqle batch so both sides converge; the drain confirms the record.
pub fn apply_local_edit(
    owner: UserId,
    node_id: NodeId,
    replica: &ReplicaRecord,
    mutation: UpdateDocumentMutation,
    issued_at: u64,
) -> ApplyEditOperation {
    ApplyEditOperation {
        owner,
        node_id,
        replica: replica.clone(),
        authored: authored_source(mutation),
        issued_at,
        step: EditStep::Actor,
        record: replica.record.as_deref().cloned(),
        pending: None,
        batch: None,
        now_ms: 0,
        ids: IdMint::default(),
    }
}

#[derive(Debug, PartialEq)]
pub struct ApplyEditOperation {
    owner: UserId,
    node_id: NodeId,
    replica: ReplicaRecord,
    authored: Option<MetadataBatchSource>,
    issued_at: u64,
    step: EditStep,
    record: Option<MetadataRegistryRecord>,
    pending: Option<(MetadataActor, Ulid)>,
    batch: Option<MetadataBatch>,
    now_ms: u64,
    ids: IdMint,
}

/// What the pending call of an offline edit answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EditStep {
    Actor,
    Plan,
    Queue,
    Merge,
    Flush,
    Current,
    Render,
    Store,
    Arm,
}

type EditTurn = Result<Next<MetadataRegistryRecord>, DeviceEditError>;

impl Operation for ApplyEditOperation {
    type Output = MetadataRegistryRecord;
    type Error = DeviceEditError;

    fn hold_scope(&self) -> Option<HoldScope> {
        let record = self.record.as_ref()?;
        Some(HoldScope::DocumentWrite(record.document_id))
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> EditTurn {
        let document_id = (self.record.as_ref())
            .ok_or(DeviceEditError::NoReplica)?
            .document_id;
        if self.authored.is_none() {
            let reason = "this mutation is not authored on a device".to_string();
            return Err(DeviceEditError::Invalid(reason));
        }
        Ok(Next::Call(actor_call(document_id)))
    }

    fn next(&mut self, result: IoResult) -> EditTurn {
        match self.step {
            EditStep::Actor => self.plan(actor_answer(result)?),
            EditStep::Plan => self.queue(metadata_event(result)?),
            EditStep::Queue => match result.child::<PublishEntry, EnqueueDraftError>()? {
                Ok(_) => {
                    mark_edited(&mut self.replica);
                    self.merge()
                }
                Err(EnqueueDraftError::QueueFull { limit }) => {
                    Err(DeviceEditError::QueueFull { limit })
                }
                Err(error) => {
                    warn!(%error, "Could not queue an offline edit");
                    Err(DeviceEditError::Unavailable)
                }
            },
            EditStep::Merge => match metadata_event(result)? {
                MetadataEvent::BatchMerged { .. } => {
                    self.step = EditStep::Flush;
                    Ok(Next::Call(metadata_call(MetadataEffect::FlushGraph)))
                }
                other => {
                    warn!(event = ?other, "A queued offline edit did not apply");
                    Err(DeviceEditError::Unavailable)
                }
            },
            // Best effort: a failure leaves exactly the queued work the replay covers.
            EditStep::Flush => {
                warn_unflushed(&metadata_event(result)?);
                self.step = EditStep::Current;
                let current = read_replica(self.record()?.document_id);
                Ok(Next::Call(IoCall::child(current)))
            }
            // The caller read the replica before this hold; a discard may have changed it since.
            EditStep::Current => {
                if let Ok(Some(current)) = result.child::<Option<ReplicaRecord>, IoError>()? {
                    self.replica = current;
                }
                self.step = EditStep::Render;
                let render = render(&self.record()?.graph_iri);
                Ok(Next::Call(IoCall::child(render)))
            }
            EditStep::Render => self.store(result.child::<String, DeviceEditError>()??),
            EditStep::Store => {
                result.child::<(), IoError>()?.ok();
                self.step = EditStep::Arm;
                let arm = TaskEffect::ScheduleIdleTimer {
                    key: TaskKey::DrainDeviceIntake,
                    after: Duration::ZERO,
                };
                Ok(Next::Call(IoCall::from(Effect::Task(arm))))
            }
            // Wakes the publish drain so a reachable realm sees the edit at once.
            EditStep::Arm => {
                if let Event::Task(TaskEvent::Error { message, .. }) = result.event()? {
                    warn!(%message, "Failed to arm the device publish drain");
                }
                Ok(Next::Done(self.record.take().ok_or(IoError::Unfinished)?))
            }
        }
    }
}

impl ApplyEditOperation {
    fn record(&self) -> Result<&MetadataRegistryRecord, IoError> {
        self.record.as_ref().ok_or(IoError::Unfinished)
    }

    fn authored(&self) -> Result<&MetadataBatchSource, IoError> {
        self.authored.as_ref().ok_or(IoError::Unfinished)
    }

    /// Picks the next dot of this device's actor and plans the edit without changing the graph.
    fn plan(&mut self, current: Option<MetadataActor>) -> EditTurn {
        let mut draft_id = self.ids.mint(self.now_ms);
        let record = self.record()?;
        if let Some(current) = &current
            && draft_id <= current.last_event_id
        {
            draft_id =
                (current.last_event_id.increment()).map_err(|_| DeviceEditError::Unavailable)?;
        }
        let document_id = record.document_id;
        let actor = MetadataActor::next(current.as_ref(), document_id, self.node_id, draft_id)
            .ok_or(DeviceEditError::Unavailable)?;
        let plan = MetadataEffect::PlanBatch {
            graph_iri: record.graph_iri.clone(),
            actor: actor.actor,
            counter: actor.counter,
            source: self.authored()?.clone(),
        };
        self.pending = Some((actor, draft_id));
        self.step = EditStep::Plan;
        Ok(Next::Call(metadata_call(plan)))
    }

    /// Queues the planned batch durably; holders never get refused dots, so a new edit must
    /// not wait for them.
    fn queue(&mut self, event: MetadataEvent) -> EditTurn {
        let mut batch = match event {
            MetadataEvent::BatchPlanned { batch, .. } => batch,
            MetadataEvent::Error {
                error: MetadataError::InvalidInput(message),
                ..
            } => return Err(DeviceEditError::Invalid(message)),
            MetadataEvent::Error {
                error: MetadataError::Validation(violations),
                ..
            } => return Err(DeviceEditError::Invalid(format!("{violations:?}"))),
            other => {
                let document_id = self.record()?.document_id;
                warn!(%document_id, event = ?other, "An offline edit could not be planned");
                return Err(DeviceEditError::Unavailable);
            }
        };
        let (actor, draft_id) = self.pending.take().ok_or(IoError::Unfinished)?;
        actor.strip(&mut batch.base_clock);
        let authored = self.authored()?.clone();
        let entry = PublishEntry::edit(
            draft_id,
            self.owner,
            self.record()?,
            batch.clone(),
            authored,
            self.now_ms,
        );
        let enqueue = EnqueueDraftOperation::new(EnqueueDraftInput { entry })
            .with_actor(actor)
            .with_replica(self.replica.clone())
            .with_fence(self.issued_at);
        self.batch = Some(batch);
        self.step = EditStep::Queue;
        Ok(Next::Call(IoCall::retry(enqueue, &draft_id.to_bytes())))
    }

    fn merge(&mut self) -> EditTurn {
        let batch = self.batch.as_ref().ok_or(IoError::Unfinished)?;
        let merge = MetadataEffect::MergeBatch {
            graph_iri: batch.graph_iri.clone(),
            batch: batch.clone(),
        };
        self.step = EditStep::Merge;
        Ok(Next::Call(metadata_call(merge)))
    }

    /// Stores the replica with the merged graph this device displays from now on. The edit was
    /// counted when it was queued.
    fn store(&mut self, jsonld: String) -> EditTurn {
        let record = self.record()?.clone();
        let batch = self.batch.as_ref().ok_or(IoError::Unfinished)?;
        let mut local_clock = batch.base_clock.clone();
        local_clock.advance(ActorId::from_bytes(batch.actor), batch.counter);
        let mut edited = self.replica.clone();
        edited.record = Some(Box::new(record));
        edited.local_clock = local_clock;
        edited.dataset_digest = craqle::canonicalize_jsonld(&jsonld)
            .ok()
            .map(|canonical| canonical.digest);
        edited.displayed_jsonld = jsonld;
        self.step = EditStep::Store;
        Ok(Next::Call(IoCall::child(store_replica(&edited))))
    }
}

/// This device's CRDT actor for the document, if it edited the document before.
pub(super) fn read_actor(document_id: Ulid) -> ReadActorOperation {
    ReadActorOperation { document_id }
}

#[derive(Debug, PartialEq)]
pub(super) struct ReadActorOperation {
    document_id: Ulid,
}

impl Operation for ReadActorOperation {
    type Output = Option<MetadataActor>;
    type Error = DeviceEditError;

    fn first(&mut self) -> Result<Next<Option<MetadataActor>>, DeviceEditError> {
        Ok(Next::Call(actor_call(self.document_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<MetadataActor>>, DeviceEditError> {
        Ok(Next::Done(actor_answer(result)?))
    }
}

/// Marks an edit the realm permanently refused, so later edits start a fresh actor and never
/// depend on it. Outputs whether the actor record was updated.
pub(super) fn reject_edit(document_id: Ulid, dot: ([u8; 32], u64)) -> RejectEditOperation {
    RejectEditOperation {
        document_id,
        dot,
        writing: false,
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct RejectEditOperation {
    document_id: Ulid,
    dot: ([u8; 32], u64),
    writing: bool,
}

impl Operation for RejectEditOperation {
    type Output = bool;
    type Error = IoError;

    fn hold_scope(&self) -> Option<HoldScope> {
        Some(HoldScope::DocumentWrite(self.document_id))
    }

    /// Every change of the actor row runs under the hold.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        Ok(Next::Call(actor_call(self.document_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        if self.writing {
            result.done()?;
            return Ok(Next::Done(true));
        }
        let Ok(Some(mut current)) = actor_answer(result) else {
            return Ok(Next::Done(false));
        };
        current.reject(self.dot.0, self.dot.1);
        let Ok(row) = metadata_actor_entry(&current) else {
            return Ok(Next::Done(false));
        };
        self.writing = true;
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// The render of a graph as this device displays it.
pub(super) fn render(graph_iri: &str) -> RenderGraphOperation {
    RenderGraphOperation {
        graph_iri: graph_iri.to_string(),
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct RenderGraphOperation {
    graph_iri: String,
}

impl Operation for RenderGraphOperation {
    type Output = String;
    type Error = DeviceEditError;

    fn first(&mut self) -> Result<Next<String>, DeviceEditError> {
        let export = MetadataEffect::ExportRoCrate {
            graph_iri: self.graph_iri.clone(),
        };
        Ok(Next::Call(metadata_call(export)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<String>, DeviceEditError> {
        match metadata_event(result)? {
            MetadataEvent::RoCrateExportResult { jsonld, .. } => Ok(Next::Done(jsonld)),
            other => {
                warn!(event = ?other, "Could not render an edited replica");
                Err(DeviceEditError::Unavailable)
            }
        }
    }
}

/// Re-merges every queued edit into this device's replicas, outputting how many applied. A crash
/// between the WAL write and persist can leave the graph behind; merging is idempotent by dot.
pub fn replay_queued_edits() -> ReplayEditsOperation {
    ReplayEditsOperation {
        step: ReplayStep::Entries,
        queue: VecDeque::new(),
        asked: None,
        replayed: 0,
    }
}

#[derive(Debug, PartialEq)]
pub struct ReplayEditsOperation {
    step: ReplayStep,
    queue: VecDeque<PublishEntry>,
    asked: Option<Ulid>,
    replayed: usize,
}

/// What the pending call of replaying edits answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReplayStep {
    Entries,
    Merge,
    Flush,
}

impl Operation for ReplayEditsOperation {
    type Output = usize;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<usize>, IoError> {
        Ok(Next::Call(IoCall::child(read_publish_entries())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<usize>, IoError> {
        match self.step {
            ReplayStep::Entries => {
                let entries = result.child::<Vec<PublishEntry>, IoError>()?;
                self.queue = entries.unwrap_or_default().into();
                self.next_edit()
            }
            ReplayStep::Merge => {
                match metadata_event(result)? {
                    MetadataEvent::BatchMerged { applied, .. } => {
                        self.replayed += usize::from(applied);
                    }
                    other => {
                        let draft_id = self.asked.take();
                        warn!(?draft_id, event = ?other, "Could not replay a queued edit");
                    }
                }
                self.next_edit()
            }
            ReplayStep::Flush => {
                warn_unflushed(&metadata_event(result)?);
                Ok(Next::Done(self.replayed))
            }
        }
    }
}

impl ReplayEditsOperation {
    fn next_edit(&mut self) -> Result<Next<usize>, IoError> {
        while let Some(entry) = self.queue.pop_front() {
            let PublishKind::Edit { batch, .. } = &entry.kind else {
                continue;
            };
            if !replays_edit(&entry) {
                continue;
            }
            let merge = MetadataEffect::MergeBatch {
                graph_iri: batch.graph_iri.clone(),
                batch: (**batch).clone(),
            };
            self.asked = Some(entry.draft_id);
            self.step = ReplayStep::Merge;
            return Ok(Next::Call(metadata_call(merge)));
        }
        if self.replayed == 0 {
            return Ok(Next::Done(0));
        }
        self.step = ReplayStep::Flush;
        Ok(Next::Call(metadata_call(MetadataEffect::FlushGraph)))
    }
}

/// Whether this replica may take the edit locally: the owner selected it, or it is a usable copy
/// the owner read and the owner edits it, and a refresh has left it something to edit.
pub fn accepts_edits(replica: &ReplicaRecord, by_owner: bool) -> bool {
    replica.record.is_some() && (replica.selected || by_owner && replica.serves_reads())
}

fn metadata_event(result: IoResult) -> Result<MetadataEvent, IoError> {
    match result.event()? {
        Event::Metadata(event) => Ok(event),
        other => Err(IoError::Unexpected {
            expected: "Event::Metadata",
            got: other.label(),
        }),
    }
}

fn warn_unflushed(event: &MetadataEvent) {
    if !matches!(event, MetadataEvent::GraphFlushed) {
        warn!(event = ?event, "Could not persist an offline edit's graph");
    }
}

/// The submission behind an edit, or `None` for a mutation only a holder
/// originates.
fn authored_source(mutation: UpdateDocumentMutation) -> Option<MetadataBatchSource> {
    match mutation {
        UpdateDocumentMutation::ReplaceRoCrate { jsonld } => {
            Some(MetadataBatchSource::ReplaceRoCrate { jsonld })
        }
        UpdateDocumentMutation::UpsertDataEntity { jsonld } => {
            Some(MetadataBatchSource::UpsertDataEntity { jsonld })
        }
        UpdateDocumentMutation::UpsertContextualEntity { jsonld } => {
            Some(MetadataBatchSource::UpsertContextualEntity { jsonld })
        }
        _ => None,
    }
}

fn actor_call(document_id: Ulid) -> IoCall {
    read_row(METADATA_ACTOR_KEYSPACE, metadata_actor_key(document_id))
}

fn actor_answer(result: IoResult) -> Result<Option<MetadataActor>, DeviceEditError> {
    result
        .value()?
        .map(|bytes| postcard::from_bytes(&bytes).map_err(|_| DeviceEditError::Unavailable))
        .transpose()
}

/// Whether one queued entry's batch must be re-merged after a restart: only an
/// edit still on its way to the realm, which nothing else restores. A published
/// entry returns by refresh; a parked one is not this device's state.
fn replays_edit(entry: &PublishEntry) -> bool {
    matches!(entry.kind, PublishKind::Edit { .. })
        && matches!(
            entry.state,
            PublishState::Pending { .. } | PublishState::Publishing { .. }
        )
}

#[cfg(test)]
#[path = "edit_tests.rs"]
mod tests;
