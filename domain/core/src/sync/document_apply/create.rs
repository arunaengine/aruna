//! Admits replicated metadata create, update and mapping events of a reconcile pass as one batch.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use byteview::ByteView;
use ulid::Ulid;

use super::cursor::moved_cursor;
use super::events::{ApplyEventPlan, ApplyOutcome};
use super::followups::{FollowUpNode, followup_id, followup_row, order_rows};
use super::quarantine::quarantine_entries;
use super::registry::{
    PidMappingPlan, Returned, Row, accepted_create, create_fence, delete_record, event_logged,
    lifecycle_stale, placement_fence, record_hidden, returned_record, same_create_event,
    validate_metadata_event, want_fences,
};
use super::{ApplyError, PlacementOutcome, Step, invalid};
use crate::deferred_topics::DocumentSyncDependency;
use crate::document::{
    AppliedStep, DocumentChange, DocumentEvent, DocumentReconcileResult, DocumentTarget,
    order_counter_key,
};
use crate::keyspaces::{
    APPLIED_ORDER_KEYSPACE, EVENT_LOG_KEYSPACE, ID_MAPPING_KEYSPACE, PATH_CLAIM_KEYSPACE,
};
use crate::metadata::MetadataEventRecord;
use crate::row_plan::{NeedsRows, PlanRows, PlanStop, Planned, RowPlan};
use crate::storage_entries::{
    commit_message_entry, create_event_key, create_projection_entries, logged_event_key,
    outbox_write_entry, registry_write_entries, shard_revision_entry, shard_revision_read,
};
use crate::structs::execution::notification::{
    NotificationClass, NotificationKind, NotificationRecord, new_outbox_record,
};
use crate::structs::persistent_id::{PersistentIdMapping, persistent_id_key};
use crate::structs::sync_quarantine::{SyncQuarantineIdentity, SyncRejection};
use crate::user::id::UserId;

/// One replicated create or update waiting for the batch's single transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingCreateApply {
    pub identity: SyncQuarantineIdentity,
    /// The event exactly as received, so a reject keeps the genuine envelope.
    pub event: DocumentEvent,
    pub target: DocumentTarget,
    pub record: MetadataEventRecord,
    pub bytes: Vec<u8>,
    pub lifecycle_revision: Option<DocumentChange>,
    /// The author's commit message for the event's ARC snapshot.
    pub message: Option<String>,
    /// The persistent id that became active together with a create.
    pub mapping: Option<PersistentIdMapping>,
}

/// Stores one create event unless a delete or graph tombstone fences it out or the document has
/// another create.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateEventPlan {
    pub event: MetadataEventRecord,
    pub target: DocumentTarget,
    pub bytes: Vec<u8>,
}

impl RowPlan for CreateEventPlan {
    type Output = ();
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<()>> {
        if create_fence(rows, &self.event)? {
            return Ok(Planned::output(()));
        }
        let accepted = accepted_create(rows, self.event.record.document_id)?;
        if self.event.is_create()
            && accepted.is_some_and(|accepted| accepted.event_id != self.event.event_id)
        {
            return Ok(Planned::output(()));
        }
        let writes = vec![(
            self.target.storage_keyspace(),
            logged_event_key(&self.event),
            ByteView::from(self.bytes.clone()),
        )];
        Ok(Planned::changes((), Vec::new(), writes))
    }
}

/// Something a batch run wants the operator to see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateNote {
    pub topic: irokle::TopicId,
    pub document_id: Ulid,
    pub message: String,
}

/// What one create batch did.
#[derive(Debug, Default, PartialEq)]
pub struct CreateBatchOutcome {
    pub accepted: Vec<(DocumentTarget, MetadataEventRecord)>,
    /// Targets of the mapping events that applied.
    pub applied: Vec<DocumentTarget>,
    /// Topics whose events wait for a dependency to replicate.
    pub deferred: Vec<(DocumentSyncDependency, irokle::TopicId)>,
    pub notes: Vec<CreateNote>,
    /// The first event that failed. Its topic keeps its cursor; the other topics moved on.
    pub failed: Option<ApplyError>,
    /// The topics with an event that failed.
    pub failed_topics: BTreeSet<irokle::TopicId>,
    /// Whether it queued notices for users who deleted a document that is back.
    pub notified: bool,
}

/// Applies the mapping events a reconcile pass kept for its end, admits its pending creates and
/// writes the cursors that waited, with the evidence of everything rejected, in one transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateBatchPlan {
    events: Vec<ApplyEventPlan>,
    candidates: Vec<Candidate>,
    cursor_writes: Vec<(irokle::TopicId, Row)>,
    rejections: Vec<SyncRejection>,
    notes: Vec<CreateNote>,
    followups: Option<FollowUpNode>,
}

impl CreateBatchPlan {
    /// Checks each pending event on its own; one with a broken identity is rejected at once.
    pub fn new(
        pending: Vec<PendingCreateApply>,
        cursor_writes: Vec<(irokle::TopicId, Row)>,
        mut rejections: Vec<SyncRejection>,
    ) -> Result<Self, ApplyError> {
        let mut candidates = Vec::with_capacity(pending.len());
        let mut notes = Vec::new();
        for apply in pending {
            if let Err(error) = validate_metadata_event(&apply.record) {
                notes.push(note(
                    &apply,
                    "Rejecting replicated metadata event with inconsistent identity",
                ));
                rejections.push(SyncRejection::new(
                    apply.identity,
                    apply.event,
                    format!("replicated metadata event has an inconsistent identity: {error}"),
                ));
                continue;
            }
            candidates.push(candidate(apply)?);
        }
        Ok(Self {
            events: Vec::new(),
            candidates,
            cursor_writes,
            rejections,
            notes,
            followups: None,
        })
    }

    /// Also applies `events` in their order, before the creates.
    pub fn applying(mut self, events: Vec<ApplyEventPlan>) -> Self {
        self.events = events;
        self
    }

    /// Also writes one follow-up row for `node`'s drain in the same transaction, with the events
    /// it accepts in acceptance order, keyed by their sync identities.
    pub fn queuing(mut self, node: Option<FollowUpNode>) -> Self {
        self.followups = node;
        self
    }

    fn is_empty(&self) -> bool {
        self.events.is_empty()
            && self.candidates.is_empty()
            && self.cursor_writes.is_empty()
            && self.rejections.is_empty()
    }
}

impl RowPlan for CreateBatchPlan {
    type Output = CreateBatchOutcome;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<CreateBatchOutcome>> {
        let mut outcome = CreateBatchOutcome {
            notes: self.notes.clone(),
            ..CreateBatchOutcome::default()
        };
        if self.is_empty() {
            return Ok(Planned::output(outcome));
        }
        for (_, (space, key, _)) in &self.cursor_writes {
            rows.want(space, key.clone());
        }
        let mut run = BatchRun::default();
        let (mut closed, mut returned_records) = (BTreeSet::new(), Vec::new());
        let mut rejections = self.rejections.clone();
        let mut writes = Vec::new();
        let mut held = BTreeSet::new();
        let mut waiting = false;
        // The drain projects the accepted events in this order, so an update follows its create;
        // without follow-ups nothing is gathered.
        let mut queued = (self.followups).map(|node| (node, DocumentReconcileResult::default()));
        let mut identities = Vec::new();
        rows.start_run();
        for event in &self.events {
            // As below, an event that needs rows does not stop the others.
            let planned = match event.plan(rows) {
                Ok(planned) => planned,
                Err(PlanStop::NeedsRows) => {
                    waiting = true;
                    continue;
                }
                Err(PlanStop::Failed(error)) => {
                    held.insert(event.topic_id);
                    outcome.failed_topics.insert(event.topic_id);
                    outcome.failed.get_or_insert(error);
                    continue;
                }
            };
            rows.stage(planned.deletes, planned.writes);
            match planned.output {
                ApplyOutcome::Applied { target, .. } => {
                    if let Some((node, queued)) = &mut queued
                        && node.from != AppliedStep::Metadata
                    {
                        queued.targets.push(target.clone());
                        identities.push(event.identity);
                    }
                    outcome.applied.push(target);
                }
                ApplyOutcome::Deferred(dependency) => {
                    held.insert(event.topic_id);
                    outcome.deferred.push((dependency, event.topic_id));
                }
                ApplyOutcome::Rejected(rejection) => rejections.push(*rejection),
                ApplyOutcome::Skipped => {}
                ApplyOutcome::Pending(_) => {
                    let reason = "a create cannot join the mapping events of a pass".to_string();
                    return Err(ApplyError::Invalid(reason).into());
                }
            }
        }
        for candidate in &self.candidates {
            let apply = &candidate.apply;
            if queued.is_some() {
                let counter = order_counter_key(apply.record.record.document_id);
                rows.want(APPLIED_ORDER_KEYSPACE, counter);
            }
            // A candidate that needs rows does not stop the others, so one read serves them all.
            let verdict = match run.check(rows, apply, &outcome.accepted) {
                Ok(verdict) => verdict,
                Err(PlanStop::NeedsRows) => {
                    waiting = true;
                    continue;
                }
                Err(PlanStop::Failed(error)) => {
                    held.insert(apply.identity.topic);
                    outcome.failed_topics.insert(apply.identity.topic);
                    outcome.failed.get_or_insert(error);
                    continue;
                }
            };
            match verdict {
                Verdict::Accept {
                    with_revision,
                    returned,
                    is_hidden,
                } => {
                    let (returned, document_id) = (*returned, apply.record.record.document_id);
                    closed.extend(apply.record.closes().then_some(document_id));
                    returned_records.extend(returned.output.record);
                    let notices =
                        kept_notices(&apply.record, returned.output.authors, rows.now_ms())?;
                    outcome.notified |= !notices.is_empty();
                    rows.stage(returned.deletes, notices);
                    // Staged, so it meets the mapping events of this pass and never replaces a
                    // newer one.
                    if let Some(mapping) = &apply.mapping {
                        match mapping_plan(apply, mapping).plan(rows) {
                            Ok(planned) => rows.stage(planned.deletes, planned.writes),
                            Err(PlanStop::NeedsRows) => {
                                waiting = true;
                                continue;
                            }
                            Err(stop) => return Err(stop),
                        }
                    }
                    // The path of a hidden document is free until its record returns.
                    let entries = candidate
                        .entries
                        .iter()
                        .filter(|(space, ..)| !is_hidden || *space != PATH_CLAIM_KEYSPACE);
                    writes.extend(entries.cloned());
                    // Staged as well, so an older change of this pass does not replace it.
                    if with_revision {
                        rows.stage(Vec::new(), candidate.revision.iter().cloned().collect());
                    }
                    if let Some((_, queued)) = &mut queued {
                        queued.targets.push(apply.target.clone());
                        queued.metadata_create_events.push(apply.record.clone());
                        identities.push(apply.identity);
                    }
                    outcome
                        .accepted
                        .push((apply.target.clone(), apply.record.clone()));
                }
                Verdict::Skip => {}
                Verdict::Deleted { with_revision } => {
                    let revision = candidate.revision.iter().filter(|_| with_revision);
                    rows.stage(Vec::new(), revision.cloned().collect());
                }
                Verdict::Defer(dependency, message) => {
                    outcome.notes.push(note(apply, message));
                    held.insert(apply.identity.topic);
                    if let Some(dependency) = dependency {
                        outcome.deferred.push((dependency, apply.identity.topic));
                    }
                }
                Verdict::Reject(reason, message) => {
                    outcome.notes.push(note(apply, message));
                    rejections.push(SyncRejection::new(
                        apply.identity,
                        apply.event.clone(),
                        reason,
                    ));
                }
            }
        }
        // None of the changes accepted here is projected yet, so each that closes counts already.
        for mut record in returned_records {
            record.public &= !closed.contains(&record.document_id);
            let entries = registry_write_entries(&record).map_err(invalid)?;
            rows.stage(Vec::new(), entries);
        }
        let mut joined = rows.end_run();
        if waiting {
            return Err(NeedsRows.into());
        }
        joined.writes.append(&mut writes);
        let mut writes = joined.writes;
        if let Some((node, queued)) = queued
            && !identities.is_empty()
        {
            let mut documents = Vec::new();
            for event in &queued.metadata_create_events {
                let document_id = event.record.document_id;
                if !documents.contains(&document_id) {
                    documents.push(document_id);
                }
            }
            writes.extend(order_rows(rows, &documents, followup_id(&identities))?);
            writes.push(followup_row(&node, &identities, queued)?);
        }
        match quarantine_entries(rows, &rejections)? {
            Some(entries) => writes.extend(entries),
            // Fail closed: no topic may advance past evidence that does not fit.
            None => held.extend(rejections.iter().map(SyncRejection::topic_id)),
        }
        for (_, cursor) in (self.cursor_writes.iter()).filter(|(topic, _)| !held.contains(topic)) {
            writes.push(moved_cursor(rows, cursor)?);
        }
        Ok(Planned::changes(outcome, joined.deletes, writes))
    }

    /// The batch reads many rows, so a writer of any one of them can void its commit.
    fn conflict_retries() -> u32 {
        3
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Candidate {
    apply: PendingCreateApply,
    revision: Option<Row>,
    entries: Vec<Row>,
}

/// What the batch does with one candidate.
enum Verdict {
    Accept {
        with_revision: bool,
        /// What this change brings back of a hidden document.
        returned: Box<Planned<Returned>>,
        /// Whether the document stays hidden all the same.
        is_hidden: bool,
    },
    Skip,
    /// The document is deleted for good. Only its newest revision may move on.
    Deleted {
        with_revision: bool,
    },
    Defer(Option<DocumentSyncDependency>, &'static str),
    Reject(&'static str, &'static str),
}

#[derive(Default)]
struct BatchRun {
    acceptances: BTreeMap<Ulid, MetadataEventRecord>,
}

impl BatchRun {
    fn accepted(
        &mut self,
        rows: &mut PlanRows,
        document_id: Ulid,
    ) -> Step<Option<MetadataEventRecord>> {
        if let Some(event) = self.acceptances.get(&document_id) {
            return Ok(Some(event.clone()));
        }
        let event = accepted_create(rows, document_id)?;
        if let Some(event) = &event {
            if !event.is_create() {
                return Err(ApplyError::Invalid(
                    "metadata create acceptance contains a non-create event".to_string(),
                )
                .into());
            }
            validate_metadata_event(event)?;
            self.acceptances.insert(document_id, event.clone());
        }
        Ok(event)
    }

    /// Decides about `apply` after the changes that the batch `accepted` before it.
    fn check(
        &mut self,
        rows: &mut PlanRows,
        apply: &PendingCreateApply,
        accepted_before: &[(DocumentTarget, MetadataEventRecord)],
    ) -> Step<Verdict> {
        let document_id = apply.record.record.document_id;
        want_fences(rows, &apply.record.record);
        rows.want(EVENT_LOG_KEYSPACE, create_event_key(document_id));
        if let Some(revision) = &apply.lifecycle_revision {
            let (space, key) = shard_revision_read(&apply.target, &revision.placement);
            rows.want(space, key);
        }
        if let Some(mapping) = &apply.mapping {
            rows.want(ID_MAPPING_KEYSPACE, persistent_id_key(mapping.target));
        }
        if delete_record(rows, document_id)?.is_some() {
            // The holders compare this revision, in whichever order the change and the deletion came.
            let with_revision = match &apply.lifecycle_revision {
                Some(revision) if !lifecycle_stale(rows, &apply.target, revision)? => {
                    match placement_fence(rows, &apply.record.record)? {
                        PlacementOutcome::Accepted(()) => true,
                        PlacementOutcome::Deferred(dependency) => {
                            return Ok(Verdict::Defer(
                                Some(dependency),
                                "Deferring a change of a deleted document until its placement \
                                 strategy is available",
                            ));
                        }
                        PlacementOutcome::Rejected => false,
                    }
                }
                _ => false,
            };
            return Ok(Verdict::Deleted { with_revision });
        }
        if create_fence(rows, &apply.record)? {
            return Ok(Verdict::Skip);
        }
        let mut with_revision = false;
        if let Some(revision) = &apply.lifecycle_revision {
            // One lifecycle target carries every event, so an older concurrent event still
            // belongs in the log; only the lifecycle revision must not regress.
            if !lifecycle_stale(rows, &apply.target, revision)? {
                with_revision = true;
            } else if event_logged(rows, &apply.record)? {
                return Ok(Verdict::Skip);
            }
        }
        match placement_fence(rows, &apply.record.record)? {
            PlacementOutcome::Accepted(()) => {}
            PlacementOutcome::Deferred(dependency) => {
                return Ok(Verdict::Defer(
                    Some(dependency),
                    "Deferring replicated metadata create until its placement strategy is available",
                ));
            }
            PlacementOutcome::Rejected => {
                return Ok(Verdict::Reject(
                    "replicated metadata create has a mismatched placement configuration",
                    "Rejecting replicated metadata create with mismatched placement configuration",
                ));
            }
        }
        let accepted = self.accepted(rows, document_id)?;
        if apply.record.is_create() {
            if accepted
                .as_ref()
                .is_some_and(|accepted| !same_create_event(accepted, &apply.record))
            {
                return Ok(Verdict::Reject(
                    "divergent replicated metadata create",
                    "Rejecting divergent replicated metadata create",
                ));
            }
            self.acceptances
                .entry(document_id)
                .or_insert_with(|| apply.record.clone());
        } else if accepted.is_none() {
            return Ok(Verdict::Defer(
                None,
                "Deferring replicated metadata update until its create is accepted",
            ));
        } else if accepted
            .as_ref()
            .is_some_and(|accepted| !accepted.record.same_identity(&apply.record.record))
        {
            return Ok(Verdict::Reject(
                "replicated metadata update has a mismatched accepted create",
                "Rejecting replicated metadata update with mismatched accepted create",
            ));
        }
        let returned = returned_record(rows, &apply.record, accepted_before)?;
        Ok(Verdict::Accept {
            with_revision,
            is_hidden: returned.deletes.is_empty() && record_hidden(rows, &apply.record.record)?,
            returned: Box::new(returned),
        })
    }
}

/// The merge of a create's own persistent id into whatever this node already knows of it.
fn mapping_plan(apply: &PendingCreateApply, mapping: &PersistentIdMapping) -> PidMappingPlan {
    PidMappingPlan {
        realm_id: apply.record.record.realm_id,
        incoming: mapping.clone(),
        placement: apply.record.record.placement,
    }
}

/// Tells each user in `authors`, who deleted the document of `event` here, that this change keeps it.
fn kept_notices(
    event: &MetadataEventRecord,
    authors: Vec<(Ulid, UserId)>,
    now_ms: u64,
) -> Step<Vec<Row>> {
    let notices = authors.into_iter().map(|(deletion, recipient)| {
        let kind = NotificationKind::DatasetKept {
            path: event.record.document_path.clone(),
            group_id: event.record.group_id,
            document_id: event.record.document_id,
            actor_user_id: event.user_id,
        };
        let class = NotificationClass::Direct;
        let notice = NotificationRecord::new(deletion, recipient, class, kind, now_ms);
        outbox_write_entry(&new_outbox_record(deletion, notice))
            .map_err(|error| invalid(error).into())
    });
    notices.collect()
}

fn note(apply: &PendingCreateApply, message: &str) -> CreateNote {
    CreateNote {
        topic: apply.identity.topic,
        document_id: apply.record.record.document_id,
        message: message.to_string(),
    }
}

fn candidate(apply: PendingCreateApply) -> Result<Candidate, ApplyError> {
    let revision = match &apply.lifecycle_revision {
        Some(change) => Some(shard_revision_entry(&apply.target, change).map_err(invalid)?),
        None => None,
    };
    let mut entries = create_projection_entries(&apply.record).map_err(invalid)?;
    if let Some((_, _, value)) = entries.first_mut() {
        *value = ByteView::from(apply.bytes.clone());
    }
    if let Some(message) = &apply.message {
        entries.push(commit_message_entry(&apply.record, message).map_err(invalid)?);
    }
    Ok(Candidate {
        apply,
        revision,
        entries,
    })
}
