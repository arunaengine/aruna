//! Runs one materialization job against the graph, and the older-job wait before it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::data_links::LinkRows;
use super::super::iri_index::{MetadataIriError, ProjectRowsOperation};
use super::super::profile::validation::{
    MetadataProfilePreview, ProfileAssessOperation, render_verdict, violation_count,
};
use super::super::raw_events::RawReadError;
use super::super::raw_revision::{
    PrepareMergedOperation, PrepareRawOperation, RawEventPlan, RawStateCache,
};
use super::due_scan::{PruneJobsOperation, StaleJob, pruned};
use super::{
    CompletedMaterializationJob, GroupJobs, MaterializationJobObsolescence, MaterializationTurn,
    MetadataMaterializationError, ProcessedMaterializationJob, defer_materialization_job, elapsed,
    event_policy, event_read, graph_call, graph_event, job_obsolescence, logged_event, merges,
    status_obsoletes_job, unexpected,
};
use crate::metadata::checkpoint::{CheckpointError, CheckpointOperation};
use crate::metadata::graph_deleted::{GraphDeletedError, GraphDeletedOperation};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::ConversionError;
use aruna_core::git::{CaptureMark, GitNode};
use aruna_core::keyspaces::{
    DEAD_LETTER_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, MATERIALIZATION_CAPTURE_KEYSPACE,
    MATERIALIZATION_JOB_KEYSPACE,
};
use aruna_core::metadata::{
    ApplyRoCrateRequest, MaterializationState, MaterializationStatusRecord, MetadataBatch,
    MetadataBatchSource, MetadataCrateRequest, MetadataEffect, MetadataError, MetadataEvent,
    MetadataEventPayload, MetadataEventRecord, MetadataMaterializationRecord, MetadataRawRevision,
    MetadataRequestDurability, ProfileValidationStatus, deterministic_materialization_actor,
};
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::storage_entries::{
    dead_letter_key, document_job_key, document_job_prefix, materialization_job_key,
    metadata_document_key, profile_validation_entry,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use byteview::ByteView;
use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;
use tracing::warn;
use ulid::Ulid;

/// The queued jobs for earlier events of the document that `job` may have to wait for: none
/// that this batch advanced, and none a final status already covers.
pub(super) fn older_candidates(
    group: &GroupJobs,
    job: &MetadataMaterializationRecord,
    advanced: &BTreeSet<Ulid>,
) -> Vec<MetadataMaterializationRecord> {
    (group.pending.iter())
        .filter(|pending| {
            pending.event_id < job.event_id
                && !advanced.contains(&pending.event_id)
                && !(group.status.as_ref())
                    .is_some_and(|status| status_obsoletes_job(status, pending))
        })
        .cloned()
        .collect()
}

// An unadvanced, live job for an earlier event of the same document must run
// first, so this one waits for the next batch. Orphan jobs met on the way are deleted.
#[derive(Debug, PartialEq)]
pub(super) struct OlderJobOperation {
    pub(super) pending: VecDeque<MetadataMaterializationRecord>,
    pub(super) stage: OlderStage,
}

#[derive(Debug, PartialEq)]
pub(super) enum OlderStage {
    Event(MetadataMaterializationRecord),
    Prune,
}

impl Operation for OlderJobOperation {
    type Output = bool;
    type Error = MetadataMaterializationError;

    fn first(&mut self) -> MaterializationTurn<bool> {
        self.check()
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<bool> {
        let pending = match std::mem::replace(&mut self.stage, OlderStage::Prune) {
            OlderStage::Event(pending) => pending,
            OlderStage::Prune => {
                pruned(result)?;
                return self.check();
            }
        };
        match logged_event(pending.document_id, pending.event_id, result.value()?) {
            // Merges commute and wait for their own dependencies, so an earlier merge never
            // holds back later work; blocking on it could wait for a dot a later event carries.
            Ok(event) if merges(&event) => self.check(),
            Ok(_) => Ok(Next::Done(true)),
            Err(MetadataMaterializationError::CreateEventMissing { .. }) => {
                warn!(document_id = %pending.document_id, event_id = %pending.event_id, "Deleting orphan metadata materialization job");
                let stale = StaleJob {
                    index_key: materialization_job_key(&pending).to_vec(),
                    seen: Some(pending),
                    drop_sidecar: true,
                };
                Ok(Next::Call(IoCall::child(PruneJobsOperation::new(vec![
                    stale,
                ]))))
            }
            Err(error) => Err(error),
        }
    }
}

impl OlderJobOperation {
    pub(super) fn new(pending: Vec<MetadataMaterializationRecord>) -> Self {
        Self {
            pending: pending.into(),
            stage: OlderStage::Prune,
        }
    }

    pub(super) fn check(&mut self) -> MaterializationTurn<bool> {
        let Some(pending) = self.pending.pop_front() else {
            return Ok(Next::Done(false));
        };
        let read = event_read(pending.document_id, pending.event_id);
        self.stage = OlderStage::Event(pending);
        Ok(Next::Call(IoCall::Read(vec![read])))
    }
}

/// Applies one job's event to the graph store, marks its Git snapshot for the capture drain and
/// projects its IRI and data link rows, all left for the finish transaction to store. An event that
/// fails is rescheduled or parked; a terminal failure finishes with a failed status.
#[derive(Debug, PartialEq)]
pub(super) struct MaterializationJobOperation {
    pub(super) job_key: Vec<u8>,
    pub(super) job: MetadataMaterializationRecord,
    pub(super) status: Option<MaterializationStatusRecord>,
    pub(super) cache: RawStateCache,
    pub(super) node: GitNode,
    pub(super) event: Option<MetadataEventRecord>,
    pub(super) now_ms: u64,
    pub(super) apply_started_ms: u64,
    pub(super) craqle_elapsed: Duration,
    pub(super) capture: Option<CaptureMark>,
    /// Whether an earlier change of the document still waits to be built.
    pub(super) earlier: bool,
    /// Whether the change may open the closed document.
    pub(super) opening: bool,
    pub(super) stage: JobStage,
}

#[derive(Debug, PartialEq)]
pub(super) enum JobStage {
    Event,
    Deleted,
    Removed,
    Policy,
    /// Reading whether everybody may read the document that a private checkpoint joins.
    Joined,
    /// Merging the change, or only its place in the order with the reason its content is left out.
    Change(Option<String>),
    /// Reading whether this merge opens the document.
    Held,
    /// Looking for an earlier change that is set aside until its next try.
    Parked,
    Export,
    Assess(String),
    Merged(Box<ProfileValidationStatus>),
    Raw,
    Apply(Box<RawEventPlan>),
    /// Exports the graph a job without a displayed revision materialized, for its mark.
    Render(Box<MaterializedCreateEvent>),
    Mark(Box<MaterializedCreateEvent>),
    Checkpoint(Box<MaterializedCreateEvent>),
    Project(Box<MaterializedCreateEvent>),
}

#[derive(Debug, PartialEq)]
pub(super) struct MaterializedCreateEvent {
    pub(super) raw_revision: Option<MetadataRawRevision>,
    pub(super) raw_state_write: (&'static str, ByteView, ByteView),
    pub(super) validation_write: Option<(&'static str, ByteView, ByteView)>,
    /// The newest event the graph holds, which a late merge is not.
    pub(super) newest: Ulid,
}

impl Operation for MaterializationJobOperation {
    type Output = ProcessedMaterializationJob;
    type Error = MetadataMaterializationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> MaterializationTurn<ProcessedMaterializationJob> {
        let read = event_read(self.job.document_id, self.job.event_id);
        Ok(Next::Call(IoCall::Read(vec![read])))
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<ProcessedMaterializationJob> {
        match std::mem::replace(&mut self.stage, JobStage::Removed) {
            JobStage::Event => self.read(result),
            JobStage::Removed => {
                result.done()?;
                self.finish(ProcessedMaterializationJob::default())
            }
            JobStage::Deleted => {
                let deleted = result.child::<bool, GraphDeletedError>()?;
                if !deleted
                    .map_err(GraphDeletedError::into_error::<MetadataMaterializationError>)?
                {
                    return self.apply();
                }
                let message = "metadata graph was deleted before materialization".to_string();
                let event = self.event()?;
                let status = materialization_failure_status(
                    &self.job,
                    event,
                    (message, self.job.failures),
                    true,
                    self.now_ms,
                );
                self.settled(Some(status))
            }
            JobStage::Render(materialized) => match graph_event(result) {
                Ok(MetadataEvent::RoCrateExportResult { jsonld, .. }) => {
                    let event_id = self.job.event_id;
                    self.write_mark(*materialized, (event_id, jsonld))
                }
                Ok(other) => self.defer(&unexpected(other)),
                Err(error) => self.defer(&error),
            },
            JobStage::Mark(materialized) => {
                if let Err(error) = result.done() {
                    return self.defer(&MetadataMaterializationError::from(error));
                }
                let event = self.event()?;
                let checkpoint = CheckpointOperation::new(self.node.node(), event.record.clone());
                self.stage = JobStage::Checkpoint(materialized);
                Ok(Next::Call(IoCall::child(checkpoint)))
            }
            JobStage::Checkpoint(materialized) => {
                let event = self.event()?;
                let document_id = event.record.document_id;
                // The next materialization of this document checks the window again.
                match result.child::<(), CheckpointError>() {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        warn!(document_id = %document_id, %error, "Metadata checkpoint failed")
                    }
                    Err(error) => {
                        warn!(document_id = %document_id, %error, "Metadata checkpoint failed")
                    }
                }
                let graph_iri = event.record.graph_iri.clone();
                let document = (document_id, materialized.newest, graph_iri);
                self.stage = JobStage::Project(materialized);
                Ok(Next::Call(IoCall::child(ProjectRowsOperation::new(
                    document,
                ))))
            }
            JobStage::Project(materialized) => {
                match result.child::<(LinkRows, usize), MetadataIriError>() {
                    Ok(Ok((rows, _))) => self.projected(*materialized, rows),
                    Ok(Err(error)) => self.defer(&MetadataMaterializationError::from(error)),
                    Err(error) => self.defer(&MetadataMaterializationError::from(error)),
                }
            }
            stage => match self.applied(stage, result) {
                Err(error) => self.apply_failed(error),
                turn => turn,
            },
        }
    }
}

impl MaterializationJobOperation {
    pub(super) fn new(
        (job_key, job): (Vec<u8>, MetadataMaterializationRecord),
        status: Option<MaterializationStatusRecord>,
        cache: RawStateCache,
        node: GitNode,
    ) -> Self {
        Self {
            job_key,
            job,
            status,
            cache,
            node,
            event: None,
            now_ms: 0,
            apply_started_ms: 0,
            craqle_elapsed: Duration::ZERO,
            capture: None,
            earlier: false,
            opening: false,
            stage: JobStage::Event,
        }
    }

    pub(super) fn event(&self) -> Result<&MetadataEventRecord, MetadataMaterializationError> {
        (self.event.as_ref()).ok_or_else(|| {
            MetadataMaterializationError::UnexpectedEvent("materialization event not read".into())
        })
    }

    pub(super) fn document_job_key(&self) -> Vec<u8> {
        document_job_key(self.job.document_id, self.job.event_id).to_vec()
    }

    pub(super) fn finish(
        &mut self,
        mut processed: ProcessedMaterializationJob,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        processed.cache = std::mem::take(&mut self.cache);
        Ok(Next::Done(processed))
    }

    pub(super) fn settled(
        &mut self,
        status: Option<MaterializationStatusRecord>,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        let job_key = std::mem::take(&mut self.job_key);
        let completed =
            CompletedMaterializationJob::without_rows(job_key, self.document_job_key(), status);
        let elapsed = self.craqle_elapsed;
        self.finish(ProcessedMaterializationJob::completed(completed, elapsed))
    }

    pub(super) fn read(
        &mut self,
        result: IoResult,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        let (document_id, event_id) = (self.job.document_id, self.job.event_id);
        let event = (result.value().map_err(MetadataMaterializationError::from))
            .and_then(|value| logged_event(document_id, event_id, value));
        // A merge commutes, so a later materialized event never makes an earlier one obsolete;
        // skipping it would drop a concurrent edit that arrived late.
        let obsolescence = match job_obsolescence(self.status.as_ref(), &self.job) {
            MaterializationJobObsolescence::Final if event.as_ref().is_ok_and(merges) => {
                MaterializationJobObsolescence::Live
            }
            other => other,
        };
        match obsolescence {
            MaterializationJobObsolescence::Live => {}
            MaterializationJobObsolescence::Final => return self.settled(None),
            MaterializationJobObsolescence::RetryAdvanced => {
                self.stage = JobStage::Removed;
                let index = (
                    MATERIALIZATION_JOB_KEYSPACE,
                    ByteView::from(std::mem::take(&mut self.job_key)),
                );
                return Ok(Next::Call(IoCall::Delete(vec![index])));
            }
        }
        let event = match event {
            Ok(event) => event,
            Err(MetadataMaterializationError::CreateEventMissing { .. }) => {
                return self.settled(None);
            }
            Err(error) => return Err(error),
        };
        let deleted = GraphDeletedOperation::new(&event.record.graph_iri);
        self.event = Some(event);
        self.stage = JobStage::Deleted;
        Ok(Next::Call(IoCall::child(deleted)))
    }

    pub(super) fn apply(&mut self) -> MaterializationTurn<ProcessedMaterializationJob> {
        self.apply_started_ms = self.now_ms;
        let event = self.event()?;
        if !merges(event) {
            let prepare = PrepareRawOperation::new(event.clone(), self.cache.clone());
            self.stage = JobStage::Raw;
            return Ok(Next::Call(IoCall::child(prepare)));
        }
        // A batch carries quads only, so the event's visibility is applied here the
        // way a crate replacement used to carry it.
        let effect = MetadataEffect::SetGraphPolicy {
            graph_iri: event.record.graph_iri.clone(),
            policy: event_policy(event),
        };
        self.stage = JobStage::Policy;
        Ok(graph_call(effect))
    }

    /// Merges the origin's batch or joins a checkpoint's graph state, then re-renders and
    /// re-validates the graph. Both are order independent and idempotent by dot, so every
    /// holder converges whatever order events arrive in.
    pub(super) fn applied(
        &mut self,
        stage: JobStage,
        result: IoResult,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        let Some(event) = self.event.take() else {
            return Err(MetadataMaterializationError::UnexpectedEvent(
                "materialization event not read".into(),
            ));
        };
        let turn = self.apply_step(&event, stage, result);
        self.event = Some(event);
        turn
    }

    pub(super) fn apply_step(
        &mut self,
        event: &MetadataEventRecord,
        stage: JobStage,
        result: IoResult,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        let graph_iri = event.record.graph_iri.clone();
        match stage {
            JobStage::Policy => match graph_event(result)? {
                MetadataEvent::GraphPolicySet { .. } => {
                    let checkpoint =
                        matches!(event.payload, MetadataEventPayload::Checkpoint { .. });
                    if checkpoint && !event.record.public {
                        self.stage = JobStage::Joined;
                        let key = metadata_document_key(event.record.document_id);
                        return Ok(Next::Call(read_row(DOCUMENT_INDEX_KEYSPACE, key)));
                    }
                    self.stage = JobStage::Change(None);
                    Ok(graph_call(graph_materialization_effect(event, None, false)))
                }
                other => Err(unexpected(other)),
            },
            // The closing behind this checkpoint may still be on its way. It closes the document
            // only if its content is new here, so the checkpoint brings none.
            JobStage::Joined => {
                let row = result.value()?.map(|row| postcard::from_bytes(&row));
                let row: Option<MetadataRegistryRecord> =
                    row.transpose().map_err(ConversionError::from)?;
                let mut event = event.clone();
                if row.is_some_and(|row| row.public) {
                    event.payload = MetadataEventPayload::Checkpoint { snapshot: None };
                }
                self.stage = JobStage::Change(None);
                Ok(graph_call(graph_materialization_effect(
                    &event, None, false,
                )))
            }
            JobStage::Change(left_out) => match graph_event(result) {
                Ok(MetadataEvent::BatchMerged { .. } | MetadataEvent::SnapshotInstalled { .. }) => {
                    if let Some(reason) = left_out {
                        warn!(
                            event = "materialization.change.left_out",
                            document_id = %event.record.document_id,
                            event_id = %event.event_id,
                            %reason,
                            "Left out the content of a metadata change that no node can build"
                        );
                    }
                    if event.record.public {
                        self.stage = JobStage::Held;
                        let key = metadata_document_key(event.record.document_id);
                        return Ok(Next::Call(read_row(DOCUMENT_INDEX_KEYSPACE, key)));
                    }
                    self.export(graph_iri)
                }
                // Every node rejects this content for good, but later changes build on its place.
                Err(MetadataMaterializationError::Metadata(MetadataError::InvalidInput(
                    reason,
                ))) if left_out.is_none() => {
                    let Some(batch) = without_content(event) else {
                        return Err(MetadataError::Backend(reason).into());
                    };
                    self.stage = JobStage::Change(Some(reason));
                    Ok(graph_call(MetadataEffect::MergeBatch { graph_iri, batch }))
                }
                Ok(other) => Err(unexpected(other)),
                Err(error) => Err(error),
            },
            JobStage::Held => {
                let row = result.value()?.map(|row| postcard::from_bytes(&row));
                let row: Option<MetadataRegistryRecord> =
                    row.transpose().map_err(ConversionError::from)?;
                if row.is_none_or(|row| row.public) {
                    return self.export(graph_iri);
                }
                self.opening = may_open(event);
                self.stage = JobStage::Parked;
                Ok(Next::Call(IoCall::Page {
                    space: DEAD_LETTER_KEYSPACE,
                    prefix: document_job_prefix(event.record.document_id),
                    after: None,
                    limit: 1,
                }))
            }
            // The earlier change may wait for this merge, so only the opening waits for that one.
            JobStage::Parked => {
                let (rows, _) = result.page()?;
                let own = dead_letter_key(event.record.document_id, event.event_id);
                if self.earlier || rows.first().is_some_and(|(key, _)| *key < own) {
                    let reason = "an earlier change of the closed document is not built yet";
                    return Err(MetadataError::MissingDependencies(reason.to_string()).into());
                }
                self.export(graph_iri)
            }
            JobStage::Export => match graph_event(result)? {
                MetadataEvent::RoCrateExportResult { jsonld, .. } => {
                    let record = &event.record;
                    let assess = ProfileAssessOperation::render(
                        self.node.node(),
                        record.document_id,
                        record.group_id,
                        jsonld.clone(),
                    );
                    self.stage = JobStage::Assess(jsonld);
                    Ok(Next::Call(IoCall::child(assess)))
                }
                other => Err(unexpected(other)),
            },
            JobStage::Assess(render) => {
                let assessed = result.child::<MetadataProfilePreview, MetadataError>()?;
                let status = render_verdict(assessed, event.record.document_id);
                let findings = violation_count(&status);
                let event = event.clone();
                let prepare =
                    PrepareMergedOperation::new(event, (render, findings), self.cache.clone())
                        .opening(self.opening);
                self.stage = JobStage::Merged(Box::new(status));
                Ok(Next::Call(IoCall::child(prepare)))
            }
            JobStage::Merged(mut status) => {
                let plan = result.child::<RawEventPlan, RawReadError>()??;
                plan.cache(&mut self.cache);
                let newest = plan.state.last_event_id;
                status.dataset_revision = newest;
                status.dataset_digest =
                    (plan.revision.as_ref()).and_then(|revision| revision.dataset_digest);
                let validation_write = profile_validation_entry(&status)?;
                self.mark(
                    event,
                    MaterializedCreateEvent {
                        raw_revision: plan.revision,
                        raw_state_write: plan.state_write,
                        validation_write: Some(validation_write),
                        newest,
                    },
                )
            }
            JobStage::Raw => {
                let plan = result.child::<RawEventPlan, RawReadError>()??;
                let effect =
                    graph_materialization_effect(event, plan.revision.as_ref(), plan.rebuild);
                self.stage = JobStage::Apply(Box::new(plan));
                Ok(graph_call(effect))
            }
            JobStage::Apply(plan) => match graph_event(result)? {
                MetadataEvent::CreateCrateResult { .. }
                | MetadataEvent::ApplyRoCrateResult { .. } => {
                    plan.cache(&mut self.cache);
                    self.mark(
                        event,
                        MaterializedCreateEvent {
                            raw_revision: plan.revision,
                            raw_state_write: plan.state_write,
                            validation_write: None,
                            newest: event.event_id,
                        },
                    )
                }
                other => Err(unexpected(other)),
            },
            other => Err(MetadataMaterializationError::UnexpectedEvent(format!(
                "materialization step {other:?} is not an apply step"
            ))),
        }
    }

    fn export(&mut self, graph_iri: String) -> MaterializationTurn<ProcessedMaterializationJob> {
        self.stage = JobStage::Export;
        Ok(graph_call(MetadataEffect::ExportRoCrate { graph_iri }))
    }

    pub(super) fn apply_failed(
        &mut self,
        error: MetadataMaterializationError,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        self.craqle_elapsed = elapsed(self.apply_started_ms, self.now_ms);
        if !is_terminal_error(&error) {
            return self.defer(&error);
        }
        let event = self.event()?;
        let status = materialization_failure_status(
            &self.job,
            event,
            (error.to_string(), self.job.failures),
            true,
            self.now_ms,
        );
        self.settled(Some(status))
    }

    pub(super) fn defer(
        &mut self,
        error: &MetadataMaterializationError,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        let event = self.event()?;
        let finished =
            defer_materialization_job(&self.job_key, &self.job, event, error, self.now_ms);
        let elapsed = self.craqle_elapsed;
        self.finish(ProcessedMaterializationJob::deferred(finished, elapsed))
    }

    // Refreshes keep off the raw view until the Git capture drain snapshots the graph the finish
    // stored. The mark holds the displayed revision, or else the graph exported after the apply.
    // The apply step passes the event, as it holds it outside `self.event` while it runs.
    pub(super) fn mark(
        &mut self,
        event: &MetadataEventRecord,
        materialized: MaterializedCreateEvent,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        self.craqle_elapsed = elapsed(self.apply_started_ms, self.now_ms);
        let Some(revision) = materialized.raw_revision.as_ref() else {
            let graph_iri = event.record.graph_iri.clone();
            self.stage = JobStage::Render(Box::new(materialized));
            return Ok(graph_call(MetadataEffect::ExportRoCrate { graph_iri }));
        };
        let graph = (revision.winning_event_id, revision.jsonld.clone());
        self.write_mark(materialized, graph)
    }

    pub(super) fn write_mark(
        &mut self,
        materialized: MaterializedCreateEvent,
        (event_id, jsonld): (Ulid, String),
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        // The hold keeps refreshes off the raw view; the finish queues the mark itself.
        let hold = (
            MATERIALIZATION_CAPTURE_KEYSPACE,
            document_job_key(self.job.document_id, self.job.event_id),
            ByteView::from(Vec::new()),
        );
        self.capture = Some(CaptureMark { event_id, jsonld });
        self.stage = JobStage::Mark(Box::new(materialized));
        Ok(Next::Call(IoCall::Write(vec![hold])))
    }

    pub(super) fn projected(
        &mut self,
        materialized: MaterializedCreateEvent,
        rows: LinkRows,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        let job_key = std::mem::take(&mut self.job_key);
        let event = self.event()?;
        let status = materialization_success_status(
            &self.job,
            event,
            materialized.raw_revision.as_ref(),
            self.now_ms,
        );
        // Retried and parked jobs and creates of other nodes say nothing about the pace.
        let own_create = event.is_create() && self.node.node() == Some(event.node_id);
        let first_try = self.job.attempts == 0 && self.job.parks == 0;
        // A checkpoint opens nothing, but it repeats a save that other nodes may still have as open.
        let checkpoint = matches!(event.payload, MetadataEventPayload::Checkpoint { .. });
        let completed = CompletedMaterializationJob {
            job_key,
            document_job_key: Some(self.document_job_key()),
            status: Some(status),
            iri_index_writes: rows.writes,
            link_deletes: rows.deletes,
            raw_state_write: Some(materialized.raw_state_write),
            validation_write: materialized.validation_write,
            merge: merges(event),
            create_ms: (own_create && first_try).then_some(event.occurred_at_ms),
            public: may_open(event) || (event.record.public && checkpoint),
            capture: self.capture.take(),
        };
        let elapsed = self.craqle_elapsed;
        self.finish(ProcessedMaterializationJob::completed(completed, elapsed))
    }
}

/// The place of a change in the order without its content. A change that may open the document has
/// none, since what it takes back must not show.
fn without_content(event: &MetadataEventRecord) -> Option<MetadataBatch> {
    match &event.payload {
        MetadataEventPayload::ApplyBatch { batch, .. } if !may_open(event) => Some(MetadataBatch {
            ops: Vec::new(),
            ..batch.clone()
        }),
        _ => None,
    }
}

/// Whether the change is a public save of the whole document, as only such a save can open it. If
/// the graph store rejects its content, it is never built.
pub(super) fn may_open(event: &MetadataEventRecord) -> bool {
    let MetadataEventPayload::ApplyBatch { authored, .. } = &event.payload else {
        return false;
    };
    event.record.public && matches!(authored, MetadataBatchSource::ReplaceRoCrate { .. })
}

pub(super) fn graph_materialization_effect(
    event: &MetadataEventRecord,
    raw_revision: Option<&MetadataRawRevision>,
    rebuild: bool,
) -> MetadataEffect {
    let policy = event_policy(event);
    let deterministic_actor = Some(deterministic_materialization_actor(event.event_id));
    if rebuild && let Some(raw_revision) = raw_revision {
        return MetadataEffect::ApplyRoCrate {
            request: ApplyRoCrateRequest {
                graph_iri: event.record.graph_iri.clone(),
                jsonld: raw_revision.jsonld.clone(),
                policy,
                durability: MetadataRequestDurability::WalAlreadyDurable,
                deterministic_actor,
            },
        };
    }
    match &event.payload {
        MetadataEventPayload::Scaffold {
            name,
            description,
            date_published,
            license,
        } => MetadataEffect::CreateCrate {
            request: Box::new(MetadataCrateRequest {
                graph_iri: event.record.graph_iri.clone(),
                name: name.clone(),
                description: description.clone(),
                date_published: date_published.clone(),
                license: license.clone(),
                policy,
                durability: MetadataRequestDurability::WalAlreadyDurable,
                deterministic_actor,
            }),
        },
        MetadataEventPayload::RoCrate { jsonld } => MetadataEffect::ApplyRoCrate {
            request: ApplyRoCrateRequest {
                graph_iri: event.record.graph_iri.clone(),
                jsonld: jsonld.clone(),
                policy,
                durability: MetadataRequestDurability::WalAlreadyDurable,
                deterministic_actor,
            },
        },
        MetadataEventPayload::ApplyBatch { batch, .. } => MetadataEffect::MergeBatch {
            graph_iri: event.record.graph_iri.clone(),
            batch: batch.clone(),
        },
        // A checkpoint without graph state joins an empty snapshot, which changes nothing.
        MetadataEventPayload::Checkpoint { snapshot } => MetadataEffect::InstallSnapshot {
            graph_iri: event.record.graph_iri.clone(),
            snapshot: snapshot.clone().unwrap_or_else(|| {
                Box::new(craqle::GraphReplicaSnapshot {
                    graph: craqle::GraphId::new(&event.record.graph_iri),
                    clock: craqle::VectorClock::default(),
                    quads: Vec::new(),
                })
            }),
        },
    }
}

pub(super) fn materialization_success_status(
    job: &MetadataMaterializationRecord,
    event: &MetadataEventRecord,
    raw_revision: Option<&MetadataRawRevision>,
    now_ms: u64,
) -> MaterializationStatusRecord {
    MaterializationStatusRecord {
        document_id: event.record.document_id,
        event_id: event.event_id,
        graph_iri: event.record.graph_iri.clone(),
        context_digest: raw_revision.map(|revision| revision.context_digest),
        dataset_digest: raw_revision.and_then(|revision| revision.dataset_digest),
        state: MaterializationState::Materialized,
        attempts: job.attempts.saturating_add(1),
        failures: job.failures,
        last_error: None,
        updated_at_ms: now_ms,
    }
}

pub(super) fn materialization_failure_status(
    job: &MetadataMaterializationRecord,
    event: &MetadataEventRecord,
    (error, failures): (String, u32),
    terminal: bool,
    now_ms: u64,
) -> MaterializationStatusRecord {
    MaterializationStatusRecord {
        document_id: event.record.document_id,
        event_id: event.event_id,
        graph_iri: event.record.graph_iri.clone(),
        context_digest: None,
        dataset_digest: None,
        state: if terminal {
            MaterializationState::Failed
        } else {
            MaterializationState::Pending
        },
        attempts: job.attempts.saturating_add(1),
        failures,
        last_error: Some(error),
        updated_at_ms: now_ms,
    }
}

/// How a failed materialization attempt is charged. Only [`Application`]
/// failures spend the budget that eventually parks a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MaterializationFailureKind {
    Terminal,
    Transient,
    Application,
}

pub(super) fn materialization_failure_kind(
    error: &MetadataMaterializationError,
) -> MaterializationFailureKind {
    match error {
        MetadataMaterializationError::Metadata(
            MetadataError::InvalidInput(_) | MetadataError::Validation(_),
        ) => MaterializationFailureKind::Terminal,
        // A storage failure or an off-contract adapter event is never the
        // document's fault, so it must not spend the budget that parks a job.
        MetadataMaterializationError::Storage(_)
        | MetadataMaterializationError::UnexpectedEvent(_)
        | MetadataMaterializationError::Metadata(
            MetadataError::ChannelClosed
            | MetadataError::MissingDependencies(_)
            | MetadataError::TaskJoin(_)
            | MetadataError::HandleMissing
            | MetadataError::Persist(_)
            | MetadataError::Storage(_)
            | MetadataError::LocalUnavailable(_),
        ) => MaterializationFailureKind::Transient,
        _ => MaterializationFailureKind::Application,
    }
}

pub(super) fn is_terminal_error(error: &MetadataMaterializationError) -> bool {
    matches!(
        materialization_failure_kind(error),
        MaterializationFailureKind::Terminal
    )
}
