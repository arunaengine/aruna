//! Runs one materialization job against the graph or prepares it for a staged commit, and the
//! older-job wait before it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::data_links::{LinkRows, link_rows, project_links};
use super::super::iri_index::{
    MetadataIriError, ProjectRowsOperation, iri_rows, project_iri_references,
};
use super::super::profile::rules::submission_profile_tag;
use super::super::profile::validation::{
    MetadataProfilePreview, ProfileAssessOperation, render_verdict, violation_count,
};
use super::super::raw_events::{RawReadError, RawRevisionState};
use super::super::raw_revision::{
    PrepareMergedOperation, PrepareRawOperation, RawEventPlan, RawStateCache,
};
use super::super::revision_read::RawStateOperation;
use super::due_scan::{PruneJobsOperation, StaleJob, pruned};
use super::{
    CompletedMaterializationJob, FinishedMaterializationJob, GroupJobs, JobMode,
    MaterializationJobObsolescence, MaterializationTurn, MetadataMaterializationError,
    ProcessedMaterializationJob, defer_materialization_job, elapsed, event_policy, graph_call,
    graph_event, is_final, job_obsolescence, lifecycle_read, logged_event, merges, record_read,
    status_obsoletes_job, unexpected,
};
use crate::metadata::checkpoint::{CheckpointError, CheckpointOperation, fills_window};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::ConversionError;
use aruna_core::git::{CaptureMark, GitNode};
use aruna_core::keyspaces::{
    DEAD_LETTER_KEYSPACE, MATERIALIZATION_CAPTURE_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE,
};
use aruna_core::metadata::{
    ApplyRoCrateRequest, IriIndexRecord, MaterializationState, MaterializationStatusRecord,
    MetadataBatch, MetadataBatchSource, MetadataCrateRequest, MetadataEffect, MetadataError,
    MetadataEvent, MetadataEventPayload, MetadataEventRecord, MetadataMaterializationRecord,
    MetadataRawRevision, MetadataRequestDurability, ProfileValidationStatus,
    deterministic_materialization_actor,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::values;
use aruna_core::storage_entries::{
    dead_letter_key, document_job_key, document_job_prefix, logged_event_reads, logged_event_value,
    materialization_job_key, profile_validation_entry,
};
use aruna_core::structs::storage::data::link::{DataLink, LinkPosting};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use byteview::ByteView;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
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

// An unadvanced, live job for an earlier event of the same document must run first; the answer
// is that job. Orphan jobs met on the way are deleted.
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
    type Output = Option<MetadataMaterializationRecord>;
    type Error = MetadataMaterializationError;

    fn first(&mut self) -> MaterializationTurn<Option<MetadataMaterializationRecord>> {
        self.check()
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> MaterializationTurn<Option<MetadataMaterializationRecord>> {
        let pending = match std::mem::replace(&mut self.stage, OlderStage::Prune) {
            OlderStage::Event(pending) => pending,
            OlderStage::Prune => {
                pruned(result)?;
                return self.check();
            }
        };
        let value = logged_event_value(pending.event_id, &mut result.values()?.into_iter());
        match logged_event(pending.document_id, pending.event_id, value) {
            // Merges commute and wait for their own dependencies, so an earlier merge never
            // holds back later work; blocking on it could wait for a dot a later event carries.
            Ok(event) if merges(&event) => self.check(),
            Ok(_) => Ok(Next::Done(Some(pending))),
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

    pub(super) fn check(&mut self) -> MaterializationTurn<Option<MetadataMaterializationRecord>> {
        let Some(pending) = self.pending.pop_front() else {
            return Ok(Next::Done(None));
        };
        let reads = logged_event_reads(pending.document_id, pending.event_id);
        self.stage = OlderStage::Event(pending);
        Ok(Next::Call(IoCall::Read(reads.to_vec())))
    }
}

/// A job whose graph the commit of its rows stages.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct StagedJob {
    pub(super) job_key: Vec<u8>,
    pub(super) job: MetadataMaterializationRecord,
    pub(super) event: MetadataEventRecord,
    pub(super) raw: StagedRaw,
    /// Whether the document has no rows of an earlier graph.
    pub(super) first: bool,
    /// The registry row of a document with an earlier revision; readers must not find an older
    /// one in the cache once the graph is there.
    pub(super) row: Option<MetadataRegistryRecord>,
    pub(super) opens: bool,
    pub(super) captures: bool,
    /// See [`CompletedMaterializationJob::create_ms`].
    pub(super) create_ms: Option<u64>,
}

/// The raw state after an event, which for a merge only the merged graph tells.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum StagedRaw {
    Known {
        revision: Option<MetadataRawRevision>,
        state_write: Option<Row>,
    },
    /// The state before the merge.
    Merge(RawStateCache),
}

type Row = (&'static str, ByteView, ByteView);

/// What the answers to a staged job come to.
#[derive(Debug, PartialEq)]
pub(super) enum StagedAnswer {
    Graph(Box<StagedGraph>),
    /// The graph was refused, which left nothing behind.
    Refused(Box<FinishedMaterializationJob>),
    /// The graph needs calls that its commit must not wait for.
    Alone(Ulid),
}

impl StagedJob {
    /// The changes of the graph, and the questions about what they leave.
    pub(super) fn changes(&self) -> Vec<MetadataEffect> {
        let graph_iri = self.event.record.graph_iri.clone();
        let mut changes = match &self.raw {
            StagedRaw::Known { .. } => vec![graph_materialization_effect(&self.event)],
            // A batch carries quads only, so the readers of the event come before it.
            StagedRaw::Merge(_) => vec![
                policy_effect(&self.event),
                graph_materialization_effect(&self.event),
            ],
        };
        if self.renders() {
            let graph_iri = graph_iri.clone();
            changes.push(MetadataEffect::ExportRoCrate { graph_iri });
        }
        changes.push(MetadataEffect::IriReferences { graph_iri });
        changes
    }

    /// How many answers [`Self::changes`] gets, and how many of them are to changes.
    pub(super) fn asked(&self) -> (usize, usize) {
        let changes = 1 + usize::from(matches!(self.raw, StagedRaw::Merge(_)));
        (changes + usize::from(self.renders()) + 1, changes)
    }

    /// Whether the graph is exported: a merged one is the raw revision, and a Git snapshot of a
    /// graph without a raw revision holds the export.
    fn renders(&self) -> bool {
        match &self.raw {
            StagedRaw::Known { revision, .. } => self.captures && revision.is_none(),
            StagedRaw::Merge(_) => true,
        }
    }

    /// Takes the answers to [`Self::changes`]. When only a part of them was refused, the rest must
    /// not be stored, so the job repeats alone.
    pub(super) fn answered(
        self,
        answers: Vec<MetadataEvent>,
        (node, now_ms): (&GitNode, u64),
    ) -> StagedAnswer {
        let (document_id, (_, changes)) = (self.job.document_id, self.asked());
        let (mut render, mut references) = (None, None);
        let mut refused = Vec::new();
        for (place, answer) in answers.into_iter().enumerate() {
            match answer {
                MetadataEvent::Error { error, .. } if place < changes => refused.push(error),
                MetadataEvent::RoCrateExportResult { jsonld, .. } => render = Some(jsonld),
                MetadataEvent::IriReferences { references: read } => references = Some(read),
                _ => {}
            }
        }
        if refused.len() == changes {
            let failed = self.failed(&refused.swap_remove(0).into(), now_ms);
            return StagedAnswer::Refused(Box::new(failed));
        }
        if !refused.is_empty() {
            return StagedAnswer::Alone(document_id);
        }
        let graph = references.and_then(|references| self.graph(render, references, node, now_ms));
        graph.map_or(StagedAnswer::Alone(document_id), |graph| {
            StagedAnswer::Graph(Box::new(graph))
        })
    }

    /// The staged graph with its raw state, or `None` when only calls outside the commit or a
    /// repeated run can tell it.
    fn graph(
        self,
        render: Option<String>,
        references: Vec<(String, String, String)>,
        node: &GitNode,
        now_ms: u64,
    ) -> Option<StagedGraph> {
        let (event, record) = (&self.event, &self.event.record);
        let (revision, state_write, validation_write, newest) = match &self.raw {
            StagedRaw::Known {
                revision,
                state_write,
            } => (revision.clone(), state_write.clone(), None, event.event_id),
            StagedRaw::Merge(cache) => {
                let render = render.clone()?;
                let mut assess = ProfileAssessOperation::render(
                    node.node(),
                    record.document_id,
                    record.group_id,
                    render.clone(),
                );
                assess.stamp(now_ms);
                let assessed = match assess.first() {
                    Ok(Next::Done(preview)) => Ok(preview),
                    // The shapes of a Profile may have to come from another node.
                    Ok(_) => return None,
                    Err(error) => Err(error),
                };
                let mut status = render_verdict(assessed, record.document_id);
                let render = (render, violation_count(&status));
                let mut merged = PrepareMergedOperation::new(event.clone(), render, cache.clone());
                let Ok(Next::Done(plan)) = merged.first() else {
                    return None;
                };
                stamp_verdict(&mut status, &plan);
                let validation = profile_validation_entry(&status).ok()?;
                let newest = plan.state.last_event_id;
                (plan.revision, plan.state_write, Some(validation), newest)
            }
        };
        let links = project_links(&record.graph_iri, newest, &references);
        let references = project_iri_references(record.document_id, newest, references);
        // A Git snapshot takes the displayed revision, or else the graph as it is now.
        let displayed = (revision.as_ref()).filter(|_| self.captures);
        let displayed = displayed.map(|revision| CaptureMark {
            event_id: revision.winning_event_id,
            jsonld: revision.jsonld.clone(),
        });
        let rendered = render.filter(|_| self.captures).map(|jsonld| CaptureMark {
            event_id: event.event_id,
            jsonld,
        });
        Some(StagedGraph {
            revision,
            state_write,
            validation_write,
            capture: displayed.or(rendered),
            references,
            links,
            old_links: Vec::new(),
            old_references: Vec::new(),
            job: self,
        })
    }

    /// The finished job after its graph was refused with `error`, which left nothing behind.
    pub(super) fn failed(
        self,
        error: &MetadataMaterializationError,
        now_ms: u64,
    ) -> FinishedMaterializationJob {
        if !is_terminal_error(error) {
            return defer_materialization_job(&self.job_key, &self.job, &self.event, error, now_ms);
        }
        let message = (error.to_string(), self.job.failures);
        let status = materialization_failure_status(&self.job, &self.event, message, true, now_ms);
        let sidecar = document_job_key(self.job.document_id, self.job.event_id).to_vec();
        FinishedMaterializationJob::Completed(CompletedMaterializationJob::without_rows(
            self.job_key,
            sidecar,
            Some(status),
        ))
    }

    /// The checkpoint of a document whose window this event may have filled.
    pub(super) fn checkpoint(&self, node: &GitNode) -> Option<CheckpointOperation> {
        let record = &self.event.record;
        let position =
            (record.holder_node_ids.iter()).position(|holder| Some(*holder) == node.node())?;
        let bytes = postcard::experimental::serialized_size(&self.event).ok()?;
        let later = self.job.event_id != record.establishing_event_id;
        (later || fills_window(record, (1, bytes as u64), position))
            .then(|| CheckpointOperation::new(node.node(), &self.event))
    }
}

/// A staged graph with everything its rows are made from.
#[derive(Debug, PartialEq)]
pub(super) struct StagedGraph {
    pub(super) job: StagedJob,
    revision: Option<MetadataRawRevision>,
    state_write: Option<Row>,
    validation_write: Option<Row>,
    capture: Option<CaptureMark>,
    references: Vec<IriIndexRecord>,
    pub(super) links: BTreeMap<DataLink, LinkPosting>,
    /// The posting keys of the graph before, whose rows the new ones replace.
    pub(super) old_links: Vec<Vec<u8>>,
    /// The index and list rows of its references.
    pub(super) old_references: Vec<(&'static str, ByteView)>,
}

impl StagedGraph {
    pub(super) fn stored(
        self,
        now_ms: u64,
    ) -> Result<FinishedMaterializationJob, MetadataMaterializationError> {
        let job = self.job;
        let (document_id, event_id) = (job.job.document_id, job.job.event_id);
        let links = link_rows(document_id, &self.links, self.old_links);
        let mut rows = links.map_err(MetadataIriError::from)?;
        let references = iri_rows(document_id, &self.references, self.old_references)?;
        rows.writes.extend(references.writes);
        rows.deletes.extend(references.deletes);
        let status =
            materialization_success_status(&job.job, &job.event, self.revision.as_ref(), now_ms);
        let completed = CompletedMaterializationJob {
            job_key: job.job_key,
            document_job_key: Some(document_job_key(document_id, event_id).to_vec()),
            status: Some(status),
            iri_index_writes: rows.writes,
            link_deletes: rows.deletes,
            raw_state_write: self.state_write,
            validation_write: self.validation_write,
            merge: merges(&job.event),
            opens: job.opens,
            // Any job may have been built alone before, by a run that stopped.
            held: true,
            create_ms: job.create_ms,
            capture: self.capture,
        };
        Ok(FinishedMaterializationJob::Completed(completed))
    }
}

/// Applies one job's event to the graph store and makes its rows, which the finish transaction
/// stores. An event that fails is rescheduled or parked; a terminal failure finishes with a failed
/// status. When the finish stages the graph, the job only prepares it.
#[derive(Debug, PartialEq)]
pub(super) struct MaterializationJobOperation {
    pub(super) job_key: Vec<u8>,
    pub(super) job: MetadataMaterializationRecord,
    pub(super) status: Option<MaterializationStatusRecord>,
    pub(super) cache: RawStateCache,
    pub(super) node: GitNode,
    pub(super) mode: JobMode,
    pub(super) event: Option<MetadataEventRecord>,
    /// The registry row of the document as the job found it.
    pub(super) row: Option<MetadataRegistryRecord>,
    pub(super) now_ms: u64,
    pub(super) apply_started_ms: u64,
    pub(super) craqle_elapsed: Duration,
    pub(super) capture: Option<CaptureMark>,
    /// The changes of the document that still wait to be built.
    pub(super) unbuilt: BTreeSet<Ulid>,
    /// Whether the event names everybody as readers of a document that is closed or whose entry is
    /// aside, so that it waits for all earlier changes.
    pub(super) waits: bool,
    pub(super) stage: JobStage,
}

#[derive(Debug, PartialEq)]
pub(super) enum JobStage {
    Event,
    Removed,
    /// Caches the registry row ahead of a change of the graph, which this stage then waits for.
    Row(Box<(JobStage, MetadataEffect)>),
    Policy,
    /// The raw state a staged merge starts from.
    State,
    /// Merging the change, or only its place in the order with the reason its content is left out.
    Change(Option<String>),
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
    pub(super) raw_state_write: Option<(&'static str, ByteView, ByteView)>,
    pub(super) validation_write: Option<(&'static str, ByteView, ByteView)>,
    /// The newest event the graph holds, which a late merge is not.
    pub(super) newest: Ulid,
}

impl Operation for MaterializationJobOperation {
    type Output = ProcessedMaterializationJob;
    type Error = MetadataMaterializationError;

    /// The graph changes in between; the finish transaction judges the status again.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> MaterializationTurn<ProcessedMaterializationJob> {
        let document_id = self.job.document_id;
        let mut reads = logged_event_reads(document_id, self.job.event_id).to_vec();
        reads.extend([record_read(document_id), lifecycle_read(document_id)]);
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<ProcessedMaterializationJob> {
        match std::mem::replace(&mut self.stage, JobStage::Removed) {
            JobStage::Event => self.read(result),
            JobStage::Removed => {
                result.done()?;
                self.finish(ProcessedMaterializationJob::default())
            }
            // A cache that missed the row refills from storage.
            JobStage::Row(changed) => {
                let (stage, effect) = *changed;
                self.stage = stage;
                Ok(graph_call(effect))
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
                let event = self.event()?.clone();
                self.check_window(&event, *materialized)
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
            mode: JobMode::default(),
            event: None,
            row: None,
            now_ms: 0,
            apply_started_ms: 0,
            craqle_elapsed: Duration::ZERO,
            capture: None,
            unbuilt: BTreeSet::new(),
            waits: false,
            stage: JobStage::Event,
        }
    }

    pub(super) fn with_mode(mut self, mode: JobMode) -> Self {
        self.mode = mode;
        self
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
        let [later, create, row, lifecycle] = values::<4>(result)?;
        let event = logged_event_value(event_id, &mut [later, create].into_iter());
        let event = logged_event(document_id, event_id, event);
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
        let row = row.map(|row| postcard::from_bytes(&row)).transpose();
        self.row = row.map_err(ConversionError::from)?;
        // A hidden graph is built all the same, so that it is whole when it returns.
        let deleted = is_final(lifecycle)?;
        let mut event = event;
        // A private checkpoint of a node joins without its graph, since it may arrive before the change
        // that closed the document. A closed one gets new readers only from a save that may open it.
        let (public, restates) = (event.record.public, event.restates());
        if let MetadataEventPayload::Checkpoint { snapshot } = &mut event.payload {
            snapshot.take_if(|_| !public && !restates);
        }
        let open = self.row.as_ref().is_some_and(|row| row.public);
        self.waits = public && !open;
        event.record.public &= open || event.is_create() || may_open(&event);
        self.event = Some(event);
        if !deleted {
            // A create takes away what it does not hold, so the graph of an old edit comes after it.
            let (event, status) = (self.event()?, self.status.as_ref());
            let create = event.record.establishing_event_id;
            let is_absent = status.is_none_or(|status| status.event_id < create);
            if event.restates() && (is_absent || self.unbuilt.contains(&create)) {
                let reason = "the create of the document is not built yet".to_string();
                return self.defer(&MetadataError::MissingDependencies(reason).into());
            }
            return self.apply();
        }
        let message = "metadata graph was deleted before materialization".to_string();
        let status = materialization_failure_status(
            &self.job,
            self.event()?,
            (message, self.job.failures),
            true,
            self.now_ms,
        );
        self.settled(Some(status))
    }

    /// Leaves the graph of this job to the commit that finishes it.
    pub(super) fn stage_job(
        &mut self,
        event: &MetadataEventRecord,
        raw: StagedRaw,
        first: bool,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        Ok(Next::Done(ProcessedMaterializationJob::staged(StagedJob {
            job_key: std::mem::take(&mut self.job_key),
            job: self.job.clone(),
            event: event.clone(),
            raw,
            first,
            row: self.row.clone().filter(was_revised),
            opens: may_open(event),
            captures: self.mode.captures,
            create_ms: self.create_ms(event),
        })))
    }

    /// When this node stored the create of this job, if it is the first try. Retried and parked
    /// jobs and creates of other nodes say nothing about the pace.
    fn create_ms(&self, event: &MetadataEventRecord) -> Option<u64> {
        let own_create = event.is_create() && self.node.node() == Some(event.node_id);
        let first_try = self.job.attempts == 0 && self.job.parks == 0;
        (own_create && first_try).then_some(event.occurred_at_ms)
    }

    /// Changes the graph with `effect`, whose answer `stage` takes. Until then the cache may show
    /// an older registry row, whose readers must not read the new content.
    pub(super) fn change_graph(
        &mut self,
        stage: JobStage,
        effect: MetadataEffect,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        let Some(row) = self.row.clone().filter(was_revised) else {
            self.stage = stage;
            return Ok(graph_call(effect));
        };
        self.stage = JobStage::Row(Box::new((stage, effect)));
        Ok(graph_call(MetadataEffect::CacheRecords {
            records: vec![row],
            generation: None,
        }))
    }

    /// Whether the status still waits for this create, so that no graph of the document was stored.
    pub(super) fn awaits_create(&self, event: &MetadataEventRecord) -> bool {
        event.is_create()
            && self.status.as_ref().is_some_and(|status| {
                status.event_id == event.event_id
                    && status.state != MaterializationState::Materialized
            })
    }

    /// Whether everybody may be let in once this event's graph is there. The finish decides it, or
    /// the return of an entry that is aside.
    pub(super) fn opens(&self, event: &MetadataEventRecord) -> bool {
        may_open(event) && self.row.as_ref().is_none_or(|row| !row.public)
    }

    pub(super) fn apply(&mut self) -> MaterializationTurn<ProcessedMaterializationJob> {
        self.apply_started_ms = self.now_ms;
        let event = self.event()?;
        if !merges(event) {
            let prepare = PrepareRawOperation::new(event.clone(), self.cache.clone());
            self.stage = JobStage::Raw;
            return Ok(Next::Call(IoCall::child(prepare)));
        }
        // A merge into a closed document may have to wait for an earlier change, while that one may
        // wait for the graph of this merge. So the graph changes at once.
        if self.mode.stages && !self.waits {
            let read = RawStateOperation::new(self.job.document_id);
            self.stage = JobStage::State;
            return Ok(Next::Call(IoCall::child(read)));
        }
        let (stage, effect) = self.first_change(event);
        self.change_graph(stage, effect)
    }

    /// The first of the two calls that change the graph and its readers, as a batch carries quads
    /// only. Further readers come second, so that no graph names them beside its old content.
    fn first_change(&self, event: &MetadataEventRecord) -> (JobStage, MetadataEffect) {
        match self.opens(event) {
            true => (JobStage::Change(None), graph_materialization_effect(event)),
            false => (JobStage::Policy, policy_effect(event)),
        }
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
                MetadataEvent::GraphPolicySet { .. } if self.opens(event) => self.export(graph_iri),
                MetadataEvent::GraphPolicySet { .. } => {
                    self.stage = JobStage::Change(None);
                    Ok(graph_call(graph_materialization_effect(event)))
                }
                other => Err(unexpected(other)),
            },
            JobStage::State => {
                let state = result.child::<Option<RawRevisionState>, RawReadError>()??;
                let revision = state.as_ref().and_then(|state| state.revision.as_ref());
                // The shapes of a Profile may come from another node, which no commit waits for.
                if revision.is_some_and(|revision| submission_profile_tag(&revision.jsonld)) {
                    self.mode.stages = false;
                    let (stage, effect) = self.first_change(event);
                    return self.change_graph(stage, effect);
                }
                // The create may have left rows, which only its status told until this event came.
                self.stage_job(event, StagedRaw::Merge(RawStateCache::of(state)), false)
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
                    if self.waits {
                        self.stage = JobStage::Parked;
                        return Ok(Next::Call(IoCall::Page {
                            space: DEAD_LETTER_KEYSPACE,
                            prefix: document_job_prefix(event.record.document_id),
                            after: None,
                            limit: 1,
                        }));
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
            // The earlier change may wait for this merge, so the finish waits for that one.
            JobStage::Parked => {
                let (rows, _) = result.page()?;
                let own = dead_letter_key(event.record.document_id, event.event_id);
                let earlier = self.unbuilt.first().is_some_and(|id| *id < event.event_id);
                if earlier || rows.first().is_some_and(|(key, _)| *key < own) {
                    let reason = "an earlier change of the closed document is not built yet";
                    return Err(MetadataError::MissingDependencies(reason.to_string()).into());
                }
                if !self.opens(event) {
                    return self.export(graph_iri);
                }
                self.stage = JobStage::Policy;
                Ok(graph_call(policy_effect(event)))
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
                let opens = self.opens(event);
                let event = event.clone();
                let prepare =
                    PrepareMergedOperation::new(event, (render, findings), self.cache.clone())
                        .opening(opens);
                self.stage = JobStage::Merged(Box::new(status));
                Ok(Next::Call(IoCall::child(prepare)))
            }
            JobStage::Merged(mut status) => {
                let plan = result.child::<RawEventPlan, RawReadError>()??;
                plan.cache(&mut self.cache);
                stamp_verdict(&mut status, &plan);
                let validation_write = profile_validation_entry(&status)?;
                self.mark(
                    event,
                    MaterializedCreateEvent {
                        raw_revision: plan.revision,
                        raw_state_write: plan.state_write,
                        validation_write: Some(validation_write),
                        newest: plan.state.last_event_id,
                    },
                )
            }
            JobStage::Raw => {
                let plan = result.child::<RawEventPlan, RawReadError>()??;
                if self.mode.stages {
                    let raw = StagedRaw::Known {
                        revision: plan.revision,
                        state_write: plan.state_write,
                    };
                    return self.stage_job(event, raw, self.awaits_create(event));
                }
                let effect = graph_materialization_effect(event);
                self.change_graph(JobStage::Apply(Box::new(plan)), effect)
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
        if !self.mode.captures {
            return self.check_window(event, materialized);
        }
        let Some(revision) = materialized.raw_revision.as_ref() else {
            let graph_iri = event.record.graph_iri.clone();
            self.stage = JobStage::Render(Box::new(materialized));
            return Ok(graph_call(MetadataEffect::ExportRoCrate { graph_iri }));
        };
        let graph = (revision.winning_event_id, revision.jsonld.clone());
        self.write_mark(materialized, graph)
    }

    /// Writes a checkpoint after the event when the window of the document is full.
    pub(super) fn check_window(
        &mut self,
        event: &MetadataEventRecord,
        materialized: MaterializedCreateEvent,
    ) -> MaterializationTurn<ProcessedMaterializationJob> {
        let checkpoint = CheckpointOperation::new(self.node.node(), event);
        self.stage = JobStage::Checkpoint(Box::new(materialized));
        Ok(Next::Call(IoCall::child(checkpoint)))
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
        let completed = CompletedMaterializationJob {
            job_key,
            document_job_key: Some(self.document_job_key()),
            status: Some(status),
            iri_index_writes: rows.writes,
            link_deletes: rows.deletes,
            raw_state_write: materialized.raw_state_write,
            validation_write: materialized.validation_write,
            merge: merges(event),
            opens: may_open(event),
            held: self.capture.is_some(),
            create_ms: self.create_ms(event),
            capture: self.capture.take(),
        };
        // The next event of the document replaces rows that only the finish stores.
        self.finish(ProcessedMaterializationJob {
            stop_group: true,
            ..ProcessedMaterializationJob::completed(completed, self.craqle_elapsed)
        })
    }
}

/// Ties the verdict on a merged graph to the newest event it holds, which a late merge is not.
fn stamp_verdict(status: &mut ProfileValidationStatus, plan: &RawEventPlan) {
    status.dataset_revision = plan.state.last_event_id;
    status.dataset_digest = (plan.revision.as_ref()).and_then(|revision| revision.dataset_digest);
}

/// Whether a registry row belongs to a later revision of its document.
fn was_revised(row: &MetadataRegistryRecord) -> bool {
    row.last_event_id != row.establishing_event_id
}

fn policy_effect(event: &MetadataEventRecord) -> MetadataEffect {
    MetadataEffect::SetGraphPolicy {
        graph_iri: event.record.graph_iri.clone(),
        policy: event_policy(event),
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
    let saved = matches!(
        &event.payload,
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::ReplaceRoCrate { .. },
            ..
        }
    );
    event.record.public && (saved || event.restates())
}

pub(super) fn graph_materialization_effect(event: &MetadataEventRecord) -> MetadataEffect {
    let policy = event_policy(event);
    let deterministic_actor = Some(deterministic_materialization_actor(event.event_id));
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
