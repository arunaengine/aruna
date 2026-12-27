//! Drives the materialization queue operations through their calls and answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::raw_events::RawReadError;
use super::super::raw_revision::{PrepareRawOperation, RawEventPlan, RawStateCache};
use super::due_scan::{
    DueJobs, DueJobsOperation, JobsExistOperation, PruneJobsOperation, ScannedJobs, StaleJob,
    global_row,
};
use super::job_apply::{
    JobStage, MaterializationJobOperation, MaterializedCreateEvent, OlderJobOperation,
    StagedAnswer, StagedJob, StagedRaw, graph_materialization_effect,
    materialization_failure_status, materialization_success_status,
};
use super::parked_requeue::{RequeueJobOperation, RequeueParkedOperation};
use super::tests::{create_event, save};
use super::{
    CommitFinishOperation, CommitOutcome, CompletedMaterializationJob, FinishedMaterializationJob,
    GroupJobs, GroupJobsOperation, JobGroupOperation, JobMode, JobSetOperation,
    MATERIALIZATION_PAGE_SIZE, MaterializationBatchOperation, MaterializationGroupOutcome,
    MaterializationTurn, Member, MetadataDrainResult, MetadataMaterializationError,
    NextTimerOperation, OPENING_PAGE_SIZE, PASSED_PARKS, ProcessedMaterializationJob,
    REQUEUE_PAGE_SIZE, SetOutcome, SetPart, ask_store, event_policy, finished_document_id,
    graph_call, lifecycle_read, record_read, sidecar_read, status_read,
};
use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::raw_events::RawRevisionState;
use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, GroupForm};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, GroupEvent, GroupResult};
use aruna_core::git::{CaptureMark, GitAnswer, GitNode, schedule_capture_drain};
use aruna_core::keyspaces::{
    CAPTURE_SEQUENCE_KEYSPACE, DEAD_LETTER_KEYSPACE, DOCUMENT_INDEX_KEYSPACE,
    DOCUMENT_JOB_KEYSPACE, EVENT_LOG_KEYSPACE, IRI_INDEX_KEYSPACE,
    MATERIALIZATION_CAPTURE_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE,
    MATERIALIZATION_STATUS_KEYSPACE, RAW_REVISION_KEYSPACE, REPOSITORY_LINK_KEYSPACE,
};
use aruna_core::metadata::{
    DeadLetterRecord, GraphLifecycleRecord, MaterializationState, MaterializationStatusRecord,
    MetadataBatch, MetadataBatchSource, MetadataEffect, MetadataError, MetadataEvent,
    MetadataEventPayload, MetadataEventRecord, MetadataMaterializationRecord, MetadataQuadOp,
    MetadataRawRevision,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::repository::link::{link_change_entry, schedule_drain};
use aruna_core::rows::HeldChange;
use aruna_core::rows::SettleRowsOperation;
use aruna_core::storage_entries::{
    capture_key, create_event_entry, dead_letter_entry, dead_letter_key, document_job_entry,
    document_job_key, document_job_prefix, event_log_prefix, graph_lifecycle_entry,
    logged_event_reads, materialization_job_key, materialization_status_entry,
    registry_write_entries,
};
use aruna_core::task::{TaskEvent, TaskKey};
use aruna_core::testing::batch_payload;
use aruna_core::types::{Key, Value};
use std::time::Duration;
use ulid::Ulid;

type Error = MetadataMaterializationError;

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn ids() -> (Ulid, Ulid) {
    (Ulid::from_bytes([31u8; 16]), Ulid::from_parts(31, 1))
}

fn event() -> MetadataEventRecord {
    let (document_id, event_id) = ids();
    create_event(document_id, event_id, "calls")
}

fn job(due_at_ms: u64) -> MetadataMaterializationRecord {
    let (document_id, event_id) = ids();
    MetadataMaterializationRecord {
        document_id,
        event_id,
        due_at_ms,
        attempts: 0,
        failures: 0,
        parks: 0,
    }
}

fn event_row() -> Value {
    create_event_entry(&event()).unwrap().2
}

/// The answer to the two reads of the create.
fn logged() -> IoResult {
    IoResult::Values(vec![None, Some(event_row())])
}

fn with_status(event: [(&'static str, Key); 2]) -> Vec<(&'static str, Key)> {
    let status = [status_read(ids().0)];
    status.into_iter().chain(event).collect()
}

fn sidecar_row(job: &MetadataMaterializationRecord) -> Value {
    document_job_entry(job).unwrap().2
}

fn job_key() -> Vec<u8> {
    materialization_job_key(&job(1)).to_vec()
}

fn sidecar_key() -> Vec<u8> {
    let (document_id, event_id) = ids();
    document_job_key(document_id, event_id).to_vec()
}

fn is_child<T>(next: &MaterializationTurn<T>) -> bool {
    matches!(next, Ok(Next::Call(IoCall::Child(_))))
}

fn page(space: &'static str, limit: usize) -> MaterializationTurn<()> {
    Ok(Next::Call(IoCall::Page {
        space,
        prefix: Key::from(Vec::new()),
        after: None,
        limit,
    }))
}

fn same_call<T: std::fmt::Debug>(next: MaterializationTurn<T>, call: MaterializationTurn<()>) {
    match (next, call) {
        (Ok(Next::Call(next)), Ok(Next::Call(call))) => assert_eq!(next, call),
        (next, call) => panic!("expected {call:?}, got {next:?}"),
    }
}

#[test]
fn timer_waits_due() {
    let mut timer = NextTimerOperation::new();
    timer.stamp(1_000);
    assert!(is_child(&timer.first()));
    let due: DueJobs = (Vec::new(), false, Some(4_000));
    let after = timer.next(child(Ok::<_, Error>(due)));
    assert_eq!(after, Ok(Next::Done(Some(Duration::from_millis(3_000)))));
}

#[test]
fn timer_fires_now() {
    let mut timer = NextTimerOperation::new();
    timer.first().unwrap();
    let due: DueJobs = (vec![(job_key(), job(1))], false, None);
    let after = timer.next(child(Ok::<_, Error>(due)));
    assert_eq!(after, Ok(Next::Done(Some(Duration::ZERO))));
}

#[test]
fn scan_finds_due() {
    let (document_id, event_id) = ids();
    let mut scan = DueJobsOperation::new(10, 4);
    let first = scan.first();
    same_call(
        first,
        page(MATERIALIZATION_JOB_KEYSPACE, MATERIALIZATION_PAGE_SIZE),
    );
    let rows = vec![(Key::from(job_key()), Value::from(Vec::new()))];
    let sidecars = scan.next(IoResult::Page { rows, next: None });
    let read = vec![sidecar_read(document_id, event_id)];
    same_call(sidecars, Ok(Next::Call(IoCall::Read(read))));
    let live = scan.next(IoResult::Values(vec![Some(sidecar_row(&job(1)))]));
    let reads = with_status(logged_event_reads(document_id, event_id));
    same_call(live, Ok(Next::Call(IoCall::Read(reads))));
    let done = scan.next(IoResult::Values(vec![None, None, Some(event_row())]));
    assert_eq!(
        done,
        Ok(Next::Done((vec![(job_key(), job(1))], false, None)))
    );
}

// Documents that a set works on keep their jobs, and the scan reads nothing for them.
#[test]
fn scan_skips_documents() {
    let ((taken_key, taken), (free_key, free)) = (document_job(1, 1), document_job(2, 1));
    let mut scan = DueJobsOperation::new(10, 4).skipping([taken.document_id].into());
    scan.first().unwrap();
    let rows = [taken_key, free_key].map(|key| (Key::from(key), Value::from(Vec::new())));
    let rows = rows.to_vec();
    let sidecars = scan.next(IoResult::Page { rows, next: None });
    let read = vec![sidecar_read(free.document_id, free.event_id)];
    same_call(sidecars, Ok(Next::Call(IoCall::Read(read))));
}

#[test]
fn scan_stops_future() {
    let mut scan = DueJobsOperation::new(10, 4);
    scan.first().unwrap();
    let future = materialization_job_key(&job(50));
    let rows = vec![(future, Value::from(Vec::new()))];
    let done = scan.next(IoResult::Page { rows, next: None });
    assert_eq!(done, Ok(Next::Done((Vec::new(), false, Some(50)))));
}

#[test]
fn scan_prunes_orphan() {
    let mut scan = DueJobsOperation::new(10, 4);
    scan.first().unwrap();
    let rows = vec![(Key::from(job_key()), Value::from(Vec::new()))];
    scan.next(IoResult::Page { rows, next: None }).unwrap();
    let prune = scan.next(IoResult::Values(vec![None]));
    assert!(is_child(&prune));
    let done = scan.next(child(Ok::<(), Error>(())));
    assert_eq!(done, Ok(Next::Done((Vec::new(), false, None))));
}

#[test]
fn prune_drops_rows() {
    let (document_id, event_id) = ids();
    let stale = StaleJob {
        index_key: job_key(),
        seen: Some(job(1)),
        drop_sidecar: true,
    };
    let mut prune = PruneJobsOperation::new(vec![stale]);
    assert_eq!(prune.transaction(), TransactionMode::Write);
    let read = vec![sidecar_read(document_id, event_id)];
    assert_eq!(prune.first(), Ok(Next::Call(IoCall::Read(read))));
    let sidecar = Key::from(sidecar_key());
    let deletes = vec![
        global_row(job_key()),
        (DOCUMENT_JOB_KEYSPACE, sidecar.clone()),
        (MATERIALIZATION_CAPTURE_KEYSPACE, sidecar),
    ];
    let deleted = prune.next(IoResult::Values(vec![Some(sidecar_row(&job(1)))]));
    assert_eq!(deleted, Ok(Next::Call(IoCall::Delete(deletes))));
    assert_eq!(prune.next(IoResult::Done), Ok(Next::Done(())));
}

#[test]
fn prune_spares_retry() {
    let stale = StaleJob {
        index_key: job_key(),
        seen: Some(job(1)),
        drop_sidecar: true,
    };
    let mut prune = PruneJobsOperation::new(vec![stale]);
    prune.first().unwrap();
    let retry = MetadataMaterializationRecord {
        attempts: 1,
        ..job(1)
    };
    let kept = prune.next(IoResult::Values(vec![Some(sidecar_row(&retry))]));
    assert_eq!(kept, Ok(Next::Done(())));
}

#[test]
fn load_drops_malformed() {
    let (document_id, _) = ids();
    let mut load = GroupJobsOperation::new(document_id);
    let read = vec![status_read(document_id)];
    assert_eq!(load.first(), Ok(Next::Call(IoCall::Read(read))));
    let page = load.next(IoResult::Values(vec![None]));
    let prefix = Key::from(document_job_prefix(document_id));
    let call = IoCall::Page {
        space: DOCUMENT_JOB_KEYSPACE,
        prefix,
        after: None,
        limit: MATERIALIZATION_PAGE_SIZE,
    };
    assert_eq!(page, Ok(Next::Call(call)));
    let key = Key::from(sidecar_key());
    let rows = vec![(key.clone(), Value::from(vec![1, 2, 3]))];
    let deleted = load.next(IoResult::Page { rows, next: None });
    let delete = SettleRowsOperation::delete(DOCUMENT_JOB_KEYSPACE, key, vec![1, 2, 3]);
    assert_eq!(deleted, Ok(Next::Call(delete.into_call())));
    let settled = child(Ok::<_, IoError>(()));
    assert_eq!(load.next(settled), Ok(Next::Done(GroupJobs::default())));
}

#[test]
fn older_event_blocks() {
    let (document_id, event_id) = ids();
    let mut older = OlderJobOperation::new(vec![job(1)]);
    let reads = logged_event_reads(document_id, event_id).to_vec();
    assert_eq!(older.first(), Ok(Next::Call(IoCall::Read(reads))));
    let blocked = older.next(logged());
    assert_eq!(blocked, Ok(Next::Done(Some(job(1)))));
}

#[test]
fn older_orphan_pruned() {
    let mut older = OlderJobOperation::new(vec![job(1)]);
    older.first().unwrap();
    assert!(is_child(&older.next(IoResult::Values(vec![None, None]))));
    let done = older.next(child(Ok::<(), Error>(())));
    assert_eq!(done, Ok(Next::Done(None)));
}

fn job_run(status: Option<MaterializationStatusRecord>) -> MaterializationJobOperation {
    let mut run = MaterializationJobOperation::new(
        (job_key(), job(1)),
        status,
        RawStateCache::default(),
        GitNode::default(),
    );
    run.stamp(5);
    run
}

// Only a create whose own status still waits skips the rows of an earlier graph. Whatever else the
// status says, the graph may have left some.
#[test]
fn first_graph_known() {
    let first = |status: Option<MaterializationStatusRecord>, event: &MetadataEventRecord| {
        job_run(status).awaits_create(event)
    };
    let (create, mut merge) = (event(), event());
    let pending = MaterializationStatusRecord::pending(&create, 1);
    assert!(first(Some(pending.clone()), &create));
    let newer = create_event(ids().0, Ulid::from_parts(32, 1), "newer");
    let newer = MaterializationStatusRecord::pending(&newer, 1);
    let done = materialization_success_status(&job(1), &create, None, 1);
    for status in [None, Some(newer), Some(done)] {
        assert!(!first(status, &create));
    }
    merge.payload = MetadataEventPayload::Checkpoint { snapshot: None };
    assert!(!first(Some(pending), &merge));
}

/// The answer to the first read of a job: its event, no registry row and no deletion.
fn found_event() -> IoResult {
    IoResult::Values(vec![None, Some(event_row()), None, None])
}

fn processed(
    turn: MaterializationTurn<ProcessedMaterializationJob>,
) -> ProcessedMaterializationJob {
    match turn {
        Ok(Next::Done(processed)) => processed,
        other => panic!("expected a processed job, got {other:?}"),
    }
}

#[test]
fn missing_event_settles() {
    let (document_id, event_id) = ids();
    let mut run = job_run(None);
    let mut read = logged_event_reads(document_id, event_id).to_vec();
    read.extend([record_read(document_id), lifecycle_read(document_id)]);
    assert_eq!(run.first(), Ok(Next::Call(IoCall::Read(read))));
    let processed = processed(run.next(IoResult::Values(vec![None, None, None, None])));
    let settled = CompletedMaterializationJob::without_rows(job_key(), sidecar_key(), None);
    let finished = FinishedMaterializationJob::Completed(settled);
    assert_eq!(processed.finished, Some(finished));
    assert!(processed.attempted);
    assert!(!processed.stop_group);
}

#[test]
fn deleted_graph_fails() {
    let mut run = job_run(None);
    run.first().unwrap();
    let record = event().record;
    let deleted = GraphLifecycleRecord::deleted(
        record.graph_iri,
        record.realm_id,
        record.group_id,
        record.document_id,
        2,
    );
    let deleted = graph_lifecycle_entry(&deleted).unwrap().2;
    let read = IoResult::Values(vec![None, Some(event_row()), None, Some(deleted)]);
    let processed = processed(run.next(read));
    let Some(FinishedMaterializationJob::Completed(completed)) = processed.finished else {
        panic!("expected a completed job");
    };
    let status = completed.status.expect("failed status");
    assert_eq!(status.state, MaterializationState::Failed);
    assert_eq!(status.updated_at_ms, 5);
}

#[test]
fn prepare_failure_reschedules() {
    let mut run = job_run(None);
    run.first().unwrap();
    let prepare = run.next(found_event());
    assert!(is_child(&prepare));
    let failure = RawReadError::UnexpectedEvent("raw".to_string());
    let processed = processed(run.next(child(Err::<RawEventPlan, _>(failure))));
    assert!(matches!(
        processed.finished,
        Some(FinishedMaterializationJob::Rescheduled { .. })
    ));
    assert!(processed.stop_group);
}

// Only a change whose content the graph store rejects is merged without it. After any other failure
// a later try may still build it, and a change that opens the document must not lose its removals.
#[test]
fn only_rejected_dropped() {
    let jsonld = || "{}".to_string();
    let entry = || MetadataBatchSource::UpsertDataEntity { jsonld: jsonld() };
    let whole = || MetadataBatchSource::ReplaceRoCrate { jsonld: jsonld() };
    let change = |public: bool, authored: MetadataBatchSource| {
        let mut event = event();
        event.record.public = public;
        let batch = MetadataBatch {
            graph_iri: event.record.graph_iri.clone(),
            actor: [7; 32],
            counter: 3,
            base_clock: craqle::VectorClock::default(),
            ops: vec![MetadataQuadOp::Remove {
                subject: "<#a b>".to_string(),
                predicate: "<http://schema.org/name>".to_string(),
                object: "\"a\"".to_string(),
                witnessed: craqle::VectorClock::default(),
            }],
            timestamp_millis: 1,
        };
        event.payload = MetadataEventPayload::ApplyBatch { batch, authored };
        event
    };
    let merging = |event: &MetadataEventRecord| {
        let mut run = job_run(None);
        run.event = Some(event.clone());
        run.stage = JobStage::Change(None);
        run
    };
    let failed = |error: MetadataError| {
        let event = MetadataEvent::Error {
            graph_iri: None,
            error,
        };
        IoResult::Event(Box::new(Event::Metadata(event)))
    };
    let invalid = || failed(MetadataError::InvalidInput("term".to_string()));
    let waits = |turn| {
        let finished = processed(turn).finished;
        matches!(
            finished,
            Some(FinishedMaterializationJob::Rescheduled { .. })
        )
    };

    let text = || "down".to_string();
    for error in [
        MetadataError::Persist(text()),
        MetadataError::Backend(text()),
        MetadataError::TimedOut(text()),
        MetadataError::TaskJoin(text()),
        MetadataError::MissingDependencies(text()),
        MetadataError::ChannelClosed,
    ] {
        let label = format!("{error:?}");
        assert!(
            waits(merging(&change(true, entry())).next(failed(error))),
            "{label}"
        );
    }

    for (event, dropped) in [
        (change(true, entry()), true),
        (change(false, entry()), true),
        (change(false, whole()), true),
        (change(true, whole()), false),
        (event(), false),
    ] {
        let mut run = merging(&event);
        let turn = run.next(invalid());
        if !dropped {
            assert!(waits(turn), "{:?}", event.payload);
            continue;
        }
        let MetadataEventPayload::ApplyBatch { mut batch, .. } = event.payload else {
            panic!("the change is a batch");
        };
        batch.ops.clear();
        let graph_iri = batch.graph_iri.clone();
        let merge = MetadataEffect::MergeBatch { graph_iri, batch };
        assert_eq!(turn, Ok(graph_call(merge)));
        // The graph store rejects the place in the order too, so nothing is tried again.
        let finished = processed(run.next(invalid())).finished;
        let Some(FinishedMaterializationJob::Completed(job)) = finished else {
            panic!("the build ends: {finished:?}");
        };
        assert_eq!(job.status.unwrap().state, MaterializationState::Failed);
    }
}

#[test]
fn advanced_retry_removed() {
    let status = MaterializationStatusRecord {
        attempts: 1,
        ..MaterializationStatusRecord::pending(&event(), 1)
    };
    let mut run = job_run(Some(status));
    run.first().unwrap();
    let removed = run.next(found_event());
    let delete = vec![global_row(job_key())];
    assert_eq!(removed, Ok(Next::Call(IoCall::Delete(delete))));
    let processed = processed(run.next(IoResult::Done));
    assert_eq!(processed.finished, None);
    assert!(!processed.attempted);
}

#[test]
fn group_counts_jobs() {
    let mut group = JobGroupOperation::new(vec![(job_key(), job(1))], GitNode::default());
    assert!(is_child(&group.first()));
    assert!(is_child(
        &group.next(child(Ok::<_, Error>(GroupJobs::default())))
    ));
    let settled = CompletedMaterializationJob::without_rows(job_key(), sidecar_key(), None);
    let run = ProcessedMaterializationJob::completed(settled, Duration::from_millis(3));
    let Ok(Next::Done(outcome)) = group.next(child(Ok::<_, Error>(run))) else {
        panic!("expected the group outcome");
    };
    assert_eq!(outcome.processed, 1);
    assert_eq!(outcome.finished.len(), 1);
    assert_eq!(outcome.craqle_elapsed, Duration::from_millis(3));
    assert_eq!(outcome.error, None);
}

#[test]
fn group_keeps_failure() {
    let mut group = JobGroupOperation::new(vec![(job_key(), job(1))], GitNode::default());
    group.first().unwrap();
    let failure = || Error::Storage(StorageError::Timeout);
    let done = group.next(child(Err::<GroupJobs, _>(failure())));
    let Ok(Next::Done(outcome)) = done else {
        panic!("expected the group outcome");
    };
    assert_eq!(outcome.error, Some(failure()));
}

#[test]
fn plan_parks_job() {
    let (document_id, event_id) = ids();
    let status = materialization_failure_status(&job(1), &event(), ("boom".into(), 10), true, 5);
    let parked = FinishedMaterializationJob::Parked {
        job_key: job_key(),
        job: job(1),
        status,
        merge: false,
    };
    let mut commit = CommitFinishOperation::new(vec![parked]);
    commit.stamp(5);
    let dead_letter = (DEAD_LETTER_KEYSPACE, dead_letter_key(document_id, event_id));
    let reads = vec![status_read(document_id), dead_letter];
    assert_eq!(commit.first(), Ok(Next::Call(IoCall::Read(reads))));
    let written = commit.next(IoResult::Values(vec![None, None]));
    let Ok(Next::Call(IoCall::Write(writes))) = written else {
        panic!("expected the finish writes, got {written:?}");
    };
    assert!((writes.iter()).any(|(space, _, _)| *space == DEAD_LETTER_KEYSPACE));
    let deleted = commit.next(IoResult::Done);
    let Ok(Next::Call(IoCall::Delete(deletes))) = deleted else {
        panic!("expected the finish deletes, got {deleted:?}");
    };
    assert!(deletes.contains(&global_row(job_key())));
}

// The guard reads run in the write transaction, so a status written meanwhile fails the
// commit with a conflict the drain's retry reruns, and the writes come before the deletes.
#[test]
fn commit_writes_first() {
    let status = materialization_failure_status(&job(1), &event(), ("boom".into(), 10), true, 5);
    let parked = FinishedMaterializationJob::Parked {
        job_key: job_key(),
        job: job(1),
        status,
        merge: false,
    };
    let mut commit = CommitFinishOperation::new(vec![parked]);
    assert_eq!(commit.transaction(), TransactionMode::Write);
    assert!(matches!(commit.first(), Ok(Next::Call(IoCall::Read(_)))));
    let written = commit.next(IoResult::Values(vec![None, None]));
    assert!(matches!(written, Ok(Next::Call(IoCall::Write(_)))));
    assert!(matches!(
        commit.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(_)))
    ));
    assert_eq!(
        commit.next(IoResult::Done),
        Ok(Next::Done(CommitOutcome::default()))
    );
    let conflict = Error::from(IoError::Conflict);
    assert!(CommitFinishOperation::is_conflict(&conflict));
}

fn marking() -> MaterializationJobOperation {
    let job_ids = (job_key(), job(1));
    let cache = RawStateCache::default();
    let mut operation = MaterializationJobOperation::new(job_ids, None, cache, GitNode::default());
    operation.stamp(40);
    operation.event = Some(event());
    operation
}

fn materialized(raw_revision: Option<MetadataRawRevision>) -> MaterializedCreateEvent {
    let state_write = (
        RAW_REVISION_KEYSPACE,
        Key::from(vec![1]),
        Value::from(vec![2]),
    );
    MaterializedCreateEvent {
        raw_revision,
        raw_state_write: Some(state_write),
        validation_write: None,
        newest: ids().1,
    }
}

// The hold row a job writes before its finish; the job keeps the mark itself for the finish.
fn hold_write() -> MaterializationTurn<ProcessedMaterializationJob> {
    let row = (
        MATERIALIZATION_CAPTURE_KEYSPACE,
        Key::from(sidecar_key()),
        Value::from(Vec::new()),
    );
    Ok(Next::Call(IoCall::Write(vec![row])))
}

fn capture_mark(event_id: Ulid, jsonld: &str) -> CaptureMark {
    CaptureMark {
        event_id,
        jsonld: jsonld.to_string(),
    }
}

// The capture mark holds the graph the job displays, so the drain snapshots that graph.
#[test]
fn mark_holds_revision() {
    let revision = MetadataRawRevision {
        jsonld: "{}".to_string(),
        winning_event_id: ids().1,
        context_digest: [1; 32],
        dataset_digest: None,
        merged: None,
    };
    let mut operation = marking();
    let written = operation.mark(&event(), materialized(Some(revision)));
    assert_eq!(written, hold_write());
    assert_eq!(operation.capture, Some(capture_mark(ids().1, "{}")));
}

// A job without a displayed revision, as a scaffold, exports the graph it made for its mark.
#[test]
fn scaffold_mark_exported() {
    let mut operation = marking();
    let graph_iri = event().record.graph_iri;
    let export = MetadataEffect::ExportRoCrate {
        graph_iri: graph_iri.clone(),
    };
    let marked = operation.mark(&event(), materialized(None));
    assert_eq!(marked, Ok(graph_call(export)));
    let jsonld = "{\"name\":\"scaffold\"}".to_string();
    let exported = MetadataEvent::RoCrateExportResult {
        graph_iri,
        jsonld: jsonld.clone(),
    };
    let exported = IoResult::Event(Box::new(Event::Metadata(exported)));
    assert_eq!(operation.next(exported), hold_write());
    assert_eq!(operation.capture, Some(capture_mark(ids().1, &jsonld)));
}

// A scaffold applied in the job's own run reaches its mark export, so the job never defers.
#[test]
fn applied_scaffold_marked() {
    let mut prepare = PrepareRawOperation::new(event(), RawStateCache::default());
    prepare.first().unwrap();
    let plan = match prepare.next(child(Ok::<_, RawReadError>(None::<RawRevisionState>))) {
        Ok(Next::Done(plan)) => plan,
        other => panic!("expected a raw plan, got {other:?}"),
    };
    let mut operation = marking();
    operation.stage = JobStage::Raw;
    let applied = operation.next(child(Ok::<_, RawReadError>(plan)));
    let create = graph_materialization_effect(&event());
    assert_eq!(applied, Ok(graph_call(create)));
    let graph_iri = event().record.graph_iri;
    let created = MetadataEvent::CreateCrateResult {
        graph_iri: graph_iri.clone(),
        batch: MetadataBatch {
            graph_iri: graph_iri.clone(),
            actor: [1; 32],
            counter: 1,
            base_clock: craqle::VectorClock::default(),
            ops: Vec::new(),
            timestamp_millis: 1,
        },
    };
    let created = IoResult::Event(Box::new(Event::Metadata(created)));
    let export = MetadataEffect::ExportRoCrate { graph_iri };
    assert_eq!(operation.next(created), Ok(graph_call(export)));
}

// Only a public save can open a closed document, so only its build forgets the texts from before.
#[test]
fn held_marks_opening() {
    let entry = MetadataBatchSource::RemoveDataEntity {
        id: "./a".to_string(),
    };
    let mut changed = save(ids(), (1, true), &[]);
    changed.payload = batch_payload(entry);
    let saved = save(ids(), (1, true), &[]);
    for (open, event, opening) in [
        (false, &saved, true),
        (true, &saved, false),
        (false, &changed, false),
    ] {
        let mut row = event.record.clone();
        row.public = open;
        let mut operation = marking();
        operation.row = Some(row);
        assert_eq!(operation.opens(event), opening);
    }
}

/// One page of the log with these events.
fn log_page(events: &[&MetadataEventRecord], next: Option<Key>) -> IoResult {
    let rows = events.iter().map(|event| {
        let (_, key, value) = create_event_entry(event).unwrap();
        (key, value)
    });
    let rows = rows.collect();
    IoResult::Page { rows, next }
}

// The commit that stores the graph and the raw text of a public change also lets in the readers the
// row held back, if the change knew all that closed the document. Newer changes do not matter.
#[test]
fn finish_opens_row() {
    let (closed, again) = (Ulid::from_parts(31, 2), Ulid::from_parts(31, 3));
    let closings = [
        save((ids().0, closed), (2, false), &[]),
        save((ids().0, again), (3, false), &[]),
    ];
    for (known, opens, newest) in [
        (&[2u8, 3][..], true, false),
        (&[2], false, false),
        (&[], false, true),
    ] {
        let mut row = event().record;
        row.public = false;
        if !newest {
            row.last_event_id = again;
        }
        let status = materialization_success_status(&job(1), &event(), None, 50);
        let raw = materialized(None).raw_state_write.expect("a state row");
        let mut stored = CompletedMaterializationJob::without_rows(job_key(), sidecar_key(), None);
        stored.status = Some(status);
        stored.raw_state_write = Some(raw.clone());
        stored.opens = true;
        let mut commit =
            CommitFinishOperation::new(vec![FinishedMaterializationJob::Completed(stored)]);
        commit.first().unwrap();
        let held = Some(postcard::to_allocvec(&row).unwrap().into());
        let read = |after| {
            Ok(Next::Call(IoCall::Page {
                space: EVENT_LOG_KEYSPACE,
                prefix: event_log_prefix(ids().0),
                after,
                limit: OPENING_PAGE_SIZE,
            }))
        };
        assert_eq!(commit.next(IoResult::Values(vec![None, held])), read(None));
        let opening = save(ids(), (1, true), known);
        let after = Some(Key::from(vec![1]));
        let first = log_page(&[&opening, &closings[0]], after.clone());
        assert_eq!(commit.next(first), read(after));
        let asked = commit.next(log_page(&[&closings[1]], None));
        let written = linked(&mut commit, asked, false);
        let Ok(Next::Call(IoCall::Write(writes))) = written else {
            panic!("expected the finish writes, got {written:?}");
        };
        assert!(writes.contains(&raw));
        row.public = true;
        for entry in registry_write_entries(&row).unwrap() {
            assert_eq!(writes.contains(&entry), opens, "{known:?}, {}", entry.0);
        }
        commit.next(IoResult::Done).unwrap();
        let done = CommitOutcome {
            opened: Vec::from_iter(opens.then_some(row)),
            marked: false,
        };
        assert_eq!(commit.next(IoResult::Done), Ok(Next::Done(done)));
    }
}

// One finish of an older public change and the newest private one keeps the document closed.
#[test]
fn close_wins_batch() {
    let mut first = captured(ids().1, "open", true);
    let FinishedMaterializationJob::Completed(job) = &mut first else {
        panic!("a completed job");
    };
    job.opens = true;
    let id = ids().1.increment().unwrap();
    let last = save((ids().0, id), (2, false), &[]);
    let pending = MaterializationStatusRecord::pending(&last, 45);
    let row = postcard::to_allocvec(&last.record).unwrap().into();
    let status = materialization_status_entry(&pending).unwrap().2;

    let mut finish = CommitFinishOperation::new(vec![first, captured(id, "closed", true)]);
    finish.first().unwrap();
    let read = finish.next(IoResult::Values(vec![Some(status), Some(row), None]));
    assert!(matches!(read, Ok(Next::Call(IoCall::Page { .. }))));
    let asked = finish.next(log_page(&[&save(ids(), (1, true), &[]), &last], None));
    let written = linked(&mut finish, asked, false);
    let Ok(Next::Call(IoCall::Write(writes))) = written else {
        panic!("expected the finish writes, got {written:?}");
    };
    assert!((writes.iter()).all(|(space, _, _)| *space != DOCUMENT_INDEX_KEYSPACE));
}

// The finish that stores a create's graph queues its capture mark as the document's first and
// drops the hold; a job that stored none only drops its hold.
#[test]
fn finish_readies_mark() {
    let capture = capture_mark(ids().1, "{}");
    let status = materialization_success_status(&job(1), &event(), None, 50);
    let mut stored = CompletedMaterializationJob::without_rows(job_key(), sidecar_key(), None);
    stored.status = Some(status);
    stored.capture = Some(capture.clone());
    let mut commit =
        CommitFinishOperation::new(vec![FinishedMaterializationJob::Completed(stored)]);
    commit.first().unwrap();
    let asked = commit.next(IoResult::Values(vec![None, None]));
    let written = linked(&mut commit, asked, false);
    let Ok(Next::Call(IoCall::Write(writes))) = written else {
        panic!("expected the finish writes, got {written:?}");
    };
    assert!(writes.contains(&queued(0, &capture)));
    assert!(!writes.contains(&counter(1)));
    let deleted = commit.next(IoResult::Done);
    let Ok(Next::Call(IoCall::Delete(deletes))) = deleted else {
        panic!("expected the finish deletes, got {deleted:?}");
    };
    assert!(deletes.contains(&hold()));

    let mut unstored = CompletedMaterializationJob::without_rows(job_key(), sidecar_key(), None);
    unstored.capture = Some(capture);
    let mut commit =
        CommitFinishOperation::new(vec![FinishedMaterializationJob::Completed(unstored)]);
    commit.first().unwrap();
    let deleted = commit.next(IoResult::Values(vec![None, None]));
    let Ok(Next::Call(IoCall::Delete(deletes))) = deleted else {
        panic!("expected the finish deletes, got {deleted:?}");
    };
    assert!(deletes.contains(&hold()));
}

/// Answers a finish that asks whether the node has any repository link.
fn linked(
    commit: &mut CommitFinishOperation,
    asked: MaterializationTurn<CommitOutcome>,
    any: bool,
) -> MaterializationTurn<CommitOutcome> {
    let page = IoCall::Page {
        space: REPOSITORY_LINK_KEYSPACE,
        prefix: Key::from(Vec::new()),
        after: None,
        limit: 1,
    };
    assert_eq!(asked, Ok(Next::Call(page)));
    let row = (Key::from(vec![1; 32]), Value::from(vec![1]));
    let rows = any.then_some(row).into_iter().collect();
    commit.next(IoResult::Page { rows, next: None })
}

// The new status and the change row for the link queue are one write. A node without any link
// writes no change row and says so.
#[test]
fn link_learns_change() {
    for any in [true, false] {
        let mut done = CompletedMaterializationJob::without_rows(job_key(), sidecar_key(), None);
        done.status = Some(materialization_success_status(&job(1), &event(), None, 50));
        let mut commit =
            CommitFinishOperation::new(vec![FinishedMaterializationJob::Completed(done)]);
        commit.stamp(7);
        commit.first().unwrap();
        let asked = commit.next(IoResult::Values(vec![None]));
        let written = linked(&mut commit, asked, any);
        let Ok(Next::Call(IoCall::Write(writes))) = written else {
            panic!("expected the finish writes, got {written:?}");
        };
        assert_eq!(writes.contains(&link_change_entry(ids().0, 7)), any);
        let status =
            |(space, _, _): &(&'static str, _, _)| *space == MATERIALIZATION_STATUS_KEYSPACE;
        assert!(writes.iter().any(status));
        commit.next(IoResult::Done).unwrap();
        let marked = CommitOutcome {
            marked: any,
            ..CommitOutcome::default()
        };
        assert_eq!(commit.next(IoResult::Done), Ok(Next::Done(marked)));
    }
}

fn hold() -> (&'static str, Key) {
    (MATERIALIZATION_CAPTURE_KEYSPACE, Key::from(sidecar_key()))
}

fn queued(sequence: u64, mark: &CaptureMark) -> (&'static str, Key, Value) {
    (
        MATERIALIZATION_CAPTURE_KEYSPACE,
        capture_key(ids().0, sequence),
        Value::from(mark.to_bytes().unwrap()),
    )
}

fn counter(next: u64) -> (&'static str, Key, Value) {
    (
        CAPTURE_SEQUENCE_KEYSPACE,
        Key::from(ids().0.to_bytes().to_vec()),
        Value::from(next.to_be_bytes().to_vec()),
    )
}

// A newer event still pending wins the status guard, but the graph this job made stays the
// newest one materialized, so the finish queues its capture and leaves the status alone.
#[test]
fn pending_readies_capture() {
    let capture = capture_mark(ids().1, "{}");
    let mut done = CompletedMaterializationJob::without_rows(job_key(), sidecar_key(), None);
    done.status = Some(materialization_success_status(&job(1), &event(), None, 50));
    done.capture = Some(capture.clone());
    let newer = create_event(ids().0, Ulid::from_parts(32, 1), "newer");
    let pending = MaterializationStatusRecord::pending(&newer, 45);
    let (_, _, pending) = materialization_status_entry(&pending).unwrap();
    let mut commit = CommitFinishOperation::new(vec![FinishedMaterializationJob::Completed(done)]);
    commit.first().unwrap();
    let written = commit.next(IoResult::Values(vec![Some(pending), None]));
    let Ok(Next::Call(IoCall::Write(writes))) = written else {
        panic!("expected the finish writes, got {written:?}");
    };
    assert_eq!(writes, vec![queued(0, &capture)]);
}

// A finished job whose graph the finish keeps, with the capture its job made.
fn captured(event_id: Ulid, jsonld: &str, merge: bool) -> FinishedMaterializationJob {
    let event = create_event(ids().0, event_id, "ordered");
    let job = MetadataMaterializationRecord::new(&event, 1);
    let job_key = materialization_job_key(&job).to_vec();
    let hold = document_job_key(ids().0, event_id).to_vec();
    let mut done = CompletedMaterializationJob::without_rows(job_key, hold, None);
    done.status = Some(materialization_success_status(&job, &event, None, 50));
    done.merge = merge;
    let raw_state = (
        RAW_REVISION_KEYSPACE,
        Key::from(vec![1]),
        Value::from(vec![2]),
    );
    done.raw_state_write = merge.then_some(raw_state);
    done.capture = Some(capture_mark(ids().1, jsonld));
    FinishedMaterializationJob::Completed(done)
}

// Two graphs of one document with the same winning event, whose job keys sort against the order
// they finished in, queue in finish order after the sequence the document already counted.
#[test]
fn finish_orders_captures() {
    let newer = captured(Ulid::from_parts(33, 1), "newer", false);
    let late = captured(Ulid::from_parts(32, 1), "late", true);
    let mut commit = CommitFinishOperation::new(vec![newer, late]);
    commit.first().unwrap();
    let counted = Value::from(5u64.to_be_bytes().to_vec());
    let asked = commit.next(IoResult::Values(vec![None, Some(counted)]));
    let written = linked(&mut commit, asked, false);
    let Ok(Next::Call(IoCall::Write(writes))) = written else {
        panic!("expected the finish writes, got {written:?}");
    };
    assert!(writes.contains(&queued(5, &capture_mark(ids().1, "newer"))));
    assert!(writes.contains(&queued(6, &capture_mark(ids().1, "late"))));
    assert!(writes.contains(&counter(7)));
}

// The capture of a create needs no counter: whatever comes with or after it counts from 1, also
// when it finishes first.
#[test]
fn create_stores_none() {
    let create = || captured(Ulid::from_parts(32, 1), "create", false);
    let merge = || captured(Ulid::from_parts(33, 1), "merge", true);
    let captures = |jobs: Vec<FinishedMaterializationJob>, counted: Option<u64>| {
        let mut commit = CommitFinishOperation::new(jobs);
        commit.first().unwrap();
        let counted = counted.map(|next| Value::from(next.to_be_bytes().to_vec()));
        let asked = commit.next(IoResult::Values(vec![None, counted]));
        let Ok(Next::Call(IoCall::Write(writes))) = linked(&mut commit, asked, false) else {
            panic!("expected the finish writes");
        };
        let ours = [MATERIALIZATION_CAPTURE_KEYSPACE, CAPTURE_SEQUENCE_KEYSPACE];
        let rows = writes
            .into_iter()
            .filter(|(space, _, _)| ours.contains(space));
        rows.collect::<Vec<_>>()
    };
    let (first, second) = (
        capture_mark(ids().1, "create"),
        capture_mark(ids().1, "merge"),
    );
    assert_eq!(captures(vec![create()], None), [queued(0, &first)]);
    assert_eq!(
        captures(vec![merge()], None),
        [queued(1, &second), counter(2)]
    );
    assert_eq!(
        captures(vec![create()], Some(2)),
        [queued(2, &first), counter(3)]
    );
    assert_eq!(
        captures(vec![create(), merge()], None),
        [queued(0, &first), queued(1, &second), counter(2)]
    );
}

fn drain_result(turn: MaterializationTurn<MetadataDrainResult>) -> MetadataDrainResult {
    match turn {
        Ok(Next::Done(result)) => result,
        other => panic!("expected the drain result, got {other:?}"),
    }
}

#[test]
fn batch_empty_queue() {
    let mut batch = MaterializationBatchOperation::new(GitNode::default(), 2, true);
    batch.stamp(100);
    assert!(is_child(&batch.first()));
    let scanned: DueJobs = (Vec::new(), false, Some(400));
    let result = drain_result(batch.next(child(Ok::<_, Error>(scanned))));
    assert_eq!(result.processed, 0);
    assert!(!result.has_more_due);
    assert_eq!(result.next_due_after, Some(Duration::from_millis(300)));
}

fn document_job(number: u64, due_at_ms: u64) -> (Vec<u8>, MetadataMaterializationRecord) {
    let job = MetadataMaterializationRecord {
        document_id: Ulid::from_parts(number, 1),
        ..job(due_at_ms)
    };
    (materialization_job_key(&job).to_vec(), job)
}

// The first scan took the whole time of a run, which still starts its first set.
#[test]
fn slow_scan_progresses() {
    let mut batch = MaterializationBatchOperation::new(GitNode::default(), 1, false);
    batch.stamp(100);
    batch.first().unwrap();
    batch.stamp(100 + super::RUN_FOR_MS);
    let due: DueJobs = (vec![document_job(1, 1)], false, None);
    batch.next(child(Ok::<_, Error>(due))).unwrap();
    let none = GitAnswer::Failed("no store".to_string());
    let answer = IoResult::Event(Box::new(Event::Git(Box::new(none))));
    let _ = added(batch.next(answer));
    assert_eq!(open_documents(&batch).len(), 1);
}

/// A drain of `sets` places whose first scan found the due `jobs`, up to its first sets.
fn draining(
    sets: usize,
    jobs: ScannedJobs,
) -> (
    MaterializationBatchOperation,
    MaterializationTurn<MetadataDrainResult>,
) {
    let mut batch = MaterializationBatchOperation::new(GitNode::default(), sets, true);
    batch.stamp(100);
    batch.first().unwrap();
    let document_id = jobs[0].1.document_id;
    let scanned: DueJobs = (jobs, false, None);
    let asked = batch.next(child(Ok::<_, Error>(scanned)));
    assert_eq!(asked, Ok(Next::Call(ask_store(document_id))));
    let none = GitAnswer::Failed("no store".to_string());
    let turn = batch.next(IoResult::Event(Box::new(Event::Git(Box::new(none)))));
    assert!(!batch.mode.captures, "nobody takes captures here");
    (batch, turn)
}

/// The effects a turn adds to the window.
fn added(turn: MaterializationTurn<MetadataDrainResult>) -> Vec<Effect> {
    match turn {
        Ok(Next::Call(IoCall::Group(group))) if group.form == GroupForm::Tasks => group.members,
        other => panic!("expected window members, got {other:?}"),
    }
}

fn member<T>(index: usize, outcome: T) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
{
    let outcome = Event::Child(ChildOutcome::new(Ok::<_, Error>(outcome)));
    IoResult::Group(GroupEvent::Member {
        index,
        result: GroupResult::Done(Box::new(outcome)),
    })
}

fn done_set() -> SetOutcome {
    SetOutcome {
        processed: 1,
        marked: true,
        ..SetOutcome::default()
    }
}

fn nothing_due() -> DueJobs {
    (Vec::new(), false, None)
}

// Walks a drain of one due document to the end of its sets.
fn finishing() -> MaterializationBatchOperation {
    let (mut batch, turn) = draining(2, vec![(job_key(), job(1))]);
    // The second member looks for others while the set runs.
    assert_eq!(added(turn).len(), 2);
    assert_eq!(added(batch.next(member(0, done_set()))).len(), 0);
    let pause = IoResult::Group(GroupEvent::Member {
        index: 1,
        result: GroupResult::Done(Box::new(Event::Delayed)),
    });
    assert_eq!(added(batch.next(pause)).len(), 1);
    assert_eq!(added(batch.next(member(2, nothing_due()))).len(), 0);
    batch
}

/// The documents of the open sets, each at most once.
fn open_documents(batch: &MaterializationBatchOperation) -> Vec<Vec<Ulid>> {
    let sets = batch
        .members
        .iter()
        .flatten()
        .filter_map(|open| match open {
            Member::Set { documents, .. } => Some(documents.clone()),
            _ => None,
        });
    let sets: Vec<_> = sets.collect();
    let all: Vec<_> = sets.iter().flatten().collect();
    let distinct: std::collections::BTreeSet<_> = all.iter().collect();
    assert_eq!(distinct.len(), all.len(), "a document is in two sets");
    sets
}

// The waiting documents are shared by the free places, and a set that ends makes room for the
// next one while the others still run.
#[test]
fn sets_run_beside() {
    let jobs = (1..=5).map(|number| document_job(number, 1)).collect();
    let (mut batch, turn) = draining(2, jobs);
    assert_eq!(added(turn).len(), 3);
    let sizes = |batch: &MaterializationBatchOperation| -> Vec<usize> {
        open_documents(batch).iter().map(Vec::len).collect()
    };
    assert_eq!(sizes(&batch), [3, 2]);
    assert_eq!(batch.held.len(), 5);

    // The first set takes long. Others arrive, and every scan passes over its documents.
    added(batch.next(member(1, done_set())));
    batch.stamp(10_000);
    let pause = IoResult::Group(GroupEvent::Member {
        index: 2,
        result: GroupResult::Done(Box::new(Event::Delayed)),
    });
    let scans = added(batch.next(pause));
    assert_eq!(scans.len(), 1);
    assert_eq!(batch.members[3], Some(Member::Scan));
    let arrived: DueJobs = (vec![document_job(4, 2), document_job(9, 2)], false, None);
    added(batch.next(member(3, arrived)));
    assert_eq!(sizes(&batch), [3, 2]);

    // Without a slow set the run ends after a while, and says that more is due.
    batch.next(member(0, done_set())).unwrap();
    added(batch.next(member(4, done_set())));
    assert_eq!(sizes(&batch), [0; 0]);
    assert!(batch.is_ending() && batch.unread);
}

// The further jobs of a document take the next free place without waiting for a scan.
#[test]
fn rest_runs_next() {
    let further = |event| {
        let (_, job) = document_job(1, 1);
        let event_id = Ulid::from_parts(event, 1);
        let job = MetadataMaterializationRecord { event_id, ..job };
        (materialization_job_key(&job).to_vec(), job)
    };
    let (mut batch, _) = draining(1, vec![further(1), further(2), document_job(2, 1)]);
    let outcome = SetOutcome {
        rest: vec![vec![further(2)]],
        ..done_set()
    };
    added(batch.next(member(0, outcome)));
    assert_eq!(open_documents(&batch), [[Ulid::from_parts(1, 1)]]);
}

// A document no set could go on with is left alone until the next run.
#[test]
fn stuck_document_waits() {
    let (mut batch, _) = draining(1, vec![document_job(1, 1), document_job(2, 1)]);
    let outcome = SetOutcome {
        stuck: vec![Ulid::from_parts(1, 1)],
        ..done_set()
    };
    batch.next(member(0, outcome)).unwrap();
    assert_eq!(batch.scan().skipped, [Ulid::from_parts(1, 1)].into());
    batch.unread = false;
    let turn = batch.next(IoResult::Group(GroupEvent::Closed));
    let armed = armed(&mut batch, turn);
    let result = drain_result(batch.next(armed));
    assert!(result.has_more_due, "the document is still due");
}

fn scheduled(key: TaskKey) -> IoResult {
    let after = Duration::ZERO;
    IoResult::Event(Box::new(Event::Task(TaskEvent::TimerScheduled {
        key,
        after,
    })))
}

/// The link queue and Git capture drains are armed to run now, after the finished jobs queued
/// their changes and capture marks.
fn armed(
    batch: &mut MaterializationBatchOperation,
    turn: MaterializationTurn<MetadataDrainResult>,
) -> IoResult {
    let link_drain = IoCall::from(schedule_drain(Duration::ZERO));
    same_call(turn, Ok(Next::Call(link_drain)));
    let captures = batch.next(scheduled(TaskKey::DrainLinkQueue));
    let capture_drain = IoCall::from(schedule_capture_drain());
    same_call(captures, Ok(Next::Call(capture_drain)));
    scheduled(TaskKey::DrainCaptures)
}

#[test]
fn batch_arms_drains() {
    let mut batch = finishing();
    let turn = batch.next(IoResult::Group(GroupEvent::Closed));
    let armed = armed(&mut batch, turn);
    let result = drain_result(batch.next(armed));
    assert_eq!(result.processed, 1);
    assert_eq!(result.next_due_after, None);
}

// Sets that left nothing for the link drain do not wake it, only the one for the captures.
#[test]
fn unmarked_skips_links() {
    let (mut batch, _) = draining(2, vec![(job_key(), job(1))]);
    let outcome = SetOutcome {
        marked: false,
        ..done_set()
    };
    batch.next(member(0, outcome)).unwrap();
    let captures = batch.next(IoResult::Group(GroupEvent::Closed));
    let capture_drain = IoCall::from(schedule_capture_drain());
    same_call(captures, Ok(Next::Call(capture_drain)));
    let result = drain_result(batch.next(scheduled(TaskKey::DrainCaptures)));
    assert_eq!(result.processed, 1);
}

#[test]
fn batch_reports_failure() {
    let (mut batch, _) = draining(2, vec![(job_key(), job(1))]);
    let failure = || Error::Storage(StorageError::Timeout);
    let outcome = SetOutcome {
        error: Some(failure()),
        ..SetOutcome::default()
    };
    batch.next(member(0, outcome)).unwrap();
    let failed = batch.next(IoResult::Group(GroupEvent::Closed));
    assert_eq!(failed.map(|_| ()), Err(failure()));
}

/// A staged job of each document from 1 on.
fn staged_jobs(count: u64) -> Vec<StagedJob> {
    let staged = (1..=count).map(|number| {
        let (job_key, job) = document_job(number, 1);
        StagedJob {
            job_key,
            event: create_event(job.document_id, job.event_id, "staged"),
            job,
            raw: StagedRaw::Known {
                revision: None,
                state_write: materialized(None).raw_state_write,
            },
            first: true,
            row: None,
            opens: false,
            captures: false,
            create_ms: None,
        }
    });
    staged.collect()
}

/// A set whose documents are prepared, up to its first commit.
fn committing_set(jobs: Vec<StagedJob>) -> JobSetOperation {
    let documents = (jobs.iter()).map(|job| vec![(job.job_key.clone(), job.job.clone())]);
    let mode = JobMode {
        captures: false,
        stages: true,
    };
    let mut set = JobSetOperation::new(documents.collect(), GitNode::default(), (mode, 1));
    set.stamp(5);
    assert!(matches!(set.first(), Ok(Next::Call(IoCall::Group(_)))));
    let results = jobs.into_iter().map(|job| {
        let outcome = MaterializationGroupOutcome {
            staged: Some(job),
            processed: 1,
            ..MaterializationGroupOutcome::default()
        };
        GroupResult::Done(Box::new(Event::Child(ChildOutcome::new(Ok::<_, Error>(
            outcome,
        )))))
    });
    let results = results.collect();
    let prepared = IoResult::Group(GroupEvent::Finished { results });
    assert!(is_child(&set.next(prepared)));
    set
}

/// The numbers of the documents the running commit stages and of those it only finishes.
fn part_of(set: &JobSetOperation) -> (Vec<u64>, Vec<u64>) {
    let staged = (set.committing.staged.iter()).map(|job| job.job.document_id.timestamp_ms());
    let finished = (set.committing.finished.iter())
        .map(|finished| finished_document_id(finished).timestamp_ms());
    (staged.collect(), finished.collect())
}

fn failed_commit(error: Error) -> IoResult {
    child(Err::<CommitOutcome, _>(error))
}

// A failure that drops all graphs of a set is pinned on the document it names, or found by
// halving. Only that document fails, and the others are committed.
#[test]
fn refused_set_splits() {
    let jobs = staged_jobs(4);
    let refused = |graph_iri: Option<String>| Error::SetRefused {
        graph_iri,
        error: MetadataError::Backend("half a change".to_string()),
    };
    let blamed = jobs[2].event.record.graph_iri.clone();
    let mut set = committing_set(jobs);
    assert_eq!(part_of(&set), (vec![1, 2, 3, 4], vec![]));
    set.next(failed_commit(refused(Some(blamed.clone()))))
        .unwrap();
    assert_eq!(part_of(&set), (vec![1, 2, 4], vec![]));
    set.next(failed_commit(refused(None))).unwrap();
    assert_eq!(part_of(&set), (vec![1], vec![]));
    set.next(child(Ok::<_, Error>(CommitOutcome::default())))
        .unwrap();
    assert_eq!(part_of(&set), (vec![2, 4], vec![]));
    set.next(child(Ok::<_, Error>(CommitOutcome::default())))
        .unwrap();
    assert_eq!(part_of(&set), (vec![3], vec![]));
    set.next(failed_commit(refused(Some(blamed)))).unwrap();
    assert_eq!(part_of(&set), (vec![], vec![3]));
    assert!(matches!(
        set.committing.finished[..],
        [FinishedMaterializationJob::Rescheduled { .. }]
    ));
    let Ok(Next::Done(outcome)) = set.next(child(Ok::<_, Error>(CommitOutcome::default()))) else {
        panic!("the set ends");
    };
    assert_eq!((outcome.processed, outcome.error), (4, None));
}

// Each set tells the gate of the creates which of them it finished, once for each of them, also when
// its commit had to be split. A create that failed and one of another node do not count.
#[test]
fn set_tells_creates() {
    let mut jobs = staged_jobs(4);
    for (create_ms, job) in [2, 1, 3].into_iter().zip(&mut jobs) {
        job.create_ms = Some(create_ms);
    }
    let blamed = jobs[2].event.record.graph_iri.clone();
    let refused = |graph_iri| Error::SetRefused {
        graph_iri,
        error: MetadataError::InvalidInput("broken".to_string()),
    };
    let mut set = committing_set(jobs);
    let stored = || child(Ok::<_, Error>(CommitOutcome::default()));
    set.next(failed_commit(refused(None))).unwrap();
    assert_eq!(part_of(&set), (vec![1, 2], vec![]));
    set.stamp(7);
    set.next(stored()).unwrap();
    assert_eq!(part_of(&set), (vec![3, 4], vec![]));
    set.stamp(9);
    set.next(failed_commit(refused(Some(blamed.clone()))))
        .unwrap();
    set.next(stored()).unwrap();
    set.next(failed_commit(refused(Some(blamed)))).unwrap();
    let Ok(Next::Then { calls, .. }) = set.next(stored()) else {
        panic!("the set ends");
    };
    let built = MetadataEffect::CreatesBuilt {
        count: 2,
        lag_ms: 5,
    };
    assert_eq!(calls, [metadata_call(built)]);
}

// Without a graph store no document is to blame, so all of them wait and none is tried alone.
#[test]
fn missing_store_defers() {
    let mut set = committing_set(staged_jobs(3));
    let missing = Error::SetRefused {
        graph_iri: None,
        error: MetadataError::HandleMissing,
    };
    set.next(failed_commit(missing)).unwrap();
    assert_eq!(part_of(&set), (vec![], vec![1, 2, 3]));
    let deferred = |job: &FinishedMaterializationJob| matches!(job, FinishedMaterializationJob::Rescheduled { status, .. } if status.failures == 0);
    assert!(set.committing.finished.iter().all(deferred));
}

// A document that was deleted leaves the set, one that needs calls outside the commit changes its
// graph on its own, and a storage failure keeps every job of the part for a later run.
#[test]
fn set_leaves_documents() {
    let document = |number| Ulid::from_parts(number, 1);
    let mut set = committing_set(staged_jobs(4));
    let moved = Error::DocumentsMoved(vec![document(2)]);
    set.next(failed_commit(moved)).unwrap();
    assert_eq!(part_of(&set), (vec![1, 3, 4], vec![]));
    let alone = Error::DocumentsAlone(vec![document(4)]);
    set.next(failed_commit(alone)).unwrap();
    assert_eq!(part_of(&set), (vec![1, 3], vec![]));
    let alone = set.next(child(Ok::<_, Error>(CommitOutcome::default())));
    let Ok(Next::Call(IoCall::Group(alone))) = alone else {
        panic!("the document runs again alone, not {alone:?}");
    };
    assert_eq!(alone.members.len(), 1);
    assert!(!set.mode.stages);

    let mut set = committing_set(staged_jobs(2));
    let failure = || Error::Storage(StorageError::Timeout);
    let Ok(Next::Done(outcome)) = set.next(failed_commit(failure())) else {
        panic!("the set ends");
    };
    assert_eq!(outcome.stuck, [document(1), document(2)]);
    assert_eq!(outcome.error, Some(failure()));
    // Nobody knows whether that commit left changes, so the link drain looks.
    assert!(outcome.marked);
}

// The commit of a set starts with its graphs. A refused one fails with the rows of the others,
// and a graph that was deleted meanwhile must not come back.
#[test]
fn staged_commit_guards() {
    let staged = staged_jobs(2);
    let graph_iri = |job: &StagedJob| job.event.record.graph_iri.clone();
    let created = MetadataEvent::CreateCrateResult {
        graph_iri: graph_iri(&staged[0]),
        batch: MetadataBatch {
            graph_iri: graph_iri(&staged[0]),
            actor: [1; 32],
            counter: 1,
            base_clock: craqle::VectorClock::default(),
            ops: Vec::new(),
            timestamp_millis: 1,
        },
    };
    let references = MetadataEvent::IriReferences {
        references: vec![("s".to_string(), "p".to_string(), "o".to_string())],
    };
    let refused = || MetadataEvent::Error {
        graph_iri: Some(graph_iri(&staged[1])),
        error: MetadataError::InvalidInput("broken".to_string()),
    };
    let documents = [staged[0].job.document_id, staged[1].job.document_id];
    for deleted in [false, true] {
        let part = SetPart {
            finished: Vec::new(),
            staged: staged.clone(),
        };
        let mut commit = CommitFinishOperation::of_part(&part, GitNode::default());
        let Ok(Next::Call(IoCall::Effect(stage))) = commit.first() else {
            panic!("the graphs are staged first");
        };
        let Effect::Metadata(MetadataEffect::StageGraphs { changes, .. }) = *stage else {
            panic!("the graphs are staged first");
        };
        assert_eq!(changes.len(), 4);
        let answers = vec![created.clone(), references.clone(), refused(), refused()];
        let answers = MetadataEvent::GraphsStaged {
            txn_id: Ulid::from_parts(9, 9),
            answers,
        };
        let read = commit.next(IoResult::Event(Box::new(Event::Metadata(answers))));
        let reads = vec![
            lifecycle_read(documents[0]),
            status_read(documents[0]),
            status_read(documents[1]),
        ];
        assert_eq!(read, Ok(Next::Call(IoCall::Read(reads))));
        let record = &staged[0].event.record;
        let tombstone = GraphLifecycleRecord::deleted(
            record.graph_iri.clone(),
            record.realm_id,
            record.group_id,
            record.document_id,
            2,
        );
        let tombstone = graph_lifecycle_entry(&tombstone).unwrap().2;
        let turn = commit.next(IoResult::Values(vec![
            deleted.then_some(tombstone),
            None,
            None,
        ]));
        if deleted {
            assert_eq!(turn, Err(Error::DocumentsMoved(vec![documents[0]])));
            continue;
        }
        let turn = linked(&mut commit, turn, false);
        let Ok(Next::Call(IoCall::Write(writes))) = turn else {
            panic!("expected the finish writes, got {turn:?}");
        };
        let states: Vec<_> = (writes.iter())
            .filter(|(space, _, _)| *space == MATERIALIZATION_STATUS_KEYSPACE)
            .map(|(_, _, value)| postcard::from_bytes::<MaterializationStatusRecord>(value))
            .map(|status| status.unwrap().state)
            .collect();
        let failed = MaterializationState::Failed;
        assert_eq!(states, [failed, MaterializationState::Materialized]);
        let space = IRI_INDEX_KEYSPACE;
        assert_eq!(writes.iter().filter(|row| row.0 == space).count(), 1);
    }
}

// A merge brings the readers of its event, and the merged graph is its raw revision. A graph
// without a raw revision is exported only for a Git snapshot.
#[test]
fn staged_job_asks() {
    let mut job = staged_jobs(1).remove(0);
    let kinds = |job: &StagedJob| -> Vec<&'static str> {
        let changes = job.changes();
        assert_eq!(changes.len(), job.asked().0);
        changes.iter().map(MetadataEffect::kind).collect()
    };
    let (create, read) = ("create_crate", "iri_references");
    assert_eq!(kinds(&job), [create, read]);
    job.captures = true;
    assert_eq!(kinds(&job), [create, "export_rocrate", read]);
    job.captures = false;
    job.raw = StagedRaw::Merge(RawStateCache::default());
    job.event.payload = MetadataEventPayload::Checkpoint { snapshot: None };
    let merge = [
        "set_graph_policy",
        "install_snapshot",
        "export_rocrate",
        read,
    ];
    assert_eq!(kinds(&job), merge);
}

// A read may hold the graph as it is between the two calls of a merge that runs on its own. It must
// not find the old content under the further readers of the new one.
#[test]
fn readers_follow_content() {
    for public in [true, false] {
        let mut event = event();
        let jsonld = "{}".to_string();
        event.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate { jsonld });
        event.record.public = public;
        let graph_iri = event.record.graph_iri.clone();
        let mut run = job_run(None);
        let mut row = event.record.clone();
        row.public = !public;
        (run.row, run.event, run.waits) = (Some(row), Some(event.clone()), public);
        let answered = |event| IoResult::Event(Box::new(Event::Metadata(event)));
        let readers = (
            MetadataEffect::SetGraphPolicy {
                graph_iri: graph_iri.clone(),
                policy: event_policy(&event),
            },
            answered(MetadataEvent::GraphPolicySet {
                graph_iri: graph_iri.clone(),
            }),
        );
        let content = (
            graph_materialization_effect(&event),
            answered(MetadataEvent::BatchMerged {
                graph_iri: graph_iri.clone(),
                applied: true,
            }),
        );
        let changes = if public {
            [content, readers]
        } else {
            [readers, content]
        };
        let mut turn = run.apply();
        for (change, answer) in changes {
            same_call(turn, Ok(Next::Call(metadata_call(change))));
            turn = run.next(answer);
            // An opening looks for an earlier change that is set aside before it lets readers in.
            if matches!(turn, Ok(Next::Call(IoCall::Page { .. }))) {
                assert!(public, "only an opening waits");
                let (rows, next) = (Vec::new(), None);
                turn = run.next(IoResult::Page { rows, next });
            }
        }
        let export = MetadataEffect::ExportRoCrate { graph_iri };
        // The job reads the graph for its own rows, also while no reader may see it.
        let export = IoCall::from(Effect::Metadata(export));
        same_call(turn, Ok(Next::Call(export)));
    }
}

// A merge whose readers were refused must not leave its quads in the commit that fails the job.
#[test]
fn half_refused_alone() {
    let mut job = staged_jobs(1).remove(0);
    let document_id = job.job.document_id;
    job.raw = StagedRaw::Merge(RawStateCache::of(None));
    let graph_iri = job.event.record.graph_iri.clone();
    let export = MetadataEvent::RoCrateExportResult {
        graph_iri: graph_iri.clone(),
        jsonld: "{\"@context\": \"https://w3id.org/ro/crate/1.2/context\", \"@graph\": []}".into(),
    };
    let references = Vec::new();
    let read = MetadataEvent::IriReferences { references };
    let answered = |policy: &MetadataEvent, merge: &MetadataEvent| {
        let answers = [policy, merge, &export, &read].map(MetadataEvent::clone);
        job.clone()
            .answered(answers.into(), (&GitNode::default(), 1))
    };
    let refused = MetadataEvent::Error {
        graph_iri: Some(graph_iri.clone()),
        error: MetadataError::InvalidInput("refused".into()),
    };
    let merged = MetadataEvent::BatchMerged {
        graph_iri: graph_iri.clone(),
        applied: true,
    };
    let policy = MetadataEvent::GraphPolicySet {
        graph_iri: graph_iri.clone(),
    };
    let alone = StagedAnswer::Alone(document_id);
    assert_eq!(answered(&refused, &merged), alone);
    assert_eq!(answered(&policy, &refused), alone);
    let failed = answered(&refused, &refused);
    assert!(matches!(failed, StagedAnswer::Refused(_)), "{failed:?}");
    let stored = answered(&policy, &merged);
    assert!(matches!(stored, StagedAnswer::Graph(_)), "{stored:?}");
}

fn dead_letter(requeue_at_ms: u64) -> DeadLetterRecord {
    DeadLetterRecord {
        job: job(1),
        last_error: "boom".to_string(),
        parked_at_ms: 1,
        parks: 1,
        requeue_at_ms,
    }
}

fn swept(requeue_at_ms: u64) -> (RequeueParkedOperation, MaterializationTurn<usize>) {
    let mut sweep = RequeueParkedOperation::new();
    sweep.stamp(10);
    same_call(sweep.first(), page(DEAD_LETTER_KEYSPACE, REQUEUE_PAGE_SIZE));
    let (_, key, value) = dead_letter_entry(&dead_letter(requeue_at_ms)).unwrap();
    let turn = sweep.next(IoResult::Page {
        rows: vec![(key, value)],
        next: None,
    });
    (sweep, turn)
}

#[test]
fn sweep_requeues_due() {
    let (mut sweep, requeue) = swept(1);
    assert!(is_child(&requeue));
    let done = sweep.next(child(Ok::<bool, Error>(true)));
    assert_eq!(done, Ok(Next::Done(1)));
}

#[test]
fn sweep_skips_contended() {
    let (mut sweep, _) = swept(1);
    let conflict = Error::Storage(StorageError::TransactionConflict);
    let done = sweep.next(child(Err::<bool, _>(conflict)));
    assert_eq!(done, Ok(Next::Done(0)));
}

#[test]
fn sweep_waits_future() {
    let (_, done) = swept(50);
    assert_eq!(done, Ok(Next::Done(0)));
}

#[test]
fn sweep_drops_malformed() {
    let mut sweep = RequeueParkedOperation::new();
    sweep.first().unwrap();
    let key = Key::from(vec![7]);
    let rows = vec![(key.clone(), Value::from(vec![1, 2, 3]))];
    let deleted = sweep.next(IoResult::Page { rows, next: None });
    let delete = SettleRowsOperation::delete(DEAD_LETTER_KEYSPACE, key, vec![1, 2, 3]);
    assert_eq!(deleted, Ok(Next::Call(delete.into_call())));
    assert_eq!(sweep.next(child(Ok::<_, IoError>(()))), Ok(Next::Done(0)));
}

#[test]
fn requeue_drops_orphan() {
    let (document_id, event_id) = ids();
    let mut requeue = RequeueJobOperation::new(dead_letter(1));
    requeue.first().unwrap();
    let dropped = requeue.next(IoResult::Values(vec![None, None, None]));
    let delete = vec![(DEAD_LETTER_KEYSPACE, dead_letter_key(document_id, event_id))];
    assert_eq!(dropped, Ok(Next::Call(IoCall::Delete(delete))));
    assert_eq!(requeue.next(IoResult::Done), Ok(Next::Done(false)));
}

// A later change does not hold what an earlier merge adds, so the merge is tried on beside it. Only
// a public save of the whole document is given up, after about a day and once a later one is built.
#[test]
fn passed_merge_kept() {
    let batch = |authored: MetadataBatchSource| {
        let mut merge = event();
        let batch = MetadataBatch {
            graph_iri: merge.record.graph_iri.clone(),
            actor: [7; 32],
            counter: 1,
            base_clock: craqle::VectorClock::default(),
            ops: Vec::new(),
            timestamp_millis: 1,
        };
        merge.payload = MetadataEventPayload::ApplyBatch { batch, authored };
        merge
    };
    let jsonld = || "{}".to_string();
    let merge = batch(MetadataBatchSource::UpsertDataEntity { jsonld: jsonld() });
    let whole = batch(MetadataBatchSource::ReplaceRoCrate { jsonld: jsonld() });
    let later = |state| {
        let later = MaterializationStatusRecord {
            event_id: Ulid::from_parts(32, 1),
            state,
            ..MaterializationStatusRecord::pending(&event(), 1)
        };
        Some(materialization_status_entry(&later).unwrap().2)
    };
    let (built, failed) = (
        MaterializationState::Materialized,
        MaterializationState::Failed,
    );
    for (event, parks, state, kept) in [
        (&merge, u32::MAX, built, true),
        (&whole, PASSED_PARKS - 1, built, true),
        (&whole, PASSED_PARKS, built, false),
        (&whole, PASSED_PARKS, failed, true),
        (&event(), 1, built, false),
    ] {
        let mut letter = dead_letter(1);
        letter.parks = parks;
        let mut requeue = RequeueJobOperation::new(letter);
        requeue.first().unwrap();
        let row = create_event_entry(event).unwrap().2;
        let read = match event.is_create() {
            true => vec![later(state), None, Some(row)],
            false => vec![later(state), Some(row), None],
        };
        let spaces = match requeue.next(IoResult::Values(read)) {
            Ok(Next::Call(IoCall::Write(rows))) => rows.iter().map(|(space, ..)| *space).collect(),
            Ok(Next::Call(IoCall::Delete(_))) => Vec::new(),
            other => panic!("expected a new try or a removal, got {other:?}"),
        };
        let tried = [MATERIALIZATION_JOB_KEYSPACE, DOCUMENT_JOB_KEYSPACE];
        assert_eq!(spaces, if kept { &tried[..] } else { &[] }, "{parks}");
    }

    let status = materialization_failure_status(&job(1), &merge, ("boom".into(), 10), true, 5);
    for merge in [true, false] {
        let mut commit = CommitFinishOperation::new(vec![FinishedMaterializationJob::Parked {
            job_key: job_key(),
            job: job(1),
            status: status.clone(),
            merge,
        }]);
        commit.first().unwrap();
        let spaces: Vec<_> = match commit.next(IoResult::Values(vec![later(built), None])) {
            Ok(Next::Call(IoCall::Write(rows))) => rows.iter().map(|(space, ..)| *space).collect(),
            Ok(Next::Call(IoCall::Delete(_))) => Vec::new(),
            other => panic!("expected the finish, got {other:?}"),
        };
        let kept = [DEAD_LETTER_KEYSPACE];
        assert_eq!(spaces, if merge { &kept[..] } else { &[] });
    }
}

#[test]
fn exists_finds_live() {
    let (document_id, event_id) = ids();
    let mut probe = JobsExistOperation::new();
    same_call(probe.first(), page(MATERIALIZATION_JOB_KEYSPACE, 1));
    let rows = vec![(Key::from(job_key()), Value::from(Vec::new()))];
    let sidecar = probe.next(IoResult::Page { rows, next: None });
    let read = vec![sidecar_read(document_id, event_id)];
    assert_eq!(sidecar, Ok(Next::Call(IoCall::Read(read))));
    let live = probe.next(IoResult::Values(vec![Some(sidecar_row(&job(1)))]));
    let reads = with_status(logged_event_reads(document_id, event_id));
    assert_eq!(live, Ok(Next::Call(IoCall::Read(reads))));
    let found = probe.next(IoResult::Values(vec![None, None, Some(event_row())]));
    assert_eq!(found, Ok(Next::Done(true)));
}

#[test]
fn exists_drops_malformed() {
    let mut probe = JobsExistOperation::new();
    probe.first().unwrap();
    let rows = vec![(Key::from(vec![0]), Value::from(Vec::new()))];
    let removed = probe.next(IoResult::Page { rows, next: None });
    let change = HeldChange {
        deletes: vec![global_row(vec![0])],
        ..HeldChange::default()
    };
    assert_eq!(removed, Ok(Next::Call(change.into_call())));
    let done = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true)));
    assert_eq!(probe.next(done), Ok(Next::Done(false)));
}
