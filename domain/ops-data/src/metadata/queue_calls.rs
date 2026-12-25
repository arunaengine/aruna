//! Drives the materialization queue operations through their calls and answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::raw_events::RawReadError;
use super::super::raw_revision::{PrepareRawOperation, RawEventPlan, RawStateCache};
use super::due_scan::{
    DueJobs, DueJobsOperation, JobsExistOperation, PruneJobsOperation, StaleJob, global_row,
};
use super::job_apply::{
    JobStage, MaterializationJobOperation, MaterializedCreateEvent, OlderJobOperation,
    graph_materialization_effect, materialization_failure_status, materialization_success_status,
};
use super::parked_requeue::{RequeueJobOperation, RequeueParkedOperation};
use super::tests::{create_event, save};
use super::{
    CommitFinishOperation, CompletedMaterializationJob, FinishedMaterializationJob, GroupJobs,
    GroupJobsOperation, JobGroupOperation, MATERIALIZATION_FINISH_CHUNK, MATERIALIZATION_PAGE_SIZE,
    MaterializationBatchOperation, MaterializationGroupOutcome, MaterializationTurn,
    MetadataDrainResult, MetadataMaterializationError, NextTimerOperation, OPENING_PAGE_SIZE,
    PASSED_PARKS, ProcessedMaterializationJob, REQUEUE_PAGE_SIZE, event_read, graph_call,
    sidecar_read, status_read,
};
use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::graph_deleted::GraphDeletedError;
use crate::metadata::raw_events::RawRevisionState;
use crate::metadata::repository::schedule_projection;
use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, GroupEvent, GroupResult};
use aruna_core::git::{CaptureMark, GitNode, schedule_capture_drain};
use aruna_core::keyspaces::{
    CAPTURE_SEQUENCE_KEYSPACE, DEAD_LETTER_KEYSPACE, DOCUMENT_INDEX_KEYSPACE,
    DOCUMENT_JOB_KEYSPACE, EVENT_LOG_KEYSPACE, MATERIALIZATION_CAPTURE_KEYSPACE,
    MATERIALIZATION_JOB_KEYSPACE, PENDING_PROJECTION_KEYSPACE, RAW_REVISION_KEYSPACE,
};
use aruna_core::metadata::{
    DeadLetterRecord, MaterializationState, MaterializationStatusRecord, MetadataBatch,
    MetadataBatchSource, MetadataEffect, MetadataError, MetadataEvent, MetadataEventPayload,
    MetadataEventRecord, MetadataMaterializationRecord, MetadataQuadOp, MetadataRawRevision,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::repository::link::schedule_drain;
use aruna_core::storage_entries::{
    capture_key, create_event_entry, dead_letter_entry, dead_letter_key, document_job_entry,
    document_job_key, document_job_prefix, event_log_prefix, materialization_job_key,
    materialization_status_entry, pending_projection_key, registry_write_entries,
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
    let reads = vec![status_read(document_id), event_read(document_id, event_id)];
    same_call(live, Ok(Next::Call(IoCall::Read(reads))));
    let done = scan.next(IoResult::Values(vec![None, Some(event_row())]));
    assert_eq!(
        done,
        Ok(Next::Done((vec![(job_key(), job(1))], false, None)))
    );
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
    let delete = vec![(DOCUMENT_JOB_KEYSPACE, key)];
    assert_eq!(deleted, Ok(Next::Call(IoCall::Delete(delete))));
    assert_eq!(
        load.next(IoResult::Done),
        Ok(Next::Done(GroupJobs::default()))
    );
}

#[test]
fn older_event_blocks() {
    let (document_id, event_id) = ids();
    let mut older = OlderJobOperation::new(vec![job(1)]);
    let read = vec![event_read(document_id, event_id)];
    assert_eq!(older.first(), Ok(Next::Call(IoCall::Read(read))));
    let blocked = older.next(IoResult::Values(vec![Some(event_row())]));
    assert_eq!(blocked, Ok(Next::Done(true)));
}

#[test]
fn older_orphan_pruned() {
    let mut older = OlderJobOperation::new(vec![job(1)]);
    older.first().unwrap();
    assert!(is_child(&older.next(IoResult::Values(vec![None]))));
    let done = older.next(child(Ok::<(), Error>(())));
    assert_eq!(done, Ok(Next::Done(false)));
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
    let read = vec![event_read(document_id, event_id)];
    assert_eq!(run.first(), Ok(Next::Call(IoCall::Read(read))));
    let processed = processed(run.next(IoResult::Values(vec![None])));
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
    assert!(is_child(
        &run.next(IoResult::Values(vec![Some(event_row())]))
    ));
    let processed = processed(run.next(child(Ok::<bool, GraphDeletedError>(true))));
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
    run.next(IoResult::Values(vec![Some(event_row())])).unwrap();
    let prepare = run.next(child(Ok::<bool, GraphDeletedError>(false)));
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
    let removed = run.next(IoResult::Values(vec![Some(event_row())]));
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
    assert_eq!(commit.next(IoResult::Done), Ok(Next::Done(())));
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
        raw_state_write: state_write,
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
    let create = graph_materialization_effect(&event(), None, false);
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
        operation.event = Some(event.clone());
        operation.stage = JobStage::Held;
        let row = postcard::to_allocvec(&row).unwrap().into();
        operation.next(IoResult::Values(vec![Some(row)])).unwrap();
        assert_eq!(operation.opening, opening);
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
        let raw = materialized(None).raw_state_write;
        let mut stored = CompletedMaterializationJob::without_rows(job_key(), sidecar_key(), None);
        stored.status = Some(status);
        stored.raw_state_write = Some(raw.clone());
        stored.public = true;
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
        let written = commit.next(log_page(&[&closings[1]], None));
        let Ok(Next::Call(IoCall::Write(writes))) = written else {
            panic!("expected the finish writes, got {written:?}");
        };
        assert!(writes.contains(&raw));
        // Other nodes may list the document by the newest change, so its projection runs again.
        let marker = pending_projection_key(ids().0, ids().1);
        let marker = (PENDING_PROJECTION_KEYSPACE, marker, Value::from(Vec::new()));
        assert_eq!(writes.contains(&marker), newest, "{known:?}");
        row.public = true;
        for entry in registry_write_entries(&row).unwrap() {
            assert_eq!(writes.contains(&entry), opens, "{known:?}, {}", entry.0);
        }
        commit.next(IoResult::Done).unwrap();
        let cache = MetadataEffect::CacheRecords {
            records: vec![row],
            generation: None,
        };
        let project = IoCall::Effect(Box::new(schedule_projection(Duration::ZERO)));
        let done = match (opens, newest) {
            (true, _) => Next::Then {
                output: (),
                calls: vec![metadata_call(cache)],
            },
            (_, true) => Next::Then {
                output: (),
                calls: vec![project],
            },
            _ => Next::Done(()),
        };
        assert_eq!(commit.next(IoResult::Done), Ok(done));
    }
}

// One finish of an older public change and the newest private one keeps the document closed.
#[test]
fn close_wins_batch() {
    let mut first = captured(ids().1, "open", true);
    let FinishedMaterializationJob::Completed(job) = &mut first else {
        panic!("a completed job");
    };
    job.public = true;
    let id = ids().1.increment().unwrap();
    let last = save((ids().0, id), (2, false), &[]);
    let pending = MaterializationStatusRecord::pending(&last, 45);
    let row = postcard::to_allocvec(&last.record).unwrap().into();
    let status = materialization_status_entry(&pending).unwrap().2;

    let mut finish = CommitFinishOperation::new(vec![first, captured(id, "closed", true)]);
    finish.first().unwrap();
    let read = finish.next(IoResult::Values(vec![Some(status), Some(row), None]));
    assert!(matches!(read, Ok(Next::Call(IoCall::Page { .. }))));
    let written = finish.next(log_page(&[&save(ids(), (1, true), &[]), &last], None));
    let Ok(Next::Call(IoCall::Write(writes))) = written else {
        panic!("expected the finish writes, got {written:?}");
    };
    assert!((writes.iter()).all(|(space, _, _)| *space != DOCUMENT_INDEX_KEYSPACE));
}

// The finish that stores a job's graph queues its capture mark under the document's next
// capture sequence and drops the hold; a job that stored none only drops its hold.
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
    let written = commit.next(IoResult::Values(vec![None, None]));
    let Ok(Next::Call(IoCall::Write(writes))) = written else {
        panic!("expected the finish writes, got {written:?}");
    };
    assert!(writes.contains(&queued(0, &capture)));
    assert!(writes.contains(&counter(1)));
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
    assert_eq!(writes, vec![queued(0, &capture), counter(1)]);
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
    let written = commit.next(IoResult::Values(vec![None, Some(counted)]));
    let Ok(Next::Call(IoCall::Write(writes))) = written else {
        panic!("expected the finish writes, got {written:?}");
    };
    assert!(writes.contains(&queued(5, &capture_mark(ids().1, "newer"))));
    assert!(writes.contains(&queued(6, &capture_mark(ids().1, "late"))));
    assert!(writes.contains(&counter(7)));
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

fn group_answer(outcome: MaterializationGroupOutcome) -> IoResult {
    let outcome = Event::Child(ChildOutcome::new(Ok::<_, Error>(outcome)));
    IoResult::Group(GroupEvent::Finished {
        results: vec![GroupResult::Done(Box::new(outcome))],
    })
}

// Walks a drain of one completed job to its finish commit.
fn finishing() -> MaterializationBatchOperation {
    let mut batch = MaterializationBatchOperation::new(GitNode::default(), 2, true);
    batch.stamp(100);
    batch.first().unwrap();
    let scanned: DueJobs = (vec![(job_key(), job(1))], false, None);
    let groups = batch.next(child(Ok::<_, Error>(scanned)));
    let Ok(Next::Call(IoCall::Group(group))) = groups else {
        panic!("expected the job groups, got {groups:?}");
    };
    assert_eq!((group.members.len(), group.limit), (1, 2));
    let completed = CompletedMaterializationJob::without_rows(job_key(), sidecar_key(), None);
    let outcome = MaterializationGroupOutcome {
        finished: vec![FinishedMaterializationJob::Completed(completed)],
        processed: 1,
        ..MaterializationGroupOutcome::default()
    };
    assert!(is_child(&batch.next(group_answer(outcome))));
    batch
}

// Every finish takes whole documents, also when one of them has more jobs than a finish has room.
#[test]
fn finish_keeps_documents() {
    let mut batch = MaterializationBatchOperation::new(GitNode::default(), 2, true);
    batch.first().unwrap();
    let scanned: DueJobs = (vec![(job_key(), job(1))], false, None);
    batch.next(child(Ok::<_, Error>(scanned))).unwrap();
    let finished = |document: u128, count: usize| {
        let document_id = Ulid::from_parts(31, document);
        let jobs = (0..count).map(move |event| {
            let event_id = Ulid::from_parts(32, event as u128);
            let job = MetadataMaterializationRecord {
                document_id,
                event_id,
                ..job(1)
            };
            let key = materialization_job_key(&job).to_vec();
            CompletedMaterializationJob::without_rows(key, sidecar_key(), None)
        });
        jobs.map(FinishedMaterializationJob::Completed)
    };
    let outcome = MaterializationGroupOutcome {
        finished: finished(1, 2)
            .chain(finished(2, MATERIALIZATION_FINISH_CHUNK + 1))
            .chain(finished(3, 1))
            .collect(),
        ..MaterializationGroupOutcome::default()
    };
    assert!(is_child(&batch.next(group_answer(outcome))));
    let left: Vec<_> = batch.chunks.iter().map(Vec::len).collect();
    assert_eq!(left, [1], "the first finish took both other documents");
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
    let turn = batch.next(child(Ok::<(), Error>(())));
    let armed = armed(&mut batch, turn);
    let result = drain_result(batch.next(armed));
    assert_eq!(result.processed, 1);
    assert_eq!(result.next_due_after, None);
}

#[test]
fn batch_reports_failure() {
    let mut batch = MaterializationBatchOperation::new(GitNode::default(), 2, true);
    batch.first().unwrap();
    let scanned: DueJobs = (vec![(job_key(), job(1))], false, None);
    batch.next(child(Ok::<_, Error>(scanned))).unwrap();
    let failure = || Error::Storage(StorageError::Timeout);
    let outcome = MaterializationGroupOutcome {
        error: Some(failure()),
        ..MaterializationGroupOutcome::default()
    };
    let failed = batch.next(group_answer(outcome));
    assert_eq!(failed.map(|_| ()), Err(failure()));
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
    let delete = vec![(DEAD_LETTER_KEYSPACE, key)];
    assert_eq!(deleted, Ok(Next::Call(IoCall::Delete(delete))));
    assert_eq!(sweep.next(IoResult::Done), Ok(Next::Done(0)));
}

#[test]
fn requeue_drops_orphan() {
    let (document_id, event_id) = ids();
    let mut requeue = RequeueJobOperation::new(dead_letter(1));
    requeue.first().unwrap();
    let dropped = requeue.next(IoResult::Values(vec![None, None]));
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
        let spaces = match requeue.next(IoResult::Values(vec![Some(row), later(state)])) {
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
    let reads = vec![event_read(document_id, event_id), status_read(document_id)];
    assert_eq!(live, Ok(Next::Call(IoCall::Read(reads))));
    let found = probe.next(IoResult::Values(vec![Some(event_row()), None]));
    assert_eq!(found, Ok(Next::Done(true)));
}

#[test]
fn exists_drops_malformed() {
    let mut probe = JobsExistOperation::new();
    probe.first().unwrap();
    let rows = vec![(Key::from(vec![0]), Value::from(Vec::new()))];
    let removed = probe.next(IoResult::Page { rows, next: None });
    let delete = vec![global_row(vec![0])];
    assert_eq!(removed, Ok(Next::Call(IoCall::Delete(delete))));
    assert_eq!(probe.next(IoResult::Done), Ok(Next::Done(false)));
}
