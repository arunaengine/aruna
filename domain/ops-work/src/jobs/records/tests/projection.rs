//! Tests family projection truncation, bridging, cache reuse, and corrupt or outdated cache rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::events::StorageEvent;
use aruna_core::keyspaces::{FAMILY_PROJECTION_KEYSPACE, JOB_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::{
    JobFamilyRecord, JobRecordBody, JobRecordEnvelope, LogicalJobState, PhysicalExecutionResult,
    PhysicalExecutionState,
};
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{AttemptIntent, JobRecord, owner_index_key};
use aruna_core::types::{Key, Value};

use crate::jobs::records::project::{
    FamilyRef, ProjectFamilyConfig, ProjectFamilyOperation, ProjectedFamily,
};
use crate::jobs::records::reduce::reduce_family;
use crate::jobs::records::{MAX_PROJECTION_RECORDS, RecordStoreError};
use crate::jobs::store::list_jobs::ListJobsOperation;
use crate::tests::records::{Family, payload, user};
use aruna_core::structs::execution::job::record_keys::record_key;
use aruna_core::structs::execution::job::record_rows::{
    PROJECTION_CACHE_VERSION, ProjectionCache, to_bytes,
};
use aruna_core::structs::execution::job::rows::JobWrites;

/// What one sans-I/O run of the projection did, with no storage behind it.
struct Run {
    outcome: Result<ProjectedFamily, RecordStoreError>,
    writes: JobWrites,
    /// True when the run read local job rows to bridge the projection into.
    bridged: bool,
}

impl Run {
    fn projected(&self) -> &ProjectedFamily {
        self.outcome.as_ref().expect("projection completes")
    }

    fn cache_row(&self) -> Option<ProjectionCache> {
        self.writes
            .iter()
            .find(|(key_space, _, _)| *key_space == FAMILY_PROJECTION_KEYSPACE)
            .and_then(|(_, _, value)| ProjectionCache::decode(value))
    }

    fn job_value(&self) -> Option<&Value> {
        self.writes
            .iter()
            .find(|(key_space, _, _)| *key_space == JOB_KEYSPACE)
            .map(|(_, _, value)| value)
    }

    fn written_job(&self) -> Option<JobRecord> {
        (self.job_value()).map(|value| JobRecord::from_bytes(value).expect("job row decodes"))
    }

    fn job_rows(&self) -> usize {
        self.writes
            .iter()
            .filter(|(key_space, _, _)| *key_space == JOB_KEYSPACE)
            .count()
    }
}

/// Answers one projection's calls: `rows` are the stored family records, `cache` the stored
/// cache row, and `local` the job row every alias read answers with.
fn run(family: &Family, rows: &[(Key, Value)], cache: Option<Value>, local: Option<Value>) -> Run {
    run_fenced(family, rows, [cache.clone(), cache], local)
}

/// As `run`, with the cache row the read outside and the read inside the transaction find.
fn run_fenced(
    family: &Family,
    rows: &[(Key, Value)],
    [cache, inside]: [Option<Value>; 2],
    local: Option<Value>,
) -> Run {
    let mut operation = ProjectFamilyOperation::new(ProjectFamilyConfig {
        family: FamilyRef::Family(family.family()),
        now_ms: 3_100,
        rebuild: false,
    });
    let mut writes: JobWrites = Vec::new();
    let mut bridged = false;
    let mut offset = 0usize;
    let mut turn = operation.first();
    let outcome = loop {
        let call = match turn {
            Ok(Next::Call(call)) => call,
            Ok(Next::Done(projected)) => break Ok(projected),
            Ok(Next::Wait) => panic!("the projection never waits"),
            Ok(Next::Then { .. }) => panic!("the projection has no calls after its commit"),
            Err(error) => break Err(error),
        };
        let result = match call {
            // The cache is read by a child outside the transaction.
            IoCall::Child(_) => {
                let read = StorageEvent::ReadResult {
                    key: Key::from(Vec::new()),
                    value: cache.clone(),
                };
                let outcome = Ok::<_, aruna_core::calls::IoError>(read);
                IoResult::Child(aruna_core::calls::ChildOutcome::new(outcome))
            }
            IoCall::Page { limit, .. } => {
                let page: Vec<(Key, Value)> =
                    rows.iter().skip(offset).take(limit).cloned().collect();
                offset += page.len();
                IoResult::Page {
                    rows: page,
                    next: None,
                }
            }
            // The rebuild reads the cache again in its transaction.
            IoCall::Read(reads)
                if reads
                    .first()
                    .is_some_and(|(space, _)| *space == FAMILY_PROJECTION_KEYSPACE) =>
            {
                IoResult::Values(vec![inside.clone()])
            }
            IoCall::Read(reads) => {
                bridged = true;
                IoResult::Values(reads.iter().map(|_| local.clone()).collect())
            }
            IoCall::Write(batch) => {
                writes.extend(batch);
                IoResult::Done
            }
            other => panic!("unexpected call: {other:?}"),
        };
        turn = operation.next(result);
    };
    Run {
        outcome,
        writes,
        bridged,
    }
}

/// `count` stored rows, cycling `records` and keying each one by its position.
fn rows(records: &[JobRecordEnvelope], count: usize) -> Vec<(Key, Value)> {
    (0..count)
        .map(|index| {
            let envelope = &records[index % records.len()];
            let mut key = envelope.key();
            key.sequence = index as u64;
            let value = to_bytes(envelope).expect("record encodes");
            (record_key(&key), Value::from(value.as_slice()))
        })
        .collect()
}

fn job_row(family: &Family, state: JobState) -> Value {
    let mut record = JobRecord::new(
        family.job_id,
        JobPayload::Execution(payload()),
        user(),
        family.holder.public(),
        1_000,
        1_000,
        None,
    );
    record.state = state;
    Value::from(record.to_bytes().expect("job row encodes").as_slice())
}

fn encoded(cache: &ProjectionCache) -> Value {
    Value::from(to_bytes(cache).expect("cache row encodes").as_slice())
}

/// Lists the stored job `row` through the native listing, behind the empty owner index row
/// admission writes, keeping only jobs in `state` when one is given.
fn listed(row: &Value, state: Option<JobState>) -> Vec<JobRecord> {
    let stored = JobRecord::from_bytes(row).expect("job row decodes");
    let owner = stored.created_by;
    let mut listing = ListJobsOperation::new(owner, None, 8, move |record: &JobRecord| {
        state.is_none_or(|state| record.state == state)
    });
    assert!(matches!(
        listing.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let index = owner_index_key(owner, stored.created_at_ms, stored.job_id);
    let page = IoResult::Page {
        rows: vec![(index, Value::from(Vec::<u8>::new().as_slice()))],
        next: None,
    };
    assert!(matches!(
        listing.next(page),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    let Ok(Next::Done((records, _))) = listing.next(IoResult::Values(vec![Some(row.clone())]))
    else {
        panic!("one index row ends the listing");
    };
    records
}

#[test]
fn truncation_survives_cache() {
    // A family too large to reduce at once is never cached, so every later read
    // rebuilds it and reports the same truncation instead of a complete view.
    let family = Family::new([1u8; 32]);
    let records = family.run(1, 0, PhysicalExecutionState::Succeeded);
    let stored = rows(&records, MAX_PROJECTION_RECORDS);
    let stale = encoded(&ProjectionCache::invalidated(None));

    for _ in 0..2 {
        let run = run(&family, &stored, Some(stale.clone()), None);
        assert!(run.projected().truncated);
        assert!(!run.projected().cached);
        assert!(run.cache_row().is_none());
    }
}

#[test]
fn truncated_skips_bridge() {
    // A partial projection may be inspected but must never settle a mutable
    // local job row, so it neither reads nor writes one.
    let family = Family::new([2u8; 32]);
    let records = family.run(1, 0, PhysicalExecutionState::Succeeded);
    let stored = rows(&records, MAX_PROJECTION_RECORDS);
    let run = run(
        &family,
        &stored,
        None,
        Some(job_row(&family, JobState::Queued)),
    );

    assert!(run.projected().truncated);
    assert!(!run.bridged);
    assert!(run.writes.is_empty());
}

#[test]
fn full_projection_bridges() {
    // A complete projection still settles its local rows and caches itself.
    let family = Family::new([3u8; 32]);
    let records = family.run(1, 0, PhysicalExecutionState::Succeeded);
    let stored = rows(&records, records.len());
    let run = run(
        &family,
        &stored,
        None,
        Some(job_row(&family, JobState::Queued)),
    );

    assert!(!run.projected().truncated);
    assert_eq!(
        run.projected()
            .projection
            .as_ref()
            .expect("family projects")
            .state,
        LogicalJobState::Succeeded
    );
    assert!(run.bridged);
    assert_eq!(run.job_rows(), 1);
    let cached = run.cache_row().expect("cache row written");
    assert!(!cached.stale);
    assert!(cached.projection.is_some());
}

#[test]
fn late_success_corrects() {
    // A holder bridges a cancel before the success record arrives. The next complete
    // projection moves the same row to success, so list, state filter and detail agree.
    let family = Family::new([8u8; 32]);
    let spec = family.spec();
    let claim = family.claim(&spec);
    let cancel = family.cancel(&spec);
    let records = vec![
        family.sign(&family.holder, JobFamilyRecord::Spec(Box::new(spec))),
        family.sign(&family.holder, JobFamilyRecord::Claim(claim)),
        family.sign(&family.holder, JobFamilyRecord::Cancel(cancel)),
    ];
    let first = run(
        &family,
        &rows(&records, records.len()),
        None,
        Some(job_row(&family, JobState::Queued)),
    );
    let cancelled = first.written_job().expect("cancel bridged");
    assert_eq!(cancelled.state, JobState::Cancelled);

    let mut late = records.clone();
    late.extend(family.run(1, 0, PhysicalExecutionState::Succeeded));
    let local = Value::from(cancelled.to_bytes().expect("job row encodes").as_slice());
    let stale = encoded(&ProjectionCache::invalidated(None));
    let second = run(
        &family,
        &rows(&late, late.len()),
        Some(stale),
        Some(local.clone()),
    );
    let detail = second
        .projected()
        .projection
        .as_ref()
        .expect("family projects");
    assert_eq!(detail.state, LogicalJobState::Succeeded);
    let row = second.job_value().expect("success bridged");
    let all = listed(row, None);
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].state, JobState::Succeeded);
    assert!(all[0].cancel_requested);
    assert_eq!(listed(row, Some(JobState::Succeeded)), all);
    assert!(listed(row, Some(JobState::Cancelled)).is_empty());

    // A truncated projection is partial and leaves the cancelled row as it is.
    let stored = rows(&late, MAX_PROJECTION_RECORDS);
    let partial = run(&family, &stored, None, Some(local));
    assert!(partial.projected().truncated);
    assert!(partial.writes.is_empty());
}

#[test]
fn late_result_corrects() {
    // The list row follows the reducer's order when a result arrives late: a failure replaces a
    // cancel, a success replaces a failure, and nothing replaces a success.
    let family = Family::new([10u8; 32]);
    let failed = family.run(1, 0, PhysicalExecutionState::Failed);
    let mut succeeded = failed.clone();
    succeeded.extend(family.run(2, 1, PhysicalExecutionState::Succeeded));
    let cases = [
        (&failed, JobState::Cancelled, Some(JobState::Failed)),
        (&succeeded, JobState::Failed, Some(JobState::Succeeded)),
        (&failed, JobState::Succeeded, None),
    ];
    for (records, before, after) in cases {
        let local = job_row(&family, before);
        let run = run(&family, &rows(records, records.len()), None, Some(local));
        let written = run.written_job().map(|record| record.state);
        assert_eq!(written, after, "over {before:?}");
    }
}

#[test]
fn failure_names_outputs() {
    // A failed run supplies the outputs its signed result names, and no others.
    let family = Family::new([11u8; 32]);
    let mut records = family.run(1, 0, PhysicalExecutionState::Failed);
    let outputs = |records: &[JobRecordEnvelope]| {
        let projection = reduce_family(family.family(), records).expect("records reduce");
        projection.expect("a claimed family").outputs.into_inner()
    };
    assert!(outputs(&records).is_empty());
    let (JobFamilyRecord::Output(kept), JobFamilyRecord::Update(closing)) =
        (records[5].record.clone(), records[7].record.clone())
    else {
        panic!("the run fixture keeps its order");
    };
    let mut naming = |digest| {
        let mut closing = closing.clone();
        closing.result = Some(PhysicalExecutionResult {
            exit_code: Some(0),
            output_digest: Some(digest),
            message: None,
            stdout: None,
            stderr: None,
        });
        records[7] = family.sign(&family.target, JobFamilyRecord::Update(closing));
        outputs(&records)
    };
    assert!(naming([1; 32]).is_empty());
    let digest = kept.digest().expect("output digest");
    assert_eq!(naming(digest), kept.outputs.into_inner());
}

#[test]
fn attempt_keeps_cancel() {
    // A row that ran or recorded its own physical attempt keeps that attempt's cancelled outcome.
    let family = Family::new([9u8; 32]);
    let records = family.run(1, 0, PhysicalExecutionState::Succeeded);
    let cancelled =
        JobRecord::from_bytes(&job_row(&family, JobState::Cancelled)).expect("job row decodes");
    let mut ran = cancelled.clone();
    ran.has_run = true;
    let mut intended = cancelled;
    intended.attempt_intent = Some(AttemptIntent {
        attempt_no: 0,
        external_name: "attempt-0".to_string(),
        executor_kind: "docker".to_string(),
        pinned_image: "alpine".to_string(),
        attempt_epoch: 0,
        backend: "docker".to_string(),
        config_generation: 0,
        home_digest: [0u8; 32],
    });
    for local in [ran, intended] {
        let local = Value::from(local.to_bytes().expect("job row encodes").as_slice());
        let run = run(&family, &rows(&records, records.len()), None, Some(local));
        assert!(run.bridged);
        assert_eq!(run.job_rows(), 0);
    }
}

#[test]
fn malformed_row_errors() {
    // A corrupt key or envelope fails the rebuild instead of reducing a set
    // that is silently short, so the runner rolls back and nothing is written.
    let family = Family::new([4u8; 32]);
    let records = family.run(1, 0, PhysicalExecutionState::Succeeded);
    let local = job_row(&family, JobState::Queued);

    let mut corrupt_key = rows(&records, records.len());
    let value = corrupt_key[0].1.clone();
    corrupt_key.push((Key::from([9u8; 8].as_slice()), value));
    let corrupt = run(&family, &corrupt_key, None, Some(local.clone()));
    assert!(matches!(corrupt.outcome, Err(RecordStoreError::Record(_))));
    assert!(corrupt.writes.is_empty());

    let mut corrupt_value = rows(&records, records.len());
    let key = corrupt_value[0].0.clone();
    corrupt_value.push((key, Value::from(b"corrupt".as_slice())));
    let corrupt = run(&family, &corrupt_value, None, Some(local));
    assert!(matches!(
        corrupt.outcome,
        Err(RecordStoreError::Conversion(_))
    ));
    assert!(corrupt.writes.is_empty());
}

#[test]
fn old_version_rebuilds() {
    // A cache row this build did not write is discarded, never answered as a
    // fresh projection, and the rebuild replaces it with a current row.
    let family = Family::new([5u8; 32]);
    let records = family.run(1, 0, PhysicalExecutionState::Succeeded);
    let stored = rows(&records, records.len());
    let current = ProjectionCache {
        version: PROJECTION_CACHE_VERSION,
        revision: 3,
        stale: false,
        projection: reduce_family(family.family(), &records).expect("records reduce"),
    };

    let control = run(&family, &stored, Some(encoded(&current)), None);
    assert!(control.projected().cached);
    assert!(control.writes.is_empty());

    let old = ProjectionCache {
        version: PROJECTION_CACHE_VERSION - 1,
        ..current
    };
    let discarded = run(
        &family,
        &stored,
        Some(encoded(&old)),
        Some(job_row(&family, JobState::Queued)),
    );
    assert!(!discarded.projected().cached);
    let rebuilt = discarded.cache_row().expect("cache row written");
    assert_eq!(rebuilt.version, PROJECTION_CACHE_VERSION);
    assert_eq!(rebuilt.revision, 1);
}

#[test]
fn rechecks_cache_revision() {
    // A rebuild reads the cache again in its transaction: one another rebuild published since
    // the read outside answers as it is, and a newer stale one sets the revision that follows.
    let family = Family::new([7u8; 32]);
    let records = family.run(1, 0, PhysicalExecutionState::Succeeded);
    let stored = rows(&records, records.len());
    let stale = |revision| ProjectionCache {
        revision,
        ..ProjectionCache::invalidated(None)
    };
    let published = ProjectionCache {
        revision: 4,
        stale: false,
        projection: reduce_family(family.family(), &records).expect("records reduce"),
        ..stale(4)
    };
    let caches = [Some(encoded(&stale(3))), Some(encoded(&published))];
    let fresh = run_fenced(&family, &stored, caches, None);
    assert!(fresh.projected().cached);
    assert_eq!(fresh.projected().revision, 4);
    assert!(fresh.writes.is_empty());

    let caches = [Some(encoded(&stale(3))), Some(encoded(&stale(4)))];
    let rebuilt = run_fenced(&family, &stored, caches, None);
    assert_eq!(rebuilt.cache_row().expect("cache row written").revision, 5);
    assert_eq!(rebuilt.projected().revision, 5);
}

#[test]
fn reads_cache_outside() {
    // The cache read is a plain storage effect, so a fresh cache opens no transaction.
    let family = Family::new([6u8; 32]);
    let mut operation = ProjectFamilyOperation::new(ProjectFamilyConfig {
        family: FamilyRef::Family(family.family()),
        now_ms: 3_100,
        rebuild: false,
    });
    assert_eq!(
        operation.transaction(),
        aruna_core::operation::TransactionMode::Write
    );
    // A child reads the cache, so the projection's transaction does not start with it.
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        operation.next(IoResult::Done),
        Err(RecordStoreError::UnexpectedEvent { .. })
    ));
}
