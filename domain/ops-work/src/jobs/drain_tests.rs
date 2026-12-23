//! Tests the job drain: due row claims, class budgets, leases and the drain timer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::jobs::JOB_LEASE_MS;
use aruna_core::calls::ChildOutcome;
use aruna_core::events::Event;
use aruna_core::handle::Handle;
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{
    AttemptIntent, JobClaim, due_index_key, external_due_key,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::task::TaskEvent;
use aruna_core::time::unix_timestamp_millis;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::scan::iter_prefix_page;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::jobs::insert_job;
use aruna_test_harness::jobs::read_job_record;
use byteview::ByteView;
use ulid::Ulid;

async fn drain_job_batch(
    context: &DriverContext,
    owner: NodeId,
    budget: JobClassBudget,
) -> Result<JobDrainResult, DrainError> {
    let drain = DrainJobsOperation::new(owner, budget, unix_timestamp_millis());
    drive(drain, context).await
}

async fn next_drain_delay(context: &DriverContext) -> Result<Option<Duration>, IoError> {
    let now_ms = unix_timestamp_millis();
    let due = drive(first_schedule_entry(DUE_INDEX_PREFIX), context)
        .await
        .map_err(|error| IoError::Codec(error.to_string()))?;
    let lease = drive(first_schedule_entry(LEASE_INDEX_PREFIX), context)
        .await
        .map_err(|error| IoError::Codec(error.to_string()))?;
    Ok(min_delay(
        due.map(|(ts, _)| delay(ts, now_ms)),
        lease.map(|(ts, _)| lease_delay(ts, now_ms)),
    ))
}

async fn restore_drain_timer(context: &DriverContext) {
    let timer = DrainTimerOperation::new(unix_timestamp_millis());
    drive(timer, context).await.expect("timer scan");
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn page_of(rows: Vec<Key>, next: Option<Key>) -> IoResult {
    let rows = rows
        .into_iter()
        .map(|key| (key, Value::from(Vec::new())))
        .collect::<Vec<_>>();
    child(Ok::<SchedulePage, JobMutationError>((rows, next)))
}

fn is_child(next: &DrainNext) -> bool {
    matches!(next, Ok(Next::Call(IoCall::Child(_))))
}

fn drain() -> DrainJobsOperation {
    DrainJobsOperation::new(node_id(3), budget_of(1), 100)
}

// A first due page that cannot be read fails, since nothing was claimed yet.
#[test]
fn first_page_fails() {
    let mut pass = drain();
    assert!(is_child(&pass.first()));
    let failed = child(Err::<SchedulePage, _>(JobMutationError::NotFound));
    assert!(pass.next(failed).is_err());
}

// An empty budget leaves due jobs alone and still sweeps the leases.
#[test]
fn empty_budget_sweeps() {
    let mut pass = DrainJobsOperation::new(node_id(3), JobClassBudget::default(), 100);
    assert!(is_child(&pass.first()));
    assert_eq!(pass.step, DrainStep::LeasePage);
}

// A future due row ends the claims of its queue, and a malformed one is dropped first.
#[test]
fn due_rows_judged() {
    let job = job_id(1);
    let mut pass = drain();
    let future = due_index_key(200, job);
    let paged = pass.next(page_of(vec![future], None));
    assert_eq!(paged, due_page(EXTERNAL_DUE_PREFIX));
    let future = external_due_key(200, job);
    assert!(is_child(&pass.next(page_of(vec![future], None))));
    assert_eq!(pass.step, DrainStep::LeasePage);

    let mut pass = drain();
    let bad = Key::from(vec![1u8]);
    assert!(is_child(&pass.next(page_of(vec![bad], None))));
    assert!(matches!(pass.step, DrainStep::DueDrop(_)));
}

/// The first page of a due queue.
fn due_page(prefix: &[u8]) -> DrainNext {
    let page = schedule_page(prefix, None, DRAIN_BATCH_SIZE);
    Ok(Next::Call(IoCall::child(page)))
}

// Only the queues of classes with a free slot are scanned, so waiting jobs of the other class
// cost a pass nothing.
#[test]
fn saturated_queue_skipped() {
    let budget = |in_process, external| JobClassBudget {
        in_process,
        external,
    };
    let mut pass = DrainJobsOperation::new(node_id(3), budget(0, 1), 100);
    assert_eq!(pass.first(), due_page(EXTERNAL_DUE_PREFIX));
    let mut pass = DrainJobsOperation::new(node_id(3), budget(1, 0), 100);
    assert_eq!(pass.first(), due_page(DUE_INDEX_PREFIX));
    assert!(is_child(&pass.next(page_of(Vec::new(), None))));
    assert_eq!(pass.step, DrainStep::LeasePage);

    // The last free slot of a class ends its queue, also with more rows on the page.
    let mut pass = DrainJobsOperation::new(node_id(3), budget(1, 1), 100);
    pass.rows = vec![(due_index_key(1, job_id(2)), Value::from(Vec::new()))];
    pass.step = DrainStep::DueClaim {
        key: due_index_key(1, job_id(1)),
        job_id: job_id(1),
    };
    let claimed = ClaimOutcome::Claimed(queued_record(job_id(1), 1));
    let turn = pass.next(child(Ok::<_, JobMutationError>(claimed)));
    assert_eq!(turn, due_page(EXTERNAL_DUE_PREFIX));
    assert!(pass.rows.is_empty());
}

// A claim failure stops the batch but keeps what it already claimed.
#[test]
fn claim_failure_stops() {
    let job = job_id(1);
    let mut pass = drain();
    pass.result.claimed.push(queued_record(job, 1));
    pass.step = DrainStep::DueClaim {
        key: due_index_key(1, job),
        job_id: job,
    };
    let failed = child(Err::<ClaimOutcome, _>(JobMutationError::TokenMismatch));
    assert!(is_child(&pass.next(failed)));
    assert_eq!(pass.step, DrainStep::DueHead(0, None));
    assert!(pass.result.retry_after_error);
    assert_eq!(pass.result.claimed.len(), 1);
}

// A lost external attempt goes to the caller's hook and is not charged here.
#[test]
fn lost_attempt_reported() {
    let job = job_id(1);
    let mut pass = drain();
    pass.step = DrainStep::Requeue { ts: 1, job_id: job };
    let lost = RequeueOutcome::NeedsReconcile(queued_record(job, 1));
    assert!(is_child(&pass.next(child(Ok::<_, JobMutationError>(lost)))));
    assert_eq!(pass.result.reconciled, 1);
    assert_eq!(pass.result.lost_attempts.len(), 1);
    assert_eq!(pass.result.swept, 0);
}

// Only a page made up entirely of reconciled attempts looks at the next page.
#[test]
fn lease_paging_bounded() {
    let mut pass = drain();
    pass.lease_pages = 1;
    pass.expired_count = DRAIN_BATCH_SIZE;
    pass.result.reconciled = DRAIN_BATCH_SIZE;
    pass.next_page = Some(Key::from(vec![1u8]));
    assert!(is_child(&pass.lease_round_done()));
    assert_eq!(pass.step, DrainStep::LeasePage);
    assert_eq!(pass.lease_pages, 2);

    pass.expired_count = DRAIN_BATCH_SIZE;
    pass.next_page = Some(Key::from(vec![1u8]));
    assert!(is_child(&pass.lease_round_done()));
    assert_eq!(pass.step, DrainStep::DueHead(0, None));
}

// The next delay is the nearer head, and an already-due lease waits for the floor.
#[test]
fn heads_set_delay() {
    let mut pass = drain();
    pass.step = DrainStep::DueHead(0, None);
    for due_at in [150u64, 170] {
        let due = child(Ok::<_, JobMutationError>(Some((due_at, job_id(1)))));
        assert!(is_child(&pass.next(due)));
    }
    let lease = child(Ok::<_, JobMutationError>(Some((50u64, job_id(2)))));
    let Next::Done(result) = pass.next(lease).unwrap() else {
        panic!("expected the result");
    };
    assert_eq!(
        result.next_due_after,
        Some(Duration::from_millis(50).min(JOB_RECONCILE_REARM))
    );
    assert!(!result.deferred_saturated);
}

// A due job is deferred only while its own class has no free slot.
#[test]
fn deferred_by_class() {
    for (external, deferred) in [(0, true), (1, false)] {
        let budget = JobClassBudget {
            in_process: 0,
            external,
        };
        let mut pass = DrainJobsOperation::new(node_id(3), budget, 100);
        pass.step = DrainStep::DueHead(1, None);
        let due = child(Ok::<_, JobMutationError>(Some((50u64, job_id(1)))));
        assert!(is_child(&pass.next(due)));
        assert_eq!(pass.step, DrainStep::LeaseHead(Some(Duration::ZERO)));
        assert_eq!(pass.result.deferred_saturated, deferred);
    }
}

// The timer moves only when a head exists.
#[test]
fn timer_follows_heads() {
    let none = || child(Ok::<Option<(u64, JobId)>, JobMutationError>(None));
    let mut timer = DrainTimerOperation::new(100);
    for prefix in [DUE_INDEX_PREFIX, EXTERNAL_DUE_PREFIX, LEASE_INDEX_PREFIX] {
        let head = IoCall::child(first_schedule_entry(prefix));
        let turn = match prefix {
            DUE_INDEX_PREFIX => timer.first(),
            _ => timer.next(none()),
        };
        assert_eq!(turn, Ok(Next::Call(head)));
    }
    assert!(matches!(timer.next(none()), Ok(Next::Done(()))));

    for head in 0..2 {
        let mut timer = DrainTimerOperation::new(100);
        for queue in 0..2 {
            let due = (queue == head).then_some((150u64, job_id(1)));
            timer.next(child(Ok::<_, JobMutationError>(due))).unwrap();
        }
        assert!(matches!(timer.next(none()), Ok(Next::Then { .. })));
    }
}

fn node_id(seed: u8) -> NodeId {
    let mut seed_bytes = [0u8; 32];
    seed_bytes[0] = seed;
    iroh::SecretKey::from_bytes(&seed_bytes).public()
}

fn job_id(timestamp_ms: u64) -> JobId {
    aruna_core::testing::job_at(timestamp_ms, 0)
}

fn budget_of(slots: usize) -> JobClassBudget {
    JobClassBudget {
        in_process: slots,
        external: slots,
    }
}

fn queued_record(job_id: JobId, due_at_ms: u64) -> JobRecord {
    JobRecord::new(
        job_id,
        JobPayload::Probe {
            steps: 1,
            step_sleep_ms: 0,
            fail_at: None,
            panic_at: None,
            cleanup_marker: None,
        },
        UserId::new(Ulid::from_bytes([2u8; 16]), RealmId([1u8; 32])),
        node_id(7),
        due_at_ms,
        due_at_ms,
        None,
    )
}

#[tokio::test]
async fn claims_within_capacity() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    for seq in 1..=3u128 {
        insert_job(&context, &queued_record(job_id(seq as u64), 1))
            .await
            .unwrap();
    }

    let budget = JobClassBudget {
        in_process: 2,
        external: 0,
    };
    let result = drain_job_batch(&context, node_id(7), budget).await.unwrap();
    assert_eq!(result.claimed.len(), 2, "capacity caps claims");
    // A due job remains, so the re-arm is immediate.
    assert_eq!(result.next_due_after, Some(Duration::ZERO));
}

#[tokio::test]
async fn skips_saturated_class() {
    // External slots are gone while in-process slots are free: the pass must not
    // claim and release the external job it cannot run.
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let external = job_id(1);
    let mut record = queued_record(external, 1);
    record.execution_class = JobExecutionClass::ExternalAttempt;
    insert_job(&context, &record).await.unwrap();
    let internal = job_id(2);
    insert_job(&context, &queued_record(internal, 1))
        .await
        .unwrap();

    let budget = JobClassBudget {
        in_process: 4,
        external: 0,
    };
    let result = drain_job_batch(&context, node_id(7), budget).await.unwrap();

    assert_eq!(
        result
            .claimed
            .iter()
            .map(|record| record.job_id)
            .collect::<Vec<_>>(),
        vec![internal],
        "a saturated class must not starve the free one"
    );
    assert!(
        result.deferred_saturated,
        "the skipped row must be reported"
    );
    assert_eq!(result.next_due_after, Some(Duration::ZERO));
    let stored = read_job_record(&context, external, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.state, JobState::Queued, "no claim/release churn");
    assert!(stored.claim.is_none());
    assert_eq!(stored.updated_at_ms, 1, "the record was never rewritten");
    assert_eq!(stored.due_at_ms, 1);
}

// An external attempt queued before it had a queue of its own is still claimed, and leaves no
// row behind.
#[tokio::test]
async fn shared_queue_claimed() {
    use aruna_core::effects::StorageEffect;

    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let mut record = queued_record(job_id(1), 1);
    record.execution_class = JobExecutionClass::ExternalAttempt;
    insert_job(&context, &record).await.unwrap();
    let moved = [
        StorageEffect::Delete {
            key_space: SCHEDULE_INDEX_KEYSPACE,
            key: external_due_key(1, record.job_id),
            txn_id: None,
        },
        StorageEffect::Write {
            key_space: SCHEDULE_INDEX_KEYSPACE,
            key: due_index_key(1, record.job_id),
            value: ByteView::from(vec![2]),
            txn_id: None,
        },
    ];
    for effect in moved {
        storage.send_storage_effect(effect).await;
    }

    let result = drain_job_batch(&context, node_id(7), budget_of(1))
        .await
        .unwrap();
    assert_eq!(result.claimed.len(), 1);
    let rows = MemoryStorage::rows(&storage).into_keys();
    let left: Vec<_> = rows
        .filter(|(space, _)| *space == SCHEDULE_INDEX_KEYSPACE)
        .map(|(_, key)| key)
        .collect();
    assert!(left.iter().all(|key| key.starts_with(LEASE_INDEX_PREFIX)));
    assert_eq!(left.len(), 1);
}

#[tokio::test]
async fn empty_budget_defers() {
    // Both classes saturated with a due row present: the caller must be told to
    // back off instead of re-arming the drain at zero.
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let job_id = job_id(1);
    insert_job(&context, &queued_record(job_id, 1))
        .await
        .unwrap();

    let result = drain_job_batch(&context, node_id(3), JobClassBudget::default())
        .await
        .unwrap();

    assert!(result.claimed.is_empty());
    assert!(result.deferred_saturated);
    assert_eq!(result.next_due_after, Some(Duration::ZERO));
    let stored = read_job_record(&context, job_id, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.state, JobState::Queued);
    assert_eq!(stored.updated_at_ms, 1);
}

#[tokio::test]
async fn drops_foreign_rows() {
    // A due row for a job owned elsewhere is dropped, never claimed: only the
    // immutable owner may run a JobId, and the dead row must not pin the timer.
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let foreign = job_id(1);
    insert_job(&context, &queued_record(foreign, 1))
        .await
        .unwrap();

    let result = drain_job_batch(&context, node_id(3), budget_of(8))
        .await
        .unwrap();

    assert!(result.claimed.is_empty(), "no claim on a foreign owner");
    let stored = read_job_record(&context, foreign, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.state, JobState::Queued, "the record is untouched");
    assert!(stored.claim.is_none());
    assert_eq!(next_drain_delay(&context).await.unwrap(), None);
}

#[tokio::test]
async fn expired_lease_requeued() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let job_id = JobId::from_bytes([4u8; 16]);
    let mut record = queued_record(job_id, 1);
    record.state = JobState::Running;
    record.claim = Some(JobClaim {
        holder_node_id: node_id(3),
        claim_token: Ulid::generate(),
        lease_expires_ms: 1,
    });
    insert_job(&context, &record).await.unwrap();

    let result = drain_job_batch(&context, node_id(3), budget_of(8))
        .await
        .unwrap();
    assert_eq!(result.swept, 1);
    let requeued = read_job_record(&context, job_id, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(requeued.state, JobState::Queued);
    assert_eq!(requeued.attempts, 1);
    assert!(requeued.claim.is_none());
}

// An external attempt with an expired lease routes to reconcile and is not
// requeued; its lease row stays, so re-arm is floored instead of busy-looping.
#[tokio::test]
async fn external_lease_reconciled() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let job_id = JobId::from_bytes([0xE1; 16]);
    let mut record = queued_record(job_id, 1);
    record.execution_class = JobExecutionClass::ExternalAttempt;
    record.state = JobState::Running;
    record.attempt_intent = Some(AttemptIntent {
        attempt_no: 1,
        external_name: "attempt".to_string(),
        executor_kind: "docker".to_string(),
        pinned_image: "alpine@sha256:digest".to_string(),
        attempt_epoch: 1,
        backend: "docker".to_string(),
        config_generation: 0,
        home_digest: aruna_core::compute::identity::home_digest("docker", None),
    });
    record.claim = Some(JobClaim {
        holder_node_id: node_id(3),
        claim_token: Ulid::generate(),
        lease_expires_ms: 1,
    });
    insert_job(&context, &record).await.unwrap();

    let result = drain_job_batch(&context, node_id(3), budget_of(8))
        .await
        .unwrap();
    assert_eq!(result.swept, 0, "external attempt is not swept");
    assert_eq!(result.reconciled, 1, "external attempt is reconciled");
    let after = result.next_due_after.expect("lease row still present");
    assert!(
        after >= JOB_RECONCILE_REARM,
        "reconciled row must not re-arm the drain at zero, got {after:?}"
    );

    let stored = read_job_record(&context, job_id, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.state, JobState::Running, "not requeued");
    assert_eq!(stored.attempts, 0, "the sweep charges nothing");
    assert!(stored.claim.is_some());
    // The caller gets exactly this job to reconcile, proving no blind re-run path was taken.
    assert_eq!(result.lost_attempts.len(), 1);
    assert_eq!(result.lost_attempts[0].job_id, job_id);
}

#[tokio::test]
async fn future_lease_kept() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let job_id = JobId::from_bytes([5u8; 16]);
    let mut record = queued_record(job_id, 1);
    record.state = JobState::Running;
    record.claim = Some(JobClaim {
        holder_node_id: node_id(3),
        claim_token: Ulid::generate(),
        lease_expires_ms: unix_timestamp_millis() + JOB_LEASE_MS,
    });
    insert_job(&context, &record).await.unwrap();

    let result = drain_job_batch(&context, node_id(3), budget_of(8))
        .await
        .unwrap();
    assert_eq!(result.swept, 0);
    assert!(result.next_due_after.is_some());
}

#[tokio::test]
async fn restore_shortens_timer() {
    let storage = MemoryStorage::open();
    let mut context = aruna_runner::testing::test_context(storage.clone());
    let task_handle = TaskHandle::new();
    context.task_handle = Some(task_handle.clone());
    let due_far_out = unix_timestamp_millis() + 7_200_000;
    insert_job(
        &context,
        &queued_record(JobId::from_bytes([1u8; 16]), due_far_out),
    )
    .await
    .unwrap();

    let Event::Task(TaskEvent::TimerScheduled { .. }) = task_handle
        .send_effect(Effect::Task(TaskEffect::ResetTimer {
            key: TaskKey::DrainJobQueue,
            after: Duration::from_secs(3600),
        }))
        .await
    else {
        panic!("expected timer scheduled");
    };

    restore_drain_timer(&context).await;

    let Event::Task(TaskEvent::TimerScheduled { after, .. }) = task_handle
        .send_effect(Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::DrainJobQueue,
            after: Duration::from_secs(10_000),
        }))
        .await
    else {
        panic!("expected timer scheduled");
    };
    assert!(
        after <= Duration::from_secs(3600),
        "restore must ShortenTimer, not push the deadline out"
    );
}

#[tokio::test]
async fn orphan_row_heals() {
    use aruna_core::effects::StorageEffect;
    use aruna_core::events::StorageEvent;

    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let orphan = JobId::from_bytes([9u8; 16]);
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: SCHEDULE_INDEX_KEYSPACE,
            key: due_index_key(1, orphan),
            value: ByteView::from(Vec::new()),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected write event: {other:?}"),
    }

    let result = drain_job_batch(&context, node_id(3), budget_of(8))
        .await
        .unwrap();
    assert!(result.claimed.is_empty());
    // Self-healed: the orphan is gone and the drain timer stops returning zero.
    assert_eq!(next_drain_delay(&context).await.unwrap(), None);
    let (rows, _) = iter_prefix_page(&storage, SCHEDULE_INDEX_KEYSPACE, None, None, 8, None)
        .await
        .unwrap();
    assert!(rows.is_empty());
}
