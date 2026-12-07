//! Tests job pruning: kept and reserved jobs, paging, expiry and the prune timer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::jobs::JOB_PRUNE_PAGE;
use crate::jobs::JOB_RETENTION_MS;
use crate::jobs::store::job_calls::ClaimOutcome;
use aruna_core::calls::ChildOutcome;
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    ARTIFACT_TOMBSTONE_KEYSPACE, JOB_ENTRY_KEYSPACE, JOB_INDEX_KEYSPACE, JOB_KEYSPACE,
    STAGING_MANIFEST_KEYSPACE, STAGING_QUEUE_KEYSPACE,
};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::{
    ComputeResources, ExecutionSpec, ImportMetadataTarget, ImportRoCrateResult,
    ImportRoCrateSource, ImportRoCrateSpec, ImportRoCrateTarget, JobPayload, RoCrateLimits,
};
use aruna_core::structs::execution::job::local::{JobProgress, JobRecord, JobResultPayload};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::task::TaskEvent;
use aruna_core::time::unix_timestamp_millis;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::test_context;
use aruna_storage::scan::iter_prefix_page;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::jobs::insert_job;
use aruna_test_harness::jobs::read_job_record;
use byteview::ByteView;
use ulid::Ulid;

/// One prune pass with nothing kept back.
async fn prune_job_batch(context: &DriverContext) -> Result<JobPruneOutcome, String> {
    let (now_ms, kept) = (unix_timestamp_millis(), BTreeSet::new());
    let prune = PruneJobsOperation::new(now_ms, JOB_PRUNE_PAGE, kept);
    drive(prune, context).await.map_err(|error| error.0)
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn page_of(keys: Vec<Key>) -> IoResult {
    let rows = keys
        .into_iter()
        .map(|key| (key, Value::from(Vec::new())))
        .collect::<Vec<_>>();
    child(Ok::<SchedulePage, JobMutationError>((rows, None)))
}

fn prune_key(expiry_ms: u64, job_id: JobId) -> Key {
    aruna_core::structs::execution::job::local::job_prune_key(expiry_ms, job_id)
}

fn is_child<T>(next: &Result<Next<T>, PruneError>) -> bool {
    matches!(next, Ok(Next::Call(IoCall::Child(_))))
}

// A row still ahead ends the batch and names when to look again.
#[test]
fn future_row_ends() {
    let mut prune = PruneJobsOperation::new(10, 4, BTreeSet::new());
    assert!(is_child(&prune.first()));
    let held = child(Ok::<_, LifecycleError>(Vec::<JobReservationRecord>::new()));
    assert!(is_child(&prune.next(held)));
    let page = page_of(vec![prune_key(25, JobId::from_bytes([1u8; 16]))]);
    assert!(is_child(&prune.next(page)));
    assert_eq!(prune.step, PruneStep::Deletes);
    let deleted = child(Ok::<_, JobMutationError>(()));
    let Next::Done(outcome) = prune.next(deleted).unwrap() else {
        panic!("expected the outcome");
    };
    assert_eq!(outcome.next_due_after, Some(Duration::from_millis(15)));
    assert_eq!(outcome.pruned, 0);
}

// A job its handler keeps stays, with its rows, for a later pass.
#[test]
fn kept_job_skipped() {
    let job_id = JobId::from_bytes([2u8; 16]);
    let mut prune = PruneJobsOperation::new(10, 4, BTreeSet::from([job_id]));
    let record = Box::new(JobRecord::new(
        job_id,
        JobPayload::Probe {
            steps: 1,
            step_sleep_ms: 0,
            fail_at: None,
            panic_at: None,
            cleanup_marker: None,
        },
        UserId::new(Ulid::from_bytes([3u8; 16]), RealmId([1u8; 32])),
        iroh::SecretKey::from_bytes(&[4u8; 32]).public(),
        1,
        1,
        None,
    ));
    assert!(is_child(&prune.cleanup_clear(record)));
    assert_eq!(prune.step, PruneStep::Deletes);
    assert_eq!(prune.outcome.pruned, 0);
}

// A finished job whose reservation is not released yet stays like a kept one.
#[test]
fn reserved_job_kept() {
    use aruna_core::structs::execution::job::family::EffectiveResources;
    let job_id = JobId::from_bytes([4u8; 16]);
    let reservation = JobReservationRecord {
        execution_id: Ulid::from_bytes([5u8; 16]),
        job_id,
        logical_job_id: job_id,
        resources: EffectiveResources {
            cpu_cores: 1,
            ram_bytes: 512,
            disk_bytes: 0,
            max_walltime_ms: 1_000,
            preemptible: false,
            gpus: 0,
        },
        created_at_ms: 5,
        subject_generation: 1,
        subject_digest: [0u8; 32],
        config_clock: Default::default(),
        backend: "default".to_string(),
        config_generation: 0,
        config_digest: [0; 32],
    };
    let mut prune = PruneJobsOperation::new(10, 4, BTreeSet::new());
    prune.first().unwrap();
    let held = child(Ok::<_, LifecycleError>(vec![reservation]));
    assert!(is_child(&prune.next(held)));
    assert!(prune.kept.contains(&job_id));
}

// A missing record drops its index row and tombstone, and counts as pruned.
#[test]
fn orphan_row_dropped() {
    let job_id = JobId::from_bytes([5u8; 16]);
    let mut prune = PruneJobsOperation::new(10, 4, BTreeSet::new());
    let key = prune_key(5, job_id);
    // A further due row keeps the batch open, so its deletes are still collected here.
    let next = prune_key(6, JobId::from_bytes([6u8; 16]));
    prune.rows.push((next, Value::from(Vec::new())));
    assert!(is_child(&prune.record_read(key, None)));
    assert_eq!(prune.deletes.len(), 2);
    assert_eq!(prune.outcome.pruned, 1);
}

// The due list stops at the first row still ahead.
#[test]
fn due_list_stops() {
    let (due, later) = (JobId::from_bytes([6u8; 16]), JobId::from_bytes([7u8; 16]));
    let mut list = PruneDueOperation::new(10, 4, None);
    assert!(matches!(list.first(), Ok(Next::Call(IoCall::Child(_)))));
    let page = page_of(vec![prune_key(5, due), prune_key(20, later)]);
    assert!(matches!(list.next(page), Ok(Next::Call(IoCall::Child(_)))));
    let missing = child(Ok::<Option<JobRecord>, JobMutationError>(None));
    let found = list.next(missing);
    assert!(matches!(found, Ok(Next::Done(found)) if found == DueJobs::default()));
}

// A full window names the last row it read, so the next window starts after it.
#[test]
fn full_window_continues() {
    let mut list = PruneDueOperation::new(10, 1, None);
    list.first().unwrap();
    let keys = (1..=5u8).map(|seed| prune_key(5, JobId::from_bytes([seed; 16])));
    assert!(is_child(&list.next(page_of(keys.collect()))));
    for seed in 1..=4u8 {
        let record = terminal_record(JobId::from_bytes([seed; 16]), 1);
        let read = list.next(child(Ok::<_, JobMutationError>(Some(record))));
        if seed < 4 {
            assert!(is_child(&read));
            continue;
        }
        let Ok(Next::Done(window)) = read else {
            panic!("a full window ends");
        };
        assert_eq!(window.jobs.len(), 4);
        let last = prune_key(5, JobId::from_bytes([4u8; 16]));
        assert_eq!(window.after, Some(last));
    }
}

// A due job outside the checked window waits for the next pass and is not deleted.
#[test]
fn unchecked_job_waits() {
    let (checked, later) = (JobId::from_bytes([8u8; 16]), JobId::from_bytes([9u8; 16]));
    let only = BTreeSet::from([checked]);
    let mut prune = PruneJobsOperation::new(10, 4, BTreeSet::new()).within(only, None);
    let read = prune.record_read(prune_key(5, later), Some(terminal_record(later, 1)));
    assert!(is_child(&read));
    assert_eq!(prune.step, PruneStep::Deletes);
    assert!(prune.deletes.is_empty());
    assert!(prune.outcome.has_more);
    assert_eq!(prune.outcome.pruned, 0);
}

fn node_id(seed: u8) -> NodeId {
    let mut seed_bytes = [0u8; 32];
    seed_bytes[0] = seed;
    iroh::SecretKey::from_bytes(&seed_bytes).public()
}

fn terminal_record(job_id: JobId, finished_at_ms: u64) -> JobRecord {
    let mut record = JobRecord::new(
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
        1,
        1,
        None,
    );
    record.state = JobState::Succeeded;
    record.finished_at_ms = Some(finished_at_ms);
    record
}

fn execution_record(job_id: JobId, finished_at_ms: u64) -> JobRecord {
    let mut record = JobRecord::new(
        job_id,
        JobPayload::Execution(ExecutionSpec {
            group_id: Ulid::from_bytes([3u8; 16]),
            name: None,
            description: None,
            tags: Default::default(),
            image: "alpine:3".to_string(),
            entrypoint: None,
            command: Vec::new(),
            workdir: None,
            env: Default::default(),
            resources: ComputeResources::default(),
            executor_constraint: None,
            backend: None,
            inputs: Vec::new(),
            file_outputs: Vec::new(),
            workspace_outputs: Vec::new(),
            output_prefixes: Vec::new(),
            collision_policy: Default::default(),
            target_node_id: None,
            table_job: None,
        }),
        UserId::new(Ulid::from_bytes([2u8; 16]), RealmId([1u8; 32])),
        node_id(7),
        1,
        1,
        None,
    );
    record.state = JobState::Succeeded;
    record.finished_at_ms = Some(finished_at_ms);
    record
}

fn cleanup_record(for_job: JobId) -> JobRecord {
    JobRecord::new(
        cleanup_job_id(for_job),
        JobPayload::TerminalCleanup {
            for_job,
            attempt: None,
            access_key: "workspace-access".to_string(),
        },
        UserId::new(Ulid::from_bytes([2u8; 16]), RealmId([1u8; 32])),
        node_id(7),
        1,
        1,
        None,
    )
}

async fn count(context: &DriverContext, key_space: KeySpace) -> usize {
    iter_prefix_page(&context.storage_handle, key_space, None, None, 64, None)
        .await
        .unwrap()
        .0
        .len()
}

// The timer moves to the earliest entry, counted from now.
#[test]
fn timer_follows_entry() {
    let mut timer = PruneTimerOperation::new(10);
    assert!(matches!(timer.first(), Ok(Next::Call(IoCall::Child(_)))));
    let entry = Some((25u64, JobId::from_bytes([1u8; 16])));
    let found = IoResult::Child(ChildOutcome::new(Ok::<_, JobMutationError>(entry)));
    let Next::Then { calls, .. } = timer.next(found).unwrap() else {
        panic!("expected the timer call");
    };
    let [IoCall::Effect(effect)] = calls.as_slice() else {
        panic!("expected one effect");
    };
    assert_eq!(
        **effect,
        Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::PruneJobs,
            after: Duration::from_millis(15),
        })
    );
}

// Without an entry, or with an unreadable index, the timer stays as it is.
#[test]
fn timer_needs_entry() {
    let outcomes = [
        Ok::<Option<(u64, JobId)>, _>(None),
        Err(JobMutationError::Storage("down".to_string())),
    ];
    for outcome in outcomes {
        let found = IoResult::Child(ChildOutcome::new(outcome));
        let next = PruneTimerOperation::new(10).next(found).unwrap();
        assert!(matches!(next, Next::Done(())));
    }
}

#[tokio::test]
async fn expired_job_pruned() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let finished = unix_timestamp_millis().saturating_sub(JOB_RETENTION_MS + 1);
    insert_job(
        &context,
        &terminal_record(JobId::from_bytes([1u8; 16]), finished),
    )
    .await
    .unwrap();

    let outcome = prune_job_batch(&test_context(storage.clone()))
        .await
        .unwrap();
    assert_eq!(outcome.pruned, 1);
    assert_eq!(count(&context, JOB_KEYSPACE).await, 0);
    assert_eq!(count(&context, JOB_INDEX_KEYSPACE).await, 0);
    assert_eq!(count(&context, SCHEDULE_INDEX_KEYSPACE).await, 0);
}

#[tokio::test]
async fn staging_rows_pruned() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let job_id = JobId::from_bytes([3u8; 16]);
    let finished = unix_timestamp_millis().saturating_sub(JOB_RETENTION_MS + 1);
    insert_job(&context, &terminal_record(job_id, finished))
        .await
        .unwrap();
    let mut row = job_id.to_bytes().to_vec();
    row.push(1);
    let writes = [STAGING_QUEUE_KEYSPACE, STAGING_MANIFEST_KEYSPACE]
        .into_iter()
        .map(|key_space| {
            (
                key_space,
                ByteView::from(row.clone()),
                ByteView::from(Vec::new()),
            )
        })
        .collect();
    storage
        .send_storage_effect(aruna_core::effects::StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;

    let outcome = prune_job_batch(&test_context(storage.clone()))
        .await
        .unwrap();

    assert_eq!(outcome.pruned, 1);
    assert_eq!(count(&context, STAGING_QUEUE_KEYSPACE).await, 0);
    assert_eq!(count(&context, STAGING_MANIFEST_KEYSPACE).await, 0);
    assert_eq!(count(&context, JOB_KEYSPACE).await, 0);
}

#[tokio::test]
async fn unexpired_job_retained() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    insert_job(
        &context,
        &terminal_record(JobId::from_bytes([2u8; 16]), unix_timestamp_millis()),
    )
    .await
    .unwrap();

    let outcome = prune_job_batch(&test_context(storage.clone()))
        .await
        .unwrap();
    assert_eq!(outcome.pruned, 0);
    assert!(outcome.next_due_after.is_some());
    assert_eq!(count(&context, JOB_KEYSPACE).await, 1);
}

#[tokio::test]
async fn expired_tombstone_pruned() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let job_id = JobId::from_bytes([8u8; 16]);
    let owner = UserId::new(Ulid::from_bytes([2u8; 16]), RealmId([1u8; 32]));
    drive(
        preserve_artifact_tombstone(job_id, owner, unix_timestamp_millis().saturating_sub(1)),
        &context,
    )
    .await
    .unwrap();

    let outcome = prune_job_batch(&test_context(storage.clone()))
        .await
        .unwrap();

    assert_eq!(outcome.pruned, 1);
    assert_eq!(count(&context, ARTIFACT_TOMBSTONE_KEYSPACE).await, 0);
    assert_eq!(count(&context, SCHEDULE_INDEX_KEYSPACE).await, 0);
}

#[tokio::test]
async fn rocrate_retention_prunes() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let job_id = JobId::from_bytes([6u8; 16]);
    let owner = UserId::new(Ulid::from_bytes([2u8; 16]), RealmId([1u8; 32]));
    let limits = RoCrateLimits {
        artifact_retention_ms: 1,
        ..RoCrateLimits::default()
    };
    let retention_ms = limits.artifact_retention_ms;
    let mut record = JobRecord::new(
        job_id,
        JobPayload::ImportRoCrate(ImportRoCrateSpec {
            auth_context: AuthContext {
                user_id: owner,
                realm_id: RealmId([1u8; 32]),
                path_restrictions: None,
                session: None,
            },
            source: ImportRoCrateSource::Upload {
                upload_id: Ulid::from_bytes([3u8; 16]),
            },
            target: ImportRoCrateTarget {
                bucket: "target".to_string(),
                prefix: "crate".to_string(),
            },
            metadata: ImportMetadataTarget {
                group_id: Ulid::from_bytes([4u8; 16]),
                path: "crate".to_string(),
                public: false,
            },
            limits,
            document_id: Ulid::from_bytes([5u8; 16]),
        }),
        owner,
        node_id(7),
        1,
        1,
        None,
    );
    record.retention_ms = retention_ms;
    insert_job(&context, &record).await.unwrap();
    let ClaimOutcome::Claimed(claimed) = aruna_runner::driver::drive(
        crate::jobs::store::job_calls::claim_job(job_id, node_id(7), 2),
        &context,
    )
    .await
    .unwrap() else {
        panic!("job must be claimed")
    };
    let token = claimed.claim.unwrap().claim_token;
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::put_job_entry(job_id, token, b"entry", &"row"),
        &context,
    )
    .await
    .unwrap();
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::transition_to_running(job_id, token, 3),
        &context,
    )
    .await
    .unwrap();
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::complete_job(
            job_id,
            token,
            JobResultPayload::ImportRoCrate(ImportRoCrateResult {
                document_id: None,
                entries_total: 1,
                imported: 1,
                unlisted: 0,
                failed: 0,
                report_digest: [0u8; 32],
            }),
            JobProgress {
                current: 1,
                total: Some(1),
                unit: "entries".to_string(),
                paused_until: None,
            },
            unix_timestamp_millis().saturating_sub(2),
        ),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(count(&context, JOB_ENTRY_KEYSPACE).await, 1);

    let outcome = prune_job_batch(&test_context(storage.clone()))
        .await
        .unwrap();
    assert_eq!(outcome.pruned, 1);
    assert_eq!(count(&context, JOB_KEYSPACE).await, 0);
    assert_eq!(count(&context, JOB_ENTRY_KEYSPACE).await, 0);
}

#[tokio::test]
async fn cleanup_holds_prune() {
    // Cleanup retries are uncapped, so a queued cleanup can outlive retention; the
    // parent carries the fence state `authorize_cleanup` reads, so it is kept.
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let job_id = JobId::from_bytes([4u8; 16]);
    let finished = unix_timestamp_millis().saturating_sub(JOB_RETENTION_MS + 1);
    insert_job(&context, &execution_record(job_id, finished))
        .await
        .unwrap();
    insert_job(&context, &cleanup_record(job_id)).await.unwrap();

    let outcome = prune_job_batch(&test_context(storage.clone()))
        .await
        .unwrap();

    assert_eq!(outcome.pruned, 0);
    assert!(!outcome.has_more, "a retained row must not re-arm at zero");
    assert!(
        read_job_record(&context, job_id, None)
            .await
            .unwrap()
            .is_some(),
        "the cleanup still needs its parent"
    );
}

#[tokio::test]
async fn held_window_moves() {
    // A full window of jobs held by their cleanups does not stop a later due job.
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let finished = unix_timestamp_millis().saturating_sub(JOB_RETENTION_MS + 10);
    for seed in 1..=4u8 {
        let job_id = JobId::from_bytes([seed; 16]);
        insert_job(&context, &execution_record(job_id, finished))
            .await
            .unwrap();
        insert_job(&context, &cleanup_record(job_id)).await.unwrap();
    }
    let eligible = JobId::from_bytes([9u8; 16]);
    insert_job(&context, &terminal_record(eligible, finished + 5))
        .await
        .unwrap();

    let prune = crate::plugins::work::PruneKeepingWork::new(1);
    let outcome = drive(prune, &context).await.unwrap();

    assert_eq!(outcome.pruned, 1, "the job after the held window is pruned");
    let gone = read_job_record(&context, eligible, None).await.unwrap();
    assert!(gone.is_none());
    let held = read_job_record(&context, JobId::from_bytes([1u8; 16]), None);
    assert!(held.await.unwrap().is_some(), "held jobs stay");
}

#[tokio::test]
async fn partial_prune_continues() {
    // A job whose staging rows fill the pass keeps the run going, also when held jobs follow.
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let finished = unix_timestamp_millis().saturating_sub(JOB_RETENTION_MS + 20);
    let large = JobId::from_bytes([9u8; 16]);
    insert_job(&context, &terminal_record(large, finished))
        .await
        .unwrap();
    let writes = (1..=6u8)
        .map(|seed| {
            let mut row = large.to_bytes().to_vec();
            row.push(seed);
            let row = ByteView::from(row);
            (STAGING_QUEUE_KEYSPACE, row, ByteView::from(Vec::new()))
        })
        .collect();
    storage
        .send_storage_effect(aruna_core::effects::StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;
    for seed in 1..=4u8 {
        let job_id = JobId::from_bytes([seed; 16]);
        insert_job(&context, &execution_record(job_id, finished + 10))
            .await
            .unwrap();
        insert_job(&context, &cleanup_record(job_id)).await.unwrap();
    }

    let prune = crate::plugins::work::PruneKeepingWork::new(1);
    let outcome = drive(prune, &context).await.unwrap();

    assert_eq!((outcome.pruned, outcome.deleted_rows), (0, 4));
    assert!(outcome.has_more, "the rest of the large job is next");
    assert_eq!(count(&context, STAGING_QUEUE_KEYSPACE).await, 2);
}

#[tokio::test]
async fn finished_cleanup_prunes() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let job_id = JobId::from_bytes([5u8; 16]);
    let finished = unix_timestamp_millis().saturating_sub(JOB_RETENTION_MS + 1);
    insert_job(&context, &execution_record(job_id, finished))
        .await
        .unwrap();
    let mut cleanup = cleanup_record(job_id);
    cleanup.state = JobState::Succeeded;
    cleanup.finished_at_ms = Some(finished);
    insert_job(&context, &cleanup).await.unwrap();

    let outcome = prune_job_batch(&test_context(storage.clone()))
        .await
        .unwrap();

    assert_eq!(outcome.pruned, 2, "parent and cleanup both expired");
    assert!(
        read_job_record(&context, job_id, None)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn restore_arms_timer() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    insert_job(
        &context,
        &terminal_record(JobId::from_bytes([3u8; 16]), unix_timestamp_millis()),
    )
    .await
    .unwrap();
    let task_handle = aruna_scheduler::TaskHandle::new();
    let mut context = context;
    context.task_handle = Some(task_handle.clone());

    drive(PruneTimerOperation::new(unix_timestamp_millis()), &context)
        .await
        .expect("timer scan");

    let Event::Task(TaskEvent::TimerScheduled { .. }) = task_handle
        .send_effect(Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::PruneJobs,
            after: Duration::from_secs(u32::MAX as u64),
        }))
        .await
    else {
        panic!("expected an armed prune timer to shorten");
    };
}
