//! Tests that a killed child process leaves jobs that the next startup re-queues and finishes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna::tasks::runner::{recover_stale_jobs, spawn_job, wait_for_terminal};
use std::env;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use crate::job_calls::insert_job;
use crate::job_calls::set_cancel_requested;
use crate::job_calls::{claim_job, read_job_record, transition_to_running};
use crate::topology::open_store;
use aruna_clock::unix_timestamp_millis;
use aruna_core::id::NodeId;
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use aruna_ops_identity::queue_backoff::RETRY_MAX_MS;
use aruna_ops_work::jobs::drain::{DrainJobsOperation, JobClassBudget};
use aruna_ops_work::jobs::store::job_calls::ClaimOutcome;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_runner::testing::test_context;
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::persistence::FjallPersistPolicy;
use ulid::Ulid;

const CHILD_MODE_ENV: &str = "ARUNA_JOB_RESTART_CHILD";
const CHILD_STORAGE_ENV: &str = "ARUNA_JOB_RESTART_STORAGE";
const MARKER_A_ENV: &str = "ARUNA_JOB_RESTART_MARKER_A";
const MARKER_B_ENV: &str = "ARUNA_JOB_RESTART_MARKER_B";
const CHILD_TEST_NAME: &str = "restart_regime::job_restart::restart_recovery_child";

fn node_id(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn owner() -> UserId {
    UserId::new(Ulid::from_bytes([2u8; 16]), RealmId([1u8; 32]))
}

fn job_a() -> JobId {
    JobId::from_bytes([0xA1; 16])
}

fn job_b() -> JobId {
    JobId::from_bytes([0xB2; 16])
}

fn probe(job_id: JobId, steps: u32, sleep_ms: u64, marker: &str) -> JobRecord {
    JobRecord::new(
        job_id,
        JobPayload::Probe {
            steps,
            step_sleep_ms: sleep_ms,
            fail_at: None,
            panic_at: None,
            cleanup_marker: Some(marker.to_string()),
        },
        owner(),
        node_id(1),
        1,
        1,
        None,
    )
}

#[tokio::test]
async fn restart_recovers_jobs() -> Result<(), Box<dyn std::error::Error>> {
    let storage_dir = tempfile::tempdir()?;
    let marker_dir = tempfile::tempdir()?;
    let marker_a = marker_dir.path().join("job-a");
    let marker_b = marker_dir.path().join("job-b");

    let output = Command::new(env::current_exe()?)
        .arg("--ignored")
        .arg("--exact")
        .arg(CHILD_TEST_NAME)
        .arg("--nocapture")
        .env(CHILD_MODE_ENV, "1")
        .env(CHILD_STORAGE_ENV, storage_dir.path())
        .env(MARKER_A_ENV, &marker_a)
        .env(MARKER_B_ENV, &marker_b)
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "job restart child failed with {}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    assert!(marker_b.exists(), "child should leave partial state behind");

    let path = storage_dir.path().to_str().unwrap();
    let storage = open_store(path, FjallPersistPolicy::default())?;
    let runtime = JobsRuntime::new();
    let context = Arc::new(DriverContext {
        storage_handle: storage.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let recovered = recover_stale_jobs(&runtime, &context).await?;
    assert_eq!(recovered, 2, "both in-flight jobs are re-queued at startup");

    drive_until_terminal(&context, &runtime).await?;

    let a = read_job_record(&context, job_a(), None).await?.unwrap();
    let b = read_job_record(&context, job_b(), None).await?.unwrap();
    assert_eq!(
        a.state,
        JobState::Succeeded,
        "normal job re-drives to success"
    );
    assert_eq!(a.attempts, 1, "the killed process counts as one attempt");
    assert_eq!(
        b.state,
        JobState::Cancelled,
        "cancel-requested job is cancelled"
    );
    assert!(!marker_b.exists(), "cleanup runs on the recovered cancel");
    Ok(())
}

async fn drive_until_terminal(
    context: &Arc<DriverContext>,
    runtime: &Arc<JobsRuntime>,
) -> Result<(), Box<dyn std::error::Error>> {
    // The killed process cost each job an attempt, so both wait for their backoff.
    let budget = JobClassBudget {
        in_process: 8,
        external: 8,
    };
    let due_ms = unix_timestamp_millis() + RETRY_MAX_MS;
    let batch = drive(DrainJobsOperation::new(node_id(1), budget, due_ms), context).await?;
    for record in batch.claimed {
        spawn_job(runtime, context.clone(), record);
    }

    let (a, b) = tokio::join!(
        wait_for_terminal(runtime, context, job_a(), Duration::from_secs(60)),
        wait_for_terminal(runtime, context, job_b(), Duration::from_secs(60)),
    );
    if a.is_none() || b.is_none() {
        return Err("jobs did not reach terminal state after restart".into());
    }
    Ok(())
}

/// Simulates a crash mid-flight: starts two jobs, flags one for cancellation, leaves
/// partial-state markers, flushes, and exits without running destructors.
#[tokio::test]
#[ignore = "spawned by restart_recovers_jobs"]
async fn restart_recovery_child() -> Result<(), Box<dyn std::error::Error>> {
    if env::var(CHILD_MODE_ENV).ok().as_deref() != Some("1") {
        return Ok(());
    }
    let storage_path = child_env(CHILD_STORAGE_ENV)?;
    let marker_a = child_env(MARKER_A_ENV)?;
    let marker_b = child_env(MARKER_B_ENV)?;

    let storage = open_store(
        storage_path.to_str().ok_or("invalid storage path")?,
        FjallPersistPolicy::SyncAll,
    )?;
    let context = test_context(storage.clone());

    seed_running(&context, probe(job_a(), 3, 0, marker_a.to_str().unwrap())).await;
    std::fs::write(&marker_a, b"partial")?;

    seed_running(
        &context,
        probe(job_b(), 100, 10, marker_b.to_str().unwrap()),
    )
    .await;
    set_cancel_requested(&context, job_b(), 2).await.unwrap();
    std::fs::write(&marker_b, b"partial")?;

    storage.sync_all().await?;
    std::process::exit(0);
}

async fn seed_running(storage: &DriverContext, record: JobRecord) {
    insert_job(storage, &record).await.unwrap();
    let claimed = claim_job(storage, record.job_id, node_id(1), 1).await;
    let Ok(ClaimOutcome::Claimed(claimed)) = claimed else {
        panic!("the job is claimed: {claimed:?}");
    };
    let token = claimed.claim.unwrap().claim_token;
    transition_to_running(storage, record.job_id, token, 1)
        .await
        .unwrap();
}

fn child_env(name: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    env::var_os(name)
        .map(PathBuf::from)
        .ok_or_else(|| format!("missing {name}").into())
}
