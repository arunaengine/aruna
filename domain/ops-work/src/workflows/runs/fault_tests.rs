//! Tries every storage fault inside starting, cancelling and finishing a workflow run, and lets
//! the node work the run's job off afterwards.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;

use aruna_core::keyspaces::{
    ACTIVE_USER_KEYSPACE, JOB_KEYSPACE, RUN_EVENT_KEYSPACE, RUN_IDEMPOTENCY_KEYSPACE,
    SCHEDULE_INDEX_KEYSPACE, WORKFLOW_KEYSPACE,
};
use aruna_core::structs::execution::job::identity::{
    DUE_INDEX_PREFIX, EXTERNAL_DUE_PREFIX, JobState, LEASE_INDEX_PREFIX, PRUNE_INDEX_PREFIX,
};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::execution::workflow_run::{RunState, WorkflowRunRecord, WorkflowRunSpec};
use aruna_core::time::unix_timestamp_millis;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::test_context;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use serde_json::json;
use ulid::Ulid;

use super::admit::ReconcileRunOperation;
use super::cancel::CancelRunOperation;
use super::reads::{ListRunsOperation, RunFilter, RunSnapshotOperation};
use super::recover::UnattachedRunsOperation;
use super::run::{
    FinishRunOperation, PrepareRunOperation, claim_digest, ended_outcome, prepared_outcome,
};
use super::tests::Runs;
use crate::jobs::drain::{DrainJobsOperation, JobClassBudget};
use crate::jobs::runtime_steps::{
    LeasePageOperation, RecoverJobOperation, SettleRunOperation, TerminalWrite,
    TerminalWriteOperation,
};
use crate::jobs::store::job_calls::transition_to_running;
use crate::workflows::CatalogError;
use crate::workflows::tests::fixture_over;

const KEY: &str = "one-key";
/// Longer than any wait between two attempts of a job.
const RETRY_MS: u64 = 24 * 60 * 60 * 1000;
/// Attempts after which a run's job that still waits never ends.
const ATTEMPTS: u64 = 5;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    /// Starts a run, which the node then runs to its end.
    Start(Option<&'static str>),
    /// Cancels a run whose job waits in the queue.
    Cancel,
    /// Records the end the coordinator reported and settles the job.
    Finish,
}

/// The runs of the seeded store under `context`.
fn over(context: &DriverContext) -> Runs {
    let stored = MemoryStorage::rows(&context.storage_handle);
    let workflow = stored.keys().find(|(space, _)| *space == WORKFLOW_KEYSPACE);
    let mut runs = Runs::over(fixture_over(context.clone()));
    runs.workflow_id = Ulid::from_bytes(workflow.unwrap().1.as_ref().try_into().unwrap());
    runs
}

fn count(context: &DriverContext, space: &str) -> usize {
    let rows = MemoryStorage::rows(&context.storage_handle);
    rows.keys().filter(|(stored, _)| *stored == space).count()
}

fn jobs(context: &DriverContext) -> Vec<JobRecord> {
    let rows = MemoryStorage::rows(&context.storage_handle);
    (rows.iter())
        .filter(|((space, _), _)| *space == JOB_KEYSPACE)
        .map(|(_, value)| JobRecord::from_bytes(value).unwrap())
        .collect()
}

fn run_spec(job: &JobRecord) -> &WorkflowRunSpec {
    match &job.payload {
        JobPayload::WorkflowRun(spec) => spec,
        other => panic!("only run jobs are queued, not {other:?}"),
    }
}

async fn listed(runs: &Runs) -> Vec<WorkflowRunRecord> {
    let filter = RunFilter::default();
    let list = ListRunsOperation::new(&runs.fixture.alice, filter, None, 10);
    drive(list, &runs.fixture.context).await.unwrap().items
}

/// The run jobs the queue hands out at `now_ms`.
async fn claim(runs: &Runs, now_ms: u64) -> Vec<JobRecord> {
    let budget = JobClassBudget {
        in_process: 4,
        external: 4,
    };
    let drain = DrainJobsOperation::new(runs.fixture.node, budget, now_ms);
    drive(drain, &runs.fixture.context).await.unwrap().claimed
}

/// Records the success of a claimed job's run and settles the job, as its session does.
async fn finish(runs: &Runs, job: &JobRecord) -> Result<(), String> {
    let (spec, context) = (run_spec(job), &runs.fixture.context);
    let read = RunSnapshotOperation::new(&runs.fixture.alice, spec.run_id);
    let run = drive(read, context).await;
    let run = run.map_err(|error| error.to_string())?.record;
    let finish = FinishRunOperation::new(&run, RunState::Succeeded, None);
    let ended = drive(finish, context).await;
    let ended = ended.map_err(|error| error.to_string())?;
    settle(runs, job, ended_outcome(spec.run_id, ended.state, None)).await
}

async fn settle(
    runs: &Runs,
    job: &JobRecord,
    outcome: aruna_core::jobs::JobRunOutcome,
) -> Result<(), String> {
    let token = job.claim.as_ref().unwrap().claim_token;
    let progress = (job.progress.clone(), false);
    let now_ms = unix_timestamp_millis();
    let settle = SettleRunOperation::new((job.job_id, token), outcome, progress, now_ms);
    let settled = drive(settle, &runs.fixture.context).await;
    settled.map(|_| ()).map_err(|error| error.to_string())
}

/// Starts a claimed job and prepares its run; a run that is over settles its job at once.
async fn prepare(runs: &Runs, job: &JobRecord) -> bool {
    let context = &runs.fixture.context;
    let token = job.claim.as_ref().unwrap().claim_token;
    let now_ms = unix_timestamp_millis();
    if job.cancel_requested {
        let cancel = TerminalWrite::Cancel;
        let write = TerminalWriteOperation::new(job.job_id, token, cancel, now_ms);
        drive(write, context).await.unwrap();
        let run = CancelRunOperation::for_job(job).unwrap();
        match drive(run, context).await {
            Ok(_) | Err(CatalogError::Conflict(_) | CatalogError::NotFound) => return false,
            Err(error) => panic!("the run of a cancelled job stays: {error}"),
        }
    }
    let running = transition_to_running(job.job_id, token, now_ms);
    drive(running, context).await.unwrap();
    let spec = run_spec(job);
    let prepare = PrepareRunOperation::new(spec, runs.fixture.node, claim_digest(token));
    match prepared_outcome(spec.run_id, drive(prepare, context).await.unwrap()) {
        Ok(_) => true,
        Err(outcome) => {
            settle(runs, job, outcome).await.unwrap();
            false
        }
    }
}

impl Scenario for Change {
    async fn context(&self, storage: StorageHandle, _files: &Path) -> DriverContext {
        Runs::over(fixture_over(test_context(storage)))
            .fixture
            .context
    }

    async fn seed(&self, context: &DriverContext) {
        let mut runs = Runs::over(fixture_over(context.clone()));
        runs.fixture.seed().await;
        runs.seed().await;
        if !matches!(self, Change::Start(_)) {
            runs.started().await;
        }
        if *self == Change::Finish {
            let claimed = claim(&runs, unix_timestamp_millis()).await;
            assert!(prepare(&runs, &claimed[0]).await);
        }
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let runs = over(context);
        match self {
            Change::Start(key) => {
                let request = runs.request(*key, json!({"message": "Hola"}));
                let started = runs.start(&runs.fixture.alice, request).await;
                started.map(|_| ()).map_err(|error| error.to_string())
            }
            Change::Cancel => {
                let run_id = run_spec(&jobs(context)[0]).run_id;
                let cancel = CancelRunOperation::new(&runs.fixture.alice, run_id, runs.serving());
                let cancelled = drive(cancel, context).await;
                cancelled.map(|_| ()).map_err(|error| error.to_string())
            }
            Change::Finish => finish(&runs, &jobs(context)[0]).await,
        }
    }

    /// Takes the leases back, queues the runs without a job, finishes the cancels a stop broke
    /// off and runs every job to its end.
    async fn recover(&self, context: &DriverContext) {
        let (runs, now_ms) = (over(context), unix_timestamp_millis());
        let (leased, _) = drive(LeasePageOperation::new(None), context).await.unwrap();
        for job_id in leased {
            let recover = RecoverJobOperation::new(job_id, now_ms);
            drive(recover, context).await.unwrap();
        }
        let page = UnattachedRunsOperation::new(runs.fixture.node, u64::MAX, None);
        let (waiting, _) = drive(page, context).await.unwrap();
        for (run_id, cancelling) in waiting {
            if let Some(job_id) = cancelling {
                let cancel = CancelRunOperation::resume(run_id, job_id, runs.serving());
                drive(cancel, context).await.unwrap();
                continue;
            }
            let reconcile = ReconcileRunOperation::new(run_id, runs.serving(), false, None);
            drive(reconcile.keeping(), context).await.unwrap();
        }
        for attempt in 1..=ATTEMPTS {
            for job in claim(&runs, now_ms + attempt * RETRY_MS).await {
                let ended = (listed(&runs).await.iter()).any(|run| run.state.is_terminal());
                if prepare(&runs, &job).await {
                    assert!(!ended, "a run that ended starts again");
                    finish(&runs, &job).await.unwrap();
                }
            }
        }
    }

    async fn check(
        &self,
        context: &DriverContext,
        _files: &Path,
        acknowledged: bool,
    ) -> Vec<String> {
        let mut problems = Vec::new();
        let runs = over(context);
        let (found, jobs) = (listed(&runs).await, jobs(context));
        // Only a start may leave nothing behind; the other changes get a stored run and its job.
        let stored = acknowledged || !matches!(self, Change::Start(_));
        if found.len() > 1 || jobs.len() > found.len() || (stored && jobs.is_empty()) {
            problems.push(format!("{} runs with {} jobs", found.len(), jobs.len()));
        }
        // An ended job is only scheduled for its removal after the retention.
        let scheduled = |prefix: &[u8]| {
            let rows = MemoryStorage::rows(&context.storage_handle).into_keys();
            rows.filter(|(space, key)| *space == SCHEDULE_INDEX_KEYSPACE && key.starts_with(prefix))
                .count()
        };
        let live = [DUE_INDEX_PREFIX, EXTERNAL_DUE_PREFIX, LEASE_INDEX_PREFIX];
        let live: usize = live.into_iter().map(scheduled).sum();
        let (ended, active) = (
            scheduled(PRUNE_INDEX_PREFIX),
            count(context, ACTIVE_USER_KEYSPACE),
        );
        if (live, ended, active) != (0, jobs.len(), 0) {
            problems.push(format!(
                "{live} jobs are due or leased, {ended} expire, {active} hold a slot"
            ));
        }
        let open = context.storage_handle.pending_transactions();
        if open > 0 {
            problems.push(format!("{open} transactions stay open"));
        }
        let ends = match self {
            Change::Cancel => RunState::Cancelled,
            _ => RunState::Succeeded,
        };
        for run in &found {
            let job = jobs
                .iter()
                .find(|job| Some(job.job_id) == run.parent_job_id);
            let job = job.map(|job| job.state);
            let matches = match run.state {
                RunState::Succeeded => job == Some(JobState::Succeeded),
                RunState::Cancelled => job == Some(JobState::Cancelled),
                // A lost answer leaves the job without the link of its run; it then fails as well.
                RunState::Failed => (jobs.iter())
                    .all(|job| job.state == JobState::Failed && run_spec(job).run_id == run.run_id),
                _ => false,
            };
            if !matches || (acknowledged && run.state != ends) {
                problems.push(format!("the run ends {:?}, its job {job:?}", run.state));
            }
            if count(context, RUN_EVENT_KEYSPACE) as u64 != run.last_event_seq {
                problems.push(format!(
                    "not every event up to {} is stored",
                    run.last_event_seq
                ));
            }
        }

        // The client asks again under its key and gets the one run.
        if let Change::Start(key) = self {
            let keyed = if key.is_some() { found.len() } else { 0 };
            if count(context, RUN_IDEMPOTENCY_KEYSPACE) != keyed {
                problems.push("the key does not match the run".to_string());
            }
        }
        if let Change::Start(Some(key)) = self {
            let request = runs.request(Some(key), json!({"message": "Hola"}));
            match runs.start(&runs.fixture.alice, request).await {
                Ok(again) => {
                    let known = found.first().map(|run| run.run_id);
                    if known.is_some_and(|run_id| run_id != again.record.run_id)
                        || again.created == known.is_some()
                    {
                        problems.push("the repeated key starts another run".to_string());
                    }
                }
                Err(error) => problems.push(format!("the repeated key is refused: {error}")),
            }
        }
        problems
    }
}

#[tokio::test]
async fn starting_survives_faults() {
    assert_sound(&Change::Start(None)).await;
}

#[tokio::test]
async fn keyed_start_survives() {
    assert_sound(&Change::Start(Some(KEY))).await;
}

#[tokio::test]
async fn cancelling_survives_faults() {
    assert_sound(&Change::Cancel).await;
}

#[tokio::test]
async fn finishing_survives_faults() {
    assert_sound(&Change::Finish).await;
}
