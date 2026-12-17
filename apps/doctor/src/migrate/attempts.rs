//! Lists the attempts on outside executors whose jobs the migration deletes while they may still
//! run or wait for cleanup, since no node adopts or cleans them up afterwards.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::keyspaces::{ATTEMPT_CONTROL_KEYSPACE, JOB_KEYSPACE};
use aruna_core::structs::execution::job::identity::{JobExecutionClass, JobId, JobState};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{
    AttemptControl, AttemptIntent, attempt_control_key,
};
use fjall::{OptimisticTxDatabase, Readable};

use super::families::Removal;
use super::{compute, existing, jobs};
use crate::explorer::ExplorerError;

/// The executor whose tombstone removes all of the attempt: Docker removes the container first.
/// Apptainer and Slurm leave staging folders to the cleanup, Kubernetes the Job and its volume.
const REMOVING_EXECUTOR: &str = "docker";

/// One line per attempt that a job of `removal` holds on an outside executor and that has not
/// finished: an execution that ran or may run there, or, once it settled, the cleanup it owes
/// until it succeeded or a tombstone removed the attempt. Each attempt epoch is listed once.
pub(super) fn left_behind(
    db: &OptimisticTxDatabase,
    removal: &Removal,
) -> Result<Vec<String>, ExplorerError> {
    let mut left = Vec::new();
    let mut listed = BTreeSet::new();
    let Some(keyspace) = existing(db, JOB_KEYSPACE)? else {
        return Ok(left);
    };
    for entry in db.read_tx().iter(&keyspace) {
        let (_, value) = entry.into_inner()?;
        let Some(record) = jobs::any_record(&value) else {
            continue;
        };
        let external = record.execution_class == JobExecutionClass::ExternalAttempt;
        let attempt = match (&record.payload, &record.attempt_intent) {
            // A settled execution queued its cleanup in the same write, which answers for it.
            (JobPayload::Execution(_), Some(intent)) if external && !record.is_settled() => {
                // An execution of alpha.206 goes even when no removed family names it.
                let gone = removal.deletes(record.job_id) || compute::old_job(&value).is_some();
                let state = record.state.name().to_string();
                gone.then_some((record.job_id, state, intent))
            }
            // A cleanup that failed or was cancelled is not run again and still owes the removal.
            (
                JobPayload::TerminalCleanup {
                    for_job,
                    attempt: Some(intent),
                    ..
                },
                _,
            ) if removal.deletes(*for_job) && record.state != JobState::Succeeded => {
                let removes = intent.executor_kind == REMOVING_EXECUTOR;
                if removes && tombstoned(db, *for_job, intent.attempt_epoch)? {
                    continue;
                }
                let state = match record.state.is_terminal() {
                    true => format!("cleanup {}", record.state.name()),
                    false => "cleanup owed".to_string(),
                };
                Some((*for_job, state, intent))
            }
            _ => None,
        };
        if let Some((job_id, state, intent)) = attempt
            && listed.insert((job_id, intent.attempt_epoch))
        {
            left.push(line(job_id, removal.submitted(job_id), &state, intent));
        }
    }
    Ok(left)
}

/// The refusal of a run that would leave the attempts `left` behind, with what to do instead.
pub(super) fn refusal(left: &[String]) -> ExplorerError {
    ExplorerError::Refused(format!(
        "{} job attempts on outside executors would be left without an owner: their jobs go with \
         their job families at this upgrade, and no node adopts or cleans them up afterwards. \
         Nothing was changed.\n{}\nStart the previous release again, drain the compute plane of \
         every node, let these attempts finish or cancel their jobs, and wait until their cleanup \
         finished. Then stop the nodes and run `aruna-doctor migrate` again. A cleanup that \
         failed or was cancelled does not run again: remove its attempt on the executor by hand. \
         To leave the attempts behind, run it with `--abandon-attempts`.",
        left.len(),
        left.join("\n")
    ))
}

/// Whether the attempt control row of `job_id` at `epoch` holds the tombstone a cleanup records
/// once the attempt is gone from its executor.
fn tombstoned(db: &OptimisticTxDatabase, job_id: JobId, epoch: u64) -> Result<bool, ExplorerError> {
    let Some(rows) = existing(db, ATTEMPT_CONTROL_KEYSPACE)? else {
        return Ok(false);
    };
    let Some(value) = db
        .read_tx()
        .get(&rows, attempt_control_key(job_id, epoch))?
    else {
        return Ok(false);
    };
    let control = AttemptControl::from_bytes(&value);
    Ok(control.is_ok_and(|control| control.tombstone_ref.is_some()))
}

/// How an attempt of physical job `job_id` in `state` is listed: the job it was submitted as, if
/// known, its executor, backend and handle, the Slurm job name, and where Apptainer and Slurm keep
/// its files.
fn line(job_id: JobId, submitted: Option<JobId>, state: &str, intent: &AttemptIntent) -> String {
    let AttemptIntent {
        executor_kind,
        backend,
        external_name,
        attempt_epoch,
        ..
    } = intent;
    let submitted = submitted
        .map(|job| format!(", submitted as job {job}"))
        .unwrap_or_default();
    let attempt = format!(
        "job {job_id} ({state}){submitted}: {executor_kind} executor of backend {backend}, handle \
         {external_name}, attempt epoch {attempt_epoch}"
    );
    let workspace = format!(
        "workspace attempts/{external_name}/workspace and staging folders \
         attempts/{external_name}.<generation>.tmp below the backend's state root"
    );
    match executor_kind.as_str() {
        "apptainer" => format!("{attempt}, {workspace}"),
        // Slurm names the job of each attempt epoch after the handle.
        "slurm" => {
            format!("{attempt}, Slurm job name {external_name}-e{attempt_epoch}, {workspace}")
        }
        _ => attempt,
    }
}
