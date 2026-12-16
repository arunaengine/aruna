//! Lists the attempts on outside executors whose jobs the migration deletes while they may still
//! run or wait for cleanup, since no node adopts or cleans them up afterwards.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::execution::job::identity::{JobExecutionClass, JobId};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::AttemptIntent;
use fjall::{OptimisticTxDatabase, OptimisticTxKeyspace, Readable};

use super::families::Removal;
use super::{compute, jobs};
use crate::explorer::ExplorerError;

/// One line per attempt that a job of `removal` holds on an outside executor and that has not
/// finished: an execution that ran or may run there, or a cleanup of one still owed. Work that
/// ends with the node process does not count.
pub(super) fn left_behind(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    removal: &Removal,
) -> Result<Vec<String>, ExplorerError> {
    let mut left = Vec::new();
    for entry in db.read_tx().iter(keyspace) {
        let (_, value) = entry.into_inner()?;
        let Some(record) = jobs::any_record(&value) else {
            continue;
        };
        if record.state.is_terminal() {
            continue;
        }
        let external = record.execution_class == JobExecutionClass::ExternalAttempt;
        match (&record.payload, &record.attempt_intent) {
            (JobPayload::Execution(_), Some(intent)) if external => {
                // An execution of alpha.206 goes even when no removed family names it.
                let gone = removal.deletes(record.job_id) || compute::old_job(&value).is_some();
                if gone {
                    left.push(line(record.job_id, record.state.name(), intent));
                }
            }
            (
                JobPayload::TerminalCleanup {
                    for_job,
                    attempt: Some(intent),
                    ..
                },
                _,
            ) if removal.deletes(*for_job) => left.push(line(*for_job, "cleanup owed", intent)),
            _ => {}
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
         finished. Then stop the nodes and run `aruna-doctor migrate` again. To leave the \
         attempts behind instead, run it with `--abandon-attempts`.",
        left.len(),
        left.join("\n")
    ))
}

/// How an attempt of job `job_id` in `state` is listed: its executor, backend and handle, and
/// where Apptainer and Slurm keep its files.
fn line(job_id: JobId, state: &str, intent: &AttemptIntent) -> String {
    let AttemptIntent {
        executor_kind,
        backend,
        external_name,
        attempt_epoch,
        ..
    } = intent;
    let attempt = format!(
        "job {job_id} ({state}): {executor_kind} executor of backend {backend}, handle \
         {external_name}, attempt epoch {attempt_epoch}"
    );
    match executor_kind.as_str() {
        "apptainer" | "slurm" => format!(
            "{attempt}, workspace attempts/{external_name}/workspace below the backend's state \
             root"
        ),
        _ => attempt,
    }
}
