//! Sets a broken-off run's tasks aside by content key and takes them over on the next start.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::{RUN_LOG_KEYSPACE, WORKFLOW_RUN_KEYSPACE, WORKFLOW_TASK_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::workflow_run::{
    RunState, StepRecord, WorkflowRunRecord, WorkflowTaskRecord, run_key, run_prefix, side_prefix,
    side_task_key, side_task_prefix, task_key, work_key,
};
use aruna_core::types::{Key, KeySpace};
use byteview::ByteView;
use std::collections::BTreeSet;
use ulid::Ulid;

use super::job_identity;
use crate::workflows::CatalogError;
use crate::workflows::runs::{
    RunTasksOperation, Writes, change_task, events, read_run, run_answer, run_row, tasks_answer,
    uncount_task,
};

/// Task rows moved per write transaction when a run starts again.
const SIDE_BATCH: usize = 256;
/// Side rows scanned at once for one canonical task key or one full side scan.
const SIDE_SCAN: usize = 256;

/// Moves every task row of a continued run out of `WORKFLOW_TASK_KEYSPACE` into side rows under
/// `RUN_LOG_KEYSPACE` in bounded write transactions, then resets the run's step counts.
#[derive(Clone, Debug, PartialEq)]
pub struct SetAsideOperation {
    run_id: Ulid,
    round: u32,
    batch: usize,
}

impl Operation for SetAsideOperation {
    type Output = WorkflowRunRecord;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        Ok(self.next_batch())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<WorkflowRunRecord>, CatalogError> {
        match result.child::<Option<WorkflowRunRecord>, CatalogError>()?? {
            Some(record) => Ok(Next::Done(record)),
            None => Ok(self.next_batch()),
        }
    }
}

impl SetAsideOperation {
    pub fn new(run_id: Ulid, round: u32) -> Self {
        Self {
            run_id,
            round,
            batch: SIDE_BATCH,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_batch(mut self, batch: usize) -> Self {
        self.batch = batch.max(1);
        self
    }

    fn next_batch(&self) -> Next<WorkflowRunRecord> {
        let batch = AsideBatchOperation::new(self.run_id, self.round, self.batch);
        Next::Call(IoCall::retry(batch, &self.run_id.to_bytes()))
    }
}

/// Takes one side row matching `task_key` in one write transaction: deletes the side row and
/// writes the task record under its new task number with the old job identity and times.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TakeSideOperation {
    run_id: Ulid,
    task_key: String,
    request: Box<WorkflowTaskRecord>,
    /// The start of the run that asks; `None` in tests of a run without a later one.
    attempt: Option<u32>,
    step: TakeStep,
}

#[derive(Clone, Debug, PartialEq)]
enum TakeStep {
    Scan,
    Read(Key),
    Write(Key, Box<WorkflowTaskRecord>),
    Delete(Box<WorkflowTaskRecord>),
}

impl Operation for TakeSideOperation {
    type Output = Option<WorkflowTaskRecord>;
    type Error = CatalogError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        self.step = TakeStep::Scan;
        Ok(Next::Call(IoCall::Page {
            space: RUN_LOG_KEYSPACE,
            prefix: side_task_prefix(self.run_id, &self.task_key),
            after: None,
            limit: SIDE_SCAN,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        match std::mem::replace(&mut self.step, TakeStep::Scan) {
            TakeStep::Scan => {
                let (rows, _) = result.page()?;
                let Some(side_key) = pick_side(rows)? else {
                    return Ok(Next::Done(None));
                };
                self.step = TakeStep::Read(side_key.clone());
                Ok(Next::Call(IoCall::Read(vec![
                    (WORKFLOW_RUN_KEYSPACE, run_key(self.run_id)),
                    (
                        WORKFLOW_TASK_KEYSPACE,
                        task_key(self.run_id, self.request.task_id),
                    ),
                    (RUN_LOG_KEYSPACE, side_key),
                    (RUN_LOG_KEYSPACE, work_key(self.run_id)),
                ])))
            }
            TakeStep::Read(side_key) => {
                let mut values = result.values()?.into_iter();
                let run = values.next().flatten().ok_or(CatalogError::NotFound)?;
                let old = values
                    .next()
                    .flatten()
                    .map(|value| WorkflowTaskRecord::from_bytes(&value))
                    .transpose()?;
                let Some(side_bytes) = values.next().flatten() else {
                    return self.first();
                };
                // A concurrent duplicate call already attached a child for this attempt.
                if old.as_ref().is_some_and(|old| {
                    old.attempt == self.request.attempt && old.child_job_id.is_some()
                }) {
                    return Ok(Next::Done(None));
                }
                let side = WorkflowTaskRecord::from_bytes(&side_bytes)?;
                let mut record = WorkflowRunRecord::from_bytes(&run)?;
                if self
                    .attempt
                    .is_some_and(|attempt| attempt < record.attempts)
                {
                    return Ok(Next::Done(None));
                }
                let merged = adopted_record(&self.request, &side, old.as_ref());
                let mut writes = Vec::new();
                change_task(&mut record, old, merged, &mut writes)?;
                writes.push(run_row(&record)?);
                if side.state == RunState::Succeeded {
                    let taken = values.next().flatten().and_then(|row| decode_work(&row));
                    writes.push(taken_row(self.run_id, taken.unwrap_or(0) + 1));
                }
                self.step = TakeStep::Write(side_key, Box::new(side));
                Ok(Next::Call(IoCall::Write(writes)))
            }
            TakeStep::Write(side_key, side) => {
                result.done()?;
                self.step = TakeStep::Delete(side);
                Ok(Next::Call(IoCall::Delete(vec![(
                    RUN_LOG_KEYSPACE,
                    side_key,
                )])))
            }
            TakeStep::Delete(side) => {
                result.done()?;
                Ok(Next::Done(Some(*side)))
            }
        }
    }
}

impl TakeSideOperation {
    pub(crate) fn new(run_id: Ulid, task_key: String, request: WorkflowTaskRecord) -> Self {
        Self {
            run_id,
            task_key,
            request: Box::new(request),
            attempt: None,
            step: TakeStep::Scan,
        }
    }

    /// Takes nothing once a later start than `attempt` began.
    pub(crate) fn of_start(mut self, attempt: u32) -> Self {
        self.attempt = Some(attempt);
        self
    }
}

/// Brings the side rows that no task took over back into the tasks of a continued run that ended
/// without success, so that people still see what its earlier starts did.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RestoreSideOperation {
    run_id: Ulid,
    /// The highest number that a task of the run has.
    highest: u64,
    step: RestoreStep,
}

#[derive(Clone, Debug, PartialEq)]
enum RestoreStep {
    Run,
    Tasks,
    Batch,
}

impl Operation for RestoreSideOperation {
    type Output = ();
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<()>, CatalogError> {
        self.step = RestoreStep::Run;
        Ok(Next::Call(read_run(self.run_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, CatalogError> {
        match self.step {
            RestoreStep::Run => {
                let lost = run_answer(result)?.is_some_and(|run| {
                    let states = [RunState::Failed, RunState::Cancelled, RunState::Unknown];
                    run.attempts > 1 && states.contains(&run.state)
                });
                if !lost {
                    return Ok(Next::Done(()));
                }
                self.step = RestoreStep::Tasks;
                let tasks = RunTasksOperation::new(self.run_id);
                Ok(Next::Call(IoCall::child(tasks)))
            }
            RestoreStep::Tasks => {
                let tasks = tasks_answer(result)?;
                let numbers = tasks.iter().map(|task| task.task_id);
                self.highest = numbers.filter(|id| given_number(*id)).max().unwrap_or(0);
                Ok(self.next_batch())
            }
            RestoreStep::Batch => match result.child::<Option<u64>, CatalogError>()?? {
                Some(highest) => {
                    self.highest = highest;
                    Ok(self.next_batch())
                }
                None => Ok(Next::Done(())),
            },
        }
    }
}

impl RestoreSideOperation {
    pub(crate) fn new(run_id: Ulid) -> Self {
        Self {
            run_id,
            highest: 0,
            step: RestoreStep::Run,
        }
    }

    fn next_batch(&mut self) -> Next<()> {
        self.step = RestoreStep::Batch;
        let batch = RestoreBatchOperation {
            run_id: self.run_id,
            highest: self.highest,
            step: BackStep::Page,
        };
        Next::Call(IoCall::retry(batch, &self.run_id.to_bytes()))
    }
}

/// Whether the engine gave this number; one from [`named_task`] has the high bit.
fn given_number(task_id: u64) -> bool {
    task_id < 1 << 63
}

/// Restores one page of side rows in a single write transaction. Answers the highest number then,
/// or `None` when no row is left.
#[derive(Clone, Debug, PartialEq)]
struct RestoreBatchOperation {
    run_id: Ulid,
    highest: u64,
    step: BackStep,
}

#[derive(Clone, Debug, PartialEq)]
enum BackStep {
    Page,
    Read(Vec<(Key, WorkflowTaskRecord)>),
    Write(Vec<(KeySpace, Key)>),
    Delete,
}

impl Operation for RestoreBatchOperation {
    type Output = Option<u64>;
    type Error = CatalogError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        self.step = BackStep::Page;
        Ok(Next::Call(IoCall::Page {
            space: RUN_LOG_KEYSPACE,
            prefix: side_prefix(self.run_id),
            after: None,
            limit: SIDE_BATCH,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        match std::mem::replace(&mut self.step, BackStep::Page) {
            BackStep::Page => {
                let (rows, _) = result.page()?;
                if rows.is_empty() {
                    return Ok(Next::Done(None));
                }
                let mut reads = vec![(WORKFLOW_RUN_KEYSPACE, run_key(self.run_id))];
                let mut tasks = Vec::with_capacity(rows.len());
                for (key, value) in rows {
                    let task = WorkflowTaskRecord::from_bytes(&value)?;
                    reads.push((WORKFLOW_TASK_KEYSPACE, task_key(self.run_id, task.task_id)));
                    tasks.push((key, task));
                }
                // The numbers for tasks whose own one is taken, one for each.
                let new = (1..=tasks.len() as u64).map(|step| self.highest + step);
                reads.extend(new.map(|id| (WORKFLOW_TASK_KEYSPACE, task_key(self.run_id, id))));
                self.step = BackStep::Read(tasks);
                Ok(Next::Call(IoCall::Read(reads)))
            }
            BackStep::Read(tasks) => {
                let mut values = result.values()?.into_iter();
                let run = values.next().flatten().ok_or(CatalogError::NotFound)?;
                let own: Vec<_> = values.by_ref().take(tasks.len()).collect();
                // Another restore of the run gave numbers since: look further up.
                if let Some(taken) = values.collect::<Vec<_>>().iter().rposition(Option::is_some) {
                    self.highest += taken as u64 + 1;
                    return self.first();
                }
                let mut record = WorkflowRunRecord::from_bytes(&run)?;
                let (mut writes, mut deletes) = (Vec::new(), Vec::with_capacity(tasks.len()));
                let mut new = self.highest + 1..;
                let mut used = BTreeSet::new();
                for ((key, mut task), row) in tasks.into_iter().zip(own) {
                    deletes.push((RUN_LOG_KEYSPACE, key));
                    if row.is_some() || used.contains(&task.task_id) {
                        let free = new.find(|id| !used.contains(id));
                        task.task_id = free.ok_or(CatalogError::NotFound)?;
                    }
                    used.insert(task.task_id);
                    if given_number(task.task_id) {
                        self.highest = self.highest.max(task.task_id);
                    }
                    // The end of the run stopped the job; of a run without a verdict nobody knows.
                    if record.state != RunState::Unknown && !task.state.is_terminal() {
                        task.state = RunState::Cancelled;
                        task.finished_at_ms = record.finished_at_ms;
                    }
                    change_task(&mut record, None, task, &mut writes)?;
                }
                writes.push(run_row(&record)?);
                self.step = BackStep::Write(deletes);
                Ok(Next::Call(IoCall::Write(writes)))
            }
            BackStep::Write(deletes) => {
                result.done()?;
                self.step = BackStep::Delete;
                Ok(Next::Call(IoCall::Delete(deletes)))
            }
            BackStep::Delete => {
                result.done()?;
                Ok(Next::Done(Some(self.highest)))
            }
        }
    }
}

/// Moves one bounded page of task rows into side rows in a single write transaction.
#[derive(Clone, Debug, PartialEq)]
struct AsideBatchOperation {
    run_id: Ulid,
    round: u32,
    limit: usize,
    step: BatchStep,
}

/// One page of tasks that leave the current start, and whether no other follows.
#[derive(Clone, Debug, Default, PartialEq)]
struct AsidePage {
    tasks: Vec<WorkflowTaskRecord>,
    writes: Writes,
    deletes: Vec<(KeySpace, Key)>,
    last: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum BatchStep {
    Page,
    Run(Box<AsidePage>),
    Write(Vec<(KeySpace, Key)>, Option<Box<WorkflowRunRecord>>),
    Delete(Option<Box<WorkflowRunRecord>>),
}

impl Operation for AsideBatchOperation {
    type Output = Option<WorkflowRunRecord>;
    type Error = CatalogError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        self.step = BatchStep::Page;
        Ok(Next::Call(IoCall::Page {
            space: WORKFLOW_TASK_KEYSPACE,
            prefix: run_prefix(self.run_id),
            after: None,
            limit: self.limit,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        match std::mem::replace(&mut self.step, BatchStep::Page) {
            BatchStep::Page => {
                let (rows, next) = result.page()?;
                let mut page = AsidePage {
                    last: next.is_none(),
                    ..AsidePage::default()
                };
                for (key, value) in rows {
                    page.deletes.push((WORKFLOW_TASK_KEYSPACE, key));
                    let task = WorkflowTaskRecord::from_bytes(&value)?;
                    if let Some(side) = side_key_for(self.run_id, self.round, &task) {
                        page.writes.push((RUN_LOG_KEYSPACE, side, value));
                    }
                    page.tasks.push(task);
                }
                self.step = BatchStep::Run(Box::new(page));
                Ok(Next::Call(read_run(self.run_id)))
            }
            BatchStep::Run(page) => {
                let mut record = run_answer(result)?.ok_or(CatalogError::NotFound)?;
                let AsidePage {
                    tasks,
                    mut writes,
                    deletes,
                    last,
                } = *page;
                if !last {
                    // A break before the last page leaves counts that fit the rows still there.
                    for task in &tasks {
                        uncount_task(&mut record, task);
                    }
                    writes.push(run_row(&record)?);
                    return self.emit(writes, deletes, None);
                }
                writes.push(taken_row(self.run_id, 0));
                if !record.steps.is_empty() {
                    for step in std::mem::take(&mut record.steps) {
                        let step = StepRecord {
                            step: step.step,
                            ..StepRecord::default()
                        };
                        let payload = events::step_json(self.run_id, &step);
                        events::push(&mut record, "step", payload, &mut writes)?;
                    }
                    writes.push(run_row(&record)?);
                }
                self.emit(writes, deletes, Some(Box::new(record)))
            }
            BatchStep::Write(deletes, record) => {
                result.done()?;
                self.finish_deletes(deletes, record)
            }
            BatchStep::Delete(record) => {
                result.done()?;
                Ok(Next::Done(record.map(|record| *record)))
            }
        }
    }
}

impl AsideBatchOperation {
    fn new(run_id: Ulid, round: u32, limit: usize) -> Self {
        Self {
            run_id,
            round,
            limit,
            step: BatchStep::Page,
        }
    }

    fn emit(
        &mut self,
        writes: Writes,
        deletes: Vec<(KeySpace, Key)>,
        record: Option<Box<WorkflowRunRecord>>,
    ) -> Result<Next<Option<WorkflowRunRecord>>, CatalogError> {
        if writes.is_empty() {
            return self.finish_deletes(deletes, record);
        }
        self.step = BatchStep::Write(deletes, record);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn finish_deletes(
        &mut self,
        deletes: Vec<(KeySpace, Key)>,
        record: Option<Box<WorkflowRunRecord>>,
    ) -> Result<Next<Option<WorkflowRunRecord>>, CatalogError> {
        if deletes.is_empty() {
            return Ok(Next::Done(record.map(|record| *record)));
        }
        self.step = BatchStep::Delete(record);
        Ok(Next::Call(IoCall::Delete(deletes)))
    }
}

fn taken_row(run_id: Ulid, taken: u64) -> (KeySpace, Key, ByteView) {
    let row = ByteView::from(taken.to_be_bytes().to_vec());
    (RUN_LOG_KEYSPACE, work_key(run_id), row)
}

/// The count that a row under `work_key` holds.
pub(crate) fn decode_work(bytes: &[u8]) -> Option<u64> {
    let raw: [u8; 8] = bytes.try_into().ok()?;
    Some(u64::from_be_bytes(raw))
}

/// Side key for a task row being moved out, or `None` when the row is dropped. A row that no task
/// may take over, but that may have a job which still runs, has an empty task key: it is stopped.
fn side_key_for(run_id: Ulid, round: u32, task: &WorkflowTaskRecord) -> Option<Key> {
    use RunState::{Cancelled, Cancelling, Planning, Queued, Running, Succeeded, Unknown};
    let (key, job) = job_identity(&task.task_key);
    let usable = match task.child_job_id {
        Some(_) => matches!(task.state, Queued | Planning | Running | Succeeded),
        None => task.state == Queued,
    };
    if job.is_some() && !key.is_empty() && usable {
        return Some(side_task_key(run_id, key, round, task.task_id));
    }
    let running = [Queued, Planning, Running, Cancelling, Cancelled, Unknown].contains(&task.state);
    let named = task.child_job_id.is_some() || job.is_some();
    (named && running).then(|| side_task_key(run_id, "", round, task.task_id))
}

/// Picks the best side row among candidates for one task key: finished, then active, then queued.
fn pick_side(rows: Vec<(Key, ByteView)>) -> Result<Option<Key>, CatalogError> {
    let mut best: Option<(u8, Key)> = None;
    for (key, value) in rows {
        let task = WorkflowTaskRecord::from_bytes(&value)?;
        let rank = match (task.child_job_id.is_some(), task.state) {
            (true, RunState::Succeeded) => 3,
            (true, _) => 2,
            (false, _) => 1,
        };
        if best.as_ref().is_none_or(|(score, _)| rank > *score) {
            best = Some((rank, key));
        }
    }
    Ok(best.map(|(_, key)| key))
}

/// Builds the new task record for a taken-over side row under the new task number.
fn adopted_record(
    request: &WorkflowTaskRecord,
    side: &WorkflowTaskRecord,
    old: Option<&WorkflowTaskRecord>,
) -> WorkflowTaskRecord {
    let mut task = request.clone();
    task.task_key.clone_from(&side.task_key);
    if old.is_some_and(|old| !old.name.is_empty()) {
        task.name.clear();
    } else if let Some(job) = job_identity(&side.task_key).1 {
        task.name = job.to_owned();
    }
    task.state = side.state;
    task.child_job_id = side.child_job_id;
    task.node_id = side.node_id;
    task.mode.clone_from(&side.mode);
    task.staged_bytes = side.staged_bytes;
    task.started_at_ms = side.started_at_ms;
    task.finished_at_ms = side.finished_at_ms;
    task.exit_code = side.exit_code;
    task.outputs.clone_from(&side.outputs);
    task.stdout_tail.clone_from(&side.stdout_tail);
    task.stderr_tail.clone_from(&side.stderr_tail);
    task
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflows::runs::tests::{changed_task, sample_run};

    // Two restores of one run may meet, so a new number is looked up before it is given.
    #[test]
    fn taken_number_skipped() {
        let run = sample_run();
        let row = Some(run.to_bytes().unwrap().into());
        let side = changed_task(&run, RunState::Succeeded);
        let page = || IoResult::Page {
            rows: vec![(Vec::new().into(), side.to_bytes().unwrap().into())],
            next: None,
        };
        let taken = || Some(Vec::new().into());
        let mut batch = RestoreBatchOperation {
            run_id: run.run_id,
            highest: 8,
            step: BackStep::Page,
        };
        let first = batch.first().unwrap();
        batch.next(page()).unwrap();
        let read = IoResult::Values(vec![row.clone(), taken(), taken()]);
        assert_eq!(batch.next(read), Ok(first));
        batch.next(page()).unwrap();
        let read = IoResult::Values(vec![row, taken(), None]);
        let Ok(Next::Call(IoCall::Write(writes))) = batch.next(read) else {
            panic!("expected the restored task");
        };
        let key = task_key(run.run_id, 10);
        assert!(writes.iter().any(|(_, written, _)| *written == key));
    }
}
