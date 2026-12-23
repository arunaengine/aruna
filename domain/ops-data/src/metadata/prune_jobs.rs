//! Reads the due graph prune jobs and settles finished ones, one job per graph under its key.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::calls::{IoError, IoResult, Next};
use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::PRUNE_JOB_KEYSPACE;
use aruna_core::metadata::GraphPruneRecord;
use aruna_core::operation::Operation;
use aruna_core::rows::{PrefixPages, SettleRowsOperation, SettledRow};
use aruna_core::storage_entries::{graph_prune_entry, graph_prune_key};
use aruna_core::types::{Key, KeySpace, Value};

use aruna_ops_identity::queue_backoff::{min_due_at, retry_delay_ms};

const PRUNE_PAGE: usize = 512;

/// The due jobs in due order with their keys, whether more may be due, and the next due time.
#[derive(Debug, PartialEq)]
pub struct DuePrune {
    pub jobs: Vec<(Vec<u8>, GraphPruneRecord)>,
    pub has_more_due: bool,
    pub next_due_ms: Option<u64>,
}

#[derive(Debug, PartialEq)]
enum Step {
    Scan,
    /// Waits for the child that repairs the rows still stored as the scan read them.
    Repair,
}

/// Reads every prune job, keeps the preferred job of each graph under its canonical key and
/// deletes malformed rows and the other jobs of a graph, then answers the jobs due at `now_ms`.
/// At `limit` due jobs it stops and reports that more may be due.
#[derive(Debug, PartialEq)]
pub struct DuePruneOperation {
    now_ms: u64,
    limit: usize,
    pages: PrefixPages,
    rows: Vec<(Vec<u8>, GraphPruneRecord, Value)>,
    /// The rows to delete or move to their canonical key.
    repairs: Vec<SettledRow>,
    step: Step,
    due: Option<DuePrune>,
}

type DueTurn = Result<Next<DuePrune>, IoError>;

impl DuePruneOperation {
    pub fn new(now_ms: u64, limit: usize) -> Self {
        Self {
            now_ms,
            limit,
            pages: PrefixPages::new(PRUNE_JOB_KEYSPACE, Key::from(Vec::new()), PRUNE_PAGE),
            rows: Vec::new(),
            repairs: Vec::new(),
            step: Step::Scan,
            due: None,
        }
    }

    fn scanned(&mut self, result: IoResult) -> DueTurn {
        for (key, value) in self.pages.take(result)? {
            match postcard::from_bytes::<GraphPruneRecord>(&value) {
                Ok(job) => self.rows.push((key.to_vec(), job, value)),
                Err(_) => self.repairs.push(repair(&key, value, None)),
            }
        }
        if !self.pages.done() {
            return Ok(Next::Call(self.pages.call()));
        }
        let due = self.plan()?;
        if self.repairs.is_empty() {
            return Ok(Next::Done(due));
        }
        self.due = Some(due);
        self.step = Step::Repair;
        let repairs = SettleRowsOperation::new(std::mem::take(&mut self.repairs));
        Ok(Next::Call(repairs.into_call()))
    }

    /// Collects the repairs and answers the due jobs.
    fn plan(&mut self) -> Result<DuePrune, IoError> {
        let rows = std::mem::take(&mut self.rows);
        let mut preferred: BTreeMap<&str, usize> = BTreeMap::new();
        for (index, (_, job, _)) in rows.iter().enumerate() {
            let current = preferred.entry(job.graph_iri.as_str()).or_insert(index);
            if preferred_job(job, &rows[*current].1) {
                *current = index;
            }
        }
        let kept: BTreeSet<usize> = preferred.into_values().collect();
        let mut jobs = Vec::new();
        for (index, (key, job, seen)) in rows.into_iter().enumerate() {
            let canonical = graph_prune_key(&job).to_vec();
            if !kept.contains(&index) {
                self.repairs.push(repair(&key, seen, None));
                continue;
            }
            if key != canonical {
                let entry = graph_prune_entry(&job).map_err(|e| IoError::Codec(e.to_string()))?;
                self.repairs.push(repair(&key, seen, Some(entry)));
            }
            jobs.push((canonical, job));
        }
        jobs.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(self.due_jobs(jobs))
    }

    fn due_jobs(&self, jobs: Vec<(Vec<u8>, GraphPruneRecord)>) -> DuePrune {
        let mut due = Vec::new();
        let mut next_due_ms = None;
        for (key, job) in jobs {
            if job.due_at_ms > self.now_ms {
                next_due_ms = min_due_at(next_due_ms, job.due_at_ms);
                continue;
            }
            due.push((key, job));
            if due.len() >= self.limit {
                return DuePrune {
                    jobs: due,
                    has_more_due: true,
                    next_due_ms,
                };
            }
        }
        DuePrune {
            jobs: due,
            has_more_due: false,
            next_due_ms,
        }
    }
}

/// Whether `candidate` replaces `current` as the job of its graph: more attempts, then later.
fn preferred_job(candidate: &GraphPruneRecord, current: &GraphPruneRecord) -> bool {
    (candidate.attempts, candidate.due_at_ms) > (current.attempts, current.due_at_ms)
}

impl Operation for DuePruneOperation {
    type Output = DuePrune;
    type Error = IoError;

    fn first(&mut self) -> DueTurn {
        Ok(Next::Call(self.pages.call()))
    }

    fn next(&mut self, result: IoResult) -> DueTurn {
        match self.step {
            Step::Scan => self.scanned(result),
            Step::Repair => {
                result.child::<(), IoError>()??;
                let unfinished = IoError::Unfinished;
                Ok(Next::Done(self.due.take().ok_or(unfinished)?))
            }
        }
    }
}

/// How a due job read under `key` settles: it moves to its next attempt after `error`, or its row
/// goes without one. A row written again during the prune stays.
pub fn settled_prune(
    key: &[u8],
    job: &GraphPruneRecord,
    error: Option<&str>,
    now_ms: u64,
) -> Result<SettledRow, ConversionError> {
    let attempts = job.attempts.saturating_add(1);
    let next = error.map(|error| GraphPruneRecord {
        graph_iri: job.graph_iri.clone(),
        due_at_ms: now_ms.saturating_add(retry_delay_ms(attempts)),
        attempts,
        last_error: Some(error.to_string()),
    });
    let (space, _, seen) = graph_prune_entry(job)?;
    Ok(SettledRow {
        space,
        key: Key::from(key.to_vec()),
        seen,
        write: next.as_ref().map(graph_prune_entry).transpose()?,
    })
}

/// The removal of a scanned row, or its move to the entry `write`.
fn repair(key: &[u8], seen: Value, write: Option<(KeySpace, Key, Value)>) -> SettledRow {
    SettledRow {
        space: PRUNE_JOB_KEYSPACE,
        key: Key::from(key.to_vec()),
        seen,
        write,
    }
}

#[cfg(test)]
mod call_tests {
    use super::*;
    use aruna_core::calls::{ChildOutcome, IoCall};
    use aruna_runner::testing::{RowChanges, child_changes};

    const NOW_MS: u64 = 1_000_000;

    fn job(graph_iri: &str, due_at_ms: u64, attempts: u32) -> GraphPruneRecord {
        GraphPruneRecord {
            graph_iri: graph_iri.to_string(),
            due_at_ms,
            attempts,
            last_error: None,
        }
    }

    fn canonical(job: &GraphPruneRecord) -> (Key, Value) {
        let (_, key, value) = graph_prune_entry(job).unwrap();
        (key, value)
    }

    fn misplaced(key: u8, job: &GraphPruneRecord) -> (Key, Value) {
        (vec![key].into(), postcard::to_allocvec(job).unwrap().into())
    }

    fn row_key(key: &[u8]) -> (KeySpace, Key) {
        (PRUNE_JOB_KEYSPACE, Key::from(key.to_vec()))
    }

    type Scanned = (Vec<(KeySpace, Key, Value)>, Vec<(KeySpace, Key)>, DuePrune);

    /// Scans `rows` as one page and returns the repair writes, deletes and the outcome.
    fn scan(rows: Vec<(Key, Value)>, limit: usize) -> Scanned {
        let stored: BTreeMap<_, _> = rows.iter().cloned().collect();
        let scanned = || {
            let mut operation = DuePruneOperation::new(NOW_MS, limit);
            operation.first().unwrap();
            let rows = rows.clone();
            let turn = operation.next(IoResult::Page { rows, next: None });
            (operation, turn.unwrap())
        };
        let (mut operation, repair) = match scanned() {
            (_, Next::Done(due)) => return (Vec::new(), Vec::new(), due),
            (operation, Next::Call(repair)) => (operation, repair),
            (_, other) => panic!("expected the repairs, got {other:?}"),
        };
        let changes = child_changes(repair, |key| stored.get(key).cloned());
        // A row written again since the scan keeps its newer job.
        if let (_, Next::Call(repair)) = scanned() {
            let newer = child_changes(repair, |_| Some(Value::from(vec![9])));
            assert_eq!(newer, RowChanges::default());
        }
        let repaired = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(())));
        let Ok(Next::Done(due)) = operation.next(repaired) else {
            panic!("expected the due jobs");
        };
        (changes.writes, changes.deletes, due)
    }

    #[test]
    fn pages_whole_queue() {
        let mut operation = DuePruneOperation::new(NOW_MS, 8);
        let first = PrefixPages::new(PRUNE_JOB_KEYSPACE, Key::from(Vec::new()), PRUNE_PAGE);
        assert_eq!(operation.first(), Ok(Next::Call(first.call())));
        let more = IoResult::Page {
            rows: vec![canonical(&job("urn:a", 1, 0))],
            next: Some(Key::from(vec![9])),
        };
        let Ok(Next::Call(IoCall::Page { after, .. })) = operation.next(more) else {
            panic!("expected the next page");
        };
        assert_eq!(after, Some(Key::from(vec![9])));
    }

    #[test]
    fn repairs_future_misplaced() {
        // A misplaced future job moves to its key; the due job is answered.
        let future = job("urn:future", NOW_MS + 60_000, 0);
        let due = job("urn:due", 1, 0);
        let (writes, deletes, outcome) = scan(vec![misplaced(0, &future), canonical(&due)], 8);
        assert_eq!(writes, vec![graph_prune_entry(&future).unwrap()]);
        assert_eq!(deletes, vec![row_key(&[0])]);
        let due_key = graph_prune_key(&due).to_vec();
        assert_eq!(outcome.jobs, vec![(due_key, due)]);
        assert!(!outcome.has_more_due);
        assert_eq!(outcome.next_due_ms, Some(future.due_at_ms));
    }

    #[test]
    fn due_misplaced_answered() {
        let future = job("urn:future", NOW_MS + 60_000, 0);
        let due = job("urn:due", 1, 0);
        let (writes, deletes, outcome) = scan(vec![canonical(&future), misplaced(255, &due)], 8);
        assert_eq!(writes, vec![graph_prune_entry(&due).unwrap()]);
        assert_eq!(deletes, vec![row_key(&[255])]);
        assert_eq!(outcome.jobs, vec![(graph_prune_key(&due).to_vec(), due)]);
    }

    #[test]
    fn retried_job_wins() {
        // Of two jobs for one graph the one with more attempts stays, misplaced or not.
        let retried = job("urn:graph", NOW_MS + 60_000, 1);
        let stale = job("urn:graph", 1, 0);
        for stale_row in [misplaced(0, &stale), canonical(&stale)] {
            let stale_key = stale_row.0.to_vec();
            let (writes, deletes, outcome) = scan(vec![stale_row, canonical(&retried)], 8);
            assert!(writes.is_empty());
            assert_eq!(deletes, vec![row_key(&stale_key)]);
            assert!(outcome.jobs.is_empty() && !outcome.has_more_due);
            assert_eq!(outcome.next_due_ms, Some(retried.due_at_ms));
        }
    }

    #[test]
    fn malformed_rows_deleted() {
        let (writes, deletes, outcome) = scan(vec![(vec![0].into(), vec![1, 2, 3].into())], 8);
        assert!(writes.is_empty());
        assert_eq!(deletes, vec![row_key(&[0])]);
        assert_eq!(
            outcome,
            DuePrune {
                jobs: Vec::new(),
                has_more_due: false,
                next_due_ms: None,
            }
        );
    }

    #[test]
    fn limit_reports_more() {
        let rows = vec![
            canonical(&job("urn:a", 1, 0)),
            canonical(&job("urn:b", 2, 0)),
        ];
        let (_, _, outcome) = scan(rows, 1);
        assert_eq!(outcome.jobs.len(), 1);
        assert_eq!(outcome.jobs[0].1.graph_iri, "urn:a");
        assert!(outcome.has_more_due);
    }

    #[test]
    fn failed_job_moves() {
        let failed = job("urn:graph", 1, 0);
        let (key, seen) = canonical(&failed);
        let next_job = GraphPruneRecord {
            due_at_ms: NOW_MS + retry_delay_ms(1),
            attempts: 1,
            last_error: Some("down".to_string()),
            ..failed.clone()
        };
        let row = |write| SettledRow {
            space: PRUNE_JOB_KEYSPACE,
            key: key.clone(),
            seen: seen.clone(),
            write,
        };
        assert_eq!(
            settled_prune(&key, &failed, Some("down"), NOW_MS),
            Ok(row(Some(graph_prune_entry(&next_job).unwrap())))
        );
        let done = settled_prune(&key, &failed, None, NOW_MS);
        assert_eq!(done, Ok(row(None)));
    }
}
