//! Prunes expired terminal workflow runs with their task, event, log and crate rows, drops
//! expired task cache entries and sends owed final run copies again during node upkeep.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::automation::keys::active_key;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    APPLETS_KEYSPACE, AUTOMATION_RUNS_KEYSPACE, RUN_DELIVERY_KEYSPACE, RUN_EVENT_KEYSPACE,
    RUN_LOG_KEYSPACE, WORKFLOW_CACHE_KEYSPACE, WORKFLOW_CRATE_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
    WORKFLOW_TASK_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::identity::RETENTION_MS;
use aruna_core::structs::execution::workflow_run::{
    WorkflowCacheRecord, WorkflowRunRecord, run_key, run_prefix,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{Key, KeySpace};
use tracing::warn;
use ulid::Ulid;

use super::replica::ResendOwedOperation;
use crate::workflows::CatalogError;

/// Rows one storage page scans or deletes.
const PAGE: usize = 256;
/// Maximum pages scanned per phase in one pass so non-expired data stays bounded per timer run.
const PAGE_CAP: usize = 4;
/// Expired workflow runs dropped in one prune pass before yielding back to the timer scheduler.
const RUN_CAP: usize = 64;
/// Expired cache rows dropped in one prune pass before yielding back to the timer scheduler.
const CACHE_CAP: usize = 512;
/// How often a completed workflow prune sweep starts again.
pub const PRUNE_INTERVAL: Duration = Duration::from_secs(300);
/// Retry delay after a failed workflow prune pass.
pub const PRUNE_RETRY: Duration = Duration::from_secs(30);

/// Counts and continuation cursors of expired workflow rows dropped by one prune pass.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PruneReport {
    pub runs: usize,
    pub cache: usize,
    pub has_more: bool,
    pub next_run_cursor: Option<Key>,
    pub next_cache_cursor: Option<Key>,
}

/// Drops expired terminal workflow runs and expired cache entries in bounded cursor-resumed passes.
/// A sweep that starts afresh on a serving node first sends owed final run copies again.
#[derive(Clone, Debug, PartialEq)]
pub struct PruneRunsOperation {
    now_ms: u64,
    serving: Option<(NodeId, RealmId)>,
    retention_ms: u64,
    run_cap: usize,
    cache_cap: usize,
    page_cap: usize,
    run_pages: usize,
    cache_pages: usize,
    run_cursor: Option<Key>,
    cache_cursor: Option<Key>,
    runs_exhausted: bool,
    runs_has_more: bool,
    next_run_cursor: Option<Key>,
    last_run_key: Option<Key>,
    pending: VecDeque<(Key, Ulid, Option<Ulid>, Option<Key>)>,
    current: Option<(Ulid, Option<Key>)>,
    spaces: Vec<KeySpace>,
    report: PruneReport,
    step: PruneStep,
}

#[derive(Clone, Debug, PartialEq)]
enum PruneStep {
    Resend,
    ScanRuns,
    CheckKept(Ulid, Option<Key>),
    DropRows,
    DropRun,
    ScanCache,
    DropCache(Option<Key>),
}

type PruneNext = Result<Next<PruneReport>, CatalogError>;

impl Operation for PruneRunsOperation {
    type Output = PruneReport;
    type Error = CatalogError;

    /// A finished run and its ended firing never change again; the cache may lose entries.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> PruneNext {
        if self.run_cursor.is_none()
            && self.cache_cursor.is_none()
            && let Some(serving) = self.serving
        {
            self.step = PruneStep::Resend;
            let resend = ResendOwedOperation::new(serving);
            return Ok(Next::Call(IoCall::child(resend)));
        }
        if self.run_cursor.is_none() && self.cache_cursor.is_some() {
            self.runs_exhausted = true;
            let cache_after = self.cache_cursor.take();
            return self.scan_cache(cache_after);
        }
        let after = self.run_cursor.take();
        self.scan_runs(after)
    }

    fn next(&mut self, result: IoResult) -> PruneNext {
        match std::mem::replace(&mut self.step, PruneStep::ScanCache) {
            PruneStep::Resend => {
                if let Err(error) = result.child::<(), CatalogError>()? {
                    warn!(%error, "owed final run copies were not sent again");
                }
                self.scan_runs(None)
            }
            PruneStep::ScanRuns => {
                let (rows, next) = result.page()?;
                self.run_pages += 1;
                self.run_cursor = next;
                self.runs_exhausted = self.run_cursor.is_none();
                self.pending.clear();
                for (key, value) in rows {
                    let Ok(record) = WorkflowRunRecord::from_bytes(&value) else {
                        continue;
                    };
                    let ended = record.finished_at_ms.unwrap_or(record.created_at_ms);
                    if record.state.is_terminal() && self.expired(ended) {
                        let firing = record.automation.as_ref().map(|o| o.firing_id);
                        let visitor_key = record.visitor_index_key();
                        self.pending
                            .push_back((key, record.run_id, firing, visitor_key));
                    }
                }
                self.next_run()
            }
            PruneStep::CheckKept(run_id, visitor_key) => {
                if result.values()?.iter().any(Option::is_some) {
                    return self.next_run();
                }
                self.start_run_drop(run_id, visitor_key)
            }
            PruneStep::DropRun => {
                result.done()?;
                self.current = None;
                self.report.runs += 1;
                self.next_run()
            }
            PruneStep::DropRows => match result {
                IoResult::Done => self.next_space(),
                page => {
                    let (rows, _) = page.page()?;
                    if rows.is_empty() {
                        self.spaces.pop();
                        return self.next_space();
                    }
                    let space = self.spaces.last().cloned().unwrap_or_default();
                    let deletes: Vec<_> = rows.into_iter().map(|(key, _)| (space, key)).collect();
                    self.step = PruneStep::DropRows;
                    Ok(Next::Call(IoCall::Delete(deletes)))
                }
            },
            PruneStep::ScanCache => {
                let (rows, next) = result.page()?;
                self.cache_pages += 1;
                let room = self.cache_cap.saturating_sub(self.report.cache);
                let mut deletes = Vec::new();
                let mut resume_after = next;
                for (index, (key, value)) in rows.iter().enumerate() {
                    if deletes.len() >= room {
                        break;
                    }
                    let Ok(entry) = WorkflowCacheRecord::from_bytes(value) else {
                        continue;
                    };
                    if self.expired(entry.created_at_ms) {
                        deletes.push((WORKFLOW_CACHE_KEYSPACE, key.clone()));
                        if deletes.len() >= room && index + 1 < rows.len() {
                            resume_after = Some(key.clone());
                            break;
                        }
                    }
                }
                if !deletes.is_empty() {
                    self.report.cache += deletes.len();
                    self.step = PruneStep::DropCache(resume_after);
                    return Ok(Next::Call(IoCall::Delete(deletes)));
                }
                match resume_after {
                    Some(after) => self.scan_cache(Some(after)),
                    None => self.finish_report(None, false),
                }
            }
            PruneStep::DropCache(next) => {
                result.done()?;
                match next {
                    Some(after) => self.scan_cache(Some(after)),
                    None => self.finish_report(None, false),
                }
            }
        }
    }
}

impl PruneRunsOperation {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms,
            serving: None,
            retention_ms: RETENTION_MS,
            run_cap: RUN_CAP,
            cache_cap: CACHE_CAP,
            page_cap: PAGE_CAP,
            run_pages: 0,
            cache_pages: 0,
            run_cursor: None,
            cache_cursor: None,
            runs_exhausted: false,
            runs_has_more: false,
            next_run_cursor: None,
            last_run_key: None,
            pending: VecDeque::new(),
            current: None,
            spaces: Vec::new(),
            report: PruneReport::default(),
            step: PruneStep::ScanRuns,
        }
    }

    /// Resumes from the run and cache cursors returned by the previous pass.
    pub fn with_cursors(mut self, run_cursor: Option<Key>, cache_cursor: Option<Key>) -> Self {
        self.run_cursor = run_cursor;
        self.cache_cursor = cache_cursor;
        self
    }

    /// Names this node and its realm, which owed final run copies are sent again from.
    pub fn with_serving(mut self, serving: Option<(NodeId, RealmId)>) -> Self {
        self.serving = serving;
        self
    }

    /// Overrides the retention window, mainly for tests.
    pub fn with_retention(mut self, retention_ms: u64) -> Self {
        self.retention_ms = retention_ms;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_run_cap(mut self, cap: usize) -> Self {
        self.run_cap = cap;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_cache_cap(mut self, cap: usize) -> Self {
        self.cache_cap = cap;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_page_cap(mut self, cap: usize) -> Self {
        self.page_cap = cap;
        self
    }

    fn expired(&self, stamped_ms: u64) -> bool {
        stamped_ms.saturating_add(self.retention_ms) <= self.now_ms
    }

    fn finish_report(&mut self, next_cache_cursor: Option<Key>, cache_has_more: bool) -> PruneNext {
        let next_run_cursor = match self.runs_has_more {
            true => self
                .next_run_cursor
                .clone()
                .or_else(|| self.last_run_key.clone())
                .or_else(|| self.run_cursor.clone()),
            false => None,
        };
        let mut report = std::mem::take(&mut self.report);
        report.has_more = self.runs_has_more || cache_has_more;
        report.next_run_cursor = next_run_cursor;
        report.next_cache_cursor = cache_has_more.then_some(next_cache_cursor).flatten();
        Ok(Next::Done(report))
    }

    fn scan_runs(&mut self, after: Option<Key>) -> PruneNext {
        self.step = PruneStep::ScanRuns;
        Ok(Next::Call(IoCall::Page {
            space: WORKFLOW_RUN_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after,
            limit: PAGE,
        }))
    }

    fn scan_cache(&mut self, after: Option<Key>) -> PruneNext {
        if self.report.cache >= self.cache_cap || self.cache_pages >= self.page_cap {
            return self.finish_report(after, true);
        }
        self.step = PruneStep::ScanCache;
        Ok(Next::Call(IoCall::Page {
            space: WORKFLOW_CACHE_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after,
            limit: PAGE,
        }))
    }

    fn start_run_drop(&mut self, run_id: Ulid, visitor_key: Option<Key>) -> PruneNext {
        self.current = Some((run_id, visitor_key));
        self.spaces = vec![
            WORKFLOW_CRATE_KEYSPACE,
            RUN_LOG_KEYSPACE,
            RUN_EVENT_KEYSPACE,
            WORKFLOW_TASK_KEYSPACE,
        ];
        self.next_space()
    }

    fn next_run(&mut self) -> PruneNext {
        if self.report.runs >= self.run_cap {
            if !self.pending.is_empty() {
                self.runs_has_more = true;
                self.next_run_cursor = self.last_run_key.clone();
            } else if !self.runs_exhausted {
                self.runs_has_more = true;
                self.next_run_cursor = self.run_cursor.clone();
            }
            self.pending.clear();
            let cache_after = self.cache_cursor.take();
            return self.scan_cache(cache_after);
        }
        if let Some((key, run_id, firing_id, visitor_key)) = self.pending.pop_front() {
            self.last_run_key = Some(key);
            // A run stays while its automation needs it or a holder still lacks its final copy.
            let mut rows = vec![(RUN_DELIVERY_KEYSPACE, run_key(run_id))];
            if let Some(firing_id) = firing_id {
                rows.push((AUTOMATION_RUNS_KEYSPACE, active_key(firing_id)));
            }
            self.step = PruneStep::CheckKept(run_id, visitor_key);
            return Ok(Next::Call(IoCall::Read(rows)));
        }
        if !self.runs_exhausted {
            if self.run_pages >= self.page_cap {
                self.runs_has_more = true;
                self.next_run_cursor = self.run_cursor.clone();
                let cache_after = self.cache_cursor.take();
                return self.scan_cache(cache_after);
            }
            let after = self.run_cursor.take();
            return self.scan_runs(after);
        }
        let cache_after = self.cache_cursor.take();
        self.scan_cache(cache_after)
    }

    fn next_space(&mut self) -> PruneNext {
        let Some((run_id, visitor_key)) = self.current.clone() else {
            return self.next_run();
        };
        let Some(space) = self.spaces.last() else {
            // Delete the parent run row last so an interrupted pass can finish dropping child rows.
            self.step = PruneStep::DropRun;
            let mut deletes = vec![(WORKFLOW_RUN_KEYSPACE, run_key(run_id))];
            if let Some(index_key) = visitor_key {
                deletes.push((APPLETS_KEYSPACE, index_key));
            }
            return Ok(Next::Call(IoCall::Delete(deletes)));
        };
        self.step = PruneStep::DropRows;
        Ok(Next::Call(IoCall::Page {
            space,
            prefix: run_prefix(run_id),
            after: None,
            limit: PAGE,
        }))
    }
}

#[cfg(test)]
#[path = "prune_tests.rs"]
mod tests;
