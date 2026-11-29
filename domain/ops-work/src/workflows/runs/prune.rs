//! Prunes expired terminal workflow runs with their task, event, log and crate rows, and drops
//! expired entries from the workflow task cache during node upkeep.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::automation::keys::active_key;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::{
    APPLETS_KEYSPACE, AUTOMATION_RUNS_KEYSPACE, RUN_EVENT_KEYSPACE, RUN_LOG_KEYSPACE,
    WORKFLOW_CACHE_KEYSPACE, WORKFLOW_CRATE_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
    WORKFLOW_TASK_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::identity::RETENTION_MS;
use aruna_core::structs::execution::workflow_run::{
    WorkflowCacheRecord, WorkflowRunRecord, run_key, run_prefix,
};
use aruna_core::types::{Key, KeySpace};
use ulid::Ulid;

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

#[derive(Clone, Debug, PartialEq)]
enum PruneStep {
    ScanRuns,
    CheckFiring(Ulid, Option<Key>),
    DropRows,
    DropRun,
    ScanCache,
    DropCache(Option<Key>),
}

/// Drops expired terminal workflow runs and expired cache entries in bounded cursor-resumed passes.
#[derive(Clone, Debug, PartialEq)]
pub struct PruneRunsOperation {
    now_ms: u64,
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

type PruneNext = Result<Next<PruneReport>, CatalogError>;

impl PruneRunsOperation {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms,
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
            space: WORKFLOW_RUN_KEYSPACE.to_string(),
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
            space: WORKFLOW_CACHE_KEYSPACE.to_string(),
            prefix: Key::from(Vec::new()),
            after,
            limit: PAGE,
        }))
    }

    fn start_run_drop(&mut self, run_id: Ulid, visitor_key: Option<Key>) -> PruneNext {
        self.current = Some((run_id, visitor_key));
        self.spaces = vec![
            WORKFLOW_CRATE_KEYSPACE.to_string(),
            RUN_LOG_KEYSPACE.to_string(),
            RUN_EVENT_KEYSPACE.to_string(),
            WORKFLOW_TASK_KEYSPACE.to_string(),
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
            if let Some(firing_id) = firing_id {
                self.step = PruneStep::CheckFiring(run_id, visitor_key);
                return Ok(Next::Call(IoCall::Read(vec![(
                    AUTOMATION_RUNS_KEYSPACE.to_string(),
                    active_key(firing_id),
                )])));
            }
            return self.start_run_drop(run_id, visitor_key);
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
            let mut deletes = vec![(WORKFLOW_RUN_KEYSPACE.to_string(), run_key(run_id))];
            if let Some(index_key) = visitor_key {
                deletes.push((APPLETS_KEYSPACE.to_string(), index_key));
            }
            return Ok(Next::Call(IoCall::Delete(deletes)));
        };
        self.step = PruneStep::DropRows;
        Ok(Next::Call(IoCall::Page {
            space: space.clone(),
            prefix: run_prefix(run_id),
            after: None,
            limit: PAGE,
        }))
    }
}

impl Operation for PruneRunsOperation {
    type Output = PruneReport;
    type Error = CatalogError;

    fn first(&mut self) -> PruneNext {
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
            PruneStep::CheckFiring(run_id, visitor_key) => {
                if result.value()?.is_some() {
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
                    let deletes: Vec<_> = rows
                        .into_iter()
                        .map(|(key, _)| (space.clone(), key))
                        .collect();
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
                        deletes.push((WORKFLOW_CACHE_KEYSPACE.to_string(), key.clone()));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflows::runs::tests::sample_run;
    use aruna_core::structs::execution::workflow_run::{
        RunEventRecord, RunState, cache_row, event_key, task_key,
    };
    use aruna_runner::driver::drive;
    use aruna_runner::testing::{memory_context, read_value, scan_prefix, write_value};

    fn cache_entry(key: &str, created_at_ms: u64, run_id: Ulid) -> WorkflowCacheRecord {
        WorkflowCacheRecord {
            task_key: key.to_string(),
            scope_namespace: "group:g".to_string(),
            exit_code: 0,
            outputs: Vec::new(),
            stdout_tail: Vec::new(),
            stderr_tail: Vec::new(),
            created_at_ms,
            producer_group_id: Ulid::from_bytes([1; 16]),
            producer_run_id: run_id,
            deterministic: true,
            has_secrets: false,
        }
    }

    #[tokio::test]
    async fn prunes_expired_rows() {
        let ctx = memory_context();
        let store = &ctx.storage_handle;

        let mut old_run = sample_run();
        old_run.run_id = Ulid::from_bytes([1; 16]);
        old_run.state = RunState::Succeeded;
        old_run.finished_at_ms = Some(1_000);
        write_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(old_run.run_id),
            old_run.to_bytes().unwrap(),
        )
        .await;
        let event = RunEventRecord {
            seq: 1,
            event_type: "state".into(),
            payload_json: "{}".into(),
        };
        write_value(
            store,
            RUN_EVENT_KEYSPACE,
            event_key(old_run.run_id, 1),
            event.to_bytes().unwrap(),
        )
        .await;
        write_value(
            store,
            WORKFLOW_TASK_KEYSPACE,
            task_key(old_run.run_id, 1),
            b"task".to_vec(),
        )
        .await;

        let mut active_run = sample_run();
        active_run.run_id = Ulid::from_bytes([2; 16]);
        active_run.state = RunState::Running;
        active_run.created_at_ms = 500;
        write_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(active_run.run_id),
            active_run.to_bytes().unwrap(),
        )
        .await;

        let mut fresh_run = sample_run();
        fresh_run.run_id = Ulid::from_bytes([3; 16]);
        fresh_run.state = RunState::Failed;
        fresh_run.finished_at_ms = Some(9_500);
        write_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(fresh_run.run_id),
            fresh_run.to_bytes().unwrap(),
        )
        .await;

        let old_cache = cache_entry("old", 1_000, old_run.run_id);
        let fresh_cache = cache_entry("fresh", 9_500, fresh_run.run_id);
        write_value(
            store,
            WORKFLOW_CACHE_KEYSPACE,
            cache_row("group:g", "old"),
            old_cache.to_bytes().unwrap(),
        )
        .await;
        write_value(
            store,
            WORKFLOW_CACHE_KEYSPACE,
            cache_row("group:g", "fresh"),
            fresh_cache.to_bytes().unwrap(),
        )
        .await;

        let report = drive(PruneRunsOperation::new(10_000).with_retention(5_000), &ctx)
            .await
            .unwrap();
        assert_eq!(
            report,
            PruneReport {
                runs: 1,
                cache: 1,
                has_more: false,
                next_run_cursor: None,
                next_cache_cursor: None,
            }
        );
        assert!(
            read_value(
                store,
                WORKFLOW_RUN_KEYSPACE,
                run_key(old_run.run_id).to_vec()
            )
            .await
            .is_none()
        );
        assert!(
            scan_prefix(store, RUN_EVENT_KEYSPACE, &run_prefix(old_run.run_id))
                .await
                .is_empty()
        );
        assert!(
            scan_prefix(store, WORKFLOW_TASK_KEYSPACE, &run_prefix(old_run.run_id))
                .await
                .is_empty()
        );
        assert!(
            read_value(
                store,
                WORKFLOW_RUN_KEYSPACE,
                run_key(active_run.run_id).to_vec()
            )
            .await
            .is_some()
        );
        assert!(
            read_value(
                store,
                WORKFLOW_RUN_KEYSPACE,
                run_key(fresh_run.run_id).to_vec()
            )
            .await
            .is_some()
        );
        assert!(
            read_value(
                store,
                WORKFLOW_CACHE_KEYSPACE,
                cache_row("group:g", "old").to_vec()
            )
            .await
            .is_none()
        );
        assert!(
            read_value(
                store,
                WORKFLOW_CACHE_KEYSPACE,
                cache_row("group:g", "fresh").to_vec()
            )
            .await
            .is_some()
        );
    }

    #[tokio::test]
    async fn drops_run_last() {
        use aruna_core::structs::execution::workflow_run::AutomationOrigin;

        // Child keyspaces are scanned/deleted before WORKFLOW_RUN_KEYSPACE is deleted.
        let run_id = Ulid::from_bytes([40; 16]);
        let mut run = sample_run();
        run.run_id = run_id;
        run.state = RunState::Succeeded;
        run.finished_at_ms = Some(100);
        let mut op = PruneRunsOperation::new(10_000).with_retention(1_000);
        op.first().unwrap();
        let next = op
            .next(IoResult::Page {
                rows: vec![(run_key(run_id), run.to_bytes().unwrap().into())],
                next: None,
            })
            .unwrap();
        let mut deleted_spaces = Vec::new();
        let mut task_sent = false;
        let mut step = next;
        for _ in 0..16 {
            match step {
                Next::Call(IoCall::Page { space, .. }) if space == WORKFLOW_CACHE_KEYSPACE => {
                    break;
                }
                Next::Call(IoCall::Page { space, .. }) => {
                    if space == WORKFLOW_TASK_KEYSPACE && !task_sent {
                        task_sent = true;
                        step = op
                            .next(IoResult::Page {
                                rows: vec![(task_key(run_id, 1), b"t".to_vec().into())],
                                next: None,
                            })
                            .unwrap();
                    } else {
                        step = op
                            .next(IoResult::Page {
                                rows: Vec::new(),
                                next: None,
                            })
                            .unwrap();
                    }
                }
                Next::Call(IoCall::Delete(keys)) => {
                    for (space, _) in &keys {
                        deleted_spaces.push(space.clone());
                    }
                    step = op.next(IoResult::Done).unwrap();
                }
                other => panic!("unexpected step: {other:?}"),
            }
        }
        assert_eq!(
            deleted_spaces,
            vec![
                WORKFLOW_TASK_KEYSPACE.to_string(),
                WORKFLOW_RUN_KEYSPACE.to_string()
            ]
        );

        // An automation child run is retained while its firing's active row still exists.
        let ctx = memory_context();
        let store = &ctx.storage_handle;
        let firing_id = Ulid::from_bytes([41; 16]);
        let auto_id = Ulid::from_bytes([42; 16]);
        run.automation = Some(AutomationOrigin {
            automation_id: auto_id,
            firing_id,
            stage: "run".into(),
            applet_id: None,
            visitor: None,
            outside_input: false,
            depth: 0,
        });
        write_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(run_id),
            run.to_bytes().unwrap(),
        )
        .await;
        write_value(
            store,
            AUTOMATION_RUNS_KEYSPACE,
            active_key(firing_id),
            auto_id.to_bytes().to_vec(),
        )
        .await;
        let kept = drive(PruneRunsOperation::new(10_000).with_retention(1_000), &ctx)
            .await
            .unwrap();
        assert_eq!(kept.runs, 0);
        assert!(
            read_value(store, WORKFLOW_RUN_KEYSPACE, run_key(run_id).to_vec())
                .await
                .is_some()
        );

        // Protected child runs do not consume the prune budget before later eligible runs.
        let mut eligible = Vec::new();
        for idx in 0..3u8 {
            let mut protected = sample_run();
            protected.run_id = Ulid::from_bytes([10 + idx; 16]);
            protected.state = RunState::Succeeded;
            protected.finished_at_ms = Some(100);
            let fid = Ulid::from_bytes([20 + idx; 16]);
            protected.automation = Some(AutomationOrigin {
                automation_id: auto_id,
                firing_id: fid,
                stage: "run".into(),
                applet_id: None,
                visitor: None,
                outside_input: false,
                depth: 0,
            });
            write_value(
                store,
                WORKFLOW_RUN_KEYSPACE,
                run_key(protected.run_id),
                protected.to_bytes().unwrap(),
            )
            .await;
            write_value(
                store,
                AUTOMATION_RUNS_KEYSPACE,
                active_key(fid),
                auto_id.to_bytes().to_vec(),
            )
            .await;
        }
        for idx in 0..2u8 {
            let mut free = sample_run();
            free.run_id = Ulid::from_bytes([50 + idx; 16]);
            free.state = RunState::Succeeded;
            free.finished_at_ms = Some(100);
            write_value(
                store,
                WORKFLOW_RUN_KEYSPACE,
                run_key(free.run_id),
                free.to_bytes().unwrap(),
            )
            .await;
            eligible.push(free.run_id);
        }
        let report = drive(
            PruneRunsOperation::new(10_000)
                .with_retention(1_000)
                .with_run_cap(2),
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!(report.runs, 2);
        for id in eligible {
            assert!(
                read_value(store, WORKFLOW_RUN_KEYSPACE, run_key(id).to_vec())
                    .await
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn resumes_across_caps() {
        use aruna_core::structs::execution::workflow_run::AppletOrigin;

        let ctx = memory_context();
        let store = &ctx.storage_handle;
        let applet_id = Ulid::from_bytes([77; 16]);
        let mut run_ids = Vec::new();
        for idx in 0..4u8 {
            let mut run = sample_run();
            run.run_id = Ulid::from_bytes([60 + idx; 16]);
            run.state = RunState::Succeeded;
            run.finished_at_ms = Some(100);
            run.applet = Some(AppletOrigin {
                applet_id,
                outside_input: false,
                visitor: Some("vis-1".into()),
            });
            write_value(
                store,
                WORKFLOW_RUN_KEYSPACE,
                run_key(run.run_id),
                run.to_bytes().unwrap(),
            )
            .await;
            write_value(
                store,
                APPLETS_KEYSPACE,
                run.visitor_index_key().unwrap(),
                Vec::new(),
            )
            .await;
            run_ids.push(run.run_id);
        }
        for idx in 0..3u8 {
            let entry = cache_entry(&format!("k-{idx}"), 100, run_ids[0]);
            write_value(
                store,
                WORKFLOW_CACHE_KEYSPACE,
                cache_row("group:g", &format!("k-{idx}")),
                entry.to_bytes().unwrap(),
            )
            .await;
        }

        let first = drive(
            PruneRunsOperation::new(10_000)
                .with_retention(1_000)
                .with_run_cap(2)
                .with_cache_cap(2),
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!((first.runs, first.cache, first.has_more), (2, 2, true));
        assert!(first.next_run_cursor.is_some());
        assert!(first.next_cache_cursor.is_some());

        let second = drive(
            PruneRunsOperation::new(10_000)
                .with_retention(1_000)
                .with_run_cap(2)
                .with_cache_cap(2)
                .with_cursors(first.next_run_cursor, first.next_cache_cursor),
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!((second.runs, second.cache, second.has_more), (2, 1, false));
        assert!(
            scan_prefix(store, WORKFLOW_RUN_KEYSPACE, &[])
                .await
                .is_empty()
        );
        assert!(scan_prefix(store, APPLETS_KEYSPACE, &[]).await.is_empty());
        assert!(
            scan_prefix(store, WORKFLOW_CACHE_KEYSPACE, &[])
                .await
                .is_empty()
        );
    }

    #[test]
    fn bounds_unexpired_scans() {
        let mut fresh_run = sample_run();
        fresh_run.run_id = Ulid::from_bytes([80; 16]);
        fresh_run.state = RunState::Succeeded;
        fresh_run.finished_at_ms = Some(9_500);
        let run_cursor = Key::from(b"run-page-1".as_slice());
        let cache_cursor = Key::from(b"cache-page-1".as_slice());
        let fresh_cache = cache_entry("fresh", 9_500, fresh_run.run_id);

        let mut pass_one = PruneRunsOperation::new(10_000)
            .with_retention(5_000)
            .with_page_cap(1);
        assert!(matches!(
            pass_one.first(),
            Ok(Next::Call(IoCall::Page { .. }))
        ));
        let next = pass_one
            .next(IoResult::Page {
                rows: vec![(
                    run_key(fresh_run.run_id),
                    fresh_run.to_bytes().unwrap().into(),
                )],
                next: Some(run_cursor.clone()),
            })
            .unwrap();
        assert!(matches!(
            next,
            Next::Call(IoCall::Page { ref space, .. }) if space == WORKFLOW_CACHE_KEYSPACE
        ));
        let Next::Done(report_one) = pass_one
            .next(IoResult::Page {
                rows: vec![(
                    cache_row("group:g", "fresh"),
                    fresh_cache.to_bytes().unwrap().into(),
                )],
                next: Some(cache_cursor.clone()),
            })
            .unwrap()
        else {
            panic!("expected Done after page cap with zero deletions");
        };
        assert_eq!(
            (report_one.runs, report_one.cache, report_one.has_more),
            (0, 0, true)
        );
        assert_eq!(report_one.next_run_cursor, Some(run_cursor));
        assert_eq!(report_one.next_cache_cursor, Some(cache_cursor));

        let mut pass_two = PruneRunsOperation::new(10_000)
            .with_retention(5_000)
            .with_page_cap(1)
            .with_cursors(report_one.next_run_cursor, report_one.next_cache_cursor);
        assert!(matches!(
            pass_two.first(),
            Ok(Next::Call(IoCall::Page { .. }))
        ));
        let next = pass_two
            .next(IoResult::Page {
                rows: Vec::new(),
                next: None,
            })
            .unwrap();
        assert!(matches!(
            next,
            Next::Call(IoCall::Page { ref space, .. }) if space == WORKFLOW_CACHE_KEYSPACE
        ));
        let Next::Done(report_two) = pass_two
            .next(IoResult::Page {
                rows: Vec::new(),
                next: None,
            })
            .unwrap()
        else {
            panic!("expected Done on second pass");
        };
        assert_eq!(
            (report_two.runs, report_two.cache, report_two.has_more),
            (0, 0, false)
        );
        assert_eq!(report_two.next_run_cursor, None);
        assert_eq!(report_two.next_cache_cursor, None);
    }
}
