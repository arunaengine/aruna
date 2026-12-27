//! Timer-driven and scope-scoped draining of durable pending SMB close rows with corrupt-row
//! eviction and single-page cursor continuation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::NFS_STATE_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::rows::{SettleRowsOperation, SettledRow};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::vfs::{BucketScope, CLOSE_TAG, PendingCloseRecord, VfsKey};
use aruna_core::types::Key;
use tracing::warn;

use super::{CLOSE_LEASE_MS, CLOSE_RETRY_MAX, RetryCloseOperation, RetryCloseOutcome};
use crate::vfs::{STATE_PAGE, VfsError, record_of, state_page};

/// Result of draining durable pending SMB closes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DrainClosesOutcome {
    /// True when at least one pending close ended (freeing a potentially delete-pending name).
    pub ended: bool,
    /// When the timer should run next for remaining pending closes; `None` when none remain.
    pub next_after: Option<Duration>,
    /// Resume cursor when a timer pass ended with another page still waiting.
    pub next_cursor: Option<Key>,
    /// Earliest remaining deadline seen across pages of this sweep, in epoch milliseconds.
    pub earliest_due_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DrainClosesStep {
    Page,
    DeleteCorrupt,
    Retry,
}

/// Drains durable pending SMB close records: one page of due rows across every bucket (for the
/// `DrainVfsCloses` timer) or every row in one bucket scope immediately (before retrying a
/// delete-pending SMB open).
#[derive(Clone, Debug, PartialEq)]
pub struct DrainClosesOperation {
    scope: Option<BucketScope>,
    now_ms: u64,
    serving: Option<(NodeId, RealmId)>,
    routing: NodeRouting,
    step: DrainClosesStep,
    after: Option<Key>,
    more_pages: bool,
    corrupt: Vec<SettledRow>,
    due: VecDeque<PendingCloseRecord>,
    ended: bool,
    next_due_ms: Option<u64>,
}

impl DrainClosesOperation {
    /// Drains one page of due pending closes across all bucket scopes for the background timer.
    pub fn all(
        now_ms: u64,
        after: Option<Key>,
        prior_due_ms: Option<u64>,
        serving: Option<(NodeId, RealmId)>,
        routing: NodeRouting,
    ) -> Self {
        Self {
            scope: None,
            now_ms,
            serving,
            routing,
            step: DrainClosesStep::Page,
            after,
            more_pages: false,
            corrupt: Vec::new(),
            due: VecDeque::new(),
            ended: false,
            next_due_ms: prior_due_ms,
        }
    }

    /// Drains every pending close in `scope` immediately regardless of backoff deadline.
    pub fn for_scope(
        scope: BucketScope,
        now_ms: u64,
        serving: (NodeId, RealmId),
        routing: NodeRouting,
    ) -> Self {
        Self {
            scope: Some(scope),
            now_ms,
            serving: Some(serving),
            routing,
            step: DrainClosesStep::Page,
            after: None,
            more_pages: false,
            corrupt: Vec::new(),
            due: VecDeque::new(),
            ended: false,
            next_due_ms: None,
        }
    }

    fn record_due(&mut self, at_ms: u64) {
        self.next_due_ms = Some(self.next_due_ms.map_or(at_ms, |prev| prev.min(at_ms)));
    }

    fn page_call(&mut self) -> Result<Next<DrainClosesOutcome>, VfsError> {
        let prefix = match &self.scope {
            Some(scope) => VfsKey::scope_prefix(CLOSE_TAG, scope)?,
            None => vec![CLOSE_TAG],
        };
        self.step = DrainClosesStep::Page;
        Ok(Next::Call(state_page(
            prefix,
            self.after.clone(),
            STATE_PAGE,
        )))
    }

    fn next_due(&mut self) -> Result<Next<DrainClosesOutcome>, VfsError> {
        if let Some(record) = self.due.pop_front() {
            let Some(serving) = self.serving else {
                let fallback = self
                    .now_ms
                    .saturating_add(u64::try_from(CLOSE_RETRY_MAX.as_millis()).unwrap_or(u64::MAX));
                self.record_due(fallback);
                self.due.clear();
                return self.finish_or_page();
            };
            self.step = DrainClosesStep::Retry;
            let retry =
                RetryCloseOperation::new(serving, self.routing.clone(), record, self.now_ms);
            return Ok(Next::Call(IoCall::child(retry)));
        }
        self.finish_or_page()
    }

    fn finish_or_page(&mut self) -> Result<Next<DrainClosesOutcome>, VfsError> {
        if self.more_pages {
            if self.scope.is_some() {
                return self.page_call();
            }
            return Ok(Next::Done(DrainClosesOutcome {
                ended: self.ended,
                next_after: Some(Duration::ZERO),
                next_cursor: self.after.clone(),
                earliest_due_ms: self.next_due_ms,
            }));
        }
        let next_after = self
            .next_due_ms
            .map(|at| Duration::from_millis(at.saturating_sub(self.now_ms)));
        Ok(Next::Done(DrainClosesOutcome {
            ended: self.ended,
            next_after,
            next_cursor: None,
            earliest_due_ms: self.next_due_ms,
        }))
    }
}

impl Operation for DrainClosesOperation {
    type Output = DrainClosesOutcome;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<DrainClosesOutcome>, VfsError> {
        self.page_call()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<DrainClosesOutcome>, VfsError> {
        match self.step {
            DrainClosesStep::Page => {
                let (rows, next) = result.page()?;
                let full = rows.len() >= STATE_PAGE;
                self.more_pages = full && next.is_some();
                let immediate = self.scope.is_some();
                for (key, value) in rows {
                    self.after = Some(key.clone());
                    let record = match record_of::<PendingCloseRecord>(Some(&value)) {
                        Ok(Some(record)) => record,
                        Ok(None) => continue,
                        Err(error) => {
                            warn!(error = %error, "Dropping corrupt pending SMB close row");
                            self.corrupt.push(SettledRow {
                                space: NFS_STATE_KEYSPACE,
                                key,
                                seen: value,
                                write: None,
                            });
                            continue;
                        }
                    };
                    if record.lease_until_ms > self.now_ms {
                        self.record_due(record.lease_until_ms);
                    } else if immediate || record.next_at_ms <= self.now_ms {
                        self.due.push_back(record);
                    } else {
                        self.record_due(record.next_at_ms);
                    }
                }
                if !self.corrupt.is_empty() {
                    let settle = SettleRowsOperation::new(std::mem::take(&mut self.corrupt));
                    self.step = DrainClosesStep::DeleteCorrupt;
                    return Ok(Next::Call(settle.into_call()));
                }
                self.next_due()
            }
            DrainClosesStep::DeleteCorrupt => {
                result.child::<(), IoError>()??;
                self.next_due()
            }
            DrainClosesStep::Retry => {
                match result.child::<RetryCloseOutcome, VfsError>()? {
                    Ok(RetryCloseOutcome::Ended) => self.ended = true,
                    Ok(RetryCloseOutcome::Pending { next_at_ms }) => self.record_due(next_at_ms),
                    Ok(RetryCloseOutcome::Skipped) => {
                        self.record_due(self.now_ms.saturating_add(CLOSE_LEASE_MS));
                    }
                    Err(error) => {
                        warn!(error = %error, "Pending SMB close retry errored");
                        let delay = u64::try_from(CLOSE_RETRY_MAX.as_millis()).unwrap_or(u64::MAX);
                        self.record_due(self.now_ms.saturating_add(delay));
                    }
                }
                self.next_due()
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}
