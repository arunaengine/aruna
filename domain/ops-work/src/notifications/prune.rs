//! Removes expired inbox notifications and enforces the transient per-user cap.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::errors::StorageError;
use aruna_core::events::Event;
use aruna_core::keyspaces::{
    NOTIFICATION_CUTOFF_KEYSPACE, NOTIFICATION_INBOX_KEYSPACE, PRUNE_INDEX_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::notification::{
    DIRECT_TTL_MS, NotificationClass, NotificationRecord, TRANSIENT_TTL_MS, TRANSIENT_USER_CAP,
    notification_inbox_key, notification_prune_key, parse_prune_key,
};
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_core::types::{Key, KeySpace, Value};
use thiserror::Error;
use tracing::warn;

use crate::notifications::unexpected;

pub(crate) const PRUNE_PAGE_SIZE: usize = 512;
pub(crate) const NOTIFICATION_POLL_AFTER: Duration = Duration::from_secs(60 * 60);
pub(crate) const NOTIFICATION_RETRY_AFTER: Duration = Duration::from_secs(30);

type Turn = Result<Next<NotificationPruneOutcome>, PruneError>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NotificationPruneOutcome {
    pub expired: usize,
    pub capped: usize,
    pub has_more: bool,
    pub next_due_after: Option<Duration>,
}

impl NotificationPruneOutcome {
    /// When the prune timer runs again: at once while due rows remain, else at the next due
    /// row, at the latest after the poll interval.
    pub fn rearm(&self) -> Duration {
        if self.has_more {
            return Duration::ZERO;
        }
        (self.next_due_after)
            .unwrap_or(NOTIFICATION_POLL_AFTER)
            .min(NOTIFICATION_POLL_AFTER)
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum PruneError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Io(IoError),
}

impl From<IoError> for PruneError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            error => Self::Io(error),
        }
    }
}

/// One prune run: the due rows of the prune index (at most four pages of them), then a sweep of
/// the inbox for expired and over-cap transient rows, then a sweep of outlived deletion times.
#[derive(Clone, Debug, PartialEq)]
pub struct PruneNotificationsOperation {
    now_ms: u64,
    page_size: usize,
    state: PruneState,
    outcome: NotificationPruneOutcome,
    /// Index rows processed so far; at four pages the run stops and asks to run again.
    processed: usize,
    deletes: Vec<(KeySpace, Key)>,
    recipient: Option<Vec<u8>>,
    transient_seen: usize,
}

#[derive(Clone, Debug, Default, PartialEq)]
enum PruneState {
    #[default]
    IndexPage,
    IndexRows {
        candidates: Vec<Candidate>,
        scan: Scan,
    },
    IndexDelete,
    InboxPage,
    InboxDelete {
        next: Option<Key>,
    },
    CutoffPage,
    /// Waits for the child that deletes one page of outlived deletion times.
    Cutoff {
        next: Option<Key>,
    },
}

/// One due row of the prune index and the two inbox rows it may name; only one class matches.
#[derive(Clone, Debug, PartialEq)]
struct Candidate {
    index: Key,
    direct: Key,
    transient: Key,
}

/// Where a phase continues after its current page.
#[derive(Clone, Debug, Default, PartialEq)]
struct Scan {
    next: Option<Key>,
    stopped: bool,
}

impl Operation for PruneNotificationsOperation {
    type Output = NotificationPruneOutcome;
    type Error = PruneError;

    /// A record's expiry never changes, so an expired one may go at any later time.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn {
        self.page(PruneState::IndexPage, PRUNE_INDEX_KEYSPACE, None)
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match (std::mem::take(&mut self.state), result) {
            (PruneState::IndexPage, IoResult::Page { rows, next }) => self.index_page(rows, next),
            (PruneState::IndexRows { candidates, scan }, IoResult::Values(values)) => {
                self.index_rows(candidates, scan, values)
            }
            (PruneState::IndexDelete, IoResult::Done) => {
                self.page(PruneState::InboxPage, NOTIFICATION_INBOX_KEYSPACE, None)
            }
            (PruneState::InboxPage, IoResult::Page { rows, next }) => self.inbox_page(rows, next),
            (PruneState::InboxDelete { next }, IoResult::Done) => self.inbox_after(next),
            (PruneState::CutoffPage, IoResult::Page { rows, next }) => self.cutoff_page(rows, next),
            // A conflict leaves the outlived times to the next sweep.
            (PruneState::Cutoff { next }, result) => {
                match result.child::<(), IoError>()? {
                    Ok(()) | Err(IoError::Conflict) => {}
                    Err(error) => return Err(error.into()),
                }
                self.cutoff_after(next)
            }
            (_, other) => Err(unexpected("a prune page, read, delete or cutoff", &other).into()),
        }
    }
}

impl PruneNotificationsOperation {
    pub fn new(now_ms: u64, page_size: usize) -> Self {
        Self {
            now_ms,
            page_size,
            state: PruneState::IndexPage,
            outcome: NotificationPruneOutcome::default(),
            processed: 0,
            deletes: Vec::new(),
            recipient: None,
            transient_seen: 0,
        }
    }

    fn page(&mut self, state: PruneState, space: KeySpace, after: Option<Key>) -> Turn {
        self.state = state;
        Ok(Next::Call(IoCall::Page {
            space,
            prefix: Key::from(Vec::new()),
            after,
            limit: self.page_size,
        }))
    }

    fn index_page(&mut self, rows: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        if rows.is_empty() {
            return self.delete_index();
        }
        let deletion_cap = self.page_size.saturating_mul(4);
        let mut candidates = Vec::new();
        let mut scan = Scan {
            next,
            stopped: false,
        };
        for (key, _) in rows {
            let (expires_at_ms, recipient, notification_id) = match parse_prune_key(key.as_ref()) {
                Ok(parsed) => parsed,
                Err(error) => {
                    warn!(%error, key = ?key.as_ref(), "Deleting malformed notification prune index row");
                    self.deletes.push((PRUNE_INDEX_KEYSPACE, key));
                    continue;
                }
            };
            if expires_at_ms > self.now_ms {
                let due = expires_at_ms.saturating_sub(self.now_ms);
                self.outcome.next_due_after = Some(Duration::from_millis(due));
                scan.stopped = true;
                break;
            }
            // Saturated expiry is future, so the scan stops before unmatched candidates.
            let inbox_key = |ttl_ms: u64| {
                let created_ms = expires_at_ms.saturating_sub(ttl_ms);
                notification_inbox_key(recipient, created_ms, notification_id)
            };
            candidates.push(Candidate {
                index: key,
                direct: inbox_key(DIRECT_TTL_MS),
                transient: inbox_key(TRANSIENT_TTL_MS),
            });
            self.processed = self.processed.saturating_add(1);
            if self.processed >= deletion_cap {
                self.outcome.has_more = true;
                scan.stopped = true;
                break;
            }
        }
        if candidates.is_empty() {
            return self.index_continue(scan);
        }
        let space = || NOTIFICATION_INBOX_KEYSPACE;
        let reads = (candidates.iter())
            .flat_map(|row| {
                [
                    (space(), row.direct.clone()),
                    (space(), row.transient.clone()),
                ]
            })
            .collect();
        self.state = PruneState::IndexRows { candidates, scan };
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn index_rows(
        &mut self,
        candidates: Vec<Candidate>,
        scan: Scan,
        values: Vec<Option<Value>>,
    ) -> Turn {
        let exists = |at: usize| values.get(at).is_some_and(Option::is_some);
        for (at, row) in candidates.into_iter().enumerate() {
            self.deletes.push((PRUNE_INDEX_KEYSPACE, row.index));
            let inbox = if exists(at * 2) {
                Some(row.direct)
            } else if exists(at * 2 + 1) {
                Some(row.transient)
            } else {
                None
            };
            match inbox {
                Some(key) => {
                    self.deletes.push((NOTIFICATION_INBOX_KEYSPACE, key));
                    self.outcome.expired = self.outcome.expired.saturating_add(1);
                }
                None => warn!("Deleting orphan notification prune index row"),
            }
        }
        self.index_continue(scan)
    }

    fn index_continue(&mut self, scan: Scan) -> Turn {
        match (scan.stopped, scan.next) {
            (false, Some(next)) => {
                self.page(PruneState::IndexPage, PRUNE_INDEX_KEYSPACE, Some(next))
            }
            _ => self.delete_index(),
        }
    }

    fn delete_index(&mut self) -> Turn {
        let deletes = std::mem::take(&mut self.deletes);
        if deletes.is_empty() {
            return self.page(PruneState::InboxPage, NOTIFICATION_INBOX_KEYSPACE, None);
        }
        self.state = PruneState::IndexDelete;
        Ok(Next::Call(IoCall::Delete(deletes)))
    }

    fn inbox_page(&mut self, rows: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        if rows.is_empty() {
            return self.page(PruneState::CutoffPage, NOTIFICATION_CUTOFF_KEYSPACE, None);
        }
        let mut deletes = Vec::new();
        for (key, value) in rows {
            if key.len() != 72 {
                warn!(key = ?key.as_ref(), "Skipping malformed notification inbox key during prune sweep");
                continue;
            }
            let recipient_prefix = &key.as_ref()[..48];
            if self.recipient.as_deref() != Some(recipient_prefix) {
                self.recipient = Some(recipient_prefix.to_vec());
                self.transient_seen = 0;
            }
            let record = match NotificationRecord::from_bytes(value.as_ref()) {
                Ok(record) => record,
                Err(error) => {
                    warn!(%error, key = ?key.as_ref(), "Skipping malformed notification inbox record during prune sweep");
                    continue;
                }
            };
            let index = || (PRUNE_INDEX_KEYSPACE, notification_prune_key(&record));
            if record.expires_at_ms() <= self.now_ms {
                deletes.push((NOTIFICATION_INBOX_KEYSPACE, key));
                deletes.push(index());
                self.outcome.expired = self.outcome.expired.saturating_add(1);
                continue;
            }
            if record.class == NotificationClass::Transient {
                self.transient_seen = self.transient_seen.saturating_add(1);
                if self.transient_seen > TRANSIENT_USER_CAP {
                    deletes.push((NOTIFICATION_INBOX_KEYSPACE, key));
                    deletes.push(index());
                    self.outcome.capped = self.outcome.capped.saturating_add(1);
                }
            }
        }
        if deletes.is_empty() {
            return self.inbox_after(next);
        }
        self.state = PruneState::InboxDelete { next };
        Ok(Next::Call(IoCall::Delete(deletes)))
    }

    fn inbox_after(&mut self, next: Option<Key>) -> Turn {
        match next {
            Some(next) => self.page(
                PruneState::InboxPage,
                NOTIFICATION_INBOX_KEYSPACE,
                Some(next),
            ),
            None => self.page(PruneState::CutoffPage, NOTIFICATION_CUTOFF_KEYSPACE, None),
        }
    }

    fn cutoff_page(&mut self, rows: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        let keys: Vec<Key> = (rows.into_iter())
            .filter(|(_, value)| cutoff_expired(Some(value), self.now_ms))
            .map(|(key, _)| key)
            .collect();
        if keys.is_empty() {
            return self.cutoff_after(next);
        }
        self.state = PruneState::Cutoff { next };
        let child = CutoffPruneOperation {
            keys,
            now_ms: self.now_ms,
            deleting: false,
        };
        Ok(Next::Call(IoCall::child(child)))
    }

    fn cutoff_after(&mut self, next: Option<Key>) -> Turn {
        match next {
            Some(next) => self.page(
                PruneState::CutoffPage,
                NOTIFICATION_CUTOFF_KEYSPACE,
                Some(next),
            ),
            None => Ok(Next::Done(std::mem::take(&mut self.outcome))),
        }
    }
}

/// Arms the prune timer at the first due row of the prune index, at the latest after the poll
/// interval. It only shortens a pending deadline, so the startup and re-arm passes never push it
/// later; a malformed first row is deleted and the timer fires at once.
#[derive(Debug, Default, PartialEq)]
pub struct RestorePruneOperation {
    now_ms: u64,
    state: RestoreState,
}

#[derive(Debug, Default, PartialEq)]
enum RestoreState {
    #[default]
    Scan,
    Delete,
    Arm,
}

impl Operation for RestorePruneOperation {
    type Output = ();
    type Error = IoError;

    /// Only a row with a malformed key is deleted, and nobody writes those.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        Ok(Next::Call(IoCall::Page {
            space: PRUNE_INDEX_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: None,
            limit: 1,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        match (&self.state, result) {
            (RestoreState::Scan, IoResult::Page { rows, .. }) => self.scanned(rows),
            (RestoreState::Delete, IoResult::Done) => self.arm(Duration::ZERO),
            (RestoreState::Arm, IoResult::Event(event))
                if matches!(*event, Event::Task(TaskEvent::TimerScheduled { .. })) =>
            {
                Ok(Next::Done(()))
            }
            (_, other) => Err(unexpected("a prune index page, delete or timer", &other)),
        }
    }
}

impl RestorePruneOperation {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms,
            state: RestoreState::Scan,
        }
    }

    fn arm(&mut self, after: Duration) -> Result<Next<()>, IoError> {
        self.state = RestoreState::Arm;
        let key = TaskKey::PruneNotifications;
        let arm = TaskEffect::ShortenTimer { key, after };
        Ok(Next::Call(IoCall::from(Effect::Task(arm))))
    }

    fn scanned(&mut self, rows: Vec<(Key, Value)>) -> Result<Next<()>, IoError> {
        let Some((key, _)) = rows.into_iter().next() else {
            return self.arm(NOTIFICATION_POLL_AFTER);
        };
        match parse_prune_key(key.as_ref()) {
            Ok((expires_at_ms, _, _)) => {
                let due = Duration::from_millis(expires_at_ms.saturating_sub(self.now_ms));
                self.arm(due.min(NOTIFICATION_POLL_AFTER))
            }
            Err(error) => {
                warn!(%error, key = ?key.as_ref(), "Deleting malformed notification prune index row during restore");
                self.state = RestoreState::Delete;
                let deletes = vec![(PRUNE_INDEX_KEYSPACE, key)];
                Ok(Next::Call(IoCall::Delete(deletes)))
            }
        }
    }
}

/// Deletes only the deletion times still outlived when read again inside its transaction, so
/// one a bucket deletion renewed meanwhile stays.
#[derive(Debug, PartialEq)]
struct CutoffPruneOperation {
    keys: Vec<Key>,
    now_ms: u64,
    deleting: bool,
}

impl Operation for CutoffPruneOperation {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let space = || NOTIFICATION_CUTOFF_KEYSPACE;
        let reads = self.keys.iter().map(|key| (space(), key.clone())).collect();
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        match (self.deleting, result) {
            (false, IoResult::Values(values)) => {
                let deletes: Vec<(KeySpace, Key)> = (std::mem::take(&mut self.keys).into_iter())
                    .zip(values)
                    .filter(|(_, value)| cutoff_expired(value.as_ref(), self.now_ms))
                    .map(|(key, _)| (NOTIFICATION_CUTOFF_KEYSPACE, key))
                    .collect();
                self.deleting = true;
                Ok(Next::Call(IoCall::Delete(deletes)))
            }
            (true, IoResult::Done) => Ok(Next::Done(())),
            (_, other) => Err(unexpected("a cutoff read or delete", &other)),
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// Whether a stored deletion time has outlived every notice it could drop; a malformed one has.
fn cutoff_expired(value: Option<&Value>, now_ms: u64) -> bool {
    let longest = DIRECT_TTL_MS.max(TRANSIENT_TTL_MS);
    value.is_some_and(|value| {
        <[u8; 8]>::try_from(value.as_ref())
            .ok()
            .map(u64::from_be_bytes)
            .is_none_or(|cutoff| cutoff.saturating_add(longest) <= now_ms)
    })
}

#[cfg(test)]
#[path = "prune_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "expiry_call_tests.rs"]
mod call_tests;
