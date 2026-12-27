//! Upserts notification records into the holder inbox and reports new recipients.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::{NOTIFICATION_CUTOFF_KEYSPACE, NOTIFICATION_INBOX_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::storage_entries::{inbox_delete_entries, inbox_update_entry, inbox_write_entries};
use aruna_core::structs::execution::notification::{
    InboxWriteOutcome, NotificationClass, NotificationKind, NotificationRecord, TRANSIENT_USER_CAP,
    notification_cutoff_key, notification_inbox_key, notification_inbox_prefix,
};
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use thiserror::Error;

use crate::notifications::unexpected;

type Turn = Result<Next<InboxWriteOutcome>, InboxError>;

#[derive(Debug, Error, PartialEq)]
pub enum InboxError {
    #[error("notification inbox upsert conflicted")]
    Conflict,
    #[error(transparent)]
    Storage(StorageError),
    #[error("stored notification record: {0}")]
    Decode(String),
    #[error("notification record could not be encoded: {0}")]
    Encode(String),
    #[error("notification transient count for recipient {0} exceeds cap {TRANSIENT_USER_CAP}")]
    TransientCap(UserId),
    #[error(transparent)]
    Io(IoError),
}

impl From<IoError> for InboxError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => InboxError::Conflict,
            IoError::Storage(StorageError::TransactionConflict) => InboxError::Conflict,
            IoError::Storage(error) => InboxError::Storage(error),
            error => InboxError::Io(error),
        }
    }
}

/// Idempotent holder-local upsert that skips stored keys, so a duplicate keeps a mark-read. A
/// bucket deletion removes its bucket's notices and keeps its time to drop late ones. It runs
/// in one write transaction, its own or that of an operation that runs its calls.
#[derive(Debug, PartialEq)]
pub struct UpsertInboxOperation {
    records: Vec<NotificationRecord>,
    state: UpsertState,
    kept: Vec<usize>,
    purges: Vec<usize>,
    deletes: Vec<(KeySpace, Key)>,
    times: BTreeMap<Key, u64>,
    pending: Vec<usize>,
    writes: Vec<(KeySpace, Key, Value)>,
    counts: Vec<(UserId, usize)>,
    outcome: InboxWriteOutcome,
}

#[derive(Debug, Default, PartialEq)]
enum UpsertState {
    /// Reads the deletion time of each notice's bucket.
    ReadCutoffs {
        checked: Vec<usize>,
    },
    /// Scans the inbox of `purges[at]` for the notices its bucket deletion removes.
    Purge {
        at: usize,
        scan: InboxScan,
    },
    /// Reads the stored deletion times the purges may raise.
    ReadTimes {
        times: Vec<(Key, u64)>,
    },
    WriteTimes,
    DeleteRows,
    ReadExisting,
    /// Collects the stored transient notices of `counts[at]`, the newest first.
    Count {
        at: usize,
        stored: Vec<NotificationRecord>,
        scan: InboxScan,
    },
    /// Deletes the notices that make room for the new ones.
    MakeRoom,
    #[default]
    WriteRows,
}

/// One paged scan of a recipient's inbox: the purge it serves, or the transient count.
#[derive(Debug, PartialEq)]
struct InboxScan {
    recipient: UserId,
    next: Option<Key>,
}

impl Operation for UpsertInboxOperation {
    type Output = InboxWriteOutcome;
    type Error = InboxError;

    fn first(&mut self) -> Turn {
        if self.records.is_empty() {
            return Ok(Next::Done(InboxWriteOutcome::default()));
        }
        self.read_cutoffs()
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match (std::mem::take(&mut self.state), result) {
            (UpsertState::ReadCutoffs { checked }, IoResult::Values(values)) => {
                for (at, value) in checked.into_iter().zip(values) {
                    self.keep(at, stored_time(value.as_ref()));
                }
                self.kept.sort_unstable();
                self.next_purge(0)
            }
            (UpsertState::Purge { at, scan }, IoResult::Page { rows, next }) => {
                self.purge_page(at, scan, rows, next)
            }
            (UpsertState::ReadTimes { times }, IoResult::Values(values)) => {
                self.write_times(times, values)
            }
            (UpsertState::WriteTimes, IoResult::Done) => self.delete_rows(),
            (UpsertState::DeleteRows, IoResult::Done) => self.read_existing(),
            (UpsertState::ReadExisting, IoResult::Values(values)) => self.plan_writes(values),
            (UpsertState::Count { at, stored, scan }, IoResult::Page { rows, next }) => {
                self.count_page(at, stored, scan, rows, next)
            }
            (UpsertState::MakeRoom, IoResult::Done) => self.write_rows(),
            (UpsertState::WriteRows, IoResult::Done) => {
                Ok(Next::Done(std::mem::take(&mut self.outcome)))
            }
            (_, other) => Err(unexpected("an inbox storage result", &other).into()),
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl UpsertInboxOperation {
    pub fn new(records: Vec<NotificationRecord>) -> Self {
        Self {
            records,
            state: UpsertState::default(),
            kept: Vec::new(),
            purges: Vec::new(),
            deletes: Vec::new(),
            times: BTreeMap::new(),
            pending: Vec::new(),
            writes: Vec::new(),
            counts: Vec::new(),
            outcome: InboxWriteOutcome::default(),
        }
    }

    fn read_cutoffs(&mut self) -> Turn {
        let (purges, rest): (Vec<usize>, Vec<usize>) = (0..self.records.len()).partition(|&at| {
            matches!(
                self.records[at].kind,
                NotificationKind::BucketDeleted { .. }
            )
        });
        self.purges = purges;
        let mut checked = Vec::new();
        let mut reads = Vec::new();
        for at in rest {
            match cutoff_key(&self.records[at]) {
                Some(key) => {
                    checked.push(at);
                    reads.push((NOTIFICATION_CUTOFF_KEYSPACE, key));
                }
                None => self.keep(at, None),
            }
        }
        if reads.is_empty() {
            return self.next_purge(0);
        }
        self.state = UpsertState::ReadCutoffs { checked };
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn keep(&mut self, at: usize, cutoff: Option<u64>) {
        let record = &self.records[at];
        let late = cutoff.is_some_and(|cutoff| record.created_at_ms <= cutoff);
        let purged = (self.purges.iter()).any(|&purge| self.records[purge].purges(record));
        if !late && !purged {
            self.kept.push(at);
        }
    }

    fn scan(&self, scan: &InboxScan, limit: usize) -> Turn {
        Ok(Next::Call(IoCall::Page {
            space: NOTIFICATION_INBOX_KEYSPACE,
            prefix: notification_inbox_prefix(scan.recipient),
            after: scan.next.clone(),
            limit,
        }))
    }

    fn next_purge(&mut self, at: usize) -> Turn {
        let Some(&purge) = self.purges.get(at) else {
            return self.read_times();
        };
        let scan = InboxScan {
            recipient: self.records[purge].recipient,
            next: None,
        };
        let turn = self.scan(&scan, TRANSIENT_USER_CAP);
        self.state = UpsertState::Purge { at, scan };
        turn
    }

    fn purge_page(
        &mut self,
        at: usize,
        scan: InboxScan,
        values: Vec<(Key, Value)>,
        next: Option<Key>,
    ) -> Turn {
        let purge = &self.records[self.purges[at]];
        let mut removed = 0;
        for (_, value) in values {
            let record = NotificationRecord::from_bytes(&value)
                .map_err(|error| InboxError::Decode(error.to_string()))?;
            if purge.purges(&record) {
                self.deletes.extend(inbox_delete_entries(&record));
                removed += 1;
            }
        }
        if removed > 0 && !self.outcome.recipients.contains(&purge.recipient) {
            self.outcome.recipients.push(purge.recipient);
        }
        self.outcome.purged += removed;
        if let Some(next) = next {
            let scan = InboxScan {
                recipient: scan.recipient,
                next: Some(next),
            };
            let turn = self.scan(&scan, TRANSIENT_USER_CAP);
            self.state = UpsertState::Purge { at, scan };
            return turn;
        }
        if let Some(key) = cutoff_key(purge) {
            let time = self.times.entry(key).or_insert(purge.created_at_ms);
            *time = (*time).max(purge.created_at_ms);
        }
        self.next_purge(at + 1)
    }

    fn read_times(&mut self) -> Turn {
        let times: Vec<(Key, u64)> = std::mem::take(&mut self.times).into_iter().collect();
        if times.is_empty() {
            return self.delete_rows();
        }
        let space = || NOTIFICATION_CUTOFF_KEYSPACE;
        let reads = times
            .iter()
            .map(|(key, _)| (space(), key.clone()))
            .collect();
        self.state = UpsertState::ReadTimes { times };
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn write_times(&mut self, times: Vec<(Key, u64)>, values: Vec<Option<Value>>) -> Turn {
        let mut writes = Vec::new();
        for ((key, time), stored) in times.into_iter().zip(values) {
            if stored_time(stored.as_ref()).is_none_or(|stored| stored < time) {
                let time = Value::from(time.to_be_bytes().to_vec());
                writes.push((NOTIFICATION_CUTOFF_KEYSPACE, key, time));
                self.outcome.cutoffs += 1;
            }
        }
        if writes.is_empty() {
            return self.delete_rows();
        }
        self.state = UpsertState::WriteTimes;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn delete_rows(&mut self) -> Turn {
        let deletes = std::mem::take(&mut self.deletes);
        if deletes.is_empty() {
            return self.read_existing();
        }
        self.state = UpsertState::DeleteRows;
        Ok(Next::Call(IoCall::Delete(deletes)))
    }

    fn read_existing(&mut self) -> Turn {
        if self.kept.is_empty() {
            return Ok(Next::Done(std::mem::take(&mut self.outcome)));
        }
        let reads = (self.kept.iter())
            .map(|&at| {
                let record = &self.records[at];
                let key = notification_inbox_key(
                    record.recipient,
                    record.created_at_ms,
                    record.notification_id,
                );
                (NOTIFICATION_INBOX_KEYSPACE, key)
            })
            .collect();
        self.state = UpsertState::ReadExisting;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn plan_writes(&mut self, values: Vec<Option<Value>>) -> Turn {
        let kept = std::mem::take(&mut self.kept);
        for (at, existing) in kept.into_iter().zip(values) {
            let record = &self.records[at];
            if let Some(bytes) = existing {
                self.outcome.held.push(record.clone());
                self.merge_read(at, &bytes)?;
                continue;
            }
            self.pending.push(at);
            if record.class == NotificationClass::Transient {
                match self
                    .counts
                    .iter_mut()
                    .find(|(user, _)| *user == record.recipient)
                {
                    Some((_, added)) => *added += 1,
                    None => self.counts.push((record.recipient, 1)),
                }
            }
        }
        self.counts.sort_by_key(|(user, _)| *user);
        self.next_count(0)
    }

    /// Keeps an existing read mark, or promotes an unread copy when a moved copy was read.
    fn merge_read(&mut self, at: usize, bytes: &Value) -> Result<(), InboxError> {
        let record = &self.records[at];
        let (Some(read_at), recipient) = (record.read_at_ms, record.recipient) else {
            return Ok(());
        };
        let Ok(mut stored) = NotificationRecord::from_bytes(bytes) else {
            return Ok(());
        };
        if stored.read_at_ms.is_some() {
            return Ok(());
        }
        stored.read_at_ms = Some(read_at);
        let update =
            inbox_update_entry(&stored).map_err(|error| InboxError::Encode(error.to_string()))?;
        self.writes.push(update);
        if !self.outcome.recipients.contains(&recipient) {
            self.outcome.recipients.push(recipient);
        }
        Ok(())
    }

    fn next_count(&mut self, at: usize) -> Turn {
        let Some(&(recipient, _)) = self.counts.get(at) else {
            return self.write_rows();
        };
        let scan = InboxScan {
            recipient,
            next: None,
        };
        let turn = self.scan(&scan, TRANSIENT_USER_CAP.saturating_add(1));
        let stored = Vec::new();
        self.state = UpsertState::Count { at, stored, scan };
        turn
    }

    fn count_page(
        &mut self,
        at: usize,
        mut stored: Vec<NotificationRecord>,
        scan: InboxScan,
        values: Vec<(Key, Value)>,
        next: Option<Key>,
    ) -> Turn {
        for (_, value) in values {
            let record = NotificationRecord::from_bytes(&value)
                .map_err(|error| InboxError::Decode(error.to_string()))?;
            if record.class == NotificationClass::Transient {
                stored.push(record);
            }
        }
        match next {
            Some(next) => {
                let scan = InboxScan {
                    recipient: scan.recipient,
                    next: Some(next),
                };
                let turn = self.scan(&scan, TRANSIENT_USER_CAP.saturating_add(1));
                self.state = UpsertState::Count { at, stored, scan };
                turn
            }
            None => self.make_room(at, stored),
        }
    }

    /// Drops what the new notices push over the cap: the oldest read ones, then the oldest unread.
    fn make_room(&mut self, at: usize, stored: Vec<NotificationRecord>) -> Turn {
        let (recipient, added) = self.counts[at];
        let excess = (stored.len() + added).saturating_sub(TRANSIENT_USER_CAP);
        if excess > 0 {
            let mut ranked = Vec::with_capacity(stored.len() + added);
            for (index, record) in stored.iter().enumerate() {
                ranked.push((cap_rank(record), CapSlot::Stored(index)));
            }
            for &index in &self.pending {
                let record = &self.records[index];
                if record.recipient == recipient && record.class == NotificationClass::Transient {
                    ranked.push((cap_rank(record), CapSlot::Added(index)));
                }
            }
            ranked.sort_unstable();
            let mut dropped = Vec::new();
            for (_, slot) in ranked.into_iter().take(excess) {
                match slot {
                    CapSlot::Stored(index) => {
                        let gone = inbox_delete_entries(&stored[index]);
                        self.writes
                            .retain(|(s, k, _)| !gone.iter().any(|(gs, gk)| gs == s && gk == k));
                        self.deletes.extend(gone);
                    }
                    CapSlot::Added(index) => dropped.push(index),
                }
            }
            if !dropped.is_empty() {
                self.pending.retain(|index| !dropped.contains(index));
            }
        }
        self.next_count(at + 1)
    }

    fn write_rows(&mut self) -> Turn {
        let deletes = std::mem::take(&mut self.deletes);
        if !deletes.is_empty() {
            self.state = UpsertState::MakeRoom;
            return Ok(Next::Call(IoCall::Delete(deletes)));
        }
        for at in std::mem::take(&mut self.pending) {
            let record = &self.records[at];
            let entries = inbox_write_entries(record)
                .map_err(|error| InboxError::Encode(error.to_string()))?;
            self.writes.extend(entries);
            self.outcome.written += 1;
            self.outcome.held.push(record.clone());
            if !self.outcome.recipients.contains(&record.recipient) {
                self.outcome.recipients.push(record.recipient);
            }
        }
        let writes = std::mem::take(&mut self.writes);
        if writes.is_empty() {
            return Ok(Next::Done(std::mem::take(&mut self.outcome)));
        }
        self.state = UpsertState::WriteRows;
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CapSlot {
    Stored(usize),
    Added(usize),
}

/// Eviction order: read before unread, oldest first, then larger id first.
fn cap_rank(record: &NotificationRecord) -> (bool, u64, std::cmp::Reverse<ulid::Ulid>) {
    (
        record.read_at_ms.is_none(),
        record.created_at_ms,
        std::cmp::Reverse(record.notification_id),
    )
}

/// The deletion cutoff row of the bucket a notice names, if it names one.
fn cutoff_key(record: &NotificationRecord) -> Option<Key> {
    let (node_id, bucket) = record.kind.bucket()?;
    Some(notification_cutoff_key(record.recipient, node_id, bucket))
}

/// A stored deletion time; a malformed one counts as none.
fn stored_time(value: Option<&Value>) -> Option<u64> {
    value
        .and_then(|value| <[u8; 8]>::try_from(value.as_ref()).ok())
        .map(u64::from_be_bytes)
}

#[cfg(test)]
#[path = "inbox_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "upsert_call_tests.rs"]
mod call_tests;
