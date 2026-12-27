//! Reads, deletes and retimes the document sync outbox records waiting for publication.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentOutboxRecord;
use aruna_core::document_apply::{ApplyError, Step};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{OUTBOX_INDEX_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::row_plan::{NeedsRows, PlanRows, PlanStop, Planned, RowPlan};
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_core::types::{Key, KeySpace};
use byteview::ByteView;
use tracing::warn;

use crate::sync::outbox::record::{
    ADMIN_OUTBOX_PREFIX, outbox_stream_prefixes, revocation_index_key,
};

/// One stored outbox record; a row that does not decode is an error.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadOutboxPlan {
    pub key: Vec<u8>,
}

impl RowPlan for ReadOutboxPlan {
    type Output = Option<DocumentOutboxRecord>;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<Self::Output>> {
        let record = rows
            .read(SYNC_OUTBOX_KEYSPACE, self.key.clone())?
            .map(|bytes| postcard::from_bytes::<DocumentOutboxRecord>(&bytes))
            .transpose()
            .map_err(|error| ApplyError::Failed(error.to_string()))?;
        Ok(Planned::output(record))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::None
    }
}

#[derive(Debug, PartialEq)]
pub struct OutboxReadBatch {
    pub records: Vec<(Vec<u8>, DocumentOutboxRecord)>,
    /// The rows the page read, decoded or not; the invocation limits charge them.
    pub scanned: usize,
    pub has_more: bool,
    pub next_start_after: Option<Vec<u8>>,
}

/// One page of outbox records; rows that do not decode are deleted on the way.
#[derive(Clone, Debug, PartialEq)]
pub struct OutboxPagePlan {
    pub prefix: Vec<u8>,
    pub start_after: Option<Vec<u8>>,
    pub limit: usize,
}

impl RowPlan for OutboxPagePlan {
    type Output = OutboxReadBatch;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<OutboxReadBatch>> {
        let values = rows.scan_after(
            SYNC_OUTBOX_KEYSPACE,
            Some(ByteView::from(self.prefix.clone())),
            self.start_after.clone().map(ByteView::from),
            self.limit.saturating_add(1),
        )?;
        let has_more = values.len() > self.limit;
        let page: Vec<_> = values.into_iter().take(self.limit).collect();
        let scanned = page.len();
        let next_start_after = page.last().map(|(key, _)| key.to_vec());
        let mut records = Vec::with_capacity(page.len());
        let mut malformed = Vec::new();
        for (key, value) in page {
            match postcard::from_bytes::<DocumentOutboxRecord>(&value) {
                Ok(record) => records.push((key.to_vec(), record)),
                Err(_) => malformed.push(key.to_vec()),
            }
        }
        let deletes = outbox_deletes(rows, &malformed)?;
        for key in &malformed {
            warn!(key = ?key, "Deleting malformed document sync outbox record");
        }
        let batch = OutboxReadBatch {
            records,
            scanned,
            has_more,
            next_start_after,
        };
        Ok(Planned::changes(batch, deletes, Vec::new()))
    }

    /// A record is stored once under its key, so the rows read are the rows deleted.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }
}

/// Deletes outbox records with the revocation index row each admin record owns.
#[derive(Clone, Debug, PartialEq)]
pub struct DeleteOutboxPlan {
    pub keys: Vec<Vec<u8>>,
}

impl RowPlan for DeleteOutboxPlan {
    type Output = ();
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<()>> {
        let deletes = outbox_deletes(rows, &self.keys)?;
        Ok(Planned::changes((), deletes, Vec::new()))
    }

    /// A record is stored once under its key, so the rows read are the rows deleted.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }
}

/// The last key of every outbox stream that holds a record, with the stream's prefix.
#[derive(Debug, Default, PartialEq)]
pub struct OutboxTailsOperation {
    position: usize,
    tails: Vec<(Vec<u8>, Vec<u8>)>,
}

impl Operation for OutboxTailsOperation {
    type Output = Vec<(Vec<u8>, Vec<u8>)>;
    type Error = ApplyError;

    fn first(&mut self) -> Result<Next<Self::Output>, ApplyError> {
        Ok(self.advance())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, ApplyError> {
        let values = match result.event()? {
            Event::Storage(StorageEvent::IterResult { values, .. }) => values,
            Event::Storage(StorageEvent::Error { error }) => {
                return Err(ApplyError::Storage(error));
            }
            other => {
                return Err(IoError::Unexpected {
                    expected: "StorageEvent::IterResult",
                    got: other.label(),
                }
                .into());
            }
        };
        if let (Some(prefix), Some((key, _))) = (
            outbox_stream_prefixes().get(self.position),
            values.into_iter().next(),
        ) {
            self.tails.push((prefix.to_vec(), key.to_vec()));
        }
        self.position += 1;
        Ok(self.advance())
    }
}

impl OutboxTailsOperation {
    pub fn new() -> Self {
        Self::default()
    }

    fn advance(&mut self) -> Next<Vec<(Vec<u8>, Vec<u8>)>> {
        let Some(prefix) = outbox_stream_prefixes().get(self.position).copied() else {
            return Next::Done(std::mem::take(&mut self.tails));
        };
        let last = StorageEffect::Last {
            key_space: SYNC_OUTBOX_KEYSPACE,
            prefix: Some(prefix.to_vec().into()),
            txn_id: None,
        };
        Next::Call(IoCall::Effect(Box::new(Effect::Storage(last))))
    }
}

/// Arms the outbox drain when any record waits, unless it is armed or running already.
#[derive(Debug, Default, PartialEq)]
pub struct OutboxTimerOperation {
    arming: bool,
}

impl Operation for OutboxTimerOperation {
    type Output = ();
    type Error = ApplyError;

    fn first(&mut self) -> Result<Next<()>, ApplyError> {
        Ok(Next::Call(IoCall::Page {
            space: SYNC_OUTBOX_KEYSPACE,
            prefix: ByteView::from(Vec::new()),
            after: None,
            limit: 1,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, ApplyError> {
        if self.arming {
            return match result.event()? {
                Event::Task(TaskEvent::Error { message, .. }) => Err(ApplyError::Failed(message)),
                _ => Ok(Next::Done(())),
            };
        }
        let (rows, _) = result.page()?;
        if rows.is_empty() {
            return Ok(Next::Done(()));
        }
        self.arming = true;
        let arm = Effect::Task(TaskEffect::ScheduleIdleTimer {
            key: TaskKey::DrainSyncOutbox,
            after: Duration::ZERO,
        });
        Ok(Next::Call(IoCall::Effect(Box::new(arm))))
    }
}

impl OutboxTimerOperation {
    pub fn new() -> Self {
        Self::default()
    }
}

fn outbox_deletes(rows: &mut PlanRows, keys: &[Vec<u8>]) -> Step<Vec<(KeySpace, Key)>> {
    let mut deletes = Vec::with_capacity(keys.len());
    let mut waiting = false;
    for key in keys {
        match index_row(rows, key) {
            Ok(index_key) => {
                deletes.push((SYNC_OUTBOX_KEYSPACE, ByteView::from(key.clone())));
                deletes.extend(index_key.map(|index_key| (OUTBOX_INDEX_KEYSPACE, index_key)));
            }
            Err(PlanStop::NeedsRows) => waiting = true,
            Err(stop) => return Err(stop),
        }
    }
    if waiting {
        return Err(NeedsRows.into());
    }
    Ok(deletes)
}

/// The existing index row of an admin record; a malformed value can clear only its own row.
fn index_row(rows: &mut PlanRows, key: &[u8]) -> Step<Option<Key>> {
    if !key.starts_with(ADMIN_OUTBOX_PREFIX) {
        return Ok(None);
    }
    let Some(value) = rows.read(SYNC_OUTBOX_KEYSPACE, key.to_vec())? else {
        return Ok(None);
    };
    let index_key = match postcard::from_bytes::<DocumentOutboxRecord>(&value) {
        Ok(record) => revocation_index_key(&record),
        Err(_) => Some(ByteView::from(key.to_vec())),
    };
    let Some(index_key) = index_key else {
        return Ok(None);
    };
    Ok(rows
        .read(OUTBOX_INDEX_KEYSPACE, index_key.clone())?
        .map(|_| index_key))
}

#[cfg(test)]
#[path = "document_outbox_tests.rs"]
mod tests;
