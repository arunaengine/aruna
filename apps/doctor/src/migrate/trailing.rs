//! Rewrites, in batches, rows whose record gained trailing fields; a missing field reads as none
//! or false.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::session_refs::{self, Layout};
use super::{decode_error, row_note};
use crate::explorer::ExplorerError;
use aruna_core::keyspaces::{
    ADMIN_AUDIT_KEYSPACE, APPLETS_KEYSPACE, HARVEST_SOURCE_KEYSPACE, IMPORT_INTENT_KEYSPACE,
    MIRROR_REPAIR_KEYSPACE, PLUGIN_WORK_KEYSPACE, SYNC_OUTBOX_KEYSPACE, TASK_TIMER_KEYSPACE,
    WORKFLOW_KEYSPACE, WORKFLOW_RUN_KEYSPACE, WORKFLOW_TASK_KEYSPACE,
};
use fjall::{OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::ops::Bound;

/// A keyspace and the stored field counts of its record's older layouts, newest first.
pub(super) type Shapes = (&'static str, &'static [Layout]);

/// Admin audit rows before `secret_use` (alpha.188), before `plugin`, and before `secret`.
pub(super) const AUDIT: Shapes = (
    ADMIN_AUDIT_KEYSPACE,
    &[
        &[("AdminAuditRecord", 8)],
        &[("AdminAuditRecord", 7)],
        &[("AdminAuditRecord", 6)],
    ],
);
/// Harvest sources before `last_job`.
pub(super) const HARVEST: Shapes = (HARVEST_SOURCE_KEYSPACE, &[&[("HarvestSource", 12)]]);
/// Pending sync mirror repairs before `rollback`.
pub(super) const MIRROR: Shapes = (MIRROR_REPAIR_KEYSPACE, &[&[("SyncMirrorRecord", 5)]]);
/// Queued document publishes before `incarnation`: none, as for a first write.
pub(super) const OUTBOX: Shapes = (SYNC_OUTBOX_KEYSPACE, &[&[("DocumentOutboxRecord", 9)]]);
/// Persisted timers before `admission`: no scheduler admission, so the restored wake owns them.
pub(super) const TIMERS: Shapes = (TASK_TIMER_KEYSPACE, &[&[("PersistedTaskTimer", 2)]]);
/// Workflow tasks before `command`, `image` and `image_digest` (alpha.214).
pub(super) const WORKFLOW_TASKS: Shapes =
    (WORKFLOW_TASK_KEYSPACE, &[&[("WorkflowTaskRecord", 25)]]);
/// Workflows before `automation_id`.
pub(super) const WORKFLOWS: Shapes = (WORKFLOW_KEYSPACE, &[&[("WorkflowRecord", 11)]]);
/// Workflow runs of layout 1, without the run's session and with read grants without one, and
/// runs before the trailing applet, automation, limit, pin and secret fields, newest first.
pub(super) const WORKFLOW_RUNS: Shapes = (
    WORKFLOW_RUN_KEYSPACE,
    &[
        &[("WorkflowRunRecord", 42), ("ReadGrant", 8)],
        &[("WorkflowRunRecord", 41), ("ReadGrant", 8)],
        &[("WorkflowRunRecord", 40), ("ReadGrant", 8)],
        &[("WorkflowRunRecord", 39), ("ReadGrant", 8)],
        &[("WorkflowRunRecord", 38), ("ReadGrant", 8)],
        &[("WorkflowRunRecord", 37), ("ReadGrant", 8)],
        &[("WorkflowRunRecord", 36), ("ReadGrant", 8)],
        &[("WorkflowRunRecord", 35), ("ReadGrant", 8)],
        &[("WorkflowRunRecord", 34), ("ReadGrant", 8)],
        &[("WorkflowRunRecord", 33), ("ReadGrant", 8)],
    ],
);
/// Plugin task rows whose request's input grants lack the session (layout 1).
pub(super) const TASKS: Shapes = (PLUGIN_WORK_KEYSPACE, &[&[("ReadGrant", 8)]]);
/// Backend import write intents before `condition` and `refused`.
pub(super) const IMPORT_INTENTS: Shapes = (
    IMPORT_INTENT_KEYSPACE,
    &[&[("WriteIntent", 7)], &[("WriteIntent", 6)]],
);
/// Applets before `automations` and `Limits::active_runs`.
pub(super) const APPLETS: Shapes = (
    APPLETS_KEYSPACE,
    &[
        &[("Applet", 23), ("Limits", 7)],
        &[("Applet", 23)],
        &[("Limits", 7)],
    ],
);

/// Rows read, and rewritten at most, per transaction.
const BATCH_ROWS: usize = 1024;

/// Rows read and rewritten in one keyspace.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Counts {
    pub(super) scanned: usize,
    pub(super) rewritten: usize,
}

/// Rows of `T` in an older layout gain the missing fields; current rows stay as they are. Rows
/// that match no layout are added to `unknown` and left unchanged.
pub(super) fn missing_fields<T: Serialize + DeserializeOwned>(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    shapes: Shapes,
    unknown: &mut Vec<String>,
) -> Result<Counts, ExplorerError> {
    batched_prefix::<T>(db, keyspace, shapes, None, BATCH_ROWS, unknown)
}

/// Like [`missing_fields`], restricted to keys starting with `prefix`.
pub(super) fn missing_fields_prefix<T: Serialize + DeserializeOwned>(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    shapes: Shapes,
    prefix: &[u8],
    unknown: &mut Vec<String>,
) -> Result<Counts, ExplorerError> {
    batched_prefix::<T>(db, keyspace, shapes, Some(prefix), BATCH_ROWS, unknown)
}

fn batched_prefix<T: Serialize + DeserializeOwned>(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    shapes: Shapes,
    prefix: Option<&[u8]>,
    size: usize,
    unknown: &mut Vec<String>,
) -> Result<Counts, ExplorerError> {
    let mut counts = Counts::default();
    let mut after = None;
    loop {
        after = next_batch_prefix::<T>(
            db,
            keyspace,
            shapes,
            prefix,
            (after, size),
            &mut counts,
            unknown,
        )?;
        if after.is_none() {
            return Ok(counts);
        }
    }
}

/// Rewrites up to `size` rows after `after`, restricted to `prefix` when present, in one commit.
fn next_batch_prefix<T: Serialize + DeserializeOwned>(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    (name, layouts): Shapes,
    prefix: Option<&[u8]>,
    (after, size): (Option<Vec<u8>>, usize),
    counts: &mut Counts,
    unknown: &mut Vec<String>,
) -> Result<Option<Vec<u8>>, ExplorerError> {
    let start = match (after, prefix) {
        (Some(last), _) => Bound::Excluded(last),
        (None, Some(prefix)) => Bound::Included(prefix.to_vec()),
        (None, None) => Bound::Unbounded,
    };
    let mut rows = Vec::new();
    let mut read = 0;
    let mut last = None;
    let mut exhausted = false;
    for entry in db
        .read_tx()
        .range(keyspace, (start, Bound::Unbounded))
        .take(size)
    {
        let (key, value) = entry.into_inner()?;
        if prefix.is_some_and(|prefix| !key.starts_with(prefix)) {
            exhausted = true;
            break;
        }
        read += 1;
        match classify::<T>(&value, layouts) {
            Row::Current => {}
            Row::Older(record) => {
                let bytes = postcard::to_allocvec(&record)
                    .map_err(|error| decode_error(name, &key, error))?;
                rows.push((key.to_vec(), bytes));
            }
            Row::Unknown => unknown.push(row_note(name, &key, "matches no known shape")),
        }
        last = Some(key.to_vec());
    }
    counts.scanned += read;
    counts.rewritten += rows.len();
    if !rows.is_empty() {
        let mut txn = db.write_tx()?;
        for (key, value) in rows {
            txn.insert(keyspace.clone(), key, value);
        }
        txn.commit()?.map_err(|_| {
            ExplorerError::Decode("migration conflicted with a running node".to_string())
        })?;
    }
    Ok(last.filter(|_| !exhausted && read == size))
}

/// What one stored row is, read with all of its bytes.
#[derive(Debug, PartialEq)]
enum Row<T> {
    Current,
    Older(T),
    Unknown,
}

fn classify<T: DeserializeOwned>(value: &[u8], layouts: &[Layout]) -> Row<T> {
    if session_refs::decode::<T>(value, &[]).is_ok() {
        return Row::Current;
    }
    layouts
        .iter()
        .find_map(|layout| session_refs::decode::<T>(value, layout).ok())
        .map_or(Row::Unknown, Row::Older)
}

#[cfg(test)]
fn batched<T: Serialize + DeserializeOwned>(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    shapes: Shapes,
    size: usize,
    unknown: &mut Vec<String>,
) -> Result<Counts, ExplorerError> {
    batched_prefix::<T>(db, keyspace, shapes, None, size, unknown)
}

/// Rewrites up to `size` rows after the key `after` in one commit. Returns the last key read
/// while more rows may follow.
#[cfg(test)]
fn next_batch<T: Serialize + DeserializeOwned>(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    shapes: Shapes,
    batch: (Option<Vec<u8>>, usize),
    counts: &mut Counts,
    unknown: &mut Vec<String>,
) -> Result<Option<Vec<u8>>, ExplorerError> {
    next_batch_prefix::<T>(db, keyspace, shapes, None, batch, counts, unknown)
}

#[cfg(test)]
#[path = "trailing_tests.rs"]
mod tests;
