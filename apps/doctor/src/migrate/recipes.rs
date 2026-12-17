//! Settles the plugin recipe tasks an upgrade from before layout 2 leaves outstanding as unknown,
//! since their job families go on every node that holds them and no holder can settle them later.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::install_work::{
    FinalState, SendBoundary, Summary, TaskRow, WORK_ROW, WorkKind, WorkRow, WorkState, task_key,
};
use aruna_core::keyspaces::PLUGIN_WORK_KEYSPACE;
use fjall::{OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use ulid::Ulid;

use super::{Rewrites, row_note, session_refs, trailing};
use crate::explorer::ExplorerError;

/// The layout that added the submitter's session. An upgrade from an older one deletes every job
/// family on the nodes that hold it, so no task of those families can settle afterwards.
const SESSION_LAYOUT: u32 = 2;

/// The work rows of recipe tasks that were dispatched, or whose send was marked, settled as
/// unknown at `now_ms` with the report their task row keeps. A run from layout 2 on settles none,
/// settled rows and other work stay as they are, and a row that does not read in full is noted.
pub(super) fn outstanding_tasks(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    layout_before: Option<u32>,
    now_ms: u64,
    unknown: &mut Vec<String>,
) -> Result<Rewrites, ExplorerError> {
    let mut settled = Rewrites {
        scanned: 0,
        rows: Vec::new(),
    };
    if layout_before.is_some_and(|layout| layout >= SESSION_LAYOUT) {
        return Ok(settled);
    }
    let read = db.read_tx();
    for entry in read.prefix(keyspace, [WORK_ROW]) {
        let (key, value) = entry.into_inner()?;
        settled.scanned += 1;
        // The reservation reads every work row, so one of no known shape keeps the old layout.
        let Ok(mut row) = session_refs::decode::<WorkRow>(&value, &[]) else {
            unknown.push(row_note(
                PLUGIN_WORK_KEYSPACE,
                &key,
                "matches no known shape",
            ));
            continue;
        };
        let marked = matches!(row.boundary, Some(SendBoundary::Sending { .. }));
        let open = row.state == WorkState::Dispatched || marked;
        if row.kind != WorkKind::Recipe || row.state == WorkState::Settled || !open {
            continue;
        }
        // A work row key is its kind, its install and its identity.
        let install = key.get(1..17).and_then(|id| <[u8; 16]>::try_from(id).ok());
        let Some(install) = install.map(Ulid::from_bytes) else {
            continue;
        };
        let task = read.get(keyspace, task_key(install, row.work_id))?;
        let mut summary = Summary::of(FinalState::Unknown);
        summary.target = row.target.clone();
        summary.message = Some("its job family was deleted by the storage upgrade".to_string());
        summary.report = task
            .and_then(|task| task_row(&task))
            .and_then(|task| task.report);
        (row.state, row.summary) = (WorkState::Settled, Some(summary));
        row.settled_ms = Some(now_ms);
        let bytes = postcard::to_allocvec(&row)
            .map_err(|error| ExplorerError::Decode(error.to_string()))?;
        settled.rows.push((key.to_vec(), bytes));
    }
    Ok(settled)
}

/// A task row in the current shape or as layout 1 stored it.
fn task_row(value: &[u8]) -> Option<TaskRow> {
    if let Ok(task) = session_refs::decode::<TaskRow>(value, &[]) {
        return Some(task);
    }
    let (_, layouts) = trailing::TASKS;
    layouts
        .iter()
        .find_map(|layout| session_refs::decode::<TaskRow>(value, layout).ok())
}

#[cfg(test)]
#[path = "recipes_tests.rs"]
mod tests;
