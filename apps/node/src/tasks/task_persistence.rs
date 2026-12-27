//! Restores the durable task timers into the task handle when the node starts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_clock::unix_timestamp_millis;
use aruna_core::effects::{IterStart, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::TASK_TIMER_KEYSPACE;
use aruna_core::task::{PersistedTaskTimer, TaskEvent, TaskKey};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::task_timers::{NO_ADMISSION, delete_malformed, hold_timer, read_timer};
use byteview::ByteView;
use tracing::warn;

const RESTORE_PAGE_SIZE: usize = 256;

/// Where a timer restoration stopped: the row after which a retry starts, and why.
#[derive(Debug)]
pub struct RestoreStopped {
    pub resume_after: Option<ByteView>,
    pub error: String,
}

/// Re-arms the persisted timers after the row `start_after`, page by page. A failed page or a
/// timer the scheduler refused stops it there, so a retry resumes without skipping a row. A timer
/// only moves earlier, so a retry never pushes back a newer live deadline.
pub async fn restore_task_timers(
    storage: &StorageHandle,
    task_handle: &TaskHandle,
    start_after: Option<ByteView>,
) -> Result<(), RestoreStopped> {
    let mut accepted = start_after;
    loop {
        let event = storage
            .send_storage_effect(StorageEffect::Iter {
                key_space: TASK_TIMER_KEYSPACE,
                prefix: None,
                start: accepted.clone().map(IterStart::After),
                limit: RESTORE_PAGE_SIZE,
                txn_id: None,
            })
            .await;
        let stopped = |resume_after, error| {
            Err(RestoreStopped {
                resume_after,
                error,
            })
        };
        let (values, next_start_after) = match event {
            Event::Storage(StorageEvent::IterResult {
                values,
                next_start_after,
            }) => (values, next_start_after),
            Event::Storage(StorageEvent::Error { error }) => {
                return stopped(accepted, error.to_string());
            }
            other => return stopped(accepted, format!("unexpected storage event: {other:?}")),
        };

        for (key_bytes, value) in values {
            match postcard::from_bytes::<PersistedTaskTimer>(&value) {
                Ok(record) => {
                    if let Err(message) = restore_timer(storage, task_handle, record).await {
                        return stopped(accepted, message);
                    }
                }
                Err(error) => {
                    warn!(error = %error, "Failed to decode persisted task timer");
                    if let Ok(key @ TaskKey::RecordAudit { .. }) =
                        postcard::from_bytes::<TaskKey>(&key_bytes)
                        && key.storage_key().is_ok_and(|stored| stored == key_bytes)
                    {
                        if let Err(message) = restore_audit(storage, task_handle, key).await {
                            return stopped(accepted, message);
                        }
                    } else if let Err(error) = delete_malformed(storage, key_bytes.clone()).await {
                        warn!(%error, "Failed to delete an undecodable persisted task timer");
                    }
                }
            }
            accepted = Some(key_bytes);
        }

        match next_start_after {
            Some(next) => accepted = Some(next),
            None => return Ok(()),
        }
    }
}

/// Arms the timer of a row the page read, as its row stands under the key's change lock: a row a
/// cancellation removed since stays unarmed, and a reset row arms at its new deadline.
async fn restore_timer(
    storage: &StorageHandle,
    task_handle: &TaskHandle,
    record: PersistedTaskTimer,
) -> Result<(), String> {
    let _held = hold_timer(&record.key).await;
    let Some(current) = read_timer(storage, &record.key)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    let now_ms = unix_timestamp_millis();
    let after = Duration::from_millis(current.due_unix_millis.saturating_sub(now_ms));
    // The row already exists, so its own admission arms the wake and its firing deletes it.
    let admission = current.admission;
    match task_handle
        .shorten_owned(current.key, after, admission)
        .await
    {
        (Event::Task(TaskEvent::Error { message, .. }), _) => Err(message),
        _ => Ok(()),
    }
}

/// Arms an audit retry whose row value stopped decoding, keeping its row until the record stores.
async fn restore_audit(
    storage: &StorageHandle,
    task_handle: &TaskHandle,
    key: TaskKey,
) -> Result<(), String> {
    let _held = hold_timer(&key).await;
    let row_key = key.storage_key().map_err(|error| error.to_string())?;
    let read = StorageEffect::Read {
        key_space: TASK_TIMER_KEYSPACE,
        key: row_key,
        txn_id: None,
    };
    let value = match storage.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value,
        Event::Storage(StorageEvent::Error { error }) => return Err(error.to_string()),
        other => return Err(format!("unexpected storage event: {other:?}")),
    };
    let Some(bytes) = value else {
        return Ok(());
    };
    let (after, admission) = match postcard::from_bytes::<PersistedTaskTimer>(&bytes) {
        Ok(current) => (
            Duration::from_millis(
                current
                    .due_unix_millis
                    .saturating_sub(unix_timestamp_millis()),
            ),
            current.admission,
        ),
        Err(_) => (Duration::ZERO, NO_ADMISSION),
    };
    match task_handle.shorten_owned(key, after, admission).await {
        (Event::Task(TaskEvent::Error { message, .. }), _) => Err(message),
        _ => Ok(()),
    }
}

#[cfg(test)]
#[path = "task_persistence_tests.rs"]
mod tests;
