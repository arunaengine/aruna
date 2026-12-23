//! Joins the calls that the members of a set make at the same time, outside a transaction, into
//! few storage calls, and hands each member its own answer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Instant;

use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::types::{Key, KeySpace, Value};
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use super::handle::StorageHandle;
use super::metrics::{InFlightGuard, record_storage_call};
use super::records::run_read;
use super::worker::Store;

/// The threads one round of joined reads uses at most, and the reads worth one of them.
const READ_THREADS: usize = 4;
const THREAD_READS: usize = 32;

tokio::task_local! {
    static SET: Arc<JoinedCalls>;
}

/// One call of a member that waits for its answer.
pub type Waiting = (StorageEffect, oneshot::Sender<StorageEvent>);

/// The calls the members of one set wait for. Whoever drives the members takes them once none
/// of the members can go on, and sends them with [`StorageHandle::answer_set`].
#[derive(Debug, Default)]
pub struct JoinedCalls(Mutex<Vec<Waiting>>);

impl JoinedCalls {
    /// Runs `members`, whose calls outside a transaction wait here from now on.
    pub async fn scope<F: Future>(self: &Arc<Self>, members: F) -> F::Output {
        SET.scope(self.clone(), members).await
    }

    /// The calls that wait now.
    pub fn take(&self) -> Vec<Waiting> {
        std::mem::take(&mut self.0.lock())
    }
}

impl StorageHandle {
    /// Sends the taken calls: the reads together, the writes as one commit and the deletes as
    /// another. No member waits for a second call, so these are in no order among each other.
    pub async fn answer_set(&self, calls: Vec<Waiting>) {
        let (mut reads, mut changes) = (Vec::new(), Vec::new());
        for call in calls {
            match call.0 {
                StorageEffect::BatchWrite { .. } | StorageEffect::BatchDelete { .. } => {
                    changes.push(call)
                }
                _ => reads.push(call),
            }
        }
        tokio::join!(self.answer_reads(reads), self.answer_changes(changes));
    }

    async fn answer_reads(&self, mut calls: Vec<Waiting>) {
        // A single read keeps to its lane; a store without its own database answers each alone.
        let database = self.database().filter(|_| calls.len() > 1);
        let Some(database) = database else {
            for (effect, answer) in calls {
                let _ = answer.send(self.dispatch_alone(effect).await);
            }
            return;
        };
        let store = Store::new(database);
        let part = calls.len().div_ceil(READ_THREADS).max(THREAD_READS);
        let mut threads = JoinSet::new();
        while !calls.is_empty() {
            let rest = calls.split_off(calls.len().min(part));
            let part = std::mem::replace(&mut calls, rest);
            let (handle, store) = (self.clone(), store.clone());
            let in_flight = InFlightGuard::acquire(&self.metrics);
            let asked = Instant::now();
            threads.spawn_blocking(move || {
                let (waited, started) = (asked.elapsed(), Instant::now());
                for (effect, answer) in part {
                    let event = run_read(&store, None, effect);
                    let _ = answer.send(handle.observe_storage_event(event));
                }
                drop(in_flight);
                record_storage_call("joined_reads", None, waited, started.elapsed());
            });
        }
        while threads.join_next().await.is_some() {}
    }

    async fn answer_changes(&self, calls: Vec<Waiting>) {
        let (mut writes, mut deletes) = (Vec::new(), Vec::new());
        let (mut written, mut deleted) = (Vec::new(), Vec::new());
        for (effect, answer) in calls {
            match effect {
                StorageEffect::BatchWrite { writes: rows, .. } => {
                    written.push((row_keys(&rows), answer));
                    writes.extend(rows);
                }
                StorageEffect::BatchDelete { deletes: rows, .. } => {
                    deleted.push((rows.clone(), answer));
                    deletes.extend(rows);
                }
                _ => {}
            }
        }
        if !written.is_empty() {
            let txn_id = None;
            let effect = StorageEffect::BatchWrite { writes, txn_id };
            let event = self.dispatch_alone(effect).await;
            settle(event, written, |entries| StorageEvent::BatchWriteResult {
                entries,
            });
        }
        if !deleted.is_empty() {
            let txn_id = None;
            let effect = StorageEffect::BatchDelete { deletes, txn_id };
            let event = self.dispatch_alone(effect).await;
            settle(event, deleted, |entries| StorageEvent::BatchDeleteResult {
                entries,
            });
        }
    }
}

type RowKeys = Vec<(KeySpace, Key)>;

fn row_keys(rows: &[(KeySpace, Key, Value)]) -> RowKeys {
    (rows.iter())
        .map(|(space, key, _)| (*space, key.clone()))
        .collect()
}

/// Answers each member of one commit: all with its failure, or each with its own rows.
fn settle(
    event: StorageEvent,
    members: Vec<(RowKeys, oneshot::Sender<StorageEvent>)>,
    done: impl Fn(RowKeys) -> StorageEvent,
) {
    let failure = match event {
        StorageEvent::Error { error } => Some(error),
        _ => None,
    };
    for (rows, answer) in members {
        let _ = answer.send(match &failure {
            Some(error) => StorageEvent::Error {
                error: error.clone(),
            },
            None => done(rows),
        });
    }
}

/// Leaves a call of a set member to the next joined one and gives the receiver of its answer.
/// Gives back every other call.
pub(super) fn join_call(
    effect: StorageEffect,
) -> ControlFlow<oneshot::Receiver<StorageEvent>, StorageEffect> {
    if !joins(&effect) {
        return ControlFlow::Continue(effect);
    }
    let Ok(set) = SET.try_with(Arc::clone) else {
        return ControlFlow::Continue(effect);
    };
    let (sender, answer) = oneshot::channel();
    set.0.lock().push((effect, sender));
    ControlFlow::Break(answer)
}

/// Whether a call may wait for others. A change only as a batch, which is all or nothing already.
fn joins(effect: &StorageEffect) -> bool {
    matches!(
        effect,
        StorageEffect::Read { txn_id: None, .. }
            | StorageEffect::BatchRead { txn_id: None, .. }
            | StorageEffect::Iter { txn_id: None, .. }
            | StorageEffect::Last { txn_id: None, .. }
            | StorageEffect::BatchWrite { txn_id: None, .. }
            | StorageEffect::BatchDelete { txn_id: None, .. }
    )
}
