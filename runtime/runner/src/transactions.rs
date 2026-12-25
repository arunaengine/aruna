//! Tracks the storage transactions of a run and aborts or hands off the ones it leaves open.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::metadata::{MetadataEffect, MetadataEvent};
use aruna_core::types::{Effects, TxnId};
use aruna_storage::storage;
use std::collections::{BTreeMap, VecDeque};
use tracing::{error, warn};

use super::{DriverContext, SUBOP_CLEANUP_TIMEOUT};
use crate::effect_adapters;

pub(super) const MAX_TRACKED_TRANSACTIONS: usize = 32;

/// The per-transaction lifecycle the tracker keeps explicit. A state is never
/// collapsed into a finished boolean: an unknown commit outcome stays unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TransactionState {
    /// Started and neither committed nor aborted yet.
    Open,
    /// A commit returned an error that leaves the outcome unknown; no later
    /// abort may run, and storage owns the handoff.
    CommitUnknown,
    /// An abort failed; cleanup may retry it once.
    AbortFailed,
}

#[derive(Clone, Copy)]
pub(super) enum TransactionEffect {
    Start,
    Commit(TxnId),
    Abort(TxnId),
}

pub(super) fn transaction_effect(effect: &Effect) -> Option<TransactionEffect> {
    let storage_effect = match effect {
        Effect::Storage(effect) => effect,
        // Staged graph changes answer the transaction they are in.
        Effect::Metadata(MetadataEffect::StageGraphs { .. }) => {
            return Some(TransactionEffect::Start);
        }
        _ => return None,
    };
    match storage_effect {
        // A usage rebuild's begin answers the snapshot it opened.
        StorageEffect::StartTransaction { .. } | StorageEffect::BeginUsageRebuild { .. } => {
            Some(TransactionEffect::Start)
        }
        StorageEffect::CommitTransaction { txn_id } => Some(TransactionEffect::Commit(*txn_id)),
        StorageEffect::AbortTransaction { txn_id } => Some(TransactionEffect::Abort(*txn_id)),
        _ => None,
    }
}

/// Whether one effect/event pair is a commit acknowledgement for that effect's
/// own transaction. An acknowledgement is what later allows an abort after
/// commit, so it is recorded separately from the tracker's states.
pub(super) fn commit_done(transaction: Option<TransactionEffect>, event: &Event) -> bool {
    matches!(
        (transaction, event),
        (
            Some(TransactionEffect::Commit(txn_id)),
            Event::Storage(StorageEvent::TransactionCommitted {
                txn_id: committed,
                ..
            })
        ) if txn_id == *committed
    )
}

#[derive(Default)]
pub(super) struct TransactionTracker {
    pub(super) states: BTreeMap<TxnId, TransactionState>,
    owner: Option<storage::handle::StorageHandle>,
}

impl TransactionTracker {
    pub(super) fn new(owner: storage::handle::StorageHandle) -> Self {
        Self {
            states: BTreeMap::new(),
            owner: Some(owner),
        }
    }

    pub(super) fn reject_start(&self, effect: Option<TransactionEffect>) -> bool {
        matches!(effect, Some(TransactionEffect::Start))
            && self.states.len() >= MAX_TRACKED_TRANSACTIONS
    }

    pub(super) fn observe(&mut self, effect: Option<TransactionEffect>, event: &Event) {
        match (effect, event) {
            (
                Some(TransactionEffect::Start),
                Event::Storage(StorageEvent::TransactionStarted { txn_id })
                | Event::Metadata(MetadataEvent::GraphsStaged { txn_id, .. }),
            ) => {
                if self.states.len() < MAX_TRACKED_TRANSACTIONS {
                    self.states.insert(*txn_id, TransactionState::Open);
                } else {
                    warn!(%txn_id, "Transaction tracker observed an unexpected start");
                }
            }
            (
                Some(TransactionEffect::Commit(txn_id)),
                Event::Storage(StorageEvent::TransactionCommitted {
                    txn_id: committed, ..
                }),
            ) if txn_id == *committed => {
                self.states.remove(&txn_id);
            }
            (
                Some(TransactionEffect::Commit(txn_id)),
                Event::Storage(StorageEvent::Error {
                    error:
                        StorageError::TransactionConflict
                        | StorageError::TransactionNotFound
                        | StorageError::RolledBack(_),
                }),
            ) => {
                self.states.remove(&txn_id);
            }
            (
                Some(TransactionEffect::Commit(txn_id)),
                Event::Storage(StorageEvent::Error {
                    error:
                        StorageError::QueueFull | StorageError::CleanupCapacity | StorageError::Closed,
                }),
            ) => {
                if self.states.contains_key(&txn_id) {
                    self.states.insert(txn_id, TransactionState::Open);
                }
            }
            (
                Some(TransactionEffect::Commit(txn_id)),
                Event::Storage(StorageEvent::Error { .. }),
            ) => {
                if self.states.contains_key(&txn_id) {
                    self.states.insert(txn_id, TransactionState::CommitUnknown);
                }
            }
            (
                Some(TransactionEffect::Abort(txn_id)),
                Event::Storage(StorageEvent::TransactionAborted { txn_id: aborted }),
            ) if txn_id == *aborted => {
                self.states.remove(&txn_id);
            }
            (
                Some(TransactionEffect::Abort(txn_id)),
                Event::Storage(StorageEvent::Error {
                    error: StorageError::TransactionNotFound,
                }),
            ) => {
                self.states.remove(&txn_id);
            }
            (
                Some(TransactionEffect::Abort(txn_id)),
                Event::Storage(StorageEvent::Error { .. }),
            ) if self.states.contains_key(&txn_id) => {
                self.states.insert(txn_id, TransactionState::AbortFailed);
            }
            _ => {}
        }
    }

    pub(super) fn pending(&self) -> Vec<(TxnId, TransactionState)> {
        self.states
            .iter()
            .filter_map(|(txn_id, state)| {
                (!self.blocked_abort(*txn_id)).then_some((*txn_id, *state))
            })
            .collect()
    }

    pub(super) fn blocked_abort(&self, txn_id: TxnId) -> bool {
        matches!(
            self.states.get(&txn_id),
            Some(TransactionState::CommitUnknown)
        ) || self
            .owner
            .as_ref()
            .is_some_and(|owner| owner.commit_unknown(txn_id))
    }

    fn retain(&self, txn_id: TxnId, state: TransactionState) {
        let Some(owner) = self.owner.as_ref() else {
            return;
        };
        let commit_unknown = matches!(state, TransactionState::CommitUnknown);
        if !owner.retain_transaction(txn_id, commit_unknown) {
            error!(%txn_id, commit_unknown, "Transaction cleanup handoff capacity reached");
        }
    }
}

impl Drop for TransactionTracker {
    fn drop(&mut self) {
        for (txn_id, state) in self.states.iter() {
            self.retain(*txn_id, *state);
        }
    }
}

pub(super) async fn abort_leaked_transaction(
    tracker: &mut TransactionTracker,
    context: &DriverContext,
    depth: usize,
    deadline: Option<tokio::time::Instant>,
) {
    let cleanup_deadline =
        deadline.unwrap_or_else(|| tokio::time::Instant::now() + SUBOP_CLEANUP_TIMEOUT);
    for (txn_id, state) in tracker.pending() {
        let attempts = match state {
            TransactionState::Open => 2,
            TransactionState::AbortFailed => 1,
            TransactionState::CommitUnknown => 0,
        };
        for attempt in 0..attempts {
            if tokio::time::Instant::now() >= cleanup_deadline {
                warn!(%txn_id, "Transaction cleanup deadline expired");
                break;
            }
            let effect = Effect::Storage(StorageEffect::AbortTransaction { txn_id });
            let Ok(event) = tokio::time::timeout_at(
                cleanup_deadline,
                effect_adapters::dispatch_effect(effect, context, depth),
            )
            .await
            else {
                warn!(%txn_id, "Transaction cleanup deadline expired");
                break;
            };
            tracker.observe(Some(TransactionEffect::Abort(txn_id)), &event);
            if !tracker.states.contains_key(&txn_id) {
                break;
            }
            if attempt + 1 < attempts {
                warn!(%txn_id, "Retrying failed transaction cleanup");
            }
        }
        if let Some(state) = tracker.states.get(&txn_id).copied() {
            warn!(%txn_id, ?state, "Transaction cleanup handed off");
            tracker.retain(txn_id, state);
        }
    }
}

/// Adds effects the runner still has to dispatch, minus aborts whose commit
/// outcome is unknown. Such an abort could roll back an already committed
/// transaction, so storage keeps ownership instead.
pub(super) fn extend_unblocked(
    queue: &mut VecDeque<Effect>,
    effects: Effects,
    tracker: &TransactionTracker,
) {
    queue.extend(effects.into_iter().filter(|effect| {
        !matches!(
            transaction_effect(effect),
            Some(TransactionEffect::Abort(txn_id)) if tracker.blocked_abort(txn_id)
        )
    }));
}
