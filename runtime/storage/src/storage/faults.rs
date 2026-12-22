//! Lets one call of an in-memory store fail, get lost or end the node, for tests only.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::effects::StorageEffect;
use aruna_core::errors::StorageError;
use aruna_core::events::StorageEvent;
use tokio::sync::Notify;

use super::handle::effect_txn_id;
use super::telemetry::storage_effect_kind;

/// What happens to one storage call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The call does nothing and says so; a commit answers a conflict.
    Refuse,
    /// The caller never learns the outcome, whether the call was applied or not.
    Lost { applied: bool },
    /// The node ends at the call, whether it was applied or not. No call is answered any more.
    Crash { applied: bool },
}

/// One call a watched store answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatchedCall {
    pub kind: &'static str,
    /// Whether the call itself changes stored rows for good: a commit, or a change outside a
    /// transaction.
    pub durable: bool,
}

impl WatchedCall {
    fn of(effect: &StorageEffect) -> Self {
        let commit = matches!(effect, StorageEffect::CommitTransaction { .. });
        let change = matches!(
            effect,
            StorageEffect::Write { .. }
                | StorageEffect::BatchWrite { .. }
                | StorageEffect::Delete { .. }
                | StorageEffect::BatchDelete { .. }
        );
        Self {
            kind: storage_effect_kind(effect),
            durable: commit || (change && effect_txn_id(effect).is_none()),
        }
    }

    /// The faults worth trying at this call. One that changes nothing for good ends the node as
    /// the durable call before it does.
    pub fn faults(self) -> Vec<Fault> {
        let mut faults = vec![Fault::Refuse];
        if self.durable {
            for applied in [false, true] {
                faults.extend([Fault::Lost { applied }, Fault::Crash { applied }]);
            }
        }
        faults
    }
}

/// The calls a store answered since it is watched, and the fault one of them meets.
#[derive(Debug, Default)]
pub(super) struct FaultPlan {
    calls: Option<Vec<WatchedCall>>,
    armed: Option<(usize, Fault)>,
    pub(super) crashed: bool,
    /// Woken when a fault ends the node.
    pub(super) ended: Arc<Notify>,
}

/// How a store treats one call.
pub(super) enum Verdict {
    Answer,
    /// Applied or not, the caller gets this error instead of the answer.
    Fail {
        applied: bool,
        error: StorageError,
    },
}

impl FaultPlan {
    pub(super) fn watch(&mut self, armed: Option<(usize, Fault)>) {
        *self = Self {
            calls: Some(Vec::new()),
            armed,
            ..Self::default()
        };
    }

    pub(super) fn calls(&self) -> Vec<WatchedCall> {
        self.calls.clone().unwrap_or_default()
    }

    /// Counts the call and names its fault. Aborts are cleanup, so they neither count nor fail
    /// before a crash.
    pub(super) fn meet(&mut self, effect: &StorageEffect) -> Verdict {
        if self.crashed {
            let error = StorageError::Closed;
            return Verdict::Fail {
                applied: false,
                error,
            };
        }
        let abort = matches!(effect, StorageEffect::AbortTransaction { .. });
        let Some(calls) = self.calls.as_mut().filter(|_| !abort) else {
            return Verdict::Answer;
        };
        let at = calls.len();
        calls.push(WatchedCall::of(effect));
        let commit = matches!(effect, StorageEffect::CommitTransaction { .. });
        match self.armed.filter(|(call, _)| *call == at) {
            None => Verdict::Answer,
            Some((_, Fault::Refuse)) => Verdict::Fail {
                applied: false,
                error: match commit {
                    true => StorageError::TransactionConflict,
                    false => StorageError::WriteError("refused by the test".to_string()),
                },
            },
            Some((_, Fault::Lost { applied })) => Verdict::Fail {
                applied,
                error: match commit {
                    true => StorageError::CommitFailed,
                    false => StorageError::Timeout,
                },
            },
            Some((_, Fault::Crash { applied })) => {
                self.crashed = true;
                self.ended.notify_one();
                let error = StorageError::Closed;
                Verdict::Fail { applied, error }
            }
        }
    }
}

pub(super) fn failed(error: StorageError) -> StorageEvent {
    StorageEvent::Error { error }
}
