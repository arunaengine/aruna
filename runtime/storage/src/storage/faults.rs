//! Lets one call of an in-memory store fail, get lost, wait or end the node, for tests only.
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

/// One call of a store that waits until it may go on, so a test runs other work right before it.
#[derive(Clone, Debug, Default)]
pub struct Pause {
    reached: Arc<Notify>,
    resumed: Arc<Notify>,
}

impl Pause {
    /// Returns once the call waits.
    pub async fn reached(&self) {
        self.reached.notified().await;
    }

    pub fn resume(&self) {
        self.resumed.notify_one();
    }

    pub(super) async fn hold(&self) {
        self.reached.notify_one();
        self.resumed.notified().await;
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
    /// How many calls still pass before one waits.
    pause: Option<(usize, Pause)>,
    /// The state of the generator that draws how long each call waits.
    turns: Option<u64>,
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

    pub(super) fn pause(&mut self, at: usize) -> Pause {
        let pause = Pause::default();
        self.pause = Some((at, pause.clone()));
        pause
    }

    pub(super) fn shuffle(&mut self, seed: u64) {
        // The generator never leaves zero.
        self.turns = Some(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    }

    /// How many scheduler turns the next call waits: mostly a few, sometimes many, so another
    /// task often gets one call in between and now and then all of its calls.
    pub(super) fn turns(&mut self) -> u64 {
        let Some(state) = self.turns.as_mut() else {
            return 0;
        };
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        let drawn = *state >> 32;
        match drawn % 4 {
            0 => drawn / 4 % 32,
            _ => drawn / 4 % 4,
        }
    }

    /// Counts a call that is about to run and answers the pause it has to wait for.
    pub(super) fn waits(&mut self) -> Option<Pause> {
        let (left, _) = self.pause.as_mut()?;
        if let Some(fewer) = left.checked_sub(1) {
            *left = fewer;
            return None;
        }
        self.pause.take().map(|(_, pause)| pause)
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
