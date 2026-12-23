//! Collects the calls of a write transaction that need nothing from the storage thread: its start,
//! its writes and its counter changes travel with its next read or its commit.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::ops::ControlFlow;

use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::handle::CommitPart;
use commonstorage::WriteTransaction;
use parking_lot::Mutex;
use ulid::Ulid;

/// What the storage thread runs ahead of the call that carries it.
#[derive(Debug, Default)]
pub(super) struct StagedCalls {
    /// Whether the transaction has yet to start.
    pub(super) start: bool,
    /// The transaction it starts with when a backend opened it.
    pub(super) attached: Option<Attached>,
    pub(super) effects: Vec<StorageEffect>,
}

/// A transaction a backend opened, with what its commit publishes. It is behind a `Send` object,
/// so the auto trait proofs of handle futures stop here.
pub(super) struct Attached(Box<dyn FnOnce() -> AttachedParts + Send>);

type AttachedParts = (WriteTransaction, Box<dyn CommitPart>);

impl Attached {
    pub(super) fn new(txn: WriteTransaction, part: Box<dyn CommitPart>) -> Self {
        Self(Box::new(move || (txn, part)))
    }

    pub(super) fn open(self) -> AttachedParts {
        (self.0)()
    }
}

impl std::fmt::Debug for Attached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Attached")
    }
}

/// The open write transactions of one store and their calls that wait.
#[derive(Debug, Default)]
pub(super) struct StagedTxns(Mutex<HashMap<Ulid, StagedCalls>>);

impl StagedTxns {
    /// Opens a transaction, new or `attached` by a backend.
    pub(super) fn start(&self, txn_id: Ulid, attached: Option<Attached>) {
        let calls = StagedCalls {
            start: true,
            attached,
            effects: Vec::new(),
        };
        self.0.lock().insert(txn_id, calls);
    }

    /// Keeps a write or counter change for later and answers it; gives back every other call and
    /// those of a transaction this store did not start here.
    #[expect(
        clippy::result_large_err,
        reason = "the error hands a call for the storage thread back by value"
    )]
    pub(super) fn stage(
        &self,
        txn_id: Ulid,
        effect: StorageEffect,
    ) -> ControlFlow<StorageEvent, StorageEffect> {
        let Some(answer) = staged_answer(&effect) else {
            return ControlFlow::Continue(effect);
        };
        let mut open = self.0.lock();
        let Some(calls) = open.get_mut(&txn_id) else {
            return ControlFlow::Continue(effect);
        };
        calls.effects.push(effect);
        ControlFlow::Break(answer)
    }

    /// Takes the waiting calls for a call that carries them.
    pub(super) fn take(&self, txn_id: Ulid) -> Option<StagedCalls> {
        let mut open = self.0.lock();
        let calls = std::mem::take(open.get_mut(&txn_id)?);
        (calls.start || !calls.effects.is_empty()).then_some(calls)
    }

    /// Puts calls back in front of later ones after the call with them was not accepted.
    pub(super) fn restore(&self, txn_id: Ulid, mut calls: StagedCalls) {
        if let Some(waiting) = self.0.lock().get_mut(&txn_id) {
            calls.effects.append(&mut waiting.effects);
            *waiting = calls;
        }
    }

    /// Forgets a transaction that ends; true when the storage thread never heard of it.
    pub(super) fn end(&self, txn_id: Ulid) -> bool {
        let ended = self.0.lock().remove(&txn_id);
        ended.is_some_and(|calls| calls.start)
    }

    /// Whether the storage thread has yet to hear of the transaction.
    pub(super) fn unsent(&self, txn_id: Ulid) -> bool {
        let open = self.0.lock();
        open.get(&txn_id).is_some_and(|calls| calls.start)
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.lock().is_empty()
    }
}

/// The answer to a call that only changes the transaction it names.
fn staged_answer(effect: &StorageEffect) -> Option<StorageEvent> {
    let rows = |rows: Vec<_>| Some(StorageEvent::BatchWriteResult { entries: rows });
    match effect {
        StorageEffect::Write {
            key,
            txn_id: Some(_),
            ..
        } => Some(StorageEvent::WriteResult { key: key.clone() }),
        StorageEffect::BatchWrite {
            writes,
            txn_id: Some(_),
        } => rows(
            (writes.iter())
                .map(|(space, key, _)| (*space, key.clone()))
                .collect(),
        ),
        StorageEffect::Delete {
            key,
            txn_id: Some(_),
            ..
        } => Some(StorageEvent::DeleteResult { key: key.clone() }),
        StorageEffect::BatchDelete {
            deletes,
            txn_id: Some(_),
        } => Some(StorageEvent::BatchDeleteResult {
            entries: deletes.clone(),
        }),
        StorageEffect::AddUsage {
            key_space,
            deltas,
            buckets,
            ..
        } => rows(
            (deltas.iter().map(|(key, _)| key))
                .chain(buckets.iter().map(|(key, _)| key))
                .map(|key| (*key_space, key.clone()))
                .collect(),
        ),
        StorageEffect::AddCounters {
            key_space, deltas, ..
        } => rows(
            (deltas.iter())
                .map(|(key, _)| (*key_space, key.clone()))
                .collect(),
        ),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::keyspaces::API_STATE_KEYSPACE;
    use byteview::ByteView;

    use super::*;

    fn write(txn_id: Ulid, key: &str) -> StorageEffect {
        StorageEffect::Write {
            key_space: API_STATE_KEYSPACE,
            key: ByteView::from(key.as_bytes()),
            value: ByteView::from(&b"value"[..]),
            txn_id: Some(txn_id),
        }
    }

    // Calls a full queue sent back run before those that came meanwhile, and the start stays first.
    #[test]
    fn restores_in_order() {
        let (staged, txn_id) = (StagedTxns::default(), Ulid::from_parts(1, 1));
        staged.start(txn_id, None);
        assert!(staged.stage(txn_id, write(txn_id, "a")).is_break());
        let refused = staged.take(txn_id).unwrap();
        assert!(staged.stage(txn_id, write(txn_id, "b")).is_break());
        staged.restore(txn_id, refused);

        let calls = staged.take(txn_id).unwrap();
        assert!(calls.start);
        assert_eq!(calls.effects, [write(txn_id, "a"), write(txn_id, "b")]);
        assert!(staged.take(txn_id).is_none());
        assert!(!staged.end(txn_id));
        assert!(staged.is_empty());
    }

    // The writes of a transaction that started elsewhere pass through.
    #[test]
    fn stages_known_writes() {
        let (staged, txn_id) = (StagedTxns::default(), Ulid::from_parts(1, 1));
        assert!(staged.stage(txn_id, write(txn_id, "a")).is_continue());
        staged.start(txn_id, None);
        assert!(staged.stage(txn_id, write(txn_id, "a")).is_break());
        assert!(staged.end(txn_id));
    }
}
