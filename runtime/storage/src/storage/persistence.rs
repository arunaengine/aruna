//! Picks the durability of commits and runs the journal and commit durability calls.
//! A failed commit is reported as a conflict or as a write error, never as success.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Instant;

use aruna_core::errors::StorageError;
use aruna_core::events::StorageEvent;
pub use aruna_core::persistence::FjallPersistPolicy;
use aruna_core::telemetry::duration_ms;
use commonstorage::{Durability, WriteTransaction};
use tracing::Span;

use super::worker::FjallStorage;

/// Maps the persist policy to the durability of a commit.
pub fn persist_mode(policy: FjallPersistPolicy) -> Durability {
    match policy {
        FjallPersistPolicy::Buffer => Durability::Buffer,
        FjallPersistPolicy::SyncAll => Durability::SyncAll,
    }
}

impl FjallStorage {
    pub(super) fn sync_all(&self) -> StorageEvent {
        match self.persist_with_mode(Durability::SyncAll) {
            Ok(()) => StorageEvent::SyncAllFinished,
            Err(error) => StorageEvent::Error { error },
        }
    }

    pub(super) fn persist_journal(&self) -> Result<(), StorageError> {
        self.persist_with_mode(persist_mode(self.persist_policy))
    }

    fn persist_with_mode(&self, mode: Durability) -> Result<(), StorageError> {
        #[cfg(test)]
        probe::meet()?;
        let persist_started = Instant::now();
        self.metrics.call_clock.begin(persist_started);
        self.store.db.sync(mode).map_err(|error| {
            self.metrics.refuse_writes(&self.store.db, &error);
            StorageError::PersistError(error.to_string())
        })?;
        Span::current().record("persist_ms", duration_ms(persist_started.elapsed()));
        Ok(())
    }

    pub(super) fn buffered_write_tx(&self) -> Result<WriteTransaction, StorageError> {
        self.store
            .db
            .transaction()
            .map(|tx| tx.durability(persist_mode(self.persist_policy)))
            .map_err(|error| {
                self.metrics.refuse_writes(&self.store.db, &error);
                StorageError::WriteError(error.to_string())
            })
    }

    pub(super) fn commit_buffered(&self, tx: WriteTransaction) -> Result<(), StorageError> {
        let commit_started = Instant::now();
        match tx.commit() {
            Ok(()) => {
                Span::current().record("commit_ms", duration_ms(commit_started.elapsed()));
                Ok(())
            }
            Err(error) if error.is_conflict() => {
                Span::current().record("commit_ms", duration_ms(commit_started.elapsed()));
                Err(StorageError::TransactionConflict)
            }
            Err(error) => {
                Span::current().record("commit_ms", duration_ms(commit_started.elapsed()));
                self.metrics.refuse_writes(&self.store.db, &error);
                Err(StorageError::WriteError(error.to_string()))
            }
        }
    }
}

/// Counts the persist calls of a test's thread and lets the next one fail.
#[cfg(test)]
pub(super) mod probe {
    use std::cell::Cell;

    use super::StorageError;

    thread_local! {
        pub(in crate::storage) static CALLS: Cell<usize> = const { Cell::new(0) };
        pub(in crate::storage) static REFUSED: Cell<bool> = const { Cell::new(false) };
    }

    pub(super) fn meet() -> Result<(), StorageError> {
        CALLS.set(CALLS.get() + 1);
        match REFUSED.take() {
            true => Err(StorageError::PersistError("refused by the test".into())),
            false => Ok(()),
        }
    }
}
