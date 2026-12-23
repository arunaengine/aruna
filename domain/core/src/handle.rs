//! Declares the handle trait, the storage port the backends drive and the transaction owner.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use craqle::commonstorage::{self, Database, Durability, Readable, WriteTransaction};
use tracing::warn;
use ulid::Ulid;

use crate::effects::{Effect, StorageEffect};
use crate::errors::StorageError;
use crate::events::{Event, StorageEvent};
use crate::types::{Key, KeySpace, Value};

/// Effect executors return immediate `Event` result values to the operation
/// driver. Durable domain event records are owned by operations/outbox flows;
/// handles should not be treated as the origin of those records.
#[async_trait]
pub trait Handle: Clone + Send + Sync {
    async fn send_effect(&self, effect: Effect) -> Event;
}

/// The storage calls the blob and network backends make, without naming the storage adapter.
#[async_trait]
pub trait StoragePort: std::fmt::Debug + Send + Sync {
    async fn send_storage_effect(&self, effect: StorageEffect) -> Event;

    async fn start_transaction(&self, read: bool) -> Result<TransactionOwner, StorageError>;

    /// The node database, for a backend that keeps rows of its own there; `None` without one.
    fn database(&self) -> Option<Database> {
        None
    }

    /// The latest values of these rows, all from one state, for a backend that decides by them
    /// while it computes on a blocking thread.
    fn stored_rows(&self, reads: &[(KeySpace, Key)]) -> Result<Vec<Option<Value>>, StorageError> {
        let database = self.database().ok_or(StorageError::InvalidEffect)?;
        database_rows(&database, reads)
    }

    /// Takes over `txn`, a transaction of [`Self::database`], with what its commit publishes. Its
    /// owner's id then names it in storage effects like any other write transaction.
    fn attach(
        &self,
        _txn: WriteTransaction,
        _part: Box<dyn CommitPart>,
    ) -> Result<TransactionOwner, StorageError> {
        Err(StorageError::InvalidEffect)
    }

    /// Count of commit attempts that may have changed a realm config row. A reader that sees a
    /// new count also sees the committed row.
    fn config_changes(&self) -> u64;
}

/// The latest values of these rows of `database`, all from one snapshot.
pub fn database_rows(
    database: &Database,
    reads: &[(KeySpace, Key)],
) -> Result<Vec<Option<Value>>, StorageError> {
    let snapshot = database.snapshot();
    let rows =
        reads.iter().map(
            |(key_space, key)| match database.existing_keyspace(key_space)? {
                Some(rows) => snapshot.get(&rows, key),
                None => Ok(None),
            },
        );
    let rows: commonstorage::Result<_> = rows.collect();
    rows.map_err(|error| StorageError::ReadError(error.to_string()))
}

#[async_trait]
impl StoragePort for Arc<dyn StoragePort> {
    async fn send_storage_effect(&self, effect: StorageEffect) -> Event {
        self.as_ref().send_storage_effect(effect).await
    }

    async fn start_transaction(&self, read: bool) -> Result<TransactionOwner, StorageError> {
        self.as_ref().start_transaction(read).await
    }

    fn database(&self) -> Option<Database> {
        self.as_ref().database()
    }

    fn stored_rows(&self, reads: &[(KeySpace, Key)]) -> Result<Vec<Option<Value>>, StorageError> {
        self.as_ref().stored_rows(reads)
    }

    fn attach(
        &self,
        txn: WriteTransaction,
        part: Box<dyn CommitPart>,
    ) -> Result<TransactionOwner, StorageError> {
        self.as_ref().attach(txn, part)
    }

    fn config_changes(&self) -> u64 {
        self.as_ref().config_changes()
    }
}

#[async_trait]
impl Handle for Arc<dyn StoragePort> {
    async fn send_effect(&self, effect: Effect) -> Event {
        match effect {
            Effect::Storage(effect) => self.send_storage_effect(effect).await,
            _ => Event::Storage(StorageEvent::Error {
                error: StorageError::InvalidEffect,
            }),
        }
    }
}

/// What a backend staged beside its rows in an attached transaction. The storage thread publishes
/// or refuses it once; a transaction that ends without a commit only drops it.
pub trait CommitPart: Send {
    /// How durable the commit has to be at least.
    fn durability(&self) -> Durability;

    /// Publishes the rows after their commit, in commit order and before anyone is answered. It
    /// runs on the storage thread, so it reads no database and waits for nothing.
    fn publish(self: Box<Self>);

    /// The commit failed. Only an error that is unapplied proves that the rows are not there.
    fn refuse(self: Box<Self>, error: &commonstorage::Error);
}

/// Several backends that staged in one transaction, published or refused in this order.
impl CommitPart for Vec<Box<dyn CommitPart>> {
    fn durability(&self) -> Durability {
        let asked = self.iter().map(|part| part.durability());
        asked.max().unwrap_or(Durability::Buffer)
    }

    fn publish(self: Box<Self>) {
        for part in *self {
            part.publish();
        }
    }

    fn refuse(self: Box<Self>, error: &commonstorage::Error) {
        for part in *self {
            part.refuse(error);
        }
    }
}

/// Takes over a transaction its owner gave up, so the storage node ends it once.
pub trait TransactionRetainer: Send + Sync {
    /// Retains `txn_id`; an unknown commit is kept for reconciliation, any other state is
    /// aborted. `false` means the handoff capacity is full.
    fn retain_transaction(&self, txn_id: Ulid, commit_unknown: bool) -> bool;
}

/// Cancellation-safe owner for a manually driven storage transaction.
pub struct TransactionOwner {
    handle: Arc<dyn TransactionRetainer>,
    txn_id: Option<Ulid>,
}

impl TransactionOwner {
    pub fn new(handle: Arc<dyn TransactionRetainer>, txn_id: Ulid) -> Self {
        Self {
            handle,
            txn_id: Some(txn_id),
        }
    }

    pub fn id(&self) -> Option<Ulid> {
        self.txn_id
    }

    /// Releases ownership after storage proved the transaction terminal.
    pub fn finish(&mut self) {
        self.txn_id = None;
    }

    /// Retains an ambiguous commit without issuing an abort.
    pub fn unknown(&mut self) {
        if let Some(txn_id) = self.txn_id {
            if self.handle.retain_transaction(txn_id, true) {
                self.txn_id = None;
            } else {
                warn!(%txn_id, "Transaction cleanup handoff capacity reached");
            }
        }
    }
}

impl Drop for TransactionOwner {
    fn drop(&mut self) {
        if let Some(txn_id) = self.txn_id {
            if self.handle.retain_transaction(txn_id, false) {
                self.txn_id = None;
            } else {
                warn!(%txn_id, "Transaction cleanup handoff capacity reached");
            }
        }
    }
}
