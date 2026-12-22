//! Read and write helpers that document sync runs against the storage actor.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::DocumentSyncService;
use crate::error::{NetError, Result};
use aruna_core::effects::StorageEffect;
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::{StoragePort, TransactionOwner};
use aruna_core::types::Value;
use byteview::ByteView;

impl DocumentSyncService {
    pub(super) async fn storage_read(
        &self,
        key_space: &'static str,
        key: ByteView,
    ) -> Result<Option<Value>> {
        storage_read_from(&self.storage, key_space, key).await
    }

    /// Reads rows inside the transaction of `owner`, in the order asked for.
    pub(super) async fn txn_read(
        &self,
        owner: &TransactionOwner,
        reads: Vec<(&'static str, ByteView)>,
    ) -> Result<Vec<(ByteView, Option<Value>)>> {
        let effect = StorageEffect::BatchRead {
            reads,
            txn_id: owner.id(),
        };
        match self.storage.send_storage_effect(effect).await {
            Event::Storage(StorageEvent::BatchReadResult { values }) => Ok(values),
            Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
            other => Err(NetError::Dht(format!(
                "unexpected storage event while reading document sync rows: {other:?}"
            ))),
        }
    }

    pub(super) async fn txn_write(
        &self,
        owner: &TransactionOwner,
        writes: Vec<(&'static str, ByteView, Value)>,
    ) -> Result<()> {
        let effect = StorageEffect::BatchWrite {
            writes,
            txn_id: owner.id(),
        };
        written(self.storage.send_storage_effect(effect).await)
    }

    /// Commits the transaction of `owner`; `false` when a concurrent writer voided it.
    pub(super) async fn txn_commit(&self, owner: &mut TransactionOwner) -> Result<bool> {
        let Some(txn_id) = owner.id() else {
            return Err(StorageError::TransactionNotFound.into());
        };
        let effect = StorageEffect::CommitTransaction { txn_id };
        match self.storage.send_storage_effect(effect).await {
            Event::Storage(StorageEvent::TransactionCommitted { .. }) => {
                owner.finish();
                Ok(true)
            }
            Event::Storage(StorageEvent::Error {
                error: StorageError::TransactionConflict,
            }) => {
                owner.finish();
                Ok(false)
            }
            Event::Storage(StorageEvent::Error { error }) => {
                owner.unknown();
                Err(error.into())
            }
            other => {
                owner.unknown();
                Err(NetError::Dht(format!(
                    "unexpected storage event while committing document sync rows: {other:?}"
                )))
            }
        }
    }
}

pub(super) async fn storage_read_from(
    storage: &dyn StoragePort,
    key_space: &'static str,
    key: ByteView,
) -> Result<Option<Value>> {
    match storage
        .send_storage_effect(StorageEffect::Read {
            key_space,
            key,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(value),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(NetError::Dht(format!(
            "unexpected storage event while applying document sync read: {other:?}"
        ))),
    }
}

#[cfg(test)]
pub(crate) async fn batch_write_to(
    storage: &dyn StoragePort,
    writes: Vec<(&'static str, ByteView, Value)>,
) -> Result<()> {
    let effect = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    written(storage.send_storage_effect(effect).await)
}

fn written(event: Event) -> Result<()> {
    match event {
        Event::Storage(StorageEvent::BatchWriteResult { .. }) => Ok(()),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(NetError::Dht(format!(
            "unexpected storage event while applying document sync batch write: {other:?}"
        ))),
    }
}
