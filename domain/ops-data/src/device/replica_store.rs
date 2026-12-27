//! Reads and writes the device replica rows and measures the replica cache.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::{DEVICE_REPLICA_KEYSPACE, NODE_STATE_KEYSPACE};
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::rows::{outside_answer, outside_call};
use tracing::warn;
use ulid::Ulid;

use super::replica::{
    CacheUsageOperation, DEFAULT_CACHE_BYTES, ListReplicasOperation, ReplicaRecord, replica_entry,
    replica_key,
};

/// The row of `NODE_STATE_KEYSPACE` that holds the owner's cache budget in bytes.
const CACHE_BUDGET_KEY: &[u8] = b"device_cache_budget";

/// One replica, or `None` for both an absent row and an unreadable one: every caller treats an
/// unreadable row as a document this device does not hold.
#[derive(Debug, PartialEq)]
pub struct ReadReplicaOperation {
    document_id: Ulid,
}

/// The read of one replica; see [`ReadReplicaOperation`].
pub fn read_replica(document_id: Ulid) -> ReadReplicaOperation {
    ReadReplicaOperation { document_id }
}

impl Operation for ReadReplicaOperation {
    type Output = Option<ReplicaRecord>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Option<ReplicaRecord>>, IoError> {
        let read = read_row(
            DEVICE_REPLICA_KEYSPACE,
            replica_key(self.document_id).to_vec(),
        );
        Ok(Next::Call(outside_call(read)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<ReplicaRecord>>, IoError> {
        let stored = outside_answer(result).and_then(|read| read.value());
        let replica =
            (stored.ok().flatten()).and_then(|value| ReplicaRecord::from_bytes(&value).ok());
        Ok(Next::Done(replica))
    }
}

/// Writes one replica row.
#[derive(Debug, PartialEq)]
pub struct StoreReplicaOperation {
    replica: ReplicaRecord,
}

/// The write of one replica; see [`StoreReplicaOperation`].
pub fn store_replica(replica: &ReplicaRecord) -> StoreReplicaOperation {
    StoreReplicaOperation {
        replica: replica.clone(),
    }
}

impl Operation for StoreReplicaOperation {
    type Output = ();
    type Error = IoError;

    /// A replica changes only under the hold of its document, which every caller has.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let row = replica_entry(&self.replica).map_err(|error| {
            let document_id = self.replica.document_id;
            warn!(%document_id, "Failed to encode a device replica");
            IoError::Codec(error.to_string())
        })?;
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        result.done()?;
        Ok(Next::Done(()))
    }
}

/// Reserves the row of a replica this device starts to keep, or takes the reservation back.
#[derive(Debug, PartialEq)]
pub struct ReserveReplicaOperation {
    provisional: ReplicaRecord,
    release: bool,
    /// Whether the row changes, once it was read.
    changed: Option<bool>,
}

/// Stores `provisional` unless the document is kept already; a kept one only takes over its
/// selection. Answers whether it stored the reservation.
pub fn reserve_replica(provisional: &ReplicaRecord) -> ReserveReplicaOperation {
    ReserveReplicaOperation {
        provisional: provisional.clone(),
        release: false,
        changed: None,
    }
}

/// Removes the reservation `provisional`; a row that changed since then belongs to someone else
/// and stays.
pub fn release_replica(provisional: &ReplicaRecord) -> ReserveReplicaOperation {
    ReserveReplicaOperation {
        release: true,
        ..reserve_replica(provisional)
    }
}

impl Operation for ReserveReplicaOperation {
    type Output = bool;
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    /// An edit and a refresh read the row and store it again under this hold.
    fn hold_scope(&self) -> Option<HoldScope> {
        Some(HoldScope::DocumentWrite(self.provisional.document_id))
    }

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        let key = replica_key(self.provisional.document_id);
        Ok(Next::Call(read_row(DEVICE_REPLICA_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        if let Some(changed) = self.changed {
            result.done()?;
            return Ok(Next::Done(changed));
        }
        let current = (result.value()?).and_then(|bytes| ReplicaRecord::from_bytes(&bytes).ok());
        if self.release {
            // A refused refresh notes its failure in the reservation.
            let reserved = current.map(|row| ReplicaRecord {
                state: self.provisional.state.clone(),
                last_error: self.provisional.last_error.clone(),
                ..row
            });
            if reserved.as_ref() != Some(&self.provisional) {
                return Ok(Next::Done(false));
            }
            self.changed = Some(true);
            let row = (
                DEVICE_REPLICA_KEYSPACE,
                replica_key(self.provisional.document_id),
            );
            return Ok(Next::Call(IoCall::Delete(vec![row])));
        }
        self.changed = Some(current.is_none());
        let stored = match current {
            Some(current) if current.selected || !self.provisional.selected => {
                return Ok(Next::Done(false));
            }
            Some(current) => ReplicaRecord {
                selected: true,
                ..current
            },
            None => self.provisional.clone(),
        };
        let row = replica_entry(&stored).map_err(|error| IoError::Codec(error.to_string()))?;
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// The bytes this device's replicas and their installed graphs take. A graph whose replica
/// row is gone still counts: nothing removes it locally yet.
pub fn cache_usage() -> CacheUsageOperation {
    CacheUsageOperation::new()
}

/// The owner's cache budget; a node that never stored one keeps the default.
pub fn cache_budget() -> CacheBudgetOperation {
    CacheBudgetOperation
}

#[derive(Debug, PartialEq)]
pub struct CacheBudgetOperation;

impl Operation for CacheBudgetOperation {
    type Output = u64;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<u64>, IoError> {
        Ok(Next::Call(read_row(
            NODE_STATE_KEYSPACE,
            CACHE_BUDGET_KEY.to_vec(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<u64>, IoError> {
        let stored = result
            .value()?
            .and_then(|bytes| <[u8; 8]>::try_from(bytes.as_ref()).ok());
        Ok(Next::Done(
            stored.map_or(DEFAULT_CACHE_BYTES, u64::from_be_bytes),
        ))
    }
}

/// Stores the owner's cache budget; startup writes it each time a device starts.
pub fn store_cache_budget(bytes: u64) -> StoreBudgetOperation {
    StoreBudgetOperation(bytes)
}

#[derive(Debug, PartialEq)]
pub struct StoreBudgetOperation(u64);

impl Operation for StoreBudgetOperation {
    type Output = ();
    type Error = IoError;

    /// The row holds the last budget that was set.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let row = (
            NODE_STATE_KEYSPACE,
            CACHE_BUDGET_KEY.to_vec().into(),
            self.0.to_be_bytes().to_vec().into(),
        );
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        result.done()?;
        Ok(Next::Done(()))
    }
}

/// Every replica this device holds, in document order.
pub fn list_replicas() -> ListReplicasOperation {
    ListReplicasOperation::new()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::device::replica::{ReplicaOrigin, ReplicaState, replica_key, replica_size};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::DEVICE_GRAPH_KEYSPACE;
    use aruna_runner::driver::drive;

    // A graph stays counted after its replica row goes: nothing removes it locally yet.
    #[tokio::test]
    async fn counts_installed_graphs() {
        let (_dir, context) = crate::tests::device::context().await;
        let context = Arc::new(context);
        let mut held = ReplicaRecord::new(
            Ulid::from_bytes([2u8; 16]),
            Ulid::from_bytes([1u8; 16]),
            "notes".to_string(),
            ReplicaOrigin::Realm,
        );
        held.displayed_jsonld = "x".repeat(100);
        assert!(drive(store_replica(&held), &context).await.is_ok());
        let size = StorageEffect::Write {
            key_space: DEVICE_GRAPH_KEYSPACE,
            key: replica_key(held.document_id),
            value: 4_000u64.to_be_bytes().to_vec().into(),
            txn_id: None,
        };
        context.storage_handle.send_storage_effect(size).await;
        assert_eq!(
            drive(cache_usage(), &context).await,
            Ok(replica_size(&held) + 4_000)
        );
        assert_eq!(drive(release_replica(&held), &context).await, Ok(true));
        assert_eq!(drive(cache_usage(), &context).await, Ok(4_000));
    }

    fn replica() -> ReplicaRecord {
        crate::tests::device::replica()
    }

    // A row that cannot be read or decoded counts as a document this device does not hold.
    #[test]
    fn unreadable_replica_absent() {
        let id = replica().document_id;
        let mut read = read_replica(id);
        assert!(matches!(read.first(), Ok(Next::Call(IoCall::Child(_)))));
        let row = IoResult::Values(vec![Some(replica().to_bytes().unwrap().into())]);
        let found = read.next(IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(row))));
        assert_eq!(found, Ok(Next::Done(Some(replica()))));
        let failed = Err::<IoResult, _>(IoError::Unfinished);
        let answer = IoResult::Child(ChildOutcome::new(failed));
        assert_eq!(read_replica(id).next(answer), Ok(Next::Done(None)));
    }

    // Storing writes the encoded row.
    #[test]
    fn writes_replica_rows() {
        let held = replica();
        let row = replica_entry(&held).unwrap();
        let mut store = store_replica(&held);
        assert_eq!(store.first(), Ok(Next::Call(IoCall::Write(vec![row]))));
        assert_eq!(store.next(IoResult::Done), Ok(Next::Done(())));
    }

    // A reservation never replaces a kept row, and only an untouched reservation goes again.
    #[tokio::test]
    async fn edited_replica_stays() {
        let (_dir, context) = crate::tests::device::context().await;
        let mut kept = replica();
        kept.selected = false;
        kept.pending_edits = 1;
        let mut provisional = kept.clone();
        (provisional.selected, provisional.pending_edits) = (true, 0);
        let id = kept.document_id;
        assert_eq!(
            drive(reserve_replica(&provisional), &context).await,
            Ok(true)
        );
        drive(store_replica(&kept), &context).await.unwrap();
        assert_eq!(
            drive(release_replica(&provisional), &context).await,
            Ok(false)
        );
        assert_eq!(
            drive(reserve_replica(&provisional), &context).await,
            Ok(false)
        );
        kept.selected = true;
        assert_eq!(drive(read_replica(id), &context).await, Ok(Some(kept)));
    }

    // The holder's refusal is noted in the reservation, which still goes again with it.
    #[tokio::test]
    async fn refused_reservation_goes() {
        let (_dir, context) = crate::tests::device::context().await;
        let provisional = replica();
        let reserve = reserve_replica(&provisional);
        assert_eq!(drive(reserve, &context).await, Ok(true));
        let mut refused = provisional.clone();
        refused.state = ReplicaState::Failed;
        refused.last_error = Some("Forbidden".to_string());
        drive(store_replica(&refused), &context).await.unwrap();
        let release = release_replica(&provisional);
        assert_eq!(drive(release, &context).await, Ok(true));
        let left = drive(read_replica(provisional.document_id), &context).await;
        assert_eq!(left, Ok(None));
    }

    // A selection and an edit at the same time end like one after the other.
    #[tokio::test]
    async fn reserve_keeps_edit() {
        let mut kept = replica();
        kept.selected = false;
        kept.pending_edits = 1;
        let mut provisional = kept.clone();
        (provisional.selected, provisional.pending_edits) = (true, 0);
        let op = reserve_replica(&provisional);
        assert_eq!(op.transaction(), TransactionMode::Write);
        assert_eq!(
            op.hold_scope(),
            Some(HoldScope::DocumentWrite(kept.document_id))
        );

        let row = replica_entry(&kept).unwrap();
        let select = async |context: aruna_runner::driver::DriverContext| {
            let reserve = || reserve_replica(&provisional);
            aruna_runner::driver::drive_retry(reserve, &context, b"reserve")
                .await
                .unwrap();
        };
        let edit = async |context: aruna_runner::driver::DriverContext| {
            let mut edited = kept.clone();
            edited.pending_edits = 2;
            let row = replica_entry(&edited).unwrap();
            aruna_runner::testing::write_entries(&context.storage_handle, vec![row]).await;
        };
        aruna_runner::testing::assert_serial(&[row], select, edit).await;
    }
}

#[cfg(test)]
mod budget_tests {
    use super::*;

    // A device that never stored a budget keeps the default.
    #[test]
    fn missing_budget_default() {
        let mut read = cache_budget();
        assert!(matches!(read.first(), Ok(Next::Call(IoCall::Read(_)))));
        let answer = read.next(IoResult::Values(vec![None]));
        assert_eq!(answer, Ok(Next::Done(DEFAULT_CACHE_BYTES)));
    }

    // A stored budget is read back as written.
    #[test]
    fn stored_budget_read() {
        let mut store = store_cache_budget(7);
        let Ok(Next::Call(IoCall::Write(rows))) = store.first() else {
            panic!("expected the write");
        };
        let mut read = cache_budget();
        read.first().unwrap();
        let written = rows.into_iter().next().map(|(_, _, value)| value);
        assert_eq!(
            read.next(IoResult::Values(vec![written])),
            Ok(Next::Done(7))
        );
        assert_eq!(store.next(IoResult::Done), Ok(Next::Done(())));
    }
}
