//! Sets or clears the disabled flag on one group storage backend record.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{backend_key, record_writes};
use crate::groups::fence::group_fence_key;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::STORAGE_BACKEND_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::values;
use aruna_core::structs::identity::group_delete::{GroupWriteError, check_group_write};
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::types::GroupId;
use std::time::{Duration, SystemTime};
use thiserror::Error;
use ulid::Ulid;

#[derive(Debug, Error, PartialEq)]
pub enum SetDisabledError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    GroupWrite(#[from] GroupWriteError),
    #[error("storage backend not found")]
    NotFound,
    #[error("SetDisabled failed")]
    Failed,
}

impl From<IoError> for SetDisabledError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            _ => Self::Failed,
        }
    }
}

/// Turns a tenant backend's writes off or back on. Reads keep working either
/// way: the record and its credentials stay, so objects already stored on the
/// backend still resolve and queued cleanups still reach it.
#[derive(Debug, PartialEq)]
pub struct SetDisabledOperation {
    group_id: GroupId,
    backend_id: Ulid,
    disabled: bool,
    updated: Option<GroupStorage>,
    now_ms: u64,
}

impl SetDisabledOperation {
    pub fn new(group_id: GroupId, backend_id: Ulid, disabled: bool) -> Self {
        Self {
            group_id,
            backend_id,
            disabled,
            updated: None,
            now_ms: 0,
        }
    }

    /// The key carries no group, so the record's own group is the gate. An
    /// unchanged flag writes nothing, which makes repeating the call harmless.
    fn handle_record(
        &mut self,
        value: Option<aruna_core::types::Value>,
        fence: Option<aruna_core::types::Value>,
    ) -> Result<Next<GroupStorage>, SetDisabledError> {
        let record = value
            .map(|value| GroupStorage::from_bytes(value.as_ref()))
            .transpose()?
            .filter(|record| record.group_id == self.group_id)
            .ok_or(SetDisabledError::NotFound)?;
        if record.disabled == self.disabled {
            return Ok(Next::Done(record));
        }
        // A group that is being deleted confirmed that no storage of it takes writes.
        if !self.disabled {
            check_group_write(fence.as_deref())?;
        }

        // The stamp is what removal waits on: a writer that resolved the
        // backend just before this commit needs its credentials to survive.
        let updated = GroupStorage {
            disabled: self.disabled,
            updated_at: SystemTime::UNIX_EPOCH + Duration::from_millis(self.now_ms),
            ..record
        };
        let writes = record_writes(&updated)?;
        self.updated = Some(updated);
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

impl Operation for SetDisabledOperation {
    type Output = GroupStorage;
    type Error = SetDisabledError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<GroupStorage>, SetDisabledError> {
        let row = (STORAGE_BACKEND_KEYSPACE, backend_key(self.backend_id));
        let fence = group_fence_key(self.group_id);
        Ok(Next::Call(IoCall::Read(vec![row, fence])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<GroupStorage>, SetDisabledError> {
        let Some(updated) = self.updated.take() else {
            let [value, fence] = values::<2>(result)?;
            return self.handle_record(value, fence);
        };
        result.done()?;
        Ok(Next::Done(updated))
    }
}

#[cfg(test)]
mod pure_tests {
    use super::{SetDisabledError, SetDisabledOperation};
    use aruna_core::calls::{IoCall, IoResult, Next};
    use aruna_core::keyspaces::{BACKEND_INDEX_KEYSPACE, STORAGE_BACKEND_KEYSPACE};
    use aruna_core::operation::{Operation, TransactionMode};
    use aruna_core::structs::identity::group_delete::{
        GroupDeletePhase, GroupDeleteRecord, GroupWriteError,
    };
    use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
    use std::collections::HashMap;
    use std::time::SystemTime;
    use ulid::Ulid;

    fn backend_id() -> Ulid {
        Ulid::from_bytes([9u8; 16])
    }

    fn record(group_id: Ulid, disabled: bool) -> GroupStorage {
        GroupStorage {
            backend_id: backend_id(),
            group_id,
            name: "tenant".to_string(),
            kind: GroupBackendKind::Gcs,
            public_config: HashMap::new(),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            created_by: aruna_core::user::id::UserId::default(),
            disabled,
            cleanup: aruna_core::structs::storage::cleanup::CleanupStrategy::Retain,
        }
    }

    /// The operation after its record read went out, inside its transaction.
    fn reading(group_id: Ulid, disabled: bool) -> SetDisabledOperation {
        let mut operation = SetDisabledOperation::new(group_id, backend_id(), disabled);
        operation.stamp(5_000);
        assert_eq!(operation.transaction(), TransactionMode::Write);
        operation.first().unwrap();
        operation
    }

    fn read_result(stored: GroupStorage) -> IoResult {
        IoResult::Values(vec![Some(stored.to_bytes().unwrap().into()), None])
    }

    /// Answers the write and returns the output.
    fn written(operation: &mut SetDisabledOperation) -> GroupStorage {
        match operation.next(IoResult::Done) {
            Ok(Next::Done(record)) => record,
            _ => panic!("expected the stored record"),
        }
    }

    #[test]
    fn disable_stamps_record() {
        // Removal waits on this stamp, so a disable has to move it.
        let group_id = Ulid::from_bytes([1u8; 16]);
        let mut operation = reading(group_id, true);
        operation
            .next(read_result(record(group_id, false)))
            .unwrap();
        assert_eq!(
            written(&mut operation).updated_at,
            SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(5_000)
        );
    }

    #[test]
    fn disable_sets_flag() {
        // Both copies of the record must carry the flag, or routing disagrees.
        let group_id = Ulid::from_bytes([1u8; 16]);
        let mut operation = reading(group_id, true);

        let Ok(Next::Call(IoCall::Write(writes))) =
            operation.next(read_result(record(group_id, false)))
        else {
            panic!("expected one write");
        };
        assert_eq!(
            writes
                .iter()
                .map(|(key_space, ..)| *key_space)
                .collect::<Vec<_>>(),
            [STORAGE_BACKEND_KEYSPACE, BACKEND_INDEX_KEYSPACE]
        );
        assert!(
            writes
                .iter()
                .all(|(.., value)| { GroupStorage::from_bytes(value.as_ref()).unwrap().disabled })
        );
        assert!(written(&mut operation).disabled);
    }

    #[test]
    fn disable_is_idempotent() {
        // Repeating the call must succeed without writing anything.
        let group_id = Ulid::from_bytes([1u8; 16]);
        let mut operation = reading(group_id, true);
        let unchanged = operation.next(read_result(record(group_id, true)));
        assert!(matches!(unchanged, Ok(Next::Done(record)) if record.disabled));
    }

    #[test]
    fn enable_clears_flag() {
        let group_id = Ulid::from_bytes([1u8; 16]);
        let mut operation = reading(group_id, false);
        operation.next(read_result(record(group_id, true))).unwrap();
        assert!(!written(&mut operation).disabled);
    }

    #[test]
    fn frozen_enable_refused() {
        let plan = crate::testing::GroupSeed::new(&[1]).plan;
        let group_id = plan.group_id;
        let fence = GroupDeleteRecord {
            plan,
            phase: GroupDeletePhase::Preparing,
            deleted_by: None,
            event: None,
        };
        let stored = record(group_id, true).to_bytes().unwrap().into();
        let rows = vec![Some(stored), Some(fence.to_bytes().unwrap().into())];
        assert_eq!(
            reading(group_id, false).next(IoResult::Values(rows)),
            Err(SetDisabledError::GroupWrite(GroupWriteError::Frozen))
        );
    }

    #[test]
    fn rejects_foreign_group() {
        let mut operation = reading(Ulid::from_bytes([1u8; 16]), true);
        let foreign = read_result(record(Ulid::from_bytes([2u8; 16]), false));
        assert_eq!(operation.next(foreign), Err(SetDisabledError::NotFound));
    }

    #[test]
    fn rejects_stray_answer() {
        // A write acknowledgement is not the record read.
        let mut operation = reading(Ulid::from_bytes([1u8; 16]), true);
        assert_eq!(
            operation.next(IoResult::Done),
            Err(SetDisabledError::Failed)
        );
    }
}
