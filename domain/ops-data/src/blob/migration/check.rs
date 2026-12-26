//! Checks one current version for stored copies that cannot be served.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::BlobEvent;
#[cfg(test)]
use aruna_core::events::Event;
use aruna_core::keyspaces::{
    BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, BROKEN_VERSION_KEYSPACE,
    PENDING_LOCATION_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::rows::{HeldChange, read_row};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobVersion, BlobVersionState, VersionKey,
};
use aruna_core::structs::storage::broken::{BrokenReason, BrokenVersion};
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::types::{Key, Value};
use thiserror::Error;

use aruna_ops_identity::groups::backends::backend_key;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CheckState {
    ReadVersion,
    ReadLocation,
    ReadStorage,
    Stat,
    Record,
}

/// What a check found for one version.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckOutcome {
    Healthy,
    Broken(BrokenReason),
    /// Nothing stored to check: no version, no copy, an unfinished copy, or on a User node no
    /// local copy.
    Skipped,
}

#[derive(Debug, Error, PartialEq)]
pub enum CheckVersionError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Blob(#[from] BlobError),
    #[error("version check failed: {0}")]
    Io(IoError),
}

impl From<IoError> for CheckVersionError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            other => Self::Io(other),
        }
    }
}

type Step = Result<Next<CheckOutcome>, CheckVersionError>;

/// Checks one version's copy: its location row, its group storage and one existence probe.
/// A broken version is recorded with the version record it saw; any other answer clears it. A
/// version that changed meanwhile is skipped.
#[derive(Debug, PartialEq)]
pub struct CheckVersionOperation {
    version_key: VersionKey,
    now_ms: u64,
    state: CheckState,
    /// The version row as it was read.
    seen: Option<Value>,
    version: Option<BlobVersion>,
    location: Option<BackendLocation>,
    outcome: Option<CheckOutcome>,
    /// A User node holds version records whose bytes a realm holder may serve.
    device: bool,
}

impl CheckVersionOperation {
    pub fn new(version_key: VersionKey, now_ms: u64) -> Self {
        Self {
            version_key,
            now_ms,
            state: CheckState::ReadVersion,
            seen: None,
            version: None,
            location: None,
            outcome: None,
            device: false,
        }
    }

    /// Checks on a User node, where a version without a local copy is no finding.
    pub fn for_device(mut self) -> Self {
        self.device = true;
        self
    }

    /// Writes or clears the broken row, then ends with `outcome`.
    fn record(&mut self, outcome: CheckOutcome) -> Step {
        let key = Key::from(self.version_key.to_bytes()?);
        let mut change = HeldChange {
            held: vec![(BLOB_VERSIONS_KEYSPACE, key.clone(), self.seen.clone())],
            ..HeldChange::default()
        };
        match (outcome, self.version.clone()) {
            (CheckOutcome::Broken(reason), Some(version)) => {
                let row = BrokenVersion {
                    reason,
                    version,
                    found_at_ms: self.now_ms,
                };
                let value = row.to_bytes()?.into();
                change.writes.push((BROKEN_VERSION_KEYSPACE, key, value));
            }
            _ => change.deletes.push((BROKEN_VERSION_KEYSPACE, key)),
        }
        self.outcome = Some(outcome);
        self.state = CheckState::Record;
        Ok(Next::Call(change.into_call()))
    }

    fn handle_version(&mut self, value: Option<&[u8]>) -> Step {
        let version = value.map(BlobVersion::from_bytes).transpose()?;
        let read = version.as_ref().and_then(|version| match &version.state {
            BlobVersionState::Materialized { .. } => {
                let key = version.location_key()?.to_bytes();
                Some(read_row(BLOB_LOCATIONS_KEYSPACE, key))
            }
            // An encrypted upload that nobody read yet has its archive in rows of its own.
            BlobVersionState::PendingContent { archive, .. } => {
                Some(read_row(PENDING_LOCATION_KEYSPACE, archive.to_bytes()))
            }
            _ => None,
        });
        self.version = version;
        let Some(read) = read else {
            return self.record(CheckOutcome::Skipped);
        };
        self.state = CheckState::ReadLocation;
        Ok(Next::Call(read))
    }

    fn handle_location(&mut self, value: Option<&[u8]>) -> Step {
        let Some(location) = value.map(BackendLocation::from_bytes).transpose()? else {
            let pending = (self.version.as_ref())
                .is_some_and(|version| version.state.pending_archive().is_some());
            let outcome = match self.device || pending {
                true => CheckOutcome::Skipped,
                false => CheckOutcome::Broken(BrokenReason::MissingRecord),
            };
            return self.record(outcome);
        };
        if location.staging || location.partial {
            return self.record(CheckOutcome::Skipped);
        }
        let storage = match &location.backend {
            BackendRef::Group(backend_id) => Some(backend_key(*backend_id)),
            BackendRef::Node(_) => None,
        };
        let Some(key) = storage else {
            return Ok(self.stat(location));
        };
        self.location = Some(location);
        self.state = CheckState::ReadStorage;
        Ok(Next::Call(read_row(STORAGE_BACKEND_KEYSPACE, key)))
    }

    fn handle_storage(&mut self, value: Option<&[u8]>) -> Step {
        let storage = value.map(GroupStorage::from_bytes).transpose()?;
        // A disabled storage still serves its copies, so it is asked like any other.
        match (storage, self.location.take()) {
            (Some(_), Some(location)) => Ok(self.stat(location)),
            _ => self.record(CheckOutcome::Broken(BrokenReason::StorageRemoved)),
        }
    }

    fn stat(&mut self, location: BackendLocation) -> Next<CheckOutcome> {
        self.state = CheckState::Stat;
        let stat = Effect::blob(BlobEffect::StatCopy { location });
        Next::Call(IoCall::Effect(Box::new(stat)))
    }
}

impl Operation for CheckVersionOperation {
    type Output = CheckOutcome;
    type Error = CheckVersionError;

    fn first(&mut self) -> Step {
        let key = self.version_key.to_bytes()?;
        Ok(Next::Call(read_row(BLOB_VERSIONS_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Step {
        match self.state {
            CheckState::ReadVersion => {
                self.seen = result.value()?;
                let seen = self.seen.clone();
                self.handle_version(seen.as_deref())
            }
            CheckState::ReadLocation => self.handle_location(result.value()?.as_deref()),
            CheckState::ReadStorage => self.handle_storage(result.value()?.as_deref()),
            CheckState::Stat => match result.blob()? {
                BlobEvent::CopyStat { exists: true } => self.record(CheckOutcome::Healthy),
                BlobEvent::CopyStat { exists: false } => {
                    self.record(CheckOutcome::Broken(BrokenReason::MissingBlob))
                }
                BlobEvent::Error(error) => Err(error.into()),
                other => Err(IoError::Unexpected {
                    expected: "BlobEvent::CopyStat",
                    got: other.label(),
                }
                .into()),
            },
            CheckState::Record => {
                let recorded = result.child::<bool, IoError>()??;
                let outcome = self.outcome.take().ok_or(IoError::Unfinished)?;
                Ok(Next::Done(match recorded {
                    true => outcome,
                    false => CheckOutcome::Skipped,
                }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::row_plan::PlanOperation;
    use aruna_core::structs::checksum::HASH_BLAKE3;
    use aruna_core::structs::storage::blob::ArchiveKey;
    use aruna_core::structs::storage::cleanup::CleanupStrategy;
    use aruna_core::structs::storage::format::{EncodingClass, StoredFormat};
    use aruna_core::structs::storage::group_backend::GroupBackendKind;
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_runner::testing::assert_serial;
    use std::collections::HashMap;
    use std::time::SystemTime;
    use ulid::Ulid;

    fn read(value: Option<Vec<u8>>) -> IoResult {
        IoResult::Values(vec![value.map(Into::into)])
    }

    fn stat(exists: bool) -> IoResult {
        IoResult::Event(Box::new(Event::blob(BlobEvent::CopyStat { exists })))
    }

    fn version(backend: BackendRef) -> BlobVersion {
        let created = SystemTime::UNIX_EPOCH;
        BlobVersion::materialized(
            [4; 32],
            backend,
            EncodingClass::Raw,
            created,
            Default::default(),
            None,
        )
    }

    fn location(backend: BackendRef) -> BackendLocation {
        BackendLocation {
            backend,
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "store".to_string(),
            backend_path: "b/k".to_string(),
            ulid: Ulid::from_bytes([3; 16]),
            format: StoredFormat::default(),
            created_by: Default::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 4,
            hashes: HashMap::from([(HASH_BLAKE3.to_string(), vec![4u8; 32])]),
        }
    }

    /// The record of a group storage, disabled or not.
    fn storage(backend_id: Ulid, disabled: bool) -> Vec<u8> {
        let record = GroupStorage {
            backend_id,
            group_id: Ulid::from_bytes([6; 16]),
            name: "lab".to_string(),
            kind: GroupBackendKind::Fs,
            public_config: HashMap::new(),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            disabled,
            cleanup: CleanupStrategy::Retain,
        };
        record.to_bytes().unwrap()
    }

    /// Drives a check of a version on `backend` up to the answer after its location read.
    fn located(backend: BackendRef) -> (CheckVersionOperation, Step) {
        let key = VersionKey::new("b", "k", Ulid::from_bytes([2; 16]));
        let mut operation = CheckVersionOperation::new(key, 9);
        let _ = operation.first();
        let _ = operation.next(read(Some(version(backend.clone()).to_bytes().unwrap())));
        let turn = operation.next(read(Some(location(backend).to_bytes().unwrap())));
        (operation, turn)
    }

    /// Answers the change of the broken row and returns the outcome and whether it was written.
    fn recorded(mut operation: CheckVersionOperation, turn: Step) -> (CheckOutcome, bool) {
        let Ok(Next::Call(IoCall::Child(mut change))) = turn else {
            panic!("expected the broken row change, got {turn:?}");
        };
        let written = format!("{change:?}").contains("writes: [(");
        assert_eq!(change.start().len(), 1, "the version is read again first");
        let recorded = aruna_core::calls::ChildOutcome::new(Ok::<_, IoError>(true));
        match operation.next(IoResult::Child(recorded)) {
            Ok(Next::Done(outcome)) => (outcome, written),
            other => panic!("expected the outcome, got {other:?}"),
        }
    }

    #[test]
    fn missing_blob_recorded() {
        let (mut operation, turn) = located(BackendRef::node_default());
        assert!(matches!(
            &turn,
            Ok(Next::Call(IoCall::Effect(effect)))
                if matches!(effect.as_ref().as_blob(), Some(BlobEffect::StatCopy { .. }))
        ));
        let turn = operation.next(stat(false));
        let outcome = recorded(operation, turn);
        assert_eq!(
            outcome,
            (CheckOutcome::Broken(BrokenReason::MissingBlob), true)
        );
    }

    // The archive of an encrypted upload that nobody read yet is asked for like any other copy.
    #[test]
    fn pending_archive_checked() {
        let copy = location(BackendRef::node_default());
        let archive = ArchiveKey::of(&copy);
        let created = SystemTime::UNIX_EPOCH;
        let version = BlobVersion::pending(archive.clone(), created, Default::default(), None);
        let start = || {
            let key = VersionKey::new("b", "k", Ulid::from_bytes([2; 16]));
            let mut operation = CheckVersionOperation::new(key, 9);
            let _ = operation.first();
            let turn = operation.next(read(Some(version.to_bytes().unwrap())));
            let row = read_row(PENDING_LOCATION_KEYSPACE, archive.to_bytes());
            assert_eq!(turn, Ok(Next::Call(row)));
            operation
        };
        let mut operation = start();
        let _ = operation.next(read(Some(copy.to_bytes().unwrap())));
        let turn = operation.next(stat(false));
        let broken = CheckOutcome::Broken(BrokenReason::MissingBlob);
        assert_eq!(recorded(operation, turn), (broken, true));

        // Its first read may have moved the row meanwhile.
        let mut operation = start();
        let turn = operation.next(read(None));
        assert_eq!(recorded(operation, turn), (CheckOutcome::Skipped, false));
    }

    #[test]
    fn healthy_copy_cleared() {
        let (mut operation, _) = located(BackendRef::node_default());
        let turn = operation.next(stat(true));
        assert_eq!(recorded(operation, turn), (CheckOutcome::Healthy, false));
    }

    #[test]
    fn removed_storage_recorded() {
        // A removed group storage is broken without asking the storage.
        let (mut operation, turn) = located(BackendRef::Group(Ulid::from_bytes([5; 16])));
        let Ok(Next::Call(IoCall::Read(reads))) = &turn else {
            panic!("expected the storage record read, got {turn:?}")
        };
        assert_eq!(reads[0].0, STORAGE_BACKEND_KEYSPACE);
        let turn = operation.next(read(None));
        let outcome = recorded(operation, turn);
        assert_eq!(
            outcome,
            (CheckOutcome::Broken(BrokenReason::StorageRemoved), true)
        );
    }

    #[test]
    fn disabled_storage_asked() {
        // A disabled storage still serves its copies, so an intact copy there is healthy.
        let backend = Ulid::from_bytes([5; 16]);
        let (mut operation, _) = located(BackendRef::Group(backend));
        let turn = operation.next(read(Some(storage(backend, true))));
        assert!(matches!(
            &turn,
            Ok(Next::Call(IoCall::Effect(effect)))
                if matches!(effect.as_ref().as_blob(), Some(BlobEffect::StatCopy { .. }))
        ));
        let turn = operation.next(stat(true));
        assert_eq!(recorded(operation, turn), (CheckOutcome::Healthy, false));
    }

    #[test]
    fn disabled_missing_recorded() {
        let backend = Ulid::from_bytes([5; 16]);
        let (mut operation, _) = located(BackendRef::Group(backend));
        let _ = operation.next(read(Some(storage(backend, true))));
        let turn = operation.next(stat(false));
        assert_eq!(
            recorded(operation, turn),
            (CheckOutcome::Broken(BrokenReason::MissingBlob), true)
        );
    }

    #[test]
    fn unreachable_storage_fails() {
        // A storage that cannot answer proves nothing: no outcome and no broken row.
        let backend = Ulid::from_bytes([5; 16]);
        let (mut operation, _) = located(BackendRef::Group(backend));
        let _ = operation.next(read(Some(storage(backend, true))));
        let error = BlobError::ReadError("timed out reading the path".to_string());
        let answer = IoResult::Event(Box::new(Event::blob(BlobEvent::Error(error))));
        assert!(matches!(
            operation.next(answer),
            Err(CheckVersionError::Blob(_))
        ));
    }

    #[test]
    fn device_copy_skipped() {
        // A device's version without a local location row is no finding; its row is cleared.
        let key = VersionKey::new("b", "k", Ulid::from_bytes([2; 16]));
        let mut operation = CheckVersionOperation::new(key, 9).for_device();
        let _ = operation.first();
        let stored = version(BackendRef::node_default()).to_bytes().unwrap();
        let _ = operation.next(read(Some(stored)));
        let turn = operation.next(read(None));
        assert_eq!(recorded(operation, turn), (CheckOutcome::Skipped, false));
    }

    #[test]
    fn missing_record_recorded() {
        let key = VersionKey::new("b", "k", Ulid::from_bytes([2; 16]));
        let mut operation = CheckVersionOperation::new(key, 9);
        let _ = operation.first();
        let stored = version(BackendRef::node_default()).to_bytes().unwrap();
        let _ = operation.next(read(Some(stored)));
        let turn = operation.next(read(None));
        let outcome = recorded(operation, turn);
        assert_eq!(
            outcome,
            (CheckOutcome::Broken(BrokenReason::MissingRecord), true)
        );
    }

    // A version that goes while its copy is checked leaves no broken row behind.
    #[tokio::test]
    async fn deleted_version_unrecorded() {
        let key = VersionKey::new("b", "k", Ulid::from_bytes([2; 16]));
        let backend = BackendRef::Group(Ulid::from_bytes([5; 16]));
        let (stored, row) = (version(backend.clone()), Key::from(key.to_bytes().unwrap()));
        let place = stored.location_key().unwrap().to_bytes().into();
        let rows = [
            (
                BLOB_VERSIONS_KEYSPACE,
                row.clone(),
                stored.to_bytes().unwrap().into(),
            ),
            (
                BLOB_LOCATIONS_KEYSPACE,
                place,
                location(backend).to_bytes().unwrap().into(),
            ),
        ];
        let check = async |context: DriverContext| {
            let check = CheckVersionOperation::new(key.clone(), 9);
            drive(check, &context).await.unwrap();
        };
        let delete = async |context: DriverContext| {
            let change = HeldChange {
                deletes: vec![
                    (BLOB_VERSIONS_KEYSPACE, row.clone()),
                    (BROKEN_VERSION_KEYSPACE, row.clone()),
                ],
                ..HeldChange::default()
            };
            drive(PlanOperation::new(change), &context).await.unwrap();
        };
        assert_serial(&rows, check, delete).await;
    }
}
