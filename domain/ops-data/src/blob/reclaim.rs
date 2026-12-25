//! Deletes one blob copy that no alias references any more, after checking its owners.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::id_mint::IdMint;
use std::time::SystemTime;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{
    BACKEND_VERSION_KEYSPACE, BLOB_CLEANUP_KEYSPACE, BLOB_LOCATIONS_KEYSPACE,
    BLOB_RECLAIM_KEYSPACE, BLOB_VERSIONS_KEYSPACE, COPY_OWNER_KEYSPACE, FILE_PROOF_KEYSPACE,
    PATHS_INDEX_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::structs::storage::backend_import::version_key;
use aruna_core::structs::storage::blob::{
    ArchiveKey, BackendLocation, BackendRef, BlobCleanupWork, BlobLocationKey, BlobVersion,
    CopyOwner, HashIndex, VersionKey,
};
use aruna_core::structs::storage::cleanup::{ReclaimCandidate, ReclaimCandidateKey};
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::structs::storage::outboard::{OUTBOARD_MIN_SIZE, drop_outboard_work};
use aruna_core::structs::storage::proof::{proof_id, proof_keys};
use aruna_core::types::{Key, Value};
use thiserror::Error;

use crate::s3::usage::{StoredDelta, UsageCounterUpdate, UsageUpdateError};
use aruna_core::structs::storage::cleanup::schedule_cleanup_effect;
use aruna_ops_identity::groups::backends::backend_key;

/// Hash aliases read per page; the next page continues after the last one.
const ALIAS_PAGE: usize = 256;

/// What one candidate resolved to. `Dropped` covers every reason the queue row
/// is stale: retain, a vanished backend, or a location that is already gone.
/// `NotDue` keeps the row: the candidate or grace changed after the sweep read it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReclaimVerdict {
    Freed { bytes: u64 },
    Pinned,
    Dropped,
    NotDue,
}

#[derive(Debug, Error, PartialEq)]
pub enum ReclaimBlobError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Usage(#[from] UsageUpdateError),
    #[error("reclaim failed")]
    Failed,
    #[error("indexed blob version is missing")]
    MissingOwner,
    #[error("reclaim storage failed: {0}")]
    Io(IoError),
}

impl From<IoError> for ReclaimBlobError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(_) | IoError::Conflict => Self::Storage(error.into()),
            other => Self::Io(other),
        }
    }
}

type Turn = Result<Next<ReclaimVerdict>, ReclaimBlobError>;

/// Deletes one unreferenced copy. Everything that decides it happens inside one
/// transaction: the candidate, tenant fence, location and full alias scan, so
/// a concurrent write either loses its commit or pins the hash first.
#[derive(Debug, PartialEq)]
pub struct ReclaimBlobOperation {
    now_ms: u64,
    ids: IdMint,
    key: ReclaimCandidateKey,
    enqueued_at: SystemTime,
    sweep_time: SystemTime,
    state: ReclaimState,
    location: Option<BackendLocation>,
    next_alias_page: Option<Key>,
    usage_update: Option<UsageCounterUpdate>,
    /// The verdict the transaction commits with.
    verdict: Option<ReclaimVerdict>,
    /// Frees the copy whatever the strategy and without a queued candidate.
    forced: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ReclaimState {
    ReadCandidate,
    FenceBackend,
    ReadLocation,
    ScanAliases,
    ReadVersions,
    ReadOwners,
    DeleteRows,
    QueueCleanup,
    UpdateUsage,
}

impl Operation for ReclaimBlobOperation {
    type Output = ReclaimVerdict;
    type Error = ReclaimBlobError;

    fn first(&mut self) -> Turn {
        let read = read_row(BLOB_RECLAIM_KEYSPACE, self.key.to_bytes());
        self.call(ReclaimState::ReadCandidate, read)
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.state {
            ReclaimState::ReadCandidate => self.handle_candidate(result.value()?),
            ReclaimState::FenceBackend => self.handle_fence(result.value()?),
            ReclaimState::ReadLocation => self.handle_location(result.value()?),
            ReclaimState::ScanAliases => {
                let (rows, next) = result.page()?;
                self.handle_alias_page(rows, next)
            }
            ReclaimState::ReadVersions => self.handle_versions(result.values()?),
            ReclaimState::ReadOwners => match result.page()?.0.is_empty() {
                true => self.free_copy(),
                false => self.drop_candidate(ReclaimVerdict::Pinned),
            },
            ReclaimState::DeleteRows => {
                result.done()?;
                self.handle_rows_deleted()
            }
            ReclaimState::QueueCleanup => {
                result.done()?;
                self.debit_usage()
            }
            ReclaimState::UpdateUsage => self.handle_usage(result),
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl ReclaimBlobOperation {
    /// Frees a renamed file's old location: the rename replaced it, so no strategy keeps it.
    /// The transaction still proves that no version or archive reads it.
    pub fn forced(mut self) -> Self {
        self.forced = true;
        self
    }

    pub fn new(key: ReclaimCandidateKey, enqueued_at: SystemTime, sweep_time: SystemTime) -> Self {
        Self {
            now_ms: 0,
            ids: IdMint::default(),
            key,
            enqueued_at,
            sweep_time,
            state: ReclaimState::ReadCandidate,
            location: None,
            next_alias_page: None,
            usage_update: None,
            verdict: None,
            forced: false,
        }
    }

    fn location_key(&self) -> BlobLocationKey {
        BlobLocationKey::new(self.key.blake3, self.key.encoding, self.key.backend.clone())
    }

    fn call(&mut self, state: ReclaimState, call: IoCall) -> Turn {
        self.state = state;
        Ok(Next::Call(call))
    }

    /// Ends the candidate without touching the bytes: the queue row goes, the
    /// location row stays.
    fn drop_candidate(&mut self, verdict: ReclaimVerdict) -> Turn {
        self.verdict = Some(verdict);
        let delete = vec![(BLOB_RECLAIM_KEYSPACE, self.key.to_bytes().into())];
        self.call(ReclaimState::DeleteRows, IoCall::Delete(delete))
    }

    fn handle_candidate(&mut self, value: Option<Value>) -> Turn {
        match parsed(value, ReclaimCandidate::from_bytes)? {
            _ if self.forced => {}
            None => return self.drop_candidate(ReclaimVerdict::Dropped),
            // The candidate changed after the sweep read it: it is simply not due yet.
            Some(candidate) if candidate.enqueued_at != self.enqueued_at => {
                return Ok(Next::Done(ReclaimVerdict::NotDue));
            }
            Some(_) => {}
        }
        match self.key.backend {
            BackendRef::Group(backend_id) => {
                let read = read_row(STORAGE_BACKEND_KEYSPACE, backend_key(backend_id));
                self.call(ReclaimState::FenceBackend, read)
            }
            BackendRef::Node(_) => self.read_location(),
        }
    }

    /// Re-checks the tenant's strategy under the transaction, so a flip to
    /// retain conflicts with this sweep instead of racing it. A grace the tenant
    /// lengthened since the sweep read it makes the candidate not due again.
    fn handle_fence(&mut self, value: Option<Value>) -> Turn {
        let Some(record) = parsed(value, GroupStorage::from_bytes)? else {
            return self.drop_candidate(ReclaimVerdict::Dropped);
        };
        if self.forced {
            return self.read_location();
        }
        let Some(after) = record.cleanup.grace() else {
            return self.drop_candidate(ReclaimVerdict::Dropped);
        };
        match self.enqueued_at.checked_add(after) {
            Some(due) if due <= self.sweep_time => self.read_location(),
            _ => Ok(Next::Done(ReclaimVerdict::NotDue)),
        }
    }

    fn read_location(&mut self) -> Turn {
        let read = read_row(BLOB_LOCATIONS_KEYSPACE, self.location_key().to_bytes());
        self.call(ReclaimState::ReadLocation, read)
    }

    fn handle_location(&mut self, value: Option<Value>) -> Turn {
        let Some(location) = parsed(value, BackendLocation::from_bytes)? else {
            return self.drop_candidate(ReclaimVerdict::Dropped);
        };
        // Staged and partial copies belong to the hidden sweep and never
        // credited the stored counters, so debiting them would underflow.
        if location.staging || location.partial {
            return self.drop_candidate(ReclaimVerdict::Dropped);
        }
        self.location = Some(location);
        self.scan_aliases(None)
    }

    fn scan_aliases(&mut self, start: Option<Key>) -> Turn {
        let page = IoCall::Page {
            space: PATHS_INDEX_KEYSPACE,
            prefix: HashIndex::hash_prefix(&self.key.blake3)?.into(),
            after: start,
            limit: ALIAS_PAGE,
        };
        self.call(ReclaimState::ScanAliases, page)
    }

    fn handle_alias_page(&mut self, values: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        self.next_alias_page = next;
        let reads = values
            .iter()
            .map(|(key, _)| {
                let alias = HashIndex::from_bytes(key.as_ref())?;
                let version = VersionKey::new(&alias.bucket, &alias.key, alias.version_id);
                Ok((BLOB_VERSIONS_KEYSPACE, version.to_bytes()?.into()))
            })
            .collect::<Result<Vec<_>, ConversionError>>()?;
        if reads.is_empty() {
            return self.continue_scan();
        }
        self.call(ReclaimState::ReadVersions, IoCall::Read(reads))
    }

    /// A version naming this exact copy pins it. Missing or undecodable indexed
    /// versions fail the sweep closed and leave the candidate queued.
    fn handle_versions(&mut self, values: Vec<Option<Value>>) -> Turn {
        let wanted = self.location_key();
        for value in values {
            let value = value.ok_or(ReclaimBlobError::MissingOwner)?;
            let version = BlobVersion::from_bytes(value.as_ref())?;
            if version.location_key() == Some(wanted.clone()) {
                return self.drop_candidate(ReclaimVerdict::Pinned);
            }
        }
        self.continue_scan()
    }

    fn continue_scan(&mut self) -> Turn {
        match self.next_alias_page.take() {
            Some(start) => self.scan_aliases(Some(start)),
            None => self.read_owners(),
        }
    }

    /// Versions still pending or mid-promotion own a Pithos archive without a hash alias.
    fn read_owners(&mut self) -> Turn {
        let location = self.location.as_ref().ok_or(ReclaimBlobError::Failed)?;
        let archive = ArchiveKey::of(location);
        let page = IoCall::Page {
            space: COPY_OWNER_KEYSPACE,
            prefix: CopyOwner::prefix(&archive).into(),
            after: None,
            limit: 2,
        };
        self.call(ReclaimState::ReadOwners, page)
    }

    /// The free path: location row, queue row, physical delete and the counter
    /// debit all commit together, so no window shows the copy as unreferenced
    /// while its bytes are neither queued for deletion nor still charged.
    fn free_copy(&mut self) -> Turn {
        let location = self.location.clone().ok_or(ReclaimBlobError::Failed)?;
        self.verdict = Some(ReclaimVerdict::Freed {
            bytes: location.stored_size(),
        });
        let mut deletes = vec![
            (
                BLOB_LOCATIONS_KEYSPACE,
                self.location_key().to_bytes().into(),
            ),
            (BLOB_RECLAIM_KEYSPACE, self.key.to_bytes().into()),
        ];
        if location.is_external() {
            let key = version_key(location.ulid);
            deletes.push((BACKEND_VERSION_KEYSPACE, key));
            let proofs = proof_keys(proof_id(&location), location.blob_size);
            deletes.extend(proofs.map(|key| (FILE_PROOF_KEYSPACE, key)));
        }
        self.call(ReclaimState::DeleteRows, IoCall::Delete(deletes))
    }

    fn freed(&self) -> bool {
        matches!(self.verdict, Some(ReclaimVerdict::Freed { .. }))
    }

    fn handle_rows_deleted(&mut self) -> Turn {
        let Some(location) = self.location.clone().filter(|_| self.freed()) else {
            return self.commit();
        };
        // Bytes Aruna found on a tenant backend are never deleted; only the row goes.
        if location.is_external() {
            return self.debit_usage();
        }
        let outboard = drop_outboard_work(&location, OUTBOARD_MIN_SIZE);
        let delete = BlobCleanupWork::DeleteBlob { location };
        let mut rows = Vec::with_capacity(2);
        for work in std::iter::once(delete).chain(outboard) {
            let key = self.ids.mint(self.now_ms).to_bytes().to_vec().into();
            rows.push((BLOB_CLEANUP_KEYSPACE, key, work.to_bytes()?.into()));
        }
        self.call(ReclaimState::QueueCleanup, IoCall::Write(rows))
    }

    fn debit_usage(&mut self) -> Turn {
        let location = self.location.as_ref().ok_or(ReclaimBlobError::Failed)?;
        let bytes = -i128::from(location.stored_size());
        let stored = StoredDelta::of_copy(location, -1, bytes).unwrap_or_else(|| {
            StoredDelta::new(self.key.blake3, self.key.backend.clone(), -1, bytes)
        });
        let mut update = UsageCounterUpdate::for_stored(stored);
        if update.is_noop() {
            return self.commit();
        }
        let call = update.start_calls(self.ids.mint(self.now_ms)).into_call();
        self.usage_update = Some(update);
        self.call(ReclaimState::UpdateUsage, call)
    }

    fn handle_usage(&mut self, result: IoResult) -> Turn {
        let update = self.usage_update.as_mut().ok_or(ReclaimBlobError::Failed)?;
        match update.step_calls(result)? {
            Some(call) => Ok(Next::Call(call.into_call())),
            None => self.commit(),
        }
    }

    /// A freed copy wakes the cleanup queue once the transaction commits.
    fn commit(&mut self) -> Turn {
        let verdict = self.verdict.ok_or(ReclaimBlobError::Failed)?;
        let calls = match self.freed() {
            true => vec![schedule_cleanup_effect().into()],
            false => Vec::new(),
        };
        Ok(Next::Then {
            output: verdict,
            calls,
        })
    }
}

fn parsed<T>(
    value: Option<Value>,
    decode: impl FnOnce(&[u8]) -> Result<T, ConversionError>,
) -> Result<Option<T>, ReclaimBlobError> {
    Ok(value.map(|value| decode(value.as_ref())).transpose()?)
}

#[cfg(test)]
#[path = "copy_reclaim_tests.rs"]
mod tests;
