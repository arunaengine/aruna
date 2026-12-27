//! Creates, reads, lists and deletes sync relationships in both direction keyspaces.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod create;
pub mod delete;
pub mod get;
pub mod list;
pub mod remove;
pub mod store;
#[cfg(test)]
mod tests;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{
    RELATIONSHIP_IN_KEYSPACE, RELATIONSHIP_OUT_KEYSPACE, SYNC_REFERENCE_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::PrefixPages;
use aruna_core::structs::sync_relationship::{
    SyncRelationship, SyncState, sync_relationship_key, sync_relationship_prefix,
};
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use thiserror::Error;
use ulid::Ulid;

const RELATIONSHIP_PAGE_SIZE: usize = 128;
/// Why a sync failed whose creator's account was switched off.
pub(crate) const ACCOUNT_DEACTIVATED: &str = "account_deactivated";
/// Why a relationship failed whose creator may no longer read the source.
pub(crate) const ACCESS_DENIED: &str = "access_denied";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncRelationshipDirection {
    Outgoing,
    Incoming,
}

impl SyncRelationshipDirection {
    fn keyspace(self) -> &'static str {
        match self {
            Self::Outgoing => RELATIONSHIP_OUT_KEYSPACE,
            Self::Incoming => RELATIONSHIP_IN_KEYSPACE,
        }
    }

    fn bucket(self, relationship: &SyncRelationship) -> Option<&str> {
        match self {
            Self::Outgoing => relationship.source.bucket(),
            Self::Incoming => relationship.target.bucket(),
        }
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum SyncRelationshipError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error("sync relationship not found")]
    NotFound,
    #[error("sync relationship already exists")]
    Duplicate,
    #[error("sync relationship creation was rolled back")]
    RolledBack,
    #[error("a bucket stored on several nodes cannot be the source or target of a sync")]
    Distributed,
    #[error(transparent)]
    Io(IoError),
}

impl From<IoError> for SyncRelationshipError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            other => Self::Io(other),
        }
    }
}

/// Deletes the reference fingerprints the source keeps for one relationship, a page at a time,
/// before its outgoing record goes.
#[derive(Debug, PartialEq)]
struct ClearFingerprintsOperation {
    pages: PrefixPages,
    deleting: bool,
}

impl Operation for ClearFingerprintsOperation {
    type Output = ();
    type Error = SyncRelationshipError;

    /// A fingerprint only saves a repeated transfer, so one written meanwhile changes no outcome.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, SyncRelationshipError> {
        Ok(Next::Call(self.pages.call()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, SyncRelationshipError> {
        if std::mem::take(&mut self.deleting) {
            result.done()?;
        } else {
            let rows = self.pages.take(result)?;
            if !rows.is_empty() {
                self.deleting = true;
                let keys = (rows.into_iter())
                    .map(|(key, _)| (SYNC_REFERENCE_KEYSPACE, key))
                    .collect();
                return Ok(Next::Call(IoCall::Delete(keys)));
            }
        }
        match self.pages.done() {
            true => Ok(Next::Done(())),
            false => Ok(Next::Call(self.pages.call())),
        }
    }
}

impl ClearFingerprintsOperation {
    fn new(relationship_id: Ulid) -> Self {
        let prefix = relationship_id.to_bytes().to_vec();
        Self {
            pages: PrefixPages::new(SYNC_REFERENCE_KEYSPACE, prefix, RELATIONSHIP_PAGE_SIZE),
            deleting: false,
        }
    }
}

/// Answers a removal: the held `record` call follows the cleared fingerprints, then it ends.
fn record_step(
    record: &mut Option<IoCall>,
    result: IoResult,
) -> Result<Next<()>, SyncRelationshipError> {
    if let Some(record) = record.take() {
        result.child::<(), SyncRelationshipError>()??;
        return Ok(Next::Call(record));
    }
    result.done()?;
    Ok(Next::Done(()))
}

/// Whether `existing` keeps `wanted` from being made. A detached stub does not, and neither does one
/// that failed because its creator lost the access, unless that person asks: they resume it.
pub fn blocks_create(existing: &SyncRelationship, wanted: &SyncRelationship) -> bool {
    let abandoned = match &existing.state {
        SyncState::Detached => return false,
        SyncState::Failed { reason } => {
            [ACCESS_DENIED, ACCOUNT_DEACTIVATED].contains(&reason.as_str())
        }
        _ => false,
    };
    let same = (&existing.source, &existing.target, existing.mode)
        == (&wanted.source, &wanted.target, wanted.mode);
    same && !(abandoned && existing.created_by != wanted.created_by)
}

fn storage_key(
    direction: SyncRelationshipDirection,
    relationship: &SyncRelationship,
) -> Result<Key, ConversionError> {
    let bucket = direction.bucket(relationship).ok_or_else(|| {
        ConversionError::FromStrError("sync relationship endpoint is not an S3 ARN".to_string())
    })?;
    Ok(ByteView::from(sync_relationship_key(
        bucket,
        relationship.id,
    )))
}

/// The pages of relationships of `direction`, of one bucket or of all.
fn pages(direction: SyncRelationshipDirection, bucket: Option<&str>) -> PrefixPages {
    let prefix = ByteView::from(bucket.map(sync_relationship_prefix).unwrap_or_default());
    PrefixPages::new(direction.keyspace(), prefix, RELATIONSHIP_PAGE_SIZE)
}

/// Writes `relationship` in the keyspace of `direction`.
fn write_call(
    direction: SyncRelationshipDirection,
    relationship: &SyncRelationship,
) -> Result<IoCall, ConversionError> {
    let row = (
        direction.keyspace(),
        storage_key(direction, relationship)?,
        ByteView::from(relationship.to_bytes()?),
    );
    Ok(IoCall::Write(vec![row]))
}

/// Deletes `relationship` from the keyspace of `direction`.
fn delete_call(
    direction: SyncRelationshipDirection,
    relationship: &SyncRelationship,
) -> Result<IoCall, ConversionError> {
    relationship.validate()?;
    let row = (direction.keyspace(), storage_key(direction, relationship)?);
    Ok(IoCall::Delete(vec![row]))
}

fn parse_values(
    direction: SyncRelationshipDirection,
    values: Vec<(Key, Value)>,
) -> Result<Vec<SyncRelationship>, ConversionError> {
    values
        .into_iter()
        .map(|(key, value)| {
            let relationship = SyncRelationship::from_bytes(value.as_ref())?;
            if storage_key(direction, &relationship)? != key {
                return Err(ConversionError::FromStrError(
                    "sync relationship key does not match payload".to_string(),
                ));
            }
            Ok(relationship)
        })
        .collect()
}
