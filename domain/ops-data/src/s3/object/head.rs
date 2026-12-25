//! Runs S3 HeadObject: resolves object metadata without reading data.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::connectors::resolver::{ResolveBindingInput, resolve_binding_effect};
use crate::distribution::held::record_only;
use crate::s3::object::lookup::{FoundVersion, VersionLookup, VersionLookupError};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
#[cfg(test)]
use aruna_core::effects::Effect;
use aruna_core::effects::StagingSourceEffect;
use aruna_core::errors::{
    ConversionError, SourceResolutionError, StagingSourceError, StorageError,
};
use aruna_core::events::{Event, StagingSourceEvent, SubOperationEvent};
use aruna_core::keyspaces::{BLOB_LOCATIONS_KEYSPACE, PENDING_LOCATION_KEYSPACE};
use aruna_core::managed_copy::ManagedCopyError;
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::structs::checksum::HASH_MD5;
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::execution::staging::VersionSourceBinding;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::backend_import::ObjectIfMatch;
use aruna_core::structs::storage::blob::{BackendLocation, BlobVersion, BlobVersionState};
use aruna_core::structs::storage::multipart::MultipartChecksumType;
use aruna_core::types::Value;
use std::collections::HashMap;
use std::time::{Duration, SystemTime};
use thiserror::Error;
use ulid::Ulid;

#[derive(Debug, PartialEq)]
pub struct HeadObjectInput {
    pub bucket: String,
    pub key: String,
    pub version_id: Option<Ulid>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HeadObjectResult {
    pub location: Option<BackendLocation>,
    pub metadata: HashMap<String, String>,
    pub source_metadata: Option<SourceMetadata>,
    pub last_refresh: Option<SystemTime>,
    pub version_created_at: Option<SystemTime>,
    pub version_id: Option<Ulid>,
    pub resolved_version_id: Option<Ulid>,
    pub checksum_type: MultipartChecksumType,
    pub composite_hashes: HashMap<String, Vec<u8>>,
    pub part_count: Option<usize>,
    /// Refs stored on the version that was described. A derived write unions
    /// them with its destination default and never drops one.
    pub source_policies: Vec<PlacementPolicyRef>,
    /// Where the version's bytes come from, for a reference and a snapshot alike.
    pub source_binding: Option<VersionSourceBinding>,
}

impl HeadObjectResult {
    /// Evaluates a strong S3 `If-Match` precondition against this head result (with optional
    /// remote read info for versions held on another node).
    pub fn matches_if_match(
        &self,
        condition: &ObjectIfMatch,
        remote_info: Option<&aruna_core::structs::storage::object_read::ObjectInfo>,
    ) -> bool {
        if let Some(etag) = remote_info.and_then(|info| info.etag.as_deref()) {
            return condition.matches(Some(etag));
        }
        if let Some(md5) = self
            .location
            .as_ref()
            .and_then(|loc| loc.hashes.get(HASH_MD5))
            .map(hex::encode)
        {
            return condition.matches(Some(md5.as_str()));
        }
        let ref_etag = self
            .source_metadata
            .as_ref()
            .and_then(|meta| meta.etag.as_deref());
        condition.matches(ref_etag)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HeadObjectState {
    Lookup,
    ResolveReferenceAccess,
    HeadReferenceSource,
}

#[derive(Debug, Error, PartialEq)]
pub enum HeadObjectError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("State [{state:?}] invalid: expected [{expected:?}] - received [{received}]")]
    InvalidStateEvent {
        state: HeadObjectState,
        expected: &'static str,
        received: &'static str,
    },
    #[error("The specified key does not exist.")]
    NoSuchKey,
    #[error("The specified version does not exist.")]
    NoSuchVersion,
    #[error("The specified version is a delete marker.")]
    DeleteMarker,
    #[error(transparent)]
    ResolveReferenceError(#[from] SourceResolutionError),
    #[error(transparent)]
    StagingSourceError(#[from] StagingSourceError),
    #[error(transparent)]
    ManagedCopyError(#[from] ManagedCopyError),
    #[error("HeadObject failed")]
    HeadObjectFailed,
}

impl From<IoError> for HeadObjectError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

impl From<VersionLookupError> for HeadObjectError {
    fn from(error: VersionLookupError) -> Self {
        match error {
            VersionLookupError::Storage(error) => Self::StorageError(error),
            VersionLookupError::Conversion(error) => Self::ConversionError(error),
            VersionLookupError::Managed(error) => Self::ManagedCopyError(error),
            VersionLookupError::NoSuchKey => Self::NoSuchKey,
            VersionLookupError::NoSuchVersion => Self::NoSuchVersion,
            VersionLookupError::DeleteMarker => Self::DeleteMarker,
            VersionLookupError::Failed => Self::HeadObjectFailed,
        }
    }
}

/// Reads the version in one snapshot in a child; a reference to another Aruna node then asks
/// that source for its current metadata, outside the snapshot.
#[derive(Debug, PartialEq)]
pub struct HeadObjectOperation {
    now_ms: u64,
    input: HeadObjectInput,
    state: HeadObjectState,
    found: Option<FoundVersion>,
    records: bool,
}

type HeadTurn = Result<Next<HeadObjectResult>, HeadObjectError>;

impl Operation for HeadObjectOperation {
    type Output = HeadObjectResult;
    type Error = HeadObjectError;

    fn first(&mut self) -> HeadTurn {
        Ok(Next::Call(IoCall::child(VersionLookup::new(
            self.input.bucket.clone(),
            self.input.key.clone(),
            self.input.version_id,
            false,
        ))))
    }

    fn next(&mut self, result: IoResult) -> HeadTurn {
        match self.state {
            HeadObjectState::Lookup => {
                self.looked_up(result.child::<FoundVersion, VersionLookupError>()?)
            }
            HeadObjectState::ResolveReferenceAccess => self.access_resolved(result.event()?),
            HeadObjectState::HeadReferenceSource => self.source_answered(result.event()?),
        }
    }

    // A missing key or version is a normal answer, for example when an import checks a key first.
    fn expected_error(error: &Self::Error) -> bool {
        matches!(
            error,
            HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker
        )
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

impl HeadObjectOperation {
    pub fn new(input: HeadObjectInput) -> Self {
        Self {
            now_ms: 0,
            input,
            state: HeadObjectState::Lookup,
            found: None,
            records: false,
        }
    }

    /// Describes a version whose bytes only other members hold from its record, for a caller that
    /// reads them through a holder. The record names no ETag.
    pub fn with_records(mut self) -> Self {
        self.records = true;
        self
    }

    fn result(&self, found: FoundVersion) -> HeadObjectResult {
        let summary = found.summary;
        HeadObjectResult {
            location: found.location,
            metadata: found.metadata,
            source_metadata: found.source_metadata,
            last_refresh: found.last_refresh,
            version_created_at: found.created_at,
            version_id: found.version_id.or(self.input.version_id),
            resolved_version_id: found.version_id,
            checksum_type: (summary.as_ref())
                .map_or(MultipartChecksumType::FullObject, |it| it.checksum_type),
            part_count: summary.as_ref().map(|summary| summary.part_count),
            composite_hashes: summary.map(|it| it.composite_hashes).unwrap_or_default(),
            source_policies: found.source_policies,
            source_binding: found.source_binding,
        }
    }

    fn invalid(&self, expected: &'static str, event: Event) -> HeadTurn {
        Err(HeadObjectError::InvalidStateEvent {
            state: self.state.clone(),
            expected,
            received: event.label(),
        })
    }

    fn looked_up(&mut self, outcome: Result<FoundVersion, VersionLookupError>) -> HeadTurn {
        let mut found = outcome?;
        let native = found.native_reference.take();
        let Some(source) = native.filter(|source| !(self.records && record_only(source))) else {
            return Ok(Next::Done(self.result(found)));
        };
        self.found = Some(found);
        self.state = HeadObjectState::ResolveReferenceAccess;
        let resolve = resolve_binding_effect(ResolveBindingInput {
            source,
            group_id: None,
        });
        Ok(Next::Call(resolve.into()))
    }

    fn access_resolved(&mut self, event: Event) -> HeadTurn {
        match event {
            Event::SubOperation(SubOperationEvent::VersionAccessResolved { result }) => {
                match *result {
                    Ok(access) => {
                        self.state = HeadObjectState::HeadReferenceSource;
                        Ok(Next::Call(IoCall::staging(StagingSourceEffect::Head {
                            access,
                        })))
                    }
                    Err(error) => Err(error.into()),
                }
            }
            other => self.invalid(
                "Event::SubOperation(SubOperationEvent::VersionSourceAccessResolved)",
                other,
            ),
        }
    }

    fn source_answered(&mut self, event: Event) -> HeadTurn {
        match event.into_staging() {
            Ok(StagingSourceEvent::HeadResult { metadata }) => {
                let mut found = self.found.take().ok_or(IoError::Unfinished)?;
                found.source_metadata = Some(metadata);
                found.last_refresh =
                    Some(SystemTime::UNIX_EPOCH + Duration::from_millis(self.now_ms));
                found.location = None;
                found.created_at = None;
                Ok(Next::Done(self.result(found)))
            }
            Ok(StagingSourceEvent::Error { error }) => Err(error.into()),
            Ok(other) => {
                let other = Event::staging(other);
                self.invalid(
                    "Event::StagingSource(StagingSourceEvent::HeadResult)",
                    other,
                )
            }
            Err(other) => self.invalid(
                "Event::StagingSource(StagingSourceEvent::HeadResult)",
                other,
            ),
        }
    }
}

pub(crate) enum HeadMatch {
    Matched,
    Refused,
    Read(IoCall),
}

pub(crate) fn match_head(head: Option<&BlobVersion>, condition: &ObjectIfMatch) -> HeadMatch {
    let Some(head) = head.filter(|version| !version.is_deleted()) else {
        return HeadMatch::Refused;
    };
    match condition {
        ObjectIfMatch::Any => HeadMatch::Matched,
        ObjectIfMatch::Weak => HeadMatch::Refused,
        ObjectIfMatch::Strong(_) => match &head.state {
            BlobVersionState::Materialized { .. } => match head.location_key() {
                Some(key) => HeadMatch::Read(read_row(BLOB_LOCATIONS_KEYSPACE, key.to_bytes())),
                None => HeadMatch::Refused,
            },
            BlobVersionState::PendingContent { archive, .. } => {
                HeadMatch::Read(read_row(PENDING_LOCATION_KEYSPACE, archive.to_bytes()))
            }
            BlobVersionState::Reference {
                cached_metadata, ..
            } if condition.matches(cached_metadata.etag.as_deref()) => HeadMatch::Matched,
            BlobVersionState::Reference { .. } | BlobVersionState::Deleted => HeadMatch::Refused,
        },
    }
}

/// Checks the stored head version against the conditions of a write; `None` when the write may
/// only create an object and one lives there.
pub(crate) fn match_live(
    version: Option<Value>,
    create_only: bool,
    if_match: Option<&ObjectIfMatch>,
) -> Option<HeadMatch> {
    let head = version.and_then(|bytes| BlobVersion::from_bytes(bytes.as_ref()).ok());
    let live = head.as_ref().is_some_and(|version| !version.is_deleted());
    let matched = |expected| match_head(head.as_ref(), expected);
    (!(create_only && live)).then(|| if_match.map_or(HeadMatch::Matched, matched))
}

pub(crate) fn match_location(condition: &ObjectIfMatch, value: Option<Value>) -> bool {
    let actual = value
        .and_then(|raw| BackendLocation::from_bytes(raw.as_ref()).ok())
        .and_then(|location| location.hashes.get(HASH_MD5).map(hex::encode));
    condition.matches(actual.as_deref())
}

#[cfg(test)]
#[path = "object_head_tests.rs"]
mod tests;
