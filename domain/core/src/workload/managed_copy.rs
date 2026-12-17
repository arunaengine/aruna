//! Keeps the local inventory of the version copies this node may serve.
//! Every registration and removal joins the transaction that makes the copy visible.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::effects::{Effect, IterStart, StorageEffect};
use crate::errors::ConversionError;
use crate::events::{Event, StorageEvent};
use crate::id::NodeId;
use crate::keyspaces::{MANAGED_COPY_KEYSPACE, NODE_SUBJECT_KEYSPACE};
use crate::structs::placement::node_subject::{NODE_SUBJECT_KEY, NodeSubjectRecord};
use crate::structs::placement::policy::{PlacementPolicyError, PlacementPolicyRef};
use crate::structs::storage::blob::{
    BackendLocation, CopyOrigin, ManagedCopyKey, ManagedCopyRecord, ManagedCopyState, VersionKey,
};
use crate::types::{Effects, Key, TxnId, Value};
use smallvec::smallvec;
use thiserror::Error;

/// Bounded page size for every local managed-copy scan.
pub const COPY_PAGE_LIMIT: usize = 256;

#[derive(Debug, Error, PartialEq)]
pub enum ManagedCopyError {
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Policy(#[from] PlacementPolicyError),
    #[error("a staging or partial copy must not be registered")]
    UnstableCopy,
    #[error("no local registration for this version copy")]
    Unregistered,
    #[error("the local copy is not serveable")]
    NotServeable(ManagedCopyState),
    #[error("the registration does not describe the requested copy")]
    Mismatched,
    #[error("this node advertises no placement subject")]
    NoSubject,
    #[error("this node has not revalidated its copies under the current subject")]
    ServingBlocked,
    #[error("unexpected event during managed-copy removal")]
    InvalidEvent,
}

/// One local registration. `subject_generation` is the one the gate admitted
/// under, so the row names the subject that allowed the copy, and `origin`
/// records why the copy is here.
pub struct CopyRegistration<'a> {
    pub version: VersionKey,
    pub node_id: NodeId,
    pub location: &'a BackendLocation,
    pub policies: &'a [PlacementPolicyRef],
    pub origin: CopyOrigin,
    pub subject_generation: u64,
    pub registered_at_ms: u64,
}

/// Registers one local copy. A staging or partial location is refused, so a
/// half-written blob stays unregistered and therefore unservable.
pub fn register_effect(
    registration: CopyRegistration<'_>,
    txn_id: Option<TxnId>,
) -> Result<Effect, ManagedCopyError> {
    let (key_space, key, value) = register_entry(registration)?;
    Ok(Effect::Storage(StorageEffect::Write {
        key_space,
        key,
        value,
        txn_id,
    }))
}

/// The same registration as a batch entry, for a transaction that commits the
/// copy together with the version it belongs to.
pub fn register_entry(
    registration: CopyRegistration<'_>,
) -> Result<(&'static str, Key, Value), ManagedCopyError> {
    if registration.location.staging || registration.location.partial {
        return Err(ManagedCopyError::UnstableCopy);
    }
    let record = ManagedCopyRecord::new(
        registration.version,
        registration.node_id,
        registration.location.clone(),
        registration.policies.to_vec(),
        registration.registered_at_ms,
        ManagedCopyState::Registered,
    )?
    .stored_under(registration.subject_generation)
    .from_origin(registration.origin);
    Ok((
        MANAGED_COPY_KEYSPACE,
        record.key().to_bytes()?.into(),
        record.to_bytes()?.into(),
    ))
}

pub fn read_effect(
    key: &ManagedCopyKey,
    txn_id: Option<TxnId>,
) -> Result<Effect, ManagedCopyError> {
    Ok(Effect::Storage(StorageEffect::Read {
        key_space: MANAGED_COPY_KEYSPACE,
        key: key.to_bytes()?.into(),
        txn_id,
    }))
}

/// Rewrites an existing registration under a new state, for rejoin,
/// subject-transition and verification quarantine.
pub fn transition_effect(
    record: &ManagedCopyRecord,
    state: ManagedCopyState,
    txn_id: Option<TxnId>,
) -> Result<Effect, ManagedCopyError> {
    let mut record = record.clone();
    record.state = state;
    Ok(Effect::Storage(StorageEffect::Write {
        key_space: MANAGED_COPY_KEYSPACE,
        key: record.key().to_bytes()?.into(),
        value: record.to_bytes()?.into(),
        txn_id,
    }))
}

/// The serveable registration in `value`, refused unless it names `old` and `stored`, the
/// location row read in the same transaction, still names `old`. A governed version moves only
/// while its registration names the old copy and may serve.
pub fn check_old_copy(
    value: Option<&[u8]>,
    stored: Option<&[u8]>,
    old: Option<&BackendLocation>,
) -> Result<ManagedCopyRecord, ManagedCopyError> {
    let copy = check_serveable(value)?;
    let stored = stored.map(BackendLocation::from_bytes).transpose()?;
    let old = old.filter(|old| stored.is_some_and(|stored| stored.same_object(old)));
    let old = old.ok_or(ManagedCopyError::Mismatched)?;
    // A repaired internal copy keeps the registrations of older versions under its location key.
    let named = match old.is_external() || old.format.bucket_key().is_some() {
        true => copy.location.same_object(old),
        false => old
            .location_key()
            .is_ok_and(|key| copy.location.location_key() == Ok(key)),
    };
    if !named {
        return Err(ManagedCopyError::Mismatched);
    }
    Ok(copy)
}

/// A governed version is unavailable without a serveable local registration.
/// An ungoverned version has no refs and never reaches this gate.
pub fn check_serveable(value: Option<&[u8]>) -> Result<ManagedCopyRecord, ManagedCopyError> {
    let Some(value) = value else {
        return Err(ManagedCopyError::Unregistered);
    };
    let record = ManagedCopyRecord::from_bytes(value)?;
    if record.state.is_serveable() {
        Ok(record)
    } else {
        Err(ManagedCopyError::NotServeable(record.state))
    }
}

/// The copy a caller asked about. Fields the caller cannot know are `None`.
pub struct CopyRequest<'a> {
    pub key: &'a ManagedCopyKey,
    pub node_id: Option<NodeId>,
    pub blake3: Option<[u8; 32]>,
    pub refs: &'a [PlacementPolicyRef],
    /// Subject generation this node advertises now. A governed row stored under
    /// an older one describes a subject that no longer exists here.
    pub subject_generation: Option<u64>,
}

/// A registration is evidence only for the exact copy it was read for. A row
/// naming another version, backend, node, digest or ref set says nothing about
/// the requested one and must never make it serveable.
pub fn validate_registration(
    value: Option<&[u8]>,
    request: &CopyRequest<'_>,
) -> Result<ManagedCopyRecord, ManagedCopyError> {
    let record = check_serveable(value)?;
    matched(record, request)
}

/// The registration of exactly this copy whatever its state, for a caller that
/// reports a copy the node holds but does not serve instead of hiding it.
/// Serving never uses this: it must fail closed on a non-serveable row.
pub fn registration_for(
    value: Option<&[u8]>,
    request: &CopyRequest<'_>,
) -> Result<ManagedCopyRecord, ManagedCopyError> {
    let Some(value) = value else {
        return Err(ManagedCopyError::Unregistered);
    };
    matched(ManagedCopyRecord::from_bytes(value)?, request)
}

fn matched(
    record: ManagedCopyRecord,
    request: &CopyRequest<'_>,
) -> Result<ManagedCopyRecord, ManagedCopyError> {
    let refs = PlacementPolicyRef::canonical_set(request.refs)?;
    let matches = &record.key() == request.key
        && request
            .node_id
            .is_none_or(|node_id| record.node_id == node_id)
        && request
            .blake3
            .is_none_or(|hash| record.location.get_blake3() == Some(hash.as_slice()))
        && !record.location.staging
        && !record.location.partial
        && (refs.is_empty()
            || request
                .subject_generation
                .is_none_or(|generation| record.subject_generation == generation))
        && record.policies == refs;
    match matches {
        true => Ok(record),
        false => Err(ManagedCopyError::Mismatched),
    }
}

/// Reads the local subject row alongside a registration, so one round trip
/// answers both "is this copy registered" and "may this node serve at all".
pub fn serve_reads(
    key: &ManagedCopyKey,
    txn_id: Option<TxnId>,
) -> Result<Effect, ManagedCopyError> {
    Ok(Effect::Storage(StorageEffect::BatchRead {
        reads: vec![
            (MANAGED_COPY_KEYSPACE, key.to_bytes()?.into()),
            (NODE_SUBJECT_KEYSPACE, Key::from(NODE_SUBJECT_KEY.to_vec())),
        ],
        txn_id,
    }))
}

/// Splits the `serve_reads` answer into its two raw values, leaving the verdict
/// to the caller: a reporting read describes a copy it may not serve.
pub fn split_reads(
    values: Vec<(Key, Option<Value>)>,
) -> Result<(Option<Value>, Option<Value>), ManagedCopyError> {
    let mut values = values.into_iter();
    let (_, copy) = values.next().ok_or(ManagedCopyError::InvalidEvent)?;
    let (_, subject) = values.next().ok_or(ManagedCopyError::InvalidEvent)?;
    Ok((copy, subject))
}

/// Splits the `serve_reads` answer. A missing subject row is not an admission:
/// a node that never advertised a subject serves nothing governed.
pub fn split_serve_reads(
    values: Vec<(Key, Option<Value>)>,
) -> Result<(Option<Value>, NodeSubjectRecord), ManagedCopyError> {
    let (copy, subject) = split_reads(values)?;
    let subject = subject.ok_or(ManagedCopyError::NoSubject)?;
    let record = NodeSubjectRecord::from_bytes(subject.as_ref())?;
    if record.serving_blocked {
        return Err(ManagedCopyError::ServingBlocked);
    }
    Ok((copy, record))
}

/// Scan prefix covering every local backend holding one logical version.
pub fn version_scope(version: &VersionKey) -> Result<Key, ManagedCopyError> {
    Ok(ManagedCopyKey::version_prefix(version)?.into())
}

/// Paginated scan. `scope` of `None` walks every copy this node registered,
/// which is what departure, subject transition and verification enumerate.
pub fn scan_effect(
    scope: Option<Key>,
    start_after: Option<Key>,
    limit: usize,
    txn_id: Option<TxnId>,
) -> Effect {
    Effect::Storage(StorageEffect::Iter {
        key_space: MANAGED_COPY_KEYSPACE,
        prefix: scope,
        start: start_after.map(IterStart::After),
        limit,
        txn_id,
    })
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ManagedCopyPage {
    pub entries: Vec<(ManagedCopyKey, ManagedCopyRecord)>,
    /// Cursor for the next `scan_effect`; `None` once the scope is exhausted.
    pub cursor: Option<Key>,
}

impl ManagedCopyPage {
    pub fn decode(event: Event) -> Result<Self, ManagedCopyError> {
        let Event::Storage(StorageEvent::IterResult {
            values,
            next_start_after,
        }) = event
        else {
            return Err(ManagedCopyError::InvalidEvent);
        };
        let mut entries = Vec::with_capacity(values.len());
        for (key, value) in values {
            entries.push((
                ManagedCopyKey::from_bytes(key.as_ref())?,
                ManagedCopyRecord::from_bytes(value.as_ref())?,
            ));
        }
        Ok(Self {
            entries,
            cursor: next_start_after,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RemovalPhase {
    Scanning,
    Deleting,
}

/// Removes every local registration of one logical version inside the caller's
/// transaction, so the copies stop being serveable exactly when the version does.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedCopyRemoval {
    scope: Key,
    cursor: Option<Key>,
    phase: RemovalPhase,
}

impl ManagedCopyRemoval {
    pub fn for_version(version: &VersionKey) -> Result<Self, ManagedCopyError> {
        Ok(Self {
            scope: version_scope(version)?,
            cursor: None,
            phase: RemovalPhase::Scanning,
        })
    }

    pub fn start(&mut self, txn_id: Option<TxnId>) -> Effects {
        self.phase = RemovalPhase::Scanning;
        smallvec![scan_effect(
            Some(self.scope.clone()),
            self.cursor.clone(),
            COPY_PAGE_LIMIT,
            txn_id,
        )]
    }

    /// `Ok(None)` once every registration in scope is deleted.
    pub fn step(
        &mut self,
        event: Event,
        txn_id: Option<TxnId>,
    ) -> Result<Option<Effects>, ManagedCopyError> {
        match self.phase {
            RemovalPhase::Scanning => {
                let Event::Storage(StorageEvent::IterResult {
                    values,
                    next_start_after,
                }) = event
                else {
                    return Err(ManagedCopyError::InvalidEvent);
                };
                if values.is_empty() {
                    return Ok(None);
                }
                self.cursor = next_start_after;
                self.phase = RemovalPhase::Deleting;
                let deletes = values
                    .into_iter()
                    .map(|(key, _)| (MANAGED_COPY_KEYSPACE, key))
                    .collect();
                Ok(Some(smallvec![Effect::Storage(
                    StorageEffect::BatchDelete { deletes, txn_id }
                )]))
            }
            RemovalPhase::Deleting => {
                let Event::Storage(StorageEvent::BatchDeleteResult { .. }) = event else {
                    return Err(ManagedCopyError::InvalidEvent);
                };
                // A cursor means the page was full: the scan resumes strictly
                // after the last deleted key, so removal always makes progress.
                match self.cursor.is_some() {
                    true => Ok(Some(self.start(txn_id))),
                    false => Ok(None),
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "managed_copy_tests.rs"]
mod pure_tests;
