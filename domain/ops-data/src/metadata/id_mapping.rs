//! Persistent id mapping rules: where a mapping lives, its revisions and the entries a
//! transition writes, plus its storage read and errors.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult};
use aruna_core::document::DocumentOutboxEvent;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::ID_MAPPING_KEYSPACE;
use aruna_core::rows::read_row;
use aruna_core::storage_entries::{shard_manifest_entry, sync_revision_entry};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::persistent_id::{
    PersistentIdMapping, PersistentIdRevision, persistent_id_change, persistent_id_key,
    persistent_id_target, secondary_index_entries,
};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::TxnId;
use byteview::ByteView;
use thiserror::Error;
use ulid::Ulid;

use crate::metadata::create_document::resolve_metadata_id;
use aruna_core::placement::fence::{admits, fence_read};
use aruna_core::placement::resolve_shard_holders;
use aruna_ops_identity::sync::outbox::record::{new_identified_record, outbox_write_entry};

#[derive(Debug, Error, PartialEq)]
pub enum PersistentIdError {
    #[error(transparent)]
    Storage(StorageError),
    #[error(transparent)]
    Conversion(ConversionError),
    /// A mint whose document has no live registry row on this authority.
    #[error("persistent id target document is absent")]
    DocumentMissing,
    #[error("persistent id intent has not reached this authority yet")]
    IntentMissing,
    #[error("persistent id authority is unavailable: {0}")]
    Unavailable(String),
    /// The mapping's bucket cut over to a new holder set mid-transition.
    #[error("persistent id mapping bucket cut over; retry the transition")]
    PlacementFenced,
}

// A storage failure or a lost conflict keeps its storage error, as before the runner owned
// the transaction; anything else leaves the authority unavailable.
impl From<IoError> for PersistentIdError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            other => Self::Unavailable(other.to_string()),
        }
    }
}

pub fn read_mapping_effect(document_id: Ulid, txn_id: Option<TxnId>) -> Effect {
    Effect::Storage(StorageEffect::Read {
        key_space: ID_MAPPING_KEYSPACE,
        key: ByteView::from(persistent_id_key(document_id)),
        txn_id,
    })
}

pub fn parse_mapping_read(event: Event) -> Result<Option<PersistentIdMapping>, PersistentIdError> {
    match event {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value
            .map(|bytes| {
                PersistentIdMapping::from_bytes(bytes.as_ref())
                    .map_err(PersistentIdError::Conversion)
            })
            .transpose(),
        Event::Storage(StorageEvent::Error { error }) => Err(PersistentIdError::Storage(error)),
        _ => Err(PersistentIdError::Storage(StorageError::ReadError(
            "unexpected event".to_string(),
        ))),
    }
}

/// The call that reads a document's mapping row.
pub fn mapping_call(document_id: Ulid) -> IoCall {
    read_row(ID_MAPPING_KEYSPACE, persistent_id_key(document_id))
}

/// The mapping a [`mapping_call`] read, when the row exists.
pub fn mapping_answer(result: IoResult) -> Result<Option<PersistentIdMapping>, PersistentIdError> {
    result
        .value()?
        .map(|value| PersistentIdMapping::from_bytes(value.as_ref()))
        .transpose()
        .map_err(PersistentIdError::Conversion)
}

/// The read of the mapping bucket's write fence, when the route resolved at a fenced generation.
pub fn fence_call(route: &Option<MappingRoute>) -> Option<IoCall> {
    let route = route.as_ref().filter(|route| route.generation > 0)?;
    Some(IoCall::Read(vec![fence_read(
        &route.realm_id,
        &route.placement,
    )]))
}

/// Checks a [`fence_call`] answer: a bucket closed past the route's generation refuses writes.
pub fn fence_answer(
    route: &Option<MappingRoute>,
    result: IoResult,
) -> Result<(), PersistentIdError> {
    let generation = route.as_ref().map_or(0, |route| route.generation);
    match admits(result.value()?.as_ref(), generation) {
        true => Ok(()),
        false => Err(PersistentIdError::PlacementFenced),
    }
}

/// Where a mapping row lives and who replicates it: the document-lifecycle
/// placement, never the deletable registry row, so a withdrawal still routes and
/// replicates after the document is gone.
#[derive(Debug, Clone, PartialEq)]
pub struct MappingRoute {
    pub realm_id: RealmId,
    pub placement: PlacementRef,
    pub peers: Vec<aruna_core::id::NodeId>,
    pub actor: aruna_core::id::NodeId,
    /// Activation generation the mapping's bucket resolved at. `0` means the
    /// realm has no activation yet, so no transition can be in flight.
    pub generation: u64,
}

/// The route for a caller that already holds the realm config, such as the delete
/// transaction that writes the tombstone alongside the registry row it removes.
pub fn mapping_route_for(
    config: &RealmConfigDocument,
    realm_id: RealmId,
    document_id: Ulid,
    actor: aruna_core::id::NodeId,
) -> Option<MappingRoute> {
    let placement = mapping_placement(config, realm_id, document_id).ok()?;
    Some(MappingRoute {
        realm_id,
        placement,
        peers: resolve_shard_holders(config, &placement),
        actor,
        generation: aruna_core::placement::fence::write_generation(config, &placement).unwrap_or(0),
    })
}

pub fn mapping_placement(
    config: &RealmConfigDocument,
    realm_id: RealmId,
    document_id: Ulid,
) -> Result<PlacementRef, PersistentIdError> {
    resolve_metadata_id(config, realm_id, None, document_id)
        .map_err(|error| PersistentIdError::Unavailable(error.to_string()))
}

/// A context without a net handle replicates nothing, so its transitions record a
/// fixed placeholder actor rather than inventing an identity.
pub fn transition_actor(route: &Option<MappingRoute>) -> aruna_core::id::NodeId {
    route
        .as_ref()
        .map(|route| route.actor)
        .unwrap_or_else(|| iroh::SecretKey::from_bytes(&[0u8; 32]).public())
}

/// A revision of the mapping with `event_id`, minted by the caller's run.
pub fn mapping_revision(
    route: &Option<MappingRoute>,
    event_id: Ulid,
    occurred_at_ms: u64,
) -> PersistentIdRevision {
    PersistentIdRevision {
        event_id,
        actor: transition_actor(route),
        occurred_at_ms,
    }
}

/// Deletion transition shared with the document delete. It is composed into the
/// transaction that removes the registry row; an absent mapping stays absent.
pub fn tombstone_transition(
    existing: Option<&PersistentIdMapping>,
    route: &Option<MappingRoute>,
    document_id: Ulid,
    deleted_at_ms: u64,
    (event_id, outbox_id): (Ulid, Ulid),
) -> Result<Option<(PersistentIdMapping, Vec<TransitionEntry>)>, PersistentIdError> {
    let Some(mapping) = existing else {
        return Ok(None);
    };
    debug_assert_eq!(mapping.target, document_id);
    let mut mapping = mapping.clone();
    if !mapping.mark_tombstoned(mapping_revision(route, event_id, deleted_at_ms)) {
        return Ok(None);
    }
    let writes = transition_entries(route, &mapping, Some(outbox_id))?;
    Ok(Some((mapping, writes)))
}

pub type TransitionEntry = (&'static str, ByteView, ByteView);

/// Row, identifier index, sync sidecar, shard-manifest entry and outbox publish under
/// `outbox_id`, so an accepted transition is either fully durable and replicated or not taken.
/// Without an id nothing is published, since the event of the document's create brings it.
pub fn transition_entries(
    route: &Option<MappingRoute>,
    mapping: &PersistentIdMapping,
    outbox_id: Option<Ulid>,
) -> Result<Vec<TransitionEntry>, PersistentIdError> {
    let target = persistent_id_target(mapping.target);
    let mut writes = vec![(
        ID_MAPPING_KEYSPACE,
        ByteView::from(persistent_id_key(mapping.target)),
        ByteView::from(mapping.to_bytes().map_err(PersistentIdError::Conversion)?),
    )];
    writes.extend(secondary_index_entries(mapping));
    if let Some(route) = route {
        let change = persistent_id_change(mapping, route.placement);
        writes.push(sync_revision_entry(&target, &change).map_err(PersistentIdError::Conversion)?);
        if let Some(entry) =
            shard_manifest_entry(&target, &change).map_err(PersistentIdError::Conversion)?
        {
            writes.push(entry);
        }
        if let Some(outbox_id) = outbox_id.filter(|_| !route.peers.is_empty()) {
            let record = new_identified_record(
                outbox_id,
                route.actor,
                target,
                route.peers.clone(),
                DocumentOutboxEvent::Upsert {
                    bytes: mapping.to_bytes().map_err(PersistentIdError::Conversion)?,
                    change,
                },
                route.placement,
                false,
            )
            .fenced_at(route.generation);
            let entry = outbox_write_entry(&record)
                .map_err(|error| PersistentIdError::Conversion(error.into()))?;
            writes.push(entry);
        }
    }
    Ok(writes)
}
