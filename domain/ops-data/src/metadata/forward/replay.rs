//! Tells a replayed forwarded document write from a new one this node has not accepted yet.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::metadata::create_document::CreateDocumentConfig;
use crate::metadata::create_document::accepted_create_matches;
use crate::metadata::create_document::resolve_metadata_id;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, EVENT_LOG_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE,
};
use aruna_core::metadata::protocol::MetadataTransportMessage;
use aruna_core::metadata::{GraphLifecycleRecord, MetadataEventRecord};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::{holds_placement, resolve_shard_holders};
use aruna_core::rows::{decode, read_row, values};
use aruna_core::storage_entries::{create_event_key, graph_lifecycle_key, metadata_document_key};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::Key;
use aruna_ops_identity::forward::routing::holder_intersection;
use ulid::Ulid;

pub fn routed_record_matches(
    config: &RealmConfigDocument,
    realm_id: RealmId,
    document_id: Ulid,
    placement: &PlacementRef,
    record: &MetadataRegistryRecord,
) -> bool {
    record.realm_id == realm_id
        && record.document_id == document_id
        && record.placement == *placement
        && record.graph_iri == MetadataRegistryRecord::graph_iri_for(document_id)
        && record.permission_path
            == MetadataRegistryRecord::permission_path_for(
                &realm_id,
                record.group_id,
                &record.document_path,
                document_id,
            )
        && resolve_metadata_id(config, realm_id, Some(record.group_id), record.document_id)
            .is_ok_and(|resolved| resolved == *placement)
}

pub fn create_record_matches(
    config: &CreateDocumentConfig,
    document_id: Ulid,
    placement: &PlacementRef,
    record: &MetadataRegistryRecord,
) -> bool {
    let normalized_path = MetadataRegistryRecord::normalize_document_path(&config.document_path);
    record.realm_id == config.actor.realm_id
        && record.group_id == config.group_id
        && record.document_id == document_id
        && record.document_path == normalized_path
        && record.graph_iri == MetadataRegistryRecord::graph_iri_for(document_id)
        && record.permission_path
            == MetadataRegistryRecord::permission_path_for(
                &config.actor.realm_id,
                config.group_id,
                &normalized_path,
                document_id,
            )
        && record.placement == *placement
        && record.public == config.public
}

fn pending_scan(document_id: Ulid) -> IoCall {
    IoCall::Page {
        space: PENDING_PROJECTION_KEYSPACE,
        prefix: Key::from(document_id.to_bytes().to_vec()),
        after: None,
        limit: 1,
    }
}

fn create_rows(document_id: Ulid) -> IoCall {
    IoCall::Read(vec![
        (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id)),
        (EVENT_LOG_KEYSPACE, create_event_key(document_id)),
    ])
}

fn unprojected_rows(document_id: Ulid) -> IoCall {
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    IoCall::Read(vec![
        (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id)),
        (EVENT_LOG_KEYSPACE, create_event_key(document_id)),
        (GRAPH_LIFECYCLE_KEYSPACE, graph_lifecycle_key(&graph_iri)),
    ])
}

/// The registry record of a document and its create acceptance, from one snapshot.
pub type CreateRows = (MetadataRegistryRecord, Option<MetadataEventRecord>);

/// Reads what tells a replayed forwarded create from a new one.
#[derive(Debug, PartialEq)]
pub struct CreateRowsOperation {
    document_id: Ulid,
}

impl CreateRowsOperation {
    pub fn new(document_id: Ulid) -> Self {
        Self { document_id }
    }
}

impl Operation for CreateRowsOperation {
    type Output = Option<CreateRows>;
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }

    fn first(&mut self) -> Result<Next<Option<CreateRows>>, IoError> {
        Ok(Next::Call(create_rows(self.document_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<CreateRows>>, IoError> {
        let [record, accepted] = values::<2>(result)?;
        let Some(record) = record else {
            return Ok(Next::Done(None));
        };
        let accepted = accepted.map(|bytes| decode(&bytes)).transpose()?;
        Ok(Next::Done(Some((decode(&record)?, accepted))))
    }
}

/// The answer to a forwarded create whose document already exists: the stored record when it is
/// this same create, and an error when another document holds the id.
pub fn replay_answer(
    config: &CreateDocumentConfig,
    (record, accepted): CreateRows,
) -> Result<MetadataTransportMessage, String> {
    let accepted = accepted
        .ok_or_else(|| "existing metadata document has no create acceptance".to_string())?;
    if !accepted_create_matches(config, &accepted)
        || record.realm_id != config.actor.realm_id
        || record.group_id != config.group_id
        || record.document_path
            != MetadataRegistryRecord::normalize_document_path(&config.document_path)
    {
        return Err("forwarded metadata create collides with an existing document".to_string());
    }
    Ok(MetadataTransportMessage::ForwardedRecord {
        record: Box::new(record),
    })
}

/// What this node knows of a document whose registry row was not found.
#[derive(Debug, Clone, PartialEq)]
pub enum UnprojectedDocument {
    /// The row landed after the read that missed it.
    Landed(Box<MetadataRegistryRecord>),
    /// A queued projection still brings the row.
    Pending,
    /// The create was accepted here and its row is gone: the acceptance survives the delete.
    Deleted,
    /// Deleted, but a change that no deletion had seen may still bring it back.
    Hidden,
    Unknown,
}

/// Tells a document created here and deleted from one whose projection has not landed. One
/// snapshot holds its marker, row and acceptance, so a landing projection never looks deleted.
#[derive(Debug, PartialEq)]
pub struct UnprojectedOperation {
    document_id: Ulid,
    pending: Option<bool>,
}

impl UnprojectedOperation {
    pub fn new(document_id: Ulid) -> Self {
        Self {
            document_id,
            pending: None,
        }
    }
}

impl Operation for UnprojectedOperation {
    type Output = UnprojectedDocument;
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }

    fn first(&mut self) -> Result<Next<UnprojectedDocument>, IoError> {
        Ok(Next::Call(pending_scan(self.document_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<UnprojectedDocument>, IoError> {
        let Some(pending) = self.pending else {
            self.pending = Some(!result.page()?.0.is_empty());
            return Ok(Next::Call(unprojected_rows(self.document_id)));
        };
        let [record, accepted, mark] = values::<3>(result)?;
        let accepted = accepted.map(|bytes| decode::<MetadataEventRecord>(&bytes));
        let mark = mark.map(|bytes| decode::<GraphLifecycleRecord>(&bytes));
        let hidden = mark.transpose()?.is_some_and(|mark| !mark.is_final());
        Ok(Next::Done(match (record, accepted.transpose()?) {
            _ if hidden => UnprojectedDocument::Hidden,
            (Some(record), _) => UnprojectedDocument::Landed(Box::new(decode(&record)?)),
            (None, _) if pending => UnprojectedDocument::Pending,
            (None, Some(_)) => UnprojectedDocument::Deleted,
            (None, None) => UnprojectedDocument::Unknown,
        }))
    }
}

#[derive(Debug, PartialEq)]
pub enum HeldRecordError {
    NotFound,
    Unavailable(String),
}

impl From<IoError> for HeldRecordError {
    fn from(error: IoError) -> Self {
        Self::Unavailable(format!("metadata registry read failed: {error}"))
    }
}

/// Loads a document only when this node holds its current structured placement.
#[derive(Debug, PartialEq)]
pub struct HeldRecordOperation {
    config: RealmConfigDocument,
    local_node_id: NodeId,
    document_id: Ulid,
    /// Whether the caller writes a change, for which only the frozen holders have a place.
    needs_place: bool,
    placement: Option<PlacementRef>,
    scanning: bool,
}

impl HeldRecordOperation {
    /// For a deletion, which the present holders write as well once no frozen holder is left. Before,
    /// a frozen one may have seen changes of the caller that did not arrive here yet.
    pub fn to_delete(config: RealmConfigDocument, node_id: NodeId, document_id: Ulid) -> Self {
        Self {
            needs_place: false,
            ..Self::new(config, node_id, document_id)
        }
    }

    pub fn new(config: RealmConfigDocument, local_node_id: NodeId, document_id: Ulid) -> Self {
        Self {
            config,
            local_node_id,
            document_id,
            needs_place: true,
            placement: None,
            scanning: false,
        }
    }

    fn checked(
        &self,
        record: MetadataRegistryRecord,
    ) -> Result<MetadataRegistryRecord, HeldRecordError> {
        let placement = self.placement.ok_or(HeldRecordError::NotFound)?;
        let realm_id = self.config.realm_id;
        if !routed_record_matches(
            &self.config,
            realm_id,
            self.document_id,
            &placement,
            &record,
        ) {
            return Err(HeldRecordError::Unavailable(
                "metadata registry record does not match its structured placement".to_string(),
            ));
        }
        let frozen = &record.holder_node_ids;
        let is_replaced = !self.needs_place
            && holder_intersection(&resolve_shard_holders(&self.config, &placement), frozen)
                .is_empty();
        if !is_replaced && !frozen.contains(&self.local_node_id) {
            return Err(HeldRecordError::Unavailable(
                "node is not a frozen holder for this metadata document".to_string(),
            ));
        }
        Ok(record)
    }
}

impl Operation for HeldRecordOperation {
    type Output = MetadataRegistryRecord;
    type Error = HeldRecordError;

    fn first(&mut self) -> Result<Next<MetadataRegistryRecord>, HeldRecordError> {
        let document_id = self.document_id;
        let placement = resolve_metadata_id(&self.config, self.config.realm_id, None, document_id)
            .map_err(|error| HeldRecordError::Unavailable(error.to_string()))?;
        if !holds_placement(&self.config, &placement, self.local_node_id) {
            return Err(HeldRecordError::Unavailable(format!(
                "node does not hold bucket {}/{} of metadata document `{document_id}`",
                placement.strategy_id, placement.shard
            )));
        }
        self.placement = Some(placement);
        Ok(Next::Call(read_row(
            DOCUMENT_INDEX_KEYSPACE,
            metadata_document_key(document_id),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<MetadataRegistryRecord>, HeldRecordError> {
        let document_id = self.document_id;
        if self.scanning {
            // A pending committed projection makes an empty registry read inconclusive.
            let (rows, _) = result.page().map_err(|_| {
                HeldRecordError::Unavailable(
                    "pending metadata projection scan is unavailable".to_string(),
                )
            })?;
            return Err(match rows.is_empty() {
                true => HeldRecordError::NotFound,
                false => HeldRecordError::Unavailable(format!(
                    "metadata document `{document_id}` has a queued registry projection"
                )),
            });
        }
        match result.value()? {
            Some(bytes) => Ok(Next::Done(self.checked(decode(&bytes)?)?)),
            None => {
                self.scanning = true;
                Ok(Next::Call(pending_scan(document_id)))
            }
        }
    }
}

#[cfg(test)]
#[path = "replay_tests.rs"]
pub(super) mod tests;
