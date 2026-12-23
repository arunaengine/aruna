//! Deletes a metadata document by writing tombstones, audit rows and a graph prune job.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::effects::Effect;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{ID_MAPPING_KEYSPACE, METADATA_INDEX_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::metadata::{
    GraphLifecycleRecord, GraphPruneRecord, MetadataDeleteRecord, MetadataEffect, MetadataError,
    MetadataEvent, MetadataLifecycleRecord,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{outside_answer, outside_call};
use aruna_core::storage_entries::{
    graph_lifecycle_entry, graph_prune_entry, graph_revision_change, lifecycle_revision_change,
    metadata_registry_key, registry_delete_entries,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::persistent_id::{
    PersistentIdMapping, persistent_id_key, secondary_index_deletes,
};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::{
    MetadataAuditOperation, MetadataAuditRecord, MetadataRegistryRecord,
};
use aruna_core::types::{Key, KeySpace};
use byteview::ByteView;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::id_mapping::{MappingRoute, mapping_route_for, tombstone_transition};
use crate::metadata::repository::{audit_entry, lifecycle_revision_entries, schedule_prune_drain};
use aruna_core::placement::fence::WriteFence;
use aruna_core::placement::{registry_placement, resolve_shard_holders};
use aruna_ops_identity::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};

#[derive(Debug, Error, PartialEq)]
pub enum DeleteDocumentError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    MetadataError(#[from] MetadataError),
    #[error("document not found")]
    DocumentNotFound,
    #[error("the document's bucket cut over to a new holder set; retry the delete")]
    PlacementFenced,
    #[error("document delete sync failed: {0}")]
    SyncDelete(String),
    #[error(transparent)]
    Io(IoError),
}

impl From<IoError> for DeleteDocumentError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            other => Self::Io(other),
        }
    }
}

/// Deletes one document in a single write transaction: the local graph, the registry row and its
/// indexes go, tombstones, a prune job, an audit row and the outbox records come. After the commit
/// the prune queue and the sync drain run as best-effort calls.
#[derive(Debug, PartialEq)]
pub struct DeleteDocumentOperation {
    actor: Actor,
    group_id: Ulid,
    document_id: Ulid,
    record: Option<MetadataRegistryRecord>,
    /// Whether the transaction deletes the local graph too.
    graph_staged: bool,
    document_placement_ref: PlacementRef,
    registry_placement_ref: PlacementRef,
    holder_peers: Vec<NodeId>,
    registry_peers: Vec<NodeId>,
    mapping_route: Option<MappingRoute>,
    mapping: Option<PersistentIdMapping>,
    /// Buckets the tombstones publish onto, read inside the write transaction.
    fence: WriteFence,
    /// Registry and persistent id rows deleted once the writes are sent.
    deletes: Vec<(KeySpace, Key)>,
    /// The runner's time of the current step.
    now_ms: u64,
    /// The fresh ids of this run.
    ids: IdMint,
    stage: DeleteStage,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum DeleteStage {
    /// Reading the registry row ahead of the transaction, for the graph it names.
    Find,
    /// Staging the deletion of the local graph, which begins the transaction.
    Graph,
    /// Reading the registry row in the transaction.
    Record,
    /// Reading the realm config and the persistent id mapping.
    Config,
    /// Reading the bucket fences.
    Fence,
    /// Writing the tombstones, the prune job, the audit row and the outbox records.
    Write,
    /// Deleting the registry rows and the persistent id index.
    Delete,
}

type DeleteTurn = Result<Next<()>, DeleteDocumentError>;

impl Operation for DeleteDocumentOperation {
    type Output = ();
    type Error = DeleteDocumentError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> DeleteTurn {
        Ok(Next::Call(outside_call(self.read_record())))
    }

    fn next(&mut self, result: IoResult) -> DeleteTurn {
        match self.stage {
            DeleteStage::Find => self.stage_graph(outside_answer(result)?),
            DeleteStage::Graph => self.graph_staged(result),
            DeleteStage::Record => self.record_read(result),
            DeleteStage::Config => self.config_read(result),
            DeleteStage::Fence => self.fence_read(result),
            DeleteStage::Write => {
                result.done()?;
                self.stage = DeleteStage::Delete;
                Ok(Next::Call(IoCall::Delete(std::mem::take(
                    &mut self.deletes,
                ))))
            }
            DeleteStage::Delete => {
                result.done()?;
                self.committed()
            }
        }
    }
}

impl DeleteDocumentOperation {
    pub fn new(actor: Actor, group_id: Ulid, document_id: Ulid) -> Self {
        Self {
            actor,
            group_id,
            document_id,
            record: None,
            graph_staged: false,
            document_placement_ref: PlacementRef::NIL,
            registry_placement_ref: PlacementRef::NIL,
            holder_peers: Vec::new(),
            registry_peers: Vec::new(),
            mapping_route: None,
            mapping: None,
            fence: WriteFence::default(),
            deletes: Vec::new(),
            now_ms: 0,
            ids: IdMint::new(0),
            stage: DeleteStage::Find,
        }
    }

    pub fn fresh_copy(&self) -> Self {
        Self::new(self.actor.clone(), self.group_id, self.document_id)
    }

    fn record(&self) -> Result<&MetadataRegistryRecord, DeleteDocumentError> {
        self.record
            .as_ref()
            .ok_or(DeleteDocumentError::DocumentNotFound)
    }

    /// Live holders of the document's bucket; the event-time stamp on the
    /// record is only the fallback for a realm without a readable config.
    fn peers(&self, record: &MetadataRegistryRecord) -> Vec<NodeId> {
        if self.holder_peers.is_empty() {
            record.holder_node_ids.clone()
        } else {
            self.holder_peers.clone()
        }
    }

    fn read_record(&self) -> IoCall {
        let key = metadata_registry_key(self.group_id, self.document_id);
        IoCall::Read(vec![(METADATA_INDEX_KEYSPACE, key)])
    }

    fn decode_record(result: IoResult) -> Result<MetadataRegistryRecord, DeleteDocumentError> {
        let bytes = result
            .value()?
            .ok_or(DeleteDocumentError::DocumentNotFound)?;
        Ok(postcard::from_bytes(&bytes).map_err(ConversionError::from)?)
    }

    fn stage_graph(&mut self, result: IoResult) -> DeleteTurn {
        let record = Self::decode_record(result)?;
        let graph_iri = record.graph_iri.clone();
        self.record = Some(record);
        self.stage = DeleteStage::Graph;
        let stage = MetadataEffect::StageGraphs {
            changes: vec![MetadataEffect::DeleteGraph { graph_iri }],
            records: Vec::new(),
        };
        Ok(Next::Call(IoCall::from(Effect::Metadata(stage))))
    }

    /// A graph that could not be staged, as on a node without a graph store, does not keep the
    /// document: the prune after the commit deletes it.
    fn graph_staged(&mut self, result: IoResult) -> DeleteTurn {
        let refused = match result.event()? {
            Event::Metadata(MetadataEvent::GraphsStaged { answers, .. }) => {
                answers.into_iter().find_map(failure)
            }
            Event::Metadata(event) => failure(event),
            other => {
                return Err(DeleteDocumentError::Io(IoError::Unexpected {
                    expected: "MetadataEvent::GraphsStaged",
                    got: other.label(),
                }));
            }
        };
        self.graph_staged = refused.is_none();
        if let Some(error) = refused.filter(|error| *error != MetadataError::HandleMissing) {
            let document_id = self.document_id;
            warn!(%document_id, %error, "The graph of a deleted document waits for its prune");
        }
        self.stage = DeleteStage::Record;
        Ok(Next::Call(self.read_record()))
    }

    fn record_read(&mut self, result: IoResult) -> DeleteTurn {
        let record = Self::decode_record(result)?;
        // The transaction deletes the graph the row named before.
        if self.record()?.graph_iri != record.graph_iri {
            return Err(IoError::Conflict.into());
        }
        let reads = vec![
            (
                REALM_CONFIG_KEYSPACE,
                ByteView::from(*record.realm_id.as_bytes()),
            ),
            (
                ID_MAPPING_KEYSPACE,
                ByteView::from(persistent_id_key(self.document_id)),
            ),
        ];
        self.record = Some(record);
        self.stage = DeleteStage::Config;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn config_read(&mut self, result: IoResult) -> DeleteTurn {
        let [config, mapping] =
            <[_; 2]>::try_from(result.values()?).map_err(|_| IoError::Unexpected {
                expected: "the realm config and the mapping",
                got: "another count of values",
            })?;
        self.mapping = mapping
            .map(|bytes| PersistentIdMapping::from_bytes(&bytes))
            .transpose()
            .map_err(|error| {
                DeleteDocumentError::SyncDelete(format!(
                    "persistent id mapping read failed: {error}"
                ))
            })?;
        if let Some(bytes) = config {
            self.place(&RealmConfigDocument::from_bytes(&bytes)?)?;
        }
        if self.fence.is_empty() {
            return self.write_all();
        }
        // The fence joins this transaction's read set, so a departing holder's close
        // conflicts an uncommitted delete.
        self.stage = DeleteStage::Fence;
        Ok(Next::Call(IoCall::Read(self.fence.reads())))
    }

    /// Resolves the buckets and holders every tombstone publishes to.
    fn place(&mut self, config: &RealmConfigDocument) -> Result<(), DeleteDocumentError> {
        let record = self.record()?.clone();
        // Every record rides the bucket its create stamped, so a tombstone lands on the
        // document's own topic.
        self.holder_peers = resolve_shard_holders(config, &record.placement);
        self.document_placement_ref = record.placement;
        // The registry tombstone follows its everywhere-bound registry topic.
        self.registry_placement_ref = registry_placement(config, &record);
        self.registry_peers = resolve_shard_holders(config, &self.registry_placement_ref);
        // The PID tombstone keeps the structured id's placement after deletion.
        self.mapping_route = mapping_route_for(
            config,
            record.realm_id,
            self.document_id,
            self.actor.node_id,
        );
        let mapping_placement = self.mapping_route.as_ref().map(|route| route.placement);
        self.fence.add(
            record.realm_id,
            config,
            [record.placement, self.registry_placement_ref]
                .into_iter()
                .chain(mapping_placement),
        );
        Ok(())
    }

    fn fence_read(&mut self, result: IoResult) -> DeleteTurn {
        let keys = self.fence.reads().into_iter().map(|(_, key)| key);
        let rows: Vec<_> = keys.zip(result.values()?).collect();
        if !self.fence.admits(&rows) {
            return Err(DeleteDocumentError::PlacementFenced);
        }
        self.write_all()
    }

    /// Every row the delete writes, with the deletes kept for the next call.
    fn write_all(&mut self) -> DeleteTurn {
        let record = self.record()?.clone();
        // The tombstone, the prune job, the audit row and the persistent id share one time.
        let deleted_at_ms = self.now_ms;
        let event_id = self.ids.mint(self.now_ms);
        let tombstone = GraphLifecycleRecord::deleted(
            record.graph_iri.clone(),
            record.realm_id,
            record.group_id,
            record.document_id,
            deleted_at_ms,
        );
        let lifecycle = MetadataLifecycleRecord::Delete {
            event: MetadataDeleteRecord {
                event_id,
                tombstone: tombstone.clone(),
                deleted_after_id: record.last_event_id,
            },
        };
        let prune_job = GraphPruneRecord::new(tombstone.graph_iri.clone(), deleted_at_ms);
        let mut writes = vec![
            graph_lifecycle_entry(&tombstone)?,
            graph_prune_entry(&prune_job)?,
        ];
        writes.extend(lifecycle_revision_entries(
            &lifecycle,
            self.actor.node_id,
            self.document_placement_ref,
        )?);
        let occurred_at_ms = self.now_ms;
        let audit_id = self.ids.mint(self.now_ms);
        writes.push(audit_entry(
            &self.audit_record(&record, occurred_at_ms),
            audit_id,
        )?);
        let outbox_id = self.ids.mint(self.now_ms);
        for outbox in [
            self.lifecycle_outbox(&record, &lifecycle)?,
            self.graph_outbox(&record, &tombstone, outbox_id)?,
            self.delete_outbox(&record, &lifecycle),
        ] {
            writes.push(outbox_write_entry(&outbox).map_err(ConversionError::from)?);
        }
        self.deletes = registry_delete_entries(&record);
        // Commit the PID tombstone with the registry row so a crash never leaves it active.
        let ids = (self.ids.mint(self.now_ms), self.ids.mint(self.now_ms));
        let transition = match self.mapping.as_ref() {
            None => Ok(None),
            Some(mapping) => tombstone_transition(
                Some(mapping),
                &self.mapping_route,
                self.document_id,
                self.now_ms,
                ids,
            ),
        };
        match transition {
            Ok(Some((mapping, pid_writes))) => {
                writes.extend(pid_writes);
                self.deletes.extend(secondary_index_deletes(&mapping));
            }
            Ok(None) => {}
            Err(error) => {
                return Err(DeleteDocumentError::SyncDelete(format!(
                    "persistent id tombstone encode failed: {error}"
                )));
            }
        }
        self.stage = DeleteStage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn audit_record(
        &self,
        record: &MetadataRegistryRecord,
        occurred_at_ms: u64,
    ) -> MetadataAuditRecord {
        MetadataAuditRecord {
            realm_id: record.realm_id,
            group_id: record.group_id,
            document_id: record.document_id,
            graph_iri: record.graph_iri.clone(),
            user_id: self.actor.user_id,
            node_id: self.actor.node_id,
            operation: MetadataAuditOperation::Delete,
            occurred_at_ms,
            details: Some("delete metadata graph".to_string()),
        }
    }

    fn lifecycle_outbox(
        &self,
        record: &MetadataRegistryRecord,
        lifecycle: &MetadataLifecycleRecord,
    ) -> Result<DocumentOutboxRecord, DeleteDocumentError> {
        let bytes = postcard::to_allocvec(lifecycle).map_err(ConversionError::from)?;
        let change =
            lifecycle_revision_change(lifecycle, self.actor.node_id, self.document_placement_ref);
        // A delete mints the graph-lifecycle topic genesis before publishing its tombstone.
        Ok(new_identified_record(
            lifecycle.event_id(),
            self.actor.node_id,
            DocumentTarget::MetadataDocumentLifecycle {
                document_id: record.document_id,
            },
            self.peers(record),
            DocumentOutboxEvent::Upsert { bytes, change },
            self.document_placement_ref,
            true,
        )
        .fenced_at(
            self.fence
                .generation(&record.realm_id, &self.document_placement_ref),
        ))
    }

    fn graph_outbox(
        &self,
        record: &MetadataRegistryRecord,
        tombstone: &GraphLifecycleRecord,
        outbox_id: Ulid,
    ) -> Result<DocumentOutboxRecord, DeleteDocumentError> {
        let bytes = postcard::to_allocvec(tombstone).map_err(ConversionError::from)?;
        let change = graph_revision_change(
            tombstone,
            outbox_id,
            self.actor.node_id,
            self.document_placement_ref,
        );
        // First (and only) write to the per-graph lifecycle topic, so the deleting holder
        // originates and may mint its genesis.
        Ok(new_identified_record(
            outbox_id,
            self.actor.node_id,
            DocumentTarget::MetadataGraphLifecycle {
                graph_iri: tombstone.graph_iri.clone(),
            },
            self.peers(record),
            DocumentOutboxEvent::Upsert { bytes, change },
            self.document_placement_ref,
            true,
        )
        .fenced_at(
            self.fence
                .generation(&record.realm_id, &self.document_placement_ref),
        ))
    }

    fn delete_outbox(
        &self,
        record: &MetadataRegistryRecord,
        lifecycle: &MetadataLifecycleRecord,
    ) -> DocumentOutboxRecord {
        let change =
            lifecycle_revision_change(lifecycle, self.actor.node_id, self.registry_placement_ref);
        new_identified_record(
            lifecycle.event_id(),
            self.actor.node_id,
            DocumentTarget::MetadataRegistry {
                group_id: record.group_id,
                document_id: record.document_id,
            },
            self.registry_peers.clone(),
            DocumentOutboxEvent::Delete { change },
            self.registry_placement_ref,
            true,
        )
        .fenced_at(
            self.fence
                .generation(&record.realm_id, &self.registry_placement_ref),
        )
    }

    /// After the commit: wake the prune queue and drain the outbox, and prune a local graph the
    /// transaction left. The durable prune job and outbox rows cover any of them that fails.
    fn committed(&self) -> DeleteTurn {
        let mut calls = vec![IoCall::Effect(Box::new(schedule_prune_drain()))];
        if !self.graph_staged {
            let graph_iri = self.record()?.graph_iri.clone();
            calls.push(metadata_call(MetadataEffect::DeleteGraph { graph_iri }));
        }
        calls.push(IoCall::Effect(Box::new(schedule_drain_effect())));
        Ok(Next::Then { output: (), calls })
    }
}

fn failure(event: MetadataEvent) -> Option<MetadataError> {
    match event {
        MetadataEvent::Error { error, .. } => Some(error),
        _ => None,
    }
}

#[cfg(test)]
#[path = "delete_document_tests.rs"]
mod call_tests;
