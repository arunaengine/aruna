//! Deletes a metadata document: hides it and tells the holders what this node had seen of it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::document_apply::registry::hide_entries;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    DOCUMENT_LIFECYCLE_KEYSPACE, EVENT_LOG_KEYSPACE, METADATA_INDEX_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use aruna_core::metadata::deletion::{SeenChanges, SeenDelete};
use aruna_core::metadata::{
    GraphLifecycleRecord, MetadataDeleteRecord, MetadataEffect, MetadataError, MetadataEventRecord,
    MetadataLifecycleRecord,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{decode, values};
use aruna_core::storage_entries::{
    deletion_author_entry, document_lifecycle_key, event_log_prefix, lifecycle_revision_change,
    metadata_registry_key,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group_delete::{GroupWriteError, check_group_write};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::{
    MetadataAuditOperation, MetadataAuditRecord, MetadataRegistryRecord,
};
use aruna_core::types::{Key, KeySpace, Value};
use byteview::ByteView;
use thiserror::Error;
use ulid::Ulid;

use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::repository::{audit_entry, lifecycle_revision_entries};
use aruna_core::placement::fence::WriteFence;
use aruna_core::placement::resolve_shard_holders;
use aruna_ops_identity::groups::fence::group_fence_key;
use aruna_ops_identity::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};

/// How many events of the log are read at once.
const LOG_PAGE_SIZE: usize = 128;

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

/// Deletes one document in a single write transaction: it is hidden with all it has, and what this
/// node had accepted of it goes to the holders. Its registry row lies aside until a change comes
/// that no deletion had seen. After the commit the sync drain runs as a best-effort call.
#[derive(Debug, PartialEq)]
pub struct DeleteDocumentOperation {
    actor: Actor,
    group_id: Ulid,
    document_id: Ulid,
    record: Option<MetadataRegistryRecord>,
    /// The deletions that this one joins, which a later change had outlived.
    earlier: Option<SeenDelete>,
    /// The changes in the log of this node, built or not, and the time of the newest one.
    seen: SeenChanges,
    last_ms: u64,
    document_placement_ref: PlacementRef,
    holder_peers: Vec<NodeId>,
    /// The bucket the deletion publishes onto, read inside the write transaction.
    fence: WriteFence,
    /// Registry rows deleted once the writes are sent.
    deletes: Vec<(KeySpace, Key)>,
    /// The runner's time of the current step.
    now_ms: u64,
    /// The fresh ids of this run.
    ids: IdMint,
    stage: DeleteStage,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum DeleteStage {
    /// Reading the registry row, which begins the transaction.
    Record,
    /// Reading the realm config, the earlier deletions and the fence of the group.
    Config,
    /// Reading the bucket fence.
    Fence,
    /// Reading the accepted events, a page at a time.
    Log,
    /// Writing the deletion, the record aside, the audit row and the outbox record.
    Write,
    /// Deleting the registry rows.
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
        let key = metadata_registry_key(self.group_id, self.document_id);
        let read = vec![(METADATA_INDEX_KEYSPACE, key)];
        Ok(Next::Call(IoCall::Read(read)))
    }

    fn next(&mut self, result: IoResult) -> DeleteTurn {
        match self.stage {
            DeleteStage::Record => self.record_read(result),
            DeleteStage::Config => self.config_read(result),
            DeleteStage::Fence => self.fence_read(result),
            DeleteStage::Log => self.log_read(result),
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
            earlier: None,
            seen: SeenChanges::default(),
            last_ms: 0,
            document_placement_ref: PlacementRef::NIL,
            holder_peers: Vec::new(),
            fence: WriteFence::default(),
            deletes: Vec::new(),
            now_ms: 0,
            ids: IdMint::new(0),
            stage: DeleteStage::Record,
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

    fn record_read(&mut self, result: IoResult) -> DeleteTurn {
        let bytes = result
            .value()?
            .ok_or(DeleteDocumentError::DocumentNotFound)?;
        let record: MetadataRegistryRecord = decode(&bytes)?;
        let reads = vec![
            (
                REALM_CONFIG_KEYSPACE,
                ByteView::from(*record.realm_id.as_bytes()),
            ),
            (
                DOCUMENT_LIFECYCLE_KEYSPACE,
                document_lifecycle_key(self.document_id),
            ),
            group_fence_key(record.group_id),
        ];
        self.record = Some(record);
        self.stage = DeleteStage::Config;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn config_read(&mut self, result: IoResult) -> DeleteTurn {
        let [config, earlier, group_fence] = values::<3>(result)?;
        match check_group_write(group_fence.as_deref()) {
            Ok(()) => {}
            Err(GroupWriteError::Deleted) => return Err(DeleteDocumentError::DocumentNotFound),
            Err(error) => return Err(DeleteDocumentError::SyncDelete(error.to_string())),
        }
        self.earlier = match earlier.map(|bytes: Value| decode(&bytes)).transpose()? {
            Some(MetadataLifecycleRecord::DeleteSeen { delete }) => Some(*delete),
            Some(MetadataLifecycleRecord::Delete { .. }) => {
                return Err(DeleteDocumentError::DocumentNotFound);
            }
            _ => None,
        };
        if let Some(bytes) = config {
            self.place(&RealmConfigDocument::from_bytes(&bytes)?)?;
        }
        if self.fence.is_empty() {
            return self.read_log(None);
        }
        // The fence joins this transaction's read set, so a departing holder's close
        // conflicts an uncommitted delete.
        self.stage = DeleteStage::Fence;
        Ok(Next::Call(IoCall::Read(self.fence.reads())))
    }

    /// Resolves the bucket and the holders the deletion publishes to.
    fn place(&mut self, config: &RealmConfigDocument) -> Result<(), DeleteDocumentError> {
        let record = self.record()?.clone();
        // The deletion rides the bucket its create stamped, so it lands on the document's own topic.
        self.holder_peers = resolve_shard_holders(config, &record.placement);
        self.document_placement_ref = record.placement;
        let (realm_id, node_id) = (record.realm_id, self.actor.node_id);
        (self.fence).add_document(realm_id, config, node_id, record.placement);
        Ok(())
    }

    fn fence_read(&mut self, result: IoResult) -> DeleteTurn {
        let keys = self.fence.reads().into_iter().map(|(_, key)| key);
        let rows: Vec<_> = keys.zip(result.values()?).collect();
        if !self.fence.admits(&rows) {
            return Err(DeleteDocumentError::PlacementFenced);
        }
        self.read_log(None)
    }

    fn read_log(&mut self, after: Option<Key>) -> DeleteTurn {
        self.stage = DeleteStage::Log;
        Ok(Next::Call(IoCall::Page {
            space: EVENT_LOG_KEYSPACE,
            prefix: event_log_prefix(self.document_id),
            after,
            limit: LOG_PAGE_SIZE,
        }))
    }

    fn log_read(&mut self, result: IoResult) -> DeleteTurn {
        let (rows, next) = result.page()?;
        for (_, event) in rows {
            let event: MetadataEventRecord = decode(&event)?;
            self.last_ms = self.last_ms.max(event.record.updated_at_ms);
            self.seen.take(&event);
        }
        match next {
            Some(after) => self.read_log(Some(after)),
            None => self.write_all(),
        }
    }

    /// Every row the delete writes, with the deletes kept for the next call.
    fn write_all(&mut self) -> DeleteTurn {
        let record = self.record()?.clone();
        // On a clock behind the last change or deletion this one comes right after it. So the
        // manifest never moves back, and the deletion goes out under an id of its own.
        let earlier = self.earlier.take();
        let last_ms =
            (earlier.as_ref()).map_or(0, |earlier| earlier.newest.tombstone.updated_at_ms);
        let last_ms = last_ms.max(self.last_ms).max(record.updated_at_ms);
        let tombstone_ms = self.now_ms.max(last_ms.saturating_add(1));
        let event_id = self.ids.mint(tombstone_ms);
        let tombstone = GraphLifecycleRecord::deleted(
            record.graph_iri.clone(),
            record.realm_id,
            record.group_id,
            record.document_id,
            tombstone_ms,
        );
        let mut delete = SeenDelete {
            newest: MetadataDeleteRecord {
                event_id,
                tombstone: tombstone.hidden(),
                deleted_after_id: record.last_event_id,
            },
            seen: [(event_id, std::mem::take(&mut self.seen))].into(),
        };
        if let Some(earlier) = &earlier {
            delete.merge(earlier);
        }
        let hidden = hide_entries(&delete, Some(&record))?;
        self.deletes = hidden.deletes;
        let mut writes = hidden.writes;
        // Told once if the document returns, and only from here, where the deletion was made.
        let deletion = (record.document_id, event_id);
        writes.push(deletion_author_entry(deletion, &self.actor.user_id)?);
        let delete = Box::new(delete);
        let lifecycle = MetadataLifecycleRecord::DeleteSeen { delete };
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
        let outbox = self.lifecycle_outbox(&record, &lifecycle)?;
        writes.push(outbox_write_entry(&outbox).map_err(ConversionError::from)?);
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

    /// After the commit and before the answer: no kept query result shows the document any more.
    /// The durable row covers a drain that is not woken.
    fn committed(&self) -> DeleteTurn {
        let document_id = self.document_id;
        let calls = vec![
            metadata_call(MetadataEffect::UncacheRecord { document_id }),
            IoCall::Effect(Box::new(schedule_drain_effect())),
        ];
        Ok(Next::Then { output: (), calls })
    }
}

#[cfg(test)]
#[path = "delete_document_tests.rs"]
mod call_tests;
