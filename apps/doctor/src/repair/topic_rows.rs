//! Collects and deletes the rows of document sync topics on a stopped node: their sync cursors,
//! quarantine rows, queued publishes and ops.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::explorer::ExplorerError;
use aruna_core::document::DocumentOutboxRecord;
use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE};
use aruna_core::structs::identity::node_state::PersistedNodeState;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::sync_quarantine::{QUARANTINE_USAGE_KEY, SyncQuarantineUsage};
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use irokle::{FjallStorage, Storage, TopicId};
use std::path::Path;

/// Rows one purge transaction deletes: large, since each step rescans the rows earlier steps
/// deleted, but within irokle's 128 MiB transaction buffer.
const PURGE_STEP: usize = 250_000;
/// Block cache for the purge; the 32 MiB default rereads each table block per removed op.
const PURGE_CACHE: u64 = 1 << 30;
/// Fan-out cursors of the document sync store.
const FANOUT_KEYSPACE: &str = "document-sync-fanout";

/// Rows of the node database to delete, and the topics to purge after they are gone.
#[derive(Default)]
pub(super) struct InfoCleanup {
    pub(super) topics: Vec<TopicId>,
    pub(super) cursors: Vec<Vec<u8>>,
    pub(super) quarantine: Vec<Vec<u8>>,
    pub(super) usage: Option<Vec<u8>>,
    pub(super) outbox: Vec<Vec<u8>>,
}

/// The node database keyspaces the cleanup reads and writes.
pub(super) struct InfoRows<'a> {
    pub(super) applied: &'a OptimisticTxKeyspace,
    pub(super) quarantine: &'a OptimisticTxKeyspace,
    pub(super) usage: &'a OptimisticTxKeyspace,
    pub(super) outbox: &'a OptimisticTxKeyspace,
}

pub(super) fn cursor_key(topic_id: &TopicId) -> Vec<u8> {
    [b"topic-cursor/".as_slice(), topic_id.as_bytes()].concat()
}

/// The realm of the node, or `None` before it joined one.
pub(super) fn node_realm(db: &OptimisticTxDatabase) -> Result<Option<RealmId>, ExplorerError> {
    Ok(persisted_node_state(db)?.map(|state| state.realm_id))
}

/// The node's stored identity, or `None` before it has one.
pub(super) fn persisted_node_state(
    db: &OptimisticTxDatabase,
) -> Result<Option<PersistedNodeState>, ExplorerError> {
    // Opening a missing keyspace would create it.
    if !db.keyspace_exists(NODE_STATE_KEYSPACE) {
        return Ok(None);
    }
    let states = db.keyspace(NODE_STATE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let Some(state) = db.read_tx().get(&states, NODE_STATE_KEY)? else {
        return Ok(None);
    };
    postcard::from_bytes::<PersistedNodeState>(&state)
        .map(Some)
        .map_err(|error| ExplorerError::Decode(error.to_string()))
}

/// Collects the cursor, quarantine and `queued` outbox rows of `topics` in the node database.
pub(super) fn topic_rows(
    db: &OptimisticTxDatabase,
    topics: &[TopicId],
    rows: InfoRows<'_>,
    mut queued: impl FnMut(&DocumentOutboxRecord) -> bool,
) -> Result<InfoCleanup, ExplorerError> {
    let read = db.read_tx();
    let mut cleanup = InfoCleanup {
        topics: topics.to_vec(),
        ..InfoCleanup::default()
    };
    let mut usage = match read.get(rows.usage, QUARANTINE_USAGE_KEY)? {
        Some(value) => SyncQuarantineUsage::from_bytes(&value)
            .map_err(|error| ExplorerError::Decode(error.to_string()))?,
        None => SyncQuarantineUsage::default(),
    };
    for topic_id in topics {
        if read.get(rows.applied, cursor_key(topic_id))?.is_some() {
            cleanup.cursors.push(cursor_key(topic_id));
        }
        for entry in read.prefix(rows.quarantine, topic_id.as_bytes()) {
            let (key, value) = entry.into_inner()?;
            usage.records = usage.records.saturating_sub(1);
            usage.bytes = usage.bytes.saturating_sub(value.len() as u64);
            cleanup.quarantine.push(key.to_vec());
        }
    }
    if !cleanup.quarantine.is_empty() {
        cleanup.usage = Some(
            usage
                .to_bytes()
                .map_err(|error| ExplorerError::Decode(error.to_string()))?,
        );
    }
    for entry in read.iter(rows.outbox) {
        let (key, value) = entry.into_inner()?;
        if postcard::from_bytes::<DocumentOutboxRecord>(&value).is_ok_and(|record| queued(&record))
        {
            cleanup.outbox.push(key.to_vec());
        }
    }
    Ok(cleanup)
}

/// Purges `topics` and their fan-out cursors from the document sync store, in order. Returns ops
/// and cursors deleted.
pub(super) fn purge_topics(
    sync_path: &Path,
    topics: &[TopicId],
) -> Result<(usize, usize), ExplorerError> {
    if topics.is_empty() {
        return Ok((0, 0));
    }
    let db = OptimisticTxDatabase::builder(sync_path)
        .cache_size(PURGE_CACHE)
        .open()?;
    let fanout = db.keyspace(FANOUT_KEYSPACE, KeyspaceCreateOptions::default)?;
    let storage = FjallStorage::from_database(db.clone())?;
    let (mut ops, mut cursors) = (0, 0);
    for topic_id in topics {
        for provisional in storage.provisional_topics()? {
            if provisional.topic_id == *topic_id {
                storage.discard_provisional(&provisional)?;
            }
        }
        if fanout.get(cursor_key(topic_id))?.is_some() {
            fanout.remove(cursor_key(topic_id))?;
            cursors += 1;
        }
        ops += storage.purge_topic(topic_id, PURGE_STEP)?;
    }
    Ok((ops, cursors))
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use aruna_core::document::{
        DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentSyncRevision,
        DocumentTarget,
    };
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_ops_identity::sync::outbox::record::new_identified_record;
    use irokle::oplog::Oplog;
    use irokle::{Ed25519Signer, ReplicationPolicy, Signer, TopicGenesis, actor_id_for};
    use ulid::Ulid;

    pub(in crate::repair) fn node(seed: u8) -> aruna_core::id::NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    pub(in crate::repair) fn genesis(storage: &FjallStorage, topic_id: TopicId) {
        let signer = Ed25519Signer::from_bytes(&[5u8; 32]);
        let genesis = TopicGenesis {
            event_type_id: "test".to_string(),
            initial_peers: Default::default(),
            replication_policy: ReplicationPolicy::default(),
        };
        Oplog::with_storage(storage.clone())
            .create_topic_genesis(
                topic_id,
                actor_id_for(topic_id, signer.peer_id()),
                genesis,
                &signer,
            )
            .unwrap();
    }

    pub(in crate::repair) fn outbox(target: DocumentTarget) -> Vec<u8> {
        let change = DocumentChange {
            base: None,
            current: DocumentSyncRevision {
                generation: 1,
                event_id: Ulid::from_bytes([1u8; 16]),
                actor: node(1),
                updated_at_ms: 1,
            },
            kind: DocumentChangeKind::Upsert,
            placement: PlacementRef::NIL,
        };
        let event = DocumentOutboxEvent::Upsert {
            bytes: vec![1],
            change,
        };
        let record = new_identified_record(
            Ulid::generate(),
            node(1),
            target,
            Vec::new(),
            event,
            PlacementRef::NIL,
            false,
        );
        postcard::to_allocvec(&record).unwrap()
    }
}
