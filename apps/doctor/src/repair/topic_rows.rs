//! Collects and deletes the rows of document sync topics on a stopped node: their sync cursors,
//! quarantine rows, queued publishes and ops.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::bundle::{refuse_old_stores, refuse_retired};
use crate::explorer::ExplorerError;
use aruna_core::document::DocumentOutboxRecord;
use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE, SYNC_SPACE_PREFIX};
use aruna_core::structs::identity::node_state::PersistedNodeState;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::sync_quarantine::{QUARANTINE_USAGE_KEY, SyncQuarantineUsage};
use commonstorage::{Database, Durability, Keyspace, KeyspaceOptions, Readable};
use irokle::storage::StoragePressure;
use irokle::{DatabaseStorage, Storage, TopicId};

/// Rows one purge transaction deletes: large, since each step rescans the rows earlier steps
/// deleted, but within irokle's 128 MiB transaction buffer.
const PURGE_STEP: usize = 250_000;
/// Block cache for the purge; the 32 MiB default rereads each table block per removed op.
pub(super) const PURGE_CACHE: u64 = 1 << 30;
/// Fan-out cursors of document sync.
const FANOUT_KEYSPACE: &str = "document-sync-fanout";
/// Marks of the events this node published, by topic id.
const PUBLISHED_KEYSPACE: &str = "document-sync-published";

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
    pub(super) applied: &'a Keyspace,
    pub(super) quarantine: &'a Keyspace,
    pub(super) usage: &'a Keyspace,
    pub(super) outbox: &'a Keyspace,
}

pub(crate) fn cursor_key(topic_id: &TopicId) -> Vec<u8> {
    [b"topic-cursor/".as_slice(), topic_id.as_bytes()].concat()
}

/// The realm of the node, or `None` before it joined one.
pub(super) fn node_realm(db: &Database) -> Result<Option<RealmId>, ExplorerError> {
    Ok(persisted_node_state(db)?.map(|state| state.realm_id))
}

/// The node's stored identity, or `None` before it has one.
pub(super) fn persisted_node_state(
    db: &Database,
) -> Result<Option<PersistedNodeState>, ExplorerError> {
    let Some(states) = db.existing_keyspace(NODE_STATE_KEYSPACE)? else {
        return Ok(None);
    };
    let Some(state) = db.snapshot().get(&states, NODE_STATE_KEY)? else {
        return Ok(None);
    };
    postcard::from_bytes::<PersistedNodeState>(&state)
        .map(Some)
        .map_err(|error| ExplorerError::Decode(error.to_string()))
}

/// Collects the cursor, quarantine and `queued` outbox rows of `topics` in the node database.
pub(super) fn topic_rows(
    db: &Database,
    topics: &[TopicId],
    rows: InfoRows<'_>,
    mut queued: impl FnMut(&DocumentOutboxRecord) -> bool,
) -> Result<InfoCleanup, ExplorerError> {
    let read = db.snapshot();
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

/// The document sync rows in the open node database. Refuses a node that never stored any.
pub(super) fn open_sync(db: &Database) -> Result<DatabaseStorage, ExplorerError> {
    if let Some(folder) = db.path() {
        refuse_old_stores(folder, &folder.join("craqle"))?;
    }
    refuse_retired(db)?;
    // Opening them writes rows, and an inspection writes none. A migrated node has no such row
    // before its first start.
    let records = db.existing_keyspace(&format!("{SYNC_SPACE_PREFIX}records"))?;
    if records.map_or(Ok(true), |records| records.is_empty())? {
        let reason = "the node never stored any document sync rows";
        return Err(ExplorerError::Refused(reason.to_string()));
    }
    let (durability, pressure) = (Durability::SyncAll, StoragePressure::default());
    let sync = DatabaseStorage::open_shared(db.clone(), SYNC_SPACE_PREFIX, durability, pressure)?;
    Ok(sync)
}

/// Purges `topics` with their fan-out cursors and marks from the document sync rows, in order.
/// Returns ops and cursors deleted.
pub(super) fn purge_topics(
    storage: &DatabaseStorage,
    topics: &[TopicId],
) -> Result<(usize, usize), ExplorerError> {
    if topics.is_empty() {
        return Ok((0, 0));
    }
    let name = format!("{SYNC_SPACE_PREFIX}{FANOUT_KEYSPACE}");
    let fanout = (storage.database()).keyspace(&name, KeyspaceOptions::default())?;
    let name = format!("{SYNC_SPACE_PREFIX}{PUBLISHED_KEYSPACE}");
    let marks = (storage.database()).keyspace(&name, KeyspaceOptions::default())?;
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
        // Without its cursor the topic applies again, and a mark would leave out the own events.
        marks.remove(topic_id.as_bytes())?;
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

    pub(in crate::repair) fn genesis(storage: &DatabaseStorage, topic_id: TopicId) {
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
