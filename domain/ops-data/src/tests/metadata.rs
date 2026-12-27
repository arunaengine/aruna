//! Checks key presence and builds audit records for the metadata tests.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::{
    MetadataAuditOperation, MetadataAuditRecord, MetadataRegistryRecord,
};
use aruna_core::types::Value;
use aruna_storage::storage::handle::StorageHandle;
use byteview::ByteView;
use ulid::Ulid;

pub(crate) async fn storage_key_exists(
    storage: &StorageHandle,
    key_space: &'static str,
    key: Vec<u8>,
) -> bool {
    match storage
        .send_storage_effect(StorageEffect::Read {
            key_space,
            key: ByteView::from(key),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value.is_some(),
        other => panic!("unexpected storage event: {other:?}"),
    }
}

/// The create audit record a node writes for `record`.
pub(crate) fn create_audit(record: &MetadataRegistryRecord) -> MetadataAuditRecord {
    MetadataAuditRecord {
        realm_id: record.realm_id,
        group_id: record.group_id,
        document_id: record.document_id,
        graph_iri: record.graph_iri.clone(),
        user_id: Default::default(),
        node_id: NodeId::from_bytes(&[1u8; 32]).expect("node id"),
        operation: MetadataAuditOperation::Create,
        occurred_at_ms: record.updated_at_ms,
        details: None,
    }
}

pub(crate) fn document(seed: u8) -> Ulid {
    Ulid::from_bytes([seed; 16])
}

pub(crate) fn record_bytes(document_id: Ulid, updated_at_ms: u64) -> Value {
    let record = MetadataRegistryRecord {
        realm_id: RealmId([1; 32]),
        group_id: Ulid::from_bytes([2; 16]),
        document_id,
        document_path: format!("doc/{document_id}"),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: false,
        permission_path: "/p".to_string(),
        placement: PlacementRef {
            strategy_id: Ulid::nil(),
            shard: 0,
        },
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms,
        establishing_event_id: Ulid::from_bytes([8; 16]),
        last_event_id: Ulid::from_bytes([9; 16]),
    };
    postcard::to_allocvec(&record)
        .expect("record encodes")
        .into()
}
