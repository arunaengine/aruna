//! Opens a temporary metadata handle and registry record for the metadata API tests.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::metadata::{
    MetadataBatch, MetadataBatchSource, MetadataDot, MetadataEventPayload, MetadataQuadOp,
    deterministic_materialization_actor,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};
use aruna_core::types::GroupId;
use aruna_storage::storage;
use craqle::{ActorId, VectorClock};
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

use aruna_runner::driver::DriverContext;

pub(crate) const TEST_REALM_ID: RealmId = RealmId([7u8; 32]);

pub(crate) struct MetadataTest {
    pub(crate) context: DriverContext,
    _storage_dir: TempDir,
    _metadata_dir: TempDir,
}

pub(crate) fn metadata_test() -> MetadataTest {
    let storage_dir = tempdir().expect("storage dir");
    let metadata_dir = tempdir().expect("metadata dir");
    let storage_handle = storage::memory::MemoryStorage::open();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        None,
        storage_handle.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .expect("metadata handle");
    storage_handle.install_metadata_indexes(metadata_dir.path());
    MetadataTest {
        context: DriverContext {
            storage_handle,
            net_handle: None,
            blob_handle: None,
            graph_handle: Some(graph_handle),
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        },
        _storage_dir: storage_dir,
        _metadata_dir: metadata_dir,
    }
}

/// The change of the event `new` that gives a document its name in place of the one the event
/// `old` gave it; `jsonld` is the whole crate with the new name. Its author knew all events of `known`.
pub(crate) fn rename_payload(
    graph_iri: &str,
    old: (Ulid, &str),
    new: (Ulid, &str),
    (jsonld, known): (String, &[Ulid]),
) -> MetadataEventPayload {
    // Materializing a create gives its quads this actor too.
    let actor = |event_id| deterministic_materialization_actor(event_id);
    let mut witnessed = VectorClock::default();
    witnessed.advance(ActorId::from_bytes(actor(old.0)), 1);
    let mut base_clock = witnessed.clone();
    for event_id in known {
        base_clock.advance(ActorId::from_bytes(actor(*event_id)), 1);
    }
    let subject = format!("<{graph_iri}>");
    let predicate = "<http://schema.org/name>".to_string();
    let ops = vec![
        MetadataQuadOp::Remove {
            subject: subject.clone(),
            predicate: predicate.clone(),
            object: format!("\"{}\"", old.1),
            witnessed: witnessed.clone(),
        },
        MetadataQuadOp::Add {
            subject,
            predicate,
            object: format!("\"{}\"", new.1),
            dot: MetadataDot {
                actor: actor(new.0),
                counter: 1,
            },
        },
    ];
    MetadataEventPayload::ApplyBatch {
        batch: MetadataBatch {
            graph_iri: graph_iri.to_string(),
            actor: actor(new.0),
            counter: 1,
            base_clock,
            ops,
            timestamp_millis: 1,
        },
        authored: MetadataBatchSource::ReplaceRoCrate { jsonld },
    }
}

pub(crate) fn public_record(group_id: GroupId, document_id: Ulid) -> MetadataRegistryRecord {
    let event_id = Ulid::generate();
    let document_id = MetaResourceId::from_parts(
        document_id.timestamp_ms(),
        PlacementHandle::new(1).unwrap(),
        BucketId::new(0).unwrap(),
        document_id.0 as u64 & ((1_u64 << 48) - 1),
    )
    .unwrap()
    .as_ulid();
    let document_path = format!("datasets/cached/{document_id}");
    MetadataRegistryRecord {
        realm_id: TEST_REALM_ID,
        group_id,
        document_id,
        document_path: document_path.clone(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &TEST_REALM_ID,
            group_id,
            &document_path,
            document_id,
        ),
        placement: PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: event_id,
        last_event_id: event_id,
    }
}
