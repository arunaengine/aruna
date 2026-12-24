//! Tests keyspace key and value round trips for documents, shards, realm config and conflicts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use ulid::Ulid;

use super::{
    conflict_write_entries, graph_revision_change, iri_object_prefix, iri_reference_document,
    iri_reference_entry, iri_reference_key, iri_reference_prefix, metadata_document_key,
    metadata_registry_key, parse_group_updated, parse_path_claim, parse_recent_key,
    parse_updated_value, reducer_conflict_key, reducer_conflict_prefix, reducer_state_entry,
    reducer_state_key, registry_delete_entries, registry_write_entries, shard_manifest_entry,
    shard_manifest_key, shard_manifest_prefix, stale_conflict_deletes, sync_conflict_entry,
    sync_conflict_key, sync_revision_entry, sync_revision_key,
};
use crate::admin_documents::{AdminDocumentClock, AdminDocumentDot, AdminDocumentTarget};
use crate::document::ShardManifestEntry;
use crate::document::{
    DocumentChange, DocumentChangeKind, DocumentSyncConflict, DocumentSyncRevision, DocumentTarget,
};
use crate::id::NodeId;
use crate::keyspaces::{
    DOCUMENT_CONFLICT_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, DOCUMENT_STATE_KEYSPACE,
    GROUP_UPDATED_KEYSPACE, IRI_INDEX_KEYSPACE, METADATA_INDEX_KEYSPACE, PATH_CLAIM_KEYSPACE,
    RECENT_INDEX_KEYSPACE, SHARD_MANIFEST_KEYSPACE, SYNC_CONFLICT_KEYSPACE, SYNC_REVISION_KEYSPACE,
};
use crate::metadata::{GraphLifecycleRecord, IriIndexRecord};
use crate::reducer::{AdminAttributeVersion, AdminConflict, AdminDocumentState};
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::record::PlacementRef;
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::user::id::UserId;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn realm_id(seed: u8) -> RealmId {
    RealmId::from_bytes([seed; 32])
}

fn user_id(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed; 16]), realm_id(seed + 1))
}

fn user_target(seed: u8) -> AdminDocumentTarget {
    AdminDocumentTarget::User {
        user_id: user_id(seed),
    }
}

#[test]
fn metadata_iri_iris() {
    let document_id = Ulid::from_bytes([7; 16]);
    let record = IriIndexRecord {
        document_id,
        document_cursor: Ulid::from_bytes([8; 16]),
        predicate_iri: "http://schema.org/conformsTo".to_string(),
        object_iri: "https://example.test/profiles/one".to_string(),
        subject_iris: vec!["https://example.test/dataset".to_string()],
    };

    let (keyspace, key, value) = iri_reference_entry(&record).unwrap();
    let prefix = iri_reference_prefix(&record.predicate_iri, &record.object_iri);
    let decoded: IriIndexRecord = postcard::from_bytes(value.as_ref()).unwrap();

    assert_eq!(keyspace, IRI_INDEX_KEYSPACE);
    assert_eq!(prefix.as_ref().len(), 64);
    assert_eq!(key.as_ref().len(), 80);
    assert!(key.as_ref().starts_with(prefix.as_ref()));
    assert!(
        key.as_ref()
            .starts_with(iri_object_prefix(&record.object_iri).as_ref())
    );
    assert_eq!(iri_reference_document(key.as_ref()), Some(document_id));
    assert_eq!(
        key,
        iri_reference_key(&record.predicate_iri, &record.object_iri, document_id)
    );
    assert_eq!(decoded, record);
}

fn realm_target(seed: u8) -> AdminDocumentTarget {
    AdminDocumentTarget::Realm {
        realm_id: realm_id(seed),
    }
}

fn realm_config_target(seed: u8) -> AdminDocumentTarget {
    AdminDocumentTarget::RealmConfig {
        realm_id: realm_id(seed),
    }
}

fn dot(seed: u8) -> AdminDocumentDot {
    AdminDocumentDot {
        event_id: Ulid::from_bytes([seed; 16]),
        origin_node_id: node(seed),
        origin_seq: u64::from(seed),
    }
}

fn revision(seed: u8, generation: u64) -> DocumentSyncRevision {
    DocumentSyncRevision {
        generation,
        event_id: Ulid::from_bytes([seed; 16]),
        actor: node(seed),
        updated_at_ms: u64::from(seed),
    }
}

fn conflict(path: &str, first_seed: u8, second_seed: u8) -> AdminConflict {
    crate::testing::admin_conflict(path, first_seed, second_seed)
}

#[test]
fn admin_document_roundtrips() {
    let target = user_target(8);
    let attr_dot = dot(1);
    let state = AdminDocumentState {
        target: target.clone(),
        clock: AdminDocumentClock::default().with_observed(attr_dot.origin_node_id, 1),
        applied_event_ids: BTreeSet::from([attr_dot.event_id]),
        user_attributes: BTreeMap::from([(
            "department".to_string(),
            AdminAttributeVersion {
                value: Some("biology".to_string()),
                dot: attr_dot,
            },
        )]),
        conflicts: BTreeMap::from([(
            "user.attributes.title".to_string(),
            conflict("user.attributes.title", 2, 3),
        )]),
        user_name: None,
        user_subject_ids: BTreeMap::new(),
        equivalent_value_dots: BTreeMap::new(),
        revocation_floor: 0,
        revocation_next_expiry: None,
    };

    let (keyspace, key, value) = reducer_state_entry(&state).unwrap();
    let decoded: AdminDocumentState = postcard::from_bytes(value.as_ref()).unwrap();

    assert_eq!(keyspace, DOCUMENT_STATE_KEYSPACE);
    assert_eq!(key, reducer_state_key(&target));
    assert_eq!(decoded, state);
}

#[test]
fn realm_config_roundtrips() {
    let target = realm_config_target(8);
    let attr_dot = dot(1);
    let path = format!("realm_config.nodes.{}", node(4));
    let state = AdminDocumentState {
        target: target.clone(),
        clock: AdminDocumentClock::default().with_observed(attr_dot.origin_node_id, 1),
        applied_event_ids: BTreeSet::from([attr_dot.event_id]),
        user_attributes: BTreeMap::new(),
        conflicts: BTreeMap::new(),
        user_name: None,
        user_subject_ids: BTreeMap::from([(
            path,
            AdminAttributeVersion {
                value: Some("server".to_string()),
                dot: attr_dot,
            },
        )]),
        equivalent_value_dots: BTreeMap::new(),
        revocation_floor: 0,
        revocation_next_expiry: None,
    };

    let (keyspace, key, value) = reducer_state_entry(&state).unwrap();
    let decoded: AdminDocumentState = postcard::from_bytes(value.as_ref()).unwrap();

    assert_eq!(keyspace, DOCUMENT_STATE_KEYSPACE);
    assert_eq!(key, reducer_state_key(&target));
    assert_eq!(decoded, state);
}

#[test]
fn document_sync_roundtrips() {
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: Ulid::from_bytes([7; 16]),
    };
    let base = revision(1, 1);
    let change = DocumentChange {
        base: Some(base),
        current: revision(2, 2),
        kind: DocumentChangeKind::Upsert,
        placement: PlacementRef::NIL,
    };

    let (keyspace, key, value) = sync_revision_entry(&target, &change).unwrap();
    let decoded: DocumentChange = postcard::from_bytes(value.as_ref()).unwrap();

    assert_eq!(keyspace, SYNC_REVISION_KEYSPACE);
    assert_eq!(key, sync_revision_key(&target));
    assert_eq!(decoded, change);
}

#[test]
fn graph_revision_order() {
    let graph_iri = "urn:graph:revision".to_string();
    let target = DocumentTarget::MetadataGraphLifecycle {
        graph_iri: graph_iri.clone(),
    };
    let record = GraphLifecycleRecord::deleted(
        graph_iri,
        realm_id(2),
        Ulid::from_bytes([3; 16]),
        Ulid::from_bytes([4; 16]),
        7,
    );
    let placement = shard_placement(3);
    let older = graph_revision_change(&record, Ulid::from_bytes([5; 16]), node(5), placement);
    let newer = graph_revision_change(&record, Ulid::from_bytes([6; 16]), node(6), placement);

    assert!(older.current < newer.current);
    let (keyspace, key, value) = sync_revision_entry(&target, &newer).unwrap();
    let decoded: DocumentChange = postcard::from_bytes(value.as_ref()).unwrap();
    assert_eq!(keyspace, SYNC_REVISION_KEYSPACE);
    assert_eq!(key, sync_revision_key(&target));
    assert_eq!(decoded, newer);

    let (_, manifest_key, manifest_value) = shard_manifest_entry(&target, &newer).unwrap().unwrap();
    let manifest: ShardManifestEntry = postcard::from_bytes(manifest_value.as_ref()).unwrap();
    assert_eq!(manifest_key, shard_manifest_key(&placement, &target));
    assert_eq!(manifest.revision, newer.current);
}

fn shard_placement(shard: u32) -> PlacementRef {
    PlacementRef {
        strategy_id: Ulid::from_bytes([9; 16]),
        shard,
    }
}

#[test]
fn shard_manifest_revision() {
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: Ulid::from_bytes([7; 16]),
    };
    let placement = shard_placement(3);
    let change = DocumentChange {
        base: None,
        current: revision(2, 5),
        kind: DocumentChangeKind::Upsert,
        placement,
    };

    let (keyspace, key, value) = shard_manifest_entry(&target, &change).unwrap().unwrap();
    assert_eq!(keyspace, SHARD_MANIFEST_KEYSPACE);
    assert_eq!(key, shard_manifest_key(&placement, &target));
    let decoded: ShardManifestEntry = postcard::from_bytes(value.as_ref()).unwrap();
    assert_eq!(decoded.target, target);
    assert_eq!(decoded.revision, change.current);
}

#[test]
fn shard_delete_key() {
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: Ulid::from_bytes([7; 16]),
    };
    let placement = shard_placement(3);
    let upsert = DocumentChange {
        base: None,
        current: revision(2, 5),
        kind: DocumentChangeKind::Upsert,
        placement,
    };
    let delete = DocumentChange {
        base: Some(upsert.current),
        current: revision(3, 6),
        kind: DocumentChangeKind::Delete,
        placement,
    };

    let (_, upsert_key, _) = shard_manifest_entry(&target, &upsert).unwrap().unwrap();
    let (_, delete_key, delete_value) = shard_manifest_entry(&target, &delete).unwrap().unwrap();

    // A delete overwrites the same row with the delete revision (a tombstone),
    // it never removes it.
    assert_eq!(upsert_key, delete_key);
    let decoded: ShardManifestEntry = postcard::from_bytes(delete_value.as_ref()).unwrap();
    assert_eq!(decoded.revision, delete.current);
}

#[test]
fn shard_manifest_placements() {
    let shared = DocumentTarget::RealmConfig {
        realm_id: realm_id(2),
    };
    let change = DocumentChange {
        base: None,
        current: revision(1, 1),
        kind: DocumentChangeKind::Upsert,
        placement: shard_placement(3),
    };
    // Shared realm-scoped targets never ride a shard, so they get no row.
    assert!(shard_manifest_entry(&shared, &change).unwrap().is_none());

    // A shard-classed target with a NIL placement has no governing shard yet.
    let shard_target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: Ulid::from_bytes([7; 16]),
    };
    let nil_change = DocumentChange {
        placement: PlacementRef::NIL,
        ..change
    };
    assert!(
        shard_manifest_entry(&shard_target, &nil_change)
            .unwrap()
            .is_none()
    );
}

#[test]
fn shard_manifest_targets() {
    let a = DocumentTarget::MetadataDocumentLifecycle {
        document_id: Ulid::from_bytes([7; 16]),
    };
    let b = DocumentTarget::MetadataDocumentLifecycle {
        document_id: Ulid::from_bytes([8; 16]),
    };
    let shard3 = shard_placement(3);
    let shard4 = shard_placement(4);

    // Every row for one shard shares the 28-byte shard prefix; a different
    // shard does not.
    let prefix3 = shard_manifest_prefix(&shard3);
    assert!(
        shard_manifest_key(&shard3, &a)
            .as_ref()
            .starts_with(&prefix3)
    );
    assert!(
        shard_manifest_key(&shard3, &b)
            .as_ref()
            .starts_with(&prefix3)
    );
    assert!(
        !shard_manifest_key(&shard4, &a)
            .as_ref()
            .starts_with(&prefix3)
    );
    // Distinct documents in one shard get distinct rows.
    assert_ne!(
        shard_manifest_key(&shard3, &a),
        shard_manifest_key(&shard3, &b)
    );
}

#[test]
fn document_conflict_roundtrips() {
    let target = DocumentTarget::User {
        user_id: user_id(8),
    };
    let local_change = DocumentChange {
        base: None,
        current: revision(1, 1),
        kind: DocumentChangeKind::Upsert,
        placement: PlacementRef::NIL,
    };
    let incoming_change = DocumentChange {
        base: None,
        current: revision(2, 2),
        kind: DocumentChangeKind::Upsert,
        placement: PlacementRef::NIL,
    };
    let conflict = DocumentSyncConflict {
        target: target.clone(),
        local_change: Some(local_change),
        local_bytes: Some(vec![1, 2]),
        incoming_change,
        incoming_bytes: vec![3, 4],
    };

    let (keyspace, key, value) = sync_conflict_entry(&target, &conflict).unwrap();
    let decoded: DocumentSyncConflict = postcard::from_bytes(value.as_ref()).unwrap();

    assert_eq!(keyspace, SYNC_CONFLICT_KEYSPACE);
    assert_eq!(key, sync_conflict_key(&target));
    assert_eq!(decoded, conflict);
}

#[test]
fn document_sync_keyspace() {
    let group_id = Ulid::from_bytes([4; 16]);
    let group = DocumentTarget::Group { group_id };
    let auth = DocumentTarget::GroupAuthorization { group_id };

    assert_ne!(sync_revision_key(&group), sync_revision_key(&auth));
}

#[test]
fn admin_document_prefix() {
    let target = user_target(8);
    let other_target = user_target(9);
    let state = AdminDocumentState {
        target: target.clone(),
        clock: AdminDocumentClock::default(),
        applied_event_ids: BTreeSet::new(),
        user_attributes: BTreeMap::new(),
        conflicts: BTreeMap::from([
            (
                "user.attributes.department".to_string(),
                conflict("user.attributes.department", 1, 2),
            ),
            (
                "user.attributes.title".to_string(),
                conflict("user.attributes.title", 3, 4),
            ),
        ]),
        user_name: None,
        user_subject_ids: BTreeMap::new(),
        equivalent_value_dots: BTreeMap::new(),
        revocation_floor: 0,
        revocation_next_expiry: None,
    };

    let entries = conflict_write_entries(&state).unwrap();
    let prefix = reducer_conflict_prefix(&target);
    let other_prefix = reducer_conflict_prefix(&other_target);

    assert_eq!(entries.len(), 2);
    for (keyspace, key, value) in entries {
        let decoded: AdminConflict = postcard::from_bytes(value.as_ref()).unwrap();

        assert_eq!(keyspace, DOCUMENT_CONFLICT_KEYSPACE);
        assert!(key.as_ref().starts_with(prefix.as_ref()));
        assert!(!key.as_ref().starts_with(other_prefix.as_ref()));
        assert_eq!(
            &key.as_ref()[prefix.as_ref().len()..],
            decoded.path.as_bytes()
        );
        assert_eq!(key, reducer_conflict_key(&target, &decoded.path));
    }
}

#[test]
fn realm_config_auth() {
    let target = realm_config_target(8);
    let realm_auth_target = realm_target(8);
    let path = format!("realm_config.nodes.{}", node(4));
    let state_key = reducer_state_key(&target);
    let conflict_prefix = reducer_conflict_prefix(&target);
    let conflict_key = reducer_conflict_key(&target, &path);

    assert_ne!(state_key, reducer_state_key(&realm_auth_target));
    assert_eq!(conflict_prefix, state_key);
    assert!(conflict_key.as_ref().starts_with(conflict_prefix.as_ref()));
    assert_eq!(
        &conflict_key.as_ref()[conflict_prefix.as_ref().len()..],
        path.as_bytes()
    );
}

#[test]
fn stale_admin_paths() {
    let target = user_target(8);
    let previous = AdminDocumentState {
        target: target.clone(),
        clock: AdminDocumentClock::default(),
        applied_event_ids: BTreeSet::new(),
        user_attributes: BTreeMap::new(),
        conflicts: BTreeMap::from([
            (
                "user.attributes.department".to_string(),
                conflict("user.attributes.department", 1, 2),
            ),
            (
                "user.attributes.title".to_string(),
                conflict("user.attributes.title", 3, 4),
            ),
        ]),
        user_name: None,
        user_subject_ids: BTreeMap::new(),
        equivalent_value_dots: BTreeMap::new(),
        revocation_floor: 0,
        revocation_next_expiry: None,
    };
    let current = AdminDocumentState {
        conflicts: BTreeMap::from([(
            "user.attributes.title".to_string(),
            conflict("user.attributes.title", 3, 4),
        )]),
        ..previous.clone()
    };

    let deletes = stale_conflict_deletes(Some(&previous), Some(&current));

    assert_eq!(
        deletes,
        vec![(
            DOCUMENT_CONFLICT_KEYSPACE,
            reducer_conflict_key(&target, "user.attributes.department"),
        )]
    );
    assert!(stale_conflict_deletes(None, Some(&current)).is_empty());
}

fn registry_record() -> MetadataRegistryRecord {
    let realm_id = realm_id(1);
    let group_id = Ulid::from_bytes([2; 16]);
    let document_id = Ulid::from_bytes([3; 16]);
    MetadataRegistryRecord {
        realm_id,
        group_id,
        document_id,
        document_path: "datasets/registry".to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm_id,
            group_id,
            "datasets/registry",
            document_id,
        ),
        placement: PlacementRef::NIL,
        holder_node_ids: vec![node(4), node(5)],
        created_at_ms: 1,
        updated_at_ms: 2,
        establishing_event_id: Ulid::from_bytes([6; 16]),
        last_event_id: Ulid::from_bytes([7; 16]),
    }
}

#[test]
fn registry_bytes_reused() {
    let record = registry_record();
    let entries = registry_write_entries(&record).unwrap();
    let encoded = postcard::to_allocvec(&record).unwrap();

    let keyspaces: Vec<&str> = entries.iter().map(|(key_space, _, _)| *key_space).collect();
    assert_eq!(
        keyspaces,
        vec![
            METADATA_INDEX_KEYSPACE,
            DOCUMENT_INDEX_KEYSPACE,
            GROUP_UPDATED_KEYSPACE,
            RECENT_INDEX_KEYSPACE,
            PATH_CLAIM_KEYSPACE,
        ]
    );
    let registry_key = metadata_registry_key(record.group_id, record.document_id);
    assert_eq!(entries[0].1, registry_key);
    assert_eq!(entries[1].1, metadata_document_key(record.document_id));
    let place = (record.group_id, record.updated_at_ms, record.document_id);
    assert_eq!(parse_group_updated(&entries[2].1).unwrap(), place);
    assert_eq!(
        parse_updated_value(&entries[2].2).unwrap(),
        (record.public, record.placement)
    );
    let recent = parse_recent_key(&entries[3].1).unwrap();
    assert_eq!(recent, (record.updated_at_ms, record.document_id));
    assert!(entries[3].2.is_empty());
    let claim = parse_path_claim((&entries[4].1, &entries[4].2)).unwrap();
    assert_eq!(claim.document_path, record.document_path);
    assert_eq!(claim.document_id, record.document_id);
    assert_eq!(claim.event_id, record.establishing_event_id);
    assert_eq!(entries[0].2.as_ref(), encoded.as_slice());
    assert_eq!(entries[1].2, entries[0].2);
    assert_eq!(entries[0].2.as_ref(), entries[1].2.as_ref());
    let deleted: Vec<_> = entries
        .into_iter()
        .map(|(space, key, _)| (space, key))
        .collect();
    assert_eq!(registry_delete_entries(&record), deleted);
}
