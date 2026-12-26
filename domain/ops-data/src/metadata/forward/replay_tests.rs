//! Tests the replay reads of forwarded document writes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::placement::record::METADATA_HANDLE;
use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};
use aruna_core::types::Value;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

pub(in crate::metadata::forward) fn fixture() -> (RealmConfigDocument, Ulid, NodeId, NodeId) {
    let realm_id = RealmId::from_bytes([8; 32]);
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.seed_default_placement();
    for seed in 1..=4 {
        config.ensure_node(node(seed), RealmNodeKind::Server);
    }
    let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
    let id = MetaResourceId::from_parts(1, handle, BucketId::new(9).unwrap(), 1).unwrap();
    let document_id = id.as_ulid();
    let placement = resolve_metadata_id(&config, realm_id, None, document_id).unwrap();
    let holders = resolve_shard_holders(&config, &placement);
    let outsider = (1..=4).map(node).find(|node| !holders.contains(node));
    (config, document_id, holders[0], outsider.unwrap())
}

pub(in crate::metadata::forward) fn record(
    config: &RealmConfigDocument,
    id: Ulid,
    holder: NodeId,
) -> MetadataRegistryRecord {
    let realm_id = config.realm_id;
    let group_id = Ulid::from_bytes([3; 16]);
    MetadataRegistryRecord {
        realm_id,
        group_id,
        document_id: id,
        document_path: "docs/one".to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm_id, group_id, "docs/one", id,
        ),
        placement: resolve_metadata_id(config, realm_id, Some(group_id), id).unwrap(),
        holder_node_ids: vec![holder],
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: Ulid::from_bytes([4; 16]),
        last_event_id: Ulid::from_bytes([4; 16]),
    }
}

fn stored(record: &MetadataRegistryRecord) -> IoResult {
    let bytes: Value = postcard::to_allocvec(record).unwrap().into();
    IoResult::Values(vec![Some(bytes)])
}

fn pending(rows: usize) -> IoResult {
    let row = (Key::from(vec![1u8]), Value::from(Vec::new()));
    IoResult::Page {
        rows: vec![row; rows],
        next: None,
    }
}

#[test]
fn holder_reads_record() {
    let (config, id, holder, _) = fixture();
    let expected = record(&config, id, holder);
    let mut operation = HeldRecordOperation::new(config, holder, id);
    let row = read_row(DOCUMENT_INDEX_KEYSPACE, metadata_document_key(id));
    assert_eq!(operation.first(), Ok(Next::Call(row)));
    assert_eq!(operation.next(stored(&expected)), Ok(Next::Done(expected)));
}

#[test]
fn outsider_refused_early() {
    let (config, id, _, outsider) = fixture();
    let mut operation = HeldRecordOperation::new(config, outsider, id);
    assert!(matches!(
        operation.first(),
        Err(HeldRecordError::Unavailable(_))
    ));
}

#[test]
fn frozen_holders_checked() {
    // A record frozen to other holders is not this node's to change, only to delete.
    let (config, id, holder, outsider) = fixture();
    let foreign = record(&config, id, outsider);
    let mut operation = HeldRecordOperation::to_delete(config.clone(), holder, id);
    operation.first().unwrap();
    let deletes = operation.next(stored(&foreign));
    assert_eq!(deletes, Ok(Next::Done(foreign.clone())));
    // One of the frozen holders is left and may know more changes of the caller.
    let holders = resolve_shard_holders(&config, &foreign.placement);
    let kept = record(&config, id, holders[1]);
    let mut operation = HeldRecordOperation::to_delete(config.clone(), holder, id);
    operation.first().unwrap();
    let deletes = operation.next(stored(&kept));
    assert!(matches!(deletes, Err(HeldRecordError::Unavailable(_))));
    let mut operation = HeldRecordOperation::new(config, holder, id);
    operation.first().unwrap();
    assert!(matches!(
        operation.next(stored(&foreign)),
        Err(HeldRecordError::Unavailable(message)) if message.contains("frozen holder")
    ));
}

#[test]
fn missing_record_scans() {
    // An empty registry means not found only without a queued projection.
    for (rows, found) in [(0, true), (1, false)] {
        let (config, id, holder, _) = fixture();
        let mut operation = HeldRecordOperation::new(config, holder, id);
        operation.first().unwrap();
        assert_eq!(
            operation.next(IoResult::Values(vec![None])),
            Ok(Next::Call(pending_scan(id)))
        );
        let ended = operation.next(pending(rows));
        assert_eq!(ended == Err(HeldRecordError::NotFound), found);
        assert!(ended.is_err());
    }
}

#[test]
fn deleted_needs_acceptance() {
    let (config, id, holder, _) = fixture();
    let row = record(&config, id, holder);
    let accepted = crate::metadata::raw_revision::tests::test_event(Ulid::from_bytes([4; 16]), 1);
    let accepted: Value = postcard::to_allocvec(&accepted).unwrap().into();
    let stored: Value = postcard::to_allocvec(&row).unwrap().into();
    let landed = UnprojectedDocument::Landed(Box::new(row));
    let graph_iri = MetadataRegistryRecord::graph_iri_for(id);
    let (realm_id, group_id) = (config.realm_id, Ulid::from_parts(1, 1));
    let mark = GraphLifecycleRecord::deleted(graph_iri, realm_id, group_id, id, 1).hidden();
    let mark: Value = postcard::to_allocvec(&mark).unwrap().into();
    for (rows, stored, accepted, mark, expected) in [
        (1, None, Some(&accepted), None, UnprojectedDocument::Pending),
        (0, None, Some(&accepted), None, UnprojectedDocument::Deleted),
        (0, None, None, None, UnprojectedDocument::Unknown),
        (1, Some(&stored), Some(&accepted), None, landed.clone()),
        (0, Some(&stored), Some(&accepted), None, landed),
        // A hidden document goes on being projected, which must not tell that it is there.
        (
            1,
            None,
            Some(&accepted),
            Some(&mark),
            UnprojectedDocument::Hidden,
        ),
        (0, None, None, Some(&mark), UnprojectedDocument::Hidden),
    ] {
        let mut operation = UnprojectedOperation::new(id);
        assert_eq!(operation.transaction(), TransactionMode::ReadSnapshot);
        assert_eq!(operation.first(), Ok(Next::Call(pending_scan(id))));
        assert_eq!(
            operation.next(pending(rows)),
            Ok(Next::Call(unprojected_rows(id)))
        );
        let read = IoResult::Values(vec![stored.cloned(), accepted.cloned(), mark.cloned()]);
        assert_eq!(operation.next(read), Ok(Next::Done(expected)));
    }
}

#[test]
fn create_rows_read() {
    let (config, id, holder, _) = fixture();
    let expected = record(&config, id, holder);
    let mut operation = CreateRowsOperation::new(id);
    assert_eq!(operation.transaction(), TransactionMode::ReadSnapshot);
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 2));
    let IoResult::Values(mut row) = stored(&expected) else {
        unreachable!("stored is a value row");
    };
    row.push(None);
    assert_eq!(
        operation.next(IoResult::Values(row)),
        Ok(Next::Done(Some((expected, None))))
    );
    let mut missing = CreateRowsOperation::new(id);
    assert_eq!(
        missing.next(IoResult::Values(vec![None, None])),
        Ok(Next::Done(None))
    );
}

fn create(
    config: &RealmConfigDocument,
    (id, holder): (Ulid, NodeId),
    payload: CreateDocumentPayload,
) -> CreateDocumentConfig {
    CreateDocumentConfig {
        actor: aruna_core::structs::identity::auth::Actor {
            node_id: holder,
            user_id: aruna_core::user::id::UserId::nil(config.realm_id),
            realm_id: config.realm_id,
        },
        group_id: Ulid::from_bytes([3; 16]),
        document_id: id,
        document_path: "docs/one".to_string(),
        public: true,
        payload,
    }
}

// The node that forwards a create again sends the text of its author, but the accepted one has its
// ids encoded, unless it is from before the update. Both are the same create.
#[test]
fn replay_encodes_ids() {
    let (config, id, holder, _) = fixture();
    let sent = CreateDocumentPayload::RoCrate {
        jsonld: r#"{"@graph":[{"@id":"./my file.txt"}]}"#.to_string(),
    };
    let record = record(&config, id, holder);
    let accepted = |file: &str| MetadataEventRecord {
        event_id: record.last_event_id,
        record: record.clone(),
        user_id: aruna_core::user::id::UserId::nil(config.realm_id),
        node_id: holder,
        payload: aruna_core::metadata::MetadataEventPayload::RoCrate {
            jsonld: format!(r#"{{"@graph":[{{"@id":"{file}"}}]}}"#),
        },
        occurred_at_ms: record.created_at_ms,
    };
    let create = create(&config, (id, holder), sent);
    for (file, same) in [
        ("./my%20file.txt", true),
        ("./my file.txt", true),
        ("./other.txt", false),
    ] {
        let answer = replay_answer(&create, (record.clone(), Some(accepted(file))));
        assert_eq!(answer.is_ok(), same, "{file}");
    }
}

#[test]
fn replay_needs_acceptance() {
    let (config, id, holder, _) = fixture();
    let scaffold = CreateDocumentPayload::Scaffold {
        name: "one".to_string(),
        description: String::new(),
        date_published: "2026-01-01".to_string(),
        license: None,
    };
    let create = create(&config, (id, holder), scaffold);
    let answer = replay_answer(&create, (record(&config, id, holder), None));
    assert_eq!(
        answer,
        Err("existing metadata document has no create acceptance".to_string())
    );
}
