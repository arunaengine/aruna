//! Tests that a node applies the documents it publishes for others, and those of a holder that
//! learned of its shard first.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::id::NodeId;
use std::collections::BTreeSet;

const PLACEMENT: PlacementRef = PlacementRef {
    strategy_id: Ulid::from_parts(2_161, 1),
    shard: 4,
};

/// A node of the test realm whose config places the documents of these tests.
async fn placed_node(
    seed: u8,
    peers: &[NodeId],
) -> ([TempDir; 2], StorageHandle, DocumentSyncService) {
    let (dir, storage) = test_storage();
    let doc = tempfile::tempdir().expect("document sync dir");
    let realm_id = RealmId::from_bytes([42; 32]);
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(node(seed), RealmNodeKind::Management);
    config.strategies.push(PlacementStrategy {
        strategy_id: PLACEMENT.strategy_id,
        name: "handover".to_string(),
        replica_count: Some(1),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 64,
    });
    config.placement_bindings.push(PlacementBinding {
        handle: PlacementHandle::new(METADATA_HANDLE).unwrap(),
        scope: PlacementScope::Realm(realm_id),
        document_class: DocumentClass::Metadata,
        strategy_id: PLACEMENT.strategy_id,
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
    });
    let user_id = UserId::local(Ulid::from_parts(2_160, 1), realm_id);
    let bytes = config.to_bytes(&test_actor(seed, user_id, realm_id));
    let target = DocumentTarget::RealmConfig { realm_id };
    let row = target_write_entry(target, bytes.expect("the config encodes").into());
    batch_write_to(&storage, vec![row])
        .await
        .expect("the config is stored");
    let (path, stored) = (doc.path().join("document-sync"), storage.clone());
    let endpoint = test_endpoint(seed).await;
    let options = sync_options();
    let service =
        DocumentSyncService::open_with_policy(endpoint, storage, path, peers, options, realm_id);
    ([dir, doc], stored, service.expect("the service opens"))
}

/// The create event of a document that node `seed` wrote, and its publish.
fn written_document(seed: u8) -> (MetadataEventRecord, DocumentSyncPublish) {
    let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
    let bucket = BucketId::new(PLACEMENT.shard as u16).unwrap();
    let document_id = MetaResourceId::from_parts(2_162, handle, bucket, 1).unwrap();
    let (group_id, event_id) = (Ulid::from_parts(2_163, 1), Ulid::from_parts(2_164, 1));
    let mut create = metadata_create_event(group_id, document_id.as_ulid(), 100, event_id, seed);
    create.record.placement = PLACEMENT;
    let lifecycle = MetadataLifecycleRecord::for_event(create.clone(), None);
    let publish = DocumentSyncPublish::Upsert {
        event_id,
        target: DocumentTarget::MetadataDocumentLifecycle {
            document_id: create.record.document_id,
        },
        bytes: postcard::to_allocvec(&lifecycle).expect("the lifecycle encodes"),
        change: aruna_core::storage_entries::lifecycle_revision_change(
            &lifecycle,
            create.node_id,
            PLACEMENT,
        ),
        allow_genesis: false,
    };
    (create, publish)
}

async fn publish_one(service: &DocumentSyncService, document: DocumentSyncPublish) {
    let published = service.publish_documents(vec![document], Vec::new()).await;
    let done = matches!(published, DocumentNetEvent::DocumentsPublished { .. });
    assert!(done, "{published:?}");
}

/// Brings `to` the whole history of `topic_id` from `from`.
fn hand_over(from: &DocumentSyncService, to: &DocumentSyncService, topic_id: ::irokle::TopicId) {
    let ops = ::irokle::oplog::topological(from.node().storage(), &topic_id).expect("ops read");
    let data = SyncData { topic_id, ops };
    let received = (to.node()).receive_sync_data_from_evicting(from.node().peer_id(), data);
    received.expect("the history is taken");
}

/// Installs the holder set of `topic_id`, whose history was compared with the other holders.
async fn install_set(
    service: &DocumentSyncService,
    topic_id: ::irokle::TopicId,
    (members, publishers): (&[NodeId], &[NodeId]),
) {
    let (none, topics) = (BTreeSet::new(), BTreeSet::from([topic_id]));
    let (members, publishers) = (members.to_vec(), publishers.to_vec());
    let set = service
        .reconcile_shard_membership(&[topic_id], members, publishers, &none, &topics)
        .await;
    set.expect("the holder set installs");
}

async fn holds_event(storage: &StorageHandle, create: &MetadataEventRecord) -> bool {
    let key = event_log_key(create.record.document_id, create.event_id);
    let row = read_storage_value(storage, EVENT_LOG_KEYSPACE, key).await;
    row.is_some()
}

/// A tie-break hands a node the documents of all authors to publish again. It may never have
/// applied the one of another node, so its next pass does.
#[tokio::test]
async fn foreign_document_applies() {
    let (_dirs, storage, service) = placed_node(92, &[]).await;
    let (create, document) = written_document(91);
    let topic_id = aruna_core::document::shard_topic_id(service.realm_id, &PLACEMENT);
    service
        .ensure_sync_topics(&[topic_id], Vec::new())
        .expect("topic genesis");
    publish_one(&service, document).await;
    let pass = service.reconcile_document_topics([topic_id]).await;
    pass.expect("the pass runs");
    let present = holds_event(&storage, &create).await;
    service.shutdown().await;
    assert!(present, "the node lacks the document it published");
}

/// A target of a moving shard learns first that it became a holder, and publishes. A node that
/// still has it as a mere member must not refuse its document for good.
#[tokio::test]
async fn early_holder_waits() {
    let nodes = [91, 92].map(node);
    let (_early_dirs, _, early) = placed_node(91, &nodes[1..]).await;
    let (_dirs, storage, service) = placed_node(92, &nodes[..1]).await;
    let topic_id = aruna_core::document::shard_topic_id(service.realm_id, &PLACEMENT);
    service
        .ensure_sync_topics(&[topic_id], vec![nodes[0]])
        .expect("topic genesis");
    hand_over(&service, &early, topic_id);
    let (create, document) = written_document(91);
    publish_one(&early, document).await;
    // The same set installed again must not let the document in as history either.
    for _ in 0..2 {
        install_set(&service, topic_id, (&nodes, &nodes[1..])).await;
        hand_over(&early, &service, topic_id);
        let pass = service.reconcile_document_topics([topic_id]).await;
        pass.expect("the pass runs");
        let refused = quarantine_rows(&storage).await;
        assert!(refused.is_empty(), "refused for good: {refused:?}");
        assert!(!holds_event(&storage, &create).await, "let in too early");
    }

    install_set(&service, topic_id, (&nodes, &nodes)).await;
    let pass = service.reconcile_document_topics([topic_id]).await;
    pass.expect("the last pass runs");
    let present = holds_event(&storage, &create).await;
    early.shutdown().await;
    service.shutdown().await;
    assert!(present, "the document of the new holder is missing");
}

/// Only the documents of a mere member wait. A peer that it adds counts at once, since what the
/// holders publish afterwards builds on it.
#[tokio::test]
async fn member_change_passes() {
    let nodes = [91, 92].map(node);
    let (_early_dirs, _, early) = placed_node(91, &nodes[1..]).await;
    let (_dirs, storage, service) = placed_node(92, &nodes[..1]).await;
    let topic_id = aruna_core::document::shard_topic_id(service.realm_id, &PLACEMENT);
    service
        .ensure_sync_topics(&[topic_id], vec![nodes[0]])
        .expect("topic genesis");
    hand_over(&service, &early, topic_id);
    install_set(&service, topic_id, (&nodes, &nodes[1..])).await;
    early
        .allow_topic_peers(&[topic_id], vec![node(93)])
        .expect("a peer is added");
    hand_over(&early, &service, topic_id);
    let clock = service.node().storage().actor_clock(&topic_id);
    let actor = ::irokle::actor_id_for(topic_id, early.node().peer_id());
    assert_eq!(clock.expect("the clock reads").get(&actor), 1);

    let pass = service.reconcile_document_topics([topic_id]).await;
    pass.expect("the pass runs");
    let caught_up = cursor_advanced(&service, &storage, topic_id).await;
    early.shutdown().await;
    service.shutdown().await;
    assert!(caught_up, "a change of members holds the cursor back");
}
