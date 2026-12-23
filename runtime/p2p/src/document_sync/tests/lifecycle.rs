//! Tests metadata registry lifecycle: upserts, fences, tombstones and delete pruning.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::DocumentSyncService;
use super::*;
use crate::test_support::sync_options;
use aruna_core::document::{DocumentNetEvent, DocumentSyncPublish};
use aruna_core::keyspaces::APPLIED_OPS_KEYSPACE;
use aruna_core::metadata::MetadataBatchSource;
use aruna_core::testing::batch_payload;
use std::collections::BTreeSet;

#[tokio::test]
async fn registry_fence_ulid() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(2_120, 1);
    let document_id = Ulid::from_parts(2_121, 1);
    let boundary = Ulid::from_parts(2_122, 1);
    let delete = metadata_delete_lifecycle(
        group_id,
        document_id,
        200,
        Ulid::from_parts(2_123, 1),
        boundary,
    );
    write_document_lifecycle(&storage, &delete).await;
    let record = registry_record(
        group_id,
        document_id,
        "datasets/post-delete",
        100,
        Ulid::from_parts(2_124, 1),
    );
    assert!(
        run_plan(&storage, FencePlan(record))
            .await
            .expect("newer ULID fence checks")
    );

    let live = registry_record(group_id, document_id, "datasets/post-delete", 300, boundary);
    write_registry_record(&storage, &live).await;
    let stale = registry_record(
        group_id,
        document_id,
        "datasets/post-delete",
        100,
        Ulid::from_parts(2_124, 1),
    );
    assert!(
        !run_plan(&storage, FencePlan(stale))
            .await
            .expect("stale registry fence checks live primary")
    );
}

#[tokio::test]
async fn capacity_retains_cursors() {
    let (_storage_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([42; 32]);
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(77).await,
        storage.clone(),
        &[],
        sync_options(),
        realm_id,
    )
    .expect("document sync service opens");
    let local_node = service.local_node_id().expect("local node id");
    let actor = test_actor(
        77,
        UserId::local(Ulid::from_parts(2_120, 1), realm_id),
        realm_id,
    );
    assert_eq!(actor.node_id, local_node);

    let strategy_id = Ulid::from_parts(2_121, 1);
    let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(local_node, RealmNodeKind::Management);
    config.placement_bindings.push(PlacementBinding {
        handle,
        scope: PlacementScope::Realm(realm_id),
        document_class: DocumentClass::Metadata,
        strategy_id,
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
    });
    batch_write_to(
        &storage,
        vec![target_write_entry(
            DocumentTarget::RealmConfig { realm_id },
            config
                .to_bytes(&actor)
                .expect("realm config serializes")
                .into(),
        )],
    )
    .await
    .expect("realm config writes");

    assert!(config.strategy(&strategy_id).is_none());
    let mapping_placement = PlacementRef {
        strategy_id,
        shard: 4,
    };
    let create_placement = PlacementRef {
        strategy_id,
        shard: 5,
    };
    let mapped_document_id = MetaResourceId::from_parts(
        2_123,
        handle,
        BucketId::new(mapping_placement.shard as u16).unwrap(),
        1,
    )
    .unwrap()
    .as_ulid();
    let mapping_event_id = Ulid::from_parts(2_124, 1);
    let mapping = pid_mapping(mapped_document_id, local_node, mapping_event_id);
    let mapping_target = persistent_id_target(mapped_document_id);

    let create_group_id = Ulid::from_parts(2_125, 1);
    let create_document_id = MetaResourceId::from_parts(
        2_126,
        handle,
        BucketId::new(create_placement.shard as u16).unwrap(),
        1,
    )
    .unwrap()
    .as_ulid();
    let create_event_id = Ulid::from_parts(2_127, 1);
    let mut create = metadata_create_event(
        create_group_id,
        create_document_id,
        100,
        create_event_id,
        77,
    );
    create.record.placement = create_placement;
    let create_target = DocumentTarget::MetadataCreateEvent {
        document_id: create_document_id,
        event_id: create_event_id,
    };
    let mapping_topic = mapping_target.sync_topic_id(realm_id, &mapping_placement);
    let create_topic = create_target.sync_topic_id(realm_id, &create_placement);
    service
        .ensure_sync_topics(&[mapping_topic, create_topic], Vec::new())
        .expect("metadata shard topic genesis");
    let change = |event_id, placement| DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id,
            actor: local_node,
            updated_at_ms: 100,
        },
        kind: DocumentChangeKind::Upsert,
        placement,
    };
    let published = service
        .publish_documents(
            vec![
                DocumentSyncPublish::Upsert {
                    event_id: mapping_event_id,
                    target: mapping_target,
                    bytes: mapping.to_bytes().expect("mapping serializes"),
                    change: persistent_id_change(&mapping, mapping_placement),
                    allow_genesis: true,
                },
                DocumentSyncPublish::Upsert {
                    event_id: create_event_id,
                    target: create_target,
                    bytes: postcard::to_allocvec(&create).expect("create serializes"),
                    change: change(create_event_id, create_placement),
                    allow_genesis: true,
                },
            ],
            Vec::new(),
        )
        .await;
    assert!(
        matches!(published, DocumentNetEvent::DocumentsPublished { .. }),
        "metadata publish failed: {published:?}"
    );
    for topic_id in [mapping_topic, create_topic] {
        assert_ne!(
            service
                .node()
                .storage()
                .actor_clock(&topic_id)
                .expect("metadata topic clock"),
            ::irokle::ActorClock::default(),
            "metadata topic must contain its published event"
        );
        reset_test_cursor(&service, topic_id).await;
    }

    let dependency = DocumentSyncDependency::PlacementStrategy {
        realm_id,
        strategy_id,
    };
    assert!(
        !dependency_available(&storage, dependency)
            .await
            .expect("placement dependency checks")
    );
    let mut filler_topics = BTreeSet::new();
    for index in 0..TOPICS_PER_DEPENDENCY {
        let mut filler_realm = [0xA5; 32];
        filler_realm[..8].copy_from_slice(&(index as u64).to_be_bytes());
        let filler_realm = RealmId::from_bytes(filler_realm);
        filler_topics.insert(
            DocumentTarget::RealmConfig {
                realm_id: filler_realm,
            }
            .sync_topic_id(filler_realm, &PlacementRef::NIL),
        );
    }
    assert_eq!(filler_topics.len(), TOPICS_PER_DEPENDENCY);
    assert!(!filler_topics.contains(&mapping_topic));
    assert!(!filler_topics.contains(&create_topic));
    let deferred_topics = BTreeMap::from([(dependency, filler_topics)]);
    let mut capacity_probe = deferred_topics.clone();
    let existing_topic = *capacity_probe
        .get(&dependency)
        .and_then(BTreeSet::first)
        .expect("full dependency has a topic");
    assert_eq!(
        register_deferred_topic(&mut capacity_probe, dependency, existing_topic),
        DeferredRegistrationOutcome::AlreadyRegistered
    );
    assert_eq!(
        register_deferred_topic(&mut capacity_probe, dependency, mapping_topic),
        DeferredRegistrationOutcome::CapacityExceeded
    );
    service
        .storage_write(
            APPLIED_OPS_KEYSPACE,
            deferred_topics_key(),
            postcard::to_allocvec(&deferred_topics)
                .expect("deferred topics serialize")
                .into(),
        )
        .await
        .expect("full deferred topic registry writes");

    service
        .reconcile_document_topics([mapping_topic, create_topic])
        .await
        .expect("metadata reconciliation remains retryable at capacity");
    let deferred_topics: BTreeMap<DocumentSyncDependency, BTreeSet<::irokle::TopicId>> =
        postcard::from_bytes(
            &read_storage_value(&storage, APPLIED_OPS_KEYSPACE, deferred_topics_key())
                .await
                .expect("deferred topic registry remains stored"),
        )
        .expect("deferred topic registry decodes");
    assert_eq!(
        deferred_topics.get(&dependency).map(BTreeSet::len),
        Some(TOPICS_PER_DEPENDENCY)
    );
    let registered_dependencies = deferred_topics
        .iter()
        .filter(|(_, topics)| topics.contains(&mapping_topic) || topics.contains(&create_topic))
        .map(|(dependency, _)| *dependency)
        .collect::<Vec<_>>();
    assert!(
        registered_dependencies.is_empty(),
        "expected full {dependency:?}; topics registered under {registered_dependencies:?}"
    );
    for topic_id in [mapping_topic, create_topic] {
        let cursor = read_test_cursor(&storage, topic_id)
            .await
            .unwrap_or_default();
        assert_eq!(
            cursor,
            ::irokle::ActorClock::default(),
            "capacity-blocked metadata dependency changed cursor for {topic_id}"
        );
        let topic_clock = service
            .node()
            .storage()
            .actor_clock(&topic_id)
            .expect("metadata topic clock");
        assert!(
            !cursor.dominates(&topic_clock),
            "capacity-blocked metadata dependency advanced cursor for {topic_id}"
        );
    }

    service.shutdown().await;
}

#[tokio::test]
async fn metadata_placement_defers() {
    let (_storage_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([42; 32]);
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(76).await,
        storage.clone(),
        &[],
        sync_options(),
        realm_id,
    )
    .expect("document sync service opens");
    let local_node = service.local_node_id().expect("local node id");
    let actor = test_actor(
        76,
        UserId::local(Ulid::from_parts(2_110, 1), realm_id),
        realm_id,
    );
    assert_eq!(actor.node_id, local_node);

    let strategy_id = Ulid::from_parts(2_111, 1);
    let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(local_node, RealmNodeKind::Management);
    config.placement_bindings.push(PlacementBinding {
        handle,
        scope: PlacementScope::Realm(realm_id),
        document_class: DocumentClass::Metadata,
        strategy_id,
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
    });
    let config_target = DocumentTarget::RealmConfig { realm_id };
    batch_write_to(
        &storage,
        vec![target_write_entry(
            config_target.clone(),
            config
                .to_bytes(&actor)
                .expect("realm config serializes")
                .into(),
        )],
    )
    .await
    .expect("realm config writes");

    let strategy = PlacementStrategy {
        strategy_id,
        name: "deferred".to_string(),
        replica_count: Some(1),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 64,
    };
    let placement = PlacementRef {
        strategy_id: strategy.strategy_id,
        shard: 4,
    };
    let group_id = Ulid::from_parts(2_112, 1);
    let document_id = MetaResourceId::from_parts(
        2_113,
        handle,
        BucketId::new(placement.shard as u16).unwrap(),
        1,
    )
    .unwrap()
    .as_ulid();
    let create_event_id = Ulid::from_parts(2_114, 1);
    let mut record = registry_record(
        group_id,
        document_id,
        "datasets/deferred",
        100,
        create_event_id,
    );
    record.placement = placement;
    let mut create = metadata_create_event(group_id, document_id, 100, create_event_id, 76);
    create.record = record;
    let mapping = pid_mapping(document_id, local_node, Ulid::from_parts(2_115, 1));
    let mapping_target = persistent_id_target(document_id);
    let create_target = DocumentTarget::MetadataCreateEvent {
        document_id,
        event_id: create_event_id,
    };
    let update_event_id = Ulid::from_parts(2_118, 1);
    let mut update = create.clone();
    update.event_id = update_event_id;
    update.record.updated_at_ms = 200;
    update.record.last_event_id = update_event_id;
    update.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
        jsonld: "{}".to_string(),
    });
    update.occurred_at_ms = 200;
    let update_target = DocumentTarget::MetadataCreateEvent {
        document_id,
        event_id: update_event_id,
    };
    let metadata_topic = mapping_target.sync_topic_id(realm_id, &placement);
    service
        .ensure_sync_topics(&[metadata_topic], Vec::new())
        .expect("metadata shard topic genesis");
    let change = |event_id| DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id,
            actor: local_node,
            updated_at_ms: 100,
        },
        kind: DocumentChangeKind::Upsert,
        placement,
    };
    let published = service
        .publish_documents(
            vec![
                DocumentSyncPublish::Upsert {
                    event_id: Ulid::from_parts(2_115, 1),
                    target: mapping_target.clone(),
                    bytes: mapping.to_bytes().expect("mapping serializes"),
                    change: persistent_id_change(&mapping, placement),
                    allow_genesis: true,
                },
                DocumentSyncPublish::Upsert {
                    event_id: Ulid::from_parts(2_117, 1),
                    target: update_target.clone(),
                    bytes: postcard::to_allocvec(&update).expect("update serializes"),
                    change: change(Ulid::from_parts(2_117, 1)),
                    allow_genesis: true,
                },
                DocumentSyncPublish::Upsert {
                    event_id: Ulid::from_parts(2_116, 1),
                    target: create_target.clone(),
                    bytes: postcard::to_allocvec(&create).expect("create serializes"),
                    change: change(Ulid::from_parts(2_116, 1)),
                    allow_genesis: true,
                },
            ],
            Vec::new(),
        )
        .await;
    assert!(
        matches!(published, DocumentNetEvent::DocumentsPublished { .. }),
        "metadata publish failed: {published:?}"
    );
    reset_test_cursor(&service, metadata_topic).await;

    let deferred = service
        .reconcile_document_topics([metadata_topic])
        .await
        .expect("metadata reconciliation defers");
    assert!(deferred.metadata_create_events.is_empty());
    assert!(
        read_storage_value(
            &storage,
            ID_MAPPING_KEYSPACE,
            persistent_id_key(document_id).into(),
        )
        .await
        .is_none()
    );
    assert!(
        read_storage_value(
            &storage,
            EVENT_LOG_KEYSPACE,
            event_log_key(document_id, create_event_id),
        )
        .await
        .is_none()
    );
    let deferred_cursor = read_test_cursor(&storage, metadata_topic)
        .await
        .unwrap_or_default();
    let metadata_clock = service
        .node()
        .storage()
        .actor_clock(&metadata_topic)
        .expect("metadata topic clock");
    assert!(!deferred_cursor.dominates(&metadata_clock));
    let deferred_topics: BTreeMap<DocumentSyncDependency, BTreeSet<::irokle::TopicId>> =
        postcard::from_bytes(
            &read_storage_value(&storage, APPLIED_OPS_KEYSPACE, deferred_topics_key())
                .await
                .expect("deferred topic registry is persisted"),
        )
        .expect("deferred topic registry decodes");
    assert_eq!(
        deferred_topics
            .get(&DocumentSyncDependency::PlacementStrategy {
                realm_id,
                strategy_id: strategy.strategy_id,
            })
            .and_then(|topics| topics.get(&metadata_topic)),
        Some(&metadata_topic)
    );

    let config_topic = config_target.sync_topic_id(realm_id, &PlacementRef::NIL);
    let strategy_event = test_admin_event(
        Ulid::from_parts(2_120, 1),
        AdminDocumentTarget::RealmConfig { realm_id },
        &actor,
        1,
        AdminDocumentOperation::PlacementStrategyUpserted {
            strategy: strategy.clone(),
        },
    );
    let published = service
        .publish_documents(
            vec![DocumentSyncPublish::AdminOperation {
                target: config_target.clone(),
                event: Box::new(strategy_event),
                placement: PlacementRef::NIL,
                allow_genesis: true,
                origin_signature: None,
            }],
            Vec::new(),
        )
        .await;
    assert!(
        matches!(published, DocumentNetEvent::DocumentsPublished { .. }),
        "strategy publish failed: {published:?}"
    );
    reset_test_cursor(&service, config_topic).await;

    let applied = service
        .reconcile_document_topics([config_topic])
        .await
        .expect("strategy reconciliation retries metadata");
    assert!(applied.targets.contains(&mapping_target));
    assert!(applied.targets.contains(&create_target));
    assert_eq!(applied.metadata_create_events, vec![create.clone()]);
    let mapped = persistent_id_key(document_id).into();
    let mapped = read_storage_value(&storage, ID_MAPPING_KEYSPACE, mapped).await;
    assert_eq!(mapped.as_deref(), mapping.to_bytes().ok().as_deref());
    let stored_create = read_storage_value(
        &storage,
        EVENT_LOG_KEYSPACE,
        event_log_key(document_id, create_event_id),
    )
    .await
    .expect("create event exists");
    assert_eq!(
        postcard::from_bytes::<MetadataEventRecord>(&stored_create).expect("create event decodes"),
        create
    );
    let acceptance = read_storage_value(
        &storage,
        CREATE_ACCEPTANCE_KEYSPACE,
        create_acceptance_key(document_id),
    )
    .await
    .expect("create acceptance exists");
    assert_eq!(
        postcard::from_bytes::<MetadataEventRecord>(&acceptance)
            .expect("create acceptance decodes"),
        create
    );
    let applied_cursor = read_test_cursor(&storage, metadata_topic)
        .await
        .unwrap_or_default();
    assert!(!applied_cursor.dominates(&metadata_clock));
    let replayed = service
        .reconcile_document_topics([metadata_topic])
        .await
        .expect("metadata update reconciles");
    assert!(replayed.targets.contains(&update_target));
    assert!(replayed.metadata_create_events.contains(&update));
    let applied_cursor = read_test_cursor(&storage, metadata_topic)
        .await
        .expect("replayed cursor is stored");
    assert!(applied_cursor.dominates(&metadata_clock));
    let acceptance = read_storage_value(
        &storage,
        CREATE_ACCEPTANCE_KEYSPACE,
        create_acceptance_key(document_id),
    )
    .await
    .expect("create acceptance remains");
    assert_eq!(
        postcard::from_bytes::<MetadataEventRecord>(&acceptance).unwrap(),
        create
    );

    let divergent_id = Ulid::from_parts(2_119, 1);
    let mut divergent = create.clone();
    divergent.event_id = divergent_id;
    divergent.record.establishing_event_id = divergent_id;
    divergent.record.last_event_id = divergent_id;
    let divergent_target = DocumentTarget::MetadataCreateEvent {
        document_id,
        event_id: divergent_id,
    };
    service
        .publish_documents(
            vec![DocumentSyncPublish::Upsert {
                event_id: divergent_id,
                target: divergent_target,
                bytes: postcard::to_allocvec(&divergent).expect("create serializes"),
                change: change(divergent_id),
                allow_genesis: true,
            }],
            Vec::new(),
        )
        .await;
    let rejected = service
        .reconcile_document_topics([metadata_topic])
        .await
        .expect("divergent create is rejected");
    assert!(rejected.metadata_create_events.is_empty());
    let acceptance = read_storage_value(
        &storage,
        CREATE_ACCEPTANCE_KEYSPACE,
        create_acceptance_key(document_id),
    )
    .await
    .unwrap();
    assert_eq!(
        postcard::from_bytes::<MetadataEventRecord>(&acceptance).unwrap(),
        create
    );
    let cursor = read_test_cursor(&storage, metadata_topic).await.unwrap();
    assert!(
        cursor.dominates(
            &service
                .node()
                .storage()
                .actor_clock(&metadata_topic)
                .unwrap()
        )
    );

    service.shutdown().await;
}

#[tokio::test]
async fn tombstone_required() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(50, 1);
    let document_id = Ulid::from_parts(51, 1);
    let record = registry_record(
        group_id,
        document_id,
        "datasets/graph-kept",
        100,
        Ulid::from_parts(52, 1),
    );
    write_registry_record(&storage, &record).await;
    let graph = GraphLifecycleRecord::deleted(
        record.graph_iri.clone(),
        record.realm_id,
        group_id,
        document_id,
        200,
    );

    assert!(
        !store_graph_lifecycle(
            &storage,
            &graph,
            postcard::to_allocvec(&graph).expect("graph lifecycle serializes"),
        )
        .await
        .expect("graph lifecycle delete is fenced")
    );

    assert_registry_present(&storage, &record).await;
    assert!(
        read_graph_lifecycle(&storage, &graph.graph_iri)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn live_lifecycle_preserved() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(60, 1);
    let document_id = Ulid::from_parts(61, 1);
    let live_event_id = Ulid::from_parts(62, 1);
    let record = registry_record(
        group_id,
        document_id,
        "datasets/graph-live",
        300,
        live_event_id,
    );
    write_registry_record(&storage, &record).await;
    let live_lifecycle = MetadataLifecycleRecord::Upsert {
        event: Box::new(metadata_create_event(
            group_id,
            document_id,
            300,
            live_event_id,
            7,
        )),
    };
    write_document_lifecycle(&storage, &live_lifecycle).await;
    let graph = GraphLifecycleRecord::deleted(
        record.graph_iri.clone(),
        record.realm_id,
        group_id,
        document_id,
        200,
    );

    assert!(
        !store_graph_lifecycle(
            &storage,
            &graph,
            postcard::to_allocvec(&graph).expect("graph lifecycle serializes"),
        )
        .await
        .expect("stale graph lifecycle delete is fenced")
    );

    assert_registry_present(&storage, &record).await;
    assert!(
        read_graph_lifecycle(&storage, &graph.graph_iri)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn newer_registry_preserved() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(70, 1);
    let document_id = Ulid::from_parts(71, 1);
    let live_event_id = Ulid::from_parts(74, 1);
    let record = registry_record(
        group_id,
        document_id,
        "datasets/graph-newer-live",
        300,
        live_event_id,
    );
    write_registry_record(&storage, &record).await;
    let delete_lifecycle = metadata_delete_lifecycle(
        group_id,
        document_id,
        200,
        Ulid::from_parts(72, 1),
        Ulid::from_parts(73, 1),
    );
    write_document_lifecycle(&storage, &delete_lifecycle).await;
    let MetadataLifecycleRecord::Delete { event } = delete_lifecycle else {
        unreachable!("delete lifecycle helper returns delete records")
    };
    let graph = event.tombstone;

    assert!(
        !store_graph_lifecycle(
            &storage,
            &graph,
            postcard::to_allocvec(&graph).expect("graph lifecycle serializes"),
        )
        .await
        .expect("stale graph lifecycle delete is fenced")
    );

    assert_registry_present(&storage, &record).await;
    assert!(
        read_graph_lifecycle(&storage, &graph.graph_iri)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn matching_tombstone_deletes() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(80, 1);
    let document_id = Ulid::from_parts(81, 1);
    let record = registry_record(
        group_id,
        document_id,
        "datasets/graph-deleted",
        100,
        Ulid::from_parts(82, 1),
    );
    write_registry_record(&storage, &record).await;
    let delete_lifecycle = metadata_delete_lifecycle(
        group_id,
        document_id,
        200,
        Ulid::from_parts(83, 1),
        record.last_event_id,
    );
    write_document_lifecycle(&storage, &delete_lifecycle).await;
    let MetadataLifecycleRecord::Delete { event } = delete_lifecycle else {
        unreachable!("delete lifecycle helper returns delete records")
    };
    let graph = event.tombstone;

    assert!(
        store_graph_lifecycle(
            &storage,
            &graph,
            postcard::to_allocvec(&graph).expect("graph lifecycle serializes"),
        )
        .await
        .expect("graph lifecycle delete applies")
    );

    assert_eq!(
        read_graph_lifecycle(&storage, &graph.graph_iri).await,
        Some(graph.clone())
    );
    assert_registry_deleted(&storage, group_id, document_id).await;
}

#[tokio::test]
async fn lifecycle_upsert_idempotent() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(1, 1);
    let document_id = Ulid::from_parts(2, 2);
    let event_id = Ulid::from_parts(3, 3);
    let event = metadata_create_event(group_id, document_id, 100, event_id, 7);
    let lifecycle = MetadataLifecycleRecord::Upsert {
        event: Box::new(event.clone()),
    };
    let placement = aruna_core::structs::placement::record::PlacementRef {
        strategy_id: Ulid::from_parts(4, 4),
        shard: 3,
    };
    let change =
        aruna_core::storage_entries::lifecycle_revision_change(&lifecycle, node(9), placement);

    assert!(
        store_document_lifecycle(&storage, &lifecycle, change)
            .await
            .expect("upsert lifecycle applies")
    );
    assert!(
        !store_document_lifecycle(&storage, &lifecycle, change)
            .await
            .expect("equal upsert lifecycle is idempotent")
    );

    let stored_event = read_storage_value(
        &storage,
        EVENT_LOG_KEYSPACE,
        event_log_key(document_id, event_id),
    )
    .await
    .expect("event log record exists");
    assert_eq!(
        postcard::from_bytes::<MetadataEventRecord>(&stored_event)
            .expect("event log record decodes"),
        event
    );
    let revision = read_lifecycle_revision(&storage, document_id).await;
    assert_eq!(revision, change);
    let acceptance = read_storage_value(
        &storage,
        CREATE_ACCEPTANCE_KEYSPACE,
        create_acceptance_key(document_id),
    )
    .await
    .expect("create acceptance exists");
    assert_eq!(
        postcard::from_bytes::<MetadataEventRecord>(&acceptance).unwrap(),
        event
    );
}

#[tokio::test]
async fn lifecycle_acceptance_fence() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(11, 1);
    let document_id = Ulid::from_parts(12, 1);
    let event_id = Ulid::from_parts(13, 1);
    let accepted = metadata_create_event(group_id, document_id, 100, event_id, 7);
    let accepted_lifecycle = MetadataLifecycleRecord::Upsert {
        event: Box::new(accepted.clone()),
    };
    assert!(
        store_document_lifecycle(
            &storage,
            &accepted_lifecycle,
            metadata_lifecycle_change(&accepted_lifecycle, node(8)),
        )
        .await
        .expect("accepted lifecycle create applies")
    );

    let mut divergent = accepted.clone();
    divergent.event_id = Ulid::from_parts(14, 1);
    divergent.record.establishing_event_id = divergent.event_id;
    divergent.record.last_event_id = divergent.event_id;
    let divergent_lifecycle = MetadataLifecycleRecord::Upsert {
        event: Box::new(divergent),
    };
    assert!(
        !store_document_lifecycle(
            &storage,
            &divergent_lifecycle,
            metadata_lifecycle_change(&divergent_lifecycle, node(8)),
        )
        .await
        .expect("divergent lifecycle create is fenced")
    );
    let acceptance = read_storage_value(
        &storage,
        CREATE_ACCEPTANCE_KEYSPACE,
        create_acceptance_key(document_id),
    )
    .await
    .expect("create acceptance remains");
    assert_eq!(
        postcard::from_bytes::<MetadataEventRecord>(&acceptance).unwrap(),
        accepted
    );

    let orphan_id = Ulid::from_parts(15, 1);
    let mut orphan = metadata_create_event(group_id, orphan_id, 200, orphan_id, 7);
    orphan.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
        jsonld: "{}".to_string(),
    });
    let orphan_lifecycle = MetadataLifecycleRecord::Upsert {
        event: Box::new(orphan),
    };
    assert!(
        !store_document_lifecycle(
            &storage,
            &orphan_lifecycle,
            metadata_lifecycle_change(&orphan_lifecycle, node(8)),
        )
        .await
        .expect("lifecycle update without acceptance is fenced")
    );
    assert!(
        read_storage_value(
            &storage,
            CREATE_ACCEPTANCE_KEYSPACE,
            create_acceptance_key(orphan_id),
        )
        .await
        .is_none()
    );

    let mut mismatched = accepted.clone();
    mismatched.event_id = Ulid::from_parts(16, 1);
    mismatched.record.updated_at_ms = 200;
    mismatched.record.last_event_id = mismatched.event_id;
    mismatched.record.placement = PlacementRef {
        strategy_id: Ulid::from_parts(17, 1),
        shard: 1,
    };
    mismatched.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
        jsonld: "{}".to_string(),
    });
    mismatched.occurred_at_ms = 200;
    let mismatched_lifecycle = MetadataLifecycleRecord::Upsert {
        event: Box::new(mismatched),
    };
    assert!(
        !store_document_lifecycle(
            &storage,
            &mismatched_lifecycle,
            metadata_lifecycle_change(&mismatched_lifecycle, node(8)),
        )
        .await
        .expect("mismatched lifecycle update is fenced")
    );
}

#[tokio::test]
async fn older_update_logged() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(20, 1);
    let document_id = Ulid::from_parts(21, 1);
    let created = Ulid::from_parts(22, 1);
    let create = metadata_create_event(group_id, document_id, 100, created, 7);
    let update = |event_id: Ulid, updated_at_ms: u64, actor_seed: u8| {
        let mut event =
            metadata_create_event(group_id, document_id, updated_at_ms, event_id, actor_seed);
        event.record.establishing_event_id = created;
        event.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: "{}".to_string(),
        });
        MetadataLifecycleRecord::Upsert {
            event: Box::new(event),
        }
    };
    let (older, newer) = (Ulid::from_parts(23, 1), Ulid::from_parts(24, 1));
    for lifecycle in [
        MetadataLifecycleRecord::Upsert {
            event: Box::new(create),
        },
        update(newer, 300, 8),
        update(older, 200, 9),
    ]
    .into_iter()
    .enumerate()
    {
        let (step, lifecycle) = lifecycle;
        let change = metadata_lifecycle_change(&lifecycle, node(8));
        assert!(
            store_document_lifecycle(&storage, &lifecycle, change)
                .await
                .expect("lifecycle applies"),
            "step {step} was not applied"
        );
    }
    for event_id in [older, newer] {
        assert!(
            read_storage_value(
                &storage,
                EVENT_LOG_KEYSPACE,
                event_log_key(document_id, event_id)
            )
            .await
            .is_some(),
            "concurrent event {event_id} must reach the event log"
        );
    }
    let revision = read_lifecycle_revision(&storage, document_id).await;
    assert_eq!(revision.current.event_id, newer);
    let repeat = update(older, 200, 9);
    let change = metadata_lifecycle_change(&repeat, node(8));
    assert!(
        !store_document_lifecycle(&storage, &repeat, change)
            .await
            .expect("duplicate older event is idempotent")
    );
}

#[tokio::test]
async fn lifecycle_stores_message() {
    let (_dir, storage) = test_storage();
    let document_id = Ulid::from_parts(31, 1);
    let event_id = Ulid::from_parts(32, 1);
    let event = metadata_create_event(Ulid::from_parts(30, 1), document_id, 100, event_id, 7);
    let lifecycle = MetadataLifecycleRecord::for_event(event, Some("Add run 42".into()));
    let change = metadata_lifecycle_change(&lifecycle, node(8));

    assert!(
        store_document_lifecycle(&storage, &lifecycle, change)
            .await
            .expect("lifecycle with message applies")
    );
    let key = event_log_key(document_id, event_id);
    assert!(
        read_storage_value(&storage, EVENT_LOG_KEYSPACE, key.clone())
            .await
            .is_some()
    );
    let message = read_storage_value(
        &storage,
        aruna_core::keyspaces::COMMIT_MESSAGE_KEYSPACE,
        key,
    )
    .await
    .expect("commit message is stored with the event");
    assert_eq!(
        postcard::from_bytes::<String>(&message).unwrap(),
        "Add run 42"
    );
}

#[tokio::test]
async fn newer_sidecar_blocks() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(10, 1);
    let document_id = Ulid::from_parts(11, 1);
    let stale_event_id = Ulid::from_parts(12, 1);
    let delete_event_id = Ulid::from_parts(13, 1);
    let delete_lifecycle =
        metadata_delete_lifecycle(group_id, document_id, 200, delete_event_id, stale_event_id);
    assert!(
        store_document_lifecycle(
            &storage,
            &delete_lifecycle,
            metadata_lifecycle_change(&delete_lifecycle, node(8)),
        )
        .await
        .expect("delete lifecycle applies")
    );

    let stale_event = metadata_create_event(group_id, document_id, 100, stale_event_id, 7);
    let stale_lifecycle = MetadataLifecycleRecord::Upsert {
        event: Box::new(stale_event),
    };
    assert!(
        !store_document_lifecycle(
            &storage,
            &stale_lifecycle,
            metadata_lifecycle_change(&stale_lifecycle, node(8)),
        )
        .await
        .expect("stale upsert lifecycle is fenced")
    );

    assert_eq!(
        read_document_lifecycle(&storage, document_id).await,
        delete_lifecycle
    );
    assert!(
        read_storage_value(
            &storage,
            EVENT_LOG_KEYSPACE,
            event_log_key(document_id, stale_event_id),
        )
        .await
        .is_none()
    );
    let revision = read_lifecycle_revision(&storage, document_id).await;
    assert_eq!(revision.current.event_id, delete_event_id);
    assert_eq!(revision.kind, DocumentChangeKind::Delete);
}

#[tokio::test]
async fn stale_sidecars_block() {
    let (_dir, storage) = test_storage();
    let group_id = Ulid::from_parts(20, 1);
    let document_id = Ulid::from_parts(21, 1);
    let deleted_after_id = Ulid::from_parts(22, 1);
    let local_delete = metadata_delete_lifecycle(
        group_id,
        document_id,
        200,
        Ulid::from_parts(23, 1),
        deleted_after_id,
    );
    let mut local_change = metadata_lifecycle_change(&local_delete, node(8));
    local_change.placement = aruna_core::structs::placement::record::PlacementRef {
        strategy_id: Ulid::from_parts(25, 1),
        shard: 5,
    };
    assert!(
        store_document_lifecycle(&storage, &local_delete, local_change,)
            .await
            .expect("delete lifecycle applies")
    );
    assert!(
        !store_document_lifecycle(&storage, &local_delete, local_change,)
            .await
            .expect("equal delete lifecycle is idempotent")
    );

    let stale_delete = metadata_delete_lifecycle(
        group_id,
        document_id,
        100,
        Ulid::from_parts(24, 1),
        deleted_after_id,
    );
    assert!(
        !store_document_lifecycle(
            &storage,
            &stale_delete,
            metadata_lifecycle_change(&stale_delete, node(8)),
        )
        .await
        .expect("stale delete lifecycle is fenced")
    );

    assert_eq!(
        read_document_lifecycle(&storage, document_id).await,
        local_delete
    );
    let revision = read_lifecycle_revision(&storage, document_id).await;
    assert_eq!(revision, local_change);
}

#[test]
fn delete_entries_prune() {
    let document_id = Ulid::from_parts(10, 1);
    let tombstone = GraphLifecycleRecord::deleted(
        "urn:graph:deleted".to_string(),
        RealmId::from_bytes([1; 32]),
        Ulid::from_parts(11, 1),
        document_id,
        12,
    );
    let record = MetadataDeleteRecord {
        event_id: Ulid::from_parts(13, 1),
        tombstone: tombstone.clone(),
        deleted_after_id: Ulid::from_parts(9, 1),
    };

    let entries = document_delete_entries(&record, 1).expect("entries build");

    let prune_jobs = entries
        .iter()
        .filter(|(keyspace, _, _)| *keyspace == PRUNE_JOB_KEYSPACE)
        .map(|(_, _, value)| {
            postcard::from_bytes::<GraphPruneRecord>(value.as_ref()).expect("prune job decodes")
        })
        .collect::<Vec<_>>();
    assert_eq!(prune_jobs.len(), 1);
    assert_eq!(prune_jobs[0].graph_iri, tombstone.graph_iri);
    assert_eq!(prune_jobs[0].attempts, 0);
    assert!(prune_jobs[0].last_error.is_none());
}

// A non-origin publisher (allow_genesis=false) must not mint a missing topic's
// genesis: it gets a retryable error, while the origin creates and publishes.
