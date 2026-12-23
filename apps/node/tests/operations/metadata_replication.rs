//! Tests that metadata writes reach every shard holder and that a stale create loses.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashSet;
use std::time::Duration;

use aruna::tasks::incoming::OutboxDrainer;
use aruna_clock::testing::poll_until;
use aruna_clock::unix_timestamp_millis;
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentEffect, DocumentNetEvent, DocumentSyncPublish,
    DocumentSyncRevision, DocumentTarget, shard_topic_id,
};
use aruna_core::effects::{Effect, NetEffect, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, NetEvent, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{METADATA_HOLDERS_KEYSPACE, METADATA_INDEX_KEYSPACE};
use aruna_core::metadata::api::{CreateDocumentPayload, UpdateDocumentMutation};
use aruna_core::metadata::{
    GraphLifecycleRecord, MetadataBatchSource, MetadataDeleteRecord, MetadataEffect, MetadataEvent,
    MetadataEventPayload, MetadataEventRecord, MetadataLifecycleRecord,
};
use aruna_core::placement::resolver::{
    PlacementResolutionContext, strategy_for_target, subject_bytes,
};
use aruna_core::placement::{choose_origin_bucket, held_buckets, resolve_shard_holders};
use aruna_core::storage_entries::{
    create_event_entry, lifecycle_revision_change, logged_event_reads, logged_event_value,
    metadata_registry_key,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::{NodePlacementEntry, PlacementRef};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::{MetaResourceId, StructuredId};
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentOperation, mint_local_document,
};
use aruna_ops_data::metadata::delete_document::{DeleteDocumentError, DeleteDocumentOperation};
use aruna_ops_data::metadata::get_document::GetDocumentOperation;
use aruna_ops_data::metadata::update_document::{
    UpdateDocumentConfig, UpdateDocumentError, UpdateDocumentOperation,
};
use aruna_ops_data::metadata::update_entry::UpdateEntryOperation;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::placement::mutation::PlacementMutationOperation;
use aruna_ops_identity::realm::announce_presence::{
    AnnouncePresenceConfig, AnnouncePresenceOperation,
};
use aruna_ops_identity::realm::get_nodes::GetNodesOperation;
use aruna_ops_identity::realm::mutate_placement::{MutatePlacementConfig, RealmPlacementMutation};
use aruna_ops_identity::sync::shard_placement::sort_node_ids;
use aruna_runner::driver::{drive, drive_retry};
use aruna_runner::testing::send_metadata_effect;
use aruna_test_harness::documents::read_outbox_records;
use aruna_test_harness::documents::reconcile_topics;
use aruna_test_harness::metadata::export_rocrate_jsonld;
use aruna_test_harness::metadata::process_materialization_batch;
use aruna_test_harness::projection::project_create_events;
use aruna_test_harness::projection::replay_event_log;
use ulid::Ulid;

use crate::convergence;
use crate::topology::mesh;
use crate::topology::store_realm_config;
use crate::topology::{TestNode, spawn_replica, spawn_replica_with};
use convergence::wait_for_convergence;

/// How long a write that loses commit races to background work is tried again: a hang cap.
const CONFLICT_CAP: Duration = Duration::from_secs(120);

/// Mints the held-bucket structured id a local create embeds on `node_id`.
fn mint_local(
    config: &RealmConfigDocument,
    node_id: NodeId,
    realm_id: RealmId,
    group_id: Ulid,
    path: &str,
) -> Ulid {
    mint_local_document(
        config,
        &Actor {
            node_id,
            user_id: UserId::local(Ulid::generate(), realm_id),
            realm_id,
        },
        group_id,
        path,
        &mut crate::fresh_ids(),
        aruna_core::time::unix_timestamp_millis(),
    )
    .expect("mint local structured id")
    .as_ulid()
}

/// A fixed structured id (handle 1, bucket 0) for direct-record/projection tests
/// that do not exercise the create-mint flow.
fn doc_id(seed: u64) -> Ulid {
    MetaResourceId::try_from((1u128 << 60) | u128::from(seed))
        .unwrap()
        .as_ulid()
}

#[tokio::test]
async fn creation_reaches_holders() -> Result<(), Box<dyn std::error::Error>> {
    let realm_id = RealmId([41u8; 32]);
    let (nodes, config) = build_realm_nodes(&realm_id, 3).await?;
    let group_id = Ulid::generate();
    let document_id = mint_local(
        &config,
        nodes[0].net.node_id(),
        realm_id,
        group_id,
        "datasets/bootstrap",
    );

    let visible_nodes = drive(GetNodesOperation::new(realm_id), nodes[0].context.as_ref()).await?;
    assert_eq!(visible_nodes.len(), 3);

    let create_config = CreateDocumentConfig {
        actor: Actor {
            node_id: nodes[0].net.node_id(),
            user_id: UserId::local(Ulid::generate(), realm_id),
            realm_id,
        },
        group_id,
        document_id,
        document_path: "datasets/bootstrap".to_string(),
        public: true,
        payload: CreateDocumentPayload::Scaffold {
            name: "Bootstrap Dataset".to_string(),
            description: "Replicated metadata".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    };
    let created = drive_retry(
        || CreateDocumentOperation::new(create_config.clone()),
        nodes[0].context.as_ref(),
        &document_id.to_bytes(),
    )
    .await?
    .record;

    // Only creator membership is stable until holder expansion converges below.
    assert!(created.holder_node_ids.contains(&nodes[0].net.node_id()));
    // The logged event remains stable whether replay or the async drain projects it first.
    assert!(
        read_event_value(&nodes[0], document_id, created.last_event_id)
            .await?
            .is_some()
    );

    wait_metadata_convergence(&nodes, group_id, document_id, &created.graph_iri).await?;
    shutdown_nodes(nodes).await;
    Ok(())
}

#[tokio::test]
async fn replan_reaches_replacement() -> Result<(), Box<dyn std::error::Error>> {
    let realm_id = RealmId([46u8; 32]);
    let (nodes, config) = build_realm_nodes(&realm_id, 4).await?;
    let group_id = Ulid::generate();
    let document_path = "datasets/replan-holder-refresh";
    let document_id = mint_local(
        &config,
        nodes[0].net.node_id(),
        realm_id,
        group_id,
        document_path,
    );

    let create_config = CreateDocumentConfig {
        actor: Actor {
            node_id: nodes[0].net.node_id(),
            user_id: UserId::local(Ulid::generate(), realm_id),
            realm_id,
        },
        group_id,
        document_id,
        document_path: document_path.to_string(),
        public: true,
        payload: CreateDocumentPayload::Scaffold {
            name: "Replan Holder Refresh".to_string(),
            description: "Replacement holder index convergence".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    };
    let created = drive_retry(
        || CreateDocumentOperation::new(create_config.clone()),
        nodes[0].context.as_ref(),
        &document_id.to_bytes(),
    )
    .await?
    .record;
    // See creation_reaches_holders: the projection
    // count races the async drain, the logged event is the stable invariant.
    assert!(replay_event_log(nodes[0].context.as_ref()).await? <= 1);
    assert!(
        read_event_value(&nodes[0], document_id, created.last_event_id)
            .await?
            .is_some()
    );

    let initial_config =
        drive(GetConfigOperation::new(realm_id), nodes[0].context.as_ref()).await?;
    // The bucket was chosen by the origin at create; holders derive from it.
    let placement = created.placement;
    let mut initial_holders = resolve_shard_holders(&initial_config, &placement);
    sort_node_ids(&mut initial_holders);
    assert!(initial_holders.contains(&nodes[0].net.node_id()));
    wait_holder_set(
        &nodes,
        &initial_holders,
        group_id,
        document_id,
        &initial_holders,
        None,
    )
    .await?;

    drive(
        UpdateDocumentOperation::new(UpdateDocumentConfig {
            actor: Actor {
                node_id: nodes[0].net.node_id(),
                user_id: UserId::local(Ulid::generate(), realm_id),
                realm_id,
            },
            group_id,
            document_id,
            public: Some(true),
            mutation: UpdateDocumentMutation::UpsertDataEntity {
                jsonld: r#"{"@id":"./latest.txt","@type":"File","name":"latest.txt"}"#.to_string(),
            },
            expected_revision: None,
        }),
        nodes[0].context.as_ref(),
    )
    .await?;
    let (latest_registry, _) = read_holder_set(&nodes[0], group_id, document_id)
        .await?
        .expect("origin persisted latest metadata update");
    let latest_update_id = latest_registry.last_event_id;

    let obsolete = initial_holders[0];
    let updated_config = drive(
        PlacementMutationOperation::new(
            MutatePlacementConfig {
                actor: Actor {
                    node_id: nodes[0].net.node_id(),
                    user_id: UserId::nil(realm_id),
                    realm_id,
                },
                mutation: RealmPlacementMutation::UpsertNode(NodePlacementEntry {
                    node_id: obsolete,
                    location: String::new(),
                    weight: 100,
                    full: false,
                    draining: true,
                    labels: Default::default(),
                }),
            },
            None,
            None,
        ),
        nodes[0].context.as_ref(),
    )
    .await?;
    let mut final_holders = resolve_shard_holders(&updated_config, &placement);
    sort_node_ids(&mut final_holders);
    let replacement = final_holders
        .iter()
        .copied()
        .find(|node_id| !initial_holders.contains(node_id))
        .expect("replan selects a replacement holder");

    let live_holders = resolve_shard_holders(&updated_config, &placement);
    assert!(live_holders.contains(&replacement));
    assert!(!live_holders.contains(&obsolete));

    let replacement_node = nodes
        .iter()
        .find(|node| node.net.node_id() == replacement)
        .expect("replacement fixture node exists");
    // holder_node_ids is an event-time stamp; freshness is the shard guarantee (#395).
    let registry = wait_persisted_update(
        replacement_node,
        group_id,
        document_id,
        latest_update_id,
        None,
    )
    .await?;
    assert_eq!(registry.last_event_id, latest_update_id);
    // The registry row rides the everywhere-bound registry class, so it can land on the
    // replacement before the document's own bucket topic delivers the event.
    let refreshed_event =
        wait_event_value(replacement_node, document_id, latest_update_id, None).await?;
    let refreshed_event: MetadataEventRecord = postcard::from_bytes(&refreshed_event)?;
    assert!(matches!(
        refreshed_event.payload,
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::UpsertDataEntity { .. },
            ..
        }
    ));

    shutdown_nodes(nodes).await;
    Ok(())
}

// Black-hole ordering, pinned deterministically: the origin's update drain runs only AFTER the
// replan marks the origin draining, so the drain classifies a draining former-holder.
#[tokio::test]
async fn flush_after_drain() -> Result<(), Box<dyn std::error::Error>> {
    let realm_id = RealmId([47u8; 32]);
    let (nodes, config) =
        build_pinned_realm(&realm_id, &[11, 12, 13, 14], &[false, true, true, true]).await?;
    let group_id = Ulid::generate();
    let document_id = mint_local(
        &config,
        nodes[0].net.node_id(),
        realm_id,
        group_id,
        "datasets/flush-after-drain",
    );
    let (placement, initial_holders, update_event_id) = seed_and_update(
        &nodes,
        realm_id,
        group_id,
        document_id,
        "datasets/flush-after-drain",
    )
    .await?;

    // The update's two records sit undrained on the hand-driven origin.
    let pending = read_outbox_records(&nodes[0].context.storage_handle, &[], None, 16).await?;
    assert_eq!(
        pending.records.len(),
        2,
        "update enqueues two outbox records"
    );

    // Drain the origin first, then release its outbox drain into that config.
    let replacement = drain_origin(&nodes, realm_id, &placement, &initial_holders).await?;
    drain_until_empty(&nodes[0]).await?;

    assert_update_reaches(
        &nodes,
        realm_id,
        replacement,
        group_id,
        document_id,
        update_event_id,
        &placement,
    )
    .await?;
    shutdown_nodes(nodes).await;
    Ok(())
}

// Opposite ordering: the origin publishes the update while still a holder, THEN it is drained.
#[tokio::test]
async fn publish_before_drain() -> Result<(), Box<dyn std::error::Error>> {
    let realm_id = RealmId([48u8; 32]);
    let (nodes, config) =
        build_pinned_realm(&realm_id, &[21, 22, 23, 24], &[false, true, true, true]).await?;
    let group_id = Ulid::generate();
    let document_id = mint_local(
        &config,
        nodes[0].net.node_id(),
        realm_id,
        group_id,
        "datasets/publish-before-drain",
    );
    let (placement, initial_holders, update_event_id) = seed_and_update(
        &nodes,
        realm_id,
        group_id,
        document_id,
        "datasets/publish-before-drain",
    )
    .await?;

    // Publish the update while the origin is still a holder.
    drain_until_empty(&nodes[0]).await?;

    // Now drain the origin and flush the config change out.
    let replacement = drain_origin(&nodes, realm_id, &placement, &initial_holders).await?;
    drain_until_empty(&nodes[0]).await?;

    assert_update_reaches(
        &nodes,
        realm_id,
        replacement,
        group_id,
        document_id,
        update_event_id,
        &placement,
    )
    .await?;
    shutdown_nodes(nodes).await;
    Ok(())
}

// Drives the hand-driven node's outbox drain until it is empty.
async fn drain_until_empty(node: &TestNode) -> Result<(), Box<dyn std::error::Error>> {
    let drainer = tokio::sync::Mutex::new(OutboxDrainer::new(node.context.clone()));
    wait_for_convergence("outbox never drained", || async {
        renew_presence(Some(node)).await;
        drainer.lock().await.run_once().await;
        let remaining = read_outbox_records(&node.context.storage_handle, &[], None, 16).await?;
        Ok(remaining.records.len())
    })
    .await
}

// Creates a document on the hand-driven origin (index 0), replicates the create to its holders,
// then commits an update.
async fn seed_and_update(
    nodes: &[TestNode],
    realm_id: RealmId,
    group_id: Ulid,
    document_id: Ulid,
    document_path: &str,
) -> Result<(PlacementRef, Vec<aruna_core::id::NodeId>, Ulid), Box<dyn std::error::Error>> {
    let create_config = CreateDocumentConfig {
        actor: Actor {
            node_id: nodes[0].net.node_id(),
            user_id: UserId::local(Ulid::generate(), realm_id),
            realm_id,
        },
        group_id,
        document_id,
        document_path: document_path.to_string(),
        public: true,
        payload: CreateDocumentPayload::Scaffold {
            name: "Draining Flush".to_string(),
            description: "Draining flush regression".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    };
    let created = drive_retry(
        || CreateDocumentOperation::new(create_config.clone()),
        nodes[0].context.as_ref(),
        &document_id.to_bytes(),
    )
    .await?
    .record;
    // Origin runs no auto loop: project the create into the local index, apply it to the local
    // graph (the update plans its batch against that graph) and publish it to the holders.
    replay_event_log(nodes[0].context.as_ref()).await?;
    process_materialization_batch(nodes[0].context.as_ref()).await?;
    drain_until_empty(&nodes[0]).await?;

    let config = drive(GetConfigOperation::new(realm_id), nodes[0].context.as_ref()).await?;
    let placement = created.placement;
    let mut initial_holders = resolve_shard_holders(&config, &placement);
    sort_node_ids(&mut initial_holders);
    assert!(initial_holders.contains(&nodes[0].net.node_id()));
    wait_holder_set(
        nodes,
        &initial_holders,
        group_id,
        document_id,
        &initial_holders,
        Some(&nodes[0]),
    )
    .await?;
    assert!(
        nodes[0]
            .net
            .sync_topic_exists(shard_topic_id(realm_id, &placement))
            .unwrap_or(false),
        "origin holds the shard genesis"
    );

    let updated = drive(
        UpdateDocumentOperation::new(UpdateDocumentConfig {
            actor: Actor {
                node_id: nodes[0].net.node_id(),
                user_id: UserId::local(Ulid::generate(), realm_id),
                realm_id,
            },
            group_id,
            document_id,
            public: Some(true),
            mutation: UpdateDocumentMutation::UpsertDataEntity {
                jsonld: r#"{"@id":"./latest.txt","@type":"File","name":"latest.txt"}"#.to_string(),
            },
            expected_revision: None,
        }),
        nodes[0].context.as_ref(),
    )
    .await?;
    Ok((placement, initial_holders, updated.last_event_id))
}

// Marks the origin draining and returns the replacement holder the replan pulls
// into the bucket's holder set.
async fn drain_origin(
    nodes: &[TestNode],
    realm_id: RealmId,
    placement: &PlacementRef,
    initial_holders: &[aruna_core::id::NodeId],
) -> Result<aruna_core::id::NodeId, Box<dyn std::error::Error>> {
    let obsolete = nodes[0].net.node_id();
    let updated_config = drive(
        PlacementMutationOperation::new(
            MutatePlacementConfig {
                actor: Actor {
                    node_id: nodes[0].net.node_id(),
                    user_id: UserId::nil(realm_id),
                    realm_id,
                },
                mutation: RealmPlacementMutation::UpsertNode(NodePlacementEntry {
                    node_id: obsolete,
                    location: String::new(),
                    weight: 100,
                    full: false,
                    draining: true,
                    labels: Default::default(),
                }),
            },
            None,
            None,
        ),
        nodes[0].context.as_ref(),
    )
    .await?;
    let mut final_holders = resolve_shard_holders(&updated_config, placement);
    sort_node_ids(&mut final_holders);
    assert!(
        !final_holders.contains(&obsolete),
        "drained origin left holders"
    );
    final_holders
        .into_iter()
        .find(|node_id| !initial_holders.contains(node_id))
        .ok_or_else(|| "replan selects a replacement holder".into())
}

// Waits for the update to converge on the replacement.
async fn assert_update_reaches(
    nodes: &[TestNode],
    realm_id: RealmId,
    replacement: aruna_core::id::NodeId,
    group_id: Ulid,
    document_id: Ulid,
    update_event_id: Ulid,
    placement: &PlacementRef,
) -> Result<(), Box<dyn std::error::Error>> {
    let replacement_node = nodes
        .iter()
        .find(|node| node.net.node_id() == replacement)
        .ok_or("replacement fixture node exists")?;
    let origin = Some(&nodes[0]);
    let registry = wait_persisted_update(
        replacement_node,
        group_id,
        document_id,
        update_event_id,
        origin,
    )
    .await?;
    assert_eq!(registry.last_event_id, update_event_id);
    let event = wait_event_value(replacement_node, document_id, update_event_id, origin).await?;
    let event: MetadataEventRecord = postcard::from_bytes(&event)?;
    assert!(matches!(
        event.payload,
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::UpsertDataEntity { .. },
            ..
        }
    ));
    assert!(
        replacement_node
            .net
            .sync_topic_exists(shard_topic_id(realm_id, placement))
            .unwrap_or(false),
        "replacement adopted the original genesis, not a fork"
    );
    Ok(())
}

// The document id hashes into a bucket the origin does not hold: before the bucket was chosen
// at create, the origin could never join that bucket's topic and the create never replicated.
#[tokio::test]
async fn remote_origin_converges() -> Result<(), Box<dyn std::error::Error>> {
    let realm_id = RealmId([47u8; 32]);
    let (nodes, config) = build_realm_nodes(&realm_id, 4).await?;
    let group_id = Ulid::generate();
    let document_path = "datasets/off-hash-origin";
    let origin = nodes[0].net.node_id();

    let context = PlacementResolutionContext {
        group_id: Some(group_id),
        metadata_path: Some(document_path),
    };
    let sample = DocumentTarget::MetadataDocumentLifecycle {
        document_id: doc_id(1),
    };
    let (strategy, _) =
        strategy_for_target(&config, &sample, context).expect("metadata strategy resolves");
    let held = held_buckets(&config, strategy, origin);
    assert!(!held.is_empty() && held.len() < strategy.shard_count as usize);

    // The bucket is chosen from the origin's held set and embedded in the id, so
    // the id never hashes the origin out of its own bucket: the create converges.
    let document_id = mint_local(&config, origin, realm_id, group_id, document_path);

    let create_config = CreateDocumentConfig {
        actor: Actor {
            node_id: origin,
            user_id: UserId::local(Ulid::generate(), realm_id),
            realm_id,
        },
        group_id,
        document_id,
        document_path: document_path.to_string(),
        public: true,
        payload: CreateDocumentPayload::Scaffold {
            name: "Off Hash Origin".to_string(),
            description: "Created on a node outside the hashed bucket".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    };
    let created = drive_retry(
        || CreateDocumentOperation::new(create_config.clone()),
        nodes[0].context.as_ref(),
        &document_id.to_bytes(),
    )
    .await?
    .record;

    // The stamped bucket is one the origin holds (chosen from its held set),
    // never a blind hash of the id, so the origin can always publish it.
    assert!(held.contains(&created.placement.shard));

    let mut holders = resolve_shard_holders(&config, &created.placement);
    sort_node_ids(&mut holders);
    assert!(holders.contains(&origin));
    wait_holder_set(&nodes, &holders, group_id, document_id, &holders, None).await?;

    shutdown_nodes(nodes).await;
    Ok(())
}

#[tokio::test]
async fn updates_apply_locally() -> Result<(), Box<dyn std::error::Error>> {
    let realm_id = RealmId([42u8; 32]);
    let (nodes, config) = build_realm_nodes(&realm_id, 3).await?;
    let group_id = Ulid::generate();
    let document_id = mint_local(
        &config,
        nodes[0].net.node_id(),
        realm_id,
        group_id,
        "datasets/propagation",
    );

    let create_config = CreateDocumentConfig {
        actor: Actor {
            node_id: nodes[0].net.node_id(),
            user_id: UserId::local(Ulid::generate(), realm_id),
            realm_id,
        },
        group_id,
        document_id,
        document_path: "datasets/propagation".to_string(),
        public: false,
        payload: CreateDocumentPayload::Scaffold {
            name: "Initial Dataset".to_string(),
            description: "Initial description".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    };
    let created = drive_retry(
        || CreateDocumentOperation::new(create_config.clone()),
        nodes[0].context.as_ref(),
        &document_id.to_bytes(),
    )
    .await?;

    // See creation_reaches_holders: the projection
    // count races the async drain, the logged event is the stable invariant.
    assert!(replay_event_log(nodes[0].context.as_ref()).await? <= 1);
    assert!(
        read_event_value(&nodes[0], document_id, created.record.last_event_id)
            .await?
            .is_some()
    );

    wait_metadata_state(
        &nodes,
        group_id,
        document_id,
        &created.record.graph_iri,
        3,
        "Initial Dataset",
    )
    .await?;

    let updated_jsonld = format!(
        r#"{{
  "@context": "https://w3id.org/ro/crate/1.2/context",
  "@graph": [
    {{
      "@id": "ro-crate-metadata.json",
      "@type": "CreativeWork",
      "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
      "about": {{"@id": "https://w3id.org/aruna/{document_id}"}}
    }},
    {{
      "@id": "https://w3id.org/aruna/{document_id}",
      "@type": "Dataset",
      "name": "Updated Dataset",
      "description": "Replicated update",
      "datePublished": "2026-02-01",
      "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}
    }}
  ]
}}"#
    );

    // The create's background drain may commit alongside; the write succeeds on a retry.
    let (first, jsonld) = (&nodes[0], &updated_jsonld);
    let updated = poll_until(CONFLICT_CAP, move || async move {
        let outcome = drive(
            UpdateDocumentOperation::new(UpdateDocumentConfig {
                actor: Actor {
                    node_id: first.net.node_id(),
                    user_id: UserId::local(Ulid::generate(), realm_id),
                    realm_id,
                },
                group_id,
                document_id,
                public: Some(true),
                mutation: UpdateDocumentMutation::ReplaceRoCrate {
                    jsonld: jsonld.clone(),
                },
                expected_revision: None,
            }),
            first.context.as_ref(),
        )
        .await;
        match outcome {
            Err(UpdateDocumentError::StorageError(StorageError::TransactionConflict)) => None,
            outcome => Some(outcome),
        }
    })
    .await;
    assert!(updated.ok_or("the update kept conflicting")??.public);

    wait_metadata_state(
        &nodes,
        group_id,
        document_id,
        &created.record.graph_iri,
        3,
        "Updated Dataset",
    )
    .await?;

    let deleted = poll_until(CONFLICT_CAP, move || async move {
        let outcome = drive(
            DeleteDocumentOperation::new(
                Actor {
                    node_id: first.net.node_id(),
                    user_id: UserId::local(Ulid::generate(), realm_id),
                    realm_id,
                },
                group_id,
                document_id,
            ),
            first.context.as_ref(),
        )
        .await;
        match outcome {
            Err(DeleteDocumentError::StorageError(StorageError::TransactionConflict)) => None,
            outcome => Some(outcome),
        }
    })
    .await;
    deleted.ok_or("the delete kept conflicting")??;

    wait_metadata_absence(&nodes, group_id, document_id, &created.record.graph_iri).await?;
    shutdown_nodes(nodes).await;
    Ok(())
}

#[tokio::test]
async fn history_passes_cap() -> Result<(), Box<dyn std::error::Error>> {
    // Bounds the whole test, setup and shutdown included, below the five minute test limit.
    tokio::time::timeout(Duration::from_secs(285), long_history())
        .await
        .map_err(|_| "the long history test exceeded its deadline")?
}

async fn long_history() -> Result<(), Box<dyn std::error::Error>> {
    let realm_id = RealmId([43u8; 32]);
    let (nodes, config) = build_realm_nodes(&realm_id, 3).await?;
    let group_id = Ulid::generate();
    let document_id = mint_local(
        &config,
        nodes[0].net.node_id(),
        realm_id,
        group_id,
        "datasets/long-history",
    );
    let actor = |node: &TestNode| Actor {
        node_id: node.net.node_id(),
        user_id: UserId::local(Ulid::from_parts(7, 7), realm_id),
        realm_id,
    };
    let create_config = CreateDocumentConfig {
        actor: actor(&nodes[0]),
        group_id,
        document_id,
        document_path: "datasets/long-history".to_string(),
        public: false,
        payload: CreateDocumentPayload::Scaffold {
            name: "Long history".to_string(),
            description: "More edits than one history window".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    };
    let created = drive_retry(
        || CreateDocumentOperation::new(create_config.clone()),
        nodes[0].context.as_ref(),
        &document_id.to_bytes(),
    )
    .await?;
    wait_metadata_state(
        &nodes,
        group_id,
        document_id,
        &created.record.graph_iri,
        3,
        "Long history",
    )
    .await?;
    let origins: Vec<&TestNode> = nodes
        .iter()
        .filter(|node| created.record.holder_node_ids.contains(&node.net.node_id()))
        .collect();
    // One origin writes more than its share of one window, so only a checkpoint keeps
    // the document writable. The other origins edit before and after that checkpoint.
    let writer = origins[0];
    let share = (aruna_core::metadata::EVENT_LIMIT as usize - 1) / origins.len();
    let edits = share + 76;
    let write = async |node: &TestNode, name: String| -> Result<(), Box<dyn std::error::Error>> {
        let jsonld = format!(
            r#"{{"@context":"https://w3id.org/ro/crate/1.2/context","@graph":[
{{"@id":"ro-crate-metadata.json","@type":"CreativeWork","conformsTo":{{"@id":"https://w3id.org/ro/crate/1.2"}},"about":{{"@id":"https://w3id.org/aruna/{document_id}"}}}},
{{"@id":"https://w3id.org/aruna/{document_id}","@type":"Dataset","name":"{name}","description":"Long history","datePublished":"2026-02-01","license":{{"@id":"https://creativecommons.org/licenses/by/4.0/"}}}}]}}"#
        );
        // A burst can outrun materialization; the window opens again once it catches up.
        let jsonld = &jsonld;
        let written = poll_until(CONFLICT_CAP, move || async move {
            let operation = UpdateDocumentOperation::new(UpdateDocumentConfig {
                actor: actor(node),
                group_id,
                document_id,
                public: Some(false),
                mutation: UpdateDocumentMutation::ReplaceRoCrate {
                    jsonld: jsonld.clone(),
                },
                expected_revision: None,
            });
            match drive(
                UpdateEntryOperation::new(
                    operation,
                    node.context
                        .as_ref()
                        .net_handle
                        .as_ref()
                        .map(|net| net.node_id()),
                ),
                node.context.as_ref(),
            )
            .await
            {
                Ok(_) => Some(Ok(())),
                // Backpressure and write conflicts are both answered by retrying.
                Err(
                    UpdateDocumentError::RawLimit
                    | UpdateDocumentError::StorageError(
                        aruna_core::errors::StorageError::TransactionConflict,
                    ),
                ) => None,
                Err(error) => Some(Err(error)),
            }
        })
        .await;
        Ok(written.ok_or("the write kept being refused")??)
    };
    let written = std::sync::atomic::AtomicUsize::new(0);
    let history = async {
        for edit in 0..edits {
            write(writer, format!("Edit {edit}")).await?;
            written.store(edit + 1, std::sync::atomic::Ordering::Relaxed);
            if edit == 0 || edit == share {
                for (index, other) in origins.iter().enumerate().skip(1) {
                    write(other, format!("Edit {edit} by {index}")).await?;
                }
            }
        }
        // Edits planned ahead of materialization are concurrent, so one more edit follows
        // once every node merged them all.
        let mut dots = Vec::new();
        for node in &origins {
            let event = node
                .context
                .storage_handle
                .send_storage_effect(StorageEffect::Read {
                    key_space: aruna_core::keyspaces::METADATA_ACTOR_KEYSPACE,
                    key: aruna_core::storage_entries::metadata_actor_key(document_id),
                    txn_id: None,
                })
                .await;
            let Event::Storage(StorageEvent::ReadResult {
                value: Some(bytes), ..
            }) = event
            else {
                return Err("metadata actor unreadable".into());
            };
            let own: aruna_core::metadata::MetadataActor = postcard::from_bytes(&bytes)?;
            dots.push((craqle::ActorId(own.actor), own.counter));
        }
        wait_for_convergence("edits did not reach every node", || async {
            let mut pending = 0;
            for node in &nodes {
                let snapshot = MetadataEffect::GraphSnapshot {
                    graph_iri: created.record.graph_iri.clone(),
                };
                let event = send_metadata_effect(&node.context, snapshot).await;
                let Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) = event
                else {
                    return Err("graph state unreadable".into());
                };
                pending += dots
                    .iter()
                    .filter(|(actor, counter)| snapshot.clock.0.get(actor) < Some(counter))
                    .count();
            }
            Ok::<_, Box<dyn std::error::Error>>(pending)
        })
        .await?;
        write(writer, "Final edit".to_string()).await?;
        wait_metadata_state(
            &nodes,
            group_id,
            document_id,
            &created.record.graph_iri,
            3,
            "Final edit",
        )
        .await
    };
    // Bounds a stalled history well inside the five minute test limit.
    tokio::time::timeout(Duration::from_secs(240), history)
        .await
        .map_err(|_| {
            let written = written.load(std::sync::atomic::Ordering::Relaxed);
            format!("history stalled after {written} of {edits} edits")
        })??;
    let checkpoints = nodes[0]
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: aruna_core::keyspaces::METADATA_CHECKPOINT_KEYSPACE,
            prefix: Some(aruna_core::storage_entries::event_log_prefix(document_id)),
            start: None,
            limit: 100,
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::IterResult { values, .. }) = checkpoints else {
        return Err("checkpoint rows unreadable".into());
    };
    assert!(!values.is_empty(), "no metadata checkpoint was written");
    shutdown_nodes(nodes).await;
    Ok(())
}

#[tokio::test]
async fn batch_projection_materializes() -> Result<(), Box<dyn std::error::Error>> {
    let realm_id = RealmId([43u8; 32]);
    let nodes = vec![spawn_replica(realm_id, true, true).await?];
    let config = install_realm_config(&nodes, &realm_id).await?;
    let node = &nodes[0];
    let group_id = Ulid::generate();
    let mut events = Vec::new();

    for index in 0..8u8 {
        let placement_seed = Ulid::generate();
        let now = unix_timestamp_millis().saturating_add(index.into());
        let document_path = format!("datasets/batch-{index}");
        let target = DocumentTarget::MetadataDocumentLifecycle {
            document_id: placement_seed,
        };
        let (strategy, _) = strategy_for_target(
            &config,
            &target,
            PlacementResolutionContext {
                group_id: Some(group_id),
                metadata_path: Some(document_path.as_str()),
            },
        )
        .expect("metadata strategy resolves");
        let placement = choose_origin_bucket(
            &config,
            strategy,
            node.net.node_id(),
            &subject_bytes(&target),
        )
        .expect("origin holds a bucket");
        let document_id = MetaResourceId::try_from(
            (1u128 << 60) | (u128::from(placement.shard) << 48) | u128::from(index + 1),
        )
        .unwrap()
        .as_ulid();
        let event_id = Ulid::generate();
        let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
        let record = MetadataRegistryRecord {
            realm_id,
            group_id,
            document_id,
            document_path: document_path.clone(),
            graph_iri,
            public: true,
            permission_path: MetadataRegistryRecord::permission_path_for(
                &realm_id,
                group_id,
                &document_path,
                document_id,
            ),
            placement,
            holder_node_ids: vec![node.net.node_id()],
            created_at_ms: now,
            updated_at_ms: now,
            establishing_event_id: event_id,
            last_event_id: event_id,
        };
        events.push(MetadataEventRecord {
            event_id,
            record,
            user_id: UserId::local(Ulid::generate(), realm_id),
            node_id: node.net.node_id(),
            payload: MetadataEventPayload::Scaffold {
                name: format!("Batch Dataset {index}"),
                description: "Projected from one metadata batch".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            },
            occurred_at_ms: now,
        });
    }

    let writes = events
        .iter()
        .map(create_event_entry)
        .collect::<Result<Vec<_>, _>>()?;
    match node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::BatchWriteResult { entries }) => {
            assert_eq!(entries.len(), events.len())
        }
        other => return Err(format!("unexpected metadata event batch write: {other:?}").into()),
    }

    let projected = project_create_events(
        node.context.as_ref(),
        events.clone(),
        Some(node.net.node_id()),
    )
    .await?;
    assert_eq!(projected, events.len());

    wait_batch_projection(node, group_id, &events).await?;
    shutdown_nodes(nodes).await;
    Ok(())
}

#[tokio::test]
async fn stale_create_loses() -> Result<(), Box<dyn std::error::Error>> {
    let realm_id = RealmId([44u8; 32]);
    let (nodes, realm_config) = build_realm_nodes(&realm_id, 2).await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let document_path = "datasets/reordered-delete";
    let event_id = Ulid::generate();
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    let lifecycle_target = DocumentTarget::MetadataDocumentLifecycle { document_id };
    let placement = aruna_core::placement::target_placement_ref(
        &realm_config,
        &lifecycle_target,
        Default::default(),
    );
    let record = MetadataRegistryRecord {
        realm_id,
        group_id,
        document_id,
        document_path: document_path.to_string(),
        graph_iri: graph_iri.clone(),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm_id,
            group_id,
            document_path,
            document_id,
        ),
        placement,
        holder_node_ids: vec![nodes[0].net.node_id(), nodes[1].net.node_id()],
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: event_id,
        last_event_id: event_id,
    };
    let create_event = MetadataEventRecord {
        event_id,
        record: record.clone(),
        user_id: UserId::local(Ulid::generate(), realm_id),
        node_id: nodes[0].net.node_id(),
        payload: MetadataEventPayload::Scaffold {
            name: "Reordered Delete".to_string(),
            description: "Stale create follows tombstone".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
        occurred_at_ms: 1,
    };
    let tombstone = GraphLifecycleRecord::deleted(graph_iri, realm_id, group_id, document_id, 2);
    let delete_event_id = Ulid::generate();
    let lifecycle = MetadataLifecycleRecord::Delete {
        event: MetadataDeleteRecord {
            event_id: delete_event_id,
            tombstone,
            deleted_after_id: event_id,
        },
    };
    // All records of this document ride the bucket stamped on the record, so one shard topic.
    assert_ne!(placement, PlacementRef::NIL);
    let shard_topic_of = |target: &DocumentTarget| target.sync_topic_id(realm_id, &placement);
    assert!(
        nodes[0]
            .net
            .sync_topic_exists(shard_topic_of(&lifecycle_target))?,
        "shard topic genesis unavailable on both nodes after install"
    );
    publish_to_peer(
        &nodes[0],
        delete_event_id,
        lifecycle_target.clone(),
        postcard::to_allocvec(&lifecycle)?,
        nodes[1].net.node_id(),
        placement,
    )
    .await?;
    nodes[1]
        .net
        .sync_topic_peers(
            shard_topic_of(&lifecycle_target),
            vec![nodes[0].net.node_id()],
        )
        .await?;
    let delete_result = reconcile_topics(
        nodes[1].context.as_ref(),
        vec![shard_topic_of(&lifecycle_target)],
    )
    .await?;
    assert_eq!(delete_result.metadata_create_events.len(), 0);

    let stale_target = DocumentTarget::MetadataCreateEvent {
        document_id,
        event_id,
    };
    publish_to_peer(
        &nodes[0],
        Ulid::generate(),
        stale_target.clone(),
        postcard::to_allocvec(&create_event)?,
        nodes[1].net.node_id(),
        placement,
    )
    .await?;
    nodes[1]
        .net
        .sync_topic_peers(shard_topic_of(&stale_target), vec![nodes[0].net.node_id()])
        .await?;
    let stale_result = reconcile_topics(
        nodes[1].context.as_ref(),
        vec![shard_topic_of(&stale_target)],
    )
    .await?;

    assert!(stale_result.metadata_create_events.is_empty());
    assert!(
        read_event_value(&nodes[1], document_id, event_id)
            .await?
            .is_none()
    );
    let fetched = drive(
        GetDocumentOperation::new(group_id, document_id),
        nodes[1].context.as_ref(),
    )
    .await;
    assert!(fetched.is_err());
    shutdown_nodes(nodes).await;
    Ok(())
}

async fn build_realm_nodes(
    realm_id: &RealmId,
    count: usize,
) -> Result<(Vec<TestNode>, RealmConfigDocument), Box<dyn std::error::Error>> {
    let mut nodes = Vec::with_capacity(count);
    for _ in 0..count {
        nodes.push(spawn_replica(*realm_id, true, true).await?);
    }
    let config = finish_realm_setup(&nodes, realm_id, &[]).await?;
    Ok((nodes, config))
}

// Fixed identities and per-node task-handler control.
async fn build_pinned_realm(
    realm_id: &RealmId,
    secret_seeds: &[u8],
    start_tasks: &[bool],
) -> Result<(Vec<TestNode>, RealmConfigDocument), Box<dyn std::error::Error>> {
    let mut nodes = Vec::with_capacity(secret_seeds.len());
    for (index, seed) in secret_seeds.iter().enumerate() {
        let secret = iroh::SecretKey::from_bytes(&[*seed; 32]);
        nodes.push(
            spawn_replica_with(*realm_id, Some(secret), true, true, start_tasks[index]).await?,
        );
    }
    let hand_driven: Vec<&TestNode> = nodes
        .iter()
        .zip(start_tasks)
        .filter(|(_, started)| !**started)
        .map(|(node, _)| node)
        .collect();
    let config = finish_realm_setup(&nodes, realm_id, &hand_driven).await?;
    Ok((nodes, config))
}

// A hand-driven node runs no presence timer, so the polls of its tests renew its realm presence,
// which expires after REALM_PRESENCE_TTL.
async fn renew_presence(node: Option<&TestNode>) {
    if let Some(node) = node {
        let _ = announce_once(node).await;
    }
}

/// Announces the realm presence of a hand-driven node once, without a refresh timer.
async fn announce_once(node: &TestNode) -> Result<(), Box<dyn std::error::Error>> {
    let config = AnnouncePresenceConfig {
        realm_id: *node.net.realm_id(),
        node_id: node.net.node_id(),
        schedule_refresh: false,
    };
    drive(
        AnnouncePresenceOperation::new(config),
        node.context.as_ref(),
    )
    .await?;
    Ok(())
}

async fn finish_realm_setup(
    nodes: &[TestNode],
    realm_id: &RealmId,
    hand_driven: &[&TestNode],
) -> Result<RealmConfigDocument, Box<dyn std::error::Error>> {
    mesh(nodes.iter().map(|node| &node.net)).await;

    for node in nodes {
        drive(
            AnnouncePresenceOperation::new(AnnouncePresenceConfig {
                realm_id: *realm_id,
                node_id: node.net.node_id(),
                schedule_refresh: true,
            }),
            node.context.as_ref(),
        )
        .await?;
    }

    // The wait may outlast the presence TTL, so each poll renews the hand-driven presence.
    let expected: HashSet<_> = nodes.iter().map(|node| node.net.node_id()).collect();
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "realm nodes did not converge",
        || async {
            for node in hand_driven {
                announce_once(node).await?;
            }
            let mut pending = 0;
            for node in nodes {
                match drive(GetNodesOperation::new(*realm_id), node.context.as_ref()).await {
                    Ok(realm_nodes) if realm_nodes == expected => {}
                    _ => pending += 1,
                }
            }
            Ok(pending)
        },
    )
    .await?;
    install_realm_config(nodes, realm_id).await
}

async fn install_realm_config(
    nodes: &[TestNode],
    realm_id: &RealmId,
) -> Result<RealmConfigDocument, Box<dyn std::error::Error>> {
    let mut config = RealmConfigDocument::default_for_realm(*realm_id, Vec::new());
    config.seed_default_placement();
    for (band, node) in nodes.iter().enumerate() {
        config.ensure_node(node.net.node_id(), RealmNodeKind::Management);
        config.seed_job_control(node.net.node_id(), band as u32);
    }

    for node in nodes {
        store_realm_config(&node.net, &node.context, *realm_id, &config).await?;
    }
    // Run startup reconciliation until no missing genesis schedules another pass.
    for _ in 0..3 {
        for node in nodes {
            aruna_runner::driver::drive(
                aruna_ops_identity::shard::restore::RestoreTopicsOperation::new(
                    node.net.node_id(),
                    *realm_id,
                ),
                &node.context,
            )
            .await
            .expect("shard topics restore");
        }
        let mut retry = false;
        for node in nodes {
            retry |= aruna_runner::driver::drive(aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation::new(*realm_id, node.net.node_id(), true), &node.context).await.unwrap_or_else(|_| aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome::storage_failure())
            .retry_scheduled;
        }
        if !retry {
            break;
        }
    }

    Ok(config)
}

async fn publish_to_peer(
    node: &TestNode,
    event_id: Ulid,
    target: DocumentTarget,
    bytes: Vec<u8>,
    peer: aruna_core::id::NodeId,
    placement: aruna_core::structs::placement::record::PlacementRef,
) -> Result<(), Box<dyn std::error::Error>> {
    match node
        .net
        .send_effect(Effect::Net(NetEffect::DocumentSync(
            DocumentEffect::PublishDocuments {
                documents: vec![DocumentSyncPublish::Upsert {
                    event_id,
                    target: target.clone(),
                    change: publish_change(node.net.node_id(), &target, &bytes, placement)?,
                    bytes,
                    allow_genesis: true,
                }],
                peers: vec![peer],
                expected: Vec::new(),
                rows: Vec::new(),
            },
        )))
        .await
    {
        Event::Net(NetEvent::DocumentSync(DocumentNetEvent::DocumentsPublished {
            targets,
            ..
        })) => {
            assert_eq!(targets, vec![target]);
            Ok(())
        }
        other => Err(format!("unexpected publish event: {other:?}").into()),
    }
}

fn publish_change(
    node_id: aruna_core::id::NodeId,
    target: &DocumentTarget,
    bytes: &[u8],
    placement: aruna_core::structs::placement::record::PlacementRef,
) -> Result<DocumentChange, Box<dyn std::error::Error>> {
    match target {
        DocumentTarget::MetadataDocumentLifecycle { document_id } => {
            let lifecycle: MetadataLifecycleRecord = postcard::from_bytes(bytes)?;
            if lifecycle.document_id() != *document_id {
                return Err("metadata document lifecycle target mismatch".into());
            }
            Ok(lifecycle_revision_change(&lifecycle, node_id, placement))
        }
        DocumentTarget::MetadataCreateEvent {
            document_id,
            event_id,
        } => {
            let record: MetadataEventRecord = postcard::from_bytes(bytes)?;
            if record.record.document_id != *document_id || record.event_id != *event_id {
                return Err("metadata create-event target mismatch".into());
            }
            Ok(DocumentChange {
                base: None,
                current: DocumentSyncRevision {
                    generation: record.record.updated_at_ms,
                    event_id: record.event_id,
                    actor: record.node_id,
                    updated_at_ms: record.occurred_at_ms,
                },
                kind: DocumentChangeKind::Upsert,
                placement,
            })
        }
        _ => Err("unsupported test publish target".into()),
    }
}

async fn read_event_value(
    node: &TestNode,
    document_id: Ulid,
    event_id: Ulid,
) -> Result<Option<aruna_core::types::Value>, Box<dyn std::error::Error>> {
    match node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::BatchRead {
            reads: logged_event_reads(document_id, event_id).to_vec(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::BatchReadResult { values }) => {
            let mut values = values.into_iter().map(|(_, value)| value);
            Ok(logged_event_value(event_id, &mut values))
        }
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(format!("unexpected event log read event: {other:?}").into()),
    }
}

async fn read_holder_set(
    node: &TestNode,
    group_id: Ulid,
    document_id: Ulid,
) -> Result<Option<(MetadataRegistryRecord, Vec<aruna_core::id::NodeId>)>, Box<dyn std::error::Error>>
{
    let key = metadata_registry_key(group_id, document_id);
    match node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::BatchRead {
            reads: vec![
                (METADATA_INDEX_KEYSPACE, key.clone()),
                (METADATA_HOLDERS_KEYSPACE, key),
            ],
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::BatchReadResult { values }) => {
            let [(_, registry), (_, holders)] = values.as_slice() else {
                return Err(
                    format!("unexpected metadata index read count: {}", values.len()).into(),
                );
            };
            match (registry, holders) {
                (Some(registry), Some(holders)) => Ok(Some((
                    postcard::from_bytes(registry)?,
                    postcard::from_bytes(holders)?,
                ))),
                (None, None) => Ok(None),
                _ => Err("metadata registry and holder indexes diverged".into()),
            }
        }
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(format!("unexpected metadata index read event: {other:?}").into()),
    }
}

async fn wait_event_value(
    node: &TestNode,
    document_id: Ulid,
    event_id: Ulid,
    renew: Option<&TestNode>,
) -> Result<aruna_core::types::Value, Box<dyn std::error::Error>> {
    let context = format!(
        "node={} never persisted metadata event {event_id} of document {document_id}",
        node.net.node_id()
    );
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(&context, || async {
        renew_presence(renew).await;
        Ok(usize::from(
            read_event_value(node, document_id, event_id)
                .await?
                .is_none(),
        ))
    })
    .await?;
    read_event_value(node, document_id, event_id)
        .await?
        .ok_or_else(|| context.into())
}

async fn wait_persisted_update(
    node: &TestNode,
    group_id: Ulid,
    document_id: Ulid,
    expected_event_id: Ulid,
    renew: Option<&TestNode>,
) -> Result<MetadataRegistryRecord, Box<dyn std::error::Error>> {
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        &format!("replacement did not converge to update {expected_event_id}"),
        || async {
            renew_presence(renew).await;
            Ok(match read_holder_set(node, group_id, document_id).await? {
                Some((registry, _)) if registry.last_event_id == expected_event_id => 0,
                _ => 1,
            })
        },
    )
    .await?;
    let (registry, _) = read_holder_set(node, group_id, document_id)
        .await?
        .filter(|(registry, _)| registry.last_event_id == expected_event_id)
        .ok_or_else(|| -> Box<dyn std::error::Error> {
            format!("replacement did not converge to update {expected_event_id}").into()
        })?;
    Ok(registry)
}

async fn wait_holder_set(
    nodes: &[TestNode],
    node_ids: &[aruna_core::id::NodeId],
    group_id: Ulid,
    document_id: Ulid,
    expected_holders: &[aruna_core::id::NodeId],
    renew: Option<&TestNode>,
) -> Result<(), Box<dyn std::error::Error>> {
    wait_for_convergence(
        &format!("metadata holder indexes did not converge to {expected_holders:?}"),
        || async {
            renew_presence(renew).await;
            let mut pending = 0;
            for node_id in node_ids {
                let node = nodes
                    .iter()
                    .find(|node| node.net.node_id() == *node_id)
                    .ok_or("holder fixture node missing")?;
                match read_holder_set(node, group_id, document_id).await? {
                    Some((registry, holders))
                        if same_holder_set(&registry.holder_node_ids, expected_holders)
                            && same_holder_set(&holders, expected_holders) => {}
                    _ => pending += 1,
                }
            }
            Ok(pending)
        },
    )
    .await
}

fn same_holder_set(left: &[aruna_core::id::NodeId], right: &[aruna_core::id::NodeId]) -> bool {
    left.len() == right.len()
        && left.iter().copied().collect::<HashSet<_>>()
            == right.iter().copied().collect::<HashSet<_>>()
}

async fn wait_metadata_convergence(
    nodes: &[TestNode],
    group_id: Ulid,
    document_id: Ulid,
    graph_iri: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    wait_metadata_state(
        nodes,
        group_id,
        document_id,
        graph_iri,
        nodes.len(),
        "Bootstrap Dataset",
    )
    .await
}

async fn wait_metadata_state(
    nodes: &[TestNode],
    group_id: Ulid,
    document_id: Ulid,
    graph_iri: &str,
    expected_holder_count: usize,
    expected_text: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let expected_holders = nodes
        .iter()
        .map(|node| node.net.node_id())
        .collect::<HashSet<_>>();
    wait_for_convergence("metadata state did not converge", || async {
        let mut pending = 0;
        for node in nodes {
            match drive(
                GetDocumentOperation::new(group_id, document_id),
                node.context.as_ref(),
            )
            .await
            {
                Ok(document)
                    if document.record.graph_iri == graph_iri
                        && document.record.holder_node_ids.len() == expected_holder_count
                        && document
                            .record
                            .holder_node_ids
                            .iter()
                            .copied()
                            .collect::<HashSet<_>>()
                            == expected_holders
                        && document.jsonld.contains(expected_text) => {}
                _ => pending += 1,
            }
        }
        Ok(pending)
    })
    .await
}

async fn wait_metadata_absence(
    nodes: &[TestNode],
    group_id: Ulid,
    document_id: Ulid,
    graph_iri: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    wait_for_convergence("metadata deletion did not converge", || async {
        let mut pending = 0;
        for node in nodes {
            let document_absent = drive(
                GetDocumentOperation::new(group_id, document_id),
                node.context.as_ref(),
            )
            .await
            .is_err();
            let export = export_rocrate_jsonld(&node.context, graph_iri.to_string());
            let graph_absent = export.await.is_err();
            if !(document_absent && graph_absent) {
                pending += 1;
            }
        }
        Ok(pending)
    })
    .await
}

async fn wait_batch_projection(
    node: &TestNode,
    group_id: Ulid,
    events: &[MetadataEventRecord],
) -> Result<(), Box<dyn std::error::Error>> {
    wait_for_convergence(
        "batched metadata projection did not materialize",
        || async {
            let mut pending = 0;
            for event in events {
                let document_id = event.record.document_id;
                let expected_name = match &event.payload {
                    MetadataEventPayload::Scaffold { name, .. } => name.as_str(),
                    _ => "",
                };
                match drive(
                    GetDocumentOperation::new(group_id, document_id),
                    node.context.as_ref(),
                )
                .await
                {
                    Ok(document)
                        if document.record.graph_iri == event.record.graph_iri
                            && document.record.holder_node_ids == vec![node.net.node_id()]
                            && document.jsonld.contains(expected_name) => {}
                    _ => pending += 1,
                }
            }
            Ok(pending)
        },
    )
    .await
}

async fn shutdown_nodes(nodes: Vec<TestNode>) {
    for node in nodes {
        node.net.shutdown().await;
    }
}
