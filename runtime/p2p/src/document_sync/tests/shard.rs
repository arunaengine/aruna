//! Tests shard placement fences, membership checks and replay backlog for mapping documents.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::{DocumentSyncService, FRAME_LEN_LIMIT, REPLAY_BATCH_LIMIT, node_to_peer};
use super::whole_commits::proxied;
use super::*;
use crate::document_sync::cursor::applied_cursor_value;
use crate::test_support::sync_options;
use ::irokle::oplog::Oplog;
use aruna_core::document::DocumentBatch;
use aruna_core::document::DocumentEvent;
use aruna_core::effects::StorageEffect;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
use byteview::ByteView;
use std::collections::BTreeSet;
use std::sync::Arc;

/// Only a correctly placed, structurally consistent, publisher-bound mapping
/// reaches the mapping row or the shard manifest: a holder of one shard may not
/// stamp a document that decodes to another, even when both share this holder.
#[tokio::test]
async fn pid_placement_fence() {
    use aruna_core::keyspaces::{ID_MAPPING_KEYSPACE, SHARD_MANIFEST_KEYSPACE};
    use aruna_core::storage_entries::shard_manifest_key;
    use aruna_core::structs::persistent_id::PersistentIdRevision;

    let (_storage_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([76; 32]);
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(76).await,
        storage.clone(),
        &[],
        sync_options(),
        realm_id,
    )
    .expect("document sync service opens");
    let local_node = service.local_node_id().expect("local node id");
    let minted_by = UserId::local(Ulid::from_parts(3_100, 1), realm_id);
    let actor = test_actor(76, minted_by, realm_id);
    assert_eq!(actor.node_id, local_node);

    let strategy_id = Ulid::from_parts(3_101, 1);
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
    config.strategies.push(PlacementStrategy {
        strategy_id,
        name: "placed".to_string(),
        replica_count: Some(1),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 64,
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

    let document = |bucket: u16, seed: u64| {
        MetaResourceId::from_parts(seed, handle, BucketId::new(bucket).unwrap(), 1)
            .unwrap()
            .as_ulid()
    };
    let placed = |shard: u32| PlacementRef { strategy_id, shard };
    let mapping = |document_id, actor, seed: u64| {
        let revision = PersistentIdRevision {
            event_id: Ulid::from_parts(seed, 1),
            actor,
            occurred_at_ms: 100 + seed,
        };
        let mut mapping = PersistentIdMapping::requested(
            document_id,
            false,
            minted_by,
            JobId::from_bytes([7; 16]),
            true,
            "/documents/test".to_string(),
            revision,
        );
        assert!(mapping.activate(minted_by, revision));
        mapping
    };

    let valid_document = document(4, 3_110);
    let forged_document = document(4, 3_111);
    let uncanonical_document = document(6, 3_112);
    let forged_actor_document = document(6, 3_113);
    let mut valid = mapping(valid_document, local_node, 3_120);
    let doi = aruna_core::structs::secondary_id::SecondaryIdentifier::new(
        aruna_core::structs::secondary_id::SecondaryIdKind::Doi,
        "10.5281/zenodo.3120",
        None,
        aruna_core::structs::secondary_id::IdentifierOrigin::Published,
    )
    .unwrap();
    valid.secondary_identifiers.insert(doi.clone());
    let forged = mapping(forged_document, local_node, 3_121);
    let mut uncanonical = mapping(uncanonical_document, local_node, 3_122);
    uncanonical.pid = "https://w3id.org/aruna/not-this-document".to_string();
    let forged_actor = mapping(forged_actor_document, node(77), 3_123);

    let valid_topic = persistent_id_target(valid_document).sync_topic_id(realm_id, &placed(4));
    let forged_topic = persistent_id_target(forged_document).sync_topic_id(realm_id, &placed(9));
    let other_topic =
        persistent_id_target(uncanonical_document).sync_topic_id(realm_id, &placed(6));
    service
        .ensure_sync_topics(&[valid_topic, forged_topic, other_topic], Vec::new())
        .expect("mapping shard topic genesis");

    let publish =
        |mapping: &PersistentIdMapping, placement, event_id: u64| DocumentSyncPublish::Upsert {
            event_id: Ulid::from_parts(event_id, 1),
            target: persistent_id_target(mapping.target),
            bytes: mapping.to_bytes().expect("mapping serializes"),
            change: persistent_id_change(mapping, placement),
            allow_genesis: true,
        };
    let published = service
        .publish_documents(
            vec![
                publish(&valid, placed(4), 3_130),
                publish(&forged, placed(9), 3_131),
                publish(&uncanonical, placed(6), 3_132),
                publish(&forged_actor, placed(6), 3_133),
            ],
            Vec::new(),
        )
        .await;
    assert!(
        matches!(published, DocumentNetEvent::DocumentsPublished { .. }),
        "mapping publish failed: {published:?}"
    );

    for topic_id in [valid_topic, forged_topic, other_topic] {
        reset_test_cursor(&service, topic_id).await;
    }
    let applied = service
        .reconcile_document_topics([valid_topic, forged_topic, other_topic])
        .await
        .expect("forged mappings are quarantined");

    assert_eq!(
        applied.targets,
        vec![persistent_id_target(valid_document)],
        "only the valid mapping applies"
    );
    assert!(
        read_storage_value(
            &storage,
            ID_MAPPING_KEYSPACE,
            ByteView::from(persistent_id_key(valid_document)),
        )
        .await
        .is_some()
    );
    assert!(
        read_storage_value(
            &storage,
            SHARD_MANIFEST_KEYSPACE,
            shard_manifest_key(&placed(4), &persistent_id_target(valid_document)),
        )
        .await
        .is_some()
    );
    assert_eq!(
        read_storage_value(
            &storage,
            aruna_core::keyspaces::SECONDARY_ID_KEYSPACE,
            ByteView::from(doi.index_key(valid_document)),
        )
        .await
        .as_deref(),
        Some(valid_document.to_bytes().as_slice()),
        "a replicated mapping indexes its identifiers in the same batch"
    );
    for (document_id, placement) in [
        (forged_document, placed(9)),
        (uncanonical_document, placed(6)),
        (forged_actor_document, placed(6)),
    ] {
        assert!(
            read_storage_value(
                &storage,
                ID_MAPPING_KEYSPACE,
                ByteView::from(persistent_id_key(document_id)),
            )
            .await
            .is_none(),
            "rejected mapping {document_id} reached storage"
        );
        assert!(
            read_storage_value(
                &storage,
                SHARD_MANIFEST_KEYSPACE,
                shard_manifest_key(&placement, &persistent_id_target(document_id)),
            )
            .await
            .is_none(),
            "rejected mapping {document_id} reached the shard manifest"
        );
    }

    let records = quarantine_rows(&storage).await;
    assert_eq!(records.len(), 3, "{records:?}");
    assert_eq!(
        quarantined_reason(&records, Ulid::from_parts(3_131, 1)),
        "persistent id mapping has a mismatched placement configuration"
    );
    assert_eq!(
        quarantined_reason(&records, Ulid::from_parts(3_132, 1)),
        "invalid persistent id mapping: mapping pid \
         `https://w3id.org/aruna/not-this-document` is not canonical"
    );
    assert_eq!(
        quarantined_reason(&records, Ulid::from_parts(3_133, 1)),
        "persistent id mapping revision actor is not its publisher"
    );
    for topic_id in [valid_topic, forged_topic, other_topic] {
        assert!(cursor_advanced(&service, topic_id).await);
    }

    service.shutdown().await;
}

#[tokio::test]
async fn capacity_holds_cursor() {
    let (_storage_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([73u8; 32]);
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(73).await,
        storage.clone(),
        &[],
        sync_options(),
        realm_id,
    )
    .expect("document sync service opens");
    let local_node = service.local_node_id().expect("local node id");

    let target = DocumentTarget::NodeInfo {
        realm_id,
        node_id: local_node,
    };
    let topic_id = target.sync_topic_id(realm_id, &PlacementRef::NIL);
    let published = service
        .publish_documents(
            vec![DocumentSyncPublish::Upsert {
                event_id: Ulid::generate(),
                target: target.clone(),
                bytes: node_info_bytes(node(74), 5),
                change: DocumentChange {
                    base: None,
                    current: DocumentSyncRevision {
                        generation: 1,
                        event_id: Ulid::generate(),
                        actor: local_node,
                        updated_at_ms: 1,
                    },
                    kind: DocumentChangeKind::Upsert,
                    placement: PlacementRef::NIL,
                },
                allow_genesis: true,
            }],
            Vec::new(),
        )
        .await;
    assert!(matches!(
        published,
        DocumentNetEvent::DocumentsPublished { .. }
    ));

    // A full store fails the write closed: no evidence, no cursor movement.
    let full = SyncQuarantineUsage {
        records: QUARANTINE_MAX_RECORDS,
        bytes: 0,
    };
    write_usage(&storage, full).await;
    reset_test_cursor(&service, topic_id).await;
    service
        .reconcile_document_topics([topic_id])
        .await
        .expect("a full quarantine store is not a reconcile failure");
    assert!(quarantine_rows(&storage).await.is_empty());
    assert_eq!(quarantine_usage(&storage).await, full);
    assert!(!cursor_advanced(&service, topic_id).await);

    // Reclaimed capacity lets the redelivered event persist and advance.
    write_usage(&storage, SyncQuarantineUsage::default()).await;
    service
        .reconcile_document_topics([topic_id])
        .await
        .expect("the redelivered event is quarantined");
    assert_eq!(quarantine_rows(&storage).await.len(), 1);
    assert_eq!(quarantine_usage(&storage).await.records, 1);
    assert!(cursor_advanced(&service, topic_id).await);

    service.shutdown().await;
}

#[tokio::test]
async fn shard_membership_exact() {
    let (_dir, storage) = test_storage();
    let realm_id = restart_realm();
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(80).await,
        storage,
        &[node(81), node(82)],
        sync_options(),
        realm_id,
    )
    .expect("document sync service opens");
    let local_node = service.local_node_id().expect("local node id");
    let current_node = node(81);
    let stale_node = node(82);
    let shard_topic = restart_topic();
    let shared_topic =
        DocumentTarget::RealmConfig { realm_id }.sync_topic_id(realm_id, &PlacementRef::NIL);

    service
        .ensure_sync_topics(&[shard_topic], vec![current_node, stale_node])
        .expect("shard topic exists");
    service
        .ensure_sync_topics(&[shared_topic], vec![stale_node])
        .expect("shared topic exists");

    service
        .reconcile_shard_membership(
            &[shard_topic],
            vec![local_node, current_node],
            vec![local_node, current_node],
            &BTreeSet::new(),
            &BTreeSet::new(),
        )
        .await
        .expect("shard membership reconciles");

    let shard_state = service
        .node()
        .storage()
        .topic_state(&shard_topic)
        .expect("shard state reads")
        .expect("shard state exists");
    assert!(shard_state.members.contains(&node_to_peer(&local_node)));
    assert!(shard_state.members.contains(&node_to_peer(&current_node)));
    assert!(!shard_state.members.contains(&node_to_peer(&stale_node)));

    let shared_state = service
        .node()
        .storage()
        .topic_state(&shared_topic)
        .expect("shared state reads")
        .expect("shared state exists");
    assert!(
        shared_state.members.contains(&node_to_peer(&stale_node)),
        "exact shard reconciliation must not alter shared topics"
    );
    assert!(
        service
            .default_peers
            .read()
            .contains(&node_to_peer(&stale_node)),
        "former shard holders remain available as default network peers"
    );

    service.shutdown().await;
}

fn info_change(node_id: NodeId, event_id: Ulid) -> DocumentChange {
    DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id,
            actor: node_id,
            updated_at_ms: 1,
        },
        kind: DocumentChangeKind::Upsert,
        placement: PlacementRef::NIL,
    }
}

/// Appends the info of the node with seed 87 to `topic_id`, signed by it as a received event is.
fn remote_info(
    service: &DocumentSyncService,
    topic_id: ::irokle::TopicId,
) -> (DocumentTarget, ::irokle::Op) {
    use ::irokle::{Ed25519Signer, Signer as _};
    let (realm_id, node_id) = (service.realm_id, node(87));
    let event_id = Ulid::from_parts(1_727_000_000_000, 1);
    let target = DocumentTarget::NodeInfo { realm_id, node_id };
    let event = DocumentEvent::Upsert {
        event_id,
        target: target.clone(),
        bytes: node_info_bytes(node_id, 1),
        change: info_change(node_id, event_id),
    };
    let signer = Ed25519Signer::from_bytes(&[87; 32]);
    let op = Oplog::with_storage(service.node().storage().clone())
        .create_event_op(
            topic_id,
            ::irokle::actor_id_for(topic_id, signer.peer_id()),
            DocumentBatch::single(&event),
            &signer,
        )
        .expect("remote event appends");
    (target, op)
}

/// The info of this node as its publish number `seed`.
fn own_info(service: &DocumentSyncService, seed: u128) -> DocumentSyncPublish {
    let node_id = service.local_node_id().expect("local node");
    let event_id = Ulid::from_parts(1_727_000_000_000, seed);
    DocumentSyncPublish::Upsert {
        event_id,
        target: DocumentTarget::NodeInfo {
            realm_id: service.realm_id,
            node_id,
        },
        bytes: node_info_bytes(node_id, 1),
        change: info_change(node_id, event_id),
        allow_genesis: true,
    }
}

/// This node publishes to the topic of a pass right before each commit of that pass. The pass still
/// commits with its first try, or a busy node would never apply what it received.
#[tokio::test]
async fn publish_spares_pass() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let (_dir, real) = test_storage();
    let (realm_id, node_id) = (restart_realm(), node(87));
    let topic_id =
        DocumentTarget::NodeInfo { realm_id, node_id }.sync_topic_id(realm_id, &PlacementRef::NIL);
    let tries = Arc::new(AtomicU64::new(0));
    let passes = Arc::new(std::sync::Mutex::new(BTreeSet::new()));
    let publisher = Arc::new(std::sync::OnceLock::<DocumentSyncService>::new());
    let (seen, opened) = (tries.clone(), publisher.clone());
    let storage = proxied(&real, move |real, effect| {
        // The pass reads the cursor in the transaction that moves it. A publish may read it too,
        // but always together with the realm config.
        if let StorageEffect::BatchRead {
            reads,
            txn_id: Some(txn_id),
        } = &effect
            && reads.contains(&(APPLIED_OPS_KEYSPACE, topic_cursor_key(topic_id)))
            && !reads
                .iter()
                .any(|(space, _)| *space == REALM_CONFIG_KEYSPACE)
        {
            passes.lock().unwrap().insert(*txn_id);
        }
        let of_pass = matches!(&effect, StorageEffect::CommitTransaction { txn_id }
            if passes.lock().unwrap().contains(txn_id));
        let (seen, opened) = (seen.clone(), opened.clone());
        async move {
            if of_pass {
                let number = seen.fetch_add(1, Ordering::SeqCst);
                let service = opened.get().expect("the service is open");
                let own = own_info(service, 100 + u128::from(number));
                let event = service.publish_documents(vec![own], Vec::new()).await;
                assert!(
                    matches!(event, DocumentNetEvent::DocumentsPublished { .. }),
                    "{event:?}"
                );
            }
            real.send_storage_effect(effect).await
        }
    });
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(86).await,
        storage,
        &[],
        sync_options(),
        realm_id,
    )
    .expect("document sync service opens");
    assert!(publisher.set(service.clone()).is_ok());
    service
        .ensure_sync_topics(&[topic_id], vec![node_id])
        .expect("topic exists");
    let first = service.publish_documents(vec![own_info(&service, 2)], Vec::new());
    assert!(matches!(
        first.await,
        DocumentNetEvent::DocumentsPublished { .. }
    ));
    let (remote_target, _) = remote_info(&service, topic_id);
    let pass = service.reconcile_document_topics([topic_id]).await;
    let pass = pass.expect("no publish voids the pass");
    assert_eq!(pass.targets, [remote_target]);
    assert_eq!(tries.load(Ordering::SeqCst), 1, "the pass had to try again");
    assert!(cursor_advanced(&service, topic_id).await);
    service.shutdown().await;
}

/// Earlier versions kept the own position in the cursor and none in the mark. The node reads it
/// there, and own events that neither row holds wait for a pass, also after another publish.
#[tokio::test]
async fn old_rows_read() {
    let (_dir, storage) = test_storage();
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(88).await,
        storage,
        &[],
        sync_options(),
        restart_realm(),
    )
    .expect("document sync service opens");
    let own = own_info(&service, 1);
    let topic_id = own
        .target()
        .sync_topic_id(service.realm_id, &PlacementRef::NIL);
    let publish = async |seed| {
        let own = own_info(&service, seed);
        let event = service.publish_documents(vec![own], Vec::new()).await;
        assert!(
            matches!(event, DocumentNetEvent::DocumentsPublished { .. }),
            "{event:?}"
        );
    };
    let shorten_mark = || {
        let mark = service.published.get(topic_id.as_bytes()).unwrap();
        let mark = mark.expect("the publish left a mark");
        let old = &mark[..40];
        service.published.insert(topic_id.as_bytes(), old).unwrap();
    };
    publish(1).await;
    let clock = service.applied_test_clock(topic_id).await;
    let genesis = service.topic_genesis(topic_id).unwrap().expect("a topic");
    let cursor = applied_cursor_value(service.node().storage(), topic_id, genesis, &clock);
    let write = service.storage_write(
        APPLIED_OPS_KEYSPACE,
        topic_cursor_key(topic_id),
        cursor.unwrap(),
    );
    write.await.expect("the cursor is stored");
    shorten_mark();
    assert!(cursor_advanced(&service, topic_id).await);
    let pass = service.reconcile_document_topics([topic_id]).await.unwrap();
    assert!(pass.targets.is_empty(), "{:?}", pass.targets);
    publish(2).await;
    assert!(cursor_advanced(&service, topic_id).await);

    reset_test_cursor(&service, topic_id).await;
    publish(3).await;
    shorten_mark();
    publish(4).await;
    assert!(!cursor_advanced(&service, topic_id).await);
    let pass = service.reconcile_document_topics([topic_id]).await.unwrap();
    assert_eq!(pass.targets, vec![own.target().clone(); 4]);
    assert!(cursor_advanced(&service, topic_id).await);
    service.shutdown().await;
}

/// Events published while a reconcile runs count as applied with their own commit. The reconcile
/// neither applies them again nor takes that back, whatever it had read before.
#[tokio::test]
async fn reconcile_keeps_publish() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let (_dir, real) = test_storage();
    let realm_id = restart_realm();
    let remote_node = node(87);
    let topic_id = DocumentTarget::NodeInfo {
        realm_id,
        node_id: remote_node,
    }
    .sync_topic_id(realm_id, &PlacementRef::NIL);
    // The proxy forwards every effect to the real store and holds the reply of each armed read of
    // the cursor until the test releases it.
    let (proxy, receivers) = real.proxy_channels();
    drop(receivers.bulk);
    let armed = Arc::new(AtomicBool::new(false));
    let (held, mut holding) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn({
        let (armed, real) = (armed.clone(), real.clone());
        move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("proxy runtime builds");
            while let Ok((effect, response, _span, _queued, in_flight)) =
                receivers.foreground.recv()
            {
                let cursor = (APPLIED_OPS_KEYSPACE, topic_cursor_key(topic_id));
                let reads = match &effect {
                    StorageEffect::Read { key_space, key, .. } => {
                        (*key_space, key.clone()) == cursor
                    }
                    StorageEffect::BatchRead {
                        reads,
                        txn_id: None,
                    } => reads.contains(&cursor),
                    _ => false,
                };
                let gated = reads && armed.swap(false, Ordering::AcqRel);
                let Event::Storage(event) = runtime.block_on(real.send_storage_effect(effect))
                else {
                    unreachable!("the storage proxy only forwards storage effects");
                };
                if !gated {
                    let _ = response.send(event);
                    continue;
                }
                let (release, released) = std::sync::mpsc::channel::<()>();
                let _ = held.send(release);
                // Later effects keep flowing while this reply waits for its release.
                std::thread::spawn(move || {
                    let _ = released.recv();
                    let _ = response.send(event);
                    drop(in_flight);
                });
            }
        }
    });

    let service = DocumentSyncService::open_with_policy(
        test_endpoint(86).await,
        proxy,
        &[],
        sync_options(),
        realm_id,
    )
    .expect("document sync service opens");
    let local_node = service.local_node_id().expect("local node");
    service
        .ensure_sync_topics(&[topic_id], vec![remote_node])
        .expect("topic exists");
    let (remote_target, remote_op) = remote_info(&service, topic_id);
    let remote_actor = remote_op.signed.body.actor_id;
    let publish = async |seed| {
        let event = service
            .publish_documents(vec![own_info(&service, seed)], Vec::new())
            .await;
        assert!(
            matches!(event, DocumentNetEvent::DocumentsPublished { .. }),
            "a publish never waits for a reconcile: {event:?}"
        );
    };

    armed.store(true, Ordering::Release);
    let reconcile = tokio::spawn({
        let service = service.clone();
        async move { service.reconcile_document_topics([topic_id]).await }
    });
    let release = holding.recv().await.expect("the pass reads its cursor");
    publish(2).await;
    publish(3).await;
    release.send(()).expect("the proxy holds the read");
    let result = reconcile.await.expect("reconcile task ends");
    let targets = result.expect("reconcile succeeds").targets;
    assert_eq!(targets, [remote_target], "own events were applied again");

    let cursor = service.applied_test_clock(topic_id).await;
    let local_actor = ::irokle::actor_id_for(topic_id, node_to_peer(&local_node));
    let own_tip = service.node().storage().actor_tip(&topic_id, &local_actor);
    let (own_seq, _) = own_tip.expect("own tip reads").expect("own events exist");
    assert_eq!(cursor.get(&local_actor), own_seq);
    assert_eq!(cursor.get(&remote_actor), remote_op.signed.body.actor_seq);
    service.shutdown().await;
}

/// A cancelled reconcile keeps the reconcile lock until its queued control writes
/// end, so a newer reconcile cannot run before them and be overwritten.
#[test]
fn reconcile_survives_cancel() {
    // One blocking thread, held by the test, keeps the reconcile's writes queued. One
    // runtime thread keeps the lock probe from racing the reconcile for the lock.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("runtime builds");
    runtime.block_on(async {
        let (_dir, storage) = test_storage();
        let realm_id = restart_realm();
        let service = DocumentSyncService::open_with_policy(
            test_endpoint(83).await,
            storage,
            &[node(84), node(85)],
            sync_options(),
            realm_id,
        )
        .expect("document sync service opens");
        let local_node = service.local_node_id().expect("local node id");
        let (current_node, stale_node) = (node(84), node(85));
        let shard_topic = restart_topic();
        service
            .ensure_sync_topics(&[shard_topic], vec![current_node, stale_node])
            .expect("shard topic exists");

        let (release, held) = std::sync::mpsc::channel::<()>();
        let (occupied, ready) = tokio::sync::oneshot::channel();
        let occupier = tokio::task::spawn_blocking(move || {
            occupied
                .send(())
                .expect("test waits for the blocking thread");
            let _ = held.recv();
        });
        ready.await.expect("blocking thread occupied");
        let reconcile = tokio::spawn({
            let service = service.clone();
            async move {
                let members = vec![local_node, current_node];
                service
                    .reconcile_shard_membership(
                        &[shard_topic],
                        members.clone(),
                        members,
                        &BTreeSet::new(),
                        &BTreeSet::new(),
                    )
                    .await
            }
        });
        while service.reconcile_lock.try_lock().is_ok() {
            tokio::task::yield_now().await;
        }
        reconcile.abort();
        assert!(
            reconcile
                .await
                .expect_err("reconcile cancelled")
                .is_cancelled()
        );
        assert!(
            service.reconcile_lock.try_lock().is_err(),
            "a cancelled reconcile released its lock before its writes ran"
        );

        release.send(()).expect("blocking thread waits");
        occupier.await.expect("blocking thread ends");
        drop(service.reconcile_lock.lock().await);
        let state = service
            .node()
            .storage()
            .topic_state(&shard_topic)
            .expect("shard state reads")
            .expect("shard state exists");
        assert!(!state.members.contains(&node_to_peer(&stale_node)));
        service.shutdown().await;
    });
}

#[tokio::test]
async fn covered_dependency_retained() {
    use ::irokle::{Ed25519Signer, Signer as _};

    let root = tempfile::tempdir().expect("temp dir");
    let service = open_restart_service(root.path(), "causal-cursor-storage").await;
    let local_node = service.local_node_id().expect("local node id");
    let remote_node = node(88);
    let topic_id = restart_topic();
    service
        .ensure_sync_topics(&[topic_id], vec![remote_node])
        .expect("shard topic exists");
    let oplog = Oplog::with_storage(service.node().storage().clone());
    let remote_signer = Ed25519Signer::from_bytes(&[88; 32]);
    let remote_event_id = Ulid::from_parts(1_727_000_000_000, 43);
    let local_event_id = Ulid::from_parts(1_727_000_000_000, 44);
    let change = |event_id, actor| DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id,
            actor,
            updated_at_ms: 1_727_000_000_101,
        },
        kind: DocumentChangeKind::Upsert,
        placement: restart_placement(),
    };
    let publish = |event_id, actor| DocumentEvent::Upsert {
        event_id,
        target: restart_target(),
        bytes: restart_payload(),
        change: change(event_id, actor),
    };
    let remote_actor = ::irokle::actor_id_for(topic_id, remote_signer.peer_id());
    oplog
        .create_event_op(
            topic_id,
            remote_actor,
            DocumentBatch::single(&publish(remote_event_id, remote_node)),
            &remote_signer,
        )
        .expect("remote event publishes");
    let local_op = oplog
        .create_event_op(
            topic_id,
            ::irokle::actor_id_for(topic_id, node_to_peer(&local_node)),
            DocumentBatch::single(&publish(local_event_id, local_node)),
            service.node().signer(),
        )
        .expect("local event publishes above remote head");
    let mut cursor = ::irokle::ActorClock::default();
    cursor.observe(
        local_op.signed.body.actor_id,
        local_op.signed.body.actor_seq,
    );

    let events = service
        .document_events_after(topic_id, &cursor)
        .expect("unapplied document events read");
    let event_ids = events
        .into_iter()
        .filter_map(|(event, _, _)| match event {
            DocumentEvent::Upsert { event_id, .. } => Some(event_id),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(event_ids, vec![remote_event_id]);

    service.shutdown().await;
}

#[tokio::test]
async fn replay_backlog() {
    let root = tempfile::tempdir().expect("temp dir");
    let service = open_restart_service(root.path(), "replay-batch-storage").await;
    let topic_id = restart_topic();
    let target = restart_target();
    service
        .ensure_sync_topics(&[topic_id], Vec::new())
        .expect("shard topic exists");

    let documents = (0..(REPLAY_BATCH_LIMIT + 1))
        .map(|index| {
            let event_id = Ulid::from_parts(1_800_000_000_000 + index as u64, 1);
            DocumentSyncPublish::Upsert {
                event_id,
                target: target.clone(),
                bytes: restart_payload(),
                change: DocumentChange {
                    base: None,
                    current: DocumentSyncRevision {
                        generation: 1,
                        event_id,
                        actor: service.local_node_id().expect("local node id"),
                        updated_at_ms: 1_800_000_000_000 + index as u64,
                    },
                    kind: DocumentChangeKind::Upsert,
                    placement: restart_placement(),
                },
                allow_genesis: false,
            }
        })
        .collect::<Vec<_>>();
    assert!(matches!(
        service.publish_documents(documents, Vec::new()).await,
        DocumentNetEvent::DocumentsPublished { .. }
    ));

    let cursor = ::irokle::ActorClock::default();
    service
        .storage_write(
            APPLIED_OPS_KEYSPACE,
            topic_cursor_key(topic_id),
            postcard::to_allocvec(&cursor)
                .expect("cursor serializes")
                .into(),
        )
        .await
        .expect("cursor resets");

    let first = service
        .document_event_batch(topic_id, &cursor, FRAME_LEN_LIMIT)
        .expect("first replay batch");
    assert_eq!(
        first.events.len(),
        REPLAY_BATCH_LIMIT / 2,
        "genesis takes one replay slot, so the second full event does not fit"
    );
    let actor = ::irokle::actor_id_for(topic_id, service.node().peer_id());
    assert_eq!(first.cursor.get(&actor), 2);
    let topic_clock = service
        .node()
        .storage()
        .actor_clock(&topic_id)
        .expect("topic clock");
    assert!(first.more && !first.cursor.dominates(&topic_clock));

    // An interrupted run before the cursor write retries the same batch.
    let retry = service
        .document_event_batch(topic_id, &cursor, FRAME_LEN_LIMIT)
        .expect("retry replay batch");
    assert_eq!(retry.cursor, first.cursor);
    let remaining = service
        .document_event_batch(topic_id, &first.cursor, FRAME_LEN_LIMIT)
        .expect("remaining replay batch");
    assert!(!remaining.more && remaining.cursor.dominates(&topic_clock));

    let byte_first = service
        .document_event_batch(topic_id, &cursor, 0)
        .expect("single operation byte batch");
    assert_eq!(byte_first.cursor.get(&actor), 1);
    let byte_second = service
        .document_event_batch(topic_id, &byte_first.cursor, 0)
        .expect("second operation byte batch");
    assert_eq!(byte_second.cursor.get(&actor), 2);
    assert!(!byte_second.cursor.dominates(&topic_clock));

    service.shutdown().await;
}

#[tokio::test]
async fn stale_publisher_rejected() {
    let (_receiver_dir, receiver_storage) = test_storage();
    let (_publisher_dir, publisher_storage) = test_storage();
    let realm_id = restart_realm();
    let receiver = DocumentSyncService::open_with_policy(
        test_endpoint(83).await,
        receiver_storage.clone(),
        &[],
        sync_options(),
        realm_id,
    )
    .expect("receiver opens");
    let publisher = DocumentSyncService::open_with_policy(
        test_endpoint(84).await,
        publisher_storage,
        &[],
        sync_options(),
        realm_id,
    )
    .expect("publisher opens");
    let receiver_node = receiver.local_node_id().expect("receiver node id");
    let publisher_node = publisher.local_node_id().expect("publisher node id");
    let topic_id = restart_topic();

    receiver
        .ensure_sync_topics(&[topic_id], vec![publisher_node])
        .expect("receiver creates shard topic");
    let receiver_ops = ::irokle::oplog::topological(receiver.node().storage(), &topic_id)
        .expect("receiver history reads");
    publisher
        .node()
        .receive_sync_data_from_evicting(
            node_to_peer(&receiver_node),
            SyncData {
                topic_id,
                ops: receiver_ops,
            },
        )
        .expect("publisher adopts shard genesis");

    let published = publisher
        .publish_documents(
            vec![DocumentSyncPublish::Upsert {
                event_id: restart_event_id(),
                target: restart_target(),
                bytes: restart_payload(),
                change: revision_change(),
                allow_genesis: false,
            }],
            vec![receiver_node],
        )
        .await;
    assert!(matches!(
        published,
        DocumentNetEvent::DocumentsPublished { .. }
    ));
    let publisher_ops = ::irokle::oplog::topological(publisher.node().storage(), &topic_id)
        .expect("publisher history reads");
    receiver
        .reconcile_shard_membership(
            &[topic_id],
            vec![receiver_node],
            vec![receiver_node],
            &BTreeSet::new(),
            &BTreeSet::from([topic_id]),
        )
        .await
        .expect("former holder is removed");
    receiver
        .node()
        .receive_sync_data_from_evicting(
            node_to_peer(&publisher_node),
            SyncData {
                topic_id,
                ops: publisher_ops,
            },
        )
        .expect("receiver admits the publisher's pre-removal causal history");
    let result = receiver
        .reconcile_document_topics([topic_id])
        .await
        .expect("stale publisher event is skipped");
    assert!(
        result.targets.is_empty(),
        "a former holder's shard event must not apply"
    );
    assert!(
        read_storage_value(
            &receiver_storage,
            restart_target().storage_keyspace(),
            restart_target().storage_key(),
        )
        .await
        .is_none(),
        "rejected event must not mutate document storage"
    );

    let cursor = read_test_cursor(&receiver_storage, topic_id)
        .await
        .expect("cursor persisted");
    let topic_clock = receiver
        .node()
        .storage()
        .actor_clock(&topic_id)
        .expect("topic clock reads");
    assert!(
        cursor.dominates(&topic_clock),
        "rejected stale-holder event must not wedge reconciliation"
    );
    let retained_events = ::irokle::oplog::topological(receiver.node().storage(), &topic_id)
        .expect("retained history reads")
        .into_iter()
        .filter(|op| matches!(&op.signed.body.payload, TopicPayload::Event(_)))
        .count();
    assert_eq!(
        retained_events, 1,
        "membership changes retain event history"
    );

    let records = quarantine_rows(&receiver_storage).await;
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].reason,
        "shard publisher is outside the current holder set"
    );
    assert_eq!(records[0].target(), Some(&restart_target()));
    assert_eq!(
        records[0]
            .decoded_event()
            .expect("event decodes")
            .placement(),
        restart_placement()
    );
    assert_eq!(quarantine_usage(&receiver_storage).await.records, 1);

    publisher.shutdown().await;
    receiver.shutdown().await;
}

#[tokio::test]
async fn verification_gates_cutoff() {
    // An unverified shard freezes no former-holder cutoff; a verified shard does:
    // the local clock is a trustworthy cutover boundary only once verified.
    let (_dir, storage) = test_storage();
    let realm_id = restart_realm();
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(85).await,
        storage,
        &[node(86)],
        sync_options(),
        realm_id,
    )
    .expect("service opens");
    let local_node = service.local_node_id().expect("local node id");
    let co_holder = node(86);
    let topic = restart_topic();
    service
        .ensure_sync_topics(&[topic], vec![co_holder])
        .expect("shard topic exists");

    service
        .reconcile_shard_membership(
            &[topic],
            vec![local_node, co_holder],
            vec![local_node, co_holder],
            &BTreeSet::new(),
            &BTreeSet::new(),
        )
        .await
        .expect("membership reconciles");
    assert!(
        service
            .shard_publishers
            .read()
            .get(&topic)
            .expect("publisher policy installed")
            .history_cutoff
            .is_none(),
        "an unverified shard must not freeze a history cutoff"
    );

    service
        .reconcile_shard_membership(
            &[topic],
            vec![local_node, co_holder],
            vec![local_node, co_holder],
            &BTreeSet::new(),
            &BTreeSet::from([topic]),
        )
        .await
        .expect("membership reconciles");
    assert!(
        service
            .shard_publishers
            .read()
            .get(&topic)
            .expect("publisher policy installed")
            .history_cutoff
            .is_some(),
        "a verified shard must freeze a history cutoff"
    );

    service.shutdown().await;
}
