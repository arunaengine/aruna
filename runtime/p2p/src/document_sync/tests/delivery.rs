//! Tests that a delivery brings a peer the events of this node and nothing else, and that it says
//! when it failed or when an own event still waits for a pass.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::publish_runs::{create_shards, numbers, shard_topic, upsert};
use super::*;
use crate::document_sync::PEER_SYNC_TIMEOUT;
use crate::document_sync::undelivered::{DeliveryLag, DeliveryWatch};
use aruna_core::document::BATCH_TOPIC_LIMIT;
use iroh::address_lookup::memory::MemoryLookup;

const SHARDS: u32 = 3;

async fn connected_service(
    seed: u8,
    lookup: &MemoryLookup,
    peer: NodeId,
) -> (DocumentSyncService, StorageHandle) {
    let opened = open_service(seed, lookup, peer, Duration::from_secs(2)).await;
    opened.0.net.start_accept_loop().expect("the loop starts");
    opened
}

/// A service that dials `peer` for `connect_timeout` and answers nobody yet.
async fn open_service(
    seed: u8,
    lookup: &MemoryLookup,
    peer: NodeId,
    connect_timeout: Duration,
) -> (DocumentSyncService, StorageHandle) {
    let bind = "127.0.0.1:0".parse::<std::net::SocketAddr>();
    let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(iroh::SecretKey::from_bytes(&[seed; 32]))
        .relay_mode(iroh::RelayMode::Disabled)
        .address_lookup(lookup.clone())
        .bind_addr(bind.expect("valid bind address"))
        .expect("endpoint bind address configures")
        .bind()
        .await
        .expect("endpoint binds");
    lookup.add_endpoint_info(endpoint.addr());
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([42; 32]);
    let mut options = sync_options();
    options.runtime.connect_timeout = connect_timeout;
    let service = DocumentSyncService::open_with_policy(
        endpoint,
        storage.clone(),
        &[peer],
        options,
        realm_id,
    );
    (service.expect("document sync service opens"), storage)
}

/// Waits until the resync loop is through with the new topic of `shard`, which it brings to `peer`.
/// An event written later is then not already queued with it.
async fn settled(service: &DocumentSyncService, shard: u32, peer: NodeId) {
    let peer = node_to_peer(&peer);
    let ends = async {
        loop {
            let statuses = service.node().sync_status(shard_topic(shard));
            let mut statuses = statuses.expect("the status reads").into_iter();
            if statuses.any(|status| status.peer_id == peer && status.successful_attempts > 0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let ended = tokio::time::timeout(Duration::from_secs(60), ends).await;
    ended.expect("the resync loop brings the new topic");
}

/// Waits until the topic of `shard` holds `number` at `peer`, which nobody writes again.
async fn brought(peer: &DocumentSyncService, shard: u32, number: u64) {
    let arrives = async {
        while !numbers(peer, shard).contains(&number) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let arrived = tokio::time::timeout(Duration::from_secs(60), arrives).await;
    arrived.expect("the peer gets the event without another write");
}

async fn publish(service: &DocumentSyncService, documents: Vec<DocumentSyncPublish>) {
    let event = service.publish_documents(documents, Vec::new()).await;
    let published = matches!(event, DocumentNetEvent::DocumentsPublished { .. });
    assert!(published, "{event:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_brings_own() {
    let lookup = MemoryLookup::new();
    let nodes = [91, 92].map(node);
    let (service, storage) = connected_service(91, &lookup, nodes[1]).await;
    let (peer, _storage) = connected_service(92, &lookup, nodes[0]).await;
    create_shards(&service, SHARDS);
    let topics: Vec<_> = (0..SHARDS).map(shard_topic).collect();
    let deliver = async |topics: &[::irokle::TopicId]| {
        let peers = vec![nodes[1]];
        service.deliver_documents(topics.to_vec(), peers).await
    };
    // The geneses are own ops that no pass went over yet.
    let fresh = DocumentNetEvent::DocumentsSynced {
        topics: BTreeSet::from_iter(topics.iter().copied())
            .into_iter()
            .collect(),
    };
    assert_eq!(deliver(&topics).await, fresh);
    let pass = service.reconcile_document_topics(topics.clone()).await;
    pass.expect("the pass runs");
    let done = DocumentNetEvent::DocumentsSynced { topics: Vec::new() };
    assert_eq!(deliver(&topics).await, done);

    // The peer wrote too, and brings its event itself.
    publish(&peer, vec![upsert(0, 90)]).await;
    let documents = (1..=20).map(|number| upsert(number as u32 % SHARDS, number));
    publish(&service, documents.collect()).await;
    let streams = service.net.outbound_sync_streams();
    assert_eq!(deliver(&topics).await, done);
    assert_eq!(service.net.outbound_sync_streams() - streams, 1);
    for shard in 0..SHARDS {
        let brought = numbers(&service, shard);
        assert!(!brought.is_empty() && !brought.contains(&90));
        let mut held = numbers(&peer, shard);
        held.retain(|number| *number != 90);
        assert_eq!(held, brought);
    }

    // An own event that is not applied, as after a restore, still gets its pass.
    reset_test_cursor(&service, topics[1]).await;
    let waiting = DocumentNetEvent::DocumentsSynced {
        topics: vec![topics[1]],
    };
    assert_eq!(deliver(&topics).await, waiting);
    drop(storage);

    // Nothing is reported delivered that the peer did not confirm.
    peer.shutdown().await;
    publish(&service, vec![upsert(0, 30)]).await;
    let failed = deliver(&topics).await;
    assert!(
        matches!(failed, DocumentNetEvent::Error { .. }),
        "{failed:?}"
    );
    service.shutdown().await;
}

// A peer goes silent for as long as a delivery waits for it. Once it answers again it gets the event,
// although no outbox row is left that would bring it.
#[tokio::test]
async fn silent_peer_noted() {
    let lookup = MemoryLookup::new();
    let nodes = [95, 96].map(node);
    // The delivery gives up while Irokle still dials.
    let longer = PEER_SYNC_TIMEOUT * 2;
    let (service, _storage) = open_service(95, &lookup, nodes[1], longer).await;
    let (peer, _peer_storage) = open_service(96, &lookup, nodes[0], longer).await;
    let accepting = peer.net.spawn_accept_loop().expect("the loop starts");
    create_shards(&service, 1);
    settled(&service, 0, nodes[1]).await;

    let accepting = accepting.expect("the first loop of the peer");
    accepting.abort();
    accepting.await.expect_err("the peer stops answering");
    publish(&service, vec![upsert(0, 1)]).await;
    tokio::time::pause();
    let topics = vec![shard_topic(0)];
    let failed = service.deliver_documents(topics, vec![nodes[1]]).await;
    tokio::time::resume();
    assert!(matches!(failed, DocumentNetEvent::Error { .. }));
    assert!(numbers(&peer, 0).is_empty(), "the peer was silent");

    peer.net.start_accept_loop().expect("the peer answers");
    brought(&peer, 0, 1).await;
    for service in [service, peer] {
        service.shutdown().await;
    }
}

// The topics go out in batches. A peer that fails the first one at once must not keep the second one
// from the other peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_batch_noted() {
    let shards = BATCH_TOPIC_LIMIT as u32 + 1;
    let lookup = MemoryLookup::new();
    let [own, good, missing] = [97, 98, 99].map(node);
    let (service, _storage) = connected_service(97, &lookup, good).await;
    let (peer, _peer_storage) = connected_service(98, &lookup, own).await;
    create_shards(&service, shards);
    let order: BTreeMap<_, _> = (0..shards)
        .map(|shard| (shard_topic(shard), shard))
        .collect();
    let last = *order.values().last().expect("the second batch");
    settled(&service, last, good).await;

    publish(&service, vec![upsert(last, 1)]).await;
    let topics = order.into_keys().collect();
    let failed = service.deliver_documents(topics, vec![good, missing]).await;
    assert!(matches!(failed, DocumentNetEvent::Error { .. }));
    brought(&peer, last, 1).await;
    for service in [service, peer] {
        service.shutdown().await;
    }
}

// An event no peer confirmed counts from the time it was made, and nothing counts once the peers
// have everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undelivered_age_known() {
    let lookup = MemoryLookup::new();
    let nodes = [93, 94].map(node);
    let (mut service, _storage) = connected_service(93, &lookup, nodes[1]).await;
    let (peer, _peer_storage) = connected_service(94, &lookup, nodes[0]).await;
    create_shards(&service, SHARDS);
    let topics: Vec<_> = (0..SHARDS).map(shard_topic).collect();
    publish(&service, vec![upsert(0, 1), upsert(1, 2)]).await;
    service.deliver_documents(topics, vec![nodes[1]]).await;
    let delivered = service.delivery_lag(1_000).unwrap();
    assert_eq!(delivered, DeliveryLag::default());

    peer.shutdown().await;
    publish(&service, vec![upsert(1, 40)]).await;
    publish(&service, vec![upsert(0, 30)]).await;
    publish(&service, vec![upsert(0, 20)]).await;
    let lag = |oldest_ms| DeliveryLag {
        owed: 2,
        oldest_ms: Some(oldest_ms),
    };
    // One sample tells that events wait, the next one since when.
    assert_eq!(service.delivery_lag(2_000).unwrap(), lag(2_000));
    let made = upsert(0, 30).event_id().timestamp_ms();
    assert!(made < upsert(1, 40).event_id().timestamp_ms());
    assert_eq!(service.delivery_lag(3_000).unwrap(), lag(made));
    // A restart forgets the samples and finds the same time again.
    service.delivery = Arc::<DeliveryWatch>::default();
    assert_eq!(service.delivery_lag(4_000).unwrap(), lag(4_000));
    assert_eq!(service.delivery_lag(5_000).unwrap(), lag(made));
    service.shutdown().await;
}
