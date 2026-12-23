//! Tests that a delivery brings a peer the events of this node and nothing else, and that it says
//! when it failed or when an own event still waits for a pass.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::publish_runs::{create_shards, numbers, shard_topic, upsert};
use super::*;
use crate::document_sync::undelivered::{DeliveryLag, DeliveryWatch};
use iroh::address_lookup::memory::MemoryLookup;

const SHARDS: u32 = 3;

async fn connected_service(
    seed: u8,
    lookup: &MemoryLookup,
    peer: NodeId,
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
    options.runtime.connect_timeout = Duration::from_secs(2);
    let service = DocumentSyncService::open_with_policy(
        endpoint,
        storage.clone(),
        &[peer],
        options,
        realm_id,
    );
    let service = service.expect("document sync service opens");
    service.net.start_accept_loop().expect("the loop starts");
    (service, storage)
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
