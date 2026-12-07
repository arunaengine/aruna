//! Tests the effect handlers, mainly the cached realm presence refresh and its failures.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

// Only a record naming this node as publisher is signed, and its signature verifies.
#[test]
fn signs_own_execution() {
    use aruna_core::structs::execution::job::family::{
        ExecutionUpdate, JobFamilyRecord, PhysicalExecutionState, SubmissionId,
    };
    let key = iroh::SecretKey::from_bytes(&[3; 32]);
    let claim = |publisher| ExecutionClaim {
        realm_id: RealmId::from_bytes([1; 32]),
        record: JobFamilyRecord::Update(Box::new(ExecutionUpdate {
            execution_id: ulid::Ulid::from_bytes([5; 16]),
            submission_id: SubmissionId([6; 32]),
            request_digest: [7; 32],
            executor_node_id: key.public(),
            sequence: 0,
            previous_digest: [8; 32],
            state: PhysicalExecutionState::Running,
            observed_at_ms: 1,
            result: None,
        })),
        publisher,
    };
    let ExecutionSignEvent::Signed(envelope) = sign_execution(&key, claim(key.public())) else {
        panic!("a record of this node is signed");
    };
    assert!(envelope.verify_signature().is_ok());
    let other = iroh::SecretKey::from_bytes(&[4; 32]).public();
    assert!(matches!(
        sign_execution(&key, claim(other)),
        ExecutionSignEvent::Unavailable(_)
    ));
}
use crate::test_support::make_repeated_node;
use aruna_core::effects::{DhtEffect, DhtGetOptions, NetEffect};
use aruna_core::events::{DhtEvent, NetEvent};
use aruna_core::keys::realm_presence_key;
use aruna_storage::storage::memory::MemoryStorage;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;

async fn handler_context(seed: u8) -> (crate::NetHandle, NetEffectContext, TempDir, RealmId) {
    let directory = tempfile::tempdir().expect("test storage directory");
    let storage = MemoryStorage::open();
    let realm_id = RealmId::from_bytes([seed; 32]);
    let handle = crate::NetHandle::new(
        crate::config::NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("test bind address"),
            secret_key: Some(iroh::SecretKey::from_bytes(&[seed; 32])),
            realm_id,
            discovery_method: crate::config::DiscoveryMethod::None,
            relay_method: crate::config::RelayMethod::None,
            ..crate::config::NetConfig::default()
        },
        storage,
    )
    .await
    .expect("test net handle");
    let context = NetEffectContext {
        dht: handle.inner.dht.clone(),
        secret_key: handle.inner.endpoint.secret_key().clone(),
        document_sync: handle.inner.document_sync.clone(),
        presence: RealmPresenceCache::default(),
        tasks: TaskTracker::new(),
        shutdown: CancellationToken::new(),
        refresh_probe: None,
    };
    (handle, context, directory, realm_id)
}

async fn handler_pair(
    seed: u8,
) -> (
    crate::NetHandle,
    crate::NetHandle,
    NetEffectContext,
    TempDir,
    TempDir,
    RealmId,
) {
    let first_directory = tempfile::tempdir().expect("first storage directory");
    let second_directory = tempfile::tempdir().expect("second storage directory");
    let first_storage = MemoryStorage::open();
    let second_storage = MemoryStorage::open();
    let realm_id = RealmId::from_bytes([seed; 32]);
    let first_secret = iroh::SecretKey::from_bytes(&[seed; 32]);
    let second_secret = iroh::SecretKey::from_bytes(&[seed + 1; 32]);
    let second_id = second_secret.public();
    let first = crate::NetHandle::new(
        crate::config::NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("first bind address"),
            secret_key: Some(first_secret),
            realm_id,
            peer_nodes: vec![second_id],
            discovery_method: crate::config::DiscoveryMethod::None,
            relay_method: crate::config::RelayMethod::None,
            ..crate::config::NetConfig::default()
        },
        first_storage,
    )
    .await
    .expect("first net handle");
    let second = crate::NetHandle::new(
        crate::config::NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("second bind address"),
            secret_key: Some(second_secret),
            realm_id,
            peer_nodes: vec![first.node_id()],
            discovery_method: crate::config::DiscoveryMethod::None,
            relay_method: crate::config::RelayMethod::None,
            ..crate::config::NetConfig::default()
        },
        second_storage,
    )
    .await
    .expect("second net handle");
    first.add_peer_addr(second.endpoint_addr()).await;
    second.add_peer_addr(first.endpoint_addr()).await;
    let context = NetEffectContext {
        dht: first.inner.dht.clone(),
        secret_key: first.inner.endpoint.secret_key().clone(),
        document_sync: first.inner.document_sync.clone(),
        presence: RealmPresenceCache::default(),
        tasks: TaskTracker::new(),
        shutdown: CancellationToken::new(),
        refresh_probe: None,
    };
    (
        first,
        second,
        context,
        first_directory,
        second_directory,
        realm_id,
    )
}

fn presence_effect(realm_id: RealmId) -> NetEffect {
    NetEffect::Dht(Box::new(DhtEffect::Get {
        key: realm_presence_key(&realm_id),
        realm_filter: Some(realm_id),
        options: DhtGetOptions::presence(Duration::from_secs(4), realm_id),
    }))
}

fn stale_entry(realm_id: RealmId, seed: u8) -> DhtEntry {
    make_entry(seed, realm_id)
}

async fn finish_tasks(context: &NetEffectContext) {
    context.tasks.close();
    context.tasks.wait().await;
}

fn make_entry(seed: u8, realm_id: RealmId) -> DhtEntry {
    DhtEntry {
        node_id: make_repeated_node(seed),
        realm_id,
        value: Vec::new(),
        expires_at: u64::MAX,
    }
}

#[tokio::test(start_paused = true)]
async fn serves_fresh() {
    let cache = RealmPresenceCache::default();
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, vec![make_entry(1, realm_id)], start);

    assert!(matches!(
        cache.serve(realm_id, start + Duration::from_secs(5)),
        PresenceServe::Fresh(values) if values.len() == 1
    ));
}

#[tokio::test(start_paused = true)]
async fn refresh_once() {
    // A stale snapshot serves every caller but starts one refresh.
    let cache = RealmPresenceCache::default();
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, vec![make_entry(2, realm_id)], start);
    let stale = start + Duration::from_secs(20);

    assert!(matches!(
        cache.serve(realm_id, stale),
        PresenceServe::Stale { refresh: true, .. }
    ));
    assert!(matches!(
        cache.serve(realm_id, stale),
        PresenceServe::Stale { refresh: false, .. }
    ));

    cache.release(realm_id);
    assert!(matches!(
        cache.serve(realm_id, stale),
        PresenceServe::Stale { refresh: true, .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn refresh_success() {
    let cache = RealmPresenceCache::default();
    let tasks = TaskTracker::new();
    let shutdown = CancellationToken::new();
    let realm_id = RealmId::from_bytes([5u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, vec![make_entry(5, realm_id)], start);
    tokio::time::advance(Duration::from_secs(20)).await;
    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));

    spawn_refresh_task(&cache, &tasks, &shutdown, realm_id, move |_| async move {
        Some(Ok(vec![make_entry(6, realm_id)]))
    });
    tasks.close();
    tasks.wait().await;

    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Fresh(values) if values[0].node_id == make_repeated_node(6)
    ));
}

#[tokio::test(start_paused = true)]
async fn refresh_empty() {
    let cache = RealmPresenceCache::default();
    let tasks = TaskTracker::new();
    let shutdown = CancellationToken::new();
    let realm_id = RealmId::from_bytes([6u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, vec![make_entry(6, realm_id)], start);
    tokio::time::advance(Duration::from_secs(20)).await;
    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));

    spawn_refresh_task(&cache, &tasks, &shutdown, realm_id, |_| async {
        Some(Ok(Vec::new()))
    });
    tasks.close();
    tasks.wait().await;

    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Cold
    ));
}

#[tokio::test(start_paused = true)]
async fn refresh_failure() {
    let cache = RealmPresenceCache::default();
    let tasks = TaskTracker::new();
    let shutdown = CancellationToken::new();
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, vec![make_entry(7, realm_id)], start);
    tokio::time::advance(Duration::from_secs(20)).await;
    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));

    spawn_refresh_task(&cache, &tasks, &shutdown, realm_id, |_| async {
        Some(Err("offline".to_string()))
    });
    tasks.close();
    tasks.wait().await;

    // The failure answers readers for a while instead of starting the lookup again.
    let PresenceServe::Stale {
        refresh: false,
        values,
        pending,
    } = cache.serve(realm_id, Instant::now())
    else {
        panic!("expected the stale snapshot with the finished refresh");
    };
    assert_eq!(values[0].node_id, make_repeated_node(7));
    assert_eq!(*pending.borrow(), Some(Err("offline".to_string())));
    tokio::time::advance(PRESENCE_FRESH + Duration::from_secs(1)).await;
    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn skips_empty_refresh() {
    // An empty refresh clears the slot so a peer announced right after is not hidden.
    let cache = RealmPresenceCache::default();
    let tasks = TaskTracker::new();
    let shutdown = CancellationToken::new();
    let realm_id = RealmId::from_bytes([10u8; 32]);
    let PresenceServe::Stale { refresh: true, .. } =
        cache.claim_slot(realm_id, Instant::now(), Vec::new())
    else {
        panic!("expected the first reader to start the refresh");
    };

    spawn_refresh_task(&cache, &tasks, &shutdown, realm_id, |_| async {
        Some(Ok(Vec::new()))
    });
    tasks.close();
    tasks.wait().await;

    assert!(matches!(
        cache.claim_slot(realm_id, Instant::now(), Vec::new()),
        PresenceServe::Stale { refresh: true, .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn refresh_cancel() {
    let cache = RealmPresenceCache::default();
    let tasks = TaskTracker::new();
    let shutdown = CancellationToken::new();
    let realm_id = RealmId::from_bytes([8u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, vec![make_entry(8, realm_id)], start);
    tokio::time::advance(Duration::from_secs(20)).await;
    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));

    spawn_refresh_task(&cache, &tasks, &shutdown, realm_id, |shutdown| async move {
        shutdown.cancelled().await;
        None
    });
    shutdown.cancel();
    tasks.close();
    tasks.wait().await;

    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn refresh_panic() {
    // A panicking refresh must still hand the single-flight slot back.
    let cache = RealmPresenceCache::default();
    let tasks = TaskTracker::new();
    let shutdown = CancellationToken::new();
    let realm_id = RealmId::from_bytes([12u8; 32]);
    cache.store(realm_id, vec![make_entry(12, realm_id)], Instant::now());
    tokio::time::advance(Duration::from_secs(20)).await;
    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));

    spawn_refresh_task(&cache, &tasks, &shutdown, realm_id, |_| async {
        panic!("refresh panicked")
    });
    tasks.close();
    tasks.wait().await;

    assert!(matches!(
        cache.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn recheck_before_claim() {
    // The refresh stores and releases between the stale read and the slot.
    let cache = RealmPresenceCache::default();
    let realm_id = RealmId::from_bytes([13u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, vec![make_entry(13, realm_id)], start);
    let stale_now = start + Duration::from_secs(20);
    let stale_values = vec![make_entry(13, realm_id)];

    cache.store(realm_id, vec![make_entry(14, realm_id)], stale_now);
    let served = cache.claim_slot(realm_id, stale_now, stale_values);

    assert!(matches!(
        served,
        PresenceServe::Fresh(values) if values[0].node_id == make_repeated_node(14)
    ));
    assert!(cache.refreshing.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn refresh_single_flight() {
    let cache = RealmPresenceCache::default();
    let tasks = TaskTracker::new();
    let shutdown = CancellationToken::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, vec![make_entry(9, realm_id)], start);
    tokio::time::advance(Duration::from_secs(20)).await;
    let stale = Instant::now();
    let first = cache.serve(realm_id, stale);
    assert!(matches!(&first, PresenceServe::Stale { refresh: true, .. }));
    let second = cache.serve(realm_id, stale);
    assert!(matches!(
        &second,
        PresenceServe::Stale { refresh: false, .. }
    ));

    let calls_for_task = calls.clone();
    if matches!(&first, PresenceServe::Stale { refresh: true, .. }) {
        spawn_refresh_task(&cache, &tasks, &shutdown, realm_id, move |_| async move {
            calls_for_task.fetch_add(1, Ordering::SeqCst);
            Some(Ok(vec![make_entry(10, realm_id)]))
        });
    }
    tasks.close();
    tasks.wait().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn refreshes_through_handler() {
    let (handle, context, _directory, realm_id) = handler_context(11).await;
    let key = realm_presence_key(&realm_id);
    let put = handle_net_effect(
        &context,
        NetEffect::Dht(Box::new(DhtEffect::Put {
            key,
            realm_id,
            value: Vec::new(),
            ttl: Duration::from_secs(300),
        })),
    )
    .await;
    assert!(matches!(put, NetEvent::Dht(DhtEvent::PutComplete { .. })));

    context.presence.store(
        realm_id,
        vec![stale_entry(realm_id, 12)],
        Instant::now() - Duration::from_secs(20),
    );
    // Stale readers return the cached snapshot immediately while the background refresh runs.
    let event = handle_net_effect(&context, presence_effect(realm_id)).await;
    assert!(matches!(
        event,
        NetEvent::Dht(DhtEvent::GetResult {
            stale: true,
            values,
            ..
        }) if values[0].node_id == make_repeated_node(12)
    ));

    finish_tasks(&context).await;
    let fresh = handle_net_effect(&context, presence_effect(realm_id)).await;
    assert!(matches!(
        fresh,
        NetEvent::Dht(DhtEvent::GetResult {
            stale: false,
            values,
            ..
        }) if values.iter().any(|entry| entry.node_id == handle.node_id())
    ));
    handle.shutdown().await;
}

#[tokio::test]
async fn empty_refresh_handler() {
    let (handle, peer, context, _first_directory, _second_directory, realm_id) =
        handler_pair(13).await;
    context.presence.store(
        realm_id,
        vec![stale_entry(realm_id, 13)],
        Instant::now() - Duration::from_secs(20),
    );

    let event = handle_net_effect(&context, presence_effect(realm_id)).await;
    assert!(matches!(
        event,
        NetEvent::Dht(DhtEvent::GetResult {
            stale: true,
            values,
            ..
        }) if values.len() == 1
    ));
    finish_tasks(&context).await;
    assert!(matches!(
        context.presence.serve(realm_id, Instant::now()),
        PresenceServe::Cold
    ));
    handle.shutdown().await;
    peer.shutdown().await;
}

#[tokio::test]
async fn failed_refresh_handler() {
    let (handle, context, _directory, realm_id) = handler_context(14).await;
    context.presence.store(
        realm_id,
        vec![stale_entry(realm_id, 14)],
        Instant::now() - Duration::from_secs(20),
    );
    handle.shutdown().await;

    let event = handle_net_effect(&context, presence_effect(realm_id)).await;
    assert!(matches!(
        event,
        NetEvent::Dht(DhtEvent::GetResult {
            stale: true,
            values,
            ..
        }) if values.len() == 1
    ));
    finish_tasks(&context).await;
    // The failed refresh answers the next reader instead of starting another lookup.
    assert!(matches!(
        context.presence.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: false, values, .. } if values.len() == 1
    ));
}

#[tokio::test]
async fn cancelled_refresh_handler() {
    let (handle, context, _directory, realm_id) = handler_context(15).await;
    context.presence.store(
        realm_id,
        vec![stale_entry(realm_id, 15)],
        Instant::now() - Duration::from_secs(20),
    );
    context.shutdown.cancel();

    let event = handle_net_effect(&context, presence_effect(realm_id)).await;
    assert!(matches!(
        event,
        NetEvent::Dht(DhtEvent::GetResult { stale: true, .. })
    ));
    assert!(matches!(
        context.presence.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));
    handle.shutdown().await;
}

#[tokio::test]
async fn single_flight_handler() {
    // Concurrent stale readers return immediately while starting only one refresh.
    let (handle, mut context, _directory, realm_id) = handler_context(16).await;
    let probe = Arc::new(RefreshProbe::new());
    context.refresh_probe = Some(probe.clone());
    let put = handle_net_effect(
        &context,
        NetEffect::Dht(Box::new(DhtEffect::Put {
            key: realm_presence_key(&realm_id),
            realm_id,
            value: Vec::new(),
            ttl: Duration::from_secs(300),
        })),
    )
    .await;
    assert!(matches!(put, NetEvent::Dht(DhtEvent::PutComplete { .. })));
    context.presence.store(
        realm_id,
        vec![
            stale_entry(realm_id, 16),
            DhtEntry {
                expires_at: 0,
                ..stale_entry(realm_id, 17)
            },
        ],
        Instant::now() - Duration::from_secs(20),
    );

    let (first, second) = tokio::join!(
        handle_net_effect(&context, presence_effect(realm_id)),
        handle_net_effect(&context, presence_effect(realm_id)),
    );
    for event in [first, second] {
        assert!(matches!(
            event,
            NetEvent::Dht(DhtEvent::GetResult {
                stale: true,
                values,
                ..
            }) if values.len() == 1 && values[0].node_id == make_repeated_node(16)
        ));
    }
    probe.started.notified().await;
    assert_eq!(probe.starts.load(Ordering::SeqCst), 1);
    let options = DhtGetOptions {
        fresh_presence: true,
        ..DhtGetOptions::presence(Duration::from_secs(4), realm_id)
    };
    let mut fresh = std::pin::pin!(serve_presence(
        &context,
        realm_id,
        realm_presence_key(&realm_id),
        Some(realm_id),
        options,
    ));
    std::future::poll_fn(|cx| {
        assert!(fresh.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    probe.release.notify_one();
    let fresh = fresh.await;
    finish_tasks(&context).await;
    assert_eq!(probe.starts.load(Ordering::SeqCst), 1);
    assert!(matches!(
        fresh,
        NetEvent::Dht(DhtEvent::GetResult {
            stale: false,
            values,
            ..
        }) if values.iter().any(|entry| entry.node_id == handle.node_id())
    ));
    handle.shutdown().await;
}

#[tokio::test]
async fn deadline_keeps_stale() {
    // A refresh that outlives the caller's deadline still answers from the
    // snapshot rather than reporting the realm as unseen.
    let (handle, mut context, _directory, realm_id) = handler_context(19).await;
    let probe = Arc::new(RefreshProbe::new());
    context.refresh_probe = Some(probe.clone());
    context.presence.store(
        realm_id,
        vec![stale_entry(realm_id, 19)],
        Instant::now() - Duration::from_secs(20),
    );

    let event = handle_net_effect(
        &context,
        NetEffect::Dht(Box::new(DhtEffect::Get {
            key: realm_presence_key(&realm_id),
            realm_filter: Some(realm_id),
            options: DhtGetOptions::presence(Duration::from_millis(300), realm_id),
        })),
    )
    .await;
    assert!(matches!(
        event,
        NetEvent::Dht(DhtEvent::GetResult {
            stale: true,
            values,
            ..
        }) if values[0].node_id == make_repeated_node(19)
    ));

    context.shutdown.cancel();
    finish_tasks(&context).await;
    handle.shutdown().await;
}

#[tokio::test]
async fn closed_tracker_handler() {
    let (handle, context, _directory, realm_id) = handler_context(17).await;
    context.presence.store(
        realm_id,
        vec![stale_entry(realm_id, 17)],
        Instant::now() - Duration::from_secs(20),
    );
    context.tasks.close();

    let event = handle_net_effect(&context, presence_effect(realm_id)).await;
    assert!(matches!(
        event,
        NetEvent::Dht(DhtEvent::GetResult { stale: true, .. })
    ));
    assert!(matches!(
        context.presence.serve(realm_id, Instant::now()),
        PresenceServe::Stale { refresh: true, .. }
    ));
    handle.shutdown().await;
}

#[tokio::test]
async fn expired_presence_handler() {
    let (handle, peer, context, _first_directory, _second_directory, realm_id) =
        handler_pair(18).await;
    context.presence.store(
        realm_id,
        vec![stale_entry(realm_id, 18)],
        Instant::now() - PRESENCE_MAX_STALE - Duration::from_secs(1),
    );

    let event = handle_net_effect(&context, presence_effect(realm_id)).await;
    assert!(matches!(
        event,
        NetEvent::Dht(DhtEvent::GetResult {
            stale: false,
            values,
            ..
        }) if values.is_empty()
    ));
    finish_tasks(&context).await;
    assert!(matches!(
        context.presence.serve(realm_id, Instant::now()),
        PresenceServe::Cold
    ));
    handle.shutdown().await;
    peer.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn expires_when_old() {
    let cache = RealmPresenceCache::default();
    let realm_id = RealmId::from_bytes([3u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, vec![make_entry(3, realm_id)], start);

    assert!(matches!(
        cache.serve(
            realm_id,
            start + PRESENCE_MAX_STALE + Duration::from_secs(1)
        ),
        PresenceServe::Cold
    ));
    assert!(matches!(
        cache.serve(RealmId::from_bytes([9u8; 32]), start),
        PresenceServe::Cold
    ));
}

#[tokio::test(start_paused = true)]
async fn skips_empty() {
    // Caching "nobody announced yet" would delay discovery of a peer that
    // announces inside the freshness window.
    let cache = RealmPresenceCache::default();
    let realm_id = RealmId::from_bytes([4u8; 32]);
    let start = Instant::now();
    cache.store(realm_id, Vec::new(), start);
    assert!(matches!(cache.serve(realm_id, start), PresenceServe::Cold));

    cache.store(realm_id, vec![make_entry(4, realm_id)], start);
    cache.store(realm_id, Vec::new(), start);
    assert!(matches!(cache.serve(realm_id, start), PresenceServe::Cold));
}
