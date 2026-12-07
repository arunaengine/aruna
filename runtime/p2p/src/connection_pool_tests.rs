//! Tests the connection pool: ALPN keys, expiry, eviction, coalesced dials and saturation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::test_support::{make_repeated_node, test_endpoint, unseeded_endpoint};

// Deadlock detector only: a healthy run finishes these waits far sooner.
const HANG_CAP: Duration = Duration::from_secs(60);

fn key(seed: u8, alpn: Alpn) -> ConnectionKey {
    ConnectionKey {
        node_id: make_repeated_node(seed),
        alpn,
    }
}

fn cache(cooldown: Duration, capacity: usize) -> FailureCache {
    FailureCache::new(cooldown, capacity, Arc::new(PoolCounters::default()))
}

/// An endpoint whose dial to the gate's peer targets a silent socket and waits at the gate.
async fn pending_endpoint(gate: DialGate) -> (Endpoint, tokio::net::UdpSocket) {
    let peer = gate.peer;
    let lookup = iroh::address_lookup::memory::MemoryLookup::new();
    let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("blackhole socket");
    lookup.add_endpoint_info(iroh::EndpointAddr::from_parts(
        peer,
        [TransportAddr::Ip(
            blackhole.local_addr().expect("blackhole address"),
        )],
    ));
    let endpoint = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .address_lookup(lookup)
        .hooks(gate)
        .bind_addr(
            "127.0.0.1:0"
                .parse::<std::net::SocketAddr>()
                .expect("valid bind addr"),
        )
        .expect("valid bind addr")
        .bind()
        .await
        .expect("endpoint binds");
    (endpoint, blackhole)
}

async fn actor_barrier(pool: &ConnectionPool) {
    let (done, ready) = oneshot::channel();
    pool.tx
        .send(ActorMessage::Barrier(done))
        .await
        .expect("pool actor");
    ready.await.expect("pool barrier");
}

async fn hold_actor(pool: &ConnectionPool) -> oneshot::Sender<()> {
    let (ready, held) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    pool.tx
        .send(ActorMessage::Hold {
            ready,
            release: wait,
        })
        .await
        .expect("pool actor");
    held.await.expect("pool hold");
    release
}

fn fill_mailbox(pool: &ConnectionPool, key: ConnectionKey) {
    let mut full = false;
    for _ in 0..512 {
        let (reply, _response) = oneshot::channel();
        let request = RequestLease { key, tx: reply };
        match pool.tx.try_send(ActorMessage::RequestLease(request)) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                full = true;
                break;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => panic!("pool actor stopped"),
        }
    }
    assert!(full, "pool actor mailbox did not saturate");
}

/// Holds the dial to one peer until the test opens the gate. Other dials fail at once.
#[derive(Clone, Debug)]
struct DialGate {
    peer: NodeId,
    accept: bool,
    entered: Arc<Notify>,
    open: Arc<Notify>,
}

impl EndpointHooks for DialGate {
    async fn before_connect(
        &self,
        remote_addr: &iroh::EndpointAddr,
        _alpn: &[u8],
    ) -> BeforeConnectOutcome {
        if remote_addr.id != self.peer {
            return BeforeConnectOutcome::Reject;
        }
        self.entered.notify_one();
        self.open.notified().await;
        if self.accept {
            BeforeConnectOutcome::Accept
        } else {
            BeforeConnectOutcome::Reject
        }
    }
}

async fn accept_all(endpoint: Endpoint) {
    let mut connections = Vec::new();
    while let Some(incoming) = endpoint.accept().await {
        if let Ok(connection) = incoming.await {
            connections.push(connection);
        }
    }
}

/// Polls a lease request once, so its queue position is fixed before it is spawned.
/// Unconstrained keeps the task budget from turning that poll into a no-op.
async fn queue_request(
    requests: &mut JoinSet<std::result::Result<(), PoolConnectError>>,
    pool: &ConnectionPool,
    key: ConnectionKey,
) {
    let pool = pool.clone();
    let mut request = Box::pin(tokio::task::unconstrained(async move {
        pool.get_or_connect(key.node_id, key.alpn).await.map(drop)
    }));
    assert!(futures::poll!(request.as_mut()).is_pending());
    requests.spawn(request);
}

/// Fills the actor queue and one connection queue while that connection's dial is gated.
/// The actor must not wait on that queue while its connection task waits on the actor queue.
async fn saturated_dial(accept: bool) {
    let peer = test_endpoint(30).await;
    tokio::spawn(accept_all(peer.clone()));
    let lookup = iroh::address_lookup::memory::MemoryLookup::new();
    lookup.add_endpoint_info(iroh::EndpointAddr::from_parts(
        peer.id(),
        peer.bound_sockets().into_iter().map(TransportAddr::Ip),
    ));
    let gate = DialGate {
        peer: peer.id(),
        accept,
        entered: Arc::new(Notify::new()),
        open: Arc::new(Notify::new()),
    };
    let endpoint = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .address_lookup(lookup)
        .hooks(gate.clone())
        .bind_addr(
            "127.0.0.1:0"
                .parse::<std::net::SocketAddr>()
                .expect("valid bind addr"),
        )
        .expect("valid bind addr")
        .bind()
        .await
        .expect("endpoint binds");
    let pool = ConnectionPool::new(
        endpoint.clone(),
        ConnectionPoolOptions {
            connect_timeout: Duration::from_secs(600),
            ..ConnectionPoolOptions::default()
        },
    );
    let key = ConnectionKey {
        node_id: peer.id(),
        alpn: Alpn::DocumentSync,
    };

    let mut requests = JoinSet::new();
    queue_request(&mut requests, &pool, key).await;
    gate.entered.notified().await;
    let release = hold_actor(&pool).await;
    while pool.tx.capacity() > 0 {
        queue_request(&mut requests, &pool, key).await;
    }
    // Blocked senders get freed slots in order, so these take every slot the actor
    // frees before the connection task can report its dial.
    for _ in 0..CONNECTION_QUEUE_CAPACITY {
        queue_request(&mut requests, &pool, key).await;
    }
    gate.open.notify_one();
    release.send(()).expect("release pool actor");

    tokio::time::timeout(HANG_CAP, actor_barrier(&pool))
        .await
        .expect("pool actor progressed");
    let unrelated = tokio::time::timeout(
        HANG_CAP,
        pool.get_or_connect(make_repeated_node(31), key.alpn),
    )
    .await
    .expect("unrelated request progressed");
    assert!(matches!(unrelated, Err(PoolConnectError::Connection(_))));
    let outcomes = tokio::time::timeout(HANG_CAP, requests.join_all())
        .await
        .expect("lease requests progressed");
    if accept {
        assert!(outcomes.iter().all(std::result::Result::is_ok));
    } else {
        assert!(
            outcomes
                .iter()
                .all(|outcome| matches!(outcome, Err(PoolConnectError::Connection(_))))
        );
        actor_barrier(&pool).await;
        assert_eq!(pool.counts_for(key.node_id, key.alpn).cooldown_records, 1);
    }
    assert_eq!(pool.counts_for(key.node_id, key.alpn).dials, 1);

    tokio::time::timeout(HANG_CAP, pool.shutdown())
        .await
        .expect("shutdown progressed")
        .expect("pool shutdown");
    endpoint.close().await;
    peer.close().await;
}

#[tokio::test]
async fn lease_actor_timeout() {
    let (tx, _rx) = mpsc::channel(1);
    let pool = ConnectionPool {
        tx,
        request_timeout: Duration::from_millis(10),
        counters: Arc::new(PoolCounters::default()),
    };

    let result = pool.get_or_connect(make_repeated_node(1), Alpn::Bao).await;

    assert!(matches!(result, Err(PoolConnectError::Timeout)));
}

#[tokio::test(start_paused = true)]
async fn caches_transport_only() {
    // Only reachability evidence may cool a key; a shutdown or a local
    // capacity refusal says nothing about the peer.
    let mut cache = cache(Duration::from_secs(5), 8);
    let now = Instant::now();

    cache.record(key(1, Alpn::Bao), PoolConnectError::Shutdown, now);
    cache.record(key(2, Alpn::Bao), PoolConnectError::TooManyConnections, now);
    cache.record(key(3, Alpn::Bao), PoolConnectError::Timeout, now);
    cache.record(
        key(4, Alpn::Bao),
        PoolConnectError::Connection("refused".to_string()),
        now,
    );

    assert!(cache.hit(&key(1, Alpn::Bao), now).is_none());
    assert!(cache.hit(&key(2, Alpn::Bao), now).is_none());
    assert!(matches!(
        cache.hit(&key(3, Alpn::Bao), now),
        Some(PoolConnectError::Timeout)
    ));
    assert!(matches!(
        cache.hit(&key(4, Alpn::Bao), now),
        Some(PoolConnectError::Connection(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn keys_by_alpn() {
    let mut cache = cache(Duration::from_secs(5), 8);
    let now = Instant::now();

    cache.record(key(1, Alpn::Bao), PoolConnectError::Timeout, now);

    assert!(cache.hit(&key(1, Alpn::Bao), now).is_some());
    assert!(cache.hit(&key(1, Alpn::Metadata), now).is_none());
}

#[tokio::test(start_paused = true)]
async fn expires_once() {
    let mut cache = cache(Duration::from_secs(5), 8);
    let start = Instant::now();
    cache.record(key(1, Alpn::Bao), PoolConnectError::Timeout, start);

    assert!(cache.hit(&key(1, Alpn::Bao), start).is_some());
    let expired = start + Duration::from_secs(5);
    assert!(cache.hit(&key(1, Alpn::Bao), expired).is_none());
    // The expired entry is gone, so the re-probe is not repeated per caller.
    assert!(cache.hit(&key(1, Alpn::Bao), expired).is_none());
    assert_eq!(cache.counters.cooldown_expiries.load(Ordering::Relaxed), 1);
    assert_eq!(cache.counters.cooldown_hits.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn evicts_expired_first() {
    let mut cache = cache(Duration::from_secs(5), 2);
    let start = Instant::now();
    cache.record(key(1, Alpn::Bao), PoolConnectError::Timeout, start);
    cache.record(key(2, Alpn::Bao), PoolConnectError::Timeout, start);

    let later = start + Duration::from_secs(6);
    cache.record(key(3, Alpn::Bao), PoolConnectError::Timeout, later);

    assert_eq!(cache.entries.len(), 1);
    assert!(cache.entries.contains_key(&key(3, Alpn::Bao)));

    cache.record(
        key(4, Alpn::Bao),
        PoolConnectError::Timeout,
        later + Duration::from_secs(1),
    );
    cache.record(
        key(5, Alpn::Bao),
        PoolConnectError::Timeout,
        later + Duration::from_secs(2),
    );

    assert_eq!(cache.entries.len(), 2);
    assert!(!cache.entries.contains_key(&key(3, Alpn::Bao)));
}

#[tokio::test(start_paused = true)]
async fn clears_by_node() {
    let mut cache = cache(Duration::from_secs(5), 8);
    let now = Instant::now();
    cache.record(key(1, Alpn::Bao), PoolConnectError::Timeout, now);
    cache.record(key(1, Alpn::Metadata), PoolConnectError::Timeout, now);
    cache.record(key(2, Alpn::Bao), PoolConnectError::Timeout, now);

    cache.clear_node(make_repeated_node(1));

    assert!(cache.hit(&key(1, Alpn::Bao), now).is_none());
    assert!(cache.hit(&key(1, Alpn::Metadata), now).is_none());
    assert!(cache.hit(&key(2, Alpn::Bao), now).is_some());
}

#[tokio::test]
async fn dials_once() {
    // An unreachable peer must cost one dial for the whole cooldown, and the
    // suppressed calls must return the same retryable error class.
    let pool = ConnectionPool::new(
        unseeded_endpoint().await,
        ConnectionPoolOptions {
            failure_cooldown: Duration::from_secs(30),
            ..ConnectionPoolOptions::default()
        },
    );
    let peer = make_repeated_node(9);

    let first = pool.get_or_connect(peer, Alpn::Bao).await;
    assert!(first.is_err());
    let second = pool.get_or_connect(peer, Alpn::Bao).await;
    assert!(second.is_err());

    let counts = pool.counts();
    assert_eq!(counts.dials, 1);
    assert_eq!(counts.cooldown_records, 1);
    assert_eq!(counts.cooldown_hits, 1);

    // A validated endpoint address replaces the cooldown with one re-probe.
    pool.clear_failures(peer).await.unwrap();
    let mut requests = JoinSet::new();
    for _ in 0..8 {
        let pool = pool.clone();
        requests.spawn(async move { pool.get_or_connect(peer, Alpn::Bao).await.is_err() });
    }
    while let Some(result) = requests.join_next().await {
        assert!(result.expect("request task"));
    }
    assert_eq!(pool.counts().dials, 2);
}

#[tokio::test]
async fn clear_after_pressure() {
    let blocked = make_repeated_node(20);
    let target = make_repeated_node(21);
    let gate = DialGate {
        peer: blocked,
        accept: false,
        entered: Arc::new(Notify::new()),
        open: Arc::new(Notify::new()),
    };
    let (endpoint, _blackhole) = pending_endpoint(gate.clone()).await;
    tokio::time::pause();
    let options = ConnectionPoolOptions {
        connect_timeout: Duration::from_secs(30),
        failure_cooldown: Duration::from_secs(30),
        ..ConnectionPoolOptions::default()
    };
    let connect_timeout = options.connect_timeout;
    let pool = ConnectionPool::new(endpoint.clone(), options);
    pool.record_failure(
        ConnectionKey {
            node_id: target,
            alpn: Alpn::Bao,
        },
        PoolConnectError::Connection("offline".to_string()),
    )
    .await
    .expect("record failure");
    actor_barrier(&pool).await;

    let blocked_pool = pool.clone();
    let blocked_task =
        tokio::spawn(async move { blocked_pool.get_or_connect(blocked, Alpn::Bao).await });
    gate.entered.notified().await;
    let release = hold_actor(&pool).await;
    fill_mailbox(
        &pool,
        ConnectionKey {
            node_id: blocked,
            alpn: Alpn::Bao,
        },
    );

    let clear_pool = pool.clone();
    let (started_tx, started_rx) = oneshot::channel();
    let clear = tokio::spawn(async move {
        let _ = started_tx.send(());
        clear_pool.clear_failures(target).await
    });
    started_rx.await.expect("clear task started");
    assert_eq!(pool.tx.capacity(), 0);
    assert!(!clear.is_finished());
    release.send(()).expect("release pool actor");
    tokio::time::advance(connect_timeout + Duration::from_secs(1)).await;
    tokio::time::timeout(Duration::from_secs(5), clear)
        .await
        .expect("clear request made progress")
        .expect("clear task")
        .expect("clear failures");
    actor_barrier(&pool).await;
    assert!(blocked_task.await.expect("blocked request").is_err());

    let before_group = pool.counts_for(target, Alpn::Bao);
    let mut requests = JoinSet::new();
    for _ in 0..8 {
        let pool = pool.clone();
        requests.spawn(async move { pool.get_or_connect(target, Alpn::Bao).await });
    }
    while let Some(result) = requests.join_next().await {
        assert!(result.expect("request task").is_err());
    }
    actor_barrier(&pool).await;
    let after_group = pool.counts_for(target, Alpn::Bao);
    assert_eq!(after_group.dials - before_group.dials, 1);

    pool.shutdown().await.expect("pool shutdown");
    endpoint.close().await;
}

#[tokio::test]
async fn clear_waits_capacity() {
    let (tx, mut rx) = mpsc::channel(1);
    let first = make_repeated_node(1);
    let second = make_repeated_node(2);
    tx.send(ActorMessage::ClearFailures { node_id: first })
        .await
        .unwrap();
    let pool = ConnectionPool {
        tx,
        request_timeout: Duration::from_secs(1),
        counters: Arc::new(PoolCounters::default()),
    };

    // One poll shows the clear waits for a free slot instead of failing or dropping it.
    let mut pending = Box::pin(tokio::task::unconstrained(pool.clear_failures(second)));
    assert!(futures::poll!(pending.as_mut()).is_pending());
    assert!(matches!(
        rx.recv().await,
        Some(ActorMessage::ClearFailures { node_id }) if node_id == first
    ));
    tokio::time::timeout(HANG_CAP, pending)
        .await
        .expect("clear request made progress")
        .unwrap();
    assert!(matches!(
        rx.recv().await,
        Some(ActorMessage::ClearFailures { node_id }) if node_id == second
    ));
}

#[tokio::test]
async fn coalesces_requests() {
    let pool = ConnectionPool::new(
        unseeded_endpoint().await,
        ConnectionPoolOptions {
            failure_cooldown: Duration::from_secs(30),
            ..ConnectionPoolOptions::default()
        },
    );
    let peer = make_repeated_node(10);

    let mut requests = JoinSet::new();
    for _ in 0..8 {
        let pool = pool.clone();
        requests.spawn(async move { pool.get_or_connect(peer, Alpn::Bao).await.is_err() });
    }
    while let Some(result) = requests.join_next().await {
        assert!(result.expect("request task"));
    }

    assert_eq!(pool.counts().dials, 1);
}

#[tokio::test]
async fn ready_under_saturation() {
    saturated_dial(true).await;
}

#[tokio::test]
async fn failure_under_saturation() {
    saturated_dial(false).await;
}
