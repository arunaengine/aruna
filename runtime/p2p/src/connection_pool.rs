//! Pools outbound connections per peer and ALPN with idle timeout, caps and failure cooldown.
//! Also hooks the endpoint to report connection monitor state.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use aruna_core::alpn::Alpn;
use aruna_core::id::NodeId;
use aruna_core::structs::info::{ConnectionMonitorState, OpenConnection};
use iroh::endpoint::{
    AfterHandshakeOutcome, BeforeConnectOutcome, Connection, EndpointHooks, Side,
    WeakConnectionHandle,
};
use iroh::{Endpoint, TransportAddr};
use parking_lot::Mutex;
use thiserror::Error;
use tokio::sync::mpsc::{self, Receiver, Sender, error::TrySendError};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::task::AbortOnDropHandle;
use tracing::{Instrument, debug, info_span, trace, warn};

const MONITOR_CHANNEL_CAPACITY: usize = 4096;
const CONNECTION_QUEUE_CAPACITY: usize = 128;
const IDLE_TIMER_SECS: u64 = 365 * 24 * 60 * 60;
// Matches the initial peer retry interval, so a cooled peer is re-probed on the
// same cadence the connectivity manager already uses.
const FAILURE_COOLDOWN: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct ConnectionPool {
    tx: Sender<ActorMessage>,
    request_timeout: Duration,
    counters: Arc<PoolCounters>,
}

impl std::fmt::Debug for ConnectionPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionPool").finish()
    }
}

impl ConnectionPool {
    pub fn new(endpoint: Endpoint, options: ConnectionPoolOptions) -> Self {
        let request_timeout = options.connect_timeout;
        let counters = Arc::new(PoolCounters::new(options.max_connections));
        let (actor, tx) = Actor::new(endpoint, options, counters.clone());
        tokio::spawn(actor.run());
        Self {
            tx,
            request_timeout,
            counters,
        }
    }

    pub fn counts(&self) -> PoolCounts {
        PoolCounts {
            dials: self.counters.dials.load(Ordering::Relaxed),
            cooldown_hits: self.counters.cooldown_hits.load(Ordering::Relaxed),
            cooldown_records: self.counters.cooldown_records.load(Ordering::Relaxed),
            cooldown_expiries: self.counters.cooldown_expiries.load(Ordering::Relaxed),
        }
    }

    pub fn counts_for(&self, node_id: NodeId, alpn: Alpn) -> PoolCounts {
        self.counters.counts_for(ConnectionKey { node_id, alpn })
    }

    /// Drops every cooldown for a peer whose endpoint address was just
    /// validated and installed, so the next request dials the new address.
    pub async fn clear_failures(
        &self,
        node_id: NodeId,
    ) -> std::result::Result<(), ConnectionPoolError> {
        self.tx
            .send(ActorMessage::ClearFailures { node_id })
            .await
            .map_err(|_| ConnectionPoolError::Shutdown)
    }

    /// Test hook: a dial to `node_id` gives up after `limit` instead of the connect timeout.
    #[cfg(feature = "test-hooks")]
    pub async fn limit_dials(
        &self,
        node_id: NodeId,
        limit: Duration,
    ) -> std::result::Result<(), ConnectionPoolError> {
        self.tx
            .send(ActorMessage::LimitDials { node_id, limit })
            .await
            .map_err(|_| ConnectionPoolError::Shutdown)
    }

    pub async fn get_or_connect(
        &self,
        node_id: NodeId,
        alpn: Alpn,
    ) -> std::result::Result<ConnectionLease, PoolConnectError> {
        let key = ConnectionKey { node_id, alpn };
        match tokio::time::timeout(self.request_timeout, async {
            let (tx, rx) = oneshot::channel();
            self.tx
                .send(ActorMessage::RequestLease(RequestLease { key, tx }))
                .await
                .map_err(|_| PoolConnectError::Shutdown)?;
            let mut reply = rx.await.map_err(|_| PoolConnectError::Shutdown)?;
            // Only the actor answers `Enqueue`, so this loop runs at most twice.
            loop {
                let connection_tx = match reply {
                    LeaseReply::Done(result) => return result,
                    LeaseReply::Enqueue(connection_tx) => connection_tx,
                };
                let (tx, rx) = oneshot::channel();
                connection_tx
                    .send(RequestLease { key, tx })
                    .await
                    .map_err(|_| PoolConnectError::Shutdown)?;
                reply = rx.await.map_err(|_| PoolConnectError::Shutdown)?;
            }
        })
        .await
        {
            Ok(result) => result,
            Err(_) => Err(PoolConnectError::Timeout),
        }
    }

    pub async fn shutdown(&self) -> std::result::Result<(), ConnectionPoolError> {
        self.tx
            .send(ActorMessage::Shutdown)
            .await
            .map_err(|_| ConnectionPoolError::Shutdown)
    }

    async fn close_key(&self, key: ConnectionKey) -> std::result::Result<(), ConnectionPoolError> {
        self.tx
            .send(ActorMessage::ConnectionClosed { key })
            .await
            .map_err(|_| ConnectionPoolError::Shutdown)
    }

    async fn idle(&self, key: ConnectionKey) -> std::result::Result<(), ConnectionPoolError> {
        self.tx
            .send(ActorMessage::ConnectionIdle { key })
            .await
            .map_err(|_| ConnectionPoolError::Shutdown)
    }

    async fn record_failure(
        &self,
        key: ConnectionKey,
        error: PoolConnectError,
    ) -> std::result::Result<(), ConnectionPoolError> {
        self.tx
            .send(ActorMessage::ConnectionFailed { key, error })
            .await
            .map_err(|_| ConnectionPoolError::Shutdown)
    }

    async fn connection_ready(
        &self,
        key: ConnectionKey,
    ) -> std::result::Result<(), ConnectionPoolError> {
        self.tx
            .send(ActorMessage::ConnectionReady { key })
            .await
            .map_err(|_| ConnectionPoolError::Shutdown)
    }
}

#[derive(Clone, Debug)]
pub struct ConnectionPoolOptions {
    pub idle_timeout: Duration,
    pub connect_timeout: Duration,
    pub max_connections: usize,
    /// How long an eligible connect failure suppresses new dials for its
    /// `(NodeId, Alpn)` key. A latency optimization only: it never proves a peer
    /// is offline and never grants health, membership, or write authority.
    pub failure_cooldown: Duration,
}

impl Default for ConnectionPoolOptions {
    fn default() -> Self {
        Self {
            idle_timeout: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(10),
            max_connections: 128,
            failure_cooldown: FAILURE_COOLDOWN,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolCounts {
    pub dials: u64,
    pub cooldown_hits: u64,
    pub cooldown_records: u64,
    pub cooldown_expiries: u64,
}

#[derive(Debug, Clone, Error)]
pub enum PoolConnectError {
    #[error("connection pool is shut down")]
    Shutdown,
    #[error("connection attempt timed out")]
    Timeout,
    #[error("too many pooled connections")]
    TooManyConnections,
    #[error("connection failed: {0}")]
    Connection(String),
}

#[derive(Debug, Clone, Error)]
pub enum ConnectionPoolError {
    #[error("connection pool is shut down")]
    Shutdown,
}

#[derive(Debug)]
pub struct ConnectionLease {
    connection: Connection,
    _active: ActiveConnectionLease,
}

impl ConnectionLease {
    fn new(connection: Connection, active: ActiveConnectionLease) -> Self {
        Self {
            connection,
            _active: active,
        }
    }
}

impl Deref for ConnectionLease {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        &self.connection
    }
}

#[derive(Clone, Debug)]
pub struct Monitor {
    connections: Arc<tokio::sync::Mutex<Vec<TrackedConnection>>>,
    tx: Sender<ObservedConnection>,
    _task: Arc<AbortOnDropHandle<()>>,
}

impl EndpointHooks for Monitor {
    async fn before_connect(
        &self,
        remote_addr: &iroh::EndpointAddr,
        alpn: &[u8],
    ) -> BeforeConnectOutcome {
        trace!(
            node_id = %remote_addr.id,
            ?alpn,
            addrs = ?remote_addr.addrs,
            "outbound connection attempt"
        );
        BeforeConnectOutcome::Accept
    }

    async fn after_handshake(&self, conn: &Connection) -> AfterHandshakeOutcome {
        let observed = ObservedConnection {
            alpn: conn.alpn().to_vec(),
            remote_id: conn.remote_id(),
            side: conn.side(),
            handle: conn.weak_handle(),
        };
        if let Err(error) = self.tx.try_send(observed) {
            match error {
                TrySendError::Full(_) => trace!("connection monitor channel full"),
                TrySendError::Closed(_) => trace!("connection monitor task is unavailable"),
            }
        }
        AfterHandshakeOutcome::Accept
    }
}

impl Monitor {
    pub fn new() -> Self {
        let connections = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let (tx, rx) = mpsc::channel(MONITOR_CHANNEL_CAPACITY);
        let task_connections = connections.clone();
        let task = tokio::spawn(Self::run(task_connections, rx).instrument(info_span!("watcher")));
        Self {
            connections,
            tx,
            _task: Arc::new(AbortOnDropHandle::new(task)),
        }
    }

    async fn run(
        connections: Arc<tokio::sync::Mutex<Vec<TrackedConnection>>>,
        mut rx: Receiver<ObservedConnection>,
    ) {
        let mut tasks = JoinSet::new();
        let mut next_connection_id = 1u64;

        loop {
            tokio::select! {
                Some(ObservedConnection { alpn, remote_id, side, handle }) = rx.recv() => {
                    let connection_id = next_connection_id;
                    next_connection_id = next_connection_id.saturating_add(1);
                    connections.lock().await.push(TrackedConnection {
                        connection_id,
                        alpn: Alpn::from_bytes(&alpn),
                        remote_id,
                        side,
                        handle: handle.clone(),
                    });

                    let connections = connections.clone();
                    tasks.spawn(async move {
                        let closed = handle.closed().await;
                        trace!(
                            connection_id,
                            remote_id = %remote_id,
                            side = ?side,
                            closed = ?closed.as_ref().map(|closed| &closed.reason),
                            "connection closed"
                        );
                        connections.lock().await.retain(|connection| connection.connection_id != connection_id);
                    }.instrument(tracing::Span::current()));
                }
                Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                    if let Err(error) = result {
                        warn!(?error, "connection close watcher task failed");
                    }
                }
                else => break,
            }
        }
    }

    pub async fn get_status(&self) -> ConnectionMonitorState {
        let mut connections = self.connections.lock().await;
        let mut stale = Vec::new();
        let open_connections = connections
            .iter()
            .filter_map(|connection| {
                let Some(handle) = connection.handle.upgrade() else {
                    stale.push(connection.connection_id);
                    return None;
                };

                let paths = handle.paths();
                let selected_path = paths.iter().find(|path| path.is_selected());
                let selected_address = selected_path
                    .as_ref()
                    .map(|path| format_transport_addr(path.remote_addr()));
                let rtt_ms = selected_path
                    .as_ref()
                    .map(|path| path.rtt())
                    .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64);

                Some(OpenConnection {
                    connection_id: connection.connection_id,
                    alpn: connection.alpn,
                    remote_id: connection.remote_id,
                    side: connection.side,
                    selected_address,
                    rtt_ms,
                })
            })
            .collect();

        if !stale.is_empty() {
            connections.retain(|connection| !stale.contains(&connection.connection_id));
        }

        ConnectionMonitorState { open_connections }
    }
}

impl Default for Monitor {
    fn default() -> Self {
        Self::new()
    }
}

/// Attempt counters behind aggregate and bounded per-key diagnostics.
#[derive(Debug)]
struct PoolCounters {
    dials: AtomicU64,
    cooldown_hits: AtomicU64,
    cooldown_records: AtomicU64,
    cooldown_expiries: AtomicU64,
    by_key: Mutex<HashMap<ConnectionKey, KeyCounters>>,
    capacity: usize,
}

#[derive(Debug, Default)]
struct KeyCounters {
    dials: u64,
    cooldown_hits: u64,
    cooldown_records: u64,
    cooldown_expiries: u64,
}

impl PoolCounters {
    fn new(capacity: usize) -> Self {
        Self {
            dials: AtomicU64::new(0),
            cooldown_hits: AtomicU64::new(0),
            cooldown_records: AtomicU64::new(0),
            cooldown_expiries: AtomicU64::new(0),
            by_key: Mutex::new(HashMap::new()),
            capacity,
        }
    }

    fn update_key(&self, key: ConnectionKey, update: impl FnOnce(&mut KeyCounters)) {
        if self.capacity == 0 {
            return;
        }
        let mut by_key = self.by_key.lock();
        if !by_key.contains_key(&key) && by_key.len() >= self.capacity {
            let Some(oldest) = by_key.keys().next().copied() else {
                return;
            };
            by_key.remove(&oldest);
        }
        update(by_key.entry(key).or_default());
    }

    fn record_dial(&self, key: ConnectionKey) {
        self.dials.fetch_add(1, Ordering::Relaxed);
        self.update_key(key, |counts| counts.dials += 1);
    }

    fn record_hit(&self, key: ConnectionKey) {
        self.cooldown_hits.fetch_add(1, Ordering::Relaxed);
        self.update_key(key, |counts| counts.cooldown_hits += 1);
    }

    fn record_failure(&self, key: ConnectionKey) {
        self.cooldown_records.fetch_add(1, Ordering::Relaxed);
        self.update_key(key, |counts| counts.cooldown_records += 1);
    }

    fn record_expiry(&self, key: ConnectionKey) {
        self.cooldown_expiries.fetch_add(1, Ordering::Relaxed);
        self.update_key(key, |counts| counts.cooldown_expiries += 1);
    }

    fn counts_for(&self, key: ConnectionKey) -> PoolCounts {
        let by_key = self.by_key.lock();
        let Some(counts) = by_key.get(&key) else {
            return PoolCounts::default();
        };
        PoolCounts {
            dials: counts.dials,
            cooldown_hits: counts.cooldown_hits,
            cooldown_records: counts.cooldown_records,
            cooldown_expiries: counts.cooldown_expiries,
        }
    }
}

impl Default for PoolCounters {
    fn default() -> Self {
        Self::new(0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct ConnectionKey {
    node_id: NodeId,
    alpn: Alpn,
}

enum ActorMessage {
    RequestLease(RequestLease),
    ConnectionIdle {
        key: ConnectionKey,
    },
    ConnectionClosed {
        key: ConnectionKey,
    },
    ConnectionFailed {
        key: ConnectionKey,
        error: PoolConnectError,
    },
    ConnectionReady {
        key: ConnectionKey,
    },
    ClearFailures {
        node_id: NodeId,
    },
    #[cfg(feature = "test-hooks")]
    LimitDials {
        node_id: NodeId,
        limit: Duration,
    },
    #[cfg(test)]
    Barrier(oneshot::Sender<()>),
    #[cfg(test)]
    Hold {
        ready: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    },
    Shutdown,
}

struct Actor {
    rx: Receiver<ActorMessage>,
    connections: HashMap<ConnectionKey, Sender<RequestLease>>,
    idle: VecDeque<ConnectionKey>,
    failures: FailureCache,
    #[cfg(feature = "test-hooks")]
    dial_limits: HashMap<NodeId, Duration>,
    context: Arc<PoolContext>,
}

impl Actor {
    fn new(
        endpoint: Endpoint,
        options: ConnectionPoolOptions,
        counters: Arc<PoolCounters>,
    ) -> (Self, Sender<ActorMessage>) {
        let (tx, rx) = mpsc::channel(256);
        let request_timeout = options.connect_timeout;
        let failures = FailureCache::new(
            options.failure_cooldown,
            options.max_connections,
            counters.clone(),
        );
        let context = Arc::new(PoolContext {
            endpoint,
            options,
            owner: ConnectionPool {
                tx: tx.clone(),
                request_timeout,
                counters,
            },
        });
        (
            Self {
                rx,
                connections: HashMap::new(),
                idle: VecDeque::new(),
                failures,
                #[cfg(feature = "test-hooks")]
                dial_limits: HashMap::new(),
                context,
            },
            tx,
        )
    }

    async fn run(mut self) {
        while let Some(message) = self.rx.recv().await {
            match message {
                ActorMessage::RequestLease(request) => self.handle_request(request),
                ActorMessage::ConnectionIdle { key } => self.add_idle(key),
                ActorMessage::ConnectionClosed { key } => self.remove_connection(key),
                ActorMessage::ConnectionFailed { key, error } => {
                    self.failures.record(key, error, Instant::now());
                    self.remove_connection(key);
                }
                ActorMessage::ConnectionReady { key } => self.failures.clear(&key),
                ActorMessage::ClearFailures { node_id } => self.failures.clear_node(node_id),
                #[cfg(feature = "test-hooks")]
                ActorMessage::LimitDials { node_id, limit } => {
                    self.dial_limits.insert(node_id, limit);
                }
                #[cfg(test)]
                ActorMessage::Barrier(done) => {
                    let _ = done.send(());
                }
                #[cfg(test)]
                ActorMessage::Hold { ready, release } => {
                    let _ = ready.send(());
                    let _ = release.await;
                }
                ActorMessage::Shutdown => break,
            }
        }
        self.connections.clear();
        self.idle.clear();
        self.failures.entries.clear();
    }

    /// Never waits on a connection queue, whose task may be waiting to post to this actor.
    fn handle_request(&mut self, mut request: RequestLease) {
        let key = request.key;
        self.remove_idle(key);

        if let Some(connection_tx) = self.connections.get(&key) {
            match connection_tx.try_send(request) {
                Ok(()) => return,
                Err(TrySendError::Full(request)) => {
                    let _ = request.tx.send(LeaseReply::Enqueue(connection_tx.clone()));
                    return;
                }
                Err(TrySendError::Closed(returned)) => {
                    request = returned;
                    self.remove_connection(key);
                }
            }
        }

        if let Some(error) = self.failures.hit(&key, Instant::now()) {
            debug!(
                peer = %key.node_id,
                alpn = %key.alpn,
                outcome = "cooldown_hit",
                "suppressing dial to a recently unreachable peer"
            );
            let _ = request.tx.send(LeaseReply::Done(Err(error)));
            return;
        }

        if self.connections.len() >= self.context.options.max_connections {
            if let Some(idle) = self.idle.pop_front() {
                trace!(
                    peer = %idle.node_id,
                    alpn = %idle.alpn,
                    "evicting oldest idle pooled connection"
                );
                self.remove_connection(idle);
            } else {
                let _ = request
                    .tx
                    .send(LeaseReply::Done(Err(PoolConnectError::TooManyConnections)));
                return;
            }
        }

        let (connection_tx, connection_rx) = mpsc::channel(CONNECTION_QUEUE_CAPACITY);
        self.connections.insert(key, connection_tx.clone());

        let limit = self.context.options.connect_timeout;
        #[cfg(feature = "test-hooks")]
        let limit = self.dial_limits.get(&key.node_id).copied().unwrap_or(limit);
        let context = self.context.clone();
        tokio::spawn(async move {
            context
                .run_connection_actor(key, limit, connection_rx)
                .await;
        });

        if connection_tx.try_send(request).is_err() {
            self.remove_connection(key);
        }
    }

    fn add_idle(&mut self, key: ConnectionKey) {
        self.remove_idle(key);
        if self.connections.contains_key(&key) {
            self.idle.push_back(key);
        }
    }

    fn remove_idle(&mut self, key: ConnectionKey) {
        self.idle.retain(|candidate| *candidate != key);
    }

    fn remove_connection(&mut self, key: ConnectionKey) {
        self.connections.remove(&key);
        self.remove_idle(key);
    }
}

#[derive(Debug)]
struct FailureCache {
    entries: HashMap<ConnectionKey, FailureEntry>,
    cooldown: Duration,
    capacity: usize,
    counters: Arc<PoolCounters>,
}

impl FailureCache {
    fn new(cooldown: Duration, capacity: usize, counters: Arc<PoolCounters>) -> Self {
        Self {
            entries: HashMap::new(),
            cooldown,
            capacity,
            counters,
        }
    }

    fn record(&mut self, key: ConnectionKey, error: PoolConnectError, now: Instant) {
        if self.cooldown.is_zero() || self.capacity == 0 || !cooldown_eligible(&error) {
            return;
        }
        self.evict(now);
        self.entries.insert(
            key,
            FailureEntry {
                error,
                recorded: now,
                expires: now + self.cooldown,
            },
        );
        self.counters.record_failure(key);
    }

    /// Returns the cached error while the key is still cooling. An expired entry
    /// is dropped here, so exactly one caller re-probes after expiry.
    fn hit(&mut self, key: &ConnectionKey, now: Instant) -> Option<PoolConnectError> {
        let entry = self.entries.get(key)?;
        if entry.expires > now {
            self.counters.record_hit(*key);
            return Some(entry.error.clone());
        }
        self.entries.remove(key);
        self.counters.record_expiry(*key);
        None
    }

    fn clear(&mut self, key: &ConnectionKey) {
        self.entries.remove(key);
    }

    fn clear_node(&mut self, node_id: NodeId) {
        self.entries.retain(|key, _| key.node_id != node_id);
    }

    /// Keeps the retained failures inside the pool's connection bound, dropping
    /// expired entries before the oldest live one.
    fn evict(&mut self, now: Instant) {
        if self.entries.len() < self.capacity {
            return;
        }
        self.entries.retain(|_, entry| entry.expires > now);
        while self.entries.len() >= self.capacity {
            let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.recorded)
                .map(|(key, _)| *key)
            else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }
}

#[derive(Debug, Clone)]
struct FailureEntry {
    error: PoolConnectError,
    recorded: Instant,
    expires: Instant,
}

struct RequestLease {
    key: ConnectionKey,
    tx: oneshot::Sender<LeaseReply>,
}

enum LeaseReply {
    Done(std::result::Result<ConnectionLease, PoolConnectError>),
    /// The connection queue was full, so the requester waits for space itself.
    Enqueue(Sender<RequestLease>),
}

struct PoolContext {
    endpoint: Endpoint,
    options: ConnectionPoolOptions,
    owner: ConnectionPool,
}

impl PoolContext {
    async fn run_connection_actor(
        self: Arc<Self>,
        key: ConnectionKey,
        dial_limit: Duration,
        mut rx: Receiver<RequestLease>,
    ) {
        self.owner.counters.record_dial(key);
        let connect = async {
            self.endpoint
                .connect(key.node_id, key.alpn.as_bytes())
                .await
                .map_err(|error| PoolConnectError::Connection(error.to_string()))
        };
        let state = match tokio::time::timeout(dial_limit, connect).await {
            Ok(result) => result,
            Err(_) => Err(PoolConnectError::Timeout),
        };

        match &state {
            Err(error) => {
                debug!(
                    peer = %key.node_id,
                    alpn = %key.alpn,
                    error = %error,
                    outcome = if cooldown_eligible(error) { "dial_failed_cooled" } else { "dial_failed" },
                    "pooled connection attempt failed"
                );
                let _ = self.owner.record_failure(key, error.clone()).await;
            }
            Ok(_) => {
                let _ = self.owner.connection_ready(key).await;
            }
        }

        let counter = ConnectionCounter::new();
        let mut idle_timer = Box::pin(tokio::time::sleep(Duration::from_secs(IDLE_TIMER_SECS)));
        let mut idle_timer_active = false;

        let mut close_fut = state.as_ref().ok().map(|connection| {
            let connection = connection.clone();
            Box::pin(async move {
                let _ = connection.closed().await;
            }) as Pin<Box<dyn Future<Output = ()> + Send>>
        });

        loop {
            tokio::select! {
                biased;

                maybe_request = rx.recv() => {
                    let Some(request) = maybe_request else { break };
                    match &state {
                        Ok(connection) => {
                            idle_timer_active = false;
                            let lease = ConnectionLease::new(connection.clone(), counter.get_one());
                            trace!(
                                peer = %key.node_id,
                                alpn = %key.alpn,
                                active_leases = counter.current(),
                                "handing out pooled connection lease"
                            );
                            let _ = request.tx.send(LeaseReply::Done(Ok(lease)));
                        }
                        Err(error) => {
                            let _ = request.tx.send(LeaseReply::Done(Err(error.clone())));
                        }
                    }
                }

                _ = async {
                    if let Some(close_fut) = close_fut.as_mut() {
                        close_fut.as_mut().await;
                    }
                }, if close_fut.is_some() => {
                    close_fut = None;
                    let _ = self.owner.close_key(key).await;
                }

                _ = counter.notified() => {
                    if counter.is_idle() {
                        trace!(peer = %key.node_id, alpn = %key.alpn, "pooled connection is idle");
                        if self.owner.idle(key).await.is_err() {
                            break;
                        }
                        idle_timer_active = true;
                        idle_timer.as_mut().reset(Instant::now() + self.options.idle_timeout);
                    }
                }

                _ = &mut idle_timer, if idle_timer_active => {
                    trace!(peer = %key.node_id, alpn = %key.alpn, "pooled connection idle timeout expired");
                    idle_timer_active = false;
                    let _ = self.owner.close_key(key).await;
                }
            }
        }

        // A closed connection keeps the peer's reason; closing it again would replace it.
        if let Ok(connection) = state
            && connection.close_reason().is_none()
        {
            let reason = if counter.is_idle() { b"idle" } else { b"drop" };
            connection.close(0u32.into(), reason);
        }
    }
}

#[derive(Debug, Clone)]
struct ConnectionCounter {
    inner: Arc<ConnectionCounterInner>,
}

impl ConnectionCounter {
    fn new() -> Self {
        Self {
            inner: Arc::new(ConnectionCounterInner {
                count: AtomicUsize::new(0),
                notify: Notify::new(),
            }),
        }
    }

    fn current(&self) -> usize {
        self.inner.count.load(Ordering::SeqCst)
    }

    fn get_one(&self) -> ActiveConnectionLease {
        self.inner.count.fetch_add(1, Ordering::SeqCst);
        ActiveConnectionLease {
            inner: self.inner.clone(),
        }
    }

    fn is_idle(&self) -> bool {
        self.inner.count.load(Ordering::SeqCst) == 0
    }

    fn notified(&self) -> impl Future<Output = ()> + '_ {
        self.inner.notify.notified()
    }
}

#[derive(Debug)]
struct ConnectionCounterInner {
    count: AtomicUsize,
    notify: Notify,
}

#[derive(Debug)]
struct ActiveConnectionLease {
    inner: Arc<ConnectionCounterInner>,
}

impl Drop for ActiveConnectionLease {
    fn drop(&mut self) {
        if self.inner.count.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.inner.notify.notify_waiters();
        }
    }
}

#[derive(Debug)]
struct ObservedConnection {
    alpn: Vec<u8>,
    remote_id: NodeId,
    side: Side,
    handle: WeakConnectionHandle,
}

#[derive(Debug, Clone)]
struct TrackedConnection {
    connection_id: u64,
    alpn: Option<Alpn>,
    remote_id: NodeId,
    side: Side,
    handle: WeakConnectionHandle,
}

/// Only a transport-connect failure or a connect timeout is evidence about
/// reachability. Shutdown, local capacity, and caller-side failures say nothing
/// about the peer and must never start a cooldown.
fn cooldown_eligible(error: &PoolConnectError) -> bool {
    matches!(
        error,
        PoolConnectError::Connection(_) | PoolConnectError::Timeout
    )
}

fn format_transport_addr(addr: &TransportAddr) -> String {
    match addr {
        TransportAddr::Ip(addr) => addr.to_string(),
        TransportAddr::Relay(url) => url.to_string(),
        _ => format!("{addr:?}"),
    }
}

#[cfg(test)]
#[path = "connection_pool_tests.rs"]
mod tests;
