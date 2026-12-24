//! Opens and accepts peer streams: admission, connection budgets, loopback and stream types.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::alpn::{ADMISSION_CLOSE, Alpn, AlpnRole, MEMBERSHIP_CLOSE};
use aruna_core::id::NodeId;
use aruna_core::metrics::{HandshakeFailure, PeerKind, PeerMetrics, StreamOutcome};
use aruna_core::structs::identity::realm::RealmNodeKind;
use iroh::Endpoint;
use iroh::endpoint::{ClosedStream, Connection, ReadError, ReadToEndError, VarInt};
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, DuplexStream, ReadBuf};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::watch;
use tokio::sync::{Semaphore, SetOnce};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, field, info_span, trace, warn};

use crate::connection_pool::{ConnectionLease, ConnectionPool, PoolConnectError};
use crate::device_limits::{DeviceLimiter, DeviceLimits, DevicePermit, DeviceRefusal};
use crate::document_sync::DocumentSyncService;
use crate::error::{NetError, Result};
use crate::telemetry::{record_selected_path, warn_iroh_phase, warn_iroh_request};
use aruna_core::telemetry::{duration_ms, record_duration_ms};

const STREAM_IO_TIMEOUT: Duration = Duration::from_secs(10);
const INBOUND_CONNECTION_LIMIT: usize = 256;
const CONNECTION_PEER_LIMIT: usize = 8;
const INBOUND_IDLE_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const INBOUND_CONNECTION_LIFETIME: Duration = Duration::from_secs(6 * 60 * 60);

/// Configured node kind per realm key, shared with every subsystem that has to
/// apply the ALPN x kind matrix. One writer: the realm-config refresh.
pub type PeerKinds = Arc<RwLock<BTreeMap<NodeId, RealmNodeKind>>>;

/// Pipe capacity per direction of an in-process stream.
const LOOPBACK_PIPE_SIZE: usize = 64 * 1024;

pub struct StreamsService {
    connection_pool: ConnectionPool,
    loopback: LoopbackService,
}

impl StreamsService {
    pub fn new(connection_pool: ConnectionPool) -> Self {
        Self {
            connection_pool,
            loopback: LoopbackService::new(),
        }
    }

    pub(crate) fn open_loopback(
        &self,
        alpn: Alpn,
        node_id: NodeId,
        stream_handler: &mpsc::Sender<(Alpn, BiStream, NodeId)>,
    ) -> Result<BiStream> {
        self.loopback.open(alpn, node_id, stream_handler)
    }

    /// Closes the loopback admission for good: new same-node dials fail and
    /// every live local pipe half wakes with a broken pipe. Idempotent.
    pub(crate) fn close_loopback(&self) {
        self.loopback.close();
    }

    #[tracing::instrument(
        name = "iroh.stream.open.request",
        level = "debug",
        skip(self),
        fields(peer = %node_id, alpn = %alpn)
    )]
    pub async fn open(&self, node_id: NodeId, alpn: Alpn) -> Result<BiStream> {
        let connection_pool = self.connection_pool.clone();
        let span = info_span!(
            "iroh.stream.open",
            "otel.kind" = "client",
            "otel.status_code" = field::Empty,
            "otel.status_description" = field::Empty,
            "network.transport" = "quic",
            "iroh.connect_ms" = field::Empty,
            "iroh.open_bi_ms" = field::Empty,
            "iroh.total_ms" = field::Empty,
            "iroh.selected_address" = field::Empty,
            "iroh.rtt_ms" = field::Empty,
            peer = %node_id,
            alpn = %alpn,
        );

        async move {
            let span = Span::current();
            let total_started = Instant::now();

            let connect_started = Instant::now();
            let conn = match connection_pool.get_or_connect(node_id, alpn).await {
                Ok(conn) => {
                    let elapsed = connect_started.elapsed();
                    record_duration_ms(&span, "iroh.connect_ms", elapsed);
                    warn_iroh_phase("stream.open", "connect", elapsed);
                    trace!(
                        event = "iroh.stream.open_phase",
                        peer = %node_id,
                        alpn = %alpn,
                        iroh_phase = "connect",
                        duration_ms = duration_ms(elapsed),
                        "Completed Iroh stream open phase"
                    );
                    conn
                }
                Err(error) => {
                    let elapsed = connect_started.elapsed();
                    record_duration_ms(&span, "iroh.connect_ms", elapsed);
                    span.record("otel.status_code", "ERROR");
                    span.record("otel.status_description", field::display(error.to_string()));
                    warn!(
                        event = "iroh.stream.connect_failed",
                        peer = %node_id,
                        alpn = %alpn,
                        duration_ms = duration_ms(elapsed),
                        error = %error,
                        "Iroh stream connect failed"
                    );
                    return Err(match error {
                        PoolConnectError::TooManyConnections | PoolConnectError::Shutdown => {
                            NetError::LocalUnavailable(error.to_string())
                        }
                        PoolConnectError::Timeout | PoolConnectError::Connection(_) => {
                            NetError::Connection(error.to_string())
                        }
                    });
                }
            };

            record_selected_path(&span, &conn);

            let open_started = Instant::now();
            let stream = match tokio::time::timeout(STREAM_IO_TIMEOUT, conn.open_bi()).await {
                Ok(Ok(stream)) => {
                    let elapsed = open_started.elapsed();
                    record_duration_ms(&span, "iroh.open_bi_ms", elapsed);
                    warn_iroh_phase("stream.open", "open_bi", elapsed);
                    trace!(
                        event = "iroh.stream.open_phase",
                        peer = %node_id,
                        alpn = %alpn,
                        iroh_phase = "open_bi",
                        duration_ms = duration_ms(elapsed),
                        "Completed Iroh stream open phase"
                    );
                    BiStream(
                        SendStream::Remote(stream.0),
                        RecvStream::Remote(stream.1),
                        Some(conn),
                    )
                }
                Ok(Err(error)) => {
                    let elapsed = open_started.elapsed();
                    record_duration_ms(&span, "iroh.open_bi_ms", elapsed);
                    span.record("otel.status_code", "ERROR");
                    span.record("otel.status_description", field::display(error.to_string()));
                    warn!(
                        event = "iroh.stream.open_bi_failed",
                        peer = %node_id,
                        alpn = %alpn,
                        duration_ms = duration_ms(elapsed),
                        error = %error,
                        "Iroh bidirectional stream open failed"
                    );
                    return Err(NetError::Stream(error.to_string()));
                }
                Err(error) => {
                    let elapsed = open_started.elapsed();
                    record_duration_ms(&span, "iroh.open_bi_ms", elapsed);
                    span.record("otel.status_code", "ERROR");
                    span.record("otel.status_description", field::display(error.to_string()));
                    warn!(
                        event = "iroh.stream.open_bi_timeout",
                        peer = %node_id,
                        alpn = %alpn,
                        duration_ms = duration_ms(elapsed),
                        timeout_ms = duration_ms(STREAM_IO_TIMEOUT),
                        error = %error,
                        "Iroh bidirectional stream open timed out"
                    );
                    return Err(NetError::Stream(error.to_string()));
                }
            };

            let total_elapsed = total_started.elapsed();
            record_duration_ms(&span, "iroh.total_ms", total_elapsed);
            warn_iroh_request("stream.open", total_elapsed);
            span.record("otel.status_code", "OK");
            trace!(
                event = "iroh.stream.open_completed",
                peer = %node_id,
                alpn = %alpn,
                duration_ms = duration_ms(total_elapsed),
                "Opened Iroh stream"
            );
            Ok(stream)
        }
        .instrument(span)
        .await
    }
}

impl std::fmt::Debug for StreamsService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamsService").finish()
    }
}

#[tracing::instrument(
    name = "iroh.stream.accept_loop",
    level = "debug",
    skip(endpoint, dht_handler, stream_handler, shutdown, inbound_ready)
)]
pub async fn run_accept_loop(
    endpoint: Endpoint,
    dht_handler: mpsc::Sender<(
        iroh::endpoint::SendStream,
        iroh::endpoint::RecvStream,
        NodeId,
    )>,
    stream_handler: mpsc::Sender<(Alpn, BiStream, NodeId)>,
    document_sync: std::sync::Arc<DocumentSyncService>,
    inbound_admission: InboundAdmission,
    shutdown: CancellationToken,
    inbound_ready: Arc<SetOnce<()>>,
) {
    let inbound_budget = Arc::new(InboundConnectionBudget::for_admission(&inbound_admission));
    let handshake_budget = Arc::new(Semaphore::new(INBOUND_CONNECTION_LIMIT));
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };

                let dht_handler = dht_handler.clone();
                let stream_handler = stream_handler.clone();
                let document_sync = document_sync.clone();
                let inbound_admission = inbound_admission.clone();
                let inbound_budget = inbound_budget.clone();
                let inbound_ready = inbound_ready.clone();
                let shutdown = shutdown.clone();
                let Ok(handshake_permit) = handshake_budget.clone().try_acquire_owned() else {
                    warn!("Dropping inbound Iroh connection: handshake limit reached");
                    inbound_admission.metrics.record_handshake(HandshakeFailure::Limit);
                    incoming.refuse();
                    continue;
                };

                tokio::spawn(async move {
                    let metrics = inbound_admission.metrics.clone();
                    let accepting = match incoming.accept() {
                        Ok(accepting) => accepting,
                        Err(_) => {
                            metrics.record_handshake(HandshakeFailure::Error);
                            return;
                        }
                    };

                    let conn = match tokio::time::timeout(STREAM_IO_TIMEOUT, accepting).await {
                        Ok(Ok(conn)) => conn,
                        Ok(Err(err)) => {
                            warn!(error = %err, "Failed to accept incoming Iroh connection");
                            metrics.record_handshake(HandshakeFailure::Error);
                            return;
                        }
                        Err(err) => {
                            warn!(
                                error = %err,
                                timeout_ms = duration_ms(STREAM_IO_TIMEOUT),
                                "Timed out accepting incoming Iroh connection"
                            );
                            metrics.record_handshake(HandshakeFailure::Timeout);
                            return;
                        }
                    };

                    let alpn_bytes = conn.alpn().to_vec();
                    let peer_id = conn.remote_id();
                    let Some(alpn) = Alpn::from_bytes(&alpn_bytes) else {
                        warn!(
                            node_id = %peer_id,
                            "Dropping incoming connection with unknown ALPN"
                        );
                        metrics.record_handshake(HandshakeFailure::UnknownProtocol);
                        conn.close(0u32.into(), b"unknown ALPN");
                        return;
                    };
                    let known_peer = inbound_admission.allows_peer(peer_id);
                    if !known_peer && inbound_admission.materialized() {
                        warn!(
                            node_id = %peer_id,
                            "Dropping inbound Iroh connection: realm admission rejected"
                        );
                        metrics.record_stream(alpn, StreamOutcome::RefusedUntrusted);
                        conn.close(0u32.into(), ADMISSION_CLOSE.as_bytes());
                        return;
                    }
                    if !inbound_admission.allows_alpn(peer_id, alpn) {
                        warn!(
                            node_id = %peer_id,
                            alpn = %alpn,
                            "Dropping inbound Iroh connection: node kind refuses this protocol"
                        );
                        metrics.record_stream(alpn, StreamOutcome::RefusedUntrusted);
                        conn.close(0u32.into(), b"node kind");
                        return;
                    }
                    // A provisional session takes the same budget as an admitted
                    // one so one unknown identity cannot starve inbound admission.
                    drop(handshake_permit);
                    let Some(mut permit) = inbound_budget.acquire() else {
                        warn!("Dropping inbound Iroh connection: connection limit reached");
                        metrics.record_stream(alpn, StreamOutcome::RefusedBudget);
                        conn.close(0u32.into(), b"connection limit");
                        return;
                    };
                    if !permit.admit(peer_id) {
                        warn!(
                            node_id = %peer_id,
                            "Dropping inbound Iroh connection: peer limit reached"
                        );
                        metrics.record_stream(alpn, StreamOutcome::RefusedBudget);
                        conn.close(0u32.into(), b"peer limit");
                        return;
                    }

                    if alpn != Alpn::Dht {
                        tokio::select! {
                            biased;
                            _ = shutdown.cancelled() => {
                                metrics.record_stream(alpn, StreamOutcome::Dropped);
                                return;
                            }
                            _ = conn.closed() => {
                                metrics.record_stream(alpn, StreamOutcome::Dropped);
                                return;
                            }
                            ready = wait_ready(&inbound_ready, known_peer) => if !ready {
                                warn!(
                                    node_id = %peer_id,
                                    timeout_ms = duration_ms(STREAM_IO_TIMEOUT),
                                    "Dropping inbound Iroh connection: inbound streams not ready"
                                );
                                metrics.record_stream(alpn, StreamOutcome::RefusedUntrusted);
                                conn.close(0u32.into(), b"not ready");
                                return;
                            }
                        }
                    }

                    if known_peer || inbound_admission.materialized() {
                        run_admitted(
                            conn,
                            alpn,
                            dht_handler,
                            stream_handler,
                            document_sync,
                            peer_id,
                            inbound_admission,
                        )
                        .await;
                        return;
                    }

                    warn!(
                        node_id = %peer_id,
                        alpn = %alpn,
                        timeout_ms = duration_ms(STREAM_IO_TIMEOUT),
                        "Serving provisional inbound Iroh session"
                    );
                    let timeout_conn = conn.clone();
                    let admitted_conn = conn.clone();
                    let mut materialized = inbound_admission.materialized_watch();
                    let mut provisional = Box::pin(tokio::time::timeout(
                        STREAM_IO_TIMEOUT,
                        run_connection(
                            conn,
                            alpn,
                            dht_handler.clone(),
                            stream_handler.clone(),
                            document_sync.clone(),
                            peer_id,
                            metrics.clone(),
                        ),
                    ));
                    let materialized_now = tokio::select! {
                        result = &mut provisional => {
                            if result.is_err() {
                                warn!(
                                    node_id = %peer_id,
                                    alpn = %alpn,
                                    timeout_ms = duration_ms(STREAM_IO_TIMEOUT),
                                    "Timed out provisional inbound Iroh session"
                                );
                                timeout_conn.close(0u32.into(), b"provisional timeout");
                            }
                            false
                        }
                        _ = async {
                            loop {
                                if *materialized.borrow() {
                                    break;
                                }
                                if materialized.changed().await.is_err() {
                                    break;
                                }
                            }
                        } => true,
                    };
                    drop(provisional);
                    if materialized_now {
                        // The fresh config decides: an admitted peer keeps its
                        // session; run_admitted closes the connection for others.
                        run_admitted(
                            admitted_conn,
                            alpn,
                            dht_handler,
                            stream_handler,
                            document_sync,
                            peer_id,
                            inbound_admission,
                        )
                        .await;
                    }
                });
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct InboundAdmission {
    realm_peers: Arc<RwLock<Vec<NodeId>>>,
    admitted_peers: Arc<RwLock<Vec<NodeId>>>,
    bootstrap_peers: Arc<RwLock<BTreeSet<NodeId>>>,
    peer_kinds: PeerKinds,
    local_kind: Arc<RwLock<Option<RealmNodeKind>>>,
    device_limiter: Arc<DeviceLimiter>,
    realm_config_materialized: Arc<AtomicBool>,
    materialized_signal: watch::Sender<bool>,
    membership_signal: watch::Sender<u64>,
    metrics: PeerMetrics,
}

impl InboundAdmission {
    pub fn new(
        realm_peers: Arc<RwLock<Vec<NodeId>>>,
        bootstrap_peers: impl IntoIterator<Item = NodeId>,
    ) -> Self {
        let (materialized_signal, _) = watch::channel(false);
        let (membership_signal, _) = watch::channel(0);
        Self {
            realm_peers,
            admitted_peers: Arc::new(RwLock::new(Vec::new())),
            bootstrap_peers: Arc::new(RwLock::new(bootstrap_peers.into_iter().collect())),
            peer_kinds: Arc::new(RwLock::new(BTreeMap::new())),
            local_kind: Arc::new(RwLock::new(None)),
            device_limiter: Arc::new(DeviceLimiter::default()),
            realm_config_materialized: Arc::new(AtomicBool::new(false)),
            materialized_signal,
            membership_signal,
            metrics: PeerMetrics::default(),
        }
    }

    /// The inbound stream, handshake and connected peer metrics this admission records.
    pub(crate) fn metrics(&self) -> &PeerMetrics {
        &self.metrics
    }

    /// Every registered realm node, User kind included: user nodes forward
    /// metadata and job-control requests. Sync trust stays with `realm_peers`.
    pub(crate) fn set_admitted(&self, peers: Vec<NodeId>) {
        *self.admitted_peers.write() = peers;
    }

    /// Configured kind of every other realm node plus this node's own kind.
    /// Both halves come from the same realm-config refresh that publishes the
    /// membership bump, so a kind change re-runs the live connection check.
    pub(crate) fn set_kinds(
        &self,
        local: Option<RealmNodeKind>,
        peers: BTreeMap<NodeId, RealmNodeKind>,
    ) {
        *self.peer_kinds.write() = peers;
        *self.local_kind.write() = local;
    }

    /// Shared handle for subsystems outside the accept loop that apply the same
    /// node-kind boundary.
    pub(crate) fn peer_kinds(&self) -> PeerKinds {
        self.peer_kinds.clone()
    }

    /// Publishes the realm's per-device limits, which come from the same config
    /// refresh as the kinds they are keyed by.
    pub(crate) fn set_device_limits(&self, limits: DeviceLimits) {
        self.device_limiter.configure(limits);
    }

    /// Charges one inbound stream from a user device against its configured
    /// budget. A realm node is never charged: its volume is bounded by the
    /// responsibilities its kind carries.
    pub(crate) fn admit_stream(
        &self,
        peer: NodeId,
    ) -> std::result::Result<Option<DevicePermit>, DeviceRefusal> {
        if self
            .peer_kinds
            .read()
            .get(&peer)
            .is_none_or(RealmNodeKind::is_sync_eligible)
        {
            return Ok(None);
        }
        self.device_limiter.admit(peer).map(Some)
    }

    fn allows_peer(&self, peer: NodeId) -> bool {
        if self.realm_peers.read().contains(&peer) || self.admitted_peers.read().contains(&peer) {
            return true;
        }
        !self.realm_config_materialized.load(Ordering::Acquire)
            && self.bootstrap_peers.read().contains(&peer)
    }

    /// Both endpoints must be allowed to speak `alpn`: this node must serve it
    /// and the dialing key's kind must be allowed to open it here.
    fn allows_alpn(&self, peer: NodeId, alpn: Alpn) -> bool {
        if !self.local_serves(alpn) {
            return false;
        }
        alpn.permits(self.peer_kinds.read().get(&peer), AlpnRole::PeerInbound)
    }

    /// What this node's own kind accepts for itself.
    pub(crate) fn local_serves(&self, alpn: Alpn) -> bool {
        alpn.permits(self.local_kind.read().as_ref(), AlpnRole::LocalServe)
    }

    /// The outbound half of the matrix: what this node's own kind may dial.
    pub(crate) fn local_dials(&self, alpn: Alpn) -> bool {
        alpn.permits(self.local_kind.read().as_ref(), AlpnRole::LocalDial)
    }

    fn admits(&self, peer: NodeId, alpn: Alpn) -> bool {
        self.allows_peer(peer) && self.allows_alpn(peer, alpn)
    }

    pub(crate) fn add_bootstrap(&self, peer: NodeId) {
        let mut bootstrap_peers = self.bootstrap_peers.write();
        if !self.realm_config_materialized.load(Ordering::Acquire) {
            bootstrap_peers.insert(peer);
        }
    }

    pub(crate) fn mark_materialized(&self) {
        self.bootstrap_peers.write().clear();
        self.realm_config_materialized
            .store(true, Ordering::Release);
        self.materialized_signal.send_replace(true);
        self.membership_signal
            .send_modify(|generation| *generation = generation.saturating_add(1));
    }

    fn materialized(&self) -> bool {
        self.realm_config_materialized.load(Ordering::Acquire)
    }

    fn materialized_watch(&self) -> watch::Receiver<bool> {
        self.materialized_signal.subscribe()
    }

    fn membership_watch(&self) -> watch::Receiver<u64> {
        self.membership_signal.subscribe()
    }
}

/// Cancellation flag shared by every half of one in-process stream. Closing
/// the loopback wakes every task parked on a local read or write, so those
/// futures fail instead of waiting on a pipe whose peer will never run again.
#[derive(Debug, Default)]
pub struct StreamCancellation {
    cancelled: AtomicBool,
    wakers: Mutex<Vec<Waker>>,
}

impl StreamCancellation {
    fn new() -> Self {
        Self::default()
    }

    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        let wakers = std::mem::take(&mut *self.wakers.lock());
        for waker in wakers {
            waker.wake();
        }
    }

    /// True when already cancelled; otherwise registers the poll's waker so
    /// the next cancel wakes it. The check after the push closes the race with
    /// a cancel that lands between the first check and the registration.
    fn register(&self, waker: &Waker) -> bool {
        if self.cancelled() {
            return true;
        }
        {
            let mut wakers = self.wakers.lock();
            if !wakers.iter().any(|registered| registered.will_wake(waker)) {
                wakers.push(waker.clone());
            }
        }
        self.cancelled()
    }
}

/// Send half of a stream: an iroh stream to a peer, or one end of an
/// in-process pipe when the node dials itself. `finish` drops the pipe end,
/// which the reading side observes as end of stream.
#[derive(Debug)]
pub enum SendStream {
    Remote(iroh::endpoint::SendStream),
    Local(Option<DuplexStream>, Arc<StreamCancellation>),
}

impl SendStream {
    pub fn finish(&mut self) -> std::result::Result<(), ClosedStream> {
        match self {
            Self::Remote(stream) => stream.finish(),
            Self::Local(pipe, _) => {
                pipe.take();
                Ok(())
            }
        }
    }

    pub fn reset(&mut self, error_code: VarInt) -> std::result::Result<(), ClosedStream> {
        match self {
            Self::Remote(stream) => stream.reset(error_code),
            Self::Local(pipe, _) => {
                pipe.take();
                Ok(())
            }
        }
    }
}

impl AsyncWrite for SendStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Remote(stream) => AsyncWrite::poll_write(Pin::new(stream), cx, buf),
            Self::Local(Some(pipe), cancellation) => {
                if cancellation.cancelled() {
                    return Poll::Ready(Err(cancelled_pipe()));
                }
                match Pin::new(pipe).poll_write(cx, buf) {
                    Poll::Pending if cancellation.register(cx.waker()) => {
                        Poll::Ready(Err(cancelled_pipe()))
                    }
                    poll => poll,
                }
            }
            Self::Local(None, _) => Poll::Ready(Err(finished_pipe())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Remote(stream) => AsyncWrite::poll_flush(Pin::new(stream), cx),
            Self::Local(Some(pipe), _) => Pin::new(pipe).poll_flush(cx),
            Self::Local(None, _) => Poll::Ready(Err(finished_pipe())),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Remote(stream) => AsyncWrite::poll_shutdown(Pin::new(stream), cx),
            Self::Local(Some(pipe), _) => Pin::new(pipe).poll_shutdown(cx),
            Self::Local(None, _) => Poll::Ready(Ok(())),
        }
    }
}

/// Receive half of a stream; `stop` drops a pipe end so the writer sees a
/// broken pipe, like a stopped iroh stream.
#[derive(Debug)]
pub enum RecvStream {
    Remote(iroh::endpoint::RecvStream),
    Local(Option<DuplexStream>, Arc<StreamCancellation>),
}

impl RecvStream {
    pub fn stop(&mut self, error_code: VarInt) -> std::result::Result<(), ClosedStream> {
        match self {
            Self::Remote(stream) => stream.stop(error_code),
            Self::Local(pipe, _) => {
                pipe.take();
                Ok(())
            }
        }
    }

    /// Reads until end of stream; fails once more than `size_limit` bytes arrive.
    pub async fn read_to_end(
        &mut self,
        size_limit: usize,
    ) -> std::result::Result<Vec<u8>, ReadToEndError> {
        if let Self::Remote(stream) = self {
            return stream.read_to_end(size_limit).await;
        }
        let mut bytes = Vec::new();
        AsyncReadExt::take(&mut *self, (size_limit as u64).saturating_add(1))
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| ReadToEndError::Read(ReadError::ClosedStream))?;
        if bytes.len() > size_limit {
            return Err(ReadToEndError::TooLong);
        }
        Ok(bytes)
    }
}

impl AsyncRead for RecvStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Remote(stream) => AsyncRead::poll_read(Pin::new(stream), cx, buf),
            Self::Local(Some(pipe), cancellation) => {
                if cancellation.cancelled() {
                    return Poll::Ready(Err(cancelled_pipe()));
                }
                match Pin::new(pipe).poll_read(cx, buf) {
                    Poll::Pending if cancellation.register(cx.waker()) => {
                        Poll::Ready(Err(cancelled_pipe()))
                    }
                    poll => poll,
                }
            }
            Self::Local(None, _) => Poll::Ready(Ok(())),
        }
    }
}

#[derive(Debug)]
pub struct BiStream(
    pub SendStream,
    pub RecvStream,
    #[allow(dead_code)] pub(crate) Option<ConnectionLease>,
);

impl BiStream {
    /// Why the peer closed this stream's connection, once it has. A lost stream reports only
    /// that it was lost; the reason stays on the connection.
    pub fn close_reason(&self) -> Option<String> {
        self.2
            .as_ref()?
            .close_reason()
            .map(|reason| reason.to_string())
    }

    pub fn into_recv(self) -> impl AsyncRead + Send + Sync + Unpin + 'static {
        LeasedRecvStream {
            recv: self.1,
            _lease: self.2,
        }
    }
}

/// Lifetime owner of the loopback admission. One cancellation per dial is
/// shared by all four halves, so closing the service wakes every parked
/// stream; new dials are refused once it is closed.
#[derive(Debug, Default)]
pub(crate) struct LoopbackService {
    state: Mutex<LoopbackState>,
}

impl LoopbackService {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn open(
        &self,
        alpn: Alpn,
        node_id: NodeId,
        stream_handler: &mpsc::Sender<(Alpn, BiStream, NodeId)>,
    ) -> Result<BiStream> {
        let cancellation = {
            let mut state = self.state.lock();
            if state.closed {
                return Err(NetError::Stream("loopback admission is closed".to_string()));
            }
            state.live.retain(|live| live.strong_count() > 0);
            let cancellation = Arc::new(StreamCancellation::new());
            state.live.push(Arc::downgrade(&cancellation));
            cancellation
        };
        open_loopback(alpn, node_id, stream_handler, &cancellation)
    }

    /// Idempotent: closing again only re-asserts the closed state, so a
    /// resumed shutdown may repeat it.
    pub(crate) fn close(&self) {
        let live = {
            let mut state = self.state.lock();
            state.closed = true;
            std::mem::take(&mut state.live)
        };
        for weak in live {
            if let Some(cancellation) = weak.upgrade() {
                cancellation.cancel();
            }
        }
    }
}

/// Opens a stream to this node itself: one pipe per direction, and the far
/// end is queued to the inbound stream handler like an accepted stream. Both
/// ends share `cancellation`, so closing the loopback wakes parked halves.
pub(crate) fn open_loopback(
    alpn: Alpn,
    node_id: NodeId,
    stream_handler: &mpsc::Sender<(Alpn, BiStream, NodeId)>,
    cancellation: &Arc<StreamCancellation>,
) -> Result<BiStream> {
    let (outbound_send, inbound_recv) = tokio::io::duplex(LOOPBACK_PIPE_SIZE);
    let (inbound_send, outbound_recv) = tokio::io::duplex(LOOPBACK_PIPE_SIZE);
    let inbound = BiStream(
        SendStream::Local(Some(inbound_send), cancellation.clone()),
        RecvStream::Local(Some(inbound_recv), cancellation.clone()),
        None,
    );
    stream_handler
        .try_send((alpn, inbound, node_id))
        .map_err(|error| NetError::Stream(format!("loopback {alpn} stream not queued: {error}")))?;
    Ok(BiStream(
        SendStream::Local(Some(outbound_send), cancellation.clone()),
        RecvStream::Local(Some(outbound_recv), cancellation.clone()),
        None,
    ))
}

struct ConnectionTimers {
    idle: Pin<Box<tokio::time::Sleep>>,
    lifetime: Pin<Box<tokio::time::Sleep>>,
}

impl ConnectionTimers {
    fn new() -> Self {
        Self {
            idle: Box::pin(tokio::time::sleep(INBOUND_IDLE_TIMEOUT)),
            lifetime: Box::pin(tokio::time::sleep(INBOUND_CONNECTION_LIFETIME)),
        }
    }

    fn activity(&mut self) {
        self.idle
            .as_mut()
            .reset(tokio::time::Instant::now() + INBOUND_IDLE_TIMEOUT);
    }
}

#[derive(Debug, Default)]
struct InboundConnectionBudget {
    state: Mutex<InboundConnectionState>,
    peer_kinds: PeerKinds,
    metrics: PeerMetrics,
}

impl InboundConnectionBudget {
    /// A budget that reports connected peers by the kinds `admission` knows.
    fn for_admission(admission: &InboundAdmission) -> Self {
        Self {
            peer_kinds: admission.peer_kinds(),
            metrics: admission.metrics.clone(),
            ..Self::default()
        }
    }

    fn acquire(self: &Arc<Self>) -> Option<InboundConnectionPermit> {
        let mut state = self.state.lock();
        if state.global >= INBOUND_CONNECTION_LIMIT {
            return None;
        }
        state.global += 1;
        Some(InboundConnectionPermit {
            budget: self.clone(),
            peer: None,
        })
    }
}

#[derive(Debug, Default)]
struct InboundConnectionState {
    global: usize,
    per_peer: BTreeMap<NodeId, usize>,
    /// The kind a peer was counted under when its first connection was admitted.
    kinds: BTreeMap<NodeId, PeerKind>,
}

struct InboundConnectionPermit {
    budget: Arc<InboundConnectionBudget>,
    peer: Option<NodeId>,
}

impl InboundConnectionPermit {
    fn admit(&mut self, peer: NodeId) -> bool {
        let mut state = self.budget.state.lock();
        let held = state.per_peer.get(&peer).copied().unwrap_or(0);
        if held >= CONNECTION_PEER_LIMIT {
            return false;
        }
        if held == 0 {
            let kind = PeerKind::of(self.budget.peer_kinds.read().get(&peer));
            self.budget.metrics.peer_connected(kind);
            state.kinds.insert(peer, kind);
        }
        *state.per_peer.entry(peer).or_insert(0) += 1;
        self.peer = Some(peer);
        true
    }
}

impl Drop for InboundConnectionPermit {
    fn drop(&mut self) {
        let mut state = self.budget.state.lock();
        state.global = state.global.saturating_sub(1);
        if let Some(peer) = self.peer.take()
            && let Some(held) = state.per_peer.get_mut(&peer)
        {
            *held = held.saturating_sub(1);
            if *held == 0 {
                state.per_peer.remove(&peer);
                if let Some(kind) = state.kinds.remove(&peer) {
                    self.budget.metrics.peer_disconnected(kind);
                }
            }
        }
    }
}

#[derive(Debug, Default)]
struct LoopbackState {
    closed: bool,
    live: Vec<Weak<StreamCancellation>>,
}

struct LeasedRecvStream {
    recv: RecvStream,
    _lease: Option<ConnectionLease>,
}

impl AsyncRead for LeasedRecvStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().recv).poll_read(cx, buf)
    }
}

/// Waits until this node serves inbound streams; `false` when an unknown peer, which holds a
/// connection slot while it waits, waited `STREAM_IO_TIMEOUT` in vain.
async fn wait_ready(ready: &SetOnce<()>, known_peer: bool) -> bool {
    if known_peer {
        ready.wait().await;
        return true;
    }
    tokio::time::timeout(STREAM_IO_TIMEOUT, ready.wait())
        .await
        .is_ok()
}

async fn run_admitted(
    conn: Connection,
    alpn: Alpn,
    dht_handler: mpsc::Sender<(
        iroh::endpoint::SendStream,
        iroh::endpoint::RecvStream,
        NodeId,
    )>,
    stream_handler: mpsc::Sender<(Alpn, BiStream, NodeId)>,
    document_sync: std::sync::Arc<DocumentSyncService>,
    peer_id: NodeId,
    admission: InboundAdmission,
) {
    let close_conn = conn.clone();
    let mut membership = admission.membership_watch();
    if !admission.admits(peer_id, alpn) {
        admission
            .metrics
            .record_stream(alpn, StreamOutcome::RefusedUntrusted);
        close_conn.close(0u32.into(), MEMBERSHIP_CLOSE.as_bytes());
        return;
    }

    let session = run_connection(
        conn,
        alpn,
        dht_handler,
        stream_handler,
        document_sync,
        peer_id,
        admission.metrics.clone(),
    );
    tokio::pin!(session);
    loop {
        tokio::select! {
            _ = &mut session => return,
            changed = membership.changed() => {
                if changed.is_err() || !admission.admits(peer_id, alpn) {
                    close_conn.close(0u32.into(), MEMBERSHIP_CLOSE.as_bytes());
                    return;
                }
            }
        }
    }
}

async fn run_connection(
    conn: Connection,
    alpn: Alpn,
    dht_handler: mpsc::Sender<(
        iroh::endpoint::SendStream,
        iroh::endpoint::RecvStream,
        NodeId,
    )>,
    stream_handler: mpsc::Sender<(Alpn, BiStream, NodeId)>,
    document_sync: std::sync::Arc<DocumentSyncService>,
    peer_id: NodeId,
    metrics: PeerMetrics,
) {
    match alpn {
        Alpn::Dht => run_dht_connection(conn, dht_handler, peer_id, &metrics).await,
        alpn @ (Alpn::Bao
        | Alpn::DocumentSync
        | Alpn::Metadata
        | Alpn::NativeReference
        | Alpn::Notification
        | Alpn::Shard
        | Alpn::JobControl
        | Alpn::Heartbeat) => {
            if alpn == Alpn::DocumentSync {
                document_sync.register_inbound_connection(&conn);
            }
            run_app_connection(conn, alpn, stream_handler, peer_id, &metrics).await;
        }
    }
}

async fn run_dht_connection(
    conn: Connection,
    dht_handler: mpsc::Sender<(
        iroh::endpoint::SendStream,
        iroh::endpoint::RecvStream,
        NodeId,
    )>,
    peer_id: NodeId,
    metrics: &PeerMetrics,
) {
    let mut timers = ConnectionTimers::new();
    let mut seen_frames = stream_frames(&conn);
    loop {
        tokio::select! {
            _ = &mut timers.lifetime => {
                conn.close(0u32.into(), b"inbound lifetime");
                return;
            }
            _ = &mut timers.idle => {
                // Data on an already-accepted stream counts as activity, so a
                // long transfer is not cut down as an idle connection.
                let frames = stream_frames(&conn);
                if frames > seen_frames {
                    seen_frames = frames;
                    timers.activity();
                    continue;
                }
                conn.close(0u32.into(), b"inbound idle");
                return;
            }
            incoming = conn.accept_bi() => match incoming {
                Ok((send, recv)) => match dht_handler.try_send((send, recv, peer_id)) {
                    Ok(()) => timers.activity(),
                    Err(TrySendError::Full((mut send, mut recv, _))) => {
                        warn!(node_id = %peer_id, "Dropping inbound DHT stream: queue full");
                        metrics.record_stream(Alpn::Dht, StreamOutcome::RefusedBudget);
                        let _ = send.finish();
                        let _ = recv.stop(0u32.into());
                    }
                    Err(TrySendError::Closed((mut send, mut recv, _))) => {
                        warn!(node_id = %peer_id, "Dropping inbound DHT stream: queue closed");
                        metrics.record_stream(Alpn::Dht, StreamOutcome::Dropped);
                        let _ = send.finish();
                        let _ = recv.stop(0u32.into());
                        return;
                    }
                },
                Err(err) => {
                    trace!(
                        node_id = %peer_id,
                        error = %err,
                        "Inbound DHT connection stopped accepting streams"
                    );
                    return;
                }
            }
        }
    }
}

async fn run_app_connection(
    conn: Connection,
    alpn: Alpn,
    stream_handler: mpsc::Sender<(Alpn, BiStream, NodeId)>,
    peer_id: NodeId,
    metrics: &PeerMetrics,
) {
    let mut timers = ConnectionTimers::new();
    let mut seen_frames = stream_frames(&conn);
    let mut aged_frames = seen_frames;
    loop {
        tokio::select! {
            _ = &mut timers.lifetime => {
                // A cut copy starts again from zero, so data that still flows keeps an old
                // connection for one more idle period.
                let frames = stream_frames(&conn);
                if frames > aged_frames {
                    aged_frames = frames;
                    let next = tokio::time::Instant::now() + INBOUND_IDLE_TIMEOUT;
                    timers.lifetime.as_mut().reset(next);
                    continue;
                }
                conn.close(0u32.into(), b"inbound lifetime");
                return;
            }
            _ = &mut timers.idle => {
                // Data on an already-accepted stream counts as activity, so a
                // long transfer is not cut down as an idle connection.
                let frames = stream_frames(&conn);
                if frames > seen_frames {
                    seen_frames = frames;
                    timers.activity();
                    continue;
                }
                conn.close(0u32.into(), b"inbound idle");
                return;
            }
            incoming = conn.accept_bi() => match incoming {
                Ok((send, recv)) => {
                    match stream_handler.try_send((
                        alpn,
                        BiStream(SendStream::Remote(send), RecvStream::Remote(recv), None),
                        peer_id,
                    )) {
                        Ok(()) => timers.activity(),
                        Err(TrySendError::Full((_, mut stream, _))) => {
                            warn!(node_id = %peer_id, alpn = %alpn, "Dropping inbound app stream: queue full");
                            metrics.record_stream(alpn, StreamOutcome::RefusedBudget);
                            let _ = stream.0.finish();
                            let _ = stream.1.stop(0u32.into());
                        }
                        Err(TrySendError::Closed((_, mut stream, _))) => {
                            warn!(node_id = %peer_id, alpn = %alpn, "Dropping inbound app stream: queue closed");
                            metrics.record_stream(alpn, StreamOutcome::Dropped);
                            let _ = stream.0.finish();
                            let _ = stream.1.stop(0u32.into());
                            return;
                        }
                    }
                }
                Err(err) => {
                    trace!(
                        node_id = %peer_id,
                        alpn = %alpn,
                        error = %err,
                        "Inbound app connection stopped accepting streams"
                    );
                    return;
                }
            }
        }
    }
}

/// Application stream frames in both directions. QUIC keepalive keeps arriving
/// on an idle connection, so counting raw datagrams would pin it for its whole
/// lifetime and hold an inbound permit with it.
fn stream_frames(conn: &Connection) -> u64 {
    let stats = conn.stats();
    stats.frame_rx.stream.saturating_add(stats.frame_tx.stream)
}

fn finished_pipe() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::BrokenPipe, "local stream finished")
}

fn cancelled_pipe() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::BrokenPipe, "local stream cancelled")
}

/// The accepting end of an in-process stream whose dialer sent `bytes` and finished.
#[cfg(test)]
pub(crate) async fn sent_stream(bytes: &[u8]) -> BiStream {
    use tokio::io::AsyncWriteExt;

    // The dialer writes everything before a reader exists, so the bytes must fit the pipe.
    assert!(bytes.len() <= LOOPBACK_PIPE_SIZE);
    let (stream_tx, mut stream_rx) = mpsc::channel(1);
    let cancellation = Arc::new(StreamCancellation::new());
    let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
    let mut dialed = open_loopback(Alpn::Bao, node, &stream_tx, &cancellation)
        .expect("an empty queue takes the dial");
    dialed
        .0
        .write_all(bytes)
        .await
        .expect("the pipe holds the bytes");
    dialed.0.finish().expect("a local stream finishes");
    let (_, accepted, _) = stream_rx.try_recv().expect("the dial is queued");
    accepted
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    #[test]
    fn global_cap() {
        let budget = Arc::new(InboundConnectionBudget::default());
        let mut permits = Vec::new();
        for _ in 0..INBOUND_CONNECTION_LIMIT {
            permits.push(budget.acquire().expect("within global limit"));
        }
        assert!(budget.acquire().is_none());
    }

    #[test]
    fn handshake_cap() {
        let budget = Arc::new(Semaphore::new(INBOUND_CONNECTION_LIMIT));
        let mut permits = Vec::new();
        for _ in 0..INBOUND_CONNECTION_LIMIT {
            permits.push(
                budget
                    .clone()
                    .try_acquire_owned()
                    .expect("within handshake limit"),
            );
        }
        assert!(budget.clone().try_acquire_owned().is_err());
    }

    #[test]
    fn peer_cap() {
        let budget = Arc::new(InboundConnectionBudget::default());
        let mut permits = Vec::new();
        for _ in 0..CONNECTION_PEER_LIMIT {
            let mut permit = budget.acquire().expect("within global limit");
            assert!(permit.admit(peer(1)));
            permits.push(permit);
        }

        let mut blocked = budget.acquire().expect("global capacity remains");
        assert!(!blocked.admit(peer(1)));
    }

    #[test]
    fn peer_fairness() {
        let budget = Arc::new(InboundConnectionBudget::default());
        let mut first = Vec::new();
        for _ in 0..CONNECTION_PEER_LIMIT {
            let mut permit = budget.acquire().expect("within global limit");
            assert!(permit.admit(peer(1)));
            first.push(permit);
        }

        let mut second = budget.acquire().expect("global capacity remains");
        assert!(second.admit(peer(2)));
        drop(first.pop());
        let mut retry = budget.acquire().expect("released global capacity");
        assert!(retry.admit(peer(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_wait_bounded() {
        // Only an unknown peer gives up waiting for inbound streams.
        let ready = SetOnce::new();
        assert!(!wait_ready(&ready, false).await);
        let known = tokio::time::timeout(STREAM_IO_TIMEOUT * 2, wait_ready(&ready, true)).await;
        assert!(known.is_err(), "a known peer keeps waiting");
        ready.set(()).unwrap();
        assert!(wait_ready(&ready, false).await);
        assert!(wait_ready(&ready, true).await);
    }

    #[test]
    fn permit_release() {
        let budget = Arc::new(InboundConnectionBudget::default());
        {
            let mut permit = budget.acquire().expect("within global limit");
            assert!(permit.admit(peer(1)));
        }

        let state = budget.state.lock();
        assert_eq!(state.global, 0);
        assert!(state.per_peer.is_empty());
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 64,
            rng_seed: proptest::test_runner::RngSeed::Fixed(0xb0d6_2026),
            failure_persistence: None,
            ..proptest::prelude::ProptestConfig::default()
        })]

        // Steps 0-2 accept a peer and 3 closes a connection.
        #[test]
        fn budgets_release_exactly(
            steps in proptest::collection::vec(
                (0u8..4, 0usize..64, proptest::prelude::any::<usize>()),
                1..1500,
            ),
        ) {
            let peers: Vec<NodeId> = (0..64).map(peer).collect();
            let budget = Arc::new(InboundConnectionBudget::default());
            let mut admitted: Vec<(InboundConnectionPermit, NodeId)> = Vec::new();
            for (step, index, pick) in steps {
                match step {
                    0..=2 => {
                        let held = admitted.iter().filter(|(_, owner)| *owner == peers[index]);
                        let free = held.count() < CONNECTION_PEER_LIMIT;
                        match budget.acquire() {
                            None => proptest::prop_assert_eq!(
                                admitted.len(),
                                INBOUND_CONNECTION_LIMIT
                            ),
                            Some(mut permit) => {
                                proptest::prop_assert!(admitted.len() < INBOUND_CONNECTION_LIMIT);
                                proptest::prop_assert_eq!(permit.admit(peers[index]), free);
                                if free {
                                    admitted.push((permit, peers[index]));
                                }
                            }
                        }
                    }
                    3 if !admitted.is_empty() => {
                        drop(admitted.swap_remove(pick % admitted.len()));
                    }
                    _ => {}
                }
                budget_matches(&budget, &admitted);
            }
            admitted.clear();
            budget_matches(&budget, &admitted);
        }
    }

    fn budget_matches(
        budget: &InboundConnectionBudget,
        admitted: &[(InboundConnectionPermit, NodeId)],
    ) {
        let mut expected = BTreeMap::new();
        for (_, owner) in admitted {
            *expected.entry(*owner).or_insert(0) += 1;
        }
        let state = budget.state.lock();
        assert_eq!(state.global, admitted.len());
        assert_eq!(state.per_peer, expected);
    }

    #[tokio::test]
    async fn local_read_limit() {
        // A profile export reads its body without a limit, `usize::MAX`; one past it must not
        // overflow, and a limit only refuses bytes beyond it.
        let bytes: Vec<u8> = (0..16).collect();
        let mut unlimited = sent_stream(&bytes).await;
        assert_eq!(
            unlimited.1.read_to_end(usize::MAX).await.ok(),
            Some(bytes.clone())
        );
        let mut exact = sent_stream(&bytes).await;
        assert_eq!(exact.1.read_to_end(16).await.ok(), Some(bytes.clone()));
        let mut over = sent_stream(&bytes).await;
        assert!(matches!(
            over.1.read_to_end(15).await,
            Err(ReadToEndError::TooLong)
        ));
    }

    #[test]
    fn connected_peers_counted() {
        let node = aruna_core::metrics::NodeMetrics::new();
        let admission = InboundAdmission::new(Arc::new(RwLock::new(Vec::new())), []);
        admission.set_kinds(None, BTreeMap::from([(peer(2), user_kind())]));
        admission.metrics().register(&node);
        let budget = Arc::new(InboundConnectionBudget::for_admission(&admission));
        let mut first = budget.acquire().expect("within global limit");
        assert!(first.admit(peer(1)));
        let mut second = budget.acquire().expect("within global limit");
        assert!(second.admit(peer(1)));
        let mut device = budget.acquire().expect("within global limit");
        assert!(device.admit(peer(2)));
        let connected = |kind: &str, count: i64| {
            let line = format!("aruna_peer_inbound_connected{{kind=\"{kind}\"}} {count}");
            node.render().lines().any(|row| row == line)
        };

        assert!(connected("infrastructure", 1), "one peer counts once");
        assert!(connected("device", 1));
        drop(first);
        assert!(connected("infrastructure", 1));
        drop(second);
        drop(device);
        assert!(connected("infrastructure", 0));
        assert!(connected("device", 0));
    }

    #[test]
    fn admission_switches() {
        let realm_peers = Arc::new(RwLock::new(vec![peer(1)]));
        let admission = InboundAdmission::new(realm_peers.clone(), [peer(2)]);

        assert!(admission.allows_peer(peer(1)));
        assert!(admission.allows_peer(peer(2)));

        admission.mark_materialized();
        assert!(admission.allows_peer(peer(1)));
        assert!(!admission.allows_peer(peer(2)));

        *realm_peers.write() = vec![peer(3)];
        assert!(admission.allows_peer(peer(3)));
        assert!(!admission.allows_peer(peer(1)));
    }

    fn user_kind() -> RealmNodeKind {
        RealmNodeKind::User {
            owner: aruna_core::user::id::UserId::nil(
                aruna_core::structs::identity::realm::RealmId::from_bytes([7u8; 32]),
            ),
        }
    }

    #[test]
    fn kind_matrix() {
        // Contract: the full ALPN x kind x role matrix in `Alpn::ALL` order.
        // Flipping a cell changes a protocol boundary and must be deliberate.
        let user = user_kind();
        let cases: [(Option<&RealmNodeKind>, [[bool; 8]; 3]); 4] = [
            (None, [[true; 8]; 3]),
            (Some(&RealmNodeKind::Management), [[true; 8]; 3]),
            (Some(&RealmNodeKind::Server), [[true; 8]; 3]),
            (
                Some(&user),
                [
                    // PeerInbound: a realm node accepts a device's job control.
                    [true, true, false, true, true, true, false, true],
                    // LocalServe: a device never serves job control.
                    [true, true, false, true, true, true, false, false],
                    // LocalDial: the device's submission facade dials it.
                    [true, true, false, true, true, true, false, true],
                ],
            ),
        ];
        for (kind, roles) in cases {
            for (role, expected) in AlpnRole::ALL.into_iter().zip(roles) {
                for (alpn, allowed) in Alpn::ALL.into_iter().zip(expected) {
                    assert_eq!(
                        alpn.permits(kind, role),
                        allowed,
                        "{alpn} for {kind:?} as {role:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn admission_kind_gate() {
        let realm_peers = Arc::new(RwLock::new(vec![peer(1)]));
        let admission = InboundAdmission::new(realm_peers, []);
        admission.mark_materialized();
        for alpn in Alpn::ALL {
            assert!(admission.admits(peer(1), alpn));
        }

        admission.set_kinds(
            Some(RealmNodeKind::Management),
            BTreeMap::from([(peer(1), user_kind())]),
        );
        assert!(admission.admits(peer(1), Alpn::Metadata));
        assert!(admission.admits(peer(1), Alpn::Bao));
        // A realm node accepts a device's routed job control.
        assert!(admission.admits(peer(1), Alpn::JobControl));
        assert!(!admission.admits(peer(1), Alpn::DocumentSync));
        assert!(!admission.admits(peer(1), Alpn::Shard));
        assert!(!admission.admits(peer(2), Alpn::Metadata));
    }

    #[test]
    fn local_kind_gate() {
        // A device dials job control but never serves it, and stays out of the
        // realm protocols in both directions.
        let realm_peers = Arc::new(RwLock::new(vec![peer(1)]));
        let admission = InboundAdmission::new(realm_peers, []);
        admission.mark_materialized();
        admission.set_kinds(
            Some(user_kind()),
            BTreeMap::from([(peer(1), RealmNodeKind::Server)]),
        );

        assert!(admission.local_dials(Alpn::Bao));
        assert!(admission.local_dials(Alpn::JobControl));
        assert!(!admission.local_dials(Alpn::DocumentSync));
        assert!(!admission.local_dials(Alpn::Shard));
        assert!(!admission.admits(peer(1), Alpn::JobControl));
        assert!(admission.admits(peer(1), Alpn::Bao));
        assert!(!admission.admits(peer(1), Alpn::DocumentSync));
        assert!(!admission.admits(peer(1), Alpn::Shard));
    }

    #[test]
    fn device_sync_refused() {
        // A device exchanges no documents: it fetches what it needs as a routed
        // metadata read instead.
        let realm_peers = Arc::new(RwLock::new(vec![peer(1), peer(2)]));
        let admission = InboundAdmission::new(realm_peers, []);
        admission.mark_materialized();
        admission.set_kinds(
            Some(user_kind()),
            BTreeMap::from([(peer(1), RealmNodeKind::Server), (peer(2), user_kind())]),
        );

        assert!(!admission.admits(peer(1), Alpn::DocumentSync));
        assert!(!admission.admits(peer(2), Alpn::DocumentSync));
        assert!(!admission.local_dials(Alpn::DocumentSync));
    }

    #[test]
    fn unknown_is_provisional() {
        let admission = InboundAdmission::new(Arc::new(RwLock::new(Vec::new())), []);
        let materialized = admission.materialized_watch();

        assert!(!admission.allows_peer(peer(1)));
        assert!(!admission.materialized());
        admission.mark_materialized();
        assert!(admission.materialized());
        assert!(*materialized.borrow());
        assert!(!admission.allows_peer(peer(1)));
    }

    #[test]
    fn bootstrap_updates() {
        let realm_peers = Arc::new(RwLock::new(Vec::new()));
        let admission = InboundAdmission::new(realm_peers, []);

        admission.add_bootstrap(peer(1));
        assert!(admission.allows_peer(peer(1)));

        admission.mark_materialized();
        admission.add_bootstrap(peer(2));
        assert!(!admission.allows_peer(peer(2)));
    }

    #[test]
    fn membership_retains() {
        let realm_peers = Arc::new(RwLock::new(vec![peer(1)]));
        let admission = InboundAdmission::new(realm_peers.clone(), []);
        admission.mark_materialized();
        let changes = admission.membership_watch();

        *realm_peers.write() = vec![peer(1), peer(2)];
        admission.mark_materialized();

        assert!(changes.has_changed().expect("membership watch open"));
        assert!(admission.allows_peer(peer(1)));
    }

    #[test]
    fn membership_removes() {
        let realm_peers = Arc::new(RwLock::new(vec![peer(1), peer(2)]));
        let admission = InboundAdmission::new(realm_peers.clone(), []);
        admission.mark_materialized();
        let changes = admission.membership_watch();

        *realm_peers.write() = vec![peer(2)];
        admission.mark_materialized();

        assert!(changes.has_changed().expect("membership watch open"));
        assert!(!admission.allows_peer(peer(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn activity_resets_idle() {
        let mut timers = ConnectionTimers::new();
        tokio::time::advance(INBOUND_IDLE_TIMEOUT - Duration::from_secs(1)).await;
        timers.activity();
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!timers.idle.is_elapsed());
        tokio::time::advance(INBOUND_IDLE_TIMEOUT).await;
        assert!(timers.idle.is_elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn lifetime_ignores_activity() {
        // `is_elapsed` needs a poll; the biased ready-race polls without waiting.
        let mut timers = ConnectionTimers::new();
        timers.activity();
        tokio::time::advance(INBOUND_CONNECTION_LIFETIME).await;
        tokio::select! {
            biased;
            _ = &mut timers.lifetime => {}
            _ = std::future::ready(()) => panic!("lifetime must fire despite activity"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn lifetime_spares_transfers() {
        // A cut copy starts again from its first byte, so a transfer longer than the lifetime
        // would never end.
        use crate::test_support::test_endpoint;
        use tokio::io::AsyncReadExt;

        let (dialer, acceptor) = (test_endpoint(1).await, test_endpoint(2).await);
        let accepting = async { acceptor.accept().await.unwrap().await.unwrap() };
        let sockets = acceptor.bound_sockets().into_iter();
        let address =
            iroh::EndpointAddr::from_parts(acceptor.id(), sockets.map(iroh::TransportAddr::Ip));
        let dialing = dialer.connect(address, Alpn::DocumentSync.as_bytes());
        let (accepted, dialed) = tokio::join!(accepting, dialing);
        let dialed = dialed.unwrap();
        let (stream_tx, mut stream_rx) = mpsc::channel(1);
        let metrics = PeerMetrics::default();
        let serving = tokio::spawn(async move {
            run_app_connection(accepted, Alpn::Bao, stream_tx, peer(1), &metrics).await;
        });

        let (mut send, _recv) = dialed.open_bi().await.unwrap();
        send.write_all(b"data").await.unwrap();
        let (_, mut inbound, _) = stream_rx.recv().await.unwrap();
        let started = tokio::time::Instant::now();
        while started.elapsed() < INBOUND_CONNECTION_LIFETIME + INBOUND_IDLE_TIMEOUT * 3 {
            let read = inbound.1.read_exact(&mut [0; 4]).await;
            assert!(read.is_ok(), "cut after {:?}: {read:?}", started.elapsed());
            tokio::time::sleep(Duration::from_secs(60)).await;
            _ = send.write_all(b"data").await;
        }

        // Without data the old connection still closes.
        serving.await.unwrap();
        let closed = dialed.closed().await.to_string();
        assert!(closed.contains("inbound"), "{closed}");
    }

    #[tokio::test]
    async fn loopback_queue_saturated() {
        let (stream_tx, _stream_rx) = mpsc::channel(1);
        let service = LoopbackService::new();
        let _queued = service
            .open(Alpn::Bao, peer(1), &stream_tx)
            .expect("the empty queue accepts the first loopback dial");
        let error = service
            .open(Alpn::Bao, peer(1), &stream_tx)
            .expect_err("a saturated inbound queue refuses the dial");
        assert!(matches!(error, NetError::Stream(_)));
    }

    #[tokio::test]
    async fn close_wakes_pending() {
        use tokio::io::AsyncWriteExt;
        use tokio::sync::oneshot;

        let (stream_tx, mut stream_rx) = mpsc::channel(4);
        let service = LoopbackService::new();
        let dialed = service
            .open(Alpn::Bao, peer(1), &stream_tx)
            .expect("loopback dial is queued");
        // The queued handler half stays parked: nothing reads or writes it, so
        // both dialed halves stay pending until the cancellation wakes them.
        let _held = stream_rx.recv().await.expect("queued loopback stream");
        let BiStream(send, recv, _) = dialed;

        let (read_done, read_result) = oneshot::channel();
        let read_task = tokio::spawn(async move {
            let mut recv = recv;
            let mut buf = [0u8; 8];
            let _ = read_done.send(recv.read(&mut buf).await.is_err());
        });
        let (write_done, write_result) = oneshot::channel();
        let write_task = tokio::spawn(async move {
            let mut send = send;
            let payload = vec![0u8; LOOPBACK_PIPE_SIZE * 2];
            let _ = write_done.send(send.write_all(&payload).await.is_err());
        });

        service.close();

        assert!(
            tokio::time::timeout(Duration::from_secs(5), read_result)
                .await
                .expect("a parked local read must wake")
                .expect("the read task must report"),
            "a parked local read must fail once the loopback closes"
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(5), write_result)
                .await
                .expect("a blocked local write must wake")
                .expect("the write task must report"),
            "a blocked local write must fail once the loopback closes"
        );
        read_task.await.expect("the read task joins");
        write_task.await.expect("the write task joins");

        let error = service
            .open(Alpn::Bao, peer(1), &stream_tx)
            .expect_err("a closed loopback admits no new dial");
        assert!(matches!(error, NetError::Stream(_)));
    }
}
