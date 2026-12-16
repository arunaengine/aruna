//! Owns the per node Prometheus registry and the counters, gauges and histograms it holds.
//! Each node keeps its own registry, so several nodes in one process never merge counters.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::alpn::Alpn;
use crate::structs::identity::realm::RealmNodeKind;
use prometheus_client::collector::Collector;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::metrics::info::Info;
use prometheus_client::registry::{Metric, Registry, Unit};
use std::sync::{PoisonError, RwLock};
use std::time::Duration;

/// Exponential request-duration buckets in seconds, spanning ~1 ms to 60 s.
const DURATION_BUCKETS_SECONDS: [f64; 15] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

/// Owns a node's Prometheus registry and the built-in request metrics.
pub struct NodeMetrics {
    registry: RwLock<Registry>,
    pub http_requests: Family<RequestLabels, Counter>,
    pub http_request_duration: Family<RouteLabels, Histogram>,
    node_started: Gauge,
    start_time: Gauge,
}

impl NodeMetrics {
    pub fn new() -> Self {
        let mut registry = Registry::with_prefix("aruna");

        let http_requests = Family::<RequestLabels, Counter>::default();
        registry.register(
            "http_requests",
            "Total number of HTTP and S3 requests served",
            http_requests.clone(),
        );

        let http_request_duration = Family::<RouteLabels, Histogram>::new_with_constructor(|| {
            Histogram::new(DURATION_BUCKETS_SECONDS)
        });
        registry.register_with_unit(
            "http_request_duration",
            "HTTP and S3 request duration",
            Unit::Seconds,
            http_request_duration.clone(),
        );

        let node_started = Gauge::default();
        registry.register(
            "node_started",
            "1 once the node finished startup and is serving traffic",
            node_started.clone(),
        );

        let start_time = Gauge::default();
        registry.register(
            "node_start_time_seconds",
            "Unix timestamp in seconds when the node started; it changes on every restart",
            start_time.clone(),
        );

        registry.register(
            "build",
            "Build information",
            Info::new(BuildInfoLabels {
                version: env!("CARGO_PKG_VERSION").to_string(),
            }),
        );

        Self {
            registry: RwLock::new(registry),
            http_requests,
            http_request_duration,
            node_started,
            start_time,
        }
    }

    pub fn set_node_started(&self, started: bool) {
        self.node_started.set(i64::from(started));
    }

    /// Records the node start. The caller reads the clock, since core holds none.
    pub fn set_start_time(&self, unix_seconds: u64) {
        self.start_time
            .set(i64::try_from(unix_seconds).unwrap_or(i64::MAX));
    }

    /// Late-register a metric into the node registry (used by feature branches).
    pub fn register(&self, name: &str, help: &str, metric: impl Metric) {
        self.registry
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .register(name.to_string(), help.to_string(), metric);
    }

    /// Late-register a metric carrying a unit suffix (e.g. `_seconds`).
    pub fn register_with_unit(&self, name: &str, help: &str, unit: Unit, metric: impl Metric) {
        self.registry
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .register_with_unit(name.to_string(), help.to_string(), unit, metric);
    }

    /// Register a scrape-time [`Collector`] that emits its metrics synchronously
    /// on each encode (used for const counters read from a live snapshot).
    pub fn register_collector(&self, collector: impl Collector) {
        self.registry
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .register_collector(Box::new(collector));
    }

    /// Encodes the registry as Prometheus text.
    pub fn render(&self) -> String {
        let registry = self.registry.read().unwrap_or_else(PoisonError::into_inner);
        let mut buffer = String::new();
        encode(&mut buffer, &registry)
            .expect("encoding prometheus metrics into a String is infallible");
        buffer
    }
}

impl Default for NodeMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for NodeMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeMetrics").finish_non_exhaustive()
    }
}

/// Labels for the request counter: which interface, HTTP method, status code.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct RequestLabels {
    pub interface: &'static str,
    pub method: &'static str,
    pub code: u16,
}

/// Labels for the request-duration histogram: interface plus the logical
/// operation (REST matched-route template or resolved S3 operation name).
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct RouteLabels {
    pub interface: &'static str,
    pub op: String,
}

#[derive(Clone, Debug, Default)]
pub struct NotificationWatchMetrics {
    creation_denials: Family<WatchAuthorizationLabels, Counter>,
    delivery_suppressions: Family<WatchAuthorizationLabels, Counter>,
}

impl NotificationWatchMetrics {
    pub fn record_creation_denial(&self, reason: WatchMetricReason) {
        self.creation_denials
            .get_or_create(&WatchAuthorizationLabels {
                reason: reason.as_str(),
            })
            .inc();
    }

    pub fn record_delivery_suppression(&self, reason: WatchMetricReason) {
        self.delivery_suppressions
            .get_or_create(&WatchAuthorizationLabels {
                reason: reason.as_str(),
            })
            .inc();
    }

    pub fn register(&self, metrics: &NodeMetrics) {
        metrics.register(
            "notification_watch_creation_denials",
            "Notification watch creation denials",
            self.creation_denials.clone(),
        );
        metrics.register(
            "notification_watch_delivery_suppressions",
            "Notification watch delivery suppressions",
            self.delivery_suppressions.clone(),
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchMetricReason {
    InvalidResource,
    InvalidOwner,
    TokenRestricted,
    TokenExpired,
    TokenRevoked,
    PermissionDenied,
    AuthorizationUnavailable,
    InvalidState,
}

impl WatchMetricReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidResource => "invalid_resource",
            Self::InvalidOwner => "invalid_owner",
            Self::TokenRestricted => "token_restricted",
            Self::TokenExpired => "token_expired",
            Self::TokenRevoked => "token_revoked",
            Self::PermissionDenied => "permission_denied",
            Self::AuthorizationUnavailable => "authorization_unavailable",
            Self::InvalidState => "invalid_state",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "invalid_resource" => Self::InvalidResource,
            "invalid_owner" => Self::InvalidOwner,
            "token_restricted" => Self::TokenRestricted,
            "token_expired" => Self::TokenExpired,
            "token_revoked" => Self::TokenRevoked,
            "permission_denied" => Self::PermissionDenied,
            "authorization_unavailable" => Self::AuthorizationUnavailable,
            "invalid_state" => Self::InvalidState,
            _ => return None,
        })
    }
}

/// Request, session and connection metrics of the SMB server.
#[derive(Clone, Debug)]
pub struct SmbMetrics {
    requests: Family<CommandStatusLabels, Counter>,
    request_duration: Family<CommandLabels, Histogram>,
    server: ServerMetrics,
}

impl SmbMetrics {
    pub fn new() -> Self {
        Self {
            requests: Family::default(),
            request_duration: duration_family(),
            server: ServerMetrics::default(),
        }
    }

    pub fn record_request(&self, command: &'static str, status: StatusClass, elapsed: Duration) {
        self.requests
            .get_or_create(&CommandStatusLabels {
                command,
                status: status.as_str(),
            })
            .inc();
        self.request_duration
            .get_or_create(&CommandLabels { command })
            .observe(elapsed.as_secs_f64());
    }

    pub fn record_session(&self, outcome: &'static str) {
        self.server.record_session(outcome);
    }

    /// Counts one open connection until the returned slot is dropped.
    pub fn open_connection(&self) -> GaugeSlot {
        self.server.open_connection()
    }

    pub fn register(&self, metrics: &NodeMetrics) {
        metrics.register(
            "smb_requests",
            "SMB requests by command and status class",
            self.requests.clone(),
        );
        metrics.register_with_unit(
            "smb_request_duration",
            "SMB request duration by command",
            Unit::Seconds,
            self.request_duration.clone(),
        );
        self.server.register(metrics, "smb");
    }
}

impl Default for SmbMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Operation, COMPOUND, session and connection metrics of the NFS server.
#[derive(Clone, Debug)]
pub struct NfsMetrics {
    operations: Family<OperationStatusLabels, Counter>,
    compound_duration: Histogram,
    server: ServerMetrics,
}

impl NfsMetrics {
    pub fn new() -> Self {
        Self {
            operations: Family::default(),
            compound_duration: Histogram::new(DURATION_BUCKETS_SECONDS),
            server: ServerMetrics::default(),
        }
    }

    pub fn record_operation(&self, operation: &'static str, status: StatusClass) {
        self.operations
            .get_or_create(&OperationStatusLabels {
                operation,
                status: status.as_str(),
            })
            .inc();
    }

    pub fn record_compound(&self, elapsed: Duration) {
        self.compound_duration.observe(elapsed.as_secs_f64());
    }

    pub fn record_session(&self, created: bool) {
        let outcome = if created { "created" } else { "refused" };
        self.server.record_session(outcome);
    }

    /// Counts one open connection until the returned slot is dropped.
    pub fn open_connection(&self) -> GaugeSlot {
        self.server.open_connection()
    }

    pub fn register(&self, metrics: &NodeMetrics) {
        metrics.register(
            "nfs_operations",
            "NFS operations by name and status class",
            self.operations.clone(),
        );
        metrics.register_with_unit(
            "nfs_compound_duration",
            "NFS COMPOUND request duration",
            Unit::Seconds,
            self.compound_duration.clone(),
        );
        self.server.register(metrics, "nfs");
    }
}

impl Default for NfsMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Inbound stream, handshake and connected peer metrics of the peer transport.
#[derive(Clone, Debug, Default)]
pub struct PeerMetrics {
    inbound_streams: Family<StreamLabels, Counter>,
    handshake_failures: Family<ReasonLabels, Counter>,
    connected: Family<KindLabels, Gauge>,
}

impl PeerMetrics {
    /// A refused connection counts as one refused stream, as no stream can open on it.
    pub fn record_stream(&self, alpn: Alpn, outcome: StreamOutcome) {
        self.inbound_streams
            .get_or_create(&StreamLabels {
                protocol: protocol_label(alpn),
                outcome: outcome.as_str(),
            })
            .inc();
    }

    pub fn record_handshake(&self, failure: HandshakeFailure) {
        self.handshake_failures
            .get_or_create(&ReasonLabels {
                reason: failure.as_str(),
            })
            .inc();
    }

    pub fn peer_connected(&self, kind: PeerKind) {
        self.connected
            .get_or_create(&KindLabels {
                kind: kind.as_str(),
            })
            .inc();
    }

    pub fn peer_disconnected(&self, kind: PeerKind) {
        self.connected
            .get_or_create(&KindLabels {
                kind: kind.as_str(),
            })
            .dec();
    }

    pub fn register(&self, metrics: &NodeMetrics) {
        // Both kinds show from the start; adding zero keeps peers counted before registration.
        for kind in [PeerKind::Infrastructure, PeerKind::Device] {
            self.connected
                .get_or_create(&KindLabels {
                    kind: kind.as_str(),
                })
                .inc_by(0);
        }
        metrics.register(
            "peer_inbound_streams",
            "Inbound peer streams by protocol and outcome",
            self.inbound_streams.clone(),
        );
        metrics.register(
            "peer_handshake_failures",
            "Inbound peer connections that failed before their protocol was known",
            self.handshake_failures.clone(),
        );
        metrics.register(
            "peer_inbound_connected",
            "Peers with an open inbound connection by node kind",
            self.connected.clone(),
        );
    }
}

/// How a file protocol request ended, as one bounded label value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatusClass {
    Success,
    ClientError,
    AccessDenied,
    ServerError,
    /// The server asks the client to try again later, for example over its work limit.
    RetryLater,
    /// The client cancelled it or the connection closed before an answer.
    Cancelled,
}

impl StatusClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::ClientError => "client_error",
            Self::AccessDenied => "access_denied",
            Self::ServerError => "server_error",
            Self::RetryLater => "retry_later",
            Self::Cancelled => "cancelled",
        }
    }
}

/// What happened to an inbound peer stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamOutcome {
    Admitted,
    /// A connection or stream queue budget was full.
    RefusedBudget,
    /// The user device is over its realm limit.
    RefusedDevice,
    /// The peer is no admitted member, its kind may not use the protocol, or it stayed
    /// unknown until the wait ended.
    RefusedUntrusted,
    /// The node stopped or the peer left before the stream was served.
    Dropped,
}

impl StreamOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::RefusedBudget => "refused_budget",
            Self::RefusedDevice => "refused_device",
            Self::RefusedUntrusted => "refused_untrusted",
            Self::Dropped => "dropped",
        }
    }
}

/// Why an inbound peer connection failed before its protocol was known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandshakeFailure {
    /// Every handshake slot was taken.
    Limit,
    Error,
    Timeout,
    UnknownProtocol,
}

impl HandshakeFailure {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Limit => "limit",
            Self::Error => "error",
            Self::Timeout => "timeout",
            Self::UnknownProtocol => "unknown_protocol",
        }
    }
}

/// The node kind of a connected peer as a metric label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerKind {
    Infrastructure,
    Device,
}

impl PeerKind {
    /// A user device is a device; realm nodes and keys of unknown kind are infrastructure.
    pub fn of(kind: Option<&RealmNodeKind>) -> Self {
        match kind {
            Some(kind) if !kind.is_sync_eligible() => Self::Device,
            _ => Self::Infrastructure,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Infrastructure => "infrastructure",
            Self::Device => "device",
        }
    }
}

/// One count held in a gauge and given back when the slot is dropped.
#[derive(Debug)]
#[must_use = "the count is given back as soon as the slot is dropped"]
pub struct GaugeSlot {
    gauge: Gauge,
}

impl GaugeSlot {
    fn hold(gauge: &Gauge) -> Self {
        gauge.inc();
        Self {
            gauge: gauge.clone(),
        }
    }
}

impl Drop for GaugeSlot {
    fn drop(&mut self) {
        self.gauge.dec();
    }
}

/// Collapses nonstandard request methods to `other` so arbitrary extension
/// tokens cannot mint unbounded label values.
pub fn method_label(method: &str) -> &'static str {
    match method {
        "GET" => "GET",
        "HEAD" => "HEAD",
        "POST" => "POST",
        "PUT" => "PUT",
        "DELETE" => "DELETE",
        "OPTIONS" => "OPTIONS",
        "PATCH" => "PATCH",
        "TRACE" => "TRACE",
        "CONNECT" => "CONNECT",
        _ => "other",
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct WatchAuthorizationLabels {
    reason: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct BuildInfoLabels {
    version: String,
}

/// Sessions by outcome and open connections, which both file protocol servers report.
#[derive(Clone, Debug, Default)]
struct ServerMetrics {
    sessions: Family<OutcomeLabels, Counter>,
    connections: Gauge,
}

impl ServerMetrics {
    fn record_session(&self, outcome: &'static str) {
        self.sessions
            .get_or_create(&OutcomeLabels { outcome })
            .inc();
    }

    fn open_connection(&self) -> GaugeSlot {
        GaugeSlot::hold(&self.connections)
    }

    /// Registers `<protocol>_sessions` and `<protocol>_connections`.
    fn register(&self, metrics: &NodeMetrics, protocol: &str) {
        let upper = protocol.to_ascii_uppercase();
        metrics.register(
            &format!("{protocol}_sessions"),
            &format!("{upper} session setups by outcome"),
            self.sessions.clone(),
        );
        metrics.register(
            &format!("{protocol}_connections"),
            &format!("Open {upper} connections"),
            self.connections.clone(),
        );
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CommandStatusLabels {
    command: &'static str,
    status: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CommandLabels {
    command: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OutcomeLabels {
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OperationStatusLabels {
    operation: &'static str,
    status: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct StreamLabels {
    protocol: &'static str,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ReasonLabels {
    reason: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct KindLabels {
    kind: &'static str,
}

fn duration_family<S: Clone + std::hash::Hash + Eq>() -> Family<S, Histogram> {
    Family::<S, Histogram>::new_with_constructor(|| Histogram::new(DURATION_BUCKETS_SECONDS))
}

/// The ALPN set is fixed, so each protocol has one short label.
fn protocol_label(alpn: Alpn) -> &'static str {
    match alpn {
        Alpn::Dht => "dht",
        Alpn::Bao => "bao",
        Alpn::DocumentSync => "document_sync",
        Alpn::Metadata => "metadata",
        Alpn::NativeReference => "native_reference",
        Alpn::Notification => "notification",
        Alpn::Shard => "shard",
        Alpn::JobControl => "job_control",
        Alpn::Heartbeat => "heartbeat",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_includes_metrics() {
        let metrics = NodeMetrics::new();
        metrics
            .http_requests
            .get_or_create(&RequestLabels {
                interface: "rest",
                method: method_label("GET"),
                code: 200,
            })
            .inc();
        // prometheus-client omits families without samples from the text
        // encoding, so the histogram needs one observation to show up.
        metrics
            .http_request_duration
            .get_or_create(&RouteLabels {
                interface: "rest",
                op: "/metrics".to_string(),
            })
            .observe(0.05);

        let body = metrics.render();
        assert!(
            body.contains(
                "aruna_http_requests_total{interface=\"rest\",method=\"GET\",code=\"200\"} 1"
            ),
            "{body}"
        );
        assert!(
            body.contains("aruna_http_request_duration_seconds"),
            "{body}"
        );
        assert!(body.contains("aruna_build_info{version=\""), "{body}");
    }

    #[test]
    fn method_label_tokens() {
        assert_eq!(method_label("GET"), "GET");
        assert_eq!(method_label("PATCH"), "PATCH");
        assert_eq!(method_label("BREW"), "other");
        assert_eq!(method_label("get"), "other");
    }

    #[test]
    fn node_started_flag() {
        let metrics = NodeMetrics::new();
        assert!(metrics.render().contains("aruna_node_started 0"));
        metrics.set_node_started(true);
        assert!(metrics.render().contains("aruna_node_started 1"));
    }

    #[test]
    fn start_time_rendered() {
        let metrics = NodeMetrics::new();
        assert!(
            metrics
                .render()
                .contains("aruna_node_start_time_seconds 0\n")
        );
        metrics.set_start_time(1_765_800_000);
        let body = metrics.render();
        assert!(
            body.contains(concat!(
                "# HELP aruna_node_start_time_seconds Unix timestamp in seconds when the node ",
                "started; it changes on every restart.\n",
                "# TYPE aruna_node_start_time_seconds gauge\n",
                "aruna_node_start_time_seconds 1765800000\n",
            )),
            "{body}"
        );
    }

    #[test]
    fn late_registration_rendered() {
        let metrics = NodeMetrics::new();
        let gauge: Gauge = Gauge::default();
        gauge.set(7);
        metrics.register("custom_gauge", "late", gauge.clone());
        assert!(metrics.render().contains("aruna_custom_gauge 7"));
    }

    #[test]
    fn notification_watch_labels() {
        assert_eq!(
            WatchMetricReason::parse("token_revoked"),
            Some(WatchMetricReason::TokenRevoked)
        );
        let metrics = NodeMetrics::new();
        let watch_metrics = NotificationWatchMetrics::default();
        watch_metrics.register(&metrics);
        watch_metrics.record_creation_denial(WatchMetricReason::PermissionDenied);
        watch_metrics.record_delivery_suppression(WatchMetricReason::TokenRestricted);

        let body = metrics.render();
        assert!(body.contains(
            "aruna_notification_watch_creation_denials_total{reason=\"permission_denied\"} 1"
        ));
        assert!(body.contains(
            "aruna_notification_watch_delivery_suppressions_total{reason=\"token_restricted\"} 1"
        ));
    }

    #[test]
    fn peer_metrics_labels() {
        let metrics = NodeMetrics::new();
        let peers = PeerMetrics::default();
        peers.peer_connected(PeerKind::Infrastructure);
        peers.register(&metrics);
        peers.record_stream(Alpn::JobControl, StreamOutcome::Admitted);
        peers.record_stream(Alpn::Bao, StreamOutcome::RefusedDevice);
        peers.record_stream(Alpn::Bao, StreamOutcome::RefusedDevice);
        peers.record_handshake(HandshakeFailure::UnknownProtocol);

        let body = metrics.render();
        for line in [
            "aruna_peer_inbound_streams_total{protocol=\"job_control\",outcome=\"admitted\"} 1",
            "aruna_peer_inbound_streams_total{protocol=\"bao\",outcome=\"refused_device\"} 2",
            "aruna_peer_handshake_failures_total{reason=\"unknown_protocol\"} 1",
            "aruna_peer_inbound_connected{kind=\"infrastructure\"} 1",
            "aruna_peer_inbound_connected{kind=\"device\"} 0",
        ] {
            assert!(
                body.lines().any(|row| row == line),
                "missing {line} in {body}"
            );
        }
        let realm = crate::structs::identity::realm::RealmId::from_bytes([7; 32]);
        let owner = crate::user::id::UserId::nil(realm);
        let device = RealmNodeKind::User { owner };
        assert_eq!(PeerKind::of(Some(&device)), PeerKind::Device);
        assert_eq!(
            PeerKind::of(Some(&RealmNodeKind::Server)),
            PeerKind::Infrastructure
        );
        assert_eq!(PeerKind::of(None), PeerKind::Infrastructure);
    }
}
