//! Serves liveness, readiness, and Prometheus metrics on a separate operations listener.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#[cfg(windows)]
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use aruna_clock::unix_timestamp_millis;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::metrics::NodeMetrics;
use aruna_core::telemetry::QUEUE_LAG_INTERVAL;
use aruna_ops_identity::shard::recovery::{RecoveryOutcome, RecoveryState, RecoveryStatus};
use aruna_runner::driver::DriverContext;
use aruna_runner::effect_adapters::queue_lag::{QueueLagReporter, QueueLagSnapshot};
use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeLabelSet, EncodeMetric};
use prometheus_client::metrics::counter::{ConstCounter, Counter};
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::{ConstGauge, Gauge};
use prometheus_client::registry::Unit;
use serde::Serialize;
use tokio::time::MissedTickBehavior;
use tower::ServiceBuilder;
use tower::limit::GlobalConcurrencyLimitLayer;
use tower_http::timeout::TimeoutLayer;

/// Upper bound on the readiness storage probe so a wedged effect worker fails
/// readiness quickly instead of blocking on the much longer request timeout.
const STORAGE_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const SYNC_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Whole-request timeout for the monitoring listener so a slow or stalled probe caller
/// cannot hold a connection open indefinitely.
const OPS_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Global cap on concurrent monitoring requests so an internal actor cannot exhaust FDs
/// or pile storage-probe work onto the production queue.
const OPS_MAX_REQUESTS: usize = 32;

const SYNC_OUTBOX_QUEUE: &str = "document_sync_outbox";
const METADATA_MATERIALIZATION_QUEUE: &str = "metadata_materialization";
const DEAD_LETTER_QUEUE: &str = "metadata_materialization_dead_letters";
const BLOB_REPLICATION_QUEUE: &str = "blob_replication";
const METADATA_REFRESH_QUEUE: &str = "reference_metadata_refresh";
const SYNC_DELIVERY_QUEUE: &str = "document_sync_delivery";
const ADMIN_WAITING_QUEUE: &str = "admin_waiting_events";
const QUEUE_NAMES: [&str; 7] = [
    SYNC_OUTBOX_QUEUE,
    METADATA_MATERIALIZATION_QUEUE,
    DEAD_LETTER_QUEUE,
    BLOB_REPLICATION_QUEUE,
    METADATA_REFRESH_QUEUE,
    SYNC_DELIVERY_QUEUE,
    ADMIN_WAITING_QUEUE,
];
const READINESS_CHECKS: [&str; 3] = ["startup", "storage", "sync"];

/// Startup and drain gate for readiness. `started` flips once the node has
/// finished bootstrap and its request listeners are bound; `draining` flips on
/// shutdown so `/readyz` sheds traffic before the node drains.
#[derive(Clone, Debug, Default)]
pub struct Readiness {
    started: Arc<AtomicBool>,
    waiting: Arc<Mutex<Option<StartWait>>>,
    draining: Arc<AtomicBool>,
}

/// Why a node waits for others before it serves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartWait {
    /// It was restored from a backup and has to catch up.
    Restored,
    /// It was migrated, and its realm has to decide first. It names what is missing.
    Migrated(String),
}

impl std::fmt::Display for StartWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Restored => f.write_str("restored node has not caught up with the other nodes"),
            Self::Migrated(missing) => write!(f, "migrated node waits for its realm: {missing}"),
        }
    }
}

impl Readiness {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_ready(&self) {
        self.started.store(true, Ordering::SeqCst);
    }

    /// Says why the node keeps its ports closed although its start goes on, or that it does not.
    pub fn set_waiting(&self, wait: Option<StartWait>) {
        *self.waiting.lock().unwrap_or_else(|lock| lock.into_inner()) = wait;
    }

    pub fn waiting(&self) -> Option<StartWait> {
        let waiting = self.waiting.lock().unwrap_or_else(|lock| lock.into_inner());
        waiting.clone()
    }

    pub fn is_waiting(&self) -> bool {
        self.waiting().is_some()
    }

    pub fn is_started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }

    /// Marks the node as draining so readiness reports NOT-ready and load
    /// balancers stop routing before graceful shutdown.
    pub fn begin_drain(&self) {
        self.draining.store(true, Ordering::SeqCst);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// The node's own lifecycle gate: ready once started and not yet draining.
    pub fn is_ready(&self) -> bool {
        self.is_started() && !self.is_draining()
    }
}

/// Shared state behind the monitoring router.
pub struct MonitoringState {
    ctx: Arc<DriverContext>,
    metrics: Arc<NodeMetrics>,
    readiness: Readiness,
    recovery: RecoveryStatus,
    /// The queue-lag and readiness sampler owner. It stays in place while a stop awaits,
    /// so a caller cancelled mid-wait releases the lock and a later call resumes on
    /// the same owner. The ops HTTP task drains separately.
    queue_refresher: tokio::sync::Mutex<Option<QueueRefresher>>,
    volumes: Arc<VolumeMetrics>,
}

impl MonitoringState {
    /// Builds the monitoring state and registers the built-in scrape-time sources.
    pub fn new(
        ctx: Arc<DriverContext>,
        metrics: Arc<NodeMetrics>,
        readiness: Readiness,
    ) -> Arc<Self> {
        Self::with_recovery(ctx, metrics, readiness, RecoveryStatus::new())
    }

    /// Same, but reporting the recovery status the caller also hands to the
    /// recovery driver.
    pub fn with_recovery(
        ctx: Arc<DriverContext>,
        metrics: Arc<NodeMetrics>,
        readiness: Readiness,
        recovery: RecoveryStatus,
    ) -> Arc<Self> {
        metrics.register_collector(StorageCollector { ctx: ctx.clone() });
        let queue_metrics = register_queue_metrics(&metrics);
        let readiness_metrics = register_readiness_metrics(&metrics, readiness.clone());
        let volumes = Arc::new(VolumeMetrics::default());
        let queue_refresher = spawn_queue_refresher(
            Arc::downgrade(&ctx),
            queue_metrics,
            readiness_metrics,
            volumes.clone(),
            tokio_util::sync::CancellationToken::new(),
        );
        metrics.register_collector(RecoveryCollector {
            recovery: recovery.clone(),
        });
        if let Some(net_handle) = &ctx.net_handle {
            net_handle.notification_watch_metrics().register(&metrics);
        }
        Arc::new(Self {
            ctx,
            metrics,
            readiness,
            recovery,
            queue_refresher: tokio::sync::Mutex::new(Some(queue_refresher)),
            volumes,
        })
    }

    /// Exports the space of the volumes that hold the database and the blob content, read
    /// on each sampler tick. Only the first call takes effect.
    pub fn watch_volumes(&self, database: PathBuf, content: PathBuf) {
        let paths = [("database", database), ("content", content)];
        if self.volumes.paths.set(paths).is_ok() {
            self.volumes.register(&self.metrics);
        }
    }

    /// Cancels the queue-lag sampler and awaits its completion; call before the
    /// storage close on any teardown path. The owner stays in place across the
    /// await, so a caller dropped mid-wait cannot lose it.
    pub async fn stop_queue_refresher(&self) {
        let mut guard = self.queue_refresher.lock().await;
        let Some(refresher) = guard.as_mut() else {
            return;
        };
        if !refresher.stop().await {
            tracing::warn!("Queue-lag sampler did not complete cleanly");
        }
    }
}

pub fn router(state: Arc<MonitoringState>) -> Router {
    Router::new()
        .route("/health", get(healthz))
        .route("/healthz", get(healthz))
        .route("/ready", get(readyz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics_handler))
        .with_state(state)
        .layer(
            ServiceBuilder::new()
                .layer(TimeoutLayer::with_status_code(
                    StatusCode::REQUEST_TIMEOUT,
                    OPS_REQUEST_TIMEOUT,
                ))
                .layer(GlobalConcurrencyLimitLayer::new(OPS_MAX_REQUESTS)),
        )
}

/// Serves the monitoring router on an already-bound listener until it stops.
pub async fn serve_ops(
    listener: tokio::net::TcpListener,
    state: Arc<MonitoringState>,
) -> std::io::Result<()> {
    axum::serve(listener, router(state).into_make_service()).await
}

/// Liveness: fails only on a storage fault that a restart alone can clear. The node itself stays
/// up and keeps serving what it can. A cheap, lock-free read; never blocks or awaits.
async fn healthz(State(state): State<Arc<MonitoringState>>) -> Response {
    match state.ctx.storage_handle.fault() {
        Some(fault) => (StatusCode::SERVICE_UNAVAILABLE, fault.to_string()).into_response(),
        None => (StatusCode::OK, "ok").into_response(),
    }
}

async fn readyz(State(state): State<Arc<MonitoringState>>) -> Response {
    let report = check_readiness(&state.ctx, &state.readiness).await;
    // Degraded remote recovery is reported, never a readiness failure: a locally
    // safe node must not leave Service capacity because a peer is down.
    let ready = report.startup.ok && report.storage.ok && report.sync.ok;

    let recovery = state.recovery.snapshot();
    let body = ReadinessBody {
        ready,
        checks: ReadinessChecks {
            startup: report.startup.status,
            storage: report.storage.status,
            sync: report.sync.status,
        },
        recovery: RecoveryBody {
            state: recovery.state.label(),
            topics_remaining: recovery.topics_remaining,
            last_progress_timestamp: recovery.last_progress_timestamp,
            last_error_class: recovery.last_error.map(|error| error.label()),
        },
    };
    let code = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(body)).into_response()
}

async fn metrics_handler(State(state): State<Arc<MonitoringState>>) -> Response {
    state.metrics.set_node_started(state.readiness.is_started());
    let body = state.metrics.render();
    (
        [(
            header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

#[derive(Serialize)]
struct ReadinessBody {
    ready: bool,
    checks: ReadinessChecks,
    recovery: RecoveryBody,
}

#[derive(Serialize)]
struct ReadinessChecks {
    startup: String,
    storage: String,
    sync: String,
}

/// Stable operational fields only: never ids, credentials, payloads, or
/// unbounded error strings.
#[derive(Serialize)]
struct RecoveryBody {
    state: &'static str,
    topics_remaining: u64,
    last_progress_timestamp: u64,
    last_error_class: Option<&'static str>,
}

struct CheckOutcome {
    ok: bool,
    status: String,
}

impl CheckOutcome {
    fn ok() -> Self {
        Self::ok_with("ok")
    }

    fn ok_with(status: impl Into<String>) -> Self {
        Self {
            ok: true,
            status: status.into(),
        }
    }

    fn failed(reason: impl std::fmt::Display) -> Self {
        Self {
            ok: false,
            status: format!("failed: {reason}"),
        }
    }
}

/// The outcome of each `/readyz` check, in the order of `READINESS_CHECKS`.
struct ReadinessReport {
    startup: CheckOutcome,
    storage: CheckOutcome,
    sync: CheckOutcome,
}

/// Runs the `/readyz` checks. The refresher samples the same checks into gauges.
async fn check_readiness(ctx: &DriverContext, readiness: &Readiness) -> ReadinessReport {
    let draining = readiness.is_draining();
    let startup = if let Some(wait) = readiness.waiting() {
        CheckOutcome::failed(wait)
    } else if !readiness.is_started() {
        CheckOutcome::failed("node has not finished startup")
    } else if draining {
        CheckOutcome::failed("node is draining")
    } else {
        CheckOutcome::ok()
    };
    let (storage, sync) = if draining {
        (
            CheckOutcome::failed("not checked while node is draining"),
            CheckOutcome::failed("not checked while node is draining"),
        )
    } else {
        (check_storage(ctx).await, check_sync(ctx).await)
    };
    ReadinessReport {
        startup,
        storage,
        sync,
    }
}

async fn check_storage(ctx: &DriverContext) -> CheckOutcome {
    if ctx.storage_handle.channel_closed() {
        return CheckOutcome::failed("storage effect channel closed");
    }
    let probe = ctx.probe_storage();
    match tokio::time::timeout(STORAGE_PROBE_TIMEOUT, probe).await {
        Ok(Event::Storage(StorageEvent::ReadResult { .. })) => {
            let writes =
                tokio::time::timeout(STORAGE_PROBE_TIMEOUT, ctx.storage_handle.accepts_writes());
            write_outcome(writes.await.ok())
        }
        Ok(Event::Storage(StorageEvent::Error { error })) => {
            tracing::warn!(%error, "readiness storage probe failed");
            CheckOutcome::failed("storage read failed")
        }
        Ok(other) => {
            tracing::warn!(?other, "readiness storage probe returned unexpected event");
            CheckOutcome::failed("unexpected storage event")
        }
        Err(_) => CheckOutcome::failed("storage probe timed out"),
    }
}

/// A database that refuses writes still serves reads, so readiness also needs writes accepted.
/// `None` means the write check timed out.
fn write_outcome(accepts: Option<bool>) -> CheckOutcome {
    match accepts {
        Some(true) => CheckOutcome::ok(),
        Some(false) => CheckOutcome::failed("storage refuses writes"),
        None => CheckOutcome::failed("storage write check timed out"),
    }
}

async fn check_sync(ctx: &DriverContext) -> CheckOutcome {
    if ctx.net_handle.is_none() {
        return CheckOutcome::failed("document sync node not attached");
    }
    let probe = ctx.probe_outbox();
    match tokio::time::timeout(SYNC_PROBE_TIMEOUT, probe).await {
        Ok(Event::Storage(StorageEvent::IterResult { .. })) => {
            CheckOutcome::ok_with("ok: document sync attached; outbox readable")
        }
        Ok(Event::Storage(StorageEvent::Error { error })) => {
            tracing::warn!(%error, "readiness document sync probe failed");
            CheckOutcome::failed("document sync outbox probe failed")
        }
        Ok(other) => {
            tracing::warn!(
                ?other,
                "readiness document sync probe returned unexpected event"
            );
            CheckOutcome::failed("unexpected document sync event")
        }
        Err(_) => CheckOutcome::failed("document sync outbox probe timed out"),
    }
}

/// Scrape-time collector mirroring the storage handle's internal counters into
/// the registry. Reads snapshots synchronously, so it never sends effects of its
/// own; the monotonic totals are exported as counters, not gauges.
#[derive(Debug)]
struct StorageCollector {
    ctx: Arc<DriverContext>,
}

impl Collector for StorageCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let snapshot = self.ctx.storage_handle.snapshot_metrics();

        for (name, help, value) in [
            (
                "storage_requests",
                "Total storage effect requests dispatched",
                snapshot.requests_total,
            ),
            (
                "storage_errors",
                "Total storage effect errors observed",
                snapshot.errors_total,
            ),
            (
                "storage_conflicts",
                "Total storage transaction conflicts observed",
                snapshot.conflicts_total,
            ),
            (
                "storage_failures",
                "Total storage effect errors that ended a request, transaction conflicts excluded",
                snapshot.failed_total,
            ),
        ] {
            let counter = ConstCounter::new(value);
            let metric_encoder =
                encoder.encode_descriptor(name, help, None, counter.metric_type())?;
            counter.encode(metric_encoder)?;
        }

        let in_flight = ConstGauge::new(self.ctx.storage_handle.in_flight() as i64);
        let metric_encoder = encoder.encode_descriptor(
            "storage_effects_in_flight",
            "Storage effects currently enqueued or being processed",
            None,
            in_flight.metric_type(),
        )?;
        in_flight.encode(metric_encoder)?;

        let channel_closed = ConstGauge::new(i64::from(snapshot.channel_closed));
        let metric_encoder = encoder.encode_descriptor(
            "storage_channel_closed",
            "1 when the storage effect channel has closed",
            None,
            channel_closed.metric_type(),
        )?;
        channel_closed.encode(metric_encoder)?;

        Ok(())
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct QueueLabels {
    queue: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CheckLabels {
    check: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct VolumeLabels {
    volume: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RecoveryStateLabels {
    state: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RecoveryOutcomeLabels {
    outcome: &'static str,
}

/// Scrape-time view of the recovery status. Reads a lock-free snapshot, so it
/// never sends an effect or awaits a peer, and its label sets are closed.
#[derive(Debug)]
struct RecoveryCollector {
    recovery: RecoveryStatus,
}

impl Collector for RecoveryCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let snapshot = self.recovery.snapshot();

        let states = Family::<RecoveryStateLabels, Gauge>::default();
        for state in RecoveryState::ALL {
            states
                .get_or_create(&RecoveryStateLabels {
                    state: state.label(),
                })
                .set(i64::from(state == snapshot.state));
        }
        let metric_encoder = encoder.encode_descriptor(
            "recovery_state",
            "1 for the node's current remote recovery state",
            None,
            states.metric_type(),
        )?;
        states.encode(metric_encoder)?;

        let remaining = ConstGauge::new(snapshot.topics_remaining as i64);
        let metric_encoder = encoder.encode_descriptor(
            "recovery_topics_remaining",
            "Unresolved and unvisited topics in the current recovery rotation",
            None,
            remaining.metric_type(),
        )?;
        remaining.encode(metric_encoder)?;

        let progress = ConstGauge::new(snapshot.last_progress_timestamp as i64);
        let metric_encoder = encoder.encode_descriptor(
            "recovery_last_progress_timestamp_seconds",
            "Unix timestamp when recovery started or last made measurable progress",
            None,
            progress.metric_type(),
        )?;
        progress.encode(metric_encoder)?;

        // A fresh family starts at zero.
        let passes = Family::<RecoveryOutcomeLabels, Counter>::default();
        for outcome in RecoveryOutcome::ALL {
            passes
                .get_or_create(&RecoveryOutcomeLabels {
                    outcome: outcome.label(),
                })
                .inc_by(self.recovery.pass_total(outcome));
        }
        let metric_encoder = encoder.encode_descriptor(
            "recovery_pass",
            "Completed remote recovery passes by outcome",
            None,
            passes.metric_type(),
        )?;
        passes.encode(metric_encoder)?;

        Ok(())
    }
}

/// Background-updated space gauges of the volumes that hold the node's data. A sample asks
/// only the two data paths, each on its own thread, so no runtime worker waits on a file system.
#[derive(Debug, Default)]
struct VolumeMetrics {
    paths: OnceLock<[(&'static str, PathBuf); 2]>,
    available: Family<VolumeLabels, Gauge>,
    size: Family<VolumeLabels, Gauge>,
    /// Set while the read of that volume runs, so a hung file system holds at most one thread.
    /// Its lock also orders the publication and the withdrawal of that volume's gauges.
    reading: [Mutex<bool>; 2],
}

impl VolumeMetrics {
    /// Starts a read of each watched volume whose last read has finished.
    fn refresh(self: &Arc<Self>) {
        self.start_reads(Arc::new(read_space));
    }

    /// Reads each idle volume on a detached thread and returns the threads it started. Unlike the
    /// runtime's blocking pool, a thread stuck on a hung mount holds up neither the other volume
    /// nor the process exit. A volume whose last read still runs is left out: its value is old.
    fn start_reads(self: &Arc<Self>, read: SpaceProbe) -> Vec<std::thread::JoinHandle<()>> {
        let Some(paths) = self.paths.get() else {
            return Vec::new();
        };
        let mut started = Vec::new();
        for (index, &(volume, ref path)) in paths.iter().enumerate() {
            if !self.claim_read(volume, &mut self.lock_reading(index)) {
                continue;
            }
            let (volumes, read, path) = (self.clone(), read.clone(), path.clone());
            let thread = std::thread::Builder::new()
                .name(format!("volume-{volume}"))
                .spawn(move || {
                    let mut guard = ReadGuard {
                        volumes,
                        index,
                        volume,
                        space: None,
                    };
                    guard.space = read(path.as_path());
                });
            match thread {
                Ok(thread) => started.push(thread),
                Err(error) => {
                    tracing::warn!(volume, %error, "Could not start a volume space read");
                    *self.lock_reading(index) = false;
                }
            }
        }
        started
    }

    /// Claims the read of `volume` while its flag `reading` is locked. A volume whose last read
    /// still runs is withdrawn instead: its value is old.
    fn claim_read(&self, volume: &'static str, reading: &mut bool) -> bool {
        if *reading {
            self.set_space(volume, None);
            return false;
        }
        *reading = true;
        true
    }

    /// The reading flag of volume `index`, locked. Each holder sets it whole, so a holder that
    /// panicked left it valid.
    fn lock_reading(&self, index: usize) -> MutexGuard<'_, bool> {
        self.reading[index]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Sets the gauges of a volume, or leaves it out when its space cannot be read.
    fn set_space(&self, volume: &'static str, space: Option<Space>) {
        let labels = VolumeLabels { volume };
        match space {
            Some(space) => {
                self.available
                    .get_or_create(&labels)
                    .set(i64::try_from(space.available).unwrap_or(i64::MAX));
                self.size
                    .get_or_create(&labels)
                    .set(i64::try_from(space.size).unwrap_or(i64::MAX));
            }
            None => {
                self.available.remove(&labels);
                self.size.remove(&labels);
            }
        }
    }

    fn register(&self, metrics: &NodeMetrics) {
        metrics.register(
            "volume_available_bytes",
            "Bytes the node may still write on the volume that holds this data",
            self.available.clone(),
        );
        metrics.register(
            "volume_size_bytes",
            "Total bytes of the volume that holds this data",
            self.size.clone(),
        );
    }
}

/// Ends the read of one volume when its thread ends, also when the probe panics.
struct ReadGuard {
    volumes: Arc<VolumeMetrics>,
    index: usize,
    volume: &'static str,
    /// The space the probe returned; `None` while it runs, so a panic leaves the volume out.
    space: Option<Space>,
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        // Under the flag's lock a refresh cannot withdraw the gauges between these two steps.
        let mut reading = self.volumes.lock_reading(self.index);
        self.volumes.set_space(self.volume, self.space);
        *reading = false;
    }
}

/// The space of one file system in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Space {
    available: u64,
    size: u64,
}

/// Reads the space of the file system that holds a path.
type SpaceProbe = Arc<dyn Fn(&Path) -> Option<Space> + Send + Sync>;

/// Asks the file system that holds `path` itself, so links and network mounts count. A file
/// system that reports no size is left out.
#[cfg(not(windows))]
fn read_space(path: &Path) -> Option<Space> {
    let stat = rustix::fs::statvfs(path).ok()?;
    let size = stat.f_frsize.saturating_mul(stat.f_blocks);
    let available = stat.f_frsize.saturating_mul(stat.f_bavail);
    (size > 0).then_some(Space { available, size })
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn read_space(path: &Path) -> Option<Space> {
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let (mut available, mut size) = (0_u64, 0_u64);
    // SAFETY: `wide` is NUL-terminated and outlives the call, both outputs point to live u64
    // values, and the API accepts a null pointer for the unused free total.
    let read = unsafe {
        windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut available,
            &mut size,
            std::ptr::null_mut(),
        )
    };
    (read != 0 && size > 0).then_some(Space { available, size })
}

/// Background-updated depth and oldest-record age gauges for durable work
/// queues, reusing the same probes as the periodic `queue.lag` monitor.
struct QueueMetrics {
    depth: Family<QueueLabels, Gauge>,
    oldest_age_seconds: Family<QueueLabels, Gauge<f64, AtomicU64>>,
    depth_capped: Family<QueueLabels, Gauge>,
    probe_up: Family<QueueLabels, Gauge>,
    last_success_seconds: Family<QueueLabels, Gauge>,
}

impl QueueMetrics {
    fn seed(&self) {
        for queue in QUEUE_NAMES {
            let labels = QueueLabels { queue };
            self.depth.get_or_create(&labels).set(0);
            self.oldest_age_seconds.get_or_create(&labels).set(0.0);
            self.depth_capped.get_or_create(&labels).set(0);
            self.probe_up.get_or_create(&labels).set(0);
            self.last_success_seconds.get_or_create(&labels).set(0);
        }
    }

    fn apply(&self, queue: &'static str, probe: Result<QueueLagSnapshot, String>) {
        let labels = QueueLabels { queue };
        let Ok(snapshot) = probe else {
            self.probe_up.get_or_create(&labels).set(0);
            return;
        };
        self.depth.get_or_create(&labels).set(snapshot.depth as i64);
        self.oldest_age_seconds
            .get_or_create(&labels)
            .set(snapshot.oldest_age_ms as f64 / 1_000.0);
        self.depth_capped
            .get_or_create(&labels)
            .set(i64::from(snapshot.depth_capped));
        self.probe_up.get_or_create(&labels).set(1);
        self.last_success_seconds
            .get_or_create(&labels)
            .set((unix_timestamp_millis() / 1_000) as i64);
    }

    // Sampled on the foreground lane: queue depth must stay observable exactly
    // when the bulk lane is saturated.
    async fn refresh(&self, ctx: &DriverContext, reporter: &mut QueueLagReporter) {
        let net = ctx.net_handle.as_ref();
        let sample = reporter.sample(&ctx.storage_handle, net).await;
        self.apply(SYNC_OUTBOX_QUEUE, sample.document_sync_outbox);
        self.apply(
            METADATA_MATERIALIZATION_QUEUE,
            sample.metadata_materialization,
        );
        self.apply(DEAD_LETTER_QUEUE, sample.materialization_dead_letters);
        self.apply(BLOB_REPLICATION_QUEUE, sample.blob_replication);
        self.apply(METADATA_REFRESH_QUEUE, sample.reference_metadata_refresh);
        self.apply(SYNC_DELIVERY_QUEUE, sample.document_sync_delivery);
        self.apply(ADMIN_WAITING_QUEUE, sample.admin_waiting_events);
    }
}

/// Background-updated pass or fail gauges for the `/readyz` checks, so a scrape
/// never waits on a storage probe.
struct ReadinessMetrics {
    readiness: Readiness,
    checks: Family<CheckLabels, Gauge>,
}

impl ReadinessMetrics {
    fn apply(&self, report: &ReadinessReport) {
        let outcomes = [&report.startup, &report.storage, &report.sync];
        for (check, outcome) in READINESS_CHECKS.into_iter().zip(outcomes) {
            self.checks
                .get_or_create(&CheckLabels { check })
                .set(i64::from(outcome.ok));
        }
    }

    async fn refresh(&self, ctx: &DriverContext) {
        let report = check_readiness(ctx, &self.readiness).await;
        self.apply(&report);
    }
}

/// The queue-lag sampler: its cancellation token, its join handle, and the
/// observed completion are one owner, so stopping is always "cancel and await
/// completion" and a stop dropped mid-await cannot lose the handle.
struct QueueRefresher {
    cancel: tokio_util::sync::CancellationToken,
    handle: Pin<Box<tokio::task::JoinHandle<()>>>,
    completed: Option<bool>,
}

impl QueueRefresher {
    /// Cancels the sampler and awaits its exit. `true` means the task finished
    /// rather than panicked or was aborted. Idempotent and resumable: the join
    /// result is consumed once and later calls return the remembered outcome.
    async fn stop(&mut self) -> bool {
        self.cancel.cancel();
        if let Some(completed) = self.completed {
            return completed;
        }
        let completed = self.handle.as_mut().await.is_ok();
        self.completed = Some(completed);
        completed
    }
}

fn spawn_queue_refresher(
    ctx: Weak<DriverContext>,
    queue_metrics: Arc<QueueMetrics>,
    readiness_metrics: ReadinessMetrics,
    volumes: Arc<VolumeMetrics>,
    cancel: tokio_util::sync::CancellationToken,
) -> QueueRefresher {
    let task_cancel = cancel.clone();
    let handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(QUEUE_LAG_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut reporter = QueueLagReporter::default();
        loop {
            tokio::select! {
                _ = task_cancel.cancelled() => return,
                _ = interval.tick() => {}
            }
            let Some(ctx) = ctx.upgrade() else {
                return;
            };
            volumes.refresh();
            let sample = async {
                queue_metrics.refresh(ctx.as_ref(), &mut reporter).await;
                readiness_metrics.refresh(ctx.as_ref()).await;
            };
            tokio::select! {
                _ = task_cancel.cancelled() => return,
                _ = sample => {}
            }
        }
    });
    QueueRefresher {
        cancel,
        handle: Box::pin(handle),
        completed: None,
    }
}

fn register_queue_metrics(metrics: &NodeMetrics) -> Arc<QueueMetrics> {
    let depth = Family::<QueueLabels, Gauge>::default();
    metrics.register("queue_depth", "Durable work queue depth", depth.clone());
    let oldest_age_seconds = Family::<QueueLabels, Gauge<f64, AtomicU64>>::default();
    metrics.register_with_unit(
        "queue_oldest_age",
        "Age of the oldest record in a durable work queue",
        Unit::Seconds,
        oldest_age_seconds.clone(),
    );
    let depth_capped = Family::<QueueLabels, Gauge>::default();
    metrics.register(
        "queue_depth_capped",
        "1 when a queue depth probe stopped at its page cap",
        depth_capped.clone(),
    );
    let probe_up = Family::<QueueLabels, Gauge>::default();
    metrics.register(
        "queue_probe_up",
        "1 when the latest durable queue probe succeeded",
        probe_up.clone(),
    );
    let last_success_seconds = Family::<QueueLabels, Gauge>::default();
    metrics.register(
        "queue_probe_last_success_timestamp_seconds",
        "Unix timestamp of the latest successful durable queue probe",
        last_success_seconds.clone(),
    );

    let queue_metrics = Arc::new(QueueMetrics {
        depth,
        oldest_age_seconds,
        depth_capped,
        probe_up,
        last_success_seconds,
    });
    queue_metrics.seed();
    queue_metrics
}

fn register_readiness_metrics(metrics: &NodeMetrics, readiness: Readiness) -> ReadinessMetrics {
    let checks = Family::<CheckLabels, Gauge>::default();
    metrics.register(
        "readiness_check",
        "1 when the latest sample of this /readyz check passed",
        checks.clone(),
    );
    // Failed until the first sample, which runs as soon as the refresher starts.
    for check in READINESS_CHECKS {
        checks.get_or_create(&CheckLabels { check }).set(0);
    }
    ReadinessMetrics { readiness, checks }
}

#[cfg(test)]
#[path = "monitoring_tests.rs"]
mod tests;
