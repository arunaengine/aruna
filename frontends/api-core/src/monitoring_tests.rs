//! Tests the health, readiness and metrics endpoints and stopping the refresher.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::StorageEffect;
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE};
use aruna_ops_identity::shard::recovery::RecoveryError;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_storage::storage::worker::FjallStorage;
use axum::body::{Body, to_bytes};
use byteview::ByteView;
use http::Request;
use tower::ServiceExt;

fn ctx_with_storage(storage: StorageHandle) -> Arc<DriverContext> {
    Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    })
}

fn memory_ctx() -> Arc<DriverContext> {
    ctx_with_storage(MemoryStorage::open())
}

async fn request(router: &Router, path: &str) -> (StatusCode, String) {
    let response = router
        .clone()
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

/// A sampler that ignores its cancel token and finishes only when the test
/// says so, letting a stop caller be interrupted before real completion.
fn controlled_refresher(
    finished: Arc<AtomicBool>,
    release: Arc<tokio::sync::Notify>,
) -> QueueRefresher {
    let handle = tokio::spawn(async move {
        release.notified().await;
        finished.store(true, Ordering::SeqCst);
    });
    QueueRefresher {
        cancel: tokio_util::sync::CancellationToken::new(),
        handle: Box::pin(handle),
        completed: None,
    }
}

fn state_with_refresher(refresher: QueueRefresher) -> Arc<MonitoringState> {
    Arc::new(MonitoringState {
        ctx: ctx_with_storage(StorageHandle::new().0),
        metrics: Arc::new(NodeMetrics::new()),
        readiness: Readiness::new(),
        recovery: RecoveryStatus::new(),
        queue_refresher: tokio::sync::Mutex::new(Some(refresher)),
        volumes: Arc::default(),
    })
}

async fn wait_for_lock(state: &MonitoringState) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if state.queue_refresher.try_lock().is_err() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a stop caller must hold the refresher");
}

#[tokio::test]
async fn healthz_ok_live() {
    let ctx = memory_ctx();
    let ops = MonitoringState::new(ctx, Arc::new(NodeMetrics::new()), Readiness::new());
    let (status, body) = request(&router(ops), "/healthz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "ok");
}

#[tokio::test]
async fn healthz_fails_dead() {
    // A dropped receiver latches the storage channel-closed flag once an
    // effect is dispatched; liveness must then fail so k8s restarts the pod.
    let (storage, receivers) = StorageHandle::new();
    drop(receivers);
    let _ = storage
        .send_storage_effect(StorageEffect::Read {
            key_space: NODE_STATE_KEYSPACE,
            key: ByteView::from(NODE_STATE_KEY),
            txn_id: None,
        })
        .await;
    assert!(storage.channel_closed());
    let ops = MonitoringState::new(
        ctx_with_storage(storage),
        Arc::new(NodeMetrics::new()),
        Readiness::new(),
    );
    let (status, _body) = request(&router(ops), "/healthz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

// A database that refuses writes for good fails liveness with its reason and still serves reads.
#[tokio::test]
async fn healthz_fails_refused() {
    let ctx = memory_ctx();
    ctx.storage_handle.poison();
    let ops = MonitoringState::new(ctx.clone(), Arc::new(NodeMetrics::new()), Readiness::new());
    let (status, body) = request(&router(ops), "/healthz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("refuses writes"), "{body}");
    assert!(body.contains("restart the node"), "{body}");
    assert!(matches!(
        ctx.probe_storage().await,
        Event::Storage(StorageEvent::ReadResult { .. })
    ));
}

#[tokio::test]
async fn readyz_gates_startup() {
    // A real database, so the storage check runs its write probe.
    let temp = tempfile::tempdir().unwrap();
    let storage = FjallStorage::open(temp.path().to_str().unwrap()).unwrap();
    let ctx = ctx_with_storage(storage);
    let readiness = Readiness::new();
    let ops = MonitoringState::new(ctx, Arc::new(NodeMetrics::new()), readiness.clone());
    let router = router(ops);

    let (status, body) = request(&router, "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("\"startup\":\"failed"), "{body}");

    readiness.set_ready();
    let (status, body) = request(&router, "/readyz").await;
    // Sync still fails without an attached net handle, but startup is now ok.
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("\"startup\":\"ok\""), "{body}");
    assert!(body.contains("\"storage\":\"ok\""), "{body}");
}

#[test]
fn refused_writes_fail() {
    assert!(write_outcome(Some(true)).ok);
    let refused = write_outcome(Some(false));
    assert!(!refused.ok);
    assert_eq!(refused.status, "failed: storage refuses writes");
    assert!(!write_outcome(None).ok);
}

#[tokio::test]
async fn readyz_storage_failure() {
    let (storage, receivers) = StorageHandle::new();
    drop(receivers);
    let readiness = Readiness::new();
    readiness.set_ready();
    let ops = MonitoringState::new(
        ctx_with_storage(storage),
        Arc::new(NodeMetrics::new()),
        readiness,
    );
    let (status, body) = request(&router(ops), "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("\"storage\":\"failed"), "{body}");
}

// Degraded recovery is reported in the body, never as a 503.
#[tokio::test]
async fn readyz_reports_recovery() {
    let ctx = memory_ctx();
    let readiness = Readiness::new();
    readiness.set_ready();
    let recovery = RecoveryStatus::new();
    let ops = MonitoringState::with_recovery(
        ctx,
        Arc::new(NodeMetrics::new()),
        readiness,
        recovery.clone(),
    );
    let router = router(ops);

    let (_status, body) = request(&router, "/readyz").await;
    assert!(body.contains("\"state\":\"pending\""), "{body}");
    assert!(body.contains("\"last_error_class\":null"), "{body}");

    recovery.note_progress(3, 1_000);
    recovery.finish_pass(
        RecoveryOutcome::Partial,
        Some(RecoveryError::PeerUnavailable),
    );
    let (_status, body) = request(&router, "/readyz").await;
    assert!(body.contains("\"state\":\"degraded\""), "{body}");
    assert!(body.contains("\"topics_remaining\":3"), "{body}");
    assert!(
        body.contains("\"last_error_class\":\"peer_unavailable\""),
        "{body}"
    );
}

#[tokio::test]
async fn metrics_expose_recovery() {
    let ctx = memory_ctx();
    let recovery = RecoveryStatus::new();
    recovery.note_progress(2, 1_000);
    recovery.finish_pass(
        RecoveryOutcome::Partial,
        Some(RecoveryError::PeerUnavailable),
    );
    let ops = MonitoringState::with_recovery(
        ctx,
        Arc::new(NodeMetrics::new()),
        Readiness::new(),
        recovery,
    );
    let (status, body) = request(&router(ops), "/metrics").await;
    assert_eq!(status, StatusCode::OK);

    // One-hot over a finite state label, and nothing else in the label set.
    assert!(
        body.contains("aruna_recovery_state{state=\"degraded\"} 1"),
        "{body}"
    );
    assert!(
        body.contains("aruna_recovery_state{state=\"converged\"} 0"),
        "{body}"
    );
    assert!(body.contains("aruna_recovery_topics_remaining 2"), "{body}");
    assert!(
        body.contains("aruna_recovery_last_progress_timestamp_seconds "),
        "{body}"
    );
    assert!(
        body.contains("aruna_recovery_pass_total{outcome=\"partial\"} 1"),
        "{body}"
    );
    assert!(
        body.contains("aruna_recovery_pass_total{outcome=\"failed\"} 0"),
        "{body}"
    );
}

// Invariants 2 and 15: probes decide from local state only, so a context
// without a net handle still answers liveness without peer/cooldown state.
#[tokio::test]
async fn probes_ignore_peers() {
    let ctx = memory_ctx();
    assert!(ctx.net_handle.is_none());
    let readiness = Readiness::new();
    readiness.set_ready();
    let recovery = RecoveryStatus::new();
    recovery.finish_pass(
        RecoveryOutcome::Partial,
        Some(RecoveryError::PeerUnavailable),
    );
    let ops =
        MonitoringState::with_recovery(ctx, Arc::new(NodeMetrics::new()), readiness, recovery);
    let router = router(ops);

    let (status, body) = request(&router, "/healthz").await;
    assert_eq!(status, StatusCode::OK, "peer loss must not fail liveness");
    assert_eq!(body, "ok");

    // Readiness may fail its own local checks, never a peer, presence or
    // cooldown reason; the recovery object carries an unrelated error class.
    let (_status, body) = request(&router, "/readyz").await;
    let checks = body
        .split("\"checks\":")
        .nth(1)
        .and_then(|rest| rest.split('}').next())
        .unwrap_or_default()
        .to_ascii_lowercase();
    for forbidden in ["peer", "presence", "cooldown", "dht"] {
        assert!(
            !checks.contains(forbidden),
            "readiness leaked {forbidden} state: {body}"
        );
    }
}

#[tokio::test]
async fn readyz_reports_draining() {
    let ctx = memory_ctx();
    let readiness = Readiness::new();
    readiness.set_ready();
    let ops = MonitoringState::new(ctx, Arc::new(NodeMetrics::new()), readiness.clone());
    let router = router(ops);
    readiness.begin_drain();
    let (status, body) = request(&router, "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("node is draining"), "{body}");
    assert_eq!(
        body.matches("not checked while node is draining").count(),
        2
    );
}

// A restored node that waits for the others is alive, not ready, and says why.
#[tokio::test]
async fn readyz_reports_waiting() {
    let ctx = memory_ctx();
    let readiness = Readiness::new();
    let ops = MonitoringState::new(ctx, Arc::new(NodeMetrics::new()), readiness.clone());
    let router = router(ops);
    readiness.set_waiting(Some(StartWait::Restored));
    let (status, body) = request(&router, "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let reason = "restored node has not caught up with the other nodes";
    assert!(body.contains(reason), "{body}");
    let (status, _) = request(&router, "/healthz").await;
    assert_eq!(status, StatusCode::OK);
    readiness.set_waiting(None);
    readiness.set_ready();
    let (_, body) = request(&router, "/readyz").await;
    assert!(!body.contains(reason), "{body}");
}

#[tokio::test]
async fn readiness_gauges_sampled() {
    let metrics = NodeMetrics::new();
    let readiness = Readiness::new();
    let readiness_metrics = register_readiness_metrics(&metrics, readiness.clone());
    let ctx = memory_ctx();
    let help = concat!(
        "# HELP aruna_readiness_check 1 when the latest sample of this /readyz check passed.\n",
        "# TYPE aruna_readiness_check gauge\n",
    );
    assert!(metrics.render().contains(help));
    assert_checks(&metrics, [0, 0, 0]);

    // Without a net handle the sync check fails, as /readyz reports it.
    readiness.set_ready();
    readiness_metrics.refresh(ctx.as_ref()).await;
    assert_checks(&metrics, [1, 1, 0]);

    readiness.begin_drain();
    readiness_metrics.refresh(ctx.as_ref()).await;
    assert_checks(&metrics, [0, 0, 0]);
}

/// Asserts the readiness gauge of each check, in the order of `READINESS_CHECKS`.
fn assert_checks(metrics: &NodeMetrics, values: [i64; 3]) {
    let body = metrics.render();
    for (check, value) in READINESS_CHECKS.into_iter().zip(values) {
        let line = format!("\naruna_readiness_check{{check=\"{check}\"}} {value}\n");
        assert!(body.contains(&line), "missing {line}: {body}");
    }
}

// The refresher samples the checks without any /readyz request.
#[tokio::test]
async fn refresher_samples_readiness() {
    let metrics = Arc::new(NodeMetrics::new());
    let readiness = Readiness::new();
    readiness.set_ready();
    let ops = MonitoringState::new(memory_ctx(), metrics.clone(), readiness);
    let expected = "aruna_readiness_check{check=\"storage\"} 1\n";
    tokio::time::timeout(Duration::from_secs(5), async {
        while !metrics.render().contains(expected) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first refresher tick must sample readiness");
    ops.stop_queue_refresher().await;
}

#[test]
fn failure_retains_depth() {
    let queue_metrics = QueueMetrics {
        depth: Family::<QueueLabels, Gauge>::default(),
        oldest_age_seconds: Family::<QueueLabels, Gauge<f64, AtomicU64>>::default(),
        depth_capped: Family::<QueueLabels, Gauge>::default(),
        probe_up: Family::<QueueLabels, Gauge>::default(),
        last_success_seconds: Family::<QueueLabels, Gauge>::default(),
    };
    queue_metrics.seed();

    let labels = QueueLabels {
        queue: SYNC_OUTBOX_QUEUE,
    };
    assert_eq!(queue_metrics.probe_up.get_or_create(&labels).get(), 0);

    queue_metrics.apply(
        SYNC_OUTBOX_QUEUE,
        Ok(QueueLagSnapshot {
            depth: 7,
            depth_capped: true,
            oldest_age_ms: 2_500,
            due: 0,
        }),
    );
    assert_eq!(queue_metrics.depth.get_or_create(&labels).get(), 7);
    assert_eq!(queue_metrics.depth_capped.get_or_create(&labels).get(), 1);
    assert_eq!(queue_metrics.probe_up.get_or_create(&labels).get(), 1);
    let last_success = queue_metrics
        .last_success_seconds
        .get_or_create(&labels)
        .get();
    assert!(last_success > 0);

    queue_metrics.apply(SYNC_OUTBOX_QUEUE, Err("storage closed".to_string()));
    assert_eq!(queue_metrics.depth.get_or_create(&labels).get(), 7);
    assert_eq!(queue_metrics.depth_capped.get_or_create(&labels).get(), 1);
    assert_eq!(queue_metrics.probe_up.get_or_create(&labels).get(), 0);
    assert_eq!(
        queue_metrics
            .last_success_seconds
            .get_or_create(&labels)
            .get(),
        last_success
    );
}

// The owner cancels and joins in one step and reports a clean completion
// rather than dropping the task on the floor; the result is remembered.
#[tokio::test(start_paused = true)]
async fn refresher_stop_completes() {
    let metrics = NodeMetrics::new();
    let queue_metrics = register_queue_metrics(&metrics);
    let readiness_metrics = register_readiness_metrics(&metrics, Readiness::new());
    let mut refresher = spawn_queue_refresher(
        Weak::new(),
        queue_metrics,
        readiness_metrics,
        Arc::default(),
        tokio_util::sync::CancellationToken::new(),
    );

    assert!(refresher.stop().await);
    assert!(refresher.stop().await);
}

// A sampler blocked in a storage probe must still be cancelled and joined,
// and the completed owner stays in place so a later stop cannot race it.
#[tokio::test(start_paused = true)]
async fn stop_awaits_sample() {
    let (storage, receivers) = StorageHandle::new();
    let state = MonitoringState::new(
        ctx_with_storage(storage),
        Arc::new(NodeMetrics::new()),
        Readiness::new(),
    );
    // The first interval tick dispatches its probe; nobody answers it.
    tokio::task::yield_now().await;

    tokio::time::timeout(Duration::from_secs(5), state.stop_queue_refresher())
        .await
        .expect("cancellation must not wait for the unanswered probe");

    let guard = state.queue_refresher.lock().await;
    let refresher = guard.as_ref().expect("completed owner is retained");
    assert_eq!(refresher.completed, Some(true));
    drop(guard);
    drop(receivers);
}

// A stop caller dropped mid-await must not lose the sampler's completion:
// the owner stays shared and the next stop resumes waiting for the task.
#[tokio::test]
async fn stop_resumes_cancelled() {
    let finished = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let state = state_with_refresher(controlled_refresher(finished.clone(), release.clone()));

    let caller = tokio::spawn({
        let state = state.clone();
        async move { state.stop_queue_refresher().await }
    });
    wait_for_lock(&state).await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    // The dropped caller released the lock without the task completing.
    assert!(state.queue_refresher.try_lock().is_ok());
    assert!(!finished.load(Ordering::SeqCst));

    let resumed = tokio::spawn({
        let state = state.clone();
        async move { state.stop_queue_refresher().await }
    });
    wait_for_lock(&state).await;
    assert!(!resumed.is_finished(), "stop returned before completion");

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), resumed)
        .await
        .expect("resumed stop must complete")
        .unwrap();
    assert!(finished.load(Ordering::SeqCst));
}

// Two concurrent stops must both wait for the sampler to actually finish:
// neither returns before the task records its completion.
#[tokio::test]
async fn concurrent_stops_agree() {
    let finished = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let state = state_with_refresher(controlled_refresher(finished.clone(), release.clone()));

    let callers: Vec<_> = (0..2)
        .map(|_| {
            let state = state.clone();
            let finished = finished.clone();
            tokio::spawn(async move {
                state.stop_queue_refresher().await;
                assert!(
                    finished.load(Ordering::SeqCst),
                    "stop returned before the sampler completed"
                );
            })
        })
        .collect();
    wait_for_lock(&state).await;
    tokio::task::yield_now().await;
    assert!(callers.iter().all(|caller| !caller.is_finished()));
    assert!(!finished.load(Ordering::SeqCst));

    release.notify_one();
    for caller in callers {
        tokio::time::timeout(Duration::from_secs(5), caller)
            .await
            .expect("concurrent stop must complete")
            .unwrap();
    }
    assert!(finished.load(Ordering::SeqCst));
}

#[tokio::test]
async fn metrics_expose_storage() {
    let ctx = memory_ctx();
    let ops = MonitoringState::new(ctx, Arc::new(NodeMetrics::new()), Readiness::new());
    let response = router(ops)
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(
        content_type.starts_with("application/openmetrics-text"),
        "{content_type}"
    );
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(body.contains("aruna_build_info{version=\""), "{body}");
    assert!(body.contains("aruna_node_started 0"), "{body}");
    assert!(body.contains("aruna_storage_requests_total "), "{body}");
    assert!(
        body.contains("# TYPE aruna_storage_requests counter"),
        "{body}"
    );
    assert!(
        body.contains("aruna_queue_depth{queue=\"document_sync_outbox\"}"),
        "{body}"
    );
    assert!(body.contains("aruna_queue_oldest_age_seconds"), "{body}");
    assert!(
        body.contains("aruna_queue_probe_up{queue=\"document_sync_outbox\"}"),
        "{body}"
    );
    assert!(body.contains("aruna_storage_failures_total "), "{body}");
    assert!(
        body.contains("aruna_readiness_check{check=\"storage\"} "),
        "{body}"
    );
    // The alert rules read these series by name.
    for series in [
        "\naruna_storage_channel_closed 0\n",
        "\naruna_queue_depth{queue=\"metadata_materialization_dead_letters\"} ",
        "\naruna_queue_depth_capped{queue=\"document_sync_outbox\"} ",
        "\naruna_queue_probe_last_success_timestamp_seconds{queue=\"document_sync_outbox\"} ",
    ] {
        assert!(body.contains(series), "missing {series}: {body}");
    }
}

// A conflict counts as an error but not as a failure, because callers retry it.
#[tokio::test]
async fn storage_failures_exported() {
    let (storage, receivers) = StorageHandle::new();
    let receiver = receivers.foreground;
    let responder = std::thread::spawn(move || {
        for error in [
            StorageError::TransactionNotFound,
            StorageError::TransactionConflict,
        ] {
            let (_effect, response_tx, _span, _enqueued_at, _in_flight) =
                receiver.recv().expect("storage effect should arrive");
            assert!(response_tx.send(StorageEvent::Error { error }));
        }
    });
    for _ in 0..2 {
        let event = storage
            .send_storage_effect(StorageEffect::StartTransaction { read: false })
            .await;
        assert!(matches!(event, Event::Storage(StorageEvent::Error { .. })));
    }
    responder.join().unwrap();

    let metrics = NodeMetrics::new();
    metrics.register_collector(StorageCollector {
        ctx: ctx_with_storage(storage),
    });
    let body = metrics.render();
    let expected = concat!(
        "# HELP aruna_storage_requests Total storage effect requests dispatched\n",
        "# TYPE aruna_storage_requests counter\n",
        "aruna_storage_requests_total 2\n",
        "# HELP aruna_storage_errors Total storage effect errors observed\n",
        "# TYPE aruna_storage_errors counter\n",
        "aruna_storage_errors_total 2\n",
        "# HELP aruna_storage_conflicts Total storage transaction conflicts observed\n",
        "# TYPE aruna_storage_conflicts counter\n",
        "aruna_storage_conflicts_total 1\n",
        "# HELP aruna_storage_failures Total storage effect errors that ended a request, ",
        "transaction conflicts excluded\n",
        "# TYPE aruna_storage_failures counter\n",
        "aruna_storage_failures_total 1\n",
    );
    assert!(body.contains(expected), "{body}");
}

/// Sets each watched volume from `read`, as one finished sample does.
fn apply(volumes: &VolumeMetrics, read: fn(&Path) -> Option<Space>) {
    for &(volume, ref path) in volumes.paths.get().expect("watched volumes") {
        volumes.set_space(volume, read(path.as_path()));
    }
}

/// The database volume is half free and the content volume has 5% free.
fn fixed_space(path: &Path) -> Option<Space> {
    let available = if path.ends_with("database") { 500 } else { 50 };
    Some(Space {
        available,
        size: 1_000,
    })
}

#[tokio::test]
async fn volume_space_exported() {
    let state = state_with_refresher(controlled_refresher(Arc::default(), Arc::default()));
    let body = state.metrics.render();
    assert!(!body.contains("aruna_volume"), "{body}");
    state.watch_volumes(
        PathBuf::from("data/database"),
        PathBuf::from("data/blobstore"),
    );
    // A second call neither moves the volumes nor registers them twice.
    state.watch_volumes(PathBuf::from("other"), PathBuf::from("other"));
    apply(&state.volumes, fixed_space);

    let body = state.metrics.render();
    for expected in [
        concat!(
            "# HELP aruna_volume_available_bytes Bytes the node may still write on the volume ",
            "that holds this data.\n# TYPE aruna_volume_available_bytes gauge\n",
        ),
        "\naruna_volume_available_bytes{volume=\"database\"} 500\n",
        "\naruna_volume_available_bytes{volume=\"content\"} 50\n",
        concat!(
            "# HELP aruna_volume_size_bytes Total bytes of the volume that holds this data.\n",
            "# TYPE aruna_volume_size_bytes gauge\n",
        ),
        "\naruna_volume_size_bytes{volume=\"database\"} 1000\n",
        "\naruna_volume_size_bytes{volume=\"content\"} 1000\n",
    ] {
        assert!(body.contains(expected), "missing {expected}: {body}");
    }
    assert_eq!(body.matches("# TYPE aruna_volume_size_bytes").count(), 1);
}

// A volume whose space cannot be read is left out instead of reported as empty.
#[tokio::test]
async fn unreadable_volume_omitted() {
    let state = state_with_refresher(controlled_refresher(Arc::default(), Arc::default()));
    state.watch_volumes(
        PathBuf::from("data/database"),
        PathBuf::from("data/blobstore"),
    );
    apply(&state.volumes, fixed_space);
    apply(&state.volumes, |_| None);
    let body = state.metrics.render();
    assert!(!body.contains("aruna_volume_available_bytes{"), "{body}");
    assert!(!body.contains("aruna_volume_size_bytes{"), "{body}");
}

// A hung volume read holds one thread outside the runtime: the other volume and later samples
// go on, and the hung volume is read again only after its read returned.
#[tokio::test]
async fn stalled_volume_isolated() {
    let volumes = Arc::new(VolumeMetrics::default());
    let paths = [
        ("database", PathBuf::from("data/database")),
        ("content", PathBuf::from("data/blobstore")),
    ];
    volumes.paths.set(paths).expect("paths set once");
    let metrics = NodeMetrics::new();
    volumes.register(&metrics);
    let (release, stalled) = std::sync::mpsc::channel::<()>();
    let stalled = std::sync::Mutex::new(stalled);
    let (entered, entry) = std::sync::mpsc::channel::<()>();
    let entered = std::sync::Mutex::new(entered);
    let database_reads = Arc::new(AtomicU64::new(0));
    let outside = Arc::new(AtomicBool::new(true));
    let probe: SpaceProbe = {
        let (reads, outside) = (database_reads.clone(), outside.clone());
        Arc::new(move |path: &Path| {
            // A read on the runtime's blocking pool would hold up the runtime's shutdown.
            if tokio::runtime::Handle::try_current().is_ok() {
                outside.store(false, Ordering::SeqCst);
            }
            if path.ends_with("database") {
                reads.fetch_add(1, Ordering::SeqCst);
                entered.lock().unwrap().send(()).ok()?;
                stalled.lock().unwrap().recv().ok()?;
            }
            fixed_space(path)
        })
    };

    let started = volumes.start_reads(probe.clone());
    let [stuck, content] = <[_; 2]>::try_from(started).expect("both reads start");
    content.join().unwrap();
    entry.recv().unwrap();
    let body = metrics.render();
    assert!(
        body.contains("\naruna_volume_size_bytes{volume=\"content\"} 1000\n"),
        "{body}"
    );
    assert!(
        !body.contains("aruna_volume_size_bytes{volume=\"database\"}"),
        "{body}"
    );
    let again = volumes.start_reads(probe.clone());
    assert_eq!(again.len(), 1, "only the idle volume starts a read");
    for thread in again {
        thread.join().unwrap();
    }
    assert_eq!(database_reads.load(Ordering::SeqCst), 1);

    release.send(()).unwrap();
    stuck.join().unwrap();
    let body = metrics.render();
    assert!(
        body.contains("\naruna_volume_size_bytes{volume=\"database\"} 1000\n"),
        "{body}"
    );
    release.send(()).unwrap();
    for thread in volumes.start_reads(probe) {
        thread.join().unwrap();
    }
    assert_eq!(database_reads.load(Ordering::SeqCst), 2);
    assert!(
        outside.load(Ordering::SeqCst),
        "a volume read ran on the runtime"
    );
}

// A read that hangs after a good one withdraws the old value at the next refresh, and a returned
// read sets it again. A panicking probe leaves the volume out and lets the next read start.
#[test]
fn stalled_reading_withdrawn() {
    let volumes = Arc::new(VolumeMetrics::default());
    let paths = [
        ("database", PathBuf::from("data/database")),
        ("content", PathBuf::from("data/blobstore")),
    ];
    volumes.paths.set(paths).expect("paths set once");
    let metrics = NodeMetrics::new();
    volumes.register(&metrics);
    let (entered, entry) = std::sync::mpsc::channel::<()>();
    let (release, stalled) = std::sync::mpsc::channel::<()>();
    let stall = Arc::new(AtomicBool::new(false));
    let probe: SpaceProbe = {
        let stall = stall.clone();
        let entered = std::sync::Mutex::new(entered);
        let stalled = std::sync::Mutex::new(stalled);
        Arc::new(move |path: &Path| {
            if path.ends_with("database") && stall.load(Ordering::SeqCst) {
                entered.lock().unwrap().send(()).ok()?;
                stalled.lock().unwrap().recv().ok()?;
            }
            fixed_space(path)
        })
    };
    let join = |threads: Vec<std::thread::JoinHandle<()>>| {
        for thread in threads {
            thread.join().unwrap();
        }
    };
    let database = "\naruna_volume_size_bytes{volume=\"database\"} 1000\n";

    join(volumes.start_reads(probe.clone()));
    assert!(metrics.render().contains(database));

    stall.store(true, Ordering::SeqCst);
    let started = volumes.start_reads(probe.clone());
    let [stuck, content] = <[_; 2]>::try_from(started).expect("both reads start");
    content.join().unwrap();
    entry.recv().unwrap();
    join(volumes.start_reads(probe.clone()));
    let body = metrics.render();
    assert!(
        !body.contains("aruna_volume_size_bytes{volume=\"database\"}"),
        "{body}"
    );
    assert!(
        !body.contains("aruna_volume_available_bytes{volume=\"database\"}"),
        "{body}"
    );
    assert!(
        body.contains("\naruna_volume_size_bytes{volume=\"content\"} 1000\n"),
        "{body}"
    );

    stall.store(false, Ordering::SeqCst);
    release.send(()).unwrap();
    stuck.join().unwrap();
    assert!(metrics.render().contains(database));

    let failing: SpaceProbe = Arc::new(|path: &Path| {
        if path.ends_with("database") {
            panic!("the database probe failed");
        }
        fixed_space(path)
    });
    let started = volumes.start_reads(failing);
    let [failed, content] = <[_; 2]>::try_from(started).expect("both reads start");
    assert!(failed.join().is_err(), "the database probe panicked");
    content.join().unwrap();
    let body = metrics.render();
    assert!(
        !body.contains("aruna_volume_size_bytes{volume=\"database\"}"),
        "{body}"
    );
    let started = volumes.start_reads(probe);
    assert_eq!(started.len(), 2, "the panic cleared the reading flag");
    join(started);
    assert!(metrics.render().contains(database));
}

// A read that returns while a refresh decides publishes after that decision, so the refresh never
// withdraws the new value and never leaves one gauge of the volume without the other.
#[test]
fn finished_read_kept() {
    let volumes = Arc::new(VolumeMetrics::default());
    let paths = [
        ("database", PathBuf::from("data/database")),
        ("content", PathBuf::from("data/blobstore")),
    ];
    volumes.paths.set(paths).expect("paths set once");
    let metrics = NodeMetrics::new();
    volumes.register(&metrics);
    let (entered, entry) = std::sync::mpsc::channel::<()>();
    let (release, stalled) = std::sync::mpsc::channel::<()>();
    let (returned, back) = std::sync::mpsc::channel::<()>();
    let probe: SpaceProbe = {
        let entered = std::sync::Mutex::new(entered);
        let stalled = std::sync::Mutex::new(stalled);
        let returned = std::sync::Mutex::new(returned);
        Arc::new(move |path: &Path| {
            if path.ends_with("database") {
                entered.lock().unwrap().send(()).ok()?;
                stalled.lock().unwrap().recv().ok()?;
                returned.lock().unwrap().send(()).ok()?;
            }
            fixed_space(path)
        })
    };
    let started = volumes.start_reads(probe);
    let [reader, content] = <[_; 2]>::try_from(started).expect("both reads start");
    content.join().unwrap();
    entry.recv().unwrap();

    // The refresh holds the flag of the database volume while the read returns its value.
    let mut reading = volumes.lock_reading(0);
    release.send(()).unwrap();
    back.recv().unwrap();
    assert!(
        !volumes.claim_read("database", &mut reading),
        "the read still runs"
    );
    drop(reading);
    reader.join().unwrap();

    let body = metrics.render();
    for expected in [
        "\naruna_volume_available_bytes{volume=\"database\"} 500\n",
        "\naruna_volume_size_bytes{volume=\"database\"} 1000\n",
    ] {
        assert!(body.contains(expected), "missing {expected}: {body}");
    }
    assert!(!*volumes.lock_reading(0), "the read cleared its flag");
}

#[test]
fn reads_real_space() {
    let directory = std::env::current_dir().unwrap();
    let space = read_space(&directory).expect("the working directory lies on a file system");
    assert!(space.size > 0, "{space:?}");
    assert!(space.available <= space.size, "{space:?}");
}

// The sampler reads the watched volumes without any scrape.
#[tokio::test]
async fn refresher_reads_volumes() {
    let metrics = Arc::new(NodeMetrics::new());
    let ops = MonitoringState::new(memory_ctx(), metrics.clone(), Readiness::new());
    let directory = std::env::current_dir().unwrap();
    ops.watch_volumes(directory.clone(), directory);
    let expected = "\naruna_volume_size_bytes{volume=\"content\"} ";
    tokio::time::timeout(Duration::from_secs(5), async {
        while !metrics.render().contains(expected) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first refresher tick must read the volumes");
    ops.stop_queue_refresher().await;
}
