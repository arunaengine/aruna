//! Tests the shutdown order and its time budgets, and that storage, children and listeners close.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::StorageEffect;
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::structs::execution::job::identity::{JobExecutionClass, JobId, JobState};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use aruna_test_harness::jobs::{claim_job, insert_job, read_job_record};
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::tempdir;

fn node_shutdown(shutdown: Shutdown, storage_handle: StorageHandle) -> NodeShutdown {
    NodeShutdown {
        shutdown,
        readiness: Readiness::new(),
        rest: None,
        s3: None,
        portal: None,
        session_s3: None,
        smb: None,
        nfs: None,
        https: None,
        query: None,
        workflow: None,
        monitoring: None,
        task_handle: TaskHandle::new(),
        jobs_runtime: JobsRuntime::new(),
        driver_ctx: Arc::new(DriverContext::storage_only(storage_handle.clone())),
        net_handle: None,
        graph_handle: None,
        blob_handle: None,
        storage_handle,
        ops: None,
        grace: MIN_SHUTDOWN_GRACE,
    }
}

fn open_storage(dir: &tempfile::TempDir) -> StorageHandle {
    aruna_storage::storage::worker::FjallStorage::open(dir.path().to_str().expect("utf8 path"))
        .expect("storage opens")
}

// Workers, jobs and timers read and write through the loopback listener while they drain, so
// a child still draining reaches it, and it is closed once the sequence returns.
#[tokio::test]
async fn query_stops_last() {
    let dir = tempdir().unwrap();
    let storage = open_storage(&dir);
    let context = Arc::new(DriverContext::storage_only(storage.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = aruna_api::s3::server::S3Server::new(
        address.to_string().as_str(),
        "localhost",
        context,
        aruna_api::s3::server::S3Settings {
            realm_id: aruna_core::structs::identity::realm::RealmId::from_bytes([1; 32]),
            node_id: iroh::SecretKey::from_bytes(&[2; 32]).public(),
            encryption_key: aruna_core::credential_encryption::CredentialEncryptionKey::random(),
            rocrate_limits: Default::default(),
            cors: aruna_api::cors::CorsConfig::new(Vec::new()),
        },
        Arc::new(aruna_core::metrics::NodeMetrics::new()),
    )
    .await
    .unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let (_, handle) = server.run_with_listener(listener, stop.clone()).unwrap();
    let shutdown = Shutdown::new();
    let (reached, token) = (Arc::new(AtomicBool::new(false)), shutdown.token());
    let seen = reached.clone();
    shutdown.spawn(async move {
        token.cancelled().await;
        let connected = tokio::net::TcpStream::connect(address).await.is_ok();
        seen.store(connected, Ordering::SeqCst);
    });
    let mut owners = node_shutdown(shutdown, storage);
    owners.query = Some(crate::startup::query::QueryListener { handle, stop });

    owners.run().await;

    assert!(reached.load(Ordering::SeqCst));
    assert!(tokio::net::TcpStream::connect(address).await.is_err());
}

// A phase whose future never resolves must return without running the rest
// of it; an ignored budget hangs the test until the job timeout.
#[tokio::test]
async fn phase_honors_budget() {
    let mut completed = false;

    phase("stuck", Duration::ZERO, async {
        std::future::pending::<()>().await;
        completed = true;
    })
    .await;

    assert!(!completed);
}

// The inbound drain must leave the forced teardown behind it its own time,
// or the outer phase timeout drops that teardown unrun.
#[test]
fn drain_reserves_teardown() {
    assert_eq!(
        net_drain_budget(Duration::from_secs(10)),
        Duration::from_secs(3)
    );
    assert_eq!(net_drain_budget(Duration::from_secs(1)), Duration::ZERO);
}

// The task abort command gets time after its drain expires.
#[test]
fn task_reserves_abort() {
    assert_eq!(
        task_drain_budget(Duration::from_secs(5)),
        Duration::from_secs(3)
    );
    assert_eq!(task_drain_budget(Duration::from_secs(1)), Duration::ZERO);
}

// A stop with no time left to wait for a job still hands its lease back.
#[tokio::test]
async fn stop_returns_leases() {
    let dir = tempdir().expect("temp dir");
    let mut sequence = node_shutdown(Shutdown::new(), open_storage(&dir));
    sequence.grace = TAIL_RESERVE;
    let context = sequence.driver_ctx.clone();
    let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let (job_id, realm) = (JobId::from_bytes([1; 16]), RealmId::from_bytes([1; 32]));
    let payload = JobPayload::WriteRunCrate { for_job: job_id };
    let record = JobRecord::new(job_id, payload, UserId::nil(realm), node_id, 1, 1, None);
    insert_job(&context, &record).await.unwrap();
    claim_job(&context, job_id, node_id, 1).await.unwrap();
    let claimed = read_job_record(&context, job_id, None).await.unwrap();
    // The slot is never given back, like that of a job that ignores the stop.
    (sequence.jobs_runtime).admit(&claimed.unwrap(), 1, |_| unreachable!("still admitting"));

    sequence.run().await;

    let stored = read_job_record(&context, job_id, None).await.unwrap();
    assert_eq!(stored.unwrap().state, JobState::Queued);
}

// A container job goes on through a stop. The outcome names it, so a declined wipe has a reason.
#[tokio::test]
async fn stop_names_containers() {
    let dir = tempdir().expect("temp dir");
    let mut sequence = node_shutdown(Shutdown::new(), open_storage(&dir));
    sequence.grace = TAIL_RESERVE;
    let job_id = JobId::from_bytes([1; 16]);
    (sequence.jobs_runtime).register_test_execution(job_id, JobExecutionClass::ExternalAttempt);

    let outcome = sequence.run().await;

    assert_eq!(outcome.running_jobs, vec![job_id]);
    assert!(!outcome.complete());
}

// At the smallest configured grace every protected phase still gets its
// whole slice, and the writers get what the tail does not claim.
#[test]
fn slices_protect_tail() {
    // Worst case at each grace: ingress burned its whole quarter and every
    // phase then spends everything it is allowed.
    for grace in [MIN_SHUTDOWN_GRACE, DEFAULT_SHUTDOWN_GRACE] {
        let mut remaining = grace - grace / INGRESS_BUDGET_DIVISOR;
        let writers = writer_budget(remaining);
        assert_eq!(writers, remaining - TAIL_RESERVE);
        remaining -= writers;
        assert_eq!(remaining, TAIL_RESERVE);

        let net = phase_slice(
            remaining,
            METADATA_SLICE + BLOB_SLICE + STORAGE_SLICE,
            NET_SLICE,
        );
        assert_eq!(net, NET_SLICE);
        remaining -= net;
        let metadata = phase_slice(remaining, BLOB_SLICE + STORAGE_SLICE, METADATA_SLICE);
        assert_eq!(metadata, METADATA_SLICE);
        remaining -= metadata;
        let blob = phase_slice(remaining, STORAGE_SLICE, BLOB_SLICE);
        assert_eq!(blob, BLOB_SLICE);
        remaining -= blob;
        assert_eq!(
            phase_slice(remaining, Duration::ZERO, STORAGE_SLICE),
            STORAGE_SLICE
        );
    }
    // Time an earlier phase did not spend carries forward but never widens
    // a later slice.
    assert_eq!(
        phase_slice(Duration::from_secs(30), Duration::ZERO, STORAGE_SLICE),
        STORAGE_SLICE
    );
}

// A programmatically shortened budget saturates instead of underflowing.
#[test]
fn slices_saturate_short() {
    assert_eq!(writer_budget(Duration::from_secs(3)), Duration::ZERO);
    assert_eq!(
        phase_slice(Duration::from_secs(3), TAIL_RESERVE, NET_SLICE),
        Duration::ZERO
    );
    assert_eq!(
        phase_slice(Duration::from_millis(500), STORAGE_SLICE, BLOB_SLICE),
        Duration::ZERO
    );
    assert_eq!(
        phase_slice(Duration::from_millis(500), Duration::ZERO, STORAGE_SLICE),
        Duration::from_millis(500)
    );
}

// Every bounded phase keeps the reserve for the work behind it. A budget
// inside its reserve yields zero, and the zero-budget case stays zero.
#[test]
fn budget_arithmetic() {
    assert_eq!(
        writer_budget(TAIL_RESERVE + Duration::from_secs(4)),
        Duration::from_secs(4)
    );
    assert_eq!(writer_budget(TAIL_RESERVE), Duration::ZERO);
    assert_eq!(
        writer_budget(TAIL_RESERVE - Duration::from_secs(1)),
        Duration::ZERO
    );

    assert_eq!(
        task_drain_budget(TASK_ABORT_MARGIN + Duration::from_secs(1)),
        Duration::from_secs(1)
    );
    assert_eq!(task_drain_budget(TASK_ABORT_MARGIN), Duration::ZERO);
    assert_eq!(
        task_drain_budget(TASK_ABORT_MARGIN - Duration::from_secs(1)),
        Duration::ZERO
    );

    let net_reserve = FORCED_INBOUND_DRAIN + NET_TEARDOWN_MARGIN;
    assert_eq!(
        net_drain_budget(net_reserve + Duration::from_secs(1)),
        Duration::from_secs(1)
    );
    assert_eq!(net_drain_budget(net_reserve), Duration::ZERO);
    assert_eq!(
        net_drain_budget(net_reserve - Duration::from_secs(1)),
        Duration::ZERO
    );

    let grace = Duration::from_secs(20);
    assert_eq!(ingress_budget(grace, grace), grace / INGRESS_BUDGET_DIVISOR);
    assert_eq!(
        ingress_budget(grace, Duration::from_secs(1)),
        Duration::from_secs(1)
    );
    assert_eq!(ingress_budget(grace, Duration::ZERO), Duration::ZERO);
    assert_eq!(
        ingress_budget(Duration::ZERO, Duration::ZERO),
        Duration::ZERO
    );
}

// A configured grace too small for the protected tail is invalid, not a
// shorter sequence.
#[test]
fn grace_below_floor() {
    assert_eq!(parse_grace("10"), DEFAULT_SHUTDOWN_GRACE);
    assert_eq!(parse_grace("0"), DEFAULT_SHUTDOWN_GRACE);
    assert_eq!(parse_grace("nonsense"), DEFAULT_SHUTDOWN_GRACE);
    assert_eq!(parse_grace(" 16 "), MIN_SHUTDOWN_GRACE);
    assert_eq!(parse_grace("25"), Duration::from_secs(25));
}

#[test]
fn budget_reaches_zero() {
    let past = Instant::now()
        .checked_sub(Duration::from_millis(200))
        .expect("monotonic clock has room");

    assert_eq!(
        Budget::new(past, Duration::from_millis(100)).remaining(),
        Duration::ZERO
    );
    assert!(Budget::new(Instant::now(), Duration::from_secs(60)).remaining() > Duration::ZERO);
}

// The ingress phase never gets more than its fraction of the grace.
#[test]
fn ingress_caps_budget() {
    let grace = Duration::from_secs(20);

    assert_eq!(ingress_budget(grace, grace), Duration::from_secs(5));
    assert_eq!(
        ingress_budget(grace, Duration::from_secs(1)),
        Duration::from_secs(1)
    );
}

// The whole point of the sequence: after it returns, no write lands.
#[tokio::test]
async fn shutdown_closes_storage() {
    let dir = tempdir().expect("temp dir");
    let storage_handle = open_storage(&dir);
    let sequence = node_shutdown(Shutdown::new(), storage_handle.clone());
    let readiness = sequence.readiness.clone();
    readiness.set_ready();

    let outcome = sequence.run().await;

    assert!(outcome.complete());
    assert!(!readiness.is_ready());
    assert!(readiness.is_draining());
    let event = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: "late",
            key: b"key".to_vec().into(),
            value: b"value".to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
    assert_eq!(storage_handle.rejected_writes(), 1);
}

// Registered children are cancelled and joined before the close.
#[tokio::test]
async fn shutdown_joins_children() {
    let dir = tempdir().expect("temp dir");
    let storage_handle = open_storage(&dir);
    let shutdown = Shutdown::new();
    let stopped = Arc::new(AtomicBool::new(false));

    let child_shutdown = shutdown.clone();
    let child_stopped = stopped.clone();
    let child_storage = storage_handle.clone();
    shutdown.spawn(async move {
        child_shutdown.cancelled().await;
        // A child still writing here is inside the drain, so it commits
        // before the close rather than behind it.
        child_storage
            .send_storage_effect(StorageEffect::Write {
                key_space: "child",
                key: b"key".to_vec().into(),
                value: b"value".to_vec().into(),
                txn_id: None,
            })
            .await;
        child_stopped.store(true, Ordering::SeqCst);
    });

    node_shutdown(shutdown.clone(), storage_handle.clone())
        .run()
        .await;

    assert!(stopped.load(Ordering::SeqCst));
    assert_eq!(shutdown.tracked_children(), 0);
    assert_eq!(storage_handle.rejected_writes(), 0);
}

// Ingress listeners driven by the shutdown token are joined with the
// sequence instead of being left to their cancellation token. S3 handles
// carry their connection tracker and are covered in the listener tests.
#[tokio::test]
async fn portal_listener_joined() {
    let dir = tempdir().expect("temp dir");
    let storage_handle = open_storage(&dir);
    let shutdown = Shutdown::new();
    let stopped = Arc::new(AtomicBool::new(false));

    let child_shutdown = shutdown.clone();
    let child_stopped = stopped.clone();
    let handle = tokio::spawn(async move {
        child_shutdown.cancelled().await;
        child_stopped.store(true, Ordering::SeqCst);
    });

    let mut sequence = node_shutdown(shutdown.clone(), storage_handle.clone());
    sequence.portal = Some(handle);

    sequence.run().await;

    assert!(stopped.load(Ordering::SeqCst));
}

// An ingress response that never finishes may burn at most its capped slice,
// not the whole grace.
#[tokio::test]
async fn ingress_hang_bounded() {
    let dir = tempdir().expect("temp dir");
    let storage_handle = open_storage(&dir);
    let mut sequence = node_shutdown(Shutdown::new(), storage_handle.clone());
    sequence.rest = Some(tokio::spawn(async {
        std::future::pending::<()>().await;
        Ok(())
    }));
    sequence.grace = Duration::from_secs(2);

    sequence.run().await;

    assert!(storage_handle.writes_closed());
}

// With no budget left for any soft drain, every writer must still have
// stopped admitting work before storage is closed.
#[tokio::test]
async fn zero_budget_closes() {
    let dir = tempdir().expect("temp dir");
    let storage_handle = open_storage(&dir);
    let shutdown = Shutdown::new();
    let mut sequence = node_shutdown(shutdown.clone(), storage_handle.clone());
    let task_handle = sequence.task_handle.clone();
    let jobs_runtime = sequence.jobs_runtime.clone();
    sequence.grace = Duration::ZERO;
    assert!(jobs_runtime.available_slots() > 0);

    sequence.run().await;

    assert_eq!(jobs_runtime.available_slots(), 0);
    task_handle.close_admission();
    assert!(shutdown.is_triggered());
    let started = Arc::new(AtomicBool::new(false));
    let child_started = started.clone();
    shutdown.spawn(async move {
        child_started.store(true, Ordering::SeqCst);
    });
    assert_eq!(shutdown.tracked_children(), 0);
    tokio::task::yield_now().await;
    assert!(!started.load(Ordering::SeqCst));
    assert!(storage_handle.writes_closed());
}

// A child that ignores cancellation must not hold up the sequence.
#[tokio::test]
async fn stuck_child_bounded() {
    let dir = tempdir().expect("temp dir");
    let storage_handle = open_storage(&dir);
    let shutdown = Shutdown::new();
    shutdown.spawn(std::future::pending());
    let mut sequence = node_shutdown(shutdown.clone(), storage_handle.clone());
    sequence.grace = Duration::from_millis(200);

    let outcome = sequence.run().await;

    assert!(shutdown.is_triggered());
    assert!(storage_handle.writes_closed());
    assert!(!outcome.background_drained);
    assert!(!outcome.complete());
}

async fn bound_s3_server(
    storage_handle: StorageHandle,
    shutdown: &Shutdown,
) -> (std::net::SocketAddr, aruna_api::s3::server::S3ServerHandle) {
    use aruna_api::cors::CorsConfig;
    use aruna_api::s3::server::{S3Server, S3Settings};
    use aruna_core::listener::S3ServerTimeouts;
    use aruna_core::metrics::NodeMetrics;
    use aruna_core::structs::execution::job::input::RoCrateLimits;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_runner::driver::DriverContext;
    use std::sync::Arc;

    let driver_ctx = Arc::new(DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let secret = iroh::SecretKey::from_bytes(&[0x58; 32]);
    let server = S3Server::new(
        "127.0.0.1:0",
        "localhost",
        driver_ctx,
        S3Settings {
            realm_id: RealmId::from_bytes([0x58; 32]),
            node_id: secret.public(),
            encryption_key: aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                &secret.to_bytes(),
            ),
            rocrate_limits: RoCrateLimits::default(),
            cors: CorsConfig::default(),
        },
        Arc::new(NodeMetrics::new()),
    )
    .await
    .expect("s3 server builds")
    .with_timeouts(S3ServerTimeouts::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("s3 listener binds");
    let address = listener.local_addr().expect("s3 address");
    let (_bound, handle) = server
        .run_with_listener(listener, shutdown.token())
        .expect("s3 server runs");
    (address, handle)
}

// Both listeners drain active connection work past their slice, so only the
// retained forced cleanup releases them before storage closes. The clock
// stays real: a paused one advances over the storage and socket waits.
#[tokio::test]
async fn ingress_timeout_retains() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempdir().expect("temp dir");
    let storage_handle = open_storage(&dir);
    let shutdown = Shutdown::new();
    let (main_addr, main_s3) = bound_s3_server(storage_handle.clone(), &shutdown).await;
    let (session_addr, session_s3) = bound_s3_server(storage_handle.clone(), &shutdown).await;

    // An unfinished request head keeps one connection child reading per
    // listener. A finished request would be answered and closed, leaving
    // the graceful wait nothing to outlive.
    let mut main_client = tokio::net::TcpStream::connect(main_addr)
        .await
        .expect("main S3 connect");
    main_client
        .write_all(b"PUT /bucket/key HTTP/1.1\r\nHost: localhost\r\n")
        .await
        .expect("main partial head");
    let mut session_client = tokio::net::TcpStream::connect(session_addr)
        .await
        .expect("session S3 connect");
    session_client
        .write_all(b"PUT /bucket/key HTTP/1.1\r\nHost: localhost\r\n")
        .await
        .expect("session partial head");
    // Both servers must have admitted their connection before shutdown starts.
    let admitted = aruna_clock::testing::poll_until(Duration::from_secs(60), async || {
        let counts = [main_s3.connection_count(), session_s3.connection_count()];
        counts.iter().all(|count| *count > 0).then_some(())
    })
    .await;
    admitted.expect("both servers admit their connection");

    let mut sequence = node_shutdown(shutdown.clone(), storage_handle.clone());
    sequence.s3 = Some(main_s3);
    sequence.session_s3 = Some(session_s3);
    // The ingress slice is a quarter of this grace: the busy connections
    // outlive it and only the forced cleanup can stop them.
    sequence.grace = Duration::from_millis(200);

    let outcome = tokio::time::timeout(Duration::from_secs(60), sequence.run())
        .await
        .expect("the ingress phase expires on its slice, not on the connection");

    assert!(
        outcome.ingress_forced,
        "the busy connections must outlive the ingress slice"
    );
    assert!(storage_handle.writes_closed());
    for (label, client) in [("main", &mut main_client), ("session", &mut session_client)] {
        let mut buf = [0u8; 1];
        let released = tokio::time::timeout(Duration::from_secs(1), client.read(&mut buf)).await;
        assert!(
            matches!(released, Ok(Ok(0)) | Ok(Err(_))),
            "{label} S3 connection must be released before shutdown returns, got {released:?}"
        );
    }
}

// A handler that signals its start and then never completes on its own, so
// only a forced abort can end the run.
struct PendingTaskHandler {
    started: Arc<tokio::sync::Notify>,
}

impl aruna_scheduler::InboundTaskHandler for PendingTaskHandler {
    fn handle_timer<'life0, 'async_trait>(
        &'life0 self,
        _key: aruna_core::task::TaskKey,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: Sync + 'async_trait,
    {
        let started = self.started.clone();
        Box::pin(async move {
            started.notify_one();
            std::future::pending::<()>().await
        })
    }
}

// The tasks phase is timeout-wrapped. When its budget expires, the drain
// future is dropped and the scheduler must still own the running handler,
// so a resumed drain sees it instead of reporting a clean shutdown.
#[tokio::test]
async fn timeout_keeps_handler() {
    use aruna_core::effects::Effect;
    use aruna_core::handle::Handle;
    use aruna_core::task::{TaskEffect, TaskKey};

    let dir = tempdir().expect("temp dir");
    let storage_handle = open_storage(&dir);
    let sequence = node_shutdown(Shutdown::new(), storage_handle);
    let task_handle = sequence.task_handle.clone();
    let started = Arc::new(tokio::sync::Notify::new());
    task_handle
        .set_inbound_handler(Arc::new(PendingTaskHandler {
            started: started.clone(),
        }))
        .await;
    let _ = task_handle
        .send_effect(Effect::Task(TaskEffect::ResetTimer {
            key: TaskKey::DrainSyncOutbox,
            after: Duration::ZERO,
        }))
        .await;
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .expect("handler should start");

    let mut task_report = None;
    phase("tasks", Duration::from_millis(20), async {
        task_report = Some(task_handle.shutdown(Duration::from_secs(30)).await);
    })
    .await;
    assert!(
        task_report.is_none(),
        "the phase budget must interrupt the task drain"
    );

    let resumed = task_handle.shutdown(Duration::ZERO).await;
    assert_eq!(
        resumed.in_flight, 1,
        "the interrupted drain must keep the handler owned"
    );
    assert_eq!(resumed.aborted, 1);
    assert!(!resumed.drained());

    let settled = task_handle.shutdown(Duration::from_secs(1)).await;
    assert!(
        settled.drained(),
        "the forced stop must release the handler"
    );
}
