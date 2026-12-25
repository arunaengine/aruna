//! Tests signal cleanup and shutdown escalation in the node lifecycle, and the wipe roots it keeps.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::oneshot;

/// A controllable first signal: it resolves when the test fires it and
/// records its own abort, so no OS signal or wall-clock wait is involved.
struct ControlledSignal {
    fired: oneshot::Receiver<()>,
    aborted: Arc<AtomicBool>,
}

impl ControlledSignal {
    fn new(aborted: Arc<AtomicBool>) -> (Self, oneshot::Sender<()>) {
        let (fire_tx, fired) = oneshot::channel();
        (Self { fired, aborted }, fire_tx)
    }
}

impl std::future::Future for ControlledSignal {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        match std::future::Future::poll(std::pin::Pin::new(&mut self.fired), cx) {
            std::task::Poll::Ready(_) => std::task::Poll::Ready(()),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

impl Drop for ControlledSignal {
    fn drop(&mut self) {
        self.aborted.store(true, Ordering::SeqCst);
    }
}

/// A controllable escalation action replacing the OS second-signal wait
/// and process exit; it reports arming and completion and records a real
/// drop, so no test needs a signal or can exit its runner.
struct ControlledEscalation {
    fire: Option<oneshot::Sender<()>>,
    armed: Option<oneshot::Receiver<()>>,
    completed: Option<oneshot::Receiver<()>>,
    dropped: Arc<AtomicBool>,
}

impl ControlledEscalation {
    fn new() -> Self {
        Self {
            fire: None,
            armed: None,
            completed: None,
            dropped: Arc::new(AtomicBool::new(false)),
        }
    }

    fn action(&mut self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let (fire, fired) = oneshot::channel();
        let (armed, armed_rx) = oneshot::channel();
        let (completed, completed_rx) = oneshot::channel();
        self.fire = Some(fire);
        self.armed = Some(armed_rx);
        self.completed = Some(completed_rx);
        let dropped = self.dropped.clone();
        async move {
            let _dropped = DropRecorder(dropped);
            let _ = armed.send(());
            let _ = fired.await;
            let _ = completed.send(());
        }
    }

    async fn wait_until_armed(&mut self) {
        self.armed
            .take()
            .expect("the escalation action was created")
            .await
            .expect("the escalation action armed");
    }

    async fn wait_until_completed(&mut self) {
        self.completed
            .take()
            .expect("the escalation action was created")
            .await
            .expect("the escalation action completed");
    }

    fn fire_second(&mut self) {
        self.fire
            .take()
            .expect("the escalation action is armed")
            .send(())
            .expect("the escalation action still waits for its second signal");
    }
}

/// Sets its flag when the wrapped future drops, so an aborted escalation
/// cannot leave a detached task holding the action.
struct DropRecorder(Arc<AtomicBool>);

impl Drop for DropRecorder {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

// The owner observes the first signal through the stop token rather than
// consuming its task handle, so `finish` remains the single consumer.
#[tokio::test]
async fn signal_cleanup() {
    let aborted = Arc::new(AtomicBool::new(false));
    let (signal, fire) = ControlledSignal::new(aborted.clone());
    let mut escalation = ControlledEscalation::new();
    let action = escalation.action();
    let mut signals = SignalTasks::with_signals(signal, action);
    let stop = signals.stop();
    assert!(!stop.is_cancelled());

    fire.send(())
        .expect("the bridge is waiting for the first signal");
    stop.cancelled().await;
    assert!(stop.is_cancelled());

    signals.finish().await;
    assert!(signals.first.is_none());
    assert!(signals.escalation.is_none());
    assert!(signals.escalation_action.is_none());
    assert!(aborted.load(Ordering::SeqCst));
}

// Finishing without a first signal aborts the waiter and drops the
// never-armed escalation action once.
#[tokio::test]
async fn finish_aborts_signals() {
    let aborted = Arc::new(AtomicBool::new(false));
    let (signal, _fire) = ControlledSignal::new(aborted.clone());
    let mut escalation = ControlledEscalation::new();
    let action = escalation.action();
    let mut signals = SignalTasks::with_signals(signal, action);
    signals.arm_escalation();
    assert!(signals.escalation.is_some());

    signals.finish().await;

    assert!(aborted.load(Ordering::SeqCst));
    assert!(signals.first.is_none());
    assert!(signals.escalation.is_none());
    assert!(signals.escalation_action.is_none());
}

// Acquisition cleanup arms escalation after the stop was accepted, and
// finishing then really drops the waiting action instead of detaching it.
#[tokio::test]
async fn finish_aborts_escalation() {
    let (signal, fire) = ControlledSignal::new(Arc::new(AtomicBool::new(false)));
    let mut escalation = ControlledEscalation::new();
    let action = escalation.action();
    let mut signals = SignalTasks::with_signals(signal, action);
    let stop = signals.stop();

    fire.send(())
        .expect("the bridge is waiting for the first signal");
    stop.cancelled().await;
    signals.arm_escalation();
    escalation.wait_until_armed().await;
    assert!(
        !signals
            .escalation
            .as_ref()
            .expect("the escalation task is retained")
            .is_finished()
    );

    signals.finish().await;

    assert!(signals.first.is_none());
    assert!(signals.escalation.is_none());
    assert!(
        escalation.dropped.load(Ordering::SeqCst),
        "finish must drop the escalation action, not only its wrapper"
    );
}

// The active path: an already-accepted stop lets the second signal end the
// escalation action, and finishing still consumes each task once.
#[tokio::test]
async fn escalation_completes() {
    let (signal, fire) = ControlledSignal::new(Arc::new(AtomicBool::new(false)));
    let mut escalation = ControlledEscalation::new();
    let action = escalation.action();
    let mut signals = SignalTasks::with_signals(signal, action);
    let stop = signals.stop();

    fire.send(())
        .expect("the bridge is waiting for the first signal");
    stop.cancelled().await;
    signals.arm_escalation();
    escalation.wait_until_armed().await;

    escalation.fire_second();
    escalation.wait_until_completed().await;

    signals.finish().await;
    assert!(signals.first.is_none());
    assert!(signals.escalation.is_none());
    assert!(signals.escalation_action.is_none());
}

// A second signal ends the node at once also while it still starts, before any drain began.
#[tokio::test]
async fn startup_arms_escalation() {
    let (signal, fire) = ControlledSignal::new(Arc::new(AtomicBool::new(false)));
    let mut escalation = ControlledEscalation::new();
    let action = escalation.action();
    let mut signals = SignalTasks::with_signals(signal, action);
    fire.send(())
        .expect("the bridge is waiting for the first signal");
    signals.stop().cancelled().await;

    let outcome = run_node_owned(&mut signals).await;

    assert!(matches!(outcome, Ok(ProcessOutcome::StartupCancelled)));
    assert!(signals.escalation.is_some());
    signals.finish().await;
}

fn startup_settings(path: &str) -> aruna_config::settings::Settings {
    let map: std::collections::BTreeMap<String, String> = [
        ("DATABASE_DIR".to_string(), path.to_string()),
        ("SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("P2P_SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("S3_HOST".to_string(), "127.0.0.1:0".to_string()),
        ("S3_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("PORTAL_MODE".to_string(), "disabled".to_string()),
        ("ARUNA_FJALL_PERSIST_MODE".to_string(), "buffer".to_string()),
    ]
    .into_iter()
    .collect();
    aruna_config::settings::read_settings_from(&map).expect("settings parse")
}

/// A tracked timer handler that holds the production task drain at its
/// real join: it signals once it is running and finishes only after the
/// test releases it, so cleanup cannot pass the tasks phase early.
#[derive(Clone)]
struct BoundaryTask {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl BoundaryTask {
    fn new() -> Self {
        Self {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
        }
    }

    async fn entered(&self) {
        self.entered.notified().await;
    }

    fn release(&self) {
        self.release.notify_one();
    }
}

impl aruna_scheduler::InboundTaskHandler for BoundaryTask {
    fn handle_timer<'life0, 'async_trait>(
        &'life0 self,
        _key: aruna_core::task::TaskKey,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: Sync + 'async_trait,
    {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.notified().await;
        })
    }
}

// A stop accepted between acquisition stages releases the acquired subset
// on the escalation policy while the drain callback arms the second signal;
// a tracked task holds the real tasks-phase join, so the boundary is not a race.
#[tokio::test]
async fn escalation_during_acquisition() {
    use crate::startup::resources::{StartupStage, acquire_with_storage};
    use aruna_core::effects::Effect;
    use aruna_core::handle::Handle;
    use aruna_core::task::{TaskEffect, TaskKey};
    use std::time::Duration;

    const BOUND: Duration = Duration::from_secs(30);

    let aborted = Arc::new(AtomicBool::new(false));
    let (signal, _fire) = ControlledSignal::new(aborted.clone());
    let mut escalation = ControlledEscalation::new();
    let action = escalation.action();
    let mut signals = SignalTasks::with_signals(signal, action);
    let stop = signals.stop();

    let temp = tempfile::tempdir().expect("temp dir");
    let path = temp.path().to_str().expect("utf8 path").to_string();
    let settings = startup_settings(&path);
    let storage = crate::startup::resources::open_storage(&settings).expect("storage opens");
    let task_handle = aruna_scheduler::TaskHandle::new();

    // The tracked handler blocks the real tasks-phase join that cleanup
    // waits on; it is released only after the escalation completed.
    let boundary = BoundaryTask::new();
    task_handle
        .set_inbound_handler(Arc::new(boundary.clone()))
        .await;
    let _ = task_handle
        .send_effect(Effect::Task(TaskEffect::ResetTimer {
            key: TaskKey::DrainSyncOutbox,
            after: Duration::ZERO,
        }))
        .await;
    tokio::time::timeout(BOUND, boundary.entered())
        .await
        .expect("the tracked handler must start before acquisition");

    let drain_stop = stop.clone();
    let mut checkpoint = move |stage: StartupStage| {
        if stage == StartupStage::Net {
            drain_stop.cancel();
        }
        Ok(())
    };
    let mut on_drain = || signals.arm_escalation();
    let mut acquisition = Box::pin(acquire_with_storage(
        settings,
        storage,
        task_handle,
        &stop,
        &mut checkpoint,
        &mut on_drain,
    ));

    tokio::time::timeout(BOUND, async {
        tokio::select! {
            () = async {
                escalation.wait_until_armed().await;
                escalation.fire_second();
                escalation.wait_until_completed().await;
                boundary.release();
            } => {}
            _ = &mut acquisition => {
                panic!("acquisition finished while the tracked boundary was held");
            }
        }
    })
    .await
    .expect("the escalation path must complete while cleanup is held");

    let outcome = tokio::time::timeout(BOUND, acquisition)
        .await
        .expect("the released acquisition must finish")
        .expect("an accepted stop is not a failure");
    assert!(
        outcome.is_none(),
        "an accepted stop must release the acquired subset"
    );

    signals.finish().await;
    assert!(signals.first.is_none());
    assert!(signals.escalation.is_none());
    assert!(signals.escalation_action.is_none());
    assert!(aborted.load(Ordering::SeqCst));
    assert!(escalation.dropped.load(Ordering::SeqCst));
}

// A real acquisition failure drains with the same callback even though no
// signal fired: escalation is armed, and finishing drops the still-waiting
// action through the recorder instead of detaching it.
#[tokio::test]
async fn escalation_during_failure() {
    use crate::startup::resources::{StartupStage, acquire_with_storage};

    let aborted = Arc::new(AtomicBool::new(false));
    let (signal, _fire) = ControlledSignal::new(aborted.clone());
    let mut escalation = ControlledEscalation::new();
    let action = escalation.action();
    let mut signals = SignalTasks::with_signals(signal, action);
    let stop = signals.stop();

    let temp = tempfile::tempdir().expect("temp dir");
    let path = temp.path().to_str().expect("utf8 path").to_string();
    let settings = startup_settings(&path);
    let storage = crate::startup::resources::open_storage(&settings).expect("storage opens");
    let task_handle = aruna_scheduler::TaskHandle::new();

    let mut checkpoint = |stage: StartupStage| -> Result<(), Box<dyn std::error::Error>> {
        if stage == StartupStage::Net {
            Err("injected acquisition failure".into())
        } else {
            Ok(())
        }
    };
    let drained = Arc::new(AtomicBool::new(false));
    let drained_flag = drained.clone();
    let mut on_drain = || {
        drained_flag.store(true, Ordering::SeqCst);
        signals.arm_escalation();
    };
    let error = match acquire_with_storage(
        settings,
        storage,
        task_handle,
        &stop,
        &mut checkpoint,
        &mut on_drain,
    )
    .await
    {
        Ok(_) => panic!("the injected failure must stop acquisition"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("injected acquisition failure"));
    assert!(
        drained.load(Ordering::SeqCst),
        "an acquisition failure must run the drain callback"
    );
    assert!(
        !signals
            .escalation
            .as_ref()
            .expect("the failure drain arms escalation")
            .is_finished(),
        "no signal fired, so the escalation stays waiting"
    );
    assert!(
        !escalation.dropped.load(Ordering::SeqCst),
        "the escalation action must still wait"
    );

    stop.cancel();
    escalation.wait_until_armed().await;
    assert!(!signals.escalation.as_ref().expect("retained").is_finished());

    signals.finish().await;
    assert!(signals.first.is_none());
    assert!(signals.escalation.is_none());
    assert!(signals.escalation_action.is_none());
    assert!(aborted.load(Ordering::SeqCst));
    assert!(
        escalation.dropped.load(Ordering::SeqCst),
        "finish must drop the waiting escalation action"
    );
}

// Repeated application runs share one runtime, so each owner must clear
// both of its signal tasks before the next run installs its own.
#[tokio::test]
async fn runs_clear_signals() {
    for run in 0..2 {
        let aborted = Arc::new(AtomicBool::new(false));
        let (signal, fire) = ControlledSignal::new(aborted.clone());
        let mut escalation = ControlledEscalation::new();
        let action = escalation.action();
        let dropped = escalation.dropped.clone();
        let mut signals = SignalTasks::with_signals(signal, action);

        fire.send(())
            .expect("the bridge is waiting for the first signal");
        signals.stop().cancelled().await;
        signals.arm_escalation();
        escalation.wait_until_armed().await;
        signals.finish().await;

        assert!(signals.first.is_none(), "run {run} retained the first task");
        assert!(
            signals.escalation.is_none(),
            "run {run} retained the second task"
        );
        assert!(
            aborted.load(Ordering::SeqCst),
            "run {run} left the first task running"
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "run {run} left the second task running"
        );
    }
}

/// The same minimal owner set as the shutdown-module helper, so the
/// mapping test runs a real `NodeShutdown` sequence.
fn node_shutdown(
    shutdown: aruna_scheduler::shutdown::Shutdown,
    storage_handle: aruna_storage::storage::handle::StorageHandle,
    grace: std::time::Duration,
) -> NodeShutdown {
    NodeShutdown {
        shutdown,
        readiness: aruna_api::monitoring::Readiness::new(),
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
        task_handle: aruna_scheduler::TaskHandle::new(),
        jobs_runtime: aruna_runner::jobs::runtime::JobsRuntime::new(),
        driver_ctx: std::sync::Arc::new(aruna_runner::driver::DriverContext::storage_only(
            storage_handle.clone(),
        )),
        net_handle: None,
        graph_handle: None,
        blob_handle: None,
        storage_handle,
        ops: None,
        grace,
    }
}

// Every accepted-stop path maps through `cancellation_outcome`: a complete
// sequence is a clean cancellation, an incomplete one the nonzero stop, so
// an unresolved owner can never report success.
#[tokio::test]
async fn cancellation_requires_cleanup() {
    let dir = tempfile::tempdir().expect("temp dir");
    let storage_handle =
        aruna_storage::storage::worker::FjallStorage::open(dir.path().to_str().expect("utf8 path"))
            .expect("storage opens");

    let complete = node_shutdown(
        aruna_scheduler::shutdown::Shutdown::new(),
        storage_handle.clone(),
        crate::shutdown::MIN_SHUTDOWN_GRACE,
    )
    .run()
    .await;
    assert!(complete.complete(), "an idle sequence must complete");
    assert_eq!(
        cancellation_outcome(&complete),
        ProcessOutcome::StartupCancelled
    );

    let shutdown = aruna_scheduler::shutdown::Shutdown::new();
    shutdown.spawn(std::future::pending());
    let incomplete = node_shutdown(
        shutdown,
        storage_handle,
        std::time::Duration::from_millis(200),
    )
    .run()
    .await;
    assert!(
        !incomplete.background_drained,
        "a pending child must leave the sequence incomplete: {incomplete:?}"
    );
    assert_eq!(
        cancellation_outcome(&incomplete),
        ProcessOutcome::StoppedIncomplete
    );
}

// The real purge boundary: an unfinished shutdown leaves the files in
// place, and the completed sequence then erases the root contents.
#[test]
fn wipe_roots_retained() {
    let root = tempfile::tempdir().expect("temp dir");
    std::fs::write(root.path().join("object"), b"data").expect("fixture file");
    let wipe = device_wipe::DeviceWipe::new(vec![root.path().to_path_buf()], Vec::new());

    assert_eq!(
        decide_wipe(&wipe, false, aruna_scheduler::wipe::purge),
        ProcessOutcome::WipeIncomplete
    );
    assert!(
        root.path().join("object").exists(),
        "an unfinished shutdown must not erase the roots"
    );

    // The owner was told that nothing is erased, also when the job ended during the stop.
    let kept = device_wipe::DeviceWipe::new(wipe.roots().to_vec(), Vec::new());
    kept.keep_roots();
    assert_eq!(
        decide_wipe(&kept, true, aruna_scheduler::wipe::purge),
        ProcessOutcome::WipeIncomplete
    );
    assert!(root.path().join("object").exists());

    assert_eq!(
        decide_wipe(&wipe, true, aruna_scheduler::wipe::purge),
        ProcessOutcome::WipeComplete
    );
    assert!(
        !root.path().join("object").exists(),
        "the completed wipe must erase the root contents"
    );
    assert!(root.path().is_dir(), "the wipe keeps the root itself");
}
