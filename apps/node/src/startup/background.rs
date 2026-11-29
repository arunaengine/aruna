//! Starts the background work after ingress binds: recovery, job timers, sweeps and warmup.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::tasks::runner::recover_until_stopped;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use crate::tasks::incoming::TaskQueues;
use crate::tasks::metadata_sweeps::spawn_metadata_warmup;
use aruna_api::monitoring::Readiness;
use aruna_clock::unix_timestamp_millis;
use aruna_core::document::DocumentTarget;
use aruna_core::events::Event;
use aruna_core::handle::Handle;
use aruna_core::task::TaskEvent;
use aruna_ops_data::transfer::feed_walks::{FeedCursors, FeedLimits, FeedPassOperation};
use aruna_ops_identity::shard::recovery::RecoveryStatus;
use aruna_ops_work::jobs::drain::DrainTimerOperation;
use aruna_ops_work::jobs::lifecycle::outbox::timers::{LifecycleTimersOperation, lifecycle_timers};
use aruna_ops_work::node::recovery_run::RecoveryConfig;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::TaskHandle;
use aruna_scheduler::shutdown::Shutdown;
use tracing::{error, warn};

use crate::application::{Service, ServiceExit};
use crate::plugin_host::repair::spawn_repair;
use crate::plugin_host::worker::spawn_worker;
use crate::startup::realm::CoreAnnouncement;
use crate::startup::sweeps::{spawn_cutoff_sweep, spawn_session_sweep};
use crate::startup::test_hooks;

const FEED_IDLE: Duration = Duration::from_secs(2);
const FEED_BUSY: Duration = Duration::from_millis(50);

/// Runs the range index feeder of this node until shutdown on the bulk storage lane; nodes
/// without range indexes feed none.
fn spawn_index_feed(context: Arc<DriverContext>, shutdown: &Shutdown) {
    if context.storage_handle.range_indexes().is_none() {
        return;
    }
    let bulk = context.bulk();
    let limits = FeedLimits::default();
    let mut cursors = FeedCursors::default();
    let token = shutdown.token();
    shutdown.spawn(async move {
        loop {
            let pass = FeedPassOperation::new(limits, std::mem::take(&mut cursors));
            let wait = match drive(pass, &bulk).await {
                Ok(pass) => {
                    cursors = pass.cursors;
                    if pass.busy { FEED_BUSY } else { FEED_IDLE }
                }
                Err(error) => {
                    warn!(%error, "Range search index pass failed");
                    FEED_IDLE
                }
            };
            tokio::select! {
                _ = token.cancelled() => return,
                _ = tokio::time::sleep(wait) => {}
            }
        }
    });
}

pub(crate) struct Background {
    pub(crate) realm_id: aruna_core::structs::identity::realm::RealmId,
    pub(crate) node_id: iroh::PublicKey,
    pub(crate) is_initial_boot: bool,
    pub(crate) driver_ctx: Arc<DriverContext>,
    pub(crate) shutdown: Shutdown,
    pub(crate) readiness: Readiness,
    pub(crate) recovery: RecoveryStatus,
    pub(crate) jobs_runtime: Arc<JobsRuntime>,
    pub(crate) task_handle: TaskHandle,
    pub(crate) task_queues: TaskQueues,
    pub(crate) usage_counters_rebuilt: bool,
    pub(crate) core_announcement: CoreAnnouncement,
    pub(crate) disabled_features: BTreeSet<aruna_core::structs::identity::features::Feature>,
}

/// One action in the durable background start. `start` runs every phase in
/// `STARTUP_PHASES` order, so the agreed order is the executed order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StartupPhase {
    Ready,
    CorePublication,
    RecoverStaleJobs,
    StartJobRuntime,
    StartTaskQueues,
    RestoreDrainTimer,
    RestoreLifecycleTimers,
    WarmMetadata,
    SweepSessions,
    SweepCredentials,
    DrainGitMerges,
    RecoverChild,
    FeedIndexes,
    RepairPlugins,
    KeepApplets,
    RunPlugins,
}

/// The order the node starts its durable background work. Readiness requires
/// both listeners bound and the safety gate; stale-job recovery precedes job
/// admission, and queues precede their restored timers. A change is behavior.
pub(crate) const STARTUP_PHASES: &[StartupPhase] = &[
    StartupPhase::Ready,
    StartupPhase::CorePublication,
    StartupPhase::RecoverStaleJobs,
    StartupPhase::StartJobRuntime,
    StartupPhase::StartTaskQueues,
    StartupPhase::RestoreDrainTimer,
    StartupPhase::RestoreLifecycleTimers,
    StartupPhase::WarmMetadata,
    StartupPhase::SweepSessions,
    StartupPhase::SweepCredentials,
    StartupPhase::DrainGitMerges,
    StartupPhase::RecoverChild,
    StartupPhase::FeedIndexes,
    StartupPhase::RepairPlugins,
    StartupPhase::KeepApplets,
    StartupPhase::RunPlugins,
];

/// What the ordered background start did, in the same required-versus-optional
/// service terms as steady-state supervision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BackgroundOutcome {
    /// Readiness was announced and the phase sequence completed. An optional
    /// listener exit is reported without abandoning later phases.
    Started,
    /// A stop was accepted before the phase sequence completed; no later
    /// phase was admitted.
    Cancelled,
    /// A listener whose loss stops the node exited; the sequence stopped.
    RequiredListenerFailed(Service),
    /// Stale execution state could not be discarded; no job work started.
    DiscardFailed,
}

/// Runs the background start, applying steady-state supervision to any
/// finished ingress listener between phases: an optional exit is reported and
/// required phases continue; a required exit stops the sequence and returns.
pub(crate) async fn start(
    background: Background,
    stop: &tokio_util::sync::CancellationToken,
    observed_exit: impl Fn() -> Option<(Service, ServiceExit)>,
    mut on_phase: impl FnMut(StartupPhase),
) -> BackgroundOutcome {
    let Background {
        realm_id,
        node_id,
        is_initial_boot,
        driver_ctx,
        shutdown,
        readiness,
        recovery,
        jobs_runtime,
        task_handle,
        task_queues,
        usage_counters_rebuilt,
        core_announcement,
        disabled_features,
    } = background;
    let CoreAnnouncement {
        documents,
        allow_genesis: allow_core_genesis,
    } = core_announcement;
    let mut core_documents = Some(documents);
    let mut task_queues = Some(task_queues);
    let mut completed_all_phases = true;
    // A node offline longer than the job retention ends its executions before any job work. A
    // failed discard stops the start, so the next one decides again from the same contact row.
    let discard = aruna_ops_work::jobs::discard::DiscardOperation::new(driver_ctx.node_and_realm());
    if let Err(error) = drive(discard, &driver_ctx).await {
        error!(error = %error, "Failed to discard stale execution state; the start stops");
        return BackgroundOutcome::DiscardFailed;
    }

    for phase in STARTUP_PHASES {
        // The supervision policy applies here exactly as it does in steady
        // state: a required listener stops the sequence, an optional one is
        // reported and the required phases continue.
        match observed_exit() {
            Some((service, ServiceExit::StopsNode)) => {
                return BackgroundOutcome::RequiredListenerFailed(service);
            }
            Some((service, ServiceExit::ReportedOnly)) => {
                warn!(
                    service = ?service,
                    "Optional listener exited during background startup; continuing required phases"
                );
            }
            None => {}
        }
        // A stop accepted while an earlier phase ran must not admit more work.
        if stop.is_cancelled() {
            completed_all_phases = false;
            break;
        }
        on_phase(*phase);
        match phase {
            StartupPhase::Ready => {
                readiness.set_ready();
            }
            StartupPhase::CorePublication => {
                let documents = core_documents
                    .take()
                    .expect("core publication runs exactly once");
                let core_ctx = driver_ctx.clone();
                let core_cancelled = shutdown.token();
                let core_publish =
                    publish_core(core_ctx, node_id, realm_id, allow_core_genesis, documents);
                shutdown.spawn(async move {
                    tokio::select! {
                        result = core_publish => {
                            if let Err(error) = result {
                                warn!(error = ?error, "Failed to queue core document replication");
                            }
                        }
                        _ = core_cancelled.cancelled() => {}
                    }
                });
            }
            StartupPhase::RecoverStaleJobs => {
                if let Err(error) = recover_until_stopped(&jobs_runtime, &driver_ctx, stop, || {
                    matches!(observed_exit(), Some((_, ServiceExit::StopsNode)))
                })
                .await
                {
                    warn!(error = %error, "Failed to recover stale jobs at startup");
                }
            }
            StartupPhase::StartJobRuntime => jobs_runtime.start(),
            StartupPhase::StartTaskQueues => {
                let task_queues = task_queues.take().expect("task queues start exactly once");
                task_queues
                    .start_until_stopped(&shutdown, stop, || {
                        matches!(observed_exit(), Some((_, ServiceExit::StopsNode)))
                    })
                    .await;
            }
            StartupPhase::RestoreDrainTimer => {
                let timer = DrainTimerOperation::new(unix_timestamp_millis());
                if let Err(error) = drive(timer, &driver_ctx).await {
                    warn!(error = %error, "Failed to restore job drain timer");
                }
            }
            StartupPhase::RestoreLifecycleTimers => {
                let timers = drive(LifecycleTimersOperation, &driver_ctx)
                    .await
                    .unwrap_or_else(|_| lifecycle_timers(false));
                for timer in timers {
                    if let Event::Task(TaskEvent::Error { message, .. }) =
                        task_handle.send_effect(timer).await
                    {
                        warn!(message = %message, "Failed to restore a job lifecycle timer");
                    }
                }
            }
            StartupPhase::WarmMetadata => spawn_metadata_warmup(driver_ctx.clone(), &shutdown),
            StartupPhase::SweepSessions => spawn_session_sweep(driver_ctx.clone(), &shutdown),
            StartupPhase::SweepCredentials => {
                spawn_cutoff_sweep(driver_ctx.clone(), &shutdown, realm_id, node_id)
            }
            StartupPhase::DrainGitMerges => {
                crate::tasks::incoming::git_drain::spawn_drain(driver_ctx.clone(), &shutdown)
            }
            StartupPhase::RecoverChild => {
                let recovery_config = RecoveryConfig {
                    realm_id,
                    node_id,
                    // An unchanged restart republishes nothing: accepted outbox work and
                    // document sync history already carry convergence.
                    publish_full_usage: usage_counters_rebuilt || is_initial_boot,
                };
                let cancelled = shutdown.token();
                let recovery_ctx = driver_ctx.clone();
                let recovery = recovery.clone();
                shutdown.spawn(async move {
                    test_hooks::recover_child(recovery_ctx, recovery_config, recovery, cancelled)
                        .await;
                });
            }
            StartupPhase::FeedIndexes => spawn_index_feed(driver_ctx.clone(), &shutdown),
            StartupPhase::RepairPlugins => spawn_repair(driver_ctx.clone(), &shutdown),
            StartupPhase::KeepApplets => {
                crate::applets::spawn_upkeep(driver_ctx.clone(), &shutdown)
            }
            StartupPhase::RunPlugins => {
                spawn_worker(driver_ctx.clone(), realm_id, node_id, &shutdown);
                crate::automations::spawn_worker(
                    driver_ctx.clone(),
                    jobs_runtime.clone(),
                    realm_id,
                    node_id,
                    disabled_features.clone(),
                    &shutdown,
                );
            }
        }
    }
    if completed_all_phases {
        BackgroundOutcome::Started
    } else {
        BackgroundOutcome::Cancelled
    }
}

async fn publish_core(
    core_ctx: Arc<DriverContext>,
    node_id: iroh::PublicKey,
    realm_id: aruna_core::structs::identity::realm::RealmId,
    allow_genesis: bool,
    documents: Vec<DocumentTarget>,
) -> Result<(), Box<dyn std::error::Error>> {
    // A device announces nothing: it holds no sync topic and is refused one.
    if documents.is_empty() {
        return Ok(());
    }
    test_hooks::core_publication_barrier().await;
    crate::bootstrap::publish_core_documents(
        core_ctx.as_ref(),
        node_id,
        realm_id,
        allow_genesis,
        documents,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::incoming::restore::install_task_queues;

    async fn test_background() -> (Background, tempfile::TempDir) {
        let temp = tempfile::tempdir().expect("temp dir");
        let storage = aruna_storage::storage::worker::FjallStorage::open(
            temp.path().to_str().expect("utf8 path"),
        )
        .expect("storage opens");
        let driver_ctx = Arc::new(DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
        });
        let task_handle = TaskHandle::new();
        let jobs_runtime = JobsRuntime::new_paused();
        let task_queues = install_task_queues(
            driver_ctx.clone(),
            task_handle.clone(),
            jobs_runtime.clone(),
            aruna_core::structs::execution::job::input::RoCrateLimits::default(),
        )
        .await;
        let background = Background {
            realm_id: aruna_core::structs::identity::realm::RealmId::from_bytes([7u8; 32]),
            node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
            is_initial_boot: false,
            driver_ctx,
            shutdown: Shutdown::new(),
            readiness: Readiness::new(),
            recovery: RecoveryStatus::new(),
            jobs_runtime,
            task_handle,
            task_queues,
            usage_counters_rebuilt: false,
            core_announcement: CoreAnnouncement {
                documents: Vec::new(),
                allow_genesis: false,
            },
            disabled_features: BTreeSet::new(),
        };
        (background, temp)
    }

    // A stop accepted before the first phase must not announce readiness or
    // start any recovery step.
    #[tokio::test]
    async fn stop_before_start() {
        let (background, _temp) = test_background().await;
        let readiness = background.readiness.clone();
        let stop = tokio_util::sync::CancellationToken::new();
        stop.cancel();
        let mut executed = Vec::new();

        let outcome = start(background, &stop, || None, |phase| executed.push(phase)).await;

        assert_eq!(outcome, BackgroundOutcome::Cancelled);
        assert!(executed.is_empty());
        assert!(!readiness.is_ready());
    }

    // A discard that fails stops the start before any phase, so neither job recovery nor the
    // catch-up runs and the next start discards from the same contact row.
    #[tokio::test]
    async fn failed_discard_stops() {
        use aruna_core::effects::StorageEffect;
        use aruna_core::events::StorageEvent;
        let (background, _temp) = test_background().await;
        let readiness = background.readiness.clone();
        let written = (background.driver_ctx.storage_handle)
            .send_storage_effect(StorageEffect::Write {
                key_space: aruna_core::keyspaces::JOB_RESERVATION_KEYSPACE.to_string(),
                key: byteview::ByteView::from(&b"unreadable"[..]),
                value: byteview::ByteView::from(&b"not a reservation"[..]),
                txn_id: None,
            })
            .await;
        assert!(matches!(
            written,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
        let mut executed = Vec::new();

        let outcome = start(
            background,
            &tokio_util::sync::CancellationToken::new(),
            || None,
            |phase| executed.push(phase),
        )
        .await;

        assert_eq!(outcome, BackgroundOutcome::DiscardFailed);
        assert!(executed.is_empty());
        assert!(!readiness.is_ready());
    }

    // A required listener that already exited is observed before the first
    // phase, so the sequence stops and readiness is never announced behind it.
    #[tokio::test]
    async fn required_failure_stops() {
        let (background, _temp) = test_background().await;
        let readiness = background.readiness.clone();
        let mut executed = Vec::new();

        let outcome = start(
            background,
            &tokio_util::sync::CancellationToken::new(),
            || Some((Service::Rest, ServiceExit::StopsNode)),
            |phase| executed.push(phase),
        )
        .await;

        assert_eq!(
            outcome,
            BackgroundOutcome::RequiredListenerFailed(Service::Rest)
        );
        assert!(executed.is_empty());
        assert!(!readiness.is_ready());
    }

    // An optional listener exit before readiness is reported, not fatal: every
    // required phase still runs and readiness is announced.
    #[tokio::test]
    async fn optional_failure_continues() {
        let (background, _temp) = test_background().await;
        let readiness = background.readiness.clone();
        let mut executed = Vec::new();

        let outcome = start(
            background,
            &tokio_util::sync::CancellationToken::new(),
            || Some((Service::SessionS3, ServiceExit::ReportedOnly)),
            |phase| executed.push(phase),
        )
        .await;

        assert_eq!(outcome, BackgroundOutcome::Started);
        assert_eq!(executed, STARTUP_PHASES.to_vec());
        assert!(readiness.is_ready());
    }

    // An optional listener exit between recovery phases must not abandon the
    // phases after it: the sequence still reaches the end and readiness holds.
    #[tokio::test]
    async fn midphase_failure_continues() {
        let (background, _temp) = test_background().await;
        let readiness = background.readiness.clone();
        let mut executed = Vec::new();
        let optional_lost = std::cell::Cell::new(false);
        let observe = |phase: StartupPhase| {
            if phase == StartupPhase::RecoverStaleJobs {
                optional_lost.set(true);
            }
        };

        let outcome = start(
            background,
            &tokio_util::sync::CancellationToken::new(),
            || {
                optional_lost
                    .get()
                    .then_some((Service::SessionS3, ServiceExit::ReportedOnly))
            },
            |phase| {
                observe(phase);
                executed.push(phase);
            },
        )
        .await;

        assert_eq!(outcome, BackgroundOutcome::Started);
        assert_eq!(executed, STARTUP_PHASES.to_vec());
        assert!(readiness.is_ready());
    }

    // A stop accepted between phases stops the sequence, and a stop racing a
    // required failure reports the failure; optional exits never mask a stop.
    #[tokio::test]
    async fn stop_between_phases() {
        let (background, _temp) = test_background().await;
        let stop = tokio_util::sync::CancellationToken::new();
        let mut executed = Vec::new();

        let outcome = start(
            background,
            &stop,
            || None,
            |phase| {
                if phase == StartupPhase::RecoverStaleJobs {
                    stop.cancel();
                }
                executed.push(phase);
            },
        )
        .await;

        assert_eq!(outcome, BackgroundOutcome::Cancelled);
        assert_eq!(
            executed,
            vec![
                StartupPhase::Ready,
                StartupPhase::CorePublication,
                StartupPhase::RecoverStaleJobs
            ]
        );
    }

    // A required listener failure wins over a simultaneous stop: the caller
    // reports the failed service, and no later phase is admitted.
    #[tokio::test]
    async fn required_failure_wins() {
        let (background, _temp) = test_background().await;
        let stop = tokio_util::sync::CancellationToken::new();
        stop.cancel();
        let mut executed = Vec::new();

        let outcome = start(
            background,
            &stop,
            || Some((Service::Rest, ServiceExit::StopsNode)),
            |phase| executed.push(phase),
        )
        .await;

        assert_eq!(
            outcome,
            BackgroundOutcome::RequiredListenerFailed(Service::Rest)
        );
        assert!(executed.is_empty());
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    const ALL_PHASES: [StartupPhase; 16] = [
        StartupPhase::Ready,
        StartupPhase::CorePublication,
        StartupPhase::RecoverStaleJobs,
        StartupPhase::StartJobRuntime,
        StartupPhase::StartTaskQueues,
        StartupPhase::RestoreDrainTimer,
        StartupPhase::RestoreLifecycleTimers,
        StartupPhase::WarmMetadata,
        StartupPhase::SweepSessions,
        StartupPhase::SweepCredentials,
        StartupPhase::DrainGitMerges,
        StartupPhase::RecoverChild,
        StartupPhase::FeedIndexes,
        StartupPhase::RepairPlugins,
        StartupPhase::KeepApplets,
        StartupPhase::RunPlugins,
    ];

    // The executed order is the tested order: readiness before recovery, the
    // job runtime opening only after stale recovery, queues before their timers.
    #[test]
    fn phases_ordered() {
        let positions: Vec<usize> = STARTUP_PHASES
            .iter()
            .map(|phase| ALL_PHASES.iter().position(|known| known == phase).unwrap())
            .collect();
        let mut sorted = positions.clone();
        sorted.sort_unstable();
        assert_eq!(
            positions, sorted,
            "startup phases must keep their agreed order"
        );
        assert_eq!(STARTUP_PHASES[0], StartupPhase::Ready);
        assert!(
            index_of(StartupPhase::RecoverStaleJobs) < index_of(StartupPhase::StartJobRuntime),
            "stale recovery must run before the job runtime admits work"
        );
        assert!(
            index_of(StartupPhase::StartTaskQueues) < index_of(StartupPhase::RestoreDrainTimer),
            "queues must start before their drain timer is restored"
        );
    }

    // Every phase is scheduled exactly once; a new phase that nobody schedules
    // would otherwise be silently skipped.
    #[test]
    fn phases_scheduled_once() {
        for phase in ALL_PHASES {
            assert_eq!(
                STARTUP_PHASES
                    .iter()
                    .filter(|scheduled| **scheduled == phase)
                    .count(),
                1,
                "{phase:?} must be scheduled exactly once"
            );
        }
    }

    fn index_of(phase: StartupPhase) -> usize {
        STARTUP_PHASES
            .iter()
            .position(|scheduled| *scheduled == phase)
            .expect("phase is scheduled")
    }
}
