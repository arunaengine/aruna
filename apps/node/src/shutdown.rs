//! Runs the bounded shutdown order: ingress and writers first, then net, blob and storage.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::tasks::runner::shutdown_jobs;
use std::sync::mpsc::{RecvTimeoutError, SyncSender, sync_channel};
use std::thread;
use std::time::{Duration, Instant};

use aruna_api::error::ServerSetupError;
use aruna_api::monitoring::{MonitoringState, Readiness};
use aruna_blob::blob::BlobHandle;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_ops_work::jobs::JOB_SHUTDOWN_GRACE;
use aruna_p2p::{FORCED_INBOUND_DRAIN, NetHandle, NetShutdownOutcome};
use aruna_rdf_graph::GraphHandle;
use aruna_runner::driver::DriverContext;
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::TaskHandle;
use aruna_scheduler::shutdown::Shutdown;
use aruna_storage::storage::handle::StorageHandle;
use std::sync::Arc;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

/// Total budget for the ordered sequence. Kubernetes sends SIGKILL after
/// `terminationGracePeriodSeconds` (30s by default), so stay clear of it.
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(20);
/// Smallest configured grace that still funds the protected tail: ingress may
/// take a quarter of the budget, leaving the full twelve seconds behind it.
pub const MIN_SHUTDOWN_GRACE: Duration = Duration::from_secs(16);
/// Extra time the watchdog allows before it stops trusting the sequence.
const WATCHDOG_MARGIN: Duration = Duration::from_secs(5);
/// The ingress phase gets at most this fraction of the grace budget, preventing
/// an unfinished response from starving later phases down to hard aborts.
const INGRESS_BUDGET_DIVISOR: u32 = 4;
/// Protected slices for the phases that close the node down. Each is both the
/// most its phase may spend and the floor every earlier phase leaves it; time a
/// phase does not use carries forward to the final sync.
const NET_SLICE: Duration = Duration::from_secs(7);
const METADATA_SLICE: Duration = Duration::from_secs(1);
const BLOB_SLICE: Duration = Duration::from_secs(2);
const STORAGE_SLICE: Duration = Duration::from_secs(2);
/// What the writer phases must leave untouched: every protected slice together.
const TAIL_RESERVE: Duration = Duration::from_secs(
    NET_SLICE.as_secs() + METADATA_SLICE.as_secs() + BLOB_SLICE.as_secs() + STORAGE_SLICE.as_secs(),
);
/// Time reserved for net teardown after the forced inbound join, preventing the
/// outer phase timeout from dropping teardown work.
const NET_TEARDOWN_MARGIN: Duration = Duration::from_secs(2);
/// Time reserved for aborting timer handlers after their drain deadline.
const TASK_ABORT_MARGIN: Duration = Duration::from_secs(2);
/// Time reserved for handing back the leases of jobs that outlive their wait; a kept lease costs
/// its job an attempt.
const JOB_RELEASE_MARGIN: Duration = Duration::from_secs(1);
/// Exit code when the watchdog has to kill a shutdown that would not finish.
const FORCED_EXIT_CODE: i32 = 75;

/// What the node has to stop, in the order it has to stop in.
pub struct NodeShutdown {
    pub shutdown: Shutdown,
    pub readiness: Readiness,
    /// `None` once a server has already terminated on its own.
    pub rest: Option<JoinHandle<Result<(), ServerSetupError>>>,
    /// S3 keeps its connection children owned by this handle, so both the
    /// graceful join and the forced abort await their release.
    pub s3: Option<aruna_api::s3::server::S3ServerHandle>,
    /// Portal SPA listener; drains with the other ingress listeners and is
    /// absent when no portal is configured.
    pub portal: Option<JoinHandle<()>>,
    /// Optional session bridge listener; joined with the other ingress tasks.
    pub session_s3: Option<aruna_api::s3::server::S3ServerHandle>,
    /// SMB and NFS keep their connection children owned like S3; both drain before writer
    /// admission and storage close.
    pub smb: Option<aruna_smb::SmbServerHandle>,
    pub nfs: Option<aruna_nfs::NfsServerHandle>,
    /// Native HTTPS front, redirect and reload; handed-over connections drain with their service.
    pub https: Option<aruna_api::https::listener::HttpsHandle>,
    /// The loopback S3 listener of query workers; it stops after workers, jobs and timers.
    pub query: Option<crate::startup::query::QueryListener>,
    /// The workflow runtime; its coordinators end after the jobs that drive them drained.
    pub workflow: Option<Arc<aruna_workflow::WorkflowRuntime>>,
    /// The monitoring refresher owner. Its sampler is cancelled and awaited
    /// before storage closes; the ops HTTP task above stays separate.
    pub monitoring: Option<Arc<MonitoringState>>,
    pub task_handle: TaskHandle,
    pub jobs_runtime: Arc<JobsRuntime>,
    /// The node's context; job leases are handed back through it.
    pub driver_ctx: Arc<DriverContext>,
    pub net_handle: Option<NetHandle>,
    pub graph_handle: Option<GraphHandle>,
    pub blob_handle: Option<BlobHandle>,
    pub storage_handle: StorageHandle,
    /// Ops listener task; aborted at the very end so `/readyz` and `/healthz`
    /// answer through the whole sequence and the kubelet never SIGKILLs mid-drain.
    pub ops: Option<JoinHandle<()>>,
    pub grace: Duration,
}

impl NodeShutdown {
    pub async fn run(self) -> ShutdownOutcome {
        let started = Instant::now();
        let watchdog = ForceExitWatchdog::arm(self.grace + WATCHDOG_MARGIN);
        let budget = Budget::new(started, self.grace);

        // 1. Stop advertising readiness before anything is torn down.
        self.readiness.begin_drain();
        info!("Shutdown: readiness gate closed, draining");

        // 2. Ingress stops accepting; in-flight requests finish.
        self.shutdown.trigger();
        let ingress = ingress_budget(self.grace, budget.remaining());
        let mut rest = self.rest;
        let mut s3 = self.s3;
        let mut portal = self.portal;
        let mut session_s3 = self.session_s3;
        let mut smb = self.smb;
        let mut nfs = self.nfs;
        let mut https = self.https;
        let mut ingress_complete = false;
        phase("ingress", ingress, async {
            if let Some(rest) = rest.as_mut() {
                let _ = rest.await;
            }
            rest = None;
            if let Some(s3) = s3.as_mut() {
                s3.wait_until_released().await;
            }
            if let Some(portal) = portal.as_mut() {
                let _ = portal.await;
            }
            portal = None;
            if let Some(session_s3) = session_s3.as_mut() {
                session_s3.wait_until_released().await;
            }
            if let Some(smb) = smb.as_mut() {
                smb.wait_until_released().await;
            }
            if let Some(nfs) = nfs.as_mut() {
                nfs.wait_until_released().await;
            }
            if let Some(https) = https.as_mut() {
                https.wait_until_released().await;
            }
            ingress_complete = true;
        })
        .await;
        if !ingress_complete {
            if let Some(rest) = rest.as_ref() {
                rest.abort();
            }
            if let Some(s3) = s3.as_ref() {
                s3.abort();
            }
            if let Some(portal) = portal.as_ref() {
                portal.abort();
            }
            if let Some(session_s3) = session_s3.as_ref() {
                session_s3.abort();
            }
            if let Some(smb) = smb.as_ref() {
                smb.abort();
            }
            if let Some(nfs) = nfs.as_ref() {
                nfs.abort();
            }
            if let Some(https) = https.as_ref() {
                https.abort();
            }
            if let Some(rest) = rest {
                let _ = rest.await;
            }
            // The S3 abort already cancelled its connections; waiting proves
            // every connection child released before the sequence continues.
            if let Some(s3) = s3.as_mut() {
                s3.wait_until_released().await;
            }
            if let Some(portal) = portal {
                let _ = portal.await;
            }
            if let Some(session_s3) = session_s3.as_mut() {
                session_s3.wait_until_released().await;
            }
            if let Some(smb) = smb.as_mut() {
                smb.wait_until_released().await;
            }
            if let Some(nfs) = nfs.as_mut() {
                nfs.wait_until_released().await;
            }
            if let Some(https) = https.as_mut() {
                https.wait_until_released().await;
            }
        }

        // 3. Every writer stops admitting before any of them is waited on: a
        //    phase that runs out of budget must not leave one still accepting.
        self.task_handle.close_admission();
        self.jobs_runtime.close_admission();
        self.shutdown.close_admission();
        if let Some(net_handle) = self.net_handle.as_ref() {
            net_handle.close_admission();
        }
        info!("Shutdown: writer admission closed");

        // 4. Timer handlers drain while the network still works.
        let task_budget = writer_budget(budget.remaining());
        let task_drain = task_drain_budget(task_budget);
        let mut task_report = None;
        phase("tasks", task_budget, async {
            task_report = Some(self.task_handle.shutdown(task_drain).await);
        })
        .await;
        let tasks_drained = task_report.as_ref().is_some_and(|report| report.drained());
        if let Some(report) = task_report {
            if report.drained() {
                info!(
                    in_flight = report.in_flight,
                    "Shutdown: task scheduler drained"
                );
            } else {
                warn!(
                    in_flight = report.in_flight,
                    aborted = report.aborted,
                    scheduler_unavailable = report.scheduler_unavailable,
                    "Shutdown: task scheduler drain incomplete"
                );
            }
        }

        // 5. Job workers write storage: drain them before the close.
        let job_budget = writer_budget(budget.remaining()).max(JOB_RELEASE_MARGIN);
        let job_grace = JOB_SHUTDOWN_GRACE.min(job_budget - JOB_RELEASE_MARGIN);
        let mut job_report = None;
        phase("jobs", job_budget, async {
            job_report = Some(shutdown_jobs(&self.jobs_runtime, &self.driver_ctx, job_grace).await);
        })
        .await;
        let jobs_drained = job_report
            .as_ref()
            .is_some_and(|report| report.released == 0 && report.skipped == 0);
        if let Some(job_report) = job_report {
            info!(?job_report, "Shutdown: job runtime drained");
        }
        let running_jobs = self.jobs_runtime.external_jobs();

        // 5b. Workflow coordinators end with the jobs that drove them, waiting for their removal.
        if let Some(workflow) = self.workflow.as_ref() {
            phase(
                "workflow",
                writer_budget(budget.remaining()),
                workflow.shutdown(),
            )
            .await;
        }

        // 6. Stop the queue-lag sampler and await it before storage closes: its
        //    sample task holds the driver context and must not outlive the store.
        //    The ops HTTP task keeps serving; it is aborted only at the end.
        if let Some(monitoring) = self.monitoring.as_ref() {
            monitoring.stop_queue_refresher().await;
        }

        // 6b. Background children write metadata and storage: join them.
        let mut background_drained = false;
        let background_budget = writer_budget(budget.remaining());
        phase("background", background_budget, async {
            background_drained = self.shutdown.drain(background_budget).await;
        })
        .await;
        if !background_drained {
            warn!(
                pending = self.shutdown.tracked_children(),
                "Background children failed to drain before shutdown continued"
            );
        }

        // 6c. Query workers read and write through their loopback listener until requests, jobs
        //     and timers have drained above, so it stops only now.
        if let Some(query) = self.query {
            phase("query", writer_budget(budget.remaining()), query.stop()).await;
        }

        // 7. Network last among the writers: its eviction path re-emits
        //    documents through the inbound handler.
        let mut net_outcome = None;
        let mut net_complete = self.net_handle.is_none();
        if let Some(net_handle) = self.net_handle.as_ref() {
            let phase_budget = phase_slice(
                budget.remaining(),
                METADATA_SLICE + BLOB_SLICE + STORAGE_SLICE,
                NET_SLICE,
            );
            net_complete = false;
            let mut attempt = None;
            phase("net", phase_budget, async {
                attempt = Some(
                    net_handle
                        .shutdown_with_drain(net_drain_budget(phase_budget))
                        .await,
                );
            })
            .await;
            if let Some(attempt) = attempt {
                net_complete = attempt.complete();
                net_outcome = Some(attempt);
            }
            if net_complete {
                net_handle.clear_inbound_handler();
            } else {
                warn!(
                    "Keeping inbound handler registered because network shutdown did not complete"
                );
            }
        }

        // 8. End the metadata store, whose threads commit into the node database, before the
        //    final sync of that database.
        let mut metadata_flushed = self.graph_handle.is_none();
        if let Some(graph_handle) = self.graph_handle.as_ref() {
            phase(
                "metadata",
                phase_slice(
                    budget.remaining(),
                    BLOB_SLICE + STORAGE_SLICE,
                    METADATA_SLICE,
                ),
                async {
                    if let Err(error) = graph_handle.close().await {
                        error!(error = %error, "Failed to close the metadata store during shutdown");
                    } else {
                        metadata_flushed = true;
                    }
                },
            )
            .await;
        }

        // 9. Close blob writes, then drain the ones registered before the close so
        //    their storage locations land before storage closes.
        let mut blob_drained = self.blob_handle.is_none();
        let blob_rejected = if let Some(blob_handle) = self.blob_handle.as_ref() {
            blob_handle.close_writes();
            let blob_drain = phase_slice(budget.remaining(), STORAGE_SLICE, BLOB_SLICE);
            blob_drained = blob_handle.drain_writes(blob_drain).await;
            if !blob_drained {
                warn!("Blob writes outlived the shutdown drain");
            }
            // Unlocked keys go now; reads still running finish with their own lease.
            blob_handle.clear_unlocks();
            blob_handle.rejected_writes()
        } else {
            0
        };

        // 10. Close the write path, then drain the mutations accepted before the
        //     close so they commit ahead of the fsync.
        self.storage_handle.close_writes();
        let storage_drain = phase_slice(budget.remaining(), Duration::ZERO, STORAGE_SLICE);
        let storage_drained = self.storage_handle.drain_accepted(storage_drain).await;
        if !storage_drained {
            // Undrained work must not commit behind the final fsync.
            self.storage_handle.fence_mutations();
            warn!("Accepted storage mutations outlived the shutdown drain; mutations fenced");
        }
        let storage_synced = if let Err(error) = self.storage_handle.sync_all().await {
            error!(error = %error, "Failed to sync storage during shutdown");
            false
        } else {
            true
        };
        let rejected = self.storage_handle.rejected_writes();
        if rejected > 0 || blob_rejected > 0 {
            warn!(
                storage_rejected = rejected,
                blob_rejected, "Rejected writes issued after the shutdown close"
            );
        }

        let outcome = ShutdownOutcome {
            ingress_forced: !ingress_complete,
            tasks_drained,
            jobs_drained,
            running_jobs,
            background_drained,
            net: net_outcome,
            net_complete,
            metadata_flushed,
            blob_drained,
            storage_drained,
            storage_synced,
            rejected_writes: rejected,
            blob_rejected_writes: blob_rejected,
        };
        if outcome.complete() {
            info!(
                elapsed_ms = started.elapsed().as_millis(),
                rejected_writes = rejected,
                blob_rejected_writes = blob_rejected,
                "Shutdown complete"
            );
        } else {
            warn!(
                ?outcome,
                elapsed_ms = started.elapsed().as_millis(),
                "Shutdown incomplete; an owner or persistence step remains unresolved"
            );
        }
        if let Some(ops) = self.ops {
            ops.abort();
            // Awaiting the aborted task proves its resources released instead
            // of detaching behind the final wipe path.
            let _ = ops.await;
        }
        drop(watchdog);
        outcome
    }
}

/// What the ordered sequence accomplished. A `false` phase flag or a retained
/// persistence failure means an owner or an uncertain commit remains: the
/// process result must not report a clean stop, and no wipe may claim success.
#[derive(Debug, Default)]
pub struct ShutdownOutcome {
    /// Ingress had to be aborted instead of finishing within its slice; every
    /// server and connection child was still released before the sequence
    /// continued.
    pub ingress_forced: bool,
    /// Timer handlers finished without a forced stop or lost acknowledgement.
    pub tasks_drained: bool,
    /// Every job attempt wound down on its own; no lease was handed back.
    pub jobs_drained: bool,
    /// The container jobs that go on; the next start takes them over again.
    pub running_jobs: Vec<JobId>,
    /// Tracked background children completed before their drain deadline.
    pub background_drained: bool,
    /// The last network attempt's details, when the phase returned a result.
    pub net: Option<NetShutdownOutcome>,
    /// The network phase returned within its slice and joined every child; a
    /// phase dropped by its budget leaves this false without a result.
    pub net_complete: bool,
    /// Metadata persistence flushed successfully.
    pub metadata_flushed: bool,
    /// Blob writes drained before their deadline.
    pub blob_drained: bool,
    /// Accepted storage mutations drained; `false` means they were fenced
    /// before the final sync, so their commit is uncertain.
    pub storage_drained: bool,
    /// The final storage sync succeeded.
    pub storage_synced: bool,
    /// Writes rejected after the storage close.
    pub rejected_writes: u64,
    /// Blob writes rejected after the blob close.
    pub blob_rejected_writes: u64,
}

impl ShutdownOutcome {
    /// True only when every phase released its owners and every persistence
    /// step reported success. This is the admission gate for a wipe.
    pub fn complete(&self) -> bool {
        self.tasks_drained
            && self.jobs_drained
            && self.background_drained
            && self.net_complete
            && self.metadata_flushed
            && self.blob_drained
            && self.storage_drained
            && self.storage_synced
    }
}

/// Kills the process if the graceful sequence itself wedges. Runs on its own OS
/// thread so a blocked runtime worker or a stuck storage thread cannot silence
/// it. Dropping the guard cancels it.
pub struct ForceExitWatchdog {
    _cancel: SyncSender<()>,
}

impl ForceExitWatchdog {
    pub fn arm(deadline: Duration) -> Self {
        let (cancel, cancelled) = sync_channel::<()>(1);
        thread::spawn(move || {
            if let Err(RecvTimeoutError::Timeout) = cancelled.recv_timeout(deadline) {
                eprintln!(
                    "graceful shutdown exceeded its hard deadline of {}s; exiting",
                    deadline.as_secs()
                );
                std::process::exit(FORCED_EXIT_CODE);
            }
        });
        Self { _cancel: cancel }
    }
}

pub fn shutdown_grace_env() -> Duration {
    match dotenvy::var("ARUNA_SHUTDOWN_GRACE_SECS") {
        Ok(value) => parse_grace(&value),
        Err(_) => DEFAULT_SHUTDOWN_GRACE,
    }
}

/// The conventional fast exit: once the drain is already running, a second
/// SIGTERM or SIGINT means "stop now", not "wait out the grace". Exits with
/// 128 + the signal number; the caller owns the returned future.
pub async fn arm_signal_exit() {
    let Some(code) = second_signal_code().await else {
        return;
    };
    eprintln!("received a second termination signal during shutdown; exiting immediately");
    std::process::exit(code);
}

/// Installs the handlers now; the returned future resolves on SIGTERM (what
/// Kubernetes sends) or SIGINT. Installing before startup work is the point:
/// a signal with no handler kills the process outright, skipping the drain.
#[cfg(unix)]
pub fn wait_for_signal() -> impl Future<Output = ()> {
    use tokio::signal::unix::{SignalKind, signal};

    let installed = signal(SignalKind::terminate())
        .and_then(|term| signal(SignalKind::interrupt()).map(|interrupt| (term, interrupt)));
    async move {
        let (mut terminate, mut interrupt) = match installed {
            Ok(handlers) => handlers,
            Err(error) => {
                error!(error = %error, "Failed to install termination handlers");
                return;
            }
        };
        let signal_name = tokio::select! {
            _ = terminate.recv() => "SIGTERM",
            _ = interrupt.recv() => "SIGINT",
        };
        info!(signal = signal_name, "Received termination signal");
    }
}

#[cfg(not(unix))]
pub fn wait_for_signal() -> impl Future<Output = ()> {
    async {
        if tokio::signal::ctrl_c().await.is_ok() {
            info!(signal = "CTRL_C", "Received termination signal");
        }
    }
}

/// Remaining slice of the total grace budget.
#[derive(Clone, Copy)]
struct Budget {
    started: Instant,
    grace: Duration,
}

impl Budget {
    fn new(started: Instant, grace: Duration) -> Self {
        Self { started, grace }
    }

    fn remaining(&self) -> Duration {
        self.grace.saturating_sub(self.started.elapsed())
    }
}

/// A grace below `MIN_SHUTDOWN_GRACE` cannot fund the protected tail, so it is
/// rejected like any other invalid value and the default applies.
fn parse_grace(value: &str) -> Duration {
    match value.trim().parse::<u64>().map(Duration::from_secs) {
        Ok(grace) if grace >= MIN_SHUTDOWN_GRACE => grace,
        _ => {
            warn!(
                value = %value,
                minimum_secs = MIN_SHUTDOWN_GRACE.as_secs(),
                "Ignoring invalid ARUNA_SHUTDOWN_GRACE_SECS; using the default"
            );
            DEFAULT_SHUTDOWN_GRACE
        }
    }
}

/// What a protected phase may spend: never into the slices reserved for the
/// phases behind it, and never more than its own slice.
fn phase_slice(remaining: Duration, later_reserves: Duration, slice: Duration) -> Duration {
    remaining.saturating_sub(later_reserves).min(slice)
}

/// What a writer phase may spend: everything except the protected tail. Purely
/// best-effort, since admission is already closed when this reaches zero.
fn writer_budget(remaining: Duration) -> Duration {
    remaining.saturating_sub(TAIL_RESERVE)
}

/// What the ingress phase may spend: its capped fraction of the grace, and
/// never more than the budget that is left.
fn ingress_budget(grace: Duration, remaining: Duration) -> Duration {
    remaining.min(grace / INGRESS_BUDGET_DIVISOR)
}

/// A short phase budget yields zero: skip the soft drain and go straight to the
/// forced teardown.
fn net_drain_budget(phase_budget: Duration) -> Duration {
    phase_budget.saturating_sub(FORCED_INBOUND_DRAIN + NET_TEARDOWN_MARGIN)
}

fn task_drain_budget(phase_budget: Duration) -> Duration {
    phase_budget.saturating_sub(TASK_ABORT_MARGIN)
}

async fn phase<F>(name: &'static str, budget: Duration, future: F)
where
    F: Future<Output = ()>,
{
    let started = Instant::now();
    if tokio::time::timeout(budget, future).await.is_err() {
        warn!(
            phase = name,
            budget_ms = budget.as_millis(),
            "Shutdown phase exceeded its budget; moving on"
        );
        return;
    }
    info!(
        phase = name,
        elapsed_ms = started.elapsed().as_millis(),
        "Shutdown phase complete"
    );
}

#[cfg(unix)]
async fn second_signal_code() -> Option<i32> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate()).ok()?;
    let mut interrupt = signal(SignalKind::interrupt()).ok()?;
    tokio::select! {
        _ = terminate.recv() => Some(143),
        _ = interrupt.recv() => Some(130),
    }
}

#[cfg(not(unix))]
async fn second_signal_code() -> Option<i32> {
    tokio::signal::ctrl_c().await.ok().map(|_| 130)
}

#[cfg(test)]
#[path = "shutdown_tests.rs"]
mod tests;
