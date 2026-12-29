//! Runs the ordered node lifecycle: resources, realm, listeners, background work, shutdown.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::device_wipe;

use crate::shutdown::{
    NodeShutdown, ShutdownOutcome, arm_signal_exit, shutdown_grace_env, wait_for_signal,
};
use crate::startup;
use crate::startup::background::{Background, BackgroundOutcome, start as start_background};
use crate::startup::listeners::{ServerBindings, bind as bind_servers, device_wipe_armed};
use crate::startup::listeners::{
    https_exit, nfs_exit, portal_exit, s3_exit, session_s3_exit, smb_exit,
};
use crate::startup::resources::NodeResources;

pub async fn run_node() -> Result<ProcessOutcome, Box<dyn std::error::Error>> {
    let mut signals = SignalTasks::install();
    let outcome = run_node_owned(&mut signals).await;
    signals.finish().await;
    outcome
}

/// What the node process accomplished, mapped to one exit behavior by the
/// process entry.
#[derive(Debug, PartialEq, Eq)]
pub enum ProcessOutcome {
    /// The node drained and stopped normally.
    Stopped,
    /// The node stopped, but the shutdown sequence left an owner or a
    /// persistence step unresolved, so the stores were not verified clean; also
    /// an accepted startup cancellation whose cleanup was incomplete.
    StoppedIncomplete,
    /// The operator asked to stop before startup completed; no later phase was
    /// admitted and the ordered cleanup released every acquired owner. An
    /// incomplete cleanup maps to [`ProcessOutcome::StoppedIncomplete`] instead.
    StartupCancelled,
    /// Ingress failed before any signal; the node shut down because of it.
    ServerFailure(String),
    /// The owner's wipe erased everything this node stores.
    WipeComplete,
    /// The owner's wipe could not erase every stored root or backend.
    WipeIncomplete,
}

impl ProcessOutcome {
    /// `None` means a normal zero exit; `Some` is the code to exit with.
    pub fn exit_code(&self) -> Option<i32> {
        match self {
            Self::Stopped | Self::StartupCancelled => None,
            Self::ServerFailure(_) | Self::StoppedIncomplete => Some(1),
            Self::WipeComplete => Some(device_wipe::WIPED_EXIT_CODE),
            Self::WipeIncomplete => Some(device_wipe::INCOMPLETE_EXIT_CODE),
        }
    }

    /// The message to report before exiting, when there is one.
    pub fn failure(&self) -> Option<&str> {
        match self {
            Self::ServerFailure(message) => Some(message),
            Self::Stopped
            | Self::StoppedIncomplete
            | Self::StartupCancelled
            | Self::WipeComplete
            | Self::WipeIncomplete => None,
        }
    }
}

/// A long-lived server whose unexpected exit the node supervises.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    Rest,
    S3,
    Portal,
    /// The optional session bridge listener; only sessions lose their endpoint.
    SessionS3,
    /// The native HTTPS front, redirect and certificate reload.
    Https,
    Smb,
    Nfs,
    Ops,
}

/// How an unexpected server exit affects the node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServiceExit {
    /// The node stops serving and begins the shutdown sequence.
    StopsNode,
    /// The server only reports its own exit; the node keeps serving.
    ReportedOnly,
}

/// The named supervision policy per long-lived server. `ReportedOnly` (ops,
/// session bridge) logs an unexpected exit and keeps serving; the ops listener
/// must answer `/readyz` through the drain. Changing a policy is behavior.
pub fn supervision(service: Service) -> ServiceExit {
    match service {
        Service::Rest
        | Service::S3
        | Service::Portal
        | Service::Https
        | Service::Smb
        | Service::Nfs => ServiceExit::StopsNode,
        Service::SessionS3 | Service::Ops => ServiceExit::ReportedOnly,
    }
}

/// Owns the process signal tasks for one `run_node`: the first-signal waiter
/// that bridges into the startup stop token, and the second-signal escalation
/// armed for every drain. `finish` runs on every exit path.
struct SignalTasks {
    stop: tokio_util::sync::CancellationToken,
    first: Option<tokio::task::JoinHandle<()>>,
    escalation: Option<tokio::task::JoinHandle<()>>,
    escalation_action: Option<EscalationAction>,
}

/// The second-signal action the escalation task owns; tests substitute a
/// controllable future for the OS signal wait and the process exit.
type EscalationAction = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>>;

impl SignalTasks {
    /// Installs the OS signal handlers before readiness or background work. One
    /// token carries "stop accepted" to every startup boundary, so a stop during
    /// preparation does not wait behind the next fallible stage.
    fn install() -> Self {
        Self::with_first(wait_for_signal())
    }

    /// The same lifecycle with a controllable first signal, so tests need no
    /// OS signal or runtime timing.
    fn with_first(first_signal: impl std::future::Future<Output = ()> + Send + 'static) -> Self {
        Self::with_signals(first_signal, arm_signal_exit())
    }

    /// The same lifecycle with a controllable escalation action, so a test can
    /// drive the active second-signal path without exiting its runner.
    fn with_signals(
        first_signal: impl std::future::Future<Output = ()> + Send + 'static,
        escalation_action: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Self {
        let stop = tokio_util::sync::CancellationToken::new();
        let bridge = stop.clone();
        let first = tokio::spawn(async move {
            first_signal.await;
            bridge.cancel();
        });
        Self {
            stop,
            first: Some(first),
            escalation: None,
            escalation_action: Some(Box::pin(escalation_action)),
        }
    }

    fn stop(&self) -> tokio_util::sync::CancellationToken {
        self.stop.clone()
    }

    /// Applies the second-signal policy consistently across every drain; the
    /// spawned task owns the escalation action directly, so aborting it
    /// leaves no nested task behind.
    fn arm_escalation(&mut self) {
        if self.escalation.is_some() {
            return;
        }
        let Some(action) = self.escalation_action.take() else {
            return;
        };
        let stop = self.stop.clone();
        self.escalation = Some(tokio::spawn(async move {
            stop.cancelled().await;
            action.await;
        }));
    }

    /// Finishes both signal tasks on successful shutdown, acquisition failure,
    /// preparation failure, and accepted startup cancellation.
    async fn finish(&mut self) {
        if let Some(escalation) = self.escalation.take() {
            escalation.abort();
            let _ = escalation.await;
        }
        self.escalation_action = None;
        if let Some(first) = self.first.take() {
            first.abort();
            let _ = first.await;
        }
    }
}

/// The long-lived listeners the node supervises once its start has run.
struct Listeners {
    rest: Option<tokio::task::JoinHandle<Result<(), aruna_api::error::ServerSetupError>>>,
    s3: Option<aruna_api::s3::server::S3ServerHandle>,
    portal: Option<tokio::task::JoinHandle<()>>,
    session_s3: Option<aruna_api::s3::server::S3ServerHandle>,
    smb: Option<aruna_smb::SmbServerHandle>,
    nfs: Option<aruna_nfs::NfsServerHandle>,
    https: Option<aruna_api::https::listener::HttpsHandle>,
}

async fn run_node_owned(
    signals: &mut SignalTasks,
) -> Result<ProcessOutcome, Box<dyn std::error::Error>> {
    let stop_token = signals.stop();
    // A second signal ends the process at once, also while the node still starts.
    signals.arm_escalation();

    // One acquired owner stays whole through realm preparation, listener
    // binding, and background startup. Every failure and accepted cancellation
    // releases exactly this owner; only a completed handoff takes it apart.
    let mut on_drain = || signals.arm_escalation();
    let mut resources = match startup::resources::acquire(&stop_token, &mut on_drain).await {
        Ok(Some(resources)) => resources,
        Ok(None) => return Ok(ProcessOutcome::StartupCancelled),
        Err(error) => return Err(error),
    };

    // A stop requested while resources were still being acquired must not run
    // realm preparation against a node that is already being torn down.
    if stop_token.is_cancelled() {
        let cleanup = release_unready(signals, resources, None).await;
        return Ok(cancellation_outcome(&cleanup));
    }

    let core_announcement = match startup::realm::prepare(
        &resources.config,
        &resources.driver_ctx,
        &resources.net_handle,
        &stop_token,
    )
    .await
    {
        Ok(Some(core_announcement)) => core_announcement,
        Ok(None) => {
            // The stop was accepted between preparation phases; release the
            // acquired subset without continuing startup.
            let cleanup = release_unready(signals, resources, None).await;
            return Ok(cancellation_outcome(&cleanup));
        }
        Err(error) => {
            // Logged first, as a release that hangs ends the process before `main` prints it.
            tracing::error!(error = %error, "The node could not start");
            release_unready(signals, resources, None).await;
            return Err(error);
        }
    };

    // A restored node opens no port before it knows what the other nodes closed or revoked.
    let ids = (resources.config.node_id, resources.config.realm_id);
    let (driver_ctx, readiness) = (&resources.driver_ctx, &resources.readiness);
    let restored = readiness.is_waiting();
    startup::restored::await_start(driver_ctx, ids, readiness, &stop_token).await;
    if stop_token.is_cancelled() {
        let cleanup = release_unready(signals, resources, None).await;
        return Ok(cancellation_outcome(&cleanup));
    }
    if restored {
        startup::federation::register_default(&resources.config, driver_ctx).await;
    }

    let bindings = match bind_servers(
        &resources.config,
        &resources.vfs,
        (resources.session_s3, resources.query.take()),
        resources.driver_ctx.clone(),
        resources.jobs_runtime.clone(),
        resources.metrics.clone(),
        &resources.shutdown,
    )
    .await
    {
        Ok(bindings) => bindings,
        Err(error) => {
            // `bind` already aborted any listener it started; release the
            // acquired resources and report the initiating failure.
            tracing::error!(error = %error, "The node could not start");
            release_unready(signals, resources, None).await;
            return Err(error);
        }
    };

    // The operator asked to stop before admissions opened: tear down the
    // bound listeners and acquired resources without announcing readiness.
    if stop_token.is_cancelled() {
        let cleanup = release_unready(signals, resources, Some(bindings)).await;
        return Ok(cancellation_outcome(&cleanup));
    }

    // Background startup applies the same required-versus-optional service
    // policy as steady-state supervision, so an optional listener exit never
    // abandons required recovery phases; a required failure is retained.
    let mut failure: Option<String> = None;
    match start_background(
        Background {
            realm_id: bindings.realm_id,
            node_id: bindings.node_id,
            is_initial_boot: bindings.is_initial_boot,
            driver_ctx: resources.driver_ctx.clone(),
            shutdown: resources.shutdown.clone(),
            readiness: resources.readiness.clone(),
            recovery: resources.recovery.clone(),
            jobs_runtime: resources.jobs_runtime.clone(),
            task_handle: resources.task_handle.clone(),
            task_queues: resources.task_queues.clone(),
            usage_counters_rebuilt: resources.usage_counters_rebuilt,
            core_announcement,
        },
        &stop_token,
        || observed_listener_exit(&bindings),
        |_| {},
    )
    .await
    {
        BackgroundOutcome::Started => {}
        BackgroundOutcome::Cancelled => {
            let cleanup = release_unready(signals, resources, Some(bindings)).await;
            return Ok(cancellation_outcome(&cleanup));
        }
        BackgroundOutcome::RequiredListenerFailed(service) => {
            failure = Some(format!(
                "Required listener {service:?} exited during background startup"
            ));
        }
        BackgroundOutcome::DiscardFailed => {
            failure =
                Some("Stale execution state was not discarded; the next start retries".into());
        }
    }

    let ServerBindings {
        rest_handle,
        s3_handle,
        portal_handle,
        session_s3_handle,
        smb_handle,
        nfs_handle,
        https_handle,
        query,
        realm_id: _,
        node_id: _,
        is_initial_boot: _,
        device_wipe,
    } = bindings;
    let mut listeners = Listeners {
        rest: Some(rest_handle),
        s3: s3_handle,
        portal: portal_handle,
        session_s3: session_s3_handle,
        smb: smb_handle,
        nfs: nfs_handle,
        https: https_handle,
    };
    let failure = supervise(&mut listeners, device_wipe.as_ref(), &stop_token, failure).await;

    if let Some(failure) = failure.as_ref() {
        tracing::error!(error = %failure, "Shutting down after a server failure");
    }

    // A second termination signal means "stop now". After a server failure no
    // signal has arrived yet, so the owner waits for the first before arming
    // escalation; after a first signal it arms immediately.
    signals.arm_escalation();

    let shutdown_outcome = NodeShutdown {
        shutdown: resources.shutdown,
        readiness: resources.readiness,
        rest: listeners.rest,
        s3: listeners.s3,
        portal: listeners.portal,
        session_s3: listeners.session_s3,
        smb: listeners.smb,
        nfs: listeners.nfs,
        https: listeners.https,
        query,
        workflow: resources.workflow,
        monitoring: Some(resources.monitoring),
        task_handle: resources.task_handle,
        jobs_runtime: resources.jobs_runtime,
        net_handle: resources.driver_ctx.net_handle.clone(),
        graph_handle: resources.driver_ctx.graph_handle.clone(),
        blob_handle: resources.driver_ctx.blob_handle.clone(),
        storage_handle: resources.driver_ctx.storage_handle.clone(),
        driver_ctx: resources.driver_ctx.clone(),
        ops: Some(resources.ops_handle),
        grace: shutdown_grace_env(),
    }
    .run()
    .await;
    let shutdown_complete = shutdown_outcome.complete();

    // The stores keep their files open until the shutdown sequence finished, so
    // the owner's wipe erases the roots here, and only a completed sequence may
    // reach the destructive purge.
    if let Some(wipe) = device_wipe.filter(|wipe| wipe.is_armed()) {
        if !shutdown_outcome.running_jobs.is_empty() {
            tracing::error!(
                jobs = ?shutdown_outcome.running_jobs,
                "Container jobs still run on this device, so its wipe erases nothing"
            );
        }
        return Ok(decide_wipe(
            &wipe,
            shutdown_complete,
            aruna_scheduler::wipe::purge,
        ));
    }

    Ok(match (failure, shutdown_complete) {
        (Some(failure), _) => ProcessOutcome::ServerFailure(failure),
        (None, true) => ProcessOutcome::Stopped,
        (None, false) => ProcessOutcome::StoppedIncomplete,
    })
}

/// Waits until serving ends and answers the failure that ended it. Every long-lived server exit
/// is classified by the one named policy: a `StopsNode` exit ends serving with its message, a
/// `ReportedOnly` exit is logged. A start that already failed ends at once, healthy listeners or not.
async fn supervise(
    listeners: &mut Listeners,
    device_wipe: Option<&std::sync::Arc<device_wipe::DeviceWipe>>,
    stop: &tokio_util::sync::CancellationToken,
    failure: Option<String>,
) -> Option<String> {
    if failure.is_some() {
        return failure;
    }
    loop {
        let observed = tokio::select! {
            message = s3_exit(listeners.s3.as_mut()) => {
                Some((Service::S3, message))
            }
            result = listeners.rest.as_mut().expect("rest server handle is present") => {
                listeners.rest = None;
                Some((Service::Rest, match result {
                    Ok(Ok(())) => "REST server stopped unexpectedly".to_string(),
                    Ok(Err(error)) => format!("REST server failed: {error}"),
                    Err(error) => format!("REST server panicked: {error}"),
                }))
            }
            message = portal_exit(listeners.portal.as_mut()) => {
                listeners.portal = None;
                Some((Service::Portal, message))
            }
            message = session_s3_exit(listeners.session_s3.as_mut()) => {
                Some((Service::SessionS3, message))
            }
            message = https_exit(listeners.https.as_mut()) => {
                Some((Service::Https, message))
            }
            message = smb_exit(listeners.smb.as_mut()) => {
                Some((Service::Smb, message))
            }
            message = nfs_exit(listeners.nfs.as_mut()) => {
                Some((Service::Nfs, message))
            }
            _ = device_wipe_armed(device_wipe) => None,
            _ = stop.cancelled() => None,
        };
        let Some((service, message)) = observed else {
            break;
        };
        match exit_effect(service, &message) {
            Some(_) => return Some(message),
            None => {
                tracing::warn!(
                    service = ?service,
                    message = %message,
                    "Server exited; the node keeps serving"
                );
            }
        }
    }
    None
}

/// Applies the policy to one observed exit: `Some` stops the node with that
/// message, `None` reports it and keeps serving.
fn exit_effect(service: Service, message: &str) -> Option<&str> {
    match supervision(service) {
        ServiceExit::StopsNode => Some(message),
        ServiceExit::ReportedOnly => None,
    }
}

/// Decides the armed wipe: an unfinished shutdown, or container jobs that ran at
/// the request, declines the destructive purge and leaves the armed intent in
/// place, so no unfinished owner is erased behind. A completed sequence purges exactly once and classifies the result.
fn decide_wipe(
    wipe: &device_wipe::DeviceWipe,
    shutdown_complete: bool,
    purge: impl FnOnce(&[std::path::PathBuf]) -> Vec<std::path::PathBuf>,
) -> ProcessOutcome {
    if !shutdown_complete || wipe.keeps_roots() {
        tracing::error!(
            backends = wipe.unsupported().join(","),
            shutdown_complete,
            "The device wipe was declined: the shutdown did not complete or container jobs ran"
        );
        return ProcessOutcome::WipeIncomplete;
    }
    // Only complete erasure reports wiped status. Remaining paths or unsupported stores
    // use a different exit code so supervisors do not treat the device as erased.
    let failed = purge(wipe.roots());
    if wipe_succeeded(shutdown_complete, failed.len(), wipe.unsupported().len()) {
        tracing::info!("Wiped this device on its owner's request");
        ProcessOutcome::WipeComplete
    } else {
        tracing::error!(
            paths = failed.len(),
            backends = wipe.unsupported().join(","),
            shutdown_complete,
            "The device wipe did not erase everything this node stores"
        );
        ProcessOutcome::WipeIncomplete
    }
}

/// Only a sequence that released every owner and reported its persistence
/// steps can claim the purge erased the device; unfinished owners may still
/// write behind the removed roots.
fn wipe_succeeded(shutdown_complete: bool, failed_paths: usize, unsupported: usize) -> bool {
    shutdown_complete && failed_paths == 0 && unsupported == 0
}

/// Observes a finished ingress listener between startup phases and classifies
/// it under the named policy. Required listeners are checked before the
/// optional session bridge, so a dead required server is never masked.
fn observed_listener_exit(bindings: &ServerBindings) -> Option<(Service, ServiceExit)> {
    if bindings.rest_handle.is_finished() {
        Some((Service::Rest, supervision(Service::Rest)))
    } else if bindings
        .s3_handle
        .as_ref()
        .is_some_and(aruna_api::s3::server::S3ServerHandle::is_finished)
    {
        Some((Service::S3, supervision(Service::S3)))
    } else if bindings
        .portal_handle
        .as_ref()
        .is_some_and(|handle| handle.is_finished())
    {
        Some((Service::Portal, supervision(Service::Portal)))
    } else if bindings
        .smb_handle
        .as_ref()
        .is_some_and(aruna_smb::SmbServerHandle::is_finished)
    {
        Some((Service::Smb, supervision(Service::Smb)))
    } else if bindings
        .nfs_handle
        .as_ref()
        .is_some_and(aruna_nfs::NfsServerHandle::is_finished)
    {
        Some((Service::Nfs, supervision(Service::Nfs)))
    } else if bindings
        .session_s3_handle
        .as_ref()
        .is_some_and(aruna_api::s3::server::S3ServerHandle::is_finished)
    {
        Some((Service::SessionS3, supervision(Service::SessionS3)))
    } else if bindings
        .https_handle
        .as_ref()
        .is_some_and(aruna_api::https::listener::HttpsHandle::is_finished)
    {
        Some((Service::Https, supervision(Service::Https)))
    } else {
        None
    }
}

/// The one mapping from accepted-stop cleanup to process outcome: a sequence
/// that released every owner is a clean cancellation; an incomplete one leaves
/// an owner or persistence step unresolved and must exit nonzero.
fn cancellation_outcome(cleanup: &ShutdownOutcome) -> ProcessOutcome {
    if cleanup.complete() {
        ProcessOutcome::StartupCancelled
    } else {
        ProcessOutcome::StoppedIncomplete
    }
}

/// Runs the ordered teardown for everything acquired before background work,
/// including bound listeners, and arms escalation before the drain. The returned
/// outcome distinguishes a complete release from an incomplete one.
async fn release_unready(
    signals: &mut SignalTasks,
    resources: NodeResources,
    bindings: Option<ServerBindings>,
) -> ShutdownOutcome {
    signals.arm_escalation();
    let NodeResources {
        config: _,
        driver_ctx,
        net_handle: _,
        shutdown,
        metrics: _,
        readiness,
        recovery: _,
        jobs_runtime,
        task_handle,
        task_queues: _,
        usage_counters_rebuilt: _,
        session_s3: _,
        workflow,
        query: _,
        monitoring,
        ops_handle,
        vfs: _,
    } = resources;
    let (rest, s3, portal, session_s3, smb, nfs, https, query) = match bindings {
        Some(ServerBindings {
            rest_handle,
            s3_handle,
            portal_handle,
            session_s3_handle,
            smb_handle,
            nfs_handle,
            https_handle,
            query,
            ..
        }) => (
            Some(rest_handle),
            s3_handle,
            portal_handle,
            session_s3_handle,
            smb_handle,
            nfs_handle,
            https_handle,
            query,
        ),
        None => (None, None, None, None, None, None, None, None),
    };
    NodeShutdown {
        shutdown,
        readiness,
        rest,
        s3,
        portal,
        session_s3,
        smb,
        nfs,
        https,
        query,
        workflow,
        monitoring: Some(monitoring),
        task_handle,
        jobs_runtime,
        net_handle: driver_ctx.net_handle.clone(),
        graph_handle: driver_ctx.graph_handle.clone(),
        blob_handle: driver_ctx.blob_handle.clone(),
        storage_handle: driver_ctx.storage_handle.clone(),
        driver_ctx: driver_ctx.clone(),
        ops: Some(ops_handle),
        grace: shutdown_grace_env(),
    }
    .run()
    .await
}

#[cfg(test)]
#[path = "outcome_tests.rs"]
mod pure_tests;

#[cfg(test)]
#[path = "application_tests.rs"]
mod tests;
