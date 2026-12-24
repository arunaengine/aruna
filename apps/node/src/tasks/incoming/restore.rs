//! Installs the task queues and rearms durable timers so queued work resumes after a restart.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::folder_pass::{restore_publish_timer, restore_sync_timers};
use super::{
    DEAD_LETTER_TICKS, OperationsTaskHandler, QUEUE_REARM_AFTER, TaskQueues, USAGE_REARM_TICKS,
    restore_graph_prune,
};
use crate::tasks::task_persistence::restore_task_timers;
use aruna_clock::unix_timestamp_millis;
use aruna_core::effects::Effect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::features::Feature;
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_core::types::Key;
use aruna_ops_data::blob::sweep_timer::ArmSweepOperation;
use aruna_ops_data::metadata::materialization_queue::{NextTimerOperation, RequeueParkedOperation};
use aruna_ops_data::metadata::projection::ProjectionTimerOperation;
use aruna_ops_data::replication::drain::RestoreDrainOperation;
use aruna_ops_data::replication::mirror_repair::drain::RestoreTimerOperation;
use aruna_ops_data::vfs::{STAGE_RETENTION_MS, TOMBSTONE_RETENTION_MS};
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::placement::process_transitions::owes_transition;
use aruna_ops_identity::sync::document_outbox::OutboxTimerOperation;
use aruna_ops_identity::sync::shard_placement::PLACEMENT_RETRY_AFTER;
use aruna_ops_work::jobs::drain::DrainTimerOperation;
use aruna_ops_work::jobs::prune::PruneTimerOperation;
use aruna_ops_work::jobs::records::prune::pass::ArmFamiliesOperation;
use aruna_ops_work::node::catch_up::catch_up_timer;
use aruna_ops_work::notifications::outbox::{DELIVERY_RETRY_AFTER, RestoreOutboxOperation};
use aruna_ops_work::notifications::prune::RestorePruneOperation;
use aruna_ops_work::notifications::watch::digest::InterestOperation;
use aruna_ops_work::notifications::watch::table::RebuildTableOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::effect_adapters::task::{arm_unless_stored, change_timer};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::TaskHandle;
use aruna_scheduler::shutdown::Shutdown;
use std::collections::BTreeSet;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};

/// The first and the longest wait before an incomplete timer restoration resumes.
const TIMER_RESUME_FIRST: Duration = Duration::from_secs(1);
const TIMER_RESUME_MOST: Duration = Duration::from_secs(60);

/// Installs the inbound task handler without touching durable queues. Handler
/// installation stays in the serving gate; the expensive durable-queue
/// restoration behind it is [`TaskQueues::restore_and_start`].
pub async fn install_task_queues(
    context: Arc<DriverContext>,
    task_handle: TaskHandle,
    jobs_runtime: Arc<JobsRuntime>,
    rocrate_limits: RoCrateLimits,
) -> TaskQueues {
    let retention = (TOMBSTONE_RETENTION_MS, STAGE_RETENTION_MS);
    install_with_retention(
        context,
        task_handle,
        jobs_runtime,
        rocrate_limits,
        retention,
        BTreeSet::new(),
    )
    .await
}

/// [`install_task_queues`] with the file server tombstone and retained checkpoint retention, in
/// milliseconds, and node-local disabled features that the node settings configure.
pub async fn install_with_retention(
    context: Arc<DriverContext>,
    task_handle: TaskHandle,
    jobs_runtime: Arc<JobsRuntime>,
    rocrate_limits: RoCrateLimits,
    retention: (u64, u64),
    disabled_features: BTreeSet<Feature>,
) -> TaskQueues {
    let handler = OperationsTaskHandler::new(context.clone(), jobs_runtime)
        .with_rocrate_limits(rocrate_limits)
        .with_vfs_retention(retention.0, retention.1)
        .with_disabled_features(disabled_features);
    install_task_handler(context, task_handle, handler, true).await
}

/// Test convenience: installs the inbound handler, then restores and starts
/// durable queues under the caller's shutdown owner. Production uses
/// [`install_task_queues`] and [`TaskQueues::restore_and_start`].
#[doc(hidden)]
pub async fn start_task_queues(
    context: Arc<DriverContext>,
    task_handle: TaskHandle,
    jobs_runtime: Arc<JobsRuntime>,
    shutdown: &Shutdown,
) {
    install_task_queues(context, task_handle, jobs_runtime, RoCrateLimits::default())
        .await
        .restore_and_start(shutdown)
        .await;
}

impl TaskQueues {
    /// Restores persisted timers with their stored due time and starts the
    /// recurring re-arm loop, once the node is already serving.
    pub async fn restore_and_start(self, shutdown: &Shutdown) {
        let stop = shutdown.token();
        self.start_until_stopped(shutdown, &stop, || false).await;
    }

    /// [`Self::restore_and_start`] with an explicit startup stop and a
    /// required-service failure probe, checked before every restore unit so an
    /// accepted stop finishes the current unit and admits no later one.
    pub async fn start_until_stopped(
        self,
        shutdown: &Shutdown,
        stop: &CancellationToken,
        should_stop: impl Fn() -> bool,
    ) {
        let Self {
            context,
            task_handle,
            handler,
            refresh_holders,
        } = self;
        let stopped = || stop.is_cancelled() || should_stop();
        if stopped() {
            return;
        }
        spawn_queue_rearm(&context, &task_handle, shutdown);
        if stopped() {
            return;
        }
        let restored = restore_task_timers(&context.storage_handle, &task_handle, None).await;
        if let Err(incomplete) = restored {
            warn!(error = %incomplete.error, "Persisted task timers not fully restored; resuming");
            spawn_timer_resume(&context, &task_handle, shutdown, incomplete.resume_after);
        }
        if stopped() {
            return;
        }
        restore_outbox_timer(&context).await;
        if stopped() {
            return;
        }
        restore_publish_timer(&context, &task_handle).await;
        if stopped() {
            return;
        }
        // Before the first refresh: a queued edit is the one local change no
        // holder would hand back.
        if context.graph_handle.is_some() {
            drive(
                aruna_ops_data::metadata::device::edit::replay_queued_edits(),
                &context,
            )
            .await
            .ok();
        }
        if stopped() {
            return;
        }
        restore_sync_timers(&context, &task_handle).await;
        if stopped() {
            return;
        }
        restore_usage_timer(&context.storage_handle, &task_handle).await;
        if stopped() {
            return;
        }
        restore_watch_interest(&context, &task_handle).await;
        if stopped() {
            return;
        }
        // The start seeds the document as owed; its first tick publishes it at once.
        restore_info_timer(&task_handle, Duration::ZERO).await;
        if stopped() {
            return;
        }
        restore_registration_timer(&context.storage_handle, &task_handle).await;
        if stopped() {
            return;
        }
        restore_notification_outbox(&context, &task_handle, Some(Duration::ZERO)).await;
        if stopped() {
            return;
        }
        if let Err(error) = drive(ProjectionTimerOperation::new(), &context).await {
            warn!(%error, "Failed to scan metadata pending projection markers");
        }
        if stopped() {
            return;
        }
        sweep_dead_letters(&context).await;
        if stopped() {
            return;
        }
        restore_materialization_timer(&context, &task_handle).await;
        if stopped() {
            return;
        }
        restore_graph_prune(&context, &task_handle).await;
        if stopped() {
            return;
        }
        restore_notification_prune(&context, &task_handle).await;
        if stopped() {
            return;
        }
        drive(RestoreDrainOperation::default(), &context).await.ok();
        if stopped() {
            return;
        }
        let refresh = aruna_ops_data::s3::object::metadata_drain::RestoreRefreshTimer::new();
        if let Err(error) = drive(refresh, &context).await {
            warn!(?error, "Failed to scan reference metadata refresh jobs");
        }
        if stopped() {
            return;
        }
        arm_prune_timer(&context).await;
        if stopped() {
            return;
        }
        arm_catch_up(&task_handle).await;
        if stopped() {
            return;
        }
        restore_mirror_timer(&context).await;
        if stopped() {
            return;
        }
        // Watch events queued before a restart leave once the drain runs.
        handler
            .reschedule_timer(TaskKey::DrainWatchEvents, Duration::ZERO)
            .await;
        // Follow-ups of shard reconciles applied before a restart run once the drain does.
        handler
            .reschedule_timer(TaskKey::DrainAppliedSync, Duration::ZERO)
            .await;
        // Git snapshots whose capture marks outlived a restart are taken once the drain runs.
        handler
            .reschedule_timer(TaskKey::DrainCaptures, Duration::ZERO)
            .await;
        // Applet/automation upkeep, workflow run pruning, and automation ticks run as timers.
        handler
            .reschedule_timer(
                TaskKey::RunAppletUpkeep,
                aruna_ops_work::automations::upkeep::UPKEEP_INTERVAL,
            )
            .await;
        handler
            .reschedule_timer(
                TaskKey::PruneWorkflowRuns,
                aruna_ops_work::workflows::runs::prune::PRUNE_INTERVAL,
            )
            .await;
        handler
            .reschedule_timer(TaskKey::TickAutomations, Duration::ZERO)
            .await;
        // The file server sweep re-arms itself while handles, cookies or receipts remain,
        // and any durable pending SMB closes resume draining after restart.
        if context.vfs_handle.is_some() {
            handler
                .reschedule_timer(TaskKey::SweepNfsTombstones, Duration::ZERO)
                .await;
            handler
                .reschedule_timer(TaskKey::DrainVfsCloses, Duration::ZERO)
                .await;
        }
        // Query results due while the node was down expire once the sweep runs.
        handler
            .reschedule_timer(TaskKey::QueryResultExpiry, Duration::ZERO)
            .await;
        // Table collection needs query workers; a node without them never arms it.
        if context.query_handle.is_some() {
            handler
                .reschedule_timer(TaskKey::CollectTables, Duration::ZERO)
                .await;
        }
        if context.blob_handle.is_some() {
            let arm = ArmSweepOperation::new(TaskKey::SweepHiddenBlobs);
            if let Err(error) = drive(arm, &context).await {
                warn!(error = %error, "Failed to schedule hidden blob sweep");
            }
            let arm = ArmSweepOperation::new(TaskKey::DrainReclaimQueue);
            if let Err(error) = drive(arm, &context).await {
                warn!(error = %error, "Failed to schedule blob reclaim sweep");
            }
            handler
                .reschedule_timer(TaskKey::DrainCleanupQueue, Duration::ZERO)
                .await;
            // Wakes owed before a restart are delivered again; a run with none is cheap.
            handler
                .reschedule_timer(TaskKey::DeliverKeyWakes, Duration::ZERO)
                .await;
            // A run deletes its timer before the page it works on, so a crash in between
            // leaves an unfinished migration without one. A run with nothing left is cheap.
            handler
                .reschedule_timer(TaskKey::MigrateCompression, Duration::ZERO)
                .await;
            // The run computes every rule's next due time and re-arms itself.
            handler.arm_backend_imports().await;
            // Each pass re-arms itself; a node without distributed buckets finds no accounts.
            handler
                .reschedule_timer(TaskKey::MaintainRanges, Duration::ZERO)
                .await;
        }
        if refresh_holders {
            handler
                .reschedule_timer(TaskKey::RefreshBlobHolders, Duration::ZERO)
                .await;
        }
    }
}

#[doc(hidden)]
pub async fn drain_notification_outbox(context: Arc<DriverContext>) {
    OperationsTaskHandler::new(context, JobsRuntime::new())
        .run_trigger(TaskKey::DrainNotificationOutbox)
        .await;
}

async fn install_task_handler(
    context: Arc<DriverContext>,
    task_handle: TaskHandle,
    handler: OperationsTaskHandler,
    refresh_holders: bool,
) -> TaskQueues {
    let handler = Arc::new(handler);
    task_handle.set_inbound_handler(handler.clone()).await;
    // Prime the origin-side watch interest cache from any digests already in
    // local storage so matching works before the first reconcile.
    if let Some(net_handle) = context.net_handle.as_ref() {
        net_handle.replace_watch_interest(interest_table(&context).await);
    }
    TaskQueues {
        context,
        task_handle,
        handler,
        refresh_holders,
    }
}

/// Resumes an incomplete timer restoration from where it stopped until every persisted timer is
/// armed, so a durable retry on a later page does not stay dormant for the process lifetime.
fn spawn_timer_resume(
    context: &Arc<DriverContext>,
    task_handle: &TaskHandle,
    shutdown: &Shutdown,
    mut resume_after: Option<byteview::ByteView>,
) {
    let (context, task_handle) = (Arc::downgrade(context), task_handle.clone());
    let cancelled = shutdown.token();
    shutdown.spawn(async move {
        let mut wait = TIMER_RESUME_FIRST;
        loop {
            tokio::select! {
                _ = cancelled.cancelled() => return,
                _ = tokio::time::sleep(wait) => {}
            }
            let Some(context) = context.upgrade() else {
                return;
            };
            let storage = &context.storage_handle;
            match restore_task_timers(storage, &task_handle, resume_after.take()).await {
                Ok(()) => return,
                Err(stopped) => {
                    error!(error = %stopped.error, "Persisted task timers are still not restored");
                    resume_after = stopped.resume_after;
                    wait = wait.saturating_mul(2).min(TIMER_RESUME_MOST);
                }
            }
        }
    });
}

fn spawn_queue_rearm(context: &Arc<DriverContext>, task_handle: &TaskHandle, shutdown: &Shutdown) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    shutdown.spawn(durable_rearm_loop(
        Arc::downgrade(context),
        task_handle.clone(),
        shutdown.token(),
    ));
}

async fn durable_rearm_loop(
    context: Weak<DriverContext>,
    task_handle: TaskHandle,
    cancelled: CancellationToken,
) {
    let mut ticks = 0usize;
    loop {
        tokio::select! {
            _ = cancelled.cancelled() => return,
            _ = tokio::time::sleep(QUEUE_REARM_AFTER) => {}
        }
        let Some(context) = context.upgrade() else {
            return;
        };
        ticks = ticks.saturating_add(1);
        drive(RestoreDrainOperation::default(), &context).await.ok();
        let refresh = aruna_ops_data::s3::object::metadata_drain::RestoreRefreshTimer::new();
        if let Err(error) = drive(refresh, &context).await {
            warn!(?error, "Failed to scan reference metadata refresh jobs");
        }
        let restore = aruna_ops_data::connectors::reference_prune::RestorePruneOperation::new();
        if let Err(error) = drive(restore, &context).await {
            warn!(%error, "Failed to restore connector reference pruning");
        }
        restore_outbox_timer(&context).await;
        restore_publish_timer(&context, &task_handle).await;
        restore_sync_timers(&context, &task_handle).await;
        // Usage dirty markers are armed at startup and on every mutation; keep a slow backstop
        // instead of scanning `NODE_STATS_KEYSPACE` every 5 seconds.
        if ticks.is_multiple_of(USAGE_REARM_TICKS) {
            restore_usage_timer(&context.storage_handle, &task_handle).await;
        }
        restore_watch_interest(&context, &task_handle).await;
        restore_info_timer(&task_handle, aruna_core::heartbeat::INFO_PUBLISH_INTERVAL).await;
        restore_notification_outbox(&context, &task_handle, None).await;
        if let Err(error) = drive(ProjectionTimerOperation::new(), &context).await {
            warn!(%error, "Failed to scan metadata pending projection markers");
        }
        // Dead letters retry on a minute-scale backoff, so sweeping every rearm
        // tick would scan the keyspace far more often than it can yield work.
        if ticks.is_multiple_of(DEAD_LETTER_TICKS) {
            sweep_dead_letters(&context).await;
            restore_placement_timer(&context, &task_handle).await;
        }
        restore_materialization_timer(&context, &task_handle).await;
        restore_graph_prune(&context, &task_handle).await;
        restore_notification_prune(&context, &task_handle).await;
        arm_drain_timer(&context).await;
        arm_prune_timer(&context).await;
        restore_mirror_timer(&context).await;
        if let Err(error) = drive(
            aruna_ops_work::jobs::repository::link_queue::LinkTimerOperation::new(),
            &context,
        )
        .await
        {
            warn!(%error, "Failed to arm the repository link queue");
        }
    }
}

/// Arms the notification drain when outbox rows wait: within `shorten`, or else at the retry
/// delay unless a drain runs already.
async fn restore_notification_outbox(
    context: &DriverContext,
    task_handle: &TaskHandle,
    shorten: Option<Duration>,
) {
    let context = DriverContext {
        task_handle: Some(task_handle.clone()),
        ..context.clone()
    };
    let restore = match shorten {
        Some(after) => RestoreOutboxOperation::shorten(after),
        None => RestoreOutboxOperation::probe(),
    };
    match drive(restore, &context).await {
        Ok(true) if shorten.is_none() => {
            let key = TaskKey::DrainNotificationOutbox;
            let event = task_handle
                .schedule_idle_timer(key, DELIVERY_RETRY_AFTER)
                .await;
            if let TaskEvent::Error { message, .. } = event {
                warn!(message = %message, "Failed to restore notification outbox timer");
            }
        }
        Ok(_) => {}
        Err(error) => warn!(%error, "Failed to restore notification outbox timer"),
    }
}

/// The watch interest table of the stored digests; empty when they cannot be read.
async fn interest_table(
    context: &DriverContext,
) -> aruna_core::structs::execution::notification_watch::WatchInterestTable {
    drive(RebuildTableOperation::default(), context)
        .await
        .unwrap_or_else(|error| {
            warn!(%error, "Failed to scan watch interest digests");
            Default::default()
        })
}

/// Requests the watch interest publish when a dirty marker is left over.
async fn restore_watch_interest(context: &DriverContext, task_handle: &TaskHandle) {
    let context = DriverContext {
        task_handle: Some(task_handle.clone()),
        ..context.clone()
    };
    if let Err(error) = drive(InterestOperation::restore(), &context).await {
        warn!(%error, "Failed to restore watch interest publish timer");
    }
}

/// Arms the notification prune timer on the task handle the queues run on.
async fn restore_notification_prune(context: &DriverContext, task_handle: &TaskHandle) {
    let context = DriverContext {
        task_handle: Some(task_handle.clone()),
        ..context.clone()
    };
    let restore = RestorePruneOperation::new(unix_timestamp_millis());
    if let Err(error) = drive(restore, &context).await {
        warn!(%error, "Failed to restore notification prune timer");
    }
}

// Parked materialization jobs come back on their own backoff, so a node that hit
// the failure cap during a storm converges again without an operator or restart.
async fn sweep_dead_letters(context: &DriverContext) {
    if let Err(error) = drive(RequeueParkedOperation::new(), &context.bulk()).await {
        warn!(error = ?error, "Failed to requeue metadata materialization dead letters");
    }
}

async fn restore_materialization_timer(context: &DriverContext, task_handle: &TaskHandle) {
    match drive(NextTimerOperation::new(), &context.bulk()).await {
        Ok(None) => {}
        Ok(Some(after)) => {
            let effect = Effect::Task(TaskEffect::ResetTimer {
                key: TaskKey::DrainMaterializationQueue,
                after,
            });
            if let Event::Task(TaskEvent::Error { message, .. }) =
                task_handle.send_effect(effect).await
            {
                warn!(message = %message, "Failed to restore metadata materialization timer");
            }
        }
        Err(error) => warn!(error = ?error, "Failed to scan metadata materialization jobs"),
    }
}

/// Re-arms the sync mirror repair timer; a failure waits for the next rearm tick.
async fn restore_mirror_timer(context: &DriverContext) {
    if let Err(error) = drive(RestoreTimerOperation::new(), context).await {
        warn!(%error, "Failed to restore sync mirror repair timer");
    }
}

/// Arms the outbox drain for waiting records; a failure waits for the next rearm tick.
async fn restore_outbox_timer(context: &DriverContext) {
    if let Err(error) = drive(OutboxTimerOperation::new(), context).await {
        warn!(%error, "Failed to restore document sync outbox timer");
    }
}

/// Arms idle placements while this node owes a step of a transition. Whatever applied the change
/// of the realm config that asks for the step may have ended before it could arm them.
async fn restore_placement_timer(context: &DriverContext, task_handle: &TaskHandle) {
    let Some(net_handle) = &context.net_handle else {
        return;
    };
    let (realm_id, node_id) = (*net_handle.realm_id(), net_handle.node_id());
    let config = drive(GetConfigOperation::new(realm_id), context).await;
    if config.is_ok_and(|config| owes_transition(&config, node_id, unix_timestamp_millis())) {
        let key = TaskKey::SyncPlacements { realm_id, node_id };
        let idle = task_handle.schedule_idle_timer(key.clone(), Duration::ZERO);
        let mut armed = Event::Task(idle.await);
        // The end of a grace time may be armed far ahead and must not hide the step.
        if let Event::Task(TaskEvent::TimerScheduled { after, .. }) = &armed
            && *after > PLACEMENT_RETRY_AFTER
        {
            let after = PLACEMENT_RETRY_AFTER;
            let arm = TaskEffect::ShortenTimer { key, after };
            armed = change_timer(&context.storage_handle, Some(task_handle), arm, false).await;
        }
        if let Event::Task(TaskEvent::Error { message, .. }) = armed {
            warn!(message = %message, "Failed to arm the shard placements");
        }
    }
}

/// Arms the node-info heartbeat to fire within `after`. `ShortenTimer` (never `ResetTimer`) so
/// the durable-queue re-arm loop cannot push the deadline forward past the handler's own re-arm.
async fn restore_info_timer(task_handle: &TaskHandle, after: Duration) {
    let effect = Effect::Task(TaskEffect::ShortenTimer {
        key: TaskKey::PublishNodeInfo,
        after,
    });
    if let Event::Task(TaskEvent::Error { message, .. }) = task_handle.send_effect(effect).await {
        warn!(message = %message, "Failed to arm node info heartbeat timer");
    }
}

/// Arms the registration timer at startup without postponing a restored due time. The due
/// time is persisted, so repeated restarts do not keep moving the first publication.
async fn restore_registration_timer(
    storage: &aruna_storage::storage::handle::StorageHandle,
    task_handle: &TaskHandle,
) {
    let effect = TaskEffect::ShortenTimer {
        key: TaskKey::PublishRegistration,
        after: aruna_core::federation::PUBLISH_INTERVAL,
    };
    // A stored renewal, which may be due earlier, wins: restoration arms it, also when it
    // resumes after this runs.
    if let Event::Task(TaskEvent::Error { message, .. }) =
        arm_unless_stored(storage, task_handle, effect).await
    {
        warn!(message = %message, "Failed to arm registry publication timer");
    }
}

/// Re-arms the debounced publish task when dirty markers survived a restart.
async fn restore_usage_timer(
    storage: &aruna_storage::storage::handle::StorageHandle,
    task_handle: &TaskHandle,
) {
    let has_markers = match storage
        .send_storage_effect(aruna_core::effects::StorageEffect::Iter {
            key_space: aruna_core::keyspaces::NODE_STATS_KEYSPACE,
            prefix: Some(Key::from(
                aruna_core::structs::storage::usage::DIRTY_PREFIX.to_vec(),
            )),
            start: None,
            limit: 1,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => !values.is_empty(),
        Event::Storage(StorageEvent::Error { error }) => {
            warn!(error = %error, "Failed to scan node usage dirty markers");
            return;
        }
        other => {
            warn!(
                event = other.label(),
                "Unexpected event while scanning node usage dirty markers"
            );
            return;
        }
    };
    if has_markers
        && let Event::Task(TaskEvent::Error { message, .. }) = task_handle
            .send_effect(aruna_ops_data::s3::usage::schedule_snapshot_publish())
            .await
    {
        warn!(message = %message, "Failed to restore node usage publish timer");
    }
}

async fn arm_drain_timer(context: &DriverContext) {
    let timer = DrainTimerOperation::new(unix_timestamp_millis());
    if let Err(error) = drive(timer, context).await {
        warn!(error = %error, "Failed to restore job drain timer");
    }
}

async fn arm_prune_timer(context: &DriverContext) {
    let timer = PruneTimerOperation::new(unix_timestamp_millis());
    if let Err(error) = drive(timer, context).await {
        warn!(error = %error, "Failed to restore job prune timer");
    }
    if let Err(error) = drive(ArmFamiliesOperation::new(), context).await {
        warn!(error = %error, "Failed to restore the family prune timer");
    }
}

/// Arms the first realm config catch-up pass of this start.
async fn arm_catch_up(task_handle: &TaskHandle) {
    if let Event::Task(TaskEvent::Error { message, .. }) =
        task_handle.send_effect(catch_up_timer()).await
    {
        warn!(message = %message, "Failed to arm the realm config catch-up");
    }
}

#[cfg(test)]
mod stop_tests {
    use super::*;
    use aruna_storage::storage::worker::FjallStorage;
    use aruna_storage::task_timers::persist_task_effect;
    use tempfile::tempdir;

    async fn restore_queues() -> (tempfile::TempDir, TaskHandle, TaskQueues, Shutdown) {
        let temp_dir = tempdir().expect("temp dir");
        let storage = FjallStorage::open(temp_dir.path().to_str().expect("temp path"))
            .expect("storage opens");
        let task_handle = TaskHandle::new();
        let context = Arc::new(DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: Some(task_handle.clone()),
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
        let queues = install_task_queues(
            context,
            task_handle.clone(),
            JobsRuntime::new_paused(),
            RoCrateLimits::default(),
        )
        .await;
        (temp_dir, task_handle, queues, Shutdown::new())
    }

    /// Probes the wake the scheduler holds for the registry renewal: its holding admission and
    /// the time left, without moving it, since the probe asks for a later deadline.
    async fn held_renewal(task_handle: &TaskHandle) -> (Option<u64>, Duration) {
        let probe = aruna_core::federation::PUBLISH_INTERVAL * 2;
        let key = TaskKey::PublishRegistration;
        let (event, holder) = task_handle.shorten_owned(key, probe, 1).await;
        let Event::Task(TaskEvent::TimerScheduled { after, .. }) = event else {
            panic!("the probe is answered");
        };
        (holder, after)
    }

    // The start arms the node info heartbeat at once, so the document seeded as owed is published
    // without waiting an interval; the periodic rearm never pushes that deadline back.
    #[tokio::test(start_paused = true)]
    async fn info_published_promptly() {
        use aruna_core::heartbeat::INFO_PUBLISH_INTERVAL;
        use aruna_runner::testing::RecordingTaskHandler;
        let task_handle = TaskHandle::new();
        let (seen_tx, mut seen_rx) = tokio::sync::mpsc::channel(1);
        let handler = Arc::new(RecordingTaskHandler { seen: seen_tx });
        task_handle.set_inbound_handler(handler).await;
        let started = tokio::time::Instant::now();
        restore_info_timer(&task_handle, Duration::ZERO).await;
        restore_info_timer(&task_handle, INFO_PUBLISH_INTERVAL).await;
        assert_eq!(seen_rx.recv().await, Some(TaskKey::PublishNodeInfo));
        let waited = started.elapsed();
        assert!(waited < INFO_PUBLISH_INTERVAL, "fired after {waited:?}");
    }

    // A change of the realm config that woke nobody asks this node for its barrier. The loop arms
    // the placements for it, unless they run or come soon, and no longer once it is reported.
    #[tokio::test]
    async fn missed_transition_starts() {
        use aruna_core::structs::identity::realm::RealmConfigDocument;
        use aruna_core::structs::placement::transition::{
            BucketBarrier, BucketPlan, PlacementTransition, TransitionLimits, TransitionPlan,
        };
        use aruna_ops_identity::sync::shard_placement::schedule_placement_deadline;
        use aruna_runner::testing::{RecordingTaskHandler, local_net, test_context, write_entries};
        let storage = aruna_storage::storage::memory::MemoryStorage::open();
        let net = aruna_p2p::NetHandle::new(local_net(), storage.clone());
        let net = net.await.expect("the net opens");
        let (realm_id, node_id) = (*net.realm_id(), net.node_id());
        let context = DriverContext {
            net_handle: Some(net.clone()),
            ..test_context(storage.clone())
        };
        let task_handle = TaskHandle::new();
        let (seen_tx, mut seen_rx) = tokio::sync::mpsc::channel(1);
        // The first run of the placements lasts until this is taken out.
        let held = TaskKey::PublishNodeInfo;
        seen_tx.send(held.clone()).await.expect("the channel opens");
        let handler = Arc::new(RecordingTaskHandler { seen: seen_tx });
        task_handle.set_inbound_handler(handler).await;

        let mut transition = PlacementTransition::new(TransitionPlan {
            transition_id: ulid::Ulid::from_parts(1, 1),
            strategy_id: ulid::Ulid::from_parts(1, 2),
            buckets: vec![BucketPlan {
                bucket: 3,
                old_holders: vec![node_id],
                target_holders: vec![iroh::SecretKey::from_bytes(&[2; 32]).public()],
                predecessor_epoch: 1,
            }],
            target_map_epoch: 2,
            limits: TransitionLimits::default(),
            created_by: node_id,
            created_at_ms: 1,
        });
        let actor = aruna_core::structs::identity::auth::Actor {
            node_id,
            user_id: aruna_core::user::id::UserId::nil(realm_id),
            realm_id,
        };
        let target = aruna_core::document::DocumentTarget::RealmConfig { realm_id };
        let placements = TaskKey::SyncPlacements { realm_id, node_id };
        for (reported, expected) in [(false, placements.clone()), (true, held.clone())] {
            if reported {
                transition.barriers.push(BucketBarrier {
                    bucket: 3,
                    reported_by: node_id,
                    frontier: Vec::new(),
                });
            }
            let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
            config.placement_transitions = vec![transition.clone()];
            let value = config.to_bytes(&actor).expect("the config encodes").into();
            let row = (target.storage_keyspace(), target.storage_key(), value);
            write_entries(&storage, vec![row]).await;
            restore_placement_timer(&context, &task_handle).await;
            if !reported {
                let holder = async |after| {
                    let (_, plan) = task_handle.plan_shorten(placements.clone(), after, 1).await;
                    plan.expect("the scheduler answers").holder
                };
                restore_placement_timer(&context, &task_handle).await;
                assert_eq!(holder(Duration::ZERO).await, Some(1), "no run follows");
                let hour = Duration::from_secs(3600);
                let grace = schedule_placement_deadline(realm_id, node_id, hour);
                task_handle.send_effect(grace).await;
                restore_placement_timer(&context, &task_handle).await;
                assert_ne!(
                    holder(PLACEMENT_RETRY_AFTER).await,
                    Some(1),
                    "a run comes soon"
                );
                assert_eq!(seen_rx.recv().await, Some(held.clone()));
            }
            restore_info_timer(&task_handle, Duration::from_millis(50)).await;
            assert_eq!(seen_rx.recv().await, Some(expected));
            if !reported {
                assert_eq!(seen_rx.recv().await, Some(TaskKey::PublishNodeInfo));
            }
        }
        net.shutdown().await;
    }

    // A stored renewal that restoration has not armed yet keeps its due time: it is armed at once
    // with the admission that owns its row, and only a node without one gets the default.
    #[tokio::test]
    async fn stored_renewal_wins() {
        use aruna_core::federation::PUBLISH_INTERVAL;
        use aruna_storage::task_timers::read_timer;

        let temp_dir = tempdir().expect("temp dir");
        let storage = FjallStorage::open(temp_dir.path().to_str().expect("temp path"))
            .expect("storage opens");
        let task_handle = TaskHandle::new();
        let key = TaskKey::PublishRegistration;
        let stored = TaskEffect::ResetTimer {
            key: key.clone(),
            after: Duration::from_secs(60),
        };
        persist_task_effect(&storage, &stored)
            .await
            .expect("timer persists");
        let before = read_timer(&storage, &key).await.expect("reads");

        restore_registration_timer(&storage, &task_handle).await;
        assert_eq!(read_timer(&storage, &key).await.expect("reads"), before);
        let (holder, after) = held_renewal(&task_handle).await;
        assert_eq!(holder, before.map(|row| row.admission));
        assert!(
            after <= Duration::from_secs(60),
            "the stored due time is armed"
        );

        let fresh_dir = tempdir().expect("temp dir");
        let fresh = FjallStorage::open(fresh_dir.path().to_str().expect("temp path"))
            .expect("storage opens");
        restore_registration_timer(&fresh, &TaskHandle::new()).await;
        let armed = read_timer(&fresh, &key).await.expect("reads").expect("row");
        let limit = aruna_clock::unix_timestamp_millis() + PUBLISH_INTERVAL.as_millis() as u64;
        assert!(armed.due_unix_millis <= limit);
    }

    // A renewal row that cannot be read stays for restoration while the default runs from memory,
    // so the node still renews.
    #[tokio::test]
    async fn unread_renewal_live() {
        use aruna_core::effects::StorageEffect;
        use aruna_core::keyspaces::TASK_TIMER_KEYSPACE;
        use aruna_storage::task_timers::read_timer;

        let temp_dir = tempdir().expect("temp dir");
        let storage = FjallStorage::open(temp_dir.path().to_str().expect("temp path"))
            .expect("storage opens");
        let key = TaskKey::PublishRegistration;
        let stored = TaskEffect::ResetTimer {
            key: key.clone(),
            after: Duration::from_secs(60),
        };
        persist_task_effect(&storage, &stored)
            .await
            .expect("timer persists");
        let before = read_timer(&storage, &key).await.expect("reads");
        let reads_timers = |effect: &StorageEffect| match effect {
            StorageEffect::Read { key_space, .. } => *key_space == TASK_TIMER_KEYSPACE,
            _ => false,
        };
        let unreadable = aruna_test_harness::metadata::refusing_when(storage.clone(), reads_timers);
        let task_handle = TaskHandle::new();

        restore_registration_timer(&unreadable, &task_handle).await;
        let (holder, after) = held_renewal(&task_handle).await;
        assert_ne!(holder, Some(1), "the default runs from memory");
        assert!(after <= aruna_core::federation::PUBLISH_INTERVAL);
        assert_eq!(read_timer(&storage, &key).await.expect("reads"), before);
    }

    // A stop accepted before restoration admits no restore unit.
    #[tokio::test]
    async fn cancel_skips_restore() {
        let (temp, task_handle, queues, shutdown) = restore_queues().await;
        persist_task_effect(
            &queues.context.storage_handle,
            &TaskEffect::ResetTimer {
                key: TaskKey::RefreshBlobHolders,
                after: Duration::from_secs(7200),
            },
        )
        .await
        .expect("timer persists");
        let stop = CancellationToken::new();
        stop.cancel();

        queues.start_until_stopped(&shutdown, &stop, || false).await;

        let TaskEvent::TimerScheduled { after, .. } = task_handle
            .schedule_idle_timer(TaskKey::RefreshBlobHolders, Duration::from_secs(3600))
            .await
        else {
            panic!("expected timer schedule event");
        };
        assert_eq!(
            after,
            Duration::from_secs(3600),
            "a cancelled restore must not restore the persisted timer"
        );
        drop(temp);
    }

    // A stop observed after the first unit finishes the current unit and skips
    // the next one instead of racing and dropping it mid-flight.
    #[tokio::test]
    async fn stop_between_restores() {
        let (temp, task_handle, queues, shutdown) = restore_queues().await;
        persist_task_effect(
            &queues.context.storage_handle,
            &TaskEffect::ResetTimer {
                key: TaskKey::RefreshBlobHolders,
                after: Duration::from_secs(7200),
            },
        )
        .await
        .expect("timer persists");
        let checks = std::cell::Cell::new(0u32);
        // The re-arm loop is not part of this unit sequence; stop it up front
        // so only `start_until_stopped` can restore the timer.
        shutdown.trigger();

        queues
            .start_until_stopped(&shutdown, &CancellationToken::new(), || {
                checks.set(checks.get() + 1);
                checks.get() > 1
            })
            .await;

        assert!(checks.get() >= 2, "each unit boundary must be checked");
        let TaskEvent::TimerScheduled { after, .. } = task_handle
            .schedule_idle_timer(TaskKey::RefreshBlobHolders, Duration::from_secs(3600))
            .await
        else {
            panic!("expected timer schedule event");
        };
        assert_eq!(
            after,
            Duration::from_secs(3600),
            "the later restore unit must not run after the stop"
        );
        drop(temp);
    }
}
