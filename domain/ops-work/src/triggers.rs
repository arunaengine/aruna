//! Names the operation that answers a timer key or a peer request frame. The trigger shells ask
//! this table first; a key or frame it does not name stays with the shell's unconverted code.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fmt::Display;
use std::time::Duration;

use aruna_core::alpn::Alpn;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::ShardTransportMessage;
use aruna_core::federation::PUBLISH_INTERVAL;
use aruna_core::git::GitNode;
use aruna_core::heartbeat::INFO_PUBLISH_INTERVAL;
use aruna_core::id::NodeId;
use aruna_core::jobs::JobRequest;
use aruna_core::metadata::protocol::MetadataTransportMessage;
use aruna_core::native_reference::{
    NativeReferenceReject, NativeReferenceRequest, NativeReferenceResponse,
};
use aruna_core::operation::{AfterConflict, HoldScope, Operation, TransactionMode};
use aruna_core::repository::remote::NodeScope;
use aruna_core::structs::execution::notification::NotificationTransportMessage;
use aruna_core::structs::execution::notification_watch::WATCH_PUBLISH_DEBOUNCE;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::task::TaskKey;
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use thiserror::Error;
use tracing::{debug, warn};

pub use aruna_ops_data::timer::{
    TIMER_RETRY_AFTER, TimerFailure, TimerHandoff, TimerInput, TimerMemory, TimerNeeds, TimerPlan,
    keeps_earlier, timer_needs,
};

/// A timer operation decides when its timer runs again and what it keeps until then.
pub trait TimerRun: Operation + Sized {
    /// The plan of the next run; a failure runs the timer again after its delay, keeping its
    /// memory as it was.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure>;
}

/// A timer run that only plans the next run, for a node that lacks what the timer needs.
#[derive(Clone, Debug, PartialEq)]
pub struct WaitOperation {
    plan: TimerPlan,
}

impl WaitOperation {
    pub fn after(after: Option<Duration>) -> Self {
        let plan = TimerPlan::from(after);
        Self { plan }
    }
}

impl Operation for WaitOperation {
    type Output = TimerPlan;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<TimerPlan>, IoError> {
        Ok(Next::Done(self.plan.clone()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<TimerPlan>, IoError> {
        Err(IoError::Unexpected {
            expected: "no call",
            got: result.label(),
        })
    }
}

use crate::automations::matcher::MatchCursor;
use crate::automations::runner::{AutomationTickOperation, TICK_BUSY, TICK_IDLE};
use crate::automations::upkeep::{UPKEEP_INTERVAL, UpkeepTimerOperation};
use crate::federation::registration::RenewalTimerOperation;
use crate::jobs::backend_import::schedule::RunDueOperation;
use crate::jobs::drain::{DrainJobsOperation, JobClassBudget};
use crate::jobs::lifecycle::outbox::OUTBOX_RETRY_AFTER;
use crate::jobs::lifecycle::outbox::timers::FamilyTimerOperation;
use crate::jobs::lifecycle::updates::{SETTLE_RETRY_AFTER, SettleTerminalsOperation};
use crate::jobs::lifecycle::witness::{WITNESS_RETRY_AFTER, WitnessDrainOperation};
use crate::jobs::node_inputs::witness_node;
use crate::jobs::protocol::{JobAnswer, JobRequestOperation};
use crate::jobs::records::prune::pass::PruneFamiliesOperation;
use crate::jobs::remote_key::{DeliverWakesOperation, Delivery, WAKE_RETRY};
use crate::jobs::repository::link_queue::LinkRunOperation;
use crate::jobs::{DRAIN_RETRY_AFTER, JOB_PRUNE_PAGE, PRUNE_POLL_AFTER, PRUNE_RETRY_AFTER};
use crate::node::applied_drain::AppliedDrainOperation;
use crate::node::catch_up::{CATCH_UP_REFRESH, CatchUpOperation, next_pass};
use crate::node::folder_timer::FolderTimerOperation;
use crate::node::heartbeat::ReceiveHeartbeatOperation;
use crate::node::info_timer::InfoTimerOperation;
use crate::node::outbox::rotation_run::RotationRunOperation;
use crate::node::peer_metadata::{MetadataNode, MetadataPeerOperation};
use crate::node::placement_timer::PlacementTimerOperation;
use crate::node::presence_timer::PresenceTimerOperation;
use crate::node::range_timer::RangeTimerOperation;
use crate::notifications::deliver::{DeliverBatchOperation, DeliverInput};
use crate::notifications::holder::HolderRead;
use crate::notifications::outbox::{DELIVERY_RETRY_AFTER, DrainOutboxOperation};
use crate::notifications::prune::{
    NOTIFICATION_RETRY_AFTER, PRUNE_PAGE_SIZE, PruneNotificationsOperation,
};
use crate::notifications::serve::{InboxRequest, ServeInboxOperation, WatchEventsOperation};
use crate::notifications::watch::drain::WatchDrainOperation;
use crate::notifications::watch::interest::PublishInterestOperation;
use crate::notifications::watch::remove::RemoveWatchOperation;
use crate::plugins::work::PruneKeepingWork;
use crate::workflows::runs::prune::{
    PRUNE_INTERVAL, PRUNE_RETRY as WORKFLOW_PRUNE_RETRY, PruneRunsOperation,
};
use aruna_ops_data::blob::cleanup_timer::CleanupTimerOperation;
use aruna_ops_data::blob::hidden::{
    HIDDEN_SWEEP_AFTER, HIDDEN_SWEEP_RETRY, ProcessHiddenOperation,
};
use aruna_ops_data::blob::holders::HoldersTimerOperation;
use aruna_ops_data::blob::migration::drain::ProcessMigrationsOperation;
use aruna_ops_data::blob::reclaim_sweep::{RECLAIM_SWEEP_RETRY, ReclaimTimerOperation};
use aruna_ops_data::connectors::reference_prune::{PRUNE_RETRY, PruneReferencesOperation};
use aruna_ops_data::device::publish_queue::DrainOutcome;
use aruna_ops_data::device::sync::outbox::{
    UPLOAD_CONTINUE_AFTER, UPLOAD_DEFER_AFTER, drain_sync_outbox,
};
use aruna_ops_data::git::capture_drain::{CAPTURE_RETRY_AFTER, CaptureDrainOperation};
use aruna_ops_data::metadata::device::drain::{
    DrainPublishOperation, PUBLISH_CONTINUE_AFTER, PUBLISH_DEFER_AFTER, drain_publish_queue,
};
use aruna_ops_data::metadata::materialization_queue::MATERIALIZATION_RETRY_AFTER;
use aruna_ops_data::metadata::projection::{PROJECTION_RETRY_AFTER, ProjectionRunOperation};
use aruna_ops_data::metadata::prune_queue::GRAPH_RETRY_AFTER;
use aruna_ops_data::metadata::queue_timer::{MaterializationRunOperation, PruneRunOperation};
use aruna_ops_data::metadata::serve::ServedReply;
use aruna_ops_data::replication::drain_timer::ReplicationTimerOperation;
use aruna_ops_data::replication::mirror_repair::REPAIR_RETRY_AFTER;
use aruna_ops_data::replication::mirror_repair::drain::DrainRepairsOperation;
use aruna_ops_data::s3::bucket::audit_retry::AuditTimerOperation;
use aruna_ops_data::s3::object::metadata::REFRESH_RETRY_AFTER;
use aruna_ops_data::s3::object::metadata_drain::DrainRefreshOperation;
use aruna_ops_data::s3::usage::SNAPSHOT_PUBLISH_DEBOUNCE;
use aruna_ops_data::staging::native_source::{NativeAnswer, NativeAnswerOperation};
use aruna_ops_data::transfer::result_expiry::{EXPIRY_INTERVAL, ExpireResultsOperation};
use aruna_ops_data::transfer::sharding::maintain_retry;
use aruna_ops_data::transfer::table_sweep::{SWEEP_INTERVAL, SWEEP_RETRY, SweepTablesOperation};
use aruna_ops_data::usage_publish::PublishUsageOperation;
use aruna_ops_data::vfs::closes::{CLOSE_RETRY_MAX, DrainClosesOperation};
use aruna_ops_data::vfs::recovery::{TOMBSTONE_SWEEP_AFTER, TOMBSTONE_SWEEP_RETRY};
use aruna_ops_data::vfs::retry::SweepVfsOperation;
use aruna_ops_identity::shard::incoming::{ManifestAnswer, ServeManifestOperation};

/// The operation of one timer run. Its output is when the timer runs again and what it keeps;
/// the shell persists and arms that timer and stores the memory.
#[derive(Clone, Debug, PartialEq)]
pub enum TimerOperation {
    DrainNotificationOutbox(DrainOutboxOperation),
    PruneNotifications(PruneNotificationsOperation),
    PublishWatchInterest(PublishInterestOperation),
    DrainWatchEvents(WatchDrainOperation),
    DrainAppliedSync(AppliedDrainOperation),
    SyncPlacements(PlacementTimerOperation),
    RealmPresence(PresenceTimerOperation),
    MigrateCompression(ProcessMigrationsOperation),
    SweepHiddenBlobs(ProcessHiddenOperation),
    SweepNfsTombstones(SweepVfsOperation),
    DrainVfsCloses(DrainClosesOperation),
    RunAppletUpkeep(UpkeepTimerOperation),
    PruneWorkflowRuns(PruneRunsOperation),
    TickAutomations(AutomationTickOperation),
    PruneConnectorReferences(PruneReferencesOperation),
    DeliverKeyWakes(DeliverWakesOperation),
    DrainCleanupQueue(CleanupTimerOperation),
    DrainRefreshQueue(DrainRefreshOperation),
    DrainCaptures(CaptureDrainOperation),
    SettleJobTerminals(SettleTerminalsOperation),
    PruneJobs(PruneKeepingWork),
    PruneFamilies(PruneFamiliesOperation),
    ConfigCatchUp(CatchUpOperation),
    DrainMirrorRepair(DrainRepairsOperation),
    PublishUsageSnapshots(PublishUsageOperation),
    PublishNodeInfo(InfoTimerOperation),
    DrainProjectionQueue(ProjectionRunOperation),
    DrainReplicationQueue(ReplicationTimerOperation),
    DrainMaterializationQueue(MaterializationRunOperation),
    DrainPruneQueue(PruneRunOperation),
    DrainFamilyOutbox(FamilyTimerOperation),
    DrainWitnessQueue(WitnessDrainOperation),
    RunBackendImports(RunDueOperation),
    MaintainRanges(RangeTimerOperation),
    PublishRegistration(RenewalTimerOperation),
    DrainLinkQueue(LinkRunOperation),
    RecordAudit(AuditTimerOperation),
    DrainSyncOutbox(RotationRunOperation),
    RefreshBlobHolders(HoldersTimerOperation),
    DrainUploadOutbox(aruna_ops_data::device::sync::outbox::DrainOutboxOperation),
    DrainDeviceIntake(DrainPublishOperation),
    ReconcileSyncedFolders(FolderTimerOperation),
    DrainReclaimQueue(ReclaimTimerOperation),
    DrainJobQueue(DrainJobsOperation),
    QueryResultExpiry(ExpireResultsOperation),
    CollectTables(SweepTablesOperation),
    /// A timer this node cannot run yet, which only plans its next run.
    Wait(WaitOperation),
}

/// The operation that runs when `key` fires, or `None` while the key is not converted.
pub fn timer_operation(key: &TaskKey, input: &TimerInput) -> Option<TimerOperation> {
    match key {
        TaskKey::DrainNotificationOutbox => Some(TimerOperation::DrainNotificationOutbox(
            DrainOutboxOperation::new(input.local_node, input.now_ms),
        )),
        TaskKey::PruneNotifications => Some(TimerOperation::PruneNotifications(
            PruneNotificationsOperation::new(input.now_ms, PRUNE_PAGE_SIZE),
        )),
        TaskKey::PublishWatchInterest => Some(TimerOperation::PublishWatchInterest(
            PublishInterestOperation::new(input.local_node),
        )),
        TaskKey::DrainWatchEvents => {
            Some(TimerOperation::DrainWatchEvents(WatchDrainOperation::new()))
        }
        TaskKey::DrainAppliedSync => Some(TimerOperation::DrainAppliedSync(
            AppliedDrainOperation::new(),
        )),
        TaskKey::SyncPlacements { realm_id, node_id } => Some(TimerOperation::SyncPlacements(
            PlacementTimerOperation::new(*realm_id, *node_id, input),
        )),
        TaskKey::RealmPresence { realm_id, node_id } => Some(TimerOperation::RealmPresence(
            PresenceTimerOperation::new(*realm_id, *node_id),
        )),
        TaskKey::MigrateCompression => {
            let after = input.memory.cursor.clone().map(Key::from);
            let routing = input.routing.clone();
            let run = ProcessMigrationsOperation::new(routing, input.serving, after);
            Some(TimerOperation::MigrateCompression(run))
        }
        TaskKey::SweepHiddenBlobs => Some(TimerOperation::SweepHiddenBlobs(
            ProcessHiddenOperation::new(input.now_ms),
        )),
        TaskKey::SweepNfsTombstones => {
            let sweep = SweepVfsOperation::new(
                input.now_ms,
                input.memory.cursor.clone(),
                input.serving,
                input.routing.clone(),
            )
            .with_retention(input.tombstone_retention_ms, input.stage_retention_ms);
            Some(TimerOperation::SweepNfsTombstones(sweep))
        }
        TaskKey::DrainVfsCloses => Some(TimerOperation::DrainVfsCloses(DrainClosesOperation::all(
            input.now_ms,
            input.memory.cursor.clone().map(Key::from),
            (input.memory.due_ms > 0).then_some(input.memory.due_ms),
            input.serving,
            input.routing.clone(),
        ))),
        TaskKey::RunAppletUpkeep => Some(match input.serving {
            Some(serving) => {
                TimerOperation::RunAppletUpkeep(UpkeepTimerOperation::new(serving, input.now_ms))
            }
            None => TimerOperation::Wait(WaitOperation::after(Some(UPKEEP_INTERVAL))),
        }),
        TaskKey::PruneWorkflowRuns => Some(TimerOperation::PruneWorkflowRuns(
            PruneRunsOperation::new(input.now_ms).with_cursors(
                input.memory.cursor.clone().map(Key::from),
                input.memory.cache_cursor.clone().map(Key::from),
            ),
        )),
        TaskKey::TickAutomations => Some(match input.serving {
            Some(serving) => {
                let cursor = match (
                    input.memory.cursor.clone(),
                    input.memory.cache_cursor.clone(),
                ) {
                    (Some(after), Some(end_key)) => Some(MatchCursor { after, end_key }),
                    _ => None,
                };
                TimerOperation::TickAutomations(
                    AutomationTickOperation::new(serving, input.disabled_features.clone())
                        .with_cursor(cursor),
                )
            }
            None => TimerOperation::Wait(WaitOperation::after(Some(TICK_IDLE))),
        }),
        TaskKey::PruneConnectorReferences => Some(TimerOperation::PruneConnectorReferences(
            PruneReferencesOperation::new(),
        )),
        TaskKey::DeliverKeyWakes => {
            let start = input.memory.cursor.clone().map(Key::from);
            let deliver = DeliverWakesOperation::new(start, input.serving);
            Some(TimerOperation::DeliverKeyWakes(deliver))
        }
        TaskKey::DrainCleanupQueue => Some(TimerOperation::DrainCleanupQueue(
            CleanupTimerOperation::new(input),
        )),
        TaskKey::DrainRefreshQueue => Some(TimerOperation::DrainRefreshQueue(
            DrainRefreshOperation::new(),
        )),
        TaskKey::DrainCaptures => {
            let ids = input.serving;
            let routing = input.routing.clone();
            let node = GitNode { ids, routing };
            Some(TimerOperation::DrainCaptures(CaptureDrainOperation::new(
                node,
            )))
        }
        TaskKey::SettleJobTerminals => Some(TimerOperation::SettleJobTerminals(
            SettleTerminalsOperation::new(input.serving, input.now_ms),
        )),
        TaskKey::PruneJobs => Some(TimerOperation::PruneJobs(PruneKeepingWork::new(
            JOB_PRUNE_PAGE,
        ))),
        TaskKey::PruneFamilies => Some(TimerOperation::PruneFamilies(PruneFamiliesOperation::new(
            input.serving,
        ))),
        TaskKey::ConfigCatchUp => Some(match input.serving {
            Some((local, realm_id)) => {
                TimerOperation::ConfigCatchUp(CatchUpOperation::new(local, realm_id))
            }
            None => TimerOperation::Wait(WaitOperation::after(Some(CATCH_UP_REFRESH))),
        }),
        TaskKey::DrainMirrorRepair => Some(match input.local_node {
            Some(node_id) => TimerOperation::DrainMirrorRepair(DrainRepairsOperation::new(node_id)),
            None => TimerOperation::Wait(WaitOperation::after(Some(REPAIR_RETRY_AFTER))),
        }),
        TaskKey::PublishUsageSnapshots => Some(match input.serving {
            Some((node_id, realm_id)) => {
                let keys = (node_id, realm_id);
                let publish = PublishUsageOperation::new(keys, Some(realm_id), false, true);
                TimerOperation::PublishUsageSnapshots(publish)
            }
            None => TimerOperation::Wait(WaitOperation::after(None)),
        }),
        TaskKey::PublishNodeInfo => Some(match input.serving {
            Some((node_id, realm_id)) => {
                let heartbeat = InfoTimerOperation::new(node_id, realm_id, input);
                TimerOperation::PublishNodeInfo(heartbeat)
            }
            None => TimerOperation::Wait(WaitOperation::after(Some(INFO_PUBLISH_INTERVAL))),
        }),
        TaskKey::DrainProjectionQueue => Some(TimerOperation::DrainProjectionQueue(
            ProjectionRunOperation::new(input.local_node),
        )),
        TaskKey::DrainReplicationQueue => Some(TimerOperation::DrainReplicationQueue(
            ReplicationTimerOperation::new(input),
        )),
        TaskKey::DrainMaterializationQueue => Some(TimerOperation::DrainMaterializationQueue(
            MaterializationRunOperation::new(input),
        )),
        TaskKey::DrainPruneQueue => Some(TimerOperation::DrainPruneQueue(PruneRunOperation::new(
            input,
        ))),
        TaskKey::DrainFamilyOutbox => Some(match input.serving {
            Some((node_id, realm_id)) => {
                TimerOperation::DrainFamilyOutbox(FamilyTimerOperation::new(realm_id, node_id))
            }
            None => TimerOperation::Wait(WaitOperation::after(None)),
        }),
        TaskKey::DrainWitnessQueue => {
            let (fresh, limits) = (input.heartbeats.clone(), input.limits.clone());
            let node = witness_node(input.serving, fresh, limits);
            let drain = WitnessDrainOperation::new(node, input.now_ms);
            Some(TimerOperation::DrainWitnessQueue(drain))
        }
        TaskKey::RunBackendImports => Some(match input.serving {
            Some((node_id, _)) => {
                let retention_ms = input.rocrate_limits.artifact_retention_ms;
                let now_ms = input.now_ms;
                let run = RunDueOperation::new(node_id, retention_ms, now_ms, input.serving);
                TimerOperation::RunBackendImports(run)
            }
            None => TimerOperation::Wait(WaitOperation::after(None)),
        }),
        // The net adapter signs with the node's key, so no key enters this input.
        TaskKey::QueryResultExpiry => Some(match input.serving {
            Some((node_id, realm_id)) => {
                let cursor = input.memory.cursor.clone();
                let expire = ExpireResultsOperation::new(input.now_ms, (realm_id, node_id), cursor);
                TimerOperation::QueryResultExpiry(expire)
            }
            None => TimerOperation::Wait(WaitOperation::after(Some(EXPIRY_INTERVAL))),
        }),
        TaskKey::CollectTables => Some(match input.serving {
            Some((node_id, realm_id)) => {
                let cursor = input.memory.cursor.clone();
                let sweep = SweepTablesOperation::new((realm_id, node_id), cursor);
                TimerOperation::CollectTables(sweep)
            }
            None => TimerOperation::Wait(WaitOperation::after(Some(SWEEP_INTERVAL))),
        }),
        TaskKey::PublishRegistration => Some(match input.serving {
            Some((node_id, realm_id)) => {
                let renewal = RenewalTimerOperation::new(realm_id, node_id);
                TimerOperation::PublishRegistration(renewal)
            }
            None => TimerOperation::Wait(WaitOperation::after(Some(PUBLISH_INTERVAL))),
        }),
        // The connector opens stored tokens through the net adapter, so no key enters this scope.
        TaskKey::DrainLinkQueue => {
            let scope = NodeScope {
                node: input.serving,
                has_blob: input.has_blob,
                has_tasks: input.has_tasks,
            };
            let drain = LinkRunOperation::new(scope);
            Some(TimerOperation::DrainLinkQueue(drain))
        }
        TaskKey::DrainSyncOutbox => Some(TimerOperation::DrainSyncOutbox(
            RotationRunOperation::new(input),
        )),
        TaskKey::RecordAudit { .. } => {
            let store = AuditTimerOperation::new(key.clone());
            Some(TimerOperation::RecordAudit(store))
        }
        TaskKey::MaintainRanges => Some(TimerOperation::MaintainRanges(RangeTimerOperation::new(
            input,
        ))),
        TaskKey::RefreshBlobHolders => Some(match input.serving {
            Some((node_id, realm_id)) => {
                let limits = input.rocrate_limits.clone();
                let refresh = HoldersTimerOperation::new(realm_id, node_id, limits);
                TimerOperation::RefreshBlobHolders(refresh)
            }
            None => {
                let after = Duration::from_millis(input.rocrate_limits.holder_refresh_ms);
                TimerOperation::Wait(WaitOperation::after(Some(after)))
            }
        }),
        TaskKey::DrainUploadOutbox => Some(TimerOperation::DrainUploadOutbox(drain_sync_outbox(
            input.serving,
        ))),
        TaskKey::DrainDeviceIntake => Some(TimerOperation::DrainDeviceIntake(drain_publish_queue(
            input.serving,
        ))),
        TaskKey::ReconcileSyncedFolders => Some(TimerOperation::ReconcileSyncedFolders(
            FolderTimerOperation::new(input),
        )),
        TaskKey::DrainReclaimQueue => Some(TimerOperation::DrainReclaimQueue(
            ReclaimTimerOperation::new(input),
        )),
        TaskKey::DrainJobQueue => Some(match (input.jobs_started, input.local_node) {
            (false, _) => TimerOperation::Wait(WaitOperation::after(None)),
            (true, None) => TimerOperation::Wait(WaitOperation::after(Some(DRAIN_RETRY_AFTER))),
            (true, Some(owner)) => {
                // Per class: one aggregate would claim rows of a saturated class only to
                // release them again on every pass.
                let budget = JobClassBudget {
                    in_process: input.in_process_slots,
                    external: input.external_slots,
                };
                let drain = DrainJobsOperation::new(owner, budget, input.now_ms);
                TimerOperation::DrainJobQueue(drain)
            }
        }),
        _ => None,
    }
}

impl TimerOperation {
    /// Whether the run uses the bulk storage lane, so background batches never delay requests.
    pub fn bulk_lane(&self) -> bool {
        matches!(
            self,
            TimerOperation::DrainMaterializationQueue(_) | TimerOperation::DrainPruneQueue(_)
        )
    }

    /// Whether the run claims jobs, which the shell may only do while no stop drains its jobs.
    pub fn claims_jobs(&self) -> bool {
        matches!(self, TimerOperation::DrainJobQueue(_))
    }
}

/// Runs `$body` with the operation of each `TimerOperation` variant bound to `$operation`.
macro_rules! each_timer {
    ($self:expr, $operation:ident => $body:expr) => {
        match $self {
            TimerOperation::DrainNotificationOutbox($operation) => $body,
            TimerOperation::PruneNotifications($operation) => $body,
            TimerOperation::PublishWatchInterest($operation) => $body,
            TimerOperation::DrainWatchEvents($operation) => $body,
            TimerOperation::DrainAppliedSync($operation) => $body,
            TimerOperation::SyncPlacements($operation) => $body,
            TimerOperation::RealmPresence($operation) => $body,
            TimerOperation::MigrateCompression($operation) => $body,
            TimerOperation::SweepHiddenBlobs($operation) => $body,
            TimerOperation::SweepNfsTombstones($operation) => $body,
            TimerOperation::DrainVfsCloses($operation) => $body,
            TimerOperation::RunAppletUpkeep($operation) => $body,
            TimerOperation::PruneWorkflowRuns($operation) => $body,
            TimerOperation::TickAutomations($operation) => $body,
            TimerOperation::PruneConnectorReferences($operation) => $body,
            TimerOperation::DeliverKeyWakes($operation) => $body,
            TimerOperation::DrainCleanupQueue($operation) => $body,
            TimerOperation::DrainRefreshQueue($operation) => $body,
            TimerOperation::DrainCaptures($operation) => $body,
            TimerOperation::SettleJobTerminals($operation) => $body,
            TimerOperation::PruneJobs($operation) => $body,
            TimerOperation::PruneFamilies($operation) => $body,
            TimerOperation::ConfigCatchUp($operation) => $body,
            TimerOperation::DrainMirrorRepair($operation) => $body,
            TimerOperation::PublishUsageSnapshots($operation) => $body,
            TimerOperation::PublishNodeInfo($operation) => $body,
            TimerOperation::DrainProjectionQueue($operation) => $body,
            TimerOperation::DrainReplicationQueue($operation) => $body,
            TimerOperation::DrainMaterializationQueue($operation) => $body,
            TimerOperation::DrainPruneQueue($operation) => $body,
            TimerOperation::DrainFamilyOutbox($operation) => $body,
            TimerOperation::DrainWitnessQueue($operation) => $body,
            TimerOperation::RunBackendImports($operation) => $body,
            TimerOperation::MaintainRanges($operation) => $body,
            TimerOperation::PublishRegistration($operation) => $body,
            TimerOperation::DrainLinkQueue($operation) => $body,
            TimerOperation::RecordAudit($operation) => $body,
            TimerOperation::DrainSyncOutbox($operation) => $body,
            TimerOperation::RefreshBlobHolders($operation) => $body,
            TimerOperation::DrainUploadOutbox($operation) => $body,
            TimerOperation::DrainDeviceIntake($operation) => $body,
            TimerOperation::ReconcileSyncedFolders($operation) => $body,
            TimerOperation::DrainReclaimQueue($operation) => $body,
            TimerOperation::DrainJobQueue($operation) => $body,
            TimerOperation::QueryResultExpiry($operation) => $body,
            TimerOperation::CollectTables($operation) => $body,
            TimerOperation::Wait($operation) => $body,
        }
    };
}

/// The next call of a timer operation, or when its timer runs again.
fn timer_turn<O: TimerRun>(
    turn: Result<Next<O::Output>, O::Error>,
) -> Result<Next<TimerPlan>, TimerFailure> {
    match turn {
        Ok(Next::Call(call)) => Ok(Next::Call(call)),
        Ok(Next::Wait) => Ok(Next::Wait),
        Ok(Next::Done(output)) => O::rearm(Ok(output)).map(Next::Done),
        Ok(Next::Then { output, calls }) => {
            O::rearm(Ok(output)).map(|output| Next::Then { output, calls })
        }
        Err(error) if O::is_conflict(&error) => Err(TimerFailure::from(IoError::Conflict)),
        Err(error) => O::rearm(Err(error)).map(Next::Done),
    }
}

/// The conflict decision of a timer operation; an output it finishes with is rearmed.
fn timer_conflict<O: TimerRun>(operation: &mut O, attempt: u32) -> AfterConflict<TimerPlan> {
    match operation.on_conflict(attempt) {
        AfterConflict::Rerun => AfterConflict::Rerun,
        AfterConflict::Fail => AfterConflict::Fail,
        AfterConflict::Finish(output) => match O::rearm(Ok(output)) {
            Ok(after) => AfterConflict::Finish(after),
            Err(_) => AfterConflict::Fail,
        },
    }
}

impl Operation for TimerOperation {
    type Output = TimerPlan;
    type Error = TimerFailure;

    fn first(&mut self) -> Result<Next<Self::Output>, Self::Error> {
        each_timer!(self, operation => timer_first(operation))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, Self::Error> {
        each_timer!(self, operation => timer_next(operation, result))
    }

    fn transaction(&self) -> TransactionMode {
        each_timer!(self, operation => operation.transaction())
    }

    fn abort(&mut self) -> Vec<IoCall> {
        each_timer!(self, operation => operation.abort())
    }

    fn stamp(&mut self, now_ms: u64) {
        each_timer!(self, operation => operation.stamp(now_ms))
    }

    fn seed(&mut self, entropy: u128) {
        each_timer!(self, operation => operation.seed(entropy))
    }

    fn hold_scope(&self) -> Option<HoldScope> {
        each_timer!(self, operation => operation.hold_scope())
    }

    fn on_conflict(&mut self, attempt: u32) -> AfterConflict<Self::Output> {
        each_timer!(self, operation => timer_conflict(operation, attempt))
    }

    fn rolled_back(&mut self) {
        each_timer!(self, operation => operation.rolled_back());
    }
}

fn timer_first<O: TimerRun>(operation: &mut O) -> Result<Next<TimerPlan>, TimerFailure> {
    timer_turn::<O>(operation.first())
}

fn timer_next<O: TimerRun>(
    operation: &mut O,
    result: IoResult,
) -> Result<Next<TimerPlan>, TimerFailure> {
    timer_turn::<O>(operation.next(result))
}

impl TimerRun for DrainOutboxOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let after = result.map_err(|error| TimerFailure {
            retry_after: DELIVERY_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::from(after))
    }
}

impl TimerRun for PublishInterestOperation {
    /// A published or skipped run waits for the next change; a failed one runs again soon.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        match result {
            Ok(_) => Ok(TimerPlan::default()),
            Err(error) => Err(TimerFailure {
                retry_after: WATCH_PUBLISH_DEBOUNCE,
                reason: error.to_string(),
            }),
        }
    }
}

impl TimerRun for WatchDrainOperation {
    /// A finished run waits for the next queued event; one that kept an unsettled event, or
    /// that failed itself, runs again later.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        Ok(TimerPlan::from(result.map_err(TimerFailure::from)?))
    }
}

impl TimerRun for AppliedDrainOperation {
    /// A finished run waits for the next applied reconcile; one that kept a row after a failed
    /// follow-up, or that failed itself, runs again later.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        Ok(TimerPlan::from(result.map_err(TimerFailure::from)?))
    }
}

impl TimerRun for PlacementTimerOperation {
    /// The operation plans its own next run; a failed run reads as a storage failure.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(TimerFailure::from)
    }
}

impl TimerRun for CleanupTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(TimerFailure::from)
    }
}

impl TimerRun for ReclaimTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(TimerFailure::from)
    }
}

impl TimerRun for DrainJobsOperation {
    /// Claimed jobs and lost attempts go to the shell. A batch a job error stopped, or due work a
    /// saturated class left, runs again after a short wait rather than at once; otherwise the
    /// timer waits for the next due job or lease.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let drained = result.map_err(|error| TimerFailure {
            retry_after: DRAIN_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        let after = match drained.next_due_after {
            _ if drained.retry_after_error => Some(DRAIN_RETRY_AFTER),
            Some(after) if after.is_zero() && drained.deferred_saturated => Some(DRAIN_RETRY_AFTER),
            next => next,
        };
        let handoff = TimerHandoff::StartJobs {
            claimed: drained.claimed,
            lost_attempts: drained.lost_attempts,
        };
        Ok(TimerPlan {
            after,
            memory: TimerMemory::default(),
            handoff,
        })
    }
}

impl TimerRun for PresenceTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(TimerFailure::from)
    }
}

impl TimerRun for FolderTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(TimerFailure::from)
    }
}

impl TimerRun for ProcessMigrationsOperation {
    /// The run plans its next start and the queue key it resumes after; a failed run keeps its
    /// cursor and runs again after the reclaim retry.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let run = result.map_err(|error| TimerFailure {
            retry_after: RECLAIM_SWEEP_RETRY,
            reason: error.to_string(),
        })?;
        let memory = TimerMemory {
            attempts: 0,
            cursor: run.cursor.map(|key| key.to_vec()),
            ..TimerMemory::default()
        };
        Ok(TimerPlan::keep(run.next, memory))
    }
}

impl TimerRun for ProcessHiddenOperation {
    /// A sweep that left cleanup pending, or failed, runs again soon; a clean one waits.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let outcome = result.map_err(|error| TimerFailure {
            retry_after: HIDDEN_SWEEP_RETRY,
            reason: error.to_string(),
        })?;
        let after = match outcome.cleanup_pending {
            true => HIDDEN_SWEEP_RETRY,
            false => HIDDEN_SWEEP_AFTER,
        };
        Ok(TimerPlan::from(Some(after)))
    }
}

impl TimerRun for SweepVfsOperation {
    /// A page that left more rows runs again at once with its cursor; a finished pass waits,
    /// shorter after due quota retries ran in place.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let outcome = result.map_err(|error| TimerFailure {
            retry_after: TOMBSTONE_SWEEP_RETRY,
            reason: error.to_string(),
        })?;
        let after = match (outcome.next.is_some(), outcome.due.is_empty()) {
            (true, _) => Duration::ZERO,
            (false, false) => TOMBSTONE_SWEEP_RETRY,
            (false, true) => TOMBSTONE_SWEEP_AFTER,
        };
        let memory = TimerMemory {
            cursor: outcome.next,
            ..TimerMemory::default()
        };
        Ok(TimerPlan::keep(Some(after), memory))
    }
}

impl TimerRun for DrainClosesOperation {
    /// Remaining pending closes rearm at their earliest deadline; an empty queue stays idle.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let outcome = result.map_err(|error| TimerFailure {
            retry_after: CLOSE_RETRY_MAX,
            reason: error.to_string(),
        })?;
        let due_ms = if outcome.next_cursor.is_some() {
            outcome.earliest_due_ms.unwrap_or(0)
        } else {
            0
        };
        let memory = TimerMemory {
            cursor: outcome.next_cursor.map(|key| key.to_vec()),
            due_ms,
            ..TimerMemory::default()
        };
        Ok(TimerPlan::keep(outcome.next_after, memory))
    }
}

impl TimerRun for UpkeepTimerOperation {
    /// Runs again after the upkeep interval; errors inside sub-operations are already logged.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(|error| TimerFailure {
            retry_after: UPKEEP_INTERVAL,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::from(Some(UPKEEP_INTERVAL)))
    }
}

impl TimerRun for PruneRunsOperation {
    /// Continues immediately from its cursors while expired runs or cache entries remain.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let report = result.map_err(|error| TimerFailure {
            retry_after: WORKFLOW_PRUNE_RETRY,
            reason: error.to_string(),
        })?;
        let after = match report.has_more {
            true => Duration::ZERO,
            false => PRUNE_INTERVAL,
        };
        let memory = TimerMemory {
            cursor: report.next_run_cursor.map(|key| key.to_vec()),
            cache_cursor: report.next_cache_cursor.map(|key| key.to_vec()),
            ..TimerMemory::default()
        };
        Ok(TimerPlan::keep(Some(after), memory))
    }
}

impl TimerRun for AutomationTickOperation {
    /// Shortens the tick interval while events, timers or firings advance; idles otherwise.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let outcome = result.map_err(|error| TimerFailure {
            retry_after: TICK_IDLE,
            reason: error.to_string(),
        })?;
        let after = if outcome.busy { TICK_BUSY } else { TICK_IDLE };
        let memory = TimerMemory {
            cursor: outcome.next_cursor.as_ref().map(|c| c.after.clone()),
            cache_cursor: outcome.next_cursor.map(|c| c.end_key),
            ..TimerMemory::default()
        };
        Ok(TimerPlan::keep(Some(after), memory))
    }
}

impl TimerRun for PruneReferencesOperation {
    /// Queued work runs again at once and a failed run after a short wait; an empty queue waits
    /// for the next queued connector.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let remaining = result.map_err(|error| TimerFailure {
            retry_after: PRUNE_RETRY,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::from(remaining.then_some(Duration::ZERO)))
    }
}

impl TimerRun for DeliverWakesOperation {
    /// Owed wakes go on at once with a further page and retry after a finished round; an
    /// unreadable pass starts over later. The kept cursor is where the next pass starts.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let delivery = result.unwrap_or_else(|_| Delivery::unread());
        let after = match (delivery.owed, &delivery.next) {
            (false, _) => None,
            (true, Some(_)) => Some(Duration::ZERO),
            (true, None) => Some(WAKE_RETRY),
        };
        let memory = TimerMemory {
            attempts: 0,
            cursor: delivery.next.map(|key| key.to_vec()),
            ..TimerMemory::default()
        };
        Ok(TimerPlan::keep(after, memory))
    }
}

impl TimerRun for DrainRefreshOperation {
    /// More due refreshes run at once, the next one when it is due; a failed batch retries soon.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let drained = result.map_err(|error| TimerFailure {
            retry_after: REFRESH_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        let after = match drained.has_more_due {
            true => Some(Duration::ZERO),
            false => drained.next_due_after,
        };
        Ok(TimerPlan::from(after))
    }
}

impl TimerRun for CaptureDrainOperation {
    /// The drain names its own next run; a failed one retries after the capture delay.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let after = result.map_err(|error| TimerFailure {
            retry_after: CAPTURE_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::from(after))
    }
}

impl TimerRun for SettleTerminalsOperation {
    /// A pending or failed settle retries; the reservation rows keep the obligation durable.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let pending = result.unwrap_or_else(|error| {
            warn!(%error, "Failed to settle terminal job publications");
            true
        });
        Ok(TimerPlan::from(pending.then_some(SETTLE_RETRY_AFTER)))
    }
}

/// More due rows run at once; otherwise the next due row runs at its time, at most after the
/// poll interval. A failed run retries soon.
fn prune_plan(result: Result<(bool, Option<Duration>), String>) -> Result<TimerPlan, TimerFailure> {
    let (has_more, next_due_after) = result.map_err(|reason| TimerFailure {
        retry_after: PRUNE_RETRY_AFTER,
        reason,
    })?;
    let poll = |due: Duration| due.min(PRUNE_POLL_AFTER);
    let after = match has_more {
        true => Duration::ZERO,
        false => next_due_after.map_or(PRUNE_POLL_AFTER, poll),
    };
    Ok(TimerPlan::from(Some(after)))
}

impl TimerRun for PruneKeepingWork {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let result = result.map_err(|error| error.to_string());
        prune_plan(result.map(|outcome| (outcome.has_more, outcome.next_due_after)))
    }
}

impl TimerRun for PruneFamiliesOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let result = result.map_err(|error| error.to_string());
        prune_plan(result.map(|outcome| (outcome.has_more, outcome.next_due_after)))
    }
}

impl TimerRun for CatchUpOperation {
    /// A caught-up node passes again after the refresh spacing, any other after the retry spacing.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        Ok(TimerPlan::from(Some(next_pass(&result))))
    }
}

impl TimerRun for DrainRepairsOperation {
    /// More due repairs run at once, the next one when it is due; a failed pass retries later.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let drained = result.map_err(|error| TimerFailure {
            retry_after: REPAIR_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        let after = match drained.has_more_due {
            true => Some(Duration::ZERO),
            false => drained.next_due_after,
        };
        Ok(TimerPlan::from(after))
    }
}

impl TimerRun for WaitOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(TimerFailure::from)
    }
}

impl TimerRun for PublishUsageOperation {
    /// A published run waits for the next change; a failed one runs again after the debounce.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(|error| TimerFailure {
            retry_after: SNAPSHOT_PUBLISH_DEBOUNCE,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::default())
    }
}

impl TimerRun for InfoTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(TimerFailure::from)
    }
}

impl TimerRun for ProjectionRunOperation {
    /// The run plans its own next start; a run that broke off retries after the projection delay.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let after = result.map_err(|error| TimerFailure {
            retry_after: PROJECTION_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::from(after))
    }
}

impl TimerRun for ReplicationTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(TimerFailure::from)
    }
}

impl TimerRun for MaterializationRunOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let after = result.map_err(|error| TimerFailure {
            retry_after: MATERIALIZATION_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::from(after))
    }
}

impl TimerRun for PruneRunOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let after = result.map_err(|error| TimerFailure {
            retry_after: GRAPH_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::from(after))
    }
}

impl TimerRun for FamilyTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let after = result.map_err(|error| TimerFailure {
            retry_after: OUTBOX_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::from(after))
    }
}

impl TimerRun for WitnessDrainOperation {
    /// Deadlines left after a bounded pass, or a failed pass, run again soon.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let remaining = result.unwrap_or_else(|error| {
            warn!(error = %error, "Witness deadline scan failed");
            true
        });
        Ok(TimerPlan::from(remaining.then_some(WITNESS_RETRY_AFTER)))
    }
}

impl TimerRun for RunDueOperation {
    /// The run names when a schedule is due next; a failed run waits for the next rule change.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        Ok(TimerPlan::from(result.unwrap_or(None)))
    }
}

impl TimerRun for RenewalTimerOperation {
    /// A renewal runs again after the publication interval, also after a failed run.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let after = result.unwrap_or(Some(PUBLISH_INTERVAL));
        Ok(TimerPlan::from(after))
    }
}

impl TimerRun for RotationRunOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(TimerFailure::from)
    }
}

impl TimerRun for AuditTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        Ok(TimerPlan::from(result.map_err(TimerFailure::from)?))
    }
}

impl TimerRun for LinkRunOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        Ok(TimerPlan::from(result.map_err(TimerFailure::from)?))
    }
}

impl TimerRun for RangeTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        result.map_err(|error| TimerFailure {
            retry_after: maintain_retry(),
            reason: error.to_string(),
        })
    }
}

impl TimerRun for HoldersTimerOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        Ok(TimerPlan::from(result.map_err(TimerFailure::from)?))
    }
}

/// When a device queue drain runs again: soon after a pass that could not complete, at once
/// after one that asked for another pass, and only on new work once it is idle.
fn device_plan(outcome: DrainOutcome, defer: Duration, again: Duration) -> TimerPlan {
    let after = match outcome {
        DrainOutcome::Deferred => Some(defer),
        DrainOutcome::Recheck => Some(again),
        DrainOutcome::Idle => None,
    };
    TimerPlan::from(after)
}

impl TimerRun for aruna_ops_data::device::sync::outbox::DrainOutboxOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let outcome = result.unwrap_or(DrainOutcome::Deferred);
        Ok(device_plan(
            outcome,
            UPLOAD_DEFER_AFTER,
            UPLOAD_CONTINUE_AFTER,
        ))
    }
}

impl TimerRun for DrainPublishOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let outcome = result.unwrap_or(DrainOutcome::Deferred);
        Ok(device_plan(
            outcome,
            PUBLISH_DEFER_AFTER,
            PUBLISH_CONTINUE_AFTER,
        ))
    }
}

impl TimerRun for ExpireResultsOperation {
    /// A full page of due rows runs again at once after its cursor; else the next pass waits
    /// and starts over.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let outcome = result.map_err(|error| TimerFailure {
            retry_after: EXPIRY_INTERVAL,
            reason: error.to_string(),
        })?;
        let after = match outcome.more {
            true => Duration::ZERO,
            false => EXPIRY_INTERVAL,
        };
        Ok(TimerPlan {
            after: Some(after),
            memory: TimerMemory {
                cursor: outcome.next,
                ..TimerMemory::default()
            },
            handoff: TimerHandoff::Nothing,
        })
    }
}

impl TimerRun for SweepTablesOperation {
    /// Another table bucket runs at once after the cursor; a finished round waits an hour.
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let outcome = result.map_err(|error| TimerFailure {
            retry_after: SWEEP_RETRY,
            reason: error.to_string(),
        })?;
        let after = match outcome.more {
            true => Duration::ZERO,
            false => SWEEP_INTERVAL,
        };
        Ok(TimerPlan {
            after: Some(after),
            memory: TimerMemory {
                cursor: outcome.next,
                ..TimerMemory::default()
            },
            handoff: TimerHandoff::Nothing,
        })
    }
}

impl TimerRun for PruneNotificationsOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        match result {
            Ok(outcome) => Ok(TimerPlan::from(Some(outcome.rearm()))),
            Err(error) => Err(TimerFailure {
                retry_after: NOTIFICATION_RETRY_AFTER,
                reason: error.to_string(),
            }),
        }
    }
}

/// One request read by the peer shell, with what the shell knows about its stream.
#[derive(Clone, Debug, PartialEq)]
pub struct PeerInput {
    pub alpn: Alpn,
    pub peer: NodeId,
    pub local_node: NodeId,
    pub local_realm: RealmId,
    pub now_ms: u64,
    pub request: PeerRequest,
    /// What this node offers a metadata request; empty for every other protocol.
    pub metadata: MetadataNode,
}

/// A request as the peer shell read it in its protocol's framing.
#[derive(Clone, Debug, PartialEq)]
pub enum PeerRequest {
    /// A frame body without its length prefix, at most the protocol's frame bound.
    Frame(Vec<u8>),
    /// A shard manifest request.
    Manifest(ShardTransportMessage),
    /// A job-control request.
    Job(JobRequest),
    /// A native reference read or head request.
    Native(NativeReferenceRequest),
    /// A metadata stream request, and whether the inbound audit slots refused it.
    Metadata {
        message: Box<MetadataTransportMessage>,
        refused: bool,
    },
}

/// What a peer operation answers; the shell writes it in its protocol's framing.
#[derive(Debug, PartialEq)]
pub enum PeerAnswer {
    /// An answer frame body.
    Frame(Vec<u8>),
    /// A shard manifest or why it cannot be served.
    Manifest(ManifestAnswer),
    /// A job-control answer with the attempts a cancel reached.
    Job(JobAnswer),
    /// A native reference answer and its bytes, for a read.
    Native(NativeAnswer),
    /// A metadata reply and, for an export, the body sent after it.
    Metadata(ServedReply),
    /// The request was kept or dropped without an answer.
    Kept,
}

impl PeerAnswer {
    /// The answer to a request whose run broke off, where its protocol has one: job control and
    /// native references answer unavailable, metadata its refusal, the others close the stream.
    pub fn unavailable(alpn: Alpn, failure: &PeerFailure) -> Option<PeerAnswer> {
        match alpn {
            Alpn::JobControl => Some(PeerAnswer::Job(JobAnswer::unavailable(failure))),
            Alpn::NativeReference => {
                let reject = NativeReferenceReject::Unavailable(failure.to_string());
                Some(PeerAnswer::Native((
                    NativeReferenceResponse::Rejected(reject),
                    None,
                )))
            }
            Alpn::Metadata => {
                let reject = MetadataTransportMessage::Reject(failure.to_string());
                Some(PeerAnswer::Metadata((reject, None)))
            }
            _ => None,
        }
    }
}

/// A peer request that ended without an answer; the shell logs it and closes the stream.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("{0}")]
pub struct PeerFailure(pub String);

/// A peer operation produces the answer the shell writes back.
pub trait PeerRun: Operation + Sized {
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure>;
}

impl From<IoError> for PeerFailure {
    fn from(error: IoError) -> Self {
        Self(error.to_string())
    }
}

/// The operation that answers one peer request frame.
#[derive(Clone, Debug, PartialEq)]
pub enum PeerOperation {
    /// A notification batch delivered to the inbox this node holds.
    DeliverNotifications(DeliverBatchOperation),
    /// A watch deleted on the node that holds its owner's inbox.
    RemoveWatch(RemoveWatchOperation),
    /// An inbox read, mark or watch request for a user whose inbox this node holds.
    ServeInbox(ServeInboxOperation),
    /// Watch events expanded into the inboxes this node holds.
    WatchEvents(WatchEventsOperation),
    /// A peer's heartbeat, kept when it is newer than the held one.
    Heartbeat(ReceiveHeartbeatOperation),
    /// A shard manifest request this node answers as a holder.
    Manifest(ServeManifestOperation),
    /// A job-control request this node answers for a job it owns or knows.
    Job(JobRequestOperation),
    /// A native reference request this node answers from its own copies.
    Native(NativeAnswerOperation),
    /// A metadata stream request, answered by the operation its message kind names.
    Metadata(MetadataPeerOperation),
}

/// How long a notification request may run with its retries, so a slow store cannot hold the
/// stream.
pub const NOTIFICATION_AUTH_TIMEOUT: Duration = Duration::from_secs(30);

impl PeerOperation {
    /// How long the run may take with its conflict reruns; `None` runs it once.
    pub fn deadline(&self) -> Option<Duration> {
        match self {
            PeerOperation::Heartbeat(_)
            | PeerOperation::Manifest(_)
            | PeerOperation::Job(_)
            | PeerOperation::Native(_)
            | PeerOperation::Metadata(_) => None,
            _ => Some(NOTIFICATION_AUTH_TIMEOUT),
        }
    }
}

/// The operation that answers `input`, or `None` while its protocol or request kind is not
/// converted; the shell then answers the frame with its own code.
pub fn peer_operation(input: &PeerInput) -> Option<PeerOperation> {
    match (input.alpn, &input.request) {
        (Alpn::Heartbeat, PeerRequest::Frame(frame)) => {
            let (peer, realm_id) = (input.peer, input.local_realm);
            let operation = ReceiveHeartbeatOperation::new(peer, realm_id, frame.clone());
            Some(PeerOperation::Heartbeat(operation))
        }
        (Alpn::Shard, PeerRequest::Manifest(message)) => {
            let local = (input.local_node, input.local_realm);
            let operation = ServeManifestOperation::new(local, input.peer, message.clone());
            Some(PeerOperation::Manifest(operation))
        }
        (Alpn::JobControl, PeerRequest::Job(request)) => {
            let serving = Some((input.local_node, input.local_realm));
            let operation =
                JobRequestOperation::new(input.peer, request.clone(), serving, input.now_ms);
            Some(PeerOperation::Job(operation))
        }
        (Alpn::NativeReference, PeerRequest::Native(request)) => {
            let ids = Some((input.local_node, input.local_realm));
            let operation = NativeAnswerOperation::new(ids, input.peer, request.clone());
            Some(PeerOperation::Native(operation))
        }
        (Alpn::Metadata, PeerRequest::Metadata { message, refused }) => {
            let (local, message) = ((input.local_node, input.local_realm), *message.clone());
            let (peer, now_ms, node) = (input.peer, input.now_ms, input.metadata.clone());
            let operation =
                MetadataPeerOperation::new(local, peer, now_ms, message, *refused, node);
            Some(PeerOperation::Metadata(operation))
        }
        (Alpn::Notification, PeerRequest::Frame(frame)) => {
            let deliver = DeliverInput {
                peer: input.peer,
                local: input.local_node,
                local_realm: input.local_realm,
                now_ms: input.now_ms,
            };
            match postcard::from_bytes(frame) {
                Ok(NotificationTransportMessage::DeliverBatch { records }) => {
                    let operation = DeliverBatchOperation::new(deliver, records);
                    Some(PeerOperation::DeliverNotifications(operation))
                }
                Ok(NotificationTransportMessage::DeleteWatch { owner, watch_id }) => {
                    let operation = RemoveWatchOperation::new(deliver, owner, watch_id);
                    Some(PeerOperation::RemoveWatch(operation))
                }
                Ok(NotificationTransportMessage::DeliverWatchEvents { events }) => {
                    let operation = WatchEventsOperation::new(deliver, events);
                    Some(PeerOperation::WatchEvents(operation))
                }
                Ok(message) => {
                    let (user, request) = inbox_request(message, input.now_ms)?;
                    let operation = ServeInboxOperation::new(deliver, user, request);
                    Some(PeerOperation::ServeInbox(operation))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// The answer frame of a notification peer request; an error closes the stream.
fn notification_answer<E: Display>(
    result: Result<NotificationTransportMessage, E>,
) -> Result<PeerAnswer, PeerFailure> {
    let answer = result.map_err(|error| PeerFailure(error.to_string()))?;
    let frame = postcard::to_allocvec(&answer).map_err(|error| PeerFailure(error.to_string()))?;
    Ok(PeerAnswer::Frame(frame))
}

impl PeerRun for DeliverBatchOperation {
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure> {
        notification_answer(result)
    }
}

impl PeerRun for RemoveWatchOperation {
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure> {
        notification_answer(result)
    }
}

impl PeerRun for ServeInboxOperation {
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure> {
        notification_answer(result)
    }
}

impl PeerRun for ReceiveHeartbeatOperation {
    /// A heartbeat gets no answer; one that is not kept is only logged.
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure> {
        if let Err(error) = result {
            debug!(%error, "Heartbeat not kept");
        }
        Ok(PeerAnswer::Kept)
    }
}

impl PeerRun for ServeManifestOperation {
    /// A failed request is answered with its refusal.
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure> {
        let reject = |error: IoError| ManifestAnswer::Reject(error.to_string());
        Ok(PeerAnswer::Manifest(result.unwrap_or_else(reject)))
    }
}

impl PeerRun for JobRequestOperation {
    /// A request this node cannot finish is answered as unavailable.
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure> {
        Ok(PeerAnswer::Job(
            result.unwrap_or_else(JobAnswer::unavailable),
        ))
    }
}

impl PeerRun for MetadataPeerOperation {
    /// A run that broke off is answered with its refusal.
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure> {
        let reject = |error: IoError| (MetadataTransportMessage::Reject(error.to_string()), None);
        Ok(PeerAnswer::Metadata(result.unwrap_or_else(reject)))
    }
}

impl PeerRun for NativeAnswerOperation {
    /// A run that broke off is answered as unavailable, like any other refusal.
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure> {
        let unavailable = |error: IoError| {
            let reject = NativeReferenceReject::Unavailable(error.to_string());
            (NativeReferenceResponse::Rejected(reject), None)
        };
        Ok(PeerAnswer::Native(result.unwrap_or_else(unavailable)))
    }
}

impl PeerRun for WatchEventsOperation {
    fn answer(result: Result<Self::Output, Self::Error>) -> Result<PeerAnswer, PeerFailure> {
        notification_answer(result)
    }
}

/// The user and request of an inbox or watch frame, or `None` for another frame.
fn inbox_request(
    message: NotificationTransportMessage,
    now_ms: u64,
) -> Option<(UserId, InboxRequest)> {
    let request = match message {
        NotificationTransportMessage::List {
            recipient,
            cursor,
            limit,
        } => {
            let limit = limit as usize;
            (
                recipient,
                InboxRequest::Read(HolderRead::List { cursor, limit }),
            )
        }
        NotificationTransportMessage::UnreadCount { recipient } => {
            (recipient, InboxRequest::Read(HolderRead::Unread))
        }
        NotificationTransportMessage::MarkRead {
            recipient,
            ids,
            up_to_ms,
        } => {
            let mark = HolderRead::Mark {
                ids,
                up_to_ms,
                now_ms,
            };
            (recipient, InboxRequest::Read(mark))
        }
        NotificationTransportMessage::ListWatches { owner } => (owner, InboxRequest::ListWatches),
        NotificationTransportMessage::CreateWatch {
            owner,
            path_prefix,
            event_mask,
            authorization,
        } => {
            let create = InboxRequest::CreateWatch {
                path_prefix,
                event_mask,
                authorization,
            };
            (owner, create)
        }
        _ => return None,
    };
    Some(request)
}

/// Runs `$body` with the operation of each `PeerOperation` variant bound to `$operation`.
macro_rules! each_peer {
    ($self:expr, $operation:ident => $body:expr) => {
        match $self {
            PeerOperation::DeliverNotifications($operation) => $body,
            PeerOperation::RemoveWatch($operation) => $body,
            PeerOperation::ServeInbox($operation) => $body,
            PeerOperation::WatchEvents($operation) => $body,
            PeerOperation::Heartbeat($operation) => $body,
            PeerOperation::Manifest($operation) => $body,
            PeerOperation::Job($operation) => $body,
            PeerOperation::Native($operation) => $body,
            PeerOperation::Metadata($operation) => $body,
        }
    };
}

/// The next call of a peer operation, or its answer.
fn peer_turn<O: PeerRun>(
    turn: Result<Next<O::Output>, O::Error>,
) -> Result<Next<PeerAnswer>, PeerFailure> {
    match turn {
        Ok(Next::Call(call)) => Ok(Next::Call(call)),
        Ok(Next::Wait) => Ok(Next::Wait),
        Ok(Next::Done(output)) => O::answer(Ok(output)).map(Next::Done),
        Ok(Next::Then { output, calls }) => {
            O::answer(Ok(output)).map(|output| Next::Then { output, calls })
        }
        Err(error) if O::is_conflict(&error) => Err(PeerFailure::from(IoError::Conflict)),
        Err(error) => O::answer(Err(error)).map(Next::Done),
    }
}

/// The conflict decision of a peer operation; an output it finishes with is encoded.
fn peer_conflict<O: PeerRun>(operation: &mut O, attempt: u32) -> AfterConflict<PeerAnswer> {
    match operation.on_conflict(attempt) {
        AfterConflict::Rerun => AfterConflict::Rerun,
        AfterConflict::Fail => AfterConflict::Fail,
        AfterConflict::Finish(output) => match O::answer(Ok(output)) {
            Ok(answer) => AfterConflict::Finish(answer),
            Err(_) => AfterConflict::Fail,
        },
    }
}

fn peer_first<O: PeerRun>(operation: &mut O) -> Result<Next<PeerAnswer>, PeerFailure> {
    peer_turn::<O>(operation.first())
}

fn peer_next<O: PeerRun>(
    operation: &mut O,
    result: IoResult,
) -> Result<Next<PeerAnswer>, PeerFailure> {
    peer_turn::<O>(operation.next(result))
}

impl Operation for PeerOperation {
    type Output = PeerAnswer;
    type Error = PeerFailure;

    fn first(&mut self) -> Result<Next<Self::Output>, Self::Error> {
        each_peer!(self, operation => peer_first(operation))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, Self::Error> {
        each_peer!(self, operation => peer_next(operation, result))
    }

    fn transaction(&self) -> TransactionMode {
        each_peer!(self, operation => operation.transaction())
    }

    fn abort(&mut self) -> Vec<IoCall> {
        each_peer!(self, operation => operation.abort())
    }

    fn stamp(&mut self, now_ms: u64) {
        each_peer!(self, operation => operation.stamp(now_ms))
    }

    fn seed(&mut self, entropy: u128) {
        each_peer!(self, operation => operation.seed(entropy))
    }

    fn hold_scope(&self) -> Option<HoldScope> {
        each_peer!(self, operation => operation.hold_scope())
    }

    fn on_conflict(&mut self, attempt: u32) -> AfterConflict<Self::Output> {
        each_peer!(self, operation => peer_conflict(operation, attempt))
    }

    fn rolled_back(&mut self) {
        each_peer!(self, operation => operation.rolled_back());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::drain::{DrainError, JobDrainResult};
    use crate::jobs::lifecycle::LifecycleError;
    use crate::jobs::prune::JobPruneOutcome;
    use aruna_core::native_reference::NativeAuthority;
    use aruna_ops_data::blob::hidden::HiddenSweepOutcome;
    use aruna_ops_data::blob::migration::drain::MigrationRun;
    use aruna_ops_data::blob::migration::shared::MigrationError;
    use aruna_ops_data::connectors::reference_prune::PruneError;
    use aruna_ops_data::metadata::materialization_queue::group_concurrency;
    use aruna_ops_data::replication::mirror_repair::{SyncMirrorError, SyncMirrorResult};
    use aruna_ops_data::s3::object::metadata::ReferenceRefreshError;
    use aruna_ops_data::s3::object::metadata_drain::ReferenceDrainResult;
    use aruna_ops_data::usage_publish::{PublishedUsage, UsagePublishError};
    use aruna_ops_data::vfs::recovery::SweepOutcome;
    use ulid::Ulid;

    fn input() -> TimerInput {
        TimerInput::new(1_000, None)
    }

    #[test]
    fn unconverted_keys_absent() {
        let key = TaskKey::LockBucket {
            bucket_id: Ulid::nil(),
            generation: 1,
            session_id: Ulid::nil(),
        };
        assert!(timer_operation(&key, &input()).is_none());
    }

    // A stopped runtime waits for its start, a node without network retries soon, and a pass
    // hands its claims to the shell; a stopped batch or a saturated class never reruns at once.
    #[test]
    fn job_drain_plans() {
        let mut input = input();
        let wait = |input: &TimerInput| timer_operation(&TaskKey::DrainJobQueue, input);
        assert_eq!(
            wait(&input),
            Some(TimerOperation::Wait(WaitOperation::after(None)))
        );
        input.jobs_started = true;
        let retry = WaitOperation::after(Some(DRAIN_RETRY_AFTER));
        assert_eq!(wait(&input), Some(TimerOperation::Wait(retry)));
        input.local_node = Some(crate::tests::locations::node_id(1));
        assert!(wait(&input).is_some_and(|operation| operation.claims_jobs()));
        let saturated = JobDrainResult {
            next_due_after: Some(Duration::ZERO),
            deferred_saturated: true,
            ..JobDrainResult::default()
        };
        let plan = DrainJobsOperation::rearm(Ok(saturated)).unwrap();
        assert_eq!(plan.after, Some(DRAIN_RETRY_AFTER));
        let stopped = JobDrainResult {
            retry_after_error: true,
            next_due_after: Some(Duration::from_secs(9)),
            ..JobDrainResult::default()
        };
        let plan = DrainJobsOperation::rearm(Ok(stopped)).unwrap();
        assert_eq!(plan.after, Some(DRAIN_RETRY_AFTER));
        let due = Some(Duration::from_secs(9));
        let later = JobDrainResult {
            next_due_after: due,
            ..JobDrainResult::default()
        };
        let plan = DrainJobsOperation::rearm(Ok(later)).unwrap();
        assert_eq!(plan.after, due);
        let handed = TimerHandoff::StartJobs {
            claimed: Vec::new(),
            lost_attempts: Vec::new(),
        };
        assert_eq!(plan.handoff, handed);
        let failed = DrainJobsOperation::rearm(Err(DrainError("boom".to_string())));
        assert_eq!(failed.unwrap_err().retry_after, DRAIN_RETRY_AFTER);
    }

    #[test]
    fn migration_resumes_cursor() {
        // The kept queue key is where the next run resumes; a failure keeps it unchanged.
        let run = MigrationRun {
            next: Some(Duration::ZERO),
            cursor: Some(Key::from(b"bucket".to_vec())),
        };
        let plan = ProcessMigrationsOperation::rearm(Ok(run)).unwrap();
        assert_eq!(plan.after, Some(Duration::ZERO));
        assert_eq!(plan.memory.cursor.as_deref(), Some(&b"bucket"[..]));
        let mut input = input();
        input.memory = plan.memory;
        let mut operation = timer_operation(&TaskKey::MigrateCompression, &input).unwrap();
        let Ok(Next::Call(IoCall::Page { after, .. })) = operation.first() else {
            panic!("expected the queue page read");
        };
        assert_eq!(after, Some(Key::from(b"bucket".to_vec())));
        let failed = ProcessMigrationsOperation::rearm(Err(MigrationError::failed("boom")));
        assert_eq!(failed.unwrap_err().retry_after, RECLAIM_SWEEP_RETRY);
    }

    #[test]
    fn hidden_sweep_plans() {
        // Pending cleanup and failures retry soon; a finished cycle waits for the interval.
        let pending = HiddenSweepOutcome {
            cleanup_pending: true,
            ..HiddenSweepOutcome::default()
        };
        let plan = ProcessHiddenOperation::rearm(Ok(pending)).unwrap();
        assert_eq!(plan.after, Some(HIDDEN_SWEEP_RETRY));
        let clean = ProcessHiddenOperation::rearm(Ok(HiddenSweepOutcome::default())).unwrap();
        assert_eq!(clean.after, Some(HIDDEN_SWEEP_AFTER));
        let failed = ProcessHiddenOperation::rearm(Err(MigrationError::failed("boom")));
        assert_eq!(failed.unwrap_err().retry_after, HIDDEN_SWEEP_RETRY);
    }

    #[test]
    fn sweep_plans_retries() {
        // Due quota retries run inside the sweep and bring the next pass closer; no shell handoff.
        let scope = aruna_core::structs::storage::vfs::BucketScope::new("bucket", 7);
        let due = SweepOutcome {
            due: vec![(scope, 3)],
            ..SweepOutcome::default()
        };
        let plan = SweepVfsOperation::rearm(Ok(due)).unwrap();
        assert_eq!(plan.handoff, TimerHandoff::Nothing);
        assert_eq!(plan.after, Some(TOMBSTONE_SWEEP_RETRY));
        let idle = SweepVfsOperation::rearm(Ok(SweepOutcome::default())).unwrap();
        assert_eq!(idle.handoff, TimerHandoff::Nothing);
        assert_eq!(idle.after, Some(TOMBSTONE_SWEEP_AFTER));
    }

    #[test]
    fn reference_prune_plans() {
        // Queued work runs again at once; a failure retries after a short wait.
        let more = PruneReferencesOperation::rearm(Ok(true)).unwrap();
        assert_eq!(more.after, Some(Duration::ZERO));
        let idle = PruneReferencesOperation::rearm(Ok(false));
        assert_eq!(idle, Ok(TimerPlan::default()));
        let error = PruneError::Schedule("boom".to_string());
        let failed = PruneReferencesOperation::rearm(Err(error));
        assert_eq!(failed.unwrap_err().retry_after, PRUNE_RETRY);
    }

    #[test]
    fn wake_delivery_plans() {
        // A further page follows at once, a finished round retries later, nothing owed waits.
        let page = Delivery {
            owed: true,
            next: Some(Key::from(b"wake".to_vec())),
            ..Delivery::default()
        };
        let plan = DeliverWakesOperation::rearm(Ok(page)).unwrap();
        assert_eq!(plan.after, Some(Duration::ZERO));
        assert_eq!(plan.memory.cursor.as_deref(), Some(&b"wake"[..]));
        let unread = DeliverWakesOperation::rearm(Err(IoError::Codec("broken".to_string())));
        assert_eq!(unread, Ok(TimerPlan::from(Some(WAKE_RETRY))));
        let idle = DeliverWakesOperation::rearm(Ok(Delivery::default()));
        assert_eq!(idle, Ok(TimerPlan::default()));
    }

    #[test]
    fn refresh_drain_plans() {
        // More due work runs at once, the next due one at its time; a failure retries soon.
        let result = |has_more_due, next_due_after| ReferenceDrainResult {
            processed: 0,
            succeeded: 0,
            failed: 0,
            has_more_due,
            next_due_after,
        };
        let more = DrainRefreshOperation::rearm(Ok(result(true, None))).unwrap();
        assert_eq!(more.after, Some(Duration::ZERO));
        let due = Some(Duration::from_secs(9));
        let later = DrainRefreshOperation::rearm(Ok(result(false, due))).unwrap();
        assert_eq!(later.after, due);
        let error = ReferenceRefreshError::Refresh("boom".to_string());
        let failed = DrainRefreshOperation::rearm(Err(error));
        assert_eq!(failed.unwrap_err().retry_after, REFRESH_RETRY_AFTER);
    }

    #[test]
    fn capture_drain_plans() {
        // The drain's own delay is kept; a failed drain retries after the capture delay.
        let after = Some(Duration::from_secs(5));
        assert_eq!(
            CaptureDrainOperation::rearm(Ok(after)),
            Ok(TimerPlan::from(after))
        );
        let failed = CaptureDrainOperation::rearm(Err(IoError::Unfinished));
        assert_eq!(failed.unwrap_err().retry_after, CAPTURE_RETRY_AFTER);
    }

    #[test]
    fn terminal_settle_plans() {
        // A pending or failed settle retries; a finished one waits for the next obligation.
        let retry = Ok(TimerPlan::from(Some(SETTLE_RETRY_AFTER)));
        assert_eq!(SettleTerminalsOperation::rearm(Ok(true)), retry);
        let error = LifecycleError::Codec("broken".to_string());
        assert_eq!(SettleTerminalsOperation::rearm(Err(error)), retry);
        let settled = SettleTerminalsOperation::rearm(Ok(false));
        assert_eq!(settled, Ok(TimerPlan::default()));
    }

    #[test]
    fn job_prune_plans() {
        // More due jobs run at once, a later one at its time but within the poll interval.
        let outcome = |has_more, next_due_after| JobPruneOutcome {
            has_more,
            next_due_after,
            ..JobPruneOutcome::default()
        };
        let more = PruneKeepingWork::rearm(Ok(outcome(true, None))).unwrap();
        assert_eq!(more.after, Some(Duration::ZERO));
        let idle = PruneKeepingWork::rearm(Ok(outcome(false, None))).unwrap();
        assert_eq!(idle.after, Some(PRUNE_POLL_AFTER));
        let far = Some(PRUNE_POLL_AFTER * 2);
        let capped = PruneKeepingWork::rearm(Ok(outcome(false, far))).unwrap();
        assert_eq!(capped.after, Some(PRUNE_POLL_AFTER));
        let error = crate::jobs::prune::PruneError("boom".to_string());
        let failed = PruneKeepingWork::rearm(Err(error));
        assert_eq!(failed.unwrap_err().retry_after, PRUNE_RETRY_AFTER);
    }

    #[test]
    fn mirror_repair_plans() {
        // Without a network node the timer only waits; more due repairs run at once.
        let mut waiting = timer_operation(&TaskKey::DrainMirrorRepair, &input()).unwrap();
        let retry = TimerPlan::from(Some(REPAIR_RETRY_AFTER));
        assert_eq!(waiting.first(), Ok(Next::Done(retry)));
        let more = SyncMirrorResult {
            has_more_due: true,
            ..SyncMirrorResult::default()
        };
        let plan = DrainRepairsOperation::rearm(Ok(more)).unwrap();
        assert_eq!(plan.after, Some(Duration::ZERO));
        let error = SyncMirrorError::Mirror("boom".to_string());
        let failed = DrainRepairsOperation::rearm(Err(error));
        assert_eq!(failed.unwrap_err().retry_after, REPAIR_RETRY_AFTER);
    }

    #[test]
    fn usage_publish_plans() {
        // A published run waits for the next change; a failure retries after the debounce.
        let published = PublishUsageOperation::rearm(Ok(PublishedUsage::default()));
        assert_eq!(published, Ok(TimerPlan::default()));
        let error = UsagePublishError::Failed("boom".to_string());
        let failed = PublishUsageOperation::rearm(Err(error));
        assert_eq!(failed.unwrap_err().retry_after, SNAPSHOT_PUBLISH_DEBOUNCE);
        let mut idle = timer_operation(&TaskKey::PublishUsageSnapshots, &input()).unwrap();
        assert_eq!(idle.first(), Ok(Next::Done(TimerPlan::default())));
    }

    #[test]
    fn heartbeat_without_network() {
        // A node without a network still keeps its heartbeat timer armed.
        let mut idle = timer_operation(&TaskKey::PublishNodeInfo, &input()).unwrap();
        let next = TimerPlan::from(Some(INFO_PUBLISH_INTERVAL));
        assert_eq!(idle.first(), Ok(Next::Done(next)));
    }

    #[test]
    fn projection_run_plans() {
        // The run's own delay is kept; a run that broke off retries after the projection delay.
        let more = ProjectionRunOperation::rearm(Ok(Some(Duration::ZERO)));
        assert_eq!(more, Ok(TimerPlan::from(Some(Duration::ZERO))));
        let failed = ProjectionRunOperation::rearm(Err(IoError::Unfinished));
        assert_eq!(failed.unwrap_err().retry_after, PROJECTION_RETRY_AFTER);
    }

    #[test]
    fn replication_key_named() {
        let operation = timer_operation(&TaskKey::DrainReplicationQueue, &input());
        assert!(matches!(
            operation,
            Some(TimerOperation::DrainReplicationQueue(_))
        ));
    }

    #[test]
    fn queue_timers_bulk() {
        // The metadata queues run on the bulk lane; other timers stay on the request lane.
        let materialize = timer_operation(&TaskKey::DrainMaterializationQueue, &input());
        assert!(materialize.unwrap().bulk_lane());
        assert!(
            timer_operation(&TaskKey::DrainPruneQueue, &input())
                .unwrap()
                .bulk_lane()
        );
        assert!(
            !timer_operation(&TaskKey::PruneJobs, &input())
                .unwrap()
                .bulk_lane()
        );
        let failed = PruneRunOperation::rearm(Err(IoError::Unfinished));
        assert_eq!(failed.unwrap_err().retry_after, GRAPH_RETRY_AFTER);
    }

    #[test]
    fn witness_drain_plans() {
        // Only the witness timer copies the cluster facts; left or failed rows retry soon.
        assert!(timer_needs(&TaskKey::DrainWitnessQueue).cluster);
        assert!(!timer_needs(&TaskKey::PruneJobs).cluster);
        let retry = Ok(TimerPlan::from(Some(WITNESS_RETRY_AFTER)));
        assert_eq!(
            WitnessDrainOperation::rearm(Err(IoError::Unfinished)),
            retry
        );
        assert_eq!(
            WitnessDrainOperation::rearm(Ok(false)),
            Ok(TimerPlan::default())
        );
    }

    #[test]
    fn backend_imports_plan() {
        // The next due schedule is kept; a failed run or a node without network waits.
        let due = Some(Duration::from_secs(60));
        assert_eq!(RunDueOperation::rearm(Ok(due)), Ok(TimerPlan::from(due)));
        let failed = RunDueOperation::rearm(Err(IoError::Unfinished));
        assert_eq!(failed, Ok(TimerPlan::default()));
        let mut idle = timer_operation(&TaskKey::RunBackendImports, &input()).unwrap();
        assert_eq!(idle.first(), Ok(Next::Done(TimerPlan::default())));
    }

    #[test]
    fn device_drains_plan() {
        // A broken pass retries after the defer delay, a recheck goes on soon, idle waits.
        type Upload = aruna_ops_data::device::sync::outbox::DrainOutboxOperation;
        let deferred = Upload::rearm(Err(IoError::Unfinished));
        assert_eq!(deferred, Ok(TimerPlan::from(Some(UPLOAD_DEFER_AFTER))));
        let recheck = DrainPublishOperation::rearm(Ok(DrainOutcome::Recheck));
        assert_eq!(recheck, Ok(TimerPlan::from(Some(PUBLISH_CONTINUE_AFTER))));
        let idle = DrainPublishOperation::rearm(Ok(DrainOutcome::Idle));
        assert_eq!(idle, Ok(TimerPlan::default()));
    }

    // A drain that needs only local identity builds no host telemetry, routing or job counts;
    // only the heartbeat reads facts and job counts, and only the materialization drain the cores.
    #[test]
    fn telemetry_only_heartbeat() {
        assert_eq!(
            timer_needs(&TaskKey::DrainNotificationOutbox),
            TimerNeeds::default()
        );
        let heartbeat = timer_needs(&TaskKey::PublishNodeInfo);
        assert!(heartbeat.facts && heartbeat.running && !heartbeat.routing);
        let materialize = timer_needs(&TaskKey::DrainMaterializationQueue);
        assert!(materialize.routing && materialize.cores && !materialize.facts);
        assert_eq!(group_concurrency(7), 4);
        assert_eq!(group_concurrency(0), 1);
    }

    #[test]
    fn renewal_without_network() {
        // A node without a network keeps its renewal armed; a broken run also renews later.
        let mut idle = timer_operation(&TaskKey::PublishRegistration, &input()).unwrap();
        let next = TimerPlan::from(Some(PUBLISH_INTERVAL));
        assert_eq!(idle.first(), Ok(Next::Done(next.clone())));
        assert_eq!(
            RenewalTimerOperation::rearm(Err(IoError::Unfinished)),
            Ok(next)
        );
    }

    #[test]
    fn prune_key_named() {
        let operation = timer_operation(&TaskKey::PruneNotifications, &input());
        assert_eq!(
            operation,
            Some(TimerOperation::PruneNotifications(
                PruneNotificationsOperation::new(1_000, PRUNE_PAGE_SIZE)
            ))
        );
    }

    #[test]
    fn timer_delegates_calls() {
        let mut operation = timer_operation(&TaskKey::PruneNotifications, &input()).unwrap();
        let mut inner = PruneNotificationsOperation::new(1_000, PRUNE_PAGE_SIZE);
        assert_eq!(
            operation.first(),
            timer_turn::<PruneNotificationsOperation>(inner.first())
        );
        assert_eq!(
            operation.transaction(),
            aruna_core::operation::TransactionMode::None
        );
        let drain = timer_operation(&TaskKey::DrainNotificationOutbox, &input());
        assert_eq!(
            drain.unwrap().first(),
            Ok(Next::Done(TimerPlan::from(Some(DELIVERY_RETRY_AFTER))))
        );
    }

    /// The table keeps the wrapped operation's cleanup and conflict decisions.
    #[test]
    fn hooks_are_forwarded() {
        let mut operation = timer_operation(&TaskKey::PruneNotifications, &input()).unwrap();
        assert!(operation.abort().is_empty());
        assert_eq!(operation.on_conflict(1), AfterConflict::Rerun);
        assert_eq!(operation.on_conflict(9), AfterConflict::Fail);
        let frame = postcard::to_allocvec(&NotificationTransportMessage::DeliverBatch {
            records: Vec::new(),
        })
        .unwrap();
        let mut peer = peer_operation(&peer_input(Alpn::Notification, &frame)).unwrap();
        assert_eq!(peer.on_conflict(1), AfterConflict::Rerun);
        assert_eq!(peer.hold_scope(), None);
    }

    #[test]
    fn timer_failure_rearms() {
        let mut operation = timer_operation(&TaskKey::PruneNotifications, &input()).unwrap();
        operation.first().unwrap();
        let failure = operation.next(IoResult::Done).unwrap_err();
        assert_eq!(failure.retry_after, NOTIFICATION_RETRY_AFTER);
        let runner = TimerFailure::from(IoError::Unfinished);
        assert_eq!(runner.retry_after, TIMER_RETRY_AFTER);
    }

    fn peer_input(alpn: Alpn, frame: &[u8]) -> PeerInput {
        peer_request(alpn, PeerRequest::Frame(frame.to_vec()))
    }

    fn peer_request(alpn: Alpn, request: PeerRequest) -> PeerInput {
        let node = crate::tests::locations::node_id(1);
        PeerInput {
            alpn,
            peer: node,
            local_node: node,
            local_realm: RealmId::from_bytes([1; 32]),
            now_ms: 1_000,
            request,
            metadata: MetadataNode::default(),
        }
    }

    // A metadata request names its operation; a run that broke off is answered with its refusal.
    #[test]
    fn metadata_request_named() {
        let message = Box::new(MetadataTransportMessage::ForwardedWriteUnavailable);
        let request = PeerRequest::Metadata {
            message,
            refused: false,
        };
        let operation = peer_operation(&peer_request(Alpn::Metadata, request));
        assert!(matches!(operation, Some(PeerOperation::Metadata(_))));
        let broken = MetadataPeerOperation::answer(Err(IoError::Unfinished));
        let reject = MetadataTransportMessage::Reject(IoError::Unfinished.to_string());
        assert_eq!(broken, Ok(PeerAnswer::Metadata((reject, None))));
    }

    // A heartbeat frame and a manifest request name their operations; a heartbeat is never
    // answered and a failed manifest request is answered with its refusal.
    #[test]
    fn heartbeat_manifest_named() {
        let heartbeat = peer_operation(&peer_input(Alpn::Heartbeat, b"beat"));
        assert!(matches!(heartbeat, Some(PeerOperation::Heartbeat(_))));
        assert!(peer_operation(&peer_input(Alpn::Shard, b"frame")).is_none());
        let request = ShardTransportMessage::ManifestRequest {
            realm_id: RealmId::from_bytes([1; 32]),
            placement: aruna_core::structs::placement::record::PlacementRef::NIL,
        };
        let manifest = peer_operation(&peer_request(Alpn::Shard, PeerRequest::Manifest(request)));
        assert!(matches!(manifest, Some(PeerOperation::Manifest(_))));
        let dropped = Err(crate::node::heartbeat::HeartbeatError::Io(
            IoError::Unfinished,
        ));
        assert_eq!(
            ReceiveHeartbeatOperation::answer(dropped),
            Ok(PeerAnswer::Kept)
        );
        let Ok(PeerAnswer::Manifest(ManifestAnswer::Reject(_))) =
            ServeManifestOperation::answer(Err(IoError::Unfinished))
        else {
            panic!("a failed manifest request is refused");
        };
    }

    // A native request names its answer operation; a job or native run that broke off is still
    // answered, as unavailable.
    #[test]
    fn job_native_answered() {
        let request = NativeReferenceRequest {
            authority: NativeAuthority::Relationship(Ulid::nil()),
            bucket: "source".to_string(),
            key: "data.txt".to_string(),
            version_id: Ulid::nil(),
            head: true,
            range: None,
            disallow_encrypted: false,
            require_bound: false,
        };
        let native = peer_request(Alpn::NativeReference, PeerRequest::Native(request));
        assert!(matches!(
            peer_operation(&native),
            Some(PeerOperation::Native(_))
        ));
        assert!(peer_operation(&peer_input(Alpn::JobControl, b"frame")).is_none());
        let job = JobRequestOperation::answer(Err(IoError::Unfinished));
        let unavailable = JobAnswer::unavailable(IoError::Unfinished);
        assert_eq!(job, Ok(PeerAnswer::Job(unavailable)));
        let Ok(PeerAnswer::Native((NativeReferenceResponse::Rejected(_), None))) =
            NativeAnswerOperation::answer(Err(IoError::Unfinished))
        else {
            panic!("a broken native run is refused");
        };
    }

    // A broken job or native run is answered unavailable; other protocols close the stream.
    #[test]
    fn broken_run_answered() {
        let failure = PeerFailure("broken".to_string());
        let job = PeerAnswer::unavailable(Alpn::JobControl, &failure);
        assert_eq!(job, Some(PeerAnswer::Job(JobAnswer::unavailable(&failure))));
        let native = PeerAnswer::unavailable(Alpn::NativeReference, &failure);
        let Some(PeerAnswer::Native((NativeReferenceResponse::Rejected(_), None))) = native else {
            panic!("a broken native run is refused");
        };
        assert_eq!(PeerAnswer::unavailable(Alpn::Notification, &failure), None);
    }

    #[test]
    fn unconverted_peers_absent() {
        for alpn in Alpn::ALL {
            if !matches!(alpn, Alpn::Notification | Alpn::Heartbeat) {
                assert!(peer_operation(&peer_input(alpn, &[])).is_none());
            }
        }
        let ack = NotificationTransportMessage::WatchEventsAck { written: 0 };
        let frame = postcard::to_allocvec(&ack).unwrap();
        assert!(peer_operation(&peer_input(Alpn::Notification, &frame)).is_none());
        let list = NotificationTransportMessage::ListWatches {
            owner: crate::tests::notifications::user(1, 2),
        };
        let frame = postcard::to_allocvec(&list).unwrap();
        assert!(matches!(
            peer_operation(&peer_input(Alpn::Notification, &frame)),
            Some(PeerOperation::ServeInbox(_))
        ));
        assert!(peer_operation(&peer_input(Alpn::Notification, &[0xff])).is_none());
    }

    #[test]
    fn delivery_frame_named() {
        let delivery = NotificationTransportMessage::DeliverBatch {
            records: Vec::new(),
        };
        let frame = postcard::to_allocvec(&delivery).unwrap();
        let mut operation = peer_operation(&peer_input(Alpn::Notification, &frame)).unwrap();
        let Ok(Next::Done(PeerAnswer::Frame(answer))) = operation.first() else {
            panic!("an empty batch is answered");
        };
        let decoded: NotificationTransportMessage = postcard::from_bytes(&answer).unwrap();
        assert_eq!(
            decoded,
            NotificationTransportMessage::Reject("empty batch".to_string())
        );
    }
}
