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
use aruna_core::structs::execution::job::identity::JobState;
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
use crate::notifications::move_inbox::{MOVE_RETRY_AFTER, MoveInboxOperation};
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

/// Runs `$body` with the operation of each `TimerOperation` variant bound to `$operation`.
macro_rules! each_timer {
    ($self:expr, $operation:ident => $body:expr) => {
        match $self {
            TimerOperation::DrainNotificationOutbox($operation) => $body,
            TimerOperation::PruneNotifications($operation) => $body,
            TimerOperation::MoveInboxes($operation) => $body,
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

/// The operation of one timer run. Its output is when the timer runs again and what it keeps;
/// the shell persists and arms that timer and stores the memory.
#[derive(Clone, Debug, PartialEq)]
pub enum TimerOperation {
    DrainNotificationOutbox(DrainOutboxOperation),
    PruneNotifications(PruneNotificationsOperation),
    MoveInboxes(MoveInboxOperation),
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

/// The operation that runs when `key` fires, or `None` while the key is not converted.
pub fn timer_operation(key: &TaskKey, input: &TimerInput) -> Option<TimerOperation> {
    match key {
        TaskKey::DrainNotificationOutbox => Some(TimerOperation::DrainNotificationOutbox(
            DrainOutboxOperation::new(input.local_node, input.now_ms),
        )),
        TaskKey::PruneNotifications => Some(TimerOperation::PruneNotifications(
            PruneNotificationsOperation::new(input.now_ms, PRUNE_PAGE_SIZE),
        )),
        TaskKey::MoveInboxes => Some(TimerOperation::MoveInboxes(MoveInboxOperation::new(
            input.local_node,
            input.now_ms,
        ))),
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
            PruneRunsOperation::new(input.now_ms)
                .with_serving(input.serving)
                .with_cursors(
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

fn timer_first<O: TimerRun>(operation: &mut O) -> Result<Next<TimerPlan>, TimerFailure> {
    timer_turn::<O>(operation.first())
}

fn timer_next<O: TimerRun>(
    operation: &mut O,
    result: IoResult,
) -> Result<Next<TimerPlan>, TimerFailure> {
    timer_turn::<O>(operation.next(result))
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
            // A cancel ends the run of its job itself.
            given_up: (drained.terminal.into_iter())
                .filter(|job| job.state != JobState::Cancelled)
                .collect(),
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

impl TimerRun for MoveInboxOperation {
    fn rearm(result: Result<Self::Output, Self::Error>) -> Result<TimerPlan, TimerFailure> {
        let after = result.map_err(|error| TimerFailure {
            retry_after: MOVE_RETRY_AFTER,
            reason: error.to_string(),
        })?;
        Ok(TimerPlan::from(Some(after)))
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
                Ok(NotificationTransportMessage::MoveInbox { records }) => {
                    let operation = DeliverBatchOperation::moved(deliver, records);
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

fn peer_first<O: PeerRun>(operation: &mut O) -> Result<Next<PeerAnswer>, PeerFailure> {
    peer_turn::<O>(operation.first())
}

fn peer_next<O: PeerRun>(
    operation: &mut O,
    result: IoResult,
) -> Result<Next<PeerAnswer>, PeerFailure> {
    peer_turn::<O>(operation.next(result))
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

#[cfg(test)]
#[path = "triggers_tests.rs"]
mod tests;
