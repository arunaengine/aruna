//! Tests which operation each timer key and peer frame maps to, and which stay unconverted.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::jobs::drain::{DrainError, JobDrainResult};
use crate::jobs::lifecycle::LifecycleError;
use crate::jobs::prune::JobPruneOutcome;
use crate::jobs::workflow::fixtures::claimed;
use aruna_core::native_reference::NativeAuthority;
use aruna_core::structs::execution::job::identity::JobState;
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
    let ended = |state: JobState| {
        let mut job = claimed();
        job.state = state;
        job
    };
    let later = JobDrainResult {
        next_due_after: due,
        terminal: vec![ended(JobState::Cancelled), ended(JobState::Indeterminate)],
        ..JobDrainResult::default()
    };
    let plan = DrainJobsOperation::rearm(Ok(later)).unwrap();
    assert_eq!(plan.after, due);
    let handed = TimerHandoff::StartJobs {
        claimed: Vec::new(),
        lost_attempts: Vec::new(),
        given_up: vec![ended(JobState::Indeterminate)],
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
        aruna_core::operation::TransactionMode::Separate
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
