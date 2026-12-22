//! Tests that durable outbox and placement timers are restored and rearmed after a restart.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::OperationsTaskHandler;
use super::support::*;
use super::*;
use crate::tasks::incoming::outbox::drive_sync_drain;
use aruna_clock::unix_timestamp_millis;
use aruna_core::effects::Effect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::effect_adapters::task::change_timer;
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_runner::testing::{RecordingTaskHandler, freeze_clock};
use aruna_scheduler::TaskHandle;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn restore_document_records() {
    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let record = aruna_ops_identity::sync::outbox::record::new_identified_record(
        ulid::Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        DocumentOutboxEvent::Upsert {
            bytes: b"restore durable work".to_vec(),
            change: change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    write_outbox_record(&storage, &record).await;

    let restored_key = restore_document_key(&storage).await;

    assert_eq!(restored_key, TaskKey::DrainSyncOutbox);
}

#[tokio::test(start_paused = true)]
async fn restore_document_timer() {
    let _clock = freeze_clock();
    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let record = aruna_ops_identity::sync::outbox::record::new_identified_record(
        ulid::Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        DocumentOutboxEvent::Upsert {
            bytes: b"restore durable work".to_vec(),
            change: change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    write_outbox_record(&storage, &record).await;

    let task_handle = TaskHandle::new();
    match task_handle
        .send_effect(Effect::Task(TaskEffect::ResetTimer {
            key: TaskKey::DrainSyncOutbox,
            after: Duration::from_secs(3600),
        }))
        .await
    {
        Event::Task(TaskEvent::TimerScheduled { .. }) => {}
        other => panic!("unexpected timer schedule event: {other:?}"),
    }

    restore_outbox_timers(&storage, &task_handle).await;

    let TaskEvent::TimerScheduled { after, .. } = task_handle
        .schedule_idle_timer(TaskKey::DrainSyncOutbox, Duration::ZERO)
        .await
    else {
        panic!("expected timer schedule event");
    };
    assert_eq!(
        after,
        Duration::from_secs(3600),
        "durable rearm must preserve the active backoff deadline"
    );
}

#[tokio::test]
async fn installed_fence() {
    let _clock = freeze_clock();
    let InstalledHarness {
        _dir,
        task_handle,
        context,
        handler,
        mut completed,
        net,
        ..
    } = installed_setup().await;

    drive_sync_drain(context.clone()).await;
    assert!(recv_progress(&mut completed).await);
    {
        let rotation = handler.kept_rotation();
        assert_eq!(rotation.totals.examined, 1);
        assert!(rotation.cursor.is_some());
        assert_eq!(rotation.continuations, 1);
    }
    assert_eq!(
        scheduled_after(&task_handle).await,
        OUTBOX_CONTINUATION_AFTER
    );
    assert!(completed.try_recv().is_err());

    drive_sync_drain(context.clone()).await;
    assert_eq!(
        scheduled_after(&task_handle).await,
        OUTBOX_CONTINUATION_AFTER
    );
    assert!(completed.try_recv().is_err());

    drive_sync_drain(context).await;
    assert_eq!(
        scheduled_after(&task_handle).await,
        OUTBOX_CONTINUATION_AFTER
    );
    assert!(completed.try_recv().is_err());

    shutdown_net(&net).await;
}

#[tokio::test]
async fn installed_continues() {
    let _clock = freeze_clock();
    let InstalledHarness {
        _dir,
        storage,
        net,
        context,
        mut completed,
        ..
    } = installed_setup().await;

    drive_sync_drain(context).await;
    assert!(recv_progress(&mut completed).await);
    // Tokio rounds a timer deadline up to the next millisecond, so the clock
    // has to pass the interval rather than land exactly on it.
    tokio::time::advance(OUTBOX_CONTINUATION_AFTER + Duration::from_millis(1)).await;
    assert!(recv_progress(&mut completed).await);
    assert!(completed.try_recv().is_err());
    assert!(
        read_outbox_records(&storage, &[], None, 4)
            .await
            .expect("read drained records")
            .records
            .is_empty()
    );

    shutdown_net(&net).await;
}

#[tokio::test]
async fn drain_keeps_timer() {
    let temp_dir = tempdir().expect("temp dir");
    let storage = FjallStorage::open(temp_dir.path().to_str().expect("storage opens"))
        .expect("storage opens");
    let record = aruna_ops_identity::sync::outbox::record::new_identified_record(
        ulid::Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        DocumentOutboxEvent::Upsert {
            bytes: b"direct fence".to_vec(),
            change: change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    write_outbox_record(&storage, &record).await;

    let task_handle = TaskHandle::new();
    let (seen_tx, mut seen_rx) = mpsc::channel(1);
    task_handle
        .set_inbound_handler(Arc::new(RecordingTaskHandler { seen: seen_tx }))
        .await;
    match task_handle
        .send_effect(Effect::Task(TaskEffect::ResetTimer {
            key: TaskKey::DrainSyncOutbox,
            after: Duration::from_secs(3600),
        }))
        .await
    {
        Event::Task(TaskEvent::TimerScheduled { .. }) => {}
        other => panic!("unexpected timer schedule event: {other:?}"),
    }

    drive_sync_drain(Arc::new(DriverContext {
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
    }))
    .await;

    assert!(
        tokio::time::timeout(Duration::from_millis(50), seen_rx.recv())
            .await
            .is_err(),
        "the direct fence must not replace the active timer"
    );
    let TaskEvent::TimerScheduled { after, .. } = task_handle
        .schedule_idle_timer(TaskKey::DrainSyncOutbox, Duration::ZERO)
        .await
    else {
        panic!("expected timer schedule event");
    };
    assert!(after > Duration::from_secs(3000));
}

/// Finishes one synced batch through its operation, as the outbox drain does.
async fn finish_batch(
    handler: &OperationsTaskHandler,
    record_keys: Vec<Vec<u8>>,
    requested: Vec<DocumentTarget>,
    synced: Event,
    outcome: DrainSyncOutcome,
) -> DrainSyncOutcome {
    use aruna_ops_work::node::outbox::finish_batch::FinishBatchOperation;

    let context = handler.context.as_ref();
    let (serving, generation) = (context.node_and_realm(), ulid::Ulid::generate());
    let batch = (record_keys, requested);
    let finish = FinishBatchOperation::new(serving, generation, batch, synced, outcome);
    let finished = drive(finish, context).await.expect("the batch finishes");
    finished.outcome
}

#[tokio::test]
async fn outbox_sync_retry() {
    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let context = Arc::new(DriverContext {
        storage_handle: storage.clone(),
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
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());
    let record = aruna_ops_identity::sync::outbox::record::new_identified_record(
        ulid::Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        DocumentOutboxEvent::Upsert {
            bytes: b"retained work".to_vec(),
            change: change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    let key = outbox_key(&record).to_vec();

    write_outbox_record(&storage, &record).await;

    let outcome = finish_batch(
        &handler,
        vec![key.clone()],
        Vec::new(),
        Event::Net(NetEvent::DocumentSync(DocumentNetEvent::Error {
            target: Some(Box::new(record.target.clone())),
            error: "only 1/2 peers synced".to_string(),
        })),
        DrainSyncOutcome::default(),
    )
    .await;

    assert!(outcome.retry_needed);
    let retained = read_outbox_record(&storage, &key)
        .await
        .expect("outbox record reads");
    assert_eq!(retained, Some(record));
}

#[tokio::test]
async fn retained_outbox_timer() {
    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let context = Arc::new(DriverContext {
        storage_handle: storage.clone(),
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
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());
    let record = aruna_ops_identity::sync::outbox::record::new_identified_record(
        ulid::Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        DocumentOutboxEvent::Upsert {
            bytes: b"retry after restart".to_vec(),
            change: change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    let key = outbox_key(&record).to_vec();
    write_outbox_record(&storage, &record).await;

    let outcome = finish_batch(
        &handler,
        vec![key.clone()],
        Vec::new(),
        Event::Net(NetEvent::DocumentSync(DocumentNetEvent::Error {
            target: Some(Box::new(record.target.clone())),
            error: "sync failed before all peers acknowledged".to_string(),
        })),
        DrainSyncOutcome::default(),
    )
    .await;
    assert!(outcome.retry_needed);
    assert_eq!(
        read_outbox_record(&storage, &key)
            .await
            .expect("outbox record reads"),
        Some(record)
    );

    let restored_key = restore_document_key(&storage).await;
    assert_eq!(restored_key, TaskKey::DrainSyncOutbox);
}

// The outbox runs the follow-ups its applies stored and owns none itself: a graph cleanup that
// storage refuses keeps its queued obligation for the drain, with no write after the apply.
#[tokio::test]
async fn refused_cleanup_kept() {
    use aruna_core::document::{
        AppliedStep, AppliedSync, DocumentReconcileResult, applied_sync_entry,
    };
    use aruna_core::events::StorageEvent;
    use aruna_core::keyspaces::{APPLIED_SYNC_KEYSPACE, PRUNE_JOB_KEYSPACE};
    use aruna_test_harness::metadata::refusing;

    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let realm_id = RealmId::from_bytes([65u8; 32]);
    let tombstone = GraphLifecycleRecord::deleted(
        "urn:graph:tombstone-kept".to_string(),
        realm_id,
        Ulid::from_parts(21, 1),
        Ulid::from_parts(21, 2),
        3,
    );
    let queued = AppliedSync {
        id: Ulid::from_parts(22, 1),
        node_id: node(1),
        realm_id: Some(realm_id),
        result: DocumentReconcileResult {
            metadata_graph_tombstones: vec![tombstone.clone()],
            ..DocumentReconcileResult::default()
        },
        next: AppliedStep::Metadata,
    };
    let (space, key, value) = applied_sync_entry(&queued).expect("row encodes");
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: space,
            key,
            value,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected write event: {other:?}"),
    }
    let context = Arc::new(DriverContext {
        storage_handle: refusing(storage.clone(), PRUNE_JOB_KEYSPACE),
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
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());

    finish_batch(
        &handler,
        Vec::new(),
        Vec::new(),
        Event::Net(NetEvent::DocumentSync(
            DocumentNetEvent::DocumentsReconciled {
                applied: 1,
                targets: Vec::new(),
                metadata_create_events: Vec::new(),
                metadata_graph_tombstones: vec![tombstone.clone()],
                failed: None,
            },
        )),
        DrainSyncOutcome::default(),
    )
    .await;

    assert!(read_graph_jobs(&storage).await.is_empty());
    let rows = storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: APPLIED_SYNC_KEYSPACE,
            prefix: None,
            start: None,
            limit: 16,
            txn_id: None,
        })
        .await;
    let values = match rows {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values,
        other => panic!("unexpected storage event: {other:?}"),
    };
    let applied: Vec<AppliedSync> = (values.iter())
        .map(|(_, value)| AppliedSync::from_bytes(value.as_ref()).expect("row decodes"))
        .collect();
    assert_eq!(applied, vec![queued]);
}

// An applied drain that asks for a retry keeps a live wake when its timer cannot be stored: the
// fired timer's row is gone, and the applied rows wait on that wake.
#[tokio::test]
async fn applied_retry_kept() {
    use aruna_core::document::{
        AppliedStep, AppliedSync, DocumentReconcileResult, applied_sync_entry,
    };
    use aruna_ops_work::node::applied_drain::APPLIED_RETRY_AFTER;
    use aruna_test_harness::metadata::refusing;

    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    // A logged create the projection cannot read fails the follow-up at its projection wake.
    let result = DocumentReconcileResult {
        targets: vec![DocumentTarget::MetadataCreateEvent {
            document_id: Ulid::from_parts(31, 1),
            event_id: Ulid::from_parts(31, 2),
        }],
        ..DocumentReconcileResult::default()
    };
    let applied = AppliedSync {
        id: Ulid::from_parts(31, 3),
        node_id: node(31),
        realm_id: None,
        result,
        next: AppliedStep::Metadata,
    };
    let row = applied_sync_entry(&applied).expect("row encodes");
    aruna_runner::testing::write_entries(&storage, vec![row]).await;
    let task_handle = TaskHandle::new();
    let context = Arc::new(DriverContext {
        storage_handle: refusing(storage.clone(), TASK_TIMER_KEYSPACE),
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
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());

    handler.run_trigger(TaskKey::DrainAppliedSync).await;

    let shorten = TaskEffect::ShortenTimer {
        key: TaskKey::DrainAppliedSync,
        after: Duration::from_secs(10_000),
    };
    let Event::Task(TaskEvent::TimerScheduled { after, .. }) =
        task_handle.send_effect(Effect::Task(shorten)).await
    else {
        panic!("expected timer scheduled");
    };
    assert!(
        after <= APPLIED_RETRY_AFTER,
        "the retry stays armed in memory"
    );
}

// A converted timer whose rearm cannot be stored keeps a live wake, as a backend import does
// after an accepted rule, so its work does not stop until the node restarts.
#[tokio::test]
async fn refused_rearm_kept() {
    use aruna_ops_work::jobs::PRUNE_POLL_AFTER;
    use aruna_test_harness::metadata::refusing;

    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let task_handle = TaskHandle::new();
    let context = Arc::new(DriverContext {
        storage_handle: refusing(storage, TASK_TIMER_KEYSPACE),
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
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());

    handler.run_trigger(TaskKey::PruneJobs).await;

    let shorten = TaskEffect::ShortenTimer {
        key: TaskKey::PruneJobs,
        after: PRUNE_POLL_AFTER * 2,
    };
    let Event::Task(TaskEvent::TimerScheduled { after, .. }) =
        task_handle.send_effect(Effect::Task(shorten)).await
    else {
        panic!("expected timer scheduled");
    };
    assert!(after <= PRUNE_POLL_AFTER, "the rearm stays armed in memory");
}

/// A handler on storage that refuses timer rows, with its task handle.
fn refusing_handler() -> (tempfile::TempDir, OperationsTaskHandler, TaskHandle) {
    use aruna_test_harness::metadata::refusing;

    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let task_handle = TaskHandle::new();
    let context = Arc::new(DriverContext {
        storage_handle: refusing(storage, TASK_TIMER_KEYSPACE),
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
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());
    (temp_dir, handler, task_handle)
}

/// The deadline the scheduler holds for `key`, read by asking it to shorten to `probe`.
async fn armed_after(task_handle: &TaskHandle, key: TaskKey, probe: Duration) -> Duration {
    let shorten = TaskEffect::ShortenTimer { key, after: probe };
    let Event::Task(TaskEvent::TimerScheduled { after, .. }) =
        task_handle.send_effect(Effect::Task(shorten)).await
    else {
        panic!("expected timer scheduled");
    };
    after
}

// A registry renewal whose row cannot be stored stays armed in memory, so the lease is renewed
// once storage recovers instead of expiring.
#[tokio::test]
async fn renewal_rearm_kept() {
    use aruna_core::federation::PUBLISH_INTERVAL;

    let (_temp_dir, handler, task_handle) = refusing_handler();
    let key = TaskKey::PublishRegistration;
    handler.run_trigger(key.clone()).await;
    let after = armed_after(&task_handle, key, PUBLISH_INTERVAL * 2).await;
    assert!(
        after <= PUBLISH_INTERVAL,
        "the renewal stays armed in memory"
    );
}

// A prompt publication a settings change armed while the renewal ran stays: the run's rearm
// never postpones it to the full interval, in the scheduler or in its row.
#[tokio::test]
async fn renewal_keeps_prompt() {
    use aruna_core::federation::PUBLISH_INTERVAL;
    use aruna_storage::task_timers::read_timer;

    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let task_handle = TaskHandle::new();
    let context = Arc::new(DriverContext {
        storage_handle: storage.clone(),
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
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());
    let key = TaskKey::PublishRegistration;
    let prompt = TaskEffect::ShortenTimer {
        key: key.clone(),
        after: Duration::from_secs(5),
    };
    change_timer(&storage, Some(&task_handle), prompt, false).await;
    handler.run_trigger(key.clone()).await;
    let after = armed_after(&task_handle, key.clone(), PUBLISH_INTERVAL).await;
    assert!(after <= Duration::from_secs(5), "the prompt stays armed");
    let row = read_timer(&storage, &key).await.expect("reads");
    let limit = aruna_clock::unix_timestamp_millis() + 5_000;
    assert!(row.is_some_and(|row| row.due_unix_millis <= limit));
}

// A prompt publication already due when a stop ended its wake keeps its row: the renewal that
// still runs rearms around it, and the next boot restores the prompt deadline.
#[tokio::test]
async fn stopped_prompt_restored() {
    use aruna_core::federation::PUBLISH_INTERVAL;
    use aruna_storage::task_timers::{persist_task_effect, read_timer};

    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let context = Arc::new(DriverContext {
        storage_handle: storage.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());
    let key = TaskKey::PublishRegistration;
    let prompt = TaskEffect::ResetTimer {
        key: key.clone(),
        after: Duration::from_secs(5),
    };
    persist_task_effect(&storage, &prompt)
        .await
        .expect("timer persists");
    let before = read_timer(&storage, &key).await.expect("reads");
    handler.run_trigger(key.clone()).await;
    assert_eq!(read_timer(&storage, &key).await.expect("reads"), before);

    let booted = TaskHandle::new();
    let restored = crate::tasks::task_persistence::restore_task_timers(&storage, &booted, None);
    assert!(restored.await.is_ok());
    let after = armed_after(&booted, key, PUBLISH_INTERVAL).await;
    assert!(
        after <= Duration::from_secs(5),
        "the prompt deadline is restored"
    );
}

// The backend import pass armed at start stays armed in memory when its row cannot be stored,
// so rules without a restored wake still run.
#[tokio::test]
async fn startup_imports_kept() {
    let (_temp_dir, handler, task_handle) = refusing_handler();
    let (seen_tx, mut seen_rx) = mpsc::channel(1);
    task_handle
        .set_inbound_handler(Arc::new(RecordingTaskHandler { seen: seen_tx }))
        .await;
    handler.arm_backend_imports().await;
    let fired = tokio::time::timeout(Duration::from_secs(5), seen_rx.recv()).await;
    assert_eq!(fired.ok().flatten(), Some(TaskKey::RunBackendImports));
}

// A timer change waits while another change of the same key holds it, so its row and the
// scheduler take both changes in one order.
#[tokio::test]
async fn timer_change_waits() {
    use aruna_storage::task_timers::{hold_change, read_timer};

    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let context = Arc::new(DriverContext {
        storage_handle: storage.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());
    let key = TaskKey::RefreshBlobHolders;
    let other = TaskEffect::ResetTimer {
        key: key.clone(),
        after: Duration::from_secs(5),
    };
    let held = hold_change(&other).await;

    let rearm = handler.reschedule_timer(key.clone(), Duration::from_secs(60));
    tokio::pin!(rearm);
    assert!(
        tokio::time::timeout(Duration::ZERO, &mut rearm)
            .await
            .is_err()
    );
    assert!(
        read_timer(&storage, &key)
            .await
            .expect("timer reads")
            .is_none()
    );

    drop(held);
    assert!(rearm.await);
    assert!(
        read_timer(&storage, &key)
            .await
            .expect("timer reads")
            .is_some()
    );
}

#[tokio::test]
async fn drain_reconcile_wakes() {
    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let realm_id = RealmId::from_bytes([44u8; 32]);
    let net = NetHandle::new(
        NetConfig {
            realm_id,
            ..aruna_runner::testing::local_net()
        },
        storage.clone(),
    )
    .await
    .expect("net handle");
    let mut revisions = net.subscribe_dashboard_changes();
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: Some(net.clone()),
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());

    let outcome = finish_batch(
        &handler,
        Vec::new(),
        vec![DocumentTarget::RealmConfig { realm_id }],
        Event::Net(NetEvent::DocumentSync(
            DocumentNetEvent::DocumentsReconciled {
                applied: 0,
                targets: Vec::new(),
                metadata_create_events: Vec::new(),
                metadata_graph_tombstones: Vec::new(),
                failed: None,
            },
        )),
        DrainSyncOutcome::default(),
    )
    .await;

    assert!(!outcome.retry_needed);
    tokio::time::timeout(Duration::from_secs(2), revisions.changed())
        .await
        .expect("dashboard revision arrives")
        .expect("channel open");
    assert_eq!(*revisions.borrow_and_update(), 1);
    net.shutdown().await;
}

#[tokio::test]
async fn drain_reconcile_summary() {
    use aruna_core::keyspaces::{NODE_STATS_KEYSPACE, USAGE_STATS_KEYSPACE};
    use aruna_core::structs::storage::usage::{
        NodeUsageSnapshot, SUMMARY_GLOBAL_KEY, UsageCounters, global_shard_key, usage_global_key,
    };
    use aruna_p2p::NetHandle;
    use aruna_p2p::config::NetConfig;

    async fn write_stat(
        storage: &aruna_storage::storage::handle::StorageHandle,
        key_space: &'static str,
        key: Vec<u8>,
        value: Vec<u8>,
    ) {
        match storage
            .send_effect(Effect::Storage(StorageEffect::Write {
                key_space,
                key: key.into(),
                value: value.into(),
                txn_id: None,
            }))
            .await
        {
            Event::Storage(StorageEvent::WriteResult { .. }) => {}
            other => panic!("unexpected write event: {other:?}"),
        }
    }

    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let realm_id = RealmId::from_bytes([44u8; 32]);
    let net = NetHandle::new(
        NetConfig {
            realm_id,
            ..aruna_runner::testing::local_net()
        },
        storage.clone(),
    )
    .await
    .expect("net handle");
    let remote = node(2);

    // Local global counters (10) plus a remote node's snapshot (5) should sum
    // to 15 in the refreshed realm summary cache.
    write_stat(
        &storage,
        USAGE_STATS_KEYSPACE,
        global_shard_key(0),
        UsageCounters {
            logical_bytes: 10,
            ..Default::default()
        }
        .to_bytes()
        .unwrap(),
    )
    .await;
    write_stat(
        &storage,
        NODE_STATS_KEYSPACE,
        usage_global_key(remote),
        NodeUsageSnapshot {
            node_id: remote,
            counters: UsageCounters {
                logical_bytes: 5,
                ..Default::default()
            },
            replicas: Default::default(),
            revisions: Default::default(),
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    let context = Arc::new(DriverContext {
        storage_handle: storage.clone(),
        net_handle: Some(net.clone()),
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());

    let outcome = finish_batch(
        &handler,
        Vec::new(),
        Vec::new(),
        Event::Net(NetEvent::DocumentSync(
            DocumentNetEvent::DocumentsReconciled {
                applied: 1,
                targets: vec![DocumentTarget::NodeUsage {
                    realm_id,
                    node_id: remote,
                    group_id: None,
                }],
                metadata_create_events: Vec::new(),
                metadata_graph_tombstones: Vec::new(),
                failed: None,
            },
        )),
        DrainSyncOutcome::default(),
    )
    .await;

    assert!(!outcome.retry_needed);
    let summary = match storage
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: NODE_STATS_KEYSPACE,
            key: SUMMARY_GLOBAL_KEY.to_vec().into(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value,
        other => panic!("unexpected read event: {other:?}"),
    };
    let summary = summary.expect("realm usage summary refreshed by drain reconcile");
    assert_eq!(
        UsageCounters::from_bytes(summary.as_ref())
            .unwrap()
            .logical_bytes,
        15
    );

    net.shutdown().await;
}

#[tokio::test]
async fn drain_reconcile_config() {
    use aruna_core::keyspaces::NODE_STATS_KEYSPACE;
    use aruna_core::structs::storage::usage::{SUMMARY_GLOBAL_KEY, UsageCounters};
    use aruna_p2p::NetHandle;
    use aruna_p2p::config::NetConfig;

    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    let realm_id = RealmId::from_bytes([45u8; 32]);
    let net = NetHandle::new(
        NetConfig {
            realm_id,
            ..aruna_runner::testing::local_net()
        },
        storage.clone(),
    )
    .await
    .expect("net handle");
    match storage
        .send_effect(Effect::Storage(StorageEffect::Write {
            key_space: NODE_STATS_KEYSPACE,
            key: SUMMARY_GLOBAL_KEY.to_vec().into(),
            value: UsageCounters {
                logical_bytes: 99,
                ..Default::default()
            }
            .to_bytes()
            .unwrap()
            .into(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected write event: {other:?}"),
    }

    let context = Arc::new(DriverContext {
        storage_handle: storage.clone(),
        net_handle: Some(net.clone()),
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let handler = OperationsTaskHandler::new(context, JobsRuntime::new());

    let outcome = finish_batch(
        &handler,
        Vec::new(),
        vec![DocumentTarget::RealmConfig { realm_id }],
        Event::Net(NetEvent::DocumentSync(
            DocumentNetEvent::DocumentsReconciled {
                applied: 0,
                targets: Vec::new(),
                metadata_create_events: Vec::new(),
                metadata_graph_tombstones: Vec::new(),
                failed: None,
            },
        )),
        DrainSyncOutcome::default(),
    )
    .await;

    assert!(!outcome.retry_needed);
    match storage
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: NODE_STATS_KEYSPACE,
            key: SUMMARY_GLOBAL_KEY.to_vec().into(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value: None, .. }) => {}
        other => panic!("expected summary cache to be cleared, got {other:?}"),
    }

    net.shutdown().await;
}

async fn restore_document_key(storage: &aruna_storage::storage::handle::StorageHandle) -> TaskKey {
    let task_handle = TaskHandle::new();
    let (seen_tx, mut seen_rx) = mpsc::channel(1);
    task_handle
        .set_inbound_handler(Arc::new(RecordingTaskHandler { seen: seen_tx }))
        .await;

    restore_outbox_timers(storage, &task_handle).await;

    tokio::time::timeout(Duration::from_secs(1), seen_rx.recv())
        .await
        .expect("restored drain timer should fire")
        .expect("recording handler should receive timer key")
}

#[tokio::test]
async fn placement_storage_rearms() {
    let realm_id = RealmId::from_bytes([43u8; 32]);
    let node_id = node(7);
    let key = TaskKey::SyncPlacements { realm_id, node_id };
    let temp_dir = tempdir().expect("temp dir");
    let storage =
        FjallStorage::open(temp_dir.path().to_str().expect("temp path")).expect("storage opens");
    match storage
        .send_effect(Effect::Storage(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: ByteView::from(realm_id.as_bytes().to_vec()),
            value: ByteView::from(b"malformed config".to_vec()),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected realm config write: {other:?}"),
    }

    let task_handle = TaskHandle::new();
    let context = Arc::new(DriverContext {
        storage_handle: storage.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(task_handle),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });

    let before_ms = unix_timestamp_millis();
    OperationsTaskHandler::new(context, JobsRuntime::new())
        .handle_timer(key.clone())
        .await;
    let after_ms = unix_timestamp_millis();

    let persisted = match storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: TASK_TIMER_KEYSPACE,
            prefix: None,
            start: None,
            limit: 2,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values,
        other => panic!("unexpected timer iter result: {other:?}"),
    };
    assert_eq!(persisted.len(), 1, "one retry timer must be persisted");
    let timer: aruna_core::task::PersistedTaskTimer =
        postcard::from_bytes(&persisted[0].1).expect("persisted timer decodes");
    assert_eq!(timer.key, key);
    let retry_ms =
        aruna_ops_identity::sync::shard_placement::PLACEMENT_RETRY_AFTER.as_millis() as u64;
    assert!(timer.due_unix_millis >= before_ms.saturating_add(retry_ms));
    assert!(timer.due_unix_millis <= after_ms.saturating_add(retry_ms));
}
