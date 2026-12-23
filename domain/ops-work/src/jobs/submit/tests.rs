//! Tests job submission: dedup reads, stored retention, source runs and upload claims.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{JOB_INDEX_KEYSPACE, JOB_KEYSPACE, SCHEDULE_INDEX_KEYSPACE};
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::input::{
    ComputeResources, ExecutionSpec, ImportMetadataTarget, ImportRoCrateSource, ImportRoCrateSpec,
    ImportRoCrateTarget, RoCrateLimits,
};
use aruna_core::structs::execution::job::local::encode_dedup_value;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::FIRST_GRANTABLE_HANDLE;
use aruna_core::structs::storage::backend_import::BackendImportSpec;
use aruna_core::structured_id::{BucketId, PlacementHandle};
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::jobs::read_job_record;
use byteview::ByteView;
use ulid::Ulid;

fn node_id(seed: u8) -> NodeId {
    let mut seed_bytes = [0u8; 32];
    seed_bytes[0] = seed;
    iroh::SecretKey::from_bytes(&seed_bytes).public()
}

fn context(storage: StorageHandle) -> DriverContext {
    DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    }
}

fn operation(spec: SubmitJobSpec) -> SubmitJobOperation {
    let job_id = aruna_ops_identity::testing::fresh_job_id(
        PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap(),
        BucketId::new(0).unwrap(),
    )
    .unwrap();
    SubmitJobOperation::new(spec, job_id)
}

// A plain job writes its rows without a transaction, then kicks the drain after them.
#[test]
fn plain_job_writes() {
    let mut operation = operation(spec(None));
    assert_eq!(operation.transaction(), TransactionMode::Separate);
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    let Ok(Next::Then { output, calls }) = operation.next(IoResult::Done) else {
        panic!("the write ends the submit");
    };
    assert!(output.created);
    assert_eq!(
        calls,
        vec![IoCall::Effect(Box::new(schedule_drain_effect()))]
    );
}

// A deduplicated job reads its dedup row first, in a write transaction that reruns on conflict.
#[test]
fn dedup_reads_first() {
    let mut operation = operation(spec(Some(b"key".to_vec())));
    assert_eq!(operation.transaction(), TransactionMode::Write);
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 1));
    assert_eq!(operation.on_conflict(9), AfterConflict::Rerun);
    assert!(matches!(
        operation.next(IoResult::Done),
        Err(SubmitJobError::UnexpectedEvent(_))
    ));
}

fn spec(dedup_key: Option<Vec<u8>>) -> SubmitJobSpec {
    SubmitJobSpec {
        payload: JobPayload::Probe {
            steps: 2,
            step_sleep_ms: 0,
            fail_at: None,
            panic_at: None,
            cleanup_marker: None,
        },
        created_by: UserId::new(Ulid::from_bytes([2u8; 16]), RealmId([1u8; 32])),
        owner_node_id: node_id(7),
        dedup_key,
        now_ms: 1_000,
        retention_ms: aruna_core::structs::execution::job::identity::RETENTION_MS,
        workspace_mode: WorkspaceMode::None,
        workspace_bucket: None,
        active_cap: None,
    }
}

fn execution_payload() -> JobPayload {
    JobPayload::Execution(ExecutionSpec {
        group_id: Ulid::from_bytes([3; 16]),
        name: None,
        description: None,
        tags: Default::default(),
        image: "alpine:3".to_string(),
        entrypoint: None,
        command: Vec::new(),
        workdir: None,
        env: Default::default(),
        resources: ComputeResources::default(),
        executor_constraint: None,
        backend: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        target_node_id: None,
        table_job: None,
    })
}

fn rocrate_spec(limit: u32, dedup_key: Option<Vec<u8>>) -> SubmitJobSpec {
    let base = spec(dedup_key);
    let limits = RoCrateLimits {
        max_active_jobs: limit,
        ..RoCrateLimits::default()
    };
    SubmitJobSpec {
        payload: JobPayload::ImportRoCrate(ImportRoCrateSpec {
            auth_context: AuthContext {
                user_id: base.created_by,
                realm_id: RealmId([1u8; 32]),
                path_restrictions: None,
                session: None,
            },
            source: ImportRoCrateSource::Upload {
                upload_id: Ulid::from_bytes([3u8; 16]),
            },
            target: ImportRoCrateTarget {
                bucket: "target".to_string(),
                prefix: "crate".to_string(),
            },
            metadata: ImportMetadataTarget {
                group_id: Ulid::from_bytes([4u8; 16]),
                path: "crate".to_string(),
                public: false,
            },
            limits,
            document_id: Ulid::from_bytes([5u8; 16]),
        }),
        ..base
    }
}

/// Points the import of `spec` at upload `[seed; 16]` and stores it unclaimed until `expires`.
async fn seed_upload(
    context: &DriverContext,
    spec: &mut SubmitJobSpec,
    seed: u8,
    expires: u64,
) -> Ulid {
    let JobPayload::ImportRoCrate(import) = &mut spec.payload else {
        panic!("expected import payload");
    };
    let upload_id = Ulid::from_bytes([seed; 16]);
    import.source = ImportRoCrateSource::Upload { upload_id };
    let record =
        crate::jobs::import::upload::tests::upload_record(spec.created_by, upload_id, expires);
    aruna_runner::driver::drive(
        crate::jobs::import::upload_store::WriteUploadOperation::new(record.clone()),
        context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    upload_id
}

#[test]
fn import_fence_ignored() {
    let mut first = rocrate_spec(4, Some(b"key".to_vec()));
    let mut second = first.clone();
    let JobPayload::ImportRoCrate(first_spec) = &mut first.payload else {
        panic!("expected import payload");
    };
    let JobPayload::ImportRoCrate(second_spec) = &mut second.payload else {
        panic!("expected import payload");
    };
    first_spec.document_id = Ulid::from_bytes([5; 16]);
    second_spec.document_id = Ulid::from_bytes([6; 16]);

    assert_eq!(first.payload.plan_digest(), second.payload.plan_digest());
}

async fn count_keyspace(context: &DriverContext, key_space: &'static str) -> usize {
    aruna_storage::scan::iter_prefix_page(&context.storage_handle, key_space, None, None, 64, None)
        .await
        .expect("scan")
        .0
        .len()
}

#[tokio::test]
async fn existing_bucket_persisted() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let submission = SubmitJobSpec {
        payload: execution_payload(),
        workspace_mode: WorkspaceMode::Existing,
        workspace_bucket: Some("shared-workspace".to_string()),
        ..spec(None)
    };

    let result = drive(operation(submission), &ctx).await.unwrap();
    let record = read_job_record(&ctx, result.job_id, None)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(record.workspace_mode, WorkspaceMode::Existing);
    assert_eq!(record.workspace_bucket.as_deref(), Some("shared-workspace"));
}

#[tokio::test]
async fn retention_is_stored() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let mut submission = spec(None);
    submission.retention_ms = 42;

    let result = drive(operation(submission), &ctx).await.unwrap();
    let record = read_job_record(&ctx, result.job_id, None)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(record.retention_ms, 42);
}

#[tokio::test]
async fn existing_dedup_stable() {
    let storage = MemoryStorage::open();
    let ctx = context(storage);
    let submission = SubmitJobSpec {
        payload: execution_payload(),
        dedup_key: Some(b"existing".to_vec()),
        workspace_mode: WorkspaceMode::Existing,
        workspace_bucket: Some("shared-workspace".to_string()),
        ..spec(None)
    };

    let first = drive(operation(submission.clone()), &ctx).await.unwrap();
    let second = drive(operation(submission), &ctx).await.unwrap();

    assert!(first.created);
    assert!(!second.created);
    assert_eq!(second.job_id, first.job_id);
}

async fn write_raw(
    context: &DriverContext,
    key_space: &'static str,
    key: ByteView,
    value: ByteView,
) {
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected write event: {other:?}"),
    }
}

#[tokio::test]
async fn records_source_run() {
    use aruna_core::structs::execution::harvest::{HarvestJobSpec, HarvestSelector};
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let source = HarvestSource {
        source_id: Ulid::from_bytes([6u8; 16]),
        group_id: Ulid::from_bytes([3u8; 16]),
        connector_id: Ulid::from_bytes([5u8; 16]),
        namespace: "zenodo".to_string(),
        target_prefix: "imported".to_string(),
        selector: HarvestSelector::default(),
        schedule_interval_ms: None,
        granularity: None,
        cursor: None,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: spec(None).created_by,
        last_job: None,
    };
    let run = || SubmitJobSpec {
        payload: JobPayload::Harvest(HarvestJobSpec {
            source_id: source.source_id,
            group_id: source.group_id,
        }),
        ..spec(None)
    };
    let missing = drive(operation(run()), &ctx).await;
    assert_eq!(missing, Err(SubmitJobError::SourceMissing));

    let key = source_key(source.group_id, source.source_id);
    let value = ByteView::from(source.to_bytes().unwrap());
    write_raw(&ctx, HARVEST_SOURCE_KEYSPACE, key.clone(), value).await;
    let first = drive(operation(run()), &ctx).await.unwrap();
    let event = storage
        .send_storage_effect(StorageEffect::Read {
            key_space: HARVEST_SOURCE_KEYSPACE,
            key,
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::ReadResult {
        value: Some(value), ..
    }) = event
    else {
        panic!("the source is missing: {event:?}")
    };
    let stored = HarvestSource::from_bytes(&value).unwrap();
    assert_eq!(stored.last_job, Some(first.job_id));

    // While the first run is queued, a second run of the source is refused.
    let second = drive(operation(run()), &ctx).await;
    assert_eq!(second, Err(SubmitJobError::SourceRunning));
    assert_eq!(count_keyspace(&ctx, JOB_KEYSPACE).await, 1);
}

#[tokio::test]
async fn records_import_run() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let base = spec(None);
    let rule = BackendImport {
        import_id: Ulid::from_bytes([6u8; 16]),
        group_id: Ulid::from_bytes([3u8; 16]),
        backend_id: Ulid::from_bytes([5u8; 16]),
        backend_prefix: "raw/".to_string(),
        bucket: "bucket".to_string(),
        key_prefix: "in/".to_string(),
        schedule: None,
        created_by: base.created_by,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: None,
        write_pattern: "{dir}{name}".to_string(),
    };
    let run = || SubmitJobSpec {
        payload: JobPayload::BackendImport(BackendImportSpec {
            auth_context: AuthContext {
                user_id: base.created_by,
                realm_id: RealmId([1u8; 32]),
                path_restrictions: None,
                session: None,
            },
            node_id: node_id(7),
            group_id: rule.group_id,
            import_id: rule.import_id,
        }),
        ..spec(None)
    };
    let missing = drive(operation(run()), &ctx).await;
    assert_eq!(missing, Err(SubmitJobError::ImportMissing));

    let value = ByteView::from(rule.to_bytes().unwrap());
    write_raw(&ctx, BACKEND_IMPORT_KEYSPACE, rule.key(), value).await;
    let first = drive(operation(run()), &ctx).await.unwrap();
    let rule_key = rule.key();
    let stored = |storage: StorageHandle| {
        let key = rule_key.clone();
        async move {
            let event = storage
                .send_storage_effect(StorageEffect::Read {
                    key_space: BACKEND_IMPORT_KEYSPACE,
                    key,
                    txn_id: None,
                })
                .await;
            let Event::Storage(StorageEvent::ReadResult {
                value: Some(value), ..
            }) = event
            else {
                panic!("the rule is missing: {event:?}")
            };
            BackendImport::from_bytes(&value).unwrap()
        }
    };
    let recorded = stored(storage.clone()).await;
    assert_eq!(recorded.last_job, Some(first.job_id));
    assert_eq!(recorded.last_started_ms, Some(1_000));

    // While the first run is queued, a second start is refused and records nothing.
    let second = drive(operation(run()), &ctx).await;
    assert_eq!(second, Err(SubmitJobError::ImportRunning));
    assert_eq!(count_keyspace(&ctx, JOB_KEYSPACE).await, 1);
    assert_eq!(stored(storage).await.last_job, Some(first.job_id));
}

#[tokio::test]
async fn submit_creates_job() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());

    let result = drive(operation(spec(None)), &ctx)
        .await
        .expect("submit succeeds");
    assert!(result.created);

    let record = read_job_record(&ctx, result.job_id, None)
        .await
        .unwrap()
        .expect("job persisted");
    assert_eq!(record.state, JobState::Queued);
    assert_eq!(count_keyspace(&ctx, SCHEDULE_INDEX_KEYSPACE).await, 1);
    assert_eq!(count_keyspace(&ctx, JOB_INDEX_KEYSPACE).await, 1);
    assert_eq!(count_keyspace(&ctx, DEDUP_INDEX_KEYSPACE).await, 0);
}

#[tokio::test]
async fn dedup_returns_existing() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());

    let first = drive(operation(spec(Some(b"k".to_vec()))), &ctx)
        .await
        .unwrap();
    assert!(first.created);
    assert_eq!(count_keyspace(&ctx, DEDUP_INDEX_KEYSPACE).await, 1);

    let second = drive(operation(spec(Some(b"k".to_vec()))), &ctx)
        .await
        .unwrap();
    assert!(!second.created);
    assert_eq!(second.job_id, first.job_id);
    // No duplicate record created.
    assert_eq!(count_keyspace(&ctx, JOB_KEYSPACE).await, 1);
}

#[tokio::test]
async fn rocrate_cap_enforced() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let mut first = rocrate_spec(1, None);
    seed_upload(&ctx, &mut first, 3, u64::MAX).await;
    let first = drive(operation(first), &ctx).await.unwrap();

    assert_eq!(
        drive(operation(rocrate_spec(1, None)), &ctx).await,
        Err(SubmitJobError::ActiveJobLimit { limit: 1 })
    );

    let crate::jobs::store::job_calls::ClaimOutcome::Claimed(claimed) =
        aruna_runner::driver::drive(
            crate::jobs::store::job_calls::claim_job(first.job_id, node_id(3), 2_000),
            &ctx,
        )
        .await
        .unwrap()
    else {
        panic!("job must be claimed");
    };
    let token = claimed.claim.unwrap().claim_token;
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::transition_to_running(first.job_id, token, 2_100),
        &ctx,
    )
    .await
    .unwrap();
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::cancel_running_job(first.job_id, token, 2_200),
        &ctx,
    )
    .await
    .unwrap();

    let mut third = rocrate_spec(1, None);
    seed_upload(&ctx, &mut third, 6, u64::MAX).await;
    assert!(drive(operation(third), &ctx).await.unwrap().created);
}

#[tokio::test]
async fn claims_upload_atomically() {
    // An upload-backed import claims its upload in the creating transaction, so the job
    // keeps it across expiry; a refused claim leaves no job or dedup row behind.
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let mut first = rocrate_spec(4, Some(b"first".to_vec()));
    let upload_id = seed_upload(&ctx, &mut first, 3, 2_000).await;
    let created = drive(operation(first.clone()), &ctx).await.unwrap();
    let stored = aruna_runner::driver::drive(
        crate::jobs::import::upload_store::ReadUploadOperation::new(upload_id),
        &ctx,
    )
    .await
    .map_err(|error| error.0);
    assert_eq!(stored.unwrap().unwrap().claimed_by, Some(created.job_id));
    let owner = first.created_by;
    let reclaimed = aruna_runner::driver::drive_retry(
        || {
            crate::jobs::import::upload::ClaimUploadOperation::new(
                upload_id,
                owner,
                created.job_id,
                3_000,
            )
        },
        &ctx,
        &upload_id.to_bytes(),
    )
    .await;
    assert!(reclaimed.is_ok());
    let mut other = first;
    other.dedup_key = Some(b"other".to_vec());
    let claimed = Err(SubmitJobError::Upload(UploadClaimError::AlreadyClaimed));
    assert_eq!(drive(operation(other), &ctx).await, claimed);
    let mut late = rocrate_spec(4, Some(b"late".to_vec()));
    seed_upload(&ctx, &mut late, 6, 1_000).await;
    let expired = Err(SubmitJobError::Upload(UploadClaimError::Expired));
    assert_eq!(drive(operation(late), &ctx).await, expired);
    assert_eq!(count_keyspace(&ctx, JOB_KEYSPACE).await, 1);
    assert_eq!(count_keyspace(&ctx, DEDUP_INDEX_KEYSPACE).await, 1);
}

#[tokio::test]
async fn rocrate_dedup_first() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let mut submission = rocrate_spec(1, Some(b"import".to_vec()));
    seed_upload(&ctx, &mut submission, 3, u64::MAX).await;
    let first = drive(operation(submission.clone()), &ctx).await.unwrap();
    let second = drive(operation(submission.clone()), &ctx).await.unwrap();

    assert!(first.created);
    assert!(!second.created);
    assert_eq!(second.job_id, first.job_id);

    let crate::jobs::store::job_calls::ClaimOutcome::Claimed(claimed) =
        aruna_runner::driver::drive(
            crate::jobs::store::job_calls::claim_job(first.job_id, node_id(3), 2_000),
            &ctx,
        )
        .await
        .unwrap()
    else {
        panic!("job must be claimed");
    };
    let token = claimed.claim.unwrap().claim_token;
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::transition_to_running(first.job_id, token, 2_100),
        &ctx,
    )
    .await
    .unwrap();
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::cancel_running_job(first.job_id, token, 2_200),
        &ctx,
    )
    .await
    .unwrap();

    let terminal = drive(operation(submission), &ctx).await.unwrap();
    assert!(!terminal.created);
    assert_eq!(terminal.job_id, first.job_id);
}

// Equal logical keys from different owners must not share a dedup row.
#[tokio::test]
async fn dedup_scoped() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());

    let first = drive(operation(spec(Some(b"k".to_vec()))), &ctx)
        .await
        .unwrap();
    let mut other = spec(Some(b"k".to_vec()));
    other.created_by = UserId::new(Ulid::from_bytes([3u8; 16]), RealmId([1u8; 32]));
    let second = drive(operation(other), &ctx).await.unwrap();

    assert!(first.created);
    assert!(second.created);
    assert_ne!(second.job_id, first.job_id);
    assert_eq!(count_keyspace(&ctx, DEDUP_INDEX_KEYSPACE).await, 2);
}

// Same idempotency key + a different plan is a JobPlanConflict, not a silent reuse.
#[tokio::test]
async fn dedup_plan_conflict() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());

    let mut first_spec = spec(Some(b"k".to_vec()));
    let JobPayload::Probe { steps, .. } = &mut first_spec.payload else {
        unreachable!()
    };
    *steps = 2;
    let first = drive(operation(first_spec), &ctx).await.unwrap();
    assert!(first.created);

    let mut conflicting = spec(Some(b"k".to_vec()));
    let JobPayload::Probe { steps, .. } = &mut conflicting.payload else {
        unreachable!()
    };
    *steps = 9;
    let error = drive(operation(conflicting), &ctx)
        .await
        .expect_err("differing plan must conflict");
    assert_eq!(
        error,
        SubmitJobError::JobPlanConflict {
            existing_job_id: first.job_id
        }
    );
    // The original job is untouched and no second record was written.
    assert_eq!(count_keyspace(&ctx, JOB_KEYSPACE).await, 1);
}

// Perf budget: a non-dedup submit is one atomic batch write of <=4 keys plus a
// non-persisted drain kick.
#[tokio::test]
async fn submit_writes_once() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());

    let before = storage.snapshot_metrics().requests_total;
    drive(operation(spec(None)), &ctx).await.unwrap();
    let after = storage.snapshot_metrics().requests_total;
    assert_eq!(
        after - before,
        1,
        "submit performs exactly one storage request"
    );

    let keys = count_keyspace(&ctx, JOB_KEYSPACE).await
        + count_keyspace(&ctx, SCHEDULE_INDEX_KEYSPACE).await
        + count_keyspace(&ctx, JOB_INDEX_KEYSPACE).await
        + count_keyspace(&ctx, DEDUP_INDEX_KEYSPACE).await;
    assert!(keys <= 4, "submit writes at most four keys, got {keys}");
}

// A dedup row left dangling by a quarantined record must not ghost future submits.
#[tokio::test]
async fn ghost_dedup_heals() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let ghost = JobId::from_bytes([9u8; 16]);
    let submission = spec(Some(b"k".to_vec()));
    let created_by = submission.created_by;
    let digest = submission.payload.plan_digest();
    write_raw(
        &ctx,
        DEDUP_INDEX_KEYSPACE,
        dedup_index_key(created_by, b"k"),
        ByteView::from(encode_dedup_value(ghost, digest)),
    )
    .await;

    let result = drive(operation(submission), &ctx).await.unwrap();
    assert!(result.created);
    assert_ne!(result.job_id, ghost);
    assert_eq!(
        aruna_test_harness::jobs::find_dedup_job(&ctx, created_by, b"k", None)
            .await
            .unwrap(),
        Some(result.job_id)
    );
}

// A dangling dedup row with a DIFFERING digest must self-heal too, not raise
// a plan conflict against a job that no longer exists.
#[tokio::test]
async fn ghost_conflict_heals() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let ghost = JobId::from_bytes([9u8; 16]);
    let submission = spec(Some(b"k".to_vec()));
    let created_by = submission.created_by;
    write_raw(
        &ctx,
        DEDUP_INDEX_KEYSPACE,
        dedup_index_key(created_by, b"k"),
        ByteView::from(encode_dedup_value(ghost, [0xAB; 32])),
    )
    .await;

    let result = drive(operation(submission), &ctx)
        .await
        .expect("ghost row must not conflict");
    assert!(result.created);
    assert_ne!(result.job_id, ghost);
    assert_eq!(
        aruna_test_harness::jobs::find_dedup_job(&ctx, created_by, b"k", None)
            .await
            .unwrap(),
        Some(result.job_id)
    );
}

// Same when the record row still exists but no longer decodes.
#[tokio::test]
async fn corrupt_dedup_heals() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());
    let ghost = JobId::from_bytes([9u8; 16]);
    let submission = spec(Some(b"k".to_vec()));
    let created_by = submission.created_by;
    let digest = submission.payload.plan_digest();
    write_raw(
        &ctx,
        JOB_KEYSPACE,
        job_record_key(ghost),
        ByteView::from(vec![1, 2, 3]),
    )
    .await;
    write_raw(
        &ctx,
        DEDUP_INDEX_KEYSPACE,
        dedup_index_key(created_by, b"k"),
        ByteView::from(encode_dedup_value(ghost, digest)),
    )
    .await;

    let result = drive(operation(submission), &ctx).await.unwrap();
    assert!(result.created);
    assert_ne!(result.job_id, ghost);
    assert_eq!(
        aruna_test_harness::jobs::find_dedup_job(&ctx, created_by, b"k", None)
            .await
            .unwrap(),
        Some(result.job_id)
    );
}

#[tokio::test]
async fn dedup_after_terminal() {
    let storage = MemoryStorage::open();
    let ctx = context(storage.clone());

    let first = drive(operation(spec(Some(b"k".to_vec()))), &ctx)
        .await
        .unwrap();
    // Take the job through claim + terminal so the dedup entry is cleared.
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::claim_job(first.job_id, node_id(3), 2_000),
        &ctx,
    )
    .await
    .unwrap();
    let claimed = read_job_record(&ctx, first.job_id, None)
        .await
        .unwrap()
        .unwrap();
    let token = claimed.claim.unwrap().claim_token;
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::transition_to_running(first.job_id, token, 2_100),
        &ctx,
    )
    .await
    .unwrap();
    aruna_runner::driver::drive(
        crate::jobs::store::job_calls::cancel_running_job(first.job_id, token, 2_200),
        &ctx,
    )
    .await
    .unwrap();

    let second = drive(operation(spec(Some(b"k".to_vec()))), &ctx)
        .await
        .unwrap();
    assert!(second.created);
    assert_ne!(second.job_id, first.job_id);
}
