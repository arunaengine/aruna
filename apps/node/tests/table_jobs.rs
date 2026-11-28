//! Tests table jobs on one node: a finish commits once across crashes, cancels, stale finishers
//! and replays, recovery settles from the receipt, and the job routes refuse what they must.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::iceberg_tables::call;
use crate::shared;

use std::sync::Arc;

use aruna::tasks::runner::reconcile_lost_attempt;
use aruna_api::routes::iceberg::finish::finish_job;
use aruna_clock::unix_timestamp_millis;
use aruna_compute::registry::ExecutorRegistry;
use aruna_core::query::FileFormat;
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::{ComputeResources, ExecutionSpec, JobPayload};
use aruna_core::structs::execution::job::local::{AttemptIntent, JobRecord};
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission};
use aruna_core::structs::placement::record::FIRST_GRANTABLE_HANDLE;
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_core::structs::storage::table_job::{
    FinishError, TABLE_JOB_TAG, TableFinish, TableJob, TableJobKind,
};
use aruna_core::structured_id::{BucketId, PlacementHandle};
use aruna_ops_data::s3::bucket::table::ReadTableOperation;
use aruna_ops_data::testing::fresh_job_id;
use aruna_ops_work::jobs::store::job_calls::{self, ClaimOutcome};
use aruna_ops_work::jobs::store::{JobMutation, row_calls};
use aruna_query::job::{JOB_PROTOCOL, JobSource, JobSpec, JobTable, JobTask, StagedInput};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::primitives::ByteStream;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shared::{
    SeedNode, TestResult, create_bearer_token, create_group_http, create_s3_credentials, run_step,
    s3_client, sign_scoped_token, spawn_complete_seed,
};
use ulid::Ulid;

const LAKE: &str = "joblake";
const WORKSPACE: &str = "jobscratch";
const CATALOG: &str = "/iceberg/v1/joblake";
const TABLE: &str = "/api/v1/data/buckets/joblake/tables/lab/runs";

/// The table bucket `joblake` with table `lab.runs`, and the tenant that owns it.
struct Lake {
    token: String,
    group_id: Ulid,
    s3: S3Client,
    incarnation: u128,
    table_uuid: String,
}

fn schema() -> Value {
    json!({ "type": "struct", "schema-id": 0, "fields": [
        { "id": 1, "name": "id", "required": true, "type": "long" },
        { "id": 2, "name": "site", "required": false, "type": "string" }
    ]})
}

async fn lake(seed: &SeedNode) -> TestResult<Lake> {
    let context = seed.context.as_ref();
    let token = create_bearer_token(
        context,
        seed.user_id,
        seed.realm_id,
        seed.capabilities.clone(),
    );
    let token = token.await?;
    let group = create_group_http(&seed.base_url, &token, "table-jobs").await?;
    let credentials = create_s3_credentials(&seed.base_url, &token, &group.group_id).await?;
    let endpoint = (seed.s3.as_ref()).ok_or("the seed node runs no S3 server")?;
    let s3 = s3_client(endpoint, &credentials);
    let path = format!("/api/v1/data/groups/{}/table-buckets", group.group_id);
    let created = call(
        seed,
        &token,
        (Method::POST, &path),
        Some(json!({ "name": LAKE })),
    );
    assert_eq!(created.await?.0, StatusCode::CREATED);
    let namespaces = format!("{CATALOG}/namespaces");
    let namespace = json!({ "namespace": ["lab"] });
    let (status, _) = call(seed, &token, (Method::POST, &namespaces), Some(namespace)).await?;
    assert_eq!(status, StatusCode::OK);
    let tables = format!("{CATALOG}/namespaces/lab/tables");
    let table = json!({ "name": "runs", "schema": schema() });
    let (status, created) = call(seed, &token, (Method::POST, &tables), Some(table)).await?;
    assert_eq!(status, StatusCode::OK, "{created}");
    s3.create_bucket().bucket(WORKSPACE).send().await?;
    let registration = drive(ReadTableOperation::new(LAKE), context).await?;
    Ok(Lake {
        token,
        group_id: Ulid::from_string(&group.group_id)?,
        s3,
        incarnation: registration.ok_or("no registration")?.incarnation,
        table_uuid: created["metadata"]["table-uuid"]
            .as_str()
            .ok_or("no table uuid")?
            .to_string(),
    })
}

/// Runs the node's `aruna query-job` as job containers do: SQL makes the rows, an ingest writes
/// them in the table schema. Answers the files the ingest left, its commit spec among them.
fn job_files(ids: &[i64]) -> TestResult<Vec<(String, Vec<u8>)>> {
    let binary = env!("CARGO_BIN_EXE_aruna");
    let folder = tempfile::tempdir()?;
    let run =
        |spec: &JobSpec, inputs: &std::path::Path, output: &std::path::Path| -> TestResult<()> {
            std::fs::create_dir_all(inputs)?;
            std::fs::create_dir_all(output)?;
            let path = folder.path().join("spec.json");
            std::fs::write(&path, serde_json::to_vec(spec)?)?;
            let ran = std::process::Command::new(binary)
                .arg("query-job")
                .arg(&path)
                .env("ARUNA_QUERY_INPUTS", inputs)
                .env("ARUNA_QUERY_OUTPUT", output)
                .output()?;
            let stderr = String::from_utf8_lossy(&ran.stderr).to_string();
            match ran.status.success() {
                true => Ok(()),
                false => Err(stderr.into()),
            }
        };
    let values: Vec<String> = ids
        .iter()
        .map(|id| format!("({id}, 'site {id}')"))
        .collect();
    let sql = format!(
        "SELECT CAST(column1 AS BIGINT) AS id, column2 AS site FROM (VALUES {})",
        values.join(", ")
    );
    let rows = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: Vec::new(),
        task: JobTask::Sql {
            sql,
            tables: Vec::new(),
        },
    };
    let (made, staged) = (folder.path().join("made"), folder.path().join("staged"));
    run(&rows, &folder.path().join("none"), &made)?;
    std::fs::create_dir_all(staged.join("query"))?;
    std::fs::copy(made.join("result-0.parquet"), staged.join("query/f0"))?;
    let ingest = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: vec![StagedInput {
            index: 0,
            source_node_id: iroh::SecretKey::from_bytes(&[7; 32]).public(),
            bucket: WORKSPACE.to_string(),
            key: "rows.parquet".to_string(),
            version_id: None,
        }],
        task: JobTask::Ingest {
            source: JobTable {
                alias: "rows".to_string(),
                source: JobSource::Files {
                    indexes: vec![0],
                    format: FileFormat::Parquet,
                },
            },
            sort_by: vec!["id".to_string()],
            lookup: Vec::new(),
            target_bytes: 1 << 20,
            schema: Some(schema().to_string()),
        },
    };
    let out = folder.path().join("out");
    run(&ingest, &staged, &out)?;
    let mut files = Vec::new();
    for entry in std::fs::read_dir(&out)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        files.push((name, std::fs::read(entry.path())?));
    }
    files.sort();
    Ok(files)
}

/// One claimed table job of `kind` whose files wait below its own prefix.
struct Job {
    id: JobId,
    token: Ulid,
    table: TableJob,
    parts: Vec<(String, Vec<u8>)>,
    /// The workspace version of every file the job stored.
    outputs: std::collections::BTreeMap<String, Ulid>,
}

async fn job(
    seed: &SeedNode,
    lake: &Lake,
    (kind, ids): (TableJobKind, &[i64]),
    (base_snapshot_id, replaced): (Option<i64>, Vec<String>),
) -> TestResult<Job> {
    let prefix = format!(
        "_query_jobs/{}/",
        Ulid::generate().to_string().to_lowercase()
    );
    let files = job_files(ids)?;
    let mut outputs = std::collections::BTreeMap::new();
    for (name, bytes) in &files {
        let key = format!("{prefix}{name}");
        let put = lake.s3.put_object().bucket(WORKSPACE).key(&key);
        let stored = put.body(ByteStream::from(bytes.clone())).send().await?;
        outputs.insert(
            key,
            Ulid::from_string(stored.version_id().ok_or("no version")?)?,
        );
    }
    let table = TableJob {
        kind,
        bucket: LAKE.to_string(),
        incarnation: lake.incarnation,
        namespace: "lab".to_string(),
        table: "runs".to_string(),
        table_uuid: lake.table_uuid.clone(),
        base_snapshot_id,
        replaced,
        workspace: WORKSPACE.to_string(),
        prefix,
        auth: AuthContext::new(seed.user_id, seed.realm_id),
        grant: aruna_ops_identity::auth::error::token_grant(&lake.token)?,
    };
    let (id, token) = claimed(seed, lake, &table).await?;
    let parts = files
        .into_iter()
        .filter(|(name, _)| name.ends_with(".parquet"));
    Ok(Job {
        id,
        token,
        table,
        parts: parts.collect(),
        outputs,
    })
}

/// Inserts the job record of `table` already claimed, so the node's drain never runs it.
async fn claimed(seed: &SeedNode, lake: &Lake, table: &TableJob) -> TestResult<(JobId, Ulid)> {
    let context = seed.context.as_ref();
    let node_id = seed.net.node_id();
    let job_id = fresh_job_id(
        PlacementHandle::new(FIRST_GRANTABLE_HANDLE)?,
        BucketId::new(0)?,
    )?;
    let spec = ExecutionSpec {
        group_id: lake.group_id,
        name: None,
        description: None,
        tags: [(TABLE_JOB_TAG.to_string(), table.to_tag()?)].into(),
        image: "query@sha256:0".to_string(),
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
        target_node_id: Some(node_id),
        table_job: None,
    };
    let now = unix_timestamp_millis();
    let payload = JobPayload::Execution(spec);
    let record = JobRecord::new(job_id, payload, seed.user_id, node_id, now, now, None);
    drive(row_calls::insert_job(&record), context).await?;
    let claim = job_calls::claim_job(job_id, node_id, unix_timestamp_millis());
    let ClaimOutcome::Claimed(record) = drive(claim, context).await? else {
        return Err("the job was not claimed".into());
    };
    let token = record.claim.ok_or("no claim")?.claim_token;
    // A job commits only after an attempt ran, so its intent and control row exist.
    let intent = AttemptIntent {
        attempt_no: 1,
        external_name: job_id.to_string().to_lowercase(),
        executor_kind: "docker".to_string(),
        pinned_image: "query@sha256:0".to_string(),
        attempt_epoch: 1,
        backend: "docker".to_string(),
        config_generation: 0,
        home_digest: [0; 32],
    };
    let now = unix_timestamp_millis();
    let recorded = job_calls::record_attempt_intent(job_id, token, intent, None, None, now);
    let commit = drive(recorded, context).await?;
    // A run stores its output record before its table commit.
    let stored = job_calls::persist_output_record(job_id, &commit.control, [3; 32], Vec::new());
    drive(stored, context).await?;
    drive(
        job_calls::transition_to_preparing(job_id, token, now),
        context,
    )
    .await?;
    drive(job_calls::transition_to_ready(job_id, token, now), context).await?;
    let running = job_calls::begin_external_running(job_id, token, Some(now), now);
    drive(running, context).await?;
    Ok((job_id, token))
}

async fn finish(seed: &SeedNode, job: &Job, token: Ulid) -> Result<(), FinishError> {
    let request = TableFinish {
        job_id: job.id,
        token,
        attempt: 1,
        created_by: seed.user_id,
        job: job.table.clone(),
        outputs: job.outputs.clone(),
    };
    finish_job(&seed.api, request).await
}

async fn rows(seed: &SeedNode, lake: &Lake) -> TestResult<u64> {
    let path = format!("{TABLE}/inspect");
    let (status, inspected) = call(seed, &lake.token, (Method::GET, &path), None).await?;
    assert_eq!(status, StatusCode::OK, "{inspected}");
    Ok(inspected["row_count"].as_u64().unwrap_or_default())
}

/// The `s3://` location `job`'s part `name` is committed under in its first attempt.
fn committed(lake: &Lake, job: &Job, name: &str) -> String {
    let id = job.id.to_string().to_lowercase();
    let root = format!("_tables/lab/runs/{}/data/", lake.table_uuid);
    format!("s3://{LAKE}/{root}{id}-1-{name}")
}

async fn change(seed: &SeedNode, job: &Job, edit: fn(&mut JobRecord)) -> TestResult<()> {
    let change = job_calls::change_job(job.id, move |record| {
        edit(record);
        Ok(JobMutation::Persist)
    });
    drive(change, seed.context.as_ref()).await?;
    Ok(())
}

async fn state(seed: &SeedNode, job: &Job) -> TestResult<JobState> {
    let record = drive(row_calls::read_job_record(job.id), seed.context.as_ref()).await?;
    Ok(record.ok_or("no job")?.state)
}

#[tokio::test]
async fn table_job_gates() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        let lake = lake(&seed).await?;
        let first = job(
            &seed,
            &lake,
            (TableJobKind::Ingest, &[1, 2, 3]),
            (None, vec![]),
        )
        .await?;
        run_step("crash_then_retry", crash_then_retry(&seed, &lake, &first)).await?;
        run_step("cancel_before_commit", cancel_before_commit(&seed, &lake)).await?;
        run_step("stale_finisher_refused", stale_finisher(&seed, &lake)).await?;
        let replayed = replay_after_expiry(&seed, &lake).await?;
        let jobs = (&first, &replayed);
        run_step("receipt_recovery", receipt_recovery(&seed, jobs)).await?;
        run_step("uuid_mismatch_refused", uuid_mismatch(&seed, &lake)).await?;
        run_step("restricted_finish_refused", restricted_finish(&seed, &lake)).await?;
        let conflict = compaction_conflict(&seed, &lake, &replayed);
        run_step("compaction_conflict", conflict).await?;
        run_step("stored_versions_read", stored_versions(&seed, &lake)).await?;
        run_step("routes_refuse", routes_refuse(&seed, &lake)).await?;
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

/// Files copied before a crash are taken again as the same versions, and the commit happens once.
async fn crash_then_retry(seed: &SeedNode, lake: &Lake, job: &Job) -> TestResult<()> {
    for (name, bytes) in &job.parts {
        let location = committed(lake, job, name);
        let key = location
            .strip_prefix(&format!("s3://{LAKE}/"))
            .ok_or("no key")?;
        let put = lake.s3.put_object().bucket(LAKE).key(key);
        put.body(ByteStream::from(bytes.clone())).send().await?;
    }
    assert_eq!(finish(seed, job, job.token).await, Ok(()));
    assert_eq!(rows(seed, lake).await?, 3);
    assert_eq!(finish(seed, job, job.token).await, Ok(()));
    assert_eq!(rows(seed, lake).await?, 3);
    Ok(())
}

/// A cancel committed before the pointer moves ends the job without a commit.
async fn cancel_before_commit(seed: &SeedNode, lake: &Lake) -> TestResult<()> {
    let job = job(seed, lake, (TableJobKind::Ingest, &[4]), (None, vec![])).await?;
    change(seed, &job, |record| record.cancel_requested = true).await?;
    assert_eq!(
        finish(seed, &job, job.token).await,
        Err(FinishError::Cancelled)
    );
    assert_eq!(rows(seed, lake).await?, 3);
    Ok(())
}

/// A finisher whose claim was taken over commits nothing.
async fn stale_finisher(seed: &SeedNode, lake: &Lake) -> TestResult<()> {
    let job = job(seed, lake, (TableJobKind::Ingest, &[5]), (None, vec![])).await?;
    change(seed, &job, |record| {
        if let Some(claim) = record.claim.as_mut() {
            claim.claim_token = Ulid::generate();
        }
    })
    .await?;
    assert_eq!(
        finish(seed, &job, job.token).await,
        Err(FinishError::ClaimLost)
    );
    assert_eq!(rows(seed, lake).await?, 3);
    Ok(())
}

/// A receipt outlives later commits and snapshot expiry: a replayed finish appends nothing.
async fn replay_after_expiry(seed: &SeedNode, lake: &Lake) -> TestResult<Job> {
    let job = job(seed, lake, (TableJobKind::Ingest, &[6, 7]), (None, vec![])).await?;
    assert_eq!(finish(seed, &job, job.token).await, Ok(()));
    let later = self::job(seed, lake, (TableJobKind::Ingest, &[8]), (None, vec![])).await?;
    assert_eq!(finish(seed, &later, later.token).await, Ok(()));
    assert_eq!(rows(seed, lake).await?, 6);
    let path = format!("{TABLE}/collect");
    let expire = json!({ "expire_after_hours": 0 });
    let (status, report) = call(seed, &lake.token, (Method::POST, &path), Some(expire)).await?;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(finish(seed, &job, job.token).await, Ok(()));
    assert_eq!(rows(seed, lake).await?, 6);
    Ok(job)
}

/// A lost committed job settles as succeeded from its receipt: without an executor, with a
/// backend that is gone, and after a cancel that came too late.
async fn receipt_recovery(seed: &SeedNode, (first, second): (&Job, &Job)) -> TestResult<()> {
    let expire = |record: &mut JobRecord| {
        if let Some(claim) = record.claim.as_mut() {
            claim.lease_expires_ms = 1;
        }
    };
    change(seed, first, |record| record.cancel_requested = true).await?;
    change(seed, first, expire).await?;
    change(seed, second, expire).await?;
    let runtime = JobsRuntime::new();
    let without = DriverContext {
        compute_handle: None,
        ..seed.context.as_ref().clone()
    };
    let gone = DriverContext {
        compute_handle: Some(Arc::new(ExecutorRegistry::new())),
        ..seed.context.as_ref().clone()
    };
    for (job, context) in [(first, &without), (second, &gone)] {
        let record = drive(row_calls::read_job_record(job.id), context).await?;
        reconcile_lost_attempt(&runtime, context, record.ok_or("no job")?).await;
        assert_eq!(state(seed, job).await?, JobState::Succeeded);
    }
    Ok(())
}

/// A table replaced since admission takes no commit of the job.
async fn uuid_mismatch(seed: &SeedNode, lake: &Lake) -> TestResult<()> {
    let mut job = job(seed, lake, (TableJobKind::Ingest, &[9]), (None, vec![])).await?;
    job.table.table_uuid = "0198a5b2-7c1e-7000-8000-00000000dead".to_string();
    let refused = finish(seed, &job, job.token).await;
    assert!(
        matches!(refused, Err(FinishError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(rows(seed, lake).await?, 6);
    Ok(())
}

/// A job admitted for a caller restricted to the workspace commits nothing into the table.
async fn restricted_finish(seed: &SeedNode, lake: &Lake) -> TestResult<()> {
    let mut job = job(seed, lake, (TableJobKind::Ingest, &[10]), (None, vec![])).await?;
    let root = group_permission_path(seed.realm_id, lake.group_id, seed.net.node_id());
    job.table.auth.path_restrictions = Some(vec![PathRestriction {
        pattern: format!("{root}/{WORKSPACE}/**"),
        permission: Permission::READ,
    }]);
    let refused = finish(seed, &job, job.token).await;
    assert!(
        matches!(refused, Err(FinishError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(rows(seed, lake).await?, 6);
    Ok(())
}

/// Two compactions of the same file: the first replaces it, the second finds it gone.
async fn compaction_conflict(seed: &SeedNode, lake: &Lake, source: &Job) -> TestResult<()> {
    let path = format!("{CATALOG}/namespaces/lab/tables/runs");
    let (_, loaded) = call(seed, &lake.token, (Method::GET, &path), None).await?;
    let base = loaded["metadata"]["current-snapshot-id"].as_i64();
    let (name, _) = source.parts.first().ok_or("no part")?;
    let replaced = vec![committed(lake, source, name)];
    let kind = (TableJobKind::Compact, &[6, 7][..]);
    let winner = job(seed, lake, kind, (base, replaced.clone())).await?;
    let loser = job(seed, lake, kind, (base, replaced)).await?;
    assert_eq!(finish(seed, &winner, winner.token).await, Ok(()));
    assert_eq!(rows(seed, lake).await?, 6);
    let refused = finish(seed, &loser, loser.token).await;
    assert!(
        matches!(refused, Err(FinishError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(rows(seed, lake).await?, 6);
    Ok(())
}

/// The finish reads the versions the run stored: a newer commit spec in the workspace changes
/// nothing, and a file the run did not store refuses the commit.
async fn stored_versions(seed: &SeedNode, lake: &Lake) -> TestResult<()> {
    let job = job(seed, lake, (TableJobKind::Ingest, &[11]), (None, vec![])).await?;
    let spec = format!("{}commit-spec.json", job.table.prefix);
    let other = br#"{"files":[{"path":"gone.parquet","records":1,"bytes":1}]}"#.to_vec();
    let put = lake.s3.put_object().bucket(WORKSPACE).key(&spec);
    put.body(ByteStream::from(other)).send().await?;
    assert_eq!(finish(seed, &job, job.token).await, Ok(()));
    assert_eq!(rows(seed, lake).await?, 7);
    let mut missing = self::job(seed, lake, (TableJobKind::Ingest, &[12]), (None, vec![])).await?;
    missing
        .outputs
        .retain(|key, _| key.ends_with("commit-spec.json"));
    let refused = finish(seed, &missing, missing.token).await;
    assert!(
        matches!(refused, Err(FinishError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(rows(seed, lake).await?, 7);
    Ok(())
}

/// The job routes refuse a client's node pin, a node without executor or job image, a missing
/// table and a submitted run that carries the table job tag.
async fn routes_refuse(seed: &SeedNode, lake: &Lake) -> TestResult<()> {
    let token = &lake.token;
    let ingest = format!("{TABLE}/ingest");
    let source = json!({ "key": "none.parquet" });
    let body = json!({ "source_bucket": WORKSPACE, "source": source, "workspace": WORKSPACE });
    let mut pinned = body.clone();
    pinned["target_node_id"] = json!(seed.net.node_id().to_string());
    let (status, _) = call(seed, token, (Method::POST, &ingest), Some(pinned)).await?;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, refused) = call(seed, token, (Method::POST, &ingest), Some(body)).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    let missing = "/api/v1/data/buckets/joblake/tables/lab/none/compact";
    let body = json!({ "workspace": WORKSPACE });
    let (status, _) = call(seed, token, (Method::POST, missing), Some(body)).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let sql = json!({ "bucket": WORKSPACE, "sql": "SELECT 1", "tables": {},
        "output_bucket": WORKSPACE });
    let jobs = "/api/v1/data/sql/jobs";
    let (status, refused) = call(seed, token, (Method::POST, jobs), Some(sql)).await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    let run = json!({ "group_id": lake.group_id.to_string(), "image": "busybox",
        "tags": { TABLE_JOB_TAG: "{}" } });
    let (status, _) = call(
        seed,
        token,
        (Method::POST, "/api/v1/compute/jobs"),
        Some(run),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    runs_off_refused(seed, lake).await
}

/// With runs off for the group, the job routes refuse before anything is planned or stored.
async fn runs_off_refused(seed: &SeedNode, lake: &Lake) -> TestResult<()> {
    let token = &lake.token;
    let features = "/api/v1/system/realm/features";
    let off = json!({ "features": { "runs": { "mode": "scoped", "default": true,
        "groups": { lake.group_id.to_string(): false } } } });
    let (status, stored) = call(seed, token, (Method::PUT, features), Some(off)).await?;
    assert_eq!(status, StatusCode::OK, "{stored}");
    let sql = json!({ "bucket": WORKSPACE, "sql": "SELECT 1", "tables": {},
        "output_bucket": WORKSPACE });
    let jobs = "/api/v1/data/sql/jobs";
    let (status, refused) = call(seed, token, (Method::POST, jobs), Some(sql)).await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
    assert_eq!(refused["error"], "feature_disabled");
    let ingest = format!("{TABLE}/ingest");
    let source = json!({ "key": "none.parquet" });
    let body = json!({ "source_bucket": WORKSPACE, "source": source, "workspace": WORKSPACE });
    let (status, refused) = call(seed, token, (Method::POST, &ingest), Some(body)).await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
    let on = json!({ "features": {} });
    let (status, _) = call(seed, token, (Method::PUT, features), Some(on)).await?;
    assert_eq!(status, StatusCode::OK);
    restricted_refused(seed, lake).await
}

/// A path-restricted caller who may write the spec file but not the outputs below it is refused
/// before the spec is stored.
async fn restricted_refused(seed: &SeedNode, lake: &Lake) -> TestResult<()> {
    let root = group_permission_path(seed.realm_id, lake.group_id, seed.net.node_id());
    let allowed = [
        root.clone(),
        format!("{root}/{WORKSPACE}/elsewhere/job-spec.json"),
    ];
    let restrictions = allowed.into_iter().map(|pattern| PathRestriction {
        pattern,
        permission: Permission::WRITE,
    });
    let token = sign_scoped_token(seed, seed.user_id, restrictions.collect())?;
    let sql = json!({ "bucket": WORKSPACE, "sql": "SELECT 1", "tables": {},
        "output_bucket": WORKSPACE, "output_prefix": "elsewhere/" });
    let jobs = "/api/v1/data/sql/jobs";
    let (status, refused) = call(seed, &token, (Method::POST, jobs), Some(sql)).await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
    let listed = lake
        .s3
        .list_objects_v2()
        .bucket(WORKSPACE)
        .prefix("elsewhere/");
    assert_eq!(listed.send().await?.key_count(), Some(0));
    Ok(())
}
