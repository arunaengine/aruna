//! Finishes a table job on its owner node: rechecks what admission captured, copies the job's
//! files into the table create-only and moves the pointer once, fenced on the job's claim.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::keyspaces::{JOB_COMMIT_KEYSPACE, JOB_KEYSPACE};
use aruna_core::query::{IcebergInput, QueryOutput, QueryTask};
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{BucketInfo, object_permission_path};
use aruna_core::structs::storage::encryption::EncryptionMode;
use aruna_core::structs::storage::table_bucket::{
    RetiredKind, RetirementEntry, TablePointer, pointer_key, table_root, valid_name,
};
use aruna_core::structs::storage::table_job::{FinishError, TableFinish, TableReceipt};
use aruna_core::types::Value;
use aruna_ops_data::s3::bucket::encryption::ReadModeOperation;
use aruna_ops_data::s3::bucket::table::CommitRowsOperation;
use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation};
use aruna_ops_identity::auth::bearer_token::{AccountDeactivatedOperation, GrantValidOperation};
use aruna_runner::driver::drive;
use bytes::Bytes;
use futures_util::TryStreamExt;
use http::StatusCode;
use serde::Deserialize;

use super::tables::{file_guards, ledger_row, metadata, pointer, removed_lists, table_path};
use super::{IcebergError, Warehouse};
use crate::auth::ensure_permission;
use crate::error::ServerError;
use crate::lookup::bucket_info;
use crate::mcp::data::store_replayed;
use crate::routes::storage::query::run_reading;
use crate::server::state::ServerState;

/// The file a job leaves beside its Parquet files; only the paths and sizes are read here.
pub const COMMIT_SPEC: &str = "commit-spec.json";
/// Commits that lose the pointer to another writer are built again on its metadata this often.
const COMMIT_TRIES: usize = 5;

#[derive(Deserialize)]
struct CommitSpec {
    files: Vec<WrittenFile>,
}

#[derive(Deserialize)]
struct WrittenFile {
    path: String,
    bytes: u64,
}

fn retry(error: impl std::fmt::Display) -> FinishError {
    FinishError::Retry(error.to_string())
}

fn refused(reason: impl Into<String>) -> FinishError {
    FinishError::Refused(reason.into())
}

/// A failed request becomes a refusal when it is the caller's to fix, else a later retry.
fn judged(error: IcebergError) -> FinishError {
    match error.status {
        StatusCode::BAD_REQUEST
        | StatusCode::FORBIDDEN
        | StatusCode::NOT_FOUND
        | StatusCode::UNPROCESSABLE_ENTITY => refused(error.message),
        _ => retry(error.message),
    }
}

fn judged_server(error: ServerError) -> FinishError {
    judged(IcebergError::from(error))
}

/// Commits the finished table job of `request`, at most once across all its attempts.
pub async fn finish_job(state: &ServerState, request: TableFinish) -> Result<(), FinishError> {
    if receipt_held(state, &request).await? {
        return Ok(());
    }
    let job = &request.job;
    // The finish acts as the caller was admitted: its restrictions and session hold here too.
    let auth = job.auth.clone();
    if auth.user_id != request.created_by || auth.realm_id != state.get_realm_id() {
        return Err(refused("the job's admitted caller is not its creator"));
    }
    match drive(
        AccountDeactivatedOperation::new(&auth.user_id),
        &state.get_ctx(),
    )
    .await
    {
        Ok(false) => {}
        Ok(true) => return Err(refused("the job's owner is deactivated")),
        Err(error) => return Err(retry(error)),
    }
    // Every read the commit makes acts with the token that admitted the job.
    let context = state.get_ctx();
    let valid = drive(
        GrantValidOperation::new(&job.grant, &auth.user_id),
        &context,
    );
    match valid.await {
        Ok(true) => {}
        Ok(false) => return Err(refused("the token that admitted the job no longer holds")),
        Err(error) => return Err(retry(error)),
    }
    let warehouse = Warehouse::open(state, &auth, &job.bucket).await;
    let warehouse = warehouse.map_err(judged)?;
    if warehouse.registration.incarnation != job.incarnation {
        return Err(refused("the table bucket was recreated after admission"));
    }
    let mode = drive(
        ReadModeOperation::new(&job.bucket),
        state.get_ctx().as_ref(),
    )
    .await;
    if matches!(mode.map_err(retry)?, EncryptionMode::VaultLocked) {
        return Err(refused("the table bucket is vault locked"));
    }
    let path = table_path(&job.namespace, &job.table);
    warehouse
        .allow(&path, Permission::WRITE)
        .await
        .map_err(judged)?;
    let files = copy_files(state, &auth, &warehouse, &request).await?;
    for _ in 0..COMMIT_TRIES {
        if commit_once(state, &warehouse, &request, &files).await? {
            return Ok(());
        }
        if receipt_held(state, &request).await? {
            return Ok(());
        }
    }
    Err(retry("the table kept changing during the commit"))
}

/// Whether the job's receipt exists, after checking the claim and cancel the commit fences on.
async fn receipt_held(state: &ServerState, request: &TableFinish) -> Result<bool, FinishError> {
    let rows = drive(
        CommitRowsOperation::new(request.job_id),
        state.get_ctx().as_ref(),
    )
    .await;
    let (job, receipt) = rows.map_err(retry)?;
    if receipt.is_some() {
        return Ok(true);
    }
    let record = job
        .map(|row| JobRecord::from_bytes(row.as_ref()))
        .transpose();
    let record = record.map_err(retry)?.ok_or(FinishError::ClaimLost)?;
    fenced(&record, request).map(|_| false)
}

/// The job may commit only under the claim of the attempt that ran and without a cancel.
fn fenced(record: &JobRecord, request: &TableFinish) -> Result<(), FinishError> {
    let claimed = record.claim.as_ref().map(|claim| claim.claim_token);
    if claimed != Some(request.token) || record.state.is_terminal() {
        return Err(FinishError::ClaimLost);
    }
    match record.cancel_requested {
        true => Err(FinishError::Cancelled),
        false => Ok(()),
    }
}

/// Copies every file the job's commit spec names from its workspace into the table's data
/// folder under names of this attempt; a replay of the same bytes keeps the stored version.
async fn copy_files(
    state: &ServerState,
    auth: &AuthContext,
    warehouse: &Warehouse<'_>,
    request: &TableFinish,
) -> Result<Vec<(String, u64)>, FinishError> {
    let job = &request.job;
    let info = bucket_info(state, &job.workspace)
        .await
        .map_err(judged_server)?;
    let (realm, node) = (state.get_realm_id(), state.get_node_id());
    let prefix = object_permission_path(realm, info.group_id, node, &job.workspace, &job.prefix);
    let allowed = ensure_permission(state, auth, prefix, Permission::READ).await;
    allowed.map_err(judged_server)?;
    let spec_key = format!("{}{COMMIT_SPEC}", job.prefix);
    let version = stored_version(request, &spec_key)?;
    let spec = read_whole(state, auth, &info, (&job.workspace, &spec_key), version).await?;
    let spec: CommitSpec = serde_json::from_slice(&spec).map_err(|e| refused(e.to_string()))?;
    let root = table_root(&job.namespace, &job.table, &job.table_uuid);
    let job_id = request.job_id.to_string().to_lowercase();
    let mut copied = Vec::with_capacity(spec.files.len());
    for file in spec.files {
        let name = file.path.rsplit('/').next().unwrap_or_default();
        if name.is_empty() || !name.ends_with(".parquet") {
            return Err(refused(format!(
                "the job wrote an unexpected file {}",
                file.path
            )));
        }
        let source = format!("{}{}", job.prefix, file.path);
        let target = format!("{root}data/{job_id}-{}-{name}", request.attempt);
        let version = stored_version(request, &source)?;
        let body = open(state, auth, &info, (&job.workspace, &source), version).await?;
        let stored = store_replayed(
            state,
            auth,
            &warehouse.info,
            (&warehouse.bucket, &target),
            (body, Some(file.bytes)),
            (HashMap::new(), true),
            |operation| operation.with_table(warehouse.write()),
        );
        stored.await.map_err(judged_server)?;
        copied.push((warehouse.location(&target), file.bytes));
    }
    Ok(copied)
}

/// The version of `key` the attempt stored; a file it did not store refuses the commit.
fn stored_version(request: &TableFinish, key: &str) -> Result<ulid::Ulid, FinishError> {
    let stored = request.outputs.get(key).copied();
    stored.ok_or_else(|| refused(format!("{key} is no output of this run")))
}

type Body = aruna_core::stream::BackendStream<Result<Bytes, aruna_core::stream::StreamError>>;

async fn open(
    state: &ServerState,
    auth: &AuthContext,
    info: &BucketInfo,
    (bucket, key): (&str, &str),
    version: ulid::Ulid,
) -> Result<Body, FinishError> {
    let read = GetObjectOperation::new(GetObjectInput {
        bucket: bucket.to_string(),
        key: key.to_string(),
        version_id: Some(version),
        range: None,
        group_id: info.group_id,
        user_identity: auth.user_id,
        realm_id: state.get_realm_id(),
        node_id: state.get_node_id(),
    });
    match drive(read, state.get_ctx().as_ref()).await {
        Ok(result) => Ok(result.blob),
        Err(error) => Err(read_failure(error, (bucket, key))),
    }
}

/// An object that is gone, denied or governed refuses the commit for good; any other failure,
/// such as storage or every holder being unreachable, may clear on a later pass.
fn read_failure(error: GetObjectError, (bucket, key): (&str, &str)) -> FinishError {
    let message = format!("{bucket}/{key} is not readable: {error}");
    match error {
        GetObjectError::NoSuchKey
        | GetObjectError::NoSuchVersion
        | GetObjectError::DeleteMarker
        | GetObjectError::InvalidRange
        | GetObjectError::HolderAccessDenied
        | GetObjectError::GovernedUnavailable
        | GetObjectError::ReferenceChecksumMismatch
        | GetObjectError::HistoricalReferenceUnavailable
        | GetObjectError::ReferenceAdvanceExhausted => refused(message),
        _ => retry(message),
    }
}

async fn read_whole(
    state: &ServerState,
    auth: &AuthContext,
    info: &BucketInfo,
    object: (&str, &str),
    version: ulid::Ulid,
) -> Result<Bytes, FinishError> {
    let body = open(state, auth, info, object, version).await?;
    let chunks: Vec<Bytes> = body.try_collect().await.map_err(retry)?;
    Ok(chunks.concat().into())
}

/// Builds the next snapshot on the current metadata and moves the pointer in one transaction
/// with the receipt. `false` when another writer moved the pointer or a job row first.
async fn commit_once(
    state: &ServerState,
    warehouse: &Warehouse<'_>,
    request: &TableFinish,
    files: &[(String, u64)],
) -> Result<bool, FinishError> {
    let job = &request.job;
    let (namespace, table) = (job.namespace.as_str(), job.table.as_str());
    let current = pointer(warehouse, namespace, table).await.map_err(judged)?;
    let (head, current) = current.ok_or_else(|| refused("the table was dropped"))?;
    if current.table_uuid != job.table_uuid {
        return Err(refused("the table was replaced after admission"));
    }
    let before = metadata(warehouse, &current).await.map_err(judged)?;
    let task = QueryTask::FinishCommit {
        input: IcebergInput {
            bucket: warehouse.bucket.clone(),
            metadata_location: current.metadata_location.clone(),
            snapshot_id: None,
        },
        files: files.to_vec(),
        base_snapshot_id: job.base_snapshot_id,
        replaced: job.replaced.clone(),
    };
    let root = table_root(namespace, table, &current.table_uuid);
    let scope = (&warehouse.info, warehouse.registration.incarnation);
    let auth = warehouse.auth;
    let output = run_reading(
        (state, auth, &job.grant),
        scope,
        (&warehouse.bucket, &root),
        task,
    )
    .await;
    let output = output.map_err(|error| match error.status_code() {
        StatusCode::CONFLICT => refused(format!("the compaction base no longer holds: {error}")),
        _ => judged_server(error),
    })?;
    let QueryOutput::Committed {
        location,
        json,
        snapshot_id,
        manifests,
    } = output
    else {
        return Err(retry("the worker answered another task"));
    };
    let inside = |location: &str| {
        let key = warehouse.key_of(location).unwrap_or_default().to_string();
        key.starts_with(&format!("{root}metadata/")).then_some(key)
    };
    for manifest in manifests {
        let key = inside(&manifest.location).ok_or_else(|| retry("a manifest is outside"))?;
        let stored = warehouse.store(&key, manifest.bytes, |operation| operation.create_only());
        stored.await.map_err(judged)?;
    }
    let key = inside(&location).ok_or_else(|| retry("the metadata is outside the table"))?;
    let stored = warehouse.store(&key, json.clone().into_bytes(), |put| put.create_only());
    stored.await.map_err(judged)?;
    let next = TablePointer {
        sequence_number: current.sequence_number + 1,
        metadata_location: location.clone(),
        updated_at_ms: aruna_clock::unix_timestamp_millis(),
        ..current.clone()
    };
    let entry = RetirementEntry {
        kind: RetiredKind::ReplacedMetadata,
        namespace: namespace.to_string(),
        table: table.to_string(),
        table_uuid: current.table_uuid.clone(),
        metadata_location: current.metadata_location.clone(),
        removed_manifest_lists: removed_lists(&before, &json),
        purge_requested: false,
        retired_at_ms: next.updated_at_ms,
    };
    let retired = ledger_row(&warehouse.bucket, &entry).map_err(judged)?;
    let receipt = TableReceipt {
        attempt: request.attempt,
        bucket: warehouse.bucket.clone(),
        incarnation: job.incarnation,
        namespace: namespace.to_string(),
        table: table.to_string(),
        table_uuid: job.table_uuid.clone(),
        metadata_location: location,
        snapshot_id,
        output_summary: format!("{} files", files.len()),
    };
    let receipt = receipt.to_bytes().map_err(retry)?;
    let before = current.metadata_location.as_str();
    let next_location = next.metadata_location.as_str();
    let files = file_guards((warehouse, &job.grant), &root, (before, next_location)).await;
    let files = files.map_err(judged)?;
    let bytes = next.to_json().map_err(retry)?;
    // A heartbeat that rewrote the job row only reruns the move, never the commit.
    for _ in 0..COMMIT_TRIES {
        let rows = vec![
            retired.clone(),
            (
                JOB_COMMIT_KEYSPACE.to_string(),
                TableReceipt::key(request.job_id),
                receipt.clone().into(),
            ),
        ];
        let moved = move_pointer(
            state,
            warehouse,
            request,
            (head, bytes.clone()),
            (rows, &files),
        );
        match moved.await? {
            true => return Ok(true),
            false if receipt_held(state, request).await? => return Ok(true),
            false => {}
        }
        let moved = pointer(warehouse, namespace, table).await.map_err(judged)?;
        if moved.map(|(version, _)| version) != Some(head) {
            return Ok(false);
        }
    }
    Ok(false)
}

type Rows = Vec<(String, aruna_core::types::Key, Value)>;
/// Rows the pointer move requires as read, each by keyspace and key.
type Guards = [(String, aruna_core::types::Key, Option<Value>)];

/// Moves the pointer from `head` in one transaction that guards on the job row as read and an
/// absent receipt, and writes `rows` with it. `false` when a guard or the head moved.
async fn move_pointer(
    state: &ServerState,
    warehouse: &Warehouse<'_>,
    request: &TableFinish,
    (head, bytes): (ulid::Ulid, Vec<u8>),
    (rows, files): (Rows, &Guards),
) -> Result<bool, FinishError> {
    let job = &request.job;
    let key = TableReceipt::key(request.job_id);
    let read = drive(
        CommitRowsOperation::new(request.job_id),
        state.get_ctx().as_ref(),
    )
    .await;
    let (job_row, held) = read.map_err(retry)?;
    let job_row: Value = job_row.ok_or(FinishError::ClaimLost)?;
    if held.is_some() {
        return Ok(true);
    }
    fenced(
        &JobRecord::from_bytes(job_row.as_ref()).map_err(retry)?,
        request,
    )?;
    let mut guards = vec![
        (JOB_KEYSPACE.to_string(), key.clone(), Some(job_row)),
        (JOB_COMMIT_KEYSPACE.to_string(), key, None),
    ];
    // Every file the commit adds must still be stored as it was checked.
    guards.extend(files.iter().cloned());
    let pointer_file = pointer_key(&job.namespace, &job.table);
    let stored = warehouse.store(&pointer_file, bytes, |operation| {
        let operation = operation.with_expected_head(Some(head));
        operation.with_fence(guards, Vec::new()).with_rows(rows)
    });
    match stored.await {
        Ok(_) => Ok(true),
        Err(error) if error.status == StatusCode::CONFLICT => Ok(false),
        Err(error) => Err(judged(error)),
    }
}

/// A table a job may write: its bucket, incarnation and current pointer.
pub(crate) struct JobTarget {
    pub info: BucketInfo,
    pub incarnation: u128,
    pub pointer: TablePointer,
    pub root: String,
}

/// Admits `namespace.table` of `bucket` as a job's target: WRITE on the table, and a bucket that
/// is not vault locked.
pub(crate) async fn job_target(
    state: &ServerState,
    auth: &AuthContext,
    (bucket, namespace, table): (&str, &str, &str),
) -> Result<JobTarget, ServerError> {
    let warehouse = Warehouse::open(state, auth, bucket).await?;
    if !(valid_name(namespace) && valid_name(table)) {
        return Err(IcebergError::bad("the table name is not valid").into());
    }
    warehouse
        .allow(&table_path(namespace, table), Permission::WRITE)
        .await?;
    let mode = drive(ReadModeOperation::new(bucket), state.get_ctx().as_ref()).await;
    let mode = mode.map_err(|error| ServerError::InternalError(error.into()))?;
    if matches!(mode, EncryptionMode::VaultLocked) {
        return Err(ServerError::Refused(
            StatusCode::FORBIDDEN,
            "bucket_locked",
            "table jobs do not write vault locked buckets".to_string(),
        ));
    }
    let current = pointer(&warehouse, namespace, table).await?;
    let missing = || IcebergError::missing("NoSuchTableException", "no such table");
    let (_, pointer) = current.ok_or_else(missing)?;
    Ok(JobTarget {
        root: table_root(namespace, table, &pointer.table_uuid),
        incarnation: warehouse.registration.incarnation,
        info: warehouse.info,
        pointer,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outages_are_retried() {
        // A missing file refuses the commit; an outage of every holder only delays it.
        let object = ("scratch", "_query_jobs/a/part-0.parquet");
        let gone = read_failure(GetObjectError::NoSuchKey, object);
        assert!(matches!(gone, FinishError::Refused(_)), "{gone:?}");
        let outage = read_failure(GetObjectError::HoldersUnavailable, object);
        assert!(matches!(outage, FinishError::Retry(_)), "{outage:?}");
        let denied = read_failure(GetObjectError::HolderAccessDenied, object);
        assert!(matches!(denied, FinishError::Refused(_)), "{denied:?}");
    }
}
