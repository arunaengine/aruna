//! Stores object writes of REST and MCP callers on this node: text bodies and streamed bodies,
//! with the realm's quota, routing and placement gate, then records their events and usage.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::stream::BackendStream;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::blob::{BucketInfo, CONTENT_TYPE_KEY};
use aruna_ops_data::replication::live_queue::{CompletePutInput, CompletePutOperation};
use aruna_ops_data::s3::object::put::{
    PutObjectConfig, PutObjectError, PutObjectInput, PutObjectOperation, PutObjectResult,
};
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::groups::routing::{BucketRules, SnapshotOperation};
use aruna_ops_identity::placement::policy::gate::GateOperation;
use aruna_runner::driver::{drive, node_routing};
use bytes::Bytes;
use futures_util::stream;
use rmcp::schemars;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct WriteObjectInput {
    /// Bucket name as the S3 surface uses it, for example `project-data`. It
    /// must already exist and the caller needs write permission on it.
    pub bucket: String,
    /// Object key inside the bucket, for example `notes/summary.md`. Relative,
    /// with no leading slash, no `..` segment, and no control character. An
    /// existing key is replaced with a new version.
    pub key: String,
    /// The full UTF-8 body to store, at most 1048576 bytes. This tool writes
    /// text only; binary content must go through the S3 surface.
    pub text: String,
    /// MIME type recorded for the object, for example `application/json`.
    /// Defaults to `text/plain; charset=utf-8`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// Optional `node_id` from `list_buckets` that holds the bucket. Omit it to run the call
    /// on the node that holds the bucket, found by its name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, utoipa::ToSchema)]
pub struct WriteObjectOutput {
    pub bucket: String,
    pub key: String,
    pub version_id: String,
    pub size: u64,
    pub content_type: String,
    /// The node that answered the call.
    pub node_id: String,
}

/// The body of a relayed text write.
#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct TextObjectRequest {
    pub key: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}

/// Stores a checked text write on this node as one new version of its key, with `tags` as
/// server-set version metadata.
pub async fn store_text(
    state: &Arc<ServerState>,
    auth: &AuthContext,
    bucket_info: &BucketInfo,
    input: WriteObjectInput,
    tags: HashMap<String, String>,
) -> Result<WriteObjectOutput, crate::error::ServerError> {
    let size = input.text.len();
    let content_type = input
        .content_type
        .clone()
        .unwrap_or_else(|| "text/plain; charset=utf-8".to_string());
    let body = BackendStream::new(stream::iter([Ok::<Bytes, std::io::Error>(Bytes::from(
        input.text.into_bytes(),
    ))]));
    let metadata = tags
        .into_iter()
        .chain([(CONTENT_TYPE_KEY.to_string(), content_type.clone())])
        .collect();
    let result = store_stream(
        state,
        auth,
        bucket_info,
        (&input.bucket, &input.key),
        (body, Some(size as u64)),
        (metadata, false),
        |operation| operation,
    )
    .await?;
    Ok(WriteObjectOutput {
        node_id: state.get_node_id().to_string(),
        bucket: input.bucket,
        key: input.key,
        version_id: result.version_id.to_string(),
        size: result.location.blob_size,
        content_type,
    })
}

/// The bytes of an object write and their length, when known.
pub type PutBody = (
    BackendStream<Result<Bytes, aruna_core::stream::StreamError>>,
    Option<u64>,
);

/// Stores `body` as a new version of `key` with the caller's quota, routing and restrictions,
/// then queues replication like every other write.
pub async fn store_stream(
    state: &ServerState,
    auth: &AuthContext,
    bucket_info: &BucketInfo,
    target: (&str, &str),
    body: PutBody,
    options: (HashMap<String, String>, bool),
    shape: impl FnOnce(PutObjectOperation) -> PutObjectOperation,
) -> Result<PutObjectResult, crate::error::ServerError> {
    let put = put_stream(state, auth, bucket_info, target, body, options, shape);
    put.await?.map_err(put_server_error)
}

/// The object write of [`store_stream`]; a refused write comes back as its own error.
async fn put_stream(
    state: &ServerState,
    auth: &AuthContext,
    bucket_info: &BucketInfo,
    target: (&str, &str),
    body: PutBody,
    options: (HashMap<String, String>, bool),
    shape: impl FnOnce(PutObjectOperation) -> PutObjectOperation,
) -> Result<Result<PutObjectResult, PutObjectError>, crate::error::ServerError> {
    let operation = prepare_put(state, auth, bucket_info, target, body, options).await?;
    let result = match drive(shape(operation), &state.get_ctx()).await {
        Ok(result) => result,
        Err(error) => return Ok(Err(error)),
    };
    finish_put(state, auth, bucket_info, target, &result).await;
    Ok(Ok(result))
}

/// The object write of `body` to `target`, with the realm's quota, routing and placement gate,
/// for a caller that runs it itself.
pub async fn prepare_put(
    state: &ServerState,
    auth: &AuthContext,
    bucket_info: &BucketInfo,
    (bucket, key): (&str, &str),
    (body, content_length): PutBody,
    (metadata, create_only): (HashMap<String, String>, bool),
) -> Result<PutObjectOperation, crate::error::ServerError> {
    use crate::error::ServerError;
    let internal =
        |error: &dyn std::fmt::Display| ServerError::InternalError(error.to_string().into());
    let realm = drive(
        GetConfigOperation::new(state.get_realm_id()),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| internal(&error))?;
    let quota_ceiling = realm.quota.effective_group_ceiling(&bucket_info.group_id);
    let routing = drive(
        SnapshotOperation::new(
            &node_routing(&state.get_ctx()),
            (bucket_info).group_id,
            BucketRules::of(bucket_info),
        ),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| internal(&error))?;
    let gate = drive(
        GateOperation::new(state.get_realm_id(), unix_timestamp_millis()),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| internal(&error))?;
    let mut operation = PutObjectOperation::new(PutObjectConfig {
        user_id: auth.user_id,
        group_id: bucket_info.group_id,
        realm_id: state.get_realm_id(),
        node_id: state.get_node_id(),
        request: PutObjectInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            content_length,
            body: Some(body),
        },
        expected_checksums: Vec::new(),
        checksum_type: None,
        exists: false,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling,
        routing,
    })
    .with_rocrate_limits(state.rocrate_limits().clone())
    .with_metadata(metadata)
    .with_restrictions(auth.path_restrictions.clone());
    if let Some(gate) = gate {
        operation = operation.with_gate(gate);
    }
    if create_only {
        operation = operation.create_only();
    }
    Ok(operation)
}

/// Records a finished write's events and usage, as every object write does; best effort.
pub async fn finish_put(
    state: &ServerState,
    auth: &AuthContext,
    bucket_info: &BucketInfo,
    (bucket, key): (&str, &str),
    result: &PutObjectResult,
) {
    let completed = drive(
        CompletePutOperation::new(CompletePutInput {
            realm_id: state.get_realm_id(),
            node_id: state.get_node_id(),
            auth: auth.clone(),
            group_id: bucket_info.group_id,
            bucket: bucket.to_string(),
            key: key.to_string(),
            version_id: result.version_id,
            size_bytes: result.location.blob_size,
        }),
        &state.get_ctx(),
    )
    .await;
    if let Err(error) = completed {
        tracing::warn!(%bucket, %key, %error, "A stored object's events and usage were not recorded");
    }
}

pub fn put_server_error(error: PutObjectError) -> crate::error::ServerError {
    use crate::error::ServerError;
    use aruna_ops_data::s3::purge_fence::PurgeFenceError;
    match error {
        error @ (PutObjectError::MissingBody
        | PutObjectError::IncompleteBody
        | PutObjectError::MissingExpectedChecksum(_)
        | PutObjectError::ChecksumMismatch(_)
        | PutObjectError::Unmapped) => ServerError::BadRequestReason(error.to_string()),
        error @ PutObjectError::QuotaExceeded { .. } => ServerError::Conflict(error.to_string()),
        error @ PutObjectError::UsageRebuilding => {
            ServerError::ServiceUnavailableReason(error.to_string())
        }
        PutObjectError::Distribution(error) => ServerError::from(error),
        PutObjectError::InvalidOperationState => {
            ServerError::InternalError("invalid object write state".to_string().into())
        }
        PutObjectError::NoTransactionFound => {
            ServerError::InternalError("object write transaction is missing".to_string().into())
        }
        PutObjectError::MissingOutput => {
            ServerError::InternalError("object write output is missing".to_string().into())
        }
        PutObjectError::MissingHash(hash) => {
            ServerError::InternalError(format!("object hash is missing: {hash}").into())
        }
        PutObjectError::InvalidPreassignedVersion => {
            ServerError::InternalError("invalid object version".to_string().into())
        }
        PutObjectError::ObjectExists | PutObjectError::SameObject(_) => ServerError::Refused(
            http::StatusCode::CONFLICT,
            "name_taken",
            "another file took this name during the upload; upload again".to_string(),
        ),
        PutObjectError::PreconditionFailed => ServerError::PreconditionFailed(
            "object ETag did not match If-Match precondition".to_string(),
        ),
        PutObjectError::PutObjectFailed => {
            ServerError::InternalError("object write failed".to_string().into())
        }
        error @ (PutObjectError::HeadChanged | PutObjectError::FenceTaken) => {
            ServerError::Conflict(error.to_string())
        }
        PutObjectError::PurgeFence(PurgeFenceError::TableBucket) => ServerError::Forbidden,
        error @ (PutObjectError::StorageError(_)
        | PutObjectError::WriteFailed(_)
        | PutObjectError::BlobWriteFailed(_)
        | PutObjectError::ConversionError(_)
        | PutObjectError::UsageUpdateError(_)
        | PutObjectError::QuotaGateError(_)
        | PutObjectError::RoutingFailed(_)
        | PutObjectError::BackendFenceError(_)
        | PutObjectError::ManagedCopyError(_)
        | PutObjectError::PolicyError(_)
        | PutObjectError::PolicyGate(_)
        | PutObjectError::PurgeFence(_)
        | PutObjectError::ImportRemoved
        | PutObjectError::VersionExists
        | PutObjectError::HistoryDeleted) => ServerError::InternalError(error.into()),
    }
}
