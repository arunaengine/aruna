//! Destination realm routes of an export from another realm: sign an import intent, then admit
//! the source's grant, pull or accept the pushed artifact, and start the upload-backed import.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::UnrestrictedAuth;
use crate::cors::INTENT_HEADER;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::routes::federation::export::{decode_header, grant_header, transfer_refused};
use crate::routes::rocrate_import::{
    ImportMetadataRequest, ImportSourceRequest, ImportTargetRequest, SubmitImportRequest,
    SubmitImportResponse, UploadRoCrateResponse, owner_node_url, parse_import_metadata,
    parse_import_target, submit_import, upload_response,
};
use crate::server::state::ServerState;
use aruna_clock::{unix_timestamp_millis, unix_timestamp_secs};
use aruna_core::errors::BlobError;
use aruna_core::federation::Signed;
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::job::input::{RoCrateMediaType, RoCrateUploadRecord};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::transfer::{ExportGrant, ImportDestination, ImportIntent, TransferError};
use aruna_ops_work::federation::import::{
    AuthorizeImportOperation, GRANT_HEADER, ImportError, ReusableUploadOperation,
    WriteImportOperation, answer_error, header_value,
};
use aruna_ops_work::federation::records::ImportRecord;
use aruna_ops_work::federation::transfer::{
    AdmitTransferConfig, AdmitTransferOperation, IssueIntentConfig, IssueIntentOperation,
    TransferAdmitError,
};
use aruna_ops_work::jobs::import::upload::{
    CreateRoCrateConfig, CreateRoCrateError, CreateRoCrateOperation,
};
use aruna_ops_work::jobs::import::upload_store::WriteUploadOperation;
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use chrono::Utc;
use futures_util::{Stream, StreamExt, stream};
use serde::Deserialize;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

const SECRET_LEN: usize = 32;
const PULL_TIMEOUT: Duration = Duration::from_secs(30 * 60);

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(create_intent))
        .routes(routes!(create_import))
}

#[derive(Clone, Debug, Deserialize, ToSchema)]
pub struct ImportIntentRequest {
    pub group_id: String,
    pub bucket: String,
    pub prefix: String,
    pub metadata_path: String,
    /// Largest artifact accepted; at most and by default the node's direct-upload limit.
    #[serde(default)]
    pub max_bytes: Option<u64>,
    /// Hex SHA-256 of the secret this realm's portal keeps.
    pub nonce: String,
}

#[derive(Clone, Debug, Deserialize, ToSchema)]
pub struct FederatedImportRequest {
    #[schema(value_type = Object)]
    pub intent: Signed<ImportIntent>,
    #[schema(value_type = Object)]
    pub grant: Signed<ExportGrant>,
    /// Hex of the 32 byte secret whose SHA-256 is the intent nonce.
    pub secret: String,
}

/// An admitted push of another realm's artifact into the upload route.
pub(crate) struct Push {
    pub intent: Signed<ImportIntent>,
    pub grant: Signed<ExportGrant>,
    pub key: String,
}

#[utoipa::path(
    post,
    path = "/federation/import-intents",
    tag = "federation",
    summary = "Sign an import intent for another realm's export",
    description = r#"Signs the intent that lets the caller import from another realm into one destination.

**Authentication**: unrestricted bearer token of this realm, also of a federated session.

**Behavior**
- The caller needs WRITE on the destination bucket and metadata path, and the deny-only policies
  of operation `federation.import` must allow it.
- The intent names this realm's current descriptor digest, the caller, the destination, the size
  limit and the nonce, and lives 24 hours. It is not renewable.
- The destination names this node, which holds the bucket. Only this node accepts the push and
  the import of the intent; another node answers 409 with code `import_other_node`."#,
    request_body(
        content = ImportIntentRequest,
        example = json!({ "group_id": "01JGR0VP0123456789ABCDEFGH", "bucket": "lab", "prefix": "imports", "metadata_path": "datasets/run", "max_bytes": 1073741824, "nonce": "<hex sha256 of the browser secret>" })
    ),
    responses(
        (status = 200, description = "The signed import intent", body = serde_json::Value,
            example = json!({ "payload": { "realm_id": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31], "descriptor_digest": "<hex>", "principal": { "user_ulid": "01JDNA0123456789ABCDEFGHJK", "realm_id": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31] }, "destination": { "node_id": "1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978", "group_id": "01JGR0VP0123456789ABCDEFGH", "bucket": "lab", "prefix": "imports", "metadata_path": "datasets/run" }, "max_bytes": 1073741824, "nonce": "<hex>", "issued_at": 1791000000, "expires_at": 1791086400, "intent_id": "01J1NTENT0123456789ABCDEFG" }, "signer": "Realm", "signature": "<hex>" })),
        (status = 400, description = "Malformed body, a malformed nonce, id, bucket, prefix or path", body = ErrorResponse),
        (status = 403, description = "WRITE or a policy denied the import (code `import_denied`), or federation is not set up (code `federation_disabled`)", body = ErrorResponse),
        (status = 404, description = "The destination bucket does not exist", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn create_intent(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    JsonBody(request): JsonBody<ImportIntentRequest>,
) -> ServerResult<Json<Signed<ImportIntent>>> {
    if !hex::decode(&request.nonce).is_ok_and(|bytes| bytes.len() == SECRET_LEN) {
        return Err(ServerError::BadRequestReason(
            "nonce must be a hex SHA-256 digest".into(),
        ));
    }
    let limits = state.rocrate_limits();
    let target = ImportTargetRequest {
        bucket: request.bucket,
        prefix: request.prefix,
    };
    let target = parse_import_target(target, limits.key_bytes)?;
    let metadata = ImportMetadataRequest {
        group_id: request.group_id,
        path: request.metadata_path,
        public: false,
    };
    let metadata = parse_import_metadata(metadata, limits.key_bytes)?;
    let destination = ImportDestination {
        node_id: state.get_node_id(),
        group_id: metadata.group_id,
        bucket: target.bucket,
        prefix: target.prefix,
        metadata_path: metadata.path,
    };
    let context = state.get_ctx();
    let authorize =
        AuthorizeImportOperation::new(auth.clone(), destination.clone(), None, state.get_node_id());
    drive(authorize, context.as_ref())
        .await
        .map_err(import_refused)?;
    let limit = limits.direct_upload_bytes;
    let issue = IssueIntentOperation::new(IssueIntentConfig {
        realm_id: state.get_realm_id(),
        principal: auth.user_id,
        destination,
        max_bytes: request.max_bytes.unwrap_or(limit).min(limit),
        nonce: request.nonce.to_ascii_lowercase(),
        node_capabilities: state.node_capabilities().clone(),
        now: unix_timestamp_secs(),
        intent_id: ulid::Ulid::generate(),
    });
    let signed = drive(issue, &context).await.map_err(admission_refused)?;
    Ok(Json(signed))
}

#[utoipa::path(
    post,
    path = "/federation/imports",
    operation_id = "create_federation_import",
    tag = "federation",
    summary = "Import another realm's export",
    description = r#"Admits the source realm's grant for the caller's intent and starts the upload-backed import.

**Authentication**: unrestricted bearer token of the intent's principal; the browser secret
binds the call to the portal that requested the intent.

**Behavior**
- The intent must name this realm's current descriptor, this node and the secret; the grant must
  be signed by its source realm for this intent. WRITE and the `federation.import` policies are checked
  again, and on every step of the import job. An intent issued before a credential cutoff of its
  principal is refused.
- When an earlier push or pull of the same import key left an upload on this node, it is used
  once the source answers a HEAD of the artifact with the grant. Otherwise, also when that upload
  expired unused, this node pulls the artifact from the grant's artifact URL through its egress
  guard and binds the new upload instead. If either fails, the answer is 502 with code
  `pull_unreachable` and the source realm may push.
- A fresh intent and grant for the same transfer replace the stored ones, so an import paused by
  an expired consent continues as the same job. A push with fresh consent does the same.
- The import key covers source realm, document, dataset and selection digests, destination
  bucket, prefix and metadata path: a retry returns the same job with `created` false, a
  different plan for the same key is a 409. Existing keys are never overwritten."#,
    request_body(
        content = FederatedImportRequest,
        example = json!({ "intent": { "payload": { "realm_id": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31] }, "signer": "Realm", "signature": "<hex>" }, "grant": { "payload": { "source": [7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7] }, "signer": "Realm", "signature": "<hex>" }, "secret": "<hex of the 32 byte browser secret>" })
    ),
    responses(
        (status = 202, description = "The import job is recorded", body = SubmitImportResponse,
            example = json!({ "job_id": "01JJ0B0123456789ABCDEFGH1J", "created": true, "owner_node_url": "https://b.example.org/api/v1", "status_url": "https://b.example.org/api/v1/compute/jobs/01JJ0B0123456789ABCDEFGH1J", "report_url": "https://b.example.org/api/v1/compute/jobs/01JJ0B0123456789ABCDEFGH1J/report" })),
        (status = 400, description = "Malformed body, or a malformed secret", body = ErrorResponse),
        (status = 403, description = "The caller is not the intent's principal, the intent or grant was refused (code `transfer_rejected`), WRITE or a policy denied the import (code `import_denied`), or the source refused the pull (code `source_refused`)", body = ErrorResponse),
        (status = 409, description = "The import key is bound to a different plan, or to another transfer, owner or artifact (code `import_conflict`), or the intent names another node of this realm (code `import_other_node`)", body = ErrorResponse),
        (status = 502, description = "The source realm could not be reached, failed or was busy (code `pull_unreachable`) or sent another artifact (code `artifact_mismatch`)", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn create_import(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    JsonBody(request): JsonBody<FederatedImportRequest>,
) -> ServerResult<(StatusCode, Json<SubmitImportResponse>)> {
    let (intent, grant) = (request.intent, request.grant);
    if auth.user_id != intent.payload.principal {
        return Err(ServerError::Forbidden);
    }
    let secret = hex::decode(&request.secret)
        .ok()
        .filter(|secret| secret.len() == SECRET_LEN)
        .ok_or_else(|| ServerError::BadRequestReason("secret must be 32 hex bytes".into()))?;
    let key = admit(&state, &intent, &grant, Some(&secret)).await?;
    let (payload, granted) = (&intent.payload, &grant.payload);
    let reuse = ReusableUploadOperation::new(payload.clone(), granted.clone(), &key);
    let bound = drive(reuse, state.get_ctx().as_ref())
        .await
        .map_err(import_refused)?;
    let upload_id = match bound {
        // A bound upload starts or resumes only after the source confirms the grant again.
        Some(upload_id) => {
            source_request(&state, reqwest::Method::HEAD, &grant).await?;
            rebind(&state, &intent, &grant, &key, upload_id).await?;
            upload_id
        }
        None => {
            let record = pull_artifact(&state, &intent, &grant).await?;
            bind_upload(&state, &intent, &grant, &key, &record)
                .await?
                .upload_id
        }
    };
    let destination = intent.payload.destination;
    let submit = SubmitImportRequest {
        source: ImportSourceRequest::Upload {
            upload_id: upload_id.to_string(),
        },
        target: ImportTargetRequest {
            bucket: destination.bucket,
            prefix: destination.prefix,
        },
        metadata: ImportMetadataRequest {
            group_id: destination.group_id.to_string(),
            path: destination.metadata_path,
            public: false,
        },
        idempotency_key: Some(key),
    };
    submit_import(State(state), UnrestrictedAuth(auth), JsonBody(submit)).await
}

/// Admits a push from the source realm; `None` without intent and grant headers.
pub(crate) async fn admit_push(
    state: &ServerState,
    headers: &HeaderMap,
) -> ServerResult<Option<Push>> {
    let intent = decode_header::<Signed<ImportIntent>>(headers, INTENT_HEADER)?;
    let grant = grant_header(headers)?;
    let (intent, grant) = match (intent, grant) {
        (Some(intent), Some(grant)) => (intent, grant),
        (None, None) => return Ok(None),
        _ => return Err(ServerError::Unauthorized),
    };
    let key = admit(state, &intent, &grant, None).await?;
    Ok(Some(Push { intent, grant, key }))
}

/// The upload an earlier transfer of the same import key left on this node. After an import
/// used it, the answer still names it, so that import's idempotency key returns the same job.
/// An upload that expired unused is not returned; the push then stores and binds new bytes.
pub(crate) async fn pushed_upload(
    state: &ServerState,
    push: &Push,
) -> ServerResult<Option<UploadRoCrateResponse>> {
    let context = state.get_ctx();
    let (intent, grant) = (&push.intent.payload, &push.grant.payload);
    let reuse = ReusableUploadOperation::new(intent.clone(), grant.clone(), &push.key);
    let Some(upload_id) = drive(reuse, context.as_ref())
        .await
        .map_err(import_refused)?
    else {
        return Ok(None);
    };
    // The source's push confirms its grant again; a paused import resumes with this consent.
    rebind(state, &push.intent, &push.grant, &push.key, upload_id).await?;
    let record = aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::ReadUploadOperation::new(upload_id),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .map_err(|error| ServerError::InternalError(error.into()))?;
    let owner_node_url = owner_node_url(state).await?;
    match record {
        Some(record) => upload_response(&record, owner_node_url).map(Some),
        // An import job used the upload; its import key returns that job, never another one.
        None => Ok(Some(UploadRoCrateResponse {
            upload_id: upload_id.to_string(),
            blake3: grant.artifact_blake3.clone(),
            size: grant.artifact_size,
            expires_at: Utc::now().to_rfc3339(),
            owner_node_url,
        })),
    }
}

/// Checks a transferred upload against the grant and binds it to the intent and import key.
/// When a racing transfer bound its upload first, that one is kept and this spool discarded.
pub(crate) async fn bind_upload(
    state: &ServerState,
    intent: &Signed<ImportIntent>,
    grant: &Signed<ExportGrant>,
    key: &str,
    record: &RoCrateUploadRecord,
) -> ServerResult<RoCrateUploadRecord> {
    let expected = &grant.payload;
    if hex::encode(record.blake3) != expected.artifact_blake3
        || record.size != expected.artifact_size
    {
        expire_upload(state, record).await?;
        return Err(gateway(
            "artifact_mismatch",
            "the artifact does not match its grant".to_string(),
        ));
    }
    // Both callers bind right after the source confirmed the grant by a pull or a push.
    let binding = ImportRecord {
        intent: intent.clone(),
        grant: grant.clone(),
        confirmed: true,
    };
    let context = state.get_ctx();
    let write = WriteImportOperation::new(key, record.upload_id, binding);
    let bound = drive(write, context.as_ref()).await;
    if bound == Ok(record.upload_id) {
        return Ok(record.clone());
    }
    // A conflicting winner is a 409.
    expire_upload(state, record).await?;
    let bound = bound.map_err(import_refused)?;
    aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::ReadUploadOperation::new(bound),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .map_err(|error| ServerError::InternalError(error.into()))?
    .ok_or(ServerError::NotFound)
}

/// Expires an upload that no import will use, so the next hidden sweep removes it.
async fn expire_upload(state: &ServerState, record: &RoCrateUploadRecord) -> ServerResult<()> {
    let expired = RoCrateUploadRecord {
        expires_at_ms: 0,
        ..record.clone()
    };
    drive(WriteUploadOperation::new(expired), &state.get_ctx())
        .await
        .map_err(|error| ServerError::ServiceUnavailableReason(error.0))
}

/// A `Sync` byte stream over a response body, as the upload writer needs.
pub(crate) fn shared_stream(
    body: impl Stream<Item = reqwest::Result<bytes::Bytes>> + Send + 'static,
) -> BackendStream<Result<bytes::Bytes, aruna_core::stream::StreamError>> {
    let body = Mutex::new(Box::pin(
        body.map(|item| item.map_err(std::io::Error::other)),
    ));
    BackendStream::new(stream::poll_fn(move |cx| {
        let mut body = body.lock().unwrap_or_else(|error| error.into_inner());
        body.as_mut().poll_next(cx)
    }))
}

/// Admits the intent and grant against the current descriptor, then the import checks of the
/// intent's principal. `secret` is present when the browser posts it.
async fn admit(
    state: &ServerState,
    intent: &Signed<ImportIntent>,
    grant: &Signed<ExportGrant>,
    secret: Option<&[u8]>,
) -> ServerResult<String> {
    let admit = AdmitTransferOperation::new(AdmitTransferConfig {
        realm_id: state.get_realm_id(),
        intent: intent.clone(),
        grant: grant.clone(),
        secret: secret.map(<[u8]>::to_vec),
        now: unix_timestamp_secs(),
    });
    let context = state.get_ctx();
    let key = drive(admit, &context).await.map_err(admission_refused)?;
    let (payload, source) = (&intent.payload, Some(grant.payload.source));
    let authorize = AuthorizeImportOperation::new(
        principal(state, payload),
        payload.destination.clone(),
        source,
        state.get_node_id(),
    );
    drive(authorize, context.as_ref())
        .await
        .map_err(import_refused)?;
    Ok(key)
}

/// Pulls the artifact from the source realm with the grant into a new upload of `intent`'s
/// principal on this node.
async fn pull_artifact(
    state: &ServerState,
    intent: &Signed<ImportIntent>,
    grant: &Signed<ExportGrant>,
) -> ServerResult<RoCrateUploadRecord> {
    let context = state.get_ctx();
    let response = source_request(state, reqwest::Method::GET, grant).await?;
    let expires_at_ms =
        unix_timestamp_millis().saturating_add(state.rocrate_limits().upload_retention_ms);
    let config = CreateRoCrateConfig {
        upload_id: Ulid::generate(),
        owner: intent.payload.principal,
        media_type: RoCrateMediaType::Zip,
        expires_at_ms,
        max_bytes: grant.payload.artifact_size,
        deadline: None,
        blob: shared_stream(response.bytes_stream()),
    };
    drive(CreateRoCrateOperation::new(config), &context)
        .await
        .map_err(pull_failed)
}

/// The source ends a pull early or sends more than its grant names: both are its failures.
fn pull_failed(error: CreateRoCrateError) -> ServerError {
    match error {
        CreateRoCrateError::Blob(BlobError::StreamFailed(message)) => {
            import_refused(ImportError::Unreachable(message))
        }
        CreateRoCrateError::Blob(BlobError::SizeLimitExceeded { .. }) => gateway(
            "artifact_mismatch",
            "the artifact is larger than its grant".to_string(),
        ),
        error => error.into(),
    }
}

/// Replaces the intent and grant of a bound upload with a fresh consent to the same transfer.
async fn rebind(
    state: &ServerState,
    intent: &Signed<ImportIntent>,
    grant: &Signed<ExportGrant>,
    key: &str,
    upload_id: Ulid,
) -> ServerResult<()> {
    // Both callers bind right after the source confirmed the grant by a pull or a push.
    let binding = ImportRecord {
        intent: intent.clone(),
        grant: grant.clone(),
        confirmed: true,
    };
    let write = WriteImportOperation::new(key, upload_id, binding);
    let bound = drive(write, state.get_ctx().as_ref())
        .await
        .map_err(import_refused)?;
    if bound != upload_id {
        return Err(import_refused(ImportError::Conflict));
    }
    Ok(())
}

/// Sends `method` for the grant's artifact to the source realm through the egress guard.
async fn source_request(
    state: &ServerState,
    method: reqwest::Method,
    grant: &Signed<ExportGrant>,
) -> ServerResult<reqwest::Response> {
    let context = state.get_ctx();
    let unreachable = |error: String| import_refused(ImportError::Unreachable(error));
    let blob = context.blob_handle.as_ref().ok_or_else(|| {
        import_refused(ImportError::Storage("blob handle unavailable".to_string()))
    })?;
    let header = header_value(grant)
        .map_err(|error| import_refused(ImportError::Storage(error.to_string())))?;
    let response = blob
        .repository_request(method, grant.payload.artifact_url.clone())
        .map_err(|error| unreachable(error.to_string()))?
        .header(GRANT_HEADER, header)
        .timeout(PULL_TIMEOUT)
        .send()
        .await
        .map_err(|error| unreachable(error.to_string()))?;
    if !response.status().is_success() {
        return Err(import_refused(answer_error(response.status())));
    }
    Ok(response)
}

fn principal(state: &ServerState, intent: &ImportIntent) -> AuthContext {
    AuthContext {
        user_id: intent.principal,
        realm_id: state.get_realm_id(),
        path_restrictions: None,
        session: None,
    }
}

fn admission_refused(error: TransferAdmitError) -> ServerError {
    let message = error.to_string();
    match error {
        TransferAdmitError::Disabled => {
            ServerError::Refused(StatusCode::FORBIDDEN, "federation_disabled", message)
        }
        TransferAdmitError::Rejected(error) => transfer_refused(error),
        TransferAdmitError::CutOff => {
            ServerError::Refused(StatusCode::FORBIDDEN, "import_denied", message)
        }
        TransferAdmitError::Config(_) => ServerError::ServiceUnavailableReason(message),
        TransferAdmitError::Sign(_)
        | TransferAdmitError::NotFinished
        | TransferAdmitError::UnexpectedEvent => ServerError::InternalError(message.into()),
    }
}

fn import_refused(error: ImportError) -> ServerError {
    let message = error.to_string();
    match error {
        ImportError::Denied => {
            ServerError::Refused(StatusCode::FORBIDDEN, "import_denied", message)
        }
        ImportError::Unbound => {
            ServerError::Refused(StatusCode::FORBIDDEN, "import_denied", message)
        }
        ImportError::NoBucket => ServerError::NotFound,
        ImportError::OtherNode => {
            ServerError::Refused(StatusCode::CONFLICT, "import_other_node", message)
        }
        ImportError::Conflict => {
            ServerError::Refused(StatusCode::CONFLICT, "import_conflict", message)
        }
        ImportError::Expired => transfer_refused(TransferError::BadLifetime),
        ImportError::Storage(_) => ServerError::ServiceUnavailableReason(message),
        ImportError::Unreachable(_) => gateway("pull_unreachable", message),
        ImportError::Refused(_) => {
            ServerError::Refused(StatusCode::FORBIDDEN, "source_refused", message)
        }
    }
}

fn gateway(code: &'static str, message: String) -> ServerError {
    ServerError::Refused(StatusCode::BAD_GATEWAY, code, message)
}

#[cfg(test)]
#[path = "import_tests.rs"]
mod tests;
