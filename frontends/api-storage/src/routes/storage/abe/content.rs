//! Reads a pinned version with an archive-bound transient object key.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{VersionQuery, abe_error, authorize_version, read_envelope, version_path};
use crate::auth::{RealmAuth, ValidatedBearer};
use crate::download::range_request;
use crate::download::{self, AdmissionError};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::object_key::ObjectKey;
use crate::rate_limit::LocalKey;
use crate::routes::relay::{RestRead, holder_stream, missed_stream};
use crate::server::state::ServerState;
use aruna_core::structs::storage::abe::AbeError;
use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation};
use aruna_ops_data::transfer::read::ReadObjectOperation;
use aruna_runner::driver::drive;
use axum::Extension;
use axum::extract::{Query, State};
use axum::response::Response;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use http::{HeaderMap, StatusCode, header};
use std::sync::Arc;

fn read_error(error: GetObjectError) -> ServerError {
    match error {
        GetObjectError::Abe(e) => abe_error(e),
        GetObjectError::InvalidRange => ServerError::Refused(
            StatusCode::RANGE_NOT_SATISFIABLE,
            "invalid_range",
            "the range is not satisfiable".into(),
        ),
        GetObjectError::ConversionError(aruna_core::errors::ConversionError::BucketKey(
            aruna_core::structs::storage::encryption::BucketKeyError::Locked(_),
        )) => abe_error(AbeError::Required),
        GetObjectError::NoSuchKey | GetObjectError::NoSuchVersion => ServerError::NotFound,
        // Permanent reference refusals: a retry cannot change their answer.
        GetObjectError::HistoricalReferenceUnavailable => ServerError::Conflict(
            "the source no longer serves this reference version; read the current version".into(),
        ),
        error @ GetObjectError::ReferenceAdvanceExhausted => {
            ServerError::Conflict(error.to_string())
        }
        error @ (GetObjectError::ReferenceChecksumMismatch | GetObjectError::FileChanged) => {
            ServerError::PreconditionFailed(error.to_string())
        }
        error @ GetObjectError::BackendMissing(_) => {
            ServerError::ServiceUnavailableReason(error.to_string())
        }
        _ => ServerError::ServiceUnavailable,
    }
}
#[utoipa::path(get, path = "/data/blobs/content", tag = "data/blobs",
    summary = "Read a pinned object",
    description = r#"Streams the plaintext of one pinned version, optionally over one HTTP range.

**Authentication**: A realm bearer token and full READ authorization are required before key admission.

**Behavior**
- Binary fields use padded base64; version and request ids use ULIDs.
- Encrypted versions without an envelope require bucket unlock.
- A member of a distributed bucket that keeps no records of the key's range streams the answer
  of a holder, which it asks with the caller's token, range and object key."#,
    params(("bucket" = String, Query, description = "Node-local S3 bucket name"), ("key" = String, Query, description = "Literal object key"), ("version_id" = String, Query, description = "Pinned version ULID"),
        ("x-aruna-object-key" = Option<String>, Header, description = "Padded base64 of a 32-byte object private key, removed before tracing"),
        ("Range" = Option<String>, Header, description = "One HTTP bytes range")),
    responses((status = 200, description = "Pinned plaintext stream", content_type = "application/octet-stream"),
        (status = 206, description = "Pinned plaintext range", content_type = "application/octet-stream"),
        (status = 400, body = ErrorResponse, description = "Invalid encoding or range syntax"),
        (status = 403, body = ErrorResponse, description = "READ refused or wrong object key"), (status = 404, body = ErrorResponse, description = "Version missing"),
        (status = 409, body = ErrorResponse, description = "Envelope pending, stale version, or a reference version its source no longer serves"),
        (status = 412, body = ErrorResponse, description = "The reference source no longer matches its recorded checksum, or a linked file changed outside Aruna"), (status = 416, body = ErrorResponse, description = "Range not satisfiable"),
        (status = 423, body = ErrorResponse, description = "Locked, object key required"),
        (status = 503, body = ErrorResponse, description = "Download or storage unavailable, or no holder of the key's range answered")), security(("bearer_auth" = [])))]
pub async fn content(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Extension(object): Extension<ObjectKey>,
    Query(query): Query<VersionQuery>,
    headers: HeaderMap,
) -> ServerResult<Response> {
    let (version, info) = authorize_version(&state, &auth, &query).await?;
    let private = object.0.map_err(|_| ServerError::BadRequest)?;
    let mut sent = HeaderMap::new();
    if let Some(range) = headers.get(header::RANGE) {
        sent.insert(header::RANGE, range.clone());
    }
    if let Some(private) = &private {
        let encoded = zeroize::Zeroizing::new(STANDARD.encode(private.bytes().expose()));
        let mut value =
            http::HeaderValue::from_str(&encoded).map_err(|_| ServerError::BadRequest)?;
        value.set_sensitive(true);
        sent.insert("x-aruna-object-key", value);
    }
    let path = version_path("/data/blobs/content", &query);
    let relayed = RestRead {
        info: &info,
        key: &query.key,
        version: Some(version),
        headers: &headers,
        path: &path,
        bearer: bearer.as_ref(),
    };
    if let Some(answer) = holder_stream(&state, &relayed, &sent).await? {
        return Ok(answer);
    }
    let keyed = private.is_some();
    let range = range_request(&headers).map_err(|_| ServerError::BadRequest)?;
    let input = GetObjectInput {
        bucket: query.bucket.clone(),
        key: query.key.clone(),
        version_id: Some(version),
        range,
        group_id: info.group_id,
        user_identity: auth.user_id,
        realm_id: auth.realm_id,
        node_id: state.get_node_id(),
    };
    let restrictions = auth.path_restrictions.clone();
    let permit = download::admit(&state, LocalKey::User(auth.user_id)).map_err(|e| match e {
        AdmissionError::Total => ServerError::ServiceUnavailable,
        AdmissionError::User => ServerError::Refused(
            StatusCode::TOO_MANY_REQUESTS,
            "download_capacity",
            "download capacity exhausted".into(),
        ),
    })?;
    // A keyed read of a pending version promotes it under the object key first.
    let result = match private {
        Some(private) => {
            let limits = state.rocrate_limits();
            let read = ReadObjectOperation::new(input, restrictions, private, limits);
            drive(read, &state.get_ctx()).await
        }
        None => {
            let operation = GetObjectOperation::new(input).with_restrictions(restrictions);
            drive(operation, &state.get_ctx()).await
        }
    };
    // A member may hold the record of a version and not its bytes.
    let elsewhere = matches!(result, Err(GetObjectError::HeldElsewhere(_)));
    let result = match result {
        Err(GetObjectError::ConversionError(aruna_core::errors::ConversionError::BucketKey(
            aruna_core::structs::storage::encryption::BucketKeyError::Locked(_),
        ))) if !keyed => {
            // A version without an envelope needs bucket unlock, not an object key.
            read_envelope(&state, &query, version).await?;
            return Err(abe_error(AbeError::Required));
        }
        result => result.map_err(read_error),
    };
    if (elsewhere || matches!(result, Err(ServerError::NotFound)))
        && let Some(answer) = missed_stream(&state, &relayed, &sent).await?
    {
        return Ok(answer);
    }
    let result = result?;
    let mut response = Response::new(download::body(result.blob, permit));
    let (status, length) = match result.resolved_range {
        Some(range) => {
            response.headers_mut().insert(
                header::CONTENT_RANGE,
                range
                    .content_range
                    .parse()
                    .map_err(|_| ServerError::BadRequest)?,
            );
            (StatusCode::PARTIAL_CONTENT, range.content_length as u64)
        }
        None => (StatusCode::OK, result.info.size),
    };
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        length
            .to_string()
            .parse()
            .map_err(|_| ServerError::BadRequest)?,
    );
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/octet-stream"),
    );
    response.headers_mut().insert(
        header::ACCEPT_RANGES,
        http::HeaderValue::from_static("bytes"),
    );
    Ok(response)
}
