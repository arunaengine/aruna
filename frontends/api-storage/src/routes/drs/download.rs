//! Serves the DRS download and w3id resolve routes and redeems download tickets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::holders::{chosen_holder, holder_hint, holder_redirect};
use super::resolve::resolve_object;
use super::{
    Caller, DATA_PREFIX, DownloadQuery, DrsError, DrsErrorPayload, ResolveOutcome, ResolveQuery,
    drs_auth, drs_denied_error, drs_error, routed_deadline,
};
use crate::download::{self, AdmissionError};
use crate::forwarded::client_ip;
use crate::rate_limit::LocalKey;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::distribution::ticket::SignedTicket;
use aruna_ops_data::distribution::ticket::{RedeemError, TicketInput, redeem_ticket};
use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation};
use aruna_ops_identity::auth::error::token_grant;
use aruna_runner::driver::drive;
use axum::Extension;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use std::sync::Arc;

#[utoipa::path(
    get,
    path = "/ga4gh/drs/v1/download",
    tag = "drs",
    summary = "Download the bytes of a DRS object",
    description = r#"Streams the bytes of a DRS object, or redirects to the node that serves them.

**Authentication**: optional, and it changes the result exactly as in the object lookup: an
anonymous caller downloads only publicly readable objects. A `ticket` from the node that
redirected here stands in for the caller's bearer token.

**Behavior**
- Every original download chooses who serves: for a distributed object two random holders with
  a fresh heartbeat, the one with more free download slots wins, and this node counts when it
  keeps the bytes; an ordinary object of another node is served by that node.
- When another node serves, the answer is a temporary redirect (307, `Cache-Control: no-store`)
  to its pinned download URL (`here=true`). For an authenticated caller the URL carries a
  single-use download ticket valid for a few seconds, because browsers drop `Authorization`
  on cross-origin redirects; the target checks the ticket, revocation and the caller's
  permission on its own path. A caller whose token cannot be named in a ticket (an external
  OIDC token) is served here when this node keeps the bytes; otherwise the answer is 503 with the
  pinned URL of the serving node, to request there with the same token.
- A pinned URL serves here and never chooses again; a holder that cannot serve answers 503 and
  the client retries the original URL.
- The 200 carries the raw bytes and a `Content-Length` taken from the stored object; no content type
  is asserted and range requests are not supported.
- Each transfer takes one node-wide download slot and one per-caller slot, keyed by user for an
  authenticated caller and by client address for an anonymous one; a slot that cannot be taken
  refuses the download rather than queueing it. Heartbeats report the slot use.

**Limits**
- A transfer that stalls for 20 seconds, or that is still running after 30 minutes, is cut mid-body:
  the 200 has already been sent, so a client must treat a body shorter than `Content-Length` as a
  failed download and retry."#,
    params(
        ("object_id" = String, Query, description = "Aruna data W3ID (content hash, versioned `s3` ARN or global id), short global id `/{realm-id}/{version-id}`, content-hash `ch` ARN, or versioned `s3` ARN locator, URL-encoded because these identifiers contain `:` and `/`"),
        ("here" = Option<bool>, Query, description = "Pinned URL: serve on this node and never redirect"),
        ("ticket" = Option<String>, Query, description = "Download ticket of the redirecting node; single use, never logged")
    ),
    responses(
        (status = 200, description = "Object bytes, streamed inline with a `Content-Length` header and no content type"),
        (status = 307, description = "Another node serves the bytes; `Location` is its pinned download URL, with a download ticket for an authenticated caller, and the answer is never cached"),
        (status = 400, description = "The identifier is not one of the accepted forms, or its content hash, key encoding or version is malformed", body = DrsErrorPayload),
        (status = 403, description = "An authenticated caller lacks READ, or the download ticket is refused; an anonymous caller gets 404 instead, so existence stays hidden", body = DrsErrorPayload),
        (status = 404, description = "No such object, an anonymous caller may not read it, or the recorded reference observation is no longer served by its source", body = DrsErrorPayload),
        (status = 409, description = "Reference binding reached its automatic advance limit, or more than one distributed bucket holds the version id", body = DrsErrorPayload),
        (status = 412, description = "The recorded reference source no longer matches its checksum, or a linked file changed outside Aruna", body = DrsErrorPayload),
        (
            status = 429,
            description = "The caller's per-user or per-IP download slots are exhausted; retry",
            body = DrsErrorPayload,
            examples(
                ("DRS download slot limit" = (
                    summary = "Caller's concurrent download slots are exhausted",
                    value = json!({"status_code": 429, "msg": "too many concurrent downloads"})
                )),
                ("Transport rate limit" = (
                    summary = "Transport request rate limit exceeded",
                    value = json!({"error": "too many requests", "code": "rate_limited"})
                ))
            )
        ),
        (status = 503, description = "Reference source is changing, no holder could answer within the probe budget, this pinned holder cannot serve, the node's download capacity is exhausted, or a token no ticket can carry must be sent to the named holder; retry", body = DrsErrorPayload)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn download_object(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer): Extension<Option<crate::auth::ValidatedBearer>>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<DownloadQuery>,
) -> Response {
    let caller = Caller {
        auth,
        bearer,
        address: client_ip(state.trusted_proxies(), peer.ip(), &headers),
    };
    serve_download(&state, caller, &query.object_id, query.here, query.ticket).await
}

#[utoipa::path(
    get,
    path = "/resolve/{id}",
    tag = "drs",
    summary = "Resolve an Aruna data w3id to its bytes",
    description = r#"The node route the realm registry redirects `https://w3id.org/aruna/data/{id}` to.

**Authentication**: optional, exactly as for `GET /ga4gh/drs/v1/download`.

**Behavior**: `{id}` is the part after `https://w3id.org/aruna/data/`: a global id
`{realm-id}/{version-id}`, a versioned `s3` node ARN or a content hash. The answer is the
download of that identifier: the bytes, or a temporary redirect (307, `Cache-Control:
no-store`) to the holder chosen to serve them. Bucket and prefix ids name no object (400)."#,
    params(
        ("id" = String, Path, description = "Identifier after the w3id data base; the whole remainder of the path"),
        ("here" = Option<bool>, Query, description = "Pinned URL: serve on this node and never redirect"),
        ("ticket" = Option<String>, Query, description = "Download ticket of the redirecting node; single use, never logged")
    ),
    responses(
        (status = 200, description = "Object bytes, streamed inline with a `Content-Length` header and no content type"),
        (status = 307, description = "Another node serves the bytes; `Location` is its pinned download URL, with a download ticket for an authenticated caller, and the answer is never cached"),
        (status = 400, description = "The identifier is malformed or names no object", body = DrsErrorPayload),
        (status = 403, description = "An authenticated caller lacks READ, or the download ticket is refused", body = DrsErrorPayload),
        (status = 404, description = "No such object, an anonymous caller may not read it, or the recorded reference observation is no longer served by its source", body = DrsErrorPayload),
        (status = 409, description = "Reference binding reached its automatic advance limit, or more than one distributed bucket holds the version id", body = DrsErrorPayload),
        (status = 412, description = "The recorded reference source no longer matches its checksum, or a linked file changed outside Aruna", body = DrsErrorPayload),
        (
            status = 429,
            description = "The caller's per-user or per-IP download slots are exhausted; retry",
            body = DrsErrorPayload,
            examples(
                ("DRS download slot limit" = (
                    summary = "Caller's concurrent download slots are exhausted",
                    value = json!({"status_code": 429, "msg": "too many concurrent downloads"})
                )),
                ("Transport rate limit" = (
                    summary = "Transport request rate limit exceeded",
                    value = json!({"error": "too many requests", "code": "rate_limited"})
                ))
            )
        ),
        (status = 503, description = "Reference source is changing, no holder could answer within the probe budget, this pinned holder cannot serve, the node's download capacity is exhausted, or a token no ticket can carry must be sent to the named holder; retry", body = DrsErrorPayload)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn resolve_data(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer): Extension<Option<crate::auth::ValidatedBearer>>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    headers: HeaderMap,
    uri: http::Uri,
    Query(query): Query<ResolveQuery>,
) -> Response {
    let caller = Caller {
        auth,
        bearer,
        address: client_ip(state.trusted_proxies(), peer.ip(), &headers),
    };
    // The raw path keeps an ARN key percent-encoded, as its canonical form requires.
    let Some(id) = raw_id(&uri) else {
        return DrsError::bad_request("the path names no identifier").into_response();
    };
    let object_id = format!("{DATA_PREFIX}{id}");
    serve_download(&state, caller, &object_id, query.here, query.ticket).await
}

/// The still percent-encoded identifier after `/resolve/` of a request path.
pub(super) fn raw_id(uri: &http::Uri) -> Option<String> {
    let (_, id) = uri.path().split_once("/resolve/")?;
    Some(id.to_string())
}

/// Serves or redirects one download of `object_id`; `here` marks a pinned URL.
async fn serve_download(
    state: &Arc<ServerState>,
    caller: Caller,
    object_id: &str,
    here: bool,
    ticket: Option<String>,
) -> Response {
    let mut auth = caller.auth;
    if auth.is_none()
        && let Some(encoded) = ticket.as_deref()
    {
        match redeem(state, encoded, object_id).await {
            Ok(redeemed) => auth = Some(redeemed),
            Err(response) => return response,
        }
    }
    let anonymous = auth.is_none();
    let Ok(auth) = drs_auth(state.as_ref(), auth) else {
        return drs_error(StatusCode::NOT_FOUND, "DRS object not found");
    };
    let resolved = match resolve_object(state.as_ref(), &auth, object_id, routed_deadline()).await {
        Ok(ResolveOutcome::Found(resolved)) => resolved,
        Ok(ResolveOutcome::Denied) => return drs_denied_error(anonymous).into_response(),
        Ok(ResolveOutcome::NotFound) => {
            return DrsError::not_found("DRS object not found").into_response();
        }
        Ok(ResolveOutcome::Unavailable) => return DrsError::unavailable().into_response(),
        Err(error) => return error.into_response(),
    };
    let token = crate::metadata::bearer_token_string(caller.bearer);
    let grant = token.as_deref().and_then(|token| token_grant(token).ok());
    // A caller no ticket can name is served here whenever the bytes are here.
    let ticketable = anonymous || grant.is_some();
    if !here && (ticketable || resolved.location.is_none()) {
        let target = match chosen_holder(state.as_ref(), &resolved).await {
            Some(node_id) => Some(node_id),
            None if resolved.location.is_none() => resolved.answered_by,
            None => None,
        };
        if let Some(node_id) = target {
            if !ticketable {
                return holder_hint(state.as_ref(), node_id, object_id).await;
            }
            let ticket = grant.map(|grant| TicketInput {
                target: node_id,
                user_id: auth.user_id,
                grant,
                restrictions: auth.path_restrictions.clone(),
                session: auth.session.clone(),
                object_id: object_id.to_string(),
            });
            return holder_redirect(state.as_ref(), node_id, object_id, ticket).await;
        }
    }
    let Some(resolved_location) = resolved.location.clone() else {
        return drs_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "this node cannot serve the object now; retry the original URL",
        );
    };

    let key = if anonymous {
        LocalKey::Ip(caller.address)
    } else {
        LocalKey::User(auth.user_id)
    };
    let permit = match download::admit(state.as_ref(), key) {
        Ok(permit) => permit,
        Err(AdmissionError::Total) => {
            return drs_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "download capacity exhausted",
            );
        }
        Err(AdmissionError::User) => {
            return drs_error(StatusCode::TOO_MANY_REQUESTS, "download capacity exhausted");
        }
    };

    let result = match drive(
        GetObjectOperation::new(GetObjectInput {
            bucket: resolved.bucket.clone(),
            key: resolved.key.clone(),
            version_id: Some(resolved.version_id),
            range: None,
            group_id: resolved.group_id,
            user_identity: auth.user_id,
            realm_id: auth.realm_id,
            node_id: state.get_node_id(),
        }),
        &state.get_ctx(),
    )
    .await
    {
        Ok(result) => result,
        Err(error) => return download_error(error),
    };

    let location = result.location.unwrap_or(resolved_location);

    let mut response = Response::new(download::body(result.blob, permit));
    *response.status_mut() = StatusCode::OK;
    if let Ok(value) = http::HeaderValue::from_str(&location.blob_size.to_string()) {
        response
            .headers_mut()
            .insert(http::header::CONTENT_LENGTH, value);
    }
    response
}

/// Maps a source read failure onto its DRS status: an observation the source no
/// longer serves is a 404, transient drift a 503, and an exhausted binding a 409
/// because only an explicit rebind heals it.
pub(super) fn download_error(error: GetObjectError) -> Response {
    match error {
        GetObjectError::NoSuchKey
        | GetObjectError::NoSuchVersion
        | GetObjectError::DeleteMarker => drs_error(StatusCode::NOT_FOUND, "DRS object not found"),
        GetObjectError::HistoricalReferenceUnavailable => drs_error(
            StatusCode::NOT_FOUND,
            "the recorded reference observation is no longer served by the source",
        ),
        GetObjectError::ReferenceSourceChanged => drs_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "the reference source is changing; retry this download",
        ),
        GetObjectError::ReferenceChecksumMismatch => drs_error(
            StatusCode::PRECONDITION_FAILED,
            "the reference source no longer matches its recorded checksum",
        ),
        GetObjectError::FileChanged => drs_error(
            StatusCode::PRECONDITION_FAILED,
            "the linked file changed outside Aruna",
        ),
        error @ GetObjectError::BackendMissing(_) => {
            drs_error(StatusCode::SERVICE_UNAVAILABLE, error.to_string())
        }
        GetObjectError::ReferenceAdvanceExhausted => drs_error(
            StatusCode::CONFLICT,
            "the reference binding reached its automatic advance limit; rebind it with an explicit write",
        ),
        error => DrsError::internal(error.to_string()).into_response(),
    }
}

/// Redeems a download ticket for `object_id`; a refusal is the response to send.
async fn redeem(
    state: &Arc<ServerState>,
    encoded: &str,
    object_id: &str,
) -> Result<AuthContext, Response> {
    let refused = || drs_error(StatusCode::FORBIDDEN, "download ticket refused");
    let signed = SignedTicket::decode(encoded).map_err(|_| refused())?;
    let now = unix_timestamp_millis() / 1000;
    let context = state.get_ctx();
    let redeem = redeem_ticket(context.node_and_realm(), &signed, object_id, now);
    match drive(redeem, &context).await {
        Ok(auth) => Ok(auth),
        Err(RedeemError::Unavailable) => Err(DrsError::unavailable().into_response()),
        Err(_) => Err(refused()),
    }
}
