//! Serves the DRS download and w3id resolve routes and redeems download tickets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    Caller, DATA_PREFIX, DownloadQuery, DrsError, DrsErrorPayload, ResolveQuery, serve_download,
};
use crate::forwarded::client_ip;
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::AuthContext;
use axum::Extension;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::HeaderMap;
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
        (status = 412, description = "The recorded reference source no longer matches its checksum", body = DrsErrorPayload),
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
        (status = 412, description = "The recorded reference source no longer matches its checksum", body = DrsErrorPayload),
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
