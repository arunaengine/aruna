//! Serves the DRS object lookup routes, single and bulk, and builds the object response.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::holders::pin_holder;
use super::resolve::resolve_object;
use super::{
    BULK_PROBE_CONCURRENCY, DATA_PREFIX, DRS_ROUTED_TIMEOUT, DrsAccessMethod, DrsAccessUrl,
    DrsBulk, DrsBulkBody, DrsBulkItem, DrsBulkSummary, DrsChecksum, DrsError, DrsErrorPayload,
    DrsObjectResponse, DrsPartOf, DrsUnresolved, MAX_OBJECT_IDS, ResolveOutcome, ResolvedObject,
    drs_auth, drs_denied_error, drs_json_response, encode_component, routed_deadline,
};
use crate::forwarded::{DirectOrigin, external_base_url};
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_runner::driver::drive;
use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::time::Instant;

#[utoipa::path(
    post,
    path = "/ga4gh/drs/v1/objects",
    tag = "drs",
    summary = "Resolve several DRS objects in one request",
    description = r#"Resolves a list of DRS identifiers in one request, one entry per identifier.

**Authentication**: optional, and it changes the result exactly as in the single-object lookup: an
anonymous caller resolves only publicly readable objects.

**Behavior**
- Each identifier is resolved and authorized exactly as the single-object lookup does, so a batch is
  a convenience and not a transaction.
- Identifiers owned by other nodes are probed concurrently against one budget for the whole request,
  so a batch costs no more wall time than a single lookup.
- The request itself succeeds with 200 whenever the body parses and stays inside the cap; entries
  come back in request order, one per identifier, including duplicates.
- A request that names its identifiers `bulk_object_ids`, as GA4GH DRS does, is answered with
  `summary`, `resolved_drs_object` and `unresolved_drs_objects` instead of `objects`.

**Limits**
- At most 100 identifiers may be named, and a longer list is rejected before anything is resolved.

**Errors**: a per-identifier failure is reported inside its own entry as `{status_code, msg}`.
- An owner that did not answer inside the budget, or published no API URL, is 503, never an
  absence.
- An unreadable object is 403 for a token-bearing caller and 404 for an anonymous one.
- An object that could not be serialized is 500."#,
    request_body(
        content = DrsBulkBody,
        description = "The DRS identifiers to resolve, in any of the forms the single-object lookup accepts",
        example = json!({
            "object_ids": [
                "https://w3id.org/aruna/data/000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
                "arn:aruna:9xC3nQ2vRk5tYbW0aZ7pLmJ4hS6dF8gT1uV3wX5yZ2c:1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978:s3/reads/run-42/sample.fastq.gz@01JABCDEF0123456789ABCDEFG"
            ]
        })
    ),
    responses(
        (status = 200, description = "One entry per requested identifier, in request order, each holding either the resolved object or a per-identifier error", body = DrsBulk, example = json!({
            "objects": [
                {
                    "object_id": "https://w3id.org/aruna/data/000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
                    "result": {
                        "id": "https://w3id.org/aruna/data/000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
                        "self_uri": "https://node.example.test/api/v1/ga4gh/drs/v1/objects/https%3A%2F%2Fw3id.org%2Faruna%2Fdata%2F000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
                        "name": "content-000102030405",
                        "description": null,
                        "size": 10485760,
                        "created_time": "2026-01-01T12:00:00+00:00",
                        "checksums": [
                            {
                                "type": "blake3",
                                "checksum": "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
                            }
                        ],
                        "mime_type": "application/octet-stream",
                        "aliases": [],
                        "access_methods": [
                            {
                                "type": "https",
                                "region": null,
                                "access_url": {
                                    "url": "https://node.example.test/api/v1/ga4gh/drs/v1/download?object_id=https%3A%2F%2Fw3id.org%2Faruna%2Fdata%2F000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
                                    "headers": {}
                                }
                            }
                        ],
                        "contents": null
                    }
                },
                {
                    "object_id": "arn:aruna:9xC3nQ2vRk5tYbW0aZ7pLmJ4hS6dF8gT1uV3wX5yZ2c:1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978:s3/reads/run-42/sample.fastq.gz@01JABCDEF0123456789ABCDEFG",
                    "result": {
                        "status_code": 404,
                        "msg": "DRS object not found"
                    }
                }
            ]
        })),
        (status = 400, description = "More than 100 identifiers were named, or the body is not valid JSON for a list of identifiers", body = DrsErrorPayload)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn post_objects(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    direct: Option<Extension<DirectOrigin>>,
    headers: HeaderMap,
    Json(body): Json<DrsBulkBody>,
) -> Response {
    let (object_ids, standard) = match body {
        DrsBulkBody::Standard { bulk_object_ids } => (bulk_object_ids, true),
        DrsBulkBody::Older { object_ids } => (object_ids, false),
    };
    if object_ids.len() > MAX_OBJECT_IDS {
        return DrsError::bad_request(format!(
            "a bulk request names at most {MAX_OBJECT_IDS} identifiers"
        ))
        .into_response();
    }
    let base_url = external_base_url(
        state.trusted_proxies(),
        peer.ip(),
        &headers,
        direct.as_deref(),
    );
    let anonymous = auth.is_none();
    let auth = match drs_auth(state.as_ref(), auth) {
        Ok(auth) => auth,
        Err(error) => return error.into_response(),
    };

    // One budget for the whole batch, spent by bounded concurrent probes, so a
    // foreign identifier cannot multiply into a request-timeout with no answers.
    let deadline = Instant::now() + DRS_ROUTED_TIMEOUT;
    let node = state.as_ref();
    let auth = &auth;
    let base_url = &base_url;
    let objects: Vec<DrsBulkItem> = futures_util::stream::iter(object_ids)
        .map(|object_id| async move {
            let result = match resolve_object(node, auth, &object_id, deadline).await {
                Ok(ResolveOutcome::Found(mut resolved)) => {
                    pin_holder(node, &mut resolved).await;
                    serde_json::to_value(build_object_response(base_url, &resolved)).unwrap_or_else(
                        |_| json!({ "status_code": 500, "msg": "serialization failed" }),
                    )
                }
                Ok(ResolveOutcome::Denied) => {
                    let error = drs_denied_error(anonymous);
                    json!({ "status_code": error.status.as_u16(), "msg": error.message })
                }
                Ok(ResolveOutcome::NotFound) => {
                    json!({ "status_code": 404, "msg": "DRS object not found" })
                }
                Ok(ResolveOutcome::Unavailable) => {
                    let error = DrsError::unavailable();
                    json!({ "status_code": error.status.as_u16(), "msg": error.message })
                }
                Err(error) => {
                    json!({ "status_code": error.status.as_u16(), "msg": error.message })
                }
            };
            DrsBulkItem { object_id, result }
        })
        .buffered(BULK_PROBE_CONCURRENCY)
        .collect()
        .await;
    let answer = match standard {
        true => standard_bulk(objects),
        false => DrsBulk::Older { objects },
    };
    drs_json_response(StatusCode::OK, answer)
}

/// The bulk answer of GA4GH DRS: the objects found, and the identifiers of each error.
fn standard_bulk(items: Vec<DrsBulkItem>) -> DrsBulk {
    let requested = items.len();
    let mut failed = BTreeMap::<u64, Vec<String>>::new();
    let mut found = Vec::new();
    for DrsBulkItem { object_id, result } in items {
        match result["status_code"].as_u64() {
            Some(code) => failed.entry(code).or_default().push(object_id),
            None => found.push(result),
        }
    }
    DrsBulk::Standard {
        summary: DrsBulkSummary {
            requested,
            resolved: found.len(),
            unresolved: requested - found.len(),
        },
        unresolved_drs_objects: (failed.into_iter())
            .map(|(error_code, object_ids)| DrsUnresolved {
                error_code,
                object_ids,
            })
            .collect(),
        resolved_drs_object: found,
    }
}

#[utoipa::path(
    get,
    path = "/ga4gh/drs/v1/objects/{object_id}",
    tag = "drs",
    summary = "Resolve a DRS object by identifier",
    description = r#"Resolves one DRS identifier to the object's metadata and access method.

**Authentication**: optional, and it changes the result. A request without a bearer token, or with
one this node cannot validate, is treated as anonymous rather than rejected, and READ is then
evaluated for the Everyone principal, so an anonymous caller resolves only publicly readable
objects.

**Behavior**
- An identifier naming another realm answers 404 without any lookup.
- A versioned identifier naming another node of this realm is probed at that node, which alone
  establishes absence: within one bounded probe budget the answer is its own 404, 403 or the
  object's metadata.
- Only the owning node serves the bytes, so a routed answer's access method is a download URL on
  the owner's published API URL; an owner that published none is unavailable (503).
- A distributed bucket's version is named by its global id (URL or short path
  `/{realm-id}/{version-id}`), resolved on any realm node through the set records: this node's
  member answers when it keeps the bytes, otherwise a chosen holder answers for the caller. The
  access URL is the pinned download URL (`here=true`) of the holder chosen by free download slots.
  A node ARN of a distributed bucket's object is answered only from this node's member and its
  canonical id is the global id.
- A content-hash identifier resolves against every object on this node carrying that content and
  returns the first one the caller may read, so the same digest can resolve differently for
  different callers.
- A content-hash W3ID that no object on this node carries is looked up in the content indexes of
  distributed buckets (at most 16 versions, bounded probes) and answers under the global id of
  the first readable version. A search that could not ask every range answers 503 instead of 404.
- A content hash carried by more objects on this node than one lookup reads answers 409; use
  the global id or a versioned ARN.
- The response carries the requested identifier in `id`, the canonical W3ID in `aliases` when the
  request used a different form, and the stored checksums in a stable order.
- For an object held here it carries a single `https` access method whose `access_url.url` is a
  direct download URL on this node; no redirect is issued and no signed or time-limited URL is
  minted, so the caller must send its own bearer token to that URL.
- `contents` is always null because bundles are not served.
- For an object held here, `is_part_of` names the w3ids of at most ten datasets whose linked
  parts contain it, as the caller may read them, with `more` and `complete` flags. It is
  absent when no metadata node answered.

**Limits**
- The identifier is an Aruna data W3ID, a content-hash `ch` ARN or a versioned `s3` ARN:
  `https://w3id.org/aruna/data/{blake3-hex}`, `https://w3id.org/aruna/data/{versioned-s3-arn}`,
  `arn:aruna:{realm_id}:{node_id}:ch/{blake3-hex}` with 64 lowercase hex characters, or
  `arn:aruna:{realm_id}:{node_id}:s3/{bucket}/{key}@{version-ulid}` whose key is percent-encoded
  except for the separating slashes, or a global id `https://w3id.org/aruna/data/{realm-id}/{version-id}`
  or `/{realm-id}/{version-id}`. Bucket and prefix global ids name no object (400)."#,
    params(("object_id" = String, Path, description = "Aruna data W3ID, content-hash `ch` ARN, or versioned `s3` ARN locator; the whole remainder of the path is taken as the identifier")),
    responses(
        (status = 200, description = "The resolved DRS object, as visible to this caller", body = DrsObjectResponse, example = json!({
            "id": "https://w3id.org/aruna/data/000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            "self_uri": "https://node.example.test/api/v1/ga4gh/drs/v1/objects/https%3A%2F%2Fw3id.org%2Faruna%2Fdata%2F000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            "name": "content-000102030405",
            "description": null,
            "size": 10485760,
            "created_time": "2026-01-01T12:00:00+00:00",
            "checksums": [
                {
                    "type": "blake3",
                    "checksum": "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
                },
                {
                    "type": "sha256",
                    "checksum": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
                }
            ],
            "mime_type": "application/octet-stream",
            "aliases": [],
            "access_methods": [
                {
                    "type": "https",
                    "region": null,
                    "access_url": {
                        "url": "https://node.example.test/api/v1/ga4gh/drs/v1/download?object_id=https%3A%2F%2Fw3id.org%2Faruna%2Fdata%2F000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
                        "headers": {}
                    }
                }
            ],
            "contents": null
        })),
        (status = 400, description = "The identifier is not one of the accepted forms, or its content hash, key encoding or version is malformed", body = DrsErrorPayload),
        (status = 403, description = "The caller presented a token but may not read the object, or the token belongs to another realm", body = DrsErrorPayload),
        (status = 404, description = "No such object here or, for an identifier another node owns, on that node; or an anonymous caller may not read it, which is deliberately indistinguishable", body = DrsErrorPayload),
        (status = 409, description = "More than one distributed bucket holds the version id, a node ARN names a distributed bucket's version this node's member does not hold, or a content hash names more objects than one lookup reads; use the global id", body = DrsErrorPayload),
        (status = 503, description = "The node owning the identifier could not answer within the request's probe budget, or has published no API URL to download from; the caller may retry", body = DrsErrorPayload)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn get_object(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer): Extension<Option<crate::auth::ValidatedBearer>>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    direct: Option<Extension<DirectOrigin>>,
    headers: HeaderMap,
    Path(object_id): Path<String>,
) -> Response {
    let base_url = external_base_url(
        state.trusted_proxies(),
        peer.ip(),
        &headers,
        direct.as_deref(),
    );
    let anonymous = auth.is_none();
    let auth = match drs_auth(state.as_ref(), auth) {
        Ok(auth) => auth,
        Err(error) => return error.into_response(),
    };

    match resolve_object(state.as_ref(), &auth, &object_id, routed_deadline()).await {
        Ok(ResolveOutcome::Found(mut resolved)) => {
            pin_holder(state.as_ref(), &mut resolved).await;
            let mut object = build_object_response(&base_url, &resolved);
            if resolved.location.is_some() {
                let caller = (!anonymous).then_some(auth);
                let bearer = crate::metadata::bearer_token_string(bearer);
                object.is_part_of = drs_part_of(state.as_ref(), caller, bearer, &resolved).await;
            }
            drs_json_response(StatusCode::OK, object)
        }
        Ok(ResolveOutcome::Denied) => drs_denied_error(anonymous).into_response(),
        Ok(ResolveOutcome::NotFound) => DrsError::not_found("DRS object not found").into_response(),
        Ok(ResolveOutcome::Unavailable) => DrsError::unavailable().into_response(),
        Err(error) => error.into_response(),
    }
}

/// The datasets whose linked parts contain a local object; `None` when no metadata node
/// could answer, so the object itself is still served.
async fn drs_part_of(
    state: &ServerState,
    auth: Option<AuthContext>,
    bearer: Option<String>,
    resolved: &ResolvedObject,
) -> Option<DrsPartOf> {
    let found = aruna_ops_data::metadata::api::links::part_of(
        (state.get_realm_id(), state.get_node_id()),
        (auth, bearer),
        &resolved.bucket,
        &resolved.key,
    );
    let found = drive(found, state.get_ctx().as_ref()).await.ok()?;
    Some(DrsPartOf {
        datasets: found
            .datasets
            .into_iter()
            .map(|document| document.graph_iri)
            .collect(),
        more: found.more,
        complete: found.complete,
    })
}

pub(super) fn build_object_response(
    base_url: &str,
    resolved: &ResolvedObject,
) -> DrsObjectResponse {
    let self_uri = format!(
        "{base_url}/api/v1/ga4gh/drs/v1/objects/{}",
        encode_component(&resolved.requested_id)
    );
    let checksums = resolved
        .hashes
        .iter()
        .map(|(kind, value)| DrsChecksum {
            kind: kind.clone(),
            checksum: hex::encode(value),
        })
        .collect();
    let aliases = if resolved.requested_id == resolved.canonical_w3id {
        Vec::new()
    } else {
        vec![resolved.canonical_w3id.clone()]
    };
    // A chosen holder serves at its pinned URL; otherwise the node with the bytes serves.
    let origin = match (&resolved.pinned, &resolved.location) {
        (Some(pinned), _) => Some((pinned.as_str(), "&here=true")),
        // This holder chose itself, so its URL is pinned here as well.
        (None, Some(_)) if !resolved.holders.is_empty() => Some((base_url, "&here=true")),
        (None, Some(_)) => Some((base_url, "")),
        (None, None) => resolved.origin.as_deref().map(|origin| (origin, "")),
    };
    let access_methods = origin
        .into_iter()
        .map(|(origin, pin)| DrsAccessMethod {
            kind: "https".to_string(),
            region: None,
            access_url: Some(DrsAccessUrl {
                url: format!(
                    "{origin}/api/v1/ga4gh/drs/v1/download?object_id={}{pin}",
                    encode_component(&resolved.requested_id)
                ),
                headers: HashMap::new(),
            }),
        })
        .collect();

    DrsObjectResponse {
        id: resolved.requested_id.clone(),
        self_uri,
        name: object_name(resolved),
        description: None,
        size: Some(resolved.size),
        // Every node that answers for a version knows its id, and the id holds the time.
        created_time: DateTime::<Utc>::from(resolved.version_id.datetime()).to_rfc3339(),
        checksums,
        mime_type: resolved.content_type.clone(),
        aliases,
        access_methods,
        contents: None,
        is_part_of: None,
    }
}

/// A file name of the characters DRS allows: the start of a content hash, or the end of the key,
/// because the ids of all versions of a realm start the same.
fn object_name(resolved: &ResolvedObject) -> String {
    // A hash found through a distributed bucket answers with the id of a version.
    let ids = [&resolved.canonical_w3id, &resolved.requested_id];
    let mut ids = ids
        .into_iter()
        .filter_map(|id| id.strip_prefix(DATA_PREFIX));
    if let Some(hash) = ids.find(|id| !id.contains(['/', ':'])) {
        return format!("content-{}", &hash[..hash.len().min(12)]);
    }
    match resolved.key.rsplit('/').next().unwrap_or_default() {
        "" | "." | ".." => format!("content-{}", resolved.version_id),
        file => file.replace(
            |ch: char| !ch.is_ascii_alphanumeric() && !matches!(ch, '.' | '_' | '-'),
            "_",
        ),
    }
}
