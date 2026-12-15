//! Serves the DRS object lookup routes, single and bulk, and builds the object response.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    BULK_PROBE_CONCURRENCY, DRS_ROUTED_TIMEOUT, DrsBulk, DrsBulkBody, DrsBulkItem, DrsError,
    DrsErrorPayload, MAX_OBJECT_IDS, ResolveOutcome, build_object_response, drs_auth,
    drs_denied_error, drs_json_response, pin_holder, resolve_object,
};
use crate::forwarded::{DirectOrigin, external_base_url};
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::AuthContext;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use futures_util::StreamExt;
use serde_json::json;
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
                                "access_id": "https",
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
        (status = 400, description = "More than 100 identifiers were named; a body that is not valid JSON for a list of identifiers is rejected by the extractor as plain text instead of this payload", body = DrsErrorPayload)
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
    if body.object_ids.len() > MAX_OBJECT_IDS {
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
    let objects: Vec<DrsBulkItem> = futures_util::stream::iter(body.object_ids)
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
    drs_json_response(StatusCode::OK, DrsBulk { objects })
}
