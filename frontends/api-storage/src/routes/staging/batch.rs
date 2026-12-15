//! Serves the blocking batch staging route and expands its source prefixes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    ApiStagingStrategy, BATCH_LIST_PAGES, StageBatchRequest, StageBatchResponse, StageBatchResult,
    StageBatchStatus, batch_error_message, ensure_batch_capacity, list_prefix, map_prefix_entries,
    normalize_prefix, stage_item, stage_result,
};
use crate::auth::{RealmAuth, parse_connector_id, parse_group_id};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::id::NodeId;
use aruna_core::structs::identity::auth::Permission;
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use std::str::FromStr;
use std::sync::Arc;

#[utoipa::path(
    post,
    path = "/data/staging/batch",
    tag = "data/staging",
    summary = "Stage many source objects in one blocking request",
    description = r#"Stages many source objects inside one request, reporting the outcome of each separately.

**Authentication**: realm bearer token; each item is authorized exactly as on the single-object
route, and sending `prefixes` additionally requires READ on the group's data path.

**Behavior**
- Every object is staged inside this request, one after another, so the call blocks for the whole
  transfer and a large batch is better submitted as a job.
- The outcome is per item and best effort: a 200 only means the batch ran, and each entry in
  `results` carries its own status, so a caller must inspect them rather than trust the status code.
- `prefixes` are expanded by listing the connector recursively, taking files only; a prefix that
  cannot be listed contributes one error entry naming that prefix instead of its objects.
- Result text is deliberately coarse for server-side and upstream failures, which appear only as
  `Internal server error` and `Bad gateway`.
- Items that succeeded are committed here and their propagation to sync targets is queued
  afterwards.

**Limits**
- Named and expanded objects together may not exceed 1000, and a prefix that would expand past that
  limit fails the entire request rather than truncating.
- All prefixes of one request are listed in at most 8 pages together; a request that needs more
  fails with 400 and belongs in a staging job.
- `node_id`, when given, must be this node: staging always runs where the request lands.
- `checksum_manifest` is refused with 400; manifests are read by staging jobs only."#,
    request_body(
        content = StageBatchRequest,
        description = "One connector and target bucket for the whole batch, plus explicit `items`, `prefixes` to expand, or both; leaving both out runs an empty batch",
        example = json!({
            "group_id": "01JABCDEF0123456789ABCDEFG",
            "connector_id": "01JCONNECTOR0123456789ABCD",
            "bucket": "research-raw",
            "strategy": "reference",
            "items": [
                {
                    "source_path": "refseq/2026/a.fna.gz",
                    "target_key": "genomes/2026/a.fna.gz"
                }
            ],
            "prefixes": [
                {
                    "source_prefix": "refseq/2026/batch-7",
                    "target_prefix": "genomes/2026/batch-7"
                }
            ]
        })
    ),
    responses(
        (
            status = 200,
            description = "One result per staged object plus one per prefix that could not be expanded, in that order",
            body = StageBatchResponse,
            example = json!({
                "results": [
                    {
                        "source_path": "refseq/2026/a.fna.gz",
                        "target_key": "genomes/2026/a.fna.gz",
                        "status": "ok"
                    },
                    {
                        "source_path": "refseq/2026/batch-7/b.fna.gz",
                        "target_key": "genomes/2026/batch-7/b.fna.gz",
                        "status": "error",
                        "error": "Not found"
                    }
                ]
            })
        ),
        (status = 400, description = "The group or connector id does not parse, `node_id` names another node, a prefix is not a confined relative path, or the batch would exceed 1000 objects", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or prefixes were given and the caller has no READ on the group's data path", body = ErrorResponse),
        (status = 501, description = "The `sync` strategy is declared but not implemented", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn stage_batch(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Json(request): Json<StageBatchRequest>,
) -> ServerResult<(StatusCode, Json<StageBatchResponse>)> {
    const BATCH_LIMIT: usize = 1000;

    let group_id = parse_group_id(&request.group_id)?;
    let connector_id = parse_connector_id(&request.connector_id)?;
    if request.strategy == ApiStagingStrategy::Sync {
        return Err(ServerError::Unimplemented);
    }
    if request.checksum_manifest.is_some() || request.table.is_some() || !request.mirrors.is_empty()
    {
        return Err(ServerError::BadRequestReason(
            "checksum manifests, tables and mirrors are read by staging jobs only".to_string(),
        ));
    }
    let node_id = request
        .node_id
        .as_deref()
        .map(NodeId::from_str)
        .transpose()
        .map_err(|_| ServerError::BadRequest)?
        .unwrap_or_else(|| state.get_node_id());
    if node_id != state.get_node_id() {
        return Err(ServerError::BadRequestReason(
            "staging node must be the local node".to_string(),
        ));
    }
    let mut items = request.items.unwrap_or_default();
    ensure_batch_capacity(0, items.len(), BATCH_LIMIT)?;
    let prefixes = request.prefixes.unwrap_or_default();
    if !prefixes.is_empty() {
        crate::routes::storage::connectors::ensure_data_permission(
            &state,
            &auth,
            group_id,
            Permission::READ,
        )
        .await?;
    }
    let mut expansion_errors = Vec::new();
    // One page budget for the whole request, however many prefixes it names.
    let mut pages_left = BATCH_LIST_PAGES;
    for prefix in prefixes {
        let source_prefix = match normalize_prefix(&prefix.source_prefix) {
            Ok(prefix) => prefix,
            Err(error) => {
                expansion_errors.push(StageBatchResult {
                    source_path: prefix.source_prefix,
                    target_key: prefix.target_prefix,
                    status: StageBatchStatus::Error,
                    error: Some(batch_error_message(&error)),
                });
                continue;
            }
        };
        let remaining = BATCH_LIMIT - items.len();
        let listed = list_prefix(
            &state,
            (group_id, connector_id),
            &source_prefix,
            remaining,
            &mut pages_left,
        )
        .await;
        match listed {
            Ok(None) => {
                return Err(ServerError::BadRequestReason(
                    "the prefixes list more than a batch examines; submit them as a staging job"
                        .to_string(),
                ));
            }
            Ok(Some(entries)) => {
                if entries.len() > remaining {
                    return Err(ServerError::BadRequestReason(format!(
                        "batch expands beyond {BATCH_LIMIT} items"
                    )));
                }
                let expanded = map_prefix_entries(entries, &source_prefix, &prefix.target_prefix);
                ensure_batch_capacity(items.len(), expanded.len(), BATCH_LIMIT)?;
                items.extend(expanded);
            }
            Err(error) => {
                let error = ServerError::from(error);
                expansion_errors.push(StageBatchResult {
                    source_path: prefix.source_prefix,
                    target_key: prefix.target_prefix,
                    status: StageBatchStatus::Error,
                    error: Some(batch_error_message(&error)),
                });
            }
        }
    }

    let mut results = Vec::with_capacity(items.len() + expansion_errors.len());
    for item in items {
        let result = stage_item(
            state.clone(),
            auth.clone(),
            group_id,
            connector_id,
            &request.bucket,
            request.strategy,
            &item,
        )
        .await;
        results.push(stage_result(item, result));
    }
    results.extend(expansion_errors);

    Ok((StatusCode::OK, Json(StageBatchResponse { results })))
}
