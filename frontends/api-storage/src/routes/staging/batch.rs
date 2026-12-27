//! Serves the blocking batch staging route and expands its source prefixes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::blob::{StageTargetRequest, reference_blob, snapshot_blob};
use super::{ApiStagingStrategy, validate_source_path};
use crate::auth::{RealmAuth, parse_connector_id, parse_group_id};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::id::NodeId;
use aruna_core::structs::execution::source_access::{ListRequest, SourceEntry, SourceEntryKind};
use aruna_core::structs::execution::staging::SourceMapping;
use aruna_core::structs::execution::table::TableImport;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_ops_data::staging::list_source::{
    ListStagingError, ListStagingInput, ListStagingOperation,
};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::Arc;
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct StageBatchItem {
    pub source_path: String,
    pub target_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct StageBatchPrefix {
    pub source_prefix: String,
    pub target_prefix: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct StageBatchRequest {
    pub group_id: String,
    #[serde(default)]
    pub node_id: Option<String>,
    /// The connector every staged file is read through; an uploaded table list needs none itself.
    #[serde(default)]
    pub connector_id: String,
    pub bucket: String,
    pub strategy: ApiStagingStrategy,
    #[serde(default)]
    pub items: Option<Vec<StageBatchItem>>,
    #[serde(default)]
    pub prefixes: Option<Vec<StageBatchPrefix>>,
    /// Name of an `md5sum` or `sha256sum` manifest below each prefix; jobs only.
    #[serde(default)]
    pub checksum_manifest: Option<String>,
    /// A CSV or TSV list whose rows name the files or folders to import; jobs only.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub table: Option<TableImport>,
    /// Further sources of each imported file, equal to the first: `{connector_id, from, to}`
    /// adds the file's source path with `from` replaced by `to`, read through that connector
    /// of the group. Jobs only, not for distributed buckets.
    #[serde(default)]
    #[schema(value_type = Vec<Object>)]
    pub mirrors: Vec<SourceMapping>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StageBatchStatus {
    Ok,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct StageBatchResult {
    pub source_path: String,
    pub target_key: String,
    pub status: StageBatchStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct StageBatchResponse {
    pub results: Vec<StageBatchResult>,
}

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
            description = "One result per staged object plus one per prefix that could not be expanded, also one that is not a confined relative path, in that order",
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
        (status = 400, description = "Malformed body, the group or connector id does not parse, `node_id` names another node, or the batch would exceed 1000 objects", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or prefixes were given and the caller has no READ on the group's data path", body = ErrorResponse),
        (status = 501, description = "The `sync` strategy is declared but not implemented", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn stage_batch(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    JsonBody(request): JsonBody<StageBatchRequest>,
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

/// Listing pages one batch request may examine across its prefixes; more belongs in a job.
const BATCH_LIST_PAGES: usize = 8;

/// Lists the files below a prefix page by page, stopping once more than `remaining` are found.
/// Each page spends one of `pages_left`; `None` once the request's pages are spent.
async fn list_prefix(
    state: &ServerState,
    (group_id, connector_id): (aruna_core::types::GroupId, ulid::Ulid),
    source_prefix: &str,
    remaining: usize,
    pages_left: &mut usize,
) -> Result<Option<Vec<SourceEntry>>, ListStagingError> {
    let mut entries = Vec::new();
    let mut cursor = None;
    while *pages_left > 0 {
        *pages_left -= 1;
        let page = drive(
            ListStagingOperation::new(ListStagingInput {
                group_id,
                connector_id,
                source_path: source_prefix.to_string(),
                // One spare entry tells a listing that fits from one that does not.
                request: ListRequest {
                    cursor,
                    limit: remaining + 1 - entries.len(),
                    recursive: true,
                    files_only: true,
                    ..Default::default()
                },
            }),
            &state.get_ctx(),
        )
        .await?;
        entries.extend(page.entries);
        match page.next_cursor {
            Some(next) if entries.len() <= remaining => cursor = Some(next),
            _ => return Ok(Some(entries)),
        }
    }
    Ok(None)
}

async fn stage_item(
    state: Arc<ServerState>,
    auth: AuthContext,
    group_id: ulid::Ulid,
    connector_id: ulid::Ulid,
    bucket: &str,
    strategy: ApiStagingStrategy,
    item: &StageBatchItem,
) -> ServerResult<()> {
    let target = StageTargetRequest {
        group_id: group_id.to_string(),
        connector_id: connector_id.to_string(),
        source_path: item.source_path.clone(),
        bucket: bucket.to_string(),
        key: item.target_key.clone(),
    };
    let _ = match strategy {
        ApiStagingStrategy::Snapshot => snapshot_blob(state, auth, target).await?,
        ApiStagingStrategy::Reference => reference_blob(state, auth, target).await?,
        ApiStagingStrategy::Sync => return Err(ServerError::Unimplemented),
    };
    Ok(())
}

pub(super) fn stage_result(item: StageBatchItem, result: ServerResult<()>) -> StageBatchResult {
    match result {
        Ok(()) => StageBatchResult {
            source_path: item.source_path,
            target_key: item.target_key,
            status: StageBatchStatus::Ok,
            error: None,
        },
        Err(error) => StageBatchResult {
            source_path: item.source_path,
            target_key: item.target_key,
            status: StageBatchStatus::Error,
            error: Some(batch_error_message(&error)),
        },
    }
}

fn batch_error_message(error: &ServerError) -> String {
    match error {
        ServerError::InternalError(_) => "Internal server error".to_string(),
        ServerError::BadGateway | ServerError::BadGatewayReason(_) => "Bad gateway".to_string(),
        _ => error.to_string(),
    }
}

pub(super) fn ensure_batch_capacity(
    current: usize,
    additional: usize,
    limit: usize,
) -> ServerResult<()> {
    if current
        .checked_add(additional)
        .is_none_or(|total| total > limit)
    {
        return Err(ServerError::BadRequestReason(format!(
            "batch expands beyond {limit} items"
        )));
    }
    Ok(())
}

pub(super) fn normalize_prefix(prefix: &str) -> ServerResult<String> {
    let mut prefix = prefix.trim();
    while let Some(stripped) = prefix.strip_prefix("./") {
        prefix = stripped;
    }
    if prefix.is_empty() || prefix == "." {
        return Ok(String::new());
    }
    validate_source_path(prefix)?;
    Ok(format!("{}/", prefix.trim().trim_end_matches('/')))
}

pub(super) fn map_prefix_entries(
    entries: Vec<SourceEntry>,
    source_prefix: &str,
    target_prefix: &str,
) -> Vec<StageBatchItem> {
    entries
        .into_iter()
        .filter(|entry| entry.kind == SourceEntryKind::File)
        .map(|entry| {
            let relative = entry
                .path
                .strip_prefix(source_prefix)
                .unwrap_or(&entry.path)
                .trim_start_matches('/');
            let target_prefix = target_prefix.trim_matches('/');
            let target_key = if target_prefix.is_empty() {
                relative.to_string()
            } else if relative.is_empty() {
                target_prefix.to_string()
            } else {
                format!("{target_prefix}/{relative}")
            };
            StageBatchItem {
                source_path: entry.path,
                target_key,
            }
        })
        .collect()
}
