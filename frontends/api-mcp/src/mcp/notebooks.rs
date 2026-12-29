//! MCP tools that list the caller's interactive notebook sessions and find the `.ipynb`
//! notebooks in the buckets the caller may read, through the job and listing tools.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::data::{ListBucketsInput, ListObjectsInput};
use super::{
    JsonPayload, McpServer, bad_request, internal_error, parse_ulid, request_auth, server_error,
    tool_extras,
};
use crate::job_service::list_owned_jobs;
use aruna_core::compute::runtimes::{SESSION_TAG, SESSION_TAG_NOTEBOOK};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::identity::auth::Permission;
use rmcp::Json;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::{schemars, tool, tool_router};
use serde::{Deserialize, Serialize};

/// Object listing pages one `list_notebooks` call reads before it answers with a cursor.
const SCAN_PAGES: usize = 10;
const SCAN_PAGE_KEYS: usize = 200;

#[derive(Debug, Clone, Default, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ListSessionsInput {
    /// Optional filter: only sessions of this group's bare 26-character ULID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// Whether ended sessions are listed too. Defaults to false: only open sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_ended: Option<bool>,
    /// The `next_cursor` of the previous page; omit it for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Sessions per page, 50 when left out and at most 200.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ListNotebooksInput {
    /// Optional bucket to search, as `list_buckets` reports it; every readable bucket when
    /// omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    /// Optional key prefix inside each bucket, such as `analysis/`, with no leading slash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// The `next_cursor` of the previous answer, to continue the search where it stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct NotebookOutput {
    pub bucket: String,
    pub key: String,
    pub version_id: String,
    pub size: Option<u64>,
    pub last_modified: Option<String>,
    /// The node that holds the bucket.
    pub node_id: String,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct NotebooksOutput {
    pub notebooks: Vec<NotebookOutput>,
    /// Pass it as `cursor` to search on; absent once every bucket was searched.
    pub next_cursor: Option<String>,
    /// Key ranges a copy listed because their coordinator could not answer; notebooks written
    /// there recently may be missing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale_ranges: Vec<String>,
    /// Realm nodes that did not name their buckets; notebooks on them are missing.
    pub nodes_failed: usize,
}

/// Where a notebook search stopped: a page of buckets, a bucket in it and a key in that bucket,
/// with the most nodes that failed on one page so far.
#[derive(Debug, Default, Deserialize, Serialize, PartialEq)]
struct ScanPosition {
    buckets: Option<String>,
    index: usize,
    objects: Option<String>,
    nodes_failed: usize,
}

pub(crate) fn toolset() -> rmcp::handler::server::router::tool::ToolRouter<McpServer> {
    McpServer::notebook_router()
}

#[tool_router(router = notebook_router)]
impl McpServer {
    #[tool(
        description = "List the caller's own interactive notebook sessions on this node, newest first: job_id, state, timestamps, workspace bucket and any error. Only open sessions are listed unless include_ended is true. Use run_cell and read_cell_outputs with a session's job_id, and end_session to close it.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_sessions(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<ListSessionsInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let extras = tool_extras("list_sessions", &input)?;
        let group_id = (input.group_id.as_deref())
            .map(|group| parse_ulid("group_id", group, "call list_groups for ids"))
            .transpose()?;
        // Only the caller's own sessions are listed, so a group filter needs no group grant.
        super::authorize_self(&self.state, &auth, Permission::READ, extras)
            .await
            .map_err(server_error)?;
        let cursor = crate::jobs::decode_cursor(input.cursor.as_deref())
            .map_err(|_| bad_request("cursor must be a next_cursor of list_sessions"))?;
        let ended = input.include_ended.unwrap_or(false);
        let limit = input
            .limit
            .filter(|limit| *limit > 0)
            .unwrap_or(50)
            .min(200);
        let context = self.state.get_ctx();
        let listed = list_owned_jobs(&context, auth.user_id, cursor, limit, {
            move |record| {
                let JobPayload::Execution(spec) = &record.payload else {
                    return false;
                };
                let session = spec.tags.get(SESSION_TAG).map(String::as_str);
                session == Some(SESSION_TAG_NOTEBOOK)
                    && (ended || !record.state.is_terminal())
                    && group_id.is_none_or(|group_id| spec.group_id == group_id)
            }
        });
        let (records, next_cursor) = listed.await.map_err(internal_error)?;
        let sessions = records.iter().map(crate::jobs::job_status_response);
        let response = crate::jobs::JobListResponse {
            jobs: sessions.collect(),
            next_cursor: crate::jobs::encode_cursor(next_cursor),
        };
        let value = serde_json::to_value(response).map_err(internal_error)?;
        Ok(Json(JsonPayload(value)))
    }

    #[tool(
        description = "Find Jupyter notebooks (keys ending in .ipynb) in one bucket, or in every bucket the caller may read, optionally under a key prefix. Each hit carries bucket, key, version_id, size, last_modified and node_id; read one with read_object, or open it in a session started with start_session. stale_ranges names key ranges a copy listed while their coordinator could not answer, so recent notebooks there may be missing; nodes_failed above zero means notebooks of an unreachable node may be missing. One call searches a bounded number of keys; pass the answer's next_cursor as cursor to search on until it is absent.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_notebooks(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<ListNotebooksInput>,
    ) -> Result<Json<NotebooksOutput>, CallToolResult> {
        let auth = request_auth(&parts)?;
        // The policies of a bucket's group are known on the node that holds it.
        if let Some(bucket) = input.bucket.as_deref() {
            let prefix = input.prefix.as_deref().unwrap_or_default();
            let node = self.listing_node((&parts, &auth), bucket, None, prefix);
            if let Some(node_id) = node.await? {
                let found = self.forward(&parts, node_id, "list_notebooks", &input);
                return Ok(Json(found.await?));
            }
        }
        let extras = tool_extras("list_notebooks", &input)?;
        super::authorize_self(&self.state, &auth, Permission::READ, extras)
            .await
            .map_err(server_error)?;
        let mut position = match input.cursor.as_deref() {
            Some(cursor) => aruna_core::cursor::decode_value(cursor)
                .map_err(|_| bad_request("cursor must be a next_cursor of list_notebooks"))?,
            None => ScanPosition::default(),
        };
        let (mut notebooks, mut stale_ranges) = (Vec::new(), Vec::new());
        for _ in 0..SCAN_PAGES {
            let Some((bucket, node_id)) = self.scan_bucket(&parts, &input, &mut position).await?
            else {
                return Ok(Json(NotebooksOutput {
                    notebooks,
                    next_cursor: None,
                    stale_ranges,
                    nodes_failed: position.nodes_failed,
                }));
            };
            let listing = ListObjectsInput {
                bucket: bucket.clone(),
                prefix: input.prefix.clone(),
                cursor: position.objects.take(),
                limit: Some(SCAN_PAGE_KEYS),
                node_id,
            };
            let page = self.list_objects(Extension(parts.clone()), Parameters(listing));
            let page = page.await?.0;
            notebooks.extend((page.objects.into_iter()).filter_map(|object| {
                object.key.ends_with(".ipynb").then(|| NotebookOutput {
                    bucket: bucket.clone(),
                    key: object.key,
                    version_id: object.version_id,
                    size: object.size,
                    last_modified: object.last_modified,
                    node_id: page.node_id.clone(),
                })
            }));
            for range in page.stale_ranges {
                if !stale_ranges.contains(&range) {
                    stale_ranges.push(range);
                }
            }
            match page.next_cursor {
                Some(next) => position.objects = Some(next),
                None => position.index += 1,
            }
        }
        let next_cursor = aruna_core::cursor::encode_value(&position).map_err(internal_error)?;
        Ok(Json(NotebooksOutput {
            notebooks,
            next_cursor: Some(next_cursor),
            stale_ranges,
            nodes_failed: position.nodes_failed,
        }))
    }
}

impl McpServer {
    /// The bucket a notebook search reads next and its node, `None` once every one was read.
    async fn scan_bucket(
        &self,
        parts: &http::request::Parts,
        input: &ListNotebooksInput,
        position: &mut ScanPosition,
    ) -> Result<Option<(String, Option<String>)>, CallToolResult> {
        if let Some(bucket) = &input.bucket {
            return Ok((position.index == 0).then(|| (bucket.clone(), None)));
        }
        loop {
            let listing = ListBucketsInput {
                cursor: position.buckets.clone(),
            };
            let page = self.list_buckets(Extension(parts.clone()), Parameters(listing));
            let page = page.await?.0;
            position.nodes_failed = position.nodes_failed.max(page.nodes_failed);
            if let Some(bucket) = page.buckets.get(position.index) {
                return Ok(Some((bucket.bucket.clone(), Some(bucket.node_id.clone()))));
            }
            let Some(next) = page.next_cursor else {
                return Ok(None);
            };
            *position = ScanPosition {
                buckets: Some(next),
                index: 0,
                objects: None,
                nodes_failed: position.nodes_failed,
            };
        }
    }
}

#[cfg(test)]
#[path = "notebooks_tests.rs"]
mod tests;
