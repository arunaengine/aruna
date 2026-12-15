//! Lists the caller's TES tasks with paging and the state, name and tag filters.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use crate::job_service::list_owned_jobs;
use aruna_core::structs::identity::auth::AuthContext;
use axum::Extension;
use axum::extract::{ConnectInfo, Query, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use super::view::{TesView, project_task};
use super::wire::TesTasksResponse;
use super::{
    TaskFilters, TesError, TesErrorPayload, authenticate_tes, decode_page_token, list_derived,
    task_in_group, task_record, tes_json_response,
};
use crate::forwarded::{DirectOrigin, external_base_url};
use crate::server::state::ServerState;

const DEFAULT_PAGE_SIZE: usize = 256;
const MAX_PAGE_SIZE: usize = 512;

#[derive(Debug, Default, Deserialize)]
pub struct ListTasksQuery {
    pub(super) view: Option<String>,
    pub(super) page_size: Option<usize>,
    pub(super) page_token: Option<String>,
    pub(super) state: Option<String>,
    pub(super) name_prefix: Option<String>,
}

#[utoipa::path(
    get,
    path = "/ga4gh/tes/v1/tasks",
    operation_id = "tes_list_tasks",
    tag = "tes",
    summary = "List the caller's TES tasks",
    description = r#"Lists the tasks the calling user created, newest first.

**Authentication**: realm bearer token, or HTTP Basic with an access key and secret issued by this
node; a path-restricted credential is refused. The listing is keyed by the caller, and a basic
credential additionally sees only tasks of that credential's group.

**Behavior**
- Only tasks owned by the node that answers are listed, so tasks submitted through another node of
  the realm are omitted rather than fetched from it.
- Paging is cursor based and forward only: read `next_page_token` from a page and send it back as
  `page_token`, and treat its absence as the end of the listing.
- State, name and tag filters are applied before a page is filled, so they never leave a page
  short.
- A task pruned after its retention is left out; a page that skipped one may be short and still
  carry `next_page_token`.
- `view` projects every task in the page: `MINIMAL` (the default) returns only `id` and `state`,
  `BASIC` adds the task definition, tags, timing and captured output files, and `FULL` adds executor
  stdout and stderr and the system logs.
- `BASIC` and `FULL` also carry the derived read-only tags `aruna-engine.org/job-id`,
  `aruna-engine.org/logical-state`, `aruna-engine.org/executor-kind` and
  `aruna-engine.org/estimated-transfer-bytes` wherever this responder knows them.
- `BASIC` and `FULL` also carry `aruna-engine.org/node-id`, the node that runs the task or holds
  it while no placement names one, and `aruna-engine.org/waiting-for` `bucket_key` on a `PAUSED`
  task that waits for a bucket key.
- The child tasks of workflow runs, tagged `aruna-engine.org/workflow-run`, are left out unless
  `tag_key` names that tag; with a `tag_value` they are the tasks of one run.
- `tag_value` pairs by position with `tag_key`, and an empty or missing value matches any value of
  that key.

**Limits**
- `page_size` defaults to 256, is capped at 512, and 0 is treated as unset.
- An empty `name_prefix` is ignored."#,
    params(
        ("view" = Option<String>, Query, description = "Projection applied to every task in the page: `MINIMAL` (the default), `BASIC` or `FULL`"),
        ("page_size" = Option<usize>, Query, description = "Max tasks per page: default 256, capped at 512, and 0 is treated as unset"),
        ("page_token" = Option<String>, Query, description = "Opaque page token: the `next_page_token` of the previous page; omit it to start at the newest task"),
        ("state" = Option<String>, Query, description = "TES task state to filter by, for example `QUEUED`, `RUNNING` or `COMPLETE`"),
        ("name_prefix" = Option<String>, Query, description = "Task name prefix; only tasks whose name starts with it are returned, and an empty value is ignored"),
        ("tag_key" = Vec<String>, Query, description = "Repeated tag keys; a task matches only when it carries every key given"),
        ("tag_value" = Vec<String>, Query, description = "Repeated tag values, paired by position with `tag_key`; an empty or missing value matches any value of that key")
    ),
    responses(
        (
            status = 200,
            description = "Node-local tasks page; tasks owned by other nodes are omitted, and a missing `next_page_token` means this was the last page",
            body = TesTasksResponse,
            example = json!({
                "tasks": [
                    {
                        "id": "01JABCDEF0123456789ABCDEFG",
                        "state": "RUNNING"
                    },
                    {
                        "id": "01JMETADATA0123456789ABCDE",
                        "state": "COMPLETE"
                    }
                ],
                "next_page_token": "ZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXp7"
            })
        ),
        (status = 400, description = "An invalid `view`, an unknown `state` name, or a `page_token` that is not a token of this listing", body = TesErrorPayload),
        (status = 401, description = "Missing or invalid bearer token or basic credential", body = TesErrorPayload)
    ),
    security(("bearer_auth" = []), ("basic_auth" = []))
)]
pub async fn list_tasks(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    direct: Option<Extension<DirectOrigin>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
    Query(query): Query<ListTasksQuery>,
) -> Response {
    let caller = match authenticate_tes(&state, auth, &headers, false).await {
        Ok(caller) => caller,
        Err(error) => return error.into_response(),
    };
    let view = match TesView::parse(query.view.as_deref()) {
        Ok(view) => view,
        Err(error) => return error.into_response(),
    };
    let filters = match TaskFilters::from_query(&query, raw_query.as_deref()) {
        Ok(filters) => filters,
        Err(error) => return error.into_response(),
    };
    let cursor = match decode_page_token(query.page_token.as_deref()) {
        Ok(cursor) => cursor,
        Err(error) => return error.into_response(),
    };
    let limit = query
        .page_size
        .filter(|size| *size > 0)
        .unwrap_or(DEFAULT_PAGE_SIZE)
        .min(MAX_PAGE_SIZE);

    let base_url = external_base_url(
        state.trusted_proxies(),
        peer.ip(),
        &headers,
        direct.as_deref(),
    );
    // State and derived tags come from the family projection, so they filter projected records.
    let page = if filters.has_derived() || filters.state.is_some() {
        list_derived(&state, &caller, &filters, cursor, limit).await
    } else {
        let (records, next_cursor) = match list_owned_jobs(
            &state.get_ctx(),
            caller.auth.user_id,
            cursor,
            limit,
            |record| filters.matches(record) && task_in_group(record, caller.credential_group),
        )
        .await
        {
            Ok(page) => page,
            Err(error) => return TesError::internal(error).into_response(),
        };
        let mut tasks = Vec::with_capacity(records.len());
        for record in records {
            match task_record(&state, &caller.auth, record).await {
                Ok(Some(task)) => tasks.push(task),
                Ok(None) => {}
                Err(error) => return error.into_response(),
            }
        }
        Ok((tasks, next_cursor))
    };
    let (records, next_cursor) = match page {
        Ok(page) => page,
        Err(error) => return error.into_response(),
    };
    let tasks = records
        .iter()
        .map(|(record, details)| {
            project_task(record, details, view, (&base_url, state.get_realm_id()))
        })
        .collect();

    tes_json_response(
        StatusCode::OK,
        TesTasksResponse {
            tasks,
            next_page_token: next_cursor.map(aruna_core::cursor::encode),
        },
    )
}
