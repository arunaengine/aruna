//! Lists the caller's TES tasks with paging and the state, name and tag filters.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use crate::job_service::list_owned_jobs;
use crate::jobs::family_report;
use aruna_core::structs::execution::job::input::{JobPayload, WORKFLOW_RUN_TAG};
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_work::jobs::route::JobRouteError;
use axum::Extension;
use axum::extract::{ConnectInfo, Query, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use super::view::{TaskDetails, TesView, family_record, project_tags, project_task, tes_state};
use super::wire::{TesState, TesTasksResponse};
use super::{
    DERIVED_TAG_KEYS, TesCaller, TesError, TesErrorPayload, authenticate_tes, task_in_group,
    tes_json_response,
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

pub(super) struct TaskFilters {
    state: Option<TesState>,
    name_prefix: Option<String>,
    tags: Vec<(String, String)>,
}

impl TaskFilters {
    pub(super) fn from_query(
        query: &ListTasksQuery,
        raw_query: Option<&str>,
    ) -> Result<Self, TesError> {
        Ok(Self {
            state: query.state.as_deref().map(TesState::parse).transpose()?,
            name_prefix: query
                .name_prefix
                .clone()
                .filter(|prefix| !prefix.is_empty()),
            tags: parse_tag_filters(raw_query),
        })
    }

    /// Whether the query asks for the child tasks of workflow runs, which are left out unless
    /// it names their tag.
    fn names_run(&self) -> bool {
        self.tags.iter().any(|(key, _)| key == WORKFLOW_RUN_TAG)
    }

    pub(super) fn matches(&self, record: &JobRecord) -> bool {
        self.matches_base(record)
    }

    pub(super) fn has_derived(&self) -> bool {
        self.tags
            .iter()
            .any(|(key, _)| DERIVED_TAG_KEYS.contains(&key.as_str()))
    }

    pub(super) fn matches_base(&self, record: &JobRecord) -> bool {
        let JobPayload::Execution(spec) = &record.payload else {
            return false;
        };
        let tags = project_tags(spec);
        (self.names_run() || !tags.contains_key(WORKFLOW_RUN_TAG))
            && self.name_prefix.as_deref().is_none_or(|prefix| {
                spec.name
                    .as_deref()
                    .is_some_and(|name| name.starts_with(prefix))
            })
            && self
                .tags
                .iter()
                .filter(|(key, _)| !DERIVED_TAG_KEYS.contains(&key.as_str()))
                .all(|(key, value)| {
                    tags.get(key)
                        .is_some_and(|stored| value.is_empty() || stored == value)
                })
    }

    pub(super) fn matches_details(&self, record: &JobRecord, details: &TaskDetails) -> bool {
        if !self.matches_base(record) || self.state.is_some_and(|state| tes_state(record) != state)
        {
            return false;
        }
        let JobPayload::Execution(spec) = &record.payload else {
            return false;
        };
        let mut tags = project_tags(spec);
        details.stamp(record, &mut tags);
        self.tags
            .iter()
            .filter(|(key, _)| DERIVED_TAG_KEYS.contains(&key.as_str()))
            .all(|(key, value)| {
                tags.get(key)
                    .is_some_and(|stored| value.is_empty() || stored == value)
            })
    }
}

fn decode_page_token(token: Option<&str>) -> Result<Option<Vec<u8>>, TesError> {
    match token {
        Some(token) => {
            let bytes = aruna_core::cursor::decode(token)
                .map_err(|_| TesError::bad_request("invalid page_token"))?;
            if bytes.len() != 24 {
                return Err(TesError::bad_request("invalid page_token"));
            }
            Ok(Some(bytes))
        }
        None => Ok(None),
    }
}

async fn list_derived(
    state: &ServerState,
    caller: &TesCaller,
    filters: &TaskFilters,
    mut cursor: Option<Vec<u8>>,
    limit: usize,
) -> Result<(Vec<(JobRecord, TaskDetails)>, Option<Vec<u8>>), TesError> {
    let mut selected = Vec::with_capacity(limit);
    let mut page_cursor = None;
    loop {
        let (mut records, next_cursor) =
            list_owned_jobs(&state.get_ctx(), caller.auth.user_id, cursor, 1, |record| {
                filters.matches_base(record) && task_in_group(record, caller.credential_group)
            })
            .await
            .map_err(TesError::internal)?;
        let Some(record) = records.pop() else {
            return Ok((selected, None));
        };
        let task = task_record(state, &caller.auth, record).await?;
        if let Some(task) = task.filter(|task| filters.matches_details(&task.0, &task.1)) {
            if selected.len() == limit {
                return Ok((selected, page_cursor));
            }
            page_cursor = next_cursor.clone();
            selected.push(task);
        }
        let Some(next_cursor) = next_cursor else {
            return Ok((selected, None));
        };
        cursor = Some(next_cursor);
    }
}

/// One listed task; `None` when its family was pruned after the run list was read.
async fn task_record(
    state: &ServerState,
    auth: &AuthContext,
    record: JobRecord,
) -> Result<Option<(JobRecord, TaskDetails)>, TesError> {
    match family_report(&state.get_ctx(), auth, record.job_id).await {
        Some(Ok(report)) => Ok(Some((
            family_record(&report),
            TaskDetails::from_report(&report),
        ))),
        Some(Err(JobRouteError::Pruned | JobRouteError::NotFound)) => Ok(None),
        Some(Err(error)) => Err(TesError::from_job_route(error)),
        None => Ok(Some((record, TaskDetails::default()))),
    }
}

fn parse_tag_filters(raw_query: Option<&str>) -> Vec<(String, String)> {
    let mut keys = Vec::new();
    let mut values = Vec::new();
    for (field, value) in url::form_urlencoded::parse(raw_query.unwrap_or_default().as_bytes()) {
        match field.as_ref() {
            "tag_key" => keys.push(value.into_owned()),
            "tag_value" => values.push(value.into_owned()),
            _ => {}
        }
    }
    keys.into_iter()
        .enumerate()
        .map(|(index, key)| (key, values.get(index).cloned().unwrap_or_default()))
        .collect()
}
