//! Finds the groups a tool call names, directly or by something they own.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::{ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::bucket_read::GetBucketOperation;
use aruna_core::operation::Operation;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_identity::document_repository::{GetGroupConfig, GetGroupError, GetGroupOperation};
use aruna_ops_work::applets::{self, AppletAccessOperation};
use aruna_ops_work::automations::firing_reads::GetFiringOperation;
use aruna_ops_work::automations::{self, AutomationAccessOperation};
use aruna_ops_work::workflows::runs::RunAccessOperation;
use aruna_ops_work::workflows::{self, WorkflowAccessOperation};
use aruna_runner::driver::{DriverContext, drive};
use std::collections::BTreeSet;
use ulid::Ulid;

/// Where the policies of the groups apply that the input of a tool names, or that own what it
/// names: at the group itself, for a bucket at its own path. What the caller cannot see
/// names no group here, so the tool itself answers for it and tells nothing new.
pub(super) async fn named_scopes(
    state: &ServerState,
    auth: &AuthContext,
    extras: &PolicyRequestExtras,
) -> ServerResult<BTreeSet<String>> {
    let (context, node) = (state.get_ctx(), state.get_node_id());
    let params = &extras.params;
    let body = params.get("body").map(|body| serde_json::from_str(body));
    let body: serde_json::Value = body.and_then(Result::ok).unwrap_or_default();
    let named = |field: &str| {
        let texts = [params.get(field).map(String::as_str), body[field].as_str()];
        let ids = texts.into_iter().flatten().map(Ulid::from_string);
        ids.filter_map(Result::ok).collect::<Vec<_>>()
    };
    let mut groups = BTreeSet::new();
    for group_id in named("group_id") {
        match drive(
            GetGroupOperation::new(GetGroupConfig { group_id }),
            &context,
        )
        .await
        {
            Err(GetGroupError::GroupNotFound) => {}
            Err(error) => return Err(unread(error)),
            Ok(_) => _ = groups.insert(group_id),
        }
    }
    for id in named("workflow_id") {
        let read = WorkflowAccessOperation::new(auth, id, workflows::Need::Read);
        groups.extend(visible(&context, read).await?.map(|found| found.0.group_id));
    }
    for id in named("run_id") {
        let read = RunAccessOperation::new(auth, id, workflows::Need::Read);
        groups.extend(visible(&context, read).await?.map(|found| found.0.group_id));
    }
    for id in named("automation_id") {
        // The runs of a removed automation are still listed.
        let need = match extras.operation.as_str() {
            "mcp:list_workflow_runs" => automations::Need::History,
            _ => automations::Need::Read,
        };
        let read = AutomationAccessOperation::new(auth, id, node, need);
        groups.extend(visible(&context, read).await?.map(|found| found.group_id));
    }
    for id in named("firing_id") {
        let read = GetFiringOperation::new(auth, id, node).history();
        groups.extend(visible(&context, read).await?.map(|found| found.1.group_id));
    }
    for id in named("applet_id") {
        let read = AppletAccessOperation::new(auth, id, applets::Need::Read);
        groups.extend(visible(&context, read).await?.map(|found| found.group_id));
    }
    let mut scopes: BTreeSet<_> = groups.iter().map(|group| format!("g/{group}")).collect();
    let mut buckets: BTreeSet<_> = params.get("bucket").cloned().into_iter().collect();
    for field in ["inputs", "objects", "output", "values"] {
        name_buckets(&body[field], &mut buckets);
    }
    for field in ["inputs", "spec"] {
        let value = params.get(field).map(|text| serde_json::from_str(text));
        name_buckets(
            &value.and_then(Result::ok).unwrap_or_default(),
            &mut buckets,
        );
    }
    // Every caller of the realm may learn that a bucket of this node exists.
    for bucket in buckets {
        let read = GetBucketOperation::new(bucket.clone());
        let found = visible(&context, read).await?;
        scopes.extend(found.map(|found| format!("g/{}/data/{node}/{bucket}", found.group_id)));
    }
    Ok(scopes)
}

/// Adds the buckets that `value` names at any depth: in a field `bucket` or an `s3://` address.
fn name_buckets(value: &serde_json::Value, buckets: &mut BTreeSet<String>) {
    use serde_json::Value;
    match value {
        Value::Object(fields) => {
            let named = fields.get("bucket").and_then(Value::as_str);
            buckets.extend(named.map(str::to_string));
            (fields.values()).for_each(|value| name_buckets(value, buckets));
        }
        Value::Array(items) => items.iter().for_each(|value| name_buckets(value, buckets)),
        Value::String(text) => {
            let path = text.strip_prefix("s3://");
            buckets.extend(
                path.and_then(|path| path.split('/').next())
                    .map(str::to_string),
            );
        }
        _ => {}
    }
}

/// What `read` answers the caller, `None` for what it cannot see or what does not exist.
async fn visible<O>(context: &DriverContext, read: O) -> ServerResult<Option<O::Output>>
where
    O: Operation,
    O::Error: std::fmt::Display,
{
    match drive(read, context).await {
        Err(error) if !O::expected_error(&error) => Err(unread(error)),
        answer => Ok(answer.ok()),
    }
}

fn unread(error: impl std::fmt::Display) -> ServerError {
    ServerError::ServiceUnavailableReason(error.to_string())
}
