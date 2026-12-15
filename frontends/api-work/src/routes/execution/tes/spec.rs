//! Maps a TES task onto the execution spec and refuses unsupported shapes, paths and resources.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::structs::execution::job::input::ExecutionSpec;
use axum::http::StatusCode;
use ulid::Ulid;

use super::wire::{TesExecutor, TesTask};
use super::{
    BACKEND_TAG_KEY, DERIVED_TAG_KEYS, EXECUTOR_TAG_KEY, GROUP_TAG_KEY, IDEMPOTENCY_TAG_KEY,
    TesError, map_task_inputs, map_task_outputs, map_task_resources, target_modes, validate_path,
};
use crate::routes::execution::jobs::ExecutionTarget;

/// Map a TES task onto the internal execution plan and optional dedup key.
/// Pure and self-contained: the group-write permission check happens separately.
pub(super) fn map_execution_spec(
    task: &TesTask,
    credential_group: Option<Ulid>,
    target: ExecutionTarget,
) -> Result<(ExecutionSpec, Option<String>), TesError> {
    let executor = validate_task_shape(task)?;
    let group_id = resolve_task_group(task, credential_group)?;
    let (input_mode, _) = target_modes(target);
    let inputs = map_task_inputs(task, input_mode)?;
    let file_outputs = map_task_outputs(task, &inputs)?;
    let resources = map_task_resources(task)?;

    let spec = ExecutionSpec {
        group_id,
        name: task.name.clone(),
        description: task.description.clone(),
        tags: task.tags.clone(),
        image: executor.image.clone(),
        // TES `command` is the full argv, so it replaces the image entrypoint.
        entrypoint: Some(executor.command.clone()),
        command: Vec::new(),
        workdir: executor.workdir.clone(),
        env: executor.env.clone(),
        resources,
        executor_constraint: task.tags.get(EXECUTOR_TAG_KEY).cloned(),
        backend: task.tags.get(BACKEND_TAG_KEY).cloned(),
        inputs,
        file_outputs,
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        target_node_id: None,
        table_job: None,
    };

    // Ingress adds the per-user namespace to this raw idempotency key.
    Ok((spec, task.tags.get(IDEMPOTENCY_TAG_KEY).cloned()))
}

fn validate_task_shape(task: &TesTask) -> Result<&TesExecutor, TesError> {
    if task.id.is_some()
        || task.state.is_some()
        || !task.logs.is_empty()
        || task.creation_time.is_some()
    {
        return Err(TesError::bad_request(
            "task id, state, logs, and creation_time are read-only",
        ));
    }
    if let Some(key) = reserved_tag(&task.tags) {
        return Err(TesError::coded(
            StatusCode::BAD_REQUEST,
            format!("tag `{key}` is derived at read time and read-only"),
            "reserved_tag",
        ));
    }
    if let Some(key) = aruna_core::structs::execution::job::input::plugin_tag(&task.tags) {
        return Err(TesError::coded(
            StatusCode::BAD_REQUEST,
            format!("tag `{key}` is reserved for plugin tasks"),
            "reserved_tag",
        ));
    }
    if let Some(key) = aruna_core::structs::execution::job::input::node_tag(&task.tags) {
        return Err(TesError::coded(
            StatusCode::BAD_REQUEST,
            format!("tag `{key}` is reserved for jobs the node starts"),
            "reserved_tag",
        ));
    }
    let executor = match task.executors.as_slice() {
        [executor] => executor,
        [] => {
            return Err(TesError::bad_request(
                "a task requires exactly one executor",
            ));
        }
        _ => {
            return Err(TesError::bad_request(
                "multiple executors are not supported; this facade runs a single executor per task",
            ));
        }
    };

    if executor.image.trim().is_empty() {
        return Err(TesError::bad_request("executor image is required"));
    }
    if executor.command.is_empty() {
        return Err(TesError::bad_request("executor command is required"));
    }
    if let Some(workdir) = executor.workdir.as_deref() {
        validate_path(workdir, "executor workdir", true)?;
    }
    if executor.stdin.is_some() || executor.stdout.is_some() || executor.stderr.is_some() {
        return Err(TesError::bad_request(
            "executor stdin, stdout, and stderr paths are not supported",
        ));
    }
    if !task.volumes.is_empty() {
        return Err(TesError::bad_request("task volumes are not supported"));
    }

    Ok(executor)
}

/// Names the first derived tag a creation tried to set. Every one of them is
/// stamped from the job and its family on read, so no client may claim one.
fn reserved_tag(tags: &BTreeMap<String, String>) -> Option<&str> {
    tags.keys()
        .find(|key| DERIVED_TAG_KEYS.contains(&key.as_str()))
        .map(String::as_str)
}

/// Resolve the effective group from the tag or credential alone, without
/// touching the rest of the untrusted task payload.
pub(super) fn resolve_task_group(
    task: &TesTask,
    credential_group: Option<Ulid>,
) -> Result<Ulid, TesError> {
    let group_id = match task.tags.get(GROUP_TAG_KEY) {
        Some(group) => Ulid::from_string(group).map_err(|_| {
            TesError::bad_request(format!("`{GROUP_TAG_KEY}` is not a valid group id"))
        })?,
        None => credential_group.ok_or_else(|| {
            TesError::bad_request(format!(
                "a `{GROUP_TAG_KEY}` tag is required for bearer authentication"
            ))
        })?,
    };
    if credential_group.is_some_and(|credential_group| credential_group != group_id) {
        return Err(TesError::forbidden(
            "group tag does not match the caller credential",
        ));
    }
    Ok(group_id)
}
