//! Maps a TES task onto the execution spec and refuses unsupported shapes, paths and resources.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path as FilePath;

use aruna_core::compute::has_wildcard;
use aruna_core::structs::execution::job::input::{
    ExecutionSpec, InputMode, InputSelection, InputSource,
};
use aruna_core::structs::storage::replication::VersionedObjectArn;
use axum::http::StatusCode;
use ulid::Ulid;

use super::wire::{TesExecutor, TesFileType, TesInput, TesTask};
use super::{
    BACKEND_TAG_KEY, DERIVED_TAG_KEYS, EXECUTOR_TAG_KEY, GROUP_TAG_KEY, IDEMPOTENCY_TAG_KEY,
    TesError, map_task_outputs, map_task_resources, parse_s3_url, target_modes, validate_path,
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

fn map_task_inputs(task: &TesTask, input_mode: InputMode) -> Result<Vec<InputSelection>, TesError> {
    let mut inputs: Vec<InputSelection> = Vec::with_capacity(task.inputs.len());
    let mut paths = BTreeSet::new();
    for input in &task.inputs {
        let input = map_input(input, input_mode)?;
        if let Some(path) = input.container_path.clone()
            && !paths.insert(path)
        {
            return Err(TesError::bad_request("duplicate input path"));
        }
        inputs.push(input);
    }
    // An input below another input's path would be hidden by it.
    let nested = paths.iter().any(|path| {
        FilePath::new(path)
            .ancestors()
            .skip(1)
            .filter_map(FilePath::to_str)
            .any(|ancestor| paths.contains(ancestor))
    });
    if nested {
        return Err(TesError::bad_request("input paths overlap"));
    }
    Ok(inputs)
}

fn map_input(input: &TesInput, mode: InputMode) -> Result<InputSelection, TesError> {
    if input.content.is_some() {
        return Err(TesError::bad_request(
            "inline input content is not supported",
        ));
    }
    let url = input
        .url
        .as_deref()
        .ok_or_else(|| TesError::bad_request("input url is required"))?;
    let (mut source, source_node_id) = parse_input_url(url)?;
    validate_path(&input.path, "input path", false)?;
    // TES 1.1 defines wildcards for outputs only; an input path is one file or directory.
    if has_wildcard(&input.path) {
        return Err(TesError::bad_request(
            "input path must not contain wildcards",
        ));
    }
    // A directory names a key prefix, which admission expands into its objects.
    let mut dest_key = input.path[1..].to_string();
    if input.kind == TesFileType::Directory {
        if let InputSource::S3 {
            key, version_id, ..
        } = &mut source
        {
            if version_id.is_some() {
                return Err(TesError::bad_request(
                    "a directory input names an s3:// prefix, not one version",
                ));
            }
            if !key.ends_with('/') {
                key.push('/');
            }
        }
        dest_key.push('/');
    }
    Ok(InputSelection {
        source,
        source_node_id,
        dest_key,
        mode,
        container_path: Some(input.path.clone()),
        name: input.name.clone(),
        description: input.description.clone(),
    })
}

/// An input url is `s3://bucket/key` on this node, or a versioned object ARN naming the node
/// that holds the exact version to read.
pub(super) fn parse_input_url(
    url: &str,
) -> Result<(InputSource, Option<aruna_core::id::NodeId>), TesError> {
    if !url.starts_with("arn:") {
        let (bucket, key) = parse_s3_url(url, "input")?;
        let source = InputSource::S3 {
            bucket,
            key,
            version_id: None,
        };
        return Ok((source, None));
    }
    let arn = VersionedObjectArn::parse(url).map_err(|_| {
        TesError::bad_request("an input arn must name a node, bucket, key and version")
    })?;
    let source = InputSource::S3 {
        bucket: arn.bucket,
        key: arn.key,
        version_id: Some(arn.version.to_string()),
    };
    Ok((source, Some(arn.node_id)))
}
