//! Maps a TES task onto the execution spec and refuses unsupported shapes, paths and resources.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path as FilePath;

use aruna_core::compute::{
    directory_pattern, has_wildcard, literal_prefix, output_glob, output_suffix, paths_overlap,
};
use aruna_core::structs::execution::job::family::MAX_DECLARED_OUTPUTS;
use aruna_core::structs::execution::job::input::{
    ComputeResources, ExecutionSpec, InputMode, InputSelection, InputSource, OutputDestination,
    OutputSelection,
};
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use axum::http::StatusCode;
use ulid::Ulid;

use super::wire::{TesExecutor, TesFileType, TesInput, TesOutput, TesTask};
use super::{
    BACKEND_TAG_KEY, DERIVED_TAG_KEYS, EXECUTOR_TAG_KEY, GROUP_TAG_KEY, IDEMPOTENCY_TAG_KEY,
    TesError,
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

fn map_task_outputs(
    task: &TesTask,
    inputs: &[InputSelection],
) -> Result<Vec<OutputSelection>, TesError> {
    if task.outputs.len() > MAX_DECLARED_OUTPUTS {
        return Err(TesError::bad_request("too many task outputs"));
    }
    let mut file_outputs: Vec<OutputSelection> = Vec::with_capacity(task.outputs.len());
    for output in task.outputs.iter().chain(&nextflow_output(task)) {
        let output = map_output(output)?;
        if file_outputs
            .iter()
            .any(|existing| existing.container_path == output.container_path)
        {
            return Err(TesError::bad_request("duplicate output path"));
        }
        // Globs share their url, the directory each match is written below; a literal never does.
        if file_outputs.iter().any(|existing| {
            existing.destination == output.destination
                && (existing.path_prefix.is_none() || output.path_prefix.is_none())
        }) {
            return Err(TesError::bad_request("duplicate output destination"));
        }
        file_outputs.push(output);
    }
    for output in &file_outputs {
        // A pattern is captured under its literal prefix, which is the directory
        // the container must be able to write.
        let parent = if has_wildcard(&output.container_path) {
            literal_prefix(&output.container_path)
                .map_err(|_| TesError::bad_request("invalid output parent path"))?
        } else {
            FilePath::new(&output.container_path)
                .parent()
                .ok_or_else(|| TesError::bad_request("invalid output parent path"))?
                .to_path_buf()
        };
        let parent = parent
            .to_str()
            .ok_or_else(|| TesError::bad_request("invalid output parent path"))?;
        if parent == "/" {
            return Err(TesError::bad_request("root output parent is forbidden"));
        }
        // A glob may match a staged input; capture skips it, as Nextflow globs its work dir.
        for input in inputs {
            if let Some(path) = input.container_path.as_deref()
                && (path == output.container_path
                    || paths_overlap(path, parent)
                        .map_err(|_| TesError::bad_request("invalid input or output path"))?)
            {
                return Err(TesError::bad_request("input and output paths overlap"));
            }
        }
    }

    Ok(file_outputs)
}

/// Nextflow keeps eval and env outputs in `.command.env` and metrics in `.command.trace`, which
/// its TES plugin never declares; a Nextflow task gets them as one optional glob.
fn nextflow_output(task: &TesTask) -> Option<TesOutput> {
    const PATH: &str = "/work/.command.{en[v],trac[e]}";
    if task.outputs.iter().any(|output| output.path == PATH) {
        return None;
    }
    let exitcode = task
        .outputs
        .iter()
        .find(|output| output.path == "/work/.exitcode");
    let wrapper = task
        .inputs
        .iter()
        .find(|input| input.path == "/work/.command.run");
    let url = exitcode.and_then(|output| output.url.as_deref());
    let (directory, _) = url
        .or_else(|| wrapper.and_then(|input| input.url.as_deref()))?
        .rsplit_once('/')?;
    // The one-letter classes make it a pattern, so a file the task never wrote is no error.
    Some(TesOutput {
        url: Some(directory.to_string()),
        path: PATH.to_string(),
        path_prefix: Some("/work".to_string()),
        ..Default::default()
    })
}

fn map_output(output: &TesOutput) -> Result<OutputSelection, TesError> {
    validate_path(&output.path, "output path", false)?;
    let mut path_prefix = output_prefix(output)?;
    let mut container_path = output.path.clone();
    // A literal directory is captured as every file below it, keyed under its url.
    if output.kind == TesFileType::Directory && path_prefix.is_none() {
        container_path = directory_pattern(&output.path);
        path_prefix = Some(output.path.clone());
    }
    let url = output
        .url
        .as_deref()
        .ok_or_else(|| TesError::bad_request("output url is required"))?;
    let (bucket, key) = parse_s3_url(url, "output")?;
    Ok(OutputSelection {
        container_path,
        path_prefix,
        destination_node_id: None,
        destination: OutputDestination::S3 { bucket, key },
        name: output.name.clone(),
        description: output.description.clone(),
    })
}

/// TES 1.1 makes `path_prefix` required when `path` carries POSIX wildcards and
/// ignored otherwise, so a wildcard-free output drops any prefix it was sent.
fn output_prefix(output: &TesOutput) -> Result<Option<String>, TesError> {
    if !has_wildcard(&output.path) {
        return Ok(None);
    }
    output_glob(&output.path).map_err(|error| {
        TesError::bad_request(format!(
            "output path `{}` is not a valid pattern: {error}",
            output.path
        ))
    })?;
    let prefix = output.path_prefix.as_deref().ok_or_else(|| {
        TesError::bad_request(format!(
            "output path `{}` contains wildcards and requires path_prefix",
            output.path
        ))
    })?;
    validate_path(prefix, "output path_prefix", false)?;
    if has_wildcard(prefix) || output_suffix(&output.path, prefix).is_none() {
        return Err(TesError::bad_request(format!(
            "output path_prefix `{prefix}` must be a literal ancestor of `{}`",
            output.path
        )));
    }
    Ok(Some(prefix.to_string()))
}

fn validate_path(value: &str, role: &str, allow_root: bool) -> Result<(), TesError> {
    let invalid = !value.starts_with('/')
        || value.contains('\0')
        || (!allow_root && value == "/")
        || (value != "/"
            && value
                .split('/')
                .skip(1)
                .any(|component| component.is_empty() || component == "." || component == ".."));
    if invalid {
        return Err(TesError::bad_request(format!(
            "{role} must be an absolute canonical path"
        )));
    }
    Ok(())
}

fn parse_s3_url(url: &str, role: &str) -> Result<(String, String), TesError> {
    let rest = url
        .strip_prefix("s3://")
        .ok_or_else(|| TesError::bad_request(format!("only s3:// {role} urls are supported")))?;
    let (bucket, key) = rest
        .split_once('/')
        .ok_or_else(|| TesError::bad_request(format!("s3 {role} url must be s3://bucket/key")))?;
    if bucket.is_empty() || key.is_empty() {
        return Err(TesError::bad_request(format!(
            "s3 {role} url must be s3://bucket/key"
        )));
    }
    Ok((bucket.to_string(), key.to_string()))
}

fn map_task_resources(task: &TesTask) -> Result<ComputeResources, TesError> {
    let cpu_cores = task.resources.as_ref().and_then(|r| r.cpu_cores);
    if cpu_cores == Some(0) {
        return Err(TesError::bad_request("invalid cpu_cores"));
    }
    if task
        .resources
        .as_ref()
        .is_some_and(|resources| !resources.zones.is_empty())
    {
        return Err(TesError::bad_request("resource zones are not supported"));
    }
    if task.resources.as_ref().is_some_and(|resources| {
        resources.backend_parameters_strict == Some(true)
            && !resources.backend_parameters.is_empty()
    }) {
        return Err(TesError::bad_request(
            "backend_parameters are not supported under backend_parameters_strict",
        ));
    }

    let ram_bytes = task
        .resources
        .as_ref()
        .and_then(|r| r.ram_gb)
        .map(|gb| gb_to_bytes(gb, "ram_gb"))
        .transpose()?;
    let disk_bytes = task
        .resources
        .as_ref()
        .and_then(|r| r.disk_gb)
        .map(|gb| gb_to_bytes(gb, "disk_gb"))
        .transpose()?;
    Ok(ComputeResources {
        cpu_cores,
        ram_bytes,
        disk_bytes,
        max_walltime_ms: None,
        preemptible: task
            .resources
            .as_ref()
            .and_then(|resources| resources.preemptible)
            .unwrap_or(false),
        gpus: None,
    })
}

fn gb_to_bytes(gb: f64, field: &str) -> Result<u64, TesError> {
    let bytes = (gb * 1_000_000_000.0) as u64;
    if !gb.is_finite() || gb <= 0.0 || bytes == 0 || bytes > i64::MAX as u64 {
        return Err(TesError::bad_request(format!("invalid {field}")));
    }
    Ok(bytes)
}

/// How a task reads its inputs. No run owns a bucket: a realm run reads the
/// buckets its inputs live in, and a device refuses mounts, so a local run
/// stages the same objects as files.
pub(super) fn target_modes(target: ExecutionTarget) -> (InputMode, WorkspaceMode) {
    match target {
        ExecutionTarget::Realm => (InputMode::Mount, WorkspaceMode::None),
        ExecutionTarget::Local => (InputMode::Snapshot, WorkspaceMode::None),
    }
}
