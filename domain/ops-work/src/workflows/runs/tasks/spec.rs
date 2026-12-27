//! The child job spec and run record of one task attempt: keys, folders, inputs, outputs,
//! placement labels, command and image.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::cache::deterministic;
use super::super::data::{area_of, resolve};
use crate::jobs::lifecycle::submit_external::WORKFLOW_KEY_PREFIX;
use crate::jobs::workflow::prepare::NETWORK_TAG_KEY;
use aruna_core::compute::valid_vault_env;
use aruna_core::job_request::LABEL_TAG_PREFIX;
use aruna_core::structs::execution::job::input::{
    ComputeResources, ExecutionSpec, InputMode, InputSelection, InputSource, OutputDestination,
    OutputSelection, TaskSecretBinding, WORKFLOW_CONTROL_TAG, WORKFLOW_RULES_TAG, WORKFLOW_RUN_TAG,
    WORKFLOW_SECRETS_TAG, WORKFLOW_TASK_TAG, WORKFLOW_UNPROTECTED_TAG, encode_workflow_rules,
    encode_workflow_secrets,
};
use aruna_core::structs::execution::workflow_run::{
    RunFile, RunState, WorkflowRunRecord, WorkflowTaskRecord, named_task,
};
use aruna_core::structs::storage::node_info::{LOCATION_LABEL_KEY, NODE_LABEL_KEY};
use aruna_workflow_contract::host::StartTask;
use aruna_workflow_contract::{ArunaStepSettings, ContractError};
use std::collections::BTreeMap;
use ulid::Ulid;

/// The key of uwe's canonical task specification: another key means another task.
pub fn task_key_of(seed: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"aruna-workflow-task-v1\0");
    hasher.update(seed.as_bytes());
    hasher.finalize().to_hex().to_string()
}

/// The idempotency key of one attempt's child job: the run, the task key, the task's place in
/// the run and the attempt, so a repeated call after a restart names the same child.
pub fn child_key(run_id: Ulid, task_key: &str, occurrence: u64, attempt: u32) -> String {
    format!("{WORKFLOW_KEY_PREFIX}{run_id}/{task_key}/{occurrence}/{attempt}")
}

/// The idempotency key that the job `name` of a task is submitted under, for the task's place in
/// the run and the attempt.
pub(super) fn job_key(
    run_id: Ulid,
    task_key: &str,
    (occurrence, attempt): (u64, u32),
    name: &str,
) -> String {
    let key = child_key(run_id, task_key, occurrence, attempt);
    match split_restarts(name).1 {
        0 => key,
        // A number alone is what a submission adds to reach a family that its node holds.
        restarts => format!("{key}/restart/{restarts}"),
    }
}

/// The key of the job that a stored task was queued for; `None` for a row without a job name.
pub(super) fn stored_key(task: &WorkflowTaskRecord) -> Option<String> {
    let (key, job) = job_identity(&task.task_key);
    let job = job?;
    let origin = job_origin(task.run_id, job, (task.task_id, task.attempt));
    Some(job_key(task.run_id, key, origin, job))
}

/// The number a task has in the run: uwe's, or a stable one derived from the attempt name.
pub fn task_number(request: &StartTask) -> u64 {
    request.task_id.unwrap_or_else(|| named_task(&request.name))
}

/// What marks the name of a job that was created after its run started again, with how often it
/// had started again by then: it shares no key and no files with a job of an earlier start.
const RESTART_MARK: &str = ".restart";

/// A job name without its mark, and how often its run had started again.
pub fn split_restarts(name: &str) -> (&str, u32) {
    let split = name.rsplit_once(RESTART_MARK);
    let split = split.and_then(|(name, count)| Some((name, count.parse().ok()?)));
    split.unwrap_or((name, 0))
}

pub fn restarted_name(name: &str, restarts: u32) -> String {
    match restarts {
        0 => name.to_owned(),
        _ => format!("{name}{RESTART_MARK}{restarts}"),
    }
}

/// The task key and the job name that a record holds as its `task_key`.
pub fn job_identity(task_key: &str) -> (&str, Option<&str>) {
    match task_key.split_once('/') {
        Some((key, job)) => (key, Some(job)),
        None => (task_key, None),
    }
}

/// The `(occurrence, attempt)` that an old job name's idempotency key was built from.
pub(crate) fn job_origin(run_id: Ulid, job: &str, fallback: (u64, u32)) -> (u64, u32) {
    let (base, _) = split_restarts(job);
    let prefix = format!("{run_id}-");
    // Without the run id, which a step of digits alone would be split from.
    let rest = base.strip_prefix(&prefix).unwrap_or(base);
    let Some((identity, attempt)) = rest.rsplit_once('-') else {
        return fallback;
    };
    let Ok(attempt) = attempt.parse::<u32>() else {
        return fallback;
    };
    if let Some((_, task)) = identity.rsplit_once('-')
        && let Ok(task) = task.parse::<u64>()
    {
        return (task, attempt);
    }
    match base.starts_with(&prefix) {
        true => (named_task(base), attempt),
        false => fallback,
    }
}

/// Whether `name` from a `CancelTask` request names `task` of the current start.
pub(crate) fn named_match(run_id: Ulid, name: &str, task: &WorkflowTaskRecord) -> bool {
    let prefix = format!("{run_id}-");
    let rest = name.strip_prefix(&prefix).unwrap_or(name);
    if let Some((identity, attempt)) = rest.rsplit_once('-')
        && let Ok(attempt) = attempt.parse::<u32>()
    {
        let number = identity
            .rsplit_once('-')
            .and_then(|(_, num)| num.parse::<u64>().ok())
            .unwrap_or_else(|| named_task(name));
        return task.task_id == number && task.attempt == attempt;
    }
    task.name == name
}

/// The folder of one attempt's files in the run's area.
pub(super) fn attempt_folder(record: &WorkflowRunRecord, name: &str) -> Option<(String, String)> {
    let (bucket, prefix) = area_of(record)?;
    Some((bucket, format!("{prefix}tasks/{name}/")))
}

/// The prefix of an attempt's work folder in the run area of the node that runs it.
pub(super) fn work_prefix(record: &WorkflowRunRecord, name: &str) -> String {
    format!("{}/tasks/{name}/work", record.run_id)
}

/// Whether an attempt keeps its work folder in the run's area of the output bucket. A protected,
/// restricted or local device run never writes a realm run area, which its creator's restrictions
/// and its output checks do not cover.
pub(super) fn work_in_bucket(record: &WorkflowRunRecord) -> bool {
    record.protected || record.local_only || record.path_restrictions.is_some()
}

/// The required label tags of a site the task names, else its step's, else the run's, and of
/// the node its step names.
pub(crate) fn site_tags(
    site: Option<String>,
    settings: Option<&ArunaStepSettings>,
    run_site: Option<String>,
) -> Vec<(String, String)> {
    let placement = settings.map(|settings| &settings.placement);
    let site = site
        .or_else(|| placement.and_then(|placement| placement.site.clone()))
        .or(run_site);
    let node = placement.and_then(|placement| placement.node.clone());
    let label = |key: &str| format!("{LABEL_TAG_PREFIX}{key}");
    let mut tags = Vec::new();
    if let Some(site) = site.filter(|site| !site.trim().is_empty()) {
        tags.push((label(LOCATION_LABEL_KEY), site));
    }
    if let Some(node) = node.filter(|node| !node.trim().is_empty()) {
        tags.push((label(NODE_LABEL_KEY), node));
    }
    tags
}

/// The child job spec of one attempt: the wrapper as an inline file, the direct and staged
/// inputs by their exact versions, and the control and work folders as outputs in the area.
pub fn task_spec(
    record: &WorkflowRunRecord,
    request: &StartTask,
    task_key: &str,
) -> Result<ExecutionSpec, ContractError> {
    let image = (request.image.clone())
        .ok_or_else(|| ContractError::unsupported("the task names no container image"))?;
    let (bucket, folder) = attempt_folder(record, &request.name)
        .ok_or_else(|| ContractError::unsupported("the run names no output bucket"))?;
    let folders = &request.folders;
    let control = folders.control.trim_end_matches('/');
    let (script, wrapper) = match control.rsplit_once('/') {
        Some((parent, _)) if !parent.is_empty() => {
            (format!("{parent}/task.sh"), format!("{parent}/wrapper.sh"))
        }
        _ => ("/task.sh".to_owned(), "/wrapper.sh".to_owned()),
    };
    let mut sources = Vec::new();
    for direct in &request.direct_inputs {
        sources.push((container_path(&folders.work, &direct.path), &direct.address));
    }
    let mut dirs = Vec::new();
    for staged in &request.staged_files {
        let target = container_path(&folders.work, &staged.path);
        match (&staged.address, staged.directory) {
            (Some(address), _) => sources.push((target, address)),
            (None, true) => {
                if staged.path.contains('\0') || staged.path.split('/').any(|part| part == "..") {
                    return Err(ContractError::invalid(format!(
                        "staged directory `{}` is not valid",
                        staged.path
                    )));
                }
                dirs.push(target);
            }
            (None, false) => {
                return Err(ContractError::invalid(format!(
                    "staged file `{}` has no address",
                    staged.path
                )));
            }
        }
    }
    let mut inputs = match dirs.is_empty() {
        true => vec![input(
            script.clone(),
            InputSource::Inline {
                bytes: request.command_wrapper_bytes.clone(),
            },
        )],
        false => {
            let quoted: Vec<String> = dirs.iter().map(|dir| shell_quote(dir)).collect();
            let launcher = format!(
                "#!/bin/sh\nmkdir -p -- {} || exit 1\nexec /bin/sh {}\n",
                quoted.join(" "),
                shell_quote(&wrapper)
            );
            vec![
                input(
                    script.clone(),
                    InputSource::Inline {
                        bytes: launcher.into_bytes(),
                    },
                ),
                input(
                    wrapper,
                    InputSource::Inline {
                        bytes: request.command_wrapper_bytes.clone(),
                    },
                ),
            ]
        }
    };
    for (path, address) in sources {
        let target = super::super::remote::pin_directory_child(
            record,
            resolve(record, address)?,
            record.node_id,
        );
        let source = InputSource::S3 {
            bucket: target.bucket,
            key: target.key,
            version_id: target.version.map(|version| version.to_string()),
        };
        let mut selection = input(path, source);
        selection.source_node_id = target.node;
        inputs.push(selection);
    }
    let mut tags = BTreeMap::from([
        (WORKFLOW_RUN_TAG.to_owned(), record.run_id.to_string()),
        (WORKFLOW_TASK_TAG.to_owned(), task_key.to_owned()),
        (WORKFLOW_CONTROL_TAG.to_owned(), control.to_owned()),
    ]);
    if !record.protected {
        tags.insert(WORKFLOW_UNPROTECTED_TAG.to_owned(), "1".to_owned());
    }
    if !record.storage_rules.is_empty() {
        let encoded = encode_workflow_rules(&record.storage_rules)
            .map_err(|error| ContractError::internal(error.to_string()))?;
        tags.insert(WORKFLOW_RULES_TAG.to_owned(), encoded);
    }
    if request.network_allowed {
        tags.insert(NETWORK_TAG_KEY.to_owned(), "open".to_owned());
    }
    if !request.secret_placeholders.is_empty() {
        let mut bound = BTreeMap::new();
        for placeholder in &request.secret_placeholders {
            let binding =
                record
                    .secrets
                    .get(&placeholder.name)
                    .ok_or_else(|| ContractError::Denied {
                        message: format!("secret `{}` is not bound to this run", placeholder.name),
                    })?;
            let env_name = placeholder.env_name.as_deref().unwrap_or(&placeholder.name);
            if !valid_vault_env(env_name) {
                return Err(ContractError::invalid(format!(
                    "secret environment variable `{env_name}` is not allowed"
                )));
            }
            let entry = TaskSecretBinding {
                workflow_id: record.workflow_id,
                scope: binding.scope,
                name: binding.name.clone(),
                field: binding.field.clone(),
            };
            if let Some(previous) = bound.insert(env_name.to_owned(), entry.clone())
                && previous != entry
            {
                return Err(ContractError::invalid(format!(
                    "secret environment variable `{env_name}` is bound twice"
                )));
            }
        }
        let encoded = encode_workflow_secrets(&bound)
            .map_err(|error| ContractError::internal(error.to_string()))?;
        tags.insert(WORKFLOW_SECRETS_TAG.to_owned(), encoded);
    }
    tags.extend(placement_tags(record, request));
    let resources = &request.resources;
    let mut cpu_cores = (resources.cpus > 0).then_some(resources.cpus);
    let mut ram_bytes = resources.memory_bytes;
    let mut walltime_ms = resources
        .time_seconds
        .map(|seconds| seconds.saturating_mul(1000));
    if let Some(limits) = record.limits {
        cpu_cores = cap_limit("CPUs", cpu_cores, limits.cpu_cores)?;
        ram_bytes = cap_limit("RAM bytes", ram_bytes, limits.ram_bytes)?;
        walltime_ms = cap_limit("walltime ms", walltime_ms, limits.walltime_ms)?;
    }
    let work = match work_in_bucket(record) {
        true => OutputDestination::S3 {
            bucket: bucket.clone(),
            key: format!("{folder}work"),
        },
        false => OutputDestination::RunArea {
            prefix: work_prefix(record, &request.name),
        },
    };
    // A child on another node writes its outputs there first, outside the paths a restricted
    // credential may write, so a restricted run's child runs on the run's node.
    let pinned = record.path_restrictions.is_some() && !record.local_only;
    Ok(ExecutionSpec {
        group_id: record.group_id,
        name: Some(request.name.clone()),
        description: Some(format!(
            "step {} of workflow run {}",
            request.step_id, record.run_id
        )),
        tags,
        image,
        entrypoint: Some(vec!["/bin/sh".to_owned(), script]),
        command: Vec::new(),
        workdir: Some(folders.work.clone()),
        env: BTreeMap::new(),
        resources: ComputeResources {
            cpu_cores,
            ram_bytes,
            disk_bytes: resources.disk_bytes,
            max_walltime_ms: walltime_ms,
            preemptible: false,
            gpus: (resources.gpus > 0).then_some(resources.gpus),
        },
        executor_constraint: None,
        backend: None,
        inputs,
        // The control files go to the run's node, which reads them; the work folder of an open,
        // unrestricted run stays in the run area of the task's node. Secret-bearing attempts omit
        // stdout/stderr control files so leaked credentials never reach durable object storage.
        file_outputs: {
            let mut outputs = match request.secret_placeholders.is_empty() {
                true => vec![folder_output(
                    control,
                    OutputDestination::S3 {
                        bucket,
                        key: format!("{folder}control"),
                    },
                )],
                false => {
                    let mut files: Vec<OutputSelection> = ["exit", "start", "end", "manifest"]
                        .into_iter()
                        .map(|name| OutputSelection {
                            container_path: format!("{control}/{name}"),
                            path_prefix: None,
                            destination_node_id: None,
                            destination: OutputDestination::S3 {
                                bucket: bucket.clone(),
                                key: format!("{folder}control/{name}"),
                            },
                            name: None,
                            description: None,
                        })
                        .collect();
                    let mut usage = folder_output(
                        control,
                        OutputDestination::S3 {
                            bucket: bucket.clone(),
                            key: format!("{folder}control"),
                        },
                    );
                    // A pattern may match nothing: the wrapper cannot always write this file.
                    usage.container_path = format!("{control}/usage*");
                    files.push(usage);
                    files.push(folder_output(
                        &format!("{control}/root"),
                        OutputDestination::S3 {
                            bucket,
                            key: format!("{folder}control/root"),
                        },
                    ));
                    files
                }
            };
            outputs.push(folder_output(&folders.work, work));
            outputs
        },
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        target_node_id: pinned.then_some(record.node_id),
        table_job: None,
    })
}

/// Extracts a pinned `<algorithm>:<hex>` manifest digest from an image reference.
pub(crate) fn image_digest(image: &str) -> Option<String> {
    let (_, digest) = image.rsplit_once('@')?;
    let (algorithm, hex) = digest.split_once(':')?;
    let valid_algorithm = !algorithm.is_empty()
        && algorithm
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"+._-".contains(&byte));
    let valid_hex = !hex.is_empty() && hex.bytes().all(|byte| byte.is_ascii_hexdigit());
    (valid_algorithm && valid_hex).then(|| digest.to_owned())
}

/// What the run records for a task at each turn of its attempt.
pub(crate) fn task_record(
    record: &WorkflowRunRecord,
    request: &StartTask,
    task_key: &str,
    state: RunState,
) -> WorkflowTaskRecord {
    let image = task_image(request);
    let image_digest = image.as_deref().and_then(image_digest);
    let command = task_command(request);
    let inputs = (request.direct_inputs.iter())
        .map(|direct| {
            let target = resolve(record, &direct.address).ok();
            RunFile {
                name: direct.path.clone(),
                bucket: target.as_ref().map(|target| target.bucket.clone()),
                key: target.as_ref().map(|target| target.key.clone()),
                version_id: (target.as_ref().and_then(|target| target.version))
                    .map(|version| version.to_string()),
                node_id: target.and_then(|target| target.node),
                size: Some(direct.size),
                digest: Some(direct.digest.clone()),
            }
        })
        .collect();
    WorkflowTaskRecord {
        run_id: record.run_id,
        task_id: task_number(request),
        task_key: format!("{task_key}/{}", request.name),
        step: request.step_id.clone(),
        name: request.name.clone(),
        state,
        attempt: request.attempt,
        index: None,
        child_job_id: None,
        node_id: None,
        mode: None,
        cached: false,
        cache_key: Some(task_key.to_owned()),
        deterministic: Some(deterministic(request)),
        staged_bytes: None,
        cpu_seconds: None,
        max_rss_bytes: None,
        started_at_ms: None,
        finished_at_ms: None,
        exit_code: None,
        error: None,
        command,
        image,
        image_digest,
        inputs,
        outputs: Vec::new(),
        stdout_tail: Vec::new(),
        stderr_tail: Vec::new(),
    }
}

fn input(path: String, source: InputSource) -> InputSelection {
    InputSelection {
        source,
        source_node_id: None,
        dest_key: path.clone(),
        mode: InputMode::Snapshot,
        container_path: Some(path),
        name: None,
        description: None,
    }
}

fn shell_quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}

/// The tags that pin a task to a site or a node: the task's own, else its step's, else the
/// run's. They are required labels, so a named site or node never falls back to another.
fn placement_tags(record: &WorkflowRunRecord, request: &StartTask) -> Vec<(String, String)> {
    let settings = request.step_settings.as_ref();
    site_tags(
        request.site.clone(),
        settings,
        record.placement_site.clone(),
    )
}

fn cap_limit<T: Copy + Ord + std::fmt::Display>(
    label: &str,
    asked: Option<T>,
    limit: Option<T>,
) -> Result<Option<T>, ContractError> {
    match (asked, limit) {
        (Some(asked), Some(limit)) if asked > limit => Err(ContractError::Denied {
            message: format!("task requests {asked} {label}, exceeding the run limit of {limit}"),
        }),
        (None, Some(limit)) => Ok(Some(limit)),
        (asked, _) => Ok(asked),
    }
}

fn folder_output(folder: &str, destination: OutputDestination) -> OutputSelection {
    let folder = folder.trim_end_matches('/');
    OutputSelection {
        container_path: format!("{folder}/**"),
        path_prefix: Some(folder.to_owned()),
        destination_node_id: None,
        destination,
        name: None,
        description: None,
    }
}

fn container_path(work: &str, path: &str) -> String {
    match path.starts_with('/') {
        true => path.to_owned(),
        false => format!("{}/{path}", work.trim_end_matches('/')),
    }
}

/// Resolves the container image reference named by the task.
fn task_image(request: &StartTask) -> Option<String> {
    request.image.clone().or_else(|| {
        request
            .spec_json
            .get("image")
            .and_then(|image| image.get("reference"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
    })
}

const WDL_WORK: &str = "/@uwe@/";
const WDL_HERE: &str =
    "case $PWD in *[![:alnum:]._/+@%:=,-]*) uwe_here=;; *) uwe_here=$PWD/;; esac\n";
const WDL_WORDS: &str =
    "uwe_words=()\nfor uwe_word; do uwe_words+=(\"${uwe_word//\\/@uwe@\\//$uwe_here}\"); done\n";
const WDL_EXEC: &str = "exec \"${uwe_words[@]}\"\n";
const WDL_SET: &str = "set -- \"${uwe_words[@]}\"\n";
const WDL_SED_END: &str = "printf '%s' \"$PWD\" > .wdl/folder\n";

/// Extracts secret-free command arguments from `spec_json`, replacing placeholders and uwe's
/// internal `/@uwe@/` work marker with the task's real work folder.
fn task_command(request: &StartTask) -> Vec<String> {
    let args = (request.spec_json.get("arguments"))
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .map(|arg| {
            let mut clean = arg.to_owned();
            for secret in &request.secret_placeholders {
                if !secret.placeholder.is_empty() && clean.contains(&secret.placeholder) {
                    clean = clean.replace(&secret.placeholder, "[REDACTED]");
                }
            }
            clean
        })
        .collect();
    clean_command(args, &request.folders.work)
}

/// Strips uwe's WDL `/@uwe@/` rewrite wrappers and substitutes the real work folder path.
fn clean_command(mut args: Vec<String>, work: &str) -> Vec<String> {
    let base = work.trim_end_matches('/');
    let prefix = match base.is_empty() {
        true => String::new(),
        false => format!("{base}/"),
    };
    let replace = |arg: String| arg.replace(WDL_WORK, &prefix);
    if let [shell, flag, script, rest @ ..] = args.as_slice()
        && (shell.as_str(), flag.as_str()) == ("bash", "-c")
        && let Some(after_here) = script.strip_prefix(WDL_HERE)
    {
        if let Some(after_words) = after_here.strip_prefix(WDL_WORDS) {
            if after_words == WDL_EXEC && rest.first().map(String::as_str) == Some("uwe") {
                return rest[1..].iter().cloned().map(replace).collect();
            }
            if let Some(body) = after_words.strip_prefix(WDL_SET) {
                args[2] = body.to_owned();
                return args.into_iter().map(replace).collect();
            }
        }
        if after_here.contains("sed \"s|/@uwe@/|$uwe_here|g\"")
            && rest.first().map(String::as_str) == Some("uwe")
            && let Some((_, runner)) = after_here.split_once(WDL_SED_END)
        {
            return vec!["bash".into(), "-c".into(), replace(runner.to_owned())];
        }
    }
    args.into_iter().map(replace).collect()
}
