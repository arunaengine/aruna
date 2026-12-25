//! Projects job records and family reports onto TES task documents and their views.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::structs::execution::job::family::{PhysicalExecutionResult, ResultMessage};
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::input::{
    ExecutionSpec, InputSelection, InputSource, JobPayload, OutputDestination,
};
use aruna_core::structs::execution::job::local::{JobErrorKind, JobRecord, JobResultPayload};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_ops_work::jobs::lifecycle::report::FamilyReport;
use ulid::Ulid;

use super::wire::{
    TesExecutor, TesExecutorLog, TesFileLog, TesFileType, TesInput, TesOutput, TesResources,
    TesState, TesTask, TesTaskLog,
};
use super::{
    BACKEND_TAG_KEY, EXECUTOR_TAG_KEY, GROUP_TAG_KEY, ID_TAG_KEY, KIND_TAG_KEY, NODE_TAG_KEY,
    STATE_TAG_KEY, TRANSFER_TAG_KEY, TesError, WAITING_TAG_KEY,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TesView {
    Minimal,
    Basic,
    Full,
}

impl TesView {
    pub(super) fn parse(view: Option<&str>) -> Result<Self, TesError> {
        match view.unwrap_or("MINIMAL") {
            "MINIMAL" => Ok(Self::Minimal),
            "BASIC" => Ok(Self::Basic),
            "FULL" => Ok(Self::Full),
            other => Err(TesError::bad_request(format!("unknown view `{other}`"))),
        }
    }
}

/// Details a TES tag exposes at read time. They come from the same family and
/// plan `GET /jobs/{id}` reports and are never kept on the task.
#[derive(Debug, Default)]
pub(super) struct TaskDetails {
    pub(super) logical_state: Option<String>,
    pub(super) executor_kind: Option<String>,
    pub(super) transfer_bytes: Option<u64>,
    pub(super) node_id: Option<aruna_core::id::NodeId>,
}

impl TaskDetails {
    pub(super) fn from_report(report: &FamilyReport) -> Self {
        // Only a plan that selected a target is a placement; without one the
        // transfer estimate names nothing.
        let placed = report.plan.as_ref().filter(|plan| plan.target.is_some());
        Self {
            logical_state: Some(report.state.name().to_string()),
            executor_kind: placed
                .and_then(|plan| plan.target.as_ref())
                .map(|target| target.executor_kind.clone()),
            transfer_bytes: placed.map(|plan| plan.estimated_transfer_bytes),
            node_id: placed
                .and_then(|plan| plan.target.as_ref())
                .map(|target| target.node_id),
        }
    }

    pub(super) fn stamp(&self, record: &JobRecord, tags: &mut BTreeMap<String, String>) {
        tags.insert(ID_TAG_KEY.to_string(), record.job_id.to_string());
        let node = self.node_id.unwrap_or(record.owner_node_id);
        tags.insert(NODE_TAG_KEY.to_string(), node.to_string());
        if record.state == JobState::AwaitingKey {
            tags.insert(WAITING_TAG_KEY.to_string(), "bucket_key".to_string());
        }
        if let Some(state) = &self.logical_state {
            tags.insert(STATE_TAG_KEY.to_string(), state.clone());
        }
        if let Some(kind) = &self.executor_kind {
            tags.insert(KIND_TAG_KEY.to_string(), kind.clone());
        }
        if let Some(bytes) = self.transfer_bytes {
            tags.insert(TRANSFER_TAG_KEY.to_string(), bytes.to_string());
        }
    }
}

/// Reduces a family to the local row used by every TES projection.
/// Only canonical success supplies exact output versions, excluding later unrelated writes.
pub(super) fn family_record(report: &FamilyReport) -> JobRecord {
    let mut record = JobRecord::new(
        report.job.job_id,
        JobPayload::Execution(report.spec.payload.clone()),
        report.spec.created_by,
        report.spec.origin_node_id,
        report.spec.created_at_ms,
        report.job.updated_at_ms,
        None,
    );
    record.state = report.job.state;
    record.attempts = report.job.attempts;
    record.cancel_requested = report.cancel_requested;
    record.workspace_mode = report.job.workspace_mode;
    record.workspace_bucket = report.job.workspace_bucket.clone();
    record.retention_ms = report.spec.retention_ms;
    // The versions read at accept, so every input projects as its exact ARN.
    record.captured_inputs = report.spec.captured_inputs.clone();
    record.started_at_ms = report.started_at_ms;
    record.finished_at_ms = report.job.finished_at_ms;
    record.last_error = report.job.last_error.clone();
    record.result = matches!(report.job.state, JobState::Succeeded | JobState::Failed).then(|| {
        JobResultPayload::Execution {
            exit_code: report
                .canonical_result
                .as_ref()
                .and_then(|result| result.exit_code),
            workspace_bucket: report.job.workspace_bucket.clone(),
            outputs: report.outputs.clone(),
            stdout: result_tail(report, |result| result.stdout.as_ref()),
            stderr: result_tail(report, |result| result.stderr.as_ref()),
            output_digest: report
                .canonical_result
                .as_ref()
                .and_then(|result| result.output_digest),
        }
    });
    record
}

/// One bounded log tail of the canonical result. A missing tail reads as an
/// empty stream, which is what a run with no output produced anyway.
fn result_tail(
    report: &FamilyReport,
    pick: impl Fn(&PhysicalExecutionResult) -> Option<&ResultMessage>,
) -> String {
    report
        .canonical_result
        .as_ref()
        .and_then(pick)
        .map(|tail| tail.as_str().to_string())
        .unwrap_or_default()
}

pub(super) fn project_task(
    record: &JobRecord,
    details: &TaskDetails,
    view: TesView,
    (base_url, realm_id): (&str, RealmId),
) -> TesTask {
    let id = record.job_id.to_string();
    let state = tes_state(record);
    if view == TesView::Minimal {
        return TesTask {
            id: Some(id),
            state: Some(state),
            ..Default::default()
        };
    }

    let JobPayload::Execution(spec) = &record.payload else {
        // Never reached for a TES task id, but keep the projection total.
        return TesTask {
            id: Some(id),
            state: Some(state),
            ..Default::default()
        };
    };

    // Docker runs entrypoint + command together; project the full argv.
    let command = match &spec.entrypoint {
        Some(entrypoint) => entrypoint.iter().chain(&spec.command).cloned().collect(),
        None => spec.command.clone(),
    };
    let executors = vec![TesExecutor {
        image: spec.image.clone(),
        command,
        workdir: spec.workdir.clone(),
        env: spec.env.clone(),
        ..Default::default()
    }];

    let inputs = spec
        .inputs
        .iter()
        .filter_map(|input| {
            let container_path = input.container_path.as_ref()?;
            let url = input_url(record, input, realm_id);
            // A folder names a prefix; one captured version is a file, whatever its key is.
            let folder = input.dest_key.ends_with('/') && url.starts_with("s3://");
            Some(TesInput {
                name: input.name.clone(),
                description: input.description.clone(),
                url: Some(url),
                path: container_path.clone(),
                kind: match folder {
                    true => TesFileType::Directory,
                    false => TesFileType::File,
                },
                ..Default::default()
            })
        })
        .collect();

    let outputs = spec
        .file_outputs
        .iter()
        .map(|output| {
            let url = match &output.destination {
                OutputDestination::S3 { bucket, key } => format!("s3://{bucket}/{key}"),
                OutputDestination::RunArea { prefix } => format!("run-area://{prefix}"),
            };
            TesOutput {
                name: output.name.clone(),
                description: output.description.clone(),
                url: Some(url),
                path: output.container_path.clone(),
                path_prefix: output.path_prefix.clone(),
                kind: TesFileType::File,
            }
        })
        .collect();

    let resources = Some(TesResources {
        cpu_cores: spec.resources.cpu_cores,
        ram_gb: spec
            .resources
            .ram_bytes
            .map(|bytes| bytes as f64 / 1_000_000_000.0),
        disk_gb: spec
            .resources
            .disk_bytes
            .map(|bytes| bytes as f64 / 1_000_000_000.0),
        preemptible: Some(spec.resources.preemptible),
        ..Default::default()
    });

    let mut tags = project_tags(spec);
    details.stamp(record, &mut tags);

    let mut log = build_task_log(record, base_url);
    if view == TesView::Basic {
        log.system_logs.clear();
        for executor in &mut log.logs {
            executor.stdout = None;
            executor.stderr = None;
        }
    }

    TesTask {
        id: Some(id),
        state: Some(state),
        name: spec.name.clone(),
        description: spec.description.clone(),
        executors,
        inputs,
        outputs,
        resources,
        tags,
        logs: vec![log],
        creation_time: Some(rfc3339(record.created_at_ms)),
        ..Default::default()
    }
}

/// Map an internal job state onto its TES external state. `Failed` splits on evidence: a
/// non-zero exit, or a permanent error without an exit code, is an executor error; all else is
/// a system error, post-processing included. `Indeterminate` maps to TES `UNKNOWN`.
pub(super) fn tes_state(record: &JobRecord) -> TesState {
    if record.cancel_requested && !record.state.is_terminal() {
        return TesState::Canceling;
    }
    match record.state {
        JobState::Queued | JobState::Claimed => TesState::Queued,
        JobState::Preparing | JobState::Ready => TesState::Initializing,
        JobState::Running => TesState::Running,
        JobState::Cancelling => TesState::Canceling,
        JobState::AwaitingKey => TesState::Paused,
        JobState::Indeterminate => TesState::Unknown,
        JobState::Succeeded => TesState::Complete,
        JobState::Failed => {
            let code = match &record.result {
                Some(JobResultPayload::Execution { exit_code, .. }) => *exit_code,
                _ => None,
            };
            let error = record.last_error.as_ref();
            let permanent = error.is_some_and(|error| error.kind == JobErrorKind::Permanent);
            match code {
                Some(code) if code != 0 => TesState::ExecutorError,
                None if permanent => TesState::ExecutorError,
                _ => TesState::SystemError,
            }
        }
        JobState::Cancelled => TesState::Canceled,
        JobState::NotRun => TesState::SystemError,
    }
}

/// An input as the versioned object ARN a submission accepts: its source at the node and
/// version the run captured, or else named; a plain `s3://` url only when it names neither.
/// So a saved or repeated task reads exactly the data this run read.
fn input_url(record: &JobRecord, input: &InputSelection, realm_id: RealmId) -> String {
    let InputSource::S3 {
        bucket,
        key,
        version_id,
    } = &input.source
    else {
        // Only plugin tasks carry inline bytes; they have no url to show.
        return String::new();
    };
    let captured =
        (record.captured_inputs.iter()).find(|captured| captured.destination_key == input.dest_key);
    let pinned = match captured {
        Some(captured) => Some((captured.source_node_id, captured.version_id)),
        None => (input.source_node_id).zip(
            version_id
                .as_deref()
                .and_then(|v| Ulid::from_string(v).ok()),
        ),
    };
    pinned
        .and_then(|(node_id, version)| {
            VersionedObjectArn::new(realm_id, node_id, bucket, key, version).ok()
        })
        .map_or_else(|| format!("s3://{bucket}/{key}"), |arn| arn.to_string())
}

pub(super) fn project_tags(spec: &ExecutionSpec) -> BTreeMap<String, String> {
    let mut tags = spec.tags.clone();
    tags.entry(GROUP_TAG_KEY.to_string())
        .or_insert_with(|| spec.group_id.to_string());
    if let Some(constraint) = &spec.executor_constraint {
        tags.entry(EXECUTOR_TAG_KEY.to_string())
            .or_insert_with(|| constraint.clone());
    }
    if let Some(backend) = &spec.backend {
        tags.entry(BACKEND_TAG_KEY.to_string())
            .or_insert_with(|| backend.clone());
    }
    tags
}

pub(super) fn build_task_log(record: &JobRecord, _base_url: &str) -> TesTaskLog {
    let start_time = record.started_at_ms.map(rfc3339);
    let mut executor_log = TesExecutorLog {
        start_time: start_time.clone(),
        end_time: record.finished_at_ms.map(rfc3339),
        ..Default::default()
    };
    let mut outputs = Vec::new();
    if let Some(JobResultPayload::Execution {
        exit_code,
        outputs: captured,
        stdout,
        stderr,
        ..
    }) = &record.result
    {
        executor_log.exit_code = *exit_code;
        executor_log.stdout = (!stdout.is_empty()).then(|| stdout.clone());
        executor_log.stderr = (!stderr.is_empty()).then(|| stderr.clone());
        outputs = captured
            .iter()
            .map(|output| TesFileLog {
                // Names the exact version, so the caller still retrieves this
                // output after a later write becomes the object's latest.
                url: format!(
                    "s3://{}/{}?versionId={}",
                    output.bucket, output.key, output.version_id
                ),
                path: if output.container_path.is_empty() {
                    output.key.clone()
                } else {
                    output.container_path.clone()
                },
                size_bytes: output.size.to_string(),
            })
            .collect();
    }
    let system_logs = record
        .last_error
        .as_ref()
        .map(|error| vec![error.message.clone()])
        .unwrap_or_default();

    // Executor logs are emitted only once the task is terminal; a running task
    // has no meaningful (and TES-required) exit_code yet.
    let logs = if record.state.is_terminal() {
        vec![executor_log]
    } else {
        Vec::new()
    };
    TesTaskLog {
        logs,
        start_time,
        end_time: record.finished_at_ms.map(rfc3339),
        outputs,
        system_logs,
    }
}

fn rfc3339(ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_default()
}
