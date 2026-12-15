//! Projects job records and family reports onto TES task documents and their views.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::structs::execution::job::family::{PhysicalExecutionResult, ResultMessage};
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{JobRecord, JobResultPayload};
use aruna_ops_work::jobs::lifecycle::report::FamilyReport;

use super::{
    ID_TAG_KEY, KIND_TAG_KEY, NODE_TAG_KEY, STATE_TAG_KEY, TRANSFER_TAG_KEY, TesError,
    WAITING_TAG_KEY,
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
            outputs: if report.job.state == JobState::Succeeded {
                report.outputs.clone()
            } else {
                Vec::new()
            },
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
