//! The forms in which the last release with these steps stored what is stored differently today.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::compute::ExecutorCapability;
use aruna_core::compute::quota::{ComputeReservationSnapshot, DemandFamily};
use aruna_core::id::NodeId;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::workflow_run::*;
use aruna_core::structs::identity::auth::{PathRestriction, SessionRef};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::persistent_id::*;
use aruna_core::structs::storage::node_info::{AdvertisementEpoch, NodeUrls, NodeUtilization};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use ulid::Ulid;

pub(super) use crate::migrate::admin_events::{
    OldOutboxEvent as DocumentOutboxEvent, OldOutboxRecord as DocumentOutboxRecord,
};

/// One workflow run of a group on this node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowRunRecord {
    pub run_id: Ulid,
    /// The realm the run was admitted in, which its permission checks name.
    pub realm_id: RealmId,
    pub group_id: GroupId,
    pub workflow_id: Ulid,
    pub workflow_name: String,
    pub version: u32,
    /// The first run of the lineage this run belongs to; a new lineage starts with the run.
    pub lineage: Ulid,
    pub state: RunState,
    pub node_id: NodeId,
    pub created_by: UserId,
    pub created_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    pub error: Option<String>,
    pub values_json: String,
    /// The pinned inputs of the request, as JSON text.
    pub inputs_json: Option<String>,
    pub output: Option<RunOutput>,
    /// The files the run delivered to its output.
    pub outputs: Vec<RunFile>,
    pub provenance_crate: bool,
    pub provenance_document_id: Option<Ulid>,
    pub provenance_status: Option<String>,
    /// The sequence of the newest event row; event sequences start at 1.
    pub last_event_seq: u64,
    pub local_only: bool,
    pub origin: Option<RunOrigin>,
    pub parent_job_id: Option<JobId>,
    pub claim_token_digest: Option<String>,
    /// Coordinator attempts started so far.
    pub attempts: u32,
    /// The task counts of each step, in the order the steps first appeared.
    pub steps: Vec<StepRecord>,
    /// The run this run resumes; finished tasks of its lineage are not run again.
    pub resumes_run_id: Option<Ulid>,
    /// The run this run repeats from the same sources, values and images.
    pub repeats_run_id: Option<Ulid>,
    pub cache_scope: CacheScope,
    /// The site the request placed the run's tasks at; a task names no other site.
    #[serde(default)]
    pub placement_site: Option<String>,
    /// An input or the output bucket encrypts: the run reuses no other run's tasks, keeps its task
    /// files in the output bucket and publishes no group document of its crate.
    #[serde(default)]
    pub protected: bool,
    /// When the run first turned running.
    #[serde(default)]
    pub started_at_ms: Option<u64>,
    /// Vault secret bindings of the run, by workflow secret name; carries only references.
    #[serde(default)]
    pub secrets: BTreeMap<String, WorkflowSecretBinding>,
    /// Caller path restrictions captured at admission and enforced throughout execution.
    #[serde(default)]
    pub path_restrictions: Option<Vec<PathRestriction>>,
    /// Remote pinned inputs resolved and granted at admission for reuse by child tasks.
    #[serde(default)]
    pub captured_remote: Vec<PrecapturedInput>,
    /// Versioned file entries captured from directory-valued parameters for cross-node resume.
    #[serde(default)]
    pub directory_pins: Vec<DirectoryPin>,
    /// Admitted directory prefixes (including empty directories) captured at run start.
    #[serde(default)]
    pub directory_roots: Vec<DirectoryRoot>,
    /// Resolved `(tool_id, version)` pairs a composed workflow lowered against for this run.
    #[serde(default)]
    pub used_tools: Vec<(String, String)>,
    /// Compute and concurrency caps captured at admission from an applet or automation.
    #[serde(default)]
    pub limits: Option<RunLimits>,
    /// Automation firing that started this workflow run, when triggered automatically.
    #[serde(default)]
    pub automation: Option<AutomationOrigin>,
    /// Direct applet start origin, when started by a visitor through an applet.
    #[serde(default)]
    pub applet: Option<AppletOrigin>,
    /// The session of the caller that started the run, only its id and kind: the run reads,
    /// writes and submits its tasks with it, as its creator did at the start.
    #[serde(default)]
    pub session: Option<SessionRef>,
}

/// What a node tells the others about itself.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct NodeInfoDocument {
    pub node_id: NodeId,
    pub executors: Vec<ExecutorCapability>,
    pub labels: BTreeMap<String, String>,
    pub urls: NodeUrls,
    pub utilization: NodeUtilization,
    pub updated_at_ms: u64,
    pub epoch: AdvertisementEpoch,
    pub compute_draining: bool,
    pub leaving: bool,
    pub demand: ComputeDemandSnapshot,
    pub reservation: ComputeReservationSnapshot,
}

/// The open jobs of groups that a node observes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeDemandSnapshot {
    pub epoch: AdvertisementEpoch,
    pub groups: Vec<DemandGroup>,
    pub truncated: bool,
}

/// The open jobs of one group. Today it sums up those that it does not name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DemandGroup {
    pub group_id: GroupId,
    pub families: Vec<DemandFamily>,
    pub truncated: bool,
}

/// Previous shape of `PersistentIdMapping`, before the secondary identifiers.
#[derive(Serialize, Deserialize)]
pub struct LegacyMapping {
    pub pid: String,
    pub target: Ulid,
    pub kind: PersistentIdKind,
    pub provider: PersistentIdProvider,
    pub status: PersistentIdStatus,
    pub requested_at_ms: Option<u64>,
    pub requested_by: Option<UserId>,
    pub job_id: Option<JobId>,
    pub public: Option<bool>,
    pub permission_path: Option<String>,
    pub minted_at_ms: Option<u64>,
    pub minted_by: Option<UserId>,
    pub failure: Option<PersistentIdFailure>,
    pub withdrawn_at_ms: Option<u64>,
    pub withdrawn_by: Option<UserId>,
    pub withdrawal_reason: Option<String>,
    pub revision: PersistentIdRevision,
}

impl From<LegacyMapping> for PersistentIdMapping {
    fn from(legacy: LegacyMapping) -> Self {
        Self {
            pid: legacy.pid,
            target: legacy.target,
            kind: legacy.kind,
            provider: legacy.provider,
            status: legacy.status,
            requested_at_ms: legacy.requested_at_ms,
            requested_by: legacy.requested_by,
            job_id: legacy.job_id,
            public: legacy.public,
            permission_path: legacy.permission_path,
            minted_at_ms: legacy.minted_at_ms,
            minted_by: legacy.minted_by,
            failure: legacy.failure,
            withdrawn_at_ms: legacy.withdrawn_at_ms,
            withdrawn_by: legacy.withdrawn_by,
            withdrawal_reason: legacy.withdrawal_reason,
            revision: legacy.revision,
            secondary_identifiers: BTreeSet::new(),
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use aruna_core::document::DocumentTarget;
    use aruna_core::structs::placement::record::PlacementRef;

    pub(in crate::migrate::first) use crate::migrate::admin_events::OldAdminEvent as AdminDocumentEvent;

    /// A queued change as the old release wrote it.
    pub(in crate::migrate::first) fn new_identified_record(
        outbox_id: Ulid,
        node_id: NodeId,
        target: DocumentTarget,
        peers: Vec<NodeId>,
        event: DocumentOutboxEvent,
        placement: PlacementRef,
        allow_genesis: bool,
    ) -> DocumentOutboxRecord {
        DocumentOutboxRecord {
            outbox_id,
            node_id,
            target,
            peers,
            event,
            placement,
            generation: 0,
            updated_at: 1,
            allow_genesis,
            incarnation: None,
        }
    }
}
