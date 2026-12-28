//! Copies a run and its log pages onto group record holders so an owner or realm admin can
//! resume an unreachable run on a surviving node; nothing takes over automatically.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod resend;
mod send;
mod serve;
mod store;
mod write;

#[cfg(test)]
mod tests;

pub(super) use resend::ResendOwedOperation;
pub use send::{ReplicateLogOperation, SendReport};
pub use serve::ServeRunOperation;
pub use store::StoreReplicaOperation;
pub use write::WriteReplicaOperation;

use std::collections::BTreeSet;

use aruna_core::document::DocumentTarget;
use aruna_core::id::NodeId;
use aruna_core::metadata::protocol::{MetadataTransportMessage, encode_message, message_size};
use aruna_core::placement::resolver::PlacementResolutionContext;
use aruna_core::placement::{PlacementResolveError, plan_target_placement};
use aruna_core::structs::execution::workflow::{ToolRecord, tool_key};
use aruna_core::structs::execution::workflow_run::{
    ChunkKind, ReplicatedChunk, ReplicatedWorkflow, WorkflowRunRecord, chunk_key, stage_prefix,
    transfer_prefix,
};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::types::{GroupId, Key};
use aruna_workflow_contract::preflight::NodeKind;
use byteview::ByteView;
use ulid::Ulid;

use crate::workflows::{CatalogError, GraphView};

/// Encoded store request size target, well inside one 16 MiB metadata frame.
pub(super) const BATCH_BYTES: usize = 8 << 20;
/// Maximum chunk count allowed for one replicated source or tool blob.
pub(super) const MAX_CHUNKS: u32 = 64;
/// Age after which an unfinished staged transfer from a peer is reclaimed.
pub(super) const STALE_STAGE_MS: u64 = 5 * 60 * 1000;
/// Non-expired prior transfers retained per `(run_id, peer)` before evicting oldest.
pub(super) const MAX_PRIOR_TRANSFERS: usize = 1;
/// Rows scanned per page when reclaiming staged replica rows.
pub(super) const CLEANUP_ROWS: usize = 256;

/// What a replica of an active run shows on a node that is not its coordinator, while that
/// coordinator sends no fresh heartbeat.
pub const UNREACHABLE: &str = "coordinator node unreachable";

/// The holders of `group_id`'s records other than `local`, in placement order.
pub fn record_holders(
    config: &RealmConfigDocument,
    group_id: GroupId,
    local: NodeId,
) -> Vec<NodeId> {
    placed_holders(config, group_id, local).unwrap_or_default()
}

/// Like [`record_holders`], but a placement that does not resolve yet is an error, never an
/// empty list of holders.
pub(super) fn placed_holders(
    config: &RealmConfigDocument,
    group_id: GroupId,
    local: NodeId,
) -> Result<Vec<NodeId>, PlacementResolveError> {
    let target = DocumentTarget::Group { group_id };
    let context = PlacementResolutionContext {
        group_id: Some(group_id),
        metadata_path: None,
    };
    let plan = plan_target_placement(config, &target, context)?;
    let holders = plan.map(|plan| plan.holders).unwrap_or_default();
    Ok(holders.into_iter().filter(|node| *node != local).collect())
}

/// The note a run gets on `local` when another node coordinates it, it has not ended and its
/// coordinator is not among the `heard` nodes with a fresh heartbeat (`None` while not yet known):
/// this node holds only a copy, which its owner or a realm admin may resume here.
pub fn replica_note(
    record: &WorkflowRunRecord,
    local: NodeId,
    heard: Option<&BTreeSet<NodeId>>,
) -> Option<&'static str> {
    let silent = heard.is_some_and(|heard| !heard.contains(&record.node_id));
    let away = record.node_id != local && silent;
    (away && record.state.is_active()).then_some(UNREACHABLE)
}

pub(super) fn chunk_target(kind: &ChunkKind) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    match kind {
        ChunkKind::Source => {
            hasher.update(b"source");
        }
        ChunkKind::Tool(id, version) => {
            hasher.update(b"tool\0");
            hasher.update(id.as_bytes());
            hasher.update(b"\0");
            hasher.update(version.as_bytes());
        }
        ChunkKind::Page(number) => {
            hasher.update(b"page\0");
            hasher.update(&number.to_be_bytes());
        }
        ChunkKind::Run => {
            hasher.update(b"run");
        }
        ChunkKind::Workflow => {
            hasher.update(b"workflow");
        }
        ChunkKind::Version => {
            hasher.update(b"version");
        }
    }
    *hasher.finalize().as_bytes()
}

pub(super) fn stage_meta_key(run_id: Ulid, peer: NodeId, transfer: u64) -> Key {
    let mut key = transfer_prefix(run_id, peer, transfer).to_vec();
    key.push(b'm');
    Key::from(key)
}

pub(super) fn staged_key(run_id: Ulid, peer: NodeId, transfer: u64, kind: ChunkKind) -> Key {
    chunk_key(run_id, peer, transfer, chunk_target(&kind), u32::MAX)
}

pub(super) fn staged_tools_key(run_id: Ulid, peer: NodeId, transfer: u64) -> Key {
    let mut key = transfer_prefix(run_id, peer, transfer).to_vec();
    key.push(b't');
    Key::from(key)
}

pub(super) fn parse_stage_key(run_id: Ulid, peer: NodeId, key: &[u8]) -> Option<(u64, u8)> {
    let prefix = stage_prefix(run_id, peer);
    if key.len() < 58 || !key.starts_with(prefix.as_ref()) {
        return None;
    }
    let transfer = u64::from_be_bytes(key[49..57].try_into().ok()?);
    Some((transfer, key[57]))
}

pub(super) fn stub_run(run: &WorkflowRunRecord) -> WorkflowRunRecord {
    WorkflowRunRecord {
        run_id: run.run_id,
        realm_id: run.realm_id,
        group_id: run.group_id,
        workflow_id: run.workflow_id,
        workflow_name: String::new(),
        version: run.version,
        lineage: run.lineage,
        state: run.state,
        node_id: run.node_id,
        created_by: run.created_by,
        created_at_ms: run.created_at_ms,
        started_at_ms: run.started_at_ms,
        finished_at_ms: run.finished_at_ms,
        error: None,
        values_json: String::new(),
        inputs_json: None,
        output: None,
        outputs: Vec::new(),
        provenance_crate: run.provenance_crate,
        provenance_document_id: run.provenance_document_id,
        provenance_status: None,
        last_event_seq: run.last_event_seq,
        local_only: run.local_only,
        origin: None,
        parent_job_id: run.parent_job_id,
        claim_token_digest: None,
        attempts: run.attempts,
        steps: Vec::new(),
        resumes_run_id: run.resumes_run_id,
        repeats_run_id: run.repeats_run_id,
        cache_scope: run.cache_scope,
        placement_site: None,
        protected: run.protected,
        secrets: Default::default(),
        path_restrictions: None,
        captured_remote: Vec::new(),
        directory_pins: Vec::new(),
        directory_roots: Vec::new(),
        used_tools: Vec::new(),
        limits: run.limits,
        automation: run.automation.clone(),
        applet: run.applet.clone(),
        session: None,
        storage_rules: run.storage_rules.clone(),
        task_bucket: None,
    }
}

pub(super) fn chunk_blob(
    data: &[u8],
    kind: ChunkKind,
    chunk_size: usize,
) -> Result<Vec<ReplicatedChunk>, CatalogError> {
    let step = chunk_size.max(1);
    let parts: Vec<&[u8]> = data.chunks(step).collect();
    let total = u32::try_from(parts.len())
        .map_err(|_| CatalogError::Storage("replicated payload exceeds chunk count".into()))?;
    if total > MAX_CHUNKS {
        return Err(CatalogError::Storage(
            "replicated payload exceeds maximum chunk count".into(),
        ));
    }
    Ok(parts
        .into_iter()
        .enumerate()
        .map(|(index, slice)| ReplicatedChunk {
            kind: kind.clone(),
            index: index as u32,
            total,
            data: slice.to_vec(),
        })
        .collect())
}

pub(super) fn push_chunks(
    frames: &mut Vec<Vec<u8>>,
    envelope: &WorkflowRunRecord,
    start_page: u32,
    kind: ChunkKind,
    data: &[u8],
    (chunk_size, limit, stub, transfer): (usize, usize, bool, u64),
) -> Result<(), CatalogError> {
    for chunk in chunk_blob(data, kind, chunk_size)? {
        let part = ReplicatedWorkflow {
            chunks: vec![chunk],
            more: true,
            stub_run: stub,
            transfer_id: transfer,
            ..ReplicatedWorkflow::default()
        };
        frames.push(pack_frame(
            envelope,
            start_page,
            Vec::new(),
            Some(part),
            limit,
        )?);
    }
    Ok(())
}

pub(super) fn measure_frame(
    run: &WorkflowRunRecord,
    first_page: u32,
    pages: &[Vec<u8>],
    workflow: Option<&ReplicatedWorkflow>,
) -> Result<usize, CatalogError> {
    let message = MetadataTransportMessage::StoreRunLog {
        run: Box::new(run.clone()),
        first_page,
        pages: pages.to_vec(),
        workflow: workflow.cloned(),
    };
    message_size(&message).map_err(|error| CatalogError::Storage(error.to_string()))
}

pub(super) fn pack_frame(
    run: &WorkflowRunRecord,
    first_page: u32,
    pages: Vec<Vec<u8>>,
    workflow: Option<ReplicatedWorkflow>,
    limit: usize,
) -> Result<Vec<u8>, CatalogError> {
    let message = MetadataTransportMessage::StoreRunLog {
        run: Box::new(run.clone()),
        first_page,
        pages,
        workflow,
    };
    let bytes =
        encode_message(&message).map_err(|error| CatalogError::Storage(error.to_string()))?;
    if bytes.len() > limit {
        return Err(CatalogError::Storage(
            "replicated workflow frame exceeds batch bound".into(),
        ));
    }
    Ok(bytes)
}

pub(super) fn keep_stored(stored: &WorkflowRunRecord, incoming: &WorkflowRunRecord) -> bool {
    if stored.state.is_terminal() != incoming.state.is_terminal() {
        return stored.state.is_terminal();
    }
    (stored.attempts, stored.last_event_seq) > (incoming.attempts, incoming.last_event_seq)
}

pub(super) fn tool_update(
    existing: Option<&[u8]>,
    incoming: &[u8],
    group: GroupId,
) -> Result<Option<(Key, ByteView)>, CatalogError> {
    let tool = ToolRecord::from_bytes(incoming).map_err(|_| CatalogError::Forbidden)?;
    if tool.group_id != group {
        return Err(CatalogError::Forbidden);
    }
    if let Some(old_bytes) = existing
        && let Ok(old) = ToolRecord::from_bytes(old_bytes)
    {
        if tool.created_at_ms < old.created_at_ms {
            return Ok(None);
        }
        if tool.created_at_ms == old.created_at_ms && incoming <= old_bytes {
            return Ok(None);
        }
    }
    let key = tool_key(&tool.tool_id, &tool.version, tool.group_id);
    Ok(Some((key, ByteView::from(incoming.to_vec()))))
}

/// Selects the group tools a composed workflow uses from the coordinator's resolved tool list or
/// parsed step graph, following `ToolLibrary::get` (exact version, else last in scan order).
pub(super) fn used_tools(
    run_tools: &[(String, String)],
    graph_json: Option<&str>,
    tools: Vec<ToolRecord>,
) -> Vec<ToolRecord> {
    let mut wanted: BTreeSet<(String, String)> = run_tools.iter().cloned().collect();
    if wanted.is_empty()
        && let Some(view) = graph_json.and_then(|json| serde_json::from_str::<GraphView>(json).ok())
    {
        for node in view
            .graph
            .nodes
            .into_iter()
            .filter(|n| n.kind == NodeKind::Step)
        {
            let Some(id) = node.tool else {
                continue;
            };
            match node.version {
                Some(version) => {
                    wanted.insert((id, version));
                }
                None => {
                    if let Some(last) = tools.iter().rfind(|tool| tool.tool_id == id) {
                        wanted.insert((id, last.version.clone()));
                    }
                }
            }
        }
    }
    if wanted.is_empty() {
        return tools;
    }
    tools
        .into_iter()
        .filter(|tool| wanted.contains(&(tool.tool_id.clone(), tool.version.clone())))
        .collect()
}
