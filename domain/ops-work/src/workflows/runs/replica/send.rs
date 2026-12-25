//! Sends workflow run records, workflow metadata and log pages to group record holders.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    WORKFLOW_KEYSPACE, WORKFLOW_SOURCE_KEYSPACE, WORKFLOW_VERSION_KEYSPACE,
};
use aruna_core::metadata::protocol::{
    METADATA_IO_TIMEOUT, MetadataReadError, MetadataTransportMessage, peer_call, peer_reply,
};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::workflow::{
    StoredWorkflowLanguage, ToolRecord, WorkflowRecord, WorkflowVersionRecord, WorkflowVisibility,
    version_key, workflow_key,
};
use aruna_core::structs::execution::workflow_run::{
    ChunkKind, ReplicatedWorkflow, WorkflowRunRecord, encode_page,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_workflow_contract::preflight::RunLogPage;
use tracing::warn;
use ulid::Ulid;

use super::super::log::{LoadLogOperation, pages_answer};
use super::super::{read_run, run_answer};
use super::{
    BATCH_BYTES, chunk_blob, measure_frame, pack_frame, placed_holders, push_chunks, stub_run,
    used_tools,
};
use crate::workflows::{CatalogError, ScanOperation, scan_answer};

/// What a send answers: the page the next pass starts from, the holders that missed a frame,
/// and those of them that gave no answer at all.
#[derive(Debug, Default, PartialEq)]
pub struct SendReport {
    pub next_page: u32,
    pub missed: BTreeSet<NodeId>,
    pub unreached: BTreeSet<NodeId>,
}

/// Sends the run and its log pages from `from_page` on to every holder of the run group's
/// records. A replacement holder that lacks earlier pages or workflow metadata receives a full
/// backfill from page 0. A placement that does not resolve yet is an error.
#[derive(Debug, PartialEq)]
pub struct ReplicateLogOperation {
    run_id: Ulid,
    local: (NodeId, RealmId),
    from_page: u32,
    peers: Option<BTreeSet<NodeId>>,
    run: Option<WorkflowRunRecord>,
    log_pages: Vec<RunLogPage>,
    /// The number of the first page in `log_pages`: a pass from a later page reads only its tail.
    first_page: u32,
    workflow: Option<ReplicatedWorkflow>,
    sends: Vec<(NodeId, Vec<u8>)>,
    backfill: Vec<NodeId>,
    backfilled: BTreeSet<NodeId>,
    /// The holders that missed a frame, so the next pass sends from the same page again.
    missed: BTreeSet<NodeId>,
    unreached: BTreeSet<NodeId>,
    pages: u32,
    transfer: u64,
    step: SendStep,
}

#[derive(Debug, PartialEq)]
enum SendStep {
    Run,
    Config,
    Workflow(Vec<NodeId>, bool),
    Tools(Vec<NodeId>, ReplicatedWorkflow, Option<String>, bool),
    Log(Vec<NodeId>),
    Prefix,
    Send(NodeId),
}

type SendNext = Result<Next<SendReport>, CatalogError>;

impl Operation for ReplicateLogOperation {
    type Output = SendReport;
    type Error = CatalogError;

    fn seed(&mut self, entropy: u128) {
        self.transfer = entropy as u64;
    }

    fn first(&mut self) -> SendNext {
        Ok(Next::Call(read_run(self.run_id)))
    }

    fn next(&mut self, result: IoResult) -> SendNext {
        match std::mem::replace(&mut self.step, SendStep::Run) {
            SendStep::Run => {
                let run = run_answer(result)?.ok_or(CatalogError::NotFound)?;
                // Only the run's own realm node hands out copies; copies and local runs stay.
                if run.node_id != self.local.0 || run.local_only {
                    return Ok(Next::Done(self.report(self.from_page)));
                }
                self.run = Some(run);
                self.step = SendStep::Config;
                Ok(Next::Call(IoCall::child(GetConfigOperation::new(
                    self.local.1,
                ))))
            }
            SendStep::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.map_err(|error| CatalogError::Storage(error.to_string()))?;
                let Some(run) = &self.run else {
                    return Err(CatalogError::NotFound);
                };
                let mut holders = placed_holders(&config, run.group_id, self.local.0)
                    .map_err(|error| CatalogError::Unavailable(error.to_string()))?;
                // An activated candidate map may still name a node the realm has removed.
                holders.retain(|node| {
                    let kind = config.node_kind(node);
                    let peer = self.peers.as_ref().is_none_or(|peers| peers.contains(node));
                    peer && kind.is_some_and(|kind| kind.is_sync_eligible())
                });
                if holders.is_empty() {
                    return Ok(Next::Done(self.report(self.from_page)));
                }
                if self.from_page == 0 {
                    return self.read_workflow(holders, true);
                }
                self.step = SendStep::Log(holders);
                self.first_page = self.from_page;
                let tail = LoadLogOperation::from_page(self.run_id, self.from_page, None);
                Ok(Next::Call(IoCall::child(tail)))
            }
            SendStep::Workflow(holders, load_log) => {
                let mut values = result.values()?.into_iter();
                let mut workflow = match (values.next().flatten(), values.next().flatten()) {
                    (Some(wf), Some(ver)) => Some(ReplicatedWorkflow {
                        workflow: wf.to_vec(),
                        version: ver.to_vec(),
                        source: values.next().flatten().map(|s| s.to_vec()),
                        tools: Vec::new(),
                        chunks: Vec::new(),
                        more: false,
                        stub_run: false,
                        transfer_id: 0,
                    }),
                    _ => None,
                };
                let wf_record = workflow
                    .as_ref()
                    .and_then(|bundle| WorkflowRecord::from_bytes(&bundle.workflow).ok());
                // Holders refuse a workflow of another group that is not public any more.
                let hidden = |(wf, run): (&WorkflowRecord, &WorkflowRunRecord)| {
                    wf.group_id != run.group_id && wf.visibility != WorkflowVisibility::Public
                };
                if (wf_record.as_ref().zip(self.run.as_ref())).is_some_and(hidden) {
                    workflow = None;
                }
                let parsed_ver = workflow
                    .as_ref()
                    .and_then(|bundle| WorkflowVersionRecord::from_bytes(&bundle.version).ok());
                let is_uwe = parsed_ver
                    .as_ref()
                    .is_some_and(|ver| ver.language == StoredWorkflowLanguage::Uwe);
                let graph_json = parsed_ver.and_then(|ver| ver.inspection.graph);
                if is_uwe
                    && let Some(wf) = wf_record
                    && let Some(bundle) = workflow
                {
                    let groups = Some([wf.group_id].into());
                    self.step = SendStep::Tools(holders, bundle, graph_json, load_log);
                    return Ok(Next::Call(IoCall::child(
                        ScanOperation::<ToolRecord>::of_groups(groups),
                    )));
                }
                self.workflow = workflow;
                if load_log {
                    self.step = SendStep::Log(holders);
                    return Ok(Next::Call(IoCall::child(LoadLogOperation::new(
                        self.run_id,
                    ))));
                }
                self.enqueue(0, holders, true)
            }
            SendStep::Tools(holders, mut bundle, graph_json, load_log) => {
                let tools: Vec<ToolRecord> = scan_answer(result)?
                    .into_iter()
                    .map(|(_, tool)| tool)
                    .collect();
                let run_tools = self
                    .run
                    .as_ref()
                    .map(|run| run.used_tools.as_slice())
                    .unwrap_or(&[]);
                for tool in used_tools(run_tools, graph_json.as_deref(), tools) {
                    bundle.tools.push(tool.to_bytes()?);
                }
                self.workflow = Some(bundle);
                if load_log {
                    self.step = SendStep::Log(holders);
                    return Ok(Next::Call(IoCall::child(LoadLogOperation::new(
                        self.run_id,
                    ))));
                }
                self.enqueue(0, holders, true)
            }
            SendStep::Log(holders) => {
                let pages = pages_answer(result)?;
                // No tail means the log is gone, so no page lies before it either.
                if pages.is_empty() {
                    self.first_page = 0;
                }
                self.pages = self.first_page.saturating_add(pages.len() as u32);
                self.from_page = self.from_page.min(self.pages.saturating_sub(1));
                self.log_pages = pages;
                self.enqueue(self.from_page, holders, self.from_page == 0)
            }
            SendStep::Prefix => {
                let (mut pages, first) = (pages_answer(result)?, self.first_page);
                if pages.len() as u32 != first {
                    let message = format!("the run log lacks pages before page {first}");
                    return Err(CatalogError::Storage(message));
                }
                pages.append(&mut self.log_pages);
                self.log_pages = pages;
                self.first_page = 0;
                self.send_next()
            }
            SendStep::Send(peer) => {
                match peer_reply(peer, result)? {
                    Ok(MetadataTransportMessage::RunLogStored { result: Ok(_) }) => {}
                    Ok(MetadataTransportMessage::RunLogStored {
                        result: Err(MetadataReadError::NotFound),
                    }) if self.from_page > 0 && self.backfilled.insert(peer) => {
                        // A replacement holder lacks earlier pages or workflow catalog records;
                        // drop its tail frames and send a complete copy from page 0.
                        self.sends.retain(|(node, _)| *node != peer);
                        self.backfill.push(peer);
                    }
                    other => {
                        warn!(run = %self.run_id, %peer, ?other, "a run log copy was not stored");
                        // A refusal concerns this run only; a holder without answer is away.
                        if other.is_err() {
                            self.unreached.insert(peer);
                        }
                        // The other frames for this holder would land after a gap; skip them.
                        self.sends.retain(|(node, _)| *node != peer);
                        self.missed.insert(peer);
                    }
                }
                self.send_next()
            }
        }
    }
}

impl ReplicateLogOperation {
    pub fn new(run_id: Ulid, local: (NodeId, RealmId), from_page: u32) -> Self {
        Self {
            run_id,
            local,
            from_page,
            peers: None,
            run: None,
            log_pages: Vec::new(),
            first_page: 0,
            workflow: None,
            sends: Vec::new(),
            backfill: Vec::new(),
            backfilled: BTreeSet::new(),
            missed: BTreeSet::new(),
            unreached: BTreeSet::new(),
            pages: 0,
            transfer: 0,
            step: SendStep::Run,
        }
    }

    /// Sends only to those of `peers` that hold the run group's records now.
    pub fn with_peers(mut self, peers: BTreeSet<NodeId>) -> Self {
        self.peers = Some(peers);
        self
    }

    fn report(&mut self, next_page: u32) -> SendReport {
        SendReport {
            next_page,
            missed: std::mem::take(&mut self.missed),
            unreached: std::mem::take(&mut self.unreached),
        }
    }

    /// The store requests of the pages from `from_page` on, each inside the batch bound.
    #[cfg(test)]
    pub(super) fn frames(
        &self,
        run: &WorkflowRunRecord,
        pages: &[RunLogPage],
        workflow: Option<ReplicatedWorkflow>,
    ) -> Result<Vec<Vec<u8>>, CatalogError> {
        self.frames_bounded(self.from_page, run, pages, workflow, BATCH_BYTES)
    }

    fn frames_from(
        &self,
        start_page: u32,
        run: &WorkflowRunRecord,
        pages: &[RunLogPage],
        workflow: Option<ReplicatedWorkflow>,
    ) -> Result<Vec<Vec<u8>>, CatalogError> {
        self.frames_bounded(start_page, run, pages, workflow, BATCH_BYTES)
    }

    pub(super) fn frames_bounded(
        &self,
        start_page: u32,
        run: &WorkflowRunRecord,
        pages: &[RunLogPage],
        workflow: Option<ReplicatedWorkflow>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, CatalogError> {
        let mut frames = Vec::new();
        let mut final_meta = None;
        let transfer = self.transfer.max(1);
        let probe_more = ReplicatedWorkflow {
            more: true,
            transfer_id: transfer,
            ..ReplicatedWorkflow::default()
        };
        let use_stub = measure_frame(run, start_page, &[], Some(&probe_more))? > limit / 2;
        let stub = stub_run(run);
        let envelope = if use_stub { &stub } else { run };
        let empty_part = ReplicatedWorkflow {
            more: true,
            stub_run: use_stub,
            transfer_id: transfer,
            ..ReplicatedWorkflow::default()
        };
        let overhead = measure_frame(envelope, start_page, &[], Some(&empty_part))?;
        let chunk_size = limit.saturating_sub(overhead + 256).min(limit / 2).max(1);
        let bounds = (chunk_size, limit, use_stub, transfer);
        if let Some(bundle) = workflow {
            let mut small: Vec<Vec<u8>> = Vec::new();
            for tool_bytes in bundle.tools {
                let solo = ReplicatedWorkflow {
                    tools: vec![tool_bytes.clone()],
                    more: true,
                    stub_run: use_stub,
                    transfer_id: transfer,
                    ..ReplicatedWorkflow::default()
                };
                if measure_frame(envelope, start_page, &[], Some(&solo))? <= limit {
                    let mut candidate = small.clone();
                    candidate.push(tool_bytes.clone());
                    let test = ReplicatedWorkflow {
                        tools: candidate,
                        more: true,
                        stub_run: use_stub,
                        transfer_id: transfer,
                        ..ReplicatedWorkflow::default()
                    };
                    if !small.is_empty()
                        && measure_frame(envelope, start_page, &[], Some(&test))? > limit
                    {
                        let flush = ReplicatedWorkflow {
                            tools: std::mem::take(&mut small),
                            more: true,
                            stub_run: use_stub,
                            transfer_id: transfer,
                            ..ReplicatedWorkflow::default()
                        };
                        frames.push(pack_frame(
                            envelope,
                            start_page,
                            Vec::new(),
                            Some(flush),
                            limit,
                        )?);
                    }
                    small.push(tool_bytes);
                } else {
                    if !small.is_empty() {
                        let flush = ReplicatedWorkflow {
                            tools: std::mem::take(&mut small),
                            more: true,
                            stub_run: use_stub,
                            transfer_id: transfer,
                            ..ReplicatedWorkflow::default()
                        };
                        frames.push(pack_frame(
                            envelope,
                            start_page,
                            Vec::new(),
                            Some(flush),
                            limit,
                        )?);
                    }
                    let tool = ToolRecord::from_bytes(&tool_bytes)?;
                    let kind = ChunkKind::Tool(tool.tool_id, tool.version);
                    push_chunks(&mut frames, envelope, start_page, kind, &tool_bytes, bounds)?;
                }
            }
            let mut commit_wf = if bundle.workflow.len() > chunk_size {
                push_chunks(
                    &mut frames,
                    envelope,
                    start_page,
                    ChunkKind::Workflow,
                    &bundle.workflow,
                    bounds,
                )?;
                Vec::new()
            } else {
                bundle.workflow
            };
            let mut commit_ver = if bundle.version.len() > chunk_size {
                push_chunks(
                    &mut frames,
                    envelope,
                    start_page,
                    ChunkKind::Version,
                    &bundle.version,
                    bounds,
                )?;
                Vec::new()
            } else {
                bundle.version
            };
            let mut commit_src = match bundle.source {
                Some(bytes) if bytes.len() > chunk_size => {
                    push_chunks(
                        &mut frames,
                        envelope,
                        start_page,
                        ChunkKind::Source,
                        &bytes,
                        bounds,
                    )?;
                    None
                }
                other => other,
            };
            let mut commit = ReplicatedWorkflow {
                workflow: std::mem::take(&mut commit_wf),
                version: std::mem::take(&mut commit_ver),
                source: commit_src.take(),
                tools: Vec::new(),
                chunks: Vec::new(),
                more: false,
                stub_run: use_stub,
                transfer_id: transfer,
            };
            if measure_frame(envelope, start_page, &[], Some(&commit))? > limit
                && let Some(bytes) = commit.source.take()
            {
                push_chunks(
                    &mut frames,
                    envelope,
                    start_page,
                    ChunkKind::Source,
                    &bytes,
                    bounds,
                )?;
            }
            if measure_frame(envelope, start_page, &[], Some(&commit))? > limit
                && !commit.version.is_empty()
            {
                let bytes = std::mem::take(&mut commit.version);
                push_chunks(
                    &mut frames,
                    envelope,
                    start_page,
                    ChunkKind::Version,
                    &bytes,
                    bounds,
                )?;
            }
            if measure_frame(envelope, start_page, &[], Some(&commit))? > limit
                && !commit.workflow.is_empty()
            {
                let bytes = std::mem::take(&mut commit.workflow);
                push_chunks(
                    &mut frames,
                    envelope,
                    start_page,
                    ChunkKind::Workflow,
                    &bytes,
                    bounds,
                )?;
            }
            if !small.is_empty() {
                let mut probe = commit.clone();
                probe.tools = small.clone();
                if measure_frame(envelope, start_page, &[], Some(&probe))? <= limit {
                    commit.tools = small;
                } else {
                    let flush = ReplicatedWorkflow {
                        tools: small,
                        more: true,
                        stub_run: use_stub,
                        transfer_id: transfer,
                        ..ReplicatedWorkflow::default()
                    };
                    frames.push(pack_frame(
                        envelope,
                        start_page,
                        Vec::new(),
                        Some(flush),
                        limit,
                    )?);
                }
            }
            final_meta = Some(commit);
        }
        if use_stub {
            let run_bytes = run.to_bytes()?;
            let mut run_parts = chunk_blob(&run_bytes, ChunkKind::Run, chunk_size)?;
            let last_run = run_parts.pop();
            for chunk in run_parts {
                let part = ReplicatedWorkflow {
                    chunks: vec![chunk],
                    more: true,
                    stub_run: true,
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
            if let Some(last) = last_run {
                let mut commit = final_meta.take().unwrap_or_else(|| ReplicatedWorkflow {
                    more: false,
                    stub_run: true,
                    transfer_id: transfer,
                    ..ReplicatedWorkflow::default()
                });
                commit.chunks.push(last);
                if measure_frame(envelope, start_page, &[], Some(&commit))? > limit {
                    if !commit.tools.is_empty() {
                        let flush = ReplicatedWorkflow {
                            tools: std::mem::take(&mut commit.tools),
                            more: true,
                            stub_run: true,
                            transfer_id: transfer,
                            ..ReplicatedWorkflow::default()
                        };
                        frames.push(pack_frame(
                            envelope,
                            start_page,
                            Vec::new(),
                            Some(flush),
                            limit,
                        )?);
                    }
                    if measure_frame(envelope, start_page, &[], Some(&commit))? > limit
                        && let Some(bytes) = commit.source.take()
                    {
                        push_chunks(
                            &mut frames,
                            envelope,
                            start_page,
                            ChunkKind::Source,
                            &bytes,
                            bounds,
                        )?;
                    }
                    if measure_frame(envelope, start_page, &[], Some(&commit))? > limit
                        && !commit.version.is_empty()
                    {
                        let bytes = std::mem::take(&mut commit.version);
                        push_chunks(
                            &mut frames,
                            envelope,
                            start_page,
                            ChunkKind::Version,
                            &bytes,
                            bounds,
                        )?;
                    }
                    if measure_frame(envelope, start_page, &[], Some(&commit))? > limit
                        && !commit.workflow.is_empty()
                    {
                        let bytes = std::mem::take(&mut commit.workflow);
                        push_chunks(
                            &mut frames,
                            envelope,
                            start_page,
                            ChunkKind::Workflow,
                            &bytes,
                            bounds,
                        )?;
                    }
                }
                final_meta = Some(commit);
            }
        }
        let encoded: Vec<Vec<u8>> = pages
            .iter()
            .skip(start_page.saturating_sub(self.first_page) as usize)
            .map(encode_page)
            .collect::<Result<_, _>>()?;
        let page_meta = |meta: &Option<ReplicatedWorkflow>| {
            meta.clone().or_else(|| {
                use_stub.then(|| ReplicatedWorkflow {
                    more: false,
                    stub_run: true,
                    transfer_id: transfer,
                    ..ReplicatedWorkflow::default()
                })
            })
        };
        let mut first = start_page;
        let mut batch: Vec<Vec<u8>> = Vec::new();
        for (offset, page) in encoded.into_iter().enumerate() {
            let number = start_page + offset as u32;
            let solo_meta = page_meta(&None);
            if measure_frame(
                envelope,
                number,
                std::slice::from_ref(&page),
                solo_meta.as_ref(),
            )? > limit
            {
                if !batch.is_empty() || final_meta.is_some() {
                    let meta = page_meta(&final_meta);
                    final_meta = None;
                    frames.push(pack_frame(
                        envelope,
                        first,
                        std::mem::take(&mut batch),
                        meta,
                        limit,
                    )?);
                }
                let mut parts = chunk_blob(&page, ChunkKind::Page(number), chunk_size)?;
                let last = parts.pop();
                for chunk in parts {
                    let part = ReplicatedWorkflow {
                        chunks: vec![chunk],
                        more: true,
                        stub_run: use_stub,
                        transfer_id: transfer,
                        ..ReplicatedWorkflow::default()
                    };
                    frames.push(pack_frame(envelope, number, Vec::new(), Some(part), limit)?);
                }
                if let Some(chunk) = last {
                    let done = ReplicatedWorkflow {
                        chunks: vec![chunk],
                        more: false,
                        stub_run: use_stub,
                        transfer_id: transfer,
                        ..ReplicatedWorkflow::default()
                    };
                    frames.push(pack_frame(envelope, number, Vec::new(), Some(done), limit)?);
                }
                first = number + 1;
                continue;
            }
            batch.push(page);
            let cur_meta = page_meta(&final_meta);
            if measure_frame(envelope, first, &batch, cur_meta.as_ref())? > limit {
                let overflow = batch.pop();
                if !batch.is_empty() || final_meta.is_some() {
                    let count = batch.len() as u32;
                    let meta = page_meta(&final_meta);
                    final_meta = None;
                    frames.push(pack_frame(
                        envelope,
                        first,
                        std::mem::take(&mut batch),
                        meta,
                        limit,
                    )?);
                    first += count;
                }
                if let Some(item) = overflow {
                    batch.push(item);
                }
            }
        }
        if !batch.is_empty() || final_meta.is_some() || frames.is_empty() {
            let meta = page_meta(&final_meta);
            frames.push(pack_frame(envelope, first, batch, meta, limit)?);
        }
        Ok(frames)
    }

    fn read_workflow(&mut self, holders: Vec<NodeId>, load_log: bool) -> SendNext {
        let Some(run) = &self.run else {
            return Err(CatalogError::NotFound);
        };
        let wf_key = workflow_key(run.workflow_id);
        let ver_key = version_key(run.workflow_id, run.version);
        self.step = SendStep::Workflow(holders, load_log);
        Ok(Next::Call(IoCall::Read(vec![
            (WORKFLOW_KEYSPACE, wf_key),
            (WORKFLOW_VERSION_KEYSPACE, ver_key.clone()),
            (WORKFLOW_SOURCE_KEYSPACE, ver_key),
        ])))
    }

    fn enqueue(
        &mut self,
        start_page: u32,
        holders: Vec<NodeId>,
        include_workflow: bool,
    ) -> SendNext {
        let Some(run) = self.run.clone() else {
            return Err(CatalogError::NotFound);
        };
        let workflow = match include_workflow {
            true => self.workflow.clone(),
            false => None,
        };
        self.transfer = self.transfer.wrapping_add(1).max(1);
        let frames = self.frames_from(start_page, &run, &self.log_pages, workflow)?;
        for node in holders.into_iter().rev() {
            for frame in frames.iter().rev() {
                self.sends.push((node, frame.clone()));
            }
        }
        self.send_next()
    }

    fn send_next(&mut self) -> SendNext {
        if let Some((node, frame)) = self.sends.pop() {
            self.step = SendStep::Send(node);
            return Ok(Next::Call(peer_call(node, frame, METADATA_IO_TIMEOUT * 2)));
        }
        if !self.backfill.is_empty() {
            if self.first_page > 0 {
                // A backfill sends from page 0, so the pages before the loaded tail come first.
                self.step = SendStep::Prefix;
                let prefix = LoadLogOperation::from_page(self.run_id, 0, Some(self.first_page));
                return Ok(Next::Call(IoCall::child(prefix)));
            }
            let peers = std::mem::take(&mut self.backfill);
            if self.workflow.is_some() {
                return self.enqueue(0, peers, true);
            }
            return self.read_workflow(peers, false);
        }
        // Keep the cursor on the last transmitted page because that page remains mutable.
        let next = match self.missed.is_empty() {
            false => self.from_page,
            true => self.pages.saturating_sub(1),
        };
        Ok(Next::Done(self.report(next)))
    }
}
