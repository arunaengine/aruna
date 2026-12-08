//! Atomically stages chunked workflow run replicas and commits verified log pages.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    APPLETS_KEYSPACE, RUN_LOG_KEYSPACE, WORKFLOW_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
    WORKFLOW_SOURCE_KEYSPACE, WORKFLOW_TOOL_KEYSPACE, WORKFLOW_VERSION_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::row_plan::PlanRows;
use aruna_core::structs::execution::workflow::{
    ToolRecord, WorkflowFiles, WorkflowRecord, WorkflowVersionRecord, tool_key, version_key,
    workflow_key,
};
use aruna_core::structs::execution::workflow_run::{
    ChunkKind, LogHead, ReplicatedChunk, ReplicatedWorkflow, WorkflowRunRecord, chunk_key,
    decode_page, head_key, page_key, run_key, stage_prefix,
};
use aruna_core::types::{Key, KeySpace, PageRows, Value};
use aruna_core::workflow::source_digest;
use aruna_workflow_contract::preflight::RunLogEntry;
use byteview::ByteView;
use ulid::Ulid;

use super::super::run_row;
use super::{
    CLEANUP_ROWS, MAX_CHUNKS, MAX_PRIOR_TRANSFERS, STALE_STAGE_MS, chunk_target, keep_stored,
    parse_stage_key, stage_meta_key, staged_key, staged_tools_key, tool_update,
};
use crate::workflows::CatalogError;

/// Writes a run copy with its pages and the log head they make, in one transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct WriteReplicaOperation {
    pub(super) peer: NodeId,
    pub(super) local: NodeId,
    pub(super) run: Box<WorkflowRunRecord>,
    pub(super) first_page: u32,
    pub(super) pages: Vec<Vec<u8>>,
    pub(super) workflow: Option<ReplicatedWorkflow>,
    pub(super) now_ms: u64,
    pub(super) step: WriteStep,
    pub(super) kept: u32,
}

impl Operation for WriteReplicaOperation {
    type Output = u32;
    type Error = CatalogError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<u32>, CatalogError> {
        if self.run.node_id != self.peer || self.run.node_id == self.local {
            return Err(CatalogError::Forbidden);
        }
        let wf_key = workflow_key(self.run.workflow_id);
        let ver_key = version_key(self.run.workflow_id, self.run.version);
        let run_id = self.run.run_id;
        let transfer = self.workflow.as_ref().map_or(0, |wf| wf.transfer_id);
        if self
            .workflow
            .as_ref()
            .is_some_and(|wf| transfer == 0 && (wf.more || !wf.chunks.is_empty()))
        {
            return Err(CatalogError::Forbidden);
        }
        let mut reads = vec![
            (WORKFLOW_RUN_KEYSPACE, run_key(run_id)),
            (RUN_LOG_KEYSPACE, head_key(run_id)),
            (WORKFLOW_KEYSPACE, wf_key),
            (WORKFLOW_VERSION_KEYSPACE, ver_key.clone()),
            (WORKFLOW_SOURCE_KEYSPACE, ver_key),
        ];
        if transfer != 0 {
            reads.push((
                RUN_LOG_KEYSPACE,
                staged_key(run_id, self.peer, transfer, ChunkKind::Workflow),
            ));
            reads.push((
                RUN_LOG_KEYSPACE,
                staged_key(run_id, self.peer, transfer, ChunkKind::Version),
            ));
            reads.push((
                RUN_LOG_KEYSPACE,
                staged_key(run_id, self.peer, transfer, ChunkKind::Source),
            ));
            reads.push((
                RUN_LOG_KEYSPACE,
                staged_tools_key(run_id, self.peer, transfer),
            ));
            reads.push((
                RUN_LOG_KEYSPACE,
                stage_meta_key(run_id, self.peer, transfer),
            ));
        }
        for index in 0..self.pages.len() {
            let number = self.first_page + index as u32;
            reads.push((RUN_LOG_KEYSPACE, page_key(run_id, number)));
        }
        if let Some(replicated) = &self.workflow {
            for tool_bytes in &replicated.tools {
                let tool =
                    ToolRecord::from_bytes(tool_bytes).map_err(|_| CatalogError::Forbidden)?;
                if tool.group_id != self.run.group_id {
                    return Err(CatalogError::Forbidden);
                }
                if replicated.more {
                    reads.push((
                        RUN_LOG_KEYSPACE,
                        staged_key(
                            run_id,
                            self.peer,
                            transfer,
                            ChunkKind::Tool(tool.tool_id, tool.version),
                        ),
                    ));
                } else {
                    reads.push((
                        WORKFLOW_TOOL_KEYSPACE,
                        tool_key(&tool.tool_id, &tool.version, tool.group_id),
                    ));
                }
            }
            let mut seen_chunks = BTreeSet::new();
            let mut seen_done = BTreeSet::new();
            for chunk in &replicated.chunks {
                if chunk.total == 0 || chunk.index >= chunk.total || chunk.total > MAX_CHUNKS {
                    return Err(CatalogError::Forbidden);
                }
                let target = chunk_target(&chunk.kind);
                if !seen_chunks.insert((target, chunk.index)) {
                    return Err(CatalogError::Forbidden);
                }
                if chunk.index + 1 == chunk.total {
                    if !seen_done.insert(target) {
                        return Err(CatalogError::Forbidden);
                    }
                    for prior in 0..chunk.index {
                        reads.push((
                            RUN_LOG_KEYSPACE,
                            chunk_key(run_id, self.peer, transfer, target, prior),
                        ));
                    }
                    match &chunk.kind {
                        ChunkKind::Tool(id, version) => {
                            if replicated.more {
                                reads.push((
                                    RUN_LOG_KEYSPACE,
                                    staged_key(
                                        run_id,
                                        self.peer,
                                        transfer,
                                        ChunkKind::Tool(id.clone(), version.clone()),
                                    ),
                                ));
                            } else {
                                reads.push((
                                    WORKFLOW_TOOL_KEYSPACE,
                                    tool_key(id, version, self.run.group_id),
                                ));
                            }
                        }
                        ChunkKind::Page(number) => {
                            reads.push((RUN_LOG_KEYSPACE, page_key(run_id, *number)));
                        }
                        ChunkKind::Source
                        | ChunkKind::Run
                        | ChunkKind::Workflow
                        | ChunkKind::Version => {}
                    }
                }
            }
        }
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<u32>, CatalogError> {
        match std::mem::replace(&mut self.step, WriteStep::Delete) {
            WriteStep::ReadTools(mut commit) => {
                let mut values = result.values()?.into_iter();
                for (id, version) in commit.tools {
                    let staged = values.next().flatten();
                    let existing = values.next().flatten();
                    let Some(bytes) = staged else {
                        continue;
                    };
                    let expected = tool_key(&id, &version, self.run.group_id);
                    let prior = commit
                        .writes
                        .iter()
                        .position(|(ks, k, _)| *ks == WORKFLOW_TOOL_KEYSPACE && *k == expected);
                    let base = prior
                        .map(|idx| commit.writes[idx].2.as_ref())
                        .or(existing.as_deref());
                    if let Some((key, value)) = tool_update(base, &bytes, self.run.group_id)? {
                        if key != expected {
                            return Err(CatalogError::Forbidden);
                        }
                        match prior {
                            Some(idx) => commit.writes[idx].2 = value,
                            None => {
                                commit.writes.push((WORKFLOW_TOOL_KEYSPACE, key, value));
                            }
                        }
                    }
                }
                return self.scan_stage(
                    StageScan {
                        transfer: commit.transfer,
                        clear_all: true,
                        writes: commit.writes,
                        deletes: commit.deletes,
                        seen: Vec::new(),
                    },
                    None,
                );
            }
            WriteStep::ScanStage(mut scan) => {
                let (rows, next) = result.page()?;
                let space = RUN_LOG_KEYSPACE;
                for (key, value) in rows {
                    if scan.clear_all {
                        scan.deletes.push((space, key));
                        continue;
                    }
                    let Some((row_transfer, tag)) =
                        parse_stage_key(self.run.run_id, self.peer, key.as_ref())
                    else {
                        continue;
                    };
                    if row_transfer == scan.transfer {
                        continue;
                    }
                    let stamp = (tag == b'm' && value.len() == 8)
                        .then(|| u64::from_be_bytes(value.as_ref().try_into().unwrap()));
                    scan.seen.push((row_transfer, tag, key, stamp));
                }
                if let Some(after) = next {
                    return self.scan_stage(*scan, Some(after));
                }
                return self.finish_stage(*scan);
            }
            WriteStep::Write(deletes) => {
                result.done()?;
                if !deletes.is_empty() {
                    self.step = WriteStep::Delete;
                    return Ok(Next::Call(IoCall::Delete(deletes)));
                }
                return Ok(Next::Done(self.kept));
            }
            WriteStep::Delete => {
                result.done()?;
                return Ok(Next::Done(self.kept));
            }
            WriteStep::Read => {}
        }
        let mut values = result.values()?.into_iter();
        let stored = (values.next().flatten())
            .map(|value| WorkflowRunRecord::from_bytes(&value))
            .transpose()?;
        if let Some(old) = &stored
            && (old.node_id == self.local
                || old.node_id != self.peer
                || old.group_id != self.run.group_id)
        {
            return Err(CatalogError::Forbidden);
        }
        let mut head = (values.next().flatten())
            .map(|value| LogHead::from_bytes(&value))
            .transpose()?
            .unwrap_or_default();
        let wf_row = values.next().flatten();
        let ver_row = values.next().flatten();
        let src_row = values.next().flatten();
        let transfer = self.workflow.as_ref().map_or(0, |wf| wf.transfer_id);
        let (staged_wf, staged_ver, staged_src, staged_index_row, meta_row) = match transfer != 0 {
            true => (
                values.next().flatten(),
                values.next().flatten(),
                values.next().flatten(),
                values.next().flatten(),
                values.next().flatten(),
            ),
            false => (None, None, None, None, None),
        };
        let mut staged_index: Vec<(String, String)> = staged_index_row
            .as_deref()
            .and_then(|bytes| postcard::from_bytes(bytes).ok())
            .unwrap_or_default();
        let mut index_dirty = false;
        let mut page_rows = Vec::with_capacity(self.pages.len());
        for _ in 0..self.pages.len() {
            page_rows.push(values.next().flatten());
        }
        let more = self.workflow.as_ref().is_some_and(|wf| wf.more);
        let stub = self.workflow.as_ref().is_some_and(|wf| wf.stub_run);
        if !more && self.first_page > head.pages {
            return Err(CatalogError::NotFound);
        }
        let mut writes = Vec::new();
        let mut deletes = Vec::new();
        let mut pending_wf: Option<Vec<u8>> = None;
        let mut pending_ver: Option<Vec<u8>> = None;
        let mut pending_src: Option<Vec<u8>> = None;
        let mut assembled_run: Option<WorkflowRunRecord> = None;
        let run_id = self.run.run_id;
        let peer = self.peer;
        let space = RUN_LOG_KEYSPACE;
        let wf_key = workflow_key(self.run.workflow_id);
        let ver_key = version_key(self.run.workflow_id, self.run.version);
        let store_workflow = |bytes: &[u8],
                              wf_row: Option<&[u8]>,
                              run: &WorkflowRunRecord,
                              writes: &mut Vec<(&'static str, Key, ByteView)>|
         -> Result<(), CatalogError> {
            let mut wf = WorkflowRecord::from_bytes(bytes).map_err(|_| CatalogError::Forbidden)?;
            if wf.workflow_id != run.workflow_id || wf.group_id != run.group_id {
                return Err(CatalogError::Forbidden);
            }
            let min_count = wf.version_count.max(run.version);
            match wf_row {
                Some(existing_bytes) => {
                    let mut existing = WorkflowRecord::from_bytes(existing_bytes)?;
                    if existing.workflow_id != run.workflow_id || existing.group_id != run.group_id
                    {
                        return Err(CatalogError::Forbidden);
                    }
                    if existing.version_count < min_count {
                        existing.version_count = min_count;
                        writes.push((
                            WORKFLOW_KEYSPACE,
                            wf_key.clone(),
                            ByteView::from(existing.to_bytes()?),
                        ));
                    }
                }
                None => {
                    wf.version_count = min_count;
                    writes.push((
                        WORKFLOW_KEYSPACE,
                        wf_key.clone(),
                        ByteView::from(wf.to_bytes()?),
                    ));
                }
            }
            Ok(())
        };
        if let Some(replicated) = self.workflow.take() {
            if more
                && (!replicated.workflow.is_empty()
                    || !replicated.version.is_empty()
                    || replicated.source.is_some())
            {
                return Err(CatalogError::Forbidden);
            }
            for tool_bytes in replicated.tools {
                let existing = values.next().flatten();
                if let Some((key, value)) =
                    tool_update(existing.as_deref(), &tool_bytes, self.run.group_id)?
                {
                    if more {
                        let tool = ToolRecord::from_bytes(&tool_bytes)
                            .map_err(|_| CatalogError::Forbidden)?;
                        let pair = (tool.tool_id, tool.version);
                        writes.push((
                            space,
                            staged_key(
                                run_id,
                                peer,
                                transfer,
                                ChunkKind::Tool(pair.0.clone(), pair.1.clone()),
                            ),
                            value,
                        ));
                        if !staged_index.contains(&pair) {
                            staged_index.push(pair);
                            index_dirty = true;
                        }
                    } else {
                        writes.push((WORKFLOW_TOOL_KEYSPACE, key, value));
                    }
                }
            }
            for chunk in replicated.chunks {
                let target = chunk_target(&chunk.kind);
                if chunk.index + 1 < chunk.total {
                    writes.push((
                        space,
                        chunk_key(run_id, peer, transfer, target, chunk.index),
                        ByteView::from(chunk.data),
                    ));
                    continue;
                }
                let mut assembled = Vec::new();
                for prior in 0..chunk.index {
                    let part = values.next().flatten().ok_or(CatalogError::NotFound)?;
                    assembled.extend_from_slice(&part);
                    deletes.push((space, chunk_key(run_id, peer, transfer, target, prior)));
                }
                assembled.extend_from_slice(&chunk.data);
                match chunk.kind {
                    ChunkKind::Source => {
                        WorkflowFiles::from_bytes(&assembled)
                            .map_err(|_| CatalogError::Forbidden)?;
                        if more {
                            if staged_src
                                .as_deref()
                                .is_some_and(|old| old != assembled.as_slice())
                            {
                                return Err(CatalogError::Forbidden);
                            }
                            writes.push((
                                space,
                                staged_key(run_id, peer, transfer, ChunkKind::Source),
                                ByteView::from(assembled),
                            ));
                        } else {
                            if pending_src.is_some() {
                                return Err(CatalogError::Forbidden);
                            }
                            pending_src = Some(assembled);
                        }
                    }
                    ChunkKind::Workflow => {
                        let wf = WorkflowRecord::from_bytes(&assembled)
                            .map_err(|_| CatalogError::Forbidden)?;
                        if wf.workflow_id != self.run.workflow_id
                            || wf.group_id != self.run.group_id
                        {
                            return Err(CatalogError::Forbidden);
                        }
                        if more {
                            if staged_wf
                                .as_deref()
                                .is_some_and(|old| old != assembled.as_slice())
                            {
                                return Err(CatalogError::Forbidden);
                            }
                            writes.push((
                                space,
                                staged_key(run_id, peer, transfer, ChunkKind::Workflow),
                                ByteView::from(assembled),
                            ));
                        } else {
                            if pending_wf.is_some() {
                                return Err(CatalogError::Forbidden);
                            }
                            pending_wf = Some(assembled);
                        }
                    }
                    ChunkKind::Version => {
                        let ver = WorkflowVersionRecord::from_bytes(&assembled)
                            .map_err(|_| CatalogError::Forbidden)?;
                        if ver.workflow_id != self.run.workflow_id
                            || ver.version != self.run.version
                        {
                            return Err(CatalogError::Forbidden);
                        }
                        if more {
                            if staged_ver
                                .as_deref()
                                .is_some_and(|old| old != assembled.as_slice())
                            {
                                return Err(CatalogError::Forbidden);
                            }
                            writes.push((
                                space,
                                staged_key(run_id, peer, transfer, ChunkKind::Version),
                                ByteView::from(assembled),
                            ));
                        } else {
                            if pending_ver.is_some() {
                                return Err(CatalogError::Forbidden);
                            }
                            pending_ver = Some(assembled);
                        }
                    }
                    ChunkKind::Run => {
                        if more || assembled_run.is_some() {
                            return Err(CatalogError::Forbidden);
                        }
                        let full = WorkflowRunRecord::from_bytes(&assembled)
                            .map_err(|_| CatalogError::Forbidden)?;
                        if full.run_id != self.run.run_id
                            || full.realm_id != self.run.realm_id
                            || full.group_id != self.run.group_id
                            || full.workflow_id != self.run.workflow_id
                            || full.version != self.run.version
                            || full.node_id != self.run.node_id
                            || full.local_only
                        {
                            return Err(CatalogError::Forbidden);
                        }
                        assembled_run = Some(full);
                    }
                    ChunkKind::Tool(id, version) => {
                        let existing = values.next().flatten();
                        let expected = tool_key(&id, &version, self.run.group_id);
                        if let Some((key, value)) =
                            tool_update(existing.as_deref(), &assembled, self.run.group_id)?
                        {
                            if key != expected {
                                return Err(CatalogError::Forbidden);
                            }
                            if more {
                                let pair = (id, version);
                                writes.push((
                                    space,
                                    staged_key(
                                        run_id,
                                        peer,
                                        transfer,
                                        ChunkKind::Tool(pair.0.clone(), pair.1.clone()),
                                    ),
                                    value,
                                ));
                                if !staged_index.contains(&pair) {
                                    staged_index.push(pair);
                                    index_dirty = true;
                                }
                            } else {
                                writes.push((WORKFLOW_TOOL_KEYSPACE, key, value));
                            }
                        }
                    }
                    ChunkKind::Page(number) => {
                        if more {
                            return Err(CatalogError::Forbidden);
                        }
                        let existing = values.next().flatten();
                        if number > head.pages {
                            return Err(CatalogError::NotFound);
                        }
                        let page = decode_page(&assembled).map_err(|_| CatalogError::Forbidden)?;
                        let shorter = existing
                            .as_deref()
                            .and_then(|row| decode_page(row).ok())
                            .is_some_and(|old| old.entries.len() > page.entries.len());
                        if !shorter {
                            if number + 1 > head.pages {
                                head.pages = number + 1;
                                head.entries = page.entries.len() as u32;
                            } else if number + 1 == head.pages {
                                head.entries = head.entries.max(page.entries.len() as u32);
                            }
                            for entry in &page.entries {
                                match entry {
                                    RunLogEntry::Begin { .. } => head.begun = true,
                                    RunLogEntry::Change { seq, .. } => {
                                        head.last_seq =
                                            Some(head.last_seq.map_or(*seq, |last| last.max(*seq)));
                                    }
                                }
                            }
                            writes.push((
                                space,
                                page_key(run_id, number),
                                ByteView::from(assembled),
                            ));
                        }
                    }
                }
            }
            if !more {
                if !replicated.workflow.is_empty() {
                    if pending_wf.is_some() {
                        return Err(CatalogError::Forbidden);
                    }
                    pending_wf = Some(replicated.workflow);
                }
                if !replicated.version.is_empty() {
                    if pending_ver.is_some() {
                        return Err(CatalogError::Forbidden);
                    }
                    pending_ver = Some(replicated.version);
                }
                if let Some(source) = replicated.source {
                    if pending_src.is_some() {
                        return Err(CatalogError::Forbidden);
                    }
                    pending_src = Some(source);
                }
            }
        }
        if more {
            let stamp = self.now_ms.max(1);
            writes.push((
                space,
                stage_meta_key(run_id, peer, transfer),
                ByteView::from(stamp.to_be_bytes().to_vec()),
            ));
            if index_dirty {
                let encoded = postcard::to_allocvec(&staged_index)
                    .map_err(|error| CatalogError::Storage(error.to_string()))?;
                writes.push((
                    space,
                    staged_tools_key(run_id, peer, transfer),
                    ByteView::from(encoded),
                ));
            }
            self.kept = head.pages;
            if meta_row.is_none() {
                return self.scan_stage(
                    StageScan {
                        transfer,
                        clear_all: false,
                        writes,
                        deletes,
                        seen: Vec::new(),
                    },
                    None,
                );
            }
            return self.emit_writes(writes, deletes);
        }
        if !more {
            if let Some(bytes) = staged_wf {
                if pending_wf.is_some() {
                    return Err(CatalogError::Forbidden);
                }
                pending_wf = Some(bytes.to_vec());
            }
            if let Some(bytes) = staged_ver {
                if pending_ver.is_some() {
                    return Err(CatalogError::Forbidden);
                }
                pending_ver = Some(bytes.to_vec());
            }
            if let Some(bytes) = staged_src {
                if pending_src.is_some() {
                    return Err(CatalogError::Forbidden);
                }
                pending_src = Some(bytes.to_vec());
            }
            // Publish catalog rows and the run together only when every required row is available.
            if (wf_row.is_none() && pending_wf.is_none())
                || (ver_row.is_none() && pending_ver.is_none())
                || (src_row.is_none() && pending_src.is_none())
            {
                return Err(CatalogError::NotFound);
            }
            let effective_ver = match ver_row.as_deref() {
                Some(bytes) => WorkflowVersionRecord::from_bytes(bytes)?,
                None => {
                    let bytes = pending_ver.as_deref().ok_or(CatalogError::NotFound)?;
                    let ver = WorkflowVersionRecord::from_bytes(bytes)
                        .map_err(|_| CatalogError::Forbidden)?;
                    if ver.workflow_id != self.run.workflow_id || ver.version != self.run.version {
                        return Err(CatalogError::Forbidden);
                    }
                    ver
                }
            };
            if let Some(existing) = wf_row.as_deref() {
                let wf =
                    WorkflowRecord::from_bytes(existing).map_err(|_| CatalogError::Forbidden)?;
                if wf.workflow_id != self.run.workflow_id || wf.group_id != self.run.group_id {
                    return Err(CatalogError::Forbidden);
                }
            }
            if let Some(bytes) = pending_wf {
                store_workflow(&bytes, wf_row.as_deref(), &self.run, &mut writes)?;
            }
            if let Some(bytes) = pending_ver {
                let ver = WorkflowVersionRecord::from_bytes(&bytes)
                    .map_err(|_| CatalogError::Forbidden)?;
                if ver.workflow_id != self.run.workflow_id || ver.version != self.run.version {
                    return Err(CatalogError::Forbidden);
                }
                if ver_row.is_none() {
                    writes.push((
                        WORKFLOW_VERSION_KEYSPACE,
                        ver_key.clone(),
                        ByteView::from(bytes),
                    ));
                }
            }
            if let Some(bytes) = pending_src {
                let files =
                    WorkflowFiles::from_bytes(&bytes).map_err(|_| CatalogError::Forbidden)?;
                if source_digest(&files.source()) != effective_ver.digest {
                    return Err(CatalogError::Forbidden);
                }
                if src_row.is_none() {
                    writes.push((WORKFLOW_SOURCE_KEYSPACE, ver_key, ByteView::from(bytes)));
                }
            }
            if let Some(full) = assembled_run {
                if stored.as_ref().is_none_or(|old| !keep_stored(old, &full)) {
                    writes.push(run_row(&full)?);
                    if let Some(index_key) = full.visitor_index_key() {
                        writes.push((APPLETS_KEYSPACE, index_key, ByteView::from(Vec::new())));
                    }
                }
            } else if stub {
                if stored.is_none() {
                    return Err(CatalogError::NotFound);
                }
            } else if stored
                .as_ref()
                .is_none_or(|old| !keep_stored(old, &self.run))
            {
                writes.push(run_row(&self.run)?);
                if let Some(index_key) = self.run.visitor_index_key() {
                    writes.push((APPLETS_KEYSPACE, index_key, ByteView::from(Vec::new())));
                }
            }
            for (index, (bytes, existing)) in self.pages.iter().zip(page_rows).enumerate() {
                let page = decode_page(bytes).map_err(|_| CatalogError::Forbidden)?;
                let shorter = existing
                    .as_deref()
                    .and_then(|row| decode_page(row).ok())
                    .is_some_and(|old| old.entries.len() > page.entries.len());
                if shorter {
                    continue;
                }
                let number = self.first_page + index as u32;
                if number + 1 > head.pages {
                    head.pages = number + 1;
                    head.entries = page.entries.len() as u32;
                } else if number + 1 == head.pages {
                    head.entries = head.entries.max(page.entries.len() as u32);
                }
                for entry in &page.entries {
                    match entry {
                        RunLogEntry::Begin { .. } => head.begun = true,
                        RunLogEntry::Change { seq, .. } => {
                            head.last_seq = Some(head.last_seq.map_or(*seq, |last| last.max(*seq)));
                        }
                    }
                }
                writes.push((
                    space,
                    page_key(run_id, number),
                    ByteView::from(bytes.clone()),
                ));
            }
            writes.push((space, head_key(run_id), ByteView::from(head.to_bytes()?)));
            self.kept = head.pages;
            if !staged_index.is_empty() {
                let mut tool_reads = Vec::with_capacity(staged_index.len() * 2);
                for (id, version) in &staged_index {
                    let key = staged_key(
                        run_id,
                        peer,
                        transfer,
                        ChunkKind::Tool(id.clone(), version.clone()),
                    );
                    tool_reads.push((space, key));
                    tool_reads.push((
                        WORKFLOW_TOOL_KEYSPACE,
                        tool_key(id, version, self.run.group_id),
                    ));
                }
                self.step = WriteStep::ReadTools(Box::new(CommitState {
                    transfer,
                    tools: staged_index,
                    writes,
                    deletes,
                }));
                return Ok(Next::Call(IoCall::Read(tool_reads)));
            }
        }
        self.scan_stage(
            StageScan {
                transfer,
                clear_all: true,
                writes,
                deletes,
                seen: Vec::new(),
            },
            None,
        )
    }
}

impl WriteReplicaOperation {
    /// Checks a frame against the rows `first` read and decides its writes: an intermediate frame
    /// stages its chunks, a final frame publishes the run, its catalog rows and its pages.
    fn apply_frame(&mut self, mut rows: PlanRows) -> Result<Next<u32>, CatalogError> {
        let stored = self.stored_rows(&mut rows)?;
        let mut frame = self.open_frame(&mut rows)?;
        if !frame.more && self.first_page > frame.head.pages {
            return Err(CatalogError::NotFound);
        }
        if let Some(replicated) = self.workflow.take() {
            self.apply_bundle(replicated, &stored, &mut frame, &mut rows)?;
        }
        if frame.more {
            return self.stage_frame(&stored, frame);
        }
        self.commit_frame(&stored, frame, &mut rows)
    }

    /// The stored run, which must be this peer's copy, the catalog rows, and the rows earlier
    /// frames of this transfer staged.
    fn stored_rows(&self, rows: &mut PlanRows) -> Result<StoredRows, CatalogError> {
        let (run_id, peer) = (self.run.run_id, self.peer);
        let run = read_row(rows, WORKFLOW_RUN_KEYSPACE, run_key(run_id))?
            .map(|value| WorkflowRunRecord::from_bytes(&value))
            .transpose()?;
        if let Some(old) = &run
            && (old.node_id == self.local
                || old.node_id != peer
                || old.group_id != self.run.group_id)
        {
            return Err(CatalogError::Forbidden);
        }
        let ver_key = version_key(self.run.workflow_id, self.run.version);
        let mut stored = StoredRows {
            run,
            workflow: read_row(rows, WORKFLOW_KEYSPACE, workflow_key(self.run.workflow_id))?,
            version: read_row(rows, WORKFLOW_VERSION_KEYSPACE, ver_key.clone())?,
            source: read_row(rows, WORKFLOW_SOURCE_KEYSPACE, ver_key)?,
            ..StoredRows::default()
        };
        let transfer = self.workflow.as_ref().map_or(0, |wf| wf.transfer_id);
        if transfer != 0 {
            let staged = |kind| staged_key(run_id, peer, transfer, kind);
            stored.staged_workflow = read_row(rows, RUN_LOG_KEYSPACE, staged(ChunkKind::Workflow))?;
            stored.staged_version = read_row(rows, RUN_LOG_KEYSPACE, staged(ChunkKind::Version))?;
            stored.staged_source = read_row(rows, RUN_LOG_KEYSPACE, staged(ChunkKind::Source))?;
            let meta = stage_meta_key(run_id, peer, transfer);
            stored.meta = read_row(rows, RUN_LOG_KEYSPACE, meta)?;
        }
        Ok(stored)
    }

    /// The frame's transfer, the stored log head its pages extend and the tools earlier frames of
    /// the transfer staged.
    fn open_frame(&self, rows: &mut PlanRows) -> Result<Frame, CatalogError> {
        let run_id = self.run.run_id;
        let head = read_row(rows, RUN_LOG_KEYSPACE, head_key(run_id))?
            .map(|value| LogHead::from_bytes(&value))
            .transpose()?
            .unwrap_or_default();
        let transfer = self.workflow.as_ref().map_or(0, |wf| wf.transfer_id);
        let index = match transfer {
            0 => None,
            _ => {
                let key = staged_tools_key(run_id, self.peer, transfer);
                read_row(rows, RUN_LOG_KEYSPACE, key)?
            }
        };
        Ok(Frame {
            transfer,
            more: self.workflow.as_ref().is_some_and(|wf| wf.more),
            stub: self.workflow.as_ref().is_some_and(|wf| wf.stub_run),
            head,
            staged_tools: index
                .as_deref()
                .and_then(|bytes| postcard::from_bytes(bytes).ok())
                .unwrap_or_default(),
            ..Frame::default()
        })
    }

    /// Applies the payload a frame carries: its tools, its chunks and, in a final frame only, the
    /// inline workflow, version and source rows.
    fn apply_bundle(
        &self,
        replicated: ReplicatedWorkflow,
        stored: &StoredRows,
        frame: &mut Frame,
        rows: &mut PlanRows,
    ) -> Result<(), CatalogError> {
        if frame.more
            && (!replicated.workflow.is_empty()
                || !replicated.version.is_empty()
                || replicated.source.is_some())
        {
            return Err(CatalogError::Forbidden);
        }
        for bytes in replicated.tools {
            let tool = ToolRecord::from_bytes(&bytes).map_err(|_| CatalogError::Forbidden)?;
            self.update_tool(frame, rows, (tool.tool_id, tool.version), &bytes)?;
        }
        for chunk in replicated.chunks {
            self.apply_chunk(chunk, stored, frame, rows)?;
        }
        if frame.more {
            return Ok(());
        }
        if !replicated.workflow.is_empty() {
            hold_once(&mut frame.workflow, replicated.workflow)?;
        }
        if !replicated.version.is_empty() {
            hold_once(&mut frame.version, replicated.version)?;
        }
        if let Some(source) = replicated.source {
            hold_once(&mut frame.source, source)?;
        }
        Ok(())
    }

    /// Stores a partial chunk, or joins a final chunk with the parts earlier frames stored and
    /// applies the whole payload by its kind.
    fn apply_chunk(
        &self,
        chunk: ReplicatedChunk,
        stored: &StoredRows,
        frame: &mut Frame,
        rows: &mut PlanRows,
    ) -> Result<(), CatalogError> {
        let space = RUN_LOG_KEYSPACE;
        let target = chunk_target(&chunk.kind);
        let (run_id, peer, transfer) = (self.run.run_id, self.peer, frame.transfer);
        let part_key = |index| chunk_key(run_id, peer, transfer, target, index);
        if chunk.index + 1 < chunk.total {
            let part = ByteView::from(chunk.data);
            frame.writes.push((space, part_key(chunk.index), part));
            return Ok(());
        }
        let mut assembled = Vec::new();
        for prior in 0..chunk.index {
            let part = read_row(rows, space, part_key(prior))?.ok_or(CatalogError::NotFound)?;
            assembled.extend_from_slice(&part);
            frame.deletes.push((space, part_key(prior)));
        }
        assembled.extend_from_slice(&chunk.data);
        match chunk.kind {
            ChunkKind::Source => {
                WorkflowFiles::from_bytes(&assembled).map_err(|_| CatalogError::Forbidden)?;
                if frame.more {
                    let staged = stored.staged_source.as_deref();
                    self.stage_row(frame, ChunkKind::Source, staged, assembled)
                } else {
                    hold_once(&mut frame.source, assembled)
                }
            }
            ChunkKind::Workflow => {
                self.run_workflow(&assembled)?;
                if frame.more {
                    let staged = stored.staged_workflow.as_deref();
                    self.stage_row(frame, ChunkKind::Workflow, staged, assembled)
                } else {
                    hold_once(&mut frame.workflow, assembled)
                }
            }
            ChunkKind::Version => {
                self.run_version(&assembled)?;
                if frame.more {
                    let staged = stored.staged_version.as_deref();
                    self.stage_row(frame, ChunkKind::Version, staged, assembled)
                } else {
                    hold_once(&mut frame.version, assembled)
                }
            }
            ChunkKind::Run => {
                if frame.more || frame.run.is_some() {
                    return Err(CatalogError::Forbidden);
                }
                let full = WorkflowRunRecord::from_bytes(&assembled)
                    .map_err(|_| CatalogError::Forbidden)?;
                if full.run_id != self.run.run_id
                    || full.realm_id != self.run.realm_id
                    || full.group_id != self.run.group_id
                    || full.workflow_id != self.run.workflow_id
                    || full.version != self.run.version
                    || full.node_id != self.run.node_id
                    || full.local_only
                {
                    return Err(CatalogError::Forbidden);
                }
                frame.run = Some(full);
                Ok(())
            }
            ChunkKind::Tool(id, version) => {
                self.update_tool(frame, rows, (id, version), &assembled)
            }
            ChunkKind::Page(number) => {
                if frame.more {
                    return Err(CatalogError::Forbidden);
                }
                let existing = read_row(rows, space, page_key(run_id, number))?;
                if number > frame.head.pages {
                    return Err(CatalogError::NotFound);
                }
                frame.put_page(run_id, number, assembled, existing)
            }
        }
    }

    /// Writes a tool newer than its current copy: to its staged row while more frames follow, else
    /// to the catalog. A payload naming another tool is refused.
    fn update_tool(
        &self,
        frame: &mut Frame,
        rows: &mut PlanRows,
        tool: (String, String),
        bytes: &[u8],
    ) -> Result<(), CatalogError> {
        let (space, row) = self.tool_row(frame.more, frame.transfer, &tool.0, &tool.1);
        let existing = read_row(rows, space, row.clone())?;
        let expected = tool_key(&tool.0, &tool.1, self.run.group_id);
        let Some((key, value)) = tool_update(existing.as_deref(), bytes, self.run.group_id)? else {
            return Ok(());
        };
        if key != expected {
            return Err(CatalogError::Forbidden);
        }
        if !frame.more {
            frame.writes.push((WORKFLOW_TOOL_KEYSPACE, key, value));
            return Ok(());
        }
        frame.writes.push((space, row, value));
        if !frame.staged_tools.contains(&tool) {
            frame.staged_tools.push(tool);
            frame.tools_dirty = true;
        }
        Ok(())
    }

    /// The row that holds a tool's current copy: its staged row while more frames follow, else its
    /// catalog row.
    fn tool_row(&self, more: bool, transfer: u64, id: &str, version: &str) -> (KeySpace, Key) {
        if more {
            let kind = ChunkKind::Tool(id.to_string(), version.to_string());
            return (
                RUN_LOG_KEYSPACE,
                staged_key(self.run.run_id, self.peer, transfer, kind),
            );
        }
        (
            WORKFLOW_TOOL_KEYSPACE,
            tool_key(id, version, self.run.group_id),
        )
    }

    /// Stages a catalog row for this transfer; a copy that differs from what an earlier frame
    /// staged is refused.
    fn stage_row(
        &self,
        frame: &mut Frame,
        kind: ChunkKind,
        staged: Option<&[u8]>,
        bytes: Vec<u8>,
    ) -> Result<(), CatalogError> {
        if staged.is_some_and(|old| old != bytes.as_slice()) {
            return Err(CatalogError::Forbidden);
        }
        let key = staged_key(self.run.run_id, self.peer, frame.transfer, kind);
        frame
            .writes
            .push((RUN_LOG_KEYSPACE, key, ByteView::from(bytes)));
        Ok(())
    }

    /// Stages an intermediate frame: stamps the transfer and records its staged tools. A new
    /// transfer first scans this peer's staged rows to reclaim stale transfers.
    fn stage_frame(
        &mut self,
        stored: &StoredRows,
        mut frame: Frame,
    ) -> Result<Next<u32>, CatalogError> {
        let space = RUN_LOG_KEYSPACE;
        let (run_id, peer, transfer) = (self.run.run_id, self.peer, frame.transfer);
        let stamp = self.now_ms.max(1);
        frame.writes.push((
            space,
            stage_meta_key(run_id, peer, transfer),
            ByteView::from(stamp.to_be_bytes().to_vec()),
        ));
        if frame.tools_dirty {
            let encoded = postcard::to_allocvec(&frame.staged_tools)
                .map_err(|error| CatalogError::Storage(error.to_string()))?;
            frame.writes.push((
                space,
                staged_tools_key(run_id, peer, transfer),
                ByteView::from(encoded),
            ));
        }
        self.kept = frame.head.pages;
        if stored.meta.is_none() {
            let scan = StageScan {
                transfer,
                clear_all: false,
                writes: frame.writes,
                deletes: frame.deletes,
                seen: Vec::new(),
            };
            return self.scan_stage(scan, None);
        }
        self.emit_writes(frame.writes, frame.deletes)
    }

    /// Publishes a final frame: the catalog rows, the run copy, its pages and the log head, then
    /// the tools earlier frames staged; every staged row of this peer is reclaimed.
    fn commit_frame(
        &mut self,
        stored: &StoredRows,
        mut frame: Frame,
        rows: &mut PlanRows,
    ) -> Result<Next<u32>, CatalogError> {
        self.publish_catalog(stored, &mut frame)?;
        match &frame.run {
            Some(full) => push_run(&mut frame.writes, stored.run.as_ref(), full)?,
            None if !frame.stub => push_run(&mut frame.writes, stored.run.as_ref(), &self.run)?,
            None if stored.run.is_none() => return Err(CatalogError::NotFound),
            None => {}
        }
        let run_id = self.run.run_id;
        for (index, bytes) in self.pages.iter().enumerate() {
            let number = self.first_page + index as u32;
            let existing = read_row(rows, RUN_LOG_KEYSPACE, page_key(run_id, number))?;
            frame.put_page(run_id, number, bytes.clone(), existing)?;
        }
        let head = ByteView::from(frame.head.to_bytes()?);
        frame
            .writes
            .push((RUN_LOG_KEYSPACE, head_key(run_id), head));
        self.kept = frame.head.pages;
        if !frame.staged_tools.is_empty() {
            return Ok(self.read_staged(frame));
        }
        let scan = StageScan {
            transfer: frame.transfer,
            clear_all: true,
            writes: frame.writes,
            deletes: frame.deletes,
            seen: Vec::new(),
        };
        self.scan_stage(scan, None)
    }

    /// Checks the workflow, version and source rows of a final frame, from chunks, inline payloads
    /// or earlier frames, and writes the ones not stored yet. Each row has at most one source.
    fn publish_catalog(&self, stored: &StoredRows, frame: &mut Frame) -> Result<(), CatalogError> {
        if let Some(bytes) = &stored.staged_workflow {
            hold_once(&mut frame.workflow, bytes.to_vec())?;
        }
        if let Some(bytes) = &stored.staged_version {
            hold_once(&mut frame.version, bytes.to_vec())?;
        }
        if let Some(bytes) = &stored.staged_source {
            hold_once(&mut frame.source, bytes.to_vec())?;
        }
        // Publish catalog rows and the run together only when every required row is available.
        if (stored.workflow.is_none() && frame.workflow.is_none())
            || (stored.version.is_none() && frame.version.is_none())
            || (stored.source.is_none() && frame.source.is_none())
        {
            return Err(CatalogError::NotFound);
        }
        let effective_ver = match stored.version.as_deref() {
            Some(bytes) => WorkflowVersionRecord::from_bytes(bytes)?,
            None => {
                let bytes = frame.version.as_deref().ok_or(CatalogError::NotFound)?;
                self.run_version(bytes)?
            }
        };
        if let Some(existing) = stored.workflow.as_deref() {
            self.run_workflow(existing)?;
        }
        if let Some(bytes) = frame.workflow.take() {
            self.store_workflow(&bytes, stored.workflow.as_deref(), &mut frame.writes)?;
        }
        let ver_key = version_key(self.run.workflow_id, self.run.version);
        if let Some(bytes) = frame.version.take() {
            self.run_version(&bytes)?;
            if stored.version.is_none() {
                frame.writes.push((
                    WORKFLOW_VERSION_KEYSPACE,
                    ver_key.clone(),
                    ByteView::from(bytes),
                ));
            }
        }
        if let Some(bytes) = frame.source.take() {
            let files = WorkflowFiles::from_bytes(&bytes).map_err(|_| CatalogError::Forbidden)?;
            if source_digest(&files.source()) != effective_ver.digest {
                return Err(CatalogError::Forbidden);
            }
            if stored.source.is_none() {
                let row = (WORKFLOW_SOURCE_KEYSPACE, ver_key, ByteView::from(bytes));
                frame.writes.push(row);
            }
        }
        Ok(())
    }

    /// Writes a final frame's workflow row, or raises the stored row's version count to cover this
    /// run's version.
    fn store_workflow(
        &self,
        bytes: &[u8],
        stored: Option<&[u8]>,
        writes: &mut Vec<(&'static str, Key, ByteView)>,
    ) -> Result<(), CatalogError> {
        let mut wf = self.run_workflow(bytes)?;
        let min_count = wf.version_count.max(self.run.version);
        let wf_key = workflow_key(self.run.workflow_id);
        match stored {
            Some(existing_bytes) => {
                let mut existing = WorkflowRecord::from_bytes(existing_bytes)?;
                if existing.workflow_id != self.run.workflow_id
                    || existing.group_id != self.run.group_id
                {
                    return Err(CatalogError::Forbidden);
                }
                if existing.version_count < min_count {
                    existing.version_count = min_count;
                    let value = ByteView::from(existing.to_bytes()?);
                    writes.push((WORKFLOW_KEYSPACE, wf_key, value));
                }
            }
            None => {
                wf.version_count = min_count;
                writes.push((WORKFLOW_KEYSPACE, wf_key, ByteView::from(wf.to_bytes()?)));
            }
        }
        Ok(())
    }

    /// A workflow row this run may carry: it must decode and name the run's workflow and group.
    fn run_workflow(&self, bytes: &[u8]) -> Result<WorkflowRecord, CatalogError> {
        let wf = WorkflowRecord::from_bytes(bytes).map_err(|_| CatalogError::Forbidden)?;
        if wf.workflow_id != self.run.workflow_id || wf.group_id != self.run.group_id {
            return Err(CatalogError::Forbidden);
        }
        Ok(wf)
    }

    /// A version row this run may carry: it must decode and name the run's workflow and version.
    fn run_version(&self, bytes: &[u8]) -> Result<WorkflowVersionRecord, CatalogError> {
        let ver = WorkflowVersionRecord::from_bytes(bytes).map_err(|_| CatalogError::Forbidden)?;
        if ver.workflow_id != self.run.workflow_id || ver.version != self.run.version {
            return Err(CatalogError::Forbidden);
        }
        Ok(ver)
    }

    /// Reads every tool earlier frames staged beside its catalog row, to publish the newer copy.
    fn read_staged(&mut self, frame: Frame) -> Next<u32> {
        let (run_id, peer, transfer) = (self.run.run_id, self.peer, frame.transfer);
        let mut tool_reads = Vec::with_capacity(frame.staged_tools.len() * 2);
        for (id, version) in &frame.staged_tools {
            let kind = ChunkKind::Tool(id.clone(), version.clone());
            tool_reads.push((RUN_LOG_KEYSPACE, staged_key(run_id, peer, transfer, kind)));
            tool_reads.push((
                WORKFLOW_TOOL_KEYSPACE,
                tool_key(id, version, self.run.group_id),
            ));
        }
        self.step = WriteStep::ReadTools(Box::new(CommitState {
            transfer,
            tools: frame.staged_tools,
            writes: frame.writes,
            deletes: frame.deletes,
        }));
        Next::Call(IoCall::Read(tool_reads))
    }

    /// Publishes each staged tool unless the catalog or this frame holds a newer copy, then
    /// reclaims every staged row of this peer.
    fn merge_tools(
        &mut self,
        mut commit: CommitState,
        values: Vec<Option<Value>>,
    ) -> Result<Next<u32>, CatalogError> {
        let mut values = values.into_iter();
        for (id, version) in commit.tools {
            let staged = values.next().flatten();
            let existing = values.next().flatten();
            let Some(bytes) = staged else {
                continue;
            };
            let expected = tool_key(&id, &version, self.run.group_id);
            let prior = commit
                .writes
                .iter()
                .position(|(ks, k, _)| *ks == WORKFLOW_TOOL_KEYSPACE && *k == expected);
            let base = prior
                .map(|idx| commit.writes[idx].2.as_ref())
                .or(existing.as_deref());
            if let Some((key, value)) = tool_update(base, &bytes, self.run.group_id)? {
                if key != expected {
                    return Err(CatalogError::Forbidden);
                }
                match prior {
                    Some(idx) => commit.writes[idx].2 = value,
                    None => {
                        commit.writes.push((WORKFLOW_TOOL_KEYSPACE, key, value));
                    }
                }
            }
        }
        let scan = StageScan {
            transfer: commit.transfer,
            clear_all: true,
            writes: commit.writes,
            deletes: commit.deletes,
            seen: Vec::new(),
        };
        self.scan_stage(scan, None)
    }

    /// Collects one page of this peer's staged rows: all of them once the transfer committed, else
    /// the rows of other transfers with their stamps.
    fn collect_stage(
        &mut self,
        mut scan: StageScan,
        (rows, next): PageRows,
    ) -> Result<Next<u32>, CatalogError> {
        let space = RUN_LOG_KEYSPACE;
        for (key, value) in rows {
            if scan.clear_all {
                scan.deletes.push((space, key));
                continue;
            }
            let Some((row_transfer, tag)) =
                parse_stage_key(self.run.run_id, self.peer, key.as_ref())
            else {
                continue;
            };
            if row_transfer == scan.transfer {
                continue;
            }
            let stamp = (tag == b'm' && value.len() == 8)
                .then(|| u64::from_be_bytes(value.as_ref().try_into().unwrap()));
            scan.seen.push((row_transfer, tag, key, stamp));
        }
        if let Some(after) = next {
            return self.scan_stage(scan, Some(after));
        }
        self.finish_stage(scan)
    }

    fn scan_stage(
        &mut self,
        scan: StageScan,
        after: Option<Key>,
    ) -> Result<Next<u32>, CatalogError> {
        let prefix = stage_prefix(self.run.run_id, self.peer);
        self.step = WriteStep::ScanStage(Box::new(scan));
        Ok(Next::Call(IoCall::Page {
            space: RUN_LOG_KEYSPACE,
            prefix,
            after,
            limit: CLEANUP_ROWS,
        }))
    }

    fn finish_stage(&mut self, mut scan: StageScan) -> Result<Next<u32>, CatalogError> {
        let space = RUN_LOG_KEYSPACE;
        if !scan.clear_all {
            let mut groups: BTreeMap<u64, (u64, Vec<Key>)> = BTreeMap::new();
            for (transfer, tag, key, ts) in scan.seen {
                let entry = groups.entry(transfer).or_insert_with(|| (0, Vec::new()));
                if tag == b'm'
                    && let Some(stamp) = ts
                {
                    entry.0 = stamp;
                }
                entry.1.push(key);
            }
            let mut active = Vec::new();
            for (transfer, (stamp, keys)) in groups {
                let expired = stamp == 0 || self.now_ms.saturating_sub(stamp) >= STALE_STAGE_MS;
                if expired {
                    for key in keys {
                        scan.deletes.push((space, key));
                    }
                } else {
                    active.push((stamp, transfer, keys));
                }
            }
            if active.len() > MAX_PRIOR_TRANSFERS {
                active.sort_by_key(|(stamp, transfer, _)| (*stamp, *transfer));
                let drop_count = active.len() - MAX_PRIOR_TRANSFERS;
                for (_, _, keys) in active.into_iter().take(drop_count) {
                    for key in keys {
                        scan.deletes.push((space, key));
                    }
                }
            }
        }
        self.emit_writes(scan.writes, scan.deletes)
    }

    fn emit_writes(
        &mut self,
        writes: Vec<(&'static str, Key, ByteView)>,
        mut deletes: Vec<(&'static str, Key)>,
    ) -> Result<Next<u32>, CatalogError> {
        deletes.sort();
        deletes.dedup();
        if writes.is_empty() {
            return self.delete_rows(deletes);
        }
        self.step = WriteStep::Write(deletes);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn delete_rows(
        &mut self,
        deletes: Vec<(&'static str, Key)>,
    ) -> Result<Next<u32>, CatalogError> {
        if deletes.is_empty() {
            return Ok(Next::Done(self.kept));
        }
        self.step = WriteStep::Delete;
        Ok(Next::Call(IoCall::Delete(deletes)))
    }
}

impl Frame {
    /// Writes a log page unless the stored copy holds more entries, and extends the head over it.
    fn put_page(
        &mut self,
        run_id: Ulid,
        number: u32,
        bytes: Vec<u8>,
        existing: Option<Value>,
    ) -> Result<(), CatalogError> {
        let page = decode_page(&bytes).map_err(|_| CatalogError::Forbidden)?;
        let shorter = existing
            .as_deref()
            .and_then(|row| decode_page(row).ok())
            .is_some_and(|old| old.entries.len() > page.entries.len());
        if shorter {
            return Ok(());
        }
        let head = &mut self.head;
        if number + 1 > head.pages {
            head.pages = number + 1;
            head.entries = page.entries.len() as u32;
        } else if number + 1 == head.pages {
            head.entries = head.entries.max(page.entries.len() as u32);
        }
        for entry in &page.entries {
            match entry {
                RunLogEntry::Begin { .. } => head.begun = true,
                RunLogEntry::Change { seq, .. } => {
                    head.last_seq = Some(head.last_seq.map_or(*seq, |last| last.max(*seq)));
                }
            }
        }
        let row = (
            RUN_LOG_KEYSPACE,
            page_key(run_id, number),
            ByteView::from(bytes),
        );
        self.writes.push(row);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum WriteStep {
    Read,
    ReadTools(Box<CommitState>),
    ScanStage(Box<StageScan>),
    Write(Vec<(&'static str, Key)>),
    Delete,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct CommitState {
    transfer: u64,
    tools: Vec<(String, String)>,
    writes: Vec<(&'static str, Key, ByteView)>,
    deletes: Vec<(&'static str, Key)>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct StageScan {
    transfer: u64,
    clear_all: bool,
    writes: Vec<(&'static str, Key, ByteView)>,
    deletes: Vec<(&'static str, Key)>,
    seen: Vec<(u64, u8, Key, Option<u64>)>,
}

/// The stored rows a frame is checked against.
#[derive(Default)]
struct StoredRows {
    run: Option<WorkflowRunRecord>,
    workflow: Option<Value>,
    version: Option<Value>,
    source: Option<Value>,
    staged_workflow: Option<Value>,
    staged_version: Option<Value>,
    staged_source: Option<Value>,
    /// The stamp of this transfer; a transfer without one is new on this node.
    meta: Option<Value>,
}

/// What one frame decides: the rows it writes and deletes, the log head its pages make, the
/// catalog rows and run its chunks assembled, and the tools staged for its transfer.
#[derive(Default)]
struct Frame {
    transfer: u64,
    more: bool,
    stub: bool,
    head: LogHead,
    writes: Vec<(&'static str, Key, ByteView)>,
    deletes: Vec<(&'static str, Key)>,
    workflow: Option<Vec<u8>>,
    version: Option<Vec<u8>>,
    source: Option<Vec<u8>>,
    run: Option<WorkflowRunRecord>,
    staged_tools: Vec<(String, String)>,
    tools_dirty: bool,
}

/// The rows `first` read, by key; a value count that does not match the read is a runner fault.
fn known_rows(
    reads: Vec<(KeySpace, Key)>,
    values: Vec<Option<Value>>,
    now_ms: u64,
) -> Result<PlanRows, IoError> {
    if values.len() != reads.len() {
        return Err(IoError::Unexpected {
            expected: "IoResult::Values with one value per read row",
            got: "IoResult::Values",
        });
    }
    Ok(PlanRows::with_rows(reads.into_iter().zip(values), now_ms))
}

/// A row `first` read; any other row is a fault of this operation.
fn read_row(rows: &mut PlanRows, space: KeySpace, key: Key) -> Result<Option<Value>, IoError> {
    rows.read(space, key).map_err(|_| IoError::Unexpected {
        expected: "a row the first read asked for",
        got: "a row it did not read",
    })
}

/// Fills a catalog row of a final frame; a second copy of the same row is refused.
fn hold_once(slot: &mut Option<Vec<u8>>, bytes: Vec<u8>) -> Result<(), CatalogError> {
    if slot.is_some() {
        return Err(CatalogError::Forbidden);
    }
    *slot = Some(bytes);
    Ok(())
}

/// Writes `run` and its visitor index row unless the stored copy is newer.
fn push_run(
    writes: &mut Vec<(&'static str, Key, ByteView)>,
    stored: Option<&WorkflowRunRecord>,
    run: &WorkflowRunRecord,
) -> Result<(), CatalogError> {
    if stored.is_some_and(|old| keep_stored(old, run)) {
        return Ok(());
    }
    writes.push(run_row(run)?);
    if let Some(index_key) = run.visitor_index_key() {
        writes.push((APPLETS_KEYSPACE, index_key, ByteView::from(Vec::new())));
    }
    Ok(())
}
