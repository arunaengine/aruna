//! Remote directory outputs in paged rows: splits the entries into pages and reads one back.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::TaskNext;
use crate::workflows::CatalogError;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::RUN_LOG_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::workflow_run::dir_page_key;
use aruna_workflow_contract::host::DirectoryFile;
use aruna_workflow_contract::{ContractError, HostRpcResult, HostToCoordinator};
use serde::{Deserialize, Serialize};
use ulid::Ulid;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct StoredDirPage {
    pub(super) files: Vec<DirectoryFile>,
    pub(super) next_page: Option<u32>,
}

/// Splits remote directory entries into pages whose full `RpcResponse` JSON size fits `budget`.
pub(super) fn page_dir_files(
    files: Vec<DirectoryFile>,
    budget: usize,
) -> Result<Vec<Vec<DirectoryFile>>, CatalogError> {
    let empty_reply = HostToCoordinator::RpcResponse {
        call_id: u64::MAX,
        result: HostRpcResult::TaskDirectoryPage {
            files: Vec::new(),
            next_page: Some(u32::MAX),
        },
    };
    let overhead = serde_json::to_vec(&empty_reply)
        .map_err(|error| CatalogError::Storage(error.to_string()))?
        .len();
    let mut pages = Vec::new();
    let mut current = Vec::new();
    let mut used = overhead;
    for entry in files {
        let item_size = serde_json::to_vec(&entry)
            .map_err(|error| CatalogError::Storage(error.to_string()))?
            .len();
        let single_size = overhead.saturating_add(item_size);
        if single_size > budget {
            return Err(CatalogError::Invalid(format!(
                "remote directory entry `{}` exceeds the {budget}-byte page limit",
                entry.path
            )));
        }
        let added = match current.is_empty() {
            true => item_size,
            false => item_size.saturating_add(1),
        };
        if !current.is_empty() && used.saturating_add(added) > budget {
            pages.push(std::mem::take(&mut current));
            used = single_size;
        } else {
            used = used.saturating_add(added);
        }
        current.push(entry);
    }
    if !current.is_empty() {
        pages.push(current);
    }
    Ok(pages)
}

/// Reads one stored page of exact-version child files for a remote directory output of a run.
#[derive(Debug, PartialEq)]
pub struct DirPageOperation {
    run_id: Ulid,
    token: String,
    page: u32,
}

impl DirPageOperation {
    pub fn new(run_id: Ulid, token: String, page: u32) -> Self {
        Self {
            run_id,
            token,
            page,
        }
    }
}

impl Operation for DirPageOperation {
    type Output = HostRpcResult;
    type Error = CatalogError;

    fn first(&mut self) -> TaskNext {
        let mut parts = self.token.split(':');
        let parsed = match (parts.next(), parts.next(), parts.next(), parts.next()) {
            (Some(task), Some(attempt), Some(index), None) => (
                task.parse::<u64>().ok(),
                attempt.parse::<u32>().ok(),
                index.parse::<u32>().ok(),
            ),
            _ => (None, None, None),
        };
        let (Some(task_id), Some(attempt), Some(output_index)) = parsed else {
            return Ok(Next::Done(HostRpcResult::Failed(ContractError::invalid(
                "invalid remote directory manifest token",
            ))));
        };
        let key = dir_page_key(self.run_id, task_id, attempt, output_index, self.page);
        Ok(Next::Call(IoCall::Read(vec![(RUN_LOG_KEYSPACE, key)])))
    }

    fn next(&mut self, result: IoResult) -> TaskNext {
        let Some(bytes) = result.value()? else {
            return Ok(Next::Done(HostRpcResult::Failed(ContractError::NotFound {
                message: "remote directory page not found".into(),
            })));
        };
        let stored: StoredDirPage = serde_json::from_slice(&bytes)
            .map_err(|error| CatalogError::Storage(error.to_string()))?;
        Ok(Next::Done(HostRpcResult::TaskDirectoryPage {
            files: stored.files,
            next_page: stored.next_page,
        }))
    }
}
