//! Serves authoritative workflow run verification verdicts to sync-eligible realm executors.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::metadata::protocol::MetadataReadError;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::input::TaskSecretBinding;
use aruna_core::structs::execution::workflow_run::WorkflowRunAuth;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::GroupId;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use ulid::Ulid;

use super::super::{read_run, run_answer};
use super::record_holders;

#[derive(Debug, PartialEq)]
enum ServeRunStep {
    Config,
    Read(Box<RealmConfigDocument>),
}

/// Serves a constant-size authoritative workflow run verdict to a sync-eligible realm executor
/// verifying vault secret bindings before release.
#[derive(Debug, PartialEq)]
pub struct ServeRunOperation {
    peer: NodeId,
    local: (NodeId, RealmId),
    run_id: Ulid,
    group_id: GroupId,
    bindings: Vec<TaskSecretBinding>,
    step: ServeRunStep,
}

impl ServeRunOperation {
    pub fn new(
        peer: NodeId,
        local: (NodeId, RealmId),
        run_id: Ulid,
        group_id: GroupId,
        bindings: Vec<TaskSecretBinding>,
    ) -> Self {
        Self {
            peer,
            local,
            run_id,
            group_id,
            bindings,
            step: ServeRunStep::Config,
        }
    }
}

impl Operation for ServeRunOperation {
    type Output = Option<WorkflowRunAuth>;
    type Error = MetadataReadError;

    fn first(&mut self) -> Result<Next<Self::Output>, MetadataReadError> {
        let read = GetConfigOperation::new(self.local.1);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, MetadataReadError> {
        match std::mem::replace(&mut self.step, ServeRunStep::Config) {
            ServeRunStep::Config => {
                let config = result
                    .child::<RealmConfigDocument, GetConfigError>()
                    .map_err(|_| MetadataReadError::Unavailable)?
                    .map_err(|_| MetadataReadError::Unavailable)?;
                if !config
                    .node_kind(&self.peer)
                    .is_some_and(|kind| kind.is_sync_eligible())
                {
                    return Err(MetadataReadError::Forbidden);
                }
                self.step = ServeRunStep::Read(Box::new(config));
                Ok(Next::Call(read_run(self.run_id)))
            }
            ServeRunStep::Read(config) => {
                let Some(record) =
                    run_answer(result).map_err(|_| MetadataReadError::Unavailable)?
                else {
                    return Ok(Next::Done(None));
                };
                let authoritative = record.node_id == self.local.0
                    || record_holders(&config, self.group_id, record.node_id)
                        .contains(&self.local.0);
                if record.realm_id != self.local.1
                    || record.group_id != self.group_id
                    || record.local_only
                    || !authoritative
                {
                    return Ok(Next::Done(None));
                }
                let bindings_match = self.bindings.iter().all(|binding| {
                    binding.workflow_id == record.workflow_id
                        && record.secrets.values().any(|bound| {
                            bound.scope == binding.scope
                                && bound.name == binding.name
                                && bound.field == binding.field
                        })
                });
                Ok(Next::Done(Some(WorkflowRunAuth {
                    realm_id: record.realm_id,
                    group_id: record.group_id,
                    workflow_id: record.workflow_id,
                    created_by: record.created_by,
                    local_only: record.local_only,
                    bindings_match,
                })))
            }
        }
    }

    fn expected_error(error: &MetadataReadError) -> bool {
        matches!(error, MetadataReadError::Forbidden)
    }
}
