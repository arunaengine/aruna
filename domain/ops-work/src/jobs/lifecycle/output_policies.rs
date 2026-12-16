//! Checks every bucket a run writes into and reads its placement policies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::job_request;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::input::{ExecutionSpec, OutputDestination};
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::types::GroupId;

use crate::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
use aruna_core::job_request::SubmitJobError;

/// The placement refs of every bucket the run writes into; all live on the ingress node and in
/// the execution's group, and the writer may write each of them.
#[derive(Debug, PartialEq)]
pub(super) struct OutputPoliciesOperation {
    group_id: GroupId,
    local: NodeId,
    /// `None` for a plugin task, whose install grants decide its outputs.
    writer: Option<OutputWriter>,
    /// Buckets still to read, the next one last.
    buckets: Vec<String>,
    policies: Vec<PlacementPolicyRef>,
    misplaced: bool,
}

type OutputsNext = Result<Next<Vec<PlacementPolicyRef>>, SubmitJobError>;

impl OutputPoliciesOperation {
    pub(super) fn new(spec: &ExecutionSpec, local: NodeId, writer: Option<OutputWriter>) -> Self {
        // A run area output binds where the job executes, so only named buckets are read here.
        let misplaced = (spec.file_outputs.iter()).any(|output| match &output.destination {
            OutputDestination::S3 { .. } => output.destination_node_id != Some(local),
            OutputDestination::RunArea { .. } => output.destination_node_id.is_some(),
        });
        let mut buckets: BTreeSet<String> = (spec.file_outputs.iter())
            .filter_map(|output| match &output.destination {
                OutputDestination::S3 { bucket, .. } => Some(bucket.clone()),
                OutputDestination::RunArea { .. } => None,
            })
            .collect();
        let (mode, workspace) = job_request::workspace_of(spec);
        if mode == WorkspaceMode::Existing
            && let Some(bucket) = workspace
        {
            buckets.insert(bucket);
        }
        Self {
            group_id: spec.group_id,
            local,
            writer,
            buckets: buckets.into_iter().rev().collect(),
            policies: Vec::new(),
            misplaced,
        }
    }

    fn ask(&mut self) -> OutputsNext {
        let Some(bucket) = self.buckets.pop() else {
            let policies = PlacementPolicyRef::canonical_set(&self.policies)
                .map_err(|error| SubmitJobError::InvalidWorkspace(error.to_string()))?;
            return Ok(Next::Done(policies));
        };
        let scope = (self.group_id, self.local);
        let check = OutputAccessOperation::new(self.writer.clone(), scope, &bucket);
        Ok(Next::Call(IoCall::child(check)))
    }
}

impl Operation for OutputPoliciesOperation {
    type Output = Vec<PlacementPolicyRef>;
    type Error = SubmitJobError;

    fn first(&mut self) -> OutputsNext {
        if self.misplaced {
            return Err(SubmitJobError::InvalidWorkspace(
                "output destination endpoint is invalid".to_string(),
            ));
        }
        self.ask()
    }

    fn next(&mut self, result: IoResult) -> OutputsNext {
        let info = result.child::<BucketInfo, OutputAccessError>()??;
        self.policies.extend(info.placement_policies);
        self.ask()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::records::{REALM, node, payload, user};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::execution::job::input::OutputSelection;
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_core::structs::storage::format::Compression;
    use aruna_ops_identity::auth::error::AuthorizeError;

    fn spec(buckets: &[&str], destination: NodeId) -> ExecutionSpec {
        let mut spec = payload();
        spec.file_outputs = buckets
            .iter()
            .map(|bucket| OutputSelection {
                container_path: "/out".to_string(),
                path_prefix: None,
                destination_node_id: Some(destination),
                destination: OutputDestination::S3 {
                    bucket: bucket.to_string(),
                    key: "key".to_string(),
                },
                name: None,
                description: None,
            })
            .collect();
        spec
    }

    fn writer() -> Option<OutputWriter> {
        Some(OutputWriter::submitter(AuthContext::new(user(), REALM)))
    }

    fn bucket(group_id: GroupId) -> Result<BucketInfo, OutputAccessError> {
        Ok(BucketInfo {
            group_id,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: user(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        })
    }

    fn answer(result: Result<BucketInfo, OutputAccessError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn checks(spec: &ExecutionSpec, bucket: &str) -> OutputsNext {
        let scope = (spec.group_id, node(1));
        let check = OutputAccessOperation::new(writer(), scope, bucket);
        Ok(Next::Call(IoCall::child(check)))
    }

    // Each distinct bucket, the workspace among them, is checked once for the writer; an output on
    // another node is refused before any check.
    #[test]
    fn checks_each_bucket() {
        let mut spec = spec(&["b", "a", "b"], node(1));
        let workspace = Some("c".to_string());
        job_request::store_workspace(&mut spec, WorkspaceMode::Existing, workspace).unwrap();
        let mut operation = OutputPoliciesOperation::new(&spec, node(1), writer());
        assert_eq!(operation.first(), checks(&spec, "a"));
        let second = operation.next(answer(bucket(spec.group_id)));
        assert_eq!(second, checks(&spec, "b"));
        let third = operation.next(answer(bucket(spec.group_id)));
        assert_eq!(third, checks(&spec, "c"));
        assert_eq!(
            operation.next(answer(bucket(spec.group_id))),
            Ok(Next::Done(Vec::new()))
        );

        let mut elsewhere = OutputPoliciesOperation::new(&spec, node(2), writer());
        assert!(matches!(
            elsewhere.first(),
            Err(SubmitJobError::InvalidWorkspace(_))
        ));
    }

    // A missing bucket is the submitter's error, a denied write refuses the submitter, and a
    // check without a verdict is retryable.
    #[test]
    fn maps_bucket_refusals() {
        let spec = spec(&["a"], node(1));
        let started = || {
            let mut operation = OutputPoliciesOperation::new(&spec, node(1), writer());
            operation.first().expect("bucket check");
            operation
        };
        let missing = OutputAccessError::NotFound("a".to_string());
        assert_eq!(
            started().next(answer(Err(missing))),
            Err(SubmitJobError::InvalidWorkspace(
                "s3://a: output bucket not found".to_string()
            ))
        );
        let (bucket, source) = ("a".to_string(), AuthorizeError::PermissionDenied);
        let path = "/realm/g/group/data/node/a".to_string();
        let denied = OutputAccessError::Denied {
            bucket,
            path,
            source,
        };
        assert_eq!(
            started().next(answer(Err(denied))),
            Err(SubmitJobError::OutputDenied("s3://a".to_string()))
        );
        let source = AuthorizeError::CheckFailed("unread".to_string());
        let path = "/realm/g/group/data/node/a".to_string();
        let failed = OutputAccessError::Check { path, source };
        assert!(matches!(
            started().next(answer(Err(failed))),
            Err(SubmitJobError::PlacementUnavailable(_))
        ));
    }
}
