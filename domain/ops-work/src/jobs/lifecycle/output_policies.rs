//! Checks every bucket a run writes into and reads its placement policies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::job_request;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::input::{
    ExecutionSpec, OutputDestination, parse_workflow_rules,
};
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::types::GroupId;

use crate::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
use aruna_core::job_request::SubmitJobError;
use aruna_ops_identity::placement::policy::gate::union_refs;

/// The placement refs of the workflow run and of every bucket the job writes into; all buckets
/// live on the ingress node and in the execution's group, and the writer may write each of them.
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
    /// The refs of the workflow run could not be read.
    malformed: bool,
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
        let rules = parse_workflow_rules(&spec.tags);
        Self {
            group_id: spec.group_id,
            local,
            writer,
            buckets: buckets.into_iter().rev().collect(),
            malformed: rules.is_err(),
            policies: rules.unwrap_or_default(),
            misplaced,
        }
    }

    fn ask(&mut self) -> OutputsNext {
        let Some(bucket) = self.buckets.last() else {
            return Ok(Next::Done(std::mem::take(&mut self.policies)));
        };
        let scope = (self.group_id, self.local);
        let check = OutputAccessOperation::new(self.writer.clone(), scope, bucket);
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
        if self.malformed {
            return Err(SubmitJobError::InvalidWorkspace(
                "the storage rules of the workflow run are malformed".to_string(),
            ));
        }
        self.ask()
    }

    fn next(&mut self, result: IoResult) -> OutputsNext {
        let info = result.child::<BucketInfo, OutputAccessError>()??;
        let bucket = self.buckets.pop().unwrap_or_default();
        // The receiver of a plugin task cannot write names that another node coordinates.
        if self.writer.is_none() && info.distribution.is_some() {
            return Err(SubmitJobError::InvalidWorkspace(format!(
                "s3://{bucket} is a distributed bucket, which takes no result of a plugin task; \
                 choose an ordinary bucket"
            )));
        }
        self.policies = union_refs(&self.policies, &info.placement_policies)
            .map_err(|error| SubmitJobError::InvalidWorkspace(error.to_string()))?;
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

    // The receiver of a plugin task cannot write names that another node coordinates, so its result
    // would be lost at the end.
    #[test]
    fn plugin_output_refused() {
        use aruna_ops_data::distribution::test_record::{binding, record};

        let spec = spec(&["lake"], node(1));
        for (writer, refused) in [(None, true), (writer(), false)] {
            let mut operation = OutputPoliciesOperation::new(&spec, node(1), writer);
            operation.first().expect("bucket check");
            let mut info = bucket(spec.group_id).unwrap();
            info.distribution = Some(binding(&record(true).0, 1, 5));
            let answer = operation.next(answer(Ok(info)));
            assert_eq!(
                matches!(&answer, Err(SubmitJobError::InvalidWorkspace(why)) if why.contains("s3://lake")),
                refused,
                "{answer:?}"
            );
        }
    }

    // The rules of the workflow run count beside those of each bucket, so no node is planned that
    // they leave out; a tag that holds no rules refuses the job.
    #[test]
    fn starts_with_rules() {
        use aruna_core::structs::execution::job::input::{
            WORKFLOW_RULES_TAG, encode_workflow_rules,
        };

        let rule = |seed: u8| PlacementPolicyRef {
            policy_id: ulid::Ulid::from_bytes([seed; 16]),
            digest: [seed; 32],
        };
        let mut spec = spec(&["a"], node(1));
        let run = encode_workflow_rules(&[rule(2)]).unwrap();
        spec.tags.insert(WORKFLOW_RULES_TAG.to_string(), run);
        let mut operation = OutputPoliciesOperation::new(&spec, node(1), writer());
        operation.first().expect("bucket check");
        let mut info = bucket(spec.group_id).unwrap();
        info.placement_policies = vec![rule(1)];
        assert_eq!(
            operation.next(answer(Ok(info))),
            Ok(Next::Done(vec![rule(1), rule(2)]))
        );

        let broken = "no list".to_string();
        spec.tags.insert(WORKFLOW_RULES_TAG.to_string(), broken);
        let mut operation = OutputPoliciesOperation::new(&spec, node(1), writer());
        assert!(matches!(
            operation.first(),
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
