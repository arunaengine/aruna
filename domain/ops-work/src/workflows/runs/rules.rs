//! The storage rules a run holds, which every file it writes takes over: their check against the
//! node of the run, at the start for all of its inputs and later before a file is read.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{BLOB_VERSIONS_KEYSPACE, S3_BUCKET_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::workflow_run::{WorkflowRunRecord, run_key};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::{
    MAX_POLICY_REFS, PlacementPolicyError, PlacementPolicyRef,
};
use aruna_core::structs::storage::blob::{BlobVersion, BlobVersionState, BucketInfo, VersionKey};
use aruna_core::structs::storage::link::LinkTarget;
use aruna_core::types::GroupId;
use aruna_ops_identity::placement::policy::gate::{
    GateContext, GateContextError, GateOperation, PolicyGateError, PolicyGateOutcome,
    gate_decision, union_refs, write_gate,
};
use aruna_ops_identity::placement::policy::read::ReadPolicyError;
use tracing::warn;
use ulid::Ulid;

use super::data::{ObjectAccessOperation, address_of, bucket_answer};
use super::{RunChange, changed, start_call};
use crate::workflows::CatalogError;

/// What brings the rules of a resumed run into the next one.
pub(crate) const RESUMED_FILE: &str = "a file that the resumed run read";

/// What brings rules into a run, as a refusal names it, with the rules.
pub(crate) type Carrier = (String, Vec<PlacementPolicyRef>);

/// Checks that all rules together let files stay on this node in a bucket of the group.
#[derive(Debug, PartialEq)]
pub(crate) struct CheckRulesOperation {
    node: (NodeId, RealmId),
    group_id: GroupId,
    carriers: Vec<Carrier>,
    rules: Vec<PlacementPolicyRef>,
    now_ms: u64,
    deciding: bool,
}

type CheckNext = Result<Next<()>, CatalogError>;

impl Operation for CheckRulesOperation {
    type Output = ();
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> CheckNext {
        self.rules = join_carriers(&self.carriers)?;
        if self.rules.is_empty() {
            return Ok(Next::Done(()));
        }
        let gate = GateOperation::new(self.node.1, self.now_ms);
        Ok(Next::Call(IoCall::child(gate)))
    }

    fn next(&mut self, result: IoResult) -> CheckNext {
        if std::mem::replace(&mut self.deciding, true) {
            let outcome = result.child::<PolicyGateOutcome, ReadPolicyError>()?;
            let decided = outcome.map_err(PolicyGateError::from);
            let decided = decided.and_then(gate_decision);
            return decided.map(Next::Done).map_err(|error| self.refusal(error));
        }
        let context = result.child::<Option<GateContext>, GateContextError>()?;
        let context = context.map_err(|error| CatalogError::Storage(error.to_string()))?;
        match write_gate(context.as_ref(), &self.rules, Some(self.group_id)) {
            Ok(Some(gate)) => Ok(Next::Call(IoCall::child(gate))),
            Ok(None) => Ok(Next::Done(())),
            Err(error) => Err(self.refusal(error)),
        }
    }

    fn expected_error(error: &CatalogError) -> bool {
        matches!(error, CatalogError::StorageRules(_))
    }
}

impl CheckRulesOperation {
    pub(crate) fn new(node: (NodeId, RealmId), group_id: GroupId, carriers: Vec<Carrier>) -> Self {
        Self {
            node,
            group_id,
            carriers,
            rules: Vec::new(),
            now_ms: 0,
            deciding: false,
        }
    }

    fn refusal(&self, error: PolicyGateError) -> CatalogError {
        let name = |rule: Option<&Ulid>| {
            let holds = |rules: &[PlacementPolicyRef]| match rule {
                Some(rule) => rules.iter().any(|known| known.policy_id == *rule),
                None => !rules.is_empty(),
            };
            let found = self.carriers.iter().filter(|(_, rules)| holds(rules));
            let found = found.min_by_key(|(name, _)| name == RESUMED_FILE);
            found.map_or("a file of the run", |(name, _)| name)
        };
        refusal(self.node.0, name, error)
    }
}

/// A file version of this node that a new run gets, by the name a refusal gives it.
type NamedVersion = (String, VersionKey);

#[derive(Debug, PartialEq)]
enum StartStep {
    Versions(Vec<NamedVersion>),
    Target(NamedVersion),
    Check,
}

/// Collects the rules of the files a new run gets and checks them against this node together with
/// the rules of the output bucket. Answers all these rules, which the run starts with.
#[derive(Debug, PartialEq)]
pub(crate) struct StartRulesOperation {
    auth: AuthContext,
    node: (NodeId, RealmId),
    group_id: GroupId,
    /// The output bucket with its rules, which each file in it gets anyway.
    bucket: Carrier,
    carriers: Vec<Carrier>,
    files: Vec<NamedVersion>,
    /// Targets of links, which count only when the caller may read them.
    targets: Vec<NamedVersion>,
    linked: BTreeSet<Ulid>,
    rules: Vec<PlacementPolicyRef>,
    step: StartStep,
}

type StartNext = Result<Next<Vec<PlacementPolicyRef>>, CatalogError>;

impl Operation for StartRulesOperation {
    type Output = Vec<PlacementPolicyRef>;
    type Error = CatalogError;

    fn first(&mut self) -> StartNext {
        self.next_files()
    }

    fn next(&mut self, result: IoResult) -> StartNext {
        match std::mem::replace(&mut self.step, StartStep::Check) {
            StartStep::Versions(files) => {
                for ((name, _), row) in files.into_iter().zip(result.values()?) {
                    if let Some(row) = row {
                        self.read_version(name, BlobVersion::from_bytes(&row)?);
                    }
                }
                self.next_files()
            }
            StartStep::Target(target) => {
                match bucket_answer(result) {
                    Ok(_) => self.files.push(target),
                    Err(CatalogError::Forbidden | CatalogError::NotFound) => {}
                    Err(error) => return Err(error),
                }
                self.next_files()
            }
            StartStep::Check => {
                result.child::<(), CatalogError>()??;
                Ok(Next::Done(std::mem::take(&mut self.rules)))
            }
        }
    }

    fn expected_error(error: &CatalogError) -> bool {
        CheckRulesOperation::expected_error(error)
    }
}

impl StartRulesOperation {
    pub(crate) fn new(
        auth: &AuthContext,
        node: (NodeId, RealmId),
        (group_id, bucket): (GroupId, Carrier),
        carriers: Vec<Carrier>,
    ) -> Self {
        Self {
            auth: auth.clone(),
            node,
            group_id,
            bucket,
            carriers,
            files: Vec::new(),
            targets: Vec::new(),
            linked: BTreeSet::new(),
            rules: Vec::new(),
            step: StartStep::Check,
        }
    }

    /// Adds the exact file versions of this node whose rules are read.
    pub(crate) fn with_files(mut self, files: Vec<VersionKey>) -> Self {
        let named = files.into_iter().map(|file| (file_name(&file), file));
        self.files = named.collect();
        self
    }

    /// Whether nothing could bring a rule, so that a run needs no check.
    pub(crate) fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.bucket.1.is_empty()
            && self.carriers.iter().all(|(_, rules)| rules.is_empty())
    }

    /// Reads the versions of the known files, then checks the next link target, then all rules.
    fn next_files(&mut self) -> StartNext {
        if !self.files.is_empty() {
            let files = std::mem::take(&mut self.files);
            let mut reads = Vec::with_capacity(files.len());
            for (_, file) in &files {
                reads.push((BLOB_VERSIONS_KEYSPACE, file.to_bytes()?.into()));
            }
            self.step = StartStep::Versions(files);
            return Ok(Next::Call(IoCall::Read(reads)));
        }
        if let Some((name, target)) = self.targets.pop() {
            let object = (target.bucket.as_str(), target.key.as_str());
            let access =
                ObjectAccessOperation::new(&self.auth, self.node.0, object, Permission::READ);
            self.step = StartStep::Target((name, target));
            return Ok(Next::Call(IoCall::child(access)));
        }
        self.carriers.push(self.bucket.clone());
        self.rules = join_carriers(&self.carriers)?;
        self.step = StartStep::Check;
        let carriers = std::mem::take(&mut self.carriers);
        let check = CheckRulesOperation::new(self.node, self.group_id, carriers);
        Ok(Next::Call(IoCall::child(check)))
    }

    /// Keeps the rules of a version. A link also leads to its target: one on this node is read next,
    /// one on another node counts when the run reads it.
    fn read_version(&mut self, name: String, version: BlobVersion) {
        let source = match &version.state {
            BlobVersionState::Reference { source, .. } => Some(source),
            BlobVersionState::Materialized { source, .. }
            | BlobVersionState::PendingContent { source, .. } => source.as_ref(),
            BlobVersionState::Deleted => return,
        };
        let target = source.and_then(|source| LinkTarget::of(source, self.node.1));
        self.carriers
            .push((name.clone(), version.placement_policies.clone()));
        if let Some(LinkTarget { arn, .. }) = target
            && arn.node_id == self.node.0
            && self.linked.insert(arn.version)
        {
            let target = VersionKey::new(arn.bucket, arn.key, arn.version);
            self.targets.push((name, target));
        }
    }
}

#[derive(Debug, PartialEq)]
enum AddStep {
    Stored,
    Check,
    Change,
}

/// Adds the rules of files to the set of a going run before the run sees any of their content, and
/// refuses the files when this node may not keep them all. Answers the set as it is then stored.
#[derive(Debug, PartialEq)]
pub(crate) struct AddRulesOperation {
    run: WorkflowRunRecord,
    files: Vec<Carrier>,
    /// The rules of all these files.
    rules: Vec<PlacementPolicyRef>,
    step: AddStep,
}

type AddNext = Result<Next<Vec<PlacementPolicyRef>>, CatalogError>;

impl Operation for AddRulesOperation {
    type Output = Vec<PlacementPolicyRef>;
    type Error = CatalogError;

    fn first(&mut self) -> AddNext {
        self.rules = join_carriers(&self.files)?;
        let mut reads = vec![(WORKFLOW_RUN_KEYSPACE, run_key(self.run.run_id))];
        if let Some(output) = self.run.output.as_ref() {
            reads.push((S3_BUCKET_KEYSPACE, output.bucket.as_bytes().into()));
        }
        self.step = AddStep::Stored;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> AddNext {
        match std::mem::replace(&mut self.step, AddStep::Change) {
            AddStep::Stored => {
                let mut rows = result.values()?.into_iter();
                let run = rows.next().flatten().ok_or(CatalogError::NotFound)?;
                let known = WorkflowRunRecord::from_bytes(&run)?.storage_rules;
                if self.rules.iter().all(|rule| known.contains(rule)) {
                    return Ok(Next::Done(known));
                }
                let bucket = (rows.next().flatten())
                    .map(|row| BucketInfo::from_bytes(&row))
                    .transpose()?;
                let mut carriers = std::mem::take(&mut self.files);
                carriers.push(("a file that the run read before".to_owned(), known));
                if let (Some(info), Some(output)) = (bucket, &self.run.output) {
                    carriers.push((bucket_name(&output.bucket), info.placement_policies));
                }
                let node = (self.run.node_id, self.run.realm_id);
                self.step = AddStep::Check;
                let check = CheckRulesOperation::new(node, self.run.group_id, carriers);
                Ok(Next::Call(IoCall::child(check)))
            }
            AddStep::Check => {
                result.child::<(), CatalogError>()??;
                let change = RunChange::Rules(std::mem::take(&mut self.rules));
                let (run_id, attempt) = (self.run.run_id, Some(self.run.attempts));
                Ok(Next::Call(start_call(run_id, attempt, vec![change])))
            }
            AddStep::Change => Ok(Next::Done(changed(result)?.storage_rules)),
        }
    }

    fn expected_error(error: &CatalogError) -> bool {
        CheckRulesOperation::expected_error(error)
    }
}

impl AddRulesOperation {
    pub(crate) fn new(run: &WorkflowRunRecord, files: Vec<Carrier>) -> Self {
        Self {
            run: run.clone(),
            files,
            rules: Vec::new(),
            step: AddStep::Stored,
        }
    }

    /// The check of files before their content is read; `None` when the run holds their rules.
    pub(crate) fn before(run: &WorkflowRunRecord, files: Vec<Carrier>) -> Option<IoCall> {
        let mut rules = files.iter().flat_map(|(_, rules)| rules);
        let known = rules.all(|rule| run.storage_rules.contains(rule));
        (!known).then(|| IoCall::child(Self::new(run, files)))
    }
}

/// The reason with the file, the rule and the node, and what the caller can do about it. `name`
/// says what brings a rule into the run, or any rule at all.
pub(crate) fn refusal<'a>(
    node: NodeId,
    name: impl Fn(Option<&Ulid>) -> &'a str,
    error: PolicyGateError,
) -> CatalogError {
    let carried = |rule: Option<&Ulid>| match rule {
        // Who resumes a run may not know the file, so its rule stays unnamed too.
        Some(rule) if name(Some(rule)) == RESUMED_FILE => {
            format!("{RESUMED_FILE} has a storage rule")
        }
        Some(rule) => format!("{} has the storage rule {rule}", name(Some(rule))),
        None => format!("{} has storage rules", name(None)),
    };
    let way_out = "write the results to a bucket on a node that all rules allow, or run the \
                   workflow without that file";
    match error {
        PolicyGateError::Denied { policy_ids } => CatalogError::StorageRules(format!(
            "{}, which does not allow node {node}, where the run keeps its files; {way_out}",
            carried(policy_ids.first())
        )),
        PolicyGateError::ForeignPolicy { policy_id } => CatalogError::StorageRules(format!(
            "{} of another group, which allows no files in the buckets of this group on node \
             {node}; run the workflow in the group of the rule, or without that file",
            carried(Some(&policy_id))
        )),
        PolicyGateError::NoSubject => CatalogError::StorageRules(format!(
            "{}, and node {node} takes no files with storage rules; {way_out}",
            carried(None)
        )),
        // Other callers pass these reasons on, also to visitors, so they name no file or rule.
        PolicyGateError::Unavailable { policy_ids } => {
            warn!(
                ?policy_ids,
                "storage rules of a workflow run could not be loaded"
            );
            CatalogError::Unavailable(format!(
                "node {node} could not load a storage rule of the files of the run; try again later"
            ))
        }
        PolicyGateError::AdmissionStopped => CatalogError::Unavailable(format!(
            "node {node} takes no files with storage rules right now; try again later"
        )),
        error => CatalogError::Storage(error.to_string()),
    }
}

/// The answer of a [`StartRulesOperation`] or [`AddRulesOperation`] child.
pub(crate) fn rules_answer(result: IoResult) -> Result<Vec<PlacementPolicyRef>, CatalogError> {
    result.child::<Vec<PlacementPolicyRef>, CatalogError>()?
}

/// How a refusal names the output bucket of a run.
pub(crate) fn bucket_name(bucket: &str) -> String {
    format!("the output bucket {bucket}")
}

/// Joins rules file by file, so that any number of files may share the same rules.
pub(crate) fn join_rules(
    known: &[PlacementPolicyRef],
    more: &[PlacementPolicyRef],
) -> Result<Vec<PlacementPolicyRef>, CatalogError> {
    union_refs(known, more).map_err(|error| match error {
        PolicyGateError::Policy(PlacementPolicyError::RefCount) => {
            CatalogError::StorageRules(format!(
                "the files of the run have more than {MAX_POLICY_REFS} different storage rules, \
                 which no file can hold together; run the workflow with fewer of these files"
            ))
        }
        error => CatalogError::StorageRules(format!("the storage rules do not fit: {error}")),
    })
}

fn join_carriers(carriers: &[Carrier]) -> Result<Vec<PlacementPolicyRef>, CatalogError> {
    (carriers.iter()).try_fold(Vec::new(), |joined, (_, rules)| join_rules(&joined, rules))
}

fn file_name(file: &VersionKey) -> String {
    format!("the file {}", address_of(&file.bucket, &file.key, None))
}

#[cfg(test)]
#[path = "rules_tests.rs"]
mod tests;
