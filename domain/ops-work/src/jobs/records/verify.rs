//! Builds the local holder view and evidence plan one job record is judged against.
//! Every input comes from this node's own replicated state, never from a relay.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::id::NodeId;
use aruna_core::structs::execution::job::family::{
    ExecutionOutputRecord, ExecutionReceipt, ExecutionUpdate, HolderView, JobFamilyId,
    JobFamilyRecord, JobRecordContext, JobRecordKey, JobRecordKind, LaunchIntent, LocalExecution,
    LogicalJobSpec, WitnessBudgetRecord,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::record_keys::{budget_key, id_key};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::PlacementRef;
use ulid::Ulid;

use aruna_core::placement::retained_departing_holder;
use aruna_core::placement::transition::activation_holders;

/// The authenticated local view records of one family are judged against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FamilyView {
    pub realm_id: RealmId,
    pub family: JobFamilyId,
    pub placement: PlacementRef,
    members: Vec<NodeId>,
    holders: Vec<NodeId>,
    /// Members a cutover took the bucket from that have not reported it drained yet.
    former: Vec<NodeId>,
    /// The holder or former holder that hands over the record judged now.
    voucher: Option<NodeId>,
}

impl FamilyView {
    /// Fail-closed derivation: `None` means this node cannot judge authority yet,
    /// because placement, activation, or membership is unavailable or conflicted.
    /// An empty view would reject holder-authored records instead of retrying them.
    pub fn resolve(
        config: &RealmConfigDocument,
        realm_id: RealmId,
        family: JobFamilyId,
    ) -> Option<Self> {
        let placement = config.family_placement(family.submission_id).ok()?;
        let strategy = config.strategy(&placement.strategy_id)?;
        let holders = activation_holders(config, strategy, &placement)?;
        let members = config.sync_eligible_nodes().ok()?;
        if holders.is_empty() || members.is_empty() {
            return None;
        }
        let former = (members.iter().copied())
            .filter(|node_id| !holders.contains(node_id))
            .filter(|node_id| retained_departing_holder(config, &placement, *node_id))
            .collect();
        Some(Self {
            realm_id,
            family,
            placement,
            members,
            holders,
            former,
            voucher: None,
        })
    }

    /// This view for a record `sender` hands over. The word of a node that neither holds the
    /// bucket nor is named by a cutover changes nothing.
    pub fn handed_by(self, sender: Option<NodeId>) -> Self {
        let voucher = sender.filter(|sender| self.holds(*sender) || self.departed(*sender));
        Self { voucher, ..self }
    }

    /// Whether a former holder hands over the record judged now.
    pub fn former_sender(&self) -> bool {
        self.voucher.is_some_and(|voucher| self.departed(voucher))
    }

    /// Whether a cutover took the bucket from this member, which still hands its records over.
    pub fn departed(&self, node_id: NodeId) -> bool {
        self.former.contains(&node_id)
    }

    pub fn holders(&self) -> &[NodeId] {
        &self.holders
    }

    pub fn holds(&self, node_id: NodeId) -> bool {
        self.holders.contains(&node_id) && self.members.contains(&node_id)
    }

    pub fn is_member(&self, node_id: NodeId) -> bool {
        self.members.contains(&node_id)
    }

    pub fn context<'a>(
        &'a self,
        evidence: Evidence<'a>,
        local: Option<&'a LocalExecution>,
    ) -> JobRecordContext<'a> {
        JobRecordContext {
            realm_id: self.realm_id,
            family: self.family,
            placement: self.placement,
            view: HolderView {
                members: &self.members,
                holders: &self.holders,
                vouched: self.voucher.is_some(),
            },
            spec: evidence.spec,
            budget: evidence.budget,
            launch: evidence.launch,
            receipt: evidence.receipt,
            previous_update: evidence.previous_update,
            output: evidence.output,
            local,
        }
    }
}

/// Predecessor records one candidate is verified against. Every field is a
/// record this node already stored as authentic.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Evidence<'a> {
    pub spec: Option<&'a LogicalJobSpec>,
    pub budget: Option<&'a WitnessBudgetRecord>,
    pub launch: Option<&'a LaunchIntent>,
    pub receipt: Option<&'a ExecutionReceipt>,
    pub previous_update: Option<&'a ExecutionUpdate>,
    pub output: Option<&'a ExecutionOutputRecord>,
}

/// The predecessor rows one set of candidates must be judged against. A key is
/// derived wherever the successor's signed identity addresses its predecessor
/// exactly; otherwise a whole kind is scanned, which must run to completion.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct EvidencePlan {
    pub keys: BTreeSet<JobRecordKey>,
    pub kinds: BTreeSet<JobRecordKind>,
}

impl EvidencePlan {
    /// Adds what one candidate needs. This mirrors [`EvidenceSet::select`]:
    /// every predecessor selection may consult must be loadable from here.
    pub fn extend(&mut self, record: &JobFamilyRecord) {
        let family = record.family();
        match record {
            JobFamilyRecord::Spec(_) => {}
            JobFamilyRecord::Claim(claim) => {
                self.keys.insert(id_key(
                    &family,
                    JobRecordKind::Spec,
                    claim.job_id.to_bytes(),
                    0,
                ));
            }
            JobFamilyRecord::Cancel(cancel) => {
                self.keys.insert(id_key(
                    &family,
                    JobRecordKind::Spec,
                    cancel.job_id.to_bytes(),
                    0,
                ));
            }
            // The spec is selected by its digest, which no record key carries.
            JobFamilyRecord::Budget(_) => {
                self.kinds.insert(JobRecordKind::Spec);
            }
            // A receipt is keyed by its execution, so the one that stores this
            // launch is found only by reading every receipt of the family.
            JobFamilyRecord::Launch(launch) => {
                self.kinds.insert(JobRecordKind::Spec);
                self.kinds.insert(JobRecordKind::Receipt);
                self.keys
                    .insert(budget_key(&family, launch.scheduler_node_id));
            }
            JobFamilyRecord::Receipt(receipt) => {
                self.keys.insert(id_key(
                    &family,
                    JobRecordKind::Launch,
                    receipt.launch_id.to_bytes(),
                    0,
                ));
            }
            JobFamilyRecord::Update(update) => {
                self.keys.insert(id_key(
                    &family,
                    JobRecordKind::Receipt,
                    update.execution_id.to_bytes(),
                    0,
                ));
                if let Some(sequence) = update.sequence.checked_sub(1) {
                    self.keys.insert(id_key(
                        &family,
                        JobRecordKind::Update,
                        update.execution_id.to_bytes(),
                        sequence,
                    ));
                }
            }
            JobFamilyRecord::Output(output) => {
                self.keys.insert(id_key(
                    &family,
                    JobRecordKind::Receipt,
                    output.execution_id.to_bytes(),
                    0,
                ));
            }
            JobFamilyRecord::Stop(stop) => {
                let execution = stop.execution_id.to_bytes();
                self.keys
                    .insert(id_key(&family, JobRecordKind::Receipt, execution, 0));
                self.keys.insert(id_key(
                    &family,
                    JobRecordKind::Update,
                    execution,
                    stop.update_sequence,
                ));
                if stop.output_digest.is_some() {
                    self.keys
                        .insert(id_key(&family, JobRecordKind::Output, execution, 0));
                }
            }
        }
    }
}

/// The authentic predecessor records of one family, indexed for selection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvidenceSet {
    specs: Vec<LogicalJobSpec>,
    budgets: Vec<WitnessBudgetRecord>,
    launches: Vec<LaunchIntent>,
    receipts: Vec<ExecutionReceipt>,
    updates: Vec<ExecutionUpdate>,
    outputs: Vec<ExecutionOutputRecord>,
}

impl EvidenceSet {
    /// Retains one authentic record. Records of the dependent kinds prove
    /// nothing for another record and are not retained here.
    pub fn insert(&mut self, record: &JobFamilyRecord) {
        match record {
            JobFamilyRecord::Spec(spec) => self.specs.push(spec.as_ref().clone()),
            JobFamilyRecord::Budget(budget) => self.budgets.push(*budget),
            JobFamilyRecord::Launch(launch) => self.launches.push(launch.as_ref().clone()),
            JobFamilyRecord::Receipt(receipt) => self.receipts.push(receipt.as_ref().clone()),
            JobFamilyRecord::Update(update) => self.updates.push(update.as_ref().clone()),
            JobFamilyRecord::Output(output) => self.outputs.push(output.as_ref().clone()),
            JobFamilyRecord::Claim(_) | JobFamilyRecord::Cancel(_) | JobFamilyRecord::Stop(_) => {}
        }
    }

    pub fn select(&self, record: &JobFamilyRecord) -> Evidence<'_> {
        match record {
            JobFamilyRecord::Spec(_) => Evidence::default(),
            JobFamilyRecord::Claim(claim) => Evidence {
                spec: self.spec_by_job(claim.job_id),
                ..Evidence::default()
            },
            JobFamilyRecord::Budget(budget) => Evidence {
                spec: self.spec_by_digest(budget.source_spec_digest),
                ..Evidence::default()
            },
            JobFamilyRecord::Launch(launch) => Evidence {
                spec: self.spec_by_digest(launch.spec_digest),
                budget: self.budget_by_node(launch.scheduler_node_id),
                receipt: self.receipt_by_launch(launch.launch_id),
                ..Evidence::default()
            },
            JobFamilyRecord::Receipt(receipt) => Evidence {
                launch: self.launch_by_id(receipt.launch_id),
                ..Evidence::default()
            },
            JobFamilyRecord::Update(update) => Evidence {
                receipt: self.receipt_by_execution(update.execution_id),
                previous_update: update
                    .sequence
                    .checked_sub(1)
                    .and_then(|sequence| self.update_by_sequence(update.execution_id, sequence)),
                ..Evidence::default()
            },
            JobFamilyRecord::Output(output) => Evidence {
                receipt: self.receipt_by_execution(output.execution_id),
                ..Evidence::default()
            },
            JobFamilyRecord::Cancel(cancel) => Evidence {
                spec: self.spec_by_job(cancel.job_id),
                ..Evidence::default()
            },
            JobFamilyRecord::Stop(stop) => Evidence {
                receipt: self.receipt_by_execution(stop.execution_id),
                previous_update: self.update_by_sequence(stop.execution_id, stop.update_sequence),
                output: self
                    .outputs
                    .iter()
                    .find(|output| output.execution_id == stop.execution_id),
                ..Evidence::default()
            },
        }
    }

    fn spec_by_job(&self, job_id: JobId) -> Option<&LogicalJobSpec> {
        self.specs.iter().find(|spec| spec.job_id == job_id)
    }

    fn spec_by_digest(&self, digest: [u8; 32]) -> Option<&LogicalJobSpec> {
        self.specs.iter().find(|spec| spec.spec_digest == digest)
    }

    fn budget_by_node(&self, node_id: NodeId) -> Option<&WitnessBudgetRecord> {
        self.budgets
            .iter()
            .find(|budget| budget.scheduler_node_id == node_id)
    }

    fn launch_by_id(&self, launch_id: Ulid) -> Option<&LaunchIntent> {
        self.launches
            .iter()
            .find(|launch| launch.launch_id == launch_id)
    }

    fn receipt_by_launch(&self, launch_id: Ulid) -> Option<&ExecutionReceipt> {
        self.receipts
            .iter()
            .find(|receipt| receipt.launch_id == launch_id)
    }

    fn receipt_by_execution(&self, execution_id: Ulid) -> Option<&ExecutionReceipt> {
        self.receipts
            .iter()
            .find(|receipt| receipt.execution_id == execution_id)
    }

    fn update_by_sequence(&self, execution_id: Ulid, sequence: u64) -> Option<&ExecutionUpdate> {
        self.updates
            .iter()
            .find(|update| update.execution_id == execution_id && update.sequence == sequence)
    }
}
