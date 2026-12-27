//! Builds one realm, a submission family and signed job records for the jobs tests.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::compute::ExecutionTargetId;
use aruna_core::id::NodeId;
use aruna_core::structs::execution::job::family::{
    CancelAuthority, EffectiveResources, ExecutionOutputRecord, ExecutionReceipt, ExecutionStop,
    ExecutionUpdate, JobAdmissionRecord, JobCancelRecord, JobFamilyId, JobFamilyRecord,
    JobRecordBody, JobRecordEnvelope, JobRetryPolicy, LaunchIntent, LogicalJobSpec, OutputSet,
    PhysicalExecutionResult, PhysicalExecutionState, ResultMessage, StopEvidence, SubmissionClaim,
    SubmissionId, WitnessBudgetRecord,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{
    CapturedInput, CollisionPolicy, ComputeResources, ExecutionSpec, InputContent, InputSelection,
};
use aruna_core::structs::execution::job::local::OutputObject;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::placement::transition::{
    BucketCompletion, BucketDrain, BucketPlan, PlacementTransition, TransitionPlan,
};
use aruna_core::user::id::UserId;
use ulid::Ulid;

use aruna_core::document::DocumentTarget;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use tempfile::TempDir;

use crate::jobs::lifecycle::launch_checks::LocalCapabilityOperation;
use crate::jobs::lifecycle::submit_external::IngressNode;
use crate::jobs::node_inputs::launch_node;
use crate::jobs::records::transport::{ServeLaunchOperation, ServeRecordOperation};
use crate::jobs::records::verify::FamilyView;
use aruna_core::effects::LaunchFrame;
use aruna_core::metadata::protocol::MetadataTransportMessage;
use aruna_runner::driver::{DriverContext, drive};

pub const REALM: RealmId = RealmId([3u8; 32]);

/// The cutover of [`Family::moved`], after the time of every fixture record.
pub const CUTOVER: Ulid = Ulid(5);
pub const CUTOVER_MS: u64 = 10_000_000_000_000;

pub fn secret(seed: u8) -> iroh::SecretKey {
    let mut bytes = [0u8; 32];
    bytes[0] = seed;
    iroh::SecretKey::from_bytes(&bytes)
}

pub fn node(seed: u8) -> NodeId {
    secret(seed).public()
}

/// One realm whose four nodes all hold every bucket, so any of them may author
/// a holder-published record.
pub struct Family {
    pub config: RealmConfigDocument,
    pub submission_id: SubmissionId,
    pub request_digest: [u8; 32],
    pub placement: PlacementRef,
    pub holder: iroh::SecretKey,
    pub target: iroh::SecretKey,
    pub job_id: JobId,
}

impl Family {
    pub fn new(request_digest: [u8; 32]) -> Self {
        Self::with_local(request_digest, None)
    }

    /// `local` joins the realm as a fifth node, so a serving node with its own
    /// key holds the family placement too.
    pub fn with_local(request_digest: [u8; 32], local: Option<NodeId>) -> Self {
        let mut config = RealmConfigDocument::new(REALM, Vec::new(), 5);
        for seed in 1..=4u8 {
            config.ensure_node(node(seed), RealmNodeKind::Server);
        }
        if let Some(local) = local {
            config.ensure_node(local, RealmNodeKind::Server);
        }
        config.seed_default_placement();
        config.snapshot_candidate_map();
        let submission_id = SubmissionId::keyed(user(), b"idempotency");
        let placement = config
            .family_placement(submission_id)
            .expect("family placement resolves");
        Self {
            config,
            submission_id,
            request_digest,
            placement,
            holder: secret(1),
            target: secret(4),
            job_id: JobId::from_bytes([9u8; 16]),
        }
    }

    /// The realm after a cutover moved the family's bucket from the `old` nodes to the `new` ones.
    /// A second call adds the cutover after it.
    pub fn moved(mut self, old: &[u8], new: &[u8]) -> Self {
        let nodes = |seeds: &[u8]| seeds.iter().map(|seed| node(*seed)).collect::<Vec<_>>();
        let (strategy_id, shard) = (self.placement.strategy_id, self.placement.shard);
        let turn = self.config.placement_transitions.len() as u64;
        let epoch = turn + 2;
        let mut map = self.config.freeze_map(epoch);
        (map.nodes).retain(|entry| nodes(new).contains(&entry.node_id));
        self.config.candidate_maps.push(map);
        let activation = (self.config.placement_activations.iter_mut())
            .find(|entry| entry.strategy_id == strategy_id && entry.shard == shard)
            .expect("the bucket is activated");
        activation.activation_epoch = epoch;
        activation.candidate_map_epoch = epoch;
        let mut transition = PlacementTransition::new(TransitionPlan {
            transition_id: Ulid(CUTOVER.0 + u128::from(turn)),
            strategy_id,
            buckets: vec![BucketPlan {
                bucket: shard,
                old_holders: nodes(old),
                target_holders: nodes(new),
                predecessor_epoch: epoch - 1,
            }],
            target_map_epoch: epoch,
            limits: Default::default(),
            created_by: node(1),
            created_at_ms: 1,
        });
        transition.completed.push(BucketCompletion {
            bucket: shard,
            completed_at_ms: CUTOVER_MS + turn,
        });
        self.config.placement_transitions.push(transition);
        self
    }

    /// The realm after node `seed` reported the bucket drained in every cutover that took it away.
    pub fn drained(mut self, seed: u8) -> Self {
        let shard = self.placement.shard;
        for transition in &mut self.config.placement_transitions {
            if transition.departing_holders(shard).contains(&node(seed)) {
                transition.drained.push(BucketDrain {
                    bucket: shard,
                    reported_by: node(seed),
                });
            }
        }
        self
    }

    /// The realm after node `seed` left it.
    pub fn without(mut self, seed: u8) -> Self {
        let left = node(seed).to_string();
        self.config.nodes.retain(|entry| entry.node_id != left);
        self
    }

    pub fn family(&self) -> JobFamilyId {
        JobFamilyId {
            submission_id: self.submission_id,
            request_digest: self.request_digest,
        }
    }

    pub fn view(&self) -> FamilyView {
        FamilyView::resolve(&self.config, REALM, self.family()).expect("holder view resolves")
    }

    pub fn spec(&self) -> LogicalJobSpec {
        self.spec_for(self.job_id, self.holder.public())
    }

    pub fn spec_for(&self, job_id: JobId, origin: NodeId) -> LogicalJobSpec {
        let resources = EffectiveResources {
            cpu_cores: 1,
            ram_bytes: 1024,
            disk_bytes: 2048,
            max_walltime_ms: 60_000,
            preemptible: false,
            gpus: 0,
        };
        LogicalJobSpec {
            submission_id: self.submission_id,
            job_id,
            origin_node_id: origin,
            ingress_node_id: origin,
            realm_id: REALM,
            group_id: Ulid::from_bytes([2u8; 16]),
            created_by: user(),
            created_at_ms: 1_000,
            retention_ms: aruna_core::structs::execution::job::identity::RETENTION_MS,
            payload: payload(),
            request_digest: self.request_digest,
            spec_digest: [0u8; 32],
            resources,
            retry: JobRetryPolicy {
                launches_per_witness: 2,
            },
            admission: JobAdmissionRecord {
                submission_id: self.submission_id,
                request_digest: self.request_digest,
                job_id,
                group_id: Ulid::from_bytes([2u8; 16]),
                admitting_node_id: origin,
                membership_generation: 1,
                resources,
                admitted_at_ms: 1_000,
            },
            captured_inputs: Vec::new(),
            input_pages: None,
            output_policies: Vec::new(),
            placement: self.placement,
            session: None,
        }
        .store_digest()
        .expect("spec digest stored")
    }

    pub fn claim(&self, spec: &LogicalJobSpec) -> SubmissionClaim {
        SubmissionClaim {
            submission_id: self.submission_id,
            job_id: spec.job_id,
            request_digest: self.request_digest,
            spec_digest: spec.spec_digest,
            committing_node_id: spec.origin_node_id,
            accepted_at_ms: 1_001,
        }
    }

    pub fn budget(&self, spec: &LogicalJobSpec, scheduler: NodeId) -> WitnessBudgetRecord {
        WitnessBudgetRecord {
            submission_id: self.submission_id,
            request_digest: self.request_digest,
            scheduler_node_id: scheduler,
            source_spec_digest: spec.spec_digest,
            max_launches: 2,
        }
    }

    pub fn launch(&self, spec: &LogicalJobSpec, scheduler: NodeId, seq: u32) -> LaunchIntent {
        LaunchIntent {
            launch_id: Ulid::from_bytes([seq as u8 + 20; 16]),
            submission_id: self.submission_id,
            request_digest: self.request_digest,
            job_id: spec.job_id,
            scheduler_node_id: scheduler,
            scheduler_seq: seq,
            witness_placement: self.placement,
            holder_generation: 1,
            target: self.target_id(),
            inputs: Vec::new(),
            input_pages: None,
            output_policies: Vec::new(),
            plan_digest: [5u8; 32],
            spec_digest: spec.spec_digest,
            created_at_ms: 1_002,
            config_clock: Default::default(),
        }
    }

    pub fn target_id(&self) -> ExecutionTargetId {
        ExecutionTargetId {
            node_id: self.target.public(),
            backend: "docker".to_string(),
            executor_kind: "docker".to_string(),
        }
    }

    pub fn receipt(&self, launch: &LaunchIntent, execution: u8) -> ExecutionReceipt {
        ExecutionReceipt {
            execution_id: Ulid::from_bytes([execution; 16]),
            physical_job_id: JobId::from_bytes([execution + 30; 16]),
            launch_id: launch.launch_id,
            launch_digest: launch.digest().expect("launch digest"),
            submission_id: self.submission_id,
            request_digest: self.request_digest,
            job_id: launch.job_id,
            executor_node_id: self.target.public(),
            target: launch.target.clone(),
            spec_digest: launch.spec_digest,
            membership_generation: 1,
            subject_generation: 1,
            subject_digest: [6u8; 32],
            accepted_at_ms: 1_003,
            config_clock: Default::default(),
            config_generation: 0,
            config_digest: [0; 32],
        }
    }

    pub fn update(
        &self,
        receipt: &ExecutionReceipt,
        sequence: u64,
        previous: [u8; 32],
        state: PhysicalExecutionState,
        output_digest: Option<[u8; 32]>,
    ) -> ExecutionUpdate {
        ExecutionUpdate {
            execution_id: receipt.execution_id,
            submission_id: self.submission_id,
            request_digest: self.request_digest,
            executor_node_id: receipt.executor_node_id,
            sequence,
            previous_digest: previous,
            state,
            observed_at_ms: 1_004 + sequence,
            result: output_digest.map(|digest| PhysicalExecutionResult {
                exit_code: Some(0),
                output_digest: Some(digest),
                message: None,
                stdout: ResultMessage::tail("out tail"),
                stderr: ResultMessage::tail("err tail"),
            }),
        }
    }

    pub fn output(&self, receipt: &ExecutionReceipt) -> ExecutionOutputRecord {
        ExecutionOutputRecord {
            execution_id: receipt.execution_id,
            submission_id: self.submission_id,
            request_digest: self.request_digest,
            job_id: receipt.job_id,
            executor_node_id: receipt.executor_node_id,
            spec_digest: receipt.spec_digest,
            receipt_digest: receipt.digest().expect("receipt digest"),
            outputs: OutputSet::canonical(vec![OutputObject {
                node_id: receipt.executor_node_id,
                bucket: "ws".to_string(),
                key: "out.txt".to_string(),
                version_id: Ulid::from_bytes([7u8; 16]),
                execution_id: receipt.execution_id,
                container_path: "/out/out.txt".to_string(),
                size: 3,
                digest: None,
            }])
            .expect("canonical outputs"),
            committed_at_ms: 1_010,
        }
    }

    pub fn cancel(&self, spec: &LogicalJobSpec) -> JobCancelRecord {
        JobCancelRecord {
            cancel_id: Ulid::from_bytes([11u8; 16]),
            submission_id: self.submission_id,
            request_digest: self.request_digest,
            job_id: spec.job_id,
            spec_digest: spec.spec_digest,
            requested_by: spec.created_by,
            authority: CancelAuthority::Submitter,
            requested_at_ms: 1_020,
        }
    }

    /// A successful run of execution 1 with its stop record, as the target signed it.
    pub fn stopped_run(&self) -> Vec<JobRecordEnvelope> {
        self.stopped_with(PhysicalExecutionState::Succeeded)
    }

    /// One execution that ended in `terminal` and stopped.
    pub fn stopped_with(&self, terminal: PhysicalExecutionState) -> Vec<JobRecordEnvelope> {
        let mut records = self.run(1, 0, terminal);
        let (JobFamilyRecord::Receipt(receipt), JobFamilyRecord::Update(update)) =
            (&records[4].record, &records[7].record)
        else {
            panic!("the run fixture keeps its order");
        };
        let stop = ExecutionStop {
            execution_id: receipt.execution_id,
            submission_id: self.submission_id,
            request_digest: self.request_digest,
            executor_node_id: self.target.public(),
            receipt_digest: receipt.digest().expect("receipt digest"),
            update_sequence: update.sequence,
            update_digest: update.digest().expect("update digest"),
            output_digest: (update.result.as_ref()).and_then(|result| result.output_digest),
            evidence: StopEvidence::Tombstoned,
            stopped_at_ms: 1_100,
        };
        records.push(self.sign(&self.target, JobFamilyRecord::Stop(Box::new(stop))));
        records
    }

    pub fn sign(&self, key: &iroh::SecretKey, record: JobFamilyRecord) -> JobRecordEnvelope {
        JobRecordEnvelope::sign(REALM, record, key).expect("record signs")
    }

    /// Every record of one physical execution that reaches `terminal`, in
    /// dependency order: spec, claim, budget, launch, receipt, output, updates.
    pub fn run(
        &self,
        execution: u8,
        seq: u32,
        terminal: PhysicalExecutionState,
    ) -> Vec<JobRecordEnvelope> {
        let spec = self.spec();
        let claim = self.claim(&spec);
        let budget = self.budget(&spec, self.holder.public());
        let launch = self.launch(&spec, self.holder.public(), seq);
        let receipt = self.receipt(&launch, execution);
        let output = self.output(&receipt);
        let output_digest = output.digest().expect("output digest");
        let accepted = self.update(
            &receipt,
            0,
            receipt.digest().expect("receipt digest"),
            PhysicalExecutionState::Running,
            None,
        );
        let closing = self.update(
            &receipt,
            1,
            accepted.digest().expect("update digest"),
            terminal,
            (terminal == PhysicalExecutionState::Succeeded).then_some(output_digest),
        );
        vec![
            self.sign(&self.holder, JobFamilyRecord::Spec(Box::new(spec))),
            self.sign(&self.holder, JobFamilyRecord::Claim(claim)),
            self.sign(&self.holder, JobFamilyRecord::Budget(budget)),
            self.sign(&self.holder, JobFamilyRecord::Launch(Box::new(launch))),
            self.sign(&self.target, JobFamilyRecord::Receipt(Box::new(receipt))),
            self.sign(&self.target, JobFamilyRecord::Output(Box::new(output))),
            self.sign(&self.target, JobFamilyRecord::Update(Box::new(accepted))),
            self.sign(&self.target, JobFamilyRecord::Update(Box::new(closing))),
        ]
    }
}

pub fn user() -> UserId {
    UserId::new(Ulid::from_bytes([8u8; 16]), REALM)
}

/// A capture of `input` taken at `source`.
pub fn captured_input(input: &InputSelection, source: NodeId) -> CapturedInput {
    CapturedInput {
        destination_key: input.dest_key.clone(),
        source_node_id: source,
        version_id: Ulid::from_parts(1, 1),
        content: InputContent::Blake3([1; 32]),
        bytes: 1,
        policies: Vec::new(),
        source_group_id: Ulid::from_parts(2, 2),
        public: false,
        link: None,
        source_pin: None,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: None,
        served_by: None,
    }
}

pub fn payload() -> ExecutionSpec {
    ExecutionSpec {
        group_id: Ulid::from_bytes([2u8; 16]),
        name: None,
        description: None,
        tags: Default::default(),
        image: "alpine:3".to_string(),
        entrypoint: None,
        command: Vec::new(),
        workdir: None,
        env: Default::default(),
        resources: ComputeResources::default(),
        executor_constraint: None,
        backend: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: CollisionPolicy::default(),
        target_node_id: None,
        table_job: None,
    }
}

pub fn actor(node_id: NodeId) -> Actor {
    Actor {
        node_id,
        user_id: user(),
        realm_id: REALM,
    }
}

/// The stored row of the account `user_id` with the attributes `marks`.
pub fn account_row(user_id: UserId, marks: &[(&str, &str)]) -> Vec<u8> {
    let attributes = marks
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()));
    let user = User {
        user_id,
        name: "member".into(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: attributes.collect(),
    };
    user.to_bytes(&actor(node(1))).expect("account encodes")
}

/// Stores this realm config in place of the one a context holds.
pub async fn store_config(storage: &StorageHandle, config: &RealmConfigDocument) {
    let target = DocumentTarget::RealmConfig { realm_id: REALM };
    let value = config.to_bytes(&actor(node(1))).expect("config encodes");
    let write = StorageEffect::Write {
        key_space: target.storage_keyspace(),
        key: target.storage_key(),
        value: value.into(),
        txn_id: None,
    };
    let event = storage.send_effect(Effect::Storage(write)).await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

/// One storage-backed context holding this realm config, so operations that
/// resolve the family view run against real rows.
pub async fn context(config: &RealmConfigDocument, publisher: NodeId) -> (TempDir, DriverContext) {
    let dir = tempfile::tempdir().expect("temp dir");
    let storage: StorageHandle = MemoryStorage::open();
    let target = DocumentTarget::RealmConfig { realm_id: REALM };
    let event = storage
        .send_effect(Effect::Storage(StorageEffect::Write {
            key_space: target.storage_keyspace(),
            key: target.storage_key(),
            value: config
                .to_bytes(&actor(publisher))
                .expect("config encodes")
                .into(),
            txn_id: None,
        }))
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    (
        dir,
        DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        },
    )
}

/// This node's executor capability that runs `intent`; see [`LocalCapabilityOperation`].
pub async fn local_capability(
    context: &DriverContext,
    config: &RealmConfigDocument,
    local: NodeId,
    intent: &LaunchIntent,
    spec: &LogicalJobSpec,
) -> Result<aruna_core::compute::ExecutorCapability, aruna_core::events::LaunchDecline> {
    let operation =
        LocalCapabilityOperation::new(config.clone(), local, intent.clone(), spec.clone());
    aruna_runner::driver::drive(operation, context)
        .await
        .unwrap_or(Err(aruna_core::events::LaunchDecline::Draining))
}

/// Answers one record message the way the peer transport does.
pub async fn serve_job_record(
    context: &DriverContext,
    peer: NodeId,
    message: MetadataTransportMessage,
) -> MetadataTransportMessage {
    let now_ms = aruna_core::time::unix_timestamp_millis();
    let serve = ServeRecordOperation::new(peer, message, context.node_and_realm(), now_ms);
    drive(serve, context)
        .await
        .unwrap_or(MetadataTransportMessage::ForwardedWriteUnavailable)
}

/// Answers one launch offer the way the peer transport does.
pub async fn serve_launch_offer(
    context: &DriverContext,
    peer: NodeId,
    launch: LaunchFrame,
) -> MetadataTransportMessage {
    let (now_ms, execution_id) = (aruna_core::time::unix_timestamp_millis(), Ulid::generate());
    let limits = context.compute_limits();
    let node = launch_node(
        context.node_and_realm(),
        &limits,
        &launch,
        now_ms,
        execution_id,
    );
    let serve = ServeLaunchOperation::new(peer, launch, node);
    drive(serve, context)
        .await
        .unwrap_or(MetadataTransportMessage::ForwardedWriteUnavailable)
}

/// Reads one stored row as bytes.
pub async fn read_row(
    context: &DriverContext,
    key_space: &'static str,
    key: Vec<u8>,
) -> Result<Option<Vec<u8>>, String> {
    let effect = StorageEffect::Read {
        key_space,
        key: key.into(),
        txn_id: None,
    };
    match context.storage_handle.send_storage_effect(effect).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            Ok(value.map(|value| value.to_vec()))
        }
        Event::Storage(StorageEvent::Error { error }) => Err(error.to_string()),
        other => Err(format!("unexpected storage event: {}", other.label())),
    }
}

/// An ingress node at node 1 of `REALM` without fresh peers.
pub(crate) fn local_ingress() -> IngressNode {
    IngressNode {
        local: node(1),
        realm_id: REALM,
        now_ms: 0,
        fresh: BTreeMap::new(),
    }
}

/// The auth of `user` in `REALM`.
pub(crate) fn user_auth() -> AuthContext {
    AuthContext {
        user_id: user(),
        realm_id: REALM,
        path_restrictions: None,
        session: None,
    }
}
