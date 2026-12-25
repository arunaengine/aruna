//! Tests planning rounds: page walks, excluded targets, DHT holders and retried reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::tests::records::{Family, REALM, context, node};
use aruna_core::compute::{ExecutorCapability, MAX_ADVERTISED_EXECUTORS};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, GroupResult, StorageEvent};
use aruna_core::keyspaces::NODE_INFO_KEYSPACE;
use aruna_core::scheduling::plan_execution;
use aruna_core::structs::execution::job::input::{InputMode, InputSelection};
use aruna_core::structs::storage::node_info::{
    AdvertisementEpoch, NodeUrls, NodeUtilization, node_info_key,
};
use aruna_runner::driver::DriverContext;
use aruna_runner::driver::drive;

/// A realm of `members` servers, each advertising eight backends, which is
/// more advertisements than one planning page screens.
fn realm(members: u8) -> (RealmConfigDocument, Vec<NodeInfoDocument>) {
    let mut config = RealmConfigDocument::new(REALM, Vec::new(), 5);
    let documents = (1..=members)
        .map(|seed| {
            config.ensure_node(node(seed), RealmNodeKind::Server);
            advertised(node(seed))
        })
        .collect();
    (config, documents)
}

fn advertised(node_id: NodeId) -> NodeInfoDocument {
    let executors = (0..MAX_ADVERTISED_EXECUTORS)
        .map(|index| {
            let subject = PlacementSubject {
                node_id,
                generation: 1,
                location: "eu".to_string(),
                labels: BTreeMap::new(),
                executor_kind: None,
                local_to_controller: true,
            };
            ExecutorCapability::new(format!("k{index}"), format!("k{index}"), subject)
                .expect("subject is valid")
        })
        .collect();
    NodeInfoDocument {
        node_id,
        executors,
        labels: BTreeMap::new(),
        urls: NodeUrls {
            api: None,
            s3: None,
        },
        utilization: NodeUtilization {
            storage_bytes_used: 0,
            documents_held: None,
            load_permille: Some(100),
            heartbeat_at_ms: 1,
            download_slots: None,
            storage_capacity_bytes: None,
        },
        updated_at_ms: 1,
        epoch: AdvertisementEpoch::default(),
        compute_draining: false,
        leaving: false,
        demand: Default::default(),
        reservation: Default::default(),
    }
}

/// A round over `config` for `spec` that excludes `excluded`.
fn round(
    config: &RealmConfigDocument,
    spec: &LogicalJobSpec,
    excluded: &[ExecutionTargetId],
) -> PlanRound {
    PlanRound {
        config: config.clone(),
        spec: spec.clone(),
        excluded: excluded.to_vec(),
        deferred: Vec::new(),
        now_ms: 2_000,
        local: node(1),
        fresh: BTreeMap::new(),
    }
}

/// The pinned values of one round, with the candidates left to the scan.
fn round_request(spec: &LogicalJobSpec) -> PlanRequest {
    plan_request(spec, Vec::new(), Vec::new(), BTreeMap::new(), 2_000)
        .expect("request is well formed")
}

async fn publish(context: &DriverContext, document: &NodeInfoDocument) {
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: NODE_INFO_KEYSPACE,
            key: node_info_key(document.node_id).into(),
            value: document.to_bytes().expect("advertisement is valid").into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn read_all(context: &DriverContext, config: &RealmConfigDocument) -> Advertised {
    let read = AdvertisementsOperation::new(config);
    drive(read, context).await.expect("advertisements read")
}

/// One planning walk over the advertisements in the order they were
/// published, with the cursor kept before the plan is stored.
async fn walk(
    config: &RealmConfigDocument,
    documents: &[NodeInfoDocument],
) -> (Scan, Option<ExecutionTargetId>, ExecutionPlan) {
    let family = Family::new([4u8; 32]);
    let (_dir, context) = context(config, node(1)).await;
    for document in documents {
        publish(&context, document).await;
    }
    let spec = family.spec();
    let (read, _) = read_all(&context, config).await;
    let request = round_request(&spec);
    let mut planner = Planner::new(&request, &config.compute).expect("request is well formed");
    let scan = candidates(
        &round(config, &spec, &[]),
        &read,
        (&BTreeMap::new(), None),
        &mut planner,
    )
    .expect("every page continues the scan");
    let cursor = planner.cursor().cloned();
    (scan, cursor, planner.finish(false))
}

#[tokio::test]
async fn reversed_order_agrees() {
    // Publication order must never reach the plan: ascending nodes with
    // k0..k7 and descending nodes with k7..k0 walk into one identical round.
    let (config, ascending) = realm(129);
    let descending: Vec<_> = ascending
        .iter()
        .rev()
        .map(|document| {
            let mut reversed = document.clone();
            reversed.executors.reverse();
            reversed
        })
        .collect();

    let (first, first_cursor, first_plan) = walk(&config, &ascending).await;
    let (second, second_cursor, second_plan) = walk(&config, &descending).await;

    assert_eq!((first.pages, first.scanned), (second.pages, second.scanned));
    assert_eq!(first_cursor, second_cursor);
    assert_eq!(first_plan, second_plan);
}

#[tokio::test]
async fn walks_every_page() {
    // 129 nodes advertising eight backends each overrun one page: the walk
    // must page the overrun into the same planner instead of stopping.
    let (config, documents) = realm(129);
    let family = Family::new([4u8; 32]);
    let (_dir, context) = context(&config, node(1)).await;
    for document in &documents {
        publish(&context, document).await;
    }
    let spec = family.spec();

    let (read, unread) = read_all(&context, &config).await;
    assert!(!unread && read.len() == 129);
    let request = round_request(&spec);
    let mut planner = Planner::new(&request, &config.compute).expect("request is well formed");
    let scan = candidates(
        &round(&config, &spec, &[]),
        &read,
        (&BTreeMap::new(), None),
        &mut planner,
    )
    .expect("every page continues the scan");

    assert_eq!((scan.pages, scan.scanned), (2, 1_032));
    assert_eq!(planner.scanned(), 1_032);
    // The cursor proves the walk reached the last advertisement of the
    // highest node id, past the entries the old scan bound cut off.
    let last = read.values().last().expect("the realm advertises");
    assert_eq!(
        planner.cursor(),
        Some(&last.executors[MAX_ADVERTISED_EXECUTORS - 1].target(last.node_id))
    );
}

#[tokio::test]
async fn excluded_targets_skipped() {
    // An excluded target leaves the scan without disturbing its order, so
    // the following pages still continue past the cursor.
    let (config, documents) = realm(129);
    let family = Family::new([4u8; 32]);
    let (_dir, context) = context(&config, node(1)).await;
    for document in &documents {
        publish(&context, document).await;
    }
    let spec = family.spec();
    let excluded = vec![documents[0].executors[0].target(documents[0].node_id)];

    let (read, _) = read_all(&context, &config).await;
    let request = round_request(&spec);
    let mut planner = Planner::new(&request, &config.compute).expect("request is well formed");
    let scan = candidates(
        &round(&config, &spec, &excluded),
        &read,
        (&BTreeMap::new(), None),
        &mut planner,
    )
    .expect("every page continues the scan");

    assert_eq!((scan.pages, scan.scanned), (2, 1_031));
}

// A label no executor carries is named, so submit can refuse what no round would place.
#[test]
fn names_missing_label() {
    let mut document = advertised(node(1));
    (document.executors[0].subject.labels).insert("gpu".to_string(), "a100".to_string());
    let documents = BTreeMap::from([(node(1), document)]);
    let label = |key: &str, value: &str| LabelMatch {
        key: key.to_string(),
        value: value.to_string(),
    };

    let carried = [label("gpu", "a100")];
    assert_eq!(missing_label(&documents, &carried), None);
    let wanted = [label("gpu", "a100"), label("aruna-engine.org/node", "n2")];
    assert_eq!(missing_label(&documents, &wanted), Some(&wanted[1]));
    let other = [label("gpu", "h100")];
    assert_eq!(missing_label(&documents, &other), Some(&other[0]));
}

/// One Docker-shaped site: file staging only, no S3 mount.
fn docker(node_id: NodeId) -> ExecutorCapability {
    let subject = PlacementSubject {
        node_id,
        generation: 1,
        location: "eu".to_string(),
        labels: BTreeMap::new(),
        executor_kind: None,
        local_to_controller: true,
    };
    let mut capability =
        ExecutorCapability::new("docker".to_string(), "docker".to_string(), subject)
            .expect("subject is valid");
    capability.file_staging = true;
    capability
}

fn mounted(spec: &mut LogicalJobSpec) {
    spec.payload.inputs.push(InputSelection {
        source: InputSource::S3 {
            bucket: "inputs".to_string(),
            key: "reads.fastq".to_string(),
            version_id: None,
        },
        source_node_id: None,
        dest_key: "in/reads.fastq".to_string(),
        mode: InputMode::Mount,
        container_path: Some("/in/reads.fastq".to_string()),
        name: None,
        description: None,
    });
}

#[test]
fn flags_session_request() {
    // Only a backend that can open a session channel may take a session, so
    // the tag must reach the request every advertisement is screened by.
    let family = Family::new([4u8; 32]);
    let mut spec = family.spec();
    assert!(!round_request(&spec).session);

    spec.payload.tags.insert(
        aruna_core::compute::runtimes::SESSION_TAG.to_string(),
        aruna_core::compute::runtimes::SESSION_TAG_NOTEBOOK.to_string(),
    );
    assert!(round_request(&spec).session);
}

#[test]
fn credits_dht_holder() {
    // A registered copy joins the source endpoint as a holder, repeats are
    // dropped, and the list stops at the bound the planner accepts.
    let (config, _) = realm(4);
    let source = node(1);
    let mut holders = vec![InputHolder {
        subject: holder_subject(&config, source),
        node_id: source,
    }];

    merge_holders(&config, &mut holders, vec![source, node(2), node(3)]);

    assert_eq!(
        holders
            .iter()
            .map(|holder| holder.node_id)
            .collect::<Vec<_>>(),
        vec![source, node(2), node(3)]
    );
    assert_eq!(holders[1].subject.node_id, node(2));
    merge_holders(
        &config,
        &mut holders,
        (10..=250u8).map(node).collect::<Vec<_>>(),
    );
    assert_eq!(holders.len(), MAX_INPUT_HOLDERS);
}

#[test]
fn mounts_plan_files() {
    // A mounted input must not narrow a job to S3-mount sites: the launch
    // pins every input, and a pinned mount is delivered as staged files.
    let family = Family::new([4u8; 32]);
    let mut spec = family.spec();
    mounted(&mut spec);
    let request = round_request(&spec);
    assert_eq!(request.staging, StagingMode::Files);
    let candidate = TargetCandidate {
        node_id: node(1),
        node_kind: RealmNodeKind::Server,
        active: true,
        compute_draining: false,
        group_allowed: true,
        capability: docker(node(1)),
        load_permille: Some(100),
    };

    let plan = plan_execution(&request, &[candidate], &family.config.compute)
        .expect("request is well formed");

    assert_eq!(
        plan.selected.map(|selection| selection.target),
        Some(ExecutionTargetId {
            node_id: node(1),
            backend: "docker".to_string(),
            executor_kind: "docker".to_string(),
        })
    );
    assert!(plan.rejected.is_empty(), "{:?}", plan.rejected);
}

#[test]
fn slurm_needs_digest() {
    // Slurm refuses an image without a digest, so a plan never sends such a job there.
    let family = Family::new([4u8; 32]);
    let mut spec = family.spec();
    let slurm = ("slurm".to_string(), "slurm".to_string());
    let mut capability = ExecutorCapability::new(slurm.0, slurm.1, docker(node(1)).subject)
        .expect("subject is valid");
    capability.file_staging = true;
    let candidate = TargetCandidate {
        node_id: node(1),
        node_kind: RealmNodeKind::Server,
        active: true,
        compute_draining: false,
        group_allowed: true,
        capability,
        load_permille: Some(100),
    };
    for (image, taken) in [
        ("ubuntu:24.04".to_string(), false),
        (format!("ubuntu@sha256:{}", "0".repeat(64)), true),
    ] {
        spec.payload.image = image;
        let targets = std::slice::from_ref(&candidate);
        let plan = plan_execution(&round_request(&spec), targets, &family.config.compute)
            .expect("request is well formed");
        assert_eq!(plan.selected.is_some(), taken, "{}", spec.payload.image);
    }
}

/// Answers every call of one round: no member advertises, no copy is registered, no
/// policy resolves and no policy row exists.
fn quiet_round(operation: &mut BuildPlanOperation) -> (usize, ExecutionPlan) {
    use aruna_core::calls::ChildOutcome;
    let mut turn = operation.first();
    let mut unread = 0;
    loop {
        let call = match turn.expect("the round continues") {
            Next::Call(call) => call,
            Next::Done(plan) => return (unread, plan),
            other => panic!("unexpected turn {other:?}"),
        };
        let answer = match (&operation.step, call) {
            (PlanStep::Advertisements, IoCall::Child(_)) => {
                unread += 1;
                let read: Advertised = (BTreeMap::new(), true);
                IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(read)))
            }
            (PlanStep::Holders, IoCall::Group(group)) => {
                let found = || {
                    let found = Ok::<_, GetHoldersError>(Vec::<NodeId>::new());
                    GroupResult::Done(Box::new(Event::Child(ChildOutcome::new(found))))
                };
                let results = group.members.iter().map(|_| found()).collect();
                IoResult::Group(GroupEvent::Finished { results })
            }
            (PlanStep::Policies, IoCall::Child(_)) => {
                let resolved = Ok::<_, PolicySetError>(Resolutions::new());
                IoResult::Child(ChildOutcome::new(resolved))
            }
            (_, IoCall::Read(reads)) => IoResult::Values(vec![None; reads.len()]),
            (step, call) => panic!("unexpected call {call:?} in {step:?}"),
        };
        turn = operation.next(answer);
    }
}

// A round reads every member's advertisement; one it cannot read leaves the round retryable.
#[test]
fn unread_round_retries() {
    let family = Family::new([4u8; 32]);
    let config = family.config.clone();
    let mut operation = BuildPlanOperation::new(round(&config, &family.spec(), &[]));
    let (unread, plan) = quiet_round(&mut operation);
    assert_eq!(unread, 1);
    assert!(plan.selected.is_none() && plan.retryable);
}

/// A deferred docker target of node 1, deferred at 1 000 for `kind`.
fn deferral(kind: super::super::deferred::DeferKind) -> DeferredTarget {
    DeferredTarget {
        target: docker(node(1)).target(node(1)),
        kind,
        at_ms: 1_000,
    }
}

// A deferred target fits only with every availability field known and large enough, a recent
// observation and a free execution slot; draining comes from the advertisement.
#[test]
fn signal_needs_room() {
    use super::super::deferred::DeferKind;
    use aruna_core::compute::ExecutorAvailability;
    use aruna_core::structs::execution::job::family::EffectiveResources;
    let target = node(1);
    let mut executor = docker(target);
    executor.limits.max_concurrent = Some(2);
    let room = ExecutorAvailability {
        free_cpu_cores: Some(4),
        free_ram_bytes: Some(4_096),
        free_disk_bytes: Some(4_096),
        active_executions: 1,
        observed_at_ms: 9_000,
    };
    let (mut config, _) = realm(1);
    config.compute.availability_stale_ms = 5_000;
    let mut spec = Family::new([5u8; 32]).spec();
    spec.resources = EffectiveResources {
        cpu_cores: 2,
        ram_bytes: 1_024,
        disk_bytes: 0,
        max_walltime_ms: 1_000,
        preemptible: false,
        gpus: 0,
    };
    let mut planning = round(&config, &spec, &[]);
    planning.now_ms = 10_000;
    let entry = deferral(DeferKind::Capacity);
    let signal = |availability: Option<ExecutorAvailability>| {
        let mut document = advertised(target);
        document.compute_draining = true;
        let mut executor = executor.clone();
        executor.availability = availability;
        document.executors = vec![executor];
        let documents = BTreeMap::from([(target, document)]);
        deferral_signal(&documents, &planning, &entry)
    };
    let fitting = signal(Some(room));
    assert_eq!(fitting.fits_ms, Some(9_000));
    assert_eq!(fitting.draining, Some(true));
    assert_eq!(fitting.heartbeat_ms, None);
    let unknown = ExecutorAvailability {
        free_disk_bytes: None,
        ..room
    };
    assert_eq!(signal(Some(unknown)).fits_ms, None);
    let full = ExecutorAvailability {
        active_executions: 2,
        ..room
    };
    assert_eq!(signal(Some(full)).fits_ms, None);
    let stale = ExecutorAvailability {
        observed_at_ms: 4_000,
        ..room
    };
    assert_eq!(signal(Some(stale)).fits_ms, None);
    assert_eq!(signal(None).fits_ms, None);
}

// A deferred target past its launch window gets its launch again only while the planner would
// still take it: a member that is neither draining nor leaving.
#[test]
fn reoffer_needs_screening() {
    use super::super::deferred::DeferKind;
    use aruna_core::structs::execution::job::family::LAUNCH_WINDOW_MS;
    let (config, _) = realm(1);
    let spec = Family::new([5u8; 32]).spec();
    let mut planning = round(&config, &spec, &[]);
    planning.now_ms = 1_000 + LAUNCH_WINDOW_MS;
    let ready = DeferredReadyOperation::new(planning, deferral(DeferKind::Silent));
    let mut document = advertised(node(1));
    document.executors = vec![docker(node(1))];
    let documents = |document: &NodeInfoDocument| BTreeMap::from([(node(1), document.clone())]);
    assert!(ready.ready(documents(&document)));
    document.compute_draining = true;
    assert!(!ready.ready(documents(&document)));
    let (removed, _) = realm(0);
    let mut planning = round(&removed, &spec, &[]);
    planning.now_ms = 1_000 + LAUNCH_WINDOW_MS;
    let gone = DeferredReadyOperation::new(planning, deferral(DeferKind::Silent));
    document.compute_draining = false;
    assert!(!gone.ready(documents(&document)));
}

// Planning keeps the job's stored session so session-scoped request policies see it.
#[test]
fn planner_keeps_session() {
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
    let family = Family::new([6u8; 32]);
    let mut spec = family.spec();
    spec.session = Some(SessionRef {
        sid: "sess-1".to_string(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    });
    assert_eq!(submitter(&spec).session, spec.session);
}
