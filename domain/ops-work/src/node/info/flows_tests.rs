//! Tests the node info flows: seeding, heartbeats, drain fences, departures and returns.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::compute::quota::JobReservationRecord;

use super::*;
use crate::node::info::inputs::tests::{NOW, REALM, child, config, facts, node};

fn urls() -> NodeUrls {
    NodeUrls {
        api: None,
        s3: None,
    }
}

fn epoch(publisher_generation: u64) -> AdvertisementEpoch {
    AdvertisementEpoch {
        membership_generation: 2,
        publisher_generation,
        observed_at_ms: NOW,
    }
}

fn utilization() -> NodeUtilization {
    NodeUtilization {
        storage_bytes_used: 5,
        documents_held: Some(1),
        load_permille: Some(10),
        heartbeat_at_ms: NOW,
        download_slots: None,
        storage_capacity_bytes: Some(20),
    }
}

fn document(leaving: bool) -> NodeInfoDocument {
    NodeInfoDocument {
        node_id: node(),
        executors: Vec::new(),
        labels: BTreeMap::new(),
        urls: urls(),
        utilization: utilization(),
        updated_at_ms: 1,
        epoch: epoch(3),
        compute_draining: leaving,
        leaving,
        demand: ComputeDemandSnapshot::default(),
        reservation: ComputeReservationSnapshot::default(),
    }
}

fn row(stored: Option<NodeInfoDocument>) -> IoResult {
    let rows: BTreeMap<_, _> = stored.into_iter().map(|row| (node(), row)).collect();
    child::<_, NodeInfoError>(Ok(rows))
}

fn inputs(held: Vec<JobReservationRecord>) -> RevisionInputs {
    RevisionInputs {
        epoch: epoch(4),
        reservation: ComputeReservationSnapshot {
            epoch: epoch(4),
            reserved: ResourceTotals::default(),
        },
        held,
        demand: ComputeDemandSnapshot::default(),
    }
}

fn telemetry() -> Telemetry {
    Telemetry {
        executors: Vec::new(),
        labels: BTreeMap::new(),
        utilization: utilization(),
    }
}

fn inputs_turn(stored: Option<&NodeInfoDocument>) -> Result<Next<bool>, InfoFlowError> {
    Ok(Next::Call(inputs_call(REALM, stored, NOW, &facts())))
}

fn telemetry_call() -> IoCall {
    IoCall::child(TelemetryOperation::new(
        config(),
        node(),
        facts(),
        Vec::new(),
        NOW,
    ))
}

fn drain(operator_draining: bool) -> IoResult {
    child::<_, DrainStateError>(Ok(DrainState {
        operator_draining,
        departure: None,
        start_fenced: false,
    }))
}

fn written(written: bool) -> IoResult {
    let document = Some(document(false));
    child::<_, InfoWriteError>(Ok(InfoWritten { written, document }))
}

fn publisher(only_owed: bool) -> IoCall {
    let publish = PublishInfoOperation::new(REALM, node(), only_owed);
    IoCall::child(publish.with_config(&config()))
}

fn published() -> IoResult {
    child::<(), PublishInfoError>(Ok(()))
}

fn leaving_change(leaving: bool) -> InfoChange {
    InfoChange::Leaving {
        leaving,
        reservation: inputs(Vec::new()).reservation,
        demand: ComputeDemandSnapshot::default(),
    }
}

fn seed(publish: bool) -> SeedInfoOperation {
    let mut operation = SeedInfoOperation::new(REALM, node(), urls(), facts(), publish);
    operation.stamp(NOW);
    operation
}

// Behind the start fence the node advertises a drain, so planners skip it until it caught up.
#[test]
fn fence_advertises_draining() {
    let mut operation = seed(true);
    operation.first().unwrap();
    operation
        .next(child::<_, GetConfigError>(Ok(config())))
        .unwrap();
    operation.next(row(Some(document(false)))).unwrap();
    let inputs_read = child::<_, InfoFlowError>(Ok(inputs(Vec::new())));
    operation.next(inputs_read).unwrap();
    let fenced = child::<_, DrainStateError>(Ok(DrainState {
        operator_draining: false,
        departure: None,
        start_fenced: true,
    }));
    assert_eq!(operation.next(fenced), Ok(Next::Call(telemetry_call())));
    let mut sampled = telemetry();
    sampled.utilization.download_slots = Some(Default::default());
    let answer = operation.next(child::<_, InfoFlowError>(Ok(sampled)));
    let document = NodeInfoDocument {
        updated_at_ms: NOW,
        epoch: epoch(4),
        compute_draining: true,
        reservation: inputs(Vec::new()).reservation,
        ..document(false)
    };
    let write = IoCall::child(InfoWriteOperation::seed(REALM, document));
    assert_eq!(answer, Ok(Next::Call(write)));
}

#[test]
fn seed_writes_document() {
    let mut operation = seed(true);
    assert_eq!(operation.first(), Ok(Next::Call(config_call(REALM))));
    let answer = operation.next(child::<_, GetConfigError>(Ok(config())));
    assert_eq!(answer, Ok(Next::Call(row_call(node()))));
    let stored = document(false);
    let call = inputs_call(REALM, Some(&stored), NOW, &facts());
    assert_eq!(operation.next(row(Some(stored))), Ok(Next::Call(call)));
    let answer = operation.next(child::<_, InfoFlowError>(Ok(inputs(Vec::new()))));
    let read = IoCall::child(DrainStateOperation::new());
    assert_eq!(answer, Ok(Next::Call(read)));
    assert_eq!(
        operation.next(drain(true)),
        Ok(Next::Call(telemetry_call()))
    );
    let mut sampled = telemetry();
    sampled.utilization.download_slots = Some(Default::default());
    let answer = operation.next(child::<_, InfoFlowError>(Ok(sampled)));
    let document = NodeInfoDocument {
        updated_at_ms: NOW,
        epoch: epoch(4),
        compute_draining: true,
        reservation: inputs(Vec::new()).reservation,
        ..document(false)
    };
    let write = IoCall::child(InfoWriteOperation::seed(REALM, document));
    assert_eq!(answer, Ok(Next::Call(write)));
    let publish = publisher(false);
    assert_eq!(operation.next(written(true)), Ok(Next::Call(publish)));
    assert_eq!(operation.next(published()), Ok(Next::Done(())));
}

#[test]
fn leaving_skips_drain() {
    let mut operation = seed(false);
    operation.config = Some(config());
    operation.step = SeedStep::Row;
    operation.next(row(Some(document(true)))).unwrap();
    let answer = operation.next(child::<_, InfoFlowError>(Ok(inputs(Vec::new()))));
    assert_eq!(answer, Ok(Next::Call(telemetry_call())));
    assert!(operation.compute_draining);
    operation.step = SeedStep::Write;
    assert_eq!(operation.next(written(true)), Ok(Next::Done(())));
}

#[test]
fn missing_config_named() {
    let mut operation = seed(false);
    let failed = child::<RealmConfigDocument, _>(Err(GetConfigError::DocumentNotFound));
    let expected = "failed to read realm config for node info: document not found";
    assert_eq!(
        operation.next(failed),
        Err(InfoFlowError::Step(expected.to_string()))
    );
}

fn refresh() -> RefreshInfoOperation {
    let jobs = Some(RunningJobs::default());
    let mut operation = RefreshInfoOperation::new(REALM, node(), 8, jobs, facts());
    operation.stamp(NOW);
    operation
}

#[test]
fn unseeded_refresh_ends() {
    let mut operation = refresh();
    assert_eq!(operation.first(), Ok(Next::Call(row_call(node()))));
    assert_eq!(operation.next(row(None)), Ok(Next::Done(())));
}

#[test]
fn refresh_sends_heartbeat() {
    let mut operation = refresh();
    operation.stamp(NOW + 5);
    let stored = document(false);
    let answer = operation.next(row(Some(stored.clone())));
    assert_eq!(answer, Ok(Next::Call(config_call(REALM))));
    let call = inputs_call(REALM, Some(&stored), NOW, &facts());
    let answer = operation.next(child::<_, GetConfigError>(Ok(config())));
    assert_eq!(answer, Ok(Next::Call(call)));
    let answer = operation.next(child::<_, InfoFlowError>(Ok(inputs(Vec::new()))));
    assert_eq!(answer, Ok(Next::Call(telemetry_call())));
    let change = InfoChange::Telemetry {
        executors: Vec::new(),
        labels: BTreeMap::new(),
        reservation: inputs(Vec::new()).reservation,
        demand: ComputeDemandSnapshot::default(),
        utilization: utilization(),
    };
    // The revision takes the latest clock, the snapshots the start of the run.
    let revise = revise_call(REALM, node(), change, NOW + 5);
    let answer = operation.next(child::<_, InfoFlowError>(Ok(telemetry())));
    assert_eq!(answer, Ok(Next::Call(revise)));
    // The publish takes the config read above, and the revision names the committed row.
    let publish = Ok(Next::Call(publisher(true)));
    assert_eq!(operation.next(written(true)), publish);
    let sent_epoch = AdvertisementEpoch {
        observed_at_ms: NOW,
        ..stored.epoch
    };
    let heartbeat = NodeHeartbeat {
        realm_id: REALM,
        epoch: sent_epoch,
        sequence: 8,
        utilization: utilization(),
        availability: Vec::new(),
        reservation: ComputeReservationSnapshot {
            epoch: sent_epoch,
            reserved: ResourceTotals::default(),
        },
        demand: ComputeDemandSnapshot {
            epoch: sent_epoch,
            ..ComputeDemandSnapshot::default()
        },
        jobs: Some(RunningJobs::default()),
    };
    let send = IoCall::child(SendHeartbeatOperation::new(heartbeat));
    assert_eq!(operation.next(published()), Ok(Next::Call(send)));
    let answer = operation.next(child::<(), HeartbeatError>(Ok(())));
    assert_eq!(answer, Ok(Next::Done(())));
}

#[test]
fn offline_refresh_stops() {
    // Without a net transport, or for a device, nothing is pushed.
    let mut offline = refresh();
    offline.facts.serving = None;
    offline.eligible = true;
    offline.stored = Some(document(false));
    offline.step = RefreshStep::Publish;
    assert_eq!(offline.next(published()), Ok(Next::Done(())));
    let mut device = refresh();
    device.stored = Some(document(false));
    device.step = RefreshStep::Publish;
    assert_eq!(device.next(published()), Ok(Next::Done(())));
}

fn departure(departing: bool) -> DepartureStateOperation {
    let mut operation = DepartureStateOperation::new(REALM, node(), departing, facts());
    operation.stamp(NOW);
    operation
}

#[test]
fn departure_records_report() {
    let mut operation = departure(true);
    assert_eq!(operation.first(), Ok(Next::Call(row_call(node()))));
    let stored = document(false);
    let answer = operation.next(row(Some(stored.clone())));
    assert_eq!(answer, inputs_turn(Some(&stored)));
    let answer = operation.next(child::<_, InfoFlowError>(Ok(inputs(Vec::new()))));
    let report = ComputeDepartureReport {
        departed_at_ms: NOW,
        membership_generation: 2,
        unresolved: Vec::new(),
        truncated: false,
    };
    let row_write = encoded_row(COMPUTE_DEPARTURE_KEYSPACE, DEPARTURE_KEY, &report).unwrap();
    assert_eq!(answer, Ok(Next::Call(IoCall::Write(vec![row_write]))));
    let revise = revise_call(REALM, node(), leaving_change(true), NOW);
    assert_eq!(operation.next(IoResult::Done), Ok(Next::Call(revise)));
    let publish = publish_call(REALM, node(), false);
    assert_eq!(operation.next(written(true)), Ok(Next::Call(publish)));
    assert_eq!(operation.next(published()), Ok(Next::Done(true)));
}

#[test]
fn return_keeps_drain() {
    // Returning reads the operator flag and the start fence; a kept drain ends at once.
    let fenced = DrainState {
        start_fenced: true,
        ..DrainState::default()
    };
    for answer in [drain(true), child::<_, DrainStateError>(Ok(fenced))] {
        let mut operation = departure(false);
        operation.first().unwrap();
        let stored = NodeInfoDocument {
            compute_draining: true,
            ..document(false)
        };
        let read = IoCall::child(DrainStateOperation::new());
        assert_eq!(operation.next(row(Some(stored))), Ok(Next::Call(read)));
        assert_eq!(operation.next(answer), Ok(Next::Done(false)));
    }
}

#[test]
fn return_skips_report() {
    let mut operation = departure(false);
    operation.stored = Some(document(true));
    operation.step = DepartureStep::Drain;
    operation.next(drain(false)).unwrap();
    let answer = operation.next(child::<_, InfoFlowError>(Ok(inputs(Vec::new()))));
    let revise = revise_call(REALM, node(), leaving_change(false), NOW);
    assert_eq!(answer, Ok(Next::Call(revise)));
    assert_eq!(operation.next(written(false)), Ok(Next::Done(false)));
}

#[test]
fn report_stays_bounded() {
    let record = |seed: u128| JobReservationRecord {
        execution_id: Ulid::from(seed),
        ..reservation()
    };
    let count = MAX_UNRESOLVED_EXECUTIONS as u128 + 1;
    let held = (0..count).rev().map(record).collect();
    let report = departure_report(&inputs(held), NOW);
    assert!(report.truncated);
    assert_eq!(report.unresolved.len(), MAX_UNRESOLVED_EXECUTIONS);
    assert_eq!(report.unresolved[0], Ulid::from(0));
}

fn reservation() -> JobReservationRecord {
    let job_id = aruna_core::structs::execution::job::identity::JobId::from_bytes([1; 16]);
    JobReservationRecord {
        execution_id: Ulid::nil(),
        job_id,
        logical_job_id: job_id,
        resources: aruna_core::structs::execution::job::family::EffectiveResources {
            cpu_cores: 1,
            ram_bytes: 1,
            disk_bytes: 0,
            max_walltime_ms: 1,
            preemptible: false,
            gpus: 0,
        },
        created_at_ms: 1,
        subject_generation: 1,
        subject_digest: [0; 32],
        config_clock: Default::default(),
        backend: "default".to_string(),
        config_generation: 0,
        config_digest: [0; 32],
    }
}

fn operator_drain() -> OperatorDrainOperation {
    let mut operation = OperatorDrainOperation::new(REALM, node(), true, facts());
    operation.stamp(NOW);
    operation
}

#[test]
fn drain_republishes_revision() {
    let mut operation = operator_drain();
    let flag = IoCall::retry(SetDrainOperation::new(true), b"operator-drain");
    assert_eq!(operation.first(), Ok(Next::Call(flag)));
    let answer = operation.next(child::<_, IoError>(Ok(true)));
    assert_eq!(answer, Ok(Next::Call(row_call(node()))));
    let stored = document(false);
    let answer = operation.next(row(Some(stored.clone())));
    assert_eq!(answer, inputs_turn(Some(&stored)));
    let change = InfoChange::Snapshots {
        reservation: inputs(Vec::new()).reservation,
        demand: ComputeDemandSnapshot::default(),
    };
    let revise = revise_call(REALM, node(), change, NOW);
    let answer = operation.next(child::<_, InfoFlowError>(Ok(inputs(Vec::new()))));
    assert_eq!(answer, Ok(Next::Call(revise)));
    let publish = publish_call(REALM, node(), false);
    assert_eq!(operation.next(written(true)), Ok(Next::Call(publish)));
    assert_eq!(operation.next(published()), Ok(Next::Done(true)));
}

#[test]
fn matching_drain_ends() {
    let mut matching = operator_drain();
    let answer = matching.next(child::<_, IoError>(Ok(false)));
    assert_eq!(answer, Ok(Next::Done(false)));
    // A flag set before the first advertisement still counts as changed.
    let mut early = operator_drain();
    early.step = DrainStep::Row;
    assert_eq!(early.next(row(None)), Ok(Next::Done(true)));
}

#[test]
fn observe_follows_mode() {
    let scan = SubjectScanResult::default();
    let mut operation = ObservePlacementOperation::new(REALM, node(), NOW, facts());
    let sync = IoCall::child(SubjectSyncOperation::new(
        REALM,
        node(),
        SubjectTrigger::Observe,
        NOW,
    ));
    assert_eq!(operation.first(), Ok(Next::Call(sync)));
    let synced: SubjectSync = Some((SubjectScanMode::Depart, scan.clone()));
    let answer = operation.next(child::<_, SubjectScanError>(Ok(synced)));
    let depart = DepartureStateOperation::new(REALM, node(), true, facts());
    assert_eq!(answer, Ok(Next::Call(IoCall::child(depart))));
    // A failed departure publication never fails the scan.
    let failed = child::<bool, _>(Err(InfoFlowError::Step("down".to_string())));
    assert_eq!(operation.next(failed), Ok(Next::Done(Some(scan))));
    let mut idle = ObservePlacementOperation::new(REALM, node(), NOW, facts());
    let answer = idle.next(child::<SubjectSync, SubjectScanError>(Ok(None)));
    assert_eq!(answer, Ok(Next::Done(None)));
}

#[test]
fn group_demand_merges() {
    let group = Ulid::from_parts(1, 1);
    let mut operation = GroupDemandOperation::new(REALM, node(), group, BTreeMap::new());
    assert_eq!(operation.first(), Ok(Next::Call(config_call(REALM))));
    let demand = DemandSnapshotOperation::new(AdvertisementEpoch::default());
    let answer = operation.next(child::<_, GetConfigError>(Ok(config())));
    assert_eq!(answer, Ok(Next::Call(IoCall::child(demand))));
    let local = ComputeDemandSnapshot::default();
    let expected = merge_view(local.clone(), &[node()], node(), &BTreeMap::new(), &group);
    let answer = operation.next(child::<_, DemandError>(Ok(local)));
    assert_eq!(answer, Ok(Next::Done(expected)));
}
