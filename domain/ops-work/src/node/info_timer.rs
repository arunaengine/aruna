//! Runs the node info timer: publishes this node's heartbeat with its next sequence and plans the
//! next one, also after a failed publish, so a transient failure never stops the heartbeat.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::heartbeat::{INFO_PUBLISH_INTERVAL, RunningJobs};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::COMPUTE_DEPARTURE_KEYSPACE;
use aruna_core::node::facts::NodeFacts;
use aruna_core::node::state::{HEARTBEAT_FLOOR_KEY, decode_floor, encode_floor};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{Key, KeySpace, Value};
use tracing::warn;

use crate::node::info::flows::RefreshInfoOperation;
use crate::node::info::inputs::InfoFlowError;
use crate::triggers::{TimerInput, TimerMemory, TimerPlan};

/// How far a start raises the stored floor, durably before its first heartbeat, so peers order
/// that heartbeat above all earlier ones. One process sends far fewer heartbeats than this.
const SEQUENCE_BLOCK: u64 = 1 << 32;

/// One heartbeat run. The first run of a process raises the floor and starts right above it;
/// each later run adds one.
#[derive(Clone, Debug, PartialEq)]
pub struct InfoTimerOperation {
    realm_id: RealmId,
    node_id: NodeId,
    sequence: u64,
    jobs: Option<RunningJobs>,
    facts: NodeFacts,
    step: Step,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    Floor,
    Raise,
    Sync,
    Refresh,
}

impl InfoTimerOperation {
    pub fn new(node_id: NodeId, realm_id: RealmId, input: &TimerInput) -> Self {
        let step = match input.memory.sequence {
            0 => Step::Floor,
            _ => Step::Refresh,
        };
        Self {
            realm_id,
            node_id,
            sequence: input.memory.sequence.saturating_add(1),
            jobs: input.running,
            facts: input.facts.clone(),
            step,
        }
    }

    /// The next heartbeat, which continues from this run's sequence.
    fn plan(&self) -> TimerPlan {
        let memory = TimerMemory {
            sequence: self.sequence,
            ..TimerMemory::default()
        };
        TimerPlan::keep(Some(INFO_PUBLISH_INTERVAL), memory)
    }

    /// Writes the floor one block above the stored one and starts right above it. Only a missing
    /// floor counts as zero; a malformed one fails the run before anything is written or sent.
    fn raise(&mut self, stored: Option<Value>) -> Result<Next<TimerPlan>, IoError> {
        let stored = match stored.map(|row| decode_floor(row.as_ref())) {
            None => 0,
            Some(Ok(floor)) => floor,
            // Read as zero, it would restart below the blocks that peers may hold already.
            Some(Err(_)) => return Err(IoError::Codec("malformed heartbeat floor".into())),
        };
        let floor = stored.saturating_add(SEQUENCE_BLOCK);
        self.sequence = floor.saturating_add(1);
        self.step = Step::Raise;
        let (space, key) = floor_row();
        let row = (space, key, Value::from(&encode_floor(floor)[..]));
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn refresh(&mut self) -> Result<Next<TimerPlan>, IoError> {
        self.step = Step::Refresh;
        let facts = std::mem::take(&mut self.facts);
        let (realm_id, node_id) = (self.realm_id, self.node_id);
        let refresh = RefreshInfoOperation::new(realm_id, node_id, self.sequence, self.jobs, facts);
        Ok(Next::Call(IoCall::child(refresh)))
    }
}

impl Operation for InfoTimerOperation {
    type Output = TimerPlan;
    type Error = IoError;

    /// The floor must be synced before a heartbeat names a sequence above it.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<TimerPlan>, IoError> {
        if self.step == Step::Floor {
            return Ok(Next::Call(IoCall::Read(vec![floor_row()])));
        }
        self.refresh()
    }

    /// A failed floor step fails the run, so the retry keeps an empty memory and raises again.
    fn next(&mut self, result: IoResult) -> Result<Next<TimerPlan>, IoError> {
        match self.step {
            Step::Floor => self.raise(result.value()?),
            // The raised floor is durable before a heartbeat names a sequence above it.
            Step::Raise => {
                result.done()?;
                self.step = Step::Sync;
                Ok(Next::Call(IoCall::Sync))
            }
            Step::Sync => {
                result.done()?;
                self.refresh()
            }
            Step::Refresh => {
                if let Err(error) = result.child::<(), InfoFlowError>()? {
                    warn!(%error, "Failed to publish node info heartbeat");
                }
                Ok(Next::Done(self.plan()))
            }
        }
    }
}

fn floor_row() -> (KeySpace, Key) {
    (COMPUTE_DEPARTURE_KEYSPACE, Key::from(HEARTBEAT_FLOOR_KEY))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::compute::quota::{ComputeDemandSnapshot, ComputeReservationSnapshot};
    use aruna_core::heartbeat::NodeHeartbeat;
    use aruna_core::structs::storage::node_info::{AdvertisementEpoch, NodeUtilization};
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_storage::storage::worker::FjallStorage;

    /// The floor written and the sequence planned by the first run of a process that finds
    /// `stored`. The run syncs the floor before its refresh.
    fn first_run(stored: Option<u64>) -> (u64, u64) {
        let node_id = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let input = TimerInput::new(1_000, None);
        let mut run = InfoTimerOperation::new(node_id, RealmId::from_bytes([2; 32]), &input);
        assert_eq!(run.first(), Ok(Next::Call(IoCall::Read(vec![floor_row()]))));
        let stored = stored.map(|floor| Value::from(floor.to_be_bytes().to_vec()));
        let Ok(Next::Call(IoCall::Write(rows))) = run.next(IoResult::Values(vec![stored])) else {
            panic!("a start writes its raised floor first");
        };
        let [(space, key, value)] = <[_; 1]>::try_from(rows).expect("one floor row");
        assert_eq!((space, key), floor_row());
        let floor = <[u8; 8]>::try_from(value.as_ref()).map(u64::from_be_bytes);
        assert_eq!(run.next(IoResult::Done), Ok(Next::Call(IoCall::Sync)));
        assert!(matches!(
            run.next(IoResult::Done),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let published: Result<(), InfoFlowError> = Ok(());
        let Ok(Next::Done(plan)) = run.next(IoResult::Child(ChildOutcome::new(published))) else {
            panic!("expected the next heartbeat plan");
        };
        (floor.expect("eight floor bytes"), plan.memory.sequence)
    }

    /// A heartbeat of one unchanged advertisement.
    fn heartbeat(sequence: u64) -> NodeHeartbeat {
        let epoch = AdvertisementEpoch {
            membership_generation: 2,
            publisher_generation: 7,
            observed_at_ms: 1_000,
        };
        NodeHeartbeat {
            realm_id: RealmId::from_bytes([2; 32]),
            epoch,
            sequence,
            utilization: NodeUtilization {
                storage_bytes_used: 0,
                documents_held: None,
                load_permille: None,
                heartbeat_at_ms: 1_000,
                download_slots: None,
                storage_capacity_bytes: None,
            },
            availability: Vec::new(),
            reservation: ComputeReservationSnapshot {
                epoch,
                ..ComputeReservationSnapshot::default()
            },
            demand: ComputeDemandSnapshot {
                epoch,
                ..ComputeDemandSnapshot::default()
            },
            jobs: None,
        }
    }

    // A start raises the stored floor by one block; a missing floor counts as zero.
    #[test]
    fn start_raises_floor() {
        assert_eq!(first_run(None), (SEQUENCE_BLOCK, SEQUENCE_BLOCK + 1));
        let raised = 4 * SEQUENCE_BLOCK;
        assert_eq!(first_run(Some(3 * SEQUENCE_BLOCK)), (raised, raised + 1));
    }

    /// A node sent a high sequence, then restarts with an unchanged advertisement, once quickly
    /// and once after a long run. A peer keeps a heartbeat only when it orders above the held one,
    /// so it keeps each first heartbeat and drops a replay from before the restart.
    #[test]
    fn restart_orders_above() {
        let before = heartbeat(500_000);
        let (floor, first) = first_run(None);
        assert!(heartbeat(first).order() > before.order());
        let (floor, second) = first_run(Some(floor));
        assert!(heartbeat(second).order() > heartbeat(first).order());
        let long_run = heartbeat(second + 500_000);
        let (_, third) = first_run(Some(floor));
        let held = heartbeat(third);
        assert!(held.order() > long_run.order());
        assert!(before.order() < held.order() && heartbeat(first).order() < held.order());
    }

    /// Runs the first heartbeat of one process on the store at `path`, then closes the store.
    /// Without a stored node info row the refresh ends right after its read.
    async fn start_process(path: &str) -> u64 {
        let context = DriverContext {
            storage_handle: FjallStorage::open(path).unwrap(),
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        };
        let node_id = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let input = TimerInput::new(1_000, None);
        let run = InfoTimerOperation::new(node_id, RealmId::from_bytes([2; 32]), &input);
        let plan = drive(run, &context).await.unwrap();
        context.storage_handle.close().await;
        plan.memory.sequence
    }

    #[tokio::test]
    async fn floor_survives_reopen() {
        // The floor written by one process is read back from disk by the next start.
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().to_str().unwrap();
        assert_eq!(start_process(path).await, SEQUENCE_BLOCK + 1);
        assert_eq!(start_process(path).await, 2 * SEQUENCE_BLOCK + 1);
    }

    // A present floor of another length fails the run, so nothing is written or sent.
    #[test]
    fn rejects_malformed_floor() {
        let node_id = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let input = TimerInput::new(1_000, None);
        for length in [0, 7, 9] {
            let mut run = InfoTimerOperation::new(node_id, RealmId::from_bytes([2; 32]), &input);
            assert!(matches!(run.first(), Ok(Next::Call(IoCall::Read(_)))));
            let stored = Some(Value::from(vec![0u8; length]));
            assert!(matches!(
                run.next(IoResult::Values(vec![stored])),
                Err(IoError::Codec(_))
            ));
        }
    }

    // A failed publish still plans the next heartbeat, which goes on from this run's sequence.
    #[test]
    fn heartbeat_sequence_advances() {
        let mut input = TimerInput::new(1_000, None);
        input.memory.sequence = 4;
        let node_id = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let mut run = InfoTimerOperation::new(node_id, RealmId::from_bytes([2; 32]), &input);
        assert!(matches!(run.first(), Ok(Next::Call(IoCall::Child(_)))));
        let failed: Result<(), InfoFlowError> = Err(InfoFlowError::Step("boom".to_string()));
        let Ok(Next::Done(plan)) = run.next(IoResult::Child(ChildOutcome::new(failed))) else {
            panic!("expected the next heartbeat plan");
        };
        assert_eq!(plan.after, Some(INFO_PUBLISH_INTERVAL));
        assert_eq!(plan.memory.sequence, 5);
    }
}
