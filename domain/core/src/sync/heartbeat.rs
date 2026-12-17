//! Defines the heartbeat a realm node pushes to its peers with its live telemetry. Heartbeats are
//! kept in memory only; the durable advertisement stays the NodeInfo document.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::compute::quota::{ComputeDemandSnapshot, ComputeReservationSnapshot, SnapshotError};
use crate::compute::{ExecutorAvailability, MAX_ADVERTISED_EXECUTORS};
use crate::id::NodeId;
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::policy::MAX_KIND_LEN;
use crate::structs::storage::node_info::{AdvertisementEpoch, NodeInfoDocument, NodeUtilization};

/// How recently a peer must have reached this node to count as seen. A device beats every 60
/// seconds and shuffles which node it asks, so three beats keep one skipped turn from reading as gone.
pub const PEER_CONTACT_WINDOW: Duration = Duration::from_secs(180);

/// Whether a peer last seen at `seen_ms` still counts as seen at `now_ms`.
pub fn seen_recently(seen_ms: u64, now_ms: u64) -> bool {
    now_ms.saturating_sub(seen_ms) <= PEER_CONTACT_WINDOW.as_millis() as u64
}

/// Largest encoded heartbeat a peer accepts.
pub const MAX_HEARTBEAT_BYTES: usize = 32 * 1024;
/// Interval between two heartbeats. Peers treat a heartbeat older than three intervals as stale
/// telemetry.
pub const INFO_PUBLISH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
/// Oldest heartbeat that still counts as current telemetry: three missed intervals.
pub const MAX_HEARTBEAT_AGE: std::time::Duration =
    std::time::Duration::from_secs(3 * INFO_PUBLISH_INTERVAL.as_secs());
/// Deadline for reading or sending one heartbeat.
pub const HEARTBEAT_IO_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// One heartbeat. `epoch` names the committed advertisement it belongs to, with the send time as
/// `observed_at_ms`; `sequence` grows by one per heartbeat of one process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeHeartbeat {
    pub realm_id: RealmId,
    pub epoch: AdvertisementEpoch,
    pub sequence: u64,
    pub utilization: NodeUtilization,
    /// Availability per advertised backend name, ordered by name.
    pub availability: Vec<(String, ExecutorAvailability)>,
    pub reservation: ComputeReservationSnapshot,
    pub demand: ComputeDemandSnapshot,
    /// Background jobs the sender runs right now; `None` from a sender that predates the count.
    /// It must stay the last field, so older peers skip it as trailing bytes.
    pub jobs: Option<RunningJobs>,
}

/// How many leased background jobs a node runs right now. Counts only, never job details.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunningJobs {
    pub total: u32,
    /// The imports among `total`: staging, record imports and storage imports.
    pub imports: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum HeartbeatError {
    #[error("a heartbeat names at most {MAX_ADVERTISED_EXECUTORS} executors")]
    ExecutorCount,
    #[error("backend names must be 1..={MAX_KIND_LEN} bytes, unique and ordered")]
    BackendName,
    #[error("snapshot epochs must name the heartbeat's advertisement")]
    EpochMismatch,
    #[error("a heartbeat is at most {MAX_HEARTBEAT_BYTES} bytes")]
    TooLarge,
    #[error("heartbeat does not decode: {0}")]
    Decode(String),
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),
}

impl NodeHeartbeat {
    /// Bounds, canonical order and snapshots bound to the heartbeat's advertisement.
    pub fn validate(&self) -> Result<(), HeartbeatError> {
        if self.availability.len() > MAX_ADVERTISED_EXECUTORS {
            return Err(HeartbeatError::ExecutorCount);
        }
        let malformed = self
            .availability
            .iter()
            .any(|(name, _)| name.is_empty() || name.len() > MAX_KIND_LEN || name.trim() != name);
        if malformed
            || self
                .availability
                .windows(2)
                .any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(HeartbeatError::BackendName);
        }
        self.demand.validate()?;
        let current = revision(&self.epoch);
        if revision(&self.demand.epoch) != current || revision(&self.reservation.epoch) != current {
            return Err(HeartbeatError::EpochMismatch);
        }
        Ok(())
    }

    /// Ordering key: the advertisement revision first, then the sequence. Wall time is never part
    /// of it, so a sender whose clock jumps still orders correctly.
    pub fn order(&self) -> (u64, u64, u64) {
        let (membership, publisher) = revision(&self.epoch);
        (membership, publisher, self.sequence)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, HeartbeatError> {
        self.validate()?;
        let bytes = postcard::to_allocvec(self)
            .map_err(|error| HeartbeatError::Decode(error.to_string()))?;
        match bytes.len() > MAX_HEARTBEAT_BYTES {
            true => Err(HeartbeatError::TooLarge),
            false => Ok(bytes),
        }
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, HeartbeatError> {
        if bytes.len() > MAX_HEARTBEAT_BYTES {
            return Err(HeartbeatError::TooLarge);
        }
        // A sender that predates `jobs` stops right before it; its `None` is one zero byte.
        // A padded decode that still yields counts was a truncated newer heartbeat instead.
        let heartbeat: Self = postcard::from_bytes(bytes)
            .or_else(
                |error| match postcard::from_bytes::<Self>(&[bytes, &[0]].concat()) {
                    Ok(legacy) if legacy.jobs.is_none() => Ok(legacy),
                    _ => Err(error),
                },
            )
            .map_err(|error| HeartbeatError::Decode(error.to_string()))?;
        heartbeat.validate()?;
        Ok(heartbeat)
    }
}

/// The latest heartbeat held for one node, with its age on the receiver's monotonic clock. The
/// receive time in wall milliseconds is for display only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldHeartbeat {
    pub node_id: NodeId,
    pub heartbeat: NodeHeartbeat,
    pub age_ms: u64,
    pub received_at_ms: u64,
}

/// A heartbeat action the runner carries out with the node's net handle.
#[derive(Clone, Debug, PartialEq)]
pub enum HeartbeatEffect {
    /// Keeps this node's own heartbeat and answers the sync peers of the realm.
    Record(Box<NodeHeartbeat>),
    /// Sends one length-prefixed heartbeat frame to `peer`; no answer is read.
    Push {
        peer: NodeId,
        frame: crate::types::Value,
    },
    /// Keeps a heartbeat `peer` sent when it is newer and `peer` is a sync peer.
    Store {
        peer: NodeId,
        heartbeat: Box<NodeHeartbeat>,
    },
    /// Skips `holder` in holder choices for a while after it failed to serve.
    Avoid { holder: NodeId, now_ms: u64 },
    /// Answers this node, its realm, and the held heartbeats and avoided state of `holders`.
    Holders { holders: Vec<NodeId>, now_ms: u64 },
}

/// What this node knows about candidate holders, from its heartbeat state.
#[derive(Debug, PartialEq)]
pub struct HolderFacts {
    pub local: NodeId,
    pub realm_id: RealmId,
    /// Held heartbeats of the asked holders, fresh or stale.
    pub held: Vec<HeldHeartbeat>,
    /// The asked holders this node avoids for now after a failure.
    pub avoided: Vec<NodeId>,
}

/// The answer to a [`HeartbeatEffect`].
#[derive(Debug, PartialEq)]
pub enum HeartbeatEvent {
    Peers(Vec<NodeId>),
    Pushed,
    PushFailed(String),
    Stored(bool),
    Avoided,
    Holders(Box<HolderFacts>),
}

/// Takes the load, download slots and executor availability of each document from the node's
/// fresh heartbeat when that names the document's advertisement, and clears them otherwise:
/// unknown ranks worst.
pub fn live_telemetry(
    fresh: &BTreeMap<NodeId, HeldHeartbeat>,
    documents: &mut BTreeMap<NodeId, NodeInfoDocument>,
    now_ms: u64,
) {
    for (node_id, document) in documents.iter_mut() {
        let held = fresh.get(node_id).filter(|held| {
            let epoch = &held.heartbeat.epoch;
            (epoch.membership_generation, epoch.publisher_generation)
                == (
                    document.epoch.membership_generation,
                    document.epoch.publisher_generation,
                )
        });
        let observed_at_ms = held.map_or(0, |held| now_ms.saturating_sub(held.age_ms));
        document.utilization.load_permille =
            held.and_then(|held| held.heartbeat.utilization.load_permille);
        document.utilization.download_slots =
            held.and_then(|held| held.heartbeat.utilization.download_slots);
        for executor in &mut document.executors {
            executor.availability = held
                .and_then(|held| {
                    held.heartbeat
                        .availability
                        .iter()
                        .find(|(name, _)| *name == executor.backend)
                })
                .map(|(_, availability)| ExecutorAvailability {
                    observed_at_ms,
                    ..*availability
                });
        }
    }
}

fn revision(epoch: &AdvertisementEpoch) -> (u64, u64) {
    (epoch.membership_generation, epoch.publisher_generation)
}

/// Who this node hears from: itself, and each node's heartbeat age and wall receive time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Heard {
    pub local: Option<NodeId>,
    pub nodes: std::collections::BTreeMap<NodeId, (u64, u64)>,
}

impl Heard {
    /// What the held heartbeats say, seen from `local`.
    pub fn of<'a>(
        local: Option<NodeId>,
        held: impl IntoIterator<Item = (NodeId, &'a HeldHeartbeat)>,
    ) -> Self {
        let nodes = (held.into_iter())
            .map(|(node_id, held)| (node_id, (held.age_ms, held.received_at_ms)))
            .collect();
        Self { local, nodes }
    }
}

/// The node an operation runs on, read once by the input that starts it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Here {
    pub ids: crate::structs::identity::realm::NodeRealm,
    /// The bytes this node's backends can hold, when all of them state a quota.
    pub capacity: Option<u64>,
    pub heard: Heard,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn heartbeat(sequence: u64) -> NodeHeartbeat {
        let epoch = AdvertisementEpoch {
            membership_generation: 2,
            publisher_generation: 7,
            observed_at_ms: 1_000,
        };
        NodeHeartbeat {
            realm_id: RealmId([3; 32]),
            epoch,
            sequence,
            utilization: NodeUtilization {
                storage_bytes_used: 10,
                documents_held: Some(1),
                load_permille: Some(250),
                heartbeat_at_ms: 1_000,
                download_slots: None,
                storage_capacity_bytes: None,
            },
            availability: vec![("docker".into(), availability())],
            reservation: ComputeReservationSnapshot {
                epoch,
                ..ComputeReservationSnapshot::default()
            },
            demand: ComputeDemandSnapshot {
                epoch,
                ..ComputeDemandSnapshot::default()
            },
            jobs: Some(RunningJobs {
                total: 3,
                imports: 2,
            }),
        }
    }

    /// The heartbeat as peers sent it before the job counts.
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct EarlierHeartbeat {
        realm_id: RealmId,
        epoch: AdvertisementEpoch,
        sequence: u64,
        utilization: NodeUtilization,
        availability: Vec<(String, ExecutorAvailability)>,
        reservation: ComputeReservationSnapshot,
        demand: ComputeDemandSnapshot,
    }

    fn earlier(beat: &NodeHeartbeat) -> EarlierHeartbeat {
        EarlierHeartbeat {
            realm_id: beat.realm_id,
            epoch: beat.epoch,
            sequence: beat.sequence,
            utilization: beat.utilization,
            availability: beat.availability.clone(),
            reservation: beat.reservation,
            demand: beat.demand.clone(),
        }
    }

    #[test]
    fn job_counts_compatible() {
        // Peers upgrade one by one, so each side must read the other's heartbeat.
        let beat = heartbeat(5);
        let bytes = beat.to_bytes().unwrap();
        let read_by_older: EarlierHeartbeat = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(read_by_older, earlier(&beat));

        let from_older = postcard::to_allocvec(&earlier(&beat)).unwrap();
        let decoded = NodeHeartbeat::from_bytes(&from_older).unwrap();
        assert_eq!(decoded, NodeHeartbeat { jobs: None, ..beat });
    }

    #[test]
    fn rejects_truncated_counts() {
        // Cut before the imports count, padding would read imports as 0 and pass as valid.
        let bytes = heartbeat(5).to_bytes().unwrap();
        let truncated = &bytes[..bytes.len() - 1];
        assert!(matches!(
            NodeHeartbeat::from_bytes(truncated),
            Err(HeartbeatError::Decode(_))
        ));
    }

    fn availability() -> ExecutorAvailability {
        ExecutorAvailability {
            free_cpu_cores: Some(4),
            free_ram_bytes: None,
            free_disk_bytes: None,
            active_executions: 0,
            observed_at_ms: 1_000,
        }
    }

    #[test]
    fn heartbeat_roundtrips() {
        let beat = heartbeat(3);
        let bytes = beat.to_bytes().expect("heartbeat encodes");
        assert_eq!(NodeHeartbeat::from_bytes(&bytes), Ok(beat));
    }

    /// A newer advertisement revision outranks any sequence of an older one.
    #[test]
    fn revision_orders_first() {
        let older = heartbeat(900);
        let mut newer = heartbeat(1);
        newer.epoch.publisher_generation += 1;
        assert!(newer.order() > older.order());
        assert!(heartbeat(4).order() > heartbeat(3).order());
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 256,
            rng_seed: proptest::test_runner::RngSeed::Fixed(0x4ea7_2026),
            failure_persistence: None,
            ..proptest::prelude::ProptestConfig::default()
        })]

        #[test]
        fn edited_heartbeat_checked(
            sequence in proptest::prelude::any::<u64>(),
            edit in proptest::prelude::any::<(u8, usize, u8)>(),
        ) {
            let beat = heartbeat(sequence);
            let bytes = beat.to_bytes().unwrap();
            let edited = crate::testing::mutated(&bytes, edit.0, edit.1, edit.2);
            match NodeHeartbeat::from_bytes(&edited) {
                // Only a cut right before `jobs` reads as a sender that predates it.
                Ok(decoded) if edited.len() < bytes.len() => {
                    proptest::prop_assert_eq!(decoded, NodeHeartbeat { jobs: None, ..beat });
                }
                Ok(decoded) if edited.len() > bytes.len() => {
                    proptest::prop_assert_eq!(decoded, beat);
                }
                Ok(decoded) => {
                    let encoded = decoded.to_bytes().unwrap();
                    // Padding a cut `jobs` adds one byte; padded varints only shrink.
                    proptest::prop_assert!(encoded.len() <= edited.len() + 1);
                    proptest::prop_assert_eq!(NodeHeartbeat::from_bytes(&encoded), Ok(decoded));
                }
                Err(_) => {}
            }
        }
    }

    #[test]
    fn rejects_unordered_names() {
        let mut beat = heartbeat(1);
        beat.availability = vec![
            ("lab".into(), availability()),
            ("edge".into(), availability()),
        ];
        assert_eq!(beat.validate(), Err(HeartbeatError::BackendName));
        beat.availability = vec![
            ("lab".into(), availability()),
            ("lab".into(), availability()),
        ];
        assert_eq!(beat.validate(), Err(HeartbeatError::BackendName));
        // Two backends of one kind are two names.
        beat.availability = vec![
            ("edge".into(), availability()),
            ("lab".into(), availability()),
        ];
        assert_eq!(beat.validate(), Ok(()));
    }

    #[test]
    fn rejects_foreign_snapshot() {
        let mut beat = heartbeat(1);
        beat.demand.epoch.publisher_generation -= 1;
        assert_eq!(beat.validate(), Err(HeartbeatError::EpochMismatch));
    }

    #[test]
    fn rejects_oversized_frame() {
        assert_eq!(
            NodeHeartbeat::from_bytes(&vec![0; MAX_HEARTBEAT_BYTES + 1]),
            Err(HeartbeatError::TooLarge)
        );
    }
}
