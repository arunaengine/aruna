//! Reads this node's persisted state rows: node info documents and the compute drain state.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use crate::calls::{IoCall, IoError, IoResult, Next};
use crate::compute::quota::ComputeDepartureReport;
use crate::id::NodeId;
use crate::keyspaces::{COMPUTE_DEPARTURE_KEYSPACE, NODE_INFO_KEYSPACE};
use crate::operation::{Operation, TransactionMode};
use crate::rows::values;
use crate::structs::storage::node_info::{NodeInfoDocument, NodeUrls, node_info_key};
use crate::types::{Key, KeySpace, Value};
use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum NodeInfoError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error("a node info document is unreadable: {0}")]
    Decode(String),
    #[error("a node info document breaks its bounds: {0}")]
    Invalid(String),
}

/// The info document rows of `node_ids`, in this order.
fn info_reads(node_ids: impl Iterator<Item = NodeId>) -> Vec<(KeySpace, Key)> {
    node_ids
        .map(|node_id| (NODE_INFO_KEYSPACE, Key::from(node_info_key(node_id))))
        .collect()
}

/// The info documents of `node_ids` that exist, keyed by node id.
#[derive(Debug, PartialEq)]
pub struct ReadInfoOperation {
    node_ids: Vec<NodeId>,
}

impl ReadInfoOperation {
    pub fn new(node_ids: Vec<NodeId>) -> Self {
        Self { node_ids }
    }
}

impl Operation for ReadInfoOperation {
    type Output = BTreeMap<NodeId, NodeInfoDocument>;
    type Error = NodeInfoError;

    fn first(&mut self) -> Result<Next<Self::Output>, NodeInfoError> {
        let reads = info_reads(self.node_ids.iter().copied());
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, NodeInfoError> {
        let IoResult::Values(values) = result else {
            return Err(IoError::Unexpected {
                expected: "IoResult::Values",
                got: "another result",
            }
            .into());
        };
        let mut documents = BTreeMap::new();
        for (node_id, value) in self.node_ids.iter().zip(values) {
            let Some(bytes) = value else {
                continue;
            };
            let document = postcard::from_bytes::<NodeInfoDocument>(bytes.as_ref())
                .map_err(|error| NodeInfoError::Decode(error.to_string()))?;
            documents.insert(*node_id, document);
        }
        Ok(Next::Done(documents))
    }
}

/// The published endpoints of one node, from its info document.
#[derive(Debug, PartialEq)]
pub struct NodeUrlsOperation {
    node_id: NodeId,
}

impl NodeUrlsOperation {
    pub fn new(node_id: NodeId) -> Self {
        Self { node_id }
    }
}

impl Operation for NodeUrlsOperation {
    type Output = Option<NodeUrls>;
    type Error = NodeInfoError;

    fn first(&mut self) -> Result<Next<Self::Output>, NodeInfoError> {
        let reads = info_reads(std::iter::once(self.node_id));
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, NodeInfoError> {
        let [row] = crate::rows::values::<1>(result)?;
        let document = row
            .map(|bytes| postcard::from_bytes::<NodeInfoDocument>(bytes.as_ref()))
            .transpose()
            .map_err(|error| NodeInfoError::Decode(error.to_string()))?;
        Ok(Next::Done(document.map(|document| document.urls)))
    }
}

/// Installs node info documents fetched from the realm: one batch read, then one batch write of
/// those that differ from the stored rows. Nothing is written when one is unreadable or invalid.
#[derive(Debug, PartialEq)]
pub struct InstallInfoOperation {
    documents: Vec<NodeInfoDocument>,
}

impl InstallInfoOperation {
    pub fn new(documents: Vec<NodeInfoDocument>) -> Self {
        Self { documents }
    }

    fn writes(
        &self,
        values: Vec<Option<Value>>,
    ) -> Result<Vec<(KeySpace, Key, Value)>, NodeInfoError> {
        let mut writes = Vec::new();
        for (document, stored) in self.documents.iter().zip(values) {
            let stored = stored
                .map(|bytes| postcard::from_bytes::<NodeInfoDocument>(bytes.as_ref()))
                .transpose()
                .map_err(|error| NodeInfoError::Decode(error.to_string()))?;
            if stored.as_ref() == Some(document) {
                continue;
            }
            // `to_bytes` validates, so a document that broke its bounds is never stored.
            let row = document
                .to_bytes()
                .map_err(|error| NodeInfoError::Invalid(error.to_string()))?;
            let key = Key::from(node_info_key(document.node_id));
            writes.push((NODE_INFO_KEYSPACE, key, Value::from(row)));
        }
        Ok(writes)
    }
}

impl Operation for InstallInfoOperation {
    type Output = ();
    type Error = NodeInfoError;

    /// A fetched document replaces its row whole; the read only skips equal ones.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, NodeInfoError> {
        let reads = info_reads(self.documents.iter().map(|document| document.node_id));
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, NodeInfoError> {
        match result {
            IoResult::Values(values) => Ok(Next::Call(IoCall::Write(self.writes(values)?))),
            IoResult::Done => Ok(Next::Done(())),
            _ => Err(IoError::Unexpected {
                expected: "IoResult::Values or IoResult::Done",
                got: "another result",
            }
            .into()),
        }
    }
}

/// The single durable departure-report row of this node.
pub const DEPARTURE_KEY: &[u8] = b"departure";
/// The operator's own compute drain, kept apart from an observed departure so
/// returning to placement can never silently undrain a node an operator drained.
pub const OPERATOR_DRAIN_KEY: &[u8] = b"operator_drain";
/// The row that holds the start fence up: after a start, until the node caught up.
pub const START_FENCE_KEY: &[u8] = b"start_fence";
/// The wall time at which this node last caught up with the realm config.
pub const LAST_CONTACT_KEY: &[u8] = b"last_contact";
/// Written first in a discard and deleted with the first contact refresh after no reservation is
/// left. While it exists every start discards again.
pub const DISCARD_KEY: &[u8] = b"discard";
/// The sequence floor of this node's heartbeats, eight big-endian bytes. Each process start raises
/// it before its first heartbeat.
pub const HEARTBEAT_FLOOR_KEY: &[u8] = b"heartbeat_floor";
/// Written by `aruna-doctor restore`: the wall time of the restore, eight big-endian bytes. While
/// it exists the start fence stays up; undraining compute deletes it.
pub const RESTORED_KEY: &[u8] = b"restored";
/// Written by `aruna-doctor restore` and deleted by nobody: the same time as `RESTORED_KEY`. Until
/// a later contact this node may lack changes that it made itself.
pub const RESTORE_TIME_KEY: &[u8] = b"restore_time";
/// Written by `aruna-doctor restore`: a random number, four big-endian bytes. This node numbers its
/// events in the series of that name, since peers may hold later ones than the backup.
pub const AUTHOR_SERIES_KEY: &[u8] = b"author_series";

/// Written by `aruna-doctor restore`. While it exists this node serves nobody after a start, since
/// its data can be older than what the other nodes closed or revoked. Catching up deletes it.
pub const START_HOLD_KEY: &[u8] = b"start_hold";

/// The stored bytes of a heartbeat floor.
pub fn encode_floor(floor: u64) -> [u8; 8] {
    floor.to_be_bytes()
}

/// Reads stored heartbeat floor bytes; anything but exactly eight bytes is unreadable.
pub fn decode_floor(bytes: &[u8]) -> Result<u64, std::array::TryFromSliceError> {
    <[u8; 8]>::try_from(bytes).map(u64::from_be_bytes)
}

/// The restore mark row of this node.
pub fn restored_row() -> (KeySpace, Key) {
    (COMPUTE_DEPARTURE_KEYSPACE, Key::from(RESTORED_KEY))
}

/// The row that keeps a restored node closed until it caught up.
pub fn hold_row() -> (KeySpace, Key) {
    (COMPUTE_DEPARTURE_KEYSPACE, Key::from(START_HOLD_KEY))
}

/// The rows `is_behind` compares: the time of the restore, then the last contact.
pub fn behind_rows() -> [(KeySpace, Key); 2] {
    [RESTORE_TIME_KEY, LAST_CONTACT_KEY].map(|key| (COMPUTE_DEPARTURE_KEYSPACE, Key::from(key)))
}

/// Whether this node was restored and had no contact since.
pub fn is_behind(restored: Option<Value>, contact: Option<Value>) -> bool {
    restored.is_some_and(|restored| contact.is_none_or(|contact| contact < restored))
}

/// The row with the series in which this node numbers its events.
pub fn author_series_row() -> (KeySpace, Key) {
    (COMPUTE_DEPARTURE_KEYSPACE, Key::from(AUTHOR_SERIES_KEY))
}

/// Reads the stored series; a node that was never restored has none and stays in series 0.
pub fn decode_series(bytes: Option<&[u8]>) -> Result<u32, std::array::TryFromSliceError> {
    bytes.map_or(Ok(0), |bytes| {
        <[u8; 4]>::try_from(bytes).map(u32::from_be_bytes)
    })
}

#[derive(Debug, Error, PartialEq)]
pub enum DrainStateError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error("the departure report is unreadable: {0}")]
    Decode(String),
}

/// Whether an operator drains this node's compute plane, and the report of its last departure.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DrainState {
    pub operator_draining: bool,
    pub departure: Option<ComputeDepartureReport>,
    /// The start fence holds, so the node advertises a drain until it caught up.
    pub start_fenced: bool,
}

/// Reads the drain rows in one batch read.
#[derive(Debug, Default, PartialEq)]
pub struct DrainStateOperation;

impl DrainStateOperation {
    pub fn new() -> Self {
        Self
    }
}

/// The operator drain row, the departure report row, then the start fence row.
fn drain_reads() -> Vec<(KeySpace, Key)> {
    let read = |key: &[u8]| (COMPUTE_DEPARTURE_KEYSPACE, Key::from(key.to_vec()));
    vec![
        read(OPERATOR_DRAIN_KEY),
        read(DEPARTURE_KEY),
        read(START_FENCE_KEY),
    ]
}

impl Operation for DrainStateOperation {
    type Output = DrainState;
    type Error = DrainStateError;

    fn first(&mut self) -> Result<Next<DrainState>, DrainStateError> {
        Ok(Next::Call(IoCall::Read(drain_reads())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<DrainState>, DrainStateError> {
        let IoResult::Values(values) = result else {
            return Err(IoError::Unexpected {
                expected: "IoResult::Values",
                got: "another result",
            }
            .into());
        };
        let mut values = values.into_iter();
        let (drain, departure) = (values.next().flatten(), values.next().flatten());
        let fence = values.next().flatten();
        let departure = departure
            .map(|bytes| postcard::from_bytes::<ComputeDepartureReport>(bytes.as_ref()))
            .transpose()
            .map_err(|error| DrainStateError::Decode(error.to_string()))?;
        Ok(Next::Done(DrainState {
            operator_draining: drain.is_some(),
            departure,
            start_fenced: fence.is_some(),
        }))
    }
}

/// Sets or clears the operator drain flag; clearing it also deletes a restore mark. True when a
/// row changed; a matching flag without a mark to delete writes nothing.
#[derive(Clone, Debug, PartialEq)]
pub struct SetDrainOperation {
    draining: bool,
    writing: bool,
}

impl SetDrainOperation {
    pub fn new(draining: bool) -> Self {
        Self {
            draining,
            writing: false,
        }
    }
}

fn drain_row() -> (KeySpace, Key) {
    (
        COMPUTE_DEPARTURE_KEYSPACE,
        Key::from(OPERATOR_DRAIN_KEY.to_vec()),
    )
}

impl Operation for SetDrainOperation {
    type Output = bool;
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        Ok(Next::Call(IoCall::Read(vec![drain_row(), restored_row()])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        if self.writing {
            return result.done().map(|()| Next::Done(true));
        }
        let [flag, restored] = values::<2>(result)?;
        let unmarks = !self.draining && restored.is_some();
        if flag.is_some() == self.draining && !unmarks {
            return Ok(Next::Done(false));
        }
        self.writing = true;
        let call = match self.draining {
            true => {
                let (space, key) = drain_row();
                IoCall::Write(vec![(space, key, Value::from(vec![1u8]))])
            }
            false => IoCall::Delete(vec![drain_row(), restored_row()]),
        };
        Ok(Next::Call(call))
    }
}

#[cfg(test)]
mod info_tests {
    use crate::structs::storage::node_info::{NodeUrls, NodeUtilization};

    use super::*;

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn document(node_id: NodeId) -> NodeInfoDocument {
        NodeInfoDocument {
            node_id,
            executors: Vec::new(),
            labels: Default::default(),
            urls: NodeUrls {
                api: None,
                s3: None,
            },
            utilization: NodeUtilization {
                storage_bytes_used: 0,
                documents_held: None,
                load_permille: None,
                heartbeat_at_ms: 0,
                download_slots: None,
                storage_capacity_bytes: None,
            },
            updated_at_ms: 0,
            epoch: Default::default(),
            compute_draining: false,
            leaving: false,
            demand: Default::default(),
            reservation: Default::default(),
        }
    }

    fn reads(node_ids: &[NodeId]) -> Next<BTreeMap<NodeId, NodeInfoDocument>> {
        Next::Call(IoCall::Read(info_reads(node_ids.iter().copied())))
    }

    fn row(document: &NodeInfoDocument) -> Option<Value> {
        Some(Value::from(postcard::to_allocvec(document).unwrap()))
    }

    fn garbled() -> Option<Value> {
        Some(Value::from(vec![0xff; 3]))
    }

    #[test]
    fn keeps_existing_documents() {
        let mut operation = ReadInfoOperation::new(vec![node(1), node(2)]);
        assert_eq!(operation.first(), Ok(reads(&[node(1), node(2)])));
        let answer = IoResult::Values(vec![None, row(&document(node(2)))]);
        let documents = BTreeMap::from([(node(2), document(node(2)))]);
        assert_eq!(operation.next(answer), Ok(Next::Done(documents)));
        let mut empty = ReadInfoOperation::new(Vec::new());
        assert_eq!(empty.first(), Ok(Next::Call(IoCall::Read(Vec::new()))));
        let done = empty.next(IoResult::Values(Vec::new()));
        assert_eq!(done, Ok(Next::Done(BTreeMap::new())));
    }

    #[test]
    fn refuses_bad_answers() {
        let mut garbled_row = ReadInfoOperation::new(vec![node(1)]);
        let answer = garbled_row.next(IoResult::Values(vec![garbled()]));
        assert!(matches!(answer, Err(NodeInfoError::Decode(_))));
        let mut wrong = ReadInfoOperation::new(vec![node(1)]);
        assert!(matches!(
            wrong.next(IoResult::Done),
            Err(NodeInfoError::Io(_))
        ));
    }

    #[test]
    fn install_writes_changes() {
        let (same, changed) = (document(node(1)), document(node(2)));
        let mut stale = changed.clone();
        stale.updated_at_ms = 7;
        let mut operation = InstallInfoOperation::new(vec![same.clone(), changed.clone()]);
        let first = operation.first().unwrap();
        assert_eq!(
            first,
            Next::Call(IoCall::Read(info_reads([node(1), node(2)].into_iter())))
        );
        let write = vec![(
            NODE_INFO_KEYSPACE,
            Key::from(node_info_key(node(2))),
            Value::from(changed.to_bytes().unwrap()),
        )];
        let answer = IoResult::Values(vec![row(&same), row(&stale)]);
        assert_eq!(operation.next(answer), Ok(Next::Call(IoCall::Write(write))));
        assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(())));
        // Stored rows that match write nothing; an unreadable row stops the install.
        let mut unchanged = InstallInfoOperation::new(vec![same.clone()]);
        let answer = unchanged.next(IoResult::Values(vec![row(&same)]));
        assert_eq!(answer, Ok(Next::Call(IoCall::Write(Vec::new()))));
        let mut stopped = InstallInfoOperation::new(vec![same]);
        let answer = stopped.next(IoResult::Values(vec![garbled()]));
        assert!(matches!(answer, Err(NodeInfoError::Decode(_))));
        assert!(matches!(
            stopped.next(IoResult::Woke),
            Err(NodeInfoError::Io(_))
        ));
    }
}

#[cfg(test)]
mod urls_tests {
    use super::*;

    #[test]
    fn missing_node_urls() {
        let node_id = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let mut operation = NodeUrlsOperation::new(node_id);
        let read = IoCall::Read(info_reads(std::iter::once(node_id)));
        assert_eq!(operation.first(), Ok(Next::Call(read)));
        let answer = operation.next(IoResult::Values(vec![None]));
        assert_eq!(answer, Ok(Next::Done(None)));
        let garbled = IoResult::Values(vec![Some(Value::from(vec![0xff]))]);
        assert!(matches!(
            operation.next(garbled),
            Err(NodeInfoError::Decode(_))
        ));
    }
}

#[cfg(test)]
mod drain_tests {
    use ulid::Ulid;

    use super::*;

    fn report() -> ComputeDepartureReport {
        ComputeDepartureReport {
            departed_at_ms: 5,
            membership_generation: 2,
            unresolved: vec![Ulid::from_parts(1, 1)],
            truncated: false,
        }
    }

    #[test]
    fn floor_round_trips() {
        let floor = (5_u64 << 32) + 1;
        assert_eq!(decode_floor(&encode_floor(floor)).ok(), Some(floor));
        for length in [0, 7, 9] {
            assert!(decode_floor(&vec![0; length]).is_err());
        }
    }

    #[test]
    fn reads_drain_rows() {
        let encoded = Value::from(postcard::to_allocvec(&report()).unwrap());
        let cases = [
            (vec![None, None, None], DrainState::default()),
            (
                vec![
                    Some(Value::from(vec![1])),
                    Some(encoded),
                    Some(Value::from(vec![])),
                ],
                DrainState {
                    operator_draining: true,
                    departure: Some(report()),
                    start_fenced: true,
                },
            ),
        ];
        for (values, expected) in cases {
            let mut operation = DrainStateOperation::new();
            let read = Next::Call(IoCall::Read(drain_reads()));
            assert_eq!(operation.first(), Ok(read));
            let answer = operation.next(IoResult::Values(values));
            assert_eq!(answer, Ok(Next::Done(expected)));
        }
    }

    #[test]
    fn refuses_bad_answers() {
        let mut garbled = DrainStateOperation::new();
        let values = vec![None, Some(Value::from(vec![0xff; 3])), None];
        let answer = garbled.next(IoResult::Values(values));
        assert!(matches!(answer, Err(DrainStateError::Decode(_))));
        let mut wrong = DrainStateOperation::new();
        let answer = wrong.next(IoResult::Done);
        assert!(matches!(answer, Err(DrainStateError::Io(_))));
    }

    #[test]
    fn sets_flag_once() {
        // A changed flag is written or deleted; a matching one ends without a write.
        let flag = || IoResult::Values(vec![Some(Value::from(vec![1])), None]);
        let unset = || IoResult::Values(vec![None, None]);
        let mut drain = SetDrainOperation::new(true);
        let read = IoCall::Read(vec![drain_row(), restored_row()]);
        assert_eq!(drain.first(), Ok(Next::Call(read)));
        let (space, key) = drain_row();
        let write = IoCall::Write(vec![(space, key, Value::from(vec![1]))]);
        assert_eq!(drain.next(unset()), Ok(Next::Call(write)));
        assert_eq!(drain.next(IoResult::Done), Ok(Next::Done(true)));
        let mut release = SetDrainOperation::new(false);
        let delete = IoCall::Delete(vec![drain_row(), restored_row()]);
        assert_eq!(release.next(flag()), Ok(Next::Call(delete)));
        assert_eq!(release.next(IoResult::Done), Ok(Next::Done(true)));
        assert_eq!(
            SetDrainOperation::new(true).next(flag()),
            Ok(Next::Done(false))
        );
        assert_eq!(
            SetDrainOperation::new(false).next(unset()),
            Ok(Next::Done(false))
        );
    }

    #[test]
    fn undrain_clears_restore() {
        // Undraining deletes a restore mark also without a drain flag; draining keeps the mark.
        let marked = || IoResult::Values(vec![None, Some(Value::from(vec![0; 8]))]);
        let mut release = SetDrainOperation::new(false);
        let delete = IoCall::Delete(vec![drain_row(), restored_row()]);
        assert_eq!(release.next(marked()), Ok(Next::Call(delete)));
        assert_eq!(release.next(IoResult::Done), Ok(Next::Done(true)));
        let (space, key) = drain_row();
        let write = IoCall::Write(vec![(space, key, Value::from(vec![1]))]);
        let drain = SetDrainOperation::new(true).next(marked());
        assert_eq!(drain, Ok(Next::Call(write)));
    }
}
