//! Revalidates this node's registered copies after its own placement subject changed.
//! It advances the stored subject, rescans the inventory and decides every registration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::{MANAGED_COPY_KEYSPACE, NODE_SUBJECT_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::row_plan::{PlanOperation, PlanRows, PlanStop, Planned, RowPlan};
use aruna_core::rows::{HeldChange, PrefixPages, values};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::node_subject::{NODE_SUBJECT_KEY, NodeSubjectRecord};
use aruna_core::structs::placement::policy::PlacementSubject;
use aruna_core::structs::storage::blob::{
    ManagedCopyKey, ManagedCopyQuarantine, ManagedCopyRecord, ManagedCopyState,
};
use aruna_core::types::{Key, KeySpace, Value};
use thiserror::Error;
use tracing::debug;

use aruna_core::managed_copy::{COPY_PAGE_LIMIT, ManagedCopyError};

use super::gate::{GateContext, PolicyGateError, PolicyGateOutcome, gate_decision, write_gate};
use super::read::ReadPolicyError;

type ScanTurn = Result<Next<SubjectScanResult>, SubjectScanError>;
/// A copy row as it was read, and its record.
type SeenCopy = (Value, ManagedCopyRecord);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubjectScanMode {
    /// An observed subject change, a restart, or an interrupted revalidation.
    Revalidate(ManagedCopyQuarantine),
    /// This node is leaving: every copy is recorded unresolved and none is
    /// restored. Departure is never blocked by what the scan finds.
    Depart,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SubjectScanConfig {
    pub realm_id: RealmId,
    /// The subject this node observes for itself right now.
    pub observed: PlacementSubject,
    pub mode: SubjectScanMode,
    pub now_ms: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SubjectScanResult {
    pub generation: u64,
    pub scanned: usize,
    pub quarantined: usize,
    pub restored: usize,
}

#[derive(Debug, Error, PartialEq)]
pub enum SubjectScanError {
    #[error(transparent)]
    Copy(#[from] ManagedCopyError),
    #[error(transparent)]
    Gate(#[from] PolicyGateError),
    #[error(transparent)]
    Conversion(#[from] aruna_core::errors::ConversionError),
    #[error("unexpected event in state {0}")]
    InvalidEvent(&'static str),
    #[error(transparent)]
    Io(#[from] aruna_core::calls::IoError),
}

#[derive(Debug, PartialEq)]
pub struct SubjectScanOperation {
    config: SubjectScanConfig,
    state: ScanState,
    /// The subject row as it was read or last written.
    stored: Option<Value>,
    record: Option<NodeSubjectRecord>,
    pages: PrefixPages,
    /// Rows of the current page still to decide, in reverse order.
    pending: Vec<SeenCopy>,
    current: Option<SeenCopy>,
    /// Whether a copy changed while it was decided, so the next scan has to decide it.
    changed: bool,
    result: SubjectScanResult,
}

#[derive(Debug, PartialEq)]
enum ScanState {
    ReadRecord,
    WriteRecord,
    Scan,
    Gate,
    Transition(ManagedCopyState),
    Clear,
}

impl Operation for SubjectScanOperation {
    type Output = SubjectScanResult;
    type Error = SubjectScanError;

    fn first(&mut self) -> ScanTurn {
        self.state = ScanState::ReadRecord;
        let row = (NODE_SUBJECT_KEYSPACE, Key::from(NODE_SUBJECT_KEY.to_vec()));
        Ok(Next::Call(IoCall::Read(vec![row])))
    }

    fn next(&mut self, result: IoResult) -> ScanTurn {
        match self.state {
            ScanState::ReadRecord => {
                let [value] = values::<1>(result)?;
                self.stored = value.clone();
                self.handle_record(value)
            }
            // A subject that advanced meanwhile decides again.
            ScanState::WriteRecord => match result.child::<bool, IoError>()?? {
                true => Ok(self.scan_page()),
                false => self.first(),
            },
            ScanState::Scan => self.handle_page(result),
            ScanState::Gate => self.finish_gate(result),
            ScanState::Transition(state) => {
                match result.child::<Option<bool>, IoError>()?? {
                    Some(true) => self.count(state),
                    Some(false) => self.changed = true,
                    None => {}
                }
                self.next_copy()
            }
            // A subject that advanced meanwhile stays blocked until its own scan ends.
            ScanState::Clear => {
                result.child::<bool, IoError>()??;
                Ok(self.complete())
            }
        }
    }
}

impl SubjectScanOperation {
    pub fn new(config: SubjectScanConfig) -> Self {
        Self {
            config,
            state: ScanState::ReadRecord,
            stored: None,
            record: None,
            pages: PrefixPages::new(
                MANAGED_COPY_KEYSPACE,
                Key::from(Vec::new()),
                COPY_PAGE_LIMIT,
            ),
            pending: Vec::new(),
            current: None,
            changed: false,
            result: SubjectScanResult::default(),
        }
    }

    fn gate_context(&self) -> Option<GateContext> {
        // This walk is the revalidation the block waits for, so it evaluates
        // under the new subject instead of refusing itself.
        self.record.as_ref().map(|record| GateContext {
            realm_id: self.config.realm_id,
            subject: record.subject.clone(),
            now_ms: self.config.now_ms,
            admitting: true,
        })
    }

    fn write_record(&mut self, record: NodeSubjectRecord, next: ScanState) -> ScanTurn {
        let value = Value::from(record.to_bytes()?);
        self.result.generation = record.subject.generation;
        self.record = Some(record);
        self.state = next;
        let (space, key) = (NODE_SUBJECT_KEYSPACE, Key::from(NODE_SUBJECT_KEY.to_vec()));
        let change = HeldChange {
            held: vec![(space, key.clone(), self.stored.replace(value.clone()))],
            writes: vec![(space, key, value)],
            ..HeldChange::default()
        };
        Ok(Next::Call(change.into_call()))
    }

    fn scan_page(&mut self) -> Next<SubjectScanResult> {
        self.state = ScanState::Scan;
        Next::Call(self.pages.call())
    }

    fn next_copy(&mut self) -> ScanTurn {
        let Some((seen, record)) = self.pending.pop() else {
            return match self.pages.done() {
                true => self.finish(),
                false => Ok(self.scan_page()),
            };
        };
        self.result.scanned += 1;
        if let SubjectScanMode::Depart = self.config.mode {
            return self.transition((seen, record), ManagedCopyState::UnresolvedDeparted);
        }
        // A copy row names its bucket but not the owning group, so revalidation
        // re-checks the subject alone; ownership is decided when a copy lands.
        match write_gate(self.gate_context().as_ref(), &record.policies, None) {
            Ok(None) => self.decide((seen, record), Ok(())),
            Ok(Some(gate)) => {
                self.current = Some((seen, record));
                self.state = ScanState::Gate;
                Ok(Next::Call(IoCall::child(gate)))
            }
            Err(error) => self.decide((seen, record), Err(error)),
        }
    }

    fn finish_gate(&mut self, result: IoResult) -> ScanTurn {
        let copy = self
            .current
            .take()
            .ok_or(SubjectScanError::InvalidEvent("Gate"))?;
        let decision = result
            .child::<PolicyGateOutcome, ReadPolicyError>()?
            .map_err(PolicyGateError::from)
            .and_then(gate_decision);
        self.decide(copy, decision)
    }

    /// A copy that no longer satisfies its own refs is quarantined; one that
    /// does is restored, so a completed revalidation can end the transition.
    fn decide(&mut self, copy: SeenCopy, decision: Result<(), PolicyGateError>) -> ScanTurn {
        // Departure records every row unresolved without deciding it, so a
        // decision taken in that mode is a state error, not a quarantine.
        let quarantine = match self.config.mode {
            SubjectScanMode::Revalidate(reason) => reason,
            SubjectScanMode::Depart => return Err(SubjectScanError::InvalidEvent("Decide")),
        };
        let state = match decision {
            Ok(()) => ManagedCopyState::Registered,
            Err(_) => ManagedCopyState::Quarantined(quarantine),
        };
        self.transition(copy, state)
    }

    fn count(&mut self, state: ManagedCopyState) {
        match state {
            ManagedCopyState::Registered => self.result.restored += 1,
            ManagedCopyState::Quarantined(_) => self.result.quarantined += 1,
            ManagedCopyState::UnresolvedDeparted => {}
        }
    }

    /// A restored copy is rewritten under the subject that just admitted it, so
    /// its row never claims a generation this node no longer advertises. A copy that changed or
    /// went since the page was read stays as it is.
    fn transition(&mut self, (seen, record): SeenCopy, state: ManagedCopyState) -> ScanTurn {
        let generation = match state {
            ManagedCopyState::Registered => self.result.generation,
            _ => record.subject_generation,
        };
        if record.state == state && record.subject_generation == generation {
            self.count(state);
            return self.next_copy();
        }
        let mut record = record.stored_under(generation);
        record.state = state;
        let (_, key, value) = copy_row(&record)?;
        self.state = ScanState::Transition(state);
        let plan = WriteCopyPlan { key, seen, value };
        let seed = plan.key.clone();
        Ok(Next::Call(IoCall::retry_with(
            move || PlanOperation::new(plan.clone()),
            seed.as_ref(),
        )))
    }

    /// Serving resumes only once no non-compliant registration remains, and a
    /// departing node never resumes at all.
    fn finish(&mut self) -> ScanTurn {
        let record = self
            .record
            .clone()
            .ok_or(SubjectScanError::InvalidEvent("Clear"))?;
        let departs = matches!(self.config.mode, SubjectScanMode::Depart);
        // The timer scans again after an error only.
        if self.changed && !departs {
            return Err(IoError::Conflict.into());
        }
        if self.result.quarantined > 0 || departs {
            return Ok(self.complete());
        }
        self.write_record(record.cleared(), ScanState::Clear)
    }

    fn complete(&mut self) -> Next<SubjectScanResult> {
        debug!(
            generation = self.result.generation,
            scanned = self.result.scanned,
            quarantined = self.result.quarantined,
            restored = self.result.restored,
            departing = matches!(self.config.mode, SubjectScanMode::Depart),
            "Placement subject scan finished"
        );
        Next::Done(self.result.clone())
    }

    fn handle_record(&mut self, value: Option<Value>) -> ScanTurn {
        let stored = value
            .map(|value| NodeSubjectRecord::from_bytes(value.as_ref()))
            .transpose()?;
        let Some(stored) = stored else {
            // A node with no record has never advertised: seed it blocked and
            // let this very scan decide whatever inventory already exists.
            let mut seeded = NodeSubjectRecord::seed(self.config.observed.clone())
                .map_err(PolicyGateError::from)?;
            seeded.serving_blocked = true;
            seeded.policy_draining = true;
            return self.write_record(seeded, ScanState::WriteRecord);
        };
        match stored.advance(self.config.observed.clone())? {
            Some(advanced) => self.write_record(advanced, ScanState::WriteRecord),
            None if matches!(self.config.mode, SubjectScanMode::Depart) => {
                // Departure stops new admission even when the subject itself is
                // unchanged, then records the inventory unresolved.
                let mut leaving = stored;
                leaving.serving_blocked = true;
                leaving.policy_draining = true;
                self.write_record(leaving, ScanState::WriteRecord)
            }
            None => {
                self.result.generation = stored.subject.generation;
                let blocked = stored.serving_blocked;
                self.record = Some(stored);
                match blocked {
                    true => Ok(self.scan_page()),
                    // Nothing changed and nothing is blocked: no copy can have
                    // become non-compliant, so the scan costs nothing.
                    false => Ok(self.complete()),
                }
            }
        }
    }

    fn handle_page(&mut self, result: IoResult) -> ScanTurn {
        let rows = self.pages.take(result)?;
        if rows.is_empty() {
            return self.finish();
        }
        let mut pending = Vec::with_capacity(rows.len());
        for (key, value) in rows {
            ManagedCopyKey::from_bytes(key.as_ref()).map_err(ManagedCopyError::from)?;
            let record = ManagedCopyRecord::from_bytes(value.as_ref())?;
            pending.push((value, record));
        }
        pending.reverse();
        self.pending = pending;
        self.next_copy()
    }
}

/// Rewrites one copy row only while it is as it was read, so a released file is not put back.
/// Answers whether it did, or nothing if the copy is gone.
#[derive(Clone, Debug, PartialEq)]
struct WriteCopyPlan {
    key: Key,
    seen: Value,
    value: Value,
}

impl RowPlan for WriteCopyPlan {
    type Output = Option<bool>;
    type Error = IoError;

    fn plan(&self, rows: &mut PlanRows) -> Result<Planned<Option<bool>>, PlanStop<IoError>> {
        let (space, key) = (MANAGED_COPY_KEYSPACE, self.key.clone());
        let stored = rows.read(space, key.clone())?;
        if stored.as_ref() != Some(&self.seen) {
            return Ok(Planned::output(stored.map(|_| false)));
        }
        Ok(Planned::changes(
            Some(true),
            Vec::new(),
            vec![(space, key, self.value.clone())],
        ))
    }
}

/// The stored row of one managed copy.
fn copy_row(record: &ManagedCopyRecord) -> Result<(KeySpace, Key, Value), ManagedCopyError> {
    Ok((
        MANAGED_COPY_KEYSPACE,
        record.key().to_bytes()?.into(),
        record.to_bytes()?.into(),
    ))
}

#[cfg(test)]
mod pure_tests {
    use super::{
        ScanTurn, SubjectScanConfig, SubjectScanMode, SubjectScanOperation, WriteCopyPlan, copy_row,
    };
    use aruna_core::calls::{ChildOutcome, IoError};
    use aruna_core::calls::{IoCall, IoResult, Next};
    use aruna_core::id::NodeId;
    use aruna_core::keyspaces::{MANAGED_COPY_KEYSPACE, NODE_SUBJECT_KEYSPACE};
    use aruna_core::operation::Operation;
    use aruna_core::row_plan::PlanOperation;
    use aruna_core::rows::HeldChange;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::placement::node_subject::{NODE_SUBJECT_KEY, NodeSubjectRecord};
    use aruna_core::structs::placement::policy::{PlacementPolicyRef, PlacementSubject};
    use aruna_core::structs::storage::blob::{
        BackendLocation, BackendRef, ManagedCopyQuarantine, ManagedCopyRecord, ManagedCopyState,
        VersionKey,
    };
    use aruna_core::structs::storage::format::StoredFormat;
    use aruna_core::types::{Key, KeySpace, Value};
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_runner::testing::{
        assert_serial, child_changes, memory_context, read_value, write_entries,
    };
    use std::collections::{BTreeMap, HashMap};
    use std::time::UNIX_EPOCH;
    use ulid::Ulid;

    fn node() -> NodeId {
        iroh::SecretKey::from_bytes(&[5u8; 32]).public()
    }

    fn subject(location: &str) -> PlacementSubject {
        PlacementSubject {
            node_id: node(),
            generation: 1,
            location: location.to_string(),
            labels: BTreeMap::new(),
            executor_kind: None,
            local_to_controller: true,
        }
    }

    fn copy(state: ManagedCopyState, refs: Vec<PlacementPolicyRef>) -> ManagedCopyRecord {
        ManagedCopyRecord::new(
            VersionKey::new("bucket", "file.txt", Ulid::from_bytes([4u8; 16])),
            node(),
            BackendLocation {
                backend: BackendRef::node_default(),
                storage_class: None,
                root: "/data".to_string(),
                storage_bucket: "aruna".to_string(),
                backend_path: "objects/one".to_string(),
                ulid: Ulid::from_bytes([5u8; 16]),
                format: StoredFormat::default(),
                created_by: Default::default(),
                created_at: UNIX_EPOCH,
                staging: false,
                partial: false,
                blob_size: 3,
                hashes: HashMap::new(),
            },
            refs,
            7,
            state,
        )
        .expect("record builds")
    }

    fn operation(mode: SubjectScanMode, location: &str) -> SubjectScanOperation {
        SubjectScanOperation::new(SubjectScanConfig {
            realm_id: RealmId::from_bytes([3u8; 32]),
            observed: subject(location),
            mode,
            now_ms: 1_000,
        })
    }

    fn stored(record: &NodeSubjectRecord) -> IoResult {
        IoResult::Values(vec![Some(
            record.to_bytes().expect("record encodes").into(),
        )])
    }

    fn page(records: Vec<ManagedCopyRecord>) -> IoResult {
        IoResult::Page {
            rows: records
                .into_iter()
                .map(|record| {
                    (
                        record.key().to_bytes().expect("key encodes").into(),
                        record.to_bytes().expect("record encodes").into(),
                    )
                })
                .collect(),
            next: None,
        }
    }

    /// The one row a turn writes in `space` while the stored row still holds `seen`.
    fn changed(turn: ScanTurn, space: KeySpace, seen: Vec<u8>) -> Value {
        let Ok(Next::Call(call)) = turn else {
            panic!("expected a row change, got {turn:?}");
        };
        let changes = child_changes(call, |_| Some(Value::from(seen.clone())));
        let [(written, _, value)] = changes.writes.as_slice() else {
            panic!("expected one row, got {changes:?}");
        };
        assert_eq!(*written, space);
        value.clone()
    }

    /// The subject record a turn writes over `seen`.
    fn written(turn: ScanTurn, seen: &NodeSubjectRecord) -> NodeSubjectRecord {
        let value = changed(turn, NODE_SUBJECT_KEYSPACE, seen.to_bytes().unwrap());
        NodeSubjectRecord::from_bytes(&value).expect("record decodes")
    }

    /// The managed copy row a turn writes over `seen`.
    fn copy_write(turn: ScanTurn, seen: &ManagedCopyRecord) -> ManagedCopyRecord {
        let value = changed(turn, MANAGED_COPY_KEYSPACE, seen.to_bytes().unwrap());
        ManagedCopyRecord::from_bytes(&value).expect("record decodes")
    }

    fn stored_subject() -> IoResult {
        IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true)))
    }

    fn settled_copy() -> IoResult {
        IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(Some(true))))
    }

    // A copy that is dropped or stored anew while a scan decides it never comes back.
    #[tokio::test]
    async fn dropped_copy_gone() {
        let copy = copy(
            ManagedCopyState::Quarantined(ManagedCopyQuarantine::Rejoin),
            Vec::new(),
        );
        let mut record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
        record.serving_blocked = true;
        let node_key = Key::from(NODE_SUBJECT_KEY.to_vec());
        let (space, copy_key, value) = copy_row(&copy).unwrap();
        let stored = (
            NODE_SUBJECT_KEYSPACE,
            node_key,
            record.to_bytes().unwrap().into(),
        );
        let mode = SubjectScanMode::Revalidate(ManagedCopyQuarantine::Rejoin);
        let scan = async |context: DriverContext| {
            drive(operation(mode, "eu-west"), &context).await.unwrap();
        };
        let drop = async |context: DriverContext| {
            let change = HeldChange {
                deletes: vec![(space, copy_key.clone())],
                ..HeldChange::default()
            };
            drive(PlanOperation::new(change), &context).await.unwrap();
        };
        assert_serial(&[stored, (space, copy_key.clone(), value)], scan, drop).await;
    }

    #[test]
    fn change_blocks_serving() {
        // The generation advances and serving stops before any copy is looked
        // at, so an unscanned row cannot be served under the new subject.
        let mut operation = operation(
            SubjectScanMode::Revalidate(ManagedCopyQuarantine::SubjectTransition),
            "us-east",
        );
        operation.first().unwrap();
        let record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
        let turn = operation.next(stored(&record));

        let advanced = written(turn, &record);
        assert_eq!(advanced.subject.generation, 2);
        assert!(advanced.serving_blocked);
    }

    #[test]
    fn unchanged_skips_scan() {
        // A reconfiguration that changes nothing must not walk the inventory.
        let mut operation = operation(
            SubjectScanMode::Revalidate(ManagedCopyQuarantine::SubjectTransition),
            "eu-west",
        );
        operation.first().unwrap();
        let record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
        assert!(matches!(operation.next(stored(&record)), Ok(Next::Done(_))));
    }

    #[test]
    fn ungoverned_copy_restores() {
        // Nothing governs the copy, so revalidation clears the block without a
        // single policy fetch.
        let mut operation = operation(
            SubjectScanMode::Revalidate(ManagedCopyQuarantine::Rejoin),
            "eu-west",
        );
        operation.first().unwrap();
        let mut record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
        record.serving_blocked = true;
        operation.next(stored(&record)).unwrap();

        let quarantined = copy(
            ManagedCopyState::Quarantined(ManagedCopyQuarantine::Rejoin),
            Vec::new(),
        );
        let turn = operation.next(page(vec![quarantined.clone()]));
        let restored = copy_write(turn, &quarantined);
        assert_eq!(restored.state, ManagedCopyState::Registered);

        let turn = operation.next(settled_copy());
        assert!(!written(turn, &record).serving_blocked);
    }

    #[test]
    fn departure_marks_unresolved() {
        // Departure never restores and is never blocked by what it finds.
        let mut operation = operation(SubjectScanMode::Depart, "eu-west");
        operation.first().unwrap();
        let record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
        operation.next(stored(&record)).unwrap();
        operation.next(stored_subject()).unwrap();

        let held = copy(ManagedCopyState::Registered, Vec::new());
        let turn = operation.next(page(vec![held.clone()]));
        let left = copy_write(turn, &held);
        assert_eq!(left.state, ManagedCopyState::UnresolvedDeparted);
    }

    #[test]
    fn departure_stops_admission() {
        // Departure blocks new admission even when the subject is unchanged, so
        // no governed byte lands here while the inventory is being resolved.
        let mut operation = operation(SubjectScanMode::Depart, "eu-west");
        operation.first().unwrap();
        let record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
        let turn = operation.next(stored(&record));

        let leaving = written(turn, &record);
        assert!(leaving.serving_blocked && leaving.policy_draining);
    }

    #[test]
    fn scan_ignores_jobs() {
        // A receipted execution must survive a transition: the scan only ever
        // writes the subject row and managed-copy rows.
        let mut operation = operation(
            SubjectScanMode::Revalidate(ManagedCopyQuarantine::SubjectTransition),
            "us-east",
        );
        let record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
        let turns = [
            operation.first(),
            operation.next(stored(&record)),
            operation.next(stored_subject()),
            operation.next(page(vec![copy(ManagedCopyState::Registered, Vec::new())])),
        ];

        let seen = Value::from(record.to_bytes().unwrap());
        for turn in turns {
            let spaces: Vec<&str> = match turn {
                Ok(Next::Call(call @ IoCall::Child(_))) => {
                    let changes = child_changes(call, |_| Some(seen.clone()));
                    changes.writes.iter().map(|(space, _, _)| *space).collect()
                }
                Ok(Next::Call(IoCall::Page { space, .. })) => vec![space],
                _ => continue,
            };
            for space in spaces {
                assert!(
                    space == MANAGED_COPY_KEYSPACE || space == NODE_SUBJECT_KEYSPACE,
                    "the scan touched {space}"
                );
            }
        }
    }

    #[test]
    fn restore_stores_generation() {
        // A restored copy names the subject that just admitted it, so a row
        // stored under the old generation can never pass for the new one.
        let mut operation = operation(
            SubjectScanMode::Revalidate(ManagedCopyQuarantine::Rejoin),
            "eu-west",
        );
        operation.first().unwrap();
        let mut record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
        record.subject.generation = 4;
        record.serving_blocked = true;
        operation.next(stored(&record)).unwrap();

        let stale = copy(
            ManagedCopyState::Quarantined(ManagedCopyQuarantine::Rejoin),
            Vec::new(),
        );
        let restored = copy_write(operation.next(page(vec![stale.clone()])), &stale);
        assert_eq!(restored.state, ManagedCopyState::Registered);
        assert_eq!(restored.subject_generation, 4);
    }

    // A row deleted after the page scan is not rewritten as registered, and one that changed ends
    // the scan with an error, so that the node stays blocked and scans again.
    #[test]
    fn released_stays_gone() {
        for (answer, blocked) in [(None, false), (Some(false), true)] {
            let mut operation = operation(
                SubjectScanMode::Revalidate(ManagedCopyQuarantine::Rejoin),
                "eu-west",
            );
            operation.first().unwrap();
            let mut record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
            record.serving_blocked = true;
            operation.next(stored(&record)).unwrap();

            let quarantined = copy(
                ManagedCopyState::Quarantined(ManagedCopyQuarantine::Rejoin),
                Vec::new(),
            );
            let turn = operation.next(page(vec![quarantined]));
            let Ok(Next::Call(call)) = turn else {
                panic!("expected one copy transition");
            };
            assert!(child_changes(call, |_| None).writes.is_empty());

            let answer = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(answer)));
            let turn = operation.next(answer);
            if blocked {
                assert_eq!(turn, Err(IoError::Conflict.into()));
                continue;
            }
            assert!(!written(turn, &record).serving_blocked);
            let Ok(Next::Done(summary)) = operation.next(stored_subject()) else {
                panic!("expected scan completion");
            };
            assert_eq!((summary.restored, summary.quarantined), (0, 0));
        }
    }

    // A copy that changed since the scan read it stays as it is.
    #[tokio::test]
    async fn changed_copy_stays() {
        let row = |byte: u8| Value::from(vec![byte]);
        for (stored, wrote, left) in [
            (None, None, None),
            (Some(row(1)), Some(true), Some(row(2))),
            (Some(row(3)), Some(false), Some(row(3))),
        ] {
            let context = memory_context();
            let key = Key::from(b"copy".to_vec());
            if let Some(stored) = stored {
                write_entries(
                    &context.storage_handle,
                    vec![(MANAGED_COPY_KEYSPACE, key.clone(), stored)],
                )
                .await;
            }
            let plan = WriteCopyPlan {
                key: key.clone(),
                seen: row(1),
                value: row(2),
            };
            let answer = drive(PlanOperation::new(plan), &context).await;
            assert_eq!(answer, Ok(wrote));
            let found = read_value(&context.storage_handle, MANAGED_COPY_KEYSPACE, key.to_vec());
            assert_eq!(found.await, left);
        }
    }

    #[test]
    fn governed_requires_subject() {
        // The gate runs per registration; a governed copy cannot be restored
        // without resolving its rule.
        let mut operation = operation(
            SubjectScanMode::Revalidate(ManagedCopyQuarantine::SubjectTransition),
            "us-east",
        );
        operation.first().unwrap();
        let record = NodeSubjectRecord::seed(subject("eu-west")).expect("subject is valid");
        operation.next(stored(&record)).unwrap();
        operation.next(stored_subject()).unwrap();

        let governed = copy(
            ManagedCopyState::Registered,
            vec![PlacementPolicyRef {
                policy_id: Ulid::from_bytes([1u8; 16]),
                digest: [2u8; 32],
            }],
        );
        assert!(
            matches!(
                operation.next(page(vec![governed])),
                Ok(Next::Call(IoCall::Child(_)))
            ),
            "the gate must resolve the rule before the copy is decided"
        );
    }
}
