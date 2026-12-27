//! Joins one holder's graph state into a device replica: one commit installs the snapshot as an
//! OR-Set, records the graph size and stores the refreshed replica row.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::keyspaces::{DEVICE_GRAPH_KEYSPACE, DEVICE_REPLICA_KEYSPACE};
use aruna_core::metadata::{
    MetadataClockRelation, MetadataEffect, MetadataEvent, compare_metadata_clocks,
};
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::rows::read_row;
use byteview::ByteView;
use craqle::VectorClock;
use thiserror::Error;
use tracing::warn;

use crate::device::replica::{ReplicaRecord, ReplicaState, replica_entry, replica_key};
use crate::device::replica_store::read_replica;
use aruna_core::metadata::protocol::GraphState;

#[derive(Debug, Error, PartialEq)]
pub enum InstallError {
    #[error(transparent)]
    Io(#[from] IoError),
}

/// Installs `graph` into `replica`, synced at `now_ms`, and outputs whether the refreshed
/// replica row was stored. Local edits the holder has not seen keep their render.
#[derive(Clone, Debug, PartialEq)]
pub struct InstallGraphOperation {
    replica: ReplicaRecord,
    graph: Option<GraphState>,
    /// What the local graph holds if its row cannot tell, as after its dataset was deselected or
    /// after an edit that was not rendered.
    left: VectorClock,
    now_ms: u64,
    step: InstallStep,
}

/// What the pending call of an install answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InstallStep {
    /// Whether the document is still kept here.
    Kept,
    /// The local graph, which can hold more than the clock of its row says.
    Left,
    /// The staged snapshot, which begins the transaction.
    Stage,
    /// The replica row in the transaction.
    Replica,
    Write,
}

impl InstallGraphOperation {
    pub fn new(replica: ReplicaRecord, graph: GraphState, now_ms: u64) -> Self {
        Self {
            replica,
            graph: Some(graph),
            left: VectorClock::default(),
            now_ms,
            step: InstallStep::Kept,
        }
    }

    fn stage(&mut self) -> Result<Next<bool>, InstallError> {
        let graph = self.graph.as_ref().ok_or(IoError::Unfinished)?;
        let install = MetadataEffect::InstallSnapshot {
            graph_iri: graph.record.graph_iri.clone(),
            snapshot: Box::new(graph.snapshot.clone()),
        };
        self.step = InstallStep::Stage;
        let stage = MetadataEffect::StageGraphs {
            changes: vec![install],
            records: Vec::new(),
        };
        Ok(Next::Call(IoCall::from(Effect::Metadata(stage))))
    }

    /// Takes the holder's answer into the replica row and writes it with the graph size.
    fn join(&mut self, graph: GraphState) -> Result<Next<bool>, InstallError> {
        let replica = &mut self.replica;
        let clock = graph.snapshot.clock.clone();
        replica.local_clock.merge(&self.left);
        let ahead = local_is_ahead(&replica.local_clock, &clock);
        if ahead {
            replica.render_behind |= replica.displayed_jsonld.is_empty();
        } else {
            replica.displayed_jsonld = graph.displayed_jsonld;
            replica.dataset_digest = graph.dataset_digest;
            replica.render_behind = false;
        }
        replica.local_clock.merge(&clock);
        replica.realm_clock = clock;
        replica.last_synced_ms = Some(self.now_ms);
        replica.group_id = graph.record.group_id;
        replica.document_path = graph.record.document_path.clone();
        replica.graph_iri = graph.record.graph_iri.clone();
        let mut record = graph.record;
        // An older public record does not open the newer text that is kept here, unless the record
        // of that text was public too.
        record.public &= !ahead || replica.record.as_ref().is_some_and(|held| held.public);
        // The next save names the change that is shown, so the id stays where the text stays.
        if let Some(held) = &replica.record
            && ahead
            && held.last_event_id > record.last_event_id
        {
            record.last_event_id = held.last_event_id;
            record.updated_at_ms = held.updated_at_ms;
        }
        replica.record = Some(Box::new(record));
        replica.last_error = None;
        replica.findings = graph.findings;
        replica.state = match graph.findings {
            0 => ReplicaState::Synced,
            _ => ReplicaState::Invalid,
        };
        let graph_bytes =
            postcard::to_allocvec(&graph.snapshot).map_or(0, |bytes| bytes.len() as u64);
        let row = replica_entry(replica).map_err(|error| {
            let document_id = replica.document_id;
            warn!(%document_id, "Failed to encode a device replica");
            IoError::Codec(error.to_string())
        })?;
        let size = (
            DEVICE_GRAPH_KEYSPACE,
            replica_key(replica.document_id),
            ByteView::from(graph_bytes.to_be_bytes().to_vec()),
        );
        self.step = InstallStep::Write;
        Ok(Next::Call(IoCall::Write(vec![size, row])))
    }
}

impl Operation for InstallGraphOperation {
    type Output = bool;
    type Error = InstallError;

    fn hold_scope(&self) -> Option<HoldScope> {
        Some(HoldScope::DocumentWrite(self.replica.document_id))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<bool>, InstallError> {
        let current = read_replica(self.replica.document_id);
        Ok(Next::Call(IoCall::child(current)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, InstallError> {
        match self.step {
            InstallStep::Kept => match result.child::<Option<ReplicaRecord>, IoError>()?? {
                Some(kept) if kept.record.is_some() && !kept.render_behind => self.stage(),
                Some(kept) => {
                    self.step = InstallStep::Left;
                    let graph_iri = kept.graph_iri;
                    let read = MetadataEffect::GraphSnapshot { graph_iri };
                    Ok(Next::Call(IoCall::from(Effect::Metadata(read))))
                }
                None => Ok(Next::Done(false)),
            },
            InstallStep::Left => match result.event()? {
                Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) => {
                    self.left = snapshot.clock;
                    self.stage()
                }
                _ => {
                    let document_id = self.replica.document_id;
                    warn!(%document_id, "Could not read the local graph before an install");
                    Ok(Next::Done(false))
                }
            },
            InstallStep::Stage => {
                let installed = match result.event()? {
                    Event::Metadata(MetadataEvent::GraphsStaged { answers, .. }) => {
                        let installed =
                            |answer| matches!(answer, &MetadataEvent::SnapshotInstalled { .. });
                        answers.iter().all(installed)
                    }
                    _ => false,
                };
                let document_id = self.replica.document_id;
                if !installed {
                    warn!(%document_id, "Could not install a graph snapshot");
                    return Ok(Next::Done(false));
                }
                self.step = InstallStep::Replica;
                let key = replica_key(document_id).to_vec();
                Ok(Next::Call(read_row(DEVICE_REPLICA_KEYSPACE, key)))
            }
            // The caller read the replica before this hold; an edit may be queued since. A row
            // that went meanwhile must not keep the graph, so the run starts again.
            InstallStep::Replica => {
                let stored = (result.value()?).ok_or(IoError::Conflict)?;
                self.replica = ReplicaRecord::from_bytes(&stored).map_err(|_| IoError::Conflict)?;
                let graph = self.graph.take().ok_or(IoError::Unfinished)?;
                self.join(graph)
            }
            InstallStep::Write => {
                result.done()?;
                Ok(Next::Done(true))
            }
        }
    }
}

fn local_is_ahead(local: &VectorClock, remote: &VectorClock) -> bool {
    matches!(
        compare_metadata_clocks(local, remote),
        MetadataClockRelation::LocalAhead | MetadataClockRelation::Concurrent
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::device::replica::ReplicaOrigin;
    use aruna_core::calls::ChildOutcome;
    use craqle::{ActorId, GraphId, GraphReplicaSnapshot};

    fn replica() -> ReplicaRecord {
        let record = crate::tests::device::record();
        let origin = ReplicaOrigin::Realm;
        ReplicaRecord::new(record.document_id, record.group_id, String::new(), origin)
    }

    fn graph(counter: u64) -> GraphState {
        let record = crate::tests::device::record();
        let mut clock = VectorClock::default();
        clock.advance(ActorId::from_bytes([1u8; 32]), counter);
        GraphState {
            snapshot: GraphReplicaSnapshot {
                graph: GraphId::new(&record.graph_iri),
                clock,
                quads: Vec::new(),
            },
            record,
            displayed_jsonld: "{}".to_string(),
            dataset_digest: Some([6; 32]),
            findings: 0,
        }
    }

    fn staged(answer: MetadataEvent) -> IoResult {
        IoResult::Event(Box::new(Event::Metadata(MetadataEvent::GraphsStaged {
            txn_id: ulid::Ulid::from_parts(1, 1),
            answers: vec![answer],
        })))
    }

    fn installed() -> IoResult {
        staged(MetadataEvent::SnapshotInstalled {
            graph_iri: String::new(),
            applied: true,
        })
    }

    fn kept(replica: Option<ReplicaRecord>) -> IoResult {
        IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(replica)))
    }

    /// The local graph, which holds the changes up to `counter`.
    fn left(counter: u64) -> IoResult {
        let snapshot = Box::new(graph(counter).snapshot);
        let graph_iri = replica().graph_iri;
        let answer = MetadataEvent::GraphSnapshotResult {
            graph_iri,
            snapshot,
        };
        IoResult::Event(Box::new(Event::Metadata(answer)))
    }

    fn stored(replica: &ReplicaRecord) -> IoResult {
        IoResult::Values(vec![Some(replica.to_bytes().unwrap().into())])
    }

    // The staged snapshot begins the transaction, which the size and the refreshed row join.
    #[test]
    fn installs_and_stores() {
        let mut install = InstallGraphOperation::new(replica(), graph(1), 9);
        assert_eq!(install.transaction(), TransactionMode::Write);
        install.first().unwrap();
        install.next(kept(Some(replica()))).unwrap();
        let Ok(Next::Call(IoCall::Effect(effect))) = install.next(left(1)) else {
            panic!("the snapshot is staged");
        };
        let Effect::Metadata(MetadataEffect::StageGraphs { changes, records }) = *effect else {
            panic!("the snapshot is staged");
        };
        assert!(matches!(
            &changes[..],
            [MetadataEffect::InstallSnapshot { snapshot, .. }] if **snapshot == graph(1).snapshot
        ));
        assert!(records.is_empty());
        let read = read_row(
            DEVICE_REPLICA_KEYSPACE,
            replica_key(replica().document_id).to_vec(),
        );
        assert_eq!(install.next(installed()), Ok(Next::Call(read)));
        let mut joined = InstallGraphOperation::new(replica(), graph(1), 9);
        let rows = joined.join(graph(1));
        assert!(matches!(&rows, Ok(Next::Call(IoCall::Write(rows))) if rows.len() == 2));
        assert_eq!(install.next(stored(&replica())), rows);
        assert_eq!(joined.replica.last_synced_ms, Some(9));
        assert_eq!(joined.replica.displayed_jsonld, "{}");
        assert_eq!(install.next(IoResult::Done), Ok(Next::Done(true)));
    }

    // Local edits ahead of the holder keep their render; a failed install stores nothing, and
    // one whose document is no longer kept here starts again or ends.
    #[test]
    fn local_edits_kept() {
        let begun = || {
            let mut install = InstallGraphOperation::new(replica(), graph(1), 9);
            install.first().unwrap();
            install.next(kept(Some(replica()))).unwrap();
            install.next(left(1)).unwrap();
            install
        };
        let mut ahead = replica();
        ahead.local_clock.advance(ActorId::from_bytes([1u8; 32]), 2);
        ahead.displayed_jsonld = "local".to_string();
        let mut install = begun();
        install.next(installed()).unwrap();
        install.next(stored(&ahead)).unwrap();
        assert_eq!(install.replica.displayed_jsonld, "local");
        let refused = MetadataEvent::Error {
            graph_iri: None,
            error: aruna_core::metadata::MetadataError::InvalidEffect,
        };
        assert_eq!(begun().next(staged(refused)), Ok(Next::Done(false)));
        let mut gone = begun();
        gone.next(installed()).unwrap();
        let conflict = InstallError::Io(IoError::Conflict);
        assert_eq!(gone.next(IoResult::Values(vec![None])), Err(conflict));
        let mut install = InstallGraphOperation::new(replica(), graph(1), 9);
        install.first().unwrap();
        assert_eq!(install.next(kept(None)), Ok(Next::Done(false)));
        assert!(begun().next(IoResult::Done).is_err());
    }

    // A holder that lags behind does not open a private text, one that knows it does.
    #[test]
    fn private_text_kept() {
        let mut held = replica();
        held.record = Some(Box::new(crate::tests::device::record()));
        held.record.as_mut().unwrap().public = false;
        held.local_clock.advance(ActorId::from_bytes([1u8; 32]), 2);
        let public_after = |held: &ReplicaRecord, counter| {
            let mut incoming = graph(counter);
            incoming.record.public = true;
            let mut install = InstallGraphOperation::new(held.clone(), graph(1), 9);
            install.join(incoming).unwrap();
            install.replica.record.unwrap().public
        };
        assert!(!public_after(&held, 1));
        assert!(public_after(&held, 2));
        held.record.as_mut().unwrap().public = true;
        assert!(public_after(&held, 1));
    }

    // A holder that lags behind does not bring back its older change id. The id comes with the text
    // of a holder, also an older one, and with a newer change beside an edit of this device.
    #[test]
    fn newer_change_kept() {
        let mut held = replica();
        let mut newer = crate::tests::device::record();
        newer.last_event_id = ulid::Ulid::from_bytes([6u8; 16]);
        newer.updated_at_ms = 3;
        held.record = Some(Box::new(newer));
        held.local_clock.advance(ActorId::from_bytes([1u8; 32]), 2);
        for (counter, given, shown) in [(1, 5, (6, 3)), (2, 5, (5, 2)), (1, 7, (7, 2))] {
            let mut incoming = graph(counter);
            incoming.record.last_event_id = ulid::Ulid::from_bytes([given; 16]);
            let mut install = InstallGraphOperation::new(held.clone(), graph(1), 9);
            install.join(incoming).unwrap();
            let record = install.replica.record.unwrap();
            let expected = ulid::Ulid::from_bytes([shown.0; 16]);
            assert_eq!(
                (record.last_event_id, record.updated_at_ms),
                (expected, shown.1)
            );
        }
    }

    // The graph of a deselected dataset stays. Selected again, a private text in it stays closed
    // while the holder lags behind, and it is read from the graph.
    #[test]
    fn reselected_stays_private() {
        for (counter, public) in [(2, false), (1, true)] {
            let mut incoming = graph(1);
            incoming.record.public = true;
            let mut install = InstallGraphOperation::new(replica(), incoming, 9);
            install.first().unwrap();
            install.next(kept(Some(replica()))).unwrap();
            install.next(left(counter)).unwrap();
            install.next(installed()).unwrap();
            install.next(stored(&replica())).unwrap();
            assert_eq!(install.replica.render_behind, !public);
            assert!(install.replica.serves_reads());
            assert_eq!(install.replica.record.unwrap().public, public);
        }
        // The clock of a row whose last edit was not rendered lacks that edit.
        let mut behind = replica();
        behind.record = Some(Box::new(crate::tests::device::record()));
        behind.record.as_mut().unwrap().public = false;
        behind.render_behind = true;
        let mut incoming = graph(1);
        incoming.record.public = true;
        let mut install = InstallGraphOperation::new(behind.clone(), incoming, 9);
        install.first().unwrap();
        install.next(kept(Some(behind.clone()))).unwrap();
        install.next(left(2)).unwrap();
        install.next(installed()).unwrap();
        install.next(stored(&behind)).unwrap();
        assert!(!install.replica.record.unwrap().public);
        let mut unread = InstallGraphOperation::new(replica(), graph(1), 9);
        unread.first().unwrap();
        unread.next(kept(Some(replica()))).unwrap();
        let failed = MetadataEvent::Error {
            graph_iri: None,
            error: aruna_core::metadata::MetadataError::InvalidEffect,
        };
        let answer = IoResult::Event(Box::new(Event::Metadata(failed)));
        assert_eq!(unread.next(answer), Ok(Next::Done(false)));
    }

    #[test]
    fn detects_local_ahead() {
        let mut local = VectorClock::default();
        local.advance(ActorId::from_bytes([1u8; 32]), 2);
        let mut remote = VectorClock::default();
        remote.advance(ActorId::from_bytes([1u8; 32]), 1);
        assert!(local_is_ahead(&local, &remote));
        assert!(!local_is_ahead(&remote, &local));

        remote.advance(ActorId::from_bytes([2u8; 32]), 1);
        assert!(local_is_ahead(&local, &remote));
        assert!(!local_is_ahead(&local, &local));
    }
}
