//! Keeps the registry records whose graph and document are not deleted.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, DOCUMENT_LIFECYCLE_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
};
use aruna_core::metadata::{GraphLifecycleRecord, MetadataLifecycleRecord};
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::storage_entries::{
    document_lifecycle_key, graph_lifecycle_key, metadata_document_key,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{Key, TxnId, Value};
use thiserror::Error;
use ulid::Ulid;

/// Most records whose lifecycle rows one read asks for.
const LIFECYCLE_BATCH: usize = 1024;

#[derive(Debug, Error, PartialEq)]
pub enum LiveRecordsError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Io(IoError),
}

impl From<IoError> for LiveRecordsError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            other => Self::Io(other),
        }
    }
}

/// Reads the graph and document lifecycle of every record, [`LIFECYCLE_BATCH`] records
/// per batch, in `txn_id` when given, and keeps the records neither marks as deleted.
#[derive(Debug, PartialEq)]
pub struct LiveRecordsOperation {
    records: Vec<MetadataRegistryRecord>,
    txn_id: Option<TxnId>,
    checked: usize,
    live: Vec<MetadataRegistryRecord>,
}

impl LiveRecordsOperation {
    pub fn new(records: Vec<MetadataRegistryRecord>, txn_id: Option<TxnId>) -> Self {
        Self {
            records,
            txn_id,
            checked: 0,
            live: Vec::new(),
        }
    }

    /// The records whose lifecycle rows the next batch reads.
    fn batch(&self) -> &[MetadataRegistryRecord] {
        let rest = &self.records[self.checked..];
        &rest[..rest.len().min(LIFECYCLE_BATCH)]
    }

    fn check(&mut self, values: Vec<Option<Value>>) -> Result<(), LiveRecordsError> {
        let batch = self.batch();
        if values.len() != batch.len().saturating_mul(2) {
            return Err(LiveRecordsError::Invalid(format!(
                "metadata lifecycle batch returned {} values for {} records",
                values.len(),
                batch.len()
            )));
        }
        let mut live = Vec::with_capacity(batch.len());
        for (record, pair) in batch.iter().zip(values.as_chunks::<2>().0) {
            let graph_deleted = pair[0]
                .as_ref()
                .map(|value| graph_lifecycle_deleted(record, value))
                .transpose()?
                .unwrap_or(false);
            let document_deleted = pair[1]
                .as_ref()
                .map(|value| document_lifecycle_deleted(record, value))
                .transpose()?
                .unwrap_or(false);
            if !graph_deleted && !document_deleted {
                live.push(record.clone());
            }
        }
        let checked = batch.len();
        self.checked += checked;
        self.live.append(&mut live);
        Ok(())
    }
}

impl Operation for LiveRecordsOperation {
    type Output = Vec<MetadataRegistryRecord>;
    type Error = LiveRecordsError;

    fn first(&mut self) -> Result<Next<Self::Output>, LiveRecordsError> {
        if self.batch().is_empty() {
            return Ok(Next::Done(std::mem::take(&mut self.live)));
        }
        let reads = lifecycle_reads(self.batch());
        Ok(Next::Call(match self.txn_id {
            // The caller's transaction is not the runner's, so the read goes out as an effect.
            Some(txn_id) => IoCall::Effect(Box::new(Effect::Storage(StorageEffect::BatchRead {
                reads,
                txn_id: Some(txn_id),
            }))),
            None => IoCall::Read(reads),
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, LiveRecordsError> {
        self.check(result.values()?)?;
        self.first()
    }
}

/// The registry record of one document unless its graph or document lifecycle marks it deleted.
#[derive(Debug, PartialEq)]
pub struct LiveRecordOperation {
    document_id: Ulid,
    lifecycle: Option<LiveRecordsOperation>,
}

type LiveTurn = Result<Next<Option<MetadataRegistryRecord>>, LiveRecordsError>;

impl LiveRecordOperation {
    pub fn new(document_id: Ulid) -> Self {
        Self {
            document_id,
            lifecycle: None,
        }
    }

    fn lifecycle_turn(turn: Next<Vec<MetadataRegistryRecord>>) -> LiveTurn {
        match turn {
            Next::Call(call) => Ok(Next::Call(call)),
            Next::Wait => Ok(Next::Wait),
            Next::Done(live) | Next::Then { output: live, .. } => {
                Ok(Next::Done(live.into_iter().next()))
            }
        }
    }
}

impl Operation for LiveRecordOperation {
    type Output = Option<MetadataRegistryRecord>;
    type Error = LiveRecordsError;

    fn first(&mut self) -> LiveTurn {
        let key = metadata_document_key(self.document_id);
        Ok(Next::Call(read_row(DOCUMENT_INDEX_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> LiveTurn {
        if let Some(lifecycle) = self.lifecycle.as_mut() {
            let turn = lifecycle.next(result)?;
            return Self::lifecycle_turn(turn);
        }
        let Some(bytes) = result.value()? else {
            return Ok(Next::Done(None));
        };
        let record: MetadataRegistryRecord = postcard::from_bytes(&bytes)
            .map_err(|error| LiveRecordsError::Invalid(error.to_string()))?;
        let mut lifecycle = LiveRecordsOperation::new(vec![record], None);
        let turn = lifecycle.first()?;
        self.lifecycle = Some(lifecycle);
        Self::lifecycle_turn(turn)
    }
}

/// The graph and the document lifecycle key of every record, in record order.
fn lifecycle_reads(records: &[MetadataRegistryRecord]) -> Vec<(&'static str, Key)> {
    records
        .iter()
        .flat_map(|record| {
            [
                (
                    GRAPH_LIFECYCLE_KEYSPACE,
                    graph_lifecycle_key(&record.graph_iri),
                ),
                (
                    DOCUMENT_LIFECYCLE_KEYSPACE,
                    document_lifecycle_key(record.document_id),
                ),
            ]
        })
        .collect()
}

fn graph_lifecycle_deleted(
    record: &MetadataRegistryRecord,
    value: &[u8],
) -> Result<bool, LiveRecordsError> {
    let lifecycle: GraphLifecycleRecord = postcard::from_bytes(value)
        .map_err(|error| LiveRecordsError::Invalid(error.to_string()))?;
    if lifecycle.graph_iri != record.graph_iri
        || lifecycle.realm_id != record.realm_id
        || lifecycle.group_id != record.group_id
        || lifecycle.document_id != record.document_id
    {
        return Err(LiveRecordsError::Invalid(
            "metadata graph lifecycle record mismatch".to_string(),
        ));
    }
    Ok(lifecycle.is_deleted())
}

fn document_lifecycle_deleted(
    record: &MetadataRegistryRecord,
    value: &[u8],
) -> Result<bool, LiveRecordsError> {
    let lifecycle: MetadataLifecycleRecord = postcard::from_bytes(value)
        .map_err(|error| LiveRecordsError::Invalid(error.to_string()))?;
    let matches = match &lifecycle {
        MetadataLifecycleRecord::Upsert { event }
        | MetadataLifecycleRecord::UpsertWithMessage { event, .. }
        | MetadataLifecycleRecord::Create { event, .. } => {
            event.record.document_id == record.document_id
                && event.record.graph_iri == record.graph_iri
                && event.record.realm_id == record.realm_id
                && event.record.group_id == record.group_id
        }
        MetadataLifecycleRecord::Delete { .. } | MetadataLifecycleRecord::DeleteSeen { .. } => {
            let tombstone = lifecycle.deletion().map(|event| &event.tombstone);
            tombstone.is_some_and(|tombstone| {
                tombstone.document_id == record.document_id
                    && tombstone.graph_iri == record.graph_iri
                    && tombstone.realm_id == record.realm_id
                    && tombstone.group_id == record.group_id
            })
        }
    };
    if !matches {
        return Err(LiveRecordsError::Invalid(
            "metadata document lifecycle record mismatch".to_string(),
        ));
    }
    // Whether a deletion that names what it had seen hides the document, its graph row says.
    Ok(matches!(lifecycle, MetadataLifecycleRecord::Delete { .. }))
}

#[cfg(test)]
mod call_tests {
    use super::*;
    use crate::tests::metadata::{document, record_bytes};
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::metadata::MetadataDeleteRecord;

    fn record(seed: u8) -> MetadataRegistryRecord {
        postcard::from_bytes(&record_bytes(document(seed), 10)).expect("record decodes")
    }

    fn tombstone(record: &MetadataRegistryRecord) -> GraphLifecycleRecord {
        GraphLifecycleRecord::deleted(
            record.graph_iri.clone(),
            record.realm_id,
            record.group_id,
            record.document_id,
            2,
        )
    }

    fn graph_deleted(record: &MetadataRegistryRecord) -> Option<Value> {
        Some(postcard::to_allocvec(&tombstone(record)).unwrap().into())
    }

    fn document_deleted(record: &MetadataRegistryRecord) -> Option<Value> {
        let lifecycle = MetadataLifecycleRecord::Delete {
            event: MetadataDeleteRecord {
                event_id: Ulid::from_bytes([3; 16]),
                tombstone: tombstone(record),
                deleted_after_id: record.last_event_id,
            },
        };
        Some(postcard::to_allocvec(&lifecycle).unwrap().into())
    }

    #[test]
    fn keeps_live_records() {
        // A graph tombstone or a document delete drops a record; the rest stay in order.
        let (live, gone, removed) = (record(1), record(2), record(3));
        let records = vec![live.clone(), gone.clone(), removed.clone()];
        let mut operation = LiveRecordsOperation::new(records.clone(), None);
        assert_eq!(
            operation.first(),
            Ok(Next::Call(IoCall::Read(lifecycle_reads(&records))))
        );
        let values = vec![
            None,
            None,
            graph_deleted(&gone),
            None,
            None,
            document_deleted(&removed),
        ];
        assert_eq!(
            operation.next(IoResult::Values(values)),
            Ok(Next::Done(vec![live]))
        );
    }

    #[test]
    fn reads_in_transaction() {
        let txn_id = Ulid::from_bytes([4; 16]);
        let live = record(1);
        let mut operation = LiveRecordsOperation::new(vec![live.clone()], Some(txn_id));
        let read = StorageEffect::BatchRead {
            reads: lifecycle_reads(std::slice::from_ref(&live)),
            txn_id: Some(txn_id),
        };
        assert_eq!(
            operation.first(),
            Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(read)))))
        );
        let answer = StorageEvent::BatchReadResult {
            values: vec![
                (Vec::<u8>::new().into(), None),
                (Vec::<u8>::new().into(), None),
            ],
        };
        assert_eq!(
            operation.next(IoResult::Event(Box::new(Event::Storage(answer)))),
            Ok(Next::Done(vec![live]))
        );
        let mut failed = LiveRecordsOperation::new(vec![record(1)], Some(txn_id));
        failed.first().unwrap();
        let error = Event::Storage(StorageEvent::Error {
            error: StorageError::Timeout,
        });
        assert_eq!(
            failed.next(IoResult::Event(Box::new(error))),
            Err(LiveRecordsError::Storage(StorageError::Timeout))
        );
    }

    #[test]
    fn reads_in_batches() {
        // No records need no read; more than one batch holds are read one batch after another.
        let mut empty = LiveRecordsOperation::new(Vec::new(), None);
        assert_eq!(empty.first(), Ok(Next::Done(Vec::new())));
        let records = [vec![record(1); LIFECYCLE_BATCH], vec![record(2)]];
        let mut operation = LiveRecordsOperation::new(records.concat(), None);
        let read =
            |batch: &[MetadataRegistryRecord]| Ok(Next::Call(IoCall::Read(lifecycle_reads(batch))));
        assert_eq!(operation.first(), read(&records[0]));
        let values = vec![None; 2 * LIFECYCLE_BATCH];
        assert_eq!(operation.next(IoResult::Values(values)), read(&records[1]));
        let gone = vec![graph_deleted(&record(2)), None];
        let live = operation.next(IoResult::Values(gone));
        assert_eq!(live, Ok(Next::Done(records[0].clone())));
    }

    #[test]
    fn broken_rows_fail() {
        let (own, stranger) = (record(1), record(2));
        let cases = [
            vec![Some(vec![1u8].into()), None],
            vec![graph_deleted(&stranger), None],
            vec![None, document_deleted(&stranger)],
            Vec::new(),
        ];
        for values in cases {
            let mut operation = LiveRecordsOperation::new(vec![own.clone()], None);
            operation.first().unwrap();
            assert!(matches!(
                operation.next(IoResult::Values(values)),
                Err(LiveRecordsError::Invalid(_))
            ));
        }
    }

    #[test]
    fn wrong_result_fails() {
        let mut operation = LiveRecordsOperation::new(vec![record(1)], None);
        operation.first().unwrap();
        assert!(matches!(
            operation.next(IoResult::Done),
            Err(LiveRecordsError::Io(IoError::Unexpected { .. }))
        ));
    }

    #[test]
    fn runner_errors_map() {
        assert_eq!(
            LiveRecordsError::from(IoError::Storage(StorageError::Timeout)),
            LiveRecordsError::Storage(StorageError::Timeout)
        );
        assert_eq!(
            LiveRecordsError::from(IoError::Aborted),
            LiveRecordsError::Io(IoError::Aborted)
        );
    }

    #[test]
    fn live_record_checks() {
        let stored = record(1);
        let mut read = LiveRecordOperation::new(stored.document_id);
        assert_eq!(
            read.first(),
            Ok(Next::Call(read_row(
                DOCUMENT_INDEX_KEYSPACE,
                metadata_document_key(stored.document_id)
            )))
        );
        let row = Some(postcard::to_allocvec(&stored).unwrap().into());
        assert_eq!(
            read.next(IoResult::Values(vec![row])),
            Ok(Next::Call(IoCall::Read(lifecycle_reads(
                std::slice::from_ref(&stored)
            ))))
        );
        assert_eq!(
            read.next(IoResult::Values(vec![None, None])),
            Ok(Next::Done(Some(stored.clone())))
        );

        let mut deleted = LiveRecordOperation::new(stored.document_id);
        deleted.first().unwrap();
        let row = Some(postcard::to_allocvec(&stored).unwrap().into());
        deleted.next(IoResult::Values(vec![row])).unwrap();
        let graph = Some(postcard::to_allocvec(&tombstone(&stored)).unwrap().into());
        assert_eq!(
            deleted.next(IoResult::Values(vec![graph, None])),
            Ok(Next::Done(None))
        );

        let mut missing = LiveRecordOperation::new(stored.document_id);
        missing.first().unwrap();
        assert_eq!(
            missing.next(IoResult::Values(vec![None])),
            Ok(Next::Done(None))
        );
    }
}
