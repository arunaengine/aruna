//! Finds the create events that queued applied batches still own, so a projection recovery
//! leaves them to the applied drain, which projects a document's batches in acceptance order.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{AppliedSync, order_counter_key};
use aruna_core::keyspaces::{APPLIED_ORDER_KEYSPACE, APPLIED_SYNC_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::types::Key;
use ulid::Ulid;

/// Order entries one page reads at most.
const OWNED_PAGE: usize = 64;

/// The document and event of each create event an outstanding batch owns.
pub type Owned = BTreeSet<(Ulid, Ulid)>;

type Turn = Result<Next<Owned>, IoError>;

#[derive(Debug, PartialEq)]
enum OwnedStage {
    Counters,
    Entries,
    Batches,
}

/// Reads the queued batches of each document from its order entries, then the create events
/// those batches carry. A batch whose row is gone owns nothing. The commit of each entry also
/// writes the document's counter, which stays, so only a document with one has entries.
#[derive(Debug, PartialEq)]
pub struct OwnedEventsOperation {
    /// The documents with entries still to read, each with the last entry read of it.
    documents: Vec<(Ulid, Key)>,
    batches: BTreeSet<Ulid>,
    stage: OwnedStage,
}

impl OwnedEventsOperation {
    pub fn new(documents: impl IntoIterator<Item = Ulid>) -> Self {
        let documents: BTreeSet<_> = documents.into_iter().collect();
        Self {
            documents: (documents.into_iter())
                .map(|document_id| (document_id, order_counter_key(document_id)))
                .collect(),
            batches: BTreeSet::new(),
            stage: OwnedStage::Counters,
        }
    }

    /// Reads the next entries of every document that has some left.
    fn read_entries(&mut self) -> Turn {
        if self.documents.is_empty() {
            return self.read_batches();
        }
        self.stage = OwnedStage::Entries;
        let page = |(document_id, after): &(Ulid, Key)| {
            let prefix = order_counter_key(*document_id);
            (
                APPLIED_ORDER_KEYSPACE,
                prefix,
                Some(after.clone()),
                OWNED_PAGE,
            )
        };
        Ok(Next::Call(IoCall::pages(self.documents.iter().map(page))))
    }

    fn read_batches(&mut self) -> Turn {
        if self.batches.is_empty() {
            return Ok(Next::Done(Owned::new()));
        }
        self.stage = OwnedStage::Batches;
        let rows = (self.batches.iter())
            .map(|id| (APPLIED_SYNC_KEYSPACE, Key::from(id.to_bytes().to_vec())));
        Ok(Next::Call(IoCall::Read(rows.collect())))
    }
}

impl Operation for OwnedEventsOperation {
    type Output = Owned;
    type Error = IoError;

    fn first(&mut self) -> Turn {
        if self.documents.is_empty() {
            return Ok(Next::Done(Owned::new()));
        }
        let counters = self.documents.iter();
        let counters = counters.map(|(_, counter)| (APPLIED_ORDER_KEYSPACE, counter.clone()));
        Ok(Next::Call(IoCall::Read(counters.collect())))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.stage {
            OwnedStage::Counters => {
                let mut counted = result
                    .values()?
                    .into_iter()
                    .map(|counter| counter.is_some());
                self.documents.retain(|_| counted.next().unwrap_or(true));
                self.read_entries()
            }
            OwnedStage::Entries => {
                let read = std::mem::take(&mut self.documents).into_iter();
                for ((document_id, _), (rows, next)) in read.zip(result.pages()?) {
                    for (_, batch) in rows {
                        if let Ok(id) = <[u8; 16]>::try_from(batch.as_ref()) {
                            self.batches.insert(Ulid::from_bytes(id));
                        }
                    }
                    self.documents
                        .extend(next.map(|after| (document_id, after)));
                }
                self.read_entries()
            }
            OwnedStage::Batches => {
                let mut owned = Owned::new();
                for row in result.values()?.into_iter().flatten() {
                    let Ok(batch) = AppliedSync::from_bytes(row.as_ref()) else {
                        continue;
                    };
                    let events = batch.result.metadata_create_events.iter();
                    owned.extend(events.map(|event| (event.record.document_id, event.event_id)));
                }
                Ok(Next::Done(owned))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::document::{
        AppliedStep, DocumentReconcileResult, applied_sync_entry, order_entry_key,
    };
    use aruna_core::events::{Event, GroupEvent, GroupResult, StorageEvent};
    use aruna_core::types::Value;

    fn batch(id: Ulid, event: Ulid) -> AppliedSync {
        let created = crate::metadata::raw_revision::tests::test_event(event, 1);
        AppliedSync {
            id,
            node_id: iroh::SecretKey::from_bytes(&[1; 32]).public(),
            realm_id: None,
            result: DocumentReconcileResult {
                metadata_create_events: vec![created],
                ..DocumentReconcileResult::default()
            },
            next: AppliedStep::Metadata,
        }
    }

    // The events of a document's queued batches are owned; a batch whose row is gone owns none. One
    // read of the counters tells which documents ever had a batch, and only their entries are read.
    #[test]
    fn queued_batches_own() {
        let queued = batch(Ulid::from_parts(5, 1), Ulid::from_parts(10, 1));
        let document_id = queued.result.metadata_create_events[0].record.document_id;
        let other = Ulid::from_parts(document_id.timestamp_ms() + 1, 0);
        let mut owned = OwnedEventsOperation::new([other, document_id, document_id]);
        let counter = order_counter_key(document_id);
        let page = |after: Key| {
            let asked = (
                APPLIED_ORDER_KEYSPACE,
                counter.clone(),
                Some(after),
                OWNED_PAGE,
            );
            Ok(Next::Call(IoCall::pages([asked])))
        };
        let counters = [counter.clone(), order_counter_key(other)];
        let counters = counters.map(|key| (APPLIED_ORDER_KEYSPACE, key));
        let read = Ok(Next::Call(IoCall::Read(counters.to_vec())));
        assert_eq!(owned.first(), read);
        let counted = Value::from(2u64.to_be_bytes().to_vec());
        let entries_read = owned.next(IoResult::Values(vec![Some(counted), None]));
        assert_eq!(entries_read, page(counter.clone()));
        let gone = Ulid::from_parts(6, 1);
        let rows = [(0, queued.id), (1, gone)].map(|(sequence, id)| {
            let entry = order_entry_key(document_id, sequence);
            (entry, Value::from(id.to_bytes().to_vec()))
        });
        let last = rows[0].0.clone();
        let [first, second] = rows.map(|row| vec![row]);
        let entries = |rows, next| {
            let read = Event::Storage(StorageEvent::IterResult {
                values: rows,
                next_start_after: next,
            });
            let results = vec![GroupResult::Done(Box::new(read))];
            IoResult::Group(GroupEvent::Finished { results })
        };
        // Only a document with more entries is read on.
        assert_eq!(owned.next(entries(first, Some(last.clone()))), page(last));
        let reads = owned.next(entries(second, None));
        assert!(matches!(reads, Ok(Next::Call(IoCall::Read(rows))) if rows.len() == 2));
        let (_, _, stored) = applied_sync_entry(&queued).unwrap();
        let read = IoResult::Values(vec![Some(stored), None]);
        let expected = Owned::from([(document_id, Ulid::from_parts(10, 1))]);
        assert_eq!(owned.next(read), Ok(Next::Done(expected)));

        // Without any counter no entry is read at all.
        let mut free = OwnedEventsOperation::new([document_id, other]);
        free.first().unwrap();
        let done = free.next(IoResult::Values(vec![None, None]));
        assert_eq!(done, Ok(Next::Done(Owned::new())));
        let mut empty = OwnedEventsOperation::new([]);
        assert_eq!(empty.first(), Ok(Next::Done(Owned::new())));
    }
}
