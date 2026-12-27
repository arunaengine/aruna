//! Reads one page of registry records in listing order from their index, with waiting creates.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::cmp::Ordering;
use std::collections::HashMap;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{Effect, IterStart, StorageEffect};
use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, GROUP_UPDATED_KEYSPACE, METADATA_INDEX_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE, RECENT_INDEX_KEYSPACE,
};
use aruna_core::metadata::MetadataEventRecord;
use aruna_core::metadata::api::{ListPosition, MetadataListOrder};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::decode;
use aruna_core::storage_entries::{
    group_updated_key, logged_event_reads, logged_event_value, metadata_document_key,
    metadata_registry_key, metadata_registry_prefix, parse_group_updated, parse_recent_key,
    pending_projection_key, pending_projection_target, recent_index_key,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{GroupId, Key, KeySpace, Value};
use ulid::Ulid;

use crate::metadata::live_records::{LiveRecordsError, LiveRecordsOperation};
use crate::metadata::repository::event_record;

/// Waiting changes one page looks at. Later ones appear once they are projected.
const PENDING_BUDGET: usize = 512;

const LAST_DOCUMENT: Ulid = Ulid::from_bytes([u8::MAX; 16]);

/// Which records a page walks over, and where it starts.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordWalk {
    /// The records of this group only.
    pub group_id: Option<GroupId>,
    pub order: MetadataListOrder,
    /// The last place the caller has seen.
    pub after: Option<ListPosition>,
    /// Whether changes join whose projection has not landed yet.
    pub pending: bool,
}

/// The live records of one step of a walk, in listing order.
#[derive(Debug, Default, PartialEq)]
pub struct RecordPage {
    pub records: Vec<MetadataRegistryRecord>,
    /// The place the step got to while more may follow, `None` at the end of the walk. A step
    /// may find no live record and still not be the last.
    pub end: Option<ListPosition>,
}

type PageTurn = Result<Next<RecordPage>, LiveRecordsError>;

#[derive(Debug, PartialEq)]
enum PageStage {
    Index,
    /// The records of these places of a time index.
    Records(Vec<ListPosition>),
    Markers(Vec<(Ulid, Ulid)>),
    /// The events and the records of these waiting changes.
    Waiting(Vec<(Ulid, Ulid)>),
    Live(LiveRecordsOperation),
}

/// Reads at most `limit` rows of the index a walk follows and the records they name, all from one
/// snapshot, so no record gets lost between the index, its row and its waiting changes.
#[derive(Debug, PartialEq)]
pub struct RecordPageOperation {
    walk: RecordWalk,
    limit: usize,
    page: RecordPage,
    stage: PageStage,
}

impl Operation for RecordPageOperation {
    type Output = RecordPage;
    type Error = LiveRecordsError;

    fn first(&mut self) -> PageTurn {
        self.index()
    }

    fn next(&mut self, result: IoResult) -> PageTurn {
        match std::mem::replace(&mut self.stage, PageStage::Index) {
            PageStage::Index => self.indexed(result),
            PageStage::Records(places) => self.named(places, result),
            PageStage::Markers(targets) => self.marked(targets, result),
            PageStage::Waiting(targets) => self.waiting(targets, result),
            PageStage::Live(mut live) => {
                let turn = live.next(result)?;
                self.stage = PageStage::Live(live);
                Ok(self.finished(turn))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }
}

impl RecordPageOperation {
    pub fn new(walk: RecordWalk, limit: usize) -> Self {
        Self {
            walk,
            limit,
            page: RecordPage::default(),
            stage: PageStage::Index,
        }
    }

    /// Reads the records in document order, or backwards by the time of their last change.
    fn index(&mut self) -> PageTurn {
        let (after, group_id) = (self.walk.after, self.walk.group_id);
        self.stage = PageStage::Index;
        let (at, id) = after.unwrap_or((u64::MAX, LAST_DOCUMENT));
        let (key_space, start) = match (self.walk.order, group_id) {
            (MetadataListOrder::Created, None) => {
                let start = after.map(|(_, id)| IterStart::After(metadata_document_key(id)));
                (DOCUMENT_INDEX_KEYSPACE, start)
            }
            (MetadataListOrder::Created, Some(group_id)) => {
                let start =
                    after.map(|(_, id)| IterStart::After(metadata_registry_key(group_id, id)));
                (METADATA_INDEX_KEYSPACE, start)
            }
            (MetadataListOrder::Recent, Some(group_id)) => {
                let start = IterStart::Before(group_updated_key(group_id, at, id));
                (GROUP_UPDATED_KEYSPACE, Some(start))
            }
            (MetadataListOrder::Recent, None) => {
                let start = IterStart::Before(recent_index_key(at, id));
                (RECENT_INDEX_KEYSPACE, Some(start))
            }
        };
        let prefix = group_id.map(metadata_registry_prefix);
        Ok(Next::Call(scan(key_space, prefix, start, self.limit)))
    }

    fn indexed(&mut self, result: IoResult) -> PageTurn {
        let (rows, more) = result.page()?;
        if self.walk.order == MetadataListOrder::Created {
            for (_, row) in &rows {
                self.page.records.push(decode(row)?);
            }
            let last = self.page.records.last().map(position_of);
            self.page.end = more.and(last);
            return self.markers();
        }
        let places = self.places(&rows).map_err(invalid)?;
        self.page.end = more.and(places.last().copied());
        let reads = (places.iter())
            .map(|(_, id)| (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(*id)))
            .collect();
        self.stage = PageStage::Records(places);
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// The places that rows of a time index name.
    fn places(&self, rows: &[(Key, Value)]) -> Result<Vec<ListPosition>, ConversionError> {
        let place = |key: &Key| match self.walk.group_id {
            Some(_) => parse_group_updated(key).map(|(_, at, id)| (at, id)),
            None => parse_recent_key(key),
        };
        rows.iter().map(|(key, _)| place(key)).collect()
    }

    /// Keeps the records that are still at the place their index row names.
    fn named(&mut self, places: Vec<ListPosition>, result: IoResult) -> PageTurn {
        for (place, row) in places.into_iter().zip(result.values()?) {
            let Some(row) = row else { continue };
            let record: MetadataRegistryRecord = decode(&row)?;
            if position_of(&record) == place {
                self.page.records.push(record);
            }
        }
        self.markers()
    }

    fn markers(&mut self) -> PageTurn {
        if !self.walk.pending {
            return self.live();
        }
        self.stage = PageStage::Markers(Vec::new());
        let start = match self.walk.order {
            MetadataListOrder::Created => (self.walk.after)
                .map(|(_, id)| IterStart::After(pending_projection_key(id, LAST_DOCUMENT))),
            // The newest documents come first.
            MetadataListOrder::Recent => {
                let last = pending_projection_key(LAST_DOCUMENT, LAST_DOCUMENT);
                Some(IterStart::Before(last))
            }
        };
        Ok(Next::Call(scan(
            PENDING_PROJECTION_KEYSPACE,
            None,
            start,
            PENDING_BUDGET,
        )))
    }

    fn marked(&mut self, mut targets: Vec<(Ulid, Ulid)>, result: IoResult) -> PageTurn {
        let (rows, more) = result.page()?;
        targets.extend(
            rows.iter()
                .filter_map(|(key, _)| pending_projection_target(key)),
        );
        if self.walk.order == MetadataListOrder::Created {
            if let Some((last_id, last_event)) = more.and(targets.last()).copied()
                && self.page.end.is_none_or(|(_, end)| last_id <= end)
            {
                // Stop before a cut document, or finish its markers if it filled the page.
                let cut = targets.iter().rposition(|(id, _)| *id < last_id);
                let end = cut.map_or(last_id, |cut| targets[cut].0);
                self.page.end = Some((0, end));
                self.page.records.retain(|record| record.document_id <= end);
                if let Some(cut) = cut {
                    targets.truncate(cut + 1);
                } else {
                    let start = IterStart::After(pending_projection_key(last_id, last_event));
                    let prefix = Some(last_id.to_bytes().to_vec().into());
                    self.stage = PageStage::Markers(targets);
                    return Ok(Next::Call(scan(
                        PENDING_PROJECTION_KEYSPACE,
                        prefix,
                        Some(start),
                        PENDING_BUDGET,
                    )));
                }
            }
            if let Some((_, end)) = self.page.end {
                targets.retain(|(id, _)| *id <= end);
            }
        }
        if targets.is_empty() {
            return self.live();
        }
        targets.sort_unstable();
        let events = (targets.iter()).flat_map(|(id, event)| logged_event_reads(*id, *event));
        let records =
            (targets.iter()).map(|(id, _)| (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(*id)));
        let reads: Vec<(KeySpace, Key)> = events.chain(records).collect();
        self.stage = PageStage::Waiting(targets);
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// Lets waiting changes take the place of their records, and waiting creates join.
    fn waiting(&mut self, targets: Vec<(Ulid, Ulid)>, result: IoResult) -> PageTurn {
        let mut events = result.values()?;
        let records = events.split_off(events.len().min(2 * targets.len()));
        let mut events = events.into_iter();
        let mut waiting = HashMap::<Ulid, MetadataRegistryRecord>::new();
        for ((document_id, event_id), record) in targets.iter().zip(&records) {
            let Some(event) = logged_event_value(*event_id, &mut events) else {
                continue;
            };
            let event: MetadataEventRecord = decode(&event)?;
            let stored = match waiting.remove(document_id) {
                Some(earlier) => Some(earlier),
                None => record.as_ref().map(|row| decode(row)).transpose()?,
            };
            if event.record.document_id != *document_id {
                let error = format!("the event log row of {document_id} is of another document");
                return Err(LiveRecordsError::Invalid(error));
            }
            if let Some(record) = changed(stored, &event) {
                waiting.insert(*document_id, record);
            }
        }
        let group_id = self.walk.group_id;
        waiting.retain(|_, record| group_id.is_none_or(|group_id| record.group_id == group_id));
        self.page
            .records
            .retain(|record| !waiting.contains_key(&record.document_id));
        let (order, after, end) = (self.walk.order, self.walk.after, self.page.end);
        let inside = |record: &MetadataRegistryRecord| {
            let place = position_of(record);
            after.is_none_or(|after| list_order(order, place, after).is_gt())
                && end.is_none_or(|end| list_order(order, place, end).is_le())
        };
        self.page
            .records
            .extend(waiting.into_values().filter(inside));
        self.page
            .records
            .sort_by(|left, right| list_order(order, position_of(left), position_of(right)));
        self.live()
    }

    fn live(&mut self) -> PageTurn {
        let records = std::mem::take(&mut self.page.records);
        let mut live = LiveRecordsOperation::new(records, None);
        let turn = live.first()?;
        self.stage = PageStage::Live(live);
        Ok(self.finished(turn))
    }

    fn finished(&mut self, turn: Next<Vec<MetadataRegistryRecord>>) -> Next<RecordPage> {
        match turn {
            Next::Call(call) => Next::Call(call),
            Next::Wait => Next::Wait,
            Next::Done(records)
            | Next::Then {
                output: records, ..
            } => {
                let page = std::mem::take(&mut self.page);
                Next::Done(RecordPage { records, ..page })
            }
        }
    }
}

/// The record a waiting event leaves, if it changes the stored one; only a create needs none. As
/// its row will do, it keeps new readers out until the graph of the event is there.
fn changed(
    stored: Option<MetadataRegistryRecord>,
    event: &MetadataEventRecord,
) -> Option<MetadataRegistryRecord> {
    let Some(stored) = stored else {
        return event.is_create().then(|| event.record.clone());
    };
    Some(match event.record.freshness() > stored.freshness() {
        true => event_record(Some(&stored), event),
        false => stored,
    })
}

fn invalid(error: ConversionError) -> LiveRecordsError {
    LiveRecordsError::Invalid(error.to_string())
}

fn scan(
    key_space: KeySpace,
    prefix: Option<Key>,
    start: Option<IterStart>,
    limit: usize,
) -> IoCall {
    IoCall::from(Effect::Storage(StorageEffect::Iter {
        key_space,
        prefix,
        start,
        limit,
        txn_id: None,
    }))
}

/// The place of `record` in a listing.
pub fn position_of(record: &MetadataRegistryRecord) -> ListPosition {
    (record.updated_at_ms, record.document_id)
}

/// Compares two places: by document id, or by the latest change first.
pub fn list_order(order: MetadataListOrder, left: ListPosition, right: ListPosition) -> Ordering {
    match order {
        MetadataListOrder::Created => left.1.cmp(&right.1),
        MetadataListOrder::Recent => right.cmp(&left),
    }
}

#[cfg(test)]
#[path = "listing_page_tests.rs"]
mod tests;
