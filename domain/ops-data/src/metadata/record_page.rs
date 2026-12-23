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
    PENDING_PROJECTION_KEYSPACE,
};
use aruna_core::metadata::MetadataEventRecord;
use aruna_core::metadata::api::{ListPosition, MetadataListOrder};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::decode;
use aruna_core::storage_entries::{
    group_updated_key, logged_event_reads, logged_event_value, metadata_document_key,
    metadata_registry_key, metadata_registry_prefix, parse_group_updated, pending_projection_key,
    pending_projection_target,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{GroupId, Key, KeySpace, Value};
use ulid::Ulid;

use crate::metadata::live_records::{LiveRecordsError, LiveRecordsOperation};
use crate::metadata::repository::held_record;

/// Waiting changes one page looks at. Later ones appear once they are projected.
const PENDING_BUDGET: usize = 512;

/// The fewest rows read of each group when all are merged by time.
const GROUP_ROWS: usize = 4;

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
    /// The first row of the next group, behind the groups found so far.
    Groups(Vec<GroupId>),
    /// The latest rows of the last of these groups, with the places of those before it.
    Latest(Vec<GroupId>, Vec<ListPosition>),
    /// The records of these places of a time index.
    Records(Vec<ListPosition>),
    Markers,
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
    /// The rows read of each group when all are merged by time.
    share: usize,
    page: RecordPage,
    stage: PageStage,
}

impl RecordPageOperation {
    pub fn new(walk: RecordWalk, limit: usize) -> Self {
        Self {
            walk,
            limit,
            share: limit,
            page: RecordPage::default(),
            stage: PageStage::Index,
        }
    }

    /// Reads the records in document order, or by the time index, which has each group on its own.
    fn index(&mut self) -> PageTurn {
        let (after, group_id) = (self.walk.after, self.walk.group_id);
        self.stage = PageStage::Index;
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
                return Ok(Next::Call(self.latest(group_id, self.limit)));
            }
            (MetadataListOrder::Recent, None) => return Ok(self.next_group(Vec::new())),
        };
        let prefix = group_id.map(metadata_registry_prefix);
        Ok(Next::Call(scan(key_space, prefix, start, self.limit)))
    }

    fn latest(&self, group_id: GroupId, limit: usize) -> IoCall {
        let (at, id) = self.walk.after.unwrap_or((u64::MAX, LAST_DOCUMENT));
        let start = IterStart::Before(group_updated_key(group_id, at, id));
        let prefix = Some(metadata_registry_prefix(group_id));
        scan(GROUP_UPDATED_KEYSPACE, prefix, Some(start), limit)
    }

    fn next_group(&mut self, groups: Vec<GroupId>) -> Next<RecordPage> {
        let last = groups.last();
        let start =
            last.map(|id| IterStart::After(group_updated_key(*id, u64::MAX, LAST_DOCUMENT)));
        self.stage = PageStage::Groups(groups);
        Next::Call(scan(GROUP_UPDATED_KEYSPACE, None, start, 1))
    }

    fn grouped(&mut self, mut groups: Vec<GroupId>, result: IoResult) -> PageTurn {
        let (rows, _) = result.page()?;
        if let Some((key, _)) = rows.first() {
            groups.push(parse_group_updated(key).map_err(invalid)?.0);
            return Ok(self.next_group(groups));
        }
        self.share = (self.limit / groups.len().max(1)).max(GROUP_ROWS);
        self.next_latest(groups, Vec::new())
    }

    /// Reads the latest rows of each group in turn, then goes on with all of them.
    fn next_latest(&mut self, groups: Vec<GroupId>, places: Vec<ListPosition>) -> PageTurn {
        let Some(group_id) = groups.last().copied() else {
            return self.placed(places);
        };
        let latest = self.latest(group_id, self.share);
        self.stage = PageStage::Latest(groups, places);
        Ok(Next::Call(latest))
    }

    /// Adds the rows of a group. A group with more rows ends the step at the last one read, since
    /// its next one may come before rows of the others.
    fn latest_read(
        &mut self,
        mut groups: Vec<GroupId>,
        mut places: Vec<ListPosition>,
        result: IoResult,
    ) -> PageTurn {
        let (rows, more) = result.page()?;
        let read = updated_places(&rows)?;
        if let Some(end) = more.and(read.last().copied()) {
            self.page.end = Some(self.page.end.map_or(end, |other| other.max(end)));
        }
        places.extend(read);
        groups.pop();
        self.next_latest(groups, places)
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
        let places = updated_places(&rows)?;
        self.page.end = more.and(places.last().copied());
        self.placed(places)
    }

    /// Reads the records of these places of the time index, latest first, up to the end of the step.
    fn placed(&mut self, mut places: Vec<ListPosition>) -> PageTurn {
        let end = self.page.end;
        places.retain(|place| end.is_none_or(|end| *place >= end));
        places.sort_unstable_by(|left, right| right.cmp(left));
        let reads = (places.iter())
            .map(|(_, id)| (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(*id)))
            .collect();
        self.stage = PageStage::Records(places);
        Ok(Next::Call(IoCall::Read(reads)))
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
        self.stage = PageStage::Markers;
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

    fn marked(&mut self, result: IoResult) -> PageTurn {
        let (rows, more) = result.page()?;
        let mut targets: Vec<_> = (rows.iter())
            .filter_map(|(key, _)| pending_projection_target(key))
            .collect();
        if self.walk.order == MetadataListOrder::Created {
            // Behind the last marker read there may be more, so the step ends there.
            if let Some((id, _)) = more.and(targets.last()).copied()
                && self.page.end.is_none_or(|(_, end)| id < end)
            {
                self.page.end = Some((0, id));
                self.page.records.retain(|record| record.document_id <= id);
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

impl Operation for RecordPageOperation {
    type Output = RecordPage;
    type Error = LiveRecordsError;

    fn first(&mut self) -> PageTurn {
        self.index()
    }

    fn next(&mut self, result: IoResult) -> PageTurn {
        match std::mem::replace(&mut self.stage, PageStage::Index) {
            PageStage::Index => self.indexed(result),
            PageStage::Groups(groups) => self.grouped(groups, result),
            PageStage::Latest(groups, places) => self.latest_read(groups, places, result),
            PageStage::Records(places) => self.named(places, result),
            PageStage::Markers => self.marked(result),
            PageStage::Waiting(targets) => self.waiting(targets, result),
            PageStage::Live(mut live) => {
                let turn = live.next(result)?;
                Ok(self.finished(turn))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }
}

/// The record a waiting event leaves, if it changes the stored one; only a create needs none. As
/// its row will do, it keeps new readers out until the graph of the event is there.
fn changed(
    stored: Option<MetadataRegistryRecord>,
    event: &MetadataEventRecord,
) -> Option<MetadataRegistryRecord> {
    let place = |record: &MetadataRegistryRecord| (record.updated_at_ms, record.last_event_id);
    let Some(stored) = stored else {
        return event.is_create().then(|| event.record.clone());
    };
    Some(match place(&event.record) > place(&stored) {
        true => held_record(Some(&stored), &event.record),
        false => stored,
    })
}

/// The places of rows of the time index.
fn updated_places(rows: &[(Key, Value)]) -> Result<Vec<ListPosition>, LiveRecordsError> {
    let places = rows.iter().map(|(key, _)| {
        let (_, updated_at_ms, document_id) = parse_group_updated(key).map_err(invalid)?;
        Ok((updated_at_ms, document_id))
    });
    places.collect()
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
#[path = "record_page_tests.rs"]
mod tests;
