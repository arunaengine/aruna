//! Builds and rebuilds the IRI reference index that maps referenced IRIs back to documents.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Rows are keyed object first, so a backlink lookup is a seek, and each document lists its own
// postings, so a materialization replaces exactly those.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, IterStart, StorageEffect};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::Event;
use aruna_core::keyspaces::{
    DOCUMENT_IRI_KEYSPACE, IRI_INDEX_KEYSPACE, MATERIALIZATION_STATUS_KEYSPACE,
    METADATA_INDEX_KEYSPACE, prefix_upper_bound,
};
use aruna_core::metadata::{
    IriIndexRecord, MaterializationState, MaterializationStatusRecord, MetadataEffect,
    MetadataError, MetadataEvent,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::PrefixPages;
use aruna_core::storage_entries::{
    iri_object_prefix, iri_reference_entry, iri_reference_prefix, materialization_status_key,
};
use aruna_core::structs::storage::data::link::{DataLink, LinkPosting, document_key};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use thiserror::Error;
use ulid::Ulid;

use crate::metadata::api::access::{child_results, children};
use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::live_records::{LiveRecordsError, LiveRecordsOperation};
use crate::metadata::record_reads::DocumentRecordOperation;

use super::data_links::{
    AssociateVersionsOperation, DataLinkError, LinkBudget, LinkRows, LinkRowsOperation,
};
use aruna_core::errors::StorageReadError;

const INDEX_PAGE_SIZE: usize = 128;
/// The bytes of a posting key before its document: the hashed object, then the hashed predicate.
const POSTING_BYTES: usize = 64;
/// The postings one list row of a document holds at most, which keeps it at 64 KiB.
const LIST_POSTINGS: usize = 1024;
/// The list rows of a document read at once.
pub(super) const LIST_PAGE: usize = 64;

type BacklinkTurn = Result<Next<(BacklinkPage, LinkBudget)>, BacklinkError>;

/// The document a projection belongs to: its id, the event it projects and its graph.
pub type ProjectedDocument = (Ulid, Ulid, String);

type ProjectedRows = (LinkRows, usize);

/// The documents a reference lookup found, the subjects of each, and the document to resume
/// after when more postings may follow.
pub type ReferenceMatches = (
    Vec<MetadataRegistryRecord>,
    BTreeMap<Ulid, Vec<String>>,
    Option<Ulid>,
);

/// Keeps the storage cause intact so callers can tell an overloaded backend
/// apart from a genuine index or document problem.
#[derive(Debug, Error, PartialEq)]
pub enum MetadataIriError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    DataLink(#[from] DataLinkError),
    #[error("unexpected metadata IRI reference index event: {0}")]
    UnexpectedEvent(String),
}

impl From<IoError> for MetadataIriError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            error => Self::UnexpectedEvent(error.to_string()),
        }
    }
}

impl From<MetadataIriError> for MetadataError {
    fn from(error: MetadataIriError) -> Self {
        MetadataError::Backend(error.to_string())
    }
}

pub fn project_iri_references(
    document_id: Ulid,
    document_cursor: Ulid,
    references: Vec<(String, String, String)>,
) -> Vec<IriIndexRecord> {
    let mut grouped = BTreeMap::<(String, String), BTreeSet<String>>::new();
    for (subject_iri, predicate_iri, object_iri) in references {
        grouped
            .entry((predicate_iri, object_iri))
            .or_default()
            .insert(subject_iri);
    }

    grouped
        .into_iter()
        .map(
            |((predicate_iri, object_iri), subject_iris)| IriIndexRecord {
                document_id,
                document_cursor,
                predicate_iri,
                object_iri,
                subject_iris: subject_iris.into_iter().collect(),
            },
        )
        .collect()
}

/// One page of the postings that name an object: every row of at most `limit` documents
/// after the requested one, by document id. `next` is the last document when more may follow.
#[derive(Debug, Default, PartialEq)]
pub struct BacklinkPage {
    pub documents: BTreeMap<Ulid, Vec<IriIndexRecord>>,
    pub next: Option<Ulid>,
}

/// Why a backlink page could not be read.
#[derive(Debug, Error, PartialEq)]
pub enum BacklinkError {
    #[error("metadata IRI backlink lookup exceeded its budget")]
    BudgetExhausted,
    /// A stored row does not decode: callers charge it to the document.
    #[error("metadata IRI backlink row is malformed: {0}")]
    Malformed(String),
    #[error("metadata IRI backlink read failed: {0}")]
    Unavailable(String),
}

impl From<aruna_core::calls::IoError> for BacklinkError {
    fn from(error: aruna_core::calls::IoError) -> Self {
        match error {
            aruna_core::calls::IoError::Codec(error) => Self::Malformed(error),
            other => Self::Unavailable(other.to_string()),
        }
    }
}

/// Reads one page of the postings that name `object_iri`, within `budget`, which comes back
/// with what is left. Without a predicate, each predicate group under the object is found by
/// one seek and read from `after` on. Hash collisions are dropped by comparing stored IRIs.
#[derive(Debug, PartialEq)]
pub struct BacklinksOperation {
    object_iri: String,
    predicate_iri: Option<String>,
    after: Option<Ulid>,
    limit: usize,
    budget: LinkBudget,
    start: Option<Vec<u8>>,
    documents: BTreeMap<Ulid, Vec<IriIndexRecord>>,
    truncated: bool,
    stage: BacklinkStage,
}

#[derive(Debug, PartialEq)]
enum BacklinkStage {
    /// The seek for the next predicate group under the object.
    Group,
    /// The rows of the group with this prefix.
    Rows(Vec<u8>),
}

impl Operation for BacklinksOperation {
    type Output = (BacklinkPage, LinkBudget);
    type Error = BacklinkError;

    fn first(&mut self) -> BacklinkTurn {
        match self.predicate_iri.as_deref() {
            Some(predicate) => {
                let prefix = iri_reference_prefix(predicate, &self.object_iri).to_vec();
                self.start = None;
                self.read_group(prefix)
            }
            None => self.seek_group(),
        }
    }

    fn next(&mut self, result: IoResult) -> BacklinkTurn {
        match std::mem::replace(&mut self.stage, BacklinkStage::Group) {
            BacklinkStage::Group => self.group_found(result),
            BacklinkStage::Rows(_) => self.rows(result),
        }
    }
}

impl BacklinksOperation {
    pub fn new(
        (object_iri, predicate_iri): (&str, Option<&str>),
        (after, limit): (Option<Ulid>, usize),
        budget: LinkBudget,
    ) -> Self {
        Self {
            object_iri: object_iri.to_string(),
            predicate_iri: predicate_iri.map(str::to_string),
            after,
            limit: limit.max(1),
            budget,
            start: Some(iri_object_prefix(object_iri).to_vec()),
            documents: BTreeMap::new(),
            truncated: false,
            stage: BacklinkStage::Group,
        }
    }

    /// Reads up to `limit + 1` rows of one predicate group after the page start.
    fn read_group(&mut self, prefix: Vec<u8>) -> BacklinkTurn {
        if !self.budget.take_seek() {
            return Err(BacklinkError::BudgetExhausted);
        }
        let start = match self.after {
            Some(document_id) => IterStart::After(ByteView::from(group_key(&prefix, document_id))),
            None => IterStart::At(ByteView::from(prefix.clone())),
        };
        let call = index_iter(prefix.clone(), start, self.limit.saturating_add(1));
        self.stage = BacklinkStage::Rows(prefix);
        Ok(Next::Call(call))
    }

    /// Seeks the next predicate group under the object, or ends the page.
    fn seek_group(&mut self) -> BacklinkTurn {
        let Some(start) = self.start.take() else {
            return Ok(Next::Done(self.page()));
        };
        if !self.budget.take_seek() {
            return Err(BacklinkError::BudgetExhausted);
        }
        let object = iri_object_prefix(&self.object_iri).to_vec();
        self.stage = BacklinkStage::Group;
        Ok(Next::Call(index_iter(
            object,
            IterStart::At(ByteView::from(start)),
            1,
        )))
    }

    fn rows(&mut self, result: IoResult) -> BacklinkTurn {
        let (values, next) = result.page()?;
        self.budget.rows =
            (self.budget.rows.checked_sub(values.len())).ok_or(BacklinkError::BudgetExhausted)?;
        for (_, value) in values {
            let record = postcard::from_bytes::<IriIndexRecord>(&value)
                .map_err(|error| BacklinkError::Malformed(error.to_string()))?;
            if record.object_iri != self.object_iri
                || (self.predicate_iri.as_deref())
                    .is_some_and(|predicate| record.predicate_iri != predicate)
            {
                continue;
            }
            self.documents
                .entry(record.document_id)
                .or_default()
                .push(record);
        }
        self.truncated |= next.is_some();
        if self.predicate_iri.is_some() {
            return Ok(Next::Done(self.page()));
        }
        self.seek_group()
    }

    fn group_found(&mut self, result: IoResult) -> BacklinkTurn {
        let (values, _) = result.page()?;
        let Some(prefix) = values.first().and_then(|(key, _)| key.get(..64)) else {
            return Ok(Next::Done(self.page()));
        };
        let prefix = prefix.to_vec();
        self.start = prefix_upper_bound(&prefix);
        self.read_group(prefix)
    }

    fn page(&mut self) -> (BacklinkPage, LinkBudget) {
        let documents = std::mem::take(&mut self.documents);
        let more = self.truncated || documents.len() > self.limit;
        let documents: BTreeMap<_, _> = documents.into_iter().take(self.limit).collect();
        let next = more
            .then(|| documents.keys().next_back().copied())
            .flatten();
        (BacklinkPage { documents, next }, self.budget)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IriFreshnessState {
    Current,
    Pending,
    Failed,
    Mixed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IriFreshness {
    pub state: IriFreshnessState,
    pub oldest_status_updated: Option<u64>,
}

/// The status rows of the given documents; callers pass the documents a lookup returned, never
/// the whole registry.
pub fn status_rows(registry_records: &[MetadataRegistryRecord]) -> Vec<(&'static str, ByteView)> {
    (registry_records.iter())
        .map(|record| {
            let key = materialization_status_key(record.document_id);
            (MATERIALIZATION_STATUS_KEYSPACE, key)
        })
        .collect()
}

/// Materialization state of the given documents from their [`status_rows`] values.
pub fn iri_freshness(
    registry_records: &[MetadataRegistryRecord],
    values: Vec<Option<ByteView>>,
) -> Result<IriFreshness, MetadataError> {
    let mut current = false;
    let mut pending = false;
    let mut failed = false;
    let mut oldest_status_updated = None;
    for (record, value) in registry_records.iter().zip(values) {
        let status = value
            .map(|bytes| postcard::from_bytes::<MaterializationStatusRecord>(&bytes))
            .transpose()
            .map_err(|error| MetadataError::Backend(error.to_string()))?;
        if let Some(status) = status.as_ref() {
            oldest_status_updated = Some(
                oldest_status_updated.map_or(status.updated_at_ms, |oldest: u64| {
                    oldest.min(status.updated_at_ms)
                }),
            );
        }
        match status {
            Some(status) if status_current(&status, record) => current = true,
            Some(status) if status.state == MaterializationState::Failed => {
                failed = true;
            }
            Some(_) | None => pending = true,
        }
    }
    let kinds = usize::from(current) + usize::from(pending) + usize::from(failed);
    let state = if kinds > 1 {
        IriFreshnessState::Mixed
    } else if failed {
        IriFreshnessState::Failed
    } else if pending {
        IriFreshnessState::Pending
    } else {
        IriFreshnessState::Current
    };
    Ok(IriFreshness {
        state,
        oldest_status_updated,
    })
}

/// The index keys of the postings a list row of the document names.
pub(super) fn listed_postings(document_id: Ulid, row: &[u8]) -> impl Iterator<Item = Vec<u8>> {
    let (postings, _) = row.as_chunks::<POSTING_BYTES>();
    (postings.iter()).map(move |posting| group_key(posting, document_id))
}

/// The index rows a list row of the document names, and the list row itself.
pub(super) fn listed_rows(document_id: Ulid, (key, row): (Key, Value)) -> Vec<(&'static str, Key)> {
    let postings = listed_postings(document_id, &row);
    let mut rows: Vec<_> = (postings.map(|key| (IRI_INDEX_KEYSPACE, Key::from(key)))).collect();
    rows.push((DOCUMENT_IRI_KEYSPACE, key));
    rows
}

/// The rows that list the postings `keys` of the document.
pub fn list_rows(document_id: Ulid, keys: &[Key]) -> Vec<(&'static str, ByteView, ByteView)> {
    let rows = (0u32..).zip(keys.chunks(LIST_POSTINGS));
    rows.map(|(number, keys)| {
        let postings = keys.iter().filter_map(|key| key.get(..POSTING_BYTES));
        (
            DOCUMENT_IRI_KEYSPACE,
            document_key(document_id, &number.to_be_bytes()).into(),
            ByteView::from(postings.collect::<Vec<_>>().concat()),
        )
    })
    .collect()
}

/// Replaces the document's IRI postings: writes the projection and deletes every older row of
/// the document that the projection does not write again.
#[derive(Debug, PartialEq)]
pub struct IriRowsOperation {
    document_id: Ulid,
    records: Vec<IriIndexRecord>,
    lists: PrefixPages,
    /// The index and list rows of the document so far.
    existing: Vec<(&'static str, ByteView)>,
}

impl Operation for IriRowsOperation {
    type Output = LinkRows;
    type Error = MetadataIriError;

    fn first(&mut self) -> Result<Next<LinkRows>, MetadataIriError> {
        Ok(Next::Call(self.lists.call()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<LinkRows>, MetadataIriError> {
        for row in self.lists.take(result)? {
            (self.existing).extend(listed_rows(self.document_id, row));
        }
        if !self.lists.done() {
            return Ok(Next::Call(self.lists.call()));
        }
        let existing = std::mem::take(&mut self.existing);
        let rows = iri_rows(self.document_id, &self.records, existing)?;
        Ok(Next::Done(rows))
    }
}

/// The rows that replace the `existing` index and list rows of a document by `records`.
pub(super) fn iri_rows(
    document_id: Ulid,
    records: &[IriIndexRecord],
    existing: Vec<(&'static str, Key)>,
) -> Result<LinkRows, ConversionError> {
    let index = records.iter().map(iri_reference_entry);
    let mut writes = index.collect::<Result<Vec<_>, _>>()?;
    let keys: Vec<Key> = writes.iter().map(|(_, key, _)| key.clone()).collect();
    writes.extend(list_rows(document_id, &keys));
    let written: HashSet<_> = writes.iter().map(|(space, key, _)| (*space, key)).collect();
    let mut deletes = existing;
    deletes.retain(|(space, key)| !written.contains(&(*space, key)));
    Ok(LinkRows { writes, deletes })
}

impl IriRowsOperation {
    pub fn new(document_id: Ulid, records: Vec<IriIndexRecord>) -> Self {
        let prefix = document_id.to_bytes().to_vec();
        Self {
            document_id,
            records,
            lists: PrefixPages::new(DOCUMENT_IRI_KEYSPACE, prefix, LIST_PAGE),
            existing: Vec::new(),
        }
    }
}

/// The IRI index and data link rows of one document's graph as one event left it, with the
/// stale rows of the document they replace, and how many postings they write.
#[derive(Debug, PartialEq)]
pub struct ProjectRowsOperation {
    document: ProjectedDocument,
    stage: ProjectStage,
}

#[derive(Debug, PartialEq)]
enum ProjectStage {
    References,
    Versions(Vec<IriIndexRecord>),
    Links(Vec<IriIndexRecord>),
    Iris(LinkRows, usize),
}

impl Operation for ProjectRowsOperation {
    type Output = ProjectedRows;
    type Error = MetadataIriError;

    fn first(&mut self) -> Result<Next<ProjectedRows>, MetadataIriError> {
        let graph_iri = self.document.2.clone();
        let effect = MetadataEffect::IriReferences { graph_iri };
        Ok(Next::Call(metadata_call(effect)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ProjectedRows>, MetadataIriError> {
        let (document_id, cursor, graph_iri) = self.document.clone();
        match std::mem::replace(&mut self.stage, ProjectStage::References) {
            ProjectStage::References => {
                let references = match result.event()? {
                    Event::Metadata(MetadataEvent::IriReferences { references }) => references,
                    Event::Metadata(MetadataEvent::Error { error, .. }) => {
                        return Err(MetadataIriError::UnexpectedEvent(error.to_string()));
                    }
                    other => {
                        return Err(MetadataIriError::UnexpectedEvent(other.label().to_string()));
                    }
                };
                let links = super::data_links::project_links(&graph_iri, cursor, &references);
                let records = project_iri_references(document_id, cursor, references);
                self.stage = ProjectStage::Versions(records);
                Ok(Next::Call(IoCall::child(AssociateVersionsOperation::new(
                    links,
                ))))
            }
            ProjectStage::Versions(records) => {
                let links = result.child::<BTreeMap<DataLink, LinkPosting>, DataLinkError>()??;
                self.stage = ProjectStage::Links(records);
                Ok(Next::Call(IoCall::child(LinkRowsOperation::new(
                    document_id,
                    links,
                ))))
            }
            ProjectStage::Links(records) => {
                let rows = result.child::<LinkRows, DataLinkError>()??;
                self.stage = ProjectStage::Iris(rows, records.len());
                Ok(Next::Call(IoCall::child(IriRowsOperation::new(
                    document_id,
                    records,
                ))))
            }
            ProjectStage::Iris(mut rows, postings) => {
                let iri_rows = result.child::<LinkRows, MetadataIriError>()??;
                rows.writes.extend(iri_rows.writes);
                rows.deletes.extend(iri_rows.deletes);
                Ok(Next::Done((rows, postings)))
            }
        }
    }
}

impl ProjectRowsOperation {
    pub fn new(document: ProjectedDocument) -> Self {
        Self {
            document,
            stage: ProjectStage::References,
        }
    }
}

/// Commits one document's rows only while its status still names the projected event, so a
/// newer materialization is never overwritten; `false` when one got there first.
#[derive(Debug, PartialEq)]
pub struct ReplaceRowsOperation {
    record: MetadataRegistryRecord,
    rows: Option<LinkRows>,
    stage: ReplaceStage,
}

#[derive(Debug, PartialEq)]
enum ReplaceStage {
    Status,
    Written(Vec<(&'static str, ByteView)>),
    Deleted,
}

impl Operation for ReplaceRowsOperation {
    type Output = bool;
    type Error = MetadataIriError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    // A materialization that commits first wins; the rebuild leaves the document to it.
    fn is_conflict(_error: &MetadataIriError) -> bool {
        false
    }

    fn first(&mut self) -> Result<Next<bool>, MetadataIriError> {
        Ok(Next::Call(IoCall::Read(status_rows(std::slice::from_ref(
            &self.record,
        )))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, MetadataIriError> {
        match std::mem::replace(&mut self.stage, ReplaceStage::Deleted) {
            ReplaceStage::Status => {
                let value = result.value()?;
                let status = value
                    .map(|bytes| postcard::from_bytes::<MaterializationStatusRecord>(&bytes))
                    .transpose()
                    .map_err(ConversionError::from)?;
                if !status.is_some_and(|status| status_current(&status, &self.record)) {
                    return Ok(Next::Done(false));
                }
                let rows = self.rows.take().unwrap_or_default();
                self.stage = ReplaceStage::Written(rows.deletes);
                Ok(Next::Call(IoCall::Write(rows.writes)))
            }
            ReplaceStage::Written(deletes) => {
                result.done()?;
                self.stage = ReplaceStage::Deleted;
                Ok(Next::Call(IoCall::Delete(deletes)))
            }
            ReplaceStage::Deleted => {
                result.done()?;
                Ok(Next::Done(true))
            }
        }
    }
}

impl ReplaceRowsOperation {
    pub fn new(record: MetadataRegistryRecord, rows: LinkRows) -> Self {
        Self {
            record,
            rows: Some(rows),
            stage: ReplaceStage::Status,
        }
    }
}

/// Re-projects each live materialized document on its own and replaces its postings, walking
/// the registry a page at a time so its size never bounds the rebuild. Answers how many
/// postings it wrote.
#[derive(Debug, PartialEq, Default)]
pub struct RebuildIrisOperation {
    next: Option<Key>,
    current: VecDeque<MetadataRegistryRecord>,
    written: usize,
    stage: Option<RebuildStage>,
}

#[derive(Debug, PartialEq)]
enum RebuildStage {
    Page,
    Live,
    Statuses(Vec<MetadataRegistryRecord>),
    Project(MetadataRegistryRecord),
    Replace(usize),
}

impl Operation for RebuildIrisOperation {
    type Output = usize;
    type Error = MetadataIriError;

    fn first(&mut self) -> Result<Next<usize>, MetadataIriError> {
        self.page(None)
    }

    fn next(&mut self, result: IoResult) -> Result<Next<usize>, MetadataIriError> {
        let backend =
            |error: &dyn std::fmt::Display| MetadataIriError::UnexpectedEvent(error.to_string());
        match self.stage.take() {
            None => Err(MetadataIriError::UnexpectedEvent(
                "rebuild not started".to_string(),
            )),
            Some(RebuildStage::Page) => {
                let (rows, next) = result.page().map_err(|error| backend(&error))?;
                self.next = next;
                let records: Vec<MetadataRegistryRecord> = rows
                    .iter()
                    .filter_map(|(_, value)| postcard::from_bytes(value).ok())
                    .collect();
                self.stage = Some(RebuildStage::Live);
                Ok(Next::Call(IoCall::child(LiveRecordsOperation::new(
                    records, None,
                ))))
            }
            Some(RebuildStage::Live) => {
                let live = result.child::<Vec<MetadataRegistryRecord>, LiveRecordsError>();
                let live = live
                    .map_err(|error| backend(&error))?
                    .map_err(|error| backend(&error))?;
                let reads = status_rows(&live);
                self.stage = Some(RebuildStage::Statuses(live));
                Ok(Next::Call(IoCall::Read(reads)))
            }
            Some(RebuildStage::Statuses(live)) => {
                let values = result.values().map_err(|error| backend(&error))?;
                for (record, value) in live.into_iter().zip(values) {
                    let status = value.and_then(|bytes| {
                        postcard::from_bytes::<MaterializationStatusRecord>(&bytes).ok()
                    });
                    if status.is_some_and(|status| status_current(&status, &record)) {
                        self.current.push_back(record);
                    }
                }
                self.project()
            }
            Some(RebuildStage::Project(record)) => {
                let projected = result.child::<ProjectedRows, MetadataIriError>();
                let (rows, postings) = projected.map_err(|error| backend(&error))??;
                self.stage = Some(RebuildStage::Replace(postings));
                Ok(Next::Call(IoCall::child(ReplaceRowsOperation::new(
                    record, rows,
                ))))
            }
            Some(RebuildStage::Replace(postings)) => {
                match result
                    .child::<bool, MetadataIriError>()
                    .map_err(|error| backend(&error))?
                {
                    Ok(true) => self.written = self.written.saturating_add(postings),
                    Ok(false)
                    | Err(MetadataIriError::Storage(StorageError::TransactionConflict)) => {}
                    Err(error) => return Err(error),
                }
                self.project()
            }
        }
    }
}

impl RebuildIrisOperation {
    pub fn new() -> Self {
        Self::default()
    }

    fn page(&mut self, after: Option<Key>) -> Result<Next<usize>, MetadataIriError> {
        self.stage = Some(RebuildStage::Page);
        Ok(Next::Call(IoCall::Page {
            space: METADATA_INDEX_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after,
            limit: INDEX_PAGE_SIZE,
        }))
    }

    fn project(&mut self) -> Result<Next<usize>, MetadataIriError> {
        let Some(record) = self.current.pop_front() else {
            return match self.next.take() {
                Some(next) => self.page(Some(next)),
                None => Ok(Next::Done(self.written)),
            };
        };
        let document = (
            record.document_id,
            record.last_event_id,
            record.graph_iri.clone(),
        );
        self.stage = Some(RebuildStage::Project(record));
        Ok(Next::Call(IoCall::child(ProjectRowsOperation::new(
            document,
        ))))
    }
}

/// The live documents whose current postings name `object_iri` through `predicate_iri`, with
/// their subjects: whole backlink pages by document id after `after` and one point read per
/// document, until `limit` documents or the row budget end it. Never a walk over the registry.
#[derive(Debug, PartialEq)]
pub struct ReferenceLookupOperation {
    iris: (String, String),
    limit: usize,
    budget: LinkBudget,
    start: Option<Ulid>,
    after: Option<Ulid>,
    next: Option<Ulid>,
    found: Vec<MetadataRegistryRecord>,
    matches: BTreeMap<Ulid, Vec<String>>,
    stage: LookupStage,
}

#[derive(Debug, PartialEq)]
enum LookupStage {
    Page,
    Records(Vec<IriIndexRecord>),
    Live(Vec<IriIndexRecord>),
}

impl Operation for ReferenceLookupOperation {
    type Output = ReferenceMatches;
    type Error = MetadataIriError;

    fn first(&mut self) -> Result<Next<ReferenceMatches>, MetadataIriError> {
        self.page()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ReferenceMatches>, MetadataIriError> {
        let backend =
            |error: &dyn std::fmt::Display| MetadataIriError::UnexpectedEvent(error.to_string());
        match std::mem::replace(&mut self.stage, LookupStage::Page) {
            LookupStage::Page => {
                let page = result.child::<(BacklinkPage, LinkBudget), BacklinkError>();
                let (page, left) = match page.map_err(|error| backend(&error))? {
                    Ok(found) => found,
                    // A spent budget ends the lookup after its last whole page; the cursor resumes.
                    Err(BacklinkError::BudgetExhausted) if self.after != self.start => {
                        return Ok(Next::Done(self.answer(self.after)));
                    }
                    Err(error) => return Err(backend(&error)),
                };
                self.budget = left;
                self.next = page.next;
                let reads: Vec<_> = page
                    .documents
                    .keys()
                    .map(|id| DocumentRecordOperation::new(*id))
                    .collect();
                let postings = page.documents.into_values().flatten().collect();
                if reads.is_empty() {
                    return self.paged();
                }
                self.stage = LookupStage::Records(postings);
                Ok(Next::Call(children(reads)))
            }
            LookupStage::Records(postings) => {
                let loaded =
                    child_results::<Option<MetadataRegistryRecord>, StorageReadError>(result)
                        .map_err(|error| backend(&error))?;
                let mut records = Vec::with_capacity(loaded.len());
                for record in loaded {
                    let record = record.ok_or_else(|| {
                        MetadataIriError::UnexpectedEvent("record read unfinished".to_string())
                    })?;
                    if let Some(record) = record.map_err(status_error)? {
                        records.push(record);
                    }
                }
                self.stage = LookupStage::Live(postings);
                Ok(Next::Call(IoCall::child(LiveRecordsOperation::new(
                    records, None,
                ))))
            }
            LookupStage::Live(postings) => {
                let live = result.child::<Vec<MetadataRegistryRecord>, LiveRecordsError>();
                let live = live
                    .map_err(|error| backend(&error))?
                    .map_err(|error| backend(&error))?;
                let (predicate_iri, object_iri) = (&self.iris.0, &self.iris.1);
                let page_matches = collect_iri_matches(postings, &live, predicate_iri, object_iri);
                for record in live {
                    if let Some(subjects) = page_matches.get(&record.document_id) {
                        self.matches.insert(record.document_id, subjects.clone());
                        self.found.push(record);
                    }
                }
                self.paged()
            }
        }
    }
}

impl ReferenceLookupOperation {
    pub fn new(
        (predicate_iri, object_iri): (&str, &str),
        (after, limit): (Option<Ulid>, usize),
    ) -> Self {
        Self {
            iris: (predicate_iri.to_string(), object_iri.to_string()),
            limit,
            budget: LinkBudget {
                seeks: limit.max(INDEX_PAGE_SIZE),
                rows: limit.saturating_mul(2).max(INDEX_PAGE_SIZE * 2),
            },
            start: after,
            after,
            next: None,
            found: Vec::new(),
            matches: BTreeMap::new(),
            stage: LookupStage::Page,
        }
    }

    fn page(&mut self) -> Result<Next<ReferenceMatches>, MetadataIriError> {
        if self.found.len() >= self.limit {
            return Ok(Next::Done(self.answer(self.after)));
        }
        let (predicate_iri, object_iri) = (&self.iris.0, &self.iris.1);
        let read = BacklinksOperation::new(
            (object_iri, Some(predicate_iri)),
            (self.after, INDEX_PAGE_SIZE),
            self.budget,
        );
        self.stage = LookupStage::Page;
        Ok(Next::Call(IoCall::child(read)))
    }

    fn answer(&mut self, more: Option<Ulid>) -> ReferenceMatches {
        (
            std::mem::take(&mut self.found),
            std::mem::take(&mut self.matches),
            more,
        )
    }
}

impl ReferenceLookupOperation {
    fn paged(&mut self) -> Result<Next<ReferenceMatches>, MetadataIriError> {
        match self.next.take() {
            Some(next) => {
                self.after = Some(next);
                self.page()
            }
            None => Ok(Next::Done(self.answer(None))),
        }
    }
}

fn index_iter(prefix: Vec<u8>, start: IterStart, limit: usize) -> IoCall {
    IoCall::Effect(Box::new(Effect::Storage(StorageEffect::Iter {
        key_space: IRI_INDEX_KEYSPACE,
        prefix: Some(ByteView::from(prefix)),
        start: Some(start),
        limit,
        txn_id: None,
    })))
}

fn group_key(prefix: &[u8], document_id: Ulid) -> Vec<u8> {
    let mut key = prefix.to_vec();
    key.extend_from_slice(&document_id.to_bytes());
    key
}

fn status_current(status: &MaterializationStatusRecord, record: &MetadataRegistryRecord) -> bool {
    status.event_id == record.last_event_id
        && status.graph_iri == record.graph_iri
        && status.state == MaterializationState::Materialized
}

fn collect_iri_matches(
    records: Vec<IriIndexRecord>,
    registry_records: &[MetadataRegistryRecord],
    predicate_iri: &str,
    object_iri: &str,
) -> BTreeMap<Ulid, Vec<String>> {
    let current_cursors = registry_records
        .iter()
        .map(|record| (record.document_id, record.last_event_id))
        .collect::<std::collections::HashMap<_, _>>();
    let mut matches = BTreeMap::<Ulid, BTreeSet<String>>::new();
    for record in records {
        if record.predicate_iri != predicate_iri
            || record.object_iri != object_iri
            || current_cursors.get(&record.document_id) != Some(&record.document_cursor)
        {
            continue;
        }
        matches
            .entry(record.document_id)
            .or_default()
            .extend(record.subject_iris);
    }
    matches
        .into_iter()
        .map(|(document_id, subject_iris)| (document_id, subject_iris.into_iter().collect()))
        .collect()
}

fn status_error(error: StorageReadError) -> MetadataIriError {
    match error {
        StorageReadError::Storage(error) => error.into(),
        StorageReadError::Conversion(error) => error.into(),
    }
}

#[cfg(test)]
#[path = "iri_index_tests.rs"]
mod tests;
