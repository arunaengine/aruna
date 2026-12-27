//! Answers link lookups and set deletion previews from this node's postings, within one budget.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm, IterStart, StorageEffect};
use aruna_core::events::{Event, GroupEvent, GroupResult, StorageEvent};
use aruna_core::keyspaces::{
    DATA_LINK_KEYSPACE, DEAD_LETTER_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE,
};
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::placement::cover::ShardSet;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::data::link::{
    DataLink, LinkPosting, LinkScope, posting_document, posting_key, set_versions_key,
    truncated_key, unverified_key,
};
use aruna_core::structs::storage::global_id::MAX_PREFIX_BYTES;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{Key, Value};
use ulid::Ulid;

use super::types::LINKS_MAX_LIMIT;
use crate::metadata::api::MetadataApiError;
use crate::metadata::api::readable::RecordReadableOperation;
use crate::metadata::api::title::DocumentTitleOperation;
use crate::metadata::data_links::LinkBudget;
use crate::metadata::live_records::{LiveRecordOperation, LiveRecordsError};
use aruna_core::metadata::api::{
    LinkDocument, LinkHit, LinkNodePage, LinkNodeRequest, LinkQuery, SetPreviewPage,
};

const NODE_SEEKS: usize = 1100;
const NODE_ROWS: usize = 4096;
/// Materialization and link states are counted up to this many each.
const UNSETTLED_CAP: usize = 1024;
/// Documents described at the same time.
const DESCRIBE_LIMIT: usize = 8;

type Postings = Vec<(DataLink, LinkPosting)>;
type Rows = Vec<(Key, Value)>;

/// Answers a link lookup from this node's postings within one shared budget: the prefixes a
/// bucket uses, then each identifier's postings after the page start, then the readable
/// documents and the states that may leave postings missing or stale.
#[derive(Debug, PartialEq)]
pub struct LinksLocalOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    request: LinkNodeRequest,
    limit: usize,
    budget: LinkBudget,
    page: LinkNodePage,
    walks: VecDeque<PrefixWalk>,
    links: VecDeque<DataLink>,
    asked: Option<DataLink>,
    matches: BTreeMap<Ulid, Postings>,
    shards: Option<Arc<ShardSet>>,
    cursors: BTreeMap<DataLink, Ulid>,
    cursor: Option<Ulid>,
    stage: LinkStage,
}

#[derive(Debug, PartialEq)]
enum LinkStage {
    Prefixes,
    Postings,
    Describe(Vec<Ulid>, Option<Ulid>),
    Status,
}

impl Operation for LinksLocalOperation {
    type Output = LinkNodePage;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<LinkNodePage>, MetadataApiError> {
        self.seek_length()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<LinkNodePage>, MetadataApiError> {
        match std::mem::replace(&mut self.stage, LinkStage::Status) {
            LinkStage::Prefixes => {
                self.stage = LinkStage::Prefixes;
                let (rows, _) = result.page().map_err(internal)?;
                self.length_found(rows)
            }
            LinkStage::Postings => {
                self.stage = LinkStage::Postings;
                self.postings_read(result)
            }
            LinkStage::Describe(documents, end) => {
                described(documents, result, self.request.confirm, &mut self.page)?;
                self.after_describe(end)
            }
            LinkStage::Status => {
                status(result, &mut self.page)?;
                Ok(Next::Done(std::mem::take(&mut self.page)))
            }
        }
    }
}

impl LinksLocalOperation {
    pub fn new(realm_id: RealmId, auth: Option<AuthContext>, mut request: LinkNodeRequest) -> Self {
        let mut links = VecDeque::new();
        let mut walks = VecDeque::new();
        for query in std::mem::take(&mut request.queries) {
            match query {
                LinkQuery::Exact(link) => links.push_back(link),
                LinkQuery::KeyPrefixes { scope, key } => {
                    walks.push_back(PrefixWalk::new(scope, key))
                }
            }
        }
        let cursor = request.after;
        Self {
            realm_id,
            auth,
            limit: request.limit.clamp(1, LINKS_MAX_LIMIT),
            request,
            budget: LinkBudget {
                seeks: NODE_SEEKS,
                rows: NODE_ROWS,
            },
            page: LinkNodePage::default(),
            walks,
            links,
            asked: None,
            matches: BTreeMap::new(),
            shards: None,
            cursors: BTreeMap::new(),
            cursor,
            stage: LinkStage::Prefixes,
        }
    }

    /// Reads only the documents of `shards`.
    pub fn within(mut self, shards: Option<ShardSet>) -> Self {
        self.shards = shards.map(Arc::new);
        self
    }

    fn seek_length(&mut self) -> Result<Next<LinkNodePage>, MetadataApiError> {
        let Some(walk) = self.walks.front() else {
            self.stage = LinkStage::Postings;
            return self.next_link();
        };
        if !self.budget.take_seek() {
            self.page.cut = true;
            return self.walked();
        }
        let start = IterStart::At(Key::from(walk.scope.length_start(walk.next_length)));
        Ok(Next::Call(iter_call(walk.scope.key(), Some(start), 1)))
    }

    fn walked(&mut self) -> Result<Next<LinkNodePage>, MetadataApiError> {
        if let Some(walk) = self.walks.pop_front() {
            self.links.extend(walk.links());
        }
        self.seek_length()
    }

    fn length_found(&mut self, rows: Rows) -> Result<Next<LinkNodePage>, MetadataApiError> {
        let Some(walk) = self.walks.front_mut() else {
            return self.seek_length();
        };
        let length = rows.first().and_then(|(key, _)| walk.scope.length_of(key));
        let Some(length) = length.filter(|length| *length <= walk.max) else {
            return self.walked();
        };
        walk.lengths.push(length);
        match length.checked_add(1) {
            Some(after) => {
                walk.next_length = after;
                self.seek_length()
            }
            None => self.walked(),
        }
    }

    fn next_link(&mut self) -> Result<Next<LinkNodePage>, MetadataApiError> {
        let Some(link) = self.links.pop_front() else {
            return self.describe();
        };
        if self.budget.rows == 0 || !self.budget.take_seek() {
            // An unread identifier may hold documents anywhere after the page start.
            self.page.cut = true;
            self.links.clear();
            self.matches.clear();
            return self.finish(self.cursor);
        }
        let link_key = link.key();
        let need = (self.limit + 1).saturating_sub(self.page.documents.len());
        let batch = if self.cursor != self.request.after {
            need.max(32)
        } else {
            need
        };
        // Each identifier behind this one keeps a row, as an unread one empties the page.
        let free = self.budget.rows.saturating_sub(self.links.len());
        let limit = batch.min(free).max(1);
        let after = self.cursors.get(&link).copied().or(self.request.after);
        let start = after.map(|id| IterStart::After(Key::from(posting_key(&link_key, id))));
        self.asked = Some(link);
        Ok(Next::Call(iter_call(link_key, start, limit)))
    }

    fn postings_read(&mut self, result: IoResult) -> Result<Next<LinkNodePage>, MetadataApiError> {
        let link = self
            .asked
            .take()
            .ok_or(MetadataApiError::ServiceUnavailable)?;
        let (rows, next) = result.page().map_err(internal)?;
        self.budget.rows = self.budget.rows.saturating_sub(rows.len());
        let link_key = link.key();
        let mut last = None;
        for (key, value) in rows {
            // A longer identifier sharing this one as a byte prefix is no match.
            if key.len() != link_key.len() + 16 {
                continue;
            }
            let Some(document_id) = posting_document(&key) else {
                continue;
            };
            let posting = LinkPosting::from_bytes(&value).map_err(internal)?;
            last = Some(document_id);
            if self.request.parts_only && !posting.part {
                continue;
            }
            (self.matches.entry(document_id).or_default()).push((link.clone(), posting));
        }
        // Each identifier is read up to its last returned document; beyond the smallest such
        // end another identifier may still hold unread documents.
        match (next.is_some(), last) {
            (true, Some(last)) => {
                self.cursors.insert(link, last);
            }
            (true, None) => {
                self.cursors.remove(&link);
                self.page.cut = true;
            }
            (false, _) => {
                self.cursors.remove(&link);
            }
        }
        self.next_link()
    }

    fn describe(&mut self) -> Result<Next<LinkNodePage>, MetadataApiError> {
        let end = self.cursors.values().copied().min();
        let mut ready = BTreeMap::new();
        for (id, postings) in std::mem::take(&mut self.matches) {
            if end.is_none_or(|end| id <= end) {
                ready.insert(id, postings);
            } else {
                self.matches.insert(id, postings);
            }
        }
        if ready.is_empty() {
            return self.after_describe(end);
        }
        let (documents, call) = describe_all((self.realm_id, &self.auth), &mut ready, &self.shards);
        self.stage = LinkStage::Describe(documents, end);
        Ok(Next::Call(call))
    }

    fn after_describe(
        &mut self,
        end: Option<Ulid>,
    ) -> Result<Next<LinkNodePage>, MetadataApiError> {
        if self.page.documents.len() > self.limit {
            self.page.documents.truncate(self.limit);
            return self.finish(self.page.documents.last().map(|doc| doc.document_id));
        }
        let Some(end) = end else {
            return self.finish(None);
        };
        self.cursor = Some(end);
        if self.budget.exhausted() {
            self.page.cut = true;
            return self.finish(Some(end));
        }
        for (link, &after) in &self.cursors {
            if after <= end {
                self.links.push_back(link.clone());
            }
        }
        self.stage = LinkStage::Postings;
        self.next_link()
    }

    fn finish(&mut self, next: Option<Ulid>) -> Result<Next<LinkNodePage>, MetadataApiError> {
        self.page.next = next.filter(|id| Some(*id) != self.request.after);
        self.stage = LinkStage::Status;
        Ok(Next::Call(status_call(false)))
    }
}

/// One page of the postings on this node that name a set, for its deletion preview: its prefix
/// links, then its verified versions, in key order after `after`, with the readable documents
/// and the states that leave the preview incomplete.
#[derive(Debug, PartialEq)]
pub struct SetPreviewOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    set_id: Ulid,
    scope: LinkScope,
    after: Option<Vec<u8>>,
    limit: usize,
    ranges: VecDeque<Vec<u8>>,
    rows: usize,
    last: Option<Vec<u8>>,
    matches: BTreeMap<Ulid, Postings>,
    shards: Option<Arc<ShardSet>>,
    preview: SetPreviewPage,
    stage: PreviewStage,
}

#[derive(Debug, PartialEq)]
enum PreviewStage {
    Ranges,
    Describe(Vec<Ulid>),
    Status,
}

impl Operation for SetPreviewOperation {
    type Output = SetPreviewPage;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<SetPreviewPage>, MetadataApiError> {
        self.next_range()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<SetPreviewPage>, MetadataApiError> {
        match std::mem::replace(&mut self.stage, PreviewStage::Status) {
            PreviewStage::Ranges => {
                self.stage = PreviewStage::Ranges;
                self.range_read(result)
            }
            PreviewStage::Describe(documents) => {
                described(documents, result, None, &mut self.preview.page)?;
                self.stage = PreviewStage::Status;
                Ok(Next::Call(status_call(true)))
            }
            PreviewStage::Status => {
                self.preview.unverified = status(result, &mut self.preview.page)?;
                Ok(Next::Done(std::mem::take(&mut self.preview)))
            }
        }
    }
}

impl SetPreviewOperation {
    pub fn new(
        (realm_id, auth): (RealmId, Option<AuthContext>),
        set_id: Ulid,
        after: Option<Vec<u8>>,
        limit: usize,
    ) -> Self {
        let scope = LinkScope::Set { realm_id, set_id };
        Self {
            realm_id,
            auth,
            set_id,
            ranges: VecDeque::from([scope.key(), set_versions_key(set_id)]),
            scope,
            after,
            limit: limit.clamp(1, LINKS_MAX_LIMIT),
            rows: 0,
            last: None,
            matches: BTreeMap::new(),
            shards: None,
            preview: SetPreviewPage::default(),
            stage: PreviewStage::Ranges,
        }
    }

    /// Reads only the documents of `shards`.
    pub fn within(mut self, shards: Option<ShardSet>) -> Self {
        self.shards = shards.map(Arc::new);
        self
    }

    fn next_range(&mut self) -> Result<Next<SetPreviewPage>, MetadataApiError> {
        if self.rows >= self.limit {
            self.preview.next = self.last.clone();
            return self.describe();
        }
        let Some(range) = self.ranges.front().cloned() else {
            // A full page names its last key even at the end; the page after it is empty.
            self.preview.next = (self.rows >= self.limit)
                .then(|| self.last.clone())
                .flatten();
            return self.describe();
        };
        let start = match &self.after {
            Some(after) if after.starts_with(&range) => {
                Some(IterStart::After(Key::from(after.clone())))
            }
            Some(after) if after.as_slice() > range.as_slice() => {
                self.ranges.pop_front();
                return self.next_range();
            }
            _ => None,
        };
        Ok(Next::Call(iter_call(range, start, self.limit - self.rows)))
    }

    fn link_of(&self, key: &[u8]) -> DataLink {
        let scope_key = self.scope.key();
        let length = key
            .starts_with(&scope_key)
            .then(|| self.scope.length_of(key))
            .flatten();
        match length {
            Some(length) => {
                let start = scope_key.len() + 2;
                let prefix = (key.get(start..start + usize::from(length)))
                    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
                    .unwrap_or_default();
                self.scope.link(&prefix)
            }
            None => DataLink::SetVersion {
                realm_id: self.realm_id,
                set_id: self.set_id,
                version_id: version_of(key).unwrap_or_default(),
            },
        }
    }

    fn range_read(&mut self, result: IoResult) -> Result<Next<SetPreviewPage>, MetadataApiError> {
        let (rows, next) = result.page().map_err(internal)?;
        for (key, value) in rows {
            self.last = Some(key.to_vec());
            if let Some(document_id) = posting_document(&key) {
                let posting = LinkPosting::from_bytes(&value).map_err(internal)?;
                self.rows += 1;
                let link = self.link_of(&key);
                (self.matches.entry(document_id).or_default()).push((link, posting));
            }
        }
        if next.is_some() {
            self.preview.next = self.last.clone();
            return self.describe();
        }
        self.ranges.pop_front();
        self.next_range()
    }

    fn describe(&mut self) -> Result<Next<SetPreviewPage>, MetadataApiError> {
        self.ranges.clear();
        if self.matches.is_empty() {
            self.stage = PreviewStage::Status;
            return Ok(Next::Call(status_call(true)));
        }
        let (documents, call) =
            describe_all((self.realm_id, &self.auth), &mut self.matches, &self.shards);
        self.stage = PreviewStage::Describe(documents);
        Ok(Next::Call(call))
    }
}

/// What one matched document adds to a page.
#[derive(Debug, PartialEq)]
pub(crate) enum Described {
    /// Deleted, in another shard than those asked for, or only older postings of it matched.
    Skipped,
    /// The caller may not read it.
    Hidden,
    Shown(LinkDocument),
}

/// Describes one matched document: postings of an older document event are dropped, and an
/// unreadable document is only hidden.
#[derive(Debug, PartialEq)]
pub(crate) struct DescribeOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    document_id: Ulid,
    postings: Postings,
    shards: Option<Arc<ShardSet>>,
    stage: DescribeStage,
}

#[derive(Debug, PartialEq)]
enum DescribeStage {
    Record,
    Readable(MetadataRegistryRecord),
    Title(MetadataRegistryRecord),
}

impl Operation for DescribeOperation {
    type Output = Described;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<Described>, MetadataApiError> {
        Ok(Next::Call(IoCall::child(LiveRecordOperation::new(
            self.document_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Described>, MetadataApiError> {
        match std::mem::replace(&mut self.stage, DescribeStage::Record) {
            DescribeStage::Record => {
                let record =
                    result.child::<Option<MetadataRegistryRecord>, LiveRecordsError>()??;
                let Some(record) = record else {
                    return Ok(Next::Done(Described::Skipped));
                };
                self.postings
                    .retain(|(_, posting)| posting.cursor == record.last_event_id);
                let shards = self.shards.as_ref();
                let asked = shards.is_none_or(|shards| shards.contains(&record.placement));
                if self.postings.is_empty() || !asked {
                    return Ok(Next::Done(Described::Skipped));
                }
                let readable =
                    RecordReadableOperation::new(self.realm_id, self.auth.clone(), record.clone());
                self.stage = DescribeStage::Readable(record);
                Ok(Next::Call(IoCall::child(readable)))
            }
            DescribeStage::Readable(record) => {
                match result.child::<(), MetadataApiError>()? {
                    Ok(()) => {}
                    Err(MetadataApiError::NotFound) => return Ok(Next::Done(Described::Hidden)),
                    Err(error) => return Err(error),
                }
                let title = DocumentTitleOperation::new(&record);
                self.stage = DescribeStage::Title(record);
                Ok(Next::Call(IoCall::child(title)))
            }
            DescribeStage::Title(record) => {
                let title = result.child::<Option<String>, MetadataApiError>()??;
                let links = std::mem::take(&mut self.postings)
                    .into_iter()
                    .map(|(link, posting)| LinkHit {
                        id: link.to_id(),
                        part: posting.part,
                        subject_iris: posting.subjects,
                    })
                    .collect();
                Ok(Next::Done(Described::Shown(LinkDocument {
                    document_id: self.document_id,
                    group_id: record.group_id.to_string(),
                    document_path: record.document_path,
                    graph_iri: record.graph_iri,
                    title,
                    links,
                })))
            }
        }
    }
}

/// A walk over the prefix lengths a scope's postings use, one seek per length found.
#[derive(Debug, PartialEq)]
struct PrefixWalk {
    scope: LinkScope,
    key: String,
    max: u16,
    next_length: u16,
    lengths: Vec<u16>,
}

impl PrefixWalk {
    fn new(scope: LinkScope, key: String) -> Self {
        let max = key.len().min(MAX_PREFIX_BYTES) as u16;
        Self {
            scope,
            key,
            max,
            next_length: 0,
            lengths: Vec::new(),
        }
    }

    /// The identifiers the walk found: one exact prefix of the key per length used.
    fn links(&self) -> impl Iterator<Item = DataLink> + '_ {
        (self.lengths.iter())
            .filter_map(|length| self.key.get(..usize::from(*length)))
            .map(|prefix| self.scope.link(prefix))
    }
}

/// The checks of every matched document, at most [`DESCRIBE_LIMIT`] at a time.
fn describe_all(
    (realm_id, auth): (RealmId, &Option<AuthContext>),
    matches: &mut BTreeMap<Ulid, Postings>,
    shards: &Option<Arc<ShardSet>>,
) -> (Vec<Ulid>, IoCall) {
    let documents = matches.keys().copied().collect();
    let members = std::mem::take(matches)
        .into_iter()
        .map(|(document_id, postings)| {
            child_member(DescribeOperation {
                realm_id,
                auth: auth.clone(),
                document_id,
                postings,
                shards: shards.clone(),
                stage: DescribeStage::Record,
            })
        })
        .collect();
    (documents, group(members, DESCRIBE_LIMIT))
}

/// Adds the answers of [`describe_all`] to `page`; `confirm` reports a hidden match.
fn described(
    documents: Vec<Ulid>,
    result: IoResult,
    confirm: Option<Ulid>,
    page: &mut LinkNodePage,
) -> Result<(), MetadataApiError> {
    let IoResult::Group(GroupEvent::Finished { results }) = result else {
        return Err(MetadataApiError::ServiceUnavailable);
    };
    if results.len() != documents.len() {
        return Err(MetadataApiError::ServiceUnavailable);
    }
    for (document_id, member) in documents.into_iter().zip(results) {
        let GroupResult::Done(event) = member else {
            return Err(MetadataApiError::ServiceUnavailable);
        };
        let Event::Child(outcome) = *event else {
            return Err(MetadataApiError::ServiceUnavailable);
        };
        let described = outcome.take::<Described, MetadataApiError>();
        match described.ok_or(MetadataApiError::ServiceUnavailable)?? {
            Described::Skipped => {}
            Described::Hidden => {
                page.hidden = true;
                page.confirmed |= confirm == Some(document_id);
            }
            Described::Shown(document) => page.documents.push(document),
        }
    }
    Ok(())
}

/// The counts of queued and parked materializations and of truncated documents, and with
/// `unverified` the version links no member could verify yet.
fn status_call(unverified: bool) -> IoCall {
    let mut members = vec![
        iter(
            Vec::new(),
            None,
            UNSETTLED_CAP,
            MATERIALIZATION_JOB_KEYSPACE,
        ),
        iter(Vec::new(), None, UNSETTLED_CAP, DEAD_LETTER_KEYSPACE),
        iter(truncated_key(), None, UNSETTLED_CAP, DATA_LINK_KEYSPACE),
    ];
    if unverified {
        members.push(iter(
            unverified_key(),
            None,
            UNSETTLED_CAP,
            DATA_LINK_KEYSPACE,
        ));
    }
    let limit = members.len();
    group(members, limit)
}

/// Adds the counts of [`status_call`] to `page`; the unverified count comes back.
fn status(result: IoResult, page: &mut LinkNodePage) -> Result<usize, MetadataApiError> {
    let IoResult::Group(GroupEvent::Finished { results }) = result else {
        return Err(MetadataApiError::ServiceUnavailable);
    };
    let mut counts = results
        .into_iter()
        .map(|member| member_rows(member).map(|rows| rows.len()));
    let mut count = || counts.next().unwrap_or(Ok(0));
    page.pending_materializations = count()?;
    page.failed_materializations = count()?;
    page.truncated_documents = count()?;
    count()
}

fn iter_call(prefix: Vec<u8>, start: Option<IterStart>, limit: usize) -> IoCall {
    IoCall::Effect(Box::new(iter(prefix, start, limit, DATA_LINK_KEYSPACE)))
}

fn iter(prefix: Vec<u8>, start: Option<IterStart>, limit: usize, space: &'static str) -> Effect {
    Effect::Storage(StorageEffect::Iter {
        key_space: space,
        prefix: (!prefix.is_empty()).then(|| Key::from(prefix)),
        start,
        limit,
        txn_id: None,
    })
}

fn child_member<O>(operation: O) -> Effect
where
    O: Operation + Send + 'static,
    O::Output: std::fmt::Debug + Send + PartialEq + 'static,
    O::Error: std::fmt::Debug + Send + PartialEq + 'static,
{
    Effect::SubOperation(boxed_suboperation(operation, |result| {
        Event::Child(ChildOutcome::new(result))
    }))
}

fn group(members: Vec<Effect>, limit: usize) -> IoCall {
    IoCall::Group(EffectGroup {
        members,
        limit,
        form: GroupForm::All { deadline: None },
    })
}

/// The rows of an iteration member of a group.
fn member_rows(member: GroupResult) -> Result<Rows, MetadataApiError> {
    match member {
        GroupResult::Done(event) => match *event {
            Event::Storage(StorageEvent::IterResult { values, .. }) => Ok(values),
            Event::Storage(StorageEvent::Error { error }) => Err(internal(error)),
            other => Err(internal(other.label())),
        },
        _ => Err(MetadataApiError::ServiceUnavailable),
    }
}

fn internal(error: impl ToString) -> MetadataApiError {
    MetadataApiError::Internal(error.to_string())
}

/// The version a set version posting names: the 16 bytes before its document id.
fn version_of(key: &[u8]) -> Option<Ulid> {
    let end = key.len().checked_sub(16)?;
    let bytes: [u8; 16] = key.get(end.checked_sub(16)?..end)?.try_into().ok()?;
    Some(Ulid::from_bytes(bytes))
}

#[cfg(test)]
#[path = "local_tests.rs"]
mod call_tests;
