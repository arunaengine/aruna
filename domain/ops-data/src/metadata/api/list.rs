//! Lists the metadata documents a caller may see, with paging limits and filters.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::events::{GroupEvent, GroupResult};
use aruna_core::keyspaces::METADATA_INDEX_KEYSPACE;
use aruna_core::metadata::api::{DocumentNodePage, DocumentPageRequest, ListPosition};
use aruna_core::metadata::{MetadataEffect, MetadataEvent};
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::rows::{PrefixPages, decode};
use aruna_core::storage_entries::metadata_registry_prefix;
use aruna_core::structs::identity::group::Group;
use aruna_core::types::Key;

use super::access::internal;
use super::export::{SummaryOperation, keep_summary};
use super::fanout_types::{MetadataFanoutOperation, MetadataFanoutScope, fanout_bearer};
use super::list_types::{
    ESTIMATE_MIN_LIMIT, ListVisibleRequest, ListVisibleResult, ListedMetadataDocument,
    MetadataListOrder, check_policy_limit, effective_list_limit, merge_pending_records,
};
use super::node_fanout::{
    FanoutParts, NodeAsk, NodeCalls, NodeFanoutOperation, NodePart, child_part, peer_answer,
    peer_request,
};
use super::shard_page::{DocumentPageOperation, SummariesOperation, list_order, position_of};
use super::{
    AuthContext, AuthToken, DISTRIBUTED_QUERY_DEADLINE, Event, GroupId, HashMap,
    LIST_METADATA_SIZE, ListGroupOperation, MetadataApiError, MetadataEventRecord,
    MetadataReadError, MetadataRegistryRecord, MetadataTransportMessage, NodeId,
    PENDING_PROJECTION_KEYSPACE, QUERY_FANOUT_LIMIT, REGISTRY_CANDIDATE_LIMIT, RealmId,
    logged_event_reads, logged_event_value, pending_projection_target,
};
use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::live_records::{LiveRecordsError, LiveRecordsOperation};
use crate::metadata::record_reads::RecordMaterializedOperation;
use aruna_core::errors::StorageReadError;
use aruna_ops_identity::groups::list_groups::ListGroupError;

type Records = Vec<MetadataRegistryRecord>;
type PendingRecords = HashMap<GroupId, Records>;

/// Records one page asks of a node at a time; a deep offset asks for several such pages.
const NODE_PAGE_LIMIT: usize = 1_000;
/// Summaries asked of one node in one request.
const SUMMARY_BATCH: usize = 50;

/// The page of documents the caller may see. Few nodes that together hold every document shard
/// each list their part, so a document appears once, and the parts merge in listing order. A
/// shard no holder answered for makes the page incomplete. Summaries are read for the page only.
#[derive(Debug, PartialEq)]
pub struct ListVisibleOperation {
    realm_id: RealmId,
    /// This node on the network; without one the node lists what it has itself.
    local_node: Option<NodeId>,
    request: ListVisibleRequest,
    limit: usize,
    offset: usize,
    stage: ListStage,
    after: Option<ListPosition>,
    skipped: usize,
    /// The records of the page, each with the node that listed it, if this one is on a network.
    selected: Vec<(Option<NodeId>, MetadataRegistryRecord)>,
    seen: HashSet<ulid::Ulid>,
    total_estimate: Option<usize>,
    complete: bool,
}

#[derive(Debug, PartialEq)]
enum ListStage {
    Pages,
    /// The page positions each member of the group summarizes.
    Summaries(Vec<Vec<usize>>),
}

type ListTurn = Result<Next<ListVisibleResult>, MetadataApiError>;

impl Operation for ListVisibleOperation {
    type Output = ListVisibleResult;
    type Error = MetadataApiError;

    fn first(&mut self) -> ListTurn {
        self.ask()
    }

    fn next(&mut self, result: IoResult) -> ListTurn {
        match std::mem::replace(&mut self.stage, ListStage::Pages) {
            ListStage::Pages if self.local_node.is_none() => {
                let page = result.child::<DocumentNodePage, MetadataApiError>()??;
                self.merged(vec![(None, page)])
            }
            ListStage::Pages => {
                let (parts, stats) =
                    result.child::<FanoutParts<DocumentNodePage>, MetadataApiError>()??;
                self.complete &= stats.nodes_failed == 0 && !stats.discovery_failed;
                let parts = parts.into_iter().map(|(node, page)| (Some(node), page));
                self.merged(parts.collect())
            }
            ListStage::Summaries(batches) => self.summarized(batches, result),
        }
    }
}

impl ListVisibleOperation {
    pub fn new(
        (realm_id, local_node): (RealmId, Option<NodeId>),
        request: ListVisibleRequest,
    ) -> Self {
        Self {
            realm_id,
            local_node,
            limit: effective_list_limit(request.limit, request.auth.is_none()),
            offset: request.offset.unwrap_or(0),
            request,
            stage: ListStage::Pages,
            after: None,
            skipped: 0,
            selected: Vec::new(),
            seen: HashSet::new(),
            total_estimate: None,
            complete: true,
        }
    }

    /// Asks every shard for its records behind the last merged one.
    fn ask(&mut self) -> ListTurn {
        let request = &self.request;
        let open = (self.offset - self.skipped).saturating_add(self.limit - self.selected.len());
        let page = DocumentPageRequest {
            group_id: request.group_id,
            path_prefix: request.path_prefix.clone(),
            order: request.order,
            after: self.after,
            limit: open.min(NODE_PAGE_LIMIT),
            // Summary listings and recency listings must show documents whose projection has not
            // landed yet.
            pending: request.include_summary || request.order == MetadataListOrder::Recent,
            count: self.after.is_none() && self.limit >= ESTIMATE_MIN_LIMIT,
        };
        self.stage = ListStage::Pages;
        let caller = (self.realm_id, request.auth.clone());
        let Some(local_node) = self.local_node else {
            let page = DocumentPageOperation::new(caller, page, None);
            return Ok(Next::Call(IoCall::child(page)));
        };
        let scope = MetadataFanoutScope::new(None, None, true).over_shards(request.group_id);
        let calls = PageCalls {
            caller,
            auth_token: list_token(request),
            page,
        };
        let node = (self.realm_id, local_node);
        let fanout = NodeFanoutOperation::new(node, scope, MetadataFanoutOperation::List, calls);
        Ok(Next::Call(IoCall::child(fanout)))
    }

    /// Takes the merged records up to the place every node listed to.
    fn merged(&mut self, parts: Vec<(Option<NodeId>, DocumentNodePage)>) -> ListTurn {
        let order = self.request.order;
        let counts = parts.iter().filter_map(|(_, page)| page.count);
        if self.after.is_none() && self.limit >= ESTIMATE_MIN_LIMIT {
            self.total_estimate = Some(counts.sum());
        }
        let ends = (parts.iter())
            .filter(|(_, page)| page.more)
            .filter_map(|(_, page)| page.records.last().map(position_of));
        let end = ends.min_by(|left, right| list_order(order, *left, *right));
        let mut records: Vec<_> = (parts.into_iter())
            .flat_map(|(node, page)| page.records.into_iter().map(move |record| (node, record)))
            .filter(|(_, record)| {
                end.is_none_or(|end| list_order(order, position_of(record), end).is_le())
            })
            .collect();
        records.sort_by(|(_, left), (_, right)| {
            list_order(order, position_of(left), position_of(right))
        });
        for (node, record) in records {
            if self.selected.len() == self.limit {
                break;
            }
            self.after = Some(position_of(&record));
            if !self.seen.insert(record.document_id) {
                continue;
            }
            match self.skipped < self.offset {
                true => self.skipped += 1,
                false => self.selected.push((node, record)),
            }
        }
        match self.selected.len() < self.limit && end.is_some() {
            true => self.ask(),
            false => self.summaries(),
        }
    }

    /// Asks the nodes that listed the records for their summaries.
    fn summaries(&mut self) -> ListTurn {
        if !self.request.include_summary || self.selected.is_empty() {
            let none = vec![None; self.selected.len()];
            return Ok(Next::Done(self.result(none)));
        }
        let mut listed = BTreeMap::<Option<NodeId>, Vec<usize>>::new();
        for (index, (node, _)) in self.selected.iter().enumerate() {
            listed.entry(*node).or_default().push(index);
        }
        let batches: Vec<_> = (listed.into_iter())
            .flat_map(|(node, listed)| {
                let batches = listed.chunks(SUMMARY_BATCH).map(<[usize]>::to_vec);
                batches.map(|batch| (node, batch)).collect::<Vec<_>>()
            })
            .collect();
        let members = (batches.iter())
            .map(|(node, batch)| {
                let documents = (batch.iter())
                    .map(|index| self.selected[*index].1.document_id)
                    .collect();
                self.summarize(*node, documents)
            })
            .collect();
        self.stage = ListStage::Summaries(batches.into_iter().map(|(_, batch)| batch).collect());
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members,
            limit: QUERY_FANOUT_LIMIT,
            form: GroupForm::All { deadline: None },
        })))
    }

    fn summarize(&self, node: Option<NodeId>, documents: Vec<ulid::Ulid>) -> Effect {
        let Some(node) = node.filter(|node| self.local_node != Some(*node)) else {
            let caller = (self.realm_id, self.request.auth.clone());
            return Effect::SubOperation(boxed_suboperation(
                SummariesOperation::new(caller, documents),
                |result| Event::Child(ChildOutcome::new(result)),
            ));
        };
        let message = MetadataTransportMessage::SummarizeDocuments {
            auth_token: list_token(&self.request),
            documents,
        };
        let ask = NodeAsk { node, shards: None };
        peer_request(&ask, &message, DISTRIBUTED_QUERY_DEADLINE)
    }

    /// Fills in the summaries; a node that did not answer leaves its documents without one.
    fn summarized(&mut self, batches: Vec<Vec<usize>>, result: IoResult) -> ListTurn {
        let IoResult::Group(GroupEvent::Finished { results }) = result else {
            return Err(internal("expected the summary group"));
        };
        let mut summaries = vec![None; self.selected.len()];
        for (batch, member) in batches.into_iter().zip(results) {
            let node = batch.first().and_then(|index| self.selected[*index].0);
            let GroupResult::Done(event) = member else {
                continue;
            };
            let found =
                match *event {
                    Event::Child(outcome) => outcome
                        .take::<Vec<Option<String>>, MetadataApiError>()
                        .ok_or_else(|| internal("metadata summaries did not finish"))??,
                    event => match node.map(|node| peer_answer(node, event)) {
                        Some(Ok((
                            MetadataTransportMessage::DocumentSummaries { result: Ok(found) },
                            _,
                        ))) => found,
                        _ => continue,
                    },
                };
            for (index, summary) in batch.into_iter().zip(found) {
                summaries[index] = summary;
            }
        }
        Ok(Next::Done(self.result(summaries)))
    }

    fn result(&mut self, summaries: Vec<Option<String>>) -> ListVisibleResult {
        let documents: Vec<_> = (std::mem::take(&mut self.selected)
            .into_iter()
            .zip(summaries))
        .map(
            |((_, record), rocrate_summary_jsonld)| ListedMetadataDocument {
                record,
                rocrate_summary_jsonld,
            },
        )
        .collect();
        let total_returned = documents.len();
        ListVisibleResult {
            documents,
            limit: self.limit,
            offset: self.offset,
            total_returned,
            // Never report fewer than the page already discloses.
            total_estimate: (self.total_estimate).map(|estimate| estimate.max(total_returned)),
            complete: self.complete,
        }
    }
}

/// The caller's own token, or this node's word for a caller without one.
fn list_token(request: &ListVisibleRequest) -> Option<AuthToken> {
    fanout_bearer(request.bearer_token.as_deref())
        .or_else(|| request.auth.clone().map(AuthToken::internal))
}

/// How a listing asks each node for its part.
#[derive(Debug, PartialEq)]
struct PageCalls {
    caller: (RealmId, Option<AuthContext>),
    auth_token: Option<AuthToken>,
    page: DocumentPageRequest,
}

impl NodeCalls for PageCalls {
    type Part = DocumentNodePage;

    fn local(&self, ask: &NodeAsk) -> Effect {
        let (caller, page) = (self.caller.clone(), self.page.clone());
        let page = DocumentPageOperation::new(caller, page, ask.shards.clone());
        Effect::SubOperation(boxed_suboperation(page, |result| {
            Event::Child(ChildOutcome::new(result))
        }))
    }

    fn remote(&self, ask: &NodeAsk, timeout: Duration) -> Effect {
        let message = MetadataTransportMessage::ListDocuments {
            auth_token: self.auth_token.clone(),
            request: Box::new(self.page.clone()),
        };
        peer_request(ask, &message, timeout)
    }

    fn read(
        &self,
        node: NodeId,
        local: bool,
        event: Event,
    ) -> Result<NodePart<DocumentNodePage>, MetadataReadError> {
        if local {
            return child_part::<DocumentNodePage, MetadataApiError>(event);
        }
        match peer_answer(node, event)? {
            (MetadataTransportMessage::ListedDocuments { result }, refused) => {
                Ok((*result?, refused))
            }
            _ => Err(MetadataReadError::Unavailable),
        }
    }
}

/// Which registry rows a candidate scan keeps.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum CandidateScan {
    /// Listed rows; with `pending`, creates whose projection has not landed join their group.
    Listing { pending: bool },
    /// Path claims of `realm_id`: every pending create joins, also of a group not listed, and
    /// each group's rows are in document order.
    Claims { realm_id: RealmId },
}

/// The registry rows of one group, or of every group, with the pending creates the scan asks
/// for; never more than [`REGISTRY_CANDIDATE_LIMIT`] of them.
#[derive(Debug, PartialEq)]
pub struct CandidatesOperation {
    group_id: Option<GroupId>,
    scan: CandidateScan,
    stage: CandidateStage,
    groups: VecDeque<GroupId>,
    pending: PendingRecords,
    records: Records,
}

#[derive(Debug, PartialEq)]
enum CandidateStage {
    Groups,
    Pending,
    Records,
}

impl Operation for CandidatesOperation {
    type Output = Records;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<Records>, MetadataApiError> {
        match self.group_id {
            Some(group_id) => self.listed(vec![group_id]),
            None => {
                let groups = ListGroupOperation::with_pagination(REGISTRY_CANDIDATE_LIMIT + 1, 0);
                Ok(Next::Call(IoCall::child(groups)))
            }
        }
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Records>, MetadataApiError> {
        match self.stage {
            CandidateStage::Groups => {
                let groups = (result.child::<Vec<Group>, ListGroupError>()?).map_err(internal)?;
                self.listed(groups.into_iter().map(|group| group.group_id).collect())
            }
            CandidateStage::Pending => {
                self.pending = result.child::<PendingRecords, MetadataApiError>()??;
                self.next_group()
            }
            CandidateStage::Records => {
                let records = result.child::<Records, MetadataApiError>()??;
                self.group_listed(records)
            }
        }
    }
}

impl CandidatesOperation {
    pub fn new(group_id: Option<GroupId>, scan: CandidateScan) -> Self {
        Self {
            group_id,
            scan,
            stage: CandidateStage::Groups,
            groups: VecDeque::new(),
            pending: HashMap::new(),
            records: Vec::new(),
        }
    }

    fn listed(&mut self, groups: Vec<GroupId>) -> Result<Next<Records>, MetadataApiError> {
        self.groups = check_policy_limit(groups)?.into();
        // The pending keyspace is scanned once per request, never once per group.
        let pending = match self.scan {
            CandidateScan::Listing { pending } => pending,
            CandidateScan::Claims { .. } => true,
        };
        if pending {
            self.stage = CandidateStage::Pending;
            let pending = PendingRecordsOperation::new(self.group_id, REGISTRY_CANDIDATE_LIMIT);
            return Ok(Next::Call(IoCall::child(pending)));
        }
        self.next_group()
    }

    fn next_group(&mut self) -> Result<Next<Records>, MetadataApiError> {
        let Some(group_id) = self.groups.front().copied() else {
            return self.finish();
        };
        self.stage = CandidateStage::Records;
        let remaining = REGISTRY_CANDIDATE_LIMIT.saturating_sub(self.records.len());
        let records = GroupRecordsOperation::new(group_id, remaining);
        Ok(Next::Call(IoCall::child(records)))
    }

    fn group_listed(&mut self, mut records: Records) -> Result<Next<Records>, MetadataApiError> {
        let group_id = (self.groups.pop_front()).ok_or_else(|| internal("no group listed"))?;
        let claims = matches!(self.scan, CandidateScan::Claims { .. });
        if let Some(pending) = self.pending.remove(&group_id) {
            let remaining = REGISTRY_CANDIDATE_LIMIT.saturating_sub(self.records.len());
            merge_pending_records(&mut records, pending);
            if records.len() > remaining {
                return Err(MetadataApiError::ServiceUnavailable);
            }
            records.sort_by_key(|record| record.document_id);
        } else if claims {
            records.sort_by_key(|record| record.document_id);
        }
        self.records.extend(records);
        self.next_group()
    }

    fn finish(&mut self) -> Result<Next<Records>, MetadataApiError> {
        let mut records = std::mem::take(&mut self.records);
        if let CandidateScan::Claims { realm_id } = self.scan {
            for pending in std::mem::take(&mut self.pending).into_values() {
                if records.len().saturating_add(pending.len()) > REGISTRY_CANDIDATE_LIMIT {
                    return Err(MetadataApiError::ServiceUnavailable);
                }
                records.extend(pending);
            }
            records.retain(|record| record.realm_id == realm_id);
        }
        Ok(Next::Done(records))
    }
}

/// The live registry rows of one group, at most `limit`: the fresh copy of the registry cache
/// when it holds one, else every registry page of the group. Deleted documents are left out.
#[derive(Debug, PartialEq)]
pub struct GroupRecordsOperation {
    group_id: GroupId,
    limit: usize,
    pages: Option<PrefixPages>,
    records: Records,
    live: bool,
}

impl Operation for GroupRecordsOperation {
    type Output = Records;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<Records>, MetadataApiError> {
        let effect = MetadataEffect::CachedGroup {
            group_id: self.group_id,
        };
        Ok(Next::Call(metadata_call(effect)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Records>, MetadataApiError> {
        if self.live {
            return Ok(Next::Done(result.child::<Records, LiveRecordsError>()??));
        }
        let Some(pages) = self.pages.as_mut() else {
            return self.cached(result);
        };
        let rows = pages.take(result)?;
        if self.records.len().saturating_add(rows.len()) > self.limit {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        for (_, value) in rows {
            self.records.push(decode(&value)?);
        }
        if !pages.done() {
            return Ok(Next::Call(pages.call()));
        }
        Ok(self.live())
    }
}

impl GroupRecordsOperation {
    pub fn new(group_id: GroupId, limit: usize) -> Self {
        Self {
            group_id,
            limit,
            pages: None,
            records: Vec::new(),
            live: false,
        }
    }

    fn live(&mut self) -> Next<Records> {
        self.live = true;
        let records = std::mem::take(&mut self.records);
        Next::Call(IoCall::child(LiveRecordsOperation::new(records, None)))
    }

    fn cached(&mut self, result: IoResult) -> Result<Next<Records>, MetadataApiError> {
        // Without a handle or a fresh copy the registry pages answer.
        if let IoResult::Event(event) = &result
            && let Event::Metadata(MetadataEvent::CachedGroup {
                records: Some(records),
            }) = event.as_ref()
            && records.len() <= self.limit
        {
            self.records = records.clone();
            return Ok(self.live());
        }
        let prefix = metadata_registry_prefix(self.group_id);
        let pages = PrefixPages::new(METADATA_INDEX_KEYSPACE, prefix, LIST_METADATA_SIZE);
        let call = pages.call();
        self.pages = Some(pages);
        Ok(Next::Call(call))
    }
}

/// The live documents whose create projection has not landed yet, by group, at most `limit`
/// of them: the pending markers, then their create events in one batch read.
#[derive(Debug, PartialEq)]
pub struct PendingRecordsOperation {
    group_filter: Option<GroupId>,
    limit: usize,
    markers: PrefixPages,
    scanned: usize,
    targets: Vec<(ulid::Ulid, ulid::Ulid)>,
    live: bool,
}

enum PendingStage {
    Markers,
    Events,
    Live,
}

impl Operation for PendingRecordsOperation {
    type Output = PendingRecords;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<PendingRecords>, MetadataApiError> {
        Ok(Next::Call(self.markers.call()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PendingRecords>, MetadataApiError> {
        match self.stage() {
            PendingStage::Markers => self.marked(result),
            PendingStage::Events => self.events(result),
            PendingStage::Live => self.grouped(result),
        }
    }
}

impl PendingRecordsOperation {
    pub fn new(group_filter: Option<GroupId>, limit: usize) -> Self {
        let space = PENDING_PROJECTION_KEYSPACE;
        Self {
            group_filter,
            limit: limit.min(REGISTRY_CANDIDATE_LIMIT),
            markers: PrefixPages::new(space, Key::from(Vec::new()), LIST_METADATA_SIZE),
            scanned: 0,
            targets: Vec::new(),
            live: false,
        }
    }

    fn stage(&self) -> PendingStage {
        match (self.live, self.markers.done()) {
            (true, _) => PendingStage::Live,
            (false, true) => PendingStage::Events,
            (false, false) => PendingStage::Markers,
        }
    }

    fn marked(&mut self, result: IoResult) -> Result<Next<PendingRecords>, MetadataApiError> {
        let rows = self.markers.take(result).map_err(internal)?;
        self.scanned = self.scanned.saturating_add(rows.len());
        if self.scanned > self.limit {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        let targets = rows
            .iter()
            .filter_map(|(key, _)| pending_projection_target(key));
        self.targets.extend(targets);
        if !self.markers.done() {
            return Ok(Next::Call(self.markers.call()));
        }
        if self.targets.is_empty() {
            return Ok(Next::Done(HashMap::new()));
        }
        let reads = (self.targets.iter())
            .flat_map(|(document_id, event_id)| logged_event_reads(*document_id, *event_id))
            .collect();
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn events(&mut self, result: IoResult) -> Result<Next<PendingRecords>, MetadataApiError> {
        let values = result.values().map_err(internal)?;
        if values.len() != self.targets.len().saturating_mul(2) {
            return Err(internal(format!(
                "metadata pending event batch returned {} values for {} targets",
                values.len(),
                self.targets.len()
            )));
        }
        let mut pending = Vec::with_capacity(self.targets.len());
        let mut values = values.into_iter();
        for (document_id, event_id) in &self.targets {
            let Some(value) = logged_event_value(*event_id, &mut values) else {
                continue;
            };
            let event: MetadataEventRecord = postcard::from_bytes(&value).map_err(internal)?;
            if event.record.document_id != *document_id || event.event_id != *event_id {
                return Err(internal(format!(
                    "metadata create event log target {document_id}/{event_id} did not match payload {}/{}",
                    event.record.document_id, event.event_id
                )));
            }
            if (self.group_filter).is_none_or(|group_id| event.record.group_id == group_id) {
                pending.push(event.record);
            }
        }
        if pending.is_empty() {
            return Ok(Next::Done(HashMap::new()));
        }
        self.live = true;
        let live = LiveRecordsOperation::new(pending, None);
        Ok(Next::Call(IoCall::child(live)))
    }

    fn grouped(&self, result: IoResult) -> Result<Next<PendingRecords>, MetadataApiError> {
        let pending = result.child::<Records, LiveRecordsError>()??;
        if pending.len() > self.limit {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        let mut records: PendingRecords = HashMap::new();
        for record in pending {
            records.entry(record.group_id).or_default().push(record);
        }
        Ok(Next::Done(records))
    }
}

/// The summary of one listed record, while its graph holds the record's accepted event.
#[derive(Debug, PartialEq)]
pub struct RecordSummaryOperation {
    record: MetadataRegistryRecord,
    checked: bool,
    /// The summary, held until the status is read again.
    summary: Option<String>,
}

impl Operation for RecordSummaryOperation {
    type Output = String;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<String>, MetadataApiError> {
        let check = RecordMaterializedOperation::new(&self.record);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<String>, MetadataApiError> {
        if self.checked && self.summary.is_none() {
            self.summary = Some(result.child::<String, MetadataApiError>()??);
            return self.first();
        }
        // A pending graph cannot export content from before its accepted event.
        match result.child::<bool, StorageReadError>()? {
            Ok(true) => {}
            Ok(false) => return Err(MetadataApiError::ServiceUnavailable),
            Err(error) => return Err(internal(error)),
        }
        if let Some(output) = self.summary.take() {
            let calls = vec![keep_summary(&self.record, &output)];
            return Ok(Next::Then { output, calls });
        }
        self.checked = true;
        let summary = SummaryOperation::new(&self.record.graph_iri, self.record.last_event_id);
        Ok(Next::Call(IoCall::child(summary)))
    }
}

impl RecordSummaryOperation {
    pub fn new(record: MetadataRegistryRecord) -> Self {
        Self {
            record,
            checked: false,
            summary: None,
        }
    }
}

pub(super) fn record_matches_filters(
    record: &MetadataRegistryRecord,
    path_prefix: Option<&str>,
) -> bool {
    path_prefix
        .map(|path_prefix| path_matches_prefix(&record.document_path, path_prefix))
        .unwrap_or(true)
}

fn path_matches_prefix(document_path: &str, path_prefix: &str) -> bool {
    let normalized_path = MetadataRegistryRecord::normalize_document_path(document_path);
    aruna_core::placement::resolver::path_prefix_match(&normalized_path, path_prefix).is_some()
}

#[cfg(test)]
mod call_tests {
    //! Drives the listing operations through their cache, page, child and group answers without I/O.

    use super::*;
    use crate::metadata::api::access::tests::realm;
    use crate::metadata::api::fanout_types::MetadataFanoutStats;
    use aruna_core::metadata::{MetadataError, MetadataEventPayload};
    use aruna_core::storage_entries::pending_projection_key;
    use aruna_core::types::Value;
    use aruna_core::user::id::UserId;
    use ulid::Ulid;

    fn group() -> GroupId {
        Ulid::from_parts(2, 2)
    }

    fn record(group_id: GroupId, document: u64) -> MetadataRegistryRecord {
        let document_id = Ulid::from_parts(document, 3);
        MetadataRegistryRecord {
            realm_id: realm(),
            group_id,
            document_id,
            document_path: format!("datasets/{document}"),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public: true,
            permission_path: String::new(),
            placement: aruna_core::structs::placement::record::PlacementRef::NIL,
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms: document,
            establishing_event_id: Ulid::from_parts(4, 4),
            last_event_id: Ulid::from_parts(5, u128::from(document)),
        }
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn answer(event: MetadataEvent) -> IoResult {
        IoResult::Event(Box::new(Event::Metadata(event)))
    }

    fn encoded<T: serde::Serialize>(value: &T) -> Value {
        Value::from(postcard::to_allocvec(value).unwrap())
    }

    fn request(group_id: Option<GroupId>) -> ListVisibleRequest {
        ListVisibleRequest {
            group_id,
            path_prefix: None,
            include_summary: false,
            limit: None,
            offset: None,
            order: MetadataListOrder::Created,
            auth: None,
            bearer_token: None,
        }
    }

    #[test]
    fn group_cache_answers() {
        let mut records = GroupRecordsOperation::new(group(), 2);
        let cached = MetadataEffect::CachedGroup { group_id: group() };
        let first = Ok(Next::Call(metadata_call(cached)));
        assert_eq!(records.first(), first);
        let hit = answer(MetadataEvent::CachedGroup {
            records: Some(vec![record(group(), 1)]),
        });
        assert!(matches!(
            records.next(hit),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let live = child(Ok::<_, LiveRecordsError>(vec![record(group(), 1)]));
        assert_eq!(records.next(live), Ok(Next::Done(vec![record(group(), 1)])));
    }

    #[test]
    fn group_pages_capped() {
        let mut records = GroupRecordsOperation::new(group(), 1);
        records.first().unwrap();
        let missing = answer(MetadataEvent::Error {
            graph_iri: None,
            error: MetadataError::HandleMissing,
        });
        let Ok(Next::Call(IoCall::Page { prefix, .. })) = records.next(missing) else {
            panic!("expected the registry page");
        };
        assert_eq!(prefix, metadata_registry_prefix(group()));
        let row = |document| (Key::from(vec![document]), encoded(&record(group(), 1)));
        let page = IoResult::Page {
            rows: vec![row(1), row(2)],
            next: None,
        };
        assert_eq!(
            records.next(page),
            Err(MetadataApiError::ServiceUnavailable)
        );
    }

    fn event(record: MetadataRegistryRecord) -> MetadataEventRecord {
        MetadataEventRecord {
            event_id: record.last_event_id,
            user_id: UserId::nil(realm()),
            node_id: iroh::SecretKey::from_bytes(&[7; 32]).public(),
            payload: MetadataEventPayload::RoCrate {
                jsonld: "{}".to_string(),
            },
            occurred_at_ms: 1,
            record,
        }
    }

    #[test]
    fn pending_reads_events() {
        let pending = record(group(), 1);
        let other = record(Ulid::from_parts(9, 9), 2);
        let mut operation = PendingRecordsOperation::new(Some(group()), 4);
        assert!(matches!(
            operation.first(),
            Ok(Next::Call(IoCall::Page { .. }))
        ));
        let marker = |record: &MetadataRegistryRecord| {
            let key = pending_projection_key(record.document_id, record.last_event_id);
            (key, Value::from(Vec::new()))
        };
        let page = IoResult::Page {
            rows: vec![marker(&pending), marker(&other)],
            next: None,
        };
        let Ok(Next::Call(IoCall::Read(reads))) = operation.next(page) else {
            panic!("expected the event reads");
        };
        assert_eq!(reads.len(), 4);
        // The markers name creates, so the rows of later events are missing.
        let values = vec![
            None,
            Some(encoded(&event(pending.clone()))),
            None,
            Some(encoded(&event(other))),
        ];
        let turn = operation.next(IoResult::Values(values));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let live = child(Ok::<_, LiveRecordsError>(vec![pending.clone()]));
        let grouped = HashMap::from([(group(), vec![pending])]);
        assert_eq!(operation.next(live), Ok(Next::Done(grouped)));
    }

    #[test]
    fn pending_scan_capped() {
        let mut operation = PendingRecordsOperation::new(None, 1);
        operation.first().unwrap();
        let row = |byte| (Key::from(vec![byte; 32]), Value::from(Vec::new()));
        let page = IoResult::Page {
            rows: vec![row(1), row(2)],
            next: None,
        };
        assert_eq!(
            operation.next(page),
            Err(MetadataApiError::ServiceUnavailable)
        );
    }

    #[test]
    fn claims_join_pending() {
        let scan = CandidateScan::Claims { realm_id: realm() };
        let mut claims = CandidatesOperation::new(Some(group()), scan);
        assert!(matches!(claims.first(), Ok(Next::Call(IoCall::Child(_)))));
        let elsewhere = record(Ulid::from_parts(9, 9), 1);
        let pending = HashMap::from([(elsewhere.group_id, vec![elsewhere.clone()])]);
        let turn = claims.next(child(Ok::<_, MetadataApiError>(pending)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let listed = vec![record(group(), 3), record(group(), 2)];
        let done = claims.next(child(Ok::<_, MetadataApiError>(listed)));
        let expected = vec![record(group(), 2), record(group(), 3), elsewhere];
        assert_eq!(done, Ok(Next::Done(expected)));
    }

    #[test]
    fn listing_skips_pending() {
        let scan = CandidateScan::Listing { pending: false };
        let mut listing = CandidatesOperation::new(None, scan);
        assert!(matches!(listing.first(), Ok(Next::Call(IoCall::Child(_)))));
        let groups = vec![Group {
            display_name: "listed".to_string(),
            group_id: group(),
            realm_id: realm(),
            roles: Default::default(),
            owner: UserId::nil(realm()),
        }];
        let turn = listing.next(child(Ok::<_, ListGroupError>(groups)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let listed = vec![record(group(), 3), record(group(), 2)];
        let done = listing.next(child(Ok::<_, MetadataApiError>(listed.clone())));
        assert_eq!(done, Ok(Next::Done(listed)));
    }

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn node_page(documents: &[u64], more: bool) -> DocumentNodePage {
        DocumentNodePage {
            records: documents
                .iter()
                .map(|document| record(group(), *document))
                .collect(),
            more,
            count: Some(documents.len()),
        }
    }

    fn parts(pages: Vec<DocumentNodePage>, stats: MetadataFanoutStats) -> IoResult {
        let parts: Vec<_> = (pages.into_iter().enumerate())
            .map(|(index, page)| (node(index as u8 + 1), page))
            .collect();
        child(Ok::<FanoutParts<DocumentNodePage>, MetadataApiError>((
            parts, stats,
        )))
    }

    fn listed(turn: ListTurn) -> ListVisibleResult {
        match turn {
            Ok(Next::Done(page)) => page,
            other => panic!("expected the page, got {other:?}"),
        }
    }

    fn times(page: &ListVisibleResult) -> Vec<u64> {
        let records = page.documents.iter().map(|document| &document.record);
        records
            .map(|record| record.document_id.timestamp_ms())
            .collect()
    }

    fn distributed(request: ListVisibleRequest) -> ListVisibleOperation {
        let mut list = ListVisibleOperation::new((realm(), Some(node(1))), request);
        assert!(matches!(list.first(), Ok(Next::Call(IoCall::Child(_)))));
        list
    }

    // The first node stopped at 3, so what the second one lists behind it waits for the next
    // round, and the offset counts over both nodes.
    #[test]
    fn merges_node_pages() {
        let mut list = distributed(ListVisibleRequest {
            limit: Some(3),
            offset: Some(1),
            ..request(None)
        });
        let first = vec![node_page(&[1, 3], true), node_page(&[2, 5], false)];
        let turn = list.next(parts(first, MetadataFanoutStats::default()));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(list.after.map(|(_, id)| id.timestamp_ms()), Some(3));
        let rest = vec![node_page(&[4], false), node_page(&[5], false)];
        let page = listed(list.next(parts(rest, MetadataFanoutStats::default())));
        assert_eq!(times(&page), vec![2, 3, 4]);
        assert!(page.complete);
        assert_eq!(page.total_estimate, None);
    }

    #[test]
    fn missing_shards_incomplete() {
        let mut list = distributed(request(None));
        let failed = MetadataFanoutStats {
            nodes_failed: 1,
            ..MetadataFanoutStats::default()
        };
        let page = listed(list.next(parts(vec![node_page(&[1, 2], false)], failed)));
        assert_eq!((times(&page), page.complete), (vec![1, 2], false));
        assert_eq!(page.total_estimate, Some(2));
    }

    #[test]
    fn visible_page_windows() {
        let mut list = ListVisibleOperation::new(
            (realm(), None),
            ListVisibleRequest {
                limit: Some(1),
                offset: Some(1),
                order: MetadataListOrder::Recent,
                ..request(Some(group()))
            },
        );
        assert!(matches!(list.first(), Ok(Next::Call(IoCall::Child(_)))));
        // Recent order is newest first, so the second visible record is document 2.
        let own = child(Ok::<_, MetadataApiError>(node_page(&[3, 2], true)));
        let page = listed(list.next(own));
        assert_eq!(times(&page), vec![2]);
        assert_eq!((page.limit, page.offset, page.total_returned), (1, 1, 1));
        assert_eq!(page.total_estimate, None);
    }

    #[test]
    fn summaries_tolerate_pending() {
        let mut list = distributed(ListVisibleRequest {
            include_summary: true,
            ..request(Some(group()))
        });
        let pages = vec![node_page(&[1, 3], false), node_page(&[2], false)];
        let turn = list.next(parts(pages, MetadataFanoutStats::default()));
        let Ok(Next::Call(IoCall::Group(group_call))) = turn else {
            panic!("expected the summary group");
        };
        // This node summarizes its two documents itself, the other node is asked for its one.
        assert_eq!(group_call.members.len(), 2);
        let own: Result<Vec<Option<String>>, MetadataApiError> =
            Ok(vec![Some("{}".to_string()), None]);
        let answers = [
            GroupResult::Done(Box::new(Event::Child(ChildOutcome::new(own)))),
            GroupResult::Unfinished,
        ];
        let own_first = matches!(group_call.members[0], Effect::SubOperation(_));
        let mut results = Vec::from(answers);
        if !own_first {
            results.reverse();
        }
        let page = listed(list.next(IoResult::Group(GroupEvent::Finished { results })));
        let summaries = page
            .documents
            .iter()
            .map(|document| document.rocrate_summary_jsonld.clone());
        assert_eq!(
            summaries.collect::<Vec<_>>(),
            vec![Some("{}".to_string()), None, None]
        );
    }

    #[test]
    fn summary_waits_materialized() {
        let mut summary = RecordSummaryOperation::new(record(group(), 1));
        assert!(matches!(summary.first(), Ok(Next::Call(IoCall::Child(_)))));
        let pending = child(Ok::<_, StorageReadError>(false));
        assert_eq!(
            summary.next(pending),
            Err(MetadataApiError::ServiceUnavailable)
        );

        // A summary counts only when the graph still holds the event after it was rendered.
        let rendered = || {
            let mut summary = RecordSummaryOperation::new(record(group(), 1));
            summary.first().unwrap();
            let turn = summary.next(child(Ok::<_, StorageReadError>(true)));
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
            let turn = summary.next(child(Ok::<_, MetadataApiError>("{}".to_string())));
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
            summary
        };
        let kept = Next::Then {
            output: "{}".to_string(),
            calls: vec![keep_summary(&record(group(), 1), "{}")],
        };
        let same = child(Ok::<_, StorageReadError>(true));
        assert_eq!(rendered().next(same), Ok(kept));
        let moved = child(Ok::<_, StorageReadError>(false));
        let unavailable = Err(MetadataApiError::ServiceUnavailable);
        assert_eq!(rendered().next(moved), unavailable);
    }
}
