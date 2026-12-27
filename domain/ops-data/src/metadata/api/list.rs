//! Lists the metadata documents a caller may see, with paging limits and filters.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::errors::StorageReadError;
use aruna_core::events::{GroupEvent, GroupResult};
use aruna_core::metadata::api::{DocumentNodePage, DocumentPageRequest, ListPosition};
use aruna_core::operation::{Operation, boxed_suboperation};

use super::access::internal;
use super::export::{SummaryOperation, keep_summary};
use super::fanout_types::{MetadataFanoutOperation, MetadataFanoutScope, fanout_bearer};
use super::list_types::{
    ESTIMATE_MIN_LIMIT, ListVisibleRequest, ListVisibleResult, ListedMetadataDocument,
    MetadataListOrder, effective_list_limit,
};
use super::node_fanout::{
    FanoutParts, NodeAsk, NodeCalls, NodeFanoutOperation, NodePart, child_part, peer_answer,
    peer_request,
};
use super::shard_page::{DocumentPageOperation, SummariesOperation};
use super::{
    AuthContext, AuthToken, DISTRIBUTED_QUERY_DEADLINE, Event, MetadataApiError, MetadataReadError,
    MetadataRegistryRecord, MetadataTransportMessage, NodeId, QUERY_FANOUT_LIMIT, RealmId,
};
use crate::metadata::listing_page::{list_order, position_of};
use crate::metadata::record_reads::RecordMaterializedOperation;

/// Records one page asks of a node at a time; a deep offset asks for several such pages.
const NODE_PAGE_LIMIT: usize = 1_000;
/// How often a listing asks for the next pages, besides those a full page needs, before it ends
/// early and leaves the rest to the next request.
const EXTRA_ROUNDS: usize = 8;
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
    rounds_left: usize,
    next: Option<ListPosition>,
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
                let failed = stats.nodes_failed > 0 || stats.discovery_failed;
                self.complete &= !failed;
                // Without any answer, a page without a next place would read as the end of the list.
                if failed && parts.is_empty() {
                    if self.selected.is_empty() {
                        return Err(MetadataApiError::ServiceUnavailable);
                    }
                    // The end of a round may name a document that the caller does not see.
                    self.next = self.selected.last().map(|(_, record)| position_of(record));
                    return self.summaries();
                }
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
        let limit = effective_list_limit(request.limit, request.auth.is_none());
        let offset = request.offset.unwrap_or(0);
        Self {
            realm_id,
            local_node,
            limit,
            offset,
            stage: ListStage::Pages,
            after: request.after,
            request,
            rounds_left: EXTRA_ROUNDS
                .saturating_add(offset.saturating_add(limit) / NODE_PAGE_LIMIT),
            next: None,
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
            count: self.counts(),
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

    /// Whether the next round is the first of a page that shows the total.
    fn counts(&self) -> bool {
        self.after.is_none() && self.limit >= ESTIMATE_MIN_LIMIT
    }

    /// Takes the merged records up to the place every node listed to.
    fn merged(&mut self, parts: Vec<(Option<NodeId>, DocumentNodePage)>) -> ListTurn {
        let order = self.request.order;
        if self.counts() {
            self.total_estimate = parts.iter().map(|(_, page)| page.count).sum();
        }
        let ends = parts.iter().filter_map(|(_, page)| page.end);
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
        let mut records = records.into_iter();
        while self.selected.len() < self.limit
            && let Some((node, record)) = records.next()
        {
            self.after = Some(position_of(&record));
            if !self.seen.insert(record.document_id) {
                continue;
            }
            match self.skipped < self.offset {
                true => self.skipped += 1,
                false => self.selected.push((node, record)),
            }
        }
        if self.selected.len() == self.limit {
            let more = end.is_some() || records.next().is_some();
            self.next = self.after.filter(|_| more);
            return self.summaries();
        }
        if end.is_none() {
            return self.summaries();
        }
        self.after = end;
        // `next` can't carry on the count of the offset, so only the rounds behind it are limited.
        if self.skipped == self.offset {
            if self.rounds_left == 0 {
                // The end may name a document that the caller does not see, so it is the last way.
                let shown = self.selected.last().map(|(_, record)| position_of(record));
                self.next = shown.or(end);
                return self.summaries();
            }
            self.rounds_left -= 1;
        }
        self.ask()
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
            next: self.next,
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
        let summary = SummaryOperation::new(&self.record);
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
    use crate::metadata::api::GroupId;
    use crate::metadata::api::access::tests::realm;
    use crate::metadata::api::fanout_types::MetadataFanoutStats;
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

    fn request(group_id: Option<GroupId>) -> ListVisibleRequest {
        ListVisibleRequest {
            group_id,
            path_prefix: None,
            include_summary: false,
            limit: None,
            after: None,
            offset: None,
            order: MetadataListOrder::Created,
            auth: None,
            bearer_token: None,
        }
    }

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn node_page(documents: &[u64], more: bool) -> DocumentNodePage {
        let records: Vec<_> = (documents.iter())
            .map(|document| record(group(), *document))
            .collect();
        DocumentNodePage {
            end: records.last().map(position_of).filter(|_| more),
            records,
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
        assert_eq!(page.next.map(|(_, id)| id.timestamp_ms()), Some(4));
    }

    // Nodes that look at many hidden documents answer empty pages. The listing goes on behind
    // them a few times, then ends early and names the place for the next request.
    #[test]
    fn hidden_pages_bounded() {
        let mut list = distributed(request(None));
        let empty = |place: u64| DocumentNodePage {
            end: Some((0, Ulid::from_parts(place, 3))),
            ..DocumentNodePage::default()
        };
        for place in 1..=EXTRA_ROUNDS as u64 {
            let pages = vec![empty(place), empty(place + 100)];
            let turn = list.next(parts(pages, MetadataFanoutStats::default()));
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        }
        let last = vec![empty(50), node_page(&[49, 60], false)];
        let page = listed(list.next(parts(last, MetadataFanoutStats::default())));
        assert_eq!(times(&page), vec![49], "60 waits behind the first node");
        assert_eq!(page.next.map(|(_, id)| id.timestamp_ms()), Some(49));
        assert_eq!(page.total_estimate, None, "no node could tell the total");
    }

    // Rounds without a document to skip don't end the listing before its offset, however many there
    // are: the page would start too early and the next one would not know what is left to skip.
    #[test]
    fn offset_outlasts_rounds() {
        let mut list = distributed(ListVisibleRequest {
            limit: Some(2),
            offset: Some(3),
            ..request(None)
        });
        let empty = |place: u64| DocumentNodePage {
            end: Some((0, Ulid::from_parts(place, 3))),
            ..DocumentNodePage::default()
        };
        for place in 1..=3 * EXTRA_ROUNDS as u64 {
            let pages = vec![empty(place), empty(place + 100)];
            let turn = list.next(parts(pages, MetadataFanoutStats::default()));
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        }
        let last = vec![node_page(&[50, 51, 52, 53, 54, 55], true)];
        let page = listed(list.next(parts(last, MetadataFanoutStats::default())));
        assert_eq!(times(&page), vec![53, 54]);
        assert!(page.next.is_some());
    }

    // The next request starts where the last page ended, whatever was created before it.
    #[test]
    fn cursor_resumes_listing() {
        let after = Some((0, Ulid::from_parts(4, 3)));
        let mut list = distributed(ListVisibleRequest {
            after,
            ..request(None)
        });
        assert_eq!(list.after, after);
        let rest = vec![node_page(&[5], false)];
        let page = listed(list.next(parts(rest, MetadataFanoutStats::default())));
        assert_eq!((times(&page), page.next), (vec![5], None));
        assert_eq!(page.total_estimate, None, "only the first page counts");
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

    // A client stops at a page without a next place, so one that nobody answered must not look so.
    #[test]
    fn unanswered_page_continues() {
        let failed = || MetadataFanoutStats {
            nodes_failed: 2,
            ..MetadataFanoutStats::default()
        };
        let mut list = distributed(request(None));
        let refused = list.next(parts(Vec::new(), failed()));
        assert!(matches!(refused, Err(MetadataApiError::ServiceUnavailable)));

        let mut list = distributed(request(None));
        // The node looked as far as a document that the caller does not see.
        let mut answered = node_page(&[1, 2], true);
        answered.end = Some(position_of(&record(group(), 3)));
        let first = list.next(parts(vec![answered], Default::default()));
        assert!(matches!(first, Ok(Next::Call(_))));
        let page = listed(list.next(parts(Vec::new(), failed())));
        assert_eq!((times(&page), page.complete), (vec![1, 2], false));
        assert_eq!(
            page.next,
            page.documents.last().map(|last| position_of(&last.record))
        );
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
