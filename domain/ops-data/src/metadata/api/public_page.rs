//! Lists the documents anyone may read across the holders of every document shard, by the time
//! of their last change, and reads the public entry of one document from a holder.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::errors::StorageReadError;
use aruna_core::events::Event;
use aruna_core::metadata::api::{ListPosition, PublicNodePage, PublicPageRequest};
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::placement::cover::ShardSet;
use aruna_core::types::Key;

use super::fanout_types::{MetadataFanoutOperation, MetadataFanoutScope};
use super::node_fanout::{
    FanoutParts, NodeAsk, NodeCalls, NodeFanoutOperation, NodePart, child_part, peer_answer,
    peer_request,
};
use super::{
    MetadataApiError, MetadataReadError, MetadataRegistryRecord, MetadataTransportMessage, NodeId,
    RealmId, Ulid,
};
use crate::metadata::record_reads::DocumentRecordOperation;
use crate::metadata::visibility_index::{
    AnonReadableOperation, EffectiveDatestampOperation, VisibilityError, VisiblePage,
    VisiblePageOperation, cursor_position, position_cursor,
};

/// Pages the search for the first public document may follow through hidden candidates.
pub(crate) const EARLIEST_PAGES: usize = 64;

type NodeTurn = Result<Next<PublicNodePage>, VisibilityError>;

/// This node's part of a public page, or the public entry of one document it holds. A document
/// that is missing or hidden leaves the page empty, so nobody learns that it exists.
#[derive(Debug, PartialEq)]
pub struct PublicPageOperation {
    request: PublicPageRequest,
    shards: Option<ShardSet>,
    stage: PageStage,
}

#[derive(Debug, PartialEq)]
enum PageStage {
    Page,
    Record,
    Readable(Box<MetadataRegistryRecord>),
    Datestamp(Box<MetadataRegistryRecord>),
}

impl PublicPageOperation {
    pub fn new(request: PublicPageRequest, shards: Option<ShardSet>) -> Self {
        Self {
            request,
            shards,
            stage: PageStage::Page,
        }
    }
}

impl Operation for PublicPageOperation {
    type Output = PublicNodePage;
    type Error = VisibilityError;

    fn first(&mut self) -> NodeTurn {
        if let Some(document_id) = self.request.document_id {
            self.stage = PageStage::Record;
            let read = DocumentRecordOperation::new(document_id);
            return Ok(Next::Call(IoCall::child(read)));
        }
        let window = (self.request.from_ms, self.request.until_ms);
        let after = self.request.after.map(position_cursor);
        let page = VisiblePageOperation::new(window, after, self.request.limit.max(1));
        Ok(Next::Call(IoCall::child(page.within(self.shards.take()))))
    }

    fn next(&mut self, result: IoResult) -> NodeTurn {
        match std::mem::replace(&mut self.stage, PageStage::Page) {
            PageStage::Page => {
                let page = result.child::<VisiblePage, VisibilityError>()??;
                let position = |key: &Key| cursor_position(key).ok_or(VisibilityError::Unavailable);
                let entries = (page.entries.into_iter())
                    .map(|(key, record)| Ok((position(&key)?, record)))
                    .collect::<Result<_, VisibilityError>>()?;
                Ok(Next::Done(PublicNodePage {
                    entries,
                    last: page.next_after.as_ref().map(position).transpose()?,
                    more: page.more,
                }))
            }
            PageStage::Record => {
                let record =
                    result.child::<Option<MetadataRegistryRecord>, StorageReadError>()??;
                let asked = |record: &MetadataRegistryRecord| {
                    (self.shards.as_ref()).is_none_or(|shards| shards.contains(&record.placement))
                };
                let Some(record) = record.filter(asked) else {
                    return Ok(Next::Done(PublicNodePage::default()));
                };
                let readable = AnonReadableOperation::new(record.clone());
                self.stage = PageStage::Readable(Box::new(record));
                Ok(Next::Call(IoCall::child(readable)))
            }
            PageStage::Readable(record) => {
                if !result.child::<bool, VisibilityError>()?? {
                    return Ok(Next::Done(PublicNodePage::default()));
                }
                let datestamp = EffectiveDatestampOperation::new((*record).clone());
                self.stage = PageStage::Datestamp(record);
                Ok(Next::Call(IoCall::child(datestamp)))
            }
            PageStage::Datestamp(mut record) => {
                let position = (record.updated_at_ms, record.document_id);
                record.updated_at_ms = result.child::<u64, VisibilityError>()??;
                Ok(Next::Done(PublicNodePage {
                    entries: vec![(position, *record)],
                    ..PublicNodePage::default()
                }))
            }
        }
    }
}

/// One public page over every document shard, or the public entry of one document. A shard no
/// holder answered for makes it unavailable, since a harvester would take the page as complete.
#[derive(Debug, PartialEq)]
pub struct PublicListOperation {
    realm_id: RealmId,
    /// This node on the network; without one the node lists what it has itself.
    local_node: Option<NodeId>,
    request: PublicPageRequest,
}

impl PublicListOperation {
    pub fn new(
        (realm_id, local_node): (RealmId, Option<NodeId>),
        (from_ms, until_ms): (u64, u64),
        after: Option<Key>,
        limit: usize,
    ) -> Self {
        let request = PublicPageRequest {
            document_id: None,
            from_ms,
            until_ms,
            after: after.as_ref().and_then(cursor_position),
            limit,
        };
        Self {
            realm_id,
            local_node,
            request,
        }
    }

    /// The entry of `document_id` alone, empty when it is missing or hidden.
    pub fn document(node: (RealmId, Option<NodeId>), document_id: Ulid) -> Self {
        let mut list = Self::new(node, (0, u64::MAX), None, 1);
        list.request.document_id = Some(document_id);
        list
    }

    fn merged(&self, pages: Vec<PublicNodePage>) -> VisiblePage {
        // Behind the first place a node stopped at, that node may still hold documents.
        let end = (pages.iter().filter(|page| page.more))
            .map(|page| page.last.unwrap_or_default())
            .min();
        let mut entries: Vec<(ListPosition, MetadataRegistryRecord)> = (pages.into_iter())
            .flat_map(|page| page.entries)
            .filter(|(position, _)| end.is_none_or(|end| *position <= end))
            .collect();
        entries.sort_by_key(|(position, _)| *position);
        let cut = entries.len() > self.request.limit;
        entries.truncate(self.request.limit);
        let next = match cut {
            true => entries.last().map(|(position, _)| *position),
            false => end,
        };
        VisiblePage {
            entries: (entries.into_iter())
                .map(|(position, record)| (position_cursor(position), record))
                .collect(),
            next_after: next.map(position_cursor),
            more: cut || end.is_some(),
            budget_hit: false,
        }
    }
}

impl Operation for PublicListOperation {
    type Output = VisiblePage;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<VisiblePage>, MetadataApiError> {
        let Some(local_node) = self.local_node else {
            let page = PublicPageOperation::new(self.request, None);
            return Ok(Next::Call(IoCall::child(page)));
        };
        let scope = MetadataFanoutScope::new(None, None, false);
        let scope = match self.request.document_id {
            Some(document_id) => scope.over_document(document_id),
            None => scope.over_shards(None),
        };
        let node = (self.realm_id, local_node);
        let calls = PublicCalls {
            request: self.request,
        };
        let fanout = NodeFanoutOperation::new(node, scope, MetadataFanoutOperation::List, calls);
        Ok(Next::Call(IoCall::child(fanout)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<VisiblePage>, MetadataApiError> {
        let pages = match self.local_node {
            None => vec![
                (result.child::<PublicNodePage, VisibilityError>()?)
                    .map_err(|_| MetadataApiError::ServiceUnavailable)?,
            ],
            Some(_) => {
                let (parts, _) =
                    result.child::<FanoutParts<PublicNodePage>, MetadataApiError>()??;
                parts.into_iter().map(|(_, page)| page).collect()
            }
        };
        Ok(Next::Done(self.merged(pages)))
    }
}

/// The datestamp of the oldest document anyone may read. It follows continuations past hidden first
/// candidates. A walk whose pages are spent fails without a document; behind one it answers a day
/// that is surely not too late.
#[derive(Debug, PartialEq)]
pub struct EarliestPublicOperation {
    node: (RealmId, Option<NodeId>),
    pages: usize,
    earliest: Option<u64>,
}

impl EarliestPublicOperation {
    pub fn new(realm_id: RealmId, local_node: Option<NodeId>) -> Self {
        Self {
            node: (realm_id, local_node),
            pages: 0,
            earliest: None,
        }
    }

    fn page(&mut self, after: Option<Key>) -> Result<Next<Option<u64>>, MetadataApiError> {
        if self.pages == EARLIEST_PAGES {
            let earliest = (self.earliest).ok_or(MetadataApiError::ServiceUnavailable)?;
            // No document shows a date before its own place in the index.
            let place = after.as_ref().and_then(cursor_position);
            let unread = place.map_or(earliest, |(changed_ms, _)| changed_ms);
            return Ok(Next::Done(Some(earliest.min(unread))));
        }
        self.pages += 1;
        let until = (self.earliest).map_or(u64::MAX, |earliest| earliest.saturating_sub(1));
        let page = PublicListOperation::new(self.node, (0, until), after, 1);
        Ok(Next::Call(IoCall::child(page)))
    }
}

impl Operation for EarliestPublicOperation {
    type Output = Option<u64>;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<Option<u64>>, MetadataApiError> {
        self.page(None)
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<u64>>, MetadataApiError> {
        let page = result.child::<VisiblePage, MetadataApiError>()??;
        if let Some((_, record)) = page.entries.first() {
            // The index follows the last change. One that opened late shows its opening, which can
            // lie behind the date of a later row, so the rows before that date are read as well.
            self.earliest = Some(record.updated_at_ms);
        }
        match page.next_after.filter(|_| page.more) {
            Some(after) => self.page(Some(after)),
            None => Ok(Next::Done(self.earliest)),
        }
    }
}

/// How a public page asks each node for its part.
#[derive(Debug, PartialEq)]
struct PublicCalls {
    request: PublicPageRequest,
}

impl NodeCalls for PublicCalls {
    type Part = PublicNodePage;

    fn local(&self, ask: &NodeAsk) -> Effect {
        let page = PublicPageOperation::new(self.request, ask.shards.clone());
        Effect::SubOperation(boxed_suboperation(page, |result| {
            Event::Child(ChildOutcome::new(result))
        }))
    }

    fn remote(&self, ask: &NodeAsk, timeout: Duration) -> Effect {
        let message = MetadataTransportMessage::ListPublic {
            request: self.request,
        };
        peer_request(ask, &message, timeout)
    }

    fn read(
        &self,
        node: NodeId,
        local: bool,
        event: Event,
    ) -> Result<NodePart<PublicNodePage>, MetadataReadError> {
        if local {
            return child_part::<PublicNodePage, VisibilityError>(event);
        }
        match peer_answer(node, event)? {
            (MetadataTransportMessage::ListedPublic { result }, refused) => Ok((*result?, refused)),
            _ => Err(MetadataReadError::Unavailable),
        }
    }
}

#[cfg(test)]
mod call_tests {
    use super::*;
    use crate::tests::metadata::{document, record_bytes};

    fn entry(seed: u8, updated_at_ms: u64) -> (ListPosition, MetadataRegistryRecord) {
        let record = record_bytes(document(seed), updated_at_ms);
        let record: MetadataRegistryRecord = postcard::from_bytes(&record).expect("record decodes");
        ((updated_at_ms, record.document_id), record)
    }

    fn list(limit: usize) -> PublicListOperation {
        PublicListOperation::new((RealmId::from_bytes([1; 32]), None), (0, 99), None, limit)
    }

    fn times(page: &VisiblePage) -> Vec<u64> {
        let positions = page
            .entries
            .iter()
            .filter_map(|(key, _)| cursor_position(key));
        positions.map(|(updated_at_ms, _)| updated_at_ms).collect()
    }

    // A node that stopped at 20 may still hold documents behind it, so nothing later is listed.
    #[test]
    fn stops_at_open() {
        let open = PublicNodePage {
            entries: vec![entry(1, 10), entry(2, 20)],
            last: Some(entry(2, 20).0),
            more: true,
        };
        let ended = PublicNodePage {
            entries: vec![entry(3, 15), entry(4, 30)],
            last: Some(entry(4, 30).0),
            more: false,
        };
        let page = list(9).merged(vec![open.clone(), ended.clone()]);
        assert_eq!(times(&page), vec![10, 15, 20]);
        assert!(page.more);
        let next = page.next_after.as_ref().and_then(cursor_position);
        assert_eq!(next, Some(entry(2, 20).0));

        // A full page resumes behind its last entry.
        let full = list(2).merged(vec![open, ended]);
        assert_eq!((times(&full), full.more), (vec![10, 15], true));
        let next = full.next_after.as_ref().and_then(cursor_position);
        assert_eq!(next, Some(entry(3, 15).0));
    }

    #[test]
    fn last_page_ends() {
        let ended = PublicNodePage {
            entries: vec![entry(1, 10)],
            last: Some(entry(1, 10).0),
            more: false,
        };
        let page = list(9).merged(vec![ended, PublicNodePage::default()]);
        assert_eq!((times(&page), page.more), (vec![10], false));
        assert_eq!(page.next_after, None);
    }
}
