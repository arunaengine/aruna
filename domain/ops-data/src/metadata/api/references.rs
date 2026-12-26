//! Reads the documents that name an IRI as an object, across the holders of every shard.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::events::{Event, GroupEvent, GroupResult};
use aruna_core::metadata::IriIndexRecord;
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use ulid::Ulid;

use super::fanout_types::{MetadataFanoutOperation, MetadataFanoutScope, fanout_bearer};
use super::node_fanout::{
    FanoutParts, NodeAsk, NodeCalls, NodeFanoutOperation, NodePart, child_part, peer_answer,
    peer_request,
};
use super::read_types::{
    MetadataReferenceEntry, MetadataReferencesExecution, MetadataReferencesRequest,
};
use super::readable::RecordReadableOperation;
use super::title::DocumentTitleOperation;
use super::{
    AuthToken, MetadataApiError, MetadataReadError, MetadataTransportMessage, NodeId,
    REFERENCES_LIMIT, REFERENCES_MAX_LIMIT,
};
use crate::metadata::data_links::LinkBudget;
use crate::metadata::iri_index::{BacklinkError, BacklinkPage, BacklinksOperation};
use crate::metadata::live_records::{LiveRecordOperation, LiveRecordsError};
use aruna_core::metadata::api::ReferencePageRequest;
use aruna_core::placement::cover::ShardSet;
use std::time::Duration;

/// Postings one references page may read, so a page never scans the index.
const REFERENCE_BUDGET: LinkBudget = LinkBudget {
    seeks: 1100,
    rows: 4096,
};
/// Documents checked at the same time.
const DOCUMENT_LIMIT: usize = 8;

fn entry(record: &MetadataRegistryRecord, title: Option<String>) -> MetadataReferenceEntry {
    MetadataReferenceEntry {
        document_id: record.document_id.to_string(),
        group_id: record.group_id.to_string(),
        document_path: record.document_path.clone(),
        graph_iri: record.graph_iri.clone(),
        predicate: None,
        subject_iris: Vec::new(),
        title,
    }
}

#[derive(Debug, PartialEq)]
enum EntryStage {
    Record,
    Readable(MetadataRegistryRecord),
    Title(MetadataRegistryRecord),
}

/// The references one document makes: its current postings, when it is live and the caller
/// may read it; the postings of an older document event are dropped. Without postings it is
/// the predicate-less summary of the graph the IRI names.
#[derive(Debug, PartialEq)]
pub struct ReferenceEntriesOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    document_id: Option<Ulid>,
    /// The IRI the document's graph must have, for the graph summary.
    graph_iri: Option<String>,
    postings: Vec<IriIndexRecord>,
    shards: Option<ShardSet>,
    stage: EntryStage,
}

impl ReferenceEntriesOperation {
    fn document(
        (realm_id, auth): (RealmId, Option<AuthContext>),
        document_id: Ulid,
        postings: Vec<IriIndexRecord>,
    ) -> Self {
        Self {
            realm_id,
            auth,
            document_id: Some(document_id),
            graph_iri: None,
            postings,
            shards: None,
            stage: EntryStage::Record,
        }
    }

    /// The summary of the document whose graph is `iri`, by one point read of the document it
    /// names; never a walk over the registry.
    fn graph((realm_id, auth): (RealmId, Option<AuthContext>), iri: &str) -> Self {
        Self {
            realm_id,
            auth,
            document_id: MetadataRegistryRecord::graph_document(iri),
            graph_iri: Some(iri.to_string()),
            postings: Vec::new(),
            shards: None,
            stage: EntryStage::Record,
        }
    }

    /// Lists the document only when it lies in `shards`.
    fn within(mut self, shards: Option<ShardSet>) -> Self {
        self.shards = shards;
        self
    }

    fn entries(
        &mut self,
        record: &MetadataRegistryRecord,
        title: Option<String>,
    ) -> Vec<MetadataReferenceEntry> {
        if self.graph_iri.is_some() {
            return vec![entry(record, title)];
        }
        std::mem::take(&mut self.postings)
            .into_iter()
            .map(|posting| MetadataReferenceEntry {
                predicate: Some(posting.predicate_iri),
                subject_iris: posting.subject_iris,
                ..entry(record, title.clone())
            })
            .collect()
    }
}

impl Operation for ReferenceEntriesOperation {
    type Output = Vec<MetadataReferenceEntry>;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<Vec<MetadataReferenceEntry>>, MetadataApiError> {
        let Some(document_id) = self.document_id else {
            return Ok(Next::Done(Vec::new()));
        };
        Ok(Next::Call(IoCall::child(LiveRecordOperation::new(
            document_id,
        ))))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<Vec<MetadataReferenceEntry>>, MetadataApiError> {
        match std::mem::replace(&mut self.stage, EntryStage::Record) {
            EntryStage::Record => {
                let record =
                    result.child::<Option<MetadataRegistryRecord>, LiveRecordsError>()??;
                let asked = |record: &MetadataRegistryRecord| {
                    (self.shards.as_ref()).is_none_or(|shards| shards.contains(&record.placement))
                };
                let Some(record) = record.filter(asked) else {
                    return Ok(Next::Done(Vec::new()));
                };
                let matches = match &self.graph_iri {
                    Some(iri) => record.graph_iri == *iri,
                    None => {
                        let cursor = record.last_event_id;
                        self.postings
                            .retain(|posting| posting.document_cursor == cursor);
                        !self.postings.is_empty()
                    }
                };
                if !matches {
                    return Ok(Next::Done(Vec::new()));
                }
                let readable =
                    RecordReadableOperation::new(self.realm_id, self.auth.clone(), record.clone());
                self.stage = EntryStage::Readable(record);
                Ok(Next::Call(IoCall::child(readable)))
            }
            EntryStage::Readable(record) => {
                match result.child::<(), MetadataApiError>()? {
                    Ok(()) => {}
                    // A read that failed says nothing about the rights.
                    Err(MetadataApiError::ServiceUnavailable) => {
                        return Err(MetadataApiError::ServiceUnavailable);
                    }
                    Err(_) => return Ok(Next::Done(Vec::new())),
                }
                let title = DocumentTitleOperation::new(&record);
                self.stage = EntryStage::Title(record);
                Ok(Next::Call(IoCall::child(title)))
            }
            EntryStage::Title(record) => {
                let title = result.child::<Option<String>, MetadataApiError>()??;
                Ok(Next::Done(self.entries(&record, title)))
            }
        }
    }
}

#[derive(Debug, PartialEq)]
enum ReferencesStage {
    Backlinks,
    Documents(Option<Ulid>),
    Graph,
}

/// Reads one local page of the live and readable documents that name the request's IRI, by id after
/// `after`. It goes on past hidden ones, and its cursor names one of those only if a whole budget
/// went into them. An empty first page for a known graph IRI, or `resolve`, returns one summary.
#[derive(Debug, PartialEq)]
pub struct ReferencesOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    request: ReferencePageRequest,
    shards: Option<ShardSet>,
    limit: usize,
    budget: LinkBudget,
    /// The last document looked at, once the read goes on behind the first rows.
    passed: Option<Ulid>,
    /// The references of each readable document.
    found: Vec<Vec<MetadataReferenceEntry>>,
    stage: ReferencesStage,
}

impl ReferencesOperation {
    pub fn new(
        (realm_id, auth): (RealmId, Option<AuthContext>),
        request: ReferencePageRequest,
        shards: Option<ShardSet>,
    ) -> Self {
        let limit = request.limit.clamp(1, REFERENCES_MAX_LIMIT);
        Self {
            realm_id,
            auth,
            request,
            shards,
            limit,
            budget: REFERENCE_BUDGET,
            passed: None,
            found: Vec::new(),
            stage: ReferencesStage::Backlinks,
        }
    }

    fn caller(&self) -> (RealmId, Option<AuthContext>) {
        (self.realm_id, self.auth.clone())
    }

    fn backlinks(
        &mut self,
        (after, limit): (Option<Ulid>, usize),
    ) -> Result<Next<MetadataReferencesExecution>, MetadataApiError> {
        let iris = (self.request.iri.as_str(), self.request.predicate.as_deref());
        let read = BacklinksOperation::new(iris, (after, limit), self.budget);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn graph(&mut self) -> Result<Next<MetadataReferencesExecution>, MetadataApiError> {
        self.stage = ReferencesStage::Graph;
        let graph = ReferenceEntriesOperation::graph(self.caller(), &self.request.iri);
        let graph = graph.within(self.shards.clone());
        Ok(Next::Call(IoCall::child(graph)))
    }

    fn documents(
        &mut self,
        page: BacklinkPage,
    ) -> Result<Next<MetadataReferencesExecution>, MetadataApiError> {
        let caller = self.caller();
        let members: Vec<_> = (page.documents.into_iter())
            .map(|(document_id, postings)| {
                let check =
                    ReferenceEntriesOperation::document(caller.clone(), document_id, postings)
                        .within(self.shards.clone());
                Effect::SubOperation(boxed_suboperation(check, |result| {
                    Event::Child(ChildOutcome::new(result))
                }))
            })
            .collect();
        if members.is_empty() {
            return self.listed(page.next);
        }
        self.stage = ReferencesStage::Documents(page.next);
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members,
            limit: DOCUMENT_LIMIT,
            form: GroupForm::All { deadline: None },
        })))
    }

    fn listed(
        &mut self,
        next_after: Option<Ulid>,
    ) -> Result<Next<MetadataReferencesExecution>, MetadataApiError> {
        if self.found.len() < self.limit && next_after.is_some() {
            self.passed = next_after;
            // Each predicate takes this many rows, so without one the steps stay small.
            let step = match self.request.predicate {
                Some(_) => REFERENCES_MAX_LIMIT,
                None => self.limit,
            };
            return self.backlinks((next_after, step));
        }
        if self.found.is_empty() && self.request.after.is_none() {
            return self.graph();
        }
        let more = next_after.is_some() || self.found.len() > self.limit;
        self.found.truncate(self.limit);
        let last = self.last_found().filter(|_| more);
        Ok(Next::Done(self.done(last)))
    }

    fn last_found(&self) -> Option<Ulid> {
        let entry = self.found.last()?.first()?;
        Ulid::from_string(&entry.document_id).ok()
    }

    fn done(&mut self, next_after: Option<Ulid>) -> MetadataReferencesExecution {
        MetadataReferencesExecution {
            references: std::mem::take(&mut self.found)
                .into_iter()
                .flatten()
                .collect(),
            next_after,
        }
    }
}

impl Operation for ReferencesOperation {
    type Output = MetadataReferencesExecution;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<MetadataReferencesExecution>, MetadataApiError> {
        let named = |iri: &str| oxrdf::NamedNode::new(iri).is_ok();
        if self.request.iri.trim().is_empty() || !named(&self.request.iri) {
            return Err(MetadataApiError::BadRequest);
        }
        if self
            .request
            .predicate
            .as_deref()
            .is_some_and(|iri| !named(iri))
        {
            return Err(MetadataApiError::BadRequest);
        }
        if self.request.resolve {
            return self.graph();
        }
        self.backlinks((self.request.after, self.limit))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<MetadataReferencesExecution>, MetadataApiError> {
        match std::mem::replace(&mut self.stage, ReferencesStage::Backlinks) {
            ReferencesStage::Backlinks => {
                let (page, budget) = match result.child::<(BacklinkPage, LinkBudget), _>()? {
                    Ok(read) => read,
                    // The next page goes on after the last document found, or behind the hidden
                    // ones that took the whole budget, with a new one.
                    Err(BacklinkError::BudgetExhausted) if self.passed.is_some() => {
                        let next_after = self.last_found().or(self.passed);
                        return Ok(Next::Done(self.done(next_after)));
                    }
                    Err(_) => return Err(MetadataApiError::ServiceUnavailable),
                };
                self.budget = budget;
                self.documents(page)
            }
            ReferencesStage::Documents(next_after) => {
                let IoResult::Group(GroupEvent::Finished { results }) = result else {
                    return Err(MetadataApiError::ServiceUnavailable);
                };
                for member in results {
                    let GroupResult::Done(event) = member else {
                        return Err(MetadataApiError::ServiceUnavailable);
                    };
                    let Event::Child(outcome) = *event else {
                        return Err(MetadataApiError::ServiceUnavailable);
                    };
                    let entries = outcome.take::<Vec<MetadataReferenceEntry>, MetadataApiError>();
                    let entries = entries.ok_or(MetadataApiError::ServiceUnavailable)??;
                    self.found.extend((!entries.is_empty()).then_some(entries));
                }
                self.listed(next_after)
            }
            ReferencesStage::Graph => {
                let entries = result.child::<Vec<MetadataReferenceEntry>, MetadataApiError>()??;
                self.found.push(entries);
                Ok(Next::Done(self.done(None)))
            }
        }
    }
}

/// One page of the references to an IRI over every document shard. A shard no holder answered for
/// makes it unavailable, since the page has no way to say that documents are missing.
#[derive(Debug, PartialEq)]
pub struct ListReferencesOperation {
    realm_id: RealmId,
    /// This node on the network; without one the node lists what it has itself.
    local_node: Option<NodeId>,
    limit: usize,
    calls: Option<ReferenceCalls>,
}

impl ListReferencesOperation {
    pub fn new(
        (realm_id, local_node): (RealmId, Option<NodeId>),
        request: MetadataReferencesRequest,
    ) -> Self {
        let auth_token = fanout_bearer(request.bearer_token.as_deref())
            .or_else(|| request.auth.clone().map(AuthToken::internal));
        let limit = request
            .limit
            .unwrap_or(REFERENCES_LIMIT)
            .clamp(1, REFERENCES_MAX_LIMIT);
        let calls = ReferenceCalls {
            caller: (realm_id, request.auth),
            auth_token,
            request: ReferencePageRequest {
                iri: request.iri,
                predicate: request.predicate,
                limit,
                resolve: request.resolve,
                after: request.after,
            },
        };
        Self {
            realm_id,
            local_node,
            limit,
            calls: Some(calls),
        }
    }

    /// The parts up to the document every node read to. The summary of the graph the IRI names
    /// only stands when no document references it.
    fn merged(
        pages: Vec<MetadataReferencesExecution>,
        limit: usize,
    ) -> MetadataReferencesExecution {
        let mut next_after = pages.iter().filter_map(|page| page.next_after).min();
        let end = next_after.map(|end| end.to_string());
        let mut references: Vec<_> = (pages.into_iter())
            .flat_map(|page| page.references)
            .filter(|entry| end.as_ref().is_none_or(|end| entry.document_id <= *end))
            .collect();
        if next_after.is_some() || references.iter().any(|entry| entry.predicate.is_some()) {
            references.retain(|entry| entry.predicate.is_some());
        }
        references.sort_by(|left, right| left.document_id.cmp(&right.document_id));
        let (mut kept, mut last, mut cut) = (0usize, None::<String>, false);
        references.retain(|entry| {
            if last.as_deref() != Some(entry.document_id.as_str()) {
                if kept == limit {
                    cut = true;
                    return false;
                }
                kept += 1;
                last = Some(entry.document_id.clone());
            }
            true
        });
        if cut {
            next_after = last.as_deref().and_then(|id| Ulid::from_string(id).ok());
        }
        MetadataReferencesExecution {
            references,
            next_after,
        }
    }
}

impl Operation for ListReferencesOperation {
    type Output = MetadataReferencesExecution;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<MetadataReferencesExecution>, MetadataApiError> {
        let calls = (self.calls.take())
            .ok_or_else(|| MetadataApiError::Internal("references already started".to_string()))?;
        let request = &calls.request;
        let named = |iri: &str| oxrdf::NamedNode::new(iri).is_ok();
        if !named(&request.iri) || (request.predicate.as_deref()).is_some_and(|iri| !named(iri)) {
            return Err(MetadataApiError::BadRequest);
        }
        let Some(local_node) = self.local_node else {
            let own = ReferencesOperation::new(calls.caller, calls.request, None);
            return Ok(Next::Call(IoCall::child(own)));
        };
        let scope = MetadataFanoutScope::new(None, None, false).over_shards(None);
        let node = (self.realm_id, local_node);
        let fanout = NodeFanoutOperation::new(node, scope, MetadataFanoutOperation::List, calls);
        Ok(Next::Call(IoCall::child(fanout)))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<MetadataReferencesExecution>, MetadataApiError> {
        if self.local_node.is_none() {
            let page = result.child::<MetadataReferencesExecution, MetadataApiError>()??;
            return Ok(Next::Done(page));
        }
        type Parts = FanoutParts<MetadataReferencesExecution>;
        let (parts, _) = result.child::<Parts, MetadataApiError>()??;
        let pages = parts.into_iter().map(|(_, page)| page).collect();
        Ok(Next::Done(Self::merged(pages, self.limit)))
    }
}

/// How the references are asked of each node.
#[derive(Debug, PartialEq)]
struct ReferenceCalls {
    caller: (RealmId, Option<AuthContext>),
    auth_token: Option<AuthToken>,
    request: ReferencePageRequest,
}

impl NodeCalls for ReferenceCalls {
    type Part = MetadataReferencesExecution;

    fn local(&self, ask: &NodeAsk) -> Effect {
        let (caller, request) = (self.caller.clone(), self.request.clone());
        let page = ReferencesOperation::new(caller, request, ask.shards.clone());
        Effect::SubOperation(boxed_suboperation(page, |result| {
            Event::Child(ChildOutcome::new(result))
        }))
    }

    fn remote(&self, ask: &NodeAsk, timeout: Duration) -> Effect {
        let message = MetadataTransportMessage::ListReferences {
            auth_token: self.auth_token.clone(),
            request: Box::new(self.request.clone()),
        };
        peer_request(ask, &message, timeout)
    }

    fn read(
        &self,
        node: NodeId,
        local: bool,
        event: Event,
    ) -> Result<NodePart<MetadataReferencesExecution>, MetadataReadError> {
        if local {
            return child_part::<MetadataReferencesExecution, MetadataApiError>(event);
        }
        match peer_answer(node, event)? {
            (MetadataTransportMessage::ListedReferences { result }, refused) => {
                Ok((*result?, refused))
            }
            _ => Err(MetadataReadError::Unavailable),
        }
    }
}

#[cfg(test)]
#[path = "references_tests.rs"]
mod call_tests;
