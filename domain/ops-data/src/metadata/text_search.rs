//! Searches the local graphs a caller may read, realm-wide or within a candidate filter.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::metadata::graph_scope::{GraphScope, RecordCheck};
use aruna_core::metadata::rank::SearchWatermark;
use aruna_core::metadata::{
    GRAPH_FILTER_LIMIT, MetadataEffect, MetadataError, MetadataEvent, MetadataSearchHit,
};
use aruna_core::operation::Operation;
use aruna_core::placement::cover::ShardSet;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::GroupId;
use tracing::{debug_span, field};
use ulid::Ulid;

use crate::metadata::api::MetadataApiError;
use crate::metadata::api::access::{ReadAccess, ReadAccessOperation};
use crate::metadata::document_groups::DocumentGroupsOperation;
use crate::metadata::iri_index::{MetadataIriError, ReferenceLookupOperation, ReferenceMatches};
use crate::metadata::registry_cache::cache_answer;
use crate::metadata::search_cursor::{SEARCH_DEPTH, compare_hits, tie_order};
use crate::metadata::span_timing::ReadTiming;
use crate::metadata::visible_scope::{
    RECHECK_TRIES, ReadScopeOperation, RecheckScopeOperation, VisibleRecords, found_records,
    graph_records, scope_moved,
};

type Turn = Result<Next<Vec<MetadataSearchHit>>, MetadataError>;

type Matches = BTreeMap<Ulid, Vec<String>>;

fn graph_call(effect: MetadataEffect) -> IoCall {
    IoCall::Effect(Box::new(Effect::Metadata(effect)))
}

/// One batch of the documents whose postings name the reference, after `after`.
fn lookup((predicate_iri, object_iri): &(String, String), after: Option<Ulid>) -> IoCall {
    let iris = (predicate_iri.as_str(), object_iri.as_str());
    IoCall::child(ReferenceLookupOperation::new(iris, (after, SEARCH_DEPTH)))
}

fn unexpected(answer: &MetadataEvent) -> MetadataError {
    MetadataError::Backend(format!("unexpected metadata search answer: {answer:?}"))
}

#[derive(Debug, PartialEq)]
enum SearchStage {
    Stamp,
    /// The records of the graphs a filter names.
    Records,
    /// The groups with documents here, whose records the search checks.
    Groups,
    Access,
    References,
    Scope(Option<Matches>),
    Search,
    Describe,
    Recheck(Vec<MetadataSearchHit>),
}

/// One text search over the local graphs a caller may read, ordered by score and narrowed by a
/// filter. Without a graph or reference filter the rights of the caller decide per graph the
/// search touches, so it loads no list of them. A reference filter with an empty query lists each
/// matching subject in tie order. The search starts again when a document changed who may read it
/// meanwhile.
#[derive(Debug, PartialEq)]
pub struct LocalSearchOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    graph_iris: Option<Vec<String>>,
    group_id: Option<GroupId>,
    shards: Option<ShardSet>,
    query: String,
    limit: usize,
    reference: Option<(String, String)>,
    /// The readable documents of the reference batches scoped so far, and where the next starts.
    listed: (Vec<MetadataRegistryRecord>, Matches, Option<Ulid>),
    watermark: Option<SearchWatermark>,
    /// The count of applied graph writes before the search read anything.
    since: u64,
    /// The records the search reads the graphs of.
    searched: Vec<MetadataRegistryRecord>,
    tries: u32,
    stage: SearchStage,
    timing: ReadTiming,
}

impl LocalSearchOperation {
    pub fn new(
        (realm_id, auth): (RealmId, Option<AuthContext>),
        (graph_iris, group_id): (Option<Vec<String>>, Option<GroupId>),
        (query, limit): (String, usize),
        reference: Option<(String, String)>,
    ) -> Self {
        Self {
            realm_id,
            auth,
            graph_iris,
            group_id,
            shards: None,
            query,
            limit,
            reference,
            listed: (Vec::new(), Matches::new(), None),
            watermark: None,
            since: 0,
            searched: Vec::new(),
            tries: 0,
            stage: SearchStage::Stamp,
            timing: ReadTiming::default(),
        }
    }

    pub fn after(mut self, watermark: Option<SearchWatermark>) -> Self {
        self.watermark = watermark;
        self
    }

    // The read's span ends with its hit count or error, as the handle's search span did.
    fn settle(&self, turn: &Turn) {
        match turn {
            Ok(Next::Done(hits)) => {
                self.timing.note("result", "ok");
                self.timing.note("hit_count", hits.len() as u64);
                self.timing.finish(None);
            }
            Err(error) => self.timing.finish(Some(error)),
            Ok(_) => {}
        }
    }

    /// Whether the search checks each graph it touches instead of listing the graphs first.
    fn checks_graphs(&self) -> bool {
        self.reference.is_none() && self.graph_iris.is_none()
    }

    fn scope(&mut self, records: &[MetadataRegistryRecord], matches: Option<Matches>) -> Turn {
        let filter = (self.graph_iris.as_deref(), self.group_id);
        let caller = (self.realm_id, self.auth.clone());
        self.stage = SearchStage::Scope(matches);
        let scope = ReadScopeOperation::new(caller, records, filter, self.shards.as_ref());
        Ok(Next::Call(IoCall::child(scope)))
    }

    fn search(&mut self, visible: Vec<MetadataRegistryRecord>, matches: Option<Matches>) -> Turn {
        self.timing.lap("authorization_ms");
        self.timing.note("authorized_graphs", visible.len() as u64);
        if self.limit == 0 || visible.is_empty() {
            return Ok(Next::Done(Vec::new()));
        }
        self.searched = visible.clone();
        if let Some(matches) = matches.filter(|_| self.query.trim().is_empty()) {
            self.stage = SearchStage::Describe;
            return Ok(Next::Call(self.describe(&visible, &matches)));
        }
        Ok(Next::Call(self.search_scope(GraphScope::Listed(visible))))
    }

    fn checked(&mut self, access: ReadAccess) -> Turn {
        self.timing.lap("authorization_ms");
        self.timing
            .note("readable_groups", access.group_count() as u64);
        if self.limit == 0 {
            return Ok(Next::Done(Vec::new()));
        }
        let (group_id, shards) = (self.group_id, self.shards.clone());
        let check = RecordCheck::new(move |record| {
            group_id.is_none_or(|group_id| record.group_id == group_id)
                && shards
                    .as_ref()
                    .is_none_or(|shards| shards.contains(&record.placement))
                && access.shows(record)
        });
        Ok(Next::Call(self.search_scope(GraphScope::Checked(check))))
    }

    fn search_scope(&mut self, scope: GraphScope) -> IoCall {
        self.stage = SearchStage::Search;
        graph_call(MetadataEffect::SearchScope {
            scope,
            watermark: self.watermark.clone(),
            query: self.query.clone(),
            limit: self.limit,
        })
    }

    // Every listed subject scores the same, so the page is cut in tie order before describing.
    fn describe(&self, visible: &[MetadataRegistryRecord], matches: &Matches) -> IoCall {
        let mut targets = visible
            .iter()
            .flat_map(|record| {
                matches
                    .get(&record.document_id)
                    .into_iter()
                    .flatten()
                    .map(move |subject| (record, subject))
            })
            .collect::<Vec<_>>();
        targets.sort_by(|(left, left_subject), (right, right_subject)| {
            tie_order(
                (&left.graph_iri, left_subject),
                (&right.graph_iri, right_subject),
            )
        });
        targets.truncate(self.limit);
        let skipped = self.watermark.as_ref().map_or(0, |mark| {
            targets.partition_point(|(record, subject)| {
                !mark.precedes(1.0, &record.graph_iri, subject)
            })
        });
        let targets = targets
            .into_iter()
            .map(|(record, subject)| (record.clone(), subject.clone()))
            .collect();
        graph_call(MetadataEffect::DescribeHits { targets, skipped })
    }
}

impl Operation for LocalSearchOperation {
    type Output = Vec<MetadataSearchHit>;
    type Error = MetadataError;

    fn stamp(&mut self, now_ms: u64) {
        self.timing.stamp(now_ms);
    }

    fn first(&mut self) -> Turn {
        self.timing.open(debug_span!(
            "metadata.search.local",
            query_len = self.query.len() as u64,
            limit = self.limit as u64,
            graph_filter_count = self.graph_iris.as_ref().map_or(0, Vec::len) as u64,
            registry_records = field::Empty,
            authorized_graphs = field::Empty,
            readable_groups = field::Empty,
            lazy = self.checks_graphs(),
            registry_ms = field::Empty,
            authorization_ms = field::Empty,
            craqle_search_ms = field::Empty,
            elapsed_ms = field::Empty,
            result = field::Empty,
            hit_count = field::Empty,
        ));
        if (self.graph_iris.as_ref()).is_some_and(|graphs| graphs.len() > GRAPH_FILTER_LIMIT) {
            return Err(MetadataError::Backend(
                "too many graphs in the filter".to_string(),
            ));
        }
        Ok(Next::Call(graph_call(MetadataEffect::QueryCacheStamp)))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        let turn = self.step(result);
        self.settle(&turn);
        turn
    }
}

impl LocalSearchOperation {
    /// Searches only the graphs of documents in `shards`, when given.
    pub fn within(mut self, shards: Option<ShardSet>) -> Self {
        self.shards = shards;
        self
    }

    fn step(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.stage, SearchStage::Search) {
            SearchStage::Stamp => match cache_answer(result)? {
                MetadataEvent::QueryCacheEntry { stamp, .. } => {
                    self.since = stamp[1];
                    self.candidates()
                }
                other => Err(unexpected(&other)),
            },
            SearchStage::Records => {
                let records = found_records(result)?;
                self.timing.lap("registry_ms");
                self.timing.note("registry_records", records.len() as u64);
                self.scope(&records, None)
            }
            SearchStage::Groups => {
                let groups = result.child::<Vec<GroupId>, IoError>()??;
                self.timing.lap("registry_ms");
                Ok(Next::Call(self.access(groups)))
            }
            SearchStage::Access => {
                let access = result.child::<ReadAccess, MetadataApiError>()?;
                let access = access.map_err(|error| MetadataError::Backend(error.to_string()))?;
                self.checked(access)
            }
            SearchStage::References => {
                let found = result.child::<ReferenceMatches, MetadataIriError>()?;
                let (records, matches, more) = found?;
                self.listed.2 = more;
                self.timing.restart();
                self.scope(&records, Some(matches))
            }
            SearchStage::Scope(matches) => {
                let visible = result.child::<VisibleRecords, MetadataError>()??;
                match matches {
                    Some(matches) => self.scoped_batch(visible.records, matches),
                    None => self.search(visible.records, None),
                }
            }
            SearchStage::Describe => match cache_answer(result)? {
                MetadataEvent::SearchResult { hits } => self.recheck(hits),
                other => Err(unexpected(&other)),
            },
            SearchStage::Recheck(hits) => match result.child::<bool, MetadataError>()?? {
                true => Ok(Next::Done(hits)),
                false => self.moved(),
            },
            SearchStage::Search => match self.searched(result)? {
                // The graph store checked the records it asked for itself. It answers in index
                // order; the search cursor's watermark needs the score-descending order instead.
                MetadataEvent::SearchResult { mut hits } if self.checks_graphs() => {
                    hits.sort_by(compare_hits);
                    Ok(Next::Done(hits))
                }
                MetadataEvent::SearchResult { hits } => self.recheck(hits),
                MetadataEvent::ScopeMoved => self.moved(),
                other => Err(unexpected(&other)),
            },
        }
    }

    // The first read of the documents a search may cover.
    fn candidates(&mut self) -> Turn {
        if let Some(reference) = &self.reference {
            self.stage = SearchStage::References;
            return Ok(Next::Call(lookup(reference, None)));
        }
        if let Some(graph_iris) = &self.graph_iris {
            self.stage = SearchStage::Records;
            return Ok(Next::Call(graph_records(graph_iris)?));
        }
        if let Some(group_id) = self.group_id {
            return Ok(Next::Call(self.access(vec![group_id])));
        }
        self.stage = SearchStage::Groups;
        let groups = DocumentGroupsOperation::new(self.realm_id);
        Ok(Next::Call(IoCall::child(groups)))
    }

    fn access(&mut self, groups: Vec<GroupId>) -> IoCall {
        self.stage = SearchStage::Access;
        let auth = self.auth.clone();
        IoCall::child(ReadAccessOperation::for_groups(self.realm_id, auth, groups))
    }

    /// Starts again after a document of the search changed its readers.
    fn moved(&mut self) -> Turn {
        if self.tries == RECHECK_TRIES {
            return Err(scope_moved());
        }
        self.tries += 1;
        self.stage = SearchStage::Stamp;
        Ok(Next::Call(graph_call(MetadataEffect::QueryCacheStamp)))
    }

    fn recheck(&mut self, hits: Vec<MetadataSearchHit>) -> Turn {
        self.stage = SearchStage::Recheck(hits);
        let records = std::mem::take(&mut self.searched);
        let recheck = RecheckScopeOperation::new(records, self.since);
        Ok(Next::Call(IoCall::child(recheck)))
    }

    // Each reference batch is scoped before the next, so documents the caller may not read
    // never take the place of later readable ones.
    fn scoped_batch(&mut self, visible: Vec<MetadataRegistryRecord>, mut matches: Matches) -> Turn {
        let (records, subjects, more) = &mut self.listed;
        for record in visible {
            if let Some(found) = matches.remove(&record.document_id) {
                subjects.insert(record.document_id, found);
                records.push(record);
            }
        }
        if let (Some(after), Some(reference)) = (more.take(), &self.reference) {
            self.stage = SearchStage::References;
            return Ok(Next::Call(lookup(reference, Some(after))));
        }
        let (records, subjects, _) = std::mem::take(&mut self.listed);
        self.search(records, Some(subjects))
    }

    fn searched(&mut self, result: IoResult) -> Result<MetadataEvent, MetadataError> {
        self.timing.lap("craqle_search_ms");
        cache_answer(result)
    }
}

#[cfg(test)]
#[path = "text_search_tests.rs"]
mod call_tests;
