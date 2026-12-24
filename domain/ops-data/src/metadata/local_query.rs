//! Runs one SPARQL query over the local graphs a caller may read, through the query cache.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashSet;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::metadata::graph_scope::{GraphScope, RecordCheck};
use aruna_core::metadata::{
    GRAPH_FILTER_LIMIT, MetadataEffect, MetadataError, MetadataEvent, MetadataQueryResults,
    QUERY_PREFIXES,
};
use aruna_core::operation::Operation;
use aruna_core::placement::cover::ShardSet;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::GroupId;
use spargebra::{Query, SparqlParser};
use tracing::{debug_span, field};

use crate::metadata::api::MetadataApiError;
use crate::metadata::api::access::{ReadAccess, ReadAccessOperation};
use crate::metadata::api::fanout_types::pattern_contains_service;
use crate::metadata::document_groups::DocumentGroupsOperation;
use crate::metadata::entities::EntityScope;
use crate::metadata::query_cache::{LocalScopeKind, ScopeDigest, graphs_digest, local_key};
use crate::metadata::registry_cache::cache_answer;
use crate::metadata::span_timing::ReadTiming;
use crate::metadata::visible_scope::{
    RECHECK_TRIES, ReadScopeOperation, RecheckScopeOperation, VisibleRecords, found_records,
    graph_records, scope_moved,
};

/// The longest SPARQL text a metadata query may have.
pub const QUERY_MAX_BYTES: usize = 64 * 1024;

type Turn = Result<Next<MetadataQueryResults>, MetadataError>;

fn graph_call(effect: MetadataEffect) -> IoCall {
    IoCall::Effect(Box::new(Effect::Metadata(effect)))
}

fn unexpected(answer: &MetadataEvent) -> MetadataError {
    MetadataError::Backend(format!("unexpected metadata query answer: {answer:?}"))
}

/// Parses a read-only metadata query: SELECT or ASK, within the size limit, without SERVICE.
pub fn parse_metadata_query(sparql: &str) -> Result<Query, MetadataError> {
    if sparql.len() > QUERY_MAX_BYTES {
        return Err(MetadataError::InvalidInput(format!(
            "SPARQL query exceeds the {QUERY_MAX_BYTES}-byte limit"
        )));
    }
    let query = SparqlParser::new()
        .parse_query(&format!("{QUERY_PREFIXES}{sparql}"))
        .map_err(|error| MetadataError::InvalidInput(error.to_string()))?;
    let pattern = match &query {
        Query::Select { pattern, .. } | Query::Ask { pattern, .. } => pattern,
        Query::Construct { .. } | Query::Describe { .. } => {
            return Err(MetadataError::InvalidInput(
                "only SELECT and ASK metadata queries are supported".to_string(),
            ));
        }
    };
    if pattern_contains_service(pattern) {
        return Err(MetadataError::InvalidInput(
            "SERVICE is not supported in metadata queries".to_string(),
        ));
    }
    Ok(query)
}

#[derive(Debug, PartialEq)]
enum QueryStage {
    Stamp,
    /// The records of the graphs a filter names.
    Records,
    Scope,
    /// The groups with documents here, whose records the query checks.
    Groups,
    Access,
    Cached,
    Query,
    Recheck(MetadataQueryResults),
    Store(MetadataQueryResults),
}

/// One SPARQL query over the graphs a caller may read, or exactly over those of a filter. Without
/// one the caller's rights decide per graph the query touches. Callers of one scope share results
/// through the query cache. A document that changed its readers meanwhile starts the query again.
#[derive(Debug, PartialEq)]
pub struct LocalQueryOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    graph_iris: Option<Vec<String>>,
    shards: Option<ShardSet>,
    sparql: String,
    stamp: [u64; 2],
    key: [u8; 32],
    /// The graphs the query reads.
    scope: GraphScope,
    tries: u32,
    stage: QueryStage,
    entities: Option<EntityScope>,
    timing: ReadTiming,
}

impl LocalQueryOperation {
    pub fn new(
        (realm_id, auth): (RealmId, Option<AuthContext>),
        graph_iris: Option<Vec<String>>,
        sparql: String,
    ) -> Self {
        Self {
            realm_id,
            auth,
            graph_iris,
            shards: None,
            sparql,
            stamp: [0; 2],
            key: [0; 32],
            scope: GraphScope::Listed(Vec::new()),
            tries: 0,
            stage: QueryStage::Stamp,
            entities: None,
            timing: ReadTiming::default(),
        }
    }

    /// Queries only the graphs of documents in `shards`, when given.
    pub fn within(mut self, shards: Option<ShardSet>) -> Self {
        self.shards = shards;
        self
    }

    pub fn for_entities(mut self, scope: EntityScope) -> Self {
        self.entities = Some(scope);
        self
    }

    // The read's span ends with its result or error, as the handle's query span did.
    fn settle(&self, turn: &Turn) {
        match turn {
            Ok(Next::Done(results)) => {
                self.timing.results(results);
                self.timing.finish(None);
            }
            Err(error) => self.timing.finish(Some(error)),
            Ok(_) => {}
        }
    }

    /// Reads the records of the graphs a filter names, else the groups that have documents here.
    fn candidates(&mut self) -> Turn {
        let Some(graph_iris) = &self.graph_iris else {
            self.stage = QueryStage::Groups;
            let groups = DocumentGroupsOperation::new(self.realm_id);
            return Ok(Next::Call(IoCall::child(groups)));
        };
        self.stage = QueryStage::Records;
        Ok(Next::Call(graph_records(graph_iris)?))
    }

    // Callers whose authorization resolved to the same graphs share one cache entry.
    fn listed(&mut self, visible: Vec<MetadataRegistryRecord>) -> Turn {
        let graphs = (visible.iter())
            .map(|record| record.graph_iri.clone())
            .collect::<Vec<_>>();
        let asked = self.graph_iris.iter().flatten().collect::<HashSet<_>>();
        if graphs.len() != asked.len() {
            return Err(MetadataError::GraphNotFound);
        }
        self.timing.note("authorized_graphs", graphs.len() as u64);
        self.scope = GraphScope::Listed(visible);
        self.lookup(LocalScopeKind::Eager, graphs_digest(&graphs))
    }

    // Callers with the same rights share one cache entry, whose stamp ends with any change of a
    // record or a graph.
    fn checked(&mut self, access: ReadAccess) -> Turn {
        let (shards, entities) = (self.shards.clone(), self.entities.clone());
        let mut digest = ScopeDigest::default();
        digest.push(&access.digest());
        digest.push(format!("{shards:?} {entities:?}").as_bytes());
        self.scope = GraphScope::Checked(RecordCheck::new(move |record| {
            shards
                .as_ref()
                .is_none_or(|shards| shards.contains(&record.placement))
                && entities.as_ref().is_none_or(|scope| scope.allows(record))
                && access.shows(record)
        }));
        self.lookup(LocalScopeKind::Lazy, digest.finish())
    }

    fn lookup(&mut self, kind: LocalScopeKind, scope: [u8; 32]) -> Turn {
        self.key = local_key(kind, &scope, &self.sparql).bytes();
        self.stage = QueryStage::Cached;
        Ok(Next::Call(graph_call(MetadataEffect::QueryCacheGet {
            key: self.key,
        })))
    }

    fn query(&mut self) -> Turn {
        self.timing.note("cache", "miss");
        self.timing.restart();
        self.stage = QueryStage::Query;
        Ok(Next::Call(graph_call(MetadataEffect::QueryScope {
            scope: self.scope.clone(),
            sparql: self.sparql.clone(),
        })))
    }

    /// Reads the listed records again before `results` over their graphs count.
    fn recheck(&mut self, results: MetadataQueryResults) -> Turn {
        let records = match &self.scope {
            GraphScope::Listed(records) => records.clone(),
            GraphScope::Checked(_) => Vec::new(),
        };
        self.stage = QueryStage::Recheck(results);
        let recheck = RecheckScopeOperation::new(records, self.stamp[1]);
        Ok(Next::Call(IoCall::child(recheck)))
    }

    fn store(&mut self, results: MetadataQueryResults) -> Turn {
        let store = MetadataEffect::QueryCachePut {
            key: self.key,
            stamp: self.stamp,
            results: results.clone(),
            nodes_queried: 0,
        };
        self.stage = QueryStage::Store(results);
        Ok(Next::Call(graph_call(store)))
    }

    /// Starts again after a document of the query changed its readers.
    fn moved(&mut self) -> Turn {
        if self.tries == RECHECK_TRIES {
            return Err(scope_moved());
        }
        self.tries += 1;
        self.stage = QueryStage::Stamp;
        Ok(Next::Call(graph_call(MetadataEffect::QueryCacheStamp)))
    }
}

impl Operation for LocalQueryOperation {
    type Output = MetadataQueryResults;
    type Error = MetadataError;

    fn stamp(&mut self, now_ms: u64) {
        self.timing.stamp(now_ms);
    }

    // The stamp is taken before any read, so a change racing this query keeps its result out
    // of the cache.
    fn first(&mut self) -> Turn {
        let span = debug_span!(
            "metadata.query.local",
            query_len = self.sparql.len() as u64,
            graph_filter_count = self.graph_iris.as_ref().map_or(0, Vec::len) as u64,
            registry_records = field::Empty,
            authorized_graphs = field::Empty,
            registry_ms = field::Empty,
            authorization_ms = field::Empty,
            craqle_query_ms = field::Empty,
            elapsed_ms = field::Empty,
            result = field::Empty,
            row_count = field::Empty,
            triple_count = field::Empty,
            cache = field::Empty,
        );
        self.timing.open(span);
        parse_metadata_query(&self.sparql)?;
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

impl LocalQueryOperation {
    fn step(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.stage, QueryStage::Query) {
            QueryStage::Stamp => match cache_answer(result)? {
                MetadataEvent::QueryCacheEntry { stamp, .. } => {
                    self.timing.restart();
                    self.stamp = stamp;
                    self.candidates()
                }
                other => Err(unexpected(&other)),
            },
            QueryStage::Records => {
                let records = found_records(result)?;
                self.timing.lap("registry_ms");
                self.timing.note("registry_records", records.len() as u64);
                let filter = (self.graph_iris.as_deref(), None);
                let caller = (self.realm_id, self.auth.clone());
                let scope = ReadScopeOperation::new(caller, &records, filter, self.shards.as_ref());
                self.stage = QueryStage::Scope;
                Ok(Next::Call(IoCall::child(scope)))
            }
            QueryStage::Scope => {
                let mut visible = result.child::<VisibleRecords, MetadataError>()??.records;
                if let Some(scope) = &self.entities {
                    visible.retain(|record| scope.allows(record));
                }
                self.timing.lap("authorization_ms");
                self.listed(visible)
            }
            QueryStage::Groups => {
                let groups = result.child::<Vec<GroupId>, IoError>()??;
                self.timing.lap("registry_ms");
                self.stage = QueryStage::Access;
                let auth = self.auth.clone();
                let access = ReadAccessOperation::for_groups(self.realm_id, auth, groups);
                Ok(Next::Call(IoCall::child(access)))
            }
            QueryStage::Access => {
                let access = result.child::<ReadAccess, MetadataApiError>()?;
                let access = access.map_err(|error| MetadataError::Backend(error.to_string()))?;
                self.timing.lap("authorization_ms");
                self.checked(access)
            }
            QueryStage::Cached => match cache_answer(result)? {
                MetadataEvent::QueryCacheEntry {
                    entry: Some(cached),
                    ..
                } => {
                    let (results, _) = *cached;
                    self.timing.note("cache", "hit");
                    // The key of listed records names no rights, so another reader may have stored
                    // what a document got after it closed.
                    match self.scope {
                        GraphScope::Checked(_) => Ok(Next::Done(results)),
                        GraphScope::Listed(_) => self.recheck(results),
                    }
                }
                MetadataEvent::QueryCacheEntry { entry: None, .. } => self.query(),
                other => Err(unexpected(&other)),
            },
            QueryStage::Query => match (self.queried(result)?, &self.scope) {
                // The graph store checked the records it asked for itself.
                (MetadataEvent::QueryResult { results }, GraphScope::Checked(_)) => {
                    self.store(results)
                }
                (MetadataEvent::QueryResult { results }, GraphScope::Listed(_)) => {
                    self.recheck(results)
                }
                (MetadataEvent::ScopeMoved, _) => self.moved(),
                (other, _) => Err(unexpected(&other)),
            },
            QueryStage::Recheck(results) => match result.child::<bool, MetadataError>()?? {
                true => self.store(results),
                false => self.moved(),
            },
            // A refused store only leaves the result out of the cache.
            QueryStage::Store(results) => {
                if let Ok(MetadataEvent::QueryCacheStored { accepted: true }) = cache_answer(result)
                {
                    self.timing.note("cache", "stored");
                }
                Ok(Next::Done(results))
            }
        }
    }

    fn queried(&mut self, result: IoResult) -> Result<MetadataEvent, MetadataError> {
        self.timing.lap("craqle_query_ms");
        cache_answer(result)
    }
}

#[cfg(test)]
#[path = "local_query_tests.rs"]
mod call_tests;
