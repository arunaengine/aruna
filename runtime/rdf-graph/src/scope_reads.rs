//! Answers the query, search and describe effects within a read scope an operation decided.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aruna_core::metadata::graph_scope::GraphScope;
use aruna_core::metadata::rank::SearchWatermark;
use aruna_core::metadata::{
    MetadataEffect, MetadataError, MetadataEvent, MetadataQueryResults, MetadataSearchHit,
};
use aruna_core::search_enrichment::{hit_snippet, hit_title, hit_types};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::telemetry::{record_elapsed_ms, record_error};
use craqle::SearchHit;
use tracing::{Span, debug_span, field};

use crate::GraphHandle;
use crate::read::{Properties, ReadScope};
use crate::record_gate::RecordGate;

/// How long one local SPARQL query may run.
const QUERY_DEADLINE: Duration = Duration::from_secs(10);

fn search_hit(
    hit: SearchHit,
    record: &MetadataRegistryRecord,
    properties: &Properties,
    query: &str,
) -> MetadataSearchHit {
    MetadataSearchHit {
        document_id: record.document_id.to_string(),
        group_id: record.group_id.to_string(),
        document_path: record.document_path.clone(),
        title: hit_title(properties, &record.document_path, &hit.subject_iri),
        snippet: hit_snippet(properties, query),
        subject_types: hit_types(properties),
        graph_iri: hit.graph_id,
        subject_iri: hit.subject_iri,
        score: hit.score,
    }
}

fn failed(error: MetadataError) -> MetadataEvent {
    MetadataEvent::Error {
        graph_iri: None,
        error,
    }
}

/// The graphs of one read, with the records its hits are named by.
enum Seen {
    Listed(HashMap<String, MetadataRegistryRecord>),
    Checked(Arc<RecordGate>),
}

impl Seen {
    fn record(&self, graph_iri: &str) -> Option<MetadataRegistryRecord> {
        match self {
            Self::Listed(records) => records.get(graph_iri).cloned(),
            Self::Checked(gate) => gate.record(graph_iri),
        }
    }

    fn read_scope(&self) -> ReadScope {
        match self {
            Self::Listed(records) => {
                let mut graphs = records.keys().cloned().collect::<Vec<_>>();
                graphs.sort_unstable();
                ReadScope::Graphs(graphs)
            }
            Self::Checked(gate) => {
                let gate = gate.clone();
                ReadScope::Visible(Arc::new(move |graph_iri, policy| {
                    gate.admits(graph_iri, policy)
                }))
            }
        }
    }

    /// Whether the read may be answered; the operation checks the records it listed itself.
    async fn stands(&self) -> Result<bool, MetadataError> {
        let Self::Checked(gate) = self else {
            return Ok(true);
        };
        let gate = gate.clone();
        let check = tokio::task::spawn_blocking(move || gate.stands()).await;
        check.map_err(|error| MetadataError::TaskJoin(error.to_string()))?
    }
}

impl GraphHandle {
    fn seen(&self, scope: GraphScope) -> Seen {
        match scope {
            GraphScope::Listed(records) => {
                let named = |record: MetadataRegistryRecord| (record.graph_iri.clone(), record);
                Seen::Listed(records.into_iter().map(named).collect())
            }
            GraphScope::Checked(check) => {
                let storage = self.inner.storage.clone();
                let queries = self.inner.queries.clone();
                Seen::Checked(Arc::new(RecordGate::new(storage, check, queries)))
            }
        }
    }

    /// Answers a scoped read, or hands any other effect back unchanged, which is no failure.
    #[expect(
        clippy::result_large_err,
        reason = "the error hands an unhandled effect back by value"
    )]
    pub(crate) async fn run_scoped(
        &self,
        effect: MetadataEffect,
    ) -> Result<MetadataEvent, MetadataEffect> {
        let span = Span::current();
        Ok(match effect {
            MetadataEffect::QueryScope { scope, sparql } => {
                let span = debug_span!(
                    "metadata.backend.craqle.query_graphs",
                    lazy = matches!(scope, GraphScope::Checked(_)),
                    graph_count = field::Empty,
                    query_len = sparql.len() as u64,
                    elapsed_ms = field::Empty,
                    result = field::Empty,
                    row_count = field::Empty,
                    triple_count = field::Empty,
                );
                if let GraphScope::Listed(records) = &scope {
                    span.record("graph_count", records.len() as u64);
                }
                let started = Instant::now();
                let result = self.query_scope(scope, sparql, &span).await;
                record_elapsed_ms(&span, "elapsed_ms", started);
                match result {
                    Ok(Some(results)) => {
                        results.record_on(&span);
                        MetadataEvent::QueryResult { results }
                    }
                    Ok(None) => MetadataEvent::ScopeMoved,
                    Err(error) => {
                        record_error(&span, &error.to_string());
                        failed(error)
                    }
                }
            }
            MetadataEffect::SearchScope {
                scope,
                query,
                limit,
                watermark,
            } => {
                let span = debug_span!(
                    "metadata.backend.craqle.search",
                    lazy = matches!(scope, GraphScope::Checked(_)),
                    graph_count = field::Empty,
                    query_len = query.len() as u64,
                    limit = limit as u64,
                    elapsed_ms = field::Empty,
                    result = field::Empty,
                    hit_count = field::Empty,
                );
                if let GraphScope::Listed(records) = &scope {
                    span.record("graph_count", records.len() as u64);
                }
                let started = Instant::now();
                let page = (limit, watermark.as_ref());
                let result = self.search_scope(scope, query, page, &span).await;
                record_elapsed_ms(&span, "elapsed_ms", started);
                match result {
                    Ok(Some(hits)) => {
                        span.record("result", "ok");
                        span.record("hit_count", hits.len() as u64);
                        MetadataEvent::SearchResult { hits }
                    }
                    Ok(None) => MetadataEvent::ScopeMoved,
                    Err(error) => {
                        record_error(&span, &error.to_string());
                        failed(error)
                    }
                }
            }
            MetadataEffect::DescribeHits { targets, skipped } => {
                let graphs = (targets.iter())
                    .map(|(record, _)| record.graph_iri.clone())
                    .collect::<HashSet<_>>();
                let pairs = targets
                    .iter()
                    .skip(skipped)
                    .map(|(record, subject)| (record.graph_iri.clone(), subject.clone()))
                    .collect();
                let scope = ReadScope::Graphs(graphs.into_iter().collect());
                let properties = self.describe(scope, pairs, &span).await;
                let descriptions = std::iter::repeat_with(Vec::new)
                    .take(skipped)
                    .chain(properties);
                let hits = (targets.into_iter().zip(descriptions))
                    .map(|((record, subject_iri), properties)| MetadataSearchHit {
                        document_id: record.document_id.to_string(),
                        group_id: record.group_id.to_string(),
                        title: hit_title(&properties, &record.document_path, &subject_iri),
                        subject_types: hit_types(&properties),
                        document_path: record.document_path,
                        graph_iri: record.graph_iri,
                        subject_iri,
                        score: 1.0,
                        snippet: None,
                    })
                    .collect();
                MetadataEvent::SearchResult { hits }
            }
            other => return Err(other),
        })
    }

    /// The results within `scope`, or `None` when its records changed their readers meanwhile.
    async fn query_scope(
        &self,
        scope: GraphScope,
        sparql: String,
        span: &Span,
    ) -> Result<Option<MetadataQueryResults>, MetadataError> {
        let seen = self.seen(scope);
        let results = self.query(seen.read_scope(), sparql, QUERY_DEADLINE, span);
        let results = results.await?;
        Ok(seen.stands().await?.then_some(results))
    }

    /// The hits within `scope`, or `None` when its records changed their readers meanwhile.
    async fn search_scope(
        &self,
        scope: GraphScope,
        query: String,
        page: (usize, Option<&SearchWatermark>),
        span: &Span,
    ) -> Result<Option<Vec<MetadataSearchHit>>, MetadataError> {
        let seen = self.seen(scope);
        let keep = |graph_iri: &str| seen.record(graph_iri).is_some();
        let hits = self.search(seen.read_scope(), query.clone(), page, keep, span);
        let hits = (hits.await?.into_iter())
            .filter_map(|(hit, properties)| {
                let record = seen.record(&hit.graph_id)?;
                Some(search_hit(hit, &record, &properties, &query))
            })
            .collect();
        Ok(seen.stands().await?.then_some(hits))
    }
}
