//! Runs SPARQL queries, searches and subject describes over the graphs one read may see.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use aruna_core::metadata::{
    MAX_RESULT_BYTES, MetadataBatch, MetadataError, MetadataQuadOp, MetadataQueryResults,
    QUERY_MAX_ROWS, QUERY_PREFIXES,
};
use craqle::{
    Action as CraqleAction, AuthorizationError as CraqleAuthError, Authorizer as CraqleAuthorizer,
    CraqleError, CraqleErrorKind, CraqleNode, DescribeRequest, EncodedTerm, GraphId, GraphPolicy,
    GraphReplicaSnapshot, GraphSearchRequest, QueryCancellation, QueryOptions, QueryRequest,
    QueryResults, SearchHit, SearchRequest,
};
use oxrdf::Term;
use tokio::sync::Semaphore;
use tracing::{Span, warn};

use crate::GraphHandle;
use crate::convert::transient_kind;
use crate::run::{graph_ids, warn_slow_call};

// Craqle rebuilds a describe context per hit, so search enrichment overlaps
// instead of memoizing; the craqle read semaphore is the real concurrency cap.
const ENRICH_TASKS: usize = 8;

/// The graphs one read may see.
#[derive(Clone)]
pub enum ReadScope {
    /// Exactly these graphs; a query fails when one of them is missing.
    Graphs(Vec<String>),
    /// Every graph the check accepts, asked per graph while craqle evaluates, with the policy
    /// that the graph has where the read finds it.
    Visible(Arc<VisibleCheck>),
}

type VisibleCheck = dyn Fn(&str, &GraphPolicy) -> bool + Send + Sync;

/// Properties of one described subject, as predicate IRI and object term.
pub type Properties = Vec<(String, Term)>;

impl ReadScope {
    fn authorizer(&self) -> ScopeAuthorizer {
        match self {
            Self::Graphs(graphs) => ScopeAuthorizer::Graphs(graphs.iter().cloned().collect()),
            Self::Visible(visible) => ScopeAuthorizer::Visible(visible.clone()),
        }
    }
}

// Craqle's stored policy decides nothing: the caller's scope is authoritative.
enum ScopeAuthorizer {
    Graphs(HashSet<String>),
    Visible(Arc<VisibleCheck>),
}

impl CraqleAuthorizer for ScopeAuthorizer {
    fn authorize(
        &self,
        graph: &GraphId,
        policy: &GraphPolicy,
        action: CraqleAction,
    ) -> Result<(), CraqleAuthError> {
        let visible = match self {
            Self::Graphs(graphs) => graphs.contains(graph.as_str()),
            Self::Visible(visible) => visible(graph.as_str(), policy),
        };
        if matches!(action, CraqleAction::Read) && visible {
            return Ok(());
        }
        Err(CraqleAuthError::PermissionDenied {
            action,
            graph: graph.as_str().to_string(),
        })
    }
}

struct CancelOnDrop(QueryCancellation);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl GraphHandle {
    /// Evaluates one parsed SELECT or ASK query within `scope`, cancelled after `timeout`.
    pub async fn query(
        &self,
        scope: ReadScope,
        sparql: String,
        timeout: Duration,
        span: &Span,
    ) -> Result<MetadataQueryResults, MetadataError> {
        let started = std::time::Instant::now();
        let deadline = tokio::time::Instant::now() + timeout;
        let timed_out = || {
            MetadataError::TimedOut(format!(
                "metadata query timed out after {} seconds",
                timeout.as_secs()
            ))
        };
        // Queries are reads: take from the read pool so they never queue behind
        // long-running materializations holding the mutation permits.
        let permit =
            tokio::time::timeout_at(deadline, self.inner.read_permits.clone().acquire_owned())
                .await
                .map_err(|_| timed_out())?
                .ok();
        let cancellation = QueryCancellation::new();
        let _cancel_on_drop = CancelOnDrop(cancellation.clone());
        let inner = self.inner.clone();
        let blocking_span = span.clone();
        let blocking_cancellation = cancellation.clone();
        let mut blocking = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            blocking_span.in_scope(|| {
                inner.with_node(|node| evaluate_query(node, scope, &sparql, blocking_cancellation))
            })
        });
        let result = match tokio::time::timeout_at(deadline, &mut blocking).await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => Err(MetadataError::TaskJoin(error.to_string())),
            Err(_) => {
                cancellation.cancel();
                Err(timed_out())
            }
        };
        warn_slow_call("query_graphs", None, started.elapsed());
        result
    }

    /// Searches `scope` and describes each hit `keep` accepts, at most `limit` of them,
    /// in the order craqle returned them.
    pub async fn search(
        &self,
        scope: ReadScope,
        query: String,
        (limit, watermark): (usize, Option<&aruna_core::metadata::rank::SearchWatermark>),
        keep: impl Fn(&str) -> bool,
        span: &Span,
    ) -> Result<Vec<(SearchHit, Properties)>, MetadataError> {
        let started = std::time::Instant::now();
        let hits = {
            let inner = self.inner.clone();
            let task_scope = scope.clone();
            let blocking_span = span.clone();
            let _permit = self.inner.read_permits.clone().acquire_owned().await.ok();
            tokio::task::spawn_blocking(move || {
                blocking_span.in_scope(|| {
                    inner.with_node(|node| search_scope(node, &task_scope, &query, limit))
                })
            })
            .await
            .map_err(|error| MetadataError::TaskJoin(error.to_string()))?
        };
        let hits = match hits {
            Ok(hits) => hits,
            Err(error) => {
                warn_slow_call("search", None, started.elapsed());
                return Err(error);
            }
        };
        let hits = hits
            .into_iter()
            .filter(|hit| keep(&hit.graph_id))
            .take(limit)
            .collect::<Vec<_>>();
        // Keep earlier identities for replica deduplication without rereading their RDF properties.
        let eligible = |hit: &SearchHit| {
            watermark.is_none_or(|mark| mark.precedes(hit.score, &hit.graph_id, &hit.subject_iri))
        };
        let targets = hits
            .iter()
            .filter(|hit| eligible(hit))
            .map(|hit| (hit.graph_id.clone(), hit.subject_iri.clone()))
            .collect();
        let mut properties = self.describe(scope, targets, span).await.into_iter();
        warn_slow_call("search", None, started.elapsed());
        Ok(hits
            .into_iter()
            .map(|hit| {
                let description = if eligible(&hit) {
                    properties.next().unwrap_or_default()
                } else {
                    Vec::new()
                };
                (hit, description)
            })
            .collect())
    }

    /// Describes each `(graph_iri, subject_iri)` in parallel chunks. Results align with
    /// `targets` by index; a failed describe yields no properties.
    pub async fn describe(
        &self,
        scope: ReadScope,
        targets: Vec<(String, String)>,
        span: &Span,
    ) -> Vec<Properties> {
        let inner = self.inner.clone();
        let authorizer = scope.authorizer();
        let describe: Describe = Arc::new(move |graph_iri, subject_iri| {
            let describe =
                |node: &_| Ok(describe_subject(node, &authorizer, graph_iri, subject_iri));
            inner.with_node(describe).unwrap_or_default()
        });
        describe_parallel(&self.inner.read_permits, targets, describe, span).await
    }

    /// Properties of a document's root subject (its graph IRI); empty on any backend
    /// error, so a lookup never fails on a pending or raced projection.
    pub async fn describe_root(&self, graph_iri: String) -> Properties {
        let inner = self.inner.clone();
        let _permit = self.inner.read_permits.clone().acquire_owned().await.ok();
        tokio::task::spawn_blocking(move || {
            let scope = ReadScope::Graphs(vec![graph_iri.clone()]);
            let authorizer = scope.authorizer();
            let describe =
                |node: &_| Ok(describe_subject(node, &authorizer, &graph_iri, &graph_iri));
            inner.with_node(describe).unwrap_or_default()
        })
        .await
        .unwrap_or_default()
    }

    /// Every `(subject, predicate, object)` IRI reference of one graph, without orphans.
    pub async fn iri_references(
        &self,
        graph_iri: String,
    ) -> Result<Vec<(String, String, String)>, MetadataError> {
        let inner = self.inner.clone();
        let _permit = self.inner.read_permits.clone().acquire_owned().await.ok();
        tokio::task::spawn_blocking(move || {
            inner.with_node(|node| snapshot_iri_references(node, &GraphId::new(&graph_iri)))
        })
        .await
        .map_err(|error| MetadataError::TaskJoin(error.to_string()))?
    }
}

/// Describes one `(graph_iri, subject_iri)`.
type Describe = Arc<dyn Fn(&str, &str) -> Properties + Send + Sync>;

/// Runs `describe` over `targets` in contiguous chunks, one blocking task each, and
/// concatenates the chunks in order, so results never depend on completion order.
async fn describe_parallel(
    read_permits: &Arc<Semaphore>,
    targets: Vec<(String, String)>,
    describe: Describe,
    span: &Span,
) -> Vec<Properties> {
    if targets.is_empty() {
        return Vec::new();
    }
    let chunk_size = targets.len().div_ceil(ENRICH_TASKS);
    let tasks = targets
        .chunks(chunk_size)
        .map(<[(String, String)]>::to_vec)
        .map(|chunk| {
            let permits = read_permits.clone();
            let describe = describe.clone();
            let span = span.clone();
            async move {
                let chunk_len = chunk.len();
                let _permit = permits.acquire_owned().await.ok();
                tokio::task::spawn_blocking(move || {
                    span.in_scope(|| {
                        chunk
                            .iter()
                            .map(|(graph_iri, subject_iri)| describe(graph_iri, subject_iri))
                            .collect::<Vec<_>>()
                    })
                })
                .await
                .unwrap_or_else(|error| {
                    warn!(%error, "metadata search enrichment task failed");
                    vec![Vec::new(); chunk_len]
                })
            }
        })
        .collect::<Vec<_>>();
    futures_util::future::join_all(tasks)
        .await
        .into_iter()
        .flatten()
        .collect()
}

fn search_scope(
    node: &CraqleNode,
    scope: &ReadScope,
    query: &str,
    limit: usize,
) -> Result<Vec<SearchHit>, MetadataError> {
    let authorizer = scope.authorizer();
    match scope {
        ReadScope::Graphs(graphs) => node.search_graphs(
            &authorizer,
            GraphSearchRequest {
                graphs: &graph_ids(graphs),
                query,
                limit,
            },
        ),
        ReadScope::Visible(_) => node.search(&authorizer, SearchRequest { query, limit }),
    }
    .map_err(|error| MetadataError::Backend(error.to_string()))
}

// Enrichment is best-effort: a pending or raced projection must never fail the
// search, so fall back to an empty property set.
fn describe_subject(
    node: &CraqleNode,
    authorizer: &dyn CraqleAuthorizer,
    graph_iri: &str,
    subject_iri: &str,
) -> Properties {
    node.describe_subject(
        authorizer,
        DescribeRequest {
            graph: &GraphId::new(graph_iri),
            subject_id: subject_iri,
        },
    )
    .map(|properties| {
        properties
            .into_iter()
            .filter_map(|(predicate, object)| {
                let Some(Term::NamedNode(predicate)) = predicate.to_term() else {
                    return None;
                };
                Some((predicate.as_str().to_string(), object.to_term()?))
            })
            .collect()
    })
    .unwrap_or_default()
}

fn evaluate_query(
    node: &CraqleNode,
    scope: ReadScope,
    sparql: &str,
    cancellation: QueryCancellation,
) -> Result<MetadataQueryResults, MetadataError> {
    let sparql = format!("{QUERY_PREFIXES}{sparql}");
    let mut options = QueryOptions::results_only();
    options.cancellation = cancellation;
    options.limits.max_query_bytes = sparql.len();
    options.limits.max_result_rows = QUERY_MAX_ROWS;
    options.limits.max_result_bytes = MAX_RESULT_BYTES;
    let authorizer = scope.authorizer();
    let execution = match &scope {
        ReadScope::Graphs(allowed) => {
            let graphs = graph_ids(allowed);
            for graph in &graphs {
                if !node.contains_graph(graph).map_err(query_error)? {
                    return Err(MetadataError::GraphNotFound);
                }
            }
            node.query_in_graphs_with_options(&authorizer, &graphs, &sparql, &options)
        }
        ReadScope::Visible(_) => node.query_with_options(
            &authorizer,
            QueryRequest {
                sparql: &sparql,
                options: &options,
            },
        ),
    }
    .map_err(query_error)?;
    let results = match execution.results {
        QueryResults::Solutions(rows) => MetadataQueryResults::Solutions(
            rows.into_iter()
                .map(|row| row.into_iter().map(|(name, term)| (name, term.0)).collect())
                .collect(),
        ),
        QueryResults::Boolean(value) => MetadataQueryResults::Boolean(value),
        QueryResults::Graph(_) => {
            return Err(MetadataError::InvalidInput(
                "only SELECT and ASK metadata queries are supported".to_string(),
            ));
        }
    };
    let serialized =
        serde_json::to_vec(&results).map_err(|error| MetadataError::Backend(error.to_string()))?;
    if serialized.len() > MAX_RESULT_BYTES {
        return Err(MetadataError::InvalidInput(format!(
            "metadata query result exceeds the {MAX_RESULT_BYTES}-byte limit"
        )));
    }
    Ok(results)
}

// Limits and rejected queries are the caller's input, not a backend fault. Only a query out of
// time is cancelled.
fn query_error(error: CraqleError) -> MetadataError {
    match error.kind() {
        CraqleErrorKind::InvalidInput
        | CraqleErrorKind::Unsupported
        | CraqleErrorKind::QueryLimit => MetadataError::InvalidInput(error.to_string()),
        CraqleErrorKind::Cancelled => MetadataError::TimedOut(error.to_string()),
        // Such as an index that is behind: another holder or a later try may answer.
        kind if transient_kind(kind) => {
            warn!(%error, "A metadata query could not be read here");
            MetadataError::LocalUnavailable(error.to_string())
        }
        _ => MetadataError::Backend(error.to_string()),
    }
}

/// The IRI references of a graph that `batch` created, or `None` when it was there before. An
/// RO-Crate with unreachable data entities is refused, so such a graph hides nothing.
pub(crate) fn created_references(batch: &MetadataBatch) -> Option<Vec<(String, String, String)>> {
    if !batch.base_clock.0.is_empty() {
        return None;
    }
    let mut references = Vec::new();
    for op in &batch.ops {
        let MetadataQuadOp::Add {
            subject,
            predicate,
            object,
            ..
        } = op
        else {
            return None;
        };
        let [subject, predicate, object] =
            [subject, predicate, object].map(|term| EncodedTerm(term.clone()));
        references.extend(iri_reference(&subject, &predicate, &object));
    }
    Some(references)
}

fn snapshot_iri_references(
    node: &CraqleNode,
    graph: &GraphId,
) -> Result<Vec<(String, String, String)>, MetadataError> {
    let snapshot = node
        .graph_snapshot(graph)
        .map_err(|error| MetadataError::Backend(error.to_string()))?;
    let diagnostics = node.graph_diagnostics(graph);
    let diagnostics = diagnostics.map_err(|error| MetadataError::Backend(error.to_string()))?;
    Ok(visible_references(snapshot, diagnostics.orphaned_entities))
}

/// The IRI references of `snapshot` without its orphaned entities, which nobody finds.
pub(crate) fn visible_references(
    snapshot: GraphReplicaSnapshot,
    orphaned: Vec<String>,
) -> Vec<(String, String, String)> {
    let orphaned = (orphaned.into_iter())
        .map(|entity| EncodedTerm::from_subject_id(&entity))
        .collect::<HashSet<_>>();
    let visible = (snapshot.quads.iter())
        .filter(|quad| !orphaned.contains(&quad.subject) && !orphaned.contains(&quad.object));
    visible
        .filter_map(|quad| iri_reference(&quad.subject, &quad.predicate, &quad.object))
        .collect()
}

/// The reference a triple makes, if it makes one.
fn iri_reference(
    subject: &EncodedTerm,
    predicate: &EncodedTerm,
    object: &EncodedTerm,
) -> Option<(String, String, String)> {
    let subject = match subject.to_term() {
        Some(Term::NamedNode(node)) => node.as_str().to_string(),
        Some(Term::BlankNode(node)) => format!("_:{}", node.as_str()),
        _ => return None,
    };
    let predicate = predicate.to_named_node()?;
    let object = match object.to_term() {
        Some(Term::NamedNode(object)) => object.as_str().to_string(),
        // A literal `contentUrl` that names Aruna data is indexed like an IRI.
        Some(Term::Literal(literal))
            if CONTENT_URL_IRIS.contains(&predicate.as_str())
                && names_aruna_data(literal.value()) =>
        {
            literal.value().to_string()
        }
        _ => return None,
    };
    Some((subject, predicate.as_str().to_string(), object))
}

const CONTENT_URL_IRIS: [&str; 2] = [
    "http://schema.org/contentUrl",
    "https://schema.org/contentUrl",
];

fn names_aruna_data(value: &str) -> bool {
    use aruna_core::structs::storage::replication::VersionedObjectArn;
    aruna_core::structs::storage::data::link::DataLink::parse(value).is_some()
        || VersionedObjectArn::parse(value).is_ok()
        || VersionedObjectArn::parse(
            value
                .strip_prefix(aruna_core::structs::storage::replication::ARUNA_DATA_PREFIX)
                .unwrap_or_default(),
        )
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxrdf::Literal;
    use std::sync::Mutex;

    #[test]
    fn faults_stay_retryable() {
        let fault = query_error(CraqleError::Io(std::io::Error::other("disk")));
        assert!(
            matches!(fault, MetadataError::LocalUnavailable(_)),
            "{fault:?}"
        );
        let wrong = query_error(CraqleError::MultiGraphUpdateUnsupported);
        assert!(matches!(wrong, MetadataError::InvalidInput(_)), "{wrong:?}");
    }

    #[test]
    fn scope_refuses_writes() {
        let scope = ReadScope::Graphs(vec!["urn:graph".to_string()]);
        let policy = GraphPolicy {
            public: true,
            permission_paths: Vec::new(),
        };
        let graph = GraphId::new("urn:graph");
        let authorizer = scope.authorizer();
        assert!(
            authorizer
                .authorize(&graph, &policy, CraqleAction::Read)
                .is_ok()
        );
        assert!(
            authorizer
                .authorize(&graph, &policy, CraqleAction::Write)
                .is_err()
        );
        let other = GraphId::new("urn:other");
        assert!(
            authorizer
                .authorize(&other, &policy, CraqleAction::Read)
                .is_err()
        );
    }

    #[tokio::test]
    async fn enrichment_keeps_order() {
        // The gate forces the describes to complete in exactly reverse order;
        // the properties must still line up with the targets that asked for them.
        let count = ENRICH_TASKS;
        let gate = Arc::new((Mutex::new(count - 1), std::sync::Condvar::new()));
        let describe_gate = gate.clone();
        let describe: Describe = Arc::new(move |_graph_iri, subject_iri: &str| {
            let index = subject_iri
                .rsplit('/')
                .next()
                .and_then(|tail| tail.parse::<usize>().ok())
                .expect("indexed subject");
            let (turn, ready) = &*describe_gate;
            let mut turn = turn.lock().expect("gate lock");
            // Bounded so a lost wakeup fails the assertion instead of hanging.
            while *turn != index {
                let (guard, wait) = ready
                    .wait_timeout(turn, Duration::from_secs(30))
                    .expect("gate lock");
                turn = guard;
                if wait.timed_out() {
                    break;
                }
            }
            *turn = index.wrapping_sub(1);
            ready.notify_all();
            vec![(
                "urn:test:index".to_string(),
                Term::Literal(Literal::new_simple_literal(index.to_string())),
            )]
        });

        let targets = (0..count)
            .map(|index| ("urn:graph".to_string(), format!("urn:subject/{index}")))
            .collect::<Vec<_>>();
        let permits = Arc::new(tokio::sync::Semaphore::new(count));
        let properties = describe_parallel(&permits, targets, describe, &Span::none()).await;

        let expected = (0..count)
            .map(|index| {
                vec![(
                    "urn:test:index".to_string(),
                    Term::Literal(Literal::new_simple_literal(index.to_string())),
                )]
            })
            .collect::<Vec<_>>();
        assert_eq!(properties, expected);
    }
}
