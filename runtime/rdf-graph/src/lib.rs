//! Owns the craqle metadata graph store: effects, queries, searches, persistence and Profile checks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The proofs that the graph and node databases may cross threads exceed the default limit.
#![recursion_limit = "256"]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, LazyLock, PoisonError, RwLock};
use std::time::Duration;

use aruna_core::handle::StoragePort;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::GRAPH_SPACE_PREFIX;
use aruna_core::metadata::{MetadataError, MetadataGraphPolicy};
use aruna_core::profile_shapes::ProfileShaclError;
use craqle::{
    ActorId, AllowAllAuthorizer, CraqleError, CraqleIrokleOptions, CraqleNode, CraqleOptions,
    GraphId, SharedStore,
};
use tokio::sync::{OwnedMutexGuard, Semaphore};

use crate::caches::AppliedWrite;
use crate::convert::{error_from_craqle, irokle_peer_id, persist_mode, policy_from_craqle};
use crate::persist::flush_database;

mod caches;
mod convert;
mod create_gate;
pub mod merge;
mod persist;
mod profiles;
pub mod read;
mod record_gate;
mod run;
mod scope_reads;
pub mod shacl;
pub mod staged;
mod summaries;

use crate::shacl::ProfileShaclEngine;

pub use aruna_core::search::MetadataSearchStorage;

/// Store calls at or above this duration are logged as slow.
const SLOW_CALL: Duration = Duration::from_millis(100);
// Unbiased per-call-kind craqle latency histograms; every backend call is
// recorded, not just the ones above the slow-call threshold.
static CRAQLE_LATENCY: LazyLock<aruna_core::telemetry::LatencyAggregator> =
    LazyLock::new(|| aruna_core::telemetry::LatencyAggregator::new("craqle"));

/// How the graph store is opened.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GraphOptions {
    pub search_storage: MetadataSearchStorage,
    /// Flush every durable write with `SyncAll` instead of buffering it.
    pub sync_all: bool,
    /// Size of the craqle mutation and read permit pools. Defaults to the
    /// host parallelism; set explicitly when cgroup limits make
    /// `available_parallelism` unrepresentative.
    pub backend_pool_size: Option<usize>,
    /// Test/maintenance fault injection. Tagged writes fail closed while an
    /// untagged crate continues through ordinary structural validation.
    pub profile_validation_disabled: bool,
}

impl GraphOptions {
    pub fn with_search_storage(mut self, search_storage: MetadataSearchStorage) -> Self {
        self.search_storage = search_storage;
        self
    }

    pub fn with_sync_all(mut self, sync_all: bool) -> Self {
        self.sync_all = sync_all;
        self
    }

    pub fn with_pool_size(mut self, backend_pool_size: usize) -> Self {
        self.backend_pool_size = Some(backend_pool_size.max(1));
        self
    }

    pub fn with_validation_disabled(mut self, disabled: bool) -> Self {
        self.profile_validation_disabled = disabled;
        self
    }
}

/// The metadata graph store of this node. Clones share one store.
#[derive(Clone)]
pub struct GraphHandle {
    inner: Arc<GraphInner>,
}

struct GraphInner {
    /// `None` once the store is closed. Every call holds it shared, so closing waits for them.
    node: RwLock<Option<CraqleNode>>,
    storage: Arc<dyn StoragePort>,
    write_permits: Arc<Semaphore>,
    read_permits: Arc<Semaphore>,
    /// One for each staged transaction, until it ends.
    staged_permits: Arc<Semaphore>,
    deferred_persist_requested: AtomicBool,
    deferred_persist_running: AtomicBool,
    profile_shacl: Option<Arc<ProfileShaclEngine>>,
    /// Shape sources of the Profile revisions this node fetched.
    profiles: crate::profiles::ProfileCache,
    /// Striped holds that serialize this node's writes to one document.
    document_holds: [Arc<tokio::sync::Mutex<()>>; DOCUMENT_HOLDS],
    /// The graph deletion states, the kept counts and the generation of the registry records.
    visibility: Arc<crate::caches::VisibilityCache>,
    /// SPARQL results by caller scope.
    queries: Arc<crate::caches::QueryCache>,
    /// Where creates wait while this node cannot keep up.
    creates: crate::create_gate::CreateGate,
}

/// Stripes of the document write holds: a prime, as the ids of documents mostly end in zeros.
const DOCUMENT_HOLDS: usize = 61;

impl std::fmt::Debug for GraphHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphHandle").finish_non_exhaustive()
    }
}

impl GraphHandle {
    /// Opens the store in the node database behind `storage`, with its search files under `path`,
    /// writing as `node_id` and syncing through `document_sync_node` when one is given.
    pub fn open(
        path: impl AsRef<Path>,
        node_id: NodeId,
        document_sync_node: Option<irokle::Irokle<irokle::DatabaseStorage>>,
        storage: impl Into<Arc<dyn StoragePort>>,
        options: GraphOptions,
    ) -> Result<Self, MetadataError> {
        let path = path.as_ref();
        let storage: Arc<dyn StoragePort> = storage.into();
        let Some(database) = storage.database() else {
            let message = "the graph store needs the database of the node";
            return Err(MetadataError::Backend(message.to_string()));
        };
        let kind = database.kind();
        // Restored nodes count their graph changes in a new series too.
        let series = (document_sync_node.as_ref()).map_or(0, |node| node.author_series());
        let actor = irokle::ActorId::from_bytes(*node_id.as_bytes()).in_series(series);
        let craqle_options = CraqleOptions::new()
            .with_actor(ActorId::from_bytes(*actor.as_bytes()))
            .with_search_storage(options.search_storage.into())
            .with_graph_store_persist_mode(persist_mode(options.sync_all));
        let craqle_options = match document_sync_node {
            Some(document_sync_node) => {
                craqle_options.with_irokle(document_sync_node, CraqleIrokleOptions::new())
            }
            None => craqle_options,
        };
        let shared = SharedStore {
            database,
            prefix: GRAPH_SPACE_PREFIX,
            search_folder: &path.join("search"),
        };
        let node = CraqleNode::open_shared(shared, craqle_options)
            .map_err(|error| MetadataError::Backend(error.to_string()))?;
        let profile_shacl = if options.profile_validation_disabled {
            None
        } else {
            Some(Arc::new(
                ProfileShaclEngine::open(&path.join("profile-validation"), kind)
                    .map_err(|error| MetadataError::Backend(error.to_string()))?,
            ))
        };
        let pool_size = options.backend_pool_size.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|cores| cores.get())
                .unwrap_or(4)
                .max(4)
        });
        Ok(Self {
            inner: Arc::new(GraphInner {
                node: RwLock::new(Some(node)),
                storage,
                write_permits: Arc::new(Semaphore::new(pool_size)),
                read_permits: Arc::new(Semaphore::new(pool_size)),
                staged_permits: Arc::new(Semaphore::new(crate::staged::STAGED_LIMIT)),
                deferred_persist_requested: AtomicBool::new(false),
                deferred_persist_running: AtomicBool::new(false),
                profile_shacl,
                profiles: crate::profiles::ProfileCache::new(),
                document_holds: std::array::from_fn(|_| Arc::default()),
                visibility: Arc::new(crate::caches::VisibilityCache::new()),
                queries: Arc::new(crate::caches::QueryCache::new()),
                creates: crate::create_gate::CreateGate::new(),
            }),
        })
    }

    /// Profile revisions this node fetched for validation since start. A second validation of
    /// the same revision must not raise it.
    pub fn profile_loads(&self) -> u64 {
        self.inner.profiles.loads()
    }

    /// Waits for the write hold of one document; the caller keeps it until it drops the guard.
    pub async fn hold_document(&self, document_id: ulid::Ulid) -> OwnedMutexGuard<()> {
        let stripe = hold_stripe(document_id);
        self.inner.document_holds[stripe].clone().lock_owned().await
    }

    /// Ends the store once its running calls returned: its threads stop and nothing it does
    /// commits any more. Later calls fail, and the database can be synced for the last time.
    pub async fn close(&self) -> Result<(), MetadataError> {
        let inner = self.inner.clone();
        let closing = tokio::task::spawn_blocking(move || {
            let mut node = inner.node.write().unwrap_or_else(PoisonError::into_inner);
            drop(node.take());
        });
        (closing.await).map_err(|error| MetadataError::TaskJoin(error.to_string()))
    }

    /// Whether `graph_iri` holds a graph.
    pub async fn contains_graph(&self, graph_iri: String) -> Result<bool, MetadataError> {
        self.blocking(move |node| {
            node.contains_graph(&GraphId::new(&graph_iri))
                .map_err(Box::new)
        })
        .await
    }

    /// Removes the local copy of one graph.
    pub async fn delete_graph(&self, graph_iri: String) -> Result<(), MetadataError> {
        let graph = graph_iri.clone();
        let applied = AppliedWrite::new(&self.inner.queries, Some(vec![graph_iri.clone()]));
        self.blocking(move |node| {
            let _applied = applied;
            node.delete_graph(&AllowAllAuthorizer, &GraphId::new(&graph))
                .map_err(Box::new)
        })
        .await
    }

    /// The IRIs of every graph in the store.
    pub async fn graphs(&self) -> Result<Vec<String>, MetadataError> {
        let graphs = self.blocking(|node| node.graphs().map_err(Box::new)).await;
        Ok(graphs?
            .iter()
            .map(|graph| graph.as_str().to_string())
            .collect())
    }

    /// The stored policy of every graph, by graph IRI.
    pub async fn graph_policies(
        &self,
    ) -> Result<BTreeMap<String, MetadataGraphPolicy>, MetadataError> {
        self.blocking(|node| {
            node.graphs()?
                .into_iter()
                .map(|graph| {
                    let policy = node.graph_policy(&graph)?;
                    Ok((graph.as_str().to_string(), policy_from_craqle(policy)))
                })
                .collect::<Result<BTreeMap<_, _>, Box<CraqleError>>>()
        })
        .await
    }

    /// Applies document sync updates that arrived from peers; returns the changed graphs.
    pub async fn reconcile(&self) -> Result<Vec<String>, MetadataError> {
        let inner = self.inner.clone();
        let applied = tokio::task::spawn_blocking(move || {
            // Which graphs a pass changes shows only at its end, and a failed one names none.
            let _write = AppliedWrite::new(&inner.queries, None);
            inner.with_node(|node| {
                let applied = node.reconcile_irokle();
                applied.map_err(|error| MetadataError::Backend(error.to_string()))
            })
        })
        .await
        .map_err(|error| MetadataError::TaskJoin(error.to_string()));
        // Peer sync invalidates summaries because their cursor may precede newly applied content. A
        // pass that failed may have changed any graph before.
        let summaries = &self.inner.queries.summaries;
        let applied = applied.flatten().inspect_err(|_| summaries.clear())?;
        let applied: Vec<String> = applied
            .iter()
            .map(|graph| graph.as_str().to_string())
            .collect();
        for graph in &applied {
            summaries.remove(graph);
        }
        Ok(applied)
    }

    /// The document sync topic of one graph, bound or derived.
    pub async fn graph_topic(&self, graph_iri: String) -> Result<irokle::TopicId, MetadataError> {
        self.blocking(move |node| {
            node.bind_or_derive_irokle_topic(&GraphId::new(&graph_iri))
                .map_err(Box::new)
        })
        .await
    }

    /// Binds one graph to its document sync topic, when the sync store knows one.
    pub async fn bind_topic(
        &self,
        graph_iri: String,
    ) -> Result<Option<irokle::TopicId>, MetadataError> {
        self.blocking(move |node| {
            node.bind_irokle_topic(&GraphId::new(&graph_iri))
                .map_err(Box::new)
        })
        .await
    }

    /// Creates the document sync topic of one graph with `members`.
    pub async fn mint_topic(
        &self,
        graph_iri: String,
        members: BTreeSet<NodeId>,
    ) -> Result<irokle::TopicId, MetadataError> {
        let members = members.into_iter().map(irokle_peer_id).collect();
        self.blocking(move |node| {
            node.mint_irokle_topic(&GraphId::new(&graph_iri), members)
                .map_err(Box::new)
        })
        .await
    }

    /// Adds `peers` to the document sync topic of one graph.
    pub async fn add_topic_peers(
        &self,
        graph_iri: String,
        peers: Vec<NodeId>,
    ) -> Result<(), MetadataError> {
        self.blocking(move |node| {
            let graph = GraphId::new(&graph_iri);
            for peer in peers {
                node.add_irokle_peer(&graph, irokle_peer_id(peer))?;
            }
            Ok(())
        })
        .await
    }

    /// Makes every pending search index update visible.
    pub async fn flush_search_updates(&self) -> Result<(), MetadataError> {
        self.blocking(|node| node.flush_search_updates().map_err(Box::new))
            .await
    }

    /// Writes the node database, which holds the store, as far to disk as the store asks for.
    pub async fn flush_persistence(&self) -> Result<(), MetadataError> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || flush_database(&inner, "flush", None))
            .await
            .map_err(|error| MetadataError::TaskJoin(error.to_string()))?
    }

    /// Builds the query indexes so the first query after boot finds them warm.
    pub async fn ensure_query_indexes(&self) -> Result<(), MetadataError> {
        self.blocking(|node| {
            node.ensure_query_indexes();
            Ok(())
        })
        .await
    }

    pub(crate) async fn run_profile_shacl<T, F>(&self, work: F) -> Result<T, ProfileShaclError>
    where
        T: Send + 'static,
        F: FnOnce(&ProfileShaclEngine) -> Result<T, ProfileShaclError> + Send + 'static,
    {
        let Some(engine) = self.inner.profile_shacl.clone() else {
            return Err(ProfileShaclError::Unavailable {
                message: "the profile evaluator is unavailable; retry or remove the Profile tag"
                    .to_string(),
            });
        };
        let _permit = self.inner.write_permits.clone().acquire_owned().await.ok();
        tokio::task::spawn_blocking(move || work(engine.as_ref()))
            .await
            .map_err(|error| ProfileShaclError::Unavailable {
                message: error.to_string(),
            })?
    }

    async fn blocking<T, F>(&self, work: F) -> Result<T, MetadataError>
    where
        T: Send + 'static,
        F: FnOnce(&CraqleNode) -> Result<T, Box<CraqleError>> + Send + 'static,
    {
        let inner = self.inner.clone();
        let work =
            move || inner.with_node(|node| work(node).map_err(|error| error_from_craqle(*error)));
        (tokio::task::spawn_blocking(work).await)
            .map_err(|error| MetadataError::TaskJoin(error.to_string()))?
    }
}

impl GraphInner {
    /// Runs `work` on the store, which stays open meanwhile, or fails once it is closed.
    fn with_node<T>(
        &self,
        work: impl FnOnce(&CraqleNode) -> Result<T, MetadataError>,
    ) -> Result<T, MetadataError> {
        let node = self.node.read().unwrap_or_else(PoisonError::into_inner);
        node.as_ref()
            .map_or(Err(MetadataError::ChannelClosed), work)
    }
}

/// The write hold of a document, from all bits of its id.
fn hold_stripe(document_id: ulid::Ulid) -> usize {
    (document_id.0 % DOCUMENT_HOLDS as u128) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::effects::StorageEffect;
    use aruna_core::errors::StorageError;
    use aruna_core::events::Event;
    use aruna_core::handle::TransactionOwner;
    use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};
    use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};
    use craqle::CraqlePersistMode;
    use std::pin::Pin;

    fn node_id(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    const CRATE: &str = r#"{"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
        {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
         "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}, "about": {"@id": "ROOT"}},
        {"@id": "ROOT", "@type": "Dataset", "name": "A", "description": "B",
         "datePublished": "2026-12-23",
         "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}}]}"#;

    /// The storage of a node that has only its database.
    #[derive(Debug)]
    pub(crate) struct Port(pub(crate) Database);

    type Answer<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

    impl StoragePort for Port {
        fn send_storage_effect<'a: 'b, 'b>(&'a self, _: StorageEffect) -> Answer<'b, Event> {
            unreachable!("the graph store sends no storage effect")
        }

        fn start_transaction<'a: 'b, 'b>(
            &'a self,
            _: bool,
        ) -> Answer<'b, Result<TransactionOwner, StorageError>> {
            unreachable!("the graph store starts no transaction")
        }

        fn database(&self) -> Option<Database> {
            Some(self.0.clone())
        }

        fn config_changes(&self) -> u64 {
            0
        }
    }

    fn port() -> Arc<dyn StoragePort> {
        Arc::new(Port(Database::memory()))
    }

    fn memory_options() -> GraphOptions {
        GraphOptions::default().with_search_storage(MetadataSearchStorage::Memory)
    }

    // Writes to documents that are created one after another do not wait for each other.
    #[test]
    fn holds_spread() {
        let handle = PlacementHandle::new(1).expect("a handle");
        let stripes = (0..1_000_u64).map(|number| {
            let bucket = BucketId::new((number % 64) as u16).expect("a bucket");
            let id =
                MetaResourceId::from_parts(1_700_000_000_000 + number * 300, handle, bucket, 0);
            hold_stripe(id.expect("an id").as_ulid())
        });
        let mut used = [0; DOCUMENT_HOLDS];
        stripes.for_each(|stripe| used[stripe] += 1);
        assert!(
            used.iter().all(|count| (1..100).contains(count)),
            "{used:?}"
        );
    }

    #[test]
    fn maps_violations() {
        let error = error_from_craqle(CraqleError::Update(craqle::UpdateError::ValidationFailed(
            vec![craqle::CrateViolation {
                code: "missing_root_data_entity",
                message: "missing root".to_string(),
                pointer: "/@graph".to_string(),
                entity_id: Some("./".to_string()),
            }],
        )));

        let MetadataError::Validation(violations) = error else {
            panic!("expected structured metadata validation error");
        };
        assert_eq!(violations[0].code, "missing_root_data_entity");
        assert_eq!(violations[0].pointer, "/@graph");
        assert_eq!(violations[0].entity_id.as_deref(), Some("./"));
    }

    #[test]
    fn maps_io_failures() {
        // Infrastructure must stay distinguishable from a rejected payload: the
        // materialization queue retries the former forever and parks the latter.
        let error = error_from_craqle(CraqleError::Io(std::io::Error::other("disk")));

        assert!(matches!(error, MetadataError::Persist(_)));
    }

    #[test]
    fn maps_rejected_merge() {
        // Only the content of a change is invalid input. A merge that fails on disk or waits for
        // an earlier change must stay apart, since a build leaves out invalid content.
        let map = |error| error_from_craqle(CraqleError::Merge(error));
        let rejected = map(craqle::MergeError::InputRejected("term".to_string()));
        assert_eq!(rejected, MetadataError::InvalidInput("term".to_string()));
        let missing = map(craqle::MergeError::MissingDependencies(Vec::new()));
        assert!(matches!(missing, MetadataError::MissingDependencies(_)));
    }

    #[test]
    fn maps_cancelled_work() {
        // Cancelled or budget-limited work clears on retry, so it must not be parked.
        let error = error_from_craqle(CraqleError::QueryCancelled);

        assert!(matches!(error, MetadataError::Persist(_)));
    }

    #[test]
    fn options_default_buffered() {
        let options = GraphOptions::default();

        assert!(!options.sync_all);
        assert_eq!(options.search_storage, MetadataSearchStorage::Disk);
    }

    // The graph was never written, so a returned summary can only come from the summary cache;
    // a cursor advance must fall through to the store.
    #[tokio::test]
    async fn summary_follows_cursor() {
        let dir = tempfile::tempdir().expect("graph dir");
        let graph = GraphHandle::open(dir.path(), node_id(1), None, port(), memory_options())
            .expect("graph opens");
        let graph_iri = "https://w3id.org/aruna/summary".to_string();
        let cursor = ulid::Ulid::from_parts(1, 1);
        let at = |cursor| aruna_core::metadata::MetadataEffect::ExportSummaryAt {
            graph_iri: graph_iri.clone(),
            cursor,
        };
        let keep = aruna_core::metadata::MetadataEffect::KeepSummary {
            graph_iri: graph_iri.clone(),
            cursor,
            jsonld: "{\"cached\":true}".to_string(),
        };
        // The read whose answer is checked and kept.
        let summaries = &graph.inner.queries.summaries;
        let number = summaries.begin(&graph_iri);
        summaries.finish(&graph_iri, number, "{\"cached\":true}");
        let kept = graph.run(keep).await;
        assert_eq!(graph.run(at(cursor)).await, kept);
        let stale = graph.run(at(ulid::Ulid::from_parts(2, 2))).await;
        assert!(!matches!(
            stale,
            aruna_core::metadata::MetadataEvent::RoCrateSummaryResult { .. }
        ));
    }

    // One node takes a part out while another writes to it, so nothing contains the part any more.
    // Its links count as little when it has a blank name.
    #[tokio::test]
    async fn orphans_reference_nothing() {
        use aruna_core::metadata::{
            MetadataBatch, MetadataDot, MetadataEffect, MetadataEvent, MetadataQuadOp,
        };

        let dir = tempfile::tempdir().expect("graph dir");
        let graph = GraphHandle::open(dir.path(), node_id(1), None, port(), memory_options())
            .expect("graph opens");
        let graph_iri = "https://w3id.org/aruna/orphans".to_string();
        let root = format!("<{graph_iri}>");
        let (actor, counter) = ([2; 32], 1);
        let add = |(subject, predicate, object): (&str, &str, &str)| MetadataQuadOp::Add {
            subject: subject.to_string(),
            predicate: format!("<{predicate}>"),
            object: object.to_string(),
            dot: MetadataDot { actor, counter },
        };
        let mut triples = vec![(root.as_str(), "http://schema.org/hasPart", "_:part")];
        for (part, link) in [
            ("_:part", "<urn:part>"),
            ("_:orphan", "<urn:blank>"),
            ("<urn:orphan>", "<urn:named>"),
        ] {
            let dataset = "<http://schema.org/Dataset>";
            triples.push((
                part,
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
                dataset,
            ));
            triples.push((part, "http://schema.org/sameAs", link));
        }
        let batch = MetadataBatch {
            graph_iri: graph_iri.clone(),
            actor,
            counter,
            base_clock: Default::default(),
            ops: triples.into_iter().map(add).collect(),
            timestamp_millis: 0,
        };
        let merged = MetadataEffect::MergeBatch {
            graph_iri: graph_iri.clone(),
            batch,
        };
        let merged = graph.run(merged).await;
        assert!(
            matches!(merged, MetadataEvent::BatchMerged { applied: true, .. }),
            "{merged:?}"
        );
        let references = graph.iri_references(graph_iri).await.expect("references");
        let links = (references.iter())
            .filter(|(_, predicate, _)| predicate.ends_with("sameAs"))
            .map(|(subject, _, link)| (subject.as_str(), link.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(links, [("_:part", "urn:part")]);
    }

    // Content that merges under an unchanged cursor shows at once, also when a reader keeps the
    // summary of the content before only after the merge.
    #[tokio::test]
    async fn merge_drops_summary() {
        use aruna_core::metadata::{
            ApplyRoCrateRequest, MetadataEffect, MetadataEvent, MetadataRequestDurability,
        };
        let dir = tempfile::tempdir().expect("graph dir");
        let graph = GraphHandle::open(dir.path(), node_id(1), None, port(), memory_options())
            .expect("graph opens");
        let graph_iri = "https://w3id.org/aruna/merged".to_string();
        let cursor = ulid::Ulid::from_parts(1, 1);
        let merge = async |name: &str| {
            let jsonld = CRATE.replace("ROOT", &graph_iri);
            let request = ApplyRoCrateRequest {
                graph_iri: graph_iri.clone(),
                jsonld: jsonld.replace("\"A\"", &format!("\"{name}\"")),
                policy: MetadataGraphPolicy {
                    public: true,
                    permission_paths: vec!["/a".to_string()],
                },
                durability: MetadataRequestDurability::WalAlreadyDurable,
                deterministic_actor: None,
            };
            let merged = graph.run(MetadataEffect::ApplyRoCrate { request }).await;
            assert!(matches!(merged, MetadataEvent::ApplyRoCrateResult { .. }));
        };
        let summary = async || {
            let graph_iri = graph_iri.clone();
            let read = MetadataEffect::ExportSummaryAt { graph_iri, cursor };
            match graph.run(read).await {
                MetadataEvent::RoCrateSummaryResult { jsonld, .. } => jsonld,
                other => panic!("the summary is read: {other:?}"),
            }
        };
        let keep = async |jsonld: String| {
            let graph_iri = graph_iri.clone();
            let keep = MetadataEffect::KeepSummary {
                graph_iri,
                cursor,
                jsonld,
            };
            graph.run(keep).await;
        };
        merge("one").await;
        keep(summary().await).await;
        merge("two").await;
        let read = summary().await;
        assert!(read.contains("\"two\""), "{read}");
        merge("three").await;
        keep(read).await;
        let read = summary().await;
        assert!(read.contains("\"three\""), "{read}");
    }

    // The write goes on after its caller left, so results cached before it must not stay valid.
    #[tokio::test]
    async fn abandoned_write_counted() {
        use aruna_core::metadata::MetadataEffect;
        let dir = tempfile::tempdir().expect("graph dir");
        let graph = GraphHandle::open(dir.path(), node_id(1), None, port(), memory_options())
            .expect("graph opens");
        let before = graph.inner.queries.stamp(0);
        let mut write = Box::pin(graph.run(MetadataEffect::DeleteGraph {
            graph_iri: "https://w3id.org/aruna/abandoned".to_string(),
        }));
        assert!(futures_util::poll!(&mut write).is_pending());
        drop(write);
        let counted = async {
            while graph.inner.queries.stamp(0) == before {
                tokio::task::yield_now().await;
            }
        };
        let counted = tokio::time::timeout(Duration::from_secs(60), counted).await;
        assert!(counted.is_ok(), "the write left the cached results valid");
    }

    #[tokio::test]
    async fn query_refusals_typed() {
        // A query over the row limit never passes, while one out of time may pass on another node.
        let dir = tempfile::tempdir().expect("graph dir");
        let graph = GraphHandle::open(dir.path(), node_id(1), None, port(), memory_options())
            .expect("graph opens");
        let query = async |sparql: String, timeout| {
            let scope = crate::read::ReadScope::Visible(Arc::new(|_, _| true));
            (graph.query(scope, sparql, timeout, &tracing::Span::none())).await
        };
        let values = (0..=100)
            .map(|value| format!("{value} "))
            .collect::<String>();
        let large =
            format!("SELECT ?a ?b WHERE {{ VALUES ?a {{ {values} }} VALUES ?b {{ {values} }} }}");
        let refused = query(large, std::time::Duration::from_secs(600)).await;
        assert!(
            matches!(refused, Err(MetadataError::InvalidInput(_))),
            "{refused:?}"
        );
        let permits = graph.inner.read_permits.clone();
        let all = u32::try_from(permits.available_permits()).expect("permits fit");
        let _held = permits.acquire_many_owned(all).await.expect("permits");
        let late = query("ASK {}".to_string(), std::time::Duration::ZERO).await;
        assert!(matches!(late, Err(MetadataError::TimedOut(_))), "{late:?}");
    }

    #[tokio::test]
    async fn flush_without_sync() {
        let dir = tempfile::tempdir().expect("graph dir");
        let graph = GraphHandle::open(dir.path(), node_id(1), None, port(), memory_options())
            .expect("graph store opens");

        assert_eq!(persist_mode_of(&graph), CraqlePersistMode::Buffer);
        graph
            .flush_persistence()
            .await
            .expect("graph persistence flushes");
    }

    fn persist_mode_of(graph: &GraphHandle) -> CraqlePersistMode {
        let mode = |node: &CraqleNode| Ok(node.graph_store_persist_mode());
        graph.inner.with_node(mode).expect("the store is open")
    }

    // The store lives in the database of the node, which one flush syncs once. A closed store
    // fails every call and leaves the database free for the next start.
    #[tokio::test]
    async fn closes_shared_database() {
        for kind in DatabaseKind::DURABLE {
            let dir = tempfile::tempdir().expect("node dir");
            for _ in 0..2 {
                let db = Database::open(*kind, dir.path(), OpenOptions::new()).expect("opens");
                let options = memory_options().with_sync_all(true);
                let port: Arc<dyn StoragePort> = Arc::new(Port(db.clone()));
                let graph =
                    GraphHandle::open(dir.path().join("craqle"), node_id(2), None, port, options)
                        .expect("graph store opens");
                assert_eq!(persist_mode_of(&graph), CraqlePersistMode::SyncAll);
                let rows = db.keyspace("node", KeyspaceOptions::default());
                let rows = rows.expect("rows open");
                // The index thread of the store syncs its own commits now and then, so the
                // quietest of a few flushes tells what one flush syncs.
                let mut syncs = Vec::new();
                for flush in ["first", "second", "third", "fourth", "fifth"] {
                    rows.insert("key", flush).expect("a row");
                    let before = db.sync_count();
                    graph.flush_persistence().await.expect("the store flushes");
                    syncs.push(db.sync_count() - before);
                }
                assert_eq!(syncs.iter().min(), Some(&1), "{syncs:?}");
                let names = db.keyspace_names().expect("names read");
                assert!(
                    names
                        .iter()
                        .all(|name| name == "node" || name.starts_with(GRAPH_SPACE_PREFIX))
                );
                assert!(!dir.path().join("craqle/store").exists());

                graph.close().await.expect("the store closes");
                assert_eq!(graph.graphs().await, Err(MetadataError::ChannelClosed));
            }
        }
    }

    // A deletion whose caller has gone still makes the cached results invalid.
    #[tokio::test]
    async fn abandoned_delete_counted() {
        let dir = tempfile::tempdir().expect("graph dir");
        let graph = GraphHandle::open(dir.path(), node_id(1), None, port(), memory_options())
            .expect("graph opens");
        let before = graph.inner.queries.stamp(0);
        {
            // The deletion waits for the store until its caller has gone.
            let _held = graph.inner.node.write().unwrap();
            let write = graph.delete_graph("https://w3id.org/aruna/abandoned".to_string());
            assert!(futures_util::FutureExt::now_or_never(write).is_none());
            assert_eq!(graph.inner.queries.stamp(0), before);
        }
        let counted = async {
            while graph.inner.queries.stamp(0) == before {
                tokio::task::yield_now().await;
            }
        };
        let counted = tokio::time::timeout(Duration::from_secs(60), counted).await;
        assert!(
            counted.is_ok(),
            "abandoned delete_graph left cached results valid"
        );
    }
}
