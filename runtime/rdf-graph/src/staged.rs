//! Stages the graph changes of many documents in one transaction of the node database, which an
//! operation commits together with rows of its own.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Instant;

use aruna_core::handle::CommitPart;
use aruna_core::metadata::{MetadataEffect, MetadataError, MetadataEvent};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use commonstorage::{Database, Durability, WriteTransaction};
use craqle::{
    ActorId, AllowAllAuthorizer, BatchWrite, ChangeWriter, CraqleError, CraqleNode,
    CraqleRequestDurability, CrateWrite, GraphId, GraphPolicy, PolicyWrite, RoCrateVersion,
    RoCrateWrite, StagedChange,
};
use tokio::sync::OwnedSemaphorePermit;
use tracing::{debug_span, warn};

use crate::caches::{AppliedWrite, Readers, VisibilityCache};
use crate::convert::{
    batch_from_craqle, craqle_create_request, craqle_graph_policy, craqle_request_durability,
    error_from_craqle, to_craqle_batch,
};
use crate::read::{created_references, visible_references};
use crate::run::warn_slow_call;
use crate::{GraphHandle, GraphInner};

/// Staged transactions open at once. SQLite serves each from a connection of its own.
pub(crate) const STAGED_LIMIT: usize = 24;

/// A write transaction of the node database with staged graph changes, which nobody else sees.
pub struct StagedGraphs {
    pub txn: WriteTransaction,
    /// What the commit of `txn` publishes. It goes to the storage together with `txn`.
    pub part: Box<dyn CommitPart>,
    /// The answer to each change in their order. A refused one left `txn` as it was.
    pub answers: Vec<MetadataEvent>,
}

/// The graph of a failure that ends the whole set, where one is to blame, and the failure.
pub type SetFailure = (Option<String>, MetadataError);

impl GraphHandle {
    /// Stages `changes` in a new transaction, in their order, and holds the turns of their graphs
    /// until it ends. `records` are the registry rows the caller adds to the transaction: readers
    /// find them in the cache as soon as they see the changed graphs.
    pub async fn stage(
        &self,
        changes: Vec<MetadataEffect>,
        records: Vec<MetadataRegistryRecord>,
    ) -> Result<StagedGraphs, SetFailure> {
        let Some(database) = self.inner.storage.database() else {
            return Err((None, MetadataError::HandleMissing));
        };
        let permits = self.inner.staged_permits.clone();
        let permit = permits.acquire_owned().await.ok();
        let (inner, runtime) = (self.inner.clone(), tokio::runtime::Handle::current());
        let span = debug_span!("metadata.backend.stage", changes = changes.len() as u64);
        let staging = tokio::task::spawn_blocking(move || {
            let _entered = span.enter();
            let started = Instant::now();
            let mut graphs: Vec<String> = changes
                .iter()
                .filter_map(MetadataEffect::graph_iri)
                .collect();
            graphs.extend(records.iter().map(|record| record.graph_iri.clone()));
            // Readers check the graphs again from here on, long before the commit shows them.
            let mut applied = AppliedWrite::new(&inner.queries, Some(graphs));
            let mut failure = None;
            let staged = inner.with_node(|node| {
                let policies = new_policies(&changes, &records);
                let staged = stage_changes(node, &database, changes);
                // The turns are taken, so the stored policies are those the commit replaces.
                applied.set_readers(|graph_iri| readers_of(node, &policies, graph_iri));
                staged.map_err(|(graph_iri, error)| {
                    failure = graph_iri;
                    error
                })
            });
            warn_slow_call("stage_graphs", None, started.elapsed());
            let (txn, change, answers) = staged.map_err(|error| (failure, error))?;
            let part = Box::new(GraphPart {
                change,
                records: (!any_refused(&records, &answers)).then_some(records),
                deleted: deleted_graphs(&answers),
                visibility: inner.visibility.clone(),
                applied,
                inner: Arc::downgrade(&inner),
                runtime,
                permit,
            });
            Ok(StagedGraphs { txn, part, answers })
        });
        let staged = staging.await;
        staged.unwrap_or_else(|error| Err((None, MetadataError::TaskJoin(error.to_string()))))
    }

    /// Stages `changes` and hands their transaction to the storage, whose caller owns its id.
    pub(crate) async fn run_stage(
        &self,
        changes: Vec<MetadataEffect>,
        records: Vec<MetadataRegistryRecord>,
    ) -> MetadataEvent {
        let staged = match self.stage(changes, records).await {
            Ok(staged) => staged,
            Err((graph_iri, error)) => return MetadataEvent::Error { graph_iri, error },
        };
        let failed = |error| MetadataEvent::Error {
            graph_iri: None,
            error,
        };
        match self.inner.storage.attach(staged.txn, staged.part) {
            Ok(mut owner) => {
                let txn_id = owner.id();
                owner.finish();
                let answers = staged.answers;
                txn_id.map_or(failed(MetadataError::InvalidEffect), |txn_id| {
                    MetadataEvent::GraphsStaged { txn_id, answers }
                })
            }
            Err(error) => failed(error.into()),
        }
    }
}

/// Craqle's part of a commit of the storage thread, with what the caches of this node show.
struct GraphPart {
    change: StagedChange,
    /// The rows the caller commits, unless only the database can tell.
    records: Option<Vec<MetadataRegistryRecord>>,
    deleted: Vec<String>,
    visibility: Arc<VisibilityCache>,
    /// Ends the cached query results and the check of readers, however the transaction ends.
    applied: AppliedWrite,
    inner: Weak<GraphInner>,
    runtime: tokio::runtime::Handle,
    permit: Option<OwnedSemaphorePermit>,
}

impl CommitPart for GraphPart {
    fn durability(&self) -> Durability {
        self.change.durability()
    }

    fn publish(self: Box<Self>) {
        let Self {
            change,
            records,
            deleted,
            visibility,
            applied,
            inner,
            runtime,
            permit,
        } = *self;
        let published = change.publish();
        for graph_iri in deleted {
            visibility.remove_graph(&graph_iri);
            visibility.store_lifecycle_deleted(graph_iri, true);
        }
        match records {
            Some(records) => visibility.upsert_at(&records, None),
            None => visibility.forget_registry(),
        }
        drop(applied);
        // The follow-up may commit, which the storage thread must not wait for. A closed store
        // leaves it to its next start.
        runtime.spawn_blocking(move || {
            let _permit = permit;
            let Some(inner) = inner.upgrade() else {
                return;
            };
            let followed = inner.with_node(|_| {
                let followed = published.follow_up().map_err(Box::new);
                followed.map_err(|error| error_from_craqle(*error))
            });
            match followed {
                Ok(()) | Err(MetadataError::ChannelClosed) => {}
                Err(error) => {
                    warn!(%error, "The follow-up of a graph change waits for the next one")
                }
            }
        });
    }

    fn refuse(self: Box<Self>, error: &commonstorage::Error) {
        self.change.refuse(error);
    }
}

/// The policies a set gives each graph, with `None` for a deletion.
type Policies = HashMap<String, Vec<Option<GraphPolicy>>>;

fn new_policies(changes: &[MetadataEffect], records: &[MetadataRegistryRecord]) -> Policies {
    let changed = changes.iter().filter_map(|change| {
        let policy = match change {
            MetadataEffect::CreateCrate { request } => Some(request.policy.clone()),
            MetadataEffect::ApplyRoCrate { request } => Some(request.policy.clone()),
            MetadataEffect::SetGraphPolicy { policy, .. } => Some(policy.clone()),
            MetadataEffect::DeleteGraph { .. } => None,
            _ => return None,
        };
        Some((change.graph_iri()?, policy.map(craqle_graph_policy)))
    });
    let recorded = records.iter().map(|record| {
        let policy = GraphPolicy {
            public: record.public,
            permission_paths: vec![record.permission_path.clone()],
        };
        (record.graph_iri.clone(), Some(policy))
    });
    let mut policies = Policies::new();
    for (graph_iri, policy) in changed.chain(recorded) {
        policies.entry(graph_iri).or_default().push(policy);
    }
    policies
}

fn readers_of(node: &CraqleNode, policies: &Policies, graph_iri: &str) -> Readers {
    let Ok(stored) = node.graph_policy(&GraphId::new(graph_iri)) else {
        return Readers::Others;
    };
    // A graph without a stored policy may still have a registry row that lets others read it.
    if stored == GraphPolicy::default() {
        return Readers::Unknown;
    }
    let policies = policies.get(graph_iri).into_iter().flatten();
    let readers = policies.map(|policy| match policy {
        Some(policy) if policy.clone().normalized() == stored => Readers::Same,
        _ => Readers::Others,
    });
    readers.max().unwrap_or(Readers::Unknown)
}

fn deleted_graphs(answers: &[MetadataEvent]) -> Vec<String> {
    let deleted = answers.iter().filter_map(|answer| match answer {
        MetadataEvent::GraphDeleted { graph_iri } => Some(graph_iri.clone()),
        _ => None,
    });
    deleted.collect()
}

/// Whether the change of a document in `records` was refused, whose caller may leave out its row.
fn any_refused(records: &[MetadataRegistryRecord], answers: &[MetadataEvent]) -> bool {
    let mut refused = answers.iter().filter_map(|answer| match answer {
        MetadataEvent::Error { graph_iri, .. } => graph_iri.as_ref(),
        _ => None,
    });
    refused.any(|graph_iri| records.iter().any(|record| record.graph_iri == *graph_iri))
}

/// Stages every change, or fails for all of them when a part of one cannot be taken back.
fn stage_changes(
    node: &CraqleNode,
    database: &Database,
    changes: Vec<MetadataEffect>,
) -> Result<(WriteTransaction, StagedChange, Vec<MetadataEvent>), SetFailure> {
    let whole = |error: CraqleError| (None, error_from_craqle(error));
    let graphs: Option<Vec<GraphId>> = (changes.iter())
        .map(|change| {
            Some(GraphId::new(
                &change.graph_iri().filter(|_| can_stage(change))?,
            ))
        })
        .collect();
    let Some(graphs) = graphs else {
        return Err((None, MetadataError::InvalidEffect));
    };
    // All turns first, so the transaction sees what the changes before it left.
    let mut change = node.begin_change(graphs).map_err(whole)?;
    let mut txn = (database.transaction())
        .map_err(|error| (None, MetadataError::Persist(error.to_string())))?;
    let mut answers = Vec::with_capacity(changes.len());
    for effect in changes {
        let (graph_iri, written) = (effect.graph_iri(), txn.write_bytes());
        let writer = change.stage(&mut txn);
        let answer = match effect {
            MetadataEffect::IriReferences { graph_iri } => {
                staged_references(writer, &graph_iri, &answers)
            }
            effect => stage_one(writer, effect),
        };
        match answer {
            Ok(answer) => answers.push(answer),
            Err(error) => {
                let error = error_from_craqle(*error);
                // Rows of half a change stay in the transaction, so nobody may commit it.
                if txn.write_bytes() != written {
                    return Err((graph_iri, error));
                }
                answers.push(MetadataEvent::Error { graph_iri, error });
            }
        }
    }
    Ok((txn, change, answers))
}

/// Whether an effect can be part of a set: a change, or a question about what it leaves. Peers and
/// topics are changed by document sync itself.
fn can_stage(effect: &MetadataEffect) -> bool {
    match effect {
        MetadataEffect::IriReferences { .. } | MetadataEffect::ExportRoCrate { .. } => true,
        MetadataEffect::AddGraphPeer { .. } => false,
        effect => effect.mutates_graph(),
    }
}

/// The IRI references of a graph after the changes staged so far, whose answers are `answers`.
fn staged_references(
    mut writer: ChangeWriter<'_>,
    graph_iri: &str,
    answers: &[MetadataEvent],
) -> Result<MetadataEvent, Box<CraqleError>> {
    let changed = answers.iter().rev().find_map(|answer| match answer {
        MetadataEvent::CreateCrateResult {
            graph_iri: changed,
            batch,
        }
        | MetadataEvent::ApplyRoCrateResult {
            graph_iri: changed,
            batch,
        } if changed == graph_iri => Some(Some(batch)),
        MetadataEvent::GraphPolicySet { graph_iri: changed }
        | MetadataEvent::GraphDeleted { graph_iri: changed }
        | MetadataEvent::BatchMerged {
            graph_iri: changed, ..
        }
        | MetadataEvent::SnapshotInstalled {
            graph_iri: changed, ..
        } if changed == graph_iri => Some(None),
        _ => None,
    });
    // The batch that creates a graph is all of it, so nothing has to be read again.
    if let Some(references) = changed.flatten().and_then(created_references) {
        return Ok(MetadataEvent::IriReferences { references });
    }
    let graph = GraphId::new(graph_iri);
    let snapshot = writer.graph_snapshot(&graph)?;
    let orphaned = writer.graph_state(&graph)?.diagnostics.orphaned_entities;
    let references = visible_references(snapshot, orphaned);
    Ok(MetadataEvent::IriReferences { references })
}

/// Stages one change, or reads what those before it left, and answers as its own effect does.
/// Nothing is published to document sync, and the commit is as durable as the node asks.
fn stage_one(
    mut writer: ChangeWriter<'_>,
    effect: MetadataEffect,
) -> Result<MetadataEvent, Box<CraqleError>> {
    const LOCAL: CraqleRequestDurability = CraqleRequestDurability::WalAlreadyDurable;
    let auth = &AllowAllAuthorizer;
    Ok(match effect {
        MetadataEffect::CreateCrate { request } => {
            let graph_iri = request.graph_iri.clone();
            let write = CrateWrite {
                version: RoCrateVersion::default(),
                durability: craqle_request_durability(request.durability),
                actor: request.deterministic_actor.map(ActorId::from_bytes),
                request: craqle_create_request(*request),
            };
            let batch = batch_from_craqle(writer.create_crate(auth, write)?);
            MetadataEvent::CreateCrateResult { graph_iri, batch }
        }
        MetadataEffect::ApplyRoCrate { request } => {
            let graph_iri = request.graph_iri;
            let write = RoCrateWrite {
                graph: GraphId::new(&graph_iri),
                jsonld: &request.jsonld,
                policy: craqle_graph_policy(request.policy),
                durability: craqle_request_durability(request.durability),
                actor: request.deterministic_actor.map(ActorId::from_bytes),
                commit: None,
            };
            let batch = batch_from_craqle(writer.apply_rocrate(auth, write)?);
            MetadataEvent::ApplyRoCrateResult { graph_iri, batch }
        }
        MetadataEffect::SetGraphPolicy { graph_iri, policy } => {
            let write = PolicyWrite {
                graph: &GraphId::new(&graph_iri),
                policy: craqle_graph_policy(policy),
                durability: LOCAL,
            };
            writer.set_policy(auth, write)?;
            MetadataEvent::GraphPolicySet { graph_iri }
        }
        MetadataEffect::DeleteGraph { graph_iri } => {
            writer.delete_graph(auth, &GraphId::new(&graph_iri))?;
            MetadataEvent::GraphDeleted { graph_iri }
        }
        MetadataEffect::InstallSnapshot {
            graph_iri,
            snapshot,
        } => {
            let applied = writer.install_snapshot(&snapshot)?.applied;
            MetadataEvent::SnapshotInstalled { graph_iri, applied }
        }
        MetadataEffect::MergeBatch { graph_iri, batch } => {
            let write = BatchWrite {
                batch: &to_craqle_batch(&batch)?,
                policy: None,
                durability: LOCAL,
            };
            let applied = writer.merge_batch(write)?.applied;
            MetadataEvent::BatchMerged { graph_iri, applied }
        }
        MetadataEffect::ExportRoCrate { graph_iri } => {
            let jsonld = writer.export_rocrate(auth, &GraphId::new(&graph_iri))?;
            MetadataEvent::RoCrateExportResult { graph_iri, jsonld }
        }
        _ => unreachable!("`can_stage` accepts only graph changes"),
    })
}
