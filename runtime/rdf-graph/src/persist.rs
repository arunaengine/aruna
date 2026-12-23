//! Flushes the graph store in the node database, inside the request or on a deferred thread.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Instant;

use aruna_core::metadata::{MetadataEffect, MetadataError, MetadataRequestDurability};
use aruna_core::telemetry::{record_elapsed_ms, record_error};
use craqle::CraqleNode;
use tracing::{debug_span, field, warn};

use crate::GraphInner;

/// Writes the node database, which holds the graph store, as far to disk as the store asks for.
pub(crate) fn flush_node(
    node: &CraqleNode,
    effect_name: &'static str,
    graph_iri: Option<&str>,
) -> Result<(), MetadataError> {
    let span = debug_span!(
        "metadata.backend.flush",
        effect = effect_name,
        graph_iri = graph_iri.unwrap_or("<none>"),
        mode = ?node.graph_store_persist_mode(),
        elapsed_ms = field::Empty,
        result = field::Empty,
    );
    let started = Instant::now();
    let result = span.in_scope(|| node.persist_store().map_err(Box::new));
    record_elapsed_ms(&span, "elapsed_ms", started);
    match result {
        Ok(()) => {
            span.record("result", "ok");
            Ok(())
        }
        Err(error) => {
            record_error(&span, &error.to_string());
            Err(MetadataError::Persist(format!(
                "failed to flush the graph store: {error}"
            )))
        }
    }
}

pub(crate) fn flush_database(
    inner: &GraphInner,
    effect_name: &'static str,
    graph_iri: Option<&str>,
) -> Result<(), MetadataError> {
    inner.with_node(|node| flush_node(node, effect_name, graph_iri))
}

/// Whether the store leaves the effect to a flush; durable crate writes and deletions flush
/// themselves.
pub(crate) fn effect_needs_flush(effect: &MetadataEffect) -> bool {
    match effect {
        MetadataEffect::SetGraphPolicy { .. } | MetadataEffect::AddGraphPeer { .. } => true,
        MetadataEffect::ValidateCreateCrate { .. }
        | MetadataEffect::ValidateRoCrate { .. }
        | MetadataEffect::CreateCrate { .. }
        | MetadataEffect::ApplyRoCrate { .. }
        | MetadataEffect::DeleteGraph { .. }
        | MetadataEffect::GraphTopic { .. }
        | MetadataEffect::BindTopic { .. }
        | MetadataEffect::MintTopic { .. }
        | MetadataEffect::AddTopicPeers { .. }
        | MetadataEffect::GetGraphPolicy { .. }
        | MetadataEffect::ExportRoCrate { .. }
        | MetadataEffect::ExportRoCrateSummary { .. }
        | MetadataEffect::ExportSummaryAt { .. }
        | MetadataEffect::KeepSummary { .. }
        | MetadataEffect::DescribeTitle { .. }
        | MetadataEffect::IriReferences { .. }
        | MetadataEffect::ExportRoCratePage { .. }
        | MetadataEffect::ListGraphs
        | MetadataEffect::EnsureIndexes
        | MetadataEffect::ContainsGraph { .. }
        | MetadataEffect::ContainsDot { .. }
        | MetadataEffect::GraphSnapshot { .. }
        | MetadataEffect::ExportVersioned { .. }
        // Installed snapshots and merged batches flush themselves too.
        | MetadataEffect::InstallSnapshot { .. }
        // The run that owns staged changes commits them.
        | MetadataEffect::StageGraphs { .. }
        | MetadataEffect::ChangedGraphs { .. }
        | MetadataEffect::PlanBatch { .. }
        | MetadataEffect::MergeBatch { .. }
        // Checks of unsaved candidates and this node's caches change no graph.
        | MetadataEffect::CheckStructure { .. }
        | MetadataEffect::CheckProfile { .. }
        | MetadataEffect::CachedShapes { .. }
        | MetadataEffect::CacheShapes { .. }
        | MetadataEffect::FlushGraph
        | MetadataEffect::MergeRows { .. }
        | MetadataEffect::CacheGeneration
        | MetadataEffect::CacheRecords { .. }
        | MetadataEffect::UncacheRecord { .. }
        | MetadataEffect::CachedGroup { .. }
        | MetadataEffect::QueryCacheGet { .. }
        | MetadataEffect::QueryCachePut { .. }
        | MetadataEffect::QueryCacheStamp
        | MetadataEffect::DeletionMark { .. }
        | MetadataEffect::MarkDeletion { .. }
        | MetadataEffect::ForgetGraph { .. }
        | MetadataEffect::RegistrySnapshot
        | MetadataEffect::StoreRegistry { .. }
        | MetadataEffect::RefreshLifecycle { .. }
        | MetadataEffect::QueryScope { .. }
        | MetadataEffect::SearchScope { .. }
        | MetadataEffect::DescribeHits { .. } => false,
    }
}

pub(crate) fn effect_defers_persist(effect: &MetadataEffect) -> bool {
    match effect {
        MetadataEffect::CreateCrate { request } => {
            request.durability == MetadataRequestDurability::WalAlreadyDurable
        }
        MetadataEffect::ApplyRoCrate { request } => {
            request.durability == MetadataRequestDurability::WalAlreadyDurable
        }
        _ => false,
    }
}

pub(crate) fn schedule_deferred_persist(
    inner: Arc<GraphInner>,
    effect_name: &'static str,
    graph_iri: Option<String>,
) {
    inner
        .deferred_persist_requested
        .store(true, Ordering::Release);
    if inner.deferred_persist_running.swap(true, Ordering::AcqRel) {
        return;
    }

    let worker_inner = inner.clone();
    let worker_graph_iri = graph_iri.clone();
    let spawn_result = thread::Builder::new()
        .name("metadata-deferred-persist".to_string())
        .spawn(move || {
            loop {
                while worker_inner
                    .deferred_persist_requested
                    .swap(false, Ordering::AcqRel)
                {
                    run_deferred_flush(&worker_inner, effect_name, worker_graph_iri.as_deref());
                }

                worker_inner
                    .deferred_persist_running
                    .store(false, Ordering::Release);
                if !worker_inner
                    .deferred_persist_requested
                    .load(Ordering::Acquire)
                {
                    break;
                }
                if worker_inner
                    .deferred_persist_running
                    .swap(true, Ordering::AcqRel)
                {
                    break;
                }
            }
        });

    if let Err(error) = spawn_result {
        inner
            .deferred_persist_running
            .store(false, Ordering::Release);
        warn!(
            event = "metadata.backend.deferred_persist.spawn_failed",
            effect = effect_name,
            error = %error,
            "Failed to spawn deferred metadata persist"
        );
    }
}

fn run_deferred_flush(inner: &GraphInner, effect_name: &'static str, graph_iri: Option<&str>) {
    let span = debug_span!(
        "metadata.backend.deferred_persist",
        effect = effect_name,
        graph_iri = graph_iri.unwrap_or("<none>"),
        elapsed_ms = field::Empty,
        result = field::Empty,
    );
    let started = Instant::now();
    let result = span.in_scope(|| flush_database(inner, effect_name, graph_iri));
    record_elapsed_ms(&span, "elapsed_ms", started);
    match result {
        Ok(()) => {
            span.record("result", "ok");
        }
        Err(error) => {
            record_error(&span, &error.to_string());
            warn!(
                event = "metadata.backend.deferred_persist.failed",
                effect = effect_name,
                graph_iri = graph_iri.unwrap_or("<none>"),
                error = %error,
                "Deferred metadata persist failed"
            );
        }
    }
}
