//! Runs the metadata index sweeps on the shutdown supervisor and primes the metadata caches
//! off the boot path.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use aruna_scheduler::shutdown::Shutdown;
use tracing::warn;

use aruna_ops_data::metadata::registry_cache::WarmCachesOperation;
use aruna_ops_data::metadata::shard_sweep::{ShardSweep, ShardSweepOperation};
use aruna_ops_data::metadata::timestamp_sweep::{SWEEP_SCAN_LIMIT, TimestampSweepOperation};
use aruna_ops_data::metadata::visibility_index::{
    PassOutcome, REBUILD_INTERVAL, VisibilityPassOperation, WORK_INTERVAL,
};
use aruna_runner::driver::{DriverContext, drive};

/// Looks at the shards between two passes of the timestamp index sweep.
const SWEEP_ROUNDS: u32 = 5;

/// Pause between two looks at the shards this node holds. A shard that left keeps its registry
/// entries for one such pause at least, which is longer than any read that may still use them.
const SHARD_INTERVAL: Duration = Duration::from_secs(60);

/// Starts the index sweeps and primes the metadata caches so the first user query finds
/// them warm. Never blocks startup.
pub fn spawn_metadata_warmup(context: Arc<DriverContext>, shutdown: &Shutdown) {
    spawn_index_sweep(Arc::clone(&context), shutdown);
    spawn_visibility_index(Arc::clone(&context), shutdown);
    shutdown.spawn(async move {
        if context.graph_handle.is_none() {
            return;
        }
        if let Err(error) = drive(WarmCachesOperation::new(), &context).await {
            warn!(error = %error, "Metadata visibility cache warmup failed");
            return;
        }
        let rebuild = aruna_ops_data::metadata::iri_index::RebuildIrisOperation::new();
        if let Err(error) = drive(rebuild, &context).await {
            warn!(error = %error, "Metadata IRI reference index rebuild failed");
        }
    });
}

/// Keeps the registry to the documents of the shards this node holds, and in every few rounds
/// runs the timestamp index sweep, resuming from the previous pass so no single pass walks the
/// whole index.
fn spawn_index_sweep(context: Arc<DriverContext>, shutdown: &Shutdown) {
    let token = shutdown.token();
    shutdown.spawn(async move {
        let mut cursor = None;
        let mut shards = ShardSweep::default();
        let mut round = 0u32;
        loop {
            tokio::select! {
                _ = token.cancelled() => return,
                _ = tokio::time::sleep(SHARD_INTERVAL) => {}
            }
            if let Some(node) = context.node_and_realm() {
                match drive(ShardSweepOperation::new(node, shards.clone()), &context).await {
                    Ok(swept) => shards = swept,
                    Err(error) => warn!(error = %error, "Registry sweep of left shards failed"),
                }
            }
            round = (round + 1) % SWEEP_ROUNDS;
            if round != 0 {
                continue;
            }
            let sweep = TimestampSweepOperation::new(cursor.take(), SWEEP_SCAN_LIMIT);
            match drive(sweep, &context).await {
                Ok(pass) => cursor = pass.next_after,
                Err(error) => warn!(error = ?error, "Metadata timestamp-index sweep failed"),
            }
        }
    });
}

/// Keeps the anonymous visibility index current, one bounded pass per tick. Changed
/// visibility is picked up next cycle; until then the reader's per-record re-check keeps a
/// newly hidden record from being served.
fn spawn_visibility_index(context: Arc<DriverContext>, shutdown: &Shutdown) {
    let token = shutdown.token();
    shutdown.spawn(async move {
        while !token.is_cancelled() {
            let delay = match drive(VisibilityPassOperation::new(), &context).await {
                Ok(PassOutcome::Continue) => WORK_INTERVAL,
                Ok(PassOutcome::Idle) => REBUILD_INTERVAL,
                Err(error) => {
                    warn!(error = ?error, "Anonymous visibility index pass failed");
                    REBUILD_INTERVAL
                }
            };
            tokio::select! {
                _ = token.cancelled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
        }
    });
}
