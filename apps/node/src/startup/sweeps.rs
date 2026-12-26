//! Runs the periodic S3 session expiry, credential cutoff and key recovery sweeps until shutdown.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use aruna_core::id::NodeId;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::encryption::BucketKeyRef;
use aruna_ops_data::s3::access::cutoff::{CutoffSweepConfig, CutoffSweepOperation};
use aruna_ops_data::s3::session::PURGE_BATCH;
use aruna_ops_data::s3::session::purge::PurgeSessionsOperation;
use aruna_ops_data::transfer::seal_bucket::SealBucketOperation;
use aruna_ops_data::transfer::sweeps::RecoverySweepOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::shutdown::Shutdown;
use tracing::warn;

/// How often expired S3 sessions are purged.
const SESSION_SWEEP: Duration = Duration::from_secs(60);

/// A cutoff stays in the realm's revocation set for 366 days, so hourly sweeps delete every
/// credential it ends long before then. A node offline for that whole time can miss it.
const CUTOFF_SWEEP: Duration = Duration::from_secs(60 * 60);

/// How often the node checks its vault-locked buckets for weakened recovery; role changes reach
/// it through document sync, so no local event marks them.
const RECOVERY_SWEEP: Duration = Duration::from_secs(15 * 60);

pub(crate) fn spawn_session_sweep(context: Arc<DriverContext>, shutdown: &Shutdown) {
    let token = shutdown.token();
    shutdown.spawn(async move {
        loop {
            tokio::select! {
                _ = token.cancelled() => return,
                _ = tokio::time::sleep(SESSION_SWEEP) => {}
            }
            loop {
                let purge = PurgeSessionsOperation::new(SystemTime::now());
                match drive(purge, context.as_ref()).await {
                    Ok(result) if result.scanned == PURGE_BATCH && result.removed > 0 => {
                        tokio::task::yield_now().await
                    }
                    Ok(_) => break,
                    Err(error) => {
                        warn!(error = ?error, "S3 session expiry sweep failed");
                        break;
                    }
                }
            }
        }
    });
}

/// Sweeps once per `CUTOFF_SWEEP` until shutdown; a failed sweep is retried at the next one.
pub(crate) fn spawn_cutoff_sweep(
    context: Arc<DriverContext>,
    shutdown: &Shutdown,
    realm_id: RealmId,
    node_id: NodeId,
) {
    let token = shutdown.token();
    shutdown.spawn(async move {
        loop {
            tokio::select! {
                _ = token.cancelled() => return,
                _ = tokio::time::sleep(CUTOFF_SWEEP) => {}
            }
            let now = aruna_clock::unix_timestamp_secs();
            let config = CutoffSweepConfig {
                realm_id,
                node_id,
                now,
            };
            match drive(CutoffSweepOperation::new(config), context.as_ref()).await {
                Ok(0) => {}
                Ok(revoked) => tracing::info!(revoked, "Deleted S3 credentials of cut-off owners"),
                Err(error) => warn!(error = %error, "S3 credential cutoff sweep failed"),
            }
        }
    });
}

/// Seals the copies that waited for the keys `opened` at the start, then checks the vault-locked
/// buckets right after that and at a fixed interval.
pub(crate) fn spawn_recovery_sweep(
    context: Arc<DriverContext>,
    origin: (RealmId, NodeId),
    opened: Vec<(String, BucketKeyRef)>,
    shutdown: &Shutdown,
) {
    let token = shutdown.token();
    shutdown.spawn(async move {
        tokio::select! {
            _ = token.cancelled() => return,
            _ = seal_waiting_holders(&context, origin, opened) => {}
        }
        loop {
            let now_ms = aruna_clock::unix_timestamp_millis();
            let sweep = RecoverySweepOperation::new(origin, now_ms);
            tokio::select! {
                _ = token.cancelled() => return,
                swept = drive(sweep, context.as_ref()) => {
                    if let Err(error) = swept {
                        warn!(error = %error, "Bucket recovery sweep could not list buckets");
                    }
                }
            }
            tokio::select! {
                _ = token.cancelled() => return,
                _ = tokio::time::sleep(RECOVERY_SWEEP) => {}
            }
        }
    });
}

/// Gives the holders who waited while a key was locked their copy, as an unlock by hand does.
pub(crate) async fn seal_waiting_holders(
    context: &DriverContext,
    origin: (RealmId, NodeId),
    keys: Vec<(String, BucketKeyRef)>,
) {
    for (bucket, key) in keys {
        let seal = SealBucketOperation::new(bucket.clone(), None, origin, key);
        if let Err(error) = drive(seal, context).await {
            warn!(%bucket, generation = key.generation, %error, "Holders wait for the next unlock");
        }
    }
}
