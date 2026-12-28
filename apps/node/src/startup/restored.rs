//! Keeps the ports of a restored node closed at its start until it caught up with the other nodes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::{Duration, Instant};

use aruna_api::monitoring::{Readiness, StartWait};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::node::state::hold_row;
use aruna_core::structs::identity::realm::RealmId;
use aruna_ops_data::timer::TimerMemory;
use aruna_ops_identity::shard::restore::RestoreTopicsOperation;
use aruna_ops_work::node::outbox::rotation_run::RotationRunOperation;
use aruna_ops_work::node::start_hold::{StartGap, StartHoldOperation};
use aruna_runner::driver::{DriverContext, drive};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// The wait between two tries to catch up.
const RETRY_AFTER: Duration = Duration::from_secs(5);
/// How often the log repeats what is still missing.
const REPEAT_AFTER: Duration = Duration::from_secs(180);

/// Lets `readiness` wait if a restore holds the start of this node.
pub(crate) async fn note_hold(driver_ctx: &DriverContext, readiness: &Readiness) {
    let is_held = is_held(driver_ctx).await;
    readiness.set_waiting(is_held.then_some(StartWait::Restored));
}

/// Whether a restore holds the start of this node. A mark that cannot be read counts as one.
pub(crate) async fn is_held(driver_ctx: &DriverContext) -> bool {
    let (key_space, key) = hold_row();
    let read = StorageEffect::Read {
        key_space,
        key,
        txn_id: None,
    };
    let answer = driver_ctx.storage_handle.send_storage_effect(read).await;
    !matches!(
        answer,
        Event::Storage(StorageEvent::ReadResult { value: None, .. })
    )
}

/// Returns once the node may open its ports, or once `stop` was requested.
pub(crate) async fn await_start(
    driver_ctx: &DriverContext,
    (node_id, realm_id): (NodeId, RealmId),
    readiness: &Readiness,
    stop: &CancellationToken,
) {
    if !readiness.is_waiting() {
        return;
    }
    // A try can take minutes while the other nodes do not answer, so the reason is told first.
    warn!(
        by_hand = "aruna-doctor restore --no-wait <DATABASE_DIR>",
        "This restored node opens no port until it caught up with the other nodes"
    );
    let mut told: Option<(StartGap, Instant)> = None;
    let mut memory = TimerMemory::default();
    let started_ms = aruna_clock::unix_timestamp_millis();
    loop {
        let hold = StartHoldOperation::new(node_id, realm_id, started_ms);
        let gap = tokio::select! {
            _ = stop.cancelled() => return,
            gap = drive(hold, driver_ctx) => gap,
        };
        match gap {
            Ok(None) => {
                readiness.set_waiting(None);
                info!("The restored node caught up with the other nodes and opens its ports");
                return;
            }
            Ok(Some(gap)) => {
                // Others can only begin a history with the answer of this node, and some only this
                // node begins.
                let restore = RestoreTopicsOperation::new(node_id, realm_id);
                let restored = tokio::select! {
                    _ = stop.cancelled() => return,
                    restored = drive(restore, driver_ctx) => restored,
                };
                if let Err(error) = restored {
                    warn!(error = %error, "The topics of the restored node are not ready");
                }
                // A change of this node that nobody has yet keeps its shard different, so it goes
                // out now. Its timer runs only once the ports are open.
                if matches!(gap, StartGap::Shards(_)) {
                    let serving = Some((node_id, realm_id));
                    let publish = RotationRunOperation::resumed(serving, &memory);
                    match drive(publish, driver_ctx).await {
                        Ok(plan) => memory = plan.memory,
                        Err(error) => {
                            warn!(error = %error, "Waiting changes of the restored node were not sent");
                        }
                    }
                }
                let repeats =
                    told.is_some_and(|(known, at)| known == gap && at.elapsed() < REPEAT_AFTER);
                if !repeats {
                    warn!(missing = %gap, "The restored node still waits for the other nodes");
                    told = Some((gap, Instant::now()));
                }
            }
            Err(error) => warn!(error = %error, "The restored node could not check its data"),
        }
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tokio::time::sleep(RETRY_AFTER) => {}
        }
    }
}
