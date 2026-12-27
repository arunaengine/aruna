//! Keeps the ports of a restored node closed at its start until it caught up with the other nodes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::{Duration, Instant};

use aruna_api::monitoring::Readiness;
use aruna_core::id::NodeId;
use aruna_core::structs::identity::realm::RealmId;
use aruna_ops_work::node::start_hold::{StartGap, StartHoldOperation};
use aruna_runner::driver::{DriverContext, drive};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// The wait between two tries to catch up.
const RETRY_AFTER: Duration = Duration::from_secs(5);
/// How often the log repeats what is still missing.
const REPEAT_AFTER: Duration = Duration::from_secs(180);

/// Returns once the node may open its ports, or once `stop` was requested.
pub(crate) async fn await_start(
    driver_ctx: &DriverContext,
    (node_id, realm_id): (NodeId, RealmId),
    readiness: &Readiness,
    stop: &CancellationToken,
) {
    let mut told: Option<(StartGap, Instant)> = None;
    loop {
        let hold = StartHoldOperation::new(node_id, realm_id);
        let gap = tokio::select! {
            _ = stop.cancelled() => return,
            gap = drive(hold, driver_ctx) => gap,
        };
        match gap {
            Ok(None) => {
                readiness.set_waiting(false);
                if told.is_some() {
                    info!("The restored node caught up with the other nodes and opens its ports");
                }
                return;
            }
            Ok(Some(gap)) => {
                let repeats =
                    told.is_some_and(|(known, at)| known == gap && at.elapsed() < REPEAT_AFTER);
                if !repeats {
                    warn!(
                        missing = %gap,
                        by_hand = "aruna-doctor after-restore <DATABASE_DIR> open",
                        "This restored node serves nobody until it caught up with the other nodes"
                    );
                    told = Some((gap, Instant::now()));
                }
            }
            Err(error) => warn!(error = %error, "The restored node could not check its data"),
        }
        readiness.set_waiting(true);
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tokio::time::sleep(RETRY_AFTER) => {}
        }
    }
}
