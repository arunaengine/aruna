//! Shows the portal status while the configured portal artifact is prepared in the background.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_api::server::state::ServerState;
use aruna_config::PortalConfig;
use aruna_config::portal::{artifact_status_base, portal_dir, prepare_artifact_status};
use aruna_core::extra_roots::ExtraRoots;
use aruna_wire::info::PortalStatus;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

const RETRY_BASE: Duration = Duration::from_secs(2);
const RETRY_CAP: Duration = Duration::from_secs(300);

pub async fn initialize(config: PortalConfig, roots: ExtraRoots, state: Arc<ServerState>) {
    match config {
        PortalConfig::Disabled => {
            state.set_portal_status(PortalStatus::default()).await;
        }
        PortalConfig::Artifact {
            artifact: config, ..
        } => {
            state
                .set_portal_status(artifact_status_base(&config, false))
                .await;
            tokio::spawn(async move {
                let portal_dir = portal_dir(&config);
                let stop = state.shutdown_token();
                let mut delay = RETRY_BASE;
                loop {
                    let status = tokio::select! {
                        biased;
                        _ = stop.cancelled() => return,
                        status = prepare_artifact_status(config.clone(), &roots) => status,
                    };
                    if status.installed {
                        info!("Portal artifact cache prepared");
                        state.set_portal_dir(status, portal_dir).await;
                        return;
                    }
                    if let Some(error) = &status.last_error {
                        warn!(
                            error = %error,
                            retry_secs = delay.as_secs(),
                            "Portal artifact preparation failed"
                        );
                    }
                    state.set_portal_status(status).await;
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => return,
                        _ = tokio::time::sleep(delay) => {}
                    }
                    delay = delay.saturating_mul(2).min(RETRY_CAP);
                }
            });
        }
    }
}

#[cfg(test)]
#[path = "portal_tests.rs"]
mod tests;
