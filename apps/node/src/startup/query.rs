//! Binds the loopback S3 listener of query workers and the supervisor that starts them; the
//! listener has its own stop, given only after workers, jobs and timers have drained.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_api::cors::CorsConfig;
use aruna_api::s3::query_keys::QueryKeys;
use aruna_api::s3::server::{S3Server, S3ServerHandle, S3Settings};
use aruna_config::Config;
use aruna_core::metrics::NodeMetrics;
use aruna_runner::driver::DriverContext;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// The running loopback listener and its own stop.
pub struct QueryListener {
    pub handle: S3ServerHandle,
    pub stop: CancellationToken,
}

impl QueryListener {
    /// Stops accepting and waits until every connection is released.
    pub async fn stop(self) {
        self.stop.cancel();
        self.handle.wait().await;
    }
}

/// The bound loopback socket and the worker keys, served once the driver context exists.
pub struct PendingQuery {
    listener: TcpListener,
    keys: QueryKeys,
}

/// Serves the loopback listener the supervisor's workers sign their requests to.
pub async fn serve(
    pending: PendingQuery,
    config: &Config,
    driver_ctx: Arc<DriverContext>,
    metrics: Arc<NodeMetrics>,
) -> Result<QueryListener, Box<dyn std::error::Error>> {
    let address = pending.listener.local_addr()?;
    let server = S3Server::new(
        &address.to_string(),
        "localhost",
        driver_ctx,
        S3Settings {
            realm_id: config.realm_id,
            node_id: config.node_id,
            encryption_key: aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                &config.node_state.net_secret_key,
            ),
            rocrate_limits: config.rocrate_limits.clone(),
            cors: CorsConfig::new(Vec::new()),
        },
        metrics,
    )
    .await?
    .with_query_keys(pending.keys, true)?;
    let stop = CancellationToken::new();
    let (_, handle) = server.run_with_listener(pending.listener, stop.clone())?;
    Ok(QueryListener { handle, stop })
}

#[cfg(feature = "query")]
mod bind {
    use std::path::PathBuf;
    use std::sync::Arc;

    use aruna_api::s3::query_keys::QueryKeys;
    use aruna_config::Config;
    use aruna_core::query::QueryRunner;
    use aruna_core::structs::identity::auth::NodeCapabilities;
    use aruna_query::supervisor::{QuerySupervisor, SupervisorConfig};
    use tokio::net::TcpListener;
    use tracing::info;

    use super::PendingQuery;

    /// The binary workers re-execute: on Linux the running image itself, even if replaced on disk.
    fn worker_executable() -> std::io::Result<PathBuf> {
        if cfg!(target_os = "linux") {
            return Ok(PathBuf::from("/proc/self/exe"));
        }
        std::env::current_exe()
    }

    /// Binds `127.0.0.1:0` for workers alone and returns the runner the driver context holds.
    pub async fn bind(
        config: &Config,
    ) -> Result<(Arc<dyn QueryRunner>, PendingQuery), Box<dyn std::error::Error>> {
        let keys = QueryKeys::default();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let address = listener.local_addr()?;
        let endpoint = format!("http://{address}");
        let spill = PathBuf::from(&config.storage_path).join("query-spill");
        let executable = worker_executable()?;
        let settings = match config.node_capabilities {
            NodeCapabilities::User { .. } => SupervisorConfig::desktop(executable, endpoint, spill),
            _ => SupervisorConfig::server(executable, endpoint, spill),
        };
        info!(%address, "Query workers read through the loopback S3 listener");
        let supervisor = QuerySupervisor::new(settings, Arc::new(keys.clone()));
        Ok((Arc::new(supervisor), PendingQuery { listener, keys }))
    }
}

#[cfg(feature = "query")]
pub use bind::bind;
