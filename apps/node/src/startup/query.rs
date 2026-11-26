//! Binds the loopback S3 listener of query workers and the supervisor that starts them; the
//! listener has its own stop, given only after workers, jobs and timers have drained.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_api::s3::server::S3ServerHandle;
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

#[cfg(feature = "query")]
mod bind {
    use std::path::PathBuf;
    use std::sync::Arc;

    use aruna_api::cors::CorsConfig;
    use aruna_api::s3::query_keys::QueryKeys;
    use aruna_api::s3::server::S3Server;
    use aruna_config::Config;
    use aruna_core::metrics::NodeMetrics;
    use aruna_core::query::QueryRunner;
    use aruna_core::structs::identity::auth::NodeCapabilities;
    use aruna_query::supervisor::{QuerySupervisor, SupervisorConfig};
    use aruna_runner::driver::DriverContext;
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;
    use tracing::info;

    use super::QueryListener;

    /// The binary workers re-execute: on Linux the running image itself, even if replaced on disk.
    fn worker_executable() -> std::io::Result<PathBuf> {
        if cfg!(target_os = "linux") {
            return Ok(PathBuf::from("/proc/self/exe"));
        }
        std::env::current_exe()
    }

    /// Binds `127.0.0.1:0` for workers alone and returns the runner the API uses.
    pub async fn bind(
        config: &Config,
        driver_ctx: Arc<DriverContext>,
        metrics: Arc<NodeMetrics>,
    ) -> Result<(Arc<dyn QueryRunner>, QueryListener), Box<dyn std::error::Error>> {
        let keys = QueryKeys::default();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let address = listener.local_addr()?;
        let server = S3Server::new(
            &address.to_string(),
            "localhost",
            driver_ctx,
            config.realm_id,
            config.node_id,
            aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                &config.node_state.net_secret_key,
            ),
            config.rocrate_limits.clone(),
            CorsConfig::new(Vec::new()),
            metrics,
        )
        .await?
        .with_query_keys(keys.clone(), true)?;
        let stop = CancellationToken::new();
        let (_, handle) = server.run_with_listener(listener, stop.clone())?;
        let endpoint = format!("http://{address}");
        let spill = PathBuf::from(&config.storage_path).join("query-spill");
        let executable = worker_executable()?;
        let settings = match config.node_capabilities {
            NodeCapabilities::User { .. } => SupervisorConfig::desktop(executable, endpoint, spill),
            _ => SupervisorConfig::server(executable, endpoint, spill),
        };
        info!(
            %address,
            "Query workers read through the loopback S3 listener; their memory is bounded by \
             their pool and a resident watchdog, not by a cgroup of their own"
        );
        let supervisor = QuerySupervisor::new(settings, Arc::new(keys));
        Ok((Arc::new(supervisor), QueryListener { handle, stop }))
    }
}

#[cfg(feature = "query")]
pub use bind::bind;
