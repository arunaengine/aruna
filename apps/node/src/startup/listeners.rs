//! Binds the REST, S3, SMB, NFS, portal and session listeners and reports which one exited.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_api::auth::OidcValidator;
use aruna_api::cors::CorsConfig;
use aruna_api::csp::PortalCspConfig;
use aruna_api::https::listener::{CombinedListener, HttpsHandle};
use aruna_api::s3::server::{S3Server, S3ServerHandle};
use aruna_api::server::state::ServerState;
use aruna_api::server::{Server, ServerConfig};
use aruna_core::device_wipe::DeviceWipe;
use aruna_core::listener::{HostRoute, S3ServerTimeouts};
use aruna_core::metrics::NodeMetrics;
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_nfs::{ArunaNfsBackend, ArunaNfsConfig, NfsServer, NfsServerConfig, NfsServerHandle};
use aruna_nfs::{NfsTlsConfig, Revocation};
use aruna_ops_data::device::replica::DEFAULT_CACHE_BYTES;
use aruna_ops_data::device::replica_store::store_cache_budget;
use aruna_runner::driver::DriverContext;
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::shutdown::Shutdown;
use aruna_smb::{ArunaSmbBackend, ArunaSmbConfig, SmbConfig, SmbServer, SmbServerHandle};
use aruna_vfs::{GrantRevocation, VfsHandle};
use tokio::net::TcpListener;
use tracing::{error, info, warn};

use crate::portal;
use aruna_config::settings::VfsSettings;
use aruna_config::{Config, PortalConfig, StartupMode};

pub(crate) struct ServerBindings {
    pub(crate) rest_handle: tokio::task::JoinHandle<Result<(), aruna_api::error::ServerSetupError>>,
    /// S3 and session S3 carry their own connection-completion boundary, so a
    /// forced abort can still await every child's release.
    pub(crate) s3_handle: Option<S3ServerHandle>,
    pub(crate) portal_handle: Option<tokio::task::JoinHandle<()>>,
    /// The optional session bridge listener, joined with the other ingress
    /// listeners instead of being left to its cancellation token.
    pub(crate) session_s3_handle: Option<S3ServerHandle>,
    /// The SMB and NFS file servers; each owns its connection children like S3.
    pub(crate) smb_handle: Option<SmbServerHandle>,
    pub(crate) nfs_handle: Option<NfsServerHandle>,
    /// Native HTTPS: the front, redirect and reload tasks.
    pub(crate) https_handle: Option<HttpsHandle>,
    /// The loopback listener of query workers, absent without the `query` feature.
    pub(crate) query: Option<crate::startup::query::QueryListener>,
    pub(crate) realm_id: aruna_core::structs::identity::realm::RealmId,
    pub(crate) node_id: iroh::PublicKey,
    pub(crate) is_initial_boot: bool,
    /// Present on a user node only: the owner's local wipe latch.
    pub(crate) device_wipe: Option<Arc<DeviceWipe>>,
}

/// The listener tasks started so far. `bind` registers each one here before the
/// next fallible step, so a partial bind aborts and awaits exactly the tasks it
/// started instead of leaking them into a failed startup.
#[derive(Default)]
struct StartedListeners {
    portal: Option<tokio::task::JoinHandle<()>>,
    s3: Option<S3ServerHandle>,
    session_s3: Option<S3ServerHandle>,
    smb: Option<SmbServerHandle>,
    nfs: Option<NfsServerHandle>,
    https: Option<HttpsHandle>,
    query: Option<crate::startup::query::QueryListener>,
}

impl StartedListeners {
    /// Aborts and awaits every started listener in reverse start order. The S3
    /// handles await their connection children after the abort, so a partial
    /// bind releases every accepted connection, not just the accept loop.
    async fn abort_all(&mut self) {
        if let Some(query) = self.query.take() {
            query.stop().await;
        }
        if let Some(mut handle) = self.https.take() {
            handle.abort();
            handle.wait_until_released().await;
        }
        if let Some(mut handle) = self.nfs.take() {
            handle.abort();
            handle.wait_until_released().await;
        }
        if let Some(mut handle) = self.smb.take() {
            handle.abort();
            handle.wait_until_released().await;
        }
        if let Some(handle) = self.session_s3.take() {
            handle.abort();
            handle.wait().await;
        }
        if let Some(handle) = self.s3.take() {
            handle.abort();
            handle.wait().await;
        }
        if let Some(handle) = self.portal.take() {
            handle.abort();
            let _ = handle.await;
        }
    }
}

/// Everything a wipe erases: the store root, every derived root, and every
/// filesystem backend. A backend this process cannot erase is named instead, so
/// the wipe reports an incomplete erasure rather than claiming a complete one.
fn wipe_plan(config: &Config, vfs: &VfsSettings) -> (Vec<std::path::PathBuf>, Vec<String>) {
    let (mut roots, unsupported) = backend_wipe(&config.blob_backends);
    roots.extend([
        std::path::PathBuf::from(&config.storage_path),
        std::path::PathBuf::from(&config.metadata_storage_path),
        config.sync_storage_path.clone(),
        std::path::PathBuf::from(&config.blob_root),
    ]);
    roots.extend(vfs.stage_dir.clone());
    (aruna_config::outermost_roots(&roots), unsupported)
}

/// The owner's replica cache budget from `ARUNA_DEVICE_CACHE_BYTES`, or the default.
fn device_cache_env() -> u64 {
    let Ok(value) = dotenvy::var("ARUNA_DEVICE_CACHE_BYTES") else {
        return DEFAULT_CACHE_BYTES;
    };
    value.trim().parse().unwrap_or_else(|_| {
        warn!(value = %value, "ARUNA_DEVICE_CACHE_BYTES is not a byte count; using the default");
        DEFAULT_CACHE_BYTES
    })
}

/// The import roots groups may use. A missing folder only warns, so a late NFS mount does not
/// stop the node; its `fs` backends fail until the folder is back.
fn served_roots(
    backends: &aruna_core::structs::storage::backends::NodeBackendsConfig,
) -> std::collections::BTreeMap<String, aruna_core::structs::storage::backends::ImportRoot> {
    let roots = backends.served_roots();
    for (name, root) in &roots {
        if !std::path::Path::new(&root.path).is_dir() {
            warn!(root = %name, path = %root.path, "import root folder is missing");
        }
    }
    roots
}

/// The filesystem roots a wipe has to visit, and the backends it cannot erase.
fn backend_wipe(
    backends: &aruna_core::structs::storage::backends::NodeBackendsConfig,
) -> (Vec<std::path::PathBuf>, Vec<String>) {
    let mut roots = Vec::new();
    let mut unsupported = Vec::new();
    for entry in &backends.backends {
        match entry.config.backend_type {
            aruna_core::structs::storage::blob::Backend::FileSystem => {
                roots.push(std::path::PathBuf::from(&entry.config.root));
            }
            _ => unsupported.push(entry.name.clone()),
        }
    }
    unsupported.sort();
    unsupported.dedup();
    (roots, unsupported)
}

/// Pends forever when this node serves no device plane, so the failure select
/// never fires for it.
pub(crate) async fn device_wipe_armed(wipe: Option<&Arc<DeviceWipe>>) {
    match wipe {
        Some(wipe) => wipe.wait().await,
        None => std::future::pending().await,
    }
}

/// What a second S3 listener on the session bridge needs, taken before the node
/// configuration is consumed.
struct SessionS3 {
    address: std::net::SocketAddr,
    realm_id: aruna_core::structs::identity::realm::RealmId,
    node_id: iroh::PublicKey,
    key: aruna_core::credential_encryption::CredentialEncryptionKey,
    rocrate_limits: aruna_core::structs::execution::job::input::RoCrateLimits,
}

/// Serves the node's S3 plane on the session bridge gateway too. A bind failure
/// is not fatal (only sessions lose their endpoint); the returned handle is
/// joined by the caller's ingress owner, which the token only asks to stop.
async fn bind_session_s3(
    session: Option<SessionS3>,
    s3_host: &str,
    driver_ctx: Arc<DriverContext>,
    cors: CorsConfig,
    metrics: Arc<NodeMetrics>,
    s3_timeouts: S3ServerTimeouts,
    shutdown: &Shutdown,
) -> Option<S3ServerHandle> {
    let session = session?;
    let address = session.address;
    let server = match S3Server::new(
        &address.to_string(),
        s3_host,
        driver_ctx,
        session.realm_id,
        session.node_id,
        session.key,
        session.rocrate_limits,
        cors,
        metrics,
    )
    .await
    {
        Ok(server) => server.with_timeouts(s3_timeouts),
        Err(error) => {
            warn!(address = %address, error = %error, "Session S3 endpoint unavailable");
            return None;
        }
    };
    let listener = match TcpListener::bind(address).await {
        Ok(listener) => listener,
        Err(error) => {
            warn!(address = %address, error = %error, "Session S3 endpoint could not bind");
            return None;
        }
    };
    match server.run_with_listener(listener, shutdown.token()) {
        Ok((_, handle)) => {
            info!(address = %address, "Session S3 endpoint listening");
            Some(handle)
        }
        Err(error) => {
            warn!(address = %address, error = %error, "Session S3 endpoint failed");
            None
        }
    }
}

pub(crate) async fn bind(
    config: &Config,
    vfs: &VfsSettings,
    session_s3: Option<std::net::SocketAddr>,
    driver_ctx: Arc<DriverContext>,
    jobs_runtime: Arc<JobsRuntime>,
    metrics: Arc<NodeMetrics>,
    shutdown: &Shutdown,
) -> Result<ServerBindings, Box<dyn std::error::Error>> {
    let mut started = StartedListeners::default();
    match started
        .bind_all(
            (config, vfs),
            session_s3,
            driver_ctx,
            jobs_runtime,
            metrics,
            shutdown,
        )
        .await
    {
        Ok(bindings) => Ok(bindings),
        Err(error) => {
            started.abort_all().await;
            Err(error)
        }
    }
}

impl StartedListeners {
    /// Binds every configured listener in order, registering each started task on
    /// `self` before the next fallible step.
    async fn bind_all(
        &mut self,
        (config, vfs): (&Config, &VfsSettings),
        session_s3: Option<std::net::SocketAddr>,
        driver_ctx: Arc<DriverContext>,
        jobs_runtime: Arc<JobsRuntime>,
        metrics: Arc<NodeMetrics>,
        shutdown: &Shutdown,
    ) -> Result<ServerBindings, Box<dyn std::error::Error>> {
        let started = self;
        let is_initial_node = config.is_initial_node();
        let is_initial_boot = !matches!(config.startup_mode, StartupMode::Provisioned);
        // Certificates and HTTPS sockets first: a failure here starts nothing.
        let mut https = crate::startup::https::prepare(config.https.as_ref()).await?;
        let nfs_tls = nfs_tls(vfs).await?;
        if let Some(blob) = &driver_ctx.blob_handle {
            blob.install_git(Arc::new(aruna_blob::git::GitStore::new(
                std::path::Path::new(&config.storage_path).join("git"),
                std::env::current_exe()?,
            )));
        }
        #[cfg(unix)]
        crate::backup::serve(
            std::path::Path::new(&config.storage_path),
            &driver_ctx,
            shutdown,
        );
        let s3_timeouts = config.s3_timeouts();
        // A wildcard S3 bind already answers on the gateway, so it needs no second
        // listener. Session containers still target the gateway address.
        let wildcard_s3 = config
            .s3_address
            .as_deref()
            .and_then(|address| address.parse::<std::net::SocketAddr>().ok())
            .is_some_and(|address| address.ip().is_unspecified());
        let session_s3 = session_s3
            .filter(|_| !wildcard_s3)
            .map(|address| SessionS3 {
                address,
                realm_id: config.realm_id,
                node_id: config.node_id,
                key: aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                    &config.node_state.net_secret_key,
                ),
                rocrate_limits: config.rocrate_limits.clone(),
            });
        if matches!(config.node_capabilities, NodeCapabilities::User { .. }) {
            let budget = store_cache_budget(device_cache_env());
            if let Err(error) = aruna_runner::driver::drive(budget, &driver_ctx).await {
                warn!(%error, "The device cache budget could not be stored");
            }
        }
        let device_wipe = match matches!(config.node_capabilities, NodeCapabilities::User { .. }) {
            true => {
                let (roots, unsupported) = wipe_plan(config, vfs);
                // Reject unsafe wipe roots before startup and erase only their normalized paths.
                let roots = aruna_config::validate_wipe_roots(&roots, dirs::home_dir().as_deref())?;
                Some(Arc::new(DeviceWipe::new(roots, unsupported)))
            }
            false => None,
        };
        if let Some(hosting) = config.applets.hosting.as_ref() {
            match aruna_runner::driver::drive(
                aruna_ops_identity::document_repository::GetConfigOperation::new(config.realm_id),
                &driver_ctx,
            )
            .await
            {
                Ok(realm) => {
                    if let Some(host) = hosting.provider_conflict(&realm.oidc_providers) {
                        return Err(format!(
                            "APPLETS_DOMAIN {} must use its own registered domain separate from realm OIDC provider ({host})",
                            hosting.applet_domain
                        )
                        .into());
                    }
                }
                Err(aruna_ops_identity::document_repository::GetConfigError::DocumentNotFound) => {}
                Err(error) => {
                    return Err(format!(
                        "cannot verify APPLETS_DOMAIN {} against realm OIDC providers: {error}",
                        hosting.applet_domain
                    )
                    .into());
                }
            }
        }
        #[cfg(feature = "query")]
        let query_runner = {
            let (runner, listener) =
                crate::startup::query::bind(config, driver_ctx.clone(), metrics.clone()).await?;
            started.query = Some(listener);
            runner
        };
        // One set of limits for every frontend, so another protocol or session never adds
        // to one user's allowance.
        let shared_limits = Arc::new(
            aruna_admission::RateLimits::new(
                config.rate_limits.ip_per_minute,
                config.rate_limits.ip_burst,
                config.rate_limits.principal_per_minute,
                config.rate_limits.principal_burst,
            )
            .with_vfs_limits(aruna_admission::VfsLimits {
                peer_connections: vfs.peer_connections as usize,
                principal_operations: vfs.principal_operations as usize,
                ..Default::default()
            }),
        );
        let file_driver_ctx = driver_ctx.clone();
        let mut smb_backend = None;
        let mut smb_tunnel = None;
        if vfs.smb_listen_addr.is_some() || vfs.smb_tunnel {
            let credential_key = aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                &config.node_state.net_secret_key,
            );
            let backend = Arc::new(ArunaSmbBackend::new(
                file_driver_ctx.clone(),
                ArunaSmbConfig {
                    realm_id: config.realm_id,
                    node_id: config.node_id,
                    credential_key,
                },
            ));
            let smb_server =
                SmbServer::new(backend.clone(), shared_limits.clone(), SmbConfig::default())?;
            let (tunnel, handle) = match vfs.smb_listen_addr {
                Some(address) => {
                    let listener = TcpListener::bind(address).await?;
                    if vfs.smb_tunnel {
                        let (_, tunnel, handle) =
                            smb_server.run_with_tunnel(listener, shutdown.token())?;
                        (Some(tunnel), handle)
                    } else {
                        let (_, handle) =
                            smb_server.run_with_listener(listener, shutdown.token())?;
                        (None, handle)
                    }
                }
                None => {
                    let (tunnel, handle) = smb_server.into_tunnel(shutdown.token());
                    (Some(tunnel), handle)
                }
            };
            started.smb = Some(handle);
            smb_backend = Some(backend);
            smb_tunnel = tunnel.map(|inner| {
                Arc::new(NodeSmbTunnel(inner))
                    as Arc<dyn aruna_api::routes::storage::vfs_tunnel::SmbTunnel>
            });
        }
        let mut state = ServerState::new(
            driver_ctx.clone(),
            config.realm_id,
            config.node_id,
            config.node_capabilities.clone(),
            is_initial_node,
            Some(Arc::new(OidcValidator::new()?)),
            jobs_runtime,
        )
        .await
        .with_metrics(metrics.clone())
        .with_rocrate_limits(config.rocrate_limits.clone())
        .with_applets(config.applets.clone())
        .with_assistant_proxy(config.assistant_proxy)
        .with_disabled_features(config.disabled_features.clone())
        .with_import_roots(served_roots(&config.blob_backends))
        .with_trusted_proxies(config.trusted_proxies.clone())
        .with_rate_limits(aruna_api::rate_limit::ApiRateLimits::from_shared(
            shared_limits.clone(),
        ))
        .with_shutdown_token(shutdown.token());
        if let Some(wipe) = device_wipe.clone() {
            state = state.with_device_wipe(wipe);
        }
        if let Some(tunnel) = smb_tunnel {
            state = state.with_smb_tunnel(tunnel);
        }
        #[cfg(feature = "query")]
        {
            state = state.with_query_runner(query_runner);
            // Query jobs run the node image by digest, so every attempt runs the same build.
            let image = std::env::var(QUERY_IMAGE_VARIABLE).ok();
            if image
                .as_deref()
                .is_some_and(|image| !aruna_api::server::state::pinned_image(image))
            {
                tracing::warn!("{QUERY_IMAGE_VARIABLE} names no image digest; query jobs stay off");
            }
            state = state.with_query_image(image);
        }
        let state = Arc::new(state);
        portal::initialize(config.portal.clone(), state.clone()).await;
        // Table collection needs the query workers, which the API state holds.
        #[cfg(feature = "query")]
        spawn_table_sweep(state.clone(), shutdown);
        // Table jobs commit through the catalog, which the API state holds.
        if let Some(registry) = driver_ctx.compute_handle.as_ref() {
            registry.set_finisher(Arc::new(CatalogFinisher(state.clone())));
        }

        let cors =
            CorsConfig::new(config.cors_allowed_origins.clone()).with_desktop(config.desktop_cors);
        let server_config = ServerConfig {
            http_addr: config.http_socket_addr,
            max_body_size: config.max_body_size,
            cors: cors.clone(),
        };
        let server = Server::new(state.clone(), server_config)
            .with_public_url(config.api_public_url.clone())
            .with_mcp_enabled(config.mcp_enabled);

        started.portal = bind_portal(
            https
                .as_mut()
                .and_then(|https| https.take(HostRoute::Portal)),
            &config.portal,
            config.api_public_url.as_deref(),
            PortalCspConfig::new(config.portal_csp_origins.clone()),
            config.registry_url.as_ref().map(ToString::to_string),
            state.clone(),
            shutdown,
        )
        .await?;

        // A device serves S3 only where S3_HOST and S3_ADDRESS are configured; the
        // desktop shell sets both to loopback by default, and the pair stays whole.
        let session_driver_ctx = driver_ctx.clone();
        let cors_for_sessions = cors.clone();
        let metrics_for_sessions = metrics.clone();
        if let (Some(s3_address), Some(s3_host)) =
            (config.s3_address.as_deref(), config.s3_host.as_deref())
        {
            let s3_server = S3Server::new(
                s3_address,
                s3_host,
                driver_ctx,
                config.realm_id,
                config.node_id,
                aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                    &config.node_state.net_secret_key,
                ),
                config.rocrate_limits.clone(),
                cors,
                metrics,
            )
            .await?
            .with_concurrency_limits(
                config.rate_limits.s3_max_connections as usize,
                config.rate_limits.s3_max_requests as usize,
            )
            .with_timeouts(s3_timeouts)
            .with_trusted_proxies(config.trusted_proxies.clone())
            .with_rate_limits(aruna_api::rate_limit::ApiRateLimits::from_shared(
                shared_limits.clone(),
            ))?;

            let s3_listener = TcpListener::bind(s3_address).await?;
            let s3_bound_addr = s3_listener.local_addr()?;
            state
                .register_s3_interface(
                    s3_bound_addr,
                    config.s3_public_url.as_deref().unwrap_or(s3_host),
                )
                .await;
            let s3_listener = CombinedListener::new(
                s3_listener,
                https.as_mut().and_then(|https| https.take(HostRoute::S3)),
            );
            let (_s3_addr, s3_handle) =
                s3_server.run_with_listener(s3_listener, shutdown.token())?;
            started.s3 = Some(s3_handle);
            started.session_s3 = bind_session_s3(
                session_s3,
                s3_host,
                session_driver_ctx,
                cors_for_sessions,
                metrics_for_sessions,
                s3_timeouts,
                shutdown,
            )
            .await;
        }

        let mut nfs_backend = None;
        if let (Some(address), Some(tls)) = (vfs.nfs_listen_addr, nfs_tls) {
            let backend = Arc::new(ArunaNfsBackend::new(ArunaNfsConfig {
                context: file_driver_ctx.clone(),
                realm_id: config.realm_id,
                node_id: config.node_id,
            }));
            let mut server_config =
                NfsServerConfig::new(address, tls, config.node_state.net_secret_key);
            server_config.lease_secs = u32::try_from(vfs.nfs_lease_secs).unwrap_or(u32::MAX);
            let server = NfsServer::new(server_config, backend.clone(), shared_limits.clone());
            let listener = TcpListener::bind(address).await?;
            started.nfs = Some(server.run_with_listener(listener, shutdown.token())?);
            nfs_backend = Some(backend);
        }
        if let Some(vfs_handle) = file_driver_ctx.vfs_handle.as_ref() {
            bridge_revocations(vfs_handle, smb_backend, nfs_backend, shutdown);
        }

        let rest_routed = https.as_mut().and_then(|https| https.take(HostRoute::Rest));
        started.https = https.map(|https| https.start(shutdown)).transpose()?;
        let rest_listener = TcpListener::bind(config.http_socket_addr).await?;
        let rest_listener = CombinedListener::new(rest_listener, rest_routed);
        let rest_handle = tokio::spawn(server.run_with_listener(rest_listener, shutdown.token()));

        Ok(ServerBindings {
            rest_handle,
            s3_handle: started.s3.take(),
            portal_handle: started.portal.take(),
            session_s3_handle: started.session_s3.take(),
            smb_handle: started.smb.take(),
            nfs_handle: started.nfs.take(),
            https_handle: started.https.take(),
            query: started.query.take(),
            realm_id: config.realm_id,
            node_id: config.node_id,
            is_initial_boot,
            device_wipe,
        })
    }
}

/// Bridges the node's SMB tunnel handle into the REST WebSocket route without coupling `aruna-api`
/// to `aruna-smb`.
#[derive(Debug)]
pub struct NodeSmbTunnel(pub aruna_smb::SmbTunnel<ArunaSmbBackend>);

impl aruna_api::routes::storage::vfs_tunnel::SmbTunnel for NodeSmbTunnel {
    fn try_serve(
        &self,
        stream: tokio::io::DuplexStream,
        peer: std::net::IpAddr,
        read_only: bool,
    ) -> Result<tokio::task::JoinHandle<()>, aruna_api::routes::storage::vfs_tunnel::SmbTunnelError>
    {
        self.0
            .try_serve(stream, peer, read_only)
            .map_err(|error| match error {
                aruna_smb::TunnelError::Limit => {
                    aruna_api::routes::storage::vfs_tunnel::SmbTunnelError::Limit
                }
                aruna_smb::TunnelError::Stopped => {
                    aruna_api::routes::storage::vfs_tunnel::SmbTunnelError::Stopped
                }
            })
    }
}

/// Reads the NFS certificate and key and checks them before any listener binds, so a bad
/// file fails startup with nothing opened. `None` without an NFS listener.
async fn nfs_tls(vfs: &VfsSettings) -> Result<Option<NfsTlsConfig>, Box<dyn std::error::Error>> {
    if vfs.nfs_listen_addr.is_none() {
        return Ok(None);
    }
    let read = |path: Option<std::path::PathBuf>| async move {
        let Some(path) = path else {
            return Ok(Vec::new());
        };
        tokio::fs::read(&path)
            .await
            .map_err(|error| format!("cannot read the NFS TLS file {}: {error}", path.display()))
    };
    let tls = NfsTlsConfig {
        cert_pem: read(vfs.nfs_certificate.clone()).await?,
        key_pem: read(vfs.nfs_key.clone()).await?,
        loopback_cleartext: vfs.nfs_loopback_cleartext,
    };
    if !tls.loopback_cleartext || !tls.cert_pem.is_empty() || !tls.key_pem.is_empty() {
        aruna_nfs::tls::server_config(&tls)?;
    }
    Ok(Some(tls))
}

/// Forwards every revoked host, binding or access key to the running file servers, so their
/// sessions, opens and connections end now. Stops with the shutdown token.
fn bridge_revocations(
    vfs_handle: &VfsHandle,
    smb: Option<Arc<ArunaSmbBackend>>,
    nfs: Option<Arc<ArunaNfsBackend>>,
    shutdown: &Shutdown,
) {
    if smb.is_none() && nfs.is_none() {
        return;
    }
    let mut revocations = vfs_handle.subscribe_revocations();
    let token = shutdown.token();
    shutdown.spawn(async move {
        loop {
            let received = tokio::select! {
                _ = token.cancelled() => return,
                received = revocations.recv() => received,
            };
            let revocation = match received {
                Ok(revocation) => revocation,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(missed)) => {
                    // Every mount and replay admission rechecks the grant and the host key
                    // fingerprint, so a missed revocation ends at the next request.
                    warn!(
                        missed,
                        "File server revocations were missed; live admission ends them"
                    );
                    continue;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            };
            forward_revocation(&revocation, smb.as_deref(), nfs.as_deref());
        }
    });
}

fn forward_revocation(
    revocation: &GrantRevocation,
    smb: Option<&ArunaSmbBackend>,
    nfs: Option<&ArunaNfsBackend>,
) {
    if let (Some(smb), Some(access_key)) = (smb, revocation.access_key.as_ref()) {
        smb.publish_revocation(access_key.clone());
    }
    let Some(nfs) = nfs else {
        return;
    };
    if let Some(host_id) = revocation.host_id {
        nfs.publish_revocation(Revocation::Host(host_id));
    }
    if let Some(mount_id) = revocation.mount_id {
        nfs.publish_revocation(Revocation::Mount(mount_id));
    }
    if let Some(access_key) = revocation.access_key.as_ref() {
        nfs.publish_revocation(Revocation::AccessKey(access_key.clone()));
    }
}

/// Binds the portal SPA listener when a portal is configured. `API_PUBLIC_URL`
/// is required alongside it, so the served config always carries an absolute
/// API base.
async fn bind_portal(
    routed: Option<aruna_api::https::listener::RoutedListener>,
    portal: &PortalConfig,
    api_public_url: Option<&str>,
    csp: PortalCspConfig,
    registry_url: Option<String>,
    state: Arc<ServerState>,
    shutdown: &Shutdown,
) -> Result<Option<tokio::task::JoinHandle<()>>, Box<dyn std::error::Error>> {
    let PortalConfig::Artifact {
        socket_addr,
        login,
        landing,
        legal,
        ..
    } = portal
    else {
        return Ok(None);
    };
    let Some(api_public_url) = api_public_url else {
        return Ok(None);
    };

    let listener = TcpListener::bind(socket_addr).await?;
    let bound = listener.local_addr()?;
    let listener = CombinedListener::new(listener, routed);
    let portal_config = aruna_api::portal::PortalConfig {
        api_public_url: api_public_url.to_string(),
        csp,
        registry_url,
        login: login.clone(),
        landing: *landing,
        legal: legal.clone(),
    };
    let token = shutdown.token();
    let handle = tokio::spawn(async move {
        if let Err(error) = aruna_api::portal::serve(listener, state, portal_config, token).await {
            error!(error = %error, "Portal server stopped");
        }
    });
    info!(portal_address = %bound, "Portal server listening");
    Ok(Some(handle))
}

/// Resolves when a configured portal listener exits, and never without one, so
/// a portal is supervised like the other ingress listeners while an unconfigured
/// portal never fails the node.
pub(crate) async fn portal_exit(handle: Option<&mut tokio::task::JoinHandle<()>>) -> String {
    match handle {
        Some(handle) => match handle.await {
            Ok(()) => "Portal server stopped unexpectedly".to_string(),
            Err(error) => format!("Portal server panicked: {error}"),
        },
        None => std::future::pending().await,
    }
}

pub(crate) async fn s3_exit(handle: Option<&mut S3ServerHandle>) -> String {
    match handle {
        Some(handle) => handle.exit("S3").await,
        None => std::future::pending().await,
    }
}

/// Resolves when a configured SMB listener exits, and never without one.
pub(crate) async fn smb_exit(handle: Option<&mut SmbServerHandle>) -> String {
    match handle {
        Some(handle) => handle.exit("SMB").await,
        None => std::future::pending().await,
    }
}

/// Resolves when a configured NFS listener exits, and never without one.
pub(crate) async fn nfs_exit(handle: Option<&mut NfsServerHandle>) -> String {
    match handle {
        Some(handle) => handle.exit("NFS").await,
        None => std::future::pending().await,
    }
}

/// Resolves when a native HTTPS task exits, and never without HTTPS.
pub(crate) async fn https_exit(handle: Option<&mut HttpsHandle>) -> String {
    match handle {
        Some(handle) => handle.exit().await,
        None => std::future::pending().await,
    }
}

/// Resolves when the optional session bridge listener exits, and never without
/// one, so its exit is reported without stopping the node.
pub(crate) async fn session_s3_exit(handle: Option<&mut S3ServerHandle>) -> String {
    match handle {
        Some(handle) => handle.exit("Session S3").await,
        None => std::future::pending().await,
    }
}

/// The digest-pinned node image query jobs run `aruna query-job` from.
#[cfg(feature = "query")]
const QUERY_IMAGE_VARIABLE: &str = "ARUNA_QUERY_JOB_IMAGE";

/// Commits finished table jobs through the API's catalog.
pub(crate) struct CatalogFinisher(pub(crate) Arc<aruna_api::server::state::ServerState>);

impl aruna_compute::registry::TableFinisher for CatalogFinisher {
    fn finish(
        &self,
        request: aruna_core::structs::storage::table_job::TableFinish,
    ) -> futures_util::future::BoxFuture<
        '_,
        Result<(), aruna_core::structs::storage::table_job::FinishError>,
    > {
        Box::pin(aruna_api::routes::iceberg::finish::finish_job(
            &self.0, request,
        ))
    }
}

/// Collects every table of this node's table buckets once an interval, until shutdown.
#[cfg(feature = "query")]
fn spawn_table_sweep(state: Arc<aruna_api::server::state::ServerState>, shutdown: &Shutdown) {
    let stop = shutdown.token();
    shutdown.spawn(async move {
        let interval = aruna_api::routes::iceberg::gc::SWEEP_INTERVAL;
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(interval) => {}
            }
            let collected = aruna_api::routes::iceberg::gc::sweep(&state).await;
            tracing::debug!(collected, "Tables were collected");
        }
    });
}
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn portal_exit_reports() {
        // A dead portal is a node failure, and a panic must not lose its error.
        let mut stopped = tokio::spawn(async {});
        assert_eq!(
            portal_exit(Some(&mut stopped)).await,
            "Portal server stopped unexpectedly"
        );

        let mut panicked = tokio::spawn(async { panic!("portal panicked") });
        assert!(portal_exit(Some(&mut panicked)).await.contains("panicked"));
    }

    #[tokio::test(start_paused = true)]
    async fn s3_exit_pends() {
        // Without an S3 listener the failure select must never fire for it.
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(60), s3_exit(None))
                .await
                .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn portal_exit_pends() {
        // Without a configured portal the failure select must never fire for it.
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(60), portal_exit(None))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn session_exit_reports() {
        use aruna_core::metrics::NodeMetrics;
        use aruna_core::structs::execution::job::input::RoCrateLimits;
        use aruna_core::structs::identity::realm::RealmId;
        use aruna_scheduler::shutdown::Shutdown;

        // A real session listener that stopped on its shutdown token is
        // reported, never treated as a node failure.
        let temp = tempfile::tempdir().expect("temp dir");
        let storage = aruna_storage::storage::worker::FjallStorage::open(
            temp.path().to_str().expect("utf8 path"),
        )
        .expect("storage opens");
        let driver_ctx = std::sync::Arc::new(aruna_runner::driver::DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
        let secret = iroh::SecretKey::from_bytes(&[0x46; 32]);
        let shutdown = Shutdown::new();
        let mut handle = bind_session_s3(
            Some(SessionS3 {
                address: "127.0.0.1:0".parse().expect("loopback address"),
                realm_id: RealmId::from_bytes([7u8; 32]),
                node_id: secret.public(),
                key: aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                    &secret.to_bytes(),
                ),
                rocrate_limits: RoCrateLimits::default(),
            }),
            "127.0.0.1",
            driver_ctx,
            CorsConfig::default(),
            std::sync::Arc::new(NodeMetrics::new()),
            S3ServerTimeouts::default(),
            &shutdown,
        )
        .await
        .expect("the session S3 listener binds on an ephemeral loopback port");

        shutdown.trigger();
        let message = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            session_s3_exit(Some(&mut handle)),
        )
        .await
        .expect("the session listener must stop on the shutdown token");
        assert_eq!(message, "Session S3 server stopped unexpectedly");
    }

    #[tokio::test(start_paused = true)]
    async fn session_exit_pends() {
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(60), session_s3_exit(None))
                .await
                .is_err()
        );
    }

    /// Increments on drop, so the test can observe that an aborted start task
    /// really stopped and that `abort_all` waited for it.
    struct DropCounter(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn partial_bind_cleanup() {
        let dropped = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut started = StartedListeners::default();
        let counter = DropCounter(dropped.clone());
        started.portal = Some(tokio::spawn(async move {
            let _counter = counter;
            std::future::pending::<()>().await;
        }));

        started.abort_all().await;

        assert_eq!(
            dropped.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the started listener task must be aborted and awaited"
        );
        assert!(started.portal.is_none());
        assert!(started.s3.is_none());
        assert!(started.session_s3.is_none());
    }

    // A failure after the S3 listener started but before the REST listener did
    // must release the S3 port instead of leaving a half-bound server behind.
    #[tokio::test]
    async fn bind_failure_releases() {
        use aruna_core::metrics::NodeMetrics;
        use aruna_runner::jobs::runtime::JobsRuntime;
        use aruna_scheduler::shutdown::Shutdown;

        let temp = tempfile::tempdir().expect("temp dir");
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").expect("occupied port");
        let rest_addr = occupied.local_addr().expect("occupied addr");
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("s3 port probe");
        let s3_addr = probe.local_addr().expect("s3 addr");
        drop(probe);

        let map: std::collections::BTreeMap<String, String> = [
            (
                "DATABASE_DIR".to_string(),
                temp.path().to_str().expect("utf8 path").to_string(),
            ),
            ("SOCKET_ADDRESS".to_string(), rest_addr.to_string()),
            ("P2P_SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("S3_HOST".to_string(), "127.0.0.1".to_string()),
            ("S3_ADDRESS".to_string(), s3_addr.to_string()),
            ("PORTAL_MODE".to_string(), "disabled".to_string()),
            ("ARUNA_FJALL_PERSIST_MODE".to_string(), "buffer".to_string()),
        ]
        .into_iter()
        .collect();
        let (config, storage) = crate::startup::resources::resolve_settings(
            aruna_config::settings::read_settings_from(&map).expect("settings parse"),
        )
        .await
        .expect("settings resolve");
        let driver_ctx = std::sync::Arc::new(aruna_runner::driver::DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });

        let error = match bind(
            &config,
            &VfsSettings::default(),
            None,
            driver_ctx,
            JobsRuntime::new_paused(),
            std::sync::Arc::new(NodeMetrics::new()),
            &Shutdown::new(),
        )
        .await
        {
            Ok(_) => panic!("the occupied REST port must fail the bind"),
            Err(error) => error,
        };

        assert!(
            error.to_string().contains("Address already in use")
                || error.to_string().contains("address already in use"),
            "expected a bind failure, got {error}"
        );
        // The aborted S3 listener dropped its socket, so the port binds again.
        let rebound =
            std::net::TcpListener::bind(s3_addr).expect("the failed bind must release the port");
        drop(rebound);
        drop(occupied);
    }

    /// A self-signed certificate for `api.test` and `s3.test`, listed as its own CA.
    fn https_files(dir: &std::path::Path) -> [String; 2] {
        let key = rcgen::KeyPair::generate().expect("key");
        let mut params =
            rcgen::CertificateParams::new(vec!["api.test".to_string(), "s3.test".to_string()])
                .expect("params");
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        params.not_before = rcgen::date_time_ymd(2020, 1, 1);
        params.not_after = rcgen::date_time_ymd(2100, 1, 1);
        let certificate = params.self_signed(&key).expect("certificate").pem();
        let paths = [dir.join("fullchain.pem"), dir.join("privkey.pem")];
        std::fs::write(&paths[0], certificate).expect("certificate file");
        std::fs::write(&paths[1], key.serialize_pem()).expect("key file");
        paths.map(|path| path.to_str().expect("utf8 path").to_string())
    }

    /// Resolves a native HTTPS node config with the REST and S3 routes.
    async fn https_config(
        temp: &std::path::Path,
        rest: std::net::SocketAddr,
        https: std::net::SocketAddr,
        redirect: std::net::SocketAddr,
        files: &[String; 2],
    ) -> (
        aruna_config::Config,
        aruna_storage::storage::handle::StorageHandle,
    ) {
        let map: std::collections::BTreeMap<String, String> = [
            ("DATABASE_DIR", temp.join("store").to_str().expect("utf8")),
            ("SOCKET_ADDRESS", &rest.to_string()),
            ("P2P_SOCKET_ADDRESS", "127.0.0.1:0"),
            ("PORTAL_MODE", "disabled"),
            ("ARUNA_FJALL_PERSIST_MODE", "buffer"),
            ("API_PUBLIC_URL", "https://api.test"),
            ("S3_HOST", "s3.test"),
            ("S3_ADDRESS", &free_port().to_string()),
            ("S3_PUBLIC_URL", "https://s3.test"),
            ("HTTPS_SOCKET_ADDRESS", &https.to_string()),
            ("HTTPS_CERTIFICATE_PATH", &files[0]),
            ("HTTPS_KEY_PATH", &files[1]),
            ("HTTPS_CA_PATH", &files[0]),
            ("REDIRECT_SOCKET_ADDRESS", &redirect.to_string()),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
        crate::startup::resources::resolve_settings(
            aruna_config::settings::read_settings_from(&map).expect("settings parse"),
        )
        .await
        .expect("settings resolve")
    }

    fn free_port() -> std::net::SocketAddr {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("probe");
        probe.local_addr().expect("probe address")
    }

    async fn bind_error(
        config: &aruna_config::Config,
        storage: aruna_storage::storage::handle::StorageHandle,
    ) -> String {
        let driver_ctx = std::sync::Arc::new(aruna_runner::driver::DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
        match bind(
            config,
            &VfsSettings::default(),
            None,
            driver_ctx,
            aruna_runner::jobs::runtime::JobsRuntime::new_paused(),
            std::sync::Arc::new(aruna_core::metrics::NodeMetrics::new()),
            &aruna_scheduler::shutdown::Shutdown::new(),
        )
        .await
        {
            Ok(_) => panic!("the bind must fail"),
            Err(error) => error.to_string(),
        }
    }

    // TLS errors fail startup before any listener starts, never falling back to plaintext.
    #[tokio::test]
    async fn https_bind_refused() {
        let temp = tempfile::tempdir().expect("temp dir");
        let rest = free_port();
        let missing = [
            temp.path().join("missing.pem").display().to_string(),
            temp.path().join("missing.key").display().to_string(),
        ];
        let (config, storage) =
            https_config(temp.path(), rest, free_port(), free_port(), &missing).await;
        let error = bind_error(&config, storage).await;
        assert!(error.contains("cannot read"), "{error}");
        std::net::TcpListener::bind(rest).expect("no REST listener was started");
    }

    // A failure after the HTTPS and redirect sockets were bound and the front
    // started releases both ports with the other started listeners.
    #[tokio::test]
    async fn https_failure_releases() {
        let temp = tempfile::tempdir().expect("temp dir");
        let files = https_files(temp.path());
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").expect("occupied port");
        let rest = occupied.local_addr().expect("occupied address");
        let (https, redirect) = (free_port(), free_port());
        let (config, storage) = https_config(temp.path(), rest, https, redirect, &files).await;
        let error = bind_error(&config, storage).await;
        assert!(
            error.to_lowercase().contains("address already in use"),
            "expected the REST bind failure, got {error}"
        );
        std::net::TcpListener::bind(https).expect("the HTTPS port is released");
        std::net::TcpListener::bind(redirect).expect("the redirect port is released");
        drop(occupied);
    }

    #[tokio::test]
    async fn absent_session_unbound() {
        let started = bind_session_s3(
            None,
            "127.0.0.1",
            std::sync::Arc::new(aruna_runner::driver::DriverContext {
                storage_handle: aruna_storage::storage::handle::StorageHandle::new().0,
                net_handle: None,
                blob_handle: None,
                graph_handle: None,
                task_handle: None,
                compute_handle: None,
                outbound_handle: None,
                vfs_handle: None,
                jobs_runtime: None,
                query_handle: None,
            }),
            CorsConfig::default(),
            std::sync::Arc::new(aruna_core::metrics::NodeMetrics::new()),
            S3ServerTimeouts::default(),
            &aruna_scheduler::shutdown::Shutdown::new(),
        )
        .await;

        assert!(started.is_none());
    }

    // A successful optional bind returns a retained owner whose task completes
    // once the shutdown token fires, so a later drain can await it.
    #[tokio::test]
    async fn session_listener_completes() {
        use aruna_core::metrics::NodeMetrics;
        use aruna_core::structs::execution::job::input::RoCrateLimits;
        use aruna_core::structs::identity::realm::RealmId;
        use aruna_scheduler::shutdown::Shutdown;

        let temp = tempfile::tempdir().expect("temp dir");
        let storage = aruna_storage::storage::worker::FjallStorage::open(
            temp.path().to_str().expect("utf8 path"),
        )
        .expect("storage opens");
        let driver_ctx = std::sync::Arc::new(aruna_runner::driver::DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
        let secret = iroh::SecretKey::from_bytes(&[0x44; 32]);
        let session = SessionS3 {
            address: "127.0.0.1:0".parse().expect("loopback address"),
            realm_id: RealmId::from_bytes([7u8; 32]),
            node_id: secret.public(),
            key: aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                &secret.to_bytes(),
            ),
            rocrate_limits: RoCrateLimits::default(),
        };
        let shutdown = Shutdown::new();
        let handle = bind_session_s3(
            Some(session),
            "127.0.0.1",
            driver_ctx,
            CorsConfig::default(),
            std::sync::Arc::new(NodeMetrics::new()),
            S3ServerTimeouts::default(),
            &shutdown,
        )
        .await
        .expect("the session S3 listener binds on an ephemeral loopback port");

        shutdown.trigger();
        tokio::time::timeout(std::time::Duration::from_secs(10), handle.wait())
            .await
            .expect("the retained session listener must stop on the shutdown token");
    }

    // A forced abort of the session listener still awaits its children; the
    // port releases only once `wait` returned.
    #[tokio::test]
    async fn abort_awaits_children() {
        use aruna_core::metrics::NodeMetrics;
        use aruna_core::structs::execution::job::input::RoCrateLimits;
        use aruna_core::structs::identity::realm::RealmId;
        use aruna_scheduler::shutdown::Shutdown;

        let temp = tempfile::tempdir().expect("temp dir");
        let storage = aruna_storage::storage::worker::FjallStorage::open(
            temp.path().to_str().expect("utf8 path"),
        )
        .expect("storage opens");
        let driver_ctx = std::sync::Arc::new(aruna_runner::driver::DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
        let secret = iroh::SecretKey::from_bytes(&[0x45; 32]);
        let session = SessionS3 {
            address: "127.0.0.1:0".parse().expect("loopback address"),
            realm_id: RealmId::from_bytes([7u8; 32]),
            node_id: secret.public(),
            key: aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                &secret.to_bytes(),
            ),
            rocrate_limits: RoCrateLimits::default(),
        };
        let handle = bind_session_s3(
            Some(session),
            "127.0.0.1",
            driver_ctx,
            CorsConfig::default(),
            std::sync::Arc::new(NodeMetrics::new()),
            S3ServerTimeouts::default(),
            &Shutdown::new(),
        )
        .await
        .expect("the session S3 listener binds on an ephemeral loopback port");

        handle.abort();
        tokio::time::timeout(std::time::Duration::from_secs(10), handle.wait())
            .await
            .expect("a forced abort must still await every connection child");
    }

    // Startup refuses applet hosting when APPLETS_DOMAIN shares a site with a realm OIDC provider.
    #[tokio::test]
    async fn rejects_conflicting_oidc() {
        let temp = tempfile::tempdir().expect("temp dir");
        let rest = free_port();
        let map: std::collections::BTreeMap<String, String> = [
            (
                "DATABASE_DIR".to_string(),
                temp.path().to_str().expect("utf8 path").to_string(),
            ),
            ("SOCKET_ADDRESS".to_string(), rest.to_string()),
            ("P2P_SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("S3_HOST".to_string(), "127.0.0.1".to_string()),
            ("S3_ADDRESS".to_string(), free_port().to_string()),
            ("PORTAL_MODE".to_string(), "disabled".to_string()),
            ("ARUNA_FJALL_PERSIST_MODE".to_string(), "buffer".to_string()),
            ("APPLETS_DOMAIN".to_string(), "apps.example.net".to_string()),
            ("APPLETS_EDGE_KEY_SHA256".to_string(), "1".repeat(64)),
        ]
        .into_iter()
        .collect();
        let (config, storage) = crate::startup::resources::resolve_settings(
            aruna_config::settings::read_settings_from(&map).expect("settings parse"),
        )
        .await
        .expect("settings resolve");
        let mut realm =
            aruna_core::structs::identity::realm::RealmConfigDocument::default_for_realm(
                config.realm_id,
                vec![aruna_core::structs::identity::realm::OidcProviderConfig {
                    id: "idp".into(),
                    issuer: "https://auth.example.net/realms/main".into(),
                    audience: "client".into(),
                    discovery_url: "https://auth.example.net/.well-known/openid-configuration"
                        .into(),
                }],
            );
        realm.ensure_node(
            config.node_id,
            aruna_core::structs::identity::realm::RealmNodeKind::Server,
        );
        let actor = aruna_core::structs::identity::auth::Actor {
            node_id: config.node_id,
            user_id: aruna_core::user::id::UserId::nil(config.realm_id),
            realm_id: config.realm_id,
        };
        storage
            .send_storage_effect(aruna_core::effects::StorageEffect::Write {
                key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE.to_string(),
                key: config.realm_id.as_bytes().to_vec().into(),
                value: realm.to_bytes(&actor).expect("realm bytes").into(),
                txn_id: None,
            })
            .await;

        let error = bind_error(&config, storage.clone()).await;
        assert!(error.contains("APPLETS_DOMAIN"), "{error}");
        assert!(error.contains("auth.example.net"), "{error}");
        std::net::TcpListener::bind(rest).expect("no REST listener was started");

        // A corrupt realm config row also refuses startup instead of silently bypassing the check.
        storage
            .send_storage_effect(aruna_core::effects::StorageEffect::Write {
                key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE.to_string(),
                key: config.realm_id.as_bytes().to_vec().into(),
                value: b"corrupt-realm-config".to_vec().into(),
                txn_id: None,
            })
            .await;
        let corrupt = bind_error(&config, storage).await;
        assert!(
            corrupt.contains("cannot verify APPLETS_DOMAIN"),
            "{corrupt}"
        );
        std::net::TcpListener::bind(rest).expect("no REST listener was started");
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    fn backend(
        name: &str,
        backend_type: aruna_core::structs::storage::blob::Backend,
        root: &str,
    ) -> aruna_core::structs::storage::backends::NodeBackendEntry {
        aruna_core::structs::storage::backends::NodeBackendEntry {
            name: name.to_string(),
            config: aruna_core::structs::storage::blob::BackendConfig {
                backend_type,
                root: root.to_string(),
                service_config: std::collections::HashMap::new(),
                bucket_prefix: None,
                max_bucket_size: None,
                multipart_bucket: None,
                timeouts: aruna_core::structs::storage::blob::BlobTimeoutConfig::default(),
            },
            class: None,
            allow_tenants: true,
            quota_bytes: None,
            cleanup: aruna_core::structs::storage::cleanup::CleanupStrategy::node_default(),
        }
    }

    // A relocated filesystem backend must be erased, and one this process
    // cannot erase must be named instead of quietly reported as wiped.
    #[test]
    fn wipe_covers_backends() {
        let backends = aruna_core::structs::storage::backends::NodeBackendsConfig {
            backends: vec![
                backend(
                    "hot",
                    aruna_core::structs::storage::blob::Backend::FileSystem,
                    "/srv/hot",
                ),
                backend("cold", aruna_core::structs::storage::blob::Backend::S3, ""),
            ],
            default_name: "hot".to_string(),
            rules: Vec::new(),
            serve_group_backends: true,
            extra_deny: Vec::new(),
            import_roots: Default::default(),
        };

        let (roots, unsupported) = backend_wipe(&backends);
        assert_eq!(roots, vec![std::path::PathBuf::from("/srv/hot")]);
        assert_eq!(unsupported, vec!["cold".to_string()]);
    }
}
