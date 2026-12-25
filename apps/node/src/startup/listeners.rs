//! Binds the REST, S3, SMB, NFS, portal and session listeners and reports which one exited.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_api::auth::OidcValidator;
use aruna_api::cors::CorsConfig;
use aruna_api::csp::PortalCspConfig;
use aruna_api::https::listener::{CombinedListener, HttpsHandle};
use aruna_api::s3::server::{S3Server, S3ServerHandle, S3Settings};
use aruna_api::server::state::ServerState;
use aruna_api::server::{Server, ServerConfig};
use aruna_core::compute::backend::{DEFAULT_BACKEND, RuntimeDestination};
use aruna_core::device_wipe::DeviceWipe;
use aruna_core::egress::EgressPolicy;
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
use crate::startup::query::PendingQuery;
use aruna_config::settings::VfsSettings;
use aruna_config::{Config, PortalConfig, StartupMode};

pub(crate) async fn bind(
    config: &Config,
    vfs: &VfsSettings,
    (session_s3, query): (Option<std::net::SocketAddr>, Option<PendingQuery>),
    driver_ctx: Arc<DriverContext>,
    jobs_runtime: Arc<JobsRuntime>,
    metrics: Arc<NodeMetrics>,
    shutdown: &Shutdown,
) -> Result<ServerBindings, Box<dyn std::error::Error>> {
    let mut started = StartedListeners::default();
    match started
        .bind_all(
            (config, vfs),
            (session_s3, query),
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

/// Pends forever when this node serves no device plane, so the failure select
/// never fires for it.
pub(crate) async fn device_wipe_armed(wipe: Option<&Arc<DeviceWipe>>) {
    match wipe {
        Some(wipe) => wipe.wait().await,
        None => std::future::pending().await,
    }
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

impl StartedListeners {
    /// Binds every configured listener in order, registering each started task on
    /// `self` before the next fallible step.
    async fn bind_all(
        &mut self,
        (config, vfs): (&Config, &VfsSettings),
        (session_s3, query): (Option<std::net::SocketAddr>, Option<PendingQuery>),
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
                let compute = (driver_ctx.compute_handle.as_ref())
                    .and_then(|registry| registry.named(DEFAULT_BACKEND)?.destination());
                let (roots, unsupported) = wipe_plan(config, vfs, compute);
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
        if let Some(pending) = query {
            let served =
                crate::startup::query::serve(pending, config, driver_ctx.clone(), metrics.clone());
            started.query = Some(served.await?);
        }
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
        let file_metrics = metrics.clone();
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
                SmbServer::new(backend.clone(), shared_limits.clone(), SmbConfig::default())?
                    .with_metrics(&file_metrics);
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
            Some(Arc::new(OidcValidator::with_roots(&config.extra_roots)?)),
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
        .with_extra_roots(config.extra_roots.clone())
        .with_egress_policy(
            EgressPolicy::strict().with_deny(config.blob_backends.extra_deny.clone()),
        )
        .with_shutdown_token(shutdown.token());
        if let Some(wipe) = device_wipe.clone() {
            state = state.with_device_wipe(wipe);
        }
        if let Some(tunnel) = smb_tunnel {
            state = state.with_smb_tunnel(tunnel);
        }
        state = state.with_query_image(config.query_job_image.clone());
        let state = Arc::new(state);
        portal::initialize(
            config.portal.clone(),
            config.extra_roots.clone(),
            state.clone(),
        )
        .await;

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
                S3Settings {
                    realm_id: config.realm_id,
                    node_id: config.node_id,
                    encryption_key:
                        aruna_core::credential_encryption::CredentialEncryptionKey::derive(
                            &config.node_state.net_secret_key,
                        ),
                    rocrate_limits: config.rocrate_limits.clone(),
                    cors,
                },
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
            let server = NfsServer::new(server_config, backend.clone(), shared_limits.clone())
                .with_metrics(&file_metrics);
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

/// What a second S3 listener on the session bridge needs, taken before the node
/// configuration is consumed.
struct SessionS3 {
    address: std::net::SocketAddr,
    realm_id: aruna_core::structs::identity::realm::RealmId,
    node_id: iroh::PublicKey,
    key: aruna_core::credential_encryption::CredentialEncryptionKey,
    rocrate_limits: aruna_core::structs::execution::job::input::RoCrateLimits,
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

/// Everything a wipe erases: the store root, every derived root, and every
/// filesystem backend. What this process cannot erase, a backend or the job folder of
/// an executor, is named instead, so the wipe never claims a complete erasure.
fn wipe_plan(
    config: &Config,
    vfs: &VfsSettings,
    compute: Option<RuntimeDestination>,
) -> (Vec<std::path::PathBuf>, Vec<String>) {
    let (mut roots, mut unsupported) = backend_wipe(&config.blob_backends);
    roots.extend([
        std::path::PathBuf::from(&config.storage_path),
        std::path::PathBuf::from(&config.metadata_storage_path),
        config.sync_storage_path.clone(),
        std::path::PathBuf::from(&config.blob_root),
    ]);
    roots.extend(vfs.stage_dir.clone());
    let roots = aruna_config::outermost_roots(&roots);
    // These two keep the logs of finished jobs in their folder; Docker keeps none there.
    if let Some(
        RuntimeDestination::Apptainer { state_root } | RuntimeDestination::Slurm { state_root },
    ) = compute
    {
        let with_jobs = [roots.clone(), vec![std::path::PathBuf::from(&state_root)]].concat();
        if aruna_config::outermost_roots(&with_jobs) != roots {
            unsupported.push(format!("compute job folder {state_root}"));
        }
    }
    (roots, unsupported)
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
        S3Settings {
            realm_id: session.realm_id,
            node_id: session.node_id,
            encryption_key: session.key,
            rocrate_limits: session.rocrate_limits,
            cors,
        },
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

#[cfg(test)]
#[path = "listeners_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "wipe_tests.rs"]
mod pure_tests;
