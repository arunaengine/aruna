//! Runs the registry: reads its environment configuration, opens its store and serves.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The proof that the opened store may cross threads exceeds the default limit.
#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use aruna_blob::egress::EgressGuard;
use aruna_core::egress::EgressPolicy;
use aruna_core::structs::identity::realm::RealmId;
use aruna_registry::admin_api::AdminAuth;
use aruna_registry::host::on_host;
use aruna_registry::resolver::{ClientSource, Resolver, parse_proxies};
use aruna_registry::store::Store;
use aruna_registry::{RegistryState, resolve_router, resolver, router};
use commonstorage::DatabaseKind;
use tracing::info;
use tracing_subscriber::EnvFilter;

const LISTEN_VAR: &str = "ARUNA_REGISTRY_LISTEN";
const DATA_VAR: &str = "ARUNA_REGISTRY_DATA";
/// The database of the store, as for a node; Fjall if unset.
const DATABASE_VAR: &str = "ARUNA_DATABASE";
/// The host name the registry and admin routes answer on; every host if unset.
const REGISTRY_HOST_VAR: &str = "ARUNA_REGISTRY_HOST";
/// The host name the resolver routes answer on; every host if unset.
const RESOLVER_HOST_VAR: &str = "ARUNA_RESOLVER_HOST";
/// The realm of ids that name none, such as content hashes; such ids answer 404 if unset.
const DEFAULT_REALM_VAR: &str = "ARUNA_RESOLVER_DEFAULT_REALM";
/// The header the ingress sets to the client address, for example `x-real-ip`.
const CLIENT_HEADER_VAR: &str = "ARUNA_RESOLVER_CLIENT_HEADER";
/// The proxy addresses or ranges whose client header is honoured, comma-separated.
const TRUSTED_PROXIES_VAR: &str = "ARUNA_RESOLVER_TRUSTED_PROXIES";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(log_filter())
        .init();
    let listen = std::env::var(LISTEN_VAR).unwrap_or_else(|_| "0.0.0.0:8080".to_string());
    let data = std::env::var(DATA_VAR).ok();
    let data = data.filter(|data| !data.trim().is_empty());
    let data = PathBuf::from(data.unwrap_or_else(|| "data".to_string()));
    let database = std::env::var(DATABASE_VAR)
        .map_or(Ok(DatabaseKind::default()), |name| name.parse())
        .map_err(|_: commonstorage::Error| {
            let known: Vec<_> = DatabaseKind::DURABLE
                .iter()
                .map(|kind| kind.label())
                .collect();
            format!(
                "invalid {DATABASE_VAR} value: expected one of: {}",
                known.join(", ")
            )
        })?;
    let admin_auth = AdminAuth::from_env()?;
    let admin_enabled = admin_auth.enabled();
    let state = Arc::new(
        RegistryState::new(
            Store::open_database(database, &data)?,
            EgressGuard::new(EgressPolicy::strict())?,
        )
        .with_admin(admin_auth),
    );
    let default_realm = match std::env::var(DEFAULT_REALM_VAR) {
        Ok(value) => Some(RealmId::from_base64(value.trim())?),
        Err(_) => None,
    };
    let client_source = ClientSource {
        header: match std::env::var(CLIENT_HEADER_VAR) {
            Ok(value) => Some(axum::http::HeaderName::try_from(value.trim())?),
            Err(_) => None,
        },
        trusted_proxies: parse_proxies(&std::env::var(TRUSTED_PROXIES_VAR).unwrap_or_default())?,
    };
    let resolver = Arc::new(Resolver::new(state.clone(), default_realm, client_source));
    let shutdown = shutdown_signal();
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    info!(listen = %listen, data = %data.display(), admin_enabled, "Registry listening");
    let registry = on_host(router(state.clone()), host_var(REGISTRY_HOST_VAR));
    let resolving = resolver::router(resolver).merge(resolve_router(state));
    let app = registry.merge(on_host(resolving, host_var(RESOLVER_HOST_VAR)));
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown)
    .await?;
    Ok(())
}

/// Defaults to `info` when `RUST_LOG` is unset or empty so start lines and warnings appear.
fn log_filter() -> EnvFilter {
    let value = std::env::var(EnvFilter::DEFAULT_ENV)
        .ok()
        .filter(|value| !value.trim().is_empty());
    EnvFilter::new(value.as_deref().unwrap_or("info"))
}

/// Installs the SIGTERM handler before binding so a stop signal never races startup.
#[cfg(unix)]
fn shutdown_signal() -> impl Future<Output = ()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate()).ok();
    async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                match terminate.as_mut() {
                    Some(handle) => {
                        handle.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            } => {}
        }
    }
}

#[cfg(not(unix))]
fn shutdown_signal() -> impl Future<Output = ()> {
    async {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// A host name setting; unset or empty means every host.
fn host_var(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}
