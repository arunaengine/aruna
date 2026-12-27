//! Prepares the realm at startup: metadata replay, bootstrap or join, placement and node info.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::document::DocumentTarget;
use aruna_core::errors::StorageError;
use aruna_core::onboarding::OnboardingPhase;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::storage::node_info::NodeUrls;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::projection::{MetadataProjectionError, ReplayPageOperation};
use aruna_ops_identity::device_node::realm_documents::fetch_realm_documents;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_ops_identity::realm::ensure_config::{EnsureConfigOperation, EnsureConfigParams};
use aruna_ops_identity::shard::restore::PreparePolicyOperation;
use aruna_ops_work::node::info::flows::SeedInfoOperation;
use aruna_p2p::NetHandle;
use aruna_runner::driver::node_facts;
use aruna_runner::driver::{DriverContext, drive};
use tracing::{info, warn};

use crate::bootstrap::{
    ensure_onboarding_secret, fetch_core_documents, prepare_core_documents, realm_bootstrap_exists,
    wait_for_placement,
};
use crate::startup::federation::register_default;
use aruna_config::identity::{mark_onboarding_phase, mark_state_complete};
use aruna_config::{Config, StartupMode};

pub(crate) struct CoreAnnouncement {
    pub(crate) documents: Vec<DocumentTarget>,
    pub(crate) allow_genesis: bool,
}

/// How long a device waits for the realm documents before it serves anyway.
const STARTUP_DOCUMENT_FETCH: std::time::Duration = std::time::Duration::from_secs(10);
/// How often the replay repeats one page after a storage timeout; a second projection changes nothing.
const REPLAY_RETRIES: usize = 3;

pub(crate) async fn prepare(
    config: &Config,
    driver_ctx: &Arc<DriverContext>,
    net_handle: &NetHandle,
    stop: &tokio_util::sync::CancellationToken,
) -> Result<Option<CoreAnnouncement>, Box<dyn std::error::Error>> {
    if stop.is_cancelled() {
        return Ok(None);
    }
    let replayed_metadata_events =
        replay_until_stopped(driver_ctx.as_ref(), || !stop.is_cancelled()).await?;
    if replayed_metadata_events > 0 {
        info!(
            replayed_metadata_events,
            "Replayed metadata event log during startup"
        );
    }
    // A replay can take a while on a large log; a stop accepted during it must
    // not proceed into realm bootstrap.
    if stop.is_cancelled() {
        return Ok(None);
    }

    let announcement = prepare_mode(config, driver_ctx, net_handle, stop).await?;
    let Some(announcement) = announcement else {
        return Ok(None);
    };

    // Prepare local topics before binding; remote convergence stays behind the gate.
    let policy = PreparePolicyOperation::new(config.node_id, config.realm_id);
    if let Err(error) = drive(policy, driver_ctx).await {
        warn!(error = %error, "Deferring shard topic policy to remote recovery");
    }
    if stop.is_cancelled() {
        return Ok(None);
    }
    // Devices fetch governing realm documents before serving because they run no sync.
    // A short attempt lets stored copies serve while heartbeat retries an unreachable realm.
    if matches!(config.node_capabilities, NodeCapabilities::User { .. })
        && !drive(
            fetch_realm_documents(driver_ctx.node_and_realm(), STARTUP_DOCUMENT_FETCH),
            driver_ctx,
        )
        .await
        .unwrap_or(false)
    {
        warn!("Serving this device from its stored realm documents for now");
    }
    if stop.is_cancelled() {
        return Ok(None);
    }
    Ok(Some(announcement))
}

async fn prepare_mode(
    config: &Config,
    driver_ctx: &Arc<DriverContext>,
    net_handle: &NetHandle,
    stop: &tokio_util::sync::CancellationToken,
) -> Result<Option<CoreAnnouncement>, Box<dyn std::error::Error>> {
    match &config.startup_mode {
        StartupMode::InitializeRealm { realm_description } => {
            init_realm(config, driver_ctx, realm_description, stop).await
        }
        StartupMode::JoinRealm { phase } => {
            join_realm(config, driver_ctx, net_handle, phase, stop).await
        }
        StartupMode::Provisioned => provision_realm(config, driver_ctx, stop).await,
    }
}

async fn init_realm(
    config: &Config,
    driver_ctx: &Arc<DriverContext>,
    realm_description: &str,
    stop: &tokio_util::sync::CancellationToken,
) -> Result<Option<CoreAnnouncement>, Box<dyn std::error::Error>> {
    if stop.is_cancelled() {
        return Ok(None);
    }
    if !realm_bootstrap_exists(driver_ctx.as_ref(), &config.realm_id).await? {
        drive(
            CreateRealmOperation::new(CreateRealmConfig {
                actor: Actor {
                    node_id: config.node_id,
                    user_id: UserId::nil(config.realm_id),
                    realm_id: config.realm_id,
                },
                realm_description: realm_description.to_string(),
                oidc_providers: config.oidc_providers.clone(),
                node_location: config.node_location.clone(),
                node_weight: config.node_weight,
                node_labels: config.node_labels.clone(),
            })
            .with_replication_factor(config.metadata_replication_factor),
            driver_ctx.as_ref(),
        )
        .await?;
    }
    if stop.is_cancelled() {
        return Ok(None);
    }
    register_default(config, driver_ctx.as_ref()).await;
    // The subject comes first: the advertisement built from it carries no
    // execution target while this node has no placement subject yet.
    sync_placement_subject(driver_ctx.as_ref(), config).await?;
    seed_node_info(driver_ctx.as_ref(), config).await?;
    let documents = prepare_core_documents(
        driver_ctx.as_ref(),
        config.node_id,
        config.realm_id,
        true,
        true,
    )
    .await?;

    if config.is_initial_node() {
        match ensure_onboarding_secret(
            driver_ctx.as_ref(),
            format!("http://{}", config.http_socket_addr),
            &config.node_state.net_secret_key,
            config.realm_id,
        )
        .await
        {
            Ok(_) => info!("Created initial local onboarding secret for first user registration"),
            Err(error) => {
                return Err(
                    format!("failed to create initial local onboarding secret: {error}").into(),
                );
            }
        }
    }

    if stop.is_cancelled() {
        return Ok(None);
    }
    mark_state_complete(&driver_ctx.storage_handle, &config.node_state).await?;
    Ok(Some(CoreAnnouncement {
        documents,
        allow_genesis: true,
    }))
}

async fn join_realm(
    config: &Config,
    driver_ctx: &Arc<DriverContext>,
    net_handle: &NetHandle,
    phase: &OnboardingPhase,
    stop: &tokio_util::sync::CancellationToken,
) -> Result<Option<CoreAnnouncement>, Box<dyn std::error::Error>> {
    if stop.is_cancelled() {
        return Ok(None);
    }
    let bootstrap_peer = config
        .peer_endpoints
        .first()
        .map(|endpoint| endpoint.id)
        .or_else(|| config.peer_nodes.first().copied());
    let waits = async {
        if matches!(phase, OnboardingPhase::Bootstrapped) {
            fetch_core_documents(
                driver_ctx,
                &config.node_state,
                &config.realm_id,
                bootstrap_peer,
                config.onboarding_sync_timeout(),
            )
            .await?;
        }
        wait_for_placement(
            driver_ctx,
            config.realm_id,
            config.node_id,
            config.device_owner(),
            bootstrap_peer,
            config.onboarding_sync_timeout(),
        )
        .await
    };
    // A peer that does not answer can take minutes; the next start asks it again.
    let Some(joined) = stop.run_until_cancelled(waits).await else {
        return Ok(None);
    };
    joined?;
    if stop.is_cancelled() {
        return Ok(None);
    }
    if matches!(phase, OnboardingPhase::Bootstrapped) {
        mark_onboarding_phase(
            &driver_ctx.storage_handle,
            &config.node_state,
            OnboardingPhase::CoreDocumentsFetched,
        )
        .await?;
        if let Err(error) = net_handle.reload_realm_peers().await {
            warn!(error = %error, "Failed to refresh realm peers after onboarding document fetch");
        }
    }
    warn_ignored_providers(config, driver_ctx.as_ref()).await;
    sync_placement_subject(driver_ctx.as_ref(), config).await?;
    seed_node_info(driver_ctx.as_ref(), config).await?;
    let documents = match is_device(config) {
        true => Vec::new(),
        false => {
            prepare_core_documents(
                driver_ctx.as_ref(),
                config.node_id,
                config.realm_id,
                false,
                true,
            )
            .await?
        }
    };
    if stop.is_cancelled() {
        return Ok(None);
    }
    mark_state_complete(&driver_ctx.storage_handle, &config.node_state).await?;
    Ok(Some(CoreAnnouncement {
        documents,
        allow_genesis: false,
    }))
}

/// A device reads the realm's documents over metadata and publishes none of
/// its own over sync, so it never joins or announces a sync topic.
fn is_device(config: &Config) -> bool {
    matches!(config.node_capabilities, NodeCapabilities::User { .. })
}

async fn provision_realm(
    config: &Config,
    driver_ctx: &Arc<DriverContext>,
    stop: &tokio_util::sync::CancellationToken,
) -> Result<Option<CoreAnnouncement>, Box<dyn std::error::Error>> {
    if stop.is_cancelled() {
        return Ok(None);
    }
    if matches!(
        &config.node_capabilities,
        NodeCapabilities::Management { .. }
    ) {
        drive(
            EnsureConfigOperation::new(EnsureConfigParams {
                actor: Actor {
                    node_id: config.node_id,
                    user_id: UserId::nil(config.realm_id),
                    realm_id: config.realm_id,
                },
                target_node_id: config.node_id,
                target_node_kind: RealmNodeKind::Management,
                metadata_replication_factor: config.metadata_replication_factor,
                realm_description: config.realm_description.clone(),
                create_if_missing: true,
                reject_kind_mismatch: false,
            }),
            driver_ctx.as_ref(),
        )
        .await?;
        register_default(config, driver_ctx.as_ref()).await;
    }
    warn_ignored_providers(config, driver_ctx.as_ref()).await;

    sync_placement_subject(driver_ctx.as_ref(), config).await?;
    seed_node_info(driver_ctx.as_ref(), config).await?;
    let allow_genesis = config.is_initial_node();
    let documents = match is_device(config) {
        true => Vec::new(),
        false => {
            prepare_core_documents(
                driver_ctx.as_ref(),
                config.node_id,
                config.realm_id,
                allow_genesis,
                false,
            )
            .await?
        }
    };
    if stop.is_cancelled() {
        return Ok(None);
    }
    Ok(Some(CoreAnnouncement {
        documents,
        allow_genesis,
    }))
}

/// Warns of login providers in the settings that the realm holds differently or not at all, by
/// their ids alone: an address could carry a secret.
async fn warn_ignored_providers(config: &Config, ctx: &DriverContext) {
    if config.oidc_providers.is_empty() {
        return;
    }
    let Ok(realm) = drive(GetConfigOperation::new(config.realm_id), ctx).await else {
        return;
    };
    let ignored: Vec<_> = (config.oidc_providers.iter())
        .filter(|provider| !realm.oidc_providers.contains(provider))
        .map(|provider| provider.id.as_str())
        .collect();
    if !ignored.is_empty() {
        warn!(
            providers = %ignored.join(", "),
            "The realm holds other login providers than the settings, which count only when the \
             realm is created; change the realm with PUT or DELETE \
             /system/realm/oidc-providers/{{id}} or correct the settings"
        );
    }
}

/// Reconciles this node's advertised placement subject with the realm's
/// placement map before it serves anything. A changed subject blocks governed
/// serving until the local inventory has been revalidated under it.
async fn sync_placement_subject(ctx: &DriverContext, config: &Config) -> Result<(), String> {
    let mode = aruna_ops_identity::placement::policy::subject::SubjectScanMode::Revalidate(
        aruna_core::structs::storage::blob::ManagedCopyQuarantine::Rejoin,
    );
    let sync = aruna_ops_identity::placement::policy::reconcile::SubjectSyncOperation::new(
        config.realm_id,
        config.node_id,
        aruna_ops_identity::placement::policy::reconcile::SubjectTrigger::Reconcile(mode),
        aruna_clock::unix_timestamp_millis(),
    );
    aruna_runner::driver::drive(sync, ctx)
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

async fn seed_node_info(ctx: &DriverContext, config: &Config) -> Result<(), String> {
    let urls = NodeUrls {
        api: config.api_public_url.clone(),
        s3: config.s3_public_url.clone(),
    };
    let facts = node_facts(ctx);
    let seed = SeedInfoOperation::new(config.realm_id, config.node_id, urls, facts, false);
    aruna_runner::driver::drive(seed, ctx)
        .await
        .map_err(|error| error.to_string())
}

/// Replays the event log one page at a time, checking `should_continue` before each page. A
/// stop accepted during a large replay ends at a page boundary with every completed page
/// projected, so no in-flight projection step is abandoned.
async fn replay_until_stopped(
    context: &DriverContext,
    mut should_continue: impl FnMut() -> bool,
) -> Result<usize, MetadataProjectionError> {
    let local_node = context.net_handle.as_ref().map(|net| net.node_id());
    let mut after = None;
    let mut projected = 0usize;
    let mut late = 0usize;
    while should_continue() {
        let page = ReplayPageOperation::new(after.clone(), local_node);
        let (count, next) = match drive(page, context).await {
            Err(MetadataProjectionError::Storage(StorageError::Timeout))
                if late < REPLAY_RETRIES =>
            {
                late += 1;
                warn!(
                    late,
                    "Storage did not answer in time; replaying the metadata page again"
                );
                continue;
            }
            page => page?,
        };
        late = 0;
        projected = projected.saturating_add(count);
        match next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    Ok(projected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::structs::identity::node_state::PersistedNodeIdentity;
    use aruna_ops_identity::document_repository::GetConfigOperation;
    use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};

    /// The settings of a first start with `extra` ones, and a context without discovery.
    async fn first_start(
        extra: &[(&str, &str)],
    ) -> (tempfile::TempDir, Config, NetHandle, Arc<DriverContext>) {
        let temp = tempfile::tempdir().expect("temp dir");
        let mut map: std::collections::BTreeMap<String, String> = [
            (
                "DATABASE_DIR".to_string(),
                temp.path().to_str().expect("utf8 path").to_string(),
            ),
            ("SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("P2P_SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("S3_HOST".to_string(), "127.0.0.1:0".to_string()),
            ("S3_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("PORTAL_MODE".to_string(), "disabled".to_string()),
            ("ARUNA_FJALL_PERSIST_MODE".to_string(), "buffer".to_string()),
        ]
        .into_iter()
        .collect();
        map.extend((extra.iter()).map(|(name, value)| (name.to_string(), value.to_string())));
        let (config, storage) = crate::startup::resources::resolve_settings(
            aruna_config::settings::read_settings_from(&map).expect("settings parse"),
        )
        .await
        .expect("settings resolve");
        let net = NetHandle::new(
            NetConfig {
                bind_addr: "127.0.0.1:0".parse().expect("bind address"),
                secret_key: Some(iroh::SecretKey::from_bytes(&[9u8; 32])),
                realm_id: config.realm_id,
                discovery_method: DiscoveryMethod::None,
                relay_method: RelayMethod::None,
                ..NetConfig::default()
            },
            storage.clone(),
        )
        .await
        .expect("net handle");
        let driver_ctx = Arc::new(DriverContext {
            storage_handle: storage,
            net_handle: Some(net.clone()),
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
        (temp, config, net, driver_ctx)
    }

    #[tokio::test]
    async fn realm_takes_factor() {
        let (_temp, config, net, driver_ctx) =
            first_start(&[("METADATA_REPLICATION_FACTOR", "5")]).await;
        let stop = tokio_util::sync::CancellationToken::new();

        let created = init_realm(&config, &driver_ctx, "Realm", &stop).await;

        assert!(created.expect("the realm is created").is_some());
        let read = GetConfigOperation::new(config.realm_id);
        let realm = drive(read, driver_ctx.as_ref())
            .await
            .expect("realm config");
        assert_eq!(realm.metadata_replication.default_replication_factor, 5);
        let default = (realm.strategies.iter()).find(|strategy| strategy.name == "default");
        assert_eq!(default.expect("default strategy").replica_count, Some(5));
        net.shutdown().await;
    }

    // A stop accepted before preparation starts must return cleanly without
    // touching storage or the network, so the caller can release the acquired
    // resources and report a startup cancellation.
    #[tokio::test]
    async fn cancel_stops_preparation() {
        let (_temp, config, net, driver_ctx) = first_start(&[]).await;
        let stop = tokio_util::sync::CancellationToken::new();
        stop.cancel();

        let result = prepare(&config, &driver_ctx, &net, &stop).await;

        assert!(matches!(result, Ok(None)));
        net.shutdown().await;
    }

    // A stop ends a join whose bootstrap peer never answers, however long it may still wait.
    #[tokio::test]
    async fn stop_ends_join() {
        let (_temp, mut config, net, driver_ctx) = first_start(&[]).await;
        let owner = UserId::nil(config.realm_id);
        config.node_state.identity = PersistedNodeIdentity::User { owner };
        config.peer_nodes = vec![iroh::SecretKey::from_bytes(&[7u8; 32]).public()];
        let stop = tokio_util::sync::CancellationToken::new();
        let phase = OnboardingPhase::Bootstrapped;

        // The join is polled first, so the stop comes while it waits for its peer.
        let join = join_realm(&config, &driver_ctx, &net, &phase, &stop);
        let stopped = async { tokio::join!(join, async { stop.cancel() }) };
        let ended = tokio::time::timeout(std::time::Duration::from_secs(20), stopped).await;

        assert!(matches!(ended, Ok((Ok(None), ()))), "the join went on");
        net.shutdown().await;
    }

    // One slow read does not end the start. A stop ends the tries, and another fault the start.
    #[tokio::test]
    async fn slow_replay_repeats() {
        use aruna_storage::storage::{faults::Fault, memory::MemoryStorage};

        let storage = MemoryStorage::open();
        let context = aruna_runner::testing::test_context(storage.clone());
        let late = Some((0, Fault::Lost { applied: false }));
        MemoryStorage::watch(&storage, late);
        let replayed = replay_until_stopped(&context, || true).await;
        assert_eq!(replayed.expect("the second try answers"), 0);

        MemoryStorage::watch(&storage, late);
        let mut pages = 0;
        let stopped = replay_until_stopped(&context, || {
            pages += 1;
            pages == 1
        });
        assert_eq!(stopped.await.expect("a stop is no fault"), 0);
        assert_eq!(MemoryStorage::watched(&storage).len(), 1);

        MemoryStorage::watch(&storage, Some((0, Fault::Refuse)));
        assert!(replay_until_stopped(&context, || true).await.is_err());
    }

    // Login providers of the settings count only when the realm is created. A later start that
    // finds others in the realm says so, by their ids alone.
    #[tokio::test]
    async fn ignored_provider_warns() {
        let (_dir, config, ctx) = crate::startup::federation::tests::node(&[
            ("OIDC_PROVIDER_IDS", "main"),
            ("OIDC_MAIN_ISSUER", "https://id.example.org"),
            ("OIDC_MAIN_AUDIENCE", "portal-client"),
            ("OIDC_MAIN_DISCOVERY_URL", "https://id.example.org/openid"),
        ])
        .await;
        let log = tempfile::NamedTempFile::new().expect("log file");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(log.reopen().expect("log writer"))
            .with_ansi(false)
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);

        // Without a network the start ends later on, after the settings were compared.
        let stop = tokio_util::sync::CancellationToken::new();
        let _ = provision_realm(&config, &Arc::new(ctx), &stop).await;

        drop(guard);
        let written = std::fs::read_to_string(log.path()).expect("log text");
        let warning = (written.lines()).find(|line| line.contains("login providers"));
        let warning = warning.expect("the start names the provider");
        assert!(warning.contains("WARN") && warning.contains("main"));
        assert!(!warning.contains("id.example.org") && !warning.contains("portal-client"));
    }
}
