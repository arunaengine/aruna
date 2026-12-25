//! Tests listener exits, partial bind cleanup, HTTPS bind failures and session listener shutdown.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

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
        (None, None),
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
        (None, None),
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

// The operator's `[egress] deny` list also holds for the provider address a user registers.
#[tokio::test]
async fn assistant_obeys_deny() {
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::RealmConfigDocument;
    use aruna_ops_identity::auth::create_token::{CreateTokenConfig, mint_token};
    let temp = tempfile::tempdir().expect("temp dir");
    let root = temp.path().to_str().expect("utf8 path");
    let backends = format!("{root}/backends.toml");
    let file = format!(
        "[backend.main]\ntype = \"filesystem\"\nroot = \"{root}/blobs\"\n\
         multipart_bucket = \"parts\"\ndefault = true\n[egress]\ndeny = [\"9.9.9.0/24\"]\n"
    );
    std::fs::write(&backends, file).expect("backends file");
    let rest = free_port();
    let map = [
        ("DATABASE_DIR", format!("{root}/store")),
        ("BLOB_BACKENDS_PATH", backends),
        ("SOCKET_ADDRESS", rest.to_string()),
        ("S3_HOST", "127.0.0.1".to_string()),
        ("S3_ADDRESS", free_port().to_string()),
        ("P2P_SOCKET_ADDRESS", "127.0.0.1:0".to_string()),
        ("PORTAL_MODE", "disabled".to_string()),
        ("ARUNA_FJALL_PERSIST_MODE", "buffer".to_string()),
    ]
    .map(|(key, value)| (key.to_string(), value));
    let map = std::collections::BTreeMap::from(map);
    let settings = aruna_config::settings::read_settings_from(&map).expect("settings parse");
    let settings = crate::startup::resources::resolve_settings(settings).await;
    let (config, storage) = settings.expect("settings resolve");
    let realm_id = config.realm_id;
    let user_id = aruna_core::user::id::UserId::local(ulid::Ulid::from_bytes([5; 16]), realm_id);
    let actor = Actor {
        node_id: config.node_id,
        user_id,
        realm_id,
    };
    let realm = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    let write = aruna_core::effects::StorageEffect::Write {
        key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
        key: realm_id.as_bytes().to_vec().into(),
        value: realm.to_bytes(&actor).expect("realm config").into(),
        txn_id: None,
    };
    storage.send_storage_effect(write).await;
    let token = CreateTokenConfig {
        time: aruna_clock::unix_timestamp_secs(),
        expiry: None,
        user_id,
        realm_id,
        node_capabilities: config.node_capabilities.clone(),
        session: None,
        restrictions: None,
    };
    let token = mint_token(&token, ulid::Ulid::from_bytes([6; 16])).expect("token");
    let shutdown = aruna_scheduler::shutdown::Shutdown::new();
    let bindings = bind(
        &config,
        &VfsSettings::default(),
        (None, None),
        std::sync::Arc::new(aruna_runner::driver::DriverContext::storage_only(storage)),
        aruna_runner::jobs::runtime::JobsRuntime::new_paused(),
        std::sync::Arc::new(aruna_core::metrics::NodeMetrics::new()),
        &shutdown,
    )
    .await
    .expect("the listeners bind");

    let url = format!("http://{rest}/api/v1/system/assistant/providers");
    let mut statuses = Vec::new();
    for host in ["8.8.8.8", "9.9.9.9"] {
        let provider = serde_json::json!({
            "kind": "openai_compatible", "label": "own", "base_url": format!("https://{host}")
        });
        let request = reqwest::Client::new().post(&url).bearer_auth(&token);
        let answer = request.json(&provider).send().await.expect("an answer");
        statuses.push(answer.status().as_u16());
    }
    shutdown.trigger();
    let _ = bindings.rest_handle.await;
    assert_eq!(statuses, [201, 400], "only the denied address is refused");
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
        key: aruna_core::credential_encryption::CredentialEncryptionKey::derive(&secret.to_bytes()),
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
        key: aruna_core::credential_encryption::CredentialEncryptionKey::derive(&secret.to_bytes()),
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
    let mut realm = aruna_core::structs::identity::realm::RealmConfigDocument::default_for_realm(
        config.realm_id,
        vec![aruna_core::structs::identity::realm::OidcProviderConfig {
            id: "idp".into(),
            issuer: "https://auth.example.net/realms/main".into(),
            audience: "client".into(),
            discovery_url: "https://auth.example.net/.well-known/openid-configuration".into(),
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
            key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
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
            key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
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

// Apptainer keeps the logs of finished jobs in its state folder. A folder outside the erased
// ones stays, so the wipe names it; one inside goes with them.
#[tokio::test]
async fn wipe_names_logs() {
    let (dir, config, _ctx) = crate::startup::federation::tests::node(&[]).await;
    let other = tempfile::tempdir().expect("temp dir");
    let plan = |folder: &std::path::Path| {
        let state_root = folder.display().to_string();
        let compute = RuntimeDestination::Apptainer { state_root };
        wipe_plan(&config, &VfsSettings::default(), Some(compute))
    };

    let (roots, unsupported) = plan(other.path());
    assert!(!roots.iter().any(|root| other.path().starts_with(root)));
    let folder = other.path().display().to_string();
    assert!(unsupported.iter().any(|name| name.contains(&folder)));

    let (_, unsupported) = plan(&dir.path().join("compute-state"));
    assert_eq!(unsupported, Vec::<String>::new());
}
