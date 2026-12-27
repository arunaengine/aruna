//! Unit tests for environment settings parsing, validation and cross-field checks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::backends::reject_token_clashes;
use super::env::parse_node_labels;
use super::https::HTTPS_KEYS;
use super::*;
use aruna_core::listener::S3ServerTimeouts;
use aruna_wire::portal::{LegalDocument, LegalSource};

/// A minimal valid operator environment; each case overrides what it
/// exercises. Parsing never reads the process environment.
fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut env = BTreeMap::from([
        (
            "DATABASE_DIR".to_string(),
            "/tmp/aruna-settings".to_string(),
        ),
        ("SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("PORTAL_MODE".to_string(), "disabled".to_string()),
        ("ARUNA_FJALL_PERSIST_MODE".to_string(), "buffer".to_string()),
    ]);
    for (key, value) in pairs {
        env.insert((*key).to_string(), (*value).to_string());
    }
    env
}

fn parse(pairs: &[(&str, &str)]) -> Result<Settings, SetupError> {
    read_settings_from(&env(pairs))
}

fn invalid_key(error: SetupError) -> &'static str {
    match error {
        SetupError::InvalidConfigValue { key, .. } => key,
        other => panic!("expected InvalidConfigValue, got {other:?}"),
    }
}

#[test]
fn missing_path_named() {
    let mut raw = env(&[]);
    raw.remove("DATABASE_DIR");
    let error = read_settings_from(&raw).unwrap_err();
    assert_eq!(
        error.to_string(),
        "missing required config value DATABASE_DIR"
    );
    assert!(matches!(
        error,
        SetupError::MissingConfigValue("DATABASE_DIR")
    ));
}

// A folder that is there but empty counts as not set. As a path it would be the current folder,
// where the node would make its files and remove what has the name of its own.
#[test]
fn empty_folders_default() {
    let folders = [
        "DOCUMENT_SYNC_STORAGE_PATH",
        "CRAQLE_STORAGE_PATH",
        "SPOOL_PATH",
        "CONTENT_DIR",
    ];
    let settings = parse(&folders.map(|name| (name, ""))).unwrap();
    let root = std::path::Path::new("/tmp/aruna-settings");
    assert_eq!(settings.old_sync_path, None);
    assert_eq!(settings.metadata_storage_path, "/tmp/aruna-settings/craqle");
    assert_eq!(settings.spool_path, root.join("spool"));
    assert_eq!(settings.blob_root, "/tmp/aruna-settings/blobstore");
    let earlier = [
        ("DATABASE_DIR", ""),
        ("STORAGE_PATH", "/old"),
        ("BLOB_ROOT", "/files"),
    ];
    let settings = parse(&earlier).unwrap();
    assert_eq!(
        (&*settings.storage_path, &*settings.blob_root),
        ("/old", "/files")
    );
    let error = parse(&[("DATABASE_DIR", "")]).unwrap_err();
    assert_eq!(invalid_key(error), "DATABASE_DIR");
}

#[test]
fn content_dir_default() {
    let settings = parse(&[]).unwrap();
    assert_eq!(settings.storage_path, "/tmp/aruna-settings");
    assert_eq!(settings.blob_root, "/tmp/aruna-settings/blobstore");
}

#[test]
fn content_dir_separate() {
    let settings = parse(&[("CONTENT_DIR", "/srv/aruna-content")]).unwrap();
    assert_eq!(settings.storage_path, "/tmp/aruna-settings");
    assert_eq!(settings.blob_root, "/srv/aruna-content");
    assert_eq!(settings.metadata_storage_path, "/tmp/aruna-settings/craqle");
}

#[test]
fn rocrate_limits_parse() {
    let settings = parse(&[]).unwrap();
    assert_eq!(settings.rocrate_limits, RoCrateLimits::default());

    let values = [1u64, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 11];
    let pairs: Vec<(&str, String)> = [
        "ROCRATE_DIRECT_UPLOAD_BYTES",
        "ROCRATE_IMPORT_SOURCE_BYTES",
        "ROCRATE_EXPANDED_IMPORT_BYTES",
        "ROCRATE_EXPORT_ARTIFACT_BYTES",
        "ROCRATE_MAX_ENTRIES",
        "ROCRATE_METADATA_BYTES",
        "ROCRATE_KEY_BYTES",
        "ROCRATE_UPLOAD_RETENTION_MS",
        "ROCRATE_JOB_RETENTION_MS",
        "ROCRATE_MAX_ACTIVE_JOBS",
        "ROCRATE_HOLDER_TTL_MS",
        "ROCRATE_HOLDER_REFRESH_MS",
    ]
    .into_iter()
    .zip(values)
    .map(|(key, value)| (key, value.to_string()))
    .collect();
    let pairs: Vec<(&str, &str)> = pairs
        .iter()
        .map(|(key, value)| (*key, value.as_str()))
        .collect();
    let settings = parse(&pairs).unwrap();
    assert_eq!(
        settings.rocrate_limits,
        RoCrateLimits {
            direct_upload_bytes: 1,
            import_source_bytes: 2,
            expanded_import_bytes: 3,
            export_artifact_bytes: 4,
            max_entries: 5,
            metadata_bytes: 6,
            key_bytes: 7,
            upload_retention_ms: 8,
            artifact_retention_ms: 9,
            max_active_jobs: 10,
            holder_ttl_ms: 12,
            holder_refresh_ms: 11,
        }
    );
}

#[test]
fn rocrate_limits_rejected() {
    assert_eq!(
        invalid_key(parse(&[("ROCRATE_MAX_ENTRIES", "0")]).unwrap_err()),
        "ROCRATE_MAX_ENTRIES"
    );
    let error = parse(&[
        ("ROCRATE_HOLDER_TTL_MS", "5"),
        ("ROCRATE_HOLDER_REFRESH_MS", "5"),
    ])
    .unwrap_err();
    assert_eq!(invalid_key(error), "ROCRATE_HOLDER_REFRESH_MS");
}

#[test]
fn timeout_overrides() {
    let settings = parse(&[
        ("ONBOARDING_BOOTSTRAP_TIMEOUT_SECS", "240"),
        ("ONBOARDING_DOCUMENT_SYNC_TIMEOUT_SECS", "300"),
        ("S3_INITIAL_REQUEST_TIMEOUT_SECS", "45"),
        ("S3_CONNECTION_IDLE_TIMEOUT_SECS", "90"),
        ("S3_STREAM_LIFETIME_TIMEOUT_SECS", "600"),
    ])
    .unwrap();
    assert_eq!(settings.bootstrap_timeout_secs, 240);
    assert_eq!(settings.sync_timeout_secs, 300);
    assert_eq!(settings.request_timeout_secs, 45);
    assert_eq!(settings.connection_idle_secs, 90);
    assert_eq!(settings.stream_lifetime_secs, 600);

    let settings = parse(&[]).unwrap();
    let defaults = S3ServerTimeouts::default();
    assert_eq!(settings.bootstrap_timeout_secs, 120);
    assert_eq!(settings.sync_timeout_secs, 60);
    assert_eq!(
        settings.request_timeout_secs,
        defaults.initial_request.as_secs()
    );
    assert_eq!(
        settings.connection_idle_secs,
        defaults.connection_idle.as_secs()
    );
    assert_eq!(
        settings.stream_lifetime_secs,
        defaults.stream_lifetime.as_secs()
    );
}

#[test]
fn listener_pair_required() {
    let settings = parse(&[("S3_HOST", ""), ("S3_ADDRESS", "")]).unwrap();
    assert!(settings.s3_host.is_none());
    assert!(settings.s3_address.is_none());

    assert!(matches!(
        parse(&[("S3_HOST", "127.0.0.1:0")]).unwrap_err(),
        SetupError::MissingConfigValue("S3_ADDRESS")
    ));
    assert!(matches!(
        parse(&[("S3_ADDRESS", "127.0.0.1:0")]).unwrap_err(),
        SetupError::MissingConfigValue("S3_HOST")
    ));

    let settings = parse(&[("S3_HOST", "127.0.0.1:0"), ("S3_ADDRESS", "127.0.0.1:0")]).unwrap();
    assert_eq!(settings.s3_host.as_deref(), Some("127.0.0.1:0"));
    assert_eq!(settings.s3_address.as_deref(), Some("127.0.0.1:0"));
}

#[test]
fn public_url_schemes() {
    for value in ["http://localhost:1337", "https://s3.example.test/base/"] {
        assert!(parse(&[("API_PUBLIC_URL", value)]).is_ok());
    }
    for value in [
        "file:///tmp/s3",
        "mailto:admin@example.test",
        "ftp://s3.example.test",
        "https://",
        "/relative/path",
    ] {
        let error = parse(&[("API_PUBLIC_URL", value)]).unwrap_err();
        assert_eq!(invalid_key(error), "API_PUBLIC_URL");
    }
}

#[test]
fn registry_url_parsing() {
    // Unset keeps the global default, a value replaces it and an empty value turns it off.
    let default = parse(&[]).unwrap().registry_url;
    assert_eq!(
        default.unwrap().as_str(),
        "https://registry.aruna-engine.org/"
    );
    let custom = parse(&[("FEDERATION_REGISTRY_URL", "https://registry.example.org")]);
    assert_eq!(
        custom.unwrap().registry_url.unwrap().as_str(),
        "https://registry.example.org/"
    );
    for value in ["", "  "] {
        let parsed = parse(&[("FEDERATION_REGISTRY_URL", value)]).unwrap();
        assert_eq!(parsed.registry_url, None);
    }
    for value in ["http://registry.example.org", "registry.example.org"] {
        let error = parse(&[("FEDERATION_REGISTRY_URL", value)]).unwrap_err();
        assert_eq!(invalid_key(error), "FEDERATION_REGISTRY_URL");
    }
}

#[test]
fn persist_policy_validation() {
    assert_eq!(
        parse(&[]).unwrap().fjall_persist_policy,
        FjallPersistPolicy::default()
    );
    assert!(parse(&[("ARUNA_FJALL_PERSIST_MODE", "sync_all")]).is_ok());
    let error = parse(&[("ARUNA_FJALL_PERSIST_MODE", "nonsense")]).unwrap_err();
    assert_eq!(invalid_key(error), "ARUNA_FJALL_PERSIST_MODE");
}

// Fjall unless set, and only a database that keeps its rows over a restart.
#[test]
fn database_name_validation() {
    assert_eq!(parse(&[]).unwrap().database, DatabaseKind::Fjall);
    for (name, kind) in [
        ("fjall", DatabaseKind::Fjall),
        ("sqlite", DatabaseKind::Sqlite),
    ] {
        let parsed = parse(&[("ARUNA_DATABASE", name)]).unwrap();
        assert_eq!(parsed.database, kind);
    }
    for name in ["memory", "postgres", ""] {
        let error = parse(&[("ARUNA_DATABASE", name)]).unwrap_err();
        let shown = error.to_string();
        assert!(shown.ends_with("expected one of: fjall, sqlite"), "{shown}");
        assert_eq!(invalid_key(error), "ARUNA_DATABASE");
    }
}

// A credential in the wrong variable stays out of the error.
#[test]
fn bad_value_hidden() {
    for key in [
        "ARUNA_DATABASE",
        "ARUNA_FJALL_PERSIST_MODE",
        "ARUNA_FJALL_CACHE_MIB",
        "ARUNA_NODE_LABELS",
        "API_PUBLIC_URL",
        "MCP",
    ] {
        let error = parse(&[(key, "s3cr3t")]).unwrap_err().to_string();
        assert!(error.contains(key) && !error.contains("s3cr3t"), "{error}");
    }
}

// The cache is set in MiB, defaults to the storage default and refuses zero.
#[test]
fn cache_size_validation() {
    assert_eq!(parse(&[]).unwrap().fjall_cache_bytes, CACHE_BYTES);
    let raised = parse(&[("ARUNA_FJALL_CACHE_MIB", "4096")]).unwrap();
    assert_eq!(raised.fjall_cache_bytes, 4 << 30);
    let error = parse(&[("ARUNA_FJALL_CACHE_MIB", "0")]).unwrap_err();
    assert_eq!(invalid_key(error), "ARUNA_FJALL_CACHE_MIB");
}

// Milliseconds from which a database call is reported as slow; zero would report every call.
#[test]
fn slow_call_validation() {
    assert_eq!(parse(&[]).unwrap().fjall_slow_call, SLOW_CALL);
    let raised = parse(&[("ARUNA_FJALL_SLOW_CALL_MS", "400")]).unwrap();
    assert_eq!(raised.fjall_slow_call, Duration::from_millis(400));
    let error = parse(&[("ARUNA_FJALL_SLOW_CALL_MS", "0")]).unwrap_err();
    assert_eq!(invalid_key(error), "ARUNA_FJALL_SLOW_CALL_MS");
}

#[test]
fn hang_limit_conventions() {
    assert_eq!(parse(&[]).unwrap().hang_limits, HangLimits::DEFAULT);
    let pairs = [
        ("HANG_LIMIT_NET_SECS", "90"),
        ("HANG_LIMIT_TASK_SECS", "off"),
    ];
    let limits = parse(&pairs).unwrap().hang_limits;
    assert_eq!(limits.net, Some(Duration::from_secs(90)));
    assert_eq!(limits.task, None);
    assert_eq!(limits.storage, HangLimits::DEFAULT.storage);
    assert_eq!(
        invalid_key(parse(&[("HANG_LIMIT_STORAGE_SECS", "0")]).unwrap_err()),
        "HANG_LIMIT_STORAGE_SECS"
    );
}

#[test]
fn event_recording_conventions() {
    assert!(!parse(&[]).unwrap().event_recording);
    let enabled = parse(&[("EVENT_RECORDING", "enabled")]).unwrap();
    assert!(enabled.event_recording);
    assert_eq!(
        invalid_key(parse(&[("EVENT_RECORDING", "maybe")]).unwrap_err()),
        "EVENT_RECORDING"
    );
}

#[test]
fn parses_disabled_features() {
    assert!(parse(&[]).unwrap().disabled_features.is_empty());
    let list = [("ARUNA_DISABLED_FEATURES", " shares, s3-keys ,,")];
    let expected = BTreeSet::from([Feature::Shares, Feature::S3Keys]);
    assert_eq!(parse(&list).unwrap().disabled_features, expected);
    let unknown = [("ARUNA_DISABLED_FEATURES", "shares,compute")];
    assert_eq!(
        invalid_key(parse(&unknown).unwrap_err()),
        "ARUNA_DISABLED_FEATURES"
    );
}

#[test]
fn assistant_proxy_conventions() {
    assert!(parse(&[]).unwrap().assistant_proxy);
    assert!(
        parse(&[("ASSISTANT_PROXY", "enabled")])
            .unwrap()
            .assistant_proxy
    );
    assert!(
        !parse(&[("ASSISTANT_PROXY", "disabled")])
            .unwrap()
            .assistant_proxy
    );
    assert_eq!(
        invalid_key(parse(&[("ASSISTANT_PROXY", "maybe")]).unwrap_err()),
        "ASSISTANT_PROXY"
    );
}

#[test]
fn node_labels_validation() {
    assert!(parse(&[]).unwrap().node_labels.is_empty());
    let settings = parse(&[("ARUNA_NODE_LABELS", "a=1, b = two")]).unwrap();
    assert_eq!(
        settings.node_labels,
        BTreeMap::from([
            ("a".to_string(), "1".to_string()),
            ("b".to_string(), "two".to_string())
        ])
    );
    for raw in [
        "aruna-engine.org/kind=server",
        "aruna-engine.org/location=lab",
        "aruna-engine.org/storage-class/gold=yes",
        "a",
        "=x",
    ] {
        assert_eq!(
            invalid_key(parse(&[("ARUNA_NODE_LABELS", raw)]).unwrap_err()),
            "ARUNA_NODE_LABELS",
            "labels `{raw}` must be rejected"
        );
    }
}

#[test]
fn oidc_providers_parse() {
    assert!(parse(&[]).unwrap().oidc_providers.is_empty());
    let settings = parse(&[
        // An id named twice is one provider.
        ("OIDC_PROVIDER_IDS", "keycloak, keycloak"),
        ("OIDC_KEYCLOAK_ISSUER", "https://issuer.example"),
        ("OIDC_KEYCLOAK_AUDIENCE", "aruna"),
        (
            "OIDC_KEYCLOAK_DISCOVERY_URL",
            "https://issuer.example/.well-known",
        ),
    ])
    .unwrap();
    assert_eq!(settings.oidc_providers.len(), 1);
    assert_eq!(settings.oidc_providers[0].id, "keycloak");

    let incomplete = parse(&[
        ("OIDC_PROVIDER_IDS", "keycloak"),
        ("OIDC_KEYCLOAK_ISSUER", "https://issuer.example"),
    ]);
    assert_eq!(
        incomplete.unwrap_err().to_string(),
        "missing required config value OIDC_KEYCLOAK_AUDIENCE"
    );
}

// Every bad integer names its key, so the operator finds it without reading the source.
#[test]
fn bad_integers_named() {
    let hosting = ("APPLETS_DOMAIN", "apps.example.org");
    let edge_key = ("APPLETS_EDGE_KEY_SHA256", "ab".repeat(32));
    let image = format!("registry.example.org/builder@sha256:{}", "ab".repeat(32));
    for key in [
        "MAX_CONCURRENT_UNI_STREAMS",
        "MAX_CONCURRENT_BIDI_STREAMS",
        "BLOB_MAX_BUCKET_SIZE",
        "BLOB_CONTROL_PLANE_CONNECT_TIMEOUT_SECS",
        "BLOB_CONTROL_PLANE_IO_TIMEOUT_SECS",
        "BLOB_TRANSFER_IDLE_TIMEOUT_SECS",
        "MAX_HTTP_BODY_SIZE",
        "METADATA_REPLICATION_FACTOR",
        "ARUNA_NODE_WEIGHT",
        "APPLETS_MAX_ORIGINS",
        "APPLETS_MAX_DRAFTS",
        "APPLETS_DRAFT_TTL_HOURS",
    ] {
        let error = parse(&[
            hosting,
            (edge_key.0, &edge_key.1),
            ("APPLETS_BUILD_BACKEND", "docker"),
            ("APPLETS_BUILD_IMAGE", &image),
            (key, "12x"),
        ])
        .unwrap_err();
        assert_eq!(invalid_key(error), key);
    }
    let weight = parse(&[("ARUNA_NODE_WEIGHT", " 7 ")]).unwrap();
    assert_eq!(weight.node_weight, Some(7));
}

/// Keeps the name of every setting the parser asks for.
struct Asked {
    env: BTreeMap<String, String>,
    names: std::cell::RefCell<BTreeSet<String>>,
}

impl SettingsEnv for Asked {
    fn var(&self, key: &str) -> Option<String> {
        self.names.borrow_mut().insert(key.to_string());
        self.env.var(key)
    }
}

// A setting the parser reads and the list of known names lacks would be reported as a typo.
#[test]
fn read_names_known() {
    let asked = Asked {
        env: env(&[("ARUNA_VFS_NFS_LISTEN_ADDR", "127.0.0.1:2049")]),
        names: Default::default(),
    };
    let _ = read_settings_from(&asked);
    let names = asked.names.into_inner();
    let aruna = names.iter().filter(|name| name.starts_with("ARUNA_"));
    assert!(aruna.clone().count() > 10, "the parser reads the settings");
    let unknown: Vec<_> = aruna.filter(|name| !is_known(name)).collect();
    assert!(unknown.is_empty(), "missing in names.rs: {unknown:?}");
}

#[test]
fn portal_artifact_requirements() {
    assert!(matches!(parse(&[]).unwrap().portal, PortalConfig::Disabled));
    assert_eq!(
        invalid_key(parse(&[("PORTAL_MODE", "carrier-pigeon")]).unwrap_err()),
        "PORTAL_MODE"
    );

    let base = [
        ("PORTAL_MODE", "artifact"),
        ("PORTAL_ARTIFACT_URL", "https://portal.example/app.tar.gz"),
        ("PORTAL_DIR", "/var/lib/aruna/portal"),
        ("PORTAL_SOCKET_ADDRESS", "127.0.0.1:8080"),
        ("API_PUBLIC_URL", "https://api.example"),
    ];
    let settings = parse(&base).unwrap();
    let PortalConfig::Artifact {
        socket_addr,
        artifact,
        login,
        ..
    } = settings.portal
    else {
        panic!("artifact portal must parse");
    };
    assert_eq!(login, None);
    assert_eq!(socket_addr.to_string(), "127.0.0.1:8080");
    assert_eq!(
        artifact.artifact_url.as_deref(),
        Some("https://portal.example/app.tar.gz")
    );

    let mut without_dir = base.to_vec();
    without_dir.retain(|(key, _)| *key != "PORTAL_DIR");
    assert!(matches!(
        parse(&without_dir).unwrap_err(),
        SetupError::MissingConfigValue("PORTAL_DIR")
    ));

    let mut without_address = base.to_vec();
    without_address.retain(|(key, _)| *key != "PORTAL_SOCKET_ADDRESS");
    assert!(matches!(
        parse(&without_address).unwrap_err(),
        SetupError::MissingConfigValue("PORTAL_SOCKET_ADDRESS")
    ));

    let mut without_public = base.to_vec();
    without_public.retain(|(key, _)| *key != "API_PUBLIC_URL");
    assert!(matches!(
        parse(&without_public).unwrap_err(),
        SetupError::MissingConfigValue("API_PUBLIC_URL")
    ));
}

#[test]
fn portal_login_parses() {
    let base = [
        ("PORTAL_MODE", "artifact"),
        ("PORTAL_DIR", "/var/lib/aruna/portal"),
        ("PORTAL_SOCKET_ADDRESS", "127.0.0.1:8080"),
        ("API_PUBLIC_URL", "https://api.example"),
    ];
    let login = |value: &'static str| {
        let mut pairs = base.to_vec();
        pairs.push(("PORTAL_LOGIN", value));
        parse(&pairs).map(|settings| match settings.portal {
            PortalConfig::Artifact { login, .. } => login,
            PortalConfig::Disabled => panic!("artifact portal must parse"),
        })
    };

    let parsed = login(r#"{"options":[{"name":"SSO","params":{"kc_idp_hint":"sso"}}]}"#)
        .unwrap()
        .unwrap();
    assert_eq!(parsed.options[0].params["kc_idp_hint"], "sso");
    let upstream = login(
        r#"{"options":[{"name":"LS","provider":"ls","bridge":"https://bridge.example/ls"}]}"#,
    )
    .unwrap()
    .unwrap();
    assert_eq!(upstream.options[0].provider.as_deref(), Some("ls"));
    assert_eq!(
        upstream.options[0].bridge.as_deref(),
        Some("https://bridge.example/ls")
    );
    assert_eq!(login("").unwrap(), None);
    for invalid in [
        r#"{"options":[{"name":" "}]}"#,
        r#"{"options":[{"name":"LS","provider":" "}]}"#,
        r#"{"options":[{"name":"LS","bridge":"http://bridge.example"}]}"#,
        r#"{"options":[{"name":"LS","bridge":"bridge.example"}]}"#,
        r#"{"option":[]}"#,
        "not json",
    ] {
        assert_eq!(invalid_key(login(invalid).unwrap_err()), "PORTAL_LOGIN");
    }
}

fn portal_site(pairs: &[(&str, &str)]) -> Result<(bool, Vec<LegalDocument>), SetupError> {
    let mut all = vec![
        ("PORTAL_MODE", "artifact"),
        ("PORTAL_DIR", "/var/lib/aruna/portal"),
        ("PORTAL_SOCKET_ADDRESS", "127.0.0.1:8080"),
        ("API_PUBLIC_URL", "https://api.example"),
    ];
    all.extend_from_slice(pairs);
    parse(&all).map(|settings| match settings.portal {
        PortalConfig::Artifact { landing, legal, .. } => (landing, legal),
        PortalConfig::Disabled => panic!("artifact portal must parse"),
    })
}

#[test]
fn portal_landing_parses() {
    assert!(portal_site(&[]).unwrap().0);
    assert!(portal_site(&[("PORTAL_LANDING", "")]).unwrap().0);
    assert!(portal_site(&[("PORTAL_LANDING", "enabled")]).unwrap().0);
    assert!(!portal_site(&[("PORTAL_LANDING", "Disabled")]).unwrap().0);
    assert_eq!(
        invalid_key(portal_site(&[("PORTAL_LANDING", "off")]).unwrap_err()),
        "PORTAL_LANDING"
    );
}

#[test]
fn portal_legal_parses() {
    let dir = tempfile::tempdir().unwrap();
    let privacy = dir.path().join("privacy.md");
    std::fs::write(&privacy, "# Privacy\n").unwrap();
    let missing = dir.path().join("missing.md");
    let binary = dir.path().join("binary.md");
    std::fs::write(&binary, [0xff, 0xfe, 0x00]).unwrap();
    let valid = format!(
        r#"[{{"label":"Imprint","url":"https://example.org/imprint"}},
            {{"label":"Privacy","file":{}}}]"#,
        serde_json::to_string(&privacy).unwrap()
    );

    assert!(portal_site(&[]).unwrap().1.is_empty());
    assert_eq!(
        portal_site(&[("PORTAL_LEGAL", &valid)]).unwrap().1,
        vec![
            LegalDocument {
                label: "Imprint".to_string(),
                source: LegalSource::Url("https://example.org/imprint".to_string()),
            },
            LegalDocument {
                label: "Privacy".to_string(),
                source: LegalSource::Markdown("# Privacy\n".to_string()),
            },
        ]
    );
    let both = format!(
        r#"[{{"label":"Terms","url":"https://example.org/terms","file":{}}}]"#,
        serde_json::to_string(&privacy).unwrap()
    );
    let unread = format!(
        r#"[{{"label":"Terms","file":{}}}]"#,
        serde_json::to_string(&missing).unwrap()
    );
    let not_text = format!(
        r#"[{{"label":"Terms","file":{}}}]"#,
        serde_json::to_string(&binary).unwrap()
    );
    let invalid = [
        "not json",
        r#"{"label":"Terms","url":"https://example.org/terms"}"#,
        r#"[{"label":"Terms"}]"#,
        r#"[{"label":" ","url":"https://example.org/terms"}]"#,
        r#"[{"label":"Terms","url":"http://example.org/terms"}]"#,
        r#"[{"label":"Terms","url":"example.org/terms"}]"#,
        r#"[{"label":"Terms","link":"https://example.org/terms"}]"#,
        &both,
        &unread,
        &not_text,
    ];
    for value in invalid {
        let error = portal_site(&[("PORTAL_LEGAL", value)]).unwrap_err();
        assert_eq!(invalid_key(error), "PORTAL_LEGAL", "{value}");
    }
    let repaired = r#"[{"label":"Privacy","url":"https:/example.org/privacy"}]"#;
    assert_eq!(
        portal_site(&[("PORTAL_LEGAL", repaired)]).unwrap().1[0].source,
        LegalSource::Url("https://example.org/privacy".to_string())
    );
}

#[test]
fn portal_site_ignored() {
    let settings = parse(&[
        ("PORTAL_MODE", "disabled"),
        ("PORTAL_LANDING", "off"),
        ("PORTAL_LEGAL", "not json"),
    ])
    .unwrap();
    assert!(matches!(settings.portal, PortalConfig::Disabled));
}

#[test]
fn relay_urls_validate() {
    assert!(
        parse(&[(
            "P2P_ADDITIONAL_RELAY_URLS",
            "https://relay-a.example, https://relay-b.example"
        )])
        .is_ok()
    );
    assert_eq!(
        invalid_key(parse(&[("P2P_ADDITIONAL_RELAY_URLS", "not-a-url")]).unwrap_err()),
        "P2P_ADDITIONAL_RELAY_URLS"
    );
    // A relay URL iroh accepts must stay valid, as it was before the settings split.
    assert!(validate_relay_urls("realm_relay", &["wss://relay.example".to_string()]).is_ok());
}

#[test]
fn duplicate_tokens_rejected() {
    let token = |token: &str| token.to_string();
    assert!(reject_token_clashes(["hot", "cold"].into_iter().map(str::to_string), token).is_ok());
    let error = reject_token_clashes(
        ["hot-store", "hot_store"].into_iter().map(str::to_string),
        token,
    )
    .unwrap_err();
    assert_eq!(invalid_key(error), "BLOB_BACKENDS_PATH");
}

fn with_backends(text: &str) -> Result<Settings, SetupError> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("backends.toml");
    std::fs::write(&file, text).unwrap();
    parse(&[("BLOB_BACKENDS_PATH", file.to_str().unwrap())])
}

// A backends file without `default` keeps the zero-config backend aside, with its root.
#[test]
fn implicit_backend_kept() {
    let named = |name: &str| {
        format!(
            "[backend.{name}]\ntype = \"filesystem\"\nroot = \"/data\"\n\
             multipart_bucket = \"parts\"\ndefault = true\n"
        )
    };
    let settings = with_backends(&named("local")).unwrap();
    let implicit = settings.blob_backends.implicit.expect("kept aside");
    assert_eq!(implicit.root, settings.blob_root);
    let settings = with_backends(&named("default")).unwrap();
    assert!(settings.blob_backends.implicit.is_none());
}

#[test]
fn compute_entries_dormant() {
    let storage = "[backend.a]\ntype = \"filesystem\"\nroot = \"/data\"\n\
                   multipart_bucket = \"parts\"\ndefault = true\n";
    assert!(with_backends(storage).is_ok());
    let slurm = |name: &str| {
        format!(
            "[compute.{name}]\nkind = \"slurm\"\n[compute.{name}.slurm]\nstate_root = \"/{name}\"\n"
        )
    };

    let error = with_backends(&format!("{storage}{}", slurm("hpc"))).unwrap_err();
    assert!(error.to_string().contains("not enabled yet"), "{error}");
    let clash = with_backends(&format!("{storage}{}{}", slurm("hpc-a"), slurm("hpc_a")));
    assert!(clash.unwrap_err().to_string().contains("token HPC_A"));
    // Refused before any destination resolves: the node alone reaches a runtime.
    let reserved = with_backends(&format!("{storage}{}", slurm("default")));
    assert!(
        reserved
            .unwrap_err()
            .to_string()
            .contains("not enabled yet")
    );
}

#[test]
fn node_labels_order() {
    let labels = parse_node_labels(&env(&[("ARUNA_NODE_LABELS", "b=2,a=1")])).unwrap();
    assert_eq!(
        labels.keys().cloned().collect::<Vec<_>>(),
        vec!["a".to_string(), "b".to_string()]
    );
}

/// A native HTTPS node with S3 and a portal; cases override single values.
fn native(pairs: &[(&str, &str)]) -> Result<Settings, SetupError> {
    let mut all = vec![
        ("HTTPS_SOCKET_ADDRESS", "127.0.0.1:0"),
        ("HTTPS_CERTIFICATE_PATH", "/tls/fullchain.pem"),
        ("HTTPS_KEY_PATH", "/tls/privkey.pem"),
        ("API_PUBLIC_URL", "https://api.test"),
        ("S3_HOST", "s3.test"),
        ("S3_ADDRESS", "127.0.0.1:0"),
        ("S3_PUBLIC_URL", "https://s3.test"),
        ("PORTAL_MODE", "artifact"),
        ("PORTAL_DIR", "/tmp/aruna-portal"),
        ("PORTAL_SOCKET_ADDRESS", "127.0.0.1:0"),
        ("PORTAL_PUBLIC_URL", "https://portal.test"),
        ("CORS_ALLOWED_ORIGINS", "https://portal.test"),
    ];
    all.extend_from_slice(pairs);
    parse(&all)
}

fn native_key(pairs: &[(&str, &str)]) -> &'static str {
    match native(pairs) {
        Err(SetupError::InvalidConfigValue { key, .. }) => key,
        Err(SetupError::MissingConfigValue(key)) => key,
        Err(other) => panic!("expected a config value error, got {other:?}"),
        Ok(_) => panic!("expected {pairs:?} to be refused"),
    }
}

#[test]
fn native_https_parses() {
    let settings = native(&[("REDIRECT_SOCKET_ADDRESS", "127.0.0.1:8080")]).unwrap();
    let https = settings.https.expect("native HTTPS is on");
    assert_eq!(https.key, PathBuf::from("/tls/privkey.pem"));
    assert_eq!(https.redirect, Some("127.0.0.1:8080".parse().unwrap()));
    assert_eq!(
        https.routes.origin(aruna_core::listener::HostRoute::Portal),
        Some("https://portal.test")
    );
    assert!(parse(&[]).unwrap().https.is_none());
}

#[test]
fn https_needs_address() {
    for key in HTTPS_KEYS {
        let error = parse(&[(key, "/tls/file.pem")]).unwrap_err();
        assert_eq!(invalid_key(error), key);
    }
    assert_eq!(
        native_key(&[("HTTPS_KEY_PATH", "")]),
        "HTTPS_KEY_PATH",
        "an empty key path is refused"
    );
    assert_eq!(
        native_key(&[("REDIRECT_SOCKET_ADDRESS", "127.0.0.1:0")]),
        "REDIRECT_SOCKET_ADDRESS"
    );
}

#[test]
fn https_origin_only() {
    for value in [
        "http://api.test",
        "https://10.0.0.1",
        "https://user@api.test",
        "https://api.test/aruna",
        "https://api.test/?a=1",
        "https://api.test/#top",
    ] {
        assert_eq!(native_key(&[("API_PUBLIC_URL", value)]), "API_PUBLIC_URL");
        assert!(
            parse(&[("API_PUBLIC_URL", value)]).is_ok(),
            "ingress mode keeps accepting {value}"
        );
    }
    let settings = native(&[("API_PUBLIC_URL", "https://api.test:8443/")]).unwrap();
    assert_eq!(
        settings
            .https
            .unwrap()
            .routes
            .origin(aruna_core::listener::HostRoute::Rest),
        Some("https://api.test:8443")
    );
}

#[test]
fn s3_host_matches() {
    assert_eq!(native_key(&[("S3_HOST", "storage.internal")]), "S3_HOST");
    let native = native(&[("S3_HOST", "S3.Test")]).unwrap();
    assert_eq!(native.s3_host.as_deref(), Some("s3.test"));
    let ingress = parse(&[("S3_HOST", "S3.Test"), ("S3_ADDRESS", "127.0.0.1:0")]).unwrap();
    assert_eq!(ingress.s3_host.as_deref(), Some("S3.Test"));
}

#[test]
fn routes_need_hosts() {
    assert_eq!(
        native_key(&[("PORTAL_PUBLIC_URL", "https://api.test")]),
        "PORTAL_PUBLIC_URL"
    );
    assert_eq!(
        native_key(&[("API_PUBLIC_URL", "https://api.s3.test")]),
        "API_PUBLIC_URL"
    );
    assert_eq!(native_key(&[("S3_PUBLIC_URL", "")]), "S3_PUBLIC_URL");
    assert_eq!(
        native_key(&[("PORTAL_PUBLIC_URL", "")]),
        "PORTAL_PUBLIC_URL"
    );
}

#[test]
fn cors_allows_portal() {
    assert_eq!(
        native_key(&[("CORS_ALLOWED_ORIGINS", "https://other.test")]),
        "CORS_ALLOWED_ORIGINS"
    );
    for value in ["*", "https://portal.test/"] {
        assert!(
            native(&[("CORS_ALLOWED_ORIGINS", value)]).is_ok(),
            "{value}"
        );
    }
}

#[test]
fn applets_domain_isolated() {
    let hash = "a".repeat(64);
    let base = |extra: &[(&str, &str)]| {
        let mut pairs = vec![
            ("APPLETS_DOMAIN", "apps.example.net"),
            ("APPLETS_EDGE_KEY_SHA256", hash.as_str()),
            ("APPLETS_PORTAL_ORIGIN", "https://portal.example.org/"),
            ("API_PUBLIC_URL", "https://api.example.org"),
            ("S3_PUBLIC_URL", "https://s3.example.org"),
            ("OIDC_PROVIDER_IDS", "main"),
            ("OIDC_MAIN_ISSUER", "https://id.example.org/realms/aruna"),
            ("OIDC_MAIN_AUDIENCE", "aruna"),
            (
                "OIDC_MAIN_DISCOVERY_URL",
                "https://id.example.org/realms/aruna/.well-known/openid-configuration",
            ),
        ];
        pairs.extend_from_slice(extra);
        parse(&pairs)
    };
    let ok = base(&[]).unwrap();
    let hosting = ok.applets.hosting.unwrap();
    assert_eq!(
        hosting.portal_origin.as_deref(),
        Some("https://portal.example.org")
    );
    assert!(
        hosting
            .protected_hosts
            .iter()
            .any(|item| item == "portal.example.org")
    );
    assert!(
        hosting
            .protected_hosts
            .iter()
            .any(|item| item == "id.example.org")
    );
    for clash in [
        ("APPLETS_DOMAIN", "apps.example.org"),
        ("APPLETS_PORTAL_ORIGIN", "https://portal.example.net"),
        ("PORTAL_PUBLIC_URL", "https://portal.example.net"),
        ("API_PUBLIC_URL", "https://api.example.net"),
        ("S3_PUBLIC_URL", "https://s3.example.net"),
        ("OIDC_MAIN_ISSUER", "https://id.example.net/realms/aruna"),
    ] {
        let err = base(&[clash]).unwrap_err();
        assert_eq!(invalid_key(err), "APPLETS_DOMAIN", "{clash:?}");
    }
    assert_eq!(
        invalid_key(base(&[("APPLETS_PORTAL_ORIGIN", "http://portal.example.org")]).unwrap_err()),
        "APPLETS_PORTAL_ORIGIN"
    );
    assert_eq!(
        invalid_key(
            base(&[("APPLETS_PORTAL_ORIGIN", "https://portal.example.org/p")]).unwrap_err()
        ),
        "APPLETS_PORTAL_ORIGIN"
    );
    assert!(base(&[("APPLETS_PORTAL_ORIGIN", "http://localhost:5173")]).is_ok());
}

#[test]
fn vfs_off_default() {
    let settings = parse(&[]).unwrap();
    assert_eq!(settings.vfs, VfsSettings::default());
    assert!(!settings.vfs.enabled());
    assert_eq!(settings.vfs.stage_dir, None);
    assert_eq!(settings.vfs.tombstone_retention_secs, 86_400);
    assert!(settings.vfs.group_stage_bytes <= settings.vfs.node_stage_bytes);
}

#[test]
fn vfs_keys_parse() {
    let vfs = parse(&[
        ("ARUNA_VFS_SMB_LISTEN_ADDR", "0.0.0.0:445"),
        ("ARUNA_VFS_SMB_TUNNEL", "enabled"),
        ("ARUNA_VFS_NFS_LISTEN_ADDR", "0.0.0.0:2049"),
        ("ARUNA_VFS_NFS_CERTIFICATE_PATH", "/tls/nfs.pem"),
        ("ARUNA_VFS_NFS_KEY_PATH", "/tls/nfs.key"),
        ("ARUNA_VFS_NODE_STAGE_BYTES", "100"),
        ("ARUNA_VFS_GROUP_STAGE_BYTES", "50"),
        ("ARUNA_VFS_STAGE_RETENTION_SECS", "3"),
        ("ARUNA_VFS_TOMBSTONE_RETENTION_SECS", "4"),
        ("ARUNA_VFS_NFS_LEASE_SECS", "5"),
        ("ARUNA_VFS_PEER_CONNECTIONS", "6"),
        ("ARUNA_VFS_PRINCIPAL_OPERATIONS", "7"),
    ])
    .unwrap()
    .vfs;
    assert_eq!(
        vfs,
        VfsSettings {
            smb_listen_addr: Some("0.0.0.0:445".parse().unwrap()),
            smb_tunnel: true,
            nfs_listen_addr: Some("0.0.0.0:2049".parse().unwrap()),
            nfs_certificate: Some(PathBuf::from("/tls/nfs.pem")),
            nfs_key: Some(PathBuf::from("/tls/nfs.key")),
            nfs_loopback_cleartext: false,
            stage_dir: Some(PathBuf::from("/tmp/aruna-settings/vfs-stage")),
            node_stage_bytes: 100,
            group_stage_bytes: 50,
            stage_retention_secs: 3,
            tombstone_retention_secs: 4,
            nfs_lease_secs: 5,
            peer_connections: 6,
            principal_operations: 7,
        }
    );
    let tunnel_only = parse(&[("ARUNA_VFS_SMB_TUNNEL", "enabled")]).unwrap().vfs;
    assert!(tunnel_only.enabled());
    assert!(tunnel_only.smb_tunnel);
    assert_eq!(tunnel_only.smb_listen_addr, None);
    assert_eq!(
        tunnel_only.stage_dir,
        Some(PathBuf::from("/tmp/aruna-settings/vfs-stage"))
    );
    let staged = parse(&[
        ("ARUNA_VFS_SMB_LISTEN_ADDR", "127.0.0.1:4445"),
        ("ARUNA_VFS_STAGE_DIR", "/scratch/stage"),
    ])
    .unwrap();
    assert_eq!(staged.vfs.stage_dir, Some(PathBuf::from("/scratch/stage")));
}

#[test]
fn nfs_needs_tls() {
    let nfs = ("ARUNA_VFS_NFS_LISTEN_ADDR", "0.0.0.0:2049");
    let cert = ("ARUNA_VFS_NFS_CERTIFICATE_PATH", "/tls/nfs.pem");
    let key = ("ARUNA_VFS_NFS_KEY_PATH", "/tls/nfs.key");
    let cleartext = ("ARUNA_VFS_NFS_LOOPBACK_CLEARTEXT", "enabled");
    for (pairs, missing) in [
        (vec![nfs], "ARUNA_VFS_NFS_CERTIFICATE_PATH"),
        (vec![nfs, cert], "ARUNA_VFS_NFS_KEY_PATH"),
        (vec![nfs, key], "ARUNA_VFS_NFS_CERTIFICATE_PATH"),
    ] {
        assert!(matches!(
            parse(&pairs).unwrap_err(),
            SetupError::MissingConfigValue(found) if found == missing
        ));
    }
    // Cleartext is a loopback-only development mode.
    let wide = parse(&[nfs, cleartext]).unwrap_err();
    assert_eq!(invalid_key(wide), "ARUNA_VFS_NFS_LISTEN_ADDR");
    let local = parse(&[("ARUNA_VFS_NFS_LISTEN_ADDR", "[::1]:2049"), cleartext]).unwrap();
    assert!(local.vfs.nfs_loopback_cleartext);
    assert_eq!(local.vfs.nfs_certificate, None);
}

#[test]
fn vfs_rejects_values() {
    for (key, value) in [
        ("ARUNA_VFS_SMB_TUNNEL", "yes"),
        ("ARUNA_VFS_NFS_CERTIFICATE_PATH", "/tls/nfs.pem"),
        ("ARUNA_VFS_NFS_LOOPBACK_CLEARTEXT", "enabled"),
        ("ARUNA_VFS_NFS_LOOPBACK_CLEARTEXT", "yes"),
        ("ARUNA_VFS_SMB_LISTEN_ADDR", "not-an-address"),
        ("ARUNA_VFS_NODE_STAGE_BYTES", "0"),
        ("ARUNA_VFS_PEER_CONNECTIONS", "0"),
        ("ARUNA_VFS_NFS_LEASE_SECS", "-1"),
    ] {
        assert_eq!(invalid_key(parse(&[(key, value)]).unwrap_err()), key);
    }
    let error = parse(&[
        ("ARUNA_VFS_NODE_STAGE_BYTES", "10"),
        ("ARUNA_VFS_GROUP_STAGE_BYTES", "11"),
    ])
    .unwrap_err();
    assert_eq!(invalid_key(error), "ARUNA_VFS_GROUP_STAGE_BYTES");
    let zero = VfsSettings {
        principal_operations: 0,
        ..VfsSettings::default()
    };
    assert_eq!(
        invalid_key(zero.validate().unwrap_err()),
        "ARUNA_VFS_PRINCIPAL_OPERATIONS"
    );
}
