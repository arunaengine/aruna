//! Tests the MCP server over a live HTTP transport: tools, guards, prompts and errors.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::format::Compression;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::SystemTime;

use aruna_api::cors::CorsConfig;
use aruna_api::server::state::ServerState;
use aruna_api::server::{Server, ServerConfig};
use aruna_blob::blob::BlobHandler;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, GROUP_KEYSPACE, OFFERED_DIRECTORY_KEYSPACE, REALM_CONFIG_KEYSPACE,
    S3_BUCKET_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::listener::MAX_BODY_SIZE;
use aruna_core::request_policy::{PolicyKind, RequestPolicy};
use aruna_core::structs::execution::offered_directory::OfferedDirectory;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::{Backend, BackendConfig, BucketInfo};
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::create_token::{CreateTokenConfig, CreateTokenOperation};
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::realm::announce_presence::{
    AnnouncePresenceConfig, AnnouncePresenceOperation,
};
use aruna_ops_identity::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_p2p::NetHandle;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use axum::http::{HeaderValue, header};
use byteview::ByteView;
use ed25519_dalek::SigningKey;
use rmcp::model::{
    CallToolRequestParams, ClientConfig, GetPromptRequestParams, ProtocolVersion,
    ReadResourceRequestParams, ResourceContents,
};
use rmcp::service::RunningService;
use rmcp::transport::{
    StreamableHttpClientTransport, streamable_http_client::StreamableHttpClientTransportConfig,
};
use rmcp::{ClientLifecycleMode, ClientServiceExt, RoleClient};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use ulid::Ulid;

struct Fixture {
    _root: TempDir,
    state: Arc<ServerState>,
    actor: Actor,
    group_id: Ulid,
    token: String,
    net: NetHandle,
}

async fn write_value(state: &ServerState, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    let event = state
        .get_ctx()
        .storage_handle
        .send_effect(aruna_core::effects::Effect::Storage(StorageEffect::Write {
            key_space,
            key: ByteView::from(key),
            value: ByteView::from(value),
            txn_id: None,
        }))
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn setup_fixture() -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let storage = MemoryStorage::open();
    let net = NetHandle::new(aruna_runner::testing::local_net(), storage.clone())
        .await
        .unwrap();
    let node_id = net.node_id();
    let blob = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::FileSystem,
            root: root.path().join("blobs").to_string_lossy().to_string(),
            service_config: HashMap::new(),
            bucket_prefix: Some("mcp_".to_string()),
            max_bucket_size: None,
            multipart_bucket: Some("multipart".to_string()),
            timeouts: Default::default(),
        },
        storage.clone(),
        net.clone(),
    )
    .await
    .unwrap();
    let graph = aruna_rdf_graph::GraphHandle::open(
        root.path().join("metadata"),
        node_id,
        None,
        None,
        aruna_rdf_graph::GraphOptions::default(),
    )
    .unwrap();
    storage.install_metadata_indexes(root.path().join("metadata"));
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: Some(net.clone()),
        blob_handle: Some(blob),
        graph_handle: Some(graph),
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let realm_key = SigningKey::from_bytes(&[31u8; 32]);
    let realm_id = RealmId::from_bytes(realm_key.verifying_key().to_bytes());
    let user_id = UserId::local(Ulid::from_bytes([32u8; 16]), realm_id);
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: Actor {
                user_id: UserId::nil(realm_id),
                ..actor.clone()
            },
            realm_description: "MCP test realm".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        &context,
    )
    .await
    .unwrap();
    drive(
        ClaimInitialOperation::new(ClaimInitialInput {
            actor: actor.clone(),
        }),
        &context,
    )
    .await
    .unwrap();
    // Presence lets the realm bucket search discover this node.
    let presence = AnnouncePresenceConfig {
        realm_id,
        node_id,
        schedule_refresh: false,
    };
    drive(AnnouncePresenceOperation::new(presence), &context)
        .await
        .unwrap();
    let capabilities = NodeCapabilities::management_node(realm_key).unwrap();
    let state = Arc::new(
        ServerState::new(
            context.clone(),
            realm_id,
            node_id,
            capabilities.clone(),
            false,
            None,
            JobsRuntime::new(),
        )
        .await,
    );
    let group_id = Ulid::from_bytes([33u8; 16]);
    let group_auth = GroupAuthorizationDocument::default_group_doc(user_id, realm_id, group_id);
    let group = Group {
        display_name: "MCP group".to_string(),
        group_id,
        realm_id,
        roles: group_auth.roles.keys().copied().collect(),
        owner: user_id,
    };
    let user = User {
        user_id,
        name: "MCP User".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: HashSet::new(),
        attributes: HashMap::new(),
    };
    for (key_space, key, value) in [
        (
            USER_KEYSPACE,
            user_id.to_storage_key(),
            user.to_bytes(&actor).unwrap(),
        ),
        (
            GROUP_KEYSPACE,
            group_id.to_bytes().to_vec(),
            group.to_bytes(&actor).unwrap(),
        ),
        (
            AUTH_KEYSPACE,
            group_id.to_bytes().to_vec(),
            group_auth.to_bytes(&actor).unwrap(),
        ),
        (
            S3_BUCKET_KEYSPACE,
            b"mcp-data".to_vec(),
            BucketInfo {
                group_id,
                created_at: SystemTime::UNIX_EPOCH,
                created_by: user_id,
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            }
            .to_bytes()
            .unwrap(),
        ),
    ] {
        write_value(&state, key_space, key, value).await;
    }
    let token = drive(
        CreateTokenOperation::new(CreateTokenConfig {
            time: chrono::Utc::now().timestamp().max(0) as u64,
            expiry: None,
            user_id,
            realm_id,
            node_capabilities: capabilities,
            session: None,
            restrictions: None,
        })
        .unwrap(),
        &context,
    )
    .await
    .unwrap()
    .expose()
    .to_string();
    Fixture {
        _root: root,
        state,
        actor,
        group_id,
        token,
        net,
    }
}

fn arguments(value: Value) -> serde_json::Map<String, Value> {
    value.as_object().unwrap().clone()
}

type ServerTask = tokio::task::JoinHandle<Result<(), aruna_api::error::ServerSetupError>>;

async fn start_server(state: Arc<ServerState>) -> (String, CancellationToken, ServerTask) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(
        Server::new(
            state,
            ServerConfig {
                http_addr: address,
                max_body_size: MAX_BODY_SIZE,
                cors: CorsConfig::default(),
            },
        )
        .run_with_listener(listener, shutdown.clone()),
    );
    (format!("http://{address}/mcp"), shutdown, task)
}

async fn connect(url: &str, token: &str) -> RunningService<RoleClient, ClientConfig> {
    let transport = StreamableHttpClientTransport::from_config(
        StreamableHttpClientTransportConfig::with_uri(url.to_string())
            .auth_header(token.to_string()),
    );
    ClientConfig::default()
        .serve_with_lifecycle(
            transport,
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            },
        )
        .await
        .unwrap()
}

async fn call(
    client: &RunningService<RoleClient, ClientConfig>,
    tool: &str,
    args: Value,
) -> rmcp::model::CallToolResult {
    let request = match args {
        Value::Null => CallToolRequestParams::new(tool.to_string()),
        value => CallToolRequestParams::new(tool.to_string()).with_arguments(arguments(value)),
    };
    client.call_tool(request).await.unwrap()
}

fn is_error(result: &rmcp::model::CallToolResult) -> bool {
    result.is_error == Some(true)
}

fn code(result: &rmcp::model::CallToolResult) -> String {
    result
        .structured_content
        .as_ref()
        .and_then(|body| body.get("code"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

#[tokio::test]
async fn mcp_transport_contract() {
    let fixture = setup_fixture().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();
    let server_task = tokio::spawn(
        Server::new(
            fixture.state.clone(),
            ServerConfig {
                http_addr: address,
                max_body_size: MAX_BODY_SIZE,
                cors: CorsConfig::default(),
            },
        )
        .run_with_listener(listener, shutdown.clone()),
    );
    let url = format!("http://{address}/mcp");
    let anonymous = reqwest::Client::new()
        .post(&url)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2026-07-28")
        .header("Mcp-Method", "server/discover")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "server/discover",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
                    "io.modelcontextprotocol/clientCapabilities": {}
                }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), reqwest::StatusCode::UNAUTHORIZED);
    assert_eq!(
        anonymous.headers().get(header::WWW_AUTHENTICATE),
        Some(&HeaderValue::from_static("Bearer"))
    );

    let transport = StreamableHttpClientTransport::from_config(
        StreamableHttpClientTransportConfig::with_uri(url).auth_header(fixture.token.clone()),
    );
    let client = ClientConfig::default()
        .serve_with_lifecycle(
            transport,
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            },
        )
        .await
        .unwrap();
    let tools = client.list_tools(None).await.unwrap();
    assert!(tools.tools.iter().any(|tool| tool.name == "whoami"));
    let whoami = client
        .call_tool(CallToolRequestParams::new("whoami"))
        .await
        .unwrap();
    assert_ne!(whoami.is_error, Some(true));

    let profiles = client
        .call_tool(CallToolRequestParams::new("list_profiles"))
        .await
        .unwrap();
    assert_eq!(
        profiles.structured_content.as_ref().unwrap()["documents"],
        json!([])
    );
    let validation = client
        .call_tool(
            CallToolRequestParams::new("validate_dataset").with_arguments(arguments(json!({
                "rocrate": {
                    "@context": "https://w3id.org/ro/crate/1.3/context",
                    "@graph": [
                        {
                            "@id": "ro-crate-metadata.json",
                            "@type": "CreativeWork",
                            "conformsTo": { "@id": "https://w3id.org/ro/crate/1.3" },
                            "about": { "@id": "./" }
                        },
                        {
                            "@id": "./",
                            "@type": "Dataset",
                            "name": "Incomplete dataset"
                        }
                    ]
                }
            }))),
        )
        .await
        .unwrap();
    let validation = validation.structured_content.as_ref().unwrap();
    assert_eq!(validation["accepted"], false);
    assert!(
        validation["structural_violations"]
            .as_array()
            .is_some_and(|items| !items.is_empty())
    );

    // The built-in Process Run Crate profile resolves with no realm document.
    let builtin = client
        .call_tool(
            CallToolRequestParams::new("validate_dataset").with_arguments(arguments(json!({
                "rocrate": {
                    "@context": "https://w3id.org/ro/crate/1.2/context",
                    "@graph": [
                        {
                            "@id": "ro-crate-metadata.json",
                            "@type": "CreativeWork",
                            "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                            "about": { "@id": "./" }
                        },
                        {
                            "@id": "./",
                            "@type": "Dataset",
                            "name": "Unfinished run",
                            "description": "Tagged with the built-in run profile",
                            "datePublished": "2026-08-19",
                            "mentions": { "@id": "#run-1" },
                            "conformsTo": { "@id": "https://w3id.org/ro/wfrun/process/0.5" }
                        },
                        { "@id": "#run-1", "@type": "CreateAction", "name": "Run" }
                    ]
                }
            }))),
        )
        .await
        .unwrap();
    let builtin = builtin.structured_content.as_ref().unwrap();
    assert_eq!(builtin["accepted"], false);
    assert_eq!(
        builtin["profile_iri"],
        "https://w3id.org/ro/wfrun/process/0.5"
    );
    assert_eq!(builtin["profile_revision"], "builtin");
    assert!(
        builtin["findings"].as_array().is_some_and(|findings| {
            findings
                .iter()
                .any(|finding| finding["path"] == "http://schema.org/instrument")
        }),
        "{builtin:#?}"
    );

    let written = client
        .call_tool(
            CallToolRequestParams::new("write_object").with_arguments(arguments(json!({
                "bucket": "mcp-data",
                "key": "roundtrip.txt",
                "text": "hello mcp",
                "content_type": "text/plain"
            }))),
        )
        .await
        .unwrap();
    assert_ne!(written.is_error, Some(true));
    let read = client
        .call_tool(
            CallToolRequestParams::new("read_object").with_arguments(arguments(json!({
                "bucket": "mcp-data",
                "key": "roundtrip.txt"
            }))),
        )
        .await
        .unwrap();
    assert_eq!(
        read.structured_content.as_ref().unwrap()["text"],
        "hello mcp"
    );

    let mut realm = drive(
        GetConfigOperation::new(fixture.state.get_realm_id()),
        &fixture.state.get_ctx(),
    )
    .await
    .unwrap();
    realm.request_policies = vec![RequestPolicy {
        policy_id: Ulid::generate(),
        name: "deny-mcp".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "request.operation.startsWith(\"mcp:\")".to_string(),
        enabled: true,
    }];
    write_value(
        &fixture.state,
        REALM_CONFIG_KEYSPACE,
        fixture.state.get_realm_id().as_bytes().to_vec(),
        realm.to_bytes(&fixture.actor).unwrap(),
    )
    .await;
    let denied = client
        .call_tool(CallToolRequestParams::new("whoami"))
        .await
        .unwrap();
    assert_eq!(denied.is_error, Some(true));

    client.cancel().await.unwrap();
    shutdown.cancel();
    server_task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn context_tools_directory() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;
    let group = fixture.group_id.to_string();

    let groups = call(&client, "list_groups", Value::Null).await;
    assert!(!is_error(&groups));
    let listed = groups.structured_content.as_ref().unwrap();
    assert_eq!(listed["groups"][0]["group_id"], json!(group));

    let counts = call(&client, "count_datasets", Value::Null).await;
    assert!(!is_error(&counts));
    assert_eq!(
        counts.structured_content.as_ref().unwrap()["total"]["dataset_count"],
        json!(0)
    );

    assert!(!is_error(
        &call(&client, "get_realm_info", Value::Null).await
    ));
    assert!(!is_error(
        &call(&client, "get_node_info", Value::Null).await
    ));
    assert!(!is_error(
        &call(&client, "get_group", json!({ "group_id": group })).await
    ));
    assert!(!is_error(
        &call(&client, "list_group_members", json!({ "group_id": group })).await
    ));
    assert!(!is_error(
        &call(&client, "get_group_usage", json!({ "group_id": group })).await
    ));

    let bad = call(&client, "get_group", json!({ "group_id": "not-a-ulid" })).await;
    assert!(is_error(&bad));
    assert_eq!(code(&bad), "Bad request");
    let missing = call(
        &client,
        "get_group",
        json!({ "group_id": ulid::Ulid::generate().to_string() }),
    )
    .await;
    assert!(is_error(&missing));
    assert_eq!(code(&missing), "Not found");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn data_guard_keys() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;

    let buckets = call(&client, "list_buckets", Value::Null).await;
    assert!(!is_error(&buckets));
    let names = buckets.structured_content.as_ref().unwrap()["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["bucket"].as_str())
        .any(|name| name == "mcp-data");
    assert!(names, "the owned bucket is listed");

    let listed = call(&client, "list_objects", json!({ "bucket": "mcp-data" })).await;
    assert!(!is_error(&listed));

    let missing = call(&client, "list_objects", json!({ "bucket": "absent" })).await;
    assert!(is_error(&missing));
    assert_eq!(code(&missing), "Not found");

    let no_key = call(
        &client,
        "read_object",
        json!({ "bucket": "mcp-data", "key": "nope.txt" }),
    )
    .await;
    assert!(is_error(&no_key));
    assert_eq!(code(&no_key), "Not found");

    let traversal = call(
        &client,
        "read_object",
        json!({ "bucket": "mcp-data", "key": "../escape" }),
    )
    .await;
    assert!(is_error(&traversal));
    assert_eq!(code(&traversal), "Bad request");

    let bad_window = call(
        &client,
        "read_object",
        json!({ "bucket": "mcp-data", "key": "notes.txt", "max_bytes": 0 }),
    )
    .await;
    assert!(is_error(&bad_window));
    assert_eq!(code(&bad_window), "Bad request");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn refuses_offered_write() {
    let fixture = setup_fixture().await;
    let bucket = "offered-data";
    let offered = OfferedDirectory {
        bucket: bucket.to_string(),
        group_id: fixture.group_id,
        root: "offered/root".to_string(),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: fixture.actor.user_id,
    };
    write_value(
        &fixture.state,
        OFFERED_DIRECTORY_KEYSPACE,
        bucket.as_bytes().to_vec(),
        offered.to_bytes().unwrap(),
    )
    .await;
    write_value(
        &fixture.state,
        S3_BUCKET_KEYSPACE,
        bucket.as_bytes().to_vec(),
        BucketInfo {
            group_id: fixture.group_id,
            created_at: SystemTime::UNIX_EPOCH,
            created_by: fixture.actor.user_id,
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;

    let refused = call(
        &client,
        "write_object",
        json!({ "bucket": bucket, "key": "note.txt", "text": "no" }),
    )
    .await;
    assert!(is_error(&refused));
    assert_eq!(code(&refused), "Forbidden");
    let reason = refused.structured_content.as_ref().unwrap()["error"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(reason.contains("read-only"), "{reason}");

    // Only the write is guarded; the read reaches the empty object lookup.
    let read = call(
        &client,
        "read_object",
        json!({ "bucket": bucket, "key": "note.txt" }),
    )
    .await;
    assert_eq!(code(&read), "Not found");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn stat_reports_version() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;

    let written = call(
        &client,
        "write_object",
        json!({
            "bucket": "mcp-data",
            "key": "reports/summary.json",
            "text": "{\"ok\":true}",
            "content_type": "application/json"
        }),
    )
    .await;
    assert!(!is_error(&written));
    let version_id = written.structured_content.as_ref().unwrap()["version_id"]
        .as_str()
        .unwrap()
        .to_string();

    let stat = call(
        &client,
        "stat_object",
        json!({
            "bucket": "mcp-data",
            "key": "reports/summary.json",
            "version_id": version_id
        }),
    )
    .await;
    assert!(!is_error(&stat));
    let body = stat.structured_content.as_ref().unwrap();
    assert_eq!(body["version_id"], json!(version_id));
    assert_eq!(body["content_type"], "application/json");
    assert_eq!(body["filename"], "summary.json");
    assert_eq!(body["size"], json!(11));

    let bad_version = call(
        &client,
        "stat_object",
        json!({ "bucket": "mcp-data", "key": "reports/summary.json", "version_id": "nope" }),
    )
    .await;
    assert!(is_error(&bad_version));
    assert_eq!(code(&bad_version), "Bad request");

    let missing = call(
        &client,
        "stat_object",
        json!({ "bucket": "mcp-data", "key": "reports/absent.json" }),
    )
    .await;
    assert!(is_error(&missing));
    assert_eq!(code(&missing), "Not found");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn aggregate_rejects_window() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;

    let bad_unit = call(
        &client,
        "aggregate_objects",
        json!({ "bucket": "mcp-data", "bucket_by": "fortnight" }),
    )
    .await;
    assert!(is_error(&bad_unit));

    let bad_since = call(
        &client,
        "aggregate_objects",
        json!({ "bucket": "mcp-data", "bucket_by": "week", "since": "last tuesday" }),
    )
    .await;
    assert!(is_error(&bad_since));
    assert_eq!(code(&bad_since), "Bad request");

    let inverted = call(
        &client,
        "aggregate_objects",
        json!({
            "bucket": "mcp-data",
            "bucket_by": "week",
            "since": "2026-02-01T00:00:00Z",
            "until": "2026-01-01T00:00:00Z"
        }),
    )
    .await;
    assert!(is_error(&inverted));
    assert_eq!(code(&inverted), "Bad request");

    let empty = call(
        &client,
        "aggregate_objects",
        json!({ "bucket": "mcp-data", "bucket_by": "week" }),
    )
    .await;
    assert!(!is_error(&empty));
    let body = empty.structured_content.as_ref().unwrap();
    assert_eq!(body["bucket_by"], "week");
    assert_eq!(body["total_count"], json!(0));
    assert_eq!(body["truncated"], json!(false));

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn outputs_explain_missing() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;

    let bad_id = call(&client, "list_job_outputs", json!({ "id": "nope" })).await;
    assert!(is_error(&bad_id));
    assert_eq!(code(&bad_id), "Bad request");

    // An id this node cannot resolve is absent or unroutable; either answer must
    // carry the code and name the way back to a usable id.
    let unknown = call(
        &client,
        "list_job_outputs",
        json!({ "id": ulid::Ulid::generate().to_string() }),
    )
    .await;
    assert!(is_error(&unknown));
    let code = code(&unknown);
    assert!(
        code == "Not found" || code == "Service unavailable",
        "unexpected code {code}"
    );
    let reason = unknown.structured_content.as_ref().unwrap()["error"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(reason.contains("list_jobs"), "{reason}");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn metadata_explains_refusals() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;
    let group = fixture.group_id.to_string();
    let unknown = ulid::Ulid::generate().to_string();

    let bad_id = call(&client, "get_dataset", json!({ "id": "nope" })).await;
    assert!(is_error(&bad_id));
    assert_eq!(code(&bad_id), "Bad request");

    let absent = call(&client, "get_dataset", json!({ "id": unknown })).await;
    assert!(is_error(&absent));
    assert_eq!(code(&absent), "Not found");

    let not_profile = call(&client, "get_profile", json!({ "id": unknown })).await;
    assert!(is_error(&not_profile));
    assert_eq!(code(&not_profile), "Not found");

    let bad_iri = call(&client, "find_references", json!({ "iri": "not-an-iri" })).await;
    assert!(is_error(&bad_iri));
    assert_eq!(code(&bad_iri), "Bad request");

    let empty_query = call(&client, "search_datasets", json!({ "q": "" })).await;
    assert!(is_error(&empty_query));
    assert_eq!(code(&empty_query), "Bad request");

    let bad_group = call(
        &client,
        "create_dataset",
        json!({ "group_id": "nope", "path": "datasets/x", "rocrate": { "@graph": [] } }),
    )
    .await;
    assert!(is_error(&bad_group));
    assert_eq!(code(&bad_group), "Bad request");

    let empty_path = call(
        &client,
        "create_dataset",
        json!({ "group_id": group, "path": "///", "rocrate": { "@graph": [] } }),
    )
    .await;
    assert!(is_error(&empty_path));
    assert_eq!(code(&empty_path), "Bad request");

    // A group scope resolves that group's non-public Profiles, so it needs READ.
    let foreign_scope = call(
        &client,
        "validate_dataset",
        json!({ "group_id": unknown, "rocrate": { "@graph": [] } }),
    )
    .await;
    assert!(is_error(&foreign_scope));
    assert_eq!(code(&foreign_scope), "Forbidden");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn metadata_transports_match() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;
    let group = fixture.group_id.to_string();
    let rocrate = json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                "about": { "@id": "urn:dataset:transport-parity" }
            },
            {
                "@id": "urn:dataset:transport-parity",
                "@type": "Dataset",
                "name": "Transport Parity",
                "description": "Created through one transport",
                "datePublished": "2026-01-01",
                "license": { "@id": "https://creativecommons.org/licenses/by/4.0/" }
            }
        ]
    });

    let mut realm = drive(
        GetConfigOperation::new(fixture.state.get_realm_id()),
        &fixture.state.get_ctx(),
    )
    .await
    .unwrap();
    realm.request_policies = vec![RequestPolicy {
        policy_id: Ulid::generate(),
        name: "deny-mcp".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "operation.startsWith(\"mcp:\")".to_string(),
        enabled: true,
    }];
    write_value(
        &fixture.state,
        REALM_CONFIG_KEYSPACE,
        fixture.state.get_realm_id().as_bytes().to_vec(),
        realm.to_bytes(&fixture.actor).unwrap(),
    )
    .await;

    let denied = call(
        &client,
        "create_dataset",
        json!({
            "group_id": group,
            "path": "datasets/transport-parity",
            "rocrate": rocrate.clone()
        }),
    )
    .await;
    assert!(is_error(&denied));
    assert_eq!(code(&denied), "Forbidden");

    let base = url.strip_suffix("/mcp").unwrap();
    let created = reqwest::Client::new()
        .post(format!("{base}/api/v1/metadata"))
        .bearer_auth(&fixture.token)
        .json(&json!({
            "group_id": group,
            "path": "datasets/transport-parity",
            "public": false,
            "rocrate": rocrate
        }))
        .send()
        .await
        .unwrap();
    let status = created.status();
    let body = created.text().await.unwrap();
    assert_eq!(status, reqwest::StatusCode::CREATED, "{body}");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn compute_validates_input() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;
    let group = fixture.group_id.to_string();

    let runtimes = call(&client, "list_runtimes", Value::Null).await;
    assert!(!is_error(&runtimes));
    assert!(
        runtimes.structured_content.as_ref().unwrap()["runtimes"]
            .as_array()
            .is_some_and(|entries| !entries.is_empty())
    );

    let jobs = call(&client, "list_jobs", json!({})).await;
    assert!(!is_error(&jobs));

    let bad_job = call(&client, "get_job", json!({ "id": "nope" })).await;
    assert!(is_error(&bad_job));
    assert_eq!(code(&bad_job), "Bad request");

    let bad_state = call(&client, "list_jobs", json!({ "state": "flying" })).await;
    assert!(is_error(&bad_state));
    assert_eq!(code(&bad_state), "Bad request");

    let bad_cancel = call(&client, "cancel_job", json!({ "id": "nope" })).await;
    assert!(is_error(&bad_cancel));
    assert_eq!(code(&bad_cancel), "Bad request");

    let bad_runtime = call(
        &client,
        "run_script",
        json!({
            "group_id": group,
            "bucket": "mcp-data",
            "runtime": "ruby",
            "script": "print('x')"
        }),
    )
    .await;
    assert!(is_error(&bad_runtime));
    assert_eq!(code(&bad_runtime), "Bad request");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn prompt_names_bucket() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;

    let prompts = client.list_prompts(None).await.unwrap();
    let prompt = prompts
        .prompts
        .iter()
        .find(|prompt| prompt.name == "create-dataset")
        .unwrap();
    let names: Vec<&str> = prompt
        .arguments
        .as_ref()
        .unwrap()
        .iter()
        .map(|argument| argument.name.as_str())
        .collect();
    assert!(names.contains(&"bucket"));
    assert!(names.contains(&"prefix"));
    for argument in prompt.arguments.as_ref().unwrap() {
        if argument.name == "bucket" || argument.name == "prefix" {
            assert_ne!(argument.required, Some(true));
        }
    }

    let result = client
        .get_prompt(
            GetPromptRequestParams::new("create-dataset").with_arguments(arguments(json!({
                "group_id": fixture.group_id.to_string(),
                "bucket": "mcp-data",
                "prefix": "reads/2026/"
            }))),
        )
        .await
        .unwrap();
    let text = result.messages[0].content.as_text().unwrap().text.clone();
    assert!(text.contains("mcp-data"));
    assert!(text.contains("reads/2026/"));
    assert!(text.contains("aruna://docs/dataset-authoring"));
    assert!(text.contains("license"));
    assert!(text.contains("creator"));
    assert!(text.contains("Never invent"));
    assert!(text.contains("s3://bucket/key"));

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn prompt_derives_group() {
    // A bucket alone names the owner; neither argument is refused.
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;

    let result = client
        .get_prompt(
            GetPromptRequestParams::new("create-dataset")
                .with_arguments(arguments(json!({ "bucket": "mcp-data" }))),
        )
        .await
        .unwrap();
    let text = result.messages[0].content.as_text().unwrap().text.clone();
    assert!(text.contains("the group that owns bucket mcp-data"));

    let error = client
        .get_prompt(GetPromptRequestParams::new("create-dataset"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("group_id"));

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

#[tokio::test]
async fn authoring_docs_resource() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;
    let uri = "aruna://docs/dataset-authoring";

    let resources = client.list_resources(None).await.unwrap();
    assert!(
        resources
            .resources
            .iter()
            .any(|resource| resource.uri == uri)
    );

    let read = client
        .read_resource(ReadResourceRequestParams::new(uri))
        .await
        .unwrap();
    let ResourceContents::TextResourceContents { text, .. } = &read.contents[0] else {
        panic!("dataset authoring docs must be text");
    };
    assert!(text.contains("## Inventory the bucket"));
    assert!(text.contains("next_cursor"));
    assert!(text.contains("https://w3id.org/aruna/profile/"));

    let missing = client
        .read_resource(ReadResourceRequestParams::new("aruna://docs/nothing"))
        .await;
    assert!(missing.is_err());

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

/// Publishes `api` as the api address of `node_id`.
async fn publish_api(state: &ServerState, node_id: aruna_core::id::NodeId, api: &str) {
    use aruna_core::keyspaces::NODE_INFO_KEYSPACE;
    use aruna_core::structs::storage::node_info::{
        AdvertisementEpoch, NodeInfoDocument, NodeUrls, NodeUtilization, node_info_key,
    };
    let document = NodeInfoDocument {
        node_id,
        executors: Vec::new(),
        labels: Default::default(),
        urls: NodeUrls {
            api: Some(api.to_string()),
            s3: None,
        },
        utilization: NodeUtilization {
            storage_bytes_used: 0,
            documents_held: None,
            load_permille: None,
            heartbeat_at_ms: 1,
            download_slots: None,
            storage_capacity_bytes: None,
        },
        updated_at_ms: 1,
        epoch: AdvertisementEpoch::default(),
        compute_draining: false,
        leaving: false,
        demand: Default::default(),
        reservation: Default::default(),
    };
    let value = document.to_bytes().unwrap();
    write_value(state, NODE_INFO_KEYSPACE, node_info_key(node_id), value).await;
}

// A data tool call naming another server node runs on that node's /mcp over HTTP with the
// caller's token and its answer names that node; one without an address fails naming it.
#[tokio::test]
async fn forwards_to_holder() {
    let fixture = setup_fixture().await;
    // A second node over the same storage trusts the same token and holds the same bucket.
    let holder = iroh::SecretKey::from_bytes(&[34u8; 32]).public();
    let realm_key = SigningKey::from_bytes(&[31u8; 32]);
    let other = ServerState::new(
        fixture.state.get_ctx(),
        fixture.actor.realm_id,
        holder,
        NodeCapabilities::management_node(realm_key).unwrap(),
        false,
        None,
        JobsRuntime::new(),
    )
    .await;
    let (other_url, other_stop, other_task) = start_server(Arc::new(other)).await;
    // Only server nodes of the realm receive a forwarded call; the silent one has no address.
    let silent = iroh::SecretKey::from_bytes(&[35u8; 32]).public();
    let realm_id = fixture.state.get_realm_id();
    let mut realm = drive(GetConfigOperation::new(realm_id), &fixture.state.get_ctx())
        .await
        .unwrap();
    for node_id in [holder, silent] {
        realm.ensure_node(
            node_id,
            aruna_core::structs::identity::realm::RealmNodeKind::Server,
        );
    }
    let realm = realm.to_bytes(&fixture.actor).unwrap();
    write_value(
        &fixture.state,
        REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        realm,
    )
    .await;
    let base = other_url.trim_end_matches("/mcp");
    publish_api(&fixture.state, holder, &format!("{base}/api/v1")).await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;

    let named = holder.to_string();
    let listed = call(
        &client,
        "list_objects",
        json!({ "bucket": "mcp-data", "node_id": named }),
    )
    .await;
    assert!(!is_error(&listed), "{listed:?}");
    assert_eq!(
        listed.structured_content.as_ref().unwrap()["node_id"],
        named
    );

    let missing = call(
        &client,
        "read_object",
        json!({ "bucket": "mcp-data", "key": "nope.txt", "node_id": named }),
    )
    .await;
    assert_eq!(code(&missing), "Not found");
    let text = missing.structured_content.as_ref().unwrap()["error"].to_string();
    assert!(text.contains(&named), "{text}");

    let unknown = call(
        &client,
        "stat_object",
        json!({ "bucket": "mcp-data", "key": "nope.txt", "node_id": silent.to_string() }),
    )
    .await;
    assert_eq!(code(&unknown), "Service unavailable");

    // A node that is not a server of the realm never gets the caller's token.
    let outsider = iroh::SecretKey::from_bytes(&[36u8; 32])
        .public()
        .to_string();
    let refused = call(
        &client,
        "stat_object",
        json!({ "bucket": "mcp-data", "key": "nope.txt", "node_id": outsider }),
    )
    .await;
    assert_eq!(code(&refused), "Bad request");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    other_stop.cancel();
    other_task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

/// A deny policy with `expression`.
fn deny(expression: &str) -> Vec<RequestPolicy> {
    vec![RequestPolicy {
        policy_id: Ulid::from_bytes([40u8; 16]),
        name: "deny-tools".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: expression.to_string(),
        enabled: true,
    }]
}

/// The tools of `calls` that answer `Forbidden`.
async fn forbidden<'a>(
    client: &RunningService<RoleClient, ClientConfig>,
    calls: &[(&'a str, Value)],
) -> Vec<&'a str> {
    let mut refused = Vec::new();
    for (tool, args) in calls {
        if code(&call(client, tool, args.clone()).await) == "Forbidden" {
            refused.push(*tool);
        }
    }
    refused
}

// A realm policy on the operation name of a tool also stops the tools whose work a REST
// handler does; without a policy none of these calls is forbidden.
#[tokio::test]
async fn realm_policy_stops() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;
    let (group, id) = (fixture.group_id.to_string(), Ulid::from_bytes([41u8; 16]));
    let applet = json!({ "applet_id": id });
    let draft = json!({ "applet_id": id, "build_id": "build" });
    let automation = json!({ "automation_id": id });
    let calls = [
        (
            "applet_create",
            json!({ "group_id": group, "name": "a", "slug": "a" }),
        ),
        ("applet_get", applet.clone()),
        ("applet_source", applet.clone()),
        (
            "applet_commit",
            json!({ "applet_id": id, "base": "main", "message": "m" }),
        ),
        ("applet_release", applet.clone()),
        ("applet_build", applet.clone()),
        ("applet_drafts", applet),
        ("applet_keep_draft", draft.clone()),
        ("applet_delete_draft", draft),
        (
            "applet_request_approval",
            json!({ "applet_id": id, "version": 1, "access": "private" }),
        ),
        ("applet_catalogue", Value::Null),
        (
            "automation_create",
            json!({ "group_id": group, "name": "a", "spec": {} }),
        ),
        (
            "automation_update",
            json!({ "automation_id": id, "expected_revision": 1 }),
        ),
        ("automation_get", automation.clone()),
        ("automation_check", automation.clone()),
        ("automation_request_approval", automation.clone()),
        ("automation_pause", automation),
        (
            "inspect_file",
            json!({ "bucket": "mcp-data", "key": "rows.csv" }),
        ),
        (
            "query_sql",
            json!({ "bucket": "mcp-data", "sql": "SELECT 1", "tables": {} }),
        ),
    ];
    assert!(forbidden(&client, &calls).await.is_empty());

    let realm = GetConfigOperation::new(fixture.state.get_realm_id());
    let mut realm = drive(realm, &fixture.state.get_ctx()).await.unwrap();
    realm.request_policies = deny("operation.startsWith(\"mcp:\")");
    let key = fixture.state.get_realm_id().as_bytes().to_vec();
    let realm = realm.to_bytes(&fixture.actor).unwrap();
    write_value(&fixture.state, REALM_CONFIG_KEYSPACE, key, realm).await;
    let names: Vec<&str> = calls.iter().map(|(tool, _)| *tool).collect();
    assert_eq!(forbidden(&client, &calls).await, names);

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

// The policies of the bucket's group reach the two file tools too, and a stored result counts
// as a write.
#[tokio::test]
async fn group_policy_stops() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;
    let query = json!({ "bucket": "mcp-data", "sql": "SELECT 1", "tables": {} });
    let mut stored = query.clone();
    stored["output"] = json!({ "bucket": "mcp-data", "format": "csv" });
    let mut report = query.clone();
    report["output"] = json!({ "bucket": "mcp-data", "key": "reports/a.csv", "format": "csv" });
    let mut whole = query.clone();
    whole["tables"] = json!({ "rows": { "prefix": "", "format": "csv" } });
    let calls = [
        (
            "inspect_file",
            json!({ "bucket": "mcp-data", "key": "rows.csv" }),
        ),
        ("query_sql", query),
        ("query_sql", whole),
        ("query_sql", stored),
        ("query_sql", report),
    ];
    let (realm_id, group_id) = (fixture.actor.realm_id, fixture.group_id);
    let mut answers = Vec::new();
    for expression in [
        "operation == \"mcp:inspect_file\"",
        "operation == \"mcp:query_sql\"",
        "operation == \"mcp:query_sql\" && permission == \"write\"",
        // The result is judged where it is stored, not by its bucket.
        "permission == \"write\" && !path.contains(\"/reports/\")",
        // An empty prefix names the bucket itself.
        "path.endsWith(\"/\")",
    ] {
        let owner = fixture.actor.user_id;
        let mut group = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
        group.policies = deny(expression);
        let group = group.to_bytes(&fixture.actor).unwrap();
        let key = group_id.to_bytes().to_vec();
        write_value(&fixture.state, AUTH_KEYSPACE, key, group).await;
        answers.push(forbidden(&client, &calls).await);
    }
    let expected = [
        vec!["inspect_file"],
        vec!["query_sql", "query_sql", "query_sql", "query_sql"],
        vec!["query_sql", "query_sql"],
        vec!["query_sql"],
        vec![],
    ];
    assert_eq!(answers, expected);

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}

/// Writes `rules` as the policies of `group_id`, which `owner` administers.
async fn write_rules(
    fixture: &Fixture,
    (group_id, owner): (Ulid, UserId),
    rules: Vec<RequestPolicy>,
) {
    let realm_id = fixture.actor.realm_id;
    let mut auth = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    auth.policies = rules;
    let group = Group {
        display_name: "Owners".to_string(),
        group_id,
        realm_id,
        roles: auth.roles.keys().copied().collect(),
        owner,
    };
    let key = group_id.to_bytes().to_vec();
    let auth = auth.to_bytes(&fixture.actor).unwrap();
    write_value(&fixture.state, AUTH_KEYSPACE, key.clone(), auth).await;
    let group = group.to_bytes(&fixture.actor).unwrap();
    write_value(&fixture.state, GROUP_KEYSPACE, key, group).await;
}

/// Stores a workflow, a run, an automation, its firing and an applet of `group_id`, all under
/// `id`.
async fn write_owned(fixture: &Fixture, (group_id, created_by): (Ulid, UserId), id: Ulid) {
    use aruna_core::applet::record as applet;
    use aruna_core::automation::keys::{firing_key, index_key, record_key};
    use aruna_core::automation::{firing, record as automation};
    use aruna_core::keyspaces::{
        APPLETS_KEYSPACE, AUTOMATION_RUNS_KEYSPACE, AUTOMATIONS_KEYSPACE, WORKFLOW_KEYSPACE,
        WORKFLOW_RUN_KEYSPACE,
    };
    use aruna_core::structs::execution::workflow::{
        StoredWorkflowLanguage, WorkflowRecord, WorkflowVisibility, workflow_key,
    };
    use aruna_core::structs::execution::workflow_run::{
        CacheScope, RunState, WorkflowRunRecord, run_key,
    };
    let (node_id, realm_id) = (fixture.actor.node_id, fixture.actor.realm_id);
    let workflow = WorkflowRecord {
        workflow_id: id,
        group_id,
        name: "workflow".to_string(),
        description: None,
        language: StoredWorkflowLanguage::Cwl,
        visibility: WorkflowVisibility::Group,
        version_count: 1,
        edam_formats: Vec::new(),
        created_by,
        created_at_ms: 1,
        updated_at_ms: 1,
        automation_id: None,
    };
    let run = WorkflowRunRecord {
        run_id: id,
        realm_id,
        group_id,
        workflow_id: id,
        workflow_name: "workflow".to_string(),
        version: 1,
        lineage: id,
        state: RunState::Succeeded,
        node_id,
        created_by,
        created_at_ms: 1,
        finished_at_ms: Some(2),
        error: None,
        values_json: "{}".to_string(),
        inputs_json: None,
        output: None,
        outputs: Vec::new(),
        provenance_crate: false,
        provenance_document_id: None,
        provenance_status: None,
        last_event_seq: 0,
        local_only: false,
        origin: None,
        parent_job_id: None,
        claim_token_digest: None,
        attempts: 1,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: CacheScope::Run,
        placement_site: None,
        protected: false,
        started_at_ms: None,
        secrets: Default::default(),
        path_restrictions: None,
        captured_remote: Vec::new(),
        directory_pins: Vec::new(),
        directory_roots: Vec::new(),
        used_tools: Vec::new(),
        limits: None,
        automation: None,
        applet: None,
        session: None,
    };
    let automation = automation::Automation {
        automation_id: id,
        group_id,
        name: "automation".to_string(),
        description: String::new(),
        host_node: node_id,
        lifecycle: automation::Lifecycle::Draft,
        pause_reason: None,
        spec: automation::Spec::default(),
        pending: None,
        account: None,
        role_id: None,
        approved_by: None,
        approved_at_ms: None,
        created_by,
        created_at_ms: 1,
        updated_at_ms: 1,
        revision: 1,
        identity_synced_revision: 0,
        workflow_id: None,
    };
    let trigger = firing::TriggerPayload::Manual {
        values_json: "{}".to_string(),
        actor: created_by,
    };
    let firing = firing::Firing::new(id, id, group_id, 1, &automation.spec, trigger, 1);
    let applet = applet::Applet {
        applet_id: id,
        group_id,
        name: "applet".to_string(),
        slug: "applet".to_string(),
        host: "applet.example.org".to_string(),
        repository: None,
        host_node: node_id,
        lifecycle: applet::Lifecycle::Private,
        access: applet::Access::Private,
        live: None,
        versions: Vec::new(),
        drafts: Vec::new(),
        grants: Default::default(),
        embedding: Default::default(),
        guests: None,
        domains: Vec::new(),
        pending: None,
        account: None,
        role_id: None,
        visitor_salt: [1; 32],
        created_by,
        created_at_ms: 1,
        revision: 1,
        automations: Vec::new(),
    };
    let runs = AUTOMATION_RUNS_KEYSPACE;
    for (key_space, key, value) in [
        (WORKFLOW_KEYSPACE, workflow_key(id), workflow.to_bytes()),
        (WORKFLOW_RUN_KEYSPACE, run_key(id), run.to_bytes()),
        (AUTOMATIONS_KEYSPACE, record_key(id), automation.to_bytes()),
        (runs, firing_key(id, id), firing.to_bytes()),
        (runs, index_key(id), Ok(id.to_bytes().to_vec())),
        (APPLETS_KEYSPACE, applet::applet_key(id), applet.to_bytes()),
    ] {
        write_value(&fixture.state, key_space, key.to_vec(), value.unwrap()).await;
    }
}

/// Marks the automation `id` as removed, as its deletion does.
async fn remove_automation(fixture: &Fixture, id: Ulid) {
    use aruna_core::automation::keys::record_key;
    use aruna_core::automation::record::{Automation, Lifecycle};
    use aruna_core::keyspaces::AUTOMATIONS_KEYSPACE;
    let read = StorageEffect::Read {
        key_space: AUTOMATIONS_KEYSPACE,
        key: ByteView::from(record_key(id).to_vec()),
        txn_id: None,
    };
    let context = fixture.state.get_ctx();
    let event = context.storage_handle.send_storage_effect(read).await;
    let Event::Storage(StorageEvent::ReadResult {
        value: Some(row), ..
    }) = event
    else {
        panic!("the automation is stored");
    };
    let mut automation = Automation::from_bytes(&row).unwrap();
    automation.lifecycle = Lifecycle::Removed;
    let row = automation.to_bytes().unwrap();
    let key = record_key(id).to_vec();
    write_value(&fixture.state, AUTOMATIONS_KEYSPACE, key, row).await;
}

// The policies of a group reach each tool that names the group or something it owns. What the
// caller cannot see is not found, whatever its group's policies say.
#[tokio::test]
async fn owner_policy_stops() {
    let fixture = setup_fixture().await;
    let (url, shutdown, task) = start_server(fixture.state.clone()).await;
    let client = connect(&url, &fixture.token).await;
    let stranger = UserId::local(Ulid::from_bytes([51u8; 16]), fixture.actor.realm_id);
    let own = (fixture.group_id, fixture.actor.user_id);
    let other = (Ulid::from_bytes([52u8; 16]), stranger);
    let owned = |id: u8| {
        let id = Ulid::from_bytes([id; 16]);
        [
            (
                "inspect_workflow",
                json!({ "workflow_id": id, "version": "1" }),
            ),
            ("get_workflow_run", json!({ "run_id": id })),
            ("automation_get", json!({ "automation_id": id })),
            ("automation_get_firing", json!({ "firing_id": id })),
            ("applet_get", json!({ "applet_id": id })),
        ]
    };
    write_owned(&fixture, own, Ulid::from_bytes([53u8; 16])).await;
    write_owned(&fixture, other, Ulid::from_bytes([54u8; 16])).await;
    write_rules(&fixture, other, Vec::new()).await;
    let mut calls = owned(53).to_vec();
    calls.extend([
        ("get_group", json!({ "group_id": own.0 })),
        ("list_workflows", json!({ "group_id": own.0 })),
        (
            "create_workflow",
            json!({ "body": { "group_id": own.0, "name": "a" } }),
        ),
        ("get_bucket_usage", json!({ "bucket": "mcp-data" })),
        (
            "plan_workflow_run",
            json!({ "body": { "inputs": { "reads": [{ "bucket": "mcp-data", "key": "a" }] } } }),
        ),
        (
            "start_workflow_run",
            json!({ "body": { "values": { "reads": "s3://mcp-data/a" } } }),
        ),
    ]);
    let names: Vec<&str> = calls.iter().map(|(tool, _)| *tool).collect();
    let tools = || deny("operation.startsWith(\"mcp:\")");
    // Policies of a group the calls do not name stop none of them.
    for rules in [Vec::new(), tools()] {
        write_rules(&fixture, other, rules).await;
        assert!(forbidden(&client, &calls).await.is_empty());
        for (tool, args) in owned(54) {
            let hidden = code(&call(&client, tool, args).await);
            assert_eq!(hidden, "Not found", "{tool}");
        }
    }
    write_rules(&fixture, own, tools()).await;
    assert_eq!(forbidden(&client, &calls).await, names);
    // Nobody can read an automation that was removed, so the policies do not answer for it.
    remove_automation(&fixture, Ulid::from_bytes([53u8; 16])).await;
    let removed = json!({ "automation_id": Ulid::from_bytes([53u8; 16]) });
    let removed = code(&call(&client, "automation_get", removed).await);
    assert_eq!(removed, "Not found");
    // Its runs are still listed, so the policies apply there.
    let runs = json!({ "automation_id": Ulid::from_bytes([53u8; 16]) });
    let runs = code(&call(&client, "list_workflow_runs", runs).await);
    assert_eq!(runs, "Forbidden");
    // A bucket that a job reads from is asked at its own path.
    let rule = "operation == \"mcp:submit_job\" && path.endsWith(\"/mcp-data\")";
    write_rules(&fixture, own, deny(rule)).await;
    let job = json!({ "spec": { "group_id": own.0, "image": "a", "inputs": [
        { "bucket": "mcp-data", "key": "a", "dest_key": "a", "container_path": "/a" },
    ] } });
    let job = code(&call(&client, "submit_job", job).await);
    assert_eq!(job, "Forbidden");

    client.cancel().await.unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    fixture.net.shutdown().await;
}
