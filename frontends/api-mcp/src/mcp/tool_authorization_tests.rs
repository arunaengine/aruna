//! Tests that MCP metadata tools enforce authentication, scopes and document access.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::server::state::ServerState;
use crate::tests::routes::{seed_group_docs, seed_realm_auth, test_state, test_storage, write_doc};
use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, PathRestriction, Permission};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_ops_identity::realm::announce_presence::{
    AnnouncePresenceConfig, AnnouncePresenceOperation,
};
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::drive;
use aruna_runner::testing::test_context;
use aruna_scheduler::TaskHandle;
use ed25519_dalek::SigningKey;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use serde_json::{Value, json};
use std::sync::Arc;
use tempfile::TempDir;

struct Fixture {
    _storage_dir: TempDir,
    _metadata_dir: TempDir,
    server: McpServer,
    auth: AuthContext,
    group_id: Ulid,
}

fn parts_with(auth: Option<AuthContext>) -> http::request::Parts {
    let (mut parts, _) = http::Request::builder().body(()).unwrap().into_parts();
    parts.extensions.insert(auth);
    parts
}

fn error_body(result: CallToolResult) -> Value {
    assert_eq!(result.is_error, Some(true));
    result
        .structured_content
        .expect("a tool error carries the structured body")
}

fn denied_body(result: Result<rmcp::Json<JsonPayload>, CallToolResult>, message: &str) -> Value {
    match result {
        Err(error) => error_body(error),
        Ok(_) => panic!("{message}"),
    }
}

async fn fixture() -> Fixture {
    let (storage_dir, storage_handle) = test_storage();
    let metadata_dir = tempfile::tempdir().unwrap();
    let realm_id = RealmId::from_bytes(
        SigningKey::from_bytes(&[3u8; 32])
            .verifying_key()
            .to_bytes(),
    );
    let net = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            secret_key: Some(iroh::SecretKey::from_bytes(&[11u8; 32])),
            realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage_handle.clone(),
    )
    .await
    .unwrap();
    let node_id = net.node_id();
    let user_id = aruna_core::user::id::UserId::local(Ulid::from_parts(3, 3), realm_id);
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        node_id,
        None,
        storage_handle.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .unwrap();
    storage_handle.install_metadata_indexes(metadata_dir.path());
    let mut context = test_context(storage_handle);
    context.net_handle = Some(net);
    context.graph_handle = Some(graph_handle);
    context.task_handle = Some(TaskHandle::new());
    let driver_ctx = Arc::new(context);
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.seed_default_placement();
    config.ensure_node(node_id, RealmNodeKind::Server);
    config.seed_job_control(node_id, 0);
    write_doc(
        &driver_ctx,
        REALM_CONFIG_KEYSPACE,
        (*realm_id.as_bytes()).into(),
        config.to_bytes(&actor).unwrap().into(),
    )
    .await;
    drive(
        AnnouncePresenceOperation::new(AnnouncePresenceConfig {
            realm_id,
            node_id,
            schedule_refresh: false,
        }),
        driver_ctx.as_ref(),
    )
    .await
    .unwrap();
    let group_id = Ulid::from_parts(4, 4);
    seed_group_docs(
        &driver_ctx,
        realm_id,
        &actor,
        group_id,
        "mcp-group",
        user_id,
    )
    .await;
    seed_realm_auth(&driver_ctx, realm_id, &actor).await;

    let state = test_state(
        driver_ctx,
        realm_id,
        node_id,
        NodeCapabilities::user_node(realm_id).unwrap(),
    )
    .await;
    Fixture {
        _storage_dir: storage_dir,
        _metadata_dir: metadata_dir,
        server: McpServer::new(Arc::new(state)),
        auth: AuthContext {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        group_id,
    }
}

fn stranger(fixture: &Fixture) -> AuthContext {
    AuthContext {
        user_id: aruna_core::user::id::UserId::local(Ulid::from_parts(5, 5), fixture.auth.realm_id),
        realm_id: fixture.auth.realm_id,
        path_restrictions: None,
        session: None,
    }
}

async fn drain_metadata_background(state: &ServerState) {
    let ctx = state.get_ctx();
    let drained = aruna_test_harness::projection::drain_projection_queue(ctx.as_ref())
        .await
        .unwrap();
    if drained.markers_examined == 0 {
        aruna_test_harness::projection::replay_event_log(ctx.as_ref())
            .await
            .unwrap();
    }
    aruna_test_harness::metadata::process_materialization_batch(ctx.as_ref())
        .await
        .unwrap();
    // A text search sees only committed index updates.
    let graph = ctx.graph_handle.as_ref().unwrap();
    graph.flush_search_updates().await.unwrap();
}

fn draft_crate(name: &str) -> Value {
    json!({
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
                "name": name,
                "description": "seeded through the shared metadata adapter",
                "datePublished": "2026-01-01"
            }
        ]
    })
}

async fn seed_document(fixture: &Fixture, path: &str) -> Ulid {
    seed_visible(fixture, path, false).await
}

async fn seed_visible(fixture: &Fixture, path: &str, public: bool) -> Ulid {
    let record = crate::metadata::run_create_metadata(
        &fixture.server.state,
        &fixture.auth,
        crate::mcp::empty_extras("seed"),
        None,
        DocumentCreate {
            group_id: fixture.group_id,
            path: path.to_string(),
            public,
            payload: CreateDocumentPayload::RoCrate {
                jsonld: serde_json::to_string(&draft_crate("MCP authorization fixture")).unwrap(),
            },
            commit_message: None,
        },
    )
    .await
    .expect("owner can seed a private document");
    drain_metadata_background(&fixture.server.state).await;
    record.document_id
}

#[tokio::test]
async fn get_requires_authentication() {
    let fixture = fixture().await;
    let result = fixture
        .server
        .get_dataset(
            Extension(parts_with(None)),
            Parameters(IdInput {
                id: Ulid::from_parts(6, 6).to_string(),
            }),
        )
        .await;
    let body = denied_body(result, "unauthenticated tool call must fail");
    assert_eq!(body["code"], "Not authorized");
}

#[tokio::test]
async fn get_denies_stranger() {
    let fixture = fixture().await;
    let document_id = seed_document(&fixture, "datasets/mcp-private").await;

    let denied = fixture
        .server
        .get_dataset(
            Extension(parts_with(Some(stranger(&fixture)))),
            Parameters(IdInput {
                id: document_id.to_string(),
            }),
        )
        .await;
    let body = denied_body(denied, "a stranger must not read the document");
    assert_eq!(body["code"], "Forbidden");

    let allowed = fixture
        .server
        .get_dataset(
            Extension(parts_with(Some(fixture.auth.clone()))),
            Parameters(IdInput {
                id: document_id.to_string(),
            }),
        )
        .await
        .expect("the owner may read the document");
    assert!(allowed.0.0["raw"].is_object());
}

// A public document reads for every realm user, as through REST, and a public Profile
// lists for them, while a private document stays refused.
#[tokio::test]
async fn public_document_reads() {
    let fixture = fixture().await;
    let private = seed_document(&fixture, "datasets/mcp-private").await;
    let open = seed_visible(&fixture, "profiles/mcp-open", true).await;
    let server = &fixture.server;
    let caller = || Extension(parts_with(Some(stranger(&fixture))));
    let id = |document_id: Ulid| {
        Parameters(IdInput {
            id: document_id.to_string(),
        })
    };
    let read = server.get_dataset(caller(), id(open)).await;
    assert!(read.expect("a public document reads").0.0["raw"].is_object());
    let open_id = ProfileInput {
        id: open.to_string(),
        group_id: None,
    };
    let profile = server.get_profile(caller(), Parameters(open_id)).await;
    assert!(profile.expect("a public Profile reads").0.0["profile"].is_object());
    let listed = server.list_profiles(caller()).await;
    let listed = listed.expect("a public Profile lists").0.0.to_string();
    assert!(listed.contains(&open.to_string()), "{listed}");
    let query = SparqlInput {
        query: "ASK { ?s ?p ?o }".to_string(),
        document_id: Some(open.to_string()),
    };
    let asked = server.sparql_query(caller(), Parameters(query)).await;
    asked.expect("a public document answers a query");
    let search = DatasetSearchInput {
        q: "authorization".to_string(),
        conforms_to: None,
        group_id: Some(fixture.group_id.to_string()),
        limit: None,
    };
    let found = server.search_datasets(caller(), Parameters(search)).await;
    let found = found
        .expect("a group filter narrows the hits")
        .0
        .0
        .to_string();
    assert!(found.contains(&open.to_string()), "{found}");
    assert!(!found.contains(&private.to_string()), "{found}");
    let denied = server.get_dataset(caller(), id(private)).await;
    let body = denied_body(denied, "a stranger must not read a private document");
    assert_eq!(body["code"], "Forbidden");
}

#[tokio::test]
async fn scope_mismatch_denied() {
    let fixture = fixture().await;
    let document_id = seed_document(&fixture, "datasets/mcp-scoped").await;
    let restricted = AuthContext {
        path_restrictions: Some(vec![PathRestriction {
            pattern: format!(
                "/{}/g/{}/meta/other/**",
                fixture.auth.realm_id, fixture.group_id
            ),
            permission: Permission::READ,
        }]),
        ..fixture.auth.clone()
    };

    let denied = fixture
        .server
        .get_dataset(
            Extension(parts_with(Some(restricted))),
            Parameters(IdInput {
                id: document_id.to_string(),
            }),
        )
        .await;
    let body = denied_body(denied, "a path-restricted token must be refused");
    assert_eq!(body["code"], "Forbidden");
}

#[tokio::test]
async fn replace_denies_stranger() {
    let fixture = fixture().await;
    let document_id = seed_document(&fixture, "datasets/mcp-guarded").await;

    let denied = fixture
        .server
        .replace_dataset(
            Extension(parts_with(Some(stranger(&fixture)))),
            Parameters(ReplaceDatasetInput {
                id: document_id.to_string(),
                rocrate: crate::mcp::JsonPayload(json!({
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
                            "name": "Tampered",
                            "description": "must not be stored",
                            "datePublished": "2026-01-01"
                        }
                    ]
                })),
                public: None,
            }),
        )
        .await;
    let body = denied_body(denied, "a stranger must not replace the document");
    assert_eq!(body["code"], "Forbidden");

    let owner_view = fixture
        .server
        .get_dataset(
            Extension(parts_with(Some(fixture.auth.clone()))),
            Parameters(IdInput {
                id: document_id.to_string(),
            }),
        )
        .await
        .expect("the owner still reads the untouched document");
    assert!(
        !owner_view.0.0.to_string().contains("Tampered"),
        "the refused replace left the stored crate unchanged"
    );
}

#[tokio::test]
async fn list_profiles_allowed() {
    let fixture = fixture().await;
    let allowed = fixture
        .server
        .list_profiles(Extension(parts_with(Some(fixture.auth.clone()))))
        .await
        .expect("a realm member may probe visible profiles");
    assert!(allowed.0.0.is_object());
}

#[tokio::test]
async fn create_dataset_allowed() {
    let fixture = fixture().await;
    let created = fixture
        .server
        .create_dataset(
            Extension(parts_with(Some(fixture.auth.clone()))),
            Parameters(CreateDatasetInput {
                group_id: fixture.group_id.to_string(),
                path: "datasets/mcp-created".to_string(),
                rocrate: crate::mcp::JsonPayload(json!({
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
                            "name": "MCP created",
                            "description": "created through the MCP tool",
                            "datePublished": "2026-01-01"
                        }
                    ]
                })),
                public: None,
            }),
        )
        .await
        .expect("a group member may create a dataset");
    assert_eq!(created.0.0["group_id"], fixture.group_id.to_string());
}

fn profile_crate() -> Value {
    let mut value = draft_crate("MCP Profile");
    let graph = value["@graph"].as_array_mut().unwrap();
    graph.push(json!({
        "@id": "#mode", "@type": "CreativeWork", "name": "mode.json",
        "encodingFormat": "application/json", "text": "{\"mode\":\"strict\"}"
    }));
    graph.push(json!({
        "@id": "#schema", "@type": "CreativeWork", "name": "schema.json",
        "encodingFormat": "application/schema+json", "text": "{\"type\":\"object\"}"
    }));
    value
}

// A Profile made by create_profile reads by its slug and path with its JSON artifacts,
// update_profile refuses a plain dataset, and delete_dataset refuses a stranger.
#[tokio::test]
async fn profile_tools_apply() {
    let fixture = fixture().await;
    let server = &fixture.server;
    let owner = || Extension(parts_with(Some(fixture.auth.clone())));
    let create = CreateProfileInput {
        group_id: fixture.group_id.to_string(),
        slug: "mcp-modes".to_string(),
        rocrate: JsonPayload(profile_crate()),
        public: None,
    };
    let created = server.create_profile(owner(), Parameters(create)).await;
    let created = created.expect("a group member may create a Profile").0.0;
    assert_eq!(created["document_path"], "profiles/mcp-modes");
    drain_metadata_background(&server.state).await;
    for id in [
        "mcp-modes",
        "profiles/mcp-modes",
        created["document_id"].as_str().unwrap(),
    ] {
        let input = ProfileInput {
            id: id.to_string(),
            group_id: None,
        };
        let profile = server.get_profile(owner(), Parameters(input)).await;
        let profile = profile.expect("the Profile reads by id, path and slug").0.0;
        assert_eq!(profile["mode_json"], json!([{"mode": "strict"}]), "{id}");
        assert_eq!(profile["schema_json"], json!([{"type": "object"}]), "{id}");
    }
    let missing = ProfileInput {
        id: "no-such-profile".to_string(),
        group_id: None,
    };
    let missing = server.get_profile(owner(), Parameters(missing)).await;
    assert_eq!(
        denied_body(missing, "no Profile at that path")["code"],
        "Not found"
    );

    let plain = seed_document(&fixture, "datasets/mcp-plain").await;
    let update = UpdateProfileInput {
        id: plain.to_string(),
        group_id: None,
        rocrate: JsonPayload(profile_crate()),
        public: None,
    };
    let refused = server.update_profile(owner(), Parameters(update)).await;
    assert_eq!(
        denied_body(refused, "a dataset is no Profile")["code"],
        "Bad request"
    );

    let id = || {
        Parameters(IdInput {
            id: plain.to_string(),
        })
    };
    let stranger = Extension(parts_with(Some(stranger(&fixture))));
    let denied = server.delete_dataset(stranger, id()).await;
    assert_eq!(
        denied_body(denied, "a stranger may not delete")["code"],
        "Forbidden"
    );
    let deleted = server.delete_dataset(owner(), id()).await;
    assert_eq!(deleted.expect("the owner may delete").0.0["deleted"], true);
}

// With a group, a Profile slug names only that group's Profile: the same slug in two groups
// resolves to the named one, and a slug of another group is not found there.
#[tokio::test]
async fn profile_group_scope() {
    let fixture = fixture().await;
    let server = &fixture.server;
    let owner = || Extension(parts_with(Some(fixture.auth.clone())));
    let (realm_id, user_id) = (fixture.auth.realm_id, fixture.auth.user_id);
    let actor = Actor {
        node_id: server.state.get_node_id(),
        user_id,
        realm_id,
    };
    let second = Ulid::from_parts(6, 6);
    let context = server.state.get_ctx();
    seed_group_docs(&context, realm_id, &actor, second, "mcp-second", user_id).await;
    let mut ids = Vec::new();
    for (group_id, slug) in [
        (fixture.group_id, "mcp-shared"),
        (second, "mcp-shared"),
        (fixture.group_id, "mcp-first"),
    ] {
        let create = CreateProfileInput {
            group_id: group_id.to_string(),
            slug: slug.to_string(),
            rocrate: JsonPayload(profile_crate()),
            public: None,
        };
        let created = server.create_profile(owner(), Parameters(create)).await;
        let created = created.expect("a group member may create a Profile").0.0;
        ids.push(created["document_id"].as_str().unwrap().to_string());
    }
    drain_metadata_background(&server.state).await;
    let update = |id: &str, group_id: Option<Ulid>| {
        Parameters(UpdateProfileInput {
            id: id.to_string(),
            group_id: group_id.map(|group_id| group_id.to_string()),
            rocrate: JsonPayload(profile_crate()),
            public: None,
        })
    };

    let named = server
        .update_profile(owner(), update("mcp-shared", Some(second)))
        .await;
    let named = named.expect("the named group's Profile updates").0.0;
    assert_eq!(named["document_id"], ids[1]);
    assert_eq!(named["group_id"], second.to_string());
    let elsewhere = server
        .update_profile(owner(), update("mcp-first", Some(second)))
        .await;
    assert_eq!(
        denied_body(elsewhere, "the slug is not in the named group")["code"],
        "Not found"
    );

    let ambiguous = server
        .update_profile(owner(), update("mcp-shared", None))
        .await;
    assert_eq!(
        denied_body(ambiguous, "two groups hold the slug")["code"],
        "Bad request"
    );
    let unscoped = server
        .update_profile(owner(), update("mcp-first", None))
        .await;
    let unscoped = unscoped.expect("one group holds the slug").0.0;
    assert_eq!(unscoped["document_id"], ids[2]);
}

/// Gives the group of the fixture a policy that refuses every tool of an assistant.
async fn deny_tools(fixture: &Fixture) {
    use aruna_core::keyspaces::AUTH_KEYSPACE;
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;
    let (user_id, realm_id) = (fixture.auth.user_id, fixture.auth.realm_id);
    let group_id = fixture.group_id;
    let mut group = GroupAuthorizationDocument::default_group_doc(user_id, realm_id, group_id);
    group.policies = vec![RequestPolicy {
        policy_id: Ulid::from_bytes([40; 16]),
        name: "deny-tools".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "operation.startsWith(\"mcp:\")".to_string(),
        enabled: true,
    }];
    let actor = Actor {
        node_id: fixture.server.state.get_node_id(),
        user_id,
        realm_id,
    };
    let row = group.to_bytes(&actor).unwrap();
    write_doc(
        &fixture.server.state.get_ctx(),
        AUTH_KEYSPACE,
        group_id.to_bytes().into(),
        row.into(),
    )
    .await;
}

// The policies of a group reach the tools that write a dataset which only other nodes hold.
#[tokio::test]
async fn forwarded_policy_stops() {
    use aruna_core::structs::placement::record::NodePlacementEntry;
    let fixture = fixture().await;
    let id = seed_document(&fixture, "datasets/held-elsewhere").await;
    let (server, realm_id) = (&fixture.server, fixture.auth.realm_id);
    let (context, node_id) = (server.state.get_ctx(), server.state.get_node_id());
    deny_tools(&fixture).await;
    // The record that a holder answers with is judged like one that is found here.
    let arguments = IdInput { id: id.to_string() };
    let extras = super::super::tool_extras("delete_dataset", &arguments).unwrap();
    let probed = super::forwarded_probe(server, &fixture.auth, id, extras).await;
    let refused = error_body(probed.expect_err("the policy refuses the tool"));
    assert_eq!(refused["code"], "Forbidden");
    // A server does not go on without the record, since a holder may just not have it yet.
    let absent = Ulid(id.0 ^ 1);
    let arguments = IdInput {
        id: absent.to_string(),
    };
    let extras = super::super::tool_extras("delete_dataset", &arguments).unwrap();
    let probed = super::forwarded_probe(server, &fixture.auth, absent, extras).await;
    let refused = error_body(probed.expect_err("a server needs the record"));
    assert_eq!(refused["code"], "Not found");
    let config = aruna_ops_identity::document_repository::GetConfigOperation::new(realm_id);
    let mut config = drive(config, &context).await.unwrap();
    let other = iroh::SecretKey::from_bytes(&[12u8; 32]).public();
    config.ensure_node(other, RealmNodeKind::Server);
    config.placement_map = vec![NodePlacementEntry {
        node_id,
        location: String::new(),
        weight: 0,
        full: false,
        draining: false,
        labels: Default::default(),
    }];
    let actor = Actor {
        node_id,
        user_id: fixture.auth.user_id,
        realm_id,
    };
    let row = config.to_bytes(&actor).unwrap();
    let key = (*realm_id.as_bytes()).into();
    write_doc(&context, REALM_CONFIG_KEYSPACE, key, row.into()).await;
    let holds = crate::lookup::origin_holds(&server.state, id).await;
    assert_eq!(holds, Some(false), "this node holds nothing now");
    // Without an answer of the holder nobody knows the group, so nothing is written.
    let parts = || Extension(parts_with(Some(fixture.auth.clone())));
    let replace = ReplaceDatasetInput {
        id: id.to_string(),
        rocrate: JsonPayload(draft_crate("Replaced")),
        public: None,
    };
    let replaced = server.replace_dataset(parts(), Parameters(replace)).await;
    let refused = denied_body(replaced, "no holder has answered");
    assert_eq!(refused["code"], "Service unavailable");
    let input = Parameters(IdInput { id: id.to_string() });
    let deleted = server.delete_dataset(parts(), input).await;
    let refused = denied_body(deleted, "no holder has answered");
    assert_eq!(refused["code"], "Service unavailable");
    // A device knows the dataset only by its own copy.
    use aruna_ops_data::device::{replica, replica_store::store_replica};
    let owner = fixture.auth.user_id;
    config.ensure_node(node_id, RealmNodeKind::User { owner });
    let row = config.to_bytes(&actor).unwrap();
    let key = (*realm_id.as_bytes()).into();
    write_doc(&context, REALM_CONFIG_KEYSPACE, key, row.into()).await;
    // Without the rights of its group the holder decides, which nobody answers for here.
    let foreign = Ulid::from_parts(8, 8);
    for (step, group_id, code) in [
        (1, fixture.group_id, "Forbidden"),
        (2, foreign, "Service unavailable"),
    ] {
        let copied = Ulid(id.0 + (step << 80));
        let origin = replica::ReplicaOrigin::Realm;
        let path = "datasets/copied".to_string();
        let copy = replica::ReplicaRecord::new(copied, group_id, path, origin);
        drive(store_replica(&copy), &context).await.unwrap();
        let input = Parameters(IdInput {
            id: copied.to_string(),
        });
        let deleted = server.delete_dataset(parts(), input).await;
        let refused = denied_body(deleted, "nothing is deleted here");
        assert_eq!(refused["code"], code);
    }
}

// The policies of a group reach the tools that name a job of the caller in it.
#[tokio::test]
async fn job_policy_stops() {
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::execution::job::input::{ExecutionSpec, JobPayload};
    use aruna_core::structs::execution::job::local::JobRecord;
    let fixture = fixture().await;
    let (state, group_id) = (fixture.server.state.clone(), fixture.group_id);
    let (context, node_id) = (state.get_ctx(), state.get_node_id());
    let config =
        aruna_ops_identity::document_repository::GetConfigOperation::new(fixture.auth.realm_id);
    let config = drive(config, &context).await.unwrap();
    let binding = config.placement_bindings.iter();
    let handle = binding
        .filter(|binding| binding.allocated_by == Some(node_id))
        .map(|binding| binding.handle)
        .next();
    let bucket = aruna_core::structured_id::BucketId::new(0).unwrap();
    let job_id = JobId::from_parts(1, handle.unwrap(), bucket, 1).unwrap();
    let spec = ExecutionSpec {
        group_id,
        name: None,
        description: None,
        tags: Default::default(),
        image: "image".to_string(),
        entrypoint: None,
        command: Vec::new(),
        workdir: None,
        env: Default::default(),
        resources: Default::default(),
        executor_constraint: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        backend: None,
        target_node_id: None,
        table_job: None,
    };
    let (user_id, payload) = (fixture.auth.user_id, JobPayload::Execution(spec));
    let record = JobRecord::new(job_id, payload, user_id, node_id, 1, 1, None);
    aruna_runner::testing::insert_job(&context.storage_handle, &record).await;
    let answers = async || {
        let input = || crate::mcp::compute::GetJobInput {
            id: job_id.to_string(),
        };
        let parts = || Extension(parts_with(Some(fixture.auth.clone())));
        let read = fixture.server.get_job(parts(), Parameters(input())).await;
        let outputs = fixture
            .server
            .list_job_outputs(parts(), Parameters(input()));
        let code = |refused: CallToolResult| error_body(refused)["code"].clone();
        [read.err().map(code), outputs.await.err().map(code)]
    };
    assert_eq!(answers().await, [None, None]);
    deny_tools(&fixture).await;
    let refused = Some(json!("Forbidden"));
    assert_eq!(answers().await, [refused.clone(), refused]);
    // A job that is no session is not found by the tools of a session, whatever the policies say.
    let input = crate::mcp::compute::SessionInput {
        id: job_id.to_string(),
    };
    let parts = Extension(parts_with(Some(fixture.auth.clone())));
    let ended = fixture.server.end_session(parts, Parameters(input)).await;
    assert_eq!(denied_body(ended, "no session to end")["code"], "Not found");
}

#[tokio::test]
async fn session_refusal_explains() {
    let fixture = fixture().await;
    let input = crate::mcp::compute::StartSessionInput {
        group_id: fixture.group_id.to_string(),
        bucket: "lab-data".to_string(),
        runtime: "python-notebook".to_string(),
        name: None,
        idle_after_ms: None,
        cpu_cores: None,
        ram_bytes: None,
        mount_prefix: None,
        mount_path: None,
    };
    let refused = fixture
        .server
        .start_session(
            Extension(crate::mcp::caller(&stranger(&fixture))),
            Parameters(input),
        )
        .await;
    let body = denied_body(refused, "a non-member cannot start a session");
    let message = body["error"].as_str().unwrap_or_default();
    assert!(
        message.contains("write permission on the group, on the workspace bucket"),
        "{message}"
    );
    assert!(!message.contains("own that job"), "{message}");
}
