//! Tests PID routing: holder redirects, landing resolution, withdrawals and page selection.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

#[test]
fn holder_redirect_nested() {
    let id = Ulid::from_bytes([1; 16]);
    let pinned = format!("https://b.example/api/v1/metadata/{id}/rocrate?here=true");
    assert_eq!(rocrate_url("https://b.example/", id), pinned);
    assert_eq!(rocrate_url("https://b.example/api/v1", id), pinned);
}

// the RO-Crate Location header targets the read route
#[test]
fn location_targets_read() {
    let id = Ulid::from_bytes([1; 16]);
    assert_eq!(
        rocrate_location(id),
        format!("/api/v1/metadata/{id}/rocrate")
    );
}

#[test]
fn landing_maps_resolutions() {
    let id = Ulid::from_bytes([1; 16]);
    let status = |resolved| landing_response(id, resolved).status();

    assert_eq!(
        status(Ok(PersistentIdResolution::Redirect)),
        StatusCode::FOUND
    );
    assert_eq!(
        status(Ok(PersistentIdResolution::Gone {
            pid: "pid".to_string()
        })),
        StatusCode::GONE
    );
    assert_eq!(
        status(Ok(PersistentIdResolution::Missing)),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        status(Err(MetadataApiError::NotFound)),
        StatusCode::NOT_FOUND
    );
    // An unreachable authority is never a 404: that would turn a live PID dead.
    assert_eq!(
        status(Err(MetadataApiError::ServiceUnavailable)),
        StatusCode::SERVICE_UNAVAILABLE
    );
    // Only an id no granted range covers is marked; an authority failure says nothing.
    let marker = |resolved| {
        let response = landing_response(id, resolved);
        let marker = response.headers().get("aruna-placement").cloned();
        (response.status(), marker)
    };
    let unknown = HeaderValue::from_static("unknown");
    assert_eq!(
        marker(Ok(PersistentIdResolution::Unplaced)),
        (StatusCode::SERVICE_UNAVAILABLE, Some(unknown))
    );
    assert_eq!(
        marker(Err(MetadataApiError::ServiceUnavailable)),
        (StatusCode::SERVICE_UNAVAILABLE, None)
    );
}

#[test]
fn intent_ignores_readability() {
    let id = Ulid::from_bytes([3; 16]);
    let mapping = PersistentIdMapping::requested(
        id,
        false,
        aruna_core::user::id::UserId::local(
            Ulid::from_bytes([4; 16]),
            aruna_core::structs::identity::realm::RealmId([5; 32]),
        ),
        aruna_core::structs::execution::job::identity::JobId::from_bytes([6; 16]),
        false,
        "/private/document".to_string(),
        aruna_core::structs::persistent_id::PersistentIdRevision {
            event_id: Ulid::from_bytes([7; 16]),
            actor: iroh::SecretKey::from_bytes(&[8; 32]).public(),
            occurred_at_ms: 9,
        },
    );

    let view = status_view(&mapping);
    assert_eq!(view.state, PersistentStateView::Requested);
    assert_eq!(view.job_id, mapping.job_id.map(|job_id| job_id.to_string()));
    assert_eq!(view.value.as_deref(), Some(mapping.pid.as_str()));
}

#[test]
fn withdrawal_requires_confirmation() {
    let valid = WithdrawPersistentRequest {
        provider: "w3id".to_string(),
        confirm_pid: "https://w3id.org/aruna/example".to_string(),
        reason: "  duplicate external registration  ".to_string(),
    };
    assert_eq!(
        validated_withdrawal_reason(&valid).unwrap(),
        "duplicate external registration"
    );
    assert!(
        validated_withdrawal_reason(&WithdrawPersistentRequest {
            provider: "doi".to_string(),
            ..valid
        })
        .is_err()
    );
}

use aruna_core::structs::identity::auth::Actor;
use axum::http::{HeaderMap, Uri};

/// A node whose realm holds one active public PID, and that document's id.
async fn public_pid() -> (
    tempfile::TempDir,
    Arc<ServerState>,
    Ulid,
    Arc<aruna_runner::driver::DriverContext>,
    Actor,
) {
    seeded_pid(true, true).await
}

/// An active PID whose intent froze `frozen` and whose document is `public` now.
async fn seeded_pid(
    frozen: bool,
    public: bool,
) -> (
    tempfile::TempDir,
    Arc<ServerState>,
    Ulid,
    Arc<aruna_runner::driver::DriverContext>,
    Actor,
) {
    use crate::tests::routes::{
        seed_group_docs, seed_realm_auth, seed_realm_config, test_state, test_storage, write_doc,
    };
    use aruna_core::keyspaces::{DOCUMENT_INDEX_KEYSPACE, ID_MAPPING_KEYSPACE};
    use aruna_core::storage_entries::metadata_document_key;
    use aruna_core::structs::identity::auth::NodeCapabilities;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::persistent_id::persistent_id_key;
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_runner::testing::test_context;

    let (dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes(
        ed25519_dalek::SigningKey::from_bytes(&[7; 32])
            .verifying_key()
            .to_bytes(),
    );
    let node_id = iroh::SecretKey::from_bytes(&[8; 32]).public();
    let user_id = aruna_core::user::id::UserId::local(Ulid::from_bytes([4; 16]), realm_id);
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };
    let context = Arc::new(test_context(storage));
    seed_realm_config(&context, realm_id, &actor).await;
    seed_realm_auth(&context, realm_id, &actor).await;
    let document_id = Ulid::from_bytes([10; 16]);
    let group_id = Ulid::from_bytes([11; 16]);
    seed_group_docs(&context, realm_id, &actor, group_id, "public", user_id).await;
    let revision = aruna_core::structs::persistent_id::PersistentIdRevision {
        event_id: Ulid::from_bytes([7; 16]),
        actor: node_id,
        occurred_at_ms: 9,
    };
    let path = "datasets/public".to_string();
    let mut mapping = PersistentIdMapping::requested(
        document_id,
        false,
        user_id,
        aruna_core::structs::execution::job::identity::JobId::from_bytes([6; 16]),
        frozen,
        path.clone(),
        revision,
    );
    assert!(mapping.activate(user_id, revision));
    let record = MetadataRegistryRecord {
        realm_id,
        group_id,
        document_id,
        document_path: path.clone(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm_id,
            group_id,
            &path,
            document_id,
        ),
        placement: PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 2,
        establishing_event_id: Ulid::from_bytes([8; 16]),
        last_event_id: Ulid::from_bytes([9; 16]),
    };
    let mapping_row = mapping.to_bytes().unwrap();
    let key = persistent_id_key(document_id);
    write_doc(
        &context,
        ID_MAPPING_KEYSPACE,
        key.into(),
        mapping_row.into(),
    )
    .await;
    let record_row = postcard::to_allocvec(&record).unwrap();
    let key = metadata_document_key(document_id);
    write_doc(&context, DOCUMENT_INDEX_KEYSPACE, key, record_row.into()).await;
    let capabilities = NodeCapabilities::user_node(realm_id).unwrap();
    let state = test_state(context.clone(), realm_id, node_id, capabilities).await;
    (dir, Arc::new(state), document_id, context, actor)
}

/// An active public PID redirects to the RO-Crate read; with no holder chosen, on this node.
#[tokio::test]
async fn redirects_public_pid() {
    let (_dir, state, document_id, _, _) = public_pid().await;

    let response = resolve_pid(
        State(state.clone()),
        HeaderMap::new(),
        Path(document_id.to_string()),
    )
    .await;

    assert_eq!(response.status(), StatusCode::FOUND);
    let location = response.headers()[axum::http::header::LOCATION]
        .to_str()
        .unwrap();
    assert_eq!(location, rocrate_location(document_id));
    let malformed = resolve_pid(
        State(state.clone()),
        HeaderMap::new(),
        Path("not-a-ulid".to_string()),
    )
    .await;
    assert_eq!(malformed.status(), StatusCode::NOT_FOUND);
    // A first digit above 7 overflows and would otherwise alias the same document.
    let alias = format!("8{}", &document_id.to_string()[1..]);
    assert_eq!(Ulid::from_string(&alias).unwrap(), document_id);
    let document = resolve_pid(State(state.clone()), HeaderMap::new(), Path(alias.clone())).await;
    assert_eq!(document.status(), StatusCode::NOT_FOUND);
    let profile =
        resolve_profile_pid(State(state.clone()), HeaderMap::new(), Path(alias.clone())).await;
    assert_eq!(profile.status(), StatusCode::NOT_FOUND);
    let response = w3id(&state, &alias, "application/ld+json").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

/// Resolution follows the document's visibility now, not the one frozen at creation.
#[tokio::test]
async fn follows_live_visibility() {
    for (frozen, public, expected) in [
        (false, true, StatusCode::FOUND),
        (true, false, StatusCode::NOT_FOUND),
        (false, false, StatusCode::NOT_FOUND),
    ] {
        let (_dir, state, document_id, _, _) = seeded_pid(frozen, public).await;
        let id = document_id.to_string();
        let response = resolve_pid(State(state.clone()), HeaderMap::new(), Path(id.clone())).await;
        assert_eq!(
            response.status(),
            expected,
            "frozen {frozen}, public {public}"
        );
        let response = w3id(&state, &id, "application/ld+json").await;
        assert_eq!(
            response.status(),
            expected,
            "frozen {frozen}, public {public}"
        );
        let status = list_persistent_ids(State(state), Extension(None), Path(id)).await;
        assert_eq!(status.is_ok(), public, "frozen {frozen}, public {public}");
    }
}

async fn w3id(state: &Arc<ServerState>, rest: &str, accept: &str) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(header::ACCEPT, HeaderValue::from_str(accept).unwrap());
    let uri: Uri = format!("/api/v1/w3id/{rest}").parse().unwrap();
    resolve_w3id(State(state.clone()), headers, uri).await
}

fn location(response: &Response) -> &str {
    response.headers()[header::LOCATION].to_str().unwrap()
}

/// Browsers get the portal page once the realm names a portal; clients keep the RO-Crate.
#[tokio::test]
async fn browsers_get_pages() {
    use aruna_core::effects::StorageEffect;
    use aruna_core::federation::{
        AcceptedRealms, FederationSettings, RealmDescriptor, RegistrationMode, Signed,
    };
    use aruna_core::keys::generate_signing_key;
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::structs::identity::auth::NodeCapabilities;

    let (_dir, state, document_id, context, actor) = public_pid().await;
    let id = document_id.to_string();
    let client = w3id(&state, &id, "application/ld+json").await;
    assert_eq!(client.status(), StatusCode::FOUND);
    assert_eq!(location(&client), rocrate_location(document_id));
    assert_eq!(client.headers()[header::VARY], "accept");
    // Without federation settings no portal is known, so a browser gets the RO-Crate too.
    let html = "text/html,application/xhtml+xml";
    let browser = w3id(&state, &id, html).await;
    assert_eq!(location(&browser), rocrate_location(document_id));

    let mut config = drive(GetConfigOperation::new(actor.realm_id), &context)
        .await
        .unwrap();
    let descriptor = RealmDescriptor {
        realm_id: actor.realm_id,
        name: "Realm".to_string(),
        description: String::new(),
        api_url: url::Url::parse("https://api.example.org/api/v1").unwrap(),
        portal_url: url::Url::parse("https://portal.example.org/portal").unwrap(),
        contact: None,
        login_providers: Vec::new(),
        issued_at: 1,
    };
    let signer = NodeCapabilities::management_node(generate_signing_key()).unwrap();
    config.federation = Some(FederationSettings {
        name: descriptor.name.clone(),
        description: String::new(),
        contact: None,
        login_providers: Vec::new(),
        api_url: descriptor.api_url.clone(),
        portal_url: descriptor.portal_url.clone(),
        registry_url: None,
        registration: RegistrationMode::Enabled,
        accepted_realms: AcceptedRealms::None,
        descriptor: Signed::sign(descriptor, &signer).unwrap(),
    });
    context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: actor.realm_id.as_bytes().to_vec().into(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    let browser = w3id(&state, &id, html).await;
    assert_eq!(browser.status(), StatusCode::FOUND);
    assert_eq!(
        location(&browser),
        format!("https://portal.example.org/portal/app/datasets/{id}")
    );
    let client = w3id(&state, &id, "application/ld+json").await;
    assert_eq!(location(&client), rocrate_location(document_id));
    // The node PID route sends a browser to the same page.
    let mut accept = HeaderMap::new();
    accept.insert(header::ACCEPT, HeaderValue::from_static(html));
    let landing = resolve_pid(State(state.clone()), accept, Path(id.clone())).await;
    assert_eq!(location(&landing), location(&browser));
    // The document is no Profile, so its profile form names nothing, not even for a browser.
    let profile = w3id(&state, &format!("profile/{id}"), html).await;
    assert_eq!(profile.status(), StatusCode::NOT_FOUND);
}

#[test]
fn page_follows_quality() {
    let wants = |accept: &str| {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT, HeaderValue::from_str(accept).unwrap());
        wants_page(&headers)
    };
    for browser in [
        "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "TEXT/HTML",
        "application/ld+json;q=0.5, text/html",
    ] {
        assert!(wants(browser), "{browser}");
    }
    for client in [
        "application/ld+json,text/html;q=0",
        "application/ld+json, text/html;q=0.5",
        "text/html, application/ld+json",
        "text/htmlx",
        "*/*",
        "text/*",
        "text/html;q=abc",
        "text/html;q=2",
        "",
    ] {
        assert!(!wants(client), "{client}");
    }
}

#[tokio::test]
async fn dispatches_pid_shapes() {
    let (_dir, state, _, _, _) = public_pid().await;
    let hash = "ab".repeat(32);
    let data = w3id(&state, &format!("data/{hash}"), "*/*").await;
    assert_eq!(data.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(location(&data), format!("/api/v1/resolve/{hash}"));
    let realm = aruna_core::structs::identity::realm::RealmId::from_bytes([3; 32]);
    let global = format!("{realm}/01JMETADATA0123456789ABCDE");
    let version = w3id(&state, &format!("data/{global}"), "*/*").await;
    assert_eq!(location(&version), format!("/api/v1/resolve/{global}"));
    let node = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let arn = format!("arn:aruna:{realm}:{node}:s3/reads/a%20b@01JMETADATA0123456789ABCDE");
    let object = w3id(&state, &format!("data/{arn}"), "*/*").await;
    assert_eq!(location(&object), format!("/api/v1/resolve/{arn}"));
    // An unknown ULID, a legacy one included, is a 404 like every unknown shape.
    let unknown = Ulid::from_bytes([42; 16]).to_string();
    for rest in [
        unknown.as_str(),
        "01H8Y3R7Z5X9C2V4B6N8M0Q1W3",
        "profile/01H8Y3R7Z5X9C2V4B6N8M0Q1W3",
        "data/not-an-id",
        "data/../../x",
        "terms/Release",
        "dev/01H8Y3R7Z5X9C2V4B6N8M0Q1W3",
        "01JMETADATA0123456789ABCDE/x",
        "profile/81JMETADATA0123456789ABCDE",
    ] {
        let response = w3id(&state, rest, "*/*").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{rest}");
    }
}
