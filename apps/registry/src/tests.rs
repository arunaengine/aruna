//! Tests realm registration: signatures, rate limits, totals, URL checks and resolve routing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::admin::AdminState;
use crate::store::tests::{capabilities, realm_id, registration};
use aruna_core::structs::identity::auth::NodeCapabilities;
use ed25519_dalek::SigningKey;

#[tokio::test]
async fn writes_rate_limited() {
    // The limit applies before the signature check, so forged writes use it up too.
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(RegistryState::new(
        Store::open(dir.path()).unwrap(),
        EgressGuard::new(aruna_core::egress::EgressPolicy::strict()).unwrap(),
    ));
    let other = NodeCapabilities::management_node(SigningKey::from_bytes(&[8; 32])).unwrap();
    let forged = Signed::sign(
        Withdrawal {
            realm_id: realm_id(),
            issued_at: 10,
        },
        &other,
    )
    .unwrap();
    let path = realm_id().to_string();
    for _ in 0..WRITE_BURST {
        let result = delete_realm(
            State(state.clone()),
            Path(path.clone()),
            Json(forged.clone()),
        )
        .await;
        assert!(matches!(result, Err(RegistryError::Signature(_))));
    }
    let result = delete_realm(State(state), Path(path), Json(forged)).await;
    assert!(matches!(result, Err(RegistryError::RateLimited)));
}

#[tokio::test]
async fn resolve_route_split() {
    // The data id route belongs to the resolver routes, never to the registry host's.
    use tower::ServiceExt;
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(RegistryState::new(
        Store::open(dir.path()).unwrap(),
        EgressGuard::new(aruna_core::egress::EgressPolicy::strict()).unwrap(),
    ));
    let request = || {
        axum::http::Request::get("/v1/resolve/x")
            .body(axum::body::Body::empty())
            .unwrap()
    };
    let registry = router(state.clone()).oneshot(request()).await.unwrap();
    assert_eq!(registry.status(), StatusCode::NOT_FOUND);
    assert!(registry.headers().get(header::CACHE_CONTROL).is_none());
    let resolving = resolve_router(state).oneshot(request()).await.unwrap();
    assert_eq!(resolving.status(), StatusCode::NOT_FOUND);
    assert_eq!(resolving.headers()[header::CACHE_CONTROL], "no-store");
}

/// What an older node signs: its own layout, without contact, login providers or totals.
fn old_registration(api: &str, portal: &str) -> Signed<Registration> {
    use aruna_core::federation::{DESCRIPTOR_DOMAIN, REGISTRATION_DOMAIN, RealmKpis, Signer};
    use ed25519_dalek::Signer as _;
    let key = SigningKey::from_bytes(&[7; 32]);
    let sign = |domain: &str, payload: &[u8]| {
        let mut bytes = postcard::to_allocvec(&domain).unwrap();
        bytes.extend_from_slice(payload);
        key.sign(&bytes).to_string()
    };
    let fields = (realm_id(), "Realm", "", api, portal, 1_u64);
    let signature = sign(DESCRIPTOR_DOMAIN, &postcard::to_allocvec(&fields).unwrap());
    let kpis = RealmKpis::default();
    let registration = (fields, Signer::Realm, &signature, kpis, 10_u64, 10_u64);
    let outer = sign(
        REGISTRATION_DOMAIN,
        &postcard::to_allocvec(&registration).unwrap(),
    );
    let wire = serde_json::json!({
        "payload": {
            "descriptor": {
                "payload": {
                    "realm_id": realm_id(),
                    "name": "Realm",
                    "description": "",
                    "api_url": api,
                    "portal_url": portal,
                    "issued_at": 1,
                },
                "signer": "Realm",
                "signature": signature,
            },
            "kpis": kpis,
            "observed_at": 10,
            "issued_at": 10,
        },
        "signer": "Realm",
        "signature": outer,
    });
    serde_json::from_value(wire).unwrap()
}

#[test]
fn accepts_old_registration() {
    let signed = old_registration(
        "https://realm.example.org/api/v1",
        "https://realm.example.org/",
    );
    check_registration(&realm_id(), &signed).unwrap();
}

fn test_state(dir: &std::path::Path) -> Arc<RegistryState> {
    Arc::new(RegistryState::new(
        Store::open(dir).unwrap(),
        EgressGuard::new(aruna_core::egress::EgressPolicy::strict()).unwrap(),
    ))
}

fn signed_totals(realm_id: RealmId, data_bytes: u64, observed_at: u64) -> Signed<RealmTotals> {
    let totals = RealmTotals {
        realm_id,
        data_bytes,
        objects: 1_234_567,
        datasets: 42,
        observed_at,
    };
    Signed::sign(totals, &capabilities()).unwrap()
}

async fn send_totals(
    state: &Arc<RegistryState>,
    path: RealmId,
    signed: Signed<RealmTotals>,
) -> Result<StatusCode, RegistryError> {
    put_totals(State(state.clone()), Path(path.to_string()), Json(signed)).await
}

#[tokio::test]
async fn old_node_registers() {
    // An older node sends no totals; it still registers and its listing shows none.
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let signed = old_registration("http://127.0.0.1:9/api/v1", "http://127.0.0.1:9/");
    let path = Path(realm_id().to_string());
    let listing = put_realm(State(state.clone()), path, Json(signed))
        .await
        .unwrap();
    assert!(listing.totals.is_none());
    let none = Query(RealmsQuery::default());
    let listed = body(list_realms(State(state), none).await.unwrap()).await;
    assert_eq!(listed[0]["totals"], serde_json::Value::Null);
}

#[tokio::test]
async fn totals_follow_renewals() {
    // Each renewal's newer totals replace the stored ones and leave the entry alone.
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let now = unix_timestamp_secs();
    let entry = |issued_at| Entry {
        registration: registration("https://realm.example.org", issued_at),
        received_at: now,
        verified: false,
        problems: Vec::new(),
    };
    state
        .store
        .register(&realm_id(), &entry(now - 20), now)
        .unwrap();
    let sent = send_totals(&state, realm_id(), signed_totals(realm_id(), 5, now - 20));
    assert_eq!(sent.await.unwrap(), StatusCode::NO_CONTENT);
    state
        .store
        .register(&realm_id(), &entry(now - 10), now)
        .unwrap();
    let renewed = signed_totals(realm_id(), 12_345_678_900_000, now - 10);
    send_totals(&state, realm_id(), renewed).await.unwrap();
    let none = Query(RealmsQuery::default());
    let listed = body(list_realms(State(state.clone()), none).await.unwrap()).await;
    assert_eq!(listed[0]["totals"]["data_bytes"], 12_345_678_900_000_u64);
    assert_eq!(listed[0]["totals"]["observed_at"], now - 10);
    assert_eq!(listed[0]["status"], "listed");
    let stored = state.store.stored_entry(&realm_id()).unwrap().unwrap();
    assert_eq!(stored, entry(now - 10));
    // Older totals are a replay and change nothing.
    let replay = send_totals(&state, realm_id(), signed_totals(realm_id(), 1, now - 15));
    assert!(matches!(
        replay.await,
        Err(RegistryError::Store(StoreError::Replayed))
    ));
    // A withdrawal drops the totals with the entry.
    state.store.withdraw(&realm_id(), now, now).unwrap();
    assert_eq!(state.store.totals(&realm_id()).unwrap(), None);
}

#[tokio::test]
async fn totals_other_realm() {
    // A realm can neither file its totals under another realm nor sign another's totals.
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let now = unix_timestamp_secs();
    let other_key = SigningKey::from_bytes(&[8; 32]).verifying_key();
    let other_id = RealmId::from_bytes(other_key.to_bytes());
    let own = send_totals(&state, other_id, signed_totals(realm_id(), 5, now)).await;
    assert!(matches!(
        own,
        Err(RegistryError::Signature(FederationError::RealmMismatch))
    ));
    let forged = signed_totals(other_id, 5, now);
    let forged = send_totals(&state, other_id, forged).await;
    assert!(matches!(
        forged,
        Err(RegistryError::Signature(FederationError::BadSignature))
    ));
    assert_eq!(state.store.totals(&other_id).unwrap(), None);
}

#[tokio::test]
async fn invalid_totals_refused() {
    use tower::ServiceExt;
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let now = unix_timestamp_secs();
    // No entry yet: totals alone do not create a listing.
    let unknown = send_totals(&state, realm_id(), signed_totals(realm_id(), 5, now)).await;
    assert!(matches!(
        unknown,
        Err(RegistryError::Store(StoreError::NotFound))
    ));
    let entry = Entry {
        registration: registration("https://realm.example.org", now),
        received_at: now,
        verified: false,
        problems: Vec::new(),
    };
    state.store.register(&realm_id(), &entry, now).unwrap();
    let max = aruna_core::federation::MAX_TOTAL;
    let large = send_totals(&state, realm_id(), signed_totals(realm_id(), max + 1, now)).await;
    assert!(matches!(large, Err(RegistryError::BadTotals(_))));
    // The handler reads the clock later, so stay far beyond the limit on slow runs.
    let future = now + crate::store::MAX_FUTURE_SECS + 3600;
    let ahead = send_totals(&state, realm_id(), signed_totals(realm_id(), 5, future)).await;
    assert!(matches!(
        ahead,
        Err(RegistryError::Store(StoreError::FutureIssued))
    ));
    // An oversized body is refused before it is parsed.
    let mut wire = serde_json::to_value(signed_totals(realm_id(), 5, now)).unwrap();
    wire["padding"] = "a".repeat(MAX_TOTALS_BODY).into();
    let request = axum::http::Request::put(format!("/v1/realms/{}/totals", realm_id()))
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(wire.to_string()))
        .unwrap();
    let response = router(state.clone()).oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(state.store.totals(&realm_id()).unwrap(), None);
    let fits = send_totals(&state, realm_id(), signed_totals(realm_id(), max, now)).await;
    assert_eq!(fits.unwrap(), StatusCode::NO_CONTENT);
}

#[test]
fn accepts_signed_registration() {
    let signed = registration("https://realm.example.org", 10);
    assert!(check_registration(&realm_id(), &signed).is_ok());
}

#[test]
fn rejects_invalid_urls() {
    // Checked before any fetch or write; a private HTTPS URL still passes admission.
    for base in ["http://realm.example.org", "ftp://realm.example.org"] {
        let signed = registration(base, 10);
        assert!(matches!(
            check_registration(&realm_id(), &signed),
            Err(RegistryError::BadUrl)
        ));
    }
    let private = registration("https://10.0.0.5", 10);
    assert!(check_registration(&realm_id(), &private).is_ok());
}

#[test]
fn rejects_oversized_facts() {
    // Signed descriptors still meet the settings bounds before any fetch or history write.
    let resign = |edit: &dyn Fn(&mut aruna_core::federation::RealmDescriptor)| {
        let mut payload = registration("https://realm.example.org", 10).payload;
        let mut descriptor = payload.descriptor.payload.clone();
        edit(&mut descriptor);
        payload.descriptor = Signed::sign(descriptor, &capabilities()).unwrap();
        Signed::sign(payload, &capabilities()).unwrap()
    };
    let long = aruna_core::federation::MAX_NAME_LEN + 1;
    let edits: [&dyn Fn(&mut aruna_core::federation::RealmDescriptor); 4] = [
        &|d| d.name = "a".repeat(long),
        &|d| d.name = " ".to_string(),
        &|d| d.description = "a".repeat(aruna_core::federation::MAX_DESCRIPTION_LEN + 1),
        &|d| d.contact = Some("not an address".to_string()),
    ];
    for edit in edits {
        assert!(matches!(
            check_registration(&realm_id(), &resign(edit)),
            Err(RegistryError::BadDescriptor(_))
        ));
    }
    let fits = resign(&|d| d.name = "a".repeat(long - 1));
    assert!(check_registration(&realm_id(), &fits).is_ok());
}

#[test]
fn rejects_other_realm() {
    let signed = registration("https://realm.example.org", 10);
    let other = RealmId::from_bytes([3; 32]);
    assert!(matches!(
        check_registration(&other, &signed),
        Err(RegistryError::Signature(FederationError::RealmMismatch))
    ));
}

#[test]
fn rejects_forged_descriptor() {
    // A realm-signed registration cannot carry a descriptor signed by another key.
    let mut payload = registration("https://realm.example.org", 10).payload;
    let other = NodeCapabilities::management_node(SigningKey::from_bytes(&[8; 32])).unwrap();
    payload.descriptor = Signed::sign(payload.descriptor.payload, &other).unwrap();
    let signed = Signed::sign(payload, &capabilities()).unwrap();
    assert!(matches!(
        check_registration(&realm_id(), &signed),
        Err(RegistryError::Signature(FederationError::BadSignature))
    ));
}

#[test]
fn parses_resolve_tails() {
    let realm = realm_id();
    let version = format!("{realm}/01JMETADATA0123456789ABCDE");
    assert_eq!(parse_tail(&version), Some((realm, version.clone())));
    // Bucket and prefix forms keep their trailing segment.
    let bucket = format!("{realm}/01JMETADATA0123456789ABCDE/");
    assert_eq!(parse_tail(&bucket), Some((realm, bucket.clone())));
    let key = SigningKey::from_bytes(&[4; 32]).verifying_key();
    let node = aruna_core::id::NodeId::from_bytes(key.as_bytes()).unwrap();
    let arn = format!("arn:aruna:{realm}:{node}:s3/reads/a%20b@01JMETADATA0123456789ABCDE");
    assert_eq!(parse_tail(&arn), Some((realm, arn.clone())));
    for bad in [
        "",
        "abc",
        "../x",
        &format!("{realm}/not-a-ulid"),
        "https://evil.example",
    ] {
        assert_eq!(parse_tail(bad), None, "{bad}");
    }
}

#[test]
fn https_targets_only() {
    let url = |value: &str| url::Url::parse(value).unwrap();
    assert_eq!(
        resolve_target(
            &url("https://realm.example.org/api/v1"),
            NODE_RESOLVE_ROUTE,
            "r/v"
        ),
        Some("https://realm.example.org/api/v1/resolve/r/v".to_string())
    );
    assert_eq!(
        resolve_target(
            &url("https://realm.example.org/api/v1/"),
            NODE_RESOLVE_ROUTE,
            "r/v"
        ),
        Some("https://realm.example.org/api/v1/resolve/r/v".to_string())
    );
    for refused in [
        "http://realm.example.org/api/v1",
        "https://user@realm.example.org/api/v1",
        "https://realm.example.org/api/v1?x=1",
        "https://realm.example.org/api/v1#top",
    ] {
        assert_eq!(
            resolve_target(&url(refused), NODE_RESOLVE_ROUTE, "r/v"),
            None,
            "{refused}"
        );
    }
}

#[tokio::test]
async fn resolves_approved_realms() {
    // Only approval opens the resolver; verification is shown, never checked here.
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(RegistryState::new(
        Store::open(dir.path()).unwrap(),
        EgressGuard::new(aruna_core::egress::EgressPolicy::strict()).unwrap(),
    ));
    let now = unix_timestamp_secs();
    let tail = format!("{}/01JMETADATA0123456789ABCDE", realm_id());
    let uri: Uri = format!("{RESOLVE_PREFIX}{tail}").parse().unwrap();
    let missing = resolve_id(State(state.clone()), uri.clone()).await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(missing.headers()[header::CACHE_CONTROL], "no-store");
    let entry = Entry {
        registration: registration("https://realm.example.org", now),
        received_at: now,
        verified: false,
        problems: Vec::new(),
    };
    state.store.register(&realm_id(), &entry, now).unwrap();
    let set = |status| {
        let next = AdminState {
            status,
            ..AdminState::default()
        };
        state
            .store
            .update_admin(&realm_id(), next, "test", now)
            .unwrap();
    };
    for status in [RealmStatus::Listed, RealmStatus::Hidden] {
        set(status);
        let refused = resolve_id(State(state.clone()), uri.clone()).await;
        assert_eq!(refused.status(), StatusCode::NOT_FOUND, "{status:?}");
    }
    set(RealmStatus::Approved);
    let found = resolve_id(State(state.clone()), uri.clone()).await;
    assert_eq!(found.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(found.headers()[header::CACHE_CONTROL], "no-store");
    let location = found.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        location.ends_with(&format!("/resolve/{tail}")),
        "{location}"
    );
    assert!(
        location.starts_with("https://realm.example.org"),
        "{location}"
    );
    // A retired realm answers 410 with its name, also after it withdrew.
    set(RealmStatus::Retired);
    state.store.withdraw(&realm_id(), now + 1, now + 1).unwrap();
    let gone = resolve_id(State(state), uri).await;
    assert_eq!(gone.status(), StatusCode::GONE);
    let text = axum::body::to_bytes(gone.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(&text[..], b"realm Realm is retired");
}

async fn body(response: Response) -> serde_json::Value {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX);
    serde_json::from_slice(&bytes.await.unwrap()).unwrap()
}

#[tokio::test]
async fn listing_marks_stale() {
    // Both read routes mark KPIs observed 24 hours ago as stale and keep unknown ones null.
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(RegistryState::new(
        Store::open(dir.path()).unwrap(),
        EgressGuard::new(aruna_core::egress::EgressPolicy::strict()).unwrap(),
    ));
    let now = unix_timestamp_secs();
    let entry = |observed_at| Entry {
        registration: registration("https://realm.example.org", observed_at),
        received_at: now,
        verified: false,
        problems: Vec::new(),
    };
    let observed = now - crate::store::STALE_SECS;
    state
        .store
        .register(&realm_id(), &entry(observed), now)
        .unwrap();
    let none = Query(RealmsQuery::default());
    let listed = body(list_realms(State(state.clone()), none).await.unwrap()).await;
    assert_eq!(listed[0]["stale"], true);
    let kpis = &listed[0]["registration"]["payload"]["kpis"];
    assert_eq!(kpis["groups"], serde_json::Value::Null);
    assert_eq!(kpis["live_datasets"], 3);
    let path = Path(realm_id().to_string());
    let one = body(get_realm(State(state.clone()), path).await.unwrap()).await;
    assert_eq!(one["stale"], true);
    // A renewal with fresh KPIs clears the mark.
    state.store.register(&realm_id(), &entry(now), now).unwrap();
    let none = Query(RealmsQuery::default());
    let listed = body(list_realms(State(state), none).await.unwrap()).await;
    assert_eq!(listed[0]["stale"], false);
}
