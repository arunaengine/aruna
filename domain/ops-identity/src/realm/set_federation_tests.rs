//! Tests federation settings: signed descriptors, conflicts, registry publishing and refusals.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::document_repository::GetConfigOperation;
use aruna_core::admin_documents::AdminDocumentDot;
use aruna_core::document::DocumentOutboxRecord;
use aruna_core::keyspaces::{AUTH_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::reducer::{AdminConflict, AdminConflictValue};
use aruna_core::structs::identity::realm::{
    OidcProviderConfig, RealmAuthorizationDocument, RealmId, RealmNodeKind,
};
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::memory_context;
use ed25519_dalek::SigningKey;
use ulid::Ulid;

fn realm_key() -> SigningKey {
    SigningKey::from_bytes(&[9u8; 32])
}

fn actor() -> Actor {
    let realm_id = RealmId::from_bytes(realm_key().verifying_key().to_bytes());
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[1u8; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([1u8; 16]), realm_id),
        realm_id,
    }
}

fn request(actor: &Actor, api_url: &str) -> SetFederationConfig {
    SetFederationConfig {
        actor: actor.clone(),
        auth_context: Some(AuthContext {
            user_id: actor.user_id,
            realm_id: actor.realm_id,
            path_restrictions: None,
            session: None,
        }),
        node_capabilities: NodeCapabilities::management_node(realm_key()).unwrap(),
        name: "Realm".to_string(),
        description: None,
        contact: None,
        login_providers: Vec::new(),
        api_url: Url::parse(api_url).unwrap(),
        portal_url: Url::parse("https://portal.example.org").unwrap(),
        registry_url: None,
        registration: RegistrationMode::Enabled,
        accepted_realms: AcceptedRealms::None,
        expected: None,
        now: 100,
    }
}

async fn write(ctx: &DriverContext, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    aruna_runner::testing::write_value(&ctx.storage_handle, key_space, key, value).await;
}

async fn seed(ctx: &DriverContext, actor: &Actor, kind: RealmNodeKind, admin: bool) {
    let mut document = RealmConfigDocument::new(actor.realm_id, Vec::new(), 3);
    document.ensure_node(actor.node_id, kind);
    let target = DocumentTarget::RealmConfig {
        realm_id: actor.realm_id,
    };
    let value = document.to_bytes(actor).unwrap();
    write(
        ctx,
        target.storage_keyspace(),
        target.storage_key().to_vec(),
        value,
    )
    .await;
    let mut authorization = RealmAuthorizationDocument::default_realm_doc(actor.realm_id);
    for role in authorization.roles.values_mut() {
        if admin {
            role.assigned_users.insert(actor.user_id);
        }
    }
    let value = authorization.to_bytes(actor).unwrap();
    write(
        ctx,
        AUTH_KEYSPACE,
        actor.realm_id.as_bytes().to_vec(),
        value,
    )
    .await;
}

async fn stored(ctx: &DriverContext, actor: &Actor) -> Option<FederationSettings> {
    drive(GetConfigOperation::new(actor.realm_id), ctx)
        .await
        .expect("config reads")
        .federation
}

#[tokio::test]
async fn stores_signed_descriptor() {
    // The stored descriptor verifies for the realm and its issue time only grows.
    let ctx = memory_context();
    let actor = actor();
    seed(&ctx, &actor, RealmNodeKind::Management, true).await;

    let mut config = request(&actor, "https://api.example.org");
    drive(SetFederationOperation::new(config.clone()), &ctx)
        .await
        .expect("settings store");
    let first = stored(&ctx, &actor).await.expect("settings stored");
    assert_eq!(first.descriptor.verify(&actor.realm_id), Ok(()));
    assert_eq!(first.descriptor.payload.issued_at, 100);

    config.expected = Some(first.digest().unwrap());
    drive(SetFederationOperation::new(config), &ctx)
        .await
        .expect("settings store again");
    let second = stored(&ctx, &actor).await.expect("settings stored");
    assert_eq!(second.descriptor.payload.issued_at, 101);
}

#[tokio::test]
async fn renames_resign_descriptor() {
    // A rename re-signs the descriptor with the realm key and keeps the other public facts.
    let ctx = memory_context();
    let actor = actor();
    seed(&ctx, &actor, RealmNodeKind::Management, true).await;
    let mut document = RealmConfigDocument::new(actor.realm_id, Vec::new(), 3);
    document.ensure_node(actor.node_id, RealmNodeKind::Management);
    document.oidc_providers.push(OidcProviderConfig {
        id: "default".to_string(),
        issuer: "https://login.example.org/realms/aruna".to_string(),
        audience: "aruna".to_string(),
        discovery_url: String::new(),
    });
    let target = DocumentTarget::RealmConfig {
        realm_id: actor.realm_id,
    };
    let value = document.to_bytes(&actor).unwrap();
    write(
        &ctx,
        target.storage_keyspace(),
        target.storage_key().to_vec(),
        value,
    )
    .await;

    let mut config = request(&actor, "https://api.example.org");
    config.description = Some("About the realm".to_string());
    config.contact = Some("data@example.org".to_string());
    config.login_providers = vec!["default".to_string()];
    drive(SetFederationOperation::new(config.clone()), &ctx)
        .await
        .expect("settings store");
    let first = stored(&ctx, &actor).await.expect("settings stored");
    let issuer = &first.descriptor.payload.login_providers[0].issuer;
    assert_eq!(issuer, "https://login.example.org/realms/aruna");

    config.expected = Some(first.digest().unwrap());
    config.name = "Renamed".to_string();
    config.description = None;
    drive(SetFederationOperation::new(config.clone()), &ctx)
        .await
        .expect("rename stores");
    let renamed = stored(&ctx, &actor).await.expect("settings stored");
    let payload = &renamed.descriptor.payload;
    assert_eq!(renamed.descriptor.verify(&actor.realm_id), Ok(()));
    assert_eq!(payload.realm_id, actor.realm_id);
    assert_eq!(payload.name, "Renamed");
    assert_eq!(payload.description, "About the realm");
    assert_eq!(payload.contact.as_deref(), Some("data@example.org"));
    assert!(payload.issued_at > first.descriptor.payload.issued_at);

    config.expected = Some(renamed.digest().unwrap());
    config.login_providers = vec!["unknown".to_string()];
    let error = drive(SetFederationOperation::new(config), &ctx)
        .await
        .expect_err("an unknown provider is refused");
    assert!(matches!(error, SetFederationError::InvalidSettings { .. }));
    assert_eq!(stored(&ctx, &actor).await, Some(renamed));
}

#[test]
fn issued_above_conflicts() {
    // A conflict candidate newer than the stored descriptor raises the next issue time.
    let actor = actor();
    let config = request(&actor, "https://api.example.org");
    let operation = FederationWrite::new(Arc::new(config.clone()));
    let empty = RealmConfigDocument::new(actor.realm_id, Vec::new(), 3);
    let settings_at = |issued_at: u64| {
        let mut config = config.clone();
        config.now = issued_at;
        FederationWrite::new(Arc::new(config))
            .signed_settings(&empty, &AdminDocumentState::new(operation.admin_target()))
            .unwrap()
    };
    let stored = settings_at(200);
    let candidate = |issued_at| AdminConflictValue {
        value: Some(serde_json::to_string(&settings_at(issued_at)).unwrap()),
        dot: AdminDocumentDot {
            event_id: Ulid::from_bytes([issued_at as u8; 16]),
            origin_node_id: actor.node_id,
            origin_seq: issued_at,
        },
    };
    let mut state = AdminDocumentState::new(operation.admin_target());
    state.conflicts.insert(
        CONFIG_FEDERATION_PATH.to_string(),
        AdminConflict {
            path: CONFIG_FEDERATION_PATH.to_string(),
            values: vec![candidate(500), candidate(300)],
        },
    );
    let mut document = empty.clone();
    document.federation = Some(stored);
    let signed = operation.signed_settings(&document, &state).unwrap();
    assert_eq!(signed.descriptor.payload.issued_at, 501);
}

/// Runs the write to its batch without I/O and returns the written realm config and admin ops.
fn written_ops(
    description: Option<&str>,
) -> (FederationWrite, String, Vec<AdminDocumentOperation>) {
    let actor = actor();
    let mut config = request(&actor, "https://api.example.org");
    config.description = description.map(str::to_string);
    let mut document = RealmConfigDocument::new(actor.realm_id, Vec::new(), 3);
    document.description = "Old_Realm".to_string();
    document.ensure_node(actor.node_id, RealmNodeKind::Management);
    let value = Value::from(document.to_bytes(&actor).unwrap());
    let mut write = FederationWrite::new(Arc::new(config));
    write.first().unwrap();
    let Ok(Next::Call(IoCall::Write(writes))) =
        write.next(IoResult::Values(vec![Some(value), None]))
    else {
        panic!("expected one batch write");
    };
    let stored = RealmConfigDocument::from_bytes(&writes[0].2).unwrap();
    let ops = writes
        .iter()
        .filter(|(key_space, _, _)| *key_space == SYNC_OUTBOX_KEYSPACE)
        .map(|(_, _, value)| {
            let record: DocumentOutboxRecord = postcard::from_bytes(value).unwrap();
            match record.event {
                DocumentOutboxEvent::AdminOperation { event, .. } => event.op,
                other => panic!("expected an admin operation, got {other:?}"),
            }
        })
        .collect();
    (write, stored.description, ops)
}

#[test]
fn write_signs_description() {
    // The signed descriptor carries the realm description the write stores with it.
    let actor = actor();
    let mut first = RealmConfigDocument::new(actor.realm_id, Vec::new(), 3);
    first.ensure_node(actor.node_id, RealmNodeKind::Management);
    let mut write = FederationWrite::new(Arc::new(request(&actor, "https://api.example.org")));
    let (written, output) = crate::realm::commit_retry::write_once(&mut write, &actor, &first);
    let settings = written.federation.clone().expect("settings written");
    assert_eq!(settings.descriptor.payload.description, written.description);
    assert_eq!(output, written);
    crate::realm::commit_retry::retries_conflicts::<FederationWrite>();
}

#[test]
fn registry_publishes_soon() {
    // Only settings with a registry URL shorten the publication timer after the commit.
    let (mut write, _, _) = written_ops(None);
    let Ok(Next::Then { mut output, calls }) = write.next(IoResult::Done) else {
        panic!("expected the config with the timers");
    };
    assert_eq!(calls.len(), 1);
    let settings = output.federation.as_mut().expect("settings written");
    settings.registry_url = Some(Url::parse("https://registry.example.org").unwrap());
    assert!(FederationWrite::publication(&output).is_some());
}

#[test]
fn node_skips_check() {
    // The node itself acts without a caller context and goes straight to the write.
    let mut config = request(&actor(), "https://api.example.org");
    config.auth_context = None;
    let mut operation = SetFederationOperation::new(config);
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(operation.authorized);
}

#[test]
fn description_sets_realm() {
    // A changed description also replaces the replicated realm description in the same write.
    let (mut write, description, ops) = written_ops(Some("NFDI4LS"));
    assert_eq!(description, "NFDI4LS");
    assert!(matches!(
        ops.as_slice(),
        [
            AdminDocumentOperation::ConfigFederationSet { .. },
            AdminDocumentOperation::ConfigDescriptionSet { description },
        ] if description == "NFDI4LS"
    ));
    let Ok(Next::Then { output, .. }) = write.next(IoResult::Done) else {
        panic!("expected the config after the commit");
    };
    assert_eq!(output.description, "NFDI4LS");

    // Without a description, or with the current one, the realm description stays.
    for kept in [None, Some("Old_Realm")] {
        let (_, description, ops) = written_ops(kept);
        assert_eq!(description, "Old_Realm");
        assert!(matches!(
            ops.as_slice(),
            [AdminDocumentOperation::ConfigFederationSet { .. }]
        ));
    }
}

#[tokio::test]
async fn refuses_changed_settings() {
    // A write based on an older read, or a first setup over stored settings, changes nothing.
    let ctx = memory_context();
    let actor = actor();
    seed(&ctx, &actor, RealmNodeKind::Management, true).await;
    let mut config = request(&actor, "https://api.example.org");
    drive(SetFederationOperation::new(config.clone()), &ctx)
        .await
        .expect("first setup stores");
    let first = stored(&ctx, &actor).await.expect("settings stored");

    let error = drive(SetFederationOperation::new(config.clone()), &ctx)
        .await
        .expect_err("a second first setup is refused");
    assert_eq!(error, SetFederationError::SettingsChanged);

    config.expected = Some(first.digest().unwrap());
    drive(SetFederationOperation::new(config.clone()), &ctx)
        .await
        .expect("a write on the current settings stores");
    let second = stored(&ctx, &actor).await.expect("settings stored");

    config.api_url = Url::parse("https://other.example.org").unwrap();
    let error = drive(SetFederationOperation::new(config), &ctx)
        .await
        .expect_err("a write on older settings is refused");
    assert_eq!(error, SetFederationError::SettingsChanged);
    assert_eq!(stored(&ctx, &actor).await, Some(second));
}

#[tokio::test]
async fn node_creates_once() {
    // The node needs no token, and stored settings stay, also a cleared URL and a disabled mode.
    let ctx = memory_context();
    let actor = actor();
    seed(&ctx, &actor, RealmNodeKind::Management, false).await;
    let mut config = request(&actor, "https://api.example.org");
    config.auth_context = None;
    config.registration = RegistrationMode::Disabled;
    drive(SetFederationOperation::new(config.clone()), &ctx)
        .await
        .expect("the node stores the first settings");
    let first = stored(&ctx, &actor).await.expect("settings stored");
    assert_eq!(first.descriptor.verify(&actor.realm_id), Ok(()));

    config.registry_url = Some(Url::parse("https://registry.example.org").unwrap());
    config.registration = RegistrationMode::Enabled;
    let error = drive(SetFederationOperation::new(config), &ctx)
        .await
        .expect_err("stored settings are never replaced");
    assert_eq!(error, SetFederationError::SettingsChanged);
    assert_eq!(stored(&ctx, &actor).await, Some(first));
}

#[tokio::test]
async fn refuses_non_admin() {
    let ctx = memory_context();
    let actor = actor();
    seed(&ctx, &actor, RealmNodeKind::Management, false).await;

    let error = drive(
        SetFederationOperation::new(request(&actor, "https://api.example.org")),
        &ctx,
    )
    .await
    .expect_err("a non-admin is refused");
    assert_eq!(error, SetFederationError::Unauthorized);
    assert_eq!(stored(&ctx, &actor).await, None);
}

#[tokio::test]
async fn refuses_server_node() {
    // Peers reject realm-config events from a server node, so it never writes them.
    let ctx = memory_context();
    let actor = actor();
    seed(&ctx, &actor, RealmNodeKind::Server, true).await;

    let error = drive(
        SetFederationOperation::new(request(&actor, "https://api.example.org")),
        &ctx,
    )
    .await
    .expect_err("a server node is refused");
    assert_eq!(error, SetFederationError::NotManagementNode);
}

#[tokio::test]
async fn refuses_plain_http() {
    let ctx = memory_context();
    let actor = actor();
    seed(&ctx, &actor, RealmNodeKind::Management, true).await;

    let error = drive(
        SetFederationOperation::new(request(&actor, "http://api.example.org")),
        &ctx,
    )
    .await
    .expect_err("plain http is refused");
    assert!(matches!(error, SetFederationError::InvalidSettings { .. }));
    assert_eq!(stored(&ctx, &actor).await, None);
}
