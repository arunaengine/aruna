//! Tests that webhook routes show only the caller's current subscription, never its secret,
//! and store changes on the answering node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::UnrestrictedAuth;
use crate::tests::routes::{test_state, test_storage};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::handle::Handle;
use aruna_core::structs::execution::setting::SettingChannel;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, PathRestriction, Permission};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::user::id::UserId;
use aruna_runner::testing::test_context;
use ed25519_dalek::SigningKey;
use ulid::Ulid;

#[tokio::test]
async fn get_hides_secret() {
    let (_dir, storage) = test_storage();
    let realm_key = SigningKey::from_bytes(&[5u8; 32]);
    let realm_id = RealmId::from_bytes(realm_key.verifying_key().to_bytes());
    let node_id = iroh::SecretKey::from_bytes(&[19u8; 32]).public();
    let context = Arc::new(test_context(storage));
    let capabilities = NodeCapabilities::management_node(realm_key).unwrap();
    let state = Arc::new(test_state(context.clone(), realm_id, node_id, capabilities).await);
    let auth = |user: UserId| AuthContext {
        user_id: user,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let owner = auth(UserId::local(Ulid::generate(), realm_id));
    let other = auth(UserId::local(Ulid::generate(), realm_id));
    let unreadable = get_webhook(State(state.clone()), UnrestrictedAuth(owner.clone())).await;
    assert!(matches!(
        unreadable,
        Err(ServerError::ServiceUnavailableReason(_))
    ));

    let actor = Actor {
        node_id,
        user_id: owner.user_id,
        realm_id,
    };
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(node_id, RealmNodeKind::Management);
    let write = StorageEffect::Write {
        key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
        key: realm_id.as_bytes().to_vec().into(),
        value: config.to_bytes(&actor).unwrap().into(),
        txn_id: None,
    };
    context
        .storage_handle
        .send_effect(Effect::Storage(write))
        .await;
    let subscription = WebhookSubscription {
        subscription_id: Ulid::from_parts(1, 1),
        user_id: owner.user_id,
        stamp: aruna_core::register::RegisterStamp {
            counter: 1,
            node_id,
            write_id: Ulid::from_parts(1, 1),
        },
        url: Some("https://hooks.example.org/aruna".to_string()),
        sealed: Some(b"sealed-canary".to_vec()),
        created_at_ms: 1,
    };
    let target = SettingChannel::Webhook.target(owner.user_id, subscription.subscription_id);
    let write = StorageEffect::Write {
        key_space: target.storage_keyspace(),
        key: target.storage_key(),
        value: subscription.to_bytes().unwrap().into(),
        txn_id: None,
    };
    context
        .storage_handle
        .send_effect(Effect::Storage(write))
        .await;

    let Json(read) = get_webhook(State(state.clone()), UnrestrictedAuth(owner.clone()))
        .await
        .unwrap();
    assert_eq!(
        (read.secret.as_deref(), read.event.as_str()),
        (None, "share.upload")
    );
    assert_eq!(
        read.subscription_id,
        subscription.subscription_id.to_string()
    );
    assert!(!serde_json::to_string(&read).unwrap().contains("canary"));
    let foreign = get_webhook(State(state.clone()), UnrestrictedAuth(other)).await;
    assert!(matches!(foreign, Err(ServerError::NotFound)));
    let restricted = AuthContext {
        path_restrictions: Some(vec![PathRestriction {
            pattern: "/**".to_string(),
            permission: Permission::READ,
        }]),
        ..owner.clone()
    };
    // `get_webhook` takes `UnrestrictedAuth`, so the refusal is its check.
    let refused = crate::auth::require_unrestricted_auth(&state, Some(restricted));
    assert!(matches!(refused, Err(ServerError::Forbidden)));
    let invalid = set_webhook(
        State(state.clone()),
        UnrestrictedAuth(owner.clone()),
        JsonBody(WebhookRequest {
            url: "ftp://example.org".to_string(),
        }),
    )
    .await;
    assert!(matches!(invalid, Err(ServerError::BadRequestReason(_))));
    // Removing is a newer local register write.
    let removed = delete_webhook(State(state.clone()), UnrestrictedAuth(owner.clone())).await;
    assert_eq!(removed.unwrap(), StatusCode::NO_CONTENT);
    let gone = get_webhook(State(state.clone()), UnrestrictedAuth(owner.clone())).await;
    assert!(matches!(gone, Err(ServerError::NotFound)));
}

#[tokio::test]
async fn device_node_refuses() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId([3u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[20u8; 32]).public();
    let capabilities = NodeCapabilities::user_node(realm_id).unwrap();
    let context = Arc::new(test_context(storage));
    let state = Arc::new(test_state(context, realm_id, node_id, capabilities).await);
    let owner = AuthContext {
        user_id: UserId::local(Ulid::generate(), realm_id),
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let read = get_webhook(State(state.clone()), UnrestrictedAuth(owner.clone())).await;
    assert!(matches!(read, Err(ServerError::Conflict(_))));
    let request = JsonBody(WebhookRequest {
        url: "https://hooks.example.org/aruna".to_string(),
    });
    let set = set_webhook(
        State(state.clone()),
        UnrestrictedAuth(owner.clone()),
        request,
    )
    .await;
    assert!(matches!(set, Err(ServerError::Conflict(_))));
    let removed = delete_webhook(State(state), UnrestrictedAuth(owner)).await;
    assert!(matches!(removed, Err(ServerError::Conflict(_))));
}

/// A federated caller from another realm cannot read, set or remove notification settings here.
#[tokio::test]
async fn foreign_user_forbidden() {
    let (_dir, storage) = test_storage();
    let realm_key = SigningKey::from_bytes(&[6u8; 32]);
    let realm_id = RealmId::from_bytes(realm_key.verifying_key().to_bytes());
    let other_realm = RealmId::from_bytes(
        SigningKey::from_bytes(&[7u8; 32])
            .verifying_key()
            .to_bytes(),
    );
    let node_id = iroh::SecretKey::from_bytes(&[21u8; 32]).public();
    let context = Arc::new(test_context(storage));
    let capabilities = NodeCapabilities::management_node(realm_key).unwrap();
    let state = Arc::new(test_state(context.clone(), realm_id, node_id, capabilities).await);
    let actor = Actor {
        node_id,
        user_id: UserId::local(Ulid::generate(), realm_id),
        realm_id,
    };
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(node_id, RealmNodeKind::Management);
    let write = StorageEffect::Write {
        key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
        key: realm_id.as_bytes().to_vec().into(),
        value: config.to_bytes(&actor).unwrap().into(),
        txn_id: None,
    };
    context
        .storage_handle
        .send_effect(Effect::Storage(write))
        .await;

    let foreign = AuthContext {
        user_id: UserId::local(Ulid::generate(), other_realm),
        realm_id,
        path_restrictions: None,
        session: None,
    };
    assert!(crate::auth::require_unrestricted_auth(&state, Some(foreign.clone())).is_ok());

    let request = || {
        JsonBody(WebhookRequest {
            url: "https://hooks.example.org/aruna".to_string(),
        })
    };
    assert!(matches!(
        set_webhook(
            State(state.clone()),
            UnrestrictedAuth(foreign.clone()),
            request()
        )
        .await,
        Err(ServerError::Forbidden)
    ));
    assert!(matches!(
        get_webhook(State(state.clone()), UnrestrictedAuth(foreign.clone())).await,
        Err(ServerError::Forbidden)
    ));
    assert!(matches!(
        delete_webhook(State(state.clone()), UnrestrictedAuth(foreign.clone())).await,
        Err(ServerError::Forbidden)
    ));
    assert!(matches!(
        settings_node(&state, &foreign).await,
        Err(ServerError::Forbidden)
    ));

    let local = AuthContext {
        user_id: actor.user_id,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    assert!(
        set_webhook(State(state), UnrestrictedAuth(local), request())
            .await
            .is_ok()
    );
}
