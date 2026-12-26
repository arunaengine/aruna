//! Tests the metadata adapter record lookup and its realm and group permission gate.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::tests::routes::{seed_realm_auth, test_state, test_storage};
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
use aruna_core::structs::identity::realm::RealmId;
use aruna_runner::testing::test_context;
use ed25519_dalek::SigningKey;
use std::sync::Arc;
use ulid::Ulid;

fn test_realm_id() -> RealmId {
    RealmId::from_bytes(
        SigningKey::from_bytes(&[3u8; 32])
            .verifying_key()
            .to_bytes(),
    )
}

#[tokio::test]
async fn storage_failure_internal() {
    let (storage_handle, receivers) = aruna_storage::storage::handle::StorageHandle::new();
    drop(receivers);

    let realm_id = test_realm_id();
    let node_id = iroh::SecretKey::from_bytes(&[14u8; 32]).public();
    let state = test_state(
        Arc::new(test_context(storage_handle)),
        realm_id,
        node_id,
        NodeCapabilities::user_node(realm_id).unwrap(),
    )
    .await;

    let result = load_document_record(&state, Ulid::generate()).await;

    assert!(matches!(
        result,
        Err(ServerError::InternalError(message)) if message.to_string() == "Channel closed"
    ));
}

#[tokio::test]
async fn missing_group_forbidden() {
    let (_storage_dir, storage_handle) = test_storage();
    let realm_id = test_realm_id();
    let node_id = iroh::SecretKey::from_bytes(&[11u8; 32]).public();
    let user_id = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };
    let driver_ctx = Arc::new(test_context(storage_handle));
    seed_realm_auth(&driver_ctx, realm_id, &actor).await;

    let state = test_state(
        driver_ctx,
        realm_id,
        node_id,
        NodeCapabilities::user_node(realm_id).unwrap(),
    )
    .await;
    let missing_group = Ulid::generate();
    let path = format!("/{realm_id}/g/{missing_group}/meta/**");

    let result = ensure_permission(
        &state,
        AuthContext {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        path,
        Permission::WRITE,
    )
    .await;

    assert!(matches!(result, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn device_edit_owner() {
    // A device edits its replica without a holder's check, so only its unrestricted owner passes.
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    let (_storage_dir, storage_handle) = test_storage();
    let realm_id = test_realm_id();
    let node_id = iroh::SecretKey::from_bytes(&[12u8; 32]).public();
    let owner = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(node_id, RealmNodeKind::User { owner });
    storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: realm_id.as_bytes().to_vec().into(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    let state = test_state(
        Arc::new(test_context(storage_handle)),
        realm_id,
        node_id,
        NodeCapabilities::user_node(realm_id).unwrap(),
    )
    .await;
    let auth = AuthContext {
        user_id: owner,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let document_id = Ulid::generate();
    let extras = PolicyRequestExtras::rest;

    // The owner passes the gate and only then meets the missing placement.
    let owned = local_write_record(&state, &auth, document_id, extras()).await;
    assert!(
        matches!(owned, Err(ServerError::ServiceUnavailable)),
        "{owned:?}"
    );
    let restricted = AuthContext {
        path_restrictions: Some(vec![PathRestriction {
            pattern: format!("/{realm_id}/g/{}/meta/**", Ulid::generate()),
            permission: Permission::WRITE,
        }]),
        ..auth.clone()
    };
    let refused = local_write_record(&state, &restricted, document_id, extras()).await;
    assert!(matches!(refused, Err(ServerError::Forbidden)));
    let stranger = AuthContext {
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        ..auth
    };
    let refused = local_write_record(&state, &stranger, document_id, extras()).await;
    assert!(matches!(refused, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn restricted_names_readable() {
    // A restricted writer may not name an object it cannot read; unrestricted writers and
    // entities without an exact object are not checked here.
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::replication::VersionedObjectArn;
    let (_storage_dir, storage_handle) = test_storage();
    let realm_id = test_realm_id();
    let node_id = iroh::SecretKey::from_bytes(&[13u8; 32]).public();
    let state = test_state(
        Arc::new(test_context(storage_handle)),
        realm_id,
        node_id,
        NodeCapabilities::user_node(realm_id).unwrap(),
    )
    .await;
    let exact = VersionedObjectArn::new(
        realm_id,
        node_id,
        "bucket".to_string(),
        "secret.csv".to_string(),
        Ulid::generate(),
    )
    .unwrap();
    let crate_value = serde_json::json!({
        "@graph": [
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork"},
            {"@id": "secret.csv", "@type": "File", "contentUrl": exact.to_w3id()}
        ]
    });
    let plain = serde_json::json!({"@id": "notes.txt", "@type": "File"});
    let auth = AuthContext {
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let restricted = AuthContext {
        path_restrictions: Some(vec![PathRestriction {
            pattern: format!("/{realm_id}/g/{}/meta/**", Ulid::generate()),
            permission: Permission::WRITE,
        }]),
        ..auth.clone()
    };

    let entities = crate_entities(&crate_value);
    assert!(
        ensure_readable_files(&state, &auth, &entities)
            .await
            .is_ok()
    );
    assert!(matches!(
        ensure_readable_files(&state, &restricted, &entities).await,
        Err(ServerError::Forbidden)
    ));
    let single = crate_entities(&plain);
    assert!(
        ensure_readable_files(&state, &restricted, &single)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn restricted_refuses_forms() {
    // Restricted writers cannot bypass ensure_readable_files with s3://, global or hash forms.
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::data::identity::content_id;
    use aruna_core::structs::storage::global_id::GlobalId;
    let (_storage_dir, storage_handle) = test_storage();
    let realm_id = test_realm_id();
    let node_id = iroh::SecretKey::from_bytes(&[14u8; 32]).public();
    let state = test_state(
        Arc::new(test_context(storage_handle)),
        realm_id,
        node_id,
        NodeCapabilities::user_node(realm_id).unwrap(),
    )
    .await;
    let auth = AuthContext {
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let restricted = AuthContext {
        path_restrictions: Some(vec![PathRestriction {
            pattern: format!("/{realm_id}/g/{}/meta/**", Ulid::generate()),
            permission: Permission::WRITE,
        }]),
        ..auth.clone()
    };
    let version = GlobalId::Version {
        realm_id,
        version_id: Ulid::generate(),
    }
    .to_url();
    for id in [
        "s3://private-bucket/secret.csv".to_string(),
        version,
        content_id([9u8; 32]),
    ] {
        let entity = serde_json::json!({"@id": id, "@type": "File"});
        let entities = crate_entities(&entity);
        assert!(
            ensure_readable_files(&state, &auth, &entities)
                .await
                .is_ok()
        );
        assert!(matches!(
            ensure_readable_files(&state, &restricted, &entities).await,
            Err(ServerError::Forbidden)
        ));
    }
}
