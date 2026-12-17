//! Builds the management node state and the secret requests the secret route and tool tests share.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use aruna_core::keys::generate_signing_key;
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use aruna_ops_identity::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_runner::driver::drive;
use aruna_runner::testing::test_context;
use tempfile::TempDir;
use ulid::Ulid;

use crate::error::JsonBody;
use crate::routes::secrets::CreateSecretRequest;
use crate::server::state::ServerState;
use crate::tests::routes::{test_state, test_storage};

/// A field value that must never appear in an answer.
pub const CANARY: &str = "canary-route-4e1";

/// A management node state with one realm admin; returns the admin's id.
pub async fn setup_state() -> (TempDir, Arc<ServerState>, UserId) {
    let (dir, storage) = test_storage();
    let context = Arc::new(test_context(storage));
    let signing_key = generate_signing_key();
    let realm_id = RealmId::from_bytes(signing_key.verifying_key().to_bytes());
    let actor = Actor {
        node_id: iroh::SecretKey::generate().public(),
        user_id: UserId::local(Ulid::generate(), realm_id),
        realm_id,
    };
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: actor.clone(),
            realm_description: "Realm".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        &context,
    )
    .await
    .unwrap();
    let claim = ClaimInitialInput {
        actor: actor.clone(),
    };
    drive(ClaimInitialOperation::new(claim), &context)
        .await
        .unwrap();
    let capabilities = NodeCapabilities::management_node(signing_key).unwrap();
    let state = Arc::new(test_state(context, realm_id, actor.node_id, capabilities).await);
    (dir, state, actor.user_id)
}

pub fn auth(state: &ServerState, user_id: UserId) -> AuthContext {
    AuthContext {
        user_id,
        realm_id: state.get_realm_id(),
        path_restrictions: None,
        session: None,
    }
}

pub fn create(name: &str) -> JsonBody<CreateSecretRequest> {
    JsonBody(CreateSecretRequest {
        name: name.to_string(),
        kind: "bearer".to_string(),
        description: "Catalog API".to_string(),
        settings: BTreeMap::new(),
        fields: [("token".to_string(), CANARY.to_string())].into(),
        uses: Vec::new(),
        readable: false,
    })
}
