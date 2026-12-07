//! Sends requests shaped like those of `aruna-cli` and the portal through the REST routes and
//! checks the documented status for anonymous, denied and allowed callers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rest_api;
use crate::openapi::ApiDoc;
use crate::tests::routes::{seed_group_docs, seed_realm_auth, send_json, write_fixture};
use crate::tests::users::{foreign_auth, setup_state};
use aruna_core::keyspaces::{REALM_CONFIG_KEYSPACE, USER_KEYSPACE};
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::identity::user::User;
use aruna_core::user::id::UserId;
use ulid::Ulid;

#[derive(Clone, Copy, Debug)]
enum Caller {
    Anonymous,
    /// A token of another realm.
    Foreign,
    /// A user of this realm without a role in the group.
    Outsider,
    /// The owner of the group.
    Member,
}

/// Documented path, query the clients send, caller and the status that caller must get.
const CALLS: &[(&str, &str, &str, Caller, u16)] = &[
    ("GET", "/system/info", "", Caller::Anonymous, 200),
    ("GET", "/system/realm", "", Caller::Anonymous, 200),
    ("GET", "/system/realm", "", Caller::Member, 200),
    ("GET", "/access/users/me", "", Caller::Anonymous, 401),
    ("GET", "/access/users/me", "", Caller::Foreign, 403),
    ("GET", "/access/users/me", "", Caller::Member, 200),
    (
        "GET",
        "/access/groups",
        "?limit=1000",
        Caller::Anonymous,
        401,
    ),
    ("GET", "/access/groups", "?limit=1000", Caller::Foreign, 403),
    ("GET", "/access/groups", "?limit=1000", Caller::Member, 200),
    (
        "GET",
        "/access/groups/{id}/members",
        "",
        Caller::Anonymous,
        401,
    ),
    (
        "GET",
        "/access/groups/{id}/members",
        "",
        Caller::Outsider,
        403,
    ),
    (
        "GET",
        "/access/groups/{id}/members",
        "",
        Caller::Member,
        200,
    ),
];

#[tokio::test]
async fn serves_client_calls() {
    let (state, _dir) = setup_state().await;
    let realm_id = state.get_realm_id();
    let owner = UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: owner,
        realm_id,
    };
    let context = state.get_ctx();
    seed_realm_auth(&context, realm_id, &actor).await;
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(state.get_node_id(), RealmNodeKind::Management);
    let config = config.to_bytes(&actor).unwrap();
    write_fixture(
        &state,
        REALM_CONFIG_KEYSPACE,
        (*realm_id.as_bytes()).into(),
        config.into(),
    )
    .await;
    let group_id = Ulid::generate();
    seed_group_docs(&context, realm_id, &actor, group_id, "reads", owner).await;
    let user = User {
        user_id: owner,
        name: "Ada".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };
    let user = user.to_bytes(&actor).unwrap();
    write_fixture(&state, USER_KEYSPACE, owner.to_bytes().into(), user.into()).await;

    let doc = serde_json::to_value(ApiDoc::openapi()).unwrap();
    for &(method, path, query, caller, expected) in CALLS {
        let documented = &doc["paths"][path][method.to_lowercase()];
        assert!(documented.is_object(), "{method} {path} is not documented");
        let auth = match caller {
            Caller::Anonymous => None,
            Caller::Foreign => Some(foreign_auth()),
            Caller::Outsider => Some(AuthContext::new(
                UserId::local(Ulid::generate(), realm_id),
                realm_id,
            )),
            Caller::Member => Some(AuthContext::new(owner, realm_id)),
        };
        let uri = format!("{}{query}", path.replace("{id}", &group_id.to_string()));
        let request = (method, uri.as_str(), "");
        let status = send_json(rest_api(), state.clone(), auth, request).await;
        assert_eq!(status.as_u16(), expected, "{method} {uri} as {caller:?}");
        assert!(
            documented["responses"][expected.to_string()].is_object(),
            "{method} {path} answers {expected} without documenting it"
        );
    }
}
