//! Tests which state events can be made and which are believed.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use base64::Engine;
use ed25519_dalek::{Signer as _, SigningKey};

use super::*;
use crate::admin_documents::{AdminDocumentOperation, AdminRoleDefinition};
use crate::request_policy::{PolicyKind, RequestPolicy};
use crate::structs::identity::auth::Actor;
use crate::structs::identity::group::GroupAuthorizationDocument;
use crate::user::id::UserId;

fn key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

fn realm() -> RealmId {
    RealmId::from_bytes(key(1).verifying_key().to_bytes())
}

fn management() -> NodeCapabilities {
    NodeCapabilities::management_node(key(1)).unwrap()
}

/// A server of the realm, whose own key the realm key vouches for.
fn server() -> NodeCapabilities {
    let issuer = key(2);
    let public =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(issuer.verifying_key().to_bytes());
    let delegation = hex::encode(key(1).sign(public.as_bytes()).to_bytes());
    NodeCapabilities::server_node(issuer, realm(), delegation).unwrap()
}

fn group() -> AdminDocumentTarget {
    AdminDocumentTarget::Group {
        group_id: Ulid::from_parts(5, 5),
    }
}

fn event(target: AdminDocumentTarget, ops: Vec<AdminDocumentOperation>) -> StateEvent {
    let mut state = AdminDocumentState::new(target);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[3; 32]).public(),
        user_id: UserId::nil(realm()),
        realm_id: realm(),
    };
    for (number, op) in ops.into_iter().enumerate() {
        let event_id = Ulid::from_parts(number as u64 + 1, 1);
        state.apply_operation(&actor, op, event_id).unwrap();
    }
    StateEvent {
        event_id: Ulid::from_parts(1, 9),
        realm_id: realm(),
        cut: 1,
        state,
    }
}

fn created() -> Vec<AdminDocumentOperation> {
    let owner = UserId::local(Ulid::from_parts(7, 7), realm());
    let document =
        GroupAuthorizationDocument::default_group_doc(owner, realm(), Ulid::from_parts(5, 5));
    let roles = document.roles.values().map(AdminRoleDefinition::from);
    let roles = roles.map(|role| AdminDocumentOperation::GroupRoleCreated { role });
    std::iter::once(AdminDocumentOperation::GroupCreated {
        realm_id: realm(),
        display_name: "group".to_string(),
        owner,
    })
    .chain(roles)
    .collect()
}

// Only the realm key itself begins a document. A server's key is vouched for by the realm, but a
// server could then found the realm anew.
#[test]
fn realm_key_needed() {
    let state = || event(group(), created());
    let signed = state().sign(&management()).unwrap();
    assert_eq!(verify_state(&signed, realm()), Ok(()));
    assert_eq!(state().sign(&server()), Err(StateEventError::NoRealmKey));
    let lent = Signed::sign(state(), &server()).unwrap();
    assert_eq!(lent.verify(&realm()), Ok(()), "other payloads may use it");
    assert_eq!(
        verify_state(&lent, realm()),
        Err(StateEventError::NoRealmKey)
    );

    let mut changed = signed.clone();
    changed.payload.state.clock = Default::default();
    assert!(verify_state(&changed, realm()).is_err());
    let other = RealmId::from_bytes(key(4).verifying_key().to_bytes());
    assert!(verify_state(&signed, other).is_err());
}

// Two changes of one setting that did not know of each other leave each node its earlier value, so
// the state is not whole before somebody who saw both decides.
#[test]
fn undecided_state_refused() {
    let named = |name: &str| AdminDocumentOperation::DisplayNameSet {
        display_name: name.to_string(),
    };
    let ruled = |name: &str| AdminDocumentOperation::GroupPoliciesSet {
        policies: vec![RequestPolicy {
            policy_id: Ulid::from_parts(3, 3),
            name: name.to_string(),
            kind: PolicyKind::Require,
            when: None,
            expression: "true".to_string(),
            enabled: true,
        }],
    };
    let ops: [&dyn Fn(&str) -> AdminDocumentOperation; 2] = [&named, &ruled];
    for op in ops {
        let mut state = event(group(), created());
        let change = |state: &mut AdminDocumentState, seed: u8, name: &str| {
            let actor = Actor {
                node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
                user_id: UserId::nil(realm()),
                realm_id: realm(),
            };
            let event_id = Ulid::from_parts(9, seed.into());
            state.apply_operation(&actor, op(name), event_id).unwrap()
        };
        let beside = change(&mut state.state.clone(), 21, "one");
        change(&mut state.state, 22, "two");
        state.state.apply(&beside).unwrap();
        let error = state.clone().sign(&management()).unwrap_err();
        assert!(matches!(error, StateEventError::Incomplete(_)), "{error}");
        change(&mut state.state, 23, "decided");
        assert!(state.sign(&management()).is_ok());
    }
}

// A state another node could not turn into the document is refused where it is signed.
#[test]
fn whole_state_needed() {
    let refused = |target, ops| event(target, ops).sign(&management()).unwrap_err();
    let role_id = Ulid::from_parts(8, 8);
    let mut added = created();
    added.push(AdminDocumentOperation::GroupRoleAdded { role_id });
    let config = AdminDocumentTarget::RealmConfig { realm_id: realm() };
    for (target, ops) in [
        (group(), created().split_off(1)),
        (group(), added),
        (config, Vec::new()),
    ] {
        let error = refused(target, ops);
        assert!(matches!(error, StateEventError::Incomplete(_)), "{error}");
    }
    let foreign = RealmId::from_bytes([9; 32]);
    let error = refused(AdminDocumentTarget::Realm { realm_id: foreign }, Vec::new());
    assert_eq!(error, StateEventError::OtherRealm);

    let user_id = UserId::local(Ulid::from_parts(7, 7), realm());
    let name = "x".repeat(irokle::MAX_EVENT_BYTES);
    let name = vec![AdminDocumentOperation::UserNameSet { name }];
    let error = refused(AdminDocumentTarget::User { user_id }, name);
    assert!(matches!(error, StateEventError::TooLarge { .. }), "{error}");
}
