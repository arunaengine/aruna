//! Tests that a new node takes over a realm from signed states, without its earlier events.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::AdminRoleDefinition;
use aruna_core::federation::Signed;
use aruna_core::state_event::StateEvent;
use aruna_core::testing::realm_signer;

use super::packed_events::{exchange, refused};
use super::*;

const NODES: [u8; 2] = [93, 94];

async fn realm_node(seed: u8) -> (DocumentSyncService, StorageHandle) {
    let (_dir, storage) = test_storage();
    let peers = NODES.map(node);
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(seed).await,
        storage.clone(),
        &peers,
        sync_options(),
        realm_signer(42).0,
    )
    .expect("document sync service opens");
    (service, storage)
}

/// The state of a document after `ops` of `actor`, and the event that carries it whole.
fn whole(
    target: AdminDocumentTarget,
    actor: &Actor,
    ops: Vec<AdminDocumentOperation>,
) -> (AdminDocumentState, Signed<StateEvent>) {
    let mut state = AdminDocumentState::new(target);
    for op in ops {
        let applied = state.apply_operation(actor, op, Ulid::generate());
        applied.expect("the operation applies");
    }
    let event = StateEvent {
        event_id: Ulid::generate(),
        realm_id: actor.realm_id,
        cut: 1,
        state: state.clone(),
    };
    let signed = event.sign(&realm_signer(42).1).expect("the state is whole");
    (state, signed)
}

// The topics of a realm begin with whole documents. A new node takes those the realm key signed and
// applies the changes made since, also one that came first.
#[tokio::test]
async fn states_found_node() {
    let (first, _) = realm_node(NODES[0]).await;
    let (second, storage) = realm_node(NODES[1]).await;
    let realm_id = first.realm_id;
    let user_id = UserId::local(Ulid::from_parts(1, 1), realm_id);
    let actor = test_actor(NODES[0], user_id, realm_id);
    let members = NODES.map(|seed| AdminDocumentOperation::ConfigNodeEnsured {
        node_id: node(seed),
        kind: RealmNodeKind::Management,
    });
    let settings = AdminDocumentOperation::ConfigSettingsSet {
        metadata_replication: MetadataReplicationConfig::new(1),
        discovery: RealmDiscoveryConfig::Dynamic {
            methods: Vec::new(),
        },
    };
    let config = AdminDocumentTarget::RealmConfig { realm_id };
    let ops = members.into_iter().chain([settings]).collect();
    let (config_state, config_event) = whole(config, &actor, ops);
    let roles = RealmAuthorizationDocument::default_realm_doc(realm_id).roles;
    let role = roles.values().next().expect("a realm has a role");
    let ops = vec![
        AdminDocumentOperation::RealmRoleCreated {
            role: AdminRoleDefinition::from(role),
        },
        AdminDocumentOperation::RealmAssignmentAdded {
            role_id: role.role_id,
            user_id,
        },
    ];
    let rights = AdminDocumentTarget::Realm { realm_id };
    let (mut rights_state, rights_event) = whole(rights, &actor, ops);
    let added = UserId::local(Ulid::from_parts(2, 2), realm_id);
    let grant = AdminDocumentOperation::RealmAssignmentAdded {
        role_id: role.role_id,
        user_id: added,
    };
    let mut grant = rights_state
        .apply_operation(&actor, grant, Ulid::generate())
        .expect("the grant applies");
    grant.known_clocks = Some(KnownClocks {
        nodes: config_state.node_clock(),
        ..KnownClocks::default()
    });

    let config_target = DocumentTarget::RealmConfig { realm_id };
    let rights_target = DocumentTarget::RealmAuthorization { realm_id };
    let topics = [&config_target, &rights_target]
        .map(|target| target.sync_topic_id(realm_id, &PlacementRef::NIL));
    first
        .ensure_sync_topics(&topics, vec![node(NODES[1])])
        .expect("the topics begin");
    let state =
        |target: &DocumentTarget, state: Signed<StateEvent>| DocumentSyncPublish::AdminState {
            target: target.clone(),
            state: Box::new(state),
            placement: PlacementRef::NIL,
            allow_genesis: false,
        };
    let documents = vec![
        DocumentSyncPublish::AdminOperation {
            target: rights_target.clone(),
            event: Box::new(grant),
            placement: PlacementRef::NIL,
            allow_genesis: false,
            origin_signature: None,
        },
        state(&rights_target, rights_event),
        state(&config_target, config_event),
    ];
    let published = first.publish_documents(documents, Vec::new()).await;
    assert!(
        matches!(published, DocumentNetEvent::DocumentsPublished { .. }),
        "publish failed: {published:?}"
    );

    exchange(&first, &second, &topics, || false);
    let pass = second.reconcile_document_topics(topics).await;
    let pass = pass.expect("the pass runs");
    assert!(pass.failed.is_none(), "{:?}", pass.failed);
    assert!(refused(&storage).await.is_empty());
    let config = stored_realm_config(&storage, realm_id).await;
    assert_eq!(config.nodes.len(), NODES.len());
    let stored = read_storage_value(
        &storage,
        rights_target.storage_keyspace(),
        rights_target.storage_key(),
    );
    let rights = RealmAuthorizationDocument::from_bytes(&stored.await.expect("the roles exist"));
    let rights = rights.expect("the roles decode");
    let assigned = &rights.roles[&role.role_id].assigned_users;
    assert!(assigned.contains(&user_id) && assigned.contains(&added));
    first.shutdown().await;
    second.shutdown().await;
}
