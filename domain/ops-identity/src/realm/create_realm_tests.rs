//! Tests realm creation: placement values, admin state, strategies and the outbox drain.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::keys::generate_signing_key;

use aruna_core::admin_documents::{
    AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::keyspaces::{DOCUMENT_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{
    OidcProviderConfig, RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::structs::placement::record::{
    BindingScope, DEFAULT_NODE_WEIGHT, DocumentClass, NodePlacementEntry,
};
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage;
use ed25519_dalek::SigningKey;
use ulid::Ulid;

use crate::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_runner::driver::{DriverContext, drive};

fn actor(realm_id: RealmId, node_seed: u8, user_seed: u8) -> Actor {
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[node_seed; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([user_seed; 16]), realm_id),
        realm_id,
    }
}

fn config(actor: Actor) -> CreateRealmConfig {
    CreateRealmConfig {
        actor,
        realm_description: "A realm description".to_string(),
        oidc_providers: Vec::new(),
        node_location: None,
        node_weight: None,
        node_labels: Default::default(),
    }
}

#[test]
fn placement_clamps_values() {
    let realm_id = RealmId::from_bytes([31; 32]);
    let actor = actor(realm_id, 1, 2);

    let mut clamped = config(actor.clone());
    clamped.node_weight = Some(50_000);
    clamped.node_location = Some("  eu-west  ".to_string());
    let entry = CreateRealmOperation::new(clamped)
        .creating_node_placement()
        .unwrap();
    assert_eq!(
        entry.weight,
        aruna_core::structs::placement::record::MAX_NODE_WEIGHT
    );
    assert_eq!(entry.location, "eu-west");

    let mut too_long = config(actor);
    too_long.node_location = Some("x".repeat(65));
    assert_eq!(
        CreateRealmOperation::new(too_long).creating_node_placement(),
        Err(super::CreateRealmError::LongNodeLocation)
    );
}

fn oidc_provider(id: &str) -> OidcProviderConfig {
    OidcProviderConfig {
        id: id.to_string(),
        issuer: format!("https://issuer.example/{id}"),
        audience: format!("audience-{id}"),
        discovery_url: format!("https://issuer.example/{id}/.well-known/openid-configuration"),
    }
}

fn write_values<'a>(writes: &'a [(KeySpace, Key, Value)], keyspace: &str) -> Vec<&'a Value> {
    writes
        .iter()
        .filter(|(candidate, _, _)| *candidate == keyspace)
        .map(|(_, _, value)| value)
        .collect()
}

#[test]
fn seeds_admin_state() {
    let realm_id = RealmId::from_bytes([2; 32]);
    let actor = actor(realm_id, 3, 4);
    let auth_doc = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let realm_admin_role = auth_doc
        .roles
        .values()
        .find(|role| role.name == "realm_admin")
        .unwrap()
        .clone();
    let alpha_provider = oidc_provider("alpha");
    let beta_provider = oidc_provider("beta");
    let mut realm_config = config(actor.clone());
    realm_config.oidc_providers = vec![beta_provider.clone(), alpha_provider.clone()];
    let mut operation = CreateRealmOperation::new(realm_config);
    operation.auth_doc = Some(auth_doc);

    let writes = &operation.config_writes().unwrap();

    let config_doc = RealmConfigDocument::from_bytes(
        write_values(writes, REALM_CONFIG_KEYSPACE)
            .first()
            .unwrap()
            .as_ref(),
    )
    .unwrap();
    assert!(config_doc.has_node(actor.node_id));
    assert_eq!(config_doc.description, "A realm description");

    let states = write_values(writes, DOCUMENT_STATE_KEYSPACE)
        .into_iter()
        .map(|value| postcard::from_bytes::<AdminDocumentState>(value.as_ref()).unwrap())
        .collect::<Vec<_>>();
    let realm_target = AdminDocumentTarget::Realm { realm_id };
    let config_target = AdminDocumentTarget::RealmConfig { realm_id };
    let realm_state = states
        .iter()
        .find(|state| state.target == realm_target)
        .unwrap();
    let config_state = states
        .iter()
        .find(|state| state.target == config_target)
        .unwrap();
    assert!(
        realm_state
            .materialized_realm_roles()
            .contains(&realm_admin_role.role_id)
    );
    assert!(realm_state.materialized_realm_assignments().is_empty());
    assert_eq!(
        config_state.materialized_config_nodes()[&actor.node_id],
        RealmNodeKind::Management
    );
    let materialized_providers = config_state.materialized_oidc_providers();
    assert_eq!(materialized_providers.len(), 2);
    assert_eq!(materialized_providers.get("alpha"), Some(&alpha_provider));
    assert_eq!(materialized_providers.get("beta"), Some(&beta_provider));
    assert_eq!(
        config_state.materialized_metadata_replication(),
        Some(config_doc.metadata_replication.clone())
    );
    assert_eq!(
        config_state.materialized_realm_discovery(),
        Some(config_doc.discovery.clone())
    );
    assert_eq!(
        config_state.materialized_realm_description().as_deref(),
        Some(config_doc.description.as_str())
    );

    let seeded_strategies = config_doc.strategies.clone();
    let default_strategy_id = config_doc.default_strategy_id.unwrap();
    let family_strategy_id = config_doc.family_strategy_id;
    let seeded_bindings = config_doc.strategy_bindings.clone();
    let seeded_placements = config_doc.placement_bindings.clone();
    assert_eq!(seeded_strategies.len(), 3);
    assert_eq!(seeded_strategies[0].name, "default");
    assert_eq!(seeded_strategies[0].replica_count, Some(3));
    assert_eq!(seeded_strategies[1].name, "everywhere");
    assert_eq!(seeded_strategies[1].replica_count, None);
    assert_eq!(seeded_strategies[2].name, "job-family");
    assert_eq!(
        config_doc.default_strategy_id,
        Some(seeded_strategies[0].strategy_id)
    );
    assert_eq!(family_strategy_id, seeded_strategies[2].strategy_id);
    assert_eq!(seeded_bindings.len(), 6);
    assert_eq!(seeded_placements.len(), 2);
    assert_eq!(
        config_state.materialized_default_strategy(),
        Some(default_strategy_id)
    );
    assert_eq!(config_state.materialized_strategies().len(), 3);
    assert_eq!(
        config_state.materialized_family_strategy(),
        Some(family_strategy_id)
    );
    assert_eq!(config_state.materialized_strategy_bindings().len(), 6);
    assert_eq!(config_state.materialized_placement_bindings().len(), 2);

    let outbox_records = write_values(writes, SYNC_OUTBOX_KEYSPACE)
        .into_iter()
        .map(|value| postcard::from_bytes::<DocumentOutboxRecord>(value.as_ref()).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(outbox_records.len(), 27);
    assert!(outbox_records.iter().any(|record| {
        record.target == DocumentTarget::RealmAuthorization { realm_id }
            && matches!(
                &record.event,
                DocumentOutboxEvent::AdminOperation { event, .. }
                    if event.target == realm_target
                        && matches!(
                            &event.op,
                            AdminDocumentOperation::RealmRoleCreated { role }
                                if role == &AdminRoleDefinition::from(&realm_admin_role)
                        )
            )
    }));
    let config_events = outbox_records
        .iter()
        .filter_map(|record| {
            if record.target != (DocumentTarget::RealmConfig { realm_id }) {
                return None;
            }

            let DocumentOutboxEvent::AdminOperation { event, .. } = &record.event else {
                return None;
            };

            if event.target != config_target {
                return None;
            }

            Some((event.origin_seq, event.op.clone()))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        config_events,
        vec![
            (
                1,
                AdminDocumentOperation::ConfigNodeEnsured {
                    node_id: actor.node_id,
                    kind: RealmNodeKind::Management,
                },
            ),
            (
                2,
                AdminDocumentOperation::BandPoolAssigned {
                    pool: config_doc.band_pools[0],
                },
            ),
            (
                3,
                AdminDocumentOperation::HandleRangeGranted {
                    range: config_doc.placement_handle_ranges[0],
                },
            ),
            (
                4,
                AdminDocumentOperation::OidcProviderUpserted {
                    provider: alpha_provider,
                },
            ),
            (
                5,
                AdminDocumentOperation::OidcProviderUpserted {
                    provider: beta_provider,
                },
            ),
            (
                6,
                AdminDocumentOperation::ConfigSettingsSet {
                    metadata_replication: config_doc.metadata_replication,
                    discovery: config_doc.discovery,
                },
            ),
            (
                7,
                AdminDocumentOperation::ConfigDescriptionSet {
                    description: config_doc.description,
                },
            ),
            (
                8,
                AdminDocumentOperation::PlacementStrategyUpserted {
                    strategy: seeded_strategies[0].clone(),
                },
            ),
            (
                9,
                AdminDocumentOperation::PlacementStrategyUpserted {
                    strategy: seeded_strategies[1].clone(),
                },
            ),
            (
                10,
                AdminDocumentOperation::PlacementStrategyUpserted {
                    strategy: seeded_strategies[2].clone(),
                },
            ),
            (
                11,
                AdminDocumentOperation::PlacementBindingAppended {
                    binding: seeded_placements[0].clone(),
                },
            ),
            (
                12,
                AdminDocumentOperation::PlacementBindingAppended {
                    binding: seeded_placements[1].clone(),
                },
            ),
            (
                13,
                AdminDocumentOperation::ConfigStrategySet {
                    strategy_id: default_strategy_id,
                },
            ),
            (
                14,
                AdminDocumentOperation::JobFamilySet {
                    strategy_id: family_strategy_id,
                },
            ),
            (
                15,
                AdminDocumentOperation::StrategyBindingSet {
                    binding: seeded_bindings[0].clone(),
                },
            ),
            (
                16,
                AdminDocumentOperation::StrategyBindingSet {
                    binding: seeded_bindings[1].clone(),
                },
            ),
            (
                17,
                AdminDocumentOperation::StrategyBindingSet {
                    binding: seeded_bindings[2].clone(),
                },
            ),
            (
                18,
                AdminDocumentOperation::StrategyBindingSet {
                    binding: seeded_bindings[3].clone(),
                },
            ),
            (
                19,
                AdminDocumentOperation::StrategyBindingSet {
                    binding: seeded_bindings[4].clone(),
                },
            ),
            (
                20,
                AdminDocumentOperation::StrategyBindingSet {
                    binding: seeded_bindings[5].clone(),
                },
            ),
            (
                21,
                AdminDocumentOperation::NodePlacementSet {
                    entry: NodePlacementEntry {
                        node_id: actor.node_id,
                        location: String::new(),
                        weight: DEFAULT_NODE_WEIGHT,
                        full: false,
                        draining: false,
                        labels: std::collections::BTreeMap::new(),
                    },
                },
            ),
            (
                22,
                AdminDocumentOperation::CandidateMapPublished {
                    map: config_doc.candidate_maps[0].clone(),
                },
            ),
            (
                23,
                AdminDocumentOperation::ConfigActivationsInitialized {
                    strategy_id: seeded_strategies[0].strategy_id,
                    candidate_map_epoch: 1,
                },
            ),
            (
                24,
                AdminDocumentOperation::ConfigActivationsInitialized {
                    strategy_id: seeded_strategies[1].strategy_id,
                    candidate_map_epoch: 1,
                },
            ),
            (
                25,
                AdminDocumentOperation::ConfigActivationsInitialized {
                    strategy_id: seeded_strategies[2].strategy_id,
                    candidate_map_epoch: 1,
                },
            ),
            (
                26,
                AdminDocumentOperation::MergeCoordinatorSet {
                    node_id: actor.node_id,
                },
            ),
        ]
    );
    assert_eq!(
        config_state.materialized_merge_coordinator(),
        Some(actor.node_id)
    );
}

// The creator's own view is activated at realm creation, through the
// reducer: a literal activation could never advance with a transition.
#[test]
fn seeds_activated_map() {
    let realm_id = RealmId::from_bytes([27; 32]);
    let actor = actor(realm_id, 3, 4);
    let mut operation = CreateRealmOperation::new(config(actor.clone()));
    operation.auth_doc = Some(RealmAuthorizationDocument::default_realm_doc(realm_id));

    let writes = &operation.config_writes().unwrap();
    let config_doc = RealmConfigDocument::from_bytes(
        write_values(writes, REALM_CONFIG_KEYSPACE)
            .first()
            .unwrap()
            .as_ref(),
    )
    .unwrap();
    let config_state = write_values(writes, DOCUMENT_STATE_KEYSPACE)
        .into_iter()
        .map(|value| postcard::from_bytes::<AdminDocumentState>(value.as_ref()).unwrap())
        .find(|state| state.target == (AdminDocumentTarget::RealmConfig { realm_id }))
        .expect("the config reducer state is seeded");

    let map = config_doc.candidate_map(1).expect("epoch one is published");
    assert_eq!(map.nodes.len(), 1);
    assert_eq!(map.nodes[0].node_id, actor.node_id);
    for strategy in &config_doc.strategies {
        assert_eq!(
            config_state
                .materialized_activation_epochs()
                .get(&strategy.strategy_id),
            Some(&1)
        );
        let activation = config_doc
            .activation(&strategy.strategy_id, 0)
            .expect("bucket zero is activated");
        assert_eq!(activation.candidate_map_epoch, 1);
        assert_eq!(activation.activation_epoch, 1);
    }
}

#[test]
fn seeds_default_strategies() {
    let realm_id = RealmId::from_bytes([21; 32]);
    let actor = actor(realm_id, 3, 4);
    let mut operation = CreateRealmOperation::new(config(actor.clone()));
    operation.auth_doc = Some(RealmAuthorizationDocument::default_realm_doc(realm_id));

    let writes = &operation.config_writes().unwrap();
    let config_doc = RealmConfigDocument::from_bytes(
        write_values(writes, REALM_CONFIG_KEYSPACE)
            .first()
            .unwrap()
            .as_ref(),
    )
    .unwrap();

    let default = config_doc
        .strategies
        .iter()
        .find(|strategy| strategy.name == "default")
        .unwrap();
    let everywhere = config_doc
        .strategies
        .iter()
        .find(|strategy| strategy.name == "everywhere")
        .unwrap();
    assert_eq!(config_doc.default_strategy_id, Some(default.strategy_id));
    assert_eq!(default.replica_count, Some(3));
    assert!(!default.distinct_locations);
    assert_eq!(everywhere.replica_count, None);

    let bound_scopes = config_doc
        .strategy_bindings
        .iter()
        .filter(|binding| binding.strategy_id == everywhere.strategy_id)
        .map(|binding| binding.scope.clone())
        .collect::<Vec<_>>();
    assert_eq!(config_doc.strategy_bindings.len(), 6);
    assert!(bound_scopes.contains(&BindingScope::Class(DocumentClass::MetadataRegistry)));
    assert!(bound_scopes.contains(&BindingScope::Class(DocumentClass::Admin)));
    // Group (which covers group authorization documents) and user documents
    // must reach every node: the permission check reads them locally.
    assert!(bound_scopes.contains(&BindingScope::Class(DocumentClass::Group)));
    assert!(bound_scopes.contains(&BindingScope::Class(DocumentClass::User)));
    // Policy documents bind to the replica-capped default, never everywhere:
    // non-holders must exist for resolution by id to mean anything.
    assert!(!bound_scopes.contains(&BindingScope::Class(DocumentClass::PlacementPolicy)));
    let policy_binding = config_doc
        .strategy_bindings
        .iter()
        .find(|binding| binding.scope == BindingScope::Class(DocumentClass::PlacementPolicy))
        .expect("policy class is bound");
    assert_eq!(policy_binding.strategy_id, default.strategy_id);
    let vault_binding = config_doc
        .strategy_bindings
        .iter()
        .find(|binding| binding.scope == BindingScope::Class(DocumentClass::UserVault))
        .expect("vault class is bound");
    assert_eq!(vault_binding.strategy_id, default.strategy_id);
}

#[test]
fn schedules_outbox_drain() {
    // One write holds every row; the created documents come out with the drain wake.
    let realm_id = RealmId::from_bytes([5; 32]);
    let mut operation = CreateRealmOperation::new(config(actor(realm_id, 6, 7)));
    assert_eq!(operation.transaction(), TransactionMode::Write);
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    let Ok(Next::Then { output, calls }) = operation.next(IoResult::Done) else {
        panic!("expected the realm documents with the drain wake");
    };
    assert_eq!(output.0.description, "A realm description");
    assert_eq!(output.1.realm_id, realm_id);
    assert!(matches!(calls.as_slice(), [IoCall::Effect(_)]));
}

#[tokio::test]
pub async fn test_realm_creation() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let net_handle = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage_handle.clone(),
    )
    .await
    .unwrap();
    let task_handle = TaskHandle::new();

    let context = DriverContext {
        storage_handle,
        blob_handle: None,
        net_handle: Some(net_handle.clone()),
        graph_handle: None,
        task_handle: Some(task_handle),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };

    let realm_signing_key: SigningKey = generate_signing_key();
    let pubkey = realm_signing_key.verifying_key().to_bytes();
    let realm_id = RealmId::from_bytes(pubkey);
    let node_id = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let realm_admin = UserId::local(Ulid::generate(), realm_id);

    let realm_config = CreateRealmConfig {
        actor: Actor {
            node_id,
            user_id: realm_admin,
            realm_id,
        },
        realm_description: "A realm description".to_string(),
        oidc_providers: Vec::new(),
        node_location: None,
        node_weight: None,
        node_labels: Default::default(),
    };
    let realm_operation = CreateRealmOperation::new(realm_config.clone());
    let result = drive(realm_operation, &context).await.unwrap();
    assert_eq!(result.0.description, realm_config.realm_description);
    assert_eq!(result.0.realm_id, realm_config.actor.realm_id);
    assert!(
        result
            .1
            .roles
            .iter()
            .any(|(_id, role)| { role.name == "realm_admin" && role.assigned_users.is_empty() })
    );
    assert!(result.1.operation_restrictions.is_empty());

    net_handle.shutdown().await;
}
