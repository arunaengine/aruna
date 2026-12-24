//! Tests round trips of admin document events and that the signature binds the envelope.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition};
use crate::id::NodeId;
use crate::structs::identity::auth::Permission;
use crate::structs::identity::realm::{
    MetadataReplicationConfig, OidcProviderConfig, QuotaConfig, RealmDiscoveryConfig, RealmId,
    RealmNodeKind,
};
use crate::structs::placement::compute_config::RealmComputeConfig;
use crate::structs::placement::record::{
    AffinityEffect, AffinityRule, BandPool, BindingScope, DocumentClass, HandleRange, LabelMatch,
    NodePlacementEntry, PlacementBinding, PlacementOverride, PlacementScope, PlacementStrategy,
    StrategyBinding,
};
use crate::structured_id::PlacementHandle;
use crate::types::{GroupId, RoleId};
use crate::user::id::UserId;
use std::collections::BTreeMap;
use ulid::Ulid;

fn role_id(seed: u8) -> RoleId {
    Ulid::from_bytes([seed; 16])
}

fn group_id(seed: u8) -> GroupId {
    Ulid::from_bytes([seed; 16])
}

fn user_id(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed; 16]), RealmId::from_bytes([9; 32]))
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn role_definition(role_id: RoleId) -> AdminRoleDefinition {
    AdminRoleDefinition {
        role_id,
        name: "admin".to_string(),
        permissions: BTreeMap::from([("/dataset/**".to_string(), Permission::READ)]),
    }
}

fn request_policy(expression: &str) -> crate::request_policy::RequestPolicy {
    crate::request_policy::RequestPolicy {
        policy_id: Ulid::from_bytes([2; 16]),
        name: "test".to_string(),
        kind: crate::request_policy::PolicyKind::Deny,
        when: None,
        expression: expression.to_string(),
        enabled: true,
    }
}

fn oidc_provider(id: &str) -> OidcProviderConfig {
    OidcProviderConfig {
        id: id.to_string(),
        issuer: format!("https://issuer.example/{id}"),
        audience: "aruna".to_string(),
        discovery_url: format!("https://issuer.example/{id}/.well-known/openid-configuration"),
    }
}

fn postcard_roundtrip<T>(value: T) -> T
where
    T: serde::Serialize + for<'de> serde::Deserialize<'de>,
{
    let bytes = postcard::to_allocvec(&value).expect("value serializes");
    postcard::from_bytes(&bytes).expect("value deserializes")
}

#[test]
fn admin_document_roundtrip() {
    let role_id = role_id(1);
    let assigned_user_id = user_id(2);
    let realm_id = RealmId::from_bytes([9; 32]);
    let operations = vec![
        AdminDocumentOperation::GroupRoleAdded { role_id },
        AdminDocumentOperation::GroupAssignmentAdded {
            role_id,
            user_id: assigned_user_id,
        },
        AdminDocumentOperation::GroupAssignmentRemoved {
            role_id,
            user_id: assigned_user_id,
        },
        AdminDocumentOperation::UserAttributeSet {
            key: "department".to_string(),
            value: "biology".to_string(),
        },
        AdminDocumentOperation::UserAttributeRemoved {
            key: "department".to_string(),
        },
        AdminDocumentOperation::UserNameSet {
            name: "Alice".to_string(),
        },
        AdminDocumentOperation::SubjectIdAdded {
            subject_id: "subject-1".to_string(),
        },
        AdminDocumentOperation::SubjectIdRemoved {
            subject_id: "subject-1".to_string(),
        },
        AdminDocumentOperation::RealmRoleAdded { role_id },
        AdminDocumentOperation::RealmAssignmentAdded {
            role_id,
            user_id: assigned_user_id,
        },
        AdminDocumentOperation::RealmAssignmentRemoved {
            role_id,
            user_id: assigned_user_id,
        },
        AdminDocumentOperation::GroupRoleCreated {
            role: role_definition(role_id),
        },
        AdminDocumentOperation::GroupRoleRemoved { role_id },
        AdminDocumentOperation::RealmRoleCreated {
            role: role_definition(role_id),
        },
        AdminDocumentOperation::ConfigNodeEnsured {
            node_id: node(1),
            kind: RealmNodeKind::Management,
        },
        AdminDocumentOperation::ConfigNodeRemoved {
            node_id: node(1),
            cutoffs: Vec::new(),
        },
        AdminDocumentOperation::OidcProviderUpserted {
            provider: oidc_provider("default"),
        },
        AdminDocumentOperation::OidcProviderRemoved {
            provider_id: "default".to_string(),
        },
        AdminDocumentOperation::ConfigSettingsSet {
            metadata_replication: MetadataReplicationConfig::new(3),
            discovery: RealmDiscoveryConfig::Static {
                endpoints: Vec::new(),
            },
        },
        AdminDocumentOperation::GroupCreated {
            realm_id,
            display_name: "Engineering".to_string(),
            owner: user_id(3),
        },
        AdminDocumentOperation::ConfigDescriptionSet {
            description: "Demo Realm".to_string(),
        },
        AdminDocumentOperation::ConfigQuotaSet {
            quota: QuotaConfig::default(),
        },
        AdminDocumentOperation::ConfigComputeSet {
            compute: RealmComputeConfig::default(),
        },
        AdminDocumentOperation::ConfigPortalSet {
            features: BTreeMap::from([("compute".to_string(), false)]),
        },
        AdminDocumentOperation::ConfigReplicasSet {
            replicas: Default::default(),
        },
        AdminDocumentOperation::ConfigFeaturesSet {
            features: BTreeMap::from([(
                crate::structs::identity::features::Feature::Runs,
                crate::structs::identity::features::FeatureMode::Scoped {
                    default: false,
                    groups: BTreeMap::from([(group_id(4), true)]),
                },
            )]),
        },
        AdminDocumentOperation::NodePlacementSet {
            entry: placement_entry(node(1)),
        },
        AdminDocumentOperation::NodePlacementRemoved { node_id: node(1) },
        AdminDocumentOperation::PlacementStrategyUpserted {
            strategy: placement_strategy(Ulid::from_bytes([4; 16])),
        },
        AdminDocumentOperation::PlacementStrategyRemoved {
            strategy_id: Ulid::from_bytes([4; 16]),
        },
        AdminDocumentOperation::ConfigStrategySet {
            strategy_id: Ulid::from_bytes([4; 16]),
        },
        AdminDocumentOperation::StrategyBindingSet {
            binding: StrategyBinding {
                scope: BindingScope::Class(DocumentClass::MetadataRegistry),
                strategy_id: Ulid::from_bytes([4; 16]),
            },
        },
        AdminDocumentOperation::StrategyBindingRemoved {
            scope: BindingScope::Class(DocumentClass::MetadataRegistry),
        },
        AdminDocumentOperation::PlacementOverrideSet {
            record: placement_override(b"document-subject".to_vec()),
        },
        AdminDocumentOperation::PlacementOverrideRemoved {
            subject: b"document-subject".to_vec(),
        },
        AdminDocumentOperation::PlacementBindingAppended {
            binding: PlacementBinding {
                handle: PlacementHandle::new(7).unwrap(),
                scope: PlacementScope::Realm(realm_id),
                document_class: DocumentClass::MetadataRegistry,
                strategy_id: Ulid::from_bytes([4; 16]),
                allocator_range_id: Some(Ulid::from_bytes([5; 16])),
                allocated_by: Some(node(1)),
                allocated_at_ms: Some(1_700_000_000_000),
            },
        },
        AdminDocumentOperation::HandleRangeGranted {
            range: HandleRange {
                range_id: Ulid::from_bytes([6; 16]),
                owner: node(1),
                start: 1,
                end: 1025,
            },
        },
        AdminDocumentOperation::BandPoolAssigned {
            pool: BandPool {
                pool_id: Ulid::from_bytes([7; 16]),
                parent: None,
                issuer: node(1),
                owner: node(1),
                start: 3,
                end: 1027,
            },
        },
        AdminDocumentOperation::ConfigPoliciesSet {
            policies: vec![request_policy("permission == 'write'")],
        },
        AdminDocumentOperation::ConfigTokenRevoked {
            token_hash: blake3::hash(b"bearer-token").to_string(),
            expires_at: 1_900_000_000,
            token_owner: user_id(8),
        },
        AdminDocumentOperation::GroupPoliciesSet {
            policies: vec![request_policy("anonymous")],
        },
    ];

    for op in operations {
        assert_eq!(postcard_roundtrip(op.clone()), op);
    }
}

#[test]
fn node_name_appended() {
    // Postcard tags variants by position, so stored events keep decoding only if
    // the new variant follows every earlier one.
    let replicas = AdminDocumentOperation::ConfigReplicasSet {
        replicas: Default::default(),
    };
    let named = AdminDocumentOperation::NodeNameSet {
        node_id: node(1),
        display_name: Some("Giessen storage 1".to_string()),
    };
    let replicas_tag = postcard::to_allocvec(&replicas).unwrap()[0];
    assert_eq!(postcard::to_allocvec(&named).unwrap()[0], replicas_tag + 1);
    assert_eq!(postcard_roundtrip(named.clone()), named);
    let placed = AdminDocumentOperation::NodePlaceSet {
        node_id: node(1),
        place: Some(crate::structs::identity::realm::NodePlace {
            name: Some("Giessen".to_string()),
            coordinates: None,
        }),
    };
    assert_eq!(postcard::to_allocvec(&placed).unwrap()[0], replicas_tag + 2);
    assert_eq!(postcard_roundtrip(placed.clone()), placed);
}

fn placement_entry(node_id: NodeId) -> NodePlacementEntry {
    NodePlacementEntry {
        node_id,
        location: "eu-west".to_string(),
        weight: 100,
        full: false,
        draining: false,
        labels: BTreeMap::from([("tier".to_string(), "hot".to_string())]),
    }
}

fn placement_strategy(strategy_id: Ulid) -> PlacementStrategy {
    PlacementStrategy {
        strategy_id,
        name: "default".to_string(),
        replica_count: Some(3),
        distinct_locations: true,
        affinity: vec![AffinityRule {
            matcher: LabelMatch {
                key: "tier".to_string(),
                value: "hot".to_string(),
            },
            effect: AffinityEffect::Multiply { permille: 1500 },
        }],
        shard_count: 64,
    }
}

fn placement_override(subject: Vec<u8>) -> PlacementOverride {
    PlacementOverride {
        subject,
        pinned: vec![node(4)],
        excluded: vec![node(5)],
        strategy_id: Some(Ulid::from_bytes([4; 16])),
    }
}

#[test]
fn admin_targets_roundtrip() {
    let realm_id = RealmId::from_bytes([9; 32]);
    let targets = [
        AdminDocumentTarget::Group {
            group_id: group_id(1),
        },
        AdminDocumentTarget::Realm { realm_id },
        AdminDocumentTarget::User {
            user_id: user_id(2),
        },
        AdminDocumentTarget::RealmConfig { realm_id },
        AdminDocumentTarget::Distribution {
            realm_id,
            set_id: Ulid::from_bytes([5; 16]),
        },
    ];

    for target in targets {
        assert_eq!(postcard_roundtrip(target.clone()), target);
    }
}

#[test]
fn signature_binds_envelope() {
    // The origin's signature covers the placement, actor and origin, so a
    // relay cannot move or rewrite the envelope it republishes.
    use crate::admin_documents::{AdminDocumentClock, AdminDocumentEvent, KnownClocks};
    use crate::structs::identity::auth::Actor;
    use crate::structs::placement::record::PlacementRef;

    let realm_id = RealmId::from_bytes([9; 32]);
    let secret = iroh::SecretKey::from_bytes(&[11; 32]);
    let placement = PlacementRef {
        strategy_id: Ulid::from_bytes([3; 16]),
        shard: 5,
    };
    let event = AdminDocumentEvent {
        event_id: Ulid::from_bytes([4; 16]),
        target: AdminDocumentTarget::Group {
            group_id: group_id(1),
        },
        origin_node_id: secret.public(),
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: None,
        actor: Actor {
            node_id: secret.public(),
            user_id: user_id(2),
            realm_id,
        },
        op: AdminDocumentOperation::GroupCreated {
            realm_id,
            display_name: "Engineering".to_string(),
            owner: user_id(2),
        },
    };
    let bytes = event.signing_bytes(&placement).expect("event signs");
    assert_eq!(bytes, event.signing_bytes(&placement).expect("stable"));
    let signature = secret.sign(&bytes);
    assert!(event.origin_signed(&placement, &signature));

    let mut elsewhere = placement;
    elsewhere.shard += 1;
    assert!(!event.origin_signed(&elsewhere, &signature));

    let mut tampered = event.clone();
    tampered.actor.user_id = user_id(3);
    assert!(!tampered.origin_signed(&placement, &signature));

    let mut later = event.clone();
    later.known_clocks = Some(KnownClocks::default());
    assert!(!later.origin_signed(&placement, &signature));

    let mut foreign = event;
    foreign.origin_node_id = iroh::SecretKey::from_bytes(&[12; 32]).public();
    assert!(!foreign.origin_signed(&placement, &signature));
}

#[test]
fn realm_config_roundtrips() {
    let operation = AdminDocumentOperation::ConfigNodeEnsured {
        node_id: node(3),
        kind: RealmNodeKind::Server,
    };

    assert_eq!(postcard_roundtrip(operation.clone()), operation);
}

#[test]
fn realm_config_roundtrip() {
    let operations = [
        AdminDocumentOperation::OidcProviderUpserted {
            provider: oidc_provider("default"),
        },
        AdminDocumentOperation::OidcProviderRemoved {
            provider_id: "default".to_string(),
        },
    ];

    for operation in operations {
        assert_eq!(postcard_roundtrip(operation.clone()), operation);
    }
}

#[test]
fn realm_settings_roundtrips() {
    let operation = AdminDocumentOperation::ConfigSettingsSet {
        metadata_replication: MetadataReplicationConfig::new(3),
        discovery: RealmDiscoveryConfig::Static {
            endpoints: Vec::new(),
        },
    };

    assert_eq!(postcard_roundtrip(operation.clone()), operation);
}

#[test]
fn group_created_roundtrips() {
    let operation = AdminDocumentOperation::GroupCreated {
        realm_id: RealmId::from_bytes([9; 32]),
        display_name: "Engineering".to_string(),
        owner: user_id(3),
    };

    assert_eq!(postcard_roundtrip(operation.clone()), operation);
}

#[test]
fn realm_description_roundtrips() {
    let operation = AdminDocumentOperation::ConfigDescriptionSet {
        description: "Demo Realm".to_string(),
    };

    assert_eq!(postcard_roundtrip(operation.clone()), operation);
}

// In series 0 a clock names the plain node id, with the bytes and the text of one. Another series of
// the node counts apart, also when it is a lower one, and still belongs to that node.
#[test]
fn series_count_apart() {
    use crate::admin_documents::{AdminDocumentClock, EventOrigin};
    let [node, other] = [1, 2].map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public());
    let plain = EventOrigin::from(node);
    let encoded = postcard::to_allocvec(&plain).unwrap();
    assert_eq!(encoded, postcard::to_allocvec(&node).unwrap());
    assert_eq!(postcard::from_bytes::<EventOrigin>(&encoded), Ok(plain));
    let text = serde_json::to_string(&plain).unwrap();
    assert_eq!(text, serde_json::to_string(&node).unwrap());
    assert_eq!(serde_json::from_str::<EventOrigin>(&text).unwrap(), plain);

    let mut clock = AdminDocumentClock::default().with_observed(node, 3);
    assert_eq!(clock.next_number(&node, 0), Some(4));
    for series in [u32::MAX, 5] {
        let first = clock.next_number(&node, series).unwrap();
        assert_eq!(first, (u64::from(series) << 32) | 1);
        clock.advance(node, first);
        assert_eq!(clock.next_number(&node, series), Some(first + 1));
        assert_eq!(clock.sequence_for(node), 3);
        let origin = EventOrigin::new(&node, first);
        assert!(origin != plain && origin.belongs_to(&node) && !origin.belongs_to(&other));
    }

    // A full series ends; the number does not run into the next one.
    clock.advance(node, (5 << 32) | u64::from(u32::MAX));
    assert_eq!(clock.next_number(&node, 5), None);
    clock.advance(node, u64::MAX);
    assert_eq!(clock.next_number(&node, u32::MAX), None);
}
