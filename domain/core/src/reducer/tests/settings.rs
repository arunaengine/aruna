//! Tests that every node shows the latest of several changes of one setting.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::admin_documents::AdminDocumentTarget;
use crate::reducer::overlay::{
    materialize_group_authorization, overlay_group_state, overlay_realm_config,
};
use crate::request_policy::{PolicyKind, RequestPolicy};
use crate::structs::identity::features::{Feature, FeatureMode};
use crate::structs::identity::group::{Group, GroupAuthorizationDocument};
use crate::structs::identity::realm::{ReplicaQuota, StaticRealmEndpoint};
use crate::structs::placement::compute_config::RealmComputeConfig;
use crate::structs::storage::dataset_location::DatasetLocation;

/// Everything a node stores and shows of a group and of the realm config.
type Shown = (
    Group,
    GroupAuthorizationDocument,
    Option<DatasetLocation>,
    RealmConfigDocument,
);

type EventMaker =
    fn(u8, NodeId, u64, AdminDocumentClock, AdminDocumentOperation) -> AdminDocumentEvent;

fn policies(number: u8) -> Vec<RequestPolicy> {
    vec![RequestPolicy {
        policy_id: Ulid::from_bytes([number; 16]),
        name: format!("policy {number}"),
        kind: PolicyKind::Require,
        when: None,
        expression: "true".to_string(),
        enabled: true,
    }]
}

/// One change of each setting to a value of its own for every `number`.
fn group_changes(number: u8) -> Vec<AdminDocumentOperation> {
    vec![
        AdminDocumentOperation::DisplayNameSet {
            display_name: format!("group {number}"),
        },
        AdminDocumentOperation::GroupPoliciesSet {
            policies: policies(number),
        },
        AdminDocumentOperation::GroupLocationSet {
            location: DatasetLocation::new(&format!("bucket-{number}"), "data").ok(),
        },
    ]
}

fn realm_changes(number: u8) -> Vec<AdminDocumentOperation> {
    let endpoint = StaticRealmEndpoint {
        node_id: node(number).to_string(),
        endpoint_addr: format!("10.0.0.{number}:4433"),
    };
    vec![
        AdminDocumentOperation::ConfigSettingsSet {
            metadata_replication: MetadataReplicationConfig::new(number.into()),
            discovery: RealmDiscoveryConfig::Static {
                endpoints: vec![endpoint],
            },
        },
        AdminDocumentOperation::ConfigDescriptionSet {
            description: format!("realm {number}"),
        },
        AdminDocumentOperation::ConfigQuotaSet {
            quota: QuotaConfig {
                default_quota_bytes: Some(number.into()),
                ..Default::default()
            },
        },
        AdminDocumentOperation::ConfigPoliciesSet {
            policies: policies(number),
        },
        AdminDocumentOperation::ConfigComputeSet {
            compute: RealmComputeConfig {
                witness_delay_ms: number.into(),
                ..Default::default()
            },
        },
        AdminDocumentOperation::ConfigPortalSet {
            features: [(format!("feature-{number}"), true)].into(),
        },
        AdminDocumentOperation::ConfigReplicasSet {
            replicas: ReplicaQuota {
                count: true,
                groups: [(Ulid::from_bytes([number; 16]), false)].into(),
            },
        },
        AdminDocumentOperation::ConfigFeaturesSet {
            features: [(
                Feature::Shares,
                FeatureMode::Scoped {
                    default: true,
                    groups: [(Ulid::from_bytes([number; 16]), false)].into(),
                },
            )]
            .into(),
        },
    ]
}

/// What a node shows that heard of `events` in this order.
fn shown(events: &[AdminDocumentEvent]) -> Shown {
    let (mut group_state, mut config_state) = (group_state(), realm_config_state());
    let mut group = Group {
        group_id: group_id(),
        display_name: "before".to_string(),
        realm_id: realm_id(),
        owner: user_id(),
        roles: Default::default(),
    };
    let mut rights = GroupAuthorizationDocument {
        group_id: group_id(),
        roles: Default::default(),
        policies: Vec::new(),
    };
    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    for event in events {
        if matches!(event.target, AdminDocumentTarget::Group { .. }) {
            group_state.apply(event).unwrap();
            overlay_group_state(&mut group, &group_state);
            materialize_group_authorization(&mut rights, &group_state, event);
        } else {
            config_state.apply(event).unwrap();
            overlay_realm_config(&mut config, &config_state, 0, 0, None);
        }
    }
    (group, rights, group_state.group_location(), config)
}

/// The changes to `number` by node `origin`, whose author had seen `observed`.
fn changes(event_seed: u8, origin: u8, number: u8, seen: &[u8]) -> Vec<AdminDocumentEvent> {
    let (group, realm) = (group_changes(number), realm_changes(number));
    let clock = |count: usize| {
        let mut clock = AdminDocumentClock::default();
        for other in seen {
            clock.advance(node(*other), count as u64);
        }
        clock
    };
    // The place of a setting in its list is its number among the events of the node.
    let made = |ops: Vec<AdminDocumentOperation>, event: EventMaker| {
        let count = ops.len();
        let events = ops.into_iter().enumerate().map(move |(index, op)| {
            let mut event = event(event_seed, node(origin), index as u64 + 1, clock(count), op);
            event.event_id = Ulid::from_parts(event_seed.into(), index as u128);
            event
        });
        events.collect::<Vec<_>>()
    };
    [made(group, group_event), made(realm, realm_config_event)].concat()
}

// Administrators change every setting on three nodes at the same moment. The latest change counts
// on every node, in whatever order the changes arrive.
#[test]
fn latest_setting_counts() {
    let made = [
        changes(5, 1, 1, &[]),
        changes(9, 2, 2, &[]),
        changes(7, 3, 3, &[]),
    ];
    let latest = shown(&made[1]);
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for order in orders {
        let events = order.map(|index| made[index].clone()).concat();
        assert_eq!(shown(&events), latest, "{order:?}");
        // Who saw all three replaces them, also with a clock that is slow.
        let after = changes(2, 4, 4, &[1, 2, 3]);
        let events = [events, after.clone()].concat();
        assert_eq!(shown(&events), shown(&after), "{order:?}");
    }
}
