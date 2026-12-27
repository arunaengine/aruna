//! Tests placement entry, strategy, binding and override materialization and its limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

pub(super) fn placement_entry(node_id: NodeId, weight: u32) -> NodePlacementEntry {
    NodePlacementEntry {
        node_id,
        location: "eu-west".to_string(),
        weight,
        full: false,
        draining: false,
        labels: BTreeMap::new(),
    }
}

pub(super) fn placement_strategy(
    strategy_id: Ulid,
    replica_count: Option<u32>,
) -> PlacementStrategy {
    PlacementStrategy {
        strategy_id,
        name: "default".to_string(),
        replica_count,
        distinct_locations: false,
        affinity: vec![AffinityRule {
            matcher: LabelMatch {
                key: "tier".to_string(),
                value: "hot".to_string(),
            },
            effect: AffinityEffect::Filter,
        }],
        shard_count: 64,
    }
}

pub(super) fn set_placement_entry(
    event_seed: u8,
    origin_seed: u8,
    entry: NodePlacementEntry,
) -> AdminDocumentEvent {
    realm_config_event(
        event_seed,
        node(origin_seed),
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::NodePlacementSet { entry },
    )
}

pub(super) fn upsert_placement_strategy(
    state: &mut AdminDocumentState,
    event_seed: u8,
    origin_seed: u8,
    strategy_id: Ulid,
) {
    state
        .apply(&realm_config_event(
            event_seed,
            node(origin_seed),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::PlacementStrategyUpserted {
                strategy: placement_strategy(strategy_id, Some(3)),
            },
        ))
        .unwrap();
}

#[test]
pub(super) fn admin_document_trip() {
    let node_id = node(6);
    let strategy_id = Ulid::from_bytes([4; 16]);

    let node_path = placement_node_path(&node_id);
    assert_eq!(node_path, format!("realm_config.placement.nodes.{node_id}"));
    assert_eq!(parse_placement_node(&node_path), Some(node_id));

    let strategy_path = placement_strategy_path(&strategy_id);
    assert_eq!(
        strategy_path,
        format!("realm_config.placement.strategies.{strategy_id}")
    );
    assert_eq!(parse_placement_strategy(&strategy_path), Some(strategy_id));

    assert_eq!(
        CONFIG_STRATEGY_PATH,
        "realm_config.placement.default_strategy"
    );
    assert_eq!(
        parse_placement_node("realm_config.placement.nodes.invalid"),
        None
    );
}

#[test]
pub(super) fn binding_scope_paths() {
    let group_id = group_id();
    let cases = [
        (BindingScope::Realm, "realm".to_string()),
        (BindingScope::Group(group_id), format!("group:{group_id}")),
        (
            BindingScope::Class(DocumentClass::Admin),
            "class:admin".to_string(),
        ),
        (
            BindingScope::Class(DocumentClass::Group),
            "class:group".to_string(),
        ),
        (
            BindingScope::Class(DocumentClass::User),
            "class:user".to_string(),
        ),
        (
            BindingScope::Class(DocumentClass::Metadata),
            "class:metadata".to_string(),
        ),
        (
            BindingScope::Class(DocumentClass::MetadataRegistry),
            "class:metadata_registry".to_string(),
        ),
        (
            BindingScope::Class(DocumentClass::JobControl),
            "class:job_control".to_string(),
        ),
        (
            BindingScope::MetadataPathPrefix(" /datasets/important/ ".to_string()),
            "metadata_path_prefix:datasets/important".to_string(),
        ),
    ];

    for (scope, expected_key) in cases {
        assert_eq!(binding_scope_key(&scope), expected_key);

        let path = strategy_binding_path(&scope);
        assert_eq!(
            path,
            format!("realm_config.placement.bindings.{expected_key}")
        );
        assert_eq!(parse_strategy_scope(&path), Some(expected_key.as_str()));
    }
}

#[test]
fn realm_config_deterministically() {
    let owned_node = node(11);
    let unowned_node = node(12);
    let owned_entry = placement_entry(owned_node, 250);
    let unowned_entry = placement_entry(unowned_node, 100);
    let owned_strategy = placement_strategy(Ulid::from_bytes([4; 16]), Some(3));
    let unowned_strategy = placement_strategy(Ulid::from_bytes([5; 16]), None);
    let owned_binding = StrategyBinding {
        scope: BindingScope::Class(DocumentClass::MetadataRegistry),
        strategy_id: owned_strategy.strategy_id,
    };
    let unowned_binding = StrategyBinding {
        scope: BindingScope::Realm,
        strategy_id: unowned_strategy.strategy_id,
    };
    let owned_override = PlacementOverride {
        subject: b"owned".to_vec(),
        pinned: vec![owned_node],
        excluded: Vec::new(),
        strategy_id: Some(owned_strategy.strategy_id),
    };
    let unowned_override = PlacementOverride {
        subject: b"unowned".to_vec(),
        pinned: vec![unowned_node],
        excluded: Vec::new(),
        strategy_id: Some(unowned_strategy.strategy_id),
    };

    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    config.placement_map = vec![unowned_entry.clone(), placement_entry(owned_node, 1)];
    config.strategies = vec![
        unowned_strategy.clone(),
        placement_strategy(owned_strategy.strategy_id, Some(1)),
    ];
    config.default_strategy_id = Some(unowned_strategy.strategy_id);
    config.strategy_bindings = vec![
        unowned_binding.clone(),
        StrategyBinding {
            scope: owned_binding.scope.clone(),
            strategy_id: unowned_strategy.strategy_id,
        },
    ];
    config.placement_overrides = vec![
        unowned_override.clone(),
        PlacementOverride {
            subject: owned_override.subject.clone(),
            pinned: Vec::new(),
            excluded: vec![owned_node],
            strategy_id: None,
        },
    ];

    let untouched = config.clone();
    overlay_placement(&mut config, &realm_config_state(), 0);
    assert_eq!(config, untouched);

    let mut state = realm_config_state();
    let actor = actor(node(1));
    for op in [
        AdminDocumentOperation::NodePlacementSet {
            entry: owned_entry.clone(),
        },
        AdminDocumentOperation::PlacementStrategyUpserted {
            strategy: owned_strategy.clone(),
        },
        AdminDocumentOperation::ConfigStrategySet {
            strategy_id: owned_strategy.strategy_id,
        },
        AdminDocumentOperation::StrategyBindingSet {
            binding: owned_binding.clone(),
        },
        AdminDocumentOperation::PlacementOverrideSet {
            record: owned_override.clone(),
        },
    ] {
        state
            .apply_operation(&actor, op, ulid::Ulid::generate())
            .unwrap();
    }

    overlay_placement(&mut config, &state, 0);
    assert_eq!(config.placement_map, vec![unowned_entry, owned_entry]);
    assert_eq!(
        config.strategies,
        vec![unowned_strategy.clone(), owned_strategy.clone()]
    );
    assert_eq!(config.default_strategy_id, Some(owned_strategy.strategy_id));
    assert_eq!(
        config.strategy_bindings,
        vec![unowned_binding, owned_binding]
    );
    assert_eq!(
        config.placement_overrides,
        vec![unowned_override, owned_override]
    );

    let materialized = config.clone();
    overlay_placement(&mut config, &state, 0);
    assert_eq!(config, materialized);
}

#[test]
fn realm_config_strategy() {
    let missing_strategy_id = Ulid::from_bytes([8; 16]);
    let pinned = node(11);
    let excluded = node(12);
    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    config.default_strategy_id = Some(missing_strategy_id);
    config.strategy_bindings = vec![StrategyBinding {
        scope: BindingScope::Realm,
        strategy_id: missing_strategy_id,
    }];
    config.placement_overrides = vec![PlacementOverride {
        subject: b"document-subject".to_vec(),
        pinned: vec![pinned],
        excluded: vec![excluded],
        strategy_id: Some(missing_strategy_id),
    }];

    overlay_placement(&mut config, &realm_config_state(), 0);

    assert_eq!(config.default_strategy_id, None);
    assert!(config.strategy_bindings.is_empty());
    assert_eq!(config.placement_overrides.len(), 1);
    assert_eq!(config.placement_overrides[0].strategy_id, None);
    assert_eq!(config.placement_overrides[0].pinned, vec![pinned]);
    assert_eq!(config.placement_overrides[0].excluded, vec![excluded]);
}

#[test]
fn realm_config_materializes() {
    let mut state = realm_config_state();
    let config_node = node(11);
    let entry = placement_entry(config_node, 250);

    state
        .apply(&set_placement_entry(1, 1, entry.clone()))
        .unwrap();

    assert_eq!(
        state.materialized_placement_map(),
        BTreeMap::from([(config_node, entry)])
    );
    assert!(state.conflicts.is_empty());
}

#[test]
fn realm_disjoint_deterministically() {
    let first_node = node(11);
    let second_node = node(12);
    let first = placement_entry(first_node, 100);
    let second = placement_entry(second_node, 200);
    let first_event = set_placement_entry(1, 1, first.clone());
    let second_event = set_placement_entry(2, 2, second.clone());

    let mut left = realm_config_state();
    left.apply(&first_event).unwrap();
    left.apply(&second_event).unwrap();

    let mut right = realm_config_state();
    right.apply(&second_event).unwrap();
    right.apply(&first_event).unwrap();

    assert_eq!(left.user_subject_ids, right.user_subject_ids);
    assert_eq!(
        left.materialized_placement_map(),
        BTreeMap::from([(first_node, first), (second_node, second)])
    );
    assert!(left.conflicts.is_empty());
}

#[test]
fn concurrent_realm_closed() {
    let mut state = realm_config_state();
    let config_node = node(11);

    state
        .apply(&set_placement_entry(
            1,
            1,
            placement_entry(config_node, 100),
        ))
        .unwrap();
    state
        .apply(&set_placement_entry(
            2,
            2,
            placement_entry(config_node, 250),
        ))
        .unwrap();

    assert!(
        !state
            .materialized_placement_map()
            .contains_key(&config_node)
    );
    let conflict = state
        .conflicts
        .get(&placement_node_path(&config_node))
        .expect("conflict is recorded");
    assert_eq!(conflict.values.len(), 2);
}

#[test]
fn equal_concurrent_frontier() {
    let config_node = node(11);
    let origin_a = node(1);
    let origin_b = node(2);
    let first_a = realm_config_event(
        1,
        origin_a,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::NodePlacementSet {
            entry: placement_entry(config_node, 100),
        },
    );
    let first_b = realm_config_event(
        2,
        origin_b,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::NodePlacementSet {
            entry: placement_entry(config_node, 100),
        },
    );
    let second_a = realm_config_event(
        3,
        origin_a,
        2,
        AdminDocumentClock::default().with_observed(origin_a, 1),
        AdminDocumentOperation::NodePlacementSet {
            entry: placement_entry(config_node, 250),
        },
    );
    let events = [first_a, first_b, second_a];
    let mut states = Vec::new();
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut state = realm_config_state();
        for index in order {
            state.apply(&events[index]).unwrap();
        }
        states.push(state);
    }

    for state in &states[1..] {
        assert_eq!(state, &states[0]);
    }
    let state = &states[0];
    assert!(
        !state
            .materialized_placement_map()
            .contains_key(&config_node)
    );
    let conflict = state
        .conflicts
        .get(&placement_node_path(&config_node))
        .expect("causally concurrent values conflict");
    assert_eq!(
        conflict
            .values
            .iter()
            .map(|candidate| candidate.dot)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([events[1].dot(), events[2].dot()])
    );
}

#[test]
fn observed_realm_entry() {
    let mut state = realm_config_state();
    let config_node = node(11);
    let set_origin = node(1);
    let set = realm_config_event(
        1,
        set_origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::NodePlacementSet {
            entry: placement_entry(config_node, 100),
        },
    );
    let removal = realm_config_event(
        2,
        node(2),
        1,
        AdminDocumentClock::default().with_observed(set_origin, 1),
        AdminDocumentOperation::NodePlacementRemoved {
            node_id: config_node,
        },
    );

    state.apply(&set).unwrap();
    state.apply(&removal).unwrap();

    assert!(state.materialized_placement_map().is_empty());
    assert!(state.conflicts.is_empty());
}

#[test]
fn rejects_derived_labels() {
    // Both the kind label and any storage class are stamped by the node.
    for key in [
        KIND_LABEL_KEY.to_string(),
        format!("{CLASS_LABEL_PREFIX}cold"),
    ] {
        let mut state = realm_config_state();
        let before = state.clone();
        let mut entry = placement_entry(node(11), 100);
        entry.labels.insert(key.clone(), "Server".to_string());

        assert_eq!(
            state.apply(&set_placement_entry(1, 1, entry)),
            Err(AdminDocumentError::ReservedPlacementLabel(key))
        );
        assert_eq!(state, before);
    }
}

#[test]
fn realm_placement_materializes() {
    let mut state = realm_config_state();
    let strategy_id = Ulid::from_bytes([4; 16]);
    let strategy = placement_strategy(strategy_id, Some(3));

    state
        .apply(&realm_config_event(
            1,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::PlacementStrategyUpserted {
                strategy: strategy.clone(),
            },
        ))
        .unwrap();

    assert_eq!(
        state.materialized_strategies(),
        BTreeMap::from([(strategy_id, strategy)])
    );
    assert!(state.conflicts.is_empty());
}

#[test]
fn strategy_shards_immutable() {
    let mut state = realm_config_state();
    let origin = node(1);
    let strategy_id = Ulid::from_bytes([4; 16]);
    let initial = placement_strategy(strategy_id, Some(3));
    let mut renamed = initial.clone();
    renamed.name = "renamed".to_string();

    assert_eq!(
        state.apply(&realm_config_event(
            1,
            origin,
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::PlacementStrategyUpserted { strategy: initial },
        )),
        Ok(AdminApplyStatus::Applied)
    );
    assert_eq!(
        state.apply(&realm_config_event(
            2,
            origin,
            2,
            AdminDocumentClock::default().with_observed(origin, 1),
            AdminDocumentOperation::PlacementStrategyUpserted {
                strategy: renamed.clone(),
            },
        )),
        Ok(AdminApplyStatus::Applied)
    );

    let before = state.clone();
    let mut changed = renamed;
    changed.shard_count *= 2;
    assert_eq!(
        state.apply(&realm_config_event(
            3,
            origin,
            3,
            AdminDocumentClock::default().with_observed(origin, 2),
            AdminDocumentOperation::PlacementStrategyUpserted { strategy: changed },
        )),
        Err(AdminDocumentError::ShardCountChanged)
    );
    assert_eq!(state, before);
}

#[test]
fn realm_config_count() {
    let mut state = realm_config_state();
    let before = state.clone();

    assert_eq!(
        state.apply(&realm_config_event(
            1,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::PlacementStrategyUpserted {
                strategy: placement_strategy(Ulid::from_bytes([4; 16]), Some(0)),
            },
        )),
        Err(AdminDocumentError::ZeroReplicaCount)
    );
    assert_eq!(state, before);
}

#[test]
fn realm_placement_count() {
    let mut state = realm_config_state();
    let strategy_id = Ulid::from_bytes([4; 16]);
    let mut strategy = placement_strategy(strategy_id, Some(3));
    strategy.shard_count = MAX_SHARD_COUNT;

    state
        .apply(&realm_config_event(
            1,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::PlacementStrategyUpserted {
                strategy: strategy.clone(),
            },
        ))
        .unwrap();

    assert_eq!(
        state.materialized_strategies(),
        BTreeMap::from([(strategy_id, strategy)])
    );
    assert!(state.conflicts.is_empty());
}

#[test]
fn realm_config_max() {
    let mut state = realm_config_state();
    let before = state.clone();
    let mut strategy = placement_strategy(Ulid::from_bytes([4; 16]), Some(3));
    strategy.shard_count = MAX_SHARD_COUNT * 2;

    assert_eq!(
        state.apply(&realm_config_event(
            1,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::PlacementStrategyUpserted { strategy },
        )),
        Err(AdminDocumentError::InvalidShardCount)
    );
    assert_eq!(state, before);
}

#[test]
fn realm_strategy_count() {
    let mut state = realm_config_state();
    let before = state.clone();

    for bad in [0u32, 3, 63] {
        let mut strategy = placement_strategy(Ulid::from_bytes([4; 16]), Some(3));
        strategy.shard_count = bad;
        assert_eq!(
            state.apply(&realm_config_event(
                1,
                node(1),
                1,
                AdminDocumentClock::default(),
                AdminDocumentOperation::PlacementStrategyUpserted { strategy },
            )),
            Err(AdminDocumentError::InvalidShardCount),
            "shard_count {bad} must be rejected"
        );
        assert_eq!(state, before);
    }
}

#[test]
fn realm_default_materializes() {
    let mut state = realm_config_state();
    let strategy_id = Ulid::from_bytes([4; 16]);
    upsert_placement_strategy(&mut state, 9, 9, strategy_id);

    state
        .apply(&realm_config_event(
            1,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::ConfigStrategySet { strategy_id },
        ))
        .unwrap();

    assert_eq!(state.materialized_default_strategy(), Some(strategy_id));
    assert!(state.conflicts.is_empty());
}

#[test]
fn family_survives_rebuild() {
    // A reducer-only rebuild must reproduce the stored family strategy
    // instead of resetting it to the nil placeholder.
    let mut state = realm_config_state();
    let strategy_id = Ulid::from_bytes([4; 16]);
    upsert_placement_strategy(&mut state, 9, 9, strategy_id);
    state
        .apply(&realm_config_event(
            1,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::JobFamilySet { strategy_id },
        ))
        .unwrap();

    assert_eq!(state.materialized_family_strategy(), Some(strategy_id));
    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    overlay_placement(&mut config, &state, 0);
    assert_eq!(config.family_strategy_id, strategy_id);
    assert!(config.strategy(&strategy_id).is_some());
}

#[test]
fn rejects_family_mutation() {
    let mut state = realm_config_state();
    let strategy_id = Ulid::from_bytes([4; 16]);
    upsert_placement_strategy(&mut state, 9, 9, strategy_id);
    assert_eq!(
        state.apply(&realm_config_event(
            1,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::JobFamilySet {
                strategy_id: Ulid::nil()
            },
        )),
        Err(AdminDocumentError::NilJobFamily)
    );
    state
        .apply(&realm_config_event(
            2,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::JobFamilySet { strategy_id },
        ))
        .unwrap();
    let stored = state.clone();

    assert_eq!(
        state.apply(&realm_config_event(
            3,
            node(1),
            2,
            AdminDocumentClock::default(),
            AdminDocumentOperation::JobFamilySet {
                strategy_id: Ulid::from_bytes([5; 16])
            },
        )),
        Err(AdminDocumentError::JobFamilyChanged)
    );
    assert_eq!(
        state.apply(&realm_config_event(
            4,
            node(1),
            2,
            AdminDocumentClock::default(),
            AdminDocumentOperation::PlacementStrategyRemoved { strategy_id },
        )),
        Err(AdminDocumentError::JobFamilyRemoved)
    );
    assert_eq!(state, stored);
}

// Every node judges a strategy and the job family by what the author had seen, not by what it holds
// itself when the event comes.
#[test]
fn placement_judged_seen() {
    let strategy_id = Ulid::from_bytes([4; 16]);
    let strategy = |name: &str, shard_count| PlacementStrategy {
        name: name.to_string(),
        shard_count,
        ..placement_strategy(strategy_id, Some(3))
    };
    let upsert = |name, shard_count| AdminDocumentOperation::PlacementStrategyUpserted {
        strategy: strategy(name, shard_count),
    };
    let family = |seed| AdminDocumentOperation::JobFamilySet {
        strategy_id: Ulid::from_bytes([seed; 16]),
    };
    let seen = |number| AdminDocumentClock::default().with_observed(node(1), number);
    let event = |id, origin, number, observed, op| {
        realm_config_event(id, node(origin), number, observed, op)
    };
    let gone = AdminDocumentOperation::PlacementStrategyRemoved { strategy_id };
    // Beside the edit of the second node the first one makes the strategy anew with other shards.
    let made = event(1, 1, 1, seen(0), upsert("old", 4));
    let removed = event(2, 1, 2, seen(1), gone);
    let again = event(3, 1, 3, seen(2), upsert("new", 8));
    let edited = event(4, 2, 1, seen(1), upsert("edited", 4));
    let changed = event(5, 2, 1, seen(1), upsert("changed", 8));
    let (one, other) = (
        event(6, 1, 4, seen(3), family(1)),
        event(7, 2, 2, seen(1), family(2)),
    );

    let applied = |events: &[&AdminDocumentEvent]| {
        let mut state = realm_config_state();
        for event in events {
            assert_eq!(state.apply(event), Ok(AdminApplyStatus::Applied));
        }
        state
    };
    let first = applied(&[&made, &removed, &again, &edited, &one, &other]);
    let second = applied(&[&made, &edited, &other, &removed, &again, &one]);
    assert_eq!(first, second);
    // Nobody may sign this state before somebody decided between both.
    assert!(first.undecided().is_some());
    for mut state in [applied(&[&made]), applied(&[&made, &removed, &again])] {
        let refused = state.apply(&changed);
        assert_eq!(refused, Err(AdminDocumentError::ShardCountChanged));
    }
}

#[test]
fn concurrent_realm_independent() {
    let strategy_id = Ulid::from_bytes([4; 16]);
    let fallback_strategy_id = Ulid::from_bytes([3; 16]);
    let subject = b"document-subject".to_vec();
    let reference_ops = vec![
        AdminDocumentOperation::ConfigStrategySet { strategy_id },
        AdminDocumentOperation::StrategyBindingSet {
            binding: StrategyBinding {
                scope: BindingScope::MetadataPathPrefix("datasets".to_string()),
                strategy_id,
            },
        },
        AdminDocumentOperation::PlacementOverrideSet {
            record: PlacementOverride {
                subject,
                pinned: vec![node(4)],
                excluded: Vec::new(),
                strategy_id: Some(strategy_id),
            },
        },
    ];

    for (index, reference_op) in reference_ops.into_iter().enumerate() {
        let seed = 40 + index as u8 * 10;
        let strategy_origin = node(seed);
        let mut initial = realm_config_state();
        upsert_placement_strategy(&mut initial, seed, seed, strategy_id);
        let observed_strategy = AdminDocumentClock::default().with_observed(strategy_origin, 1);
        let removal = realm_config_event(
            seed + 1,
            node(seed + 1),
            1,
            observed_strategy.clone(),
            AdminDocumentOperation::PlacementStrategyRemoved { strategy_id },
        );
        let reference = realm_config_event(
            seed + 2,
            node(seed + 2),
            1,
            observed_strategy,
            reference_op.clone(),
        );

        let mut remove_first = initial.clone();
        assert_eq!(remove_first.apply(&removal), Ok(AdminApplyStatus::Applied));
        assert_eq!(
            remove_first.apply(&reference),
            Ok(AdminApplyStatus::Applied)
        );

        let mut reference_first = initial;
        assert_eq!(
            reference_first.apply(&reference),
            Ok(AdminApplyStatus::Applied)
        );
        assert_eq!(
            reference_first.apply(&removal),
            Ok(AdminApplyStatus::Applied)
        );

        assert_eq!(remove_first, reference_first);
        assert!(remove_first.materialized_strategies().is_empty());
        assert!(remove_first.conflicts.is_empty());

        let mut base_config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
        base_config.strategies = vec![
            placement_strategy(fallback_strategy_id, Some(1)),
            placement_strategy(strategy_id, Some(3)),
        ];
        base_config.default_strategy_id = Some(fallback_strategy_id);

        let mut remove_first_config = base_config.clone();
        overlay_placement(&mut remove_first_config, &remove_first, 0);
        let mut reference_first_config = base_config;
        overlay_placement(&mut reference_first_config, &reference_first, 0);
        assert_eq!(remove_first_config, reference_first_config);
        assert_eq!(
            remove_first_config.default_strategy_id,
            Some(fallback_strategy_id)
        );
        assert!(remove_first_config.strategy(&strategy_id).is_none());
        assert_realm_live(&remove_first_config);

        match &reference_op {
            AdminDocumentOperation::ConfigStrategySet { .. } => {}
            AdminDocumentOperation::StrategyBindingSet { binding } => assert!(
                remove_first_config
                    .strategy_bindings
                    .iter()
                    .any(|materialized| {
                        materialized.scope == binding.scope
                            && materialized.strategy_id == fallback_strategy_id
                    })
            ),
            AdminDocumentOperation::PlacementOverrideSet { record } => {
                let materialized = remove_first_config
                    .placement_overrides
                    .iter()
                    .find(|materialized| materialized.subject == record.subject)
                    .expect("override remains materialized");
                assert_eq!(materialized.strategy_id, Some(fallback_strategy_id));
                assert_eq!(materialized.pinned, record.pinned);
                assert_eq!(materialized.excluded, record.excluded);
            }
            _ => unreachable!("test only contains strategy reference operations"),
        }

        let restoration = realm_config_event(
            seed + 3,
            node(seed + 3),
            1,
            AdminDocumentClock::default().with_observed(removal.origin_node_id, 1),
            AdminDocumentOperation::PlacementStrategyUpserted {
                strategy: placement_strategy(strategy_id, Some(3)),
            },
        );
        remove_first.apply(&restoration).unwrap();
        overlay_placement(&mut remove_first_config, &remove_first, 0);
        assert!(remove_first_config.strategy(&strategy_id).is_some());
        assert_realm_live(&remove_first_config);
        match reference_op {
            AdminDocumentOperation::ConfigStrategySet { .. } => {
                assert_eq!(remove_first_config.default_strategy_id, Some(strategy_id))
            }
            AdminDocumentOperation::StrategyBindingSet { binding } => assert!(
                remove_first_config
                    .strategy_bindings
                    .iter()
                    .any(|materialized| {
                        materialized.scope == binding.scope
                            && materialized.strategy_id == strategy_id
                    })
            ),
            AdminDocumentOperation::PlacementOverrideSet { record } => assert!(
                remove_first_config
                    .placement_overrides
                    .iter()
                    .any(|materialized| {
                        materialized.subject == record.subject
                            && materialized.strategy_id == Some(strategy_id)
                            && materialized.pinned == record.pinned
                            && materialized.excluded == record.excluded
                    })
            ),
            _ => unreachable!("test only contains strategy reference operations"),
        }
    }
}

fn assert_realm_live(config: &RealmConfigDocument) {
    assert!(
        config
            .default_strategy_id
            .is_none_or(|strategy_id| config.strategy(&strategy_id).is_some())
    );
    assert!(
        config
            .strategy_bindings
            .iter()
            .all(|binding| config.strategy(&binding.strategy_id).is_some())
    );
    assert!(config.placement_overrides.iter().all(|record| {
        record
            .strategy_id
            .is_none_or(|strategy_id| config.strategy(&strategy_id).is_some())
    }));
}

#[test]
fn realm_config_removes() {
    let mut state = realm_config_state();
    let scope = BindingScope::Class(DocumentClass::MetadataRegistry);
    let binding = StrategyBinding {
        scope: scope.clone(),
        strategy_id: Ulid::from_bytes([4; 16]),
    };
    upsert_placement_strategy(&mut state, 9, 9, binding.strategy_id);
    let scope_key = binding_scope_key(&scope);
    let set_origin = node(1);
    let set = realm_config_event(
        1,
        set_origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::StrategyBindingSet {
            binding: binding.clone(),
        },
    );

    state.apply(&set).unwrap();
    assert_eq!(
        state.materialized_strategy_bindings(),
        BTreeMap::from([(scope_key, binding)])
    );
    assert!(!state.conflicts.contains_key(&strategy_binding_path(&scope)));

    let removal = realm_config_event(
        2,
        node(2),
        1,
        AdminDocumentClock::default().with_observed(set_origin, 1),
        AdminDocumentOperation::StrategyBindingRemoved { scope },
    );
    state.apply(&removal).unwrap();
    assert!(state.materialized_strategy_bindings().is_empty());
    assert!(state.conflicts.is_empty());
}

#[test]
fn realm_config_key() {
    let mut state = realm_config_state();
    let raw_scope = BindingScope::MetadataPathPrefix("/datasets/".to_string());
    let canonical_scope = BindingScope::MetadataPathPrefix("datasets".to_string());
    let binding = StrategyBinding {
        scope: raw_scope.clone(),
        strategy_id: Ulid::from_bytes([4; 16]),
    };
    upsert_placement_strategy(&mut state, 9, 9, binding.strategy_id);
    let canonical_binding = StrategyBinding {
        scope: canonical_scope.clone(),
        strategy_id: binding.strategy_id,
    };
    let canonical_scope_key = binding_scope_key(&canonical_scope);
    let unnormalized_path = "realm_config.placement.bindings.metadata_path_prefix:/datasets/";
    let set_origin = node(1);
    let set = realm_config_event(
        1,
        set_origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::StrategyBindingSet { binding },
    );

    state.apply(&set).unwrap();
    assert_eq!(
        state.materialized_strategy_bindings(),
        BTreeMap::from([(canonical_scope_key, canonical_binding)])
    );
    assert!(
        state
            .user_subject_ids
            .contains_key(&strategy_binding_path(&canonical_scope))
    );
    assert!(!state.user_subject_ids.contains_key(unnormalized_path));

    let removal = realm_config_event(
        2,
        node(2),
        1,
        AdminDocumentClock::default().with_observed(set_origin, 1),
        AdminDocumentOperation::StrategyBindingRemoved {
            scope: BindingScope::MetadataPathPrefix(" datasets/ ".to_string()),
        },
    );

    state.apply(&removal).unwrap();
    assert!(state.materialized_strategy_bindings().is_empty());
    assert!(state.conflicts.is_empty());
}

#[test]
fn realm_override_materializes() {
    let mut state = realm_config_state();
    let subject = b"document-subject".to_vec();
    let strategy_id = Ulid::from_bytes([4; 16]);
    upsert_placement_strategy(&mut state, 9, 9, strategy_id);
    let record = PlacementOverride {
        subject: subject.clone(),
        pinned: vec![node(4)],
        excluded: vec![node(5)],
        strategy_id: Some(strategy_id),
    };
    let subject_key = hex::encode(&subject);

    state
        .apply(&realm_config_event(
            1,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::PlacementOverrideSet {
                record: record.clone(),
            },
        ))
        .unwrap();

    assert_eq!(
        state.materialized_placement_overrides(),
        BTreeMap::from([(subject_key, record)])
    );
    assert_eq!(
        state.apply(&realm_config_removed(2, subject)),
        Ok(AdminApplyStatus::Applied)
    );
}

fn realm_config_removed(event_seed: u8, subject: Vec<u8>) -> AdminDocumentEvent {
    realm_config_event(
        event_seed,
        node(2),
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::PlacementOverrideRemoved { subject },
    )
}

#[test]
fn placement_op_target() {
    let mut state = user_state();
    let before = state.clone();
    let event = event(
        1,
        node(1),
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::ConfigStrategySet {
            strategy_id: Ulid::from_bytes([4; 16]),
        },
    );

    assert_eq!(
        state.apply(&event),
        Err(AdminDocumentError::UnsupportedTarget)
    );
    assert_eq!(state, before);
}

fn placement_binding(handle: u32, strategy_seed: u8) -> PlacementBinding {
    PlacementBinding {
        handle: PlacementHandle::new(handle).unwrap(),
        scope: PlacementScope::Realm(realm_id()),
        document_class: DocumentClass::MetadataRegistry,
        strategy_id: Ulid::from_bytes([strategy_seed; 16]),
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
    }
}

fn append_placement_binding(
    event_seed: u8,
    origin_seed: u8,
    binding: PlacementBinding,
) -> AdminDocumentEvent {
    realm_config_event(
        event_seed,
        node(origin_seed),
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::PlacementBindingAppended { binding },
    )
}

fn handle_range(range_seed: u8, owner: NodeId, start: u32, end: u32) -> HandleRange {
    HandleRange {
        range_id: Ulid::from_bytes([range_seed; 16]),
        owner,
        start,
        end,
    }
}

fn grant_handle_range(event_seed: u8, origin_seed: u8, range: HandleRange) -> AdminDocumentEvent {
    realm_config_event(
        event_seed,
        node(origin_seed),
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::HandleRangeGranted { range },
    )
}

#[test]
fn grants_replicate_usable() {
    let owner = node(3);
    let first = grant_handle_range(1, 1, handle_range(10, owner, FIRST_GRANTABLE_HANDLE, 1027));
    let second = grant_handle_range(2, 2, handle_range(20, owner, 1027, 2051));

    let mut state = realm_config_state();
    state.apply(&first).unwrap();
    state.apply(&second).unwrap();
    assert!(state.conflicts.is_empty());
    assert_eq!(state.materialized_handle_ranges().len(), 2);

    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    overlay_placement(&mut config, &state, 0);
    let directory = config.handle_range_directory();
    assert_eq!(directory.conflicts(), 0);
    assert_eq!(directory.granted_to(&owner).len(), 2);
    assert_eq!(
        directory.free_band_in(&[(
            FIRST_GRANTABLE_HANDLE,
            crate::structs::placement::record::band_start(
                crate::structs::placement::record::HANDLE_BANDS
            )
        )]),
        Some((2051, 3075))
    );
}

#[test]
fn malformed_range_rejected() {
    let event = grant_handle_range(1, 1, handle_range(10, node(3), 1, 1025));
    let mut state = realm_config_state();

    assert_eq!(
        state.apply(&event),
        Err(AdminDocumentError::InvalidHandleRange)
    );
}

#[test]
fn overlap_conflicts_converge() {
    let owner = node(3);
    let first = grant_handle_range(1, 1, handle_range(10, owner, FIRST_GRANTABLE_HANDLE, 1027));
    let second = grant_handle_range(2, 2, handle_range(20, owner, 512, 2049));

    let mut left = realm_config_state();
    left.apply(&first).unwrap();
    left.apply(&second).unwrap();

    let mut right = realm_config_state();
    right.apply(&second).unwrap();
    right.apply(&first).unwrap();

    // Distinct ids retain separate paths; the derived directory catches overlap.
    assert!(left.conflicts.is_empty());
    assert_eq!(left.conflicts, right.conflicts);
    for range_seed in [10u8, 20] {
        let path = handle_range_path(Ulid::from_bytes([range_seed; 16]));
        assert!(left.user_subject_ids.contains_key(&path));
    }
    assert_eq!(left.materialized_handle_ranges().len(), 2);

    for state in [&left, &right] {
        let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
        overlay_placement(&mut config, state, 0);
        assert_eq!(config.placement_handle_ranges.len(), 2);
        let directory = config.handle_range_directory();
        assert_eq!(directory.conflicts(), 2);
        assert!(directory.granted_to(&owner).is_empty());
    }
}

#[test]
fn binding_paths_disjoint() {
    let handle = PlacementHandle::new(42).unwrap();
    let path = placement_binding_path(handle);
    assert_eq!(path, "realm_config.placement.placement_bindings.42");
    assert_eq!(placement_binding_handle(&path), Some(handle));
    // The two placement-binding namespaces must not parse each other's paths.
    assert_eq!(parse_strategy_scope(&path), None);
    let strategy_path = strategy_binding_path(&BindingScope::Realm);
    assert_eq!(placement_binding_handle(&strategy_path), None);
}

#[test]
fn binding_conflicts_converge() {
    let handle = PlacementHandle::new(7).unwrap();
    let first = append_placement_binding(1, 1, placement_binding(7, 1));
    let second = append_placement_binding(2, 2, placement_binding(7, 2));
    let observed_second = realm_config_event(
        2,
        node(1),
        2,
        AdminDocumentClock::default().with_observed(node(1), 1),
        AdminDocumentOperation::PlacementBindingAppended {
            binding: placement_binding(7, 2),
        },
    );

    let mut left = realm_config_state();
    left.apply(&first).unwrap();
    left.apply(&second).unwrap();

    let mut right = realm_config_state();
    right.apply(&second).unwrap();
    right.apply(&first).unwrap();

    let mut observed = realm_config_state();
    observed.apply(&first).unwrap();
    observed.apply(&observed_second).unwrap();

    let mut observed_reversed = realm_config_state();
    observed_reversed.apply(&observed_second).unwrap();
    assert_eq!(
        observed_reversed.apply(&first),
        Ok(AdminApplyStatus::Applied)
    );

    assert_eq!(left.conflicts, right.conflicts);
    let path = placement_binding_path(handle);
    assert!(left.conflicts.contains_key(&path));
    assert_eq!(observed.conflicts, observed_reversed.conflicts);
    assert!(observed.conflicts.contains_key(&path));
    assert!(left.materialized_placement_bindings().is_empty());
    assert!(right.materialized_placement_bindings().is_empty());

    for state in [&left, &right] {
        let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
        overlay_placement(&mut config, state, 0);
        let directory = config.binding_directory();
        assert_eq!(
            directory.resolve(handle),
            Err(BindingError::Conflicted(handle))
        );
        assert_eq!(directory.conflicted(), 1);
    }
}

#[test]
fn provenance_conflicts() {
    let handle = PlacementHandle::new(9).unwrap();
    let mut first = placement_binding(9, 1);
    first.allocated_by = Some(node(3));
    first.allocated_at_ms = Some(1);
    let mut second = placement_binding(9, 1);
    second.allocated_by = Some(node(4));
    second.allocated_at_ms = Some(2);

    let mut state = realm_config_state();
    state.apply(&append_placement_binding(1, 1, first)).unwrap();
    state
        .apply(&append_placement_binding(2, 2, second))
        .unwrap();

    assert_eq!(state.conflicts.len(), 1);
    assert!(state.materialized_placement_bindings().is_empty());

    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    overlay_placement(&mut config, &state, 0);
    assert_eq!(config.placement_bindings.len(), 2);
    assert_eq!(
        config.binding_directory().resolve(handle),
        Err(BindingError::Conflicted(handle))
    );
}

#[test]
fn binding_reappend_idempotent() {
    let handle = PlacementHandle::new(11).unwrap();
    let origin = node(1);
    let range_id = Ulid::from_bytes([8; 16]);
    let mut binding = placement_binding(11, 1);
    binding.allocator_range_id = Some(range_id);
    binding.allocated_by = Some(origin);
    binding.allocated_at_ms = Some(1);
    let first = append_placement_binding(1, 1, binding.clone());
    let second = realm_config_event(
        2,
        node(2),
        1,
        AdminDocumentClock::default().with_observed(origin, 1),
        AdminDocumentOperation::PlacementBindingAppended {
            binding: binding.clone(),
        },
    );

    let mut state = realm_config_state();
    state.apply(&first).unwrap();
    state.apply(&second).unwrap();

    assert!(state.conflicts.is_empty());
    assert_eq!(state.materialized_placement_bindings().len(), 1);
    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    config
        .placement_handle_ranges
        .push(handle_range(8, origin, 3, 20));
    overlay_placement(&mut config, &state, 0);
    assert_eq!(config.placement_bindings.len(), 1);
    assert_eq!(
        config
            .binding_directory()
            .resolve(handle)
            .map(|tuple| tuple.strategy_id),
        Ok(binding.strategy_id)
    );
}

#[test]
fn overlay_retains_conflicts() {
    let first = placement_binding(13, 1);
    let second = placement_binding(13, 2);
    let mut state = realm_config_state();
    state
        .apply(&append_placement_binding(1, 1, first.clone()))
        .unwrap();
    state
        .apply(&append_placement_binding(2, 2, second.clone()))
        .unwrap();

    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    // A stale local entry for the handle must be replaced, not accumulated.
    config.placement_bindings.push(first.clone());
    overlay_placement(&mut config, &state, 0);

    assert_eq!(config.placement_bindings.len(), 2);
    let strategies: BTreeSet<_> = config
        .placement_bindings
        .iter()
        .map(|binding| binding.strategy_id)
        .collect();
    assert_eq!(
        strategies,
        BTreeSet::from([first.strategy_id, second.strategy_id])
    );
    assert_eq!(config.binding_directory().conflicted(), 1);
}

// The family strategy is append-once: a denied change must be an exact no-op,
// never a partial write that a later overlay would materialize.
#[test]
fn denial_preserves_state() {
    let mut state = realm_config_state();
    let accepted = Ulid::from_bytes([0x5e; 16]);
    state
        .apply(&realm_config_event(
            1,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::JobFamilySet {
                strategy_id: accepted,
            },
        ))
        .unwrap();
    let before = state.clone();

    let denied = realm_config_event(
        2,
        node(1),
        2,
        AdminDocumentClock::default(),
        AdminDocumentOperation::JobFamilySet {
            strategy_id: Ulid::from_bytes([0xde; 16]),
        },
    );
    assert_eq!(
        state.apply(&denied),
        Err(AdminDocumentError::JobFamilyChanged)
    );
    assert_eq!(state, before);
}

proptest::proptest! {
    #![proptest_config(ProptestConfig {
        cases: 64,
        rng_seed: RngSeed::Fixed(0x5eed_2026),
        ..ProptestConfig::default()
    })]

    #[test]
    fn denial_never_mutates(
        requests in proptest::collection::vec(any::<u128>(), 1..8),
    ) {
        let mut state = realm_config_state();
        for (index, raw) in requests.into_iter().enumerate() {
            let event = realm_config_event(
                index as u8 + 1,
                node(1),
                index as u64 + 1,
                AdminDocumentClock::default(),
                AdminDocumentOperation::JobFamilySet {
                    strategy_id: Ulid::from_bytes(raw.to_be_bytes()),
                },
            );
            let before = state.clone();
            if state.apply(&event).is_err() {
                prop_assert_eq!(&state, &before);
            }
        }
    }
}
