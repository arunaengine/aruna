//! Tests realm config ensure: bindings, handle pools, repeated calls and placement overlays.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentDot, AdminDocumentEvent, AdminDocumentOperation,
    AdminDocumentTarget,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::keyspaces::{
    DOCUMENT_CONFLICT_KEYSPACE, DOCUMENT_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE,
    SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::paths::CONFIG_STRATEGY_PATH;
use aruna_core::reducer::{AdminConflict, AdminConflictValue, AdminDocumentState};
use aruna_core::storage_entries::reducer_conflict_key;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::{
    BandPool, BindingScope, DocumentClass, FIRST_GRANTABLE_HANDLE, HANDLE_BANDS, HANDLE_RANGE_SIZE,
    HandleRange, NodePlacementEntry, PlacementOverride, PlacementStrategy, StrategyBinding,
    band_start, coordinator_spans,
};
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use std::collections::BTreeMap;
use ulid::Ulid;

use super::{
    EnsureConfigError, EnsureConfigOperation, EnsureConfigParams, config_node_path,
    overlay_reducer_state,
};

fn node(seed: u8) -> aruna_core::id::NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn actor(seed: u8, realm_id: RealmId) -> Actor {
    Actor {
        node_id: node(seed),
        user_id: UserId::local(Ulid::from_bytes([seed; 16]), realm_id),
        realm_id,
    }
}

fn config(actor: Actor, factor: u32) -> EnsureConfigParams {
    EnsureConfigParams {
        target_node_id: actor.node_id,
        target_node_kind: RealmNodeKind::Management,
        actor,
        metadata_replication_factor: factor,
        realm_description: "Ensured Realm".to_string(),
        create_if_missing: true,
        reject_kind_mismatch: false,
    }
}

fn conflict(path: &str) -> AdminConflict {
    let value = |seed: u8, value: &str| AdminConflictValue {
        value: Some(value.to_string()),
        dot: AdminDocumentDot {
            event_id: Ulid::from_bytes([seed; 16]),
            origin_node_id: node(seed),
            origin_seq: 1,
        },
    };
    AdminConflict {
        path: path.to_string(),
        values: vec![value(3, "server"), value(4, "management")],
    }
}

fn batch_write(turn: Next<RealmConfigDocument>) -> Vec<(KeySpace, Key, Value)> {
    match turn {
        Next::Call(IoCall::Write(writes)) => writes,
        _ => panic!("expected one write"),
    }
}

fn write_value<'a>(writes: &'a [(KeySpace, Key, Value)], keyspace: &str) -> &'a Value {
    &writes
        .iter()
        .find(|(candidate, _, _)| *candidate == keyspace)
        .expect("write exists")
        .2
}

#[test]
fn writes_missing_config() {
    let realm_id = RealmId::from_bytes([1; 32]);
    let actor = actor(1, realm_id);
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let path = config_node_path(&actor.node_id);
    let mut previous_state = AdminDocumentState::new(target.clone());
    for seed in [3, 4] {
        previous_state.clock.advance(node(seed), 1);
    }
    previous_state
        .conflicts
        .insert(path.clone(), conflict(&path));

    let mut operation = EnsureConfigOperation::new(config(actor.clone(), 7));
    let writes = batch_write(
        operation
            .emit_document_write(
                None,
                Some(postcard::to_allocvec(&previous_state).unwrap().into()),
            )
            .unwrap(),
    );

    let stored =
        RealmConfigDocument::from_bytes(write_value(&writes, REALM_CONFIG_KEYSPACE)).unwrap();
    let state: AdminDocumentState =
        postcard::from_bytes(write_value(&writes, DOCUMENT_STATE_KEYSPACE)).unwrap();
    let outbox: DocumentOutboxRecord =
        postcard::from_bytes(write_value(&writes, SYNC_OUTBOX_KEYSPACE)).unwrap();
    assert_eq!(stored.metadata_replication.default_replication_factor, 7);
    assert_eq!(stored.description, "Ensured Realm");
    assert!(stored.has_node(actor.node_id));
    let default_strategy = stored
        .default_strategy_id
        .and_then(|strategy_id| stored.strategy(&strategy_id))
        .expect("create-if-missing seeds a default placement strategy");
    assert_eq!(default_strategy.replica_count, Some(7));
    assert_eq!(
        state.materialized_config_nodes()[&actor.node_id],
        RealmNodeKind::Management
    );
    assert_eq!(outbox.target, DocumentTarget::RealmConfig { realm_id });
    assert!(matches!(
        &outbox.event,
        DocumentOutboxEvent::AdminOperation { event, .. }
            if event.target == target
                && matches!(event.op, AdminDocumentOperation::ConfigNodeEnsured { .. })
    ));

    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(vec![(
            DOCUMENT_CONFLICT_KEYSPACE,
            reducer_conflict_key(&target, &path),
        )])))
    );
}

#[test]
fn fresh_seeds_bindings() {
    // A fresh bootstrap must materialize the placement identity the create
    // path does: whatever only the document carries a rebuild loses.
    let realm_id = RealmId::from_bytes([9; 32]);
    let mut operation = EnsureConfigOperation::new(config(actor(1, realm_id), 3));

    let writes = batch_write(operation.emit_document_write(None, None).unwrap());

    let stored =
        RealmConfigDocument::from_bytes(write_value(&writes, REALM_CONFIG_KEYSPACE)).unwrap();
    let state: AdminDocumentState =
        postcard::from_bytes(write_value(&writes, DOCUMENT_STATE_KEYSPACE)).unwrap();

    let bindings = state.materialized_strategy_bindings();
    assert!(!bindings.is_empty());
    assert_eq!(bindings.len(), stored.strategy_bindings.len());
    for binding in &stored.strategy_bindings {
        assert!(
            bindings
                .values()
                .any(|materialized| materialized == binding)
        );
    }
    let placement = state.materialized_placement_bindings();
    for binding in &stored.placement_bindings {
        assert_eq!(placement.get(&binding.handle), Some(binding));
    }
    assert!(
        stored
            .placement_bindings
            .iter()
            .any(|binding| binding.document_class == DocumentClass::Metadata)
    );
    assert!(state.materialized_family_strategy().is_some());
}

fn pooled_document(realm_id: RealmId, pools: &[(u8, Actor, u32, u32)]) -> RealmConfigDocument {
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    document.seed_default_placement();
    for (seed, owner, start_band, end_band) in pools {
        document.band_pools.push(BandPool {
            pool_id: Ulid::from_bytes([*seed; 16]),
            parent: None,
            issuer: owner.node_id,
            owner: owner.node_id,
            start: band_start(*start_band),
            end: band_start(*end_band),
        });
    }
    document
}

fn run_ensure(
    actor: &Actor,
    target: aruna_core::id::NodeId,
    kind: RealmNodeKind,
    document: &RealmConfigDocument,
) -> (RealmConfigDocument, Vec<u8>) {
    let mut operation = EnsureConfigOperation::new(EnsureConfigParams {
        target_node_id: target,
        target_node_kind: kind,
        ..config(actor.clone(), 3)
    });
    operation.stamp(1_000);
    operation.seed(u128::from(target.as_bytes()[0]) + 1);
    let writes = batch_write(
        operation
            .emit_document_write(Some(document.to_bytes(actor).unwrap().into()), None)
            .unwrap(),
    );
    let stored =
        RealmConfigDocument::from_bytes(write_value(&writes, REALM_CONFIG_KEYSPACE)).unwrap();
    let state = write_value(&writes, DOCUMENT_STATE_KEYSPACE).to_vec();
    (stored, state)
}

#[test]
fn pools_stay_disjoint() {
    // Two disconnected coordinators onboard concurrently from the same base
    // document; disjoint pools make colliding grants impossible.
    let realm_id = RealmId::from_bytes([31; 32]);
    let actor_a = actor(31, realm_id);
    let actor_b = actor(32, realm_id);
    let joiner_a = node(41);
    let joiner_b = node(42);
    let mid = HANDLE_BANDS / 2;
    let document = pooled_document(
        realm_id,
        &[
            (1, actor_a.clone(), 0, mid),
            (2, actor_b.clone(), mid, HANDLE_BANDS),
        ],
    );

    let (after_a, state_a) = run_ensure(&actor_a, joiner_a, RealmNodeKind::Server, &document);
    let (after_b, _) = run_ensure(&actor_b, joiner_b, RealmNodeKind::Server, &document);
    let granted = |after: &RealmConfigDocument, owner: &aruna_core::id::NodeId| {
        let granted = after.handle_range_directory().granted_to(owner);
        assert_eq!(granted.len(), 1, "one usable grant per joiner");
        granted[0]
    };
    let granted_a = granted(&after_a, &joiner_a);
    let granted_b = granted(&after_b, &joiner_b);
    assert!(
        !granted_a.overlaps(&granted_b),
        "pool grants must be disjoint"
    );
    assert!(granted_a.start < band_start(mid), "A grants from A's pool");
    assert!(granted_b.start >= band_start(mid), "B grants from B's pool");

    // Each joiner's JobControl binding names the band's first handle.
    for (after, joiner, grant) in [
        (&after_a, joiner_a, granted_a),
        (&after_b, joiner_b, granted_b),
    ] {
        let handle = after.job_control_handle(&joiner).expect("binding appended");
        assert_eq!(handle.get(), grant.start);
    }

    // CRDT union of both rounds keeps both grants and bindings usable.
    let mut merged = after_a.clone();
    merged.placement_handle_ranges.push(granted_b);
    merged.placement_bindings.extend(
        after_b
            .placement_bindings
            .iter()
            .filter(|binding| binding.allocated_by == Some(joiner_b))
            .cloned(),
    );
    let directory = merged.handle_range_directory();
    assert_eq!(directory.conflicts(), 0);
    assert_eq!(directory.granted_to(&joiner_a), vec![granted_a]);
    assert_eq!(directory.granted_to(&joiner_b), vec![granted_b]);
    assert!(merged.job_control_handle(&joiner_a).is_some());
    assert!(merged.job_control_handle(&joiner_b).is_some());

    // Retrying the same joiner over converged state is a pure noop commit.
    let mut operation = EnsureConfigOperation::new(EnsureConfigParams {
        target_node_id: joiner_a,
        target_node_kind: RealmNodeKind::Server,
        ..config(actor_a.clone(), 3)
    });
    let turn = operation
        .emit_document_write(
            Some(merged.to_bytes(&actor_a).unwrap().into()),
            Some(state_a.into()),
        )
        .unwrap();
    assert!(matches!(turn, Next::Done(_)));
}

#[test]
fn transfer_splits_pool() {
    // A new management coordinator receives the tail half of the acting
    // coordinator's free pool and can grant on its own afterwards.
    let realm_id = RealmId::from_bytes([33; 32]);
    let actor_a = actor(33, realm_id);
    let coordinator = node(43);
    let document = pooled_document(realm_id, &[(1, actor_a.clone(), 0, HANDLE_BANDS)]);

    let (after, _) = run_ensure(&actor_a, coordinator, RealmNodeKind::Management, &document);
    let actor_spans = coordinator_spans(&after.band_pools, &actor_a.node_id);
    let joiner_spans = coordinator_spans(&after.band_pools, &coordinator);
    assert!(!joiner_spans.is_empty(), "new coordinator received a pool");
    for (start, end) in &joiner_spans {
        for (actor_start, actor_end) in &actor_spans {
            assert!(end <= actor_start || actor_end <= start, "pools overlap");
        }
    }
    // The joiner's node band was consumed from the actor's kept slice.
    let granted = after.handle_range_directory().granted_to(&coordinator);
    assert_eq!(granted.len(), 1);
    assert!(granted[0].start < joiner_spans[0].0);

    // The new coordinator can now grant a band from its own pool.
    let (after_second, _) = run_ensure(
        &Actor {
            node_id: coordinator,
            ..actor_a.clone()
        },
        node(44),
        RealmNodeKind::Server,
        &after,
    );
    let second = after_second.handle_range_directory().granted_to(&node(44));
    assert_eq!(second.len(), 1);
    assert!(second[0].start >= joiner_spans[0].0, "grant from own pool");
}

#[test]
fn missing_pool_fails() {
    // A coordinator without a pool must fail closed, never self-admit.
    let realm_id = RealmId::from_bytes([34; 32]);
    let actor_a = actor(34, realm_id);
    let document = pooled_document(realm_id, &[]);
    let mut operation = EnsureConfigOperation::new(EnsureConfigParams {
        create_if_missing: false,
        ..config(actor_a.clone(), 3)
    });
    let error = operation
        .emit_document_write(Some(document.to_bytes(&actor_a).unwrap().into()), None)
        .unwrap_err();
    assert_eq!(
        error,
        EnsureConfigError::CoordinatorPoolMissing {
            node_id: actor_a.node_id
        }
    );
}

#[test]
fn same_node_idempotent() {
    let realm_id = RealmId::from_bytes([9; 32]);
    let actor = actor(9, realm_id);
    let mut document = pooled_document(realm_id, &[(1, actor.clone(), 0, HANDLE_BANDS)]);
    document.ensure_node(actor.node_id, RealmNodeKind::Management);
    let mut operation = EnsureConfigOperation::new(config(actor.clone(), 3));
    let writes = batch_write(
        operation
            .emit_document_write(Some(document.to_bytes(&actor).unwrap().into()), None)
            .unwrap(),
    );
    let stored =
        RealmConfigDocument::from_bytes(write_value(&writes, REALM_CONFIG_KEYSPACE)).unwrap();
    assert_eq!(stored.nodes.len(), 1);
    assert!(stored.has_node(actor.node_id));
}

#[test]
fn repeated_ensure_quiet() {
    let realm_id = RealmId::from_bytes([10; 32]);
    let actor = actor(10, realm_id);
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let mut previous_state = AdminDocumentState::new(target.clone());
    previous_state
        .apply(&AdminDocumentEvent {
            event_id: Ulid::from_bytes([10; 16]),
            target,
            origin_node_id: actor.node_id,
            origin_seq: 1,
            observed: AdminDocumentClock::default(),
            known_clocks: None,
            actor: actor.clone(),
            op: AdminDocumentOperation::ConfigNodeEnsured {
                node_id: actor.node_id,
                kind: RealmNodeKind::Management,
            },
        })
        .unwrap();
    let range = HandleRange {
        range_id: Ulid::from_bytes([11; 16]),
        owner: actor.node_id,
        start: FIRST_GRANTABLE_HANDLE,
        end: FIRST_GRANTABLE_HANDLE + HANDLE_RANGE_SIZE,
    };
    previous_state
        .apply(&AdminDocumentEvent {
            event_id: Ulid::from_bytes([11; 16]),
            target: AdminDocumentTarget::RealmConfig { realm_id },
            origin_node_id: actor.node_id,
            origin_seq: 2,
            observed: AdminDocumentClock::default(),
            known_clocks: None,
            actor: actor.clone(),
            op: AdminDocumentOperation::HandleRangeGranted { range },
        })
        .unwrap();
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    document.ensure_node(actor.node_id, RealmNodeKind::Management);
    document.placement_handle_ranges.push(range);
    // The reserved JobControl binding already exists: nothing to append.
    document
        .placement_bindings
        .push(aruna_core::structs::placement::record::PlacementBinding {
            handle: aruna_core::structured_id::PlacementHandle::new(range.start).unwrap(),
            scope: aruna_core::structs::placement::record::PlacementScope::Realm(realm_id),
            document_class: DocumentClass::JobControl,
            strategy_id: Ulid::from_bytes([12; 16]),
            allocator_range_id: Some(range.range_id),
            allocated_by: Some(actor.node_id),
            allocated_at_ms: Some(1),
        });

    let mut operation = EnsureConfigOperation::new(config(actor.clone(), 3));
    let turn = operation
        .emit_document_write(
            Some(document.to_bytes(&actor).unwrap().into()),
            Some(postcard::to_allocvec(&previous_state).unwrap().into()),
        )
        .unwrap();

    // Nothing changed: the config answers without a write or an outbox row.
    assert_eq!(turn, Next::Done(document));
}

#[test]
fn scheduled_outbox_finishes() {
    // A changed config comes out with the drain wake after the commit.
    let realm_id = RealmId::from_bytes([11; 32]);
    let mut operation = EnsureConfigOperation::new(config(actor(11, realm_id), 3));
    assert_eq!(operation.transaction(), TransactionMode::Write);
    operation.first().unwrap();
    let written = operation.next(IoResult::Values(vec![None, None, None]));
    assert!(matches!(written, Ok(Next::Call(IoCall::Write(_)))));
    let Ok(Next::Then { output, calls }) = operation.next(IoResult::Done) else {
        panic!("expected the config with the drain wake");
    };
    assert_eq!(output.description, "Ensured Realm");
    assert!(matches!(calls.as_slice(), [IoCall::Effect(_)]));
}

#[test]
fn overlay_materializes_placement() {
    let realm_id = RealmId::from_bytes([21; 32]);
    let actor = actor(21, realm_id);
    let mut state = AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id });

    let entry = NodePlacementEntry {
        node_id: actor.node_id,
        location: "eu-west".to_string(),
        weight: 250,
        full: false,
        draining: false,
        labels: BTreeMap::new(),
    };
    let strategy = PlacementStrategy {
        strategy_id: Ulid::from_bytes([4; 16]),
        name: "default".to_string(),
        replica_count: Some(3),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 64,
    };
    let binding = StrategyBinding {
        scope: BindingScope::Class(DocumentClass::MetadataRegistry),
        strategy_id: strategy.strategy_id,
    };
    let record = PlacementOverride {
        subject: b"document-subject".to_vec(),
        pinned: vec![actor.node_id],
        excluded: Vec::new(),
        strategy_id: Some(strategy.strategy_id),
    };
    for op in [
        AdminDocumentOperation::NodePlacementSet {
            entry: entry.clone(),
        },
        AdminDocumentOperation::PlacementStrategyUpserted {
            strategy: strategy.clone(),
        },
        AdminDocumentOperation::ConfigStrategySet {
            strategy_id: strategy.strategy_id,
        },
        AdminDocumentOperation::StrategyBindingSet {
            binding: binding.clone(),
        },
        AdminDocumentOperation::PlacementOverrideSet {
            record: record.clone(),
        },
    ] {
        state
            .apply_operation(&actor, op, ulid::Ulid::generate())
            .unwrap();
    }

    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    overlay_reducer_state(&mut config, &state, 0);

    assert_eq!(config.placement_map, vec![entry]);
    assert_eq!(config.strategies, vec![strategy.clone()]);
    assert_eq!(config.default_strategy_id, Some(strategy.strategy_id));
    assert_eq!(config.strategy_bindings, vec![binding]);
    assert_eq!(config.placement_overrides, vec![record]);
}

#[test]
fn drops_removed_node() {
    // The stored document still carries a membership the reducer dropped,
    // so the overlay has to subtract it again.
    let realm_id = RealmId::from_bytes([24; 32]);
    let actor = actor(24, realm_id);
    let device = node(9);
    let mut state = AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id });
    state
        .apply_operation(
            &actor,
            AdminDocumentOperation::ConfigNodeEnsured {
                node_id: device,
                kind: RealmNodeKind::User {
                    owner: UserId::nil(realm_id),
                },
            },
            ulid::Ulid::generate(),
        )
        .unwrap();

    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    overlay_reducer_state(&mut config, &state, 0);
    assert!(
        config
            .nodes
            .iter()
            .any(|node| node.node_id == device.to_string())
    );

    state
        .apply_operation(
            &actor,
            AdminDocumentOperation::ConfigNodeRemoved {
                node_id: device,
                cutoffs: Vec::new(),
            },
            ulid::Ulid::generate(),
        )
        .unwrap();
    overlay_reducer_state(&mut config, &state, 0);
    assert!(
        config
            .nodes
            .iter()
            .all(|node| node.node_id != device.to_string())
    );
}

#[test]
fn overlay_clears_default() {
    let realm_id = RealmId::from_bytes([22; 32]);
    let actor_a = actor(22, realm_id);
    let actor_b = actor(23, realm_id);
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let mut state = AdminDocumentState::new(target.clone());
    let prior_default = Ulid::from_bytes([5; 16]);
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.default_strategy_id = Some(prior_default);

    overlay_reducer_state(&mut config, &state, 0);
    assert_eq!(config.default_strategy_id, None);

    for (event_id, actor, strategy_id) in [
        (
            Ulid::from_bytes([6; 16]),
            &actor_a,
            Ulid::from_bytes([7; 16]),
        ),
        (
            Ulid::from_bytes([8; 16]),
            &actor_b,
            Ulid::from_bytes([9; 16]),
        ),
    ] {
        state
            .apply(&AdminDocumentEvent {
                event_id,
                target: target.clone(),
                origin_node_id: actor.node_id,
                origin_seq: 1,
                observed: AdminDocumentClock::default(),
                known_clocks: None,
                actor: actor.clone(),
                op: AdminDocumentOperation::ConfigStrategySet { strategy_id },
            })
            .unwrap();
    }

    assert!(state.conflicts.contains_key(CONFIG_STRATEGY_PATH));
    assert_eq!(state.materialized_default_strategy(), None);

    overlay_reducer_state(&mut config, &state, 0);
    assert_eq!(config.default_strategy_id, None);
}

#[test]
fn rejects_kind_mismatch() {
    let realm_id = RealmId::from_bytes([8; 32]);
    let actor = actor(8, realm_id);
    let target_node_id = node(7);
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    document.ensure_node(target_node_id, RealmNodeKind::Management);

    let mut operation = EnsureConfigOperation::new(EnsureConfigParams {
        target_node_id,
        target_node_kind: RealmNodeKind::Server,
        reject_kind_mismatch: true,
        ..config(actor.clone(), 3)
    });

    let error = operation
        .emit_document_write(Some(document.to_bytes(&actor).unwrap().into()), None)
        .unwrap_err();

    assert_eq!(
        error,
        EnsureConfigError::NodeKindMismatch {
            node_id: target_node_id
        }
    );
}
