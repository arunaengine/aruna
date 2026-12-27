//! Tests how the reducer admits transition plans, completion proofs, activation and aborts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::admin_documents::AdminDocumentDot;
use crate::placement::fence::write_generation;
use crate::placement::{bucket_membership, read_holder_sets, resolve_shard_holders};
use crate::structs::placement::record::PlacementRef;
use crate::structs::placement::transition::DrainLimit;

fn secret(seed: u8) -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[seed; 32])
}

fn map_with(epoch: u64, seeds: &[u8]) -> CandidatePlacementMap {
    CandidatePlacementMap {
        epoch,
        nodes: seeds
            .iter()
            .map(|seed| CandidateMapNode {
                node_id: node(*seed),
                kind: RealmNodeKind::Server,
                location: "eu".to_string(),
                weight: 100,
                full: false,
                draining: false,
                labels: BTreeMap::new(),
            })
            .collect(),
        selectors: vec![
            crate::structs::placement::transition::FrozenStrategySelector {
                strategy_id: transition_strategy().strategy_id,
                replica_count: Some(1),
                distinct_locations: false,
                affinity: Vec::new(),
            },
        ],
        shard_overrides: Vec::new(),
    }
}

fn transition_strategy() -> PlacementStrategy {
    PlacementStrategy {
        strategy_id: Ulid::from_bytes([21; 16]),
        name: "moved".to_string(),
        replica_count: Some(1),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 2,
    }
}

fn transition_plan(old: &[u8], target: &[u8]) -> TransitionPlan {
    let bucket = |bucket: u32| BucketPlan {
        bucket,
        old_holders: old.iter().map(|seed| node(*seed)).collect(),
        target_holders: target.iter().map(|seed| node(*seed)).collect(),
        predecessor_epoch: 1,
    };
    TransitionPlan {
        transition_id: Ulid::from_bytes([31; 16]),
        strategy_id: transition_strategy().strategy_id,
        buckets: vec![bucket(0), bucket(1)],
        target_map_epoch: 2,
        limits: TransitionLimits::default(),
        created_by: node(1),
        created_at_ms: 5,
    }
}

/// The digest of the fixture's reduced barrier set (holders 1 and 2).
fn fixture_digest(plan: &TransitionPlan, bucket: u32) -> [u8; 32] {
    let mut transition =
        crate::structs::placement::transition::PlacementTransition::new(plan.clone());
    transition.barriers = [1u8, 2]
        .iter()
        .map(
            |seed| crate::structs::placement::transition::BucketBarrier {
                bucket,
                reported_by: node(*seed),
                frontier: vec![*seed],
            },
        )
        .collect();
    transition.barrier_digest(bucket)
}

fn proof_for(plan: &TransitionPlan, bucket: u32, seed: u8) -> CompletionProof {
    ProofClaim {
        realm_id: realm_id(),
        transition_id: plan.transition_id,
        strategy_id: plan.strategy_id,
        bucket,
        old_activation_epoch: 1,
        target_map_epoch: plan.target_map_epoch,
        barrier_digest: fixture_digest(plan, bucket),
        checkpoint_root: [7; 32],
        holder: node(seed),
    }
    .sign(&secret(seed))
}

/// Publish two maps, activate epoch 1, and start a 1 -> 2 transition.
fn transition_events(plan: &TransitionPlan) -> Vec<AdminDocumentEvent> {
    vec![
        realm_config_event(
            40,
            node(1),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::PlacementStrategyUpserted {
                strategy: transition_strategy(),
            },
        ),
        realm_config_event(
            41,
            node(1),
            2,
            AdminDocumentClock::default(),
            AdminDocumentOperation::CandidateMapPublished {
                map: map_with(1, &[1, 2]),
            },
        ),
        realm_config_event(
            42,
            node(1),
            3,
            AdminDocumentClock::default(),
            AdminDocumentOperation::CandidateMapPublished {
                map: map_with(2, &[3, 4]),
            },
        ),
        realm_config_event(
            43,
            node(1),
            4,
            AdminDocumentClock::default(),
            AdminDocumentOperation::ConfigActivationsInitialized {
                strategy_id: plan.strategy_id,
                candidate_map_epoch: 1,
            },
        ),
        realm_config_event(
            44,
            node(1),
            5,
            AdminDocumentClock::default(),
            AdminDocumentOperation::ConfigTransitionStarted { plan: plan.clone() },
        ),
    ]
}

/// Every barrier and proof bucket 0 needs to cut over.
fn completion_events(plan: &TransitionPlan) -> Vec<AdminDocumentEvent> {
    let barrier = |seed: u8, event_seed: u8| {
        realm_config_event(
            event_seed,
            node(seed),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::TransitionBarrierReported {
                transition_id: plan.transition_id,
                bucket: 0,
                reported_by: node(seed),
                frontier: vec![seed],
            },
        )
    };
    let proof = |seed: u8, event_seed: u8| {
        realm_config_event(
            event_seed,
            node(seed),
            2,
            AdminDocumentClock::default(),
            AdminDocumentOperation::TransitionProofSubmitted {
                transition_id: plan.transition_id,
                strategy_id: plan.strategy_id,
                proof: proof_for(plan, 0, seed),
            },
        )
    };
    vec![barrier(1, 50), barrier(2, 51), proof(3, 52), proof(4, 53)]
}

fn transition_config(state: &AdminDocumentState) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    overlay_placement(&mut config, state, 0);
    config
}

#[test]
fn foreign_reports_dropped() {
    // A barrier from a non-old-holder and a stall from an outsider reduce
    // as values but never materialize; oversized reports fail at apply.
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let mut state = realm_config_state();
    for event in transition_events(&plan) {
        state.apply(&event).unwrap();
    }
    state
        .apply(&realm_config_event(
            80,
            node(3),
            5,
            AdminDocumentClock::default(),
            AdminDocumentOperation::TransitionBarrierReported {
                transition_id: plan.transition_id,
                bucket: 0,
                reported_by: node(3),
                frontier: vec![3],
            },
        ))
        .unwrap();
    state
        .apply(&realm_config_event(
            81,
            node(5),
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::TransitionStallReported {
                transition_id: plan.transition_id,
                bucket: 0,
                reported_by: node(5),
                reason: "spoofed".to_string(),
            },
        ))
        .unwrap();

    let transitions = state.materialized_transitions();
    let transition = transitions
        .iter()
        .find(|transition| transition.plan.transition_id == plan.transition_id)
        .expect("transition materializes");
    assert!(
        transition
            .barriers
            .iter()
            .all(|barrier| barrier.reported_by != node(3))
    );
    assert!(transition.stalls.is_empty());

    let oversized = realm_config_event(
        82,
        node(1),
        9,
        AdminDocumentClock::default(),
        AdminDocumentOperation::TransitionBarrierReported {
            transition_id: plan.transition_id,
            bucket: 0,
            reported_by: node(1),
            frontier: vec![0; crate::structs::placement::transition::MAX_FRONTIER_BYTES + 1],
        },
    );
    assert!(matches!(
        state.apply(&oversized),
        Err(AdminDocumentError::TransitionReportOversized)
    ));
}

#[test]
fn concurrent_plans_gated() {
    // Two complete plans derived from one activation base: only the ULID-first one advances the bucket, in
    // either delivery order, and the other can never replay as its successor.
    let plan_a = transition_plan(&[1, 2], &[3, 4]);
    let mut plan_b = transition_plan(&[1, 2], &[3, 4]);
    plan_b.transition_id = Ulid::from_bytes([32; 16]);
    plan_b.target_map_epoch = 3;

    let start_b = realm_config_event(
        45,
        node(1),
        6,
        AdminDocumentClock::default(),
        AdminDocumentOperation::ConfigTransitionStarted {
            plan: plan_b.clone(),
        },
    );
    let completion_b: Vec<AdminDocumentEvent> = (0..4)
        .map(|index| {
            let seed = (index + 1) as u8;
            if index < 2 {
                realm_config_event(
                    70 + index as u8,
                    node(seed),
                    3,
                    AdminDocumentClock::default(),
                    AdminDocumentOperation::TransitionBarrierReported {
                        transition_id: plan_b.transition_id,
                        bucket: 0,
                        reported_by: node(seed),
                        frontier: vec![seed],
                    },
                )
            } else {
                realm_config_event(
                    70 + index as u8,
                    node(seed),
                    4,
                    AdminDocumentClock::default(),
                    AdminDocumentOperation::TransitionProofSubmitted {
                        transition_id: plan_b.transition_id,
                        strategy_id: plan_b.strategy_id,
                        proof: proof_for(&plan_b, 0, seed),
                    },
                )
            }
        })
        .collect();

    let mut forward: Vec<AdminDocumentEvent> = transition_events(&plan_a);
    forward.extend(completion_events(&plan_a));
    forward.push(start_b.clone());
    forward.extend(completion_b.clone());

    let mut reversed: Vec<AdminDocumentEvent> = transition_events(&plan_a);
    reversed.push(start_b);
    reversed.extend(completion_b);
    reversed.extend(completion_events(&plan_a));

    for events in [forward, reversed] {
        let mut state = realm_config_state();
        for event in events {
            state.apply(&event).unwrap();
        }
        let config = transition_config(&state);
        let activation = config
            .activation(&plan_a.strategy_id, 0)
            .expect("activation");
        assert_eq!(activation.activation_epoch, 2);
        assert_eq!(activation.candidate_map_epoch, plan_a.target_map_epoch);
    }
}

#[test]
fn map_conflict_closed() {
    // Two divergent maps at one epoch keep the epoch unusable, both retained.
    let mut state = realm_config_state();
    for (event_seed, origin, seeds) in [(60u8, node(1), &[1u8, 2][..]), (61, node(2), &[3][..])] {
        state
            .apply(&realm_config_event(
                event_seed,
                origin,
                1,
                AdminDocumentClock::default(),
                AdminDocumentOperation::CandidateMapPublished {
                    map: map_with(1, seeds),
                },
            ))
            .unwrap();
    }

    let config = transition_config(&state);
    assert_eq!(config.candidate_maps.len(), 2);
    assert!(config.candidate_map(1).is_none());
    assert!(state.materialized_candidate_maps().is_empty());
}

#[test]
fn activation_init_buckets() {
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let mut state = realm_config_state();
    for event in transition_events(&plan).iter().take(4) {
        state.apply(event).unwrap();
    }

    let config = transition_config(&state);
    assert_eq!(config.placement_activations.len(), 2);
    for shard in 0..2 {
        let activation = config
            .activation(&plan.strategy_id, shard)
            .expect("bucket activated");
        assert_eq!(activation.activation_epoch, 1);
        assert_eq!(activation.candidate_map_epoch, 1);
        assert_eq!(activation.transition_id, None);
    }
}

#[test]
fn proof_admission_forgery() {
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let mut state = realm_config_state();
    for event in transition_events(&plan) {
        state.apply(&event).unwrap();
    }
    let submit = |proof: CompletionProof, origin: NodeId, event_seed: u8| {
        realm_config_event(
            event_seed,
            origin,
            1,
            AdminDocumentClock::default(),
            AdminDocumentOperation::TransitionProofSubmitted {
                transition_id: plan.transition_id,
                strategy_id: plan.strategy_id,
                proof,
            },
        )
    };

    // A proof relayed by anyone but its holder never enters the record.
    assert_eq!(
        state.apply(&submit(proof_for(&plan, 0, 3), node(1), 70)),
        Err(AdminDocumentError::TransitionOriginMismatch)
    );
    // A tampered epoch invalidates the signature over the claim.
    let mut retargeted = proof_for(&plan, 0, 3);
    retargeted.target_map_epoch = 9;
    assert_eq!(
        state.apply(&submit(retargeted, node(3), 71)),
        Err(AdminDocumentError::InvalidTransitionProof)
    );
    // So does a signature made by another node key.
    let mut forged = proof_for(&plan, 0, 4);
    forged.holder = node(3);
    assert_eq!(
        state.apply(&submit(forged, node(3), 72)),
        Err(AdminDocumentError::InvalidTransitionProof)
    );

    let config = transition_config(&state);
    assert!(config.placement_transitions[0].proofs.is_empty());
}

#[test]
fn duplicate_proof_idempotent() {
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let mut state = realm_config_state();
    for event in transition_events(&plan) {
        state.apply(&event).unwrap();
    }
    let first = realm_config_event(
        73,
        node(3),
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::TransitionProofSubmitted {
            transition_id: plan.transition_id,
            strategy_id: plan.strategy_id,
            proof: proof_for(&plan, 0, 3),
        },
    );
    let mut resent = first.clone();
    resent.event_id = Ulid::from_bytes([74; 16]);
    resent.origin_seq = 2;

    state.apply(&first).unwrap();
    assert_eq!(state.apply(&first), Ok(AdminApplyStatus::Duplicate));
    state.apply(&resent).unwrap();

    let config = transition_config(&state);
    assert_eq!(config.placement_transitions[0].proofs.len(), 1);
}

#[test]
fn activation_advances_completion() {
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let mut state = realm_config_state();
    for event in transition_events(&plan)
        .into_iter()
        .chain(completion_events(&plan))
    {
        state.apply(&event).unwrap();
    }

    let config = transition_config(&state);
    let cut = config.activation(&plan.strategy_id, 0).expect("bucket 0");
    assert_eq!(cut.candidate_map_epoch, 2);
    assert_eq!(cut.activation_epoch, 2);
    assert_eq!(cut.transition_id, None);

    // Bucket 1 has no barrier or proof, so it stays where it was and keeps
    // naming the transition still working on it.
    let pending = config.activation(&plan.strategy_id, 1).expect("bucket 1");
    assert_eq!(pending.candidate_map_epoch, 1);
    assert_eq!(pending.activation_epoch, 1);
    assert_eq!(pending.transition_id, Some(plan.transition_id));

    let transition = &config.placement_transitions[0];
    assert_eq!(transition.completed.len(), 1);
    assert_eq!(transition.completed[0].bucket, 0);
    assert_eq!(
        transition.completed[0].completed_at_ms,
        Ulid::from_bytes([53; 16]).timestamp_ms()
    );
    assert!(!transition.is_terminal());
}

#[test]
fn advance_ignores_order() {
    // Every replica reduces the same set into the same activations, whatever
    // order the events arrive in.
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let events: Vec<AdminDocumentEvent> = transition_events(&plan)
        .into_iter()
        .chain(completion_events(&plan))
        .collect();
    let mut forward = realm_config_state();
    for event in &events {
        forward.apply(event).unwrap();
    }
    let mut permuted = realm_config_state();
    for index in [8, 3, 6, 1, 7, 0, 5, 4, 2] {
        permuted.apply(&events[index]).unwrap();
    }

    let expected = transition_config(&forward);
    let actual = transition_config(&permuted);
    assert_eq!(expected.placement_activations, actual.placement_activations);
    assert_eq!(expected.placement_transitions, actual.placement_transitions);
    assert_eq!(expected.candidate_maps, actual.candidate_maps);
}

#[test]
fn abort_keeps_buckets() {
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let mut state = realm_config_state();
    for event in transition_events(&plan)
        .into_iter()
        .chain(completion_events(&plan))
    {
        state.apply(&event).unwrap();
    }
    state
        .apply(&realm_config_event(
            80,
            node(1),
            6,
            AdminDocumentClock::default(),
            AdminDocumentOperation::ConfigTransitionAborted {
                transition_id: plan.transition_id,
            },
        ))
        .unwrap();

    let config = transition_config(&state);
    let transition = &config.placement_transitions[0];
    assert!(matches!(transition.status, TransitionStatus::Aborted));
    assert!(transition.is_terminal());
    // The cut bucket stays cut; the un-cut one keeps its old activation.
    assert_eq!(
        config
            .activation(&plan.strategy_id, 0)
            .unwrap()
            .candidate_map_epoch,
        2
    );
    assert_eq!(
        config
            .activation(&plan.strategy_id, 1)
            .unwrap()
            .candidate_map_epoch,
        1
    );
    assert_eq!(
        config
            .activation(&plan.strategy_id, 1)
            .unwrap()
            .transition_id,
        None
    );
}

#[test]
fn late_proof_completes() {
    // A proof that lands after the abort completes its bucket anyway: reduction cannot depend on arrival
    // order, so an abort stops the executors rather than un-making a hand-off every target proved.
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let abort = realm_config_event(
        81,
        node(1),
        6,
        AdminDocumentClock::default(),
        AdminDocumentOperation::ConfigTransitionAborted {
            transition_id: plan.transition_id,
        },
    );
    let completion = completion_events(&plan);
    let mut interleaved = realm_config_state();
    for event in transition_events(&plan)
        .iter()
        .chain(completion.iter().take(3))
        .chain(std::iter::once(&abort))
        .chain(completion.iter().skip(3))
    {
        interleaved.apply(event).unwrap();
    }

    let config = transition_config(&interleaved);
    let transition = &config.placement_transitions[0];
    assert!(matches!(transition.status, TransitionStatus::Aborted));
    assert!(transition.completion(0).is_some());
    assert_eq!(
        config
            .activation(&plan.strategy_id, 0)
            .expect("bucket 0")
            .candidate_map_epoch,
        2
    );

    // The bucket the abort caught mid-flight keeps its old activation.
    assert_eq!(
        config
            .activation(&plan.strategy_id, 1)
            .expect("bucket 1")
            .candidate_map_epoch,
        1
    );

    let mut abort_last = realm_config_state();
    for event in transition_events(&plan)
        .iter()
        .chain(completion.iter())
        .chain(std::iter::once(&abort))
    {
        abort_last.apply(event).unwrap();
    }
    assert_eq!(transition_config(&abort_last), config);
}

#[test]
fn prune_keeps_advances() {
    // Released records must remain in the reduced chain so replay preserves their cutovers
    // instead of regressing buckets to the old map.
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let mut state = realm_config_state();
    for event in transition_events(&plan)
        .into_iter()
        .chain(completion_events(&plan))
    {
        state.apply(&event).unwrap();
    }
    // Only a record whose every bucket cut over is terminal, so bucket one
    // has to finish before the release can be observed at all.
    for (event_seed, seed, op) in [
        (
            60u8,
            1u8,
            AdminDocumentOperation::TransitionBarrierReported {
                transition_id: plan.transition_id,
                bucket: 1,
                reported_by: node(1),
                frontier: vec![1],
            },
        ),
        (
            61,
            2,
            AdminDocumentOperation::TransitionBarrierReported {
                transition_id: plan.transition_id,
                bucket: 1,
                reported_by: node(2),
                frontier: vec![2],
            },
        ),
        (
            62,
            3,
            AdminDocumentOperation::TransitionProofSubmitted {
                transition_id: plan.transition_id,
                strategy_id: plan.strategy_id,
                proof: proof_for(&plan, 1, 3),
            },
        ),
        (
            63,
            4,
            AdminDocumentOperation::TransitionProofSubmitted {
                transition_id: plan.transition_id,
                strategy_id: plan.strategy_id,
                proof: proof_for(&plan, 1, 4),
            },
        ),
    ] {
        state
            .apply(&realm_config_event(
                event_seed,
                node(seed),
                3,
                AdminDocumentClock::default(),
                op,
            ))
            .unwrap();
    }
    // Release additionally needs every departing holder's drain report.
    for (event_seed, seed, bucket) in [(64u8, 1u8, 0u32), (65, 2, 0), (66, 1, 1), (67, 2, 1)] {
        state
            .apply(&realm_config_event(
                event_seed,
                node(seed),
                4 + u64::from(bucket),
                AdminDocumentClock::default(),
                AdminDocumentOperation::TransitionDrainReported {
                    transition_id: plan.transition_id,
                    bucket,
                    reported_by: node(seed),
                },
            ))
            .unwrap();
    }
    let live = transition_config(&state);
    assert_eq!(live.placement_transitions.len(), 1);
    assert!(live.placement_transitions[0].is_terminal());

    let mut pruned = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    overlay_placement(&mut pruned, &state, u64::MAX);
    assert!(pruned.placement_transitions.is_empty());
    assert_eq!(pruned.placement_activations, live.placement_activations);

    // Re-materializing from scratch reproduces the pruned view exactly, so
    // the record's absence is stable rather than a one-time loss.
    let mut again = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    overlay_placement(&mut again, &state, u64::MAX);
    assert_eq!(again, pruned);
    // The bucket that cut over still names its target map, and that map
    // survives the prune because an activation references it.
    assert_eq!(
        pruned
            .activation(&plan.strategy_id, 0)
            .expect("bucket 0")
            .candidate_map_epoch,
        2
    );
    assert!(pruned.candidate_map(2).is_some());
}

#[test]
fn drops_unreferenced_maps() {
    // A map no activation selects from and no retained transition targets is unreachable - unless it is
    // the newest, which the next transition would name.
    let plan = transition_plan(&[1, 2], &[3, 4]);
    let mut state = realm_config_state();
    for event in transition_events(&plan) {
        state.apply(&event).unwrap();
    }
    state
        .apply(&realm_config_event(
            90,
            node(1),
            6,
            AdminDocumentClock::default(),
            AdminDocumentOperation::CandidateMapPublished {
                map: map_with(3, &[1, 4]),
            },
        ))
        .unwrap();

    let config = transition_config(&state);
    assert!(config.candidate_map(1).is_some(), "activated");
    assert!(config.candidate_map(2).is_some(), "targeted in flight");
    assert!(config.candidate_map(3).is_some(), "newest");

    // Aborting frees the target map: nothing selects from epoch two any more.
    state
        .apply(&realm_config_event(
            91,
            node(1),
            7,
            AdminDocumentClock::default(),
            AdminDocumentOperation::ConfigTransitionAborted {
                transition_id: plan.transition_id,
            },
        ))
        .unwrap();
    let config = transition_config(&state);
    assert!(config.placement_transitions.is_empty());
    assert!(config.candidate_map(2).is_none());
    assert!(config.candidate_map(1).is_some());
    assert!(config.candidate_map(3).is_some());
}

/// Reduces complete turnovers of bucket zero one after the other, at injected times.
struct Turnovers {
    state: AdminDocumentState,
    now_ms: u64,
    epoch: u64,
}

impl Turnovers {
    const GRACE_MS: u64 = 1_000;

    /// The bucket at its `first` holders under map one.
    fn new(first: &[u8]) -> Self {
        let mut turnovers = Self {
            state: realm_config_state(),
            now_ms: 10_000,
            epoch: 1,
        };
        let strategy = transition_strategy();
        let strategy_id = strategy.strategy_id;
        turnovers.report(
            1,
            AdminDocumentOperation::PlacementStrategyUpserted { strategy },
        );
        turnovers.publish(1, first);
        turnovers.report(
            1,
            AdminDocumentOperation::ConfigActivationsInitialized {
                strategy_id,
                candidate_map_epoch: 1,
            },
        );
        turnovers
    }

    fn report(&mut self, origin: u8, op: AdminDocumentOperation) {
        self.now_ms += 1;
        let event_id = Ulid::from_parts(self.now_ms, u128::from(origin));
        (self
            .state
            .apply_operation(&actor(node(origin)), op, event_id))
        .expect("the report applies");
    }

    fn publish(&mut self, epoch: u64, holders: &[u8]) {
        let mut map = map_with(epoch, holders);
        map.selectors[0].replica_count = None;
        self.report(1, AdminDocumentOperation::CandidateMapPublished { map });
    }

    /// Moves the bucket from every `old` holder to the `new` ones under transition `id`.
    fn turn_over(&mut self, id: Ulid, old: &[u8], new: &[u8]) {
        let mut plan = transition_plan(old, new);
        plan.transition_id = id;
        plan.buckets.truncate(1);
        plan.buckets[0].predecessor_epoch = self.epoch;
        plan.target_map_epoch = self.epoch + 1;
        plan.limits.grace_ms = Self::GRACE_MS;
        self.publish(plan.target_map_epoch, new);
        self.report(
            1,
            AdminDocumentOperation::ConfigTransitionStarted { plan: plan.clone() },
        );
        for seed in old {
            self.report(
                *seed,
                AdminDocumentOperation::TransitionBarrierReported {
                    transition_id: id,
                    bucket: 0,
                    reported_by: node(*seed),
                    frontier: vec![*seed],
                },
            );
        }
        let transitions = self.state.materialized_transitions();
        let started = (transitions.iter()).find(|entry| entry.plan.transition_id == id);
        let barrier_digest = started.expect("the plan reduces").barrier_digest(0);
        for seed in new {
            let claim = ProofClaim {
                realm_id: realm_id(),
                transition_id: id,
                strategy_id: plan.strategy_id,
                bucket: 0,
                old_activation_epoch: self.epoch,
                target_map_epoch: plan.target_map_epoch,
                barrier_digest,
                checkpoint_root: [7; 32],
                holder: node(*seed),
            };
            self.report(
                *seed,
                AdminDocumentOperation::TransitionProofSubmitted {
                    transition_id: id,
                    strategy_id: plan.strategy_id,
                    proof: claim.sign(&secret(*seed)),
                },
            );
        }
        self.epoch += 1;
    }

    fn drain(&mut self, id: Ulid, seed: u8) {
        self.report(
            seed,
            AdminDocumentOperation::TransitionDrainReported {
                transition_id: id,
                bucket: 0,
                reported_by: node(seed),
            },
        );
    }

    /// Node `seed` reports that its history in the bucket ends with change `number`.
    fn leave(&mut self, id: Ulid, seed: u8, number: u64) {
        let limit = postcard::to_allocvec(&history_end(seed, number)).unwrap();
        self.report(
            seed,
            AdminDocumentOperation::TransitionDrainCounted {
                transition_id: id,
                bucket: 0,
                reported_by: node(seed),
                limit,
            },
        );
    }

    /// The limits of the bucket, checked to be the only ones.
    fn limits(&self) -> BTreeMap<NodeId, DrainLimit> {
        let mut limits = self.state.drain_limits();
        assert!(limits.iter().all(|(bucket, _)| *bucket == moved_bucket()));
        limits.pop().map(|(_, limits)| limits).unwrap_or_default()
    }

    fn config(&self) -> RealmConfigDocument {
        let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
        overlay_placement(&mut config, &self.state, self.now_ms);
        config
    }

    /// The members of the bucket now, checked to be its only publishers.
    fn members(&self) -> BTreeSet<NodeId> {
        let membership = bucket_membership(&self.config(), &moved_bucket(), self.now_ms);
        assert_eq!(membership.members, membership.publishers);
        membership.members.into_iter().collect()
    }
}

fn history_end(seed: u8, number: u64) -> DrainLimit {
    let mut last = irokle::ActorClock::new();
    last.observe(irokle::ActorId::from_bytes([seed; 32]), number);
    DrainLimit {
        genesis: irokle::OpId::from_bytes([1; 32]),
        last,
    }
}

fn moved_bucket() -> PlacementRef {
    PlacementRef {
        strategy_id: transition_strategy().strategy_id,
        shard: 0,
    }
}

fn nodes_of(seeds: &[u8]) -> BTreeSet<NodeId> {
    seeds.iter().map(|seed| node(*seed)).collect()
}

#[test]
fn turnovers_stay_bounded() {
    // Node 2 fences the first turnover and never answers again. However many follow, the members
    // are the holders, the ones still inside their grace, and that one node.
    let sets: [&[u8]; 7] = [
        &[1, 2],
        &[3, 4],
        &[5, 6],
        &[1, 3],
        &[4, 5],
        &[6, 1],
        &[3, 4],
    ];
    let mut turnovers = Turnovers::new(sets[0]);
    for (index, pair) in sets.windows(2).enumerate() {
        let (old, new) = (pair[0], pair[1]);
        let id = Ulid::from_parts(turnovers.now_ms, 0);
        turnovers.turn_over(id, old, new);

        let config = turnovers.config();
        let holders = resolve_shard_holders(&config, &moved_bucket());
        assert_eq!(holders.into_iter().collect::<BTreeSet<_>>(), nodes_of(new));
        let graced: BTreeSet<NodeId> = [old, new, &[2][..]]
            .into_iter()
            .flat_map(nodes_of)
            .collect();
        assert_eq!(turnovers.members(), graced, "turnover {index}");

        for seed in old.iter().filter(|seed| **seed != 2) {
            turnovers.drain(id, *seed);
        }
        assert_eq!(turnovers.members(), graced, "the grace still runs");
        turnovers.now_ms += Turnovers::GRACE_MS;
        let left: BTreeSet<NodeId> = [new, &[2][..]].into_iter().flat_map(nodes_of).collect();
        assert_eq!(turnovers.members(), left, "turnover {index}");
        // Only the record that waits for node 2 is kept. The maps are its target, the current one
        // and the first, which the bucket that never moved still selects from.
        let config = turnovers.config();
        assert_eq!(config.placement_transitions.len(), 1);
        let maps: BTreeSet<u64> = config.candidate_maps.iter().map(|map| map.epoch).collect();
        assert_eq!(maps, BTreeSet::from([1, 2, turnovers.epoch]));
    }
}

#[test]
fn dropped_holders_leave() {
    // A realm that begins its histories anew leaves nodes 2 and 4 out. Node 2 never reported that it
    // left the bucket, and node 4 holds it now. The finished turnover counts all the same.
    let mut turnovers = Turnovers::new(&[1, 2]);
    let id = Ulid::from_parts(turnovers.now_ms, 0);
    turnovers.turn_over(id, &[1, 2], &[3, 4]);
    turnovers.drain(id, 1);
    turnovers.now_ms += Turnovers::GRACE_MS;
    assert_eq!(turnovers.members(), nodes_of(&[2, 3, 4]));
    let dot = AdminDocumentDot {
        event_id: Ulid::from_parts(turnovers.now_ms, 9),
        origin_node_id: node(1),
        origin_seq: 99,
    };
    turnovers.state.drop_holders(&nodes_of(&[2, 4]), dot);
    assert_eq!(turnovers.members(), nodes_of(&[3]));
    let read = read_holder_sets(&turnovers.config(), &moved_bucket());
    assert_eq!(read, Ok(vec![node(3)]));
}

#[test]
fn earlier_id_succeeds() {
    // The issuers' clocks differ, so a second turnover may carry the smaller id. It follows the
    // first one all the same: its holders get the bucket the first ones report drained.
    let mut turnovers = Turnovers::new(&[1, 2]);
    let (first, second) = (Ulid::from_parts(9_000, 0), Ulid::from_parts(8_000, 0));
    turnovers.turn_over(first, &[1, 2], &[3, 4]);
    turnovers.turn_over(second, &[3, 4], &[5, 6]);
    let config = turnovers.config();
    let record = config.transition(&second).expect("the grace keeps it");
    assert!(record.completion(0).is_some());
    let holders = resolve_shard_holders(&config, &moved_bucket());
    assert_eq!(
        holders.into_iter().collect::<BTreeSet<_>>(),
        nodes_of(&[5, 6])
    );
    // The departing holders close the epoch they held, which must not be the one writes use now.
    let closed = record.plan.buckets[0].predecessor_epoch;
    assert!(write_generation(&config, &moved_bucket()).is_some_and(|epoch| epoch > closed));
}

// What a leaving node reported is known after the config dropped the transition. The number of the
// first time does not hold the node back once it has the bucket again, nor while it leaves anew.
#[test]
fn limits_outlast_release() {
    let ids = [1, 2, 3].map(|id| Ulid::from_parts(9_000 + id, 0));
    let mut turnovers = Turnovers::new(&[1, 2]);
    turnovers.turn_over(ids[0], &[1, 2], &[2, 3]);
    assert_eq!(turnovers.limits(), BTreeMap::new(), "nobody reported yet");
    turnovers.leave(ids[0], 1, 5);
    turnovers.now_ms += Turnovers::GRACE_MS;
    assert!(turnovers.config().placement_transitions.is_empty());
    let first = BTreeMap::from([(node(1), history_end(1, 5))]);
    assert_eq!(turnovers.limits(), first);

    turnovers.turn_over(ids[1], &[2, 3], &[1, 2]);
    assert_eq!(turnovers.limits(), BTreeMap::new());
    turnovers.leave(ids[1], 3, 7);
    let third = BTreeMap::from([(node(3), history_end(3, 7))]);
    assert_eq!(turnovers.limits(), third);

    turnovers.turn_over(ids[2], &[1, 2], &[2, 3]);
    assert_eq!(turnovers.limits(), BTreeMap::new());
    turnovers.leave(ids[2], 1, 9);
    let again = BTreeMap::from([(node(1), history_end(1, 9))]);
    assert_eq!(turnovers.limits(), again);
}

// A report without a number, as earlier releases stored it, still ends the retention. It sets no
// limit, and a report to a transition that lost against a rival of the same epoch sets none either.
#[test]
fn only_numbers_limit() {
    let (won, lost) = (Ulid::from_parts(8_000, 0), Ulid::from_parts(9_000, 0));
    let mut turnovers = Turnovers::new(&[1, 2]);
    turnovers.turn_over(won, &[1, 2], &[2, 3]);
    turnovers.epoch -= 1;
    turnovers.turn_over(lost, &[1, 2], &[2, 3]);
    turnovers.leave(lost, 1, 5);
    assert_eq!(turnovers.limits(), BTreeMap::new());

    turnovers.drain(won, 1);
    turnovers.now_ms += Turnovers::GRACE_MS;
    assert_eq!(turnovers.members(), nodes_of(&[2, 3]));
    assert_eq!(turnovers.limits(), BTreeMap::new());
}
