//! Tests placement transition steps: successors, single issuers, eviction order and closes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::placement::fence;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::reducer::placement::overlay_placement;
use std::path::Path;

use aruna_core::alpn::Alpn;
use aruna_core::document::{DocumentEffect, DocumentNetEvent, DocumentSyncPublish, DocumentTarget};
use aruna_core::effects::{Effect, NetEffect, StorageEffect};
use aruna_core::events::{Event, NetEvent, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::placement::record::PlacementStrategy;
use aruna_core::structs::placement::transition::{
    BucketBarrier, BucketCompletion, BucketDrain, BucketPlan, PlacementActivation, TransitionPlan,
};
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_p2p::shard_manifest::{
    close_shard_stream, read_manifest_request, write_manifest, write_rejection,
};
use aruna_p2p::streams::BiStream;
use aruna_p2p::{InboundEventHandler, NetHandle};
use aruna_storage::scan::iter_prefix_page;
use irokle::storage::Storage as _;
use tempfile::tempdir;
use ulid::Ulid;

use super::*;
use crate::realm::load_config::config_unavailable;
use crate::shard::incoming::{ManifestAnswer, ServeManifestOperation};
use crate::sync::outbox::batches::publish_from_outbox;
use aruna_runner::driver::{DriverContext, drive};
use byteview::ByteView;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn actor(realm_id: RealmId, node_id: NodeId) -> Actor {
    Actor {
        node_id,
        user_id: UserId::nil(realm_id),
        realm_id,
    }
}

fn context() -> Arc<DriverContext> {
    Arc::new(DriverContext {
        storage_handle: aruna_storage::storage::memory::MemoryStorage::open(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    })
}

/// A drain consults the eviction journal through the net handle, so a
/// context without one never exercises that gate.
async fn net_context(root: &Path) -> (Arc<DriverContext>, NetHandle) {
    net_over(root, aruna_storage::storage::memory::MemoryStorage::open()).await
}

/// A net over existing storage, with an eviction journal of its own under `root`.
async fn net_over(
    root: &Path,
    storage_handle: aruna_storage::storage::handle::StorageHandle,
) -> (Arc<DriverContext>, NetHandle) {
    let net_handle = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            sync_storage_path: Some(root.join("document-sync")),
            ..NetConfig::default()
        },
        storage_handle.clone(),
    )
    .await
    .unwrap();
    let context = Arc::new(DriverContext {
        storage_handle,
        net_handle: Some(net_handle.clone()),
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    (context, net_handle)
}

/// One journalled eviction whose re-emitted row would land on `placement`,
/// authored locally so the decoder keeps it.
fn local_eviction(net_handle: &NetHandle, placement: PlacementRef) -> irokle::TopicEviction {
    let event_id = Ulid::from_bytes([44; 16]);
    let event = aruna_core::document::DocumentEvent::Delete {
        event_id,
        target: DocumentTarget::MetadataDocumentLifecycle {
            document_id: event_id,
        },
        change: aruna_core::document::DocumentChange {
            base: None,
            current: aruna_core::document::DocumentSyncRevision {
                generation: 0,
                event_id,
                actor: node(1),
                updated_at_ms: 1,
            },
            kind: aruna_core::document::DocumentChangeKind::Delete,
            placement,
        },
    };
    let topic_id = irokle::TopicId::from_bytes([44; 32]);
    let author = net_handle.document_sync_node().peer_id();
    irokle::TopicEviction {
        topic_id,
        losing_genesis: irokle::OpId::from_bytes([45; 32]),
        winning_genesis: irokle::OpId::from_bytes([46; 32]),
        evicted: vec![irokle::EvictedOp {
            op_id: irokle::OpId::from_bytes([47; 32]),
            actor_id: irokle::actor_id_for(topic_id, author),
            author,
            actor_seq: 2,
            payload: irokle::TopicPayload::Event(
                irokle::EventEnvelope::encode_event(&event).expect("the event encodes"),
            ),
        }],
    }
}

fn strategy(seed: u8, name: &str) -> PlacementStrategy {
    PlacementStrategy {
        strategy_id: Ulid::from_bytes([seed; 16]),
        name: name.to_string(),
        replica_count: Some(1),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 4,
    }
}

/// Map epoch one freezes the first strategy only; the second is created
/// after it, so nothing in the realm carries its frozen selector.
fn late_strategy_config(realm_id: RealmId) -> (RealmConfigDocument, Ulid) {
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    for seed in [1u8, 2] {
        document.ensure_node(node(seed), RealmNodeKind::Management);
    }
    document.strategies.push(strategy(5, "first"));
    document.default_strategy_id = Some(document.strategies[0].strategy_id);
    document.snapshot_candidate_map();
    let late = strategy(6, "late");
    document.strategies.push(late.clone());
    (document, late.strategy_id)
}

async fn store_config(context: &DriverContext, document: &RealmConfigDocument) {
    let target = DocumentTarget::RealmConfig {
        realm_id: document.realm_id,
    };
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: target.storage_keyspace(),
            key: target.storage_key(),
            value: document
                .to_bytes(&actor(document.realm_id, node(1)))
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn load_config(context: &Arc<DriverContext>, realm_id: RealmId) -> RealmConfigDocument {
    drive(GetConfigOperation::new(realm_id), context)
        .await
        .inspect_err(config_unavailable)
        .expect("the realm config is stored")
}

#[tokio::test]
async fn late_strategy_mapped() {
    // One pass publishes the successor map and activates from it: leaving
    // the activation to the retry interval strands the work for a restart.
    let context = context();
    let realm_id = RealmId::from_bytes([61; 32]);
    let (document, late) = late_strategy_config(realm_id);
    store_config(&context, &document).await;
    assert!(
        document
            .candidate_map(1)
            .expect("epoch one is usable")
            .selector(&late)
            .is_none()
    );

    let issuer = map_publisher(&document)
        .expect("a management issuer")
        .to_string();
    let publisher = [node(1), node(2)]
        .into_iter()
        .find(|candidate| candidate.to_string() == issuer)
        .expect("the issuer is a configured node");
    assert!(
        drive(
            ProcessTransitionsOperation::new(realm_id, publisher, Arc::new(document.clone())),
            &context
        )
        .await
        .unwrap()
    );

    // One successor map, carrying the missing frozen selector, plus every
    // activation it unblocks.
    let published = load_config(&context, realm_id).await;
    assert_eq!(published.newest_map_epoch(), Some(2));
    assert!(
        published
            .candidate_map(2)
            .expect("the successor is usable")
            .selector(&late)
            .is_some()
    );
    for shard in 0..4 {
        assert_eq!(
            published
                .activation(&late, shard)
                .map(|activation| activation.candidate_map_epoch),
            Some(2),
            "the publishing pass must activate from its own successor map"
        );
    }

    // Repeating the pass publishes no further epoch.
    drive(
        ProcessTransitionsOperation::new(realm_id, publisher, Arc::new(published.clone())),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(
        load_config(&context, realm_id).await.newest_map_epoch(),
        Some(2)
    );
}

#[tokio::test]
async fn terminal_starts_successor() {
    // A second join published during an active expansion must wait, then
    // start exactly one successor against the newest map.
    let context = context();
    let realm_id = RealmId::from_bytes([63; 32]);
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    document.ensure_node(node(1), RealmNodeKind::Management);
    let mut expansion = strategy(7, "everywhere");
    expansion.replica_count = None;
    expansion.shard_count = 1;
    document.strategies.push(expansion.clone());
    document.default_strategy_id = Some(expansion.strategy_id);
    assert_eq!(document.snapshot_candidate_map(), 1);

    document.ensure_node(node(2), RealmNodeKind::Management);
    document.candidate_maps.push(document.freeze_map(2));
    let previous_id = Ulid::from_bytes([8; 16]);
    let previous = plan_transition(
        &document,
        TransitionRequest {
            transition_id: previous_id,
            strategy_id: expansion.strategy_id,
            buckets: Vec::new(),
            target_map_epoch: 2,
            limits: Default::default(),
            created_by: node(1),
            created_at_ms: 1,
        },
    )
    .unwrap();
    document
        .placement_transitions
        .push(PlacementTransition::new(previous));
    document.ensure_node(node(3), RealmNodeKind::Management);
    document.candidate_maps.push(document.freeze_map(3));
    store_config(&context, &document).await;

    let issuer = [node(1), node(2), node(3)]
        .into_iter()
        .find(|candidate| {
            candidate.to_string() == map_publisher(&document).expect("a management issuer")
        })
        .expect("the issuer is a configured node");
    assert!(
        !drive(
            ExpansionsOperation::new(realm_id, issuer, Arc::new(document.clone())),
            &context
        )
        .await
        .unwrap()
    );
    assert_eq!(
        load_config(&context, realm_id)
            .await
            .placement_transitions
            .len(),
        1
    );

    document.placement_transitions[0]
        .completed
        .push(BucketCompletion {
            bucket: 0,
            completed_at_ms: 1,
        });
    let activation = document
        .placement_activations
        .first_mut()
        .expect("the first map activated the bucket");
    activation.activation_epoch = 2;
    activation.candidate_map_epoch = 2;
    activation.transition_id = None;
    store_config(&context, &document).await;

    assert!(
        drive(
            ExpansionsOperation::new(realm_id, issuer, Arc::new(document.clone())),
            &context
        )
        .await
        .unwrap()
    );
    let started = load_config(&context, realm_id).await;
    let successors: Vec<_> = started
        .placement_transitions
        .iter()
        .filter(|transition| transition.plan.transition_id != previous_id)
        .collect();
    assert_eq!(successors.len(), 1);
    assert_eq!(successors[0].plan.target_map_epoch, 3);
    let bucket = successors[0]
        .plan
        .bucket_plan(0)
        .expect("the successor covers the expanded bucket");
    assert_eq!(bucket.old_holders.len(), 2);
    assert_eq!(bucket.target_holders.len(), 3);
    assert!(bucket.target_holders.contains(&node(2)));
    assert!(bucket.target_holders.contains(&node(3)));

    assert!(
        !drive(
            ExpansionsOperation::new(realm_id, issuer, Arc::new(started.clone())),
            &context
        )
        .await
        .unwrap()
    );
    assert_eq!(
        load_config(&context, realm_id)
            .await
            .placement_transitions
            .len(),
        2
    );
}

#[tokio::test]
async fn one_issuer_publishes() {
    // Every Management node reconciles, but only the deterministic issuer
    // may publish: a rival value at one epoch makes it unusable forever.
    let context = context();
    let realm_id = RealmId::from_bytes([62; 32]);
    let (document, _late) = late_strategy_config(realm_id);
    store_config(&context, &document).await;

    let issuer = map_publisher(&document)
        .expect("a management issuer")
        .to_string();
    let other = [node(1), node(2)]
        .into_iter()
        .find(|candidate| candidate.to_string() != issuer)
        .expect("two management nodes");

    assert!(
        drive(
            ProcessTransitionsOperation::new(realm_id, other, Arc::new(document.clone())),
            &context
        )
        .await
        .unwrap()
    );
    assert_eq!(
        load_config(&context, realm_id).await.newest_map_epoch(),
        Some(1)
    );
}

/// Whether a pass of the node with this seed finds a step that has something to do.
fn finds_step(config: &RealmConfigDocument, seed: u8, now_ms: u64) -> bool {
    let (realm_id, local) = (config.realm_id, node(seed));
    let mut pass = ProcessTransitionsOperation::new(realm_id, local, Arc::new(config.clone()));
    pass.now_ms = now_ms;
    pass.plan_work();
    if !pass.steps.is_empty() {
        return true;
    }
    let work = std::mem::take(&mut pass.work);
    work.into_iter().any(|work| match work {
        BucketWork::Drain(..) => true,
        BucketWork::Barrier(index, placement) => {
            let transition = pass.transition(index).unwrap();
            let step = BarrierStepOperation::new(realm_id, local, &transition, &placement).first();
            matches!(step, Ok(Next::Call(_)))
        }
        BucketWork::Completion(index, placement) => {
            let transition = pass.transition(index).unwrap();
            let step =
                CompletionStepOperation::new(realm_id, local, &transition, &placement).first();
            matches!(step, Ok(Next::Call(_)))
        }
    })
}

// At each stage of a transition exactly those nodes owe a step whose pass finds one, so nobody is
// woken for nothing. Holders 1 and 2 hand both buckets to 3 and 4, one bucket after the other.
#[test]
fn owed_steps_found() {
    let realm_id = RealmId::from_bytes([3; 32]);
    let strategy_id = Ulid::from_parts(1, 1);
    let bucket = |bucket: u32| BucketPlan {
        bucket,
        old_holders: vec![node(1), node(2)],
        target_holders: vec![node(3), node(4)],
        predecessor_epoch: 1,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.placement_activations = (0..2)
        .map(|shard| PlacementActivation {
            strategy_id,
            shard,
            activation_epoch: 1,
            candidate_map_epoch: 1,
            transition_id: None,
        })
        .collect();
    config.placement_transitions = vec![PlacementTransition::new(TransitionPlan {
        transition_id: Ulid::from_parts(1, 2),
        strategy_id,
        buckets: vec![bucket(0), bucket(1)],
        target_map_epoch: 2,
        limits: TransitionLimits {
            max_incomplete_buckets: 1,
            grace_ms: 1_000,
        },
        created_by: node(1),
        created_at_ms: 1,
    })];
    let check = |config: &RealmConfigDocument, now_ms: u64, expected: &[u8]| {
        let owing = |seed: &u8| owes_transition(config, node(*seed), now_ms);
        let finding = |seed: &u8| finds_step(config, *seed, now_ms);
        assert_eq!((1..=5).filter(owing).collect::<Vec<u8>>(), expected);
        assert_eq!((1..=5).filter(finding).collect::<Vec<u8>>(), expected);
    };
    check(&config, 0, &[1, 2]);
    let mut stale = config.clone();
    for activation in &mut stale.placement_activations {
        activation.activation_epoch = 2;
    }
    check(&stale, 0, &[]);

    for (seed, left) in [(1, &[2][..]), (2, &[3, 4])] {
        let barrier = BucketBarrier {
            bucket: 0,
            reported_by: node(seed),
            frontier: vec![seed],
        };
        config.placement_transitions[0].barriers.push(barrier);
        check(&config, 0, left);
    }
    for (seed, left) in [(3, &[4][..]), (4, &[])] {
        let transition = &mut config.placement_transitions[0];
        let claim = ProofClaim {
            realm_id,
            transition_id: transition.plan.transition_id,
            strategy_id,
            bucket: 0,
            old_activation_epoch: 1,
            target_map_epoch: 2,
            barrier_digest: transition.barrier_digest(0),
            checkpoint_root: [1; 32],
            holder: node(seed),
        };
        let proof = claim.sign(&iroh::SecretKey::from_bytes(&[seed; 32]));
        transition.proofs.push(proof);
        check(&config, 0, left);
    }

    config.placement_activations[0].activation_epoch = 2;
    config.placement_transitions[0]
        .completed
        .push(BucketCompletion {
            bucket: 0,
            completed_at_ms: 100,
        });
    check(&config, 1_099, &[1, 2]);
    config.placement_transitions[0].status = TransitionStatus::Aborted;
    check(&config, 1_099, &[]);
    check(&config, 1_100, &[1, 2]);
    config.placement_transitions[0].drained.push(BucketDrain {
        bucket: 0,
        reported_by: node(1),
    });
    check(&config, 1_100, &[2]);
}

/// Bucket zero handed from the local node to a peer, cut over and past its
/// grace, so the departing holder owes a drain report.
fn departing_config(realm_id: RealmId) -> (RealmConfigDocument, PlacementRef) {
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    document.ensure_node(node(1), RealmNodeKind::Server);
    document.ensure_node(node(2), RealmNodeKind::Server);
    document.strategies.push(strategy(5, "first"));
    document.default_strategy_id = Some(document.strategies[0].strategy_id);
    document.snapshot_candidate_map();
    let strategy_id = document.strategies[0].strategy_id;
    let placement = PlacementRef {
        strategy_id,
        shard: 0,
    };
    let mut transition =
        PlacementTransition::new(aruna_core::structs::placement::transition::TransitionPlan {
            transition_id: Ulid::from_bytes([8; 16]),
            strategy_id,
            buckets: vec![aruna_core::structs::placement::transition::BucketPlan {
                bucket: 0,
                old_holders: vec![node(1)],
                target_holders: vec![node(2)],
                predecessor_epoch: 1,
            }],
            target_map_epoch: 1,
            limits: aruna_core::structs::placement::transition::TransitionLimits {
                max_incomplete_buckets: 1,
                grace_ms: 0,
            },
            created_by: node(2),
            created_at_ms: 1,
        });
    transition.completed.push(
        aruna_core::structs::placement::transition::BucketCompletion {
            bucket: 0,
            completed_at_ms: 1,
        },
    );
    document.placement_transitions.push(transition);
    (document, placement)
}

async fn write_outbox_row(
    context: &DriverContext,
    placement: PlacementRef,
    generation: u64,
    seed: u8,
) -> Vec<u8> {
    let change = aruna_core::document::DocumentChange {
        base: None,
        current: aruna_core::document::DocumentSyncRevision {
            generation,
            event_id: Ulid::from_bytes([seed; 16]),
            actor: node(1),
            updated_at_ms: 1,
        },
        kind: aruna_core::document::DocumentChangeKind::Delete,
        placement,
    };
    let record = crate::sync::outbox::record::new_identified_record(
        Ulid::from_bytes([seed; 16]),
        node(1),
        DocumentTarget::MetadataDocumentLifecycle {
            document_id: Ulid::from_bytes([seed; 16]),
        },
        vec![node(2)],
        aruna_core::document::DocumentOutboxEvent::Delete { change },
        placement,
        false,
    )
    .fenced_at(generation);
    let (key_space, key, value) =
        crate::sync::outbox::record::outbox_write_entry(&record).expect("the row encodes");
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key: key.clone(),
            value,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    key.to_vec()
}

#[tokio::test]
async fn drain_fences_first() {
    // The close comes first, a predecessor-generation row blocks the
    // report, and a successor-generation row never does.
    let directory = tempdir().unwrap();
    let (context, _net_handle) = net_context(directory.path()).await;
    let realm_id = RealmId::from_bytes([64; 32]);
    let (document, placement) = departing_config(realm_id);
    let transition = &document.placement_transitions[0];
    let predecessor = write_outbox_row(&context, placement, 1, 21).await;
    write_outbox_row(&context, placement, 2, 22).await;

    let blocked = drive(
        DrainStepOperation::new(realm_id, transition, &placement, node(1)),
        &context,
    )
    .await
    .unwrap();
    assert!(
        matches!(blocked, StepPlan::Pending),
        "an undrained predecessor row blocks the report"
    );
    assert_eq!(closed_generation(&context, realm_id, &placement).await, 1);

    let delete = crate::sync::document_outbox::DeleteOutboxPlan {
        keys: vec![predecessor],
    };
    drive(aruna_core::row_plan::PlanOperation::new(delete), &context)
        .await
        .expect("the row is deleted");
    let reported = drive(
        DrainStepOperation::new(realm_id, transition, &placement, node(1)),
        &context,
    )
    .await
    .unwrap();
    assert!(
        matches!(
            reported,
            StepPlan::Ready(RealmPlacementMutation::ReportDrained { bucket: 0, .. })
        ),
        "a successor-generation row must not block the report"
    );
}

#[tokio::test]
async fn eviction_blocks_first() {
    // The eviction hand-off commits its rows before it releases the entry,
    // so a scan that ran first would pass a stream the hand-off then fills.
    let directory = tempdir().unwrap();
    let (context, net_handle) = net_context(directory.path()).await;
    let realm_id = RealmId::from_bytes([66; 32]);
    let (document, placement) = departing_config(realm_id);
    store_config(&context, &document).await;
    write_outbox_row(&context, placement, 1, 23).await;
    net_handle
        .consume_eviction(local_eviction(&net_handle, placement))
        .await
        .expect("the eviction is journalled");

    assert_eq!(
        drive(DrainBlockerOperation::new(&placement, 1), &context)
            .await
            .unwrap(),
        Some(DrainBlocker::Eviction),
        "the journal must be consulted before the outbox scan"
    );
}

#[tokio::test]
async fn eviction_scopes_bucket() {
    // A journalled eviction for another bucket must not stall this one.
    let directory = tempdir().unwrap();
    let (context, net_handle) = net_context(directory.path()).await;
    let realm_id = RealmId::from_bytes([67; 32]);
    let (document, placement) = departing_config(realm_id);
    store_config(&context, &document).await;
    let transition = &document.placement_transitions[0];
    let elsewhere = PlacementRef {
        strategy_id: placement.strategy_id,
        shard: 2,
    };
    net_handle
        .consume_eviction(local_eviction(&net_handle, elsewhere))
        .await
        .expect("the eviction is journalled");

    assert!(net_handle.eviction_pending(&elsewhere));
    let reported = drive(
        DrainStepOperation::new(realm_id, transition, &placement, node(1)),
        &context,
    )
    .await
    .unwrap();
    assert!(
        matches!(
            reported,
            StepPlan::Ready(RealmPlacementMutation::ReportDrained { bucket: 0, .. })
        ),
        "an unrelated bucket's eviction must not block the report"
    );
}

#[tokio::test]
async fn eviction_release_order() {
    // A genesis tie-break lost during the hand-off: the fence closes first, the journal
    // blocks the report, then its unfenced replacement rows do until they are delivered.
    let directory = tempdir().unwrap();
    let (context, net_handle) = net_context(directory.path()).await;
    let realm_id = RealmId::from_bytes([68; 32]);
    let (mut document, placement) = departing_config(realm_id);
    store_config(&context, &document).await;
    let pending = net_handle
        .consume_eviction(local_eviction(&net_handle, placement))
        .await
        .expect("the eviction is journalled");
    let step = |document: &RealmConfigDocument| {
        let transition = &document.placement_transitions[0];
        DrainStepOperation::new(realm_id, transition, &placement, node(1))
    };

    let journalled = drive(step(&document), &context).await.unwrap();
    assert_eq!(
        journalled,
        StepPlan::Pending,
        "the journal blocks the report"
    );
    assert_eq!(closed_generation(&context, realm_id, &placement).await, 1);

    let reemit = crate::sync::evicted::ReemitEvictedOperation::new(node(1), pending.documents);
    assert_eq!(drive(reemit, &context).await.unwrap().written, 1);
    // The hand-off releases the entry once its rows commit: a fresh journal over the same rows.
    let released = directory.path().join("released");
    let (context, net_handle) = net_over(&released, context.storage_handle.clone()).await;
    assert!(!net_handle.eviction_pending(&placement));
    let replayed = drive(step(&document), &context).await.unwrap();
    assert_eq!(
        replayed,
        StepPlan::Pending,
        "a replacement row blocks the report although the fence closed before it"
    );
    assert!(aruna_core::placement::retained_departing_holder(
        &document,
        &placement,
        node(1)
    ));

    let tails = drive(
        crate::sync::document_outbox::OutboxTailsOperation::new(),
        &context,
    )
    .await
    .expect("the outbox scans");
    let delivered = crate::sync::document_outbox::DeleteOutboxPlan {
        keys: tails.into_iter().map(|(_, key)| key).collect(),
    };
    drive(
        aruna_core::row_plan::PlanOperation::new(delivered),
        &context,
    )
    .await
    .expect("the rows are delivered");
    let reported = drive(step(&document), &context).await.unwrap();
    assert!(
        matches!(
            reported,
            StepPlan::Ready(RealmPlacementMutation::ReportDrained { bucket: 0, reported_by, .. })
                if reported_by == node(1)
        ),
        "a delivered replay lets the holder report, got {reported:?}"
    );

    // Only the reduced report ends the retention and releases the record.
    let transition = &mut document.placement_transitions[0];
    transition
        .drained
        .push(aruna_core::structs::placement::transition::BucketDrain {
            bucket: 0,
            reported_by: node(1),
        });
    assert!(transition.released(u64::MAX));
    assert!(!aruna_core::placement::retained_departing_holder(
        &document,
        &placement,
        node(1)
    ));
}

#[tokio::test]
async fn dead_holder_retained() {
    // Removing a dead holder from the realm must never stand in for its
    // drain report: the record keeps retaining it.
    let realm_id = RealmId::from_bytes([65; 32]);
    let (mut document, _placement) = departing_config(realm_id);
    document
        .nodes
        .retain(|entry| entry.node_id != node(1).to_string());
    document
        .placement_map
        .retain(|entry| entry.node_id != node(1));

    assert!(!document.placement_transitions[0].released(u64::MAX));
    assert!(
        aruna_core::placement::retained_departing_holder(&document, &_placement, node(1)),
        "a removed holder is still a retained publisher until it reports"
    );
}

async fn closed_generation(
    context: &Arc<DriverContext>,
    realm_id: RealmId,
    placement: &PlacementRef,
) -> u64 {
    let (key_space, key) = fence::fence_read(&realm_id, placement);
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space,
            key,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            fence::closed_generation(value.as_ref())
        }
        other => panic!("unexpected fence read: {other:?}"),
    }
}

#[test]
fn concurrent_maps_coalesce() {
    // Two issuers racing at one epoch must reduce to one usable value, so
    // the published map is derived byte-identically from the config.
    let realm_id = RealmId::from_bytes([63; 32]);
    let (document, _late) = late_strategy_config(realm_id);
    let map = document.freeze_map(2);
    assert_eq!(map, document.freeze_map(2));

    let publish = |state: &mut AdminDocumentState, seed: u8, origin: NodeId, map| {
        state
            .apply(&AdminDocumentEvent {
                event_id: Ulid::from_bytes([seed; 16]),
                target: AdminDocumentTarget::RealmConfig { realm_id },
                origin_node_id: origin,
                origin_seq: 1,
                observed: AdminDocumentClock::default(),
                actor: actor(realm_id, origin),
                op: AdminDocumentOperation::CandidateMapPublished { map },
            })
            .expect("the publication applies");
    };
    let materialize = |state: &AdminDocumentState| {
        let mut materialized = document.clone();
        overlay_placement(&mut materialized, state, 0);
        materialized
    };

    let mut agreed = AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id });
    publish(&mut agreed, 70, node(1), map.clone());
    publish(&mut agreed, 71, node(2), map.clone());
    assert_eq!(materialize(&agreed).candidate_map(2), Some(&map));

    // Divergent values at one epoch are exactly what a single issuer avoids.
    let mut divergent = AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id });
    let mut rival = map.clone();
    rival.nodes.pop();
    publish(&mut divergent, 72, node(1), map);
    publish(&mut divergent, 73, node(2), rival);
    assert!(materialize(&divergent).candidate_map(2).is_none());
}

/// The bucket the fence close tests write to.
fn fenced_bucket() -> PlacementRef {
    PlacementRef {
        strategy_id: Ulid::from_bytes([7; 16]),
        shard: 3,
    }
}

#[tokio::test]
async fn close_conflicts_write() {
    // A write that read the open fence and then paused must not commit
    // after the departing holder closed that generation.
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let realm_id = RealmId::from_bytes([9; 32]);
    let placement = fenced_bucket();

    let Event::Storage(StorageEvent::TransactionStarted { txn_id }) = storage
        .send_storage_effect(StorageEffect::StartTransaction { read: false })
        .await
    else {
        panic!("the write transaction starts");
    };
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage
        .send_storage_effect(StorageEffect::Read {
            key_space: aruna_core::keyspaces::WRITE_FENCE_KEYSPACE,
            key: aruna_core::storage_entries::placement_fence_key(&realm_id, &placement),
            txn_id: Some(txn_id),
        })
        .await
    else {
        panic!("the fence read answers");
    };
    assert!(fence::admits(value.as_ref(), 1));

    aruna_runner::driver::drive(
        crate::placement::process_transitions::CloseFenceOperation::new(realm_id, placement, 1),
        &aruna_runner::driver::DriverContext::storage_only(storage.clone()),
    )
    .await
    .expect("the departing holder closes the fence");

    let write = storage
        .send_storage_effect(StorageEffect::Write {
            key_space: aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE,
            key: ByteView::from(b"paused-row".to_vec()),
            value: ByteView::from(vec![1u8]),
            txn_id: Some(txn_id),
        })
        .await;
    assert!(matches!(
        write,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    let commit = storage
        .send_storage_effect(StorageEffect::CommitTransaction { txn_id })
        .await;
    assert!(
        matches!(
            commit,
            Event::Storage(StorageEvent::Error {
                error: StorageError::TransactionConflict
            })
        ),
        "the paused predecessor write must conflict, got {commit:?}"
    );
}

#[tokio::test]
async fn close_is_monotone() {
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let realm_id = RealmId::from_bytes([10; 32]);
    let placement = fenced_bucket();
    let stored = || async {
        match storage
            .send_storage_effect(StorageEffect::Read {
                key_space: aruna_core::keyspaces::WRITE_FENCE_KEYSPACE,
                key: aruna_core::storage_entries::placement_fence_key(&realm_id, &placement),
                txn_id: None,
            })
            .await
        {
            Event::Storage(StorageEvent::ReadResult { value, .. }) => {
                fence::closed_generation(value.as_ref())
            }
            other => panic!("unexpected fence read: {other:?}"),
        }
    };

    aruna_runner::driver::drive(
        crate::placement::process_transitions::CloseFenceOperation::new(realm_id, placement, 3),
        &aruna_runner::driver::DriverContext::storage_only(storage.clone()),
    )
    .await
    .unwrap();
    assert_eq!(stored().await, 3);
    // A stale re-close never reopens the bucket.
    aruna_runner::driver::drive(
        crate::placement::process_transitions::CloseFenceOperation::new(realm_id, placement, 2),
        &aruna_runner::driver::DriverContext::storage_only(storage.clone()),
    )
    .await
    .unwrap();
    assert_eq!(stored().await, 3);
    aruna_runner::driver::drive(
        crate::placement::process_transitions::CloseFenceOperation::new(realm_id, placement, 4),
        &aruna_runner::driver::DriverContext::storage_only(storage.clone()),
    )
    .await
    .unwrap();
    assert_eq!(stored().await, 4);

    let (lower, higher) = tokio::join!(
        async {
            aruna_runner::driver::drive(
                crate::placement::process_transitions::CloseFenceOperation::new(
                    realm_id, placement, 5,
                ),
                &aruna_runner::driver::DriverContext::storage_only(storage.clone()),
            )
            .await
        },
        async {
            aruna_runner::driver::drive(
                crate::placement::process_transitions::CloseFenceOperation::new(
                    realm_id, placement, 6,
                ),
                &aruna_runner::driver::DriverContext::storage_only(storage.clone()),
            )
            .await
        },
    );
    lower.unwrap();
    higher.unwrap();
    assert_eq!(stored().await, 6);
}

#[tokio::test]
async fn close_heals_malformed() {
    // An unparseable value admits no generation, so a close that reported
    // success without rewriting it would brick the bucket for good.
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let realm_id = RealmId::from_bytes([12; 32]);
    let placement = fenced_bucket();
    let (key_space, key) = fence_read(&realm_id, &placement);
    let write = storage
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key: key.clone(),
            value: ByteView::from(vec![9u8; 3]),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        write,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));

    aruna_runner::driver::drive(
        crate::placement::process_transitions::CloseFenceOperation::new(realm_id, placement, 4),
        &aruna_runner::driver::DriverContext::storage_only(storage.clone()),
    )
    .await
    .unwrap();

    let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage
        .send_storage_effect(StorageEffect::Read {
            key_space,
            key,
            txn_id: None,
        })
        .await
    else {
        panic!("the healed fence reads back");
    };
    assert_eq!(fence::closed_generation(value.as_ref()), 4);
    assert!(
        fence::admits(value.as_ref(), 5),
        "a successor generation must be writable again"
    );
}

/// One node of a hand over with a net of its own. It serves topic syncs and shard manifests, and
/// holds a lost chain's documents back until `evictions` has a permit.
struct Holder {
    context: Arc<DriverContext>,
    net: NetHandle,
    realm_id: RealmId,
    evicted: tokio::sync::Notify,
    evictions: tokio::sync::Semaphore,
}

#[async_trait::async_trait]
impl InboundEventHandler for Holder {
    async fn handle_incoming_stream(&self, alpn: Alpn, mut stream: BiStream, peer: NodeId) {
        if alpn == Alpn::DocumentSync {
            drop(self.net.handle_sync_stream(stream, peer).await);
            return;
        }
        let Ok(request) = read_manifest_request(&mut stream).await else {
            return;
        };
        let serve = ServeManifestOperation::new((self.id(), self.realm_id), peer, request);
        let written = match drive(serve, &self.context).await {
            Ok(ManifestAnswer::Manifest(header)) => write_manifest(&mut stream, &header).await,
            Ok(ManifestAnswer::Reject(reason)) => write_rejection(&mut stream, reason).await,
            Err(error) => write_rejection(&mut stream, error.to_string()).await,
        };
        drop(written);
        close_shard_stream(&mut stream).await;
    }

    async fn handle_evicted_documents(
        &self,
        documents: Vec<aruna_core::document::DocumentEvictedDocument>,
    ) -> bool {
        self.evicted.notify_one();
        let Ok(_permit) = self.evictions.acquire().await else {
            return false;
        };
        let reemit = crate::sync::evicted::ReemitEvictedOperation::new(self.id(), documents);
        (drive(reemit, &self.context).await).is_ok_and(|outcome| outcome.complete)
    }
}

impl Holder {
    async fn spawn(root: &Path, realm_id: RealmId, seed: u8) -> Arc<Self> {
        let storage_handle = aruna_storage::storage::memory::MemoryStorage::open();
        let net = NetHandle::new(
            NetConfig {
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                secret_key: Some(iroh::SecretKey::from_bytes(&[seed; 32])),
                realm_id,
                discovery_method: DiscoveryMethod::None,
                relay_method: RelayMethod::None,
                sync_storage_path: Some(root.join(format!("document-sync-{seed}"))),
                ..NetConfig::default()
            },
            storage_handle.clone(),
        )
        .await
        .unwrap();
        let context = Arc::new(DriverContext {
            net_handle: Some(net.clone()),
            ..DriverContext::storage_only(storage_handle)
        });
        let holder = Arc::new(Self {
            context,
            net: net.clone(),
            realm_id,
            evicted: tokio::sync::Notify::new(),
            evictions: tokio::sync::Semaphore::new(0),
        });
        net.set_inbound_handler(holder.clone());
        holder
    }

    fn id(&self) -> NodeId {
        self.net.node_id()
    }

    /// Stores the realm config every node of the test sees now.
    async fn learn(&self, config: &RealmConfigDocument) {
        store_config(&self.context, config).await;
        self.net.refresh_document_peers(config).await.unwrap();
    }

    /// The membership and pull part of a placement pass, without its transition steps.
    async fn reconcile(&self) {
        let pass = crate::placement::process_placements::ReconcilePlacementsOperation::new(
            self.realm_id,
            self.id(),
            false,
        );
        drive(pass, &self.context).await.expect("the pass runs");
    }

    async fn publish(&self, documents: Vec<DocumentSyncPublish>) {
        let publish = DocumentEffect::PublishDocuments {
            documents,
            peers: Vec::new(),
            expected: Vec::new(),
        };
        let event = self
            .net
            .send_effect(Effect::Net(NetEffect::DocumentSync(publish)))
            .await;
        assert!(
            matches!(
                event,
                Event::Net(NetEvent::DocumentSync(
                    DocumentNetEvent::DocumentsPublished { .. }
                ))
            ),
            "{event:?}"
        );
    }

    /// Publishes every waiting outbox row and deletes it, as a drain pass does.
    async fn deliver(&self) {
        let storage = &self.context.storage_handle;
        let page = iter_prefix_page(storage, SYNC_OUTBOX_KEYSPACE, None, None, 64, None);
        let (values, _) = page.await.expect("the outbox scans");
        let documents = (values.iter())
            .map(|(_, row)| postcard::from_bytes::<DocumentOutboxRecord>(row).expect("a row"))
            .map(|row| {
                let (id, target, event) = (row.outbox_id, row.target, row.event);
                publish_from_outbox(id, target, event, row.placement, row.allow_genesis)
            })
            .collect();
        self.publish(documents).await;
        let delete = crate::sync::document_outbox::DeleteOutboxPlan {
            keys: values.into_iter().map(|(key, _)| key.to_vec()).collect(),
        };
        let delete = aruna_core::row_plan::PlanOperation::new(delete);
        drive(delete, &self.context).await.expect("the rows go");
    }

    fn genesis(&self, topic: irokle::TopicId) -> irokle::OpId {
        let node = self.net.document_sync_node();
        let state = node.storage().topic_state(&topic).unwrap();
        state.expect("the topic is known").genesis
    }

    /// The ids of the document events the topic holds here.
    fn events(&self, topic: irokle::TopicId) -> std::collections::BTreeSet<Ulid> {
        let node = self.net.document_sync_node();
        let ops = irokle::oplog::topological(node.storage(), &topic).unwrap();
        (ops.iter())
            .filter_map(|op| match &op.signed.body.payload {
                irokle::TopicPayload::Event(event) => event
                    .decode_event::<aruna_core::document::DocumentEvent>()
                    .ok(),
                _ => None,
            })
            .map(|event| match event {
                aruna_core::document::DocumentEvent::Delete { event_id, .. }
                | aruna_core::document::DocumentEvent::Upsert { event_id, .. } => event_id,
                aruna_core::document::DocumentEvent::AdminOperation { event, .. } => event.event_id,
            })
            .collect()
    }
}

/// A document event of `author` on `placement`, as a write before the cutover publishes it.
fn authored(author: NodeId, placement: PlacementRef, seed: u8) -> DocumentSyncPublish {
    let event_id = Ulid::from_bytes([seed; 16]);
    DocumentSyncPublish::Delete {
        event_id,
        target: DocumentTarget::MetadataDocumentLifecycle {
            document_id: event_id,
        },
        change: aruna_core::document::DocumentChange {
            base: None,
            current: aruna_core::document::DocumentSyncRevision {
                generation: 1,
                event_id,
                actor: author,
                updated_at_ms: 1,
            },
            kind: aruna_core::document::DocumentChangeKind::Delete,
            placement,
        },
        allow_genesis: false,
    }
}

/// The bucket at `old`, with an active transition that gives it to `target` alone.
fn handing_config(
    realm_id: RealmId,
    old: [NodeId; 2],
    target: NodeId,
) -> (RealmConfigDocument, PlacementRef) {
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 2);
    for holder in old {
        document.ensure_node(holder, RealmNodeKind::Server);
    }
    let mut bucket = strategy(5, "first");
    bucket.replica_count = None;
    bucket.shard_count = 1;
    let strategy_id = bucket.strategy_id;
    document.strategies.push(bucket);
    document.default_strategy_id = Some(strategy_id);
    document.snapshot_candidate_map();
    document.ensure_node(target, RealmNodeKind::Server);
    let mut map = document.freeze_map(2);
    map.nodes.retain(|entry| entry.node_id == target);
    document.candidate_maps.push(map);
    let request = TransitionRequest {
        transition_id: Ulid::from_bytes([8; 16]),
        strategy_id,
        buckets: Vec::new(),
        target_map_epoch: 2,
        limits: TransitionLimits {
            max_incomplete_buckets: 1,
            grace_ms: 1_000,
        },
        created_by: old[0],
        created_at_ms: 1,
    };
    let plan = plan_transition(&document, request).expect("the plan derives");
    assert_eq!(plan.buckets[0].target_holders, vec![target]);
    (document.placement_transitions).push(PlacementTransition::new(plan));
    let placement = PlacementRef {
        strategy_id,
        shard: 0,
    };
    (document, placement)
}

/// A hand over of the bucket whose two old holders each wrote the first operation of its topic.
struct Fork {
    config: RealmConfigDocument,
    placement: PlacementRef,
    topic: irokle::TopicId,
    winner: Arc<Holder>,
    loser: Arc<Holder>,
    target: Arc<Holder>,
    _root: tempfile::TempDir,
}

impl Fork {
    /// Old holders that never met, with one document each: events 51 and 52.
    async fn open(realm_seed: u8) -> Self {
        let root = tempdir().unwrap();
        let realm_id = RealmId::from_bytes([realm_seed; 32]);
        let mut old = [
            Holder::spawn(root.path(), realm_id, 1).await,
            Holder::spawn(root.path(), realm_id, 2).await,
        ];
        let target = Holder::spawn(root.path(), realm_id, 3).await;
        let ids = old.each_ref().map(|holder| holder.id());
        let (config, placement) = handing_config(realm_id, ids, target.id());
        let topic = shard_topic_id(realm_id, &placement);
        target.learn(&config).await;
        for (index, holder) in old.iter().enumerate() {
            holder.learn(&config).await;
            let other = vec![ids[1 - index]];
            (holder.net.ensure_sync_topics(&[topic], other).await).unwrap();
            let event = authored(holder.id(), placement, 51 + index as u8);
            holder.publish(vec![event]).await;
        }
        old.sort_by_key(|holder| holder.genesis(topic));
        let [winner, loser] = old;
        assert_ne!(winner.genesis(topic), loser.genesis(topic));
        Self {
            config,
            placement,
            topic,
            winner,
            loser,
            target,
            _root: root,
        }
    }

    fn transition(&self) -> &PlacementTransition {
        &self.config.placement_transitions[0]
    }

    fn nodes(&self) -> [&Holder; 3] {
        [&self.winner, &self.loser, &self.target]
    }

    async fn learn(&self) {
        for holder in self.nodes() {
            holder.learn(&self.config).await;
        }
    }

    /// Reports the fence of `holder` on the chain it has now, after the members as a pass does.
    async fn fence(&mut self, holder: Arc<Holder>) {
        holder.reconcile().await;
        let (realm_id, placement) = (holder.realm_id, self.placement);
        let step = BarrierStepOperation::new(realm_id, holder.id(), self.transition(), &placement);
        let reported = drive(step, &holder.context).await.unwrap();
        let StepPlan::Ready(RealmPlacementMutation::ReportBarrier { frontier, .. }) = reported
        else {
            panic!("the holder fences, got {reported:?}");
        };
        let barrier = aruna_core::structs::placement::transition::BucketBarrier {
            bucket: 0,
            reported_by: holder.id(),
            frontier,
        };
        self.config.placement_transitions[0].barriers.push(barrier);
    }

    /// The old holders meet: the loser takes over the winning chain and keeps what it lost.
    async fn heal(&self) {
        let (winner, loser) = (&self.winner, &self.loser);
        winner.net.add_peer_addr(loser.net.endpoint_addr()).await;
        loser.net.add_peer_addr(winner.net.endpoint_addr()).await;
        let healed = loser.net.sync_topic_peers(self.topic, vec![winner.id()]);
        healed.await.expect("the old holders sync");
        assert_eq!(loser.genesis(self.topic), winner.genesis(self.topic));
        loser.evicted.notified().await;
        assert!(loser.net.eviction_pending(&self.placement));
    }

    /// The new holder meets the old ones, joins the topic and pulls it.
    async fn join(&self) {
        let target = &self.target;
        for holder in [&self.winner, &self.loser] {
            holder.net.add_peer_addr(target.net.endpoint_addr()).await;
            target.net.add_peer_addr(holder.net.endpoint_addr()).await;
        }
        self.learn().await;
        for holder in self.nodes() {
            holder.reconcile().await;
        }
    }

    async fn prove(&self) -> StepPlan {
        let (target, placement) = (&self.target, self.placement);
        let (realm_id, id) = (target.realm_id, target.id());
        let step = CompletionStepOperation::new(realm_id, id, self.transition(), &placement);
        drive(step, &target.context).await.unwrap()
    }

    /// Lets the loser write its lost documents again, as rows of its outbox.
    async fn replay(&self) {
        self.loser.evictions.add_permits(1);
        while self.loser.net.eviction_pending(&self.placement) {
            tokio::task::yield_now().await;
        }
    }

    async fn drain(&self) -> StepPlan {
        let (loser, placement) = (&self.loser, self.placement);
        let (realm_id, id) = (loser.realm_id, loser.id());
        let step = DrainStepOperation::new(realm_id, self.transition(), &placement, id);
        drive(step, &loser.context).await.unwrap()
    }

    /// The new holder ends up with the documents of both chains on the one topic.
    async fn sync_target(&self) {
        let synced = self
            .target
            .net
            .sync_topic_peers(self.topic, vec![self.loser.id()]);
        synced.await.expect("the new holder syncs");
        let both = [51, 52].map(|seed| Ulid::from_bytes([seed; 16]));
        assert_eq!(self.target.events(self.topic), both.into_iter().collect());
        assert_eq!(
            self.target.genesis(self.topic),
            self.winner.genesis(self.topic)
        );
    }

    async fn shutdown(&self) {
        for holder in self.nodes() {
            holder.net.shutdown().await;
        }
    }
}

#[tokio::test]
async fn fork_recovers_proof() {
    // One chain wins during the hand over. The new holder proves that chain up to both fences,
    // and the loser reports its drain only after what it lost is on the topic again.
    let mut fork = Fork::open(69).await;
    fork.fence(fork.winner.clone()).await;
    assert_eq!(fork.prove().await, StepPlan::Pending, "one fence is open");
    fork.heal().await;
    fork.fence(fork.loser.clone()).await;
    fork.join().await;

    let proved = fork.prove().await;
    let StepPlan::Ready(RealmPlacementMutation::SubmitCompletion { proof, .. }) = proved else {
        panic!("the new holder proves the bucket, got {proved:?}");
    };
    let mut required = irokle::ActorClock::default();
    for barrier in &fork.transition().barriers {
        required.merge(&postcard::from_bytes(&barrier.frontier).unwrap());
    }
    let chain = (fork.winner.net).shard_frontier_root(fork.topic, &required);
    assert_eq!(proof.checkpoint_root, chain.unwrap());
    let record = &mut fork.config.placement_transitions[0];
    record.proofs.push(proof);
    assert!(record.bucket_ready(0));
    record.completed.push(BucketCompletion {
        bucket: 0,
        completed_at_ms: 1,
    });
    fork.config.placement_activations[0].activation_epoch = 2;
    fork.config.placement_activations[0].candidate_map_epoch = 2;
    fork.learn().await;

    // The loser closes the fence first, then waits for the journal and for each replaced row.
    assert_eq!(fork.drain().await, StepPlan::Pending, "the journal blocks");
    let loser = &fork.loser;
    let closed = closed_generation(&loser.context, loser.realm_id, &fork.placement).await;
    assert_eq!(closed, 1);
    fork.replay().await;
    assert_eq!(fork.drain().await, StepPlan::Pending, "a new row blocks");
    loser.deliver().await;
    let reported = fork.drain().await;
    assert!(
        matches!(
            reported,
            StepPlan::Ready(RealmPlacementMutation::ReportDrained { bucket: 0, reported_by, .. })
                if reported_by == loser.id()
        ),
        "got {reported:?}"
    );
    fork.sync_target().await;
    fork.shutdown().await;
}

#[tokio::test]
async fn lost_fence_holds() {
    // The loser fenced before its chain lost, so its fence counts operations the winning chain
    // does not have. No proof passes it, also with every document of both chains in place.
    let mut fork = Fork::open(71).await;
    fork.fence(fork.winner.clone()).await;
    fork.fence(fork.loser.clone()).await;
    fork.heal().await;
    fork.replay().await;
    fork.loser.deliver().await;
    fork.join().await;
    fork.sync_target().await;

    let unproved = fork.prove().await;
    assert!(
        matches!(
            unproved,
            StepPlan::Stalled(RealmPlacementMutation::ReportStall { bucket: 0, .. })
        ),
        "got {unproved:?}"
    );
    let node = fork.target.net.document_sync_node();
    let clock = node.storage().actor_clock(&fork.topic).unwrap();
    let lost = &fork.transition().barriers[1];
    let fenced = postcard::from_bytes::<irokle::ActorClock>(&lost.frontier).unwrap();
    assert!(!clock.dominates(&fenced));
    assert!(!fork.transition().bucket_ready(0));
    fork.shutdown().await;
}

#[tokio::test]
async fn returned_holder_heals() {
    // A cutover took the bucket from a holder and a later one gave it back before its drain was
    // reported. While that old report waits, the holder still takes over a winning chain.
    let root = tempdir().unwrap();
    let realm_id = RealmId::from_bytes([70; 32]);
    let mut nodes = [
        Holder::spawn(root.path(), realm_id, 1).await,
        Holder::spawn(root.path(), realm_id, 2).await,
    ];
    let ids = nodes.each_ref().map(|holder| holder.id());
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 2);
    for holder in ids {
        config.ensure_node(holder, RealmNodeKind::Server);
    }
    let mut bucket = strategy(5, "first");
    (bucket.replica_count, bucket.shard_count) = (None, 1);
    let placement = PlacementRef {
        strategy_id: bucket.strategy_id,
        shard: 0,
    };
    config.default_strategy_id = Some(bucket.strategy_id);
    config.strategies.push(bucket);
    config.snapshot_candidate_map();
    config.placement_activations[0].activation_epoch = 3;
    let topic = shard_topic_id(realm_id, &placement);
    for (index, holder) in nodes.iter().enumerate() {
        holder.learn(&config).await;
        let other = vec![ids[1 - index]];
        (holder.net.ensure_sync_topics(&[topic], other).await).unwrap();
    }
    nodes.sort_by_key(|holder| holder.genesis(topic));
    let [winner, returned] = nodes;
    let (mut left, _) = departing_config(realm_id);
    let mut transition = left.placement_transitions.remove(0);
    transition.plan.strategy_id = placement.strategy_id;
    transition.plan.buckets[0].old_holders = vec![returned.id()];
    transition.plan.buckets[0].target_holders = vec![winner.id()];
    config.placement_transitions.push(transition);
    returned.learn(&config).await;
    write_outbox_row(&returned.context, placement, 1, 24).await;

    let pass = ProcessTransitionsOperation::new(realm_id, returned.id(), Arc::new(config));
    let pending = drive(pass, &returned.context).await.unwrap();
    assert!(pending, "the row of the first tenure still waits");
    let closed = closed_generation(&returned.context, realm_id, &placement).await;
    assert_eq!(closed, 1);

    winner.net.add_peer_addr(returned.net.endpoint_addr()).await;
    returned.net.add_peer_addr(winner.net.endpoint_addr()).await;
    let healed = returned
        .net
        .sync_topic_peers(topic, vec![winner.id()])
        .await;
    healed.expect("the holders sync");
    assert_eq!(returned.genesis(topic), winner.genesis(topic));
    for holder in [&winner, &returned] {
        holder.net.shutdown().await;
    }
}
