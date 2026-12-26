//! Tests that documents and jobs survive two full turnovers after one old holder is gone.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::topology;

use super::nonholder_topology::{execution_spec, submit_external_job};
use crate::metadata_calls::route_metadata_update;
use aruna_clock::unix_timestamp_millis;
use aruna_core::document::shard_topic_id;
use aruna_core::id::NodeId;
use aruna_core::job_request::{SubmissionScope, SubmitJobError, submission_of};
use aruna_core::metadata::api::UpdateDocumentMutation;
use aruna_core::placement::retained_departing_holder;
use aruna_core::placement::transition::preview_transition;
use aruna_core::structs::execution::job::family::SubmissionId;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::placement::transition::TransitionLimits;
use aruna_core::structured_id::StructuredId;
use aruna_ops_data::metadata::create_document::mint_local_document;
use aruna_ops_data::metadata::get_document::GetDocumentOperation;
use aruna_ops_identity::realm::mutate_placement::RealmPlacementMutation;
use aruna_ops_identity::shard::limits::ShardLimitsOperation;
use aruna_ops_work::jobs::lifecycle::admit::here::AcceptedSubmission;
use aruna_ops_work::jobs::lifecycle::cancel::CancelFamilyOperation;
use aruna_ops_work::jobs::lifecycle::family_reads::FamilyStatusOperation;
use aruna_ops_work::jobs::lifecycle::submit_external::ExternalSubmission;
use aruna_runner::driver::drive;
use irokle::net::IrohRuntimeConfig;
use irokle::storage::Storage;
use std::time::Duration;
use ulid::Ulid;

use crate::topology::{document_present, read_realm_config, stop_node};
use topology::{TestNode, TestResult, Topology, wait_until};

const MANAGEMENT_NODES: usize = 6;
const USER_NODES: usize = 0;
const REPLICATION_FACTOR: u32 = 2;
const SHARD_COUNT: u32 = 2;
/// Nonzero, so a departing holder leaves only after its grace and its drain report. The
/// stopped holder never sees a cutover to drain: the held-back target proves only after it stops.
const GRACE_MS: u64 = 2_000;
/// A dial to the stopped holder fails after this, not the 30 second default of
/// `DOCUMENT_SYNC_CONNECT_TIMEOUT_SECS`, so each sync round that tries it stays short.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

#[tokio::test]
async fn outage_turnover_bounded() -> TestResult<()> {
    let mut realm = outage_realm().await?;
    let group_id = realm.seed_group().await?;

    let path = "datasets/outage";
    let origin = realm.leading_node(group_id, path);
    let document_id = mint_local_document(
        &realm.config,
        &realm.actor(origin),
        group_id,
        path,
        &mut crate::fresh_ids(),
        aruna_core::time::unix_timestamp_millis(),
    )?
    .as_ulid();
    let placement = realm
        .create_document(origin, group_id, document_id, path, "outage fixture")
        .await?;
    let first = realm.assert_holder(origin.node_id(), &placement);
    for holder in &first {
        let node = realm.find(*holder);
        wait_until("document reaches holder", *holder, || {
            document_present(node, group_id, document_id)
        })
        .await?;
    }
    // A change through a node that holds nothing of the bucket gives the document a history.
    let relay = realm.non_holder(&placement);
    let part = r#"{"@id":"./before.txt","@type":"File","name":"before.txt"}"#;
    route_metadata_update(
        &relay.context,
        realm.actor(relay),
        None,
        document_id,
        None,
        UpdateDocumentMutation::UpsertDataEntity {
            jsonld: part.to_string(),
        },
        None,
        Some(realm.bearer_token()),
        None,
    )
    .await?;
    let topic = shard_topic_id(realm.realm_id, &placement);
    let genesis = topic_genesis(realm.find(first[0]), topic).expect("the holders share a genesis");

    let bucket = placement.shard;
    let outage = turn_with_outage(&mut realm, &placement, &first).await?;
    let (first_id, second) = (outage.transition_id, outage.holders);
    let (dead, live) = (outage.dead.node_id(), outage.live);
    let record = (realm.config.transition(&first_id)).expect("the dead holder keeps the record");
    assert!(
        !record.drain_reported(bucket, dead),
        "the holder stopped inside its grace"
    );
    for member in realm.members(&placement) {
        assert!(
            first.contains(&member) || second.contains(&member),
            "member {member} is outside the first transition's sets"
        );
    }

    // Past its grace the live holder reports drained and leaves. The dead one never
    // reports, so it stays a retained publisher and keeps the record alive.
    realm
        .await_reconciled("the live old holder drains", move |config| {
            config
                .transition(&first_id)
                .is_some_and(|record| record.drain_reported(bucket, live))
        })
        .await?;
    assert!(retained_departing_holder(&realm.config, &placement, dead));
    assert_eq!(sorted(realm.members(&placement)), joined(&second, dead));
    // Every node knows where the history of the live one ends, and that nothing ends the dead one's.
    // The live one may have written nothing itself, and its last changes of members need no number.
    let own = (realm.find(live).net.own_position(topic)?).expect("it still has the topic");
    for node in &realm.nodes {
        let read = ShardLimitsOperation::new(realm.realm_id);
        let limits = drive(read, node.context.as_ref()).await?;
        let ends = limits.get(&topic).expect("the report reached every node");
        assert_eq!(ends.keys().collect::<Vec<_>>(), [&live]);
        assert_eq!(ends[&live].genesis, genesis);
        assert!(own.last.dominates(&ends[&live].last));
    }
    assert_topic_members(&realm, &second, topic, &joined(&second, dead)).await?;

    // The new holders serve the document on the same first operation, and they take writes.
    for holder in &second {
        let node = realm.find(*holder);
        wait_until("document survives the first turnover", *holder, || {
            document_present(node, group_id, document_id)
        })
        .await?;
        assert_eq!(topic_genesis(node, topic), Some(genesis));
    }
    let writer = realm.find(second[0]);
    let later = (0..256)
        .map(|index| format!("datasets/between-{index}"))
        .find(|path| realm.origin_placement(writer, group_id, Ulid::nil(), path) == Some(placement))
        .expect("some path falls into the bucket");
    let later_id = mint_local_document(
        &realm.config,
        &realm.actor(writer),
        group_id,
        &later,
        &mut crate::fresh_ids(),
        unix_timestamp_millis(),
    )?
    .as_ulid();
    let created = realm.create_document(writer, group_id, later_id, &later, "between turnovers");
    assert_eq!(created.await?, placement);
    for holder in &second {
        let node = realm.find(*holder);
        wait_until("later document reaches holder", *holder, || {
            document_present(node, group_id, later_id)
        })
        .await?;
    }

    // The second turnover moves on to the last two nodes. Its departing holders
    // drain and leave; only the dead holder from the first one stays retained.
    let (second_epoch, third) = prepare_turnover(&mut realm, &placement, &second).await?;
    let second_id = begin_turnover(&mut realm, &placement, second_epoch).await?;
    realm.await_transition(second_id).await?;
    assert_eq!(realm.holders(&placement), third);
    for member in realm.members(&placement) {
        assert!(
            member == dead || second.contains(&member) || third.contains(&member),
            "member {member} is outside the named sets"
        );
    }
    let departing = second.clone();
    realm
        .await_reconciled("the second old holders drain", move |config| {
            config.transition(&second_id).is_none_or(|record| {
                (departing.iter()).all(|holder| record.drain_reported(bucket, *holder))
            })
        })
        .await?;
    assert_eq!(sorted(realm.members(&placement)), joined(&third, dead));
    assert_topic_members(&realm, &third, topic, &joined(&third, dead)).await?;
    assert!(realm.config.transition(&first_id).is_some());

    // One topic and one history: the last holders serve the document on the first genesis.
    assert_eq!(shard_topic_id(realm.realm_id, &placement), topic);
    for holder in &third {
        let node = realm.find(*holder);
        wait_until("history survives both turnovers", *holder, || async {
            let read = GetDocumentOperation::new(group_id, document_id);
            (drive(read, node.context.as_ref()).await)
                .is_ok_and(|view| view.jsonld.contains("before.txt"))
                && document_present(node, group_id, later_id).await
        })
        .await?;
        assert_eq!(topic_genesis(node, topic), Some(genesis));
    }

    realm.shutdown().await;
    drop(outage.dead);
    Ok(())
}

#[tokio::test]
async fn jobs_survive_turnovers() -> TestResult<()> {
    // A keyed job moves with its bucket through two full turnovers, the first with an old holder
    // that stops for good. Its last holders answer for it, replay its key and cancel it. The
    // caller stays at one node, which is part of what makes a request the same one.
    let mut realm = outage_realm().await?;
    let group_id = realm.seed_group().await?;
    let placement = (realm.config).family_placement(submission(&realm, "turnover"))?;
    let first = realm.holders(&placement);
    let anchor = realm.node(0).node_id();
    let doomed = first.iter().find(|holder| **holder != anchor);
    let ingress = *(first.iter())
        .find(|holder| Some(*holder) != doomed)
        .expect("two holders include one that stays");
    let submit = async |realm: &Topology, key: &str| submit(realm, ingress, group_id, key).await;
    let accepted = submit(&realm, "turnover").await?;
    assert!(accepted.created);
    let job_id = accepted.job_id;
    for holder in &first {
        await_job(&realm, *holder, job_id, false).await?;
    }
    // A key of the same bucket nobody used yet; only the dead holder could say otherwise.
    let unused = (0..)
        .map(|index| format!("unused-{index}"))
        .find(|key| {
            let other = realm.config.family_placement(submission(&realm, key));
            other.is_ok_and(|other| other == placement)
        })
        .expect("some key falls into the bucket");

    let outage = turn_with_outage(&mut realm, &placement, &first).await?;
    assert_ne!(outage.dead.node_id(), ingress);
    for holder in &outage.holders {
        await_job(&realm, *holder, job_id, false).await?;
    }
    let retried = submit(&realm, "turnover").await?;
    assert_eq!((retried.job_id, retried.created), (job_id, false));
    let refused = submit(&realm, &unused).await;
    assert!(
        matches!(refused, Err(SubmitJobError::PlacementUnavailable(_))),
        "a silent former holder must leave the request retryable: {refused:?}"
    );

    let (epoch, third) = prepare_turnover(&mut realm, &placement, &outage.holders).await?;
    let second_id = begin_turnover(&mut realm, &placement, epoch).await?;
    realm.await_transition(second_id).await?;
    for holder in &third {
        await_job(&realm, *holder, job_id, false).await?;
    }
    let retried = submit(&realm, "turnover").await?;
    assert_eq!((retried.job_id, retried.created), (job_id, false));
    let last = realm.find(third[0]);
    let cancel = CancelFamilyOperation::new(
        &realm.auth_context(),
        job_id,
        Some(realm.bearer_token()),
        last.context.node_and_realm(),
        unix_timestamp_millis(),
    );
    let cancelled = drive(cancel, last.context.as_ref()).await?;
    assert!(cancelled.is_some(), "the last holder knows the alias");
    for holder in &third {
        await_job(&realm, *holder, job_id, true).await?;
    }

    // Once the dead holder left the realm, nobody can know more and the request is admitted.
    let refused = submit(&realm, &unused).await;
    assert!(matches!(
        refused,
        Err(SubmitJobError::PlacementUnavailable(_))
    ));
    let mut config = realm.config.clone();
    let dead = outage.dead.node_id();
    (config.nodes).retain(|node| node.node_id != dead.to_string());
    realm.apply_config(config).await?;
    let admitted = std::cell::Cell::new(None);
    wait_until("request is admitted at last", ingress, || async {
        admitted.set(submit(&realm, &unused).await.ok());
        admitted.get().is_some()
    })
    .await?;
    assert!(admitted.get().is_some_and(|accepted| accepted.created));

    realm.shutdown().await;
    drop(outage.dead);
    Ok(())
}

/// A realm of six holders whose nodes give up quickly on a dial to a stopped one.
async fn outage_realm() -> TestResult<Topology> {
    let sync = IrohRuntimeConfig {
        connect_timeout: CONNECT_TIMEOUT,
        ..IrohRuntimeConfig::default()
    };
    Topology::spawn_with_sync(
        MANAGEMENT_NODES,
        USER_NODES,
        REPLICATION_FACTOR,
        SHARD_COUNT,
        Some(sync),
    )
    .await
}

/// A full turnover during which one old holder fenced and then stopped for good.
struct Outage {
    transition_id: Ulid,
    holders: Vec<NodeId>,
    live: NodeId,
    dead: TestNode,
}

/// Moves `placement` off its `first` holders and stops one of them before the cutover.
async fn turn_with_outage(
    realm: &mut Topology,
    placement: &PlacementRef,
    first: &[NodeId],
) -> TestResult<Outage> {
    // Hold one new target's placement reconciler until both old holders fence and one stops
    // for good, so cutover cannot finish while both old holders are still reachable.
    let bucket = placement.shard;
    let anchor = realm.node(0).node_id();
    let (epoch, second) = prepare_turnover(realm, placement, first).await?;
    let held = *second
        .iter()
        .find(|holder| **holder != anchor)
        .expect("two targets include one besides node zero");
    realm.hold_tasks(held).await;
    let first_id = begin_turnover(realm, placement, epoch).await?;
    let fenced = first.to_vec();
    realm
        .await_reconciled_except("every old holder fences", held, move |config| {
            config
                .transition(&first_id)
                .is_some_and(|record| record.barrier_established(bucket, &fenced))
        })
        .await?;
    let active = (realm.config.transition(&first_id)).expect("the first transition is active");
    assert!(
        active.completion(bucket).is_none(),
        "held-back target must keep the bucket from cutting over early"
    );
    let dead = *first
        .iter()
        .find(|holder| **holder != anchor)
        .expect("two holders include one besides node zero");
    let live = *first
        .iter()
        .find(|holder| **holder != dead)
        .expect("two holders include a live one");
    let index = (realm.nodes.iter())
        .position(|node| node.node_id() == dead)
        .expect("the dead holder is a fixture node");
    let dead_node = realm.nodes.remove(index);
    realm.limit_dials(dead).await;
    stop_node(&dead_node).await;
    for node in &realm.nodes {
        let config = read_realm_config(node, realm.realm_id).await?;
        let still_open = config
            .transition(&first_id)
            .expect("the first transition stays live");
        assert!(
            still_open.completion(bucket).is_none(),
            "node {} must still await the held-back target proof when one old holder stops",
            node.node_id()
        );
    }
    realm.resume_tasks(held).await;

    // The live old holder serves the fenced history, so the bucket cuts over without force.
    realm.await_transition(first_id).await?;
    assert_eq!(realm.holders(placement), second);
    Ok(Outage {
        transition_id: first_id,
        holders: second,
        live,
        dead: dead_node,
    })
}

fn keyed(key: &str) -> SubmissionScope {
    SubmissionScope::Keyed(key.to_string())
}

fn submission(realm: &Topology, key: &str) -> SubmissionId {
    submission_of(realm.user_id, &keyed(key))
}

/// Submits the job of `key` through `ingress` with the caller's token, as its API does.
async fn submit(
    realm: &Topology,
    ingress: NodeId,
    group_id: Ulid,
    key: &str,
) -> Result<AcceptedSubmission, SubmitJobError> {
    let mut spec = execution_spec(46);
    spec.group_id = group_id;
    let submission = ExternalSubmission {
        spec,
        created_by: realm.user_id,
        scope: keyed(key),
        workspace_mode: WorkspaceMode::None,
        workspace_bucket: None,
        retention_ms: aruna_ops_work::jobs::JOB_RETENTION_MS,
        auth_token: Some(realm.bearer_token()),
    };
    submit_external_job(realm.find(ingress).context.as_ref(), submission).await
}

/// Waits until `holder` answers for the job from its own records, cancelled or not. The realm
/// config is pulled here, so the passes its arrival starts on a node run here too.
async fn await_job(
    realm: &Topology,
    holder: NodeId,
    job_id: JobId,
    cancelled: bool,
) -> TestResult<()> {
    let node = realm.find(holder);
    let known = || async {
        let auth = realm.auth_context();
        let read = FamilyStatusOperation::new(&auth, job_id, unix_timestamp_millis());
        let status = drive(read, node.context.as_ref()).await.ok().flatten();
        status.is_some_and(|status| status.job.cancel_requested == cancelled)
    };
    wait_until("job reaches holder", holder, || async {
        if known().await {
            return true;
        }
        realm.reconcile_once().await;
        known().await
    })
    .await
}

/// Marks `fill` full, publishes the map and previews the disjoint target set.
async fn prepare_turnover(
    realm: &mut Topology,
    placement: &PlacementRef,
    fill: &[NodeId],
) -> TestResult<(u64, Vec<NodeId>)> {
    for node_id in fill {
        let mut entry = (realm.config.placement_entry(*node_id).cloned())
            .expect("every management node is mapped");
        entry.full = true;
        realm
            .mutate(0, RealmPlacementMutation::UpsertNode(entry))
            .await?;
    }
    let epoch = realm.publish_map(0).await?;
    let preview = preview_transition(
        &realm.config,
        placement.strategy_id,
        &[placement.shard],
        epoch,
    )?
    .pop()
    .expect("the preview covers the requested bucket");
    assert!(preview.disjoint, "the fixture must swap every holder");
    assert_eq!(preview.new_holders.len(), REPLICATION_FACTOR as usize);
    Ok((epoch, preview.new_holders))
}

/// Starts a transition of `placement` onto `epoch` with a nonzero grace.
async fn begin_turnover(
    realm: &mut Topology,
    placement: &PlacementRef,
    epoch: u64,
) -> TestResult<Ulid> {
    realm
        .start_transition(
            0,
            placement.strategy_id,
            vec![placement.shard],
            epoch,
            TransitionLimits {
                max_incomplete_buckets: 1,
                grace_ms: GRACE_MS,
            },
        )
        .await
}

fn topic_genesis(node: &TestNode, topic: irokle::TopicId) -> Option<irokle::OpId> {
    (node.net.document_sync_node().storage().topic_state(&topic))
        .expect("topic state reads")
        .map(|state| state.genesis)
}

fn actual_members(node: &TestNode, topic: irokle::TopicId) -> Option<Vec<[u8; 32]>> {
    let state = (node.net.document_sync_node().storage().topic_state(&topic))
        .expect("topic state reads")?;
    let mut members: Vec<[u8; 32]> = state.members.iter().map(|peer| *peer.as_bytes()).collect();
    members.sort_unstable();
    Some(members)
}

async fn assert_topic_members(
    realm: &Topology,
    holders: &[NodeId],
    topic: irokle::TopicId,
    expected: &[NodeId],
) -> TestResult<()> {
    let mut want: Vec<[u8; 32]> = expected.iter().map(|node| *node.as_bytes()).collect();
    want.sort_unstable();
    for holder in holders {
        let node = realm.find(*holder);
        wait_until("shard topic removes drained peers", *holder, || async {
            if actual_members(node, topic).as_ref() == Some(&want) {
                return true;
            }
            realm.reconcile_once().await;
            actual_members(node, topic).as_ref() == Some(&want)
        })
        .await?;
    }
    Ok(())
}

fn sorted(mut nodes: Vec<NodeId>) -> Vec<NodeId> {
    nodes.sort_by_key(|node_id| *node_id.as_bytes());
    nodes
}

fn joined(holders: &[NodeId], retained: NodeId) -> Vec<NodeId> {
    let mut nodes = holders.to_vec();
    nodes.push(retained);
    sorted(nodes)
}
