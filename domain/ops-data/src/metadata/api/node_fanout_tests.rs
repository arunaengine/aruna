//! Drives node discovery and the node fanout through config, presence and node answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::metadata::MetadataEffect;
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::user::id::UserId;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

/// Asks every node for one number; the test answers with the number or the error it wants.
#[derive(Debug, PartialEq)]
struct Numbers;

impl NodeCalls for Numbers {
    type Part = u8;

    fn local(&self, _ask: &NodeAsk) -> Effect {
        Effect::Metadata(MetadataEffect::FlushGraph)
    }

    fn remote(&self, _ask: &NodeAsk, _timeout: Duration) -> Effect {
        Effect::Metadata(MetadataEffect::CacheGeneration)
    }

    fn read(
        &self,
        _node: NodeId,
        _local: bool,
        event: Event,
    ) -> Result<NodePart<u8>, MetadataReadError> {
        match event {
            Event::Child(outcome) => {
                let number = outcome.take::<u8, MetadataReadError>();
                let number = number.ok_or(MetadataReadError::Unavailable)??;
                Ok((number, ShardSet::default()))
            }
            _ => Err(MetadataReadError::Unavailable),
        }
    }
}

fn answer(result: Result<u8, MetadataReadError>) -> GroupResult {
    GroupResult::Done(Box::new(Event::Child(ChildOutcome::new(result))))
}

fn finished(results: Vec<GroupResult>) -> IoResult {
    IoResult::Group(GroupEvent::Finished { results })
}

fn fanout(
    mode: ApiQueryMode,
    targets: Option<Vec<NodeId>>,
    partial: bool,
) -> NodeFanoutOperation<Numbers> {
    let scope = MetadataFanoutScope::new(Some(mode), targets, partial);
    let label = MetadataFanoutOperation::Query;
    let mut fanout = NodeFanoutOperation::new((realm(), node(1)), scope, label, Numbers);
    fanout.stamp(1_000);
    fanout
}

fn group(next: Result<Next<FanoutParts<u8>>, MetadataApiError>) -> EffectGroup {
    match next {
        Ok(Next::Call(IoCall::Group(group))) => group,
        _ => panic!("expected a group"),
    }
}

#[test]
fn discovery_without_config() {
    let mut discovery = DiscoveryOperation::new(realm(), node(1));
    assert!(matches!(
        discovery.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let missing = Err::<RealmConfigDocument, _>(GetConfigError::DocumentNotFound);
    let Ok(Next::Done(found)) = discovery.next(IoResult::Child(ChildOutcome::new(missing))) else {
        panic!("expected a local-only discovery");
    };
    assert_eq!(
        found,
        RealmNodeDiscovery {
            nodes: vec![node(1)],
            failed: true
        }
    );
}

#[test]
fn silent_server_counts() {
    // A server whose presence ran out is not asked, but the answer does not count as complete.
    let mut config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
    for seed in [1, 2, 3] {
        config.ensure_node(node(seed), RealmNodeKind::Server);
    }
    let owner = UserId::nil(realm());
    config.ensure_node(node(4), RealmNodeKind::User { owner });
    let discovery = DiscoveryOperation::new(realm(), node(1));
    for (present, failed) in [(vec![2, 3], false), (vec![2], true)] {
        let expires = present.iter().map(|seed| (node(*seed), 60)).collect();
        let presence = RealmPresence::new(expires, false);
        let found = discovery.discovered(&config, Some(presence));
        assert_eq!(found.failed, failed, "{present:?}");
        assert_eq!(found.nodes.len(), present.len() + 1);
    }
}

#[test]
fn late_discovery_local() {
    let mut fanout = fanout(ApiQueryMode::Distributed, None, true);
    group(fanout.first());
    let asked = group(fanout.next(finished(vec![GroupResult::Unfinished])));
    assert_eq!(asked.members.len(), 1);
    let Ok(Next::Done((parts, stats))) = fanout.next(finished(vec![answer(Ok(3))])) else {
        panic!("expected this node's answer");
    };
    assert_eq!(parts, vec![(node(1), 3)]);
    assert!(stats.discovery_failed);
    assert_eq!(stats.nodes_failed, 1);
}

#[test]
fn strict_discovery_fails() {
    let mut fanout = fanout(ApiQueryMode::Distributed, None, false);
    group(fanout.first());
    let failed = fanout.next(finished(vec![GroupResult::Unfinished]));
    assert!(matches!(failed, Err(MetadataApiError::ServiceUnavailable)));
}

#[test]
fn local_asks_self() {
    let mut fanout = fanout(ApiQueryMode::Local, None, false);
    let asked = group(fanout.first());
    assert!(matches!(
        asked.members.as_slice(),
        [Effect::Metadata(MetadataEffect::FlushGraph)]
    ));
    assert_eq!(
        asked.form,
        GroupForm::All {
            deadline: Some(DISTRIBUTED_QUERY_DEADLINE)
        }
    );
    let Ok(Next::Done((parts, stats))) = fanout.next(finished(vec![answer(Ok(7))])) else {
        panic!("expected this node's answer");
    };
    assert_eq!(parts, vec![(node(1), 7)]);
    assert_eq!(stats.nodes_queried, 1);
}

#[test]
fn local_error_maps() {
    let mut fanout = fanout(ApiQueryMode::Local, None, true);
    group(fanout.first());
    let failed = fanout.next(finished(vec![answer(Err(MetadataReadError::Forbidden))]));
    assert!(matches!(failed, Err(MetadataApiError::Forbidden)));
}

#[test]
fn targets_ask_peers() {
    let mut fanout = fanout(
        ApiQueryMode::Distributed,
        Some(vec![node(2), node(1), node(2)]),
        true,
    );
    let asked = group(fanout.first());
    assert_eq!(asked.members.len(), 2);
    let Ok(Next::Done((parts, stats))) =
        fanout.next(finished(vec![answer(Ok(1)), GroupResult::Unfinished]))
    else {
        panic!("expected a partial answer");
    };
    assert_eq!(parts.len(), 1);
    assert_eq!((stats.nodes_queried, stats.nodes_failed), (2, 1));
    assert_eq!(stats.failed_partitions.len(), 1);
}

#[test]
fn strict_fanout_fails() {
    let mut fanout = fanout(
        ApiQueryMode::Distributed,
        Some(vec![node(1), node(2)]),
        false,
    );
    group(fanout.first());
    let failed = fanout.next(finished(vec![answer(Ok(1)), GroupResult::Unfinished]));
    assert!(matches!(failed, Err(MetadataApiError::ServiceUnavailable)));
}

#[test]
fn peer_denial_fails() {
    let mut fanout = fanout(
        ApiQueryMode::Distributed,
        Some(vec![node(1), node(2)]),
        true,
    );
    group(fanout.first());
    let denied = vec![answer(Ok(1)), answer(Err(MetadataReadError::Forbidden))];
    assert!(matches!(
        fanout.next(finished(denied)),
        Err(MetadataApiError::Forbidden)
    ));
}

#[test]
fn rejected_token_skipped() {
    let mut fanout = fanout(
        ApiQueryMode::Distributed,
        Some(vec![node(1), node(2)]),
        true,
    );
    group(fanout.first());
    let rejected = vec![answer(Ok(1)), answer(Err(MetadataReadError::Unauthorized))];
    let Ok(Next::Done((parts, stats))) = fanout.next(finished(rejected)) else {
        panic!("expected a partial answer");
    };
    assert_eq!(parts.len(), 1);
    assert_eq!(stats.nodes_failed, 1);
}

#[test]
fn skipped_nodes_unasked() {
    let scope = MetadataFanoutScope::new(
        Some(ApiQueryMode::Distributed),
        Some(vec![node(1), node(2)]),
        true,
    )
    .with_skip(vec![node(2)]);
    let label = MetadataFanoutOperation::Query;
    let mut fanout = NodeFanoutOperation::new((realm(), node(1)), scope, label, Numbers);
    fanout.stamp(1_000);
    assert_eq!(group(fanout.first()).members.len(), 1);
}

#[test]
fn deadline_bounds_peers() {
    let mut fanout = fanout(ApiQueryMode::Distributed, None, true).until(4_000);
    fanout.stamp(1_000);
    let discovery = group(fanout.first());
    assert_eq!(
        discovery.form,
        GroupForm::All {
            deadline: Some(Duration::from_secs(3))
        }
    );
}

/// More realm nodes than the fanout cap, this node first.
fn many_nodes() -> Vec<NodeId> {
    (0..=QUERY_MAX_NODES as u8)
        .map(|index| node(60 + index))
        .collect()
}

fn capped(skip: Vec<NodeId>, partial: bool) -> NodeFanoutOperation<Numbers> {
    let nodes = many_nodes();
    let scope = MetadataFanoutScope::new(
        Some(ApiQueryMode::Distributed),
        Some(nodes.clone()),
        partial,
    )
    .with_skip(skip);
    let label = MetadataFanoutOperation::BucketSearch;
    let mut fanout = NodeFanoutOperation::new((realm(), nodes[0]), scope, label, Numbers);
    fanout.stamp(1_000);
    fanout
}

/// The nodes a capped fanout asked, answered each with a number.
fn asked(fanout: &mut NodeFanoutOperation<Numbers>) -> Vec<NodeId> {
    let members = group(fanout.first()).members.len();
    let FanoutStage::Nodes(nodes) = &fanout.stage else {
        panic!("expected the node group");
    };
    assert_eq!(nodes.len(), members);
    nodes.iter().map(|ask| ask.node).collect()
}

#[test]
fn capped_fanout_incomplete() {
    // A cut node set must not reach a caller that refused partial results as complete.
    let mut fanout = capped(Vec::new(), false);
    let nodes = asked(&mut fanout);
    let answers = nodes.iter().map(|_| answer(Ok(1))).collect();
    assert!(matches!(
        fanout.next(finished(answers)),
        Err(MetadataApiError::ServiceUnavailable)
    ));
}

#[test]
fn names_capped_nodes() {
    // The nodes the cap leaves out are named, and skipping the asked ones reaches them next.
    let mut fanout = capped(Vec::new(), true);
    let first = asked(&mut fanout);
    assert_eq!(first.len(), QUERY_MAX_NODES);
    let answers = first.iter().map(|_| answer(Ok(1))).collect();
    let Ok(Next::Done((_, stats))) = fanout.next(finished(answers)) else {
        panic!("expected a partial answer");
    };
    let [left_out] = stats.omitted[..] else {
        panic!("one node is left out: {:?}", stats.omitted);
    };
    assert!(!first.contains(&left_out));
    let mut next = capped(first, true);
    let second = asked(&mut next);
    assert!(second.contains(&left_out));
}

fn realm_config(nodes: u8) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
    config.seed_default_placement();
    for seed in 1..=nodes {
        config.ensure_node(
            node(seed),
            aruna_core::structs::identity::realm::RealmNodeKind::Server,
        );
    }
    config
}

/// A fanout over every document shard of `nodes` nodes, up to its first requests.
fn sharded(nodes: u8, partial: bool) -> NodeFanoutOperation<Numbers> {
    labeled(MetadataFanoutOperation::List, nodes, partial)
}

fn labeled(
    label: MetadataFanoutOperation,
    nodes: u8,
    partial: bool,
) -> NodeFanoutOperation<Numbers> {
    let scope = MetadataFanoutScope::new(None, None, partial).over_shards(None);
    let mut fanout = NodeFanoutOperation::new((realm(), node(1)), scope, label, Numbers);
    fanout.stamp(1_000);
    fanout.first().unwrap();
    let config = Ok::<_, GetConfigError>(realm_config(nodes));
    fanout
        .next(IoResult::Child(ChildOutcome::new(config)))
        .unwrap();
    fanout
}

fn asks(fanout: &NodeFanoutOperation<Numbers>) -> Vec<NodeAsk> {
    match &fanout.stage {
        FanoutStage::Nodes(asks) => asks.clone(),
        other => panic!("expected asked nodes, got {other:?}"),
    }
}

fn holder_facts(avoided: Vec<NodeId>) -> IoResult {
    let facts = aruna_core::heartbeat::HolderFacts {
        local: node(1),
        realm_id: realm(),
        held: Vec::new(),
        avoided,
    };
    let answer = NetEvent::Heartbeat(HeartbeatEvent::Holders(Box::new(facts)));
    IoResult::Event(Box::new(Event::Net(answer)))
}

// Three nodes with three copies: this node holds everything and asks nobody else.
#[test]
fn full_holder_alone() {
    let mut fanout = sharded(3, true);
    group(fanout.next(holder_facts(Vec::new())));
    let asks = asks(&fanout);
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0].node, node(1));
}

// A short read leaves a silent node soon while others hold its shards, whereas a query may take
// long, and the last holders get all the time that is left.
#[test]
fn short_reads_hurry() {
    let wait = |label, nodes| {
        let mut fanout = labeled(label, nodes, true);
        let asked = group(fanout.next(holder_facts(Vec::new())));
        match asked.form {
            GroupForm::All { deadline } => deadline,
            other => panic!("expected a round for all, got {other:?}"),
        }
    };
    let (list, query) = (
        MetadataFanoutOperation::List,
        MetadataFanoutOperation::Query,
    );
    assert_eq!(wait(list, 6), Some(QUICK_ROUND));
    assert_eq!(wait(query, 6), Some(DISTRIBUTED_QUERY_DEADLINE / 2));
    let scope = MetadataFanoutScope::new(None, None, true).over_shards(None);
    let mut alone = NodeFanoutOperation::new((realm(), node(1)), scope, list, Numbers);
    alone.stamp(1_000);
    alone.first().unwrap();
    let config = Ok::<_, GetConfigError>(realm_config(1));
    let asked = group(alone.next(IoResult::Child(ChildOutcome::new(config))));
    let deadline = Some(DISTRIBUTED_QUERY_DEADLINE);
    assert!(matches!(asked.form, GroupForm::All { deadline: left } if left == deadline));
}

// A node that fails or refuses shards is replaced by other holders of exactly those shards, and
// the answer is complete again.
#[test]
fn asks_other_holders() {
    let mut fanout = sharded(6, false);
    group(fanout.next(holder_facts(Vec::new())));
    let first = asks(&fanout);
    assert!(first.len() > 1 && first.len() < 6);
    let failed = first[1].clone();
    let results = (first.iter())
        .map(|ask| match *ask == failed {
            true => GroupResult::Unfinished,
            false => answer(Ok(1)),
        })
        .collect();
    group(fanout.next(finished(results)));
    let second = asks(&fanout);
    assert!(second.iter().all(|ask| ask.node != failed.node));
    let mut open = ShardSet::default();
    for ask in &second {
        open.merge(ask.shards.clone().unwrap());
    }
    assert_eq!(Some(open), failed.shards);
    let results = second.iter().map(|_| answer(Ok(1))).collect();
    // The silent node is remembered as avoided once the answer is out.
    let Ok(Next::Then {
        output: (parts, stats),
        calls,
    }) = fanout.next(finished(results))
    else {
        panic!("expected the parts and the avoided node");
    };
    assert_eq!(parts.len(), first.len() - 1 + second.len());
    assert_eq!((stats.nodes_failed, calls.len()), (0, 1));
    assert!(stats.failed_partitions.is_empty());
}

// Without any holder left the shards are missing: a strict answer fails, a partial one says so.
#[test]
fn missing_shards_reported() {
    let run = |partial: bool| {
        let mut fanout = sharded(6, partial);
        let mut turn = fanout.next(holder_facts(Vec::new()));
        loop {
            match turn {
                Ok(Next::Call(IoCall::Group(_))) => {
                    let results = (asks(&fanout).iter())
                        .map(|ask| match ask.node == node(1) {
                            true => answer(Ok(1)),
                            false => answer(Err(MetadataReadError::Unavailable)),
                        })
                        .collect();
                    turn = fanout.next(finished(results));
                }
                done => return done,
            }
        }
    };
    assert_eq!(run(false), Err(MetadataApiError::ServiceUnavailable));
    let Ok(Next::Done((parts, stats))) = run(true) else {
        panic!("expected the partial answer");
    };
    assert_eq!(parts, vec![(node(1), 1)]);
    assert!(stats.nodes_failed > 0 && !stats.failed_partitions.is_empty());
}

#[test]
fn shard_denial_fails() {
    for error in [MetadataReadError::Forbidden, MetadataReadError::Refused] {
        let mut fanout = sharded(6, true);
        group(fanout.next(holder_facts(Vec::new())));
        let results = (asks(&fanout).iter()).map(|_| answer(Err(error))).collect();
        let failed = fanout.next(finished(results));
        assert_eq!(failed, Err(map_read_error(error)));
    }
}
