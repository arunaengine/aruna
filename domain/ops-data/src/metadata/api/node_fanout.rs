//! Finds the realm's nodes and asks each of them, this node through its own call, under one
//! deadline, keeping the answers of the nodes that replied.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashSet;
use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm, NetEffect};
use aruna_core::events::{Event, GroupEvent, GroupResult, NetEvent};
use aruna_core::heartbeat::{HeartbeatEffect, HeartbeatEvent, MAX_HEARTBEAT_AGE};
use aruna_core::id::NodeId;
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::placement::cover::{ShardHolders, ShardSet, metadata_shards};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use tracing::{Span, warn};

use super::fanout::{ensure_query_mode, fanout_node_span};
use super::fanout_types::{
    MetadataFanoutOperation, MetadataFanoutScope, MetadataFanoutStats, RealmNodeDiscovery,
    ShardNeed,
};
use super::path_types::{deduplicate_fanout_nodes, select_fanout_nodes};
use super::preflight_types::authorized_realm_nodes;
use super::{
    ApiQueryMode, DISTRIBUTED_QUERY_DEADLINE, MetadataApiError, MetadataReadError,
    QUERY_FANOUT_LIMIT, QUERY_MAX_NODES, map_read_error,
};
use crate::metadata::create_document::resolve_metadata_id;
use crate::metadata::forward::holder_reads::{avoid_holders_call, peer_transport_fault};
use aruna_core::metadata::protocol::{
    MetadataTransportMessage, metadata_request, peer_reply, shard_answer, shard_frame,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::get_nodes::{
    GetNodesError, GetNodesOperation, REALM_DISCOVERY_TIMEOUT, RealmPresence,
};

/// The sync nodes of the realm that announce presence and this node, sorted by id. An unreadable
/// config, a failed presence lookup or invalid node ids leave this node alone and mark the
/// discovery as failed, as does a silent server, which may hold what the others lack.
#[derive(Debug, PartialEq)]
pub struct DiscoveryOperation {
    realm_id: RealmId,
    local_node: NodeId,
    stage: DiscoveryStage,
}

#[derive(Debug, PartialEq)]
enum DiscoveryStage {
    Config,
    Presence(RealmConfigDocument),
}

impl Operation for DiscoveryOperation {
    type Output = RealmNodeDiscovery;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<RealmNodeDiscovery>, MetadataApiError> {
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.realm_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<RealmNodeDiscovery>, MetadataApiError> {
        match std::mem::replace(&mut self.stage, DiscoveryStage::Config) {
            DiscoveryStage::Config => {
                let Ok(config) = result.child::<RealmConfigDocument, GetConfigError>()? else {
                    warn!("realm config unavailable; querying the local replica only");
                    return Ok(Next::Done(self.local_only()));
                };
                self.stage = DiscoveryStage::Presence(config);
                // Discovery is raced so a fanout degrades to the reachable nodes instead of
                // stalling behind offline peers.
                Ok(Next::Call(IoCall::Group(EffectGroup {
                    members: vec![child_member(GetNodesOperation::new(self.realm_id))],
                    limit: 1,
                    form: GroupForm::All {
                        deadline: Some(REALM_DISCOVERY_TIMEOUT),
                    },
                })))
            }
            DiscoveryStage::Presence(config) => {
                let IoResult::Group(GroupEvent::Finished { results }) = result else {
                    return Ok(Next::Done(self.discovered(&config, None)));
                };
                let presence = results
                    .into_iter()
                    .next()
                    .and_then(member_child::<_, GetNodesError>);
                let presence = match presence {
                    Some(Ok(presence)) => Some(presence),
                    Some(Err(error)) => {
                        warn!(error = %error, "realm node discovery failed, using best-effort local-only metadata results");
                        None
                    }
                    None => {
                        warn!(
                            "realm node discovery timed out, using best-effort local-only metadata results"
                        );
                        None
                    }
                };
                Ok(Next::Done(self.discovered(&config, presence)))
            }
        }
    }
}

impl DiscoveryOperation {
    pub fn new(realm_id: RealmId, local_node: NodeId) -> Self {
        Self {
            realm_id,
            local_node,
            stage: DiscoveryStage::Config,
        }
    }

    fn local_only(&self) -> RealmNodeDiscovery {
        RealmNodeDiscovery {
            nodes: vec![self.local_node],
            failed: true,
        }
    }

    fn discovered(
        &self,
        config: &RealmConfigDocument,
        presence: Option<RealmPresence>,
    ) -> RealmNodeDiscovery {
        let (nodes, failed) = match presence {
            // Bounded-stale candidates are allowed; an unreachable one is reported through the
            // partial-result fields.
            Some(presence) => match authorized_realm_nodes(config, presence.into_nodes()) {
                Ok(nodes) => {
                    let present = |node: &NodeId| *node == self.local_node || nodes.contains(node);
                    let servers = config.sync_eligible_nodes().unwrap_or_default();
                    let silent = !servers.iter().all(present);
                    (nodes, silent)
                }
                Err(error) => {
                    warn!(error = %error, "realm config contains invalid node ids; using local-only metadata results");
                    return self.local_only();
                }
            },
            None => (HashSet::new(), true),
        };
        let mut nodes = nodes.into_iter().collect::<Vec<_>>();
        if !nodes.contains(&self.local_node) {
            nodes.push(self.local_node);
        }
        nodes.sort_by_key(|node_id| node_id.to_string());
        RealmNodeDiscovery { nodes, failed }
    }
}

/// One node to ask, with the shards it answers for; without them it answers for all it has.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct NodeAsk {
    pub(super) node: NodeId,
    pub(super) shards: Option<ShardSet>,
}

/// One node's part and the asked shards it does not serve.
pub(super) type NodePart<T> = (T, ShardSet);

/// How one fanout asks a node and reads its answer.
pub(super) trait NodeCalls: Send + std::fmt::Debug + PartialEq + 'static {
    type Part: std::fmt::Debug + Send + PartialEq + 'static;

    /// The call this node answers itself.
    fn local(&self, ask: &NodeAsk) -> Effect;
    /// The request to a peer, bounded by `timeout`.
    fn remote(&self, ask: &NodeAsk, timeout: Duration) -> Effect;
    /// One node's answer to its call.
    fn read(
        &self,
        node: NodeId,
        local: bool,
        event: Event,
    ) -> Result<NodePart<Self::Part>, MetadataReadError>;
    /// Notes one node's result on its span.
    fn record(&self, _span: &Span, _result: &Result<Self::Part, MetadataReadError>) {}
}

/// How long a read that takes milliseconds waits for a node that others can stand in for.
const QUICK_ROUND: Duration = Duration::from_secs(2);

/// Every node's answer in the order asked, with how complete the fanout was.
pub(super) type FanoutParts<T> = (Vec<(NodeId, T)>, MetadataFanoutStats);

/// Asks this node alone in local mode, else the nodes of its scope within its deadline. A scope
/// over shards asks few nodes that serve them all, then others for each shard that failed; any
/// other scope asks `QUERY_MAX_NODES` realm nodes by rank. A forbidden or refused answer fails it.
#[derive(Debug, PartialEq)]
pub(super) struct NodeFanoutOperation<C: NodeCalls> {
    realm_id: RealmId,
    local_node: NodeId,
    scope: MetadataFanoutScope,
    label: MetadataFanoutOperation,
    calls: C,
    now_ms: u64,
    deadline_ms: Option<u64>,
    stage: FanoutStage,
    stats: MetadataFanoutStats,
    shards: ShardRounds<C::Part>,
}

#[derive(Debug, PartialEq)]
enum FanoutStage {
    Start,
    Discovery,
    /// The realm config that places the shards.
    Config,
    /// What this node knows about the holders of the shards.
    Holders,
    Nodes(Vec<NodeAsk>),
}

/// The progress of a fanout over shards.
#[derive(Debug, PartialEq)]
struct ShardRounds<T> {
    holders: ShardHolders,
    /// Shards no answer covers yet.
    open: ShardSet,
    doubtful: Vec<NodeId>,
    parts: Vec<(NodeId, T)>,
    failed: Vec<NodeAsk>,
    /// Nodes that did not answer in time or were not reachable.
    silent: Vec<NodeId>,
}

impl<T> Default for ShardRounds<T> {
    fn default() -> Self {
        Self {
            holders: ShardHolders::default(),
            open: ShardSet::default(),
            doubtful: Vec::new(),
            parts: Vec::new(),
            failed: Vec::new(),
            silent: Vec::new(),
        }
    }
}

type FanoutTurn<T> = Result<Next<FanoutParts<T>>, MetadataApiError>;

impl<C: NodeCalls> Operation for NodeFanoutOperation<C> {
    type Output = FanoutParts<C::Part>;
    type Error = MetadataApiError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        let budget = DISTRIBUTED_QUERY_DEADLINE.as_millis() as u64;
        self.deadline_ms
            .get_or_insert(now_ms.saturating_add(budget));
    }

    fn first(&mut self) -> FanoutTurn<C::Part> {
        ensure_query_mode(&self.scope.mode);
        if self.scope.mode == Some(ApiQueryMode::Local) {
            return self.ask(vec![self.unlimited(self.local_node)], self.remaining());
        }
        match self.scope.target_nodes.take() {
            Some(nodes) => {
                let discovery = RealmNodeDiscovery {
                    nodes: deduplicate_fanout_nodes(nodes),
                    failed: false,
                };
                self.discovered(discovery)
            }
            None if self.scope.by_shard.is_some() => {
                self.stage = FanoutStage::Config;
                let config = GetConfigOperation::new(self.realm_id);
                Ok(Next::Call(IoCall::child(config)))
            }
            None => {
                self.stage = FanoutStage::Discovery;
                let discovery = DiscoveryOperation::new(self.realm_id, self.local_node);
                Ok(Next::Call(IoCall::Group(EffectGroup {
                    members: vec![child_member(discovery)],
                    limit: 1,
                    form: GroupForm::All {
                        deadline: Some(self.remaining()),
                    },
                })))
            }
        }
    }

    fn next(&mut self, result: IoResult) -> FanoutTurn<C::Part> {
        match std::mem::replace(&mut self.stage, FanoutStage::Start) {
            FanoutStage::Start => Err(MetadataApiError::Internal("fanout not started".to_string())),
            FanoutStage::Discovery => {
                let discovery = finished(result)?
                    .into_iter()
                    .next()
                    .and_then(member_child::<_, MetadataApiError>);
                let discovery = match discovery {
                    Some(Ok(discovery)) => discovery,
                    _ => RealmNodeDiscovery {
                        nodes: vec![self.local_node],
                        failed: true,
                    },
                };
                self.discovered(discovery)
            }
            FanoutStage::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                self.placed(config.ok())
            }
            FanoutStage::Holders => {
                self.shards.doubtful = doubtful_nodes(result, &self.shards.holders);
                self.ask_shards()
            }
            FanoutStage::Nodes(_) if self.scope.mode == Some(ApiQueryMode::Local) => {
                Ok(Next::Done(self.local_answer(finished(result)?)?))
            }
            FanoutStage::Nodes(asks) if asks.iter().any(|ask| ask.shards.is_some()) => {
                self.shard_answers(asks, finished(result)?)
            }
            FanoutStage::Nodes(asks) => Ok(Next::Done(self.answers(asks, finished(result)?)?)),
        }
    }
}

impl<C: NodeCalls> NodeFanoutOperation<C> {
    pub(super) fn new(
        (realm_id, local_node): (RealmId, NodeId),
        scope: MetadataFanoutScope,
        label: MetadataFanoutOperation,
        calls: C,
    ) -> Self {
        Self {
            realm_id,
            local_node,
            deadline_ms: None,
            scope,
            label,
            calls,
            now_ms: 0,
            stage: FanoutStage::Start,
            stats: MetadataFanoutStats::default(),
            shards: ShardRounds::default(),
        }
    }

    /// Bounds the fanout by `deadline_ms` on the runner's clock; by default it is the
    /// distributed query deadline from its first step.
    pub(super) fn until(mut self, deadline_ms: u64) -> Self {
        self.deadline_ms = Some(deadline_ms);
        self
    }

    fn remaining(&self) -> Duration {
        let deadline = self.deadline_ms.unwrap_or(self.now_ms);
        Duration::from_millis(deadline.saturating_sub(self.now_ms))
    }

    fn unlimited(&self, node: NodeId) -> NodeAsk {
        NodeAsk { node, shards: None }
    }

    fn ask(&mut self, asks: Vec<NodeAsk>, wait: Duration) -> FanoutTurn<C::Part> {
        let members = (asks.iter())
            .map(|ask| match ask.node == self.local_node {
                true => self.calls.local(ask),
                false => self.calls.remote(ask, wait),
            })
            .collect();
        self.stage = FanoutStage::Nodes(asks);
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members,
            limit: QUERY_FANOUT_LIMIT,
            form: GroupForm::All {
                deadline: Some(wait),
            },
        })))
    }

    fn subject(&self) -> Vec<u8> {
        let label = self.label.label();
        let mut subject = Vec::with_capacity(32 + label.len() + 32 + 32);
        subject.extend_from_slice(self.realm_id.as_bytes());
        subject.extend_from_slice(label.as_bytes());
        if let Some(request_subject) = self.scope.subject {
            subject.extend_from_slice(&request_subject);
        }
        subject.extend_from_slice(self.local_node.as_bytes());
        subject
    }

    /// Finds the shards of the request and their holders. Without a readable config this node
    /// answers alone for what it has, and the discovery counts as failed.
    fn placed(&mut self, config: Option<RealmConfigDocument>) -> FanoutTurn<C::Part> {
        let Some(config) = config else {
            return self.discovered(RealmNodeDiscovery {
                nodes: vec![self.local_node],
                failed: true,
            });
        };
        let shards = match self.scope.by_shard {
            Some(ShardNeed::Document(document_id)) => {
                let placement = resolve_metadata_id(&config, self.realm_id, None, document_id);
                placement.into_iter().collect()
            }
            Some(ShardNeed::All(group_id)) => metadata_shards(&config, group_id),
            None => ShardSet::default(),
        };
        if shards.is_empty() {
            return self.discovered(RealmNodeDiscovery {
                nodes: vec![self.local_node],
                failed: false,
            });
        }
        self.shards.holders = ShardHolders::new(&config, &shards);
        self.shards.open = shards;
        let mut peers = self.shards.holders.nodes();
        peers.retain(|node| *node != self.local_node);
        if peers.is_empty() {
            return self.ask_shards();
        }
        self.stage = FanoutStage::Holders;
        let facts = HeartbeatEffect::Holders {
            holders: peers,
            now_ms: self.now_ms,
        };
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Net(
            NetEffect::Heartbeat(Box::new(facts)),
        )))))
    }

    /// Asks for the open shards, or ends the fanout once no node is left for any of them. While
    /// another holder is left, a round takes at most half of the time that remains, and for a
    /// short read not longer than [`QUICK_ROUND`].
    fn ask_shards(&mut self) -> FanoutTurn<C::Part> {
        let subject = self.subject();
        let rounds = &self.shards;
        let cover =
            (rounds.holders).cover(&rounds.open, self.local_node, &rounds.doubtful, &subject);
        let remaining = self.remaining();
        if cover.nodes.is_empty() || remaining.is_zero() {
            return self.shards_done();
        }
        let wait = match rounds.holders.spare(&cover) {
            true if self.label == MetadataFanoutOperation::Query => remaining / 2,
            true => QUICK_ROUND.min(remaining / 2),
            false => remaining,
        };
        let asks = (cover.nodes.into_iter())
            .map(|(node, shards)| NodeAsk {
                node,
                shards: Some(shards),
            })
            .collect();
        self.ask(asks, wait)
    }

    fn shard_answers(
        &mut self,
        asks: Vec<NodeAsk>,
        results: Vec<GroupResult>,
    ) -> FanoutTurn<C::Part> {
        let mut results = results.into_iter();
        for ask in asks {
            let member = results.next();
            // A query may just be slow, so only the short reads tell that a node is out of reach.
            let silent = self.label != MetadataFanoutOperation::Query
                && member.as_ref().is_none_or(|member| {
                    matches!(member, GroupResult::Unfinished) || peer_transport_fault(member)
                });
            let shards = ask.shards.clone().unwrap_or_default();
            match self.node_result(ask.node, member) {
                Ok((part, refused)) => {
                    self.shards.holders.exclude(ask.node, &refused);
                    self.shards.open.remove(&shards, &refused);
                    self.shards.parts.push((ask.node, part));
                }
                // As in `answers`: another holder of the shards would refuse the query too.
                Err(error @ (MetadataReadError::Forbidden | MetadataReadError::Refused)) => {
                    return Err(map_read_error(error));
                }
                Err(error) => {
                    warn!(node_id = ?ask.node, operation = self.label.label(), ?error, "metadata shards are asked of another holder");
                    self.shards.holders.exclude(ask.node, &shards);
                    if silent && ask.node != self.local_node {
                        self.shards.silent.push(ask.node);
                    }
                    self.shards.failed.push(ask);
                }
            }
        }
        match self.shards.open.is_empty() {
            true => self.shards_done(),
            false => self.ask_shards(),
        }
    }

    /// The parts of every shard that was answered; open shards make the answer partial.
    fn shards_done(&mut self) -> FanoutTurn<C::Part> {
        let rounds = std::mem::take(&mut self.shards);
        let open = |ask: &NodeAsk| {
            let shards = ask.shards.iter().flat_map(ShardSet::iter);
            shards.into_iter().any(|shard| rounds.open.contains(&shard))
        };
        let failed_partitions = deduplicate_fanout_nodes(
            (rounds.failed.iter().filter(|ask| open(ask)))
                .map(|ask| ask.node)
                .collect(),
        );
        let missing = !rounds.open.is_empty();
        if missing && !self.scope.allow_partial {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        let asked = (rounds.parts.iter().map(|(node, _)| *node))
            .chain(rounds.failed.iter().map(|ask| ask.node));
        let stats = MetadataFanoutStats {
            nodes_queried: deduplicate_fanout_nodes(asked.collect()).len(),
            nodes_failed: failed_partitions.len().max(usize::from(missing)),
            // A shard that names no holder at all is a failed discovery, not a failed node.
            discovery_failed: missing && failed_partitions.is_empty(),
            failed_partitions,
            omitted: Vec::new(),
        };
        Span::current().record("node_count", stats.nodes_queried as u64);
        let output = (rounds.parts, stats);
        Ok(match rounds.silent.is_empty() {
            true => Next::Done(output),
            false => Next::Then {
                output,
                calls: vec![avoid_holders_call(rounds.silent, self.now_ms)],
            },
        })
    }

    fn discovered(&mut self, discovery: RealmNodeDiscovery) -> FanoutTurn<C::Part> {
        let discovery_failed = self.scope.discovery_failed || discovery.failed;
        let mut nodes = discovery.nodes;
        nodes.retain(|node_id| !self.scope.skip.contains(node_id));
        if discovery_failed && !self.scope.allow_partial {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        let mut omitted = Vec::new();
        if nodes.len() > QUERY_MAX_NODES {
            let selected = select_fanout_nodes(&nodes, self.local_node, &self.subject());
            omitted = (nodes.iter().copied())
                .filter(|node_id| !selected.contains(node_id))
                .collect();
            nodes = selected;
        }
        Span::current().record("node_count", nodes.len() as u64);
        self.stats = MetadataFanoutStats {
            nodes_queried: nodes.len(),
            nodes_failed: omitted.len() + usize::from(discovery_failed),
            failed_partitions: Vec::new(),
            discovery_failed,
            omitted,
        };
        let asks = nodes.into_iter().map(|node| self.unlimited(node)).collect();
        self.ask(asks, self.remaining())
    }

    /// One node's result; a member that did not finish in time is unavailable.
    fn node_result(
        &self,
        node: NodeId,
        member: Option<GroupResult>,
    ) -> Result<NodePart<C::Part>, MetadataReadError> {
        let local = node == self.local_node;
        let span = fanout_node_span(self.label, node, local);
        let result = match member {
            Some(GroupResult::Done(event)) => self.calls.read(node, local, *event),
            _ => Err(MetadataReadError::Unavailable),
        };
        let (result, refused) = match result {
            Ok((part, refused)) => (Ok(part), refused),
            Err(error) => (Err(error), ShardSet::default()),
        };
        self.calls.record(&span, &result);
        result.map(|part| (part, refused))
    }

    fn local_answer(
        &self,
        results: Vec<GroupResult>,
    ) -> Result<FanoutParts<C::Part>, MetadataApiError> {
        let node = self.local_node;
        let result = self.node_result(node, results.into_iter().next());
        let (part, _) = result.map_err(map_read_error)?;
        let stats = MetadataFanoutStats {
            nodes_queried: 1,
            ..MetadataFanoutStats::default()
        };
        Ok((vec![(node, part)], stats))
    }

    fn answers(
        &mut self,
        asks: Vec<NodeAsk>,
        results: Vec<GroupResult>,
    ) -> Result<FanoutParts<C::Part>, MetadataApiError> {
        let mut stats = std::mem::take(&mut self.stats);
        let mut parts = Vec::with_capacity(asks.len());
        let mut auth_error = None;
        let mut not_found = false;
        let mut results = results.into_iter();
        for NodeAsk { node, .. } in asks {
            match self.node_result(node, results.next()) {
                Ok((part, _)) => parts.push((node, part)),
                // A rejected forwarded credential is a failed partition; local authorization
                // already vouched for the caller.
                Err(MetadataReadError::Unauthorized) => {
                    stats.nodes_failed += 1;
                    stats.failed_partitions.push(node);
                    warn!(node_id = ?node, operation = self.label.label(), "distributed metadata skipped unauthorized node result");
                }
                // An authenticated denial anywhere fails the whole query. So does a refusal, since
                // one store with the rows of all nodes would refuse the query too.
                Err(error @ (MetadataReadError::Forbidden | MetadataReadError::Refused)) => {
                    stats.nodes_failed += 1;
                    stats.failed_partitions.push(node);
                    auth_error.get_or_insert(map_read_error(error));
                }
                Err(MetadataReadError::NotFound) => {
                    stats.nodes_failed += 1;
                    stats.failed_partitions.push(node);
                    not_found = true;
                }
                Err(MetadataReadError::Unavailable | MetadataReadError::TooLarge) => {
                    stats.nodes_failed += 1;
                    stats.failed_partitions.push(node);
                    warn!(node_id = ?node, operation = self.label.label(), error = "unavailable", "distributed metadata skipped failed node result");
                }
            }
        }
        if let Some(error) = auth_error {
            return Err(error);
        }
        if not_found {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        // Nodes omitted by the fanout cap truncate the answer, so a caller that asked for a
        // complete result must not be told it is complete.
        if !self.scope.allow_partial && stats.nodes_failed > 0 {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        Ok((parts, stats))
    }
}

/// The realm's discovery as one group member bounded by `wait`.
pub(super) fn discovery_call(realm_id: RealmId, local_node: NodeId, wait: Duration) -> IoCall {
    IoCall::Group(EffectGroup {
        members: vec![child_member(DiscoveryOperation::new(realm_id, local_node))],
        limit: 1,
        form: GroupForm::All {
            deadline: Some(wait),
        },
    })
}

/// The discovery a [`discovery_call`] answered; one that failed or ran late leaves this node
/// alone and marks the discovery as failed.
pub(super) fn discovery_answer(result: IoResult, local_node: NodeId) -> RealmNodeDiscovery {
    let found = match result {
        IoResult::Group(GroupEvent::Finished { results }) => (results.into_iter().next())
            .and_then(member_child::<RealmNodeDiscovery, MetadataApiError>),
        _ => None,
    };
    match found {
        Some(Ok(discovery)) => discovery,
        _ => RealmNodeDiscovery {
            nodes: vec![local_node],
            failed: true,
        },
    }
}

/// The results of a finished group.
fn finished(result: IoResult) -> Result<Vec<GroupResult>, MetadataApiError> {
    match result {
        IoResult::Group(GroupEvent::Finished { results }) => Ok(results),
        other => Err(MetadataApiError::Internal(format!(
            "expected the fanout group, got {}",
            other.label()
        ))),
    }
}

/// The holders this node avoids for now or has no current heartbeat of. They are asked last.
fn doubtful_nodes(result: IoResult, holders: &ShardHolders) -> Vec<NodeId> {
    let Ok(Event::Net(NetEvent::Heartbeat(HeartbeatEvent::Holders(facts)))) = result.event() else {
        return Vec::new();
    };
    let current = |node: &NodeId| {
        !facts.avoided.contains(node)
            && (facts.held.iter()).any(|held| {
                held.node_id == *node && held.age_ms < MAX_HEARTBEAT_AGE.as_millis() as u64
            })
    };
    let mut nodes = holders.nodes();
    nodes.retain(|node| !current(node));
    nodes
}

/// The request of `message` to the asked node within `timeout`. A message that cannot be encoded
/// reaches the peer empty, which answers it as unavailable.
pub(super) fn peer_request(
    ask: &NodeAsk,
    message: &MetadataTransportMessage,
    timeout: Duration,
) -> Effect {
    let frame = shard_frame(message, ask.shards.as_ref()).unwrap_or_default();
    let request = metadata_request(ask.node, frame, timeout);
    Effect::Net(NetEffect::MetadataRequest(Box::new(request)))
}

/// The decoded answer of `node` to a [`peer_request`] member.
pub(super) fn peer_answer(
    node: NodeId,
    event: Event,
) -> Result<NodePart<MetadataTransportMessage>, MetadataReadError> {
    match peer_reply(node, IoResult::Event(Box::new(event)))? {
        Ok(message) => shard_answer(message),
        Err(_) => Err(MetadataReadError::Unavailable),
    }
}

/// The output of a child member; any failure of the child reads as unavailable.
pub(super) fn child_part<T: 'static, E: 'static>(
    event: Event,
) -> Result<NodePart<T>, MetadataReadError> {
    let Event::Child(outcome) = event else {
        return Err(MetadataReadError::Unavailable);
    };
    let part = outcome.take::<T, E>().and_then(Result::ok);
    Ok((
        part.ok_or(MetadataReadError::Unavailable)?,
        ShardSet::default(),
    ))
}

/// The child result a group member answered with, when it has these types.
pub(super) fn member_child<T: 'static, E: 'static>(member: GroupResult) -> Option<Result<T, E>> {
    member.child_outcome()
}

fn child_member<O>(operation: O) -> Effect
where
    O: Operation + Send + 'static,
    O::Output: std::fmt::Debug + Send + PartialEq + 'static,
    O::Error: std::fmt::Debug + Send + PartialEq + 'static,
{
    Effect::SubOperation(boxed_suboperation(operation, |result| {
        Event::Child(ChildOutcome::new(result))
    }))
}

#[cfg(test)]
#[path = "node_fanout_tests.rs"]
mod call_tests;
