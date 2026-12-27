//! Decides after a start whether a restored node may serve: once it took in the realm settings and
//! rights of another node and compared each of its shards with another holder.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::document_apply::waiting::WaitingEvent;
use aruna_core::effects::{CatchUpEffect, Effect, NetEffect};
use aruna_core::events::CatchUpEvent;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::ADMIN_WAITING_KEYSPACE;
use aruna_core::node::state::hold_row;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::Key;

use crate::jobs::fence::catch_up_peers;
use crate::node::catch_up::catch_up_answer;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::shard::recovery::RecoveryStop;
use aruna_ops_identity::shard::restore::plan::{ShardRestoreCursor, shared_topic_peers};
use aruna_ops_identity::shard::restore::{RestorePassOperation, RestoredPass};
use aruna_ops_identity::shard::verify::{OpenShardsOperation, held_topics};

/// What a restored node still lacks before it may serve.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StartGap {
    #[error("the realm settings of another node")]
    Settings,
    #[error("the realm rights of another node")]
    Rights,
    #[error("the secrets and settings of users at another node")]
    Secrets,
    #[error("a comparison with another holder for {0} shards")]
    Shards(usize),
    #[error("changes that arrived and are not applied yet")]
    Changes,
}

/// How long a change may wait for an earlier one before the node serves without it. The earlier one
/// comes with the next exchange, unless no other node has it.
const LONGEST_WAIT_MS: u64 = 10 * 60 * 1_000;
/// Waiting changes read at once.
const WAITING_PAGE: usize = 256;

/// Lets a restored node serve once it caught up, by deleting its hold. Answers what it lacks
/// first, or nothing if it may serve: at once without a hold, on a device and in a realm without
/// other nodes.
#[derive(Debug, PartialEq)]
pub struct StartHoldOperation {
    local: NodeId,
    realm_id: RealmId,
    /// The nodes to ask: all `management` ones, then the others until one answers.
    peers: Vec<NodeId>,
    management: usize,
    asked: usize,
    targets: Vec<irokle::ActorClock>,
    /// The topics of the held shards, whose stored changes all have to be applied.
    topics: Vec<irokle::TopicId>,
    now_ms: u64,
    /// When this node started. The time before that says nothing about a change that waits.
    started_ms: u64,
    /// Whether the shards are done, and the settings, rights and secrets are asked for once more:
    /// others can have sent changes meanwhile that lay in their queue before.
    is_last: bool,
    step: HoldStep,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum HoldStep {
    Hold,
    Config,
    Round(StartGap),
    Applied(StartGap),
    Compare,
    /// The exchange can have changed which shards this node holds.
    Renewed,
    Count,
    Stored,
    Waiting,
    Release,
}

type HoldTurn = Result<Next<Option<StartGap>>, IoError>;

impl Operation for StartHoldOperation {
    type Output = Option<StartGap>;
    type Error = IoError;

    /// Runs alone while the node starts, and only a restore writes the row.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> HoldTurn {
        Ok(Next::Call(IoCall::Read(vec![hold_row()])))
    }

    fn next(&mut self, result: IoResult) -> HoldTurn {
        match self.step {
            HoldStep::Hold => match result.value()? {
                Some(_) => self.read_config(HoldStep::Config),
                None => Ok(Next::Done(None)),
            },
            HoldStep::Config => match result.child::<RealmConfigDocument, GetConfigError>()? {
                Ok(config) => self.configured(&config),
                Err(_) => Ok(Next::Done(Some(StartGap::Settings))),
            },
            HoldStep::Round(gap) => {
                match catch_up_answer(result)? {
                    CatchUpEvent::Counted { target } => {
                        self.targets.push(target);
                        self.asked += 1;
                    }
                    // The round stopped at its page limit, so the next one brings the rest.
                    CatchUpEvent::Partial => {}
                    // A silent node takes half a minute, so this try does not ask it again.
                    _ => {
                        self.peers.remove(self.asked);
                        self.management -= usize::from(self.asked < self.management);
                    }
                }
                self.round(gap)
            }
            HoldStep::Applied(gap) => match (catch_up_answer(result)?, gap) {
                (CatchUpEvent::Applied { covered: true }, StartGap::Settings) => {
                    self.begin(StartGap::Rights)
                }
                (CatchUpEvent::Applied { covered: true }, StartGap::Rights) => {
                    self.begin(StartGap::Secrets)
                }
                (CatchUpEvent::Applied { covered: true }, _) => Ok(match self.is_last {
                    true => self.read_waiting(None),
                    false => self.compare(ShardRestoreCursor::default()),
                }),
                _ => Ok(Next::Done(Some(gap))),
            },
            HoldStep::Compare => {
                let (pass, cursor) = result.child::<RestoredPass, IoError>()??;
                if !pass.enumerated {
                    return Ok(Next::Done(Some(StartGap::Settings)));
                }
                match pass.wrapped {
                    true => self.read_config(HoldStep::Renewed),
                    false => Ok(self.compare(cursor)),
                }
            }
            HoldStep::Renewed => match result.child::<RealmConfigDocument, GetConfigError>()? {
                Ok(config) => {
                    self.step = HoldStep::Count;
                    self.topics = held_topics(&config, self.local, self.realm_id);
                    let count = OpenShardsOperation::new(self.local, self.realm_id, &config);
                    Ok(Next::Call(IoCall::child(count)))
                }
                Err(_) => Ok(Next::Done(Some(StartGap::Settings))),
            },
            HoldStep::Count => match result.child::<usize, IoError>()?? {
                0 => {
                    let topics = std::mem::take(&mut self.topics);
                    self.ask(HoldStep::Stored, CatchUpEffect::Stored { topics })
                }
                open => Ok(Next::Done(Some(StartGap::Shards(open)))),
            },
            HoldStep::Stored => match catch_up_answer(result)? {
                CatchUpEvent::Applied { covered: true } => Ok(self.read_waiting(None)),
                _ => Ok(Next::Done(Some(StartGap::Changes))),
            },
            HoldStep::Waiting => {
                let (rows, next) = result.page()?;
                // One that cannot be read is never applied, however long the node waits.
                let mut waiting =
                    (rows.iter()).filter_map(|(_, row)| WaitingEvent::from_bytes(row).ok());
                let since = |one: WaitingEvent| one.since_ms.max(self.started_ms);
                if waiting.any(|one| self.now_ms.saturating_sub(since(one)) < LONGEST_WAIT_MS) {
                    return Ok(Next::Done(Some(StartGap::Changes)));
                }
                match next {
                    Some(_) => Ok(self.read_waiting(next)),
                    None if self.is_last => Ok(self.release()),
                    None => {
                        self.is_last = true;
                        self.begin(StartGap::Settings)
                    }
                }
            }
            HoldStep::Release => {
                result.done()?;
                Ok(Next::Done(None))
            }
        }
    }
}

impl StartHoldOperation {
    /// Decides for the node `local` that started at `started_ms`.
    pub fn new(local: NodeId, realm_id: RealmId, started_ms: u64) -> Self {
        Self {
            local,
            realm_id,
            peers: Vec::new(),
            management: 0,
            asked: 0,
            targets: Vec::new(),
            topics: Vec::new(),
            now_ms: 0,
            started_ms,
            is_last: false,
            step: HoldStep::Hold,
        }
    }

    fn read_config(&mut self, step: HoldStep) -> HoldTurn {
        self.step = step;
        let read = GetConfigOperation::new(self.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    /// Only a server that the settings name waits, and only for others.
    fn configured(&mut self, config: &RealmConfigDocument) -> HoldTurn {
        let others = shared_topic_peers(config, self.local);
        match config.node_kind(&self.local) {
            Some(kind) if !kind.is_sync_eligible() || others.is_empty() => {
                return Ok(self.release());
            }
            Some(_) => {}
            None => return Ok(Next::Done(Some(StartGap::Settings))),
        }
        self.peers = catch_up_peers(config, self.local);
        self.management = self.peers.len();
        let rest = others.into_iter().filter(|node| !self.peers.contains(node));
        let rest: Vec<_> = rest.collect();
        self.peers.extend(rest);
        self.begin(StartGap::Settings)
    }

    fn begin(&mut self, gap: StartGap) -> HoldTurn {
        self.asked = 0;
        self.targets.clear();
        self.round(gap)
    }

    fn round(&mut self, gap: StartGap) -> HoldTurn {
        let answered = !self.targets.is_empty() && self.asked >= self.management;
        let peer = self.peers.get(self.asked).filter(|_| !answered);
        let topic = self.topic(gap);
        match peer.copied() {
            Some(peer) => self.ask(HoldStep::Round(gap), CatchUpEffect::Round { topic, peer }),
            None if self.targets.is_empty() => Ok(Next::Done(Some(gap))),
            None => {
                let targets = std::mem::take(&mut self.targets);
                let applied = CatchUpEffect::Applied { topic, targets };
                self.ask(HoldStep::Applied(gap), applied)
            }
        }
    }

    fn topic(&self, gap: StartGap) -> irokle::TopicId {
        let realm_id = self.realm_id;
        let target = match gap {
            StartGap::Rights => DocumentTarget::RealmAuthorization { realm_id },
            // Secrets and the settings of users share this topic.
            StartGap::Secrets => DocumentTarget::WatchInterest {
                realm_id,
                node_id: self.local,
            },
            _ => DocumentTarget::RealmConfig { realm_id },
        };
        target.sync_topic_id(realm_id, &PlacementRef::NIL)
    }

    fn ask(&mut self, step: HoldStep, effect: CatchUpEffect) -> HoldTurn {
        self.step = step;
        let effect = Effect::Net(NetEffect::ConfigCatchUp(Box::new(effect)));
        Ok(Next::Call(IoCall::Effect(Box::new(effect))))
    }

    /// Exchanges the shards and compares each held one with another holder.
    fn compare(&mut self, cursor: ShardRestoreCursor) -> Next<Option<StartGap>> {
        self.step = HoldStep::Compare;
        let stop = RecoveryStop::default();
        let pass = RestorePassOperation::new(self.local, self.realm_id, cursor, stop);
        Next::Call(IoCall::child(pass))
    }

    /// A change that waits for an earlier one is applied nowhere, though its topic went on.
    fn read_waiting(&mut self, after: Option<Key>) -> Next<Option<StartGap>> {
        self.step = HoldStep::Waiting;
        Next::Call(IoCall::Page {
            space: ADMIN_WAITING_KEYSPACE,
            prefix: Key::from(&[][..]),
            after,
            limit: WAITING_PAGE,
        })
    }

    fn release(&mut self) -> Next<Option<StartGap>> {
        self.step = HoldStep::Release;
        Next::Call(IoCall::Delete(vec![hold_row()]))
    }
}

#[cfg(test)]
#[path = "start_hold_tests.rs"]
mod tests;
