//! Emits an origin watch event after its commit: expands it for this node's inboxes when this
//! node holds a matching watch, and forwards it once to each remote holder the interest names.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::notification::NotificationTransportMessage;
use aruna_core::structs::execution::notification_watch::{
    WatchEvent, WatchInterestTable, watch_path_matches,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use tracing::warn;
use ulid::Ulid;

use crate::notifications::client::{HolderRequestOperation, RemoteError};
use crate::notifications::placement::filter_local_subscriptions;
use crate::notifications::unexpected_event;
use crate::notifications::watch::digest::{InterestError, InterestOperation};
use crate::notifications::watch::expansion::{ExpandError, ExpandOutcome, WatchExpandOperation};
use crate::notifications::watch::listing::{ListWatchesOperation, WatchPage, WatchScope};
use crate::notifications::watch::records::WatchSubscriptionError;
use crate::notifications::watch::table::RebuildTableOperation;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};

type Turn = Result<Next<Vec<NodeId>>, IoError>;

/// Post-commit emission of an origin watch event to the holders this node's interest matches
/// and to this node when it holds a matching watch; answers the holders it is still open for. A
/// node without a net handle emits nothing.
#[derive(Debug, PartialEq)]
pub struct EmitEventOperation {
    event: WatchEvent,
    only: Option<Vec<NodeId>>,
    rebuilt: bool,
    state: EventState,
}

#[derive(Debug, Default, PartialEq)]
enum EventState {
    #[default]
    Holders,
    Rebuild,
    Update,
    Emit,
}

impl Operation for EmitEventOperation {
    type Output = Vec<NodeId>;
    type Error = IoError;

    fn first(&mut self) -> Turn {
        self.ask_holders()
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::take(&mut self.state) {
            EventState::Holders => match result.event()? {
                Event::Net(NetEvent::WatchHolders(None)) => Ok(Next::Done(Vec::new())),
                Event::Net(NetEvent::WatchHolders(Some((local, Some(holders))))) => {
                    self.state = EventState::Emit;
                    let emit = EmitWatchOperation::new(self.event.clone(), local, holders);
                    let emit = emit.only(self.only.clone());
                    Ok(Next::Call(IoCall::child(emit)))
                }
                Event::Net(NetEvent::WatchHolders(Some((_, None)))) => {
                    if self.rebuilt {
                        return Err(IoError::Storage(
                            aruna_core::errors::StorageError::ReadError(
                                "watch interest cache remained unavailable".to_string(),
                            ),
                        ));
                    }
                    self.rebuilt = true;
                    self.state = EventState::Rebuild;
                    let rebuild = RebuildTableOperation::realm(self.event.realm_id);
                    Ok(Next::Call(IoCall::child(rebuild)))
                }
                other => Err(unexpected_event("NetEvent::WatchHolders", &other)),
            },
            EventState::Rebuild => match result.child::<WatchInterestTable, InterestError>()? {
                Ok(mut table) => {
                    let realm_id = self.event.realm_id;
                    let nodes = Some(table.take_realm(realm_id));
                    self.state = EventState::Update;
                    let update = NetEffect::UpdateRealmInterest { realm_id, nodes };
                    Ok(Next::Call(IoCall::from(Effect::Net(update))))
                }
                Err(InterestError::Io(error)) => Err(error),
                Err(InterestError::Encode(reason)) => Err(IoError::Codec(reason)),
            },
            EventState::Update => match result.event()? {
                Event::Net(NetEvent::Recorded) => self.ask_holders(),
                other => Err(unexpected_event("NetEvent::Recorded", &other)),
            },
            EventState::Emit => result.child::<Vec<NodeId>, IoError>()?.map(Next::Done),
        }
    }
}

impl EmitEventOperation {
    pub fn new(event: WatchEvent) -> Self {
        Self {
            event,
            only: None,
            rebuilt: false,
            state: EventState::Holders,
        }
    }

    fn ask_holders(&mut self) -> Turn {
        self.state = EventState::Holders;
        let holders = NetEffect::WatchHolders {
            realm_id: self.event.realm_id,
            path: self.event.path.clone(),
            kind: self.event.kind,
        };
        Ok(Next::Call(IoCall::from(Effect::Net(holders))))
    }

    /// Delivers again only to the holders an earlier delivery left open; `None` asks them all.
    pub fn retrying(event: WatchEvent, holders: Option<Vec<NodeId>>) -> Self {
        Self {
            only: holders,
            ..Self::new(event)
        }
    }

    /// The event of every dataset creation path, so an import or a job notifies exactly like
    /// `POST /metadata`. `event_id` dates it, keeping a retried create's inbox key stable.
    pub fn metadata_created(
        realm_id: RealmId,
        actor: UserId,
        group_id: GroupId,
        document_id: Ulid,
        document_path: &str,
        event_id: Ulid,
    ) -> Self {
        Self::new(WatchEvent::metadata_created(
            realm_id,
            actor,
            group_id,
            document_id,
            document_path,
            event_id,
        ))
    }
}

/// Delivers one event to known holders and answers the holders it is still open for: an
/// unreached holder, or this node when its own expansion may pass later; a refusal settles.
/// System writes with a nil actor are not emitted; watches are a user-plane feature.
#[derive(Debug, PartialEq)]
pub(crate) struct EmitWatchOperation {
    event: WatchEvent,
    local: NodeId,
    /// The remote holders the interest table matches, and this node when it holds a watch.
    holders: Vec<NodeId>,
    /// On a retry, the holders an earlier delivery left open; the others already settled.
    only: Option<Vec<NodeId>>,
    /// On a retry, its remote holders that are still sync-eligible realm members; `None` until
    /// the realm config is read.
    members: Option<Vec<NodeId>>,
    config: Option<RealmConfigDocument>,
    pending: VecDeque<NodeId>,
    open: Vec<NodeId>,
    state: EmitState,
}

#[derive(Debug, Default, PartialEq)]
enum EmitState {
    #[default]
    Config,
    List,
    /// Asks for a publish after this node's stale watches, then delivers.
    Stale,
    Expand,
    Wake {
        dropped: bool,
    },
    Dropped,
    Forward(NodeId),
}

impl Operation for EmitWatchOperation {
    type Output = Vec<NodeId>;
    type Error = IoError;

    fn first(&mut self) -> Turn {
        if self.event.actor == UserId::nil(self.event.realm_id) {
            return Ok(Next::Done(Vec::new()));
        }
        let config = GetConfigOperation::new(self.event.realm_id);
        Ok(Next::Call(IoCall::child(config)))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::take(&mut self.state) {
            EmitState::Config => {
                self.configured(result.child::<RealmConfigDocument, GetConfigError>()?)
            }
            EmitState::List => self.listed(result.child::<WatchPage, WatchSubscriptionError>()?),
            EmitState::Stale => {
                if let Err(error) = result.child::<bool, InterestError>()? {
                    warn!(%error, "Failed to mark stale watch interest dirty while emitting event");
                }
                self.deliver()
            }
            EmitState::Expand => self.expanded(result.child::<ExpandOutcome, ExpandError>()?),
            EmitState::Wake { dropped } => match result.event()? {
                Event::Net(NetEvent::InboxWoken) => self.after_wake(dropped),
                other => Err(unexpected_event("NetEvent::InboxWoken", &other)),
            },
            EmitState::Dropped => {
                if let Err(error) = result.child::<bool, InterestError>()? {
                    warn!(%error, "Failed to retract dropped local watch interest");
                }
                self.next_holder()
            }
            EmitState::Forward(holder) => {
                // Only an ack or a lasting refusal settles the holder; anything else is retried.
                match result.child::<NotificationTransportMessage, RemoteError>()? {
                    Ok(NotificationTransportMessage::WatchEventsAck { .. }) => {}
                    Ok(NotificationTransportMessage::Reject(reason)) => {
                        warn!(holder = %holder, %reason, "A remote holder refused the watch event");
                    }
                    other => {
                        warn!(%holder, answer = ?other, "Watch event not forwarded; retried");
                        self.open.push(holder);
                    }
                }
                self.next_holder()
            }
        }
    }
}

impl EmitWatchOperation {
    /// `holders` are the nodes this node's interest table matches for the event.
    pub fn new(event: WatchEvent, local: NodeId, holders: Vec<NodeId>) -> Self {
        Self {
            event,
            local,
            holders,
            only: None,
            members: None,
            config: None,
            pending: VecDeque::new(),
            open: Vec::new(),
            state: EmitState::Config,
        }
    }

    /// Delivers only to `holders`, when an earlier delivery left the event open for them.
    pub fn only(mut self, holders: Option<Vec<NodeId>>) -> Self {
        self.only = holders;
        self
    }

    /// This node's own delivery may pass later, when this delivery is meant for it at all.
    fn local_open(&mut self) {
        let local = self.local;
        if self.only.as_ref().is_none_or(|only| only.contains(&local)) {
            self.open.push(local);
        }
    }

    fn configured(&mut self, config: Result<RealmConfigDocument, GetConfigError>) -> Turn {
        match config {
            Ok(config) => {
                let local = self.local;
                // A key the realm now lists as a user device is no holder, whoever it was.
                let eligible = |holder: &NodeId| {
                    (config.node_kind(holder)).is_some_and(RealmNodeKind::is_sync_eligible)
                };
                self.members = (self.only.as_ref()).map(|only| {
                    (only.iter().copied())
                        .filter(|holder| *holder != local && eligible(holder))
                        .collect()
                });
                self.config = Some(config);
                self.state = EmitState::List;
                let list = ListWatchesOperation::new(WatchScope::Realm(self.event.realm_id));
                Ok(Next::Call(IoCall::child(list)))
            }
            Err(error) => {
                warn!(%error, "Failed to scan local watch subscriptions while emitting event");
                // A realm without a config holds no watches here; any other failure may pass.
                if !matches!(error, GetConfigError::DocumentNotFound) {
                    self.local_open();
                }
                self.deliver()
            }
        }
    }

    /// Adds or drops this node as a holder from its own durable watches; an oversized scan
    /// keeps it, so no local watch is missed.
    fn listed(&mut self, listed: Result<WatchPage, WatchSubscriptionError>) -> Turn {
        let local = self.local;
        let subscriptions = match listed {
            Ok(page) => page.subscriptions,
            Err(WatchSubscriptionError::Storage(error))
                if error.contains("subscription scan cap reached") =>
            {
                if !self.holders.contains(&local) {
                    self.holders.push(local);
                }
                return self.deliver();
            }
            Err(error) => {
                warn!(%error, "Failed to scan local watch subscriptions while emitting event");
                self.local_open();
                self.config = None;
                return self.deliver();
            }
        };
        let Some(config) = self.config.as_ref() else {
            return self.deliver();
        };
        let (held, stale) = match filter_local_subscriptions(subscriptions, config, local) {
            Ok(held) => held,
            Err(error) => {
                warn!(%error, "Failed to scan local watch subscriptions while emitting event");
                self.local_open();
                self.config = None;
                return self.deliver();
            }
        };
        self.holders.retain(|holder| *holder != local);
        let event = &self.event;
        let matches = held.iter().any(|watch| {
            watch.created_at_ms <= event.occurred_at_ms
                && watch.event_mask.contains(event.kind)
                && watch_path_matches(event.kind, &event.path, &watch.path_prefix)
        });
        if matches {
            self.holders.push(local);
        }
        if stale {
            self.state = EmitState::Stale;
            return Ok(Next::Call(IoCall::child(InterestOperation::mark(
                event.realm_id,
            ))));
        }
        self.deliver()
    }

    /// Orders the holders, then delivers to each once. A retry goes to its saved holders that are
    /// still sync-eligible members whatever the interest table matches now, as a failed rebuild
    /// may empty it; without the realm config it sends to none of them and keeps them open.
    fn deliver(&mut self) -> Turn {
        let mut holders = std::mem::take(&mut self.holders);
        if let Some(only) = &self.only {
            let local = self.local;
            match &self.members {
                Some(members) => {
                    holders.retain(|holder| *holder == local && only.contains(holder));
                    holders.extend(members);
                }
                None => {
                    self.open
                        .extend(only.iter().filter(|holder| **holder != local));
                    holders.retain(|holder| *holder == local && only.contains(holder));
                }
            }
        }
        holders.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        holders.dedup();
        self.pending = holders.into();
        self.next_holder()
    }

    fn next_holder(&mut self) -> Turn {
        let Some(holder) = self.pending.pop_front() else {
            let mut open = std::mem::take(&mut self.open);
            open.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            open.dedup();
            return Ok(Next::Done(open));
        };
        if holder != self.local {
            self.state = EmitState::Forward(holder);
            let events = vec![self.event.clone()];
            let deliver = NotificationTransportMessage::DeliverWatchEvents { events };
            return Ok(Next::Call(IoCall::child(HolderRequestOperation::new(
                holder, deliver,
            ))));
        }
        // Without the realm config this node cannot expand for itself.
        let Some(config) = self.config.clone() else {
            return self.next_holder();
        };
        let (event, local) = (self.event.clone(), self.local);
        let realm_id = event.realm_id;
        let build = move || {
            let events = vec![event.clone()];
            WatchExpandOperation::new(realm_id, config.clone(), local, events, None)
        };
        let expand = IoCall::retry_with(build, realm_id.as_bytes());
        self.state = EmitState::Expand;
        Ok(Next::Call(expand))
    }

    fn expanded(&mut self, outcome: Result<ExpandOutcome, ExpandError>) -> Turn {
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                warn!(%error, "Failed to expand watch event for local holder");
                if !matches!(error, ExpandError::Fatal(_)) {
                    self.local_open();
                }
                return self.next_holder();
            }
        };
        let dropped = outcome.dropped;
        if outcome.inbox.recipients.is_empty() {
            return self.after_wake(dropped);
        }
        self.state = EmitState::Wake { dropped };
        let wake = Effect::Net(NetEffect::WakeInbox(outcome.inbox.recipients));
        Ok(Next::Call(IoCall::from(wake)))
    }

    fn after_wake(&mut self, dropped: bool) -> Turn {
        if !dropped {
            return self.next_holder();
        }
        self.state = EmitState::Dropped;
        let mark = InterestOperation::mark(self.event.realm_id);
        Ok(Next::Call(IoCall::child(mark)))
    }
}

#[cfg(test)]
#[path = "origin_tests.rs"]
mod tests;
