//! Connects each place at a provider only once in the realm: asks every server whether it holds
//! another connection to it, and answers the other servers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::create::CreateBackendError;
use super::record_writes;
use crate::document_repository::{config_of, realm_config};
use crate::realm::mutate_placement::node_kind;
use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect, EffectGroup, GroupForm, NetEffect};
use aruna_core::errors::{BlobError, ConversionError};
use aruna_core::events::{BlobEvent, Event, GroupEvent, GroupResult, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, IMPORT_REMOVAL_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::metadata::protocol::{
    MetadataReadError, MetadataTransportMessage as Message, encode_message, metadata_request,
    peer_reply,
};
use aruna_core::operation::{Operation, TransactionMode, boxed_retry, boxed_suboperation};
use aruna_core::rows::{PrefixPages, SettleRowsOperation, SettledRow};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::backend_import::BackendImport;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::structs::storage::place::{PlaceAsk, PlaceFound, PlaceState};
use aruna_core::types::{Key, KeySpace, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use ulid::Ulid;

/// How long the servers have for their answers; one without an answer is asked again later.
const ASK_WAIT: Duration = Duration::from_secs(5);
const PAGE: usize = 256;

/// Asks all servers that still have to answer about the places of this server, and stores what
/// follows from the answers. Outputs whether the new connection it was started for has to go.
#[derive(Debug, PartialEq)]
pub struct AskPlacesOperation {
    /// The new storage or bucket; without one every place of this server that is not confirmed.
    connecting: Option<(Ulid, String)>,
    step: AskStep,
    local: Option<(NodeId, RealmId)>,
    servers: BTreeSet<NodeId>,
    /// This is a personal computer, which no server asks.
    device: bool,
    pages: PrefixPages,
    rules: Vec<BackendImport>,
    /// A link is being removed, so files of its bucket may still have to be deleted.
    removing: bool,
    /// The stored bytes of each storage and its record with the changes of this run.
    records: BTreeMap<Ulid, (Value, GroupStorage)>,
    /// The bucket of each question beside it.
    asks: BTreeMap<NodeId, Vec<(String, PlaceAsk)>>,
    refused: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum AskStep {
    Node,
    Realm(NodeId),
    Config,
    Rows(KeySpace),
    Stored,
    Answers,
    Settle,
}

type AskTurn = Result<Next<bool>, IoError>;

impl Operation for AskPlacesOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> AskTurn {
        Ok(Next::Call(IoCall::net(NetEffect::LocalNode)))
    }

    fn next(&mut self, result: IoResult) -> AskTurn {
        match self.step {
            AskStep::Node => match result.net()? {
                NetEvent::LocalNode(Some(node)) => {
                    self.call(AskStep::Realm(node), IoCall::net(NetEffect::LocalRealm))
                }
                _ => Ok(Next::Done(false)),
            },
            AskStep::Realm(node) => match result.net()? {
                NetEvent::LocalRealm(Some(realm_id)) => {
                    self.local = Some((node, realm_id));
                    self.call(AskStep::Config, realm_config(realm_id))
                }
                _ => Ok(Next::Done(false)),
            },
            AskStep::Config => {
                let Some(config) = config_of(result)? else {
                    return Ok(Next::Done(false));
                };
                let servers = config.sync_eligible_nodes().map_err(codec)?;
                self.servers = servers.into_iter().collect();
                let local = self.local.map(|(node, _)| node);
                self.device = local.is_some_and(|node| self.servers.insert(node));
                self.read(STORAGE_BACKEND_KEYSPACE)
            }
            AskStep::Rows(space) => {
                for (_, value) in self.pages.take(result)? {
                    if space == IMPORT_REMOVAL_KEYSPACE {
                        self.removing = true;
                        continue;
                    }
                    if space == BACKEND_IMPORT_KEYSPACE {
                        let rule = BackendImport::from_bytes(&value).map_err(codec)?;
                        self.rules.push(rule);
                        continue;
                    }
                    let record = GroupStorage::from_bytes(&value).map_err(codec)?;
                    let only = self.connecting.as_ref();
                    if only.is_none_or(|(id, _)| *id == record.backend_id) {
                        self.records.insert(record.backend_id, (value, record));
                    }
                }
                match (self.pages.done(), space) {
                    (false, _) => Ok(Next::Call(self.pages.call())),
                    // A link that is saved or removed meanwhile is seen, or its storage changed.
                    (_, STORAGE_BACKEND_KEYSPACE) => self.read(BACKEND_IMPORT_KEYSPACE),
                    (_, BACKEND_IMPORT_KEYSPACE) => self.read(IMPORT_REMOVAL_KEYSPACE),
                    _ => self.plan(),
                }
            }
            AskStep::Stored => {
                result.child::<(), IoError>()??;
                self.ask()
            }
            AskStep::Answers => {
                let IoResult::Group(GroupEvent::Finished { results }) = result else {
                    return Err(IoError::Unexpected {
                        expected: "the answers of the servers",
                        got: result.label(),
                    });
                };
                self.answered(results)
            }
            AskStep::Settle => {
                result.child::<(), IoError>()??;
                Ok(Next::Done(self.refused))
            }
        }
    }
}

impl AskPlacesOperation {
    /// Asks about `connecting` when it is new to its storage, which has to be stored before, or
    /// without one again about every place that is not confirmed.
    pub fn new(connecting: Option<(Ulid, String)>) -> Self {
        Self {
            connecting,
            step: AskStep::Node,
            local: None,
            servers: BTreeSet::new(),
            device: false,
            pages: record_pages(),
            rules: Vec::new(),
            removing: false,
            records: BTreeMap::new(),
            asks: BTreeMap::new(),
            refused: false,
        }
    }

    fn call(&mut self, step: AskStep, call: IoCall) -> AskTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn read(&mut self, space: KeySpace) -> AskTurn {
        self.pages = PrefixPages::new(space, Key::from(Vec::new()), PAGE);
        self.call(AskStep::Rows(space), self.pages.call())
    }

    /// Writes down what is asked before any question, so of two servers one sees the other.
    fn plan(&mut self) -> AskTurn {
        for (backend_id, (_, record)) in &mut self.records {
            if let Some((_, bucket)) = &self.connecting
                && !record.places().contains_key(bucket)
            {
                record.set_place(bucket, &PlaceState::default());
            }
            for (bucket, (place, mut state)) in record.places() {
                let mut rules = self.rules.iter();
                let used = !record.splits()
                    || self.removing
                    || record.layout_buckets().contains(&bucket.as_str())
                    || rules.any(|rule| rule.uses_bucket(*backend_id, &bucket));
                if self.connecting.is_none() && !used {
                    record.forget_place(&bucket);
                    continue;
                }
                // Only the new bucket is asked about, and only when no link asked for it before.
                // Another server may have noted its own try here, which answers no question.
                let new = (self.connecting.as_ref()).is_none_or(|(_, name)| {
                    let asked = state.waiting.is_some() || !state.asked.is_empty();
                    *name == bucket && !state.kept && !asked
                });
                if !new {
                    continue;
                }
                let waiting = state.waiting.get_or_insert_with(|| self.servers.clone());
                // A server this one learned of since it began to ask is asked as well.
                if !waiting.is_empty() {
                    waiting.extend(self.servers.difference(&state.asked));
                }
                state.asked = self.servers.clone();
                state.device = self.device;
                // A server that left the realm is not asked any more.
                waiting.retain(|node| self.servers.contains(node));
                state.taken.retain(|node, _| self.servers.contains(node));
                let nodes: BTreeSet<_> = waiting.iter().chain(state.taken.keys()).collect();
                for node in nodes {
                    let own = self.local.is_some_and(|(local, _)| local == *node);
                    if self.device && own && self.connecting.is_none() {
                        continue;
                    }
                    let ask = PlaceAsk {
                        place: place.clone(),
                        backend_id: *backend_id,
                        connecting: self.connecting.is_some(),
                    };
                    let asks = self.asks.entry(*node).or_default();
                    asks.push((bucket.clone(), ask));
                }
                record.set_place(&bucket, &state);
            }
        }
        self.settle(AskStep::Stored)
    }

    fn ask(&mut self) -> AskTurn {
        if self.asks.is_empty() {
            return Ok(Next::Done(false));
        }
        let questions = self.asks.keys().map(|node| self.question(*node));
        let members = questions.collect::<Result<Vec<_>, _>>()?;
        let group = IoCall::Group(EffectGroup {
            limit: members.len(),
            members,
            form: GroupForm::All {
                deadline: Some(ASK_WAIT),
            },
        });
        self.call(AskStep::Answers, group)
    }

    /// This server answers by the same operation, so two storages of its own never overlap either.
    fn question(&self, node: NodeId) -> Result<Effect, IoError> {
        let (local, realm_id) = self.local.ok_or(IoError::Unfinished)?;
        let asks = self.asks.get(&node).into_iter().flatten();
        let asks: Vec<_> = asks.map(|(_, ask)| ask.clone()).collect();
        if node == local {
            let servers = self.servers.clone();
            let build =
                move || AnswerPlacesOperation::new(realm_id, node, asks.clone(), servers.clone());
            let answer = boxed_retry(build, node.as_bytes(), |result| {
                Event::Child(ChildOutcome::new(result))
            });
            return Ok(Effect::SubOperation(answer));
        }
        let servers = self.servers.clone();
        let ask = Message::AskPlaces { asks, servers };
        let frame = encode_message(&ask).map_err(IoError::Codec)?;
        let request = metadata_request(node, frame, ASK_WAIT);
        Ok(Effect::Net(NetEffect::MetadataRequest(Box::new(request))))
    }

    fn answered(&mut self, results: Vec<GroupResult>) -> AskTurn {
        for ((node, asks), result) in std::mem::take(&mut self.asks).into_iter().zip(results) {
            let found = answer_of(node, result).filter(|found| found.len() == asks.len());
            for ((bucket, ask), found) in asks.into_iter().zip(found.into_iter().flatten()) {
                self.apply(node, &bucket, &ask, found);
            }
        }
        self.settle(AskStep::Settle)
    }

    fn apply(&mut self, node: NodeId, bucket: &str, ask: &PlaceAsk, found: PlaceFound) {
        // The new connection goes, so nothing may count as an answer for it.
        if ask.connecting && found >= PlaceFound::Yields {
            self.refused = true;
            let record = self.records.get_mut(&ask.backend_id);
            if let Some((_, record)) = record.filter(|(_, record)| record.splits()) {
                record.forget_place(bucket);
            }
            return;
        }
        let Some((_, record)) = self.records.get_mut(&ask.backend_id) else {
            return;
        };
        let Some((_, mut state)) = record.places().remove(bucket) else {
            return;
        };
        match found {
            PlaceFound::Unsure => None,
            PlaceFound::Free => state.taken.remove(&node),
            _ => state.taken.insert(node, true),
        };
        if found == PlaceFound::Stays {
            // One bucket of several cannot be switched off alone.
            record.disabled |= !state.kept && !state.confirmed() && !record.splits();
        } else if let Some(waiting) = state.waiting.as_mut().filter(|all| all.contains(&node)) {
            if found == PlaceFound::Unsure {
                // This pass did not know every server, so a later one asks all of them again.
                state.waiting = None;
            } else {
                waiting.remove(&node);
            }
        }
        record.set_place(bucket, &state);
    }

    /// Stores both rows of each changed record, unless it is no longer what was read.
    fn settle(&mut self, step: AskStep) -> AskTurn {
        let mut rows = Vec::new();
        for (seen, record) in self.records.values_mut() {
            let writes = record_writes(record).map_err(codec)?;
            let changed = writes.into_iter().filter(|(.., value)| value != seen);
            rows.extend(changed.map(|(space, key, value)| SettledRow {
                space,
                key: key.clone(),
                seen: seen.clone(),
                write: Some((space, key, value)),
            }));
            *seen = record.to_bytes().map_err(codec)?.into();
        }
        let settle = SettleRowsOperation::new(rows).into_call();
        self.call(step, settle)
    }
}

/// Runs an `EnsureBucket` once its bucket is connected, so a refused bucket is never created.
/// Outputs the event of the provider, or an error in it when the realm has the bucket already.
#[derive(Debug, PartialEq)]
struct ConnectBucketOperation {
    ensure: Option<BlobEffect>,
}

impl Operation for ConnectBucketOperation {
    type Output = Event;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Event>, IoError> {
        let connecting = match &self.ensure {
            Some(BlobEffect::EnsureBucket {
                backend: BackendRef::Group(id),
                bucket,
                ..
            }) => (*id, bucket.clone()),
            _ => return Err(IoError::Unfinished),
        };
        let ask = AskPlacesOperation::new(Some(connecting));
        Ok(Next::Call(IoCall::child(ask)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Event>, IoError> {
        let Some(ensure) = self.ensure.take() else {
            return Ok(Next::Done(result.event()?));
        };
        if result.child::<bool, IoError>()?? {
            let taken = BlobError::MakeBucketError(CreateBackendError::Taken.to_string());
            return Ok(Next::Done(Event::blob(BlobEvent::Error(taken))));
        }
        Ok(Next::Call(IoCall::blob(ensure)))
    }
}

/// The call that connects and ensures a bucket. It is answered like the `EnsureBucket` alone.
pub fn connect_bucket(ensure: BlobEffect) -> IoCall {
    let ensure = Some(ensure);
    IoCall::Child(boxed_suboperation(
        ConnectBucketOperation { ensure },
        |event| event.unwrap_or_else(|error| Event::blob(BlobEvent::Error(error.into()))),
    ))
}

/// Answers a server of the realm which of its places overlap a connection of this server.
#[derive(Clone, Debug, PartialEq)]
pub struct AnswerPlacesOperation {
    realm_id: RealmId,
    peer: NodeId,
    asks: Vec<PlaceAsk>,
    /// The servers the asking one knows.
    servers: BTreeSet<NodeId>,
    found: Vec<PlaceFound>,
    pages: PrefixPages,
    /// A personal computer asks. No server asks it back, so its connections always give way.
    device: bool,
    step: AnswerStep,
    writes: Vec<(KeySpace, Key, Value)>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum AnswerStep {
    Config,
    Rows,
    Write,
}

impl Operation for AnswerPlacesOperation {
    type Output = Message;
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<Message>, IoError> {
        Ok(Next::Call(realm_config(self.realm_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Message>, IoError> {
        match self.step {
            AnswerStep::Config => {
                let config = config_of(result)?;
                let kind = (config.as_ref()).and_then(|config| node_kind(config, self.peer));
                let (Some(config), Some(kind)) = (config, kind) else {
                    let result = Err(MetadataReadError::Forbidden);
                    return Ok(Next::Done(Message::PlacesAnswered { result }));
                };
                self.device = !kind.is_sync_eligible();
                let mut servers = config.sync_eligible_nodes().map_err(codec)?.into_iter();
                // A server the asking one never heard of may have the place as well.
                if servers.any(|node| !self.servers.contains(&node)) {
                    self.found.fill(PlaceFound::Unsure);
                }
                self.step = AnswerStep::Rows;
            }
            AnswerStep::Rows => {
                for (_, value) in self.pages.take(result)? {
                    let mut record = GroupStorage::from_bytes(&value).map_err(codec)?;
                    if self.compare(&mut record) {
                        self.writes.extend(record_writes(&record).map_err(codec)?);
                    }
                }
                if self.pages.done() {
                    self.step = AnswerStep::Write;
                    let writes = std::mem::take(&mut self.writes);
                    return Ok(Next::Call(IoCall::Write(writes)));
                }
            }
            AnswerStep::Write => {
                result.done()?;
                let result = Ok(std::mem::take(&mut self.found));
                return Ok(Next::Done(Message::PlacesAnswered { result }));
            }
        }
        Ok(Next::Call(self.pages.call()))
    }
}

impl AnswerPlacesOperation {
    pub fn new(
        realm_id: RealmId,
        peer: NodeId,
        asks: Vec<PlaceAsk>,
        servers: BTreeSet<NodeId>,
    ) -> Self {
        Self {
            realm_id,
            peer,
            found: vec![PlaceFound::Free; asks.len()],
            asks,
            servers,
            pages: record_pages(),
            device: false,
            step: AnswerStep::Config,
            writes: Vec::new(),
        }
    }

    /// Notes the overlaps of `record`, which then deletes nothing until the peer says it is gone.
    /// One that loses asks the peer again, as the peer may have answered it before it had the asked
    /// connection. Outputs whether the record changed.
    fn compare(&mut self, record: &mut GroupStorage) -> bool {
        let mut changed = false;
        for (bucket, (place, mut state)) in record.places() {
            let (mut met, mut loses, mut tried) = (None, false, false);
            for (ask, found) in self.asks.iter().zip(&mut self.found) {
                if ask.backend_id == record.backend_id || !place.overlaps(&ask.place) {
                    continue;
                }
                let first = record.backend_id < ask.backend_id;
                let stays = self.device || state.confirmed() || first;
                let own = match stays {
                    true => PlaceFound::Stays,
                    false => PlaceFound::Yields,
                };
                *found = own.max(*found);
                met = met.max(Some(!ask.connecting));
                tried |= ask.connecting;
                loses |= !ask.connecting && !stays;
            }
            // A personal computer gives way, and nobody can ask it whether it has left.
            // Each try counts, as the peer's answer after its last one may still be on its way.
            let known = state.taken.get(&self.peer).copied();
            let mut new = !self.device && (known < met || tried);
            if let Some(met) = known.max(met).filter(|_| new) {
                state.taken.insert(self.peer, met);
            }
            if let Some(waiting) = state.waiting.as_mut().filter(|_| loses) {
                new |= waiting.insert(self.peer);
            }
            if new {
                state.round += 1;
                record.set_place(&bucket, &state);
                changed = true;
            }
        }
        changed
    }
}

fn record_pages() -> PrefixPages {
    PrefixPages::new(STORAGE_BACKEND_KEYSPACE, Key::from(Vec::new()), PAGE)
}

fn codec(error: ConversionError) -> IoError {
    IoError::Codec(error.to_string())
}

/// What a server found; anything but a whole answer counts as none.
fn answer_of(node: NodeId, result: GroupResult) -> Option<Vec<PlaceFound>> {
    let GroupResult::Done(event) = result else {
        return None;
    };
    let message = match *event {
        Event::Child(outcome) => outcome.take::<Message, IoError>()?.ok()?,
        event => peer_reply(node, IoResult::Event(Box::new(event)))
            .ok()?
            .ok()?,
    };
    match message {
        Message::PlacesAnswered { result } => result.ok(),
        _ => None,
    }
}

#[cfg(test)]
#[path = "place_tests.rs"]
mod tests;
