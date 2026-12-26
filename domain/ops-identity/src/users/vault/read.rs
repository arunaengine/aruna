//! Reads one user's vault heads or public key records, locally on a holder or from the holders.
//! A miss on every reached holder is an empty answer; no answer at all is unavailable.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::{HolderList, MAX_FETCH_HOLDERS, VaultFetchEffect, VaultQuery};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::{Event, NetEvent, VaultFetchEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{USER_KEY_KEYSPACE, VAULT_REVISION_KEYSPACE};
use aruna_core::metadata::AuthToken;
use aruna_core::operation::{Operation, SubOperation, boxed_suboperation};
use aruna_core::rows::{PrefixPages, values};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::vault::{
    MAX_KEY_RECORDS, MAX_VAULT_HEADS, UserKeyRecord, VaultRecords, VaultRevision,
    retain_newest_keys, user_record_key, user_record_prefix,
};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use thiserror::Error;
use ulid::Ulid;

use aruna_core::placement::{
    PlacementResolveError, holds_placement, plan_target_placement, read_holder_sets,
};

use crate::forward::fetch::{
    Answer, Budget, FanoutOperation, FetchError, Fetched, HolderFetchOperation, HolderRecord,
    PeerAnswer,
};
use aruna_core::metadata::protocol::{MetadataReadError, MetadataTransportMessage};

#[derive(Debug, Clone, PartialEq)]
pub struct ReadVaultConfig {
    pub node_id: NodeId,
    /// The realm that stores the vault: the serving realm, also for a user of another realm.
    pub realm_id: RealmId,
    pub user_id: UserId,
    pub query: VaultQuery,
    pub deadline: Duration,
}

#[derive(Debug, Error, PartialEq)]
pub enum ReadVaultError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    PlacementResolve(#[from] PlacementResolveError),
    #[error("realm config document missing")]
    RealmConfigMissing,
    #[error("no placement strategy governs user vaults")]
    PlacementUnavailable,
    /// A holder did not accept the forwarded caller.
    #[error("a vault holder refused the caller")]
    Denied,
    /// No holder answered; this never means the records are absent.
    #[error("no vault holder answered: {0}")]
    Unavailable(String),
    #[error("a vault holder answered with records of another user or kind")]
    ForeignRecords,
    #[error("operation did not finish")]
    NotFinished,
    #[error("unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for ReadVaultError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::Storage(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "ReadVault".to_string(),
                expected,
                got,
            },
            _ => Self::NotFinished,
        }
    }
}

type ReadTurn = Result<Next<VaultRecords>, ReadVaultError>;

/// Reads the user's records from this node when it holds the vault placement,
/// otherwise from the resolved holders through one fetch child.
#[derive(Debug, PartialEq)]
pub struct ReadVaultOperation {
    config: ReadVaultConfig,
    stage: Stage,
    keys: Vec<UserKeyRecord>,
    peer_holders: Vec<NodeId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Config,
    Local,
    Fetch,
    FallbackFetch,
}

impl Operation for ReadVaultOperation {
    type Output = VaultRecords;
    type Error = ReadVaultError;

    fn first(&mut self) -> ReadTurn {
        Ok(Next::Call(config_read(self.config.realm_id)))
    }

    fn next(&mut self, result: IoResult) -> ReadTurn {
        match self.stage {
            Stage::Config => {
                let [value] = values::<1>(result)?;
                self.route(value)
            }
            Stage::Local => self.local(result),
            Stage::Fetch | Stage::FallbackFetch => {
                let state = if self.stage == Stage::FallbackFetch {
                    "fallback_fetch"
                } else {
                    "fetch"
                };
                match result.event()? {
                    Event::Net(NetEvent::VaultFetch(fetched)) => match self.fetched(fetched) {
                        Ok(records) => Ok(Next::Done(records)),
                        Err(ReadVaultError::Unavailable(_) | ReadVaultError::Denied)
                            if self.stage == Stage::FallbackFetch && !self.reads_heads() =>
                        {
                            Ok(Next::Done(VaultRecords::Keys(Vec::new())))
                        }
                        Err(error) => Err(error),
                    },
                    other => Err(ReadVaultError::UnexpectedEvent {
                        state: state.to_string(),
                        expected: "Event::Net(NetEvent::VaultFetch)",
                        got: other.label(),
                    }),
                }
            }
        }
    }
}

impl ReadVaultOperation {
    pub fn new(config: ReadVaultConfig) -> Self {
        Self {
            config,
            stage: Stage::Config,
            keys: Vec::new(),
            peer_holders: Vec::new(),
        }
    }

    fn reads_heads(&self) -> bool {
        matches!(
            self.config.query,
            VaultQuery::Heads { .. } | VaultQuery::HeadsPage { .. }
        )
    }

    fn fetch_call(&self, holders: HolderList<MAX_FETCH_HOLDERS>) -> IoCall {
        IoCall::Child(fetch_child(&VaultFetchEffect {
            holders,
            user_id: self.config.user_id,
            query: self.config.query.clone(),
            deadline: self.config.deadline,
        }))
    }

    fn route(&mut self, value: Option<Value>) -> ReadTurn {
        let config =
            RealmConfigDocument::from_bytes(&value.ok_or(ReadVaultError::RealmConfigMissing)?)?;
        let ReadVaultConfig {
            realm_id, user_id, ..
        } = self.config;
        let target = if self.reads_heads() {
            DocumentTarget::VaultRevision {
                realm_id,
                user_id,
                revision_id: Ulid::nil(),
            }
        } else {
            DocumentTarget::UserKey {
                realm_id,
                user_id,
                record_id: Ulid::nil(),
            }
        };
        let plan = plan_target_placement(&config, &target, Default::default())?
            .ok_or(ReadVaultError::PlacementUnavailable)?;
        let mut peer_holders = read_holder_sets(&config, &plan.placement)?;
        peer_holders.retain(|holder| *holder != self.config.node_id);
        peer_holders.truncate(MAX_FETCH_HOLDERS);
        if holds_placement(&config, &plan.placement, self.config.node_id) {
            self.stage = Stage::Local;
            self.peer_holders = peer_holders;
            return Ok(Next::Call(page_call(user_id, self.reads_heads(), None)));
        }
        let holders = HolderList::new(peer_holders)
            .map_err(|_| ReadVaultError::Unavailable("the vault has no holder".to_string()))?;
        self.stage = Stage::Fetch;
        Ok(Next::Call(self.fetch_call(holders)))
    }

    /// Keeps the newest key records over every page; heads are bounded by one page.
    fn local(&mut self, result: IoResult) -> ReadTurn {
        let (rows, next) = result.page()?;
        let keys = match decode_page(self.reads_heads(), rows)? {
            VaultRecords::Keys(keys) => keys,
            VaultRecords::Heads(heads) if heads.is_empty() => {
                if let Ok(holders) = HolderList::new(std::mem::take(&mut self.peer_holders)) {
                    self.stage = Stage::FallbackFetch;
                    return Ok(Next::Call(self.fetch_call(holders)));
                }
                return Ok(Next::Done(VaultRecords::Heads(heads)));
            }
            heads => return Ok(Next::Done(heads)),
        };
        self.keys.extend(keys);
        retain_newest_keys(&mut self.keys);
        if let Some(after) = next {
            return Ok(Next::Call(page_call(
                self.config.user_id,
                false,
                Some(after),
            )));
        }
        if self.keys.is_empty()
            && let Ok(holders) = HolderList::new(std::mem::take(&mut self.peer_holders))
        {
            self.stage = Stage::FallbackFetch;
            return Ok(Next::Call(self.fetch_call(holders)));
        }
        Ok(Next::Done(VaultRecords::Keys(std::mem::take(
            &mut self.keys,
        ))))
    }

    /// A fetched answer is accepted only for this user, realm and query, signed by its origin.
    fn fetched(&self, event: VaultFetchEvent) -> Result<VaultRecords, ReadVaultError> {
        let ReadVaultConfig {
            realm_id, user_id, ..
        } = self.config;
        match event {
            VaultFetchEvent::Fetched { records, .. } => {
                let records = *records;
                let fits = match (&records, self.reads_heads()) {
                    (VaultRecords::Heads(heads), true) => {
                        heads.iter().all(|head| valid_head(head, realm_id, user_id))
                    }
                    (VaultRecords::Keys(keys), false) => keys.iter().all(|key| {
                        key.user_id == user_id
                            && key.realm_id == realm_id
                            && key.validate().is_ok()
                            && key.origin_signed()
                    }),
                    _ => false,
                };
                if !fits || records.len() > MAX_KEY_RECORDS.max(MAX_VAULT_HEADS) {
                    return Err(ReadVaultError::ForeignRecords);
                }
                Ok(records)
            }
            VaultFetchEvent::NotFound if self.reads_heads() => Ok(VaultRecords::Heads(Vec::new())),
            VaultFetchEvent::NotFound => Ok(VaultRecords::Keys(Vec::new())),
            VaultFetchEvent::Denied => Err(ReadVaultError::Denied),
            VaultFetchEvent::Unavailable(reason) => Err(ReadVaultError::Unavailable(reason)),
        }
    }
}

type AllTurn = Result<Next<Vec<VaultRevision>>, ReadVaultError>;

const MAX_PEER_ROUNDS: usize = 64;

/// Collects every vault head across all holders, paging locally and remotely; any holder
/// failure aborts the read instead of returning a partial view.
#[derive(Debug, PartialEq)]
pub struct AllHeadsOperation {
    config: ReadVaultConfig,
    stage: AllStage,
    pages: PrefixPages,
    pending: Vec<(NodeId, Option<Ulid>)>,
    rounds: usize,
    started_ms: Option<u64>,
    now_ms: u64,
    heads: Vec<VaultRevision>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AllStage {
    Config,
    Local,
    Peers,
}

impl Operation for AllHeadsOperation {
    type Output = Vec<VaultRevision>;
    type Error = ReadVaultError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        self.started_ms.get_or_insert(now_ms);
    }

    fn first(&mut self) -> AllTurn {
        match self.stage {
            AllStage::Peers => self.ask_peers(),
            _ => Ok(Next::Call(config_read(self.config.realm_id))),
        }
    }

    fn next(&mut self, result: IoResult) -> AllTurn {
        match self.stage {
            AllStage::Config => {
                let [value] = values::<1>(result)?;
                self.route(value)
            }
            AllStage::Local => self.take_local(result),
            AllStage::Peers => self.take_peers(result),
        }
    }
}

impl AllHeadsOperation {
    pub fn new(config: ReadVaultConfig) -> Self {
        let pages = PrefixPages::new(
            VAULT_REVISION_KEYSPACE,
            user_record_prefix(config.user_id),
            MAX_VAULT_HEADS,
        );
        Self {
            config,
            stage: AllStage::Config,
            pages,
            pending: Vec::new(),
            rounds: 0,
            started_ms: None,
            now_ms: 0,
            heads: Vec::new(),
        }
    }

    /// Reads every vault head from the named peer holders directly, without reading local rows.
    pub fn from_peers(config: ReadVaultConfig, peers: Vec<NodeId>) -> Self {
        Self {
            stage: AllStage::Peers,
            pending: peers.into_iter().map(|peer| (peer, None)).collect(),
            ..Self::new(config)
        }
    }

    fn auth_token(&self) -> Option<AuthToken> {
        match &self.config.query {
            VaultQuery::Heads { auth_token } | VaultQuery::HeadsPage { auth_token, .. } => {
                auth_token.clone()
            }
            VaultQuery::Keys => None,
        }
    }

    fn route(&mut self, value: Option<Value>) -> AllTurn {
        let config =
            RealmConfigDocument::from_bytes(&value.ok_or(ReadVaultError::RealmConfigMissing)?)?;
        let target = DocumentTarget::VaultRevision {
            realm_id: self.config.realm_id,
            user_id: self.config.user_id,
            revision_id: Ulid::nil(),
        };
        let plan = plan_target_placement(&config, &target, Default::default())?
            .ok_or(ReadVaultError::PlacementUnavailable)?;
        let node_id = self.config.node_id;
        self.pending = plan
            .holders
            .into_iter()
            .filter(|holder| *holder != node_id)
            .map(|peer| (peer, None))
            .collect();
        if holds_placement(&config, &plan.placement, node_id) {
            self.stage = AllStage::Local;
            return Ok(Next::Call(self.pages.call()));
        }
        if self.pending.is_empty() {
            return Err(ReadVaultError::Unavailable(
                "the vault has no holder".to_string(),
            ));
        }
        self.stage = AllStage::Peers;
        self.ask_peers()
    }

    fn take_local(&mut self, result: IoResult) -> AllTurn {
        for (_, value) in self.pages.take(result)? {
            self.heads.push(VaultRevision::from_bytes(&value)?);
        }
        if !self.pages.done() {
            return Ok(Next::Call(self.pages.call()));
        }
        self.stage = AllStage::Peers;
        self.ask_peers()
    }

    fn ask_peers(&mut self) -> AllTurn {
        if self.pending.is_empty() {
            let mut heads = std::mem::take(&mut self.heads);
            heads.sort_by_key(|head| head.revision_id);
            heads.dedup();
            return Ok(Next::Done(heads));
        }
        let elapsed = self
            .started_ms
            .map_or(0, |started| self.now_ms.saturating_sub(started));
        let timeout = self
            .config
            .deadline
            .saturating_sub(Duration::from_millis(elapsed));
        if timeout.is_zero() || self.rounds >= MAX_PEER_ROUNDS {
            return Err(ReadVaultError::Unavailable(
                "vault read timed out".to_string(),
            ));
        }
        self.rounds += 1;
        let requests = self
            .pending
            .iter()
            .map(|(peer, after)| {
                let auth_token = self.auth_token();
                let query = match after {
                    None => VaultQuery::Heads { auth_token },
                    Some(after) => VaultQuery::HeadsPage {
                        auth_token,
                        after: *after,
                    },
                };
                let user_id = self.config.user_id;
                (
                    *peer,
                    MetadataTransportMessage::FetchVaultRecords { user_id, query },
                )
            })
            .collect();
        Ok(Next::Call(IoCall::child(FanoutOperation::new(
            requests,
            MAX_FETCH_HOLDERS,
            timeout,
        ))))
    }

    fn take_peers(&mut self, result: IoResult) -> AllTurn {
        let answers = result
            .child::<Vec<PeerAnswer>, FetchError>()?
            .map_err(|error| ReadVaultError::Unavailable(error.to_string()))?;
        let pending = std::mem::take(&mut self.pending);
        if answers.len() != pending.len() {
            return Err(ReadVaultError::Unavailable(
                "incomplete vault holder answers".to_string(),
            ));
        }
        for ((expected, after), (peer, answer)) in pending.into_iter().zip(answers) {
            if peer != expected {
                return Err(ReadVaultError::Unavailable(
                    "unexpected vault holder answer".to_string(),
                ));
            }
            let heads = self.check_page(after, answer)?;
            if heads.len() == MAX_VAULT_HEADS
                && let Some(last) = heads.last()
            {
                self.pending.push((peer, Some(last.revision_id)));
            }
            self.heads.extend(heads);
        }
        self.ask_peers()
    }

    fn check_page(
        &self,
        after: Option<Ulid>,
        answer: Result<MetadataTransportMessage, String>,
    ) -> Result<Vec<VaultRevision>, ReadVaultError> {
        let heads = match answer.map_err(ReadVaultError::Unavailable)? {
            MetadataTransportMessage::FetchedVaultRecords {
                result: Ok(VaultRecords::Heads(heads)),
            } => heads,
            MetadataTransportMessage::FetchedVaultRecords {
                result: Err(MetadataReadError::Unauthorized | MetadataReadError::Forbidden),
            } => return Err(ReadVaultError::Denied),
            MetadataTransportMessage::FetchedVaultRecords {
                result: Ok(VaultRecords::Keys(_)),
            } => return Err(ReadVaultError::ForeignRecords),
            _ => {
                return Err(ReadVaultError::Unavailable(
                    "a vault holder did not answer".to_string(),
                ));
            }
        };
        let mut cursor = after;
        let valid = heads.len() <= MAX_VAULT_HEADS
            && heads.iter().all(|head| {
                let ok = valid_head(head, self.config.realm_id, self.config.user_id)
                    && cursor.is_none_or(|prev| head.revision_id > prev);
                cursor = Some(head.revision_id);
                ok
            });
        if !valid {
            return Err(ReadVaultError::ForeignRecords);
        }
        Ok(heads)
    }
}

/// Reads one user's vault heads, or all its newest key records page by page, on this holder.
#[derive(Debug, PartialEq)]
pub struct LocalRecordsOperation {
    user_id: UserId,
    heads: bool,
    after: Option<Key>,
    keys: Vec<UserKeyRecord>,
}

impl Operation for LocalRecordsOperation {
    type Output = VaultRecords;
    type Error = MetadataReadError;

    fn first(&mut self) -> Result<Next<VaultRecords>, MetadataReadError> {
        Ok(self.page(self.after.clone()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<VaultRecords>, MetadataReadError> {
        let IoResult::Page { rows, next } = result else {
            return Err(MetadataReadError::Unavailable);
        };
        match decode_page(self.heads, rows) {
            Ok(VaultRecords::Keys(keys)) => {
                self.keys.extend(keys);
                retain_newest_keys(&mut self.keys);
                Ok(match next {
                    Some(after) => self.page(Some(after)),
                    None => Next::Done(VaultRecords::Keys(std::mem::take(&mut self.keys))),
                })
            }
            Ok(heads) => Ok(Next::Done(heads)),
            Err(_) => Err(MetadataReadError::Unavailable),
        }
    }

    /// A runner failure is answered as unavailable, never retried as a conflict.
    fn is_conflict(_error: &MetadataReadError) -> bool {
        false
    }
}

impl LocalRecordsOperation {
    pub fn new(user_id: UserId, heads: bool) -> Self {
        Self {
            user_id,
            heads,
            after: None,
            keys: Vec::new(),
        }
    }

    /// One page of vault heads strictly after `after`.
    pub fn heads_after(user_id: UserId, after: Ulid) -> Self {
        Self {
            user_id,
            heads: true,
            after: Some(user_record_key(user_id, after)),
            keys: Vec::new(),
        }
    }

    fn page(&self, after: Option<Key>) -> Next<VaultRecords> {
        Next::Call(page_call(self.user_id, self.heads, after))
    }
}

/// Digests of payloads not retired by another observed head, deduplicated in sorted order.
pub fn live_digests(heads: &[VaultRevision]) -> Vec<[u8; 32]> {
    let retired: BTreeSet<Ulid> = heads
        .iter()
        .flat_map(|head| head.predecessors.iter().copied())
        .collect();
    let mut digests: Vec<[u8; 32]> = heads
        .iter()
        .filter(|head| !retired.contains(&head.revision_id))
        .filter_map(|head| head.payload.as_deref())
        .map(|payload| *blake3::hash(payload.as_bytes()).as_bytes())
        .collect();
    digests.sort_unstable();
    digests.dedup();
    digests
}

fn config_read(realm_id: RealmId) -> IoCall {
    let target = DocumentTarget::RealmConfig { realm_id };
    IoCall::Read(vec![(target.storage_keyspace(), target.storage_key())])
}

fn valid_head(head: &VaultRevision, realm_id: RealmId, user_id: UserId) -> bool {
    head.user_id == user_id
        && head.realm_id == realm_id
        && head.validate().is_ok()
        && head.origin_signed()
}

impl HolderRecord for VaultRecords {
    const LABEL: &'static str = "vault";

    fn read(message: MetadataTransportMessage) -> Answer<Self> {
        match message {
            MetadataTransportMessage::FetchedVaultRecords {
                result: Ok(records),
            } if records.is_empty() => Answer::Missing,
            MetadataTransportMessage::FetchedVaultRecords {
                result: Ok(records),
            } => Answer::Found(records),
            MetadataTransportMessage::FetchedVaultRecords {
                result: Err(MetadataReadError::Unauthorized | MetadataReadError::Forbidden),
            } => Answer::Denied,
            _ => Answer::Skip,
        }
    }
}

/// The first or a following page of one user's vault heads or key records on this node.
fn page_call(user_id: UserId, heads: bool, after: Option<Key>) -> IoCall {
    let (space, limit) = match heads {
        true => (VAULT_REVISION_KEYSPACE, MAX_VAULT_HEADS),
        false => (USER_KEY_KEYSPACE, MAX_KEY_RECORDS),
    };
    IoCall::Page {
        space,
        prefix: user_record_prefix(user_id),
        after,
        limit,
    }
}

fn decode_page(heads: bool, rows: Vec<(Key, Value)>) -> Result<VaultRecords, ConversionError> {
    let values = rows.iter().map(|(_, value)| value.as_ref());
    Ok(match heads {
        true => VaultRecords::Heads(
            values
                .map(VaultRevision::from_bytes)
                .collect::<Result<_, _>>()?,
        ),
        false => VaultRecords::Keys(
            values
                .map(UserKeyRecord::from_bytes)
                .collect::<Result<_, _>>()?,
        ),
    })
}

/// Asks the holders in rank order, each with its share of the deadline; the answer arrives as a
/// vault fetch event.
fn fetch_child(fetch: &VaultFetchEffect) -> Box<dyn SubOperation> {
    let request = MetadataTransportMessage::FetchVaultRecords {
        user_id: fetch.user_id,
        query: fetch.query.clone(),
    };
    let holders = fetch.holders.as_slice();
    let operation =
        HolderFetchOperation::<VaultRecords>::new(holders, &request, fetch.deadline, Budget::Split);
    boxed_suboperation(operation, |result| {
        Event::Net(NetEvent::VaultFetch(match result {
            Ok(Fetched::Found { holder, value }) => VaultFetchEvent::Fetched {
                holder,
                records: Box::new(value),
            },
            Ok(Fetched::NotFound) => VaultFetchEvent::NotFound,
            Ok(Fetched::Denied) => VaultFetchEvent::Denied,
            Ok(Fetched::Unavailable(reason)) => VaultFetchEvent::Unavailable(reason),
            Err(error) => VaultFetchEvent::Unavailable(error.to_string()),
        }))
    })
}

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;
