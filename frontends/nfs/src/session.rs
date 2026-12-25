//! Volatile NFSv4.1 clients, sessions and slots: EXCHANGE_ID and CREATE_SESSION sequencing,
//! negotiated channel limits, per-slot replay detection and connection binding per host.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;
use ulid::Ulid;

use crate::backend::ReplayGrant;
use crate::rpc::RpcPrincipal;
use crate::types::NfsStat4;

/// Largest slot table one session may negotiate.
pub const SLOT_LIMIT: u32 = 64;
/// Most operations one compound may carry.
pub const OPERATION_LIMIT: u32 = 64;
/// Largest reply a slot keeps for replay, in bytes.
pub const CACHED_LIMIT: u32 = 64 * 1024;
/// Reply cache bytes the sessions of one host may reserve together. A new session past it drops
/// the oldest sessions of its host that are safe to drop, then gets fewer slots, or waits.
pub const CACHE_BUDGET: usize = 64 * 1024 * 1024;
/// Client records one host may hold; a host has about one per network namespace that mounts.
pub const CLIENT_LIMIT: usize = 32;
/// RFC 8881 `EXCHGID4_FLAG_*` values this server sets.
pub const CONFIRMED_FLAG: u32 = 0x8000_0000;
pub const NON_PNFS_FLAG: u32 = 0x0001_0000;

pub struct SessionTable {
    boot: u32,
    next_client: u32,
    next_session: u64,
    clients: HashMap<u64, Client>,
    /// The newest client record of each host and owner; owners never cross hosts.
    owners: HashMap<(Ulid, Bytes), u64>,
    sessions: HashMap<[u8; 16], Session>,
    /// Sessions by host and creation number, so a host past its budget finds its oldest.
    created: BTreeMap<(Ulid, u64), [u8; 16]>,
    /// The reply cache bytes the sessions of each host reserve against CACHE_BUDGET.
    reserved: HashMap<Ulid, usize>,
}

impl SessionTable {
    /// `boot` makes client ids of an earlier server instance unknown after a restart.
    pub fn new(boot: u32) -> Self {
        Self {
            boot,
            next_client: 0,
            next_session: 0,
            clients: HashMap::new(),
            owners: HashMap::new(),
            sessions: HashMap::new(),
            created: BTreeMap::new(),
            reserved: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub fn client(&self, client_id: u64) -> Option<&Client> {
        self.clients.get(&client_id)
    }

    fn new_client_id(&mut self) -> u64 {
        self.next_client = self.next_client.wrapping_add(1);
        (u64::from(self.boot) << 32) | u64::from(self.next_client)
    }

    /// EXCHANGE_ID: finds or records the client of `owner` on the sending host. A changed
    /// verifier is a client restart and starts a new unconfirmed record. A host at
    /// CLIENT_LIMIT records loses its oldest unconfirmed one, or waits when all are confirmed.
    pub fn exchange(
        &mut self,
        sender: Sender<'_>,
        owner: Bytes,
        verifier: [u8; 8],
        now: Instant,
    ) -> Result<ExchangeResult, NfsStat4> {
        let key = (sender.host_id, owner.clone());
        if let Some(existing) = self
            .owners
            .get(&key)
            .and_then(|id| self.clients.get_mut(id))
        {
            if existing.verifier == verifier {
                if existing.confirmed && existing.principal != *sender.principal {
                    return Err(NfsStat4::ClientInUse);
                }
                // Only SEQUENCE and a new session renew a confirmed record, so a client whose
                // setup keeps failing cannot keep its idle sessions from the sweeper.
                if !existing.confirmed {
                    existing.renewed = now;
                }
                return Ok(ExchangeResult {
                    client_id: existing.client_id,
                    sequence: existing.sequence,
                    confirmed: existing.confirmed,
                });
            }
            if !existing.confirmed {
                let stale = existing.client_id;
                self.clients.remove(&stale);
            }
        }
        if !self.client_room(sender.host_id) {
            return Err(NfsStat4::Delay);
        }
        let client_id = self.new_client_id();
        let client = Client {
            client_id,
            host_id: sender.host_id,
            owner,
            verifier,
            principal: sender.principal.clone(),
            confirmed: false,
            sequence: 1,
            created: None,
            reclaim_complete: false,
            renewed: now,
        };
        self.clients.insert(client_id, client);
        self.owners.insert(key, client_id);
        Ok(ExchangeResult {
            client_id,
            sequence: 1,
            confirmed: false,
        })
    }

    /// CREATE_SESSION. Returns the result and the ids of older records it replaced, whose
    /// state the caller drops. A session past CACHE_BUDGET first gets room or fewer slots, or
    /// DELAY.
    pub fn create_session(
        &mut self,
        sender: Sender<'_>,
        request: CreateRequest,
        now: Instant,
    ) -> Result<(CreatedSession, Vec<u64>), NfsStat4> {
        let client = self
            .clients
            .get_mut(&request.client_id)
            .filter(|client| client.host_id == sender.host_id)
            .ok_or(NfsStat4::StaleClient)?;
        if request.sequence == client.sequence.wrapping_sub(1)
            && let Some(created) = client.created.clone()
        {
            return Ok((created, Vec::new()));
        }
        if request.sequence != client.sequence {
            return Err(NfsStat4::SequenceMisordered);
        }
        let proposed = ChannelAttributes::negotiate(
            &request.fore,
            request.limits.max_request,
            request.limits.max_response,
        );
        let replaced = self.replaced_by(request.client_id);
        // Nothing changes before the session fits, so a DELAY confirms nothing.
        let (fore, dropped) =
            self.fit_budget(sender.host_id, request.client_id, proposed, &replaced)?;
        let back = ChannelAttributes {
            max_requests: 1,
            ..ChannelAttributes::negotiate(
                &request.back,
                request.limits.max_request,
                request.limits.max_response,
            )
        };
        let created = CreatedSession {
            session_id: request.session_id,
            sequence: request.sequence,
            flags: 0,
            fore,
            back,
        };
        let client = self
            .clients
            .get_mut(&request.client_id)
            .ok_or(NfsStat4::StaleClient)?;
        client.sequence = client.sequence.wrapping_add(1);
        client.created = Some(created.clone());
        client.confirmed = true;
        client.renewed = now;
        for old in &replaced {
            self.drop_client(*old);
        }
        self.remove_session(&request.session_id);
        for id in &dropped {
            self.remove_session(id);
        }
        let reserved = reservation(&fore);
        let number = self.next_session;
        self.next_session += 1;
        self.created
            .insert((sender.host_id, number), request.session_id);
        *self.reserved.entry(sender.host_id).or_default() += reserved;
        let slot = Slot {
            sequence: 0,
            busy: false,
            reply: SlotReply::Empty,
        };
        self.sessions.insert(
            request.session_id,
            Session {
                client_id: request.client_id,
                host_id: sender.host_id,
                fore,
                slots: vec![slot; fore.max_requests as usize],
                connections: HashSet::from([sender.connection]),
                number,
                reserved,
            },
        );
        Ok((created, replaced))
    }

    /// Other records of the same host and owner as `client_id`.
    fn replaced_by(&self, client_id: u64) -> Vec<u64> {
        let Some(client) = self.clients.get(&client_id) else {
            return Vec::new();
        };
        self.clients
            .values()
            .filter(|other| {
                other.client_id != client_id
                    && other.host_id == client.host_id
                    && other.owner == client.owner
            })
            .map(|other| other.client_id)
            .collect()
    }

    fn drop_client(&mut self, client_id: u64) {
        if let Some(client) = self.clients.remove(&client_id) {
            let key = (client.host_id, client.owner);
            if self.owners.get(&key) == Some(&client_id) {
                self.owners.remove(&key);
            }
        }
        let dropped: Vec<[u8; 16]> = (self.sessions.iter())
            .filter(|(_, session)| session.client_id == client_id)
            .map(|(id, _)| *id)
            .collect();
        for id in &dropped {
            self.remove_session(id);
        }
    }

    /// Whether the host of a new client record has room, after dropping its oldest unconfirmed
    /// record when it holds CLIENT_LIMIT.
    fn client_room(&mut self, host_id: Ulid) -> bool {
        let mut held = 0;
        let mut oldest: Option<(Instant, u64)> = None;
        for client in self
            .clients
            .values()
            .filter(|client| client.host_id == host_id)
        {
            held += 1;
            let age = (client.renewed, client.client_id);
            if !client.confirmed && oldest.is_none_or(|first| age < first) {
                oldest = Some(age);
            }
        }
        if held < CLIENT_LIMIT {
            return true;
        }
        match oldest {
            Some((_, client_id)) => {
                self.drop_client(client_id);
                true
            }
            None => false,
        }
    }

    /// The fore channel a new session of `client_id` gets within CACHE_BUDGET and the sessions it
    /// drops for room: sessions safe to drop that are not another client's saved CREATE_SESSION
    /// result, oldest first, then fewer slots, or DELAY. Sessions of `replaced` records are free.
    fn fit_budget(
        &self,
        host_id: Ulid,
        client_id: u64,
        fore: ChannelAttributes,
        replaced: &[u64],
    ) -> Result<(ChannelAttributes, Vec<[u8; 16]>), NfsStat4> {
        let mut held = self.reserved.get(&host_id).copied().unwrap_or(0);
        for session in self.sessions.values() {
            if replaced.contains(&session.client_id) {
                held = held.saturating_sub(session.reserved);
            }
        }
        let mut dropped = Vec::new();
        for (_, id) in self.created.range((host_id, 0)..=(host_id, u64::MAX)) {
            if held + reservation(&fore) <= CACHE_BUDGET {
                break;
            }
            if let Some(session) = self.sessions.get(id)
                && !replaced.contains(&session.client_id)
                && safe_to_drop(session)
                && (session.client_id == client_id || !self.replayable(session.client_id, id))
            {
                held -= session.reserved;
                dropped.push(*id);
            }
        }
        let slot = size_of::<Slot>() + fore.max_cached as usize;
        let room = CACHE_BUDGET.saturating_sub(held + size_of::<Session>());
        let slots = u32::try_from(room / slot).unwrap_or(u32::MAX);
        let max_requests = slots.min(fore.max_requests);
        if max_requests == 0 {
            return Err(NfsStat4::Delay);
        }
        let fore = ChannelAttributes {
            max_requests,
            ..fore
        };
        Ok((fore, dropped))
    }

    /// Whether `session_id` is the saved CREATE_SESSION result of `client_id`. That client gets it
    /// again when it retries a CREATE_SESSION whose reply it lost, so the session must stay.
    fn replayable(&self, client_id: u64, session_id: &[u8; 16]) -> bool {
        self.clients
            .get(&client_id)
            .and_then(|client| client.created.as_ref())
            .is_some_and(|created| created.session_id == *session_id)
    }

    /// Removes one session with its place in the creation order and its reservation.
    fn remove_session(&mut self, session_id: &[u8; 16]) {
        let Some(session) = self.sessions.remove(session_id) else {
            return;
        };
        self.created.remove(&(session.host_id, session.number));
        let held = self.reserved.remove(&session.host_id).unwrap_or(0);
        let left = held.saturating_sub(session.reserved);
        if left > 0 {
            self.reserved.insert(session.host_id, left);
        }
    }

    /// SEQUENCE: checks the session, its host and limits, then the slot sequence. A session
    /// of another host is unknown to the sender.
    pub fn begin(
        &mut self,
        sender: Sender<'_>,
        request: SlotRequest,
        now: Instant,
    ) -> SlotDecision {
        let Some(session) = self
            .sessions
            .get_mut(&request.session)
            .filter(|session| session.host_id == sender.host_id)
        else {
            return SlotDecision::Fail(NfsStat4::BadSession);
        };
        let fore = session.fore;
        if request.shape.size > fore.max_request as usize {
            return SlotDecision::Fail(NfsStat4::RequestTooBig);
        }
        if request.shape.operations > fore.max_operations as usize {
            return SlotDecision::Fail(NfsStat4::TooManyOperations);
        }
        let Some(slot) = session.slots.get_mut(request.slot as usize) else {
            return SlotDecision::Fail(NfsStat4::BadSlot);
        };
        if request.highest < request.slot {
            return SlotDecision::Fail(NfsStat4::BadHighSlot);
        }
        let client_id = session.client_id;
        if request.sequence == slot.sequence {
            if slot.busy {
                return SlotDecision::Fail(NfsStat4::Delay);
            }
            return match &slot.reply {
                SlotReply::Cached {
                    digest,
                    bytes,
                    grant,
                } if *digest == request.digest => SlotDecision::Replay {
                    bytes: bytes.clone(),
                    grant: grant.clone(),
                },
                SlotReply::Uncached { digest } if *digest == request.digest => {
                    SlotDecision::Uncached {
                        client_id,
                        highest: fore.max_requests.saturating_sub(1),
                    }
                }
                SlotReply::Empty => SlotDecision::Fail(NfsStat4::SequenceMisordered),
                _ => SlotDecision::Fail(NfsStat4::FalseRetry),
            };
        }
        if request.sequence != slot.sequence.wrapping_add(1) || slot.busy {
            return SlotDecision::Fail(NfsStat4::SequenceMisordered);
        }
        slot.sequence = request.sequence;
        slot.busy = true;
        slot.reply = SlotReply::Empty;
        session.connections.insert(sender.connection);
        let highest = fore.max_requests.saturating_sub(1);
        if let Some(client) = self.clients.get_mut(&client_id) {
            client.renewed = now;
        }
        SlotDecision::Execute {
            client_id,
            fore,
            highest,
        }
    }

    /// Stores the reply of an executed request and frees its slot.
    pub fn finish(&mut self, session: &[u8; 16], slot: u32, reply: SlotReply) {
        if let Some(slot) = self
            .sessions
            .get_mut(session)
            .and_then(|session| session.slots.get_mut(slot as usize))
        {
            slot.busy = false;
            slot.reply = reply;
        }
    }

    pub fn destroy_session(
        &mut self,
        sender: Sender<'_>,
        session: &[u8; 16],
    ) -> Result<(), NfsStat4> {
        match self.sessions.get(session) {
            Some(found) if found.host_id == sender.host_id => {
                self.remove_session(session);
                Ok(())
            }
            _ => Err(NfsStat4::BadSession),
        }
    }

    /// BIND_CONN_TO_SESSION, nconnect and trunking: only a connection of the same host binds.
    pub fn bind(&mut self, sender: Sender<'_>, session: &[u8; 16]) -> Result<(), NfsStat4> {
        match self.sessions.get_mut(session) {
            Some(found) if found.host_id == sender.host_id => {
                found.connections.insert(sender.connection);
                Ok(())
            }
            _ => Err(NfsStat4::BadSession),
        }
    }

    pub fn destroy_client(&mut self, sender: Sender<'_>, client_id: u64) -> Result<(), NfsStat4> {
        match self.clients.get(&client_id) {
            Some(client) if client.host_id == sender.host_id => {}
            _ => return Err(NfsStat4::StaleClient),
        }
        if self
            .sessions
            .values()
            .any(|session| session.client_id == client_id)
        {
            return Err(NfsStat4::ClientBusy);
        }
        self.drop_client(client_id);
        Ok(())
    }

    pub fn reclaim_complete(&mut self, client_id: u64) -> Result<(), NfsStat4> {
        let client = self
            .clients
            .get_mut(&client_id)
            .ok_or(NfsStat4::StaleClient)?;
        if client.reclaim_complete {
            return Err(NfsStat4::CompleteAlready);
        }
        client.reclaim_complete = true;
        Ok(())
    }

    /// Unbinds a closed connection from every session.
    pub fn disconnect(&mut self, connection: u64) {
        for session in self.sessions.values_mut() {
            session.connections.remove(&connection);
        }
    }

    /// Clients whose lease ran out at `now`. A request that still runs renews the lease, since its
    /// client may not get another one through before the answer.
    pub fn expired(&mut self, now: Instant, lease: Duration) -> Vec<u64> {
        for session in self.sessions.values() {
            if session.slots.iter().any(|slot| slot.busy)
                && let Some(client) = self.clients.get_mut(&session.client_id)
            {
                client.renewed = client.renewed.max(now);
            }
        }
        self.clients
            .values()
            .filter(|client| now.saturating_duration_since(client.renewed) > lease)
            .map(|client| client.client_id)
            .collect()
    }

    /// Drops clients idle past `limit` with their sessions and returns their ids.
    pub fn forget_idle(&mut self, now: Instant, limit: Duration) -> Vec<u64> {
        let idle: Vec<u64> = self
            .clients
            .values()
            .filter(|client| now.saturating_duration_since(client.renewed) > limit)
            .map(|client| client.client_id)
            .collect();
        for client_id in &idle {
            self.drop_client(*client_id);
        }
        idle
    }

    /// Drops every client and session of a revoked host and returns the client ids.
    pub fn remove_host(&mut self, host_id: Ulid) -> Vec<u64> {
        let clients: Vec<u64> = self
            .clients
            .values()
            .filter(|client| client.host_id == host_id)
            .map(|client| client.client_id)
            .collect();
        for client_id in &clients {
            self.drop_client(*client_id);
        }
        clients
    }
}

/// `channel_attrs4` without the RDMA list, which this TCP server never uses.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChannelAttributes {
    pub header_pad: u32,
    pub max_request: u32,
    pub max_response: u32,
    pub max_cached: u32,
    pub max_operations: u32,
    pub max_requests: u32,
}

impl ChannelAttributes {
    /// Clamps a client proposal to what this server can hold.
    pub fn negotiate(proposed: &Self, max_request: u32, max_response: u32) -> Self {
        Self {
            header_pad: 0,
            max_request: proposed
                .max_request
                .clamp(1024.min(max_request), max_request),
            max_response: proposed
                .max_response
                .clamp(1024.min(max_response), max_response),
            max_cached: proposed.max_cached.min(CACHED_LIMIT),
            max_operations: proposed.max_operations.clamp(2, OPERATION_LIMIT),
            max_requests: proposed.max_requests.clamp(1, SLOT_LIMIT),
        }
    }
}

/// The size and length of one compound, checked against the session limits before it runs.
#[derive(Clone, Copy, Debug)]
pub struct RequestShape {
    pub size: usize,
    pub operations: usize,
}

#[derive(Clone, Debug)]
pub struct Client {
    pub client_id: u64,
    pub host_id: Ulid,
    pub owner: Bytes,
    pub verifier: [u8; 8],
    pub principal: RpcPrincipal,
    pub confirmed: bool,
    /// The CREATE_SESSION sequence id the next new session must carry.
    pub sequence: u32,
    pub created: Option<CreatedSession>,
    pub reclaim_complete: bool,
    pub renewed: Instant,
}

/// A CREATE_SESSION result, kept for its replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedSession {
    pub session_id: [u8; 16],
    pub sequence: u32,
    pub flags: u32,
    pub fore: ChannelAttributes,
    pub back: ChannelAttributes,
}

#[derive(Clone, Debug)]
pub enum SlotReply {
    Empty,
    Cached {
        digest: [u8; 32],
        bytes: Bytes,
        grant: Box<ReplayGrant>,
    },
    /// The reply was not kept; a retry gets RETRY_UNCACHED_REP after its SEQUENCE.
    Uncached {
        digest: [u8; 32],
    },
}

#[derive(Clone, Debug)]
pub struct Slot {
    pub sequence: u32,
    pub busy: bool,
    pub reply: SlotReply,
}

#[derive(Clone, Debug)]
pub struct Session {
    pub client_id: u64,
    pub host_id: Ulid,
    pub fore: ChannelAttributes,
    pub slots: Vec<Slot>,
    pub connections: HashSet<u64>,
    /// Its place in the creation order of its host.
    pub number: u64,
    /// The bytes it reserves against CACHE_BUDGET.
    pub reserved: usize,
}

/// What SEQUENCE decided for one slot.
#[derive(Clone, Debug)]
pub enum SlotDecision {
    /// A new request: run it; the slot is busy until `finish`.
    Execute {
        client_id: u64,
        fore: ChannelAttributes,
        highest: u32,
    },
    /// A retry of a cached reply; its grant must be rechecked before release.
    Replay {
        bytes: Bytes,
        grant: Box<ReplayGrant>,
    },
    /// A retry of a reply that was not kept: SEQUENCE succeeds and the next operation gets
    /// RETRY_UNCACHED_REP (RFC 8881 section 2.10.6.1.3).
    Uncached {
        client_id: u64,
        highest: u32,
    },
    Fail(NfsStat4),
}

#[derive(Clone, Debug)]
pub struct ExchangeResult {
    pub client_id: u64,
    pub sequence: u32,
    pub confirmed: bool,
}

/// One SEQUENCE request as the table sees it.
#[derive(Clone, Copy, Debug)]
pub struct SlotRequest {
    pub session: [u8; 16],
    pub slot: u32,
    pub sequence: u32,
    pub highest: u32,
    pub digest: [u8; 32],
    pub shape: RequestShape,
}

/// Who sends a session operation: the enrolled host, its connection and its RPC principal.
#[derive(Clone, Copy, Debug)]
pub struct Sender<'a> {
    pub host_id: Ulid,
    pub connection: u64,
    pub principal: &'a RpcPrincipal,
}

/// The CREATE_SESSION inputs after decoding.
#[derive(Clone, Copy, Debug)]
pub struct CreateRequest {
    pub client_id: u64,
    pub sequence: u32,
    pub session_id: [u8; 16],
    pub fore: ChannelAttributes,
    pub back: ChannelAttributes,
    pub limits: ServerLimits,
}

/// The largest request and reply this server accepts on the fore channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServerLimits {
    pub max_request: u32,
    pub max_response: u32,
}

/// The bytes a session may hold: its slot table with a full cached reply in every slot.
fn reservation(fore: &ChannelAttributes) -> usize {
    let slot = size_of::<Slot>() + fore.max_cached as usize;
    size_of::<Session>() + slot * fore.max_requests as usize
}

/// Whether a session can go without loss: no slot runs a request or keeps the reply of its last
/// one, cached or not, which the client may retry until it moves that slot on (RFC 8881 section
/// 2.10.6). Dropping a used session would lose that reply or let the request run twice.
fn safe_to_drop(session: &Session) -> bool {
    session
        .slots
        .iter()
        .all(|slot| !slot.busy && matches!(slot.reply, SlotReply::Empty))
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
