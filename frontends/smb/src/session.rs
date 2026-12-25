//! State of one SMB connection: the negotiated parameters, the credit window, sessions in
//! handshake or ready, their trees, opens scoped to (session, tree, FileId) and waiting work.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, HashMap, HashSet};

use parking_lot::Mutex;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::backend::{Credential, ObjectKind, Scope, ShareTarget, TreeGrant};
use crate::crypto::{Cipher, PreauthHash, Sealer, SessionKeys, Signing};
use crate::ntlm::Challenge;
use crate::status;
use crate::wire::FileId;

/// Trees one session may connect; every bucket or job view a client maps is one tree.
pub(crate) const TREE_LIMIT: usize = 256;
/// Opens one connection may hold; each keeps a backend handle and its path.
pub(crate) const OPEN_LIMIT: usize = 16_384;

/// What NEGOTIATE settled for the connection.
#[derive(Clone, Debug)]
pub(crate) struct Negotiated {
    pub cipher: Cipher,
    pub signing: Signing,
    pub client_guid: [u8; 16],
    pub client_mode: u16,
    pub client_capabilities: u32,
    pub dialects: Vec<u16>,
}

/// How the client wraps its NTLM tokens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Mechanism {
    /// SPNEGO; `list` is the client's DER MechTypeList and `preferred` whether NTLMSSP was
    /// its first choice.
    Spnego {
        list: Vec<u8>,
        preferred: bool,
    },
    Raw,
}

#[derive(Debug, Default)]
pub(crate) struct Handshake {
    pub preauth: PreauthHash,
    pub mechanism: Option<Mechanism>,
    pub challenge: Option<Challenge>,
}

/// An authenticated session. An expired one keeps its keys so requests still get an
/// encrypted NETWORK_SESSION_EXPIRED answer, until its LOGOFF or a login that needs its place.
pub(crate) struct Ready {
    pub credential: Credential,
    pub keys: SessionKeys,
    pub sealer: Sealer,
    pub expired: bool,
}

pub(crate) enum Stage {
    Handshake(Handshake),
    Ready(Box<Ready>),
}

pub(crate) struct Tree {
    pub share: ShareTarget,
    pub grant: TreeGrant,
}

pub(crate) struct Session {
    pub stage: Stage,
    pub trees: HashMap<u32, Tree>,
    pub next_tree: u32,
    /// When its setup began, which bounds how long the setup may stay unfinished.
    pub started: Instant,
}

impl Session {
    pub fn new(preauth: PreauthHash, started: Instant) -> Self {
        Self {
            stage: Stage::Handshake(Handshake {
                preauth,
                ..Handshake::default()
            }),
            trees: HashMap::new(),
            next_tree: 1,
            started,
        }
    }
}

/// Directory enumeration state kept on an open between QUERY_DIRECTORY requests. It holds no
/// entry: `cursor` starts the current page and `emitted` names what it already returned.
#[derive(Clone, Debug, Default)]
pub(crate) struct Listing {
    pub pattern: String,
    pub emitted: HashSet<String>,
    pub cursor: Option<String>,
    pub exhausted: bool,
    pub returned: bool,
}

pub(crate) struct Open {
    pub session_id: u64,
    pub tree_id: u32,
    pub persistent: u64,
    pub handle: u64,
    pub granted: u32,
    pub kind: ObjectKind,
    pub path: String,
    pub scope: Scope,
    pub read_only: bool,
    pub write_through: bool,
    pub listing: Option<Listing>,
}

/// A copy of the fields of one open that a command needs outside the state lock.
#[derive(Clone, Debug)]
pub(crate) struct OpenView {
    pub volatile: u64,
    pub handle: u64,
    pub granted: u32,
    pub kind: ObjectKind,
    pub path: String,
    pub scope: Scope,
    pub read_only: bool,
    pub write_through: bool,
}

/// A request that may still be cancelled, keyed by MessageId.
pub(crate) struct Waiting {
    pub session_id: u64,
    pub async_id: Option<u64>,
    pub token: CancellationToken,
    /// A waiting LOCK, which a disconnect cancels since it may wait on opens cleanup releases.
    pub lock: bool,
    /// Whether a CANCEL of the client ends the request.
    pub cancellable: bool,
}

/// Granted MessageIds: `[start, end)` minus the ones already used. Each request consumes
/// its CreditCharge ids; a reused or ungranted id is a protocol violation.
#[derive(Debug)]
pub(crate) struct CreditWindow {
    start: u64,
    end: u64,
    used: BTreeSet<u64>,
    limit: u64,
}

impl CreditWindow {
    pub fn new(limit: u16) -> Self {
        Self {
            start: 0,
            end: 1,
            used: BTreeSet::new(),
            limit: u64::from(limit.max(1)),
        }
    }

    fn outstanding(&self) -> u64 {
        self.end - self.start - self.used.len() as u64
    }

    pub fn consume(&mut self, message_id: u64, charge: u16) -> bool {
        let charge = u64::from(charge.max(1));
        let Some(last) = message_id.checked_add(charge) else {
            return false;
        };
        if message_id < self.start || last > self.end {
            return false;
        }
        if self.used.range(message_id..last).next().is_some() {
            return false;
        }
        self.used.extend(message_id..last);
        while self.used.remove(&self.start) {
            self.start += 1;
        }
        true
    }

    /// Grants up to `requested` new credits while keeping at least one outstanding.
    pub fn grant(&mut self, requested: u16) -> u16 {
        // The span, not the outstanding count, is bounded: a skipped lowest id stalls the
        // window, so `used` never holds `limit` ids.
        let room = self.limit.saturating_sub(self.end - self.start);
        let mut granted = u64::from(requested).min(room);
        if granted == 0 && self.outstanding() == 0 {
            granted = 1;
        }
        let end = self.end.saturating_add(granted);
        let advanced = end - self.end;
        self.end = end;
        advanced as u16
    }
}

pub(crate) struct ConnectionState {
    pub negotiated: Option<Negotiated>,
    pub preauth: PreauthHash,
    pub credits: CreditWindow,
    pub sessions: HashMap<u64, Session>,
    pub opens: HashMap<u64, Open>,
    /// Places under OPEN_LIMIT held by creates and closes that still wait on the backend.
    pub reserved: usize,
    pub waiting: HashMap<u64, Waiting>,
    pub next_volatile: u64,
    pub next_async: u64,
}

impl ConnectionState {
    pub fn new(credit_limit: u16) -> Self {
        Self {
            negotiated: None,
            preauth: PreauthHash::default(),
            credits: CreditWindow::new(credit_limit),
            sessions: HashMap::new(),
            opens: HashMap::new(),
            reserved: 0,
            waiting: HashMap::new(),
            next_volatile: 1,
            next_async: 1,
        }
    }

    /// The credential of a ready session, or the status for a missing, unfinished or
    /// expired one.
    pub fn credential(&self, session_id: u64) -> Result<Credential, u32> {
        match self.sessions.get(&session_id).map(|session| &session.stage) {
            Some(Stage::Ready(ready)) if ready.expired => Err(status::NETWORK_SESSION_EXPIRED),
            Some(Stage::Ready(ready)) => Ok(ready.credential.clone()),
            Some(Stage::Handshake(_)) => Err(status::ACCESS_DENIED),
            None => Err(status::USER_SESSION_DELETED),
        }
    }

    pub fn tree(&self, session_id: u64, tree_id: u32) -> Result<(ShareTarget, TreeGrant), u32> {
        let session = self
            .sessions
            .get(&session_id)
            .ok_or(status::USER_SESSION_DELETED)?;
        let tree = session
            .trees
            .get(&tree_id)
            .ok_or(status::NETWORK_NAME_DELETED)?;
        Ok((tree.share.clone(), tree.grant))
    }

    /// Refuses one more tree in a session that holds TREE_LIMIT, as a share at its use limit.
    pub fn tree_room(&self, session_id: u64) -> Result<(), u32> {
        let held = (self.sessions.get(&session_id)).map_or(0, |session| session.trees.len());
        if held >= TREE_LIMIT {
            return Err(status::REQUEST_NOT_ACCEPTED);
        }
        Ok(())
    }

    /// Takes one place under OPEN_LIMIT, or refuses when the opens and the held places fill it.
    pub fn reserve_open(&mut self) -> Result<(), u32> {
        if self.opens.len() + self.reserved >= OPEN_LIMIT {
            return Err(status::TOO_MANY_FILES);
        }
        self.reserved += 1;
        Ok(())
    }

    /// The open behind `file_id`, which must belong to this session and tree.
    pub fn open(&self, session_id: u64, tree_id: u32, file_id: FileId) -> Result<OpenView, u32> {
        let open = self
            .opens
            .get(&file_id.volatile)
            .filter(|open| {
                open.session_id == session_id
                    && open.tree_id == tree_id
                    && open.persistent == file_id.persistent
            })
            .ok_or(status::FILE_CLOSED)?;
        Ok(OpenView {
            volatile: file_id.volatile,
            handle: open.handle,
            granted: open.granted,
            kind: open.kind,
            path: open.path.clone(),
            scope: open.scope.clone(),
            read_only: open.read_only,
            write_through: open.write_through,
        })
    }

    /// Removes every open matching `filter` and returns what the backend must close. Each one
    /// keeps its place in `reserved` until `close_all` has closed it.
    pub fn take_opens<F>(&mut self, filter: F) -> Vec<(Scope, u64)>
    where
        F: Fn(&Open) -> bool,
    {
        let chosen: Vec<u64> = self
            .opens
            .iter()
            .filter(|(_, open)| filter(open))
            .map(|(volatile, _)| *volatile)
            .collect();
        let taken: Vec<(Scope, u64)> = chosen
            .into_iter()
            .filter_map(|volatile| self.opens.remove(&volatile))
            .map(|open| (open.scope, open.handle))
            .collect();
        self.reserved += taken.len();
        taken
    }

    /// Expires every ready session of `access_key` and returns their opens to close.
    pub fn expire_key(&mut self, access_key: &str) -> Vec<(Scope, u64)> {
        let mut expired = Vec::new();
        for (session_id, session) in &mut self.sessions {
            if let Stage::Ready(ready) = &mut session.stage
                && ready.credential.access_key == access_key
            {
                ready.expired = true;
                session.trees.clear();
                expired.push(*session_id);
            }
        }
        self.take_opens(|open| expired.contains(&open.session_id))
    }

    /// Expires one ready session, or drops one still in handshake, and returns its opens.
    pub fn expire_session(&mut self, session_id: u64) -> Vec<(Scope, u64)> {
        match self.sessions.get_mut(&session_id) {
            Some(Session {
                stage: Stage::Ready(ready),
                trees,
                ..
            }) => {
                ready.expired = true;
                trees.clear();
            }
            Some(_) => {
                self.sessions.remove(&session_id);
            }
            None => {}
        }
        self.take_opens(|open| open.session_id == session_id)
    }

    /// Removes a session after LOGOFF or a failed handshake and returns its opens.
    pub fn remove_session(&mut self, session_id: u64) -> Vec<(Scope, u64)> {
        self.sessions.remove(&session_id);
        self.take_opens(|open| open.session_id == session_id)
    }

    /// Removes the oldest expired session that holds no open and owes no waiting request an
    /// answer, so a login finds its place; every other session keeps its keys.
    pub fn reclaim_expired(&mut self) {
        let mut busy: HashSet<u64> = self
            .waiting
            .values()
            .map(|waiting| waiting.session_id)
            .collect();
        busy.extend(self.opens.values().map(|open| open.session_id));
        let oldest = self
            .sessions
            .iter()
            .filter(|(session_id, session)| {
                matches!(&session.stage, Stage::Ready(ready) if ready.expired)
                    && !busy.contains(*session_id)
            })
            .min_by_key(|(_, session)| session.started)
            .map(|(session_id, _)| *session_id);
        if let Some(session_id) = oldest {
            self.sessions.remove(&session_id);
        }
    }

    pub fn cipher(&self) -> Option<Cipher> {
        self.negotiated.as_ref().map(|negotiated| negotiated.cipher)
    }
}

/// One place counted in `ConnectionState::reserved`. Dropped unfilled, also when its request is
/// cancelled, it returns the place; it must not be dropped while the state lock is held.
pub(crate) struct OpenReservation<'a> {
    state: &'a Mutex<ConnectionState>,
    filled: bool,
}

impl<'a> OpenReservation<'a> {
    /// Wraps a place the caller already counted under the lock of `state`.
    pub fn new(state: &'a Mutex<ConnectionState>) -> Self {
        Self {
            state,
            filled: false,
        }
    }

    /// Turns the place into the open `volatile`, under the lock the caller holds.
    pub fn fill(mut self, state: &mut ConnectionState, volatile: u64, open: Open) {
        state.reserved -= 1;
        state.opens.insert(volatile, open);
        self.filled = true;
    }
}

impl Drop for OpenReservation<'_> {
    fn drop(&mut self) {
        if !self.filled {
            self.state.lock().reserved -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::seeded;
    use proptest::collection::vec;
    use proptest::prelude::*;

    #[test]
    fn credits_consume_once() {
        let mut window = CreditWindow::new(8);
        assert!(window.consume(0, 0));
        assert!(!window.consume(0, 1), "a reused MessageId is refused");
        assert_eq!(window.grant(4), 4);
        assert!(!window.consume(5, 1), "an ungranted MessageId is refused");
        assert!(window.consume(3, 1), "ids may arrive out of order");
        assert!(window.consume(1, 2));
        assert!(window.consume(4, 1));
        assert_eq!(window.outstanding(), 0);
    }

    #[test]
    fn credits_respect_limit() {
        let mut window = CreditWindow::new(4);
        assert_eq!(window.grant(100), 3);
        assert_eq!(window.grant(100), 0);
        assert!(window.consume(0, 4));
        assert_eq!(window.grant(0), 1, "at least one credit stays available");
        assert!(
            !window.consume(u64::MAX, 2),
            "overflowing ranges are refused"
        );
    }

    #[test]
    fn multi_credit_charge() {
        let mut window = CreditWindow::new(16);
        window.grant(15);
        assert!(window.consume(0, 4));
        assert!(!window.consume(3, 1));
        assert!(window.consume(4, 1));
    }

    // A peer that never sends the lowest granted MessageId stops receiving credits; the span
    // and the consumed ids stay within the limit until that id arrives.
    #[test]
    fn skipped_id_stalls() {
        let mut window = CreditWindow::new(512);
        assert!(window.consume(0, 1));
        let mut next = 2;
        for _ in 0..200 {
            window.grant(512);
            if window.end > next {
                let charge = u16::try_from(window.end - next).expect("a charge within the limit");
                assert!(window.consume(next, charge));
                next = window.end;
            }
            assert!(window.end - window.start <= 512);
            assert!(window.used.len() < 512);
        }
        assert_eq!(window.used.len(), 511);
        assert_eq!(window.grant(512), 0, "a stalled window grants nothing");
        assert!(window.consume(1, 1));
        assert!(window.used.is_empty());
        assert_eq!(
            window.grant(512),
            512,
            "the window reopens once the id arrives"
        );
    }

    // Near u64::MAX the window end saturates, and a grant reports only the ids it added.
    #[test]
    fn grant_reports_advance() {
        let mut window = CreditWindow {
            start: u64::MAX - 2,
            end: u64::MAX - 2,
            used: BTreeSet::new(),
            limit: 8,
        };
        assert_eq!(window.grant(8), 2);
        assert_eq!(window.end, u64::MAX);
        assert!(window.consume(u64::MAX - 2, 2));
        assert_eq!(window.grant(8), 0, "no id is left to grant");
    }

    /// MessageIds near the window start and at the top of the u64 range.
    fn message_id() -> impl Strategy<Value = u64> {
        prop_oneof![0u64..96, (u64::MAX - 96)..=u64::MAX]
    }

    proptest! {
        #![proptest_config(seeded(256))]

        // Peer MessageIds and charges never wrap the window: an id is consumed at most once,
        // only inside the granted range, and the span and consumed ids stay within the limit.
        #[test]
        fn credits_never_wrap(
            steps in vec((message_id(), prop_oneof![0u16..4, any::<u16>()], 0u16..80), 1..48),
        ) {
            let mut window = CreditWindow::new(32);
            let mut consumed = BTreeSet::new();
            for (message_id, charge, requested) in steps {
                let (start, end) = (window.start, window.end);
                if window.consume(message_id, charge) {
                    let last = message_id + u64::from(charge.max(1));
                    prop_assert!(message_id >= start && last <= end);
                    for id in message_id..last {
                        prop_assert!(consumed.insert(id), "MessageId {} reused", id);
                    }
                }
                window.grant(requested);
                prop_assert!(window.outstanding() <= 32);
                prop_assert!(window.end - window.start <= 32 && window.used.len() < 32);
            }
        }

        // A client that spends its credits in order, counting them from the grants alone, with
        // any charge and any requested credits, zero included, always holds one and is served.
        #[test]
        fn ordered_client_served(
            steps in vec(
                (
                    prop_oneof![Just(0u16), any::<u16>()],
                    prop_oneof![Just(0u16), 1u16..4, any::<u16>()],
                ),
                1..64,
            ),
            limit in 0u16..=600,
        ) {
            let mut window = CreditWindow::new(limit);
            // MessageId 0 is granted from the start, for the first NEGOTIATE.
            let (mut held, mut next) = (1u64, 0u64);
            for (charge, requested) in steps {
                prop_assert!(held >= 1, "the client holds a credit");
                let charge = u64::from(charge) % (held + 1);
                prop_assert!(window.consume(next, charge as u16), "MessageId {} refused", next);
                next += charge.max(1);
                held -= charge.max(1);
                let granted = window.grant(requested);
                prop_assert!(granted <= requested.max(1));
                held += u64::from(granted);
            }
            prop_assert!(held >= 1, "the client holds a credit");
        }

        // A client that sends its granted ids in any order, keeping some back for later rounds,
        // is always served and holds a credit after every grant.
        #[test]
        fn shuffled_client_served(
            rounds in vec(
                (
                    0u16..64,
                    vec(any::<proptest::sample::Index>(), 64),
                    any::<proptest::sample::Index>(),
                ),
                1..32,
            ),
            limit in 1u16..=64,
        ) {
            let mut window = CreditWindow::new(limit);
            let mut pending: Vec<u64> = vec![0];
            for (requested, swaps, keep) in rounds {
                for (position, swap) in (1..pending.len()).rev().zip(&swaps) {
                    pending.swap(position, swap.index(position + 1));
                }
                let kept = pending.split_off(keep.index(pending.len() + 1));
                for id in pending {
                    prop_assert!(window.consume(id, 1), "MessageId {} refused", id);
                }
                pending = kept;
                let end = window.end;
                window.grant(requested);
                prop_assert!(window.outstanding() >= 1, "no credit after a grant");
                pending.extend(end..window.end);
            }
            for id in pending {
                prop_assert!(window.consume(id, 1), "MessageId {} refused", id);
            }
        }
    }
}
