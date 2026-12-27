//! Node-local key requests and grant admission for scoped encrypted reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod enumerate;
pub mod envelope;
mod epoch;
pub mod member;
pub mod reissue;
mod requests;
mod snapshot;

use crate::users::vault::read::{ReadVaultConfig, ReadVaultError, ReadVaultOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::VaultQuery;
use aruna_core::errors::BlobError;
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::*;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{outside_answer, values};
use aruna_core::structs::execution::notification;
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction};
use aruna_core::structs::identity::user::vault::{UserKeyRecord, VaultRecords};
use aruna_core::structs::storage::abe::{AbeError, AbeEvent};
use aruna_core::structs::storage::abe_access::*;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::encryption::{BucketEncryption, BucketKeyError, EncryptionMode};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use snapshot::Snapshot;
use thiserror::Error;
use ulid::Ulid;

#[derive(Clone, Debug, PartialEq)]
pub enum KeyAction {
    Request(KeyScope),
    Open(Option<Vec<u8>>),
    Grants(Option<Vec<u8>>),
    Publish(KeyGrant),
    /// Opens requests for a member's direct read scopes after a role grant by the caller.
    Member(aruna_core::user::id::UserId),
    /// Opens requests of the caller's new credential, sealed to its token key and narrowed by
    /// its path restrictions.
    Token {
        access_key: String,
        public_key: [u8; 32],
        restrictions: Option<Vec<PathRestriction>>,
    },
    /// Raises the bucket epoch: always when instant, else only when a raise is due and the caller
    /// holds the bucket key or the node manages it.
    Epoch {
        instant: bool,
    },
    /// Refuses all but unrestricted key holders, then raises a due epoch, before a re-key.
    Rekey,
    /// Opens enumerated grants for the current writes under a prefix that the caller may read.
    Writes(String),
}
#[derive(Debug, PartialEq)]
pub enum KeyResult {
    Request(KeyRequest),
    Requests(Vec<KeyRequest>, Option<Vec<u8>>),
    Grants(Vec<KeyGrant>, Option<Vec<u8>>),
    Grant(KeyGrant),
    Opened(Vec<Ulid>),
    Epoch(u64),
}
#[derive(Debug, Error, PartialEq)]
pub enum KeyError {
    #[error(transparent)]
    Abe(#[from] AbeError),
    #[error("the bucket or key request was not found")]
    Missing,
    /// A record the request needs is not on this node yet; unlike `Missing`, the bucket exists.
    #[error("a record the key request needs is not on this node yet")]
    Unprepared,
    #[error("access to the encryption record is denied")]
    Denied,
    #[error("encryption storage is unavailable")]
    Storage,
    #[error("a concurrent change conflicted with this key request")]
    Conflict,
    #[error("a re-key of another prefix is unfinished in this bucket")]
    Busy,
    #[error("the bucket key is locked on this node")]
    Locked,
    #[error("the prefix holds at least {0} more readable files than one enumerated grant names")]
    Bound(usize),
    #[error("a file in this folder is still being uploaded or converted; try again shortly")]
    Unfinished,
    #[error(
        "a read policy depends on the session, so ask for this grant while the bucket is unlocked"
    )]
    Session,
}
impl From<IoError> for KeyError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::Conflict,
            _ => Self::Storage,
        }
    }
}
type KeyTurn = Result<Next<KeyResult>, KeyError>;
#[derive(Debug, PartialEq)]
pub struct KeyOperation {
    deletes: Vec<(&'static str, Key)>,
    writes: Vec<(&'static str, Key, Value)>,
    bucket: String,
    auth: AuthContext,
    node: NodeId,
    action: KeyAction,
    now: u64,
    state: State,
    info: Option<BucketInfo>,
    snapshot: Option<Snapshot>,
    recipient_keys: Vec<UserKeyRecord>,
    keys: Option<ReadVaultOperation>,
    request: Option<KeyRequest>,
    queue_full: bool,
    scopes: Vec<KeyScope>,
    /// The epoch of each enumerated scope in `scopes`, and of the one being requested.
    groups: Vec<u64>,
    group_epoch: Option<u64>,
    listed: Vec<(String, Ulid)>,
    pending: Vec<(String, Ulid)>,
    /// The prefix whose current objects are scanned, and its next page cursor.
    heads: Key,
    head_next: Option<Key>,
    opened: Vec<Ulid>,
    reused: bool,
    more: bool,
    fresh: bool,
    notify: bool,
    /// The holders told of this request, and the holder page that follows the one written.
    notified: std::collections::BTreeSet<aruna_core::user::id::UserId>,
    holder_next: Option<Key>,
    /// The role holders still to tell, in bounded chunks before the explicit holder pages.
    role_holders: std::collections::VecDeque<aruna_core::user::id::UserId>,
    pending_holders: Vec<UserId>,
    explicit_started: bool,
    quiet: bool,
    /// A listing that runs in a write transaction to delete the stale rows it finds.
    sweep: bool,
    managed: bool,
    /// The accounts merged into the caller, whose holder rows are read last.
    merged: Vec<UserId>,
    result: Option<KeyResult>,
    ids: IdMint,
}
#[derive(Clone, Copy, Debug, PartialEq)]
enum State {
    Bucket,
    Settings,
    Snapshot,
    Unlock,
    Keys,
    Credential,
    Records,
    Existing,
    Reuse,
    Issue,
    Count,
    Holders,
    HolderUsers,
    HolderWrite,
    Cleanup,
    Write,
    Heads,
    Writes,
    Envelopes,
}
impl Operation for KeyOperation {
    type Output = KeyResult;
    type Error = KeyError;
    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
    /// Listings read one snapshot and write nothing; their stale rows go in a later sweep.
    fn transaction(&self) -> TransactionMode {
        match (&self.action, self.sweep) {
            (KeyAction::Open(_) | KeyAction::Grants(_), false) => TransactionMode::ReadSnapshot,
            _ => TransactionMode::Write,
        }
    }
    fn first(&mut self) -> KeyTurn {
        if self.auth.user_id.is_nil() {
            return self.fail(KeyError::Denied);
        }
        self.state = State::Bucket;
        self.read(S3_BUCKET_KEYSPACE, self.bucket.as_bytes().to_vec())
    }
    fn next(&mut self, result: IoResult) -> KeyTurn {
        match self.state {
            State::Bucket => {
                let [value] = values::<1>(result)?;
                // Only an absent bucket is `Missing`; one that does not decode fails.
                let Some(value) = value else {
                    return self.fail(KeyError::Missing);
                };
                let Ok(info) = BucketInfo::from_bytes(&value) else {
                    return self.fail(AbeError::Context);
                };
                self.info = Some(info);
                self.state = State::Settings;
                self.read(BUCKET_ENCRYPTION_KEYSPACE, self.bucket.as_bytes().to_vec())
            }
            State::Settings => {
                let [value] = values::<1>(result)?;
                self.settings_read(value)
            }
            State::Snapshot => {
                self.snapshot_read(result.values()?)?;
                if matches!(self.action, KeyAction::Open(_)) {
                    return self.records();
                }
                match self.action {
                    KeyAction::Epoch { instant } => return self.raise(instant),
                    KeyAction::Rekey => return self.raise(false),
                    _ => {}
                }
                if self.snapshot.as_ref().is_some_and(|s| s.due) {
                    return self.due_check();
                }
                self.prepare()
            }
            State::Unlock => {
                let Ok(BlobEvent::KeyStatus { generations }) = (result.event()?).into_blob() else {
                    return self.fail(AbeError::Context);
                };
                let key = self.snapshot.as_ref().map(|s| s.parameters.key);
                if generations.iter().any(|g| g.active && Some(g.key) == key) {
                    return self.raise_first();
                }
                self.prepare()
            }
            State::Keys => self.keys_read(result),
            State::Credential => {
                let [value] = values::<1>(result)?;
                self.credential_read(value)
            }
            State::Records => self.records_read(result),
            State::Existing => {
                let [value] = values::<1>(result)?;
                self.existing_read(value)
            }
            State::Reuse => self.reuse_read(result.page()?.0),
            State::Count => self.count_read(result.page()?.0),
            State::Holders => self.holders_read(result.page()?),
            State::HolderUsers => self.holder_users(result.values()?),
            State::HolderWrite => {
                result.done()?;
                self.holders_written()
            }
            State::Issue => self.issue_read(result.event()?),
            State::Cleanup | State::Write => {
                result.done()?;
                self.flush()
            }
            State::Heads => self.heads_read(outside_answer(result)?.page()?),
            State::Writes => self.writes_read(outside_answer(result)?.values()?),
            State::Envelopes => self.envelopes_read(outside_answer(result)?.values()?),
        }
    }
}
impl KeyOperation {
    pub fn new(
        bucket: String,
        auth: AuthContext,
        node: NodeId,
        action: KeyAction,
        now: u64,
    ) -> Self {
        Self {
            deletes: Vec::new(),
            writes: Vec::new(),
            bucket,
            auth,
            node,
            action,
            now,
            state: State::Bucket,
            info: None,
            snapshot: None,
            recipient_keys: Vec::new(),
            keys: None,
            request: None,
            queue_full: false,
            scopes: Vec::new(),
            groups: Vec::new(),
            group_epoch: None,
            listed: Vec::new(),
            pending: Vec::new(),
            heads: Key::from(Vec::new()),
            head_next: None,
            opened: Vec::new(),
            reused: false,
            more: false,
            fresh: false,
            notify: false,
            notified: Default::default(),
            holder_next: None,
            role_holders: Default::default(),
            pending_holders: Vec::new(),
            explicit_started: false,
            quiet: false,
            sweep: false,
            managed: false,
            merged: Vec::new(),
            result: None,
            ids: IdMint::default(),
        }
    }
    /// Counts what the accounts `merged` into the caller made or were granted as the caller's own.
    pub fn merged(mut self, merged: Vec<UserId>) -> Self {
        self.merged = merged;
        self
    }
    /// Sends no holder notifications and walks no reissue pages, for reissue's own runs.
    pub fn quiet(mut self) -> Self {
        self.quiet = true;
        self
    }
    fn fail(&mut self, error: impl Into<KeyError>) -> KeyTurn {
        Err(error.into())
    }
    fn read(&self, space: &'static str, key: Vec<u8>) -> KeyTurn {
        Ok(Next::Call(IoCall::Read(vec![(space, key.into())])))
    }
    fn newest(&self) -> Option<&UserKeyRecord> {
        self.recipient_keys
            .iter()
            .max_by_key(|k| (k.created_at_ms, k.record_id))
    }
    fn settings_read(&mut self, value: Option<Value>) -> KeyTurn {
        // Settings that do not decode or validate fail; only decoded ones without a key need none.
        let Ok(settings) = BucketEncryption::from_row(value.as_deref()) else {
            return self.fail(AbeError::Context);
        };
        let Some(key) = settings.active_key() else {
            return self.fail(KeyError::Missing);
        };
        self.managed = settings.mode == EncryptionMode::NodeManaged;
        if let KeyAction::Publish(grant) = &self.action
            && grant.context.request.parameters.key != key
        {
            return self.fail(AbeError::Stale);
        }
        let Some(info) = &self.info else {
            return self.fail(KeyError::Missing);
        };
        let realm = self.auth.realm_id.as_bytes().to_vec();
        let holder = |user: &UserId| -> (_, Key) {
            let row = [key.bucket_id.to_bytes().to_vec(), user.to_storage_key()];
            (BUCKET_HOLDER_KEYSPACE, row.concat().into())
        };
        self.state = State::Snapshot;
        let bucket_id = key.bucket_id.to_bytes().to_vec();
        // Raises and node issuance read the due row; listing and grant reads never conflict.
        let reads_due = !matches!(
            self.action,
            KeyAction::Open(_) | KeyAction::Grants(_) | KeyAction::Publish(_)
        );
        let due = reads_due.then(|| (ABE_DUE_KEYSPACE, bucket_id.into()));
        Ok(Next::Call(IoCall::Read(
            vec![
                (AUTH_KEYSPACE, realm.clone().into()),
                (AUTH_KEYSPACE, info.group_id.to_bytes().to_vec().into()),
                (REALM_CONFIG_KEYSPACE, realm.into()),
                (ABE_PARAMETERS_KEYSPACE, key.key().into()),
                (ABE_EPOCH_KEYSPACE, key.bucket_id.to_bytes().to_vec().into()),
                (BUCKET_KEY_KEYSPACE, key.key().into()),
                holder(&self.auth.user_id),
                (USER_KEYSPACE, self.recipient().to_bytes().into()),
            ]
            .into_iter()
            .chain(due)
            .chain(self.merged.iter().map(holder))
            .collect(),
        )))
    }
    /// Opens or issues the requests of a request, member or token action under the snapshot epoch.
    fn prepare(&mut self) -> KeyTurn {
        if matches!(self.action, KeyAction::Member(_) | KeyAction::Token { .. }) {
            match self.member_scopes() {
                Ok(scopes) if scopes.is_empty() => {
                    self.result = Some(KeyResult::Opened(Vec::new()));
                    return self.flush();
                }
                Ok(scopes) => self.scopes = scopes,
                Err(error) => return self.fail(error),
            }
        }
        if let KeyAction::Writes(prefix) = &self.action {
            let prefix = prefix.clone();
            return self.list_heads(&prefix);
        }
        if let Some(access_key) = self.token_credential() {
            self.state = State::Credential;
            return self.read(USER_ACCESS_KEYSPACE, access_key.into_bytes());
        }
        self.read_keys()
    }
    /// Reads the recipient's user keys from their vault.
    fn read_keys(&mut self) -> KeyTurn {
        let mut keys = ReadVaultOperation::new(ReadVaultConfig {
            node_id: self.node,
            realm_id: self.auth.realm_id,
            user_id: self.recipient(),
            query: VaultQuery::Keys,
            deadline: std::time::Duration::from_secs(10),
        });
        self.state = State::Keys;
        let next = keys.first();
        self.keys = Some(keys);
        self.keys_next(next)
    }
    fn keys_read(&mut self, result: IoResult) -> KeyTurn {
        let Some(keys) = self.keys.as_mut() else {
            return self.fail(KeyError::Storage);
        };
        let next = keys.next(result);
        self.keys_next(next)
    }
    /// Makes the vault read's calls this run's own, so its local reads join the transaction.
    fn keys_next(&mut self, next: Result<Next<VaultRecords>, ReadVaultError>) -> KeyTurn {
        let records = match next {
            Ok(Next::Call(call)) => return Ok(Next::Call(call)),
            Ok(Next::Done(VaultRecords::Keys(records))) => records,
            _ => return self.fail(KeyError::Storage),
        };
        self.keys = None;
        if records
            .iter()
            .any(|r| r.user_id != self.recipient() || r.validate().is_err())
        {
            return self.fail(AbeError::Context);
        }
        self.recipient_keys = records;
        self.records()
    }
    fn records(&mut self) -> KeyTurn {
        let Some(snapshot) = &self.snapshot else {
            return self.fail(KeyError::Missing);
        };
        let bucket = snapshot.parameters.key.bucket_id.to_bytes().to_vec();
        let own = [bucket.clone(), self.recipient().to_storage_key()].concat();
        let (space, prefix, cursor) = match &self.action {
            KeyAction::Publish(grant) => {
                self.state = State::Records;
                return self.read(ABE_REQUEST_KEYSPACE, grant.context.request.key());
            }
            KeyAction::Open(_) if !snapshot.holder => return self.fail(KeyError::Denied),
            KeyAction::Open(cursor) => (ABE_REQUEST_KEYSPACE, bucket, cursor.clone()),
            KeyAction::Request(_)
            | KeyAction::Member(_)
            | KeyAction::Token { .. }
            | KeyAction::Writes(_) => (ABE_REQUEST_KEYSPACE, own, None),
            KeyAction::Grants(cursor) => (ABE_GRANT_KEYSPACE, own, cursor.clone()),
            KeyAction::Epoch { .. } | KeyAction::Rekey => return self.fail(AbeError::Context),
        };
        self.state = State::Records;
        Ok(Next::Call(IoCall::Page {
            space,
            prefix: prefix.into(),
            after: cursor.map(Key::from),
            limit: MAX_REQUESTS + 1,
        }))
    }
    fn existing_read(&mut self, value: Option<Value>) -> KeyTurn {
        let KeyAction::Publish(submitted) = &self.action else {
            return self.fail(AbeError::Context);
        };
        match value.map(|v| KeyGrant::from_bytes(&v)) {
            Some(Ok(grant)) if grant.context.request == submitted.context.request => {
                if let Err(error) = self.grant_allowed(&grant.context.request) {
                    return self.fail(error);
                }
                self.result = Some(KeyResult::Grant(grant));
                self.flush()
            }
            Some(_) => self.fail(AbeError::Stale),
            None => self.fail(KeyError::Missing),
        }
    }
    fn flush(&mut self) -> KeyTurn {
        // A listing snapshot cannot delete: a write rerun rechecks and drops the stale rows.
        if !self.deletes.is_empty() && self.transaction() == TransactionMode::ReadSnapshot {
            self.deletes.clear();
            let output = self.result.take().ok_or(AbeError::Context)?;
            let calls = vec![self.sweep_call()];
            return Ok(Next::Then { output, calls });
        }
        if !self.deletes.is_empty() {
            self.state = State::Cleanup;
            let deletes = std::mem::take(&mut self.deletes);
            return Ok(Next::Call(IoCall::Delete(deletes)));
        }
        if !self.writes.is_empty() {
            self.state = State::Write;
            let writes = std::mem::take(&mut self.writes);
            return Ok(Next::Call(IoCall::Write(writes)));
        }
        // Older epochs left uncovered get the next bounded batch for the same scope.
        if self.more
            && let Some(KeyResult::Grant(grant)) = &self.result
        {
            self.more = false;
            return self.next_batch(grant.context.request.clone());
        }
        // A member's own new request notifies holders once; reused requests send nothing.
        if matches!(self.action, KeyAction::Request(_))
            && matches!(self.result, Some(KeyResult::Request(_)))
            && !self.reused
            && !self.quiet
            && !std::mem::replace(&mut self.fresh, true)
            && let Some(effects) = self.holders()
        {
            return effects;
        }
        if matches!(
            self.action,
            KeyAction::Member(_) | KeyAction::Token { .. } | KeyAction::Writes(_)
        ) && !matches!(self.result, Some(KeyResult::Opened(_)))
        {
            return self.next_scope();
        }
        let output = self.result.take().ok_or(AbeError::Context)?;
        let drain = notification::schedule_drain_effect();
        let drain = self.notify.then(|| IoCall::Effect(Box::new(drain)));
        let calls: Vec<IoCall> = drain.into_iter().chain(self.walk()).collect();
        if calls.is_empty() {
            return Ok(Next::Done(output));
        }
        Ok(Next::Then { output, calls })
    }
    /// A write run of this listing that deletes the stale rows it still finds.
    fn sweep_call(&self) -> IoCall {
        let (bucket, auth, node) = (self.bucket.clone(), self.auth.clone(), self.node);
        let (action, now, merged) = (self.action.clone(), self.now, self.merged.clone());
        let seed = bucket.clone().into_bytes();
        let build = move || KeyOperation {
            sweep: true,
            ..KeyOperation::new(bucket.clone(), auth.clone(), node, action.clone(), now)
                .merged(merged.clone())
        };
        IoCall::retry_with(build, &seed)
    }
    /// Answers the issuance: a key unlocked after the locked status read cannot issue before the
    /// due raise, so that run retries.
    fn issue_read(&mut self, event: Event) -> KeyTurn {
        match event.into_blob() {
            Ok(BlobEvent::Abe(_)) if self.snapshot.as_ref().is_some_and(|s| s.due) => {
                self.fail(KeyError::Storage)
            }
            Ok(BlobEvent::Abe(event)) => match *event {
                AbeEvent::Grant(grant) => self.publish_grant(grant),
                _ => self.fail(AbeError::Context),
            },
            Ok(BlobEvent::Error(BlobError::BucketKey(BucketKeyError::Locked(_)))) => {
                match self.request.take() {
                    Some(request) => {
                        self.result = Some(KeyResult::Request(request.clone()));
                        self.write_request(request)
                    }
                    None => self.fail(KeyError::Missing),
                }
            }
            Ok(BlobEvent::Error(BlobError::Abe(error))) => self.fail(error),
            _ => self.fail(AbeError::Context),
        }
    }
}

#[cfg(test)]
mod tests;
