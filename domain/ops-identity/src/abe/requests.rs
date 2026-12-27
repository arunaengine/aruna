//! Rechecks request bindings before publishing recipient-sealed keys.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{KeyAction, KeyError, KeyOperation, KeyResult, KeyTurn, State};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::keyspaces::{
    ABE_GRANT_KEYSPACE, ABE_REQUEST_KEYSPACE, BUCKET_HOLDER_KEYSPACE, TOKEN_GRANT_KEYSPACE,
    USER_KEYSPACE,
};
use aruna_core::request_policy::CompiledPolicySet;
use aruna_core::storage_entries::outbox_write_entry;
use aruna_core::structs::execution::notification::{
    NotificationClass, NotificationKind, NotificationRecord, new_outbox_record,
};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::abe::{AbeEffect, AbeError};
use aruna_core::structs::storage::abe_access::{
    GrantContext, KeyGrant, KeyIssuer, KeyRequest, KeyScope, MAX_EPOCHS, MAX_REQUESTS,
    token_recipient,
};
use aruna_core::structs::storage::blob::UserAccess;
use aruna_core::structs::storage::encryption::{BucketHolder, HolderOrigin};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime};

/// Bucket holders read per page before the pending request is announced to them.
pub(super) const HOLDER_PAGE: usize = 256;

impl KeyOperation {
    /// Checks the bucket-wide request bindings that do not depend on the recipient.
    fn current_bucket(&self, request: &KeyRequest) -> Result<(), KeyError> {
        let snapshot = self.snapshot.as_ref().ok_or(KeyError::Missing)?;
        // An enumerated grant keeps the epoch of its writes; others end at the current one.
        let epoch = match request.scope {
            KeyScope::Writes(_) => request.epochs.iter().all(|e| *e <= snapshot.epoch),
            _ => request.epochs.iter().max() == Some(&snapshot.epoch),
        };
        if request.expired(self.now)
            || request.parameters != snapshot.parameters
            || !epoch
            || request.revisions != snapshot.revisions
            || request.bucket != self.bucket
        {
            return Err(AbeError::Stale.into());
        }
        Ok(())
    }
    fn current_request(&self, request: &KeyRequest) -> Result<(), KeyError> {
        self.current_bucket(request)?;
        if request.recipient_user != self.recipient()
            || request.requesting_user != request.recipient_user
            || !self.recipient_current(request)
        {
            return Err(AbeError::Stale.into());
        }
        self.scope_allowed(&request.scope)
    }
    pub(super) fn grant_allowed(&self, request: &KeyRequest) -> Result<(), KeyError> {
        let snapshot = self.snapshot.as_ref().ok_or(KeyError::Missing)?;
        if request.parameters != snapshot.parameters
            || request.bucket != self.bucket
            || !self.recipient_current(request)
        {
            return Err(AbeError::Stale.into());
        }
        self.scope_allowed(&request.scope)
    }
    /// Whether a failed check deletes the row; a refusal that may depend on the session keeps it.
    fn durable(&self, error: &KeyError) -> bool {
        let session = self.snapshot.as_ref().is_some_and(|s| {
            (s.checks.iter())
                .any(|p| CompiledPolicySet::compile(p).map_or(true, |c| c.needs_session))
        });
        match error {
            KeyError::Session => false,
            KeyError::Denied => !session,
            _ => true,
        }
    }
    /// Whether `request` names the current recipient key: the newest user key, or a token key.
    fn recipient_current(&self, request: &KeyRequest) -> bool {
        let key = match (&self.action, &request.credential_id) {
            (_, None) => self
                .newest()
                .map(|k| (k.record_id, k.public_key, k.fingerprint)),
            (KeyAction::Token { access_key, .. }, Some(id)) if id != access_key => return false,
            (
                KeyAction::Token {
                    access_key,
                    public_key,
                    ..
                },
                _,
            ) => token_recipient(access_key, *public_key),
            // A stored token request keeps its key; revoking the credential deletes it.
            (_, Some(_)) => return request.recipient_public.is_some(),
        };
        request.recipient_record == key.map(|k| k.0)
            && request.recipient_public == key.map(|k| k.1)
            && request.recipient_fingerprint == key.map(|k| k.2)
    }
    /// The credential of a token action or of a published token request.
    pub(super) fn token_credential(&self) -> Option<String> {
        match &self.action {
            KeyAction::Token { access_key, .. } => Some(access_key.clone()),
            KeyAction::Publish(grant) => grant.context.request.credential_id.clone(),
            _ => None,
        }
    }
    /// Continues only while the token's credential is live, the recipient's, in the bucket's
    /// group and issued by this node; reading it here makes a revocation conflict.
    pub(super) fn credential_read(&mut self, value: Option<Value>) -> KeyTurn {
        let now = SystemTime::UNIX_EPOCH + Duration::from_millis(self.now);
        let live = value
            .and_then(|v| UserAccess::from_bytes(&v).ok())
            .is_some_and(|access| {
                !access.is_expired(now)
                    && !access.is_revoked()
                    && access.user_identity == self.recipient()
                    && self.info.as_ref().map(|i| i.group_id) == Some(access.group_id)
                    && access.issued_by == *self.node.as_bytes()
            });
        if !live {
            return self.fail(AbeError::Stale);
        }
        // A token is its own recipient key, so the vault is not read.
        self.records()
    }
    /// The access key whose requests this action handles; user requests have none.
    fn credential(&self) -> Option<&str> {
        match &self.action {
            KeyAction::Token { access_key, .. } => Some(access_key),
            _ => None,
        }
    }
    pub(super) fn records_read(&mut self, result: IoResult) -> KeyTurn {
        let action = self.action.clone();
        match (action, result) {
            (KeyAction::Publish(submitted), IoResult::Values(read)) => {
                let value = read.into_iter().next().flatten();
                if !self.snapshot.as_ref().is_some_and(|s| s.holder)
                    || self.auth.path_restrictions.is_some()
                    || submitted.context.issuer != KeyIssuer::User(self.auth.user_id)
                {
                    return self.fail(KeyError::Denied);
                }
                let Some(value) = value else {
                    self.state = State::Existing;
                    return self.read(ABE_GRANT_KEYSPACE, submitted.context.request.key());
                };
                match KeyRequest::from_bytes(&value) {
                    Ok(request) if request == submitted.context.request => {
                        self.publish_grant(submitted)
                    }
                    Ok(_) => self.fail(AbeError::Stale),
                    Err(error) => self.fail(error),
                }
            }
            (KeyAction::Request(scope), IoResult::Page { rows: values, .. }) => {
                self.request_read(scope, values)
            }
            (
                KeyAction::Member(_) | KeyAction::Token { .. } | KeyAction::Writes(_),
                IoResult::Page { rows: values, .. },
            ) => match self.scopes.pop() {
                Some(scope) => {
                    self.group_epoch = self.groups.pop();
                    self.request_read(scope, values)
                }
                None => self.fail(AbeError::Context),
            },
            (KeyAction::Open(_), IoResult::Page { rows: values, .. }) => {
                let next = page_end(&values);
                let mut requests = Vec::new();
                for (key, value) in values.into_iter().take(MAX_REQUESTS) {
                    match KeyRequest::from_bytes(&value) {
                        // Stale requests would fail publication, so they are removed here.
                        Ok(r) if self.current_bucket(&r).is_err() => {
                            self.deletes.push((ABE_REQUEST_KEYSPACE, key))
                        }
                        Ok(r) if r.recipient_public.is_some() => requests.push(r),
                        Ok(_) => {}
                        Err(error) => return self.fail(error),
                    }
                }
                self.result = Some(KeyResult::Requests(requests, next));
                self.flush()
            }
            (KeyAction::Grants(_), IoResult::Page { rows: values, .. }) => {
                let next = page_end(&values);
                let mut grants = Vec::new();
                for (key, value) in values.into_iter().take(MAX_REQUESTS) {
                    let grant = match KeyGrant::from_bytes(&value) {
                        Ok(g) if g.context.request.recipient_user == self.auth.user_id => g,
                        Ok(_) => return self.fail(KeyError::Denied),
                        Err(error) => return self.fail(error),
                    };
                    // Token grants are the credential's, listed with the bucket's tokens.
                    if grant.context.request.credential_id.is_some() {
                        continue;
                    }
                    match self.grant_allowed(&grant.context.request) {
                        Ok(()) => grants.push(grant),
                        Err(error) if self.durable(&error) => {
                            self.deletes.push((ABE_GRANT_KEYSPACE, key))
                        }
                        Err(_) => {}
                    }
                }
                self.result = Some(KeyResult::Grants(grants, next));
                self.flush()
            }
            _ => self.fail(AbeError::Context),
        }
    }
    pub(super) fn request_read(&mut self, scope: KeyScope, values: Vec<(Key, Value)>) -> KeyTurn {
        if let Err(error) = self.scope_allowed(&scope) {
            return self.fail(error);
        }
        let overflow = values.len() > MAX_REQUESTS;
        // A token's restrictions narrow its scopes instead.
        let restrictions = match self.action {
            KeyAction::Member(_) | KeyAction::Token { .. } => None,
            _ => self.auth.path_restrictions.clone(),
        };
        let mut open = Vec::new();
        let mut withheld = 0;
        for (key, value) in values {
            let request = match KeyRequest::from_bytes(&value) {
                Ok(r) => r,
                Err(error) => return self.fail(error),
            };
            if request.credential_id.as_deref() != self.credential() {
                continue;
            }
            // Other restrictions are judged only under their own rules, so they stay. A raise finds
            // each scope of a user by its open request, so those of other scopes wait for their turn.
            let waits = self.quiet
                && matches!(self.action, KeyAction::Request(_))
                && request.scope != scope;
            if request.restrictions != restrictions || waits {
                open.push(request);
                continue;
            }
            match self.current_request(&request) {
                Ok(()) => open.push(request),
                Err(error) if self.durable(&error) => {
                    self.deletes.push((ABE_REQUEST_KEYSPACE, key))
                }
                Err(_) => withheld += 1,
            }
        }
        let same = open
            .iter()
            .position(|r| r.scope == scope && r.restrictions == restrictions);
        self.queue_full = overflow || open.len() + withheld >= MAX_REQUESTS;
        self.reused = same.is_some();
        let request = match (same, self.snapshot.as_ref()) {
            (Some(index), _) => open.swap_remove(index),
            (None, None) => return self.fail(KeyError::Missing),
            (None, Some(s)) => {
                let key = match &self.action {
                    KeyAction::Token {
                        access_key,
                        public_key,
                        ..
                    } => match token_recipient(access_key, *public_key) {
                        Some(key) => Some(key),
                        None => return self.fail(AbeError::Context),
                    },
                    _ => self
                        .newest()
                        .map(|k| (k.record_id, k.public_key, k.fingerprint)),
                };
                KeyRequest {
                    request_id: self.ids.mint(self.now),
                    requesting_user: self.recipient(),
                    recipient_user: self.recipient(),
                    recipient_record: key.map(|k| k.0),
                    recipient_public: key.map(|k| k.1),
                    recipient_fingerprint: key.map(|k| k.2),
                    bucket: self.bucket.clone(),
                    parameters: s.parameters.clone(),
                    scope,
                    epochs: vec![self.group_epoch.unwrap_or(s.epoch)],
                    credential_id: self.credential().map(str::to_string),
                    restrictions,
                    revisions: s.revisions.clone(),
                    created_at_ms: self.now,
                }
            }
        };
        if same.is_none() {
            let prefix = request.prefix();
            self.request = Some(request);
            self.state = State::Reuse;
            return Ok(Next::Call(IoCall::Page {
                space: ABE_GRANT_KEYSPACE,
                prefix: prefix.into(),
                after: None,
                limit: MAX_REQUESTS + 1,
            }));
        }
        self.issue(request)
    }
    pub(super) fn reuse_read(&mut self, values: Vec<(Key, Value)>) -> KeyTurn {
        let (Some(mut request), Some(snapshot)) = (self.request.take(), self.snapshot.as_ref())
        else {
            return self.fail(KeyError::Missing);
        };
        // A continuation stops at the grant limit and keeps the batches it already wrote.
        if self.result.is_some() && values.len() >= MAX_REQUESTS {
            return self.flush();
        }
        let current = snapshot.epoch;
        let mut covered = BTreeSet::new();
        let mut parts = Vec::new();
        let mut held_grant = None;
        let mut identical = None;
        for (key, value) in values.into_iter().take(MAX_REQUESTS) {
            let grant = match KeyGrant::from_bytes(&value) {
                Ok(g) => g,
                Err(error) => return self.fail(error),
            };
            let held = &grant.context.request;
            // Other restrictions are judged only under their own rules, so they stay.
            if held.credential_id != request.credential_id
                || held.restrictions != request.restrictions
            {
                continue;
            }
            if let Err(error) = self.grant_allowed(held) {
                // A holder's restrictions cannot judge the recipient's other grants.
                if !matches!(self.action, KeyAction::Publish(_)) && self.durable(&error) {
                    self.deletes.push((ABE_GRANT_KEYSPACE, key));
                }
                continue;
            }
            if held.same_context(&request) {
                if held.epochs == request.epochs {
                    identical = Some(grant.clone());
                }
                covered.extend(held.epochs.iter().copied());
                parts.push(held.epochs.iter().copied().collect::<BTreeSet<u64>>());
                if held.epochs.contains(&current) {
                    held_grant = Some(grant);
                }
            }
        }
        // An enumerated grant is never widened by epochs or merged with others: only reused.
        if matches!(request.scope, KeyScope::Writes(_)) {
            if let Some(grant) = identical {
                self.result.get_or_insert(KeyResult::Grant(grant));
                return self.flush();
            }
            if self.queue_full && self.result.is_none() {
                return self.fail(AbeError::Limit);
            }
            return self.issue(request);
        }
        // Every epoch may hold data in scope: ask for the newest uncovered ones and the current one.
        let mut epochs: Vec<u64> = (1..=current)
            .rev()
            .filter(|e| !covered.contains(e))
            .take(MAX_EPOCHS + 1)
            .collect();
        let missing = !epochs.is_empty();
        if epochs.first() != Some(&current) {
            epochs.insert(0, current);
        }
        self.more = epochs.len() > MAX_EPOCHS;
        epochs.truncate(MAX_EPOCHS);
        // Whole same-context grants join while the key stays bounded; publication deletes them.
        let mut merged: BTreeSet<u64> = epochs.into_iter().collect();
        let mut joined = 0;
        parts.sort_by_key(|part| !part.contains(&current));
        for part in parts {
            let union: BTreeSet<u64> = merged.union(&part).copied().collect();
            if union.len() <= MAX_EPOCHS {
                merged = union;
                joined += 1;
            }
        }
        if let (false, true, Some(grant)) = (missing, joined < 2, held_grant) {
            self.result.get_or_insert(KeyResult::Grant(grant));
            return self.flush();
        }
        request.epochs = merged.into_iter().collect();
        // A full open-request queue refuses only a first batch without a reusable grant.
        if self.queue_full && self.result.is_none() {
            return self.fail(AbeError::Limit);
        }
        // After a holder's grant the next batch waits as one open request for a holder.
        if matches!(self.action, KeyAction::Publish(_)) {
            self.more = false;
            return self.write_request(request);
        }
        self.issue(request)
    }
    fn issue(&mut self, request: KeyRequest) -> KeyTurn {
        if let Err(error) = request.to_bytes() {
            return self.fail(error);
        }
        if request.recipient_public.is_none() {
            self.result = Some(KeyResult::Request(request.clone()));
            return self.write_request(request);
        }
        self.request = Some(request.clone());
        self.state = State::Issue;
        let issuer = KeyIssuer::Node(self.node);
        let context = GrantContext { request, issuer };
        let issue = Effect::blob(BlobEffect::Abe(Box::new(AbeEffect::Issue(context))));
        Ok(Next::Call(IoCall::Effect(Box::new(issue))))
    }
    pub(super) fn publish_grant(&mut self, grant: KeyGrant) -> KeyTurn {
        if let Err(error) = self.current_request(&grant.context.request) {
            return self.fail(error);
        }
        let prefix = grant.context.request.prefix();
        self.result = Some(KeyResult::Grant(grant));
        self.state = State::Count;
        Ok(Next::Call(IoCall::Page {
            space: ABE_GRANT_KEYSPACE,
            prefix: prefix.into(),
            after: None,
            limit: MAX_REQUESTS + 1,
        }))
    }
    /// Writes the grant only while the recipient stores fewer than `MAX_REQUESTS` grants.
    pub(super) fn count_read(&mut self, values: Vec<(Key, Value)>) -> KeyTurn {
        let Some(KeyResult::Grant(grant)) = self.result.take() else {
            return self.fail(AbeError::Context);
        };
        // Same-context grants whose epochs the new key covers are merged into it: deleted here.
        let request = &grant.context.request;
        let deletes = self.deletes.len();
        for (key, value) in &values {
            let Ok(held) = KeyGrant::from_bytes(value).map(|g| g.context.request) else {
                continue;
            };
            if held.same_context(request) && held.epochs.iter().all(|e| request.epochs.contains(e))
            {
                self.deletes.push((ABE_GRANT_KEYSPACE, key.clone()));
                if let Some(row) = held.token_key() {
                    self.deletes.push((TOKEN_GRANT_KEYSPACE, row.into()));
                }
            }
        }
        // Other stored grants are only counted: this request's restrictions cannot judge them.
        let gone = |key: &Key| {
            let mut deletes = self.deletes.iter();
            deletes.any(|(space, row)| *space == ABE_GRANT_KEYSPACE && row == key)
        };
        if values.iter().filter(|(key, _)| !gone(key)).count() >= MAX_REQUESTS {
            if !self.quiet || self.queue_full {
                return self.fail(AbeError::Limit);
            }
            // The next raise finds the recipient again by an open request of this epoch.
            let request = grant.context.request;
            self.deletes.truncate(deletes);
            self.more = false;
            self.result = Some(KeyResult::Request(request.clone()));
            return self.write_request(request);
        }
        let key: Key = grant.context.request.key().into();
        let bytes = match grant.to_bytes() {
            Ok(v) => v,
            Err(error) => return self.fail(error),
        };
        self.deletes.push((ABE_REQUEST_KEYSPACE, key.clone()));
        self.writes.push((ABE_GRANT_KEYSPACE, key, bytes.into()));
        self.index_token(&grant.context.request);
        // Any batch, even of a reused open request, may leave older epochs: rescan the coverage.
        // An enumerated grant has its one epoch only.
        self.more = !matches!(grant.context.request.scope, KeyScope::Writes(_));
        self.result = Some(KeyResult::Grant(grant));
        self.flush()
    }
    /// Scans the recipient's grants again for the next batch of `request`'s scope.
    pub(super) fn next_batch(&mut self, mut request: KeyRequest) -> KeyTurn {
        request.request_id = self.ids.mint(self.now);
        request.created_at_ms = self.now;
        let prefix = request.prefix();
        self.request = Some(request);
        self.state = State::Reuse;
        Ok(Next::Call(IoCall::Page {
            space: ABE_GRANT_KEYSPACE,
            prefix: prefix.into(),
            after: None,
            limit: MAX_REQUESTS + 1,
        }))
    }
    pub(super) fn write_request(&mut self, request: KeyRequest) -> KeyTurn {
        let bytes = match request.to_bytes() {
            Ok(v) => v,
            Err(error) => return self.fail(error),
        };
        self.writes
            .push((ABE_REQUEST_KEYSPACE, request.key().into(), bytes.into()));
        self.index_token(&request);
        self.flush()
    }
    /// Lists a token's request or grant under its credential, so revocation finds it.
    fn index_token(&mut self, request: &KeyRequest) {
        if let Some(key) = request.token_key() {
            let row = (TOKEN_GRANT_KEYSPACE, key.into(), Vec::new().into());
            self.writes.push(row);
        }
    }
}

impl KeyOperation {
    /// Records the finished scope, then starts the next or notifies holders of new requests.
    pub(super) fn next_scope(&mut self) -> KeyTurn {
        if let Some(KeyResult::Request(request)) = self.result.take() {
            self.opened.push(request.request_id);
            self.fresh |= !self.reused;
        }
        if !self.scopes.is_empty() {
            return self.records();
        }
        let opened = std::mem::take(&mut self.opened);
        self.result = Some(KeyResult::Opened(opened));
        if self.fresh
            && !self.quiet
            && let Some(effects) = self.holders()
        {
            return effects;
        }
        self.flush()
    }
    /// Reads the bucket holders, including a caller who holds the bucket key.
    pub(super) fn holders(&mut self) -> Option<KeyTurn> {
        let snapshot = self.snapshot.as_ref()?;
        self.role_holders = snapshot.holders.iter().copied().collect();
        self.explicit_started = false;
        Some(self.role_batch())
    }
    /// Tells the role holders in chunks of `HOLDER_PAGE`, then reads the explicit holders.
    fn role_batch(&mut self) -> KeyTurn {
        while !self.role_holders.is_empty() {
            let take = self.role_holders.len().min(HOLDER_PAGE);
            let chunk: Vec<UserId> = self.role_holders.drain(..take).collect();
            if let Some(turn) = self.read_holders(chunk) {
                return turn;
            }
        }
        self.explicit_started = true;
        match self.holder_page(None) {
            Some(turn) => turn,
            None => self.flush(),
        }
    }
    /// One page of bucket holders after the holder key `after`.
    fn holder_page(&mut self, after: Option<Key>) -> Option<KeyTurn> {
        let snapshot = self.snapshot.as_ref()?;
        let prefix = snapshot.parameters.key.bucket_id.to_bytes().to_vec();
        self.state = State::Holders;
        Some(Ok(Next::Call(IoCall::Page {
            space: BUCKET_HOLDER_KEYSPACE,
            prefix: prefix.into(),
            after,
            limit: HOLDER_PAGE,
        })))
    }
    /// Tells the explicit holders of one page that the member waits for keys; each page's
    /// notices are written before the next page is read, and the told set keeps users apart.
    pub(super) fn holders_read(&mut self, page: (Vec<(Key, Value)>, Option<Key>)) -> KeyTurn {
        let (values, next) = page;
        self.explicit_started = true;
        let mut holders = Vec::new();
        for (_, value) in values {
            match BucketHolder::from_bytes(&value) {
                Ok(holder) if holder.origin == HolderOrigin::Explicit => {
                    holders.push(holder.user_id);
                }
                Ok(_) => {}
                Err(_) => return self.fail(AbeError::Context),
            }
        }
        self.holder_next = next;
        self.read_holders(holders)
            .unwrap_or_else(|| self.holders_written())
    }
    /// Reads local holder user rows so merged accounts notify their primary account.
    fn read_holders(&mut self, mut holders: Vec<UserId>) -> Option<KeyTurn> {
        holders.retain(|u| u.realm_id == self.auth.realm_id);
        if holders.is_empty() {
            return None;
        }
        let reads = holders
            .iter()
            .map(|u| (USER_KEYSPACE, u.to_bytes().into()))
            .collect();
        self.pending_holders = holders;
        self.state = State::HolderUsers;
        Some(Ok(Next::Call(IoCall::Read(reads))))
    }
    pub(super) fn holder_users(&mut self, values: Vec<Option<Value>>) -> KeyTurn {
        let holders = std::mem::take(&mut self.pending_holders)
            .into_iter()
            .zip(values)
            .map(|(u, v)| {
                v.and_then(|b| User::from_bytes(&b).ok()?.merged_into())
                    .unwrap_or(u)
            })
            .collect();
        let notices = self.notices(holders)?;
        if notices.is_empty() {
            return self.holders_written();
        }
        self.notify = true;
        self.state = State::HolderWrite;
        Ok(Next::Call(IoCall::Write(notices)))
    }
    /// The next role holder chunk or holder page, or the remaining writes once all were told.
    pub(super) fn holders_written(&mut self) -> KeyTurn {
        if !self.explicit_started {
            return self.role_batch();
        }
        match (self.holder_next.take()).and_then(|after| self.holder_page(Some(after))) {
            Some(turn) => turn,
            None => self.flush(),
        }
    }
    /// The outbox rows telling `holders` the member waits: each user once, never the member or
    /// a user of another realm, who has no inbox here and sees requests on the bucket page.
    fn notices(
        &mut self,
        holders: Vec<UserId>,
    ) -> Result<Vec<(&'static str, Key, Value)>, KeyError> {
        let member = self.recipient();
        let info = self.info.as_ref().ok_or(KeyError::Missing)?;
        let kind = NotificationKind::BucketKeyPending {
            bucket: self.bucket.clone(),
            node_id: self.node,
            group_id: info.group_id,
            member_user_id: member,
        };
        let mut rows = Vec::new();
        for holder in holders {
            if holder == member
                || holder.realm_id != self.auth.realm_id
                || !self.notified.insert(holder)
            {
                continue;
            }
            let class = NotificationClass::Direct;
            let id = self.ids.mint(self.now);
            let record = NotificationRecord::new(id, holder, class, kind.clone(), self.now);
            let outbox_id = self.ids.mint(self.now);
            let entry = outbox_write_entry(&new_outbox_record(outbox_id, record));
            rows.push(entry.map_err(|_| KeyError::Storage)?);
        }
        Ok(rows)
    }
}

fn page_end(values: &[(Key, Value)]) -> Option<Vec<u8>> {
    (values.len() > MAX_REQUESTS).then(|| values[MAX_REQUESTS - 1].0.to_vec())
}
