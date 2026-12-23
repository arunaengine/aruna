//! Waits on bucket keys of another node over the job-control transport, and the wakes back.
//! Registration and wake grant no read: the staging read still passes the key node's admission.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::errors::AuthorizationError;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::jobs::{JobRequest, JobResponse, WaitTarget};
use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::key_wait::KeyWait;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{
    BucketInfo, HashIndex, VersionKey, object_permission_path,
};
use aruna_core::structs::storage::encryption::BucketKeyRef;
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use tracing::warn;
use ulid::Ulid;

use crate::jobs::key_locks::{
    AliasPage, AliasPageOperation, FindAliasOperation, KeyCheckError, MAX_AWAITED,
    VersionWaitOperation,
};
use crate::jobs::records::pages::ServingNode;
use crate::jobs::route::{JobRouteError, JobRouteOperation, JobRouteOutcome};
use crate::jobs::store::mutation_error::JobMutationError;
use crate::jobs::store::remote_wait::{
    OwedPage, OwedWake, OwedWakesOperation, QueueWakesOperation, WaitRowOperation,
};
use crate::jobs::store::row_calls::{read_job_record, read_key_waits, satisfy_key_wait};
use aruna_ops_data::blob::unlocked::KeyUnlockedOperation;
use aruna_ops_identity::auth::check_permissions::{
    CheckPermissionsConfig, CheckPermissionsOperation,
};

fn stored(error: JobMutationError) -> KeyCheckError {
    KeyCheckError(error.to_string())
}

/// Asks whether `auth` may READ one object here, within its path restrictions.
fn read_check(
    auth: &AuthContext,
    (node_id, group_id): (NodeId, Ulid),
    bucket: &str,
    key: &str,
) -> IoCall {
    let path = object_permission_path(auth.realm_id, group_id, node_id, bucket, key);
    IoCall::child(CheckPermissionsOperation::new(CheckPermissionsConfig {
        auth_context: auth.clone(),
        path,
        required_permission: Permission::READ,
    }))
}

/// A check that could not be answered grants nothing.
fn read_allowed(result: IoResult) -> Result<bool, IoError> {
    Ok(result.child::<bool, AuthorizationError>()?.unwrap_or(false))
}

fn answered_wait(result: IoResult) -> Result<Option<KeyWait>, KeyCheckError> {
    result.child::<Option<KeyWait>, KeyCheckError>()?
}

#[derive(Debug, PartialEq)]
enum TargetStep {
    Bucket,
    ObjectCheck(Ulid),
    Alias,
    AliasCheck(Box<HashIndex>),
    Wait,
    Page,
    PageCheck(Box<HashIndex>),
    PageWait,
}

/// Locked keys of one target the caller may READ here. An exact version is judged alone, so
/// another readable alias cannot hide it; a bare content waits only while none is readable.
#[derive(Debug, PartialEq)]
pub struct TargetLocksOperation {
    node_id: NodeId,
    auth: AuthContext,
    target: WaitTarget,
    step: TargetStep,
    /// Aliases of the current page still to judge, the next one last.
    aliases: Vec<HashIndex>,
    next_page: Option<Key>,
    locked: Vec<KeyWait>,
}

type TargetNext = Result<Next<Vec<KeyWait>>, KeyCheckError>;

impl TargetLocksOperation {
    pub fn new(node_id: NodeId, auth: &AuthContext, target: WaitTarget) -> Self {
        let step = match &target {
            WaitTarget::Object { .. } => TargetStep::Bucket,
            WaitTarget::Captured { .. } => TargetStep::Alias,
            WaitTarget::Content { .. } => TargetStep::Page,
        };
        Self {
            node_id,
            auth: auth.clone(),
            target,
            step,
            aliases: Vec::new(),
            next_page: None,
            locked: Vec::new(),
        }
    }

    fn alias_check(&self, alias: &HashIndex) -> IoCall {
        let place = (self.node_id, alias.group_id);
        read_check(&self.auth, place, &alias.bucket, &alias.key)
    }

    fn page_call(&self, blake3: [u8; 32], after: Option<Key>) -> IoCall {
        IoCall::child(AliasPageOperation::new(blake3, self.node_id, after))
    }

    /// The next alias of this realm, the next page, or the end of the content.
    fn next_alias(&mut self) -> TargetNext {
        while let Some(alias) = self.aliases.pop() {
            if alias.realm_id == self.auth.realm_id {
                let check = self.alias_check(&alias);
                self.step = TargetStep::PageCheck(Box::new(alias));
                return Ok(Next::Call(check));
            }
        }
        let WaitTarget::Content { blake3 } = self.target else {
            return Ok(Next::Done(std::mem::take(&mut self.locked)));
        };
        match self.next_page.take() {
            Some(after) => {
                self.step = TargetStep::Page;
                Ok(Next::Call(self.page_call(blake3, Some(after))))
            }
            None => Ok(Next::Done(std::mem::take(&mut self.locked))),
        }
    }

    fn bucket_read(&mut self, result: IoResult) -> TargetNext {
        let Some(info) = result.value()? else {
            return Ok(Next::Done(Vec::new()));
        };
        let group_id = BucketInfo::from_bytes(&info)
            .map_err(|error| KeyCheckError(error.to_string()))?
            .group_id;
        let WaitTarget::Object { bucket, key, .. } = &self.target else {
            return Err(KeyCheckError("target is no object".to_string()));
        };
        let check = read_check(&self.auth, (self.node_id, group_id), bucket, key);
        self.step = TargetStep::ObjectCheck(group_id);
        Ok(Next::Call(check))
    }

    fn object_wait(&mut self, group_id: Ulid) -> TargetNext {
        let WaitTarget::Object {
            bucket,
            key,
            version_id,
        } = &self.target
        else {
            return Err(KeyCheckError("target is no object".to_string()));
        };
        let version = VersionKey::new(bucket, key, *version_id);
        self.step = TargetStep::Wait;
        let wait = VersionWaitOperation::new((self.node_id, group_id), version);
        Ok(Next::Call(IoCall::child(wait)))
    }
}

impl Operation for TargetLocksOperation {
    type Output = Vec<KeyWait>;
    type Error = KeyCheckError;

    fn first(&mut self) -> TargetNext {
        Ok(Next::Call(match &self.target {
            WaitTarget::Object { bucket, .. } => {
                read_row(S3_BUCKET_KEYSPACE, bucket.as_bytes().to_vec())
            }
            WaitTarget::Captured { blake3, version_id } => {
                IoCall::child(FindAliasOperation::new(*blake3, *version_id, self.node_id))
            }
            WaitTarget::Content { blake3 } => self.page_call(*blake3, None),
        }))
    }

    fn next(&mut self, result: IoResult) -> TargetNext {
        match std::mem::replace(&mut self.step, TargetStep::Wait) {
            TargetStep::Bucket => self.bucket_read(result),
            TargetStep::ObjectCheck(group_id) => match read_allowed(result)? {
                true => self.object_wait(group_id),
                false => Ok(Next::Done(Vec::new())),
            },
            TargetStep::Alias => {
                let alias = result.child::<Option<HashIndex>, KeyCheckError>()??;
                let realm_id = self.auth.realm_id;
                let Some(alias) = alias.filter(|alias| alias.realm_id == realm_id) else {
                    return Ok(Next::Done(Vec::new()));
                };
                let check = self.alias_check(&alias);
                self.step = TargetStep::AliasCheck(Box::new(alias));
                Ok(Next::Call(check))
            }
            TargetStep::AliasCheck(alias) => {
                if !read_allowed(result)? {
                    return Ok(Next::Done(Vec::new()));
                }
                let wait = VersionWaitOperation::of_alias(&alias);
                Ok(Next::Call(IoCall::child(wait)))
            }
            TargetStep::Wait => Ok(Next::Done(answered_wait(result)?.into_iter().collect())),
            TargetStep::Page => {
                let (mut aliases, next) = result.child::<AliasPage, KeyCheckError>()??;
                aliases.reverse();
                self.aliases = aliases;
                self.next_page = next;
                self.next_alias()
            }
            TargetStep::PageCheck(alias) => {
                if !read_allowed(result)? {
                    return self.next_alias();
                }
                self.step = TargetStep::PageWait;
                let wait = VersionWaitOperation::of_alias(&alias);
                Ok(Next::Call(IoCall::child(wait)))
            }
            TargetStep::PageWait => match answered_wait(result)? {
                Some(wait) => {
                    self.locked.push(wait);
                    self.next_alias()
                }
                None => Ok(Next::Done(Vec::new())),
            },
        }
    }
}

#[derive(Debug, PartialEq)]
enum RegisterStep {
    Targets,
    Rows,
    Unlocked(KeyWait),
}

/// Key node: registers `job_id` of `peer` on the locked keys of `targets`, then answers only
/// the keys still locked. A key unlocked in between is either seen here or wakes the job later.
#[derive(Debug, PartialEq)]
pub struct RegisterWaitsOperation {
    node_id: NodeId,
    peer: NodeId,
    auth: AuthContext,
    job_id: JobId,
    /// Targets still to judge, the next one last.
    targets: Vec<WaitTarget>,
    /// Keys found so far; while registering and checking, those still to handle.
    waits: Vec<KeyWait>,
    registered: usize,
    locked: Vec<KeyWait>,
    step: RegisterStep,
}

type RegisterNext = Result<Next<Vec<KeyWait>>, KeyCheckError>;

impl RegisterWaitsOperation {
    pub fn new(
        (node_id, peer): (NodeId, NodeId),
        auth: &AuthContext,
        job_id: JobId,
        targets: &[WaitTarget],
    ) -> Self {
        let mut targets = targets.to_vec();
        targets.reverse();
        Self {
            node_id,
            peer,
            auth: auth.clone(),
            job_id,
            targets,
            waits: Vec::new(),
            registered: 0,
            locked: Vec::new(),
            step: RegisterStep::Targets,
        }
    }

    fn next_target(&mut self) -> RegisterNext {
        match self.targets.pop() {
            Some(target) => {
                let locks = TargetLocksOperation::new(self.node_id, &self.auth, target);
                Ok(Next::Call(IoCall::child(locks)))
            }
            None => self.next_row(),
        }
    }

    fn next_row(&mut self) -> RegisterNext {
        let Some(wait) = self.waits.get(self.registered) else {
            self.waits.reverse();
            return self.next_check();
        };
        self.step = RegisterStep::Rows;
        self.registered += 1;
        let row = WaitRowOperation::register(wait.key, self.peer, self.job_id, &self.auth);
        Ok(Next::Call(IoCall::child(row)))
    }

    fn next_check(&mut self) -> RegisterNext {
        let Some(wait) = self.waits.pop() else {
            return Ok(Next::Done(std::mem::take(&mut self.locked)));
        };
        let check = KeyUnlockedOperation::new(wait.key);
        self.step = RegisterStep::Unlocked(wait);
        Ok(Next::Call(IoCall::child(check)))
    }
}

impl Operation for RegisterWaitsOperation {
    type Output = Vec<KeyWait>;
    type Error = KeyCheckError;

    /// A wait is stored before its key is checked, so no unlock in between is missed.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> RegisterNext {
        if self.targets.len() > MAX_AWAITED {
            return Err(KeyCheckError(format!(
                "at most {MAX_AWAITED} targets per key wait"
            )));
        }
        self.next_target()
    }

    fn next(&mut self, result: IoResult) -> RegisterNext {
        match std::mem::replace(&mut self.step, RegisterStep::Targets) {
            RegisterStep::Targets => {
                for wait in result.child::<Vec<KeyWait>, KeyCheckError>()?? {
                    if !self.waits.contains(&wait) {
                        self.waits.push(wait);
                    }
                }
                self.next_target()
            }
            RegisterStep::Rows => {
                result.child::<(), JobMutationError>()?.map_err(stored)?;
                self.next_row()
            }
            RegisterStep::Unlocked(wait) => {
                if !result.child::<bool, IoError>()?.unwrap_or(false) {
                    self.locked.push(wait);
                }
                self.next_check()
            }
        }
    }
}

#[derive(Debug, PartialEq)]
enum WakeStep {
    Record,
    Waits,
    Satisfy,
}

/// Waiting node: applies a wake from `peer`. False while the job may still be parking, so the
/// key node delivers again; any other state acknowledges, as the wake cannot matter any more.
#[derive(Debug, PartialEq)]
pub struct AcceptWakeOperation {
    peer: NodeId,
    user_id: UserId,
    job_id: JobId,
    key: BucketKeyRef,
    now_ms: u64,
    step: WakeStep,
}

impl AcceptWakeOperation {
    pub fn new(
        peer: NodeId,
        user_id: UserId,
        job_id: JobId,
        key: BucketKeyRef,
        now_ms: u64,
    ) -> Self {
        Self {
            peer,
            user_id,
            job_id,
            key,
            now_ms,
            step: WakeStep::Record,
        }
    }

    fn judged(&mut self, record: Option<JobRecord>) -> Result<Next<bool>, KeyCheckError> {
        let Some(record) = record.filter(|record| record.created_by == self.user_id) else {
            return Ok(Next::Done(true));
        };
        match record.state {
            JobState::Claimed | JobState::Preparing => Ok(Next::Done(false)),
            JobState::AwaitingKey => {
                self.step = WakeStep::Waits;
                Ok(Next::Call(IoCall::child(read_key_waits(self.job_id))))
            }
            _ => Ok(Next::Done(true)),
        }
    }
}

impl Operation for AcceptWakeOperation {
    type Output = bool;
    type Error = KeyCheckError;

    fn first(&mut self) -> Result<Next<bool>, KeyCheckError> {
        Ok(Next::Call(IoCall::child(read_job_record(self.job_id))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, KeyCheckError> {
        match self.step {
            WakeStep::Record => {
                let record = result
                    .child::<Option<JobRecord>, JobMutationError>()?
                    .map_err(stored)?;
                self.judged(record)
            }
            WakeStep::Waits => {
                let waits = result
                    .child::<Vec<KeyWait>, JobMutationError>()?
                    .map_err(stored)?;
                let (peer, key) = (self.peer, self.key);
                if !waits
                    .iter()
                    .any(|wait| wait.node_id == peer && wait.key == key)
                {
                    return Ok(Next::Done(true));
                }
                self.step = WakeStep::Satisfy;
                let satisfy = satisfy_key_wait(self.job_id, key, self.now_ms);
                Ok(Next::Call(IoCall::child(satisfy)))
            }
            WakeStep::Satisfy => {
                result.child::<bool, JobMutationError>()?.map_err(stored)?;
                Ok(Next::Done(true))
            }
        }
    }
}

/// Key node: turns the registrations on `key` into owed wakes, in bounded pages, and arms the
/// persisted delivery timer, so owed wakes are tried even on an idle node. The timer is armed
/// also when queueing failed, since earlier pages may already owe wakes.
#[derive(Debug, PartialEq)]
pub struct RemoteWakesOperation {
    key: BucketKeyRef,
    failure: Option<JobMutationError>,
    arming: bool,
}

impl RemoteWakesOperation {
    pub fn new(key: BucketKeyRef) -> Self {
        Self {
            key,
            failure: None,
            arming: false,
        }
    }

    fn queue_page(&self) -> Next<()> {
        let key = self.key;
        let build = move || QueueWakesOperation::new(key);
        Next::Call(IoCall::retry_with(build, &key.key()))
    }
}

impl Operation for RemoteWakesOperation {
    type Output = ();
    type Error = JobMutationError;

    fn first(&mut self) -> Result<Next<()>, JobMutationError> {
        Ok(self.queue_page())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, JobMutationError> {
        if self.arming {
            if let IoResult::Event(event) = &result
                && let Event::Task(TaskEvent::Error { message, .. }) = event.as_ref()
            {
                warn!(%message, "Failed to schedule key wake delivery");
            }
            return match self.failure.take() {
                Some(error) => Err(error),
                None => Ok(Next::Done(())),
            };
        }
        match result.child::<bool, JobMutationError>()? {
            Ok(true) => return Ok(self.queue_page()),
            Ok(false) => {}
            Err(error) => self.failure = Some(error),
        }
        self.arming = true;
        let timer = Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::DeliverKeyWakes,
            after: Duration::ZERO,
        });
        Ok(Next::Call(IoCall::Effect(Box::new(timer))))
    }
}

/// Wait before owed wakes are tried again once a full round left some unacknowledged.
pub const WAKE_RETRY: Duration = Duration::from_secs(30);

/// What one delivery pass left behind.
#[derive(Debug, Default, PartialEq)]
pub struct Delivery {
    pub acked: usize,
    /// Some wakes stay owed, so the delivery timer runs again.
    pub owed: bool,
    /// Where the next pass starts, so unreachable waiters never hide the rows after them.
    pub next: Option<Key>,
}

impl Delivery {
    /// The owed wakes could not be read, so a later pass starts over.
    pub fn unread() -> Self {
        Self {
            acked: 0,
            owed: true,
            next: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum DeliverStep {
    Owed,
    Sent(Box<OwedWake>),
    Dropped(JobId),
}

/// Key node: sends one page of owed wakes after `start_after` and drops each acknowledged one.
#[derive(Clone, Debug, PartialEq)]
pub struct DeliverWakesOperation {
    start_after: Option<Key>,
    serving: ServingNode,
    resumed: bool,
    /// Wakes of this page still to send, the next one last.
    pending: Vec<OwedWake>,
    next_page: Option<Key>,
    acked: usize,
    left: bool,
    step: DeliverStep,
}

type DeliverNext = Result<Next<Delivery>, IoError>;

impl DeliverWakesOperation {
    pub fn new(start_after: Option<Key>, serving: ServingNode) -> Self {
        Self {
            resumed: start_after.is_some(),
            start_after,
            serving,
            pending: Vec::new(),
            next_page: None,
            acked: 0,
            left: false,
            step: DeliverStep::Owed,
        }
    }

    fn send_next(&mut self) -> DeliverNext {
        let Some((local, realm_id)) = self.serving else {
            self.left |= !self.pending.is_empty();
            self.pending.clear();
            return Ok(self.finished());
        };
        let Some(wake) = self.pending.pop() else {
            return Ok(self.finished());
        };
        let request = JobRequest::KeyWake {
            auth_token: AuthToken::Internal(wake.auth.clone()),
            job_id: wake.job_id,
            key: wake.key,
        };
        let route = JobRouteOperation::new(realm_id, local, wake.job_id, Some(request))
            .with_responder(Some(wake.waiter));
        self.step = DeliverStep::Sent(Box::new(wake));
        Ok(Next::Call(IoCall::child(route)))
    }

    /// A pass that started mid-way must wrap around before it may report nothing owed.
    fn finished(&mut self) -> Next<Delivery> {
        let next = self.next_page.take();
        Next::Done(Delivery {
            acked: self.acked,
            owed: self.left || self.resumed || next.is_some(),
            next,
        })
    }
}

impl Operation for DeliverWakesOperation {
    type Output = Delivery;
    type Error = IoError;

    fn first(&mut self) -> DeliverNext {
        let owed = OwedWakesOperation::new(self.start_after.take());
        Ok(Next::Call(IoCall::child(owed)))
    }

    fn next(&mut self, result: IoResult) -> DeliverNext {
        match std::mem::replace(&mut self.step, DeliverStep::Owed) {
            DeliverStep::Owed => match result.child::<OwedPage, JobMutationError>()? {
                Ok((mut owed, next)) => {
                    owed.reverse();
                    self.pending = owed;
                    self.next_page = next;
                    self.send_next()
                }
                Err(error) => {
                    warn!(%error, "Owed key wakes could not be read");
                    Ok(Next::Done(Delivery::unread()))
                }
            },
            DeliverStep::Sent(wake) => {
                let answer = result.child::<JobRouteOutcome, JobRouteError>()?;
                let acked = match answer {
                    Ok(outcome) => outcome == JobRouteOutcome::Remote(JobResponse::KeyWakeAcked),
                    Err(error) => {
                        let (job_id, node) = (wake.job_id, wake.waiter);
                        warn!(job_id = %job_id, node = %node, %error, "Key wait request failed");
                        false
                    }
                };
                if !acked {
                    self.left = true;
                    return self.send_next();
                }
                self.step = DeliverStep::Dropped(wake.job_id);
                let drop_row = WaitRowOperation::acknowledge(wake.waiter, wake.job_id, wake.key);
                Ok(Next::Call(IoCall::child(drop_row)))
            }
            DeliverStep::Dropped(job_id) => {
                match result.child::<(), JobMutationError>()? {
                    Ok(()) => self.acked += 1,
                    Err(error) => {
                        warn!(job_id = %job_id, %error, "Acknowledged wake not dropped");
                        self.left = true;
                    }
                }
                self.send_next()
            }
        }
    }
}

#[cfg(test)]
#[path = "remote_key_tests.rs"]
mod tests;
