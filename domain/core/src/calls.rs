//! Declares the I/O calls of an operation and runs an operation as calls, events and checks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::any::{Any, type_name};
use std::collections::VecDeque;
use std::fmt::Debug;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use smallvec::smallvec;
use tracing::warn;

use crate::effects::{
    BlobEffect, Effect, EffectGroup, GroupForm, IterStart, NetEffect, StagingSourceEffect,
    StorageEffect, abort_effects,
};
use crate::errors::StorageError;
use crate::events::{
    BlobEvent, Event, GroupEvent, GroupResult, NetEvent, StagingSourceEvent, StorageEvent,
};
use crate::keyspaces::USAGE_STATS_KEYSPACE;
use crate::metadata::{MetadataEffect, MetadataEvent};
use crate::operation::{
    AfterConflict, HoldScope, Operation, SubOperation, TransactionMode, boxed_retry,
    boxed_suboperation,
};
use crate::structs::storage::distribution::accounting::RangeCounters;
use crate::structs::storage::usage::{BucketDelta, UsageDelta};
use crate::task::{TaskEffect, TaskEvent};
use crate::types::{Effects, Key, KeySpace, TxnId, Value};

/// One I/O request of an operation. Storage reads, pages, writes and deletes run in the
/// operation's transaction when it has one; every other call runs on its own.
#[derive(Debug, PartialEq)]
pub enum IoCall {
    /// The values of these rows, in this order; an empty list is answered without storage.
    Read(Vec<(KeySpace, Key)>),
    /// At most `limit` rows below `prefix` after the key `after`.
    Page {
        space: KeySpace,
        prefix: Key,
        after: Option<Key>,
        limit: usize,
    },
    /// Writes these rows; an empty list is answered without storage.
    Write(Vec<(KeySpace, Key, Value)>),
    /// Deletes these rows; an empty list is answered without storage.
    Delete(Vec<(KeySpace, Key)>),
    /// Persists every pending write with `SyncAll` durability.
    Sync,
    /// A net, blob, metadata, task, staging source, local file or other storage effect, answered
    /// by the event of the same family. Transaction control effects are refused.
    Effect(Box<Effect>),
    /// A child operation, answered by the event its result maps to; see [`IoCall::child`].
    Child(Box<dyn SubOperation>),
    /// Independent effects run at the same time. An all-at-once group is answered once; a
    /// window answers each member, then `GroupEvent::Closed`.
    Group(EffectGroup),
    /// A wake after this long on the runner's clock.
    Delay(Duration),
    /// Adds usage deltas to the latest stored counters when the operation's transaction
    /// commits; needs `TransactionMode::Write`. Answered by `Done`.
    AddUsage {
        space: KeySpace,
        deltas: Vec<(Key, UsageDelta)>,
        buckets: Vec<(Key, BucketDelta)>,
    },
    /// Adds range counter deltas when the operation's transaction commits, like `AddUsage`.
    AddCounters {
        space: KeySpace,
        deltas: Vec<(Key, RangeCounters)>,
    },
}

/// A sub-operation, group or delay effect becomes its own call; any other effect passes through.
impl From<Effect> for IoCall {
    fn from(effect: Effect) -> Self {
        match effect {
            Effect::SubOperation(child) => Self::Child(child),
            Effect::Group(group) => Self::Group(group),
            Effect::Delay(after) => Self::Delay(after),
            other => Self::Effect(Box::new(other)),
        }
    }
}

/// The answer to an [`IoCall`].
#[derive(Debug, PartialEq)]
pub enum IoResult {
    Values(Vec<Option<Value>>),
    /// The rows of a page, and the key to continue after when more may follow.
    Page {
        rows: Vec<(Key, Value)>,
        next: Option<Key>,
    },
    /// A write, delete or sync finished.
    Done,
    /// The event that answered an `IoCall::Effect`, or an `IoCall::Child` that maps to an event.
    Event(Box<Event>),
    Group(GroupEvent),
    /// The delay passed.
    Woke,
    /// The outcome of a child made with [`IoCall::child`]; read it with [`IoResult::child`].
    Child(ChildOutcome),
}

impl IoCall {
    /// Runs `effect` on the blob adapter; answered by [`IoResult::blob`].
    pub fn blob(effect: BlobEffect) -> Self {
        Self::Effect(Box::new(Effect::blob(effect)))
    }

    /// Runs `effect` on the staging-source adapter; answered by [`IoResult::staging`].
    pub fn staging(effect: StagingSourceEffect) -> Self {
        Self::Effect(Box::new(Effect::staging(effect)))
    }

    /// Runs `effect` on the net adapter; answered by [`IoResult::net`].
    pub fn net(effect: NetEffect) -> Self {
        Self::Effect(Box::new(Effect::Net(effect)))
    }

    /// Runs `effect` on the task adapter; answered by [`IoResult::task`].
    pub fn task(effect: TaskEffect) -> Self {
        Self::Effect(Box::new(Effect::Task(effect)))
    }

    /// Reads pages that do not depend on each other as one set: at most `limit` rows of each
    /// `(space, prefix)` after the key. Answered by [`IoResult::pages`].
    pub fn pages(asked: impl IntoIterator<Item = (KeySpace, Key, Option<Key>, usize)>) -> Self {
        let members = asked.into_iter().map(|(key_space, prefix, after, limit)| {
            Effect::Storage(StorageEffect::Iter {
                key_space,
                prefix: Some(prefix),
                start: after.map(IterStart::After),
                limit,
                txn_id: None,
            })
        });
        Self::Group(EffectGroup {
            members: members.collect(),
            limit: 1,
            form: GroupForm::Set,
        })
    }

    /// Runs `operation` as a child; its result comes back as [`IoResult::Child`].
    pub fn child<O>(operation: O) -> Self
    where
        O: Operation + 'static,
        O::Output: PartialEq + 'static,
        O::Error: PartialEq + 'static,
    {
        Self::Child(boxed_suboperation(operation, |result| {
            Event::Child(ChildOutcome::new(result))
        }))
    }

    /// Runs a cloneable `operation` as a conflict-retrying child; see [`IoResult::child`].
    pub fn retry<O>(operation: O, seed: &[u8]) -> Self
    where
        O: Operation + Clone + 'static,
        O::Output: PartialEq + 'static,
        O::Error: PartialEq + 'static,
    {
        Self::retry_with(move || operation.clone(), seed)
    }

    /// Runs `build` as a conflict-retrying child; see [`IoResult::child`].
    pub fn retry_with<O, B>(build: B, seed: &[u8]) -> Self
    where
        O: Operation + 'static,
        O::Output: PartialEq + 'static,
        O::Error: PartialEq + 'static,
        B: FnMut() -> O + Send + 'static,
    {
        Self::Child(boxed_retry(build, seed, |result| {
            Event::Child(ChildOutcome::new(result))
        }))
    }

    /// Starts `operation` beside the caller while a background slot is free; the caller gets
    /// only `TaskEvent::BackgroundStarted` and never the child's result.
    pub fn background<O>(operation: O) -> Self
    where
        O: Operation + 'static,
        O::Output: Send + 'static,
        O::Error: Send + 'static,
    {
        let child = boxed_suboperation(operation, |_| Event::Delayed);
        Self::Effect(Box::new(Effect::Background(child)))
    }

    /// Starts `operation` beside the caller without a slot limit; the caller gets only
    /// `TaskEvent::BackgroundStarted` and never the child's result.
    pub fn detached<O>(operation: O) -> Self
    where
        O: Operation + 'static,
        O::Output: Send + 'static,
        O::Error: Send + 'static,
    {
        let child = boxed_suboperation(operation, |_| Event::Delayed);
        Self::Effect(Box::new(Effect::Detached(child)))
    }
}

/// A child's `Result<Output, Error>`, boxed so events stay free of operation types. The value
/// sits behind a mutex, so an output that is only `Send`, such as a stream, can be carried.
pub struct ChildOutcome {
    value: Box<dyn ChildValue>,
    failed: bool,
    /// What the child did to rows, for the guard of its caller.
    access: ChildAccess,
}

/// The rows a child touched, itself or through its own children.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ChildAccess {
    pub(crate) reads: bool,
    /// Whether it changed rows outside of a transaction, without declaring how they are protected.
    pub(crate) changes: bool,
}

impl ChildAccess {
    /// What the children that `result` answers for did.
    fn of(result: &IoResult) -> Self {
        let of_member = |member: &GroupResult| match member {
            GroupResult::Done(event) => match &**event {
                Event::Child(outcome) => outcome.access,
                _ => Self::default(),
            },
            _ => Self::default(),
        };
        match result {
            IoResult::Child(outcome) => outcome.access,
            IoResult::Group(GroupEvent::Member { result, .. }) => of_member(result),
            IoResult::Group(GroupEvent::Finished { results }) => {
                let members = results.iter().map(of_member);
                members.fold(Self::default(), |all, one| Self {
                    reads: all.reads || one.reads,
                    changes: all.changes || one.changes,
                })
            }
            _ => Self::default(),
        }
    }
}

trait ChildValue: Any + Send + Sync + Debug {
    fn eq_dyn(&self, other: &dyn ChildValue) -> bool;
}

/// One child result, locked only to compare or print it and taken out whole.
struct Held<T>(Mutex<T>);

impl<T: Debug> Debug for Held<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).fmt(f)
    }
}

impl<T: Any + Send + Debug + PartialEq> ChildValue for Held<T> {
    fn eq_dyn(&self, other: &dyn ChildValue) -> bool {
        let Some(other) = (other as &dyn Any).downcast_ref::<Held<T>>() else {
            return false;
        };
        if std::ptr::eq(self, other) {
            return true;
        }
        let mine = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let theirs = other.0.lock().unwrap_or_else(PoisonError::into_inner);
        *mine == *theirs
    }
}

impl ChildOutcome {
    /// Wraps a child's result; a group member child maps its outcome with this.
    pub fn new<T, E>(result: Result<T, E>) -> Self
    where
        T: Send + Debug + PartialEq + 'static,
        E: Send + Debug + PartialEq + 'static,
    {
        let failed = result.is_err();
        Self {
            value: Box::new(Held(Mutex::new(result))),
            failed,
            access: ChildAccess::default(),
        }
    }

    pub(crate) fn note_access(&mut self, access: ChildAccess) {
        self.access = access;
    }

    /// Whether the child ended with its error, readable without knowing its types.
    pub fn failed(&self) -> bool {
        self.failed
    }

    /// The child's result, or `None` when the child's output or error has another type.
    pub fn take<T: 'static, E: 'static>(self) -> Option<Result<T, E>> {
        let value: Box<dyn Any> = self.value;
        let held = value.downcast::<Held<Result<T, E>>>().ok()?;
        Some(held.0.into_inner().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Debug for ChildOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.value.fmt(f)
    }
}

impl PartialEq for ChildOutcome {
    fn eq(&self, other: &Self) -> bool {
        self.value.eq_dyn(&*other.value)
    }
}

impl IoResult {
    /// Names the result kind without its values, for unexpected-result errors.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Values(_) => "IoResult::Values",
            Self::Page { .. } => "IoResult::Page",
            Self::Done => "IoResult::Done",
            Self::Event(event) => event.label(),
            Self::Group(_) => "IoResult::Group",
            Self::Woke => "IoResult::Woke",
            Self::Child(_) => "IoResult::Child",
        }
    }

    /// The result of a child made with [`IoCall::child`] whose output is `T` and error `E`.
    pub fn child<T: 'static, E: 'static>(self) -> Result<Result<T, E>, IoError> {
        let expected = type_name::<Result<T, E>>();
        match self {
            Self::Child(outcome) => outcome
                .take()
                .ok_or_else(|| unexpected(expected, "a child of another type")),
            other => Err(unexpected(expected, other.label())),
        }
    }

    fn other(&self, expected: &'static str) -> IoError {
        IoError::Unexpected {
            expected,
            got: self.label(),
        }
    }

    /// The values of a read, one per requested key. A batch read effect, used inside a caller's
    /// transaction, answers the same way.
    pub fn values(self) -> Result<Vec<Option<Value>>, IoError> {
        match self {
            Self::Values(values) => Ok(values),
            Self::Event(event) => match *event {
                Event::Storage(StorageEvent::BatchReadResult { values }) => {
                    Ok(values.into_iter().map(|(_, value)| value).collect())
                }
                other => Err(failure("IoResult::Values", other)),
            },
            other => Err(other.other("IoResult::Values")),
        }
    }

    /// The value of a read of exactly one row.
    pub fn value(self) -> Result<Option<Value>, IoError> {
        let [value] = <[_; 1]>::try_from(self.values()?).map_err(|_| IoError::Unexpected {
            expected: "IoResult::Values with one value",
            got: "IoResult::Values",
        })?;
        Ok(value)
    }

    /// The end of a write, a delete or a sync.
    pub fn done(self) -> Result<(), IoError> {
        match self {
            Self::Done => Ok(()),
            other => Err(other.other("IoResult::Done")),
        }
    }

    /// The rows of a page and the key to continue after. An iteration effect, used to start at a
    /// key or inside a caller's transaction, answers the same way.
    pub fn page(self) -> Result<crate::types::PageRows, IoError> {
        match self {
            Self::Page { rows, next } => Ok((rows, next)),
            Self::Event(event) => match *event {
                Event::Storage(StorageEvent::IterResult {
                    values,
                    next_start_after,
                }) => Ok((values, next_start_after)),
                other => Err(failure("IoResult::Page", other)),
            },
            other => Err(other.other("IoResult::Page")),
        }
    }

    /// The pages of an [`IoCall::pages`] call, in the order they were asked for.
    pub fn pages(self) -> Result<Vec<crate::types::PageRows>, IoError> {
        let results = match self {
            Self::Group(GroupEvent::Finished { results }) => results,
            other => return Err(other.other("the pages of a set")),
        };
        let page = |result| match result {
            GroupResult::Done(event) => Self::Event(event).page(),
            GroupResult::Unfinished | GroupResult::Refused => Err(IoError::Unfinished),
        };
        results.into_iter().map(page).collect()
    }

    /// The event that answered an effect or a child.
    pub fn event(self) -> Result<Event, IoError> {
        match self {
            Self::Event(event) => Ok(*event),
            other => Err(other.other("IoResult::Event")),
        }
    }

    /// The blob event that answered an [`IoCall::blob`] call.
    pub fn blob(self) -> Result<BlobEvent, IoError> {
        match self.event()? {
            Event::Blob(event) => Ok(*event),
            other => Err(unexpected("a blob event", other.label())),
        }
    }

    /// The staging-source event that answered an [`IoCall::staging`] call.
    pub fn staging(self) -> Result<StagingSourceEvent, IoError> {
        match self.event()? {
            Event::StagingSource(event) => Ok(*event),
            other => Err(unexpected("a staging source event", other.label())),
        }
    }

    /// The net event that answered an [`IoCall::net`] call.
    pub fn net(self) -> Result<NetEvent, IoError> {
        match self.event()? {
            Event::Net(event) => Ok(event),
            other => Err(unexpected("a net event", other.label())),
        }
    }

    /// The task event that answered an [`IoCall::task`] call.
    pub fn task(self) -> Result<TaskEvent, IoError> {
        match self.event()? {
            Event::Task(event) => Ok(event),
            other => Err(unexpected("a task event", other.label())),
        }
    }
}

/// What an operation does next.
#[derive(Debug, PartialEq)]
pub enum Next<T> {
    Call(IoCall),
    Done(T),
    /// Only after a window member: add no member and wait for the next result.
    Wait,
    /// The outcome, then `calls` made in order after the commit, outside any transaction.
    /// Their answers and failures never change the outcome; failures are logged.
    Then {
        output: T,
        calls: Vec<IoCall>,
    },
}

/// An I/O failure the runner reports into the operation's error type.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IoError {
    #[error("a storage transaction conflicted")]
    Conflict,
    #[error(transparent)]
    Storage(StorageError),
    #[error("expected {expected}, got {got}")]
    Unexpected {
        expected: &'static str,
        got: &'static str,
    },
    #[error("the runner aborted the operation")]
    Aborted,
    #[error("the {effect} adapter did not answer in time")]
    Hung { effect: &'static str },
    #[error("the operation did not finish")]
    Unfinished,
    #[error("a row did not encode or decode: {0}")]
    Codec(String),
}

/// A runner failure says nothing about the request, so the node counts as unavailable.
impl From<IoError> for crate::structs::synced_folder::SyncRefusal {
    fn from(_: IoError) -> Self {
        Self::Unavailable
    }
}

impl From<IoError> for StorageError {
    /// A storage failure as itself, a conflict as the transaction conflict, any other as a read
    /// error naming it.
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => error,
            IoError::Conflict => StorageError::TransactionConflict,
            other => StorageError::ReadError(other.to_string()),
        }
    }
}

impl From<IoError> for crate::metadata::MetadataError {
    /// A storage failure stays typed; any other runner failure is a backend error naming it.
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            other => Self::Backend(other.to_string()),
        }
    }
}

/// A runner failure as an authorization error: storage faults stay storage errors, a conflict
/// stays the storage conflict, so the conflict check finds it.
impl From<IoError> for crate::errors::AuthorizationError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "call".to_string(),
                expected,
                got: got.to_string(),
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished => Self::NotFinished,
            IoError::Codec(reason) => Self::StorageError(StorageError::ReadError(reason)),
        }
    }
}

/// The runner's machine for an [`Operation`]: it makes each call, checks every event, runs the
/// storage calls in the operation's transaction mode, commits its outcome
/// and aborts on an error.
#[derive(Debug)]
pub struct CallRun<P: Operation> {
    operation: P,
    mode: TransactionMode,
    txn_id: Option<TxnId>,
    /// Whether the run or a child of it read rows; without a transaction no change may follow.
    read: bool,
    /// Whether it changed rows although nothing protects them.
    changed: bool,
    conflicted: bool,
    state: State<P::Output, P::Error>,
}

#[derive(Debug)]
enum State<O, E> {
    Created,
    /// Waits for the transaction that this storage call needs.
    Starting(IoCall),
    Waiting(Wait),
    /// Waits for the commit; the calls run after it.
    Committing(O, Vec<IoCall>),
    /// The committed outcome while the calls after the commit run.
    After {
        output: O,
        calls: VecDeque<IoCall>,
        wait: Wait,
    },
    Finished(Result<O, E>),
}

/// The event a call waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wait {
    Values(usize),
    Page,
    Written,
    Deleted,
    Synced,
    Family(Family),
    Child,
    Group,
    Window,
    Delay,
}

/// The event family that answers a passed-through effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Family {
    Blob,
    StagingSource,
    LocalFile,
    Storage,
    Net,
    Metadata,
    Task,
    Index,
    Session,
    Outbound,
    Compute,
    Job,
    Git,
    Plugin,
    Workflow,
    Vfs,
    Query,
}

impl Wait {
    fn expected(self) -> &'static str {
        match self {
            Self::Values(_) => "StorageEvent::BatchReadResult",
            Self::Page => "StorageEvent::IterResult",
            Self::Written => "StorageEvent::BatchWriteResult",
            Self::Deleted => "StorageEvent::BatchDeleteResult",
            Self::Synced => "StorageEvent::SyncAllFinished",
            Self::Family(Family::Blob) => "a blob event",
            Self::Family(Family::StagingSource) => "a staging source event",
            Self::Family(Family::LocalFile) => "a local file event",
            Self::Family(Family::Storage) => "a storage event",
            Self::Family(Family::Net) => "a net event",
            Self::Family(Family::Metadata) => "a metadata event",
            Self::Family(Family::Task) => "a task event",
            Self::Family(Family::Index) => "an index event",
            Self::Family(Family::Session) => "a session event",
            Self::Family(Family::Outbound) => "an outbound event",
            Self::Family(Family::Compute) => "a compute event",
            Self::Family(Family::Job) => "a job host event",
            Self::Family(Family::Git) => "a Git store event",
            Self::Family(Family::Plugin) => "a plugin host event",
            Self::Family(Family::Workflow) => "a workflow coordinator event",
            Self::Family(Family::Vfs) => "a file server event",
            Self::Family(Family::Query) => "a query worker event",
            Self::Child => "the child's event",
            Self::Group => "GroupEvent::Finished",
            Self::Window => "GroupEvent::Member or GroupEvent::Closed",
            Self::Delay => "Event::Delayed",
        }
    }
}

impl<P: Operation> PartialEq for CallRun<P> {
    fn eq(&self, other: &Self) -> bool {
        self.operation == other.operation
            && self.mode == other.mode
            && self.txn_id == other.txn_id
            && self.conflicted == other.conflicted
            && std::mem::discriminant(&self.state) == std::mem::discriminant(&other.state)
    }
}

impl<P: Operation> CallRun<P> {
    /// The machine that runs `operation` from its first call.
    pub fn new(operation: P) -> Self {
        Self {
            mode: operation.transaction(),
            operation,
            txn_id: None,
            read: false,
            changed: false,
            conflicted: false,
            state: State::Created,
        }
    }

    fn advance(&mut self, mut turn: Result<Next<P::Output>, P::Error>) -> Effects {
        loop {
            let mut call = match turn {
                Err(error) => return self.fail(error),
                Ok(Next::Done(output)) => return self.finish(output, Vec::new()),
                Ok(Next::Then { output, calls }) => return self.finish(output, calls),
                Ok(Next::Wait) => {
                    let got = "Next::Wait outside a window";
                    return self.fail_io(unexpected("a call or an outcome", got));
                }
                Ok(Next::Call(call)) => call,
            };
            if let Some(result) = empty_result(&call) {
                turn = self.operation.next(result);
                continue;
            }
            if self.txn_id.is_none() && in_mode(&mut call, self.mode) {
                self.state = State::Starting(call);
                let start = match self.mode {
                    TransactionMode::UsageRebuild => StorageEffect::BeginUsageRebuild {
                        key_space: USAGE_STATS_KEYSPACE,
                    },
                    mode => StorageEffect::StartTransaction {
                        read: mode == TransactionMode::ReadSnapshot,
                    },
                };
                return smallvec![Effect::Storage(start)];
            }
            return self.request(call);
        }
    }

    /// The transaction a call runs in: the open one when the call joins the mode, else none.
    fn txn_for(&self, call: &mut IoCall) -> Option<TxnId> {
        self.txn_id.filter(|_| in_mode(call, self.mode))
    }

    /// The refusal of a call that changes rows after this run read some without a transaction:
    /// what it read may have changed since. A release build only warns.
    fn unprotected(&mut self, call: &mut IoCall) -> Option<IoError> {
        let RowAccess { reads, changes } = RowAccess::of(call);
        self.touched(reads, changes)
    }

    /// Notes that rows were read or changed, and refuses a change after a read.
    fn touched(&mut self, reads: bool, changes: bool) -> Option<IoError> {
        let changes = changes && self.mode == TransactionMode::None;
        let late = self.read && changes;
        self.read |= reads;
        self.changed |= changes;
        match late {
            true => Self::late_change(),
            false => None,
        }
    }

    /// The refusal of changes among the calls after the outcome of a run that read rows: its
    /// transaction protects them no more.
    fn late_calls(&self, calls: &mut [IoCall]) -> Option<IoError> {
        let changes = calls.iter_mut().any(|call| RowAccess::of(call).changes);
        match self.read && changes && self.mode != TransactionMode::Separate {
            true => Self::late_change(),
            false => None,
        }
    }

    fn late_change() -> Option<IoError> {
        let expected = "a transaction or `TransactionMode::Separate` around reads and changes";
        let error = unexpected(expected, type_name::<P>());
        if cfg!(debug_assertions) {
            return Some(error);
        }
        warn!(%error, "An operation changes rows on stale reads");
        None
    }

    /// The refusal of staged graph changes the run could not take over: their transaction has to
    /// be the one of a `Write` run that has none yet.
    fn misplaced_stage(&self, call: &IoCall) -> Option<IoError> {
        let misplaced = match call {
            IoCall::Effect(effect) => {
                let begins = self.mode == TransactionMode::Write && self.txn_id.is_none();
                let alone = !matches!(self.state, State::Waiting(Wait::Window));
                stages_graphs(effect) && !(begins && alone)
            }
            IoCall::Group(group) => group.members.iter().any(stages_graphs),
            _ => false,
        };
        let expected = "staged graph changes ahead of all storage calls of a write transaction";
        misplaced.then(|| unexpected(expected, "MetadataEffect::StageGraphs"))
    }

    fn request(&mut self, mut call: IoCall) -> Effects {
        if let Some(error) = self.misplaced_stage(&call) {
            return self.fail_io(error);
        }
        if let Some(error) = self.unprotected(&mut call) {
            return self.fail_io(error);
        }
        if self.txn_id.is_some()
            && let Some(got) = forbidden_in_txn(&call, self.mode)
        {
            return self.fail_io(unexpected(
                "no slow external call inside a transaction",
                got,
            ));
        }
        let txn_id = self.txn_for(&mut call);
        match call_effect(call, txn_id) {
            Ok((wait, effect)) => {
                self.state = State::Waiting(wait);
                smallvec![effect]
            }
            Err(error) => self.fail_io(error),
        }
    }

    /// Hands a window member to the operation; a call it returns joins the window.
    fn member(&mut self, event: GroupEvent) -> Effects {
        self.state = State::Waiting(Wait::Window);
        let result = IoResult::Group(event);
        let access = ChildAccess::of(&result);
        if let Some(error) = self.touched(access.reads, access.changes) {
            return self.fail_io(error);
        }
        let mut turn = self.operation.next(result);
        if let Ok(Next::Call(call)) = &mut turn
            && let Some(error) = self
                .misplaced_stage(call)
                .or_else(|| self.unprotected(call))
        {
            return self.fail_io(error);
        }
        match turn {
            Ok(Next::Wait) => smallvec![],
            // A window group returned from a member adds all its members to the open window.
            Ok(Next::Call(IoCall::Group(EffectGroup {
                members,
                form: GroupForm::Window | GroupForm::Tasks,
                ..
            }))) => {
                if self.txn_id.is_some()
                    && let Some(got) = members
                        .iter()
                        .find_map(|effect| forbidden_effect(effect, self.mode))
                {
                    return self.fail_io(unexpected(
                        "no slow external call inside a transaction",
                        got,
                    ));
                }
                members.into_iter().collect()
            }
            Ok(Next::Call(mut call)) => {
                if self.txn_id.is_some()
                    && let Some(got) = forbidden_in_txn(&call, self.mode)
                {
                    return self.fail_io(unexpected(
                        "no slow external call inside a transaction",
                        got,
                    ));
                }
                let txn_id = self.txn_for(&mut call);
                match call_effect(call, txn_id) {
                    Ok((_, effect)) => smallvec![effect],
                    Err(error) => self.fail_io(error),
                }
            }
            turn => self.advance(turn),
        }
    }

    fn finish(&mut self, output: P::Output, mut calls: Vec<IoCall>) -> Effects {
        if let Some(error) = self.late_calls(&mut calls) {
            return self.fail_io(error);
        }
        match self.txn_id {
            Some(txn_id) => {
                self.state = State::Committing(output, calls);
                smallvec![Effect::Storage(StorageEffect::CommitTransaction { txn_id })]
            }
            None => self.after(output, calls.into()),
        }
    }

    /// Makes the next call after the commit; a refused call is logged and skipped.
    fn after(&mut self, output: P::Output, mut calls: VecDeque<IoCall>) -> Effects {
        while let Some(call) = calls.pop_front() {
            if empty_result(&call).is_some() {
                continue;
            }
            match call_effect(call, None) {
                Ok((wait, effect)) => {
                    self.state = State::After {
                        output,
                        calls,
                        wait,
                    };
                    return smallvec![effect];
                }
                Err(error) => warn!(%error, "A call after the commit was refused"),
            }
        }
        self.state = State::Finished(Ok(output));
        smallvec![]
    }

    /// Records a runner-level conflict before converting `error` into the operation's error type.
    fn fail_io(&mut self, error: IoError) -> Effects {
        if error == IoError::Conflict {
            self.conflicted = true;
        }
        self.fail(error)
    }

    /// Ends with `error`: aborts an open transaction unless its commit was sent, then sends the
    /// operation's cleanup calls outside any transaction.
    fn fail(&mut self, error: impl Into<P::Error>) -> Effects {
        let committing = matches!(self.state, State::Committing(..));
        self.state = State::Finished(Err(error.into()));
        let mut effects = match committing {
            true => {
                self.txn_id = None;
                smallvec![]
            }
            false => abort_effects(&mut self.txn_id),
        };
        let cleanup = self.operation.abort().into_iter();
        effects.extend(
            cleanup.filter_map(|call| call_effect(call, None).ok().map(|(_, effect)| effect)),
        );
        effects
    }
}

/// The effect protocol the runner and the child wrappers drive: `start` asks the first effects,
/// `step` feeds each event, `is_complete` ends the run and `finalize` reads its outcome.
impl<P: Operation> CallRun<P> {
    /// The effects of the operation's first call.
    pub fn start(&mut self) -> Effects {
        let turn = self.operation.first();
        self.advance(turn)
    }

    /// Feeds one event; an event the run does not wait for fails it.
    pub fn step(&mut self, event: Event) -> Effects {
        match std::mem::replace(&mut self.state, State::Created) {
            State::Starting(call) => match event {
                Event::Storage(StorageEvent::TransactionStarted { txn_id }) => {
                    self.txn_id = Some(txn_id);
                    self.request(call)
                }
                other => self.fail_io(failure("StorageEvent::TransactionStarted", other)),
            },
            State::Waiting(Wait::Window) => match event {
                Event::Group(member @ GroupEvent::Member { .. }) => self.member(member),
                other => self.deliver(Wait::Window, other),
            },
            State::Waiting(wait) => self.deliver(wait, event),
            State::Committing(output, calls) => match event {
                Event::Storage(StorageEvent::TransactionCommitted { txn_id, .. })
                    if Some(txn_id) == self.txn_id =>
                {
                    self.txn_id = None;
                    self.after(output, calls.into())
                }
                other => {
                    // The commit was sent: the runner owns its outcome, so no abort follows.
                    // A refused commit is certain, so the operation may release what it opened.
                    if matches!(
                        &other,
                        Event::Storage(StorageEvent::Error {
                            error: StorageError::TransactionConflict
                                | StorageError::TransactionNotFound
                                | StorageError::RolledBack(_),
                        })
                    ) {
                        self.operation.rolled_back();
                    }
                    self.state = State::Committing(output, calls);
                    self.fail_io(failure("StorageEvent::TransactionCommitted", other))
                }
            },
            State::After {
                output,
                calls,
                wait: Wait::Window,
            } if matches!(event, Event::Group(GroupEvent::Member { .. })) => {
                let wait = Wait::Window;
                self.state = State::After {
                    output,
                    calls,
                    wait,
                };
                smallvec![]
            }
            State::After {
                output,
                calls,
                wait,
            } => {
                match answer(wait, event) {
                    Err(error) => warn!(%error, "A call after the commit failed"),
                    // An adapter refusal is a valid answer of its family, yet the call failed.
                    Ok(IoResult::Event(event)) if event.label().ends_with("::Error") => {
                        warn!(event = ?event, "A call after the commit failed");
                    }
                    // A child's error may carry private values, so only its failure is logged.
                    Ok(IoResult::Child(outcome)) if outcome.failed() => {
                        warn!(call = "child operation", "A call after the commit failed");
                    }
                    Ok(_) => {}
                }
                self.after(output, calls)
            }
            State::Created | State::Finished(_) => {
                let late = unexpected("no event", event.label());
                self.state = State::Finished(Err(late.into()));
                smallvec![]
            }
        }
    }

    pub fn is_complete(&self) -> bool {
        matches!(self.state, State::Finished(_))
    }

    /// The outcome; a run that did not finish, even one whose calls after the commit still
    /// run, reports `IoError::Unfinished`. `abort` settles a committed run first.
    pub fn finalize(self) -> Result<P::Output, P::Error> {
        match self.state {
            State::Finished(result) => result,
            _ => Err(IoError::Unfinished.into()),
        }
    }

    /// The cleanup of a run that stops before it finished; its effects are best effort.
    pub fn abort(&mut self) -> Effects {
        match std::mem::replace(&mut self.state, State::Created) {
            State::After { output, .. } => {
                self.state = State::Finished(Ok(output));
                smallvec![]
            }
            state @ (State::Committing(..) | State::Finished(_)) => {
                self.state = state;
                smallvec![]
            }
            _ => self.fail_io(IoError::Aborted),
        }
    }

    /// Whether the runner ended this attempt because a storage transaction conflicted.
    pub fn lost_conflict(&self) -> bool {
        self.conflicted
    }

    /// The runner's clock in Unix milliseconds, given before `start` and each `step`.
    pub fn stamp(&mut self, now_ms: u64) {
        self.operation.stamp(now_ms);
    }

    /// The runner's entropy for this run, given once before `start`.
    pub fn seed(&mut self, entropy: u128) {
        self.operation.seed(entropy);
    }

    pub fn hold_scope(&self) -> Option<HoldScope> {
        self.operation.hold_scope()
    }

    pub fn judges_ends(&self) -> bool {
        self.operation.judges_ends()
    }

    /// What the run did to rows so far, for the guard of its caller.
    pub(crate) fn access(&self) -> ChildAccess {
        ChildAccess {
            reads: self.read,
            changes: self.changed,
        }
    }

    pub fn is_conflict(error: &P::Error) -> bool {
        P::is_conflict(error)
    }

    pub fn on_conflict(&mut self, attempt: u32) -> AfterConflict<P::Output> {
        self.operation.on_conflict(attempt)
    }
}

impl<P: Operation> CallRun<P> {
    /// Hands the answer to the operation, or fails when the event does not answer the call.
    fn deliver(&mut self, wait: Wait, event: Event) -> Effects {
        if let Event::Metadata(MetadataEvent::GraphsStaged { txn_id, .. }) = &event {
            self.txn_id = Some(*txn_id);
        }
        match answer(wait, event) {
            Ok(result) => {
                let access = ChildAccess::of(&result);
                if let Some(error) = self.touched(access.reads, access.changes) {
                    return self.fail_io(error);
                }
                let turn = self.operation.next(result);
                self.advance(turn)
            }
            Err(error) => self.fail_io(error),
        }
    }
}

fn unexpected(expected: &'static str, got: &'static str) -> IoError {
    IoError::Unexpected { expected, got }
}

/// The error for an event that does not answer the call: a storage failure, or a refusal.
fn failure(expected: &'static str, event: Event) -> IoError {
    match event {
        Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionConflict,
        }) => IoError::Conflict,
        Event::Storage(StorageEvent::Error { error }) => IoError::Storage(error),
        Event::Hung { effect } => IoError::Hung { effect },
        other => unexpected(expected, other.label()),
    }
}

fn answer(wait: Wait, event: Event) -> Result<IoResult, IoError> {
    match (wait, event) {
        (Wait::Values(count), Event::Storage(StorageEvent::BatchReadResult { values }))
            if values.len() == count =>
        {
            Ok(IoResult::Values(
                values.into_iter().map(|(_, value)| value).collect(),
            ))
        }
        (
            Wait::Page,
            Event::Storage(StorageEvent::IterResult {
                values,
                next_start_after,
            }),
        ) => Ok(IoResult::Page {
            rows: values,
            next: next_start_after,
        }),
        (Wait::Written, Event::Storage(StorageEvent::BatchWriteResult { .. }))
        | (Wait::Deleted, Event::Storage(StorageEvent::BatchDeleteResult { .. }))
        | (Wait::Synced, Event::Storage(StorageEvent::SyncAllFinished)) => Ok(IoResult::Done),
        // A refused storage effect fails like a storage call, a lost conflict as a conflict.
        (Wait::Family(Family::Storage), event @ Event::Storage(StorageEvent::Error { .. })) => {
            Err(failure("a storage event", event))
        }
        (Wait::Family(family), event) if event_family(&event) == Some(family) => {
            Ok(IoResult::Event(Box::new(event)))
        }
        (Wait::Child, Event::Child(outcome)) => Ok(IoResult::Child(outcome)),
        (Wait::Child, event) => Ok(IoResult::Event(Box::new(event))),
        (Wait::Group, Event::Group(finished @ GroupEvent::Finished { .. }))
        | (Wait::Window, Event::Group(finished @ GroupEvent::Closed)) => {
            Ok(IoResult::Group(finished))
        }
        (Wait::Delay, Event::Delayed) => Ok(IoResult::Woke),
        (wait, event) => Err(failure(wait.expected(), event)),
    }
}

/// The answer to an empty read, write or delete, which needs no storage.
fn empty_result(call: &IoCall) -> Option<IoResult> {
    match call {
        IoCall::Read(reads) if reads.is_empty() => Some(IoResult::Values(Vec::new())),
        IoCall::Write(rows) if rows.is_empty() => Some(IoResult::Done),
        IoCall::Delete(keys) if keys.is_empty() => Some(IoResult::Done),
        _ => None,
    }
}

/// Whether a call reads or changes rows outside a transaction it names itself. The members of a
/// group run at the same time, so none of them follows another.
#[derive(Clone, Copy, Debug, Default)]
struct RowAccess {
    reads: bool,
    changes: bool,
}

impl RowAccess {
    fn of(call: &mut IoCall) -> Self {
        let (reads, changes) = match call {
            IoCall::Read(_) | IoCall::Page { .. } => (true, false),
            IoCall::Write(_)
            | IoCall::Delete(_)
            | IoCall::AddUsage { .. }
            | IoCall::AddCounters { .. } => (false, true),
            IoCall::Effect(effect) => return Self::of_effect(effect),
            IoCall::Group(group) => {
                let members = group.members.iter_mut().map(Self::of_effect);
                return members.fold(Self::default(), |all, one| Self {
                    reads: all.reads || one.reads,
                    changes: all.changes || one.changes,
                });
            }
            IoCall::Sync | IoCall::Child(_) | IoCall::Delay(_) => (false, false),
        };
        Self { reads, changes }
    }

    fn of_effect(effect: &mut Effect) -> Self {
        let Effect::Storage(storage) = effect else {
            return Self::default();
        };
        let reads = reads_rows(storage);
        let alone = storage.txn_slot().is_some_and(|slot| slot.is_none());
        Self {
            reads: alone && reads,
            changes: alone && !reads,
        }
    }
}

fn stages_graphs(effect: &Effect) -> bool {
    matches!(effect, Effect::Metadata(MetadataEffect::StageGraphs { .. }))
}

fn reads_rows(storage: &StorageEffect) -> bool {
    matches!(
        storage,
        StorageEffect::Read { .. }
            | StorageEffect::BatchRead { .. }
            | StorageEffect::Iter { .. }
            | StorageEffect::IterRange { .. }
            | StorageEffect::Last { .. }
            | StorageEffect::VaultRead { .. }
    )
}

/// Slow external effects refused while a storage transaction is open; blob and staging-source
/// calls only in a write transaction, as snapshot reads stream both.
fn forbidden_effect(effect: &Effect, mode: TransactionMode) -> Option<&'static str> {
    match effect {
        Effect::LocalFile(_) => Some("Effect::LocalFile inside a transaction"),
        Effect::Outbound(_) => Some("Effect::Outbound inside a transaction"),
        Effect::Compute(_) => Some("Effect::Compute inside a transaction"),
        Effect::Git(_) => Some("Effect::Git inside a transaction"),
        Effect::Workflow(_) => Some("Effect::Workflow inside a transaction"),
        Effect::Vfs(_) => Some("Effect::Vfs inside a transaction"),
        Effect::Query(_) => Some("Effect::Query inside a transaction"),
        Effect::Plugin(_) => Some("Effect::Plugin inside a transaction"),
        Effect::StagingSource(_) if mode == TransactionMode::Write => {
            Some("Effect::StagingSource inside a write transaction")
        }
        Effect::Blob(blob) if mode == TransactionMode::Write && blob.is_external_io() => {
            Some("Effect::Blob inside a write transaction")
        }
        _ => None,
    }
}

/// Slow external calls refused while a storage transaction is open, including group members.
fn forbidden_in_txn(call: &IoCall, mode: TransactionMode) -> Option<&'static str> {
    match call {
        IoCall::Delay(_) => Some("IoCall::Delay inside a transaction"),
        IoCall::Effect(effect) => forbidden_effect(effect, mode),
        IoCall::Group(group) => group
            .members
            .iter()
            .find_map(|effect| forbidden_effect(effect, mode)),
        _ => None,
    }
}

/// Whether the call runs in the operation's transaction of `mode`: a storage call, or a storage
/// effect that takes a transaction id and names none; a snapshot takes only reads.
fn in_mode(call: &mut IoCall, mode: TransactionMode) -> bool {
    let snapshot = match mode {
        TransactionMode::None | TransactionMode::Separate => return false,
        TransactionMode::Write => false,
        TransactionMode::ReadSnapshot | TransactionMode::UsageRebuild => true,
    };
    match call {
        IoCall::Read(_) | IoCall::Page { .. } => true,
        IoCall::Write(_)
        | IoCall::Delete(_)
        | IoCall::AddUsage { .. }
        | IoCall::AddCounters { .. } => !snapshot,
        IoCall::Effect(effect) => match effect.as_mut() {
            Effect::Storage(storage) => {
                let reads = reads_rows(storage);
                (reads || !snapshot) && storage.txn_slot().is_some_and(|slot| slot.is_none())
            }
            _ => false,
        },
        _ => false,
    }
}

fn call_effect(call: IoCall, txn_id: Option<TxnId>) -> Result<(Wait, Effect), IoError> {
    let (wait, storage) = match call {
        IoCall::Read(reads) => (
            Wait::Values(reads.len()),
            StorageEffect::BatchRead { reads, txn_id },
        ),
        IoCall::Page {
            space,
            prefix,
            after,
            limit,
        } => (
            Wait::Page,
            StorageEffect::Iter {
                key_space: space,
                prefix: Some(prefix),
                start: after.map(IterStart::After),
                limit,
                txn_id,
            },
        ),
        IoCall::Write(writes) => (Wait::Written, StorageEffect::BatchWrite { writes, txn_id }),
        IoCall::Delete(deletes) => (
            Wait::Deleted,
            StorageEffect::BatchDelete { deletes, txn_id },
        ),
        IoCall::Sync => (Wait::Synced, StorageEffect::SyncAll),
        IoCall::Effect(mut effect) => {
            if let Effect::Storage(storage) = effect.as_mut()
                && let Some(slot) = storage.txn_slot()
                && slot.is_none()
            {
                *slot = txn_id;
            }
            return Ok((Wait::Family(effect_family(&effect)?), *effect));
        }
        IoCall::Child(child) => return Ok((Wait::Child, Effect::SubOperation(child))),
        IoCall::Group(group) => {
            let wait = match group.form {
                GroupForm::All { .. } | GroupForm::Set => Wait::Group,
                GroupForm::Window | GroupForm::Tasks => Wait::Window,
            };
            return Ok((wait, Effect::Group(group)));
        }
        IoCall::Delay(after) => return Ok((Wait::Delay, Effect::Delay(after))),
        IoCall::AddUsage {
            space,
            deltas,
            buckets,
        } => (
            Wait::Written,
            StorageEffect::AddUsage {
                key_space: space,
                deltas,
                buckets,
                txn_id: txn_id.ok_or(unexpected("a transaction", "IoCall::AddUsage"))?,
            },
        ),
        IoCall::AddCounters { space, deltas } => (
            Wait::Written,
            StorageEffect::AddCounters {
                key_space: space,
                deltas,
                txn_id: txn_id.ok_or(unexpected("a transaction", "IoCall::AddCounters"))?,
            },
        ),
    };
    Ok((wait, Effect::Storage(storage)))
}

/// The family whose event answers a passed-through effect; effects with their own call and
/// transaction control effects are refused.
fn effect_family(effect: &Effect) -> Result<Family, IoError> {
    let expected = "an effect without its own call";
    match effect {
        Effect::Blob(_) => Ok(Family::Blob),
        Effect::StagingSource(_) => Ok(Family::StagingSource),
        Effect::LocalFile(_) => Ok(Family::LocalFile),
        Effect::Net(_) => Ok(Family::Net),
        Effect::Metadata(_) => Ok(Family::Metadata),
        Effect::Task(_) | Effect::Background(_) | Effect::Detached(_) => Ok(Family::Task),
        Effect::Index(_) => Ok(Family::Index),
        Effect::Session(_) => Ok(Family::Session),
        Effect::Outbound(_) => Ok(Family::Outbound),
        Effect::Compute(_) => Ok(Family::Compute),
        Effect::Job(_) => Ok(Family::Job),
        Effect::Git(_) => Ok(Family::Git),
        Effect::Workflow(_) => Ok(Family::Workflow),
        Effect::Vfs(_) => Ok(Family::Vfs),
        Effect::Query(_) => Ok(Family::Query),
        Effect::Plugin(_) => Ok(Family::Plugin),
        Effect::Storage(
            StorageEffect::StartTransaction { .. }
            | StorageEffect::CommitTransaction { .. }
            | StorageEffect::AbortTransaction { .. }
            | StorageEffect::BeginUsageRebuild { .. }
            | StorageEffect::AddUsage { .. }
            | StorageEffect::AddCounters { .. },
        ) => Err(unexpected(expected, "a transaction control effect")),
        Effect::Storage(_) => Ok(Family::Storage),
        Effect::SubOperation(_) => Err(unexpected(expected, "Effect::SubOperation")),
        Effect::Group(_) => Err(unexpected(expected, "Effect::Group")),
        Effect::Delay(_) => Err(unexpected(expected, "Effect::Delay")),
    }
}

fn event_family(event: &Event) -> Option<Family> {
    match event {
        Event::Blob(_) => Some(Family::Blob),
        Event::StagingSource(_) => Some(Family::StagingSource),
        Event::LocalFile(_) => Some(Family::LocalFile),
        Event::Storage(_) => Some(Family::Storage),
        Event::Net(_) => Some(Family::Net),
        Event::Metadata(_) => Some(Family::Metadata),
        Event::Task(_) => Some(Family::Task),
        Event::Index(_) => Some(Family::Index),
        Event::Session(_) => Some(Family::Session),
        Event::Outbound(_) => Some(Family::Outbound),
        Event::Compute(_) => Some(Family::Compute),
        Event::Job(_) => Some(Family::Job),
        Event::Git(_) => Some(Family::Git),
        Event::Workflow(_) => Some(Family::Workflow),
        Event::Vfs(_) => Some(Family::Vfs),
        Event::Query(_) => Some(Family::Query),
        Event::Plugin(_) => Some(Family::Plugin),
        Event::SubOperation(_)
        | Event::Group(_)
        | Event::Delayed
        | Event::Hung { .. }
        | Event::Child(_) => None,
    }
}

/// How long the runner waits for the adapter of each effect kind before it answers
/// `Event::Hung`; `None` waits without a limit. Blob streams, local files, sub operations,
/// groups, delays and managed effects have no limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HangLimits {
    pub storage: Option<Duration>,
    pub net: Option<Duration>,
    pub metadata: Option<Duration>,
    pub task: Option<Duration>,
    pub staging_source: Option<Duration>,
}

impl HangLimits {
    /// Generous bounds far above every adapter's own timeouts; they only catch a hung adapter.
    pub const DEFAULT: Self = Self {
        storage: Some(Duration::from_secs(60)),
        net: Some(Duration::from_secs(30 * 60)),
        metadata: Some(Duration::from_secs(30 * 60)),
        task: Some(Duration::from_secs(60)),
        staging_source: Some(Duration::from_secs(15 * 60)),
    };
}

impl Default for HangLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
#[path = "calls_tests.rs"]
mod tests;
