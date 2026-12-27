//! Does this node's part of its sets' open lifecycle work: deletion fences and purges, transfer
//! fences and completions, reclaims of ranges it gave away and bucket release when it leaves.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// A transfer away drains its uploads before its fence is stated; a deletion purges the member
// bucket once it commits. Every pass is bounded and resumes from durable state.

use aruna_core::id_mint::IdMint;
use aruna_core::rows::{outside_answer, outside_call};
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DISTRIBUTION_FENCE_KEYSPACE, DISTRIBUTION_LIFECYCLE_KEYSPACE, RANGE_ACCOUNT_KEYSPACE,
    RANGE_COUNTER_KEYSPACE, S3_BUCKET_KEYSPACE,
};
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::rows::{SettleRowsOperation, read_row};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::distribution::accounting::{
    Charge, RangeAccount, RangeCounters, account_key, generation_key,
};
use aruna_core::structs::storage::distribution::fence::{LocalFence, RangeFence};
use aruna_core::structs::storage::distribution::lifecycle::MAX_CURSOR_BYTES;
use aruna_core::structs::storage::distribution::snapshot::{
    DistributionSnapshot, DistributionView, OpenTransfer,
};
use aruna_core::structs::storage::distribution::statement::{
    Statement, StatementClaim, StatementKind,
};
use aruna_core::structs::storage::distribution::{
    DistributionBinding, DistributionMember, KeyRange, MemberState, MetadataCoverage,
};
use aruna_core::types::{Key, Value};
use serde::{Deserialize, Serialize};
use tracing::{debug, warn};
use ulid::Ulid;

use super::purge_steps::{
    ClearSetOperation, DeleteRowsOperation, DropResumeOperation, PurgeError, PurgeRangeOperation,
    PurgeRestOperation, PurgeTarget, Purged, RangeUploadsOperation, ReadRowOperation,
};
use super::status_view::{ReadViewOperation, StatusError};
use crate::distribution::fence_row::{FenceChange, FenceError, UpdateFenceOperation};
use crate::distribution::imports::{
    FencedImportsOperation, FetchImportsOperation, ImportError, KeepResumeOperation,
};
use crate::distribution::roots::{RootsCheckOperation, RootsError, RootsOutcome, Sweep};
use crate::distribution::split::{accounting_settled, lineage};
use crate::distribution::submit::{StateOperation, Stated};
use crate::replication::members::{OwesFanoutOperation, RecordError};
use crate::s3::bucket::delete::{DeleteBucketError, DeleteBucketOperation};
use crate::s3::usage::{MarkDirtyOperation, dirty_rows};
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};

/// Sets one pass looks at, and purge pages it spends at most.
const SET_BATCH: usize = 16;
const PURGE_PAGES: usize = 32;
/// How soon the next pass comes while lifecycle work waits.
const LIFECYCLE_POLL: Duration = Duration::from_secs(5);
/// How long uploads opened before a transfer fence may still complete before they are aborted.
const UPLOAD_GRACE_MS: u64 = 5 * 60 * 1000;

/// What a range held when its former coordinator fenced it; the new coordinator completes
/// once its own counters of the range reach it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Watermark {
    pub versions: i128,
    pub delete_markers: i128,
    pub max_epoch: u64,
}

impl Watermark {
    fn of(counters: &RangeCounters) -> Self {
        Self {
            versions: counters.versions,
            delete_markers: counters.delete_markers,
            max_epoch: counters.max_epoch.0,
        }
    }

    /// Whether counters of the receiving copy hold at least what the fenced range held. The
    /// epoch is a history maximum a split child inherits, so it decides only for a copy that
    /// holds more than the range: equal counts with every delivery made are the same content.
    pub fn reached_by(&self, counters: &RangeCounters) -> bool {
        let same =
            counters.versions == self.versions && counters.delete_markers == self.delete_markers;
        counters.versions >= self.versions
            && counters.delete_markers >= self.delete_markers
            && (same || counters.max_epoch.0 >= self.max_epoch)
    }

    /// Whether every version of the range is older than `epoch`, so the new coordinator's
    /// writes at `epoch` outrank them.
    pub fn below(&self, epoch: u64) -> bool {
        self.max_epoch < epoch
    }
}

/// What lifecycle passes keep between them: the set marker after which the next continues, and
/// how far the source check of each set's open transfers got, by set and transfer.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct LifecycleCursors {
    marker: Option<Vec<u8>>,
    sweeps: BTreeMap<Ulid, BTreeMap<Ulid, Sweep>>,
    /// Whether every fence committed before this pass is on disk. Not known after a start or a
    /// failed pass, where the sync that belongs to a fence may be missing.
    synced: bool,
}

/// One finished pass: when to look again, if work waits, and the cursors for the next.
#[derive(Debug, PartialEq)]
pub(super) struct LifecyclePass {
    pub(super) poll: Option<Duration>,
    pub(super) cursors: LifecycleCursors,
}

/// What working on one set left: its state, the purge budget, and its open transfers' sweeps.
#[derive(Debug, PartialEq)]
pub(super) struct Worked {
    left: Left,
    budget: usize,
    sweeps: BTreeMap<Ulid, Sweep>,
}

/// One bounded pass over the sets with open lifecycle work. It reads the next batch of sets
/// after the last one looked at, so sets that keep waiting never starve later ones; a short
/// batch makes the next pass start over.
#[derive(Debug, PartialEq)]
pub(super) struct TendLifecycleOperation {
    realm_id: RealmId,
    local: NodeId,
    cursors: LifecycleCursors,
    step: PassStep,
    rows: VecDeque<(Vec<u8>, Vec<u8>)>,
    current: Option<(Vec<u8>, Vec<u8>, Ulid)>,
    budget: usize,
    waiting: bool,
}

/// What the pending call of a lifecycle pass answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PassStep {
    Scan,
    Sync,
    DropMarker,
    Set,
    Settle,
}

type Passing = Result<Next<LifecyclePass>, IoError>;

impl Operation for TendLifecycleOperation {
    type Output = LifecyclePass;
    type Error = IoError;

    fn first(&mut self) -> Passing {
        let page = IoCall::Page {
            space: DISTRIBUTION_LIFECYCLE_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.cursors.marker.clone().map(Key::from),
            limit: SET_BATCH,
        };
        Ok(Next::Call(outside_call(page)))
    }

    fn next(&mut self, result: IoResult) -> Passing {
        match self.step {
            PassStep::Scan => self.scanned(result),
            PassStep::Sync => match outside_answer(result).and_then(IoResult::done) {
                Ok(()) => {
                    self.cursors.synced = true;
                    self.next_set()
                }
                Err(error) => {
                    warn!(%error, "Lifecycle work waits until its fences are on disk");
                    self.finish(true)
                }
            },
            PassStep::DropMarker => {
                result.child::<(), PurgeError>()?.ok();
                self.next_set()
            }
            PassStep::Set => self.set_worked(result.child::<Worked, PurgeError>()?),
            PassStep::Settle => {
                let (.., set_id) = self.current.take().ok_or(IoError::Unfinished)?;
                if let Err(error) = result.child::<(), IoError>()? {
                    warn!(%set_id, %error, "A settled lifecycle row stays until the next pass");
                }
                self.next_set()
            }
        }
    }
}

impl TendLifecycleOperation {
    pub(super) fn new(realm_id: RealmId, local: NodeId, cursors: LifecycleCursors) -> Self {
        Self {
            realm_id,
            local,
            cursors,
            step: PassStep::Scan,
            rows: VecDeque::new(),
            current: None,
            budget: PURGE_PAGES,
            waiting: false,
        }
    }

    fn finish(&mut self, poll: bool) -> Passing {
        Ok(Next::Done(LifecyclePass {
            poll: poll.then_some(LIFECYCLE_POLL),
            cursors: std::mem::take(&mut self.cursors),
        }))
    }

    fn scanned(&mut self, result: IoResult) -> Passing {
        let rows = match outside_answer(result) {
            Ok(IoResult::Page { rows, .. }) => rows,
            Ok(other) => return self.scan_failed(&other.label()),
            Err(error) => return self.scan_failed(&error),
        };
        self.rows = (rows.into_iter())
            .map(|(key, value)| (key.to_vec(), value.to_vec()))
            .collect();
        self.cursors.marker = (self.rows.len() == SET_BATCH)
            .then(|| self.rows.back().map(|(key, _)| key.clone()))
            .flatten();
        // An unchanged fence is stated without a sync of its own.
        if !self.rows.is_empty() && !self.cursors.synced {
            self.step = PassStep::Sync;
            return Ok(Next::Call(outside_call(IoCall::Sync)));
        }
        self.next_set()
    }

    fn scan_failed(&mut self, error: &dyn std::fmt::Display) -> Passing {
        warn!(%error, "Lifecycle work could not read its sets");
        self.finish(true)
    }

    fn next_set(&mut self) -> Passing {
        let Some((key, seen)) = self.rows.pop_front() else {
            return self.finish(self.waiting);
        };
        let Ok(set_id) = <[u8; 16]>::try_from(key.as_slice()).map(Ulid::from_bytes) else {
            let deletes = vec![marker(&key)];
            self.step = PassStep::DropMarker;
            return Ok(Next::Call(IoCall::child(DeleteRowsOperation { deletes })));
        };
        let sweeps = self.cursors.sweeps.get(&set_id).cloned();
        let ids = (self.realm_id, self.local);
        let work = SetWorkOperation::new(ids, set_id, self.budget, sweeps.unwrap_or_default());
        self.current = Some((key, seen, set_id));
        self.step = PassStep::Set;
        Ok(Next::Call(IoCall::child(work)))
    }

    fn set_worked(&mut self, result: Result<Worked, PurgeError>) -> Passing {
        let (key, seen, set_id) = self.current.take().ok_or(IoError::Unfinished)?;
        let worked = match result {
            Ok(worked) => worked,
            Err(error) => {
                warn!(%set_id, %error, "Distributed bucket lifecycle work failed; retrying");
                self.waiting = true;
                self.cursors.synced = false;
                return self.next_set();
            }
        };
        self.budget = worked.budget;
        // Only the transfers still open keep a sweep, so a finished one leaves none behind.
        match worked.sweeps.is_empty() {
            true => self.cursors.sweeps.remove(&set_id),
            false => self.cursors.sweeps.insert(set_id, worked.sweeps),
        };
        if worked.left == Left::Waiting {
            self.waiting = true;
            return self.next_set();
        }
        let space = DISTRIBUTION_LIFECYCLE_KEYSPACE;
        let settle = SettleRowsOperation::delete(space, key, seen);
        self.current = Some((Vec::new(), Vec::new(), set_id));
        self.step = PassStep::Settle;
        Ok(Next::Call(IoCall::child(settle)))
    }
}

/// The active counters this node keeps for a range, while its account is not split or rebuilt.
#[derive(Debug, PartialEq)]
pub(super) struct RangeCountersOperation {
    set_id: Ulid,
    range_id: Ulid,
    reading_counters: bool,
}

impl Operation for RangeCountersOperation {
    type Output = Option<RangeCounters>;
    type Error = PurgeError;

    fn first(&mut self) -> Result<Next<Option<RangeCounters>>, PurgeError> {
        let key = account_key(self.set_id, self.range_id);
        Ok(Next::Call(read_row(RANGE_ACCOUNT_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<RangeCounters>>, PurgeError> {
        let stored = result.value()?;
        if self.reading_counters {
            let counters = stored.map(|value| RangeCounters::from_bytes(&value));
            let counters = counters.transpose().map_err(failed)?;
            return Ok(Next::Done(Some(counters.unwrap_or_default())));
        }
        let Some(account) = stored else {
            return Ok(Next::Done(None));
        };
        let account = RangeAccount::from_bytes(&account).map_err(failed)?;
        let (Charge::Active(generation), None) = (account.charge, account.rebuild) else {
            return Ok(Next::Done(None));
        };
        self.reading_counters = true;
        let row = generation_key(self.set_id, self.range_id, generation);
        Ok(Next::Call(read_row(RANGE_COUNTER_KEYSPACE, row)))
    }
}

impl RangeCountersOperation {
    pub(super) fn new(set_id: Ulid, range_id: Ulid) -> Self {
        Self {
            set_id,
            range_id,
            reading_counters: false,
        }
    }
}

type Working = Result<Next<Worked>, PurgeError>;

/// One set's lifecycle work on this node.
#[derive(Debug, PartialEq)]
struct SetWorkOperation {
    realm_id: RealmId,
    local: NodeId,
    set_id: Ulid,
    budget: usize,
    sweeps: BTreeMap<Ulid, Sweep>,
    step: SetStep,
    view: Option<DistributionView>,
    scope: Option<SetScope>,
    parts: VecDeque<Part>,
    left: Left,
    kept: BTreeMap<Ulid, Sweep>,
}

/// What the pending call of one set's work answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SetStep {
    View,
    Bucket,
    Part,
}

/// One part of a set's work, in the order it runs.
#[derive(Clone, Debug, PartialEq)]
enum Part {
    Leave,
    HandOver(OpenTransfer),
    TakeOver(OpenTransfer),
    Reclaim,
}

impl Operation for SetWorkOperation {
    type Output = Worked;
    type Error = PurgeError;

    fn first(&mut self) -> Working {
        let read = ReadViewOperation {
            set_id: self.set_id,
        };
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Working {
        match self.step {
            SetStep::View => {
                let view = result.child::<Option<DistributionView>, StatusError>()?;
                self.viewed(view.map_err(failed)?)
            }
            SetStep::Bucket => {
                let info = result.child::<BucketInfo, GetBucketError>()?;
                let binding = set_binding(self.set_id, info).map_err(PurgeError)?;
                self.bound(binding)
            }
            SetStep::Part => {
                let done = result.child::<Worked, PurgeError>()??;
                self.left = self.left.and(done.left);
                self.budget = done.budget;
                self.kept.extend(done.sweeps);
                self.next_part()
            }
        }
    }
}

impl SetWorkOperation {
    fn new(
        (realm_id, local): (RealmId, NodeId),
        set_id: Ulid,
        budget: usize,
        sweeps: BTreeMap<Ulid, Sweep>,
    ) -> Self {
        Self {
            realm_id,
            local,
            set_id,
            budget,
            sweeps,
            step: SetStep::View,
            view: None,
            scope: None,
            parts: VecDeque::new(),
            left: Left::Settled,
            kept: BTreeMap::new(),
        }
    }

    fn settled(&self) -> Next<Worked> {
        worked(Left::Settled, self.budget)
    }

    fn viewed(&mut self, view: Option<DistributionView>) -> Working {
        let Some(view) = view else {
            return Ok(self.settled());
        };
        let snapshot = &view.head.snapshot;
        if !(snapshot.config.members.iter()).any(|m| m.node_id == self.local) {
            return Ok(self.settled());
        }
        let bucket = GetBucketOperation::new(snapshot.config.bucket.clone());
        self.view = Some(view);
        self.step = SetStep::Bucket;
        Ok(Next::Call(IoCall::child(bucket)))
    }

    /// Chooses the work from the record and the local bucket's binding to this set.
    fn bound(&mut self, bound: Option<DistributionBinding>) -> Working {
        let view = self.view.as_ref().ok_or(IoError::Unfinished)?;
        let conflicted = view.conflicted();
        let snapshot = view.head.snapshot.clone();
        let member = (snapshot.config.members.iter())
            .find(|m| m.node_id == self.local)
            .cloned()
            .ok_or(IoError::Unfinished)?;
        let departing = bound.clone().filter(|b| replaced(&snapshot, &member, b));
        let binding = bound.filter(|binding| owns(self.set_id, &member, binding));
        let scope = SetScope {
            realm_id: self.realm_id,
            local: self.local,
            set_id: self.set_id,
            snapshot,
            member,
            binding,
        };
        self.step = SetStep::Part;
        if let Some(left) = departing {
            // A replaced member's departure finishes before the new member's work.
            let depart = DepartOperation::new(scope, left, self.budget);
            return Ok(Next::Call(IoCall::child(depart)));
        }
        // A member that was removed before keeps its data as an ordinary bucket, as it was told.
        let leaves = scope.member.state == MemberState::Leaving;
        if scope.snapshot.lifecycle.deletion.is_some() && !leaves {
            let delete = SetDeleteOperation::new(scope, self.budget);
            return Ok(Next::Call(IoCall::child(delete)));
        }
        if leaves {
            self.parts.push_back(Part::Leave);
        }
        let member_id = scope.member.member_id;
        for open in &scope.snapshot.lifecycle.transfers {
            if open.from == member_id {
                self.parts.push_back(Part::HandOver(open.clone()));
            } else if open.to == member_id {
                self.parts.push_back(Part::TakeOver(open.clone()));
            }
        }
        if !conflicted {
            self.parts.push_back(Part::Reclaim);
        }
        self.scope = Some(scope);
        self.next_part()
    }

    fn next_part(&mut self) -> Working {
        let Some(part) = self.parts.pop_front() else {
            return Ok(Next::Done(Worked {
                left: self.left,
                budget: self.budget,
                sweeps: std::mem::take(&mut self.kept),
            }));
        };
        let scope = self.scope.clone().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(match part {
            Part::Leave => IoCall::child(LeaveOperation::new(scope, self.budget)),
            Part::HandOver(open) => IoCall::child(HandOverOperation::new(scope, open, self.budget)),
            Part::TakeOver(open) => {
                let sweep = self.sweeps.get(&open.transfer_id).cloned();
                IoCall::child(TakeOverOperation::new(scope, open, self.budget, sweep))
            }
            Part::Reclaim => IoCall::child(ReclaimOperation::new(scope, self.budget)),
        }))
    }
}

/// Releases the bucket of a member a join replaced: fences it and clears the set's rows, then
/// unbinds it and drops the fence in one transaction.
#[derive(Debug, PartialEq)]
struct DepartOperation {
    scope: SetScope,
    left: DistributionBinding,
    budget: usize,
    step: DepartStep,
}

/// What the pending call of a departure answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DepartStep {
    Fence,
    Clear,
    Unbind,
}

impl Operation for DepartOperation {
    type Output = Worked;
    type Error = PurgeError;

    fn first(&mut self) -> Working {
        Ok(Next::Call(self.scope.fence(FenceChange::Close)))
    }

    fn next(&mut self, result: IoResult) -> Working {
        match self.step {
            DepartStep::Fence => {
                fence_of(result)?;
                self.step = DepartStep::Clear;
                let clear = self.scope.clear(true, Some(self.left.clone()), self.budget);
                Ok(Next::Call(clear))
            }
            DepartStep::Clear => {
                let (left, budget) = cleared(result)?;
                self.budget = budget;
                if left == Left::Waiting {
                    return Ok(worked(Left::Waiting, budget));
                }
                self.step = DepartStep::Unbind;
                let unbind = UnbindOperation::new(self.scope.bucket(), self.left.clone(), true);
                Ok(Next::Call(IoCall::child(unbind)))
            }
            // The new member's work follows in the next pass.
            DepartStep::Unbind => {
                result.child::<(), PurgeError>()??;
                Ok(worked(Left::Waiting, self.budget))
            }
        }
    }
}

impl DepartOperation {
    fn new(scope: SetScope, left: DistributionBinding, budget: usize) -> Self {
        Self {
            scope,
            left,
            budget,
            step: DepartStep::Fence,
        }
    }
}

/// Fences the whole set, states it as a coordinator, and purges once it is committed.
#[derive(Debug, PartialEq)]
struct SetDeleteOperation {
    scope: SetScope,
    budget: usize,
    step: DeleteStep,
    next_range: usize,
}

/// What the pending call of a set deletion answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DeleteStep {
    Fence,
    State,
    Purge,
    Bucket,
    Clear,
    Rest,
}

impl Operation for SetDeleteOperation {
    type Output = Worked;
    type Error = PurgeError;

    fn first(&mut self) -> Working {
        let deletion = self.scope.snapshot.lifecycle.deletion.as_ref();
        let deletion = deletion.ok_or(IoError::Unfinished)?;
        let identity = deletion.identity(self.scope.set_id);
        let ranges = self.scope.snapshot.config.ranges.iter();
        let change = FenceChange::Delete(identity, ranges.map(|r| r.range_id).collect());
        Ok(Next::Call(self.scope.fence(change)))
    }

    fn next(&mut self, result: IoResult) -> Working {
        match self.step {
            DeleteStep::Fence => {
                fence_of(result)?;
                self.fenced()
            }
            DeleteStep::State => {
                self.scope.stated(result)?;
                Ok(worked(Left::Waiting, self.budget))
            }
            DeleteStep::Purge => {
                let (left, budget) = cleared(result)?;
                self.budget = budget;
                match left {
                    Left::Waiting => Ok(worked(Left::Waiting, budget)),
                    Left::Settled => self.purge_next(),
                }
            }
            DeleteStep::Bucket => match result.child::<(), DeleteBucketError>()? {
                Ok(()) | Err(DeleteBucketError::NotFound) => self.clear(),
                Err(error) => {
                    // Versions the inventory did not name block the delete; their walk follows.
                    let set_id = self.scope.set_id;
                    debug!(%set_id, %error, "The member bucket is not empty yet");
                    let binding = self.scope.binding.as_ref().ok_or(IoError::Unfinished)?;
                    let Some(range) = self.scope.snapshot.config.ranges.first() else {
                        return Ok(worked(Left::Waiting, self.budget));
                    };
                    let rest = PurgeRestOperation::new(self.scope.target(binding, range));
                    self.step = DeleteStep::Rest;
                    Ok(Next::Call(IoCall::child(rest)))
                }
            },
            DeleteStep::Clear => {
                let (left, budget) = cleared(result)?;
                Ok(worked(left, budget))
            }
            DeleteStep::Rest => {
                result.child::<(), PurgeError>()??;
                Ok(worked(Left::Waiting, self.budget))
            }
        }
    }
}

impl SetDeleteOperation {
    fn new(scope: SetScope, budget: usize) -> Self {
        Self {
            scope,
            budget,
            step: DeleteStep::Fence,
            next_range: 0,
        }
    }

    fn clear(&mut self) -> Working {
        // The member bucket is gone or replaced: nothing of the set is left here.
        self.step = DeleteStep::Clear;
        Ok(Next::Call(self.scope.clear(true, None, self.budget)))
    }

    fn fenced(&mut self) -> Working {
        let snapshot = &self.scope.snapshot;
        let deletion = (snapshot.lifecycle.deletion.as_ref()).ok_or(IoError::Unfinished)?;
        let member_id = self.scope.member.member_id;
        if deletion.committed {
            return match self.scope.binding.is_some() {
                true => self.purge_next(),
                false => self.clear(),
            };
        }
        let coordinates = (snapshot.config.ranges.iter()).any(|r| r.coordinator == member_id);
        if !coordinates || deletion.fenced.contains(&member_id) {
            return Ok(worked(Left::Waiting, self.budget));
        }
        let identity = deletion.identity(self.scope.set_id);
        let kind = StatementKind::DeleteFenced { deletion: identity };
        self.step = DeleteStep::State;
        Ok(Next::Call(self.scope.state(&identity, kind)))
    }

    fn purge_next(&mut self) -> Working {
        let binding = self.scope.binding.clone().ok_or(IoError::Unfinished)?;
        let snapshot = &self.scope.snapshot;
        if let Some(range) = snapshot.config.ranges.get(self.next_range) {
            let target = self.scope.target(&binding, range);
            self.next_range += 1;
            self.step = DeleteStep::Purge;
            let purge = PurgeRangeOperation::new(target, self.budget);
            return Ok(Next::Call(IoCall::child(purge)));
        }
        let origin = Some((self.scope.local, self.scope.realm_id));
        let delete = DeleteBucketOperation::new(self.scope.bucket().to_string())
            .bound_to(binding)
            .purge_notices(origin);
        self.step = DeleteStep::Bucket;
        Ok(Next::Call(IoCall::child(delete)))
    }
}

/// A leaving member refuses publications, then releases its bucket as an ordinary one.
#[derive(Debug, PartialEq)]
struct LeaveOperation {
    scope: SetScope,
    budget: usize,
    step: LeaveStep,
}

/// What the pending call of a member's leave answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LeaveStep {
    Fence,
    Unbind,
    Clear,
}

impl Operation for LeaveOperation {
    type Output = Worked;
    type Error = PurgeError;

    fn first(&mut self) -> Working {
        match self.scope.binding {
            Some(_) => Ok(Next::Call(self.scope.fence(FenceChange::Close))),
            None => self.clear(),
        }
    }

    fn next(&mut self, result: IoResult) -> Working {
        match self.step {
            LeaveStep::Fence => {
                fence_of(result)?;
                let binding = self.scope.binding.clone().ok_or(IoError::Unfinished)?;
                let unbind = UnbindOperation::new(self.scope.bucket(), binding, false);
                self.step = LeaveStep::Unbind;
                Ok(Next::Call(IoCall::child(unbind)))
            }
            LeaveStep::Unbind => {
                result.child::<(), PurgeError>()??;
                self.clear()
            }
            LeaveStep::Clear => {
                let (left, budget) = cleared(result)?;
                Ok(worked(left, budget))
            }
        }
    }
}

impl LeaveOperation {
    fn new(scope: SetScope, budget: usize) -> Self {
        Self {
            scope,
            budget,
            step: LeaveStep::Fence,
        }
    }

    /// The released bucket checks no fence; a later join of this node starts afresh.
    fn clear(&mut self) -> Working {
        self.step = LeaveStep::Clear;
        Ok(Next::Call(self.scope.clear(false, None, self.budget)))
    }
}

/// The former coordinator's side: fence the range, let its open uploads complete for a bounded
/// grace period, abort the rest, then state the fence.
#[derive(Debug, PartialEq)]
struct HandOverOperation {
    scope: SetScope,
    open: OpenTransfer,
    budget: usize,
    range: Option<KeyRange>,
    step: HandStep,
    watermark: Vec<u8>,
    now_ms: u64,
}

/// What the pending call of a transfer hand-over answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HandStep {
    FenceRow,
    Keep,
    Fence,
    Uploads,
    Close,
    Abort,
    Owes,
    Counters,
    Imports,
    State,
}

impl Operation for HandOverOperation {
    type Output = Worked;
    type Error = PurgeError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Working {
        if self.range.is_none() {
            return Ok(worked(Left::Settled, self.budget));
        }
        let key = LocalFence::key(self.scope.set_id);
        let read = ReadRowOperation {
            key_space: DISTRIBUTION_FENCE_KEYSPACE,
            key,
        };
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Working {
        match self.step {
            HandStep::FenceRow => {
                let stored = result.child::<Option<Value>, PurgeError>()??;
                let fence = LocalFence::decode(stored.as_deref()).map_err(failed)?;
                let fenced = fence.range(self.range()?.range_id);
                // Where each open import stands is kept before the fence, for the new
                // coordinator.
                if fenced.is_none_or(|fenced| fenced.transfer_id != self.open.transfer_id) {
                    let keep = KeepResumeOperation::new(self.scope.bucket(), self.open.transfer_id);
                    self.step = HandStep::Keep;
                    return Ok(Next::Call(IoCall::child(keep)));
                }
                self.fence()
            }
            HandStep::Keep => match result.child::<bool, ImportError>()?.map_err(failed)? {
                true => self.fence(),
                false => self.waiting(),
            },
            HandStep::Fence => self.fenced(fence_of(result)?),
            HandStep::Uploads => match result.child::<bool, PurgeError>()?? {
                true => self.waiting(),
                false => self.close(),
            },
            HandStep::Close => {
                fence_of(result)?;
                let target = self.target()?.ok_or(IoError::Unfinished)?;
                self.abort(target)
            }
            HandStep::Abort => match result.child::<bool, PurgeError>()?? {
                true => self.waiting(),
                false => self.owes(),
            },
            HandStep::Owes => match result.child::<bool, RecordError>()? {
                // An unreadable queue row keeps this range fenced; the set's other work goes on.
                Ok(true) | Err(RecordError::Conversion(_)) => self.waiting(),
                Err(error) => Err(failed(error)),
                Ok(false) => {
                    let read =
                        RangeCountersOperation::new(self.scope.set_id, self.range()?.range_id);
                    self.step = HandStep::Counters;
                    Ok(Next::Call(IoCall::child(read)))
                }
            },
            HandStep::Counters => {
                let Some(counters) = result.child::<Option<RangeCounters>, PurgeError>()?? else {
                    return self.waiting();
                };
                self.watermark =
                    postcard::to_allocvec(&Watermark::of(&counters)).map_err(failed)?;
                let imports =
                    FencedImportsOperation::new(self.scope.bucket(), self.open.transfer_id);
                self.step = HandStep::Imports;
                Ok(Next::Call(IoCall::child(imports)))
            }
            HandStep::Imports => {
                let jobs = result.child::<Vec<JobId>, ImportError>()?.map_err(failed)?;
                self.state(jobs)
            }
            HandStep::State => {
                self.scope.stated(result)?;
                self.waiting()
            }
        }
    }
}

impl HandOverOperation {
    fn new(scope: SetScope, open: OpenTransfer, budget: usize) -> Self {
        let range = (scope.snapshot.config.ranges.iter())
            .find(|range| range.range_id == open.range_id)
            .cloned();
        Self {
            now_ms: 0,
            scope,
            open,
            budget,
            range,
            step: HandStep::FenceRow,
            watermark: Vec::new(),
        }
    }

    fn waiting(&self) -> Working {
        Ok(worked(Left::Waiting, self.budget))
    }

    fn range(&self) -> Result<&KeyRange, IoError> {
        self.range.as_ref().ok_or(IoError::Unfinished)
    }

    fn target(&self) -> Result<Option<PurgeTarget>, IoError> {
        let range = self.range()?;
        let binding = self.scope.binding.as_ref();
        Ok(binding.map(|binding| self.scope.target(binding, range)))
    }

    /// Fences the range and keeps the byte copies it has now; this node's copy goes only once
    /// it has them again.
    fn fence(&mut self) -> Working {
        let range = self.range()?;
        let fence = RangeFence {
            range_id: range.range_id,
            transfer_id: self.open.transfer_id,
            epoch: range.epoch,
            since_ms: self.now_ms,
            uploads_open: true,
        };
        let copies = self.scope.snapshot.byte_holders(range, None).len();
        let copies = u32::try_from(copies).unwrap_or(u32::MAX);
        let change = FenceChange::Range { fence, copies };
        self.step = HandStep::Fence;
        Ok(Next::Call(self.scope.fence(change)))
    }

    fn fenced(&mut self, fence: LocalFence) -> Working {
        // Keep the set until the range is reclaimed after the activation.
        if self.open.fenced.is_some() {
            return self.waiting();
        }
        let Some(target) = self.target()? else {
            return self.waiting();
        };
        let range_id = self.range()?.range_id;
        let Some(grace) = fence.range(range_id).filter(|fenced| fenced.uploads_open) else {
            return self.abort(target);
        };
        let ends = grace.since_ms.saturating_add(UPLOAD_GRACE_MS);
        if self.now_ms < ends {
            self.step = HandStep::Uploads;
            let look = RangeUploadsOperation::new(target, false);
            return Ok(Next::Call(IoCall::child(look)));
        }
        self.close()
    }

    /// Closing conflicts every completion still in flight, so none commits after it.
    fn close(&mut self) -> Working {
        let change = FenceChange::Uploads(self.range()?.range_id);
        self.step = HandStep::Close;
        Ok(Next::Call(self.scope.fence(change)))
    }

    fn abort(&mut self, target: PurgeTarget) -> Working {
        self.step = HandStep::Abort;
        let abort = RangeUploadsOperation::new(target, true);
        Ok(Next::Call(IoCall::child(abort)))
    }

    /// The new coordinator learns nothing of what this node still owes other members.
    fn owes(&mut self) -> Working {
        let range = self.range()?.clone();
        let owes = OwesFanoutOperation::new(self.scope.bucket(), self.scope.set_id, range);
        self.step = HandStep::Owes;
        Ok(Next::Call(IoCall::child(owes)))
    }

    /// States the fence with the watermark and the imports that go on at the new coordinator;
    /// refresh rounds restart.
    fn state(&mut self, jobs: Vec<JobId>) -> Working {
        let import_cursor = match jobs.is_empty() {
            true => None,
            false => Some(postcard::to_allocvec(&jobs).map_err(failed)?),
        };
        if import_cursor
            .as_ref()
            .is_some_and(|jobs| jobs.len() > MAX_CURSOR_BYTES)
        {
            return self.waiting();
        }
        let range = self.range()?;
        let kind = StatementKind::TransferFenced {
            transfer_id: self.open.transfer_id,
            range_id: range.range_id,
            epoch: range.epoch,
            next_epoch: self.open.epoch,
            watermark: std::mem::take(&mut self.watermark),
            import_cursor,
            refresh_cursor: None,
            open_uploads: 0,
        };
        let subject = self.open.transfer_id.to_bytes();
        let state = self.scope.state(&subject, kind);
        self.step = HandStep::State;
        Ok(Next::Call(state))
    }
}

/// The watermark, the imports and the optional completion a former coordinator's fence names.
type FenceParts = ([u8; 32], Vec<u8>, Option<Vec<u8>>);

/// The new coordinator's side: complete once its copy reached the fenced watermark and the
/// sources its references of the range point to answered here.
#[derive(Debug, PartialEq)]
struct TakeOverOperation {
    scope: SetScope,
    open: OpenTransfer,
    budget: usize,
    sweep: Option<Sweep>,
    step: TakeStep,
    fenced: Option<FenceParts>,
}

/// What the pending call of a transfer take-over answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TakeStep {
    Counters,
    Roots,
    Imports,
    State,
}

impl Operation for TakeOverOperation {
    type Output = Worked;
    type Error = PurgeError;

    fn first(&mut self) -> Working {
        self.fenced = self.fenced_parts();
        if self.fenced.is_none() {
            return self.waiting();
        }
        let read = RangeCountersOperation::new(self.scope.set_id, self.open.range_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Working {
        match self.step {
            TakeStep::Counters => {
                self.counted(result.child::<Option<RangeCounters>, PurgeError>()??)
            }
            TakeStep::Roots => {
                let outcome = result.child::<RootsOutcome, RootsError>()?;
                self.checked(outcome.map_err(failed)?)
            }
            TakeStep::Imports => match result.child::<bool, ImportError>()?.map_err(failed)? {
                true => self.check_sources(),
                false => self.waiting(),
            },
            TakeStep::State => {
                self.scope.stated(result)?;
                self.waiting()
            }
        }
    }
}

impl TakeOverOperation {
    fn new(scope: SetScope, open: OpenTransfer, budget: usize, sweep: Option<Sweep>) -> Self {
        Self {
            scope,
            open,
            budget,
            sweep,
            step: TakeStep::Counters,
            fenced: None,
        }
    }

    fn waiting(&mut self) -> Working {
        let sweep = self.sweep.take();
        let sweeps = sweep.map(|sweep| (self.open.transfer_id, sweep));
        Ok(Next::Done(Worked {
            left: Left::Waiting,
            budget: self.budget,
            sweeps: sweeps.into_iter().collect(),
        }))
    }

    /// The watermark and the imports the former coordinator's fence statement names.
    fn fenced_parts(&self) -> Option<FenceParts> {
        let (Some(fenced), None) = (self.open.fenced, self.open.completed) else {
            return None;
        };
        let statements = self.scope.snapshot.statements.iter();
        let signed = statements
            .into_iter()
            .find(|signed| signed.statement.digest() == fenced)?;
        match &signed.statement.kind {
            StatementKind::TransferFenced {
                watermark,
                import_cursor,
                ..
            } => Some((fenced, watermark.clone(), import_cursor.clone())),
            _ => None,
        }
    }

    fn counted(&mut self, counters: Option<RangeCounters>) -> Working {
        let (_, bytes, _) = self.fenced.as_ref().ok_or(IoError::Unfinished)?;
        let wanted: Watermark = postcard::from_bytes(bytes).map_err(failed)?;
        let Some(counters) = counters else {
            return self.waiting();
        };
        if !wanted.reached_by(&counters) || self.scope.binding.is_none() {
            return self.waiting();
        }
        // A holder's version at the new epoch or above would outrank the new coordinator.
        let epoch = self.open.epoch;
        if !wanted.below(epoch) || !Watermark::of(&counters).below(epoch) {
            let (set_id, transfer_id) = (self.scope.set_id, self.open.transfer_id);
            warn!(%set_id, %transfer_id, "A transfer epoch is not above the range's versions");
            return self.waiting();
        }
        self.fetch_imports()
    }

    fn check_sources(&mut self) -> Working {
        // An earlier pass ended the check, and the fence keeps the range's references since.
        if self.sweep.as_ref().is_some_and(|sweep| sweep.readable) {
            return self.complete();
        }
        // Every source of what it applied must be readable here before it takes over.
        let mut ranges = self.scope.snapshot.config.ranges.iter();
        let Some(range) = ranges.find(|range| range.range_id == self.open.range_id) else {
            return self.waiting();
        };
        let ids = (self.scope.set_id, self.scope.snapshot.config.owner_group);
        let sweep = self.sweep.take();
        let check = RootsCheckOperation::new(ids, self.scope.bucket(), range, sweep);
        self.step = TakeStep::Roots;
        Ok(Next::Call(IoCall::child(check)))
    }

    fn checked(&mut self, outcome: RootsOutcome) -> Working {
        let reason = match outcome {
            RootsOutcome::Readable => {
                self.sweep = Some(Sweep {
                    readable: true,
                    ..Sweep::default()
                });
                return self.complete();
            }
            RootsOutcome::Refused(reason) => Some(reason),
            RootsOutcome::Continue(sweep) => {
                let failure = sweep.failed.values().next();
                let reason = failure.map(|failure| failure.reason.clone());
                self.sweep = Some(sweep);
                reason
            }
        };
        if let Some(reason) = reason {
            let (set_id, transfer_id) = (self.scope.set_id, self.open.transfer_id);
            warn!(%set_id, %transfer_id, reason, "The transfer waits for an unreadable source");
        }
        self.waiting()
    }

    fn fetch_imports(&mut self) -> Working {
        let (_, _, imports) = self.fenced.as_ref().ok_or(IoError::Unfinished)?;
        let Some(imports) = imports else {
            return self.check_sources();
        };
        // The former coordinator's open imports are fetched while it still holds them. They
        // bring connectors without credentials along, which the source check needs.
        let jobs: Vec<JobId> = postcard::from_bytes(imports).map_err(failed)?;
        let members = self.scope.snapshot.config.members.iter();
        let from = members.into_iter().find(|m| m.member_id == self.open.from);
        let Some(from) = from.map(|member| member.node_id) else {
            return self.waiting();
        };
        let transfer_id = self.open.transfer_id;
        let range = (self.scope.set_id, self.open.range_id, transfer_id);
        let fetch = FetchImportsOperation::new(range, self.scope.local, from, jobs);
        self.step = TakeStep::Imports;
        Ok(Next::Call(IoCall::child(fetch)))
    }

    fn complete(&mut self) -> Working {
        let (fenced, watermark, _) = self.fenced.take().ok_or(IoError::Unfinished)?;
        let kind = StatementKind::TransferComplete {
            transfer_id: self.open.transfer_id,
            range_id: self.open.range_id,
            fenced,
            watermark,
        };
        let subject = self.open.transfer_id.to_bytes();
        self.step = TakeStep::State;
        Ok(Next::Call(self.scope.state(&subject, kind)))
    }
}

/// Purges a range this node fenced for a transfer, or each range split from it, once the record
/// no longer lists it as a byte holder, the range is ready and has at least as many ready byte
/// copies without this node as it had at the fence.
#[derive(Debug, PartialEq)]
struct ReclaimOperation {
    scope: SetScope,
    budget: usize,
    step: ReclaimStep,
    fence: LocalFence,
    closed: VecDeque<Ulid>,
    /// The ranges still to purge, from the first record read under the hold.
    ranges: Option<VecDeque<Ulid>>,
    /// The range whose local accounts are read before its next page.
    checking: Option<KeyRange>,
    left: Left,
}

/// What the pending call of a reclaim answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReclaimStep {
    Fence,
    Drop,
    View,
    Accounts,
    Purge,
}

impl Operation for ReclaimOperation {
    type Output = Worked;
    type Error = PurgeError;

    /// Admissions of the set wait while a reclaim runs; it reads the record again before each
    /// purge page, so a range the member takes back is not purged.
    fn hold_scope(&self) -> Option<HoldScope> {
        Some(HoldScope::DistributionSet(self.scope.set_id))
    }

    fn first(&mut self) -> Working {
        if self.scope.binding.is_none() {
            return Ok(worked(Left::Settled, self.budget));
        }
        let read = ReadRowOperation {
            key_space: DISTRIBUTION_FENCE_KEYSPACE,
            key: LocalFence::key(self.scope.set_id),
        };
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Working {
        match self.step {
            ReclaimStep::Fence => {
                let stored = result.child::<Option<Value>, PurgeError>()??;
                let fence = LocalFence::decode(stored.as_deref()).map_err(failed)?;
                let snapshot = &self.scope.snapshot;
                let transfers = &snapshot.lifecycle.transfers;
                self.closed = (fence.ranges.iter())
                    .map(|fenced| fenced.transfer_id)
                    .filter(|id| !transfers.iter().any(|t| t.transfer_id == *id))
                    .collect();
                self.fence = fence;
                self.next_drop()
            }
            ReclaimStep::Drop => {
                result.child::<(), PurgeError>()??;
                self.next_drop()
            }
            ReclaimStep::View => {
                let view = result.child::<Option<DistributionView>, StatusError>()?;
                self.next_page(view.map_err(failed)?)
            }
            ReclaimStep::Accounts => {
                let range = self.checking.take().ok_or(IoError::Unfinished)?;
                let accounts = (result.values()?.into_iter())
                    .map(|value| value.as_deref().map(RangeAccount::from_bytes).transpose())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(failed)?;
                if accounting_settled(&accounts) {
                    return self.purge(&range);
                }
                // A split child waits until this node's accounting activated it and its sibling:
                // a purge before that would delete an account the sibling still needs.
                self.left = Left::Waiting;
                if let Some(ranges) = self.ranges.as_mut() {
                    ranges.pop_front();
                }
                self.read_view()
            }
            ReclaimStep::Purge => {
                let (left, rest) = cleared(result)?;
                self.budget += rest;
                if let (Left::Settled, Some(ranges)) = (left, self.ranges.as_mut()) {
                    ranges.pop_front();
                }
                self.read_view()
            }
        }
    }
}

impl ReclaimOperation {
    fn new(scope: SetScope, budget: usize) -> Self {
        Self {
            scope,
            budget,
            step: ReclaimStep::Fence,
            fence: LocalFence::default(),
            closed: VecDeque::new(),
            ranges: None,
            checking: None,
            left: Left::Settled,
        }
    }

    /// Imports kept for a transfer away are dropped once it is no longer open.
    fn next_drop(&mut self) -> Working {
        match self.closed.pop_front() {
            Some(transfer_id) => {
                self.step = ReclaimStep::Drop;
                let drop = DropResumeOperation::new(transfer_id);
                Ok(Next::Call(IoCall::child(drop)))
            }
            None => self.read_view(),
        }
    }

    fn read_view(&mut self) -> Working {
        self.step = ReclaimStep::View;
        let read = ReadViewOperation {
            set_id: self.scope.set_id,
        };
        Ok(Next::Call(IoCall::child(read)))
    }

    /// Purges one page of the next range the record just read still shows given away; a range
    /// the member holds again is left alone. An unusable record purges nothing.
    fn next_page(&mut self, view: Option<DistributionView>) -> Working {
        let Some(view) = view.filter(|view| !view.conflicted()) else {
            return Ok(worked(Left::Waiting, self.budget));
        };
        let snapshot = &view.head.snapshot;
        let Some(member) = snapshot.member(self.scope.member.member_id) else {
            return Ok(worked(Left::Waiting, self.budget));
        };
        // A member leaving, or replaced, releases its bucket with the data it keeps: the marker
        // stays for the departure the next pass reads.
        let bound = (self.scope.binding.as_ref()).map(|binding| binding.incarnation);
        if member.state == MemberState::Leaving || member.incarnation != bound {
            return Ok(worked(Left::Waiting, self.budget));
        }
        let given = given_away(snapshot, &self.fence, member);
        let ranges = self.ranges.get_or_insert_with(|| {
            let ids = given.iter().map(|(range, _)| range.range_id);
            ids.collect()
        });
        while let Some(range_id) = ranges.front().copied() {
            let judged = given.iter().find(|(range, _)| range.range_id == range_id);
            match judged {
                Some((range, true)) if self.budget > 0 => {
                    let read = lineage_accounts(snapshot, range);
                    self.checking = Some(KeyRange::clone(range));
                    self.step = ReclaimStep::Accounts;
                    return Ok(Next::Call(read));
                }
                Some((_, true)) => return Ok(worked(Left::Waiting, 0)),
                Some((_, false)) => self.left = Left::Waiting,
                // A split retired the unfinished range; the next pass lists its children.
                None if snapshot.retired_range(range_id).is_some() => self.left = Left::Waiting,
                None => {}
            }
            ranges.pop_front();
        }
        Ok(worked(self.left, self.budget))
    }

    fn purge(&mut self, range: &KeyRange) -> Working {
        let binding = self.scope.binding.clone().ok_or(IoError::Unfinished)?;
        self.budget = self.budget.saturating_sub(1);
        let target = self.scope.target(&binding, range);
        self.step = ReclaimStep::Purge;
        let purge = PurgeRangeOperation::new(target, 1);
        Ok(Next::Call(IoCall::child(purge)))
    }
}

/// Releases the member bucket as an ordinary bucket, only while it carries `binding`; with
/// `drop_fence` the set's fence row goes in the same transaction.
#[derive(Debug, PartialEq)]
struct UnbindOperation {
    bucket: String,
    binding: DistributionBinding,
    drop_fence: bool,
    writes: usize,
    now_ms: u64,
    mint: IdMint,
}

impl Operation for UnbindOperation {
    type Output = ();
    type Error = PurgeError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.mint = IdMint::new(entropy);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, PurgeError> {
        let row = (S3_BUCKET_KEYSPACE, self.key());
        Ok(Next::Call(IoCall::Read(vec![row])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, PurgeError> {
        // Scheduling the publish is best effort; the committed markers wait for it.
        let wake = || Next::Then {
            output: (),
            calls: vec![IoCall::child(MarkDirtyOperation::wake())],
        };
        match self.writes {
            0 => {
                let stored = result.value()?;
                let info = stored.and_then(|value| BucketInfo::from_bytes(&value).ok());
                match info.filter(|info| self.same(info)) {
                    Some(info) => self.release(info),
                    None => Ok(Next::Done(())),
                }
            }
            1 if self.drop_fence => {
                result.done()?;
                self.writes = 2;
                let key = LocalFence::key(self.binding.set_id).into();
                let row = (DISTRIBUTION_FENCE_KEYSPACE, key);
                Ok(Next::Call(IoCall::Delete(vec![row])))
            }
            _ => {
                result.done()?;
                Ok(wake())
            }
        }
    }
}

impl UnbindOperation {
    fn new(bucket: &str, binding: DistributionBinding, drop_fence: bool) -> Self {
        Self {
            now_ms: 0,
            mint: IdMint::default(),
            bucket: bucket.to_string(),
            binding,
            drop_fence,
            writes: 0,
        }
    }

    fn key(&self) -> Key {
        self.bucket.as_bytes().to_vec().into()
    }

    /// Whether the stored bucket still carries this binding.
    fn same(&self, info: &BucketInfo) -> bool {
        let wanted = &self.binding;
        info.distribution.as_ref().is_some_and(|bound| {
            (bound.set_id, bound.member_id, bound.incarnation)
                == (wanted.set_id, wanted.member_id, wanted.incarnation)
        })
    }

    /// The bucket without its binding; its group's published replica share must go too.
    fn release(&mut self, mut info: BucketInfo) -> Result<Next<()>, PurgeError> {
        info.distribution = None;
        let bucket = info.to_bytes().map_err(failed)?;
        let mut writes = vec![(S3_BUCKET_KEYSPACE, self.key(), bucket.into())];
        writes.extend(dirty_rows([info.group_id], self.mint.mint(self.now_ms)));
        self.writes = 1;
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

/// What one set left to do on this node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Left {
    Settled,
    Waiting,
}

impl Left {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Settled, Self::Settled) => Self::Settled,
            _ => Self::Waiting,
        }
    }
}

/// This node's view of one set it works on.
#[derive(Clone, Debug, PartialEq)]
struct SetScope {
    realm_id: RealmId,
    local: NodeId,
    set_id: Ulid,
    snapshot: DistributionSnapshot,
    member: DistributionMember,
    /// The local bucket's binding, while the bucket is this member's.
    binding: Option<DistributionBinding>,
}

impl SetScope {
    fn bucket(&self) -> &str {
        &self.snapshot.config.bucket
    }

    fn target(&self, binding: &DistributionBinding, range: &KeyRange) -> PurgeTarget {
        PurgeTarget {
            realm_id: self.realm_id,
            node_id: self.local,
            bucket: self.bucket().to_string(),
            group_id: self.snapshot.config.owner_group,
            binding: binding.clone(),
            range_id: range.range_id,
            lower: range.lower.clone(),
            upper: range.upper.clone(),
        }
    }

    /// Changes the set's fence row and syncs a change others act on.
    fn fence(&self, change: FenceChange) -> IoCall {
        IoCall::child(UpdateFenceOperation::new(self.set_id, change))
    }

    /// Clears what this node keeps of the set besides its bucket, within `pages`.
    fn clear(
        &self,
        keep_fence: bool,
        clearing: Option<DistributionBinding>,
        pages: usize,
    ) -> IoCall {
        let rows = (self.set_id, self.bucket().to_string(), clearing);
        IoCall::child(ClearSetOperation::new(rows, keep_fence, pages))
    }

    /// Signs a lifecycle statement with this node's key and hands it to the publisher.
    fn state(&self, subject: &[u8], kind: StatementKind) -> IoCall {
        let statement =
            Statement::lifecycle(self.realm_id, self.set_id, &self.member, subject, kind);
        let claim = StatementClaim {
            signer: self.local,
            statement,
        };
        let ids = Some((self.local, self.realm_id));
        IoCall::child(StateOperation::new(
            ids,
            self.snapshot.root.publisher,
            claim,
        ))
    }

    /// An unreachable publisher keeps the fence; the statement is sent again next pass.
    fn stated(&self, result: IoResult) -> Result<(), PurgeError> {
        match result.child::<Stated, IoError>()?? {
            Stated::Taken => Ok(()),
            Stated::Unsigned(reason) => Err(PurgeError(reason)),
            Stated::Refused(refusal) => {
                let set_id = self.set_id;
                debug!(%set_id, %refusal, "A lifecycle statement was not taken yet");
                Ok(())
            }
        }
    }
}

fn failed(error: impl std::fmt::Display) -> PurgeError {
    PurgeError(error.to_string())
}

fn marker(key: &[u8]) -> (&'static str, Key) {
    (DISTRIBUTION_LIFECYCLE_KEYSPACE, key.to_vec().into())
}

fn fence_of(result: IoResult) -> Result<LocalFence, PurgeError> {
    result.child::<LocalFence, FenceError>()?.map_err(failed)
}

fn cleared(result: IoResult) -> Result<(Left, usize), PurgeError> {
    let (purged, budget) = result.child::<(Purged, usize), PurgeError>()??;
    let left = match purged {
        Purged::Done => Left::Settled,
        Purged::More => Left::Waiting,
    };
    Ok((left, budget))
}

fn worked(left: Left, budget: usize) -> Next<Worked> {
    Next::Done(Worked {
        left,
        budget,
        sweeps: BTreeMap::new(),
    })
}

/// The ranges `member` fenced and gave away, split children included, and whether each keeps
/// its copies without it: not moving, listed members ready, as many filled byte holders as at
/// its newest fence. An `all` coverage member keeps its records, so it gives nothing away.
fn given_away<'a>(
    snapshot: &'a DistributionSnapshot,
    fence: &LocalFence,
    member: &DistributionMember,
) -> Vec<(&'a KeyRange, bool)> {
    if member.coverage == MetadataCoverage::All {
        return Vec::new();
    }
    let mut given = Vec::new();
    let ranges = (snapshot.config.ranges.iter()).filter(|range| {
        range.coordinator != member.member_id && !range.replicas.contains(&member.member_id)
    });
    for range in ranges {
        // A range fenced again after its split is judged by its own fence only.
        let newest = (fence.ranges.iter())
            .filter(|fenced| snapshot.descends(range, fenced.range_id))
            .max_by_key(|fenced| fenced.epoch);
        let Some(fenced) = newest else {
            continue;
        };
        let copies = usize::try_from(fence.copies_of(fenced.range_id)).unwrap_or(usize::MAX);
        let moving = (snapshot.lifecycle.transfers.iter()).any(|t| t.range_id == range.range_id);
        let ready = (snapshot
            .byte_holders(range, Some(member.member_id))
            .into_iter())
        .filter(|holder| holder.state == MemberState::Ready)
        .filter(|holder| !snapshot.filling(range.range_id, holder.member_id))
        .count();
        given.push((
            range,
            !moving && snapshot.range_ready(range) && ready >= copies,
        ));
    }
    given
}

/// Reads the local accounts of `range` and of each range it was split from, nearest first.
fn lineage_accounts(snapshot: &DistributionSnapshot, range: &KeyRange) -> IoCall {
    let set_id = snapshot.set_id();
    let reads = (lineage(Some(snapshot), range).into_iter())
        .map(|id| (RANGE_ACCOUNT_KEYSPACE, Key::from(account_key(set_id, id))))
        .collect();
    IoCall::Read(reads)
}

/// Whether `binding` names a former member of this node that a join replaced.
fn replaced(
    snapshot: &DistributionSnapshot,
    member: &DistributionMember,
    binding: &DistributionBinding,
) -> bool {
    binding.member_id != member.member_id
        && snapshot.tombstoned(binding.member_id, binding.incarnation)
}

/// Whether `binding` names the bucket of `member`: same set and member at its admitted
/// incarnation. A member that never admitted owns the bucket it created, whatever incarnation.
fn owns(set_id: Ulid, member: &DistributionMember, binding: &DistributionBinding) -> bool {
    binding.set_id == set_id
        && binding.member_id == member.member_id
        && (member.incarnation).is_none_or(|admitted| admitted == binding.incarnation)
}

/// The bucket's binding to the set from a bucket read; only a missing bucket means it is
/// gone, any other failure keeps the set's state for the next pass.
fn set_binding(
    set_id: Ulid,
    read: Result<BucketInfo, GetBucketError>,
) -> Result<Option<DistributionBinding>, String> {
    match read {
        Ok(info) => Ok(info.distribution.filter(|bound| bound.set_id == set_id)),
        Err(GetBucketError::NotFound) => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distribution::admit::{AdmitConfig, AdmitError};
    use crate::distribution::test_record::{binding, member, realm, record, secret};
    use aruna_core::effects::StorageEffect;
    use aruna_core::structs::storage::distribution::OriginalEpoch;
    use aruna_core::structs::storage::distribution::accounting::Rebuild;
    use aruna_core::structs::storage::distribution::snapshot::{RangeFill, SignedSnapshot};
    use aruna_core::structs::storage::distribution::statement::SignedStatement;
    use aruna_runner::driver::drive;
    use std::sync::Arc;

    #[test]
    fn unadmitted_bucket_deleted() {
        // A bucket created for a member that was never admitted is still deleted with the set.
        let (snapshot, _) = crate::distribution::test_record::record(true);
        let mut member = snapshot.config.members[0].clone();
        let (set_id, member_id) = (snapshot.set_id(), member.member_id);
        let bound = |incarnation| DistributionBinding {
            set_id,
            member_id,
            incarnation,
            revision: snapshot.revision(),
        };
        assert!(owns(set_id, &member, &bound(5)));
        assert!(
            !owns(set_id, &member, &bound(6)),
            "a replaced bucket is left alone"
        );
        member.incarnation = None;
        assert!(owns(set_id, &member, &bound(6)));
        let other = DistributionBinding {
            member_id: Ulid::from_bytes([77; 16]),
            ..bound(6)
        };
        assert!(!owns(set_id, &member, &other));
    }

    #[tokio::test]
    async fn release_marks_group() {
        // A leaving member's bucket turns ordinary, so its group's replica share is published
        // again in the same commit.
        use crate::distribution::test_store::{context, get, open};
        use aruna_core::keyspaces::NODE_STATS_KEYSPACE;
        use aruna_core::structs::storage::usage::{DIRTY_GLOBAL_KEY, dirty_group_key};
        let (_dir, handle) = open();
        let context = context(&handle);
        let (snapshot, _) = crate::distribution::test_record::record(true);
        let binding = crate::distribution::test_record::binding(&snapshot, 1, 5);
        let group_id = Ulid::from_bytes([2; 16]);
        let info = BucketInfo {
            group_id,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Default::default(),
            distribution: Some(binding.clone()),
        };
        let write = StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: b"spire".to_vec().into(),
            value: info.to_bytes().unwrap().into(),
            txn_id: None,
        };
        handle.send_storage_effect(write).await;

        let unbind = UnbindOperation::new("spire", binding.clone(), false);
        drive(unbind, &context).await.unwrap();

        let stored = get(&handle, S3_BUCKET_KEYSPACE, b"spire".to_vec()).await;
        assert!(
            BucketInfo::from_bytes(&stored.unwrap())
                .unwrap()
                .distribution
                .is_none()
        );
        let marked = get(&handle, NODE_STATS_KEYSPACE, dirty_group_key(group_id)).await;
        assert!(marked.is_some(), "the group's share is published again");
        assert!(
            get(&handle, NODE_STATS_KEYSPACE, DIRTY_GLOBAL_KEY.to_vec())
                .await
                .is_some()
        );
    }

    #[test]
    fn reclaim_awaits_copies() {
        // A range given away is purged only once its copies are filled again, split children too.
        use crate::distribution::test_record::member;
        use aruna_core::structs::storage::distribution::fence::RangeFence;
        use aruna_core::structs::storage::distribution::snapshot::RangeFill;
        let (mut snapshot, _) = crate::distribution::test_record::replicated(true, 1);
        let parent = snapshot.config.ranges[0].range_id;
        let child = &mut snapshot.config.ranges[0];
        (child.range_id, child.lineage) = (Ulid::from_bytes([60; 16]), Some(parent));
        (child.coordinator, child.replicas) = (member(2), Vec::new());
        let former = snapshot.member(member(1)).unwrap().clone();
        let mut fence = LocalFence::default();
        fence.fence_range(RangeFence {
            range_id: parent,
            transfer_id: Ulid::from_bytes([61; 16]),
            epoch: 1,
            since_ms: 0,
            uploads_open: false,
        });
        fence.copies.push((parent, 2));
        let given = given_away(&snapshot, &fence, &former);
        let child_id = Ulid::from_bytes([60; 16]);
        assert_eq!(
            given.len(),
            1,
            "the split child of the fenced range is found"
        );
        assert_eq!((given[0].0.range_id, given[0].1), (child_id, false));
        fence.copies = vec![(parent, 1)];
        assert!(
            given_away(&snapshot, &fence, &former)[0].1,
            "one copy is enough now"
        );
        fence.copies = vec![(parent, 2)];
        let mut copy = snapshot.member(member(2)).unwrap().clone();
        copy.member_id = member(3);
        snapshot.config.members.push(copy);
        snapshot.config.ranges[0].replicas.push(member(3));
        snapshot.lifecycle.fills.push(RangeFill {
            fill_id: Ulid::from_bytes([62; 16]),
            range_id: child_id,
            member_id: member(3),
            admitted: false,
        });
        let held = |snapshot: &DistributionSnapshot| !given_away(snapshot, &fence, &former)[0].1;
        assert!(held(&snapshot), "an unadmitted replacement does not count");
        snapshot.lifecycle.fills[0].admitted = true;
        assert!(
            held(&snapshot),
            "a replacement still filling does not count"
        );
        snapshot.lifecycle.fills.clear();
        assert!(!held(&snapshot), "a filled replacement counts");
        let mut all = former.clone();
        all.coverage = MetadataCoverage::All;
        assert!(given_away(&snapshot, &fence, &all).is_empty());
    }

    #[test]
    fn newest_fence_decides() {
        // A child range fenced again after its split is judged once, by its own newer fence.
        use crate::distribution::test_record::member;
        use aruna_core::structs::storage::distribution::fence::RangeFence;
        use aruna_core::structs::storage::distribution::snapshot::RangeFill;
        let (mut snapshot, _) = crate::distribution::test_record::replicated(true, 1);
        let parent = snapshot.config.ranges[0].range_id;
        let child_id = Ulid::from_bytes([60; 16]);
        let mut copy = snapshot.member(member(2)).unwrap().clone();
        copy.member_id = member(3);
        snapshot.config.members.push(copy);
        let child = &mut snapshot.config.ranges[0];
        (child.range_id, child.lineage) = (child_id, Some(parent));
        (child.coordinator, child.replicas) = (member(2), vec![member(3)]);
        snapshot.lifecycle.fills.push(RangeFill {
            fill_id: Ulid::from_bytes([62; 16]),
            range_id: child_id,
            member_id: member(3),
            admitted: true,
        });
        let former = snapshot.member(member(1)).unwrap().clone();
        // The parent was fenced at epoch 1, the child after its return at epoch 3.
        let fenced = |parent_copies: u32, child_copies: u32| {
            let mut fence = LocalFence::default();
            let rows = [(parent, 1, parent_copies), (child_id, 3, child_copies)];
            for (range_id, epoch, copies) in rows {
                fence.fence_range(RangeFence {
                    range_id,
                    transfer_id: range_id,
                    epoch,
                    since_ms: 0,
                    uploads_open: false,
                });
                fence.copies.push((range_id, copies));
            }
            fence
        };
        let given = given_away(&snapshot, &fenced(1, 2), &former);
        assert_eq!(given.len(), 1, "the child is judged once");
        assert_eq!((given[0].0.range_id, given[0].1), (child_id, false));
        let given = given_away(&snapshot, &fenced(2, 1), &former);
        assert_eq!(given.len(), 1, "no older entry keeps the work waiting");
        assert_eq!((given[0].0.range_id, given[0].1), (child_id, true));
    }

    #[tokio::test]
    async fn reclaim_after_return() {
        // A range taken back after its reclaim is purged again once it is fenced and given away
        // again: the new fence starts its purge over.
        use crate::distribution::test_store::{account, apply, has_row, write};
        use aruna_core::structs::storage::distribution::inventory::head_position;
        let node = Returning::new().await;
        let (set_id, range_id) = (node.record.set_id(), node.range_id());
        node.install(&node.record).await;
        let fills = [Vec::new(), node.back().lifecycle.fills];
        for (round, fills) in (1..).zip(fills) {
            node.admit(fills).await.unwrap();
            let key = format!("k{round}");
            let added = apply(&node.handle, write(set_id, &key, round, 10)).await;
            assert_eq!(added, Ok(true));
            node.fence(u64::from(round)).await;
            node.install(&node.away()).await;
            let left = node.reclaim(64).await;
            assert_eq!(left, Left::Settled, "reclaim {round} finishes");
            let row = has_row(&node.handle, head_position(set_id, &key)).await;
            assert!(!row, "reclaim {round} purges the new version");
            let kept = account(&node.handle, set_id, range_id).await;
            assert!(kept.is_none(), "reclaim {round} clears the account");
            node.install(&node.back()).await;
        }
    }

    #[tokio::test]
    async fn partial_reclaim_returns() {
        // A range taken back while its reclaim stopped part way keeps its account. Fenced again,
        // it is purged from its start, so a key written below the old cursor goes as well.
        use crate::distribution::test_store::{account, apply, has_row, write};
        use aruna_core::structs::storage::distribution::inventory::head_position;
        let node = Returning::new().await;
        let (set_id, range_id) = (node.record.set_id(), node.range_id());
        node.install(&node.record).await;
        node.admit(Vec::new()).await.unwrap();
        let added = apply(&node.handle, write(set_id, "k5", 5, 10)).await;
        assert_eq!(added, Ok(true));
        node.fence(1).await;
        node.install(&node.away()).await;
        // Two pages: the open uploads, then the rows of "k5".
        assert_eq!(node.reclaim(2).await, Left::Waiting);
        assert!(!has_row(&node.handle, head_position(set_id, "k5")).await);
        let kept = account(&node.handle, set_id, range_id).await;
        assert!(kept.is_some(), "the purge stopped part way");
        let fills = node.back().lifecycle.fills;
        let reclaiming = Err(AdmitError::Reclaiming(range_id));
        let refused = node.admit(fills.clone()).await;
        assert_eq!(refused, reclaiming, "the record still gives it away");
        node.install(&node.back()).await;
        node.admit(fills).await.unwrap();
        let added = apply(&node.handle, write(set_id, "k1", 1, 10)).await;
        assert_eq!(added, Ok(true));
        node.fence(2).await;
        node.install(&node.away()).await;
        assert_eq!(node.reclaim(64).await, Left::Settled);
        let row = has_row(&node.handle, head_position(set_id, "k1")).await;
        assert!(!row, "the key below the old cursor is purged");
        assert!(account(&node.handle, set_id, range_id).await.is_none());
    }

    #[tokio::test]
    async fn cut_keeps_head() {
        // A page cut right after a key's head leaves the head and its version to the next page,
        // so a reclaim stopped between the two pages keeps the key whole.
        use crate::distribution::test_store::{apply, has_row, write};
        use aruna_core::structs::storage::distribution::inventory::{
            head_position, version_position,
        };
        let node = Returning::new().await;
        let set_id = node.record.set_id();
        node.install(&node.record).await;
        node.admit(Vec::new()).await.unwrap();
        // 63 rows sort before the head of "b": "a00" with two versions, 30 more keys with one.
        let keys = (0..31).map(|index| format!("a{index:02}"));
        let keys = keys.chain(["a00".to_string(), "b".to_string()]);
        for (seed, key) in (1..).zip(keys) {
            let added = apply(&node.handle, write(set_id, &key, seed, 10)).await;
            assert_eq!(added, Ok(true));
        }
        node.fence(1).await;
        node.install(&node.away()).await;
        // The open uploads, then the first inventory page of 64 rows.
        assert_eq!(node.reclaim(2).await, Left::Waiting);
        let gone = has_row(&node.handle, head_position(set_id, "a30")).await;
        assert!(!gone, "the whole keys of the page are purged");
        let head = has_row(&node.handle, head_position(set_id, "b")).await;
        assert!(head, "the head at the cut stays");
        let current = Ulid::from_bytes([33; 16]);
        let version = version_position(set_id, "b", OriginalEpoch(1), 1, current);
        let kept = has_row(&node.handle, version.clone()).await;
        assert!(kept, "its version stays");
        assert_eq!(node.reclaim(64).await, Left::Settled);
        assert!(!has_row(&node.handle, version).await);
    }

    #[tokio::test]
    async fn stored_versions_survive() {
        // Real versions of one key span two inventory pages. A reclaim stopped after the first
        // page and the range's return leave the key its head pointer and current version.
        use crate::distribution::test_store::{get, has_row};
        use crate::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
        use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE};
        use aruna_core::stream::BackendStream;
        use aruna_core::structs::storage::blob::{BlobHeadKey, CurrentVersionPointer, VersionKey};
        use aruna_core::structs::storage::distribution::inventory::head_position;
        use aruna_core::structs::storage::routing::RoutingSnapshot;
        use aruna_core::user::id::UserId;
        let blobs = tempfile::tempdir().unwrap();
        let mut node = Returning::new().await;
        node.context = blob_context(&node.handle, blobs.path()).await;
        let (set_id, group_id) = (node.record.set_id(), node.record.config.owner_group);
        node.install(&node.record).await;
        node.admit(Vec::new()).await.unwrap();
        let user_id = UserId::local(Ulid::from_bytes([8; 16]), realm());
        let mut versions = Vec::new();
        for _ in 0..70 {
            let stream = tokio_util::io::ReaderStream::new(&b"data"[..]);
            let request = PutObjectInput {
                bucket: "spire".to_string(),
                key: "k".to_string(),
                content_length: Some(4),
                body: Some(BackendStream::new(stream)),
            };
            let put = PutObjectOperation::new(PutObjectConfig {
                user_id,
                group_id,
                realm_id: realm(),
                node_id: secret(1).public(),
                request,
                expected_checksums: Vec::new(),
                checksum_type: None,
                exists: false,
                version_source: None,
                preassigned_version_id: None,
                quota_ceiling: None,
                routing: RoutingSnapshot::single(group_id),
            });
            versions.push(drive(put, &node.context).await.unwrap().version_id);
        }
        node.fence(1).await;
        node.install(&node.away()).await;
        // The open uploads, then the first page: the head, the current version and 62 older.
        assert_eq!(node.reclaim(2).await, Left::Waiting);
        node.install(&node.back()).await;
        let left = node.reclaim(64).await;
        assert_eq!(left, Left::Settled, "the return ends the reclaim");
        let stored = async |version_id: Ulid| {
            let key = VersionKey::new("spire", "k", version_id)
                .to_bytes()
                .unwrap();
            get(&node.handle, BLOB_VERSIONS_KEYSPACE, key)
                .await
                .is_some()
        };
        let current = stored(versions[69]).await;
        assert!(current, "the current version stays");
        let purged = !stored(versions[68]).await;
        assert!(purged, "an older version of the first page is purged");
        let kept = stored(versions[0]).await;
        assert!(kept, "the versions of the next page stay");
        let head = BlobHeadKey::new("spire", "k").to_bytes().unwrap();
        let pointer = get(&node.handle, BLOB_HEAD_KEYSPACE, head).await.unwrap();
        let pointer = CurrentVersionPointer::from_bytes(&pointer).unwrap();
        let named = pointer.version_id;
        assert_eq!(named, versions[69], "the head pointer names it");
        let inventory = has_row(&node.handle, head_position(set_id, "k")).await;
        assert!(inventory, "the inventory head stays");
    }

    /// A context over `handle` with a file system blob store below `root`, as puts need.
    async fn blob_context(
        handle: &aruna_storage::storage::handle::StorageHandle,
        root: &std::path::Path,
    ) -> aruna_runner::driver::DriverContext {
        use aruna_blob::blob::BlobHandler;
        use aruna_core::structs::storage::blob::{Backend, BackendConfig};
        let local = aruna_runner::testing::local_net();
        let net = aruna_p2p::NetHandle::new(local, handle.clone())
            .await
            .unwrap();
        let config = BackendConfig {
            backend_type: Backend::FileSystem,
            bucket_prefix: Some("aruna_".to_string()),
            max_bucket_size: Some(100000),
            multipart_bucket: Some("multipart".to_string()),
            root: root.to_str().unwrap().to_string(),
            service_config: std::collections::HashMap::new(),
            timeouts: Default::default(),
        };
        let blob = BlobHandler::new(config, handle.clone(), net.clone()).await;
        aruna_runner::driver::DriverContext {
            net_handle: Some(net),
            blob_handle: Some(blob.unwrap()),
            ..crate::distribution::test_store::context(handle)
        }
    }

    #[test]
    fn reclaim_skips_return() {
        // Under the set's hold the reclaim reads the record before each page: a range the member
        // holds again is left alone, one still given away is purged a page at a time.
        let (held, _) = record(true);
        let away = given_lower(&held);
        let mut reclaim = started_reclaim(&held, 4);
        let hold = Some(HoldScope::DistributionSet(held.set_id()));
        assert_eq!(reclaim.hold_scope(), hold);
        let skipped = reclaim.next(view_answer(&held));
        assert_eq!(skipped, Ok(worked(Left::Settled, 4)));
        let mut reclaim = started_reclaim(&held, 4);
        let scope = reclaim.scope.clone();
        let target = scope.target(&binding(&held, 1, 5), &away.config.ranges[0]);
        let purge = IoCall::child(PurgeRangeOperation::new(target, 1));
        let read = reclaim.next(view_answer(&away));
        assert!(
            matches!(read, Ok(Next::Call(IoCall::Read(_)))),
            "the accounts go first"
        );
        let active = accounts_answer(vec![account(Charge::Active(1), None)]);
        assert_eq!(reclaim.next(active), Ok(Next::Call(purge)));
        assert!(paged_more(&mut reclaim), "the record is read again");
        let skipped = reclaim.next(view_answer(&held));
        assert_eq!(skipped, Ok(worked(Left::Settled, 3)));
    }

    #[test]
    fn leaving_member_kept() {
        // A leaving revision installed between the pass's record read and the reclaim's own
        // leaves the member's data alone and keeps the marker for its departure.
        let (held, _) = record(true);
        let mut leaving = given_lower(&held);
        leaving.config.members[0].state = MemberState::Leaving;
        let mut reclaim = started_reclaim(&held, 4);
        let kept = reclaim.next(view_answer(&leaving));
        assert_eq!(kept, Ok(worked(Left::Waiting, 4)), "nothing is purged");
        let mut replaced = given_lower(&held);
        replaced.config.members[0].incarnation = Some(6);
        let mut reclaim = started_reclaim(&held, 4);
        let kept = reclaim.next(view_answer(&replaced));
        assert_eq!(kept, Ok(worked(Left::Waiting, 4)), "nor when replaced");
    }

    #[test]
    fn split_keeps_waiting() {
        // A range split between two pages of its reclaim leaves the pass waiting, so the next
        // pass finds the children the first record read did not list.
        let (held, _) = record(true);
        let parent = held.config.ranges[0].range_id;
        let (mut split, _) = crate::distribution::test_record::split_lower(0, "g");
        for range in &mut split.config.ranges {
            if range.lineage == Some(parent) {
                range.coordinator = member(2);
            }
        }
        let mut reclaim = started_reclaim(&held, 4);
        reclaim.next(view_answer(&given_lower(&held))).unwrap();
        let active = accounts_answer(vec![account(Charge::Active(1), None)]);
        let purged = reclaim.next(active);
        assert!(matches!(purged, Ok(Next::Call(IoCall::Child(_)))));
        assert!(paged_more(&mut reclaim));
        let waiting = reclaim.next(view_answer(&split));
        assert_eq!(waiting, Ok(worked(Left::Waiting, 3)));
    }

    #[test]
    fn split_child_waits() {
        // One child of a split range is reclaimed while the member takes the other back: the
        // child is purged only once this node's accounting activated both, so no rebuild loses
        // its sibling's account.
        let (held, _) = record(true);
        let parent = held.config.ranges[0].range_id;
        let (mut split, _) = crate::distribution::test_record::split_lower(0, "g");
        let child = split.config.ranges[0].range_id;
        let sibling = split.config.ranges[1].range_id;
        for range in &mut split.config.ranges[..2] {
            range.coordinator = member(2);
        }
        split.config.ranges[1].replicas = vec![member(1)];
        let pending = Charge::Child {
            parent,
            sibling,
            frozen: 1,
        };
        let split_here = Charge::Retired {
            generation: 1,
            left: child,
            right: sibling,
        };
        let retired = account(split_here, None);
        let rebuilding = account(pending, Some(Rebuild::new(1)));
        // A child still rebuilding, and one whose parent this node has not split yet.
        let unsplit = account(Charge::Active(1), None);
        for accounts in [vec![rebuilding, retired.clone()], vec![None, unsplit]] {
            let mut reclaim = started_reclaim(&held, 4);
            let read = reclaim.next(view_answer(&split));
            assert!(matches!(read, Ok(Next::Call(IoCall::Read(_)))));
            let again = reclaim.next(accounts_answer(accounts));
            assert!(matches!(again, Ok(Next::Call(IoCall::Child(_)))));
            let waiting = reclaim.next(view_answer(&split));
            assert_eq!(waiting, Ok(worked(Left::Waiting, 4)), "nothing is purged");
        }
        let mut reclaim = started_reclaim(&held, 4);
        reclaim.next(view_answer(&split)).unwrap();
        let active = accounts_answer(vec![account(Charge::Active(2), None), retired]);
        let bound = binding(&held, 1, 5);
        let target = reclaim.scope.target(&bound, &split.config.ranges[0]);
        let purge = IoCall::child(PurgeRangeOperation::new(target, 1));
        assert_eq!(reclaim.next(active), Ok(Next::Call(purge)));
    }

    /// A local range account of `charge`, being rebuilt when `rebuild` is given.
    fn account(charge: Charge, rebuild: Option<Rebuild>) -> Option<RangeAccount> {
        let (lower, upper) = (String::new(), None);
        Some(RangeAccount {
            lower,
            upper,
            charge,
            rebuild,
        })
    }

    /// The answer to a read of range accounts, in the order they were asked for.
    fn accounts_answer(accounts: Vec<Option<RangeAccount>>) -> IoResult {
        let encode = |account: RangeAccount| Value::from(account.to_bytes().unwrap());
        IoResult::Values(accounts.into_iter().map(|row| row.map(encode)).collect())
    }

    /// The record `held` once member 1 transferred its lower range to member 2.
    fn given_lower(held: &DistributionSnapshot) -> DistributionSnapshot {
        let mut away = held.clone();
        away.config.ranges[0].coordinator = member(2);
        away
    }

    /// A reclaim of member 1, which fenced the lower range of `held`, that has read its fence,
    /// dropped the closed transfer's imports and now reads the record.
    fn started_reclaim(held: &DistributionSnapshot, budget: usize) -> ReclaimOperation {
        use aruna_core::calls::ChildOutcome;
        let away = given_lower(held);
        let range_id = held.config.ranges[0].range_id;
        let mut fence = LocalFence::default();
        fence.fence_range(RangeFence {
            range_id,
            transfer_id: range_id,
            epoch: 1,
            since_ms: 0,
            uploads_open: false,
        });
        let scope = SetScope {
            realm_id: realm(),
            local: secret(1).public(),
            set_id: held.set_id(),
            member: away.member(member(1)).unwrap().clone(),
            binding: Some(binding(held, 1, 5)),
            snapshot: away,
        };
        let mut reclaim = ReclaimOperation::new(scope, budget);
        assert!(matches!(reclaim.first(), Ok(Next::Call(IoCall::Child(_)))));
        let row = Some(Value::from(fence.to_bytes().unwrap()));
        let answer = IoResult::Child(ChildOutcome::new(Ok::<_, PurgeError>(row)));
        let dropping = reclaim.next(answer);
        assert!(matches!(dropping, Ok(Next::Call(IoCall::Child(_)))));
        let dropped = IoResult::Child(ChildOutcome::new(Ok::<(), PurgeError>(())));
        let reading = reclaim.next(dropped);
        assert!(matches!(reading, Ok(Next::Call(IoCall::Child(_)))));
        reclaim
    }

    /// The answer to a record read: `snapshot` signed as the set's head.
    fn view_answer(snapshot: &DistributionSnapshot) -> IoResult {
        use aruna_core::calls::ChildOutcome;
        let head = SignedSnapshot::sign(snapshot.clone(), realm(), &secret(1)).unwrap();
        let view = DistributionView {
            head,
            conflict: None,
        };
        IoResult::Child(ChildOutcome::new(Ok::<_, StatusError>(Some(view))))
    }

    /// Answers a purge page that left more to do; true when the record is read again.
    fn paged_more(reclaim: &mut ReclaimOperation) -> bool {
        use aruna_core::calls::ChildOutcome;
        let paged = Ok::<_, PurgeError>((Purged::More, 0usize));
        let read = reclaim.next(IoResult::Child(ChildOutcome::new(paged)));
        matches!(read, Ok(Next::Call(IoCall::Child(_))))
    }

    /// Member 1's bound bucket of the set on fresh storage, the record in which member 1
    /// coordinates the lower range and copies the upper one, and the admission of the lower.
    struct Returning {
        _dir: tempfile::TempDir,
        handle: aruna_storage::storage::handle::StorageHandle,
        context: aruna_runner::driver::DriverContext,
        record: DistributionSnapshot,
        admission: AdmitConfig,
    }

    impl Returning {
        async fn new() -> Self {
            use crate::distribution::test_store::{context, open};
            use aruna_core::keyspaces::BUCKET_CREATION_KEYSPACE;
            use aruna_core::structs::storage::distribution::DataStrategy;
            use aruna_core::structs::storage::distribution::capacity::RangeSize;
            let (record, _) = crate::distribution::test_record::replicated(true, 1);
            let held = record.config.ranges[0].clone();
            let info = BucketInfo {
                group_id: record.config.owner_group,
                created_at: std::time::SystemTime::UNIX_EPOCH,
                created_by: Default::default(),
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Default::default(),
                distribution: Some(binding(&record, 1, 5)),
            };
            let (dir, handle) = open();
            let bucket = info.to_bytes().unwrap();
            let created = 5u128.to_be_bytes().to_vec();
            for (space, value) in [
                (S3_BUCKET_KEYSPACE, bucket),
                (BUCKET_CREATION_KEYSPACE, created),
            ] {
                aruna_runner::testing::write_value(&handle, space, b"spire".to_vec(), value).await;
            }
            let size = RangeSize {
                range_id: held.range_id,
                ..RangeSize::default()
            };
            let admission = AdmitConfig {
                realm_id: realm(),
                node_id: secret(1).public(),
                bucket: "spire".to_string(),
                set_id: record.set_id(),
                member_id: member(1),
                intent: [7; 32],
                ranges: vec![held],
                strategy: DataStrategy::Copy,
                coverage: MetadataCoverage::Assigned,
                sizes: vec![size],
                capacity: None,
                fills: Vec::new(),
                ancestors: Vec::new(),
            };
            let context = context(&handle);
            Self {
                _dir: dir,
                handle,
                context,
                record,
                admission,
            }
        }

        fn range_id(&self) -> Ulid {
            self.record.config.ranges[0].range_id
        }

        /// The record after a transfer of the lower range to its copy replica member 2 at a new
        /// epoch: member 1 stays for its copy of the upper range, and a filled copy on member 3
        /// restores the range's two byte copies.
        fn away(&self) -> DistributionSnapshot {
            let mut away = self.record.clone();
            let mut third = away.member(member(2)).unwrap().clone();
            (third.member_id, third.node_id) = (member(3), secret(3).public());
            third.intent = [3; 32];
            away.config.members.push(third);
            // Member 3 holds its own signed admission, so the record passes validation.
            let admit = Statement::admit(realm(), away.set_id(), member(3), 5, [3; 32]);
            away.statements.push(admit.sign(&secret(3)));
            let lower = &mut away.config.ranges[0];
            (lower.coordinator, lower.epoch) = (member(2), 2);
            lower.replicas = vec![member(3)];
            away
        }

        /// The record once member 1 takes the lower range back as a new copy.
        fn back(&self) -> DistributionSnapshot {
            let mut back = self.away();
            back.config.ranges[0].replicas.push(member(1));
            back.lifecycle.fills.push(RangeFill {
                fill_id: Ulid::from_bytes([62; 16]),
                range_id: self.range_id(),
                member_id: member(1),
                admitted: false,
            });
            back
        }

        /// Stores `snapshot` as this node's record of the set.
        async fn install(&self, snapshot: &DistributionSnapshot) {
            use aruna_core::keyspaces::DISTRIBUTION_KEYSPACE;
            use aruna_runner::testing::write_value;
            snapshot.validate(realm()).expect("the record is valid");
            let head = SignedSnapshot::sign(snapshot.clone(), realm(), &secret(1)).unwrap();
            let view = DistributionView {
                head,
                conflict: None,
            };
            let key = snapshot.set_id().to_bytes().to_vec();
            let value = view.to_bytes().unwrap();
            write_value(&self.handle, DISTRIBUTION_KEYSPACE, key, value).await;
        }

        /// Fences the lower range for a transfer at `epoch`, as its coordinator does.
        async fn fence(&self, epoch: u64) {
            let fence = RangeFence {
                range_id: self.range_id(),
                transfer_id: Ulid::from_parts(epoch, 1),
                epoch,
                since_ms: 0,
                uploads_open: false,
            };
            // The coordinator and its copy replica held the range's bytes at the fence.
            let change = FenceChange::Range { fence, copies: 2 };
            let update = UpdateFenceOperation::new(self.record.set_id(), change);
            drive(update, &self.context).await.unwrap();
        }

        /// Takes the lower range, as a new copy when `fills` names one.
        async fn admit(&self, fills: Vec<RangeFill>) -> Result<SignedStatement, AdmitError> {
            let config = AdmitConfig {
                fills,
                ..self.admission.clone()
            };
            admit_member(&self.handle, config).await
        }

        /// One reclaim pass of `budget` pages while the record gives the lower range away.
        async fn reclaim(&self, budget: usize) -> Left {
            let away = self.away();
            let scope = SetScope {
                realm_id: realm(),
                local: secret(1).public(),
                set_id: away.set_id(),
                member: away.member(member(1)).unwrap().clone(),
                binding: Some(binding(&self.record, 1, 5)),
                snapshot: away,
            };
            let reclaim = ReclaimOperation::new(scope, budget);
            drive(reclaim, &self.context).await.unwrap().left
        }
    }

    #[tokio::test]
    async fn removal_survives_deletion() {
        // Member 1 was removed while its node was off, then the whole set was deleted. Back
        // again, the node releases the bucket with its data instead of deleting it.
        use crate::distribution::test_store::get;
        use aruna_core::structs::storage::distribution::request::{
            DistributionRequest as Request, next_snapshot,
        };
        let node = Returning::new().await;
        let step = |head: &DistributionSnapshot, request| {
            next_snapshot(realm(), Some(head), &request).unwrap()
        };
        let member_id = member(1);
        let left = step(&node.away(), Request::Leave { member_id });
        let members = (left.config.members.iter())
            .map(|member| (member.member_id, member.incarnation.unwrap()))
            .collect();
        let prepared = step(&left, Request::DeletePrepare { members });
        let set_id = prepared.set_id();
        let deletion = prepared.lifecycle.deletion.as_ref().unwrap();
        let deletion = deletion.identity(set_id);
        let statement = Statement::lifecycle(
            realm(),
            set_id,
            prepared.member(member(2)).unwrap(),
            &deletion,
            StatementKind::DeleteFenced { deletion },
        );
        let fenced = Request::Statement(Box::new(statement.sign(&secret(2))));
        let committed = step(&prepared, fenced);
        assert!(committed.lifecycle.deletion.as_ref().unwrap().committed);

        node.install(&committed).await;
        let ids = (realm(), secret(1).public());
        // The first pass releases the bucket, the next one finds nothing left to do.
        for left in [Left::Waiting, Left::Settled] {
            let work = SetWorkOperation::new(ids, set_id, 64, BTreeMap::new());
            let worked = drive(work, &node.context).await.unwrap();
            assert_eq!(worked.left, left);
        }
        let row = get(&node.handle, S3_BUCKET_KEYSPACE, b"spire".to_vec()).await;
        let kept = BucketInfo::from_bytes(&row.expect("the bucket stays")).unwrap();
        assert_eq!(kept.distribution, None);
    }

    #[tokio::test]
    async fn split_admission_counts() {
        // An admission that names the children of a range this node has not split yet waits;
        // after the local split it opens nothing, a version arriving during the child rebuilds
        // counts once, and a fresh copy of the child reaches the watermark of its inherited epoch.
        use crate::distribution::rebuild::{RebuildConfig, RebuildOperation, RebuildOutcome};
        use crate::distribution::split::{SplitConfig, SplitOperation};
        use crate::distribution::test_store::{account, apply, counters, write, write_change};
        use crate::distribution::{inventory::InventoryUpdate, test_store::install};
        use aruna_core::structs::storage::distribution::capacity::RangeSize;
        let node = Returning::new().await;
        node.install(&node.record).await;
        let set_id = node.record.set_id();
        let parent = node.record.config.ranges[0].clone();
        install(&node.handle, set_id, std::slice::from_ref(&parent)).await;
        let mut first = write_change(set_id, "a", 1, 1);
        first.added[0].epoch = OriginalEpoch(7);
        assert!(
            apply(&node.handle, InventoryUpdate::new(first))
                .await
                .unwrap()
        );
        for (key, seed, size) in [("h", 2, 2), ("k", 3, 4)] {
            assert!(
                apply(&node.handle, write(set_id, key, seed, size))
                    .await
                    .unwrap()
            );
        }
        let (split, _) = crate::distribution::test_record::split_lower(1, "g");
        let ranges: Vec<KeyRange> = (split.held_ranges(member(1)).into_iter())
            .cloned()
            .collect();
        let size = |range: &KeyRange| RangeSize {
            range_id: range.range_id,
            ..RangeSize::default()
        };
        let config = AdmitConfig {
            sizes: ranges.iter().map(size).collect(),
            ancestors: (ranges.iter())
                .map(|range| (range.range_id, lineage(Some(&split), range).split_off(1)))
                .collect(),
            ranges: ranges.clone(),
            ..node.admission.clone()
        };
        let retired = split.retired_range(parent.range_id).unwrap().clone();
        let (left, right) = (retired.lower_id, retired.upper_id);
        let waiting = admit_member(&node.handle, config.clone()).await;
        assert_eq!(
            waiting,
            Err(AdmitError::Reclaiming(left)),
            "the parent is not split here"
        );

        let split_here = SplitOperation::new(SplitConfig {
            set_id,
            range_id: parent.range_id,
            split_key: retired.split_key.clone(),
            left,
            right,
        });
        drive(split_here, &node.context).await.unwrap();
        let before = account(&node.handle, set_id, right).await;
        admit_member(&node.handle, config).await.unwrap();
        assert_eq!(
            account(&node.handle, set_id, right).await,
            before,
            "nothing reopens"
        );
        assert!(apply(&node.handle, write(set_id, "j", 4, 8)).await.unwrap());

        let rebuild = |range_id| {
            let config = RebuildConfig {
                set_id,
                range_id,
                page_rows: 2,
                page_bytes: 1 << 20,
                max_pages: 100,
                group_id: None,
            };
            drive(RebuildOperation::new(config), &node.context)
        };
        assert_eq!(rebuild(left).await, Ok(RebuildOutcome::Waiting));
        assert_eq!(rebuild(right).await, Ok(RebuildOutcome::Done));
        let child = account(&node.handle, set_id, right).await.unwrap();
        let Charge::Active(generation) = child.charge else {
            panic!("the child is active");
        };
        let held = counters(&node.handle, generation_key(set_id, right, generation)).await;
        assert_eq!(
            (held.versions, held.logical_bytes),
            (3, 14),
            "each version counts once"
        );
        assert_eq!(
            held.max_epoch,
            OriginalEpoch(7),
            "the child inherits the parent's epoch"
        );
        let fresh = RangeCounters {
            versions: 3,
            logical_bytes: 14,
            max_epoch: OriginalEpoch(1),
            ..RangeCounters::default()
        };
        let watermark = Watermark {
            versions: held.versions,
            delete_markers: held.delete_markers,
            max_epoch: held.max_epoch.0,
        };
        assert!(
            watermark.reached_by(&fresh),
            "a fresh copy of the child can take over"
        );
    }

    /// Runs an admission on `handle`; node 1 signs its statement.
    async fn admit_member(
        handle: &aruna_storage::storage::handle::StorageHandle,
        config: AdmitConfig,
    ) -> Result<SignedStatement, AdmitError> {
        use crate::distribution::admit::AdmitOperation;
        use crate::distribution::test_store::send;
        use aruna_core::calls::CallRun;
        use aruna_core::effects::{Effect, NetEffect};
        use aruna_core::events::{Event, NetEvent, StatementSignEvent};
        let mut run = CallRun::new(AdmitOperation::new(config));
        let mut queue: VecDeque<Effect> = run.start().into_iter().collect();
        while let Some(effect) = queue.pop_front() {
            let event = match effect {
                Effect::Net(NetEffect::StatementSign(claim)) => {
                    let signed = claim.statement.sign(&secret(1));
                    let reply = StatementSignEvent::Signed(Box::new(signed));
                    Event::Net(NetEvent::StatementSign(reply))
                }
                effect => send(handle, effect).await,
            };
            // The abort of a failed run is answered by nobody: the run is over.
            if !run.is_complete() {
                queue.extend(run.step(event));
            }
        }
        run.finalize()
    }

    #[tokio::test]
    async fn replaced_member_departs() {
        // A join replaced this node's member 3 before its bucket was released.
        use crate::distribution::test_record::{realm, replicated, secret};
        use crate::distribution::test_store::{context, get, open};
        use aruna_core::structs::storage::distribution::snapshot::{
            DistributionView, SignedSnapshot, Tombstone,
        };
        let (mut snapshot, _) = replicated(true, 1);
        let set_id = snapshot.set_id();
        snapshot.tombstones.push(Tombstone {
            member_id: Ulid::from_bytes([3; 16]),
            incarnation: 5,
        });
        let view = DistributionView {
            head: SignedSnapshot::sign(snapshot.clone(), realm(), &secret(1)).unwrap(),
            conflict: None,
        };
        let (_dir, handle) = open();
        aruna_runner::testing::write_value(
            &handle,
            aruna_core::keyspaces::DISTRIBUTION_KEYSPACE,
            set_id.to_bytes().to_vec(),
            view.to_bytes().unwrap(),
        )
        .await;
        let left = DistributionBinding {
            member_id: Ulid::from_bytes([3; 16]),
            ..crate::distribution::test_record::binding(&snapshot, 2, 5)
        };
        let info = BucketInfo {
            group_id: snapshot.config.owner_group,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: aruna_core::structs::storage::format::Compression::Off,
            distribution: Some(left),
        };
        let account = account_key(set_id, snapshot.config.ranges[0].range_id);
        for (space, key, value) in [
            (
                S3_BUCKET_KEYSPACE,
                b"spire".to_vec(),
                info.to_bytes().unwrap(),
            ),
            (RANGE_ACCOUNT_KEYSPACE, account.clone(), vec![1]),
        ] {
            let write = StorageEffect::Write {
                key_space: space,
                key: key.into(),
                value: value.into(),
                txn_id: None,
            };
            handle.send_storage_effect(write).await;
        }
        let context = Arc::new(context(&handle));
        let ids = (realm(), secret(2).public());
        let work = SetWorkOperation::new(ids, set_id, 64, BTreeMap::new());
        let worked = drive(work, &context).await.unwrap();
        assert_eq!(worked.left, Left::Waiting);
        let stored = get(&handle, S3_BUCKET_KEYSPACE, b"spire".to_vec())
            .await
            .unwrap();
        assert_eq!(BucketInfo::from_bytes(&stored).unwrap().distribution, None);
        assert_eq!(get(&handle, RANGE_ACCOUNT_KEYSPACE, account).await, None);
        let fence = get(
            &handle,
            DISTRIBUTION_FENCE_KEYSPACE,
            LocalFence::key(set_id),
        )
        .await;
        assert_eq!(fence, None, "the new member starts without the old fence");
    }

    #[tokio::test]
    async fn drops_settled_imports() {
        // A former coordinator drops the imports it kept for a transfer no longer open only.
        use crate::distribution::imports::KeepResumeOperation;
        use crate::distribution::test_record::{binding, member, realm, replicated, secret};
        use crate::distribution::test_store::{context, get, open};
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
        use aruna_core::structs::storage::distribution::fence::RangeFence;
        use aruna_core::structs::storage::distribution::request::TransferRole;
        use aruna_core::structs::storage::distribution::snapshot::{
            DistributionView, SignedSnapshot,
        };
        let (mut snapshot, _) = replicated(true, 1);
        let set_id = snapshot.set_id();
        let ranges = [0, 1].map(|index| snapshot.config.ranges[index].range_id);
        let (settled, open_id) = (Ulid::from_bytes([61; 16]), Ulid::from_bytes([62; 16]));
        snapshot.lifecycle.transfers.push(OpenTransfer {
            transfer_id: open_id,
            range_id: ranges[1],
            from: member(2),
            to: member(1),
            epoch: 2,
            role: TransferRole::Replica,
            fenced: None,
            completed: None,
        });
        let view = DistributionView {
            head: SignedSnapshot::sign(snapshot.clone(), realm(), &secret(1)).unwrap(),
            conflict: None,
        };
        let (_dir, handle) = open();
        aruna_runner::testing::write_value(
            &handle,
            aruna_core::keyspaces::DISTRIBUTION_KEYSPACE,
            set_id.to_bytes().to_vec(),
            view.to_bytes().unwrap(),
        )
        .await;
        let info = BucketInfo {
            group_id: snapshot.config.owner_group,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: aruna_core::structs::storage::format::Compression::Off,
            distribution: Some(binding(&snapshot, 1, 5)),
        };
        let mut fence = LocalFence::default();
        for (range_id, transfer_id) in [(ranges[0], settled), (ranges[1], open_id)] {
            fence.fence_range(RangeFence {
                range_id,
                transfer_id,
                epoch: 1,
                since_ms: 0,
                uploads_open: false,
            });
        }
        for (space, key, value) in [
            (S3_BUCKET_KEYSPACE, b"spire".to_vec(), info.to_bytes()),
            (
                DISTRIBUTION_FENCE_KEYSPACE,
                LocalFence::key(set_id),
                fence.to_bytes(),
            ),
        ] {
            let write = StorageEffect::Write {
                key_space: space,
                key: key.into(),
                value: value.unwrap().into(),
                txn_id: None,
            };
            handle.send_storage_effect(write).await;
        }
        let context = Arc::new(context(&handle));
        for transfer_id in [settled, open_id] {
            let keep = KeepResumeOperation::new("spire", transfer_id);
            drive(keep, &context).await.unwrap();
        }
        let ids = (realm(), secret(1).public());
        let work = SetWorkOperation::new(ids, set_id, 64, BTreeMap::new());
        let worked = drive(work, &context).await.unwrap();
        assert_eq!(worked.left, Left::Waiting);
        let jobs = |id: Ulid| [b"import_jobs/".as_slice(), &id.to_bytes()].concat();
        let kept = get(&handle, NODE_STATE_KEYSPACE, jobs(settled)).await;
        assert_eq!(kept, None, "a transfer no longer open keeps no imports");
        let kept = get(&handle, NODE_STATE_KEYSPACE, jobs(open_id)).await;
        assert!(kept.is_some(), "an open transfer keeps its imports");
    }

    #[tokio::test]
    async fn newer_marker_survives() {
        // A pass settles the lifecycle marker it read. A newer revision that sync installed
        // meanwhile tags its own marker, which the settle leaves for the next pass.
        use crate::distribution::test_store::{context, get, open};
        use aruna_core::calls::ChildOutcome;
        let lifecycle = |head: &DistributionSnapshot| {
            let markers = head.markers().into_iter();
            let mut rows = markers.filter(|(space, ..)| *space == DISTRIBUTION_LIFECYCLE_KEYSPACE);
            rows.next().map(|(_, key, tag)| (key, tag)).unwrap()
        };
        let (mut head, _) = record(true);
        head.config.members[1].state = MemberState::Leaving;
        let (key, seen) = lifecycle(&head);
        let local = secret(1).public();
        let mut pass = TendLifecycleOperation::new(realm(), local, LifecycleCursors::default());
        assert!(matches!(pass.first(), Ok(Next::Call(_))));
        let rows = vec![(Key::from(key.clone()), Value::from(seen.clone()))];
        let sync = pass.next(IoResult::Page { rows, next: None });
        assert_eq!(sync, Ok(Next::Call(outside_call(IoCall::Sync))));
        let work = pass.next(IoResult::Done);
        assert!(matches!(work, Ok(Next::Call(IoCall::Child(_)))));
        let settled = Worked {
            left: Left::Settled,
            budget: PURGE_PAGES,
            sweeps: BTreeMap::new(),
        };
        let answer = IoResult::Child(ChildOutcome::new(Ok::<_, PurgeError>(settled)));
        let space = DISTRIBUTION_LIFECYCLE_KEYSPACE;
        let settle = SettleRowsOperation::delete(space, key.clone(), seen.clone());
        assert_eq!(pass.next(answer), Ok(Next::Call(IoCall::child(settle))));
        // Sync installs the next revision, which still has lifecycle work, before the settle.
        head.number += 1;
        let (_, newer) = lifecycle(&head);
        let (_dir, handle) = open();
        aruna_runner::testing::write_value(&handle, space, key.clone(), newer.clone()).await;
        let settle = SettleRowsOperation::delete(space, key.clone(), seen);
        drive(settle, &context(&handle)).await.unwrap();
        let stored = get(&handle, space, key).await;
        assert_eq!(stored, Some(newer), "the newer marker stays");
    }

    #[tokio::test]
    async fn settling_keeps_newer() {
        // A marker rewritten by a newer record after the pass read it stays.
        let (_dir, storage_handle) = crate::distribution::test_store::open();
        let context = aruna_runner::driver::DriverContext {
            storage_handle,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        };
        let space = DISTRIBUTION_LIFECYCLE_KEYSPACE;
        let key = [1u8; 16];
        let put = |revision: u64| StorageEffect::Write {
            key_space: space,
            key: key.to_vec().into(),
            value: revision.to_be_bytes().to_vec().into(),
            txn_id: None,
        };
        context.storage_handle.send_storage_effect(put(8)).await;
        let settle = |seen: u64| {
            SettleRowsOperation::delete(space, key.to_vec(), seen.to_be_bytes().to_vec())
        };
        let read = || ReadRowOperation {
            key_space: space,
            key: key.to_vec(),
        };
        drive(settle(7), &context).await.unwrap();
        let kept = drive(read(), &context).await.unwrap();
        assert!(kept.is_some(), "a newer marker stays");
        drive(settle(8), &context).await.unwrap();
        assert_eq!(drive(read(), &context).await.unwrap(), None);
    }

    /// Member 2 taking the first range over, once the fence of member 1 named it empty.
    fn taking(sweep: Option<Sweep>) -> TakeOverOperation {
        use aruna_core::structs::storage::distribution::request::TransferRole;
        let (snapshot, _) = crate::distribution::test_record::replicated(true, 1);
        let open = OpenTransfer {
            transfer_id: Ulid::from_bytes([61; 16]),
            range_id: snapshot.config.ranges[0].range_id,
            from: member(1),
            to: member(2),
            epoch: 2,
            role: TransferRole::Replica,
            fenced: Some([7; 32]),
            completed: None,
        };
        let scope = SetScope {
            realm_id: realm(),
            local: secret(2).public(),
            set_id: snapshot.set_id(),
            member: snapshot.member(member(2)).unwrap().clone(),
            binding: Some(binding(&snapshot, 2, 5)),
            snapshot,
        };
        let watermark = postcard::to_allocvec(&Watermark::default()).unwrap();
        let mut take = TakeOverOperation::new(scope, open, 1, sweep);
        take.fenced = Some(([7; 32], watermark, None));
        take
    }

    #[test]
    fn finished_check_kept() {
        // Once the sources answered, a later pass of the same transfer completes without asking.
        let counters = Some(RangeCounters::default());
        let mut take = taking(None);
        let config = take.scope.snapshot.config.clone();
        let ids = (take.scope.set_id, config.owner_group);
        let check = RootsCheckOperation::new(ids, "spire", &config.ranges[0], None);
        let asked = take.counted(counters);
        assert_eq!(asked, Ok(Next::Call(IoCall::child(check))));
        let stated = take.checked(RootsOutcome::Readable);
        assert_eq!(take.step, TakeStep::State);
        let Ok(Next::Done(mut left)) = take.waiting() else {
            panic!("a stated completion waits for its activation");
        };
        let kept = left.sweeps.remove(&take.open.transfer_id);
        assert!(kept.as_ref().is_some_and(|sweep| sweep.readable));
        assert_eq!(taking(kept).counted(counters), stated);
    }

    #[test]
    fn imports_precede_check() {
        // Handed imports may bring the connector the check needs, so they are fetched first.
        let jobs = vec![JobId::from_bytes([5; 16])];
        let fetching = || {
            let mut take = taking(None);
            let named = take.fenced.as_mut().unwrap();
            named.2 = Some(postcard::to_allocvec(&jobs).unwrap());
            let range = (take.scope.set_id, take.open.range_id, take.open.transfer_id);
            let (local, from) = (secret(2).public(), secret(1).public());
            let fetch = FetchImportsOperation::new(range, local, from, jobs.clone());
            let asked = take.counted(Some(RangeCounters::default()));
            assert_eq!(asked, Ok(Next::Call(IoCall::child(fetch))));
            take
        };
        let fetched = |all: bool| {
            let outcome = Ok::<_, ImportError>(all);
            IoResult::Child(aruna_core::calls::ChildOutcome::new(outcome))
        };
        let mut take = fetching();
        assert!(matches!(
            take.next(fetched(true)),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert_eq!(take.step, TakeStep::Roots);
        let waits = fetching().next(fetched(false));
        assert_eq!(waits, Ok(worked(Left::Waiting, 1)));
    }

    #[test]
    fn refused_check_waits() {
        // A refused check completes nothing and starts over; an unfinished one goes on.
        let refused = taking(None).checked(RootsOutcome::Refused("gone".to_string()));
        assert_eq!(refused, Ok(worked(Left::Waiting, 1)));
        let sweep = Sweep {
            after: Some(vec![1]),
            ..Sweep::default()
        };
        let unfinished = taking(None).checked(RootsOutcome::Continue(sweep.clone()));
        let Ok(Next::Done(left)) = unfinished else {
            panic!("an unfinished check completes nothing");
        };
        assert_eq!(left.sweeps.into_values().collect::<Vec<_>>(), vec![sweep]);
    }

    #[test]
    fn closed_transfer_forgotten() {
        // A set whose work names no open transfer keeps no sweep in memory.
        let set_id = Ulid::from_bytes([1; 16]);
        let sweeps = BTreeMap::from([(set_id, Sweep::default())]);
        let cursors = LifecycleCursors {
            sweeps: BTreeMap::from([(set_id, sweeps)]),
            ..LifecycleCursors::default()
        };
        let mut pass = TendLifecycleOperation::new(realm(), secret(1).public(), cursors);
        pass.current = Some((Vec::new(), Vec::new(), set_id));
        let left = Worked {
            left: Left::Waiting,
            budget: 1,
            sweeps: BTreeMap::new(),
        };
        let Ok(Next::Done(done)) = pass.set_worked(Ok(left)) else {
            panic!("the last set ends the pass");
        };
        assert_eq!(done.cursors, LifecycleCursors::default());
    }

    // A fence whose sync failed or was cut off reads as unchanged later, so the first pass after a
    // start or a failure syncs before it states anything, and the passes after it do not.
    #[test]
    fn unsynced_fence_unstated() {
        let set_id = Ulid::from_bytes([1; 16]);
        let ids = (realm(), secret(1).public());
        let begin = |cursors| {
            let mut pass = TendLifecycleOperation::new(ids.0, ids.1, cursors);
            pass.first().unwrap();
            let rows = vec![(Key::from(set_id.to_bytes().to_vec()), Value::from(vec![1]))];
            let turn = pass.next(IoResult::Page { rows, next: None });
            (pass, turn)
        };
        let sync = || Ok(Next::Call(outside_call(IoCall::Sync)));
        let answer = |result: Result<IoResult, IoError>| {
            IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
        };

        let (mut refused, turn) = begin(LifecycleCursors::default());
        assert_eq!(turn, sync());
        let Ok(Next::Done(pass)) = refused.next(answer(Err(IoError::Unfinished))) else {
            panic!("a failed sync ends the pass before any set");
        };
        assert_eq!(pass.poll, Some(LIFECYCLE_POLL));
        assert_eq!(pass.cursors, LifecycleCursors::default());

        let (mut first, turn) = begin(pass.cursors);
        assert_eq!(turn, sync());
        first.next(answer(Ok(IoResult::Done))).unwrap();
        let waiting = Worked {
            left: Left::Waiting,
            budget: PURGE_PAGES,
            sweeps: BTreeMap::new(),
        };
        let Ok(Next::Done(pass)) = first.set_worked(Ok(waiting)) else {
            panic!("the last set ends the pass");
        };

        let (mut second, turn) = begin(pass.cursors);
        assert_ne!(turn, sync(), "nothing is unsynced after a good pass");
        assert_eq!(second.step, PassStep::Set);
        let Ok(Next::Done(pass)) = second.set_worked(Err(failed("sync failed"))) else {
            panic!("the last set ends the pass");
        };
        assert_eq!(begin(pass.cursors).1, sync());
    }

    #[test]
    fn read_failure_retries() {
        // Only a missing bucket clears the set; a failed read retries instead.
        let set_id = Ulid::from_bytes([1; 16]);
        let gone = set_binding(set_id, Err(GetBucketError::NotFound));
        assert_eq!(gone, Ok(None));
        let failed = set_binding(set_id, Err(GetBucketError::Incomplete));
        assert!(failed.is_err(), "a failed read is not an absent bucket");
    }

    #[test]
    fn completion_awaits_counts() {
        // The new coordinator completes only once its copy holds what the fenced range held.
        let fenced = RangeCounters {
            versions: 5,
            delete_markers: 2,
            max_epoch: OriginalEpoch(3),
            ..RangeCounters::default()
        };
        let watermark = Watermark::of(&fenced);
        assert!(watermark.reached_by(&fenced));
        let behind = RangeCounters {
            delete_markers: 1,
            ..fenced
        };
        assert!(!watermark.reached_by(&behind));
        let older = RangeCounters {
            versions: 6,
            max_epoch: OriginalEpoch(2),
            ..fenced
        };
        assert!(
            !watermark.reached_by(&older),
            "a copy that holds more than the range still compares epochs"
        );
        assert!(watermark.below(4) && !watermark.below(3));
        let bytes = postcard::to_allocvec(&watermark).unwrap();
        assert_eq!(
            postcard::from_bytes::<Watermark>(&bytes).unwrap(),
            watermark
        );
    }

    #[test]
    fn inherited_epoch_completes() {
        // An empty split child carries its parent's epoch; a copy taken back fresh counts none.
        let child = RangeCounters {
            max_epoch: OriginalEpoch(7),
            ..RangeCounters::default()
        };
        let watermark = Watermark::of(&child);
        assert!(watermark.reached_by(&RangeCounters::default()));
        let lower = RangeCounters {
            versions: 2,
            delete_markers: 1,
            max_epoch: OriginalEpoch(3),
            ..RangeCounters::default()
        };
        let inherited = Watermark {
            max_epoch: 7,
            ..Watermark::of(&lower)
        };
        assert!(
            inherited.reached_by(&lower),
            "versions of lower epochs only"
        );
        let short = RangeCounters {
            versions: 1,
            ..lower
        };
        assert!(!inherited.reached_by(&short));
    }
}
