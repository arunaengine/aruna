//! Works on the sets that name catching-up members or new range copies, within the drain's page
//! budget; a coordinator whose walks all ended states the catch-up to the record's publisher.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent, StatementSignEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{BOOTSTRAP_KEYSPACE, CATCH_UP_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::SettleRowsOperation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::distribution::bootstrap::{BootstrapCursor, bootstrap_key};
use aruna_core::structs::storage::distribution::snapshot::{
    DistributionSnapshot, DistributionView, RangeFill,
};
use aruna_core::structs::storage::distribution::statement::{Statement, StatementClaim};
use aruna_core::structs::storage::distribution::{DistributionMember, KeyRange};
use aruna_core::types::{Key, Value};
use tracing::{debug, warn};
use ulid::Ulid;

use super::bootstrap::{
    BootstrapError, BootstrapPage, ClearCursorsOperation, PAGE_ROWS, PageConfig, PageProgress,
    ReadCursorOperation,
};
use super::members::{ReadRecordOperation, RecordError};
use super::queue::BlobQueueError;
use crate::distribution::submit::SubmitOperation;
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::structs::storage::distribution::request::PublishRefusal;
use aruna_core::structs::storage::replication_queue::schedule_blob_drain;

/// Sets and pages one drain works on at most.
const SET_BATCH: usize = 16;
const PAGE_BUDGET: usize = 8;

/// Rows one drain deletes at most while it clears the cursors of a settled set.
const CLEAR_BATCH: usize = 1024;

/// How soon the drain looks again while a bootstrap waits for its jobs.
pub const BOOTSTRAP_POLL: Duration = Duration::from_secs(5);

/// The ranges walks of a set and member continue at next.
type Turns = Vec<((Ulid, Ulid), usize)>;

type Turn<T> = Result<Next<T>, BlobQueueError>;
/// What a walk leaves: its outcome and the page budget still unused.
type Walked = (Outcome, usize, Turns);
/// Whether a bootstrap still waits, and where the next drain goes on.
pub type Waited = (bool, CatchUpCursors);

/// Where the next drain goes on, kept by the input between drains; a restart begins anew.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatchUpCursors {
    /// The set after which the next drain continues.
    pub set_after: Option<Vec<u8>>,
    /// The range each walk of a set and member continues at, so later ranges get their turn.
    pub turns: HashMap<(Ulid, Ulid), usize>,
}

/// Whether any set still waits for its bootstrap here.
#[derive(Debug, PartialEq)]
pub struct BootstrapWaitingOperation;

impl Operation for BootstrapWaitingOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        Ok(Next::Call(catch_up_page(None, 1)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        Ok(Next::Done(!result.page()?.0.is_empty()))
    }
}

/// Wakes the replication drain when a set waits for its bootstrap.
#[derive(Debug, Default, PartialEq)]
pub struct WakeBootstrapOperation {
    waking: bool,
}

impl Operation for WakeBootstrapOperation {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        Ok(Next::Call(IoCall::child(BootstrapWaitingOperation)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        if self.waking {
            result.event()?;
            return Ok(Next::Done(()));
        }
        if !result.child::<bool, IoError>()?.unwrap_or(false) {
            return Ok(Next::Done(()));
        }
        self.waking = true;
        Ok(Next::Call(schedule_blob_drain().into()))
    }
}

/// Works on the sets that name catching-up members, within the drain's page budget. Outputs
/// whether some bootstrap still waits, so the drain looks again soon.
#[derive(Debug, PartialEq)]
pub struct ProcessBootstrapOperation {
    serving: Option<(NodeId, RealmId)>,
    cursors: CatchUpCursors,
    budget: usize,
    waiting: bool,
    rows: VecDeque<(Key, Value)>,
    step: DrainStep,
}

#[derive(Debug, PartialEq)]
enum DrainStep {
    Page,
    Dropped,
    Walk(Key, Value, Ulid),
    Settled,
}

impl Operation for ProcessBootstrapOperation {
    type Output = Waited;
    type Error = BlobQueueError;

    /// Only rows without a readable set id go directly, and no writer uses such a key.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn<Waited> {
        if self.serving.is_none() {
            return self.done(false);
        }
        // Sets after the last batch come next, so waiting sets never starve later ones.
        let after = self.cursors.set_after.clone();
        Ok(Next::Call(catch_up_page(after, SET_BATCH)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Waited> {
        match std::mem::replace(&mut self.step, DrainStep::Dropped) {
            DrainStep::Page => {
                let (rows, _) = result.page()?;
                let next = (rows.len() == SET_BATCH)
                    .then(|| rows.last().map(|(key, _)| key.to_vec()))
                    .flatten();
                // A pass that stopped short of the end looks again soon.
                self.waiting |= next.is_some();
                self.cursors.set_after = next;
                self.rows = rows.into();
                self.next_set()
            }
            DrainStep::Dropped => {
                result.done()?;
                self.next_set()
            }
            DrainStep::Walk(key, seen, set_id) => {
                match result.child::<Walked, BlobQueueError>()? {
                    Ok((outcome, budget, turns)) => {
                        self.budget = budget;
                        self.cursors.turns.extend(turns);
                        match outcome {
                            Outcome::Settled => {
                                let settle =
                                    SettleRowsOperation::delete(CATCH_UP_KEYSPACE, key, seen);
                                self.step = DrainStep::Settled;
                                return Ok(Next::Call(IoCall::child(settle)));
                            }
                            Outcome::Waiting => self.waiting = true,
                            Outcome::Stated => {}
                        }
                    }
                    Err(error) => {
                        warn!(%set_id, %error, "Distributed bucket bootstrap failed; retrying");
                        self.waiting = true;
                    }
                }
                self.next_set()
            }
            DrainStep::Settled => {
                (result.child::<(), IoError>()?).map_err(failed)?;
                self.next_set()
            }
        }
    }
}

impl ProcessBootstrapOperation {
    pub fn new(serving: Option<(NodeId, RealmId)>, cursors: CatchUpCursors) -> Self {
        Self {
            serving,
            cursors,
            budget: PAGE_BUDGET,
            waiting: false,
            rows: VecDeque::new(),
            step: DrainStep::Page,
        }
    }

    fn done(&mut self, waiting: bool) -> Turn<Waited> {
        Ok(Next::Done((waiting, std::mem::take(&mut self.cursors))))
    }

    fn next_set(&mut self) -> Turn<Waited> {
        let Some((key, seen)) = self.rows.pop_front() else {
            return self.done(self.waiting);
        };
        let set_id = <[u8; 16]>::try_from(&key[..]).map(Ulid::from_bytes);
        let (Ok(set_id), Some((local, realm_id))) = (set_id, self.serving) else {
            self.step = DrainStep::Dropped;
            let row = (CATCH_UP_KEYSPACE, key);
            return Ok(Next::Call(IoCall::Delete(vec![row])));
        };
        let walk = SetWalk {
            realm_id,
            local,
            set_id,
        };
        let turns = self.cursors.turns.clone();
        let run = SetWalkOperation::new(walk, self.serving, self.budget, turns);
        self.step = DrainStep::Walk(key, seen, set_id);
        Ok(Next::Call(IoCall::child(run)))
    }
}

/// Runs the walks of one set: the members catching up and the new range copies.
#[derive(Debug, PartialEq)]
struct SetWalkOperation {
    walk: SetWalk,
    serving: Option<(NodeId, RealmId)>,
    budget: usize,
    /// Where each member walk starts, and where the walks of this run go on next.
    turns: HashMap<(Ulid, Ulid), usize>,
    moved: Turns,
    step: SetStep,
    scope: Option<Arc<WalkScope>>,
    targets: VecDeque<DistributionMember>,
    fills: VecDeque<RangeFill>,
    outcome: Outcome,
}

#[derive(Debug, PartialEq)]
enum SetStep {
    Record,
    Bucket,
    Departed,
    Clear,
    Part,
}

impl Operation for SetWalkOperation {
    type Output = Walked;
    type Error = BlobQueueError;

    fn first(&mut self) -> Turn<Walked> {
        let read = ReadRecordOperation::new(self.walk.set_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Walked> {
        match self.step {
            SetStep::Record => {
                let view = result.child::<Option<DistributionView>, RecordError>()?;
                self.record_read(view.map_err(failed)?)
            }
            SetStep::Bucket => self.bucket_read(result.child()?),
            SetStep::Departed => {
                (result.child::<bool, BootstrapError>()?).map_err(failed)?;
                self.next_part()
            }
            SetStep::Clear => {
                let all_read = (result.child::<bool, BootstrapError>()?).map_err(failed)?;
                let outcome = match all_read {
                    true => Outcome::Settled,
                    false => Outcome::Waiting,
                };
                Ok(Next::Done((
                    outcome,
                    self.budget,
                    std::mem::take(&mut self.moved),
                )))
            }
            SetStep::Part => {
                let (outcome, budget, moved) = result.child::<Walked, BlobQueueError>()??;
                self.outcome = self.outcome.and(outcome);
                self.budget = budget;
                self.moved.extend(moved);
                self.next_part()
            }
        }
    }
}

impl SetWalkOperation {
    fn new(
        walk: SetWalk,
        serving: Option<(NodeId, RealmId)>,
        budget: usize,
        turns: HashMap<(Ulid, Ulid), usize>,
    ) -> Self {
        Self {
            walk,
            serving,
            budget,
            turns,
            moved: Vec::new(),
            step: SetStep::Record,
            scope: None,
            targets: VecDeque::new(),
            fills: VecDeque::new(),
            outcome: Outcome::Settled,
        }
    }

    /// Deletes the set's cursors in bounded batches; settled once none is left.
    fn clear(&mut self) -> Turn<Walked> {
        self.step = SetStep::Clear;
        let clear = ClearCursorsOperation::new(self.walk.set_id, None, CLEAR_BATCH);
        Ok(Next::Call(IoCall::child(clear)))
    }

    fn record_read(&mut self, view: Option<DistributionView>) -> Turn<Walked> {
        let Some(view) = view else {
            return Ok(Next::Done((Outcome::Settled, self.budget, Vec::new())));
        };
        let snapshot = view.head.snapshot;
        let members = &snapshot.config.members;
        let Some(local) = members
            .iter()
            .find(|m| m.node_id == self.walk.local)
            .cloned()
        else {
            return self.clear();
        };
        let targets: VecDeque<_> = snapshot.catching_up().into_iter().cloned().collect();
        let deleting = snapshot.lifecycle.deletion.is_some();
        let fills: VecDeque<_> = (snapshot.lifecycle.fills.iter())
            .filter(|_| !deleting)
            .filter(|fill| {
                (snapshot.config.ranges.iter()).any(|range| {
                    range.range_id == fill.range_id && range.coordinator == local.member_id
                })
            })
            .cloned()
            .collect();
        if targets.is_empty() && fills.is_empty() {
            return self.clear();
        }
        // Only the admitted incarnation of this member's bucket publishes.
        let bucket = snapshot.config.bucket.clone();
        (self.targets, self.fills) = (targets, fills);
        self.scope = Some(Arc::new(WalkScope {
            walk: self.walk,
            serving: self.serving,
            snapshot,
            local,
        }));
        self.step = SetStep::Bucket;
        Ok(Next::Call(IoCall::child(GetBucketOperation::new(bucket))))
    }

    fn bucket_read(&mut self, info: Result<BucketInfo, GetBucketError>) -> Turn<Walked> {
        let scope = self.scope.as_ref().ok_or(IoError::Unfinished)?;
        let local = &scope.local;
        let info = match info {
            Ok(info) => Some(info),
            Err(GetBucketError::NotFound) => None,
            // A bucket that could not be read says nothing, so the set stays for the next drain.
            Err(error) => return Err(failed(error)),
        };
        let bound = (info.and_then(|info| info.distribution)).is_some_and(|binding| {
            binding.member_id == local.member_id && local.incarnation == Some(binding.incarnation)
        });
        if !bound {
            return self.clear();
        }
        // The cursors of members no longer walked, such as one that left, go in one batch.
        let walked = (self.targets.iter().map(|target| target.member_id))
            .chain(self.fills.iter().map(|fill| fill.member_id))
            .collect();
        let clear = ClearCursorsOperation::new(self.walk.set_id, Some(walked), CLEAR_BATCH);
        self.step = SetStep::Departed;
        Ok(Next::Call(IoCall::child(clear)))
    }

    fn next_part(&mut self) -> Turn<Walked> {
        let scope = self.scope.clone().ok_or(IoError::Unfinished)?;
        self.step = SetStep::Part;
        if let Some(target) = self.targets.pop_front() {
            let walked = (self.walk.set_id, target.member_id);
            let start = self.turns.get(&walked).copied().unwrap_or(0);
            let walk = WalkMemberOperation::new(scope, target, self.budget, start);
            return Ok(Next::Call(IoCall::child(walk)));
        }
        if let Some(fill) = self.fills.pop_front() {
            let fill = FillRangeOperation::new(scope, fill, self.budget);
            return Ok(Next::Call(IoCall::child(fill)));
        }
        Ok(Next::Done((
            self.outcome,
            self.budget,
            std::mem::take(&mut self.moved),
        )))
    }
}

/// Walks one range for its new copy; when the walk ended, states the copy filled.
#[derive(Debug, PartialEq)]
struct FillRangeOperation {
    scope: Arc<WalkScope>,
    fill: RangeFill,
    budget: usize,
    now_ms: u64,
    step: FillStep,
}

#[derive(Debug, PartialEq)]
enum FillStep {
    Cursor,
    Page,
    Hand,
}

impl Operation for FillRangeOperation {
    type Output = Walked;
    type Error = BlobQueueError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<Walked> {
        let snapshot = &self.scope.snapshot;
        let (Some(range), Some(_)) = (self.range(), snapshot.member(self.fill.member_id)) else {
            return Ok(Next::Done((Outcome::Settled, self.budget, Vec::new())));
        };
        // Until its node opened the range, the copy has nowhere to receive versions.
        if !self.fill.admitted {
            return Ok(Next::Done((Outcome::Waiting, self.budget, Vec::new())));
        }
        let key = bootstrap_key(self.scope.walk.set_id, self.fill.member_id, range.range_id);
        Ok(Next::Call(read_cursor(key)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Walked> {
        match self.step {
            FillStep::Cursor => {
                let intent = self.fill.intent();
                let cursor = cursor_answer(result)?.filter(|cursor| cursor.intent == intent);
                if let Some(cursor) = cursor.filter(|cursor| cursor.done) {
                    return self.hand(cursor.watermark);
                }
                if self.budget == 0 {
                    return Ok(Next::Done((Outcome::Waiting, 0, Vec::new())));
                }
                self.budget -= 1;
                let scope = &self.scope;
                let snapshot = &scope.snapshot;
                let target = (snapshot.member(self.fill.member_id)).ok_or(IoError::Unfinished)?;
                let range = self.range().ok_or(IoError::Unfinished)?;
                let page = BootstrapPage::new(PageConfig {
                    realm_id: scope.walk.realm_id,
                    bucket: snapshot.config.bucket.clone(),
                    set_id: scope.walk.set_id,
                    member_id: self.fill.member_id,
                    node_id: target.node_id,
                    intent,
                    range: range.clone(),
                    now_ms: self.now_ms,
                    rows: PAGE_ROWS,
                });
                self.step = FillStep::Page;
                Ok(Next::Call(IoCall::child(page)))
            }
            FillStep::Page => match page_answer(result)? {
                PageProgress::Done { watermark } => self.hand(watermark),
                progress => {
                    self.budget += usize::from(progress == PageProgress::Waiting);
                    Ok(Next::Done((Outcome::Waiting, self.budget, Vec::new())))
                }
            },
            FillStep::Hand => {
                let outcome = result.child::<Outcome, BlobQueueError>()??;
                Ok(Next::Done((outcome, self.budget, Vec::new())))
            }
        }
    }
}

impl FillRangeOperation {
    fn new(scope: Arc<WalkScope>, fill: RangeFill, budget: usize) -> Self {
        Self {
            scope,
            fill,
            budget,
            now_ms: 0,
            step: FillStep::Cursor,
        }
    }

    fn range(&self) -> Option<&KeyRange> {
        let ranges = &self.scope.snapshot.config.ranges;
        ranges
            .iter()
            .find(|range| range.range_id == self.fill.range_id)
    }

    fn hand(&mut self, watermark: u64) -> Turn<Walked> {
        let scope = self.scope.clone();
        let range = self.range().ok_or(IoError::Unfinished)?;
        let walk = scope.walk;
        let statement = Statement::copy_filled(
            walk.realm_id,
            walk.set_id,
            &scope.local,
            &self.fill,
            (range.epoch, watermark),
        );
        let hand = HandStatementOperation::new(scope.clone(), statement, self.fill.member_id);
        self.step = FillStep::Hand;
        Ok(Next::Call(IoCall::child(hand)))
    }
}

/// Walks the ranges this node publishes to a member; when every walk ended, states the
/// catch-up.
#[derive(Debug, PartialEq)]
struct WalkMemberOperation {
    scope: Arc<WalkScope>,
    target: DistributionMember,
    budget: usize,
    /// The range this walk starts at, and the one the next walk starts at.
    start: usize,
    next_turn: Option<usize>,
    now_ms: u64,
    ranges: Vec<KeyRange>,
    order: VecDeque<usize>,
    current: usize,
    watermark: u64,
    /// A range still waits for its jobs, so nothing is stated yet.
    blocked: bool,
    step: MemberStep,
}

#[derive(Debug, PartialEq)]
enum MemberStep {
    Cursor,
    Seed,
    Page,
    Hand,
}

impl Operation for WalkMemberOperation {
    type Output = Walked;
    type Error = BlobQueueError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<Walked> {
        if self.ranges.is_empty() {
            return Ok(Next::Done((Outcome::Settled, self.budget, Vec::new())));
        }
        let first = self.start % self.ranges.len();
        self.order = (first..self.ranges.len()).chain(0..first).collect();
        self.next_range()
    }

    fn next(&mut self, result: IoResult) -> Turn<Walked> {
        match self.step {
            MemberStep::Cursor => {
                let intent = self.target.intent;
                let own = cursor_answer(result)?.filter(|cursor| cursor.intent == intent);
                if own.is_some() {
                    return self.cursor_known(own);
                }
                let range = self.ranges[self.current].clone();
                let seed = SeedChildOperation::new(self.scope.clone(), &self.target, range);
                self.step = MemberStep::Seed;
                Ok(Next::Call(IoCall::child(seed)))
            }
            MemberStep::Seed => {
                let cursor = result.child::<Option<BootstrapCursor>, BlobQueueError>()??;
                self.cursor_known(cursor)
            }
            MemberStep::Page => match page_answer(result)? {
                PageProgress::Done { watermark } => {
                    self.watermark = self.watermark.min(watermark);
                    self.next_range()
                }
                progress => {
                    // A page that waits for its server costs nothing, or no range behind it starts.
                    self.budget += usize::from(progress == PageProgress::Waiting);
                    self.blocked = true;
                    self.next_range()
                }
            },
            MemberStep::Hand => {
                let outcome = result.child::<Outcome, BlobQueueError>()??;
                Ok(Next::Done((outcome, self.budget, self.moved())))
            }
        }
    }
}

impl WalkMemberOperation {
    fn new(scope: Arc<WalkScope>, target: DistributionMember, budget: usize, start: usize) -> Self {
        let local = scope.local.member_id;
        let ranges: Vec<KeyRange> = (scope.snapshot)
            .catch_up_ranges(local, target.member_id)
            .into_iter()
            .cloned()
            .collect();
        Self {
            scope,
            target,
            budget,
            start,
            next_turn: None,
            now_ms: 0,
            ranges,
            order: VecDeque::new(),
            current: 0,
            watermark: u64::MAX,
            blocked: false,
            step: MemberStep::Cursor,
        }
    }

    fn turns(&self) -> (Ulid, Ulid) {
        (self.scope.walk.set_id, self.target.member_id)
    }

    fn moved(&self) -> Turns {
        (self.next_turn.iter())
            .map(|index| (self.turns(), *index))
            .collect()
    }

    fn waiting(&self) -> Turn<Walked> {
        Ok(Next::Done((Outcome::Waiting, self.budget, self.moved())))
    }

    fn next_range(&mut self) -> Turn<Walked> {
        let Some(index) = self.order.pop_front() else {
            return match self.blocked {
                true => self.waiting(),
                false => self.state(),
            };
        };
        self.current = index;
        self.step = MemberStep::Cursor;
        let range_id = self.ranges[index].range_id;
        let key = bootstrap_key(self.scope.walk.set_id, self.target.member_id, range_id);
        Ok(Next::Call(read_cursor(key)))
    }

    fn cursor_known(&mut self, cursor: Option<BootstrapCursor>) -> Turn<Walked> {
        if let Some(cursor) = cursor.filter(|cursor| cursor.done) {
            self.watermark = self.watermark.min(cursor.watermark);
            return self.next_range();
        }
        if self.budget == 0 {
            // The next drain starts at this range; nothing is stated before all are done.
            self.next_turn = Some(self.current);
            return self.waiting();
        }
        self.budget -= 1;
        let scope = &self.scope;
        let page = BootstrapPage::new(PageConfig {
            realm_id: scope.walk.realm_id,
            bucket: scope.snapshot.config.bucket.clone(),
            set_id: scope.walk.set_id,
            member_id: self.target.member_id,
            node_id: self.target.node_id,
            intent: self.target.intent,
            range: self.ranges[self.current].clone(),
            now_ms: self.now_ms,
            rows: PAGE_ROWS,
        });
        self.step = MemberStep::Page;
        Ok(Next::Call(IoCall::child(page)))
    }

    /// Hands the signed catch-up to the publisher; the next record makes the member ready.
    fn state(&mut self) -> Turn<Walked> {
        let scope = self.scope.clone();
        let (local, target) = (&scope.local, &self.target);
        let cover = (scope.snapshot).catch_up_cover(local.member_id, target.member_id);
        let walk = scope.walk;
        let statement = Statement::caught_up(
            walk.realm_id,
            walk.set_id,
            local,
            target,
            cover,
            self.watermark,
        );
        let hand = HandStatementOperation::new(scope.clone(), statement, target.member_id);
        self.step = MemberStep::Hand;
        Ok(Next::Call(IoCall::child(hand)))
    }
}

/// A split child of a walked range continues from its ancestor's cursor instead of walking
/// again from the start; the derived cursor is stored for the page that follows. Only a child
/// without a cursor of its own is seeded, so an ancestor never resets its progress.
#[derive(Debug, PartialEq)]
struct SeedChildOperation {
    scope: Arc<WalkScope>,
    member_id: Ulid,
    intent: [u8; 32],
    range: KeyRange,
    /// Ancestors still to look at; a lineage never exceeds the retired ranges.
    left: usize,
    step: SeedStep,
}

#[derive(Debug, PartialEq)]
enum SeedStep {
    Own,
    Ancestor(Ulid),
    Stored(Box<BootstrapCursor>),
}

impl Operation for SeedChildOperation {
    type Output = Option<BootstrapCursor>;
    type Error = BlobQueueError;

    /// A cursor that is set back only walks a part of the range again.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn<Option<BootstrapCursor>> {
        Ok(Next::Call(read_cursor(self.key(self.range.range_id))))
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<BootstrapCursor>> {
        match std::mem::replace(&mut self.step, SeedStep::Own) {
            SeedStep::Own => {
                // A cursor of a former intent starts over in the page, never from an ancestor.
                if cursor_answer(result)?.is_some() {
                    return Ok(Next::Done(None));
                }
                self.read_ancestor(self.range.lineage)
            }
            SeedStep::Ancestor(id) => {
                let cursor = cursor_answer(result)?;
                self.ancestor_read(id, cursor)
            }
            SeedStep::Stored(child) => {
                result.done()?;
                Ok(Next::Done(Some(*child)))
            }
        }
    }
}

impl SeedChildOperation {
    fn new(scope: Arc<WalkScope>, target: &DistributionMember, range: KeyRange) -> Self {
        let left = scope.snapshot.retired.len() + 1;
        Self {
            scope,
            member_id: target.member_id,
            intent: target.intent,
            range,
            left,
            step: SeedStep::Own,
        }
    }

    fn key(&self, range_id: Ulid) -> Vec<u8> {
        bootstrap_key(self.scope.walk.set_id, self.member_id, range_id)
    }

    fn read_ancestor(&mut self, ancestor: Option<Ulid>) -> Turn<Option<BootstrapCursor>> {
        let (Some(id), true) = (ancestor, self.left > 0) else {
            return Ok(Next::Done(None));
        };
        self.left -= 1;
        self.step = SeedStep::Ancestor(id);
        Ok(Next::Call(read_cursor(self.key(id))))
    }

    fn ancestor_read(
        &mut self,
        id: Ulid,
        cursor: Option<BootstrapCursor>,
    ) -> Turn<Option<BootstrapCursor>> {
        let Some(parent) = cursor.filter(|cursor| cursor.intent == self.intent) else {
            let retired = self.scope.snapshot.retired_range(id);
            let ancestor = retired.and_then(|retired| retired.lineage);
            return self.read_ancestor(ancestor);
        };
        let child = parent.for_child(self.scope.walk.set_id, &self.range);
        let row = (
            BOOTSTRAP_KEYSPACE,
            self.key(self.range.range_id).into(),
            child.to_bytes()?.into(),
        );
        self.step = SeedStep::Stored(Box::new(child));
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// Signs a statement about the walks for a member and hands it to the publisher.
#[derive(Debug, PartialEq)]
struct HandStatementOperation {
    scope: Arc<WalkScope>,
    statement: Option<Statement>,
    member_id: Ulid,
    submitted: bool,
}

impl Operation for HandStatementOperation {
    type Output = Outcome;
    type Error = BlobQueueError;

    fn first(&mut self) -> Turn<Outcome> {
        let statement = self.statement.take().ok_or(IoError::Unfinished)?;
        let claim = StatementClaim {
            signer: self.scope.walk.local,
            statement,
        };
        let sign = Effect::Net(NetEffect::StatementSign(Box::new(claim)));
        Ok(Next::Call(sign.into()))
    }

    fn next(&mut self, result: IoResult) -> Turn<Outcome> {
        if self.submitted {
            return Ok(Next::Done(match result.child::<(), PublishRefusal>()? {
                Ok(()) => Outcome::Stated,
                Err(refusal) => {
                    let (set_id, member_id) = (self.scope.walk.set_id, self.member_id);
                    debug!(%set_id, %member_id, %refusal, "Bootstrap statement not taken yet");
                    Outcome::Waiting
                }
            }));
        }
        let signed = match result.event()? {
            Event::Net(NetEvent::StatementSign(StatementSignEvent::Signed(signed))) => *signed,
            Event::Net(NetEvent::StatementSign(StatementSignEvent::Unavailable(reason))) => {
                return Err(BlobQueueError::UnexpectedEvent(reason));
            }
            other => return Err(failed(other.label())),
        };
        self.submitted = true;
        let publisher = self.scope.snapshot.root.publisher;
        let submit = SubmitOperation::new(self.scope.serving, publisher, signed);
        Ok(Next::Call(IoCall::child(submit)))
    }
}

impl HandStatementOperation {
    fn new(scope: Arc<WalkScope>, statement: Statement, member_id: Ulid) -> Self {
        Self {
            scope,
            statement: Some(statement),
            member_id,
            submitted: false,
        }
    }
}

/// What a drain left of one set's bootstraps on this node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outcome {
    /// Nothing is left to do; the set's row goes.
    Settled,
    /// A walk waits for its jobs or the drain's budget; the drain looks again soon.
    Waiting,
    /// The catch-up was stated; the record that makes the member ready settles the set.
    Stated,
}

impl Outcome {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Waiting, _) | (_, Self::Waiting) => Self::Waiting,
            (Self::Stated, _) | (_, Self::Stated) => Self::Stated,
            (Self::Settled, Self::Settled) => Self::Settled,
        }
    }
}

/// One set's bootstraps as seen by this node.
#[derive(Clone, Copy, Debug, PartialEq)]
struct SetWalk {
    realm_id: RealmId,
    local: NodeId,
    set_id: Ulid,
}

/// The record and the member of this node a set's walks run under.
#[derive(Debug, PartialEq)]
struct WalkScope {
    walk: SetWalk,
    serving: Option<(NodeId, RealmId)>,
    snapshot: DistributionSnapshot,
    local: DistributionMember,
}

fn failed(error: impl std::fmt::Display) -> BlobQueueError {
    BlobQueueError::UnexpectedEvent(error.to_string())
}

fn catch_up_page(after: Option<Vec<u8>>, limit: usize) -> IoCall {
    IoCall::Page {
        space: CATCH_UP_KEYSPACE,
        prefix: Key::from(Vec::new()),
        after: after.map(Into::into),
        limit,
    }
}

fn read_cursor(key: Vec<u8>) -> IoCall {
    IoCall::child(ReadCursorOperation::new(key))
}

fn cursor_answer(result: IoResult) -> Result<Option<BootstrapCursor>, BlobQueueError> {
    (result.child::<Option<BootstrapCursor>, BootstrapError>()?).map_err(failed)
}

fn page_answer(result: IoResult) -> Result<PageProgress, BlobQueueError> {
    (result.child::<PageProgress, BootstrapError>()?).map_err(failed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distribution::test_store::{context, get, open};
    use aruna_core::effects::StorageEffect;
    use aruna_runner::driver::{DriverContext, drive};

    /// Member 1 coordinates both shards; member 2 keeps a copy of each and catches up.
    fn catching_up() -> DistributionSnapshot {
        use crate::distribution::test_record::{member, replicated};
        use aruna_core::structs::storage::distribution::MemberState;
        let (mut snapshot, _) = replicated(true, 1);
        snapshot.config.ranges[1].coordinator = member(1);
        snapshot.config.ranges[1].replicas = vec![member(2)];
        let target = (snapshot.config.members.iter_mut()).find(|m| m.member_id == member(2));
        target.unwrap().state = MemberState::CatchingUp;
        snapshot
    }

    fn walker(snapshot: &DistributionSnapshot) -> SetWalk {
        SetWalk {
            realm_id: RealmId::from_bytes([9; 32]),
            local: iroh::SecretKey::from_bytes(&[1; 32]).public(),
            set_id: snapshot.set_id(),
        }
    }

    fn scope(snapshot: &DistributionSnapshot, local: Ulid) -> Arc<WalkScope> {
        let walk = walker(snapshot);
        Arc::new(WalkScope {
            walk,
            serving: Some((walk.local, walk.realm_id)),
            snapshot: snapshot.clone(),
            local: snapshot.member(local).unwrap().clone(),
        })
    }

    async fn seed_child(
        context: &DriverContext,
        scope: &Arc<WalkScope>,
        target: &DistributionMember,
        range: &KeyRange,
    ) -> Result<Option<BootstrapCursor>, BlobQueueError> {
        let seed = SeedChildOperation::new(scope.clone(), target, range.clone());
        drive(seed, context).await
    }

    #[test]
    fn offline_skips_bootstrap() {
        let mut process = ProcessBootstrapOperation::new(None, CatchUpCursors::default());
        let done = Ok(Next::Done((false, CatchUpCursors::default())));
        assert_eq!(process.first(), done);
    }

    #[test]
    fn outcomes_combine() {
        assert_eq!(Outcome::Settled.and(Outcome::Stated), Outcome::Stated);
        assert_eq!(Outcome::Stated.and(Outcome::Waiting), Outcome::Waiting);
    }

    // A bucket that is gone ends the walk, one that could not be read is tried again.
    #[test]
    fn unread_bucket_retried() {
        use crate::distribution::test_record::member;
        let snapshot = catching_up();
        let scope = scope(&snapshot, member(1));
        let walked = |error| {
            let turns = HashMap::new();
            let mut run = SetWalkOperation::new(scope.walk, scope.serving, PAGE_BUDGET, turns);
            run.scope = Some(scope.clone());
            run.bucket_read(Err(error))
        };
        assert!(matches!(
            walked(GetBucketError::NotFound),
            Ok(Next::Call(_))
        ));
        assert!(walked(GetBucketError::Incomplete).is_err());
    }

    #[tokio::test]
    async fn ranges_take_turns() {
        // A drain whose budget ends before a range starts the next drain at that range.
        use crate::distribution::test_record::member;
        let (_dir, handle) = open();
        let context = context(&handle);
        let snapshot = catching_up();
        let walk = walker(&snapshot);
        let scope = scope(&snapshot, member(1));
        let target = snapshot.member(member(2)).unwrap();
        let second = &snapshot.config.ranges[1];
        let key = bootstrap_key(walk.set_id, target.member_id, second.range_id);
        let walked = (walk.set_id, target.member_id);
        let mut start = 0;
        for round in 0..2 {
            let run = WalkMemberOperation::new(scope.clone(), target.clone(), 1, start);
            let (outcome, _, moved) = drive(run, &context).await.unwrap();
            assert_eq!(outcome, Outcome::Waiting);
            if round == 0 {
                // The budget ran out at the second range, so the next walk starts there.
                assert_eq!(moved, [(walked, 1)]);
            }
            start = moved.last().map_or(start, |(_, index)| *index);
        }
        assert!(
            get(&handle, BOOTSTRAP_KEYSPACE, key).await.is_some(),
            "the second range had its turn"
        );
    }

    // The jobs of one range wait for a server that is off, and the next range still starts.
    #[tokio::test]
    async fn waiting_costs_nothing() {
        use crate::distribution::test_record::member;
        use aruna_core::keyspaces::REPLICATION_JOB_KEYSPACE;
        let (_dir, handle) = open();
        let context = context(&handle);
        let snapshot = catching_up();
        let scope = scope(&snapshot, member(1));
        let target = snapshot.member(member(2)).unwrap();
        let keys = [0, 1].map(|index: usize| {
            let range_id = snapshot.config.ranges[index].range_id;
            bootstrap_key(scope.walk.set_id, target.member_id, range_id)
        });
        let mut waits = BootstrapCursor::start(target.intent, 3);
        waits.pending = vec![b"job".to_vec()];
        for (key_space, key, value) in [
            (REPLICATION_JOB_KEYSPACE, b"job".to_vec(), Vec::new()),
            (
                BOOTSTRAP_KEYSPACE,
                keys[0].clone(),
                waits.to_bytes().unwrap(),
            ),
        ] {
            let write = StorageEffect::Write {
                key_space,
                key: key.into(),
                value: value.into(),
                txn_id: None,
            };
            handle.send_storage_effect(write).await;
        }
        let run = WalkMemberOperation::new(scope.clone(), target.clone(), 1, 0);
        let (outcome, _, _) = drive(run, &context).await.unwrap();
        assert_eq!(outcome, Outcome::Waiting);
        let second = get(&handle, BOOTSTRAP_KEYSPACE, keys[1].clone()).await;
        assert!(second.is_some(), "the second range had its turn");
    }

    #[tokio::test]
    async fn child_keeps_cursor() {
        // A split child with a cursor of its own is never seeded from its ancestor again.
        use crate::distribution::test_record::member;
        let (_dir, handle) = open();
        let context = context(&handle);
        let snapshot = catching_up();
        let walk = walker(&snapshot);
        let scope = scope(&snapshot, member(1));
        let target = snapshot.member(member(2)).unwrap();
        let parent = snapshot.config.ranges[0].clone();
        let child = KeyRange {
            range_id: Ulid::from_bytes([42; 16]),
            lineage: Some(parent.range_id),
            ..parent.clone()
        };
        let store = |range_id: Ulid, cursor: BootstrapCursor| {
            let key = bootstrap_key(walk.set_id, target.member_id, range_id);
            let write = StorageEffect::Write {
                key_space: BOOTSTRAP_KEYSPACE,
                key: key.into(),
                value: cursor.to_bytes().unwrap().into(),
                txn_id: None,
            };
            let handle = handle.clone();
            async move { handle.send_storage_effect(write).await }
        };
        store(parent.range_id, BootstrapCursor::start(target.intent, 3)).await;
        let seeded = seed_child(&context, &scope, target, &child).await;
        assert_eq!(seeded.unwrap().map(|c| c.watermark), Some(3));
        let mut progressed = BootstrapCursor::start(target.intent, 3);
        progressed.done = true;
        store(child.range_id, progressed.clone()).await;
        let again = seed_child(&context, &scope, target, &child).await;
        assert_eq!(again.unwrap(), None);
        let key = bootstrap_key(walk.set_id, target.member_id, child.range_id);
        let kept = get(&handle, BOOTSTRAP_KEYSPACE, key).await.unwrap();
        assert_eq!(BootstrapCursor::from_bytes(&kept).unwrap(), progressed);
    }
}
