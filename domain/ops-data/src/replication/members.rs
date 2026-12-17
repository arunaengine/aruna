//! Publishes a distributed bucket's versions from the coordinator of their range to the members
//! that hold it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// A queued job names only the member; what it publishes comes from the record this node
// holds when it sends, so an ended coordinatorship publishes nothing.

use aruna_core::structs::storage::replication_queue::MemberTarget;
use std::collections::{BTreeMap, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, IterEnd, IterStart, StorageEffect};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    DISTRIBUTION_KEYSPACE, REPLICATION_OBLIGATION_KEYSPACE, S3_BUCKET_KEYSPACE, prefix_upper_bound,
};
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::distribution::delivery::Publication;
use aruna_core::structs::storage::distribution::snapshot::{
    DistributionSnapshot, DistributionView,
};
use aruna_core::structs::storage::distribution::{DistributionBinding, KeyRange};
use aruna_core::types::{Key, Value};
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use aruna_core::structs::storage::replication_queue::ReplicationMode;
use aruna_core::structs::storage::replication_queue::{
    BlobJobRecord, LiveObligationRecord, queued_prefixes, version_prefixes,
};
use aruna_core::structs::storage::replication_queue::{ReplicateScopeInput, ReplicateScopeTarget};

/// Queue rows and bytes one check reads per page.
const FANOUT_PAGE: usize = 1024;
const FANOUT_BYTES: usize = 1 << 20;
/// Queue pages one copy lag count reads.
const LAG_PAGES: usize = 4;

/// What this member publishes of `key` to `target` now, and the target's node: `None` once
/// this member does not coordinate the key's range, or the target no longer holds it.
pub fn member_publication(
    binding: &DistributionBinding,
    snapshot: &DistributionSnapshot,
    key: &str,
    target: &MemberTarget,
) -> Option<(Publication, NodeId)> {
    let local = snapshot.member(binding.member_id)?;
    if binding.set_id != target.set_id || local.incarnation != Some(binding.incarnation) {
        return None;
    }
    let (range, deliveries) = snapshot.key_deliveries(binding.member_id, key)?;
    let delivery = deliveries
        .iter()
        .find(|delivery| delivery.member_id == target.member_id)?;
    Some((snapshot.publication(range, delivery), delivery.node_id))
}

/// What a coordinator still owes one member of one range.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CopyLag {
    /// Versions queued for the member.
    pub pending: u64,
    /// When the oldest of them was written, in Unix milliseconds.
    pub oldest_ms: Option<u64>,
}

/// The publications of one committed version to the members holding its key's range, while
/// this member coordinates it. Delete markers are always delivered inside a set.
pub fn member_jobs(
    binding: &DistributionBinding,
    snapshot: &DistributionSnapshot,
    obligation: &LiveObligationRecord,
    now_ms: u64,
    ids: &mut IdMint,
) -> Vec<BlobJobRecord> {
    let admitted = snapshot
        .member(binding.member_id)
        .is_some_and(|member| member.incarnation == Some(binding.incarnation));
    let deliveries = match snapshot.key_deliveries(binding.member_id, &obligation.key) {
        Some((_, deliveries)) if admitted => deliveries,
        _ => return Vec::new(),
    };
    deliveries
        .into_iter()
        .map(|delivery| {
            let input = ReplicateScopeInput {
                bucket: obligation.bucket.clone(),
                target: ReplicateScopeTarget::Version {
                    key: obligation.key.clone(),
                    version_id: obligation.version_id,
                },
                target_node_id: delivery.node_id,
                auth_context: obligation.auth_context.clone(),
                replicate_delete_markers: true,
                mode: ReplicationMode::Live,
            };
            BlobJobRecord::new(
                input,
                Some(obligation.delete_marker),
                now_ms,
                ids.mint(now_ms),
            )
            .with_member(MemberTarget {
                set_id: binding.set_id,
                member_id: delivery.member_id,
            })
        })
        .collect()
}

#[derive(Debug, Error, PartialEq)]
pub enum RecordError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
}

impl From<IoError> for RecordError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

type Turn<T> = Result<Next<T>, RecordError>;

fn record_read(set_id: Ulid) -> IoCall {
    read_row(DISTRIBUTION_KEYSPACE, set_id.to_bytes().to_vec())
}

fn decode_record(value: Option<Value>) -> Result<Option<DistributionView>, RecordError> {
    Ok(value
        .map(|value| DistributionView::from_bytes(value.as_ref()))
        .transpose()?)
}

/// This node's record of a set, if it holds one.
#[derive(Debug, PartialEq)]
pub struct ReadRecordOperation {
    set_id: Ulid,
}

impl ReadRecordOperation {
    pub fn new(set_id: Ulid) -> Self {
        Self { set_id }
    }
}

impl Operation for ReadRecordOperation {
    type Output = Option<DistributionView>;
    type Error = RecordError;

    fn first(&mut self) -> Turn<Self::Output> {
        Ok(Next::Call(record_read(self.set_id)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Self::Output> {
        Ok(Next::Done(decode_record(result.value()?)?))
    }
}

/// A local bucket's binding and this node's record of its set.
pub type BoundRecord = (DistributionBinding, DistributionSnapshot);

/// The binding of a local bucket and this node's record of its set; `None` for an ordinary
/// bucket, a missing bucket or a record that has not arrived.
#[derive(Debug, PartialEq)]
pub struct BoundRecordOperation {
    bucket: String,
    binding: Option<DistributionBinding>,
}

impl BoundRecordOperation {
    pub fn new(bucket: &str) -> Self {
        Self {
            bucket: bucket.to_string(),
            binding: None,
        }
    }

    fn bucket_read(&mut self, value: Option<Value>) -> Turn<Option<BoundRecord>> {
        let info = value
            .map(|value| BucketInfo::from_bytes(&value))
            .transpose()?;
        let Some(binding) = info.and_then(|info| info.distribution) else {
            return Ok(Next::Done(None));
        };
        let read = record_read(binding.set_id);
        self.binding = Some(binding);
        Ok(Next::Call(read))
    }
}

impl Operation for BoundRecordOperation {
    type Output = Option<BoundRecord>;
    type Error = RecordError;

    fn first(&mut self) -> Turn<Self::Output> {
        let key = self.bucket.as_bytes().to_vec();
        Ok(Next::Call(read_row(S3_BUCKET_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Self::Output> {
        let value = result.value()?;
        let Some(binding) = self.binding.take() else {
            return self.bucket_read(value);
        };
        let view = decode_record(value)?;
        Ok(Next::Done(view.map(|view| (binding, view.head.snapshot))))
    }
}

/// Reads the member job queue and the live obligations of a bucket page by page, at most
/// `limit` pages of each.
#[derive(Debug, PartialEq)]
struct QueueWalk {
    queues: [(&'static str, Vec<u8>); 2],
    limit: usize,
    index: usize,
    pages: usize,
    start: Option<Key>,
}

/// What a queue walk does after one page.
enum WalkStep {
    Read(IoCall),
    /// The current queue still has rows behind its last page, but its page budget is spent.
    Cut,
    /// Every queue was read to its end.
    Done,
}

impl QueueWalk {
    fn new(bucket: &str, limit: usize) -> Result<Self, ConversionError> {
        let [live, _, obligations] = queued_prefixes(bucket)?;
        Ok(Self {
            queues: [live, obligations],
            limit,
            index: 0,
            pages: 0,
            start: None,
        })
    }

    fn key_space(&self) -> &'static str {
        self.queues[self.index.min(1)].0
    }

    fn read(&self) -> IoCall {
        let (key_space, prefix) = &self.queues[self.index.min(1)];
        IoCall::Page {
            space: key_space,
            prefix: prefix.clone().into(),
            after: self.start.clone(),
            limit: FANOUT_PAGE,
        }
    }

    /// Moves on after a page whose last row is `last`; `more` when rows remain behind it.
    fn advance(&mut self, last: Option<Key>, more: bool) -> WalkStep {
        self.pages += 1;
        match last {
            Some(last) if more && self.pages < self.limit => {
                self.start = Some(last);
                WalkStep::Read(self.read())
            }
            _ if more => WalkStep::Cut,
            _ => self.next_queue(),
        }
    }

    /// Starts the next queue, or reports that every queue was read.
    fn next_queue(&mut self) -> WalkStep {
        self.index += 1;
        self.pages = 0;
        self.start = None;
        match self.index < self.queues.len() {
            true => WalkStep::Read(self.read()),
            false => WalkStep::Done,
        }
    }
}

/// Whether this node still owes a publication of a key in `range` of the set: a live obligation
/// that has not become jobs yet, or a queued member job. Both queues sort rows by key length,
/// then key, so the check seeks to the range's keys of each length and skips other ranges' rows.
#[derive(Debug, PartialEq)]
pub struct OwesFanoutOperation {
    bucket: String,
    set_id: Ulid,
    range: KeyRange,
    /// The queues still to read, each with its key prefix; obligations go first, as they turn
    /// into jobs.
    queues: VecDeque<(&'static str, Vec<u8>)>,
    /// Where the next page of the current queue starts.
    at: Vec<u8>,
}

impl OwesFanoutOperation {
    pub fn new(bucket: &str, set_id: Ulid, range: KeyRange) -> Self {
        Self {
            bucket: bucket.to_string(),
            set_id,
            range,
            queues: VecDeque::new(),
            at: Vec::new(),
        }
    }

    /// Whether a queue row owes a publication of a key in the range. A row that may belong to
    /// the range and does not decode fails the check, so the range keeps waiting.
    fn owed(
        &self,
        key_space: &str,
        prefix: usize,
        (row, value): &(Key, Value),
    ) -> Result<bool, RecordError> {
        let owed = if key_space == REPLICATION_OBLIGATION_KEYSPACE {
            let obligation = LiveObligationRecord::from_bytes(value);
            obligation.map(|obligation| self.range.contains(&obligation.key))
        } else {
            BlobJobRecord::from_bytes(value).map(|job| {
                let key = match &job.input.target {
                    ReplicateScopeTarget::Version { key, .. } => Some(key),
                    _ => None,
                };
                let member = (job.distribution.as_ref()).is_some_and(|t| t.set_id == self.set_id);
                member && key.is_some_and(|key| self.range.contains(key))
            })
        };
        let error = match owed {
            Ok(owed) => return Ok(owed),
            Err(error) => error,
        };
        let key = object_key(row, prefix).map(|(key, _)| key);
        if key.is_some_and(|key| !self.range.contains(&key)) {
            return Ok(false);
        }
        let (set_id, range_id, key_bytes) = (self.set_id, self.range.range_id, row.len());
        warn!(
            %set_id, %range_id, queue = key_space, key_bytes,
            "A hand over waits: a queue row of the range does not decode"
        );
        Err(error.into())
    }

    /// Reads the next page of the current queue, or answers once every queue was read.
    fn read(&self) -> Turn<bool> {
        let Some((key_space, prefix)) = self.queues.front() else {
            return Ok(Next::Done(false));
        };
        let end = prefix_upper_bound(prefix).ok_or(IoError::Unfinished)?;
        let read = StorageEffect::IterRange {
            key_space,
            start: IterStart::At(self.at.clone().into()),
            end: IterEnd::Before(end.into()),
            limit: FANOUT_PAGE,
            max_bytes: FANOUT_BYTES,
            txn_id: None,
        };
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(read)))))
    }

    fn page_read(&mut self, values: Vec<(Key, Value)>, more: bool) -> Turn<bool> {
        let Some((key_space, prefix)) = self.queues.front() else {
            return Err(IoError::Unfinished.into());
        };
        for row in &values {
            if self.owed(key_space, prefix.len(), row)? {
                return Ok(Next::Done(true));
            }
        }
        let last = values.last().filter(|_| more);
        match last.and_then(|(row, _)| seek(&self.range, prefix.len(), row)) {
            Some(at) => self.at = at,
            None => {
                self.queues.pop_front();
                let next = self.queues.front().map(|(_, prefix)| prefix.clone());
                self.at = next.unwrap_or_default();
            }
        }
        self.read()
    }
}

impl Operation for OwesFanoutOperation {
    type Output = bool;
    type Error = RecordError;

    fn first(&mut self) -> Turn<bool> {
        self.queues = version_prefixes(&self.bucket)?.into();
        let start = self.queues.front().map(|(_, prefix)| prefix.clone());
        self.at = start.unwrap_or_default();
        self.read()
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        let (values, next) = result.page()?;
        self.page_read(values, next.is_some())
    }
}

/// Copy lag per range this node coordinates and per receiving member.
pub type LagMap = BTreeMap<(Ulid, Ulid), CopyLag>;

/// The versions `coordinator` still owes, by range it coordinates and receiving member, from at
/// most `LAG_PAGES` pages of each queue; false when a queue held more, so counts are lower bounds.
#[derive(Debug, PartialEq)]
pub struct CopyLagOperation {
    snapshot: DistributionSnapshot,
    coordinator: Ulid,
    walk: Option<QueueWalk>,
    lag: LagMap,
    counted: bool,
}

impl CopyLagOperation {
    pub fn new(snapshot: DistributionSnapshot, coordinator: Ulid) -> Self {
        Self {
            snapshot,
            coordinator,
            walk: None,
            lag: LagMap::new(),
            counted: true,
        }
    }

    fn add(&mut self, range_id: Ulid, member_id: Ulid, written_ms: u64) {
        let entry = self.lag.entry((range_id, member_id)).or_default();
        entry.pending += 1;
        entry.oldest_ms = Some(entry.oldest_ms.map_or(written_ms, |ms| ms.min(written_ms)));
    }

    fn count(&mut self, key_space: &str, value: &[u8]) {
        if key_space == REPLICATION_OBLIGATION_KEYSPACE {
            let Ok(owed) = LiveObligationRecord::from_bytes(value) else {
                return;
            };
            // An obligation whose member jobs are queued is counted through them.
            if owed.continuation.as_ref().is_some_and(|c| c.members_done) {
                return;
            }
            let Some((range, deliveries)) =
                self.snapshot.key_deliveries(self.coordinator, &owed.key)
            else {
                return;
            };
            let (range_id, written_ms) = (range.range_id, owed.version_id.timestamp_ms());
            for delivery in deliveries {
                self.add(range_id, delivery.member_id, written_ms);
            }
            return;
        }
        let Ok(job) = BlobJobRecord::from_bytes(value) else {
            return;
        };
        let (Some(target), ReplicateScopeTarget::Version { key, .. }) =
            (&job.distribution, &job.input.target)
        else {
            return;
        };
        let set_id = self.snapshot.set_id();
        let range = (self.snapshot.range_for(key))
            .filter(|range| range.coordinator == self.coordinator)
            .filter(|_| target.set_id == set_id)
            .map(|range| range.range_id);
        if let Some(range_id) = range {
            self.add(range_id, target.member_id, job.owed_since_ms());
        }
    }

    fn page_read(&mut self, values: Vec<(Key, Value)>, more: bool) -> Turn<(LagMap, bool)> {
        let Some(key_space) = self.walk.as_ref().map(QueueWalk::key_space) else {
            return Err(IoError::Unfinished.into());
        };
        for (_, value) in &values {
            self.count(key_space, value);
        }
        let last = values.last().map(|(key, _)| key.clone());
        let Some(walk) = self.walk.as_mut() else {
            return Err(IoError::Unfinished.into());
        };
        let mut step = walk.advance(last, more);
        if let WalkStep::Cut = step {
            // The counts become lower bounds; the next queue is still read.
            self.counted = false;
            step = walk.next_queue();
        }
        match step {
            WalkStep::Read(call) => Ok(Next::Call(call)),
            WalkStep::Cut | WalkStep::Done => {
                Ok(Next::Done((std::mem::take(&mut self.lag), self.counted)))
            }
        }
    }
}

impl Operation for CopyLagOperation {
    type Output = (LagMap, bool);
    type Error = RecordError;

    fn first(&mut self) -> Turn<Self::Output> {
        let walk = QueueWalk::new(&self.snapshot.config.bucket, LAG_PAGES)?;
        let read = walk.read();
        self.walk = Some(walk);
        Ok(Next::Call(read))
    }

    fn next(&mut self, result: IoResult) -> Turn<Self::Output> {
        let (values, next) = result.page()?;
        self.page_read(values, next.is_some())
    }
}

/// Where a range check reads on after the queue row `row`, whose object key follows its first
/// `prefix` bytes: the next row while the key is in `range`, else the range's first key of the
/// same length, or the next length once the key is above the range.
fn seek(range: &KeyRange, prefix: usize, row: &[u8]) -> Option<Vec<u8>> {
    let next_row = || Some([row, &[0]].concat());
    let Some((key, rest)) = object_key(row, prefix) else {
        return next_row();
    };
    // The row up to its object key: the queue prefix and the key's length.
    let length = &row[..row.len() - rest.len() - key.len()];
    if range.contains(&key) {
        return next_row();
    }
    if (range.upper.as_deref()).is_some_and(|upper| key.as_str() >= upper) {
        return prefix_upper_bound(length);
    }
    // A shorter key than the lower bound is in the range only above the bound's head.
    let lower = range.lower.as_bytes();
    let start = match lower.get(..key.len()) {
        Some(head) if head.len() < lower.len() => prefix_upper_bound(head),
        _ => Some(lower.to_vec()),
    };
    match start {
        Some(start) => Some([length, start.as_slice()].concat()),
        None => prefix_upper_bound(length),
    }
}

/// The object key of a queue row whose key follows its first `prefix` bytes, and the row's
/// bytes after the object key.
fn object_key(row: &[u8], prefix: usize) -> Option<(String, &[u8])> {
    let tail = row.get(prefix..)?;
    postcard::take_from_bytes::<String>(tail).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distribution::test_record::{binding, member, replicated};
    use aruna_runner::driver::{DriverContext, drive};

    #[test]
    fn publishes_while_coordinating() {
        let (snapshot, _) = replicated(true, 1);
        let (coordinator, replica) = (binding(&snapshot, 1, 5), binding(&snapshot, 2, 5));
        let target = MemberTarget {
            set_id: snapshot.set_id(),
            member_id: member(2),
        };
        let (publication, node_id) =
            member_publication(&coordinator, &snapshot, "a", &target).unwrap();
        assert!(publication.bytes, "a copy replica keeps the bytes");
        assert_eq!(node_id, snapshot.member(member(2)).unwrap().node_id);
        assert!(
            member_publication(&replica, &snapshot, "a", &target).is_none(),
            "a replica publishes nothing"
        );
        assert!(member_publication(&coordinator, &snapshot, "x", &target).is_none());
        let mut replaced = coordinator.clone();
        replaced.incarnation += 1;
        assert!(member_publication(&replaced, &snapshot, "a", &target).is_none());
    }

    #[tokio::test]
    async fn owed_fanout_waits() {
        // A queued member job or obligation of a key in the range keeps it owing.
        use crate::distribution::test_store::{open, range};
        use aruna_core::structs::identity::auth::AuthContext;
        use aruna_core::types::{Key, Value};
        let (_dir, storage_handle) = open();
        let context = DriverContext {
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
        let (snapshot, _) = replicated(true, 1);
        let set_id = snapshot.set_id();
        let (lower, upper) = (range(1, "", Some("m")), range(2, "m", None));
        let owes = |range: KeyRange| {
            let context = &context;
            async move {
                let owes = OwesFanoutOperation::new("spire", set_id, range);
                drive(owes, context).await.unwrap()
            }
        };
        assert!(!owes(lower.clone()).await);
        let realm_id = snapshot.statements[0].statement.realm_id;
        let obligation = LiveObligationRecord::new(
            snapshot.member(member(1)).unwrap().node_id,
            AuthContext::anonymous(realm_id),
            "spire".to_string(),
            "a".to_string(),
            Ulid::from_bytes([3; 16]),
            false,
        );
        let write = |(key_space, key, value): (&'static str, Key, Value)| {
            let effect = StorageEffect::Write {
                key_space,
                key,
                value,
                txn_id: None,
            };
            let context = &context;
            async move { context.storage_handle.send_storage_effect(effect).await }
        };
        let entry =
            aruna_core::structs::storage::replication_queue::live_obligation_entry(&obligation)
                .unwrap();
        write(entry.clone()).await;
        assert!(owes(lower.clone()).await, "an obligation is still owed");
        assert!(!owes(upper.clone()).await, "another range owes nothing");
        let delete = StorageEffect::Delete {
            key_space: entry.0,
            key: entry.1,
            txn_id: None,
        };
        context.storage_handle.send_storage_effect(delete).await;
        let jobs = member_jobs(
            &binding(&snapshot, 1, 5),
            &snapshot,
            &obligation,
            9,
            &mut IdMint::default(),
        );
        let job = &jobs[0];
        let key = aruna_core::structs::storage::replication_queue::blob_job_key(job).unwrap();
        let value = job.to_bytes().unwrap().into();
        let job_space = aruna_core::keyspaces::REPLICATION_JOB_KEYSPACE;
        write((job_space, key, value)).await;
        assert!(owes(lower).await, "a queued member job is still owed");
        assert!(!owes(upper).await);
    }

    #[tokio::test]
    async fn other_backlog_ignored() {
        // Another range's backlog of more than 16 pages of 1024 rows per queue owes nothing for
        // the range; a member job of the range queued behind it still owes.
        use crate::distribution::test_store::{context, open};
        use aruna_core::structs::identity::auth::AuthContext;
        use aruna_core::structs::storage::replication_queue::{
            blob_job_entry, live_obligation_entry,
        };
        let (_dir, handle) = open();
        let context = context(&handle);
        let (snapshot, _) = replicated(true, 1);
        let set_id = snapshot.set_id();
        let realm_id = snapshot.statements[0].statement.realm_id;
        let owed = |key: String, seed: u64| {
            LiveObligationRecord::new(
                snapshot.member(member(1)).unwrap().node_id,
                AuthContext::anonymous(realm_id),
                "spire".to_string(),
                key,
                Ulid::from_parts(seed, 1),
                false,
            )
        };
        let jobs = |seed: u8, obligation: &LiveObligationRecord| {
            let (coordinator, mut ids) = (binding(&snapshot, seed, 5), IdMint::default());
            let jobs = member_jobs(&coordinator, &snapshot, obligation, 9, &mut ids);
            let entries = jobs.iter().map(|job| blob_job_entry(job).unwrap());
            entries.collect::<Vec<_>>()
        };
        let mut writes = Vec::new();
        for index in 0..=16 * 1024 {
            let obligation = owed(format!("a/{index:05}"), index);
            writes.push(live_obligation_entry(&obligation).unwrap());
            writes.extend(jobs(1, &obligation));
        }
        let write = |writes| {
            let effect = StorageEffect::BatchWrite {
                writes,
                txn_id: None,
            };
            let handle = &handle;
            async move { handle.send_storage_effect(effect).await }
        };
        write(writes).await;
        let owes = |range: KeyRange| {
            let context = &context;
            async move {
                let owes = OwesFanoutOperation::new("spire", set_id, range);
                drive(owes, context).await.unwrap()
            }
        };
        let (lower, upper) = (&snapshot.config.ranges[0], &snapshot.config.ranges[1]);
        assert!(owes(lower.clone()).await, "the backlog's own range owes");
        assert!(
            !owes(upper.clone()).await,
            "another range's backlog owes nothing"
        );
        write(jobs(2, &owed("z/00000".to_string(), 1))).await;
        assert!(
            owes(upper.clone()).await,
            "a member job behind the backlog owes"
        );
    }

    #[tokio::test]
    async fn counts_copy_lag() {
        // Obligations count for every member until their jobs are queued, then the jobs count.
        use crate::distribution::test_store::open;
        use aruna_core::keyspaces::REPLICATION_JOB_KEYSPACE;
        use aruna_core::structs::identity::auth::AuthContext;
        use aruna_core::structs::storage::replication_queue::{
            LiveReplicationContinuation, blob_job_key, live_obligation_entry,
        };
        let (_dir, storage_handle) = open();
        let context = DriverContext {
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
        let (snapshot, _) = replicated(true, 1);
        let realm_id = snapshot.statements[0].statement.realm_id;
        let owed = |key: &str, written_ms: u64| {
            LiveObligationRecord::new(
                snapshot.member(member(1)).unwrap().node_id,
                AuthContext::anonymous(realm_id),
                "spire".to_string(),
                key.to_string(),
                Ulid::from_parts(written_ms, 1),
                false,
            )
        };
        let mut rows = vec![live_obligation_entry(&owed("a", 2_000)).unwrap()];
        let mut queued = owed("b", 1_000);
        for job in member_jobs(
            &binding(&snapshot, 1, 5),
            &snapshot,
            &queued,
            9,
            &mut IdMint::default(),
        ) {
            let key = blob_job_key(&job).unwrap();
            rows.push((
                REPLICATION_JOB_KEYSPACE,
                key,
                job.to_bytes().unwrap().into(),
            ));
        }
        queued.continuation = Some(LiveReplicationContinuation {
            members_done: true,
            ..LiveReplicationContinuation::default()
        });
        rows.push(live_obligation_entry(&queued).unwrap());
        let write = StorageEffect::BatchWrite {
            writes: rows,
            txn_id: None,
        };
        context.storage_handle.send_storage_effect(write).await;

        let lower = snapshot.config.ranges[0].range_id;
        let (lag, counted) = drive(CopyLagOperation::new(snapshot.clone(), member(1)), &context)
            .await
            .unwrap();
        assert!(counted);
        let expected = CopyLag {
            pending: 2,
            oldest_ms: Some(1_000),
        };
        assert_eq!(lag, BTreeMap::from([((lower, member(2)), expected)]));
        let (lag, _) = drive(CopyLagOperation::new(snapshot.clone(), member(2)), &context)
            .await
            .unwrap();
        assert!(
            lag.is_empty(),
            "the other coordinator owes nothing of the lower range"
        );
    }

    #[test]
    fn fans_out_markers() {
        use aruna_core::structs::identity::auth::AuthContext;
        let (snapshot, _) = replicated(true, 1);
        let realm_id = snapshot.statements[0].statement.realm_id;
        let obligation = LiveObligationRecord::new(
            snapshot.member(member(1)).unwrap().node_id,
            AuthContext::anonymous(realm_id),
            "spire".to_string(),
            "a".to_string(),
            Ulid::from_bytes([3; 16]),
            true,
        );
        let jobs = member_jobs(
            &binding(&snapshot, 1, 5),
            &snapshot,
            &obligation,
            9,
            &mut IdMint::default(),
        );
        assert_eq!(jobs.len(), 1);
        let job = &jobs[0];
        assert_eq!(job.source_delete_marker, Some(true));
        assert!(
            job.input.replicate_delete_markers,
            "markers ignore replicate_deletes"
        );
        assert_eq!(
            job.distribution,
            Some(MemberTarget {
                set_id: snapshot.set_id(),
                member_id: member(2),
            })
        );
        assert!(
            member_jobs(
                &binding(&snapshot, 2, 5),
                &snapshot,
                &obligation,
                9,
                &mut IdMint::default()
            )
            .is_empty()
        );
    }

    mod calls {
        use super::*;

        fn page(rows: usize, more: bool) -> IoResult {
            IoResult::Page {
                rows: (0..rows)
                    .map(|index| (vec![index as u8].into(), Vec::new().into()))
                    .collect(),
                next: more.then(|| vec![0xff].into()),
            }
        }

        fn row(value: Option<Vec<u8>>) -> IoResult {
            IoResult::Values(vec![value.map(Into::into)])
        }

        #[test]
        fn record_reads_contract() {
            let set_id = Ulid::from_parts(1, 1);
            let mut missing = ReadRecordOperation::new(set_id);
            assert_eq!(missing.first(), Ok(Next::Call(record_read(set_id))));
            assert_eq!(missing.next(row(None)), Ok(Next::Done(None)));

            // A plain or missing bucket has no record.
            let mut plain = BoundRecordOperation::new("plain");
            assert_eq!(
                plain.first(),
                Ok(Next::Call(read_row(S3_BUCKET_KEYSPACE, b"plain".to_vec())))
            );
            assert_eq!(plain.next(row(None)), Ok(Next::Done(None)));

            let mut broken = BoundRecordOperation::new("b");
            broken.first().unwrap();
            let turn = broken.next(row(Some(vec![0xff])));
            assert!(matches!(turn, Err(RecordError::Conversion(_))));
            assert!(BoundRecordOperation::new("b").abort().is_empty());
        }

        #[test]
        fn bound_bucket_reads() {
            // A bound bucket's record is read under the binding's set.
            let (snapshot, record) = replicated(true, 1);
            let bound = binding(&snapshot, 1, 5);
            let bucket = BucketInfo {
                group_id: Ulid::from_parts(2, 2),
                created_at: std::time::SystemTime::UNIX_EPOCH,
                created_by: aruna_core::user::id::UserId::nil(
                    snapshot.statements[0].statement.realm_id,
                ),
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Default::default(),
                distribution: Some(bound.clone()),
            };
            let mut operation = BoundRecordOperation::new("spire");
            operation.first().unwrap();
            assert_eq!(
                operation.next(row(Some(bucket.to_bytes().unwrap()))),
                Ok(Next::Call(record_read(bound.set_id)))
            );
            assert_eq!(
                operation.next(row(Some(record))),
                Ok(Next::Done(Some((bound, snapshot))))
            );
        }

        #[test]
        fn fanout_seeks_range() {
            // Empty queues owe nothing. A row below the range seeks to the range's keys of the
            // same length, a row above it skips that length, a row in it reads on.
            let range = crate::distribution::test_store::range(1, "m", Some("t"));
            let set_id = Ulid::from_parts(1, 1);
            let mut empty = OwesFanoutOperation::new("spire", set_id, range.clone());
            assert!(matches!(empty.first(), Ok(Next::Call(IoCall::Effect(_)))));
            assert!(
                matches!(
                    empty.next(page(0, false)),
                    Ok(Next::Call(IoCall::Effect(_)))
                ),
                "the jobs follow"
            );
            assert_eq!(empty.next(page(0, false)), Ok(Next::Done(false)));
            let row = |key: &str| {
                let encoded = postcard::to_allocvec(key).unwrap();
                [vec![7], encoded, vec![1]].concat()
            };
            assert_eq!(seek(&range, 1, &row("ab")), Some(vec![7, 2, b'm']));
            assert_eq!(seek(&range, 1, &row("zz")), Some(vec![7, 3]));
            let next = [row("pp"), vec![0]].concat();
            assert_eq!(seek(&range, 1, &row("pp")), Some(next));
            let long = crate::distribution::test_store::range(2, "mmm", None);
            assert_eq!(seek(&long, 1, &row("a")), Some(vec![7, 1, b'n']));
            assert_eq!(seek(&long, 1, &row("m")), Some(vec![7, 1, b'n']));
        }

        #[test]
        fn seek_bounds_lengths() {
            // Key lengths of one and two varint bytes, the empty key, keys at both bounds, and a
            // lower bound of several UTF-8 bytes.
            fn row(key: &str) -> Vec<u8> {
                let encoded = postcard::to_allocvec(key).unwrap();
                [vec![7], encoded, vec![1]].concat()
            }
            fn seek_key(range: &KeyRange, key: &str) -> Option<Vec<u8>> {
                seek(range, 1, &row(key))
            }
            fn at(length: &[u8], key: &[u8]) -> Option<Vec<u8>> {
                Some([vec![7], length.to_vec(), key.to_vec()].concat())
            }
            fn next(key: &str) -> Option<Vec<u8>> {
                Some([row(key), vec![0]].concat())
            }
            let range = crate::distribution::test_store::range(1, "m", Some("t"));
            assert_eq!(seek_key(&range, &"a".repeat(127)), at(&[0x7f], b"m"));
            assert_eq!(seek_key(&range, &"z".repeat(128)), at(&[0x80, 0x02], b""));
            let inside = "p".repeat(255);
            assert_eq!(seek_key(&range, &inside), next(&inside));
            assert_eq!(seek_key(&range, &"a".repeat(256)), at(&[0x80, 0x02], b"m"));
            assert_eq!(seek_key(&range, &"z".repeat(1024)), at(&[0x80, 0x09], b""));
            assert_eq!(seek_key(&range, ""), at(&[0x01], b""));
            assert_eq!(seek_key(&range, "m"), next("m"));
            assert_eq!(seek_key(&range, "t"), at(&[0x02], b""));
            let whole = crate::distribution::test_store::range(2, "", Some("m"));
            assert_eq!(seek_key(&whole, ""), next(""));
            let accent = crate::distribution::test_store::range(3, "é", None);
            assert_eq!(seek_key(&accent, "a"), at(&[0x01], &[0xc4]));
            assert_eq!(seek_key(&accent, "zz"), at(&[0x02], "é".as_bytes()));
            assert_eq!(seek_key(&accent, "éa"), next("éa"));
        }

        #[test]
        fn unreadable_row_fails() {
            // An obligation of the range that does not decode fails the check; one of another
            // range is passed over.
            let [(_, owed), _] = version_prefixes("spire").unwrap();
            let encoded = postcard::to_allocvec("a").unwrap();
            let row: Key = [owed, encoded, vec![1]].concat().into();
            let check = |range: KeyRange| {
                let mut check = OwesFanoutOperation::new("spire", Ulid::from_parts(1, 1), range);
                check.first().unwrap();
                let rows = vec![(row.clone(), Value::from(vec![0xff]))];
                check.next(IoResult::Page { rows, next: None })
            };
            let lower = crate::distribution::test_store::range(1, "", Some("m"));
            assert!(matches!(check(lower), Err(RecordError::Conversion(_))));
            let upper = crate::distribution::test_store::range(2, "m", None);
            assert!(matches!(check(upper), Ok(Next::Call(IoCall::Effect(_)))));
        }

        #[test]
        fn lag_cut_continues() {
            // A cut queue makes the counts lower bounds, and the next queue is still read.
            let (snapshot, _) = replicated(true, 1);
            let mut operation = CopyLagOperation::new(snapshot, member(1));
            operation.first().unwrap();
            for _ in 1..LAG_PAGES {
                operation.next(page(1, true)).unwrap();
            }
            let turn = operation.next(page(1, true));
            assert!(matches!(
                turn,
                Ok(Next::Call(IoCall::Page { after: None, .. }))
            ));
            assert_eq!(
                operation.next(page(0, false)),
                Ok(Next::Done((LagMap::new(), false)))
            );
        }

        #[test]
        fn storage_errors_stay() {
            let error = RecordError::from(IoError::Storage(StorageError::Timeout));
            assert_eq!(error, RecordError::Storage(StorageError::Timeout));
            let mut operation = ReadRecordOperation::new(Ulid::from_parts(1, 1));
            assert!(operation.next(IoResult::Done).is_err());
        }
    }
}
