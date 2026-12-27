//! Remembers before which key a queue holds no row, so a scan from its start skips the rows
//! deleted there. An LSM tree keeps those as markers and steps over each of them until then.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{
    APPLIED_SYNC_KEYSPACE, LINK_CHANGE_KEYSPACE, MATERIALIZATION_CAPTURE_KEYSPACE,
    MATERIALIZATION_JOB_KEYSPACE, PENDING_PROJECTION_KEYSPACE, SCHEDULE_INDEX_KEYSPACE,
    SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::structs::execution::job::identity::{
    DUE_INDEX_PREFIX, EXTERNAL_DUE_PREFIX, LEASE_INDEX_PREFIX,
};
use byteview::ByteView;
use parking_lot::Mutex;

/// The queues whose drains start at the front: keyspace and prefix. No prefix starts another
/// one of the same keyspace.
const QUEUES: [(&str, &[u8]); 9] = [
    (SCHEDULE_INDEX_KEYSPACE, DUE_INDEX_PREFIX),
    (SCHEDULE_INDEX_KEYSPACE, EXTERNAL_DUE_PREFIX),
    (SCHEDULE_INDEX_KEYSPACE, LEASE_INDEX_PREFIX),
    (MATERIALIZATION_JOB_KEYSPACE, b""),
    (MATERIALIZATION_CAPTURE_KEYSPACE, b""),
    (PENDING_PROJECTION_KEYSPACE, b""),
    (APPLIED_SYNC_KEYSPACE, b""),
    (SYNC_OUTBOX_KEYSPACE, b""),
    (LINK_CHANGE_KEYSPACE, b""),
];

/// The front of a queue without rows. A row stored behind it is still found, since a scan has no
/// upper end but its prefix.
const EMPTY: [u8; 48] = [0xff; 48];

/// The queue that `effect` scans from its start outside a transaction, if it is one. An open
/// transaction may still show rows that were deleted since, so it never uses a front.
pub(super) fn scanned_queue(effect: &StorageEffect) -> Option<usize> {
    let StorageEffect::Iter {
        key_space,
        prefix,
        start: None,
        limit: 1..,
        txn_id: None,
    } = effect
    else {
        return None;
    };
    let scanned = (*key_space, prefix.as_deref().unwrap_or_default());
    QUEUES.iter().position(|queue| *queue == scanned)
}

/// The same page of a scan, read from the start of its prefix.
pub(super) fn first_page(effect: &StorageEffect) -> Option<StorageEffect> {
    let StorageEffect::Iter {
        key_space,
        prefix,
        limit,
        ..
    } = effect
    else {
        return None;
    };
    Some(StorageEffect::Iter {
        key_space,
        prefix: prefix.clone(),
        start: None,
        limit: *limit,
        txn_id: None,
    })
}

/// The queue a row belongs to, if any.
pub(super) fn row_queue(key_space: &str, key: &[u8]) -> Option<usize> {
    let holds = |(space, prefix): &(&str, &[u8])| *space == key_space && key.starts_with(prefix);
    QUEUES.iter().position(holds)
}

/// The fronts of all queues of one storage. A front only ever rests on what one scan found while
/// no commit stored an earlier row, so a pass never misses a row, whatever its key.
#[derive(Debug, Default)]
pub(super) struct QueueFronts(Mutex<[Front; QUEUES.len()]>);

#[derive(Debug, Default)]
struct Front {
    /// The queue holds no row before this key.
    first: Option<ByteView>,
    /// How many rows the running commits store here, and the earliest key among them.
    storing_rows: usize,
    storing: Option<ByteView>,
    /// The running scans, each with the earliest key a commit stored since it began.
    scans: Vec<(u64, Option<ByteView>)>,
    last_scan: u64,
}

/// One running scan from the start of a queue. Dropped without `finish`, it leaves the front.
#[derive(Debug)]
pub(super) struct FrontScan<'a> {
    fronts: &'a QueueFronts,
    queue: usize,
    id: u64,
    /// Where the scan starts; none scans the whole queue.
    pub(super) first: Option<ByteView>,
}

impl QueueFronts {
    /// Begins a scan, which must open its snapshot after this.
    pub(super) fn begin_scan(&self, queue: usize) -> FrontScan<'_> {
        let mut fronts = self.0.lock();
        let front = &mut fronts[queue];
        front.last_scan += 1;
        let id = front.last_scan;
        // A commit that runs may show its rows only after the snapshot of this scan.
        front.scans.push((id, front.storing.clone()));
        FrontScan {
            fronts: self,
            queue,
            id,
            first: front.first.clone(),
        }
    }

    /// Moves the fronts back before a commit shows its `rows`; `end_commit` follows with the
    /// same rows, whatever became of the commit.
    pub(super) fn begin_commit<'a>(&self, rows: impl Iterator<Item = (usize, &'a ByteView)>) {
        let mut fronts = self.0.lock();
        for (queue, key) in rows {
            let front = &mut fronts[queue];
            front.storing_rows += 1;
            lower(&mut front.storing, key);
            if front.first.is_some() {
                lower(&mut front.first, key);
            }
            for (_, stored) in &mut front.scans {
                lower(stored, key);
            }
        }
    }

    pub(super) fn end_commit<'a>(&self, rows: impl Iterator<Item = (usize, &'a ByteView)>) {
        let mut fronts = self.0.lock();
        for (queue, _) in rows {
            let front = &mut fronts[queue];
            front.storing_rows = front.storing_rows.saturating_sub(1);
            if front.storing_rows == 0 {
                front.storing = None;
            }
        }
    }
}

impl FrontScan<'_> {
    /// Ends the scan at the first row it `found`: before it, and before every row stored since
    /// the scan began, the queue is empty. Answers whether one of those lies before its start.
    pub(super) fn finish(self, found: Option<&ByteView>) -> bool {
        let mut fronts = self.fronts.0.lock();
        let front = &mut fronts[self.queue];
        let Some(at) = front.scans.iter().position(|(id, _)| *id == self.id) else {
            return false;
        };
        let (_, stored) = front.scans.swap_remove(at);
        let missed = (stored.as_ref().zip(self.first.as_ref())).is_some_and(|(row, at)| row < at);
        let mut empty_before = found.cloned();
        if let Some(stored) = &stored {
            lower(&mut empty_before, stored);
        }
        let empty_before = empty_before.unwrap_or_else(|| ByteView::from(&EMPTY[..]));
        if (front.first.as_ref()).is_none_or(|first| *first < empty_before) {
            front.first = Some(empty_before);
        }
        missed
    }
}

impl Drop for FrontScan<'_> {
    fn drop(&mut self) {
        let mut fronts = self.fronts.0.lock();
        fronts[self.queue].scans.retain(|(id, _)| *id != self.id);
    }
}

/// Lowers `key` to `other`; without a key yet it becomes `other`.
fn lower(key: &mut Option<ByteView>, other: &ByteView) {
    if key.as_ref().is_none_or(|key| other < key) {
        *key = Some(other.clone());
    }
}
