//! Counts storage requests, errors and in-flight work, latches the close and drain flags, and
//! keeps what a liveness probe reads: refused writes and how long the current call runs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use parking_lot::{Mutex, RwLock};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use aruna_core::telemetry::{LatencyAggregator, duration_ms};
use commonstorage::{Database, Error, ErrorKind};
use tokio::sync::Notify;
use tracing::error;

/// A commit may honestly wait while the database compacts 30 tables of 64 MiB: 2 GiB read and
/// written again take over 7 minutes at 10 MB/s. One fsync takes seconds, so no slow disk needs
/// longer.
pub(super) const STUCK_AFTER: Duration = Duration::from_secs(10 * 60);

// Unbiased queue-wait vs service histograms for every storage effect, keyed
// by operation kind and keyspace, flushed as `latency.summary` INFO lines.
static STORAGE_LATENCY: LazyLock<LatencyAggregator> =
    LazyLock::new(|| LatencyAggregator::new("storage"));

pub(super) fn record_storage_call(
    operation: &'static str,
    key_space: Option<&str>,
    queue_wait: Duration,
    service: Duration,
) {
    let now = Instant::now();
    match key_space {
        Some(key_space) => STORAGE_LATENCY.record_split(
            &format!("{operation}:{key_space}"),
            queue_wait,
            service,
            now,
        ),
        None => STORAGE_LATENCY.record_split(operation, queue_wait, service, now),
    }
}

tokio::task_local! {
    /// Set once storage left a call of the watched request without an answer.
    pub(super) static UNANSWERED: Arc<AtomicBool>;
}

#[derive(Debug, Default)]
pub(super) struct StorageMetrics {
    pub(super) requests_total: AtomicU64,
    pub(super) errors_total: AtomicU64,
    pub(super) conflicts_total: AtomicU64,
    /// Errors that end the request. Conflicts are excluded: callers retry them,
    /// and the retry is counted again under `requests_total`.
    pub(super) failed_total: AtomicU64,
    pub(super) in_flight: AtomicU64,
    pub(super) channel_closed: Arc<AtomicBool>,
    /// Latched once the database refuses writes until it reopens, as after a failed commit.
    pub(super) writes_refused: AtomicBool,
    /// Whether a write found the disk full and none was stored since.
    pub(super) disk_full: AtomicBool,
    /// Latched once the node found a sync database of an earlier release beside its own.
    pub(super) old_stores: AtomicBool,
    pub(super) call_clock: CallClock,
    /// The clocks of the read pool threads.
    pub(super) read_clocks: Mutex<Vec<Arc<CallClock>>>,
    pub(super) closed: AtomicBool,
    /// Latched when the shutdown drain timed out. The worker reads it before it
    /// starts any mutation, so nothing already queued can commit behind the
    /// final `sync_all`.
    pub(super) mutations_fenced: Arc<AtomicBool>,
    /// Serializes closing with mutating enqueues. Closing takes the write lock;
    /// dispatch holds a read lock through its check and send, so writes are queued
    /// before the final `SyncAll` or rejected after the close.
    pub(super) close_lock: RwLock<()>,
    pub(super) rejected_writes: AtomicU64,
    /// Raised after each commit attempt that may have changed a realm config row.
    pub(super) config_changes: AtomicU64,
    pub(super) last_error: Mutex<Option<String>>,
    /// Woken when `in_flight` falls to zero, so the shutdown barrier does not poll.
    pub(super) drained: Notify,
}

impl StorageMetrics {
    /// Latches the refusal once `database` takes no writes after `error`, and notes a full disk.
    pub(super) fn refuse_writes(&self, database: &Database, error: &Error) {
        if error.kind() == ErrorKind::OutOfSpace {
            self.disk_full.store(true, Ordering::Relaxed);
        }
        if database.is_refused() && !self.writes_refused.swap(true, Ordering::Relaxed) {
            error!(
                event = "storage.writes.refused",
                error = %error,
                "Storage refuses writes until the node restarts; reads go on"
            );
        }
    }

    /// Notes a stored write, which a full disk would have refused. A database that refuses writes
    /// still ends transactions without any.
    pub(super) fn note_stored(&self) {
        if self.disk_full.load(Ordering::Relaxed) && !self.writes_refused.load(Ordering::Relaxed) {
            self.disk_full.store(false, Ordering::Relaxed);
        }
    }

    /// Why storage takes no writes; its reads go on.
    pub(super) fn refused(&self) -> Option<StorageFault> {
        let disk_full = self.disk_full.load(Ordering::Relaxed);
        match self.writes_refused.load(Ordering::Relaxed) {
            true if disk_full => Some(StorageFault::DiskFull),
            true => Some(StorageFault::WritesRefused),
            false => disk_full.then_some(StorageFault::SpaceNeeded),
        }
    }

    /// Reads flags only, so a probe never waits for the storage thread or the disk.
    pub(super) fn fault_at(&self, now: Instant) -> Option<StorageFault> {
        if self.channel_closed.load(Ordering::Relaxed) {
            return Some(StorageFault::WorkerDead);
        }
        // A database that goes on once some space is free needs no restart.
        if let Some(refused) = self
            .refused()
            .filter(|fault| *fault != StorageFault::SpaceNeeded)
        {
            return Some(refused);
        }
        if self.old_stores.load(Ordering::Relaxed) {
            return Some(StorageFault::OldStores);
        }
        let read_clocks = self.read_clocks.lock();
        let reads = read_clocks.iter().filter_map(|clock| clock.running(now));
        let running = reads.chain(self.call_clock.running(now)).max()?;
        (running >= STUCK_AFTER).then_some(StorageFault::WorkerStuck(running))
    }
}

/// Why storage does not work; a restart of the node clears it once its cause is repaired.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StorageFault {
    #[error("storage worker dead")]
    WorkerDead,
    #[error("storage refuses writes after a failed flush or sync; restart the node")]
    WritesRefused,
    #[error(
        "storage refuses writes since the disk is full; free some space, then restart the node"
    )]
    DiskFull,
    /// The database goes on by itself once a write fits again.
    #[error("storage takes no writes while the disk is full; free some space, then try again")]
    SpaceNeeded,
    /// Only the fault of one request; the storage itself may work.
    #[error(
        "storage did not answer in time; a change may have been stored, so look before you repeat it"
    )]
    Unanswered,
    #[error("storage worker stuck in one call for {} s; restart the node", .0.as_secs())]
    WorkerStuck(Duration),
    #[error(
        "the node does not start: an earlier release kept its document sync state or its metadata \
         graphs in a database of its own, and this release would lose them. Only data of the \
         releases 3.0.0-alpha.159, 3.0.0-alpha.231 and 3.0.0-alpha.232 can be brought here, with \
         `aruna-doctor migrate`. For any other, start the release that wrote the data; the log \
         names the folders"
    )]
    OldStores,
}

/// When the storage thread began its current call, in milliseconds after `epoch` counted from
/// one; zero while it waits for work.
#[derive(Debug)]
pub(super) struct CallClock {
    epoch: Instant,
    begun: AtomicU64,
}

impl Default for CallClock {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            begun: AtomicU64::new(0),
        }
    }
}

impl CallClock {
    pub(super) fn begin(&self, now: Instant) {
        self.begun.store(self.tick(now), Ordering::Relaxed);
    }

    pub(super) fn idle(&self) {
        self.begun.store(0, Ordering::Relaxed);
    }

    pub(super) fn running(&self, now: Instant) -> Option<Duration> {
        match self.begun.load(Ordering::Relaxed) {
            0 => None,
            begun => Some(Duration::from_millis(self.tick(now).saturating_sub(begun))),
        }
    }

    fn tick(&self, now: Instant) -> u64 {
        duration_ms(now.saturating_duration_since(self.epoch)).saturating_add(1)
    }
}

/// Decrements `in_flight` when an accepted effect completes or is discarded.
#[doc(hidden)]
pub struct InFlightGuard(Arc<StorageMetrics>);

impl InFlightGuard {
    pub(super) fn acquire(metrics: &Arc<StorageMetrics>) -> Self {
        metrics.in_flight.fetch_add(1, Ordering::AcqRel);
        Self(metrics.clone())
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.0.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.drained.notify_waiters();
        }
    }
}

pub(super) struct WorkerLifecycleGuard(pub(super) Arc<AtomicBool>);

impl Drop for WorkerLifecycleGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StorageMetricsSnapshot {
    pub requests_total: u64,
    pub errors_total: u64,
    pub conflicts_total: u64,
    /// Errors that ended the request, excluding the conflicts callers retry.
    pub failed_total: u64,
    pub channel_closed: bool,
    pub closed: bool,
    pub rejected_writes: u64,
    pub last_error: Option<String>,
}
