//! Opens the node database, spawns the read and bulk pools, and builds the storage handle.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use aruna_core::errors::ConversionError;
use aruna_core::node::state::{author_series_row, decode_series};
use commonstorage::{Database, DatabaseKind, OpenOptions};

use crate::compaction::Compactor;
use crate::errors::StorageLibError;

use super::handle::{EFFECT_QUEUE_CAPACITY, OpenDatabase, QUEUE_CAPACITY, StorageHandle};
use super::hot_cache::{CacheWriter, HotCache};
use super::metrics::WorkerLifecycleGuard;
use super::persistence::FjallPersistPolicy;
use super::preimage::flush_empty;
use super::rebuild::running_rebuild;
use super::worker::{
    BULK_POOL_THREADS, FjallStorage, SlowCalls, Store, read_pool_threads, spawn_read_pool,
};

pub use aruna_core::persistence::{CACHE_BYTES, SLOW_CALL};

impl FjallStorage {
    #[tracing::instrument(name = "storage.open", level = "debug", fields(path = %path))]
    pub fn open(path: &str) -> Result<StorageHandle, StorageLibError> {
        Self::open_with_policy(path, FjallPersistPolicy::default())
    }

    #[doc(hidden)]
    pub fn open_test(path: &str) -> Result<StorageHandle, StorageLibError> {
        let (kind, policy) = (named_database()?, FjallPersistPolicy::default());
        Self::open_pools(kind, path, policy, CACHE_BYTES, SLOW_CALL, (1, 1))
    }

    #[tracing::instrument(
        name = "storage.open",
        level = "debug",
        fields(path = %path, persist_policy = policy.label())
    )]
    pub fn open_with_policy(
        path: &str,
        policy: FjallPersistPolicy,
    ) -> Result<StorageHandle, StorageLibError> {
        Self::open_with_cache(path, policy, CACHE_BYTES)
    }

    /// Opens the database with a block cache of `cache_bytes`.
    pub fn open_with_cache(
        path: &str,
        policy: FjallPersistPolicy,
        cache_bytes: u64,
    ) -> Result<StorageHandle, StorageLibError> {
        Self::open_with_threshold(path, policy, cache_bytes, SLOW_CALL)
    }

    /// Opens the database and reports calls that take at least `slow_after` as slow.
    pub fn open_with_threshold(
        path: &str,
        policy: FjallPersistPolicy,
        cache_bytes: u64,
        slow_after: Duration,
    ) -> Result<StorageHandle, StorageLibError> {
        Self::open_database(named_database()?, path, policy, cache_bytes, slow_after)
    }

    /// Opens the database of `kind` in `path`, which must not hold a database of another kind.
    pub fn open_database(
        kind: DatabaseKind,
        path: &str,
        policy: FjallPersistPolicy,
        cache_bytes: u64,
        slow_after: Duration,
    ) -> Result<StorageHandle, StorageLibError> {
        let pools = (read_pool_threads(), BULK_POOL_THREADS);
        Self::open_pools(kind, path, policy, cache_bytes, slow_after, pools)
    }

    fn open_pools(
        kind: DatabaseKind,
        path: &str,
        policy: FjallPersistPolicy,
        cache_bytes: u64,
        slow_after: Duration,
        pools: (usize, usize),
    ) -> Result<StorageHandle, StorageLibError> {
        let db = Database::open(kind, path, OpenOptions::new().cache_bytes(cache_bytes))?;

        let (mut sender, receivers) = StorageHandle::new();
        sender.author_series = read_series(&db)?;
        let usage_shadow = running_rebuild(&db)?;
        sender.cache = Some(Arc::new(HotCache::default()));
        sender.staged = Some(Arc::default());
        let database = db.clone();
        let _ = sender
            .database
            .set(OpenDatabase(Arc::new(move || database.clone())));
        let mut storage = Self::new(Store::new(db), policy, &sender, slow_after, pools);
        storage.usage_shadow = usage_shadow;
        let channel_closed = sender.metrics.channel_closed.clone();

        let worker = thread::spawn(move || {
            let _lifecycle = WorkerLifecycleGuard(channel_closed);
            storage.receive_loop(receivers);
            storage.close();
        });
        sender.worker.lock().replace(worker);

        Ok(sender)
    }

    fn close(self) {
        let Self {
            mut compactor,
            read_pool,
            bulk_read_pool,
            pool_threads,
            ..
        } = self;
        compactor
            .stopping
            .store(true, std::sync::atomic::Ordering::Release);
        drop((read_pool, bulk_read_pool));
        for reader in pool_threads {
            let _ = reader.join();
        }
        compactor.shutdown();
    }

    pub(super) fn new(
        store: Store,
        policy: FjallPersistPolicy,
        handle: &StorageHandle,
        slow_after: Duration,
        (read_threads, bulk_threads): (usize, usize),
    ) -> Self {
        let compactor = match store.db.strengths().deletes_in_place {
            true => Compactor::idle(),
            false => Compactor::spawn(),
        };
        let slow_calls = Arc::new(SlowCalls::new(slow_after));
        let (read_pool, mut pool_threads) = spawn_read_pool(
            store.clone(),
            compactor.handle(),
            (&slow_calls, &handle.metrics),
            read_threads,
            QUEUE_CAPACITY,
        );
        let (bulk_read_pool, bulk_threads) = spawn_read_pool(
            store.clone(),
            compactor.handle(),
            (&slow_calls, &handle.metrics),
            bulk_threads,
            EFFECT_QUEUE_CAPACITY,
        );
        pool_threads.extend(bulk_threads);
        flush_empty(&store);
        Self {
            store,
            persist_policy: policy,
            txns: HashMap::new(),
            transaction_cleanup: handle.transaction_cleanup.clone(),
            metrics: handle.metrics.clone(),
            slow_calls,
            read_pool,
            bulk_read_pool,
            pool_threads,
            compactor,
            deletes: HashMap::new(),
            swept: 0,
            commits: 0,
            txn_deletes: HashMap::new(),
            txn_usage: HashMap::new(),
            txn_parts: HashMap::new(),
            failed_txns: HashMap::new(),
            config_txns: HashSet::new(),
            usage_shadow: HashSet::new(),
            usage_views: HashSet::new(),
            txn_rows: HashMap::new(),
            cache: CacheWriter::new(handle.cache.clone()),
        }
    }
}

fn read_series(db: &Database) -> Result<u32, StorageLibError> {
    let (space, key) = author_series_row();
    let row = match db.existing_keyspace(space)? {
        Some(rows) => rows.get(&key)?,
        None => None,
    };
    let broken = |_| ConversionError::InvalidLength(format!("{space}/author_series"));
    Ok(decode_series(row.as_deref()).map_err(broken)?)
}

/// The database of the callers that name none, which are tests: `ARUNA_DATABASE` or the default.
fn named_database() -> Result<DatabaseKind, StorageLibError> {
    let Ok(name) = std::env::var("ARUNA_DATABASE") else {
        return Ok(DatabaseKind::default());
    };
    Ok(name.parse()?)
}
