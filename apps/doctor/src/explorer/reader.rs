//! Reads the rows of a stopped node's database: opens it, names its keyspaces, walks key ranges.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::Path;

use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE, prefix_upper_bound};
use aruna_core::persistence::CACHE_BYTES;
use aruna_core::structs::identity::node_layout::LAYOUT_NUMBER;
use fjall::{
    KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, Readable, Snapshot,
};

use super::ExplorerError;
use crate::repair::node_layout::{FJALL_MARKER, stored_layout};

/// A stored key with its value.
pub(super) type StoredPair = (Vec<u8>, Vec<u8>);
/// Pairs in key order, read as the iterator advances.
pub(super) type StoredPairs = Box<dyn Iterator<Item = Result<StoredPair, ExplorerError>> + Send>;

/// The database of a stopped node. It writes no row and opens only keyspaces that exist, so it
/// creates none.
pub(super) struct Reader {
    db: OptimisticTxDatabase,
    snapshot: Snapshot,
    keyspaces: BTreeMap<String, OptimisticTxKeyspace>,
}

impl Reader {
    /// Refuses a folder without a database, a database in use and one of another layout, whose
    /// rows would decode into the wrong fields.
    pub(super) fn open(database_path: &str) -> Result<Self, ExplorerError> {
        let path = Path::new(database_path);
        if !path.join(FJALL_MARKER).is_file() {
            return Err(ExplorerError::MissingDatabase(database_path.to_string()));
        }
        let builder = OptimisticTxDatabase::builder(path).cache_size(CACHE_BYTES);
        let db = match builder.open() {
            Err(fjall::Error::Locked) => {
                return Err(ExplorerError::Refused(format!(
                    "the database at {database_path} is in use; stop the node first, or name a \
                     restored backup"
                )));
            }
            opened => opened?,
        };
        let mut keyspaces = BTreeMap::new();
        for name in db.list_keyspace_names() {
            let rows = db.keyspace(&name, KeyspaceCreateOptions::default)?;
            keyspaces.insert(name.to_string(), rows);
        }
        let reader = Self {
            snapshot: db.read_tx(),
            db,
            keyspaces,
        };
        reader.check_layout()?;
        Ok(reader)
    }

    pub(super) fn keyspaces(&self) -> impl Iterator<Item = &str> {
        self.keyspaces.keys().map(String::as_str)
    }

    /// The rows of `keyspace` in `range`; a keyspace the database does not have holds none.
    pub(super) fn pairs(
        &self,
        keyspace: &str,
        range: KeyRange,
    ) -> Result<StoredPairs, ExplorerError> {
        let Some(rows) = (self.keyspaces.get(keyspace)).filter(|_| !range.is_empty()) else {
            return Ok(Box::new(std::iter::empty()));
        };
        // A direct read skips the files that cannot hold the key; a scan opens each of them.
        if let (Bound::Included(start), Bound::Included(end)) = (&range.start, &range.end)
            && start == end
        {
            let value = self.snapshot.get(rows, start)?;
            let pair = value.map(|value| Ok((start.clone(), value.to_vec())));
            return Ok(Box::new(pair.into_iter()));
        }
        let found = self.snapshot.range(rows, (range.start, range.end));
        Ok(Box::new(found.map(|entry| {
            let (key, value) = entry.into_inner()?;
            Ok((key.to_vec(), value.to_vec()))
        })))
    }

    fn check_layout(&self) -> Result<(), ExplorerError> {
        let stored = match stored_layout(&self.db)? {
            Some(LAYOUT_NUMBER) => return Ok(()),
            Some(number) => format!("layout {number}"),
            None => {
                let identity = KeyRange::exact(NODE_STATE_KEY.to_vec());
                if (self.pairs(NODE_STATE_KEYSPACE, identity)?)
                    .next()
                    .is_none()
                {
                    return Ok(());
                }
                "no layout number".to_string()
            }
        };
        Err(ExplorerError::Refused(format!(
            "the database holds {stored}, and this release reads layout {LAYOUT_NUMBER}; use the \
             aruna-doctor of the release that wrote it"
        )))
    }
}

/// The keys one scan visits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct KeyRange {
    pub(super) start: Bound<Vec<u8>>,
    pub(super) end: Bound<Vec<u8>>,
}

impl KeyRange {
    pub(super) fn all() -> Self {
        Self {
            start: Bound::Unbounded,
            end: Bound::Unbounded,
        }
    }

    pub(super) fn exact(key: Vec<u8>) -> Self {
        Self {
            start: Bound::Included(key.clone()),
            end: Bound::Included(key),
        }
    }

    pub(super) fn prefix(prefix: Vec<u8>) -> Self {
        let end = prefix_upper_bound(&prefix).map_or(Bound::Unbounded, Bound::Excluded);
        Self {
            start: Bound::Included(prefix),
            end,
        }
    }

    /// Whether the bounds cross, which a range scan of the store does not accept.
    fn is_empty(&self) -> bool {
        match (&self.start, &self.end) {
            (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
            (Bound::Included(start), Bound::Included(end)) => start > end,
            (Bound::Included(start) | Bound::Excluded(start), Bound::Excluded(end))
            | (Bound::Excluded(start), Bound::Included(end)) => start >= end,
        }
    }
}
