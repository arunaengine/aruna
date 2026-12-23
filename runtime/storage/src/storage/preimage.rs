//! Keeps the rows a usage rebuild reads as they were when it began and reads them back that way.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The first change of a row after the rebuild began stores its earlier value in the same commit.
// A resumed walk reads those values over its own snapshot, so it sees the rows it began with.

use std::collections::BTreeMap;

use aruna_core::effects::IterStart;
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::USAGE_PREIMAGE_KEYSPACE;
use aruna_core::structs::storage::usage::USAGE_SOURCE_KEYSPACES;
use byteview::ByteView;
use commonstorage::{Readable, Snapshot, WriteTransaction};
use tracing::warn;

use super::worker::{FjallStorage, Store, iterate_page};

type PageResult = (Vec<(ByteView, ByteView)>, Option<ByteView>);

/// Value tag of a row that did not exist when the rebuild began.
const ABSENT: u8 = 0;
const PRESENT: u8 = 1;

pub(super) fn is_source(key_space: &str) -> bool {
    USAGE_SOURCE_KEYSPACES.contains(&key_space)
}

/// The keyspace name and a zero byte, which no keyspace name contains.
fn tag(key_space: &str) -> Vec<u8> {
    let mut tag = key_space.as_bytes().to_vec();
    tag.push(0);
    tag
}

pub(super) fn tagged(key_space: &str, key: &[u8]) -> ByteView {
    let mut row = tag(key_space);
    row.extend_from_slice(key);
    ByteView::from(row)
}

/// Releases the write log of the kept values at open if only that holds them, since a restart
/// replays clears.
pub(super) fn flush_empty(store: &Store) {
    let Ok(Some(kept)) = store.existing_keyspace(USAGE_PREIMAGE_KEYSPACE) else {
        return;
    };
    if kept.disk_bytes() == 0
        && let Err(error) = kept.release_journal()
    {
        warn!(%error, "Old journals stay until the kept values flush");
    }
}

/// The kept row of a source row that held `value` when the rebuild began.
pub(super) fn kept_row(value: Option<&[u8]>) -> ByteView {
    match value {
        Some(value) => ByteView::from([&[PRESENT][..], value].concat()),
        None => ByteView::from(vec![ABSENT]),
    }
}

pub(super) fn kept_value(row: &[u8]) -> Result<Option<ByteView>, StorageError> {
    match row.split_first() {
        Some((&PRESENT, value)) => Ok(Some(ByteView::from(value))),
        Some((&ABSENT, [])) => Ok(None),
        _ => Err(StorageError::ReadError("malformed rebuild preimage".into())),
    }
}

fn read_error(error: impl std::fmt::Display) -> StorageError {
    StorageError::ReadError(error.to_string())
}

impl FjallStorage {
    /// Stages in `tx` the value each source row had at the last commit, unless a value is kept
    /// already. Only this worker commits, so nothing lands between this read and the commit.
    pub(super) fn keep_preimages<'a>(
        &self,
        tx: &mut WriteTransaction,
        rows: impl IntoIterator<Item = (&'a str, &'a ByteView)>,
    ) -> Result<(), StorageError> {
        if self.usage_shadow.is_empty() {
            return Ok(());
        }
        self.store.resolve_keyspace(USAGE_PREIMAGE_KEYSPACE)?;
        self.keep_values(&self.store.db.snapshot(), tx, rows)
    }

    /// Stages in `tx` the value each source row has in `state`, unless one is kept there already.
    /// It runs within a commit, which must not create the keyspace of the kept values.
    pub(super) fn keep_values<'a>(
        &self,
        state: &impl Readable,
        tx: &mut WriteTransaction,
        rows: impl IntoIterator<Item = (&'a str, &'a ByteView)>,
    ) -> Result<(), StorageError> {
        let mut rows = rows.into_iter().filter(|(space, _)| is_source(space));
        let Some(first) = rows.next().filter(|_| !self.usage_shadow.is_empty()) else {
            return Ok(());
        };
        let kept = self.store.existing_keyspace(USAGE_PREIMAGE_KEYSPACE)?;
        let kept = kept.ok_or_else(|| StorageError::KeyspaceError("no kept values".into()))?;
        for (key_space, key) in std::iter::once(first).chain(rows) {
            let row = tagged(key_space, key);
            if state.get(&kept, &row).map_err(read_error)?.is_some() {
                continue;
            }
            let keyspace = self.store.resolve_keyspace(key_space)?;
            let value = state.get(&keyspace, key).map_err(read_error)?;
            tx.insert(kept.clone(), row, kept_row(value.as_deref()));
        }
        Ok(())
    }

    /// Remembers the source rows a write transaction changed; their values are kept at commit.
    pub(super) fn note_rows<'a>(
        &mut self,
        txn_id: ulid::Ulid,
        rows: impl IntoIterator<Item = (&'static str, &'a ByteView)>,
    ) {
        let rows = rows.into_iter().filter(|(space, _)| is_source(space));
        let noted = rows.map(|(space, key)| (space, key.clone()));
        let mut noted = noted.peekable();
        if noted.peek().is_some() {
            self.txn_rows.entry(txn_id).or_default().extend(noted);
        }
    }

    /// Drops every kept value; called only while no rebuild runs.
    pub(super) fn clear_preimages(&self) -> Result<(), StorageError> {
        let kept = self.store.resolve_keyspace(USAGE_PREIMAGE_KEYSPACE)?;
        kept.clear().map_err(|error| {
            self.metrics.refuse_writes(&self.store.db, &error);
            StorageError::WriteError(error.to_string())
        })
    }

    /// Reads `key` as it was when the rebuild began.
    pub(super) fn view_get(
        &self,
        snapshot: &Snapshot,
        key_space: &str,
        key: &[u8],
    ) -> Result<Option<ByteView>, StorageError> {
        if is_source(key_space)
            && let Some(kept) = self.store.existing_keyspace(USAGE_PREIMAGE_KEYSPACE)?
            && let Some(row) = snapshot
                .get(&kept, tagged(key_space, key))
                .map_err(read_error)?
        {
            return kept_value(row.as_ref());
        }
        let Some(keyspace) = self.store.existing_keyspace(key_space)? else {
            return Ok(None);
        };
        snapshot.get(&keyspace, key).map_err(read_error)
    }

    /// One page of `key_space` as it was when the rebuild began: the snapshot's rows with the
    /// kept values laid over them, up to the last key both pages cover.
    pub(super) fn view_page(
        &self,
        snapshot: &Snapshot,
        key_space: &str,
        prefix: Option<&ByteView>,
        start: Option<&IterStart>,
        limit: usize,
    ) -> Result<PageResult, StorageError> {
        let (rows, next) = match self.store.existing_keyspace(key_space)? {
            Some(keyspace) => iterate_page(snapshot, &keyspace, prefix, start, limit)?,
            None => (Vec::new(), None),
        };
        let kept = match self.store.existing_keyspace(USAGE_PREIMAGE_KEYSPACE)? {
            Some(kept) if is_source(key_space) => kept,
            _ => return Ok((rows, next)),
        };
        if let Some(IterStart::Before(_)) = start {
            return Err(StorageError::InvalidEffect);
        }
        let (kept_prefix, kept_start) = kept_cursor(key_space, prefix, start);
        let kept_page = iterate_page(
            snapshot,
            &kept,
            Some(&kept_prefix),
            kept_start.as_ref(),
            limit,
        )?;
        merge_kept(key_space, (rows, next), kept_page, limit)
    }
}

/// The prefix and start of the kept rows that match a page of `key_space`.
pub(super) fn kept_cursor(
    key_space: &str,
    prefix: Option<&ByteView>,
    start: Option<&IterStart>,
) -> (ByteView, Option<IterStart>) {
    let kept_prefix = tagged(key_space, prefix.map_or(&[][..], |prefix| prefix.as_ref()));
    let kept_start = start.map(|start| match start {
        IterStart::After(key) => IterStart::After(tagged(key_space, key)),
        IterStart::At(key) => IterStart::At(tagged(key_space, key)),
        IterStart::Before(key) => IterStart::Before(tagged(key_space, key)),
    });
    (kept_prefix, kept_start)
}

/// Lays a page of kept values over a page of `key_space` rows, up to the last key both cover.
pub(super) fn merge_kept(
    key_space: &str,
    (rows, next): PageResult,
    (values, kept_next): PageResult,
    limit: usize,
) -> Result<PageResult, StorageError> {
    let tag = tag(key_space);
    let strip = |key: &ByteView| ByteView::from(&key.as_ref()[tag.len()..]);
    // A page that ended early covers keys only up to its last row.
    let bound = [
        next.and(rows.last().map(|(key, _)| key.clone())),
        kept_next.and(values.last().map(|(key, _)| strip(key))),
    ]
    .into_iter()
    .flatten()
    .min();
    let mut merged: BTreeMap<ByteView, Option<ByteView>> = rows
        .into_iter()
        .map(|(key, value)| (key, Some(value)))
        .collect();
    for (key, row) in values {
        merged.insert(strip(&key), kept_value(row.as_ref())?);
    }
    let mut page: Vec<(ByteView, ByteView)> = merged
        .into_iter()
        .filter(|(key, _)| bound.as_ref().is_none_or(|bound| key <= bound))
        .filter_map(|(key, value)| value.map(|value| (key, value)))
        .collect();
    if page.len() > limit {
        page.truncate(limit);
        let last = page.last().map(|(key, _)| key.clone());
        return Ok((page, last));
    }
    Ok((page, bound))
}
