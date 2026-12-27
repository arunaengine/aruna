//! Counts the registry records of this node by group and shard from their small index rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::keyspaces::GROUP_UPDATED_KEYSPACE;
use aruna_core::metadata::record_counts::RecordCounts;
use aruna_core::metadata::{MetadataEffect, MetadataError, MetadataEvent};
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::rows::PrefixPages;
use aruna_core::storage_entries::{parse_group_updated, parse_updated_value};
use aruna_core::types::{GroupId, Key, Value};

use crate::metadata::registry_cache::cache_answer;

/// Rows of one read. Up to so many records are counted anew each time, which takes a few
/// milliseconds; the counts of more come from a table that is renewed in the background.
const COUNT_PAGE: usize = 4_096;

type Counts = Arc<RecordCounts>;
type CountTurn = Result<Next<Counts>, MetadataError>;

fn graph_call(effect: MetadataEffect) -> IoCall {
    IoCall::from(Effect::Metadata(effect))
}

fn count_rows(counts: &mut RecordCounts, rows: &[(Key, Value)]) -> Result<(), MetadataError> {
    for (key, value) in rows {
        let row = parse_group_updated(key).and_then(|(group_id, ..)| {
            let (public, placement) = parse_updated_value(value)?;
            Ok((group_id, public, placement))
        });
        let (group_id, public, placement) =
            row.map_err(|error| MetadataError::Backend(error.to_string()))?;
        counts.add(group_id, public, placement);
    }
    Ok(())
}

fn count_pages(group_id: Option<GroupId>) -> PrefixPages {
    let prefix = group_id.map(|group_id| group_id.to_bytes().to_vec());
    PrefixPages::new(
        GROUP_UPDATED_KEYSPACE,
        prefix.unwrap_or_default(),
        COUNT_PAGE,
    )
}

#[derive(Debug, PartialEq)]
enum CountStage {
    Cached,
    /// The first rows, with the kept table, if there is one, and whether it is fresh.
    First(Option<(Counts, bool)>),
    Scan,
}

/// The counts of the records of one group here, or of all groups: exact for a few thousand
/// records, else as old as the last scan. Fails with `HandleMissing` without a graph store.
#[derive(Debug, PartialEq)]
pub struct RecordCountsOperation {
    group_id: Option<GroupId>,
    stage: CountStage,
}

impl RecordCountsOperation {
    pub fn new(group_id: Option<GroupId>) -> Self {
        Self {
            group_id,
            stage: CountStage::Cached,
        }
    }

    /// Whether the asked records are too many to count them anew. Only a node with that many
    /// keeps counts at all.
    fn is_large(&self, counts: &RecordCounts) -> bool {
        self.group_id
            .is_none_or(|group_id| counts.of_group(group_id, None).total() > COUNT_PAGE as u64)
    }
}

impl Operation for RecordCountsOperation {
    type Output = Counts;
    type Error = MetadataError;

    fn first(&mut self) -> CountTurn {
        Ok(Next::Call(graph_call(MetadataEffect::RecordCounts)))
    }

    fn next(&mut self, result: IoResult) -> CountTurn {
        match std::mem::replace(&mut self.stage, CountStage::Scan) {
            CountStage::Cached => {
                let kept = kept_counts(result)?;
                if let Some((counts, true)) = &kept
                    && self.is_large(counts)
                {
                    return Ok(Next::Done(counts.clone()));
                }
                self.stage = CountStage::First(kept);
                Ok(Next::Call(count_pages(self.group_id).call()))
            }
            CountStage::First(kept) => {
                let (rows, more) = result.page()?;
                if more.is_none() {
                    let mut counts = RecordCounts::default();
                    count_rows(&mut counts, &rows)?;
                    return Ok(Next::Done(Arc::new(counts)));
                }
                match kept {
                    Some((counts, true)) if self.is_large(&counts) => Ok(Next::Done(counts)),
                    Some((counts, false)) if self.is_large(&counts) => Ok(Next::Then {
                        output: counts,
                        calls: vec![IoCall::background(CountScanOperation::new())],
                    }),
                    _ => Ok(Next::Call(IoCall::child(CountScanOperation::for_group(
                        self.group_id,
                    )))),
                }
            }
            CountStage::Scan => Ok(Next::Done(result.child::<Counts, MetadataError>()??)),
        }
    }
}

fn kept_counts(result: IoResult) -> Result<Option<(Counts, bool)>, MetadataError> {
    match cache_answer(result)? {
        MetadataEvent::RecordCounts { counts } => Ok(counts),
        other => Err(MetadataError::Backend(format!(
            "unexpected answer to the kept counts: {other:?}"
        ))),
    }
}

#[derive(Debug, PartialEq)]
enum ScanStage {
    Cached,
    Rows,
    Stored,
}

/// Counts all records of this node in one pass and keeps the table. Passes never overlap, and one
/// that finds a fresh table after waiting answers with it.
#[derive(Debug, PartialEq)]
pub struct CountScanOperation {
    pages: PrefixPages,
    counts: Counts,
    /// A group already seen past one page; a table that still shows it small cannot answer.
    large_group: Option<GroupId>,
    began_ms: u64,
    now_ms: u64,
    stage: ScanStage,
}

impl CountScanOperation {
    pub fn new() -> Self {
        Self::for_group(None)
    }

    fn for_group(large_group: Option<GroupId>) -> Self {
        Self {
            pages: count_pages(None),
            counts: Counts::default(),
            large_group,
            began_ms: 0,
            now_ms: 0,
            stage: ScanStage::Cached,
        }
    }
}

impl Default for CountScanOperation {
    fn default() -> Self {
        Self::new()
    }
}

impl Operation for CountScanOperation {
    type Output = Counts;
    type Error = MetadataError;

    fn hold_scope(&self) -> Option<HoldScope> {
        Some(HoldScope::RecordCounts)
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }

    fn first(&mut self) -> CountTurn {
        Ok(Next::Call(graph_call(MetadataEffect::RecordCounts)))
    }

    fn next(&mut self, result: IoResult) -> CountTurn {
        match self.stage {
            ScanStage::Cached => {
                if let Some((counts, true)) = kept_counts(result)?
                    && (self.large_group).is_none_or(|group_id| {
                        counts.of_group(group_id, None).total() > COUNT_PAGE as u64
                    })
                {
                    return Ok(Next::Done(counts));
                }
                self.began_ms = self.now_ms;
                self.stage = ScanStage::Rows;
                Ok(Next::Call(self.pages.call()))
            }
            ScanStage::Rows => {
                let rows = self.pages.take(result)?;
                count_rows(Arc::make_mut(&mut self.counts), &rows)?;
                if !self.pages.done() {
                    return Ok(Next::Call(self.pages.call()));
                }
                self.stage = ScanStage::Stored;
                Ok(Next::Call(graph_call(MetadataEffect::KeepCounts {
                    counts: self.counts.clone(),
                    took_ms: self.now_ms.saturating_sub(self.began_ms),
                })))
            }
            ScanStage::Stored => {
                cache_answer(result)?;
                Ok(Next::Done(std::mem::take(&mut self.counts)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::metadata_api::metadata_test;
    use aruna_core::storage_entries::group_updated_key;
    use aruna_runner::driver::drive;
    use aruna_runner::testing::write_entries;
    use aruna_storage::storage::handle::StorageHandle;
    use ulid::Ulid;

    async fn seed_group(storage: &StorageHandle, group_id: GroupId, count: u64) {
        let mut value = [0u8; 21];
        value[0] = 1;
        let value = Value::from(value.to_vec());
        let entries = (1..=count)
            .map(|at| {
                (
                    GROUP_UPDATED_KEYSPACE,
                    group_updated_key(group_id, at, Ulid::from_parts(at, 1)),
                    value.clone(),
                )
            })
            .collect();
        write_entries(storage, entries).await;
    }

    // A group that grows past COUNT_PAGE while the kept table is fresh must trigger a rescan
    // instead of returning the old small count from the kept table.
    #[tokio::test]
    async fn grown_group_recounts() {
        let test = metadata_test();
        let storage = &test.context.storage_handle;
        let large = COUNT_PAGE as u64 + 10;
        let first = Ulid::from_parts(1, 1);
        let second = Ulid::from_parts(2, 1);
        let third = Ulid::from_parts(3, 1);
        seed_group(storage, first, large).await;

        let initial = drive(RecordCountsOperation::new(None), &test.context)
            .await
            .expect("initial count");
        assert_eq!(initial.of_group(first, None).total(), large);

        seed_group(storage, second, large).await;
        let grown = drive(RecordCountsOperation::new(Some(second)), &test.context)
            .await
            .expect("grown group count");
        assert_eq!(grown.of_group(second, None).total(), large);

        // The same holds when the kept table is already expired.
        test.context
            .graph_handle
            .as_ref()
            .expect("graph handle")
            .expire_caches();
        seed_group(storage, third, large).await;
        let expired = drive(RecordCountsOperation::new(Some(third)), &test.context)
            .await
            .expect("expired grown group count");
        assert_eq!(expired.of_group(third, None).total(), large);
    }
}
