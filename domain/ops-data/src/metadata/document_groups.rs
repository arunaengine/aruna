//! Finds the groups that have documents on this node, many small ones with one read.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, IterStart, StorageEffect};
use aruna_core::keyspaces::METADATA_INDEX_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::rows::decode;
use aruna_core::storage_entries::metadata_registry_key;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::GroupId;
use ulid::Ulid;

/// The rows of one read, between these two: more while a read finds several groups.
const FEWEST_ROWS: usize = 16;
const MOST_ROWS: usize = 256;

type GroupTurn = Result<Next<Vec<GroupId>>, IoError>;

/// The groups of `realm_id` that have a registry record here, in order. Each read goes on behind
/// the last group of the one before, so it skips most records of a large group.
#[derive(Debug, PartialEq)]
pub struct DocumentGroupsOperation {
    realm_id: RealmId,
    groups: Vec<GroupId>,
    rows: usize,
}

impl DocumentGroupsOperation {
    pub fn new(realm_id: RealmId) -> Self {
        Self {
            realm_id,
            groups: Vec::new(),
            rows: FEWEST_ROWS,
        }
    }

    fn read_after(&self, group_id: Option<GroupId>) -> GroupTurn {
        // No document has the largest id, so this is behind every record of the group.
        let last = Ulid::from_bytes([u8::MAX; 16]);
        let start = group_id.map(|id| IterStart::After(metadata_registry_key(id, last)));
        let read = StorageEffect::Iter {
            key_space: METADATA_INDEX_KEYSPACE,
            prefix: None,
            start,
            limit: self.rows,
            txn_id: None,
        };
        Ok(Next::Call(IoCall::from(Effect::Storage(read))))
    }
}

impl Operation for DocumentGroupsOperation {
    type Output = Vec<GroupId>;
    type Error = IoError;

    fn first(&mut self) -> GroupTurn {
        self.read_after(None)
    }

    fn next(&mut self, result: IoResult) -> GroupTurn {
        let (rows, more) = result.page()?;
        let (mut last, mut found) = (None::<GroupId>, 0);
        for (key, row) in &rows {
            if last.is_some_and(|group_id| key.starts_with(group_id.to_bytes().as_slice())) {
                continue;
            }
            let record: MetadataRegistryRecord = decode(row)?;
            if record.realm_id == self.realm_id {
                self.groups.push(record.group_id);
            }
            last = Some(record.group_id);
            found += 1;
        }
        if more.is_none() || last.is_none() {
            return Ok(Next::Done(std::mem::take(&mut self.groups)));
        }
        self.rows = match found {
            1 => (self.rows / 2).max(FEWEST_ROWS),
            _ => (self.rows * 2).min(MOST_ROWS),
        };
        self.read_after(last)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::metadata_api::public_record;
    use aruna_core::storage_entries::registry_write_entries;
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_runner::testing::write_entries;
    use aruna_storage::storage::memory::MemoryStorage;

    // Small and large groups are each found once, and small ones share a read.
    #[tokio::test]
    async fn finds_each_group() {
        let storage = MemoryStorage::open();
        let (mut entries, mut expected) = (Vec::new(), Vec::new());
        let realm_id = public_record(Ulid::nil(), Ulid::nil()).realm_id;
        for seed in 1..=300_u64 {
            let group_id = Ulid::from_parts(seed, 1);
            let documents = match seed {
                7 | 150 | 300 => 2 * MOST_ROWS as u64,
                _ => seed % 11 + 1,
            };
            for document in 1..=documents {
                let mut record = public_record(group_id, Ulid::from_parts(seed, document.into()));
                if seed == 20 {
                    record.realm_id = RealmId::from_bytes([9; 32]);
                }
                entries.extend(registry_write_entries(&record).unwrap());
            }
            expected.extend((seed != 20).then_some(group_id));
        }
        write_entries(&storage, entries).await;
        let before = storage.snapshot_metrics().requests_total;
        let context = DriverContext::storage_only(storage.clone());
        let groups = drive(DocumentGroupsOperation::new(realm_id), &context).await;
        assert_eq!(groups, Ok(expected));
        let reads = storage.snapshot_metrics().requests_total - before;
        assert!((1..60).contains(&reads), "{reads} reads for 300 groups");
    }
}
