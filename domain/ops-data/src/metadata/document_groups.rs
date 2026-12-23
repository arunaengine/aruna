//! Finds the groups that have documents on this node, with one read per group.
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

type GroupTurn = Result<Next<Vec<GroupId>>, IoError>;

/// The groups of `realm_id` that have a registry record here, in order. It reads the first
/// record of each group and skips the others.
#[derive(Debug, PartialEq)]
pub struct DocumentGroupsOperation {
    realm_id: RealmId,
    groups: Vec<GroupId>,
}

impl DocumentGroupsOperation {
    pub fn new(realm_id: RealmId) -> Self {
        Self {
            realm_id,
            groups: Vec::new(),
        }
    }

    fn first_after(group_id: Option<GroupId>) -> GroupTurn {
        // No document has the largest id, so this is behind every record of the group.
        let last = Ulid::from_bytes([u8::MAX; 16]);
        let start = group_id.map(|id| IterStart::After(metadata_registry_key(id, last)));
        let read = StorageEffect::Iter {
            key_space: METADATA_INDEX_KEYSPACE,
            prefix: None,
            start,
            limit: 1,
            txn_id: None,
        };
        Ok(Next::Call(IoCall::from(Effect::Storage(read))))
    }
}

impl Operation for DocumentGroupsOperation {
    type Output = Vec<GroupId>;
    type Error = IoError;

    fn first(&mut self) -> GroupTurn {
        Self::first_after(None)
    }

    fn next(&mut self, result: IoResult) -> GroupTurn {
        let (rows, _) = result.page()?;
        let Some((_, row)) = rows.first() else {
            return Ok(Next::Done(std::mem::take(&mut self.groups)));
        };
        let record: MetadataRegistryRecord = decode(row)?;
        if record.realm_id == self.realm_id {
            self.groups.push(record.group_id);
        }
        Self::first_after(Some(record.group_id))
    }
}
