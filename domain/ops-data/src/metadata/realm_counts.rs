//! Counts a realm's live metadata documents and its groups.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::GROUP_KEYSPACE;
use aruna_core::metadata::MetadataError;
use aruna_core::metadata::record_counts::RecordCounts;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::cover::ShardSet;
use aruna_core::rows::{PrefixPages, decode};
use aruna_core::structs::identity::group::Group;
use aruna_core::structs::identity::realm::RealmId;
use thiserror::Error;

use crate::metadata::record_counts::RecordCountsOperation;

const GROUP_PAGE_SIZE: usize = 1_000;

#[derive(Debug, Error, PartialEq)]
pub enum RealmCountError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error(transparent)]
    Metadata(#[from] MetadataError),
}

/// Count of the live metadata documents this node holds, those of the given shards only,
/// unfiltered by readability. `None` without a metadata subsystem. Only document volume is
/// disclosed, never a per-caller glob evaluation.
#[derive(Debug, PartialEq)]
pub struct RealmDocumentsOperation {
    shards: Option<ShardSet>,
}

impl RealmDocumentsOperation {
    pub fn new(shards: Option<ShardSet>) -> Self {
        Self { shards }
    }
}

impl Operation for RealmDocumentsOperation {
    type Output = Option<u64>;
    type Error = RealmCountError;

    fn first(&mut self) -> Result<Next<Option<u64>>, RealmCountError> {
        let counts = RecordCountsOperation::new(None);
        Ok(Next::Call(IoCall::child(counts)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<u64>>, RealmCountError> {
        let counts = match result.child::<Arc<RecordCounts>, MetadataError>()? {
            Ok(counts) => counts,
            Err(MetadataError::HandleMissing) => return Ok(Next::Done(None)),
            Err(error) => return Err(error.into()),
        };
        let shards = self.shards.as_ref();
        let groups = counts.groups();
        let total = groups.map(|group_id| counts.of_group(group_id, shards).total());
        Ok(Next::Done(Some(total.sum())))
    }
}

/// Number of stored groups belonging to one realm, from bounded pages of one snapshot.
#[derive(Debug, PartialEq)]
pub struct RealmGroupsOperation {
    realm_id: RealmId,
    pages: PrefixPages,
    count: u64,
}

impl RealmGroupsOperation {
    pub fn new(realm_id: RealmId) -> Self {
        Self {
            realm_id,
            pages: PrefixPages::new(GROUP_KEYSPACE, Vec::new(), GROUP_PAGE_SIZE),
            count: 0,
        }
    }
}

impl Operation for RealmGroupsOperation {
    type Output = u64;
    type Error = RealmCountError;

    fn first(&mut self) -> Result<Next<u64>, RealmCountError> {
        Ok(Next::Call(self.pages.call()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<u64>, RealmCountError> {
        for (_, value) in self.pages.take(result)? {
            if decode::<Group>(&value)?.realm_id == self.realm_id {
                self.count += 1;
            }
        }
        if self.pages.done() {
            return Ok(Next::Done(self.count));
        }
        Ok(Next::Call(self.pages.call()))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::calls::ChildOutcome;
    use aruna_core::rows::encode;
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_core::types::{Key, Value};
    use aruna_core::user::id::UserId;
    use ulid::Ulid;

    use super::*;

    fn realm() -> RealmId {
        RealmId::from_bytes([7; 32])
    }

    fn other_realm() -> RealmId {
        RealmId::from_bytes([9; 32])
    }

    fn group_row(realm_id: RealmId) -> (Key, Value) {
        let group = Group {
            display_name: "group".to_string(),
            group_id: Ulid::from_parts(1, 3),
            realm_id,
            roles: Default::default(),
            owner: UserId::nil(realm_id),
        };
        (Key::from(vec![1]), encode(&group).unwrap())
    }

    fn counted(answer: Result<Arc<RecordCounts>, MetadataError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(answer))
    }

    // Private documents and those of every group count, but only in the asked shards.
    #[test]
    fn counts_asked_shards() {
        let placement = |shard| PlacementRef {
            strategy_id: Ulid::from_parts(6, 6),
            shard,
        };
        let mut counts = RecordCounts::default();
        for (group, public, shard) in [(1, true, 1), (1, false, 1), (2, true, 1), (2, true, 2)] {
            counts.add(Ulid::from_parts(group, 1), public, placement(shard));
        }
        let counts = Arc::new(counts);
        let shards = [placement(1)].into_iter().collect();
        for (shards, total) in [(None, 4), (Some(shards), 3)] {
            let mut count = RealmDocumentsOperation::new(shards);
            let read = IoCall::child(RecordCountsOperation::new(None));
            assert_eq!(count.first(), Ok(Next::Call(read)));
            let answer = count.next(counted(Ok(counts.clone())));
            assert_eq!(answer, Ok(Next::Done(Some(total))));
        }
    }

    #[test]
    fn missing_handle_unknown() {
        // An absent count must stay distinguishable from zero documents.
        let mut count = RealmDocumentsOperation::new(None);
        let answer = count.next(counted(Err(MetadataError::HandleMissing)));
        assert_eq!(answer, Ok(Next::Done(None)));
    }

    #[test]
    fn backend_failure_fails() {
        let mut count = RealmDocumentsOperation::new(None);
        let answer = count.next(counted(Err(MetadataError::ChannelClosed)));
        let expected = RealmCountError::Metadata(MetadataError::ChannelClosed);
        assert_eq!(answer, Err(expected));
    }

    #[test]
    fn groups_span_pages() {
        let mut count = RealmGroupsOperation::new(realm());
        assert_eq!(count.transaction(), TransactionMode::ReadSnapshot);
        let first = IoCall::Page {
            space: GROUP_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: None,
            limit: GROUP_PAGE_SIZE,
        };
        assert_eq!(count.first(), Ok(Next::Call(first)));
        let next = Key::from(vec![1]);
        let answer = count.next(IoResult::Page {
            rows: vec![group_row(realm()), group_row(other_realm())],
            next: Some(next.clone()),
        });
        let second = IoCall::Page {
            space: GROUP_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: Some(next),
            limit: GROUP_PAGE_SIZE,
        };
        assert_eq!(answer, Ok(Next::Call(second)));
        let answer = count.next(IoResult::Page {
            rows: vec![group_row(realm())],
            next: None,
        });
        assert_eq!(answer, Ok(Next::Done(2)));
    }

    #[test]
    fn broken_group_fails() {
        let mut count = RealmGroupsOperation::new(realm());
        let answer = count.next(IoResult::Page {
            rows: vec![(Key::from(vec![1]), Value::from(b"not a group".to_vec()))],
            next: None,
        });
        assert!(matches!(
            answer,
            Err(RealmCountError::Io(IoError::Codec(_)))
        ));
    }
}
