//! Counts the documents of this node that a caller may read, from the kept counts per group.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::metadata::MetadataError;
use aruna_core::metadata::api::MetadataListOrder;
use aruna_core::metadata::record_counts::RecordCounts;
use aruna_core::operation::Operation;
use aruna_core::placement::cover::ShardSet;

use super::access::{ReadAccess, ReadAccessOperation};
use super::{AuthContext, GroupId, MetadataApiError, RealmId};
use crate::metadata::listing_page::{RecordPage, RecordPageOperation, RecordWalk};
use crate::metadata::live_records::LiveRecordsError;
use crate::metadata::record_counts::RecordCountsOperation;

type Counts = Arc<RecordCounts>;
type CountTurn = Result<Next<Option<usize>>, MetadataApiError>;

/// Private documents with mixed rights that are looked at one by one.
const LOOKED_AT: usize = 2_048;
/// Groups whose rights one count reads. With more, a page would wait for its total alone.
const COUNTED_GROUPS: usize = 1_024;

/// How many documents of one group, or of all, in the asked shards the caller may read here.
/// Where its rights part the documents of a group, they are looked at one by one. `None` when
/// these or the groups are too many for that.
#[derive(Debug, PartialEq)]
pub struct ShownCountOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    group_id: Option<GroupId>,
    shards: Option<ShardSet>,
    stage: ShownStage,
}

#[derive(Debug, PartialEq)]
enum ShownStage {
    Counts,
    Access(Counts),
    Mixed(Box<Mixed>),
}

/// The groups whose documents are looked at, and what is counted so far.
#[derive(Debug, PartialEq)]
struct Mixed {
    access: ReadAccess,
    groups: Vec<GroupId>,
    shown: usize,
}

impl ShownCountOperation {
    pub fn new(
        (realm_id, auth): (RealmId, Option<AuthContext>),
        (group_id, shards): (Option<GroupId>, Option<ShardSet>),
    ) -> Self {
        Self {
            realm_id,
            auth,
            group_id,
            shards,
            stage: ShownStage::Counts,
        }
    }

    fn groups(&self, counts: &RecordCounts) -> Vec<GroupId> {
        let asked = |group_id: &GroupId| self.group_id.is_none_or(|asked| asked == *group_id);
        counts.groups().filter(asked).collect()
    }

    fn counted(&mut self, counts: &RecordCounts, access: ReadAccess) -> CountTurn {
        let (mut shown, mut mixed, mut open) = (0, Vec::new(), 0);
        for group_id in self.groups(counts) {
            let counts = counts.of_group(group_id, self.shards.as_ref());
            let readable = access.group_access(self.realm_id, group_id);
            let part = |count: u64, all: Option<bool>| match (count, all) {
                (0, _) | (_, Some(false)) => Some(0),
                (count, Some(true)) => Some(count),
                (_, None) => None,
            };
            let public = part(counts.public, readable.public);
            match public.zip(part(counts.private, readable.private)) {
                Some((public, private)) => shown += public + private,
                None => {
                    open += counts.total();
                    mixed.push(group_id);
                }
            }
        }
        if open > LOOKED_AT as u64 {
            return Ok(Next::Done(None));
        }
        self.look(Mixed {
            access,
            groups: mixed,
            shown: usize::try_from(shown).unwrap_or(usize::MAX),
        })
    }

    /// Reads the documents of the last group whose rights are mixed.
    fn look(&mut self, mixed: Mixed) -> CountTurn {
        let Some(group_id) = mixed.groups.last().copied() else {
            return Ok(Next::Done(Some(mixed.shown)));
        };
        self.stage = ShownStage::Mixed(Box::new(mixed));
        let walk = RecordWalk {
            group_id: Some(group_id),
            order: MetadataListOrder::Created,
            after: None,
            pending: false,
        };
        let page = RecordPageOperation::new(walk, LOOKED_AT);
        Ok(Next::Call(IoCall::child(page)))
    }

    fn looked(&mut self, mut mixed: Mixed, page: RecordPage) -> CountTurn {
        // Of a group with documents in many other shards, not all may be here.
        if page.end.is_some() {
            return Ok(Next::Done(None));
        }
        let shards = self.shards.as_ref();
        let shown = page.records.iter().filter(|record| {
            shards.is_none_or(|shards| shards.contains(&record.placement))
                && mixed.access.shows(record)
        });
        mixed.shown += shown.count();
        mixed.groups.pop();
        self.look(mixed)
    }
}

impl Operation for ShownCountOperation {
    type Output = Option<usize>;
    type Error = MetadataApiError;

    fn first(&mut self) -> CountTurn {
        let counts = RecordCountsOperation::new(self.group_id);
        Ok(Next::Call(IoCall::child(counts)))
    }

    fn next(&mut self, result: IoResult) -> CountTurn {
        match std::mem::replace(&mut self.stage, ShownStage::Counts) {
            ShownStage::Counts => {
                let counts = match result.child::<Counts, MetadataError>()? {
                    Ok(counts) => counts,
                    // Without a graph store no count is known.
                    Err(MetadataError::HandleMissing) => return Ok(Next::Done(None)),
                    Err(error) => return Err(MetadataApiError::Internal(error.to_string())),
                };
                let groups = self.groups(&counts);
                if groups.len() > COUNTED_GROUPS {
                    return Ok(Next::Done(None));
                }
                let (realm_id, auth) = (self.realm_id, self.auth.clone());
                let access = ReadAccessOperation::for_groups(realm_id, auth, groups);
                self.stage = ShownStage::Access(counts);
                Ok(Next::Call(IoCall::child(access)))
            }
            ShownStage::Access(counts) => {
                let access = result.child::<ReadAccess, MetadataApiError>()??;
                self.counted(&counts, access)
            }
            ShownStage::Mixed(mixed) => {
                let page = result.child::<RecordPage, LiveRecordsError>()??;
                self.looked(*mixed, page)
            }
        }
    }
}

#[cfg(test)]
mod call_tests {
    use super::*;
    use crate::metadata::api::access::tests::realm;
    use crate::tests::calls::{child, runs_child};
    use aruna_core::structs::placement::record::PlacementRef;
    use ulid::Ulid;

    // The rights of so many groups are not read for a total, but one group is always counted.
    #[test]
    fn many_groups_uncounted() {
        let groups = |count: usize| {
            let mut counts = RecordCounts::default();
            for seed in 1..=count as u64 {
                counts.add(Ulid::from_parts(seed, 1), true, PlacementRef::NIL);
            }
            child(Ok::<_, MetadataError>(Arc::new(counts)))
        };
        let count = |group_id| {
            let mut count = ShownCountOperation::new((realm(), None), (group_id, None));
            assert!(runs_child(count.first()), "the kept counts are read");
            count
        };
        assert!(runs_child(count(None).next(groups(COUNTED_GROUPS))));
        let many = count(None).next(groups(COUNTED_GROUPS + 1));
        assert_eq!(many, Ok(Next::Done(None)));
        let one = Some(Ulid::from_parts(1, 1));
        assert!(runs_child(count(one).next(groups(COUNTED_GROUPS + 1))));
    }
}
