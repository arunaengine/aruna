//! Finds the live documents that claim a path, or a path below a prefix, through the claims index.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{Effect, IterStart, StorageEffect};
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, EVENT_LOG_KEYSPACE, PATH_CLAIM_KEYSPACE, PENDING_PROJECTION_KEYSPACE,
};
use aruna_core::metadata::MetadataEventRecord;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::resolver::path_prefix_match;
use aruna_core::rows::{PrefixPages, decode};
use aruna_core::storage_entries::{
    create_event_key, metadata_document_key, parse_path_claim, path_claim_prefix,
    pending_projection_key,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{GroupId, Value};
use ulid::Ulid;

use crate::metadata::live_records::{LiveRecordsError, LiveRecordsOperation};

const CLAIM_PAGE: usize = 256;

type Records = Vec<MetadataRegistryRecord>;
/// The records, or `None` when more claims match than were asked for.
type Claimed = Option<Records>;
type ClaimTurn = Result<Next<Claimed>, LiveRecordsError>;

#[derive(Debug, PartialEq)]
enum ClaimStage {
    /// The first claim of the next group.
    Group,
    Claims,
    Records,
    Live(LiveRecordsOperation),
}

/// The live documents that claim one normalized path, or any path below a prefix, in document
/// order. A create counts from its acceptance on, before its record is projected.
#[derive(Debug, PartialEq)]
pub struct PathClaimsOperation {
    group_id: Option<GroupId>,
    document_path: String,
    /// Whether paths below `document_path` count as well, and of how many documents at most.
    below: Option<usize>,
    pages: Option<(GroupId, PrefixPages)>,
    claims: Vec<(Ulid, Ulid)>,
    stage: ClaimStage,
}

impl Operation for PathClaimsOperation {
    type Output = Claimed;
    type Error = LiveRecordsError;

    fn first(&mut self) -> ClaimTurn {
        match self.group_id {
            Some(group_id) => self.claims_of(group_id),
            None => self.next_group(None),
        }
    }

    fn next(&mut self, result: IoResult) -> ClaimTurn {
        match std::mem::replace(&mut self.stage, ClaimStage::Claims) {
            ClaimStage::Group => self.grouped(result),
            ClaimStage::Claims => self.claimed(result),
            ClaimStage::Records => self.records(result.values()?),
            ClaimStage::Live(mut live) => {
                let turn = live.next(result)?;
                self.stage = ClaimStage::Live(live);
                Ok(some(turn))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }
}

impl PathClaimsOperation {
    /// The documents at `document_path` in a group.
    pub fn new(group_id: GroupId, document_path: &str) -> Self {
        Self::read(Some(group_id), document_path, None)
    }

    /// The documents at `path_prefix` or below it, in a group or in all of them, unless they are
    /// more than `limit`.
    pub fn below(group_id: Option<GroupId>, path_prefix: &str, limit: usize) -> Self {
        let prefix = MetadataRegistryRecord::normalize_document_path(path_prefix);
        Self::read(group_id, &prefix, Some(limit))
    }

    fn read(group_id: Option<GroupId>, document_path: &str, below: Option<usize>) -> Self {
        Self {
            group_id,
            document_path: document_path.to_string(),
            below,
            pages: None,
            claims: Vec::new(),
            stage: ClaimStage::Group,
        }
    }

    fn claims_of(&mut self, group_id: GroupId) -> ClaimTurn {
        let mut prefix = path_claim_prefix(group_id, &self.document_path);
        if self.below.is_some() {
            prefix.pop();
        }
        let pages = PrefixPages::new(PATH_CLAIM_KEYSPACE, prefix, CLAIM_PAGE);
        let call = pages.call();
        self.pages = Some((group_id, pages));
        self.stage = ClaimStage::Claims;
        Ok(Next::Call(call))
    }

    fn next_group(&mut self, last: Option<GroupId>) -> ClaimTurn {
        self.stage = ClaimStage::Group;
        // No path begins with this byte, so it is behind every claim of the group.
        let start =
            last.map(|id| IterStart::After([&id.to_bytes()[..], &[u8::MAX]].concat().into()));
        let first = StorageEffect::Iter {
            key_space: PATH_CLAIM_KEYSPACE,
            prefix: None,
            start,
            limit: 1,
            txn_id: None,
        };
        Ok(Next::Call(IoCall::from(Effect::Storage(first))))
    }

    fn grouped(&mut self, result: IoResult) -> ClaimTurn {
        let (rows, _) = result.page()?;
        match rows.first().and_then(|(key, _)| key.first_chunk::<16>()) {
            Some(group_id) => self.claims_of(Ulid::from_bytes(*group_id)),
            None => self.read_records(),
        }
    }

    fn claimed(&mut self, result: IoResult) -> ClaimTurn {
        let Some((group_id, mut pages)) = self.pages.take() else {
            return Err(LiveRecordsError::Invalid("no path claims read".to_string()));
        };
        for (key, value) in pages.take(result)? {
            let claim = parse_path_claim((&key, &value));
            let claim = claim.map_err(|error| LiveRecordsError::Invalid(error.to_string()))?;
            let matches = match self.below {
                Some(_) => path_prefix_match(claim.document_path, &self.document_path).is_some(),
                None => claim.document_path == self.document_path,
            };
            if matches {
                self.claims.push((claim.document_id, claim.event_id));
            }
        }
        if self.below.is_some_and(|limit| self.claims.len() > limit) {
            return Ok(Next::Done(None));
        }
        if !pages.done() {
            let call = pages.call();
            self.pages = Some((group_id, pages));
            return Ok(Next::Call(call));
        }
        match self.group_id {
            Some(_) => self.read_records(),
            None => self.next_group(Some(group_id)),
        }
    }

    fn read_records(&mut self) -> ClaimTurn {
        if self.claims.is_empty() {
            return Ok(Next::Done(Some(Vec::new())));
        }
        self.claims.sort_unstable();
        let reads = self.claims.iter().flat_map(|(document_id, event_id)| {
            let pending = pending_projection_key(*document_id, *event_id);
            [
                (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(*document_id)),
                (PENDING_PROJECTION_KEYSPACE, pending),
                (EVENT_LOG_KEYSPACE, create_event_key(*document_id)),
            ]
        });
        let reads = reads.collect();
        self.stage = ClaimStage::Records;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn records(&mut self, values: Vec<Option<Value>>) -> ClaimTurn {
        let mut records = Vec::with_capacity(self.claims.len());
        for ((_, event_id), rows) in self.claims.iter().zip(values.as_chunks::<3>().0) {
            let record: Option<MetadataRegistryRecord> = match rows {
                [Some(row), ..] => Some(decode(row)?),
                [None, Some(_), Some(event)] => {
                    let event: MetadataEventRecord = decode(event)?;
                    (event.event_id == *event_id).then_some(event.record)
                }
                _ => None,
            };
            // A claim may outlive its document or the path the document had.
            records.extend(record.filter(|record| self.fits(record)));
        }
        let mut live = LiveRecordsOperation::new(records, None);
        let turn = live.first()?;
        self.stage = ClaimStage::Live(live);
        Ok(some(turn))
    }

    fn fits(&self, record: &MetadataRegistryRecord) -> bool {
        let path = &record.document_path;
        self.group_id
            .is_none_or(|group_id| record.group_id == group_id)
            && match self.below {
                Some(_) => path_prefix_match(path, &self.document_path).is_some(),
                None => *path == self.document_path,
            }
    }
}

fn some(turn: Next<Records>) -> Next<Claimed> {
    match turn {
        Next::Call(call) => Next::Call(call),
        Next::Wait => Next::Wait,
        Next::Done(records)
        | Next::Then {
            output: records, ..
        } => Next::Done(Some(records)),
    }
}
