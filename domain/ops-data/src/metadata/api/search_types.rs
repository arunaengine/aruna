//! Holds the metadata, bucket and object search request, cursor and result types.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::hidden_token;
use super::{
    ApiQueryMode, AuthContext, BucketSearchHit, Deserialize, GroupId, MetadataFanoutStats,
    MetadataSearchHit, NodeId, ObjectInventoryHit, ObjectKeyMatch, Serialize, SignedCursor,
    SystemTime,
};
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::storage::distribution::search::IndexProgress;

#[derive(Clone, PartialEq)]
pub struct MetadataSearchRequest {
    pub auth: Option<AuthContext>,
    pub bearer_token: Option<String>,
    pub graph_iris: Option<Vec<String>>,
    pub query: String,
    pub conforms_to: Option<String>,
    pub group_id: Option<GroupId>,
    pub limit: Option<usize>,
    pub cursor: Option<String>,
    pub mode: Option<ApiQueryMode>,
    pub target_nodes: Option<Vec<NodeId>>,
}

/// Shows whether a bearer is forwarded, never its value.
impl std::fmt::Debug for MetadataSearchRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MetadataSearchRequest")
            .field("auth", &self.auth)
            .field("bearer_token", &hidden_token(&self.bearer_token))
            .field("graph_iris", &self.graph_iris)
            .field("query", &self.query)
            .field("conforms_to", &self.conforms_to)
            .field("group_id", &self.group_id)
            .field("limit", &self.limit)
            .field("cursor", &self.cursor)
            .field("mode", &self.mode)
            .field("target_nodes", &self.target_nodes)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetadataSearchExecution {
    pub hits: Vec<MetadataSearchHit>,
    pub next_cursor: Option<String>,
    pub truncated: bool,
    pub fanout_stats: MetadataFanoutStats,
}

#[derive(Clone, PartialEq)]
pub struct BucketSearchRequest {
    pub auth: AuthContext,
    pub bearer_token: Option<String>,
    /// An empty query lists every readable bucket.
    pub query: String,
    /// Admits a bucket by READ on this key or key prefix inside it instead of on its root.
    pub key: Option<String>,
    /// An MCP tool's policy context, operation and parameters, whose policies must also allow
    /// each hit on each node before members merge; it only adds to the mandatory read check.
    pub extras: Option<PolicyRequestExtras>,
    pub limit: usize,
    /// Only buckets of this group.
    pub group_id: Option<GroupId>,
    /// `next_cursor` of the previous page.
    pub cursor: Option<String>,
    pub target_nodes: Option<Vec<NodeId>>,
    /// Only buckets whose metadata marks them as a database.
    pub database: bool,
}

/// Shows whether a bearer is forwarded, never its value.
impl std::fmt::Debug for BucketSearchRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BucketSearchRequest")
            .field("auth", &self.auth)
            .field("bearer_token", &hidden_token(&self.bearer_token))
            .field("query", &self.query)
            .field("key", &self.key)
            .field("extras", &self.extras)
            .field("limit", &self.limit)
            .field("group_id", &self.group_id)
            .field("cursor", &self.cursor)
            .field("target_nodes", &self.target_nodes)
            .field("database", &self.database)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BucketSearchExecution {
    pub hits: Vec<BucketSearchHit>,
    /// Continues the listing; `None` once every node reached its end.
    pub next_cursor: Option<String>,
    pub fanout_stats: MetadataFanoutStats,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectQueryMode {
    Local,
    DistributedBestEffort,
    DistributedStrict,
}

impl ObjectQueryMode {
    pub(super) fn fanout_mode(self) -> ApiQueryMode {
        match self {
            Self::Local => ApiQueryMode::Local,
            Self::DistributedBestEffort | Self::DistributedStrict => ApiQueryMode::Distributed,
        }
    }

    pub(super) fn allow_partial(self) -> bool {
        !matches!(self, Self::DistributedStrict)
    }
}

#[derive(Clone, PartialEq)]
pub struct SearchQueryRequest {
    pub auth: AuthContext,
    pub bearer_token: Option<String>,
    pub query: String,
    pub key_match: ObjectKeyMatch,
    pub bucket: Option<String>,
    pub limit: usize,
    pub cursor: Option<String>,
    pub mode: ObjectQueryMode,
    pub target_nodes: Option<Vec<NodeId>>,
}

/// Shows whether a bearer is forwarded, never its value.
impl std::fmt::Debug for SearchQueryRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SearchQueryRequest")
            .field("auth", &self.auth)
            .field("bearer_token", &hidden_token(&self.bearer_token))
            .field("query", &self.query)
            .field("key_match", &self.key_match)
            .field("bucket", &self.bucket)
            .field("limit", &self.limit)
            .field("cursor", &self.cursor)
            .field("mode", &self.mode)
            .field("target_nodes", &self.target_nodes)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ObjectPartitionCoverage {
    pub node_id: NodeId,
    pub observed_at: SystemTime,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ObjectExecution {
    pub hits: Vec<ObjectInventoryHit>,
    pub next_cursor: Option<String>,
    pub as_of: SystemTime,
    pub partitions: Vec<ObjectPartitionCoverage>,
    pub fanout_stats: MetadataFanoutStats,
    pub omitted_partitions: usize,
    /// Distributed bucket ranges this page could not search: a missing or building index,
    /// or in local mode a range another member coordinates.
    pub incomplete_ranges: usize,
    /// Index progress of incomplete ranges, by the node that coordinates them.
    pub index_progress: Vec<(NodeId, ulid::Ulid, IndexProgress)>,
    /// Incomplete ranges answered up to a key, by their coordinator.
    pub partial_ranges: Vec<(NodeId, ulid::Ulid, Option<String>)>,
    pub complete: bool,
    /// Readable keys of the first page's snapshot replaced or deleted since, through this page;
    /// `None` once a searched range index changed after the snapshot.
    pub changed_keys: Option<usize>,
    /// The part of `changed_keys` this page passed.
    pub page_changed: usize,
    /// A distributed bucket's ranges changed during the search, so later pages stay incomplete.
    pub layout_changed: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct ObjectPartitionState {
    pub(super) node_id: NodeId,
    pub(super) start_after: Option<Vec<u8>>,
    pub(super) exhausted: bool,
    pub(super) observed_at: Option<SystemTime>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct ObjectCursorPartition {
    pub(super) node_id: [u8; 32],
    pub(super) start_after: Option<Vec<u8>>,
    pub(super) exhausted: bool,
    pub(super) observed_at: Option<SystemTime>,
}

/// How far an object search got, as its next cursor records it.
pub(super) struct ObjectProgress<'a> {
    pub(super) as_of: SystemTime,
    pub(super) partitions: &'a [ObjectPartitionState],
    pub(super) failed_partitions: &'a [NodeId],
    pub(super) discovery_failed: bool,
    pub(super) omitted_partitions: usize,
    pub(super) pending: &'a [PendingBucket],
    pub(super) changed_keys: Option<usize>,
    pub(super) layout: RangeLayout,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct ObjectCursorPayload {
    pub(super) as_of: SystemTime,
    pub(super) partitions: Vec<ObjectCursorPartition>,
    pub(super) failed_partitions: Vec<[u8; 32]>,
    pub(super) discovery_failed: bool,
    pub(super) omitted_partitions: usize,
    pub(super) pending: Vec<PendingBucket>,
    pub(super) changed_keys: Option<usize>,
    pub(super) layout: RangeLayout,
}

/// Buckets a cursor notes at most, about 10 KiB of it.
const MAX_BUCKET_MARKS: usize = 128;

/// The key ranges of the distributed buckets the pages of one search were answered under.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct RangeLayout {
    /// The layout digest each distributed set answered with first, by set id, and the marks of
    /// the buckets a realm-wide search began on.
    pub(super) seen: Vec<(ulid::Ulid, [u8; 32])>,
    /// A set's ranges changed coordinator or bounds between pages or between nodes, so a
    /// member may have skipped keys another member no longer searched.
    pub(super) changed: bool,
}

impl RangeLayout {
    pub(super) fn observe(mut self, (set_id, digest): (ulid::Ulid, [u8; 32])) -> Self {
        match self.seen.iter().find(|(seen_id, _)| *seen_id == set_id) {
            Some((_, seen)) => self.changed |= *seen != digest,
            None => self.seen.push((set_id, digest)),
        }
        self
    }

    /// Whether the search of a distributed bucket already began on an earlier page.
    pub(super) fn began(&self, bucket: &str) -> bool {
        self.seen.contains(&bucket_mark(bucket))
    }

    /// Notes that the search of a distributed bucket began, as far as the cursor has room.
    pub(super) fn begin(&mut self, bucket: &str) {
        if !self.began(bucket) && self.seen.len() < MAX_BUCKET_MARKS {
            self.seen.push(bucket_mark(bucket));
        }
    }
}

/// A bucket as an entry of the layouts, under an id that its name gives.
fn bucket_mark(bucket: &str) -> (ulid::Ulid, [u8; 32]) {
    let digest = *blake3::hash(bucket.as_bytes()).as_bytes();
    let id = std::array::from_fn(|index| digest[index]);
    (ulid::Ulid::from_bytes(id), digest)
}

/// A distributed bucket a realm-wide search still owes: its name and the cursor of its own
/// bucket search, `None` before its first page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct PendingBucket {
    pub(super) bucket: String,
    pub(super) cursor: Option<String>,
}

pub(super) type ObjectCursor = SignedCursor<ObjectCursorPayload>;

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::structs::identity::realm::RealmId;

    // The run recorder prints every operation with Debug, so a forwarded bearer never shows.
    #[test]
    fn debug_hides_bearer() {
        let request = BucketSearchRequest {
            auth: AuthContext::anonymous(RealmId::from_bytes([1; 32])),
            bearer_token: Some("secret-bearer-value".to_string()),
            query: String::new(),
            key: None,
            extras: None,
            limit: 10,
            group_id: None,
            cursor: None,
            target_nodes: None,
            database: false,
        };
        let printed = format!("{request:?}");
        assert!(!printed.contains("secret-bearer-value"));
        assert!(printed.contains("<hidden>"));
    }
}
