//! Holds the visible document list types, its limits and the cursor between its pages.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::metadata::api::ListPosition;
pub use aruna_core::metadata::api::MetadataListOrder;
use ulid::Ulid;

use super::{AuthContext, Deserialize, GroupId, MetadataRegistryRecord, Serialize, hidden_token};

pub(super) const LIST_METADATA_LIMIT: usize = 50;

pub(super) const MAX_METADATA_LIMIT: usize = 1_000;

/// Bounds the response payload and the number of RO-Crate summary exports an
/// unauthenticated caller can force per request.
pub(super) const ANONYMOUS_METADATA_LIMIT: usize = 100;

/// Splits a targeted lookup from a browse page: the portal pages at 48, a
/// run-crate or preview lookup at 1, and only a browse page pays the estimate.
pub(super) const ESTIMATE_MIN_LIMIT: usize = 24;

#[derive(Clone, PartialEq)]
pub struct ListVisibleRequest {
    pub group_id: Option<GroupId>,
    pub path_prefix: Option<String>,
    pub include_summary: bool,
    pub limit: Option<usize>,
    /// Only documents behind this place in the order, where an earlier page ended.
    pub after: Option<ListPosition>,
    pub offset: Option<usize>,
    pub order: MetadataListOrder,
    pub auth: Option<AuthContext>,
    /// The caller's token, which other nodes check themselves.
    pub bearer_token: Option<String>,
}

/// Shows whether a bearer is forwarded, never its value.
impl std::fmt::Debug for ListVisibleRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ListVisibleRequest")
            .field("group_id", &self.group_id)
            .field("path_prefix", &self.path_prefix)
            .field("include_summary", &self.include_summary)
            .field("limit", &self.limit)
            .field("after", &self.after)
            .field("offset", &self.offset)
            .field("order", &self.order)
            .field("auth", &self.auth)
            .field("bearer_token", &hidden_token(&self.bearer_token))
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListedMetadataDocument {
    pub record: MetadataRegistryRecord,
    pub rocrate_summary_jsonld: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListVisibleResult {
    pub documents: Vec<ListedMetadataDocument>,
    pub limit: usize,
    pub offset: usize,
    pub total_returned: usize,
    /// The documents the caller may read across all pages. `None` for a request too small to be
    /// a browse page, and when only a look at every document could tell.
    pub total_estimate: Option<usize>,
    /// Where to go on when more documents may follow. A page can end early, even empty, after
    /// looking at many documents the caller may not read.
    pub next: Option<ListPosition>,
    /// Whether every document shard was listed; without it documents may be missing.
    pub complete: bool,
}

pub(super) fn effective_list_limit(requested: Option<usize>, anonymous: bool) -> usize {
    let maximum = if anonymous {
        ANONYMOUS_METADATA_LIMIT
    } else {
        MAX_METADATA_LIMIT
    };
    requested.unwrap_or(LIST_METADATA_LIMIT).clamp(1, maximum)
}

/// A place in a listing as clients carry it from one page to the next.
pub fn encode_cursor(
    order: MetadataListOrder,
    (updated_at_ms, document_id): ListPosition,
) -> String {
    match order {
        MetadataListOrder::Created => format!("created.{document_id}"),
        MetadataListOrder::Recent => format!("recent.{updated_at_ms}.{document_id}"),
    }
}

/// The place [`encode_cursor`] wrote, if it is one of a listing in the same `order`.
pub fn parse_cursor(order: MetadataListOrder, cursor: &str) -> Option<ListPosition> {
    let (listed, place) = cursor.split_once('.')?;
    let (updated_at_ms, document_id) = match (order, listed) {
        (MetadataListOrder::Created, "created") => (0, place),
        (MetadataListOrder::Recent, "recent") => {
            let (updated_at_ms, document_id) = place.split_once('.')?;
            (updated_at_ms.parse().ok()?, document_id)
        }
        _ => return None,
    };
    Some((updated_at_ms, Ulid::from_string(document_id).ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors_keep_order() {
        let place = (1_700_000_000_123, Ulid::from_parts(7, 8));
        let recent = encode_cursor(MetadataListOrder::Recent, place);
        assert_eq!(
            parse_cursor(MetadataListOrder::Recent, &recent),
            Some(place)
        );
        assert_eq!(parse_cursor(MetadataListOrder::Created, &recent), None);
        let created = encode_cursor(MetadataListOrder::Created, place);
        let parsed = parse_cursor(MetadataListOrder::Created, &created);
        assert_eq!(parsed, Some((0, place.1)));
        for broken in ["", "created", "created.x", "recent.1", "50"] {
            assert_eq!(parse_cursor(MetadataListOrder::Created, broken), None);
            assert_eq!(parse_cursor(MetadataListOrder::Recent, broken), None);
        }
    }
}
