//! Lists the documents a caller may read in some shards, as this node's part of a listing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::cmp::Ordering;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::metadata::api::{
    DocumentNodePage, DocumentPageRequest, ListPosition, MetadataListOrder,
};
use aruna_core::operation::Operation;
use aruna_core::placement::cover::ShardSet;

use super::access::{ReadAccess, ReadAccessOperation, child_results, children, internal};
use super::export::VisibleRecordOperation;
use super::export_types::GetVisibleRequest;
use super::list::{
    CandidateScan, CandidatesOperation, RecordSummaryOperation, record_matches_filters,
};
use super::{AuthContext, MetadataApiError, MetadataRegistryRecord, RealmId, Ulid};

type Records = Vec<MetadataRegistryRecord>;

type PageTurn = Result<Next<DocumentNodePage>, MetadataApiError>;

/// One page of the documents of `shards` the caller may read here, or of every document this
/// node has without them. The caller's rights are checked on this node.
#[derive(Debug, PartialEq)]
pub struct DocumentPageOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    request: DocumentPageRequest,
    shards: Option<ShardSet>,
    /// The candidates in listing order, once they were read.
    records: Option<Records>,
}

impl DocumentPageOperation {
    pub fn new(
        (realm_id, auth): (RealmId, Option<AuthContext>),
        request: DocumentPageRequest,
        shards: Option<ShardSet>,
    ) -> Self {
        Self {
            realm_id,
            auth,
            request,
            shards,
            records: None,
        }
    }

    fn access(&mut self, mut records: Records) -> PageTurn {
        let (order, prefix) = (self.request.order, self.request.path_prefix.as_deref());
        records.retain(|record| {
            self.shards
                .as_ref()
                .is_none_or(|shards| shards.contains(&record.placement))
                && record_matches_filters(record, prefix)
        });
        records.sort_by(|left, right| list_order(order, position_of(left), position_of(right)));
        let access = ReadAccessOperation::new(self.realm_id, self.auth.clone(), &records);
        self.records = Some(records);
        Ok(Next::Call(IoCall::child(access)))
    }

    fn page(&self, records: Records, access: &ReadAccess) -> DocumentNodePage {
        let mut shown = records.into_iter().filter(|record| access.shows(record));
        let (order, after) = (self.request.order, self.request.after);
        let behind = |record: &MetadataRegistryRecord| {
            after.is_none_or(|after| list_order(order, position_of(record), after).is_gt())
        };
        let mut page = DocumentNodePage::default();
        let mut count = 0usize;
        for record in shown.by_ref() {
            count += 1;
            if !behind(&record) {
                continue;
            }
            if page.records.len() == self.request.limit {
                page.more = true;
                break;
            }
            page.records.push(record);
        }
        if self.request.count {
            page.count = Some(count + shown.count());
        }
        page
    }
}

impl Operation for DocumentPageOperation {
    type Output = DocumentNodePage;
    type Error = MetadataApiError;

    fn first(&mut self) -> PageTurn {
        let scan = CandidateScan::Listing {
            pending: self.request.pending,
        };
        let candidates = CandidatesOperation::new(self.request.group_id, scan);
        Ok(Next::Call(IoCall::child(candidates)))
    }

    fn next(&mut self, result: IoResult) -> PageTurn {
        match self.records.take() {
            None => {
                let records = result.child::<Records, MetadataApiError>()??;
                self.access(records)
            }
            Some(records) => {
                let access = result.child::<ReadAccess, MetadataApiError>()??;
                Ok(Next::Done(self.page(records, &access)))
            }
        }
    }
}

/// The place of `record` in a listing.
pub(super) fn position_of(record: &MetadataRegistryRecord) -> ListPosition {
    (record.updated_at_ms, record.document_id)
}

/// Compares two places: by document id, or by the latest change first.
pub(super) fn list_order(
    order: MetadataListOrder,
    left: ListPosition,
    right: ListPosition,
) -> Ordering {
    match order {
        MetadataListOrder::Created => left.1.cmp(&right.1),
        MetadataListOrder::Recent => right.cmp(&left),
    }
}

/// The summaries of documents this node holds, in order; none for a document that is gone,
/// hidden from the caller or not ready here.
#[derive(Debug, PartialEq)]
pub struct SummariesOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    documents: Vec<Ulid>,
    /// The readable records, once they were read.
    records: Option<Vec<Option<MetadataRegistryRecord>>>,
}

impl SummariesOperation {
    pub fn new((realm_id, auth): (RealmId, Option<AuthContext>), documents: Vec<Ulid>) -> Self {
        Self {
            realm_id,
            auth,
            documents,
            records: None,
        }
    }
}

impl Operation for SummariesOperation {
    type Output = Vec<Option<String>>;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<Vec<Option<String>>>, MetadataApiError> {
        if self.documents.is_empty() {
            return Ok(Next::Done(Vec::new()));
        }
        let reads = (self.documents.iter())
            .map(|document_id| {
                let request = GetVisibleRequest {
                    document_id: *document_id,
                    auth: self.auth.clone(),
                };
                VisibleRecordOperation::new(self.realm_id, request)
            })
            .collect();
        Ok(Next::Call(children(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Vec<Option<String>>>, MetadataApiError> {
        let Some(records) = self.records.take() else {
            let found = child_results::<MetadataRegistryRecord, MetadataApiError>(result)?;
            let records: Vec<_> = found
                .into_iter()
                .map(|record| record.and_then(Result::ok))
                .collect();
            let summaries: Vec<_> = (records.iter().flatten().cloned())
                .map(RecordSummaryOperation::new)
                .collect();
            if summaries.is_empty() {
                return Ok(Next::Done(vec![None; records.len()]));
            }
            self.records = Some(records);
            return Ok(Next::Call(children(summaries)));
        };
        let mut summaries = child_results::<String, MetadataApiError>(result)?.into_iter();
        let mut answers = Vec::with_capacity(records.len());
        for record in records {
            answers.push(match record {
                None => None,
                Some(_) => match summaries.next().flatten() {
                    Some(Ok(summary)) => Some(summary),
                    Some(Err(MetadataApiError::ServiceUnavailable)) => None,
                    Some(Err(error)) => return Err(error),
                    None => return Err(internal("metadata summary did not finish")),
                },
            });
        }
        Ok(Next::Done(answers))
    }
}

#[cfg(test)]
mod call_tests {
    use super::*;
    use crate::metadata::api::access::tests::{access_for, realm};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_core::types::GroupId;

    fn placement(shard: u32) -> PlacementRef {
        PlacementRef {
            strategy_id: Ulid::from_parts(6, 6),
            shard,
        }
    }

    fn record(document: u64, updated_at_ms: u64, shard: u32) -> MetadataRegistryRecord {
        let document_id = Ulid::from_parts(document, 3);
        MetadataRegistryRecord {
            realm_id: realm(),
            group_id: GroupId::from_parts(2, 2),
            document_id,
            document_path: format!("datasets/{document}"),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public: document != 9,
            permission_path: String::new(),
            placement: placement(shard),
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms,
            establishing_event_id: Ulid::from_parts(4, 4),
            last_event_id: Ulid::from_parts(5, u128::from(document)),
        }
    }

    fn page(request: DocumentPageRequest, shards: Option<ShardSet>) -> DocumentNodePage {
        // Document 9 is private, so the anonymous caller never learns of it.
        let records = vec![
            record(3, 30, 1),
            record(1, 50, 1),
            record(9, 60, 1),
            record(2, 40, 2),
            record(4, 40, 1),
        ];
        let mut listing = DocumentPageOperation::new((realm(), None), request, shards);
        assert!(matches!(listing.first(), Ok(Next::Call(IoCall::Child(_)))));
        let access = access_for(&records, None);
        let read = IoResult::Child(ChildOutcome::new(Ok::<_, MetadataApiError>(records)));
        assert!(matches!(
            listing.next(read),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let access = IoResult::Child(ChildOutcome::new(Ok::<_, MetadataApiError>(access)));
        match listing.next(access) {
            Ok(Next::Done(page)) => page,
            other => panic!("expected the page, got {other:?}"),
        }
    }

    fn request(order: MetadataListOrder, limit: usize) -> DocumentPageRequest {
        DocumentPageRequest {
            group_id: None,
            path_prefix: None,
            order,
            after: None,
            limit,
            pending: false,
            count: true,
        }
    }

    fn times(page: &DocumentNodePage) -> Vec<u64> {
        let ids = page.records.iter().map(|record| record.document_id);
        ids.map(|id| id.timestamp_ms()).collect()
    }

    #[test]
    fn pages_in_order() {
        let created = page(request(MetadataListOrder::Created, 3), None);
        assert_eq!(times(&created), vec![1, 2, 3]);
        assert_eq!((created.more, created.count), (true, Some(4)));
        let last = created.records.last().map(position_of);
        let rest = DocumentPageRequest {
            after: last,
            ..request(MetadataListOrder::Created, 3)
        };
        let rest = page(rest, None);
        assert_eq!((times(&rest), rest.more), (vec![4], false));
        // Equal times are ordered by the larger document id first.
        let recent = page(request(MetadataListOrder::Recent, 9), None);
        assert_eq!(times(&recent), vec![1, 4, 2, 3]);
        assert!(!recent.more);
    }

    #[test]
    fn keeps_asked_shards() {
        let shards = [placement(2)].into_iter().collect();
        let listed = page(request(MetadataListOrder::Created, 9), Some(shards));
        assert_eq!((times(&listed), listed.count), (vec![2], Some(1)));
        let none = page(
            request(MetadataListOrder::Created, 9),
            Some(ShardSet::default()),
        );
        assert_eq!((times(&none), none.count), (Vec::new(), Some(0)));
    }
}
