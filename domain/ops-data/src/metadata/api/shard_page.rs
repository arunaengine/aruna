//! Lists the documents a caller may read in some shards, as this node's part of a listing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::metadata::api::{DocumentNodePage, DocumentPageRequest, MetadataListOrder};
use aruna_core::operation::Operation;
use aruna_core::placement::cover::ShardSet;

use super::access::{ReadAccess, ReadAccessOperation, child_results, children, internal};
use super::export::VisibleRecordOperation;
use super::export_types::GetVisibleRequest;
use super::list::{RecordSummaryOperation, record_matches_filters};
use super::shown_count::ShownCountOperation;
use super::{AuthContext, MetadataApiError, MetadataRegistryRecord, RealmId, Ulid};
use crate::metadata::listing_page::{
    RecordPage, RecordPageOperation, RecordWalk, list_order, position_of,
};
use crate::metadata::live_records::LiveRecordsError;
use crate::metadata::path_claims::PathClaimsOperation;

type Records = Vec<MetadataRegistryRecord>;

type PageTurn = Result<Next<DocumentNodePage>, MetadataApiError>;

/// Index rows one step reads.
const STEP_ROWS: usize = 256;
/// Index rows one page looks at. The caller goes on behind them, so a page of documents hidden
/// from it takes no longer than any other.
const PAGE_ROWS: usize = 2_048;

/// Documents below a path prefix that are read at once instead of walking over all others.
const PREFIX_ROWS: usize = 2_048;

#[derive(Debug, PartialEq)]
enum PageStage {
    /// The documents below the prefix, if they are few.
    Prefix,
    Step,
    Access(RecordPage),
    Count,
}

/// One page of the documents of `shards` the caller may read here, or of every document this
/// node has without them. The caller's rights are checked on this node. The page follows an
/// index, so its time does not depend on how many documents there are.
#[derive(Debug, PartialEq)]
pub struct DocumentPageOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    request: DocumentPageRequest,
    shards: Option<ShardSet>,
    walk: RecordWalk,
    rows_left: usize,
    /// Whether the step read is all there is, so counting it counts everything.
    whole: bool,
    page: DocumentNodePage,
    stage: PageStage,
}

impl DocumentPageOperation {
    pub fn new(
        (realm_id, auth): (RealmId, Option<AuthContext>),
        request: DocumentPageRequest,
        shards: Option<ShardSet>,
    ) -> Self {
        let walk = RecordWalk {
            group_id: request.group_id,
            order: request.order,
            after: request.after,
            pending: request.pending,
        };
        Self {
            realm_id,
            auth,
            request,
            shards,
            walk,
            rows_left: PAGE_ROWS,
            whole: false,
            page: DocumentNodePage::default(),
            stage: PageStage::Step,
        }
    }

    fn step(&mut self) -> PageTurn {
        let open = (self.request.limit).saturating_sub(self.page.records.len());
        // One more than is open tells whether the page is the last.
        let rows = open.saturating_add(1).clamp(32, STEP_ROWS);
        self.rows_left = self.rows_left.saturating_sub(rows);
        self.stage = PageStage::Step;
        let step = RecordPageOperation::new(self.walk.clone(), rows);
        Ok(Next::Call(IoCall::child(step)))
    }

    /// Lists the documents below the prefix, or walks over all when they are many.
    fn below(&mut self, records: Option<Records>) -> PageTurn {
        let Some(mut records) = records else {
            return self.step();
        };
        self.whole = true;
        let (order, after) = (self.request.order, self.request.after);
        records.retain(|record| {
            after.is_none_or(|after| list_order(order, position_of(record), after).is_gt())
        });
        records.sort_by(|left, right| list_order(order, position_of(left), position_of(right)));
        self.access(RecordPage {
            records,
            ..RecordPage::default()
        })
    }

    fn access(&mut self, mut step: RecordPage) -> PageTurn {
        let prefix = self.request.path_prefix.as_deref();
        let shards = self.shards.as_ref();
        step.records.retain(|record| {
            shards.is_none_or(|shards| shards.contains(&record.placement))
                && record_matches_filters(record, prefix)
        });
        let access = ReadAccessOperation::new(self.realm_id, self.auth.clone(), &step.records);
        self.stage = PageStage::Access(step);
        Ok(Next::Call(IoCall::child(access)))
    }

    /// Takes the readable records of a step, then goes on until the page is full, the walk ends
    /// or enough rows were looked at.
    fn take(&mut self, step: RecordPage, access: &ReadAccess) -> PageTurn {
        let shown: Vec<_> = (step.records.into_iter())
            .filter(|record| access.shows(record))
            .collect();
        if self.whole && self.request.count {
            self.page.count = Some(shown.len());
        }
        for record in shown {
            if self.page.records.len() == self.request.limit {
                self.page.end = self.page.records.last().map(position_of);
                return self.count();
            }
            self.page.records.push(record);
        }
        self.page.end = step.end;
        let full = self.page.records.len() == self.request.limit;
        if step.end.is_none() || full || self.rows_left == 0 {
            return self.count();
        }
        self.walk.after = step.end;
        self.step()
    }

    fn count(&mut self) -> PageTurn {
        // The kept counts know nothing of paths.
        if !self.request.count || self.request.path_prefix.is_some() {
            return Ok(Next::Done(std::mem::take(&mut self.page)));
        }
        self.stage = PageStage::Count;
        let caller = (self.realm_id, self.auth.clone());
        let filter = (self.request.group_id, self.shards.take());
        let count = ShownCountOperation::new(caller, filter);
        Ok(Next::Call(IoCall::child(count)))
    }
}

impl Operation for DocumentPageOperation {
    type Output = DocumentNodePage;
    type Error = MetadataApiError;

    fn first(&mut self) -> PageTurn {
        // The claims leave out waiting changes, which have their own place in a recent list.
        let by_id = self.request.order == MetadataListOrder::Created;
        let prefix = self.request.path_prefix.as_ref().filter(|_| by_id);
        let Some(prefix) = prefix.filter(|prefix| !prefix.trim_matches('/').is_empty()) else {
            return self.step();
        };
        let claims = PathClaimsOperation::below(self.request.group_id, prefix, PREFIX_ROWS);
        self.stage = PageStage::Prefix;
        Ok(Next::Call(IoCall::child(claims)))
    }

    fn next(&mut self, result: IoResult) -> PageTurn {
        match std::mem::replace(&mut self.stage, PageStage::Step) {
            PageStage::Prefix => {
                let records = result.child::<Option<Records>, LiveRecordsError>()??;
                self.below(records)
            }
            PageStage::Step => {
                let step = result.child::<RecordPage, LiveRecordsError>()??;
                self.access(step)
            }
            PageStage::Access(step) => {
                let access = result.child::<ReadAccess, MetadataApiError>()??;
                self.take(step, &access)
            }
            PageStage::Count => {
                self.page.count = result.child::<Option<usize>, MetadataApiError>()??;
                Ok(Next::Done(std::mem::take(&mut self.page)))
            }
        }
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
    use crate::tests::calls::{child, runs_child};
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

    fn request(limit: usize) -> DocumentPageRequest {
        DocumentPageRequest {
            group_id: None,
            path_prefix: None,
            order: MetadataListOrder::Created,
            after: None,
            limit,
            pending: false,
            count: false,
        }
    }

    /// Answers the steps of a listing from `steps`, and the caller's rights over them.
    fn page(
        request: DocumentPageRequest,
        shards: Option<ShardSet>,
        steps: Vec<RecordPage>,
    ) -> DocumentNodePage {
        let mut listing = DocumentPageOperation::new((realm(), None), request, shards);
        let mut turn = listing.first();
        for step in steps {
            assert!(runs_child(turn), "a step is read");
            let access = access_for(&step.records, None);
            let read = child(Ok::<_, LiveRecordsError>(step));
            assert!(runs_child(listing.next(read)), "its rights are read");
            turn = listing.next(child(Ok::<_, MetadataApiError>(access)));
        }
        match turn {
            Ok(Next::Done(page)) => page,
            other => panic!("expected the page, got {other:?}"),
        }
    }

    fn step(documents: &[(u64, u32)], more: bool) -> RecordPage {
        let records: Vec<_> = (documents.iter())
            .map(|(document, shard)| record(*document, *document, *shard))
            .collect();
        let end = records.last().map(position_of).filter(|_| more);
        RecordPage { records, end }
    }

    fn times(page: &DocumentNodePage) -> Vec<u64> {
        let ids = page.records.iter().map(|record| record.document_id);
        ids.map(|id| id.timestamp_ms()).collect()
    }

    // The page goes on over hidden documents until it is full. Document 9 is private, so the
    // anonymous caller never learns of it.
    #[test]
    fn fills_over_hidden() {
        let steps = vec![
            step(&[(1, 1), (9, 1)], true),
            step(&[(10, 1), (11, 1)], true),
        ];
        let full = page(request(2), None, steps);
        assert_eq!(times(&full), vec![1, 10]);
        assert_eq!(full.end.map(|(at, _)| at), Some(10), "11 is still to come");
        let last = page(request(3), None, vec![step(&[(1, 1), (9, 1)], false)]);
        assert_eq!((times(&last), last.end), (vec![1], None));
    }

    #[test]
    fn keeps_asked_shards() {
        let shards: ShardSet = [placement(2)].into_iter().collect();
        let listed = page(
            request(9),
            Some(shards),
            vec![step(&[(1, 1), (2, 2)], false)],
        );
        assert_eq!(times(&listed), vec![2]);
        let none = Some(ShardSet::default());
        let nothing = page(request(9), none, vec![step(&[(1, 1), (2, 2)], false)]);
        assert_eq!((times(&nothing), nothing.end), (Vec::new(), None));
    }

    // A walk over documents the caller may not read stops after a bounded number of rows and
    // tells where to go on.
    #[test]
    fn hidden_walk_bounded() {
        let hidden = || step(&[(9, 1)], true);
        let steps = PAGE_ROWS.div_ceil(STEP_ROWS);
        let stopped = page(request(1_000), None, (0..steps).map(|_| hidden()).collect());
        assert_eq!(times(&stopped), Vec::<u64>::new());
        assert_eq!(stopped.end.map(|(at, _)| at), Some(9));
    }
}
