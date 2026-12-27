//! Exports one metadata document as RO-Crate, raw, or summary JSON-LD.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::events::Event;
use aruna_core::metadata::{MaterializationState, MetadataEffect, MetadataError, MetadataEvent};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;

use super::export_types::{ExportMetadataRequest, GetVisibleRequest, PAGE_DEFAULT, PAGE_MAX};
use super::readable::RecordReadableOperation;
use super::{MetadataApiError, RealmId, Ulid, map_event_error};
use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::live_records::{LiveRecordOperation, LiveRecordsError};
use crate::metadata::raw_events::RawReadError;
use crate::metadata::raw_revision::rendered_revision;
use crate::metadata::record_reads::RecordMaterializedOperation;
use crate::metadata::revision_read::RawDisplayOperation;
use crate::metadata::visible_scope::checked_call;
use aruna_core::errors::StorageReadError;
use aruna_core::metadata::api::{ExportMetadataResult, MetadataRawView, RoCrateExportView};
use std::time::Duration;

/// How often a read waits for the graph of a change that was just accepted, 0.3 s in all.
const EXPORT_WAITS: u32 = 5;
const FIRST_WAIT: Duration = Duration::from_millis(10);

/// Exports one document in the asked view after the caller's read check: the full or summary
/// RO-Crate, one page of it, or its raw revision. A document without a raw revision, such as one
/// created from fields, shows the render of its graph in the raw view, like the full view.
#[derive(Debug, PartialEq)]
pub struct ExportOperation {
    realm_id: RealmId,
    request: ExportMetadataRequest,
    stage: ExportStage,
    record: Option<MetadataRegistryRecord>,
    /// The graph's answer, held until the record and its status are read again.
    render: Option<MetadataEvent>,
    routed: bool,
    waits: u32,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum ExportStage {
    Raw,
    Record,
    Readable,
    Materialized,
    Export,
    /// Every rendered view reads the record again, so a revision that landed meanwhile is not
    /// labeled with the older cursor.
    Recheck,
    Rematerialized,
    /// Sleeping before the whole read starts over, also its check of the caller's rights.
    Wait,
}

type ExportTurn = Result<Next<ExportMetadataResult>, MetadataApiError>;

impl Operation for ExportOperation {
    type Output = ExportMetadataResult;
    type Error = MetadataApiError;

    fn first(&mut self) -> ExportTurn {
        if self.request.view == RoCrateExportView::Raw {
            self.stage = ExportStage::Raw;
            let mut raw = RawExportOperation::new(self.realm_id, self.request.clone());
            raw.routed = self.routed;
            return Ok(Next::Call(IoCall::child(raw)));
        }
        Ok(Next::Call(IoCall::child(LiveRecordOperation::new(
            self.request.document_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> ExportTurn {
        match self.stage {
            ExportStage::Raw => {
                let raw = result.child::<Option<ExportMetadataResult>, MetadataApiError>()??;
                if let Some(export) = raw {
                    return Ok(Next::Done(export));
                }
                // Without a raw revision the graph render answers, checked as for the full view.
                self.stage = ExportStage::Record;
                Ok(Next::Call(IoCall::child(LiveRecordOperation::new(
                    self.request.document_id,
                ))))
            }
            ExportStage::Record => {
                let record = live(result)?;
                let readable = RecordReadableOperation::new(
                    self.realm_id,
                    self.request.auth.clone(),
                    record.clone(),
                );
                self.record = Some(record);
                self.stage = ExportStage::Readable;
                Ok(Next::Call(IoCall::child(readable)))
            }
            ExportStage::Readable => {
                result.child::<(), MetadataApiError>()??;
                self.stage = ExportStage::Materialized;
                Ok(Next::Call(IoCall::child(RecordMaterializedOperation::new(
                    self.record()?,
                ))))
            }
            ExportStage::Materialized => match materialized(result) {
                Ok(()) => self.export(),
                Err(error) => self.wait(error),
            },
            ExportStage::Export => self.exported(result),
            ExportStage::Recheck => {
                let current = live(result)?;
                let record = self.record()?;
                // An older change that closes the document leaves the id of the newest one.
                if (current.last_event_id, current.public) != (record.last_event_id, record.public)
                {
                    return self.wait(MetadataApiError::ServiceUnavailable);
                }
                self.stage = ExportStage::Rematerialized;
                Ok(Next::Call(IoCall::child(RecordMaterializedOperation::new(
                    &current,
                ))))
            }
            ExportStage::Rematerialized => match materialized(result) {
                Ok(()) => self.finish(),
                Err(error) => self.wait(error),
            },
            ExportStage::Wait => {
                self.stage = ExportStage::Record;
                self.first()
            }
        }
    }
}

impl ExportOperation {
    pub fn new(realm_id: RealmId, request: ExportMetadataRequest) -> Self {
        Self {
            realm_id,
            request,
            stage: ExportStage::Record,
            record: None,
            render: None,
            routed: false,
            waits: 0,
        }
    }

    /// Answers as one holder of a routed read: a copy that is missing here is then only
    /// unavailable, since this holder may be behind and another one may hold the document.
    pub fn routed(mut self) -> Self {
        self.routed = true;
        self
    }

    fn record(&self) -> Result<&MetadataRegistryRecord, MetadataApiError> {
        self.record.as_ref().ok_or(MetadataApiError::NotFound)
    }

    fn wait(&mut self, error: MetadataApiError) -> ExportTurn {
        if error != MetadataApiError::ServiceUnavailable || self.waits == EXPORT_WAITS {
            return Err(error);
        }
        let wait = FIRST_WAIT * 2u32.pow(self.waits);
        self.waits += 1;
        self.render = None;
        self.stage = ExportStage::Wait;
        Ok(Next::Call(IoCall::Delay(wait)))
    }

    fn export(&mut self) -> ExportTurn {
        let record = self.record()?;
        let graph_iri = record.graph_iri.clone();
        let effect = match self.request.view {
            RoCrateExportView::Full | RoCrateExportView::Raw => {
                MetadataEffect::ExportRoCrate { graph_iri }
            }
            RoCrateExportView::Summary => MetadataEffect::ExportSummaryAt {
                graph_iri,
                cursor: record.last_event_id,
            },
            RoCrateExportView::Page => {
                if self.request.offset.is_some() && self.request.after.is_some() {
                    return Err(MetadataApiError::BadRequest);
                }
                MetadataEffect::ExportRoCratePage {
                    graph_iri,
                    limit: self
                        .request
                        .limit
                        .unwrap_or(PAGE_DEFAULT)
                        .clamp(1, PAGE_MAX),
                    offset: self.request.offset,
                    after: self.request.after.clone(),
                }
            }
        };
        let read = checked_call(effect, std::slice::from_ref(record));
        self.stage = ExportStage::Export;
        Ok(Next::Call(read))
    }

    /// Accepts only the answer of the asked view for this record's graph.
    fn exported(&mut self, result: IoResult) -> ExportTurn {
        let event = exported(result)?;
        let asked = &self.record()?.graph_iri;
        let answers = match (self.request.view, &event) {
            (
                RoCrateExportView::Full | RoCrateExportView::Raw,
                MetadataEvent::RoCrateExportResult { graph_iri, .. },
            )
            | (RoCrateExportView::Summary, MetadataEvent::RoCrateSummaryResult { graph_iri, .. })
            | (RoCrateExportView::Page, MetadataEvent::RoCratePageResult { graph_iri, .. }) => {
                graph_iri == asked
            }
            _ => false,
        };
        if !answers {
            return Err(unexpected_export(&event));
        }
        self.render = Some(event);
        self.stage = ExportStage::Recheck;
        Ok(Next::Call(IoCall::child(LiveRecordOperation::new(
            self.request.document_id,
        ))))
    }

    /// The render of the revision the record still names. A summary is kept only now, since the
    /// cache answers for exactly this revision.
    fn finish(&mut self) -> ExportTurn {
        let record = self.record.take().ok_or(MetadataApiError::NotFound)?;
        let raw = self.request.view == RoCrateExportView::Raw;
        match self.render.take().ok_or(MetadataApiError::NotFound)? {
            MetadataEvent::RoCrateExportResult { jsonld, .. } if raw => {
                rendered(record, jsonld).map(Next::Done)
            }
            MetadataEvent::RoCrateExportResult { jsonld, .. } => {
                Ok(Next::Done(ExportMetadataResult::Full { jsonld, record }))
            }
            MetadataEvent::RoCrateSummaryResult { jsonld, .. } => {
                let keep = keep_summary(&record, &jsonld);
                Ok(Next::Then {
                    output: ExportMetadataResult::Summary { jsonld, record },
                    calls: vec![keep],
                })
            }
            MetadataEvent::RoCratePageResult { page, .. } => {
                Ok(Next::Done(ExportMetadataResult::Page {
                    page: *page,
                    record,
                }))
            }
            other => Err(unexpected_export(&other)),
        }
    }
}

/// A live document the caller may read whose graph matches its record.
#[derive(Debug, PartialEq)]
pub struct VisibleRecordOperation {
    realm_id: RealmId,
    request: GetVisibleRequest,
    stage: VisibleStage,
    record: Option<MetadataRegistryRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum VisibleStage {
    Record,
    Readable,
    Materialized,
}

impl Operation for VisibleRecordOperation {
    type Output = MetadataRegistryRecord;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<MetadataRegistryRecord>, MetadataApiError> {
        Ok(Next::Call(IoCall::child(LiveRecordOperation::new(
            self.request.document_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<MetadataRegistryRecord>, MetadataApiError> {
        match self.stage {
            VisibleStage::Record => {
                let record = live(result)?;
                let readable = RecordReadableOperation::new(
                    self.realm_id,
                    self.request.auth.clone(),
                    record.clone(),
                );
                self.record = Some(record);
                self.stage = VisibleStage::Readable;
                Ok(Next::Call(IoCall::child(readable)))
            }
            VisibleStage::Readable => {
                result.child::<(), MetadataApiError>()??;
                let record = self.record.as_ref().ok_or(MetadataApiError::NotFound)?;
                self.stage = VisibleStage::Materialized;
                Ok(Next::Call(IoCall::child(RecordMaterializedOperation::new(
                    record,
                ))))
            }
            VisibleStage::Materialized => {
                materialized(result)?;
                let record = self.record.take().ok_or(MetadataApiError::NotFound)?;
                Ok(Next::Done(record))
            }
        }
    }
}

impl VisibleRecordOperation {
    pub fn new(realm_id: RealmId, request: GetVisibleRequest) -> Self {
        Self {
            realm_id,
            request,
            stage: VisibleStage::Record,
            record: None,
        }
    }
}

/// The raw view of a document, read from one storage snapshot: the record, the caller's read
/// permission and the raw revision all describe the same moment. `None` is a live, readable
/// document without a raw revision.
#[derive(Debug, PartialEq)]
pub struct RawExportOperation {
    realm_id: RealmId,
    request: ExportMetadataRequest,
    stage: RawStage,
    record: Option<MetadataRegistryRecord>,
    now_ms: u64,
    routed: bool,
}

#[derive(Debug, PartialEq)]
enum RawStage {
    Record(LiveRecordOperation),
    Readable(RecordReadableOperation),
    Raw(RawDisplayOperation),
}

type RawTurn = Result<Next<Option<ExportMetadataResult>>, MetadataApiError>;

impl Operation for RawExportOperation {
    type Output = Option<ExportMetadataResult>;
    type Error = MetadataApiError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }

    /// The embedded read check times the caller's permission on the runner's clock.
    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        if let RawStage::Readable(readable) = &mut self.stage {
            readable.stamp(now_ms);
        }
    }

    fn first(&mut self) -> RawTurn {
        let RawStage::Record(record) = &mut self.stage else {
            return Err(MetadataApiError::Internal(
                "the raw export was started".into(),
            ));
        };
        let turn = record.first()?;
        self.record_turn(turn)
    }

    fn next(&mut self, result: IoResult) -> RawTurn {
        match &mut self.stage {
            RawStage::Record(record) => {
                let turn = record.next(result)?;
                self.record_turn(turn)
            }
            RawStage::Readable(readable) => {
                let turn = readable.next(result)?;
                self.readable_turn(turn)
            }
            RawStage::Raw(raw) => {
                let turn = raw.next(result).map_err(raw_error)?;
                self.raw_turn(turn)
            }
        }
    }
}

impl RawExportOperation {
    pub fn new(realm_id: RealmId, request: ExportMetadataRequest) -> Self {
        Self {
            stage: RawStage::Record(LiveRecordOperation::new(request.document_id)),
            realm_id,
            request,
            record: None,
            now_ms: 0,
            routed: false,
        }
    }

    fn record_turn(&mut self, turn: Next<Option<MetadataRegistryRecord>>) -> RawTurn {
        let record = match embedded(turn) {
            Ok(record) => record.ok_or(MetadataApiError::NotFound)?,
            Err(pending) => return Ok(pending),
        };
        if !raw_identity_matches(&record, self.realm_id, self.request.document_id) {
            return Err(MetadataApiError::NotFound);
        }
        let mut readable =
            RecordReadableOperation::new(self.realm_id, self.request.auth.clone(), record.clone());
        self.record = Some(record);
        readable.stamp(self.now_ms);
        let turn = readable.first()?;
        self.stage = RawStage::Readable(readable);
        self.readable_turn(turn)
    }

    fn readable_turn(&mut self, turn: Next<()>) -> RawTurn {
        if let Err(pending) = embedded::<(), Option<ExportMetadataResult>>(turn) {
            return Ok(pending);
        }
        let record = self.record.as_ref().ok_or(MetadataApiError::NotFound)?;
        let mut raw = RawDisplayOperation::of_record(record);
        let turn = raw.first().map_err(raw_error)?;
        self.stage = RawStage::Raw(raw);
        self.raw_turn(turn)
    }

    // The record read of this snapshot found the document live, so a missing view means it has
    // no raw revision yet. Without any event here, this node holds only the document's record.
    fn raw_turn(&mut self, turn: Next<Option<MetadataRawView>>) -> RawTurn {
        let raw = match embedded(turn) {
            Ok(Some(raw)) => raw,
            Ok(None) if self.log_empty() => return Err(self.absent()),
            Ok(None) => return Ok(Next::Done(None)),
            Err(pending) => return Ok(pending),
        };
        let record = self.record.take().ok_or(MetadataApiError::NotFound)?;
        let dataset_digest = raw.revision.dataset_digest;
        Ok(Next::Done(Some(ExportMetadataResult::Raw {
            record,
            raw,
            dataset_digest,
        })))
    }

    fn log_empty(&self) -> bool {
        matches!(&self.stage, RawStage::Raw(raw) if raw.log_empty())
    }

    /// Asked directly, a node without a copy has nothing to show. As one holder of a routed
    /// read it is only behind, and its answer must not contradict a holder that has the copy.
    fn absent(&self) -> MetadataApiError {
        match self.routed {
            true => MetadataApiError::ServiceUnavailable,
            false => MetadataApiError::NotFound,
        }
    }
}

/// Keeps the summary of `record`'s revision in this node's cache.
pub(super) fn keep_summary(record: &MetadataRegistryRecord, jsonld: &str) -> IoCall {
    metadata_call(MetadataEffect::KeepSummary {
        graph_iri: record.graph_iri.clone(),
        cursor: record.last_event_id,
        jsonld: jsonld.to_string(),
    })
}

fn unexpected_export(event: &MetadataEvent) -> MetadataApiError {
    MetadataApiError::Internal(format!(
        "unexpected metadata export event: {}",
        event.label()
    ))
}

/// The summary of a graph at a document cursor. Run it only after the caller's read check
/// accepted that document, since the cached summary carries no authorization data.
#[derive(Debug, PartialEq)]
pub struct SummaryOperation {
    record: MetadataRegistryRecord,
}

impl Operation for SummaryOperation {
    type Output = String;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<String>, MetadataApiError> {
        let effect = MetadataEffect::ExportSummaryAt {
            graph_iri: self.record.graph_iri.clone(),
            cursor: self.record.last_event_id,
        };
        let records = std::slice::from_ref(&self.record);
        Ok(Next::Call(checked_call(effect, records)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<String>, MetadataApiError> {
        match exported(result)? {
            MetadataEvent::RoCrateSummaryResult { jsonld, .. } => Ok(Next::Done(jsonld)),
            other => Err(MetadataApiError::Internal(format!(
                "unexpected metadata summary event: {}",
                other.label()
            ))),
        }
    }
}

impl SummaryOperation {
    pub fn new(record: &MetadataRegistryRecord) -> Self {
        Self {
            record: record.clone(),
        }
    }
}

/// The answer of a graph export, or why there is none.
fn exported(result: IoResult) -> Result<MetadataEvent, MetadataApiError> {
    match result.event()? {
        Event::Metadata(MetadataEvent::Error { error, .. }) => Err(map_event_error(error)),
        Event::Metadata(event) => Ok(event),
        other => Err(MetadataApiError::Internal(format!(
            "unexpected metadata export event: {}",
            other.label()
        ))),
    }
}

fn live(result: IoResult) -> Result<MetadataRegistryRecord, MetadataApiError> {
    result
        .child::<Option<MetadataRegistryRecord>, LiveRecordsError>()??
        .ok_or(MetadataApiError::NotFound)
}

fn materialized(result: IoResult) -> Result<(), MetadataApiError> {
    match result.child::<bool, StorageReadError>()? {
        Ok(true) => Ok(()),
        Ok(false) => Err(MetadataApiError::ServiceUnavailable),
        Err(error) => Err(MetadataApiError::Internal(error.to_string())),
    }
}

/// The raw view of a document without a raw revision: the render of its graph, proven
/// materialized at the record's last event before and after the export, as a device shows it.
fn rendered(
    record: MetadataRegistryRecord,
    jsonld: String,
) -> Result<ExportMetadataResult, MetadataApiError> {
    let revision = rendered_revision(jsonld, record.last_event_id).map_err(map_event_error)?;
    let dataset_digest = revision.dataset_digest;
    Ok(ExportMetadataResult::Raw {
        raw: MetadataRawView {
            revision,
            projection_state: MaterializationState::Materialized,
            projected_event_id: Some(record.last_event_id),
        },
        dataset_digest,
        record,
    })
}

/// The output of an embedded step once it finished, or the turn that passes its call on.
fn embedded<T, U>(turn: Next<T>) -> Result<T, Next<U>> {
    match turn {
        Next::Done(output) | Next::Then { output, .. } => Ok(output),
        Next::Call(call) => Err(Next::Call(call)),
        Next::Wait => Err(Next::Wait),
    }
}

pub(super) fn raw_identity_matches(
    record: &MetadataRegistryRecord,
    realm_id: RealmId,
    document_id: Ulid,
) -> bool {
    record.realm_id == realm_id && record.document_id == document_id
}

fn raw_error(error: RawReadError) -> MetadataApiError {
    match error {
        RawReadError::LimitExceeded(_)
        | RawReadError::Metadata(MetadataError::LocalUnavailable(_)) => {
            MetadataApiError::ServiceUnavailable
        }
        error => MetadataApiError::Internal(error.to_string()),
    }
}

#[cfg(test)]
mod call_tests {
    //! Drives the export operations through their children and graph answers without I/O.

    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::metadata::{
        MetadataError, MetadataRawRevision, MetadataRoCratePage, raw_context_digest,
    };

    fn realm() -> RealmId {
        RealmId::from_bytes([1; 32])
    }

    fn record(cursor: u64) -> MetadataRegistryRecord {
        let document_id = Ulid::from_parts(3, 3);
        MetadataRegistryRecord {
            realm_id: realm(),
            group_id: Ulid::from_parts(2, 2),
            document_id,
            document_path: "datasets/export".to_string(),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public: true,
            permission_path: String::new(),
            placement: aruna_core::structs::placement::record::PlacementRef::NIL,
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms: 1,
            establishing_event_id: Ulid::from_parts(4, 4),
            last_event_id: Ulid::from_parts(cursor, 4),
        }
    }

    fn request(view: RoCrateExportView) -> ExportMetadataRequest {
        ExportMetadataRequest {
            document_id: Ulid::from_parts(3, 3),
            auth: None,
            view,
            limit: None,
            offset: None,
            after: None,
        }
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn answer(event: MetadataEvent) -> IoResult {
        IoResult::Event(Box::new(Event::Metadata(event)))
    }

    /// An export that has waited as often as it may.
    fn patient(view: RoCrateExportView) -> ExportOperation {
        let mut export = ExportOperation::new(realm(), request(view));
        export.waits = EXPORT_WAITS;
        export
    }

    /// An export answered up to its graph export: found, readable and materialized.
    fn at_export(view: RoCrateExportView) -> (ExportOperation, ExportTurn) {
        let mut export = patient(view);
        assert!(matches!(export.first(), Ok(Next::Call(IoCall::Child(_)))));
        export
            .next(child(Ok::<_, LiveRecordsError>(Some(record(5)))))
            .unwrap();
        export.next(child(Ok::<_, MetadataApiError>(()))).unwrap();
        let turn = export.next(child(Ok::<_, StorageReadError>(true)));
        (export, turn)
    }

    /// A raw export of a document without a raw revision, answered up to the materialized check.
    fn at_render() -> ExportOperation {
        let mut export = patient(RoCrateExportView::Raw);
        assert!(matches!(export.first(), Ok(Next::Call(IoCall::Child(_)))));
        let unrevised = child(Ok::<Option<ExportMetadataResult>, MetadataApiError>(None));
        assert!(matches!(
            export.next(unrevised),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        export
            .next(child(Ok::<_, LiveRecordsError>(Some(record(5)))))
            .unwrap();
        export.next(child(Ok::<_, MetadataApiError>(()))).unwrap();
        export
    }

    #[test]
    fn raw_renders_graph() {
        let mut export = at_render();
        let graph_iri = record(5).graph_iri;
        assert_eq!(
            export.next(child(Ok::<_, StorageReadError>(true))),
            Ok(Next::Call(checked_call(
                MetadataEffect::ExportRoCrate {
                    graph_iri: graph_iri.clone(),
                },
                &[record(5)],
            )))
        );
        let jsonld = r#"{"@context":"https://w3id.org/ro/crate/1.2/context","@graph":[]}"#;
        let full = answer(MetadataEvent::RoCrateExportResult {
            graph_iri,
            jsonld: jsonld.to_string(),
        });
        assert!(matches!(
            export.next(full),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        export
            .next(child(Ok::<_, LiveRecordsError>(Some(record(5)))))
            .unwrap();
        let cursor = record(5).last_event_id;
        let revision = MetadataRawRevision {
            jsonld: jsonld.to_string(),
            winning_event_id: cursor,
            context_digest: raw_context_digest(jsonld).unwrap(),
            dataset_digest: craqle::canonicalize_jsonld(jsonld)
                .ok()
                .map(|canonical| canonical.digest),
            merged: None,
        };
        let expected = ExportMetadataResult::Raw {
            record: record(5),
            dataset_digest: revision.dataset_digest,
            raw: MetadataRawView {
                revision,
                projection_state: MaterializationState::Materialized,
                projected_event_id: Some(cursor),
            },
        };
        assert_eq!(
            export.next(child(Ok::<_, StorageReadError>(true))),
            Ok(Next::Done(expected))
        );
    }

    #[test]
    fn raw_awaits_projection() {
        // A graph not materialized at the record's cursor, pending or failed, is unavailable.
        let mut pending = at_render();
        assert_eq!(
            pending.next(child(Ok::<_, StorageReadError>(false))),
            Err(MetadataApiError::ServiceUnavailable)
        );
        // A revision that lands during the render is refused, not labeled with the older cursor.
        let mut moved = at_render();
        moved.next(child(Ok::<_, StorageReadError>(true))).unwrap();
        let full = answer(MetadataEvent::RoCrateExportResult {
            graph_iri: record(5).graph_iri,
            jsonld: "{}".to_string(),
        });
        moved.next(full).unwrap();
        assert_eq!(
            moved.next(child(Ok::<_, LiveRecordsError>(Some(record(6))))),
            Err(MetadataApiError::ServiceUnavailable)
        );
        // A document deleted before the render is not found.
        let mut deleted = ExportOperation::new(realm(), request(RoCrateExportView::Raw));
        deleted.first().unwrap();
        let unrevised = child(Ok::<Option<ExportMetadataResult>, MetadataApiError>(None));
        deleted.next(unrevised).unwrap();
        assert_eq!(
            deleted.next(child(
                Ok::<Option<MetadataRegistryRecord>, LiveRecordsError>(None)
            )),
            Err(MetadataApiError::NotFound)
        );
    }

    #[test]
    fn raw_keeps_revision() {
        let stored = ExportMetadataResult::Raw {
            record: record(5),
            raw: MetadataRawView {
                revision: MetadataRawRevision {
                    jsonld: "{}".to_string(),
                    winning_event_id: record(5).last_event_id,
                    context_digest: [1; 32],
                    dataset_digest: Some([2; 32]),
                    merged: None,
                },
                projection_state: MaterializationState::Pending,
                projected_event_id: None,
            },
            dataset_digest: Some([2; 32]),
        };
        let mut revised = ExportOperation::new(realm(), request(RoCrateExportView::Raw));
        revised.first().unwrap();
        assert_eq!(
            revised.next(child(Ok::<_, MetadataApiError>(Some(stored.clone())))),
            Ok(Next::Done(stored))
        );
        // A missing or unreadable document stays not found.
        let mut hidden = ExportOperation::new(realm(), request(RoCrateExportView::Raw));
        hidden.first().unwrap();
        let refused = Err::<Option<ExportMetadataResult>, _>(MetadataApiError::NotFound);
        assert_eq!(hidden.next(child(refused)), Err(MetadataApiError::NotFound));
    }

    #[test]
    fn summary_exports_cursor() {
        let (mut export, turn) = at_export(RoCrateExportView::Summary);
        let cursor = record(5).last_event_id;
        assert_eq!(
            turn,
            Ok(Next::Call(checked_call(
                MetadataEffect::ExportSummaryAt {
                    graph_iri: record(5).graph_iri,
                    cursor,
                },
                &[record(5)],
            )))
        );
        let summary = answer(MetadataEvent::RoCrateSummaryResult {
            graph_iri: record(5).graph_iri,
            jsonld: "{}".to_string(),
        });
        assert!(matches!(
            export.next(summary),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let same = child(Ok::<_, LiveRecordsError>(Some(record(5))));
        export.next(same).unwrap();
        // The summary is kept for its cursor once that revision still stands.
        assert_eq!(
            export.next(child(Ok::<_, StorageReadError>(true))),
            Ok(Next::Then {
                output: ExportMetadataResult::Summary {
                    jsonld: "{}".to_string(),
                    record: record(5),
                },
                calls: vec![keep_summary(&record(5), "{}")],
            })
        );
    }

    // A render of any view is refused when a revision landed or began to land meanwhile.
    #[test]
    fn renders_recheck_cursor() {
        let graph_iri = || record(5).graph_iri;
        let jsonld = || "{}".to_string();
        let page = MetadataRoCratePage {
            jsonld: jsonld(),
            total_data_entities: 0,
            returned_data_entities: 0,
            next_offset: None,
            next_cursor: None,
        };
        let renders = [
            (
                RoCrateExportView::Full,
                MetadataEvent::RoCrateExportResult {
                    graph_iri: graph_iri(),
                    jsonld: jsonld(),
                },
            ),
            (
                RoCrateExportView::Summary,
                MetadataEvent::RoCrateSummaryResult {
                    graph_iri: graph_iri(),
                    jsonld: jsonld(),
                },
            ),
            (
                RoCrateExportView::Page,
                MetadataEvent::RoCratePageResult {
                    graph_iri: graph_iri(),
                    page: Box::new(page),
                },
            ),
        ];
        for (view, render) in renders {
            let rendered = || {
                let (mut export, _) = at_export(view);
                let recheck = export.next(answer(render.clone()));
                assert!(matches!(recheck, Ok(Next::Call(IoCall::Child(_)))));
                export
            };
            let unavailable = Err(MetadataApiError::ServiceUnavailable);
            // An older change that lets fewer people in leaves the id of the newest one.
            let mut closed = record(5);
            closed.public = !closed.public;
            for moved in [record(6), closed] {
                let moved = child(Ok::<_, LiveRecordsError>(Some(moved)));
                assert_eq!(rendered().next(moved), unavailable, "{view:?}");
            }
            let mut pending = rendered();
            let same = child(Ok::<_, LiveRecordsError>(Some(record(5))));
            pending.next(same).unwrap();
            let status = child(Ok::<_, StorageReadError>(false));
            assert_eq!(pending.next(status), unavailable, "{view:?}");
        }
    }

    #[test]
    fn export_refuses_mismatch() {
        // An answer of another view, or for another graph, is no answer to this export.
        let summary = || {
            answer(MetadataEvent::RoCrateSummaryResult {
                graph_iri: record(5).graph_iri,
                jsonld: "{}".to_string(),
            })
        };
        for view in [RoCrateExportView::Full, RoCrateExportView::Page] {
            let (mut export, _) = at_export(view);
            assert!(matches!(
                export.next(summary()),
                Err(MetadataApiError::Internal(_))
            ));
        }
        let mut raw = at_render();
        raw.next(child(Ok::<_, StorageReadError>(true))).unwrap();
        assert!(matches!(
            raw.next(summary()),
            Err(MetadataApiError::Internal(_))
        ));
        let (mut export, _) = at_export(RoCrateExportView::Full);
        let foreign = answer(MetadataEvent::RoCrateExportResult {
            graph_iri: "urn:aruna:other".to_string(),
            jsonld: "{}".to_string(),
        });
        assert!(matches!(
            export.next(foreign),
            Err(MetadataApiError::Internal(_))
        ));
    }

    #[test]
    fn page_refuses_cursors() {
        let mut export = ExportOperation::new(realm(), {
            let mut request = request(RoCrateExportView::Page);
            request.offset = Some(1);
            request.after = Some("x".to_string());
            request
        });
        export.first().unwrap();
        export
            .next(child(Ok::<_, LiveRecordsError>(Some(record(5)))))
            .unwrap();
        export.next(child(Ok::<_, MetadataApiError>(()))).unwrap();
        assert_eq!(
            export.next(child(Ok::<_, StorageReadError>(true))),
            Err(MetadataApiError::BadRequest)
        );
    }

    #[test]
    fn unmaterialized_unavailable() {
        let mut export = patient(RoCrateExportView::Summary);
        export.first().unwrap();
        export
            .next(child(Ok::<_, LiveRecordsError>(Some(record(5)))))
            .unwrap();
        export.next(child(Ok::<_, MetadataApiError>(()))).unwrap();
        assert_eq!(
            export.next(child(Ok::<_, StorageReadError>(false))),
            Err(MetadataApiError::ServiceUnavailable)
        );
        let missing = answer(MetadataEvent::Error {
            graph_iri: None,
            error: MetadataError::GraphNotFound,
        });
        assert_eq!(exported(missing), Err(MetadataApiError::ServiceUnavailable));
    }

    // A reader who comes between a change and its graph gets the graph, not a refusal.
    #[test]
    fn waits_for_graph() {
        let mut export = ExportOperation::new(realm(), request(RoCrateExportView::Full));
        let mut turn = export.first();
        for wait in 0..=EXPORT_WAITS {
            // Each try reads the record and checks the rights anew.
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
            let found = child(Ok::<_, LiveRecordsError>(Some(record(5))));
            export.next(found).unwrap();
            export.next(child(Ok::<_, MetadataApiError>(()))).unwrap();
            turn = export.next(child(Ok::<_, StorageReadError>(false)));
            if wait < EXPORT_WAITS {
                let pause = FIRST_WAIT * 2u32.pow(wait);
                assert_eq!(turn, Ok(Next::Call(IoCall::Delay(pause))));
                turn = export.next(IoResult::Woke);
            }
        }
        assert_eq!(turn, Err(MetadataApiError::ServiceUnavailable));

        // A revision that landed during the render is read once more, and then answers.
        let mut export = ExportOperation::new(realm(), request(RoCrateExportView::Summary));
        export.first().unwrap();
        for cursor in [5, 6] {
            let found = || child(Ok::<_, LiveRecordsError>(Some(record(cursor))));
            export.next(found()).unwrap();
            export.next(child(Ok::<_, MetadataApiError>(()))).unwrap();
            let built = || child(Ok::<_, StorageReadError>(true));
            export.next(built()).unwrap();
            let summary = answer(MetadataEvent::RoCrateSummaryResult {
                graph_iri: record(cursor).graph_iri,
                jsonld: "{}".to_string(),
            });
            export.next(summary).unwrap();
            let newest = child(Ok::<_, LiveRecordsError>(Some(record(6))));
            let turn = export.next(newest);
            if cursor == 5 {
                assert_eq!(turn, Ok(Next::Call(IoCall::Delay(FIRST_WAIT))));
                export.next(IoResult::Woke).unwrap();
            } else {
                assert!(matches!(export.next(built()), Ok(Next::Then { .. })));
            }
        }
    }

    #[test]
    fn raw_reads_snapshot() {
        let mut raw = RawExportOperation::new(realm(), request(RoCrateExportView::Raw));
        assert_eq!(raw.transaction(), TransactionMode::ReadSnapshot);
        // The record read is the first call of the embedded live record read.
        assert!(matches!(raw.first(), Ok(Next::Call(IoCall::Read(_)))));
        assert_eq!(
            raw.next(IoResult::Values(vec![None])),
            Err(MetadataApiError::NotFound)
        );
    }

    #[test]
    fn visible_needs_record() {
        let mut visible = VisibleRecordOperation::new(
            realm(),
            GetVisibleRequest {
                document_id: Ulid::from_parts(3, 3),
                auth: None,
            },
        );
        visible.first().unwrap();
        assert_eq!(
            visible.next(child(
                Ok::<Option<MetadataRegistryRecord>, LiveRecordsError>(None)
            )),
            Err(MetadataApiError::NotFound)
        );
    }
}
