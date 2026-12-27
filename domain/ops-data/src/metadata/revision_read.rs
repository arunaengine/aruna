//! Loads a document's raw revision and its stored raw state.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::{
    DOCUMENT_LIFECYCLE_KEYSPACE, EVENT_LOG_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
    MATERIALIZATION_STATUS_KEYSPACE, RAW_REVISION_KEYSPACE, VALIDATION_STATUS_KEYSPACE,
};
use aruna_core::metadata::api::MetadataRawView;
use aruna_core::metadata::{
    GraphLifecycleRecord, MaterializationState, MaterializationStatusRecord, MetadataError,
    MetadataEventRecord, MetadataLifecycleRecord, MetadataMergedRevision, MetadataRawRevision,
    ProfileValidationStatus, raw_holds_private, resolve_raw_revision,
};
use aruna_core::operation::Operation;
use aruna_core::storage_entries::{
    create_event_key, document_lifecycle_key, graph_lifecycle_key, materialization_status_key,
    profile_validation_key, raw_revision_key,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{Key, TxnId, Value};
use ulid::Ulid;

use crate::metadata::profile::validation::violation_count;
use crate::metadata::raw_events::{
    RawEventsOperation, RawLoadBudget, RawReadError, RawRevisionState,
};
use crate::metadata::raw_revision::{created_raw_state, rendered_revision};

/// The materialization status, when asked for, and the raw revision of a live document.
pub type RawViewOutput = (
    Option<MaterializationStatusRecord>,
    Option<MetadataRawRevision>,
);

/// One row read, in the caller's transaction when there is one.
fn row_call(key_space: &'static str, key: Key, txn_id: Option<TxnId>) -> IoCall {
    let reads = vec![(key_space, key)];
    match txn_id {
        // The caller's transaction is not the runner's, so the read goes out as an effect.
        Some(txn_id) => IoCall::Effect(Box::new(Effect::Storage(StorageEffect::BatchRead {
            reads,
            txn_id: Some(txn_id),
        }))),
        None => IoCall::Read(reads),
    }
}

fn decode<T: serde::de::DeserializeOwned>(value: Option<Value>) -> Result<Option<T>, RawReadError> {
    value
        .map(|value| postcard::from_bytes::<T>(&value))
        .transpose()
        .map_err(|error| ConversionError::from(error).into())
}

/// The stored raw state. A row from before may hold an older text with the joined one beside it;
/// then the joined one is shown, and `merged` still tells its findings.
fn stored_state(value: Option<Value>) -> Result<Option<RawRevisionState>, RawReadError> {
    let mut state = decode::<RawRevisionState>(value)?;
    if let Some(state) = &mut state
        && let Some(merged) = (state.revision.as_mut()).and_then(|older| older.merged.take())
    {
        let joined = rendered_revision(merged.jsonld.clone(), state.last_event_id)?;
        state.revision = Some(MetadataRawRevision {
            merged: Some(merged),
            ..joined
        });
    }
    Ok(state)
}

#[derive(Debug, PartialEq)]
enum ViewStep {
    Status,
    Document,
    Graph,
    Raw,
    Events,
}

/// A deleted document or graph has no revision. A merged document answers with its
/// stored revision; otherwise the event log is replayed within the raw budget.
#[derive(Debug, PartialEq)]
pub struct RawViewOperation {
    document_id: Ulid,
    txn_id: Option<TxnId>,
    with_status: bool,
    status: Option<MaterializationStatusRecord>,
    events: Option<RawEventsOperation>,
    /// The newest event the view shows.
    until: Option<Ulid>,
    /// Whether the reader may only have come with the newest change.
    open: bool,
    step: ViewStep,
    log_empty: bool,
}

type ViewTurn = Result<Next<RawViewOutput>, RawReadError>;

impl RawViewOperation {
    pub fn new(document_id: Ulid, txn_id: Option<TxnId>, with_status: bool) -> Self {
        Self {
            document_id,
            txn_id,
            with_status,
            status: None,
            events: None,
            until: None,
            open: false,
            step: ViewStep::Document,
            log_empty: false,
        }
    }

    /// Reads only the raw revision of a live document, outside any transaction.
    pub fn revision(document_id: Ulid) -> Self {
        Self::new(document_id, None, false)
    }

    /// Replays no event after `event_id`.
    pub fn until(mut self, event_id: Ulid) -> Self {
        self.until = Some(event_id);
        self
    }

    /// Whether the replay found no event at all: this node holds no copy of the document.
    pub fn log_empty(&self) -> bool {
        self.log_empty
    }

    fn read(&mut self, step: ViewStep, key_space: &'static str, key: Key) -> ViewTurn {
        self.step = step;
        Ok(Next::Call(row_call(key_space, key, self.txn_id)))
    }

    fn done(&mut self, revision: Option<MetadataRawRevision>) -> ViewTurn {
        Ok(Next::Done((self.status.take(), revision)))
    }

    fn read_document(&mut self) -> ViewTurn {
        let key = document_lifecycle_key(self.document_id);
        self.read(ViewStep::Document, DOCUMENT_LIFECYCLE_KEYSPACE, key)
    }

    fn document_read(&mut self, value: Option<Value>) -> ViewTurn {
        let record = decode::<MetadataLifecycleRecord>(value)?;
        if matches!(record, Some(MetadataLifecycleRecord::Delete { .. })) {
            return self.done(None);
        }
        let graph_iri = MetadataRegistryRecord::graph_iri_for(self.document_id);
        self.read(
            ViewStep::Graph,
            GRAPH_LIFECYCLE_KEYSPACE,
            graph_lifecycle_key(&graph_iri),
        )
    }

    fn graph_read(&mut self, value: Option<Value>) -> ViewTurn {
        let record = decode::<GraphLifecycleRecord>(value)?;
        if record.is_some_and(|record| record.is_deleted()) {
            return self.done(None);
        }
        let key = raw_revision_key(self.document_id);
        self.read(ViewStep::Raw, RAW_REVISION_KEYSPACE, key)
    }

    // Once a batch has merged, the rendered graph is the document's revision;
    // the authored-text replay only serves a document until then.
    fn raw_read(&mut self, value: Option<Value>) -> ViewTurn {
        if let Some(state) = stored_state(value)?
            && state.merged
        {
            return self.done(state.revision);
        }
        let budget = RawLoadBudget::default();
        let mut events =
            RawEventsOperation::new(self.document_id, None, self.until, self.txn_id, budget);
        let turn = events.first()?;
        self.events = Some(events);
        self.step = ViewStep::Events;
        self.events_turn(turn)
    }

    /// Passes the event read's calls on until it finishes, then resolves the revision.
    fn events_turn(&mut self, turn: Next<Vec<MetadataEventRecord>>) -> ViewTurn {
        match turn {
            Next::Call(call) => Ok(Next::Call(call)),
            Next::Wait => Ok(Next::Wait),
            // The event read is a plain read, so it has no calls after a commit.
            Next::Done(events) | Next::Then { output: events, .. } => {
                self.events = None;
                self.log_empty = events.is_empty();
                named_last(&events, self.until)?;
                if self.open && raw_holds_private(&events) {
                    let message = "a change of the document is not taken in yet";
                    return Err(MetadataError::LocalUnavailable(message.to_string()).into());
                }
                let revision = resolve_raw_revision(&events)?;
                self.done(revision)
            }
        }
    }
}

impl Operation for RawViewOperation {
    type Output = RawViewOutput;
    type Error = RawReadError;

    fn first(&mut self) -> ViewTurn {
        if !self.with_status {
            return self.read_document();
        }
        let key = materialization_status_key(self.document_id);
        self.read(ViewStep::Status, MATERIALIZATION_STATUS_KEYSPACE, key)
    }

    fn next(&mut self, result: IoResult) -> ViewTurn {
        if self.step == ViewStep::Events {
            let turn = match self.events.as_mut() {
                Some(events) => events.next(result)?,
                None => return Err(RawReadError::UnexpectedEvent("no event read".into())),
            };
            return self.events_turn(turn);
        }
        let value = result.value()?;
        match self.step {
            ViewStep::Status => {
                self.status = decode(value)?;
                self.read_document()
            }
            ViewStep::Document => self.document_read(value),
            ViewStep::Graph => self.graph_read(value),
            _ => self.raw_read(value),
        }
    }
}

/// Fails while the event `until` names is not logged here. A row can come before its event, and an
/// earlier text may be for fewer readers.
fn named_last(events: &[MetadataEventRecord], until: Option<Ulid>) -> Result<(), MetadataError> {
    match (until, events.last()) {
        (Some(until), Some(last)) if last.event_id != until => {
            let message = "the newest change of the document is not here yet";
            Err(MetadataError::LocalUnavailable(message.to_string()))
        }
        _ => Ok(()),
    }
}

/// A live document's displayed revision with how far its projection caught up, and in `merged` how
/// many findings keep it from its Profile; `None` once the document or its graph is deleted or no
/// revision exists.
#[derive(Debug, PartialEq)]
pub struct RawDisplayOperation {
    view: RawViewOperation,
    /// The view while its validation status is read.
    shown: Option<MetadataRawView>,
}

impl RawDisplayOperation {
    pub fn new(document_id: Ulid) -> Self {
        Self {
            view: RawViewOperation::new(document_id, None, true),
            shown: None,
        }
    }

    /// Shows no event after the one `record` names, since its readers may not be those of a
    /// later one.
    pub fn of_record(record: &MetadataRegistryRecord) -> Self {
        let mut display = Self::new(record.document_id);
        display.view.until = Some(record.last_event_id);
        display.view.open = record.public;
        display
    }

    /// Whether the replay found no event at all: this node holds no copy of the document.
    pub fn log_empty(&self) -> bool {
        self.view.log_empty()
    }

    fn view_turn(
        &mut self,
        turn: Next<RawViewOutput>,
    ) -> Result<Next<Option<MetadataRawView>>, RawReadError> {
        let (status, revision) = match turn {
            Next::Call(call) => return Ok(Next::Call(call)),
            Next::Wait => return Ok(Next::Wait),
            Next::Done(output) | Next::Then { output, .. } => output,
        };
        let Some(revision) = revision else {
            return Ok(Next::Done(None));
        };
        self.shown = Some(displayed(status, revision));
        let key = profile_validation_key(self.view.document_id);
        Ok(Next::Call(row_call(VALIDATION_STATUS_KEYSPACE, key, None)))
    }
}

/// Notes how many findings keep `revision` from its Profile, if `status` is about this very text.
fn note_findings(revision: &mut MetadataRawRevision, status: Option<ProfileValidationStatus>) {
    let digest = revision.dataset_digest;
    if let Some(status) = status.filter(|_| digest.is_some())
        && status.dataset_digest == digest
    {
        let findings = violation_count(&status);
        revision.merged = (findings > 0).then(|| MetadataMergedRevision {
            jsonld: revision.jsonld.clone(),
            findings,
        });
    }
}

/// The view of `revision`: projected once the status is materialized at exactly its digests.
fn displayed(
    status: Option<MaterializationStatusRecord>,
    revision: MetadataRawRevision,
) -> MetadataRawView {
    let projection_state = status
        .as_ref()
        .map_or(MaterializationState::Pending, |status| status.state);
    let projected_event_id = status
        .filter(|status| {
            status.state == MaterializationState::Materialized
                && status.event_id == revision.winning_event_id
                && status.context_digest == Some(revision.context_digest)
                && status.dataset_digest == revision.dataset_digest
        })
        .map(|status| status.event_id);
    MetadataRawView {
        revision,
        projection_state,
        projected_event_id,
    }
}

impl Operation for RawDisplayOperation {
    type Output = Option<MetadataRawView>;
    type Error = RawReadError;

    fn first(&mut self) -> Result<Next<Self::Output>, RawReadError> {
        let turn = self.view.first()?;
        self.view_turn(turn)
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, RawReadError> {
        if let Some(mut shown) = self.shown.take() {
            note_findings(&mut shown.revision, decode(result.value()?)?);
            return Ok(Next::Done(Some(shown)));
        }
        let turn = self.view.next(result)?;
        self.view_turn(turn)
    }
}

/// Reads a document's raw state outside any transaction: the stored one once a batch has merged,
/// what the create says before that.
#[derive(Debug, PartialEq)]
pub struct RawStateOperation {
    document_id: Ulid,
    /// Whether only a merged state is asked for.
    only_merged: bool,
    /// Whether the create event is read in place of the missing state.
    create: bool,
}

impl RawStateOperation {
    pub fn new(document_id: Ulid) -> Self {
        Self {
            document_id,
            only_merged: false,
            create: false,
        }
    }

    /// Reads only the state a merge stored.
    pub fn merged(document_id: Ulid) -> Self {
        Self {
            only_merged: true,
            ..Self::new(document_id)
        }
    }
}

impl Operation for RawStateOperation {
    type Output = Option<RawRevisionState>;
    type Error = RawReadError;

    fn first(&mut self) -> Result<Next<Self::Output>, RawReadError> {
        let key = raw_revision_key(self.document_id);
        Ok(Next::Call(row_call(RAW_REVISION_KEYSPACE, key, None)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, RawReadError> {
        let value = result.value()?;
        if self.create {
            let create = decode::<MetadataEventRecord>(value)?;
            // A create with a broken text never leaves a state.
            let state = create.and_then(|create| created_raw_state(&create).ok());
            return Ok(Next::Done(state));
        }
        if value.is_none() && !self.only_merged {
            self.create = true;
            let key = create_event_key(self.document_id);
            return Ok(Next::Call(row_call(EVENT_LOG_KEYSPACE, key, None)));
        }
        Ok(Next::Done(stored_state(value)?))
    }
}

#[cfg(test)]
mod call_tests {
    use super::*;
    use crate::metadata::profile::rules::not_profiled_status;
    use crate::metadata::raw_events::call_tests::{event, page, page_call, row};
    use aruna_core::calls::IoError;
    use aruna_core::errors::StorageError;
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::metadata::{
        MetadataBatchSource, MetadataDeleteRecord, ProfileValidationCompleteness,
        ProfileValidationFinding, ProfileValidationSeverity, ProfileValidationState,
    };
    use aruna_core::testing::batch_payload;

    fn document() -> Ulid {
        event(10).record.document_id
    }

    fn raw_revision(winning: u8) -> MetadataRawRevision {
        MetadataRawRevision {
            jsonld: "{}".to_string(),
            winning_event_id: Ulid::from_bytes([winning; 16]),
            context_digest: [1; 32],
            dataset_digest: Some([2; 32]),
            merged: None,
        }
    }

    fn status(event: u8, state: MaterializationState) -> MaterializationStatusRecord {
        MaterializationStatusRecord {
            document_id: document(),
            event_id: Ulid::from_bytes([event; 16]),
            graph_iri: String::new(),
            context_digest: Some([1; 32]),
            dataset_digest: Some([2; 32]),
            state,
            attempts: 0,
            failures: 0,
            last_error: None,
            updated_at_ms: 1,
        }
    }

    #[test]
    fn display_reads_status() {
        let mut display = RawDisplayOperation::new(document());
        assert_eq!(
            display.first(),
            Ok(read_call(
                MATERIALIZATION_STATUS_KEYSPACE,
                materialization_status_key(document())
            ))
        );
        // A deleted document has no view.
        let stored = status(4, MaterializationState::Materialized);
        let row = Some(postcard::to_allocvec(&stored).unwrap().into());
        display.next(IoResult::Values(vec![row])).unwrap();
        let first = event(10);
        let deleted = MetadataLifecycleRecord::Delete {
            event: MetadataDeleteRecord {
                event_id: Ulid::from_parts(1, 20),
                tombstone: GraphLifecycleRecord::deleted(
                    first.record.graph_iri.clone(),
                    first.record.realm_id,
                    first.record.group_id,
                    first.record.document_id,
                    2,
                ),
                deleted_after_id: first.event_id,
            },
        };
        assert_eq!(display.next(value(bytes(&deleted))), Ok(Next::Done(None)));
    }

    #[test]
    fn display_marks_projection() {
        let exact = displayed(
            Some(status(4, MaterializationState::Materialized)),
            raw_revision(4),
        );
        assert_eq!(exact.projection_state, MaterializationState::Materialized);
        assert_eq!(exact.projected_event_id, Some(Ulid::from_bytes([4; 16])));
        let behind = displayed(
            Some(status(3, MaterializationState::Materialized)),
            raw_revision(4),
        );
        assert_eq!(behind.projected_event_id, None);
        let missing = displayed(None, raw_revision(4));
        assert_eq!(missing.projection_state, MaterializationState::Pending);
        assert_eq!(missing.projected_event_id, None);
    }

    // Only a check of exactly the shown text says how much of it does not fit. The row of a node
    // from before says it itself, until the joined text is checked again.
    #[test]
    fn note_needs_digest() {
        let finding = ProfileValidationFinding {
            code: "max_count".to_string(),
            severity: ProfileValidationSeverity::Violation,
            focus_node: None,
            path: None,
            rule: "maxCount".to_string(),
            message: "two names".to_string(),
            profile_revision: None,
            completeness: ProfileValidationCompleteness::Complete,
        };
        let status = |digest: u8, state| ProfileValidationStatus {
            dataset_digest: Some([digest; 32]),
            state,
            findings: vec![finding.clone(); 2],
            ..not_profiled_status(document())
        };
        let (invalid, valid) = (
            ProfileValidationState::Invalid,
            ProfileValidationState::Valid,
        );
        let older = Some(MetadataMergedRevision {
            jsonld: "{}".to_string(),
            findings: 7,
        });
        for (status, stored, findings) in [
            (None, None, None),
            (Some(status(2, invalid)), None, Some(2)),
            (Some(status(9, invalid)), None, None),
            (Some(status(2, valid)), None, None),
            (Some(status(9, invalid)), older.clone(), Some(7)),
            (Some(status(2, invalid)), older.clone(), Some(2)),
            (Some(status(2, valid)), older, None),
        ] {
            let mut revision = raw_revision(4);
            revision.merged = stored;
            note_findings(&mut revision, status);
            let noted = revision
                .merged
                .map(|merged| (merged.jsonld, merged.findings));
            assert_eq!(noted, findings.map(|count| ("{}".to_string(), count)));
        }
    }

    fn read_call<T>(key_space: &'static str, key: Key) -> Next<T> {
        Next::Call(IoCall::Read(vec![(key_space, key)]))
    }

    fn document_call<T>() -> Next<T> {
        read_call(
            DOCUMENT_LIFECYCLE_KEYSPACE,
            document_lifecycle_key(document()),
        )
    }

    fn graph_call<T>() -> Next<T> {
        let graph_iri = MetadataRegistryRecord::graph_iri_for(document());
        read_call(GRAPH_LIFECYCLE_KEYSPACE, graph_lifecycle_key(&graph_iri))
    }

    fn raw_call<T>() -> Next<T> {
        read_call(RAW_REVISION_KEYSPACE, raw_revision_key(document()))
    }

    fn value(bytes: Option<Vec<u8>>) -> IoResult {
        IoResult::Values(vec![bytes.map(Value::from)])
    }

    fn bytes<T: serde::Serialize>(value: &T) -> Option<Vec<u8>> {
        Some(postcard::to_allocvec(value).unwrap())
    }

    fn revision(event: &MetadataEventRecord) -> MetadataRawRevision {
        MetadataRawRevision {
            jsonld: "{}".to_string(),
            winning_event_id: event.event_id,
            context_digest: [0; 32],
            dataset_digest: None,
            merged: None,
        }
    }

    fn reading(with_status: bool) -> RawViewOperation {
        let mut operation = RawViewOperation::new(document(), None, with_status);
        operation.first().unwrap();
        operation
    }

    #[test]
    fn merged_state_answers() {
        // A merged document answers with its stored revision, without the event log.
        let merged = RawRevisionState {
            base: None,
            last_event_id: event(10).event_id,
            revision: Some(revision(&event(10))),
            merged: true,
        };
        let mut operation = RawViewOperation::new(document(), None, false);
        assert_eq!(operation.first(), Ok(document_call()));
        assert_eq!(operation.next(value(None)), Ok(graph_call()));
        assert_eq!(operation.next(value(None)), Ok(raw_call()));
        assert_eq!(
            operation.next(value(bytes(&merged))),
            Ok(Next::Done((None, Some(revision(&event(10))))))
        );
    }

    #[test]
    fn replays_event_log() {
        let first = event(10);
        let status = MaterializationStatusRecord::pending(&first, 1);
        let mut operation = RawViewOperation::new(document(), None, true);
        assert_eq!(
            operation.first(),
            Ok(read_call(
                MATERIALIZATION_STATUS_KEYSPACE,
                materialization_status_key(document())
            ))
        );
        assert_eq!(operation.next(value(bytes(&status))), Ok(document_call()));
        assert_eq!(operation.next(value(None)), Ok(graph_call()));
        assert_eq!(operation.next(value(None)), Ok(raw_call()));
        assert_eq!(operation.next(value(None)), Ok(page_call(None)));
        let expected = resolve_raw_revision(std::slice::from_ref(&first)).unwrap();
        assert_eq!(
            operation.next(page(vec![row(&first)], None)),
            Ok(Next::Done((Some(status), expected)))
        );
    }

    // A private save arrived and has not closed the document yet, and the public change behind it
    // is not built. While the entry is public nobody gets the text of both. Once it is closed, its
    // readers have rights. A private save that a public one has replaced keeps nobody out.
    #[test]
    fn late_private_withheld() {
        let save = |name: &str| MetadataBatchSource::ReplaceRoCrate {
            jsonld: format!(
                r#"{{"@context": "https://w3id.org/ro/crate/1.2/context",
                    "@graph": [{{"@id": "./", "name": "{name}"}}]}}"#
            ),
        };
        let entry = MetadataBatchSource::UpsertDataEntity {
            jsonld: r#"{"@id": "./open.txt", "@type": "File"}"#.to_string(),
        };
        let late = [
            (true, save("Open")),
            (false, save("Private")),
            (true, entry.clone()),
        ];
        let replaced = [
            (false, save("Private")),
            (true, save("Open")),
            (true, entry),
        ];
        // Whether the entry is closed, and the name of the text that a reader gets.
        for (changes, closed, shown) in [
            (&late, false, None),
            (&late, true, Some("Private")),
            (&replaced, false, Some("Open")),
        ] {
            let mut events = [event(10), event(20), event(30)];
            for (event, (public, source)) in events.iter_mut().zip(changes.clone()) {
                event.record.public = public;
                event.payload = batch_payload(source);
            }
            let mut record = events[2].record.clone();
            record.public = !closed;
            let mut display = RawDisplayOperation::of_record(&record);
            display.first().unwrap();
            for _ in 0..4 {
                display.next(value(None)).unwrap();
            }
            for event in &events[..2] {
                let (key, value) = row(event);
                let more = display.next(page(vec![(key.clone(), value)], Some(key)));
                assert!(matches!(more, Ok(Next::Call(_))), "{more:?}");
            }
            let mut read = display.next(page(vec![row(&events[2])], None));
            if read.is_ok() {
                read = display.next(value(None));
            }
            match (read, shown) {
                (Ok(Next::Done(Some(view))), Some(name)) => {
                    assert!(view.revision.jsonld.contains(name), "{view:?}");
                }
                (Err(RawReadError::Metadata(MetadataError::LocalUnavailable(_))), None) => {}
                (read, shown) => panic!("{shown:?}: {read:?}"),
            }
        }
    }

    #[test]
    fn reads_in_transaction() {
        let txn_id = Ulid::from_bytes([6; 16]);
        let mut operation = RawViewOperation::new(document(), Some(txn_id), false);
        let read = StorageEffect::BatchRead {
            reads: vec![(
                DOCUMENT_LIFECYCLE_KEYSPACE,
                document_lifecycle_key(document()),
            )],
            txn_id: Some(txn_id),
        };
        assert_eq!(
            operation.first(),
            Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(read)))))
        );
        let error = Event::Storage(StorageEvent::Error {
            error: StorageError::Timeout,
        });
        assert_eq!(
            operation.next(IoResult::Event(Box::new(error))),
            Err(RawReadError::Storage(StorageError::Timeout))
        );
    }

    #[test]
    fn deleted_has_none() {
        let first = event(10);
        let tombstone = GraphLifecycleRecord::deleted(
            first.record.graph_iri.clone(),
            first.record.realm_id,
            first.record.group_id,
            first.record.document_id,
            2,
        );
        let removed = MetadataLifecycleRecord::Delete {
            event: MetadataDeleteRecord {
                event_id: Ulid::from_parts(1, 20),
                tombstone: tombstone.clone(),
                deleted_after_id: first.event_id,
            },
        };
        let mut by_document = reading(false);
        assert_eq!(
            by_document.next(value(bytes(&removed))),
            Ok(Next::Done((None, None)))
        );

        let mut by_graph = reading(false);
        by_graph.next(value(None)).unwrap();
        assert_eq!(
            by_graph.next(value(bytes(&tombstone))),
            Ok(Next::Done((None, None)))
        );
    }

    #[test]
    fn broken_rows_fail() {
        for answered in 0..4 {
            let mut operation = reading(true);
            for _ in 0..answered {
                operation.next(value(None)).unwrap();
            }
            assert!(
                matches!(
                    operation.next(value(Some(vec![0xff, 0xff]))),
                    Err(RawReadError::Conversion(_))
                ),
                "after {answered} answers"
            );
        }
    }

    #[test]
    fn wrong_result_fails() {
        assert!(matches!(
            reading(false).next(IoResult::Done),
            Err(RawReadError::UnexpectedEvent(_))
        ));
        assert_eq!(
            RawReadError::from(IoError::Conflict),
            RawReadError::Storage(StorageError::TransactionConflict)
        );
    }

    #[test]
    fn reads_stored_state() {
        let stored = RawRevisionState {
            base: None,
            last_event_id: event(10).event_id,
            revision: None,
            merged: true,
        };
        let mut operation = RawStateOperation::new(document());
        assert_eq!(operation.first(), Ok(raw_call()));
        assert_eq!(
            operation.next(value(bytes(&stored))),
            Ok(Next::Done(Some(stored)))
        );
        let mut merged = RawStateOperation::merged(document());
        merged.first().unwrap();
        assert_eq!(merged.next(value(None)), Ok(Next::Done(None)));
    }

    // Until a batch merges no state is stored, and the create event tells it.
    #[test]
    fn create_tells_state() {
        let create = event(10);
        let reading = || {
            let mut state = RawStateOperation::new(document());
            state.first().unwrap();
            let read = read_call(EVENT_LOG_KEYSPACE, create_event_key(document()));
            assert_eq!(state.next(value(None)), Ok(read));
            state
        };
        let expected = created_raw_state(&create).unwrap();
        assert!(!expected.merged);
        assert_eq!(
            reading().next(value(bytes(&create))),
            Ok(Next::Done(Some(expected)))
        );
        assert_eq!(reading().next(value(None)), Ok(Next::Done(None)));
        let mut broken = create;
        let jsonld = "{\"@graph\": 7}".to_string();
        broken.payload = aruna_core::metadata::MetadataEventPayload::RoCrate { jsonld };
        assert_eq!(reading().next(value(bytes(&broken))), Ok(Next::Done(None)));
    }

    #[test]
    fn state_read_fails() {
        let mut broken = RawStateOperation::new(document());
        broken.first().unwrap();
        assert!(matches!(
            broken.next(value(Some(vec![0xff, 0xff]))),
            Err(RawReadError::Conversion(_))
        ));
        let mut wrong = RawStateOperation::new(document());
        wrong.first().unwrap();
        assert!(wrong.next(IoResult::Woke).is_err());
    }
}
