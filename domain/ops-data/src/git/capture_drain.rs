//! Snapshots the graph each queued capture mark holds, per document in capture sequence order,
//! and deletes the mark only after the snapshot; a node without a Git store only deletes them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::StorageReadError;
use aruna_core::git::{CaptureMark, GitNode};
use aruna_core::keyspaces::MATERIALIZATION_CAPTURE_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use tracing::warn;
use ulid::Ulid;

use super::GitError;
use super::calls::{configured_call, has_store};
use super::snapshot::capture;
use crate::metadata::record_reads::DocumentRecordOperation;

/// When the drain runs again after a snapshot that failed; its mark stays for that run.
pub const CAPTURE_RETRY_AFTER: Duration = Duration::from_secs(30);
/// Capture marks loaded per scan page to avoid one scan per mark while preserving every revision.
const CAPTURE_PAGE_LIMIT: usize = 64;

/// One drain run over the queued capture marks in sequence order, prefetching pages of marks and
/// snapshotting each distinct revision in order before deleting its mark; a failed snapshot stops
/// its document. Answers when to run again after a failed snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct CaptureDrainOperation {
    node: GitNode,
    /// The last key the drain read; the next page starts after it.
    after: Option<Key>,
    /// Rows loaded by the current page waiting to be snapshotted one by one.
    pending: VecDeque<(Key, Value)>,
    /// The document of the last mark and its record, `None` once it was deleted.
    known: Option<(Ulid, Option<MetadataRegistryRecord>)>,
    /// The single mark key and payload currently being snapshotted.
    current: Option<(Key, CaptureMark)>,
    failed: bool,
    /// Whether this node has a Git store, asked once per run.
    storing: Option<bool>,
    step: CaptureStep,
}

#[derive(Clone, Debug, PartialEq)]
enum CaptureStep {
    Page,
    /// Whether this node has a Git store, asked with the first page.
    Store,
    Record,
    Capture,
    Delete,
}

type Turn = Result<Next<Option<Duration>>, IoError>;

impl Operation for CaptureDrainOperation {
    type Output = Option<Duration>;
    type Error = IoError;

    /// A mark has its own sequence and is written once; a failed snapshot keeps it.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn {
        self.page()
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.step, CaptureStep::Page) {
            CaptureStep::Page => self.take(result),
            CaptureStep::Store => {
                let answered = has_store(result);
                self.storing = Some(answered.map_err(|_| IoError::Unfinished)?);
                self.take_next()
            }
            CaptureStep::Record => {
                match result.child::<Option<MetadataRegistryRecord>, StorageReadError>()? {
                    Ok(record) => {
                        let document_id = (self.current.as_ref())
                            .and_then(|(key, _)| mark_document(key))
                            .ok_or(IoError::Unfinished)?;
                        self.known = Some((document_id, record));
                        self.snapshot()
                    }
                    Err(error) => self.kept(format!("{error:?}")),
                }
            }
            CaptureStep::Capture => match result.child::<(), GitError>()? {
                Ok(()) => {
                    let (key, _) = self.current.take().ok_or(IoError::Unfinished)?;
                    self.delete(key)
                }
                Err(error) => self.kept(error),
            },
            CaptureStep::Delete => {
                result.done()?;
                self.page()
            }
        }
    }
}

impl CaptureDrainOperation {
    pub fn new(node: GitNode) -> Self {
        Self {
            node,
            after: None,
            pending: VecDeque::new(),
            known: None,
            current: None,
            failed: false,
            storing: None,
            step: CaptureStep::Page,
        }
    }

    fn page(&mut self) -> Turn {
        if !self.pending.is_empty() {
            return self.take_next();
        }
        self.step = CaptureStep::Page;
        Ok(Next::Call(IoCall::Page {
            space: MATERIALIZATION_CAPTURE_KEYSPACE,
            prefix: ByteView::from(Vec::new()),
            after: self.after.clone(),
            limit: CAPTURE_PAGE_LIMIT,
        }))
    }

    fn take(&mut self, result: IoResult) -> Turn {
        let (rows, _) = result.page()?;
        if rows.is_empty() {
            return Ok(Next::Done(self.failed.then_some(CAPTURE_RETRY_AFTER)));
        }
        self.pending = rows.into();
        if self.storing.is_none()
            && let Some(document_id) = self.pending.iter().find_map(|(key, _)| mark_document(key))
        {
            self.step = CaptureStep::Store;
            return Ok(Next::Call(configured_call(document_id)));
        }
        self.take_next()
    }

    fn take_next(&mut self) -> Turn {
        if self.storing == Some(false) {
            return self.drop_page();
        }
        while let Some((key, value)) = self.pending.pop_front() {
            self.after = Some(key.clone());
            if is_hold(&key) {
                continue;
            }
            let Some(document_id) = mark_document(&key) else {
                return self.delete(key);
            };
            let mark = match CaptureMark::from_bytes(&value) {
                Ok(mark) => mark,
                Err(error) => {
                    warn!(%document_id, %error, "Deleting an unreadable Git capture mark");
                    return self.delete(key);
                }
            };
            self.current = Some((key, mark));
            let known = (self.known.as_ref()).is_some_and(|(known, _)| *known == document_id);
            if known {
                return self.snapshot();
            }
            self.known = None;
            self.step = CaptureStep::Record;
            let read = DocumentRecordOperation::new(document_id);
            return Ok(Next::Call(IoCall::child(read)));
        }
        self.page()
    }

    /// Deletes all marks of the page at once, since no snapshot can be taken here; holds stay.
    fn drop_page(&mut self) -> Turn {
        let rows = std::mem::take(&mut self.pending);
        self.after = rows
            .back()
            .map(|(key, _)| key.clone())
            .or(self.after.take());
        let marks: Vec<_> = (rows.into_iter())
            .filter(|(key, _)| !is_hold(key))
            .map(|(key, _)| (MATERIALIZATION_CAPTURE_KEYSPACE, key))
            .collect();
        if marks.is_empty() {
            return self.page();
        }
        self.step = CaptureStep::Delete;
        Ok(Next::Call(IoCall::Delete(marks)))
    }

    /// Snapshots the current mark's graph; a deleted document has no snapshot to take.
    fn snapshot(&mut self) -> Turn {
        let (key, mark) = self.current.as_ref().ok_or(IoError::Unfinished)?;
        let Some((_, Some(record))) = &self.known else {
            let key = key.clone();
            return self.delete(key);
        };
        let graph = Some((mark.event_id, mark.jsonld.clone()));
        let snapshot = capture(&self.node, record, graph);
        self.step = CaptureStep::Capture;
        Ok(Next::Call(IoCall::child(snapshot)))
    }

    /// A failed step keeps its mark and leaves the rest of its document until the next run.
    fn kept(&mut self, error: impl std::fmt::Display) -> Turn {
        let (key, _) = self.current.take().ok_or(IoError::Unfinished)?;
        let document_id = mark_document(&key).unwrap_or_else(Ulid::nil);
        warn!(%document_id, %error, "The Git snapshot of a materialized document waits");
        self.failed = true;
        self.known = None;
        self.pending.clear();
        self.after = Some(past_document(document_id));
        self.page()
    }

    fn delete(&mut self, key: Key) -> Turn {
        self.current = None;
        self.step = CaptureStep::Delete;
        let row = (MATERIALIZATION_CAPTURE_KEYSPACE, key);
        Ok(Next::Call(IoCall::Delete(vec![row])))
    }
}

/// Asks whether this node has a Git store that takes snapshots.
pub(crate) fn ask_store(document_id: Ulid) -> IoCall {
    configured_call(document_id)
}

/// The answer to [`ask_store`]. Without one the graphs are marked, and the drain finds out.
pub(crate) fn takes_captures(result: IoResult) -> bool {
    has_store(result).unwrap_or(true)
}

/// The document of a queued capture mark, keyed by the document and its sequence.
fn mark_document(key: &[u8]) -> Option<Ulid> {
    let document = <[u8; 16]>::try_from(key.get(..16)?).ok()?;
    (key.len() == 24).then(|| Ulid::from_bytes(document))
}

/// Whether a row is a job's hold, keyed by its document and event, which waits for its finish.
fn is_hold(key: &[u8]) -> bool {
    key.len() == 32
}

/// A key after every row of `document`, so the drain leaves the rest of it for the next run.
fn past_document(document: Ulid) -> Key {
    let mut key = document.to_bytes().to_vec();
    key.extend_from_slice(&[0xff; 16]);
    ByteView::from(key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::events::Event;
    use aruna_core::git::GitAnswer;
    use aruna_core::storage_entries::{capture_key, document_job_key};
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_core::types::Value;

    const DOCUMENT: Ulid = Ulid::from_parts(1, 1);
    const EVENT: Ulid = Ulid::from_parts(2, 2);

    fn queued(sequence: u64, jsonld: &str) -> (Key, Value) {
        let mark = CaptureMark {
            event_id: EVENT,
            jsonld: jsonld.to_string(),
        };
        let value = Value::from(mark.to_bytes().unwrap());
        (capture_key(DOCUMENT, sequence), value)
    }

    fn page(rows: Vec<(Key, Value)>) -> IoResult {
        IoResult::Page { rows, next: None }
    }

    fn record() -> MetadataRegistryRecord {
        let realm_id = RealmId::from_bytes([1; 32]);
        let group_id = Ulid::from_parts(3, 3);
        MetadataRegistryRecord {
            realm_id,
            group_id,
            document_id: DOCUMENT,
            document_path: "datasets/a".to_string(),
            graph_iri: MetadataRegistryRecord::graph_iri_for(DOCUMENT),
            public: false,
            permission_path: MetadataRegistryRecord::permission_path_for(
                &realm_id,
                group_id,
                "datasets/a",
                DOCUMENT,
            ),
            placement: PlacementRef::NIL,
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms: 1,
            establishing_event_id: EVENT,
            last_event_id: EVENT,
        }
    }

    fn child<T, E>(outcome: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(outcome))
    }

    fn found() -> IoResult {
        child(Ok::<_, StorageReadError>(Some(record())))
    }

    fn snapshot_of(jsonld: &str) -> Turn {
        let graph = Some((EVENT, jsonld.to_string()));
        let snapshot = capture(&GitNode::default(), &record(), graph);
        Ok(Next::Call(IoCall::child(snapshot)))
    }

    fn deleted(sequence: u64) -> Turn {
        let row = (
            MATERIALIZATION_CAPTURE_KEYSPACE,
            capture_key(DOCUMENT, sequence),
        );
        Ok(Next::Call(IoCall::Delete(vec![row])))
    }

    fn paged(after: Option<Key>) -> Turn {
        Ok(Next::Call(IoCall::Page {
            space: MATERIALIZATION_CAPTURE_KEYSPACE,
            prefix: ByteView::from(Vec::new()),
            after,
            limit: CAPTURE_PAGE_LIMIT,
        }))
    }

    fn one(row: (Key, Value)) -> IoResult {
        page(vec![row])
    }

    fn done() -> IoResult {
        child(Ok::<(), GitError>(()))
    }

    fn git_answer(answer: GitAnswer) -> IoResult {
        IoResult::Event(Box::new(Event::Git(Box::new(answer))))
    }

    /// A drain that was told whether its node has a Git store, up to its first page.
    fn paging(storing: bool) -> CaptureDrainOperation {
        let mut drain = CaptureDrainOperation::new(GitNode::default());
        assert_eq!(drain.first(), paged(None));
        drain.storing = Some(storing);
        drain
    }

    // The first page asks whether this node has a Git store at all, and only then goes on.
    #[test]
    fn store_asked_once() {
        let mut drain = CaptureDrainOperation::new(GitNode::default());
        drain.first().unwrap();
        let asked = drain.next(one(queued(0, "first")));
        assert_eq!(asked, Ok(Next::Call(configured_call(DOCUMENT))));
        let record_read = IoCall::child(DocumentRecordOperation::new(DOCUMENT));
        let configured = git_answer(GitAnswer::Configured(false));
        assert_eq!(drain.next(configured), Ok(Next::Call(record_read)));
        assert_eq!(drain.storing, Some(true));
    }

    // Without a Git store the marks of a page go in one delete, and the holds of running jobs
    // stay.
    #[test]
    fn storeless_page_dropped() {
        let mut drain = CaptureDrainOperation::new(GitNode::default());
        drain.first().unwrap();
        let hold = (document_job_key(DOCUMENT, EVENT), Value::from(Vec::new()));
        let last = capture_key(DOCUMENT, 2);
        let rows = vec![queued(1, "first"), hold, queued(2, "second")];
        drain.next(page(rows)).unwrap();
        let none = git_answer(GitAnswer::Failed("no store".to_string()));
        let marks = [1, 2].map(|sequence| {
            let key = capture_key(DOCUMENT, sequence);
            (MATERIALIZATION_CAPTURE_KEYSPACE, key)
        });
        assert_eq!(
            drain.next(none),
            Ok(Next::Call(IoCall::Delete(marks.to_vec())))
        );
        assert_eq!(drain.next(IoResult::Done), paged(Some(last)));
        assert_eq!(drain.next(page(Vec::new())), Ok(Next::Done(None)));
    }

    /// Runs a drain up to the snapshot of one queued mark. The drain asks for no status: a newer
    /// event's failure never decides about this mark.
    fn snapshotting() -> CaptureDrainOperation {
        let mut drain = paging(true);
        let record_read = IoCall::child(DocumentRecordOperation::new(DOCUMENT));
        let next = drain.next(one(queued(0, "first")));
        assert_eq!(next, Ok(Next::Call(record_read)));
        assert_eq!(drain.next(found()), snapshot_of("first"));
        drain
    }

    // A queued mark gets the snapshot of the graph it holds, and goes only after it.
    #[test]
    fn snapshot_then_delete() {
        let mut drain = snapshotting();
        assert_eq!(drain.next(done()), deleted(0));
        let after = Some(capture_key(DOCUMENT, 0));
        assert_eq!(drain.next(IoResult::Done), paged(after));
        assert_eq!(drain.next(page(Vec::new())), Ok(Next::Done(None)));
    }

    // The drain reuses the document's record across consecutive marks.
    #[test]
    fn streams_one_mark() {
        let mut drain = snapshotting();
        assert_eq!(drain.next(done()), deleted(0));
        drain.next(IoResult::Done).unwrap();
        assert_eq!(drain.next(one(queued(1, "second"))), snapshot_of("second"));
    }

    // A failed snapshot keeps its mark, so the next run, as after a crash, takes it.
    #[test]
    fn failed_snapshot_kept() {
        let mut drain = snapshotting();
        let failed = child(Err::<(), _>(GitError::Unavailable));
        drain.next(failed).unwrap();
        let ended = drain.next(page(Vec::new()));
        assert_eq!(ended, Ok(Next::Done(Some(CAPTURE_RETRY_AFTER))));
        let mut rerun = snapshotting();
        assert_eq!(rerun.next(done()), deleted(0));
    }

    // A job's hold waits for its finish without a snapshot, and stops no queued mark.
    #[test]
    fn hold_passed_over() {
        let mut drain = paging(true);
        let hold = (document_job_key(DOCUMENT, EVENT), Value::from(Vec::new()));
        let after = Some(hold.0.clone());
        assert_eq!(drain.next(one(hold)), paged(after));
        drain.next(one(queued(0, "first"))).unwrap();
        assert_eq!(drain.next(found()), snapshot_of("first"));
    }

    // Graphs of one winning event go in their capture sequence, the order their finishes ran.
    #[test]
    fn sequence_orders_marks() {
        let mut drain = paging(true);
        drain.next(one(queued(1, "first"))).unwrap();
        assert_eq!(drain.next(found()), snapshot_of("first"));
        assert_eq!(drain.next(done()), deleted(1));
        drain.next(IoResult::Done).unwrap();
        assert_eq!(drain.next(one(queued(2, "second"))), snapshot_of("second"));
        assert_eq!(drain.next(done()), deleted(2));
        drain.next(IoResult::Done).unwrap();
        assert_eq!(drain.next(page(Vec::new())), Ok(Next::Done(None)));
    }

    // A failed snapshot stops its document: the drain reads on past all of its marks, so the
    // next run retries it before any later graph of that document.
    #[test]
    fn failed_snapshot_stops() {
        let mut drain = snapshotting();
        let failed = child(Err::<(), _>(GitError::Unavailable));
        assert_eq!(drain.next(failed), paged(Some(past_document(DOCUMENT))));
    }

    // A mark that does not decode goes without a snapshot.
    #[test]
    fn unreadable_mark_deleted() {
        let mut drain = paging(true);
        let row = (capture_key(DOCUMENT, 0), Value::from(vec![0xff]));
        assert_eq!(drain.next(one(row)), deleted(0));
    }

    // A prefetched page snapshots each distinct revision in order and deletes only after each
    // snapshot succeeds; a middle failure keeps the failed mark and every later mark of that doc.
    #[test]
    fn preserves_every_revision() {
        let mut drain = paging(true);
        let rows = vec![queued(1, "first"), queued(2, "second"), queued(3, "third")];
        let record_read = IoCall::child(DocumentRecordOperation::new(DOCUMENT));
        assert_eq!(drain.next(page(rows.clone())), Ok(Next::Call(record_read)));
        assert_eq!(drain.next(found()), snapshot_of("first"));
        assert_eq!(drain.next(done()), deleted(1));
        assert_eq!(drain.next(IoResult::Done), snapshot_of("second"));
        assert_eq!(drain.next(done()), deleted(2));
        assert_eq!(drain.next(IoResult::Done), snapshot_of("third"));
        assert_eq!(drain.next(done()), deleted(3));
        assert_eq!(
            drain.next(IoResult::Done),
            paged(Some(capture_key(DOCUMENT, 3)))
        );

        // If revision 2 fails, revision 1 was deleted individually while 2 and 3 remain queued.
        let mut partial = paging(true);
        partial.next(page(rows)).unwrap();
        assert_eq!(partial.next(found()), snapshot_of("first"));
        assert_eq!(partial.next(done()), deleted(1));
        assert_eq!(partial.next(IoResult::Done), snapshot_of("second"));
        let failed = child(Err::<(), _>(GitError::Unavailable));
        assert_eq!(partial.next(failed), paged(Some(past_document(DOCUMENT))));
    }
}
