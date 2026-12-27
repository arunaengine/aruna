//! Queues link push checks after dataset changes and starts one push job per changed revision.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::StorageError;
use aruna_core::events::Event;
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, LINK_CHANGE_KEYSPACE, LINK_QUEUE_KEYSPACE, REPOSITORY_LINK_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::holds_placement;
use aruna_core::repository::link::{
    LinkFailure, LinkQueueEntry, LinkReview, LinkStatus, PushOutcome, REVIEW_POLL_MS, RemoteState,
    RepositoryLink, link_change_document, link_prefix, schedule_drain,
};
use aruna_core::repository::remote::NodeScope;
use aruna_core::rows::{PrefixPages, SettleRowsOperation};
use aruna_core::storage_entries::{hidden_record_row, metadata_document_key};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::ExportRoCrateSpec;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::task::TaskEvent;
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use tracing::warn;
use ulid::Ulid;

use super::TransferError;
use super::invenio::remote::ReviewStateOperation;
use super::link_store::{
    ApplyChangeOperation, DocumentLinksOperation, EnsureLineageOperation, link_row, parse_link,
    time_of,
};
use super::links::{
    ACTIVE_RETRY_MS, ChangeLinkOperation, LinkChange, LinkError, SettleCheckOperation, id_key,
    queue_row,
};
use super::pull::CheckDueOperation;
use super::push::{creator_auth, parse_checkpoint, read_checkpoint};
use super::submit::{LinkJob, LinkJobOperation};
use crate::jobs::store::job_rows::ReadJobOperation;
use aruna_core::job_request::{SubmitJobError, SubmitJobResult};
use aruna_ops_data::metadata::create_document::resolve_metadata_id;
use aruna_ops_data::metadata::raw_events::RawReadError;
use aruna_ops_data::metadata::repository::{parse_registry_read, read_document_registry};
use aruna_ops_data::metadata::revision_read::{RawViewOperation, RawViewOutput};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::queue_backoff::{due_after, min_due_at};

const QUEUE_PAGE: usize = 256;
/// When a failed link drain runs again.
pub const LINK_RETRY_AFTER: Duration = Duration::from_secs(30);
const ERROR_RETRY_MS: u64 = 60_000;

type Turn<T> = Result<Next<T>, LinkError>;

/// The revision event a push exports, with the dataset digest when one is known.
pub type Revision = (Ulid, Option<[u8; 32]>);

/// Queues the push checks of the documents metadata marked as changed, then deletes the marks.
/// Changes whose checks cannot be queued stay for the next run.
#[derive(Debug, PartialEq)]
pub struct QueueChangesOperation {
    pages: PrefixPages,
    step: ChangeStep,
}

#[derive(Debug, PartialEq)]
enum ChangeStep {
    Page,
    Queued(Vec<Key>),
    Written(Vec<Key>),
    Cleared,
}

impl Operation for QueueChangesOperation {
    type Output = ();
    type Error = LinkError;

    /// A queued check reads its link again, and a later change of a document has its own mark.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn<()> {
        Ok(Next::Call(self.pages.call()))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        match std::mem::replace(&mut self.step, ChangeStep::Page) {
            ChangeStep::Page => {
                let rows = self.pages.take(result)?;
                let keys: Vec<Key> = rows.into_iter().map(|(key, _)| key).collect();
                if keys.is_empty() {
                    return Ok(Next::Done(()));
                }
                let documents: BTreeSet<Ulid> = keys
                    .iter()
                    .filter_map(|key| link_change_document(key))
                    .collect();
                self.step = ChangeStep::Queued(keys);
                child(IoCall::child(QueueRowsOperation::new(documents)))
            }
            ChangeStep::Queued(keys) => {
                let rows = result.child::<Vec<(&'static str, Key, Value)>, LinkError>()??;
                if rows.is_empty() {
                    return self.clear(keys);
                }
                self.step = ChangeStep::Written(keys);
                Ok(Next::Call(IoCall::Write(rows)))
            }
            ChangeStep::Written(keys) => {
                result.done()?;
                self.clear(keys)
            }
            ChangeStep::Cleared => {
                result.done()?;
                if self.pages.done() {
                    return Ok(Next::Done(()));
                }
                Ok(Next::Call(self.pages.call()))
            }
        }
    }
}

impl QueueChangesOperation {
    pub fn new() -> Self {
        Self {
            pages: change_pages(),
            step: ChangeStep::Page,
        }
    }

    fn clear(&mut self, keys: Vec<Key>) -> Turn<()> {
        self.step = ChangeStep::Cleared;
        let rows = keys.into_iter().map(|key| (LINK_CHANGE_KEYSPACE, key));
        Ok(Next::Call(IoCall::Delete(rows.collect())))
    }
}

impl Default for QueueChangesOperation {
    fn default() -> Self {
        Self::new()
    }
}

/// Queues the checks of changed documents, runs every due check and returns the wait until the
/// next one. Changes it could not queue end the run with their error after the due checks, so
/// the shell runs it again instead of leaving the change rows unseen.
#[derive(Debug, PartialEq)]
pub struct DrainLinksOperation {
    scope: NodeScope,
    pages: PrefixPages,
    rows: VecDeque<(Key, Value)>,
    unqueued: Option<LinkError>,
    next_due: Option<u64>,
    started_ms: Option<u64>,
    now_ms: u64,
    step: DrainStep,
}

#[derive(Debug, PartialEq)]
enum DrainStep {
    Changes,
    Page,
    Removed,
    Check(Ulid, Value),
    Settle(u64),
}

impl Operation for DrainLinksOperation {
    type Output = Option<Duration>;
    type Error = LinkError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        self.started_ms.get_or_insert(now_ms);
    }

    fn first(&mut self) -> Turn<Option<Duration>> {
        child(IoCall::child(QueueChangesOperation::new()))
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<Duration>> {
        match std::mem::replace(&mut self.step, DrainStep::Page) {
            DrainStep::Changes => {
                if let Err(error) = result.child::<(), LinkError>()? {
                    warn!(%error, "Failed to queue the link checks of changed documents");
                    self.unqueued = Some(error);
                }
                self.queue_page()
            }
            DrainStep::Page => {
                self.rows = self.pages.take(result)?.into();
                self.advance()
            }
            DrainStep::Removed => {
                result.child::<(), IoError>()??;
                self.advance()
            }
            DrainStep::Check(link_id, queued) => {
                let checked = result.child::<Option<u64>, LinkError>()?;
                let retry_at = checked.unwrap_or_else(|error| {
                    warn!(%link_id, %error, "Repository link push check failed");
                    Some(self.started().saturating_add(ERROR_RETRY_MS))
                });
                match retry_at {
                    Some(retry_at) => {
                        self.step = DrainStep::Settle(retry_at);
                        child(settle_call(link_id, &queued, Some(retry_at)))
                    }
                    None => self.advance(),
                }
            }
            DrainStep::Settle(retry_at) => {
                settled(result)?;
                self.next_due = min_due_at(self.next_due, retry_at);
                self.advance()
            }
        }
    }
}

impl DrainLinksOperation {
    pub fn new(scope: NodeScope) -> Self {
        Self {
            scope,
            pages: queue_pages(),
            rows: VecDeque::new(),
            unqueued: None,
            next_due: None,
            started_ms: None,
            now_ms: 0,
            step: DrainStep::Changes,
        }
    }

    fn queue_page(&mut self) -> Turn<Option<Duration>> {
        self.step = DrainStep::Page;
        Ok(Next::Call(self.pages.call()))
    }

    fn started(&self) -> u64 {
        self.started_ms.unwrap_or(self.now_ms)
    }

    fn advance(&mut self) -> Turn<Option<Duration>> {
        let now = self.started();
        while let Some((key, value)) = self.rows.pop_front() {
            let parsed = <[u8; 16]>::try_from(key.as_ref())
                .ok()
                .zip(postcard::from_bytes::<LinkQueueEntry>(&value).ok());
            let Some((link_id, entry)) = parsed else {
                warn!(key = ?key.to_vec(), "Deleting malformed link queue entry");
                self.step = DrainStep::Removed;
                let remove = SettleRowsOperation::delete(LINK_QUEUE_KEYSPACE, key, value);
                return Ok(Next::Call(remove.into_call()));
            };
            if entry.due_at_ms > now {
                self.next_due = min_due_at(self.next_due, entry.due_at_ms);
                continue;
            }
            let link_id = Ulid::from_bytes(link_id);
            let check = CheckLinkOperation::new(self.scope.clone(), link_id, entry, value.clone());
            self.step = DrainStep::Check(link_id, value);
            return child(IoCall::child(check));
        }
        if self.pages.done() {
            if let Some(error) = self.unqueued.take() {
                return Err(error);
            }
            let wait = self.next_due.map(|due| due_after(self.now_ms, due));
            return Ok(Next::Done(wait));
        }
        self.queue_page()
    }
}

/// One link queue timer run: drains the due links and answers when the queue runs again, after
/// [`LINK_RETRY_AFTER`] when the drain failed.
#[derive(Clone, Debug, PartialEq)]
pub struct LinkRunOperation {
    scope: NodeScope,
}

impl Operation for LinkRunOperation {
    type Output = Option<Duration>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Option<Duration>>, IoError> {
        let drain = DrainLinksOperation::new(self.scope.clone());
        Ok(Next::Call(IoCall::child(drain)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<Duration>>, IoError> {
        match result.child::<Option<Duration>, LinkError>()? {
            Ok(after) => Ok(Next::Done(after)),
            Err(error) => {
                warn!(%error, "Failed to drain repository link queue");
                Ok(Next::Done(Some(LINK_RETRY_AFTER)))
            }
        }
    }
}

impl LinkRunOperation {
    pub fn new(scope: NodeScope) -> Self {
        Self { scope }
    }
}

/// Asks the repository about a pending review and stores a decided one; answers the link as
/// stored afterwards. A refused request fails the link.
#[derive(Debug, PartialEq)]
pub struct RefreshReviewOperation {
    scope: NodeScope,
    link: RepositoryLink,
    step: ReviewStep,
}

#[derive(Debug, PartialEq)]
enum ReviewStep {
    Remote,
    Change,
}

impl Operation for RefreshReviewOperation {
    type Output = RepositoryLink;
    type Error = LinkError;

    fn first(&mut self) -> Turn<RepositoryLink> {
        // A running push writes the state itself, so an answer read now could not be stored.
        if self.link.remote.review != LinkReview::Pending || self.link.active_job.is_some() {
            return Ok(Next::Done(self.link.clone()));
        }
        child(IoCall::child(ReviewStateOperation::new(
            self.scope.clone(),
            self.link.clone(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Turn<RepositoryLink> {
        match self.step {
            ReviewStep::Remote => {
                let change = match result.child::<Option<RemoteState>, TransferError>()? {
                    Ok(Some(state)) => LinkChange::Accept(Box::new(state)),
                    Ok(None) => return Ok(Next::Done(self.link.clone())),
                    Err(TransferError::Refused(reason)) => LinkChange::Fail(reason),
                    Err(error) => return Err(LinkError::Unexpected(error.to_string())),
                };
                self.step = ReviewStep::Change;
                child(IoCall::child(ApplyChangeOperation::new(
                    self.scope.clone(),
                    self.link.clone(),
                    change,
                )))
            }
            ReviewStep::Change => {
                let stored = result
                    .child::<Option<RepositoryLink>, LinkError>()??
                    .ok_or(LinkError::NotFound)?;
                Ok(Next::Done(stored))
            }
        }
    }
}

impl RefreshReviewOperation {
    pub fn new(scope: NodeScope, link: RepositoryLink) -> Self {
        Self {
            scope,
            link,
            step: ReviewStep::Remote,
        }
    }
}

/// Submits the push job as the link's creator and records it as the running push.
#[derive(Debug, PartialEq)]
pub struct StartPushOperation {
    scope: NodeScope,
    link: RepositoryLink,
    event_id: Ulid,
    publish: bool,
    step: PushStep,
}

#[derive(Debug, PartialEq)]
enum PushStep {
    Holder,
    Lineage,
    Submit,
    Begin(JobId),
}

impl Operation for StartPushOperation {
    type Output = JobId;
    type Error = LinkError;

    fn first(&mut self) -> Turn<JobId> {
        child(IoCall::child(EnsureHolderOperation::new(
            self.scope.clone(),
            self.link.clone(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Turn<JobId> {
        match self.step {
            PushStep::Holder => {
                result.child::<(), LinkError>()??;
                // A failed link runs again only if no enabled link follows its lineage the
                // other way.
                if matches!(self.link.status, LinkStatus::Failed { .. }) {
                    self.step = PushStep::Lineage;
                    return child(IoCall::child(EnsureLineageOperation::new(
                        self.link.clone(),
                    )));
                }
                self.submit()
            }
            PushStep::Lineage => {
                result.child::<(), LinkError>()??;
                self.submit()
            }
            PushStep::Submit => {
                let submitted = result
                    .child::<SubmitJobResult, SubmitJobError>()?
                    .map_err(submit_failure)?;
                self.step = PushStep::Begin(submitted.job_id);
                child(IoCall::child(ApplyChangeOperation::new(
                    self.scope.clone(),
                    self.link.clone(),
                    LinkChange::Begin(submitted.job_id),
                )))
            }
            PushStep::Begin(job_id) => {
                result.child::<Option<RepositoryLink>, LinkError>()??;
                Ok(Next::Done(job_id))
            }
        }
    }
}

impl StartPushOperation {
    pub fn new(scope: NodeScope, link: RepositoryLink, event_id: Ulid, publish: bool) -> Self {
        Self {
            scope,
            link,
            event_id,
            publish,
            step: PushStep::Holder,
        }
    }

    fn submit(&mut self) -> Turn<JobId> {
        let spec = ExportRoCrateSpec {
            selection: None,
            destination: Some(self.link.destination(self.publish)),
            auth_context: creator_auth(&self.scope, &self.link),
            document_id: self.link.document_id,
            limits: self.link.limits.clone(),
        };
        self.step = PushStep::Submit;
        child(IoCall::child(LinkJobOperation::new(
            self.scope.clone(),
            self.link.owner_node,
            LinkJob::Export(spec),
            self.link.push_key(self.event_id, self.publish),
        )))
    }
}

/// A job start refused by the creator's job limit stays apart from other failures.
pub(super) fn submit_failure(error: SubmitJobError) -> LinkError {
    match error {
        SubmitJobError::ActiveJobLimit { limit } => LinkError::JobLimit(limit),
        error => LinkError::Submit(error.to_string()),
    }
}

/// Whether the link's owner still holds the dataset; an unknown placement counts as held.
#[derive(Debug, PartialEq)]
pub struct OwnerHoldsOperation {
    scope: NodeScope,
    realm_id: aruna_core::structs::identity::realm::RealmId,
    document_id: Ulid,
    owner_node: aruna_core::id::NodeId,
}

impl Operation for OwnerHoldsOperation {
    type Output = bool;
    type Error = LinkError;

    fn first(&mut self) -> Turn<bool> {
        child(IoCall::child(GetConfigOperation::new(self.realm_id)))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        let config = match result.child::<RealmConfigDocument, GetConfigError>()? {
            Ok(config) => config,
            Err(error) => {
                warn!(%error, "realm config unavailable; querying the local replica only");
                return Ok(Next::Done(true));
            }
        };
        let holds = resolve_metadata_id(&config, self.realm_id, None, self.document_id)
            .map_or(true, |placement| {
                holds_placement(&config, &placement, self.owner_node)
            });
        Ok(Next::Done(holds))
    }
}

impl OwnerHoldsOperation {
    pub fn new(scope: NodeScope, link: &RepositoryLink) -> Self {
        Self {
            realm_id: scope.realm_or(link.created_by.realm_id),
            scope,
            document_id: link.document_id,
            owner_node: link.owner_node,
        }
    }
}

/// The revision a push exports: the raw revision, else a scaffold's rendered graph at its last
/// event, the same crate the export job and the dataset view use.
#[derive(Debug, PartialEq)]
pub struct PushRevisionOperation {
    document_id: Ulid,
    step: RevisionStep,
}

#[derive(Debug, PartialEq)]
enum RevisionStep {
    Raw,
    Registry,
}

impl Operation for PushRevisionOperation {
    type Output = Option<Revision>;
    type Error = LinkError;

    fn first(&mut self) -> Turn<Option<Revision>> {
        child(IoCall::child(RawViewOperation::new(
            self.document_id,
            None,
            false,
        )))
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<Revision>> {
        match self.step {
            RevisionStep::Raw => {
                let (_, raw) = result
                    .child::<RawViewOutput, RawReadError>()?
                    .map_err(|error| LinkError::Unexpected(error.to_string()))?;
                if let Some(revision) = raw {
                    return Ok(Next::Done(Some((
                        revision.winning_event_id,
                        revision.dataset_digest,
                    ))));
                }
                self.step = RevisionStep::Registry;
                Ok(Next::Call(registry_read(self.document_id)))
            }
            RevisionStep::Registry => {
                let record = registry_row(result)?;
                Ok(Next::Done(
                    record.map(|record| (record.last_event_id, None)),
                ))
            }
        }
    }
}

impl PushRevisionOperation {
    pub fn new(document_id: Ulid) -> Self {
        Self {
            document_id,
            step: RevisionStep::Raw,
        }
    }
}

/// The event of a current revision, for push keys and change checks.
pub fn revision_event(revision: Option<Revision>) -> Result<Ulid, LinkError> {
    revision
        .map(|(event_id, _)| event_id)
        .ok_or(LinkError::NoRevision)
}

/// Arms the drain for the earliest queued check, or now while changed documents wait for their
/// checks; the queue and the change rows are the durable state.
#[derive(Debug, PartialEq)]
pub struct LinkTimerOperation {
    pages: PrefixPages,
    next_due: Option<u64>,
    now_ms: u64,
    step: TimerStep,
}

#[derive(Debug, PartialEq)]
enum TimerStep {
    Page,
    Changes,
    Arm,
}

impl Operation for LinkTimerOperation {
    type Output = ();
    type Error = LinkError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<()> {
        Ok(Next::Call(self.pages.call()))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        match self.step {
            TimerStep::Page => {
                for (_, value) in self.pages.take(result)? {
                    let due = postcard::from_bytes::<LinkQueueEntry>(&value)
                        .map_or(self.now_ms, |entry| entry.due_at_ms);
                    self.next_due = min_due_at(self.next_due, due);
                }
                if !self.pages.done() {
                    return Ok(Next::Call(self.pages.call()));
                }
                self.step = TimerStep::Changes;
                Ok(Next::Call(IoCall::Page {
                    space: LINK_CHANGE_KEYSPACE,
                    prefix: ByteView::from(Vec::new()),
                    after: None,
                    limit: 1,
                }))
            }
            TimerStep::Changes => {
                let (changes, _) = result.page()?;
                if !changes.is_empty() {
                    self.next_due = min_due_at(self.next_due, self.now_ms);
                }
                let Some(due) = self.next_due else {
                    return Ok(Next::Done(()));
                };
                self.step = TimerStep::Arm;
                Ok(Next::Call(
                    schedule_drain(due_after(self.now_ms, due)).into(),
                ))
            }
            TimerStep::Arm => {
                if let Event::Task(TaskEvent::Error { message, .. }) = result.event()? {
                    warn!(%message, "Failed to arm the repository link queue");
                }
                Ok(Next::Done(()))
            }
        }
    }
}

impl LinkTimerOperation {
    pub fn new() -> Self {
        Self {
            pages: queue_pages(),
            next_due: None,
            now_ms: 0,
            step: TimerStep::Page,
        }
    }
}

impl Default for LinkTimerOperation {
    fn default() -> Self {
        Self::new()
    }
}

/// Push-check rows for the push links of changed documents that push or retry after unmet
/// requirements; each change moves the due time. A deleted document queues all its links, so
/// the check removes them.
#[derive(Debug, PartialEq)]
pub(crate) struct QueueRowsOperation {
    documents: VecDeque<Ulid>,
    candidates: Vec<(Ulid, Ulid)>,
    now_ms: u64,
    step: QueueStep,
}

#[derive(Debug, PartialEq)]
enum QueueStep {
    /// Whether each document has a link at all.
    Linked,
    Links,
    Registry(Ulid, Vec<RepositoryLink>),
    Queued,
}

impl Operation for QueueRowsOperation {
    type Output = Vec<(&'static str, Key, Value)>;
    type Error = LinkError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<Self::Output> {
        if self.documents.is_empty() {
            return self.next_document();
        }
        let first = |document_id: &Ulid| {
            let prefix = ByteView::from(link_prefix(*document_id));
            (REPOSITORY_LINK_KEYSPACE, prefix, None, 1)
        };
        let linked = IoCall::pages(self.documents.iter().map(first));
        self.step = QueueStep::Linked;
        Ok(Next::Call(linked))
    }

    fn next(&mut self, result: IoResult) -> Turn<Self::Output> {
        match std::mem::replace(&mut self.step, QueueStep::Links) {
            QueueStep::Linked => {
                let documents = std::mem::take(&mut self.documents).into_iter();
                self.documents = (documents.zip(result.pages()?))
                    .filter(|(_, (rows, _))| !rows.is_empty())
                    .map(|(document_id, _)| document_id)
                    .collect();
                self.next_document()
            }
            QueueStep::Links => {
                let links = result.child::<Vec<RepositoryLink>, LinkError>()??;
                let document_id = self
                    .documents
                    .pop_front()
                    .ok_or_else(|| LinkError::Unexpected("no document queued".into()))?;
                if links.is_empty() {
                    return self.next_document();
                }
                self.step = QueueStep::Registry(document_id, links);
                Ok(Next::Call(registry_read(document_id)))
            }
            QueueStep::Registry(document_id, links) => {
                let gone = registry_row(result)?.is_none();
                self.add_links(document_id, links, gone);
                self.next_document()
            }
            QueueStep::Queued => {
                let queued = result.values()?;
                let mut rows = Vec::with_capacity(self.candidates.len());
                for ((link_id, document_id), existing) in self.candidates.drain(..).zip(queued) {
                    let existing = existing.and_then(|bytes| postcard::from_bytes(&bytes).ok());
                    let entry =
                        LinkQueueEntry::debounce(document_id, existing.as_ref(), self.now_ms);
                    rows.push(queue_row(link_id, &entry)?);
                }
                Ok(Next::Done(rows))
            }
        }
    }
}

impl QueueRowsOperation {
    pub(crate) fn new(documents: impl IntoIterator<Item = Ulid>) -> Self {
        Self {
            documents: documents.into_iter().collect(),
            candidates: Vec::new(),
            now_ms: 0,
            step: QueueStep::Links,
        }
    }

    fn next_document(&mut self) -> Turn<Vec<(&'static str, Key, Value)>> {
        if let Some(document_id) = self.documents.front() {
            self.step = QueueStep::Links;
            return child(IoCall::child(DocumentLinksOperation::new(*document_id)));
        }
        if self.candidates.is_empty() {
            return Ok(Next::Done(Vec::new()));
        }
        let reads = self
            .candidates
            .iter()
            .map(|(link_id, _)| (LINK_QUEUE_KEYSPACE, id_key(*link_id)))
            .collect();
        self.step = QueueStep::Queued;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn add_links(&mut self, document_id: Ulid, links: Vec<RepositoryLink>, gone: bool) {
        for link in links {
            let pushes = link.status == LinkStatus::Enabled || link.retries_on_change();
            if gone || (pushes && link.pull().is_none()) {
                self.candidates.push((link.link_id, document_id));
            }
        }
    }
}

/// Starts a push when the dataset moved on; answers when to look again if it must wait.
#[derive(Debug, PartialEq)]
pub(crate) struct CheckLinkOperation {
    scope: NodeScope,
    link_id: Ulid,
    entry: LinkQueueEntry,
    queued: Value,
    link: Option<RepositoryLink>,
    now_ms: u64,
    step: CheckStep,
}

#[derive(Debug, PartialEq)]
enum CheckStep {
    Link,
    Registry,
    Delete,
    Holder,
    Job(JobId),
    Stale,
    Pull,
    Review,
    Revision,
    Push,
    Drop,
}

impl Operation for CheckLinkOperation {
    type Output = Option<u64>;
    type Error = LinkError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<Option<u64>> {
        let row = link_row(self.entry.document_id, self.link_id);
        Ok(Next::Call(IoCall::Read(vec![row])))
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<u64>> {
        match self.step {
            CheckStep::Link => {
                let [row] = aruna_core::rows::values::<1>(result)?;
                let local = self.scope.node.map(|(node, _)| node);
                match parse_link(row)? {
                    Some(link) if local.is_none_or(|node| node == link.owner_node) => {
                        self.link = Some(link);
                        self.step = CheckStep::Registry;
                        let document_id = self.entry.document_id;
                        let entry = (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id));
                        let rows = vec![entry, hidden_record_row(document_id)];
                        Ok(Next::Call(IoCall::Read(rows)))
                    }
                    _ => self.drop_entry(),
                }
            }
            // A dataset that is gone takes its links and their sealed tokens along; remote records
            // stay. Those of a hidden one wait, since it may return and no token is made again.
            CheckStep::Registry => {
                let link = self.link()?.clone();
                let [entry, hidden] = aruna_core::rows::values::<2>(result)?;
                if entry.is_none() && hidden.is_some() {
                    return self.retry_after(REVIEW_POLL_MS);
                }
                if entry.is_none() {
                    self.step = CheckStep::Delete;
                    let delete =
                        ApplyChangeOperation::new(self.scope.clone(), link, LinkChange::Delete);
                    return child(IoCall::child(delete));
                }
                self.step = CheckStep::Holder;
                child(IoCall::child(EnsureHolderOperation::new(
                    self.scope.clone(),
                    link,
                )))
            }
            CheckStep::Delete => {
                result.child::<Option<RepositoryLink>, LinkError>()??;
                Ok(Next::Done(None))
            }
            CheckStep::Holder => {
                if let Err(LinkError::NotHolder) = result.child::<(), LinkError>()? {
                    return self.drop_entry();
                }
                self.after_holder()
            }
            CheckStep::Job(job_id) => {
                let record = result
                    .child::<Option<JobRecord>, aruna_core::calls::IoError>()?
                    .map_err(|error| LinkError::Unexpected(error.to_string()))?;
                if record.as_ref().is_some_and(|record| !record.is_settled()) {
                    return self.retry_after(ACTIVE_RETRY_MS);
                }
                let stale = SettleStaleOperation::new(
                    self.scope.clone(),
                    self.link()?.clone(),
                    job_id,
                    record,
                    self.queued.clone(),
                );
                self.step = CheckStep::Stale;
                child(IoCall::child(stale))
            }
            CheckStep::Stale | CheckStep::Pull => {
                let retry_at = result.child::<Option<u64>, LinkError>()??;
                Ok(Next::Done(retry_at))
            }
            CheckStep::Review => {
                let stored = result.child::<RepositoryLink, LinkError>()??;
                if stored != *self.link()? {
                    return Ok(Next::Done(None));
                }
                self.step = CheckStep::Revision;
                child(IoCall::child(PushRevisionOperation::new(
                    self.entry.document_id,
                )))
            }
            CheckStep::Revision => match result.child::<Option<Revision>, LinkError>()?? {
                Some((event_id, digest)) => self.decide_push(event_id, digest),
                None => self.drop_entry(),
            },
            CheckStep::Push => match result.child::<JobId, LinkError>()? {
                Ok(_) => Ok(Next::Done(None)),
                // The check stays queued, so the link shows pending until a job slot frees up.
                Err(LinkError::JobLimit(_)) => self.retry_after(ACTIVE_RETRY_MS),
                Err(error) => Err(error),
            },
            CheckStep::Drop => {
                settled(result)?;
                Ok(Next::Done(None))
            }
        }
    }
}

impl CheckLinkOperation {
    pub(crate) fn new(
        scope: NodeScope,
        link_id: Ulid,
        entry: LinkQueueEntry,
        queued: Value,
    ) -> Self {
        Self {
            scope,
            link_id,
            entry,
            queued,
            link: None,
            now_ms: 0,
            step: CheckStep::Link,
        }
    }

    fn link(&self) -> Result<&RepositoryLink, LinkError> {
        self.link
            .as_ref()
            .ok_or_else(|| LinkError::Unexpected("the checked link is missing".into()))
    }

    /// Deletes the queued check unless a change rewrote it since it was read.
    fn drop_entry(&mut self) -> Turn<Option<u64>> {
        self.step = CheckStep::Drop;
        child(settle_call(self.link_id, &self.queued, None))
    }

    fn retry_after(&self, wait_ms: u64) -> Turn<Option<u64>> {
        Ok(Next::Done(Some(self.now_ms.saturating_add(wait_ms))))
    }

    fn after_holder(&mut self) -> Turn<Option<u64>> {
        let link = self.link()?;
        // A paused link still settles its push, for example one cancelled while queued.
        if let Some(job_id) = link.active_job.filter(|_| link.pull().is_none()) {
            self.step = CheckStep::Job(job_id);
            return child(IoCall::child(ReadJobOperation::new(job_id)));
        }
        if link.status != LinkStatus::Enabled && !link.retries_on_change() {
            return self.drop_entry();
        }
        if link.pull().is_some() {
            let due = CheckDueOperation::new(self.scope.clone(), link.clone());
            self.step = CheckStep::Pull;
            return child(IoCall::child(due));
        }
        // A decided review stores the repository's answer, which queues another check.
        let review = RefreshReviewOperation::new(self.scope.clone(), link.clone());
        self.step = CheckStep::Review;
        child(IoCall::child(review))
    }

    fn decide_push(&mut self, event_id: Ulid, digest: Option<[u8; 32]>) -> Turn<Option<u64>> {
        let link = self.link()?;
        let publish = match link.publish_due_ms() {
            _ if link.changed(event_id, digest) => false,
            Some(due) if due <= self.now_ms => true,
            Some(due) => return Ok(Next::Done(Some(due))),
            None if link.remote.review == LinkReview::Pending => {
                return self.retry_after(REVIEW_POLL_MS);
            }
            None => return self.drop_entry(),
        };
        let push = StartPushOperation::new(self.scope.clone(), link.clone(), event_id, publish);
        self.step = CheckStep::Push;
        child(IoCall::child(push))
    }
}

/// Fails the link with owner_not_holder once this node lost the dataset. The change stays local:
/// a node outside the holder set cannot publish to them, and holders derive the same state.
#[derive(Debug, PartialEq)]
pub(crate) struct EnsureHolderOperation {
    scope: NodeScope,
    link: RepositoryLink,
    now_ms: u64,
    step: HolderStep,
}

#[derive(Debug, PartialEq)]
enum HolderStep {
    Holds,
    Fail,
}

impl Operation for EnsureHolderOperation {
    type Output = ();
    type Error = LinkError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<()> {
        child(IoCall::child(OwnerHoldsOperation::new(
            self.scope.clone(),
            &self.link,
        )))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        match self.step {
            HolderStep::Holds => {
                if result.child::<bool, LinkError>()?? {
                    return Ok(Next::Done(()));
                }
                self.step = HolderStep::Fail;
                child(IoCall::child(ChangeLinkOperation::new(
                    self.link.document_id,
                    self.link.link_id,
                    LinkChange::Fail(LinkFailure::OwnerNotHolder),
                    time_of(self.now_ms),
                )))
            }
            HolderStep::Fail => {
                result.child::<Option<RepositoryLink>, LinkError>()??;
                Err(LinkError::NotHolder)
            }
        }
    }
}

impl EnsureHolderOperation {
    pub(crate) fn new(scope: NodeScope, link: RepositoryLink) -> Self {
        Self {
            scope,
            link,
            now_ms: 0,
            step: HolderStep::Holds,
        }
    }
}

/// A push job ended without recording its outcome, for example cancelled while queued or out
/// of attempts.
#[derive(Debug, PartialEq)]
struct SettleStaleOperation {
    scope: NodeScope,
    link: RepositoryLink,
    job_id: JobId,
    record: Option<JobRecord>,
    queued: Value,
    now_ms: u64,
    step: StaleStep,
}

#[derive(Debug, PartialEq)]
enum StaleStep {
    Checkpoint,
    Change,
    Drop,
}

impl Operation for SettleStaleOperation {
    type Output = Option<u64>;
    type Error = LinkError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<Option<u64>> {
        Ok(Next::Call(read_checkpoint(self.job_id)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<u64>> {
        match self.step {
            StaleStep::Checkpoint => {
                let change = LinkChange::Finish {
                    job_id: self.job_id,
                    outcome: Box::new(self.outcome(result)?),
                    requeue: false,
                };
                self.step = StaleStep::Change;
                child(IoCall::child(ApplyChangeOperation::new(
                    self.scope.clone(),
                    self.link.clone(),
                    change,
                )))
            }
            StaleStep::Change => {
                result.child::<Option<RepositoryLink>, LinkError>()??;
                // A cancelled push skips its change; the next change queues a new check.
                let cancelled = self
                    .record
                    .as_ref()
                    .is_some_and(|record| record.state == JobState::Cancelled);
                if cancelled {
                    self.step = StaleStep::Drop;
                    return child(settle_call(self.link.link_id, &self.queued, None));
                }
                Ok(Next::Done(Some(self.now_ms)))
            }
            StaleStep::Drop => {
                settled(result)?;
                Ok(Next::Done(None))
            }
        }
    }
}

impl SettleStaleOperation {
    fn new(
        scope: NodeScope,
        link: RepositoryLink,
        job_id: JobId,
        record: Option<JobRecord>,
        queued: Value,
    ) -> Self {
        Self {
            scope,
            link,
            job_id,
            record,
            queued,
            now_ms: 0,
            step: StaleStep::Checkpoint,
        }
    }

    fn outcome(&self, result: IoResult) -> Result<PushOutcome, LinkError> {
        // A push that finished remotely but failed to record it still counts as pushed.
        let checkpoint = parse_checkpoint(result).map_err(LinkError::Unexpected)?;
        let pushed = checkpoint
            .as_ref()
            .and_then(|checkpoint| checkpoint.pushed_outcome());
        Ok(match (pushed, &self.record) {
            (Some(pushed), _) => pushed,
            (None, Some(record))
                if record.state == JobState::Failed || record.locally_exhausted =>
            {
                let message = record
                    .last_error
                    .as_ref()
                    .map_or("push job failed", |error| error.message.as_str());
                PushOutcome::Failed(match &checkpoint {
                    Some(checkpoint) => checkpoint.push_failure(message),
                    None => LinkFailure::Other(message.to_string()),
                })
            }
            (None, Some(_)) => PushOutcome::Cancelled,
            (None, None) => PushOutcome::Failed(LinkFailure::Other("push job missing".into())),
        })
    }
}

fn queue_pages() -> PrefixPages {
    PrefixPages::new(LINK_QUEUE_KEYSPACE, ByteView::from(Vec::new()), QUEUE_PAGE)
}

fn change_pages() -> PrefixPages {
    PrefixPages::new(LINK_CHANGE_KEYSPACE, ByteView::from(Vec::new()), QUEUE_PAGE)
}

fn registry_read(document_id: Ulid) -> IoCall {
    read_document_registry(document_id, None).into()
}

fn registry_row(result: IoResult) -> Result<Option<MetadataRegistryRecord>, LinkError> {
    parse_registry_read(result.event()?)
        .map_err(|error| LinkError::Unexpected(format!("{error:?}")))
}

fn settle_call(link_id: Ulid, queued: &Value, retry_at: Option<u64>) -> IoCall {
    IoCall::child(SettleCheckOperation::new(link_id, queued.clone(), retry_at))
}

/// A conflicting write queued a newer change; its check runs later.
fn settled(result: IoResult) -> Result<(), LinkError> {
    match result.child::<(), LinkError>()? {
        Err(LinkError::Storage(StorageError::TransactionConflict)) => Ok(()),
        other => other,
    }
}

fn child<T>(call: IoCall) -> Turn<T> {
    Ok(Next::Call(call))
}

#[cfg(test)]
#[path = "queue_tests.rs"]
mod tests;
